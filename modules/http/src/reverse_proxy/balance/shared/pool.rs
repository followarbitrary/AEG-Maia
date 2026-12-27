//! Allocation in the persistent mapping. A group consumes one
//! directory block and one linked block per node. Workers cache the resulting
//! offsets privately, so scheduling never searches the directory.
use super::{Key, NODE_BYTES};
use ring::digest;
use std::collections::BTreeMap;
use std::sync::atomic::{Ordering, fence};

pub(super) const BLOCK: usize = 8 + 2 * NODE_BYTES;
const WORKER: u8 = 1;
const GROUP: u8 = 2;
const TOTAL: u8 = 3;
const CHARGES: u8 = 4;
// A least-conn group has a total and one row per attached worker for every
// 23 nodes. The row header stores the worker block and total block indices.
// Cache totals so scheduling costs O(nodes), independent of worker count.
const COUNTERS: usize = 12;
const PER_ROW: usize = (BLOCK - COUNTERS) / 4;
const MAX_ROWS: usize = super::super::MAX_NODES.div_ceil(PER_ROW);
// Directory: commit byte, snapshot selector, node count, number of total rows,
// first node index, SHA-256 key, live configuration bitmap, total block indices.
const MEMBERS: usize = 40;
const TOTALS: usize = BLOCK - 4 * MAX_ROWS;
const MASK_BYTES: usize = TOTALS - MEMBERS;
const _: () = assert!(MASK_BYTES * 8 >= 258); // active, candidate, 256 draining

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Layout {
    pub(super) nodes: usize,
    pub(super) rows: usize,
}

impl Layout {
    pub(super) fn new(nodes: usize, balance: crate::ProxyBalance) -> Self {
        let rows = if nodes > 1 && balance == crate::ProxyBalance::LeastConn {
            nodes.div_ceil(PER_ROW)
        } else {
            0
        };
        Self { nodes, rows }
    }
}

#[derive(Debug, Clone)]
pub(super) struct Binding {
    pub(super) selector: usize,
    pub(super) nodes: Vec<usize>,
    pub(super) loads: Vec<Load>,
}

#[derive(Debug, Clone)]
pub(super) struct Load {
    total: usize,
    charge: usize,
}

fn read(bytes: &[u8], at: usize) -> u32 {
    u32::from_ne_bytes(bytes[at..at + 4].try_into().unwrap())
}

fn write(bytes: &mut [u8], at: usize, value: u32) {
    bytes[at..at + 4].copy_from_slice(&value.to_ne_bytes());
}

impl Load {
    pub(super) fn active(&self, bytes: &[u8]) -> u32 {
        read(bytes, self.total)
    }

    pub(super) fn set(&self, bytes: &mut [u8], active: u32) {
        let before = self.active(bytes);
        if active != before {
            let charge = read(bytes, self.charge);
            // Only this worker changes its own charge. An interrupted update
            // can always be recovered by rebuilding totals from the rows.
            write(bytes, self.charge, active - (before - charge));
            write(bytes, self.total, active);
        }
    }
}

// Keep a second digest in the worker block's spare bytes. Its group identities
// alone cannot protect cached offsets: redirecting a link to a valid free block
// or swapping two workers' charge rows can preserve every group key. Include
// only immutable fields, so ordinary scheduling never needs to update this.
fn worker_digest(id: usize, worker: &[u8]) -> digest::Context {
    let mut hash = digest::Context::new(&digest::SHA256);
    hash.update(&(id as u32).to_ne_bytes());
    hash.update(&worker[2..48]);
    hash
}

// Called only for newly bound or already range-checked chains.
fn group_digest(bytes: &[u8], id: usize, group: &[u8]) -> digest::Digest {
    let mut hash = digest::Context::new(&digest::SHA256);
    hash.update(&(id as u32).to_ne_bytes());
    hash.update(&group[2..MEMBERS]);
    hash.update(&group[TOTALS..BLOCK]);
    let mut next = index(group);
    for _ in 0..group[2] {
        let node = &bytes[next * BLOCK..];
        hash.update(&node[4..8]);
        next = index(node);
    }
    hash.finish()
}

// Validate published links before following them or erasing derived totals.
// An unpublished node has no type byte. Only the published directory may
// claim it. An unfinished registration can leave unreferenced TOTALs.
fn check_directory(bytes: &[u8]) -> Option<()> {
    use std::collections::BTreeSet;
    let count = bytes.len() / BLOCK;
    let record = |id: usize| (id < count).then(|| &bytes[id * BLOCK..][..BLOCK]);
    let mut claimed = BTreeSet::new();
    let mut groups = BTreeMap::new();
    let mut workers: BTreeMap<usize, Vec<(usize, digest::Context)>> = BTreeMap::new();
    let mut totals = BTreeMap::new();
    for (id, group) in bytes.chunks_exact(BLOCK).enumerate() {
        match group[0] {
            0 | TOTAL | CHARGES => continue,
            WORKER => {
                let bit = u16::from_ne_bytes(group[2..4].try_into().unwrap()) as usize;
                if bit >= MASK_BYTES * 8 {
                    return None;
                }
                workers
                    .entry(bit)
                    .or_default()
                    .push((id, worker_digest(id, group)));
                continue;
            }
            GROUP => {}
            _ => return None,
        }
        let nodes = group[2] as usize;
        let rows = group[3] as usize;
        if group[1] > 1
            || !(1..=super::super::MAX_NODES).contains(&nodes)
            || (rows != 0 && rows != nodes.div_ceil(PER_ROW))
        {
            return None;
        }
        let mut next = index(group);
        for _ in 0..nodes {
            let node = record(next)?;
            if node[0] != 0 || !claimed.insert(next) {
                return None;
            }
            next = index(node);
        }
        if next != 0 {
            return None;
        }
        for row in 0..rows {
            let id = read(group, TOTALS + 4 * row) as usize;
            if record(id)?[0] != TOTAL || totals.insert(id, [0u32; PER_ROW]).is_some() {
                return None;
            }
        }
        let binding = group_digest(bytes, id, group);
        if groups
            .insert(&group[8..MEMBERS], (group, binding))
            .is_some()
        {
            return None;
        }
    }
    let mut charges = BTreeMap::new();
    for (offset, row) in bytes.chunks_exact(BLOCK).enumerate() {
        if row[0] != CHARGES {
            continue;
        }
        let worker = index(row);
        match record(worker)?[0] {
            // Reaped or interrupted before registration committed.
            0 if !claimed.contains(&worker) => continue,
            WORKER => {}
            _ => return None,
        }
        let id = read(row, 8) as usize;
        if charges.insert((worker, id), offset).is_some() {
            return None;
        }
        for (field, sum) in totals.get_mut(&id)?.iter_mut().enumerate() {
            *sum = sum.checked_add(read(row, COUNTERS + 4 * field))?;
        }
    }
    // Every published worker can still use its cached offsets. Reconstruct
    // its exact set of pinned groups in the same key order used by bind.
    // Ignore stale membership bits only when no worker owns them. Check
    // each distinct configuration once and account for every charge row.
    for (bit, mut owners) in workers {
        let mut keys = digest::Context::new(&digest::SHA256);
        for (&key, (group, binding)) in &groups {
            if group[MEMBERS + bit / 8] & (1 << (bit % 8)) == 0 {
                continue;
            }
            keys.update(key);
            for (worker, hash) in &mut owners {
                hash.update(binding.as_ref());
                for row in 0..group[3] as usize {
                    let total = read(group, TOTALS + 4 * row) as usize;
                    let charge = charges.remove(&(*worker, total))?;
                    hash.update(&(charge as u32).to_ne_bytes());
                }
            }
        }
        let expected = keys.finish();
        for (worker, hash) in owners {
            let record = record(worker)?;
            if &record[16..48] != expected.as_ref() || &record[48..80] != hash.finish().as_ref() {
                return None;
            }
        }
    }
    charges.is_empty().then_some(())
}

pub(super) fn recover(bytes: &mut [u8]) -> bool {
    if check_directory(bytes).is_none() {
        return false;
    }
    repair(bytes);
    true
}

// Idempotent even if a worker died in the middle of a previous recovery.
// Invalidate orphaned rows before any worker block can be reused.
fn repair(bytes: &mut [u8]) {
    for row in bytes.chunks_exact_mut(BLOCK) {
        if row[0] == TOTAL {
            row[COUNTERS..].fill(0);
        }
    }
    for id in 0..bytes.len() / BLOCK {
        let offset = id * BLOCK;
        if bytes[offset] != CHARGES {
            continue;
        }
        let worker = read(bytes, offset + 4) as usize * BLOCK;
        if bytes[worker] != WORKER {
            bytes[offset] = 0;
            continue;
        }
        let total = read(bytes, offset + 8) as usize * BLOCK;
        for field in (COUNTERS..BLOCK).step_by(4) {
            let value = read(bytes, total + field) + read(bytes, offset + field);
            write(bytes, total + field, value);
        }
    }
}

pub(super) fn reap(bytes: &mut [u8], reaped: &BTreeMap<usize, u64>) {
    if reaped.is_empty() {
        return;
    }
    let mut changed = false;
    for record in bytes.chunks_exact_mut(BLOCK) {
        if record[0] == WORKER {
            let incarnation = u64::from_ne_bytes(record[8..16].try_into().unwrap());
            if reaped
                .get(&index(record))
                .is_some_and(|&last| incarnation <= last)
            {
                record[0] = 0;
                changed = true;
            }
        }
    }
    if changed {
        repair(bytes);
    }
}

#[derive(Clone, Copy)]
pub(super) struct Owner {
    pub(super) slot: usize,
    pub(super) incarnation: u64,
}

fn index(block: &[u8]) -> usize {
    u32::from_ne_bytes(block[4..8].try_into().unwrap()) as usize
}

fn block(bytes: &mut [u8], id: usize) -> &mut [u8] {
    &mut bytes[id * BLOCK..(id + 1) * BLOCK]
}

fn publish(block: &mut [u8], kind: u8) {
    fence(Ordering::Release);
    block[0] = kind;
}

pub(super) fn bind(
    bytes: &mut [u8],
    requested: &BTreeMap<Key, Layout>,
    owner: Owner,
    reaped: &BTreeMap<usize, u64>,
) -> Result<BTreeMap<Key, Binding>, String> {
    let (worker_id, bindings) = stage_bindings(bytes, requested, owner, reaped)?;
    let mut hash = worker_digest(worker_id, block(bytes, worker_id));
    for binding in bindings.values() {
        let id = binding.selector / BLOCK;
        let digest = group_digest(bytes, id, &bytes[id * BLOCK..]);
        hash.update(digest.as_ref());
        for row in binding.loads.chunks(PER_ROW) {
            hash.update(&((row[0].charge / BLOCK) as u32).to_ne_bytes());
        }
    }
    block(bytes, worker_id)[48..80].copy_from_slice(hash.finish().as_ref());
    // Publish the worker last. Until this store, a crash may leave orphaned
    // charge rows or unused membership bits but no cached offsets to protect.
    publish(block(bytes, worker_id), WORKER);
    Ok(bindings)
}

fn stage_bindings(
    bytes: &mut [u8],
    requested: &BTreeMap<Key, Layout>,
    owner: Owner,
    reaped: &BTreeMap<usize, u64>,
) -> Result<(usize, BTreeMap<Key, Binding>), String> {
    // Each distinct set of group keys needs only one liveness bit, regardless
    // of worker count, reloads or replacements. The bit protects storage from
    // reclamation. The group's own key alone determines which state is read.
    let mut keys = digest::Context::new(&digest::SHA256);
    for key in requested.keys() {
        keys.update(key);
    }
    let keys = keys.finish();
    reap(bytes, reaped);
    let mut occupied = vec![false; bytes.len() / BLOCK];
    let mut live = [0u8; MASK_BYTES];
    let mut current = None;
    for (i, record) in bytes.chunks_exact_mut(BLOCK).enumerate() {
        occupied[i] = matches!(record[0], WORKER | CHARGES);
        if record[0] != WORKER {
            continue;
        }
        let bit = u16::from_ne_bytes(record[2..4].try_into().unwrap()) as usize;
        live[bit / 8] |= 1 << (bit % 8);
        if &record[16..48] == keys.as_ref() {
            current = Some(bit);
        }
    }
    let bit = current
        .or_else(|| (0..MASK_BYTES * 8).find(|i| live[i / 8] & (1 << (i % 8)) == 0))
        .ok_or("HTTP upstream pool has no free configuration slot")?;

    // Clear obsolete references before reusing a configuration bit. Keep
    // a matching group even if the last worker died before its replacement.
    // Node links are immutable while any worker can hold their offsets.
    let mut bindings = BTreeMap::new();
    for i in 0..occupied.len() {
        let record = block(bytes, i);
        if record[0] != GROUP {
            continue;
        }
        let key: Key = record[8..MEMBERS].try_into().unwrap();
        let members = &record[MEMBERS..TOTALS];
        let needed = requested.contains_key(&key);
        if !needed
            && members
                .iter()
                .zip(&live)
                .all(|(mask, active)| mask & active == 0)
        {
            continue;
        }
        occupied[i] = true;
        for row in 0..record[3] as usize {
            occupied[read(record, TOTALS + 4 * row) as usize] = true;
        }
        let mut nodes = Vec::new();
        let mut next = index(record);
        for _ in 0..record[2] {
            occupied[next] = true;
            if needed {
                nodes.push(next * BLOCK + 8);
            }
            next = index(block(bytes, next));
        }
        if needed {
            bindings.insert(
                key,
                Binding {
                    selector: i * BLOCK + 1,
                    nodes,
                    loads: Vec::new(),
                },
            );
        }
    }

    // A failed candidate must leave even an orphaned snapshot available
    // for a replacement worker in the active generation.
    let mut free = occupied
        .iter()
        .enumerate()
        .filter_map(|(i, used)| (!used).then_some(i));
    let required = 1 + requested
        .iter()
        .map(|(key, layout)| {
            layout.rows
                + if bindings.contains_key(key) {
                    0
                } else {
                    1 + layout.nodes + layout.rows
                }
        })
        .sum::<usize>();
    if free.clone().count() < required {
        return Err("HTTP upstream pool exhausted while previous workers are still live".into());
    }
    // Only now unpublish obsolete entries and clear inactive membership
    // bits. A crash can leave free nodes, never a link to a recycled node.
    for (record, used) in bytes.chunks_exact_mut(BLOCK).zip(&occupied) {
        if record[0] == GROUP {
            if !used {
                record[0] = 0;
            } else {
                for (mask, active) in record[MEMBERS..TOTALS].iter_mut().zip(&live) {
                    *mask &= active;
                }
            }
        }
    }
    fence(Ordering::Release);
    let worker_id = free.next().unwrap();
    let record = block(bytes, worker_id);
    record.fill(0);
    record[2..4].copy_from_slice(&(bit as u16).to_ne_bytes());
    record[4..8].copy_from_slice(&(owner.slot as u32).to_ne_bytes());
    record[8..16].copy_from_slice(&owner.incarnation.to_ne_bytes());
    record[16..48].copy_from_slice(keys.as_ref());

    for (&key, layout) in requested {
        let count = layout.nodes;
        let mask = MEMBERS + bit / 8;
        let flag = 1 << (bit % 8);
        if let Some(binding) = bindings.get(&key) {
            bytes[binding.selector - 1 + mask] |= flag;
            continue;
        }
        let id = free.next().unwrap();
        let mut nodes = Vec::with_capacity(count);
        let mut next = 0u32;
        for _ in 0..count {
            let node = free.next().unwrap();
            let record = block(bytes, node);
            record.fill(0);
            record[4..8].copy_from_slice(&next.to_ne_bytes());
            next = node as u32;
            nodes.push(node * BLOCK + 8);
        }
        nodes.reverse();
        let mut totals = [0u32; MAX_ROWS];
        for row in &mut totals[..layout.rows] {
            *row = free.next().unwrap() as u32;
            let total = block(bytes, *row as usize);
            total.fill(0);
            publish(total, TOTAL);
        }
        let record = block(bytes, id);
        record.fill(0);
        record[3] = layout.rows as u8;
        for (i, row) in totals.into_iter().enumerate() {
            write(record, TOTALS + i * 4, row);
        }
        record[2] = count as u8;
        record[4..8].copy_from_slice(&next.to_ne_bytes());
        record[8..MEMBERS].copy_from_slice(&key);
        record[mask] = flag;
        publish(record, GROUP);
        bindings.insert(
            key,
            Binding {
                selector: id * BLOCK + 1,
                nodes,
                loads: Vec::new(),
            },
        );
    }
    for binding in bindings.values_mut() {
        let base = binding.selector - 1;
        if bytes[base + 3] == 0 {
            continue;
        }
        binding.loads.reserve_exact(binding.nodes.len());
        for row in 0..bytes[base + 3] as usize {
            let total_id = read(bytes, base + TOTALS + row * 4);
            let id = free.next().unwrap();
            let charges = block(bytes, id);
            charges.fill(0);
            write(charges, 4, worker_id as u32);
            write(charges, 8, total_id);
            publish(charges, CHARGES);
            for i in 0..PER_ROW.min(binding.nodes.len() - row * PER_ROW) {
                let at = COUNTERS + 4 * i;
                binding.loads.push(Load {
                    total: total_id as usize * BLOCK + at,
                    charge: id * BLOCK + at,
                });
            }
        }
    }
    Ok((worker_id, bindings))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn group(nodes: usize) -> Layout {
        Layout::new(nodes, crate::ProxyBalance::RoundRobin)
    }

    fn worker(slot: usize, incarnation: u64) -> Owner {
        Owner { slot, incarnation }
    }

    #[test]
    fn recovery_rejects_redirected_cached_offsets_and_reap_identities() {
        let mut bytes = vec![0; 12 * BLOCK];
        let key = [8; 32];
        let layout = Layout::new(2, crate::ProxyBalance::LeastConn);
        let config = BTreeMap::from([(key, layout)]);
        let a = bind(&mut bytes, &config, worker(0, 1), &BTreeMap::new()).unwrap();
        let b = bind(&mut bytes, &config, worker(1, 2), &BTreeMap::new()).unwrap();
        let charge = a[&key].loads[0].charge / BLOCK;
        let other = b[&key].loads[0].charge / BLOCK;
        let first = a[&key].nodes[0] / BLOCK;
        let last = a[&key].nodes[1] / BLOCK;
        assert!(recover(&mut bytes));
        // The new target is in range, the list is still the correct length,
        // but the next reload could recycle a surviving worker's last node.
        let mut redirected = bytes.clone();
        redirected.copy_within(last * BLOCK..(last + 1) * BLOCK, 10 * BLOCK);
        write(block(&mut redirected, first), 4, 10);
        // Swapping two rows preserves each worker's set of total blocks.
        let mut swapped = bytes.clone();
        for i in 0..BLOCK {
            swapped.swap(charge * BLOCK + i, other * BLOCK + i);
        }
        let mut wrong_owner = bytes.clone();
        wrong_owner[8..16].copy_from_slice(&99u64.to_ne_bytes());
        for mut bad in [redirected, swapped, wrong_owner] {
            let before = bad.clone();
            assert!(!recover(&mut bad));
            assert_eq!(bad, before);
        }
    }

    #[test]
    fn recovery_rejects_lost_pins_before_reusing_live_offsets() {
        let mut bytes = vec![0; 8 * BLOCK];
        let key = [4; 32];
        let other = [5; 32];
        let first = BTreeMap::from([(key, group(2))]);
        let second = BTreeMap::from([(key, group(2)), (other, group(1))]);
        let a = bind(&mut bytes, &first, worker(0, 1), &BTreeMap::new()).unwrap();
        bind(&mut bytes, &second, worker(1, 2), &BTreeMap::new()).unwrap();
        let masks = a[&key].selector - 1 + MEMBERS;
        assert_eq!(bytes[masks], 0b11);
        assert!(recover(&mut bytes));
        // Both workers require this group. Retaining the second pin alone
        // could let a third worker recycle the first one's offsets later.
        bytes[masks] &= !1;
        let before = bytes.clone();
        assert!(!recover(&mut bytes));
        assert_eq!(bytes, before);
    }

    #[test]
    fn interrupted_registration_discards_only_unpublished_charges() {
        let mut bytes = vec![0; 12 * BLOCK];
        let key = [6; 32];
        let layout = Layout::new(2, crate::ProxyBalance::LeastConn);
        let first = BTreeMap::from([(key, layout)]);
        let next = BTreeMap::from([(key, layout), ([1; 32], group(2))]);
        let alive = bind(&mut bytes, &first, worker(0, 1), &BTreeMap::new()).unwrap();
        let load = &alive[&key].loads[0];
        load.set(&mut bytes, 5);
        let (id, partial) =
            stage_bindings(&mut bytes, &next, worker(1, 2), &BTreeMap::new()).unwrap();
        assert_eq!(block(&mut bytes, id)[0], 0);
        let row = partial[&key].loads[0].charge / BLOCK;
        assert_eq!(block(&mut bytes, row)[0], CHARGES);
        assert!(recover(&mut bytes));
        assert_eq!(block(&mut bytes, row)[0], 0);
        assert_eq!(load.active(&bytes), 5);
        let replacement = bind(&mut bytes, &next, worker(1, 3), &BTreeMap::new()).unwrap();
        assert!(recover(&mut bytes));
        assert_eq!(replacement[&key].nodes, alive[&key].nodes);
        assert_eq!(replacement[&key].loads[0].active(&bytes), 5);
    }

    #[test]
    fn recovery_requires_exact_charge_rows_for_each_published_worker() {
        let mut bytes = vec![0; 14 * BLOCK];
        let a = [3; 32];
        let b = [8; 32];
        let layout = Layout::new(2, crate::ProxyBalance::LeastConn);
        let mut attach = |key, slot| {
            bind(
                &mut bytes,
                &BTreeMap::from([(key, layout)]),
                worker(slot, slot as u64 + 1),
                &BTreeMap::new(),
            )
            .unwrap()
        };
        let first = attach(a, 0);
        let second = attach(b, 1);
        let charge = first[&a].loads[0].charge / BLOCK;
        let foreign = second[&b].loads[0].total / BLOCK;
        first[&a].loads[0].set(&mut bytes, 7);
        assert!(recover(&mut bytes));
        let mut missing = bytes.clone();
        block(&mut missing, charge)[0] = 0;
        let mut redirected = bytes.clone();
        write(block(&mut redirected, charge), 8, foreign as u32);
        let mut extra = bytes.clone();
        extra.copy_within(charge * BLOCK..(charge + 1) * BLOCK, 13 * BLOCK);
        write(block(&mut extra, 13), 8, foreign as u32);
        for mut bad in [missing, redirected, extra] {
            let before = bad.clone();
            assert!(!recover(&mut bad));
            assert_eq!(bad, before);
        }
    }

    #[test]
    fn recovery_rejects_overlapping_or_out_of_range_references_without_writes() {
        let key = [5; 32];
        let config = BTreeMap::from([(key, Layout::new(2, crate::ProxyBalance::LeastConn))]);
        let mut bytes = vec![0; BLOCK * 8];
        let bindings = bind(&mut bytes, &config, worker(0, 1), &BTreeMap::new()).unwrap();
        let binding = &bindings[&key];
        let node = binding.nodes[0] / BLOCK;
        let charge = binding.loads[0].charge / BLOCK;
        for (at, value) in [
            (binding.selector - 1 + 4, u32::MAX),
            (node * BLOCK + 4, node as u32),
            (charge * BLOCK + 4, node as u32),
            (charge * BLOCK + 8, node as u32),
        ] {
            let mut bad = bytes.clone();
            write(&mut bad, at, value);
            let before = bad.clone();
            assert!(!recover(&mut bad), "offset {at}");
            assert_eq!(bad, before);
        }
    }

    #[test]
    fn reaping_and_owner_death_rebuild_every_row_and_preserve_the_replacement() {
        let key = [5; 32];
        let config = BTreeMap::from([(key, Layout::new(64, crate::ProxyBalance::LeastConn))]);
        // Two workers, one group, 64 backends, three rows each for two
        // owners and the totals. A third owner requires four more blocks.
        let mut bytes = vec![0; BLOCK * (2 + 1 + 64 + 3 * 3)];
        let a = bind(&mut bytes, &config, worker(0, 1), &BTreeMap::new()).unwrap();
        let b = bind(&mut bytes, &config, worker(1, 2), &BTreeMap::new()).unwrap();
        assert!(bind(&mut bytes, &config, worker(2, 3), &BTreeMap::new()).is_err());
        for (i, load) in a[&key].loads.iter().enumerate() {
            load.set(&mut bytes, i as u32 + 1);
            b[&key].loads[i].set(&mut bytes, i as u32 + 5);
            // Simulate an interruption between charge and total writes.
            write(&mut bytes, load.total, 0);
        }
        assert!(recover(&mut bytes));
        for (i, load) in b[&key].loads.iter().enumerate() {
            assert_eq!(load.active(&bytes), i as u32 + 5);
        }
        let exits = BTreeMap::from([(0, 1)]);
        reap(&mut bytes, &exits);
        let c = bind(&mut bytes, &config, worker(0, 3), &exits).unwrap();
        assert_eq!(c[&key].loads.len(), 64);
        for load in &c[&key].loads {
            assert_eq!(load.active(&bytes), 4);
            load.set(&mut bytes, 7);
        }
        reap(&mut bytes, &exits);
        reap(&mut bytes, &BTreeMap::from([(1, 2)]));
        assert!(recover(&mut bytes));
        for load in &c[&key].loads {
            assert_eq!(load.active(&bytes), 3);
        }
    }

    #[test]
    fn workers_with_identical_groups_share_a_pin_until_the_last_exit() {
        let mut bytes = vec![0; 6 * BLOCK];
        let key = [8; 32];
        let requested = BTreeMap::from([(key, group(2))]);
        let first = bind(&mut bytes, &requested, worker(0, 1), &BTreeMap::new()).unwrap();
        let second = bind(&mut bytes, &requested, worker(1, 2), &BTreeMap::new()).unwrap();
        let offset = first[&key].nodes[0];
        bytes[offset] = 12;
        assert_eq!(offset, second[&key].nodes[0]);
        let members = first[&key].selector - 1 + MEMBERS;
        assert_eq!(bytes[members], 1);
        let next = BTreeMap::from([([9; 32], group(2))]);
        let mut reaped = BTreeMap::from([(0, 1)]);
        assert!(bind(&mut bytes, &next, worker(0, 3), &reaped).is_err());
        assert_eq!(bytes[offset], 12);
        reaped.insert(1, 2);
        assert!(bind(&mut bytes, &next, worker(0, 3), &reaped).is_ok());
    }

    #[test]
    fn only_reaped_workers_free_blocks_and_another_live_configuration_can_keep_the_group() {
        let mut bytes = vec![0; 8 * BLOCK];
        let a = [1; 32];
        let b = [2; 32];
        let c = [3; 32];
        let mut reaped = BTreeMap::new();
        let first = bind(
            &mut bytes,
            &BTreeMap::from([(a, group(2))]),
            worker(9, 1),
            &reaped,
        )
        .unwrap();
        let offset = first[&a].nodes[1];
        bytes[offset] = 45;
        let second = bind(
            &mut bytes,
            &BTreeMap::from([(a, group(2)), (b, group(1))]),
            worker(10, 2),
            &reaped,
        )
        .unwrap();
        assert_eq!(second[&a].nodes[1], offset);
        reaped.insert(9, 1);
        // Two extra free blocks cannot fit a new two-node group and a worker.
        let next = BTreeMap::from([(c, group(2))]);
        assert!(bind(&mut bytes, &next, worker(9, 3), &reaped).is_err());
        assert_eq!(bytes[offset], 45);
        reaped.insert(10, 2);
        let third = bind(&mut bytes, &next, worker(9, 3), &reaped).unwrap();
        assert_eq!(bytes[third[&c].nodes[1]], 0);
        // A delayed notification for the slot's previous incarnation must
        // not make this worker's offsets available to another group.
        let offset = third[&c].nodes[0];
        bytes[offset] = 8;
        bind(
            &mut bytes,
            &BTreeMap::from([(a, group(2))]),
            worker(10, 4),
            &reaped,
        )
        .unwrap();
        assert_eq!(bytes[offset], 8);
    }

    #[test]
    fn failed_candidate_preserves_the_last_published_snapshot_for_respawn() {
        let mut bytes = vec![0; 4 * BLOCK];
        let original = BTreeMap::from([([7; 32], group(2))]);
        let first = bind(&mut bytes, &original, worker(0, 1), &BTreeMap::new()).unwrap();
        bytes[first[&[7; 32]].nodes[0]] = 11;
        let reaped = BTreeMap::from([(0, 1)]);
        let oversized = BTreeMap::from([([8; 32], group(3))]);
        assert!(bind(&mut bytes, &oversized, worker(1, 2), &reaped).is_err());
        let active = bind(&mut bytes, &original, worker(0, 3), &reaped).unwrap();
        assert_eq!(bytes[active[&[7; 32]].nodes[0]], 11);
    }

    #[test]
    fn replacement_reuses_orphaned_snapshots_and_discards_unpublished_nodes() {
        let mut bytes = vec![0; 4 * BLOCK];
        let key = [7; 32];
        let config = BTreeMap::from([(key, group(2))]);
        let first = bind(&mut bytes, &config, worker(0, 1), &BTreeMap::new()).unwrap();
        let offset = first[&key].nodes[0];
        bytes[offset] = 11;
        let next = bind(&mut bytes, &config, worker(0, 2), &BTreeMap::from([(0, 1)])).unwrap();
        assert_eq!(bytes[next[&key].nodes[0]], 11);
        // Interrupted allocation: some nodes were written but the directory
        // block was never published. They must be available on the next scan.
        bytes[next[&key].selector - 1] = 0;
        let last = bind(&mut bytes, &config, worker(0, 3), &BTreeMap::from([(0, 2)])).unwrap();
        assert_eq!(bytes[last[&key].nodes[0]], 0);
    }
}
