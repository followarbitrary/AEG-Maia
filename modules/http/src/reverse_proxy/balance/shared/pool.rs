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

// Idempotent even if a worker died in the middle of a previous recovery.
// Invalidate orphaned rows before any worker block can be reused.
pub(super) fn repair(bytes: &mut [u8]) {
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
        let members = &mut record[MEMBERS..TOTALS];
        for (mask, active) in members.iter_mut().zip(&live) {
            *mask &= active;
        }
        let needed = requested.contains_key(&key);
        if !needed && members.iter().all(|b| *b == 0) {
            record[0] = 0;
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

    // All directory entries being recycled are now unpublished. If a worker
    // dies from here on, its unpublished nodes are free on the next scan.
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
    fence(Ordering::Release);
    let worker_id = free.next().unwrap();
    let record = block(bytes, worker_id);
    record.fill(0);
    record[2..4].copy_from_slice(&(bit as u16).to_ne_bytes());
    record[4..8].copy_from_slice(&(owner.slot as u32).to_ne_bytes());
    record[8..16].copy_from_slice(&owner.incarnation.to_ne_bytes());
    record[16..48].copy_from_slice(keys.as_ref());
    publish(record, WORKER);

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
    Ok(bindings)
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
        repair(&mut bytes);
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
