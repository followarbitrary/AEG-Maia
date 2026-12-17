//! Startup-only allocation in the persistent mapping. A group consumes one
//! directory block and one linked block per node. Workers cache the resulting
//! offsets privately, so scheduling never searches the directory.
use super::{Key, NODE_BYTES};
use ring::digest;
use std::collections::BTreeMap;
use std::sync::atomic::{Ordering, fence};

pub(super) const BLOCK: usize = 8 + 2 * NODE_BYTES;
const WORKER: u8 = 1;
const GROUP: u8 = 2;
// Directory block: commit byte, snapshot selector, node count, padding,
// first node index, SHA-256 key, bitmap of live configurations using this group.
const MEMBERS: usize = 40;
const MASK_BYTES: usize = BLOCK - MEMBERS;
const _: () = assert!(MASK_BYTES * 8 >= 258); // active, candidate, 256 draining

#[derive(Debug, Clone)]
pub(super) struct Binding {
    pub(super) selector: usize,
    pub(super) nodes: Vec<usize>,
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
    requested: &BTreeMap<Key, usize>,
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
    let mut occupied = vec![false; bytes.len() / BLOCK];
    let mut live = [0u8; MASK_BYTES];
    let mut current = None;
    for (i, record) in bytes.chunks_exact_mut(BLOCK).enumerate() {
        if record[0] != WORKER {
            continue;
        }
        let slot = index(record);
        let incarnation = u64::from_ne_bytes(record[8..16].try_into().unwrap());
        if reaped.get(&slot).is_some_and(|&last| incarnation <= last) {
            record[0] = 0;
            continue;
        }
        occupied[i] = true;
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
        let members = &mut record[MEMBERS..];
        for (mask, active) in members.iter_mut().zip(&live) {
            *mask &= active;
        }
        let needed = requested.contains_key(&key);
        if !needed && members.iter().all(|b| *b == 0) {
            record[0] = 0;
            continue;
        }
        occupied[i] = true;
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
        .filter(|(key, _)| !bindings.contains_key(*key))
        .map(|(_, count)| 1 + count)
        .sum::<usize>();
    if free.clone().count() < required {
        return Err("HTTP upstream pool exhausted while previous workers are still live".into());
    }
    fence(Ordering::Release);
    let record = block(bytes, free.next().unwrap());
    record[2..4].copy_from_slice(&(bit as u16).to_ne_bytes());
    record[4..8].copy_from_slice(&(owner.slot as u32).to_ne_bytes());
    record[8..16].copy_from_slice(&owner.incarnation.to_ne_bytes());
    record[16..48].copy_from_slice(keys.as_ref());
    publish(record, WORKER);

    for (&key, &count) in requested {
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
        let record = block(bytes, id);
        record.fill(0);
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
            },
        );
    }
    Ok(bindings)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn worker(slot: usize, incarnation: u64) -> Owner {
        Owner { slot, incarnation }
    }

    #[test]
    fn workers_with_identical_groups_share_a_pin_until_the_last_exit() {
        let mut bytes = vec![0; 6 * BLOCK];
        let key = [8; 32];
        let requested = BTreeMap::from([(key, 2)]);
        let first = bind(&mut bytes, &requested, worker(0, 1), &BTreeMap::new()).unwrap();
        let second = bind(&mut bytes, &requested, worker(1, 2), &BTreeMap::new()).unwrap();
        let offset = first[&key].nodes[0];
        bytes[offset] = 12;
        assert_eq!(offset, second[&key].nodes[0]);
        let members = first[&key].selector - 1 + MEMBERS;
        assert_eq!(bytes[members], 1);
        let next = BTreeMap::from([([9; 32], 2)]);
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
        let first = bind(&mut bytes, &BTreeMap::from([(a, 2)]), worker(9, 1), &reaped).unwrap();
        let offset = first[&a].nodes[1];
        bytes[offset] = 45;
        let second = bind(
            &mut bytes,
            &BTreeMap::from([(a, 2), (b, 1)]),
            worker(10, 2),
            &reaped,
        )
        .unwrap();
        assert_eq!(second[&a].nodes[1], offset);
        reaped.insert(9, 1);
        // Two extra free blocks cannot fit a new two-node group and a worker.
        let next = BTreeMap::from([(c, 2)]);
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
            &BTreeMap::from([(a, 2)]),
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
        let config = BTreeMap::from([(key, 2)]);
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
