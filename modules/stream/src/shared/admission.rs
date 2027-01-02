//! A row combines all live connections for an IP, listener and worker.
//! New rows publish their identity last. Changing a count overwrites the
//! inactive copy and then switches a single byte, so interrupted updates
//! cannot partially refund a lease held by a different worker.
use super::{Exits, Key, Owner, put, read, wide, write};
use ring::digest;
use std::{
    net::IpAddr,
    sync::atomic::{Ordering, fence},
};

pub(super) const ROW: usize = 40;
const TOMBSTONE: u8 = 3;
const PROBE_LIMIT: usize = 512;

pub(super) fn identity(listener: &str, ip: IpAddr) -> Key {
    let mut hash = digest::Context::new(&digest::SHA256);
    hash.update(listener.as_bytes());
    // Keep the address at a fixed width and unify IPv4-mapped clients.
    let addr = match ip {
        IpAddr::V4(ip) => ip.to_ipv6_mapped(),
        IpAddr::V6(ip) => ip,
    };
    hash.update(&addr.octets());
    hash.finish().as_ref()[..16].try_into().unwrap()
}

fn owner(row: &[u8]) -> Owner {
    Owner {
        slot: read(row, 4),
        incarnation: wide(row, 8),
    }
}

fn count(row: &[u8]) -> u32 {
    read(row, if row[0] == 1 { 32 } else { 36 })
}

fn set(row: &mut [u8], value: u32) {
    let second = row[0] == 1;
    write(row, if second { 36 } else { 32 }, value);
    fence(Ordering::Release);
    row[0] = if second { 2 } else { 1 };
}

pub(super) fn reserve(bytes: &mut [u8], key: Key, worker: Owner, limit: usize) -> Option<usize> {
    let capacity = bytes.len() / ROW;
    let start = wide(&key, 0) as usize % capacity;
    let mut free = None;
    let mut current = None;
    let mut total = 0u64;
    // Workers probe the same bounded window. Stop at the first never-used
    // row, but include every incarnation following an interior tombstone.
    for step in 0..capacity.min(PROBE_LIMIT) {
        let at = ((start + step) % capacity) * ROW;
        let row = &bytes[at..at + ROW];
        if row[0] == 0 || row[0] == TOMBSTONE {
            free.get_or_insert(at);
            if row[0] == 0 {
                break;
            }
        } else if row[16..32] == key {
            total += u64::from(count(row));
            if total >= limit as u64 {
                return None;
            }
            if owner(row) == worker {
                current = Some(at);
            }
        }
    }
    let at = if let Some(at) = current {
        let row = &mut bytes[at..at + ROW];
        set(row, count(row).checked_add(1)?);
        at
    } else {
        let at = free?;
        let row = &mut bytes[at..at + ROW];
        write(row, 4, worker.slot);
        put(row, 8, worker.incarnation);
        row[16..32].copy_from_slice(&key);
        set(row, 1);
        at
    };
    Some(at)
}

pub(super) fn release(bytes: &mut [u8], at: usize, worker: Owner) {
    let row = &mut bytes[at..at + ROW];
    if !matches!(row[0], 1 | 2) || owner(row) != worker {
        return;
    }
    let remaining = count(row) - 1;
    if remaining != 0 {
        set(row, remaining);
        return;
    }
    // Clear a trailing run of tombstones when possible. Never expose a
    // hole before a live row that originally collided with this one.
    let capacity = bytes.len() / ROW;
    let end = capacity * ROW;
    bytes[at] = TOMBSTONE;
    // Once the table fills, it can have no never-used row even after
    // every lease is released. A whole lookup window of tombstones is
    // also safe: no live entry can have probed through its first slot.
    let mut next = (at + ROW) % end;
    for _ in 1..capacity.min(PROBE_LIMIT) {
        match bytes[next] {
            0 => break,
            TOMBSTONE => next = (next + ROW) % end,
            _ => return,
        }
    }
    let previous = |offset| if offset == 0 { end - ROW } else { offset - ROW };
    let mut tail = if bytes[next] == 0 { previous(next) } else { at };
    for _ in 0..capacity.min(PROBE_LIMIT) {
        if bytes[tail] != TOMBSTONE {
            break;
        }
        bytes[tail] = 0;
        tail = previous(tail);
    }
}

pub(super) fn reap(data: &mut [u8], exits: &Exits, start: usize, startup: bool) -> usize {
    let end = if startup {
        data.len()
    } else {
        data.len().min(start + 512 * ROW)
    };
    for row in data[start..end].chunks_exact_mut(ROW) {
        if matches!(row[0], 1 | 2) && owner(row).exited(exits) {
            row[0] = TOMBSTONE;
        }
    }
    if end == data.len() { usize::MAX } else { end }
}
