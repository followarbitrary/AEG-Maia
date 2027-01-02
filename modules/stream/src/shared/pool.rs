//! Fixed-size backend records and worker membership rows. A worker caches
//! offsets only after publishing its membership. Reuse requires a confirmed
//! worker exit for every owner of the old key. No pointers enter the mapping.
use super::{Balance, Exits, Health, Key, Owner, put, read, wide, write};
use std::{
    cmp::Ordering,
    collections::HashSet,
    sync::atomic::{Ordering::Release, fence},
};

pub(super) const BLOCK: usize = 128;
const NODE: u8 = 1;
const MEMBER: u8 = 2;
// Both records start with kind, selector, selector, ordinal, active/slot,
// group key. A member appends incarnation and (node offset, charge) pairs.
// A node appends two credits and two 44-byte health states.
const PER_ROW: usize = (BLOCK - 32) / 8;
const ACTIVE: usize = 4;

fn owner(row: &[u8]) -> Owner {
    Owner {
        slot: read(row, 4),
        incarnation: wide(row, 24),
    }
}

fn key(row: &[u8]) -> Key {
    row[8..24].try_into().unwrap()
}

pub(super) fn rows(len: usize, mode: Balance) -> usize {
    if mode == Balance::LeastConn && len > 1 {
        len.div_ceil(PER_ROW)
    } else {
        1
    }
}

pub(super) struct Layout {
    worker: Owner,
    nodes: Vec<usize>,
    charges: Vec<usize>,
}

fn publish(row: &mut [u8], kind: u8) {
    fence(Release);
    row[0] = kind;
}

pub(super) fn bind(
    bytes: &mut [u8],
    id: Key,
    worker: Owner,
    len: usize,
    mode: Balance,
) -> Result<Layout, String> {
    let mut nodes = vec![usize::MAX; len];
    let mut members = vec![usize::MAX; rows(len, mode)];
    let mut free = Vec::with_capacity(nodes.len() + members.len());
    let mut need = nodes.len() + members.len();
    for (i, row) in bytes.chunks_exact(BLOCK).enumerate() {
        let index = row[3] as usize;
        let slot = match row[0] {
            0 if free.len() < need => {
                free.push(i * BLOCK);
                continue;
            }
            NODE if key(row) == id => nodes.get_mut(index),
            MEMBER if key(row) == id && owner(row) == worker => members.get_mut(index),
            _ => continue,
        };
        let slot = slot.ok_or("invalid stream row index")?;
        if *slot != usize::MAX {
            return Err("duplicate stream row".into());
        }
        *slot = i * BLOCK;
        need -= 1;
    }
    if free.len() < need {
        // Keep inactive configurations warm for replacement workers until we
        // actually need the space. Never reuse an active generation's rows.
        let pinned: HashSet<_> = bytes
            .chunks_exact(BLOCK)
            .filter(|row| row[0] == MEMBER)
            .map(key)
            .collect();
        for (i, row) in bytes.chunks_exact_mut(BLOCK).enumerate() {
            if row[0] == NODE && key(row) != id && !pinned.contains(&key(row)) {
                row[0] = 0;
                free.push(i * BLOCK);
            }
        }
        if free.len() < need {
            return Err("Stream shared scheduling zone full across generations. Drain older workers or increase memory.region_bytes (256 KiB scheduling cap)".into());
        }
    }
    fence(Release);
    for (index, slot) in nodes.iter_mut().enumerate() {
        if *slot != usize::MAX {
            continue;
        }
        *slot = free.pop().unwrap();
        let row = &mut bytes[*slot..][..BLOCK];
        row.fill(0);
        row[3] = index as u8;
        row[8..24].copy_from_slice(&id);
        publish(row, NODE);
    }
    let counted = mode == Balance::LeastConn && len > 1;
    let mut charges = Vec::with_capacity(if counted { len } else { 0 });
    for (index, slot) in members.into_iter().enumerate() {
        let new = slot == usize::MAX;
        let at = if new { free.pop().unwrap() } else { slot };
        let row = &mut bytes[at..][..BLOCK];
        if new {
            row.fill(0);
            row[3] = index as u8;
            write(row, 4, worker.slot);
            row[8..24].copy_from_slice(&id);
            put(row, 24, worker.incarnation);
        }
        if counted {
            for (i, node) in nodes.iter().skip(index * PER_ROW).take(PER_ROW).enumerate() {
                if new {
                    write(row, 32 + i * 8, *node as u32);
                }
                charges.push(at + 36 + i * 8);
            }
        }
        if new {
            publish(row, MEMBER);
        }
    }
    Ok(Layout {
        nodes,
        charges,
        worker,
    })
}

// Only the owner writes its own charges. If a worker dies between updating
// that row and its node's cached total, reconstruct totals idempotently.
pub(super) fn repair(data: &mut [u8]) -> bool {
    for row in data.chunks_exact_mut(BLOCK) {
        match row[0] {
            NODE if row[1] <= 1 && row[2] <= 1 => write(row, ACTIVE, 0),
            0 | MEMBER => (),
            _ => return false,
        }
    }
    for offset in (0..data.len()).step_by(BLOCK) {
        if data[offset] != MEMBER {
            continue;
        }
        for i in 0..PER_ROW {
            let at = offset + 32 + i * 8;
            let count = read(data, at + 4);
            if count == 0 {
                continue;
            }
            let node = read(data, at) as usize;
            if node >= data.len()
                || node % BLOCK != 0
                || data[node] != NODE
                || key(&data[offset..]) != key(&data[node..])
                || data[node + 3] as usize != data[offset + 3] as usize * PER_ROW + i
            {
                return false;
            }
            let Some(total) = read(data, node + ACTIVE).checked_add(count) else {
                return false;
            };
            write(data, node + ACTIVE, total);
        }
    }
    true
}

pub(super) fn reap(data: &mut [u8], exits: &Exits) -> bool {
    let mut changed = false;
    for row in data.chunks_exact_mut(BLOCK) {
        if row[0] == MEMBER && owner(row).exited(exits) {
            row[0] = 0;
            changed = true;
        }
    }
    !changed || repair(data)
}

struct State {
    down_until: u64,
    probe_at: u64,
    nonce: u64,
    epoch: u64,
    fails: u32,
    missed: u32,
    successes: u32,
}

impl State {
    fn load(data: &[u8], offset: usize) -> Self {
        let at = offset + 40 + 44 * data[offset + 2] as usize;
        Self {
            down_until: wide(data, at),
            probe_at: wide(data, at + 8),
            nonce: wide(data, at + 16),
            epoch: wide(data, at + 24),
            fails: read(data, at + 32),
            missed: read(data, at + 36),
            successes: read(data, at + 40),
        }
    }

    fn commit(self, data: &mut [u8], offset: usize) {
        let select = 1 - data[offset + 2];
        let at = offset + 40 + 44 * select as usize;
        put(data, at, self.down_until);
        put(data, at + 8, self.probe_at);
        put(data, at + 16, self.nonce);
        put(data, at + 24, self.epoch);
        write(data, at + 32, self.fails);
        write(data, at + 36, self.missed);
        write(data, at + 40, self.successes);
        fence(Release);
        data[offset + 2] = select;
    }
}

pub(super) enum Report {
    Cancelled {
        nonce: u64,
    },
    Passive {
        success: bool,
        epoch: Option<u64>,
        now: u64,
    },
    Active {
        success: bool,
        nonce: u64,
        epoch: u64,
        now: u64,
        interval: u64,
    },
}

impl Layout {
    pub(super) fn counted(&self) -> bool {
        !self.charges.is_empty()
    }

    fn choose(
        &self,
        data: &mut [u8],
        mut mask: u64,
        order: &[usize],
        weights: &[u16],
    ) -> Option<usize> {
        if mask == 0 {
            return None;
        }
        if !order.is_empty() {
            return order.iter().copied().find(|&i| mask & (1 << i) != 0);
        }
        if self.counted() {
            let mut tied = 0;
            let (mut load, mut weight) = (u64::from(u32::MAX) + 1, 1);
            while mask != 0 {
                let i = mask.trailing_zeros() as usize;
                mask &= mask - 1;
                let current = u64::from(read(data, self.nodes[i] + ACTIVE));
                let w = u64::from(weights[i]);
                match (current * weight).cmp(&(load * w)) {
                    Ordering::Less => {
                        tied = 1 << i;
                        load = current;
                        weight = w;
                    }
                    Ordering::Equal => tied |= 1 << i,
                    Ordering::Greater => (),
                }
            }
            mask = tied;
        }
        if mask.is_power_of_two() {
            return Some(mask.trailing_zeros() as usize);
        }
        // The first node's selector publishes all credits at once, including
        // unchanged credits belonging to currently unavailable nodes.
        let selector = self.nodes[0] + 1;
        let old = 24 + 8 * data[selector] as usize;
        let next = 56 - old;
        let mut high = i64::MIN;
        let mut winner = 0;
        let mut sum = 0;
        for (i, &offset) in self.nodes.iter().enumerate() {
            let mut credit = wide(data, offset + old) as i64;
            if mask & (1 << i) != 0 {
                let weight = i64::from(weights[i]);
                sum += weight;
                credit += weight;
                if credit > high {
                    high = credit;
                    winner = i;
                }
            }
            put(data, offset + next, credit as u64);
        }
        put(data, self.nodes[winner] + next, (high - sum) as u64);
        fence(Release);
        data[selector] ^= 1;
        Some(winner)
    }

    pub(super) fn reserve(
        &self,
        data: &mut [u8],
        mut mask: u64,
        order: &[usize],
        weights: &[u16],
        health: Health,
        now: u64,
    ) -> Option<(usize, u64, u64)> {
        mask &= u64::MAX >> (64 - self.nodes.len());
        let mut unchecked = mask;
        while unchecked != 0 {
            let index = unchecked.trailing_zeros() as usize;
            unchecked &= unchecked - 1;
            let state = State::load(data, self.nodes[index]);
            if state.down_until > now || state.missed >= health.fall {
                mask &= !(1 << index);
            }
        }
        let index = self.choose(data, mask, order, weights)?;
        let node = self.nodes[index];
        if self.counted() {
            let total = read(data, node + ACTIVE).checked_add(1)?;
            let charge = self.charges[index];
            write(data, charge, read(data, charge) + 1);
            write(data, node + ACTIVE, total);
        }
        // Keep all eligible peers, including those with higher current load.
        // Suppressed nodes must not consume a slice of the dial budget.
        Some((index, State::load(data, node).epoch, mask))
    }

    pub(super) fn release(&self, data: &mut [u8], index: usize) {
        let charge = self.charges[index];
        let row = &data[charge / BLOCK * BLOCK..];
        if row[0] != MEMBER || owner(row) != self.worker {
            return;
        }
        let total = self.nodes[index] + ACTIVE;
        write(data, charge, read(data, charge) - 1);
        write(data, total, read(data, total) - 1);
    }

    pub(super) fn claim(
        &self,
        data: &mut [u8],
        index: usize,
        now: u64,
        timeout: u64,
    ) -> Option<(u64, u64)> {
        let offset = self.nodes[index];
        let mut state = State::load(data, offset);
        if state.probe_at > now {
            return None;
        }
        // Odd nonces are outstanding. A dead worker can only delay the
        // successor until the bounded probe timeout plus a scheduling grace.
        let nonce = state.nonce.wrapping_add(1) | 1;
        let epoch = state.epoch;
        state.nonce = nonce;
        state.probe_at = now.saturating_add(timeout).saturating_add(50);
        state.commit(data, offset);
        Some((nonce, epoch))
    }

    pub(super) fn report(&self, data: &mut [u8], index: usize, policy: Health, report: &Report) {
        let offset = self.nodes[index];
        let mut state = State::load(data, offset);
        match *report {
            Report::Cancelled { nonce } => {
                if state.nonce != nonce {
                    return;
                }
                state.nonce = nonce.wrapping_add(1);
                state.probe_at = 0;
            }
            Report::Passive {
                success,
                epoch,
                now,
            } => {
                if epoch.is_some_and(|generation| generation != state.epoch)
                    || now < state.down_until
                {
                    return;
                }
                if success {
                    if state.fails == 0 {
                        return;
                    }
                    state.fails = 0;
                } else {
                    state.fails = state.fails.saturating_add(1);
                    if state.fails >= policy.max_fails {
                        state.fails = 0;
                        state.successes = 0;
                        state.down_until = now.saturating_add(policy.fail_timeout_ms);
                        state.epoch = state.epoch.wrapping_add(1);
                    }
                }
            }
            Report::Active {
                success,
                nonce,
                epoch,
                now,
                interval,
            } => {
                if state.nonce != nonce {
                    return;
                }
                state.nonce = nonce.wrapping_add(1);
                state.probe_at = now.saturating_add(interval);
                if success {
                    if state.missed < policy.fall {
                        state.missed = 0;
                    }
                    // A peer can eject this node while the probe or its
                    // deferred report is pending. Only newer probes can
                    // establish recovery, even with rise = 1.
                    if state.epoch == epoch {
                        state.successes = state.successes.saturating_add(1);
                        if state.successes >= policy.rise {
                            state.missed = 0;
                            state.fails = 0;
                            state.down_until = 0;
                        }
                    }
                } else {
                    state.successes = 0;
                    state.missed = state.missed.saturating_add(1);
                    if state.missed == policy.fall {
                        state.epoch = state.epoch.wrapping_add(1);
                    }
                }
            }
        }
        state.commit(data, offset);
    }
}
