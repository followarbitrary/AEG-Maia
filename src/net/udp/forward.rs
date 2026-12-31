//! One producer (the receiving worker) and one consumer (the owner) per
//! remote (reader, partition). No process-local pointers enter the mapping.
//! A returned block can be reused immediately. Descriptor reuse additionally
//! requires the continuous business completion cursor to have passed it.
use crate::memory::{Region, ZoneSpec};
use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{
    AtomicU64,
    Ordering::{AcqRel, Acquire, Relaxed, Release, SeqCst},
};

mod layout;
mod packet;
mod partition;
#[cfg(test)]
mod tests;
pub(crate) mod wake;
#[cfg(all(windows, test))]
mod windows;

use layout::{Bank, Layout, Roster};
use packet::{Block, Descriptor, Pool};

const SIZES: [usize; 3] = [2048, 8192, 65536];
const HEADER: usize = 32; // words per ring, separate cache lines for cursors
const DESCRIPTOR: usize = 24;
const PUBLISHED: usize = 0;
const RETURNED: usize = 8;
const SETTLED: usize = 16;
const NOTICES: usize = 24;
const CREDITS: usize = 25;
const RECLAIM_BUDGET: usize = 8;
const COMPLETE: usize = DESCRIPTOR - 1;
const WRITING: usize = 1;
const DETACHED: usize = 2;
const READING: usize = 9;

// Mark the local endpoint before checking its peer. Retirement first closes
// that peer, then checks these words. With SeqCst both checks cannot miss.
// This is not a lock. Neither participant ever waits for the other.
struct Visit<'a>(&'a AtomicU64);

impl<'a> Visit<'a> {
    fn begin(flag: &'a AtomicU64) -> Self {
        flag.store(1, SeqCst);
        Self(flag)
    }
}

impl Drop for Visit<'_> {
    fn drop(&mut self) {
        self.0.store(0, SeqCst);
    }
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Plan {
    pub(crate) max_receivers: usize,
    pub(crate) partitions: usize,
    pub(crate) descriptors: usize,
    pub(crate) blocks: [usize; 3],
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Packet {
    pub(crate) peer: SocketAddr,
    pub(crate) local: SocketAddr,
    pub(crate) interface: u32,
    pub(crate) sequence: u64,
    pub(crate) received_ms: u64,
    pub(crate) delete_seq: u64,
    pub(crate) route_sample: u64,
}

/// Local capability. Issued only after a complete private copy has been made.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Ticket {
    receiver: u64,
    target_access: u64,
    pub(super) q: usize,
    pub(super) source: usize,
    pub(super) source_access: u64,
    sequence: u64,
    pub(super) more: bool,
}

/// Producer-private ledger. A peer change reclaims only this direction.
/// The supervisor must have secured both ends before permitting that change.
struct Output {
    peer: u64,
    reserved: usize,
    reclaimed: u64,
    loans: std::collections::VecDeque<Option<Block>>,
}

impl Output {
    fn release(&mut self, pool: &mut Pool, count: usize) -> io::Result<()> {
        if count > self.loans.len() {
            return Err(invalid("UDP return beyond publication"));
        }
        match count {
            0 => {}
            1 => {
                if let Some(block) = self.loans.pop_front().unwrap() {
                    pool.release(block);
                }
            }
            _ => {
                for block in self.loans.drain(..count).flatten() {
                    pool.release(block);
                }
            }
        }
        Ok(())
    }

    fn reclaim(&mut self, pool: &mut Pool, peer: u64, ring: &[AtomicU64]) -> io::Result<()> {
        if self.peer != peer {
            self.release(pool, self.loans.len())?;
            self.reclaimed = 0;
            self.peer = peer;
        }
        if peer == 0 {
            return Ok(());
        }
        let returned = ring[RETURNED].load(Acquire);
        let count = returned
            .checked_sub(self.reclaimed)
            .and_then(|n| usize::try_from(n).ok())
            .ok_or_else(|| invalid("UDP return cursor regressed"))?;
        self.release(pool, count)?;
        self.reclaimed = returned;
        Ok(())
    }
}

pub(crate) struct Forward {
    bank: Bank,
    layout: Layout,
    roster: Roster,
    generation: u64,
    revision: u64,
    reader: usize,
    access: u64,
    // A ticket from another attachment, even a different listener with the
    // same generation and access IDs, must never settle our descriptor.
    receiver: u64,
    pool: Pool,
    outputs: Vec<Output>,
    reclaim_cursor: usize,
    wake: Option<std::sync::Arc<wake::Wake>>,
}

fn descriptor(ring: &[AtomicU64], depth: usize, sequence: u64) -> &[AtomicU64] {
    let slot = ((sequence - 1) % depth as u64) as usize;
    let start = HEADER + slot * DESCRIPTOR;
    &ring[start..start + DESCRIPTOR]
}

impl Forward {
    fn validate(&self, words: &[AtomicU64]) -> io::Result<()> {
        if self.revision != Layout::revision(words)
            || self.generation != Layout::generation(words)
            || Layout::access(words, self.reader) != self.access
        {
            return Err(invalid("expired UDP forwarding attachment"));
        }
        Ok(())
    }

    /// Installed identity only. Routing and read grants remain external.
    pub(crate) fn access(&self, reader: usize) -> io::Result<Option<u64>> {
        let words = self.bank.words()?;
        self.validate(words)?;
        if reader >= self.roster.workers {
            return Err(invalid("invalid UDP reader"));
        }
        if reader == self.reader {
            return Ok(Some(self.access));
        }
        let access = Layout::access(words, reader);
        Ok((access != 0).then_some(access))
    }

    pub(crate) fn sample(&self, sampled: &mut [u64], previous: &mut Option<u64>) -> io::Result<()> {
        let words = self.bank.words()?;
        self.validate(words)?;
        if sampled.len() != self.layout.plan.partitions {
            return Err(invalid("invalid UDP sample length"));
        }
        // In a stable roster this is one shared load, independent of worker
        // count. Read the stamp first so concurrent changes force a refresh
        // next time. Publication still checks the sampled owner's exact ID.
        let changes = Layout::changes(words);
        if *previous == Some(changes) {
            return Ok(());
        }
        for (q, access) in sampled.iter_mut().enumerate() {
            *access = self.layout.target(words, self.roster, q);
        }
        *previous = Some(changes);
        Ok(())
    }

    /// Never waits for space. False means no publication (backpressure or
    /// changed peer). Do not retag an old datagram for a replacement owner.
    pub(crate) fn try_send(
        &mut self,
        q: usize,
        target_access: u64,
        packet: &Packet,
        payload: &[u8],
    ) -> io::Result<bool> {
        let words = self.bank.words()?;
        self.validate(words)?;
        let plan = self.layout.plan;
        if q >= plan.partitions || self.roster.owner(q) == self.reader {
            return Err(invalid("invalid UDP forwarding destination"));
        }
        let target = self.roster.owner(q);
        let ring = self.layout.ring(words, self.roster, self.reader, q);
        let _visit = Visit::begin(&ring[WRITING]);
        let peer = self.layout.target(words, self.roster, q);
        self.outputs[q].reclaim(&mut self.pool, peer, ring)?;
        if peer == 0 || target_access != peer {
            return Ok(false);
        }
        let published = ring[PUBLISHED].load(Relaxed);
        let settled = ring[SETTLED].load(Acquire);
        let pending = published
            .checked_sub(settled.min(self.outputs[q].reclaimed))
            .ok_or_else(|| invalid("invalid UDP completion cursor"))?;
        if pending >= plan.descriptors as u64 {
            return Ok(false);
        }
        let sequence = published
            .checked_add(1)
            .ok_or_else(|| invalid("UDP publication counter exhausted"))?;
        let block = if payload.is_empty() {
            None
        } else {
            let class = SIZES
                .iter()
                .position(|size| *size >= payload.len())
                .ok_or_else(|| invalid("oversized UDP datagram"))?;
            let reserved = self.outputs[q].reserved;
            if !self.pool.available(class, reserved) && plan.blocks[class] > self.pool.reserved() {
                // A different owner might have returned shared capacity.
                // Rotate on pressure and avoid touching idle ring headers.
                for _ in 0..RECLAIM_BUDGET.min(self.outputs.len()) {
                    let other = self.reclaim_cursor;
                    self.reclaim_cursor = (other + 1) % self.outputs.len();
                    let output = &mut self.outputs[other];
                    if other != q && !output.loans.is_empty() {
                        let other_ring = self.layout.ring(words, self.roster, self.reader, other);
                        let _visit = Visit::begin(&other_ring[WRITING]);
                        output.reclaim(
                            &mut self.pool,
                            self.layout.target(words, self.roster, other),
                            other_ring,
                        )?;
                        if self.pool.available(class, reserved) {
                            break;
                        }
                    }
                }
            }
            let Some(block) = self.pool.take(class, reserved) else {
                return Ok(false);
            };
            Some(block)
        };
        let slot = descriptor(ring, plan.descriptors, sequence);
        let entry = Descriptor {
            sequence,
            source_access: self.access,
            target_access,
            q,
        };
        if let Err(error) = entry.write(
            slot,
            packet,
            payload,
            block,
            self.layout.pool(words, self.reader),
        ) {
            if let Some(block) = block {
                self.pool.release(block);
            }
            return Err(error);
        }
        self.outputs[q].loans.push_back(block);
        // All metadata, the complete payload and its tag precede this store.
        ring[PUBLISHED].store(sequence, Release);
        let ((r, group), bit) = self.roster.notice(self.reader, q);
        self.layout.ring(words, self.roster, r, group)[NOTICES].fetch_or(bit, SeqCst);
        // Wake directory entries belong to a process, independent of q.
        self.notify(target, Layout::access(words, target))?;
        Ok(true)
    }

    #[cfg(test)]
    pub(crate) fn try_recv(
        &mut self,
        source: usize,
        source_access: u64,
        q: usize,
        dst: &mut [u8],
    ) -> io::Result<Option<(Ticket, Packet, usize)>> {
        self.recv_from(source, Some(source_access), q, dst)
    }

    /// Pin the current producer inside READING. A stale hint never supplies
    /// authority. A short destination leaves the whole datagram in place.
    pub(super) fn recv_from(
        &mut self,
        source: usize,
        expected: Option<u64>,
        q: usize,
        dst: &mut [u8],
    ) -> io::Result<Option<(Ticket, Packet, usize)>> {
        let words = self.bank.words()?;
        self.validate(words)?;
        let plan = self.layout.plan;
        if source >= self.roster.workers
            || source == self.reader
            || q >= plan.partitions
            || self.roster.owner(q) != self.reader
        {
            return Err(invalid("invalid UDP forwarding source"));
        }
        let ring = self.layout.ring(words, self.roster, source, q);
        let _visit = Visit::begin(&ring[READING]);
        let target_access = self.layout.target(words, self.roster, q);
        let source_access = Layout::access(words, source);
        if target_access == 0
            || source_access == 0
            || expected.is_some_and(|access| access != source_access)
        {
            return Ok(None);
        }
        let published = ring[PUBLISHED].load(Acquire);
        let returned = ring[RETURNED].load(Relaxed);
        if returned == published {
            return Ok(None);
        }
        if returned > published || published - returned > plan.descriptors as u64 {
            return Err(invalid("invalid UDP publication cursor"));
        }
        let sequence = returned + 1;
        let entry = Descriptor {
            sequence,
            source_access,
            target_access,
            q,
        };
        let (packet, len) = entry.read(
            descriptor(ring, plan.descriptors, sequence),
            dst,
            self.layout.pool(words, source),
        )?;
        let ticket = Ticket {
            receiver: self.receiver,
            target_access,
            source,
            source_access,
            q,
            sequence,
            more: sequence < published,
        };
        ring[RETURNED].store(sequence, Release);
        self.notify_credit(words, source, source_access, q)?;
        Ok(Some((ticket, packet, len)))
    }

    /// Only acknowledge an actual business terminal state. Out-of-order
    /// completions occupy their original descriptor until holes close.
    pub(crate) fn settle(&mut self, ticket: Ticket) -> io::Result<()> {
        let words = self.bank.words()?;
        self.validate(words)?;
        if ticket.receiver != self.receiver {
            return Err(invalid("foreign UDP completion"));
        }
        let epoch = self.layout.epoch(words, ticket.q).load(SeqCst) & !layout::INSTALLING;
        let epoch = if epoch == 0 { self.access } else { epoch };
        if ticket.target_access != epoch
            || Layout::installed(words, ticket.source) != ticket.source_access
        {
            return Err(invalid("stale UDP completion"));
        }
        let ring = self
            .layout
            .ring(words, self.roster, ticket.source, ticket.q);
        let mut settled = ring[SETTLED].load(Relaxed);
        let returned = ring[RETURNED].load(Relaxed);
        let depth = self.layout.plan.descriptors;
        if ticket.sequence <= settled
            || ticket.sequence > returned
            || returned - settled > depth as u64
        {
            return Err(invalid("UDP completion outside its window"));
        }
        let done = |n| &descriptor(ring, depth, n)[COMPLETE];
        if done(ticket.sequence).swap(ticket.sequence, Relaxed) != 0 {
            return Err(invalid("duplicate UDP completion"));
        }
        if ticket.sequence == settled + 1 {
            settled += 1;
            while settled < returned && done(settled + 1).load(Relaxed) == settled + 1 {
                settled += 1;
            }
            ring[SETTLED].store(settled, Release);
            self.notify_credit(words, ticket.source, ticket.source_access, ticket.q)?;
        }
        Ok(())
    }

    // One bitmap per 64 target partitions for each source, stored in
    // that source's first non-local ring in the group. A group consisting
    // solely of local partitions needs no notification storage.
    fn credits<'a>(
        &self,
        words: &'a [AtomicU64],
        source: usize,
        group: usize,
    ) -> Option<&'a AtomicU64> {
        let q = group + usize::from(self.roster.owner(group) == source);
        (self.roster.workers > 1 && q < self.layout.plan.partitions)
            .then(|| &self.layout.ring(words, self.roster, source, q)[CREDITS])
    }

    pub(super) fn wait_credit(&self, waiting: bool) -> io::Result<()> {
        let words = self.bank.words()?;
        self.validate(words)?;
        Layout::wake(words, self.layout.plan.max_receivers, self.reader)[wake::WAITING]
            .store(if waiting { self.access } else { 0 }, SeqCst);
        Ok(())
    }
    fn notify_credit(
        &self,
        words: &[AtomicU64],
        source: usize,
        access: u64,
        q: usize,
    ) -> io::Result<()> {
        if Layout::wake(words, self.layout.plan.max_receivers, source)[wake::WAITING].load(SeqCst)
            == access
        {
            let bit = 1u64 << (q % 64);
            self.credits(words, source, q & !63)
                .unwrap()
                .fetch_or(bit, SeqCst);
            self.notify(source, access)?;
        }
        Ok(())
    }
    pub(super) fn reclaim_credits(&mut self) -> io::Result<bool> {
        let words = self.bank.words()?;
        self.validate(words)?;
        let mut notified = false;
        for group in (0..self.layout.plan.partitions).step_by(64) {
            let Some(credit) = self.credits(words, self.reader, group) else {
                continue;
            };
            if credit.load(SeqCst) == 0 {
                continue;
            }
            let mut bits = credit.swap(0, SeqCst);
            notified |= bits != 0;
            while bits != 0 {
                let q = group + bits.trailing_zeros() as usize;
                if q >= self.outputs.len() || self.roster.owner(q) == self.reader {
                    return Err(invalid("invalid UDP credit hint"));
                }
                let ring = self.layout.ring(words, self.roster, self.reader, q);
                let _visit = Visit::begin(&ring[WRITING]);
                self.outputs[q].reclaim(
                    &mut self.pool,
                    self.layout.target(words, self.roster, q),
                    ring,
                )?;
                bits &= bits - 1;
            }
        }
        Ok(notified)
    }
    pub(super) fn credit_signalled(
        &mut self,
        staged: impl Iterator<Item = (usize, u64, usize)>,
    ) -> io::Result<bool> {
        let words = self.bank.words()?;
        self.validate(words)?;
        if (0..self.layout.plan.partitions).step_by(64).any(|group| {
            self.credits(words, self.reader, group)
                .is_some_and(|c| c.load(SeqCst) != 0)
        }) {
            return Ok(true);
        }
        // Only a blocked producer about to sleep takes this slow path.
        // Shared spare blocks can have been returned by a sibling just
        // before WAITING was published. No later traffic need arrive.
        for (q, output) in self.outputs.iter_mut().enumerate() {
            if output.loans.is_empty() {
                continue;
            }
            let ring = self.layout.ring(words, self.roster, self.reader, q);
            if ring[RETURNED].load(Acquire) != output.reclaimed
                || self.layout.target(words, self.roster, q) != output.peer
            {
                let _visit = Visit::begin(&ring[WRITING]);
                output.reclaim(
                    &mut self.pool,
                    self.layout.target(words, self.roster, q),
                    ring,
                )?;
            }
        }
        for (q, access, len) in staged {
            if self.layout.target(words, self.roster, q) != access {
                return Ok(true);
            }
            let ring = self.layout.ring(words, self.roster, self.reader, q);
            let output = &self.outputs[q];
            let pending = ring[PUBLISHED]
                .load(Relaxed)
                .saturating_sub(ring[SETTLED].load(Acquire).min(output.reclaimed));
            if pending < self.layout.plan.descriptors as u64
                && (len == 0
                    || SIZES
                        .iter()
                        .position(|size| *size >= len)
                        .is_some_and(|class| self.pool.available(class, output.reserved)))
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Take up to 64 direction hints in one exchange. The receiver still
    /// checks each cursor and access ID. A periodic sweep covers a producer
    /// preempted between publishing its cursor and raising the notice.
    pub(super) fn ready(&self, group: &[(usize, usize)], sweep: bool) -> io::Result<u64> {
        let words = self.bank.words()?;
        self.validate(words)?;
        let (r, q) = group[0];
        let hints = &self.layout.ring(words, self.roster, r, q)[NOTICES];
        let mut ready = if hints.load(Acquire) != 0 {
            hints.swap(0, SeqCst)
        } else {
            0
        };
        if sweep {
            for (i, &(r, q)) in group.iter().enumerate() {
                let ring = self.layout.ring(words, self.roster, r, q);
                if ring[PUBLISHED].load(Acquire) != ring[RETURNED].load(Relaxed)
                    && Layout::access(words, r) != 0
                    && self.layout.target(words, self.roster, q) != 0
                {
                    ready |= 1 << i;
                }
            }
        }
        Ok(ready)
    }

    pub(super) fn lease_demand(
        &self,
        inbound: &[(usize, usize)],
        demand: &mut [usize],
    ) -> io::Result<()> {
        let words = self.bank.words()?;
        self.validate(words)?;
        for &(r, q) in inbound {
            let ring = self.layout.ring(words, self.roster, r, q);
            let returned = ring[RETURNED].load(Acquire);
            let depth = ring[PUBLISHED].load(Acquire).saturating_sub(returned);
            demand[q] =
                demand[q].saturating_add(depth.min(self.layout.plan.descriptors as u64) as usize);
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn has_pending(&self) -> io::Result<bool> {
        let words = self.bank.words()?;
        self.validate(words)?;
        for q in self.roster.owned(self.reader, self.layout.plan.partitions) {
            for r in 0..self.roster.workers {
                if r != self.reader {
                    let ring = self.layout.ring(words, self.roster, r, q);
                    if ring[PUBLISHED].load(Acquire) != ring[RETURNED].load(Relaxed) {
                        return Ok(true);
                    }
                }
            }
        }
        Ok(false)
    }

    /// A barrier check only after all producers have stopped. The caller
    /// separately accounts for local, unpublished and kernel work.
    pub(crate) fn is_drained(&mut self) -> io::Result<bool> {
        let words = self.bank.words()?;
        self.validate(words)?;
        let mut clear = true;
        for (q, output) in self.outputs.iter_mut().enumerate() {
            let owner = self.roster.owner(q);
            if owner != self.reader {
                let ring = self.layout.ring(words, self.roster, self.reader, q);
                let _visit = Visit::begin(&ring[WRITING]);
                output.reclaim(
                    &mut self.pool,
                    self.layout.target(words, self.roster, q),
                    ring,
                )?;
                clear &= output.loans.is_empty() && drained(ring);
            } else {
                for r in 0..self.roster.workers {
                    if r != self.reader {
                        clear &= drained(self.layout.ring(words, self.roster, r, q));
                    }
                }
            }
        }
        Ok(clear)
    }
}

fn drained(ring: &[AtomicU64]) -> bool {
    let published = ring[PUBLISHED].load(Acquire);
    published == ring[RETURNED].load(Acquire) && published == ring[SETTLED].load(Acquire)
}
