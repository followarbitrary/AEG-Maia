//! Event-loop bridge for one shared listener. The owner consumes its local
//! traffic directly. A remote owner sees at most one transfer of each packet.
use crate::{
    memory::Region,
    net::udp::{
        ManagedUdp,
        forward::{Forward, Packet, Ticket},
    },
};
use std::{
    collections::{VecDeque, hash_map::DefaultHasher},
    hash::{Hash, Hasher},
    io,
    net::SocketAddr,
    sync::atomic::{AtomicU64, Ordering::SeqCst},
};

const PACKETS: usize = 8;
const BYTES: usize = 65536;
const WAIT_MS: u64 = 2;
const RETRY_BUDGET: usize = 32;
const BUCKETS: usize = 1024;

// Listener-local accounting. Shared-socket ICMP errors identify neither a
// client nor an upstream. The other readers and all replies stay enabled.
#[derive(Default)]
pub(crate) struct Ingress {
    retry_at: u64,
    errors: u64,
    last_code: i32,
    reported: u64,
    empty: u64,
    received: u64,
}

impl Ingress {
    pub(crate) fn ready(&self, now: u64) -> bool {
        self.retry_at <= now
    }

    pub(crate) fn received(&mut self) {
        self.retry_at = 0;
        self.received = self.received.saturating_add(1);
    }

    /// True only for a consumed, unusable datagram. Other recoverable
    /// errors yield the rest of this reader's turn without charging a loss.
    pub(crate) fn failed(&mut self, e: io::Error, now: u64) -> io::Result<bool> {
        const WSAENOTSOCK: i32 = 10038;
        const WSAEMSGSIZE: i32 = 10040;
        if e.kind() == io::ErrorKind::WouldBlock {
            self.empty = self.empty.saturating_add(1);
            return Ok(false);
        }
        self.errors = self.errors.saturating_add(1);
        self.last_code = e.raw_os_error().unwrap_or(0);
        if self.last_code == WSAENOTSOCK {
            return Err(e);
        }
        if self.last_code == WSAEMSGSIZE || e.kind() == io::ErrorKind::InvalidData {
            return Ok(true);
        }
        self.retry_at = now.saturating_add(1);
        Ok(false)
    }

    pub(crate) fn report(&mut self) -> Option<(i32, u64, u64, u64)> {
        if self.reported == self.errors {
            return None;
        }
        self.reported = self.errors;
        Some((self.last_code, self.errors, self.empty, self.received))
    }
}

// Lives in the listener's persistent state zone, never in a retiring bank.
// Word zero is the sequence sampled before recv. The other words are
// conservative lower bounds, so collisions can reject but never retag.
pub(super) enum Deletions {
    Shared(Region, usize),
    #[cfg(test)]
    Local(std::sync::Arc<[AtomicU64]>),
}

impl Deletions {
    fn words(&self) -> io::Result<&[AtomicU64]> {
        let (words, base) = match self {
            Self::Shared(region, offset) => (region.atomic_words(0)?, *offset),
            #[cfg(test)]
            Self::Local(words) => (words.as_ref(), 0),
        };
        words
            .get(base..)
            .and_then(|rest| rest.get(..=BUCKETS))
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "short UDP deletion table"))
    }

    fn stale(&self, bucket: usize, sample: u64) -> io::Result<bool> {
        Ok(self.words()?[bucket + 1].load(SeqCst) > sample)
    }
}

struct Staged {
    packet: Packet,
    bucket: usize,
    data: Box<[u8]>,
}

#[derive(Default, PartialEq, Eq)]
enum PartitionState {
    #[default]
    Active,
    Closing,
    Paused,
}

#[derive(Default)]
struct Lane {
    state: PartitionState,
    bytes: usize,
    queue: VecDeque<Staged>,
}

pub(crate) struct Router {
    pub(crate) forward: Forward,
    seed: u64,
    reader: usize,
    workers: usize,
    sequence: u64,
    lanes: Vec<Lane>,
    active: VecDeque<usize>,
    inbound: Vec<(usize, usize)>,
    ready: VecDeque<usize>,
    scheduled: Vec<u64>,
    dispatched: usize,
    retry_due: usize,
    last_retry: u64,
    last_sweep: u64,
    current: Option<Ticket>,
    deferred: Option<Ticket>,
    sampled: Vec<u64>,
    retired_at: u64,
    sampled_at: Option<u64>,
    deletions: Deletions,
    delete_seq: u64,
    stale_drops: u64,
    dropped: u64,
    stopping: bool,
}

impl Router {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        plan: &ManagedUdp,
        region: Region,
        generation: u64,
        workers: usize,
        reader: usize,
        access: u64,
        bank: usize,
        tombstones: (Region, usize),
    ) -> io::Result<Self> {
        let deletions = Deletions::Shared(tombstones.0, tombstones.1);
        deletions.words()?;
        // Region salt is stable across processes, roster changes and banks.
        let seed = region.hash(b"maia-udp-owner");
        let forward = plan
            .forward()
            .attach(region, generation, workers, 0, reader, access, bank)?;
        Ok(Self::installed(
            forward,
            seed,
            reader,
            workers,
            plan.owner_partitions,
            deletions,
        ))
    }

    pub(super) fn installed(
        forward: Forward,
        seed: u64,
        reader: usize,
        workers: usize,
        count: usize,
        deletions: Deletions,
    ) -> Self {
        let mut inbound = Vec::new();
        for q in (reader..count).step_by(workers) {
            for source in 0..workers {
                if source != reader {
                    inbound.push((source, q));
                }
            }
        }
        Self {
            forward,
            seed,
            reader,
            workers,
            sequence: 0,
            lanes: (0..count).map(|_| Lane::default()).collect(),
            active: VecDeque::with_capacity(count),
            ready: VecDeque::with_capacity(inbound.len()),
            scheduled: vec![0; inbound.len().div_ceil(64)],
            dispatched: 0,
            retry_due: 0,
            last_retry: 0,
            last_sweep: 0,
            inbound,
            current: None,
            deferred: None,
            sampled: vec![0; count],
            retired_at: 0,
            sampled_at: None,
            deletions,
            delete_seq: 0,
            stale_drops: 0,
            dropped: 0,
            stopping: false,
        }
    }

    pub(super) fn key(&self, peer: SocketAddr, local: SocketAddr) -> (usize, usize) {
        let mut hash = DefaultHasher::new();
        (self.seed, peer, local).hash(&mut hash);
        let h = hash.finish();
        (
            (h % self.lanes.len() as u64) as usize,
            (h >> 32) as usize % BUCKETS,
        )
    }

    /// The sole owner calls this immediately before deleting the key. No
    /// local admission or recreation can interleave between the two steps.
    pub(crate) fn deleted(&self, peer: SocketAddr, local: SocketAddr) -> io::Result<()> {
        let (q, bucket) = self.key(peer, local);
        if q % self.workers != self.reader || self.forward.access(self.reader)?.is_none() {
            return Err(io::Error::other("UDP deletion by non-owner"));
        }
        let words = self.deletions.words()?;
        let old = words[0]
            .fetch_update(SeqCst, SeqCst, |v| v.checked_add(1))
            .map_err(|_| io::Error::other("UDP deletion counter exhausted"))?;
        // Other owners can concurrently delete colliding keys.
        words[1 + bucket].fetch_max(old + 1, SeqCst);
        Ok(())
    }

    pub(crate) fn owns(&self, partition: usize, client: SocketAddr, local: SocketAddr) -> bool {
        partition % self.workers == self.reader && self.key(client, local).0 == partition
    }

    #[cfg(test)]
    pub(crate) fn activate(&mut self) -> io::Result<()> {
        self.forward.activate()
    }

    /// Pin possible destination identities before Winsock removes a packet
    /// from the shared queue. A replacement must not receive its predecessor's
    /// datagrams, including packets delayed before the first hash lookup.
    pub(crate) fn sample(&mut self) -> io::Result<()> {
        self.delete_seq = self.deletions.words()?[0].load(SeqCst);
        self.forward.sample(&mut self.sampled, &mut self.sampled_at)
    }

    pub(crate) fn resume(&mut self) {
        self.stopping = false;
    }

    #[cfg(test)]
    pub(crate) fn route(
        &mut self,
        peer: SocketAddr,
        local: SocketAddr,
        payload: &[u8],
        now_ms: u64,
    ) -> io::Result<Option<usize>> {
        let interface = match local {
            SocketAddr::V6(v6) => v6.scope_id(),
            _ => 0,
        };
        self.route_received(peer, local, interface, payload, now_ms)
    }

    pub(crate) fn route_received(
        &mut self,
        peer: SocketAddr,
        local: SocketAddr,
        interface: u32,
        payload: &[u8],
        now_ms: u64,
    ) -> io::Result<Option<usize>> {
        let (q, bucket) = self.key(peer, local);
        if self.deletions.stale(bucket, self.delete_seq)? {
            self.stale_drops = self.stale_drops.saturating_add(1);
            return Ok(None);
        }
        let owner = q % self.workers;
        let access = self.sampled[q];
        // Remote publication validates its exact target under WRITING.
        // Only the local or staged path needs a separate validation.
        if access == 0 || (owner == self.reader && self.forward.target(q)? != access) {
            if owner == self.reader && self.sampled_at.is_none() {
                return Err(io::Error::other("missing local UDP reception grant"));
            }
            self.dropped = self.dropped.saturating_add(1);
            return Ok(None);
        }
        if owner == self.reader {
            return Ok(Some(q));
        }
        self.sequence = self
            .sequence
            .checked_add(1)
            .ok_or_else(|| io::Error::other("UDP receive sequence exhausted"))?;
        let packet = Packet {
            peer,
            local,
            received_ms: now_ms,
            sequence: self.sequence,
            interface,
            delete_seq: self.delete_seq,
            route_sample: access,
        };
        let lane = &mut self.lanes[q];
        if lane.queue.is_empty() && self.forward.try_send(q, access, &packet, payload)? {
            return Ok(None);
        }
        // The common path allocates nothing. Only stalled directions keep a
        // bounded private copy. Even a zero-length packet spends an entry.
        if lane.queue.len() == PACKETS
            || payload.len() > BYTES - lane.bytes
            || self.forward.target(q)? != access
        {
            self.dropped = self.dropped.saturating_add(1);
            return Ok(None);
        }
        if lane.queue.is_empty() {
            if self.active.is_empty() {
                // Subscribe to both descriptor and payload credits, then
                // guarantee a recheck for a return just before subscription.
                self.forward.wait_credit(true)?;
            }
            self.active.push_back(q);
            self.retry_due = self.active.len();
        }
        lane.queue.push_back(Staged {
            packet,
            bucket,
            data: payload.into(),
        });
        lane.bytes += payload.len();
        Ok(None)
    }

    /// Each busy direction gets one turn before any direction gets a second.
    /// Pending packets always retain the identity sampled at receipt.
    fn progress(&mut self, now_ms: u64) -> io::Result<()> {
        // An idle producer must also acknowledge a closing partition.
        let mut cleared = false;
        self.forward.retire_directions(&mut self.retired_at, |q| {
            let lane = &mut self.lanes[q];
            self.dropped = self.dropped.saturating_add(lane.queue.len() as u64);
            cleared |= !lane.queue.is_empty();
            lane.queue.clear();
            lane.bytes = 0;
        })?;
        if cleared {
            self.active.retain(|&q| !self.lanes[q].queue.is_empty());
            self.retry_due = self.active.len();
            if self.active.is_empty() {
                self.forward.wait_credit(false)?;
            }
        }
        if self.active.is_empty() {
            return Ok(());
        }
        // Preserve a whole round over budget boundaries. Otherwise a q
        // beyond the first 32 could miss its last returned credit and expire.
        if self.forward.reclaim_credits()? || self.last_retry != now_ms {
            self.last_retry = now_ms;
            self.retry_due = self.active.len();
        }
        for _ in 0..RETRY_BUDGET {
            // Stop at one complete round without progress. A short burst
            // of newly returned credits can otherwise expire between polls.
            if self.retry_due == 0 {
                break;
            }
            self.retry_due -= 1;
            let q = self.active.pop_front().unwrap();
            let lane = &mut self.lanes[q];
            let front = lane.queue.front().unwrap();
            let stale = self.forward.target(q)? != front.packet.route_sample;
            let expired = now_ms.saturating_sub(front.packet.received_ms) >= WAIT_MS;
            if self
                .deletions
                .stale(front.bucket, front.packet.delete_seq)?
            {
                self.stale_drops = self.stale_drops.saturating_add(1);
            } else if stale || (expired && !self.stopping) {
                self.dropped = self.dropped.saturating_add(1);
            } else if !self.forward.try_send(
                q,
                front.packet.route_sample,
                &front.packet,
                &front.data,
            )? {
                self.active.push_back(q);
                continue;
            }
            lane.bytes -= front.data.len();
            lane.queue.pop_front();
            if !lane.queue.is_empty() {
                self.active.push_back(q);
                self.retry_due = self.active.len();
            }
        }
        if self.active.is_empty() {
            self.forward.wait_credit(false)?
        }
        Ok(())
    }

    /// Called only after arming sleep. The publisher may have stopped
    /// between cursor publication and setting a hint in the same tick.
    pub(crate) fn signalled(&mut self) -> io::Result<bool> {
        if !self.ready.is_empty()
            || self.needs_continuation()
            || self.forward.retirement_due(self.retired_at)?
        {
            return Ok(true);
        }
        if !self.active.is_empty()
            && self.forward.credit_signalled(self.active.iter().map(|&q| {
                let packet = &self.lanes[q].queue[0];
                (q, packet.packet.route_sample, packet.data.len())
            }))?
        {
            self.retry_due = self.active.len();
            return Ok(true);
        }
        self.schedule_inbound(true)?;
        Ok(!self.ready.is_empty())
    }

    /// Re-run after a productive budget yield. Blocked writers alone must
    /// be allowed to sleep until the next credit check or deadline.
    pub(crate) fn needs_continuation(&self) -> bool {
        self.retry_due > 0 || (self.dispatched >= RETRY_BUDGET && !self.ready.is_empty())
    }

    fn schedule(&mut self, now_ms: u64) -> io::Result<()> {
        self.progress(now_ms)?;
        let sweep = now_ms > self.last_sweep;
        self.last_sweep = now_ms;
        self.schedule_inbound(sweep)
    }

    fn schedule_inbound(&mut self, sweep: bool) -> io::Result<()> {
        self.dispatched = 0;
        for (i, group) in self.inbound.chunks(64).enumerate() {
            let mut bits = self.forward.ready(group, sweep)? & !self.scheduled[i];
            while bits != 0 {
                let bit = bits.trailing_zeros() as usize;
                if bit >= group.len() {
                    return Err(io::Error::other("invalid UDP notification"));
                }
                if self.lanes[group[bit].1].state == PartitionState::Active {
                    self.ready.push_back(i * 64 + bit);
                    self.scheduled[i] |= 1 << bit;
                }
                bits &= bits - 1;
            }
        }
        Ok(())
    }

    pub(crate) fn recv(
        &mut self,
        dst: &mut [u8],
        now_ms: u64,
    ) -> io::Result<Option<(usize, SocketAddr, SocketAddr, usize)>> {
        if self.current.is_some() {
            return Err(io::Error::other("unsettled UDP dispatch"));
        }
        if self.ready.is_empty() || self.dispatched >= RETRY_BUDGET {
            self.schedule(now_ms)?;
        }
        for _ in 0..RETRY_BUDGET {
            let Some(&index) = self.ready.front() else {
                break;
            };
            let (source, q) = self.inbound[index];
            let received = self.forward.recv_from(source, None, q, dst)?;
            self.dispatched += 1;
            self.ready.pop_front();
            // A hot direction goes to the back. A short caller buffer
            // returns above, preserving this turn and the unread datagram.
            if received.as_ref().is_some_and(|(ticket, _, _)| ticket.more) {
                self.ready.push_back(index);
            } else {
                self.scheduled[index / 64] &= !(1 << (index % 64));
            }
            if let Some((ticket, packet, n)) = received {
                let (expected, bucket) = self.key(packet.peer, packet.local);
                if q != expected || self.deletions.stale(bucket, packet.delete_seq)? {
                    self.stale_drops = self.stale_drops.saturating_add(1);
                    self.forward.settle(ticket)?;
                    continue;
                }
                self.current = Some(ticket);
                return Ok(Some((q, packet.peer, packet.local, n)));
            }
        }
        Ok(None)
    }

    // At most one admission per listener can interrupt a pause. Keep
    // its original credit outstanding without blocking unrelated lanes.
    pub(crate) fn defer(&mut self) -> io::Result<()> {
        if self.deferred.is_some() || self.current.is_none() {
            return Err(io::Error::other("invalid UDP tail"));
        }
        self.deferred = self.current.take();
        Ok(())
    }

    pub(crate) fn deferred_active(&self) -> io::Result<bool> {
        let ticket = self
            .deferred
            .ok_or_else(|| io::Error::other("missing UDP tail"))?;
        Ok(
            self.forward.access(ticket.source)? == Some(ticket.source_access)
                && self.lanes[ticket.q].state == PartitionState::Active,
        )
    }

    pub(crate) fn finish_deferred(&mut self) -> io::Result<()> {
        let ticket = self
            .deferred
            .take()
            .ok_or_else(|| io::Error::other("missing UDP tail"))?;
        self.forward.settle(ticket)
    }

    pub(crate) fn settle(&mut self) -> io::Result<()> {
        let ticket = self
            .current
            .ok_or_else(|| io::Error::other("no UDP dispatch to settle"))?;
        self.forward.settle(ticket)?;
        self.current = None;
        Ok(())
    }

    /// Called after disabling ingress. An expired staging timer cannot
    /// discard the protected tail to manufacture a successful pause.
    pub(crate) fn flushed(&mut self, now_ms: u64) -> io::Result<bool> {
        self.stopping = true;
        self.progress(now_ms)?;
        Ok(self.active.is_empty())
    }

    /// Only meaningful after *all* producers have reported flushed.
    pub(crate) fn drained(&mut self) -> io::Result<bool> {
        Ok(self.active.is_empty()
            && self.current.is_none()
            && self.deferred.is_none()
            && self.forward.is_drained()?)
    }

    pub(crate) fn drops(&self) -> u64 {
        self.dropped.saturating_add(self.stale_drops)
    }

    /// The owner counts published work until dispatch. Producers count only
    /// private, unpublished staging. Held work belongs to the service.
    pub(crate) fn lease_demand(&self) -> io::Result<Vec<usize>> {
        let mut demand: Vec<_> = self.lanes.iter().map(|lane| lane.queue.len()).collect();
        self.forward.lease_demand(&self.inbound, &mut demand)?;
        Ok(demand)
    }

    /// Retry on WouldBlock while the rest of the listener remains active.
    pub(crate) fn pause_partition(&mut self, q: usize) -> io::Result<()> {
        if q >= self.lanes.len() || q % self.workers != self.reader {
            return Err(io::Error::other("UDP partition repair by non-owner"));
        }
        if self.lanes[q].state == PartitionState::Paused {
            return self.forward.target(q).map(|_| ());
        }
        if self.lanes[q].state == PartitionState::Active {
            self.lanes[q].state = PartitionState::Closing;
            // An old turn in a ready batch must not delay sibling traffic.
            self.ready.retain(|&i| {
                if self.inbound[i].1 != q {
                    return true;
                }
                self.scheduled[i / 64] &= !(1 << (i % 64));
                false
            });
        }
        let losses = self.forward.pause_partition(q)?;
        self.dropped = self.dropped.saturating_add(losses);
        self.lanes[q].state = PartitionState::Paused;
        Ok(())
    }

    pub(crate) fn resume_partition(&mut self, q: usize, access: u64) -> io::Result<()> {
        if !self
            .lanes
            .get(q)
            .is_some_and(|lane| lane.state == PartitionState::Paused)
        {
            return Err(io::Error::other("UDP partition still active"));
        }
        self.forward.resume_partition(q, access)?;
        self.lanes[q].state = PartitionState::Active;
        Ok(())
    }
}
