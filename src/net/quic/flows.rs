//! QUIC stream lifecycle, flow control, scheduling and bounded buffering.
mod ready;
use super::connection::Close;
use super::packet::put;
use super::params::Peer;
use super::reassembly::Recv;
use super::recovery::{Frame, Space};
use super::{Action, Application, Budget, Context, Output, Service};
use ready::Ready;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::task::{Poll, Waker};
use std::time::{Duration, Instant};

pub(super) const WINDOW: u64 = 65536;
pub(super) const CONNECTION_WINDOW: u64 = 524288;
// One Winsock reader must process the combined initial credit of every
// uploader. Start with a smaller burst, then grow on sustained consumption.
pub(super) const SHARED_WINDOW: u64 = 8 << 10;
const MAX_STREAMS: u64 = 1 << 60;
const FRAME_BYTES: usize = 1024;
// Type, stream ID, offset and length, including the largest supported varints.
const FRAME_OVERHEAD: usize = 20;
// Pack up to 64 trailing bytes into the preceding frame. Even the
// largest STREAM header still fits without changing the scheduling unit.
const MAX_PACKED_BYTES: usize = FRAME_BYTES + 64;
const _: () = assert!(MAX_PACKED_BYTES + FRAME_OVERHEAD <= super::connection::FRAME_LIMIT);
const BATCH: usize = 8;
/// Maximum stream payload scheduled in one turn, before congestion,
/// flow-control and memory limits.
pub const WRITE_QUANTUM: usize = FRAME_BYTES * BATCH;
const MAX_PENDING: usize = 128;
const BUFFER_RETRY: Duration = Duration::from_millis(10);
// Both deadlines are relative to the first earned MAX_STREAMS credit.
const STREAM_CREDIT_DELAY: Duration = Duration::from_millis(1);
const BUSY_CREDIT_DELAY: Duration = Duration::from_millis(4);

#[derive(Clone, Copy, PartialEq, Eq)]
enum ControlPhase {
    Start,
    BeforeResponse,
    End,
}

pub(super) struct PathLimits {
    pub send: usize,
    pub rtt: Duration,
    #[cfg(target_os = "linux")]
    pub defer_uploads: bool,
}

// Advertised offsets never decrease. Only bytes actually consumed by the
// application qualify for growth, excluding gaps, resets and discarded data.
struct ReceiveWindow<const MAX: u64> {
    size: u64,
    delivered: u64,
    previous: Option<Instant>,
}

impl<const MAX: u64> ReceiveWindow<MAX> {
    fn new(size: u64) -> Self {
        Self {
            size,
            delivered: 0,
            previous: None,
        }
    }

    fn advance(
        &mut self,
        limit: &mut u64,
        consumed: u64,
        initial: u64,
        now: Instant,
        rtt: Duration,
        free: impl FnOnce() -> usize,
    ) -> bool {
        if consumed + self.size / 2 < *limit {
            return false;
        }
        let active = self.delivered >= self.size / 2;
        let rapid = active
            && !rtt.is_zero()
            && self
                .previous
                .is_some_and(|then| now.saturating_duration_since(then) <= rtt.saturating_mul(2));
        self.previous = active.then_some(now);
        self.delivered = 0;
        if rapid || self.size > initial {
            // Leave room for reassembly growth and other streams. This is
            // only a hint; actual storage must still pass Budget::retain.
            let available = free() as u64 / 2;
            if available < self.size {
                self.size = initial.max(self.size / 2);
            } else if rapid && self.size < MAX && available >= 2 * self.size {
                self.size *= 2;
            }
        }
        let next = (consumed + self.size).min((1 << 62) - 1);
        if next <= *limit {
            return false;
        }
        *limit = next;
        true
    }
}

#[derive(Default)]
struct Queued {
    progress: bool,
    waiting_for_memory: bool,
}

#[derive(Default)]
struct SendBuffer {
    output: Output,
    limit: u64,
    offset: u64,
    fin_queued: bool,
    // Bytes held by reliable STREAM frames, including their headers. Probe
    // copies share the original delivery and never increment this counter.
    outstanding: usize,
}

impl Output {
    /// Largest payload the scheduler can place in a single STREAM frame.
    pub const MAX_FRAME_PAYLOAD: usize = MAX_PACKED_BYTES;

    /// Capacity required to queue a block as reliable STREAM frames.
    pub fn queued_capacity(len: usize) -> usize {
        len + len.div_ceil(FRAME_BYTES) * FRAME_OVERHEAD
    }
}

impl SendBuffer {
    fn allowance<A: Application>(free: usize, credit: usize, ctx: &mut Context<'_, A>) -> usize {
        // Invert queued_capacity including STREAM envelopes. Only the
        // application knows the minimum size of a useful write.
        let full = free / (FRAME_BYTES + FRAME_OVERHEAD);
        let tail = free % (FRAME_BYTES + FRAME_OVERHEAD);
        let fits = full * FRAME_BYTES + tail.saturating_sub(FRAME_OVERHEAD);
        if fits < A::MIN_WRITE {
            // Other connections can free shared capacity without delivering
            // a packet on this connection. Don't busy-poll the source.
            ctx.wake_at(ctx.now + BUFFER_RETRY);
            return 0;
        }
        credit.min(fits)
    }

    fn credit(&self, peer: &Peer, sent: u64) -> u64 {
        (peer.max_data - sent).min(self.limit - self.offset)
    }

    fn slots(&self, space: &Space, share: usize) -> usize {
        if self.fin_queued {
            return 0;
        }
        share
            .saturating_sub(self.outstanding)
            .div_ceil(FRAME_BYTES)
            .min(BATCH)
            .min(MAX_PENDING.saturating_sub(space.queue.len()))
    }

    fn pending(&self) -> bool {
        !self.output.data.is_empty() || (self.output.finish && !self.fin_queued)
    }

    // Moving n bytes into a STREAM frame leaves len - n bytes in the
    // deque. Each split needs one additional envelope.
    fn minimum_buffer(&self) -> usize {
        self.output.data.len() + FRAME_OVERHEAD
    }

    /// Queue one scheduling quantum. The path congestion controller still
    /// governs actual UDP sends. The available memory covers both the
    /// retained tail and new reliable frames, including a zero-byte FIN.
    fn queue(
        &mut self,
        id: u64,
        space: &mut Space,
        sent: &mut u64,
        peer: &Peer,
        slots: usize,
        mut available: usize,
    ) -> Queued {
        let mut queued = Queued::default();
        for remaining in (1..=slots).rev() {
            let len = self.output.data.len();
            let credit = self.credit(peer, *sent);
            // Spread a short suffix over the last few frames only if the
            // entire block already fits this turn's slot and byte grants.
            let full = len / FRAME_BYTES;
            let n = if full > 0
                && full < remaining
                && len <= full * MAX_PACKED_BYTES
                && len as u64 <= credit
            {
                // Keep early frames unchanged. The rest must still fit in
                // full - 1 frames even when each needs the maximum payload.
                len.saturating_sub((full - 1) * MAX_PACKED_BYTES)
                    .max(FRAME_BYTES)
            } else {
                (credit.min(FRAME_BYTES as u64) as usize).min(len)
            };
            let fin = self.output.finish && n == self.output.data.len() && !self.fin_queued;
            if n == 0 && !fin {
                break;
            }
            if available < self.minimum_buffer() {
                queued.waiting_for_memory = true;
                break;
            }
            // A complete write may already own the exact allocation billed
            // for the reliable frame. Never retain excess application capacity.
            let reuse = n == len && self.output.data.capacity() == n + FRAME_OVERHEAD;
            let mut data = if reuse {
                Vec::from(std::mem::take(&mut self.output.data))
            } else {
                Vec::with_capacity(n + FRAME_OVERHEAD)
            };
            data.push(if fin { 0x0f } else { 0x0e });
            put(id, &mut data);
            put(self.offset, &mut data);
            put(n as u64, &mut data);
            if reuse {
                let header = data.len() - n;
                data.rotate_right(header);
            } else {
                // Retain the frame through ACK/retransmission. Copy each side
                // of the ring in bulk without rotating the still-queued tail.
                let (front, back) = self.output.data.as_slices();
                let first = n.min(front.len());
                data.extend_from_slice(&front[..first]);
                data.extend_from_slice(&back[..n - first]);
                self.output.data.drain(..n);
            }
            *sent += n as u64;
            self.offset += n as u64;
            self.fin_queued |= fin;
            self.outstanding += data.len();
            available -= data.capacity();
            queued.progress = true;
            space.queue.push_back(Frame::stream(id, data));
            if self.output.data.is_empty() {
                // Reliable frames now own this batch. Don't retain a second
                // allocation until the next read or the final acknowledgment.
                self.output.data = VecDeque::new();
                break;
            }
        }
        // Draining a prefix does not reduce VecDeque capacity. Only pay
        // the cost of shrinking when the new frame needs that space.
        if self.output.data.capacity() > available {
            self.output.data.shrink_to_fit();
        }
        queued
    }
}

// No application state exists until admission succeeds. Park just the
// retry metadata on the slow path. The normal flow owns and bills all rx.
const OPEN_RETRIES: u8 = 4;
struct Opening {
    started: Instant,
    limit: usize,
    turns: u8,
}

enum Role<A: Application> {
    Bidi(Box<A::Bidi>),
    Admitting(Box<Opening>),
    Uni(A::Uni),
    Control,
    // Keep only flow control state until the peer supplies a final size.
    Discard,
}

struct Flow<A: Application> {
    rx: Recv,
    limit: u64,
    window: ReceiveWindow<{ 1 << 20 }>,
    tx: SendBuffer,
    role: Role<A>,
    stopped: bool,
    waker: Option<Waker>,
    deadline: Option<Instant>,
}

impl<A: Application> Flow<A> {
    fn new(role: Role<A>, send_limit: u64, receive_limit: u64) -> Self {
        Self {
            rx: Recv::default(),
            limit: receive_limit,
            window: ReceiveWindow::new(receive_limit),
            role,
            stopped: false,
            waker: None,
            deadline: None,
            tx: SendBuffer {
                limit: send_limit,
                ..Default::default()
            },
        }
    }

    // Sending FIN closes only the local half. Continue delivering peer
    // bytes until a clean end or an explicit StopReceiving.
    fn complete(&self) -> bool {
        self.tx.fin_queued && self.tx.outstanding == 0 && (self.stopped || self.rx.finished())
    }

    fn compact(&mut self) {
        self.rx.compact();
        if self.tx.output.data.len() <= self.tx.output.data.capacity() / 2 {
            self.tx.output.data.shrink_to_fit();
        }
    }

    fn buffered(&self) -> usize {
        let uni = match &self.role {
            Role::Uni(parser) => A::uni_buffered(parser),
            _ => 0,
        };
        self.rx.buffered_bytes() + self.tx.output.data.capacity() + uni
    }
}

/// High water mark and implicit streams skipped by out-of-order delivery.
/// The number of holes cannot exceed the advertised concurrent stream
/// limit. Completed streams therefore cost no memory on long-lived sessions.
#[derive(Default)]
struct StreamIds {
    next: u64,
    holes: BTreeSet<u64>,
}

impl StreamIds {
    fn first_use(&mut self, ordinal: u64) -> bool {
        if ordinal < self.next {
            return self.holes.remove(&ordinal);
        }
        self.holes.extend(self.next..ordinal);
        self.next = ordinal + 1;
        true
    }
}

struct PendingCredit {
    deadline: Instant,
    limit: u64,
    // Other writers can fill the shared budget before the deadline. Charge
    // the frame now and transfer the same allocation to the reliable queue.
    frame: Vec<u8>,
}

// Responding to every upload with two back-to-back packets can start the
// next burst of uploads before a multiplexed connection gets another turn.
// Under contention this makes a request more likely to span two long gaps.
// Use the existing dispatch clock, without a per-stream clock or a timer.
#[derive(Default)]
pub(super) struct UploadPacing {
    previous: Option<Instant>,
    delayed: Option<Instant>,
}

impl UploadPacing {
    // A scheduling hint, independent of flow control and network deadlines.
    // Ignore ordinary short turns and gaps long enough to be idle. Let a
    // delay affect nearby turns only, so that prompt service recovers quickly.
    const GAP: Duration = Duration::from_millis(1);
    const WINDOW: Duration = Duration::from_millis(16);

    // Linux dispatches many connections per endpoint. Only measure a
    // gap across receive turns if the last receive budget was exhausted.
    // Otherwise a quiet poll (or a periodic client) looks like CPU contention.
    #[cfg(target_os = "linux")]
    pub(super) fn begin_batch(&mut self, backlogged: bool) {
        if !backlogged {
            self.previous = None;
        }
    }

    pub(super) fn on_turn(&mut self, now: Instant) -> bool {
        if let Some(previous) = self.previous.replace(now) {
            let gap = now.saturating_duration_since(previous);
            if (Self::GAP..Self::WINDOW).contains(&gap) {
                self.delayed = Some(now);
            }
        }
        self.delayed
            .is_some_and(|at| now.saturating_duration_since(at) < Self::WINDOW)
    }
}

pub(super) struct Flows<A: Application> {
    open: BTreeMap<u64, Flow<A>>,
    ready: Ready,
    // A late retransmission must never dispatch a completed request again.
    opened: [StreamIds; 2],
    pub(super) session: A::Session,
    rx_total: u64,
    rx_limit: u64,
    rx_window: ReceiveWindow<{ 2 << 20 }>,
    small_bidi_window: bool,
    consumed: u64,
    tx_total: u64,
    // The initial window stays fixed while MAX_STREAMS grows cumulatively.
    bidi_window: u64,
    max_bidi: u64,
    // Only max_bidi is advertised. Pending credit is never permission to
    // open a new stream early.
    pending_bidi: Option<PendingCredit>,
    max_uni: u64,
    bidi_count: usize,
    next_bidi: u64,
    next_send: u64,
    #[cfg(not(target_os = "linux"))]
    upload_pacing: UploadPacing,
    // Connection-owned stream storage only. The application owns its own reservations.
    buffered: usize,
    pub draining: bool,
    pub(super) first_request_until: Option<Instant>,
}

impl<A: Application> Flows<A> {
    pub(super) fn new(bidi_streams: usize, small_bidi_window: bool) -> Self {
        Self {
            open: BTreeMap::new(),
            ready: Ready::default(),
            opened: Default::default(),
            session: Default::default(),
            rx_total: 0,
            rx_limit: CONNECTION_WINDOW,
            rx_window: ReceiveWindow::new(CONNECTION_WINDOW),
            small_bidi_window,
            consumed: 0,
            tx_total: 0,
            bidi_window: bidi_streams as u64,
            max_bidi: bidi_streams as u64,
            pending_bidi: None,
            max_uni: 8,
            bidi_count: 0,
            next_bidi: 0,
            next_send: 0,
            #[cfg(not(target_os = "linux"))]
            upload_pacing: UploadPacing::default(),
            buffered: 0,
            draining: false,
            first_request_until: None,
        }
    }

    pub(super) fn initial_bidi_window(&self) -> u64 {
        if self.small_bidi_window {
            SHARED_WINDOW
        } else {
            WINDOW
        }
    }
}

fn command(space: &mut Space, numbers: &[u64]) {
    let mut frame = Vec::new();
    for &value in numbers {
        put(value, &mut frame);
    }
    space.queue.push_back(frame.into());
}

impl<A: Application> Flows<A> {
    pub fn start(&mut self, peer: &Peer, app: &A) {
        let Some(bytes) = app.start(&mut self.session) else {
            return;
        };
        self.add_control(3, peer.uni_data, bytes);
        for id in Self::extra_ids() {
            let initial = A::take_uni(&mut self.session, id);
            self.add_control(id, peer.uni_data, initial);
        }
    }

    fn extra_ids() -> impl Iterator<Item = u64> {
        (1..=A::EXTRA_UNI_STREAMS).map(|i| 4 * i + 3)
    }

    fn add_control(&mut self, id: u64, limit: u64, initial: Vec<u8>) {
        let mut control = Flow::new(Role::Control, limit, WINDOW);
        control.tx.output.data = initial.into();
        self.buffered += control.buffered();
        self.open.insert(id, control);
    }

    pub(super) fn wait_for_first(&mut self, until: Instant) -> bool {
        // first_use records stream 0 before try_open can defer admission.
        // Preserve that stream's buffered input and remaining retry budget
        // only if no other bidirectional stream has been observed.
        let pending_first = self.opened[0].next == 1
            && self
                .open
                .get(&0)
                .is_some_and(|flow| matches!(flow.role, Role::Admitting(_)));
        if self.draining || (self.opened[0].next != 0 && !pending_first) {
            return false;
        }
        self.first_request_until = Some(until);
        true
    }

    pub(super) fn shutdown(&mut self) {
        A::shutdown(&mut self.session);
        // The transport may already have stopped admitting streams. Wake
        // parked bidirectional applications even in that case.
        self.ready
            .pending
            .extend(self.open.keys().copied().filter(|id| id % 4 == 0));
        self.drain();
    }

    pub fn drain(&mut self) {
        if !self.draining {
            self.first_request_until = None;
            self.draining = true;
            self.take_credit();
            if let Some(control) = self.open.get_mut(&3) {
                let previous = control.tx.output.data.capacity();
                control
                    .tx
                    .output
                    .data
                    .extend(A::drain(&mut self.session, self.next_bidi));
                self.buffered += control.tx.output.data.capacity() - previous;
            }
        }
    }

    pub fn idle(&self) -> bool {
        self.bidi_count > 0 && self.open.keys().all(|id| id % 4 != 0)
    }

    // A transport heuristic based on stream offset, including any headers.
    pub(super) fn completed_upload(&self, id: u64) -> bool {
        cfg!(target_os = "linux")
            && self.open.get(&id).is_some_and(|flow| {
                flow.tx.fin_queued && flow.rx.finished() && flow.rx.high() > FRAME_BYTES as u64
            })
    }

    pub(super) fn short_reply_pending(&self, space: &Space) -> bool {
        // Never yield early in front of recovery or control traffic.
        space.queue.pending_len() == space.queue.len()
            && space
                .queue
                .front()
                .and_then(Frame::single)
                .filter(|id| id % 4 == 0)
                .and_then(|id| self.open.get(&id))
                .is_some_and(|flow| flow.tx.fin_queued && flow.tx.offset <= WRITE_QUANTUM as u64)
    }

    pub fn drained(&self) -> bool {
        self.draining
            && self.open.iter().all(|(id, f)| {
                id % 4 == 2 || (id % 4 == 3 && f.tx.output.data.is_empty() && f.tx.outstanding == 0)
            })
    }

    /// The normal per-datagram check is constant time. Reclaim unused
    /// capacity only if the worker would otherwise reject this connection.
    pub fn retain(&mut self, lease: &mut A::Budget, base: usize) -> bool {
        let base = base + A::session_buffered(&self.session);
        if lease.retain(base + self.buffered) {
            return true;
        }
        for flow in self.open.values_mut() {
            let before = flow.buffered();
            flow.compact();
            self.buffered -= before - flow.buffered();
        }
        lease.retain(base + self.buffered)
    }

    pub fn acknowledge(&mut self, id: u64, bytes: usize) {
        if let Some(flow) = self.open.get_mut(&id) {
            flow.tx.outstanding -= bytes;
            if flow.complete() {
                self.ready.pending.insert(id);
            }
        }
    }

    pub fn credit(&mut self, id: u64, value: u64) -> Result<(), u64> {
        if id % 4 != 0 && !(id % 4 == 3 && self.open.contains_key(&id)) {
            return Err(5);
        }
        if let Some(flow) = self.open.get_mut(&id) {
            flow.tx.limit = flow.tx.limit.max(value);
        }
        Ok(())
    }

    pub fn cancel(
        &mut self,
        space: &mut Space,
        id: u64,
        final_size: Option<u64>,
    ) -> Result<(), Close> {
        if id % 4 == 3 {
            if final_size.is_some() || !self.open.contains_key(&id) {
                return Err(Close::Transport(5));
            }
            A::reset_uni(None).map_err(Close::Application)?;
            if let Some(flow) = self.open.remove(&id) {
                self.buffered -= flow.buffered();
                space.cancel(id);
                command(space, &[4, id, A::CANCELLED, flow.tx.offset]);
            }
            return Ok(());
        }
        if id % 4 == 2 && final_size.is_none() {
            return Err(Close::Transport(5));
        }
        if let Some(flow) = self.open.get_mut(&id) {
            if let Role::Uni(parser) = &mut flow.role {
                A::reset_uni_pending(&mut self.session, parser, flow.rx.available())
                    .map_err(Close::Application)?;
            }
            if let Some(size) = final_size {
                if size > flow.limit {
                    return Err(Close::Transport(3));
                }
                let consumed = flow.rx.consumed();
                let allocated = flow.rx.buffered_bytes();
                self.rx_total += flow.rx.reset(size)?;
                self.buffered -= allocated;
                self.consumed += size - consumed;
                if self.rx_total > self.rx_limit {
                    return Err(Close::Transport(3));
                }
                // RESET_STREAM in response to our STOP_SENDING ends the
                // upload only. The response may still be in flight.
                if flow.stopped && matches!(flow.role, Role::Bidi(_)) {
                    return Ok(());
                }
            }
            if matches!(flow.role, Role::Bidi(_) | Role::Admitting(_)) {
                if !flow.stopped {
                    A::abandon_bidi(&mut self.session, id);
                }
                space.cancel(id);
                command(space, &[4, id, A::CANCELLED, flow.tx.offset]);
                if !flow.rx.has_final_size() && !flow.stopped {
                    command(space, &[5, id, A::CANCELLED]);
                }
            }
            self.retire(space, id, None);
        }
        Ok(())
    }

    fn retire(&mut self, space: &mut Space, id: u64, batch: Option<Instant>) {
        let mut flow = self.open.remove(&id).expect("retiring an open stream");
        self.buffered -= flow.buffered();
        self.consumed += flow.rx.discard();
        self.ready.remove(id, flow.deadline.take());
        flow.waker = None;
        if !flow.rx.has_final_size() {
            flow.role = Role::Discard;
            flow.tx = SendBuffer::default();
            flow.stopped = true;
            self.open.insert(id, flow);
            return;
        }
        if self.draining {
            return;
        }
        if id % 4 != 0 {
            if self.max_uni < MAX_STREAMS {
                self.max_uni += 1;
                command(space, &[0x13, self.max_uni]);
            }
        } else if self.max_bidi < MAX_STREAMS {
            if let Some(now) = batch {
                let credit = self.pending_bidi.get_or_insert_with(|| {
                    // One-byte type and up to eight bytes for the final limit.
                    let frame = Vec::with_capacity(9);
                    self.buffered += frame.capacity();
                    PendingCredit {
                        deadline: now + STREAM_CREDIT_DELAY,
                        limit: self.max_bidi,
                        frame,
                    }
                });
                credit.limit = (credit.limit + 1).min(MAX_STREAMS);
            } else {
                self.send_credit(space, 1);
            }
        }
    }

    fn take_credit(&mut self) -> Option<PendingCredit> {
        let credit = self.pending_bidi.take()?;
        self.buffered -= credit.frame.capacity();
        Some(credit)
    }

    fn send_credit(&mut self, space: &mut Space, additional: u64) {
        let (limit, mut frame) = match self.take_credit() {
            Some(credit) => (credit.limit, credit.frame),
            None => (self.max_bidi, Vec::new()),
        };
        self.max_bidi = (limit + additional).min(MAX_STREAMS);
        put(0x12, &mut frame);
        put(self.max_bidi, &mut frame);
        space.queue.push_back(frame.into());
    }

    // Spend earned credit only. Neither create a new slot nor hold a
    // response to wait for a matching credit.
    pub(super) fn trail_credit(&mut self, space: &mut Space) {
        if !self.draining
            && self
                .pending_bidi
                .as_ref()
                .is_some_and(|c| c.limit - self.max_bidi >= 4)
        {
            self.send_credit(space, 0);
        }
    }

    fn publish_credit(&mut self, space: &mut Space, ctx: &mut Context<'_, A>, initial_write: bool) {
        let Some(credit) = &self.pending_bidi else {
            return;
        };
        let remaining = self.max_bidi - self.opened[0].next;
        // Frequent standalone credit packets compete with replies. Batch a
        // burst only on large, lightly used windows. Initial writes rely on
        // the original timer to follow a lone STREAM+FIN with another packet.
        let deadline = if !initial_write
            && self.bidi_window >= 64
            && remaining > self.bidi_window * 3 / 4
            && credit.limit - self.max_bidi >= 4
        {
            credit.deadline + (BUSY_CREDIT_DELAY - STREAM_CREDIT_DELAY)
        } else {
            credit.deadline
        };
        if remaining > self.bidi_window / 2 && ctx.now < deadline {
            ctx.wake_at(deadline);
        } else {
            self.send_credit(space, 0);
        }
    }

    pub fn open(
        &mut self,
        id: u64,
        peer: &Peer,
        lease: &A::Budget,
        service: &Service<A>,
        now: Instant,
        space: &mut Space,
    ) -> Result<(), Close> {
        if id & 1 != 0 {
            return Err(Close::Transport(5));
        }
        let uni = id & 2 != 0;
        if id / 4 >= if uni { self.max_uni } else { self.max_bidi } {
            return Err(Close::Transport(4));
        }
        if !self.opened[usize::from(uni)].first_use(id / 4) {
            return Ok(());
        }
        service
            .app
            .on_stream(&mut self.session, now)
            .map_err(Close::Application)?;
        self.ready.pending.insert(id);
        if uni {
            self.open
                .insert(id, Flow::new(Role::Uni(Default::default()), 0, WINDOW));
        } else {
            let initial = self.initial_bidi_window();
            // The timer may run after a receive batch. Never let a late
            // stream or an out-of-order higher ID consume the grace.
            let result = if self.draining
                || self
                    .first_request_until
                    .is_some_and(|until| id != 0 || now >= until)
            {
                Poll::Ready(None)
            } else {
                service.app.try_open(lease, id, now)
            };
            let limit = service.config.max_bidi_total;
            match result {
                Poll::Ready(Some(stream)) => {
                    self.open.insert(
                        id,
                        Flow::new(Role::Bidi(Box::new(stream)), peer.bidi_data, initial),
                    );
                    self.accepted(id, limit);
                }
                Poll::Ready(None) => {
                    self.reject(space, id);
                    // Still track offsets until FIN or RESET_STREAM.
                    let mut flow = Flow::new(Role::Discard, 0, initial);
                    flow.stopped = true;
                    self.open.insert(id, flow);
                }
                Poll::Pending => {
                    let opening = Opening {
                        started: now,
                        limit,
                        turns: 0,
                    };
                    self.open.insert(
                        id,
                        Flow::new(Role::Admitting(Box::new(opening)), peer.bidi_data, initial),
                    );
                }
            }
        }
        Ok(())
    }

    fn accepted(&mut self, id: u64, limit: usize) {
        self.next_bidi = self.next_bidi.max(id + 4).min((1 << 62) - 4);
        self.bidi_count += 1;
        if self.first_request_until.is_some() {
            // Close admission immediately, even to another STREAM frame
            // in the very same packet. The accepted stream drains normally.
            self.shutdown();
        } else if (limit != 0 && self.bidi_count >= limit) || id == (1 << 62) - 4 {
            self.drain();
        }
    }

    fn reject(&mut self, space: &mut Space, id: u64) {
        A::abandon_bidi(&mut self.session, id);
        command(space, &[4, id, A::REJECTED, 0]);
        command(space, &[5, id, A::REJECTED]);
    }

    fn retry_open(&mut self, id: u64, space: &mut Space, ctx: &Context<'_, A>, lease: &A::Budget) {
        let flow = self.open.get_mut(&id).expect("pending stream");
        let Role::Admitting(opening) = &mut flow.role else {
            unreachable!()
        };
        let result = if self.draining {
            Poll::Ready(None)
        } else if opening.turns == 0 {
            // The receive batch already tried this stream in this turn.
            Poll::Pending
        } else if opening.turns == OPEN_RETRIES {
            Poll::Ready(ctx.app.open(lease, id, opening.started))
        } else {
            ctx.app.try_open(lease, id, opening.started)
        };
        match result {
            Poll::Ready(Some(stream)) => {
                let limit = opening.limit;
                if A::wants_write(&stream) {
                    self.ready.writers.insert(id);
                }
                flow.role = Role::Bidi(Box::new(stream));
                self.accepted(id, limit);
            }
            Poll::Ready(None) => {
                self.reject(space, id);
                self.retire(space, id, Some(ctx.now));
            }
            Poll::Pending => {
                opening.turns += 1;
                self.ready.pending.insert(id);
                ctx.waker.wake_by_ref();
            }
        }
    }

    pub fn receive(&mut self, id: u64, offset: u64, bytes: &[u8], fin: bool) -> Result<(), u64> {
        if let Some(flow) = self.open.get_mut(&id) {
            if offset + bytes.len() as u64 > flow.limit {
                return Err(3);
            }
            let before = flow.rx.buffered_bytes();
            let available = flow.rx.available().len();
            let new_fin = fin && !flow.rx.has_final_size();
            self.rx_total += if flow.stopped {
                let delta = flow.rx.insert(offset + bytes.len() as u64, &[], fin)?;
                self.consumed += flow.rx.discard();
                delta
            } else {
                flow.rx.insert(offset, bytes, fin)?
            };
            self.buffered = self.buffered - before + flow.rx.buffered_bytes();
            // A retransmission does not wake a parked application. A new
            // FIN still matters when its payload was delivered earlier.
            if new_fin || flow.rx.available().len() > available {
                self.ready.pending.insert(id);
            }
            if self.rx_total > self.rx_limit {
                return Err(3);
            }
        }
        Ok(())
    }

    // Queue side-stream instructions before the data that may depend on
    // them. The same reliable buffers and connection credit cover both.
    fn controls(
        &mut self,
        space: &mut Space,
        peer: &Peer,
        ctx: &mut Context<'_, A>,
        lease: &A::Budget,
        base: usize,
        phase: ControlPhase,
    ) -> Result<(), Close> {
        let initial = phase == ControlPhase::Start;
        for id in initial.then_some(3).into_iter().chain(Self::extra_ids()) {
            if phase == ControlPhase::BeforeResponse && A::batch_uni(id) {
                continue;
            }
            let data = if id == 3 {
                Vec::new()
            } else {
                A::take_uni(&mut self.session, id)
            };
            if !initial && data.is_empty() {
                continue;
            }
            let Some(flow) = self.open.get_mut(&id) else {
                continue;
            };
            let tx = &mut flow.tx;
            let before = tx.output.data.capacity();
            if !data.is_empty() {
                if tx.output.data.is_empty() {
                    tx.output.data = data.into();
                } else {
                    tx.output.data.extend(data);
                }
                // Bound unsent application control data even when credit
                // is withheld for the lifetime of the connection.
                if tx.output.data.len() > WINDOW as usize {
                    return Err(Close::Application(A::OVERLOADED));
                }
            }
            if id / 4 < peer.uni_streams && tx.pending() {
                let available = lease.buffer_limit().saturating_sub(
                    base + A::session_buffered(&self.session) + space.buffered() + self.buffered
                        - before,
                );
                let slots = tx.slots(space, WRITE_QUANTUM * 2);
                let queued = tx.queue(id, space, &mut self.tx_total, peer, slots, available);
                if queued.waiting_for_memory {
                    ctx.wake_at(ctx.now + BUFFER_RETRY);
                } else if queued.progress && tx.pending() && tx.credit(peer, self.tx_total) != 0 {
                    ctx.waker.wake_by_ref();
                }
            }
            self.buffered = self.buffered - before + tx.output.data.capacity();
        }
        Ok(())
    }

    pub fn tick(
        &mut self,
        space: &mut Space,
        peer: &Peer,
        ctx: &mut Context<'_, A>,
        lease: &mut A::Budget,
        base: usize,
        path: PathLimits,
    ) -> Result<(), Close> {
        let mut finished = Vec::new();
        let mut reset = Vec::new();
        let mut admitting = Vec::new();
        let mut ready = self.ready.take(ctx.now);
        #[cfg(target_os = "linux")]
        let mut ready_requests = 0;
        let mut short_requests = 0;
        // Deliver control before request callbacks in the same turn.
        for &id in &ready {
            let Some(flow) = self.open.get_mut(&id) else {
                continue;
            };
            if flow.complete() {
                finished.push(id);
                continue;
            }
            match &mut flow.role {
                Role::Uni(parser) => {
                    let before = flow.rx.buffered_bytes() + A::uni_buffered(parser);
                    while !flow.rx.available().is_empty() {
                        let size = flow.rx.available().len();
                        ctx.app
                            .receive_uni_at(
                                &mut self.session,
                                parser,
                                flow.rx.available(),
                                false,
                                ctx.now,
                            )
                            .map_err(Close::Application)?;
                        flow.rx.consume(size);
                        self.consumed += size as u64;
                    }
                    if flow.rx.finished() {
                        ctx.app
                            .receive_uni_at(&mut self.session, parser, &[], true, ctx.now)
                            .map_err(Close::Application)?;
                        finished.push(id);
                    }
                    self.buffered = self.buffered - before + flow.buffered();
                }
                Role::Discard if flow.rx.has_final_size() => finished.push(id),
                Role::Admitting(_) => admitting.push(id),
                Role::Bidi(stream) => {
                    #[cfg(target_os = "linux")]
                    {
                        ready_requests += 1;
                    }
                    if flow.rx.has_final_size()
                        && flow.rx.high() <= FRAME_BYTES as u64
                        && flow.tx.offset == 0
                    {
                        short_requests += 1;
                    }
                    // Count resumed readers in the same turn, before sharing
                    // the congestion window among eligible senders.
                    if A::wants_write(stream) {
                        self.ready.writers.insert(id);
                    }
                }
                _ => {}
            }
            if id % 4 == 2 && flow.rx.consumed() + WINDOW / 2 >= flow.limit {
                flow.limit = flow.rx.consumed() + WINDOW;
                command(space, &[0x11, id, flow.limit]);
            }
        }
        let initial_write = ctx.app.wants_initial_write();
        // An isolated upload often finishes between bursts. Give the peer
        // its earned slot now and avoid a timer turn just for MAX_STREAMS.
        // Keep cumulative updates for bursts and the separate feedback
        // timer for applications that opt into a single initial write.
        let draining = A::draining(&self.session);
        let immediate_credit = cfg!(target_os = "linux")
            && !initial_write
            && !draining
            && self.pending_bidi.is_none()
            && matches!(finished.as_slice(), [id] if id % 4 == 0 && self.completed_upload(*id));
        for id in finished.drain(..) {
            ready.remove(&id);
            self.retire(space, id, (!immediate_credit).then_some(ctx.now));
        }
        if draining {
            self.drain();
        }
        // Honor GOAWAY and local drain before dispatching parked requests.
        for id in admitting {
            self.retry_open(id, space, ctx, lease);
        }
        self.publish_credit(space, ctx, initial_write);
        self.controls(space, peer, ctx, lease, base, ControlPhase::Start)?;

        // Round-robin starts *after the last stream actually served*. A turn
        // with no credit must not advance the cursor. Always drive deadlines
        // and receive-side work, including on streams without send credit.
        // Most turns only visit streams already in the ordered ready set.
        // Keep the original notification set intact when an additional
        // writer has credit but did not receive a read or timer wakeup.
        let mut candidates = std::borrow::Cow::Borrowed(&ready);
        let mut writers = 0;
        for &id in &self.ready.writers {
            let tx = &self.open[&id].tx;
            if tx.offset < tx.limit || (tx.output.finish && tx.output.data.is_empty()) {
                writers += 1;
                if !ready.contains(&id) {
                    candidates.to_mut().insert(id);
                }
            }
        }
        let share = path.send.div_ceil(writers.max(1)).max(FRAME_BYTES);
        let start = self.next_send;
        let transport_base = base;
        #[cfg(target_os = "linux")]
        // A lone multi-frame upload has no sibling reply to provide
        // feedback. Send its prefix now and let the ordinary writer wake
        // finish the response without waiting for another datagram.
        let defer_uploads = path.defer_uploads || (!initial_write && ready_requests == 1);
        #[cfg(not(target_os = "linux"))]
        let defer_uploads = self.upload_pacing.on_turn(ctx.now);
        let initial = self.initial_bidi_window();
        for &id in candidates.range(start..).chain(candidates.range(..start)) {
            let base = transport_base + A::session_buffered(&self.session);
            for sid in Self::extra_ids().filter(|&sid| !A::batch_uni(sid)) {
                let credit = self
                    .open
                    .get(&sid)
                    .filter(|f| sid / 4 < peer.uni_streams && !f.tx.pending())
                    .map_or(0, |f| {
                        f.tx.credit(peer, self.tx_total)
                            .min((f.tx.slots(space, WRITE_QUANTUM * 2) * FRAME_BYTES) as u64)
                    });
                A::uni_credit(&mut self.session, sid, credit as usize);
            }
            let Some(flow) = self.open.get_mut(&id) else {
                continue;
            };
            let Role::Bidi(stream) = &mut flow.role else {
                continue;
            };
            let tx = &mut flow.tx;
            let slots = tx.slots(space, share);
            let credit = tx
                .credit(peer, self.tx_total)
                .min((slots * FRAME_BYTES) as u64) as usize;
            let fin_only = tx.output.finish && tx.output.data.is_empty() && slots > 0;
            let notified = ready.contains(&id);
            if !notified && credit == 0 && !fin_only {
                continue;
            }
            if !notified && tx.pending() {
                let used = base + space.buffered() + self.buffered - tx.output.data.capacity();
                if lease.buffer_limit().saturating_sub(used) < tx.minimum_buffer() {
                    ctx.wake_at(ctx.now + BUFFER_RETRY);
                    continue;
                }
            }
            let allowance = if A::wants_write(stream) && tx.output.data.is_empty() && credit > 0 {
                let used = base + space.buffered() + self.buffered;
                let free = lease.buffer_limit().saturating_sub(used);
                let grant = SendBuffer::allowance(free, credit, ctx);
                // A memory retry is armed. Only actual input, an application
                // wake or a deadline needs a turn with zero allowance.
                if grant == 0 && !notified && !fin_only {
                    continue;
                }
                grant
            } else if initial_write
                && self.pending_bidi.is_some()
                && tx.output.data.is_empty()
                && credit > 0
                && flow.rx.has_final_size()
            {
                // A peer may consume a lone STREAM+FIN in its QUIC engine
                // and wait for a delayed ACK timer before polling HTTP again.
                // Only combine when a real credit update is due independently.
                // Wait for FIN to avoid a shared budget lookup per upload
                // fragment. The application rechecks its new reservation.
                let used = base + space.buffered() + self.buffered;
                let free = lease.buffer_limit().saturating_sub(used + FRAME_OVERHEAD);
                credit.min(FRAME_BYTES).min(free)
            } else {
                0
            };

            // Only one stream is executing on the worker. Temporarily
            // lend its own rx/tx capacity back while it transfers bytes
            // into the request or the reliable queue. Siblings stay billed.
            let others = self.buffered - flow.rx.buffered_bytes() - tx.output.data.capacity();
            if !lease.retain(base + others + space.buffered()) {
                return Err(Close::Application(A::OVERLOADED));
            }
            self.buffered = others;
            let mut input = flow.rx.input();
            let before = input.available().len();
            let waker = flow
                .waker
                .get_or_insert_with(|| self.ready.register(id, ctx.waker));
            let first_write = tx.offset == 0 && tx.output.data.is_empty();
            let mut turn = Context {
                app: ctx.app,
                tls: ctx.tls,
                events: ctx.events,
                now: ctx.now,
                waker,
                allowance,
                reply_credit: if input.has_final_size() && tx.output.data.is_empty() {
                    credit
                } else {
                    0
                },
                next: None,
            };
            let action = match A::poll(
                &mut self.session,
                stream,
                &mut input,
                &mut tx.output,
                &mut turn,
            ) {
                Ok(action) => action,
                Err(code) => {
                    self.buffered += flow.buffered();
                    return Err(Close::Application(code));
                }
            };
            if flow.deadline != turn.next || flow.deadline.is_some_and(|at| at <= ctx.now) {
                if let Some(at) = flow.deadline.take() {
                    self.ready.deadlines.remove(&(at, id));
                }
                if let Some(at) = turn.next {
                    self.ready.deadlines.insert((at, id));
                    flow.deadline = Some(at);
                }
            }
            let consumed = before - input.available().len();
            flow.rx.consume(consumed);
            self.consumed += consumed as u64;
            flow.window.delivered += consumed as u64;
            self.rx_window.delivered += consumed as u64;
            if action == Action::Reset {
                reset.push(id);
            } else {
                if action == Action::StopReceiving && !flow.stopped {
                    // Remember application cancellation even at FIN so a
                    // late RESET_STREAM cannot cancel the response again.
                    flow.stopped = true;
                    if !flow.rx.finished() {
                        self.consumed += flow.rx.discard();
                        if !flow.rx.has_final_size() {
                            command(space, &[5, id, A::NO_ERROR]);
                        }
                    }
                }
                if !flow.stopped
                    && !A::receive_blocked(stream)
                    && !flow.rx.has_final_size()
                    && flow.window.advance(
                        &mut flow.limit,
                        flow.rx.consumed(),
                        initial,
                        ctx.now,
                        path.rtt,
                        || {
                            lease.buffer_limit().saturating_sub(
                                base + space.buffered()
                                    + self.buffered
                                    + flow.rx.buffered_bytes()
                                    + tx.output.data.capacity(),
                            )
                        },
                    )
                {
                    command(space, &[0x11, id, flow.limit]);
                }
            }
            // Current input and output were lent to poll and are still
            // excluded from self.buffered. Protect both while queuing any
            // instructions before the dependent response.
            let flow = if A::EXTRA_UNI_STREAMS != 0 && action != Action::Reset {
                let held = transport_base + flow.buffered();
                self.controls(space, peer, ctx, lease, held, ControlPhase::BeforeResponse)?;
                self.open.get_mut(&id).expect("active bidirectional stream")
            } else {
                flow
            };
            let base = transport_base + A::session_buffered(&self.session);
            if action != Action::Reset {
                let Role::Bidi(stream) = &mut flow.role else {
                    unreachable!()
                };
                let tx = &mut flow.tx;
                let slots = slots.min(tx.slots(space, share));
                let queued = if slots != 0 && tx.pending() {
                    let used = base + self.buffered + space.buffered() + flow.rx.buffered_bytes();
                    let available = lease.buffer_limit().saturating_sub(used);
                    // A complete short reply must fit the original two slots,
                    // both flow-control limits and both frame allocations.
                    // Never pull a streaming reader to fill a packet.
                    let prefix = tx.output.data.len();
                    let short_request = flow.rx.high() <= FRAME_BYTES as u64;
                    let mut combine = false;
                    let separate = if first_write
                        && (!defer_uploads || short_request)
                        && slots > 1
                        && !tx.output.finish
                        && prefix < FRAME_BYTES
                        && flow.rx.finished()
                        && A::wants_write(stream)
                    {
                        let limit = tx.credit(peer, self.tx_total).min(FRAME_BYTES as u64) as usize;
                        let limit = limit
                            .min(available.saturating_sub(2 * FRAME_OVERHEAD))
                            .saturating_sub(prefix);
                        if limit == 0 {
                            None
                        } else if cfg!(target_os = "linux") && short_request && short_requests > 1 {
                            // Preserve independent feedback for a single request.
                            // Multiplexed short replies can finish in the first
                            // write without allocating a temporary suffix.
                            combine = A::append_buffered_fin(stream, &mut tx.output.data, limit)
                                .map_err(Close::Application)?;
                            let allowed = if combine { limit } else { 0 };
                            if !(prefix..=prefix + allowed).contains(&tx.output.data.len()) {
                                return Err(Close::Application(A::OVERLOADED));
                            }
                            tx.output.finish = combine;
                            None
                        } else {
                            let suffix = A::take_buffered_fin(stream, limit);
                            if suffix.as_ref().is_some_and(|data| data.len() > limit) {
                                return Err(Close::Application(A::OVERLOADED));
                            }
                            suffix
                        }
                    } else {
                        None
                    };
                    let queued = tx.queue(id, space, &mut self.tx_total, peer, slots, available);
                    if combine {
                        space.queue.mark_reply(id);
                    }
                    if let Some(data) = separate {
                        debug_assert!(queued.progress && !tx.pending());
                        tx.output = Output { data, finish: true };
                        let free = available - prefix - FRAME_OVERHEAD;
                        tx.queue(id, space, &mut self.tx_total, peer, 1, free);
                        debug_assert!(tx.fin_queued);
                    }
                    queued
                } else {
                    Queued::default()
                };
                if queued.waiting_for_memory {
                    ctx.wake_at(ctx.now + BUFFER_RETRY);
                }
                // A reader given a positive allowance that produced no
                // output must rearm its waker or register a deadline.
                let source = A::wants_write(stream) && (allowance == 0 || queued.progress);
                let pending = tx.pending();
                if pending || source {
                    self.ready.writers.insert(id);
                } else {
                    self.ready.writers.remove(&id);
                }
                if queued.progress {
                    self.next_send = id + 4;
                    if source && tx.output.data.is_empty() {
                        // A zero-length FIN can follow the last available
                        // byte of credit. Give the reader one EOF check.
                        self.ready.pending.insert(id);
                        ctx.waker.wake_by_ref();
                    } else if pending
                        && !queued.waiting_for_memory
                        && tx.credit(peer, self.tx_total) != 0
                        && tx.slots(space, share) > 0
                    {
                        ctx.waker.wake_by_ref();
                    }
                }
            }
            if action != Action::Reset && flow.complete() {
                finished.push(id);
            }
            // A parser yield can leave a short unread tail in the same
            // allocation as the bytes just transferred to the handler.
            let held = flow.buffered();
            if held != 0 && base + self.buffered + space.buffered() + held > lease.buffer_limit() {
                flow.compact();
            }
            self.buffered += flow.buffered();
        }
        for id in finished {
            self.retire(space, id, None);
        }
        for id in reset {
            self.cancel(space, id, None)?;
        }
        if A::EXTRA_UNI_STREAMS != 0 {
            self.controls(space, peer, ctx, lease, base, ControlPhase::End)?;
        }
        if let Some(&(at, _)) = self.ready.deadlines.first() {
            ctx.wake_at(at);
        }
        let base = transport_base + A::session_buffered(&self.session);
        if self.rx_window.advance(
            &mut self.rx_limit,
            self.consumed,
            CONNECTION_WINDOW,
            ctx.now,
            path.rtt,
            || {
                lease
                    .buffer_limit()
                    .saturating_sub(base + space.buffered() + self.buffered)
            },
        ) {
            command(space, &[0x10, self.rx_limit]);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
