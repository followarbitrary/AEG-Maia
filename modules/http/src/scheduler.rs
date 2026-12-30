//! Linux network batches address worker-private connection slots directly.
//! Only deferred work and portable event loops need the continuation queue.
use crate::timeout::ResponseWait;
use crate::{AccessLog, CONNECTIONS_PER_TICK, Handler, HttpConfig, request_id, v1, v2};
#[cfg(windows)]
use aeg_maia::memory::ConnectionTableReclaim;
use aeg_maia::timer::{TimerError, TimerId, TimerService};
use std::collections::VecDeque;
use std::io::{ErrorKind, Read};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicU8, Ordering},
};
use std::task::Wake;
use std::time::{Duration, Instant};

pub(crate) struct TickResult {
    pub alive: bool,
    /// HTTP outcomes (including parse failures), not proof of delivery to the peer.
    pub logs: Vec<AccessLog>,
}

/// First whole millisecond at which the average falls below the minimum.
pub(crate) fn rate_deadline(
    start: Instant,
    bytes: u64,
    minimum: u64,
    grace_ms: u64,
) -> Option<Instant> {
    let rate_ms = bytes.saturating_mul(1000).checked_div(minimum)?;
    start.checked_add(Duration::from_millis(
        grace_ms.max(rate_ms.saturating_add(1)),
    ))
}

/// Only time with data available to send measures the client's write rate.
/// Keep the original absolute deadline even across repeated file or upstream waits.
#[derive(Default)]
pub(crate) struct WriteProgress {
    source_wait: ResponseWait,
    waiting_since: Option<Instant>,
    paused: Duration,
}

/// Shared HTTP/2 and HTTP/3 reader outcomes. A source never owns the
/// transport window or decides how the final data is framed.
pub(crate) enum BodyRead {
    Data(usize),
    Eof,
    Pending,
    Interrupted,
    Failed,
}

impl WriteProgress {
    pub(crate) fn for_exchange(exchange: &dyn crate::Exchange) -> Self {
        Self {
            source_wait: ResponseWait::for_exchange(exchange),
            ..Self::default()
        }
    }

    pub(crate) fn wait_for_source(&mut self, now: Instant) {
        // An unrelated wake or a partial chunk header cannot renew the gap.
        self.waiting_since.get_or_insert(now);
    }

    pub(crate) fn resume(&mut self, now: Instant) -> bool {
        let Some(start) = self.waiting_since.take() else {
            return false;
        };
        self.paused += now.saturating_duration_since(start);
        true
    }

    pub(crate) fn waiting(&self) -> bool {
        self.waiting_since.is_some()
    }

    pub(crate) fn read_body(
        &mut self,
        reader: &mut dyn Read,
        buf: &mut [u8],
        known_length: bool,
        asynchronous: bool,
        now: Instant,
    ) -> BodyRead {
        debug_assert!(!buf.is_empty());
        match reader.read(buf) {
            Ok(n) if n <= buf.len() && (n != 0 || !known_length) => {
                self.resume(now);
                if n == 0 {
                    BodyRead::Eof
                } else {
                    BodyRead::Data(n)
                }
            }
            Err(e) if e.kind() == ErrorKind::Interrupted => BodyRead::Interrupted,
            Err(e) if asynchronous && e.kind() == ErrorKind::WouldBlock => {
                self.wait_for_source(now);
                BodyRead::Pending
            }
            _ => BodyRead::Failed,
        }
    }

    fn source_deadline(&self, config: &HttpConfig) -> Option<Instant> {
        self.waiting_since?
            .checked_add(self.source_wait.duration(config))
    }

    /// A delayed timer can observe both deadlines expired. Only attribute
    /// the failure to the reader if its own wait expired first.
    pub(crate) fn source_timed_out(
        &self,
        config: &HttpConfig,
        start: Instant,
        now: Instant,
    ) -> bool {
        self.source_deadline(config).is_some_and(|gap| {
            gap <= now
                && start
                    .checked_add(Duration::from_millis(config.write_timeout_ms))
                    .is_none_or(|absolute| gap <= absolute)
        })
    }

    pub(crate) fn deadline(
        &self,
        config: &HttpConfig,
        start: Instant,
        sent: u64,
        last_io: Option<Instant>,
    ) -> Option<Instant> {
        let absolute = start.checked_add(Duration::from_millis(config.write_timeout_ms));
        if self.waiting() {
            return absolute
                .into_iter()
                .chain(self.source_deadline(config))
                .min();
        }
        let idle = last_io
            .and_then(|last| last.checked_add(Duration::from_millis(config.idle_timeout_ms)));
        let rate = rate_deadline(
            start + self.paused,
            sent,
            config.min_write_bytes_per_sec,
            config.min_write_grace_ms,
        );
        absolute.into_iter().chain(idle).chain(rate).min()
    }
}

const TURN_TIME: Duration = Duration::from_millis(1);

#[derive(Default)]
struct Continuations {
    queue: Mutex<VecDeque<u64>>,
    pending: AtomicBool,
}

// An I/O callback can satisfy an already queued timer or budget wake. Leave
// its ID in the queue, but ignore it unless a later wake requests another turn.
const IDLE: u8 = 0;
const QUEUED: u8 = 1;
const SATISFIED: u8 = 2;
// Earlier timeout checks must never replace an actual I/O or handler wake.
const TIMER_ONLY: u8 = 3;

struct Signal {
    id: u64,
    continuation: AtomicU8,
    ready: Arc<Continuations>,
}

impl Wake for Signal {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        if aeg_maia::net::dispatch_ready("http", self.id) {
            return;
        }
        if self.continuation.swap(QUEUED, Ordering::AcqRel) == IDLE {
            self.enqueue();
        }
    }
}

impl Signal {
    fn notify_timer(&self) {
        let mut state = self.continuation.load(Ordering::Acquire);
        while matches!(state, IDLE | SATISFIED) {
            match self.continuation.compare_exchange_weak(
                state,
                TIMER_ONLY,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(IDLE) => return self.enqueue(),
                Ok(_) => return, // SATISFIED already has an entry in the queue.
                Err(observed) => state = observed,
            }
        }
    }

    fn enqueue(&self) {
        let mut queue = self.ready.queue.lock().unwrap_or_else(|p| p.into_inner());
        queue.push_back(self.id);
        self.ready.pending.store(true, Ordering::Release);
    }
}

// Keep both transports inline to avoid an allocation on every accepted socket.
#[allow(clippy::large_enum_variant)]
pub(super) enum Connection {
    // While polling, the socket and lease move together into the selected
    // codec. An empty slot means the negotiation closed this connection.
    Proxy(Option<crate::proxy_protocol::Handshake>),
    Negotiating(Option<crate::negotiation::Negotiation>),
    Http1(v1::Connection),
    Http2(v2::Connection),
}

impl From<v1::Connection> for Connection {
    fn from(connection: v1::Connection) -> Self {
        Self::Http1(connection)
    }
}

impl From<v2::Connection> for Connection {
    fn from(connection: v2::Connection) -> Self {
        Self::Http2(connection)
    }
}

impl Connection {
    fn deadline(&self, config: &HttpConfig) -> Option<Instant> {
        match self {
            Self::Proxy(slot) => slot.as_ref().map(|c| c.deadline),
            Self::Negotiating(slot) => slot.as_ref().and_then(|c| c.deadline(config)),
            Self::Http1(c) => c.deadline(config),
            Self::Http2(c) => c.deadline(config),
        }
    }
}

struct Alarm {
    id: TimerId,
    at: Instant,
    // Shutdown drops pending callbacks without notifying the connection.
    pending: std::sync::Weak<()>,
}

struct Entry {
    connection: Connection,
    // The accepting listener owns dispatch, even when negotiation replaces
    // the codec or a timer resumes the connection in a later turn.
    handler: Arc<dyn Handler>,
    signal: Arc<Signal>,
    timer: Option<Alarm>,
    last_batch: u64,
}

impl Entry {
    fn arm(
        &mut self,
        timers: &TimerService,
        config: &HttpConfig,
        now: Instant,
    ) -> Result<(), TimerError> {
        let Some(deadline) = self.connection.deadline(config) else {
            self.cancel(timers);
            return Ok(());
        };
        // Keep one early check as an HTTP/1 connection alternates between
        // waiting for the origin and waiting for its next request. Shorter
        // deadlines still take effect immediately. An early check only
        // refreshes the alarm without polling the exchange or doing socket I/O.
        if let Some(alarm) = &mut self.timer {
            if matches!(self.connection, Connection::Http1(_))
                && now < alarm.at
                && alarm.at <= deadline
                && alarm.pending.strong_count() != 0
            {
                return Ok(());
            }
            if timers.reset_at(alarm.id, deadline)? {
                alarm.at = deadline;
                return Ok(());
            }
        }
        let signal = self.signal.clone();
        let live = Arc::new(());
        let pending = Arc::downgrade(&live);
        let id = timers.schedule_at(deadline, move |_| {
            let _live = &live;
            signal.notify_timer();
        })?;
        self.timer = Some(Alarm {
            id,
            at: deadline,
            pending,
        });
        Ok(())
    }

    fn cancel(&mut self, timers: &TimerService) {
        if let Some(alarm) = self.timer.take() {
            timers.cancel(alarm.id);
        }
    }
}

// HTTP admission supports at most 65,536 simultaneous connections. Reserve
// the low 16 bits for the slot and never reuse a generation on this worker.
const PAGE_SIZE: usize = 16;

#[derive(Default)]
struct Page {
    slots: Option<Box<[Option<Entry>]>>,
    live: usize,
}

#[derive(Default)]
struct ConnectionPool {
    pages: Vec<Page>,
    free: Vec<u16>,
    generation: u64,
}

impl ConnectionPool {
    fn len(&self) -> usize {
        self.pages.len() * PAGE_SIZE - self.free.len()
    }

    // Reserve no slot until commit: a failed timer registration leaves the
    // free list untouched, but any wake it emitted cannot alias a later slot.
    fn next_id(&mut self) -> Result<u64, String> {
        if self.free.is_empty() {
            let base = u16::try_from(self.pages.len() * PAGE_SIZE)
                .map_err(|_| "HTTP connection pool full")?;
            self.free
                .extend((0..PAGE_SIZE as u16).rev().map(|i| base + i));
            self.pages.push(Page::default());
        }
        self.generation = self
            .generation
            .checked_add(1 << u16::BITS)
            .ok_or("HTTP connection ID exhausted")?;
        Ok(self.generation | u64::from(*self.free.last().unwrap()))
    }

    fn insert(&mut self, entry: Entry) {
        let slot = usize::from(self.free.pop().unwrap());
        debug_assert_eq!(slot, entry.signal.id as u16 as usize);
        let page = &mut self.pages[slot / PAGE_SIZE];
        let slots = page
            .slots
            .get_or_insert_with(|| std::iter::repeat_with(|| None).take(PAGE_SIZE).collect());
        slots[slot % PAGE_SIZE] = Some(entry);
        page.live += 1;
    }

    fn get_mut(&mut self, id: u64) -> Option<&mut Entry> {
        let slot = id as u16 as usize;
        let page = self.pages.get_mut(slot / PAGE_SIZE)?;
        let entry = page.slots.as_mut()?[slot % PAGE_SIZE].as_mut()?;
        (entry.signal.id == id).then_some(entry)
    }

    // Only called after validating the generation in get_mut.
    fn release(&mut self, id: u64) {
        let slot = id as u16 as usize;
        let page = &mut self.pages[slot / PAGE_SIZE];
        page.slots.as_mut().unwrap()[slot % PAGE_SIZE] = None;
        page.live -= 1;
        self.free.push(slot as u16);
        // Retain the first page for sparse traffic, release empty burst pages.
        if page.live == 0 && slot >= PAGE_SIZE {
            page.slots = None;
        }
    }
}

pub(super) struct Scheduler {
    timers: TimerService,
    ready: Arc<Continuations>,
    pending: VecDeque<u64>,
    pool: ConnectionPool,
    batch: u64,
    #[cfg(windows)]
    reclaim: ConnectionTableReclaim,
}

impl Scheduler {
    pub(super) fn new(timers: TimerService) -> Self {
        Self {
            timers,
            ready: Arc::default(),
            pending: VecDeque::new(),
            pool: ConnectionPool::default(),
            batch: 0,
            #[cfg(windows)]
            reclaim: ConnectionTableReclaim::default(),
        }
    }

    pub(super) fn insert(
        &mut self,
        connection: impl Into<Connection>,
        config: &HttpConfig,
        handler: Arc<dyn Handler>,
    ) -> Result<u64, String> {
        let id = self.pool.next_id()?;
        let signal = Arc::new(Signal {
            id,
            continuation: AtomicU8::new(IDLE),
            ready: self.ready.clone(),
        });
        let mut connection = connection.into();
        match &mut connection {
            Connection::Proxy(Some(c)) => c.socket.watch_io(signal.clone().into()),
            Connection::Proxy(None) => return Err("PROXY handshake already closed".into()),
            Connection::Negotiating(Some(c)) => c.socket.watch_io(signal.clone().into()),
            Connection::Negotiating(None) => return Err("HTTP negotiation already closed".into()),
            Connection::Http1(c) => c.watch_io(signal.clone().into()),
            Connection::Http2(c) => c.watch_io(signal.clone().into()),
        }
        let mut entry = Entry {
            connection,
            handler,
            signal,
            timer: None,
            last_batch: 0,
        };
        entry
            .arm(&self.timers, config, Instant::now())
            .map_err(|e| e.to_string())?;
        self.pool.insert(entry);
        Ok(id)
    }

    pub(super) fn len(&self) -> usize {
        self.pool.len()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub(super) fn has_pending_work(&self) -> bool {
        !self.pending.is_empty() || self.ready.pending.load(Ordering::Acquire)
    }

    pub(super) fn wake_all(&self) {
        // Only a lifecycle transition needs to visit idle keep-alives.
        for page in &self.pool.pages {
            if let Some(slots) = &page.slots {
                for entry in slots.iter().flatten() {
                    entry.signal.wake_by_ref();
                }
            }
        }
    }

    pub(crate) fn network_ready(
        &mut self,
        ids: &[u64],
        config: &HttpConfig,
        draining: bool,
    ) -> Result<Vec<AccessLog>, String> {
        let mut logs = Vec::new();
        let mut next_id = request_id::for_turn(ids.len());
        self.batch = self.batch.wrapping_add(1);
        // Process the entire kernel batch in delivery order. Client and
        // upstream readiness can target the same exchange within one poll.
        for &id in ids {
            let Some(entry) = self.pool.get_mut(id) else {
                continue;
            };
            if entry.last_batch == self.batch {
                continue;
            }
            entry.last_batch = self.batch;
            if matches!(
                entry.signal.continuation.load(Ordering::Acquire),
                QUEUED | TIMER_ONLY
            ) {
                entry.signal.continuation.swap(SATISFIED, Ordering::AcqRel);
            }
            let outcome =
                entry.drive(&self.timers, config, draining, &mut next_id, Instant::now())?;
            logs.extend(outcome.logs);
            if !outcome.alive {
                self.pool.release(id);
            }
        }
        Ok(logs)
    }

    pub(super) fn tick(
        &mut self,
        config: &HttpConfig,
        draining: bool,
    ) -> Result<Vec<AccessLog>, String> {
        self.tick_with_clock(config, draining, Instant::now)
    }

    pub(crate) fn tick_with_clock(
        &mut self,
        config: &HttpConfig,
        draining: bool,
        mut now: impl FnMut() -> Instant,
    ) -> Result<Vec<AccessLog>, String> {
        #[cfg(windows)]
        if let Some(target) = self
            .reclaim
            .target(self.pool.len(), self.pending.capacity())
        {
            self.pending.shrink_to(target);
            self.ready
                .queue
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .shrink_to(target);
        }
        if self.pending.is_empty() {
            if !self.ready.pending.load(Ordering::Acquire) {
                return Ok(Vec::new());
            }
            let mut queue = self.ready.queue.lock().unwrap_or_else(|p| p.into_inner());
            std::mem::swap(&mut *queue, &mut self.pending);
            self.ready.pending.store(false, Ordering::Release);
        }
        // Keep callbacks and budget continuations bounded. A reentrant wake
        // goes to the next snapshot, never back into the current batch.
        let start = now();
        let count = self.pending.len().min(CONNECTIONS_PER_TICK);
        let mut logs = Vec::new();
        let mut next_id = request_id::for_turn(count);
        for index in 0..count {
            let current = now();
            if index != 0 && current.saturating_duration_since(start) >= TURN_TIME {
                break;
            }
            let id = self.pending.pop_front().unwrap();
            let Some(entry) = self.pool.get_mut(id) else {
                continue;
            };
            match entry.signal.continuation.swap(IDLE, Ordering::AcqRel) {
                TIMER_ONLY
                    if matches!(entry.connection, Connection::Http1(_))
                        && entry
                            .connection
                            .deadline(config)
                            .is_some_and(|at| at > current) =>
                {
                    entry
                        .arm(&self.timers, config, current)
                        .map_err(|e| e.to_string())?;
                    continue;
                }
                QUEUED | TIMER_ONLY => {}
                _ => continue,
            }
            let outcome = entry.drive(&self.timers, config, draining, &mut next_id, current)?;
            logs.extend(outcome.logs);
            if !outcome.alive {
                self.pool.release(id);
            }
        }
        Ok(logs)
    }
}

impl Entry {
    fn drive(
        &mut self,
        timers: &TimerService,
        config: &HttpConfig,
        draining: bool,
        next_id: &mut dyn FnMut(&[u8]) -> Option<String>,
        now: Instant,
    ) -> Result<TickResult, String> {
        // Network callbacks and queued continuations drive the same socket.
        // Run the selected codec immediately so prefetched bytes need no new edge.
        if let Connection::Proxy(slot) = &mut self.connection {
            let pending = slot.take().filter(|_| !draining);
            if let Some(next) =
                pending.and_then(|c| c.poll(config, now, self.signal.clone().into()))
            {
                self.connection = next;
            }
        }
        if let Connection::Negotiating(slot) = &mut self.connection {
            let pending = slot.take().filter(|_| !draining);
            if let Some(next) =
                pending.and_then(|c| c.poll(config, self.signal.clone().into(), now))
            {
                self.connection = next;
            }
        }
        let handler = self.handler.as_ref();
        let result = match &mut self.connection {
            Connection::Proxy(slot) => TickResult {
                alive: slot.is_some(),
                logs: Vec::new(),
            },
            Connection::Negotiating(slot) => TickResult {
                alive: slot.is_some(),
                logs: Vec::new(),
            },
            Connection::Http1(c) => c.tick_at(config, handler, draining, next_id, now),
            Connection::Http2(c) => c.tick_at(config, handler, draining, now),
        };
        if result.alive {
            self.arm(timers, config, now).map_err(|e| e.to_string())?;
            if matches!(&self.connection, Connection::Http1(c) if c.yielded()) {
                self.signal.wake_by_ref();
            }
        } else {
            self.cancel(timers);
        }
        Ok(result)
    }
}

impl Drop for Scheduler {
    fn drop(&mut self) {
        for page in &mut self.pool.pages {
            if let Some(slots) = &mut page.slots {
                for entry in slots.iter_mut().flatten() {
                    entry.cancel(&self.timers);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timeout_check_never_masks_real_work_or_duplicates_a_queued_id() {
        for timer_first in [true, false] {
            let ready = Arc::new(Continuations::default());
            let signal = Arc::new(Signal {
                id: 42,
                continuation: AtomicU8::new(IDLE),
                ready: ready.clone(),
            });
            if timer_first {
                signal.notify_timer();
                assert_eq!(signal.continuation.load(Ordering::Acquire), TIMER_ONLY);
            }
            signal.wake_by_ref();
            signal.notify_timer();
            assert_eq!(signal.continuation.load(Ordering::Acquire), QUEUED);
            // A direct turn has consumed the work, but its queue slot is
            // still present. An alarm may reclaim that slot for a recheck.
            signal.continuation.store(SATISFIED, Ordering::Release);
            signal.notify_timer();
            assert_eq!(signal.continuation.load(Ordering::Acquire), TIMER_ONLY);
            signal.wake_by_ref();
            assert_eq!(signal.continuation.load(Ordering::Acquire), QUEUED);
            assert_eq!(*ready.queue.lock().unwrap(), [42]);
        }
    }
}
