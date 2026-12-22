//! Worker-private HTTP scheduling. Network notifications, timers and budget
//! continuations all enqueue the same non-reused connection ID.
use crate::{AccessLog, CONNECTIONS_PER_TICK, Handler, HttpConfig, request_id, v1, v2};
#[cfg(windows)]
use aeg_maia::memory::ConnectionTableReclaim;
use aeg_maia::timer::{TimerError, TimerId, TimerService};
use std::collections::{HashMap, VecDeque};
use std::io::{ErrorKind, Read};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU64, Ordering},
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
    proxy: bool,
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
            proxy: exchange.uses_proxy_timeouts(),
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
            .checked_add(config.response_wait(self.proxy))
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

// The queue owns the service stamp while a signal is pending. A new
// connection has never been served and precedes previously served peers.
const QUEUED: u64 = 0;
const UNSEEN: u64 = 1;
type Ready = Arc<Mutex<VecDeque<(u64, u64)>>>;

struct Signal {
    id: u64,
    last_served: AtomicU64,
    ready: Ready,
}

impl Signal {
    // Carry the request's age into the first wake after parking for its
    // response. Never restore first-use priority or overwrite a queued wake.
    fn keep_exchange_order(&self, previous: u64, current: u64) {
        if previous > UNSEEN {
            let _ = self.last_served.compare_exchange(
                current,
                previous,
                Ordering::AcqRel,
                Ordering::Acquire,
            );
        }
    }
}

impl Wake for Signal {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let stamp = self.last_served.swap(QUEUED, Ordering::AcqRel);
        if stamp != QUEUED {
            self.ready
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .push_back((stamp, self.id));
        }
    }
}

// Keep both transports inline to avoid an allocation on every accepted socket.
#[allow(clippy::large_enum_variant)]
pub(super) enum Connection {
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
            Self::Http1(c) => c.deadline(config),
            Self::Http2(c) => c.deadline(config),
        }
    }
}

struct Entry {
    connection: Connection,
    signal: Arc<Signal>,
    timer: Option<TimerId>,
}

impl Entry {
    fn arm(&mut self, timers: &TimerService, deadline: Option<Instant>) -> Result<(), TimerError> {
        let Some(deadline) = deadline else {
            self.cancel(timers);
            return Ok(());
        };
        if let Some(id) = self.timer {
            if timers.reset_at(id, deadline)? {
                return Ok(());
            }
        }
        // A one-shot timer that fired before this turn must be replaced.
        let signal = self.signal.clone();
        self.timer = Some(timers.schedule_at(deadline, move |_| signal.wake_by_ref())?);
        Ok(())
    }

    fn cancel(&mut self, timers: &TimerService) {
        if let Some(id) = self.timer.take() {
            timers.cancel(id);
        }
    }
}

pub(super) struct Scheduler {
    timers: TimerService,
    ready: Ready,
    entries: HashMap<u64, Entry>,
    #[cfg(windows)]
    reclaim: ConnectionTableReclaim,
    next_id: u64,
    service_order: u64,
}

impl Scheduler {
    pub(super) fn new(timers: TimerService) -> Self {
        Self {
            timers,
            ready: Ready::default(),
            entries: HashMap::new(),
            #[cfg(windows)]
            reclaim: ConnectionTableReclaim::default(),
            next_id: 0,
            service_order: UNSEEN,
        }
    }

    pub(super) fn insert(
        &mut self,
        connection: impl Into<Connection>,
        config: &HttpConfig,
    ) -> Result<(), String> {
        self.next_id = self
            .next_id
            .checked_add(1)
            .ok_or("HTTP connection ID exhausted")?;
        let signal = Arc::new(Signal {
            id: self.next_id,
            last_served: AtomicU64::new(UNSEEN),
            ready: self.ready.clone(),
        });
        let mut connection = connection.into();
        match &mut connection {
            Connection::Http1(c) => c.watch_io(signal.clone().into()),
            Connection::Http2(c) => c.watch_io(signal.clone().into()),
        }
        let deadline = connection.deadline(config);
        let mut entry = Entry {
            connection,
            signal,
            timer: None,
        };
        entry
            .arm(&self.timers, deadline)
            .map_err(|e| e.to_string())?;
        self.entries.insert(self.next_id, entry);
        Ok(())
    }

    #[cfg(any(test, target_os = "linux"))]
    pub(super) fn len(&self) -> usize {
        self.entries.len()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub(super) fn has_pending_work(&self) -> bool {
        !self
            .ready
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_empty()
    }

    pub(super) fn wake_all(&self) {
        // Only a lifecycle transition needs to visit idle keep-alives.
        for entry in self.entries.values() {
            entry.signal.wake_by_ref();
        }
    }

    pub(super) fn tick(
        &mut self,
        config: &HttpConfig,
        handler: &dyn Handler,
        draining: bool,
    ) -> Result<Vec<AccessLog>, String> {
        // Entries are large and inline. Rehash only after a sustained drop.
        // Queue items and timers reference IDs, so moving entries is safe.
        #[cfg(windows)]
        if let Some(target) = self
            .reclaim
            .target(self.entries.len(), self.entries.capacity())
        {
            self.entries.shrink_to(target);
            self.ready
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .shrink_to(target);
        }
        // Snapshot the queue length so a hot stream cannot consume a second
        // budget until the worker has checked control and network events.
        let mut batch = [(0, 0); CONNECTIONS_PER_TICK];
        let count = {
            let mut ready = self.ready.lock().unwrap_or_else(|p| p.into_inner());
            let count = ready.len().min(batch.len());
            for (slot, item) in batch.iter_mut().zip(ready.drain(..count)) {
                *slot = item;
            }
            count
        };
        // A keep-alive that just missed a poll can otherwise wait behind
        // the same hot peers twice. Keep FIFO admission and break ties in
        // notification order, including first use. Never sort under the lock.
        let batch = &mut batch[..count];
        batch.sort_by_key(|&(stamp, _)| stamp);
        let mut logs = Vec::new();
        let mut next_id = request_id::for_turn(count);
        for &(previous, id) in batch.iter() {
            let Some(entry) = self.entries.get_mut(&id) else {
                continue;
            };
            self.service_order = self.service_order.saturating_add(1);
            entry
                .signal
                .last_served
                .store(self.service_order, Ordering::Release);
            let TickResult {
                alive,
                logs: outcomes,
            } = match &mut entry.connection {
                Connection::Http1(c) => {
                    let result = c.tick(config, handler, draining, &mut next_id);
                    if c.entered_proxy_wait() {
                        entry
                            .signal
                            .keep_exchange_order(previous, self.service_order);
                    }
                    result
                }
                Connection::Http2(c) => c.tick(config, handler, draining),
            };
            logs.extend(outcomes);
            if !alive {
                entry.cancel(&self.timers);
                self.entries.remove(&id);
                continue;
            }
            entry
                .arm(&self.timers, entry.connection.deadline(config))
                .map_err(|e| e.to_string())?;
            if matches!(&entry.connection, Connection::Http1(c) if c.yielded()) {
                entry.signal.wake_by_ref();
            }
        }
        Ok(logs)
    }
}

impl Drop for Scheduler {
    fn drop(&mut self) {
        for entry in self.entries.values_mut() {
            entry.cancel(&self.timers);
        }
    }
}

#[cfg(test)]
mod order_tests {
    use super::*;

    fn served() -> Arc<Signal> {
        Arc::new(Signal {
            id: 7,
            last_served: AtomicU64::new(9),
            ready: Ready::default(),
        })
    }

    #[test]
    fn proxy_wait_preserves_one_turn_without_reusing_first_service_priority() {
        for (previous, expected) in [(UNSEEN, 9), (3, 3)] {
            let signal = served();
            signal.keep_exchange_order(previous, 9);
            signal.wake_by_ref();
            assert_eq!(
                signal.ready.lock().unwrap().pop_front(),
                Some((expected, 7))
            );
            signal.last_served.store(10, Ordering::Release);
            signal.wake_by_ref();
            assert_eq!(signal.ready.lock().unwrap().pop_front(), Some((10, 7)));
        }
    }

    #[test]
    fn concurrent_wake_keeps_its_place_without_a_second_notification() {
        let signal = served();
        signal.wake_by_ref();
        signal.keep_exchange_order(3, 9);
        signal.wake_by_ref();
        assert_eq!(signal.last_served.load(Ordering::Acquire), QUEUED);
        assert_eq!(signal.ready.lock().unwrap().make_contiguous(), &[(9, 7)]);
    }
}
