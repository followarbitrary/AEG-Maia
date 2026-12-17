//! Worker-private HTTP scheduling. Network notifications, timers and budget
//! continuations all enqueue the same non-reused connection ID.
use crate::{AccessLog, CONNECTIONS_PER_TICK, Handler, HttpConfig, request_id, v1, v2};
use aeg_maia::timer::{TimerError, TimerId, TimerService};
use std::collections::{HashMap, VecDeque};
use std::io::{ErrorKind, Read};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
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
        let timeout = if self.proxy {
            config.effective_proxy_response_timeout_ms()
        } else {
            config.idle_timeout_ms
        };
        self.waiting_since?
            .checked_add(Duration::from_millis(timeout))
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

type Ready = Arc<Mutex<VecDeque<u64>>>;

struct Signal {
    id: u64,
    queued: AtomicBool,
    ready: Ready,
}

impl Wake for Signal {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        if !self.queued.swap(true, Ordering::AcqRel) {
            self.ready
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .push_back(self.id);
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
    next_id: u64,
}

impl Scheduler {
    pub(super) fn new(timers: TimerService) -> Self {
        Self {
            timers,
            ready: Ready::default(),
            entries: HashMap::new(),
            next_id: 0,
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
            queued: AtomicBool::new(false),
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

    #[cfg(test)]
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
        // Snapshot the queue length so a hot stream cannot consume a second
        // budget until the worker has checked control and network events.
        let mut batch = [0; CONNECTIONS_PER_TICK];
        let count = {
            let mut ready = self.ready.lock().unwrap_or_else(|p| p.into_inner());
            let count = ready.len().min(batch.len());
            for (slot, id) in batch.iter_mut().zip(ready.drain(..count)) {
                *slot = id;
            }
            count
        };
        let mut logs = Vec::new();
        for &id in &batch[..count] {
            let Some(entry) = self.entries.get_mut(&id) else {
                continue;
            };
            entry.signal.queued.store(false, Ordering::Release);
            let TickResult {
                alive,
                logs: outcomes,
            } = match &mut entry.connection {
                Connection::Http1(c) => {
                    c.tick(config, handler, draining, &mut request_id::generate)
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
