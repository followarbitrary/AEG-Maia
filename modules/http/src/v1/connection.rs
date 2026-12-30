//! One bounded HTTP/1.x exchange at a time over a nonblocking core connection.
//!
//! TLS is transparent here: only the core reactor drives encrypted network I/O.

use crate::websocket::tunnel;
use crate::wire::ClientIo;
mod duplex;
mod upgrade;

use super::parser::{ParseError, ParseLimits, RequestParser, max_request_bytes};
use super::response::{Body, MAX_COALESCED_BODY, encode};
use crate::ExchangeContext;
use crate::admission::Lease;
use crate::config::HttpConfig;
use crate::exchange::{Pause, Progress};
use crate::reverse_proxy::{Relay, RelayPoll};
use crate::scheduler::{TickResult, WriteProgress};
use crate::timeout::ResponseWait;
use crate::types::{
    AccessFields, AccessLog, BodyMode, Exchange, ExchangePoll, Handler, HttpContext, Reply, Version,
};
use aeg_maia::net::{Connection as CoreConnection, TlsHandshakeInfo};
use std::io::{self, Read, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Poll, Waker};
use std::time::{Duration, Instant};

const IO_BUDGET: usize = 32 * 1024;
const REQUEST_BUDGET: usize = 4;
const IO_ATTEMPT_BUDGET: usize = 64;
const READ_CHUNK: usize = 8192;
const MAX_ADMISSION_DEFERRALS: u8 = 4;
const ADMISSION_DELAY: Duration = Duration::from_millis(1);

#[cfg(not(any(windows, target_os = "linux")))]
thread_local! {
    static SOCKET_READ: std::cell::RefCell<[u8; READ_CHUNK]> =
        const { std::cell::RefCell::new([0; READ_CHUNK]) };
}

// One block per worker thread. After the first 8 KiB read the remaining
// 24 KiB can be relayed in the same turn without increasing IO_BUDGET.
#[cfg(any(windows, target_os = "linux"))]
pub(crate) const SOCKET_CHUNK: usize = IO_BUDGET - READ_CHUNK;

#[cfg(any(windows, target_os = "linux"))]
thread_local! {
    // Take the scratch block out while delivering a borrowed upload slice.
    // No thread-local borrow spans a user callback, even on reentrant I/O.
    static SOCKET_READ: std::cell::Cell<Option<Box<[u8; SOCKET_CHUNK]>>> =
        const { std::cell::Cell::new(None) };
}

#[cfg(any(windows, target_os = "linux"))]
fn with_socket_read<T>(read: impl FnOnce(&mut [u8; SOCKET_CHUNK]) -> T) -> T {
    SOCKET_READ.with(|slot| {
        let mut buf = slot.take().unwrap_or_else(|| Box::new([0; SOCKET_CHUNK]));
        let result = read(&mut buf);
        slot.set(Some(buf));
        result
    })
}

pub(crate) struct Connection {
    stream: CoreConnection,
    state: State,
    closing: bool,
    last_tls_written: u64,
    was_handshaking: bool,
    tls_snapshot_taken: bool,
}

impl Connection {
    pub(crate) fn new(stream: CoreConnection, now: Instant) -> Self {
        let was_handshaking = stream.is_handshaking();
        Self {
            stream,
            state: State::new(now),
            closing: false,
            last_tls_written: 0,
            was_handshaking,
            tls_snapshot_taken: false,
        }
    }

    pub(crate) fn negotiated(mut self, initial: crate::negotiation::Initial) -> Self {
        self.state.waker = Some(initial.waker);
        self.state.tls = initial.tls;
        self.tls_snapshot_taken = true;
        self.state.request_started = initial.started;
        self.state.prefetched = initial.read_this_turn;
        self.state.input = initial.input;
        self
    }

    pub(crate) fn watch_io(&mut self, waker: Waker) {
        self.state.waker = Some(waker.clone());
        self.stream.watch_io(waker);
    }

    pub(crate) fn yielded(&self) -> bool {
        self.state.yielded
    }

    pub(crate) fn with_exchanges(mut self, exchanges: Arc<ExchangeContext>) -> Self {
        self.state.exchanges = Some(exchanges);
        self
    }

    pub(crate) fn with_limits(mut self, lease: Lease) -> Self {
        self.state.lease = Some(lease);
        self
    }

    pub(crate) fn with_access_fields(mut self, fields: AccessFields) -> Self {
        self.state.access_fields = fields;
        self
    }

    pub(crate) fn deadline(&self, config: &HttpConfig) -> Option<Instant> {
        // The core owns the TLS handshake deadline and wakes us on completion.
        if self.was_handshaking {
            return None;
        }
        self.state.deadline(config)
    }

    #[cfg(test)]
    pub(crate) fn tick(
        &mut self,
        config: &HttpConfig,
        handler: &dyn Handler,
        draining: bool,
        next_id: &mut dyn FnMut(&[u8]) -> Option<String>,
    ) -> TickResult {
        self.tick_at(config, handler, draining, next_id, Instant::now())
    }

    pub(crate) fn tick_at(
        &mut self,
        config: &HttpConfig,
        handler: &dyn Handler,
        draining: bool,
        next_id: &mut dyn FnMut(&[u8]) -> Option<String>,
        now: Instant,
    ) -> TickResult {
        self.state.begin_drain(draining, config, now);
        let handshaking = self.was_handshaking && self.stream.is_handshaking();
        if self.was_handshaking && !handshaking {
            self.state.last_activity = now;
        }
        self.was_handshaking = handshaking;
        if handshaking {
            // Timeout/error completion belongs to the core reactor, not HTTP.
            // Drain may cancel a handshake before any HTTP request was accepted.
            return TickResult {
                alive: !draining,
                logs: Vec::new(),
            };
        }
        if !self.tls_snapshot_taken {
            // Snapshot only after the reactor finishes the handshake. In particular,
            // never copy the retained raw ClientHello on every tick or request.
            self.state.tls = self.stream.tls_info().map(Arc::new);
            self.tls_snapshot_taken = true;
        }
        if self.state.tls.is_some() {
            // Snapshot before dispatch so handshake traffic and earlier responses
            // cannot earn credit for a newly queued response.
            let written = self.stream.tls_write_progress();
            if self.state.write_started.is_some() {
                let delta = written.wrapping_sub(self.last_tls_written);
                if delta != 0 {
                    self.state.transport_sent = self.state.transport_sent.saturating_add(delta);
                    self.state.last_activity = now;
                }
            } else if !self.state.waiting && self.stream.has_tls_plaintext() {
                // A paused exchange may have the same unread TLS plaintext
                // across many timer wakes. It cannot renew a handler deadline.
                self.state.last_activity = now;
            }
            self.last_tls_written = written;
        }
        if self.closing {
            let alive = self.state.deadline(config).is_none_or(|end| now < end)
                && match self.stream.flush() {
                    Ok(()) => false,
                    Err(error) => matches!(
                        error.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                    ),
                };
            return TickResult {
                alive,
                logs: Vec::new(),
            };
        }
        let was_waiting = self.state.waiting;
        let mut result = self
            .state
            .tick(&mut self.stream, config, handler, draining, next_id, now);
        if result.alive {
            let write = !self.state.output.is_empty();
            if let Some(tunnel) = self.state.tunnel.as_ref().filter(|_| !write) {
                let (read, write) = tunnel.interest();
                self.stream.set_interest(read, write);
            } else if self.state.waiting
                && !was_waiting
                && !write
                && self.state.tls.is_none()
                && !self.state.close_after_write
                && self.state.input.is_empty()
                && !self.state.yielded
                && self.state.wake_at.is_none()
                && self.state.keep_proxy_watch()
            {
                // Keep the existing read watch while the upstream handles a
                // complete request. Pipelined data or EOF can wake us once,
                // but cannot rearm or consume input while still waiting.
                self.stream.set_interest_once(true, false);
            } else {
                let receiving = self
                    .state
                    .duplex
                    .as_ref()
                    .is_some_and(|upload| upload.receiving);
                self.stream.set_interest(
                    receiving || (!write && !self.state.waiting),
                    write && !self.state.waiting,
                );
            }
        }
        if self.state.tls.is_some() && !result.alive && self.state.output.is_empty() {
            // Retain the connection until the reactor flushes the close alert.
            self.stream.send_close_notify();
            self.closing = true;
            // Preserve the final response's deadline. An idle close has no
            // response in flight, so bound the alert starting here.
            self.state.write_started.get_or_insert(now);
            self.state.last_activity = now;
            result.alive = self.stream.wants_write();
        }
        result
    }
}

enum Step {
    Receive,
    Wait,
    Replied,
    Close,
}

// A complete request is held only until its final response head is available.
// Synchronous handlers have no outstanding exchange and pay no request allocation.
struct Pending {
    ctx: HttpContext,
    exchange: Work,
}

// Only the validated HTTP/1.1 upgrade path can transfer a live socket.
// Ordinary Exchange implementations can never switch protocols.
enum Work {
    Http(Box<dyn Exchange>),
    WebSocket(Box<Relay>),
}

impl Work {
    fn as_ref(&self) -> &dyn Exchange {
        match self {
            Self::Http(exchange) => exchange.as_ref(),
            Self::WebSocket(relay) => relay.as_ref(),
        }
    }

    fn as_mut(&mut self) -> &mut (dyn Exchange + 'static) {
        match self {
            Self::Http(exchange) => exchange.as_mut(),
            Self::WebSocket(relay) => relay.as_mut(),
        }
    }
}

impl Pending {
    fn retained_bytes(&self) -> usize {
        crate::upload::retained_bytes(
            self.ctx.head_bytes(),
            Some(&self.ctx),
            self.exchange.as_ref().buffered_bytes(),
        )
    }
}

// Keep ownership until the last short write, without assembling a second
// contiguous wire image. Cached bodies retain the entry and its route
// budget through eviction. Other shared bodies charge each connection.
enum Payload {
    Shared(Arc<[u8]>),
    Cached(crate::cache::StoredBody),
    // A proxy prefix or complete WebSocket payload, already in memory.
    Prefetched(Vec<u8>),
}

impl Payload {
    fn bytes(&self) -> &[u8] {
        match self {
            Self::Shared(bytes) => bytes,
            Self::Cached(body) => body.as_ref(),
            Self::Prefetched(bytes) => bytes,
        }
    }

    fn charge(&self) -> usize {
        match self {
            Self::Shared(bytes) => bytes.len(),
            Self::Cached(_) => 0,
            Self::Prefetched(bytes) => bytes.capacity(),
        }
    }
}

// Keeping the driver separate from the capability permits deterministic partial
// I/O tests without exposing raw sockets, descriptors, or a second public API.
struct State {
    /// Absent in socket-independent unit tests.
    lease: Option<Lease>,
    access_fields: AccessFields,
    /// Set once by the owning connection after handshake; plaintext stays None.
    tls: Option<Arc<TlsHandshakeInfo>>,
    input: Vec<u8>,
    input_start: usize,
    prefetched: usize,
    parser: RequestParser,
    exchanges: Option<Arc<ExchangeContext>>,
    waker: Option<Waker>,
    pending: Option<Pending>,
    duplex: Option<duplex::Upload>,
    websocket: Option<Box<upgrade::Socket>>,
    tunnel: Option<Box<tunnel::Tunnel>>,
    // Waiting pauses downstream I/O until the exchange can make progress.
    waiting: bool,
    wake_at: Option<Instant>,
    admission_deferrals: u8,
    paused: Option<Pause>,
    interim: bool,
    response_body: Option<OutgoingBody>,
    output: Vec<u8>,
    payload: Option<Payload>,
    #[cfg(any(target_os = "linux", target_os = "macos", windows))]
    file: Option<Box<crate::static_files::Transfer>>,
    // Plaintext consumed by Write, including any data still queued in rustls.
    written: usize,
    write_started: Option<Instant>,
    write_progress: WriteProgress,
    transport_sent: u64,
    close_after_write: bool,
    eof: bool,
    draining: bool,
    closed: bool,
    requests_handled: usize,
    // Only budget exhaustion needs a continuation. WouldBlock needs readiness.
    yielded: bool,
    last_activity: Instant,
    last_read: Instant,
    request_started: Option<Instant>,
    body_started: Option<Instant>,
    drain_deadline: Option<Instant>,
}

impl State {
    fn new(now: Instant) -> Self {
        Self {
            lease: None,
            access_fields: AccessFields::ALL,
            tls: None,
            input: Vec::new(),
            input_start: 0,
            prefetched: 0,
            parser: RequestParser::default(),
            exchanges: None,
            waker: None,
            pending: None,
            duplex: None,
            websocket: None,
            tunnel: None,
            waiting: false,
            wake_at: None,
            admission_deferrals: 0,
            paused: None,
            interim: false,
            response_body: None,
            output: Vec::new(),
            payload: None,
            #[cfg(any(target_os = "linux", target_os = "macos", windows))]
            file: None,
            written: 0,
            write_started: None,
            write_progress: WriteProgress::default(),
            transport_sent: 0,
            close_after_write: false,
            eof: false,
            draining: false,
            closed: false,
            requests_handled: 0,
            yielded: false,
            last_activity: now,
            last_read: now,
            request_started: None,
            body_started: None,
            drain_deadline: None,
        }
    }

    fn begin_drain(&mut self, draining: bool, config: &HttpConfig, now: Instant) {
        if draining && !self.draining {
            self.draining = true;
            // Limit even a peer that keeps accepting response bytes slowly.
            // A partial request retains its earlier absolute read deadline.
            let timeout_ms = config
                .idle_timeout_ms
                .max(config.header_timeout_ms)
                .max(config.body_timeout_ms);
            self.drain_deadline = now.checked_add(Duration::from_millis(timeout_ms));
        }
    }

    fn read_deadline(&self, config: &HttpConfig) -> Option<Instant> {
        let start = self.request_started?;
        if self.parser.head_pending() {
            // The head is complete. Access blocks all reads, so only the
            // absolute upload deadline can still be charged to the client.
            return self
                .parser
                .pending_upload()
                .then(|| config.body_deadline(start));
        }
        let (absolute, phase, bytes) = match self.body_started {
            Some(body) => (
                Some(config.body_deadline(start)),
                body,
                self.parser.body_bytes(self.input.len() - self.input_start),
            ),
            None => (
                start.checked_add(Duration::from_millis(config.header_timeout_ms)),
                start,
                self.input.len() - self.input_start,
            ),
        };
        // Keep the original absolute upload deadline. Time during which the
        // handler stops client reads cannot count against the minimum rate.
        if self.paused.is_some() {
            return absolute;
        }
        let rate = config.read_rate_deadline(phase, bytes as u64);
        absolute.into_iter().chain(rate).min()
    }

    fn keep_proxy_watch(&self) -> bool {
        let (Some(pending), Some(ctx)) = (&self.pending, &self.exchanges) else {
            return false;
        };
        let exchange = pending.exchange.as_ref();
        // Retaining downstream watches can bunch up idle socket returns
        // and increase evictions. FastCGI closes each socket instead, so
        // avoid toggling epoll even when its permits exceed the idle limit.
        exchange.uses_proxy_timeouts()
            && (ctx.upstreams.keep_downstream_watch()
                || (cfg!(target_os = "linux") && exchange.independent_of_http_pool()))
    }

    fn keep_alive_between_requests(&self) -> bool {
        !self.closed
            && self.output.is_empty()
            && self.pending.is_none()
            && self.requests_handled > 0
            && self.input.is_empty()
    }

    fn io_deadline(&self, config: &HttpConfig) -> Option<Instant> {
        if let Some(start) = self.write_started {
            let end = self.write_progress.deadline(
                config,
                start,
                self.transport_sent,
                Some(self.last_activity),
            );
            return match (&self.websocket, end) {
                (Some(socket), Some(end)) => Some(socket.deadline(config, end)),
                _ => end,
            };
        }
        if let Some(tunnel) = &self.tunnel {
            return Some(tunnel.deadline(config));
        }
        if let Some(socket) = &self.websocket {
            let idle = self.last_activity + Duration::from_millis(config.idle_timeout_ms);
            return Some(socket.deadline(config, idle));
        }
        if let Some(pending) = &self.pending {
            return ResponseWait::head_deadline(
                pending.exchange.as_ref(),
                config,
                self.last_activity,
            );
        }
        let idle = if self.keep_alive_between_requests() {
            config.effective_keep_alive_timeout_ms()
        } else {
            config.idle_timeout_ms
        };
        self.last_activity.checked_add(Duration::from_millis(idle))
    }

    fn active_request_deadline(&self, config: &HttpConfig) -> Option<Instant> {
        if self.closed {
            return None;
        }
        if let Some(upload) = &self.duplex {
            if let Some((writer, since)) = &upload.complete {
                let wait = ResponseWait::for_exchange(writer.as_ref());
                return since.checked_add(wait.duration(config));
            }
        } else if !self.output.is_empty() && !self.interim {
            return None;
        }
        self.read_deadline(config)
    }

    fn deadline(&self, config: &HttpConfig) -> Option<Instant> {
        self.io_deadline(config)
            .into_iter()
            .chain(self.drain_deadline)
            .chain(self.wake_at)
            .chain(self.active_request_deadline(config))
            .min()
    }

    fn request_storage(&self) -> usize {
        self.parser
            .retained_bytes()
            .saturating_add(self.pending.as_ref().map_or(0, Pending::retained_bytes))
            .saturating_add(
                self.duplex
                    .as_ref()
                    .and_then(|u| u.complete.as_ref())
                    .map_or(0, |(writer, _)| writer.buffered_bytes()),
            )
            .saturating_add(
                self.tunnel
                    .as_deref()
                    .map_or(0, tunnel::Tunnel::buffered_bytes),
            )
            .saturating_add(
                self.websocket
                    .as_deref()
                    .map_or(0, upgrade::Socket::buffered_bytes),
            )
    }

    fn retained_bytes(&self) -> usize {
        self.request_storage()
            .saturating_add(self.input.capacity())
            .saturating_add(self.output.capacity())
            .saturating_add(self.payload.as_ref().map_or(0, Payload::charge))
            .saturating_add(
                self.response_body
                    .as_ref()
                    .and_then(|body| body.source.as_ref())
                    .map_or(0, AsyncSource::retained_bytes),
            )
    }

    fn append(&mut self, bytes: &[u8], limit: usize, growth_cap: usize) -> bool {
        let required = self.input.len() + bytes.len();
        if required > limit {
            return false;
        }
        if required > self.input.capacity() {
            // Double on demand, without reserving an entire advertised body or
            // letting geometric growth exceed the HTTP or message budget.
            let target = self
                .input
                .capacity()
                .saturating_mul(2)
                .min(growth_cap)
                .max(required)
                .min(limit);
            if self
                .input
                .try_reserve_exact(target - self.input.len())
                .is_err()
            {
                return false;
            }
        }
        self.input.extend_from_slice(bytes);
        true
    }

    fn drop_body(&mut self) {
        self.cancel_upload();
        self.response_body = None;
        self.payload = None;
        #[cfg(any(target_os = "linux", target_os = "macos", windows))]
        {
            self.file = None;
        }
    }

    fn tick<S: ClientIo>(
        &mut self,
        stream: &mut S,
        config: &HttpConfig,
        handler: &dyn Handler,
        draining: bool,
        next_id: &mut dyn FnMut(&[u8]) -> Option<String>,
        now: Instant,
    ) -> TickResult {
        let mut logs = Vec::new();
        self.yielded = false;
        self.begin_drain(draining, config, now);
        let mut alive =
            !self.closed && self.drive(stream, config, handler, next_id, now, &mut logs);
        let retained = self.retained_bytes();
        if let Some(lease) = &mut self.lease {
            // A blocked error response might not fit. Never park an uncharged buffer.
            alive &= lease.retain(retained);
        }
        if !alive {
            // A TLS close alert can outlive the HTTP exchange. This includes
            // failure to charge a handler's buffers after the last callback.
            self.drop_body();
            self.pending = None;
            self.tunnel = None;
            self.websocket = None;
            self.wake_at = None;
            self.input = Vec::new();
            self.input_start = 0;
            self.parser.reset();
            if self.output.is_empty() {
                self.output = Vec::new();
                if let Some(lease) = &mut self.lease {
                    lease.retain(0);
                }
            }
        }
        self.closed |= !alive;
        TickResult { alive, logs }
    }

    fn drive<S: ClientIo>(
        &mut self,
        stream: &mut S,
        config: &HttpConfig,
        handler: &dyn Handler,
        next_id: &mut dyn FnMut(&[u8]) -> Option<String>,
        now: Instant,
        logs: &mut Vec<AccessLog>,
    ) -> bool {
        // A second readiness notification must not spend the next retry
        // in the same turn. An earlier upload, idle or drain timeout wins.
        if self.admission_deferrals != 0 && self.deadline(config).is_some_and(|at| now < at) {
            return true;
        }
        let was_waiting = std::mem::take(&mut self.waiting);
        self.wake_at = None;
        // Never queue a second response on a timed-out or partially sent one.
        if !self.output.is_empty() {
            if let Some(end) = self.deadline(config).filter(|end| now >= *end) {
                if was_waiting
                    && self.drain_deadline != Some(end)
                    && self.active_request_deadline(config) != Some(end)
                    && self.write_started.is_some_and(|start| {
                        self.write_progress.source_timed_out(config, start, now)
                    })
                {
                    if let Some(flag) = self
                        .response_body
                        .as_ref()
                        .and_then(|body| body.source.as_ref())
                        .and_then(|source| source.timeout.as_ref())
                    {
                        flag.store(true, Ordering::Release);
                    }
                }
                return false;
            }
        } else if self.parser.head_pending() {
            // An expired request wins over a simultaneous access wake.
            let expired = self.read_deadline(config).is_some_and(|end| now >= end)
                || self.drain_deadline.is_some_and(|end| now >= end);
            if expired || self.io_deadline(config).is_some_and(|end| now >= end) {
                let status = if expired { 408 } else { 504 };
                if !self.queue_error(status, config, next_id, logs) {
                    return false;
                }
                self.last_activity = now;
            }
        } else if self.websocket.is_none()
            && self.tunnel.is_none()
            && !was_waiting
            && self.io_deadline(config).is_some_and(|end| now >= end)
        {
            if self.request_started.is_none() || !self.queue_error(408, config, next_id, logs) {
                return false;
            }
            // Give a pending 408 a fresh, bounded write window even when idle
            // timeout and the absolute deadline expired together.
            self.last_activity = now;
        }
        let limits = ParseLimits {
            max_header_bytes: config.max_header_bytes,
            max_body_bytes: config.max_body_bytes,
        };
        let input_limit = max_request_bytes(limits).saturating_add(READ_CHUNK);
        let buffer_limit = self
            .lease
            .as_ref()
            .map_or(config.max_buffer_bytes, Lease::buffer_limit);
        let growth_cap = config
            .max_header_bytes
            .saturating_add(config.max_body_bytes)
            .saturating_add(READ_CHUNK);
        let prefetched = std::mem::take(&mut self.prefetched);
        let mut io_left = IO_BUDGET - prefetched;
        let mut attempts_left = IO_ATTEMPT_BUDGET - usize::from(prefetched != 0);
        let mut handled = 0;
        let mut complete_reply = false;
        // A blocked response write must not stop an independent upload.
        // Reserve at least half this turn for response progress.
        let mut polled_upload = false;
        loop {
            if !polled_upload && self.duplex.is_some() {
                polled_upload = true;
                if !self.drive_upload(
                    stream,
                    limits,
                    buffer_limit,
                    now,
                    &mut io_left,
                    &mut attempts_left,
                ) {
                    return false;
                }
            }
            if !self.output.is_empty() {
                self.write_started.get_or_insert(now);
                // Headers already in flight cannot be rewritten, but the socket
                // still closes after that response when draining begins.
                self.close_after_write |= self.draining
                    && !self.interim
                    && self.websocket.is_none()
                    && self.tunnel.is_none();
                let tail = self.payload.as_ref().map_or(&[][..], Payload::bytes);
                let wire_len = self.output.len() + tail.len();
                if self.written == wire_len {
                    #[cfg(any(target_os = "linux", target_os = "macos", windows))]
                    if let Some(file) = &mut self.file {
                        // A full Windows file block ends exactly on a byte
                        // budget boundary. Start the next read before parking
                        // instead of waking for an extra writable turn.
                        #[cfg(windows)]
                        if io_left == 0 && attempts_left > 0 {
                            match file.poll_ready() {
                                Ok(true) => self.yielded = true,
                                Ok(false) => {
                                    self.write_progress.wait_for_source(now);
                                    self.waiting = true;
                                }
                                Err(_) => return false,
                            }
                            return true;
                        }
                        if io_left == 0 || attempts_left == 0 {
                            self.yielded = true;
                            return true;
                        }
                        attempts_left -= 1;
                        #[cfg(windows)]
                        let result = file.poll(stream, io_left);
                        #[cfg(target_os = "linux")]
                        let inline = file.inline();
                        #[cfg(target_os = "linux")]
                        let result = if inline {
                            file.send_small(io_left, |file, at, len| {
                                stream.send_file_at(file, at, len)
                            })
                            .map(Some)
                        } else {
                            file.poll(|| stream.file_sender())
                        };
                        #[cfg(target_os = "macos")]
                        let result = file.poll(|| stream.file_sender());
                        if matches!(result, Ok(None)) {
                            self.write_progress.wait_for_source(now);
                            self.waiting = true;
                            return true;
                        }
                        if self.write_progress.resume(now) {
                            self.last_activity = now;
                        }
                        match result {
                            Ok(Some(n)) => {
                                self.transport_sent = self.transport_sent.saturating_add(n as u64);
                                self.last_activity = now;
                                // Every inline short write consumes this turn's budget.
                                // Off-thread batches may exceed it on completion.
                                #[cfg(windows)]
                                {
                                    io_left -= n;
                                }
                                #[cfg(target_os = "linux")]
                                if inline || file.remaining() == 0 {
                                    io_left = io_left.saturating_sub(n);
                                    complete_reply |= inline && file.remaining() == 0;
                                }
                                if file.remaining() == 0 {
                                    #[cfg(target_os = "macos")]
                                    {
                                        io_left = io_left.saturating_sub(n);
                                    }
                                    self.drop_body();
                                }
                            }
                            Ok(None) => unreachable!(),
                            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                            Err(e) if e.kind() == io::ErrorKind::WouldBlock => return true,
                            #[cfg(any(target_os = "linux", target_os = "macos"))]
                            Err(e) if e.kind() == io::ErrorKind::Unsupported => {
                                if !self.fallback_file(buffer_limit) {
                                    return false;
                                }
                            }
                            Err(_) => return false,
                        }
                        continue;
                    }

                    if let Some(body) = &mut self.response_body {
                        #[cfg(any(target_os = "linux", target_os = "macos", windows))]
                        if let Some(Payload::Prefetched(bytes)) = self.payload.take() {
                            // The prefetched prefix is fully written. Reuse its
                            // allocation for all remaining upstream reads.
                            self.output = bytes;
                            body.first = false;
                            self.written = self.output.len();
                        }
                        if io_left == 0 || attempts_left == 0 {
                            self.yielded = true;
                            return true;
                        }
                        attempts_left -= 1;
                        match body.read_next(&mut self.output, &mut self.written) {
                            Ok(block) => {
                                if self.write_progress.resume(now) {
                                    self.last_activity = now;
                                }
                                if !matches!(block, Block::More) {
                                    self.response_body = None;
                                    self.cancel_upload();
                                    if self.retained_bytes() > buffer_limit {
                                        return false;
                                    }
                                } else if body.source.as_ref().is_some_and(|s| s.trailers.is_some())
                                    && !self.reserve_reader_growth(buffer_limit)
                                {
                                    // A transforming reader can publish the
                                    // trailers before its last output drains.
                                    return false;
                                }
                            }
                            Err(e) if e.kind() == io::ErrorKind::Interrupted => {
                                if !self.reserve_reader_growth(buffer_limit) {
                                    return false;
                                }
                            }
                            Err(e)
                                if body.source.is_some()
                                    && e.kind() == io::ErrorKind::WouldBlock =>
                            {
                                // A partial trailer section may have grown
                                // while waiting for the next origin read.
                                if !self.reserve_reader_growth(buffer_limit) {
                                    return false;
                                }
                                // Only attribute a timeout to the source after
                                // all queued client ciphertext has drained.
                                if self.tls.is_some() {
                                    if attempts_left == 0 {
                                        self.yielded = true;
                                        return true;
                                    }
                                    attempts_left -= 1;
                                    match stream.flush() {
                                        Ok(()) => {}
                                        Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                                            return true;
                                        }
                                        Err(e) if e.kind() == io::ErrorKind::Interrupted => {
                                            continue;
                                        }
                                        Err(_) => return false,
                                    }
                                }
                                self.write_progress.wait_for_source(now);
                                self.waiting = true;
                                return true;
                            }
                            // A final status is already on the wire. Never write
                            // an error response or process another request here.
                            Err(_) => return false,
                        }
                        continue;
                    }
                    // A TLS write only queues plaintext. Do not dispatch the next
                    // pipeline request or drop the final response until all its
                    // ciphertext has reached the underlying nonblocking stream.
                    if attempts_left == 0 {
                        self.yielded = true;
                        return true;
                    }
                    attempts_left -= 1;
                    match stream.flush() {
                        Ok(()) => {}
                        Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                        Err(error) if error.kind() == io::ErrorKind::WouldBlock => return true,
                        Err(_) => return false,
                    }
                    crate::wire::release(&crate::wire::RESPONSE, std::mem::take(&mut self.output));
                    self.payload = None;
                    self.written = 0;
                    if self.interim {
                        // Keep the parser, absolute read deadline and proxy slot
                        // for the same exchange after flushing 100 Continue.
                        self.interim = false;
                    } else if self.websocket.is_none() && self.tunnel.is_none() {
                        // Upgraded connections hold the forwarded IP until disconnect.
                        if let Some(lease) = &mut self.lease {
                            lease.finish_request();
                        }
                    }
                    if self.close_after_write {
                        return false;
                    }
                    self.write_started = None;
                    self.write_progress = WriteProgress::default();
                    self.transport_sent = 0;
                    // Only a confirmed drained TCP edge permits parking
                    // without a final EAGAIN. FIN and TLS still need drive().
                    if std::mem::take(&mut complete_reply)
                        && self.waker.is_some()
                        && self.tls.is_none()
                        && self.input.is_empty()
                        && !self.draining
                        && !self.eof
                        && handled < REQUEST_BUDGET
                        && io_left > 0
                        && attempts_left > 0
                        && stream.can_park_read()
                    {
                        return true;
                    }
                    continue;
                }
                // Hand off the bytes before returning a completed upstream to
                // its pool. A stalled client must never hold that socket.
                let completed = self.response_body.take_if(|b| b.remaining == Some(0));
                if io_left == 0 || attempts_left == 0 {
                    self.yielded = true;
                    return true;
                }
                let end = self.written + io_left.min(wire_len - self.written);
                attempts_left -= 1;
                let header = self.output.len();
                let write = if end <= header {
                    let head = &self.output[self.written..end];
                    #[cfg(target_os = "linux")]
                    let more = io_left > head.len()
                        && attempts_left > 0
                        && self.file.as_ref().is_some_and(|file| file.inline());
                    #[cfg(target_os = "linux")]
                    let result = if more {
                        stream.write_before_file(head)
                    } else {
                        stream.write(head)
                    };
                    #[cfg(not(target_os = "linux"))]
                    let result = stream.write(head);
                    result
                } else if self.written >= header {
                    stream.write(&tail[self.written - header..end - header])
                } else {
                    stream.write_vectored(&[
                        io::IoSlice::new(&self.output[self.written..]),
                        io::IoSlice::new(&tail[..end - header]),
                    ])
                };
                match write {
                    Ok(0) => return false,
                    Ok(count) => {
                        self.written += count;
                        complete_reply |= completed.is_some() && self.written == wire_len;
                        io_left -= count;
                        if self.tls.is_none() {
                            self.transport_sent = self.transport_sent.saturating_add(count as u64);
                            self.last_activity = now;
                        }
                    }
                    Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => return true,
                    Err(_) => return false,
                }
                continue;
            }

            if let Some(tunnel) = &mut self.tunnel {
                if self.drain_deadline.is_some_and(|end| now >= end) {
                    return false;
                }
                let mut budget = tunnel::Budget::new(io_left, attempts_left, buffer_limit);
                let alive = tunnel.drive(stream, config, now, self.draining, &mut budget);
                self.yielded = budget.exhausted();
                return alive;
            }
            if let Some(socket) = &mut self.websocket {
                if io_left == 0 || attempts_left == 0 {
                    socket.on_yield();
                    self.yielded = true;
                    return true;
                }
                attempts_left -= 1;
                match self.advance_websocket(stream, config, now, &mut io_left, buffer_limit) {
                    upgrade::Next::Continue => continue,
                    upgrade::Next::Wait => return true,
                    upgrade::Next::Closed => return false,
                }
            }
            if handled == REQUEST_BUDGET {
                self.yielded = true;
                return true;
            }
            let mut send_continue = false;
            let mut entropy_failed = false;
            let parsed = if self.pending.is_some() {
                Ok(None)
            } else {
                self.parser.parse_at(
                    &mut self.input,
                    &mut self.input_start,
                    limits,
                    |head, raw| {
                        let length = head.body_length();
                        let has_body = length != Some(0);
                        let ctx = head.context_mut();
                        let rejected = |status| ParseError {
                            status,
                            message: "Request head rejected",
                        };
                        if let Some(raw) = raw {
                            let Some(id) = next_id(crate::request_id::parsed_head(raw)) else {
                                entropy_failed = true;
                                return Err(ParseError {
                                    status: 500,
                                    message: "Request ID unavailable",
                                });
                            };
                            ctx.request_id = id;
                            // The parser may advance to a pipelined suffix before
                            // this request's asynchronous response is committed.
                            self.access_fields.start(
                                ctx,
                                config,
                                self.request_started.unwrap_or(now),
                            );
                        }
                        if raw.is_some() || self.admission_deferrals != 0 {
                            let can_defer = self.admission_deferrals < MAX_ADMISSION_DEFERRALS;
                            let admission =
                                self.lease.as_mut().map_or(Poll::Ready(Ok(())), |lease| {
                                    lease.poll_admit_head(config, &ctx.headers, can_defer)
                                });
                            let Poll::Ready(result) = admission else {
                                self.admission_deferrals += 1;
                                return Ok(Poll::Pending);
                            };
                            self.admission_deferrals = 0;
                            ctx.finish_admission(
                                result,
                                self.lease.as_ref(),
                                self.tls.clone(),
                                handler,
                                has_body,
                                self.exchanges.as_deref(),
                            )
                            .map_err(rejected)?;
                            if raw.is_none() {
                                self.body_started = has_body.then_some(now);
                            }
                        }
                        // The deadline applies even if the final header fragment
                        // contains the entire body.
                        if has_body
                            && self
                                .request_started
                                .is_some_and(|start| self.last_read >= config.body_deadline(start))
                        {
                            return Err(ParseError {
                                status: 408,
                                message: "Request timeout",
                            });
                        }
                        if ctx.phase_pending() {
                            let (worker, waker) = self
                                .exchanges
                                .as_deref()
                                .zip(self.waker.as_ref())
                                .ok_or_else(|| rejected(500))?;
                            let Poll::Ready(result) = ctx.poll_phase(worker, waker, now, handler)
                            else {
                                return Ok(Poll::Pending);
                            };
                            result.map_err(rejected)?;
                            if ctx.head_bytes() > buffer_limit {
                                return Err(rejected(503));
                            }
                            if raw.is_none() {
                                self.last_activity = now;
                                self.body_started = has_body.then_some(now);
                            }
                        }
                        if !has_body {
                            return Ok(Poll::Ready(BodyMode::Buffer));
                        }
                        send_continue =
                            ctx.version == Version::Http11 && ctx.header("expect").is_some();
                        ctx.begin_body(handler, length)
                            .map(Poll::Ready)
                            .map_err(|status| ParseError {
                                status,
                                message: "Upload rejected",
                            })
                    },
                )
            };
            if entropy_failed {
                return false;
            }
            match parsed {
                Ok(Some(parsed)) => {
                    // Guard the framing boundary even if a future parser has a
                    // regression; malformed clients must not trigger drain panics.
                    if parsed.consumed == 0 || parsed.consumed > self.input.len() - self.input_start
                    {
                        if !self.queue_error(500, config, next_id, logs) {
                            return false;
                        }
                        continue;
                    }
                    self.input_start += parsed.consumed;
                    if self.input_start == self.input.len() {
                        self.input.clear();
                        self.input_start = 0;
                    }
                    // Release oversized upload buffers before charging the reply.
                    // Leave a pipelined suffix in place. Shrinking after each
                    // short upload would repeatedly move the queued requests.
                    let reuse = if cfg!(any(windows, target_os = "linux"))
                        && self.input.is_empty()
                        && self.parser.exchange().is_some()
                    {
                        1024
                    } else {
                        READ_CHUNK
                    };
                    if self.input.capacity() > reuse.min(buffer_limit / 2)
                        && self.input.len() - self.input_start <= READ_CHUNK
                    {
                        self.input.drain(..self.input_start);
                        self.input_start = 0;
                        self.input.shrink_to_fit();
                    }
                    self.request_started = (!self.input.is_empty()).then_some(self.last_read);
                    self.body_started = None;
                    // Buffered pipeline is new parser input even without socket
                    // activity; budget yields must not strand it on the next tick.
                    let mode = self.parser.take_body_mode();
                    self.parser.reset();
                    let mut ctx = parsed.ctx;
                    if parsed.websocket {
                        self.last_activity = now;
                        if !ctx.has_phase_reply() {
                            self.upgrade(ctx, handler, config, logs, buffer_limit);
                            continue;
                        }
                        // A phase answered the handshake. Discard any early
                        // frames and close after the ordinary HTTP response.
                        self.input = Vec::new();
                        self.input_start = 0;
                        self.request_started = None;
                    }
                    let mut cached = None;
                    let reply = ctx.finish_http1(handler, mode, &mut cached);
                    self.close_after_write = parsed.websocket
                        || !config.keep_alive
                        || !parsed.keep_alive
                        || self.draining
                        || self.eof;
                    // After dispatch only the access log can still need the URI
                    // and headers. Phase Log owns its request ID independently.
                    if !config.access_log {
                        super::parser::recycle_head(&mut ctx.request);
                    }
                    if let Reply::Pending(exchange) = reply {
                        self.access_fields.retain_for_response(&mut ctx, config);
                        self.request_started = None;
                        // The completed request gets one head deadline, including
                        // any remaining setup. Partial upstream heads never renew it.
                        self.last_activity = now;
                        let pending = Pending {
                            ctx,
                            exchange: Work::Http(exchange),
                        };
                        #[cfg(any(target_os = "linux", target_os = "macos"))]
                        let pending = {
                            let mut pending = pending;
                            #[cfg(target_os = "linux")]
                            if S::SMALL_SENDFILE
                                && self.tls.is_none()
                                && pending.ctx.method == "GET"
                            {
                                pending.exchange.as_mut().allow_small_sendfile();
                            }
                            if self.lease.as_ref().is_some_and(Lease::has_static_credit) {
                                pending.exchange.as_mut().http1_static_credit();
                            }
                            pending
                        };
                        self.pending = Some(pending);
                        continue;
                    }
                    complete_reply = cached.is_some() || matches!(reply, Reply::Buffered(_));
                    self.payload = cached.map(Payload::Cached);
                    self.finish_response(ctx, Ok(reply), None, config, logs, buffer_limit);
                    handled += 1;
                }
                Err(error) => {
                    // Log the failure without fabricating validated request facts.
                    if !self.queue_error(error.status, config, next_id, logs) {
                        return false;
                    }
                }
                Ok(None) => {
                    if self.parser.head_length().is_some() {
                        self.body_started.get_or_insert(self.last_read);
                    }
                    // Parse previously buffered pipeline bytes before testing
                    // read deadlines. No new I/O is attempted past the deadline.
                    if self.read_deadline(config).is_some_and(|end| now >= end)
                        || self.drain_deadline.is_some_and(|end| now >= end)
                    {
                        if !self.queue_error(408, config, next_id, logs) {
                            return false;
                        }
                        self.last_activity = now;
                        continue;
                    }
                    let mut retained = self.retained_bytes();
                    if retained > buffer_limit {
                        // Release consumed wire bytes and spare decoded body
                        // capacity before rejecting an incomplete request.
                        self.input.shrink_to_fit();
                        if let Some(excess) = self.retained_bytes().checked_sub(buffer_limit) {
                            self.parser.trim_body_capacity(excess);
                        }
                        retained = self.retained_bytes();
                    }
                    if retained > buffer_limit && self.pending.is_none() {
                        if !self.queue_error(503, config, next_id, logs) {
                            return false;
                        }
                        continue;
                    }
                    if self.parser.head_pending() {
                        if self.admission_deferrals != 0 {
                            // The parser still owns the decoded head, wire bytes
                            // and any pipeline. Never park them without credit.
                            let lease = self.lease.as_mut().expect("deferred IP reservation");
                            if !lease.covers(retained) {
                                retained -= self.input.capacity();
                                self.input.shrink_to_fit();
                                retained += self.input.capacity();
                                if !lease.retain(retained) {
                                    if !self.queue_error(503, config, next_id, logs) {
                                        return false;
                                    }
                                    continue;
                                }
                            }
                            // The bounded reservation can itself take longer
                            // than the delay. Start it when we actually park.
                            self.wake_at = Some(Instant::now().max(now) + ADMISSION_DELAY);
                        }
                        self.waiting = true;
                        return true;
                    }
                    if send_continue {
                        const CONTINUE: &[u8] = b"HTTP/1.1 100 Continue\r\n\r\n";
                        if buffer_limit - retained < CONTINUE.len() {
                            if !self.queue_error(503, config, next_id, logs) {
                                return false;
                            }
                        } else {
                            self.output = CONTINUE.to_vec();
                            self.interim = true;
                        }
                        continue;
                    }
                    // Poll only after the parser has consumed the current batch.
                    // No additional client read is allowed until Receive.
                    if self.pending.is_some() || self.parser.exchange().is_some() {
                        let expired =
                            was_waiting && self.io_deadline(config).is_some_and(|end| now >= end);
                        match self.advance_exchange(
                            config,
                            now,
                            expired,
                            retained > buffer_limit,
                            buffer_limit,
                            logs,
                        ) {
                            Step::Receive => {}
                            Step::Wait => return true,
                            Step::Close => return false,
                            Step::Replied => {
                                polled_upload = false;
                                handled += 1;
                                continue;
                            }
                        }
                    }
                    if self.eof {
                        if self.input.is_empty() {
                            return false;
                        }
                        if !self.queue_error(400, config, next_id, logs) {
                            return false;
                        }
                        continue;
                    }
                    if io_left == 0 || attempts_left == 0 {
                        self.yielded = true;
                        return true;
                    }
                    let remaining = input_limit.saturating_sub(self.input.len());
                    if remaining == 0 {
                        if !self.queue_error(413, config, next_id, logs) {
                            return false;
                        }
                        continue;
                    }
                    let available = buffer_limit.saturating_sub(self.request_storage());
                    // Fit a streamed fragment within the remaining budget. A
                    // one-byte probe still distinguishes idle/EOF from overflow.
                    let batch = READ_CHUNK;
                    #[cfg(any(windows, target_os = "linux"))]
                    let batch = if self.tls.is_none() && io_left > READ_CHUNK {
                        // The relay keeps its allocation after a successful write.
                        // Leave space for a normal read before growing it, or the
                        // next turn can be reduced to one-byte probes.
                        let max_batch = if cfg!(windows) {
                            available
                                .saturating_sub(self.input.capacity())
                                .saturating_sub(READ_CHUNK)
                                .clamp(READ_CHUNK, SOCKET_CHUNK)
                        } else {
                            SOCKET_CHUNK
                        };
                        self.parser
                            .large_upload_remaining()
                            .clamp(READ_CHUNK, max_batch)
                    } else {
                        batch
                    };
                    let count = remaining.min(io_left).min(batch).min(
                        available
                            .saturating_sub(self.input.len())
                            .max(self.parser.discard_remaining())
                            .max(1),
                    );
                    attempts_left -= 1;
                    #[cfg(not(any(windows, target_os = "linux")))]
                    let read = SOCKET_READ.with_borrow_mut(|buf| -> io::Result<_> {
                        let n = stream.read(&mut buf[..count])?;
                        let skip = self.parser.discard_prefix(n);
                        let appended = n == skip
                            || self.append(
                                &buf[skip..n],
                                available.min(input_limit),
                                self.parser.expected_length().unwrap_or(growth_cap),
                            );
                        Ok((n, appended))
                    });
                    #[cfg(any(windows, target_os = "linux"))]
                    let read = with_socket_read(|buf| {
                        stream.read(&mut buf[..count]).map(|n| {
                            let result = self.parser.deliver_prefix(&buf[..n]).and_then(|skip| {
                                if n == skip
                                    || self.append(
                                        &buf[skip..n],
                                        available.min(input_limit),
                                        self.parser.expected_length().unwrap_or(growth_cap),
                                    )
                                {
                                    Ok(())
                                } else {
                                    Err(503)
                                }
                            });
                            (n, result)
                        })
                    });
                    match read {
                        Ok((0, _)) => self.eof = true,
                        Ok((count, appended)) => {
                            io_left -= count;
                            self.last_activity = now;
                            self.last_read = now;
                            self.request_started.get_or_insert(now);
                            #[cfg(not(any(windows, target_os = "linux")))]
                            if !appended && !self.queue_error(503, config, next_id, logs) {
                                return false;
                            }
                            #[cfg(any(windows, target_os = "linux"))]
                            if let Err(status) = appended {
                                if !self.queue_error(status, config, next_id, logs) {
                                    return false;
                                }
                            }
                        }
                        Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                        Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                            if !self.draining
                                || !self.input.is_empty()
                                || self.request_started.is_some()
                            {
                                return true;
                            }
                            // A keep-alive reply may still be in the peer's receive
                            // queue when Quit arrives. Give its immediate follow-up
                            // one bounded chance to arrive and advertise close on
                            // that reply. Never renew the window on a spurious wake.
                            #[cfg(windows)]
                            if self.requests_handled != 0 {
                                let until = self.last_activity + Duration::from_millis(50);
                                if now < until {
                                    self.wake_at = Some(until);
                                    return true;
                                }
                            }
                            return false;
                        }
                        Err(_) => return false,
                    }
                }
            }
        }
    }

    fn reserve_reader_growth(&mut self, buffer_limit: usize) -> bool {
        let Some(source) = self.response_body.as_mut().and_then(|b| b.source.as_mut()) else {
            return true;
        };
        let requested = match &source.hint {
            Some(crate::Http1BodyHint::Grow(request)) => request.load(Ordering::Relaxed),
            _ => 0,
        };
        if requested <= source.buffered_bytes
            && source
                .trailers
                .as_ref()
                .is_none_or(|slot| slot.buffered_bytes() == 0)
        {
            return true;
        }
        source.buffered_bytes = source.buffered_bytes.max(requested);
        // Trade spare wire capacity for metadata. A pending read keeps a
        // nonempty sent block as a marker. A successful read must retain
        // the full block until the client accepts it.
        let excess = self.retained_bytes().saturating_sub(buffer_limit);
        if excess > 0 {
            let target = self.output.capacity().saturating_sub(excess);
            if target <= CHUNK_OVERHEAD {
                return false;
            }
            if self.written == self.output.len() {
                self.output.truncate(1);
                self.written = self.output.len();
            }
            self.output.shrink_to(target);
        }
        let retained = self.retained_bytes();
        retained <= buffer_limit
            && self
                .lease
                .as_mut()
                .is_none_or(|lease| lease.retain(retained))
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn fallback_file(&mut self, buffer_limit: usize) -> bool {
        // A small native send may be rejected after writing the head.
        // Fit both the source block and output inside existing credit.
        #[cfg(target_os = "linux")]
        let buffer_limit = if self.file.as_ref().is_some_and(|f| f.small_file())
            && self.lease.as_ref().is_some_and(Lease::has_static_credit)
        {
            buffer_limit.min(crate::admission::STATIC_HTTP1_CHARGE)
        } else {
            buffer_limit
        };
        let available = buffer_limit.saturating_sub(self.input.capacity());
        let size = (available / 2)
            .min(
                self.file
                    .as_ref()
                    .expect("active transfer")
                    .remaining()
                    .min(READ_CHUNK as u64) as usize,
            )
            .min(available.saturating_sub(self.output.capacity()));
        if size == 0 {
            return false;
        }
        self.output
            .reserve_exact(size.saturating_sub(self.output.len()));
        let file = self.file.take().expect("active transfer");
        let body = self.response_body.as_mut().expect("file body");
        body.remaining = Some(file.remaining());
        body.reader = file.fallback(size);
        body.source.as_mut().expect("file source").buffered_bytes = size;
        let retained = self.retained_bytes();
        retained <= buffer_limit
            && self
                .lease
                .as_mut()
                .is_none_or(|lease| lease.retain(retained))
    }

    fn poll_exchange(
        &mut self,
        hint: &mut Option<crate::Http1BodyHint>,
    ) -> Result<ExchangePoll, u16> {
        let worker = self.exchanges.as_deref().ok_or(500u16)?;
        let waker = self.waker.as_ref().ok_or(500u16)?;
        match &mut self.pending {
            #[cfg(any(target_os = "linux", target_os = "macos", windows))]
            Some(pending) if self.tls.is_none() && pending.ctx.method != "HEAD" => {
                let mut body = None;
                let poll = pending.exchange.as_mut().poll_plain_http1(
                    worker,
                    waker,
                    hint,
                    &mut self.file,
                    &mut body,
                )?;
                if let Some(bytes) = body {
                    self.payload = Some(Payload::Prefetched(bytes));
                }
                Ok(poll)
            }
            #[cfg(windows)]
            Some(pending) if pending.ctx.method != "HEAD" => {
                let mut body = None;
                let poll = pending
                    .exchange
                    .as_mut()
                    .poll_tls_http1(worker, waker, hint, &mut body)?;
                self.payload = body.map(Payload::Prefetched);
                Ok(poll)
            }
            Some(pending) => pending
                .exchange
                .as_mut()
                .poll_http1(worker, waker, true, hint),
            None => self
                .parser
                .exchange()
                .ok_or(500u16)?
                .poll_http1(worker, waker, false, hint),
        }
    }

    fn advance_exchange(
        &mut self,
        config: &HttpConfig,
        now: Instant,
        expired: bool,
        over_budget: bool,
        buffer_limit: usize,
        logs: &mut Vec<AccessLog>,
    ) -> Step {
        let mut hint = None;
        let mut progress = if expired {
            // The read deadline was checked first, so only an idle
            // exchange can have expired here.
            let exchange = match &mut self.pending {
                Some(pending) => Some(pending.exchange.as_mut()),
                None => self.parser.exchange(),
            };
            Err(crate::timeout::exchange_timeout(exchange, self.paused))
        } else if over_budget {
            Err(503)
        } else if let Some(Pending {
            ctx,
            exchange: Work::WebSocket(relay),
        }) = self.pending.as_mut()
        {
            let result = match (&self.exchanges, &self.waker) {
                _ if self.draining => Err(503),
                (Some(worker), Some(waker)) => {
                    relay.poll_websocket(worker, waker, ctx, Some(&mut hint))
                }
                _ => Err(500),
            };
            match result {
                Ok(RelayPoll::Switched {
                    peer,
                    headers,
                    tail,
                }) => {
                    let mut pending = self.pending.take().expect("pending WebSocket upgrade");
                    self.paused = None;
                    self.last_activity = now;
                    let reply = crate::websocket::handshake::proxy_response(&pending.ctx, headers)
                        .map_err(|status| upgrade::fallback(&mut pending.ctx, status));
                    if reply.is_ok() {
                        self.tunnel = Some(tunnel::Tunnel::new(
                            peer,
                            std::mem::take(&mut self.input),
                            tail,
                            now,
                        ));
                    }
                    self.finish_upgrade(pending.ctx, reply, config, logs, buffer_limit);
                    return Step::Replied;
                }
                Ok(RelayPoll::Http(poll)) => Ok(poll),
                Err(status) => Err(status),
            }
        } else {
            self.poll_exchange(&mut hint)
        };
        // A poll can retain partial protocol data before it would block.
        // Reject over-budget work here, while a final HTTP status is possible.
        if self.retained_bytes() > buffer_limit {
            progress = Err(503);
        }
        let progress = progress.and_then(|poll| {
            let complete = self.pending.is_some();
            let exchange = match &mut self.pending {
                Some(pending) => pending.exchange.as_mut(),
                None => self.parser.exchange().expect("polled upload exchange"),
            };
            poll.advance(exchange, complete, &mut self.paused, now)
        });
        let mut upload = None;
        let (reply, source) = match progress {
            Ok(Progress::Wait(at)) => {
                self.wake_at = at;
                self.waiting = true;
                return Step::Wait;
            }
            Ok(Progress::Yield) => {
                self.yielded = true;
                self.waiting = true;
                return Step::Wait;
            }
            Ok(Progress::Receive(paused)) => {
                if let Some(duration) = paused {
                    if let Some(body) = &mut self.body_started {
                        *body += duration;
                    }
                    self.last_activity = now;
                }
                return Step::Receive;
            }
            Ok(Progress::Ready(mut response, source)) => {
                upload = source.upload;
                if source.trailers.is_some() && response.length != Some(0) {
                    // H2/H3 origins can send trailers even after a declared length.
                    // Their reader enforces that length before yielding EOF.
                    response.length = None;
                }
                self.write_progress = source.progress;
                (
                    Ok(Reply::Stream(response)),
                    Some(AsyncSource {
                        buffered_bytes: source.buffered,
                        timeout: source.timeout,
                        trailers: source.trailers,
                        hint,
                    }),
                )
            }
            Err(status) => {
                let fallback = match &mut self.pending {
                    Some(Pending {
                        exchange: Work::Http(exchange),
                        ..
                    }) if expired && status == 504 => {
                        crate::timeout::take_response(exchange.as_mut(), self.paused)
                    }
                    _ => None,
                };
                (fallback.map(Reply::Stream).ok_or(status), None)
            }
        };
        if upload.is_none() || self.pending.is_some() {
            self.paused = None;
        }
        let ctx = if let Some(pending) = self.pending.take() {
            if matches!(pending.exchange, Work::WebSocket(_)) {
                // Rejected upgrade. Any client read-ahead is frame data, never
                // another HTTP request, even for a persistent origin response.
                self.input = Vec::new();
                self.input_start = 0;
            }
            self.request_started = (!self.input.is_empty()).then_some(self.last_read);
            if let Some(writer) = upload {
                self.duplex = Some(duplex::Upload {
                    // Preserve the request completion time across an early head.
                    complete: Some((writer, self.last_activity)),
                    receiving: false,
                });
            }
            pending.ctx
        } else if let Some(writer) = upload {
            // A response can finish before the client completes its request.
            // Never reinterpret that suffix as a fresh HTTP/1 request.
            self.close_after_write = true;
            self.duplex = Some(duplex::Upload {
                complete: None,
                receiving: false,
            });
            let Some(ctx) = self.parser.continue_upload(writer) else {
                return Step::Close;
            };
            ctx
        } else {
            // An early final reply must never leave unconsumed upload bytes
            // eligible for pipeline parsing.
            self.close_after_write = true;
            self.input = Vec::new();
            self.input_start = 0;
            let Some(ctx) = self.parser.take_incomplete_request() else {
                return Step::Close;
            };
            self.parser.reset();
            self.body_started = None;
            self.request_started = None;
            ctx
        };
        self.last_activity = now;
        self.finish_response(ctx, reply, source, config, logs, buffer_limit);
        Step::Replied
    }

    fn finish_response(
        &mut self,
        mut ctx: HttpContext,
        reply: Result<Reply, u16>,
        mut source: Option<AsyncSource>,
        config: &HttpConfig,
        logs: &mut Vec<AccessLog>,
        buffer_limit: usize,
    ) {
        self.requests_handled = self.requests_handled.saturating_add(1);
        self.close_after_write |= self.draining
            || (config.keep_alive_max_requests != 0
                && self.requests_handled >= config.keep_alive_max_requests);
        let head = ctx.method == "HEAD";
        let result = reply.and_then(|reply| {
            let complete = matches!(
                source.as_ref().and_then(|s| s.hint.as_ref()),
                Some(crate::Http1BodyHint::Complete)
            );
            let declaration = source
                .as_mut()
                .and_then(|s| s.trailers.as_mut())
                .and_then(crate::ResponseTrailers::take_declaration);
            let status = self
                .queue_reply(
                    reply,
                    &ctx,
                    config.chunked_response,
                    declaration.as_deref(),
                    complete,
                    buffer_limit
                        .saturating_sub(source.as_ref().map_or(0, AsyncSource::retained_bytes)),
                )
                .map_err(|_| crate::response::invalid_response(source.is_some()))?;
            if complete {
                let room = buffer_limit.saturating_sub(self.input.capacity());
                if self.output.capacity() > room {
                    // Leave room for a smaller streamed block when the complete
                    // wire image cannot fit alongside a pipelined request.
                    self.output.shrink_to(
                        room.saturating_sub(source.as_ref().map_or(0, AsyncSource::retained_bytes)),
                    );
                } else {
                    self.append_complete_body()?;
                }
            }
            Ok(status)
        });
        let mut status = match result {
            Ok(status) => {
                if let Some(body) = &mut self.response_body {
                    body.source = source;
                } else {
                    self.cancel_upload();
                }
                status
            }
            Err(status) => {
                self.drop_body();
                let (encoded, status) =
                    error_response(status, ctx.version, head, Some(&ctx.request_id));
                self.output = encoded;
                self.close_after_write = true;
                status
            }
        };
        let mut retained = self.retained_bytes();
        if retained > buffer_limit
            && self
                .response_body
                .take_if(|b| b.remaining == Some(0))
                .is_some()
        {
            // The wire buffer already owns these bytes. Release the reader
            // early if counting both copies would reject a valid response.
            retained = self.retained_bytes();
        }
        if retained > buffer_limit {
            self.drop_body();
            self.input = Vec::new();
            self.input_start = 0;
            self.close_after_write = true;
            (self.output, status) = error_response(503, ctx.version, head, Some(&ctx.request_id));
        }
        if !config.access_log {
            // This fast path bypasses AccessFields::record. Log still needs
            // the committed status, including any encoding or budget failure.
            ctx.finish_phases(status);
            super::parser::recycle_method(ctx.request.method);
            crate::request_id::recycle(ctx.request_id);
            return;
        }
        self.access_fields.record(
            logs,
            config,
            status,
            || Ok(ctx),
            self.lease.as_ref(),
            self.tls.as_ref(),
        );
    }

    // Only a fully buffered reader can run before the first downstream
    // write. Consume it once, preserving the stream's Content-Length framing.
    fn append_complete_body(&mut self) -> Result<(), u16> {
        let Some(length @ 1..=MAX_COALESCED_BODY) =
            self.response_body.as_ref().and_then(|b| b.remaining)
        else {
            return Ok(());
        };
        let body = self.response_body.as_mut().expect("checked fixed body");
        let length = length as usize;
        let head = self.output.len();
        self.output.resize(head + length, 0);
        match body.reader.read(&mut self.output[head..]) {
            Ok(n) if n == length => {
                body.remaining = Some(0);
                Ok(())
            }
            _ => {
                self.response_body = None;
                Err(502)
            }
        }
    }

    fn queue_reply(
        &mut self,
        mut reply: Reply,
        ctx: &HttpContext,
        chunked: bool,
        declaration: Option<&str>,
        complete: bool,
        buffer_limit: usize,
    ) -> Result<u16, String> {
        let version = ctx.version;
        let head = ctx.method == "HEAD";
        let headers = match &mut reply {
            Reply::Buffered(response) => &mut response.headers,
            Reply::Stream(response) => &mut response.headers,
            Reply::Pending(_) => return Err("expected a final response".into()),
        };
        let metadata = crate::response::Metadata::from(ctx);
        metadata.prepare(headers)?;
        match reply {
            Reply::Pending(_) => unreachable!(),
            Reply::Buffered(response) => {
                let shared = response.body.len() > 2048
                    && !chunked
                    && crate::response::send_body(
                        response.status,
                        Some(response.body.len() as u64),
                        head,
                    );
                self.output = encode(
                    response.status,
                    &response.headers,
                    if shared {
                        Body::Shared {
                            length: response.body.len(),
                        }
                    } else {
                        Body::Buffered {
                            bytes: &response.body,
                            chunked,
                        }
                    },
                    version,
                    head,
                    self.close_after_write,
                    Some(metadata),
                )?;
                crate::cache::recycle_hit_headers(response.headers);
                if shared {
                    self.payload = Some(Payload::Shared(response.body));
                }
                Ok(response.status)
            }
            Reply::Stream(response) => {
                let send_body = crate::response::send_body(response.status, response.length, head);
                self.close_after_write |=
                    send_body && response.length.is_none() && version == Version::Http10;
                self.output = encode(
                    response.status,
                    &response.headers,
                    Body::Stream {
                        declaration,
                        length: response.length,
                        complete,
                    },
                    version,
                    head,
                    self.close_after_write,
                    Some(metadata),
                )?;
                if complete {
                    crate::reverse_proxy::recycle_fields(response.headers);
                } else if response.headers.last().is_some_and(|h| h.name == "Age") {
                    crate::cache::recycle_hit_headers(response.headers);
                } else {
                    #[cfg(target_os = "linux")]
                    if self.file.as_ref().is_some_and(|file| file.small_file()) {
                        crate::static_files::recycle_fields(response.headers);
                    }
                }
                let mut remaining = response.length;
                if let Some(payload) = &self.payload {
                    let size = payload.bytes().len() as u64;
                    let Some(rest) = remaining.and_then(|n| n.checked_sub(size)) else {
                        return Err("invalid prefetched length".into());
                    };
                    if !send_body || size == 0 {
                        return Err("invalid prefetched response body".into());
                    }
                    if rest == 0 {
                        return Ok(response.status);
                    }
                    remaining = Some(rest);
                }
                if send_body {
                    // Reuse the charged head buffer for each subsequent block.
                    // Even a tight budget can stream with smaller reads.
                    let mut available = buffer_limit.saturating_sub(self.input.capacity());
                    if let Some(upload) = &self.duplex {
                        // The parser and writer still share this lease. Leave
                        // room for another upload batch while receiving.
                        available = available.saturating_sub(self.request_storage());
                        if upload.complete.is_none() {
                            available /= 2;
                        }
                    }
                    let chunked = response.length.is_none() && version == Version::Http11;
                    let bytes = response.length.unwrap_or(u64::MAX).min(READ_CHUNK as u64) as usize;
                    let reserve = available.min(bytes + if chunked { CHUNK_OVERHEAD } else { 0 });
                    #[cfg(any(target_os = "linux", target_os = "macos", windows))]
                    let reserve = if self.file.is_some() { 0 } else { reserve };
                    if self.payload.is_none() {
                        self.output
                            .reserve_exact(reserve.saturating_sub(self.output.len()));
                    }
                    self.response_body = Some(OutgoingBody {
                        reader: response.reader,
                        first: true,
                        source: None,
                        remaining,
                        chunked,
                    });
                }
                Ok(response.status)
            }
        }
    }

    fn queue_error(
        &mut self,
        status: u16,
        config: &HttpConfig,
        next_id: &mut dyn FnMut(&[u8]) -> Option<String>,
        logs: &mut Vec<AccessLog>,
    ) -> bool {
        let framing = self.parser.response_framing();
        // Before the head validates, sample bounded input for a fresh error ID.
        // A later validation or body failure keeps the original request ID.
        let request = match self
            .parser
            .take_incomplete_request()
            .or_else(|| self.pending.take().map(|pending| pending.ctx))
        {
            Some(mut ctx) => {
                // Timeout or buffer refusal before finish_admission ran.
                if self.admission_deferrals != 0 {
                    self.admission_deferrals = 0;
                    ctx.request.peer_addr = self.lease.as_ref().map(|lease| lease.peer_addr);
                    ctx.request.client_ip = self.lease.as_ref().map(Lease::client_ip);
                    ctx.request.tls = self.tls.clone();
                    if let Some(worker) = &self.exchanges {
                        worker.phases.observe(&mut ctx);
                    }
                }
                Ok(ctx)
            }
            None => {
                let Some(id) = next_id(crate::request_id::header_data(
                    &self.input[self.input_start..],
                )) else {
                    return false;
                };
                Err((id, self.request_started.unwrap_or(self.last_read)))
            }
        };
        let request_id = match &request {
            Ok(ctx) => &ctx.request_id,
            Err((id, _)) => id,
        };
        self.input = Vec::new();
        self.input_start = 0;
        self.parser.reset();
        self.request_started = None;
        self.body_started = None;
        let (output, status) =
            error_response(status, framing.version, framing.head, Some(request_id));
        self.output = output;
        self.access_fields.record(
            logs,
            config,
            status,
            || request,
            self.lease.as_ref(),
            self.tls.as_ref(),
        );
        self.written = 0;
        self.close_after_write = true;
        true
    }
}

// A block of at most 8192 bytes uses up to four hex digits and two CRLFs.
const CHUNK_OVERHEAD: usize = 8;

struct AsyncSource {
    trailers: Option<crate::ResponseTrailers>,
    buffered_bytes: usize,
    hint: Option<crate::Http1BodyHint>,
    timeout: Option<Arc<AtomicBool>>,
}

impl AsyncSource {
    fn retained_bytes(&self) -> usize {
        self.buffered_bytes.saturating_add(
            self.trailers
                .as_ref()
                .map_or(0, crate::ResponseTrailers::buffered_bytes),
        )
    }
}

struct OutgoingBody {
    first: bool,
    source: Option<AsyncSource>,
    reader: Box<dyn Read + Send>,
    remaining: Option<u64>,
    chunked: bool,
}

enum Block {
    More,
    Last,
    Eof,
}

impl OutgoingBody {
    /// Refill only after the preceding block has been accepted by Write.
    fn read_next(&mut self, output: &mut Vec<u8>, written: &mut usize) -> io::Result<Block> {
        let capacity = output
            .capacity()
            .saturating_sub(if self.chunked { CHUNK_OVERHEAD } else { 0 })
            .min(READ_CHUNK);
        let limit = self.remaining.unwrap_or(u64::MAX).min(capacity as u64) as usize;
        // A reader can inspect the whole destination. Never expose the head
        // or bytes from another response. Reuse initialized storage on retries.
        if std::mem::take(&mut self.first) {
            output.clear();
        }
        let start = if self.chunked { CHUNK_OVERHEAD - 2 } else { 0 };
        output.resize(start + limit, 0);
        // On WouldBlock, Interrupted or EOF nothing is ready to send.
        *written = output.len();
        let count = self.reader.read(&mut output[start..])?;
        if count > limit || (count == 0 && self.remaining.is_some()) {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        #[cfg(windows)]
        if let Some(source) = &mut self.source {
            if matches!(&source.hint, Some(crate::Http1BodyHint::Grow(charge)) if charge.load(Ordering::Relaxed) == crate::Http1BodyHint::PREFIX_RELEASED)
            {
                source.buffered_bytes = 0;
                source.hint = None;
            }
        }
        if count == 0 && !self.chunked {
            // No terminator on HTTP/1.0. Keep the sent block in place until
            // flush completes so the driver cannot resume request parsing.
            return Ok(Block::Eof);
        }
        output.truncate(start + count);
        *written = 0;
        if self.chunked {
            let digits = if count == 0 {
                1
            } else {
                count.ilog(16) as usize + 1
            };
            *written = start - digits - 2;
            write!(&mut output[*written..start], "{count:x}\r\n")?;
            if count == 0 {
                if let Some(slot) = self.source.as_mut().and_then(|s| s.trailers.take()) {
                    let fields = slot.take();
                    // Include the final CRLF so the last write cannot double
                    // the wire allocation beyond a tight connection lease.
                    let wire_bytes: usize = fields
                        .iter()
                        .map(|h| h.name.len() + h.value.len() + 4)
                        .sum();
                    output.reserve_exact(wire_bytes + 2);
                    for field in fields {
                        write!(output, "{}: {}\r\n", field.name, field.value)?;
                    }
                }
            }
            output.extend_from_slice(b"\r\n");
        }
        if let Some(remaining) = &mut self.remaining {
            *remaining -= count as u64;
        }
        Ok(if count == 0 || self.remaining == Some(0) {
            Block::Last
        } else {
            Block::More
        })
    }
}

/// Produce only trusted headers/body and never recurse if an encoder rejects an
/// invalid caller-provided request id. The last-resort response is static ASCII.
fn error_response(
    status: u16,
    version: Version,
    head: bool,
    request_id: Option<&str>,
) -> (Vec<u8>, u16) {
    let status = crate::response::error_status(status);
    let message: &[u8] = match status {
        400 => b"Bad request\n",
        403 => b"Forbidden\n",
        408 => b"Request timeout\n",
        413 => b"Payload too large\n",
        414 => b"Request URI too long\n",
        431 => b"Request headers too large\n",
        501 => b"Not implemented\n",
        502 => b"Bad gateway\n",
        503 => b"Service unavailable\n",
        504 => b"Gateway timeout\n",
        505 => b"HTTP version not supported\n",
        500 => b"Internal server error\n",
        _ => b"HTTP request failed\n",
    };
    let body = Body::Buffered {
        bytes: message,
        chunked: false,
    };
    if let Ok(encoded) = encode(
        status,
        &[],
        body,
        version,
        head,
        true,
        request_id.map(Into::into),
    ) {
        return (encoded, status);
    }
    let protocol = match version {
        Version::Http10 => "HTTP/1.0",
        Version::Http11 => "HTTP/1.1",
        Version::Http2 | Version::Http3 => unreachable!("HTTP/1 parser only accepts HTTP/1.x"),
    };
    let mut encoded = format!(
        "{protocol} 500 Internal Server Error\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: 22\r\nConnection: close\r\n\r\n"
    ).into_bytes();
    if !head {
        encoded.extend_from_slice(b"Internal server error\n");
    }
    (encoded, 500)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::scheduler::Scheduler;
    use crate::types::{Header, Response};
    use aeg_maia::net::tls::rustls;
    use aeg_maia::net::{ConnectOptions, ConnectRequest, Connector};
    use aeg_maia::timer::{TimerBackend, TimerService};
    use std::collections::VecDeque;
    use std::net::{Shutdown, TcpListener, TcpStream};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct TestHandler {
        calls: AtomicUsize,
        seen_tls: std::sync::Mutex<Vec<Option<Arc<TlsHandshakeInfo>>>>,
        body_size: Option<usize>,
        invalid: bool,
    }

    impl TestHandler {
        fn new() -> Self {
            Self {
                calls: AtomicUsize::new(0),
                seen_tls: std::sync::Mutex::new(Vec::new()),
                body_size: None,
                invalid: false,
            }
        }

        fn count(&self) -> usize {
            self.calls.load(Ordering::Relaxed)
        }
    }

    impl Handler for TestHandler {
        fn handle(&self, request: &HttpContext) -> Response {
            self.calls.fetch_add(1, Ordering::Relaxed);
            self.seen_tls.lock().unwrap().push(request.tls.clone());
            let access = AccessLog::from_request(request, "handler-view".into(), 200);
            if let Some(url) = access.request_url {
                assert!(url.starts_with(if request.tls.is_some() {
                    "https://"
                } else {
                    "http://"
                }));
            }
            Response {
                status: 200,
                headers: vec![Header {
                    name: if self.invalid {
                        "Bad\r\nHeader"
                    } else {
                        "x-request-id"
                    }
                    .into(),
                    value: "not-the-transport-id".into(),
                }],
                body: self.body_size.map_or_else(
                    || {
                        if request.body.is_empty() {
                            request.uri.as_bytes().into()
                        } else {
                            request.body.as_slice().into()
                        }
                    },
                    |size| vec![b'x'; size].into(),
                ),
            }
        }
    }

    impl ClientIo for ScriptedIo {}

    struct ScriptedIo {
        input: VecDeque<u8>,
        output: Vec<u8>,
        read_quantum: usize,
        write_quantum: usize,
        write_allowance: usize,
        read_interrupts: usize,
        write_interrupts: usize,
        read_calls: usize,
        write_calls: usize,
        read_bytes: usize,
        eof: bool,
        zero_write: bool,
        fail_read: bool,
        fail_write: bool,
        block_flush: bool,
        fail_flush: bool,
        flush_calls: usize,
    }

    impl ScriptedIo {
        fn new(input: &[u8]) -> Self {
            Self {
                input: input.iter().copied().collect(),
                output: Vec::new(),
                read_quantum: usize::MAX,
                write_quantum: usize::MAX,
                write_allowance: usize::MAX,
                read_interrupts: 0,
                write_interrupts: 0,
                read_calls: 0,
                write_calls: 0,
                read_bytes: 0,
                eof: false,
                zero_write: false,
                fail_read: false,
                fail_write: false,
                block_flush: false,
                fail_flush: false,
                flush_calls: 0,
            }
        }
    }

    impl Read for ScriptedIo {
        fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
            self.read_calls += 1;
            if self.read_interrupts > 0 {
                self.read_interrupts -= 1;
                return Err(io::ErrorKind::Interrupted.into());
            }
            if self.fail_read {
                return Err(io::ErrorKind::ConnectionReset.into());
            }
            if self.input.is_empty() {
                return if self.eof {
                    Ok(0)
                } else {
                    Err(io::ErrorKind::WouldBlock.into())
                };
            }
            let count = output.len().min(self.input.len()).min(self.read_quantum);
            for byte in &mut output[..count] {
                *byte = self.input.pop_front().unwrap();
            }
            self.read_bytes += count;
            Ok(count)
        }
    }

    impl Write for ScriptedIo {
        fn write(&mut self, input: &[u8]) -> io::Result<usize> {
            self.write_calls += 1;
            if self.write_interrupts > 0 {
                self.write_interrupts -= 1;
                return Err(io::ErrorKind::Interrupted.into());
            }
            if self.fail_write {
                return Err(io::ErrorKind::BrokenPipe.into());
            }
            if self.zero_write {
                return Ok(0);
            }
            if self.write_allowance == 0 {
                return Err(io::ErrorKind::WouldBlock.into());
            }
            let count = input
                .len()
                .min(self.write_quantum)
                .min(self.write_allowance);
            self.output.extend_from_slice(&input[..count]);
            self.write_allowance -= count;
            Ok(count)
        }

        fn flush(&mut self) -> io::Result<()> {
            self.flush_calls += 1;
            if self.fail_flush {
                Err(io::ErrorKind::BrokenPipe.into())
            } else if self.block_flush {
                Err(io::ErrorKind::WouldBlock.into())
            } else {
                Ok(())
            }
        }
    }

    fn tick(
        state: &mut State,
        io: &mut ScriptedIo,
        config: &HttpConfig,
        handler: &dyn Handler,
        draining: bool,
        now: Instant,
    ) -> TickResult {
        state.tick(
            io,
            config,
            handler,
            draining,
            &mut |_| Some("transport-id".into()),
            now,
        )
    }

    fn request(path: &str) -> Vec<u8> {
        format!("GET {path} HTTP/1.1\r\nHost: example.test\r\n\r\n").into_bytes()
    }

    fn text(io: &ScriptedIo) -> String {
        String::from_utf8(io.output.clone()).unwrap()
    }

    #[test]
    fn oversized_upgrade_required_keeps_the_version_without_header_rules() {
        let cfg = HttpConfig {
            routes: vec![crate::RouteConfig {
                response_add_headers: (0..59).map(|i| (format!("X-{i}"), "v".into())).collect(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let router = crate::Router::new(&cfg).unwrap();
        // An ordinary GET route can receive an unsupported upgrade version.
        // 426 needs six generated fields, one more than a normal response.
        let mut io = ScriptedIo::new(
            b"GET / HTTP/1.1\r\nHost: example.test\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n\
              Sec-WebSocket-Version: 8\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n",
        );
        let now = Instant::now();
        let result = tick(&mut State::new(now), &mut io, &cfg, &router, false, now);
        assert!(!result.alive);
        let wire = text(&io);
        assert!(wire.starts_with("HTTP/1.1 426 "), "{wire}");
        assert!(wire.contains("Sec-WebSocket-Version: 13\r\n"));
        assert!(wire.contains("X-Request-Id: transport-id\r\n"));
        assert!(!wire.contains("X-0:"), "{wire}");
    }

    #[test]
    fn request_time_tracks_first_fragment_and_resets_for_the_pipeline_and_errors() {
        let config = HttpConfig::default();
        let handler = TestHandler::new();
        let then = Instant::now() - Duration::from_millis(350);
        let mut state = State::new(then);
        let mut io = ScriptedIo::new(b"GET /");
        assert!(
            tick(&mut state, &mut io, &config, &handler, false, then)
                .logs
                .is_empty()
        );
        io.input
            .extend(b"first HTTP/1.1\r\nHost: example.test\r\n\r\n");
        io.input.extend(request("/next"));
        io.input.extend(b"GET /bad HTTP/1.1\r\nMalformed\r\n\r\n");
        let result = tick(
            &mut state,
            &mut io,
            &config,
            &handler,
            false,
            Instant::now(),
        );
        assert_eq!(result.logs.len(), 3);
        assert_eq!(result.logs[2].status, 400);
        for access in &result.logs {
            assert!(access.request_time.is_some());
            assert!(access.upstream_response_time.is_none());
        }
        let first = result.logs[0].request_time.unwrap();
        assert!(first >= Duration::from_millis(350));
        assert!(first > result.logs[1].request_time.unwrap());
    }

    #[test]
    fn synchronous_upload_reuses_scrubbed_heads_only_when_logging_is_disabled() {
        let now = Instant::now();
        let mut config = HttpConfig::parse(Some(
            &toml::from_str("routes = [{method='POST', path='/bench', body='ok'}]").unwrap(),
        ))
        .unwrap();
        let router = crate::Router::new(&config).unwrap();
        let mut state = State::new(now);
        let mut wire =
            b"POST /bench HTTP/1.1\r\nHost: example.test\r\nContent-Length: 4096\r\n\r\n".to_vec();
        wire.resize(wire.len() + 4096, b'x');
        for enabled in [false, true] {
            config.access_log = enabled;
            let mut io = ScriptedIo::new(&wire);
            let result = tick(&mut state, &mut io, &config, &router, false, now);
            assert!(result.alive && text(&io).starts_with("HTTP/1.1 200 "));
            let (uri, fields) = crate::v1::parser::take_spare_head();
            if enabled {
                assert_eq!(result.logs[0].uri.as_deref(), Some("/bench"));
                assert_eq!(result.logs[0].http_host.as_deref(), Some("example.test"));
                assert_eq!((uri.capacity(), fields.capacity()), (0, 0));
            } else {
                assert!(result.logs.is_empty());
                assert!(uri.is_empty() && uri.capacity() == "/bench".len());
                assert_eq!(fields.len(), 2);
                assert!(
                    fields
                        .iter()
                        .all(|h| h.name.is_empty() && h.value.is_empty())
                );
            }
        }
    }

    mod limits;
    mod negotiation;
    mod phases;
    #[cfg(any(target_os = "linux", target_os = "macos", windows))]
    mod prefetch;
    #[cfg(any(target_os = "linux", target_os = "macos", windows))]
    mod sendfile;
    mod streaming;
    mod websocket;
    #[cfg(windows)]
    mod windows_file;
    mod write;

    #[test]
    fn delimited_heads_skip_id_boundary_search_but_parse_errors_still_limit_the_sample() {
        use crate::request_id::{BOUNDARY_SEARCHES, generate, header_data};
        let now = Instant::now();
        let cfg = HttpConfig::default();
        let handler = TestHandler::new();
        let mut valid = request("/");
        valid.extend_from_slice(b"\r\n\r\n");
        valid.extend(request("/next"));
        valid.extend(request(&format!("/{}", "x".repeat(1500))));
        for (wire, searches, count) in [
            (valid, 0, 3),
            (b"GET / HTTP/1.1\r\nbroken\r\n\r\nprivate".to_vec(), 1, 1),
        ] {
            let mut io = ScriptedIo::new(&wire);
            let mut state = State::new(now);
            let mut samples = Vec::new();
            BOUNDARY_SEARCHES.set(0);
            let result = state.tick(
                &mut io,
                &cfg,
                &handler,
                false,
                &mut |data| {
                    samples.push(data.to_vec());
                    generate(data)
                },
                now,
            );
            assert_eq!(result.logs.len(), count);
            assert_eq!(BOUNDARY_SEARCHES.get(), searches);
            assert_eq!(samples[0], header_data(&wire));
            if count == 3 {
                assert_eq!(samples[1], b"\r\n\r\n");
                assert_eq!(samples[2].len(), 1024);
            }
        }
    }

    #[test]
    fn watched_buffered_replies_park_after_flushing_the_last_pipeline_response() {
        let now = Instant::now();
        let cfg = HttpConfig::default();
        let handler = TestHandler::new();
        let mut state = State::new(now);
        state.waker = Some(Waker::noop().clone());
        let mut io = ScriptedIo::new(&request("/one"));
        io.input.extend(request("/two"));
        let result = tick(&mut state, &mut io, &cfg, &handler, false, now);
        assert!(result.alive && !state.yielded && !state.waiting);
        assert_eq!(io.write_calls, 2);
        let reads = if cfg!(target_os = "linux") { 2 } else { 1 };
        assert_eq!(io.read_calls, reads);
        io.input.extend(request("/three"));
        assert!(tick(&mut state, &mut io, &cfg, &handler, false, now).alive);
        assert_eq!((io.write_calls, io.read_calls), (3, 2 * reads));
        io.eof = true;
        assert!(!tick(&mut state, &mut io, &cfg, &handler, false, now).alive);
    }

    #[test]
    fn rejected_heads_do_not_wait_for_a_body_or_decode_buffered_chunks() {
        let now = Instant::now();
        let config = HttpConfig {
            allowed_hosts: vec!["example.test".into()],
            ..HttpConfig::default()
        };
        let router = crate::Router::new(&config).unwrap();
        for (host, path, status) in [
            ("other.test", "/", 403),
            ("example.test", "/a/%2e%2e/b", 400),
        ] {
            for (method, framing, suffix) in [
                ("POST", "Content-Length: 100", ""),
                ("POST", "Transfer-Encoding: chunked", ""),
                ("HEAD", "Content-Length: 1", ""),
                (
                    "POST",
                    "Content-Length: 3",
                    "abcGET / HTTP/1.1\r\nHost: example.test\r\n\r\n",
                ),
                // A decoder would return 413 for this oversized chunk.
                ("POST", "Transfer-Encoding: chunked", "10001\r\n"),
            ] {
                let wire = format!(
                    "{method} {path} HTTP/1.1\r\nHost: {host}\r\n{framing}\r\n\r\n{suffix}"
                );
                let mut io = ScriptedIo::new(wire.as_bytes());
                let mut state = State::new(now);
                let result = tick(&mut state, &mut io, &config, &router, false, now);
                assert!(!result.alive, "{wire:?}");
                assert_eq!(io.read_calls, 1);
                assert_eq!(result.logs.len(), 1);
                assert_eq!(result.logs[0].status, status, "{wire:?}");
                let response = text(&io);
                assert!(response.starts_with(&format!("HTTP/1.1 {status} ")));
                assert!(response.contains("Connection: close\r\n"));
                assert_eq!(response.matches("HTTP/1.1").count(), 1);
                if method == "HEAD" {
                    assert!(response.ends_with("\r\n\r\n"));
                }
            }
        }
    }

    #[test]
    fn bodyless_denials_preserve_keep_alive_and_the_next_request_boundary() {
        let now = Instant::now();
        let config = HttpConfig {
            allowed_hosts: vec!["example.test".into()],
            routes: vec![crate::RouteConfig::default()],
            ..HttpConfig::default()
        };
        let router = crate::Router::new(&config).unwrap();
        let mut io = ScriptedIo::new(
            b"GET / HTTP/1.1\r\nHost: other.test\r\n\r\n\
              POST /%2f HTTP/1.1\r\nHost: example.test\r\nContent-Length: 0\r\n\r\n\
              GET / HTTP/1.1\r\nHost: example.test\r\n\r\n",
        );
        let result = tick(&mut State::new(now), &mut io, &config, &router, false, now);
        assert!(result.alive);
        assert_eq!(
            result.logs.iter().map(|log| log.status).collect::<Vec<_>>(),
            [403, 400, 200]
        );
        assert_eq!(result.logs[0].http_host.as_deref(), Some("other.test"));
        assert_eq!(result.logs[1].uri.as_deref(), Some("/%2f"));
    }

    #[test]
    fn id_input_excludes_fixed_and_chunked_bodies_and_pipeline_successors() {
        for framing in ["Content-Length: 3", "Transfer-Encoding: chunked"] {
            let now = Instant::now();
            let config = HttpConfig::default();
            let handler = TestHandler::new();
            let headers =
                format!("POST /first HTTP/1.1\r\nHost: example.test\r\n{framing}\r\n\r\n")
                    .into_bytes();
            let mut input = headers.clone();
            input.extend_from_slice(if framing.starts_with("Content") {
                b"a\0b"
            } else {
                b"3\r\na\0b\r\n0\r\n\r\n"
            });
            let second = request("/second");
            input.extend_from_slice(&second);
            let mut io = ScriptedIo::new(&input);
            let mut state = State::new(now);
            let mut captured = Vec::new();
            let result = state.tick(
                &mut io,
                &config,
                &handler,
                false,
                &mut |data| {
                    captured.push(data.to_vec());
                    crate::request_id::generate(data)
                },
                now,
            );
            assert!(result.alive);
            assert_eq!(handler.count(), 2);
            assert_eq!(captured, [headers, second]);
        }
    }

    #[test]
    fn id_entropy_failure_closes_without_dispatch_response_or_log() {
        for input in [
            request("/valid"),
            b"GET / HTTP/1.1\r\nBroken\r\n\r\nsecret body".to_vec(),
        ] {
            let now = Instant::now();
            let config = HttpConfig::default();
            let handler = TestHandler::new();
            let mut io = ScriptedIo::new(&input);
            let mut state = State::new(now);
            let mut calls = 0;
            let mut fail_id = |data: &[u8]| {
                calls += 1;
                assert_eq!(data, crate::request_id::header_data(&input));
                None
            };
            let result = state.tick(&mut io, &config, &handler, false, &mut fail_id, now);
            assert!(!result.alive);
            assert!(result.logs.is_empty());
            assert!(io.output.is_empty());
            assert_eq!(handler.count(), 0);
            assert!(
                !state
                    .tick(&mut io, &config, &handler, false, &mut fail_id, now)
                    .alive
            );
            assert_eq!(calls, 1);
        }
    }

    #[test]
    fn generated_ids_match_headers_and_logs_for_pipeline_and_parse_error() {
        let now = Instant::now();
        let config = HttpConfig::default();
        let handler = TestHandler::new();
        let mut state = State::new(now);
        let mut input = request("/first");
        input.extend(request("/second"));
        input.extend_from_slice(b"GET / HTTP/1.1\r\nBroken\r\n\r\n");
        let mut io = ScriptedIo::new(&input);
        let result = state.tick(
            &mut io,
            &config,
            &handler,
            false,
            &mut crate::request_id::generate,
            now,
        );
        assert!(!result.alive);
        assert_eq!(handler.count(), 2);
        assert_eq!(
            result.logs.iter().map(|log| log.status).collect::<Vec<_>>(),
            [200, 200, 400]
        );
        let output = text(&io);
        let response_ids = output
            .lines()
            .filter_map(|line| line.strip_prefix("X-Request-Id: "))
            .collect::<Vec<_>>();
        let logged_ids = result
            .logs
            .iter()
            .map(|log| log.request_id.as_str())
            .collect::<Vec<_>>();
        assert_eq!(response_ids, logged_ids);
        let unique = logged_ids
            .iter()
            .copied()
            .collect::<std::collections::HashSet<_>>();
        assert_eq!(unique.len(), 3);
        for id in logged_ids {
            assert_eq!(id.len(), 32);
            assert!(
                id.bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
            );
        }
    }

    #[test]
    fn https_loopback_keeps_pipeline_head_chunking_and_final_body() {
        for head in [false, true] {
            // Each case exercises a fresh handshake, not the previous case's ticket.
            let (server_config, client_config) = tls_configs();
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let (mut server_socket, client_socket) = core_pair(&listener);
            let connector = Connector::new();
            server_socket
                .start_tls_server(server_config.clone(), Duration::from_secs(5))
                .unwrap();
            connector.register_connection(&server_socket).unwrap();
            client_socket
                .set_read_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            client_socket
                .set_write_timeout(Some(Duration::from_secs(5)))
                .unwrap();
            let client_config = client_config.clone();
            let client = std::thread::spawn(move || {
                let session =
                    rustls::ClientConnection::new(client_config, "localhost".try_into().unwrap())
                        .unwrap();
                let mut stream = rustls::StreamOwned::new(session, client_socket);
                // Keep-alive, chunked response, HEAD, then explicit close.
                let method = if head { "HEAD" } else { "GET" };
                stream.write_all(format!("{method} /first HTTP/1.1\r\nHost: localhost\r\n\r\nGET /last HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").as_bytes()).unwrap();
                stream.flush().unwrap();
                assert_eq!(stream.conn.alpn_protocol(), Some(b"http/1.1".as_slice()));
                let mut output = Vec::new();
                let mut scratch = [0; 4096];
                loop {
                    match stream.read(&mut scratch) {
                        Ok(0) => break,
                        Ok(count) => output.extend_from_slice(&scratch[..count]),
                        Err(error) => panic!("TLS client read: {error}"),
                    }
                }
                output
            });
            let now = Instant::now();
            let timers = TimerService::new();
            let mut scheduler = Scheduler::new(timers.clone());
            let config = HttpConfig {
                chunked_response: true,
                ..HttpConfig::default()
            };
            let handler = Arc::new(TestHandler {
                body_size: Some(65536),
                ..TestHandler::new()
            });
            scheduler
                .insert(
                    Connection::new(server_socket, now),
                    &config,
                    handler.clone(),
                )
                .unwrap();
            assert!(timers.is_empty(), "TLS still owns the handshake timeout");
            let mut logs = Vec::new();
            let deadline = now + Duration::from_secs(5);
            loop {
                connector.dispatch_network_events().unwrap();
                logs.extend(scheduler.tick(&config, false).unwrap());
                if scheduler.is_empty() {
                    break;
                }
                assert!(Instant::now() < deadline, "HTTPS exchange stalled");
                std::thread::yield_now();
            }
            assert!(timers.is_empty(), "close must cancel the HTTP deadline");
            let output = String::from_utf8(client.join().unwrap()).unwrap();
            assert_eq!(handler.count(), 2);
            assert_eq!(logs.len(), 2);
            let seen = handler.seen_tls.lock().unwrap();
            let tls = seen[0]
                .as_ref()
                .expect("TLS context must reach the handler");
            assert_eq!(tls.server_name.as_deref(), Some("localhost"));
            assert_eq!(tls.negotiated_alpn.as_deref(), Some(b"http/1.1".as_slice()));
            assert!(matches!(tls.protocol_version, Some(0x0303 | 0x0304)));
            assert!(tls.cipher_suite.is_some());
            assert!(!tls.resumed);
            assert!(Arc::ptr_eq(tls, seen[1].as_ref().unwrap()));
            for log in &logs {
                assert!(Arc::ptr_eq(tls, log.tls.as_ref().unwrap()));
            }
            assert_eq!(
                logs[0].request_url.as_deref(),
                Some("https://localhost/first")
            );
            assert_eq!(output.matches("HTTP/1.1 200").count(), 2);
            assert_eq!(
                output
                    .split(|ch| ch != 'x')
                    .map(str::len)
                    .filter(|count| *count >= 32)
                    .sum::<usize>(),
                if head { 65536 } else { 131072 }
            );
            assert!(output.ends_with("\r\n0\r\n\r\n"));
            for access in &logs {
                assert!(output.contains(&format!("X-Request-Id: {}", access.request_id)));
            }
        }
    }

    #[test]
    fn tls_snapshot_survives_body_pipeline_keepalive_and_error_without_plaintext_leak() {
        let now = Instant::now();
        let config = HttpConfig::default();
        let handler = TestHandler::new();
        let tls = Arc::new(TlsHandshakeInfo {
            client_cert_sha256: None,
            server_name: Some("example.test".into()),
            negotiated_alpn: Some(b"http/1.1".to_vec()),
            protocol_version: Some(0x0304),
            cipher_suite: Some(0x1301),
            resumed: true,
            client_hello: None,
        });
        let mut state = State::new(now);
        state.tls = Some(tls.clone());
        let mut io = ScriptedIo::new(
            b"POST /body HTTP/1.1\r\nHost: example.test\r\nContent-Length: 5\r\n\r\nhe",
        );
        let mut ids = 0;
        let mut next_id = |_: &[u8]| {
            ids += 1;
            Some(format!("id-{ids}"))
        };
        let first = state.tick(&mut io, &config, &handler, false, &mut next_id, now);
        assert!(first.alive && first.logs.is_empty());
        io.input.extend(b"llo".iter().copied());
        io.input.extend(request("/pipeline"));
        let body = state.tick(&mut io, &config, &handler, false, &mut next_id, now);
        assert!(body.alive);
        assert_eq!(body.logs.len(), 2);
        assert!(text(&io).contains("hello"));
        io.input.extend(request("/keepalive"));
        let keepalive = state.tick(&mut io, &config, &handler, false, &mut next_id, now);
        assert_eq!(keepalive.logs.len(), 1);
        for access in body.logs.iter().chain(&keepalive.logs) {
            assert!(Arc::ptr_eq(access.tls.as_ref().unwrap(), &tls));
            assert!(
                access
                    .request_url
                    .as_deref()
                    .unwrap()
                    .starts_with("https://")
            );
        }
        for seen in handler.seen_tls.lock().unwrap().iter() {
            assert!(Arc::ptr_eq(seen.as_ref().unwrap(), &tls));
        }
        io.input
            .extend(b"GET / HTTP/1.1\r\nBroken\r\n\r\n".iter().copied());
        let error = state.tick(&mut io, &config, &handler, false, &mut next_id, now);
        assert!(!error.alive);
        assert_eq!(error.logs.len(), 1);
        let access = &error.logs[0];
        assert_eq!(access.status, 400);
        assert_eq!(access.request_id, "id-4");
        assert!(Arc::ptr_eq(access.tls.as_ref().unwrap(), &tls));
        assert!(access.http_host.is_none() && access.uri.is_none() && access.method.is_none());
        assert!(access.request_url.is_none());
        assert!(
            state
                .tick(&mut io, &config, &handler, false, &mut next_id, now)
                .logs
                .is_empty()
        );
        assert_eq!(ids, 4);

        let mut plaintext = State::new(now);
        let mut plain_io = ScriptedIo::new(&request("/plain"));
        let plain_handler = TestHandler::new();
        let plain = tick(
            &mut plaintext,
            &mut plain_io,
            &config,
            &plain_handler,
            false,
            now,
        );
        assert_eq!(plain.logs.len(), 1);
        assert!(plain.logs[0].tls.is_none());
        assert_eq!(
            plain.logs[0].request_url.as_deref(),
            Some("http://example.test/plain")
        );
        assert!(plain_handler.seen_tls.lock().unwrap()[0].is_none());
    }

    // Tests use the TLS crate's sole enabled crypto provider (ring).
    #[allow(deprecated)]
    fn tls_configs() -> (Arc<rustls::ServerConfig>, Arc<rustls::ClientConfig>) {
        let generated = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        let cert = generated.cert.der().clone();
        let key = rustls::pki_types::PrivatePkcs8KeyDer::from(generated.key_pair.serialize_der());
        let mut server = rustls::ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(vec![cert.clone()], key.into())
            .unwrap();
        let mut roots = rustls::RootCertStore::empty();
        roots.add(cert).unwrap();
        let mut client = rustls::ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth();
        server.alpn_protocols = vec![b"http/1.1".to_vec()];
        client.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
        (Arc::new(server), Arc::new(client))
    }

    // A core-owned outbound capability can run server TLS too; raw sockets never
    // enter the HTTP adapter. Only the peer side is a standard-library socket.
    fn core_pair(listener: &TcpListener) -> (CoreConnection, TcpStream) {
        let connector = Connector::new();
        let mut pending = connector
            .connect(ConnectRequest::new(
                listener.local_addr().unwrap().to_string().parse().unwrap(),
                ConnectOptions::default(),
            ))
            .unwrap();
        let (peer, _) = listener.accept().unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if let Some(connection) = pending.poll().unwrap() {
                return (connection, peer);
            }
            assert!(Instant::now() < deadline, "core connect stalled");
            std::thread::yield_now();
        }
    }

    #[test]
    fn plain_http_waits_for_readiness_and_resumes_budget_without_network_input() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let connector = Connector::new();
        let timers = TimerService::new();
        let mut scheduler = Scheduler::new(timers.clone());
        let config = HttpConfig::default();
        let handler = Arc::new(TestHandler {
            body_size: Some(65536),
            ..TestHandler::new()
        });
        let (stream, mut peer) = core_pair(&listener);
        connector.register_connection(&stream).unwrap();
        scheduler
            .insert(
                Connection::new(stream, Instant::now()),
                &config,
                handler.clone(),
            )
            .unwrap();
        peer.write_all(&request("/ready")).unwrap();
        connector.service_connections().unwrap();
        // Data is in the kernel, but no dispatch occurred: an idle tick must
        // neither probe the connection nor run a handler.
        assert!(scheduler.tick(&config, false).unwrap().is_empty());
        assert!(!scheduler.has_pending_work());
        let deadline = Instant::now() + Duration::from_secs(5);
        while !scheduler.has_pending_work() {
            connector.dispatch_network_events().unwrap();
            assert!(Instant::now() < deadline);
        }
        // Repeated notifications must coalesce, including a portable reactor
        // reporting the same read more than once before dispatch.
        for _ in 0..4 {
            connector.dispatch_network_events().unwrap();
        }
        assert_eq!(scheduler.tick(&config, false).unwrap().len(), 1);
        assert!(scheduler.has_pending_work());
        assert_eq!(timers.len(), 1);
        peer.set_nonblocking(true).unwrap();
        let mut response = Vec::new();
        let mut buf = [0; 8192];
        let body = vec![b'x'; 65536];
        while !response.ends_with(&body) {
            match peer.read(&mut buf) {
                Ok(0) => panic!("connection closed before the response"),
                Ok(n) => response.extend_from_slice(&buf[..n]),
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                Err(e) => panic!("{e}"),
            }
            if !scheduler.has_pending_work() {
                connector.dispatch_network_events().unwrap();
            }
            assert!(scheduler.tick(&config, false).unwrap().is_empty());
            assert!(Instant::now() < deadline);
        }
        assert_eq!(handler.count(), 1);
        assert!(!scheduler.has_pending_work(), "WouldBlock must park");
        assert_eq!(connector.dispatch_network_events().unwrap(), 0);
        assert_eq!(timers.len(), 1);
        scheduler.wake_all();
        scheduler.tick(&config, true).unwrap();
        // A recently written Windows keep-alive reply gets a short grace
        // interval. Its timer alone must finish draining a silent peer.
        #[cfg(windows)]
        while !scheduler.is_empty() {
            assert!(Instant::now() < deadline);
            assert_eq!(timers.len(), 1);
            std::thread::sleep(Duration::from_millis(1));
            timers.dispatch(1);
            assert!(scheduler.tick(&config, true).unwrap().is_empty());
        }
        assert_eq!(handler.count(), 1);
        assert!(scheduler.is_empty() && timers.is_empty());
    }

    #[test]
    fn portable_notifications_preserve_delivery_order_regardless_of_previous_service() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut scheduler = Scheduler::new(TimerService::new());
        let config = HttpConfig::default();
        let hot_handler = Arc::new(TestHandler::new());
        let returning_handler = Arc::new(TestHandler::new());
        // Independent reactors let us deliver notifications in a known order.
        let mut add = |handler: Arc<dyn Handler>| {
            let connector = Connector::new();
            let (stream, peer) = core_pair(&listener);
            connector.register_connection(&stream).unwrap();
            scheduler
                .insert(Connection::new(stream, Instant::now()), &config, handler)
                .unwrap();
            (connector, peer)
        };
        let mut hot = add(hot_handler.clone());
        let mut returning = add(returning_handler.clone());
        let notify = |(connector, peer): &mut (Connector, TcpStream), path: &str| {
            peer.write_all(&request(path)).unwrap();
            let deadline = Instant::now() + Duration::from_secs(5);
            while connector.dispatch_network_events().unwrap() == 0 {
                assert!(Instant::now() < deadline);
            }
        };
        for peer in [&mut returning, &mut hot] {
            notify(peer, "/warm");
            assert_eq!(scheduler.tick(&config, false).unwrap().len(), 1);
        }
        notify(&mut hot, "/hot");
        notify(&mut returning, "/returning");
        let now = Instant::now();
        let logs = scheduler.tick_with_clock(&config, false, || now).unwrap();
        assert_eq!(
            logs.iter().map(AccessLog::path).collect::<Vec<_>>(),
            [Some("/hot"), Some("/returning")]
        );
        assert_eq!(hot_handler.count(), 2);
        assert_eq!(returning_handler.count(), 2);
        assert!(!scheduler.has_pending_work());
    }

    // Confirm the peer has data in the socket without dispatching a
    // standalone connector notification. The worker supplies IDs directly.
    fn slot_with_input(
        scheduler: &mut Scheduler,
        listener: &TcpListener,
        config: &HttpConfig,
        handler: Arc<dyn Handler>,
        input: &[u8],
    ) -> (u64, TcpStream) {
        let (mut stream, mut peer) = core_pair(listener);
        peer.write_all(input).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while stream.try_watch_idle(Waker::noop().clone()) {
            assert!(Instant::now() < deadline);
            std::thread::yield_now();
        }
        let id = scheduler
            .insert(Connection::new(stream, Instant::now()), config, handler)
            .unwrap();
        (id, peer)
    }

    #[test]
    fn extending_http1_deadline_keeps_an_earlier_wakeup_without_polling_io() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let timers = TimerService::new();
        let mut scheduler = Scheduler::new(timers.clone());
        let config = HttpConfig {
            idle_timeout_ms: 250,
            keep_alive_timeout_ms: Some(60000),
            ..HttpConfig::default()
        };
        let handler = Arc::new(TestHandler::new());
        let (id, mut peer) = slot_with_input(
            &mut scheduler,
            &listener,
            &config,
            handler.clone(),
            &request("/one"),
        );
        assert_eq!(
            scheduler
                .network_ready(&[id], &config, false)
                .unwrap()
                .len(),
            1
        );
        assert!(timers.next_timeout(Duration::from_secs(60)) <= Duration::from_secs(1));
        peer.write_all(&request("/two")).unwrap();
        let end = Instant::now() + Duration::from_secs(5);
        while timers.dispatch(64) == 0 {
            assert!(Instant::now() < end);
            std::thread::sleep(Duration::from_millis(2));
        }
        assert!(scheduler.tick(&config, false).unwrap().is_empty());
        assert_eq!(handler.count(), 1);
        assert_eq!(timers.len(), 1);
        assert_eq!(
            scheduler
                .network_ready(&[id], &config, false)
                .unwrap()
                .len(),
            1
        );
        assert_eq!(handler.count(), 2);
    }

    #[test]
    fn shorter_keep_alive_is_armed_immediately_and_shutdown_invalidates_alarm() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let timers = TimerService::new();
        let mut scheduler = Scheduler::new(timers.clone());
        let config = HttpConfig {
            idle_timeout_ms: 60_000,
            keep_alive_timeout_ms: Some(250),
            ..HttpConfig::default()
        };
        let (id, _peer) = slot_with_input(
            &mut scheduler,
            &listener,
            &config,
            Arc::new(TestHandler::new()),
            &request("/one"),
        );
        scheduler.network_ready(&[id], &config, false).unwrap();
        assert!(timers.next_timeout(Duration::from_secs(60)) <= Duration::from_secs(1));
        timers.shutdown();
        let config = HttpConfig {
            keep_alive_timeout_ms: Some(60_000),
            ..config
        };
        assert!(scheduler.network_ready(&[id], &config, false).is_err());
    }

    #[test]
    fn direct_network_batch_preserves_order_across_the_continuation_limit() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut scheduler = Scheduler::new(TimerService::new());
        let config = HttpConfig::default();
        let handler = Arc::new(TestHandler::new());
        let mut sockets = Vec::new();
        for n in 0..=crate::CONNECTIONS_PER_TICK {
            sockets.push(slot_with_input(
                &mut scheduler,
                &listener,
                &config,
                handler.clone(),
                &request(&format!("/{n}")),
            ));
        }
        assert!(!scheduler.has_pending_work());
        let ids = sockets.iter().rev().map(|(id, _)| *id).collect::<Vec<_>>();
        let logs = scheduler.network_ready(&ids, &config, false).unwrap();
        assert_eq!(logs.len(), sockets.len());
        for (n, log) in logs.iter().rev().enumerate() {
            assert_eq!(log.path().unwrap(), format!("/{n}"));
        }
        assert!(!scheduler.has_pending_work());
    }

    #[test]
    fn direct_duplicate_socket_wakes_preserve_pipeline_budget_and_continuation() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut scheduler = Scheduler::new(TimerService::new());
        let config = HttpConfig::default();
        let (id, _peer) = slot_with_input(
            &mut scheduler,
            &listener,
            &config,
            Arc::new(TestHandler::new()),
            &request("/pipe").repeat(REQUEST_BUDGET + 1),
        );
        // A timer was already pending before the client and upstream socket
        // woke the same exchange in the current kernel batch.
        scheduler.wake_all();
        let logs = scheduler.network_ready(&[id, id], &config, false).unwrap();
        assert_eq!(logs.len(), REQUEST_BUDGET);
        assert!(scheduler.has_pending_work());
        assert_eq!(scheduler.tick(&config, false).unwrap().len(), 1);
        assert!(!scheduler.has_pending_work());
    }

    #[test]
    fn reused_slot_rejects_late_network_and_timer_wakes() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let timers = TimerService::new();
        let mut scheduler = Scheduler::new(timers.clone());
        let config = HttpConfig::default();
        let handler = Arc::new(TestHandler::new());
        let (old, _old_peer) = slot_with_input(
            &mut scheduler,
            &listener,
            &config,
            handler.clone(),
            b"GET /old HTTP/1.1\r\nHost: example.test\r\nConnection: close\r\n\r\n",
        );
        scheduler.wake_all();
        assert_eq!(
            scheduler
                .network_ready(&[old], &config, false)
                .unwrap()
                .len(),
            1
        );
        assert!(scheduler.is_empty() && timers.is_empty());
        let replacement = Arc::new(TestHandler::new());
        let (new, _new_peer) = slot_with_input(
            &mut scheduler,
            &listener,
            &config,
            replacement.clone(),
            &request("/new"),
        );
        assert_eq!(old as u16, new as u16);
        assert_ne!(old, new);
        assert!(
            scheduler
                .network_ready(&[old], &config, false)
                .unwrap()
                .is_empty()
        );
        assert!(scheduler.tick(&config, false).unwrap().is_empty());
        assert_eq!(handler.count(), 1);
        assert_eq!(timers.len(), 1);
        let logs = scheduler.network_ready(&[new], &config, false).unwrap();
        assert_eq!(logs.len(), 1);
        assert_eq!(logs[0].path(), Some("/new"));
        assert_eq!(handler.count(), 1);
        assert_eq!(replacement.count(), 1);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn one_read_edge_drains_short_pipeline_reads_and_fin() {
        let now = Instant::now();
        let mut state = State::new(now);
        state.waker = Some(Waker::noop().clone());
        let mut io = ScriptedIo::new(&request("/one"));
        io.input.extend(request("/two"));
        io.read_quantum = request("/one").len();
        io.eof = true;
        let result = tick(
            &mut state,
            &mut io,
            &HttpConfig::default(),
            &TestHandler::new(),
            false,
            now,
        );
        assert!(!result.alive);
        assert_eq!(io.read_calls, 3);
        assert_eq!(io.write_calls, 2);
        assert_eq!(
            result.logs.iter().map(AccessLog::path).collect::<Vec<_>>(),
            [Some("/one"), Some("/two")]
        );
    }

    #[test]
    fn scheduler_budget_yields_without_losing_a_wake_during_drain() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let config = HttpConfig::default();
        let handler = Arc::new(TestHandler::new());
        let timers = TimerService::new();
        let mut scheduler = Scheduler::new(timers.clone());
        let mut peers = Vec::new();
        for _ in 0..3 {
            let (stream, peer) = core_pair(&listener);
            scheduler
                .insert(
                    Connection::new(stream, Instant::now()),
                    &config,
                    handler.clone(),
                )
                .unwrap();
            peers.push(peer);
        }
        scheduler.wake_all();
        let mut next = Instant::now();
        scheduler
            .tick_with_clock(&config, true, || {
                let now = next;
                next += Duration::from_millis(2);
                now
            })
            .unwrap();
        assert_eq!(scheduler.len(), 2);
        assert_eq!(timers.len(), 2);
        assert!(scheduler.has_pending_work());
        scheduler.wake_all();
        scheduler.tick_with_clock(&config, true, || next).unwrap();
        assert!(scheduler.is_empty() && timers.is_empty());
        assert!(!scheduler.has_pending_work());
    }

    #[test]
    fn buffered_pipeline_continues_without_another_reactor_notification() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let connector = Connector::new();
        let timers = TimerService::new();
        let mut scheduler = Scheduler::new(timers.clone());
        let config = HttpConfig::default();
        let handler = Arc::new(TestHandler::new());
        let (stream, mut peer) = core_pair(&listener);
        connector.register_connection(&stream).unwrap();
        scheduler
            .insert(
                Connection::new(stream, Instant::now()),
                &config,
                handler.clone(),
            )
            .unwrap();
        peer.write_all(&request("/").repeat(REQUEST_BUDGET * 2 + 1))
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while !scheduler.has_pending_work() {
            connector.dispatch_network_events().unwrap();
            assert!(Instant::now() < deadline);
        }
        for expected in [REQUEST_BUDGET, REQUEST_BUDGET, 1] {
            assert!(scheduler.has_pending_work());
            let logs = scheduler.tick(&config, false).unwrap();
            assert_eq!(logs.len(), expected);
            assert_eq!(timers.len(), 1);
        }
        assert!(!scheduler.has_pending_work());
        assert_eq!(handler.count(), REQUEST_BUDGET * 2 + 1);
        assert_eq!(connector.dispatch_network_events().unwrap(), 0);
    }

    #[test]
    fn drain_wakes_idle_connections_and_resumes_across_bounded_batches() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let connector = Connector::new();
        let timers = TimerService::new();
        let mut scheduler = Scheduler::new(timers.clone());
        let config = HttpConfig::default();
        let handler = Arc::new(TestHandler::new());
        let mut peers = Vec::new();
        for _ in 0..=crate::CONNECTIONS_PER_TICK {
            let (stream, peer) = core_pair(&listener);
            connector.register_connection(&stream).unwrap();
            scheduler
                .insert(
                    Connection::new(stream, Instant::now()),
                    &config,
                    handler.clone(),
                )
                .unwrap();
            peers.push(peer);
        }
        assert!(!scheduler.has_pending_work());
        scheduler.wake_all();
        scheduler.wake_all();
        assert!(scheduler.has_pending_work());
        let now = Instant::now();
        scheduler.tick_with_clock(&config, true, || now).unwrap();
        assert_eq!(scheduler.len(), 1);
        assert_eq!(timers.len(), 1);
        assert!(scheduler.has_pending_work());
        scheduler.tick(&config, true).unwrap();
        assert!(scheduler.is_empty() && timers.is_empty());
        assert!(!scheduler.has_pending_work());
    }

    #[test]
    fn timers_expire_idle_sockets_and_stop_cancels_remaining_deadlines() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        for backend in [TimerBackend::Wheel, TimerBackend::RbTree] {
            let connector = Connector::new();
            let timers = TimerService::with_backend(backend);
            let mut scheduler = Scheduler::new(timers.clone());
            let config = HttpConfig::default();
            let handler = Arc::new(TestHandler::new());
            let (expired, _idle) = core_pair(&listener);
            let (live, _other) = core_pair(&listener);
            connector.register_connection(&expired).unwrap();
            connector.register_connection(&live).unwrap();
            let past = Instant::now() - Duration::from_millis(config.idle_timeout_ms + 1);
            scheduler
                .insert(Connection::new(expired, past), &config, handler.clone())
                .unwrap();
            scheduler
                .insert(
                    Connection::new(live, Instant::now()),
                    &config,
                    handler.clone(),
                )
                .unwrap();
            assert_eq!(timers.len(), 2);
            assert!(!scheduler.has_pending_work());
            timers.dispatch(8);
            assert!(scheduler.has_pending_work());
            assert!(scheduler.tick(&config, false).unwrap().is_empty());
            assert_eq!(scheduler.len(), 1);
            assert!(!scheduler.has_pending_work());
            assert_eq!(timers.len(), 1);
            drop(scheduler);
            assert!(timers.is_empty());
        }
    }

    #[test]
    fn tls_handshake_pending_errors_timeout_and_drain_never_dispatch_http() {
        let (server, _) = tls_configs();
        let config = HttpConfig::default();
        let handler = TestHandler::new();
        for mode in ["drain", "invalid", "expired"] {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let (mut stream, mut peer) = core_pair(&listener);
            let connector = Connector::new();
            let timeout = if mode == "expired" {
                Duration::from_nanos(1)
            } else {
                Duration::from_secs(5)
            };
            stream.start_tls_server(server.clone(), timeout).unwrap();
            connector.register_connection(&stream).unwrap();
            let mut connection = Connection::new(stream, Instant::now());
            if mode != "expired" {
                for _ in 0..3 {
                    let result =
                        connection.tick(&config, &handler, false, &mut |_| Some("unused".into()));
                    assert!(result.alive && result.logs.is_empty());
                }
                assert_eq!(
                    connection.stream.io_progress(),
                    0,
                    "HTTP tick must not drive TLS I/O"
                );
            }
            if mode == "invalid" {
                peer.write_all(&request("/plaintext")).unwrap();
            }
            let deadline = Instant::now() + Duration::from_secs(5);
            loop {
                connector.dispatch_network_events().unwrap();
                let result = connection.tick(&config, &handler, mode == "drain", &mut |_| {
                    Some("unused".into())
                });
                assert!(result.logs.is_empty());
                if !result.alive {
                    break;
                }
                assert!(Instant::now() < deadline, "failed TLS connection retained");
                std::thread::yield_now();
            }
        }
        assert_eq!(handler.count(), 0);
    }

    #[test]
    fn tls_reactor_progress_refreshes_idle_and_close_waits_for_events() {
        let (server, client_config) = tls_configs();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let (mut stream, mut peer) = core_pair(&listener);
        peer.set_nonblocking(true).unwrap();
        let connector = Connector::new();
        stream
            .start_tls_server(server, Duration::from_secs(5))
            .unwrap();
        connector.register_connection(&stream).unwrap();
        let mut connection = Connection::new(stream, Instant::now());
        let mut client =
            rustls::ClientConnection::new(client_config, "localhost".try_into().unwrap()).unwrap();
        let drive_client = |client: &mut rustls::ClientConnection, peer: &mut TcpStream| {
            if client.wants_write() {
                match client.write_tls(peer) {
                    Ok(_) => {}
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                    Err(error) => panic!("client write: {error}"),
                }
            }
            match client.read_tls(peer) {
                Ok(_) => {
                    client.process_new_packets().unwrap();
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
                Err(error) => panic!("client read: {error}"),
            }
        };
        let config = HttpConfig {
            keep_alive: false,
            idle_timeout_ms: 100,
            ..HttpConfig::default()
        };
        let handler = TestHandler::new();
        let deadline = Instant::now() + Duration::from_secs(5);
        while connection.stream.is_handshaking() || client.is_handshaking() {
            drive_client(&mut client, &mut peer);
            connector.dispatch_network_events().unwrap();
            assert!(
                connection
                    .tick(&config, &handler, false, &mut |_| Some("id".into()))
                    .alive
            );
            assert!(Instant::now() < deadline);
            std::thread::yield_now();
        }
        client.writer().write_all(&request("/progress")).unwrap();
        let mut record = Vec::new();
        client.write_tls(&mut record).unwrap();
        let last_activity = connection.state.last_activity;
        let before_partial = connection.stream.io_progress();
        peer.write_all(&record[..1]).unwrap();
        while connection.stream.io_progress() == before_partial {
            connector.dispatch_network_events().unwrap();
            assert!(Instant::now() < deadline);
        }
        assert!(
            connection
                .tick(&config, &handler, false, &mut |_| Some("id".into()))
                .alive
        );
        assert_eq!(
            connection.state.last_activity, last_activity,
            "partial TLS records cannot refresh the HTTP idle deadline"
        );
        assert_eq!(handler.count(), 0);
        peer.write_all(&record[1..]).unwrap();
        connection.state.last_activity = Instant::now() - Duration::from_secs(1);
        // An authenticated application record can refresh this expired timestamp.
        loop {
            connector.dispatch_network_events().unwrap();
            if connection.stream.has_tls_plaintext() {
                break;
            }
            assert!(Instant::now() < deadline);
            std::thread::yield_now();
        }
        assert!(
            connection
                .tick(&config, &handler, false, &mut |_| Some("id".into()))
                .alive
        );
        assert!(connection.state.last_activity.elapsed() < Duration::from_millis(100));
        let write_started = connection.state.write_started.unwrap();
        let before_write = connection.stream.tls_write_progress();
        assert_eq!(connection.state.transport_sent, 0);
        while !connection.closing {
            drive_client(&mut client, &mut peer);
            connector.dispatch_network_events().unwrap();
            assert!(
                connection
                    .tick(&config, &handler, false, &mut |_| Some("id".into()))
                    .alive
            );
            assert!(Instant::now() < deadline);
            std::thread::yield_now();
        }
        assert!(connection.state.transport_sent > 0);
        assert_eq!(
            connection.state.transport_sent,
            connection.stream.tls_write_progress() - before_write
        );
        assert_eq!(connection.state.write_started, Some(write_started));
        let progress = connection.stream.io_progress();
        assert!(
            connection
                .tick(&config, &handler, true, &mut |_| Some("id".into()))
                .alive
        );
        assert_eq!(
            connection.stream.io_progress(),
            progress,
            "HTTP close flush must not perform network I/O"
        );
        connection.state.last_activity = Instant::now() - Duration::from_secs(1);
        assert!(
            !connection
                .tick(&config, &handler, true, &mut |_| Some("id".into()))
                .alive
        );
        assert_eq!(handler.count(), 1);
    }

    #[test]
    fn final_response_and_drain_wait_for_flush_not_just_plaintext_write() {
        let now = Instant::now();
        for draining in [false, true] {
            let config = HttpConfig {
                keep_alive: false,
                ..HttpConfig::default()
            };
            let handler = TestHandler::new();
            let mut state = State::new(now);
            let mut io = ScriptedIo::new(&request("/final"));
            io.block_flush = true;
            assert!(tick(&mut state, &mut io, &config, &handler, draining, now).alive);
            assert_eq!(state.written, state.output.len());
            for _ in 0..3 {
                assert!(tick(&mut state, &mut io, &config, &handler, draining, now).alive);
            }
            assert_eq!(handler.count(), 1);
            io.block_flush = false;
            assert!(!tick(&mut state, &mut io, &config, &handler, draining, now).alive);
            assert!(text(&io).ends_with("/final"));
        }
    }

    #[test]
    fn pending_flush_blocks_pipeline_and_flush_failure_is_connection_local() {
        let now = Instant::now();
        let config = HttpConfig::default();
        let handler = TestHandler::new();
        let mut state = State::new(now);
        let mut io = ScriptedIo::new(&[request("/first"), request("/next")].concat());
        io.block_flush = true;
        assert!(tick(&mut state, &mut io, &config, &handler, false, now).alive);
        assert_eq!(handler.count(), 1);
        io.block_flush = false;
        io.fail_flush = true;
        assert!(!tick(&mut state, &mut io, &config, &handler, false, now).alive);
        assert_eq!(handler.count(), 1);
        assert!(!text(&io).contains("/next"));
    }

    #[test]
    fn would_block_ticks_do_not_reparse_headers_or_a_cached_slow_body() {
        let now = Instant::now();
        let config = HttpConfig::default();
        let handler = TestHandler::new();
        for wire in [
            b"POST / HTTP/1.1\r\nHost: ex".to_vec(),
            format!(
                "POST / HTTP/1.1\r\nHost: example.test\r\nContent-Length: 5\r\n{}\r\nhe",
                "X: v\r\n".repeat(62)
            )
            .into_bytes(),
        ] {
            let mut state = State::new(now);
            let mut io = ScriptedIo::new(&wire);
            assert!(tick(&mut state, &mut io, &config, &handler, false, now).alive);
            assert_eq!(state.parser.parse_passes, 1);
            assert_eq!(state.parser.head_passes, 1);
            let reads = io.read_calls;
            for _ in 0..100 {
                let result = tick(&mut state, &mut io, &config, &handler, false, now);
                assert!(result.alive && result.logs.is_empty());
            }
            assert_eq!(
                io.read_calls,
                reads + 100,
                "each tick probes transport once"
            );
            assert_eq!(
                state.parser.parse_passes, 1,
                "no unchanged-input parser work"
            );
            assert_eq!(state.parser.head_passes, 1);
        }
        assert_eq!(handler.count(), 0);
    }

    #[test]
    fn head_parse_errors_keep_version_and_representation_length_without_body() {
        let now = Instant::now();
        let config = HttpConfig {
            max_header_bytes: 256,
            max_body_bytes: 4,
            ..HttpConfig::default()
        };
        let cases = [
            ("Expect: other\r\nContent-Length: 1\r\n".to_owned(), 417),
            ("Transfer-Encoding: chunked, chunked\r\n".to_owned(), 400),
            (
                "Transfer-Encoding: chunked\r\nContent-Length: 0\r\n".to_owned(),
                400,
            ),
            ("Content-Length: 5\r\n".to_owned(), 413),
            (format!("X: {}\r\n", "x".repeat(256)), 431),
            ("Broken\r\n".to_owned(), 400),
        ];
        for version in ["1.0", "1.1"] {
            for method in ["HEAD", "GET"] {
                for (headers, status) in &cases {
                    let handler = TestHandler::new();
                    let mut state = State::new(now);
                    let wire =
                        format!("{method} / HTTP/{version}\r\nHost: example.test\r\n{headers}\r\n");
                    let mut io = ScriptedIo::new(wire.as_bytes());
                    let result = tick(&mut state, &mut io, &config, &handler, false, now);
                    assert!(!result.alive);
                    assert_eq!(result.logs.len(), 1);
                    assert_eq!(result.logs[0].status, *status);
                    assert!(result.logs[0].uri.is_none());
                    assert!(result.logs[0].tls.is_none());
                    assert_eq!(handler.count(), 0);
                    let output = text(&io);
                    assert!(
                        output.starts_with(&format!("HTTP/{version} {status} ")),
                        "{output:?}"
                    );
                    let (head, body) = output.split_once("\r\n\r\n").unwrap();
                    let length: usize = head
                        .lines()
                        .find_map(|line| line.strip_prefix("Content-Length: "))
                        .unwrap()
                        .parse()
                        .unwrap();
                    assert!(length > 0);
                    assert_eq!(body.len(), if method == "HEAD" { 0 } else { length });
                }
            }
        }
    }

    #[test]
    fn truncated_head_body_eof_retains_context_during_drain() {
        let now = Instant::now();
        let config = HttpConfig::default();
        let handler = TestHandler::new();
        let mut state = State::new(now);
        let mut io = ScriptedIo::new(b"HEAD / HTTP/1.0\r\nContent-Length: 5\r\n\r\nx");
        assert!(tick(&mut state, &mut io, &config, &handler, false, now).alive);
        let passes = state.parser.parse_passes;
        io.eof = true;
        let result = tick(&mut state, &mut io, &config, &handler, true, now);
        assert!(!result.alive);
        assert_eq!(result.logs.len(), 1);
        assert_eq!(result.logs[0].status, 400);
        assert_eq!(
            state.parser.parse_passes, passes,
            "EOF is not new request bytes"
        );
        assert_eq!(handler.count(), 0);
        assert!(text(&io).starts_with("HTTP/1.0 400 "));
        assert!(text(&io).ends_with("\r\n\r\n"));
    }

    #[test]
    fn pipeline_reset_does_not_reuse_previous_head_error_context() {
        let now = Instant::now();
        let config = HttpConfig::default();
        let handler = TestHandler::new();
        let mut state = State::new(now);
        let mut io = ScriptedIo::new(
            b"HEAD / HTTP/1.1\r\nHost: example.test\r\n\r\nGET / HTTP/1.0\r\nBroken\r\n\r\n",
        );
        let result = tick(&mut state, &mut io, &config, &handler, false, now);
        assert!(!result.alive);
        assert_eq!(result.logs.len(), 2);
        assert_eq!(result.logs[1].status, 400);
        assert_eq!(handler.count(), 1);
        assert!(text(&io).contains("HTTP/1.0 400 "));
        assert!(text(&io).ends_with("\r\n\r\nBad request\n"));
    }

    #[test]
    fn fragmented_body_partial_io_and_interrupted_are_resumed_once() {
        let now = Instant::now();
        let config = HttpConfig::default();
        let handler = TestHandler::new();
        let mut state = State::new(now);
        let mut io = ScriptedIo::new(
            b"POST /upload HTTP/1.1\r\nHost: example.test\r\nContent-Length: 5\r\n\r\nhe",
        );
        io.read_quantum = 7;
        io.read_interrupts = 1;
        let result = tick(&mut state, &mut io, &config, &handler, false, now);
        assert!(result.alive && result.logs.is_empty());
        assert_eq!(handler.count(), 0);
        io.input.extend(b"llo");
        io.write_quantum = 3;
        io.write_allowance = 11;
        io.write_interrupts = 1;
        let result = tick(&mut state, &mut io, &config, &handler, false, now);
        assert!(result.alive);
        assert_eq!(result.logs.len(), 1);
        assert_eq!(result.logs[0].method.as_deref(), Some("POST"));
        assert_eq!(result.logs[0].uri.as_deref(), Some("/upload"));
        assert_eq!(result.logs[0].request_id, "transport-id");
        assert_eq!(handler.count(), 1);
        for _ in 0..100 {
            io.write_allowance = 7;
            let result = tick(&mut state, &mut io, &config, &handler, false, now);
            assert!(result.alive && result.logs.is_empty());
            if state.output.is_empty() {
                break;
            }
        }
        assert!(state.output.is_empty());
        assert!(text(&io).ends_with("\r\n\r\nhello"));
        assert_eq!(
            text(&io)
                .to_ascii_lowercase()
                .matches("x-request-id:")
                .count(),
            1
        );
        assert!(!text(&io).contains("not-the-transport-id"));
    }

    #[test]
    fn pipeline_waits_for_previous_response_and_keeps_order() {
        let now = Instant::now();
        let config = HttpConfig::default();
        let handler = TestHandler::new();
        let mut state = State::new(now);
        let input = [request("/first"), request("/second")].concat();
        let mut io = ScriptedIo::new(&input);
        io.write_allowance = 0;
        let first = tick(&mut state, &mut io, &config, &handler, false, now);
        assert!(first.alive);
        assert_eq!(first.logs.len(), 1);
        assert_eq!(handler.count(), 1);
        let reads = io.read_calls;
        let buffered = state.input.clone();
        let second = tick(&mut state, &mut io, &config, &handler, false, now);
        assert!(second.alive && second.logs.is_empty());
        assert_eq!(io.read_calls, reads);
        assert_eq!(state.input, buffered);
        assert_eq!(handler.count(), 1);
        io.write_allowance = usize::MAX;
        let second = tick(&mut state, &mut io, &config, &handler, false, now);
        assert!(second.alive);
        assert_eq!(second.logs.len(), 1);
        assert_eq!(handler.count(), 2);
        let output = text(&io);
        assert_eq!(output.matches("HTTP/1.1 200").count(), 2);
        assert!(output.find("/first").unwrap() < output.find("/second").unwrap());
        assert!(state.output.is_empty() && state.input.is_empty());
    }

    #[test]
    fn four_request_budget_yields_even_for_buffered_pipeline() {
        let now = Instant::now();
        let config = HttpConfig::default();
        let handler = TestHandler::new();
        let mut state = State::new(now);
        let mut io = ScriptedIo::new(&request("/").repeat(12));
        for expected in [4, 8, 12] {
            let bytes = io.read_bytes;
            let result = tick(&mut state, &mut io, &config, &handler, false, now);
            assert!(result.alive);
            assert_eq!(result.logs.len(), 4);
            assert!(state.yielded, "buffered work must resume without waiting");
            assert_eq!(handler.count(), expected);
            if expected > 4 {
                assert_eq!(io.read_bytes, bytes, "buffered pipeline needs no new I/O");
            }
        }
    }

    #[test]
    fn read_and_write_share_a_32k_budget_and_interruptions_are_bounded() {
        let now = Instant::now();
        let config = HttpConfig::default();
        let mut handler = TestHandler::new();
        handler.body_size = Some(65536);
        let mut state = State::new(now);
        let mut input =
            b"POST / HTTP/1.1\r\nHost: example.test\r\nContent-Length: 60000\r\n\r\n".to_vec();
        input.extend(vec![b'x'; 60000]);
        let mut io = ScriptedIo::new(&input);
        for _ in 0..10 {
            let before = io.read_bytes + io.output.len();
            assert!(tick(&mut state, &mut io, &config, &handler, false, now).alive);
            assert!(io.read_bytes + io.output.len() - before <= IO_BUDGET);
            assert!(
                state.input.len()
                    <= max_request_bytes(ParseLimits {
                        max_header_bytes: config.max_header_bytes,
                        max_body_bytes: config.max_body_bytes,
                    }) + READ_CHUNK
            );
            if handler.count() == 1 && state.output.is_empty() {
                break;
            }
        }
        assert_eq!(handler.count(), 1);
        assert!(state.output.is_empty());
        let mut state = State::new(now);
        let mut io = ScriptedIo::new(&request("/"));
        io.read_interrupts = usize::MAX;
        assert!(tick(&mut state, &mut io, &config, &handler, false, now).alive);
        assert_eq!(io.read_calls, IO_ATTEMPT_BUDGET);
        assert!(
            state.yielded,
            "interruptions must not lose the continuation"
        );
        assert_eq!(io.read_bytes, 0);
        io.read_interrupts = 0;
        io.write_interrupts = usize::MAX;
        assert!(tick(&mut state, &mut io, &config, &handler, false, now).alive);
        assert!(io.write_calls < IO_ATTEMPT_BUDGET);
        assert!(!state.output.is_empty());
    }

    #[test]
    fn access_record_retains_only_fields_used_by_template() {
        use aeg_maia::{config::Config, logging::Logger, module::Registry};

        let mut registry = Registry::new();
        crate::register(&mut registry).unwrap();
        let target = format!("/?{}", "q".repeat(8192));
        for (format, host, method, uri, url) in [
            (
                "{http_status} {{uri}} {{request_url}}",
                false,
                false,
                false,
                false,
            ),
            ("{http_host} {http_method}", true, true, false, false),
            ("{uri:<10}", false, false, true, false),
            ("{path}", false, false, true, false),
            ("{request_url}", false, false, false, true),
            ("{request_time}", false, false, false, false),
            ("{upstream_response_time}", false, false, false, false),
        ] {
            let mut config = Config::default();
            config.logging.format = format.into();
            let variables = registry.validate_with_variables(&config).unwrap();
            let logger = Logger::open_with_variables(&config.logging, variables).unwrap();
            let now = Instant::now();
            let mut state = State::new(now);
            state.access_fields = AccessFields::for_logger(&logger);
            let mut io = ScriptedIo::new(&request(&target));
            let result = tick(
                &mut state,
                &mut io,
                &HttpConfig::default(),
                &TestHandler::new(),
                false,
                now,
            );
            assert_eq!(result.logs.len(), 1);
            let access = &result.logs[0];
            assert_eq!(access.uri.as_deref(), uri.then_some("/"), "{format}");
            assert_eq!(
                access.request_url.as_deref(),
                url.then_some("http://example.test/"),
                "{format}"
            );
            assert_eq!(access.http_host.is_some(), host, "{format}");
            assert_eq!(access.method.is_some(), method, "{format}");
            assert_eq!(access.request_time.is_some(), format == "{request_time}");
            assert!(access.upstream_response_time.is_none());
        }
    }

    #[test]
    fn logging_query_is_opt_in_and_path_remains_query_free() {
        use aeg_maia::{config::Config, module::Registry};

        let mut registry = Registry::new();
        crate::register(&mut registry).unwrap();
        let variables = registry
            .validate_with_variables(&Config::default())
            .unwrap();
        let table = "access_log_include_query = true".parse().unwrap();
        let config = HttpConfig::parse(Some(&table)).unwrap();
        let now = Instant::now();
        let mut state = State::new(now);
        let mut io = ScriptedIo::new(&request("/%61?x=1?more"));
        let result = tick(
            &mut state,
            &mut io,
            &config,
            &TestHandler::new(),
            false,
            now,
        );
        let log = &result.logs[0];
        assert_eq!(variables.resolve("path", log).unwrap().unwrap(), "/%61");
        assert_eq!(log.uri.as_deref(), Some("/%61?x=1?more"));
        assert_eq!(
            log.request_url.as_deref(),
            Some("http://example.test/%61?x=1?more")
        );
    }

    #[test]
    fn malformed_input_closes_safely_without_fabricated_access_metadata() {
        let now = Instant::now();
        let config = HttpConfig::default();
        for (input, parsed_head) in [
            (
                "GET / HTTP/1.1\r\nHost: x\r\nContent-Length: a\r\n\r\n",
                false,
            ),
            (
                "GET / HTTP/1.1\r\nHost: x\r\nContent-Length: 1\r\nContent-Length: 2\r\n\r\n",
                false,
            ),
            (
                "GET /?private=secret HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\nZ\r\n",
                true,
            ),
        ] {
            let handler = TestHandler::new();
            let mut state = State::new(now);
            let mut io = ScriptedIo::new(input.as_bytes());
            let result = tick(&mut state, &mut io, &config, &handler, false, now);
            assert!(!result.alive);
            assert_eq!(result.logs.len(), 1);
            let access = &result.logs[0];
            if parsed_head {
                // Only the chunk framing failed. The parsed head is valid,
                // and query redaction must apply to the error log as usual.
                assert_eq!(access.http_host.as_deref(), Some("x"));
                assert_eq!(access.method.as_deref(), Some("GET"));
                assert_eq!(access.uri.as_deref(), Some("/"));
                assert_eq!(access.request_url.as_deref(), Some("http://x/"));
            } else {
                assert!(
                    access.http_host.is_none() && access.uri.is_none() && access.method.is_none()
                );
                assert!(access.request_url.is_none());
            }
            assert!(access.tls.is_none());
            assert_eq!(handler.count(), 0);
            assert!(text(&io).starts_with("HTTP/1.1 "));
            assert!(text(&io).to_ascii_lowercase().contains("connection: close"));
            assert!(!tick(&mut state, &mut io, &config, &handler, false, now).alive);
        }
    }

    #[test]
    fn invalid_business_response_is_500_with_real_request_log_and_head_semantics() {
        let now = Instant::now();
        let config = HttpConfig::default();
        let mut handler = TestHandler::new();
        handler.invalid = true;
        let mut state = State::new(now);
        let mut io = ScriptedIo::new(b"HEAD / HTTP/1.1\r\nHost: example.test\r\n\r\n");
        let result = tick(&mut state, &mut io, &config, &handler, false, now);
        assert!(!result.alive);
        assert_eq!(result.logs.len(), 1);
        assert_eq!(result.logs[0].status, 500);
        assert_eq!(result.logs[0].http_host.as_deref(), Some("example.test"));
        assert_eq!(result.logs[0].method.as_deref(), Some("HEAD"));
        assert!(text(&io).starts_with("HTTP/1.1 500"));
        assert!(text(&io).ends_with("\r\n\r\n"));
        assert!(!text(&io).contains("Bad\r\nHeader"));
        assert!(text(&io).contains("transport-id"));
    }

    #[test]
    fn eof_and_socket_errors_do_not_discard_a_complete_response_body() {
        let now = Instant::now();
        let config = HttpConfig::default();
        let handler = TestHandler::new();
        let mut state = State::new(now);
        let mut io = ScriptedIo::new(&request("/body"));
        io.eof = true;
        assert!(!tick(&mut state, &mut io, &config, &handler, false, now).alive);
        assert!(text(&io).ends_with("/body"));
        assert_eq!(handler.count(), 1);
        let mut state = State::new(now);
        let mut io = ScriptedIo::new(b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 5\r\n\r\nx");
        io.eof = true;
        assert!(!tick(&mut state, &mut io, &config, &handler, false, now).alive);
        assert!(text(&io).starts_with("HTTP/1.1 400"));
        let mut state = State::new(now);
        let mut io = ScriptedIo::new(b"");
        io.eof = true;
        assert!(!tick(&mut state, &mut io, &config, &handler, false, now).alive);
        assert!(io.output.is_empty());
        for failure in 0..3 {
            let mut state = State::new(now);
            let mut io = ScriptedIo::new(&request("/"));
            io.zero_write = failure == 0;
            io.fail_write = failure == 1;
            io.fail_read = failure == 2;
            assert!(!tick(&mut state, &mut io, &config, &handler, false, now).alive);
        }
    }

    #[test]
    fn draining_drops_idle_and_finishes_only_one_partial_request() {
        let now = Instant::now();
        let config = HttpConfig::default();
        let handler = TestHandler::new();
        let mut state = State::new(now);
        let mut io = ScriptedIo::new(b"");
        assert!(!tick(&mut state, &mut io, &config, &handler, true, now).alive);
        assert_eq!(io.read_calls, 1);
        assert_eq!(handler.count(), 0);
        let mut state = State::new(now);
        let mut io = ScriptedIo::new(b"GET /partial HTTP/1.1\r\nHost: ex");
        assert!(tick(&mut state, &mut io, &config, &handler, false, now).alive);
        io.input.extend(b"ample.test\r\n\r\n");
        io.input.extend(request("/never-dispatched"));
        let result = tick(&mut state, &mut io, &config, &handler, true, now);
        assert!(!result.alive);
        assert_eq!(result.logs.len(), 1);
        assert_eq!(handler.count(), 1);
        assert!(text(&io).ends_with("/partial"));
        assert!(text(&io).to_ascii_lowercase().contains("connection: close"));
        assert!(!text(&io).contains("/never-dispatched"));
    }

    #[cfg(windows)]
    #[test]
    fn drain_handles_a_keep_alive_request_in_transit_only_once() {
        let now = Instant::now();
        let config = HttpConfig::default();
        for follow_up in [false, true] {
            let handler = TestHandler::new();
            let mut state = State::new(now);
            let mut io = ScriptedIo::new(&request("/first"));
            assert!(tick(&mut state, &mut io, &config, &handler, false, now).alive);
            let drain = |state: &mut State, io: &mut ScriptedIo, ms| {
                tick(
                    state,
                    io,
                    &config,
                    &handler,
                    true,
                    now + Duration::from_millis(ms),
                )
                .alive
            };
            assert!(drain(&mut state, &mut io, 1));
            assert!(drain(&mut state, &mut io, 12));
            assert_eq!(
                state.deadline(&config),
                Some(now + Duration::from_millis(50))
            );
            if follow_up {
                io.input.extend(request("/last"));
                io.input.extend(request("/never"));
                assert!(!drain(&mut state, &mut io, 20));
                assert!(text(&io).ends_with("/last"));
                assert!(text(&io).contains("Connection: close"));
                assert_eq!(handler.count(), 2);
            } else {
                assert!(!drain(&mut state, &mut io, 50));
                assert_eq!(handler.count(), 1);
            }
        }
    }

    #[test]
    fn draining_probes_kernel_pending_bytes_before_deciding_it_is_idle() {
        let now = Instant::now();
        let config = HttpConfig::default();
        let handler = TestHandler::new();
        let mut state = State::new(now);
        let mut io = ScriptedIo::new(&[request("/already-arrived"), request("/never")].concat());
        let result = tick(&mut state, &mut io, &config, &handler, true, now);
        assert!(!result.alive);
        assert_eq!(result.logs.len(), 1);
        assert_eq!(handler.count(), 1);
        assert!(text(&io).ends_with("/already-arrived"));
        assert!(!text(&io).contains("/never"));
        let mut state = State::new(now);
        let mut io = ScriptedIo::new(b"GET /partial HTTP/1.1\r\nHost:");
        assert!(tick(&mut state, &mut io, &config, &handler, true, now).alive);
        io.input.extend(b" example.test\r\n\r\n");
        assert!(!tick(&mut state, &mut io, &config, &handler, true, now).alive);
        assert!(text(&io).ends_with("/partial"));
    }

    #[test]
    fn draining_an_inflight_response_does_not_dispatch_its_pipeline() {
        let now = Instant::now();
        let config = HttpConfig::default();
        let handler = TestHandler::new();
        let mut state = State::new(now);
        let mut io = ScriptedIo::new(&[request("/first"), request("/never")].concat());
        io.write_allowance = 1;
        assert!(tick(&mut state, &mut io, &config, &handler, false, now).alive);
        io.write_allowance = usize::MAX;
        assert!(!tick(&mut state, &mut io, &config, &handler, true, now).alive);
        assert_eq!(handler.count(), 1);
        assert!(text(&io).ends_with("/first"));
    }

    #[test]
    fn keep_alive_switch_and_request_cap_stop_buffered_pipelines() {
        let now = Instant::now();
        for (enabled, cap, expected) in [(false, 0, 1), (true, 2, 2), (true, 5, 5)] {
            let config = HttpConfig {
                keep_alive: enabled,
                keep_alive_max_requests: cap,
                ..HttpConfig::default()
            };
            let handler = TestHandler::new();
            let mut state = State::new(now);
            let input = request("/").repeat(10);
            let mut io = ScriptedIo::new(&input);
            let mut alive = true;
            for _ in 0..10 {
                alive = tick(&mut state, &mut io, &config, &handler, false, now).alive;
                if !alive {
                    break;
                }
            }
            assert!(!alive);
            assert_eq!(handler.count(), expected);
            assert_eq!(state.requests_handled, expected);
            assert_eq!(text(&io).matches("HTTP/1.1 200").count(), expected);
            assert_eq!(text(&io).matches("Connection: close").count(), 1);
        }
        let config = HttpConfig {
            keep_alive: false,
            ..HttpConfig::default()
        };
        let handler = TestHandler::new();
        let mut state = State::new(now);
        let wire = b"GET / HTTP/1.0\r\nConnection: keep-alive\r\n\r\n".repeat(2);
        let mut io = ScriptedIo::new(&wire);
        assert!(!tick(&mut state, &mut io, &config, &handler, false, now).alive);
        assert_eq!(handler.count(), 1);
        assert!(text(&io).contains("Connection: close\r\n"));
    }

    #[test]
    fn keep_alive_timeout_only_applies_between_completed_exchanges() {
        let now = Instant::now();
        let config = HttpConfig {
            idle_timeout_ms: 1000,
            keep_alive_timeout_ms: Some(10),
            ..HttpConfig::default()
        };
        let handler = TestHandler::new();
        let mut state = State::new(now);
        let mut io = ScriptedIo::new(&request("/"));
        assert!(tick(&mut state, &mut io, &config, &handler, false, now).alive);
        assert!(state.output.is_empty());
        assert!(
            tick(
                &mut state,
                &mut io,
                &config,
                &handler,
                false,
                now + Duration::from_millis(9)
            )
            .alive
        );
        assert!(
            !tick(
                &mut state,
                &mut io,
                &config,
                &handler,
                false,
                now + Duration::from_millis(10)
            )
            .alive
        );

        let mut state = State::new(now);
        let mut io = ScriptedIo::new(&request("/"));
        assert!(tick(&mut state, &mut io, &config, &handler, false, now).alive);
        io.input
            .extend(b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 2\r\n\r\na");
        assert!(
            tick(
                &mut state,
                &mut io,
                &config,
                &handler,
                false,
                now + Duration::from_millis(5)
            )
            .alive
        );
        assert!(
            tick(
                &mut state,
                &mut io,
                &config,
                &handler,
                false,
                now + Duration::from_millis(20)
            )
            .alive
        );
        assert!(
            !tick(
                &mut state,
                &mut io,
                &config,
                &handler,
                false,
                now + Duration::from_millis(1005)
            )
            .alive
        );

        // A longer keep-alive timeout must not be capped by the in-flight timeout.
        let config = HttpConfig {
            idle_timeout_ms: 10,
            keep_alive_timeout_ms: Some(100),
            ..HttpConfig::default()
        };
        let mut state = State::new(now);
        let mut io = ScriptedIo::new(&request("/"));
        assert!(tick(&mut state, &mut io, &config, &handler, false, now).alive);
        assert!(
            tick(
                &mut state,
                &mut io,
                &config,
                &handler,
                false,
                now + Duration::from_millis(99)
            )
            .alive
        );
        assert!(
            !tick(
                &mut state,
                &mut io,
                &config,
                &handler,
                false,
                now + Duration::from_millis(100)
            )
            .alive
        );
    }

    #[test]
    fn chunked_request_decodes_before_dispatch_and_keeps_pipeline_boundary() {
        let now = Instant::now();
        let config = HttpConfig::default();
        let handler = TestHandler::new();
        let mut state = State::new(now);
        let mut io = ScriptedIo::new(b"POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n1;ext=ok\r\na\r\n2\r\nbc\r\n0\r\nX-Checksum: yes\r\n\r\nGET /next HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n");
        io.read_quantum = 1;
        let mut alive = true;
        for _ in 0..20 {
            alive = tick(&mut state, &mut io, &config, &handler, false, now).alive;
            if !alive {
                break;
            }
        }
        assert!(!alive);
        assert_eq!(handler.count(), 2);
        assert_eq!(text(&io).matches("HTTP/1.1 200").count(), 2);
        assert!(text(&io).contains("\r\n\r\nabcHTTP/1.1 200"));
        assert!(text(&io).ends_with("/next"));
    }

    #[test]
    fn chunked_response_obeys_partial_writes_and_closes_at_request_cap() {
        let now = Instant::now();
        let config = HttpConfig {
            chunked_response: true,
            keep_alive_max_requests: 1,
            ..HttpConfig::default()
        };
        let mut handler = TestHandler::new();
        handler.body_size = Some(17000);
        let mut state = State::new(now);
        let mut io = ScriptedIo::new(&[request("/"), request("/never")].concat());
        io.write_quantum = 257;
        let mut alive = true;
        for _ in 0..20 {
            alive = tick(&mut state, &mut io, &config, &handler, false, now).alive;
            if !alive {
                break;
            }
        }
        assert!(!alive);
        assert_eq!(handler.count(), 1);
        let wire = text(&io);
        assert!(wire.contains("Transfer-Encoding: chunked\r\n"));
        assert!(!wire.contains("Content-Length:"));
        assert!(wire.contains("Connection: close\r\n"));
        assert!(wire.ends_with("\r\n0\r\n\r\n"));
    }

    #[test]
    fn idle_uses_actual_io_and_handles_huge_timeouts_without_overflow() {
        let now = Instant::now();
        let mut config = HttpConfig {
            idle_timeout_ms: 100,
            ..HttpConfig::default()
        };
        let handler = TestHandler::new();
        let mut state = State::new(now);
        let mut io = ScriptedIo::new(b"GET / HTTP/1.1\r\n");
        assert!(
            tick(
                &mut state,
                &mut io,
                &config,
                &handler,
                false,
                now + Duration::from_millis(50)
            )
            .alive
        );
        assert_eq!(state.last_activity, now + Duration::from_millis(50));
        assert!(
            tick(
                &mut state,
                &mut io,
                &config,
                &handler,
                true,
                now + Duration::from_millis(120)
            )
            .alive
        );
        assert_eq!(state.last_activity, now + Duration::from_millis(50));
        assert!(
            !tick(
                &mut state,
                &mut io,
                &config,
                &handler,
                true,
                now + Duration::from_millis(150)
            )
            .alive
        );
        config.idle_timeout_ms = u64::MAX;
        let mut state = State::new(now);
        assert!(tick(&mut state, &mut io, &config, &handler, false, now).alive);
        let mut state = State::new(now);
        let mut io = ScriptedIo::new(&request("/"));
        io.write_allowance = 0;
        config.idle_timeout_ms = 100;
        assert!(tick(&mut state, &mut io, &config, &handler, false, now).alive);
        io.write_allowance = 1;
        assert!(
            tick(
                &mut state,
                &mut io,
                &config,
                &handler,
                false,
                now + Duration::from_millis(99)
            )
            .alive
        );
        assert_eq!(state.last_activity, now + Duration::from_millis(99));
        assert!(
            tick(
                &mut state,
                &mut io,
                &config,
                &handler,
                false,
                now + Duration::from_millis(150)
            )
            .alive
        );
        assert!(
            !tick(
                &mut state,
                &mut io,
                &config,
                &handler,
                false,
                now + Duration::from_millis(199)
            )
            .alive
        );
    }

    #[test]
    fn slow_receiver_never_grows_an_unbounded_input_or_response_queue() {
        let now = Instant::now();
        let config = HttpConfig {
            max_header_bytes: 128,
            max_body_bytes: 0,
            access_log: false,
            ..HttpConfig::default()
        };
        let mut handler = TestHandler::new();
        handler.body_size = Some(65536);
        let mut state = State::new(now);
        let mut io = ScriptedIo::new(&request("/").repeat(20000));
        io.write_allowance = 0;
        for _ in 0..100 {
            let result = tick(&mut state, &mut io, &config, &handler, false, now);
            assert!(result.alive && result.logs.is_empty());
            assert!(
                state.input.len() <= config.max_header_bytes + config.max_body_bytes + READ_CHUNK
            );
            assert!(
                state.input.capacity()
                    <= config.max_header_bytes + config.max_body_bytes + READ_CHUNK
            );
            assert!(state.output.len() <= 65536 + 2048);
            assert_eq!(handler.count(), 1);
            assert_eq!(io.read_calls, 1);
        }
        assert!(io.input.len() > 500_000);
    }

    #[test]
    fn http10_keepalive_and_head_are_negotiated_from_the_parsed_request() {
        let now = Instant::now();
        let config = HttpConfig::default();
        let handler = TestHandler::new();
        let mut state = State::new(now);
        let mut io = ScriptedIo::new(
            b"HEAD /first HTTP/1.0\r\nConnection: keep-alive\r\n\r\nGET /last HTTP/1.0\r\n\r\n",
        );
        let result = tick(&mut state, &mut io, &config, &handler, false, now);
        assert!(!result.alive);
        assert_eq!(result.logs.len(), 2);
        let output = text(&io);
        assert_eq!(output.matches("HTTP/1.0 200").count(), 2);
        assert!(
            output
                .to_ascii_lowercase()
                .contains("connection: keep-alive")
        );
        assert!(!output.contains("/first"));
        assert!(output.ends_with("/last"));
    }

    #[test]
    fn loopback_invalid_handler_response_preserves_head_and_protocol() {
        for version in ["1.0", "1.1"] {
            for method in ["GET", "HEAD"] {
                let listener = TcpListener::bind("127.0.0.1:0").unwrap();
                let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
                let (mut stream, _) = listener.accept().unwrap();
                stream.set_nonblocking(true).unwrap();
                client
                    .set_read_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                client
                    .write_all(
                        format!("{method} / HTTP/{version}\r\nHost: example.test\r\n\r\n")
                            .as_bytes(),
                    )
                    .unwrap();
                let mut state = State::new(Instant::now());
                let config = HttpConfig::default();
                let mut handler = TestHandler::new();
                handler.invalid = true;
                let deadline = Instant::now() + Duration::from_secs(5);
                loop {
                    let result = state.tick(
                        &mut stream,
                        &config,
                        &handler,
                        false,
                        &mut |_| Some("loopback-id".into()),
                        Instant::now(),
                    );
                    if !result.alive {
                        assert_eq!(result.logs.len(), 1);
                        assert_eq!(result.logs[0].status, 500);
                        break;
                    }
                    assert!(
                        Instant::now() < deadline,
                        "invalid handler response timed out"
                    );
                    std::thread::yield_now();
                }
                drop(stream);
                let mut output = String::new();
                client.read_to_string(&mut output).unwrap();
                assert!(output.starts_with(&format!("HTTP/{version} 500 ")));
                assert!(output.contains("Content-Length: 22\r\n"));
                let (_, body) = output.split_once("\r\n\r\n").unwrap();
                assert_eq!(
                    body,
                    if method == "HEAD" {
                        ""
                    } else {
                        "Internal server error\n"
                    }
                );
                assert_eq!(handler.count(), 1);
            }
        }
    }

    #[test]
    fn loopback_fragmentation_and_half_close_still_deliver_the_body() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (stream, _) = listener.accept().unwrap();
        stream.set_nonblocking(true).unwrap();
        // Exercise the transport over real I/O without constructing a core-only
        // accepted-connection capability from outside the core crate.
        let mut state = State::new(Instant::now());
        let mut stream = Some(stream);
        let config = HttpConfig::default();
        let handler = TestHandler::new();
        let first = b"POST /loopback HTTP/1.1\r\nHost: example.test\r\nContent-Length: 5\r\n\r\nhe";
        client.write_all(first).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while state.input.len() < first.len() {
            let result = state.tick(
                stream.as_mut().unwrap(),
                &config,
                &handler,
                false,
                &mut |_| Some("loopback-id".into()),
                Instant::now(),
            );
            assert!(result.alive && result.logs.is_empty());
            assert!(
                Instant::now() < deadline,
                "loopback fragment did not arrive"
            );
            std::thread::yield_now();
        }
        client.write_all(b"llo").unwrap();
        client.shutdown(Shutdown::Write).unwrap();
        client.set_nonblocking(true).unwrap();
        let mut received = Vec::new();
        let mut logs = Vec::new();
        let mut eof = false;
        while !eof {
            if let Some(current) = stream.as_mut() {
                let result = state.tick(
                    current,
                    &config,
                    &handler,
                    false,
                    &mut |_| Some("loopback-id".into()),
                    Instant::now(),
                );
                logs.extend(result.logs);
                if !result.alive {
                    stream.take();
                }
            }
            let mut buffer = [0; 1024];
            match client.read(&mut buffer) {
                Ok(0) => eof = true,
                Ok(count) => received.extend_from_slice(&buffer[..count]),
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                    ) => {}
                Err(error) => panic!("loopback response read failed: {error}"),
            }
            assert!(Instant::now() < deadline, "loopback response timed out");
            std::thread::yield_now();
        }
        assert!(stream.is_none());
        assert_eq!(handler.count(), 1);
        assert_eq!(logs.len(), 1);
        assert_eq!(logs[0].request_id, "loopback-id");
        assert!(received.ends_with(b"\r\n\r\nhello"));
    }
}
