//! HTTP/2 prior knowledge and TLS h2. The worker owns each connection.
//! The wire codec, HPACK, flow control and stream dispatch use only std
//! and the existing core transport. No second reactor or executor.

pub(crate) mod client;
mod frame;
mod hpack;
mod limits;
mod message;
mod ready;
mod session;
mod stream;

use crate::admission::Lease;
use crate::scheduler::{TickResult, rate_deadline};
use crate::types::AccessFields;
use crate::{AccessLog, ExchangeContext, Handler, HttpConfig};
use aeg_maia::net::{Connection as Socket, TlsHandshakeInfo};
pub(crate) use frame::PREFACE;
use session::{FrameStatus, Session};
use std::io::{ErrorKind, Read, Write};
use std::sync::Arc;
use std::task::Waker;
use std::time::{Duration, Instant};

type Fields = Vec<crate::fields::Field>;
const CHUNK: usize = 8192;
// Keep up to two full DATA frames, including their nine-byte headers,
// while streams are active. Capacity above CHUNK is charged to the lease.
const REUSE_LIMIT: usize = 2 * (CHUNK + 9);
// Pause producers at the soft limit. Leave room for duplex upload
// credit and control frames until we must also stop socket reads.
const OUTPUT_HIGH_WATER: usize = 2 * CHUNK;
const IO_BUDGET: usize = 32 * 1024;
const FRAME_BUDGET: usize = 64;
const STREAM_BUDGET: usize = 8;

fn connection_reserve() -> usize {
    // Charge actual retained input, header fragments and queued DATA
    // separately. Idle peers need no dedicated receive window allocation.
    hpack::TABLES_RESERVE + CHUNK
}

pub(crate) fn minimum_buffer_bytes(config: &HttpConfig) -> usize {
    // Cover the default window. Session::start only advertises larger
    // windows if there is additional headroom beyond this minimum.
    connection_reserve()
        + frame::INITIAL_WINDOW as usize
        + config.max_header_bytes.max(frame::MAX_FRAME)
        + frame::MAX_FRAME
        + 9
        + CHUNK
        + 512
}

struct Turn<'a> {
    now: Instant,
    rate_now: Instant,
    write_blocked: bool,
    coalesce: bool,
    config: &'a HttpConfig,
    handler: &'a dyn Handler,
    worker: &'a ExchangeContext,
    tls: &'a Option<Arc<TlsHandshakeInfo>>,
    fields: AccessFields,
    logs: &'a mut Vec<AccessLog>,
    waker: &'a Waker,
}

pub(crate) struct Connection {
    socket: Socket,
    tls: Option<Arc<TlsHandshakeInfo>>,
    waker: Waker,
    exchanges: Arc<ExchangeContext>,
    fields: AccessFields,
    session: Session,
    io: Transport,
    started: bool,
    close_notify: bool,
}

// TLS and plain TCP read directly into initialized connection-local storage.
// The unparsed suffix moves only when the next read needs space at the end.
#[derive(Default)]
struct Input {
    storage: Vec<u8>,
    start: usize,
    end: usize,
}

impl std::ops::Deref for Input {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        &self.storage[self.start..self.end]
    }
}

impl Input {
    fn capacity(&self) -> usize {
        self.storage.capacity()
    }

    fn trim_excess(&mut self, minimum: usize) {
        self.compact();
        self.storage.truncate(self.end.max(minimum));
        self.storage.shrink_to_fit();
    }

    fn consume(&mut self, n: usize) {
        self.start += n;
        if self.start == self.end {
            self.start = 0;
            self.end = 0;
        }
    }

    fn compact(&mut self) {
        self.storage.copy_within(self.start..self.end, 0);
        self.end -= self.start;
        self.start = 0;
    }

    fn read(&mut self, socket: &mut impl Read, limit: usize) -> std::io::Result<usize> {
        if self.end == self.storage.len() && self.start != 0 {
            self.compact();
        }
        if self.end == self.storage.len() {
            // A complete MAX_FRAME plus header is always parsed before reading.
            let target = if self.end < CHUNK {
                CHUNK
            } else {
                frame::MAX_FRAME + 9
            };
            debug_assert!(self.end < target);
            self.storage.reserve_exact(target - self.end);
            self.storage.resize(target, 0);
        }
        let stop = self.storage.len().min(self.end + limit);
        let n = socket.read(&mut self.storage[self.end..stop])?;
        self.end += n;
        // A mixed listener hands over an exact-sized prefetch, sometimes
        // just the preface. Grow on the first full read so a batch of small
        // frames does not require a syscall per frame. Idle peers stay small.
        if n != 0 && self.end < CHUNK && self.end == self.storage.len() {
            self.storage.reserve_exact(CHUNK - self.end);
            self.storage.resize(CHUNK, 0);
        }
        Ok(n)
    }
}

struct Transport {
    input: Input,
    prefetched: usize,
    preface: bool,
    eof: bool,
    reading: Option<Instant>,
    read_size: u64,
    last_activity: Instant,
    written: usize,
    writing: Option<Instant>,
    sent: u64,
    tls_written: u64,
}

impl Connection {
    pub(crate) fn new(
        socket: Socket,
        now: Instant,
        lease: Lease,
        exchanges: Arc<ExchangeContext>,
        fields: AccessFields,
    ) -> Self {
        Self {
            socket,
            tls: None,
            waker: Waker::noop().clone(),
            exchanges,
            fields,
            session: Session::new(lease),
            io: Transport::new(now),
            started: false,
            close_notify: false,
        }
    }

    pub(crate) fn negotiated(mut self, initial: crate::negotiation::Initial) -> Self {
        self.waker = initial.waker;
        self.tls = initial.tls;
        self.io.reading = initial.started;
        self.io.prefetched = initial.read_this_turn;
        self.io.input.end = initial.input.len();
        self.io.input.storage = initial.input;
        self
    }

    pub(crate) fn watch_io(&mut self, waker: Waker) {
        self.socket.watch_io(waker.clone());
        self.waker = waker;
        // A prior-knowledge peer may wait for our SETTINGS before sending.
        self.waker.wake_by_ref();
    }

    pub(crate) fn deadline(&self, config: &HttpConfig) -> Option<Instant> {
        if !self.started && self.socket.is_handshaking() {
            return None;
        }
        let transport = self.io.deadline(&self.session, config);
        if self.close_notify {
            return transport;
        }
        transport
            .into_iter()
            .chain(self.session.settings_deadline)
            .chain(
                self.session
                    .streams
                    .deadline(self.session.output.len() >= IO_BUDGET),
            )
            .min()
    }

    pub(crate) fn tick_at(
        &mut self,
        config: &HttpConfig,
        handler: &dyn Handler,
        draining: bool,
        now: Instant,
    ) -> TickResult {
        let mut logs = Vec::new();
        if !self.started {
            if self.socket.is_handshaking() || draining {
                return TickResult {
                    alive: !draining,
                    logs,
                };
            }
            if self.tls.is_none() {
                self.tls = self.socket.tls_info().map(Arc::new);
            }
            if self.socket.is_tls()
                && self
                    .tls
                    .as_ref()
                    .and_then(|tls| tls.negotiated_alpn.as_deref())
                    != Some(b"h2")
            {
                return TickResult { alive: false, logs };
            }
            if !self.session.lease.retain(connection_reserve()) {
                return TickResult { alive: false, logs };
            }
            self.io.last_activity = now;
            self.io.tls_written = self.socket.tls_write_progress();
            self.session.start(config, handler, now);
            self.started = true;
        }
        if self.tls.is_some() {
            let written = self.socket.tls_write_progress();
            let delta = written.wrapping_sub(self.io.tls_written);
            if delta != 0 && self.io.writing.is_some() {
                self.io.sent = self.io.sent.saturating_add(delta);
                self.io.last_activity = now;
            }
            self.io.tls_written = written;
        }
        if self
            .io
            .deadline(&self.session, config)
            .is_some_and(|end| now >= end)
        {
            return TickResult { alive: false, logs };
        }
        let mut alive = false;
        if !self.close_notify {
            let mut turn = Turn {
                now,
                rate_now: now,
                write_blocked: false,
                coalesce: false,
                config,
                handler,
                worker: &self.exchanges,
                fields: self.fields,
                tls: &self.tls,
                logs: &mut logs,
                waker: &self.waker,
            };
            alive = self
                .io
                .drive(&mut self.socket, &mut self.session, &mut turn, draining);
            if alive {
                let writing = self.io.writing.is_some();
                let reading =
                    !self.io.eof && !self.session.closing && self.session.output.len() < IO_BUDGET;
                self.socket.set_interest(reading, writing);
            } else if self.tls.is_some() && self.session.output.is_empty() {
                self.socket.send_close_notify();
                self.io.writing = Some(now);
                self.io.last_activity = now;
                self.close_notify = true;
            }
        }
        if self.close_notify {
            alive = matches!(self.socket.flush(), Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted));
        }
        TickResult { alive, logs }
    }
}

impl Transport {
    fn new(now: Instant) -> Self {
        Self {
            input: Input::default(),
            prefetched: 0,
            preface: true,
            eof: false,
            reading: None,
            read_size: 0,
            last_activity: now,
            written: 0,
            writing: None,
            sent: 0,
            tls_written: 0,
        }
    }

    fn deadline(&self, session: &Session, config: &HttpConfig) -> Option<Instant> {
        let mut end = session.drain_until;
        let mut bound = |at: Instant| end = Some(end.map_or(at, |earlier| earlier.min(at)));
        if session.streams.is_empty() || self.writing.is_some() {
            let idle = if session.last != 0 && self.writing.is_none() && self.reading.is_none() {
                config.effective_keep_alive_timeout_ms()
            } else {
                config.idle_timeout_ms
            };
            bound(self.last_activity + Duration::from_millis(idle));
        }
        if let Some(start) = self.writing {
            if let Some(deadline) = session.output_deadline {
                bound(deadline);
            }
            bound(start + Duration::from_millis(config.write_timeout_ms));
            if let Some(rate) = rate_deadline(
                start,
                self.sent,
                config.min_write_bytes_per_sec,
                config.min_write_grace_ms,
            ) {
                bound(rate);
            }
        }
        if let Some(start) = self.reading {
            let partial_data = !self.preface
                && !session.initial_settings
                && !session.in_headers()
                && self.input.len() >= 9
                && self.input[3] == frame::DATA;
            let timeout = if partial_data {
                config.body_timeout_ms
            } else {
                config.header_timeout_ms
            };
            bound(start + Duration::from_millis(timeout));
            if let Some(rate) = rate_deadline(
                start,
                self.read_size.saturating_add(self.input.len() as u64),
                config.min_read_bytes_per_sec,
                config.min_read_grace_ms,
            ) {
                bound(rate);
            }
        }
        end
    }

    fn drive<S: Read + Write>(
        &mut self,
        socket: &mut S,
        session: &mut Session,
        turn: &mut Turn<'_>,
        draining: bool,
    ) -> bool {
        let mut writes = IO_BUDGET;
        // A blocked writer can still receive CANCEL and WINDOW_UPDATE.
        // Backpressure both the codec and handler at bounded high-water marks.
        let blocked = !session.output.is_empty()
            && match self.flush(socket, session, turn, &mut writes) {
                Ok(done) => !done,
                Err(()) => return false,
            };
        if session.closing {
            return blocked;
        }
        if draining {
            session.drain(turn);
        }
        if session
            .settings_deadline
            .is_some_and(|deadline| turn.now >= deadline)
        {
            session.error(frame::SETTINGS_TIMEOUT);
        }
        let mut frames = 0;
        // A CONTINUATION can complete a request started in the previous turn.
        let mut accepted = usize::from(session.in_headers());
        // An idle connection can dispatch a whole batch of short requests
        // before the next TLS flush. Leave room for older streams and control
        // frames when a previous batch is still waiting for progress.
        let accept_budget = if !blocked && !draining && session.streams.is_empty() {
            STREAM_BUDGET
        } else {
            STREAM_BUDGET / 2
        };
        let prefetched = std::mem::take(&mut self.prefetched);
        let mut reads = IO_BUDGET - prefetched;
        let mut calls = FRAME_BUDGET - usize::from(prefetched != 0);
        let mut resume_read = false;
        while !session.closing && !self.eof && session.output.len() < IO_BUDGET {
            let mut offset = 0;
            while offset < self.input.len() && !session.closing {
                if frames == FRAME_BUDGET
                    || accepted == accept_budget
                    || session.output.len() >= IO_BUDGET
                {
                    resume_read = true;
                    break;
                }
                let bytes = &self.input[offset..];
                let started = *self.reading.get_or_insert(turn.now);
                if self.preface {
                    if !bytes.starts_with(&frame::PREFACE[..bytes.len().min(frame::PREFACE.len())])
                    {
                        return false;
                    }
                    if bytes.len() < frame::PREFACE.len() {
                        break;
                    }
                    self.preface = false;
                    offset += frame::PREFACE.len();
                    self.read_size += frame::PREFACE.len() as u64;
                    continue;
                }
                let frame = match frame::parse(bytes) {
                    Ok(Some(frame)) => frame,
                    Ok(None) => {
                        if let Some((id, bytes)) = frame::partial_data(bytes) {
                            session.partial_data(id, bytes, turn);
                        }
                        break;
                    }
                    Err(code) => {
                        session.error(code);
                        break;
                    }
                };
                let len = 9 + frame.payload.len();
                frames += 1;
                accepted += usize::from(frame.kind == frame::HEADERS);
                match session.frame(frame, started, bytes.len(), turn) {
                    Ok(FrameStatus::Consumed) => {}
                    Ok(FrameStatus::Deferred) => {
                        // Earlier CONTINUATION fragments can now occupy
                        // part of the lease previously held by this input.
                        if !session.input_fits(self.input.capacity()) {
                            self.input.consume(offset);
                            offset = 0;
                            self.input.trim_excess(0);
                        }
                        resume_read = true;
                        break;
                    }
                    Err(code) => {
                        offset += len;
                        session.error(code);
                        break;
                    }
                }
                offset += len;
                if session.in_headers() {
                    self.read_size += len as u64;
                } else {
                    self.reading = None;
                    self.read_size = 0;
                }
            }
            self.input.consume(offset);
            if resume_read || session.closing {
                break;
            }
            if reads == 0 || calls == 0 {
                resume_read = true;
                break;
            }
            calls -= 1;
            // Input already limits the read to its initialized storage.
            // Once it has grown, fetch a full DATA frame in one syscall.
            match self.input.read(socket, reads) {
                Ok(0) => {
                    self.eof = true;
                    self.reading = None;
                    session.read_closed();
                }
                Ok(n) => {
                    reads -= n;
                    self.last_activity = turn.now;
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => break,
                Err(e) if e.kind() == ErrorKind::Interrupted => {
                    resume_read = true;
                    break;
                }
                Err(_) => return false,
            }
        }
        if !session.closing {
            session.progress(turn);
        }
        if !blocked {
            session.queue_credit();
        }
        let pending = blocked
            || (!session.output.is_empty()
                && match self.flush(socket, session, turn, &mut writes) {
                    Ok(done) => !done,
                    Err(()) => return false,
                });
        // Buffered control frames still need a turn after we exhaust a read
        // budget, even when ordinary application work is backpressured.
        if !session.closing
            && session.output.len() < IO_BUDGET
            && (resume_read || session.has_work())
        {
            turn.waker.wake_by_ref();
        }
        // Active uploads often fill the next frame on the following turn.
        // Keep their initialized frame buffer while the lease has room.
        if self.input.is_empty()
            && (self.preface || (session.streams.is_empty() && self.input.capacity() > CHUNK))
        {
            self.input = Input::default();
        }
        if !pending && session.closing {
            return false;
        }
        // A peer reset can retire the final stream without another flush.
        if session.output.is_empty()
            && session.streams.is_empty()
            && session.output.capacity() > CHUNK
        {
            session.output = Vec::new();
        }
        let base = connection_reserve() + session.block_capacity();
        let output_extra = session.output.capacity().saturating_sub(CHUNK);
        let table_extra = session.hpack.extra_capacity();
        if session
            .lease
            .retain(base + self.input.capacity() + output_extra + table_extra)
        {
            return true;
        }
        // A fully consumed prefetch is optional when the connection is
        // idle. Never trade the receive buffer for queued output or HPACK
        // growth. Those must fit under the ordinary limits below.
        if !pending
            && session.streams.is_empty()
            && table_extra == 0
            && self.input.is_empty()
            && self.input.capacity() != 0
        {
            self.input = Input::default();
            return session.lease.retain(base + output_extra);
        }
        // Geometric growth can leave substantial slack even in a pending
        // batch. Compact only under pressure and charge the actual capacity.
        let compact_output = output_extra != 0 && session.output.len() < session.output.capacity();
        let compact_input = self.input.len().max(CHUNK) < self.input.capacity();
        if table_extra == 0 && !compact_output && !compact_input {
            return false;
        }
        if compact_input {
            self.input.trim_excess(CHUNK);
        }
        if table_extra != 0 {
            session.hpack.compact();
        }
        if compact_output {
            session.output.shrink_to_fit();
        }
        session.lease.retain(
            base + self.input.capacity()
                + session.output.capacity().saturating_sub(CHUNK)
                + session.hpack.extra_capacity(),
        )
    }

    fn flush<S: Write>(
        &mut self,
        socket: &mut S,
        session: &mut Session,
        turn: &Turn<'_>,
        left: &mut usize,
    ) -> Result<bool, ()> {
        self.writing.get_or_insert(turn.now);
        for _ in 0..64 {
            // A TLS write may only have queued plaintext. Observe delivery
            // of the window update before appending a later write batch.
            let credit = session.credit_needs_flush();
            if self.written == session.output.len() || credit {
                match socket.flush() {
                    Ok(()) => {
                        if credit {
                            session.credit_flushed(turn);
                            if self.written < session.output.len() {
                                continue;
                            }
                        }
                        self.written = 0;
                        self.writing = None;
                        self.sent = 0;
                        session.output_deadline = None;
                        session.output.clear();
                        if session.output.capacity() > REUSE_LIMIT {
                            session.output = Vec::new();
                        }
                        session.flushing.clear();
                        return Ok(true);
                    }
                    Err(e) if e.kind() == ErrorKind::WouldBlock => return Ok(false),
                    Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                    Err(_) => return Err(()),
                }
            }
            if *left == 0 {
                break;
            }
            let end = session.output.len().min(self.written + *left);
            match socket.write(&session.output[self.written..end]) {
                Ok(0) => return Err(()),
                Ok(n) => {
                    self.written += n;
                    session.written(self.written);
                    *left -= n;
                    if turn.tls.is_none() {
                        self.last_activity = turn.now;
                        self.sent = self.sent.saturating_add(n as u64);
                    }
                }
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(e) if e.kind() == ErrorKind::WouldBlock => return Ok(false),
                Err(_) => return Err(()),
            }
        }
        turn.waker.wake_by_ref();
        Ok(false)
    }
}

#[cfg(test)]
mod tests;
