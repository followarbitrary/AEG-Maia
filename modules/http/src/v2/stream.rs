//! One independently cancellable HTTP/2 exchange. DATA remains within the
//! connection receive window until the handler consumes it.

use super::{CHUNK, Fields, Turn, frame, hpack, message};
use crate::admission::Lease;
use crate::scheduler::{BodyRead, WriteProgress, rate_deadline};
use crate::types::{MAX_BUFFERED_BODY_BYTES, MAX_RESPONSE_BODY_BYTES};
use crate::{
    AccessLog, BodyMode, ExchangePoll, HttpConfig, HttpContext, Reply, StreamResponse, request_id,
};
use std::collections::VecDeque;
use std::io::{Cursor, Read};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::task::Poll;
use std::time::{Duration, Instant};

pub(super) enum Outcome {
    Pending,
    Progress,
    Finished,
    Reset(u32),
}

pub(super) struct Stream {
    pub(super) id: u32,
    pub(super) lease: Lease,
    pub(super) window: i64,
    pub(super) ended: bool,
    phase: Phase,
}

enum Phase {
    Request(Box<Incoming>),
    Response(Outgoing),
}

struct Incoming {
    // A rejected head may wait behind other streams with no buffer budget.
    // Keep just the generated ID inline if the head cannot be parsed or kept.
    context: Result<HttpContext, [u8; request_id::ID_BYTES]>,
    head_bytes: usize,
    mode: BodyMode,
    error: Option<u16>,
    expected: Option<usize>,
    received: usize,
    partial: usize,
    data: VecDeque<u8>,
    complete: bool,
    started: Instant,
    last_progress: Instant,
    rate_start: Instant,
    paused: Option<Instant>,
    wake_at: Option<Instant>,
}

#[derive(Default)]
struct Source {
    asynchronous: bool,
    progress: WriteProgress,
    buffered: usize,
    timeout: Option<Arc<AtomicBool>>,
}

struct Outgoing {
    reader: Box<dyn Read + Send>,
    remaining: Option<u64>,
    pending: Vec<u8>,
    offset: usize,
    source: Source,
    started: Instant,
    last_progress: Instant,
    sent: u64,
}

type Final = (StreamResponse, Source);

fn read_limit(remaining: Option<u64>) -> usize {
    remaining.unwrap_or(CHUNK as u64).min(CHUNK as u64) as usize
}

impl Stream {
    pub(super) fn new(
        id: u32,
        fields: Option<Fields>,
        end: bool,
        started: Instant,
        window: i64,
        mut lease: Lease,
        turn: &Turn<'_>,
    ) -> Result<Self, u32> {
        let decoded = fields
            .ok_or(431u16)
            .and_then(|fields| message::request(fields, turn.tls.is_some(), turn.config));
        if matches!(decoded, Err(message::PROTOCOL_ERROR)) {
            return Err(frame::PROTOCOL_ERROR);
        }
        let sample = decoded
            .as_ref()
            .map_or(&[][..], |(r, _)| r.path().as_bytes());
        let request_id = request_id::generate(sample).ok_or(frame::INTERNAL_ERROR)?;
        let inline_id = |id: &str| id.as_bytes().try_into().expect("fixed-length request ID");
        let (context, expected, error) = match decoded {
            Ok((_, Some(n))) if end && n != 0 => return Err(frame::PROTOCOL_ERROR),
            Ok((request, length)) => (Ok(HttpContext::new(request, request_id)), length, None),
            Err(status) => (Err(inline_id(&request_id)), None, Some(status)),
        };
        let mut incoming = Incoming {
            context,
            head_bytes: 0,
            mode: BodyMode::Buffer,
            error,
            expected,
            received: 0,
            partial: 0,
            data: VecDeque::new(),
            complete: end,
            started,
            last_progress: turn.now,
            rate_start: turn.rate_now,
            paused: None,
            wake_at: None,
        };
        if incoming.error.is_none() {
            incoming.error = incoming.begin(&mut lease, turn).err();
        }
        if incoming.error.is_some() {
            // An early rejection can wait behind another stream's output.
            // Release any exchange and keep log fields only if they fit.
            incoming.mode = BodyMode::Discard;
            if let Ok(ctx) = &mut incoming.context {
                ctx.clear_upload();
                if !lease.retain(incoming.head_bytes) {
                    incoming.context = Err(inline_id(&ctx.request_id));
                    incoming.head_bytes = 0;
                }
            }
        }
        Ok(Self {
            id,
            lease,
            window,
            ended: end,
            phase: Phase::Request(Box::new(incoming)),
        })
    }

    pub(super) fn queued(&self) -> usize {
        match &self.phase {
            Phase::Request(input) => input.data.len(),
            Phase::Response(_) => 0,
        }
    }

    pub(super) fn partial_data(&mut self, bytes: usize, now: Instant) {
        if self.ended {
            // DATA after END_STREAM cannot refresh a pending response.
            return;
        }
        if let Phase::Request(input) = &mut self.phase {
            if bytes > input.partial {
                input.partial = bytes;
                input.last_progress = now;
            }
        }
    }

    pub(super) fn data(&mut self, bytes: &[u8], end: bool, turn: &Turn<'_>) -> Result<(), u32> {
        if self.ended {
            return Err(frame::STREAM_CLOSED);
        }
        self.ended = end;
        let Phase::Request(input) = &mut self.phase else {
            // The handler has already issued an early final response.
            return Ok(());
        };
        input.partial = 0;
        if input.error.is_some() {
            return Ok(());
        }
        let len = input
            .received
            .saturating_add(input.data.len())
            .saturating_add(bytes.len());
        if input.expected.is_some_and(|n| len > n || (end && len != n)) {
            return Err(frame::PROTOCOL_ERROR);
        }
        if len > turn.config.max_body_bytes
            || (matches!(input.mode, BodyMode::Buffer) && len > MAX_BUFFERED_BODY_BYTES)
        {
            input.error = Some(413);
        } else if !bytes.is_empty() {
            let queued = input.data.len();
            let capacity = input.data.capacity();
            input.data.extend(bytes);
            if input.data.capacity() != capacity && input.charge(&mut self.lease).is_err() {
                // Return this frame's credit without discarding earlier frames
                // that are still accounted for until the error response.
                input.data.truncate(queued);
                input.data.shrink_to(capacity);
                input.error = Some(503);
            }
            input.last_progress = turn.now;
        }
        Ok(())
    }

    pub(super) fn trailers(&mut self, fields: Option<Fields>, turn: &Turn<'_>) -> Result<(), u32> {
        self.data(&[], true, turn)?;
        if let Phase::Request(input) = &mut self.phase {
            if let Ok(request) = input.context.as_ref() {
                match fields
                    .ok_or(431u16)
                    .and_then(|fields| message::trailers(fields, request, turn.config))
                {
                    Err(message::PROTOCOL_ERROR) => return Err(frame::PROTOCOL_ERROR),
                    Err(status) => input.error = Some(status),
                    Ok(()) => {}
                }
            }
        }
        Ok(())
    }

    pub(super) fn deadline(&self, config: &HttpConfig) -> Instant {
        let end = self.timeout_deadline(config);
        match &self.phase {
            Phase::Request(input) => input.wake_at.map_or(end, |wake| wake.min(end)),
            Phase::Response(_) => end,
        }
    }

    pub(super) fn timeout_deadline(&self, config: &HttpConfig) -> Instant {
        match &self.phase {
            Phase::Request(input) => input.deadline(config),
            Phase::Response(output) => output.deadline(config),
        }
    }

    pub(super) fn rate_deadline(&self, config: &HttpConfig) -> Option<Instant> {
        match &self.phase {
            Phase::Request(input) => input.rate_deadline(config),
            Phase::Response(_) => None,
        }
    }

    pub(super) fn wants_window(&self) -> bool {
        matches!(&self.phase, Phase::Response(output)
            if !output.source.progress.waiting()
                && (output.remaining.is_some() || output.offset < output.pending.len()))
    }

    pub(super) fn is_exchange(&self) -> bool {
        matches!(&self.phase, Phase::Request(input) if matches!(input.mode, BodyMode::Exchange(_)))
    }

    pub(super) fn advance(
        &mut self,
        turn: &mut Turn<'_>,
        out: &mut Vec<u8>,
        conn_window: &mut i64,
        encoder: &mut hpack::Encoder,
    ) -> Outcome {
        let capacity = self.window.min(*conn_window).max(0) as usize;
        if let Phase::Request(input) = &mut self.phase {
            let reply = match input.progress(turn, &mut self.lease, self.ended) {
                Ok(Poll::Pending) => return Outcome::Pending,
                Ok(Poll::Ready(None)) => return Outcome::Progress,
                Ok(Poll::Ready(Some(reply))) => Ok(reply),
                Err(status) => Err(status),
            };
            // Commit HPACK state only for the chosen response, after the
            // body lease succeeds and immediately before queuing its frames.
            let (status, headers, body) = input.reply(reply, turn, &mut self.lease);
            let block = encoder.encode(status, &headers);
            frame::headers(out, self.id, body.is_none(), &block);
            let Some((response, source)) = body else {
                return Outcome::Finished;
            };
            // Stay inside the connection's reserved block. A finished
            // stream returns its own read charge before this batch drains.
            let coalesce = turn.coalesce
                && !source.asynchronous
                && response.length.is_some_and(|n| {
                    n <= capacity.min(CHUNK) as u64 && out.len() + 9 + n as usize <= CHUNK
                });
            self.phase = Phase::Response(Outgoing {
                reader: response.reader,
                remaining: response.length,
                pending: Vec::new(),
                offset: 0,
                source,
                started: turn.now,
                last_progress: turn.now,
                sent: 0,
            });
            if !coalesce {
                return Outcome::Progress;
            }
        }
        let Phase::Response(output) = &mut self.phase else {
            unreachable!()
        };
        let before = output.sent;
        let result = output.advance(self.id, turn, out, capacity);
        let sent = (output.sent - before) as i64;
        self.window -= sent;
        *conn_window -= sent;
        result
    }

    pub(super) fn absolute_write_deadline(&self, turn: &Turn<'_>) -> Instant {
        let start = match &self.phase {
            Phase::Response(response) => response.started,
            Phase::Request(_) => turn.now,
        };
        start + Duration::from_millis(turn.config.write_timeout_ms)
    }

    pub(super) fn expects_continue(&self) -> bool {
        matches!(&self.phase, Phase::Request(i) if !self.ended && i.error.is_none() && i.expected != Some(0)
            && i.context.as_ref().is_ok_and(|r| r.header("expect").is_some()))
    }
}

impl Incoming {
    fn begin(&mut self, lease: &mut Lease, turn: &Turn<'_>) -> Result<(), u16> {
        let ctx = self.context.as_mut().expect("decoded request");
        let validation = ctx.admit(
            turn.config,
            Some(lease),
            turn.tls.clone(),
            turn.handler,
            !self.complete,
        );
        // The upload can grow the body but cannot mutate the request head.
        self.head_bytes = ctx.head_bytes();
        validation?;
        if !self.complete
            && turn.now >= self.started + Duration::from_millis(turn.config.body_timeout_ms)
        {
            return Err(408);
        }
        self.charge(lease)?;
        if !self.complete {
            self.mode = self.context.as_mut().unwrap().begin_body(turn.handler)?;
            if matches!(self.mode, BodyMode::Buffer)
                && self.expected.is_some_and(|n| n > MAX_BUFFERED_BODY_BYTES)
            {
                return Err(413);
            }
            self.charge(lease)?;
        }
        Ok(())
    }

    fn charge(&self, lease: &mut Lease) -> Result<(), u16> {
        let bytes = self
            .head_bytes
            .saturating_add(self.context.as_ref().map_or(0, |r| r.body.capacity()))
            .saturating_add(self.data.capacity())
            .saturating_add(match &self.mode {
                BodyMode::Exchange(e) => e.buffered_bytes(),
                _ => 0,
            });
        lease.retain(bytes).then_some(()).ok_or(503)
    }

    fn deadline(&self, config: &HttpConfig) -> Instant {
        if self.complete && matches!(&self.mode, BodyMode::Exchange(e) if e.uses_proxy_timeouts()) {
            return self.last_progress
                + Duration::from_millis(config.effective_proxy_response_timeout_ms());
        }
        let mut end = self.last_progress + Duration::from_millis(config.idle_timeout_ms);
        if !self.complete {
            end = end.min(self.started + Duration::from_millis(config.body_timeout_ms));
        }
        end
    }

    fn rate_deadline(&self, config: &HttpConfig) -> Option<Instant> {
        if self.complete || self.paused.is_some() {
            return None;
        }
        rate_deadline(
            self.rate_start,
            (self.received + self.data.len() + self.partial) as u64,
            config.min_read_bytes_per_sec,
            config.min_read_grace_ms,
        )
    }

    // Ready(None) made bounded progress and needs a continuation. Pending
    // parks on a stream, upstream, or timer notification.
    fn progress(
        &mut self,
        turn: &Turn<'_>,
        lease: &mut Lease,
        ended: bool,
    ) -> Result<Poll<Option<Final>>, u16> {
        if let Some(status) = self.error {
            return Err(status);
        }
        self.wake_at = None;
        if self.deadline(turn.config) <= turn.now
            || self
                .rate_deadline(turn.config)
                .is_some_and(|at| at <= turn.rate_now)
        {
            if self.complete
                || (self.paused.is_some()
                    && turn.now < self.started + Duration::from_millis(turn.config.body_timeout_ms))
            {
                if !turn.write_blocked {
                    if let BodyMode::Exchange(exchange) = &mut self.mode {
                        exchange.upstream_timeout();
                    }
                }
                return Err(504);
            }
            return Err(408);
        }
        if let BodyMode::Exchange(exchange) = &mut self.mode {
            let outcome = exchange.poll(turn.worker, turn.waker, self.complete)?;
            match outcome {
                ExchangePoll::Ready {
                    response,
                    buffered_bytes,
                } => {
                    let source = Source {
                        asynchronous: true,
                        progress: WriteProgress::for_exchange(exchange.as_ref()),
                        buffered: buffered_bytes,
                        timeout: exchange.take_body_timeout(),
                    };
                    return Ok(Poll::Ready(Some((response, source))));
                }
                ExchangePoll::Receive if self.complete => return Err(500),
                ExchangePoll::Receive => {
                    if let Some(start) = self.paused.take() {
                        self.rate_start += turn.rate_now.saturating_duration_since(start);
                        self.last_progress = turn.now;
                    }
                    self.charge(lease)?;
                }
                ExchangePoll::Wait(_) | ExchangePoll::Yield => {
                    self.charge(lease)?;
                    self.paused.get_or_insert(turn.rate_now);
                    if let ExchangePoll::Wait(wake) = outcome {
                        self.wake_at = wake;
                        return Ok(Poll::Pending);
                    }
                    return Ok(Poll::Ready(None));
                }
            }
        }
        if !self.complete {
            if !self.data.is_empty() {
                self.consume(turn.config, lease)?;
                self.last_progress = turn.now;
                return Ok(Poll::Ready(None));
            }
            if !ended {
                return Ok(Poll::Pending);
            }
            self.complete = true;
            self.last_progress = turn.now;
            if matches!(self.mode, BodyMode::Exchange(_)) {
                return Ok(Poll::Ready(None));
            }
        }
        let reply = self
            .context
            .as_mut()
            .unwrap()
            .finish(turn.handler, std::mem::take(&mut self.mode));
        let mut source = Source::default();
        let response = match reply {
            Reply::Pending(exchange) => {
                self.mode = BodyMode::Exchange(exchange);
                self.charge(lease)?;
                return Ok(Poll::Ready(None));
            }
            Reply::Buffered(r) => {
                if r.body.len() > MAX_RESPONSE_BODY_BYTES {
                    return Err(500);
                }
                // A custom handler can retain a second Arc temporarily. The
                // full body stays live in the cursor until this stream ends.
                source.buffered = r.body.len();
                StreamResponse::new(
                    r.status,
                    r.headers,
                    Some(r.body.len() as u64),
                    Cursor::new(r.body),
                )
            }
            Reply::Stream(response) => response,
        };
        Ok(Poll::Ready(Some((response, source))))
    }

    fn consume(&mut self, config: &HttpConfig, lease: &mut Lease) -> Result<(), u16> {
        let (front, _) = self.data.as_slices();
        let chunk = &front[..CHUNK.min(front.len())];
        match &mut self.mode {
            BodyMode::Discard => {}
            BodyMode::Stream(sink) => sink.chunk(chunk)?,
            BodyMode::Exchange(exchange) => exchange.chunk(chunk)?,
            BodyMode::Buffer => {
                let request = &mut self.context.as_mut().unwrap().request;
                let len = self.received + chunk.len();
                if len > MAX_BUFFERED_BODY_BYTES {
                    return Err(413);
                }
                let available = lease
                    .buffer_limit()
                    .saturating_sub(self.head_bytes)
                    .saturating_sub(self.data.len() - chunk.len());
                if len > available {
                    return Err(503);
                }
                if len > request.body.capacity() {
                    let target = (2 * request.body.capacity())
                        .max(len)
                        .min(available)
                        .min(MAX_BUFFERED_BODY_BYTES)
                        .min(config.max_body_bytes);
                    request
                        .body
                        .try_reserve_exact(target - self.received)
                        .map_err(|_| 503u16)?;
                }
                request.body.extend_from_slice(chunk);
            }
        }
        self.received += chunk.len();
        self.data.drain(..chunk.len());
        if self.data.is_empty() {
            self.data = VecDeque::new();
        } else if self.data.capacity() > 2 * self.data.len() {
            self.data.shrink_to_fit();
        }
        if self.charge(lease).is_err() {
            self.data.shrink_to_fit();
            self.charge(lease)?;
        }
        Ok(())
    }

    fn reply(
        &mut self,
        reply: Result<Final, u16>,
        turn: &mut Turn<'_>,
        lease: &mut Lease,
    ) -> (u16, Vec<crate::Header>, Option<Final>) {
        let (id, head) = match &self.context {
            Ok(ctx) => (ctx.request_id.as_str(), ctx.method == "HEAD"),
            Err(id) => (std::str::from_utf8(id).expect("hex request ID"), false),
        };
        let result = reply.and_then(|(mut response, source)| {
            let (headers, body) = crate::fields::response(
                response.status,
                std::mem::take(&mut response.headers),
                response.length,
                head,
                id,
            )
            .map_err(|_| if source.asynchronous { 502u16 } else { 500u16 })?;
            let charge = if body {
                source.buffered.saturating_add(read_limit(response.length))
            } else {
                0
            };
            // Encoded fields move to the connection's wire buffer this turn.
            if !lease.retain(charge) {
                return Err(503);
            }
            Ok((response.status, headers, body.then_some((response, source))))
        });
        let (status, headers, body) = result.unwrap_or_else(|status| {
            let status = if (400..=599).contains(&status) {
                status
            } else {
                500
            };
            let (headers, _) = crate::fields::response(status, Vec::new(), Some(0), false, id)
                .expect("validated internal error");
            (status, headers, None)
        });
        if turn.config.access_log {
            let log = match std::mem::replace(&mut self.context, Err([0; request_id::ID_BYTES])) {
                Ok(ctx) => turn
                    .fields
                    .capture(ctx, status, turn.config.access_log_include_query),
                Err(id) => AccessLog::rejected(
                    Some(lease),
                    turn.tls.clone(),
                    String::from_utf8(id.into()).expect("hex request ID"),
                    status,
                ),
            };
            turn.logs.push(log);
        }
        (status, headers, body)
    }
}

impl Outgoing {
    fn deadline(&self, config: &HttpConfig) -> Instant {
        self.source
            .progress
            .deadline(config, self.started, self.sent, Some(self.last_progress))
            .expect("bounded HTTP/2 response timeout")
    }

    fn advance(&mut self, id: u32, turn: &Turn<'_>, out: &mut Vec<u8>, capacity: usize) -> Outcome {
        if self.deadline(turn.config) <= turn.now {
            if capacity != 0
                && !turn.write_blocked
                && self
                    .source
                    .progress
                    .source_timed_out(turn.config, self.started, turn.now)
            {
                if let Some(flag) = &self.source.timeout {
                    flag.store(true, Ordering::Release);
                }
            }
            return Outcome::Reset(frame::CANCEL);
        }
        // Unknown lengths need a one-block lookahead to distinguish EOF
        // from an exact window-sized transfer with no credit left.
        if self.offset == self.pending.len() {
            // A previous WouldBlock armed an upstream reader.
            // Let its wake fill one already charged block even if the peer
            // reduced the window in the meantime. Do not start a fresh read.
            if self.remaining.is_some() && capacity == 0 && !self.source.progress.waiting() {
                return Outcome::Pending;
            }
            let limit = read_limit(self.remaining);
            // Match this grant so a one-byte remainder cannot consume the
            // next scheduling turn. Zero credit permits only the lookahead above.
            let size = if capacity == 0 {
                limit
            } else {
                limit.min(capacity)
            };
            if self.pending.capacity() < size {
                // Reserve once. Geometric growth across different window sizes
                // could otherwise exceed the block charged to this stream.
                self.pending.reserve_exact(limit - self.pending.len());
            }
            self.pending.resize(size, 0);
            self.offset = 0;
            match self.source.progress.read_body(
                self.reader.as_mut(),
                &mut self.pending,
                self.remaining.is_some(),
                self.source.asynchronous,
                turn.now,
            ) {
                BodyRead::Eof => {
                    frame::push(out, frame::DATA, frame::END_STREAM, id, &[]);
                    return Outcome::Finished;
                }
                BodyRead::Data(n) => {
                    self.pending.truncate(n);
                    self.last_progress = turn.now;
                }
                BodyRead::Interrupted => {
                    self.pending.clear();
                    return Outcome::Progress;
                }
                BodyRead::Pending => {
                    self.pending.clear();
                    return Outcome::Pending;
                }
                BodyRead::Failed => return Outcome::Reset(frame::INTERNAL_ERROR),
            }
        }
        if capacity == 0 {
            return Outcome::Pending;
        }
        let n = (self.pending.len() - self.offset).min(capacity);
        let end = if let Some(left) = &mut self.remaining {
            *left -= n as u64;
            *left == 0
        } else {
            false
        };
        frame::push(
            out,
            frame::DATA,
            u8::from(end),
            id,
            &self.pending[self.offset..self.offset + n],
        );
        self.offset += n;
        self.sent += n as u64;
        self.last_progress = turn.now;
        if end {
            Outcome::Finished
        } else {
            Outcome::Progress
        }
    }
}

#[cfg(test)]
mod tests;
