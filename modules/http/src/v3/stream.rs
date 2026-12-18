//! Per-request state. Only validated HEADERS and DATA reach handlers. An
//! upstream wait suspends this stream without suspending the QUIC connection.
use super::Context;
use super::frame::{self, Error, Event};
use super::headers;
use super::{BODY_CHUNK, DATA_PREFIX};
use crate::admission::Lease;
use crate::scheduler::{BodyRead, WriteProgress, rate_deadline};
use crate::types::{MAX_BUFFERED_BODY_BYTES, MAX_RESPONSE_BODY_BYTES};
use crate::{
    AccessLog, BodyMode, ExchangePoll, Handler, Reply, Request, StreamResponse, request_id,
};
use aeg_maia::net::quic::{Input, Output};
use std::io::{self, Cursor};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

pub(crate) struct Stream {
    decoder: frame::RequestStream,
    lease: Lease,
    request: Option<Request>,
    upload_handler: Option<Arc<dyn Handler>>,
    head_bytes: usize,
    id: Option<String>,
    mode: Option<BodyMode>,
    started: Instant,
    body_started: Option<Instant>,
    received: u64,
    complete: bool,
    paused: Option<Instant>,
    writing: Option<Instant>,
    write_progress: WriteProgress,
    sent: u64,
    source: Option<StreamResponse>,
    asynchronous: bool,
    // Inline, so an EOF probe requires no heap reservation or send credit.
    lookahead: Option<u8>,
    source_bytes: usize,
    timeout: Option<Arc<AtomicBool>>,
    pub reset: bool,
}

impl Stream {
    pub fn new(lease: Lease, id: u64, now: Instant) -> Self {
        Self {
            decoder: frame::RequestStream::new(id),
            lease,
            started: now,
            request: None,
            upload_handler: None,
            head_bytes: 0,
            id: None,
            mode: None,
            body_started: None,
            received: 0,
            complete: false,
            paused: None,
            writing: None,
            write_progress: WriteProgress::default(),
            sent: 0,
            source: None,
            asynchronous: false,
            lookahead: None,
            source_bytes: 0,
            timeout: None,
            reset: false,
        }
    }

    fn charge(&mut self) -> Result<(), u16> {
        let exchange = match &self.mode {
            Some(BodyMode::Exchange(e)) => e.buffered_bytes(),
            _ => 0,
        };
        let bytes = self
            .decoder
            .buffered_bytes()
            .saturating_add(self.head_bytes)
            .saturating_add(self.request.as_ref().map_or(0, |req| req.body.capacity()))
            .saturating_add(exchange)
            .saturating_add(self.source_bytes);
        self.lease.retain(bytes).then_some(()).ok_or(503)
    }

    pub(super) fn blocked(&self) -> bool {
        self.decoder.blocked()
    }

    pub(super) fn sending(&self) -> bool {
        self.source.is_some()
    }

    /// A zero allowance still advances the upload, response head and deadlines.
    pub(super) fn tick_limited(
        &mut self,
        rx: &mut Input<'_>,
        tx: &mut Output,
        ctx: &mut Context<'_>,
        max_body_read: usize,
    ) -> Result<(), u64> {
        if self.writing.is_none() {
            let result = self.receive(rx, tx, ctx);
            let status = match result {
                Ok(Some(reply)) => self.respond(reply, tx, ctx).err(),
                Ok(None) => self.charge().err(),
                Err(Error::Connection(code)) => return Err(code),
                Err(Error::Http(status)) => Some(status),
            };
            if let Some(status) = status {
                self.mode = None;
                self.source = None;
                self.source_bytes = 0;
                self.timeout = None;
                let status = if (400..=599).contains(&status) {
                    status
                } else {
                    500
                };
                let response = StreamResponse::new(status, Vec::new(), Some(0), io::empty());
                if self.respond(response, tx, ctx).is_err() {
                    self.reset = true;
                }
            }
        }
        if let Some(start) = self.writing {
            if ctx.now >= self.write_deadline(start, tx, ctx.config) {
                if max_body_read != 0
                    && self
                        .write_progress
                        .source_timed_out(ctx.config, start, ctx.now)
                {
                    if let Some(flag) = &self.timeout {
                        flag.store(true, Ordering::Release);
                    }
                }
                self.reset = true;
            } else {
                if tx.data.is_empty() && !tx.finish {
                    self.produce(tx, ctx, max_body_read);
                }
                ctx.wake_at(self.write_deadline(start, tx, ctx.config));
            }
            if tx.finish || self.reset {
                self.source = None;
                self.lease.retain(0);
            }
        }
        Ok(())
    }

    fn write_deadline(&self, start: Instant, tx: &Output, config: &crate::HttpConfig) -> Instant {
        if tx.finish && tx.data.is_empty() {
            // Only acknowledgments remain, including for a HEAD response.
            return start + Duration::from_millis(config.write_timeout_ms);
        }
        self.write_progress
            .deadline(config, start, self.sent, None)
            .expect("bounded HTTP/3 response timeout")
    }

    fn response_wait_ms(&self, config: &crate::HttpConfig) -> u64 {
        if matches!(&self.mode, Some(BodyMode::Exchange(e)) if e.uses_proxy_timeouts()) {
            config.effective_proxy_response_timeout_ms()
        } else {
            config.idle_timeout_ms.min(config.write_timeout_ms)
        }
    }

    fn receive(
        &mut self,
        rx: &mut Input<'_>,
        tx: &mut Output,
        ctx: &mut Context<'_>,
    ) -> Result<Option<StreamResponse>, Error> {
        let c = ctx.config;
        let absolute = self.started
            + Duration::from_millis(if self.request.is_none() {
                c.header_timeout_ms
            } else if self.complete {
                self.response_wait_ms(c)
            } else {
                c.body_timeout_ms
            });
        if ctx.now >= absolute {
            if self.complete {
                if let Some(BodyMode::Exchange(e)) = &mut self.mode {
                    e.upstream_timeout();
                }
                return Err(Error::Http(504));
            }
            // An upload deadline includes time spent reading the client.
            // A pending exchange may even have yielded for local scheduling.
            return Err(Error::Http(if self.paused.is_some() { 504 } else { 408 }));
        }
        ctx.wake_at(absolute);
        for _ in 0..32 {
            // Receive permits another upload fragment. The upstream remains
            // readable and can wake us with a final response before that
            // fragment arrives. A poll with no new input must be bounded.
            if let Some(BodyMode::Exchange(exchange)) = &mut self.mode {
                let progress = exchange
                    .poll(ctx.exchanges, ctx.waker, self.complete)
                    .map_err(Error::Http)?;
                match progress {
                    ExchangePoll::Wait(when) => {
                        self.paused.get_or_insert(ctx.now);
                        if let Some(at) = when {
                            ctx.wake_at(at);
                        }
                        return Ok(None);
                    }
                    ExchangePoll::Yield => {
                        self.paused.get_or_insert(ctx.now);
                        ctx.waker.wake_by_ref();
                        return Ok(None);
                    }
                    ExchangePoll::Receive if !self.complete => {
                        if let (Some(start), Some(paused)) =
                            (&mut self.body_started, self.paused.take())
                        {
                            *start += ctx.now.saturating_duration_since(paused);
                        }
                    }
                    ExchangePoll::Receive => return Err(Error::Http(500)),
                    ExchangePoll::Ready {
                        response,
                        buffered_bytes,
                    } => {
                        self.timeout = exchange.take_body_timeout();
                        self.write_progress = WriteProgress::for_exchange(exchange.as_ref());
                        self.asynchronous = true;
                        self.source_bytes = buffered_bytes;
                        return Ok(Some(response));
                    }
                }
            }
            if let Some(start) = self.body_started {
                if let Some(at) = rate_deadline(
                    start,
                    self.received,
                    c.min_read_bytes_per_sec,
                    c.min_read_grace_ms,
                ) {
                    if ctx.now >= at {
                        return Err(Error::Http(408));
                    }
                    ctx.wake_at(at);
                }
            }
            if rx.finished() && !self.decoder.blocked() {
                self.decoder.finish()?;
                let req = self.request.as_ref().ok_or(Error::Http(400))?;
                self.complete = true;
                self.started = ctx.now;
                let reply = match self.mode.take() {
                    Some(BodyMode::Exchange(exchange)) => Reply::Pending(exchange),
                    Some(BodyMode::Stream(sink)) => sink.finish(req),
                    _ => self
                        .upload_handler
                        .as_deref()
                        .unwrap_or(ctx.handler)
                        .respond(req),
                };
                match reply {
                    Reply::Buffered(res) => {
                        if res.body.len() > MAX_RESPONSE_BODY_BYTES {
                            return Err(Error::Http(500));
                        }
                        self.source_bytes = res.body.len();
                        return Ok(Some(StreamResponse::new(
                            res.status,
                            res.headers,
                            Some(res.body.len() as u64),
                            Cursor::new(res.body),
                        )));
                    }
                    Reply::Stream(res) => return Ok(Some(res)),
                    Reply::Pending(exchange) => {
                        self.mode = Some(BodyMode::Exchange(exchange));
                        self.charge().map_err(Error::Http)?;
                        ctx.wake_at(ctx.now + Duration::from_millis(self.response_wait_ms(c)));
                        continue;
                    }
                }
            }
            if rx.available().is_empty() && !self.decoder.blocked() {
                return Ok(None);
            }
            let mut input = rx.available();
            let before = input.len();
            let event = self.decoder.next_at(
                &mut input,
                c,
                self.request.as_ref(),
                ctx.control,
                ctx.now,
                ctx.waker,
            )?;
            let consumed = before - input.len();
            match event {
                Some(Event::Head(mut req, length)) => {
                    rx.consume(consumed);
                    self.id =
                        Some(request_id::generate(req.uri.as_bytes()).ok_or(Error::Http(500))?);
                    // FIN immediately after HEADERS needs no upload callbacks.
                    // finish() still rejects a promised but missing body.
                    let at_end = rx.finished();
                    let checked = self.lease.admit_head(c, &req.headers).and_then(|()| {
                        if !at_end {
                            self.upload_handler = ctx.handler.prepare_upload(&req)?;
                        }
                        Ok(())
                    });
                    req.peer_addr = Some(self.lease.peer_addr);
                    req.client_ip = Some(self.lease.client_ip());
                    req.tls = Some(ctx.tls.clone());
                    let expect =
                        req.header("expect").is_some() && length != Some(0) && !rx.has_final_size();
                    // Only the body can grow after admission. Avoid walking
                    // every header for each short DATA fragment.
                    self.head_bytes = req.retained_bytes() - req.body.capacity();
                    self.request = Some(req);
                    checked.map_err(Error::Http)?;
                    self.charge().map_err(Error::Http)?;
                    if at_end {
                        continue;
                    }
                    self.body_started = Some(ctx.now);
                    let deadline = self.started + Duration::from_millis(c.body_timeout_ms);
                    if ctx.now >= deadline {
                        return Err(Error::Http(408));
                    }
                    ctx.wake_at(deadline);
                    if expect || length.is_some_and(|n| n > 0) {
                        self.begin(ctx, length).map_err(Error::Http)?;
                    }
                    if expect {
                        if ctx.control.max_field_section_size < 42 {
                            return Err(Error::Http(417));
                        }
                        tx.data.extend(frame::continue_response());
                    }
                }
                Some(Event::Data(data)) => {
                    if self.mode.is_none() {
                        self.begin(ctx, None).map_err(Error::Http)?;
                    }
                    self.received += data.len() as u64;
                    let req = self.request.as_mut().ok_or(Error::Http(400))?;
                    match self.mode.as_mut().unwrap() {
                        BodyMode::Buffer => {
                            if self.received > MAX_BUFFERED_BODY_BYTES as u64 {
                                return Err(Error::Http(413));
                            }
                            let capacity = req.body.capacity();
                            if self.received as usize > capacity {
                                let fixed = self.head_bytes + self.decoder.buffered_bytes();
                                let limit =
                                    self.lease
                                        .buffer_limit()
                                        .saturating_sub(fixed)
                                        .min(MAX_BUFFERED_BODY_BYTES)
                                        .min(c.max_body_bytes)
                                        .min(self.decoder.content_length().unwrap_or(u64::MAX)
                                            as usize);
                                if self.received as usize > limit {
                                    return Err(Error::Http(503));
                                }
                                // Vec normally doubles on growth. Cap the last
                                // expansion without preallocating from an
                                // untrusted Content-Length on the first read.
                                if capacity * 2 > limit {
                                    req.body.reserve_exact(limit - req.body.len());
                                }
                            }
                            req.body.extend_from_slice(data);
                        }
                        BodyMode::Discard => {}
                        BodyMode::Stream(sink) => sink.chunk(data).map_err(Error::Http)?,
                        BodyMode::Exchange(exchange) => {
                            exchange.chunk(data).map_err(Error::Http)?
                        }
                    }
                    rx.consume(consumed);
                    self.charge().map_err(Error::Http)?;
                }
                None if self.decoder.blocked() => {
                    // Only an insert, a timeout or new transport input should
                    // repoll this stream. Leave following DATA in QUIC.
                    rx.consume(consumed);
                    return Ok(None);
                }
                None if !input.is_empty() => {
                    rx.consume(consumed);
                    ctx.waker.wake_by_ref();
                    return Ok(None);
                }
                Some(Event::Trailers) | None => rx.consume(consumed),
            }
        }
        ctx.waker.wake_by_ref();
        Ok(None)
    }

    fn begin(&mut self, ctx: &Context<'_>, length: Option<u64>) -> Result<(), u16> {
        let req = self.request.as_ref().ok_or(400u16)?;
        let mode = self
            .upload_handler
            .as_deref()
            .unwrap_or(ctx.handler)
            .begin_body(req)?;
        if matches!(mode, BodyMode::Buffer)
            && length.is_some_and(|n| n > MAX_BUFFERED_BODY_BYTES as u64)
        {
            return Err(413);
        }
        self.mode = Some(mode);
        self.charge()
    }

    fn respond(
        &mut self,
        mut res: StreamResponse,
        tx: &mut Output,
        ctx: &mut Context<'_>,
    ) -> Result<(), u16> {
        if self.id.is_none() {
            self.id = request_id::generate(&[]);
        }
        let id = self.id.as_ref().ok_or(500u16)?;
        let head = self.request.as_ref().is_some_and(|r| r.method == "HEAD");
        let limit = self.lease.buffer_limit();
        let available = limit.saturating_sub(self.source_bytes);
        let (bytes, body) = headers::response(
            res.status,
            std::mem::take(&mut res.headers),
            res.length,
            head,
            id,
            ctx.control.max_field_section_size,
            |fields| {
                ctx.control
                    .response_headers(self.decoder.id, fields, available)
            },
        )
        .map_err(|_| 500u16)?;
        self.mode = None;
        self.upload_handler = None;
        // The flow hands its receive/send reservation to this tick. The new
        // source and HEADERS (possibly following 100 Continue) must both fit
        // before committing a status, a log or another large allocation.
        let source_bytes = if body { self.source_bytes } else { 0 };
        let head = Output::queued_capacity(tx.data.len() + bytes.len());
        let first_data = if source_bytes > 0 {
            Output::queued_capacity(DATA_PREFIX + 1)
        } else {
            0
        };
        let needed = tx.data.capacity().max(head) + first_data;
        // An early final response also queues a decoder-stream cancellation.
        // Measure the real allocation and the envelope alongside HEADERS.
        let feedback = ctx.control.feedback.len();
        if !self.complete {
            ctx.control.cancel(self.decoder.id);
        }
        // The transport's existing reservation already includes session state
        // from before poll. Account for any growth and reliable frame overhead.
        let growth = ctx
            .control
            .queued_bytes()
            .saturating_sub(ctx.initial_control_bytes);
        let limit = limit.saturating_sub(growth);
        if source_bytes.saturating_add(needed) > limit || !self.lease.retain(source_bytes) {
            // The fallback response or the transport reset will cancel once.
            ctx.control.feedback.truncate(feedback);
            ctx.control.encoder.discard_last(self.decoder.id);
            ctx.control.encoder.set_credit(0);
            return Err(503);
        }
        // Reserve the combined block once for small synchronous replies.
        // Never pull a new asynchronous reader into the HEADERS turn.
        let credit = ctx.reply_credit.min(1024);
        let inline = res.length.filter(|&n| {
            if !body || self.asynchronous || n > credit as u64 {
                return false;
            }
            let total = tx.data.len() + bytes.len() + frame::data_size(n as usize);
            total <= credit && source_bytes.saturating_add(Output::queued_capacity(total)) <= limit
        });
        tx.data
            .reserve_exact(bytes.len() + inline.map_or(0, |n| frame::data_size(n as usize)));
        let request = self.request.take();
        self.head_bytes = 0;
        let id = self.id.take().unwrap();
        if ctx.config.access_log {
            ctx.logs.push(match request {
                Some(req) => {
                    ctx.fields
                        .capture(req, id, res.status, ctx.config.access_log_include_query)
                }
                None => AccessLog {
                    peer_addr: Some(self.lease.peer_addr),
                    client_ip: Some(self.lease.client_ip()),
                    tls: Some(ctx.tls.clone()),
                    http_host: None,
                    request_id: id,
                    uri: None,
                    request_url: None,
                    method: None,
                    status: res.status,
                },
            });
        }
        self.decoder = Default::default();
        self.writing = Some(ctx.now);
        tx.data.extend(bytes);
        tx.finish = !body;
        self.source = body.then_some(res);
        if let Some(n) = inline {
            self.produce(tx, ctx, n as usize);
        }
        Ok(())
    }

    fn produce(&mut self, tx: &mut Output, ctx: &Context<'_>, max_body_read: usize) {
        let Some(source) = self.source.as_mut() else {
            return;
        };
        if let Some(byte) = self.lookahead {
            if max_body_read != 0 {
                self.lookahead = None;
                frame::append_data(&mut tx.data, &[byte]);
                self.sent += 1;
                tx.finish = source.length == Some(self.sent);
            }
            return;
        }
        // A zero-byte FIN is legal even when the last DATA used all credit.
        // Probe unknown lengths once, keeping a real byte until credit returns.
        // A known-length reader that previously returned WouldBlock can wake
        // while a sibling has consumed the connection window. Probe one byte
        // to end the upstream wait without starting a fresh blocked read.
        if max_body_read == 0 && source.length.is_some() && !self.write_progress.waiting() {
            return;
        }
        let mut chunk = [0; BODY_CHUNK];
        let max = source
            .length
            .map_or(BODY_CHUNK as u64, |n| n - self.sent)
            .min(max_body_read.clamp(1, BODY_CHUNK) as u64) as usize;
        match self.write_progress.read_body(
            source.reader.as_mut(),
            &mut chunk[..max],
            source.length.is_some(),
            self.asynchronous,
            ctx.now,
        ) {
            BodyRead::Eof => tx.finish = true,
            BodyRead::Data(_) if max_body_read == 0 => self.lookahead = Some(chunk[0]),
            BodyRead::Data(n) => {
                frame::append_data(&mut tx.data, &chunk[..n]);
                self.sent += n as u64;
                tx.finish = source.length == Some(self.sent);
            }
            BodyRead::Pending => {}
            BodyRead::Interrupted => ctx.waker.wake_by_ref(),
            BodyRead::Failed => self.reset = true,
        }
    }
}
