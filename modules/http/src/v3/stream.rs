//! Per-request state. Only validated HEADERS and DATA reach handlers. An
//! upstream wait suspends this stream without suspending the QUIC connection.
use super::Turn;
use super::frame::{self, Error, Event};
use super::headers;
use super::{BODY_CHUNK, DATA_PREFIX};
use crate::admission::Lease;
use crate::exchange::{Pause, Progress, Source};
use crate::response::{Body, Outbound, StreamReply, error_status};
use crate::scheduler::BodyRead;
use crate::websocket::extended::{self, Opened, Opening, Socket};
use crate::{BodyMode, ExchangePoll, Header, HttpContext, StreamResponse, request_id};
use aeg_maia::net::quic::{Input, Output};
use std::io;
use std::sync::atomic::Ordering;
use std::task::Poll;
use std::time::{Duration, Instant};

enum Reply {
    Http(Outbound),
    WebSocket(Vec<Header>, Box<Socket>),
}

pub(crate) struct Stream {
    decoder: frame::RequestStream,
    lease: Lease,
    context: Option<HttpContext>,
    head_bytes: usize,
    mode: BodyMode,
    started: Instant,
    last_progress: Instant,
    body_started: Option<Instant>,
    received: u64,
    complete: bool,
    paused: Option<Pause>,
    writing: Option<Instant>,
    info: Source,
    sent: u64,
    source: Option<Outbound>,
    opening: Option<Box<Opening>>,
    socket: Option<Box<Socket>>,
    // Inline, so an EOF probe requires no heap reservation or send credit.
    lookahead: Option<u8>,
    pub reset: bool,
}

impl Stream {
    pub fn new(lease: Lease, id: u64, now: Instant) -> Self {
        Self {
            decoder: frame::RequestStream::new(id),
            lease,
            started: now,
            last_progress: now,
            context: None,
            head_bytes: 0,
            mode: BodyMode::default(),
            body_started: None,
            received: 0,
            complete: false,
            paused: None,
            writing: None,
            info: Source::default(),
            sent: 0,
            source: None,
            opening: None,
            socket: None,
            lookahead: None,
            reset: false,
        }
    }

    fn source_bytes(&self) -> usize {
        self.info.buffered.saturating_add(
            self.info
                .trailers
                .as_ref()
                .map_or(0, crate::ResponseTrailers::buffered_bytes),
        )
    }

    fn retained_bytes(&self) -> usize {
        crate::upload::retained_bytes(
            self.head_bytes,
            self.context.as_ref(),
            self.mode.exchange_bytes(),
        )
        .saturating_add(self.decoder.buffered_bytes())
        .saturating_add(
            self.opening
                .as_ref()
                .map_or(0, |opening| opening.buffered_bytes()),
        )
        .saturating_add(self.source_bytes())
    }

    fn charge(&mut self) -> Result<(), u16> {
        self.lease
            .retain(self.retained_bytes())
            .then_some(())
            .ok_or(503)
    }

    pub(super) fn blocked(&self) -> bool {
        self.decoder.blocked() || self.opening.is_some() || self.phase_pending()
    }

    fn phase_pending(&self) -> bool {
        self.context
            .as_ref()
            .is_some_and(HttpContext::phase_pending)
    }

    pub(super) fn sending(&self) -> bool {
        self.source.is_some()
    }

    pub(super) fn duplex(&self) -> bool {
        self.writing.is_some() && matches!(self.mode, BodyMode::Exchange(_))
    }

    pub(super) fn wants_write(&self) -> bool {
        // A tunnel writer still needs the receive direction. Keep it off the
        // send queue between messages until its session or the peer wakes us.
        self.sending()
            || self
                .socket
                .as_ref()
                .is_some_and(|socket| socket.wants_write())
    }

    // The transport has reserved space for HEADERS. This path must
    // never resume an exchange or pull a reader outside the normal poll.
    pub(super) fn append_buffered_fin(
        &mut self,
        data: &mut std::collections::VecDeque<u8>,
        limit: usize,
    ) -> bool {
        if !self.complete || self.info.asynchronous || self.sent != 0 {
            return false;
        }
        let Some(source) = self.source.as_ref() else {
            return false;
        };
        let Body::Bytes(bytes) = &source.body else {
            return false;
        };
        if source.length != Some(bytes.len() as u64)
            || bytes.len() > BODY_CHUNK
            || frame::data_size(bytes.len()) > limit
        {
            return false;
        }
        // Include the STREAM envelope so the transport can retain this
        // allocation through retransmission, with or without a HEADERS prefix.
        let total = data.len() + frame::data_size(bytes.len());
        data.reserve_exact(Output::queued_capacity(total) - data.len());
        frame::append_data(data, bytes);
        self.sent = bytes.len() as u64;
        self.source = None;
        self.lease.retain(0);
        true
    }

    /// A zero allowance still advances the upload, response head and deadlines.
    pub(super) fn tick_limited(
        &mut self,
        rx: &mut Input<'_>,
        tx: &mut Output,
        ctx: &mut Turn<'_>,
        max_body_read: usize,
    ) -> Result<(), u64> {
        if self.socket.is_some() {
            return self.poll_socket(rx, tx, ctx, max_body_read);
        }
        if self.duplex() {
            // A full send window or an undrained HEADERS frame must not
            // suspend the receive direction. Once the status is committed,
            // upload errors abort the stream instead of sending another head.
            match self.receive(rx, tx, ctx) {
                Ok(None) => {}
                Err(Error::Connection(code)) => return Err(code),
                Err(Error::Http(_)) | Ok(Some(_)) => self.reset = true,
            }
        } else if self.writing.is_none() {
            let result = self.receive(rx, tx, ctx);
            let status = match result {
                Ok(Some(reply)) => self.respond(reply, tx, ctx, rx.available().len()).err(),
                Ok(None) => {
                    // Schedule the phase we parked in. A single turn can
                    // consume HEADERS, the entire body, and start a response.
                    ctx.wake_at(self.request_deadline(ctx.config));
                    self.charge().err()
                }
                Err(Error::Connection(code)) => return Err(code),
                Err(Error::Http(status)) => Some(status),
            };
            if let Some(status) = status {
                // A fallback must still fit if the route's outgoing fields
                // exceeded the header or stream budget.
                if let Some(http) = &mut self.context {
                    http.response_headers.take();
                }
                self.mode = BodyMode::default();
                self.source = None;
                self.opening = None;
                self.info = Source::default();
                let status = error_status(status);
                let response = StreamResponse::new(status, Vec::new(), Some(0), io::empty());
                if self
                    .respond(Reply::Http(response.into()), tx, ctx, 0)
                    .is_err()
                {
                    self.reset = true;
                }
            }
        }
        if let Some(socket) = &self.socket {
            // Commit the opening HEADERS first. Coalesced DATA stays in QUIC
            // and the session gets an initial outbound poll on a fresh turn.
            ctx.wake_at(socket.deadline(ctx.config));
            ctx.wake_at(self.write_deadline(ctx.now, tx, ctx.config));
            ctx.waker.wake_by_ref();
            return Ok(());
        }
        if let Some(start) = self.writing {
            if self.duplex() {
                ctx.wake_at(self.request_deadline(ctx.config));
            }
            if !self.reset && ctx.now >= self.write_deadline(start, tx, ctx.config) {
                if max_body_read != 0
                    && self
                        .info
                        .progress
                        .source_timed_out(ctx.config, start, ctx.now)
                {
                    if let Some(flag) = &self.info.timeout {
                        flag.store(true, Ordering::Release);
                    }
                }
                self.reset = true;
            } else if !self.reset {
                if tx.data.is_empty() && !tx.finish {
                    self.produce(tx, ctx, max_body_read);
                    if tx.finish {
                        self.finish_response(tx, ctx);
                    }
                }
                ctx.wake_at(self.write_deadline(start, tx, ctx.config));
            }
            // A partial chunked trailer block and the final byte of a
            // fixed response can both wait across turns with fields held.
            if !tx.finish && !self.reset {
                if self.duplex() {
                    self.reset = !Self::retain_duplex(
                        self.retained_bytes(),
                        &mut self.lease,
                        rx,
                        tx,
                        ctx.control_growth(),
                    );
                } else if self.info.trailers.is_some() {
                    self.reset = !self.lease.retain(self.source_bytes());
                }
            }
            if tx.finish || self.reset {
                self.source = None;
                if self.duplex() {
                    self.release_upload();
                }
                self.lease.retain(0);
            }
        }
        Ok(())
    }

    fn release_upload(&mut self) {
        self.mode = BodyMode::default();
        self.context = None;
        self.head_bytes = 0;
        self.decoder = Default::default();
    }

    fn finish_response(&mut self, tx: &mut Output, ctx: &mut Turn<'_>) {
        if !self.duplex() && self.info.trailers.is_none() {
            return;
        }
        let trailers = self.info.take_trailers();
        let bytes = if trailers.is_empty() {
            Vec::new()
        } else {
            let fields: Vec<_> = trailers
                .iter()
                .map(|h| (h.name.as_bytes(), h.value.as_bytes()))
                .collect();
            if headers::section_size(&fields) > ctx.control.max_field_section_size {
                self.reset = true;
                return;
            }
            // A static QPACK section has no dependency on the encoder
            // stream, even if the final DATA consumed all send credit.
            frame::headers(&fields)
        };
        // Sending the last response bytes may also cancel an open upload.
        // Both reliable streams must fit the same grant, including any
        // feedback produced while decoding request trailers this turn.
        let feedback = ctx.control.feedback.len();
        if self.duplex() && !self.complete {
            ctx.control.cancel(self.decoder.id);
        }
        let needed = Output::queued_capacity(tx.data.len() + bytes.len()).max(tx.data.capacity());
        if needed.saturating_add(ctx.control_growth()) > self.lease.buffer_limit() {
            // The transport emits the cancellation when it handles Reset.
            ctx.control.feedback.truncate(feedback);
            self.reset = true;
            return;
        }
        tx.data.reserve_exact(bytes.len());
        tx.data.extend(bytes);
    }

    fn write_deadline(&self, start: Instant, tx: &Output, config: &crate::HttpConfig) -> Instant {
        if tx.finish && tx.data.is_empty() {
            // Only acknowledgments remain, including for a HEAD response.
            return start + Duration::from_millis(config.write_timeout_ms);
        }
        // Tunnel writes use a fresh clock for each bounded output batch.
        let sent = if self.socket.is_some() {
            self.sent.saturating_sub(tx.data.len() as u64)
        } else {
            self.sent
        };
        self.info
            .progress
            .deadline(config, start, sent, None)
            .expect("bounded HTTP/3 response timeout")
    }

    fn request_deadline(&self, config: &crate::HttpConfig) -> Instant {
        if let Some(opening) = &self.opening {
            return opening.deadline(config);
        }
        if self.context.is_none() {
            return self.started + Duration::from_millis(config.header_timeout_ms);
        }
        // HEADERS with FIN can wait for Access without starting an upload.
        let complete = self.complete || (self.body_started.is_none() && self.phase_pending());
        self.mode
            .request_deadline(config, self.started, self.last_progress, complete)
    }

    // Return false while the access task owns the next wake. Keep any DATA
    // in QUIC until the application can select a body consumer.
    fn poll_access(&mut self, ctx: &mut Turn<'_>) -> Result<bool, Error> {
        let http = self.context.as_mut().expect("decoded request");
        if http.phase_pending() {
            let poll = http.poll_phase(ctx.exchanges, ctx.waker, ctx.now, ctx.handler);
            self.head_bytes = http.head_bytes();
            match poll {
                Poll::Pending => return Ok(false), // tick_limited charges before parking.
                Poll::Ready(result) => result.map_err(Error::Http)?,
            }
            self.charge().map_err(Error::Http)?;
            self.last_progress = ctx.now;
        }
        Ok(true)
    }

    fn start_body(
        &mut self,
        tx: &mut Output,
        ctx: &mut Turn<'_>,
        length: Option<u64>,
        has_final_size: bool,
    ) -> Result<bool, Error> {
        if !self.poll_access(ctx)? {
            return Ok(false);
        }
        // An initially open stream has an upload even if a bare FIN arrived
        // during the wait. Start the rate clock only when delivery is enabled.
        let Some(start) = &mut self.body_started else {
            return Ok(true);
        };
        *start = ctx.now;
        let http = self.context.as_mut().unwrap();
        let expect = http.header("expect").is_some() && length != Some(0) && !has_final_size;
        self.mode = http
            .begin_body(ctx.handler, length.map(|n| n as usize))
            .map_err(Error::Http)?;
        self.charge().map_err(Error::Http)?;
        if expect {
            if ctx.control.max_field_section_size < 42 {
                return Err(Error::Http(417));
            }
            debug_assert!(tx.data.is_empty());
            tx.data = frame::continue_response();
        }
        Ok(true)
    }

    fn start_connect(
        &mut self,
        rx: &Input<'_>,
        ctx: &mut Turn<'_>,
    ) -> Result<Option<Reply>, Error> {
        if rx.finished() {
            return Err(Error::Http(400));
        }
        if ctx.control.shutdown {
            return Err(Error::Http(503));
        }
        if !self.poll_access(ctx)? {
            return Ok(None);
        }
        let http = self.context.as_mut().expect("admitted CONNECT");
        self.opening = Some(Opening::after_phases(http, ctx.handler, ctx.now));
        // Transfer the phase rejection budget to the opening.
        self.head_bytes = http.head_bytes();
        self.charge().map_err(Error::Http)?;
        self.poll_opening(ctx)
    }

    fn poll_opening(&mut self, ctx: &mut Turn<'_>) -> Result<Option<Reply>, Error> {
        let opening = self.opening.as_mut().expect("pending CONNECT");
        let result = opening
            .poll(
                self.context.as_ref().expect("admitted CONNECT"),
                ctx.exchanges,
                ctx.waker,
                ctx.config,
                ctx.now,
                ctx.control.shutdown,
            )
            .map_err(Error::Http)?;
        let reply = match result {
            Opened::Pending => return Ok(None),
            Opened::Rejected(response, source) => {
                self.info = source;
                Reply::Http(response)
            }
            Opened::Ready(headers, socket) => Reply::WebSocket(headers, socket),
        };
        self.opening = None;
        Ok(Some(reply))
    }

    // Offer at most one DATA batch per turn. An application pause never
    // moves the unconsumed suffix into a second receive buffer or grants
    // transport credit for bytes still waiting on the upstream.
    fn poll_socket(
        &mut self,
        rx: &mut Input<'_>,
        tx: &mut Output,
        ctx: &mut Turn<'_>,
        allowance: usize,
    ) -> Result<(), u64> {
        if tx.data.is_empty() {
            self.writing = None;
        } else if let Some(start) = self.writing {
            if ctx.now >= self.write_deadline(start, tx, ctx.config) {
                self.reset = true;
                return Ok(());
            }
        }

        let mut input = rx.available();
        let before = input.len();
        let event = self.decoder.next_at(
            &mut input,
            ctx.config,
            None,
            ctx.control,
            ctx.now,
            ctx.waker,
        );
        let data = match event {
            Ok(Some(Event::Data(data))) => data,
            Ok(None) => &[][..],
            Err(Error::Connection(code)) => return Err(code),
            Err(Error::Http(_)) | Ok(Some(_)) => {
                // After a successful CONNECT only this stream can be reset.
                self.reset = true;
                return Ok(());
            }
        };
        let end = input.is_empty() && rx.ends_stream();
        if end {
            if let Err(Error::Connection(code)) = self.decoder.finish() {
                return Err(code);
            }
        }
        let parsed = before - input.len();
        let socket = self.socket.as_mut().expect("active CONNECT");
        let was_waiting = socket.wants_write();
        let capacity = if tx.data.is_empty() {
            allowance.min(BODY_CHUNK)
        } else {
            0
        };
        let step = socket.drive(
            data,
            end,
            capacity,
            extended::Turn {
                cfg: ctx.config,
                now: ctx.now,
                waker: ctx.waker,
                draining: ctx.control.shutdown,
            },
        );
        let deferred = data.len() - step.consumed;
        self.decoder.defer_data(deferred);
        rx.consume(parsed - deferred);
        if !step.output.is_empty() {
            frame::append_data(&mut tx.data, &step.output);
            self.writing = Some(ctx.now);
            self.sent = tx.data.len() as u64;
        }
        let held = if step.finished {
            0
        } else {
            socket.buffered_bytes()
        };
        if !Self::retain_duplex(held, &mut self.lease, rx, tx, 0) {
            self.reset = true;
            return Ok(());
        }
        if step.finished {
            self.socket = None;
            tx.finish = true;
            self.writing.get_or_insert(ctx.now);
        } else {
            ctx.wake_at(socket.deadline(ctx.config));
            // A previously idle stream gets zero allowance. Ask for one
            // further turn when it first has bytes ready, then let QUIC
            // resume it on credit or socket readiness.
            if parsed > deferred
                || !step.output.is_empty()
                || (!was_waiting && socket.wants_write())
            {
                ctx.waker.wake_by_ref();
            }
        }
        if let Some(start) = self.writing {
            ctx.wake_at(self.write_deadline(start, tx, ctx.config));
        }
        Ok(())
    }

    fn retain_duplex(
        held: usize,
        lease: &mut Lease,
        rx: &Input<'_>,
        tx: &Output,
        control_growth: usize,
    ) -> bool {
        // QUIC lends the current receive and transmit buffers during poll.
        // Leave space for the unread tail and the reliable STREAM envelope.
        let queued = tx
            .data
            .capacity()
            .max(Output::queued_capacity(tx.data.len()));
        held.saturating_add(queued)
            .saturating_add(control_growth)
            .saturating_add(rx.available().len())
            <= lease.buffer_limit()
            && lease.retain(held)
    }

    fn receive(
        &mut self,
        rx: &mut Input<'_>,
        tx: &mut Output,
        ctx: &mut Turn<'_>,
    ) -> Result<Option<Reply>, Error> {
        if self.opening.is_some() {
            return self.poll_opening(ctx);
        }
        let c = ctx.config;
        if ctx.now >= self.request_deadline(c) {
            if self.phase_pending() {
                return Err(Error::Http(
                    if self.body_started.is_some() && ctx.now >= c.body_deadline(self.started) {
                        408
                    } else {
                        504
                    },
                ));
            }
            let response = self
                .mode
                .request_timeout(
                    c.body_deadline(self.started),
                    ctx.now,
                    self.complete,
                    self.paused,
                    false,
                    self.writing.is_some(),
                )
                .map_err(Error::Http)?;
            return Ok(Some(Reply::Http(response.into())));
        }
        if self.phase_pending() {
            if self.context.as_ref().unwrap().method == "CONNECT" {
                return self.start_connect(rx, ctx);
            }
            if !self.start_body(tx, ctx, self.decoder.content_length(), rx.has_final_size())? {
                return Ok(None);
            }
        }
        for _ in 0..32 {
            // Receive permits another upload fragment. The upstream remains
            // readable and can wake us with a final response before that
            // fragment arrives. A poll with no new input must be bounded.
            // Validate FIN before polling a potentially blocked final write.
            let finished = !self.complete && rx.finished() && !self.decoder.blocked();
            if let (false, BodyMode::Exchange(exchange)) = (finished, &mut self.mode) {
                let poll = exchange
                    .poll(ctx.exchanges, ctx.waker, self.complete)
                    .map_err(Error::Http)?;
                if self.writing.is_some() && self.complete && matches!(poll, ExchangePoll::Receive)
                {
                    self.release_upload();
                    self.charge().map_err(Error::Http)?;
                    return Ok(None);
                }
                let progress = poll
                    .advance(exchange.as_mut(), self.complete, &mut self.paused, ctx.now)
                    .map_err(Error::Http)?;
                match progress {
                    Progress::Wait(when) => {
                        if let Some(at) = when {
                            ctx.wake_at(at);
                        }
                        return Ok(None);
                    }
                    Progress::Yield => {
                        ctx.waker.wake_by_ref();
                        return Ok(None);
                    }
                    Progress::Receive(paused) => {
                        if let (Some(start), Some(duration)) = (&mut self.body_started, paused) {
                            *start += duration;
                            self.last_progress = ctx.now;
                        }
                    }
                    Progress::Ready(response, info) => {
                        if self.writing.is_some() {
                            return Err(Error::Http(500));
                        }
                        self.info = info;
                        return Ok(Some(Reply::Http(response.into())));
                    }
                }
            }
            if let Some(start) = self.body_started.filter(|_| self.paused.is_none()) {
                if let Some(at) = c.read_rate_deadline(start, self.received) {
                    if ctx.now >= at {
                        return Err(Error::Http(408));
                    }
                    ctx.wake_at(at);
                }
            }
            if finished {
                self.decoder.finish()?;
                let http = self.context.as_mut().ok_or(Error::Http(400))?;
                self.complete = true;
                self.last_progress = ctx.now;
                if self.writing.is_some() {
                    // Poll the upload half with complete=true until it
                    // flushes its final bytes, trailers and END_STREAM.
                    continue;
                }
                let reply = http.finish_multiplexed(ctx.handler, std::mem::take(&mut self.mode));
                match StreamReply::try_from(reply).map_err(Error::Http)? {
                    StreamReply::Ready(response, source) => {
                        self.info = source;
                        return Ok(Some(Reply::Http(response)));
                    }
                    StreamReply::Pending(exchange) => {
                        ctx.fields.retain_for_response(http, ctx.config);
                        self.head_bytes = http.head_bytes();
                        self.mode = BodyMode::Exchange(exchange);
                        self.charge().map_err(Error::Http)?;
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
                self.context.as_deref(),
                ctx.control,
                ctx.now,
                ctx.waker,
            )?;
            let consumed = before - input.len();
            if consumed != 0 || event.is_some() {
                self.last_progress = ctx.now;
            }
            match event {
                Some(Event::Head(req, length)) => {
                    rx.consume(consumed);
                    let id = request_id::generate(req.uri.as_bytes()).ok_or(Error::Http(500))?;
                    let mut http = HttpContext::new(req, id);
                    ctx.fields.start(&mut http, c, self.started);
                    // FIN immediately after HEADERS needs no upload callbacks.
                    // finish() still rejects a promised but missing body.
                    let at_end = rx.finished();
                    let websocket = http.method == "CONNECT";
                    let checked = http.admit(
                        c,
                        Some(&mut self.lease),
                        Some(ctx.tls.clone()),
                        ctx.handler,
                        !at_end && !websocket,
                        Some(ctx.exchanges),
                    );
                    // Recalculate after a phase poll, never for each short DATA fragment.
                    self.head_bytes = http.head_bytes();
                    self.context = Some(http);
                    checked.map_err(Error::Http)?;
                    // A synchronous reply to HEADERS with FIN drops the head
                    // in this poll. Pending phases and exchanges charge before
                    // parking. Open uploads and CONNECT need the credit now.
                    if !at_end || websocket {
                        self.charge().map_err(Error::Http)?;
                    }
                    if websocket {
                        return self.start_connect(rx, ctx);
                    }
                    if !at_end {
                        if ctx.now >= c.body_deadline(self.started) {
                            return Err(Error::Http(408));
                        }
                        self.body_started = Some(ctx.now);
                    }
                    if !self.start_body(tx, ctx, length, rx.has_final_size())? {
                        return Ok(None);
                    }
                }
                Some(Event::Data(data)) => {
                    let req = &mut self.context.as_mut().ok_or(Error::Http(400))?.request;
                    let limit = self.mode.body_limit().min(
                        self.decoder
                            .content_length()
                            .map_or(c.max_body_bytes, |n| n as usize),
                    );
                    self.mode
                        .deliver(&mut req.body, data, limit, || {
                            self.lease
                                .buffer_limit()
                                .saturating_sub(self.head_bytes)
                                .saturating_sub(self.decoder.buffered_bytes())
                        })
                        .map_err(Error::Http)?;
                    self.received += data.len() as u64;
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
                Some(Event::Trailers(fields)) => {
                    if let BodyMode::Exchange(exchange) = &mut self.mode {
                        exchange.trailers(fields).map_err(Error::Http)?;
                        self.charge().map_err(Error::Http)?;
                    }
                    rx.consume(consumed);
                }
                None => rx.consume(consumed),
            }
        }
        ctx.waker.wake_by_ref();
        Ok(None)
    }

    fn respond(
        &mut self,
        mut reply: Reply,
        tx: &mut Output,
        ctx: &mut Turn<'_>,
        unread: usize,
    ) -> Result<(), u16> {
        // Keep the context until the response is committed. An encoding or
        // capacity failure must reuse the same ID for the fallback response.
        let mut rejection_id = String::new();
        let (metadata, head) = match &self.context {
            Some(http) => (crate::response::Metadata::from(http), http.method == "HEAD"),
            None => {
                rejection_id = request_id::generate(&[]).ok_or(500u16)?;
                (rejection_id.as_str().into(), false)
            }
        };
        let (status, fields, mode) = match &mut reply {
            Reply::Http(res) => (
                res.status,
                std::mem::take(&mut res.headers),
                crate::fields::ResponseMode::Http {
                    declaration: self
                        .info
                        .trailers
                        .as_mut()
                        .and_then(crate::ResponseTrailers::take_declaration),
                    length: res.length,
                    head_only: head,
                },
            ),
            Reply::WebSocket(fields, socket) => {
                self.info.buffered = socket.buffered_bytes();
                self.info.asynchronous = socket.is_proxy();
                (
                    200,
                    std::mem::take(fields),
                    crate::fields::ResponseMode::WebSocket,
                )
            }
        };
        let limit = self
            .lease
            .buffer_limit()
            .saturating_sub(if self.info.upload.is_some() {
                unread
            } else {
                0
            });
        let available = limit.saturating_sub(self.source_bytes());
        let (bytes, body) = headers::response(
            status,
            fields,
            mode,
            metadata,
            ctx.control.max_field_section_size,
            |fields| {
                ctx.control
                    .response_headers(self.decoder.id, fields, available)
            },
        )
        .map_err(|error| error.status(self.info.asynchronous))?;
        self.mode = match self.info.upload.take() {
            Some(upload) if body => BodyMode::Exchange(upload),
            _ => BodyMode::default(),
        };
        let duplex = matches!(self.mode, BodyMode::Exchange(_));
        // The flow hands its receive/send reservation to this tick. The new
        // source and HEADERS (possibly following 100 Continue) must both fit
        // before committing a status, a log or another large allocation.
        let source_bytes = if duplex {
            self.retained_bytes()
        } else if body {
            self.source_bytes()
        } else {
            0
        };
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
        if !self.complete && !duplex && matches!(reply, Reply::Http(_)) {
            ctx.control.cancel(self.decoder.id);
        }
        // The transport's existing reservation already includes session state
        // from before poll. Account for any growth and reliable frame overhead.
        let limit = limit.saturating_sub(ctx.control_growth());
        if source_bytes.saturating_add(needed) > limit || !self.lease.retain(source_bytes) {
            // The fallback response or the transport reset will cancel once.
            ctx.control.feedback.truncate(feedback);
            ctx.control.encoder.discard_last(self.decoder.id);
            ctx.control.encoder.set_credit(0);
            return Err(503);
        }
        // A lone STREAM+FIN may leave the peer waiting on a delayed ACK.
        // Keep that case behind the existing small-response opt-in. Larger
        // complete replies can share the HEADERS turn without polling a reader.
        let length = match &reply {
            Reply::Http(res) => res.length,
            Reply::WebSocket(..) => None,
        };
        let inline = length.filter(|&n| {
            if !body || self.info.asynchronous || n > BODY_CHUNK as u64 {
                return false;
            }
            let total = tx.data.len() + bytes.len() + frame::data_size(n as usize);
            let small = total <= ctx.small_reply_credit.min(1024);
            let buffered = self.complete
                && total > Output::MAX_FRAME_PAYLOAD
                && total <= ctx.buffered_reply_credit
                && matches!(&reply, Reply::Http(res) if matches!(res.body, Body::Bytes(_)));
            (small || buffered)
                && source_bytes.saturating_add(Output::queued_capacity(total)) <= limit
        });
        let extra = inline.map_or(0, |n| frame::data_size(n as usize));
        let spare = limit
            .saturating_sub(source_bytes)
            .saturating_sub(first_data);
        if tx.data.is_empty() && bytes.capacity() <= spare {
            tx.data = bytes;
            tx.data.reserve_exact(extra);
        } else {
            // Preserve a queued 100 Continue. Also discard spare encoder
            // capacity when the lease only covers the actual header bytes.
            tx.data.reserve_exact(bytes.len() + extra);
            tx.data.extend(bytes);
        }
        // Log at head commitment in either mode. The upload half keeps
        // only trailer declarations until it validates the final section.
        let log = if duplex {
            self.context.as_mut().map(HttpContext::take_for_duplex_log)
        } else {
            self.context.take()
        };
        self.head_bytes = self.context.as_ref().map_or(0, HttpContext::head_bytes);
        if ctx.config.access_log || log.as_ref().is_some_and(|http| http.phases.is_some()) {
            ctx.fields.record(
                ctx.logs,
                ctx.config,
                status,
                || log.ok_or((rejection_id, self.started)),
                Some(&self.lease),
                Some(ctx.tls),
            );
        }
        self.writing = Some(ctx.now);
        match reply {
            Reply::Http(res) => {
                if duplex {
                    // A coalesced request suffix or an already pending
                    // write can progress even without a new QUIC event.
                    ctx.waker.wake_by_ref();
                } else {
                    self.decoder = Default::default();
                }
                tx.finish = !body;
                self.source = body.then_some(res);
            }
            Reply::WebSocket(_, socket) => {
                self.socket = Some(socket);
                self.info.buffered = 0;
                self.sent = tx.data.len() as u64;
            }
        }
        if let Some(n) = inline {
            self.produce(tx, ctx, n as usize);
        }
        Ok(())
    }

    fn produce(&mut self, tx: &mut Output, ctx: &Turn<'_>, max_body_read: usize) {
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
        if max_body_read == 0 && source.length.is_some() && !self.info.progress.waiting() {
            return;
        }
        let max = source
            .length
            .map_or(BODY_CHUNK as u64, |n| n - self.sent)
            .min(max_body_read.clamp(1, BODY_CHUNK) as u64) as usize;
        let reader = match &mut source.body {
            Body::Bytes(bytes) => {
                let start = self.sent as usize;
                frame::append_data(&mut tx.data, &bytes[start..start + max]);
                self.sent += max as u64;
                tx.finish = self.sent == bytes.len() as u64;
                return;
            }
            Body::Reader(reader) => reader,
        };
        // Read may inspect its destination. Keep the initialized part local
        // to this call, and avoid clearing a full block for a short grant.
        let mut short;
        let mut full;
        let chunk: &mut [u8] = if max <= 128 {
            short = [0; 128];
            &mut short
        } else {
            full = [0; BODY_CHUNK];
            &mut full
        };
        match self.info.progress.read_body(
            reader.as_mut(),
            &mut chunk[..max],
            source.length.is_some(),
            self.info.asynchronous,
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
