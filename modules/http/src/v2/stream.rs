//! One independently cancellable HTTP/2 exchange. DATA remains within the
//! connection receive window until the handler consumes it.

use super::{CHUNK, Fields, Turn, frame, hpack, message};
use crate::admission::Lease;
use crate::exchange::{Pause, Progress, Source};
use crate::response::{Body, Outbound, StreamReply, error_status, invalid_response};
use crate::scheduler::BodyRead;
use crate::websocket::extended::{self, Opened, Opening};
use crate::{BodyMode, HttpConfig, HttpContext, request_id};
use std::collections::VecDeque;
use std::sync::atomic::Ordering;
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
    // Inbound DATA bytes, including padding, until the complete stream
    // WINDOW_UPDATE has been accepted by the transport.
    pub(super) uncredited: usize,
    pub(super) ended: bool,
    pub(super) draining: bool,
    phase: Phase,
}

enum Phase {
    Request(Box<Incoming>),
    Response(Outgoing),
    WebSocket(WebSocket),
}

impl Phase {
    fn input(&self) -> Option<&Incoming> {
        match self {
            Self::Request(input) => Some(input),
            Self::Response(output) => output.upload.as_deref(),
            Self::WebSocket(_) => None,
        }
    }

    fn input_mut(&mut self) -> Option<&mut Incoming> {
        match self {
            Self::Request(input) => Some(input),
            Self::Response(output) => output.upload.as_deref_mut(),
            Self::WebSocket(_) => None,
        }
    }
}

struct WebSocket {
    socket: Box<extended::Socket>,
    data: VecDeque<u8>,
    waiting_window: bool,
}

// A rejected request can be reset while waiting behind another stream's
// output. Keep its ID inline and defer Log until HEADERS or cancellation.
#[derive(Default)]
struct RejectedHead {
    id: [u8; request_id::ID_BYTES],
    observers: Option<crate::phase::LogObservers>,
}

impl RejectedHead {
    fn new(id: &str) -> Self {
        Self {
            id: id.as_bytes().try_into().expect("fixed-length request ID"),
            observers: None,
        }
    }

    fn id(&self) -> &str {
        std::str::from_utf8(&self.id).expect("hex request ID")
    }

    fn finish(&mut self, status: Option<u16>) {
        if let Some(observers) = self.observers.take() {
            observers.notify(self.id(), status);
        }
    }
}

impl Drop for RejectedHead {
    fn drop(&mut self) {
        self.finish(None);
    }
}

impl std::fmt::Debug for RejectedHead {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("RejectedHead").field(&self.id()).finish()
    }
}

struct Incoming {
    context: Result<HttpContext, RejectedHead>,
    head_bytes: usize,
    mode: BodyMode,
    opening: Option<Box<Opening>>,
    error: Option<u16>,
    expected: Option<usize>,
    received: usize,
    // Already in the body or the exchange, still holding window credit.
    buffered_credit: usize,
    // A drained proxy can accept one DATA frame before its next poll.
    direct: bool,
    partial: usize,
    data: VecDeque<u8>,
    // A trailing block can arrive before queued DATA has drained.
    trailers: Vec<crate::Header>,
    // In duplex mode both directions retain buffers against one lease.
    response_charge: Option<usize>,
    complete: bool,
    started: Instant,
    last_progress: Instant,
    rate_start: Instant,
    rate_paused: Option<Instant>,
    window_blocked: bool,
    paused: Option<Pause>,
    wake_at: Option<Instant>,
}

struct Outgoing {
    upload: Option<Box<Incoming>>,
    upload_runnable: bool,
    body: Body,
    remaining: Option<u64>,
    pending: Vec<u8>,
    offset: usize,
    source: Source,
    started: Instant,
    last_progress: Instant,
    sent: u64,
}

type Final = (Outbound, Source);

enum InputStep {
    Pending,
    Progress,
    Reply(Final),
    Uploaded,
}

fn read_limit(remaining: Option<u64>) -> usize {
    remaining.unwrap_or(CHUNK as u64).min(CHUNK as u64) as usize
}

fn response_bytes(source: &Source, read_capacity: usize) -> usize {
    let trailers = source
        .trailers
        .as_ref()
        .map_or(0, crate::ResponseTrailers::buffered_bytes);
    source
        .buffered
        .saturating_add(read_capacity)
        .saturating_add(trailers)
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
        let (context, expected, error) = match decoded {
            Ok((_, Some(n))) if end && n != 0 => return Err(frame::PROTOCOL_ERROR),
            Ok((request, length)) => {
                let mut ctx = HttpContext::new(request, request_id);
                turn.fields.start(&mut ctx, turn.config, started);
                (Ok(ctx), length, None)
            }
            Err(status) => (Err(RejectedHead::new(&request_id)), None, Some(status)),
        };
        let mut incoming = Incoming {
            context,
            head_bytes: 0,
            mode: BodyMode::Buffer,
            opening: None,
            error,
            expected,
            received: 0,
            buffered_credit: 0,
            direct: false,
            partial: 0,
            data: VecDeque::new(),
            trailers: Vec::new(),
            response_charge: None,
            complete: end,
            started,
            last_progress: turn.now,
            rate_start: turn.rate_now,
            rate_paused: None,
            window_blocked: false,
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
            incoming.opening = None;
            if let Ok(ctx) = &mut incoming.context {
                ctx.clear_upload();
                if !lease.retain(incoming.head_bytes) {
                    let mut rejected = RejectedHead::new(&ctx.request_id);
                    rejected.observers = ctx.take_phase_observers();
                    incoming.context = Err(rejected);
                    incoming.head_bytes = 0;
                }
            }
        }
        Ok(Self {
            id,
            lease,
            window,
            uncredited: 0,
            ended: end,
            draining: false,
            phase: Phase::Request(Box::new(incoming)),
        })
    }

    pub(super) fn queued(&self) -> usize {
        if let Phase::WebSocket(ws) = &self.phase {
            return ws.data.len();
        }
        self.phase
            .input()
            .map_or(0, |i| i.data.len() + i.buffered_credit)
    }

    pub(super) fn partial_data(&mut self, bytes: usize, now: Instant) {
        if self.ended {
            // DATA after END_STREAM cannot refresh a pending response.
            return;
        }
        if let Some(input) = self.phase.input_mut() {
            if bytes > input.partial {
                input.partial = bytes;
                if !input.phase_pending() {
                    input.last_progress = now;
                }
            }
        }
    }

    pub(super) fn data(&mut self, bytes: &[u8], end: bool, turn: &Turn<'_>) -> Result<(), u32> {
        if self.ended {
            return Err(frame::STREAM_CLOSED);
        }
        self.ended = end;
        if let Phase::WebSocket(ws) = &mut self.phase {
            return ws.enqueue(bytes, &mut self.lease);
        }
        let Some(input) = self.phase.input_mut() else {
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
        // A tunnel has a per-message limit, not a lifetime DATA limit.
        if !input.is_connect() && len > turn.config.max_body_bytes.min(input.mode.body_limit()) {
            input.error = Some(413);
        } else if !bytes.is_empty() && matches!(input.mode, BodyMode::Discard) {
            // The full frame is already validated. Leave queued() unchanged
            // so the session immediately returns credit, including padding.
            input.received = len;
            input.last_progress = turn.now;
        } else if !bytes.is_empty() && input.direct {
            // Hand the borrowed frame straight to the drained writer. A
            // second frame must queue until the next Receive. Keep credit
            // until progress runs, even when a sibling stalls the socket.
            input.direct = false;
            debug_assert!(input.data.is_empty());
            let delivered = input
                .buffer(bytes, turn.config, &mut self.lease)
                .and_then(|()| input.charge(&mut self.lease));
            if let Err(status) = delivered {
                input.mode = BodyMode::Discard;
                input.error = Some(status);
            }
            input.last_progress = turn.now;
        } else if !bytes.is_empty()
            && matches!(input.mode, BodyMode::Buffer)
            && !input.phase_pending()
            && !input.is_connect()
            && input.data.is_empty()
        {
            // Access can suspend before choosing the upload mode. Drain any
            // DATA queued during that wait before appending directly.
            if let Err(status) = input.buffer(bytes, turn.config, &mut self.lease) {
                input.error = Some(status);
            }
            input.last_progress = turn.now;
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
            // Only the phase can make progress while delivery is suspended.
            // Queuing DATA must not keep the access task alive indefinitely.
            if !input.phase_pending() {
                input.last_progress = turn.now;
            }
        }
        Ok(())
    }

    pub(super) fn trailers(&mut self, fields: Option<Fields>, turn: &Turn<'_>) -> Result<(), u32> {
        // RFC 9113 §8.5 permits no additional HEADERS on a CONNECT tunnel.
        if self.is_websocket() {
            return Err(frame::PROTOCOL_ERROR);
        }
        self.data(&[], true, turn)?;
        if let Some(input) = self.phase.input_mut() {
            if let Ok(request) = input.context.as_ref() {
                match fields
                    .ok_or(431u16)
                    .and_then(|fields| message::trailers(fields, request, turn.config))
                {
                    Err(message::PROTOCOL_ERROR) => return Err(frame::PROTOCOL_ERROR),
                    Err(status) => input.error = Some(status),
                    Ok(fields)
                        if input.phase_pending() || matches!(input.mode, BodyMode::Exchange(_)) =>
                    {
                        input.trailers = fields;
                        if input.charge(&mut self.lease).is_err() {
                            input.trailers = Vec::new();
                            input.error = Some(503);
                        }
                    }
                    Ok(_) => {}
                }
            }
        }
        Ok(())
    }

    pub(super) fn wake_before(&self, timeout: Instant) -> Option<Instant> {
        self.phase
            .input()
            .and_then(|i| i.wake_at)
            .filter(|&wake| wake < timeout)
    }

    pub(super) fn timeout_deadline(&self, config: &HttpConfig) -> Instant {
        match &self.phase {
            Phase::Request(input) => input.deadline(config),
            Phase::Response(output) => {
                let deadline = output.deadline(config);
                output
                    .upload
                    .as_ref()
                    .map_or(deadline, |input| deadline.min(input.deadline(config)))
            }
            Phase::WebSocket(ws) => ws.socket.deadline(config),
        }
    }

    pub(super) fn rate_deadline(&self, config: &HttpConfig) -> Option<Instant> {
        self.phase.input().and_then(|i| i.rate_deadline(config))
    }

    pub(super) fn set_upload_window_blocked(
        &mut self,
        blocked: bool,
        now: Instant,
        config: &HttpConfig,
    ) {
        if let Some(input) = self.phase.input_mut() {
            // Exhausting credit cannot postpone an already due deadline.
            if blocked && input.rate_deadline(config).is_some_and(|at| at <= now) {
                return;
            }
            input.window_blocked = blocked;
            input.update_rate_pause(now);
        }
    }

    pub(super) fn wants_window(&self) -> bool {
        if let Phase::WebSocket(ws) = &self.phase {
            return ws.waiting_window;
        }
        matches!(&self.phase, Phase::Response(output)
            if !output.upload_runnable && !output.source.progress.waiting()
                && (output.remaining.is_some() || output.offset < output.pending.len()))
    }

    pub(super) fn is_websocket(&self) -> bool {
        matches!(&self.phase, Phase::WebSocket(_))
            || matches!(&self.phase, Phase::Request(input) if input.opening.is_some()
                || (input.phase_pending() && input.is_connect()))
    }

    pub(super) fn upload_runnable(&self) -> bool {
        matches!(&self.phase, Phase::Response(output) if output.upload_runnable)
    }

    pub(super) fn resume_upload(&mut self) -> bool {
        match &mut self.phase {
            Phase::WebSocket(ws) => std::mem::take(&mut ws.waiting_window),
            Phase::Response(output) if output.upload.is_some() => {
                output.upload_runnable = true;
                true
            }
            _ => false,
        }
    }

    pub(super) fn is_exchange(&self) -> bool {
        self.is_websocket()
            || self
                .phase
                .input()
                .is_some_and(|input| matches!(input.mode, BodyMode::Exchange(_)))
    }

    pub(super) fn needs_waker(&self) -> bool {
        self.is_exchange() || matches!(&self.phase, Phase::Request(input) if input.phase_pending())
    }

    pub(super) fn advance(
        &mut self,
        turn: &mut Turn<'_>,
        out: &mut Vec<u8>,
        conn_window: &mut i64,
        encoder: &mut hpack::Encoder,
    ) -> Outcome {
        let capacity = self.window.min(*conn_window).max(0) as usize;
        if let Phase::WebSocket(ws) = &mut self.phase {
            let step = ws.drive(turn, self.ended, self.draining, capacity.min(CHUNK));
            if !step.finished && !ws.charge(&mut self.lease) {
                return Outcome::Reset(frame::ENHANCE_YOUR_CALM);
            }
            if !step.output.is_empty() || step.finished {
                frame::push(
                    out,
                    frame::DATA,
                    u8::from(step.finished),
                    self.id,
                    &step.output,
                );
                self.window -= step.output.len() as i64;
                *conn_window -= step.output.len() as i64;
            }
            if step.finished {
                return Outcome::Finished;
            }
            return if step.consumed > 0 || !step.output.is_empty() {
                Outcome::Progress
            } else {
                Outcome::Pending
            };
        }
        if let Phase::Request(input) = &mut self.phase {
            let reply = if self.draining && input.is_connect() && input.phase_pending() {
                Err(503)
            } else if input.opening.is_some() && input.error.is_none() {
                match input.open(turn, &mut self.lease, self.draining) {
                    Ok(Opened::Pending) => return Outcome::Pending,
                    Ok(Opened::Ready(headers, socket)) => {
                        match input.switch(headers, socket, turn, &mut self.lease, |fields| {
                            frame::response_headers(out, self.id, false, |out| {
                                encoder.encode_fields(out, 200, fields.iter());
                            });
                        }) {
                            Ok(ws) => {
                                self.phase = Phase::WebSocket(ws);
                                return Outcome::Progress;
                            }
                            Err(status) => Err(status),
                        }
                    }
                    Ok(Opened::Rejected(response, source)) => Ok((response, source)),
                    Err(status) => Err(status),
                }
            } else {
                match input.progress(turn, &mut self.lease, self.ended, || {
                    frame::headers(out, self.id, false, &encoder.encode(100, &[]));
                }) {
                    Ok(InputStep::Pending) => return Outcome::Pending,
                    Ok(InputStep::Progress) => return Outcome::Progress,
                    Ok(InputStep::Reply(reply)) => Ok(reply),
                    Ok(InputStep::Uploaded) => unreachable!("upload completed before response"),
                    Err(status) => Err(status),
                }
            };
            // A refused CONNECT follows the ordinary early-response path.
            input.opening = None;
            // Commit HPACK state only for the chosen response, after the
            // body lease succeeds and immediately before queuing its frames.
            let body = input.reply(reply, turn, &mut self.lease, encoder, self.id, out);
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
            let duplex = input.response_charge.is_some();
            let response = Phase::Response(Outgoing {
                upload: None,
                upload_runnable: duplex,
                body: response.body,
                remaining: response.length,
                pending: Vec::new(),
                offset: 0,
                source,
                started: turn.now,
                last_progress: turn.now,
                sent: 0,
            });
            let request = std::mem::replace(&mut self.phase, response);
            if duplex {
                let (Phase::Request(input), Phase::Response(output)) = (request, &mut self.phase)
                else {
                    unreachable!()
                };
                output.upload = Some(input);
                return Outcome::Progress;
            }
            if !coalesce {
                return Outcome::Progress;
            }
        }
        let Phase::Response(output) = &mut self.phase else {
            unreachable!()
        };
        // Poll both directions once per turn. An upstream write stall must
        // not hide a response, nor a zero response window block the upload.
        if let Some(input) = &mut output.upload {
            match input.progress(turn, &mut self.lease, self.ended, || unreachable!()) {
                Ok(InputStep::Progress) => output.upload_runnable = true,
                Ok(InputStep::Pending) => output.upload_runnable = false,
                Ok(InputStep::Uploaded) => {
                    self.lease.retain(input.response_charge.unwrap());
                    output.upload = None;
                    output.upload_runnable = false;
                }
                Ok(InputStep::Reply(_)) | Err(_) => return Outcome::Reset(frame::CANCEL),
            }
            if turn.write_blocked && output.deadline(turn.config) > turn.now {
                // Do not grow a stalled response queue. Once the upload
                // parks, hold this turn for the reader until writes resume.
                return Outcome::Progress;
            }
        }
        let before = output.sent;
        let result = output.advance(self.id, turn, out, capacity, encoder);
        let sent = (output.sent - before) as i64;
        self.window -= sent;
        *conn_window -= sent;
        // A partial trailer block can outlive a stalled read. A compression
        // reader can also finish the upstream message and publish trailers
        // while the encoded representation still has DATA to send.
        if matches!(result, Outcome::Pending | Outcome::Progress)
            && output
                .source
                .trailers
                .as_ref()
                .is_some_and(|slot| slot.buffered_bytes() != 0)
            && !output.retain_response(&mut self.lease)
        {
            return Outcome::Reset(frame::ENHANCE_YOUR_CALM);
        }
        if output.upload_runnable && matches!(result, Outcome::Pending) {
            Outcome::Progress
        } else {
            result
        }
    }

    pub(super) fn absolute_write_deadline(&self, turn: &Turn<'_>) -> Instant {
        let start = match &self.phase {
            Phase::Response(response) => response.started,
            Phase::Request(_) | Phase::WebSocket(_) => turn.now,
        };
        start + Duration::from_millis(turn.config.write_timeout_ms)
    }

    pub(super) fn expects_continue(&self) -> bool {
        matches!(&self.phase, Phase::Request(i)
            if !self.ended && i.error.is_none() && !i.phase_pending() && i.expects_continue())
    }
}

impl Incoming {
    // Only extended CONNECT survives request decoding. It is a tunnel even
    // before Access resumes and the opening handshake can start.
    fn is_connect(&self) -> bool {
        self.context.as_ref().is_ok_and(|r| r.method == "CONNECT")
    }

    fn phase_pending(&self) -> bool {
        self.context.as_ref().is_ok_and(HttpContext::phase_pending)
    }

    fn expects_continue(&self) -> bool {
        !self.is_connect()
            && self.expected != Some(0)
            && self
                .context
                .as_ref()
                .is_ok_and(|r| r.header("expect").is_some())
    }

    fn begin(&mut self, lease: &mut Lease, turn: &Turn<'_>) -> Result<(), u16> {
        let ctx = self.context.as_mut().expect("decoded request");
        let extended = ctx.method == "CONNECT";
        let upload = !self.complete && !extended;
        let validation = ctx.admit(
            turn.config,
            Some(lease),
            turn.tls.clone(),
            turn.handler,
            upload,
            Some(turn.worker),
        );
        // Cache the charge between callbacks. Access tasks can grow on poll.
        self.head_bytes = ctx.head_bytes();
        validation?;
        if upload && turn.now >= turn.config.body_deadline(self.started) {
            return Err(408);
        }
        self.charge(lease)?;
        if extended {
            if self.complete {
                return Err(400);
            }
            // CONNECT has no HTTP body. Access uses the response wait
            // deadline while Stream::ended tracks the tunnel independently.
            self.complete = true;
        }
        if self.phase_pending() {
            // The session installs the per-stream waker only after insertion.
            self.update_rate_pause(turn.rate_now);
            return Ok(());
        }
        self.begin_content(lease, turn)
    }

    fn begin_content(&mut self, lease: &mut Lease, turn: &Turn<'_>) -> Result<(), u16> {
        if self.is_connect() {
            let ctx = self.context.as_mut().expect("admitted CONNECT");
            self.opening = Some(Opening::after_phases(ctx, turn.handler, turn.now));
            self.head_bytes = ctx.head_bytes();
            self.charge(lease)?;
        } else if !self.complete {
            self.mode = self
                .context
                .as_mut()
                .unwrap()
                .begin_body(turn.handler, self.expected)?;
            self.charge(lease)?;
        }
        Ok(())
    }

    fn retained(&self, exchange_bytes: usize) -> usize {
        crate::upload::retained_bytes(self.head_bytes, self.context.as_ref().ok(), exchange_bytes)
            .saturating_add(self.data.capacity())
            .saturating_add(crate::exchange::trailer_bytes(&self.trailers))
            .saturating_add(self.response_charge.unwrap_or(0))
            .saturating_add(self.opening.as_deref().map_or(0, Opening::buffered_bytes))
    }

    fn charge(&self, lease: &mut Lease) -> Result<(), u16> {
        lease
            .retain(self.retained(self.mode.exchange_bytes()))
            .then_some(())
            .ok_or(503)
    }

    fn deadline(&self, config: &HttpConfig) -> Instant {
        if let Some(opening) = &self.opening {
            return opening.deadline(config);
        }
        self.mode
            .request_deadline(config, self.started, self.last_progress, self.complete)
    }

    // The connection-wide rate clock already excludes connection stalls.
    // Exclude the union of upstream waits and stream stalls exactly once.
    fn update_rate_pause(&mut self, now: Instant) {
        if self.window_blocked || self.paused.is_some() || self.phase_pending() {
            self.rate_paused.get_or_insert(now);
        } else if let Some(start) = self.rate_paused.take() {
            self.rate_start += now.saturating_duration_since(start);
        }
    }

    fn rate_deadline(&self, config: &HttpConfig) -> Option<Instant> {
        if self.complete || self.rate_paused.is_some() || self.opening.is_some() {
            return None;
        }
        config.read_rate_deadline(
            self.rate_start,
            (self.received + self.data.len() + self.partial) as u64,
        )
    }

    // A completed upload returns Uploaded only after the response head has
    // committed. Prior to that the exchange must produce a final response.
    fn progress(
        &mut self,
        turn: &Turn<'_>,
        lease: &mut Lease,
        ended: bool,
        send_continue: impl FnOnce(),
    ) -> Result<InputStep, u16> {
        if let Some(status) = self.error {
            return Err(status);
        }
        self.wake_at = None;
        if self.deadline(turn.config) <= turn.now
            || self
                .rate_deadline(turn.config)
                .is_some_and(|at| at <= turn.rate_now)
        {
            if self.phase_pending() {
                return Err(
                    if !self.complete && turn.now >= turn.config.body_deadline(self.started) {
                        408
                    } else {
                        504
                    },
                );
            }
            let response = self.mode.request_timeout(
                turn.config.body_deadline(self.started),
                turn.now,
                self.complete,
                self.paused,
                turn.write_blocked,
                self.response_charge.is_some(),
            )?;
            return Ok(InputStep::Reply((response.into(), Source::default())));
        }
        if self.phase_pending() {
            let ctx = self.context.as_mut().unwrap();
            let poll = ctx.poll_phase(turn.worker, turn.waker, turn.now, turn.handler);
            self.head_bytes = ctx.head_bytes();
            self.charge(lease)?;
            match poll {
                Poll::Pending => return Ok(InputStep::Pending),
                Poll::Ready(result) => result?,
            }
            self.last_progress = turn.now;
            self.update_rate_pause(turn.rate_now);
            // END_STREAM may have arrived while suspended. An open HEADERS
            // still owns one upload, but the peer no longer needs a 100.
            self.begin_content(lease, turn)?;
            if self.opening.is_some() {
                return Ok(InputStep::Progress);
            }
            if !ended && self.expects_continue() {
                send_continue();
            }
        }
        // Once the last DATA has been delivered, a blocked flush belongs
        // to the response wait. No further Receive is needed to accept FIN.
        let finished = !self.complete && ended && self.data.is_empty();
        if let (false, BodyMode::Exchange(exchange)) = (finished, &mut self.mode) {
            // The upload is drained. A response-only wake still checks
            // deadlines above, but doesn't need another upstream flush.
            if self.direct && !ended {
                return Ok(InputStep::Pending);
            }
            self.direct = false;
            self.buffered_credit = 0;
            if self.complete && !self.trailers.is_empty() {
                exchange.trailers(std::mem::take(&mut self.trailers))?;
            }
            let poll = exchange.poll(turn.worker, turn.waker, self.complete)?;
            if self.response_charge.is_some()
                && self.complete
                && matches!(poll, crate::ExchangePoll::Receive)
            {
                return Ok(InputStep::Uploaded);
            }
            let progress = poll.advance(
                exchange.as_mut(),
                self.complete,
                &mut self.paused,
                turn.rate_now,
            )?;
            self.update_rate_pause(turn.rate_now);
            match progress {
                Progress::Ready(response, source) => {
                    return Ok(InputStep::Reply((response.into(), source)));
                }
                Progress::Receive(paused) => {
                    if paused.is_some() {
                        self.last_progress = turn.now;
                    }
                    self.charge(lease)?;
                    self.direct = !ended
                        && self.response_charge.is_some()
                        && self.data.is_empty()
                        && matches!(&self.mode, BodyMode::Exchange(exchange) if exchange.large_http2_uploads());
                }
                Progress::Wait(wake) => {
                    self.charge(lease)?;
                    self.wake_at = wake;
                    return Ok(InputStep::Pending);
                }
                Progress::Yield => {
                    self.charge(lease)?;
                    return Ok(InputStep::Progress);
                }
            }
        }
        if !self.complete {
            if self.buffered_credit != 0 && !matches!(self.mode, BodyMode::Exchange(_)) {
                // Keep the same per-turn quantum and window-update timing
                // as the streaming path, without moving the bytes again.
                self.buffered_credit = self.buffered_credit.saturating_sub(CHUNK);
                self.last_progress = turn.now;
                return Ok(InputStep::Progress);
            }
            if !self.data.is_empty() {
                self.consume(turn.config, lease)?;
                self.last_progress = turn.now;
                if !ended || !self.data.is_empty() {
                    return Ok(InputStep::Progress);
                }
            }
            if !ended {
                return Ok(InputStep::Pending);
            }
            self.buffered_credit = 0;
            self.complete = true;
            self.last_progress = turn.now;
            if matches!(self.mode, BodyMode::Exchange(_)) {
                self.retain_for_response(turn, lease)?;
                return Ok(InputStep::Progress);
            }
        }
        let reply = self
            .context
            .as_mut()
            .unwrap()
            .finish_multiplexed(turn.handler, std::mem::take(&mut self.mode));
        match StreamReply::try_from(reply)? {
            StreamReply::Pending(exchange) => {
                self.mode = BodyMode::Exchange(exchange);
                self.retain_for_response(turn, lease)?;
                Ok(InputStep::Progress)
            }
            StreamReply::Ready(response, source) => Ok(InputStep::Reply((response, source))),
        }
    }

    fn retain_for_response(&mut self, turn: &Turn<'_>, lease: &mut Lease) -> Result<(), u16> {
        let ctx = self.context.as_mut().unwrap();
        turn.fields.retain_for_response(ctx, turn.config);
        self.head_bytes = ctx.head_bytes();
        self.charge(lease)
    }

    fn buffer(&mut self, bytes: &[u8], config: &HttpConfig, lease: &mut Lease) -> Result<(), u16> {
        let body = &mut self.context.as_mut().unwrap().request.body;
        let capacity = body.capacity();
        let limit = self
            .expected
            .unwrap_or(config.max_body_bytes)
            .min(self.mode.body_limit());
        self.mode.deliver(body, bytes, limit, || {
            lease.buffer_limit().saturating_sub(self.head_bytes)
        })?;
        if body.capacity() != capacity
            && !lease.retain(self.head_bytes.saturating_add(body.capacity()))
        {
            // The shared budget may have changed since buffer_limit().
            body.truncate(self.received);
            body.shrink_to(capacity);
            return Err(503);
        }
        self.received += bytes.len();
        self.buffered_credit += bytes.len();
        Ok(())
    }

    fn consume(&mut self, config: &HttpConfig, lease: &mut Lease) -> Result<(), u16> {
        let (front, _) = self.data.as_slices();
        let chunk = &front[..CHUNK.min(front.len())];
        let request = &mut self.context.as_mut().unwrap().request;
        let limit = self
            .mode
            .body_limit()
            .min(self.expected.unwrap_or(config.max_body_bytes));
        self.mode.deliver(&mut request.body, chunk, limit, || {
            lease
                .buffer_limit()
                .saturating_sub(self.head_bytes)
                .saturating_sub(self.data.len() - chunk.len())
        })?;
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
        encoder: &mut hpack::Encoder,
        stream_id: u32,
        out: &mut Vec<u8>,
    ) -> Option<Final> {
        let (id, head) = match &self.context {
            Ok(ctx) => (ctx.request_id.as_str(), ctx.method == "HEAD"),
            Err(rejected) => (rejected.id(), false),
        };
        let mut duplex = None;
        let result = reply.and_then(|(mut response, mut source)| {
            let (headers, body) = crate::fields::response(
                response.status,
                std::mem::take(&mut response.headers),
                crate::fields::ResponseMode::Http {
                    declaration: source
                        .trailers
                        .as_mut()
                        .and_then(crate::ResponseTrailers::take_declaration),
                    length: response.length,
                    head_only: head,
                },
                id,
            )
            .map_err(|_| invalid_response(source.asynchronous))?;
            let charge = if body {
                response_bytes(&source, read_limit(response.length))
            } else {
                0
            };
            // Encoded fields move to the connection's wire buffer this turn.
            let upload_charge = if let Some(upload) = source.upload.take().filter(|_| body) {
                let bytes = self.retained(upload.buffered_bytes());
                duplex = Some((upload, charge));
                bytes
            } else {
                0
            };
            if !lease.retain(charge.saturating_add(upload_charge)) {
                return Err(503);
            }
            Ok((response.status, headers, body.then_some((response, source))))
        });
        let (status, headers, body) = result.unwrap_or_else(|status| {
            let status = error_status(status);
            let (headers, _) = crate::fields::response(
                status,
                Vec::new(),
                crate::fields::ResponseMode::Http {
                    declaration: None,
                    length: Some(0),
                    head_only: false,
                },
                id,
            )
            .expect("validated internal error");
            (status, headers, None)
        });
        // The ID still belongs to the request until the access log takes it.
        frame::response_headers(out, stream_id, body.is_none(), |out| {
            encoder.encode_fields(out, status, headers.iter());
        });
        if let Some((upload, charge)) = duplex.filter(|_| body.is_some()) {
            self.mode = BodyMode::Exchange(upload);
            self.response_charge = Some(charge);
        }
        self.log(turn, lease, status);
        body
    }

    fn log(&mut self, turn: &mut Turn<'_>, lease: &Lease, status: u16) {
        if let Err(rejected) = &mut self.context {
            // These observers outlive the discarded request. Sample the
            // elapsed time before notifying them, as for a retained head.
            if turn.config.access_log {
                turn.fields.record(
                    turn.logs,
                    turn.config,
                    status,
                    || Err((rejected.id().to_owned(), self.started)),
                    Some(lease),
                    turn.tls.as_ref(),
                );
            }
            rejected.finish(Some(status));
            return;
        }
        // Keep only the original trailer declarations for an ongoing upload.
        if self.response_charge.is_some()
            || turn.config.access_log
            || self.context.as_ref().is_ok_and(|ctx| ctx.phases.is_some())
        {
            turn.fields.record(
                turn.logs,
                turn.config,
                status,
                || {
                    if self.response_charge.is_some() {
                        let ctx = self.context.as_mut().expect("duplex request");
                        let log = ctx.take_for_duplex_log();
                        self.head_bytes = ctx.head_bytes();
                        return Ok(log);
                    }
                    Ok(
                        std::mem::replace(&mut self.context, Err(RejectedHead::default()))
                            .expect("retained request"),
                    )
                },
                Some(lease),
                turn.tls.as_ref(),
            );
        }
    }
}

mod websocket;

impl Outgoing {
    fn retain_response(&mut self, lease: &mut Lease) -> bool {
        let read_capacity = self.pending.capacity().max(read_limit(self.remaining));
        let charge = response_bytes(&self.source, read_capacity);
        if let Some(input) = &mut self.upload {
            input.response_charge = Some(charge);
            input.charge(lease).is_ok()
        } else {
            lease.retain(charge)
        }
    }

    fn deadline(&self, config: &HttpConfig) -> Instant {
        self.source
            .progress
            .deadline(config, self.started, self.sent, Some(self.last_progress))
            .expect("bounded HTTP/2 response timeout")
    }

    fn advance(
        &mut self,
        id: u32,
        turn: &Turn<'_>,
        out: &mut Vec<u8>,
        capacity: usize,
        encoder: &mut hpack::Encoder,
    ) -> Outcome {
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
        let reader = match &mut self.body {
            Body::Bytes(bytes) => {
                if capacity == 0 {
                    return Outcome::Pending;
                }
                let start = self.sent as usize;
                let n = (bytes.len() - start).min(CHUNK).min(capacity);
                let end = start + n == bytes.len();
                frame::push(
                    out,
                    frame::DATA,
                    u8::from(end),
                    id,
                    &bytes[start..start + n],
                );
                self.sent += n as u64;
                self.last_progress = turn.now;
                return if end {
                    Outcome::Finished
                } else {
                    Outcome::Progress
                };
            }
            Body::Reader(reader) => reader,
        };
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
                reader.as_mut(),
                &mut self.pending,
                self.remaining.is_some(),
                self.source.asynchronous,
                turn.now,
            ) {
                BodyRead::Eof => {
                    Self::finish(out, id, &[], self.source.take_trailers(), encoder);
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
        let data = &self.pending[self.offset..self.offset + n];
        if end {
            Self::finish(out, id, data, self.source.take_trailers(), encoder);
        } else {
            frame::push(out, frame::DATA, 0, id, data);
        }
        self.offset += n;
        self.sent += n as u64;
        self.last_progress = turn.now;
        if end {
            Outcome::Finished
        } else {
            Outcome::Progress
        }
    }

    fn finish(
        out: &mut Vec<u8>,
        id: u32,
        data: &[u8],
        trailers: Vec<crate::Header>,
        encoder: &mut hpack::Encoder,
    ) {
        if trailers.is_empty() {
            frame::push(out, frame::DATA, frame::END_STREAM, id, data);
        } else {
            if !data.is_empty() {
                frame::push(out, frame::DATA, 0, id, data);
            }
            frame::response_headers(out, id, true, |out| encoder.encode_trailers(out, &trailers));
        }
    }
}

#[cfg(test)]
mod tests;
