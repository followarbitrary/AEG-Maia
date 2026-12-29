//! Connection-scoped protocol state. Inbound header blocks are decoded in
//! wire order, even for refused streams, to preserve the HPACK dynamic table.

use super::frame::*;
use super::stream::{Outcome, Stream};
use super::{CHUNK, Turn};
use super::{hpack, limits::Limits, ready::Streams};
use crate::HttpConfig;
use crate::admission::{Lease, StreamAdmission};
use std::collections::{HashMap, VecDeque};
use std::time::{Duration, Instant};

const SHUTDOWN_PING: &[u8; 8] = b"MaiaQuit";
const MAX_STREAM_RECEIVE: usize = 128 * 1024;
const MAX_CONNECTION_RECEIVE: usize = 512 * 1024;
// A stalled worker must not indefinitely block later frames on this socket.
// All attempts still share the worker's normal per-tick admission budget.
const MAX_ADMISSION_DEFERRALS: u8 = 4;

pub(super) enum FrameStatus {
    Consumed,
    Deferred,
}

#[derive(Clone, Copy)]
struct Head {
    id: u32,
    end: bool,
    self_dependency: bool,
    started: Instant,
}

struct Block {
    head: Head,
    fragments: usize,
    bytes: Vec<u8>,
}

impl Block {
    fn append(&mut self, fragment: &[u8], limit: usize) {
        // Reserve geometrically up to the advertised field-block cap.
        let len = self.bytes.len() + fragment.len();
        if len > self.bytes.capacity() {
            let target = len.max(2 * self.bytes.capacity()).min(limit);
            self.bytes.reserve_exact(target - self.bytes.len());
        }
        self.bytes.extend_from_slice(fragment);
        self.fragments += 1;
    }
}

pub(super) struct Session {
    pub(super) lease: Lease,
    pub(super) streams: Streams,
    limits: Limits,
    pub(super) output: Vec<u8>,
    pub(super) flushing: HashMap<u32, Lease>,
    pub(super) output_deadline: Option<Instant>,
    // Late frames following local cancellation or tunnel closure still
    // consume receive credit and participate in HPACK decoding.
    resets: VecDeque<u32>,
    pub(super) last: u32,
    pub(super) closing: bool,
    pub(super) drain_until: Option<Instant>,
    pub(super) settings_deadline: Option<Instant>,
    pub(super) initial_settings: bool,
    advertised_connect: bool,
    pub(super) hpack: hpack::Context,
    block: Option<Block>,
    admission_deferrals: u8,
    last_accepted: u32,
    requests: usize,
    final_goaway: bool,
    window: i64,
    initial_window: i64,
    // Only inbound DATA is charged here. The peer's SETTINGS and
    // WINDOW_UPDATE frames affect the two send windows above.
    receive_window: usize,
    stream_receive_limit: usize,
    released: usize,
    credit_start: Option<usize>,
    // Only streams reopening a fully exhausted window need a flush event.
    resume_uploads: Vec<u32>,
}

impl Session {
    pub(super) fn new(lease: Lease) -> Self {
        Self {
            lease,
            streams: Streams::default(),
            limits: Limits::default(),
            output: Vec::new(),
            flushing: HashMap::new(),
            output_deadline: None,
            resets: VecDeque::new(),
            last: 0,
            closing: false,
            drain_until: None,
            settings_deadline: None,
            initial_settings: true,
            advertised_connect: false,
            hpack: hpack::Context::default(),
            block: None,
            admission_deferrals: 0,
            last_accepted: 0,
            requests: 0,
            final_goaway: false,
            window: INITIAL_WINDOW.into(),
            initial_window: INITIAL_WINDOW.into(),
            receive_window: INITIAL_WINDOW as usize,
            stream_receive_limit: INITIAL_WINDOW as usize,
            released: 0,
            credit_start: None,
            resume_uploads: Vec::new(),
        }
    }

    pub(super) fn start(
        &mut self,
        config: &HttpConfig,
        handler: &dyn crate::Handler,
        now: Instant,
    ) {
        let mut settings = [0; 24];
        let mut len = 12;
        settings[1] = 3;
        settings[2..6].copy_from_slice(&config.max_concurrent_streams.to_be_bytes());
        settings[7] = 6;
        settings[8..12].copy_from_slice(&(config.max_header_bytes as u32).to_be_bytes());
        // Leave headroom for buffer growth and sibling connections. The
        // handshake snapshot only sizes the windows. Shared admission still
        // checks actual buffer capacity whenever DATA grows a queue.
        let spare = self
            .lease
            .buffer_limit()
            .saturating_sub(super::minimum_buffer_bytes(config));
        let target = (spare / 2).min(MAX_CONNECTION_RECEIVE);
        let enlarge = target / 2 > INITIAL_WINDOW as usize;
        if enlarge {
            self.stream_receive_limit = (target / 2).min(MAX_STREAM_RECEIVE);
            settings[13] = 4;
            settings[14..18].copy_from_slice(&(self.stream_receive_limit as u32).to_be_bytes());
            len = 18;
        }
        self.advertised_connect = handler.websocket_enabled(config);
        if self.advertised_connect {
            // RFC 8441 §3. Only advertise Extended CONNECT on opted-in listeners.
            settings[len..len + 6].copy_from_slice(&[0, 8, 0, 0, 0, 1]);
            len += 6;
        }
        push(&mut self.output, SETTINGS, 0, 0, &settings[..len]);
        if enlarge {
            // Even streams opened before the SETTINGS ACK can use the new
            // limit. No extra connection credit reaches the wire ahead of it.
            self.grant(0, target - self.receive_window);
        }
        self.settings_deadline = now.checked_add(Duration::from_millis(config.idle_timeout_ms));
    }

    pub(super) fn error(&mut self, code: u32) {
        goaway(&mut self.output, self.last_accepted, code);
        self.closing = true;
        self.settings_deadline = None;
        self.streams = Streams::default();
    }

    pub(super) fn drain(&mut self, turn: &Turn<'_>) {
        if self.drain_until.is_some() || self.closing {
            return;
        }
        if self.streams.is_empty() {
            self.error(NO_ERROR);
            return;
        }
        let timeout = turn
            .config
            .write_timeout_ms
            .max(turn.config.body_timeout_ms);
        self.drain_until = turn.now.checked_add(Duration::from_millis(timeout));
        self.streams.drain_websockets();
        if !self.final_goaway {
            goaway(&mut self.output, MAX_WINDOW, NO_ERROR);
            push(&mut self.output, PING, 0, 0, SHUTDOWN_PING);
        }
    }

    fn finish_drain(&mut self) {
        if !self.final_goaway {
            goaway(&mut self.output, self.last_accepted, NO_ERROR);
            self.final_goaway = true;
        }
        self.closing = self.streams.is_empty();
    }

    fn settings(&mut self, frame: &Frame<'_>) -> Result<(), u32> {
        if frame.flags & ACK != 0 {
            if self.settings_deadline.take().is_none() {
                return Err(PROTOCOL_ERROR);
            }
            return Ok(());
        }
        let mut window = self.initial_window;
        let mut peak = window;
        for entry in frame.payload.chunks_exact(6) {
            let id = u16::from_be_bytes([entry[0], entry[1]]);
            let value = number(&entry[2..]);
            match id {
                1 => self.hpack.encoder.set_capacity(value),
                2 | 8 | 9 if value > 1 => return Err(PROTOCOL_ERROR),
                4 if value > MAX_WINDOW => return Err(FLOW_CONTROL_ERROR),
                4 => {
                    window = value.into();
                    peak = peak.max(window);
                }
                5 if !(16_384..=16_777_215).contains(&value) => return Err(PROTOCOL_ERROR),
                // No push. Our outbound frames never exceed 16 KiB. Unknown
                // settings and advisory header limits are ignored.
                _ => {}
            }
        }
        // Check intermediate overflows as well, without scanning every
        // stream for each repetition of INITIAL_WINDOW_SIZE.
        if window != self.initial_window || peak > self.initial_window {
            self.streams
                .update_windows(window - self.initial_window, peak - self.initial_window)?;
            self.initial_window = window;
        }
        self.initial_settings = false;
        push(&mut self.output, SETTINGS, ACK, 0, &[]);
        Ok(())
    }

    pub(super) fn partial_data(&mut self, id: u32, bytes: usize, turn: &Turn<'_>) {
        if let Some(stream) = self.streams.get_mut(id) {
            stream.partial_data(bytes, turn.now);
            self.streams.refresh(id, turn.config);
        }
    }

    pub(super) fn read_closed(&mut self) {
        // A peer that shut down its write side may still read replies.
        for id in self.streams.open_uploads() {
            self.discard(id);
        }
        self.settings_deadline = None;
        self.final_goaway = true;
        self.closing = self.streams.is_empty();
    }

    fn remember_closed(&mut self, id: u32) {
        if self.resets.len() == 128 {
            self.resets.pop_front();
        }
        self.resets.push_back(id);
    }

    fn reset(&mut self, id: u32, code: u32) {
        self.remember_closed(id);
        reset(&mut self.output, id, code);
    }

    fn discard(&mut self, id: u32) {
        if let Some(stream) = self.streams.remove(id) {
            self.released += stream.queued();
        }
        // Cancellation also releases the proxy identity of a finished
        // response that is still waiting for the batch's socket flush.
        self.flushing.remove(&id);
    }

    fn stream_error(&mut self, id: u32, code: u32) {
        self.reset(id, code);
        self.discard(id);
    }

    fn update_window(&mut self, frame: &Frame<'_>) -> Result<(), u32> {
        let add = i64::from(number(frame.payload) & MAX_WINDOW);
        if frame.id == 0 {
            if add == 0 {
                return Err(PROTOCOL_ERROR);
            }
            if self.window + add > i64::from(MAX_WINDOW) {
                return Err(FLOW_CONTROL_ERROR);
            }
            self.window += add;
        } else if let Some(stream) = self.streams.get_mut(frame.id) {
            if add == 0 {
                self.stream_error(frame.id, PROTOCOL_ERROR);
            } else if stream.window + add > i64::from(MAX_WINDOW) {
                self.stream_error(frame.id, FLOW_CONTROL_ERROR);
            } else {
                let old = stream.window;
                stream.window += add;
                if old <= 0 && stream.window > 0 && stream.wants_window() {
                    self.streams.schedule(frame.id);
                }
            }
        }
        Ok(())
    }

    fn data(&mut self, frame: &Frame<'_>, turn: &Turn<'_>) -> Result<(), u32> {
        let (bytes, _) = frame.fragment()?;
        let len = frame.payload.len();
        self.receive_window = self
            .receive_window
            .checked_sub(len)
            .ok_or(FLOW_CONTROL_ERROR)?;
        if len > 0 {
            // A peer using credit has already received our update, even if
            // TLS still has unrelated records queued for transport.
            self.streams.resume_rates(turn.now);
        }
        if self.receive_window == 0 {
            self.streams.pause_rates(turn.now);
        }
        let rate_now = self.streams.rate_now(turn.now);
        let Some(stream) = self.streams.get_mut(frame.id) else {
            if !self.resets.contains(&frame.id) {
                self.reset(frame.id, STREAM_CLOSED);
            }
            self.released += len;
            return Ok(());
        };
        // Include padding. On stream overflow, discard() returns the older
        // queued bytes, and this frame returns its own connection credit.
        let before = stream.queued();
        stream.uncredited += len;
        let result = if stream.uncredited > self.stream_receive_limit {
            Err(FLOW_CONTROL_ERROR)
        } else {
            stream.data(bytes, frame.flags & END_STREAM != 0, turn)
        };
        if let Err(code) = result {
            self.stream_error(frame.id, code);
            self.released += len;
            return Ok(());
        }
        let held = stream.queued() - before;
        let exhausted = stream.uncredited == self.stream_receive_limit;
        if len > 0 && (exhausted || !self.resume_uploads.is_empty()) {
            // New DATA proves that a queued TLS record reached this peer.
            stream.set_upload_window_blocked(exhausted, rate_now, turn.config);
        }
        // Padding uses flow credit but is never handed to the application.
        self.released += len - held;
        if !stream.ended {
            self.grant(frame.id, len - held);
        }
        self.streams.refresh(frame.id, turn.config);
        self.streams.notify(frame.id);
        Ok(())
    }

    pub(super) fn input_fits(&self, bytes: usize) -> bool {
        self.lease.covers(
            super::connection_reserve()
                + self.block_capacity()
                + self.output.capacity().saturating_sub(CHUNK)
                + self.hpack.extra_capacity()
                + bytes,
        )
    }

    fn field_block(
        &mut self,
        head: Head,
        fragment: &[u8],
        unread: usize,
        turn: &mut Turn<'_>,
    ) -> Result<FrameStatus, u32> {
        let Head {
            id,
            end,
            self_dependency,
            started,
        } = head;
        let reject = self.drain_until.is_some()
            || self.final_goaway
            || self.streams.len() >= turn.config.max_concurrent_streams as usize;
        // Try before mutating HPACK, last stream ID or the partial block. On
        // contention the complete final frame stays in the charged input.
        let lease = if id > self.last && !self_dependency && !reject {
            // The lock may still be busy at the end of this turn. Only
            // park bytes we can cover even without any new buffer credit.
            let can_defer =
                self.admission_deferrals < MAX_ADMISSION_DEFERRALS && self.input_fits(unread);
            match self
                .lease
                .try_for_stream(StreamAdmission::Http2 { can_defer })
            {
                Ok(lease) => lease,
                Err(_) => {
                    self.admission_deferrals += 1;
                    return Ok(FrameStatus::Deferred);
                }
            }
        } else {
            None
        };
        self.admission_deferrals = 0;
        let mut block = self.block.take();
        let bytes = if let Some(block) = &mut block {
            block.append(fragment, turn.config.max_header_bytes.max(MAX_FRAME));
            &block.bytes[..]
        } else {
            fragment
        };
        // Preserve connection-wide compression state but avoid materializing
        // an application header list when the stream cannot be dispatched.
        let active = if id <= self.last {
            self.streams.get_mut(id)
        } else {
            None
        };
        let retain = lease.is_some() || (active.is_some() && end && !self_dependency);
        let fields = self
            .hpack
            .decoder
            .decode(
                bytes,
                if retain {
                    turn.config.max_header_bytes
                } else {
                    0
                },
            )
            .map_err(|_| COMPRESSION_ERROR)?;
        if let Some(stream) = active {
            if self_dependency || !end {
                self.stream_error(id, PROTOCOL_ERROR);
            } else if let Err(code) = stream.trailers(fields, turn) {
                self.stream_error(id, code);
            } else {
                self.streams.refresh(id, turn.config);
                self.streams.notify(id);
            }
            return Ok(FrameStatus::Consumed);
        }
        if id <= self.last {
            if self.resets.contains(&id) {
                return Ok(FrameStatus::Consumed);
            }
            return Err(PROTOCOL_ERROR);
        }
        self.last = id;
        if self_dependency {
            self.reset(id, PROTOCOL_ERROR);
            return Ok(FrameStatus::Consumed);
        }
        let Some(lease) = lease else {
            self.reset(id, REFUSED_STREAM);
            return Ok(FrameStatus::Consumed);
        };
        self.last_accepted = id;
        turn.rate_now = self.streams.rate_now(turn.now);
        let decoded = fields.ok_or(431u16).and_then(|fields| {
            super::message::request(
                fields,
                turn.tls.is_some(),
                turn.config,
                self.advertised_connect,
            )
        });
        let stream = match Stream::new(id, decoded, end, started, self.initial_window, lease, turn)
        {
            Ok(stream) => stream,
            Err(code) => {
                self.reset(id, code);
                return Ok(FrameStatus::Consumed);
            }
        };
        if stream.expects_continue() {
            headers(
                &mut self.output,
                id,
                false,
                &self.hpack.encoder.encode(100, &[]),
            );
        }
        self.streams.insert(stream, turn.config);
        self.requests = self.requests.saturating_add(1);
        let max = turn.config.keep_alive_max_requests;
        if !turn.config.keep_alive || (max != 0 && self.requests >= max) {
            // A request-count limit retires the connection for new streams.
            // Only worker shutdown should put a live tunnel on a drain timer.
            if self.streams.has_websockets() {
                self.finish_drain();
            } else {
                self.drain(turn);
            }
        }
        Ok(FrameStatus::Consumed)
    }

    pub(super) fn frame(
        &mut self,
        frame: Frame<'_>,
        started: Instant,
        unread: usize,
        turn: &mut Turn<'_>,
    ) -> Result<FrameStatus, u32> {
        let id = frame.id;
        // A deferred frame remains at the front of the transport input.
        // It already paid the frame, stream and HPACK rate charges.
        if self.admission_deferrals == 0 {
            self.limits.check(&frame, turn.now, turn.config)?;
        }
        if self.initial_settings && (frame.kind != SETTINGS || frame.flags & ACK != 0) {
            return Err(PROTOCOL_ERROR);
        }
        if let Some(block) = &mut self.block {
            if frame.kind != CONTINUATION || block.head.id != id {
                return Err(PROTOCOL_ERROR);
            }
            let limit = turn.config.max_header_bytes.max(MAX_FRAME);
            if block.fragments >= 64 || block.bytes.len() + frame.payload.len() > limit {
                return Err(ENHANCE_YOUR_CALM);
            }
            if frame.flags & END_HEADERS != 0 {
                let head = block.head;
                return self.field_block(head, frame.payload, unread, turn);
            }
            block.append(frame.payload, limit);
            return Ok(FrameStatus::Consumed);
        }
        // No server-initiated streams exist. Only PRIORITY can reference an
        // idle stream without opening it.
        if matches!(frame.kind, RST_STREAM | DATA | WINDOW_UPDATE)
            && id != 0
            && (id % 2 == 0 || id > self.last)
        {
            return Err(PROTOCOL_ERROR);
        }
        match frame.kind {
            SETTINGS => self.settings(&frame)?,
            HEADERS => {
                if id % 2 == 0 {
                    return Err(PROTOCOL_ERROR);
                }
                let (fragment, self_dependency) = frame.fragment()?;
                let head = Head {
                    id,
                    end: frame.flags & END_STREAM != 0,
                    started,
                    self_dependency,
                };
                if frame.flags & END_HEADERS == 0 {
                    self.block = Some(Block {
                        head,
                        fragments: 1,
                        bytes: fragment.to_vec(),
                    });
                } else {
                    return self.field_block(head, fragment, unread, turn);
                }
            }
            CONTINUATION => return Err(PROTOCOL_ERROR),
            DATA => self.data(&frame, turn)?,
            WINDOW_UPDATE => self.update_window(&frame)?,
            RST_STREAM => self.discard(id),
            PRIORITY => {
                let error = if frame.payload.len() != 5 {
                    Some(FRAME_SIZE_ERROR)
                } else if number(frame.payload) & MAX_WINDOW == id {
                    Some(PROTOCOL_ERROR)
                } else {
                    None
                };
                if let Some(code) = error {
                    self.discard(id);
                    self.reset(id, code);
                }
            }
            PING if frame.flags & ACK == 0 => push(&mut self.output, PING, ACK, 0, frame.payload),
            PING if self.drain_until.is_some() && frame.payload == SHUTDOWN_PING => {
                self.finish_drain()
            }
            GOAWAY => self.finish_drain(),
            _ => {}
        }
        Ok(FrameStatus::Consumed)
    }

    fn grant(&mut self, id: u32, bytes: usize) {
        if bytes != 0 {
            self.credit_start.get_or_insert(self.output.len());
            credit(&mut self.output, id, bytes);
        }
    }

    /// Coalesce connection updates per write batch.
    pub(super) fn queue_credit(&mut self) {
        if self.released != 0 && !self.closing {
            let amount = std::mem::take(&mut self.released);
            self.grant(0, amount);
        }
    }

    pub(super) fn written(&mut self, offset: usize) {
        // Read each complete grant directly from the queued frames. This
        // avoids a second queue of per-frame offsets and amounts. Batches
        // without WINDOW_UPDATE never need to inspect their headers.
        let Some(mut cursor) = self.credit_start else {
            return;
        };
        while cursor < offset {
            let Some(frame) = parse(&self.output[cursor..offset]).expect("encoded frame") else {
                break;
            };
            if frame.kind == WINDOW_UPDATE {
                let bytes = number(frame.payload) as usize;
                if frame.id == 0 {
                    self.receive_window += bytes;
                } else if let Some(stream) = self.streams.get_mut(frame.id) {
                    if stream.uncredited == self.stream_receive_limit {
                        self.resume_uploads.push(frame.id);
                    }
                    stream.uncredited -= bytes;
                }
            }
            cursor += 9 + frame.payload.len();
        }
        self.credit_start = (cursor < self.output.len()).then_some(cursor);
    }

    pub(super) fn credit_needs_flush(&self) -> bool {
        (self.receive_window != 0 && self.streams.rates_paused()) || !self.resume_uploads.is_empty()
    }

    pub(super) fn credit_flushed(&mut self, turn: &Turn<'_>) {
        if self.receive_window != 0 {
            self.streams.resume_rates(turn.now);
        }
        let now = self.streams.rate_now(turn.now);
        for id in self.resume_uploads.drain(..) {
            if let Some(stream) = self.streams.get_mut(id) {
                if stream.uncredited < self.stream_receive_limit {
                    stream.set_upload_window_blocked(false, now, turn.config);
                    self.streams.refresh(id, turn.config);
                }
            }
        }
    }

    pub(super) fn in_headers(&self) -> bool {
        self.block.is_some()
    }

    pub(super) fn block_capacity(&self) -> usize {
        self.block.as_ref().map_or(0, |b| b.bytes.capacity())
    }

    /// Charge attempts (including Pending) to the turn budget. Senders keep
    /// their place across connection window stalls. Requeue work at the tail.
    pub(super) fn progress(&mut self, turn: &mut Turn<'_>) {
        let cutoff = self.streams.begin_turn(turn.now, super::STREAM_BUDGET);
        for _ in 0..super::STREAM_BUDGET {
            let blocked = self.output.len() >= super::OUTPUT_HIGH_WATER;
            let Some(id) = self
                .streams
                .next(turn.now, self.window, cutoff, self.output.len())
            else {
                break;
            };
            // Expirations run even above the normal write high-water mark.
            // Bound the space occupied by timeout responses on a stalled link.
            if self.output.len() >= super::IO_BUDGET {
                // Stop ordinary frame intake at this threshold. There can
                // be at most one additional reset per remaining stream.
                self.stream_error(id, CANCEL);
                continue;
            }
            let rate_now = self.streams.rate_now(turn.now);
            let coalesce = !blocked && !self.streams.has_senders();
            let (stream, waker) = self.streams.poll(id, turn);
            let before = stream.queued();
            let start = self.output.len();
            let mut local = Turn {
                write_blocked: blocked,
                rate_now,
                coalesce,
                waker: waker.unwrap_or(turn.waker),
                logs: &mut *turn.logs,
                ..*turn
            };
            let outcome = stream.advance(
                &mut local,
                &mut self.output,
                &mut self.window,
                &mut self.hpack.encoder,
            );
            if start != self.output.len() {
                // Only the absolute bound survives after a stream finishes.
                // Rate and idle deadlines use live stream and socket progress.
                let deadline = stream.absolute_write_deadline(turn);
                self.output_deadline = Some(
                    self.output_deadline
                        .map_or(deadline, |old| old.min(deadline)),
                );
            }
            let active = matches!(outcome, Outcome::Progress | Outcome::Pending);
            let released = before - if active { stream.queued() } else { 0 };
            self.released += released;
            if active {
                // A successful lookahead can return Pending when credit is
                // zero. Keep those bytes in the ordered sender queue.
                let runnable = matches!(outcome, Outcome::Progress) || stream.wants_window();
                if !stream.ended {
                    self.grant(id, released);
                }
                self.streams.refresh(id, turn.config);
                if runnable {
                    self.streams.schedule(id);
                }
            } else {
                let mut stream = self.streams.remove(id).unwrap();
                if let Outcome::Reset(code) = outcome {
                    self.reset(id, code);
                } else {
                    if !stream.ended {
                        if stream.is_websocket() {
                            // A Close response already ended the tunnel. Accept a
                            // trailing empty END_STREAM without resetting the peer.
                            self.remember_closed(id);
                        } else {
                            self.reset(id, NO_ERROR);
                        }
                    }
                    // The body and exchange are dropped here. Only the IP
                    // quota remains held through the final downstream flush.
                    stream.lease.retain(0);
                    self.flushing.insert(id, stream.lease);
                }
            }
        }
        if self.final_goaway && self.streams.is_empty() {
            self.closing = true;
        }
    }

    pub(super) fn has_work(&self) -> bool {
        if self.output.len() >= super::OUTPUT_HIGH_WATER {
            self.streams.has_upload_work()
        } else {
            self.streams.has_work(self.window)
        }
    }
}
