//! After 101, reuse the HTTP/1 output, short-write, TLS flush and lease paths.
//! There is at most one pending frame. Never resume the HTTP parser.

use super::{ClientIo, Payload, Pending, READ_CHUNK, State, Work};
use crate::rate::Bucket;
use crate::types::{current_http_date, parse_authority_ref};
use crate::websocket::frame::{self, Decoder, Event};
use crate::websocket::{Action, Message, Session, Target, handshake};
use crate::{AccessLog, Handler, HttpConfig, HttpContext, Response};
use std::io;
use std::task::Waker;
use std::time::{Duration, Instant};

pub(super) struct Socket {
    session: Box<dyn Session>,
    decoder: Decoder,
    frames: Bucket,
    controls: Bucket,
    // Interleaved control frames cannot reset a fragmented message's deadline.
    partial: Option<Instant>,
    close_deadline: Option<Instant>,
    turn: Turn,
}

enum Turn {
    Poll,
    Read,
    // A successful push may have more queued work. Give the peer a chance
    // to send before polling it again, even if the write spanned many ticks.
    ReadAfterPush,
}

pub(super) enum Next {
    Continue,
    Wait,
    Closed,
}

fn check_origin(ctx: &HttpContext) -> Result<(), u16> {
    // Non-browser clients can omit Origin. Never derive the scheme from
    // untrusted forwarding headers or equate an opaque origin with a host.
    let Some(origin) = ctx.header("origin") else {
        return Ok(());
    };
    let (scheme, authority) = origin.split_once("://").ok_or(403u16)?;
    let (expected, port) = if ctx.tls.is_some() {
        ("https", 443)
    } else {
        ("http", 80)
    };
    let origin = parse_authority_ref(authority).map_err(|_| 403u16)?;
    let host = parse_authority_ref(ctx.host().ok_or(400u16)?).map_err(|_| 400u16)?;
    if !scheme.eq_ignore_ascii_case(expected)
        || origin.host != host.host
        || origin.port.unwrap_or(port) != host.port.unwrap_or(port)
    {
        return Err(403);
    }
    Ok(())
}

enum Accepted {
    Local(Box<Socket>, Vec<u8>),
    Proxy(Box<crate::reverse_proxy::Relay>),
}

impl Socket {
    fn accept(ctx: &HttpContext, handler: &dyn Handler) -> Result<Accepted, Response> {
        handler.validate_head(ctx).map_err(Response::empty)?;
        let key = handshake::validate(ctx).map_err(Response::empty)?;
        check_origin(ctx).map_err(Response::empty)?;
        let upgrade = handler.websocket(ctx)?;
        let session = match upgrade.target {
            Target::Local(session) => session,
            Target::Proxy(relay) => return Ok(Accepted::Proxy(relay)),
        };
        let wire =
            handshake::response(ctx, key, upgrade.protocol.as_deref()).map_err(Response::empty)?;
        Ok(Accepted::Local(
            Box::new(Self {
                session,
                decoder: Decoder::default(),
                frames: Bucket::default(),
                controls: Bucket::default(),
                partial: None,
                close_deadline: None,
                turn: Turn::Poll,
            }),
            wire,
        ))
    }

    pub(super) fn on_yield(&mut self) {
        // The scheduler merges concurrent wakes. An empty poll is stale
        // after a yield, but a prior push must still give the peer a turn.
        if matches!(self.turn, Turn::Read) {
            self.turn = Turn::Poll;
        }
    }

    pub(super) fn buffered_bytes(&self) -> usize {
        self.decoder
            .buffered_bytes()
            .saturating_add(self.session.buffered_bytes())
    }

    pub(super) fn deadline(&self, config: &HttpConfig, idle: Instant) -> Instant {
        if let Some(end) = self.close_deadline {
            return end.min(idle);
        }
        let Some(start) = self.partial else {
            return idle;
        };
        idle.min(config.body_deadline(start)).min(
            config
                .read_rate_deadline(start, self.decoder.message_bytes() as u64)
                .unwrap_or(idle),
        )
    }

    fn receive(
        &mut self,
        input: &mut &[u8],
        config: &HttpConfig,
        now: Instant,
    ) -> Result<Option<Event>, u16> {
        let event = self.decoder.read(input, config.max_body_bytes)?;
        if self.decoder.in_progress() {
            self.partial.get_or_insert(now);
        } else {
            self.partial = None;
        }
        if let Some(event) = &event {
            self.frames
                .charge(now, config.max_frames_per_sec, 1, 1008u16)?;
            if matches!(event, Event::Ping(_) | Event::Pong(_) | Event::Close(_)) {
                self.controls
                    .charge(now, config.max_control_frames_per_sec, 1, 1008u16)?;
            }
        }
        Ok(event)
    }

    fn send(
        &mut self,
        action: Action,
        config: &HttpConfig,
        now: Instant,
        payload: &mut Option<Payload>,
    ) -> Result<Vec<u8>, u16> {
        let (op, data) = match action {
            Action::None => return Ok(Vec::new()),
            Action::Send(Message::Text(s)) => (frame::TEXT, s.into_bytes()),
            Action::Send(Message::Binary(bytes)) => (frame::BINARY, bytes),
            Action::Ping(bytes) if bytes.len() <= 125 => (frame::PING, bytes),
            Action::Close { code, reason }
                if frame::valid_close_code(code) && code != 1010 && reason.len() <= 123 =>
            {
                let mut payload = code.to_be_bytes().to_vec();
                payload.extend_from_slice(reason.as_bytes());
                self.close_deadline =
                    Some(now + Duration::from_millis(config.idle_timeout_ms.min(5000)));
                (frame::CLOSE, payload)
            }
            _ => return Err(1011),
        };
        if op < frame::CLOSE && data.len() > config.max_body_bytes {
            return Err(1011);
        }
        if data.len() > 2048 {
            let head = frame::header(op, data.len(), 0);
            *payload = Some(Payload::Prefetched(data));
            return Ok(head);
        }
        Ok(frame::encode(op, &data))
    }
}

impl State {
    pub(super) fn upgrade(
        &mut self,
        ctx: HttpContext,
        handler: &dyn Handler,
        config: &HttpConfig,
        logs: &mut Vec<AccessLog>,
        buffer_limit: usize,
    ) {
        self.request_started = None;
        // Shed the HTTP head and retain only a possible frame suffix.
        self.input.drain(..self.input_start);
        self.input_start = 0;
        self.input.shrink_to_fit();
        let result = if self.draining {
            Err(Response::empty(503))
        } else {
            match Socket::accept(&ctx, handler) {
                Ok(Accepted::Local(socket, wire)) => {
                    self.websocket = Some(socket);
                    Ok(wire)
                }
                Ok(Accepted::Proxy(relay)) => {
                    // Keep the context until the backend handshake validates.
                    // Every non-101 response closes the HTTP connection.
                    self.close_after_write = true;
                    self.pending = Some(Pending {
                        ctx,
                        exchange: Work::WebSocket(relay),
                    });
                    return;
                }
                Err(response) => Err(response),
            }
        };
        self.finish_upgrade(ctx, result, config, logs, buffer_limit);
    }

    pub(super) fn finish_upgrade(
        &mut self,
        ctx: HttpContext,
        result: Result<Vec<u8>, Response>,
        config: &HttpConfig,
        logs: &mut Vec<AccessLog>,
        buffer_limit: usize,
    ) {
        let result = result.and_then(|wire| {
            let bytes = self.retained_bytes().saturating_add(wire.capacity());
            if bytes > buffer_limit
                || self
                    .lease
                    .as_mut()
                    .is_some_and(|lease| !lease.retain(bytes))
            {
                self.websocket = None;
                self.tunnel = None;
                return Err(Response::empty(503));
            }
            Ok(wire)
        });
        let status = match result {
            Ok(wire) => {
                self.close_after_write = false;
                self.output = wire;
                101
            }
            Err(response) => {
                self.input = Vec::new();
                self.close_after_write = true;
                if response.status != 426 || !crate::types::valid_header_value(&ctx.request_id) {
                    let reply = if (400..=599).contains(&response.status) {
                        Ok(response.into())
                    } else {
                        Err(500)
                    };
                    self.finish_response(ctx, reply, None, config, logs, buffer_limit);
                    return;
                }
                // Upgrade and Connection are transport-owned fields.
                self.output = format!(
                    "HTTP/1.1 426 Upgrade Required\r\nUpgrade: websocket\r\nConnection: Upgrade, close\r\nSec-WebSocket-Version: 13\r\nContent-Length: 0\r\nX-Request-Id: {}\r\nDate: {}\r\n\r\n",
                    ctx.request_id, current_http_date()
                ).into_bytes();
                426
            }
        };
        self.requests_handled = self.requests_handled.saturating_add(1);
        self.access_fields.record(
            logs,
            config,
            status,
            || Ok(ctx),
            self.lease.as_ref(),
            self.tls.as_ref(),
        );
    }

    fn fail_websocket(&mut self, code: u16) -> Next {
        if self.websocket.as_ref().unwrap().close_deadline.is_some() {
            return Next::Closed;
        }
        // A protocol failure is terminal. Flush just one Close, without
        // attempting to resynchronize or waiting for an acknowledgement.
        self.websocket = None;
        self.payload = None;
        self.input = Vec::new();
        self.input_start = 0;
        self.close_after_write = true;
        self.output = frame::encode(frame::CLOSE, &code.to_be_bytes());
        Next::Continue
    }

    pub(super) fn advance_websocket(
        &mut self,
        stream: &mut impl ClientIo,
        config: &HttpConfig,
        now: Instant,
        io_left: &mut usize,
        buffer_limit: usize,
    ) -> Next {
        let expired = self.io_deadline(config).is_some_and(|end| now >= end);
        let socket = self.websocket.as_mut().unwrap();
        let closing = socket.close_deadline.is_some();
        if self.drain_deadline.is_some_and(|end| now >= end) || (closing && expired) {
            return Next::Closed;
        }
        let mut action = Action::None;
        if !closing && (self.draining || expired) {
            self.last_activity = now;
            action = Action::Close {
                code: 1001,
                reason: String::new(),
            };
        } else if !closing && matches!(socket.turn, Turn::Poll) {
            // Alternate with reads so a busy application cannot starve the peer.
            action = socket
                .session
                .poll_outbound(self.waker.as_ref().unwrap_or(Waker::noop()));
            socket.turn = if matches!(action, Action::None) {
                Turn::Read
            } else {
                Turn::ReadAfterPush
            };
        } else {
            let result = if self.input.is_empty() {
                // Decode directly from scratch, retaining only a coalesced
                // suffix. Spare decoder capacity must not consume read credit.
                let mut buf = [0; READ_CHUNK];
                let count = (*io_left).min(READ_CHUNK);
                let n = match stream.read(&mut buf[..count]) {
                    Ok(0) => return Next::Closed,
                    Ok(n) => n,
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => return Next::Continue,
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                        let repoll = !closing && matches!(socket.turn, Turn::ReadAfterPush);
                        socket.turn = Turn::Poll;
                        return if repoll { Next::Continue } else { Next::Wait };
                    }
                    Err(_) => return Next::Closed,
                };
                *io_left -= n;
                self.last_activity = now;
                self.last_read = now;
                let mut bytes = &buf[..n];
                let event = socket.receive(&mut bytes, config, now);
                self.input.extend_from_slice(bytes);
                event
            } else {
                let mut bytes = &self.input[self.input_start..];
                let event = socket.receive(&mut bytes, config, now);
                self.input_start = self.input.len() - bytes.len();
                if bytes.is_empty() {
                    self.input.clear();
                    self.input_start = 0;
                }
                event
            };
            socket.turn = Turn::Poll;
            match result {
                Err(code) => return self.fail_websocket(code),
                Ok(Some(Event::Close(payload))) => {
                    let (code, reason) = match payload.as_slice() {
                        [a, b, rest @ ..] => (
                            Some(u16::from_be_bytes([*a, *b])),
                            std::str::from_utf8(rest).expect("validated reason"),
                        ),
                        _ => (None, ""),
                    };
                    socket.session.on_close(code, reason);
                    if closing {
                        return Next::Closed;
                    }
                    self.close_after_write = true;
                    self.output = frame::encode(frame::CLOSE, &payload);
                }
                Ok(Some(Event::Ping(data))) => self.output = frame::encode(frame::PONG, &data),
                Ok(Some(Event::Pong(data))) if !closing => socket.session.on_pong(&data),
                Ok(Some(Event::Message(msg))) if !closing => {
                    action = socket.session.on_message(msg)
                }
                _ => {}
            }
        }
        if !matches!(action, Action::None) {
            self.output = match socket.send(action, config, now, &mut self.payload) {
                Ok(wire) => wire,
                Err(code) => return self.fail_websocket(code),
            };
        }
        if self.retained_bytes() > buffer_limit {
            self.input.drain(..self.input_start);
            self.input_start = 0;
            self.input.shrink_to_fit();
            self.websocket.as_mut().unwrap().decoder.trim_spare();
            if let Some(Payload::Prefetched(bytes)) = &mut self.payload {
                bytes.shrink_to_fit();
            }
            if self.retained_bytes() > buffer_limit {
                return self.fail_websocket(1013);
            }
        }
        Next::Continue
    }
}
