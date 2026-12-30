//! After 101, reuse the HTTP/1 output, short-write, TLS flush and lease paths.
//! There is at most one pending frame. Never resume the HTTP parser.

use super::{ClientIo, Payload, Pending, READ_CHUNK, State, Work};
use crate::websocket::frame::{self, Event};
pub(super) use crate::websocket::local::Socket;
use crate::websocket::local::Turn;
use crate::websocket::{Action, Target, handshake};
use crate::{AccessLog, Handler, HttpConfig, HttpContext, Response};
use std::io;
use std::task::Waker;
use std::time::Instant;

pub(super) enum Next {
    Continue,
    Wait,
    Closed,
}

enum Accepted {
    Local(Box<Socket>, Vec<u8>),
    Proxy(Box<crate::reverse_proxy::Relay>),
}

// A failed switch goes through the ordinary HTTP encoder. Do not apply
// the route's fields a second time to a transport-generated fallback.
pub(super) fn fallback(ctx: &mut HttpContext, status: u16) -> Response {
    ctx.response_headers.take();
    Response::empty(status)
}

impl Socket {
    fn accept(ctx: &mut HttpContext, handler: &dyn Handler) -> Result<Accepted, Response> {
        handler
            .validate_websocket_head(ctx)
            .map_err(Response::empty)?;
        let key = handshake::validate(ctx).map_err(Response::empty)?;
        handshake::check_origin(ctx).map_err(Response::empty)?;
        let upgrade = handler.websocket(ctx)?;
        let session = match upgrade.target {
            Target::Local(session) => session,
            Target::Proxy { relay, .. } => return Ok(Accepted::Proxy(relay)),
        };
        let wire = handshake::response(ctx, key, upgrade.protocol.as_deref())
            .map_err(|status| fallback(ctx, status))?;
        Ok(Accepted::Local(Self::new(session), wire))
    }
}

impl State {
    pub(super) fn upgrade(
        &mut self,
        mut ctx: HttpContext,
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
            match Socket::accept(&mut ctx, handler) {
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
        mut ctx: HttpContext,
        result: Result<Vec<u8>, Response>,
        config: &HttpConfig,
        logs: &mut Vec<AccessLog>,
        buffer_limit: usize,
    ) {
        let result = match result {
            Ok(wire) => Ok((wire, 101)),
            Err(response) if response.status == 426 => {
                // Even non-WebSocket routes can receive a bad version.
                // Keep the required version advertisement if edits overflow.
                let mut wire = handshake::upgrade_required(&ctx);
                if wire.is_err() && ctx.response_headers.take().is_some() {
                    wire = handshake::upgrade_required(&ctx);
                }
                wire.map(|wire| (wire, 426)).map_err(Response::empty)
            }
            Err(response) => Err(response),
        };
        let result = result.and_then(|(wire, status)| {
            let bytes = self.retained_bytes().saturating_add(wire.capacity());
            if bytes > buffer_limit
                || self
                    .lease
                    .as_mut()
                    .is_some_and(|lease| !lease.retain(bytes))
            {
                self.websocket = None;
                self.tunnel = None;
                return Err(fallback(&mut ctx, 503));
            }
            Ok((wire, status))
        });
        let status = match result {
            Ok((wire, status)) => {
                self.close_after_write = status != 101;
                if self.close_after_write {
                    self.input = Vec::new();
                }
                self.output = wire;
                status
            }
            Err(response) => {
                self.input = Vec::new();
                self.close_after_write = true;
                let reply = if (400..=599).contains(&response.status) {
                    Ok(response.into())
                } else {
                    Err(500)
                };
                self.finish_response(ctx, reply, None, config, logs, buffer_limit);
                return;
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
                    socket.on_close(&payload);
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
            let mut tail = None;
            self.output = match socket.send(action, config, now, &mut tail) {
                Ok(wire) => {
                    self.payload = tail.map(Payload::Prefetched);
                    wire
                }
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
