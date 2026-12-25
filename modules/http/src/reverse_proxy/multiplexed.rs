//! Extended CONNECT over worker-local, multiplexed HTTP/2 and HTTP/3 origins.
mod shared;
use super::{
    ExchangeContext, ExchangePoll, Peer, Permit, Relay, RelayPoll, Socket, gateway_error, request,
};
use crate::fields::Field;
use crate::types::{
    MAX_HEADERS, MAX_RESPONSE_HEADER_BYTES, forbidden_response_header, is_token, valid_h2_h3_field,
};
use crate::websocket::handshake;
use crate::wire::ClientIo;
use crate::{Header, HttpContext, StreamResponse, WebSocketUpstream};
use shared::{Checkout, Flight, Route, Signal, Stream, Waiter};
pub(super) use shared::{Registry, Shared};
use std::io::{self, Read, Write};
use std::sync::Arc;
use std::task::Waker;
use std::time::Instant;

type RequestField<'a> = (&'a [u8], &'a [u8]);
pub(crate) type RequestFields<'a> = &'a [RequestField<'a>];

/// The connection owns framing, compression state and flow control. A
/// stream remains addressable until release, even after a terminal error,
/// so retry policy can always check whether any CONNECT bytes were sent.
/// A drive error is connection-wide. Stream errors surface on stream I/O.
pub(crate) trait Multiplexer: Send {
    fn open(&mut self, request: RequestFields<'_>, waker: &Waker) -> io::Result<Option<u64>>;
    fn reusable(&self) -> bool;
    fn release(&mut self, id: u64);
    fn poll_head(&mut self, id: u64) -> io::Result<Option<Vec<Field>>>;
    fn read(&mut self, id: u64, buf: &mut [u8]) -> io::Result<usize>;
    fn write(&mut self, id: u64, buf: &[u8]) -> io::Result<usize>;
    fn flush(&mut self, id: u64) -> io::Result<()>;
    fn drive(&mut self) -> io::Result<()>;
    fn interest(&mut self, id: u64, read: bool, write: bool);
    fn shutdown(&mut self, id: u64) -> io::Result<()>;
    fn buffered_bytes(&self) -> usize;
    fn deadline(&self) -> Option<Instant> {
        None
    }
    fn started(&self, id: u64) -> bool;
}

/// Check interim response fields or trailers received from the origin.
pub(crate) fn validate_fields(fields: &[Field], trailers: bool) -> io::Result<()> {
    for (name, value) in fields {
        let name = std::str::from_utf8(name).map_err(|_| io::ErrorKind::InvalidData)?;
        let value = std::str::from_utf8(value).map_err(|_| io::ErrorKind::InvalidData)?;
        if !is_token(name)
            || name.bytes().any(|b| b.is_ascii_uppercase())
            || !valid_h2_h3_field(name, value)
            || matches!(
                name,
                "connection"
                    | "content-length"
                    | "keep-alive"
                    | "proxy-connection"
                    | "upgrade"
                    | "transfer-encoding"
                    | "te"
            )
            || (trailers && crate::types::forbidden_trailer(name))
        {
            return Err(io::ErrorKind::InvalidData.into());
        }
    }
    Ok(())
}

pub(super) const TLS_REQUIRED: &str =
    "WebSocket v3 requires TLS on every backend (wss://, https:// or a TLS policy with host:port)";

pub(super) enum Connection {
    Upgrade(Socket),
    Extended(Stream),
}

impl Peer {
    pub(crate) fn buffered_bytes(&self) -> usize {
        match &self.socket {
            Connection::Upgrade(_) => 0,
            Connection::Extended(stream) => stream.buffered_bytes(),
        }
    }

    pub(crate) fn deadline(&self) -> Option<Instant> {
        match &self.socket {
            Connection::Upgrade(_) => None,
            Connection::Extended(stream) => stream.deadline(),
        }
    }

    pub(crate) fn set_interest(&mut self, read: bool, write: bool) {
        match &mut self.socket {
            Connection::Upgrade(s) => s.connection.set_interest(read, write),
            Connection::Extended(stream) => stream.interest(read, write),
        }
    }

    pub(crate) fn drive(&mut self) -> io::Result<()> {
        match &mut self.socket {
            Connection::Upgrade(_) => Ok(()),
            Connection::Extended(stream) => stream.drive(),
        }
    }

    pub(crate) fn shutdown(&mut self, first: bool) -> io::Result<()> {
        match &mut self.socket {
            Connection::Upgrade(s) => {
                if first {
                    s.connection.send_close_notify();
                }
                s.connection.flush()
            }
            Connection::Extended(stream) => stream.shutdown(),
        }
    }
}

impl ClientIo for Peer {
    fn ciphertext_sent(&self) -> Option<u64> {
        match &self.socket {
            Connection::Upgrade(s) => s.connection.ciphertext_sent(),
            Connection::Extended(_) => None,
        }
    }
}

impl Read for Peer {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match &mut self.socket {
            Connection::Upgrade(s) => s.connection.read(buf),
            Connection::Extended(stream) => stream.read(buf),
        }
    }
}

impl Write for Peer {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match &mut self.socket {
            Connection::Upgrade(s) => s.connection.write(buf),
            Connection::Extended(stream) => stream.write(buf),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match &mut self.socket {
            Connection::Upgrade(s) => s.connection.flush(),
            Connection::Extended(stream) => stream.flush(),
        }
    }
}

// Rejection bodies remain bounded while waiting for END_STREAM/FIN.
// This keeps retransmission deadlines under the handshake scheduler until
// a complete HTTP response can be returned on any downstream transport.
const MAX_REJECTION: usize = 64 * 1024;

struct Response {
    status: u16,
    headers: Vec<Header>,
    length: Option<u64>,
    body: Vec<u8>,
}

fn response(ctx: &HttpContext, fields: Vec<Field>) -> Result<Response, u16> {
    let mut iter = fields.into_iter();
    let (name, status) = iter.next().ok_or(502u16)?;
    if name.as_ref() != b":status" || status.len() != 3 || !status.iter().all(u8::is_ascii_digit) {
        return Err(502);
    }
    let status = std::str::from_utf8(&status)
        .ok()
        .and_then(|value| value.parse::<u16>().ok())
        .ok_or(502u16)?;
    if !(200..=599).contains(&status) {
        return Err(502);
    }
    let mut headers = Vec::new();
    let mut length = None;
    let mut protocol = false;
    let mut date = false;
    let mut available = MAX_RESPONSE_HEADER_BYTES - 512;
    for (key, bytes) in iter {
        let name = String::from_utf8(key.into_owned()).map_err(|_| 502u16)?;
        let value = String::from_utf8(bytes).map_err(|_| 502u16)?;
        if !is_token(&name)
            || name.bytes().any(|c| c.is_ascii_uppercase())
            || !valid_h2_h3_field(&name, &value)
        {
            return Err(502);
        }
        available = available
            .checked_sub(name.len() + value.len() + 4)
            .ok_or(502u16)?;
        if name == "content-length" {
            if status < 300 || length.is_some() || !value.bytes().all(|b| b.is_ascii_digit()) {
                return Err(502);
            }
            let n = value.parse::<u64>().map_err(|_| 502u16)?;
            if status != 304 && n > MAX_REJECTION as u64 {
                return Err(502);
            }
            length = Some(n);
            continue;
        }
        // Refusals can declare trailers. Their values are validated by the
        // transport and consumed before EOF, not added to the client head.
        if name == "trailer" && status >= 300 {
            for field in value.split(',').map(|s| s.trim_matches([' ', '\t'])) {
                if !is_token(field)
                    || crate::types::forbidden_trailer(field)
                    || field.eq_ignore_ascii_case("http2-settings")
                {
                    return Err(502);
                }
            }
            continue;
        }
        if forbidden_response_header(&name)
            || (name == "date" && std::mem::replace(&mut date, true))
        {
            return Err(502);
        }
        if request::hop_by_hop(&name) || matches!(name.as_str(), "host" | "x-request-id") {
            continue;
        }
        if handshake::websocket_field(&name) {
            if status < 300 {
                if protocol
                    || name != "sec-websocket-protocol"
                    || !handshake::valid_protocol(ctx, &value)
                {
                    return Err(502);
                }
                protocol = true;
            } else if name != "sec-websocket-version" {
                continue;
            }
        }
        if headers.len() >= MAX_HEADERS - 5 {
            return Err(502);
        }
        headers.push(Header { name, value });
    }
    Ok(Response {
        status,
        headers,
        length,
        body: Vec::new(),
    })
}

pub(super) struct Opening {
    version: WebSocketUpstream,
    fields: Vec<Field>,
    stream: Option<Stream>,
    flight: Option<Arc<Flight>>,
    waiting: Option<Waiter>,
    fresh: bool,
    rejection: Option<Response>,
}

impl Opening {
    pub(super) fn new(version: WebSocketUpstream, fields: Vec<Field>) -> Box<Self> {
        Box::new(Self {
            version,
            fields,
            stream: None,
            flight: None,
            waiting: None,
            fresh: false,
            rejection: None,
        })
    }

    pub(super) fn cancel(&mut self) {
        self.stream = None;
        self.flight = None;
        self.waiting = None;
        self.fresh = false;
        self.rejection = None;
    }

    pub(super) fn buffered_bytes(&self) -> usize {
        let mut bytes = self.fields.capacity() * size_of::<Field>();
        for (name, value) in &self.fields {
            bytes += name.len() + value.capacity();
        }
        if let Some(reply) = &self.rejection {
            bytes += reply.headers.capacity() * size_of::<Header>() + reply.body.capacity();
            for header in &reply.headers {
                bytes += header.name.capacity() + header.value.capacity();
            }
        }
        bytes.saturating_add(self.stream.as_ref().map_or(0, |s| s.buffered_bytes()))
    }

    // Retain the original fields for failover; both encoders borrow the
    // exact same payloads, including when checkout probes multiple sockets.
    fn request<'a>(
        original: &'a [Field],
        authority: &'a str,
    ) -> Result<Vec<RequestField<'a>>, u16> {
        let mut fields = Vec::with_capacity(original.len() + 1);
        fields.push((b":authority".as_slice(), authority.as_bytes()));
        fields.extend(
            original
                .iter()
                .map(|(name, value)| (name.as_ref(), value.as_slice())),
        );
        let size: usize = fields.iter().map(|(k, v)| k.len() + v.len() + 32).sum();
        if size > request::MAX_HEAD_BYTES {
            return Err(431);
        }
        Ok(fields)
    }

    fn connect(
        &mut self,
        relay: &mut Relay,
        worker: &ExchangeContext,
        waker: &Waker,
    ) -> Result<Option<ExchangePoll>, u16> {
        let origin = &relay.origin;
        let dial = &mut relay.dial;
        let pool = &worker.upstreams;
        // DNS completion belongs to the downstream task, including when
        // connection-bound credentials require a private transport.
        if self.flight.is_none() && !dial.resolve(origin, worker, waker)? {
            return Ok(Some(ExchangePoll::Wait(Some(dial.wake_at))));
        }
        let mut request = None;
        if relay.poolable && self.flight.is_none() && !self.fresh {
            if self.waiting.as_ref().is_some_and(Waiter::pending) {
                return Ok(Some(ExchangePoll::Wait(Some(dial.deadline))));
            }
            self.waiting = None;
            let peers = dial.candidates();
            let route = Route {
                key: origin.key.clone(),
                version: self.version,
                endpoint: *peers.first().ok_or(502u16)?,
            };
            let fields = Self::request(&self.fields, &origin.key.authority)?;
            match pool
                .extended
                .checkout(route, peers, &fields, waker)
                .map_err(gateway_error)?
            {
                Checkout::Open(stream) => {
                    dial.reused = true;
                    self.stream = Some(stream);
                    return Ok(None);
                }
                Checkout::Dial(flight) => {
                    self.flight = Some(flight);
                    request = Some(fields);
                }
                Checkout::Wait(waiter) => {
                    self.waiting = Some(waiter);
                    return Ok(Some(ExchangePoll::Wait(Some(dial.deadline))));
                }
            }
        }
        let signal = Arc::new(Signal::default());
        let notify = Waker::from(signal.clone());
        let (io, permit, endpoint): (Box<dyn Multiplexer>, Permit, _) = match self.version {
            WebSocketUpstream::V1 => unreachable!("HTTP/1 uses Upgrade"),
            WebSocketUpstream::V2 => {
                if relay.socket.is_none() {
                    relay.socket = dial.poll(origin, None, false, true, worker, waker)?;
                }
                let Some(socket) = relay.socket.as_ref() else {
                    return Ok(Some(ExchangePoll::Wait(Some(dial.wake_at))));
                };
                if origin.tls.is_some() {
                    if !socket.connection.tls_ready().map_err(gateway_error)? {
                        return Ok(Some(ExchangePoll::Wait(Some(dial.setup_deadline))));
                    }
                    let tls = socket.connection.tls_info().ok_or(502u16)?;
                    if tls.negotiated_alpn.as_deref() != Some(b"h2") {
                        return Err(502);
                    }
                }
                let socket = relay.socket.take().unwrap();
                let client = crate::v2::client::Client::new(socket.connection, &notify)
                    .map_err(gateway_error)?;
                (Box::new(client), socket._descriptor, socket.endpoint)
            }
            WebSocketUpstream::V3 => {
                let Some((connection, permit, endpoint)) = dial.quic(origin, worker, &notify)?
                else {
                    return Ok(Some(ExchangePoll::Wait(Some(dial.wake_at))));
                };
                let client =
                    crate::v3::client::Client::new(connection, &notify).map_err(gateway_error)?;
                (Box::new(client), permit, endpoint)
            }
        };
        let route = Route {
            key: origin.key.clone(),
            version: self.version,
            endpoint,
        };
        let fields = match request {
            Some(fields) => fields,
            None => Self::request(&self.fields, &origin.key.authority)?,
        };
        self.stream = Some(
            Stream::first(worker, route, signal, io, permit, &fields, waker)
                .map_err(gateway_error)?,
        );
        Ok(None)
    }

    fn poll(
        &mut self,
        relay: &mut Relay,
        worker: &ExchangeContext,
        waker: &Waker,
        ctx: &HttpContext,
    ) -> Result<RelayPoll, u16> {
        // A sibling can flush queued HEADERS between our polls. Recheck
        // commitment before the timeout path makes any failover decision.
        if !relay.started && self.stream.as_ref().is_some_and(Stream::started) {
            relay.started = true;
            self.fields = Vec::new();
        }
        if !relay.started && Instant::now() >= relay.dial.setup_deadline {
            return Err(504);
        }
        if self.stream.is_none() {
            if let Some(wait) = self.connect(relay, worker, waker)? {
                return Ok(RelayPoll::Http(wait));
            }
        }
        let io = self.stream.as_ref().expect("connected");
        if self.rejection.is_none() {
            let head = io.poll_head();
            // Check commitment even on an error in this same callback.
            if io.started() && !relay.started {
                relay.started = true;
                self.fields = Vec::new();
                if relay.poolable && !relay.dial.reused && head.is_ok() {
                    io.publish(worker);
                }
                self.flight = None;
            }
            let Some(fields) = head.map_err(gateway_error)? else {
                let mut deadline = io.deadline();
                if !relay.started {
                    let end = relay.dial.setup_deadline;
                    deadline = Some(deadline.map_or(end, |at| at.min(end)));
                }
                return Ok(RelayPoll::Http(ExchangePoll::Wait(deadline)));
            };
            if !relay.started {
                return Err(502);
            }
            let reply = response(ctx, fields)?;
            if reply.status < 300 {
                let mut selected = relay.selected.take().expect("selected WebSocket origin");
                selected.record(true, Instant::now());
                let peer = Box::new(Peer {
                    socket: Connection::Extended(self.stream.take().unwrap()),
                    _worker: relay.worker_slot.take().expect("worker permit"),
                    _group: relay.group_slot.take().expect("group permit"),
                    _selected: selected,
                });
                return Ok(RelayPoll::Switched {
                    peer,
                    headers: reply.headers,
                    tail: Vec::new(),
                });
            }
            self.rejection = Some(reply);
        }
        let reply = self.rejection.as_mut().unwrap();
        io.drive().map_err(gateway_error)?;
        let mut bytes = [0; 8192];
        for _ in 0..4 {
            let n = match io.read(&mut bytes) {
                Ok(n) => n,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    io.interest(true, false);
                    return Ok(RelayPoll::Http(ExchangePoll::Wait(io.deadline())));
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(gateway_error(e)),
            };
            if n == 0 {
                if reply.status != 304
                    && reply
                        .length
                        .is_some_and(|len| len != reply.body.len() as u64)
                {
                    return Err(502);
                }
                let reply = self.rejection.take().unwrap();
                let length = if reply.status == 304 {
                    reply.length
                } else {
                    Some(reply.body.len() as u64)
                };
                relay
                    .selected
                    .take()
                    .unwrap()
                    .report(reply.status < 500, Instant::now());
                self.stream = None;
                return Ok(RelayPoll::Http(ExchangePoll::Ready {
                    buffered_bytes: reply.body.capacity(),
                    response: StreamResponse::new(
                        reply.status,
                        reply.headers,
                        length,
                        io::Cursor::new(reply.body),
                    ),
                }));
            }
            if reply.status == 304
                || reply.body.len() + n > MAX_REJECTION
                || reply
                    .length
                    .is_some_and(|len| len < (reply.body.len() + n) as u64)
            {
                return Err(502);
            }
            reply.body.extend_from_slice(&bytes[..n]);
        }
        Ok(RelayPoll::Http(ExchangePoll::Yield))
    }
}

impl Relay {
    pub(super) fn poll_extended(
        &mut self,
        worker: &ExchangeContext,
        waker: &Waker,
        ctx: &HttpContext,
    ) -> Result<RelayPoll, u16> {
        let mut opening = self.opening.take().expect("extended CONNECT");
        let mut result = opening.poll(self, worker, waker, ctx);
        if matches!(result, Err(502 | 504))
            && !self.started
            && (self.dial.reused
                || (opening.version == WebSocketUpstream::V3 && self.dial.has_next_address()))
            && Instant::now() < self.dial.deadline
        {
            opening.cancel();
            // Retry a stale checkout once, without selecting the same
            // connection again. A QUIC retry also advances the DNS list.
            opening.fresh = true;
            self.dial.reused = false;
            result = Ok(RelayPoll::Http(ExchangePoll::Yield));
        }
        self.opening = Some(opening);
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::websocket::handshake::tests::{handshake, header};

    fn fields(headers: &[(&str, &str)]) -> Vec<Field> {
        headers
            .iter()
            .map(|(name, value)| (name.as_bytes().to_vec().into(), value.as_bytes().to_vec()))
            .collect()
    }

    #[test]
    fn forward_original_path_with_independent_authority_scheme_and_hop_fields() {
        let mut ctx = handshake();
        ctx.request.uri = "/ws?q=a%20b".into();
        ctx.request.headers.extend([
            header("Connection", "X-Hop"),
            header("X-Hop", "private"),
            header("Content-Length", "0"),
            header("Sec-WebSocket-Extensions", "permessage-deflate"),
            header("Sec-WebSocket-Protocol", "chat, chat.v2"),
            header("X-Forwarded-For", "untrusted"),
            header("X-Forwarded-Proto", "untrusted"),
            header("X-Public", "keep"),
        ]);
        let request = request::prepare_extended(&ctx)
            .unwrap()
            .extended(true, None)
            .unwrap();
        let opening = Opening::new(WebSocketUpstream::V3, request);
        for authority in ["server.example:443", "[::1]:8443"] {
            let request = Opening::request(&opening.fields, authority).unwrap();
            assert_eq!(request[0].1.as_ptr(), authority.as_ptr());
            for ((name, value), (n, v)) in request[1..].iter().zip(&opening.fields) {
                assert_eq!(name.as_ptr(), n.as_ptr());
                assert_eq!(value.as_ptr(), v.as_ptr());
            }
            assert_eq!(
                request,
                fields(&[
                    (":authority", authority),
                    (":method", "CONNECT"),
                    (":protocol", "websocket"),
                    (":scheme", "https"),
                    (":path", "/ws?q=a%20b"),
                    ("x-forwarded-proto", "http"),
                    ("sec-websocket-version", "13"),
                    ("sec-websocket-protocol", "chat, chat.v2"),
                    ("x-public", "keep")
                ])
                .iter()
                .map(|(n, v)| (n.as_ref(), v.as_slice()))
                .collect::<Vec<_>>()
            );
        }
    }

    #[test]
    fn success_must_have_valid_websocket_fields_without_http1_framing() {
        let mut ctx = handshake();
        ctx.request
            .headers
            .push(header("Sec-WebSocket-Protocol", "chat, chat.v2"));
        for invalid in [
            (":status", "200"),
            ("Connection", "close"),
            ("upgrade", "websocket"),
            ("transfer-encoding", "chunked"),
            ("content-length", "0"),
            ("date", "duplicate"),
            ("sec-websocket-extensions", "permessage-deflate"),
            ("sec-websocket-key", "challenge"),
            ("sec-websocket-accept", "hash"),
            ("sec-websocket-protocol", "other"),
            ("via", "\r\n"),
        ] {
            assert!(
                matches!(
                    response(
                        &ctx,
                        fields(&[(":status", "200"), ("date", "date"), invalid])
                    ),
                    Err(502)
                ),
                "{invalid:?}"
            );
        }
        let selected = ("sec-websocket-protocol", "chat.v2");
        assert!(response(&ctx, fields(&[(":status", "200"), selected, selected])).is_err());
        let head = response(
            &ctx,
            fields(&[
                (":status", "200"),
                selected,
                ("set-cookie", "a=1"),
                ("set-cookie", "b=2"),
                ("x-request-id", "upstream"),
            ]),
        )
        .unwrap();
        assert_eq!(
            head.headers,
            [
                header("sec-websocket-protocol", "chat.v2"),
                header("set-cookie", "a=1"),
                header("set-cookie", "b=2")
            ]
        );
        let wire =
            String::from_utf8(handshake::proxy_response(&ctx, &head.headers).unwrap()).unwrap();
        assert!(wire.starts_with("HTTP/1.1 101 "));
        assert_eq!(wire.matches("Sec-WebSocket-Accept: ").count(), 1);
    }

    #[test]
    fn refusal_uses_normal_status_and_validated_bounded_length() {
        let ctx = handshake();
        for invalid in ["101", "199", "600", "20a", "200 "] {
            assert!(response(&ctx, fields(&[(":status", invalid)])).is_err());
        }
        for (code, trailer) in [
            ("403", "content-length"),
            ("403", "x-bad,"),
            ("200", "x-end"),
        ] {
            assert!(response(&ctx, fields(&[(":status", code), ("trailer", trailer)])).is_err());
        }
        let denied = response(
            &ctx,
            fields(&[
                (":status", "403"),
                ("content-length", "6"),
                ("trailer", "x-check"),
                ("www-authenticate", "Basic"),
            ]),
        )
        .unwrap();
        assert_eq!(denied.length, Some(6));
        assert_eq!(denied.status, 403);
        assert_eq!(denied.headers, [header("www-authenticate", "Basic")]);
        assert!(
            response(
                &ctx,
                fields(&[(":status", "403"), ("content-length", "65537")])
            )
            .is_err()
        );
    }
}
