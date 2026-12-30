//! Ordinary requests and WebSocket CONNECT over worker-local HTTP/2 and HTTP/3 origins.
mod http;
mod shared;
use super::dial::Endpoint;
use super::{
    ExchangeContext, ExchangePoll, Peer, Permit, Relay, RelayPoll, Socket, gateway_error, request,
};
use crate::fields::Field;
use crate::types::{
    MAX_HEADERS, MAX_RESPONSE_HEADER_BYTES, forbidden_response_header, is_token, valid_h2_h3_field,
};
use crate::websocket::handshake;
use crate::wire::ClientIo;
use crate::{Header, HttpContext, ProxyHttpVersion, StreamResponse};
use shared::{Checkout, Flight, Route, Signal, Waiter};
pub(super) use shared::{Registry, Shared, Stream};
use std::io::{self, Read, Write};
use std::sync::Arc;
use std::task::Waker;
use std::time::Instant;

type RequestField<'a> = (&'a [u8], &'a [u8]);
pub(crate) type RequestFields<'a> = &'a [RequestField<'a>];

/// The connection owns framing, compression state and flow control. A
/// stream remains addressable until release, even after a terminal error,
/// so retry policy can always check whether any request bytes were sent.
/// A drive error is connection-wide. Stream errors surface on stream I/O.
pub(crate) trait Multiplexer: Send {
    fn open(&mut self, request: RequestFields<'_>, waker: &Waker) -> io::Result<Option<u64>>;
    fn reusable(&self) -> bool;
    fn release(&mut self, id: u64);
    // End an ordinary request after all validated input has been queued,
    // even if a sibling has already read the response headers.
    fn poll_head(&mut self, id: u64, end_request: bool) -> io::Result<Option<Vec<Field>>>;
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
    // False only after a validated end without trailing HEADERS.
    // A Content-Length alone cannot rule out an undeclared section.
    fn trailers_possible(&self, _id: u64) -> bool {
        true
    }
    fn has_trailers(&self, id: u64) -> bool;
    fn take_trailers(&mut self, id: u64) -> Vec<Header>;
    // Retry after WouldBlock until the terminal section has drained.
    fn send_trailers(&mut self, id: u64, fields: RequestFields<'_>) -> io::Result<()>;
}

pub(crate) fn request_section_size(fields: RequestFields<'_>) -> io::Result<usize> {
    if fields.is_empty() {
        return Err(io::ErrorKind::InvalidData.into());
    }
    fields.iter().try_fold(0usize, |total, (name, value)| {
        total
            .checked_add(32 + name.len() + value.len())
            .filter(|n| *n <= request::MAX_HEAD_BYTES)
            .ok_or_else(|| io::ErrorKind::InvalidData.into())
    })
}

pub(crate) fn response_trailers(fields: Vec<Field>) -> io::Result<Vec<Header>> {
    if fields.len() > MAX_HEADERS {
        return Err(io::ErrorKind::InvalidData.into());
    }
    validate_fields(&fields, true)?;
    let mut trailers = Vec::with_capacity(fields.len());
    for (name, value) in fields {
        let name = String::from_utf8(name.into_owned()).map_err(|_| io::ErrorKind::InvalidData)?;
        if !request::hop_by_hop(&name) && name != "x-request-id" {
            let value = String::from_utf8(value).map_err(|_| io::ErrorKind::InvalidData)?;
            trailers.push(Header { name, value });
        }
    }
    Ok(trailers)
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
    "HTTP/3 (v3) requires TLS on every backend (wss://, https:// or a TLS policy with host:port)";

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
    trailers: Option<String>,
}

fn parse_response(ctx: Option<&HttpContext>, fields: Vec<Field>) -> Result<Response, u16> {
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
    let mut trailers = None;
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
            if (ctx.is_some() && status < 300)
                || status == 204
                || length.is_some()
                || !value.bytes().all(|b| b.is_ascii_digit())
            {
                return Err(502);
            }
            let n = value.parse::<u64>().map_err(|_| 502u16)?;
            if (ctx.is_some() && status != 304 && n > MAX_REJECTION as u64)
                || (status == 205 && n != 0)
            {
                return Err(502);
            }
            length = Some(n);
            continue;
        }
        // Preserve an empty declaration for the cache veto even if every
        // name is filtered from the downstream announcement.
        if name == "trailer" && (ctx.is_none() || status >= 300) {
            let names = trailers.get_or_insert_with(String::new);
            for field in value.split(',').map(|s| s.trim_matches([' ', '\t'])) {
                if !is_token(field)
                    || crate::types::forbidden_trailer(field)
                    || field.eq_ignore_ascii_case("http2-settings")
                {
                    return Err(502);
                }
                super::response::declare(names, field);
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
        if let Some(ctx) = ctx.filter(|_| handshake::websocket_field(&name)) {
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
        trailers,
    })
}

pub(super) struct Opening {
    version: ProxyHttpVersion,
    fields: Vec<Field>,
    // Uncompressed field section size without the selected authority's value.
    base_size: usize,
    stream: Option<Stream>,
    flight: Option<Arc<Flight>>,
    waiting: Option<Waiter>,
    fresh: bool,
    flushing: bool,
    reply: Option<Response>,
    pub(super) cache_veto: Option<Arc<std::sync::atomic::AtomicBool>>,
}

impl Opening {
    pub(super) fn new(version: ProxyHttpVersion, fields: Vec<Field>) -> Box<Self> {
        // The fields are bounded at admission. Only :authority may change
        // on failover, so repeated DNS, connect and TLS polls need no scan.
        let base_size = fields.iter().fold(32 + b":authority".len(), |n, (k, v)| {
            n + 32 + k.len() + v.len()
        });
        Box::new(Self {
            version,
            fields,
            base_size,
            stream: None,
            flight: None,
            waiting: None,
            fresh: false,
            flushing: false,
            reply: None,
            cache_veto: None,
        })
    }

    pub(super) fn cancel(&mut self) {
        self.stream = None;
        self.flight = None;
        self.waiting = None;
        self.fresh = false;
        self.flushing = false;
        self.reply = None;
    }

    pub(super) fn buffered_bytes(&self) -> usize {
        let mut bytes = self.fields.capacity() * size_of::<Field>();
        for (name, value) in &self.fields {
            bytes += name.len() + value.capacity();
        }
        if let Some(reply) = &self.reply {
            bytes += reply.headers.capacity() * size_of::<Header>()
                + reply.body.capacity()
                + reply.trailers.as_ref().map_or(0, String::capacity);
            for header in &reply.headers {
                bytes += header.name.capacity() + header.value.capacity();
            }
        }
        bytes.saturating_add(self.stream.as_ref().map_or(0, |s| s.buffered_bytes()))
    }

    // Retain the original fields for failover; both encoders borrow the
    // exact same payloads, including when checkout probes multiple sockets.
    fn request<'a>(original: &'a [Field], authority: &'a str) -> Vec<RequestField<'a>> {
        let mut fields = Vec::with_capacity(original.len() + 1);
        fields.push((b":authority".as_slice(), authority.as_bytes()));
        fields.extend(
            original
                .iter()
                .map(|(name, value)| (name.as_ref(), value.as_slice())),
        );
        fields
    }

    fn connect(
        &mut self,
        relay: &mut Relay,
        worker: &ExchangeContext,
        waker: &Waker,
    ) -> Result<Option<ExchangePoll>, u16> {
        let origin = &relay.origin;
        if self.base_size + origin.authority().len() > request::MAX_HEAD_BYTES {
            return Err(431);
        }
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
            let peers = dial.candidates(origin);
            let route = Route {
                key: origin.key.clone(),
                version: self.version,
                endpoint: peers.iter().next().ok_or(502u16)?,
            };
            let fields = Self::request(&self.fields, origin.authority());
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
            ProxyHttpVersion::V1 => unreachable!("HTTP/1 uses Upgrade"),
            ProxyHttpVersion::V2 => {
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
            ProxyHttpVersion::V3 => {
                let Some((connection, permit, endpoint)) = dial.quic(origin, worker, &notify)?
                else {
                    return Ok(Some(ExchangePoll::Wait(Some(dial.wake_at))));
                };
                let client =
                    crate::v3::client::Client::new(connection, &notify).map_err(gateway_error)?;
                (Box::new(client), permit, Endpoint::Ip(endpoint))
            }
        };
        let route = Route {
            key: origin.key.clone(),
            version: self.version,
            endpoint,
        };
        let fields = match request {
            Some(fields) => fields,
            None => Self::request(&self.fields, origin.authority()),
        };
        self.stream = Some(
            Stream::first(
                worker,
                route,
                signal,
                (io, permit),
                &fields,
                waker,
                relay.selected.is_none(),
            )
            .map_err(gateway_error)?,
        );
        Ok(None)
    }

    fn poll(
        &mut self,
        relay: &mut Relay,
        worker: &ExchangeContext,
        waker: &Waker,
        ctx: Option<&HttpContext>,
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
        if self.reply.is_none() {
            let end_request = ctx.is_none() && self.upload_drained(relay);
            let head = io.poll_head(end_request);
            // Check commitment even on an error in this same callback.
            if !relay.started && io.started() {
                relay.started = true;
                self.fields = Vec::new();
                if relay.poolable && !relay.dial.reused && head.is_ok() {
                    io.publish(worker, self.flight.as_ref());
                }
                self.flight = None;
            }
            let Some(fields) = head.map_err(gateway_error)? else {
                if ctx.is_none() && relay.started && !end_request {
                    return self.upload(relay).map(RelayPoll::Http);
                }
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
            let mut reply = parse_response(ctx, fields)?;
            if let Some(selected) = &relay.selected {
                selected.apply_cookie(&relay.preference, reply.status, &mut reply.headers);
            }
            if ctx.is_some() && reply.status < 300 {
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
            self.reply = Some(reply);
        }
        if ctx.is_none() {
            return self.http_response(relay).map(RelayPoll::Http);
        }
        let reply = self.reply.as_mut().unwrap();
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
                let reply = self.reply.take().unwrap();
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
    pub(super) fn poll_multiplexed(
        &mut self,
        worker: &ExchangeContext,
        waker: &Waker,
        ctx: Option<&HttpContext>,
    ) -> Result<RelayPoll, u16> {
        let mut opening = self.opening.take().expect("multiplexed upstream");
        let mut result = opening.poll(self, worker, waker, ctx);
        if matches!(result, Err(502 | 504))
            && !self.started
            && (self.dial.reused
                || (opening.version == ProxyHttpVersion::V3 && self.dial.has_next_address()))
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

    fn response(ctx: &HttpContext, fields: Vec<Field>) -> Result<Response, u16> {
        parse_response(Some(ctx), fields)
    }

    fn fields(headers: &[(&str, &str)]) -> Vec<Field> {
        headers
            .iter()
            .map(|(name, value)| (name.as_bytes().to_vec().into(), value.as_bytes().to_vec()))
            .collect()
    }

    #[test]
    fn blocked_final_data_keeps_a_writer_after_early_response() {
        use crate::{Exchange, HttpConfig, ReverseProxyHandler};
        use aeg_maia::{
            net::{Connector, RemoteEndpoint},
            timer::TimerService,
        };
        use std::sync::atomic::{AtomicBool, Ordering};

        // QUIC accepted the entire batch into its DATA frame, but peer
        // stream credit ran out before the last bytes reached the transport.
        struct Blocked {
            queued: bool,
            credit: Arc<AtomicBool>,
            finished: Arc<AtomicBool>,
        }
        impl Multiplexer for Blocked {
            fn open(&mut self, _: RequestFields<'_>, _: &Waker) -> io::Result<Option<u64>> {
                Ok(Some(0))
            }
            fn reusable(&self) -> bool {
                false
            }
            fn release(&mut self, _: u64) {}
            fn started(&self, _: u64) -> bool {
                true
            }
            fn buffered_bytes(&self) -> usize {
                0
            }
            fn drive(&mut self) -> io::Result<()> {
                Ok(())
            }
            fn interest(&mut self, _: u64, _: bool, _: bool) {}
            fn has_trailers(&self, _: u64) -> bool {
                false
            }
            fn take_trailers(&mut self, _: u64) -> Vec<Header> {
                unreachable!()
            }
            fn send_trailers(&mut self, _: u64, _: RequestFields<'_>) -> io::Result<()> {
                unreachable!()
            }
            fn read(&mut self, _: u64, _: &mut [u8]) -> io::Result<usize> {
                panic!("no downstream response credit")
            }
            fn poll_head(&mut self, _: u64, _: bool) -> io::Result<Option<Vec<Field>>> {
                Ok(self
                    .queued
                    .then(|| fields(&[(":status", "200"), ("content-length", "1")])))
            }
            fn write(&mut self, _: u64, bytes: &[u8]) -> io::Result<usize> {
                assert!(!self.queued, "final batch was duplicated");
                assert_eq!(bytes, b"abc");
                self.queued = true;
                Ok(bytes.len())
            }
            fn flush(&mut self, _: u64) -> io::Result<()> {
                if self.credit.load(Ordering::Relaxed) {
                    Ok(())
                } else {
                    Err(io::ErrorKind::WouldBlock.into())
                }
            }
            fn shutdown(&mut self, id: u64) -> io::Result<()> {
                self.flush(id)?;
                assert!(!self.finished.swap(true, Ordering::Relaxed));
                Ok(())
            }
        }
        let worker = ExchangeContext::new(
            Connector::new(),
            TimerService::new(),
            &HttpConfig::default(),
        );
        let endpoint = RemoteEndpoint::new(([127, 0, 0, 1], 443).into()).unwrap();
        let handler = ReverseProxyHandler::new(endpoint)
            .with_route_options(&crate::RouteConfig {
                proxy_http_version: Some(ProxyHttpVersion::V2),
                proxy_response_timeout_ms: Some(45_000),
                ..Default::default()
            })
            .unwrap();
        let mut req = super::super::tests::test_request();
        req.method = "POST".into();
        req.headers.push(header("Content-Length", "3"));
        let mut relay = handler.start(&req, true).unwrap();
        let credit = Arc::new(AtomicBool::new(false));
        let finished = Arc::new(AtomicBool::new(false));
        let io = Blocked {
            queued: false,
            credit: credit.clone(),
            finished: finished.clone(),
        };
        let route = Route {
            key: relay.origin.key.clone(),
            version: ProxyHttpVersion::V3,
            endpoint: Endpoint::Ip(endpoint),
        };
        let permit = worker.proxy_limit.acquire().unwrap();
        let opening = relay.opening.as_mut().unwrap();
        opening.version = ProxyHttpVersion::V3;
        opening.stream = Some(
            Stream::first(
                &worker,
                route,
                Arc::default(),
                (Box::new(io), permit),
                &[],
                Waker::noop(),
                false,
            )
            .unwrap(),
        );
        relay.chunk(b"abc").unwrap();
        let poll = |e: &mut dyn Exchange| e.poll(&worker, Waker::noop(), true).unwrap();
        let _ = poll(&mut *relay);
        let ExchangePoll::Ready { response, .. } = poll(&mut *relay) else {
            panic!()
        };
        let mut upload = relay.take_upload().expect("pending request writer");
        assert_eq!(upload.proxy_response_timeout_ms(), Some(45_000));
        assert!(!upload.large_http2_uploads());
        assert_eq!(response.length, None);
        assert!(matches!(poll(&mut *upload), ExchangePoll::Wait(_)));
        credit.store(true, Ordering::Relaxed);
        assert!(matches!(poll(&mut *upload), ExchangePoll::Receive));
        assert!(finished.load(Ordering::Relaxed));
    }

    #[test]
    fn only_a_terminal_response_without_trailers_skips_the_trailer_slot() {
        use crate::{Exchange, HttpConfig, ReverseProxyHandler};
        use aeg_maia::{net::Connector, timer::TimerService};
        use std::{net::TcpListener, time::Duration};

        for ended in [true, false] {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let worker = ExchangeContext::new(
                Connector::new(),
                TimerService::new(),
                &HttpConfig::default(),
            );
            let handler =
                ReverseProxyHandler::from_authority(&listener.local_addr().unwrap().to_string())
                    .unwrap()
                    .with_http_version(ProxyHttpVersion::V2)
                    .unwrap();
            let mut req = super::super::tests::test_request();
            req.version = crate::Version::Http2;
            let mut relay = handler.start(&req, false).unwrap();
            let poll = |relay: &mut Relay| relay.poll(&worker, Waker::noop(), true).unwrap();
            let deadline = Instant::now() + Duration::from_secs(3);
            poll(&mut relay);
            let mut peer = listener.accept().unwrap().0;
            peer.write_all(&[0, 0, 0, 4, 0, 0, 0, 0, 0]).unwrap();
            while !relay.started {
                poll(&mut relay);
                assert!(Instant::now() < deadline);
            }
            // :status=200, content-length=2, followed by one DATA frame.
            peer.write_all(&[0, 0, 5, 1, 4, 0, 0, 0, 1, 0x88, 0x0f, 13, 1, b'2'])
                .unwrap();
            peer.write_all(&[0, 0, 2, 0, ended as u8, 0, 0, 0, 1, b'o', b'k'])
                .unwrap();
            if ended {
                // Model a sibling pumping through END_STREAM before this
                // request resumes, independent of TCP packet boundaries.
                let stream = relay.opening.as_ref().unwrap().stream.as_ref().unwrap();
                while stream.response_info().1 {
                    stream.drive().unwrap();
                    assert!(Instant::now() < deadline);
                }
            }
            let mut response = loop {
                if let ExchangePoll::Ready { response, .. } = poll(&mut relay) {
                    break response;
                }
                assert!(Instant::now() < deadline);
            };
            let slot = relay.take_response_trailers();
            assert_eq!(slot.is_none(), ended);
            assert!(relay.take_upload().is_none());
            if !ended {
                // An undeclared section may follow even at Content-Length.
                peer.write_all(&[0, 0, 5, 1, 5, 0, 0, 0, 1, 0, 1, b'x', 1, b'y'])
                    .unwrap();
            }
            let mut bytes = Vec::new();
            loop {
                match response.reader.read_to_end(&mut bytes) {
                    Ok(_) => break,
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                        assert!(Instant::now() < deadline)
                    }
                    Err(e) => panic!("{e}"),
                }
            }
            assert_eq!(bytes, b"ok");
            if let Some(slot) = slot {
                assert_eq!(slot.take(), [header("x", "y")]);
            }
        }
    }

    #[test]
    fn complete_upload_sends_end_stream_even_if_response_headers_already_arrived() {
        use crate::{Exchange, ExchangeContext, HttpConfig, ReverseProxyHandler};
        use aeg_maia::{net::Connector, timer::TimerService};
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::{net::TcpListener, time::Duration};
        struct Ready(AtomicBool);
        impl std::task::Wake for Ready {
            fn wake(self: Arc<Self>) {
                self.0.store(true, Ordering::Release);
            }
        }

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let worker = ExchangeContext::new(
            Connector::new(),
            TimerService::new(),
            &HttpConfig::default(),
        );
        let handler =
            ReverseProxyHandler::from_authority(&listener.local_addr().unwrap().to_string())
                .unwrap()
                .with_http_version(ProxyHttpVersion::V2)
                .unwrap();
        let mut req = super::super::tests::test_request();
        req.method = "POST".into();
        req.headers.push(header("Content-Length", "3"));
        let mut relay = handler.start(&req, true).unwrap();
        let ready = Arc::new(Ready(AtomicBool::new(false)));
        let wake = Waker::from(ready.clone());
        let poll = |relay: &mut Relay, complete| relay.poll(&worker, &wake, complete).unwrap();
        let deadline = Instant::now() + Duration::from_secs(3);
        poll(&mut relay, false);
        let mut peer = listener.accept().unwrap().0;
        peer.set_nodelay(true).unwrap();
        peer.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
        peer.write_all(&[0, 0, 0, 4, 0, 0, 0, 0, 0]).unwrap();
        while !matches!(poll(&mut relay, false), ExchangePoll::Receive) {
            assert!(Instant::now() < deadline);
        }
        relay.chunk(b"abc").unwrap();
        while !matches!(poll(&mut relay, false), ExchangePoll::Receive) {
            assert!(Instant::now() < deadline);
        }
        // Read the preface, SETTINGS, ACK, HEADERS and request DATA.
        peer.read_exact(&mut [0; 24]).unwrap();
        let mut frame = [0; 9];
        for kind in [4, 4, 1, 0] {
            peer.read_exact(&mut frame).unwrap();
            assert_eq!(frame[3], kind);
            let size = u32::from_be_bytes([0, frame[0], frame[1], frame[2]]) as usize;
            peer.read_exact(&mut vec![0; size]).unwrap();
        }
        // The origin sends a final status, then waits for the validated
        // end of the request before producing the response body.
        ready.0.store(false, Ordering::Release);
        peer.write_all(&[0, 0, 1, 1, 4, 0, 0, 0, 1, 0x88]).unwrap();
        // Model a sibling pumping the connection before this request resumes.
        let stream = relay.opening.as_ref().unwrap().stream.as_ref().unwrap();
        while !ready.0.load(Ordering::Acquire) {
            stream.drive().unwrap();
            assert!(Instant::now() < deadline);
        }
        let mut response = loop {
            if let ExchangePoll::Ready { response, .. } = poll(&mut relay, true) {
                break response;
            }
            assert!(Instant::now() < deadline);
        };
        peer.read_exact(&mut frame).unwrap();
        assert_eq!(frame, [0, 0, 0, 0, 1, 0, 0, 0, 1]);
        peer.write_all(&[0, 0, 2, 0, 1, 0, 0, 0, 1, b'o', b'k'])
            .unwrap();
        let mut bytes = Vec::new();
        loop {
            match response.reader.read_to_end(&mut bytes) {
                Ok(_) => break,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    assert!(Instant::now() < deadline)
                }
                Err(e) => panic!("{e}"),
            }
        }
        assert_eq!(bytes, b"ok");
    }

    #[test]
    fn ordinary_and_websocket_requests_choose_independent_upstream_versions() {
        for (http, ws) in [("v1", "v2"), ("v2", "v1")] {
            let route = toml::from_str::<crate::RouteConfig>(&format!(
                "proxy_pass='localhost:8888'\nproxy_http_version='{http}'\n\
                 websocket=true\nwebsocket_upstream_version='{ws}'"
            ))
            .unwrap();
            let handler =
                crate::ReverseProxyHandler::from_route(&route, None, &Default::default()).unwrap();
            let plain = handler
                .start(&super::super::tests::test_request(), false)
                .unwrap();
            assert_eq!(plain.opening.is_some(), http == "v2");
            let tunnel = handler.prepare_relay(&handshake(), false, true).unwrap();
            assert_eq!(tunnel.opening.is_some(), ws == "v2");
        }
    }

    #[test]
    fn oversized_route_headers_are_rejected_before_dns_even_on_private_connections() {
        use crate::{Exchange, HttpConfig, ReverseProxyHandler};
        use aeg_maia::{net::Connector, timer::TimerService};

        for version in [ProxyHttpVersion::V2, ProxyHttpVersion::V3] {
            // The rule fits by itself. Generated fields and section overhead
            // push the complete upstream request over the limit.
            let route = crate::RouteConfig {
                proxy_pass: Some("https://localhost:443".into()),
                proxy_http_version: Some(version),
                proxy_tls: Some(crate::ProxyTlsConfig {
                    verify: false,
                    ..Default::default()
                }),
                proxy_add_headers: [("X".into(), "a".repeat(request::MAX_HEAD_BYTES - 128))].into(),
                ..Default::default()
            };
            let handler =
                ReverseProxyHandler::from_route(&route, None, &Default::default()).unwrap();
            for private in [false, true] {
                let worker = ExchangeContext::new(
                    Connector::new(),
                    TimerService::new(),
                    &HttpConfig::default(),
                );
                let mut req = super::super::tests::test_request();
                if private {
                    req.headers.push(header("Authorization", "NTLM token"));
                }
                let mut relay = handler.start(&req, false).unwrap();
                assert_eq!(relay.poolable, !private);
                // A cold DNS lookup would return Wait on this first poll.
                assert_eq!(relay.poll(&worker, Waker::noop(), true).err(), Some(431));
            }
        }
    }

    #[test]
    fn ordinary_responses_allow_streaming_lengths_and_validate_framing() {
        for (status, length) in [("200", "65537"), ("304", "65537"), ("205", "0")] {
            let head = parse_response(
                None,
                fields(&[(":status", status), ("content-length", length)]),
            )
            .unwrap();
            assert_eq!(head.length, Some(length.parse().unwrap()));
        }
        for (status, invalid) in [
            ("204", ("content-length", "0")),
            ("205", ("content-length", "1")),
            ("200", ("transfer-encoding", "chunked")),
            ("200", ("connection", "close")),
            ("200", ("trailer", "content-length")),
        ] {
            assert!(matches!(
                parse_response(None, fields(&[(":status", status), invalid])),
                Err(502)
            ));
        }
        let length = ("content-length", "99");
        assert!(parse_response(None, fields(&[(":status", "200"), length, length])).is_err());
    }

    #[test]
    fn proxy_http_version_encodes_regular_fields_and_unframed_uploads() {
        let route = toml::from_str::<crate::RouteConfig>(
            "proxy_pass='http://origin.test:8888'\nproxy_http_version='v2'",
        )
        .unwrap();
        let handler =
            crate::ReverseProxyHandler::from_route(&route, None, &Default::default()).unwrap();
        let mut req = super::super::tests::test_request();
        req.method = "POST".into();
        req.uri = "/a%20b?q=z".into();
        req.headers.extend([
            header("Transfer-Encoding", "chunked"),
            header("Connection", "X-Private"),
            header("X-Private", "remove"),
            header("X-Forwarded-For", "untrusted"),
            header("X-Public", "keep"),
        ]);
        let mut relay = handler.start(&req, true).unwrap();
        let opening = relay.opening.as_ref().unwrap();
        assert_eq!(
            opening.fields,
            fields(&[
                (":method", "POST"),
                (":scheme", "http"),
                (":path", "/a%20b?q=z"),
                ("x-forwarded-proto", "http"),
                ("x-public", "keep")
            ])
        );
        assert_eq!(relay.upload.remaining, None);
        crate::Exchange::chunk(&mut *relay, b"hello").unwrap();
        assert_eq!(&relay.upload.output, b"hello");
        req.headers.retain(|h| h.name != "Transfer-Encoding");
        req.headers.push(header("Content-Length", "5"));
        let mut relay = handler.start(&req, true).unwrap();
        assert_eq!(relay.upload.remaining, Some(5));
        assert!(
            relay
                .opening
                .as_ref()
                .unwrap()
                .fields
                .contains(&fields(&[("content-length", "5")])[0])
        );
        assert_eq!(crate::Exchange::chunk(&mut *relay, b"excess"), Err(400));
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
            .fields(true, None)
            .unwrap();
        let opening = Opening::new(ProxyHttpVersion::V3, request);
        for authority in ["server.example:443", "[::1]:8443"] {
            let request = Opening::request(&opening.fields, authority);
            assert_eq!(
                request_section_size(&request).unwrap(),
                opening.base_size + authority.len()
            );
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
            String::from_utf8(handshake::proxy_response(&ctx, head.headers).unwrap()).unwrap();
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
