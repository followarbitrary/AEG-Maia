//! HTTP/2 and HTTP/3 extended CONNECT. Each stream owns its handshake,
//! upstream permits, WebSocket decoder and deadlines. The HTTP transport
//! owns DATA framing, receive credit, write grants, and stream cancellation.
use super::frame::{self, Event};
use super::{Action, Target, Upgrade, handshake, local, tunnel};
use crate::exchange::{Pause, Progress, Source};
use crate::response::{Body, Outbound};
use crate::reverse_proxy::RelayPoll;
use crate::timeout::ResponseWait;
use crate::{Exchange, ExchangeContext, Handler, Header, HttpConfig, HttpContext, Response};
use std::io::{self, Read, Write};
use std::task::Waker;
use std::time::{Duration, Instant};

pub(crate) fn enabled(cfg: &HttpConfig) -> bool {
    cfg.websocket_routes_compiled || cfg.all_routes().any(|route| route.websocket)
}

pub(crate) struct Opening {
    request: Option<Result<Upgrade, Response>>,
    started: Instant,
    wait: ResponseWait,
    wake_at: Option<Instant>,
    paused: Option<Pause>,
}

pub(crate) enum Opened {
    Pending,
    Rejected(Outbound, Source),
    Ready(Vec<Header>, Box<Socket>),
}

impl Opening {
    pub(crate) fn after_phases(
        ctx: &mut HttpContext,
        handler: &dyn Handler,
        now: Instant,
    ) -> Box<Self> {
        // CONNECT success commits a tunnel. Only the validated WebSocket
        // handshake can do that. A phase may instead send a final rejection.
        if let Some(reply) = ctx.take_phase_reply() {
            let response = match reply {
                crate::Reply::Buffered(response) => response,
                _ => Response::empty(500),
            };
            return Self::from_request(Err(response), now);
        }
        Self::new(ctx, handler, now)
    }

    fn new(ctx: &HttpContext, handler: &dyn Handler, now: Instant) -> Box<Self> {
        let request = handler
            .validate_head(ctx)
            .and_then(|()| handshake::validate_extended(ctx))
            .map_err(|status| {
                let mut response = Response::empty(status);
                if status == 426 {
                    response.headers.push(Header {
                        name: "sec-websocket-version".into(),
                        value: "13".into(),
                    });
                }
                response
            })
            .and_then(|()| handler.websocket(ctx));
        Self::from_request(request, now)
    }

    fn from_request(request: Result<Upgrade, Response>, now: Instant) -> Box<Self> {
        let wait = match &request {
            Ok(Upgrade {
                target: Target::Proxy { relay, .. },
                ..
            }) => ResponseWait::for_exchange(relay.as_ref()),
            _ => ResponseWait::Proxy,
        };
        Box::new(Self {
            request: Some(request),
            started: now,
            wait,
            wake_at: None,
            paused: None,
        })
    }

    pub(crate) fn buffered_bytes(&self) -> usize {
        match &self.request {
            Some(Ok(upgrade)) => match &upgrade.target {
                Target::Local(session) => session.buffered_bytes(),
                Target::Proxy { relay, upstream } => relay
                    .buffered_bytes()
                    .saturating_add(upstream.as_deref().map_or(0, HttpContext::head_bytes)),
            }
            .saturating_add(upgrade.protocol.as_ref().map_or(0, String::capacity)),
            Some(Err(r)) => r.headers.iter().fold(
                r.body
                    .len()
                    .saturating_add(r.headers.capacity() * size_of::<Header>()),
                |size, h| {
                    size.saturating_add(h.name.capacity())
                        .saturating_add(h.value.capacity())
                },
            ),
            None => 0,
        }
    }

    pub(crate) fn deadline(&self, cfg: &HttpConfig) -> Instant {
        let end = self.started + self.wait.duration(cfg);
        self.wake_at.map_or(end, |at| end.min(at))
    }

    pub(crate) fn poll(
        &mut self,
        ctx: &HttpContext,
        worker: &ExchangeContext,
        waker: &Waker,
        cfg: &HttpConfig,
        now: Instant,
        draining: bool,
    ) -> Result<Opened, u16> {
        if draining {
            return Err(503);
        }
        let upgrade = match self.request.take().ok_or(500u16)? {
            Ok(upgrade) => upgrade,
            Err(r) => {
                if !(300..=599).contains(&r.status) {
                    return Err(500);
                }
                let length = crate::response::buffered_length(r.body.len()).map_err(|_| 500u16)?;
                let source = Source {
                    buffered: r.body.len(),
                    ..Source::default()
                };
                return Ok(Opened::Rejected(
                    Outbound {
                        status: r.status,
                        headers: r.headers,
                        length: Some(length),
                        body: Body::Bytes(r.body),
                    },
                    source,
                ));
            }
        };
        let (fields, socket) = match upgrade.target {
            Target::Local(session) => {
                let mut fields = Vec::new();
                if let Some(value) = upgrade.protocol {
                    if !handshake::valid_protocol(ctx, &value) {
                        return Err(500);
                    }
                    fields.push(Header {
                        name: "sec-websocket-protocol".into(),
                        value,
                    });
                }
                (
                    fields,
                    Socket::Local(Local::new(local::Socket::new(session), now)),
                )
            }
            Target::Proxy {
                mut relay,
                upstream,
            } => {
                if now >= self.started + self.wait.duration(cfg) {
                    return Err(crate::timeout::exchange_timeout(
                        Some(relay.as_mut()),
                        self.paused,
                    ));
                }
                let challenge = upstream.as_deref().unwrap_or(ctx);
                match relay.poll_websocket(worker, waker, challenge, None)? {
                    RelayPoll::Switched {
                        peer,
                        headers,
                        tail,
                    } => (
                        headers,
                        Socket::Proxy(tunnel::Tunnel::new(peer, Vec::new(), tail, now)),
                    ),
                    RelayPoll::Http(poll) => {
                        self.wake_at = None;
                        match poll.advance(relay.as_mut(), true, &mut self.paused, now)? {
                            Progress::Yield => waker.wake_by_ref(),
                            Progress::Wait(at) => self.wake_at = at,
                            Progress::Receive(_) => return Err(502),
                            Progress::Ready(response, source) => {
                                // Every 2xx accepts CONNECT. An ordinary HTTP/1
                                // success without a valid switch cannot do so.
                                if response.status < 300 {
                                    return Err(502);
                                }
                                return Ok(Opened::Rejected(response.into(), source));
                            }
                        }
                        self.request = Some(Ok(Upgrade {
                            target: Target::Proxy { relay, upstream },
                            protocol: None,
                        }));
                        return Ok(Opened::Pending);
                    }
                }
            }
        };
        Ok(Opened::Ready(fields, Box::new(socket)))
    }
}

pub(crate) enum Socket {
    Local(Local),
    Proxy(Box<tunnel::Tunnel>),
}

pub(crate) struct Turn<'a> {
    pub cfg: &'a HttpConfig,
    pub now: Instant,
    pub waker: &'a Waker,
    pub draining: bool,
}

#[derive(Default)]
pub(crate) struct Step {
    pub consumed: usize,
    pub output: Vec<u8>,
    pub finished: bool,
}

impl Socket {
    pub(crate) fn buffered_bytes(&self) -> usize {
        match self {
            Self::Local(local) => local
                .socket
                .buffered_bytes()
                .saturating_add(local.wire.capacity())
                .saturating_add(local.payload.capacity()),
            Self::Proxy(tunnel) => tunnel.buffered_bytes(),
        }
    }

    pub(crate) fn deadline(&self, cfg: &HttpConfig) -> Instant {
        match self {
            Self::Local(local) => local.deadline(cfg),
            Self::Proxy(tunnel) => tunnel.deadline(cfg),
        }
    }

    pub(crate) fn wants_write(&self) -> bool {
        match self {
            Self::Local(local) => !local.wire.is_empty(),
            Self::Proxy(tunnel) => tunnel.interest().1,
        }
    }

    pub(crate) fn drive(
        &mut self,
        input: &[u8],
        end: bool,
        capacity: usize,
        turn: Turn<'_>,
    ) -> Step {
        match self {
            Self::Local(local) => local.drive(input, end, capacity, turn),
            Self::Proxy(tunnel) => {
                let mut stream = Data {
                    input,
                    end,
                    capacity,
                    output: Vec::new(),
                };
                let mut budget = tunnel::Budget::new(32 * 1024, 64, turn.cfg.max_buffer_bytes);
                let alive =
                    tunnel.drive(&mut stream, turn.cfg, turn.now, turn.draining, &mut budget);
                if alive && budget.exhausted() {
                    turn.waker.wake_by_ref();
                }
                Step {
                    consumed: input.len() - stream.input.len(),
                    output: stream.output,
                    finished: !alive,
                }
            }
        }
    }
}

// The same duplex pump handles physical sockets and individual DATA
// streams. A zero window is backpressure, not EOF or an empty write.
struct Data<'a> {
    input: &'a [u8],
    end: bool,
    capacity: usize,
    output: Vec<u8>,
}

impl crate::wire::ClientIo for Data<'_> {}

impl Read for Data<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.input.is_empty() && !self.end {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        self.input.read(buf)
    }
}

impl Write for Data<'_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let n = (self.capacity - self.output.len()).min(buf.len());
        if n == 0 {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        self.output.extend_from_slice(&buf[..n]);
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

// Hold at most one reply, even when a DATA grant cuts through its header.
// Large application payloads stay in their original allocation.
pub(crate) struct Local {
    socket: Box<local::Socket>,
    last: Instant,
    wire: Vec<u8>,
    payload: Vec<u8>,
    sent: usize,
    started: Option<Instant>,
    finish: bool,
}

impl Local {
    fn new(socket: Box<local::Socket>, now: Instant) -> Self {
        Self {
            socket,
            last: now,
            wire: Vec::new(),
            payload: Vec::new(),
            sent: 0,
            started: None,
            finish: false,
        }
    }

    fn deadline(&self, cfg: &HttpConfig) -> Instant {
        let idle = self.last + Duration::from_millis(cfg.idle_timeout_ms);
        if let Some(start) = self.started {
            let write = crate::scheduler::WriteProgress::default()
                .deadline(cfg, start, self.sent as u64, Some(self.last))
                .unwrap_or(idle);
            return self
                .socket
                .close_deadline
                .map_or(write, |end| end.min(write));
        }
        self.socket.deadline(cfg, idle)
    }

    fn next(&mut self, input: &mut &[u8], turn: &Turn<'_>) -> Result<(), u16> {
        let closing = self.socket.close_deadline.is_some();
        let mut action = Action::None;
        if !closing && (turn.draining || turn.now >= self.deadline(turn.cfg)) {
            // The stream can deliver a final close with END_STREAM / FIN.
            self.finish = true;
            action = Action::Close {
                code: 1001,
                reason: String::new(),
            };
        } else {
            if !closing
                && (input.is_empty() || !matches!(self.socket.turn, local::Turn::ReadAfterPush))
            {
                action = self.socket.session.poll_outbound(turn.waker);
                self.socket.turn = local::Turn::ReadAfterPush;
            }
            if matches!(action, Action::None) && !input.is_empty() {
                self.socket.turn = local::Turn::Poll;
                let event = self.socket.receive(input, turn.cfg, turn.now)?;
                self.last = turn.now;
                match event {
                    Some(Event::Message(msg)) if !closing => {
                        action = self.socket.session.on_message(msg)
                    }
                    Some(Event::Pong(bytes)) if !closing => self.socket.session.on_pong(&bytes),
                    Some(Event::Ping(bytes)) => self.wire = frame::encode(frame::PONG, &bytes),
                    Some(Event::Close(bytes)) => {
                        self.socket.on_close(&bytes);
                        self.finish = true;
                        if !closing {
                            self.wire = frame::encode(frame::CLOSE, &bytes);
                        }
                    }
                    _ => {}
                }
            }
        }
        if !matches!(action, Action::None) {
            let mut tail = None;
            self.wire = self.socket.send(action, turn.cfg, turn.now, &mut tail)?;
            self.payload = tail.unwrap_or_default();
        }
        Ok(())
    }

    fn drive(&mut self, input: &[u8], end: bool, capacity: usize, turn: Turn<'_>) -> Step {
        let mut step = Step::default();
        if (self.started.is_some() || self.socket.close_deadline.is_some())
            && turn.now >= self.deadline(turn.cfg)
        {
            step.finished = true;
            return step;
        }
        if self.wire.is_empty() {
            let mut rest = input;
            if let Err(code) = self.next(&mut rest, &turn) {
                self.wire = frame::encode(frame::CLOSE, &code.to_be_bytes());
                self.finish = true;
            }
            step.consumed = input.len() - rest.len();
            self.finish |= end && rest.is_empty();
            if !self.wire.is_empty() {
                self.started = Some(turn.now);
            }
        }
        let total = self.wire.len() + self.payload.len();
        let count = (total - self.sent).min(capacity);
        if count > 0 {
            let header = self.wire.len();
            let end = self.sent + count;
            step.output.reserve_exact(count);
            if self.sent < header {
                step.output
                    .extend_from_slice(&self.wire[self.sent..end.min(header)]);
            }
            if end > header {
                step.output.extend_from_slice(
                    &self.payload[self.sent.saturating_sub(header)..end - header],
                );
            }
            self.sent = end;
            self.last = turn.now;
            if self.sent == total {
                self.wire = Vec::new();
                self.payload = Vec::new();
                self.sent = 0;
                self.started = None;
            }
        }
        step.finished = self.finish && self.wire.is_empty();
        step
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Version;
    use crate::websocket::handshake::tests::{handshake, header};
    use crate::websocket::{Message, Session};
    use aeg_maia::net::Connector;
    use aeg_maia::timer::TimerService;

    fn connect(version: Version) -> HttpContext {
        let mut ctx = handshake();
        ctx.request.version = version;
        ctx.request.method = "CONNECT".into();
        ctx.request.headers = vec![
            header("host", "example.test"),
            header("sec-websocket-version", "13"),
            header("sec-websocket-protocol", "chat, chat.v2"),
        ];
        ctx
    }

    #[test]
    fn extended_handshake_is_separate_from_each_origin_challenge() {
        for version in [Version::Http2, Version::Http3] {
            let ctx = connect(version);
            handshake::validate_extended(&ctx).unwrap();
            let a = handshake::upstream_request(&ctx).unwrap();
            let b = handshake::upstream_request(&ctx).unwrap();
            let key = a.header("sec-websocket-key").unwrap();
            assert_eq!(key.len(), 24);
            assert!(key.ends_with("=="));
            assert_ne!(key, b.header("sec-websocket-key").unwrap());
            assert_eq!(a.method, "GET");
            assert_eq!(a.version, Version::Http11);
            assert_eq!(a.uri, ctx.uri);
            assert_eq!(a.header("sec-websocket-protocol"), Some("chat, chat.v2"));
            assert_eq!(ctx.method, "CONNECT");
            assert!(ctx.header("sec-websocket-key").is_none());
            for (name, value) in [
                ("sec-websocket-key", key),
                ("sec-websocket-accept", "unused"),
                ("sec-websocket-protocol", "chat"),
                ("sec-websocket-version", "13"),
                ("content-length", "0"),
                ("upgrade", "websocket"),
                ("connection", "upgrade"),
            ] {
                let mut bad = connect(version);
                bad.request.headers.push(header(name, value));
                assert_eq!(handshake::validate_extended(&bad), Err(400), "{name}");
            }
        }
    }

    struct Push(bool);

    impl Session for Push {
        fn poll_outbound(&mut self, _: &Waker) -> Action {
            if std::mem::take(&mut self.0) {
                Action::Send(Message::Binary(vec![5; 4096]))
            } else {
                Action::None
            }
        }

        fn on_message(&mut self, msg: Message) -> Action {
            Action::Send(msg)
        }
    }

    impl Handler for Push {
        fn websocket(&self, ctx: &HttpContext) -> Result<Upgrade, Response> {
            assert_eq!(ctx.method, "CONNECT");
            Ok(Upgrade::new(Push(true)).with_protocol(if self.0 { "chat.v2" } else { "other" }))
        }
    }

    #[test]
    fn subprotocol_and_server_push_respect_zero_and_partial_data_grants() {
        let cfg = HttpConfig::default();
        let ctx = connect(Version::Http2);
        let now = Instant::now();
        let worker = ExchangeContext::new(Connector::new(), TimerService::new(), &cfg);
        let waker = Waker::noop();
        let open = |valid| {
            Opening::new(&ctx, &Push(valid), now).poll(&ctx, &worker, waker, &cfg, now, false)
        };
        assert!(matches!(open(false), Err(500)));
        let Opened::Ready(fields, mut socket) = open(true).unwrap() else {
            panic!("missing socket")
        };
        assert_eq!(fields, [header("sec-websocket-protocol", "chat.v2")]);
        let turn = || Turn {
            cfg: &cfg,
            now,
            waker,
            draining: false,
        };
        let first = socket.drive(&[], false, 0, turn());
        assert!(!first.finished && first.output.is_empty());
        assert!(socket.wants_write());
        assert!(socket.buffered_bytes() >= 4096);
        let mut wire = Vec::new();
        for grant in [1, 1, 9, 1024, 4096] {
            let step = socket.drive(&[], false, grant, turn());
            assert!(step.output.len() <= grant && !step.finished);
            wire.extend(step.output);
        }
        assert_eq!(wire, frame::encode(frame::BINARY, &[5; 4096]));
        assert!(!socket.wants_write());
        assert_eq!(socket.buffered_bytes(), 0);
        let step = socket.drive(&[0x81, 0], false, 1, turn());
        assert_eq!(step.output, [0x88]);
        assert!(!step.finished);
        let step = socket.drive(&[], false, 32, turn());
        assert_eq!(step.output, [2, 3, 234]);
        assert!(step.finished);
    }
}
