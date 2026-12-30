use super::*;
use crate::admission::Admission;
use crate::websocket::{Action, Echo, Message, Session, Upgrade};
use crate::{RouteConfig, Router};

const REQUEST: &str = "GET /ws HTTP/1.1\r\nHost: example.test\r\nConnection: keep-alive, Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n";
const HELLO: &[u8] = b"\x81\x85\x37\xfa\x21\x3d\x7f\x9f\x4d\x51\x58";
const CLOSE: &[u8] = b"\x88\x82\0\0\0\0\x03\xe8";

fn extra(header: &str) -> String {
    REQUEST.replace("\r\n\r\n", &format!("\r\n{header}\r\n\r\n"))
}

fn opened(cfg: &HttpConfig, now: Instant) -> (State, ScriptedIo) {
    let mut state = State::new(now);
    let mut io = ScriptedIo::new(REQUEST.as_bytes());
    let result = tick(&mut state, &mut io, cfg, &Echo, false, now);
    assert!(result.alive);
    assert!(text(&io).starts_with("HTTP/1.1 101 "));
    assert!(text(&io).ends_with("\r\n\r\n"));
    io.output.clear();
    (state, io)
}

#[test]
fn rewritten_upgrade_waits_for_access_before_consuming_a_coalesced_frame() {
    for deny in [false, true] {
        let mut cfg = HttpConfig {
            routes: vec![
                RouteConfig {
                    path: "/alias".into(),
                    response_set_headers: [("X-Route".into(), "original".into())].into(),
                    ..Default::default()
                },
                RouteConfig {
                    path: "/ws".into(),
                    websocket: true,
                    response_set_headers: [("X-Route".into(), "final".into())].into(),
                    ..Default::default()
                },
            ],
            phase_modules: vec![
                toml::from_str("name='rewrite'\noptions={from='/alias',to='/ws'}").unwrap(),
                toml::from_str("name='delay'\noptions={path='/ws',ms=10}").unwrap(),
            ],
            ..Default::default()
        };
        if deny {
            cfg.phase_modules
                .push(toml::from_str("name='deny'\noptions={path='/ws'}").unwrap());
        }
        let router = Router::new(&cfg).unwrap();
        let mut worker = ExchangeContext::new(Connector::new(), TimerService::new(), &cfg);
        worker.phases = crate::phase::PhaseEngine::compile(&cfg, &[]).unwrap();
        let now = Instant::now();
        let mut state = State::new(now);
        state.exchanges = Some(Arc::new(worker));
        state.waker = Some(Waker::noop().clone());
        let head = REQUEST.replace("/ws", "/alias");
        let mut io = ScriptedIo::new(&[head.as_bytes(), HELLO].concat());
        let blocked = tick(&mut state, &mut io, &cfg, &router, false, now);
        assert!(blocked.alive && blocked.logs.is_empty() && io.output.is_empty());
        assert!(state.websocket.is_none() && state.waiting);

        let later = now + Duration::from_millis(10);
        let done = tick(&mut state, &mut io, &cfg, &router, false, later);
        assert_eq!(done.logs.len(), 1);
        let head = std::str::from_utf8(
            &io.output[..memchr::memmem::find(&io.output, b"\r\n\r\n").unwrap()],
        )
        .unwrap();
        assert!(head.contains("X-Route: final"));
        assert!(!head.contains("original"));
        if deny {
            assert!(!done.alive && state.websocket.is_none());
            assert_eq!(done.logs[0].status, 403);
            assert!(text(&io).starts_with("HTTP/1.1 403 "));
            assert!(text(&io).contains("Connection: close\r\n"));
        } else {
            assert!(done.alive && state.websocket.is_some());
            assert_eq!(done.logs[0].status, 101);
            assert!(io.output.starts_with(b"HTTP/1.1 101 "));
            assert!(io.output.ends_with(b"\r\n\r\n\x81\x05Hello"));
        }
    }
}

#[test]
fn only_matched_routes_upgrade_and_origin_must_match_the_transport() {
    let cfg = HttpConfig {
        keep_alive: false,
        allowed_hosts: vec!["example.test".into()],
        routes: vec![
            RouteConfig {
                path: "/ws".into(),
                websocket: true,
                response_add_headers: [("X-Route".into(), "ws".into())].into(),
                ..Default::default()
            },
            RouteConfig {
                path: "/post".into(),
                method: "POST".into(),
                ..Default::default()
            },
            RouteConfig {
                path: "/http".into(),
                body: "ordinary".into(),
                ..Default::default()
            },
        ],
        ..Default::default()
    };
    let router = Router::new(&cfg).unwrap();
    let now = Instant::now();
    for (request, status) in [
        (REQUEST.to_owned(), 101),
        (extra("Origin: http://EXAMPLE.test:80"), 101),
        (extra("Origin: https://example.test"), 403),
        (extra("Origin: http://example.test:8000"), 403),
        (extra("Origin: null"), 403),
        (extra("Origin: http://other.test"), 403),
        (REQUEST.replace("example.test", "other.test"), 403),
        (REQUEST.replace("/ws", "/%00"), 400),
        (REQUEST.replace("/ws", "/http"), 501),
        (REQUEST.replace("/ws", "/absent"), 404),
        (REQUEST.replace("/ws", "/post"), 405),
        (REQUEST.replace("Version: 13", "Version: 8"), 426),
        (REQUEST.replace("HTTP/1.1", "HTTP/1.0"), 400),
        (REQUEST.replace("GET ", "POST "), 400),
        (extra("Content-Length: 1\r\nExpect: 100-continue"), 400),
        (extra("Transfer-Encoding: chunked"), 400),
        (extra("Expect: 100-continue"), 400),
        (extra("Upgrade: h2c"), 400),
        (String::from_utf8(super::request("/ws")).unwrap(), 400),
    ] {
        let mut state = State::new(now);
        let mut io = ScriptedIo::new(request.as_bytes());
        let result = tick(&mut state, &mut io, &cfg, &router, false, now);
        let wire = text(&io);
        assert_eq!(result.logs.len(), 1, "{request:?}");
        assert_eq!(result.logs[0].status, status, "{request:?}: {wire:?}");
        assert_eq!(result.alive, status == 101);
        assert!(wire.contains(&format!(" {status} ")), "{wire:?}");
        assert!(!wire.contains("100 Continue"));
        if status == 405 {
            assert!(wire.contains("Allow: POST\r\n"));
        }
        if status == 426 {
            assert!(wire.contains("Sec-WebSocket-Version: 13\r\n"));
            assert!(wire.contains("X-Route: ws\r\n"));
        }
    }
}

#[test]
fn upgrade_and_frames_wait_for_short_writes_and_flushes() {
    let now = Instant::now();
    let cfg = HttpConfig {
        keep_alive: false,
        chunked_response: true,
        ..Default::default()
    };
    let mut state = State::new(now);
    let mut io = ScriptedIo::new(&[REQUEST.as_bytes(), HELLO, CLOSE].concat());
    io.write_allowance = 5;
    let result = tick(&mut state, &mut io, &cfg, &Echo, false, now);
    assert!(result.alive);
    assert_eq!(result.logs[0].status, 101);
    assert_eq!(state.input, [HELLO, CLOSE].concat());
    io.block_flush = true;
    io.write_allowance = usize::MAX;
    assert!(tick(&mut state, &mut io, &cfg, &Echo, false, now).alive);
    assert!(text(&io).ends_with("\r\n\r\n"));
    assert_eq!(state.input, [HELLO, CLOSE].concat());
    io.output.clear();
    io.block_flush = false;
    io.write_allowance = 3;
    assert!(tick(&mut state, &mut io, &cfg, &Echo, false, now).alive);
    assert_eq!(io.output, b"\x81\x05H");
    assert_eq!(&state.input[state.input_start..], CLOSE);
    io.write_allowance = usize::MAX;
    let result = tick(&mut state, &mut io, &cfg, &Echo, false, now);
    assert!(!result.alive && result.logs.is_empty());
    assert_eq!(io.output, b"\x81\x05Hello\x88\x02\x03\xe8");
}

struct Push(VecDeque<Action>);
impl Handler for Push {
    fn websocket(&self, ctx: &HttpContext) -> Result<Upgrade, Response> {
        assert_eq!(ctx.request_id, "transport-id");
        Ok(Upgrade::new(Self(self.0.clone())).with_protocol("chat"))
    }
}
impl Session for Push {
    fn poll_outbound(&mut self, _: &Waker) -> Action {
        self.0.pop_front().unwrap_or(Action::None)
    }
    fn on_message(&mut self, _: Message) -> Action {
        Action::Close {
            code: 1000,
            reason: "done".into(),
        }
    }
}

#[test]
fn application_push_drains_without_inbound_data_and_waits_for_close_ack() {
    let now = Instant::now();
    let cfg = HttpConfig::default();
    let handler = Push(
        [
            Action::Send(Message::Text("hi".into())),
            Action::Ping(vec![1]),
        ]
        .into(),
    );
    let mut state = State::new(now);
    let mut io = ScriptedIo::new(extra("Sec-WebSocket-Protocol: test, chat").as_bytes());
    assert!(tick(&mut state, &mut io, &cfg, &handler, false, now).alive);
    assert!(
        io.output
            .ends_with(b"Sec-WebSocket-Protocol: chat\r\n\r\n\x81\x02hi\x89\x01\x01")
    );
    assert!(!state.yielded);
    io.output.clear();
    io.input.extend(HELLO);
    assert!(tick(&mut state, &mut io, &cfg, &handler, false, now).alive);
    assert_eq!(io.output, b"\x88\x06\x03\xe8done");
    io.output.clear();
    io.input.extend(HELLO);
    io.input.extend(CLOSE);
    assert!(!tick(&mut state, &mut io, &cfg, &handler, false, now).alive);
    assert!(io.output.is_empty());
}

#[test]
fn frame_and_message_limits_close_once_without_a_second_http_reply() {
    let now = Instant::now();
    let pong = b"\x8a\x80\0\0\0\0";
    for (cfg, bytes, code) in [
        (HttpConfig::default(), vec![0x81, 0], 1002u16),
        (
            HttpConfig {
                max_body_bytes: 4,
                ..Default::default()
            },
            HELLO.to_vec(),
            1009,
        ),
        (
            HttpConfig {
                max_frames_per_sec: 1,
                ..Default::default()
            },
            pong.repeat(2),
            1008,
        ),
        (
            HttpConfig {
                max_control_frames_per_sec: 1,
                ..Default::default()
            },
            pong.repeat(2),
            1008,
        ),
    ] {
        let (mut state, mut io) = opened(&cfg, now);
        io.input.extend(bytes);
        io.input.extend(request("/"));
        let result = tick(&mut state, &mut io, &cfg, &Echo, false, now);
        assert!(!result.alive && result.logs.is_empty());
        assert_eq!(io.output, [&b"\x88\x02"[..], &code.to_be_bytes()].concat());
    }
}

#[test]
fn websocket_idle_and_fragment_deadlines_are_distinct_from_keep_alive() {
    let cfg = HttpConfig {
        keep_alive_timeout_ms: Some(1),
        idle_timeout_ms: 1000,
        body_timeout_ms: 200,
        ..Default::default()
    };
    let now = Instant::now();
    for partial in [false, true] {
        let (mut state, mut io) = opened(&cfg, now);
        assert_eq!(state.deadline(&cfg), Some(now + Duration::from_secs(1)));
        if partial {
            io.input.extend(b"\x01\x80\0\0\0\0");
            assert!(tick(&mut state, &mut io, &cfg, &Echo, false, now).alive);
            io.input.extend(b"\x8a\x80\0\0\0\0");
            assert!(
                tick(
                    &mut state,
                    &mut io,
                    &cfg,
                    &Echo,
                    false,
                    now + Duration::from_millis(150)
                )
                .alive
            );
        }
        let end = now + Duration::from_millis(if partial { 200 } else { 1000 });
        assert_eq!(state.deadline(&cfg), Some(end));
        assert!(tick(&mut state, &mut io, &cfg, &Echo, false, end).alive);
        assert_eq!(io.output, b"\x88\x02\x03\xe9");
        assert!(
            !tick(
                &mut state,
                &mut io,
                &cfg,
                &Echo,
                false,
                end + Duration::from_secs(1)
            )
            .alive
        );
    }
}

#[test]
fn forwarded_ip_and_partial_frame_remain_charged_until_disconnect() {
    let cfg = HttpConfig {
        trusted_proxies: vec!["10.0.0.2".parse().unwrap()],
        max_connections_per_ip: 1,
        ..Default::default()
    };
    let now = Instant::now();
    let admission = Admission::new(cfg.max_buffer_bytes);
    let mut state = State::new(now);
    state.lease = admission.acquire("10.0.0.2:80".parse().unwrap(), &cfg);
    let other = || admission.acquire("192.0.2.1:80".parse().unwrap(), &cfg);
    let mut io = ScriptedIo::new(extra("X-Forwarded-For: 192.0.2.1").as_bytes());
    assert!(tick(&mut state, &mut io, &cfg, &Echo, false, now).alive);
    assert!(other().is_none());
    io.input.extend(&HELLO[..9]);
    assert!(tick(&mut state, &mut io, &cfg, &Echo, false, now).alive);
    assert_eq!(state.retained_bytes(), 3);
    assert_eq!(
        admission.buffer_hint().free_bytes(),
        cfg.max_buffer_bytes - state.retained_bytes()
    );
    drop(state);
    assert!(other().is_some());
    assert_eq!(admission.buffer_hint().free_bytes(), cfg.max_buffer_bytes);
}

#[test]
fn bounded_reads_finish_a_large_message_when_capacity_exceeds_length() {
    let cfg = HttpConfig {
        max_buffer_bytes: 65536,
        ..Default::default()
    };
    let now = Instant::now();
    let (mut state, mut io) = opened(&cfg, now);
    io.input.extend(b"\x82\xfe\xc0\x00\0\0\0\0");
    assert!(tick(&mut state, &mut io, &cfg, &Echo, false, now).alive);
    for _ in 0..6 {
        io.input.extend([0x55; 8192]);
        assert!(tick(&mut state, &mut io, &cfg, &Echo, false, now).alive);
        assert!(io.input.is_empty());
        assert!(state.retained_bytes() <= cfg.max_buffer_bytes);
    }
    assert!(state.yielded);
    assert_eq!(state.output, b"\x82\x7e\xc0\x00");
    assert_eq!(state.payload.as_ref().unwrap().bytes().len(), 49152);
    assert!(tick(&mut state, &mut io, &cfg, &Echo, false, now).alive);
    assert_eq!(&io.output[..4], b"\x82\x7e\xc0\x00");
    assert_eq!(&io.output[4..], vec![0x55; 49152]);
}

#[test]
fn controls_do_not_grant_read_credit_and_close_writes_have_a_deadline() {
    let cfg = HttpConfig {
        min_read_grace_ms: 50,
        min_read_bytes_per_sec: 100,
        min_write_bytes_per_sec: 0,
        ..Default::default()
    };
    let now = Instant::now();
    let (mut state, mut io) = opened(&cfg, now);
    io.input.extend(b"\x01\x80\0\0\0\0");
    io.input.extend(b"\x8a\x80\0\0\0\0".repeat(10));
    assert!(tick(&mut state, &mut io, &cfg, &Echo, false, now).alive);
    let expired = now + Duration::from_millis(50);
    assert_eq!(state.deadline(&cfg), Some(expired));
    io.write_allowance = 0;
    assert!(tick(&mut state, &mut io, &cfg, &Echo, false, expired).alive);
    let end = expired + Duration::from_secs(5);
    assert_eq!(state.deadline(&cfg), Some(end));
    assert!(!tick(&mut state, &mut io, &cfg, &Echo, false, end).alive);
    assert!(io.output.is_empty());
}

#[test]
fn session_storage_is_charged_before_switch_and_after_messages() {
    struct Retained(usize);
    impl Handler for Retained {
        fn websocket(&self, _: &HttpContext) -> Result<Upgrade, Response> {
            Ok(Upgrade::new(Retained(self.0)))
        }
    }
    impl Session for Retained {
        fn on_message(&mut self, _: Message) -> Action {
            self.0 = 1025;
            Action::None
        }
        fn buffered_bytes(&self) -> usize {
            self.0
        }
    }
    let cfg = HttpConfig {
        max_buffer_bytes: 1024,
        ..Default::default()
    };
    let now = Instant::now();
    let mut state = State::new(now);
    let mut io = ScriptedIo::new(REQUEST.as_bytes());
    assert!(!tick(&mut state, &mut io, &cfg, &Retained(1024), false, now).alive);
    assert!(text(&io).starts_with("HTTP/1.1 503 "));
    let mut state = State::new(now);
    let mut io = ScriptedIo::new(REQUEST.as_bytes());
    assert!(tick(&mut state, &mut io, &cfg, &Retained(0), false, now).alive);
    io.output.clear();
    io.input.extend(HELLO);
    assert!(!tick(&mut state, &mut io, &cfg, &Retained(0), false, now).alive);
    assert_eq!(io.output, b"\x88\x02\x03\xf5");
}

#[test]
fn an_application_wake_coalesced_with_a_budget_yield_is_not_lost() {
    #[derive(Clone, Default)]
    struct Outbox(Arc<AtomicBool>);
    impl Handler for Outbox {
        fn websocket(&self, _: &HttpContext) -> Result<Upgrade, Response> {
            Ok(Upgrade::new(self.clone()))
        }
    }
    impl Session for Outbox {
        fn on_message(&mut self, _: Message) -> Action {
            Action::None
        }
        fn poll_outbound(&mut self, _: &Waker) -> Action {
            if self.0.swap(false, Ordering::Relaxed) {
                Action::Ping(vec![])
            } else {
                Action::None
            }
        }
    }
    let now = Instant::now();
    let cfg = HttpConfig::default();
    let handler = Outbox::default();
    let mut state = State::new(now);
    let mut io = ScriptedIo::new(REQUEST.as_bytes());
    assert!(tick(&mut state, &mut io, &cfg, &handler, false, now).alive);
    io.output.clear();
    // An interrupted read and alternating poll/frame steps exhaust the
    // budget immediately after the last empty poll.
    io.read_interrupts = 1;
    io.input
        .extend(b"\x8a\x80\0\0\0\0".repeat(IO_ATTEMPT_BUDGET / 2 - 1));
    assert!(tick(&mut state, &mut io, &cfg, &handler, false, now).alive);
    assert!(state.yielded && io.input.is_empty());
    handler.0.store(true, Ordering::Relaxed);
    assert!(tick(&mut state, &mut io, &cfg, &handler, false, now).alive);
    assert_eq!(io.output, b"\x89\0");
    assert!(!state.yielded);
}
