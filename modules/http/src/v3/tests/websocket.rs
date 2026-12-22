//! Extended CONNECT uses one full-duplex QUIC request stream per WebSocket.
use super::*;
use crate::websocket::{Action, Message, Session as WebSocket, Upgrade};

fn config() -> HttpConfig {
    let value = toml::from_str(
        r#"
        version = "v3"
        tls = { certificate = "cert.pem", private_key = "key.pem" }
        [[routes]]
        path = "/ws"
        websocket = true
        [[routes]]
        path = "/health"
        body = "ok"
        "#,
    )
    .unwrap();
    HttpConfig::parse(Some(&value)).unwrap()
}

fn session(cfg: HttpConfig) -> Session {
    let router = Router::new(&cfg).unwrap();
    Session::new(cfg, router)
}

fn connect(extra: &[(&[u8], &[u8])]) -> Vec<u8> {
    let mut fields: Vec<(&[u8], &[u8])> = vec![
        (b":protocol", b"websocket"),
        (b"sec-websocket-version", b"13"),
    ];
    fields.extend_from_slice(extra);
    method_head(b"CONNECT", b"/ws?private", &fields)
}

fn masked(first: u8, payload: &[u8]) -> Vec<u8> {
    assert!(payload.len() <= 125);
    let mask = [1, 2, 3, 4];
    let mut bytes = vec![first, 0x80 | payload.len() as u8];
    bytes.extend(mask);
    bytes.extend(payload.iter().enumerate().map(|(i, b)| b ^ mask[i % 4]));
    bytes
}

fn accept(s: &mut Session, id: u64, wire: &[u8]) -> Channel {
    let mut stream = s.open_id(id, wire, false);
    assert_eq!(
        stream.poll_limited(s, 0, 0, Waker::noop()),
        Ok(quic::Action::Continue)
    );
    let output = stream.drain();
    let mut input = output.as_slice();
    let fields = response_fields(&mut input);
    assert_eq!(fields[0], (b":status".into(), b"200".to_vec()));
    assert!(input.is_empty() && !stream.tx.finish);
    for (key, _) in &fields {
        assert!(!matches!(
            key.as_ref(),
            b"content-length"
                | b"content-type"
                | b"upgrade"
                | b"connection"
                | b"sec-websocket-accept"
        ));
    }
    let log = s.logs.last().unwrap();
    assert_eq!(log.method.as_deref(), Some("CONNECT"));
    assert_eq!(log.path(), Some("/ws"));
    assert_eq!(log.uri.as_deref(), Some("/ws"));
    assert_eq!(log.status, 200);
    assert!(fields.contains(&(b"x-request-id".into(), log.request_id.as_bytes().to_vec())));
    stream
}

// As in QUIC, an idle stream gets no send allowance until it requests one.
// Peel DATA framing even when credit splits a WebSocket frame across turns.
fn pump(stream: &mut Channel, s: &mut Session, now: u64, max: usize) -> Vec<u8> {
    let mut bytes = Vec::new();
    for _ in 0..128 {
        let credit = if Http3::wants_write(&stream.stream) {
            max
        } else {
            0
        };
        let action = stream.poll_limited(s, now, credit, Waker::noop()).unwrap();
        let output = stream.drain();
        let mut input = output.as_slice();
        while !input.is_empty() {
            assert_eq!(varint(&mut input), Some(0));
            let n = varint(&mut input).unwrap() as usize;
            assert!((1..=credit).contains(&n));
            bytes.extend_from_slice(&input[..n]);
            input = &input[n..];
        }
        if stream.tx.finish {
            assert_eq!(action, quic::Action::StopReceiving);
            return bytes;
        }
        assert_eq!(action, quic::Action::Continue);
        if stream.rx.is_empty() && !Http3::wants_write(&stream.stream) {
            return bytes;
        }
    }
    panic!("stalled WebSocket");
}

#[test]
fn extended_connect_requires_an_advertised_route_and_an_open_request_stream() {
    let mut disabled = Session::new(HttpConfig::default(), Echo);
    disabled
        .open(&connect(&[]), false)
        .reply(&mut disabled, 0, 400);

    let mut s = session(config());
    let settings = s.app.start(&mut s.control).unwrap();
    assert!(settings.ends_with(&[8, 1]));
    s.open(&connect(&[]), true).reply(&mut s, 0, 400);
    s.open(
        &method_head(b"CONNECT", b"/ws", &[(b":protocol", b"other")]),
        false,
    )
    .reply(&mut s, 0, 501);
    s.open(&connect(&[(b"origin", b"https://other.test")]), false)
        .reply(&mut s, 0, 403);
    s.open(&connect(&[(b"sec-websocket-key", b"invalid")]), false)
        .reply(&mut s, 0, 400);
    s.open(&connect(&[(b"content-length", b"1")]), false)
        .reply(&mut s, 0, 400);
}

#[test]
fn five_pseudo_fields_allow_the_full_regular_field_budget() {
    // Explicit Host prevents synthesizing an extra field for :authority.
    let mut fields: Vec<(&[u8], &[u8])> = vec![(b"host", b"example.test")];
    fields.resize(crate::types::MAX_HEADERS - 1, (b"x", b"v"));
    let mut s = session(config());
    let _stream = accept(&mut s, 0, &connect(&fields));
    fields.push((b"x", b"v"));
    s.open_id(4, &connect(&fields), false).reply(&mut s, 1, 431);
}

#[test]
fn zero_credit_defers_only_this_stream_and_preserves_coalesced_payloads() {
    let mut cfg = config();
    cfg.max_body_bytes = 4;
    let mut s = session(cfg);
    let data = frame::data(&[masked(0x81, b"abc"), masked(0x82, b"def")].concat());
    let mut stream = accept(&mut s, 0, &[connect(&[]), data.clone()].concat());
    assert_eq!(stream.rx, data);
    assert!(s.control.feedback.is_empty());
    let budget = s.lease.buffer_limit();
    stream.tick_limited(&mut s, 1, 0).unwrap();
    assert!(Http3::wants_write(&stream.stream));
    assert!(s.lease.buffer_limit() < budget);
    let queued = stream.rx.len();
    assert_ne!(queued, 0);
    stream.tick_limited(&mut s, 2, 0).unwrap();
    assert_eq!(stream.rx.len(), queued);
    let mut health = s.open_id(4, &method_head(b"GET", b"/health", &[]), true);
    assert_eq!(health.reply(&mut s, 2, 200), b"ok");

    // Both messages share a DATA frame larger than the per-message limit.
    // The HTTP/3 frame budget was already charged on its first fragment.
    s.app.config.max_frames_per_sec = 3;
    assert_eq!(pump(&mut stream, &mut s, 3, 1), b"\x81\x03abc\x82\x03def");
    assert_eq!(s.logs.len(), 2);
    assert_ne!(s.logs[0].request_id, s.logs[1].request_id);
    drop(stream);
    assert_eq!(s.lease.buffer_limit(), budget);
}

#[test]
fn fragmented_message_ping_and_close_survive_arbitrary_data_boundaries() {
    let mut s = session(config());
    let mut stream = accept(&mut s, 0, &connect(&[]));
    let incoming = [
        masked(0x01, b"h"),
        masked(0x89, b"ping"),
        masked(0x80, b"i"),
        masked(0x88, &1000u16.to_be_bytes()),
    ]
    .concat();
    for byte in incoming {
        stream.append(&frame::data(&[byte]), false);
    }
    stream.append(&[], true);
    assert_eq!(
        pump(&mut stream, &mut s, 1, 2),
        b"\x8a\x04ping\x81\x02hi\x88\x02\x03\xe8"
    );
    assert!(stream.tx.finish);
    assert_eq!(s.logs.len(), 1);
}

#[test]
fn bad_tunnel_frames_and_stalled_writes_do_not_cancel_sibling_streams() {
    let mut cfg = config();
    cfg.write_timeout_ms = 50;
    let mut s = session(cfg);
    let mut blocked = s.open(&connect(&[]), false);
    blocked.tick(&mut s, 0).unwrap();
    blocked.tick_limited(&mut s, 50, 0).unwrap();
    assert!(blocked.stream.reset);

    let mut other = accept(&mut s, 4, &connect(&[]));
    other.append(&frame::headers(&[(b"x-trailer", b"no")]), false);
    assert_eq!(
        other.poll_limited(&mut s, 1, 0, Waker::noop()),
        Ok(quic::Action::Reset)
    );

    let mut last = accept(&mut s, 8, &connect(&[]));
    last.append(&frame::data(&masked(0x81, b"ok")), false);
    // The HTTP write clock ends once the opening HEADERS have drained.
    assert_eq!(pump(&mut last, &mut s, 100, 10), b"\x81\x02ok");
}

#[test]
fn session_memory_must_fit_before_committing_200() {
    struct Large;
    impl Handler for Large {
        fn websocket(&self, _: &HttpContext) -> Result<Upgrade, Response> {
            Ok(Upgrade::new(Large))
        }
    }
    impl WebSocket for Large {
        fn on_message(&mut self, _: Message) -> Action {
            Action::None
        }
        fn buffered_bytes(&self) -> usize {
            4096
        }
    }
    let mut cfg = config();
    cfg.max_buffer_bytes = 4096;
    let mut s = Session::new(cfg, Large);
    s.open(&connect(&[]), false).reply(&mut s, 0, 503);
    assert_eq!(s.logs.len(), 1);
    assert_eq!(s.lease.buffer_limit(), 4096);
}

#[test]
fn goaway_keeps_the_last_stream_open_but_shutdown_sends_going_away() {
    let mut s = session(config());
    let _ = Http3::drain(&mut s.control, 4);
    let mut stream = accept(&mut s, 0, &connect(&[]));
    Http3::shutdown(&mut s.control);
    assert_eq!(pump(&mut stream, &mut s, 1, 10), b"\x88\x02\x03\xe9");
}

#[test]
fn idle_and_blocked_streams_park_until_input_or_write_credit() {
    #[derive(Default)]
    struct Signal(AtomicBool);
    impl std::task::Wake for Signal {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::Relaxed);
        }
    }
    let signal = Arc::new(Signal::default());
    let waker = Waker::from(signal.clone());
    let mut s = session(config());
    let mut ch = accept(&mut s, 0, &connect(&[]));
    ch.poll_limited(&mut s, 1, 0, &waker).unwrap();
    assert!(!signal.0.load(Ordering::Relaxed));
    ch.append(
        &frame::data(&[masked(0x81, b"one"), masked(0x81, b"two")].concat()),
        false,
    );
    ch.poll_limited(&mut s, 2, 0, &waker).unwrap();
    assert!(signal.0.swap(false, Ordering::Relaxed));
    assert!(Http3::wants_write(&ch.stream));
    assert!(!ch.rx.is_empty());
    ch.poll_limited(&mut s, 3, 0, &waker).unwrap();
    assert!(!signal.0.load(Ordering::Relaxed));
    assert_eq!(pump(&mut ch, &mut s, 4, 8), b"\x81\x03one\x81\x03two");
    ch.poll_limited(&mut s, 5, 0, &waker).unwrap();
    assert!(!signal.0.load(Ordering::Relaxed));
    assert!(!Http3::wants_write(&ch.stream));
}

#[test]
fn message_deadline_and_limit_apply_across_data_frames() {
    let mut cfg = config();
    cfg.body_timeout_ms = 20;
    cfg.max_body_bytes = 4;
    let mut s = session(cfg);
    let mut slow = accept(&mut s, 0, &connect(&[]));
    let mut large = accept(&mut s, 4, &connect(&[]));
    for ch in [&mut slow, &mut large] {
        // An idle open stream can start a message after body_timeout_ms.
        ch.append(&frame::data(&masked(0x01, b"abc")), false);
        assert!(pump(ch, &mut s, 30, 8).is_empty());
    }
    large.append(&frame::data(&masked(0x80, b"de")), false);
    assert_eq!(pump(&mut large, &mut s, 31, 8), b"\x88\x02\x03\xf1");
    assert!(large.tx.finish);
    assert!(pump(&mut slow, &mut s, 49, 8).is_empty());
    assert_eq!(pump(&mut slow, &mut s, 50, 8), b"\x88\x02\x03\xe9");
    assert!(slow.tx.finish);
}
