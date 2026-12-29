use super::*;
use crate::websocket::{Action, Echo, Message, Session as WebSocketSession, Upgrade};

// Literal CONNECT and :protocol, then http, /, authority a, version 13.
pub(super) const CONNECT: &[u8] = b"\x02\x07CONNECT\x00\x09:protocol\x09websocket\x86\x84\x01\x01a\x00\x15sec-websocket-version\x0213";
pub(super) const TEXT: &[u8] = b"\x81\x82\x01\x02\x03\x04ni";
const CLOSE: &[u8] = b"\x88\x82\x01\x02\x03\x04\x02\xea";

pub(super) fn enabled(mut client: Client) -> Client {
    client.cfg.routes.push(crate::RouteConfig {
        websocket: true,
        ..Default::default()
    });
    client.session = Session::new(client.session.lease);
    client.session.start(&client.cfg, &Echo, client.start);
    client
}

fn frames(mut wire: &[u8]) -> impl Iterator<Item = Frame<'_>> {
    std::iter::from_fn(move || {
        let f = parse(wire).unwrap()?;
        wire = &wire[9 + f.payload.len()..];
        Some(f)
    })
}

pub(super) fn data(client: &Client, id: u32) -> Vec<u8> {
    frames(&client.peer.wire)
        .filter(|f| f.kind == DATA && f.id == id)
        .flat_map(|f| f.payload.iter().copied())
        .collect()
}

#[test]
fn advertises_extended_connect_only_when_enabled_with_either_window_size() {
    let minimum = minimum_buffer_bytes(&HttpConfig::default());
    for budget in [minimum, HttpConfig::default().max_buffer_bytes] {
        let advertised = |c: &Client| {
            let settings = parse(&c.session.output).unwrap().unwrap();
            assert_eq!(settings.kind, SETTINGS);
            settings
                .payload
                .chunks_exact(6)
                .any(|v| v == [0, 8, 0, 0, 0, 1])
        };
        let mut c = Client::with_budget(budget);
        assert!(!advertised(&c));
        assert!(advertised(&enabled(Client::with_budget(budget))));
        headers(&mut c.peer.input, 1, false, CONNECT);
        headers(&mut c.peer.input, 3, true, POST);
        assert!(c.tick(0));
        assert!(
            frames(&c.peer.wire)
                .any(|f| f.id == 1 && f.kind == RST_STREAM && number(f.payload) == PROTOCOL_ERROR)
        );
        assert_eq!(data(&c, 3), b"ok");
    }
}

#[test]
fn data_can_precede_the_response_and_split_or_combine_websocket_frames() {
    let mut c = enabled(Client::new());
    c.cfg.max_body_bytes = 2;
    headers(&mut c.peer.input, 1, false, CONNECT);
    push(&mut c.peer.input, DATA, 0, 1, &TEXT[..3]);
    push(
        &mut c.peer.input,
        DATA,
        0,
        1,
        &[&TEXT[3..], TEXT, CLOSE].concat(),
    );
    for ms in 0..10 {
        assert!(c.tick_with(ms, &Echo));
    }
    assert_eq!(c.logs.len(), 1);
    assert_eq!(c.logs[0].method.as_deref(), Some("CONNECT"));
    assert_eq!(c.logs[0].status, 200);
    let head = frames(&c.peer.wire)
        .find(|f| f.kind == HEADERS && f.id == 1)
        .unwrap();
    assert_eq!(head.flags, END_HEADERS);
    let fields = hpack::Decoder::default()
        .decode(head.payload, 1024)
        .unwrap()
        .unwrap();
    assert!(fields.contains(&(b":status".into(), b"200".to_vec())));
    assert!(fields.contains(&(
        b"x-request-id".into(),
        c.logs[0].request_id.as_bytes().to_vec()
    )));
    assert!(!fields.iter().any(|(k, _)| matches!(
        k.as_ref(),
        b"connection" | b"upgrade" | b"content-type" | b"content-length" | b"sec-websocket-accept"
    )));
    assert_eq!(data(&c, 1), b"\x81\x02ok\x81\x02ok\x88\x02\x03\xe8");
    assert!(frames(&c.peer.wire).any(|f| f.kind == DATA && f.flags & END_STREAM != 0));
    push(&mut c.peer.input, DATA, END_STREAM, 1, &[]);
    assert!(c.tick_with(11, &Echo));
    assert!(!frames(&c.peer.wire).any(|f| f.kind == RST_STREAM));
    assert!(c.session.streams.is_empty());
}

#[test]
fn zero_stream_window_does_not_stop_a_sibling_or_lose_partial_writes() {
    let mut c = enabled(Client::new());
    push(&mut c.peer.input, SETTINGS, 0, 0, &[0, 4, 0, 0, 0, 0]);
    headers(&mut c.peer.input, 1, false, CONNECT);
    headers(&mut c.peer.input, 3, false, CONNECT);
    for id in [1, 3] {
        push(&mut c.peer.input, DATA, 0, id, TEXT);
    }
    credit(&mut c.peer.input, 3, 4);
    for ms in 0..5 {
        assert!(c.tick_with(ms, &Echo));
    }
    assert!(data(&c, 1).is_empty());
    assert_eq!(data(&c, 3), b"\x81\x02ok");
    assert!(!c.session.streams.has_work(0));
    for n in 1..=4 {
        credit(&mut c.peer.input, 1, 1);
        assert!(c.tick_with(10 + n, &Echo));
        assert_eq!(data(&c, 1).len(), n as usize);
    }
    assert_eq!(data(&c, 1), b"\x81\x02ok");
    reset(&mut c.peer.input, 1, CANCEL);
    credit(&mut c.peer.input, 3, 4);
    push(&mut c.peer.input, DATA, END_STREAM, 3, CLOSE);
    for ms in 20..25 {
        assert!(c.tick_with(ms, &Echo));
    }
    assert!(c.session.streams.is_empty());
    assert_eq!(data(&c, 3), b"\x81\x02ok\x88\x02\x03\xe8");
}

#[test]
fn data_wakes_an_idle_tunnel_when_connection_send_credit_is_exhausted() {
    #[derive(Clone, Default)]
    struct Sink(Arc<std::sync::atomic::AtomicUsize>);
    impl Handler for Sink {
        fn handle(&self, _: &HttpContext) -> Response {
            Response {
                status: 200,
                headers: vec![],
                body: vec![0; INITIAL_WINDOW as usize].into(),
            }
        }
        fn websocket(&self, _: &HttpContext) -> Result<Upgrade, Response> {
            Ok(Upgrade::new(self.clone()))
        }
    }
    impl WebSocketSession for Sink {
        fn on_message(&mut self, message: Message) -> Action {
            assert_eq!(message, Message::Text("ok".into()));
            self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Action::None
        }
    }
    let mut c = enabled(Client::new());
    let sink = Sink::default();
    headers(&mut c.peer.input, 1, true, POST);
    for ms in 0..10 {
        assert!(c.tick_with(ms, &sink));
    }
    assert_eq!(data(&c, 1).len(), INITIAL_WINDOW as usize);
    headers(&mut c.peer.input, 3, false, CONNECT);
    for ms in 10..13 {
        assert!(c.tick_with(ms, &sink));
    }
    assert!(!c.session.streams.has_work(0));
    push(&mut c.peer.input, DATA, 0, 3, TEXT);
    for ms in 13..16 {
        assert!(c.tick_with(ms, &sink));
    }
    assert_eq!(sink.0.load(std::sync::atomic::Ordering::Relaxed), 1);
    assert!(
        frames(&c.peer.wire).any(|f| f.kind == WINDOW_UPDATE
            && f.id == 3
            && number(f.payload) == TEXT.len() as u32)
    );
}

#[test]
fn malformed_or_ended_tunnels_do_not_affect_other_requests() {
    let mut c = enabled(Client::new());
    headers(&mut c.peer.input, 1, true, CONNECT);
    headers(&mut c.peer.input, 3, false, CONNECT);
    assert!(c.tick_with(0, &Echo));
    assert_eq!(c.logs[0].status, 400);
    assert_eq!(c.logs[1].status, 200);
    push(&mut c.peer.input, HEADERS, END_STREAM | END_HEADERS, 3, &[]);
    headers(&mut c.peer.input, 5, true, POST);
    assert!(c.tick(1));
    assert!(
        frames(&c.peer.wire)
            .any(|f| f.id == 3 && f.kind == RST_STREAM && number(f.payload) == PROTOCOL_ERROR)
    );
    assert_eq!(data(&c, 5), b"ok");
}

#[test]
fn only_worker_drain_closes_tunnels_after_the_request_limit() {
    let mut c = enabled(Client::new());
    c.cfg.keep_alive_max_requests = 1;
    headers(&mut c.peer.input, 1, false, CONNECT);
    assert!(c.tick_with(0, &Echo));
    assert!(c.session.drain_until.is_none());
    headers(&mut c.peer.input, 3, true, POST);
    push(&mut c.peer.input, DATA, 0, 1, TEXT);
    for ms in 1..5 {
        assert!(c.tick_with(ms, &Echo));
    }
    assert_eq!(data(&c, 1), b"\x81\x02ok");
    assert!(
        frames(&c.peer.wire)
            .any(|f| f.id == 3 && f.kind == RST_STREAM && number(f.payload) == REFUSED_STREAM)
    );
    for ms in 5..10 {
        if !c.tick_mode(ms, &Echo, Waker::noop(), true) {
            break;
        }
    }
    assert_eq!(data(&c, 1), b"\x81\x02ok\x88\x02\x03\xe9");
    assert_eq!(frames(&c.peer.wire).filter(|f| f.kind == GOAWAY).count(), 1);
}

#[test]
fn duplicate_protocol_resets_one_stream_and_preserves_dynamic_table() {
    let mut c = enabled(Client::new());
    let mut duplicate =
        CONNECT[..CONNECT.len() - b"\x00\x15sec-websocket-version\x0213".len()].to_vec();
    duplicate.extend_from_slice(b"\x00\x09:protocol\x09websocket\x40\x01x\x01y");
    headers(&mut c.peer.input, 1, false, &duplicate);
    headers(&mut c.peer.input, 3, true, &[POST, b"\xbe"].concat());
    assert!(c.tick(0));
    assert!(
        frames(&c.peer.wire)
            .any(|f| f.id == 1 && f.kind == RST_STREAM && number(f.payload) == PROTOCOL_ERROR)
    );
    assert_eq!(data(&c, 3), b"ok");
}

#[test]
fn a_tunnel_over_budget_returns_all_connection_credit_once() {
    let mut c = enabled(Client::new());
    headers(&mut c.peer.input, 1, false, CONNECT);
    assert!(c.tick_with(0, &Echo));
    c.peer.wire.clear();
    let mut sibling = c.session.lease.for_stream().unwrap();
    assert!(sibling.retain(sibling.buffer_limit() - TEXT.len()));
    for _ in 0..2 {
        push(&mut c.peer.input, DATA, 0, 1, TEXT);
    }
    assert!(c.tick_with(1, &Echo));
    assert!(c.session.streams.is_empty());
    assert!(
        frames(&c.peer.wire)
            .any(|f| f.id == 1 && f.kind == RST_STREAM && number(f.payload) == ENHANCE_YOUR_CALM)
    );
    let released: usize = frames(&c.peer.wire)
        .filter(|f| f.id == 0 && f.kind == WINDOW_UPDATE)
        .map(|f| number(f.payload) as usize)
        .sum();
    assert_eq!(released, 2 * TEXT.len());
    drop(sibling);
    headers(&mut c.peer.input, 3, true, POST);
    assert!(c.tick(2));
    assert_eq!(data(&c, 3), b"ok");
}

#[test]
fn partial_websocket_frame_expires_without_ending_its_sibling() {
    let mut c = enabled(Client::new());
    c.cfg.body_timeout_ms = 30;
    for id in [1, 3] {
        headers(&mut c.peer.input, id, false, CONNECT);
    }
    assert!(c.tick_with(0, &Echo));
    push(&mut c.peer.input, DATA, 0, 1, &TEXT[..1]);
    assert!(c.tick_with(1, &Echo));
    assert_eq!(
        c.session.streams.deadline(false),
        Some(c.start + Duration::from_millis(31))
    );
    push(&mut c.peer.input, DATA, 0, 3, TEXT);
    assert!(c.tick_with(31, &Echo));
    assert_eq!(data(&c, 1), b"\x88\x02\x03\xe9");
    assert_eq!(data(&c, 3), b"\x81\x02ok");
    assert_eq!(c.session.streams.len(), 1);
}

#[test]
fn extended_connect_settings_and_dispatch_follow_the_tcp_listener() {
    let cfg: HttpConfig = toml::from_str(
        r#"
        listen = [{address="127.0.0.1:8080", versions=["v2"]}]
        routes = [{body = "public"}]
        [[listeners]]
        address = "127.0.0.1:8081"
        versions = ["v2"]
        [[listeners.sites]]
        server_names = ["a"]
        routes = [{websocket = true}]
        "#,
    )
    .unwrap();
    let router = crate::Router::new(&cfg).unwrap();
    let compiled = crate::worker_config(cfg.clone());
    for (listener, allowed) in cfg.listener_groups().zip([false, true]) {
        let mut client = Client::new();
        client.cfg = (*compiled).clone();
        client.session = Session::new(client.session.lease);
        let handler = router
            .for_listener(listener.routing.key().as_deref())
            .unwrap();
        client.session.start(&client.cfg, &handler, client.start);
        let settings = parse(&client.session.output).unwrap().unwrap();
        assert_eq!(
            settings
                .payload
                .chunks_exact(6)
                .any(|v| v == [0, 8, 0, 0, 0, 1]),
            allowed
        );
        headers(&mut client.peer.input, 1, false, CONNECT);
        let unknown = hpack::Encoder::request(&[
            (b":method", b"CONNECT"),
            (b":protocol", b"other"),
            (b":scheme", b"http"),
            (b":authority", b"a"),
            (b":path", b"/"),
        ]);
        headers(&mut client.peer.input, 3, true, &unknown);
        assert!(client.tick_with(0, &handler));
        for id in [1, 3] {
            let rejected = frames(&client.peer.wire)
                .any(|f| f.id == id && f.kind == RST_STREAM && number(f.payload) == PROTOCOL_ERROR);
            assert_eq!(rejected, !allowed, "stream {id}");
        }
        assert_eq!(client.logs.iter().any(|log| log.status == 200), allowed);
        assert_eq!(client.logs.iter().any(|log| log.status == 501), allowed);
    }
}
