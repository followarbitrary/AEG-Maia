//! In-memory datagrams exercise the same dispatch, packet protection, timer,
//! and TLS paths as the worker, using a private binary echo protocol.
use super::handshake::tests::{ALPN, endpoints};
use super::*;
use rustls::quic::{self, KeyChange};
use std::time::Duration;

const CLIENT: &[u8] = b"client";
const ORIGINAL: &[u8] = b"original";
const PARAMS: &[u8] = b"\x0f\x06client\x09\x01\x03\x04\x02\x60\x00\x05\x02\x60\x00\x07\x02\x60\x00";

const MESSAGE: &[u8] = b"\x00\xffping";

struct TestBudget;

impl Budget for TestBudget {
    fn buffer_limit(&self) -> usize {
        1 << 20
    }

    fn retain(&mut self, bytes: usize) -> bool {
        bytes <= self.buffer_limit()
    }
}

struct Echo;

impl Application for Echo {
    type Budget = TestBudget;
    type Event = u64;
    type Session = bool;
    type Uni = ();
    type Bidi = u64;

    fn start(&self, _: &mut bool) -> Option<Vec<u8>> {
        Some(b"ready".to_vec())
    }

    fn receive_uni(ready: &mut bool, _: &mut (), bytes: &[u8], _: bool) -> Result<(), u64> {
        assert_eq!(bytes, b"echo");
        assert!(!*ready);
        *ready = true;
        Ok(())
    }

    fn open(&self, _: &TestBudget, id: u64, _: Instant) -> Option<u64> {
        Some(id)
    }

    fn wants_write(_: &u64) -> bool {
        false
    }

    fn poll(
        ready: &mut bool,
        id: &mut u64,
        input: &mut Input<'_>,
        output: &mut Output,
        ctx: &mut Context<'_, Self>,
    ) -> Result<Action, u64> {
        if !input.available().is_empty() {
            assert!(*ready, "unidirectional preface must be processed first");
            assert_eq!(ctx.tls.server_name.as_deref(), Some("localhost"));
            assert_eq!(ctx.tls.negotiated_alpn.as_deref(), Some(ALPN));
            assert_eq!(ctx.tls.protocol_version, Some(0x0304));
            output.data.extend(input.available());
            input.consume(input.available().len());
            assert!(input.finished());
            output.finish = true;
            ctx.events.push(*id);
        }
        Ok(Action::Continue)
    }
}

fn crypto(bytes: &[u8]) -> Vec<u8> {
    let mut frame = vec![6, 0];
    put(bytes.len() as u64, &mut frame);
    frame.extend(bytes);
    frame
}

fn drive(server: &mut Server<Echo>, events: &mut Vec<u64>, now: Instant) -> Vec<Vec<u8>> {
    let mut packets = Vec::new();
    let conn = &mut server.connections.values_mut().next().unwrap().conn;
    let deadline = conn.drive(
        &server.service,
        |data| {
            packets.push(data.to_vec());
            Ok(data.len())
        },
        now,
        Waker::noop(),
        events,
    );
    assert!(deadline.is_some());
    packets
}

// Acknowledge numbers start at zero. These test flights have no gaps.
fn crypto_bytes(mut payload: &[u8], out: &mut Vec<u8>) {
    if payload.starts_with(&[2]) {
        assert_eq!(&payload[..5], &[2, 0, 0, 0, 0]);
        payload = &payload[5..];
    }
    assert_eq!(varint(&mut payload), Some(6));
    assert_eq!(varint(&mut payload), Some(out.len() as u64));
    let len = varint(&mut payload).unwrap() as usize;
    out.extend(&payload[..len]);
    assert!(payload[len..].iter().all(|&n| n == 0));
}

struct Flight {
    server: Server<Echo>,
    route: Route,
    datagram: Vec<u8>,
    app: quic::Keys,
    now: Instant,
}

// Prepare a valid coalesced Finished and 1-RTT stream data at a known time.
fn flight() -> Flight {
    let now = Instant::now();
    let (tls, mut client) = endpoints(ALPN, PARAMS);
    let config = Config {
        max_connections: 1,
        handshake_timeout_ms: 20,
        idle_timeout_ms: 1000,
        keep_alive_timeout_ms: 1000,
        drain_timeout_ms: 1000,
        max_bidi_total: 0,
    };
    let mut server = Server::new(config, tls, Echo, Vec::new(), TimerService::new());
    let route = Route {
        socket: 0,
        peer: "127.0.0.1:29000".parse().unwrap(),
        local: None,
    };
    let mut events = Vec::new();
    let mut hello = Vec::new();
    assert!(client.write_hs(&mut hello).is_none());
    let initial = packet::initial(ORIGINAL);
    let mut wire = packet::seal(
        Level::Initial,
        ORIGINAL,
        CLIENT,
        0,
        &crypto(&hello),
        &initial.remote,
    )
    .unwrap();
    let mut admissions = 0;
    let mut admit = |peer| {
        assert_eq!(peer, route.peer);
        admissions += 1;
        Some(TestBudget)
    };
    server.receive(&mut admit, route, &wire[..1199], now);
    wire[100] ^= 1;
    server.receive(&mut admit, route, &wire, now);
    assert!(server.connections.is_empty());
    wire[100] ^= 1;
    server.receive(&mut admit, route, &wire, now);
    assert_eq!(server.connections.len(), 1);
    assert_eq!(admissions, 1);
    let flight = drive(&mut server, &mut events, now);
    assert!(events.is_empty());
    let first = packet::parse(&flight[0], CLIENT.len()).unwrap();
    let id = first.scid;
    assert_eq!(first.dcid, CLIENT);
    let mut server_hello = Vec::new();
    crypto_bytes(
        &packet::open(&first, &initial.local, 0).unwrap().1,
        &mut server_hello,
    );
    client
        .read_hs_in_space(&server_hello, quic::Space::Initial)
        .unwrap();
    let mut finished = Vec::new();
    let Some(KeyChange::Handshake { keys }) = client.write_hs(&mut finished) else {
        panic!("missing handshake keys")
    };
    let mut messages = Vec::new();
    for data in &flight[1..] {
        let header = packet::parse(data, CLIENT.len()).unwrap();
        assert_eq!(header.level, Level::Handshake);
        let (_, frame) = packet::open(&header, &keys.remote, 0).unwrap();
        crypto_bytes(&frame, &mut messages);
    }
    client
        .read_hs_in_space(&messages, quic::Space::Handshake)
        .unwrap();
    let Some(KeyChange::OneRtt { keys: app, .. }) = client.write_hs(&mut finished) else {
        panic!("missing 1-RTT keys")
    };
    let mut datagram = packet::seal(
        Level::Handshake,
        id,
        CLIENT,
        0,
        &crypto(&finished),
        &keys.local,
    )
    .unwrap();
    // A unidirectional preface (stream 2), then a message and FIN on stream 0.
    let mut payload = b"\x0a\x02\x04echo\x0b\x00".to_vec();
    put(MESSAGE.len() as u64, &mut payload);
    payload.extend_from_slice(MESSAGE);
    let data = packet::seal(Level::Application, id, CLIENT, 0, &payload, &app.local).unwrap();
    // A short-header packet cannot be dispatched before client Finished.
    server.receive(&mut |_| None, route, &data, now);
    assert!(drive(&mut server, &mut events, now).is_empty());
    assert!(events.is_empty());
    datagram.extend_from_slice(&data);
    Flight {
        server,
        route,
        datagram,
        app,
        now,
    }
}

fn assert_expired(server: &mut Server<Echo>, now: Instant) {
    let mut events = Vec::new();
    let conn = &mut server.connections.values_mut().next().unwrap().conn;
    let next = conn.drive(
        &server.service,
        |data| Ok(data.len()),
        now,
        Waker::noop(),
        &mut events,
    );
    assert!(next.is_none());
    assert!(events.is_empty());
}

#[test]
fn late_finished_cannot_bypass_the_handshake_deadline() {
    let Flight {
        mut server,
        route,
        datagram,
        now,
        ..
    } = flight();
    let late = now + Duration::from_millis(server.service.config.handshake_timeout_ms);
    server.receive(&mut |_| None, route, &datagram, late);
    assert_expired(&mut server, late);
}

#[test]
fn authenticated_packet_cannot_revive_an_expired_connection() {
    let Flight {
        mut server,
        route,
        datagram,
        app,
        now,
    } = flight();
    let mut events = Vec::new();
    server.receive(&mut |_| None, route, &datagram, now);
    drive(&mut server, &mut events, now);
    assert_eq!(events, [0]);
    let id = server.connections.keys().next().unwrap();
    let ping = packet::seal(Level::Application, id, CLIENT, 1, &[1], &app.local).unwrap();
    let late = now + Duration::from_millis(server.service.config.idle_timeout_ms);
    server.receive(&mut |_| None, route, &ping, late);
    assert_expired(&mut server, late);
}

#[test]
fn encrypted_initial_to_echo_and_duplicate_suppression() {
    let Flight {
        mut server,
        route,
        datagram,
        app,
        now,
    } = flight();
    let mut events = Vec::new();
    server.receive(&mut |_| None, route, &datagram, now);
    let replies = drive(&mut server, &mut events, now);
    assert_eq!(events, [0]);
    let mut streams = Vec::new();
    for data in replies {
        let header = packet::parse(&data, CLIENT.len()).unwrap();
        assert_eq!(header.level, Level::Application);
        let (_, bytes) = packet::open(&header, &app.remote, 0).unwrap();
        let mut input = bytes.strip_prefix(&[2, 0, 0, 0, 0]).unwrap_or(&bytes);
        if !matches!(input.first(), Some(14 | 15)) {
            continue;
        }
        let kind = varint(&mut input).unwrap();
        let stream = varint(&mut input).unwrap();
        assert_eq!(varint(&mut input), Some(0));
        let length = varint(&mut input).unwrap() as usize;
        assert_eq!(input.len(), length);
        streams.push((kind, stream, input.to_vec()));
    }
    assert_eq!(
        streams,
        [(14, 3, b"ready".to_vec()), (15, 0, MESSAGE.to_vec())]
    );

    // Replaying the same packet elicits only an ACK, never another echo.
    events.clear();
    server.receive(&mut |_| None, route, &datagram, now);
    let replies = drive(&mut server, &mut events, now);
    assert!(events.is_empty());
    assert_eq!(replies.len(), 1);
    let header = packet::parse(&replies[0], CLIENT.len()).unwrap();
    let (_, payload) = packet::open(&header, &app.remote, 0).unwrap();
    assert_eq!(payload, [2, 0, 0, 0, 0]);
}

#[cfg(target_os = "linux")]
#[test]
fn connector_only_attaches_the_named_modules_assigned_listeners() {
    use crate::net::ListenerBinding;
    use std::net::UdpSocket;
    let listeners = ["alpha", "beta", "alpha"]
        .into_iter()
        .enumerate()
        .map(|(i, module)| {
            let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
            socket.set_nonblocking(true).unwrap();
            let binding = ListenerBinding {
                address: socket.local_addr().unwrap(),
                module: module.to_owned(),
                name: format!("udp-{i}"),
            };
            (binding, socket)
        })
        .collect();
    let connector = Connector::new().with_udp_listeners(listeners);
    let (tls, _) = endpoints(ALPN, PARAMS);
    let config = Config {
        max_connections: 1,
        handshake_timeout_ms: 20,
        idle_timeout_ms: 1000,
        keep_alive_timeout_ms: 1000,
        drain_timeout_ms: 1000,
        max_bidi_total: 0,
    };
    for (module, names) in [
        ("alpha", vec!["udp-0", "udp-2"]),
        ("beta", vec!["udp-1"]),
        ("idle", vec![]),
    ] {
        let mut server =
            connector.quic_server(module, config, tls.clone(), Echo, TimerService::new());
        assert_eq!(server.sockets.len(), names.len());
        for (socket, name) in server.sockets.iter().zip(names) {
            let owned = connector.udp_listener(module, name).unwrap();
            assert_eq!(socket.local_addr().unwrap(), owned.local_addr().unwrap());
        }
        assert!(
            server
                .tick(|_| panic!("no admission before activation"))
                .unwrap()
                .is_empty()
        );
        assert!(!server.has_pending_work());
        server.quiesce();
        assert!(server.is_drained());
    }
}
