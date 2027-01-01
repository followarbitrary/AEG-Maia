//! In-memory datagrams exercise the same dispatch, packet protection, timer,
//! and TLS paths as the worker, using a private binary echo protocol.
use super::handshake::tests::{ALPN, endpoints};
use super::*;
use rustls::quic::{self, KeyChange};
use std::task::Poll;
use std::time::Duration;

mod early;

const CLIENT: &[u8] = b"client";
const ORIGINAL: &[u8] = b"original";
const PARAMS: &[u8] = b"\x0f\x06client\x09\x01\x03\x04\x02\x60\x00\x05\x02\x60\x00\x07\x02\x60\x00";

const MESSAGE: &[u8] = b"\x00\xffping";
// One fixture exercises the HTTP/3 two-write pattern over the echo transport.
// Static QPACK HEADERS for GET https://localhost/ and :status 200, then DATA.
const SHORT_GET: &[u8] = b"\x01\x10\x00\x00\xd1\xd7\xc1\x50\x09localhost";
const SHORT_HEADERS: &[u8] = b"\x01\x03\x00\x00\xd9";
const SHORT_DATA: &[u8] = b"\x00\x02ok";

use std::sync::atomic::AtomicUsize;

#[derive(Default)]
struct TestBudget {
    validations: Arc<AtomicUsize>,
    busy: Arc<AtomicBool>,
}

impl Budget for TestBudget {
    fn validated(&mut self) {
        self.validations.fetch_add(1, Ordering::Relaxed);
    }
    fn buffer_limit(&self) -> usize {
        1 << 20
    }

    fn retain(&mut self, bytes: usize) -> bool {
        !self.busy.load(Ordering::Relaxed) && bytes <= self.buffer_limit()
    }
}

#[derive(Default)]
struct Echo {
    validations: Arc<AtomicUsize>,
    busy: Arc<AtomicBool>,
    defer_open: bool,
    refuse_migration: bool,
    streams: AtomicUsize,
    resets: AtomicUsize,
    uni_time: Mutex<Option<Instant>>,
}

impl Application for Echo {
    type Budget = TestBudget;
    type Event = u64;
    type Session = bool;
    type Uni = ();
    type Bidi = (u64, bool); // stream ID and pending short DATA

    const INCREMENTAL_BIDI_INPUT: bool = true;

    fn migrate(&self, _: &mut TestBudget, _: SocketAddr) -> bool {
        !self.refuse_migration
    }

    fn start(&self, _: &mut bool) -> Option<Vec<u8>> {
        Some(b"ready".to_vec())
    }

    fn on_stream(&self, _: &mut bool, _: Instant) -> Result<(), u64> {
        self.streams.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn on_reset(&self, _: &mut bool, _: Instant) -> Result<(), u64> {
        self.resets.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    fn receive_uni_at(
        &self,
        ready: &mut bool,
        parser: &mut (),
        bytes: &[u8],
        fin: bool,
        now: Instant,
    ) -> Result<(), u64> {
        *self.uni_time.lock().unwrap() = Some(now);
        Self::receive_uni(ready, parser, bytes, fin)
    }

    fn receive_uni(ready: &mut bool, _: &mut (), bytes: &[u8], _: bool) -> Result<(), u64> {
        assert_eq!(bytes, b"echo");
        assert!(!*ready);
        *ready = true;
        Ok(())
    }

    fn open(&self, _: &TestBudget, id: u64, _: Instant) -> Option<Self::Bidi> {
        Some((id, false))
    }

    fn try_open(&self, budget: &TestBudget, id: u64, now: Instant) -> Poll<Option<Self::Bidi>> {
        if self.defer_open {
            Poll::Pending
        } else {
            Poll::Ready(self.open(budget, id, now))
        }
    }

    fn wants_write((_, pending): &Self::Bidi) -> bool {
        *pending
    }

    fn take_buffered_fin((_, pending): &mut Self::Bidi, limit: usize) -> Option<VecDeque<u8>> {
        if !*pending || limit < SHORT_DATA.len() {
            return None;
        }
        *pending = false;
        Some(SHORT_DATA.to_vec().into())
    }

    fn poll(
        ready: &mut bool,
        (id, pending): &mut Self::Bidi,
        input: &mut Input<'_>,
        output: &mut Output,
        ctx: &mut Context<'_, Self>,
    ) -> Result<Action, u64> {
        if !input.available().is_empty() {
            assert!(*ready, "unidirectional preface must be processed first");
            assert_eq!(ctx.tls.server_name.as_deref(), Some("localhost"));
            assert_eq!(ctx.tls.negotiated_alpn.as_deref(), Some(ALPN));
            assert_eq!(ctx.tls.protocol_version, Some(0x0304));
            if input.available() == SHORT_GET {
                output.data.extend(SHORT_HEADERS);
                *pending = true;
            } else {
                output.data.extend(input.available());
                output.finish = true;
            }
            input.consume(input.available().len());
            assert!(input.finished());
            ctx.events.push(*id);
        } else if *pending && ctx.allowance >= SHORT_DATA.len() {
            output.data.extend(SHORT_DATA);
            output.finish = true;
            *pending = false;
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

fn test_config() -> Config {
    Config {
        max_connections: 1,
        handshake_timeout_ms: 20,
        idle_timeout_ms: 1000,
        keep_alive_timeout_ms: 1000,
        drain_timeout_ms: 1000,
        max_bidi_total: 0,
    }
}

// Prepare a valid coalesced Finished and 1-RTT stream data at a known time.
fn flight() -> Flight {
    flight_on(Vec::new(), flows::WINDOW)
}

#[cfg(any(target_os = "linux", windows))]
pub(super) fn assert_listener_window(socket: DatagramSocket, expected: u64) {
    flight_on(vec![socket], expected);
}

fn flight_on(sockets: Vec<DatagramSocket>, expected_bidi_window: u64) -> Flight {
    let (tls, mut client) = endpoints(ALPN, PARAMS);
    client_flight(sockets, expected_bidi_window, tls, &mut client, &[])
}

fn client_flight(
    sockets: Vec<DatagramSocket>,
    expected_bidi_window: u64,
    tls: Arc<rustls::ServerConfig>,
    client: &mut quic::ClientConnection,
    early: &[u8],
) -> Flight {
    let now = Instant::now();
    let mut server = Server::new(
        test_config(),
        tls,
        Echo::default(),
        sockets,
        TimerService::new(),
    );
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
    let validations = server.service.app.validations.clone();
    let busy = server.service.app.busy.clone();
    let mut admissions = 0;
    let mut admit = |peer| {
        assert_eq!(peer, route.peer);
        admissions += 1;
        Some(TestBudget {
            validations: validations.clone(),
            busy: busy.clone(),
        })
    };
    server.receive(&mut admit, route, &wire[..1199], now);
    wire[100] ^= 1;
    server.receive(&mut admit, route, &wire, now);
    assert_eq!(server.connection_count(), 0);
    wire[100] ^= 1;
    wire.extend_from_slice(early);
    server.receive(&mut admit, route, &wire, now);
    assert_eq!(server.connection_count(), 1);
    assert_eq!(admissions, 1);
    let flight = drive(&mut server, &mut events, now);
    assert!(events.is_empty());
    assert_eq!(server.service.app.streams.load(Ordering::Relaxed), 0);
    assert_eq!(server.service.app.resets.load(Ordering::Relaxed), 0);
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
    assert_eq!(
        client.quic_transport_parameters().unwrap(),
        params::server(
            ORIGINAL,
            id,
            test_config().idle_timeout_ms,
            128,
            expected_bidi_window
        )
    );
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
fn capacity_rejections_count_local_and_shared_drops_once_per_batch() {
    let Flight {
        mut server,
        route,
        now,
        ..
    } = flight();
    let other = b"other-cid";
    let initial = packet::initial(other);
    let data = packet::seal(Level::Initial, other, CLIENT, 0, &[1], &initial.remote).unwrap();
    server.receive(
        &mut |_| panic!("full server consulted admission"),
        route,
        &data,
        now,
    );
    server.service.config.max_connections = 2;
    server.receive(&mut |_| None, route, &data, now);
    server.receive(&mut |_| None, route, &data[..1199], now);
    server.draining = true;
    server.receive(&mut |_| None, route, &data, now);
    assert_eq!(server.take_capacity_rejections(), 2);
    assert_eq!(server.take_capacity_rejections(), 0);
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

fn start_drain(server: &mut Server<Echo>, now: Instant, handoff: bool) {
    server.draining = true;
    for entry in server.connections.values_mut() {
        entry.conn.drain(now, &server.service.config, handoff);
    }
}

#[test]
fn binary_handoff_completes_only_stream_zero_on_an_existing_connection() {
    for pending in [false, true] {
        let Flight {
            mut server,
            route,
            datagram,
            app,
            now,
        } = flight();
        let split = packet::parse(&datagram, size_of::<Cid>()).unwrap().len;
        if !pending {
            server.receive(&mut |_| None, route, &datagram[..split], now);
        }
        start_drain(&mut server, now, true);
        let mut events = Vec::new();
        drive(&mut server, &mut events, now);

        // Even a correctly formed Initial cannot allocate a second connection.
        server.service.config.max_connections = 2;
        let other = [9; 16];
        let initial = packet::initial(&other);
        let attempt =
            packet::seal(Level::Initial, &other, CLIENT, 0, &[1], &initial.remote).unwrap();
        server.receive(
            &mut |_| panic!("admission during drain"),
            route,
            &attempt,
            now,
        );
        assert_eq!(server.connection_count(), 1);

        // Higher IDs arrive both before and after stream 0, in one packet.
        // In the pending case this also carries the client's TLS Finished.
        let id = *server.connections.keys().next().unwrap();
        let mut wire = if pending {
            datagram[..split].to_vec()
        } else {
            vec![]
        };
        let payload = b"\x0a\x02\x04echo\x0b\x04\x01b\x0b\x00\x01a\x0b\x08\x01c";
        wire.extend(packet::seal(Level::Application, &id, CLIENT, 0, payload, &app.local).unwrap());
        let arrived = now + Duration::from_millis(5);
        server.receive(&mut |_| None, route, &wire, arrived);
        drive(&mut server, &mut events, arrived);
        assert_eq!(events, [0]);
    }
}

#[test]
fn binary_handoff_preserves_only_a_lone_deferred_stream_zero_before_expiry() {
    for (handoff, second_before_drain, retry_ms, expected) in [
        (true, false, 199, &[0_u64][..]),
        (true, false, 200, &[]),
        (true, true, 1, &[]),
        (false, false, 1, &[]),
    ] {
        let Flight {
            mut server,
            route,
            datagram,
            app,
            now,
        } = flight();
        server.service.app.defer_open = true;
        server.receive(&mut |_| None, route, &datagram, now);
        let id = server.connections.keys().next().unwrap();
        let frame = b"\x0b\x04\x01b";
        let second = packet::seal(Level::Application, id, CLIENT, 1, frame, &app.local).unwrap();
        if second_before_drain {
            server.receive(&mut |_| None, route, &second, now);
        }
        let mut events = Vec::new();
        drive(&mut server, &mut events, now);
        assert!(events.is_empty());

        // The first STREAM and its FIN are already buffered. No retransmit
        // should be needed when the admission lock becomes available.
        start_drain(&mut server, now, handoff);
        server.service.app.defer_open = false;
        if !second_before_drain {
            server.receive(&mut |_| None, route, &second, now);
        }
        let retry = now + Duration::from_millis(retry_ms);
        drive(&mut server, &mut events, retry);
        assert_eq!(events, expected);
    }
}

#[test]
fn binary_handoff_never_renews_first_stream_grace_or_extends_handshake_timeout() {
    for (handoff, timeout_ms) in [(false, 1000), (true, 20), (true, 1000)] {
        let Flight {
            mut server,
            route,
            datagram,
            now,
            ..
        } = flight();
        server.service.config.handshake_timeout_ms = timeout_ms;
        start_drain(&mut server, now, handoff);
        let deadline = now + Duration::from_millis(if handoff { timeout_ms.min(200) } else { 0 });
        server.receive(&mut |_| None, route, &datagram, deadline);
        assert_expired(&mut server, deadline);
    }

    // Confirm the handshake first. Even fresh activity and a second drain
    // notification cannot admit a late stream before the timer is dispatched.
    let Flight {
        mut server,
        route,
        datagram,
        app,
        now,
    } = flight();
    let split = packet::parse(&datagram, size_of::<Cid>()).unwrap().len;
    server.receive(&mut |_| None, route, &datagram[..split], now);
    start_drain(&mut server, now, true);
    let id = server.connections.keys().next().unwrap();
    let ping = packet::seal(Level::Application, id, CLIENT, 1, &[1], &app.local).unwrap();
    let active = now + Duration::from_millis(190);
    server.receive(&mut |_| None, route, &ping, active);
    start_drain(&mut server, active, true);
    let deadline = now + Duration::from_millis(200);
    server.receive(&mut |_| None, route, &datagram[split..], deadline);
    let mut events = Vec::new();
    drive(&mut server, &mut events, deadline);
    assert!(events.is_empty());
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
    let late = now + Duration::from_secs(4);
    server.receive(&mut |_| None, route, &ping, late);
    assert_expired(&mut server, late);
}

#[test]
fn budget_failure_does_not_replace_a_transport_close() {
    // A PING needs normal accounting. A server-only HANDSHAKE_DONE from
    // the client already closed the connection with PROTOCOL_VIOLATION.
    for (frame, expected) in [(1, 1), (0x1e, 10)] {
        let Flight {
            mut server,
            route,
            datagram,
            app,
            now,
        } = flight();
        server.receive(&mut |_| None, route, &datagram, now);
        server.service.app.busy.store(true, Ordering::Relaxed);
        let id = server.connections.keys().next().unwrap();
        let packet = packet::seal(Level::Application, id, CLIENT, 1, &[frame], &app.local).unwrap();
        server.receive(&mut |_| None, route, &packet, now);
        let conn = &mut server.connections.values_mut().next().unwrap().conn;
        let mut reply = Vec::new();
        let next = conn.drive(
            &server.service,
            |data| {
                reply.extend_from_slice(data);
                Ok(data.len())
            },
            now,
            Waker::noop(),
            &mut Vec::new(),
        );
        assert!(next.is_none());
        let header = packet::parse(&reply, CLIENT.len()).unwrap();
        let (_, bytes) = packet::open(&header, &app.remote, 0).unwrap();
        assert_eq!(&bytes[..2], &[0x1c, expected]);
    }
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

#[cfg(any(target_os = "linux", windows))]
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
    let config = test_config();
    for (module, names) in [
        ("alpha", vec!["udp-0", "udp-2"]),
        ("beta", vec!["udp-1"]),
        ("idle", vec![]),
    ] {
        let mut server = connector.quic_server(
            module,
            config,
            tls.clone(),
            Echo::default(),
            TimerService::new(),
        );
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

#[cfg(target_os = "linux")]
#[test]
fn only_owned_quic_listeners_grow_their_receive_queue_within_kernel_limits() {
    use crate::net::ListenerBinding;
    use crate::platform::Poller;
    use socket2::SockRef;
    use std::net::UdpSocket;

    let mut handles = Vec::new();
    let listeners = ["quic", "other", "quic"]
        .into_iter()
        .map(|module| {
            let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
            socket.set_nonblocking(true).unwrap();
            SockRef::from(&socket).set_recv_buffer_size(8192).unwrap();
            handles.push(socket.try_clone().unwrap());
            let binding = ListenerBinding {
                address: socket.local_addr().unwrap(),
                module: module.to_owned(),
                name: "udp".into(),
            };
            (binding, socket)
        })
        .collect();
    let size = |index: usize| SockRef::from(&handles[index]).recv_buffer_size().unwrap();
    let initial = size(0);
    let sample = UdpSocket::bind("127.0.0.1:0").unwrap();
    let sample = SockRef::from(&sample);
    sample.set_recv_buffer_size(RECEIVE_BUFFER).unwrap();
    let expected = sample.recv_buffer_size().unwrap().max(initial);
    let connector = Connector::new().with_udp_listeners(listeners);
    let poller = Poller::new().unwrap();
    connector.register_udp(&poller, 11).unwrap();
    let (tls, _) = endpoints(ALPN, PARAMS);
    let mut server = connector.quic_server(
        "quic",
        test_config(),
        tls,
        Echo::default(),
        TimerService::new(),
    );
    server.tick(|_| None).unwrap();
    assert_eq!(size(0), initial, "not yet the receiving generation");
    assert_eq!(connector.udp_listeners("quic", "udp").count(), 2);
    assert!(
        connector
            .grant_udp(Some(&[0, 3]), false, &poller, 11)
            .is_err()
    );
    assert!(!server.sockets[0].is_receiving());
    connector.grant_udp(Some(&[0]), false, &poller, 11).unwrap();
    server.tick(|_| None).unwrap();
    assert_eq!(size(0), expected);
    assert_eq!(size(2), initial);
    assert_eq!(server.pending_queues, [1]);
    connector.set_udp_ownership(true, &poller, 11).unwrap();
    server.tick(|_| None).unwrap();
    assert_eq!(size(0), expected);
    assert_eq!(size(1), initial);
    assert_eq!(size(2), expected);
    assert!(server.pending_queues.is_empty());
}

#[cfg(target_os = "linux")]
fn linux_receivers() -> (Connector, crate::platform::Poller, Server<Echo>) {
    linux_receivers_with(2)
}

#[cfg(target_os = "linux")]
fn linux_receivers_with(count: usize) -> (Connector, crate::platform::Poller, Server<Echo>) {
    use crate::net::{ListenerBinding, bind_udp_listener};
    let listeners = ["127.0.0.1:0", "0.0.0.0:0"]
        .into_iter()
        .take(count)
        .map(|address| {
            let socket = bind_udp_listener(address.parse().unwrap()).unwrap();
            let binding = ListenerBinding {
                address: socket.local_addr().unwrap(),
                module: "quic".into(),
                name: address.into(),
            };
            (binding, socket)
        })
        .collect();
    let connector = Connector::new().with_udp_listeners(listeners);
    let poller = crate::platform::Poller::new().unwrap();
    connector.register_udp(&poller, 11).unwrap();
    let (tls, _) = endpoints(ALPN, PARAMS);
    let server = connector.quic_server(
        "quic",
        test_config(),
        tls,
        Echo::default(),
        TimerService::new(),
    );
    (connector, poller, server)
}

#[cfg(target_os = "linux")]
#[test]
fn worker_batch_reuses_storage_across_endpoints_without_sharing_routes() {
    let mut batch = ReceiveBatch::default();
    let mut first = None;
    let client = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    client
        .set_read_timeout(Some(Duration::from_secs(1)))
        .unwrap();
    let mut probe = b"\xd0\x6b\x33\x43\xcf\x08original\x06client".to_vec();
    probe.resize(1200, 0);
    let mut endpoints = [linux_receivers(), linux_receivers()];
    let at = Instant::now();
    let pacing = &mut endpoints[0].2.send_scratch.upload_pacing;
    assert!(!pacing.on_turn(at));
    assert!(pacing.on_turn(at + Duration::from_millis(2)));
    for index in [0, 1, 0] {
        let (connector, poller, server) = &mut endpoints[index];
        connector.set_udp_ownership(true, poller, 11).unwrap();
        server.tick_with_batch(&mut batch, |_| None).unwrap();
        if first.is_none() {
            assert!(batch.slots.is_empty());
        }
        let address = SocketAddr::from((
            [127, 0, 0, 1 + index as u8],
            server.sockets[index].local_addr().unwrap().port(),
        ));
        client.send_to(&probe, address).unwrap();
        connector.udp_readiness(11, &poller.wait(1000).unwrap());
        server.tick_with_batch(&mut batch, |_| None).unwrap();
        assert_eq!(client.recv_from(&mut [0; 128]).unwrap().1, address);
        // Only the packet storage follows the caller between endpoints.
        assert_eq!(
            server
                .send_scratch
                .upload_pacing
                .on_turn(at + Duration::from_millis(3)),
            index == 0
        );
        assert!(server.datagrams.is_empty());
        assert_eq!(batch.slots.len(), RECEIVE_BATCH);
        assert_eq!(
            *first.get_or_insert(batch.slots.as_ptr()),
            batch.slots.as_ptr()
        );
    }
}

#[cfg(target_os = "linux")]
#[test]
fn batched_receive_preserves_packet_boundaries_addresses_and_handoff() {
    use std::net::UdpSocket;
    let (connector, poller, server) = linux_receivers();
    let a = UdpSocket::bind("127.0.0.1:0").unwrap();
    let b = UdpSocket::bind("127.0.0.1:0").unwrap();
    let mut slots: [Datagram; 4] = std::array::from_fn(|_| Datagram::default());
    for socket in &server.sockets {
        let bound = socket.local_addr().unwrap();
        let first = SocketAddr::from(([127, 0, 0, 1], bound.port()));
        let second = if bound.ip().is_unspecified() {
            SocketAddr::from(([127, 0, 0, 2], bound.port()))
        } else {
            first
        };
        a.send_to(&[0xaa; 2048], first).unwrap();
        b.send_to(b"two", second).unwrap();
        a.send_to(&[], first).unwrap();
        b.send_to(b"last", second).unwrap();
        assert_eq!(
            socket.recv_batch(&mut slots).unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        connector.set_udp_ownership(true, &poller, 11).unwrap();
        // The budget can end partway through an otherwise full batch.
        let count = socket.recv_batch(&mut slots[..3]).unwrap();
        if socket.can_batch() {
            assert_eq!(count, 3);
        } else {
            assert_eq!(count, 1);
            assert_eq!(socket.recv_batch(&mut slots[1..3]).unwrap(), 1);
            assert_eq!(socket.recv_batch(&mut slots[2..3]).unwrap(), 1);
        }
        assert_eq!(slots[0].len, 1473);
        assert_eq!(slots[0].local, Some(first.ip()));
        assert_eq!(slots[0].peer, a.local_addr().unwrap());
        assert_eq!(&slots[1].bytes[..slots[1].len], b"two");
        assert_eq!(slots[1].local, Some(second.ip()));
        assert_eq!(slots[1].peer, b.local_addr().unwrap());
        assert_eq!(slots[2].len, 0);
        connector.set_udp_ownership(false, &poller, 11).unwrap();
        assert_eq!(
            socket.recv_batch(&mut slots).unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        connector.set_udp_ownership(true, &poller, 11).unwrap();
        assert_eq!(socket.recv_batch(&mut slots).unwrap(), 1);
        assert_eq!(&slots[0].bytes[..slots[0].len], b"last");
        assert_eq!(slots[0].local, Some(second.ip()));
        connector.set_udp_ownership(false, &poller, 11).unwrap();
    }
}

#[cfg(target_os = "linux")]
#[test]
fn private_receive_starts_independent_replies_without_skipping_other_sockets() {
    use std::net::UdpSocket;
    for sockets in 1..=2 {
        for queued in (0..=FEEDBACK_BATCH + 1).chain([BATCH]) {
            let (connector, poller, mut server) = linux_receivers_with(sockets);
            connector.set_udp_ownership(true, &poller, 11).unwrap();
            let client = UdpSocket::bind("127.0.0.1:0").unwrap();
            let address = server.sockets[0].local_addr().unwrap();
            // Synthetic readiness isolates scheduling from the packet parser.
            for id in 0..queued {
                server
                    .ready
                    .lock()
                    .unwrap()
                    .push_back([id as u8; size_of::<Cid>()]);
            }
            for _ in 0..=FEEDBACK_BATCH {
                client.send_to(&[0], address).unwrap();
            }
            connector.udp_readiness(11, &[11]);
            server.tick(|_| panic!("unexpected admission")).unwrap();
            let yielded = queued == 1
                || (sockets == 1 && (FEEDBACK_BATCH / 2..=FEEDBACK_BATCH).contains(&queued));
            assert_eq!(server.has_pending_work(), yielded, "ready={queued}");
            if yielded {
                assert_eq!(server.cursor, 1 % sockets);
            }
            connector.udp_readiness(11, &[11]);
            server.tick(|_| panic!("unexpected admission")).unwrap();
            assert!(!server.has_pending_work());
        }
    }
}

#[cfg(target_os = "linux")]
#[test]
fn full_private_sweeps_alternate_the_first_reply_across_active_queues() {
    use std::net::UdpSocket;
    let (connector, poller, mut server) = linux_receivers();
    connector.set_udp_ownership(true, &poller, 11).unwrap();
    let client = UdpSocket::bind("127.0.0.1:0").unwrap();
    client
        .set_read_timeout(Some(Duration::from_secs(1)))
        .unwrap();
    let first = server.sockets[0].local_addr().unwrap();
    let second = SocketAddr::from((
        [127, 0, 0, 2],
        server.sockets[1].local_addr().unwrap().port(),
    ));
    let mut probe = b"\xd0\x6b\x33\x43\xcf\x08original\x06client".to_vec();
    probe.resize(1200, 0);
    for expected in [[first, second], [second, first], [first, second]] {
        // Empty timer turns must not change the next first responder.
        server.tick(|_| panic!("unexpected admission")).unwrap();
        for peer in [first, second] {
            client.send_to(&probe, peer).unwrap();
        }
        connector.udp_readiness(11, &[11, 12]);
        server.tick(|_| panic!("unexpected admission")).unwrap();
        for peer in expected {
            assert_eq!(client.recv_from(&mut [0; 128]).unwrap().1, peer);
        }
        assert!(!server.has_pending_work());
    }
}

#[cfg(target_os = "linux")]
#[test]
fn readable_queues_share_the_turn_and_keep_level_triggered_backlog() {
    use std::net::UdpSocket;
    let (connector, mut poller, mut server) = linux_receivers();
    connector
        .grant_udp(Some(&[0, 1]), false, &poller, 11)
        .unwrap();
    let client = UdpSocket::bind("127.0.0.1:0").unwrap();
    let first = server.sockets[0].local_addr().unwrap();
    let second = SocketAddr::from((
        [127, 0, 0, 2],
        server.sockets[1].local_addr().unwrap().port(),
    ));
    for _ in 0..BATCH / 2 {
        client.send_to(&[0], first).unwrap();
    }
    let mut probe = b"\xd0\x6b\x33\x43\xcf\x08original\x06client".to_vec();
    probe.resize(1200, 0);
    client.send_to(&probe, first).unwrap();
    client.send_to(&probe, second).unwrap();

    // Simulate a timer-only turn before epoll publishes the UDP events.
    connector.udp_readiness(11, &[0, 10, u64::MAX]);
    server.tick(|_| panic!("unexpected admission")).unwrap();
    assert!(!server.has_pending_work());
    let mut tokens = poller.wait(1000).unwrap();
    tokens.sort_unstable();
    assert_eq!(tokens, [11, 12]);
    connector.udp_readiness(11, &tokens);
    server.tick(|_| panic!("unexpected admission")).unwrap();
    assert!(server.has_pending_work());
    let mut buf = [0; 128];
    client.set_nonblocking(true).unwrap();
    assert_eq!(client.recv_from(&mut buf).unwrap().1, second);
    assert_eq!(
        client.recv_from(&mut buf).unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );

    let tokens = poller.wait(1000).unwrap();
    assert_eq!(tokens, [11]);
    connector.udp_readiness(11, &tokens);
    server.tick(|_| panic!("unexpected admission")).unwrap();
    assert_eq!(client.recv_from(&mut buf).unwrap().1, first);
    assert!(!server.has_pending_work());
    assert!(poller.wait(0).unwrap().is_empty());
}

#[cfg(target_os = "linux")]
#[test]
fn busy_private_queues_expand_only_after_saturation_with_spare_drive_capacity() {
    use std::net::UdpSocket;
    let normal = BATCH / 2;
    // One saturated slice suffices, even if the other queue was almost idle.
    // A single ready connection takes the early feedback path instead.
    for (previous, first_slice, forwarding, draining, expected) in [
        (0, normal, false, false, normal),
        (1, FEEDBACK_BATCH, false, false, normal),
        (2, normal - 1, false, false, normal),
        (2, normal, false, false, BATCH),
        (BATCH, normal, false, false, normal),
        (2, normal, true, false, normal),
        (2, normal, false, true, normal),
    ] {
        let (connector, poller, mut server) = linux_receivers();
        connector.set_udp_ownership(true, &poller, 11).unwrap();
        let client = UdpSocket::bind("127.0.0.1:0").unwrap();
        let first = server.sockets[0].local_addr().unwrap();
        let second = SocketAddr::from((
            [127, 0, 0, 2],
            server.sockets[1].local_addr().unwrap().port(),
        ));
        for _ in 0..first_slice {
            client.send_to(&[0], first).unwrap();
        }
        if previous != 1 {
            client.send_to(&[0], second).unwrap();
        }
        for id in 0..previous {
            server
                .ready
                .lock()
                .unwrap()
                .push_back([id as u8; size_of::<Cid>()]);
        }
        connector.udp_readiness(11, &[11, 12]);
        server.tick(|_| panic!("unexpected admission")).unwrap();

        server.forward_datagrams = forwarding;
        server.draining = draining;
        for address in [first, second] {
            for seq in 0..=BATCH {
                client.send_to(&[0, seq as u8], address).unwrap();
            }
        }
        connector.udp_readiness(11, &[11, 12]);
        server.tick(|_| panic!("unexpected admission")).unwrap();
        assert!(server.has_pending_work());
        for socket in &server.sockets {
            let mut packet = [0; 2];
            assert_eq!(socket.recv_from(&mut packet).unwrap().0, packet.len());
            assert_eq!(
                packet[1] as usize, expected,
                "previous={previous}, first_slice={first_slice}"
            );
        }
    }
}

#[cfg(target_os = "linux")]
#[test]
fn partial_epoll_batch_does_not_forget_a_queue_after_early_feedback() {
    use std::net::UdpSocket;
    let (connector, poller, mut server) = linux_receivers();
    connector.set_udp_ownership(true, &poller, 11).unwrap();
    let client = UdpSocket::bind("127.0.0.1:0").unwrap();
    client.set_nonblocking(true).unwrap();
    let first = server.sockets[0].local_addr().unwrap();
    let second = SocketAddr::from((
        [127, 0, 0, 2],
        server.sockets[1].local_addr().unwrap().port(),
    ));
    for _ in 0..=FEEDBACK_BATCH {
        client.send_to(&[0], first).unwrap();
    }
    let mut probe = b"\xd0\x6b\x33\x43\xcf\x08original\x06client".to_vec();
    probe.resize(1200, 0);
    client.send_to(&probe, second).unwrap();

    server.ready.lock().unwrap().push_back(Cid::default());
    connector.udp_readiness(11, &[11, 12]);
    server.tick(|_| panic!("unexpected admission")).unwrap();
    assert_eq!(server.cursor, 1);
    assert!(server.has_pending_work());
    // A partial epoll result omits queue 1, which has yet to be serviced.
    connector.udp_readiness(11, &[11]);
    server.tick(|_| panic!("unexpected admission")).unwrap();
    assert_eq!(client.recv_from(&mut [0; 128]).unwrap().1, second);
    assert!(!server.has_pending_work());
}

#[cfg(target_os = "linux")]
#[test]
fn batched_quic_limits_floods_and_rotates_before_reading_more() {
    use std::net::UdpSocket;
    let (connector, poller, mut server) = linux_receivers();
    connector.set_udp_ownership(true, &poller, 11).unwrap();
    server.tick(|_| panic!("unexpected admission")).unwrap();
    let client = UdpSocket::bind("127.0.0.1:0").unwrap();
    client.set_nonblocking(true).unwrap();
    let first = server.sockets[0].local_addr().unwrap();
    let second = SocketAddr::from((
        [127, 0, 0, 2],
        server.sockets[1].local_addr().unwrap().port(),
    ));
    let mut probe = b"\xd0\x6b\x33\x43\xcf\x08original\x06client".to_vec();
    probe.resize(2048, 0);
    for _ in 1..BATCH {
        client.send_to(&[0], first).unwrap();
    }
    // The oversized version probe consumes the last slot but gets no reply.
    client.send_to(&probe, first).unwrap();
    probe.truncate(1200);
    client.send_to(&probe, first).unwrap();
    client.send_to(&probe, second).unwrap();
    // Only one queue was reported before this turn.
    connector.udp_readiness(11, &[11]);
    assert_eq!(server.datagrams.capacity(), 0);
    server.tick(|_| panic!("unexpected admission")).unwrap();
    assert_eq!(server.datagrams.len(), RECEIVE_BATCH);
    let storage = server.datagrams.as_ptr();
    assert!(server.has_pending_work());
    assert_eq!(server.cursor, 1);
    let mut buf = [0; 128];
    assert_eq!(
        client.recv_from(&mut buf).unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    connector.udp_readiness(11, &[11, 12]);
    server.tick(|_| panic!("unexpected admission")).unwrap();
    assert!(!server.has_pending_work());
    assert_eq!(storage, server.datagrams.as_ptr());
    for address in [second, first] {
        let (n, from) = client.recv_from(&mut buf).unwrap();
        assert_eq!(from, address);
        assert_eq!(&buf[..n], packet::negotiate(&probe).unwrap());
    }
}

#[cfg(windows)]
#[test]
fn windows_quic_survives_transient_errors_and_discards_oversize_datagrams() {
    use crate::net::{ListenerBinding, bind_udp_listener};
    use std::net::UdpSocket;
    use windows_sys::Win32::Networking::WinSock::{
        WSAEINTR, WSAENETRESET, WSAENOBUFS, WSAENOTSOCK,
    };

    for error in [WSAEINTR, WSAENETRESET, WSAENOBUFS] {
        assert!(retry_datagram(&io::Error::from_raw_os_error(error)));
    }
    assert!(!retry_datagram(&io::Error::from_raw_os_error(WSAENOTSOCK)));
    let (tls, _) = endpoints(ALPN, PARAMS);
    for bind in ["127.0.0.1:0", "0.0.0.0:0"] {
        let socket = bind_udp_listener(bind.parse().unwrap()).unwrap();
        let binding = ListenerBinding {
            address: socket.local_addr().unwrap(),
            module: "demo".to_owned(),
            name: "h3".to_owned(),
        };
        let destination = std::net::SocketAddr::from(([127, 0, 0, 1], binding.address.port()));
        let connector = Connector::new().with_udp_listeners(vec![(binding, socket)]);
        connector.set_windows_udp_ownership(true).unwrap();
        let mut server = connector.quic_server(
            "demo",
            Config {
                max_connections: 1,
                handshake_timeout_ms: 20,
                idle_timeout_ms: 1000,
                keep_alive_timeout_ms: 1000,
                drain_timeout_ms: 1000,
                max_bidi_total: 0,
            },
            tls.clone(),
            Echo::default(),
            TimerService::new(),
        );
        let client = UdpSocket::bind("127.0.0.1:0").unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        client.send_to(&[0; 2048], destination).unwrap();
        let mut probe = b"\xd0\x6b\x33\x43\xcf\x08original\x06client".to_vec();
        probe.resize(1200, 0);
        client.send_to(&probe, destination).unwrap();
        connector.wait_windows(&[], 1000).unwrap();
        server.tick(|_| panic!("unexpected admission")).unwrap();
        let mut buf = [0; 128];
        let (n, peer) = client.recv_from(&mut buf).unwrap();
        assert_eq!(peer, destination);
        assert_eq!(&buf[..n], packet::negotiate(&probe).unwrap());
    }
}

#[test]
fn first_ack_eliciting_send_restarts_idle_but_probes_do_not() {
    let Flight {
        mut server,
        route,
        datagram,
        now,
        ..
    } = flight();
    server.service.config.idle_timeout_ms = 15000;
    server.service.config.keep_alive_timeout_ms = 15000;
    let mut events = Vec::new();
    server.receive(&mut |_| None, route, &datagram, now);
    let sent_at = now + Duration::from_millis(14900);
    let replies = drive(&mut server, &mut events, sent_at);
    assert_eq!(events, [0]);
    assert!(!replies.is_empty());
    let conn = &server.connections.values().next().unwrap().conn;
    let end = conn.deadline(&server.service.config);
    assert!(
        end >= sent_at + Duration::from_secs(15),
        "only {:?} left after first send",
        end - sent_at
    );
    let probe_at = sent_at + Duration::from_secs(2);
    assert!(!drive(&mut server, &mut events, probe_at).is_empty());
    let conn = &server.connections.values().next().unwrap().conn;
    assert_eq!(conn.deadline(&server.service.config), end);
}

#[test]
fn transport_idle_allows_three_probes_without_extending_handshake_timeout() {
    let Flight {
        mut server,
        route,
        datagram,
        now,
        ..
    } = flight();
    let config = &server.service.config;
    assert_eq!(
        server
            .connections
            .values()
            .next()
            .unwrap()
            .conn
            .deadline(config),
        now + Duration::from_millis(config.handshake_timeout_ms)
    );
    server.receive(&mut |_| None, route, &datagram, now);
    let conn = &server.connections.values().next().unwrap().conn;
    // Initial smoothed RTT 333ms + four times 166.5ms + 25ms ACK delay.
    assert_eq!(
        conn.deadline(&server.service.config),
        now + Duration::from_millis(3072)
    );
}

#[test]
fn address_validation_refunds_once_and_stream_events_preserve_transport_time() {
    let Flight {
        mut server,
        route,
        datagram,
        now,
        app,
    } = flight();
    assert_eq!(server.service.app.validations.load(Ordering::Relaxed), 0);
    server.receive(&mut |_| None, route, &datagram, now);
    server.receive(&mut |_| None, route, &datagram, now);
    assert_eq!(server.service.app.validations.load(Ordering::Relaxed), 1);
    drive(&mut server, &mut Vec::new(), now);
    assert_eq!(server.service.app.streams.load(Ordering::Relaxed), 2);
    assert_eq!(*server.service.app.uni_time.lock().unwrap(), Some(now));
    let id = server.connections.keys().next().unwrap();
    // Stream 4 was first seen in RESET_STREAM. STOP_SENDING still
    // counts toward the reset budget but does not open another stream.
    let reset = packet::seal(
        Level::Application,
        id,
        CLIENT,
        1,
        &[4, 4, 0, 0, 5, 4, 0],
        &app.local,
    )
    .unwrap();
    server.receive(&mut |_| None, route, &reset, now);
    assert_eq!(server.service.app.streams.load(Ordering::Relaxed), 3);
    assert_eq!(server.service.app.resets.load(Ordering::Relaxed), 2);
    assert_eq!(server.service.app.validations.load(Ordering::Relaxed), 1);
}

#[test]
fn rearming_reuses_pending_timer_and_replaces_expired_registration() {
    let Flight {
        mut server, now, ..
    } = flight();
    let entry = server.connections.values_mut().next().unwrap();
    let timers = &server.timers;
    entry.arm(timers, now + Duration::from_secs(3)).unwrap();
    let first = entry.timer.unwrap();
    entry.arm(timers, now + Duration::from_secs(5)).unwrap();
    assert_eq!(entry.timer, Some(first));
    assert!(timers.cancel(first));
    entry.arm(timers, now + Duration::from_secs(6)).unwrap();
    assert_ne!(entry.timer, Some(first));
    assert_eq!(timers.len(), 1);
}

#[test]
fn encrypted_short_replies_finish_in_two_packets() {
    short_reply_flight(&[4, 8, 12], None);
}

#[test]
fn two_short_replies_keep_independent_packet_numbers() {
    short_reply_flight(&[4, 8], None);
    short_reply_flight(&[4, 8], Some(1));
}

#[test]
fn four_short_replies_finish_in_two_packets_even_across_a_blocked_send() {
    for blocked in [None, Some(0), Some(1)] {
        short_reply_flight(&[4, 8, 12, 16], blocked);
        short_reply_flight_on(&[4, 8, 12, 16], blocked, true);
    }
}

#[test]
fn busy_short_reply_runs_finish_in_two_packets_even_across_a_blocked_send() {
    for n in 5..=8 {
        for blocked in [None, Some(0), Some(1)] {
            short_reply_flight(&[4, 8, 12, 16, 20, 24, 28, 32][..n], blocked);
        }
    }
}

#[test]
fn blocked_packed_reply_retries_without_reordering_or_replaying_streams() {
    short_reply_flight(&[4, 8, 12], Some(0)); // Both complete replies and the ACK.
    short_reply_flight(&[4, 8, 12], Some(1)); // The entire final reply.
}

fn short_reply_flight(streams: &[u64], block: Option<usize>) {
    short_reply_flight_on(streams, block, false);
}

#[cfg(target_os = "linux")]
#[test]
fn fresh_stream_credit_can_supply_the_feedback_packet_for_short_replies() {
    for n in 2..=4 {
        for block in [None, Some(0), Some(1)] {
            short_replies_after_credit(&[4, 8, 12, 16][..n], block);
        }
    }
    short_replies_after_credit(&[4, 12], None);
}

#[cfg(target_os = "linux")]
fn short_replies_after_credit(streams: &[u64], block: Option<usize>) {
    let Flight {
        mut server,
        route,
        datagram,
        now,
        app,
    } = flight();
    let open = |packet: &[u8]| {
        let header = packet::parse(packet, CLIENT.len()).unwrap();
        assert_eq!(header.level, Level::Application);
        packet::open(&header, &app.remote, 0).unwrap()
    };
    let mut events = Vec::new();
    server.receive(&mut |_| None, route, &datagram, now);
    let initial = drive(&mut server, &mut events, now);
    assert_eq!(events, [0]);
    events.clear();
    let id = *server.connections.keys().next().unwrap();
    // Retiring stream 0 earns a real MAX_STREAMS_BIDI update. The next
    // requests arrive just as the one-millisecond credit timer expires.
    let last = open(initial.last().unwrap()).0;
    let ack = [2, last as u8, 0, 0, last as u8];
    let packet = packet::seal(Level::Application, &id, CLIENT, 1, &ack, &app.local).unwrap();
    server.receive(&mut |_| None, route, &packet, now);
    assert!(drive(&mut server, &mut events, now).is_empty());
    let now = now + Duration::from_millis(1);
    let mut payload = Vec::new();
    for &stream in streams {
        payload.push(0x0b);
        put(stream, &mut payload);
        put(SHORT_GET.len() as u64, &mut payload);
        payload.extend_from_slice(SHORT_GET);
    }
    let request = packet::seal(Level::Application, &id, CLIENT, 2, &payload, &app.local).unwrap();
    server.receive(&mut |_| None, route, &request, now);
    let mut packets = Vec::new();
    let mut blocked = None;
    let retry = server.connections.get_mut(&id).unwrap().conn.drive(
        &server.service,
        |data| {
            if block == Some(packets.len()) {
                blocked = Some(open(data));
                return Err(io::ErrorKind::WouldBlock.into());
            }
            packets.push(open(data));
            Ok(data.len())
        },
        now,
        Waker::noop(),
        &mut events,
    );
    if let Some(index) = block {
        assert_eq!(packets.len(), index);
        let (skipped, original) = blocked.unwrap();
        let retried = drive(&mut server, &mut events, retry.unwrap());
        packets.extend(retried.iter().map(|p| open(p)));
        assert_eq!(packets[index], (skipped + 1, original));
    }
    assert_eq!(events, streams);
    // A credit carried over from a blocked turn does not qualify. A
    // blocked, already packed STREAM packet retains all of its bytes.
    let combined = block != Some(0) && streams != [4, 12];
    assert_eq!(packets.len(), if combined { 2 } else { 3 });
    let mut credit = packets[0]
        .1
        .strip_prefix(&[2, 2, 0, 0, 2])
        .expect("request ACK");
    assert_eq!(varint(&mut credit), Some(0x12));
    assert_eq!(varint(&mut credit), Some(129));
    assert!(credit.is_empty());
    let mut ids = Vec::new();
    for (_, bytes) in &packets[1..] {
        let mut input = bytes.as_slice();
        while !input.is_empty() {
            assert_eq!(varint(&mut input), Some(0x0f));
            ids.push(varint(&mut input).unwrap());
            assert_eq!(varint(&mut input), Some(0));
            assert_eq!(
                varint(&mut input),
                Some((SHORT_HEADERS.len() + SHORT_DATA.len()) as u64)
            );
            input = input
                .strip_prefix(SHORT_HEADERS)
                .unwrap()
                .strip_prefix(SHORT_DATA)
                .unwrap();
        }
    }
    assert_eq!(ids, streams);
}

fn short_reply_flight_on(streams: &[u64], block: Option<usize>, rotating: bool) {
    let Flight {
        mut server,
        route,
        datagram,
        now,
        app,
    } = flight();
    server.service.rotating_queues = rotating;
    server.receive(&mut |_| None, route, &datagram, now);
    let mut events = Vec::new();
    drive(&mut server, &mut events, now);
    assert_eq!(events, [0]);
    events.clear();

    // All requests arrive in one client packet after the handshake flight.
    let id = *server.connections.keys().next().unwrap();
    let mut payload = Vec::new();
    for &stream in streams {
        payload.push(0x0b); // STREAM with length and FIN
        put(stream, &mut payload);
        put(SHORT_GET.len() as u64, &mut payload);
        payload.extend_from_slice(SHORT_GET);
    }
    let request = packet::seal(Level::Application, &id, CLIENT, 1, &payload, &app.local).unwrap();
    server.receive(&mut |_| None, route, &request, now);
    let open = |packet: &[u8]| {
        let header = packet::parse(packet, CLIENT.len()).unwrap();
        assert_eq!(header.level, Level::Application);
        packet::open(&header, &app.remote, 0).unwrap()
    };
    let mut failed = None;
    let packets = if let Some(index) = block {
        let mut sent = Vec::new();
        let conn = &mut server.connections.get_mut(&id).unwrap().conn;
        let retry = conn.drive(
            &server.service,
            |data| {
                if sent.len() == index {
                    failed = Some(open(data));
                    return Err(io::ErrorKind::WouldBlock.into());
                }
                sent.push(data.to_vec());
                Ok(data.len())
            },
            now,
            Waker::noop(),
            &mut events,
        );
        assert_eq!(sent.len(), index);
        assert_eq!(retry, Some(now + Duration::from_millis(1)));
        sent.extend(drive(&mut server, &mut events, retry.unwrap()));
        sent
    } else {
        drive(&mut server, &mut events, now)
    };
    assert_eq!(events, streams);
    assert_eq!(packets.len(), 2);

    #[cfg(not(target_os = "linux"))]
    let expected = {
        let head = |id| (0x0e, id, 0, SHORT_HEADERS);
        let fin = |id| (0x0f, id, SHORT_HEADERS.len() as u64, SHORT_DATA);
        match streams {
            [4, 8] => [vec![head(4), fin(4)], vec![head(8), fin(8)]],
            [4, 8, 12, 16] => [
                vec![head(4), fin(4), head(8), fin(8)],
                vec![head(12), fin(12), head(16), fin(16)],
            ],
            [4, 8, 12] => [
                vec![head(4), fin(4), head(8), fin(8)],
                vec![head(12), fin(12)],
            ],
            ids if (5..=8).contains(&ids.len()) => {
                let split = (ids.len() - 2).min(4);
                [&ids[..split], &ids[split..]]
                    .map(|ids| ids.iter().flat_map(|&id| [head(id), fin(id)]).collect())
            }
            _ => unreachable!(),
        }
    };
    // Linux joins the two writes of each multiplexed reply. Check the
    // decrypted bytes, packet boundaries and retry numbers in both modes.
    #[cfg(target_os = "linux")]
    let combined = [SHORT_HEADERS, SHORT_DATA].concat();
    #[cfg(target_os = "linux")]
    let expected = {
        let split = match streams.len() {
            4 if !rotating => 1,
            n => (n - 1).min(4),
        };
        [&streams[..split], &streams[split..]].map(|ids| {
            ids.iter()
                .map(|&id| (0x0f, id, 0, combined.as_slice()))
                .collect::<Vec<_>>()
        })
    };
    let mut previous = None;
    for (i, (packet, frames)) in packets.iter().zip(expected).enumerate() {
        let (pn, bytes) = open(packet);
        if block == Some(i) {
            let (skipped, original) = failed.take().expect("blocked packet");
            assert_eq!(pn, skipped + 1);
            assert_eq!(
                bytes, original,
                "retry must preserve ACK and all STREAM frames"
            );
        }
        let mut input = if let Some(last) = previous.replace(pn) {
            // A blocked send consumes its own packet number.
            assert_eq!(pn, last + 1 + u64::from(block == Some(i)));
            bytes.as_slice()
        } else {
            // The first reply acknowledges client application packets 0 and 1.
            bytes
                .strip_prefix(&[2, 1, 0, 0, 1])
                .expect("piggybacked ACK")
        };
        for (kind, stream, offset, data) in frames {
            assert_eq!(varint(&mut input), Some(kind));
            assert_eq!(varint(&mut input), Some(stream));
            assert_eq!(varint(&mut input), Some(offset));
            assert_eq!(varint(&mut input), Some(data.len() as u64));
            input = input.strip_prefix(data).expect("complete HTTP/3 frame");
        }
        assert!(input.is_empty());
    }
}

#[test]
fn send_burst_requeues_without_new_peer_input() {
    let Flight {
        mut server,
        route,
        datagram,
        now,
        app,
    } = flight();
    server.receive(&mut |_| None, route, &datagram, now);
    let mut events = Vec::new();
    drive(&mut server, &mut events, now);
    assert_eq!(events, [0]);
    let id = *server.connections.keys().next().unwrap();
    let mut payload = Vec::new();
    for stream in 1..=20 {
        payload.push(0x0b);
        put(stream * 4, &mut payload);
        payload.extend([1, 42]);
    }
    let packet = packet::seal(Level::Application, &id, CLIENT, 1, &payload, &app.local).unwrap();
    server.receive(&mut |_| None, route, &packet, now);
    let entry = server.connections.get_mut(&id).unwrap();
    server.ready.lock().unwrap().clear();
    entry.signal.queued.store(false, Ordering::Release);
    let mut sent = 0;
    let next = entry.conn.drive(
        &server.service,
        |data| {
            sent += 1;
            Ok(data.len())
        },
        now,
        &Waker::from(entry.signal.clone()),
        &mut events,
    );
    assert!(next.is_some());
    assert_eq!(sent, 16);
    assert_eq!(server.ready.lock().unwrap().pop_front(), Some(id));
    assert_eq!(drive(&mut server, &mut events, now).len(), 4);
    assert_eq!(events.len(), 21);
}

#[test]
fn completed_replies_yield_after_a_quantum_and_requeue_only_with_more_data() {
    for count in [8, 10] {
        let Flight {
            mut server,
            route,
            datagram,
            now,
            app,
        } = flight();
        server.receive(&mut |_| None, route, &datagram, now);
        let mut events = Vec::new();
        drive(&mut server, &mut events, now);
        let id = *server.connections.keys().next().unwrap();
        for stream in 1..=count {
            let mut payload = vec![0x10]; // MAX_DATA for the echoes
            put(65_536, &mut payload);
            payload.push(0x0b);
            put(stream * 4, &mut payload);
            put(1024, &mut payload);
            payload.extend([42; 1024]);
            let packet = packet::seal(
                Level::Application,
                &id,
                CLIENT,
                stream,
                &payload,
                &app.local,
            )
            .unwrap();
            server.receive(&mut |_| None, route, &packet, now);
        }
        let entry = server.connections.get_mut(&id).unwrap();
        server.ready.lock().unwrap().clear();
        entry.signal.queued.store(false, Ordering::Release);
        let mut sent = Vec::new();
        let next = entry.conn.drive(
            &server.service,
            |data| {
                sent.push(data.len());
                Ok(data.len())
            },
            now,
            &Waker::from(entry.signal.clone()),
            &mut events,
        );
        assert!(next.is_some());
        assert_eq!(sent.len(), 8);
        assert!(sent[..7].iter().sum::<usize>() < WRITE_QUANTUM);
        assert!(sent.iter().sum::<usize>() >= WRITE_QUANTUM);
        let queued = server.ready.lock().unwrap().pop_front();
        if count == 8 {
            assert_eq!(queued, None);
        } else {
            assert_eq!(queued, Some(id));
            assert_eq!(drive(&mut server, &mut events, now).len(), 2);
        }
        assert_eq!(events.len(), count as usize + 1);
    }
}

#[test]
fn only_successful_ack_eliciting_sends_refresh_transport_idle() {
    let Flight {
        mut server,
        route,
        datagram,
        now,
        app,
    } = flight();
    server.service.config.idle_timeout_ms = 15000;
    server.service.config.keep_alive_timeout_ms = 15000;
    server.receive(&mut |_| None, route, &datagram, now);
    let mut events = Vec::new();
    let conn = &mut server.connections.values_mut().next().unwrap().conn;
    let attempted = now + Duration::from_millis(100);
    let wake = conn.drive(
        &server.service,
        |_| Err(io::ErrorKind::WouldBlock.into()),
        attempted,
        Waker::noop(),
        &mut events,
    );
    assert_eq!(wake, Some(attempted + Duration::from_millis(1)));
    assert_eq!(
        conn.deadline(&server.service.config),
        now + Duration::from_secs(15)
    );
    let sent = attempted + Duration::from_millis(1);
    let packets = drive(&mut server, &mut events, sent);
    assert_eq!(events, [0]);
    let first = packet::parse(&packets[0], CLIENT.len()).unwrap();
    assert_eq!(
        packet::open(&first, &app.remote, 0).unwrap().0,
        1,
        "blocked send skipped a packet number"
    );
    let (id, entry) = server.connections.iter().next().unwrap();
    assert_eq!(
        entry.conn.deadline(&server.service.config),
        sent + Duration::from_secs(15)
    );

    let ping = packet::seal(Level::Application, id, CLIENT, 1, &[1], &app.local).unwrap();
    let received = sent + Duration::from_millis(20);
    server.receive(&mut |_| None, route, &ping, received);
    let replies = drive(
        &mut server,
        &mut events,
        received + Duration::from_millis(10),
    );
    assert_eq!(replies.len(), 1);
    let ack = packet::parse(&replies[0], CLIENT.len()).unwrap();
    assert_eq!(packet::open(&ack, &app.remote, 0).unwrap().1[0], 2);
    let conn = &server.connections.values().next().unwrap().conn;
    assert_eq!(
        conn.deadline(&server.service.config),
        received + Duration::from_secs(15)
    );
}

#[cfg(feature = "quic-client")]
mod outbound;

#[test]
fn draining_extends_only_for_newly_delivered_response_frames() {
    for acknowledge_response in [false, true] {
        let Flight {
            mut server,
            route,
            datagram,
            app,
            now,
        } = flight();
        let mut events = Vec::new();
        server.service.config.drain_timeout_ms = 100;
        server.receive(&mut |_| None, route, &datagram, now);
        let replies = drive(&mut server, &mut events, now);
        let stream = if acknowledge_response { 0 } else { 3 };
        let number = replies
            .iter()
            .find_map(|data| {
                let h = packet::parse(data, CLIENT.len())?;
                let (pn, bytes) = packet::open(&h, &app.remote, 0)?;
                let frame = bytes.strip_prefix(&[2, 0, 0, 0, 0]).unwrap_or(&bytes);
                (matches!(frame.first(), Some(14 | 15)) && frame[1] == stream).then_some(pn)
            })
            .expect("stream frame");
        let (&id, entry) = server.connections.iter_mut().next().unwrap();
        entry.conn.drain(now, &server.service.config, false);
        let ack = [2, u8::try_from(number).unwrap(), 0, 0, 0, 1]; // ACK followed by PING
        let send = |pn, ms, server: &mut Server<Echo>| {
            let packet =
                packet::seal(Level::Application, &id, CLIENT, pn, &ack, &app.local).unwrap();
            server.receive(
                &mut |_| None,
                route,
                &packet,
                now + Duration::from_millis(ms),
            );
        };
        send(1, 70, &mut server);
        if acknowledge_response {
            // The response made progress but the initial control stream still
            // needs an ACK. Its wait outlives the original 100 ms cap.
            drive(&mut server, &mut events, now + Duration::from_millis(110));
            send(2, 140, &mut server);
            assert_expired(&mut server, now + Duration::from_millis(175));
        } else {
            assert_expired(&mut server, now + Duration::from_millis(105));
        }
    }
}

#[cfg(target_os = "linux")]
#[test]
fn routing_to_previous_workers_depends_on_the_plan_not_current_peer_liveness() {
    use crate::{
        module::{PeerDirectory, PeerInfo},
        peer::PeerTransport,
    };
    struct Offline;
    impl PeerDirectory for Offline {
        fn peers(&self) -> Vec<PeerInfo> {
            Vec::new()
        }
    }
    impl PeerTransport for Offline {
        fn try_send(&self, _: &PeerInfo, _: &str, _: &[u8]) -> io::Result<()> {
            panic!("no peers available")
        }
    }
    for previous in [false, true] {
        let (connector, _poller, _initial) = linux_receivers();
        connector.install_quic_handoff(
            (0..2)
                .map(|i| Handoff {
                    quic: true,
                    #[cfg(target_os = "linux")]
                    group: None,
                    label: 10 + i,
                    external: vec![],
                    shared: vec![],
                    previous: if previous && i == 0 {
                        vec![Target {
                            label: 1,
                            generation: 1,
                            slot: 1,
                            index: 0,
                            inbox: None,
                        }]
                    } else {
                        vec![]
                    },
                })
                .collect(),
            Arc::new(Offline),
            Arc::new(Offline),
        );
        let (tls, _) = endpoints(ALPN, PARAMS);
        let server = connector.quic_server(
            "quic",
            test_config(),
            tls,
            Echo::default(),
            TimerService::new(),
        );
        assert_eq!(server.forward_datagrams, previous);
        assert!(server.sockets.iter().all(|s| s.relay().unwrap().in_use()));
    }
}

#[test]
fn retired_connection_cannot_requeue_a_quiet_listener() {
    let mut server = flight().server;
    let signal = server.connections.values().next().unwrap().signal.clone();
    let late = Waker::from(signal.clone());
    signal.wake_by_ref();
    signal.wake_by_ref();
    assert_eq!(server.ready.lock().unwrap().len(), 1);
    // Older timer notifications can still be queued beyond this drive batch.
    let mut retired = signal.id;
    retired[0] ^= 1;
    server.ready.lock().unwrap().extend([retired; BATCH]);
    server.service.config.handshake_timeout_ms = 0;
    server.tick(|_| None).unwrap();
    assert!(server.connections.is_empty());
    assert!(server.connections.capacity() > 0);
    late.wake();
    assert!(signal.ready.lock().unwrap().is_empty());
    // Model a wake that set its latch before retirement and then took the lock.
    signal.ready.lock().unwrap().push_back(signal.id);
    assert!(server.ready.lock().unwrap().is_empty());
    assert!(!server.has_pending_work());
}

#[test]
fn idle_ticks_reclaim_drained_connection_tables_after_a_grace_period() {
    let (tls, _) = endpoints(ALPN, PARAMS);
    let mut server = Server::new(
        test_config(),
        tls,
        Echo::default(),
        Vec::new(),
        TimerService::new(),
    );
    server.connections.reserve(256);
    server.initial.reserve(256);
    server.ready.lock().unwrap().reserve(256);
    server.tick(|_| None).unwrap();
    assert!(server.connections.capacity() >= 256);
    // Model a full grace period without sleeping on the test thread.
    let mut policy = ConnectionTableReclaim::default();
    assert_eq!(
        policy.target_at(0, server.connections.capacity(), || Instant::now()
            - Duration::from_secs(2)),
        None
    );
    server.reclaim = policy;
    server.tick(|_| None).unwrap();
    assert_eq!(server.connections.capacity(), 0);
    assert_eq!(server.initial.capacity(), 0);
    assert_eq!(server.ready.lock().unwrap().capacity(), 0);
}

pub(super) fn relay_server(connector: &Connector) -> Server<impl Application> {
    let (tls, _) = endpoints(ALPN, PARAMS);
    connector.quic_server(
        "quic",
        test_config(),
        tls,
        Echo::default(),
        TimerService::new(),
    )
}

mod migration;
#[cfg(target_os = "linux")]
#[test]
fn full_burst_can_use_earned_stream_credit_as_trailing_feedback() {
    for blocked_at in [None, Some(0), Some(1)] {
        for streams in [&[20, 24, 28, 32][..], &[20, 24, 28, 36], &[20, 24, 28]] {
            let Flight {
                mut server,
                route,
                datagram,
                now,
                app,
            } = flight();
            let open = |packet: &[u8]| {
                let header = packet::parse(packet, CLIENT.len()).unwrap();
                assert_eq!(header.level, Level::Application);
                packet::open(&header, &app.remote, 0).unwrap()
            };
            let mut events = Vec::new();
            server.receive(&mut |_| None, route, &datagram, now);
            drive(&mut server, &mut events, now);
            assert_eq!(events, [0]);
            let id = *server.connections.keys().next().unwrap();
            let request = |pn, ack: Option<u8>, ids: &[u64]| {
                let mut payload = Vec::new();
                if let Some(n) = ack {
                    payload.extend_from_slice(&[2, n, 0, 0, n]);
                }
                for &stream in ids {
                    payload.push(0x0b);
                    put(stream, &mut payload);
                    put(SHORT_GET.len() as u64, &mut payload);
                    payload.extend_from_slice(SHORT_GET);
                }
                packet::seal(Level::Application, &id, CLIENT, pn, &payload, &app.local).unwrap()
            };
            events.clear();
            server.receive(
                &mut |_| None,
                route,
                &request(1, None, &[4, 8, 12, 16]),
                now,
            );
            let first = drive(&mut server, &mut events, now);
            assert_eq!(first.len(), 2);
            assert_eq!(events, [4, 8, 12, 16]);
            let last = open(first.last().unwrap()).0;
            events.clear();
            server.receive(
                &mut |_| None,
                route,
                &request(2, Some(last as u8), streams),
                now,
            );
            let mut second = Vec::new();
            let mut blocked = None;
            let conn = &mut server.connections.get_mut(&id).unwrap().conn;
            let next = conn.drive(
                &server.service,
                |data| {
                    if blocked_at == Some(second.len()) {
                        blocked = Some(open(data));
                        return Err(io::ErrorKind::WouldBlock.into());
                    }
                    second.push(data.to_vec());
                    Ok(data.len())
                },
                now,
                Waker::noop(),
                &mut events,
            );
            if let Some(i) = blocked_at {
                let (pn, payload) = blocked.unwrap();
                assert_eq!(i, second.len());
                second.extend(drive(&mut server, &mut events, next.unwrap()));
                assert_eq!(open(&second[i]), (pn + 1, payload));
            }
            assert_eq!(events, streams);
            assert_eq!(second.len(), 2);
            let (n, bytes) = open(&second[0]);
            let (m, tail) = open(&second[1]);
            assert_eq!(m, n + 1 + u64::from(blocked_at == Some(1)));
            let mut frames = bytes.strip_prefix(&[2, 2, 0, 0, 2]).expect("request ACK");
            if streams == [20, 24, 28, 32] {
                for &sid in streams {
                    assert_eq!(varint(&mut frames), Some(0x0f));
                    assert_eq!(varint(&mut frames), Some(sid));
                    assert_eq!(varint(&mut frames), Some(0));
                    let size = varint(&mut frames).unwrap();
                    frames = &frames[size as usize..];
                }
                assert!(frames.is_empty());
                let mut credit = tail.as_slice();
                assert_eq!(varint(&mut credit), Some(0x12));
                assert_eq!(varint(&mut credit), Some(133));
                assert!(credit.is_empty());
            } else {
                assert_eq!(tail[0], 0x0f);
            }
        }
    }
}
