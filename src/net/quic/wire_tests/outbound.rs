//! Interoperate with the native server over a real, connected UDP socket.
//! Only drive the client on a wake, its next deadline, or application I/O.
use super::*;
use crate::net::RemoteEndpoint;
use std::io::ErrorKind;
use std::net::UdpSocket;

struct StreamingEcho {
    max_streams: usize,
}

#[derive(Default)]
struct EchoSession {
    ready: bool,
    draining: bool,
}

impl Application for StreamingEcho {
    type Budget = TestBudget;
    type Event = u64;
    type Session = EchoSession;
    type Uni = ();
    type Bidi = u64;

    fn max_concurrent_bidi_streams(&self) -> usize {
        self.max_streams
    }

    fn start(&self, _: &mut EchoSession) -> Option<Vec<u8>> {
        Some(b"ready".to_vec())
    }

    fn receive_uni(
        session: &mut EchoSession,
        stream: &mut (),
        bytes: &[u8],
        fin: bool,
    ) -> Result<(), u64> {
        Echo::receive_uni(&mut session.ready, stream, bytes, fin)
    }

    fn open(&self, _: &TestBudget, id: u64, _: Instant) -> Option<u64> {
        Some(id)
    }

    fn draining(session: &EchoSession) -> bool {
        session.draining
    }

    fn wants_write(_: &u64) -> bool {
        false
    }

    fn poll(
        session: &mut EchoSession,
        id: &mut u64,
        input: &mut Input<'_>,
        output: &mut Output,
        ctx: &mut Context<'_, Self>,
    ) -> Result<Action, u64> {
        assert!(session.ready, "control preface before first request");
        assert_eq!(ctx.tls.server_name.as_deref(), Some("localhost"));
        assert_eq!(ctx.tls.negotiated_alpn.as_deref(), Some(ALPN));
        assert_eq!(ctx.tls.protocol_version, Some(0x0304));
        if input.available() == b"reset" {
            return Ok(Action::Reset);
        }
        // A protocol-requested close sends CONNECTION_CLOSE after ACKs.
        // Worker retirement instead closes silently to protect pending reads.
        if input.available() == b"last" {
            session.draining = true;
        }
        let stop = input.available() == b"stop";
        output.data.extend(input.available());
        input.consume(input.available().len());
        if !output.finish && (stop || input.finished()) {
            output.finish = true;
            ctx.events.push(*id);
        }
        Ok(if stop {
            Action::StopReceiving
        } else {
            Action::Continue
        })
    }
}

struct Pair {
    socket: UdpSocket,
    server: Server<StreamingEcho>,
    next: Option<Instant>,
    events: Vec<u64>,
    connector: Connector,
    client: Client,
    signal: Arc<Signal>,
    dispatched: usize,
}

impl Pair {
    fn new() -> Self {
        Self::with_limit(DEFAULT_CONCURRENT_BIDI_STREAMS)
    }

    fn with_limit(limit: usize) -> Self {
        Self::with_limits(limit, DEFAULT_CONCURRENT_BIDI_STREAMS)
    }

    fn with_limits(limit: usize, max_streams: usize) -> Self {
        let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
        socket.set_nonblocking(true).unwrap();
        let remote = RemoteEndpoint::new(socket.local_addr().unwrap()).unwrap();
        let (tls, config) = handshake::tests::configs(ALPN);
        let server = Server::new(
            Config {
                handshake_timeout_ms: 5000,
                idle_timeout_ms: 5000,
                ..test_config()
            },
            tls,
            StreamingEcho { max_streams },
            Vec::new(),
            TimerService::new(),
        );
        let connector = Connector::new();
        let signal = Arc::new(Signal {
            id: Default::default(),
            ready: Ready::default(),
            queued: AtomicBool::new(false),
        });
        let mut client = Client::connect_with_stream_limit(
            &connector,
            remote,
            config,
            "localhost".try_into().unwrap(),
            Duration::from_secs(5),
            &signal.clone().into(),
            limit,
        )
        .unwrap();
        assert_eq!(client.stream_limit(), limit);
        assert!(client.deadline().is_some());
        assert_eq!(client.open(true).unwrap_err().kind(), ErrorKind::WouldBlock);
        assert_eq!(connector.dispatch_network_events().unwrap(), 0);
        let mut pair = Self {
            socket,
            server,
            next: None,
            events: Vec::new(),
            connector,
            client,
            signal,
            dispatched: 0,
        };
        pair.until(|client| {
            let Some(id) = poll(client.open(false)) else {
                return false;
            };
            assert_eq!(id, 2);
            assert_eq!(client.open(false).unwrap(), 6);
            assert_eq!(client.open(false).unwrap(), 10);
            assert!(client.read(2, &mut [0]).is_err());
            assert_eq!(client.write(2, b"echo").unwrap(), 4);
            true
        });
        let mut server_uni = None;
        let mut preface = Vec::new();
        pair.until(|client| {
            if server_uni.is_none() {
                server_uni = poll(client.accept_uni());
            }
            let Some(id) = server_uni else { return false };
            assert_eq!(id, 3);
            read_available(client, id, &mut preface);
            preface == b"ready"
        });
        assert!(pair.dispatched > 0);
        pair
    }

    fn service_peer(&mut self, now: Instant) {
        let mut datagram = [0; 1473];
        while let Some((n, peer)) = poll(self.socket.recv_from(&mut datagram)) {
            let route = Route {
                socket: 0,
                peer,
                local: None,
            };
            self.server.receive(
                &mut |_| Some(TestBudget::default()),
                route,
                &datagram[..n],
                now,
            );
        }
        let Some(entry) = self.server.connections.values_mut().next() else {
            return;
        };
        if !entry.signal.queued.swap(false, Ordering::AcqRel) && self.next.is_none_or(|at| now < at)
        {
            return;
        }
        self.server.ready.lock().unwrap().clear();
        self.next = entry.conn.drive_with_scratch(
            &self.server.service,
            |route, data| self.socket.send_to(data, route.peer),
            now,
            &entry.signal.clone().into(),
            &mut self.events,
            &mut self.server.send_scratch,
        );
    }

    fn until(&mut self, mut done: impl FnMut(&mut Client) -> bool) {
        let end = Instant::now() + Duration::from_secs(5);
        loop {
            let ready = done(&mut self.client);
            self.client.drive().unwrap();
            if ready {
                return;
            }
            loop {
                let now = Instant::now();
                assert!(now < end, "timeout, completed streams: {:?}", self.events);
                self.service_peer(now);
                self.dispatched += self.connector.dispatch_network_events().unwrap();
                if self.signal.queued.swap(false, Ordering::AcqRel)
                    || self.client.deadline().is_some_and(|at| now >= at)
                {
                    self.signal.ready.lock().unwrap().clear();
                    break;
                }
                std::thread::yield_now();
            }
            self.client.drive().unwrap();
        }
    }
}

fn poll<T>(result: io::Result<T>) -> Option<T> {
    match result {
        Ok(value) => Some(value),
        Err(e) if e.kind() == ErrorKind::WouldBlock => None,
        Err(e) => panic!("{e}"),
    }
}

fn read_available(client: &mut Client, id: u64, reply: &mut Vec<u8>) -> bool {
    let mut bytes = [0; 2048];
    while let Some(n) = poll(client.read(id, &mut bytes)) {
        if n == 0 {
            return true;
        }
        reply.extend_from_slice(&bytes[..n]);
    }
    false
}

#[test]
fn outbound_client_rotates_cid_and_keeps_a_stream_open_across_migration() {
    let mut pair = Pair::new();
    let id = pair.client.open(true).unwrap();
    assert_eq!(pair.client.write(id, b"before").unwrap(), 6);
    let mut reply = Vec::new();
    pair.until(|client| {
        assert!(!read_available(client, id, &mut reply));
        reply == b"before"
    });
    let original = pair.server.aliases.clone();
    assert_eq!(original.len(), 2);
    // Keep the first socket alive without reading it. Only the new one
    // can return the validation response or deliver the rest of the echo.
    let (peer, _previous) = pair
        .client
        .rebind_for_test(&pair.connector, &pair.signal.clone().into());
    assert_eq!(pair.client.write(id, b"after").unwrap(), 5);
    pair.client.finish(id).unwrap();
    pair.until(|client| read_available(client, id, &mut reply) && client.flushed(id));
    assert_eq!(reply, b"beforeafter");
    assert_eq!(pair.events, [id]);
    assert_eq!(pair.server.connections.len(), 1);
    assert_eq!(
        pair.server
            .connections
            .values()
            .next()
            .unwrap()
            .conn
            .route
            .peer,
        peer
    );
    assert!(
        pair.server
            .aliases
            .keys()
            .any(|id| !original.contains_key(id))
    );
}

#[test]
fn outbound_client_reuses_stream_slots_and_acknowledges_individual_fins() {
    fn is_send<T: Send>() {}
    is_send::<Client>();
    let mut pair = Pair::new();
    let limit = pair.client.stream_limit();
    assert_eq!(limit, 128);
    let reserved = pair.client.buffered_bytes();
    // Open more than the peer's initial stream credit across several waves.
    for wave in 0..4 {
        let mut ids = Vec::new();
        pair.until(|client| {
            while ids.len() < limit {
                let Some(id) = poll(client.open(true)) else {
                    return false;
                };
                assert_eq!(id, 4 * (wave * limit + ids.len()) as u64);
                ids.push(id);
            }
            true
        });
        assert_eq!(
            pair.client.open(true).unwrap_err().kind(),
            ErrorKind::WouldBlock
        );
        assert!(pair.client.reusable());
        for &id in &ids {
            assert_eq!(pair.client.write(id, &id.to_le_bytes()).unwrap(), 8);
            pair.client.finish(id).unwrap();
            assert!(!pair.client.flushed(id));
        }
        let mut replies = vec![Vec::new(); ids.len()];
        pair.until(|client| {
            let mut complete = true;
            for (&id, reply) in ids.iter().zip(&mut replies) {
                complete &= read_available(client, id, reply) && client.flushed(id);
            }
            complete
        });
        for (id, reply) in ids.into_iter().zip(replies) {
            assert_eq!(reply, id.to_le_bytes());
            assert!(!pair.client.stopped(id));
            pair.client.release(id);
            assert!(pair.client.write(id, MESSAGE).is_err());
        }
        assert_eq!(pair.client.buffered_bytes(), reserved);
    }
    assert_eq!(pair.server.connections.len(), 1);
    assert_eq!(pair.events.len(), 4 * limit);
    drop(pair.client);
    pair.connector.service_connections().unwrap();
    assert!(pair.connector.reactor.lock().unwrap().no_registrations());
}

#[test]
fn smaller_limit_reuses_one_slot_and_larger_limit_obeys_peer_credit() {
    let mut single = Pair::with_limit(1);
    for id in [0, 4] {
        assert_eq!(single.client.open(true).unwrap(), id);
        assert!(poll(single.client.open(true)).is_none());
        single.client.write(id, MESSAGE).unwrap();
        single.client.finish(id).unwrap();
        let mut reply = Vec::new();
        single.until(|client| read_available(client, id, &mut reply) && client.flushed(id));
        assert_eq!(reply, MESSAGE);
        single.client.release(id);
    }
    assert_eq!(single.server.connections.len(), 1);

    for peer in [3, 128, 1024] {
        let mut larger = Pair::with_limits(1024, peer);
        let reserved = larger.client.buffered_bytes();
        for n in 0..peer {
            assert_eq!(larger.client.open(true).unwrap(), n as u64 * 4);
        }
        assert!(poll(larger.client.open(true)).is_none());
        assert!(larger.client.reusable());
        assert_eq!(larger.client.buffered_bytes(), reserved);
    }
}

#[test]
fn default_receive_window_keeps_the_last_active_reader_moving() {
    let mut pair = Pair::new();
    let payload = vec![0x26; 8192];
    let mut stalled = Vec::new();
    // Fill 127 receive windows without returning any credit to the peer.
    for _ in 1..pair.client.stream_limit() {
        let id = pair.client.open(true).unwrap();
        stalled.push(id);
        assert_eq!(pair.client.write(id, &payload).unwrap(), payload.len());
        pair.client.finish(id).unwrap();
        pair.until(|client| client.flushed(id));
    }
    // Cross several application and connection flow-control updates while
    // the other responses remain entirely unread.
    let active = pair.client.open(true).unwrap();
    for _ in 0..48 {
        assert_eq!(pair.client.write(active, &payload).unwrap(), payload.len());
        let mut reply = Vec::new();
        pair.until(|client| {
            read_available(client, active, &mut reply);
            reply.len() == payload.len()
        });
        assert_eq!(reply, payload);
    }
    for id in stalled {
        let mut response = Vec::new();
        pair.until(|client| read_available(client, id, &mut response));
        assert_eq!(response, payload);
        pair.client.release(id);
    }
}

#[test]
fn resets_stops_and_late_events_do_not_interfere_with_a_large_sibling() {
    let mut pair = Pair::new();
    let client = &mut pair.client;
    let cancelled = client.open(true).unwrap();
    let late = client.open(true).unwrap();
    let reset = client.open(true).unwrap();
    let stop = client.open(true).unwrap();
    let stalled = client.open(true).unwrap();
    let large = client.open(true).unwrap();
    client.cancel(cancelled, 42);
    client.cancel(cancelled, 42);
    client.write(late, b"late").unwrap();
    client.finish(late).unwrap();
    client.release(late);
    client.write(reset, b"reset").unwrap();
    client.write(stop, b"stop").unwrap();

    // Leave a response larger than the individual receive window unread
    // while its sibling makes progress in both directions.
    let blocked = vec![0x26; 32 * 1024];
    for chunk in blocked.chunks(16 * 1024) {
        assert_eq!(client.write(stalled, chunk).unwrap(), chunk.len());
    }
    client.finish(stalled).unwrap();
    pair.until(|client| client.flushed(stalled));

    let message = vec![0x5a; 64 * 1024];
    let mut sent = 0;
    let mut reply = Vec::new();
    let mut stopped = Vec::new();
    let mut reset_seen = false;
    pair.until(|client| {
        while sent < message.len() {
            let Some(n) = poll(client.write(large, &message[sent..])) else {
                break;
            };
            assert!(n > 0 && n <= 16 * 1024);
            sent += n;
            if sent == message.len() {
                client.finish(large).unwrap();
            }
        }
        match client.read(reset, &mut [0; 1]).unwrap_err().kind() {
            ErrorKind::ConnectionReset => reset_seen = true,
            ErrorKind::WouldBlock => assert!(!reset_seen),
            other => panic!("unexpected reset result {other:?}"),
        }
        let stopped_eof = read_available(client, stop, &mut stopped);
        let large_eof = read_available(client, large, &mut reply);
        stopped_eof && client.stopped(stop) && reset_seen && large_eof && client.flushed(large)
    });
    assert_eq!(stopped, b"stop");
    assert_eq!(reply, message);
    assert_eq!(
        pair.client.write(stop, b"x").unwrap_err().kind(),
        ErrorKind::BrokenPipe
    );
    assert!(!pair.client.flushed(late));
    pair.client.cancel(reset, 1);
    pair.client.release(stop);
    pair.client.release(large);
    let mut resumed = Vec::new();
    pair.until(|client| read_available(client, stalled, &mut resumed));
    assert_eq!(resumed, blocked);
    pair.client.release(stalled);
    assert_eq!(pair.client.open(true).unwrap(), large + 4);
}

#[test]
fn pending_cancellations_are_bounded_and_slots_reopen_on_ack() {
    let limit = 3;
    let mut pair = Pair::with_limit(limit);
    let mut opened = 0;
    while let Some(id) = poll(pair.client.open(true)) {
        pair.client.cancel(id, 42);
        opened += 1;
        assert!(opened <= 2 * limit);
    }
    assert_eq!(opened, 2 * limit);
    assert!(pair.client.reusable());
    let mut next = None;
    pair.until(|client| {
        next = poll(client.open(true));
        next.is_some()
    });
    assert_eq!(next, Some(4 * opened as u64));
}

#[test]
fn final_data_remains_readable_after_peer_closes_an_acknowledged_connection() {
    let mut pair = Pair::new();
    let id = pair.client.open(true).unwrap();
    assert_eq!(pair.client.write(id, b"last").unwrap(), 4);
    pair.client.finish(id).unwrap();
    pair.until(|client| client.flushed(id));
    // Drive ACKs, deliberately postponing the application read until after
    // the server sees the last ACK and sends CONNECTION_CLOSE.
    let end = Instant::now() + Duration::from_secs(5);
    loop {
        assert!(Instant::now() < end);
        pair.service_peer(Instant::now());
        if let Err(error) = pair.client.drive() {
            assert_eq!(error.kind(), ErrorKind::ConnectionAborted);
            break;
        }
        std::thread::yield_now();
    }
    assert_eq!(pair.client.peer_close_code(), Some(StreamingEcho::NO_ERROR));
    assert!(!pair.client.reusable());
    assert!(pair.client.deadline().is_none());
    let mut reply = Vec::new();
    assert!(read_available(&mut pair.client, id, &mut reply));
    assert_eq!(reply, b"last");
}

#[test]
fn stream_callbacks_notify_the_active_request_among_idle_siblings() {
    let mut pair = Pair::new();
    for i in 0..128 {
        assert_eq!(pair.client.open(true).unwrap(), 4 * i);
    }
    let id = 4 * 87;
    pair.client.write(id, b"active").unwrap();
    pair.client.finish(id).unwrap();
    let end = Instant::now() + Duration::from_secs(5);
    let mut events = Vec::new();
    let mut reply = Vec::new();
    let mut eof = false;
    loop {
        let now = Instant::now();
        assert!(now < end);
        pair.service_peer(now);
        pair.client
            .drive_with_streams(|ready| events.push(ready))
            .unwrap();
        if !events.is_empty() {
            assert!(events.drain(..).all(|ready| ready == id));
            eof |= read_available(&mut pair.client, id, &mut reply);
            if eof && pair.client.flushed(id) {
                break;
            }
        }
        std::thread::yield_now();
    }
    assert_eq!(reply, b"active");
}
