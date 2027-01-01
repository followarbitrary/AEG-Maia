use super::*;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicUsize, Ordering},
};
use std::{
    net::TcpListener,
    time::{Duration, Instant},
};

#[allow(deprecated)]
fn configs() -> (
    Arc<tls::rustls::ServerConfig>,
    Arc<tls::rustls::ClientConfig>,
) {
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let provider = Arc::new(tls::rustls::crypto::ring::default_provider());
    let mut server = tls::rustls::ServerConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![cert.cert.der().clone()],
            tls::rustls::pki_types::PrivatePkcs8KeyDer::from(cert.key_pair.serialize_der()).into(),
        )
        .unwrap();
    server.alpn_protocols = vec![b"http/1.1".to_vec()];
    let mut roots = tls::rustls::RootCertStore::empty();
    roots.add(cert.cert.der().clone()).unwrap();
    let mut client = tls::rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    client.alpn_protocols = server.alpn_protocols.clone();
    (Arc::new(server), Arc::new(client))
}
fn config() -> (
    Arc<tls::rustls::ServerConfig>,
    tls::rustls::ClientConnection,
) {
    let (server, client) = configs();
    (
        server,
        tls::rustls::ClientConnection::new(client, "localhost".try_into().unwrap()).unwrap(),
    )
}
fn pair() -> (Connection, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let peer = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    let (stream, _) = listener.accept().unwrap();
    stream.set_nonblocking(true).unwrap();
    peer.set_nonblocking(true).unwrap();
    (Connection::new(stream), peer)
}
fn client_io(client: &mut tls::rustls::ClientConnection, peer: &mut TcpStream) {
    if client.wants_write() {
        match client.write_tls(peer) {
            Ok(_) => {}
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
            Err(e) => panic!("{e}"),
        }
    }
    match client.read_tls(peer) {
        Ok(_) => {
            client.process_new_packets().unwrap();
        }
        Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
        Err(e) => panic!("{e}"),
    }
}

#[test]
#[cfg(unix)]
fn tls_failure_preserves_local_transport_errno_across_reactor_turns() {
    let (mut connection, _peer) = pair();
    let (server, _) = config();
    connection
        .start_tls_server(server, Duration::from_secs(5))
        .unwrap();
    connection.lock().failure = Some(io::Error::from_raw_os_error(libc::ENOBUFS));
    for _ in 0..2 {
        assert_eq!(
            connection.tls_ready().unwrap_err().raw_os_error(),
            Some(libc::ENOBUFS)
        );
    }
}

#[test]
#[cfg(target_os = "linux")]
fn nested_standalone_poll_cannot_route_into_the_worker_batch() {
    struct Standalone(AtomicUsize);
    impl std::task::Wake for Standalone {
        fn wake(self: Arc<Self>) {
            assert!(!super::dispatch_ready("http", 7));
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
    let connector = Connector::new();
    let (mut conn, mut peer) = pair();
    let wake = Arc::new(Standalone(AtomicUsize::new(0)));
    conn.watch_io(wake.clone().into());
    connector.register_connection(&conn).unwrap();
    peer.write_all(b"ok").unwrap();
    let mut batch = super::direct::Batch::default();
    batch.capture(|| {
        assert!(super::dispatch_ready("http", 1));
        let end = Instant::now() + Duration::from_secs(2);
        while wake.0.load(Ordering::Relaxed) == 0 {
            connector.dispatch_network_events().unwrap();
            assert!(Instant::now() < end);
        }
        assert!(super::dispatch_ready("http", 2));
    });
    let mut seen = Vec::new();
    batch
        .visit(|_, ids| {
            seen.extend_from_slice(ids);
            Ok(())
        })
        .unwrap();
    assert_eq!(seen, [1, 2]);
}

#[test]
#[cfg(target_os = "linux")]
fn worker_reuses_epoll_and_notification_storage_without_redelivery() {
    let connector = Connector::new();
    let mut poller = crate::platform::Poller::new().unwrap();
    connector.attach_worker_poller(poller.shared_fd()).unwrap();
    let (mut conn, mut peer) = pair();
    let ready = Arc::new(ReadyCounter(AtomicUsize::new(0)));
    conn.watch_io(ready.clone().into());
    connector.register_connection(&conn).unwrap();
    let mut callbacks = Notifications::default();
    let mut tokens = Vec::with_capacity(8);
    let original = tokens.as_ptr();
    let mut last = None;
    for expected in 1..=3 {
        connector.service_into(&mut callbacks).unwrap();
        peer.write_all(b"a").unwrap();
        poller.wait_into(1000, &mut tokens).unwrap();
        assert_eq!(tokens, [crate::platform::NETWORK_TAG | 1]);
        assert_eq!(connector.dispatch_network_events().unwrap(), 0);
        assert_eq!(tokens.as_ptr(), original);
        assert_eq!(
            connector.dispatch_ready_into(&[1], &mut callbacks).unwrap(),
            1
        );
        assert_eq!(ready.0.load(Ordering::Relaxed), expected);
        assert!(callbacks.ready.is_empty());
        assert!(callbacks.ready.capacity() > 0);
        let ptr = callbacks.ready.as_ptr();
        assert_eq!(last.get_or_insert(ptr), &ptr);
        conn.read_exact(&mut [0]).unwrap();
        poller.wait_into(0, &mut tokens).unwrap();
        assert!(tokens.is_empty());
    }
    callbacks.ready.reserve(reactor::DISPATCH_BUDGET + 1);
    connector.service_into(&mut callbacks).unwrap();
    assert_eq!(callbacks.ready.capacity(), 0);
}

#[test]
#[cfg(all(target_os = "linux", feature = "quic-client"))]
fn worker_dispatches_tcp_and_quic_on_the_same_edge_triggered_poller() {
    use std::net::UdpSocket;

    let connector = Connector::new();
    let mut poller = crate::platform::Poller::new().unwrap();
    poller.set_event_batch(1);
    connector.attach_worker_poller(poller.shared_fd()).unwrap();

    let (mut tcp, mut peer) = pair();
    let tcp_ready = Arc::new(ReadyCounter(AtomicUsize::new(0)));
    tcp.watch_io(tcp_ready.clone().into());
    connector.register_connection(&tcp).unwrap();
    connector.service_connections().unwrap();

    let udp = UdpSocket::bind("127.0.0.1:0").unwrap();
    let sender = UdpSocket::bind("127.0.0.1:0").unwrap();
    udp.connect(sender.local_addr().unwrap()).unwrap();
    udp.set_nonblocking(true).unwrap();
    let udp_ready = Arc::new(ReadyCounter(AtomicUsize::new(0)));
    let watch = reactor::DatagramWatch::new(&connector, udp, &udp_ready.clone().into()).unwrap();
    let addr = watch.socket().local_addr().unwrap();

    let (mut other, mut network) = (Vec::new(), Vec::new());
    let mut notifications = Notifications::default();
    for round in 1..=2 {
        peer.write_all(b"t").unwrap();
        sender.send_to(b"u", addr).unwrap();
        // Both registrations must survive a worker batch boundary. Leave
        // both sockets unread until both edges have been dispatched.
        for _ in 0..2 {
            poller.wait_worker(1000, &mut other, &mut network).unwrap();
            assert!(other.is_empty());
            assert_eq!(
                connector
                    .dispatch_ready_into(&network, &mut notifications)
                    .unwrap(),
                1
            );
        }
        assert_eq!(tcp_ready.0.load(Ordering::Relaxed), round);
        assert_eq!(udp_ready.0.load(Ordering::Relaxed), round);
        assert!(poller.wait(0).unwrap().is_empty());
        tcp.read_exact(&mut [0]).unwrap();
        assert_eq!(watch.socket().recv(&mut [0]).unwrap(), 1);
    }

    // A datagram can become ready just before its last session closes.
    sender.send_to(b"u", addr).unwrap();
    poller.wait_worker(1000, &mut other, &mut network).unwrap();
    assert_eq!(network.len(), 1);
    drop(watch);
    assert_eq!(
        connector
            .dispatch_ready_into(&network, &mut notifications)
            .unwrap(),
        0
    );
    assert_eq!(udp_ready.0.load(Ordering::Relaxed), 2);
}

#[test]
#[cfg(target_os = "linux")]
fn background_completions_wake_the_worker_and_do_not_count_as_connections() {
    let connector = Connector::new();
    let mut poller = crate::platform::Poller::new().unwrap();
    connector.attach_worker_poller(poller.shared_fd()).unwrap();
    let wake = connector.worker_waker().unwrap();
    assert!(wake.will_wake(&connector.worker_waker().unwrap()));
    assert!(poller.wait(0).unwrap().is_empty());
    std::thread::spawn(move || {
        wake.wake_by_ref();
        wake.wake();
    })
    .join()
    .unwrap();
    assert_eq!(poller.wait(1000).unwrap(), [crate::platform::NETWORK_TAG]);
    assert_eq!(
        connector
            .dispatch_ready_into(&[0], &mut Notifications::default())
            .unwrap(),
        0
    );
    assert!(poller.wait(0).unwrap().is_empty());
}

#[test]
#[cfg(windows)]
fn windows_wait_separates_accepts_from_connection_readiness() {
    let connector = Connector::new();
    let idle = TcpListener::bind("127.0.0.1:0").unwrap();
    let live = TcpListener::bind("127.0.0.1:0").unwrap();
    let listeners = [&idle, &live];
    let mut peer = TcpStream::connect(live.local_addr().unwrap()).unwrap();
    assert_eq!(connector.wait_windows(&listeners, 1000).unwrap(), [1]);
    let socket = live.accept().unwrap().0;
    socket.set_nonblocking(true).unwrap();
    let mut conn = Connection::new(socket);
    let ready = Arc::new(ReadyCounter(AtomicUsize::new(0)));
    connector.register_connection(&conn).unwrap();
    conn.watch_io(ready.clone().into());
    conn.set_interest_once(true, false);
    connector.service_connections().unwrap();
    peer.write_all(b"ok").unwrap();
    assert_eq!(connector.dispatch_network_events().unwrap(), 0);
    assert!(connector.wait_windows(&listeners, 1000).unwrap().is_empty());
    assert_eq!(ready.0.load(Ordering::Relaxed), 0);
    assert_eq!(connector.dispatch_network_events().unwrap(), 1);
    assert_eq!(ready.0.load(Ordering::Relaxed), 1);
    conn.set_interest_once(true, false);
    connector.service_connections().unwrap();
    connector.wait_windows(&listeners, 1000).unwrap();
    drop(conn);
    assert_eq!(connector.dispatch_network_events().unwrap(), 0);
    assert_eq!(ready.0.load(Ordering::Relaxed), 1);
}

#[test]
#[cfg(windows)]
fn windows_poll_allows_concurrent_cancel_and_releases_socket_pins() {
    let connector = Connector::new();
    let (mut conn, _peer) = pair();
    let socket = Arc::downgrade(&conn.lock().socket().unwrap().inner);
    connector.register_connection(&conn).unwrap();
    let ready = Arc::new(ReadyCounter(AtomicUsize::new(0)));
    conn.watch_io(ready.clone().into());
    connector.service_connections().unwrap();
    let wake = connector.worker_waker().unwrap();
    std::thread::scope(|scope| {
        let wait = scope.spawn(|| connector.wait_windows(&[], 5000));
        let deadline = Instant::now() + Duration::from_secs(3);
        // Observe the in-flight poll directly, without assuming how quickly
        // the worker gets scheduled. Neither mutex can span the blocking wait.
        while socket.strong_count() < 2 || connector.reactor.try_lock().is_err() {
            assert!(
                Instant::now() < deadline,
                "poll is holding the reactor lock"
            );
            std::thread::yield_now();
        }
        assert!(conn.state.try_lock().is_ok());
        drop(conn);
        assert_eq!(socket.strong_count(), 1);
        wake.wake();
        assert!(wait.join().unwrap().unwrap().is_empty());
    });
    assert_eq!(socket.strong_count(), 0);
    assert_eq!(connector.dispatch_network_events().unwrap(), 0);
    assert_eq!(ready.0.load(Ordering::Relaxed), 0);
    assert!(connector.reactor.lock().unwrap().no_registrations());
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn oversized_write_vectored_makes_partial_progress() {
    let (mut stream, _peer) = pair();
    let slices = vec![IoSlice::new(b"x"); 1025];
    let written = stream.write_vectored(&slices).unwrap();
    assert!((1..=1024).contains(&written));
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
#[test]
fn oversized_read_vectored_makes_partial_progress() {
    let (mut stream, mut peer) = pair();
    peer.write_all(b"x").unwrap();
    let mut bytes = [0; 1025];
    let mut slices: Vec<_> = bytes.chunks_mut(1).map(IoSliceMut::new).collect();
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        match stream.read_vectored(&mut slices) {
            Ok(1) => break,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                assert!(Instant::now() < deadline);
                std::thread::yield_now();
            }
            result => panic!("expected one byte, got {result:?}"),
        }
    }
    assert_eq!(bytes[0], b'x');
}

#[test]
fn tcp_nodelay_changes_only_the_selected_accepted_socket() {
    let (connection, _peer) = pair();
    let (other, _other_peer) = pair();
    let original = other.lock().socket().unwrap().tcp_nodelay().unwrap();
    for enabled in [true, false] {
        connection.set_tcp_nodelay(enabled).unwrap();
        assert_eq!(
            connection.lock().socket().unwrap().tcp_nodelay().unwrap(),
            enabled
        );
        assert_eq!(
            other.lock().socket().unwrap().tcp_nodelay().unwrap(),
            original
        );
    }
}

#[test]
#[allow(deprecated)]
fn real_readiness_drives_handshake_transparent_io_and_disarms_writes() {
    let connector = Arc::new(Connector::new());
    let (mut connection, mut peer) = pair();
    let (server, mut client) = config();
    connection
        .start_tls_server(server, Duration::from_secs(5))
        .unwrap();
    connector.register_connection(&connection).unwrap();
    connector.register_connection(&connection).unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    let observed = count.clone();
    let reentrant = connector.clone();
    let weak = Arc::downgrade(&connection.state);
    connection
        .on_tls_handshake(move |result| {
            let info = result.unwrap();
            assert_eq!(
                info.negotiated_alpn.as_deref(),
                Some(b"http/1.1".as_slice())
            );
            assert!(info.client_hello.is_some());
            assert!(
                weak.upgrade().unwrap().try_lock().is_ok(),
                "callback holds connection lock"
            );
            reentrant.service_connections().unwrap();
            observed.fetch_add(1, Ordering::Relaxed);
        })
        .unwrap();
    for _ in 0..3 {
        connector.dispatch_network_events().unwrap();
    }
    assert_eq!(connection.io_progress(), 0);
    // Even when bytes are ready, maintenance and application operations cannot drive TLS.
    client.write_tls(&mut peer).unwrap();
    connector.service_connections().unwrap();
    assert!(connection.read(&mut [0]).is_err());
    assert!(connection.flush().is_err());
    assert_eq!(connection.io_progress(), 0);
    let deadline = Instant::now() + Duration::from_secs(5);
    while connection.is_handshaking() || client.is_handshaking() {
        connector.dispatch_network_events().unwrap();
        client_io(&mut client, &mut peer);
        assert!(Instant::now() < deadline);
        std::thread::yield_now();
    }
    for _ in 0..3 {
        connector.dispatch_network_events().unwrap();
    }
    assert_eq!(count.load(Ordering::Relaxed), 1);
    // Capture, saved handshake and HTTP's tls_info() snapshot must refer to
    // the very same wire bytes, including extensions used by fingerprinting.
    let snapshot = connection.tls_info().unwrap().client_hello.unwrap();
    let hello = connection.client_hello().unwrap();
    {
        let state = connection.lock();
        let Some(Transport::Tls(stream)) = &state.transport else {
            panic!("expected TLS transport");
        };
        let captured = stream.client_hello().unwrap();
        let saved = state.outcome.as_ref().unwrap().as_ref().unwrap();
        let saved = saved.client_hello.as_ref().unwrap();
        assert!(std::ptr::eq(captured, saved.as_ref()));
        assert!(Arc::ptr_eq(saved, &snapshot));
        assert!(Arc::ptr_eq(saved, &hello));
    }
    connection.write_all(b"response").unwrap();
    assert!(connection.wants_write());
    assert_eq!(
        connection.flush().unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    let mut received = Vec::new();
    while received.len() < 8 {
        connector.dispatch_network_events().unwrap();
        client_io(&mut client, &mut peer);
        let mut bytes = [0; 8];
        match client.reader().read(&mut bytes) {
            Ok(n) => received.extend_from_slice(&bytes[..n]),
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
            Err(e) => panic!("{e}"),
        }
        assert!(Instant::now() < deadline);
    }
    assert_eq!(received, b"response");
    assert!(!connection.wants_write());
    connection.flush().unwrap();
    connector.service_connections().unwrap();
    assert!(connector.reactor.lock().unwrap().write_interests_disabled());
    for _ in 0..3 {
        assert_eq!(connector.dispatch_network_events().unwrap(), 0);
    }
}

#[test]
fn deadline_without_readiness_reports_once_and_drop_cancels_queued_callback() {
    let connector = Arc::new(Connector::new());
    let (server, _) = config();
    let (mut first, mut peer1) = pair();
    let (mut second, _peer2) = pair();
    first
        .start_tls_server(server.clone(), Duration::from_nanos(1))
        .unwrap();
    second
        .start_tls_server(server, Duration::from_nanos(1))
        .unwrap();
    connector.register_connection(&first).unwrap();
    connector.register_connection(&second).unwrap();
    let second = Arc::new(Mutex::new(Some(second)));
    let second_drop = second.clone();
    let first_calls = Arc::new(AtomicUsize::new(0));
    let calls = first_calls.clone();
    first
        .on_tls_handshake(move |result| {
            assert_eq!(result.unwrap_err().kind, io::ErrorKind::TimedOut);
            calls.fetch_add(1, Ordering::Relaxed);
            drop(second_drop.lock().unwrap().take());
        })
        .unwrap();
    second
        .lock()
        .unwrap()
        .as_mut()
        .unwrap()
        .on_tls_handshake(|_| panic!("dropped queued callback ran"))
        .unwrap();
    connector.service_connections().unwrap();
    connector.service_connections().unwrap();
    assert_eq!(first_calls.load(Ordering::Relaxed), 1);
    assert!(!first.is_handshaking());
    assert_eq!(first.io_progress(), 0);
    assert_eq!(
        first.read(&mut [0]).unwrap_err().kind(),
        io::ErrorKind::TimedOut
    );
    // The peer may observe the FIN after the local shutdown has returned.
    // Bound the wait for EOF on the test peer only.
    peer1
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    peer1.set_nonblocking(false).unwrap();
    assert_eq!(
        peer1.read(&mut [0]).unwrap(),
        0,
        "failed transport must close its peer"
    );
}

#[test]
fn drop_cancels_pending_and_callback_captures_destruct_outside_locks() {
    struct Reenter(Arc<Connector>);
    impl Drop for Reenter {
        fn drop(&mut self) {
            self.0.service_connections().unwrap();
        }
    }
    let connector = Arc::new(Connector::new());
    let (server, _) = config();
    let (mut connection, _peer) = pair();
    connection
        .start_tls_server(server, Duration::from_secs(10))
        .unwrap();
    connector.register_connection(&connection).unwrap();
    let weak = Arc::downgrade(&connection.state);
    let probe = Reenter(connector.clone());
    connection
        .on_tls_handshake(move |_| {
            drop(probe);
            panic!("cancelled callback ran");
        })
        .unwrap();
    drop(connection);
    assert!(weak.upgrade().is_none());
    connector.service_connections().unwrap();
    assert!(connector.reactor.lock().unwrap().no_registrations());
}

#[test]
fn dropped_registration_tokens_never_alias_new_connections() {
    let connector = Connector::new();
    let (server, _) = config();
    for _ in 0..128 {
        let (mut connection, _peer) = pair();
        connection
            .start_tls_server(server.clone(), Duration::from_secs(10))
            .unwrap();
        connector.register_connection(&connection).unwrap();
        connector.service_connections().unwrap();
        drop(connection);
    }
    connector.service_connections().unwrap();
    assert!(connector.reactor.lock().unwrap().no_registrations());
    let (mut live, _peer) = pair();
    live.start_tls_server(server, Duration::from_secs(10))
        .unwrap();
    connector.register_connection(&live).unwrap();
    assert_eq!(connector.dispatch_network_events().unwrap(), 0);
    assert_eq!(live.io_progress(), 0);
}

#[test]
fn bounded_dispatch_resumes_all_ready_connections_from_one_poller() {
    let connector = Connector::new();
    #[cfg(target_os = "linux")]
    let mut poller = {
        let mut poller = crate::platform::Poller::new().unwrap();
        poller.set_event_batch(79);
        connector.attach_worker_poller(poller.shared_fd()).unwrap();
        poller
    };
    let (server, mut client) = config();
    let mut hello = Vec::new();
    client.write_tls(&mut hello).unwrap();
    let mut connections = Vec::new();
    let mut peers = Vec::new();
    for _ in 0..130 {
        let (mut connection, mut peer) = pair();
        connection
            .start_tls_server(server.clone(), Duration::from_secs(10))
            .unwrap();
        connector.register_connection(&connection).unwrap();
        peer.write_all(&hello).unwrap();
        connections.push(connection);
        peers.push(peer);
    }
    connector.service_connections().unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while connections
        .iter()
        .any(|connection| connection.io_progress() == 0)
    {
        #[cfg(target_os = "linux")]
        {
            let (mut other, mut network) = (Vec::new(), Vec::new());
            poller.wait_worker(100, &mut other, &mut network).unwrap();
            assert!(other.is_empty() && !network.is_empty() && network.len() <= 79);
            let n = connector
                .dispatch_ready_into(&network, &mut Notifications::default())
                .unwrap();
            assert_eq!(n, network.len());
        }
        #[cfg(not(target_os = "linux"))]
        {
            #[cfg(windows)]
            connector.wait_windows(&[], 100).unwrap();
            assert!(connector.dispatch_network_events().unwrap() <= reactor::DISPATCH_BUDGET);
        }
        assert!(Instant::now() < deadline, "ready connections starved");
    }
    assert!(
        connections
            .iter()
            .all(|connection| connection.client_hello().is_some())
    );
}

#[test]
fn failed_handshake_keeps_captured_client_hello_and_notifies_once() {
    let connector = Connector::new();
    let (server, mut client) = config();
    let (mut connection, mut peer) = pair();
    connection
        .start_tls_server(server, Duration::from_secs(5))
        .unwrap();
    connector.register_connection(&connection).unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    let observed = count.clone();
    connection
        .on_tls_handshake(move |result| {
            assert!(result.is_err());
            observed.fetch_add(1, Ordering::Relaxed);
        })
        .unwrap();
    client.write_tls(&mut peer).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while connection.client_hello().is_none() {
        connector.dispatch_network_events().unwrap();
        assert!(Instant::now() < deadline);
    }
    let captured = connection.client_hello().unwrap();
    drop(peer);
    while connection.is_handshaking() {
        connector.dispatch_network_events().unwrap();
        assert!(Instant::now() < deadline);
    }
    connector.dispatch_network_events().unwrap();
    connector.service_connections().unwrap();
    assert_eq!(count.load(Ordering::Relaxed), 1);
    assert_eq!(connection.client_hello().unwrap(), captured);
}

struct ReadyCounter(AtomicUsize);

impl std::task::Wake for ReadyCounter {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

#[test]
#[cfg(unix)]
fn deferred_registration_pressure_wakes_tls_and_preserves_other_connections() {
    let connector = Connector::new();
    let (mut failed, _peer) = pair();
    let (server, _) = config();
    failed
        .start_tls_server(server, Duration::from_secs(5))
        .unwrap();
    let ready = Arc::new(ReadyCounter(AtomicUsize::new(0)));
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    failed
        .on_tls_handshake(move |result| {
            assert!(result.is_err());
            count.fetch_add(1, Ordering::Relaxed);
        })
        .unwrap();
    connector.register_connection(&failed).unwrap();
    failed.watch_io(ready.clone().into());
    let (mut healthy, _other_peer) = pair();
    let other = Arc::new(ReadyCounter(AtomicUsize::new(0)));
    connector.register_connection(&healthy).unwrap();
    healthy.watch_io(other.clone().into());
    healthy.set_interest_once(false, true);
    connector.reactor.lock().unwrap().next_interest_error =
        Some(io::Error::from_raw_os_error(libc::ENOSPC));
    connector.service_connections().unwrap();
    assert_eq!(
        failed.tls_ready().unwrap_err().raw_os_error(),
        Some(libc::ENOSPC)
    );
    assert!(!failed.is_handshaking());
    assert_eq!(connector.dispatch_network_events().unwrap(), 1);
    assert_eq!(connector.dispatch_network_events().unwrap(), 0);
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert_eq!(ready.0.load(Ordering::Relaxed), 1);
    assert_eq!(other.0.load(Ordering::Relaxed), 1);
    drop((failed, healthy));
    connector.service_connections().unwrap();
    assert!(connector.reactor.lock().unwrap().no_registrations());
}

#[test]
#[cfg(unix)]
fn failed_rearm_disarms_old_interest_and_cancellation_suppresses_queued_wakes() {
    let connector = Connector::new();
    #[cfg(target_os = "linux")]
    let mut poller = crate::platform::Poller::new().unwrap();
    #[cfg(target_os = "linux")]
    connector.attach_worker_poller(poller.shared_fd()).unwrap();
    let (mut connection, mut peer) = pair();
    let ready = Arc::new(ReadyCounter(AtomicUsize::new(0)));
    connector.register_connection(&connection).unwrap();
    connection.watch_io(ready.clone().into());
    connector.service_connections().unwrap();
    connection.set_interest(false, true);
    let mut notifications = Notifications::default();
    {
        let mut reactor = connector.reactor.lock().unwrap();
        reactor.next_interest_error = Some(io::Error::from_raw_os_error(libc::ENOMEM));
        reactor.service(&mut notifications).unwrap();
    }
    assert_eq!(notifications.ready.len(), 1);
    assert_eq!(
        connection.write(b"x").unwrap_err().raw_os_error(),
        Some(libc::ENOMEM)
    );
    peer.write_all(b"y").unwrap();
    #[cfg(target_os = "linux")]
    {
        assert!(
            poller.wait(0).unwrap().is_empty(),
            "stale watch would spin the worker"
        );
    }
    assert_eq!(connector.dispatch_network_events().unwrap(), 0);
    drop(connection);
    notifications.deliver();
    connector.service_connections().unwrap();
    assert_eq!(ready.0.load(Ordering::Relaxed), 0);
    assert!(connector.reactor.lock().unwrap().no_registrations());
}

#[test]
#[cfg(unix)]
fn invalid_reactor_interest_errors_still_propagate() {
    let connector = Connector::new();
    let (mut connection, _peer) = pair();
    connector.register_connection(&connection).unwrap();
    connection.watch_io(Waker::noop().clone());
    connector.reactor.lock().unwrap().next_interest_error =
        Some(io::Error::from_raw_os_error(libc::EBADF));
    assert_eq!(
        connector.service_connections().unwrap_err().raw_os_error(),
        Some(libc::EBADF)
    );
}

#[test]
fn queued_wakes_share_cancellation_across_watch_handoffs() {
    let (mut connection, _peer) = pair();
    let first = Arc::new(ReadyCounter(AtomicUsize::new(0)));
    let second = Arc::new(ReadyCounter(AtomicUsize::new(0)));
    let mut queued = Notifications::default();
    for owner in [&first, &second] {
        connection.watch_io(owner.clone().into());
        let state = connection.lock();
        let owners = Arc::strong_count(&state.cancellation);
        state.notify_ready(&mut queued);
        state.notify_ready(&mut queued);
        assert_eq!(
            Arc::strong_count(&state.cancellation),
            owners,
            "queued notifications must share the watch's cancellation handle"
        );
    }
    assert_eq!(queued.ready.len(), 4);
    drop(connection);
    queued.deliver();
    assert_eq!(first.0.load(Ordering::Relaxed), 0);
    assert_eq!(second.0.load(Ordering::Relaxed), 0);
}

#[test]
fn watch_handoff_reuses_private_storage_but_preserves_queued_notifications() {
    let (mut connection, _peer) = pair();
    let current = Arc::new(ReadyCounter(AtomicUsize::new(0)));
    let next = Arc::new(ReadyCounter(AtomicUsize::new(0)));
    let storage = |conn: &Connection| Arc::as_ptr(conn.lock().watch.as_ref().unwrap());
    connection.watch_io(Waker::noop().clone());
    let initial = storage(&connection);
    connection.watch_io(current.clone().into());
    assert_eq!(storage(&connection), initial);

    let mut queued = Notifications::default();
    connection.lock().advance(true, &mut queued);
    connection.watch_io(next.clone().into());
    assert_ne!(storage(&connection), initial);
    queued.deliver();
    assert_eq!(current.0.load(Ordering::Relaxed), 1);
    assert_eq!(next.0.load(Ordering::Relaxed), 0);
    let mut later = Notifications::default();
    connection.lock().advance(true, &mut later);
    later.deliver();
    assert_eq!(next.0.load(Ordering::Relaxed), 1);
}

#[test]
fn idle_handoff_checks_without_consuming_bytes_or_redirecting_a_failed_watch() {
    let connector = Connector::new();
    let (mut connection, mut peer) = pair();
    let current = Arc::new(ReadyCounter(AtomicUsize::new(0)));
    let next = Arc::new(ReadyCounter(AtomicUsize::new(0)));
    connector.register_connection(&connection).unwrap();
    assert!(connection.try_watch_idle(current.clone().into()));
    peer.write_all(b"q").unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    for expected in 1..=2 {
        while current.0.load(Ordering::Relaxed) < expected {
            assert!(Instant::now() < deadline);
            connector.dispatch_network_events().unwrap();
        }
        assert!(!connection.try_watch_idle(next.clone().into()));
        #[cfg(target_os = "linux")]
        assert_eq!(connector.dispatch_network_events().unwrap(), 0);
        let mut byte = [0];
        connection.read_exact(&mut byte).unwrap();
        assert_eq!(byte, *b"q");
        if expected == 1 {
            peer.write_all(b"q").unwrap();
        }
    }
    assert_eq!(next.0.load(Ordering::Relaxed), 0);
    assert!(connection.try_watch_idle(next.clone().into()));
    drop(peer);
    while next.0.load(Ordering::Relaxed) == 0 {
        assert!(Instant::now() < deadline);
        connector.dispatch_network_events().unwrap();
    }
    assert!(!connection.try_watch_idle(current.into()));
}

#[test]
fn replacing_plain_waker_keeps_read_watch_without_requeuing_maintenance() {
    let connector = Connector::new();
    let (mut connection, mut peer) = pair();
    let old = Arc::new(ReadyCounter(AtomicUsize::new(0)));
    let next = Arc::new(ReadyCounter(AtomicUsize::new(0)));
    connector.register_connection(&connection).unwrap();
    connection.watch_io(old.clone().into());
    connection.set_interest_once(true, false);
    connector.service_connections().unwrap();
    connection.watch_io(next.clone().into());
    assert!(!connector.reactor.lock().unwrap().has_pending_changes());
    peer.write_all(b"a").unwrap();
    let end = Instant::now() + Duration::from_secs(2);
    for expected in 1..=2 {
        while next.0.load(Ordering::Relaxed) < expected {
            assert!(Instant::now() < end);
            connector.dispatch_network_events().unwrap();
        }
        #[cfg(target_os = "linux")]
        assert_eq!(
            connector.dispatch_network_events().unwrap(),
            0,
            "no LT redelivery"
        );
        connection.read_exact(&mut [0]).unwrap();
        if expected == 1 {
            peer.write_all(b"b").unwrap();
        }
    }
    assert_eq!(old.0.load(Ordering::Relaxed), 0);

    // An already fired one-shot was disarmed and must be installed again.
    peer.write_all(b"c").unwrap();
    // A successful peer write need not be visible on this socket yet.
    // Wait without consuming the byte or dispatching another notification.
    while !matches!(connection.lock().socket().unwrap().peek_byte(), Ok(1)) {
        assert!(Instant::now() < end);
        std::thread::yield_now();
    }
    connection.set_interest_once(true, false);
    assert_eq!(connector.dispatch_network_events().unwrap(), 1);
    assert_eq!(connector.dispatch_network_events().unwrap(), 0);
    connection.watch_io(old.clone().into());
    assert!(connector.reactor.lock().unwrap().has_pending_changes());
    assert_eq!(connector.dispatch_network_events().unwrap(), 1);
    assert_eq!(old.0.load(Ordering::Relaxed), 1);
}

#[test]
fn plain_read_write_interest_is_explicit_and_never_drives_io() {
    let connector = Connector::new();
    let (mut connection, mut peer) = pair();
    let ready = Arc::new(ReadyCounter(AtomicUsize::new(0)));
    connector.register_connection(&connection).unwrap();
    connection.watch_io(ready.clone().into());
    connection.set_interest(true, false);
    assert_eq!(connector.dispatch_network_events().unwrap(), 0);
    peer.write_all(b"ab").unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while ready.0.load(Ordering::Relaxed) == 0 {
        assert!(Instant::now() < deadline, "no read notification");
        connector.dispatch_network_events().unwrap();
    }
    let mut bytes = [0; 2];
    connection.read_exact(&mut bytes).unwrap();
    assert_eq!(&bytes, b"ab");
    assert_eq!(connector.dispatch_network_events().unwrap(), 0);
    connection.set_interest(false, true);
    assert_eq!(connector.dispatch_network_events().unwrap(), 1);
    assert_eq!(ready.0.load(Ordering::Relaxed), 2);
    connection.set_interest(true, false);
    assert_eq!(connector.dispatch_network_events().unwrap(), 0);
    assert!(connector.reactor.lock().unwrap().write_interests_disabled());
    connection.set_interest(false, false);
    peer.write_all(b"c").unwrap();
    assert_eq!(connector.dispatch_network_events().unwrap(), 0);
    drop(connection);
    connector.service_connections().unwrap();
    assert!(connector.reactor.lock().unwrap().no_registrations());
}

#[test]
fn registration_is_idempotent_and_does_not_keep_the_reactor_alive() {
    let first = Connector::new();
    let second = Connector::new();
    let (mut connection, mut peer) = pair();
    let ready = Arc::new(ReadyCounter(AtomicUsize::new(0)));
    connection.watch_io(ready.clone().into());
    first.register_connection(&connection).unwrap();
    first.register_connection(&connection).unwrap();
    first.service_connections().unwrap();
    assert_eq!(
        second.register_connection(&connection).unwrap_err().kind(),
        io::ErrorKind::AlreadyExists
    );
    drop(first);
    second.register_connection(&connection).unwrap();
    peer.write_all(b"x").unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while ready.0.load(Ordering::Relaxed) == 0 {
        second.dispatch_network_events().unwrap();
        assert!(Instant::now() < deadline);
    }
    assert_eq!(ready.0.load(Ordering::Relaxed), 1);
}

#[test]
#[cfg(target_os = "linux")]
fn upgrading_plain_read_interest_rearms_an_unread_client_hello() {
    let connector = Connector::new();
    let (mut connection, mut peer) = pair();
    let (server, mut client) = config();
    let ready = Arc::new(ReadyCounter(AtomicUsize::new(0)));
    connector.register_connection(&connection).unwrap();
    connection.watch_io(ready.clone().into());
    connector.service_connections().unwrap();

    // Consume the plaintext edge without reading the ClientHello. Upgrading
    // keeps the same read mask and the peer sends no further bytes.
    let mut hello = Vec::new();
    client.write_tls(&mut hello).unwrap();
    peer.write_all(&hello).unwrap();
    drive_until(&connector, || ready.0.load(Ordering::Relaxed) != 0);
    assert_eq!(connector.dispatch_network_events().unwrap(), 0);
    connection
        .start_tls_server(server, Duration::from_secs(5))
        .unwrap();
    connector.service_connections().unwrap();
    assert_eq!(connection.io_progress(), 0);
    drive_until(&connector, || connection.client_hello().is_some());
    assert!(connection.io_progress() > 0);
}

#[test]
#[cfg(target_os = "linux")]
fn plain_short_read_can_park_until_a_new_edge_unless_fin_was_coalesced() {
    use std::os::fd::AsRawFd;

    for fin in [false, true] {
        let connector = Connector::new();
        let (mut conn, mut peer) = pair();
        connector.register_connection(&conn).unwrap();
        conn.watch_io(Waker::noop().clone());
        connector.service_connections().unwrap();
        peer.write_all(b"x").unwrap();
        if fin {
            peer.shutdown(std::net::Shutdown::Write).unwrap();
            // Wait for FIN without consuming the data or the epoll edge.
            let mut pollfd = libc::pollfd {
                fd: conn.lock().socket().unwrap().as_raw_fd(),
                events: libc::POLLRDHUP,
                revents: 0,
            };
            // SAFETY: conn owns the live socket and pollfd is a single valid entry.
            assert_eq!(unsafe { libc::poll(&mut pollfd, 1, 5000) }, 1);
            assert_ne!(pollfd.revents & libc::POLLRDHUP, 0);
        }
        let wait_for_edge = || {
            let deadline = Instant::now() + Duration::from_secs(5);
            while connector.dispatch_network_events().unwrap() == 0 {
                assert!(Instant::now() < deadline, "missing read edge");
                std::thread::yield_now();
            }
        };
        wait_for_edge();
        let mut buf = [0; 8];
        assert_eq!(conn.read(&mut buf).unwrap(), 1);
        assert_eq!(buf[0], b'x');
        assert_eq!(conn.can_park_read(), !fin);
        assert_eq!(conn.can_pool(false), !fin);
        if fin {
            assert_eq!(conn.read(&mut buf).unwrap(), 0);
        } else {
            peer.write_all(b"y").unwrap();
            wait_for_edge();
            assert!(!conn.can_park_read());
            assert_eq!(conn.read(&mut buf).unwrap(), 1);
            assert_eq!(buf[0], b'y');
            assert!(conn.can_park_read());
        }
    }
}

#[test]
fn tls_timeout_without_network_readiness_wakes_the_consumer_once() {
    let connector = Connector::new();
    let (server, _) = config();
    let (mut connection, _peer) = pair();
    let ready = Arc::new(ReadyCounter(AtomicUsize::new(0)));
    connector.register_connection(&connection).unwrap();
    connection.watch_io(ready.clone().into());
    connector.service_connections().unwrap();
    connection
        .start_tls_server(server, Duration::from_millis(30))
        .unwrap();
    connector.service_connections().unwrap();
    std::thread::sleep(Duration::from_millis(35));
    connector.service_connections().unwrap();
    assert_eq!(ready.0.load(Ordering::Relaxed), 1);
    assert_eq!(
        connection.read(&mut [0]).unwrap_err().kind(),
        io::ErrorKind::TimedOut
    );
    connector.service_connections().unwrap();
    assert_eq!(ready.0.load(Ordering::Relaxed), 1);
}

fn outbound_pair(connector: &Connector) -> (ConnectedConnection, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = RemoteEndpoint::new(listener.local_addr().unwrap()).unwrap();
    let mut attempt = connector
        .connect(ConnectRequest::new(endpoint, ConnectOptions::default()))
        .unwrap();
    let client = loop {
        if let Some(client) = attempt.poll().unwrap() {
            break client;
        }
        std::thread::yield_now();
    };
    let (peer, _) = listener.accept().unwrap();
    peer.set_nonblocking(true).unwrap();
    (client, peer)
}

fn drive_until(connector: &Connector, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !done() {
        assert!(Instant::now() < deadline, "network progress stalled");
        connector.dispatch_network_events().unwrap();
        std::thread::yield_now();
    }
}

#[test]
fn pending_peer_check_preserves_data_and_distinguishes_fin_from_reset() {
    let (mut stream, mut peer) = pair();
    // A healthy, empty nonblocking receive queue is not an error.
    stream.check_plain_error().unwrap();
    peer.write_all(b"data").unwrap();
    peer.shutdown(std::net::Shutdown::Write).unwrap();
    stream.check_plain_error().unwrap();
    let mut data = Vec::new();
    drive_until(&Connector::new(), || {
        let mut buf = [0; 8];
        match stream.read(&mut buf) {
            Ok(0) => true,
            Ok(n) => {
                data.extend_from_slice(&buf[..n]);
                false
            }
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => false,
            Err(e) => panic!("{e}"),
        }
    });
    assert_eq!(data, b"data");
    stream.check_plain_error().unwrap();

    let (mut stream, peer) = pair();
    socket2::SockRef::from(&peer)
        .set_linger(Some(Duration::ZERO))
        .unwrap();
    drop(peer);
    drive_until(&Connector::new(), || stream.check_plain_error().is_err());
    // Observing a reset must preserve its error for subsequent I/O.
    let reset = stream.check_plain_error().unwrap_err();
    assert_ne!(reset.kind(), io::ErrorKind::WouldBlock);
    assert_eq!(stream.read(&mut [0]).unwrap_err().kind(), reset.kind());
}

#[test]
fn shutdown_write_delivers_eof_after_data_and_keeps_reverse_readiness() {
    let connector = Connector::new();
    for (mut stream, mut peer) in [pair(), outbound_pair(&connector)] {
        let ready = Arc::new(ReadyCounter(AtomicUsize::new(0)));
        connector.register_connection(&stream).unwrap();
        stream.watch_io(ready.clone().into());
        stream.set_interest(true, true);
        connector.service_connections().unwrap();
        stream.write_all(b"request").unwrap();
        stream.shutdown_write().unwrap();
        stream.shutdown_write().unwrap();
        assert!(!stream.wants_write());
        assert!(!stream.can_pool(false));
        assert!(!stream.try_watch_idle(ready.clone().into()));
        assert_eq!(
            stream
                .start_tls_server(config().0, Duration::from_secs(5))
                .unwrap_err()
                .kind(),
            io::ErrorKind::AlreadyExists
        );
        stream.set_interest(true, true);
        assert!(!stream.wants_write());
        assert_eq!(connector.dispatch_network_events().unwrap(), 0);

        peer.set_nonblocking(false).unwrap();
        peer.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
        let mut bytes = Vec::new();
        peer.read_to_end(&mut bytes).unwrap();
        assert_eq!(bytes, b"request");
        peer.write_all(b"x").unwrap();
        drive_until(&connector, || ready.0.load(Ordering::Relaxed) > 0);
        let mut response = [0];
        stream.read_exact(&mut response).unwrap();
        assert_eq!(response, *b"x");
    }
}

#[test]
fn shutdown_write_rejects_tls_without_cutting_off_the_handshake() {
    let connector = Connector::new();
    let (mut client, peer) = outbound_pair(&connector);
    let mut server = Connection::new(peer);
    let (server_config, client_config) = configs();
    let timeout = Duration::from_secs(5);
    client
        .start_tls_client(client_config, "localhost".try_into().unwrap(), timeout)
        .unwrap();
    server.start_tls_server(server_config, timeout).unwrap();
    connector.register_connection(&server).unwrap();
    assert_eq!(
        client.shutdown_write().unwrap_err().kind(),
        io::ErrorKind::Unsupported
    );
    drive_until(&connector, || {
        client.tls_ready().unwrap() && server.tls_ready().unwrap()
    });
}

#[test]
fn tls_client_uses_registered_socket_and_only_writes_after_authentication() {
    let connector = Connector::new();
    let (mut client, peer) = outbound_pair(&connector);
    let mut server = Connection::new(peer);
    let (server_config, client_config) = configs();
    let timeout = Duration::from_secs(5);
    let name = tls::rustls::pki_types::ServerName::try_from("localhost").unwrap();
    assert_eq!(
        client.tls_ready().unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
    assert!(!client.is_reusable_tls());
    assert_eq!(
        client
            .start_tls_client(client_config.clone(), name.clone(), Duration::ZERO)
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidInput
    );
    assert!(!client.is_tls());
    client
        .start_tls_client(client_config.clone(), name.clone(), timeout)
        .unwrap();
    assert_eq!(
        client
            .start_tls_client(client_config, name, timeout)
            .unwrap_err()
            .kind(),
        io::ErrorKind::AlreadyExists
    );
    let ready = Arc::new(ReadyCounter(AtomicUsize::new(0)));
    client.watch_io(ready.clone().into());
    let observed = Arc::new(Mutex::new(None));
    let saved = observed.clone();
    client
        .on_tls_handshake(move |result| {
            *saved.lock().unwrap() = Some(result.unwrap());
        })
        .unwrap();
    server.start_tls_server(server_config, timeout).unwrap();
    connector.register_connection(&server).unwrap();
    connector.service_connections().unwrap();
    assert!(client.is_handshaking());
    assert!(!client.tls_ready().unwrap());
    assert!(!client.is_reusable_tls());
    assert_eq!(
        client.write(b"early").unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    assert_eq!(
        client.flush().unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    assert_eq!(client.io_progress(), 0);
    drive_until(&connector, || {
        client.tls_ready().unwrap() && server.tls_ready().unwrap()
    });
    assert!(ready.0.load(Ordering::Relaxed) > 0);
    let info = client.tls_info().unwrap();
    assert_eq!(observed.lock().unwrap().as_ref(), Some(&info));
    assert_eq!(
        info.negotiated_alpn.as_deref(),
        Some(b"http/1.1".as_slice())
    );
    assert_eq!(info.server_name.as_deref(), Some("localhost"));
    assert!(info.client_hello.is_none());
    assert!(client.client_hello().is_none());
    assert!(server.client_hello().is_some());
    assert_eq!(server.tls_info().unwrap().server_name, info.server_name);
    client.write_all(b"request").unwrap();
    assert!(!client.is_reusable_tls());
    assert_eq!(
        client.flush().unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    drive_until(&connector, || server.has_tls_plaintext());
    client.flush().unwrap();
    let mut request = [0; 7];
    server.read_exact(&mut request).unwrap();
    assert_eq!(&request, b"request");
    server.write_all(b"reply").unwrap();
    drive_until(&connector, || client.has_tls_plaintext());
    assert!(!client.is_reusable_tls());
    let mut reply = [0; 5];
    client.read_exact(&mut reply).unwrap();
    assert_eq!(&reply, b"reply");
    assert!(client.is_reusable_tls());
    server.send_close_notify();
    drive_until(&connector, || match client.read(&mut [0]) {
        Ok(0) => true,
        Err(e) if e.kind() == io::ErrorKind::WouldBlock => false,
        result => panic!("expected close_notify, got {result:?}"),
    });
    assert!(!client.is_reusable_tls());
}

fn assert_client_failure(client: &mut Connection, kind: io::ErrorKind) {
    assert!(!client.is_handshaking());
    assert!(!client.is_reusable_tls());
    assert!(client.tls_info().is_none());
    assert!(client.client_hello().is_none());
    assert_eq!(client.tls_ready().unwrap_err().kind(), kind);
    assert_eq!(client.read(&mut [0]).unwrap_err().kind(), kind);
    assert_eq!(client.write(b"request").unwrap_err().kind(), kind);
    assert_eq!(client.flush().unwrap_err().kind(), kind);
}

#[test]
fn tls_client_rejects_wrong_name_and_untrusted_certificate() {
    let (server_config, trusted) = configs();
    let (_, unrelated) = configs();
    for (name, config) in [("other.test", trusted), ("localhost", unrelated)] {
        let connector = Connector::new();
        let (mut client, peer) = outbound_pair(&connector);
        let mut server = Connection::new(peer);
        let timeout = Duration::from_secs(5);
        server
            .start_tls_server(server_config.clone(), timeout)
            .unwrap();
        connector.register_connection(&server).unwrap();
        client
            .start_tls_client(config, name.try_into().unwrap(), timeout)
            .unwrap();
        drive_until(&connector, || !client.is_handshaking());
        assert_client_failure(&mut client, io::ErrorKind::InvalidData);
    }
}

#[test]
fn tls_client_timeout_without_network_events_wakes_once() {
    let connector = Connector::new();
    let (mut client, _peer) = outbound_pair(&connector);
    let (_, config) = configs();
    let ready = Arc::new(ReadyCounter(AtomicUsize::new(0)));
    client.watch_io(ready.clone().into());
    client
        .start_tls_client(
            config,
            "localhost".try_into().unwrap(),
            Duration::from_nanos(1),
        )
        .unwrap();
    std::thread::sleep(Duration::from_millis(1));
    assert_eq!(
        client.tls_ready().unwrap_err().kind(),
        io::ErrorKind::TimedOut
    );
    connector.service_connections().unwrap();
    connector.service_connections().unwrap();
    assert_eq!(client.io_progress(), 0);
    assert_eq!(ready.0.load(Ordering::Relaxed), 1);
    assert_client_failure(&mut client, io::ErrorKind::TimedOut);
}

#[test]
fn tls_client_pool_probe_accepts_tickets_but_rejects_partial_records_and_fin() {
    let connector = Connector::new();
    let (mut client, mut peer) = outbound_pair(&connector);
    let (server_config, client_config) = configs();
    let mut server = tls::rustls::ServerConnection::new(server_config).unwrap();
    client
        .start_tls_client(
            client_config,
            "localhost".try_into().unwrap(),
            Duration::from_secs(5),
        )
        .unwrap();
    // Keep the TLS 1.3 session tickets on the server until the client is idle.
    drive_until(&connector, || {
        if server.wants_read() {
            match server.read_tls(&mut peer) {
                Ok(_) => {
                    server.process_new_packets().unwrap();
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                Err(e) => panic!("{e}"),
            }
        }
        if !server.is_handshaking() {
            return true;
        }
        if server.wants_write() {
            server.write_tls(&mut peer).unwrap();
        }
        false
    });
    assert!(client.is_reusable_tls());
    assert!(server.wants_write());
    let ready = Arc::new(ReadyCounter(AtomicUsize::new(0)));
    client.watch_io(ready.clone().into());
    let before = client.io_progress();
    let mut tickets = 0;
    while server.wants_write() {
        tickets += server.write_tls(&mut peer).unwrap() as u64;
    }
    drive_until(&connector, || client.io_progress() == before + tickets);
    assert!(ready.0.load(Ordering::Relaxed) > 0);
    assert!(!client.has_tls_plaintext());
    assert!(client.is_reusable_tls());

    server.writer().write_all(b"late").unwrap();
    let mut wire = Vec::new();
    while server.wants_write() {
        server.write_tls(&mut wire).unwrap();
    }
    let mut received = client.io_progress();
    // First leave an incomplete header, then a partial ciphertext payload
    // inside the TLS engine. Neither remains visible to TCP peek.
    for fragment in [&wire[..3], &wire[3..7], &wire[7..]] {
        peer.write_all(fragment).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while !matches!(client.lock().socket().unwrap().peek_byte(), Ok(1)) {
            assert!(Instant::now() < deadline);
            std::thread::yield_now();
        }
        assert!(!client.is_reusable_tls(), "unread bytes on TCP socket");
        received += fragment.len() as u64;
        drive_until(&connector, || client.io_progress() == received);
        assert!(
            !client.is_reusable_tls(),
            "partial record or unread plaintext"
        );
    }
    let mut late = [0; 4];
    client.read_exact(&mut late).unwrap();
    assert_eq!(&late, b"late");
    assert!(client.is_reusable_tls());
    drop(peer);
    drive_until(
        &connector,
        || matches!(client.read(&mut [0]), Err(e) if e.kind() == io::ErrorKind::UnexpectedEof),
    );
    assert!(!client.is_reusable_tls());
}

#[test]
fn one_shot_plain_interest_waits_for_rearm_even_if_socket_stays_ready() {
    let connector = Connector::new();
    let (mut conn, mut peer) = pair();
    let ready = Arc::new(ReadyCounter(AtomicUsize::new(0)));
    connector.register_connection(&conn).unwrap();
    conn.watch_io(ready.clone().into());
    conn.set_interest_once(true, false);
    peer.write_all(b"ok").unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while connector.dispatch_network_events().unwrap() == 0 {
        assert!(Instant::now() < deadline);
    }
    assert_eq!(connector.dispatch_network_events().unwrap(), 0);
    conn.set_interest_once(true, false);
    assert_eq!(connector.dispatch_network_events().unwrap(), 1);
    assert_eq!(connector.dispatch_network_events().unwrap(), 0);
    conn.watch_io(ready.clone().into());
    assert_eq!(connector.dispatch_network_events().unwrap(), 1);
    let repeated = usize::from(!cfg!(target_os = "linux"));
    assert_eq!(connector.dispatch_network_events().unwrap(), repeated);
    assert_eq!(ready.0.load(Ordering::Relaxed), 3 + repeated);
}
