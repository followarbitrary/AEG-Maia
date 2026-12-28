use super::*;
use crate::net::ConnectionOrigin;
use socket2::Domain;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};

fn request(address: SocketAddr) -> ConnectRequest {
    ConnectRequest::new(
        RemoteEndpoint::new(address).unwrap(),
        ConnectOptions::default(),
    )
}

// Tests wait between probes; the production connector never sleeps or spins.
fn finish(attempt: &mut Connecting) -> io::Result<ConnectedConnection> {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match attempt.poll()? {
            Some(connection) => return Ok(connection),
            None => {
                assert!(Instant::now() < deadline, "test connection did not finish");
                std::thread::sleep(Duration::from_millis(1));
            }
        }
    }
}

fn accept(listener: &TcpListener) -> TcpStream {
    listener.set_nonblocking(true).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        match listener.accept() {
            Ok((stream, _)) => {
                stream.set_nonblocking(false).unwrap();
                stream
                    .set_read_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                stream
                    .set_write_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                return stream;
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                assert!(Instant::now() < deadline, "test accept did not finish");
                std::thread::sleep(Duration::from_millis(1));
            }
            Err(error) => panic!("test accept failed: {error}"),
        }
    }
}

fn loopback_pair() -> (TcpStream, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let client =
        TcpStream::connect_timeout(&listener.local_addr().unwrap(), Duration::from_secs(5))
            .unwrap();
    (client, accept(&listener))
}

fn assert_terminal(attempt: &mut Connecting) {
    assert!(
        attempt.stream.is_none(),
        "terminal attempt retained a descriptor"
    );
    for _ in 0..3 {
        assert_eq!(
            attempt.poll().unwrap_err().kind(),
            io::ErrorKind::NotConnected
        );
    }
    attempt.cancel(); // Cancellation remains safe after every terminal state.
}

#[test]
fn endpoints_are_numeric_concrete_and_nonzero() {
    for address in [
        "0.0.0.0:80",
        "[::]:80",
        "127.0.0.1:0",
        "[::1]:0",
        "localhost:80",
        "example.org:443",
        "invalid",
    ] {
        assert_eq!(
            address.parse::<RemoteEndpoint>().unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
    }
    for address in ["127.0.0.1:443", "[::1]:25", "[fe80::1%7]:80"] {
        let endpoint = address.parse::<RemoteEndpoint>().unwrap();
        assert_eq!(endpoint.address(), address.parse::<SocketAddr>().unwrap());
    }
}

#[test]
fn options_validate_timeout_and_requests_keep_metadata() {
    let defaults = ConnectOptions::default();
    assert_eq!(defaults.timeout(), Duration::from_secs(5));
    assert_eq!(defaults.tcp_nodelay(), None);
    assert_eq!(
        ConnectOptions::new(Duration::ZERO).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
    assert_eq!(
        ConnectOptions::new(Duration::MAX).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
    let options = ConnectOptions::new(Duration::from_millis(123))
        .unwrap()
        .with_tcp_nodelay(true);
    assert_eq!(options.timeout(), Duration::from_millis(123));
    assert_eq!(options.tcp_nodelay(), Some(true));
    assert_eq!(defaults.with_tcp_nodelay(false).tcp_nodelay(), Some(false));
    let endpoint = "127.0.0.1:443".parse().unwrap();
    let request = ConnectRequest::new(endpoint, options);
    assert_eq!(request.endpoint(), endpoint);
    assert_eq!(request.options(), options);
    // Configuration-only construction is lazy: no descriptors or registrations.
    let connector = Connector::new();
    assert!(connector.reactor.lock().unwrap().is_empty());
    let connector = Connector::default();
    assert!(connector.reactor.lock().unwrap().is_empty());
}

fn loopback_roundtrip(listener: TcpListener) {
    let address = listener.local_addr().unwrap();
    let options = ConnectOptions::default().with_tcp_nodelay(true);
    let mut attempt = Connector::new()
        .connect(ConnectRequest::new(
            RemoteEndpoint::new(address).unwrap(),
            options,
        ))
        .unwrap();
    let mut connection = finish(&mut attempt).unwrap();
    assert_terminal(&mut attempt);
    let mut peer = accept(&listener);
    assert_eq!(connection.origin(), ConnectionOrigin::Connected);
    assert_eq!(connection.peer_addr().unwrap(), address);
    assert_eq!(connection.local_addr().unwrap(), peer.peer_addr().unwrap());
    assert_eq!(connection.peer_addr().unwrap(), peer.local_addr().unwrap());
    assert!(connection.lock().socket().unwrap().tcp_nodelay().unwrap());
    let mut byte = [0; 1];
    assert_eq!(
        connection.read(&mut byte).unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    connection.write_all(b"hello").unwrap();
    connection.flush().unwrap();
    let mut message = [0; 5];
    peer.read_exact(&mut message).unwrap();
    assert_eq!(&message, b"hello");
    peer.write_all(b"world").unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut count = 0;
    while count < message.len() {
        match connection.read(&mut message[count..]) {
            Ok(0) => panic!("premature EOF"),
            Ok(size) => count += size,
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                assert!(Instant::now() < deadline);
                std::thread::sleep(Duration::from_millis(1));
            }
            Err(error) => panic!("response read failed: {error}"),
        }
    }
    assert_eq!(&message, b"world");
    drop(connection);
    assert_eq!(peer.read(&mut byte).unwrap(), 0);
}

#[test]
fn ipv4_connect_is_nonblocking_and_preserves_addresses_and_io() {
    loopback_roundtrip(TcpListener::bind("127.0.0.1:0").unwrap());
}

#[test]
fn ipv6_connect_roundtrip_when_available() {
    match TcpListener::bind("[::1]:0") {
        Ok(listener) => loopback_roundtrip(listener),
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::AddrNotAvailable | io::ErrorKind::Unsupported
            ) => {}
        #[cfg(windows)]
        Err(error) if error.raw_os_error() == Some(10047) => {} // WSAEAFNOSUPPORT
        #[cfg(unix)]
        Err(error) if error.raw_os_error() == Some(libc::EAFNOSUPPORT) => {}
        Err(error) => panic!("unexpected IPv6 listener error: {error}"),
    }
}

#[test]
fn refused_connection_is_error_and_cannot_be_polled_into_success() {
    // On macOS a bound but unconnected socket can leave a new connect pending
    // until timeout. Keep a loopback pair alive and target the client's port:
    // it stays reserved, but no listener can accept a second connection there.
    let (client, _peer) = loopback_pair();
    let address = client.local_addr().unwrap();
    match Connector::new().connect(request(address)) {
        Err(error) => assert_eq!(error.kind(), io::ErrorKind::ConnectionRefused),
        Ok(mut attempt) => {
            assert_eq!(
                finish(&mut attempt).unwrap_err().kind(),
                io::ErrorKind::ConnectionRefused
            );
            assert_terminal(&mut attempt);
        }
    }
}

#[test]
fn deadline_expiry_is_deterministic_terminal_and_closes_socket() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut attempt = Connector::new()
        .connect(request(listener.local_addr().unwrap()))
        .unwrap();
    let mut peer = accept(&listener);
    // Inject the exact monotonic deadline, without relying on network timing.
    assert_eq!(
        attempt.poll_at(attempt.deadline).unwrap_err().kind(),
        io::ErrorKind::TimedOut
    );
    assert_terminal(&mut attempt);
    assert_eq!(peer.read(&mut [0]).unwrap(), 0);
}

#[test]
fn pending_cancel_and_drop_close_the_socket() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let connector = Connector::new();
    let mut attempt = connector
        .connect(request(listener.local_addr().unwrap()))
        .unwrap();
    let mut peer = accept(&listener);
    // The request has not been polled or delivered as a connection yet.
    assert!(attempt.stream.is_some());
    attempt.cancel();
    attempt.cancel();
    assert_terminal(&mut attempt);
    assert_eq!(peer.read(&mut [0]).unwrap(), 0);
    let attempt = connector
        .connect(request(listener.local_addr().unwrap()))
        .unwrap();
    let mut peer = accept(&listener);
    drop(attempt);
    assert_eq!(peer.read(&mut [0]).unwrap(), 0);
}

#[test]
#[cfg(unix)]
fn deferred_watch_failure_terminates_a_pending_attempt_even_if_the_peer_connected() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let connector = Connector::new();
    let mut attempt = connector
        .connect(request(listener.local_addr().unwrap()))
        .unwrap();
    let _peer = accept(&listener);
    attempt.watch_io(std::task::Waker::noop().clone()).unwrap();
    connector.reactor.lock().unwrap().next_interest_error =
        Some(io::Error::from_raw_os_error(libc::ENOSPC));
    connector.service_connections().unwrap();
    assert_eq!(
        attempt.poll().unwrap_err().raw_os_error(),
        Some(libc::ENOSPC)
    );
    assert_terminal(&mut attempt);
    connector.service_connections().unwrap();
    assert!(connector.reactor.lock().unwrap().no_registrations());
}

#[test]
fn watched_attempts_wake_once_and_cancel_without_leaking_interest() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    struct Ready(AtomicUsize);
    impl std::task::Wake for Ready {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let connector = Connector::new();
    let ready = Arc::new(Ready(AtomicUsize::new(0)));
    for cancel in [true, false] {
        let mut attempt = connector
            .connect(request(listener.local_addr().unwrap()))
            .unwrap();
        let _peer = accept(&listener);
        assert_eq!(
            attempt.watch_io(ready.clone().into()).unwrap(),
            attempt.deadline
        );
        connector.service_connections().unwrap();
        if cancel {
            attempt.cancel();
            assert_terminal(&mut attempt);
            assert_eq!(connector.dispatch_network_events().unwrap(), 0);
            assert!(connector.reactor.lock().unwrap().no_registrations());
        } else {
            while ready.0.load(Ordering::Relaxed) == 0 {
                assert!(Instant::now() < attempt.deadline);
                connector.dispatch_network_events().unwrap();
            }
            assert_eq!(connector.dispatch_network_events().unwrap(), 0);
            assert_eq!(ready.0.load(Ordering::Relaxed), 1);
            let connection = attempt.poll().unwrap().unwrap();
            assert!(!connection.wants_write());
            assert_terminal(&mut attempt);
        }
    }
}

#[test]
fn zero_so_error_on_unconnected_socket_is_not_success() {
    let socket = Socket::new(Domain::IPV4, Type::STREAM, Some(Protocol::TCP)).unwrap();
    socket.set_nonblocking(true).unwrap();
    assert!(socket.take_error().unwrap().is_none());
    // poll can say writable/error for an unconnected socket. A peer check must
    // still reject it, even though SO_ERROR is zero.
    assert!(!matches!(check_connected(&socket), Ok(true)));
    let mut attempt = Connecting {
        stream: Some(Connection::connected(socket, true)),
        connected: false,
        deadline: Instant::now() + Duration::from_secs(5),
        reactor: Default::default(),
    };
    for _ in 0..3 {
        assert!(!matches!(attempt.poll(), Ok(Some(_))));
    }
    attempt.cancel();
    assert_terminal(&mut attempt);
}

#[test]
fn a_nonready_socket_stays_pending_until_cancelled() {
    // Keep the peer open without reading so the sender eventually stalls.
    let (mut stream, _peer) = loopback_pair();
    stream.set_nonblocking(true).unwrap();
    let bytes = [0u8; 65536];
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut attempt = loop {
        assert!(Instant::now() < deadline, "could not fill send buffer");
        match stream.write(&bytes) {
            Ok(0) => panic!("zero write before send buffer full"),
            Ok(_) => continue,
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {}
            Err(error) => panic!("fill send buffer: {error}"),
        }
        // An ACK can restore writability after WouldBlock. Use poll itself as
        // the only readiness probe. If it transfers ownership, the original
        // handle lets us continue filling the same socket.
        let mut probe = Connecting {
            stream: Some(Connection::connected(
                stream.try_clone().unwrap().into(),
                true,
            )),
            connected: false,
            deadline,
            reactor: Default::default(),
        };
        if probe.poll().unwrap().is_none() {
            break probe;
        }
    };
    assert!(attempt.stream.is_some());
    attempt.cancel();
    assert_terminal(&mut attempt);
}

#[cfg(unix)]
#[test]
fn outbound_socket_is_cloexec_and_nonblocking() {
    use std::os::fd::AsRawFd;
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let attempt = Connector::new()
        .connect(request(listener.local_addr().unwrap()))
        .unwrap();
    let fd = attempt
        .stream
        .as_ref()
        .unwrap()
        .lock()
        .socket()
        .unwrap()
        .as_raw_fd();
    // SAFETY: the stream owns a valid descriptor for both nonmutating queries.
    assert_ne!(
        unsafe { libc::fcntl(fd, libc::F_GETFD) } & libc::FD_CLOEXEC,
        0
    );
    assert_ne!(
        unsafe { libc::fcntl(fd, libc::F_GETFL) } & libc::O_NONBLOCK,
        0
    );
}

#[cfg(not(unix))]
#[test]
fn unix_endpoint_is_unsupported() {
    assert_eq!(
        "unix:/tmp/php.sock"
            .parse::<UnixEndpoint>()
            .unwrap_err()
            .kind(),
        io::ErrorKind::Unsupported
    );
}

#[cfg(unix)]
#[test]
fn unix_endpoint_requires_a_valid_absolute_socket_path() {
    for bad in [
        "unix:",
        "unix:relative.sock",
        "/tmp/php.sock",
        "unix:/",
        "unix:/tmp/",
        "unix:/tmp/a\0b",
        "unix:@abstract",
    ] {
        assert_eq!(
            bad.parse::<UnixEndpoint>().unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
    }
    assert!(UnixEndpoint::new(format!("/{}", "a".repeat(256))).is_err());
    let endpoint: UnixEndpoint = "unix:/run/php/php-fpm.sock".parse().unwrap();
    assert_eq!(
        endpoint.path(),
        std::path::Path::new("/run/php/php-fpm.sock")
    );
    assert_eq!(endpoint.to_string(), "unix:/run/php/php-fpm.sock");
    assert_eq!(endpoint, UnixEndpoint::new(endpoint.path()).unwrap());
}

#[cfg(unix)]
fn unix_listener(label: &str) -> (UnixEndpoint, std::os::unix::net::UnixListener) {
    // Keep the pathname short enough for Darwin's sockaddr_un.
    let endpoint =
        UnixEndpoint::new(format!("/tmp/maia-{}-{label}.sock", std::process::id())).unwrap();
    let listener = std::os::unix::net::UnixListener::bind(endpoint.path()).unwrap();
    (endpoint, listener)
}

#[cfg(unix)]
#[test]
fn synchronous_unix_connect_does_not_wait_for_write_credit_again() {
    let (endpoint, listener) = unix_listener("credit");
    let connector = Connector::new();
    let mut attempt = connector
        .connect_unix(&endpoint, ConnectOptions::default())
        .unwrap();
    let (_peer, _) = listener.accept().unwrap();
    std::fs::remove_file(endpoint.path()).unwrap();

    // Fill the socket through the test's private handle. A second readiness
    // probe would now call an already established connection pending.
    let stream = attempt.stream.as_mut().unwrap();
    let data = [0; 8192];
    loop {
        assert!(Instant::now() < attempt.deadline);
        match stream.write(&data) {
            Ok(0) => panic!("zero write before send buffer full"),
            Ok(_) => {}
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
            Err(e) => panic!("fill send buffer: {e}"),
        }
    }
    let stream = attempt.poll().unwrap().expect("connect already succeeded");
    assert_terminal(&mut attempt);
    drop(stream);
    connector.service_connections().unwrap();
    assert!(connector.reactor.lock().unwrap().no_registrations());
}

#[cfg(unix)]
#[test]
fn synchronous_unix_connect_preserves_deferred_registration_failure() {
    let (endpoint, listener) = unix_listener("failed-watch");
    let connector = Connector::new();
    let mut attempt = connector
        .connect_unix(&endpoint, ConnectOptions::default())
        .unwrap();
    let (_peer, _) = listener.accept().unwrap();
    std::fs::remove_file(endpoint.path()).unwrap();
    let deadline = attempt.watch_io(std::task::Waker::noop().clone()).unwrap();
    connector.reactor.lock().unwrap().next_interest_error =
        Some(io::Error::from_raw_os_error(libc::ENOSPC));
    connector.service_connections().unwrap();
    assert_eq!(
        attempt.poll_at(deadline).unwrap_err().raw_os_error(),
        Some(libc::ENOSPC)
    );
    assert_terminal(&mut attempt);
}

#[cfg(unix)]
#[test]
fn unix_connection_uses_reactor_and_nonblocking_stream_io() {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    struct Ready(AtomicBool);
    impl std::task::Wake for Ready {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::Relaxed);
        }
    }
    let (endpoint, listener) = unix_listener("io");
    let connector = Connector::new();
    let options = ConnectOptions::default().with_tcp_nodelay(true);
    let mut attempt = connector.connect_unix(&endpoint, options).unwrap();
    let (mut peer, _) = listener.accept().unwrap();
    std::fs::remove_file(endpoint.path()).unwrap();
    peer.set_read_timeout(Some(Duration::from_secs(3))).unwrap();

    let ready = Arc::new(Ready(AtomicBool::new(false)));
    let deadline = attempt.watch_io(ready.clone().into()).unwrap();
    let wait = || {
        while !ready.0.swap(false, Ordering::Relaxed) {
            assert!(Instant::now() < deadline, "no Unix socket readiness");
            connector.dispatch_network_events().unwrap();
        }
    };
    wait();
    let mut stream = finish(&mut attempt).unwrap();
    assert_terminal(&mut attempt);
    assert_eq!(stream.origin(), ConnectionOrigin::Connected);
    assert_eq!(
        stream.peer_addr().unwrap_err().kind(),
        io::ErrorKind::Unsupported
    );
    assert_eq!(
        stream.local_addr().unwrap_err().kind(),
        io::ErrorKind::Unsupported
    );
    assert_eq!(
        stream.set_tcp_nodelay(true).unwrap_err().kind(),
        io::ErrorKind::Unsupported
    );

    let mut bytes = [0; 4];
    assert_eq!(
        stream.read(&mut bytes).unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    assert!(stream.try_watch_idle(ready.clone().into()));
    connector.service_connections().unwrap();
    stream.write_all(b"ping").unwrap();
    peer.read_exact(&mut bytes).unwrap();
    assert_eq!(&bytes, b"ping");
    peer.write_all(b"pong").unwrap();
    wait();
    assert!(!stream.try_watch_idle(ready.clone().into()));
    stream.read_exact(&mut bytes).unwrap();
    assert_eq!(&bytes, b"pong");
    drop(peer);
    wait();
    assert_eq!(stream.read(&mut bytes).unwrap(), 0);
    drop(stream);
    connector.service_connections().unwrap();
    assert!(connector.reactor.lock().unwrap().no_registrations());
}

#[cfg(unix)]
#[test]
fn unix_cancellation_and_deadline_release_socket_and_registration() {
    let (endpoint, listener) = unix_listener("cancel");
    let connector = Connector::new();
    for cancel in [true, false] {
        let mut attempt = connector
            .connect_unix(&endpoint, ConnectOptions::default())
            .unwrap();
        let (mut peer, _) = listener.accept().unwrap();
        peer.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
        let deadline = attempt.watch_io(std::task::Waker::noop().clone()).unwrap();
        connector.service_connections().unwrap();
        if cancel {
            attempt.cancel();
        } else {
            assert_eq!(
                attempt.poll_at(deadline).unwrap_err().kind(),
                io::ErrorKind::TimedOut
            );
        }
        assert_terminal(&mut attempt);
        assert_eq!(peer.read(&mut [0]).unwrap(), 0);
        connector.service_connections().unwrap();
        assert!(connector.reactor.lock().unwrap().no_registrations());
    }
    std::fs::remove_file(endpoint.path()).unwrap();
    assert_eq!(
        connector
            .connect_unix(&endpoint, ConnectOptions::default())
            .unwrap_err()
            .kind(),
        io::ErrorKind::NotFound
    );
}

#[cfg(target_os = "linux")]
#[test]
fn unix_full_listen_queue_is_a_failed_attempt_not_a_writable_connection() {
    let (endpoint, listener) = unix_listener("busy");
    socket2::SockRef::from(&listener).listen(0).unwrap();
    let connector = Connector::new();
    let _first = connector
        .connect_unix(&endpoint, ConnectOptions::default())
        .unwrap();
    let full = connector.connect_unix(&endpoint, ConnectOptions::default());
    std::fs::remove_file(endpoint.path()).unwrap();
    assert_eq!(full.unwrap_err().kind(), io::ErrorKind::WouldBlock);
}
