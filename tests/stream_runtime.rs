//! End-to-end checks against the independently assembled stream application.
#![cfg(any(target_os = "linux", windows))]

use aeg_maia::process::{self, Control, ReloadResult, RuntimeStatus, UdpPhase, WorkerState};
use socket2::{Domain, Protocol, SockRef, Socket, Type};
#[cfg(target_os = "linux")]
use std::os::unix::process::CommandExt;
use std::{
    fs,
    io::{ErrorKind, Read, Write},
    net::{Shutdown, SocketAddr, TcpListener, TcpStream, UdpSocket},
    path::{Path, PathBuf},
    process::{Child, Command},
    thread,
    time::{Duration, Instant},
};

// Share the existing per-master process group and Windows job cleanup.
#[path = "udp_sessions/cleanup.rs"]
mod cleanup;
#[path = "stream_runtime/features.rs"]
mod features;

// Reserve test ports and start one master at a time. An address becomes
// available again between dropping its reservation and the master binding.
static MASTER: std::sync::Mutex<()> = std::sync::Mutex::new(());

const IO_TIMEOUT: Duration = Duration::from_secs(10);

fn wait<T>(what: &str, mut poll: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if let Some(value) = poll() {
            return value;
        }
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        thread::sleep(Duration::from_millis(10));
    }
}

struct Master {
    dir: cleanup::Directory,
    child: Child,
}

impl Master {
    fn start(config: &str) -> Self {
        Self::start_with(config, |_| {})
    }

    fn start_with(config: &str, prepare: impl FnOnce(&Path)) -> Self {
        let binary = std::env::var_os("AEG_MAIA_STREAM_TEST_BIN")
            .expect("set AEG_MAIA_STREAM_TEST_BIN to the absolute path of the stream binary");
        let dir = cleanup::Directory::new(false);
        prepare(&dir);
        fs::write(dir.join("maia.toml"), config).unwrap();
        let mut command = Command::new(binary);
        #[cfg(target_os = "linux")]
        {
            // SAFETY: adopt orphaned workers so cleanup can reap this group on panic.
            assert_eq!(
                unsafe { libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) },
                0
            );
            command.process_group(0);
        }
        let child = command
            .arg("run")
            .current_dir(dir.as_os_str())
            .spawn()
            .unwrap();
        let mut master = Self { dir, child };
        master.until("initial generation", |status| {
            status.active_generation == Some(1)
        });
        master
    }

    fn pid(&self) -> PathBuf {
        self.dir.join("aeg-maia.pid")
    }

    fn until(&mut self, what: &str, ready: impl Fn(&RuntimeStatus) -> bool) {
        wait(what, || {
            assert!(self.child.try_wait().unwrap().is_none(), "master exited");
            let status = process::status(&self.pid()).ok()?;
            assert_eq!(status.master_pid, self.child.id());
            if let Some(last) = &status.last_reload {
                assert_eq!(last.result, ReloadResult::Success, "{last:?}");
            }
            (status.reload_in_progress.is_none()
                && status
                    .managed_udp
                    .as_ref()
                    .is_none_or(|udp| udp.phase == UdpPhase::Serving)
                && ready(&status))
            .then_some(())
        });
    }

    fn stop(mut self) {
        process::control(&self.pid(), Control::Stop).unwrap();
        let exit = wait("master shutdown", || self.child.try_wait().unwrap());
        assert!(exit.success(), "{exit}");
    }
}

impl Drop for Master {
    fn drop(&mut self) {
        cleanup::reap(&mut self.child);
    }
}

fn listener() -> TcpListener {
    TcpListener::bind("127.0.0.1:0").unwrap()
}

fn with_deadlines(stream: TcpStream) -> TcpStream {
    stream.set_read_timeout(Some(IO_TIMEOUT)).unwrap();
    stream.set_write_timeout(Some(IO_TIMEOUT)).unwrap();
    stream
}

fn connect(listen: SocketAddr) -> TcpStream {
    with_deadlines(TcpStream::connect_timeout(&listen, IO_TIMEOUT).unwrap())
}

fn accept(listener: &TcpListener) -> TcpStream {
    listener.set_nonblocking(true).unwrap();
    wait("backend connection", || match listener.accept() {
        Ok((stream, _)) => {
            stream.set_nonblocking(false).unwrap();
            Some(with_deadlines(stream))
        }
        Err(e) if e.kind() == ErrorKind::WouldBlock => None,
        Err(e) => panic!("accept: {e}"),
    })
}

// The receiver must see the FIN only after the last buffered byte. The caller
// can then reply after observing the FIN, or drive both directions at once.
fn transfer(sender: &mut TcpStream, receiver: &mut TcpStream, bytes: &[u8]) {
    thread::scope(|scope| {
        scope.spawn(|| {
            sender.write_all(bytes).unwrap();
            sender.shutdown(Shutdown::Write).unwrap();
        });
        let mut received = Vec::new();
        receiver.read_to_end(&mut received).unwrap();
        assert_eq!(received.len(), bytes.len());
        assert!(received == bytes);
    });
}

#[test]
fn tcp_rotates_per_connection_and_propagates_both_half_closes_after_flush() {
    let _guard = MASTER.lock().unwrap_or_else(|p| p.into_inner());
    let (a, b) = (listener(), listener());
    let listen = listener().local_addr().unwrap();
    let master = Master::start(&format!(
        r#"
        [process]
        workers = 1
        [[modules.stream.tcp]]
        name = "rotation"
        listen = "{listen}"
        backends = ["{}", "{}"]
        buffer_bytes = 4096
        "#,
        a.local_addr().unwrap(),
        b.local_addr().unwrap(),
    ));
    let payload: Vec<_> = (0..(4 * 1024 * 1024 + 117)).map(|i| i as u8).collect();
    let mut client = connect(listen);
    let mut server = accept(&a);
    transfer(&mut client, &mut server, &payload);
    transfer(&mut server, &mut client, b"after client FIN");

    let mut client = connect(listen);
    let mut server = accept(&b);
    transfer(&mut server, &mut client, &payload);
    transfer(&mut client, &mut server, b"after server FIN");

    // Rotate back to A. Independently check both byte streams while the
    // proxy has to progress both directions of the same connection.
    let mut client = connect(listen);
    let mut server = accept(&a);
    let mut writer = client.try_clone().unwrap();
    let mut reader = server.try_clone().unwrap();
    thread::scope(|scope| {
        scope.spawn(|| transfer(&mut writer, &mut reader, &payload));
        transfer(&mut server, &mut client, &payload[17..]);
    });
    master.stop();
}

#[test]
fn tcp_backpressure_keeps_the_other_direction_live_and_enforces_capacity() {
    let _guard = MASTER.lock().unwrap_or_else(|p| p.into_inner());
    let backend = listener();
    SockRef::from(&backend).set_recv_buffer_size(65536).unwrap();
    let listen = listener().local_addr().unwrap();
    let master = Master::start(&format!(
        r#"
        [process]
        workers = 1
        [[modules.stream.tcp]]
        name = "backpressure"
        listen = "{listen}"
        max_connections = 1
        backends = ["{}"]
        "#,
        backend.local_addr().unwrap(),
    ));
    let mut client = connect(listen);
    let mut peer = accept(&backend);
    // The first connection already owns the only slot.
    match connect(listen).read(&mut [0]) {
        Ok(0) => {}
        Err(e) if e.kind() == ErrorKind::ConnectionReset => {}
        other => panic!("unexpected admission result: {other:?}"),
    }

    // Hold backend reads until the sender runs out of space. Retry briefly
    // to distinguish a full path from a short pause in worker scheduling.
    SockRef::from(&client).set_send_buffer_size(65536).unwrap();
    client.set_nonblocking(true).unwrap();
    let data: Vec<_> = (0..65536).map(|i| (i % 251) as u8).collect();
    let mut sent = 0;
    let mut last = Instant::now();
    loop {
        match client.write(&data[sent % data.len()..]) {
            Ok(0) => panic!("client closed during upload"),
            Ok(n) => {
                sent += n;
                assert!(sent <= 32 * 1024 * 1024, "send path did not block");
                last = Instant::now();
            }
            Err(e) if e.kind() == ErrorKind::WouldBlock => {
                if last.elapsed() >= Duration::from_millis(100) {
                    break;
                }
                thread::sleep(Duration::from_millis(2));
            }
            Err(e) => panic!("upload: {e}"),
        }
    }
    assert_ne!(sent, 0);
    client.set_nonblocking(false).unwrap();
    client.shutdown(Shutdown::Write).unwrap();
    // This response must arrive before the backend starts draining its input.
    transfer(&mut peer, &mut client, b"resume");
    let mut bytes = Vec::new();
    peer.read_to_end(&mut bytes).unwrap();
    assert_eq!(bytes.len(), sent);
    assert!(
        bytes
            .chunks(data.len())
            .all(|part| part == &data[..part.len()])
    );
    master.stop();
}

#[test]
fn tcp_least_conn_counts_a_half_closed_connection_until_the_reply() {
    let _guard = MASTER.lock().unwrap_or_else(|p| p.into_inner());
    let (a, b) = (listener(), listener());
    let listen = listener().local_addr().unwrap();
    let master = Master::start(&format!(
        r#"
        [process]
        workers = 1
        [[modules.stream.tcp]]
        name = "least"
        listen = "{listen}"
        balance = "least_conn"
        backends = ["{}", "{}"]
        "#,
        a.local_addr().unwrap(),
        b.local_addr().unwrap(),
    ));

    let mut held = connect(listen);
    let mut busy = accept(&a);
    transfer(&mut held, &mut busy, b"waiting for reply");
    // A still owes its reply. Each short-lived connection should go to B,
    // including the third connection which round robin would send to A.
    for _ in 0..2 {
        let mut client = connect(listen);
        let mut free = accept(&b);
        transfer(&mut client, &mut free, b"request");
        transfer(&mut free, &mut client, b"reply");
    }
    transfer(&mut busy, &mut held, b"delayed");
    master.stop();
}

#[test]
fn tcp_falls_back_before_forwarding_and_releases_an_idle_connection() {
    let _guard = MASTER.lock().unwrap_or_else(|p| p.into_inner());
    // Reserve without listening to force a deterministic first-attempt failure.
    let refused = Socket::new(Domain::IPV4, Type::STREAM, Some(Protocol::TCP)).unwrap();
    refused
        .bind(&SocketAddr::from(([127, 0, 0, 1], 0)).into())
        .unwrap();
    let server = listener();
    let listen = listener().local_addr().unwrap();
    let master = Master::start(&format!(
        r#"
        [process]
        workers = 1
        [[modules.stream.tcp]]
        name = "fallback"
        listen = "{listen}"
        backends = ["{}", "{}"]
        max_connections = 1
        connect_timeout_ms = 500
        idle_timeout_ms = 1000
        "#,
        refused.local_addr().unwrap().as_socket().unwrap(),
        server.local_addr().unwrap(),
    ));
    let mut first = connect(listen);
    first.write_all(b"once").unwrap();
    let mut peer = accept(&server);
    let mut received = [0; 4];
    peer.read_exact(&mut received).unwrap();
    assert_eq!(&received, b"once");
    peer.write_all(b"ok").unwrap();
    first.read_exact(&mut received[..2]).unwrap();
    assert_eq!(&received[..2], b"ok");
    // Keep crossing the original deadline, including the earlier dial
    // timer. Activity must extend the idle deadline without losing expiry.
    for _ in 0..4 {
        thread::sleep(Duration::from_millis(300));
        peer.write_all(b"x").unwrap();
        first.read_exact(&mut received[..1]).unwrap();
        assert_eq!(received[0], b'x');
    }
    // Neither peer closes. The proxy must expire both endpoints and free
    // its sole admission slot. Any replayed client bytes fail this read.
    assert_eq!(peer.read(&mut [0]).unwrap(), 0);
    assert_eq!(first.read(&mut [0]).unwrap(), 0);
    let mut second = connect(listen);
    let mut peer = accept(&server);
    transfer(&mut second, &mut peer, b"slot reused");
    transfer(&mut peer, &mut second, b"ok");
    master.stop();
}

#[cfg(target_os = "linux")]
#[test]
fn tcp_shares_the_dial_budget_and_preserves_early_data_and_fin() {
    let _guard = MASTER.lock().unwrap_or_else(|p| p.into_inner());
    // Linux accepts one queued socket with backlog zero. Keep it occupied
    // so the next connection stays pending until the proxy's first timeout.
    let slow = Socket::new(Domain::IPV4, Type::STREAM, Some(Protocol::TCP)).unwrap();
    slow.bind(&SocketAddr::from(([127, 0, 0, 1], 0)).into())
        .unwrap();
    slow.listen(0).unwrap();
    let addr = slow.local_addr().unwrap().as_socket().unwrap();
    let _queued = connect(addr);
    let backend = listener();
    let listen = listener().local_addr().unwrap();
    let master = Master::start(&format!(
        r#"
        [process]
        workers = 1
        [[modules.stream.tcp]]
        name = "budget"
        listen = "{listen}"
        backends = ["{addr}", "{}"]
        connect_timeout_ms = 6000
        connect_budget_ms = 1200
        "#,
        backend.local_addr().unwrap()
    ));
    let started = Instant::now();
    let mut client = connect(listen);
    client.write_all(b"early").unwrap();
    client.shutdown(Shutdown::Write).unwrap();
    let mut peer = accept(&backend);
    assert!(started.elapsed() < Duration::from_secs(4));
    let mut received = Vec::new();
    peer.read_to_end(&mut received).unwrap();
    assert_eq!(received, b"early");
    transfer(&mut peer, &mut client, b"reply after FIN");
    master.stop();
}

fn udp() -> UdpSocket {
    let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
    socket.set_read_timeout(Some(IO_TIMEOUT)).unwrap();
    socket
}

fn datagram(from: &UdpSocket, to: SocketAddr, receiver: &UdpSocket, bytes: &[u8]) -> SocketAddr {
    assert_eq!(from.send_to(bytes, to).unwrap(), bytes.len());
    let mut received = vec![0; 65536];
    let (len, source) = receiver.recv_from(&mut received).unwrap();
    assert_eq!(&received[..len], bytes);
    source
}

#[test]
fn udp_weights_new_sessions_and_quarantines_expired_sources() {
    let _guard = MASTER.lock().unwrap_or_else(|p| p.into_inner());
    let (a, b) = (udp(), udp());
    let clients = [udp(), udp(), udp()];
    let listen = udp().local_addr().unwrap();
    // Use the upper half of a port block, separate from the reload test.
    let block = 10_000 + listen.port() % 80 * 256 + 128;
    let first = (block..block + 128)
        .step_by(4)
        .find(|&base| (base..base + 4).all(|port| UdpSocket::bind(("127.0.0.1", port)).is_ok()))
        .expect("four free UDP source ports");
    let mut master = Master::start(&format!(
        r#"
        [process]
        workers = 1
        [memory]
        region_bytes = 33554432
        [[modules.stream.udp]]
        name = "weighted"
        listen = "{listen}"
        backends = [{{ address = "{}", weight = 2 }}, "{}"]
        [modules.stream.udp.session]
        receive_queues = 1
        owner_partitions = 1
        max_sessions = 4
        idle_timeout_ms = 1500
        reuse_hold_ms = 120000
        source_ips = ["127.0.0.1"]
        source_port_first = {first}
        source_port_last = {}
        "#,
        a.local_addr().unwrap(),
        b.local_addr().unwrap(),
        first + 3,
    ));
    // New flows rotate A, B, A, A. Extra packets on a flow must not
    // advance the schedule or allocate another connected socket.
    let mut sources = Vec::new();
    for (client, backend) in clients.iter().zip([&a, &b, &a]) {
        let source = datagram(client, listen, backend, b"first");
        assert!(!sources.contains(&source));
        sources.push(source);
        assert_eq!(datagram(client, listen, backend, b"again"), source);
        assert_eq!(datagram(backend, source, client, b"reply"), listen);
    }
    master.until("three managed sessions", |s| {
        s.managed_udp.as_ref().unwrap().registered_sessions == 3
    });
    master.until("idle session release", |s| {
        let udp = s.managed_udp.as_ref().unwrap();
        udp.registered_sessions == 0 && udp.pending_releases == 0
    });
    // Reuse exactly the second client tuple. It previously selected B.
    // Even though the old port can be bound, it is still in the hold period.
    drop(UdpSocket::bind(sources[1]).unwrap());
    let renewed = datagram(&clients[1], listen, &a, b"renewed");
    assert!(!sources.contains(&renewed));
    assert_eq!(datagram(&a, renewed, &clients[1], b"from A"), listen);

    // Force allocation to wrap around. Three session slots are available,
    // but the only three unused source ports are still quarantined.
    master.until("renewed session", |s| {
        let udp = s.managed_udp.as_ref().unwrap();
        assert_eq!(udp.detected_losses, 0);
        udp.registered_sessions == 1
    });
    clients[0].send_to(b"no reusable endpoint", listen).unwrap();
    master.until("source pool refusal", |s| {
        let udp = s.managed_udp.as_ref().unwrap();
        assert!(udp.registered_sessions <= 1);
        udp.detected_losses == 1
    });
    master.stop();
}

#[test]
fn reload_drains_tcp_and_preserves_udp_backend_port_and_late_reply() {
    let _guard = MASTER.lock().unwrap_or_else(|p| p.into_inner());
    let (tcp_a, tcp_b) = (listener(), listener());
    let (udp_a, udp_b) = (udp(), udp());
    // Reserve the same frontend address for both transports.
    let (tcp, socket) = wait("shared port", || {
        let tcp = listener();
        let socket = UdpSocket::bind(tcp.local_addr().unwrap()).ok()?;
        Some((tcp, socket))
    });
    let listen = tcp.local_addr().unwrap();
    let first = 10_000 + listen.port() % 80 * 256;
    let config = |workers: usize, tcp: &TcpListener, udp: &UdpSocket| {
        format!(
            r#"
        [process]
        workers = {workers}
        drain_timeout_ms = 0
        startup_timeout_ms = 15000
        [memory]
        region_bytes = 33554432
        [[modules.stream.tcp]]
        name = "tcp"
        listen = "{listen}"
        backends = ["{}"]
        [[modules.stream.udp]]
        name = "udp"
        listen = "{listen}"
        backends = ["{}"]
        [modules.stream.udp.session]
        max_sessions = 64
        idle_timeout_ms = 120000
        source_ips = ["127.0.0.1"]
        source_port_first = {first}
        source_port_last = {}
        handoff_timeout_ms = 5000
        "#,
            tcp.local_addr().unwrap(),
            udp.local_addr().unwrap(),
            first + 127,
        )
    };
    drop((tcp, socket));
    let mut master = Master::start(&config(1, &tcp_a, &udp_a));
    let mut old = connect(listen);
    let mut old_server = accept(&tcp_a);
    let client = udp();
    let source = datagram(&client, listen, &udp_a, b"");
    assert!((first..=first + 127).contains(&source.port()));
    assert_eq!(datagram(&udp_a, source, &client, b""), listen);
    assert_eq!(datagram(&client, listen, &udp_a, b"\0\xffpending"), source);
    master.until("UDP socket custody", |s| {
        s.managed_udp.as_ref().unwrap().registered_sessions == 1
    });

    fs::write(master.dir.join("maia.toml"), config(2, &tcp_b, &udp_b)).unwrap();
    process::control(&master.pid(), Control::Reload).unwrap();
    master.until("TCP drain and UDP handoff", |s| {
        s.active_generation == Some(2)
            && s.configured_workers == 2
            && s.workers.iter().any(|w| w.state == WorkerState::Draining)
    });
    let mut new = connect(listen);
    let mut new_server = accept(&tcp_b);
    transfer(&mut new, &mut new_server, b"new connection");
    transfer(&mut new_server, &mut new, b"B");
    transfer(&mut old, &mut old_server, b"still here");
    transfer(&mut old_server, &mut old, b"A");
    master.until("old worker retirement", |s| {
        s.workers.len() == 2 && s.draining_generations.is_empty()
    });

    // No further client traffic before the delayed response. The old
    // worker has exited, so the new generation must own the original socket.
    assert_eq!(datagram(&udp_a, source, &client, b"late"), listen);
    assert_eq!(datagram(&client, listen, &udp_a, b"same session"), source);
    let fresh = udp();
    let other = datagram(&fresh, listen, &udp_b, b"new session");
    assert_ne!(source, other);
    assert_eq!(datagram(&udp_b, other, &fresh, b"\xff\0"), listen);
    master.stop();
}
