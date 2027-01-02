//! Additional wire tests use the same master cleanup and serialized port
//! reservations as the basic stream tests.
use super::*;
use rustls::pki_types::PrivatePkcs8KeyDer;

const V1: &[u8] = b"PROXY TCP4 192.0.2.7 198.51.100.9 12345 443\r\n";
const V2: &[u8] =
    b"\r\n\r\n\0\r\nQUIT\n\x21\x11\0\x0c\xc0\0\x02\x07\xc6\x33\x64\x09\x30\x39\x01\xbb";

fn expect_bytes(reader: &mut impl Read, expected: &[u8]) {
    let mut received = vec![0; expected.len()];
    reader.read_exact(&mut received).unwrap();
    assert_eq!(received, expected);
}

fn expect_closed(stream: &mut TcpStream) {
    match stream.read(&mut [0]) {
        Ok(0) => {}
        Err(e)
            if matches!(
                e.kind(),
                ErrorKind::ConnectionReset | ErrorKind::ConnectionAborted
            ) => {}
        other => panic!("expected closed connection, got {other:?}"),
    }
}

#[test]
fn shared_rotation_and_effective_ip_limit_survive_worker_replacement() {
    let _guard = MASTER.lock().unwrap_or_else(|p| p.into_inner());
    let (a, b) = (listener(), listener());
    let listen = listener().local_addr().unwrap();
    let mut master = Master::start(&format!(
        r#"
        [process]
        workers = 2
        drain_timeout_ms = 0
        [[modules.stream.tcp]]
        name = "shared"
        listen = "{listen}"
        backends = ["{}", "{}"]
        proxy_protocol = true
        trusted_proxies = ["127.0.0.1"]
        send_proxy_protocol = "v2"
        max_connections_per_ip = 1
        "#,
        a.local_addr().unwrap(),
        b.local_addr().unwrap()
    ));
    let mut first = connect(listen);
    first.write_all(&[V1, b"first"].concat()).unwrap();
    let mut old = accept(&a);
    expect_bytes(&mut old, V2);
    expect_bytes(&mut old, b"first");

    // Force a different process to perform the next admission and selection.
    process::control(&master.pid(), Control::Reload).unwrap();
    master.until("overlapping generations", |s| {
        s.active_generation == Some(2) && s.workers.iter().any(|w| w.state == WorkerState::Draining)
    });
    let mut extra = connect(listen);
    extra
        .write_all(b"PROXY TCP4 192.0.2.7 198.51.100.9 54321 443\r\n")
        .unwrap();
    expect_closed(&mut extra);

    // The same physical proxy advertises a different source. Its connection
    // must continue the old generation's schedule, skipping no turns.
    let mut second = connect(listen);
    second
        .write_all(b"PROXY TCP4 192.0.2.8 198.51.100.9 12345 443\r\n")
        .unwrap();
    let mut new = accept(&b);
    let mut expected = V2.to_vec();
    expected[19] = 8;
    expect_bytes(&mut new, &expected);
    transfer(&mut second, &mut new, b"second");
    transfer(&mut new, &mut second, b"new reply");
    transfer(&mut first, &mut old, b"still open");
    transfer(&mut old, &mut first, b"old reply");
    master.stop();
}

#[cfg(target_os = "linux")]
#[test]
fn worker_crash_releases_ip_and_least_conn_reservations_on_restart() {
    let _guard = MASTER.lock().unwrap_or_else(|p| p.into_inner());
    let (a, b) = (listener(), listener());
    let listen = listener().local_addr().unwrap();
    let mut master = Master::start(&format!(
        r#"
        [process]
        workers = 1
        [[modules.stream.tcp]]
        name = "restart"
        listen = "{listen}"
        balance = "least_conn"
        max_connections_per_ip = 1
        backends = [{{ address = "{}", weight = 5 }}, "{}"]
        "#,
        a.local_addr().unwrap(),
        b.local_addr().unwrap()
    ));
    let mut busy = connect(listen);
    let mut peer = accept(&a);
    busy.write_all(b"held").unwrap();
    expect_bytes(&mut peer, b"held");
    expect_closed(&mut connect(listen));

    let old = wait("sole active worker", || {
        let status = process::status(&master.pid()).ok()?;
        assert_eq!(status.master_pid, master.child.id());
        let [worker] = status.workers.as_slice() else {
            return None;
        };
        (worker.state == WorkerState::Active).then(|| worker.identity.clone())
    });
    assert!(old.pid > 1 && old.pid as u32 != master.child.id());
    // SAFETY: check the worker is in the private test process group created
    // by Master::start, then signal only the reported positive worker PID.
    unsafe {
        assert_eq!(libc::getpgid(old.pid), master.child.id() as i32);
        assert_eq!(libc::kill(old.pid, libc::SIGKILL), 0);
    }
    master.until("same-slot replacement", |status| {
        status.workers.iter().any(|w| {
            w.state == WorkerState::Active
                && w.identity.slot == old.slot
                && w.identity.generation == old.generation
                && w.identity.incarnation != old.incarnation
                && w.identity.pid != old.pid
        })
    });
    expect_closed(&mut busy);
    expect_closed(&mut peer);
    // At zero load, the 5:1 tie-breaker chooses A for both of the first
    // two turns. A leaked lease would either reject this IP or choose B.
    let mut replacement = connect(listen);
    let mut next = accept(&a);
    transfer(&mut replacement, &mut next, b"admitted again");
    transfer(&mut next, &mut replacement, b"reclaimed");
    master.stop();
}

#[test]
fn client_hash_ignores_source_port_across_connections_and_workers() {
    let _guard = MASTER.lock().unwrap_or_else(|p| p.into_inner());
    let origins = [listener(), listener()];
    for origin in &origins {
        origin.set_nonblocking(true).unwrap();
    }
    let frontends = [listener(), listener()];
    let mut config = "[process]\nworkers = 2\n".to_owned();
    let routes = frontends
        .each_ref()
        .map(|socket| socket.local_addr().unwrap());
    for (mode, listen) in ["ip_hash", "consistent_hash"].into_iter().zip(routes) {
        config.push_str(&format!(
            r#"
            [[modules.stream.tcp]]
            name = "{mode}"
            listen = "{listen}"
            balance = "{mode}"
            backends = ["{}", "{}"]
            "#,
            origins[0].local_addr().unwrap(),
            origins[1].local_addr().unwrap()
        ));
    }
    drop(frontends);
    let master = Master::start(&config);
    for listen in routes {
        let mut selected = None;
        for _ in 0..8 {
            let mut client = connect(listen);
            let (index, mut server) = wait("hashed connection", || {
                origins
                    .iter()
                    .enumerate()
                    .find_map(|(index, origin)| match origin.accept() {
                        Ok((socket, _)) => {
                            socket.set_nonblocking(false).unwrap();
                            Some((index, with_deadlines(socket)))
                        }
                        Err(e) if e.kind() == ErrorKind::WouldBlock => None,
                        Err(e) => panic!("accept: {e}"),
                    })
            });
            assert_eq!(*selected.get_or_insert(index), index);
            transfer(&mut client, &mut server, b"same client IP");
            transfer(&mut server, &mut client, b"ok");
        }
    }
    master.stop();
}

#[test]
fn passive_failure_ejects_only_the_failing_pool_and_active_checks_recover() {
    let _guard = MASTER.lock().unwrap_or_else(|p| p.into_inner());
    let recovering = Socket::new(Domain::IPV4, Type::STREAM, Some(Protocol::TCP)).unwrap();
    recovering
        .bind(&SocketAddr::from(([127, 0, 0, 1], 0)).into())
        .unwrap();
    let addr = recovering.local_addr().unwrap().as_socket().unwrap();
    let stable = listener();
    let (a, b) = (listener(), listener());
    let (passive, active) = (a.local_addr().unwrap(), b.local_addr().unwrap());
    drop((a, b));
    let master = Master::start(&format!(
        r#"
        [process]
        workers = 2
        [[modules.stream.tcp]]
        name = "passive"
        listen = "{passive}"
        backends = ["{addr}", "{}"]
        health = {{ max_fails = 1, fail_timeout_ms = 60000 }}
        [[modules.stream.tcp]]
        name = "active"
        listen = "{active}"
        backends = ["{addr}"]
        health = {{ max_fails = 1, fail_timeout_ms = 60000, interval_ms = 250, timeout_ms = 150, fall = 1, rise = 1 }}
        "#,
        stable.local_addr().unwrap()
    ));

    let via_stable = || {
        let mut client = connect(passive);
        let mut peer = accept(&stable);
        transfer(&mut client, &mut peer, b"fallback");
        transfer(&mut peer, &mut client, b"ok");
    };
    via_stable();
    expect_closed(&mut connect(active));
    recovering.listen(16).unwrap();
    let recovering = TcpListener::from(recovering);
    // Probes connect even with no traffic and close without writing.
    expect_closed(&mut accept(&recovering));
    expect_closed(&mut accept(&recovering));
    // While active checks have restored one listener's endpoint, the passive
    // pool must continue to avoid the same address for its full hold time.
    for _ in 0..3 {
        via_stable();
    }
    through_monitored_backend(active, &recovering);
    master.stop();
}

// Accept and discard interleaved empty connect probes until the marked
// application connection arrives. All accepted sockets have I/O deadlines.
fn through_monitored_backend(listen: SocketAddr, backend: &TcpListener) {
    let mut client = connect(listen);
    client.write_all(b"x").unwrap();
    let mut server = wait("healthy active endpoint", || {
        let mut socket = accept(backend);
        let mut byte = [0];
        match socket.read(&mut byte) {
            Ok(1) => {
                assert_eq!(&byte, b"x");
                Some(socket)
            }
            Ok(0) => None,
            other => panic!("probe or client read: {other:?}"),
        }
    });
    transfer(&mut client, &mut server, b" after recovery");
    transfer(&mut server, &mut client, b"ok");
}

#[test]
fn active_hostname_probe_reaches_ipv4_and_does_not_eject_on_pending_dns() {
    let _guard = MASTER.lock().unwrap_or_else(|p| p.into_inner());
    let backend = listener();
    let listen = listener().local_addr().unwrap();
    let master = Master::start(&format!(
        r#"
        [process]
        workers = 1
        [[modules.stream.tcp]]
        name = "localhost"
        listen = "{listen}"
        backends = ["localhost:{}"]
        health = {{ interval_ms = 500, timeout_ms = 5000, fall = 1, rise = 20 }}
        "#,
        backend.local_addr().unwrap().port()
    ));
    // localhost may return ::1 first. Only the IPv4 socket is listening.
    // Demand a real, completed probe before sending any client traffic.
    // A spurious failure while DNS is pending requires 20 successes to
    // undo, so one successful check cannot mask a mistaken ejection.
    expect_closed(&mut accept(&backend));
    through_monitored_backend(listen, &backend);
    master.stop();
}

#[test]
fn upload_and_download_have_separate_byte_budgets() {
    let _guard = MASTER.lock().unwrap_or_else(|p| p.into_inner());
    let backend = listener();
    let listen = listener().local_addr().unwrap();
    let master = Master::start(&format!(
        r#"
        [process]
        workers = 1
        [[modules.stream.tcp]]
        name = "rates"
        listen = "{listen}"
        backends = ["{}"]
        upload_rate = 8192
        download_rate = 32768
        "#,
        backend.local_addr().unwrap()
    ));
    let mut client = connect(listen);
    let mut server = accept(&backend);
    // One second's payload in each direction. Allow for the initial burst
    // and scheduling jitter without requiring tight upper time bounds.
    let started = Instant::now();
    transfer(&mut client, &mut server, &[0x3a; 8192]);
    assert!(started.elapsed() >= Duration::from_millis(650));
    let started = Instant::now();
    transfer(&mut server, &mut client, &[0xa3; 32768]);
    assert!(started.elapsed() >= Duration::from_millis(650));
    master.stop();
}

fn tls_client(name: &'static str, roots: rustls::RootCertStore) -> rustls::ClientConnection {
    #[allow(deprecated)]
    let provider = rustls::crypto::ring::default_provider();
    let config = rustls::ClientConfig::builder_with_provider(provider.into())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    rustls::ClientConnection::new(config.into(), name.try_into().unwrap()).unwrap()
}

#[test]
fn client_hello_routes_after_proxy_and_replays_every_record_and_trailing_byte() {
    let _guard = MASTER.lock().unwrap_or_else(|p| p.into_inner());
    let (default, named) = (listener(), listener());
    let listen = listener().local_addr().unwrap();
    let master = Master::start(&format!(
        r#"
        [process]
        workers = 1
        [[modules.stream.tcp]]
        name = "sni"
        listen = "{listen}"
        backends = ["{}"]
        sni_routes = {{ "a.example.test" = ["{}"] }}
        proxy_protocol = true
        trusted_proxies = ["127.0.0.1"]
        send_proxy_protocol = "v1"
        "#,
        default.local_addr().unwrap(),
        named.local_addr().unwrap()
    ));

    for (name, origin) in [("a.example.test", &named), ("other.example.test", &default)] {
        let mut hello = Vec::new();
        tls_client(name, rustls::RootCertStore::empty())
            .write_tls(&mut hello)
            .unwrap();
        assert_eq!(
            hello.len(),
            5 + usize::from(u16::from_be_bytes([hello[3], hello[4]]))
        );
        // Split the handshake header over two TLS records. Include bytes after
        // the ClientHello in the same write, then FIN while dialing.
        let mut wire = Vec::new();
        for fragment in [&hello[5..7], &hello[7..]] {
            wire.extend_from_slice(&hello[..3]);
            wire.extend_from_slice(&(fragment.len() as u16).to_be_bytes());
            wire.extend_from_slice(fragment);
        }
        wire.extend_from_slice(b"\x14\x03\x03\x00\x01\x01");
        let mut client = connect(listen);
        client.write_all(&V2[..13]).unwrap();
        client.write_all(&[&V2[13..], &wire].concat()).unwrap();
        client.shutdown(Shutdown::Write).unwrap();
        let mut server = accept(origin);
        expect_bytes(&mut server, V1);
        let mut received = Vec::new();
        server.read_to_end(&mut received).unwrap();
        assert_eq!(received, wire);
        transfer(&mut server, &mut client, b"origin reply");
    }
    master.stop();
}

#[test]
fn distinct_tls_identities_on_both_legs_and_proxy_header_before_each_handshake() {
    let _guard = MASTER.lock().unwrap_or_else(|p| p.into_inner());
    let (default, named) = (listener(), listener());
    let (a, b) = (listener(), listener());
    let (listen, mismatch) = (a.local_addr().unwrap(), b.local_addr().unwrap());
    drop((a, b));
    let edge = rcgen::generate_simple_self_signed(vec!["edge.test".into()]).unwrap();
    let origin = rcgen::generate_simple_self_signed(vec!["origin.test".into()]).unwrap();
    let config = format!(
        r#"
        [process]
        workers = 1
        [[modules.stream.tcp]]
        name = "encrypted"
        listen = "{listen}"
        backends = ["{}"]
        sni_routes = {{ "edge.test" = ["localhost:{}"] }}
        proxy_protocol = true
        trusted_proxies = ["127.0.0.1"]
        send_proxy_protocol = "v2"
        tls = {{ certificate = "edge.pem", private_key = "key.pem" }}
        upstream_tls = {{ server_name = "origin.test", ca_file = "origin.pem" }}
        [[modules.stream.tcp]]
        name = "mismatch"
        listen = "{mismatch}"
        backends = ["{}"]
        health = {{ fail_timeout_ms = 60000 }}
        upstream_tls = {{ server_name = "wrong.test", ca_file = "origin.pem" }}
        "#,
        default.local_addr().unwrap(),
        named.local_addr().unwrap().port(),
        named.local_addr().unwrap()
    );
    let mut master = Master::start_with(&config, |dir| {
        fs::write(dir.join("edge.pem"), edge.cert.pem()).unwrap();
        fs::write(dir.join("key.pem"), edge.key_pair.serialize_pem()).unwrap();
        fs::write(dir.join("origin.pem"), origin.cert.pem()).unwrap();
    });
    let mut roots = rustls::RootCertStore::empty();
    roots.add(edge.cert.der().clone()).unwrap();
    let server_for = |identity: &rcgen::CertifiedKey| {
        #[allow(deprecated)]
        let provider = rustls::crypto::ring::default_provider();
        rustls::ServerConfig::builder_with_provider(provider.into())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(
                vec![identity.cert.der().clone()],
                PrivatePkcs8KeyDer::from(identity.key_pair.serialize_der()).into(),
            )
            .unwrap()
    };
    let server = server_for(&origin);
    // The correct trust root alone cannot authorize the wrong name. Keep
    // client data queued until the handshake fails and check none crossed.
    let mut raw = connect(mismatch);
    raw.write_all(b"only for wrong.test").unwrap();
    let tls = rustls::ServerConnection::new(server.clone().into()).unwrap();
    let mut rejected = rustls::StreamOwned::new(tls, accept(&named));
    let error = rejected.read(&mut [0]).unwrap_err();
    assert!(
        matches!(
            error.kind(),
            ErrorKind::InvalidData
                | ErrorKind::UnexpectedEof
                | ErrorKind::ConnectionReset
                | ErrorKind::ConnectionAborted
        ),
        "TLS verification failure: {error}"
    );
    assert_eq!(rejected.conn.server_name(), Some("wrong.test"));
    expect_closed(&mut raw);
    let request = vec![0xb3; 131_173];
    let reply = vec![0x7a; 98_345];
    thread::scope(|scope| {
        scope.spawn(|| {
            let mut socket = accept(&named);
            expect_bytes(&mut socket, V2);
            let connection = rustls::ServerConnection::new(server.into()).unwrap();
            let mut upstream = rustls::StreamOwned::new(connection, socket);
            expect_bytes(&mut upstream, &request);
            assert_eq!(upstream.read(&mut [0]).unwrap(), 0);
            assert_eq!(upstream.conn.server_name(), Some("origin.test"));
            upstream.write_all(&reply).unwrap();
            upstream.conn.send_close_notify();
            upstream.flush().unwrap();
        });
        let mut socket = connect(listen);
        socket.write_all(V1).unwrap();
        let mut client = rustls::StreamOwned::new(tls_client("edge.test", roots), socket);
        client.write_all(&request).unwrap();
        client.conn.send_close_notify();
        client.flush().unwrap();
        expect_bytes(&mut client, &reply);
        assert_eq!(client.read(&mut [0]).unwrap(), 0);
    });

    // The failed verification is still cooling down. Rotate credentials
    // at the same path and keep the exact same listener and backend.
    expect_closed(&mut connect(mismatch));
    let replacement = rcgen::generate_simple_self_signed(vec!["wrong.test".into()]).unwrap();
    fs::write(master.dir.join("origin.pem"), replacement.cert.pem()).unwrap();
    process::control(&master.pid(), Control::Reload).unwrap();
    master.until("reload CA bundle", |status| {
        status.active_generation == Some(2)
    });
    let server = server_for(&replacement);
    let mut raw = connect(mismatch);
    raw.write_all(b"rotated").unwrap();
    let tls = rustls::ServerConnection::new(server.into()).unwrap();
    let mut upstream = rustls::StreamOwned::new(tls, accept(&named));
    expect_bytes(&mut upstream, b"rotated");
    upstream.write_all(b"ok").unwrap();
    upstream.conn.send_close_notify();
    upstream.flush().unwrap();
    expect_bytes(&mut raw, b"ok");
    drop((upstream, raw));
    master.stop();
}

#[test]
fn udp_dns_and_content_checked_probes_gate_new_sessions() {
    let _guard = MASTER.lock().unwrap_or_else(|p| p.into_inner());
    let (origin, client) = (udp(), udp());
    let listen = udp().local_addr().unwrap();
    let first = 10_000 + listen.port() % 80 * 256;
    let master = Master::start(&format!(
        r#"
        [process]
        workers = 1
        [memory]
        region_bytes = 33554432
        [[modules.stream.udp]]
        name = "datagrams"
        listen = "{listen}"
        backends = ["localhost:{}"]
        health = {{ interval_ms = 300, timeout_ms = 150, fall = 1, rise = 1, send = "ping", expect = "pong" }}
        [modules.stream.udp.session]
        receive_queues = 1
        owner_partitions = 1
        max_sessions = 16
        source_ips = ["127.0.0.1"]
        source_port_first = {first}
        source_port_last = {}
        "#,
        origin.local_addr().unwrap().port(),
        first + 63
    ));
    let probe = |reply: &[u8]| {
        let mut packet = [0; 64];
        let (len, peer) = origin.recv_from(&mut packet).unwrap();
        assert_eq!(&packet[..len], b"ping");
        origin.send_to(reply, peer).unwrap();
    };
    // An incorrect response must fail the probe even when the socket itself
    // is reachable. Wait for the following probe to observe each transition.
    probe(b"wrong");
    probe(b"wrong");
    client.send_to(b"while down", listen).unwrap();
    probe(b"pong");
    probe(b"pong");
    client.send_to(b"after recovery", listen).unwrap();
    let source = wait("UDP session after recovery", || {
        let mut packet = [0; 64];
        let (len, peer) = origin.recv_from(&mut packet).unwrap();
        if &packet[..len] == b"ping" {
            origin.send_to(b"pong", peer).unwrap();
            return None;
        }
        assert_eq!(&packet[..len], b"after recovery");
        Some(peer)
    });
    assert!((first..=first + 63).contains(&source.port()));
    assert_eq!(datagram(&origin, source, &client, b"reply"), listen);
    master.stop();
}

#[test]
fn udp_rates_are_per_session_and_never_split_a_datagram() {
    let _guard = MASTER.lock().unwrap_or_else(|p| p.into_inner());
    let (origin, a, b) = (udp(), udp(), udp());
    let listen = udp().local_addr().unwrap();
    let first = 10_000 + listen.port() % 80 * 256;
    let master = Master::start(&format!(
        r#"
        [process]
        workers = 1
        [memory]
        region_bytes = 33554432
        [[modules.stream.udp]]
        name = "rates"
        listen = "{listen}"
        backends = ["{}"]
        upload_rate = 8
        download_rate = 16
        [modules.stream.udp.session]
        receive_queues = 1
        owner_partitions = 1
        max_sessions = 16
        source_ips = ["127.0.0.1"]
        source_port_first = {first}
        source_port_last = {}
        "#,
        origin.local_addr().unwrap(),
        first + 63
    ));
    let expect_silent = |socket: &UdpSocket| {
        socket
            .set_read_timeout(Some(Duration::from_millis(250)))
            .unwrap();
        let error = socket.recv_from(&mut [0; 64]).unwrap_err();
        assert!(matches!(
            error.kind(),
            ErrorKind::WouldBlock | ErrorKind::TimedOut
        ));
        socket.set_read_timeout(Some(IO_TIMEOUT)).unwrap();
    };
    // A full bucket admits one oversized packet, then charges the full
    // payload. Neither the reverse direction nor B shares A's upload debt.
    let source = datagram(&a, listen, &origin, &[0x01; 64]);
    a.send_to(b"discard", listen).unwrap();
    expect_silent(&origin);
    let other = datagram(&b, listen, &origin, b"arrives");
    assert_ne!(source, other);
    assert_eq!(datagram(&origin, source, &a, b"12345678"), listen);
    assert_eq!(datagram(&origin, source, &a, b"abcdefgh"), listen);
    origin.send_to(&[0xa4; 16], source).unwrap();
    expect_silent(&a);
    assert_eq!(datagram(&origin, other, &b, b"reply"), listen);
    master.stop();
}
