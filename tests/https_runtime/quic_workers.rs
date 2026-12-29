//! Independent quinn-proto client against the assembled, multi-process server.
use super::*;
use aeg_maia::net::{
    Connector, RemoteEndpoint,
    quic::{Client, varint},
};
use std::{collections::BTreeSet, sync::Arc, task::Waker};

pub(super) fn connect(address: SocketAddr, tls: Arc<rustls::ClientConfig>) -> Client {
    let mut client = Client::connect(
        &Connector::new(),
        RemoteEndpoint::new(address).unwrap(),
        tls,
        "localhost".try_into().unwrap(),
        WAIT,
        Waker::noop(),
    )
    .unwrap();
    while !client.drive().unwrap() {
        thread::sleep(Duration::from_millis(1));
    }
    // Open the HTTP/3 control stream and advertise empty SETTINGS.
    let control = client.open(false).unwrap();
    assert_eq!(client.write(control, &[0, 4, 0]).unwrap(), 3);
    client
}

pub(super) fn get(client: &mut Client, path: &[u8]) -> u64 {
    // HEADERS with no QPACK dynamic references. GET, https, :authority
    // localhost and :path with its literal value, all using static names.
    let mut request = vec![1, (17 + path.len()) as u8, 0, 0, 0xd1, 0xd7, 0x50, 9];
    request.extend_from_slice(b"localhost");
    request.extend_from_slice(&[0x51, path.len() as u8]);
    request.extend_from_slice(path);
    let id = client.open(true).unwrap();
    assert_eq!(client.write(id, &request).unwrap(), request.len());
    client.finish(id).unwrap();
    client.drive().unwrap();
    id
}

pub(super) fn response(client: &mut Client, id: u64) -> Vec<u8> {
    let deadline = Instant::now() + WAIT;
    let mut wire = Vec::new();
    let mut buf = [0; 8192];
    loop {
        assert!(
            Instant::now() < deadline,
            "timeout after {} bytes",
            wire.len()
        );
        client.drive().unwrap();
        match client.read(id, &mut buf) {
            Ok(0) => break,
            Ok(n) => wire.extend_from_slice(&buf[..n]),
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(1))
            }
            Err(e) => panic!("HTTP/3 stream {id}: {e}"),
        }
    }
    client.release(id);
    let mut data = wire.as_slice();
    let mut body = vec![];
    while !data.is_empty() {
        let kind = varint(&mut data).unwrap();
        let size = varint(&mut data).unwrap() as usize;
        if kind == 0 {
            body.extend_from_slice(&data[..size]);
        }
        data = &data[size..];
    }
    body
}

#[test]
fn http3_same_address_shares_workers() {
    // Explicitly opt out of automatic reservation. Four workers will
    // share the two original queues, even on hosts with many CPUs.
    exercise_resize(2, 1);
}

#[test]
fn http3_same_address_reserves_queues_for_worker_growth() {
    // Exercise the 1 -> 4 handoff even when CI has a one-CPU quota.
    exercise_resize(1, 4);
}

fn bound_queues(address: SocketAddr) -> BTreeSet<u64> {
    let ip = u32::from_ne_bytes([127, 0, 0, 1]);
    let local = format!("{ip:08X}:{:04X}", address.port());
    fs::read_to_string("/proc/net/udp")
        .unwrap()
        .lines()
        .skip(1)
        .filter_map(|row| {
            let fields: Vec<_> = row.split_whitespace().collect();
            (fields[1] == local).then(|| fields[9].parse().unwrap())
        })
        .collect()
}

fn client_tls(certificate: &Path) -> Arc<rustls::ClientConfig> {
    let mut roots = rustls::RootCertStore::empty();
    let pem = fs::read(certificate).unwrap();
    roots
        .add(
            aeg_maia::net::tls::parse_certificates(&pem)
                .unwrap()
                .remove(0),
        )
        .unwrap();
    #[allow(deprecated)]
    let provider = rustls::crypto::ring::default_provider();
    let mut tls = rustls::ClientConfig::builder_with_provider(provider.into())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    tls.alpn_protocols = vec![b"h3".to_vec()];
    Arc::new(tls)
}

#[test]
fn http3_per_listener_certificates_and_transport_bindings() {
    let directory = TempDirectory::new();
    for (cert, key) in [("cert.pem", "key.pem"), ("quic.pem", "quic-key.pem")] {
        let identity = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        fs::write(directory.0.join(cert), identity.cert.pem()).unwrap();
        fs::write(directory.0.join(key), identity.key_pair.serialize_pem()).unwrap();
    }
    // Occupy the unused transports throughout startup to catch extra binds.
    let (plain_tcp, _plain_udp) = reserve_tcp_udp();
    let (_quic_tcp, quic_udp) = reserve_tcp_udp();
    let (mixed_tcp, mixed_udp) = reserve_tcp_udp();
    let plain = plain_tcp.local_addr().unwrap();
    let quic = quic_udp.local_addr().unwrap();
    let mixed = mixed_tcp.local_addr().unwrap();
    let config = configuration(&directory.0, mixed, "shared")
        .replace(
            &format!("listen = [\"{mixed}\"]"),
            &format!(
                r#"http3_receive_queues = 2
listen = [
    {{ address = "{plain}" }},
    {{ address = "{mixed}", versions = ["v1", "v2", "v3"], tls = true }},
]"#
            ),
        )
        .replace("handshake_timeout_ms = 500", "handshake_timeout_ms = 5000")
        + &format!(
            r#"
[[modules.http.listeners]]
address = "{quic}"
versions = ["v3"]
[modules.http.listeners.tls]
certificate = "quic.pem"
private_key = "quic-key.pem"
"#
        );
    fs::write(directory.0.join("https.toml"), config).unwrap();
    drop((plain_tcp, quic_udp, mixed_tcp, mixed_udp));
    let mut runtime = Runtime::launch(directory, mixed, &[]);

    let mut http = TcpStream::connect_timeout(&plain, WAIT).unwrap();
    http.set_read_timeout(Some(WAIT)).unwrap();
    http.write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .unwrap();
    let mut reply = String::new();
    http.read_to_string(&mut reply).unwrap();
    assert!(
        reply.starts_with("HTTP/1.1 200 ") && reply.ends_with("\r\n\r\nshared"),
        "{reply}"
    );
    runtime.health("shared");

    // Both certificates name localhost. Each connection trusts just one key.
    for (address, cert) in [(quic, "quic.pem"), (mixed, "cert.pem")] {
        assert_eq!(bound_queues(address).len(), 2);
        let mut client = connect(address, client_tls(&runtime.directory.0.join(cert)));
        let id = get(&mut client, b"/health");
        assert_eq!(response(&mut client, id), b"shared");
    }
    stop(&mut runtime);
}

fn exercise_resize(initial: usize, minimum: usize) {
    let directory = TempDirectory::new();
    certificates(&directory.0);
    let tls = client_tls(&directory.0.join("cert.pem"));

    let origin = TcpListener::bind("127.0.0.1:0").unwrap();
    origin.set_nonblocking(true).unwrap();
    let (_tcp, udp) = reserve_tcp_udp();
    let address = udp.local_addr().unwrap();
    let config = |dir: &Path, workers: usize, queues: usize| {
        configuration(dir, address, &format!("workers={workers}"))
            .replace(
                "version = \"v1\"",
                &format!("version = \"v3\"\nhttp3_receive_queues = {queues}"),
            )
            .replace("workers = 1", &format!("workers = {workers}"))
            .replace("handshake_timeout_ms = 500", "handshake_timeout_ms = 5000")
            .replace("drain_timeout_ms = 2000", "drain_timeout_ms = 10000")
            .replace("|{role}|", "|{role}|{pid}|")
            + &format!(
                "\n[[modules.http.routes]]\npath = \"/held\"\nproxy_pass = \"{}\"\n",
                origin.local_addr().unwrap()
            )
    };
    fs::write(
        directory.0.join("https.toml"),
        config(&directory.0, initial, minimum),
    )
    .unwrap();
    drop(udp);
    let mut runtime = Runtime::launch(directory, address, &[]);
    let queues = bound_queues(address);
    assert_eq!(queues.len(), initial.max(minimum));
    for (generation, workers) in [(1, initial), (2, 4), (3, 1)] {
        if generation > 1 {
            // Keep a request in the old generation. Its response needs
            // several rounds of ACK and flow-control traffic via the relay.
            let mut held = connect(address, tls.clone());
            let id = get(&mut held, b"/held");
            // The standalone QUIC client has no background runtime. Drive
            // acknowledgements and loss recovery while waiting for the origin.
            let deadline = Instant::now() + WAIT;
            let mut upstream = loop {
                assert!(Instant::now() < deadline, "waiting for /held");
                held.drive().unwrap();
                match origin.accept() {
                    Ok((socket, _)) => break socket,
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(1))
                    }
                    Err(e) => panic!("origin accept: {e}"),
                }
            };
            upstream.set_read_timeout(Some(WAIT)).unwrap();
            upstream.set_write_timeout(Some(WAIT)).unwrap();
            assert!(read_head(&mut BufReader::new(&upstream)).starts_with("GET /held "));
            if generation == 2 {
                // Changing a live reuseport group would immediately steal
                // packets. Reject it before disturbing even the held stream.
                runtime.reload(&config(&runtime.directory.0, workers, queues.len() + 1));
                runtime.wait_log("requires a master restart");
                assert_eq!(bound_queues(address), queues);
                let mut probe = connect(address, tls.clone());
                let request = get(&mut probe, b"/health");
                assert_eq!(
                    response(&mut probe, request),
                    format!("workers={initial}").as_bytes()
                );
            }
            runtime.reload(&config(&runtime.directory.0, workers, minimum));
            runtime.wait_log(&format!("|master: active generation={generation}|"));
            let body = vec![42; 131_073];
            write!(
                upstream,
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n",
                body.len()
            )
            .unwrap();
            upstream.write_all(&body).unwrap();
            assert!(response(&mut held, id) == body);
        }

        // The same socket inodes must survive every resize.
        assert_eq!(bound_queues(address), queues);
        // Observe actual successful HTTP/3 requests on all worker PIDs.
        // Fresh sockets vary the source port. Also reuse each connection.
        let prefix = format!("LOG|{generation}|worker|");
        let mut seen = BTreeSet::new();
        for target in workers..=workers + usize::from(generation == 1) {
            if target > workers {
                // Kill one of our own workers and require the replacement to
                // serve requests on its original queue without a reload.
                let pid = *seen.first().unwrap() as i32;
                // SAFETY: only signal the child in this test's process group.
                unsafe {
                    assert_eq!(libc::getpgid(pid), runtime.master.group);
                    assert_eq!(libc::kill(pid, libc::SIGKILL), 0);
                }
                runtime.wait_log("master: restart scheduled slot=");
            }
            for _ in 0..96 {
                let mut client = connect(address, tls.clone());
                for _ in 0..2 {
                    let id = get(&mut client, b"/health");
                    assert_eq!(
                        response(&mut client, id),
                        format!("workers={workers}").as_bytes()
                    );
                }
                for event in runtime
                    .events()
                    .lines()
                    .filter_map(|line| line.strip_prefix(&prefix))
                {
                    if event.contains("|uri=/health|status=200|TLS|sni=localhost|alpn=h3|") {
                        seen.insert(event.split('|').next().unwrap().parse::<u32>().unwrap());
                    }
                }
                if seen.len() == target {
                    break;
                }
            }
            assert_eq!(seen.len(), target, "generation={generation} pids={seen:?}");
        }
    }
    stop(&mut runtime);
}

#[test]
fn listener_routes_isolate_the_same_authority_and_reload_nested_includes() {
    let directory = TempDirectory::new();
    certificates(&directory.0);
    let (plain, udp) = reserve_tcp_udp();
    let (tcp, mixed_udp) = reserve_tcp_udp();
    let shared = plain.local_addr().unwrap();
    let mixed = tcp.local_addr().unwrap();
    // Only cleartext TCP inherits the legacy module routes. UDP at the
    // same address has direct routes, and mixed TLS has a nested site.
    let config = configuration(&directory.0, mixed, "public")
        .replace(
            &format!("listen = [\"{mixed}\"]"),
            &format!(r#"listen = [{{ address = "{shared}", versions = ["v1", "v2"] }}]"#),
        )
        .replace("handshake_timeout_ms = 500", "handshake_timeout_ms = 5000")
        + r#"
[[modules.http.routes]]
path = "/legacy"
body = "legacy"
[[modules.http.listeners]]
include = "listeners/mixed.toml"
[[modules.http.listeners]]
include = "listeners/udp.toml"
"#;
    fs::write(directory.0.join("https.toml"), config).unwrap();
    let listeners = directory.0.join("listeners");
    fs::create_dir(&listeners).unwrap();
    fs::write(
        listeners.join("udp.toml"),
        format!(
            r#"address = "{shared}"
versions = ["v3"]
[[routes]]
path = "/health"
body = "edge"
"#
        ),
    )
    .unwrap();
    fs::write(
        listeners.join("mixed.toml"),
        format!(
            r#"address = "{mixed}"
versions = ["v1", "v2", "v3"]
tls = true
[[sites]]
server_names = ["localhost"]
include = "localhost.toml"
"#
        ),
    )
    .unwrap();
    let routes = listeners.join("localhost.toml");
    fs::write(
        &routes,
        r#"[[routes]]
path = "/health"
body = "private"
[[routes]]
path = "/admin"
body = "secret"
"#,
    )
    .unwrap();
    drop((plain, udp, tcp, mixed_udp));
    let mut runtime = Runtime::launch(directory, mixed, &[]);
    let tls = client_tls(&runtime.directory.0.join("cert.pem"));
    for (generation, https) in [(1, "private"), (2, "updated")] {
        if generation == 2 {
            // reload-if-changed must notice a change two includes deep.
            fs::write(&routes, "[[routes]]\npath = '/health'\nbody = 'updated'\n").unwrap();
            runtime.master.signal(libc::SIGUSR1);
            runtime.wait_log("|master: active generation=2|");
            runtime.wait_log("master: reaped generation=1 ");
        }
        let mut clear = Runtime::connect_to(shared);
        write!(
            clear,
            "GET /admin HTTP/1.1\r\nHost: localhost:{}\r\nConnection: close\r\n\r\n",
            mixed.port()
        )
        .unwrap();
        let mut wire = String::new();
        clear.read_to_string(&mut wire).unwrap();
        assert!(wire.starts_with("HTTP/1.1 404 "), "{wire}");
        let mut h2c = h2_client::H2Client::new(Runtime::connect_to(shared), false);
        h2c.request(1, "GET", "localhost", "/health");
        assert_eq!(h2c.body(1), b"public");
        h2c.request(3, "GET", "localhost", "/legacy");
        assert_eq!(h2c.body(3), b"legacy");
        drop(h2c);
        runtime.health(https);
        check_h2_tls_health(&runtime, https);
        // The updated site drops /admin.
        let mut admin = tls_client(&runtime);
        admin
            .write_all(b"GET /admin HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .unwrap();
        let head = read_head(&mut BufReader::new(admin));
        let status = if generation == 1 { 200 } else { 404 };
        assert!(head.starts_with(&format!("HTTP/1.1 {status} ")), "{head}");
        for (address, expected) in [(mixed, https), (shared, "edge")] {
            let mut client = connect(address, tls.clone());
            let id = get(&mut client, b"/health");
            assert_eq!(response(&mut client, id), expected.as_bytes());
            let id = get(&mut client, b"/admin");
            let admin = if address == mixed && generation == 1 {
                "secret"
            } else {
                ""
            };
            assert_eq!(response(&mut client, id), admin.as_bytes());
            let id = get(&mut client, b"/legacy");
            assert!(response(&mut client, id).is_empty());
        }
    }
    stop(&mut runtime);
}
