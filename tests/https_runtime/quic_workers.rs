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

fn exercise_resize(initial: usize, minimum: usize) {
    let directory = TempDirectory::new();
    certificates(&directory.0);
    let mut roots = rustls::RootCertStore::empty();
    let pem = fs::read(directory.0.join("cert.pem")).unwrap();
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
    let tls = Arc::new(tls);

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
