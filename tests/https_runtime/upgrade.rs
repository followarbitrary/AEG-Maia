//! A separate Maia proxy opens verified HTTP/3 connections to the server being
//! upgraded. A local HTTP/1 origin lets the test hold both directions open.
use super::*;

fn client(server: &Runtime) -> Runtime {
    let mut routes = String::new();
    for (method, path) in [
        ("GET", "/revision"),
        ("GET", "/download"),
        ("POST", "/upload"),
    ] {
        routes += &format!(
            "\n[[modules.http.routes]]\nmethod = '{method}'\npath = '{path}'\n\
             proxy_http_version = 'v3'\nproxy_pass = 'https://{}'\n\
             proxy_tls = {{ server_name = 'localhost', ca_file = {} }}\n",
            server.address,
            quoted_path(&server.directory.0.join("cert.pem")),
        );
    }
    configured("v1", &routes, "max_body_bytes = 524288")
}

fn revision(client: &Runtime, expected: &str) {
    let mut stream = tls_client(client);
    stream
        .write_all(b"GET /revision HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .unwrap();
    stream.flush().unwrap();
    let mut response = String::new();
    stream.read_to_string(&mut response).unwrap();
    assert!(response.starts_with("HTTP/1.1 200 "), "{response}");
    assert!(
        response.ends_with(&format!("\r\n\r\n{expected}")),
        "{response}"
    );
}

#[test]
fn binary_upgrade_drained_quic_does_not_pin_udp_for_unrelated_https() {
    drained_quic(false);
}

#[test]
fn binary_upgrade_after_removing_one_listener_releases_both_drained_udp_sockets() {
    drained_quic(true);
}

fn drained_quic(remove_listener: bool) {
    let directory = TempDirectory::new();
    certificates(&directory.0);
    let (tcp, udp) = reserve_tcp_udp();
    let address = udp.local_addr().unwrap();
    let config = configuration(&directory.0, address, "first")
        .replace("version = \"v1\"", "versions = ['v1', 'v3']")
        .replace(
            "idle_timeout_ms = 5000",
            "idle_timeout_ms = 30000\nheader_timeout_ms = 30000\nmin_read_grace_ms = 30000",
        )
        .replace("drain_timeout_ms = 2000", "drain_timeout_ms = 0");
    let removed = if remove_listener {
        let (extra_tcp, extra_udp) = reserve_tcp_udp();
        let second = extra_udp.local_addr().unwrap();
        let initial = config.replace(
            &format!("listen = [\"{address}\"]"),
            &format!("listen = ['{address}', '{second}']"),
        );
        fs::write(directory.0.join("https.toml"), initial).unwrap();
        drop((extra_tcp, extra_udp));
        Some(second)
    } else {
        fs::write(directory.0.join("https.toml"), &config).unwrap();
        None
    };
    drop((tcp, udp));
    let mut server = Runtime::launch(directory, address, &[]);
    let mut old = tls_client(&server);
    old.write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n")
        .unwrap();
    old.flush().unwrap();

    if remove_listener {
        // One worker owned both addresses. It still has a TCP request but
        // neither address has ever had a QUIC flow to keep a relay alive.
        server.reload(&config);
        server.wait_log("master: quiesced generation=1 slot=0");
        server.health("first");
        // The old HTTPS connection keeps its worker alive. Only the upgrade
        // listener, two worker controls and the active relay should remain.
        let deadline = Instant::now() + Duration::from_secs(3);
        loop {
            let sockets = linux_fds::unix_socket_inodes(server.master.group, "0005");
            if sockets.len() == 4 {
                break;
            }
            assert!(Instant::now() < deadline, "master relay FDs: {sockets:?}");
            thread::sleep(Duration::from_millis(20));
        }
    }
    let next = upgrade_https(&server, &config);
    let mut previous = std::mem::replace(&mut server.master, next);
    server.wait_log(if remove_listener {
        "master: quiesced generation=2 slot=1"
    } else {
        "master: quiesced generation=1 slot=0"
    });
    stop(&mut server);
    previous.assert_running();
    let _rebound = std::net::UdpSocket::bind(address).expect("drained QUIC socket released");
    if let Some(second) = removed {
        std::net::UdpSocket::bind(second).expect("removed QUIC socket released");
    }
    old.write_all(b"\r\n").unwrap();
    old.flush().unwrap();
    let mut response = String::new();
    old.read_to_string(&mut response).unwrap();
    assert!(response.ends_with("\r\n\r\nfirst"), "{response}");
    assert!(previous.wait().success(), "{}", previous.logs());
}

#[test]
fn binary_upgrade_with_udp_only_keeps_http3_transfers() {
    handoff(false);
}

#[test]
fn binary_upgrade_with_shared_tcp_udp_port_keeps_http3_transfers() {
    handoff(true);
}

fn handoff(mixed: bool) {
    const PREFIX: usize = 4096;
    let directory = TempDirectory::new();
    certificates(&directory.0);
    let (tcp, udp) = reserve_tcp_udp();
    let address = udp.local_addr().unwrap();
    let spare = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let second = spare.local_addr().unwrap();
    let origin = TcpListener::bind("127.0.0.1:0").unwrap();
    origin.set_nonblocking(true).unwrap();
    let upstream = origin.local_addr().unwrap();
    let versions = if mixed {
        "versions = ['v1', 'v2', 'v3']"
    } else {
        "version = 'v3'"
    };
    let config = |dir: &Path, revision: &str| {
        let mut base = configuration(dir, address, revision);
        if mixed {
            // The first master owns two queues. The second must share them
            // between three workers and export both to the third (one worker).
            // Keep the same group even when the successor didn't reserve it.
            if revision == "old" {
                base = base.replace("[modules.http]", "[modules.http]\nhttp3_receive_queues = 2");
            } else if revision == "new" {
                base = base.replace("workers = 1", "workers = 3");
            }
        } else {
            // The old connection lives on listener index 1. A new worker
            // receiving it at index 0 must still use the original index.
            let next = revision == "new";
            let order = if next {
                [address, second]
            } else {
                [second, address]
            };
            base = base.replace(
                &format!("listen = [\"{address}\"]"),
                &format!("listen = ['{}', '{}']", order[0], order[1]),
            );
            if next {
                base = base.replace("workers = 1", "workers = 2");
            }
        }
        base.replace("version = \"v1\"", versions)
            // Each master starts at generation one and appends to the same log.
            .replace("{message}", &format!("{revision}|{{message}}"))
            .replace("drain_timeout_ms = 2000", "drain_timeout_ms = 10000")
            .replace(
                "idle_timeout_ms = 5000",
                "idle_timeout_ms = 15000\nmax_body_bytes = 524288",
            )
            + &format!(
                "
[[modules.http.routes]]
path = '/revision'
body = '{revision}'
[[modules.http.routes]]
path = '/download'
proxy_pass = '{upstream}'
[[modules.http.routes]]
path = '/upload'
method = 'POST'
proxy_pass = '{upstream}'
"
            )
    };
    fs::write(directory.0.join("https.toml"), config(&directory.0, "old")).unwrap();
    drop((tcp, udp, spare));
    let mut server = Runtime::launch(directory, address, &[]);
    let mut bridge = client(&server);
    revision(&bridge, "old");

    // Failed startup must not revoke the current worker's receive ownership.
    let candidate = config(&server.directory.0, "new");
    if mixed {
        let too_wide =
            candidate.replace("[modules.http]", "[modules.http]\nhttp3_receive_queues = 3");
        let mut failed = upgrade_https(&server, &too_wide);
        assert!(!failed.wait().success(), "{}", failed.logs());
        assert!(
            failed.logs().contains("requires a master restart"),
            "{}",
            failed.logs()
        );
        revision(&bridge, "old");
    }
    let timeout = candidate.replace("startup_timeout_ms = 3000", "startup_timeout_ms = 150")
        + "\n[modules.echo]\nlisten = []\nstartup_delay_ms = 1000\n";
    let mut failed = upgrade_https(&server, &timeout);
    assert!(!failed.wait().success(), "{}", failed.logs());
    assert!(
        server
            .events()
            .contains("rollback generation=1: startup timeout"),
        "{}",
        failed.logs()
    );
    revision(&bridge, "old");

    // Freeze both directions after the first bytes cross the QUIC connection.
    let mut download = BufReader::new(tls_client(&bridge));
    download
        .get_mut()
        .write_all(b"GET /download HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .unwrap();
    download.get_mut().flush().unwrap();
    let mut sender = accept_origin(&origin);
    assert!(read_head(&mut BufReader::new(&sender)).starts_with("GET /download "));
    let payload: Vec<_> = (0..131_087).map(|i| (i % 251) as u8).collect();
    write!(
        sender,
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n",
        payload.len()
    )
    .unwrap();
    sender.write_all(&payload[..PREFIX]).unwrap();
    assert!(read_head(&mut download).starts_with("HTTP/1.1 200 "));
    let mut received = vec![0; payload.len()];
    download.read_exact(&mut received[..PREFIX]).unwrap();

    let mut upload = tls_client(&bridge);
    write!(
        upload,
        "POST /upload HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\
         Connection: close\r\n\r\n{PREFIX:x}\r\n"
    )
    .unwrap();
    upload.write_all(&payload[..PREFIX]).unwrap();
    upload.write_all(b"\r\n").unwrap();
    upload.flush().unwrap();
    let mut receiver = BufReader::new(accept_origin(&origin));
    assert!(read_head(&mut receiver).starts_with("POST /upload "));
    let mut posted = vec![0; payload.len()];
    read_chunks(&mut receiver, &mut posted[..PREFIX]);

    // In mixed mode both streams cross two binary upgrades and a reload.
    let mut draining = Vec::new();
    let steps = if mixed {
        &["new", "third"][..]
    } else {
        &["new"][..]
    };
    let mut previous_owner = "old|master: quiesced generation=1 slot=0".to_owned();
    if !mixed {
        // A reload predating the upgrade leaves another local generation
        // draining. Its relay must also be exported to the next master.
        fs::write(
            server.directory.0.join("https.toml"),
            config(&server.directory.0, "before"),
        )
        .unwrap();
        server.master.signal(libc::SIGHUP);
        server.wait_log("before|master: quiesced generation=1 slot=0");
        let mut current = client(&server);
        revision(&current, "before");
        stop(&mut current);
        previous_owner = "before|master: quiesced generation=2 slot=1".to_owned();
    }
    for &name in steps {
        let next = upgrade_https(&server, &config(&server.directory.0, name));
        draining.push(std::mem::replace(&mut server.master, next));
        server.wait_log(&previous_owner);
        draining[0].assert_running();
        // Each probe starts a new QUIC connection, independent of any pool.
        let mut fresh = client(&server);
        revision(&fresh, name);
        if mixed {
            server.health(name);
        }
        stop(&mut fresh);
        previous_owner = format!("{name}|master: quiesced generation=1 slot=0");
    }
    if mixed {
        fs::write(
            server.directory.0.join("next.toml"),
            config(&server.directory.0, "reloaded"),
        )
        .unwrap();
        server.master.signal(libc::SIGHUP);
        server.wait_log("reloaded|master: active generation=2");
        let mut reloaded = client(&server);
        revision(&reloaded, "reloaded");
        stop(&mut reloaded);
    } else {
        // A graceful stop must keep the final reader alive for the original
        // master's QUIC streams, even when it has no streams of its own.
        let original = linux_fds::unix_socket_inodes(draining[0].group, "0005");
        let successor = server.master.group;
        let holds_relay = || {
            linux_fds::unix_socket_inodes(successor, "0005")
                .iter()
                .any(|inode| original.contains(inode))
        };
        assert!(holds_relay(), "missing inherited QUIC sender");
        server.master.signal(libc::SIGQUIT);
        server.wait_log(&previous_owner);
        // The worker still forwards both streams, but its master will
        // never pass this descriptor to another worker or successor.
        assert!(!holds_relay(), "stopping master retained QUIC sender");
    }

    // Both suffixes exceed the initial congestion window. In particular
    // response ACKs and upload data must still reach the old worker.
    write!(upload, "{:x}\r\n", payload.len() - PREFIX).unwrap();
    upload.write_all(&payload[PREFIX..]).unwrap();
    upload.write_all(b"\r\n0\r\n\r\n").unwrap();
    upload.flush().unwrap();
    read_chunks(&mut receiver, &mut posted[PREFIX..]);
    assert_eq!(read_head(&mut receiver), "0\r\n\r\n");
    assert!(posted == payload, "corrupted upload");
    receiver
        .get_mut()
        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
        .unwrap();
    let mut reply = String::new();
    upload.read_to_string(&mut reply).unwrap();
    assert!(reply.ends_with("\r\n\r\nok"), "{reply}");

    sender.write_all(&payload[PREFIX..]).unwrap();
    download.read_exact(&mut received[PREFIX..]).unwrap();
    assert!(received == payload, "corrupted download");
    server.wait_log("|uri=/upload|status=200|TLS|sni=localhost|alpn=h3|");
    server.wait_log("|uri=/download|status=200|TLS|sni=localhost|alpn=h3|");
    stop(&mut bridge);
    for mut previous in draining {
        assert!(previous.wait().success(), "{}", previous.logs());
    }
    if mixed {
        stop(&mut server);
    } else {
        assert!(server.master.wait().success(), "{}", server.master.logs());
    }
}
