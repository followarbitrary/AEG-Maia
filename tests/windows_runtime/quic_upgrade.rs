//! A separate Maia proxy acts as a verified HTTP/3 client. Its HTTP/1
//! downstream and the server's HTTP/1 origin let us pause a live QUIC stream.
use super::super::fetch;
use super::*;

fn reserve() -> (TcpListener, UdpSocket) {
    use std::io::ErrorKind::{AddrInUse, PermissionDenied};
    // Windows can allocate consecutive TCP ports inside an excluded UDP
    // range. WSAEACCES on the UDP bind means we need another candidate.
    for _ in 0..512 {
        let tcp = TcpListener::bind("127.0.0.1:0").unwrap();
        match UdpSocket::bind(tcp.local_addr().unwrap()) {
            Ok(udp) => return (tcp, udp),
            Err(e) if matches!(e.kind(), AddrInUse | PermissionDenied) => continue,
            Err(e) => panic!("reserve UDP: {e}"),
        }
    }
    panic!("could not reserve a shared TCP and UDP port after 512 attempts");
}

fn bridge(server: &Runtime, addr: SocketAddr) -> (Runtime, SocketAddr) {
    let mut proxy = Runtime::new();
    fs::copy(server.dir.join("cert.pem"), proxy.dir.join("ca.pem")).unwrap();
    let local = address();
    let mut config = format!(
        "[process]\nlisten=[]\nworkers=1\n[modules.http]\nlisten=['{local}']\nmax_body_bytes=524288\n"
    );
    for (method, path) in [("GET", "/health"), ("POST", "/transfer")] {
        config += &format!(
            "\n[[modules.http.routes]]\nmethod='{method}'\npath='{path}'\n\
             proxy_http_version='v3'\nproxy_pass='https://{addr}'\n\
             proxy_tls={{server_name='localhost', ca_file='ca.pem'}}\n"
        );
    }
    proxy.start(&config);
    (proxy, local)
}

fn read_head(reader: &mut impl BufRead) -> String {
    let mut head = String::new();
    while !head.ends_with("\r\n\r\n") {
        assert!(reader.read_line(&mut head).unwrap() > 0, "{head}");
        assert!(head.len() <= 16384);
    }
    head
}

fn verify_chunks(reader: &mut impl BufRead, mut expected: &[u8]) {
    while !expected.is_empty() {
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        let size = usize::from_str_radix(line.trim_end(), 16).unwrap();
        assert!((1..=expected.len()).contains(&size), "chunk size {size}");
        let mut chunk = vec![0; size + 2];
        reader.read_exact(&mut chunk).unwrap();
        assert!(chunk[..size] == expected[..size], "corrupted HTTP/3 upload");
        assert_eq!(&chunk[size..], b"\r\n");
        expected = &expected[size..];
    }
}

fn origin_stream(runtime: &Runtime, origin: &TcpListener) -> BufReader<TcpStream> {
    let mut stream = None;
    origin.set_nonblocking(true).unwrap();
    runtime.wait_for("HTTP/3 request at the origin", || match origin.accept() {
        Ok((socket, _)) => {
            stream = Some(socket);
            true
        }
        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => false,
        Err(e) => panic!("accept origin: {e}"),
    });
    let socket = stream.unwrap();
    socket.set_nonblocking(false).unwrap();
    socket.set_read_timeout(Some(TIMEOUT)).unwrap();
    socket.set_write_timeout(Some(TIMEOUT)).unwrap();
    BufReader::new(socket)
}

#[test]
fn shared_http3_survives_reader_failure_and_replacement() {
    let mut server = Runtime::new();
    certificates(&server);
    let (_, udp) = reserve();
    let addr = udp.local_addr().unwrap();
    drop(udp);
    server.start(
        &(config(addr, "v3", "ready")
            + r#"
[process.restart]
max_retries=1
window_ms=600000
[logging]
format="{message}|{uri}|{http_status}|{tls_alpn}|{slot}|{pid}|{peer_addr}"
"#),
    );

    // Match each completed request to its own access record, even when
    // the logger publishes that record after the response reaches us.
    let probe = |local| {
        const ACCESS: &str = "|/health|200|h3|";
        let count = server.logs().matches(ACCESS).count();
        assert_eq!(fetch(local, "/health"), "ready");
        let mut path = None;
        server.wait_for("HTTP/3 access record", || {
            path = server
                .logs()
                .lines()
                .filter_map(|line| line.split_once(ACCESS))
                .nth(count)
                .map(|(_, path)| path.to_owned());
            path.is_some()
        });
        path.unwrap()
    };
    // Each new bridge gets a fresh UDP source port. Keep the bridge to
    // slot 1 alive so subsequent requests use its pooled HTTP/3 connection.
    let path_to = |slot| {
        for _ in 0..48 {
            let (mut proxy, local) = bridge(&server, addr);
            let path = probe(local);
            if path.starts_with(&format!("{slot}|")) {
                return (proxy, local, path);
            }
            proxy.stop();
        }
        panic!("no HTTP/3 request reached slot {slot}\n{}", server.logs());
    };
    let (mut survivor, local, path) = path_to(1);
    let crash_reader = || {
        let (mut reader, _, served) = path_to(0);
        reader.stop();
        let pid = served.split('|').nth(1).unwrap().parse().unwrap();
        server.wait_log(&format!("master: spawned generation=1 slot=0 pid={pid} "));
        assert_eq!(probe(local), path);
        super::super::windows::crash_worker(pid);
    };
    crash_reader();
    server.wait_for("replacement reader", || {
        server
            .logs()
            .matches("master: spawned generation=1 slot=0 ")
            .count()
            == 2
    });
    // Require the replacement to serve a real request, then exhaust its
    // restart budget. The survivor must read without racing a retry timer.
    crash_reader();
    server.wait_log("master: restart limit exhausted slot=0 generation=1");
    assert_eq!(probe(local), path);
    survivor.stop();
    server.stop();
}

#[test]
fn binary_upgrade_with_udp_only_keeps_http3_transfer() {
    handoff(false);
}

#[test]
fn binary_upgrade_with_shared_tcp_udp_port_keeps_http3_transfer() {
    handoff(true);
}

#[test]
fn binary_upgrade_drained_quic_releases_socket_while_https_is_busy() {
    drained_quic(false);
}

#[test]
fn binary_upgrade_releases_removed_udp_while_earlier_generation_still_serves_https() {
    drained_quic(true);
}

fn drained_quic(remove_udp: bool) {
    let mut server = Runtime::new();
    let roots = certificates(&server);
    let (tcp, udp) = reserve();
    let addr = udp.local_addr().unwrap();
    // The test deliberately stalls an incomplete HTTPS header. On busy hosts
    // the upgrade can exceed the default two-second minimum read rate grace.
    let mut config = config(addr, "v1", "old")
        .replace("workers = 2", "workers = 1")
        .replace("drain_timeout_ms = 3000", "drain_timeout_ms = 0")
        .replace(
            "version = \"v1\"",
            "versions = ['v1','v3']\nheader_timeout_ms = 30000\nmin_read_bytes_per_sec = 0",
        );
    drop((tcp, udp));
    server.start(&config);
    // Hold the first request open on a worker which also owns the UDP socket.
    let mut tls = client(addr, roots);
    tls.write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n")
        .unwrap();
    tls.flush().unwrap();
    let generation = if remove_udp {
        // G2 is the final reader on the removed address. G1 is still in its
        // peer directory but has no QUIC streams for G2 to serve.
        server.reload(&config);
        server.wait_log("master: quiesced generation=1");
        config = config.replace("versions = ['v1','v3']", "version = 'v1'");
        server.reload(&config);
        server.wait_log("master: quiesced generation=2");
        3
    } else {
        1
    };
    server.write(&config.replace("old", "new"));
    let mut old = server.upgrade("second");
    server.wait_log(&format!("master: quiesced generation={generation}"));
    server.wait_for("successor activation", || {
        server.logs().matches("master: active generation=1").count() == 2
    });
    server.stop();
    old.assert_running();
    // Quiesced acknowledges entry into drain, before the final cleanup tick.
    server.wait_for("drained QUIC socket released", || {
        old.assert_running();
        match UdpSocket::bind(addr) {
            Ok(_) => true,
            Err(error) if error.kind() == std::io::ErrorKind::AddrInUse => false,
            Err(error) => panic!("rebind {addr}: {error}"),
        }
    });
    tls.write_all(b"\r\n").unwrap();
    tls.flush().unwrap();
    let mut reply = String::new();
    tls.read_to_string(&mut reply).unwrap();
    assert!(reply.ends_with("\r\n\r\nold"), "{reply}");
    old.wait();
}

fn handoff(mixed: bool) {
    const PREFIX: usize = 4096;
    let mut server = Runtime::new();
    let roots = certificates(&server);
    let (tcp, udp) = reserve();
    let addr = udp.local_addr().unwrap();
    let origin = TcpListener::bind("127.0.0.1:0").unwrap();
    let upstream = origin.local_addr().unwrap();
    let spare = UdpSocket::bind("127.0.0.1:0").unwrap();
    let second = spare.local_addr().unwrap();
    let configuration = |revision: &str| {
        let versions = if mixed {
            "versions=['v1','v3']"
        } else {
            "version='v3'"
        };
        // The relay must use the old listener index even after reordering
        // and redistributing UDP listeners across the successor's workers.
        let (workers, listen) = if mixed {
            (1, format!("'{addr}'"))
        } else if revision == "next" {
            (2, format!("'{addr}','{second}'"))
        } else {
            (1, format!("'{second}','{addr}'"))
        };
        format!(
            r#"
[process]
workers={workers}
listen=[]
drain_timeout_ms=15000
[logging]
format="{revision}|{{message}}|{{uri}}|{{http_status}}|{{tls_alpn}}|"
[modules.http]
{versions}
listen=[{listen}]
max_body_bytes=524288
[modules.http.tls]
certificate='cert.pem'
private_key='key.pem'
[[modules.http.routes]]
path='/health'
body='{revision}'
[[modules.http.routes]]
method='POST'
path='/transfer'
proxy_pass='{upstream}'
"#
        )
    };
    drop((tcp, udp, spare));
    server.start(&configuration("old"));
    let (mut proxy, local) = bridge(&server, addr);
    assert_eq!(fetch(local, "/health"), "old");
    let payload: Vec<_> = (0..131_087).map(|i| (i % 251) as u8).collect();
    let mut downstream = BufReader::new(connect(local));
    write!(
        downstream.get_mut(),
        "POST /transfer HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\
         Connection: close\r\n\r\n{PREFIX:x}\r\n"
    )
    .unwrap();
    downstream.get_mut().write_all(&payload[..PREFIX]).unwrap();
    downstream.get_mut().write_all(b"\r\n").unwrap();
    let mut peer = origin_stream(&server, &origin);
    let request = read_head(&mut peer);
    assert!(request.starts_with("POST /transfer "), "{request}");
    verify_chunks(&mut peer, &payload[..PREFIX]);

    let mut draining = Vec::new();
    let steps: &[(&str, &str)] = if mixed {
        &[
            ("next", "old|master: quiesced generation=1"),
            ("third", "next|master: quiesced generation=1"),
        ]
    } else {
        // A local worker was already draining before the first binary handoff.
        server.reload(&configuration("before"));
        server.wait_log("before|master: quiesced generation=1");
        &[("next", "before|master: quiesced generation=2")]
    };
    for &(revision, previous) in steps {
        server.write(&configuration(revision));
        draining.push(if revision == "next" {
            server.upgrade_http(revision)
        } else {
            server.upgrade(revision)
        });
        server.wait_log(previous);
        server.wait_log(&format!("{revision}|master: active generation=1"));
        draining[0].assert_running();
        let (mut fresh, listener) = bridge(&server, addr);
        assert_eq!(fetch(listener, "/health"), revision);
        fresh.stop();
        if mixed {
            let mut tls = client(addr, roots.clone());
            tls.write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                .unwrap();
            tls.flush().unwrap();
            let mut response = String::new();
            tls.read_to_string(&mut response).unwrap();
            assert!(
                response.ends_with(&format!("\r\n\r\n{revision}")),
                "{response}"
            );
        }
    }
    if mixed {
        server.reload(&configuration("after"));
        server.wait_log("after|master: quiesced generation=1");
    } else {
        // The final reader must continue forwarding during graceful stop.
        server.control("stop");
        server.wait_log("next|master: quiesced generation=1 slot=0");
    }

    // The suffix exceeds the congestion window, so both data and ACKs have
    // to reach the original worker after it has relinquished the UDP socket.
    write!(downstream.get_mut(), "{:x}\r\n", payload.len() - PREFIX).unwrap();
    downstream.get_mut().write_all(&payload[PREFIX..]).unwrap();
    downstream.get_mut().write_all(b"\r\n0\r\n\r\n").unwrap();
    verify_chunks(&mut peer, &payload[PREFIX..]);
    assert_eq!(read_head(&mut peer), "0\r\n\r\n");
    write!(
        peer.get_mut(),
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n",
        payload.len()
    )
    .unwrap();
    peer.get_mut().write_all(&payload).unwrap();
    let response = read_head(&mut downstream);
    assert!(response.starts_with("HTTP/1.1 200 "), "{response}");
    let mut received = vec![0; payload.len()];
    downstream.read_exact(&mut received).unwrap();
    assert!(received == payload, "corrupted HTTP/3 download");
    server.wait_log("|/transfer|200|h3|");
    proxy.stop();
    for master in draining {
        master.wait();
    }
    if mixed {
        server.stop();
    } else {
        server.wait_exit();
    }
}
