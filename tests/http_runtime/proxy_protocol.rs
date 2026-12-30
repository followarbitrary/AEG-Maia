//! Wire tests against the assembled worker. Build the prefixes independently
//! of the implementation, including ports and lengths in network byte order.
use super::*;

pub(super) const V1: &[u8] = b"PROXY TCP4 192.0.2.7 198.51.100.9 12345 443\r\n";
pub(super) const V2: &[u8] =
    b"\r\n\r\n\0\r\nQUIT\n\x21\x11\0\x0c\xc0\0\x02\x07\xc6\x33\x64\x09\x30\x39\x01\xbb";
const GET: &str = "GET / HTTP/1.1\r\nHost: edge.test\r\n\r\n";

pub(super) fn enabled(text: &str) -> String {
    let (before, rest) = text.split_once("listen = [").unwrap();
    let (address, after) = rest.split_once(']').unwrap();
    format!("{before}listen = [{{ address = {address}, proxy_protocol = true }}]{after}")
        .replace(
            "|END\"",
            "|client={client_ip}|remote={remote_addr}|peer={peer_addr}|port={remote_port}|server={server_addr}|local_port={server_port}|END\"",
        )
}

fn send(client: &mut Client, prefix: &[u8], request: &str) {
    client
        .0
        .get_mut()
        .write_all(&[prefix, request.as_bytes()].concat())
        .unwrap();
}

fn check_addresses(
    runtime: &mut Runtime,
    reply: Response,
    ip: &str,
    peer: SocketAddr,
    local: SocketAddr,
) {
    assert_eq!(reply.status, 200);
    let id = reply.header("x-request-id");
    let pattern = format!(
        "|client={ip}|remote={ip}|peer={peer}|port={}|server={}|local_port={}|",
        peer.port(),
        local.ip(),
        local.port()
    );
    let log = runtime.wait_log(id);
    assert!(
        log.lines()
            .any(|line| line.contains(id) && line.contains(&pattern)),
        "missing {pattern} for {id} in {log}"
    );
}

#[test]
fn fragmented_prefix_preserves_the_pipeline_and_replaces_both_endpoints() {
    // The physical peer is trusted for XFF but neither advertised source is.
    let mut runtime = Runtime::start_configured("pp-fragments", "ok", &["edge.test"], |text| {
        enabled(&text).replace("max_connections = 128", "trusted_proxies = ['127.0.0.1']")
    });
    let v6 = b"\r\n\r\n\0\r\nQUIT\n\x21\x21\0\x2a\
               \x20\x01\x0d\xb8\0\0\0\0\0\0\0\0\0\0\0\x01\
               \x20\x01\x0d\xb8\0\0\0\0\0\0\0\0\0\0\0\x02\
               \x30\x39\x01\xbb\xe0\0\x03abc";
    for (prefix, split, peer, local) in [
        (V1, V1.len() - 1, "192.0.2.7:12345", "198.51.100.9:443"),
        (
            v6.as_slice(),
            13,
            "[2001:db8::1]:12345",
            "[2001:db8::2]:443",
        ),
    ] {
        let mut client = runtime.connect();
        client.0.get_mut().write_all(&prefix[..split]).unwrap();
        client.assert_no_response_yet();
        send(
            &mut client,
            &prefix[split..],
            &format!(
                "GET /health HTTP/1.1\r\nHost: edge.test\r\nX-Forwarded-For: 203.0.113.4\r\n\r\n{GET}"
            ),
        );
        let source: SocketAddr = peer.parse().unwrap();
        for body in [b"ok\n".as_slice(), b"ok"] {
            let reply = client.response(false);
            assert_eq!(reply.body, body);
            check_addresses(
                &mut runtime,
                reply,
                &source.ip().to_string(),
                source,
                local.parse().unwrap(),
            );
        }
    }
    runtime.stop();
}

#[test]
fn required_prefix_rejects_missing_or_invalid_input_and_falls_back_for_unknown_and_local() {
    let mut runtime =
        Runtime::start_configured("pp-required", "ok", &["edge.test"], |text| enabled(&text));
    for prefix in [
        b"".as_slice(),
        b"PROXY TCP4 bad 192.0.2.1 80 80\r\n",
        b"\r\n\r\n\0\r\nQUIT\n\x21\x11\0\0",
    ] {
        let mut client = runtime.connect();
        send(&mut client, prefix, GET);
        client.assert_closed();
    }
    for prefix in [
        b"PROXY UNKNOWN\r\n".as_slice(),
        b"\r\n\r\n\0\r\nQUIT\n\x20\0\0\0",
    ] {
        let mut client = runtime.connect();
        let peer = client.0.get_ref().local_addr().unwrap();
        let local = runtime.address;
        send(&mut client, prefix, GET);
        check_addresses(
            &mut runtime,
            client.response(false),
            "127.0.0.1",
            peer,
            local,
        );
    }
    runtime.stop();
}

#[test]
fn partial_prefix_expires_three_seconds_after_accept_even_with_more_input() {
    let mut runtime = Runtime::start_configured("pp-timeout", "ok", &["edge.test"], |text| {
        enabled(&text).replace("max_connections = 128", "max_connections = 1")
    });
    let start = Instant::now();
    let mut client = runtime.connect();
    client.send("PROX");
    client.assert_no_response_yet();
    thread::sleep(Duration::from_millis(1800));
    client.send("Y TCP4 192.0.2.7 ");
    client.assert_no_response_yet();
    // The fixture's two-second read timeout expires before a new three-second
    // deadline from the second fragment. No HTTP error should precede EOF.
    client.assert_closed();
    assert!(start.elapsed() >= Duration::from_millis(2750));
    let mut next = runtime.connect();
    send(&mut next, V2, GET);
    assert_eq!(next.response(false).status, 200);
    drop(next);
    runtime.stop();
}

#[test]
fn forwarded_ip_and_connection_limits_use_the_advertised_source() {
    let mut runtime = Runtime::start_configured("pp-quota", "ok", &["edge.test"], |text| {
        enabled(&text).replace(
            "max_connections = 128",
            "max_connections_per_ip = 1\ntrusted_proxies = ['192.0.2.7']",
        )
    });
    let mut held = runtime.connect();
    send(
        &mut held,
        b"PROXY TCP4 203.0.113.1 198.51.100.9 5000 80\r\n",
        GET,
    );
    assert_eq!(held.response(false).status, 200);
    let mut excess = runtime.connect();
    send(
        &mut excess,
        b"PROXY TCP4 203.0.113.1 198.51.100.9 5001 80\r\n",
        GET,
    );
    excess.assert_closed();

    // XFF trust is based on 192.0.2.7, not the loopback transport. An idle
    // socket keeps its advertised port as the effective IP changes per head.
    let mut proxy = runtime.connect();
    proxy.0.get_mut().write_all(V2).unwrap();
    for ip in ["203.0.113.2", "203.0.113.3", "203.0.113.1"] {
        proxy.send(&format!(
            "GET / HTTP/1.1\r\nHost: edge.test\r\nX-Forwarded-For: {ip}\r\n\r\n"
        ));
        let reply = proxy.response(false);
        if ip == "203.0.113.1" {
            assert_eq!(reply.status, 503);
        } else {
            check_addresses(
                &mut runtime,
                reply,
                ip,
                "192.0.2.7:12345".parse().unwrap(),
                "198.51.100.9:443".parse().unwrap(),
            );
        }
    }
    drop((held, proxy));
    runtime.stop();
}

#[test]
fn one_site_enables_the_prefix_before_host_and_http_version_selection() {
    let mut runtime = Runtime::start_configured("pp-sites", "", &["*"], |text| {
        let (settings, _) = text.split_once("[[modules.http.routes]]").unwrap();
        settings.replace("version = \"v1\"", "versions = ['v1', 'v2']")
            + r#"
[[modules.http.sites]]
server_names = ["one.test"]
proxy_protocol = true
[[modules.http.sites.routes]]
body = "first"
[[modules.http.sites]]
server_names = ["two.test"]
[[modules.http.sites.routes]]
body = "second"
"#
    });
    let mut raw = runtime.connect();
    raw.send("GET / HTTP/1.1\r\nHost: two.test\r\n\r\n");
    raw.assert_closed();
    let mut http1 = runtime.connect();
    send(&mut http1, V1, "GET / HTTP/1.1\r\nHost: two.test\r\n\r\n");
    assert_eq!(http1.response(false).body, b"second");
    let mut stream = runtime.connect().0.into_inner();
    stream.write_all(V2).unwrap();
    let mut h2 = h2_client::H2Client::new(stream, false);
    for (id, host, body) in [(1, "one.test", "first"), (3, "two.test", "second")] {
        h2.request(id, "GET", host, "/");
        assert_eq!(h2.body(id), body.as_bytes());
    }
    drop((http1, h2));
    runtime.stop();
}

fn with_origin(receive: bool, trusted: &[&str]) -> (Runtime, TcpListener) {
    let origin = TcpListener::bind("127.0.0.1:0").unwrap();
    origin.set_nonblocking(true).unwrap();
    let address = origin.local_addr().unwrap();
    let runtime = Runtime::start_configured("pp-send", "ok", &["edge.test"], |text| {
        let mut config = if receive { enabled(&text) } else { text };
        config = config.replace(
            "max_connections = 128",
            &format!("max_connections = 128\ntrusted_proxies = {trusted:?}"),
        );
        config.push_str(&format!(
            r#"
[modules.http.upstreams.named]
backends = [{{ address = "{address}" }}]
send_proxy_protocol = "auto"
[[modules.http.routes]]
path = "/auto"
proxy_upstream = "named"
"#
        ));
        for version in ["v1", "v2", "off"] {
            config.push_str(&format!(
                r#"
[[modules.http.routes]]
path = "/{version}"
proxy_pass = "{address}"
send_proxy_protocol = "{version}"
"#
            ));
        }
        config
    });
    (runtime, origin)
}

fn dispatch(client: &mut Client, prefix: &[u8], mode: &str) {
    send(
        client,
        prefix,
        &format!("GET /{mode} HTTP/1.1\r\nHost: edge.test\r\n\r\n"),
    );
}

fn reply(origin: &mut Client, client: &mut Client, mode: &str, expected: &[u8], ip: &str) {
    let mut prefix = vec![0; expected.len()];
    origin.0.read_exact(&mut prefix).unwrap();
    assert_eq!(prefix, expected);
    let authority = origin.0.get_ref().local_addr().unwrap().to_string();
    let fields = read_upstream_request(origin, &format!("GET /{mode}"), &authority);
    assert_eq!(fields["x-forwarded-for"], ip);
    origin.send("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok");
    assert_eq!(client.response(false).body, b"ok");
}

#[test]
fn outgoing_prefix_tracks_the_version_and_supports_explicit_conversion() {
    let (mut runtime, origin) = with_origin(true, &[]);
    for (input, mode, expected) in [
        (V1, "auto", V1),
        (V2, "auto", V2),
        (V1, "v2", V2),
        (V2, "v1", V1),
        (V2, "off", b"".as_slice()),
    ] {
        let mut client = runtime.connect();
        dispatch(&mut client, input, mode);
        reply(
            &mut accept_upstream(&origin),
            &mut client,
            mode,
            expected,
            "192.0.2.7",
        );
    }
    runtime.stop();
}

#[test]
fn forwarded_clients_change_per_request_without_rewriting_the_connection_prefix() {
    let (mut runtime, origin) = with_origin(true, &["192.0.2.7"]);
    let mut client = runtime.connect();
    let request = |client: &mut Client, prefix: &[u8], ip: &str| {
        send(
            client,
            prefix,
            &format!("GET /auto HTTP/1.1\r\nHost: edge.test\r\nX-Forwarded-For: {ip}\r\n\r\n"),
        );
    };
    request(&mut client, V2, "203.0.113.10");
    let mut upstream = accept_upstream(&origin);
    reply(&mut upstream, &mut client, "auto", V2, "203.0.113.10");
    request(&mut client, b"", "203.0.113.11");
    reply(&mut upstream, &mut client, "auto", b"", "203.0.113.11");
    drop((client, upstream));
    runtime.stop();
}

#[test]
fn direct_clients_send_the_actual_tcp_tuple_with_auto_defaulting_to_v2() {
    let (mut runtime, origin) = with_origin(false, &[]);
    for mode in ["auto", "v1", "v2"] {
        let mut client = runtime.connect();
        let peer = client.0.get_ref().local_addr().unwrap().port();
        let local = runtime.address.port();
        let expected = if mode == "v1" {
            format!("PROXY TCP4 127.0.0.1 127.0.0.1 {peer} {local}\r\n").into_bytes()
        } else {
            let mut header = b"\r\n\r\n\0\r\nQUIT\n\x21\x11\0\x0c\x7f\0\0\x01\x7f\0\0\x01".to_vec();
            header.extend_from_slice(&peer.to_be_bytes());
            header.extend_from_slice(&local.to_be_bytes());
            header
        };
        dispatch(&mut client, b"", mode);
        reply(
            &mut accept_upstream(&origin),
            &mut client,
            mode,
            &expected,
            "127.0.0.1",
        );
    }
    runtime.stop();
}

#[test]
fn upstream_reuse_requires_the_same_downstream_connection_even_for_equal_tuples() {
    let (mut runtime, origin) = with_origin(true, &[]);
    let mut first = runtime.connect();
    dispatch(&mut first, V1, "auto");
    let mut a = accept_upstream(&origin);
    reply(&mut a, &mut first, "auto", V1, "192.0.2.7");
    let mut second = runtime.connect();
    dispatch(&mut second, V1, "auto");
    let mut b = accept_upstream(&origin);
    reply(&mut b, &mut second, "auto", V1, "192.0.2.7");
    for (mut client, mut peer) in [(first, a), (second, b)] {
        dispatch(&mut client, b"", "auto");
        reply(&mut peer, &mut client, "auto", b"", "192.0.2.7");
    }
    assert_eq!(
        origin.accept().unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    runtime.stop();
}

#[test]
fn http2_origin_multiplexes_only_streams_of_the_same_downstream() {
    let h2 = |text: &str| {
        enabled(text).replace(
            "proxy_protocol = true",
            "proxy_protocol = true, versions = ['v2']",
        )
    };
    let mut origin = Runtime::start_configured("pp-h2-origin", "origin", &["*"], |text| {
        h2(&text).replace("max_connections = 128", "max_connections_per_ip = 1")
    });
    let mut front = Runtime::start_configured("pp-h2-front", "", &["edge.test"], |text| {
        let (settings, _) = text.split_once("[[modules.http.routes]]").unwrap();
        let mut config = h2(settings)
            + &format!(
                "\n[modules.http.upstreams.backend]\nbackends = [{{address='{}'}}]\nsend_proxy_protocol = 'auto'\n",
                origin.address
            );
        for method in ["GET", "POST"] {
            config += &format!(
                "\n[[modules.http.routes]]\nmatch_type='prefix'\npath='/'\nmethod='{method}'\n\
                 proxy_http_version='v2'\nproxy_upstream='backend'\n"
            );
        }
        config
    });
    let connect = |prefix: &[u8]| {
        let mut stream = front.connect().0.into_inner();
        stream.write_all(prefix).unwrap();
        h2_client::H2Client::new(stream, false)
    };
    // The origin's per-IP cap makes the GET depend on sharing the first
    // transport with the unfinished POST. Keep that connection busy while
    // another downstream sends a request to the same backend.
    let mut first = connect(V1);
    first.request(1, "POST", "edge.test", "/submit");
    first.frame(0, 0, 1, b"part");
    first.request(3, "GET", "edge.test", "/health");
    assert_eq!(first.body(3), b"ok\n");
    let mut second = connect(b"PROXY TCP4 192.0.2.8 198.51.100.9 12346 443\r\n");
    second.request(1, "GET", "edge.test", "/");
    assert_eq!(second.body(1), b"origin");
    first.frame(0, 1, 1, b"done");
    assert_eq!(first.body(1), b"accepted");
    for (path, peer) in [
        ("/health", "192.0.2.7:12345"),
        ("/submit", "192.0.2.7:12345"),
        ("/", "192.0.2.8:12346"),
    ] {
        let marker = format!("|path={path}|");
        let log = origin.wait_log(&marker);
        assert!(
            log.lines()
                .any(|line| line.contains(&marker) && line.contains(&format!("|peer={peer}|"))),
            "{log}"
        );
    }
    drop((first, second));
    front.stop();
    origin.stop();
}
