//! Exercise downstream and upstream extended CONNECT independently. All
//! certificates here are verified using a per-instance trust root.
use super::*;

fn helper() -> PathBuf {
    let helper = std::env::var_os("WS_CONNECT_BIN")
        .map(PathBuf::from)
        .unwrap_or_else(|| Path::new(env!("CARGO_MANIFEST_DIR")).join("target/ws-run/ws-connect"));
    assert!(
        helper.is_absolute() && helper.is_file(),
        "missing WebSocket client at {}",
        helper.display()
    );
    helper
}

fn server(version: &str, routes: &str) -> Runtime {
    configured(version, routes, "")
}

fn proxy(address: SocketAddr, ca: &Path, version: &str, paths: &[&str]) -> String {
    let mut routes = String::new();
    for path in paths {
        routes += &format!(
            "\n[[modules.http.routes]]\npath = '{path}'\nwebsocket = true\n\
             proxy_pass = 'wss://{address}'\nwebsocket_upstream_version = '{version}'\n\
             proxy_tls = {{ server_name = 'localhost', ca_file = {} }}\n",
            quoted_path(ca)
        );
    }
    routes
}

const ECHO: &str = "\n[[modules.http.routes]]\npath='/ws'\nwebsocket=true\n\
                     [[modules.http.routes]]\npath='/proxy'\nwebsocket=true\n";

#[test]
fn upgrade_and_h2_clients_use_verified_h2_and_h3_origins() {
    for (version, alpn) in [("v2", "h2"), ("v3", "h3")] {
        let mut origin = server(version, ECHO);
        let routes = proxy(
            origin.address,
            &origin.directory.0.join("cert.pem"),
            version,
            &["/ws", "/proxy"],
        );
        let mut front = server("v1", &routes);
        websocket::exercise_echo(BufReader::new(tls_client(&front)));
        origin.wait_log(&format!(
            "|uri=/ws|status=200|TLS|sni=localhost|alpn={alpn}|"
        ));
        stop(&mut front);
        let mut front = server("v2", &routes);
        websocket::exercise_h2(tls_client_with_alpn(&front, &[b"h2"]), true);
        origin.wait_log(&format!(
            "|uri=/proxy|status=200|TLS|sni=localhost|alpn={alpn}|"
        ));
        stop(&mut front);
        stop(&mut origin);
    }
}

fn mixed_sites(origin: &Runtime, version: &str, body: &str) -> Runtime {
    let directory = TempDirectory::new();
    certificates(&directory.0);
    let (tcp, udp) = reserve_tcp_udp();
    let address = tcp.local_addr().unwrap();
    let routes = proxy(
        origin.address,
        &origin.directory.0.join("cert.pem"),
        version,
        &["/ws", "/proxy"],
    );
    // Both sites proxy to the same endpoint with identical TLS policy.
    // Neither extended CONNECT nor its SETTINGS flag can rely on a global route.
    let config = sites::mixed_config(&directory.0, address)
        .replace("body = \"main\"", &format!("body = {body:?}"))
        + &routes.replace("modules.http.routes", "modules.http.sites.routes");
    fs::write(directory.0.join("https.toml"), config).unwrap();
    OpenOptions::new()
        .append(true)
        .open(directory.0.join("sites/api.toml"))
        .unwrap()
        .write_all(routes.replace("modules.http.routes", "routes").as_bytes())
        .unwrap();
    drop((tcp, udp));
    Runtime::launch(directory, address, &[])
}

#[test]
fn mixed_sites_advertise_extended_connect_and_isolate_multiplexed_origins() {
    for version in ["v2", "v3"] {
        let mut origin = server(version, ECHO);
        let mut front = mixed_sites(&origin, version, "ok\n");
        // Keep a live tunnel from the external site while the main site
        // opens two extended CONNECT streams on a negotiated H2 connection.
        let mut api = BufReader::new(tls_client_for(
            &front,
            "api.test",
            "api.pem",
            &[b"http/1.1"],
        ));
        let request = websocket::UPGRADE.replace("Host: localhost", "Host: api.test");
        api.get_mut().write_all(request.as_bytes()).unwrap();
        api.get_mut().flush().unwrap();
        websocket::switching(&mut api);
        websocket::exercise_h2(tls_client_with_alpn(&front, &[b"http/1.1", b"h2"]), true);
        close(&mut api);
        stop(&mut front);
        stop(&mut origin);
        assert_eq!(streams_per_connection(&origin), [1, 2], "{version}");
    }
}

fn exercise_http3(runtime: &mut Runtime) {
    let mut client = ManagedChild::spawn(
        &runtime.directory.0,
        "ws-connect",
        helper(),
        &[&runtime.address.to_string()],
    );
    assert!(client.wait().success(), "{}", client.logs());
    for path in ["/ws", "/proxy"] {
        runtime.wait_log(&format!(
            "|uri={path}|status=200|TLS|sni=localhost|alpn=h3|"
        ));
    }
}

#[test]
#[ignore = "build tests/common/websocket_connect.go with tools/http-load, or set WS_CONNECT_BIN"]
fn mixed_sites_accept_http3_extended_connect_without_global_websocket_routes() {
    let mut origin = server("v3", ECHO);
    let mut front = mixed_sites(&origin, "v3", "ok");
    exercise_http3(&mut front);
    stop(&mut front);
    stop(&mut origin);
    assert_eq!(streams_per_connection(&origin), [2]);
}

#[test]
#[ignore = "build tests/common/websocket_connect.go with tools/http-load, or set WS_CONNECT_BIN"]
fn http3_echo_and_verified_wss_proxy_share_the_connection_with_normal_requests() {
    for (version, alpn, status) in [
        ("v1", "http/1.1", 101),
        ("v2", "h2", 200),
        ("v3", "h3", 200),
    ] {
        let mut origin = server(version, ECHO);
        let routes = websocket::configure(proxy(
            origin.address,
            &origin.directory.0.join("cert.pem"),
            version,
            &["/proxy"],
        ));
        let mut runtime = server("v3", &routes);
        exercise_http3(&mut runtime);
        origin.wait_log(&format!(
            "|uri=/proxy|status={status}|TLS|sni=localhost|alpn={alpn}|"
        ));
        stop(&mut runtime);
        stop(&mut origin);
    }
}

fn upgrade(front: &Runtime, path: &str) -> BufReader<TlsClient> {
    let mut client = BufReader::new(tls_client(front));
    let request = websocket::UPGRADE.replace("/ws ", &format!("{path} "));
    client.get_mut().write_all(request.as_bytes()).unwrap();
    client.get_mut().flush().unwrap();
    client
}

// The origin's successful handshake and the proxy's edits each fit, but their
// combined field count overflows before the downstream switch can commit.
fn overflowing_handshake(version: &str, exercise: impl FnOnce(&Runtime)) {
    let fields = (0..33)
        .map(|i| format!("X-Tag-{i} = 'present'"))
        .collect::<Vec<_>>()
        .join(", ");
    let rules = format!("response_add_headers = {{ {fields} }}\n");
    let mut origin = server("v2", &(websocket::configure(String::new()) + &rules));
    let routes = proxy(
        origin.address,
        &origin.directory.0.join("cert.pem"),
        "v2",
        &["/ws"],
    );
    let mut front = server(version, &(routes + &rules));
    exercise(&front);
    origin.wait_log("|uri=/ws|status=200|");
    let events = front.wait_log("|uri=/ws|status=");
    assert!(events.contains("|uri=/ws|status=502|"), "{events}");
    stop(&mut front);
    stop(&mut origin);
}

#[test]
fn oversized_proxy_handshake_http1() {
    overflowing_handshake("v1", |front| {
        let head = read_head(&mut upgrade(front, "/ws")).to_ascii_lowercase();
        assert!(head.starts_with("http/1.1 502 "), "{head}");
        assert!(!head.contains("x-tag-"), "{head}");
        assert!(!head.contains("sec-websocket-accept:"));
    });
}

#[test]
fn oversized_proxy_handshake_http2() {
    overflowing_handshake("v2", |front| {
        let mut client = h2_client::H2Client::new(tls_client_with_alpn(front, &[b"h2"]), true);
        websocket::send_connect(&mut client, 1, "/ws", true);
        assert!(client.body(1).is_empty());
    });
}

#[cfg(feature = "quic-client")]
#[test]
fn oversized_proxy_handshake_http3() {
    use aeg_maia::net::tls::{ClientTlsPolicy, TlsContextManager};
    overflowing_handshake("v3", |front| {
        let auth = ClientTlsPolicy {
            ca_file: Some(front.directory.0.join("cert.pem").to_str().unwrap().into()),
            ..Default::default()
        };
        let tls = TlsContextManager::default()
            .client_quic(&auth, "localhost", b"h3")
            .unwrap();
        let mut client = quic_workers::connect(front.address, tls.client_config().clone());
        // Literal QPACK fields after static CONNECT, https, :authority and :path.
        let fields = b"\0\0\xcf\xd7\x50\x09localhost\x51\x03/ws\
                       \x27\x02:protocol\x09websocket\x27\x0esec-websocket-version\x0213";
        let mut request = vec![1];
        aeg_maia::net::quic::put(fields.len() as u64, &mut request);
        request.extend_from_slice(fields);
        let id = client.open(true).unwrap();
        assert_eq!(client.write(id, &request).unwrap(), request.len());
        assert!(quic_workers::response(&mut client, id).is_empty());
    });
}

#[test]
fn verified_upstreams_reject_wrong_ca_and_mismatched_alpn() {
    let unrelated = TempDirectory::new();
    certificates(&unrelated.0);
    for version in ["v1", "v2", "v3"] {
        let mut origin = server(version, ECHO);
        let (expected, ca) = if version == "v1" {
            // Same trusted identity, but the origin only offers http/1.1.
            ("v2", &origin.directory)
        } else {
            (version, &unrelated)
        };
        let routes = proxy(origin.address, &ca.0.join("cert.pem"), expected, &["/ws"]);
        let mut front = server("v1", &routes);
        let head = read_head(&mut upgrade(&front, "/ws"));
        assert!(head.starts_with("HTTP/1.1 502 "), "{version}: {head}");
        assert!(!origin.events().contains("|uri=/ws|"));
        stop(&mut front);
        stop(&mut origin);
    }
}

#[test]
#[ignore = "build tests/common/websocket_connect.go with tools/http-load, or set WS_CONNECT_BIN"]
fn independent_h3_origin_negotiates_protocol_pushes_data_and_can_refuse() {
    let directory = TempDirectory::new();
    certificates(&directory.0);
    let mut origin = ManagedChild::spawn(&directory.0, "ws-origin", helper(), &["--origin"]);
    let deadline = Instant::now() + WAIT;
    let address = loop {
        if let Ok(addr) = fs::read_to_string(directory.0.join("origin.addr")) {
            break addr.parse().unwrap();
        }
        origin.assert_running();
        assert!(Instant::now() < deadline, "{}", origin.logs());
        thread::sleep(Duration::from_millis(10));
    };
    let routes = proxy(
        address,
        &directory.0.join("cert.pem"),
        "v3",
        &["/ws", "/refused"],
    );
    let mut front = server("v1", &routes);
    let mut refused = upgrade(&front, "/refused");
    let head = read_head(&mut refused);
    assert!(
        head.starts_with("HTTP/1.1 403 "),
        "{head} {}",
        origin.logs()
    );
    assert!(
        head.to_ascii_lowercase()
            .contains("x-origin-connection: 1\r\n"),
        "{head}"
    );
    let mut body = [0; 6];
    refused.read_exact(&mut body).unwrap();
    assert_eq!(&body, b"denied");
    let open = || {
        let mut client = BufReader::new(tls_client(&front));
        websocket::start_proxy(client.get_mut());
        let fields = websocket::switching(&mut client);
        assert_eq!(fields["x-origin-connection"], "1");
        assert_eq!(fields["sec-websocket-protocol"], "chat.v2");
        assert_eq!(fields["set-cookie"], "room=1");
        assert_eq!(websocket::receive(&mut client, 1), b"ready");
        assert_eq!(websocket::receive(&mut client, 2), b"\x00\xff");
        client
    };
    let mut client = open();
    let mut others = (0..7).map(|_| open()).collect::<Vec<_>>();
    for (index, sibling) in others.iter_mut().enumerate() {
        websocket::send(sibling.get_mut(), 0x82, &vec![index as u8; 40000]);
    }
    for (index, sibling) in others.iter_mut().enumerate().rev() {
        assert!(websocket::receive(sibling, 2) == vec![index as u8; 40000]);
        close(sibling);
    }
    for value in 0..3 {
        let bytes = vec![value; 40000];
        websocket::send(client.get_mut(), 0x82, &bytes);
        assert!(websocket::receive(&mut client, 2) == bytes);
    }
    websocket::send(client.get_mut(), 0x89, b"ping");
    assert_eq!(websocket::receive(&mut client, 10), b"ping");
    close(&mut client);
    close(&mut open());
    origin.assert_running();
    stop(&mut front);
}

fn close(client: &mut BufReader<TlsClient>) {
    websocket::send(client.get_mut(), 0x88, &1000u16.to_be_bytes());
    assert_eq!(websocket::receive(client, 8), 1000u16.to_be_bytes());
    assert_eq!(client.read(&mut [0]).unwrap(), 0);
}

#[test]
fn concurrent_and_sequential_sessions_share_one_verified_connection_per_origin() {
    for version in ["v2", "v3"] {
        let mut origin = server(version, ECHO);
        let routes = proxy(
            origin.address,
            &origin.directory.0.join("cert.pem"),
            version,
            &["/ws", "/proxy"],
        );
        // Eight distinct QUIC window reservations would not fit this budget.
        let mut front = configured(
            "v1",
            &routes,
            "proxy_max_in_flight = 8\nmax_concurrent_streams = 8\nmax_buffer_bytes = 2097152",
        );
        // Establish separate downstream connections before sending any
        // request, then race the cold pool without waiting for the first 101.
        let mut clients = (0..8)
            .map(|_| BufReader::new(tls_client(&front)))
            .collect::<Vec<_>>();
        for client in &mut clients {
            client
                .get_mut()
                .write_all(websocket::UPGRADE.as_bytes())
                .unwrap();
            client.get_mut().flush().unwrap();
        }
        for client in &mut clients {
            websocket::switching(client);
        }
        // The FD is shared, but all eight in-flight permits are occupied.
        assert!(read_head(&mut upgrade(&front, "/ws")).starts_with("HTTP/1.1 503 "));
        // Aborting one upgraded downstream should cancel just its stream.
        drop(clients.pop());
        for (i, client) in clients.iter_mut().enumerate() {
            websocket::send(client.get_mut(), 0x82, &vec![i as u8; 40000]);
        }
        for (i, client) in clients.iter_mut().enumerate().rev() {
            assert!(websocket::receive(client, 2) == vec![i as u8; 40000]);
            close(client);
        }
        let mut later = upgrade(&front, "/proxy");
        websocket::switching(&mut later);
        websocket::send(later.get_mut(), 0x81, b"after idle");
        assert_eq!(websocket::receive(&mut later, 1), b"after idle");
        close(&mut later);
        stop(&mut front);
        stop(&mut origin);
        let peers = origin_peers(&origin);
        assert!(peers.len() >= 8, "{version} {}", origin.events());
        assert!(
            peers.iter().all(|peer| *peer == peers[0]),
            "{version} {peers:?}"
        );
    }
}

fn origin_peers(origin: &Runtime) -> Vec<SocketAddr> {
    origin
        .events()
        .lines()
        .filter(|row| {
            row.contains("|status=200|TLS|")
                && (row.contains("|uri=/ws|") || row.contains("|uri=/proxy|"))
        })
        .map(|row| {
            row.split_once("|peer=")
                .unwrap()
                .1
                .split('|')
                .next()
                .unwrap()
                .parse()
                .unwrap()
        })
        .collect()
}

fn streams_per_connection(origin: &Runtime) -> Vec<usize> {
    let mut counts = std::collections::BTreeMap::new();
    for peer in origin_peers(origin) {
        *counts.entry(peer).or_default() += 1;
    }
    let mut counts = counts.into_values().collect::<Vec<_>>();
    counts.sort_unstable();
    counts
}

#[test]
fn default_upstream_connection_carries_128_live_streams() {
    check_upstream_capacity("", 128);
}

#[test]
fn configured_upstream_connection_carries_256_live_streams() {
    check_upstream_capacity("max_concurrent_streams = 256", 256);
}

fn check_upstream_capacity(settings: &str, limit: u32) {
    for version in ["v2", "v3"] {
        let mut origin = configured(version, ECHO, settings);
        let routes = proxy(
            origin.address,
            &origin.directory.0.join("cert.pem"),
            version,
            &["/ws"],
        );
        let mut front = configured("v2", &routes, settings);
        // One downstream connection avoids a TLS handshake per tunnel.
        let mut client = h2_client::H2Client::preface(tls_client_with_alpn(&front, &[b"h2"]), true);
        let advertised = client.exchange_settings(&[]);
        assert!(
            advertised
                .chunks_exact(6)
                .any(|s| s[..2] == [0, 3] && s[2..] == limit.to_be_bytes())
        );
        for id in (1..2 * limit).step_by(2) {
            websocket::connect(&mut client, id, "/ws", true);
        }

        // The first downstream connection is full. Start a second one to
        // exercise the upstream limit while keeping all existing tunnels open.
        let mut extra = h2_client::H2Client::new(tls_client_with_alpn(&front, &[b"h2"]), true);
        websocket::connect(&mut extra, 1, "/ws", true);

        // Opening the new connection must leave both ends of the full
        // connection's stream range usable.
        let mut data = Vec::new();
        websocket::send(&mut data, 0x81, b"alive");
        for id in [1, 2 * limit - 1] {
            client.frame(0, 0, id, &data);
            websocket::expect_data(&mut client, id, b"\x81\x05alive");
        }
        extra.frame(0, 0, 1, &data);
        websocket::expect_data(&mut extra, 1, b"\x81\x05alive");
        drop((client, extra));
        stop(&mut front);
        stop(&mut origin);
        assert_eq!(
            streams_per_connection(&origin),
            [1, limit as usize],
            "{version}"
        );
    }
}

#[test]
fn proxy_and_origin_stream_limits_split_connections_then_reuse_released_slots() {
    let limit = "max_concurrent_streams = 2";
    for version in ["v2", "v3"] {
        for (local, remote) in [(limit, ""), ("", limit)] {
            let mut origin = configured(version, ECHO, remote);
            let routes = proxy(
                origin.address,
                &origin.directory.0.join("cert.pem"),
                version,
                &["/ws"],
            );
            let mut front = configured("v1", &routes, local);
            let open = || {
                let mut client = upgrade(&front, "/ws");
                websocket::switching(&mut client);
                client
            };
            let mut clients = [open(), open(), open(), open()];
            // Both upstream connections are full. Release just one stream
            // and exchange a frame on its sibling before opening another.
            close(&mut clients[0]);
            websocket::send(clients[1].get_mut(), 0x89, b"alive");
            assert_eq!(websocket::receive(&mut clients[1], 10), b"alive");
            clients[0] = open();
            for client in &mut clients {
                close(client);
            }
            stop(&mut front);
            stop(&mut origin);
            assert_eq!(
                streams_per_connection(&origin),
                [2, 3],
                "{version} local={local} remote={remote}"
            );
        }
    }
}

#[test]
fn upstream_limits_and_goaway_preserve_existing_tunnels() {
    for (version, settings) in [
        ("v2", "max_concurrent_streams = 1"),
        ("v3", "max_concurrent_streams = 1"),
        ("v2", "keep_alive_max_requests = 1"),
        ("v3", "keep_alive_max_requests = 1"),
    ] {
        let mut origin = configured(version, ECHO, settings);
        let routes = proxy(
            origin.address,
            &origin.directory.0.join("cert.pem"),
            version,
            &["/ws"],
        );
        let mut front = configured("v1", &routes, "proxy_max_in_flight = 2");
        let mut a = upgrade(&front, "/ws");
        websocket::switching(&mut a);
        let mut b = upgrade(&front, "/ws");
        websocket::switching(&mut b);
        assert!(read_head(&mut upgrade(&front, "/ws")).starts_with("HTTP/1.1 503 "));
        close(&mut b);
        websocket::send(a.get_mut(), 0x81, b"still here");
        assert_eq!(websocket::receive(&mut a, 1), b"still here");
        close(&mut a);
        stop(&mut front);
        stop(&mut origin);
        let peers = origin_peers(&origin);
        assert_eq!(peers.len(), 2, "{version} {settings} {peers:?}");
        assert_ne!(peers[0], peers[1], "{version} {settings}");
    }
}

#[test]
fn idle_policy_and_tls_trust_are_checked_before_sharing() {
    let unrelated = TempDirectory::new();
    certificates(&unrelated.0);
    for (version, settings) in [
        ("v2", "proxy_pool_max_idle = 0"),
        ("v3", "proxy_pool_idle_timeout_ms = 50"),
    ] {
        let mut origin = server(version, ECHO);
        let routes = proxy(
            origin.address,
            &origin.directory.0.join("cert.pem"),
            version,
            &["/ws"],
        ) + &proxy(
            origin.address,
            &unrelated.0.join("cert.pem"),
            version,
            &["/proxy"],
        );
        let mut front = configured("v1", &routes, settings);
        let mut a = upgrade(&front, "/ws");
        websocket::switching(&mut a);
        let mut b = upgrade(&front, "/ws");
        websocket::switching(&mut b);
        let mut private = BufReader::new(tls_client(&front));
        let request =
            websocket::UPGRADE.replace("\r\n\r\n", "\r\nAuthorization: Negotiate token\r\n\r\n");
        private.get_mut().write_all(request.as_bytes()).unwrap();
        private.get_mut().flush().unwrap();
        websocket::switching(&mut private);
        close(&mut private);
        let denied = read_head(&mut upgrade(&front, "/proxy"));
        assert!(denied.starts_with("HTTP/1.1 502 "), "{version} {denied}");
        close(&mut a);
        close(&mut b);
        thread::sleep(Duration::from_millis(150));
        let mut later = upgrade(&front, "/ws");
        websocket::switching(&mut later);
        close(&mut later);
        stop(&mut front);
        stop(&mut origin);
        let peers = origin_peers(&origin);
        assert_eq!(peers.len(), 4, "{version} {peers:?}");
        let unique = peers
            .iter()
            .copied()
            .collect::<std::collections::HashSet<_>>();
        assert_eq!(unique.len(), 3, "{version} {peers:?}");
    }
}
