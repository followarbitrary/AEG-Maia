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
    let directory = TempDirectory::new();
    certificates(&directory.0);
    let (address, reservation): (_, std::os::fd::OwnedFd) = if version == "v3" {
        let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        (socket.local_addr().unwrap(), socket.into())
    } else {
        let socket = TcpListener::bind("127.0.0.1:0").unwrap();
        (socket.local_addr().unwrap(), socket.into())
    };
    let body = if version == "v2" { "ok\n" } else { "ok" };
    let config = configuration(&directory.0, address, body)
        .replace("version = \"v1\"", &format!("version = \"{version}\""))
        .replace("handshake_timeout_ms = 500", "handshake_timeout_ms = 5000")
        + routes;
    fs::write(directory.0.join("https.toml"), config).unwrap();
    drop(reservation);
    let master = ManagedChild::spawn(
        &directory.0,
        "master",
        binary(),
        &["run", "-c", "https.toml"],
    );
    let mut runtime = Runtime {
        master,
        directory,
        address,
    };
    runtime.wait_log("|master: active generation=1|");
    runtime
}

fn stop(server: &mut Runtime) {
    server.master.signal(libc::SIGQUIT);
    assert!(server.master.wait().success());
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
    let mut body = [0; 6];
    refused.read_exact(&mut body).unwrap();
    assert_eq!(&body, b"denied");
    let mut client = BufReader::new(tls_client(&front));
    websocket::start_proxy(client.get_mut());
    let fields = websocket::switching(&mut client);
    assert_eq!(fields["sec-websocket-protocol"], "chat.v2");
    assert_eq!(fields["set-cookie"], "room=1");
    assert_eq!(websocket::receive(&mut client, 1), b"ready");
    assert_eq!(websocket::receive(&mut client, 2), b"\x00\xff");
    for value in 0..3 {
        let bytes = vec![value; 40000];
        websocket::send(client.get_mut(), 0x82, &bytes);
        assert!(websocket::receive(&mut client, 2) == bytes);
    }
    websocket::send(client.get_mut(), 0x89, b"ping");
    assert_eq!(websocket::receive(&mut client, 10), b"ping");
    websocket::send(client.get_mut(), 0x88, &1000u16.to_be_bytes());
    assert_eq!(websocket::receive(&mut client, 8), 1000u16.to_be_bytes());
    assert_eq!(client.read(&mut [0]).unwrap(), 0);
    origin.assert_running();
    stop(&mut front);
}
