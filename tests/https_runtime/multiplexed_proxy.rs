//! Ordinary reverse proxy streams use request DATA and END_STREAM/FIN on
//! origins that need not advertise extended CONNECT.
use super::*;

fn target(origin: SocketAddr, directory: &Path) -> String {
    format!(
        "proxy_pass = 'https://{origin}'\nproxy_tls = {{ server_name = 'localhost', ca_file = {} }}",
        quoted_path(&directory.join("cert.pem"))
    )
}

fn routes(version: &str, destination: &str, paths: &[(&str, &str)]) -> String {
    let mut routes = String::new();
    for (method, path) in paths {
        routes += &format!(
            "\n[[modules.http.routes]]\nmethod = '{method}'\npath = '{path}'\n\
             proxy_http_version = '{version}'\n{destination}\n"
        );
    }
    routes
}

#[test]
fn named_upstream_applies_authority_and_header_rules_per_route() {
    let sink = TcpListener::bind("127.0.0.1:0").unwrap();
    sink.set_nonblocking(true).unwrap();
    let paths = [("GET", "/custom"), ("GET", "/default")];
    for version in ["v1", "v2", "v3"] {
        // The second hop exposes the received Host or :authority in a trusted
        // X-Forwarded-Host and lets us inspect duplicate fields on one wire.
        let mut origin = configured(
            version,
            &routes(
                "v1",
                &format!("proxy_pass = '{}'", sink.local_addr().unwrap()),
                &paths,
            ),
            "allowed_hosts = ['127.0.0.1', 'virtual.test:8443']",
        );
        let address = origin.address.to_string();
        let group = format!(
            "\n[modules.http.upstreams.api]\nbackends = [{{ address = 'https://{address}' }}]\n\
             tls = {{ server_name = 'localhost', ca_file = {} }}\n",
            quoted_path(&origin.directory.0.join("cert.pem")),
        );
        let destination = "proxy_upstream = 'api'";
        let config = group
            + &routes(version, destination, &paths[..1])
            + "proxy_host = 'virtual.test:8443'\nproxy_set_headers = { X-Mode = 'chosen' }\n\
               proxy_add_headers = { X-Tag = 'two' }\nproxy_remove_headers = ['X-Remove']\n\
               response_set_headers = { X-Mode = 'downstream' }\n\
               response_add_headers = { X-Tag = 'edge' }\nresponse_remove_headers = ['X-Internal']\n"
            + &routes(version, destination, &paths[1..]);
        let mut front = configured("v1", &config, "");
        for (_, path) in paths {
            let mut client = tls_client(&front);
            write!(
                client,
                "GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\
                 x-mode: original\r\nX-Mode: client\r\nX-TAG: one\r\nx-remove: secret\r\n\r\n"
            )
            .unwrap();
            client.flush().unwrap();
            let mut peer = accept_origin(&sink);
            let head = read_head(&mut BufReader::new(&peer)).to_ascii_lowercase();
            let fields = |prefix: &str| {
                head.lines()
                    .filter_map(|l| l.strip_prefix(prefix))
                    .collect::<Vec<_>>()
            };
            if path == "/custom" {
                assert_eq!(fields("x-forwarded-host: "), ["virtual.test:8443"]);
                assert_eq!(fields("x-mode: "), ["chosen"]);
                assert_eq!(fields("x-tag: "), ["one", "two"]);
                assert!(!head.contains("\r\nx-remove:"), "{version}: {head}");
            } else {
                assert_eq!(fields("x-forwarded-host: "), [address.as_str()]);
                assert_eq!(fields("x-mode: "), ["original", "client"]);
                assert_eq!(fields("x-tag: "), ["one"]);
                assert_eq!(fields("x-remove: "), ["secret"]);
            }
            peer.write_all(
                b"HTTP/1.1 204 No Content\r\nConnection: close\r\nX-Mode: origin\r\n\
                  X-Tag: one\r\nX-Internal: hidden\r\n\r\n",
            )
            .unwrap();
            let reply = read_head(&mut BufReader::new(client)).to_ascii_lowercase();
            assert!(reply.starts_with("http/1.1 204 "), "{version}: {reply}");
            let custom = path == "/custom";
            assert_eq!(reply.matches("x-mode: ").count(), 1);
            assert_eq!(reply.contains("x-mode: downstream\r\n"), custom);
            assert_eq!(reply.contains("x-mode: origin\r\n"), !custom);
            assert!(reply.contains("x-tag: one\r\n"));
            assert_eq!(reply.contains("x-tag: edge\r\n"), custom);
            assert_eq!(reply.contains("x-internal: hidden\r\n"), !custom);
        }
        stop(&mut front);
        stop(&mut origin);
    }
}

#[test]
fn ordinary_h2_and_h3_origins_accept_requests_without_extended_connect() {
    for (version, alpn) in [("v2", "h2"), ("v3", "h3")] {
        let mut origin = configured(
            version,
            "\n[[modules.http.routes]]\npath = '/read'\nbody = 'fetched'\n\
             [[modules.http.routes]]\nmethod = 'POST'\npath = '/write'\nbody = 'stored'\n",
            "",
        );
        let routes = format!(
            "\n[modules.http.upstreams.api]\nbackends = [{{ address = 'https://{}' }}]\n\
             tls = {{ server_name = 'localhost', ca_file = {} }}\n\
             health = {{ path = '/health', interval_ms = 60000 }}\n",
            origin.address,
            quoted_path(&origin.directory.0.join("cert.pem"))
        ) + &routes(
            version,
            "proxy_upstream = 'api'",
            &[("GET", "/read"), ("POST", "/write")],
        );
        let mut front = configured("v2", &routes, "");
        origin.wait_log(&format!(
            "|uri=/health|status=200|TLS|sni=localhost|alpn={alpn}|"
        ));
        let mut client = h2_client::H2Client::new(tls_client_with_alpn(&front, &[b"h2"]), true);
        client.request(1, "GET", "localhost", "/read");
        assert_eq!(client.body(1), b"fetched", "{version}");
        client.request(3, "POST", "localhost", "/write");
        client.frame(0, 0, 3, b"first");
        client.frame(0, 1, 3, b"last");
        assert_eq!(client.body(3), b"stored", "{version}");
        client.request(5, "HEAD", "localhost", "/read");
        assert!(client.body(5).is_empty(), "{version}");
        drop(client);
        stop(&mut front);
        stop(&mut origin);
        let events = origin.events();
        let success = format!("|status=200|TLS|sni=localhost|alpn={alpn}|");
        let peers = events
            .lines()
            .filter(|row| row.contains(&success) && !row.contains("|uri=/health|"))
            .map(|row| row.split_once("|peer=").unwrap().1)
            .collect::<Vec<_>>();
        assert_eq!(peers.len(), 3, "{version}: {events}");
        assert!(
            peers.iter().all(|&peer| peer == peers[0]),
            "{version}: {events}"
        );
    }
}

#[test]
fn failed_upstream_handshake_can_switch_nodes_but_never_downgrade() {
    let unrelated = TempDirectory::new();
    certificates(&unrelated.0);
    for (listener, version) in [("v1", "v2"), ("v3", "v3")] {
        let mut origin = configured(listener, "", "");
        let mut backup = configured(
            version,
            "\n[[modules.http.routes]]\nmethod = 'POST'\npath = '/store'\nbody = 'saved'\n",
            "",
        );
        let ca = if listener == "v1" {
            &origin.directory
        } else {
            &unrelated
        };
        let routes = routes(
            version,
            &target(origin.address, &ca.0),
            &[("GET", "/probe")],
        ) + &format!(
            r#"
[[modules.http.routes]]
method = "POST"
path = "/store"
proxy_http_version = "{version}"
proxy_backends = [
  {{ address = "https://{}", weight = 2, tls = {{ server_name = "localhost", ca_file = {} }} }},
  {{ address = "https://{}", weight = 1, tls = {{ server_name = "localhost", ca_file = {} }} }},
]
"#,
            origin.address,
            quoted_path(&ca.0.join("cert.pem")),
            backup.address,
            quoted_path(&backup.directory.0.join("cert.pem")),
        );
        let mut front = configured("v1", &routes, "");
        let mut client = tls_client(&front);
        client
            .write_all(b"GET /probe HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .unwrap();
        client.flush().unwrap();
        let head = read_head(&mut BufReader::new(client));
        assert!(head.starts_with("HTTP/1.1 502 "), "{version}: {head}");

        // A handshake failure allows another node, with the same protocol.
        let mut client = tls_client(&front);
        client
            .write_all(
                b"POST /store?id=1 HTTP/1.1\r\nHost: localhost\r\nContent-Length: 4\r\nConnection: close\r\n\r\ndata",
            )
            .unwrap();
        client.flush().unwrap();
        let mut reply = String::new();
        client.read_to_string(&mut reply).unwrap();
        assert!(reply.starts_with("HTTP/1.1 200 "), "{version}: {reply}");
        assert!(reply.ends_with("\r\n\r\nsaved"), "{version}: {reply}");
        stop(&mut front);
        stop(&mut origin);
        stop(&mut backup);
        assert!(!origin.events().contains("|uri=/probe|"));
        assert!(!origin.events().contains("|uri=/store"));
        let alpn = if version == "v2" { "h2" } else { "h3" };
        let log = backup.events();
        assert_eq!(log.matches("|uri=/store|").count(), 1);
        assert!(log.contains(&format!(
            "|uri=/store|status=200|TLS|sni=localhost|alpn={alpn}|"
        )));
    }
}

fn helper() -> PathBuf {
    std::env::var_os("PROXY_ORIGIN_BIN")
        .map(PathBuf::from)
        .unwrap_or_else(|| Path::new(env!("CARGO_MANIFEST_DIR")).join("target/proxy-origin"))
}

fn independent_origin(directory: &Path, version: &str) -> (ManagedChild, SocketAddr) {
    let mut origin = ManagedChild::spawn(directory, "proxy-origin", helper(), &[version]);
    let deadline = Instant::now() + WAIT;
    loop {
        if let Ok(addr) = fs::read_to_string(directory.join("origin.addr")) {
            return (origin, addr.parse().unwrap());
        }
        origin.assert_running();
        assert!(Instant::now() < deadline, "{}", origin.logs());
        thread::sleep(Duration::from_millis(10));
    }
}

// Withhold the second request chunk until the first response chunk arrives.
// The pinned quic-go server cannot expose request trailers. Use a Maia H3
// hop to an independent H2 origin to exercise both trailer directions on H3.
fn duplex(front: &Runtime, request_trailers: bool) {
    let mut peer = BufReader::new(tls_client(front));
    let declaration = if request_trailers {
        "Trailer: X-Done\r\n"
    } else {
        ""
    };
    write!(
        peer.get_mut(),
        "POST /duplex HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\
         TE: trailers\r\nConnection: TE\r\n{declaration}\r\n3\r\none\r\n"
    )
    .unwrap();
    peer.get_mut().flush().unwrap();
    let head = read_head(&mut peer).to_ascii_lowercase();
    assert!(head.starts_with("http/1.1 200 "), "{head}");
    assert!(
        head.contains("\r\ntransfer-encoding: chunked\r\n"),
        "{head}"
    );
    assert!(head.contains("\r\ntrailer: x-end\r\n"), "{head}");
    let mut first = [0; 5];
    read_chunks(&mut peer, &mut first);
    assert_eq!(&first, b"first");
    let trailers = if request_trailers {
        "X-Done: yes\r\n"
    } else {
        ""
    };
    write!(peer.get_mut(), "3\r\ntwo\r\n0\r\n{trailers}\r\n").unwrap();
    peer.get_mut().flush().unwrap();
    let mut second = [0; 6];
    read_chunks(&mut peer, &mut second);
    assert_eq!(&second, b"second");
    assert_eq!(
        read_head(&mut peer).to_ascii_lowercase(),
        "0\r\nx-end: done\r\n\r\n"
    );
}

#[test]
#[ignore = "build tests/common/proxy_origin.go with tools/http-load, or set PROXY_ORIGIN_BIN"]
fn independent_origins_multiplex_uploads_and_can_refuse_before_eof() {
    for version in ["v2", "v3"] {
        let directory = TempDirectory::new();
        certificates(&directory.0);
        let (mut origin, address) = independent_origin(&directory.0, version);
        let destination = if version == "v2" {
            format!("proxy_pass = 'http://{address}'")
        } else {
            target(address, &directory.0)
        };
        let origin_routes = routes(
            version,
            &destination,
            &[
                ("GET", "/inspect"),
                ("POST", "/echo"),
                ("POST", "/refuse"),
                ("POST", "/duplex"),
            ],
        );
        let mut front = configured("v1", &origin_routes, "max_body_bytes = 1048576");

        // Cross both initial flow-control windows, withhold the suffix to
        // establish that upstream and downstream progress independently.
        let body = (0..200_000).map(|n| n as u8).collect::<Vec<_>>();
        let mut upload = tls_client(&front);
        write!(
            upload,
            "POST /echo HTTP/1.1\r\nHost: localhost\r\nContent-Length: {}\r\n\r\n",
            body.len()
        )
        .unwrap();
        upload.write_all(&body[..4096]).unwrap();
        upload.flush().unwrap();

        let mut sibling = tls_client(&front);
        sibling
            .write_all(
                b"GET /inspect?q=a%2Bb&key=1&key=2 HTTP/1.1\r\nHost: localhost\r\n\
                  Connection: X-Hop, close\r\nX-Hop: remove\r\nX-Public: keep\r\n\
                  X-Forwarded-For: spoofed\r\nX-Forwarded-Proto: http\r\n\r\n",
            )
            .unwrap();
        sibling.flush().unwrap();
        let mut reply = String::new();
        sibling.read_to_string(&mut reply).unwrap();
        let reply = reply.to_ascii_lowercase();
        assert!(reply.starts_with("http/1.1 200 "), "{version}: {reply}");
        assert!(reply.contains("\r\nset-cookie: a=1\r\n"), "{reply}");
        assert!(reply.contains("\r\nset-cookie: b=2\r\n"), "{reply}");
        assert!(reply.ends_with("\r\n\r\nok"), "{reply}");

        upload.write_all(&body[4096..]).unwrap();
        upload.flush().unwrap();
        let mut upload = BufReader::new(upload);
        let head = read_head(&mut upload).to_ascii_lowercase();
        assert!(head.starts_with("http/1.1 201 "), "{version}: {head}");
        assert!(
            head.contains("\r\ntransfer-encoding: chunked\r\n"),
            "{head}"
        );
        assert!(!head.contains("trailer:"), "{head}");
        let mut echoed = vec![0; body.len()];
        read_chunks(&mut upload, &mut echoed);
        assert!(echoed == body, "{version}: corrupted upload or response");
        let mut end = [0; 5];
        upload.read_exact(&mut end).unwrap();
        assert_eq!(&end, b"0\r\n\r\n");

        // Decode chunk boundaries and finish the request after the last DATA.
        upload
            .get_mut()
            .write_all(
                b"POST /echo?chunks HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\r\n\
                  2\r\nab\r\n3\r\ncde\r\n0\r\n\r\n",
            )
            .unwrap();
        upload.get_mut().flush().unwrap();
        let head = read_head(&mut upload);
        assert!(head.starts_with("HTTP/1.1 202 "), "{version}: {head}");
        let mut chunked = [0; 5];
        upload.read_exact(&mut chunked).unwrap();
        assert_eq!(&chunked, b"abcde");

        upload
            .get_mut()
            .write_all(
                b"POST /refuse HTTP/1.1\r\nHost: localhost\r\nContent-Length: 9999\r\n\r\nstart",
            )
            .unwrap();
        upload.get_mut().flush().unwrap();
        let head = read_head(&mut upload);
        assert!(head.starts_with("HTTP/1.1 413 "), "{version}: {head}");
        let mut refusal = [0; 7];
        upload.read_exact(&mut refusal).unwrap();
        assert_eq!(&refusal, b"refused");
        drop(upload);
        duplex(&front, version == "v2");
        stop(&mut front);

        // An independent HTTP/3 client uses the same proxy routes.
        let mut front = configured("v3", &origin_routes, "max_body_bytes = 1048576");
        if version == "v2" {
            let bridge = routes(
                "v3",
                &target(front.address, &front.directory.0),
                &[("POST", "/duplex")],
            );
            let mut entry = configured("v1", &bridge, "");
            duplex(&entry, true);
            stop(&mut entry);
        }
        let mut client = ManagedChild::spawn(
            &front.directory.0,
            "h3-client",
            helper(),
            &["--client", &front.address.to_string()],
        );
        assert!(client.wait().success(), "{}", client.logs());
        origin.assert_running();
        stop(&mut front);
    }
}
