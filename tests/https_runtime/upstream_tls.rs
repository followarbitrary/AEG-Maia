//! HTTPS client -> assembled proxy -> local HTTP/1.1 TLS origin.
use super::*;
use rcgen::{BasicConstraints, Certificate, CertificateParams, DnType, IsCa, KeyPair};
use rustls::{
    ServerConfig, ServerConnection, StreamOwned, pki_types::PrivatePkcs8KeyDer,
    server::WebPkiClientVerifier,
};
use std::sync::Arc;

type Peer = BufReader<StreamOwned<ServerConnection, TcpStream>>;

pub(super) fn issue_ca(directory: &Path, file: &str) -> (Certificate, KeyPair) {
    let mut params = CertificateParams::default();
    params.distinguished_name.push(DnType::CommonName, file);
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let key = KeyPair::generate().unwrap();
    let ca = params.self_signed(&key).unwrap();
    fs::write(directory.join(file), ca.pem()).unwrap();
    (ca, key)
}

struct Origin {
    listener: TcpListener,
    tls: Arc<ServerConfig>,
}

fn install_routes(runtime: &mut Runtime, routes: &str) {
    let mut config = configuration(&runtime.directory.0, runtime.address, "ok").replace(
        "[modules.http]",
        "[modules.http]\nmax_body_bytes = 2097152\nmax_buffer_bytes = 65536",
    );
    config.push_str(routes);
    runtime.reload(&config);
    runtime.wait_log("|master: active generation=2|");
    runtime.wait_log("master: reaped generation=1 ");
}

impl Origin {
    fn signed(directory: &Path, client_ca: Option<&Certificate>) -> Self {
        let (ca, ca_key) = issue_ca(directory, "ca.pem");
        let key = KeyPair::generate().unwrap();
        let leaf = CertificateParams::new(vec![
            "localhost".into(),
            "origin.test".into(),
            "127.0.0.1".into(),
        ])
        .unwrap()
        .signed_by(&key, &ca, &ca_key)
        .unwrap();
        Self::with_cert(&leaf, &key, client_ca)
    }

    fn with_cert(leaf: &Certificate, key: &KeyPair, client_ca: Option<&Certificate>) -> Self {
        #[allow(deprecated)]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let verifier = if let Some(ca) = client_ca {
            let mut roots = rustls::RootCertStore::empty();
            roots.add(ca.der().clone()).unwrap();
            WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider.clone())
                .build()
                .unwrap()
        } else {
            WebPkiClientVerifier::no_client_auth()
        };
        let mut tls = ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_client_cert_verifier(verifier)
            .with_single_cert(
                vec![leaf.der().clone()],
                PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
            )
            .unwrap();
        tls.alpn_protocols.push(b"http/1.1".to_vec());
        // NewSessionTicket records must not invalidate an idle connection.
        assert!(tls.send_tls13_tickets > 0);
        Self::bind(Arc::new(tls))
    }

    fn bind(tls: Arc<ServerConfig>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        Self { listener, tls }
    }

    fn new(runtime: &mut Runtime) -> Self {
        let origin = Self::signed(&runtime.directory.0, None);
        issue_ca(&runtime.directory.0, "other.pem");
        let port = origin.listener.local_addr().unwrap().port();
        let mut routes = String::new();
        for (method, path, host, name, ca, timeout) in [
            ("GET", "/one", "127.0.0.1", "origin.test", "ca.pem", 5000),
            ("GET", "/two", "127.0.0.1", "origin.test", "ca.pem", 5000),
            (
                "POST",
                "/upload",
                "127.0.0.1",
                "origin.test",
                "ca.pem",
                5000,
            ),
            (
                "GET",
                "/wrong-name",
                "127.0.0.1",
                "wrong.test",
                "ca.pem",
                5000,
            ),
            (
                "GET",
                "/wrong-ca",
                "127.0.0.1",
                "origin.test",
                "other.pem",
                5000,
            ),
            ("GET", "/ip", "127.0.0.1", "", "ca.pem", 5000),
            ("GET", "/dns", "localhost", "", "ca.pem", 5000),
            ("GET", "/timeout", "127.0.0.1", "origin.test", "ca.pem", 250),
        ] {
            let override_name = if name.is_empty() {
                String::new()
            } else {
                format!(", server_name = '{name}'")
            };
            routes.push_str(&format!(
                "\n[[modules.http.routes]]\nmethod = '{method}'\npath = '{path}'\n\
                 proxy_pass = 'https://{host}:{port}'\n\
                 proxy_tls = {{ ca_file = '{ca}', handshake_timeout_ms = {timeout}{override_name} }}\n"
            ));
        }
        routes.push_str(&format!(
            "\n[[modules.http.routes]]\npath = '/plain'\nproxy_pass = '127.0.0.1:{port}'\n"
        ));
        install_routes(runtime, &routes);
        origin
    }

    fn accept(&self) -> Peer {
        let socket = accept_origin(&self.listener);
        let tls = ServerConnection::new(self.tls.clone()).unwrap();
        BufReader::new(StreamOwned::new(tls, socket))
    }

    fn expect_rejected_cert(&self, name: &str) {
        let mut peer = self.accept();
        match peer.read(&mut [0]) {
            Ok(0) => {}
            Err(error)
                if !matches!(
                    error.kind(),
                    io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
                ) => {}
            result => panic!("expected handshake rejection before HTTP data: {result:?}"),
        }
        assert_eq!(peer.get_ref().conn.server_name(), Some(name));
        assert!(peer.get_ref().conn.is_handshaking());
    }

    fn serve(&self, peer: &mut Peer, path: &str, host: &str, sni: Option<&str>) {
        let head = read_head(peer).to_ascii_lowercase();
        let port = self.listener.local_addr().unwrap().port();
        assert!(
            head.starts_with(&format!("get {path} http/1.1\r\n")),
            "{head}"
        );
        assert!(
            head.contains(&format!("\r\nhost: {host}:{port}\r\n")),
            "{head}"
        );
        assert!(head.contains("\r\nx-forwarded-proto: https\r\n"), "{head}");
        let tls = peer.get_mut();
        assert_eq!(tls.conn.server_name(), sni);
        assert_eq!(tls.conn.alpn_protocol(), Some(b"http/1.1".as_slice()));
        assert_eq!(
            tls.conn.protocol_version(),
            Some(rustls::ProtocolVersion::TLSv1_3)
        );
        tls.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 6\r\n\r\norigin")
            .unwrap();
        tls.flush().unwrap();
    }
}

fn request(runtime: &Runtime, path: &str) -> TlsClient {
    let mut client = tls_client(runtime);
    write!(
        client,
        "GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
    )
    .unwrap();
    client.flush().unwrap();
    client
}

fn expect_status(mut client: TlsClient, status: u16) {
    let mut response = String::new();
    client.read_to_string(&mut response).unwrap();
    assert!(
        response.starts_with(&format!("HTTP/1.1 {status} ")),
        "{response}"
    );
    if status == 200 {
        assert!(response.ends_with("\r\n\r\norigin"), "{response}");
    }
}

#[test]
fn proxy_protocol_precedes_both_client_hellos_and_preserves_http2_alpn() {
    let mut runtime = Runtime::start();
    let origin = Origin::signed(&runtime.directory.0, None);
    let endpoint = origin.listener.local_addr().unwrap();
    let address = runtime.address;
    let config = configuration(&runtime.directory.0, address, "ok")
        .replace(
            &format!("listen = [\"{address}\"]"),
            &format!("listen = [{{ address = '{address}', versions = ['v1', 'v2'], tls = true, proxy_protocol = true }}]"),
        )
        .replace("handshake_timeout_ms = 500", "handshake_timeout_ms = 5000")
        + &format!(
            r#"
[[modules.http.routes]]
path = "/forward"
proxy_pass = "https://{endpoint}"
proxy_tls = {{ ca_file = "ca.pem", server_name = "origin.test" }}
send_proxy_protocol = "v1"
"#
        );
    runtime.reload(&config);
    runtime.wait_log("|master: active generation=2|");
    runtime.wait_log("master: reaped generation=1 ");

    // Feed the entire v2 prefix and real TLS ClientHello in the same write.
    let mut tls = tls_client_with_alpn(&runtime, &[b"http/1.1", b"h2"]);
    let mut wire =
        b"\r\n\r\n\0\r\nQUIT\n\x21\x11\0\x0c\xc0\0\x02\x07\xc6\x33\x64\x09\x30\x39\x01\xbb"
            .to_vec();
    assert!(tls.conn.write_tls(&mut wire).unwrap() > 0);
    tls.sock.write_all(&wire).unwrap();
    let mut h2 = h2_client::H2Client::new(&mut tls, true);
    h2.request(1, "GET", "localhost", "/forward");

    // The origin must consume the converted prefix before it starts TLS.
    let mut socket = accept_origin(&origin.listener);
    const EXPECTED: &[u8] = b"PROXY TCP4 192.0.2.7 198.51.100.9 12345 443\r\n";
    let mut prefix = [0; EXPECTED.len()];
    socket.read_exact(&mut prefix).unwrap();
    assert_eq!(prefix, EXPECTED);
    let server = ServerConnection::new(origin.tls.clone()).unwrap();
    let mut peer = BufReader::new(StreamOwned::new(server, socket));
    origin.serve(&mut peer, "/forward", "127.0.0.1", Some("origin.test"));
    assert_eq!(h2.body(1), b"origin");
    h2.request(3, "GET", "localhost", "/health");
    assert_eq!(h2.body(3), b"ok");
    assert_eq!(tls.conn.alpn_protocol(), Some(b"h2".as_slice()));
    let logs = runtime.wait_log("|uri=/forward|status=200|TLS|sni=localhost|alpn=h2|");
    assert!(
        logs.lines()
            .any(|line| line.contains("|uri=/forward|") && line.contains("|peer=192.0.2.7:12345|")),
        "{logs}"
    );
    drop((tls, peer));
    stop(&mut runtime);
}

#[test]
fn reverse_proxy_tls_reuses_only_matching_identity_and_ca() {
    let mut runtime = Runtime::start();
    let origin = Origin::new(&mut runtime);
    let first = request(&runtime, "/one");
    let mut pooled = origin.accept();
    origin.serve(&mut pooled, "/one", "127.0.0.1", Some("origin.test"));
    expect_status(first, 200);
    let second = request(&runtime, "/two");
    origin.serve(&mut pooled, "/two", "127.0.0.1", Some("origin.test"));
    expect_status(second, 200);
    assert_eq!(
        origin.listener.accept().unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );

    // Keep the authenticated connection open. A route changing just the name
    // or just the trust anchor must perform its own handshake on the same port.
    for (path, name) in [("/wrong-name", "wrong.test"), ("/wrong-ca", "origin.test")] {
        let client = request(&runtime, path);
        origin.expect_rejected_cert(name);
        expect_status(client, 502);
    }
    for (path, host, sni) in [
        ("/ip", "127.0.0.1", None),
        ("/dns", "localhost", Some("localhost")),
    ] {
        let client = request(&runtime, path);
        let mut peer = origin.accept();
        origin.serve(&mut peer, path, host, sni);
        expect_status(client, 200);
    }
    runtime.master.signal(libc::SIGQUIT);
    assert!(runtime.master.wait().success());
}

#[test]
fn named_https_group_shares_weighted_turns_trust_and_pooled_connections() {
    let mut runtime = Runtime::start();
    let a = Origin::signed(&runtime.directory.0, None);
    let b = Origin::bind(a.tls.clone());
    let first = a.listener.local_addr().unwrap();
    let second = b.listener.local_addr().unwrap();
    install_routes(
        &mut runtime,
        &format!(
            r#"
[modules.http.upstreams.secure]
tls = {{ ca_file = "ca.pem", server_name = "origin.test" }}
backends = [
  {{ address = "https://{first}", weight = 2 }},
  {{ address = "https://{second}" }},
]
[[modules.http.routes]]
path = "/a"
proxy_upstream = "secure"
[[modules.http.routes]]
path = "/b"
proxy_upstream = "secure"
"#
        ),
    );
    let client = request(&runtime, "/a");
    let mut pooled = a.accept();
    a.serve(&mut pooled, "/a", "127.0.0.1", Some("origin.test"));
    expect_status(client, 200);
    let client = request(&runtime, "/b");
    let mut other = b.accept();
    b.serve(&mut other, "/b", "127.0.0.1", Some("origin.test"));
    expect_status(client, 200);
    let client = request(&runtime, "/b");
    a.serve(&mut pooled, "/b", "127.0.0.1", Some("origin.test"));
    expect_status(client, 200);
    runtime.master.signal(libc::SIGQUIT);
    assert!(runtime.master.wait().success());
}

#[test]
fn reverse_proxy_tls_keeps_unverified_connections_out_of_verified_routes() {
    let mut runtime = runtime_with_private_system_trust();
    // The verified route must have usable trust roots even on minimal images.
    issue_ca(&runtime.directory.0, "ca.pem");
    let key = KeyPair::generate().unwrap();
    let leaf = CertificateParams::new(vec!["origin.test".into()])
        .unwrap()
        .self_signed(&key)
        .unwrap();
    let origin = Origin::with_cert(&leaf, &key, None);
    let address = origin.listener.local_addr().unwrap();
    install_routes(
        &mut runtime,
        &format!(
            r#"
[[modules.http.routes]]
path = "/unchecked"
proxy_pass = "https://{address}"
proxy_tls = {{ server_name = "wrong.test", verify = false }}
[[modules.http.routes]]
path = "/checked"
proxy_pass = "https://{address}"
proxy_tls = {{ server_name = "wrong.test" }}
"#
        ),
    );

    // Self-signed and the SAN does not cover the requested SNI. Change only
    // verification policy while keeping the unchecked socket open.
    let first = request(&runtime, "/unchecked");
    let mut pooled = origin.accept();
    origin.serve(&mut pooled, "/unchecked", "127.0.0.1", Some("wrong.test"));
    expect_status(first, 200);
    let checked = request(&runtime, "/checked");
    origin.expect_rejected_cert("wrong.test");
    expect_status(checked, 502);
    let again = request(&runtime, "/unchecked");
    origin.serve(&mut pooled, "/unchecked", "127.0.0.1", Some("wrong.test"));
    expect_status(again, 200);
    runtime.master.signal(libc::SIGQUIT);
    assert!(runtime.master.wait().success());
}

fn install_mutual_tls_origin(runtime: &mut Runtime) -> (Origin, Certificate) {
    let directory = &runtime.directory.0;
    let (ca, ca_key) = issue_ca(directory, "client-ca.pem");
    let key = KeyPair::generate().unwrap();
    let mut params = CertificateParams::new(vec!["proxy.test".into()]).unwrap();
    params
        .extended_key_usages
        .push(rcgen::ExtendedKeyUsagePurpose::ClientAuth);
    let client_cert = params.signed_by(&key, &ca, &ca_key).unwrap();
    fs::write(directory.join("client.pem"), client_cert.pem()).unwrap();
    fs::write(directory.join("client-key.pem"), key.serialize_pem()).unwrap();
    let origin = Origin::signed(directory, Some(&ca));
    let address = origin.listener.local_addr().unwrap();
    install_routes(
        runtime,
        &format!(
            r#"
[[modules.http.routes]]
path = "/authenticated"
proxy_pass = "https://{address}"
proxy_tls = {{ ca_file = "ca.pem", server_name = "origin.test", client_cert = "client.pem", client_key = "client-key.pem" }}
[[modules.http.routes]]
path = "/anonymous"
proxy_pass = "https://{address}"
proxy_tls = {{ ca_file = "ca.pem", server_name = "origin.test" }}
"#
        ),
    );

    (origin, client_cert)
}

fn authenticated_request(runtime: &Runtime, origin: &Origin, client_cert: &Certificate) -> Peer {
    let first = request(runtime, "/authenticated");
    let mut pooled = origin.accept();
    origin.serve(
        &mut pooled,
        "/authenticated",
        "127.0.0.1",
        Some("origin.test"),
    );
    assert_eq!(
        pooled.get_ref().conn.peer_certificates().unwrap()[0],
        *client_cert.der()
    );
    expect_status(first, 200);
    pooled
}

fn respawn_proxy_worker(runtime: &mut Runtime) {
    let spawned = "master: spawned generation=2 ";
    let worker: i32 = runtime
        .events()
        .lines()
        .find(|line| line.contains(spawned))
        .and_then(|line| line.split_whitespace().find_map(|s| s.strip_prefix("pid=")))
        .expect("proxy worker PID")
        .parse()
        .unwrap();
    assert!(worker > 1 && worker != runtime.master.group);
    // SAFETY: install_routes waited for generation 1 to exit. Target only
    // the generation 2 worker belonging to this isolated test master.
    unsafe {
        assert_eq!(libc::getpgid(worker), runtime.master.group);
        assert_eq!(libc::kill(worker, libc::SIGKILL), 0);
    }
    runtime.wait_log(&format!(" pid={worker} status={}|", libc::SIGKILL));
    let events = runtime.wait_log(" incarnation=3|");
    assert_eq!(events.matches(spawned).count(), 2, "{events}");
    runtime.health("ok");
}

#[test]
fn same_generation_respawn_keeps_proxy_trust_and_client_identity_without_pem_files() {
    let mut runtime = Runtime::start();
    let (origin, client_cert) = install_mutual_tls_origin(&mut runtime);
    drop(authenticated_request(&runtime, &origin, &client_cert));

    // Remove only the upstream trust anchor and client identity. The proxy's
    // inbound HTTPS listener and the independent mTLS origin stay available.
    for file in ["ca.pem", "client.pem", "client-key.pem"] {
        fs::remove_file(runtime.directory.0.join(file)).unwrap();
    }
    respawn_proxy_worker(&mut runtime);

    // A replacement cannot use the previous worker's pooled connection.
    // Verify the original leaf on a new connection at the upstream server.
    drop(authenticated_request(&runtime, &origin, &client_cert));
    runtime.master.signal(libc::SIGQUIT);
    assert!(runtime.master.wait().success());
}

fn runtime_with_private_system_trust() -> Runtime {
    // Scope both overrides to the assembled child. Its only system trust
    // anchor is the temporary ca.pem created before installing proxy routes.
    let runtime =
        Runtime::start_with_env(&[("SSL_CERT_FILE", "ca.pem"), ("SSL_CERT_DIR", "empty-certs")]);
    fs::create_dir(runtime.directory.0.join("empty-certs")).unwrap();
    runtime
}

#[test]
fn same_generation_respawn_keeps_system_trust_for_implicit_https() {
    let mut runtime = runtime_with_private_system_trust();
    let origin = Origin::signed(&runtime.directory.0, None);
    let address = origin.listener.local_addr().unwrap();
    install_routes(
        &mut runtime,
        &format!("\n[[modules.http.routes]]\npath = '/system'\nproxy_pass = 'https://{address}'\n"),
    );

    // No proxy_tls block. Each worker must establish its own verified TLS
    // connection using the roots chosen for this generation.
    let fresh_connection = |runtime: &Runtime| {
        let client = request(runtime, "/system");
        let mut peer = origin.accept();
        origin.serve(&mut peer, "/system", "127.0.0.1", None);
        expect_status(client, 200);
        peer
    };
    drop(fresh_connection(&runtime));
    fs::remove_file(runtime.directory.0.join("ca.pem")).unwrap();
    respawn_proxy_worker(&mut runtime);
    let mut pooled = fresh_connection(&runtime);

    // A new generation must load its own roots. Reject it before spawning
    // workers and keep serving over the existing generation's TLS connection.
    runtime.master.signal(libc::SIGHUP);
    let events = runtime.wait_log("master: reload rejected:");
    assert!(events.contains("no usable system roots"), "{events}");
    assert!(
        !events.contains("master: spawned generation=3 "),
        "{events}"
    );
    let next = request(&runtime, "/system");
    origin.serve(&mut pooled, "/system", "127.0.0.1", None);
    expect_status(next, 200);
    assert_eq!(
        origin.listener.accept().unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    runtime.master.signal(libc::SIGQUIT);
    assert!(runtime.master.wait().success());
}

#[test]
fn reverse_proxy_tls_requires_and_isolates_client_identity() {
    let mut runtime = Runtime::start();
    let (origin, client_cert) = install_mutual_tls_origin(&mut runtime);
    let mut pooled = authenticated_request(&runtime, &origin, &client_cert);

    let anonymous = request(&runtime, "/anonymous");
    let mut rejected = origin.accept();
    let error = rejected.read(&mut [0]).unwrap_err();
    assert!(
        matches!(
            error
                .get_ref()
                .and_then(|e| e.downcast_ref::<rustls::Error>()),
            Some(rustls::Error::NoCertificatesPresented)
        ),
        "unexpected TLS failure: {error:?}"
    );
    expect_status(anonymous, 502);
    let again = request(&runtime, "/authenticated");
    origin.serve(
        &mut pooled,
        "/authenticated",
        "127.0.0.1",
        Some("origin.test"),
    );
    expect_status(again, 200);
    runtime.master.signal(libc::SIGQUIT);
    assert!(runtime.master.wait().success());
}

#[test]
fn system_trust_applies_to_active_probes_and_requests_and_is_replaced_by_private_ca() {
    let mut runtime = runtime_with_private_system_trust();
    let origin = Origin::signed(&runtime.directory.0, None);
    issue_ca(&runtime.directory.0, "other.pem");
    let port = origin.listener.local_addr().unwrap().port();
    install_routes(
        &mut runtime,
        &format!(
            r#"
[[modules.http.routes]]
path = "/system"
proxy_backends = [{{ address = "https://localhost:{port}" }}]
proxy_health = {{ path = "/live", interval_ms = 60000, timeout_ms = 3000 }}
[[modules.http.routes]]
path = "/custom"
proxy_pass = "https://localhost:{port}"
proxy_tls = {{ ca_file = "other.pem" }}
"#
        ),
    );

    let mut probe = origin.accept();
    let head = read_head(&mut probe).to_ascii_lowercase();
    assert!(head.starts_with("get /live http/1.1\r\n"));
    assert!(head.contains(&format!("host: localhost:{port}\r\n")));
    assert_eq!(probe.get_ref().conn.server_name(), Some("localhost"));
    assert!(head.contains("connection: close\r\n"));
    probe
        .get_mut()
        .write_all(b"HTTP/1.1 204 No Content\r\n\r\n")
        .unwrap();
    probe.get_mut().flush().unwrap();

    let client = request(&runtime, "/system");
    let mut peer = origin.accept();
    origin.serve(&mut peer, "/system", "localhost", Some("localhost"));
    expect_status(client, 200);
    let client = request(&runtime, "/custom");
    origin.expect_rejected_cert("localhost");
    expect_status(client, 502);
    runtime.master.signal(libc::SIGQUIT);
    assert!(runtime.master.wait().success());
}

#[test]
fn reverse_proxy_tls_fails_over_before_sending_http_to_untrusted_backend() {
    let mut runtime = Runtime::start();
    let first = Origin::signed(&runtime.directory.0, None);
    let second = Origin::bind(first.tls.clone());
    issue_ca(&runtime.directory.0, "other.pem");
    let primary = first.listener.local_addr().unwrap();
    let fallback = second.listener.local_addr().unwrap();
    install_routes(
        &mut runtime,
        &format!(
            r#"
[[modules.http.routes]]
path = "/failover"
proxy_backends = [
  {{ address = "https://{primary}", weight = 2, tls = {{ ca_file = "other.pem", server_name = "origin.test" }} }},
  {{ address = "https://{fallback}", weight = 1, tls = {{ ca_file = "ca.pem", server_name = "origin.test" }} }},
]
"#
        ),
    );

    let client = request(&runtime, "/failover?x=1");
    first.expect_rejected_cert("origin.test");
    let mut peer = second.accept();
    second.serve(&mut peer, "/failover?x=1", "127.0.0.1", Some("origin.test"));
    expect_status(client, 200);
    runtime.master.signal(libc::SIGQUIT);
    assert!(runtime.master.wait().success());
}

#[test]
fn reverse_proxy_tls_separates_plaintext_and_retires_dirty_idle_connections() {
    let mut runtime = Runtime::start();
    let origin = Origin::new(&mut runtime);
    let first = request(&runtime, "/one");
    let mut pooled = origin.accept();
    origin.serve(&mut pooled, "/one", "127.0.0.1", Some("origin.test"));
    expect_status(first, 200);

    // Same IP and port, but the plaintext route needs a new socket.
    let client = request(&runtime, "/plain");
    let mut plain = BufReader::new(accept_origin(&origin.listener));
    assert!(read_head(&mut plain).starts_with("GET /plain HTTP/1.1\r\n"));
    plain
        .get_mut()
        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 6\r\n\r\norigin")
        .unwrap();
    expect_status(client, 200);

    for shutdown in [false, true] {
        let stream = pooled.get_mut();
        if shutdown {
            stream.conn.send_close_notify();
        } else {
            stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\njunk")
                .unwrap();
        }
        stream.flush().unwrap();
        // The idle waker must evict the socket without a subsequent request.
        assert_eq!(stream.sock.read(&mut [0]).unwrap(), 0);
        let client = request(&runtime, "/two");
        pooled = origin.accept();
        origin.serve(&mut pooled, "/two", "127.0.0.1", Some("origin.test"));
        expect_status(client, 200);
    }
    runtime.master.signal(libc::SIGQUIT);
    assert!(runtime.master.wait().success());
}

#[test]
fn reverse_proxy_tls_streams_upload_and_chunked_reply_then_reuses_connection() {
    const BLOCK: usize = 32 * 1024;
    const BLOCKS: u8 = 33;

    let mut runtime = Runtime::start();
    let origin = Origin::new(&mut runtime);
    let mut client = tls_client(&runtime);
    let length = 1 + BLOCK * usize::from(BLOCKS);
    write!(
        client,
        "POST /upload HTTP/1.1\r\nHost: localhost\r\nContent-Length: {length}\r\nConnection: close\r\n\r\n!"
    )
    .unwrap();
    client.flush().unwrap();
    let mut peer = origin.accept();
    let head = read_head(&mut peer).to_ascii_lowercase();
    assert!(head.starts_with("post /upload http/1.1\r\n"), "{head}");
    assert!(
        head.contains(&format!("\r\ncontent-length: {length}\r\n")),
        "{head}"
    );

    // Both senders withhold the next block until the previous one has crossed
    // both TLS connections, starting with a single byte alongside the head.
    let mut received = [0; BLOCK];
    peer.read_exact(&mut received[..1]).unwrap();
    assert_eq!(received[0], b'!');
    for n in 1..=BLOCKS {
        client.write_all(&[n; BLOCK]).unwrap();
        client.flush().unwrap();
        peer.read_exact(&mut received).unwrap();
        assert!(received.iter().all(|&b| b == n), "upload block {n}");
    }

    let mut client = BufReader::new(client);
    let upstream = peer.get_mut();
    upstream
        .write_all(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n1\r\n!\r\n")
        .unwrap();
    upstream.flush().unwrap();
    let head = read_head(&mut client).to_ascii_lowercase();
    assert!(head.starts_with("http/1.1 200 "), "{head}");
    assert!(
        head.contains("\r\ntransfer-encoding: chunked\r\n"),
        "{head}"
    );
    read_chunks(&mut client, &mut received[..1]);
    assert_eq!(received[0], b'!');
    for n in 1..=BLOCKS {
        write!(upstream, "{BLOCK:x}\r\n").unwrap();
        upstream.write_all(&[n; BLOCK]).unwrap();
        upstream.write_all(b"\r\n").unwrap();
        upstream.flush().unwrap();
        read_chunks(&mut client, &mut received);
        assert!(received.iter().all(|&b| b == n), "download block {n}");
    }
    upstream.write_all(b"0\r\n\r\n").unwrap();
    upstream.flush().unwrap();
    let mut end = String::new();
    client.read_to_string(&mut end).unwrap();
    assert_eq!(end, "0\r\n\r\n");

    let next = request(&runtime, "/one");
    origin.serve(&mut peer, "/one", "127.0.0.1", Some("origin.test"));
    expect_status(next, 200);
    runtime.master.signal(libc::SIGQUIT);
    assert!(runtime.master.wait().success());
}

#[test]
fn route_connect_timeout_bounds_the_tls_handshake() {
    let mut runtime = Runtime::start();
    let origin = Origin::signed(&runtime.directory.0, None);
    install_routes(
        &mut runtime,
        &format!(
            r#"
[[modules.http.routes]]
path = "/connect"
proxy_pass = "https://{}"
proxy_tls = {{ ca_file = "ca.pem", handshake_timeout_ms = 5000 }}
proxy_connect_timeout_ms = 250
proxy_response_timeout_ms = 5000
"#,
            origin.listener.local_addr().unwrap()
        ),
    );
    let client = request(&runtime, "/connect");
    let mut stalled = accept_origin(&origin.listener);
    let mut record_type = [0];
    stalled.read_exact(&mut record_type).unwrap();
    assert_eq!(record_type, [22], "expected a TLS handshake");
    // The client read limit is two seconds, below both 5 s fallback timers.
    expect_status(client, 504);
    stop(&mut runtime);
}

#[test]
fn reverse_proxy_tls_handshake_deadline_returns_504() {
    let mut runtime = Runtime::start();
    let origin = Origin::new(&mut runtime);
    let client = request(&runtime, "/timeout");
    let mut stalled = accept_origin(&origin.listener);
    let mut record_type = [0];
    stalled.read_exact(&mut record_type).unwrap();
    assert_eq!(record_type, [22], "expected a TLS handshake");
    // TCP connected successfully. Withhold ServerHello beyond the 250 ms
    // deadline, well before the 5 s HTTP idle timeout.
    expect_status(client, 504);
    runtime.master.signal(libc::SIGQUIT);
    assert!(runtime.master.wait().success());
}

#[test]
fn websocket_proxy_verifies_wss_origin_identity_and_trust_before_upgrade() {
    let mut runtime = Runtime::start();
    let origin = Origin::signed(&runtime.directory.0, None);
    issue_ca(&runtime.directory.0, "other.pem");
    let address = origin.listener.local_addr().unwrap();
    let mut routes = String::new();
    for (path, name, ca) in [
        ("/ws", "origin.test", "ca.pem"),
        ("/wrong-name", "wrong.test", "ca.pem"),
        ("/wrong-ca", "origin.test", "other.pem"),
    ] {
        routes.push_str(&format!(
            "\n[[modules.http.routes]]\npath = '{path}'\nwebsocket = true\n\
             proxy_pass = 'wss://{address}'\n\
             proxy_tls = {{ ca_file = '{ca}', server_name = '{name}' }}\n"
        ));
    }
    install_routes(&mut runtime, &routes);

    for (path, name) in [("/wrong-name", "wrong.test"), ("/wrong-ca", "origin.test")] {
        let mut client = tls_client(&runtime);
        client
            .write_all(
                websocket::UPGRADE
                    .replace("/ws ", &format!("{path} "))
                    .as_bytes(),
            )
            .unwrap();
        client.flush().unwrap();
        origin.expect_rejected_cert(name);
        let head = read_head(&mut BufReader::new(client));
        assert!(head.starts_with("HTTP/1.1 502 "), "{head}");
    }

    let mut client = BufReader::new(tls_client(&runtime));
    websocket::start_proxy(client.get_mut());
    let mut peer = origin.accept();
    websocket::exercise_proxy(&mut client, &mut peer, address, "https");
    assert_eq!(peer.get_ref().conn.server_name(), Some("origin.test"));
    assert_eq!(
        peer.get_ref().conn.alpn_protocol(),
        Some(b"http/1.1".as_slice())
    );
    runtime.wait_log("|uri=/ws|status=101|TLS|sni=localhost|alpn=http/1.1|");
    runtime.master.signal(libc::SIGQUIT);
    assert!(runtime.master.wait().success());
}
