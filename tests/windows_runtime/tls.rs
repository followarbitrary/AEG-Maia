//! Native TLS and UDP checks against an assembled Windows master and workers.
use super::{Runtime, address, connect};
use aeg_maia::net::tls::rustls;
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream, UdpSocket};
use std::process::Command;
use std::sync::Arc;
use std::time::{Duration, Instant};

#[path = "../http_runtime/h2_client.rs"]
mod h2_client;
#[path = "quic_upgrade.rs"]
mod quic_upgrade;

const TIMEOUT: Duration = Duration::from_secs(5);

fn certificates(runtime: &Runtime) -> rustls::RootCertStore {
    let cert =
        rcgen::generate_simple_self_signed(vec!["localhost".into(), "127.0.0.1".into()]).unwrap();
    fs::write(runtime.dir.join("cert.pem"), cert.cert.pem()).unwrap();
    fs::write(runtime.dir.join("key.pem"), cert.key_pair.serialize_pem()).unwrap();
    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert.cert.der().clone()).unwrap();
    roots
}

fn config(listener: SocketAddr, version: &str, body: &str) -> String {
    format!(
        r#"
[process]
workers = 2
listen = []
drain_timeout_ms = 3000
[modules.http]
version = "{version}"
listen = ["{listener}"]
[modules.http.tls]
certificate = "cert.pem"
private_key = "key.pem"
[[modules.http.routes]]
path = "/health"
body = "{body}"
"#
    )
}

fn client(
    addr: SocketAddr,
    roots: rustls::RootCertStore,
) -> rustls::StreamOwned<rustls::ClientConnection, TcpStream> {
    let socket = TcpStream::connect_timeout(&addr, TIMEOUT).unwrap();
    socket.set_read_timeout(Some(TIMEOUT)).unwrap();
    socket.set_write_timeout(Some(TIMEOUT)).unwrap();
    #[allow(deprecated)]
    let provider = rustls::crypto::ring::default_provider();
    let mut config = rustls::ClientConfig::builder_with_provider(provider.into())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.alpn_protocols = vec![b"http/1.1".to_vec(), b"h2".to_vec()];
    let tls =
        rustls::ClientConnection::new(config.into(), "localhost".try_into().unwrap()).unwrap();
    rustls::StreamOwned::new(tls, socket)
}

#[test]
fn https_reloads_to_http2_with_alpn_and_streamed_static_file() {
    let mut runtime = Runtime::new();
    let roots = certificates(&runtime);
    let addr = address();
    runtime.start(&config(addr, "v1", "first"));
    {
        let mut tls = client(addr, roots);
        tls.write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n")
            .unwrap();
        tls.flush().unwrap();
        let mut reader = BufReader::new(&mut tls);
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        assert!(line.starts_with("HTTP/1.1 200 "), "{line}");
        loop {
            line.clear();
            assert_ne!(reader.read_line(&mut line).unwrap(), 0);
            if line == "\r\n" {
                break;
            }
        }
        let mut body = [0; 5];
        reader.read_exact(&mut body).unwrap();
        assert_eq!(&body, b"first");
        assert_eq!(tls.conn.alpn_protocol(), Some(b"http/1.1".as_slice()));
    }
    let bytes: Vec<_> = (0..131_091).map(|i| (i % 251) as u8).collect();
    fs::create_dir(runtime.dir.join("public")).unwrap();
    fs::write(runtime.dir.join("public/file"), &bytes).unwrap();
    // The replacement workers must match the new generation's certificate
    // snapshot, even when the PEM paths remain unchanged.
    let roots = certificates(&runtime);
    runtime.reload(
        &(config(addr, "v2", "second")
            + r#"
[[modules.http.routes]]
path = "/file"
static_root = "public"
"#),
    );
    runtime.wait_log("master: active generation=2");
    runtime.wait_log("master: reaped generation=1 slot=0");
    runtime.wait_log("master: reaped generation=1 slot=1");
    let mut tls = client(addr, roots);
    {
        let mut h2 = h2_client::H2Client::new(&mut tls, true);
        h2.request(1, "GET", "localhost", "/health");
        assert_eq!(h2.body(1), b"second");
        h2.request(3, "GET", "localhost", "/file");
        assert_eq!(h2.body(3), bytes);
    }
    assert_eq!(tls.conn.alpn_protocol(), Some(b"h2".as_slice()));
    drop(tls);
    runtime.stop();
}

fn upstream_credentials(runtime: &Runtime) -> (rustls::ServerConfig, rcgen::Certificate) {
    use rcgen::{BasicConstraints, CertificateParams, ExtendedKeyUsagePurpose, IsCa, KeyPair};
    use rustls::{pki_types::PrivatePkcs8KeyDer, server::WebPkiClientVerifier};

    let mut params = CertificateParams::default();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca_key = KeyPair::generate().unwrap();
    let ca = params.self_signed(&ca_key).unwrap();
    let issue = |name: &str, usage| {
        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::new(vec![name.into()]).unwrap();
        params.extended_key_usages.push(usage);
        (params.signed_by(&key, &ca, &ca_key).unwrap(), key)
    };
    let (proxy, proxy_key) = issue("proxy.test", ExtendedKeyUsagePurpose::ClientAuth);
    let (origin, origin_key) = issue("origin.test", ExtendedKeyUsagePurpose::ServerAuth);
    fs::write(runtime.dir.join("ca.pem"), ca.pem()).unwrap();
    fs::write(runtime.dir.join("client.pem"), proxy.pem()).unwrap();
    fs::write(
        runtime.dir.join("client-key.pem"),
        proxy_key.serialize_pem(),
    )
    .unwrap();

    let mut roots = rustls::RootCertStore::empty();
    roots.add(ca.der().clone()).unwrap();
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let verifier = WebPkiClientVerifier::builder_with_provider(roots.into(), provider.clone())
        .build()
        .unwrap();
    let mut server = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_client_cert_verifier(verifier)
        .with_single_cert(
            vec![origin.der().clone()],
            PrivatePkcs8KeyDer::from(origin_key.serialize_der()).into(),
        )
        .unwrap();
    server.alpn_protocols.push(b"http/1.1".to_vec());
    (server, proxy)
}

fn control(runtime: &Runtime, action: &str) {
    let command = runtime.command().args(["-s", action]).spawn().unwrap();
    runtime.wait_child_exit(command);
}

#[test]
fn https_proxy_reloads_ca_and_client_identity_at_unchanged_paths() {
    let mut runtime = Runtime::new();
    let origin = TcpListener::bind("127.0.0.1:0").unwrap();
    origin.set_nonblocking(true).unwrap();
    let upstream = origin.local_addr().unwrap();
    let addr = address();
    let config = format!(
        r#"
[process]
listen = []
workers = 1
[modules.http]
listen = ["{addr}"]
[[modules.http.routes]]
path = "/api"
proxy_pass = "https://{upstream}"
proxy_tls = {{ server_name = "origin.test", ca_file = "ca.pem", client_cert = "client.pem", client_key = "client-key.pem" }}
"#
    );
    for generation in 1..=2 {
        // Reissue both leaf certificates with a new local CA. Only PEM files
        // change, so the same route and origin address must pick up the new trust.
        let (server, proxy) = upstream_credentials(&runtime);
        if generation == 1 {
            runtime.start(&config);
        } else {
            control(&runtime, "reload");
            runtime.wait_log("master: active generation=2");
            runtime.wait_log("master: reaped generation=1");
        }
        let request = |sequence: u8| {
            let mut client = connect(addr);
            write!(
                client,
                "GET /api?n={sequence} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
            )
            .unwrap();
            client
        };
        let first = request(1);
        let mut accepted = None;
        runtime.wait_for("HTTPS upstream connection", || match origin.accept() {
            Ok((socket, _)) => {
                accepted = Some(socket);
                true
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => false,
            Err(e) => panic!("upstream accept failed: {e}"),
        });
        let socket = accepted.unwrap();
        // Winsock inherits the listener's nonblocking mode on accept.
        socket.set_nonblocking(false).unwrap();
        socket.set_read_timeout(Some(TIMEOUT)).unwrap();
        socket.set_write_timeout(Some(TIMEOUT)).unwrap();
        let tls = rustls::ServerConnection::new(server.into()).unwrap();
        let mut peer = BufReader::new(rustls::StreamOwned::new(tls, socket));
        // Separate downstream connections must reuse the same live upstream
        // TLS stream. Submit the second request only after the first EOF.
        let mut serve = |mut client: TcpStream, sequence: u8| {
            let mut head = String::new();
            while !head.ends_with("\r\n\r\n") {
                assert!(peer.read_line(&mut head).unwrap() > 0);
                assert!(head.len() <= 16384);
            }
            assert!(
                head.starts_with(&format!("GET /api?n={sequence} HTTP/1.1\r\n")),
                "{head}"
            );
            assert!(
                head.to_ascii_lowercase()
                    .contains("\r\nconnection: keep-alive\r\n")
            );
            let tls = peer.get_mut();
            assert_eq!(tls.conn.server_name(), Some("origin.test"));
            assert_eq!(tls.conn.alpn_protocol(), Some(b"http/1.1".as_slice()));
            assert_eq!(tls.conn.peer_certificates().unwrap()[0], *proxy.der());
            write!(
                tls,
                "HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\n{generation}-{sequence}"
            )
            .unwrap();
            tls.flush().unwrap();
            let mut response = String::new();
            client.read_to_string(&mut response).unwrap();
            assert!(response.starts_with("HTTP/1.1 200 "), "{response}");
            assert!(
                response.ends_with(&format!("\r\n\r\n{generation}-{sequence}")),
                "{response}"
            );
        };
        serve(first, 1);
        serve(request(2), 2);
        assert_eq!(
            origin.accept().unwrap_err().kind(),
            std::io::ErrorKind::WouldBlock
        );
    }
    control(&runtime, "stop");
    runtime.wait_exit();
}

#[test]
fn replacement_worker_rejects_changed_system_trust_until_reload() {
    let mut runtime = Runtime::new();
    let origin = TcpListener::bind("127.0.0.1:0").unwrap();
    let upstream = origin.local_addr().unwrap();
    let addr = address();
    // An implicit HTTPS policy must pin the generation's system roots even
    // before any upstream connection is opened.
    runtime.write(&format!(
        r#"
[process]
listen = []
workers = 1
[process.restart]
max_retries = 1
[modules.http]
listen = ["{addr}"]
[[modules.http.routes]]
path = "/api"
proxy_pass = "https://{upstream}"
[[modules.http.routes]]
path = "/health"
body = "ready"
"#
    ));
    // Restrict the system trust override to this master and its children.
    certificates(&runtime);
    runtime.child = Some(
        runtime
            .command()
            .arg("run")
            .env("SSL_CERT_FILE", runtime.dir.join("cert.pem"))
            .env_remove("SSL_CERT_DIR")
            .stderr(fs::File::create(runtime.dir.join("stderr.log")).unwrap())
            .spawn()
            .unwrap(),
    );
    runtime.wait_log("master: active generation=1");
    let pid = runtime
        .logs()
        .split_once("master: spawned generation=1 slot=0 pid=")
        .unwrap()
        .1
        .split_whitespace()
        .next()
        .unwrap()
        .parse()
        .unwrap();
    certificates(&runtime);
    super::windows::crash_worker(pid);
    runtime.wait_log("differ from the validated generation");
    runtime.wait_log("master: restart limit exhausted slot=0 generation=1");
    control(&runtime, "reload");
    runtime.wait_log("master: active generation=2");
    assert_eq!(super::fetch(addr, "/health"), "ready");
    control(&runtime, "stop");
    runtime.wait_exit();
}

fn udp_listener() -> SocketAddr {
    UdpSocket::bind("0.0.0.0:0").unwrap().local_addr().unwrap()
}

#[test]
fn quic_wildcard_reply_address_and_receive_ownership_survive_reload() {
    let mut runtime = Runtime::new();
    certificates(&runtime);
    let addr = udp_listener();
    // Use a fresh loopback alias. A warm route for 127.0.0.2 can hide
    // Winsock's first-reply failure for unassigned source addresses.
    let [hi, lo] = addr.port().to_be_bytes();
    let destination = SocketAddr::from(([127, hi, lo, 2], addr.port()));
    let config = config(addr, "v3", "ready");
    runtime.start(&config);
    for generation in 1..=2 {
        if generation == 2 {
            runtime.reload(&config);
            runtime.wait_log("master: active generation=2");
            runtime.wait_log("master: reaped generation=1 slot=0");
        }
        let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
        socket
            .set_read_timeout(Some(Duration::from_millis(300)))
            .unwrap();
        // Oversized UDP must not fail the worker before the subsequent
        // QUIC Version Negotiation request (unsupported version 2).
        socket.send_to(&[0; 2048], destination).unwrap();
        let mut probe = b"\xd0\x6b\x33\x43\xcf\x08original\x06client".to_vec();
        probe.resize(1200, 0);
        let mut response = [0; 128];
        // A stateless negotiation packet can be lost, even on loopback.
        // Bound retransmits and verify that the worker never had to restart.
        let deadline = Instant::now() + TIMEOUT;
        let (n, sender) = loop {
            socket.send_to(&probe, destination).unwrap();
            match socket.recv_from(&mut response) {
                Ok(reply) => break reply,
                Err(error)
                    if error.kind() == std::io::ErrorKind::TimedOut
                        && Instant::now() < deadline =>
                {
                    continue;
                }
                Err(error) => panic!("UDP generation {generation}: {error}\n{}", runtime.logs()),
            }
        };
        assert_eq!(sender, destination);
        assert_eq!(
            &response[..n],
            b"\xc0\0\0\0\0\x06client\x08original\0\0\0\x01"
        );
    }
    runtime.stop();
    assert!(
        !runtime.logs().contains("restart scheduled"),
        "{}",
        runtime.logs()
    );
}

#[test]
#[ignore = "requires PowerShell 7.4+ with System.Net.Quic support"]
fn verified_http3_get_over_msquic_before_and_after_reload() {
    let mut runtime = Runtime::new();
    certificates(&runtime);
    let addr = udp_listener();
    runtime.start(&config(addr, "v3", "first"));
    for expected in ["first", "second", "third"] {
        if expected == "second" {
            runtime.reload(&config(addr, "v3", expected));
            runtime.wait_log("master: active generation=2");
            runtime.wait_log("master: reaped generation=1 slot=0");
        } else if expected == "third" {
            runtime.write(&config(addr, "v3", expected));
            runtime.upgrade("third").wait();
            runtime.wait_for("HTTP/3 successor activation", || {
                runtime
                    .logs()
                    .matches("master: active generation=1")
                    .count()
                    == 2
            });
        }
        let response = Command::new("pwsh")
            .current_dir(&runtime.dir)
            .env("MAIA_TEST_UDP_PORT", addr.port().to_string())
            .args([
                "-NoProfile",
                "-NonInteractive",
                "-Command",
                include_str!("http3.ps1"),
            ])
            .output()
            .unwrap();
        assert!(response.status.success(), "{response:?}");
        assert_eq!(String::from_utf8(response.stdout).unwrap().trim(), expected);
    }
    runtime.stop();
}
