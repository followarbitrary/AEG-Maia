use super::*;
use aeg_maia::net::tls::{ClientTlsPolicy, TlsContextManager};
use rcgen::{CertificateParams, ExtendedKeyUsagePurpose, KeyPair};

fn identity(directory: &Path, name: &str) -> ClientTlsPolicy {
    let (issuer, issuer_key) = upstream_tls::issue_ca(directory, &format!("{name}-ca.pem"));
    let key = KeyPair::generate().unwrap();
    let mut params = CertificateParams::new(vec!["peer.test".into()]).unwrap();
    params
        .extended_key_usages
        .push(ExtendedKeyUsagePurpose::ClientAuth);
    let leaf = params.signed_by(&key, &issuer, &issuer_key).unwrap();
    let certificate = directory.join(format!("{name}.pem"));
    let private_key = directory.join(format!("{name}-key.pem"));
    fs::write(&certificate, leaf.pem()).unwrap();
    fs::write(&private_key, key.serialize_pem()).unwrap();
    ClientTlsPolicy {
        client_cert: Some(certificate.to_str().unwrap().into()),
        client_key: Some(private_key.to_str().unwrap().into()),
        ..Default::default()
    }
}

fn request(runtime: &Runtime, auth: &ClientTlsPolicy, allowed: bool) {
    let auth = ClientTlsPolicy {
        ca_file: Some(
            runtime
                .directory
                .0
                .join("wildcard.pem")
                .to_str()
                .unwrap()
                .into(),
        ),
        ..auth.clone()
    };
    let client = TlsContextManager::default()
        .client_tcp(&auth, "api.edge.test", b"http/1.1")
        .unwrap();
    let tls =
        rustls::ClientConnection::new(client.client_config().clone(), client.server_name().clone())
            .unwrap();
    let mut stream = TlsClient::new(tls, runtime.connect());
    let mut response = String::new();
    let result = stream
        .write_all(b"GET /health HTTP/1.1\r\nHost: api.edge.test\r\nConnection: close\r\n\r\n")
        .and_then(|_| stream.flush())
        .and_then(|_| stream.read_to_string(&mut response));
    if allowed {
        result.unwrap();
        assert!(response.starts_with("HTTP/1.1 200 "), "{response}");
        assert!(response.ends_with("\r\n\r\nok"), "{response}");
    } else {
        assert!(response.is_empty(), "{response}");
        if let Err(error) = result {
            assert!(
                matches!(
                    error.kind(),
                    io::ErrorKind::UnexpectedEof
                        | io::ErrorKind::ConnectionReset
                        | io::ErrorKind::InvalidData
                        | io::ErrorKind::BrokenPipe
                ),
                "{error}"
            );
        }
    }
}

#[test]
fn per_listener_plain_http_and_https_follow_their_own_protocols_across_reload() {
    const GET: &[u8] = b"GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
    let directory = TempDirectory::new();
    certificates(&directory.0);
    let http = TcpListener::bind("127.0.0.1:0").unwrap();
    let https = TcpListener::bind("127.0.0.1:0").unwrap();
    let plain = http.local_addr().unwrap();
    let secure = https.local_addr().unwrap();
    let base = |dir: &Path, body: &str| {
        configuration(dir, secure, body).replace(&format!("listen = [\"{secure}\"]\n"), "")
    };
    // The mixed HTTPS listener must use ALPN even without module-level TLS.
    let first = base(&directory.0, "first")
        .replace("[modules.http.tls", "[modules.http.listeners.tls")
        .replace(
            "[modules.http.listeners.tls]",
            &format!(
                r#"[[modules.http.listeners]]
address = "{plain}"
versions = ["v1"]
[[modules.http.listeners]]
address = "{secure}"
versions = ["v1", "v2"]
[modules.http.listeners.tls]"#
            ),
        );
    fs::write(directory.0.join("https.toml"), first).unwrap();
    drop((http, https));
    let mut runtime = Runtime::launch(directory, secure, &[]);
    let check_both = |runtime: &Runtime, body: &str| {
        let mut http = Runtime::connect_to(plain);
        http.write_all(GET).unwrap();
        let mut response = String::new();
        http.read_to_string(&mut response).unwrap();
        assert!(response.starts_with("HTTP/1.1 200 "), "{response}");
        assert_eq!(response.split_once("\r\n\r\n").unwrap().1, body);

        check_h2_tls_health(runtime, body);
        let mut wrong_port = runtime.connect();
        wrong_port.write_all(GET).unwrap();
        assert_closed(&mut wrong_port);
    };
    check_both(&runtime, "first");
    runtime.health("first");

    // Reuse both sockets in reversed order. Only the cleartext listener
    // should sniff the preface, even with a module-level TLS default.
    let second = base(&runtime.directory.0, "second")
        + &format!(
            r#"[[modules.http.listeners]]
address = "{secure}"
versions = ["v2"]
[[modules.http.listeners]]
address = "{plain}"
versions = ["v1", "v2"]
tls = false
"#
        );
    runtime.reload(&second);
    runtime.wait_log("master: active generation=2");
    runtime.wait_log("master: reaped generation=1 ");
    check_both(&runtime, "second");
    {
        let mut h2c = h2_client::H2Client::new(Runtime::connect_to(plain), false);
        h2c.request(1, "GET", "localhost", "/health");
        assert_eq!(h2c.body(1), b"second");
    }
    assert_h2_alpn_required(&runtime);

    // Inline listeners opt into the shared certificate explicitly. Omitting
    // tls on the first entry must keep it cleartext across the reload.
    let third = configuration(&runtime.directory.0, secure, "third").replace(
        &format!("listen = [\"{secure}\"]"),
        &format!(
            r#"listen = [
    {{ address = "{plain}" }},
    {{ address = "{secure}", versions = ["v1", "v2"], tls = true }},
]"#
        ),
    );
    runtime.reload(&third);
    runtime.wait_log("master: active generation=3");
    runtime.wait_log("master: reaped generation=2 ");
    check_both(&runtime, "third");
    runtime.health("third");
    stop(&mut runtime);
}

#[test]
fn wildcard_sni_enforces_client_trust_across_reload() {
    exercise_rotation(false);
}

#[test]
#[ignore = "requires Linux root with permission to drop worker UID/GID"]
fn unprivileged_worker_uses_root_only_mtls_files_and_logs() {
    // SAFETY: geteuid reads the current effective user ID.
    assert_eq!(unsafe { libc::geteuid() }, 0);
    exercise_rotation(true);
}

fn verify_identity(runtime: &Runtime, generation: u64) {
    let events = runtime.events();
    let marker = format!("master: spawned generation={generation} ");
    let record = events.lines().find(|line| line.contains(&marker)).unwrap();
    let pid: u32 = record
        .split_once(" pid=")
        .unwrap()
        .1
        .split_whitespace()
        .next()
        .unwrap()
        .parse()
        .unwrap();
    let status = fs::read_to_string(format!("/proc/{pid}/status")).unwrap();
    for prefix in ["Uid:", "Gid:"] {
        let ids = status
            .lines()
            .find_map(|line| line.strip_prefix(prefix))
            .unwrap();
        assert_eq!(ids.split_whitespace().collect::<Vec<_>>(), ["65534"; 4]);
    }
}

fn exercise_rotation(drop_worker: bool) {
    use std::os::unix::fs::PermissionsExt;
    let directory = TempDirectory::new();
    fs::set_permissions(&directory.0, fs::Permissions::from_mode(0o700)).unwrap();
    certificates(&directory.0);
    let wildcard = rcgen::generate_simple_self_signed(vec!["*.edge.test".into()]).unwrap();
    fs::write(directory.0.join("wildcard.pem"), wildcard.cert.pem()).unwrap();
    fs::write(
        directory.0.join("wildcard-key.pem"),
        wildcard.key_pair.serialize_pem(),
    )
    .unwrap();
    let old = identity(&directory.0, "old");
    let new = identity(&directory.0, "new");
    let anonymous = ClientTlsPolicy::default();
    let tcp = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = tcp.local_addr().unwrap();
    let config = configuration(&directory.0, address, "ok").replace(
        "handshake_timeout_ms = 500",
        "handshake_timeout_ms = 5000\nclient_auth = 'required'\nclient_ca_file = 'old-ca.pem'",
    ) + r#"
[[modules.http.tls.sni]]
server_names = ["*.edge.test"]
certificate = "wildcard.pem"
private_key = "wildcard-key.pem"
"#;
    let config = if drop_worker {
        config.replace(
            "[process]",
            "[process]\nworker_identity = { uid = 65534, gid = 65534 }",
        )
    } else {
        config
    };
    fs::write(directory.0.join("https.toml"), &config).unwrap();
    drop(tcp);
    let mut runtime = Runtime::launch(directory, address, &[]);
    if drop_worker {
        verify_identity(&runtime, 1);
    }
    request(&runtime, &anonymous, false);
    request(&runtime, &new, false);
    request(&runtime, &old, true);
    runtime.wait_log("|status=200|TLS|sni=api.edge.test|alpn=http/1.1|");

    if drop_worker {
        // The worker cannot traverse this root-only directory. Only the
        // supervisor can open the replacement and pass its descriptor.
        let log = runtime.directory.0.join("runtime-logs/events.log");
        fs::rename(&log, log.with_extension("old")).unwrap();
        runtime.master.signal(libc::SIGUSR2);
        runtime.wait_log("master: reopened 1 log file");
        request(&runtime, &old, true);
        runtime.wait_log("|status=200|TLS|sni=api.edge.test|alpn=http/1.1|");
    }

    // A failed CA rotation keeps the previous worker's trust set intact.
    let ca = runtime.directory.0.join("old-ca.pem");
    fs::write(&ca, "invalid").unwrap();
    runtime.master.signal(libc::SIGHUP);
    let events = runtime.wait_log("master: reload rejected:");
    assert!(events.contains("client_ca_file"), "{events}");
    request(&runtime, &old, true);
    fs::copy(runtime.directory.0.join("new-ca.pem"), ca).unwrap();
    runtime.master.signal(libc::SIGHUP);
    runtime.wait_log("master: active generation=2");
    runtime.wait_log("master: reaped generation=1 ");
    if drop_worker {
        verify_identity(&runtime, 2);
    }
    request(&runtime, &old, false);
    request(&runtime, &new, true);
    stop(&mut runtime);
}

#[cfg(feature = "quic-client")]
#[test]
fn http3_mtls_records_authenticated_client() {
    use ring::digest::{SHA256, digest};
    use std::fmt::Write as _;

    let directory = TempDirectory::new();
    certificates(&directory.0);
    let auth = ClientTlsPolicy {
        ca_file: Some(directory.0.join("cert.pem").to_str().unwrap().into()),
        ..identity(&directory.0, "peer")
    };
    let pem = fs::read(auth.client_cert.as_ref().unwrap()).unwrap();
    let certs = aeg_maia::net::tls::parse_certificates(&pem).unwrap();
    let mut marker = String::from("|peer-sha256=");
    for byte in digest(&SHA256, certs[0].as_ref()).as_ref() {
        write!(marker, "{byte:02x}").unwrap();
    }
    marker.push('|');

    let tls = TlsContextManager::default()
        .client_quic(&auth, "localhost", b"h3")
        .unwrap();
    let udp = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let address = udp.local_addr().unwrap();
    let config = configuration(&directory.0, address, "ok")
        .replace("version = \"v1\"", "version = \"v3\"")
        .replace("|ENDTLS|", "|peer-sha256={tls_client_cert_sha256}|ENDTLS|")
        .replace(
            "handshake_timeout_ms = 500",
            "handshake_timeout_ms = 5000\nclient_auth = 'required'\nclient_ca_file = 'peer-ca.pem'",
        );
    fs::write(directory.0.join("https.toml"), config).unwrap();
    drop(udp);
    let mut runtime = Runtime::launch(directory, address, &[]);
    let mut client = quic_workers::connect(address, tls.client_config().clone());
    let id = quic_workers::get(&mut client, b"/health");
    assert_eq!(quic_workers::response(&mut client, id), b"ok");
    runtime.wait_log(&marker);
    stop(&mut runtime);
}
