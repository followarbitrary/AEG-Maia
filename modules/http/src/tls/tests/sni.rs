use super::*;

mod replay;

fn entry(fixture: &Fixture, names: &[&str]) -> SniCertificateConfig {
    SniCertificateConfig {
        server_names: names.iter().map(|s| s.to_string()).collect(),
        certificate: fixture.tls.certificate.clone(),
        private_key: fixture.tls.private_key.clone(),
    }
}

fn client_config(fixtures: &[&Fixture], sni: bool) -> Arc<rustls::ClientConfig> {
    let mut roots = rustls::RootCertStore::empty();
    for fixture in fixtures {
        roots
            .add(
                load_certified_key(&fixture.tls.certificate, &fixture.tls.private_key)
                    .unwrap()
                    .cert[0]
                    .clone(),
            )
            .unwrap();
    }
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let mut client = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    client.enable_sni = sni;
    client.alpn_protocols = vec![b"http/1.1".to_vec()];
    Arc::new(client)
}

// Real rustls handshakes over in-memory ciphertext, including post-handshake
// tickets. No network, global crypto provider, or custom verification bypass.
fn handshake(
    server: Arc<rustls::ServerConfig>,
    client: Arc<rustls::ClientConfig>,
    name: &str,
) -> Result<(rustls::ClientConnection, rustls::ServerConnection), String> {
    let name = rustls::pki_types::ServerName::try_from(name.to_string()).unwrap();
    let mut client = rustls::ClientConnection::new(client, name).unwrap();
    let mut server = rustls::ServerConnection::new(server).unwrap();
    for _ in 0..32 {
        let mut progressed = false;
        while client.wants_write() {
            let mut wire = Vec::new();
            client.write_tls(&mut wire).map_err(|e| e.to_string())?;
            server
                .read_tls(&mut wire.as_slice())
                .map_err(|e| e.to_string())?;
            server.process_new_packets().map_err(|e| e.to_string())?;
            progressed = true;
        }
        while server.wants_write() {
            let mut wire = Vec::new();
            server.write_tls(&mut wire).map_err(|e| e.to_string())?;
            client
                .read_tls(&mut wire.as_slice())
                .map_err(|e| e.to_string())?;
            client.process_new_packets().map_err(|e| e.to_string())?;
            progressed = true;
        }
        if !progressed {
            assert!(!client.is_handshaking() && !server.is_handshaking());
            return Ok((client, server));
        }
    }
    panic!("TLS handshake did not quiesce");
}

fn assert_certificate(client: &rustls::ClientConnection, fixture: &Fixture) {
    let expected = load_certified_key(&fixture.tls.certificate, &fixture.tls.private_key).unwrap();
    assert_eq!(client.peer_certificates().unwrap()[0], expected.cert[0]);
    assert_eq!(client.alpn_protocol(), Some(b"http/1.1".as_slice()));
}

#[test]
fn real_sni_selects_exact_normalized_names_and_default_certificate() {
    let mut default = Fixture::new();
    let other = Fixture::new();
    default.tls.server_names = vec!["DEFAULT.EXAMPLE".into()];
    default.tls.sni = vec![entry(&other, &["OTHER.Example"])];
    let server = default.tls.load().unwrap();
    for (name, expected) in [
        ("default.example", &default),
        ("OTHER.EXAMPLE", &other),
        ("unknown.example", &default),
    ] {
        let (client, _) = handshake(
            server.clone(),
            client_config(&[&default, &other], true),
            name,
        )
        .unwrap();
        assert_certificate(&client, expected);
    }
    let (client, _) = handshake(
        server,
        client_config(&[&default, &other], false),
        "localhost",
    )
    .unwrap();
    assert_certificate(&client, &default);
}

#[test]
fn unknown_and_missing_sni_rejection_are_independent() {
    let mut default = Fixture::new();
    let other = Fixture::new();
    default.tls.sni = vec![entry(&other, &["other.example"])];
    default.tls.unknown_sni = SniPolicy::Reject;
    let server = default.tls.load().unwrap();
    // An unlisted name is rejected even though a default certificate exists.
    assert!(
        handshake(
            server.clone(),
            client_config(&[&default, &other], true),
            "default.example"
        )
        .is_err()
    );
    assert!(
        handshake(
            server.clone(),
            client_config(&[&default, &other], true),
            "other.example"
        )
        .is_ok()
    );
    assert!(
        handshake(
            server,
            client_config(&[&default, &other], false),
            "localhost"
        )
        .is_ok()
    );
    default.tls.server_names = vec!["default.example".into()];
    default.tls.missing_sni = SniPolicy::Reject;
    let server = default.tls.load().unwrap();
    assert!(
        handshake(
            server.clone(),
            client_config(&[&default, &other], true),
            "default.example"
        )
        .is_ok()
    );
    assert!(
        handshake(
            server.clone(),
            client_config(&[&default, &other], false),
            "localhost"
        )
        .is_err()
    );
    default.tls.unknown_sni = SniPolicy::Fallback;
    let server = default.tls.load().unwrap();
    assert!(
        handshake(
            server.clone(),
            client_config(&[&default, &other], true),
            "unknown.example"
        )
        .is_ok()
    );
    assert!(
        handshake(
            server,
            client_config(&[&default, &other], false),
            "localhost"
        )
        .is_err()
    );
}

#[test]
fn sni_parse_and_dns_validation_are_strict() {
    let base = "[tls]\ncertificate='x'\nprivate_key='y'\n";
    let valid = format!(
        "{base}server_names=['Default.Example']\nunknown_sni='reject'\nmissing_sni='fallback'\n[[tls.sni]]\nserver_names=['other.example']\ncertificate='c'\nprivate_key='k'"
    );
    let config = parse(&valid).unwrap().tls.unwrap();
    assert_eq!(config.sni.len(), 1);
    assert_eq!(config.unknown_sni, SniPolicy::Reject);
    for name in [
        "",
        "127.0.0.1",
        "a.123",
        "a.0xff",
        "123",
        "999.999.999.999",
        "::1",
        "[::1]",
        "host:443",
        "*.example",
        "-a.example",
        "a-.example",
        "a..example",
        "a.example.",
        "a_b.example",
        "é.example",
        " a.example",
    ] {
        let text = format!("{base}server_names=[{}]", toml::Value::String(name.into()));
        assert!(parse(&text).is_err(), "accepted {name:?}");
    }
    for name in [
        format!("{}.example", "a".repeat(64)),
        vec!["a".repeat(63); 4].join("."),
    ] {
        let text = format!("{base}server_names=[{}]", toml::Value::String(name));
        assert!(parse(&text).is_err());
    }
    let max = format!(
        "{}.{}.{}.{}",
        "a".repeat(63),
        "b".repeat(63),
        "c".repeat(63),
        "d".repeat(61)
    );
    assert_eq!(max.len(), 253);
    assert!(parse(&format!("{base}server_names=['{max}']")).is_ok());
    for suffix in [
        "unknown_sni='deny'",
        "missing_sni=true",
        "server_names=['A.example','a.example']",
        "[[tls.sni]]\nserver_names=[]\ncertificate='c'\nprivate_key='k'",
        "[[tls.sni]]\ncertificate='c'\nprivate_key='k'",
        "[[tls.sni]]\nserver_names=['a.example']\ncertificate='c'",
        "[[tls.sni]]\nserver_names=['A.example','a.example']\ncertificate='c'\nprivate_key='k'",
        "server_names=['A.example']\n[[tls.sni]]\nserver_names=['a.example']\ncertificate='c'\nprivate_key='k'",
        "[[tls.sni]]\nserver_names=['a.example']\ncertificate='c'\nprivate_key='k'\n[[tls.sni]]\nserver_names=['A.example']\ncertificate='c'\nprivate_key='k'",
    ] {
        assert!(
            parse(&format!("{base}{suffix}")).is_err(),
            "accepted {suffix}"
        );
    }
    let mut tls = Fixture::new().tls.clone();
    tls.sni = (0..129)
        .map(|i| SniCertificateConfig {
            server_names: vec![format!("host{i}.example")],
            certificate: "x".into(),
            private_key: "y".into(),
        })
        .collect();
    assert!(tls.validate_structure().is_err());
    tls.sni.pop();
    tls.validate_structure().unwrap();
}

#[test]
fn validation_checks_every_sni_certificate_and_key_before_startup() {
    let default = Fixture::new();
    let other = Fixture::new();
    let mismatched = Fixture::new();
    let mut config = default.config();
    let tls = config
        .modules
        .get_mut("http")
        .unwrap()
        .as_table_mut()
        .unwrap()
        .get_mut("tls")
        .unwrap()
        .as_table_mut()
        .unwrap();
    tls.insert(
        "sni".into(),
        toml::Value::Array(vec![toml::Value::Table(toml::toml! {
            server_names = ["other.example"]
            certificate = (other.tls.certificate.clone())
            private_key = (other.tls.private_key.clone())
        })]),
    );
    http_registry().validate(&config).unwrap();
    let cert = std::fs::read(&other.tls.certificate).unwrap();
    let key = std::fs::read(&other.tls.private_key).unwrap();
    for bad in [b"invalid certificate".to_vec(), vec![b'x'; 1024 * 1024 + 1]] {
        std::fs::write(&other.tls.certificate, bad).unwrap();
        assert!(
            http_registry()
                .validate(&config)
                .unwrap_err()
                .contains("sni[0]")
        );
    }
    std::fs::write(&other.tls.certificate, cert).unwrap();
    for bad in [
        b"invalid key".to_vec(),
        std::fs::read(&mismatched.tls.private_key).unwrap(),
    ] {
        std::fs::write(&other.tls.private_key, bad).unwrap();
        assert!(
            http_registry()
                .validate(&config)
                .unwrap_err()
                .contains("sni[0]")
        );
    }
    std::fs::write(&other.tls.private_key, key).unwrap();
    std::fs::remove_file(&other.tls.private_key).unwrap();
    assert!(http_registry().validate(&config).is_err());
}

#[test]
fn session_configuration_defaults_bounds_and_core_effects() {
    let base = "[tls]\ncertificate='x'\nprivate_key='y'\n";
    let defaults = parse(base).unwrap().tls.unwrap().session;
    assert!(defaults.enabled);
    assert_eq!(
        (
            defaults.capacity,
            defaults.lifetime_secs,
            defaults.tls13_tickets
        ),
        (256, 86400, 2)
    );
    for suffix in [
        "capacity=0",
        "capacity=65537",
        "lifetime_secs=0",
        "lifetime_secs=604801",
        "tls13_tickets=9",
        "capacity=-1",
        "lifetime_secs='1'",
        "tls13_tickets=true",
        "unknown=1",
    ] {
        assert!(
            parse(&format!("{base}[tls.session]\nenabled=false\n{suffix}")).is_err(),
            "accepted {suffix}"
        );
    }
    for suffix in [
        "capacity=1\nlifetime_secs=1\ntls13_tickets=0",
        "capacity=65536\nlifetime_secs=604800\ntls13_tickets=8",
    ] {
        assert!(parse(&format!("{base}[tls.session]\n{suffix}")).is_ok());
    }
    let mut fixture = Fixture::new();
    let server = fixture.tls.load().unwrap();
    assert!(server.session_storage.can_cache());
    assert_eq!(server.send_tls13_tickets, 2);
    assert!(!server.ticketer.enabled());
    fixture.tls.session.enabled = false;
    let server = fixture.tls.load().unwrap();
    assert!(!server.session_storage.can_cache());
    assert_eq!(server.send_tls13_tickets, 0);
}

#[test]
fn sessions_resume_only_for_same_sni_and_same_worker_configuration() {
    let mut default = Fixture::new();
    let other = Fixture::new();
    default.tls.server_names = vec!["default.example".into()];
    default.tls.sni = vec![entry(&other, &["other.example"])];
    let server = default.tls.load().unwrap();
    let client = client_config(&[&default, &other], true);
    let (_, first) = handshake(server.clone(), client.clone(), "default.example").unwrap();
    assert_eq!(first.handshake_kind(), Some(rustls::HandshakeKind::Full));
    let (_, resumed) = handshake(server.clone(), client.clone(), "default.example").unwrap();
    assert_eq!(
        resumed.handshake_kind(),
        Some(rustls::HandshakeKind::Resumed)
    );
    let (peer, other_first) = handshake(server, client.clone(), "other.example").unwrap();
    assert_eq!(
        other_first.handshake_kind(),
        Some(rustls::HandshakeKind::Full)
    );
    assert_certificate(&peer, &other);
    // Loading configuration for another worker creates a fresh core cache.
    let (_, fresh) = handshake(
        default.tls.load().unwrap(),
        client.clone(),
        "default.example",
    )
    .unwrap();
    assert_eq!(fresh.handshake_kind(), Some(rustls::HandshakeKind::Full));
    default.tls.session.enabled = false;
    let server = default.tls.load().unwrap();
    let client = client_config(&[&default, &other], true);
    for _ in 0..2 {
        let (_, disabled) = handshake(server.clone(), client.clone(), "default.example").unwrap();
        assert_eq!(disabled.handshake_kind(), Some(rustls::HandshakeKind::Full));
    }
}
