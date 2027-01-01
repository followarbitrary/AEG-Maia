use super::*;
use rustls::{HandshakeKind, quic};

const URI: &str = "provider://vault/edge";

struct Vault(Vec<CertificateDeclaration>);

impl Module for Vault {
    fn name(&self) -> &str {
        "vault"
    }

    fn certificate_providers(
        &self,
        _: Option<&toml::Value>,
    ) -> Result<Vec<CertificateDeclaration>, String> {
        Ok(self.0.clone())
    }
}

fn declaration() -> CertificateDeclaration {
    CertificateDeclaration {
        name: "edge".into(),
        server_names: vec!["localhost".into()],
        identity: [7; 32],
    }
}

fn dynamic_spec() -> TlsContextSpec {
    TlsContextSpec {
        certificate: URI.into(),
        private_key: URI.into(),
        server_names: vec!["LOCALHOST".into()],
        tcp_alpn: Some(vec![]),
        quic_alpn: Some(vec![b"h3".to_vec()]),
        quic_zero_rtt: true,
        ..Default::default()
    }
}

fn prepare(
    spec: TlsContextSpec,
    declarations: Vec<CertificateDeclaration>,
) -> Result<TlsContextManager, String> {
    let mut registry = Registry::new();
    // The consumer precedes the provider in the assembly.
    registry
        .register(Arc::new(Service("one", vec![spec])))
        .unwrap();
    registry.register(Arc::new(Vault(declarations))).unwrap();
    registry
        .validate_with_contexts(&Config::default())
        .map(|(_, tls)| tls)
}

fn pem(f: &Fixture) -> (Vec<u8>, Vec<u8>) {
    (
        std::fs::read(&f.profile.certificate).unwrap(),
        std::fs::read(&f.profile.private_key).unwrap(),
    )
}

#[test]
fn registry_requires_unambiguous_used_providers_covering_the_configured_names() {
    let f = Fixture::new();
    let base = dynamic_spec();
    base.validate_structure().unwrap();
    assert!(
        base.validate()
            .unwrap_err()
            .contains("unknown TLS provider")
    );
    for (cert, key) in [
        (URI, "key.pem"),
        ("cert.pem", URI),
        (URI, "provider://vault/other"),
        ("provider://vault/../b", "provider://vault/../b"),
        ("provider://vault", "provider://vault"),
        ("provider:///edge", "provider:///edge"),
        ("provider://vault/..", "provider://vault/.."),
    ] {
        let invalid = TlsContextSpec {
            certificate: cert.into(),
            private_key: key.into(),
            ..base.clone()
        };
        assert!(invalid.validate_structure().is_err());
    }
    assert!(prepare(base.clone(), vec![]).is_err());
    assert!(prepare(spec(&f), vec![declaration()]).is_err());
    assert!(prepare(base.clone(), vec![declaration(), declaration()]).is_err());
    for names in [
        vec![],
        vec!["other.example".into()],
        vec!["*.localhost".into()],
        vec!["localhost".into(), "LOCALHOST".into()],
    ] {
        let invalid = CertificateDeclaration {
            server_names: names,
            ..declaration()
        };
        assert!(prepare(base.clone(), vec![invalid]).is_err());
    }
    let mut extra = spec(&f);
    extra.sni.push(SniCertificateConfig {
        server_names: vec!["other.example".into()],
        certificate: URI.into(),
        private_key: URI.into(),
    });
    assert!(prepare(extra, vec![declaration()]).is_err());
    let tls = prepare(base, vec![declaration()]).unwrap();
    assert!(tls.publisher("other", "edge").is_err());
    assert!(tls.publisher("vault", "unknown").is_err());
}

fn selected(
    tls: &TlsContextManager,
    client: &Fixture,
    name: &'static str,
) -> Option<CertificateDer<'static>> {
    let tcp = tls.tcp("one", "edge").unwrap().server_config();
    let quic = tls.quic("one", "edge").unwrap().server_config();
    assert!(Arc::ptr_eq(&tcp.cert_resolver, &quic.cert_resolver));
    let mut client = rustls::ClientConnection::new(
        versioned_client_config(client, &rustls::version::TLS13),
        name.try_into().unwrap(),
    )
    .unwrap();
    let mut hello = vec![];
    client.write_tls(&mut hello).unwrap();
    let mut acceptor = rustls::server::Acceptor::default();
    acceptor.read_tls(&mut hello.as_slice()).unwrap();
    let accepted = acceptor.accept().unwrap().unwrap();
    tcp.cert_resolver
        .resolve(accepted.client_hello())
        .map(|key| key.cert[0].clone())
}

#[test]
fn pending_dynamic_sni_never_falls_back_and_publications_are_worker_local() {
    let fallback = Fixture::new();
    let issued = Fixture::new();
    let (cert, key) = pem(&issued);
    let mut mixed = spec(&fallback);
    mixed.sni.push(SniCertificateConfig {
        server_names: vec!["LOCALHOST".into()],
        certificate: URI.into(),
        private_key: URI.into(),
    });
    let template = prepare(mixed.clone(), vec![declaration()]).unwrap();
    let digest = template.certificate_digest();
    let other = CertificateDeclaration {
        identity: [8; 32],
        ..declaration()
    };
    assert_ne!(
        prepare(mixed, vec![other]).unwrap().certificate_digest(),
        digest
    );
    std::fs::remove_file(&fallback.profile.private_key).unwrap();
    let a = template.for_worker().unwrap();
    let b = template.for_worker().unwrap();
    let publisher = a.publisher("vault", "edge").unwrap();
    assert_eq!(selected(&a, &fallback, "localhost"), None);
    assert_eq!(
        selected(&a, &fallback, "other.example"),
        Some(fallback.certificate.clone())
    );
    publisher.publish(1, &cert, &key).unwrap();
    assert_eq!(a.certificate_digest(), digest);
    assert_eq!(selected(&template, &fallback, "localhost"), None);
    assert_eq!(selected(&b, &fallback, "localhost"), None);
    assert_eq!(
        selected(&a, &fallback, "localhost"),
        Some(issued.certificate.clone())
    );
    let next = Fixture::new();
    let (cert, key) = pem(&next);
    publisher.publish(2, &cert, &key).unwrap();
    assert_eq!(
        selected(&a, &fallback, "localhost"),
        Some(next.certificate.clone())
    );
    publisher.withdraw(3).unwrap();
    assert_eq!(selected(&a, &fallback, "localhost"), None);
    assert_eq!(
        selected(&a, &fallback, "other.example"),
        Some(fallback.certificate.clone())
    );
}

#[test]
fn published_chain_expires_at_the_first_not_after_without_a_timer() {
    let tls = prepare(dynamic_spec(), vec![declaration()]).unwrap();
    let publisher = tls.publisher("vault", "edge").unwrap();
    let f = Fixture::new();
    let (mut chain, key) = pem(&f);
    let mut params = rcgen::CertificateParams::default();
    params.not_before = rcgen::date_time_ymd(2004, 1, 1);
    params.not_after = rcgen::date_time_ymd(2080, 1, 1);
    let start = params.not_before.unix_timestamp() as u64;
    let end = params.not_after.unix_timestamp() as u64;
    let intermediate = params
        .self_signed(&rcgen::KeyPair::generate().unwrap())
        .unwrap();
    chain.extend_from_slice(intermediate.pem().as_bytes());
    publisher.publish(1, &chain, &key).unwrap();
    assert!(publisher.current_at(start - 1).is_none());
    assert!(publisher.current_at(start).is_some());
    assert!(publisher.current_at(end - 1).is_some());
    assert!(publisher.current_at(end).is_none());
}

#[test]
fn invalid_and_stale_changes_preserve_the_last_good_snapshot() {
    let tls = prepare(dynamic_spec(), vec![declaration()]).unwrap();
    let one = Fixture::new();
    let (cert, key) = pem(&one);
    let publisher = tls.publisher("vault", "edge").unwrap();
    assert!(publisher.publish(0, &cert, &key).is_err());
    publisher.publish(1, &cert, &key).unwrap();
    assert!(publisher.withdraw(1).is_err());
    assert!(
        publisher
            .publish(2, &cert, &pem(&Fixture::new()).1)
            .is_err()
    );
    assert!(publisher.publish(2, &cert, &key.repeat(2)).is_err());
    assert!(
        publisher
            .publish(2, &vec![0; 1024 * 1024 + 1], &key)
            .is_err()
    );
    assert!(validate_certificate(&cert, &key, &["wrong.example".into()]).is_err());
    for (start, end) in [(2001, 2002), (2090, 2091)] {
        let key = rcgen::KeyPair::generate().unwrap();
        let mut params = rcgen::CertificateParams::new(vec!["localhost".into()]).unwrap();
        params.not_before = rcgen::date_time_ymd(start, 1, 1);
        params.not_after = rcgen::date_time_ymd(end, 1, 1);
        let chain = params.self_signed(&key).unwrap().pem();
        let key = key.serialize_pem();
        let err = publisher
            .publish(2, chain.as_bytes(), key.as_bytes())
            .unwrap_err();
        assert!(err.contains("not currently valid"), "{err}");
    }
    let tcp = tls.tcp("one", "default").unwrap().server_config();
    session_handshake(
        tcp.clone(),
        versioned_client_config(&one, &rustls::version::TLS13),
        HandshakeKind::Full,
    );
    publisher.withdraw(2).unwrap();
    assert!(publisher.publish(1, &cert, &key).is_err());
    assert!(publisher.publish(2, &cert, &key).is_err());
    publisher.publish(3, &cert, &key).unwrap();
}

#[test]
fn rotation_and_withdrawal_invalidate_tls12_and_tls13_sessions() {
    let f = Fixture::new();
    let (cert, key) = pem(&f);
    for version in [&rustls::version::TLS12, &rustls::version::TLS13] {
        for withdraw in [false, true] {
            let tls = prepare(dynamic_spec(), vec![declaration()])
                .unwrap()
                .for_worker()
                .unwrap();
            let publisher = tls.publisher("vault", "edge").unwrap();
            publisher.publish(1, &cert, &key).unwrap();
            let tcp = tls.tcp("one", "default").unwrap().server_config().clone();
            let client = versioned_client_config(&f, version);
            session_handshake(tcp.clone(), client.clone(), HandshakeKind::Full);
            assert!(publisher.publish(2, b"invalid", &key).is_err());
            session_handshake(tcp.clone(), client.clone(), HandshakeKind::Resumed);
            if withdraw {
                publisher.withdraw(2).unwrap();
            }
            publisher.publish(3, &cert, &key).unwrap();
            // A late Finished from the previous key must not plant a new session.
            assert!(!tcp.session_storage.put(vec![1], vec![2]));
            session_handshake(tcp, client, HandshakeKind::Full);
        }
    }
}

fn quic_handshake(
    server: Arc<rustls::ServerConfig>,
    client: Arc<rustls::ClientConfig>,
    offered: bool,
    resumed: bool,
) {
    use quic::{KeyChange, Space, Version};
    let mut client =
        quic::ClientConnection::new(client, Version::V1, "localhost".try_into().unwrap(), vec![])
            .unwrap();
    let mut server = quic::ServerConnection::new(server, Version::V1, vec![]).unwrap();
    let mut buf = Vec::new();
    assert!(client.write_hs(&mut buf).is_none());
    assert_eq!(client.zero_rtt_keys().is_some(), offered);
    server.read_hs_in_space(&buf, Space::Initial).unwrap();
    assert_eq!(server.zero_rtt_keys().is_some(), resumed);
    buf.clear();
    assert!(matches!(
        server.write_hs(&mut buf),
        Some(KeyChange::Handshake { .. })
    ));
    client.read_hs_in_space(&buf, Space::Initial).unwrap();
    buf.clear();
    assert!(matches!(
        client.write_hs(&mut buf),
        Some(KeyChange::Handshake { .. })
    ));
    assert!(buf.is_empty());
    assert!(matches!(
        server.write_hs(&mut buf),
        Some(KeyChange::OneRtt { .. })
    ));
    client.read_hs_in_space(&buf, Space::Handshake).unwrap();
    buf.clear();
    assert!(matches!(
        client.write_hs(&mut buf),
        Some(KeyChange::OneRtt { .. })
    ));
    server.read_hs_in_space(&buf, Space::Handshake).unwrap();
    buf.clear();
    assert!(server.write_hs(&mut buf).is_none());
    if !buf.is_empty() {
        client
            .read_hs_in_space(&buf, Space::ApplicationData)
            .unwrap();
    }
    assert!(!client.is_handshaking() && !server.is_handshaking());
    assert_eq!(client.is_early_data_accepted(), resumed);
    assert_eq!(
        client.handshake_kind() == Some(HandshakeKind::Resumed),
        resumed
    );
}

#[test]
fn rotation_rejects_old_quic_zero_rtt_and_falls_back_to_a_full_handshake() {
    let tls = prepare(dynamic_spec(), vec![declaration()])
        .unwrap()
        .for_worker()
        .unwrap();
    let publisher = tls.publisher("vault", "edge").unwrap();
    let f = Fixture::new();
    let (cert, key) = pem(&f);
    publisher.publish(1, &cert, &key).unwrap();
    let server = tls.quic("one", "default").unwrap().server_config().clone();
    let mut client = versioned_client_config(&f, &rustls::version::TLS13);
    Arc::make_mut(&mut client).enable_early_data = true;
    Arc::make_mut(&mut client).alpn_protocols = vec![b"h3".to_vec()];
    quic_handshake(server.clone(), client.clone(), false, false);
    quic_handshake(server.clone(), client.clone(), true, true);
    publisher.publish(2, &cert, &key).unwrap();
    quic_handshake(server, client, true, false);
}
