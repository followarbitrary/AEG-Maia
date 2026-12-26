use super::*;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

impl ClientTlsPolicy {
    fn load(&self, host: &str) -> Result<TcpClientTlsContext, String> {
        TlsContextManager::default().client_tcp(self, host, b"http/1.1")
    }
}

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "maia-client-tls-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn policy(&self, filename: &str, pem: impl AsRef<[u8]>) -> ClientTlsPolicy {
        let file = self.0.join(filename);
        fs::write(&file, pem).unwrap();
        ClientTlsPolicy {
            ca_file: Some(file.to_string_lossy().into_owned()),
            ..Default::default()
        }
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn validates_options_without_opening_files() {
    let mut policy: ClientTlsPolicy = toml::from_str("ca_file = 'missing/roots.pem'").unwrap();
    assert_eq!(policy.handshake_timeout_ms, 5000);
    assert!(policy.server_name.is_none());
    assert!(policy.verify);
    assert!(
        !toml::from_str::<ClientTlsPolicy>("verify = false")
            .unwrap()
            .verify
    );
    assert!(toml::from_str::<ClientTlsPolicy>("unknown = false").is_err());
    for incomplete in ["client_cert = 'cert.pem'", "client_key = 'key.pem'"] {
        let incomplete: ClientTlsPolicy = toml::from_str(incomplete).unwrap();
        assert!(incomplete.validate_structure().is_err());
    }
    let mut client: ClientTlsPolicy =
        toml::from_str("client_cert = 'cert.pem'\nclient_key = 'key.pem'").unwrap();
    client.validate_structure().unwrap();
    client.client_key = Some("".into());
    assert!(client.validate_structure().is_err());
    for timeout in [1, 300000] {
        policy.handshake_timeout_ms = timeout;
        policy.validate_structure().unwrap();
    }
    for timeout in [0, 300001] {
        policy.handshake_timeout_ms = timeout;
        assert!(policy.validate_structure().is_err());
    }
    policy.handshake_timeout_ms = 5000;
    for path in ["", "  ", "a\0b", &"a".repeat(4097)] {
        policy.ca_file = Some(path.into());
        assert!(policy.validate_structure().is_err());
    }
    policy.ca_file = None;
    for name in [
        "",
        " api.test",
        "api:443",
        "*.test",
        "api.",
        "api..test",
        "api_test",
        "bad-.test",
        "-bad.test",
        "127.0.0.1",
        "::1",
        "[::1]",
        "例子.test",
        &"x".repeat(64),
    ] {
        policy.server_name = Some(name.into());
        assert!(policy.validate_structure().is_err(), "{name}");
    }
}

#[test]
fn default_trust_reuses_system_roots_or_fails_closed() {
    let policy = ClientTlsPolicy::default();
    policy.validate_files().unwrap();
    let manager = TlsContextManager::default();
    let tls = manager.client_tcp(&policy, "up.test", b"stream");
    let mut cache = manager.clients.cache.lock().unwrap();
    match cache.system_roots() {
        Ok(roots) => {
            assert!(!roots.is_empty());
            assert!(Arc::ptr_eq(&roots, &cache.system_roots().unwrap()));
            let key = tls.unwrap().key;
            assert!(key.trust.verify);
            assert!(key.trust.ca_sha256.is_none());
        }
        // Minimal images need not provide any trust anchors.
        Err(error) => assert_eq!(tls.unwrap_err(), error),
    }
}

#[test]
fn ca_bundles_are_bounded_and_every_certificate_must_parse() {
    let dir = Fixture::new();
    let cert = rcgen::generate_simple_self_signed(vec!["up.test".into()]).unwrap();
    let pem = cert.cert.pem();
    let valid = dir.policy("roots", format!("{pem}{pem}"));
    valid.load("up.test").unwrap();
    for bytes in [
        vec![],
        b"not PEM".to_vec(),
        format!("{pem}-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n").into_bytes(),
        format!("{pem}-----BEGIN CERTIFICATE-----\n???").into_bytes(),
        format!("{pem}{}", cert.key_pair.serialize_pem()).into_bytes(),
        format!("{pem}extra").into_bytes(),
        format!("{pem}{}", " ".repeat(1024 * 1024)).into_bytes(),
    ] {
        let policy = dir.policy("roots", bytes);
        assert!(policy.validate_files().is_err());
        assert!(policy.load("up.test").is_err());
    }
}

#[test]
fn ca_errors_distinguish_empty_mixed_and_malformed_sections() {
    let dir = Fixture::new();
    for (pem, expected) in [
        (" ", "PEM file contains no certificates"),
        ("not PEM", "expected only PEM certificates"),
        (
            "-----BEGIN CERTIFICATE-----\n???",
            "invalid certificate PEM",
        ),
    ] {
        let policy = dir.policy("roots", pem);
        let message = policy.validate_files().unwrap_err();
        assert!(message.starts_with("ca_file "));
        assert!(message.ends_with(expected), "{message}");
    }
}

#[test]
fn pool_key_uses_verified_identity_and_bundle_content() {
    let dir = Fixture::new();
    let pem = rcgen::generate_simple_self_signed(vec!["up.test".into()])
        .unwrap()
        .cert
        .pem();
    let first = dir.policy("ca.pem", &pem);
    let copy = dir.policy("copy.pem", &pem);
    let key = first.load("Up.Test.").unwrap().key;
    assert_eq!(key, copy.load("up.test").unwrap().key);
    assert_ne!(key, copy.load("other.test").unwrap().key);
    let mut unchecked = copy.clone();
    unchecked.verify = false;
    assert_ne!(key, unchecked.load("up.test").unwrap().key);
    dir.policy("ca.pem", format!("{pem}\n"));
    assert_ne!(key, first.load("up.test").unwrap().key);
    assert_eq!(
        copy.load("::1").unwrap().key,
        copy.load("0:0:0:0:0:0:0:1").unwrap().key
    );
}

// Exercise the real verifier and observe SNI without opening any sockets.
fn handshake(
    client: TcpClientTlsContext,
    server: Arc<rustls::ServerConfig>,
) -> Result<Option<String>, rustls::Error> {
    let mut client = rustls::ClientConnection::new(client.config, client.key.name)?;
    let mut server = rustls::ServerConnection::new(server)?;
    for _ in 0..8 {
        let mut wire = Vec::new();
        client.write_tls(&mut wire).unwrap();
        server.read_tls(&mut wire.as_slice()).unwrap();
        server.process_new_packets()?;
        wire.clear();
        server.write_tls(&mut wire).unwrap();
        if !wire.is_empty() {
            client.read_tls(&mut wire.as_slice()).unwrap();
            client.process_new_packets()?;
        }
        if !client.is_handshaking() && !server.is_handshaking() {
            assert_eq!(client.alpn_protocol(), Some(b"http/1.1".as_slice()));
            return Ok(server.server_name().map(str::to_owned));
        }
    }
    panic!("handshake did not finish");
}

#[test]
fn verifies_dns_or_ip_san_and_only_sends_dns_sni() {
    let dir = Fixture::new();
    let cert =
        rcgen::generate_simple_self_signed(vec!["up.test".into(), "127.0.0.1".into()]).unwrap();
    let policy = dir.policy("ca.pem", cert.cert.pem());
    let other = rcgen::generate_simple_self_signed(vec!["other.test".into()]).unwrap();
    let untrusted = dir.policy("other.pem", other.cert.pem());
    for version in [&rustls::version::TLS12, &rustls::version::TLS13] {
        #[allow(deprecated)]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let builder = rustls::ServerConfig::builder_with_provider(provider.clone())
            .with_protocol_versions(&[version])
            .unwrap()
            .with_no_client_auth();
        let mut server = builder
            .clone()
            .with_single_cert(
                vec![cert.cert.der().clone()],
                rustls::pki_types::PrivatePkcs8KeyDer::from(cert.key_pair.serialize_der()).into(),
            )
            .unwrap();
        server.alpn_protocols = vec![b"http/1.1".to_vec()];
        let server = Arc::new(server);
        let connect = |tls: TcpClientTlsContext| handshake(tls, server.clone());
        let tls = policy.load("UP.Test.").unwrap();
        assert_eq!(policy.handshake_timeout_ms, 5000);
        assert_eq!(tls.config.alpn_protocols, [b"http/1.1".to_vec()]);
        assert!(!tls.config.enable_early_data);
        assert_eq!(connect(tls).unwrap().as_deref(), Some("up.test"));
        assert_eq!(connect(policy.load("127.0.0.1").unwrap()).unwrap(), None);
        let mut named = policy.clone();
        named.server_name = Some("Up.Test".into());
        assert_eq!(
            connect(named.load("127.0.0.2").unwrap())
                .unwrap()
                .as_deref(),
            Some("up.test")
        );
        named.server_name = Some("wrong.test".into());
        for failed in [
            named.load("127.0.0.1").unwrap(),
            policy.load("127.0.0.2").unwrap(),
            untrusted.load("up.test").unwrap(),
        ] {
            assert!(matches!(
                connect(failed),
                Err(rustls::Error::InvalidCertificate(_))
            ));
        }
        named.verify = false;
        named.ca_file = None;
        let unchecked = named.load("127.0.0.1").unwrap();
        assert_eq!(
            connect(unchecked.clone()).unwrap().as_deref(),
            Some("wrong.test")
        );

        // Have the server sign the handshake with a different private key.
        let wrong = provider
            .key_provider
            .load_private_key(
                rustls::pki_types::PrivatePkcs8KeyDer::from(other.key_pair.serialize_der()).into(),
            )
            .unwrap();
        let bad = CertifiedKey::new(vec![cert.cert.der().clone()], wrong);
        let mut server = builder.with_cert_resolver(Arc::new(SingleCertAndKey::from(bad)));
        server.alpn_protocols = vec![b"http/1.1".to_vec()];
        assert!(matches!(
            handshake(unchecked, Arc::new(server)),
            Err(rustls::Error::InvalidCertificate(
                rustls::CertificateError::BadSignature
            ))
        ));
    }
}

#[test]
fn client_auth_requires_matching_keys_and_isolates_pool_identities() {
    let dir = Fixture::new();
    let cert = rcgen::generate_simple_self_signed(vec!["up.test".into()]).unwrap();
    let client = rcgen::generate_simple_self_signed(vec!["client.test".into()]).unwrap();
    let mut roots = rustls::RootCertStore::empty();
    roots.add(client.cert.der().clone()).unwrap();
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
        Arc::new(roots),
        provider.clone(),
    )
    .build()
    .unwrap();
    let mut server = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_client_cert_verifier(verifier)
        .with_single_cert(
            vec![cert.cert.der().clone()],
            rustls::pki_types::PrivatePkcs8KeyDer::from(cert.key_pair.serialize_der()).into(),
        )
        .unwrap();
    server.alpn_protocols = vec![b"http/1.1".to_vec()];
    let server = Arc::new(server);
    let mut policy = dir.policy("ca.pem", cert.cert.pem());
    let anonymous = policy.load("up.test").unwrap();
    assert!(handshake(anonymous.clone(), server.clone()).is_err());
    let cert_path = dir.0.join("client.pem");
    let key_path = dir.0.join("client.key");
    policy.client_cert = Some(cert_path.to_string_lossy().into_owned());
    policy.client_key = Some(key_path.to_string_lossy().into_owned());
    fs::write(&cert_path, client.cert.pem()).unwrap();
    fs::write(&key_path, client.key_pair.serialize_pem()).unwrap();
    policy.validate_files().unwrap();
    let authenticated = policy.load("up.test").unwrap();
    assert_ne!(anonymous.key, authenticated.key);
    handshake(authenticated.clone(), server).unwrap();

    fs::write(&key_path, cert.key_pair.serialize_pem()).unwrap();
    assert!(policy.validate_files().is_err());
    assert!(policy.load("up.test").is_err());
    fs::write(&cert_path, cert.cert.pem()).unwrap();
    assert_ne!(authenticated.key, policy.load("up.test").unwrap().key);
}
