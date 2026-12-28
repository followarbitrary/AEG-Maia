use super::*;
use rcgen::{BasicConstraints, CertificateParams, ExtendedKeyUsagePurpose, IsCa, KeyPair};
use rustls::sign::{CertifiedKey, SingleCertAndKey};

struct Ca {
    issuer: rcgen::Certificate,
    key: KeyPair,
}

impl Ca {
    fn new() -> Self {
        let mut params = CertificateParams::default();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let key = KeyPair::generate().unwrap();
        let issuer = params.self_signed(&key).unwrap();
        Self { issuer, key }
    }

    #[allow(deprecated)]
    fn issue(&self, purpose: ExtendedKeyUsagePurpose) -> Arc<CertifiedKey> {
        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::new(vec!["peer.test".into()]).unwrap();
        params.extended_key_usages.push(purpose);
        let cert = params.signed_by(&key, &self.issuer, &self.key).unwrap();
        Arc::new(
            CertifiedKey::from_der(
                vec![cert.der().clone()],
                rustls::pki_types::PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
                &rustls::crypto::ring::default_provider(),
            )
            .unwrap(),
        )
    }
}

fn client(
    f: &Fixture,
    version: &'static rustls::SupportedProtocolVersion,
    id: Option<&Arc<CertifiedKey>>,
) -> Arc<rustls::ClientConfig> {
    let mut config = versioned_client_config(f, version);
    let c = Arc::make_mut(&mut config);
    c.alpn_protocols = vec![b"stream".to_vec(), b"datagram".to_vec()];
    if let Some(key) = id {
        c.client_auth_cert_resolver = Arc::new(SingleCertAndKey::from(key.clone()));
    }
    config
}

#[test]
fn inbound_client_ca_is_a_strict_tracked_input_for_both_transports() {
    let f = Fixture::new();
    let path = f.directory.join("ca.pem");
    let mut spec = spec(&f);
    spec.client_auth = ClientAuth::Required;
    spec.client_ca_file = Some(path.to_str().unwrap().into());
    spec.validate_structure().unwrap();
    assert!(spec.validate().unwrap_err().contains("client_ca_file"));
    for bytes in [
        vec![],
        vec![b'x'; 1024 * 1024 + 1],
        std::fs::read(&f.profile.private_key).unwrap(),
        b"-----BEGIN CERTIFICATE-----\nAQID\n-----END CERTIFICATE-----\n".to_vec(),
    ] {
        std::fs::write(&path, bytes).unwrap();
        assert!(spec.validate().unwrap_err().contains("client_ca_file"));
    }
    let mut registry = Registry::new();
    registry
        .register(Arc::new(Service("one", vec![spec])))
        .unwrap();
    let prepare = || {
        let mut sources = Vec::new();
        let (_, tls) = registry
            .prepare_contexts(&Config::default(), &mut sources)
            .unwrap();
        let (_, input) = crate::config::ConfigSource::open(&path).unwrap();
        assert_eq!(sources.iter().filter(|&&s| s == input).count(), 1);
        tls
    };
    std::fs::write(&path, Ca::new().issuer.pem()).unwrap();
    let first = prepare().certificate_digest();
    assert_eq!(first, prepare().certificate_digest());
    std::fs::write(&path, Ca::new().issuer.pem()).unwrap();
    assert_ne!(first, prepare().certificate_digest());
}

#[test]
fn inbound_mtls_validates_peer_and_preserves_identity_on_resume() {
    let f = Fixture::new();
    let ca = Ca::new();
    let valid = ca.issue(ExtendedKeyUsagePurpose::ClientAuth);
    let untrusted = Ca::new().issue(ExtendedKeyUsagePurpose::ClientAuth);
    let server_only = ca.issue(ExtendedKeyUsagePurpose::ServerAuth);
    let expected = ring::digest::digest(&ring::digest::SHA256, valid.cert[0].as_ref());
    let path = f.directory.join("ca.pem");
    for mode in [ClientAuth::Required, ClientAuth::Optional, ClientAuth::Off] {
        let mut spec = spec(&f);
        std::fs::write(&path, ca.issuer.pem()).unwrap();
        spec.client_auth = mode;
        spec.client_ca_file = (mode != ClientAuth::Off).then(|| path.to_str().unwrap().into());
        let mut tls = TlsContextManager::default();
        tls.register("one", vec![spec], &mut vec![]).unwrap();
        std::fs::remove_file(&path).unwrap();
        let worker = tls.for_worker().unwrap();
        let server = worker.tcp("one", "edge").unwrap().server_config();
        for version in [&rustls::version::TLS12, &rustls::version::TLS13] {
            for (identity, accepted) in [
                (Some(&valid), true),
                (Some(&untrusted), mode == ClientAuth::Off),
                (Some(&server_only), mode == ClientAuth::Off),
                (None, mode != ClientAuth::Required),
            ] {
                let config = client(&f, version, identity);
                for resumed in [false, true] {
                    let (io, mut peer) = pair(37);
                    let mut stream =
                        TlsStream::new(io, server.clone(), Duration::from_secs(5)).unwrap();
                    let mut client = rustls::ClientConnection::new(
                        config.clone(),
                        "localhost".try_into().unwrap(),
                    )
                    .unwrap();
                    assert!(stream.client_cert_sha256().is_none());
                    if !accepted {
                        let error = (0..256)
                            .find_map(|_| {
                                client_poll(&mut client, &mut peer);
                                stream.poll_io().err()
                            })
                            .expect("expected rejection by server");
                        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
                        assert!(stream.client_cert_sha256().is_none());
                        break;
                    }
                    handshake(&mut stream, &mut client, &mut peer);
                    assert_eq!(stream.resumed(), resumed);
                    let authenticated = identity.is_some() && mode != ClientAuth::Off;
                    assert_eq!(
                        stream
                            .client_cert_sha256()
                            .as_ref()
                            .map(|bytes| bytes.as_slice()),
                        authenticated.then_some(expected.as_ref())
                    );
                }
            }
        }
    }
}

#[test]
fn quic_mtls_requires_a_trusted_client_certificate() {
    use rustls::quic::{ClientConnection, ServerConnection, Space, Version};
    let f = Fixture::new();
    let ca = Ca::new();
    let valid = ca.issue(ExtendedKeyUsagePurpose::ClientAuth);
    let untrusted = Ca::new().issue(ExtendedKeyUsagePurpose::ClientAuth);
    let mut spec = spec(&f);
    let path = f.directory.join("ca.pem");
    std::fs::write(&path, ca.issuer.pem()).unwrap();
    spec.client_auth = ClientAuth::Required;
    spec.client_ca_file = Some(path.to_str().unwrap().into());
    let mut tls = TlsContextManager::default();
    tls.register("one", vec![spec], &mut vec![]).unwrap();
    let server = tls.quic("one", "edge").unwrap().server_config();
    for (identity, accepted) in [
        (None, false),
        (Some(&untrusted), false),
        (Some(&valid), true),
    ] {
        let mut server = ServerConnection::new(server.clone(), Version::V1, vec![]).unwrap();
        let mut client = ClientConnection::new(
            client(&f, &rustls::version::TLS13, identity),
            Version::V1,
            "localhost".try_into().unwrap(),
            vec![],
        )
        .unwrap();
        let mut hello = vec![];
        client.write_hs(&mut hello);
        server.read_hs_in_space(&hello, Space::Initial).unwrap();
        let mut finished = vec![];
        for space in [Space::Initial, Space::Handshake] {
            let mut flight = vec![];
            server.write_hs(&mut flight);
            client.read_hs_in_space(&flight, space).unwrap();
            client.write_hs(&mut finished);
        }
        let result = server.read_hs_in_space(&finished, Space::Handshake);
        assert_eq!(result.is_ok(), accepted, "{result:?}");
        if accepted {
            assert!(!server.is_handshaking());
            assert_eq!(server.peer_certificates(), Some(valid.cert.as_slice()));
        }
    }
}

#[test]
fn concurrent_mtls_resumptions_keep_their_identity_and_release_worker_state() {
    let f = Fixture::new();
    let ca = Ca::new();
    let ca_path = f.directory.join("ca.pem");
    std::fs::write(&ca_path, ca.issuer.pem()).unwrap();
    let mut spec = spec(&f);
    spec.client_auth = ClientAuth::Required;
    spec.client_ca_file = Some(ca_path.to_str().unwrap().into());
    let mut template = TlsContextManager::default();
    template.register("one", vec![spec], &mut vec![]).unwrap();
    let worker = template.for_worker().unwrap();
    drop(template);
    let config = worker.tcp("one", "edge").unwrap().server_config();
    let sessions = Arc::downgrade(&config.session_storage);
    let resolver = Arc::downgrade(&config.cert_resolver);
    let server = Arc::downgrade(config);
    let barrier = std::sync::Barrier::new(4);
    std::thread::scope(|threads| {
        for _ in 0..4 {
            let cert = ca.issue(ExtendedKeyUsagePurpose::ClientAuth);
            let expected = ring::digest::digest(&ring::digest::SHA256, cert.cert[0].as_ref());
            let client_config = client(&f, &rustls::version::TLS13, Some(&cert));
            let barrier = &barrier;
            threads.spawn(move || {
                barrier.wait();
                for attempt in 0..8 {
                    let (io, mut peer) = pair(256);
                    let mut stream =
                        TlsStream::new(io, config.clone(), Duration::from_secs(5)).unwrap();
                    let mut client = rustls::ClientConnection::new(
                        client_config.clone(),
                        "localhost".try_into().unwrap(),
                    )
                    .unwrap();
                    handshake(&mut stream, &mut client, &mut peer);
                    assert_eq!(stream.resumed(), attempt > 0);
                    assert_eq!(stream.client_cert_sha256().unwrap(), expected.as_ref());
                }
            });
        }
    });
    drop(worker);
    assert!(sessions.upgrade().is_none());
    assert!(resolver.upgrade().is_none());
    assert!(server.upgrade().is_none());
}
