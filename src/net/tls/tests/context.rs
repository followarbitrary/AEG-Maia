use super::*;
use crate::config::Config;
use crate::module::{Module, Registry};

struct Service(&'static str, Vec<TlsContextSpec>);

impl Module for Service {
    fn name(&self) -> &str {
        self.0
    }

    fn validate_and_declare_tls(
        &self,
        _: Option<&toml::Value>,
    ) -> Result<Vec<TlsContextSpec>, String> {
        Ok(self.1.clone())
    }
}

fn spec(f: &Fixture) -> TlsContextSpec {
    TlsContextSpec {
        name: "edge".into(),
        certificate: f.profile.certificate.clone(),
        private_key: f.profile.private_key.clone(),
        tcp_alpn: Some(vec![b"stream".to_vec()]),
        quic_alpn: Some(vec![b"datagram".to_vec()]),
        handshake_timeout_ms: 4321,
        ..Default::default()
    }
}

#[test]
fn registry_owns_named_tls_contexts_per_module_and_transport() {
    let f = Fixture::new();
    let mut registry = Registry::new();
    let spec = spec(&f);
    registry
        .register(Arc::new(Service("one", vec![spec.clone()])))
        .unwrap();
    registry
        .register(Arc::new(Service(
            "two",
            vec![TlsContextSpec {
                quic_alpn: None,
                ..spec
            }],
        )))
        .unwrap();
    let (_, tls) = registry.validate_with_contexts(&Config::default()).unwrap();
    let tcp = tls.tcp("one", "edge").unwrap();
    let quic = tls.quic("one", "edge").unwrap();
    assert_eq!(tcp.handshake_timeout_ms(), 4321);
    assert_eq!(quic.handshake_timeout_ms(), 4321);
    let server = tcp.server_config();
    assert!(Arc::ptr_eq(
        server,
        tls.tcp("one", "edge").unwrap().server_config()
    ));
    assert!(!Arc::ptr_eq(
        server,
        tls.tcp("two", "edge").unwrap().server_config()
    ));
    assert!(tls.tcp("absent", "edge").is_err());
    assert!(tls.tcp("one", "absent").is_err());
    assert!(tls.quic("two", "edge").is_err());
    let other = quic.server_config();
    assert!(Arc::ptr_eq(&server.cert_resolver, &other.cert_resolver));
    assert!(!Arc::ptr_eq(
        &server.session_storage,
        &other.session_storage
    ));
    assert_eq!(server.alpn_protocols, [b"stream".to_vec()]);
    assert_eq!(other.alpn_protocols, [b"datagram".to_vec()]);
}

#[test]
fn inherited_contexts_keep_credentials_but_isolate_worker_sessions() {
    let f = Fixture::new();
    let mut registry = Registry::new();
    registry
        .register(Arc::new(Service("one", vec![spec(&f)])))
        .unwrap();
    let config = Config::default();
    let (_, template) = registry.validate_with_contexts(&config).unwrap();
    std::fs::remove_file(&f.profile.private_key).unwrap();
    assert!(registry.validate(&config).is_err());
    let a = template.for_worker().unwrap();
    let b = template.for_worker().unwrap();
    for transport in ["tcp", "quic"] {
        let server = |tls: &TlsContextManager| {
            if transport == "tcp" {
                tls.tcp("one", "edge").unwrap().server_config().clone()
            } else {
                tls.quic("one", "edge").unwrap().server_config().clone()
            }
        };
        let (old, first, second) = (server(&template), server(&a), server(&b));
        assert!(Arc::ptr_eq(&old.cert_resolver, &first.cert_resolver));
        assert!(Arc::ptr_eq(&first.cert_resolver, &second.cert_resolver));
        assert!(!Arc::ptr_eq(&old.session_storage, &first.session_storage));
        assert!(!Arc::ptr_eq(
            &first.session_storage,
            &second.session_storage
        ));
        assert_eq!(first.send_tls13_tickets, old.send_tls13_tickets);
    }
}

#[test]
fn context_validation_is_strict_before_worker_start() {
    let f = Fixture::new();
    let spec = spec(&f);
    let mut registry = Registry::new();
    registry
        .register(Arc::new(Service("one", vec![spec.clone(), spec.clone()])))
        .unwrap();
    let error = registry.validate(&Config::default()).unwrap_err();
    assert!(
        error.contains("duplicate") && error.contains("edge"),
        "{error}"
    );
    for name in ["", "bad::name"] {
        let invalid = TlsContextSpec {
            name: name.into(),
            ..spec.clone()
        };
        assert!(invalid.validate_structure().is_err());
    }
    for alpn in [vec![], vec![vec![]], vec![vec![b'x'; 256]]] {
        let invalid = TlsContextSpec {
            quic_alpn: Some(alpn),
            ..spec.clone()
        };
        assert!(invalid.validate_structure().is_err());
    }
    let invalid = TlsContextSpec {
        tcp_alpn: None,
        quic_alpn: None,
        ..spec
    };
    assert!(invalid.validate_structure().is_err());
}

#[test]
fn worker_checks_the_validated_certificate_snapshot_including_sni() {
    let default = Fixture::new();
    let extra = Fixture::new();
    let mut spec = spec(&default);
    spec.sni.push(SniCertificateConfig {
        server_names: vec!["extra.example".into()],
        certificate: extra.profile.certificate.clone(),
        private_key: extra.profile.private_key.clone(),
    });
    let mut registry = Registry::new();
    registry
        .register(Arc::new(Service("one", vec![spec])))
        .unwrap();
    let snapshot = || {
        registry
            .validate_with_contexts(&Config::default())
            .unwrap()
            .1
            .certificate_digest()
    };
    let expected = snapshot();
    assert_eq!(expected, snapshot());
    // A different, internally valid key pair must not enter an existing generation.
    std::fs::copy(&default.profile.certificate, &extra.profile.certificate).unwrap();
    std::fs::copy(&default.profile.private_key, &extra.profile.private_key).unwrap();
    assert_ne!(expected, snapshot());
}

#[test]
fn master_tracks_all_inbound_pem_inputs_for_pid_and_log_checks() {
    let default = Fixture::new();
    let other = Fixture::new();
    let mut spec = spec(&default);
    spec.sni.push(SniCertificateConfig {
        server_names: vec!["extra.example".into()],
        certificate: other.profile.certificate.clone(),
        private_key: other.profile.private_key.clone(),
    });
    let mut registry = Registry::new();
    registry
        .register(Arc::new(Service("one", vec![spec])))
        .unwrap();
    let path = default.directory.join("maia.toml");
    std::fs::write(&path, "[process]\nworkers = 1\n").unwrap();
    let (_, _, sources) = crate::check_with_sources(&path, &registry).unwrap();
    for identity in [&default.profile, &other.profile] {
        for file in [&identity.certificate, &identity.private_key] {
            let (_, input) = crate::config::ConfigSource::open(file.as_ref()).unwrap();
            assert!(sources.contains(&input), "missing TLS input {file}");
        }
    }
    // The same certificate resolver serves both TCP and QUIC.
    assert_eq!(sources.len(), 5);
}

struct Outbound(ClientTlsPolicy);

impl Module for Outbound {
    fn name(&self) -> &str {
        "outbound"
    }

    fn client_tls_policies(
        &self,
        _: Option<&toml::Value>,
    ) -> Result<Vec<ClientTlsDeclaration>, String> {
        let declaration = ClientTlsDeclaration {
            location: "peers[0].tls".into(),
            policy: self.0.clone(),
            protocols: vec![
                ClientTlsProtocol::Tcp(b"stream".to_vec()),
                ClientTlsProtocol::Tcp(b"other".to_vec()),
                ClientTlsProtocol::Quic(b"datagram".to_vec()),
            ],
        };
        Ok(vec![declaration.clone(), declaration])
    }
}

#[test]
fn client_materials_follow_the_generation_and_sessions_follow_the_worker() {
    let ca = Fixture::new();
    let id = Fixture::new();
    let policy = ClientTlsPolicy {
        ca_file: Some(ca.profile.certificate.clone()),
        client_cert: Some(id.profile.certificate.clone()),
        client_key: Some(id.profile.private_key.clone()),
        ..Default::default()
    };
    let mut registry = Registry::new();
    registry
        .register(Arc::new(Outbound(policy.clone())))
        .unwrap();
    let config = Config::default();
    let mut sources = Vec::new();
    let (_, template) = registry.prepare_contexts(&config, &mut sources).unwrap();
    assert_eq!(sources.len(), 3, "deduplicate repeated declarations");
    for file in [
        &ca.profile.certificate,
        &id.profile.certificate,
        &id.profile.private_key,
    ] {
        let (_, input) = crate::config::ConfigSource::open(file.as_ref()).unwrap();
        assert!(sources.contains(&input));
    }
    let server = ca.profile.load().unwrap();
    let old = template.certificate_digest();
    let snapshot = || {
        registry
            .validate_with_contexts(&config)
            .unwrap()
            .1
            .certificate_digest()
    };
    assert_eq!(old, snapshot());
    let other = Fixture::new();
    std::fs::copy(&other.profile.certificate, &ca.profile.certificate).unwrap();
    let rotated = snapshot();
    assert_ne!(old, rotated);
    std::fs::copy(&other.profile.certificate, &id.profile.certificate).unwrap();
    assert!(registry.validate(&config).is_err());
    std::fs::copy(&other.profile.private_key, &id.profile.private_key).unwrap();
    assert_ne!(rotated, snapshot());
    for file in [
        &ca.profile.certificate,
        &id.profile.certificate,
        &id.profile.private_key,
    ] {
        std::fs::remove_file(file).unwrap();
    }
    assert!(
        registry
            .validate(&config)
            .unwrap_err()
            .contains("peers[0].tls.ca_file")
    );
    let worker = template.for_worker().unwrap();
    let another = template.for_worker().unwrap();
    for manager in [&template, &worker] {
        assert!(
            manager
                .client_tcp(&policy, "localhost", b"datagram")
                .is_err()
        );
        assert!(
            manager
                .client_quic(&policy, "localhost", b"stream")
                .is_err()
        );
        assert!(
            manager
                .client_tcp(&policy, "localhost", b"undeclared")
                .is_err()
        );
        let changed = ClientTlsPolicy {
            verify: false,
            ..policy.clone()
        };
        assert!(
            manager
                .client_tcp(&changed, "localhost", b"stream")
                .is_err()
        );
    }
    let template_quic = template
        .client_quic(&policy, "localhost", b"datagram")
        .unwrap();
    let worker_quic = worker
        .client_quic(&policy, "localhost", b"datagram")
        .unwrap();
    assert!(Arc::ptr_eq(
        &template_quic.client_config().client_auth_cert_resolver,
        &worker_quic.client_config().client_auth_cert_resolver
    ));
    let a = worker.client_tcp(&policy, "localhost", b"stream").unwrap();
    let b = another.client_tcp(&policy, "localhost", b"stream").unwrap();
    let master = template
        .client_tcp(&policy, "localhost", b"stream")
        .unwrap();
    assert!(
        Arc::ptr_eq(
            &master.client_config().client_auth_cert_resolver,
            &a.client_config().client_auth_cert_resolver
        ),
        "worker must inherit the compiled client identity resolver"
    );
    assert_eq!(a.key(), b.key());
    assert!(!Arc::ptr_eq(a.client_config(), b.client_config()));
    // Exercise actual resumption against the original server. The trust bundle
    // and client identity have been rotated and then removed from disk.
    use rustls::HandshakeKind::{Full, Resumed};
    let same = worker.client_tcp(&policy, "localhost", b"stream").unwrap();
    let different = worker.client_tcp(&policy, "localhost", b"other").unwrap();
    for (context, expected) in [(&a, Full), (&same, Resumed), (&different, Full), (&b, Full)] {
        session_handshake(server.clone(), context.client_config().clone(), expected);
    }
    let undeclared = ClientTlsPolicy {
        ca_file: Some(other.profile.certificate.clone()),
        ..policy
    };
    assert!(
        worker
            .client_tcp(&undeclared, "localhost", b"stream")
            .is_err()
    );
}

#[test]
fn client_contexts_share_policy_but_separate_transport_alpn_and_trust() {
    let ca = Fixture::new();
    let copy = Fixture::new();
    let tls = TlsContextManager::default();
    let policy = ClientTlsPolicy {
        ca_file: Some(ca.profile.certificate.clone()),
        ..Default::default()
    };
    let a = tls.client_tcp(&policy, "one.test", b"one").unwrap();
    std::fs::copy(&ca.profile.certificate, &copy.profile.certificate).unwrap();
    let alias = ClientTlsPolicy {
        handshake_timeout_ms: 42,
        server_name: Some("two.test".into()),
        ca_file: Some(copy.profile.certificate.clone()),
        ..policy.clone()
    };
    let b = tls.client_tcp(&alias, "one.test", b"one").unwrap();
    assert_ne!(a.key(), b.key());
    assert!(Arc::ptr_eq(a.client_config(), b.client_config()));
    let quic = tls.client_quic(&policy, "one.test", b"one").unwrap();
    assert!(quic.client_config().check_quic().is_ok());
    assert!(!Arc::ptr_eq(a.client_config(), quic.client_config()));
    let unchecked = ClientTlsPolicy {
        verify: false,
        ..policy.clone()
    };
    let auth = ClientTlsPolicy {
        client_cert: Some(ca.profile.certificate.clone()),
        client_key: Some(ca.profile.private_key.clone()),
        ..policy.clone()
    };
    let alt = Fixture::new();
    let different = ClientTlsPolicy {
        ca_file: Some(alt.profile.certificate.clone()),
        ..policy.clone()
    };
    for other in [
        tls.client_tcp(&policy, "one.test", b"two").unwrap(),
        tls.client_tcp(&unchecked, "one.test", b"one").unwrap(),
        tls.client_tcp(&auth, "one.test", b"one").unwrap(),
        tls.client_tcp(&different, "one.test", b"one").unwrap(),
    ] {
        assert!(!Arc::ptr_eq(a.client_config(), other.client_config()));
    }
    for invalid in [&[][..], &[1; 256]] {
        assert!(tls.client_tcp(&policy, "one.test", invalid).is_err());
        assert!(tls.client_quic(&policy, "one.test", invalid).is_err());
    }
}

#[test]
fn registered_client_lookups_cannot_create_undeclared_contexts() {
    let (_, master) = Registry::new()
        .validate_with_contexts(&Config::default())
        .unwrap();
    let policy = ClientTlsPolicy {
        verify: false,
        ..Default::default()
    };
    let worker = master.for_worker().unwrap();
    for manager in [&master, &worker] {
        assert!(
            manager
                .client_tcp(&policy, "test.example", b"stream")
                .is_err()
        );
        assert!(
            manager
                .client_quic(&policy, "test.example", b"datagram")
                .is_err()
        );
    }
}

mod mtls;
mod provider;
