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
    std::fs::write(&path, "[process]\nworkers = 1\nlisten = []\n").unwrap();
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
