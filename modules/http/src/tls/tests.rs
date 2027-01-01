use super::*;
use crate::{HttpConfig, HttpModule};
use aeg_maia::config::Config;
use aeg_maia::module::{Module, Registry};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

mod sni;

struct Fixture {
    directory: PathBuf,
    tls: HttpTlsConfig,
}

impl Fixture {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let directory = std::env::temp_dir().join(format!(
            "maia-http-tls-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&directory).unwrap();
        let generated = rcgen::generate_simple_self_signed(vec![
            "localhost".into(),
            "default.example".into(),
            "other.example".into(),
            "unknown.example".into(),
            "*.example.test".into(),
            "example.test".into(),
            "deep.sub.example.test".into(),
        ])
        .unwrap();
        let cert = directory.join("server.pem");
        let key = directory.join("key.pem");
        std::fs::write(&cert, generated.cert.pem()).unwrap();
        std::fs::write(&key, generated.key_pair.serialize_pem()).unwrap();
        Self {
            directory,
            tls: HttpTlsConfig {
                certificate: cert.to_string_lossy().into_owned(),
                private_key: key.to_string_lossy().into_owned(),
                handshake_timeout_ms: 10_000,
                ..Default::default()
            },
        }
    }

    fn config(&self) -> Config {
        let mut config = Config::default();
        config.modules.insert(
            "http".into(),
            toml::Value::Table(toml::toml! {
                listen = ["127.0.0.1:443"]
                [tls]
                certificate = (self.tls.certificate.clone())
                private_key = (self.tls.private_key.clone())
            }),
        );
        config
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

fn parse(text: &str) -> Result<HttpConfig, String> {
    HttpConfig::parse(Some(&text.parse::<toml::Value>().unwrap()))
}

fn http_registry() -> Registry {
    let mut registry = Registry::new();
    crate::register(&mut registry).unwrap();
    registry
}

#[test]
fn worker_requires_the_declared_protocols_even_without_explicit_pem_files() {
    let mut config = Config::default();
    config.modules.insert(
        "http".into(),
        toml::from_str(r#"
            [upstreams.group]
            tls = {verify = true}
            backends = [{address="https://origin.test", tls={verify=false}}]
            [[routes]]
            proxy_upstream = "group"
            [[routes]]
            path = "/inline"
            proxy_tls = {verify=false}
            proxy_backends = [{address="other.test:8443"}, {address="third.test:8443", tls={verify=false}}]
        "#).unwrap(),
    );
    let section = config.modules.get("http");
    let policies = HttpModule::new().client_tls_policies(section).unwrap();
    assert_eq!(policies.len(), 4);
    for declaration in &policies {
        if declaration.location == "upstreams[\"group\"].tls" {
            assert!(declaration.protocols.is_empty());
        } else {
            assert!(!declaration.policy.verify);
            assert_eq!(declaration.protocols.len(), 3);
        }
    }
    let http = HttpConfig::parse(section).unwrap();
    let registry = http_registry();
    let (_, empty) = registry.validate_with_contexts(&Config::default()).unwrap();
    assert!(crate::router::worker_handler(&http, None, &empty.for_worker().unwrap()).is_err());
    let (_, template) = registry.validate_with_contexts(&config).unwrap();
    crate::router::worker_handler(&http, None, &template.for_worker().unwrap()).unwrap();
    crate::Router::new(&http).unwrap();
}

#[test]
fn worker_binds_named_and_inline_upstreams_from_the_prepared_credentials() {
    let ca = Fixture::new();
    let mut config = Config::default();
    config.modules.insert(
        "http".into(),
        toml::Value::Table(toml::toml! {
            [upstreams.api]
            backends = [{address="https://localhost"}]
            [upstreams.api.tls]
            ca_file = (ca.tls.certificate.clone())
            [[routes]]
            proxy_upstream = "api"
            [[routes]]
            path = "/inline"
            proxy_pass = "https://other.example"
            [routes.proxy_tls]
            ca_file = (ca.tls.certificate.clone())
        }),
    );
    let http = HttpConfig::parse(config.modules.get("http")).unwrap();
    let (_, template) = http_registry().validate_with_contexts(&config).unwrap();
    crate::Router::new(&http).unwrap();
    drop(ca);
    let tls = template.for_worker().unwrap();
    crate::router::worker_handler(&http, None, &tls).unwrap();
    // Standalone graphs own independent managers and must still read their inputs.
    assert!(crate::Router::new(&http).is_err());
    assert!(http.routes[1].build_handler().is_err());
}

#[test]
fn http_declares_transport_policy_without_opening_keys() {
    let http = HttpModule::new();
    assert!(http.validate_and_declare_tls(None).unwrap().is_empty());
    let config = toml::Value::Table(toml::toml! {
        versions = ["v1", "v3", "v2"]
        [tls]
        certificate = "missing.crt"
        private_key = "missing.key"
        handshake_timeout_ms = 1234
        missing_sni = "reject"
        client_auth = "required"
        client_ca_file = "missing-ca.crt"
        [tls.session]
        enabled = false
        [[sites]]
        server_names = ["site.example"]
        [sites.tls]
        certificate = "site.crt"
        private_key = "site.key"
    });
    let contexts = http.validate_and_declare_tls(Some(&config)).unwrap();
    assert_eq!(contexts.len(), 1);
    let spec = &contexts[0];
    assert_eq!(spec.name, "default");
    assert_eq!(spec.certificate, "missing.crt");
    assert_eq!(spec.private_key, "missing.key");
    assert_eq!(spec.handshake_timeout_ms, 1234);
    assert_eq!(spec.missing_sni, SniPolicy::Reject);
    assert_eq!(spec.client_auth, ClientAuth::Required);
    assert_eq!(spec.client_ca_file.as_deref(), Some("missing-ca.crt"));
    assert!(!spec.session.enabled);
    assert_eq!(spec.sni[0].server_names, ["site.example"]);
    assert_eq!(spec.sni[0].certificate, "site.crt");
    assert_eq!(spec.sni[0].private_key, "site.key");
    assert_eq!(
        spec.tcp_alpn,
        Some(vec![b"h2".to_vec(), b"http/1.1".to_vec()])
    );
    assert_eq!(spec.quic_alpn, Some(vec![b"h3".to_vec()]));
}

#[test]
fn dynamic_identity_binds_to_tcp_and_quic_through_the_registry() {
    use aeg_maia::net::tls::CertificateDeclaration;
    struct Provider;
    impl Module for Provider {
        fn name(&self) -> &str {
            "example"
        }
        fn certificate_providers(
            &self,
            _: Option<&toml::Value>,
        ) -> Result<Vec<CertificateDeclaration>, String> {
            Ok(vec![CertificateDeclaration {
                name: "edge".into(),
                server_names: vec!["edge.example".into()],
                identity: [1; 32],
            }])
        }
    }
    let section: toml::Value = r#"
        listen = [
            { address = "127.0.0.1:80", tls = false },
            { address = "127.0.0.1:443", versions = ["v1", "v2", "v3"], tls = true },
        ]
        [tls]
        server_names = ["edge.example"]
        certificate = "provider://example/edge"
        private_key = "provider://example/edge"
    "#
    .parse()
    .unwrap();
    let specs = HttpModule::new()
        .validate_and_declare_tls(Some(&section))
        .unwrap();
    assert_eq!(specs.len(), 1);
    assert_eq!(
        specs[0].tcp_alpn,
        Some(vec![b"h2".to_vec(), b"http/1.1".to_vec()])
    );
    assert_eq!(specs[0].quic_alpn, Some(vec![b"h3".to_vec()]));
    let mut config = Config::default();
    config.modules.insert("http".into(), section);
    let mut registry = http_registry();
    assert!(registry.validate(&config).is_err());
    registry.register(Arc::new(Provider)).unwrap();
    registry.validate(&config).unwrap();
    config.modules.get_mut("http").unwrap()["tls"]["private_key"] = "other.key".into();
    assert!(registry.validate(&config).is_err());
}

#[test]
fn inline_tls_parse_is_pure_and_defaults_only_the_timeout() {
    let directory =
        std::env::temp_dir().join(format!("maia-http-tls-absent-{}", std::process::id()));
    assert!(!directory.exists());
    let tls = parse(&format!(
        "[tls]\ncertificate = {}\nprivate_key = {}",
        toml::Value::String(directory.join("cert.pem").to_string_lossy().into_owned()),
        toml::Value::String(directory.join("key.pem").to_string_lossy().into_owned()),
    ))
    .unwrap()
    .tls
    .unwrap();
    assert_eq!(tls.handshake_timeout_ms, 10_000);
    tls.validate_structure().unwrap();
    assert!(tls.validate().is_err());
    assert!(!directory.exists());
    assert!(parse("").unwrap().tls.is_none());
    for timeout in [1, 300_000] {
        assert_eq!(
            parse(&format!(
                "[tls]\ncertificate='x'\nprivate_key='y'\nhandshake_timeout_ms={timeout}"
            ))
            .unwrap()
            .tls
            .unwrap()
            .handshake_timeout_ms,
            timeout
        );
    }
}

#[test]
fn client_auth_requires_explicit_mode_and_ca_bundle_together() {
    let base = "[tls]\ncertificate='x'\nprivate_key='y'\n";
    let tls = parse(base).unwrap().tls.unwrap();
    assert_eq!(tls.client_auth, ClientAuth::Off);
    assert_eq!(tls.client_ca_file, None);
    for valid in [
        "client_auth='off'",
        "client_auth='optional'\nclient_ca_file='ca.pem'",
        "client_auth='required'\nclient_ca_file='ca.pem'",
    ] {
        parse(&format!("{base}{valid}")).unwrap();
    }
    for invalid in [
        "client_auth=true",
        "client_auth='verify'",
        "client_auth='required'",
        "client_auth='optional'",
        "client_ca_file='ca.pem'",
        "client_auth='off'\nclient_ca_file='ca.pem'",
        "client_auth='optional'\nclient_ca_file=' '",
    ] {
        assert!(
            parse(&format!("{base}{invalid}")).is_err(),
            "accepted {invalid:?}"
        );
    }
}

#[test]
fn inline_tls_fields_are_required_strictly_typed_and_bounded() {
    for text in [
        "[tls]",
        "[tls]\ncertificate='x'",
        "[tls]\nprivate_key='y'",
        "tls='profile'",
        "tls=[]",
        "tls=true",
        "[tls]\ncertificate='x'\nprivate_key='y'\nunknown=true",
        "[tls]\ncertificate='x'\nprivate_key='y'\nalpn=['h2']",
        "[tls]\ncertificate='x'\nprivate_key='y'\nprofiles={}",
    ] {
        assert!(parse(text).is_err(), "accepted {text}");
    }
    for field in ["certificate", "private_key"] {
        for value in ["''", "'   '", "1", "true", "[]", "{}"] {
            let other = if field == "certificate" {
                "private_key"
            } else {
                "certificate"
            };
            let text = format!("[tls]\n{field}={value}\n{other}='x'");
            assert!(parse(&text).is_err(), "accepted {text}");
        }
    }
    for value in ["0", "300001", "-1", "1.5", "'10000'", "true", "[]", "{}"] {
        let text = format!("[tls]\ncertificate='x'\nprivate_key='y'\nhandshake_timeout_ms={value}");
        assert!(parse(&text).is_err(), "accepted {text}");
    }
    for field in ["certificate", "private_key"] {
        for path in ["x".repeat(4097), "x\0y".into()] {
            let mut tls = HttpTlsConfig {
                certificate: "x".into(),
                private_key: "y".into(),
                handshake_timeout_ms: 10_000,
                ..Default::default()
            };
            if field == "certificate" {
                tls.certificate = path;
            } else {
                tls.private_key = path;
            }
            assert!(tls.validate_structure().unwrap_err().contains(field));
        }
    }
    let tls = HttpTlsConfig {
        certificate: "x".repeat(4096),
        private_key: "y".repeat(4096),
        handshake_timeout_ms: 10_000,
        ..Default::default()
    };
    tls.validate_structure().unwrap();
}

#[test]
fn http_only_registry_accepts_inline_tls_without_retaining_resources() {
    let fixture = Fixture::new();
    let registry = http_registry();
    let config = fixture.config();
    let certificate_before = std::fs::read(&fixture.tls.certificate).unwrap();
    let key_before = std::fs::read(&fixture.tls.private_key).unwrap();
    registry.validate(&config).unwrap();
    registry.validate(&config).unwrap();
    assert_eq!(registry.modules().len(), 1);
    assert_eq!(registry.modules()[0].name(), "http");
    assert!(registry.modules()[0].is_drained());
    assert_eq!(
        registry.shared_plan(&config).unwrap(),
        registry.shared_plan(&Config::default()).unwrap()
    );
    assert_eq!(registry.listener_plan(&config).unwrap().len(), 1);
    assert_eq!(
        std::fs::read(&fixture.tls.certificate).unwrap(),
        certificate_before
    );
    assert_eq!(std::fs::read(&fixture.tls.private_key).unwrap(), key_before);
    assert_eq!(std::fs::read_dir(&fixture.directory).unwrap().count(), 2);
    // Validation closes its file handles and does not cache accepted credentials.
    std::fs::remove_file(&fixture.tls.private_key).unwrap();
    assert!(registry.validate(&config).is_err());
}

#[test]
fn http_only_registry_rejects_the_removed_tls_module_and_profile_field() {
    let registry = http_registry();
    let mut config = Config::default();
    config
        .modules
        .insert("tls".into(), toml::Value::Table(Default::default()));
    let error = registry.validate(&config).unwrap_err();
    assert!(error.contains("tls"), "{error}");
    assert!(
        error.contains("unknown") || error.contains("not registered"),
        "{error}"
    );
    config.modules.clear();
    config
        .modules
        .insert("http".into(), "tls_profile='edge'".parse().unwrap());
    let error = registry.validate(&config).unwrap_err();
    assert!(error.contains("unknown field `tls_profile`"), "{error}");
}

#[test]
fn load_applies_http11_alpn_without_a_global_crypto_provider() {
    // Other HTTP client tests may install rustls' default provider. Verify this
    // invariant in an isolated test process rather than racing that global state.
    const ISOLATED: &str = "MAIA_HTTP_TLS_PROVIDER_TEST";
    if std::env::var_os(ISOLATED).is_none() {
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "tls::tests::load_applies_http11_alpn_without_a_global_crypto_provider",
            ])
            .env(ISOLATED, "1")
            .status()
            .unwrap();
        assert!(status.success());
        return;
    }
    assert!(rustls::crypto::CryptoProvider::get_default().is_none());
    let fixture = Fixture::new();
    fixture.tls.validate().unwrap();
    let server = fixture.tls.load().unwrap();
    assert_eq!(server.alpn_protocols, [b"http/1.1".to_vec()]);
    assert!(rustls::crypto::CryptoProvider::get_default().is_none());
    let core =
        aeg_maia::net::tls::load_server_config(&fixture.tls.certificate, &fixture.tls.private_key)
            .unwrap();
    assert!(core.alpn_protocols.is_empty());
}

#[test]
fn module_validation_rejects_bad_certificate_key_mismatch_and_missing_files() {
    let fixture = Fixture::new();
    let other = Fixture::new();
    let registry = http_registry();
    let config = fixture.config();
    let http_value = config.modules.get("http");
    HttpModule::new().validate(http_value).unwrap();
    let key = std::fs::read(&fixture.tls.private_key).unwrap();
    let certificate = std::fs::read(&fixture.tls.certificate).unwrap();
    for bad_key in [
        b"not a key".to_vec(),
        std::fs::read(&other.tls.private_key).unwrap(),
        certificate.clone(),
        [key.clone(), key.clone()].concat(),
        vec![b'x'; 1024 * 1024 + 1],
    ] {
        std::fs::write(&fixture.tls.private_key, bad_key).unwrap();
        assert!(HttpConfig::parse(http_value).is_ok());
        assert!(HttpModule::new().validate(http_value).is_err());
        assert!(registry.validate(&config).is_err());
    }
    std::fs::write(&fixture.tls.private_key, &key).unwrap();
    for bad_certificate in [
        b"not a certificate".to_vec(),
        b"-----BEGIN CERTIFICATE-----\ninvalid!\n-----END CERTIFICATE-----".to_vec(),
        key,
        vec![b'x'; 1024 * 1024 + 1],
    ] {
        std::fs::write(&fixture.tls.certificate, bad_certificate).unwrap();
        assert!(HttpConfig::parse(http_value).is_ok());
        assert!(HttpModule::new().validate(http_value).is_err());
        assert!(registry.validate(&config).is_err());
    }
    std::fs::remove_file(&fixture.tls.certificate).unwrap();
    assert!(registry.validate(&config).is_err());
}

#[test]
fn v3_uses_only_udp_and_requires_valid_tls_at_check() {
    let fixture = Fixture::new();
    let mut config = fixture.config();
    let registry = http_registry();
    config
        .modules
        .get_mut("http")
        .unwrap()
        .as_table_mut()
        .unwrap()
        .insert("version".into(), "v3".into());
    registry.validate(&config).unwrap();
    assert!(registry.listener_plan(&config).unwrap().is_empty());
    let (_, contexts) = registry.validate_with_contexts(&config).unwrap();
    assert!(contexts.tcp("http", "default").is_err());
    assert!(contexts.quic("http", "default").is_ok());
    let udp = registry.udp_listener_plan(&config).unwrap();
    assert_eq!(udp.len(), 1);
    assert_eq!(udp[0].address, "127.0.0.1:443".parse().unwrap());
    assert_eq!(udp[0].module, "http");
    drop(fixture);
    assert!(registry.validate(&config).unwrap_err().contains("tls"));
}

#[test]
fn inline_listen_defaults_are_independent_of_module_settings() {
    let section: toml::Value = r#"
        version = "v2"
        listen = [
            { address = "0.0.0.0:80" },
            { address = "0.0.0.0:443", versions = ["v1", "v2", "v3"], tls = true },
            { address = "127.0.0.1:8080", versions = ["v1", "v2"], tls = false },
            { address = "[::]:8443", versions = ["v2"], tls = true },
        ]
        [tls]
        certificate = "main.crt"
        private_key = "main.key"
    "#
    .parse()
    .unwrap();
    let config = HttpConfig::parse(Some(&section)).unwrap();
    let groups: Vec<_> = config.listener_groups().collect();
    assert_eq!(groups.len(), 4);
    assert!(groups[0].supports("v1"));
    assert!(!groups[0].supports("v2"));
    assert!(!groups[0].supports("v3"));
    assert!(groups[0].tls.is_none());
    assert!(groups[2].supports("v1") && groups[2].supports("v2"));
    assert!(groups[2].tls.is_none());
    let specs = HttpModule::new()
        .validate_and_declare_tls(Some(&section))
        .unwrap();
    assert_eq!(specs.len(), 2);
    assert_eq!(
        specs[0].tcp_alpn,
        Some(vec![b"h2".to_vec(), b"http/1.1".to_vec()])
    );
    assert_eq!(specs[0].quic_alpn, Some(vec![b"h3".to_vec()]));
    assert_eq!(specs[1].tcp_alpn, Some(vec![b"h2".to_vec()]));
    assert_eq!(specs[1].quic_alpn, None);
}

#[test]
fn inline_listen_deserializes_for_embedded_http_configs() {
    let config: HttpConfig = toml::from_str(
        r#"
        listen = [{ address = "127.0.0.1:80" }, { address = "127.0.0.1:443", tls = true }]
        [tls]
        certificate = "main.crt"
        private_key = "main.key"
        "#,
    )
    .unwrap();
    let groups: Vec<_> = config.listener_groups().collect();
    assert_eq!(groups.len(), 2);
    assert!(groups[0].tls.is_none());
    assert_eq!(groups[1].tls.unwrap().certificate, "main.crt");
}

#[test]
fn inline_listen_preserves_order_and_legacy_inheritance() {
    let config = parse(
        r#"
        version = "v2"
        listen = [{ address = "127.0.0.1:80" }, "127.0.0.1:443"]
        [tls]
        certificate = "main.crt"
        private_key = "main.key"
        [[listeners]]
        address = "[::]:8443"
    "#,
    )
    .unwrap();
    let groups: Vec<_> = config.listener_groups().collect();
    assert_eq!(groups.len(), 3);
    assert_eq!(groups[0].addresses, ["127.0.0.1:80"]);
    assert_eq!(groups[1].addresses, ["127.0.0.1:443"]);
    assert_eq!(groups[2].addresses, ["[::]:8443"]);
    for group in &groups[1..] {
        assert!(group.supports("v2") && !group.supports("v1"));
        assert_eq!(group.tls.unwrap().certificate, "main.crt");
    }
}

#[test]
fn inline_listen_rejects_malformed_or_ambiguous_entries() {
    for entry in [
        "{}",
        "['127.0.0.1:80', ['v1'], false]",
        "{ip='127.0.0.1', port=80}",
        "{address='localhost:80'}",
        "{address='127.0.0.1:0'}",
        "{address='127.0.0.1:80', version='v2'}",
        "{address='127.0.0.1:80', versions='v2'}",
        "{address='127.0.0.1:80', versions=[]}",
        "{address='127.0.0.1:80', versions=['v1','v1']}",
        "{address='127.0.0.1:80', versions=['v4']}",
        "{address='127.0.0.1:80', tls='true'}",
        "{address='127.0.0.1:80', tls={certificate='c',private_key='k'}}",
        "{address='127.0.0.1:80', tls=true}",
        "{address='127.0.0.1:80'}, '127.0.0.1:80'",
        "'https://:443'",
    ] {
        assert!(parse(&format!("listen=[{entry}]")).is_err(), "{entry}");
    }
    let error = parse(
        r#"
        listen = [{ address = "127.0.0.1:443", versions = ["v3"] }]
        [tls]
        certificate = "c"
        private_key = "k"
        "#,
    )
    .unwrap_err();
    assert!(
        error.contains("v3") && error.contains("tls = true"),
        "{error}"
    );
}

#[test]
fn per_listener_transport_plans_share_indices_but_keep_tls_and_alpn_separate() {
    let mut config = Config::default();
    let section: toml::Value = r#"
        versions = ["v1", "v2"]
        [tls]
        certificate = "main.crt"
        private_key = "main.key"
        client_auth = "required"
        client_ca_file = "main.ca"
        [[listeners]]
        address = "0.0.0.0:80"
        version = "v1"
        tls = false
        [[listeners]]
        address = "0.0.0.0:8443"
        version = "v3"
        [listeners.tls]
        certificate = "quic.crt"
        private_key = "quic.key"
        handshake_timeout_ms = 1234
        [[listeners]]
        address = "0.0.0.0:443"
        tls = true
        [[listeners]]
        address = "[::]:443"
        versions = ["v2", "v3"]
        [[sites]]
        server_names = ["site.example"]
        [sites.tls]
        certificate = "site.crt"
        private_key = "site.key"
    "#
    .parse()
    .unwrap();
    let http = HttpModule::new();
    let specs = http.validate_and_declare_tls(Some(&section)).unwrap();
    assert_eq!(specs.len(), 3);
    assert_eq!(specs[0].tcp_alpn, None);
    assert_eq!(specs[0].quic_alpn, Some(vec![b"h3".to_vec()]));
    assert_eq!(specs[0].certificate, "quic.crt");
    assert_eq!(specs[0].handshake_timeout_ms, 1234);
    assert_eq!(specs[0].client_auth, ClientAuth::Off);
    assert_eq!(
        specs[1].tcp_alpn,
        Some(vec![b"h2".to_vec(), b"http/1.1".to_vec()])
    );
    assert_eq!(specs[1].quic_alpn, None);
    assert_eq!(specs[2].tcp_alpn, Some(vec![b"h2".to_vec()]));
    assert_eq!(specs[2].quic_alpn, Some(vec![b"h3".to_vec()]));
    for spec in &specs[1..] {
        assert_eq!(spec.certificate, "main.crt");
        assert_eq!(spec.client_auth, ClientAuth::Required);
    }
    for (i, spec) in specs.iter().enumerate() {
        assert!(specs[..i].iter().all(|other| other.name != spec.name));
        assert_eq!(spec.sni[0].server_names, ["site.example"]);
    }
    config.modules.insert("http".into(), section);
    let bindings = |entries: Vec<aeg_maia::net::ListenerSpec>| {
        entries
            .into_iter()
            .map(|entry| format!("{}@{}", entry.name, entry.address))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        bindings(http.listeners(&config).unwrap()),
        ["http-0@0.0.0.0:80", "http-2@0.0.0.0:443", "http-3@[::]:443",]
    );
    assert_eq!(
        bindings(http.udp_listeners(&config).unwrap()),
        ["http-1@0.0.0.0:8443", "http-3@[::]:443",]
    );
}

#[test]
fn per_listener_checks_use_effective_protocols_and_tls() {
    let tls = "tls = { certificate='cert', private_key='key' }";
    let address = "[[listeners]]\naddress='127.0.0.1:443'";
    let v2 = format!("{address}\nversion='v2'");
    let v3 = format!("{address}\nversion='v3'");
    let config = parse(&v2).unwrap();
    assert!(config.supports("v2") && !config.supports("v1"));
    parse(&format!(
        "max_header_bytes=166\n{v2}\n[[listeners]]\naddress='[::1]:443'\n{tls}"
    ))
    .unwrap();
    parse(&format!("http3_zero_rtt=true\n{v3}\n{tls}")).unwrap();
    parse(&format!("listen=['127.0.0.1:80']\n{v2}\n{tls}")).unwrap();
    for bad in [
        format!("{address}\nversions=[]"),
        format!("{address}\nversions=['v1','v1']"),
        format!("{address}\nversion='v4'"),
        format!("{address}\nversion='v1'\nversions=['v2']"),
        format!("{address}\ntls=true"),
        format!("{address}\ntls={{certificate='c'}}"),
        format!("{address}\ntls='false'"),
        format!("{address}\nunknown=true"),
        format!("{v3}\ntls=false"),
        format!("{tls}\n{v3}\ntls=false"),
        format!("{v3}\n[[listeners]]\naddress='[::1]:443'\n{tls}"),
        format!(
            "http3_zero_rtt=true\n{v3}\n[listeners.tls]\ncertificate='c'\nprivate_key='k'\n[listeners.tls.session]\nenabled=false"
        ),
        format!("listen=['127.0.0.1:443']\n{address}"),
        format!("{address}\n{address}"),
        format!("max_header_bytes=166\n{v2}\n{tls}"),
        format!("max_buffer_bytes=32768\n{v2}"),
        format!("{v2}\n[[routes]]\nheaders={{HTTP2-Settings='x'}}"),
        "[[listeners]]\naddress='localhost:80'".into(),
        "[[listeners]]\naddress='[::1]:0'".into(),
    ] {
        assert!(parse(&bad).is_err(), "{bad}");
    }
}

#[test]
fn per_listener_registry_checks_each_certificate_and_keeps_legacy_listeners() {
    let first = Fixture::new();
    let other = Fixture::new();
    let mut config = first.config();
    config
        .modules
        .get_mut("http")
        .unwrap()
        .as_table_mut()
        .unwrap()
        .insert(
            "listeners".into(),
            toml::Value::Array(vec![toml::Value::Table(toml::toml! {
                address = "127.0.0.1:9443"
                [tls]
                certificate = (other.tls.certificate.clone())
                private_key = (other.tls.private_key.clone())
            })]),
        );
    let registry = http_registry();
    registry.validate(&config).unwrap();
    assert_eq!(registry.listener_plan(&config).unwrap().len(), 2);
    std::fs::remove_file(&other.tls.private_key).unwrap();
    assert!(registry.validate(&config).is_err());
}

#[test]
fn per_listener_same_address_allows_disjoint_transports_only() {
    let tcp = "listen=['127.0.0.1:443']\nversion='v2'";
    let udp = "[[listeners]]\naddress='127.0.0.1:443'\nversion='v3'\ntls={certificate='c',private_key='k'}";
    let http = parse(&format!("{tcp}\n{udp}")).unwrap();
    assert!(http.supports("v2") && http.supports("v3"));
    assert!(
        parse(&format!("{udp}\n{udp}"))
            .unwrap_err()
            .contains("duplicate")
    );
    let mixed = udp.replace("version='v3'", "versions=['v1','v3']");
    assert!(
        parse(&format!("{tcp}\n{mixed}"))
            .unwrap_err()
            .contains("duplicate")
    );
}

#[test]
fn per_listener_overrides_do_not_hide_an_invalid_tls_default() {
    let config = r#"
        [tls]
        certificate = "bad.crt"
        private_key = "bad.key"
        handshake_timeout_ms = 0
        [[listeners]]
        address = "127.0.0.1:80"
        tls = false
    "#;
    assert!(parse(config).unwrap_err().contains("handshake_timeout_ms"));
}

#[test]
fn site_sni_certificates_only_join_the_listeners_serving_that_site() {
    let config = r#"
        listen = ["127.0.0.1:443"]
        [tls]
        certificate = "main.pem"
        private_key = "main.key"
        [[sites]]
        server_names = ["app.test"]
        tls = {certificate = "legacy.pem", private_key = "legacy.key"}
        [[listeners]]
        address = "127.0.0.1:8443"
        tls = true
        [[listeners.sites]]
        server_names = ["app.test", "public.test"]
        tls = {certificate = "public.pem", private_key = "public.key"}
        [[listeners]]
        address = "127.0.0.1:9443"
        versions = ["v2", "v3"]
        [[listeners.sites]]
        server_names = ["app.test", "internal.test"]
        tls = {certificate = "private.pem", private_key = "private.key"}
    "#;
    let specs = parse(config).unwrap().effective_tls().unwrap();
    assert_eq!(specs.len(), 3);
    for (spec, cert) in specs
        .iter()
        .zip(["legacy.pem", "public.pem", "private.pem"])
    {
        assert_eq!(spec.sni.len(), 1);
        assert_eq!(spec.sni[0].certificate, cert);
    }
    let plain = config.replace("tls = true", "tls = false");
    let error = parse(&plain).unwrap_err();
    assert!(
        error.contains("listeners[0].sites[0].tls requires a TLS listener"),
        "{error}"
    );
}
