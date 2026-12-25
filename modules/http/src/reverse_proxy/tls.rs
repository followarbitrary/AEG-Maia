//! Client TLS for a configured upstream.

use aeg_maia::net::tls::{load_certified_key, parse_certificates, rustls};
use ring::digest::{Context, SHA256, digest};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, DnsName, ServerName, UnixTime};
use rustls::sign::{CertifiedKey, SingleCertAndKey};
use serde::Deserialize;
use std::fs::File;
use std::io::Read;
use std::net::IpAddr;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

const MAX_CA_BYTES: u64 = 1024 * 1024;

/// Client-side TLS policy for a reverse proxy route.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ProxyTlsConfig {
    /// Exact DNS name for both certificate verification and SNI.
    pub server_name: Option<String>,
    /// Disabling verification allows an attacker to impersonate the upstream.
    pub verify: bool,
    /// Trust only this PEM bundle when set. Otherwise use the system roots.
    pub ca_file: Option<String>,
    /// PEM certificate chain and matching private key for mutual TLS.
    pub client_cert: Option<String>,
    pub client_key: Option<String>,
    pub handshake_timeout_ms: u64,
}

impl Default for ProxyTlsConfig {
    fn default() -> Self {
        Self {
            server_name: None,
            verify: true,
            ca_file: None,
            client_cert: None,
            client_key: None,
            handshake_timeout_ms: 5_000,
        }
    }
}

/// A pooled socket carries both the trust decision and the client identity.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(super) struct TlsKey {
    name: ServerName<'static>,
    verify: bool,
    // Fingerprints follow rotations even if configured paths stay the same.
    ca_sha256: Option<[u8; 32]>,
    client_sha256: Option<[u8; 32]>,
}

#[derive(Debug, Clone)]
pub(super) struct ClientTls {
    pub(super) key: TlsKey,
    pub(super) server_name: ServerName<'static>,
    pub(super) config: Arc<rustls::ClientConfig>,
    pub(super) timeout: Duration,
}

impl ClientTls {
    // Keep the HTTP/1.1 pool and health probe configuration unchanged.
    pub(super) fn with_alpn(&self, protocol: &[u8]) -> Arc<rustls::ClientConfig> {
        let mut config = (*self.config).clone();
        config.alpn_protocols = vec![protocol.to_vec()];
        Arc::new(config)
    }
}

impl ProxyTlsConfig {
    /// Validate configuration without reading files or resolving any names.
    pub fn validate_structure(&self) -> Result<(), String> {
        if !(1..=300_000).contains(&self.handshake_timeout_ms) {
            return Err("proxy_tls.handshake_timeout_ms must be between 1 and 300000".into());
        }
        if self.client_cert.is_some() != self.client_key.is_some() {
            return Err(
                "proxy_tls.client_cert and proxy_tls.client_key must be set together".into(),
            );
        }
        for (field, path) in [
            ("ca_file", &self.ca_file),
            ("client_cert", &self.client_cert),
            ("client_key", &self.client_key),
        ] {
            if path.as_ref().is_some_and(|path| {
                path.trim().is_empty() || path.len() > 4096 || path.contains('\0')
            }) {
                return Err(format!(
                    "proxy_tls.{field} requires a nonempty path of at most 4096 bytes without NUL"
                ));
            }
        }
        if let Some(name) = &self.server_name {
            dns_name(name)?;
        }
        Ok(())
    }

    /// The master only checks explicit files. Platform trust stores are
    /// initialized in the worker after fork.
    pub(crate) fn validate_files(&self) -> Result<(), String> {
        self.validate_structure()?;
        self.custom_roots(&mut rustls::RootCertStore::empty())?;
        self.client_identity()?;
        Ok(())
    }

    fn custom_roots(&self, roots: &mut rustls::RootCertStore) -> Result<Option<[u8; 32]>, String> {
        self.ca_file
            .as_deref()
            .map(|path| {
                load_roots(path, roots).map_err(|e| format!("proxy_tls.ca_file {path:?}: {e}"))
            })
            .transpose()
    }

    fn client_identity(&self) -> Result<Option<Arc<CertifiedKey>>, String> {
        let (Some(cert), Some(key)) = (&self.client_cert, &self.client_key) else {
            return Ok(None);
        };
        let client = load_certified_key(cert, key)
            .map_err(|e| format!("proxy_tls.client_cert/client_key: {e}"))?;
        client
            .keys_match()
            .map_err(|e| format!("proxy_tls.client_cert/client_key: {e}"))?;
        Ok(Some(client))
    }

    pub(super) fn identity(&self, host: &str) -> Result<ServerName<'static>, String> {
        self.validate_structure()?;
        match &self.server_name {
            Some(name) => dns_name(name),
            None => match host.parse::<IpAddr>() {
                Ok(ip) => Ok(ServerName::from(ip)),
                Err(_) => dns_name(host.strip_suffix('.').unwrap_or(host)),
            },
        }
    }

    pub(super) fn load(&self, host: &str) -> Result<ClientTls, String> {
        let server_name = self.identity(host)?;
        let mut roots = rustls::RootCertStore::empty();
        let ca_sha256 = self.custom_roots(&mut roots)?;
        let client = self.client_identity()?;
        let client_sha256 = client.as_deref().map(client_fingerprint);
        #[allow(deprecated)]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let algorithms = provider.signature_verification_algorithms;
        let builder = rustls::ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS13, &rustls::version::TLS12])
            .map_err(|e| format!("upstream TLS versions: {e}"))?;
        let builder = if self.verify {
            let roots = if ca_sha256.is_some() {
                Arc::new(roots)
            } else {
                system_roots()?
            };
            builder.with_root_certificates(roots)
        } else {
            builder
                .dangerous()
                .with_custom_certificate_verifier(Arc::new(SignatureOnly(algorithms)))
        };
        let mut config = match client {
            Some(client) => {
                builder.with_client_cert_resolver(Arc::new(SingleCertAndKey::from(client)))
            }
            None => builder.with_no_client_auth(),
        };
        config.enable_early_data = false;
        config.alpn_protocols = vec![b"http/1.1".to_vec()];
        Ok(ClientTls {
            key: TlsKey {
                name: server_name.clone(),
                verify: self.verify,
                ca_sha256,
                client_sha256,
            },
            server_name,
            config: Arc::new(config),
            timeout: Duration::from_millis(self.handshake_timeout_ms),
        })
    }
}

// Only worker-side load() reaches this cache. Each new worker, including a
// replacement after reload, inherits an uninitialized cell from the master.
fn system_roots() -> Result<Arc<rustls::RootCertStore>, String> {
    static ROOTS: OnceLock<Result<Arc<rustls::RootCertStore>, String>> = OnceLock::new();
    ROOTS
        .get_or_init(|| {
            let native = rustls_native_certs::load_native_certs();
            let mut roots = rustls::RootCertStore::empty();
            roots.add_parsable_certificates(native.certs);
            if roots.is_empty() {
                let mut error = "proxy_tls: no usable system roots".to_string();
                if let Some(cause) = native.errors.first() {
                    error.push_str(&format!(": {cause}"));
                }
                return Err(error);
            }
            Ok(Arc::new(roots))
        })
        .clone()
}

fn client_fingerprint(client: &CertifiedKey) -> [u8; 32] {
    // The private key was matched to the leaf. Only hash the public chain.
    let mut hash = Context::new(&SHA256);
    for cert in &client.cert {
        hash.update(&(cert.len() as u64).to_be_bytes());
        hash.update(cert.as_ref());
    }
    hash.finish().as_ref().try_into().expect("SHA-256 length")
}

/// Explicit verify=false skips issuer and identity checks only. Both versions
/// must still prove possession of the presented certificate's private key.
#[derive(Debug)]
struct SignatureOnly(rustls::crypto::WebPkiSupportedAlgorithms);

impl ServerCertVerifier for SignatureOnly {
    fn verify_server_cert(
        &self,
        _: &CertificateDer<'_>,
        _: &[CertificateDer<'_>],
        _: &ServerName<'_>,
        _: &[u8],
        _: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        signature: &rustls::DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(message, cert, signature, &self.0)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        signature: &rustls::DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(message, cert, signature, &self.0)
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.0.supported_schemes()
    }
}

fn dns_name(name: &str) -> Result<ServerName<'static>, String> {
    // DnsName also accepts underscores and a final dot. Match the stricter
    // exact names used for incoming SNI configuration.
    const INVALID: &str = "proxy_tls.server_name requires an exact ASCII DNS name";
    if name.len() > 253 || !name.is_ascii() || name.contains('_') || name.ends_with('.') {
        return Err(INVALID.into());
    }
    DnsName::try_from(name.to_ascii_lowercase())
        .map(ServerName::DnsName)
        .map_err(|_| INVALID.into())
}

fn load_roots(path: &str, roots: &mut rustls::RootCertStore) -> Result<[u8; 32], String> {
    let mut options = File::options();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NONBLOCK | libc::O_NOCTTY);
    }
    let file = options.open(path).map_err(|e| e.to_string())?;
    let metadata = file.metadata().map_err(|e| e.to_string())?;
    if !metadata.is_file() || metadata.len() > MAX_CA_BYTES {
        return Err("expected a regular PEM file of at most 1 MiB".into());
    }
    let mut pem = Vec::with_capacity(metadata.len() as usize);
    file.take(MAX_CA_BYTES + 1)
        .read_to_end(&mut pem)
        .map_err(|e| e.to_string())?;
    if pem.len() as u64 > MAX_CA_BYTES {
        return Err("PEM file exceeds 1 MiB".into());
    }
    let certificates = parse_certificates(&pem).map_err(|e| match e {
        rustls::pki_types::pem::Error::NoItemsFound => "expected only PEM certificates",
        _ => "invalid certificate PEM",
    })?;
    if certificates.is_empty() {
        return Err("PEM file contains no certificates".into());
    }
    for cert in certificates {
        roots
            .add(cert)
            .map_err(|e| format!("invalid trust anchor: {e}"))?;
    }
    Ok(digest(&SHA256, &pem)
        .as_ref()
        .try_into()
        .expect("SHA-256 length"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Fixture(PathBuf);

    impl Fixture {
        fn new() -> Self {
            static NEXT: AtomicUsize = AtomicUsize::new(0);
            let path = std::env::temp_dir().join(format!(
                "maia-proxy-tls-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            fs::create_dir(&path).unwrap();
            Self(path)
        }

        fn policy(&self, filename: &str, pem: impl AsRef<[u8]>) -> ProxyTlsConfig {
            let file = self.0.join(filename);
            fs::write(&file, pem).unwrap();
            ProxyTlsConfig {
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
        let mut policy: ProxyTlsConfig = toml::from_str("ca_file = 'missing/roots.pem'").unwrap();
        assert_eq!(policy.handshake_timeout_ms, 5000);
        assert!(policy.server_name.is_none());
        assert!(policy.verify);
        assert!(
            !toml::from_str::<ProxyTlsConfig>("verify = false")
                .unwrap()
                .verify
        );
        assert!(toml::from_str::<ProxyTlsConfig>("unknown = false").is_err());
        for incomplete in ["client_cert = 'cert.pem'", "client_key = 'key.pem'"] {
            let incomplete: ProxyTlsConfig = toml::from_str(incomplete).unwrap();
            assert!(incomplete.validate_structure().is_err());
        }
        let mut client: ProxyTlsConfig =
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
        let policy = ProxyTlsConfig::default();
        policy.validate_files().unwrap();
        let tls = policy.load("up.test");
        match system_roots() {
            Ok(roots) => {
                assert!(!roots.is_empty());
                assert!(Arc::ptr_eq(&roots, &system_roots().unwrap()));
                let key = tls.unwrap().key;
                assert!(key.verify);
                assert!(key.ca_sha256.is_none());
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
            format!("{pem}-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n")
                .into_bytes(),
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
            assert!(message.starts_with("proxy_tls.ca_file "));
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
        client: ClientTls,
        server: Arc<rustls::ServerConfig>,
    ) -> Result<Option<String>, rustls::Error> {
        let mut client = rustls::ClientConnection::new(client.config, client.server_name)?;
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
                    rustls::pki_types::PrivatePkcs8KeyDer::from(cert.key_pair.serialize_der())
                        .into(),
                )
                .unwrap();
            server.alpn_protocols = vec![b"http/1.1".to_vec()];
            let server = Arc::new(server);
            let connect = |tls: ClientTls| handshake(tls, server.clone());
            let tls = policy.load("UP.Test.").unwrap();
            assert_eq!(tls.timeout, Duration::from_secs(5));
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
                    rustls::pki_types::PrivatePkcs8KeyDer::from(other.key_pair.serialize_der())
                        .into(),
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
}
