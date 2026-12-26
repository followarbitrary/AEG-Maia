//! Reusable client policies and per-generation trust material. No transport
//! or application protocol owns a platform trust store or reads PEM files.

use super::{
    MAX_PEM_BYTES, TlsContextManager, load_certified_key_with, parse_certificates, rustls,
};
use crate::config::ConfigSource;
use ring::digest::{Context, SHA256, digest};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::sign::{CertifiedKey, SingleCertAndKey};
use serde::Deserialize;
use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::io::Read;
use std::net::IpAddr;
use std::sync::{Arc, Mutex};

/// Client-side TLS policy for an outbound connection.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ClientTlsPolicy {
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

impl Default for ClientTlsPolicy {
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

impl ClientTlsPolicy {
    /// Validate configuration without reading files or resolving any names.
    pub fn validate_structure(&self) -> Result<(), String> {
        if !(1..=300_000).contains(&self.handshake_timeout_ms) {
            return Err("handshake_timeout_ms must be between 1 and 300000".into());
        }
        if self.client_cert.is_some() != self.client_key.is_some() {
            return Err("client_cert and client_key must be set together".into());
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
                    "{field} requires a nonempty path of at most 4096 bytes without NUL"
                ));
            }
        }
        if let Some(name) = &self.server_name {
            dns_name(name)?;
        }
        Ok(())
    }

    /// Validate explicit credentials without touching the system trust store.
    pub fn validate_files(&self) -> Result<(), String> {
        Materials::default().prepare(self, &mut Vec::new())
    }

    /// Select the configured DNS name or derive the identity from the host.
    /// An IP address is verified against the IP SAN and sends no DNS SNI.
    pub fn identity(&self, host: &str) -> Result<ServerName<'static>, String> {
        self.validate_structure()?;
        match &self.server_name {
            Some(name) => dns_name(name),
            None => match host.parse::<IpAddr>() {
                Ok(ip) => Ok(ServerName::from(ip)),
                Err(_) => dns_name(host.strip_suffix('.').unwrap_or(host)),
            },
        }
    }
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
    super::normalize_server_name(name)
        .and_then(|name| ServerName::try_from(name).map_err(|e| e.to_string()))
        .map_err(|_| "server_name requires an exact ASCII DNS name".into())
}

fn load_roots(file: File) -> Result<Material<rustls::RootCertStore>, String> {
    let mut roots = rustls::RootCertStore::empty();
    let metadata = file.metadata().map_err(|e| e.to_string())?;
    if !metadata.is_file() || metadata.len() > MAX_PEM_BYTES {
        return Err("expected a regular PEM file of at most 1 MiB".into());
    }
    let mut pem = Vec::with_capacity(metadata.len() as usize);
    file.take(MAX_PEM_BYTES + 1)
        .read_to_end(&mut pem)
        .map_err(|e| e.to_string())?;
    if pem.len() as u64 > MAX_PEM_BYTES {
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
    Ok(Material {
        sha256: digest(&SHA256, &pem)
            .as_ref()
            .try_into()
            .expect("SHA-256 length"),
        value: Arc::new(roots),
    })
}

fn system_roots() -> Result<Arc<rustls::RootCertStore>, String> {
    let native = rustls_native_certs::load_native_certs();
    let mut roots = rustls::RootCertStore::empty();
    roots.add_parsable_certificates(native.certs);
    if roots.is_empty() {
        let mut error = "client TLS: no usable system roots".to_string();
        if let Some(cause) = native.errors.first() {
            error.push_str(&format!(": {cause}"));
        }
        return Err(error);
    }
    Ok(Arc::new(roots))
}

/// One explicit policy and its diagnostic path in the declaring module.
#[derive(Clone, Debug)]
pub struct ClientTlsDeclaration {
    pub location: String,
    pub policy: ClientTlsPolicy,
}

impl ClientTlsDeclaration {
    pub fn validate(&self) -> Result<(), String> {
        self.policy
            .validate_files()
            .map_err(|e| format!("{}.{e}", self.location))
    }
}

struct Material<T> {
    sha256: [u8; 32],
    value: Arc<T>,
}

/// The paths index this generation's files. Context sharing and pool keys
/// use their contents, so an in-place certificate rotation changes identity.
#[derive(Default)]
struct Materials {
    roots: BTreeMap<String, Material<rustls::RootCertStore>>,
    identities: BTreeMap<(String, String), Material<CertifiedKey>>,
}

impl Materials {
    fn prepare(
        &mut self,
        policy: &ClientTlsPolicy,
        sources: &mut Vec<ConfigSource>,
    ) -> Result<(), String> {
        policy.validate_structure()?;
        let mut open = |path: &str| -> std::io::Result<File> {
            let (file, source) = ConfigSource::open(path.as_ref())?;
            sources.push(source);
            Ok(file)
        };
        if let Some(path) = &policy.ca_file {
            if !self.roots.contains_key(path) {
                let ca = open(path)
                    .map_err(|e| e.to_string())
                    .and_then(load_roots)
                    .map_err(|e| format!("ca_file {path:?}: {e}"))?;
                self.roots.insert(path.clone(), ca);
            }
        }
        if let Some((cert, key)) = policy.client_cert.as_ref().zip(policy.client_key.as_ref()) {
            if let std::collections::btree_map::Entry::Vacant(entry) =
                self.identities.entry((cert.clone(), key.clone()))
            {
                let value = load_certified_key_with(cert, key, open)
                    .map_err(|e| format!("client_cert/client_key: {e}"))?;
                value
                    .keys_match()
                    .map_err(|e| format!("client_cert/client_key: {e}"))?;
                entry.insert(Material {
                    sha256: client_fingerprint(&value),
                    value,
                });
            }
        }
        Ok(())
    }

    fn resolve(&self, policy: &ClientTlsPolicy) -> Result<Credentials, String> {
        let roots = policy
            .ca_file
            .as_ref()
            .map(|path| {
                self.roots
                    .get(path)
                    .ok_or_else(|| format!("undeclared TLS ca_file {path:?}"))
            })
            .transpose()?;
        let client = policy
            .client_cert
            .as_ref()
            .zip(policy.client_key.as_ref())
            .map(|(cert, key)| {
                self.identities
                    .get(&(cert.clone(), key.clone()))
                    .ok_or_else(|| format!("undeclared TLS client identity {cert:?}"))
            })
            .transpose()?;
        Ok(Credentials {
            trust: TrustKey {
                verify: policy.verify,
                ca_sha256: roots.map(|ca| ca.sha256),
                client_sha256: client.map(|id| id.sha256),
            },
            roots: roots.map(|ca| ca.value.clone()),
            client: client.map(|id| id.value.clone()),
        })
    }
}

struct Credentials {
    trust: TrustKey,
    roots: Option<Arc<rustls::RootCertStore>>,
    client: Option<Arc<CertifiedKey>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct TrustKey {
    verify: bool,
    ca_sha256: Option<[u8; 32]>,
    client_sha256: Option<[u8; 32]>,
}

/// The TLS part of a pool key. Callers also partition sockets by endpoint,
/// transport, application protocol and any application-specific boundaries.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ClientTlsKey {
    name: ServerName<'static>,
    trust: TrustKey,
}

/// A reusable worker configuration paired with the target's server name.
/// Bind this handle once and start a fresh handshake for each new connection.
#[derive(Debug, Clone)]
pub struct ClientTlsContext<const QUIC: bool> {
    config: Arc<rustls::ClientConfig>,
    key: ClientTlsKey,
}

pub type TcpClientTlsContext = ClientTlsContext<false>;
pub type QuicClientTlsContext = ClientTlsContext<true>;

impl<const QUIC: bool> ClientTlsContext<QUIC> {
    pub fn key(&self) -> &ClientTlsKey {
        &self.key
    }

    pub fn client_config(&self) -> &Arc<rustls::ClientConfig> {
        &self.config
    }

    pub fn server_name(&self) -> &ServerName<'static> {
        &self.key.name
    }
}

#[derive(PartialEq, Eq, Hash)]
struct ConfigKey {
    trust: TrustKey,
    quic: bool,
    alpn: Vec<u8>,
}

#[derive(Default)]
struct ClientCache {
    standalone: Materials,
    system: Option<Result<Arc<rustls::RootCertStore>, String>>,
    configs: HashMap<ConfigKey, Arc<rustls::ClientConfig>>,
}

impl ClientCache {
    fn system_roots(&mut self) -> Result<Arc<rustls::RootCertStore>, String> {
        self.system.get_or_insert_with(system_roots).clone()
    }

    fn config(
        &mut self,
        key: ConfigKey,
        creds: Credentials,
    ) -> Result<Arc<rustls::ClientConfig>, String> {
        if let Some(config) = self.configs.get(&key) {
            return Ok(config.clone());
        }
        #[allow(deprecated)]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let algorithms = provider.signature_verification_algorithms;
        let quic_versions = [&rustls::version::TLS13];
        let builder = rustls::ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(if key.quic {
                &quic_versions
            } else {
                rustls::DEFAULT_VERSIONS
            })
            .map_err(|e| format!("client TLS versions: {e}"))?;
        let builder = if key.trust.verify {
            builder.with_root_certificates(match creds.roots {
                Some(roots) => roots,
                None => self.system_roots()?,
            })
        } else {
            builder
                .dangerous()
                .with_custom_certificate_verifier(Arc::new(SignatureOnly(algorithms)))
        };
        // Each builder creates its own session store. Cloning a ClientConfig
        // and changing the ALPN would also clone its resumption cache.
        let mut config = match creds.client {
            Some(client) => {
                builder.with_client_cert_resolver(Arc::new(SingleCertAndKey::from(client)))
            }
            None => builder.with_no_client_auth(),
        };
        config.enable_early_data = false;
        config.alpn_protocols = vec![key.alpn.clone()];
        let config = Arc::new(config);
        self.configs.insert(key, config.clone());
        Ok(config)
    }
}

#[derive(Default)]
pub(super) struct ClientContexts {
    // Only standalone managers are allowed to read undeclared files. Worker
    // startup never falls back to the filesystem on a missing declaration.
    generation: Option<Arc<Materials>>,
    cache: Mutex<ClientCache>,
}

impl ClientContexts {
    pub(super) fn for_registry() -> Self {
        Self {
            generation: Some(Arc::default()),
            ..Self::default()
        }
    }

    pub(super) fn for_worker(&self) -> Self {
        Self {
            generation: self.generation.clone(),
            ..Self::default()
        }
    }

    #[cfg(any(windows, test))]
    pub(super) fn update_digest(&self, hash: &mut Context) {
        if let Some(materials) = &self.generation {
            // The configuration snapshot fixes paths. Bind their contents
            // in BTreeMap order and keep private key material out of IPC.
            hash.update(&(materials.roots.len() as u64).to_be_bytes());
            for ca in materials.roots.values() {
                hash.update(&ca.sha256);
            }
            hash.update(&(materials.identities.len() as u64).to_be_bytes());
            for id in materials.identities.values() {
                hash.update(&id.sha256);
            }
        }
    }
}

impl TlsContextManager {
    pub(crate) fn register_clients(
        &mut self,
        policies: Vec<ClientTlsDeclaration>,
        sources: &mut Vec<ConfigSource>,
    ) -> Result<(), String> {
        let materials = self
            .clients
            .generation
            .as_mut()
            .and_then(Arc::get_mut)
            .ok_or("client TLS declarations must precede worker startup")?;
        for declaration in policies {
            materials
                .prepare(&declaration.policy, sources)
                .map_err(|e| format!("{}.{e}", declaration.location))?;
        }
        Ok(())
    }

    /// Resolve the name and reuse the worker's TCP policy for this ALPN.
    pub fn client_tcp(
        &self,
        policy: &ClientTlsPolicy,
        host: &str,
        alpn: &[u8],
    ) -> Result<TcpClientTlsContext, String> {
        self.client(policy, host, alpn)
    }

    /// Resolve the name and reuse a QUIC-only TLS 1.3 policy for this ALPN.
    pub fn client_quic(
        &self,
        policy: &ClientTlsPolicy,
        host: &str,
        alpn: &[u8],
    ) -> Result<QuicClientTlsContext, String> {
        self.client(policy, host, alpn)
    }

    fn client<const QUIC: bool>(
        &self,
        policy: &ClientTlsPolicy,
        host: &str,
        alpn: &[u8],
    ) -> Result<ClientTlsContext<QUIC>, String> {
        if !(1..=255).contains(&alpn.len()) {
            return Err("client TLS ALPN identifier must contain 1..=255 bytes".into());
        }
        let name = policy.identity(host)?;
        // Held only during handler construction. Per-connection handshakes
        // receive a typed handle and use no registry or cache lock.
        let mut cache = self
            .clients
            .cache
            .lock()
            .map_err(|_| "client TLS cache poisoned")?;
        let credentials = match &self.clients.generation {
            Some(materials) => materials.resolve(policy)?,
            None => {
                cache.standalone.prepare(policy, &mut Vec::new())?;
                cache.standalone.resolve(policy)?
            }
        };
        let key = ClientTlsKey {
            name,
            trust: credentials.trust.clone(),
        };
        let config = cache.config(
            ConfigKey {
                trust: key.trust.clone(),
                quic: QUIC,
                alpn: alpn.to_vec(),
            },
            credentials,
        )?;
        Ok(ClientTlsContext { key, config })
    }
}

#[cfg(test)]
mod tests;
