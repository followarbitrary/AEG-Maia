//! Named, protocol-neutral server contexts. A declaration contains sources and
//! policy only. A prepared context owns credentials and never opens files at accept.

use super::client::ClientContexts;
use super::provider::{CertificatePublisher, Providers, provider_pair};
use super::session::configure_cache;
use super::{SessionPolicy, load_certified_key_with, load_roots, rustls};
use crate::config::ConfigSource;
use rustls::server::{WebPkiClientVerifier, danger::ClientCertVerifier};
use serde::Deserialize;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

/// Policy for an SNI value not associated with a certificate, or absent SNI.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SniPolicy {
    #[default]
    Fallback,
    Reject,
}

/// Inbound TLS client authentication for all names in one context.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ClientAuth {
    /// Do not request a certificate.
    #[default]
    Off,
    /// Accept an absent certificate. Verify any certificate that is presented.
    Optional,
    /// Reject a handshake without a trusted client certificate.
    Required,
}

/// A certificate selected by exact DNS names or single-label wildcards.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SniCertificateConfig {
    pub server_names: Vec<String>,
    pub certificate: String,
    pub private_key: String,
}

/// One module-local identity, optionally usable by both TCP and QUIC.
/// TCP and QUIC share a certificate resolver but own distinct session stores.
/// `None` disables the transport. TCP may omit ALPN with `Some(vec![])`.
#[derive(Clone, Debug)]
pub struct TlsContextSpec {
    pub name: String,
    pub certificate: String,
    pub private_key: String,
    pub handshake_timeout_ms: u64,
    pub client_auth: ClientAuth,
    /// PEM trust bundle required whenever client authentication is enabled.
    pub client_ca_file: Option<String>,
    pub server_names: Vec<String>,
    pub unknown_sni: SniPolicy,
    pub missing_sni: SniPolicy,
    pub sni: Vec<SniCertificateConfig>,
    pub session: SessionPolicy,
    pub tcp_alpn: Option<Vec<Vec<u8>>>,
    pub quic_alpn: Option<Vec<Vec<u8>>>,
    /// Allow QUIC early data with this context's worker-local session cache.
    /// TCP always waits for the handshake.
    pub quic_zero_rtt: bool,
}

impl Default for TlsContextSpec {
    fn default() -> Self {
        Self {
            name: "default".into(),
            certificate: String::new(),
            private_key: String::new(),
            handshake_timeout_ms: 10_000,
            client_auth: ClientAuth::Off,
            client_ca_file: None,
            server_names: vec![],
            unknown_sni: SniPolicy::default(),
            missing_sni: SniPolicy::default(),
            sni: vec![],
            session: SessionPolicy::default(),
            tcp_alpn: None,
            quic_alpn: None,
            quic_zero_rtt: false,
        }
    }
}

fn validate_path(name: &str, path: &str) -> Result<(), String> {
    if path.trim().is_empty() || path.len() > 4096 || path.contains('\0') {
        return Err(format!(
            "tls.{name} must be a nonempty path of at most 4096 bytes without NUL"
        ));
    }
    Ok(())
}

fn validate_paths(certificate: &str, private_key: &str) -> Result<(), String> {
    validate_path("certificate", certificate)?;
    validate_path("private_key", private_key)?;
    provider_pair(certificate, private_key).map(drop)
}

fn dns_label(label: &str) -> bool {
    !label.is_empty()
        && label.len() <= 63
        && label.as_bytes()[0].is_ascii_alphanumeric()
        && label.as_bytes()[label.len() - 1].is_ascii_alphanumeric()
        && label
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-')
}

/// No wildcard, IP literal, port, trailing dot, Unicode/IDNA or implicit suffix
/// matching: every configured name unambiguously identifies one DNS hostname.
pub fn normalize_server_name(name: &str) -> Result<String, String> {
    if name.is_empty()
        || name.len() > 253
        || !name.is_ascii()
        || name.parse::<std::net::IpAddr>().is_ok()
        || rustls::pki_types::DnsName::try_from(name).is_err()
        || !name.split('.').all(dns_label)
    {
        return Err(format!("tls invalid exact DNS server name {name:?}"));
    }
    Ok(name.to_ascii_lowercase())
}

// Wildcards apply only to server certificate selection. Outbound identities
// and HTTP site names still use normalize_server_name directly.
fn normalize_sni_pattern(name: &str) -> Result<String, String> {
    let Some(suffix) = name.strip_prefix("*.") else {
        return normalize_server_name(name);
    };
    if name.len() > 253 || !suffix.contains('.') {
        return Err(format!("tls invalid wildcard DNS name {name:?}"));
    }
    Ok(format!("*.{}", normalize_server_name(suffix)?))
}

impl TlsContextSpec {
    /// Check policy and naming without reading any files.
    pub fn validate_structure(&self) -> Result<(), String> {
        if self.name.is_empty() || self.name.contains("::") {
            return Err("tls context name must be nonempty and must not contain ::".into());
        }
        if self.tcp_alpn.is_none() && self.quic_alpn.is_none() {
            return Err("tls context requires TCP or QUIC".into());
        }
        if self.quic_alpn.as_ref().is_some_and(Vec::is_empty) {
            return Err("QUIC requires at least one ALPN identifier".into());
        }
        if self.quic_zero_rtt
            && (self.quic_alpn.is_none()
                || !self.session.enabled
                || self.session.tls13_tickets == 0)
        {
            return Err("QUIC 0-RTT requires QUIC ALPN and stateful TLS 1.3 tickets".into());
        }
        for protocols in self.tcp_alpn.iter().chain(&self.quic_alpn) {
            let mut encoded = 0;
            for protocol in protocols {
                if !(1..=255).contains(&protocol.len()) {
                    return Err("tls ALPN identifier must contain 1..=255 bytes".into());
                }
                encoded += 1 + protocol.len();
                if encoded > u16::MAX as usize {
                    return Err("tls ALPN list exceeds 65535 bytes".into());
                }
            }
        }
        validate_paths(&self.certificate, &self.private_key)?;
        match (self.client_auth, self.client_ca_file.as_deref()) {
            (ClientAuth::Off, None) => {}
            (ClientAuth::Off, Some(_)) => {
                return Err(
                    "tls.client_ca_file requires client_auth = optional or required".into(),
                );
            }
            (_, None) => return Err("tls.client_auth requires client_ca_file".into()),
            (_, Some(path)) => validate_path("client_ca_file", path)?,
        }
        if !(1..=300_000).contains(&self.handshake_timeout_ms) {
            return Err("tls.handshake_timeout_ms must be between 1 and 300000".into());
        }
        if self.sni.len() > 128 {
            return Err("tls.sni must contain at most 128 certificates".into());
        }
        let mut names = HashSet::new();
        let mut check_name = |name: &str| {
            if !names.insert(normalize_sni_pattern(name)?) {
                return Err(format!("tls duplicate/conflicting server name {name:?}"));
            }
            Ok(())
        };
        for name in &self.server_names {
            check_name(name)?;
        }
        for (index, entry) in self.sni.iter().enumerate() {
            validate_paths(&entry.certificate, &entry.private_key)
                .map_err(|e| format!("tls.sni[{index}]: {e}"))?;
            if entry.server_names.is_empty() {
                return Err(format!("tls.sni[{index}].server_names must not be empty"));
            }
            for name in &entry.server_names {
                check_name(name)?;
            }
        }
        self.session
            .validate()
            .map_err(|e| format!("tls.session: {e}"))?;
        Ok(())
    }

    /// Preflight every configured identity without retaining a context.
    pub fn validate(&self) -> Result<(), String> {
        self.prepare(&mut Vec::new(), &mut Providers::default())
            .map(drop)
    }

    /// Build a standalone TCP configuration outside a runtime registry.
    pub fn load_tcp(&self) -> Result<Arc<rustls::ServerConfig>, String> {
        self.prepare(&mut Vec::new(), &mut Providers::default())?
            .tcp
            .map(|tcp| tcp.config)
            .ok_or_else(|| "tls context does not enable TCP".into())
    }

    fn prepare(
        &self,
        sources: &mut Vec<ConfigSource>,
        providers: &mut Providers,
    ) -> Result<Contexts, String> {
        let resolver = self.resolver(sources, providers)?;
        #[allow(deprecated)]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let ca = self
            .client_ca_file
            .as_deref()
            .map(|path| {
                let (file, source) = ConfigSource::open(path.as_ref())
                    .map_err(|e| format!("tls.client_ca_file {path:?}: {e}"))?;
                sources.push(source);
                load_roots(file).map_err(|e| format!("tls.client_ca_file {path:?}: {e}"))
            })
            .transpose()?;
        #[cfg(any(windows, test))]
        let certificates = resolver.certificate_digest(ca.as_ref().map(|roots| &roots.sha256));
        let verifier = if let Some(roots) = ca {
            // Keep CertificateRequest's optional CA hints within the 16-bit
            // extension block even for oversized bundles. The trust set stays intact.
            let hint_bytes: usize = roots
                .value
                .roots
                .iter()
                .map(|root| root.subject.as_ref().len() + 8)
                .sum();
            let mut builder =
                WebPkiClientVerifier::builder_with_provider(roots.value, provider.clone());
            if hint_bytes > 60 * 1024 {
                builder = builder.clear_root_hint_subjects();
            }
            if self.client_auth == ClientAuth::Optional {
                builder = builder.allow_unauthenticated();
            }
            builder
                .build()
                .map_err(|e| format!("tls.client_auth: {e}"))?
        } else {
            WebPkiClientVerifier::no_client_auth()
        };
        let tcp = self
            .tcp_alpn
            .as_ref()
            .map(|alpn| {
                self.server::<false>(resolver.clone(), verifier.clone(), provider.clone(), alpn)
            })
            .transpose()?;
        let quic = self
            .quic_alpn
            .as_ref()
            .map(|alpn| self.server::<true>(resolver.clone(), verifier, provider, alpn))
            .transpose()?;
        Ok(Contexts {
            resolver,
            tcp,
            quic,
            session: self.session.clone(),
            #[cfg(any(windows, test))]
            certificates,
        })
    }

    fn resolver(
        &self,
        sources: &mut Vec<ConfigSource>,
        providers: &mut Providers,
    ) -> Result<Arc<CertResolver>, String> {
        self.validate_structure()?;
        // Use the identity of the opened file for PID/log conflict checks,
        // including aliases. Never reopen a path just to identify it.
        let mut open = |path: &str| {
            let (file, source) = ConfigSource::open(path.as_ref())?;
            sources.push(source);
            Ok(file)
        };
        let mut load = |cert: &str, key: &str, names: &[String]| {
            if provider_pair(cert, key)? {
                providers.bind(cert, names).map(Identity::Dynamic)
            } else {
                load_certified_key_with(cert, key, &mut open).map(Identity::Static)
            }
        };
        let default = load(&self.certificate, &self.private_key, &self.server_names)
            .map_err(|e| format!("tls: {e}"))?;
        let mut identities = vec![default];
        let mut names = HashMap::new();
        let mut wildcards = HashMap::new();
        let mut insert = |name: &str, index| {
            if let Some(suffix) = name.strip_prefix("*.") {
                wildcards.insert(suffix.to_ascii_lowercase(), index);
            } else {
                names.insert(name.to_ascii_lowercase(), index);
            }
        };
        for name in &self.server_names {
            insert(name, 0);
        }
        for (index, entry) in self.sni.iter().enumerate() {
            let key = load(&entry.certificate, &entry.private_key, &entry.server_names)
                .map_err(|e| format!("tls.sni[{index}]: {e}"))?;
            identities.push(key);
            for name in &entry.server_names {
                insert(name, index + 1);
            }
        }
        Ok(Arc::new(CertResolver {
            identities,
            names,
            wildcards,
            unknown: self.unknown_sni,
            missing: self.missing_sni,
        }))
    }

    fn server<const QUIC: bool>(
        &self,
        resolver: Arc<CertResolver>,
        verifier: Arc<dyn ClientCertVerifier>,
        provider: Arc<rustls::crypto::CryptoProvider>,
        protocols: &[Vec<u8>],
    ) -> Result<ServerContext<QUIC>, String> {
        let quic_versions = [&rustls::version::TLS13];
        let mut server = rustls::ServerConfig::builder_with_provider(provider)
            .with_protocol_versions(if QUIC {
                &quic_versions
            } else {
                rustls::DEFAULT_VERSIONS
            })
            .map_err(|e| format!("TLS versions: {e}"))?
            .with_client_cert_verifier(verifier)
            .with_cert_resolver(resolver.clone());
        server.alpn_protocols = protocols.to_vec();
        if QUIC && self.quic_zero_rtt {
            // RFC 9001 §4.6.1. QUIC flow control sets the actual byte limit.
            server.max_early_data_size = u32::MAX;
        }
        resolver.configure_sessions(&mut server, &self.session, self.handshake_timeout_ms)?;
        Ok(ServerContext {
            config: Arc::new(server),
            handshake_timeout_ms: self.handshake_timeout_ms,
        })
    }
}

#[derive(Clone, Debug)]
enum Identity {
    Static(Arc<rustls::sign::CertifiedKey>),
    Dynamic(CertificatePublisher),
}

impl Identity {
    fn current(&self) -> Option<Arc<rustls::sign::CertifiedKey>> {
        match self {
            Self::Static(key) => Some(key.clone()),
            Self::Dynamic(slot) => slot.current_at(rustls::pki_types::UnixTime::now().as_secs()),
        }
    }
}

#[derive(Clone, Debug)]
struct CertResolver {
    // Index zero is the default. Additional identities follow declaration order.
    identities: Vec<Identity>,
    names: HashMap<String, usize>,
    wildcards: HashMap<String, usize>,
    unknown: SniPolicy,
    missing: SniPolicy,
}

impl CertResolver {
    fn configure_sessions(
        &self,
        server: &mut rustls::ServerConfig,
        policy: &SessionPolicy,
        timeout_ms: u64,
    ) -> Result<(), String> {
        if let Some(cache) =
            configure_cache(server, policy).map_err(|e| format!("tls.session: {e}"))?
        {
            for identity in &self.identities {
                if let Identity::Dynamic(slot) = identity {
                    slot.watch(&cache, Duration::from_millis(timeout_ms));
                }
            }
        }
        Ok(())
    }

    fn for_worker(self: &Arc<Self>, providers: &Providers) -> Arc<Self> {
        if self
            .identities
            .iter()
            .all(|id| matches!(id, Identity::Static(_)))
        {
            return self.clone();
        }
        let mut worker = (**self).clone();
        for id in &mut worker.identities {
            if let Identity::Dynamic(slot) = id {
                *slot = providers.rebind(slot);
            }
        }
        Arc::new(worker)
    }

    // Hash the public CA bundle and chains in declaration order, including unused SNI
    // identities. The loader already checked each private key against its leaf.
    #[cfg(any(windows, test))]
    fn certificate_digest(&self, ca: Option<&[u8; 32]>) -> [u8; 32] {
        let mut digest = ring::digest::Context::new(&ring::digest::SHA256);
        if let Some(sha256) = ca {
            digest.update(sha256);
        }
        for identity in &self.identities {
            match identity {
                Identity::Static(key) => {
                    digest.update(&(key.cert.len() as u64).to_be_bytes());
                    for cert in &key.cert {
                        digest.update(&(cert.len() as u64).to_be_bytes());
                        digest.update(cert.as_ref());
                    }
                }
                Identity::Dynamic(slot) => slot.update_digest(&mut digest),
            }
        }
        digest.finish().as_ref().try_into().unwrap()
    }
}

impl rustls::server::ResolvesServerCert for CertResolver {
    fn resolve(
        &self,
        hello: rustls::server::ClientHello<'_>,
    ) -> Option<Arc<rustls::sign::CertifiedKey>> {
        let policy = match hello.server_name() {
            Some(name) => {
                let lowercase;
                let name = if name.bytes().any(|b| b.is_ascii_uppercase()) {
                    lowercase = name.to_ascii_lowercase();
                    lowercase.as_str()
                } else {
                    name
                };
                let index = self.names.get(name).or_else(|| {
                    if self.wildcards.is_empty() {
                        return None;
                    }
                    let (label, suffix) = name.split_once('.')?;
                    if name.len() > 253 || !dns_label(label) {
                        return None;
                    }
                    self.wildcards.get(suffix)
                });
                if let Some(&index) = index {
                    return self.identities[index].current();
                }
                self.unknown
            }
            None => self.missing,
        };
        match policy {
            SniPolicy::Fallback => self.identities[0].current(),
            SniPolicy::Reject => None,
        }
    }
}

/// Cheap worker-local handle. The transport is part of the type to prevent
/// using a TCP policy for a QUIC handshake or vice versa.
#[derive(Clone)]
pub struct ServerContext<const QUIC: bool> {
    config: Arc<rustls::ServerConfig>,
    handshake_timeout_ms: u64,
}

/// A typed handle to a TCP server configuration.
pub type TcpTlsContext = ServerContext<false>;
/// A typed handle to a TLS 1.3 QUIC server configuration.
pub type QuicTlsContext = ServerContext<true>;

impl<const QUIC: bool> ServerContext<QUIC> {
    pub fn handshake_timeout_ms(&self) -> u64 {
        self.handshake_timeout_ms
    }

    /// Access the underlying immutable configuration for standalone transports.
    pub fn server_config(&self) -> &Arc<rustls::ServerConfig> {
        &self.config
    }
}

#[derive(Clone)]
struct Contexts {
    resolver: Arc<CertResolver>,
    tcp: Option<TcpTlsContext>,
    quic: Option<QuicTlsContext>,
    session: SessionPolicy,
    #[cfg(any(windows, test))]
    certificates: [u8; 32],
}

/// Contexts are scoped to one configuration generation. There is no global
/// lookup or shared memory. Modules resolve typed handles once at startup.
/// `Default` is reserved for standalone callers without a registry or master.
#[derive(Default)]
pub struct TlsContextManager {
    modules: BTreeMap<String, BTreeMap<String, Contexts>>,
    pub(super) clients: ClientContexts,
    pub(super) providers: Providers,
}

impl TlsContextManager {
    pub(crate) fn for_registry() -> Self {
        Self {
            clients: ClientContexts::for_registry(),
            ..Self::default()
        }
    }

    pub(crate) fn register(
        &mut self,
        module: &str,
        specs: Vec<TlsContextSpec>,
        sources: &mut Vec<ConfigSource>,
    ) -> Result<(), String> {
        if specs.is_empty() {
            return Ok(());
        }
        let contexts = self.modules.entry(module.to_owned()).or_default();
        for spec in specs {
            if contexts.contains_key(&spec.name) {
                return Err(format!("duplicate tls context {:?}", spec.name));
            }
            let prepared = spec
                .prepare(sources, &mut self.providers)
                .map_err(|e| format!("tls context {:?}: {e}", spec.name))?;
            contexts.insert(spec.name, prepared);
        }
        Ok(())
    }

    /// Windows workers reopen files. Bind the public certificate contents
    /// and trust anchors to the generation in deterministic order.
    #[cfg(any(windows, test))]
    pub(crate) fn certificate_digest(&self) -> [u8; 32] {
        let mut digest = ring::digest::Context::new(&ring::digest::SHA256);
        self.clients.update_digest(&mut digest);
        for (module, entries) in &self.modules {
            for (name, contexts) in entries {
                for label in [module, name] {
                    digest.update(&(label.len() as u64).to_be_bytes());
                    digest.update(label.as_bytes());
                }
                digest.update(&contexts.certificates);
            }
        }
        digest.finish().as_ref().try_into().unwrap()
    }

    /// Instantiate a worker from a prepared template. Linux calls this after
    /// fork. Reuse static identities and give each worker independent dynamic
    /// certificate slots and each transport a fresh cache.
    /// Windows creates the manager directly from the validated worker snapshot.
    /// Only registered templates are inherited. A standalone manager contributes
    /// no outbound declarations to the worker.
    pub fn for_worker(&self) -> Result<Self, String> {
        let mut modules = self.modules.clone();
        let providers = self.providers.for_worker();
        for contexts in modules
            .values_mut()
            .flat_map(|entries| entries.values_mut())
        {
            let resolver = contexts.resolver.for_worker(&providers);
            let configure = |config: &mut Arc<rustls::ServerConfig>, timeout| {
                let server = Arc::make_mut(config);
                server.cert_resolver = resolver.clone();
                resolver.configure_sessions(server, &contexts.session, timeout)
            };
            if let Some(tcp) = &mut contexts.tcp {
                configure(&mut tcp.config, tcp.handshake_timeout_ms)?;
            }
            if let Some(quic) = &mut contexts.quic {
                configure(&mut quic.config, quic.handshake_timeout_ms)?;
            }
            contexts.resolver = resolver;
        }
        Ok(Self {
            modules,
            clients: self.clients.for_worker(),
            providers,
        })
    }

    pub fn tcp(&self, module: &str, name: &str) -> Result<&TcpTlsContext, String> {
        self.modules
            .get(module)
            .and_then(|m| m.get(name))
            .and_then(|c| c.tcp.as_ref())
            .ok_or_else(|| format!("missing TCP tls context {module}::{name}"))
    }

    pub fn quic(&self, module: &str, name: &str) -> Result<&QuicTlsContext, String> {
        self.modules
            .get(module)
            .and_then(|m| m.get(name))
            .and_then(|c| c.quic.as_ref())
            .ok_or_else(|| format!("missing QUIC tls context {module}::{name}"))
    }
}
