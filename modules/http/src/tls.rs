//! HTTP-specific TLS policy built on the protocol-neutral core transport.

use crate::{HttpConfig, config::TcpMode};
use aeg_maia::net::tls::{SessionPolicy, configure_sessions, load_certified_key, rustls};
use serde::Deserialize;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

/// Policy for an SNI value not associated with a certificate, or absent SNI.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SniPolicy {
    #[default]
    Fallback,
    Reject,
}

/// A certificate selected only by explicit, exact DNS names (never HTTP Host).
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SniCertificateConfig {
    pub server_names: Vec<String>,
    pub certificate: String,
    pub private_key: String,
}

/// HTTP configuration for the core's worker-local session cache.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct HttpTlsSessionConfig {
    pub enabled: bool,
    pub capacity: usize,
    pub lifetime_secs: u64,
    pub tls13_tickets: usize,
}

impl Default for HttpTlsSessionConfig {
    fn default() -> Self {
        let policy = SessionPolicy::default();
        Self {
            enabled: policy.enabled,
            capacity: policy.capacity,
            lifetime_secs: policy.lifetime_secs,
            tls13_tickets: policy.tls13_tickets,
        }
    }
}

impl HttpTlsSessionConfig {
    fn policy(&self) -> SessionPolicy {
        SessionPolicy {
            enabled: self.enabled,
            capacity: self.capacity,
            lifetime_secs: self.lifetime_secs,
            tls13_tickets: self.tls13_tickets,
        }
    }
}

/// Inline `[modules.http.tls]` settings shared by this module's listeners.
/// Rust Default supports test construction; serde still requires both paths.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HttpTlsConfig {
    pub certificate: String,
    pub private_key: String,
    #[serde(default = "default_handshake_timeout_ms")]
    pub handshake_timeout_ms: u64,
    #[serde(default)]
    pub server_names: Vec<String>,
    #[serde(default)]
    pub unknown_sni: SniPolicy,
    #[serde(default)]
    pub missing_sni: SniPolicy,
    #[serde(default)]
    pub sni: Vec<SniCertificateConfig>,
    #[serde(default)]
    pub session: HttpTlsSessionConfig,
}

fn default_handshake_timeout_ms() -> u64 {
    10_000
}

impl Default for HttpTlsConfig {
    fn default() -> Self {
        Self {
            certificate: String::new(),
            private_key: String::new(),
            handshake_timeout_ms: default_handshake_timeout_ms(),
            server_names: Vec::new(),
            unknown_sni: SniPolicy::default(),
            missing_sni: SniPolicy::default(),
            sni: Vec::new(),
            session: HttpTlsSessionConfig::default(),
        }
    }
}

fn validate_paths(certificate: &str, private_key: &str) -> Result<(), String> {
    for (name, path) in [("certificate", certificate), ("private_key", private_key)] {
        if path.trim().is_empty() || path.len() > 4096 || path.contains('\0') {
            return Err(format!(
                "HTTP tls.{name} must be a nonempty path of at most 4096 bytes without NUL"
            ));
        }
    }
    Ok(())
}

// No wildcard, IP literal, port, trailing dot, Unicode/IDNA or implicit suffix
// matching: every configured name unambiguously identifies one DNS hostname.
fn normalize_server_name(name: &str) -> Result<String, String> {
    if name.is_empty()
        || name.len() > 253
        || !name.is_ascii()
        || name.parse::<std::net::IpAddr>().is_ok()
        || rustls::pki_types::DnsName::try_from(name).is_err()
        || name.split('.').any(|label| {
            label.is_empty()
                || label.len() > 63
                || !label.as_bytes()[0].is_ascii_alphanumeric()
                || !label.as_bytes()[label.len() - 1].is_ascii_alphanumeric()
                || !label
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-')
        })
    {
        return Err(format!("HTTP tls invalid exact DNS server name {name:?}"));
    }
    Ok(name.to_ascii_lowercase())
}

impl HttpTlsConfig {
    /// Check configuration structure without opening certificate or key files.
    pub fn validate_structure(&self) -> Result<(), String> {
        validate_paths(&self.certificate, &self.private_key)?;
        if !(1..=300_000).contains(&self.handshake_timeout_ms) {
            return Err("HTTP tls.handshake_timeout_ms must be between 1 and 300000".into());
        }
        if self.sni.len() > 128 {
            return Err("HTTP tls.sni must contain at most 128 certificates".into());
        }
        let mut names = HashSet::new();
        for name in &self.server_names {
            if !names.insert(normalize_server_name(name)?) {
                return Err(format!(
                    "HTTP tls duplicate/conflicting server name {name:?}"
                ));
            }
        }
        for (index, entry) in self.sni.iter().enumerate() {
            validate_paths(&entry.certificate, &entry.private_key)
                .map_err(|e| format!("HTTP tls.sni[{index}]: {e}"))?;
            if entry.server_names.is_empty() {
                return Err(format!(
                    "HTTP tls.sni[{index}].server_names must not be empty"
                ));
            }
            for name in &entry.server_names {
                if !names.insert(normalize_server_name(name)?) {
                    return Err(format!(
                        "HTTP tls duplicate/conflicting server name {name:?}"
                    ));
                }
            }
        }
        self.session
            .policy()
            .validate()
            .map_err(|e| format!("HTTP tls.session: {e}"))?;
        Ok(())
    }

    /// Validate every PEM pair, even if no incoming SNI would select it.
    pub fn validate(&self) -> Result<(), String> {
        self.load().map(|_| ())
    }

    /// Load a standalone HTTP/1 server.
    pub fn load(&self) -> Result<Arc<rustls::ServerConfig>, String> {
        self.server(self.resolver()?, vec![b"http/1.1".to_vec()], false)
    }

    fn resolver(&self) -> Result<Arc<HttpCertResolver>, String> {
        self.validate_structure()?;
        let default = load_certified_key(&self.certificate, &self.private_key)
            .map_err(|e| format!("HTTP tls: {e}"))?;
        let mut names = HashMap::new();
        for name in &self.server_names {
            names.insert(normalize_server_name(name)?, default.clone());
        }
        for (index, entry) in self.sni.iter().enumerate() {
            let key = load_certified_key(&entry.certificate, &entry.private_key)
                .map_err(|e| format!("HTTP tls.sni[{index}]: {e}"))?;
            for name in &entry.server_names {
                names.insert(normalize_server_name(name)?, key.clone());
            }
        }
        Ok(Arc::new(HttpCertResolver {
            default,
            names,
            unknown: self.unknown_sni,
            missing: self.missing_sni,
        }))
    }

    fn server(
        &self,
        resolver: Arc<HttpCertResolver>,
        protocols: Vec<Vec<u8>>,
        quic: bool,
    ) -> Result<Arc<rustls::ServerConfig>, String> {
        #[allow(deprecated)]
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let quic_versions = [&rustls::version::TLS13];
        let mut server = rustls::ServerConfig::builder_with_provider(provider)
            .with_protocol_versions(if quic {
                &quic_versions
            } else {
                rustls::DEFAULT_VERSIONS
            })
            .map_err(|e| format!("HTTP TLS versions: {e}"))?
            .with_no_client_auth()
            .with_cert_resolver(resolver);
        server.alpn_protocols = protocols;
        configure_sessions(&mut server, &self.session.policy())
            .map_err(|e| format!("HTTP tls.session: {e}"))?;
        Ok(Arc::new(server))
    }
}

#[derive(Default)]
pub(super) struct Servers {
    pub tcp: Option<(Arc<rustls::ServerConfig>, std::time::Duration)>,
    pub quic: Option<Arc<rustls::ServerConfig>>,
}

impl HttpConfig {
    /// Site certificates participate in the same exact SNI index and
    /// duplicate checks as the legacy tls.sni entries.
    pub(super) fn effective_tls(&self) -> Result<Option<HttpTlsConfig>, String> {
        let mut tls = self.tls.clone();
        for (index, site) in self.sites.iter().enumerate() {
            let Some(pair) = &site.tls else { continue };
            let server = tls
                .as_mut()
                .ok_or_else(|| format!("HTTP sites[{index}].tls requires [modules.http.tls]"))?;
            for name in &site.server_names {
                normalize_server_name(name).map_err(|e| format!("HTTP sites[{index}]: {e}"))?;
            }
            server.sni.push(SniCertificateConfig {
                server_names: site.server_names.clone(),
                certificate: pair.certificate.clone(),
                private_key: pair.private_key.clone(),
            });
        }
        Ok(tls)
    }

    pub(super) fn load_tls(&self) -> Result<Servers, String> {
        let Some(tls) = self.effective_tls()? else {
            return Ok(Servers::default());
        };
        // Load each PEM pair once. TCP and QUIC share the immutable resolver,
        // but have separate ALPN offers, version policies and session stores.
        let resolver = tls.resolver()?;
        let mut servers = Servers::default();
        if let Some(mode) = self.tcp_mode() {
            let alpn = match mode {
                TcpMode::Http1 => vec![b"http/1.1".to_vec()],
                TcpMode::Http2 => vec![b"h2".to_vec()],
                TcpMode::Negotiate => vec![b"h2".to_vec(), b"http/1.1".to_vec()],
            };
            servers.tcp = Some((
                tls.server(resolver.clone(), alpn, false)?,
                std::time::Duration::from_millis(tls.handshake_timeout_ms),
            ));
        }
        if self.supports("v3") {
            servers.quic = Some(tls.server(resolver, vec![b"h3".to_vec()], true)?);
        }
        Ok(servers)
    }
}

#[derive(Debug)]
struct HttpCertResolver {
    default: Arc<rustls::sign::CertifiedKey>,
    names: HashMap<String, Arc<rustls::sign::CertifiedKey>>,
    unknown: SniPolicy,
    missing: SniPolicy,
}

impl rustls::server::ResolvesServerCert for HttpCertResolver {
    fn resolve(
        &self,
        hello: rustls::server::ClientHello<'_>,
    ) -> Option<Arc<rustls::sign::CertifiedKey>> {
        // Only ClientHello SNI is consulted. HTTP Host is a separate later layer.
        let policy = match hello.server_name() {
            Some(name) => {
                if let Some(key) = self.names.get(&name.to_ascii_lowercase()) {
                    return Some(key.clone());
                }
                self.unknown
            }
            None => self.missing,
        };
        match policy {
            SniPolicy::Fallback => Some(self.default.clone()),
            SniPolicy::Reject => None,
        }
    }
}

#[cfg(test)]
mod tests;
