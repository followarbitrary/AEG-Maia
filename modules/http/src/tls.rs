//! HTTP-specific TLS policy built on the protocol-neutral core transport.

use crate::{HttpConfig, config::TcpMode};
pub use aeg_maia::net::tls::{
    ClientAuth, SessionPolicy as HttpTlsSessionConfig, SniCertificateConfig, SniPolicy,
};
use aeg_maia::net::tls::{TlsContextSpec, normalize_server_name, rustls};
use serde::Deserialize;
use std::sync::Arc;

pub(super) const DEFAULT_CONTEXT: &str = "default";

/// Complete inbound TLS policy for the module or one listener.
/// Rust Default supports test construction; serde still requires both paths.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HttpTlsConfig {
    pub certificate: String,
    pub private_key: String,
    #[serde(default = "default_handshake_timeout_ms")]
    pub handshake_timeout_ms: u64,
    #[serde(default)]
    pub client_auth: ClientAuth,
    pub client_ca_file: Option<String>,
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
            client_auth: ClientAuth::Off,
            client_ca_file: None,
            server_names: Vec::new(),
            unknown_sni: SniPolicy::default(),
            missing_sni: SniPolicy::default(),
            sni: Vec::new(),
            session: HttpTlsSessionConfig::default(),
        }
    }
}

impl HttpTlsConfig {
    fn into_spec(self, tcp: Option<TcpMode>, quic: bool) -> TlsContextSpec {
        TlsContextSpec {
            name: DEFAULT_CONTEXT.into(),
            certificate: self.certificate,
            private_key: self.private_key,
            handshake_timeout_ms: self.handshake_timeout_ms,
            client_auth: self.client_auth,
            client_ca_file: self.client_ca_file,
            server_names: self.server_names,
            unknown_sni: self.unknown_sni,
            missing_sni: self.missing_sni,
            sni: self.sni,
            session: self.session,
            tcp_alpn: tcp.map(|mode| match mode {
                TcpMode::Http1 => vec![b"http/1.1".to_vec()],
                TcpMode::Http2 => vec![b"h2".to_vec()],
                TcpMode::Negotiate => vec![b"h2".to_vec(), b"http/1.1".to_vec()],
            }),
            quic_alpn: quic.then(|| vec![b"h3".to_vec()]),
            quic_zero_rtt: false,
        }
    }

    /// Check configuration structure without opening certificate or key files.
    pub fn validate_structure(&self) -> Result<(), String> {
        self.clone()
            .into_spec(Some(TcpMode::Http1), false)
            .validate_structure()
    }

    /// Validate every PEM pair, even if no incoming SNI would select it.
    pub fn validate(&self) -> Result<(), String> {
        self.clone()
            .into_spec(Some(TcpMode::Http1), false)
            .validate()
    }

    /// Standalone HTTP/1 compatibility helper. Runtime contexts come from the core.
    pub fn load(&self) -> Result<Arc<rustls::ServerConfig>, String> {
        self.clone()
            .into_spec(Some(TcpMode::Http1), false)
            .load_tcp()
    }
}

impl HttpConfig {
    /// Site certificates participate in the same SNI index and
    /// duplicate checks as the legacy tls.sni entries.
    pub(super) fn effective_tls(&self) -> Result<Vec<TlsContextSpec>, String> {
        let mut contexts = Vec::new();
        let mut inherited_tls = false;
        for group in self.listener_groups() {
            let scope = group.routing;
            let Some(tls) = group.tls else {
                if scope.listener.is_some() {
                    require_plain_sites(scope)?;
                }
                continue;
            };
            inherited_tls |= scope.listener.is_none();
            let quic = group.supports("v3");
            let mut spec = tls.clone().into_spec(group.tcp_mode(), quic);
            spec.name = group.context_name();
            spec.quic_zero_rtt = quic && self.http3_zero_rtt;
            for (index, site) in scope.sites.iter().enumerate() {
                let Some(pair) = &site.tls else { continue };
                for name in &site.server_names {
                    normalize_server_name(name)
                        .map_err(|e| format!("HTTP {}sites[{index}]: {e}", scope.prefix()))?;
                }
                spec.sni.push(SniCertificateConfig {
                    server_names: site.server_names.clone(),
                    certificate: pair.certificate.clone(),
                    private_key: pair.private_key.clone(),
                });
            }
            contexts.push(spec);
        }
        if !inherited_tls {
            require_plain_sites(self.default_routing())?;
        }
        Ok(contexts)
    }
}

// A certificate needs a TLS listener that actually uses these routes.
fn require_plain_sites(scope: crate::config::RoutingScope<'_>) -> Result<(), String> {
    if let Some(index) = scope.sites.iter().position(|site| site.tls.is_some()) {
        return Err(format!(
            "HTTP {}sites[{index}].tls requires a TLS listener",
            scope.prefix()
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
