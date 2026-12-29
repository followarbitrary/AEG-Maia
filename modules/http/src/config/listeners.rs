//! Resolve listener defaults once per configuration operation. TCP, UDP and
//! TLS planning must use the same names even when they select different ports.
use super::{HttpConfig, HttpTlsConfig, TcpMode};
use serde::Deserialize;
use std::collections::BTreeSet;
use std::net::SocketAddr;

/// One additional listener. Omitted protocols and TLS inherit module defaults.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HttpListenerConfig {
    pub address: String,
    pub version: Option<String>,
    pub versions: Option<Vec<String>>,
    pub tls: Option<ListenerTls>,
}

impl HttpListenerConfig {
    fn protocols(&self) -> Option<&[String]> {
        self.versions
            .as_deref()
            .or_else(|| self.version.as_ref().map(std::slice::from_ref))
    }
}

/// False selects cleartext, true requires a module TLS default. A table
/// supplies an independent, complete policy (including client authentication).
#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
pub enum ListenerTls {
    Enabled(bool),
    Inline(Box<HttpTlsConfig>),
}

/// Legacy string addresses share one context. Each explicit listener has
/// its own context, even when it inherits the same certificate paths.
pub(crate) struct ListenerGroup<'a> {
    index: Option<usize>,
    pub addresses: &'a [String],
    versions: &'a [String],
    pub tls: Option<&'a HttpTlsConfig>,
}

impl ListenerGroup<'_> {
    pub fn context_name(&self) -> String {
        self.index.map_or_else(
            || crate::tls::DEFAULT_CONTEXT.into(),
            |i| format!("listener-{i}"),
        )
    }

    pub fn name(&self, offset: usize) -> String {
        format!("http-{}", self.index.unwrap_or(0) + offset)
    }

    pub fn tcp_mode(&self) -> Option<TcpMode> {
        match (self.supports("v1"), self.supports("v2")) {
            (true, true) => Some(TcpMode::Negotiate),
            (true, false) => Some(TcpMode::Http1),
            (false, true) => Some(TcpMode::Http2),
            (false, false) => None,
        }
    }

    pub fn supports(&self, version: &str) -> bool {
        self.versions.iter().any(|v| v == version)
    }
}

fn validate_versions(versions: &[String]) -> Result<(), String> {
    if versions.is_empty() {
        return Err("HTTP versions must not be empty".into());
    }
    for (index, version) in versions.iter().enumerate() {
        if !matches!(version.as_str(), "v1" | "v2" | "v3") {
            return Err(format!(
                "unsupported HTTP version {version:?}; expected v1, v2 or v3"
            ));
        }
        if versions[..index].contains(version) {
            return Err(format!("HTTP versions contains duplicate {version:?}"));
        }
    }
    Ok(())
}

impl HttpConfig {
    /// Whether this instance should start handlers and reserve live capacity.
    pub fn has_listeners(&self) -> bool {
        !self.listen.is_empty() || !self.listeners.is_empty()
    }

    /// The module defaults used by string listeners and inherited by tables.
    pub fn enabled_versions(&self) -> &[String] {
        self.versions
            .as_deref()
            .unwrap_or_else(|| std::slice::from_ref(&self.version))
    }

    /// Is the protocol enabled on any listener? With no listeners, check
    /// the module defaults as before.
    pub fn supports(&self, version: &str) -> bool {
        if self.listeners.is_empty() {
            return self.enabled_versions().iter().any(|v| v == version);
        }
        self.listener_groups().any(|group| group.supports(version))
    }

    pub(crate) fn listener_groups(&self) -> impl Iterator<Item = ListenerGroup<'_>> {
        let defaults = self.enabled_versions();
        let legacy =
            (!self.listen.is_empty() || self.listeners.is_empty()).then_some(ListenerGroup {
                index: None,
                addresses: &self.listen,
                versions: defaults,
                tls: self.tls.as_ref(),
            });
        legacy
            .into_iter()
            .chain(
                self.listeners
                    .iter()
                    .enumerate()
                    .map(move |(i, listener)| ListenerGroup {
                        index: Some(self.listen.len() + i),
                        addresses: std::slice::from_ref(&listener.address),
                        versions: listener.protocols().unwrap_or(defaults),
                        tls: match &listener.tls {
                            Some(ListenerTls::Enabled(false)) => None,
                            Some(ListenerTls::Inline(tls)) => Some(tls.as_ref()),
                            _ => self.tls.as_ref(),
                        },
                    }),
            )
    }

    pub(super) fn validate_listeners(&self) -> Result<(), String> {
        if self.versions.is_some() && self.version != "v1" {
            return Err("HTTP version and versions are mutually exclusive".into());
        }
        validate_versions(self.enabled_versions())?;
        for (i, listener) in self.listeners.iter().enumerate() {
            if listener.version.is_some() && listener.versions.is_some() {
                return Err(format!(
                    "HTTP listeners[{i}]: version and versions are mutually exclusive"
                ));
            }
            if let Some(versions) = listener.protocols() {
                validate_versions(versions).map_err(|e| format!("HTTP listeners[{i}]: {e}"))?;
            }
            if matches!(listener.tls, Some(ListenerTls::Enabled(true))) && self.tls.is_none() {
                return Err(format!(
                    "HTTP listeners[{i}].tls = true requires [modules.http.tls]"
                ));
            }
        }
        // Validate the default even if every explicit listener overrides it.
        // Only effective contexts below need to load files during preflight.
        if !self.listeners.is_empty() {
            if let Some(tls) = &self.tls {
                tls.validate_structure()?;
            }
        }
        let mut tcp = BTreeSet::new();
        let mut udp = BTreeSet::new();
        let mut v3 = false;
        for group in self.listener_groups() {
            for address in group.addresses {
                let parsed = address.parse::<SocketAddr>().map_err(|error| {
                    format!("HTTP listen requires a numeric socket address {address:?}: {error}")
                })?;
                if parsed.port() == 0 {
                    return Err(format!(
                        "HTTP listen address {address:?} must have a nonzero port"
                    ));
                }
                if (group.tcp_mode().is_some() && !tcp.insert(parsed))
                    || (group.supports("v3") && !udp.insert(parsed))
                {
                    return Err(format!(
                        "HTTP listen contains duplicate address {address:?}"
                    ));
                }
            }
            if group.supports("v3") {
                v3 = true;
                let tls = group.tls.ok_or_else(|| {
                    format!(
                        "HTTP v3 requires [modules.http.tls] or listener TLS on {:?}",
                        group.addresses
                    )
                })?;
                if self.http3_zero_rtt && (!tls.session.enabled || tls.session.tls13_tickets == 0) {
                    return Err(format!(
                        "HTTP http3_zero_rtt requires tls.session.enabled and tls.session.tls13_tickets > 0 on {:?}",
                        group.addresses
                    ));
                }
            }
            if group.supports("v2") || group.supports("v3") {
                // GET / with one-byte authority, 32 bytes per pseudo-field
                // and the extra 's' only on listeners using HTTPS.
                let minimum = 166 + usize::from(group.tls.is_some());
                if self.max_header_bytes < minimum {
                    return Err(format!(
                        "HTTP {} max_header_bytes must be at least {minimum} for a request",
                        if group.supports("v2") { "v2" } else { "v3" }
                    ));
                }
            }
        }
        if !v3 && self.http3_zero_rtt {
            return Err("HTTP http3_zero_rtt requires v3".into());
        }
        if v3 && self.chunked_response && !self.supports("v1") {
            return Err("HTTP v3 does not support chunked_response".into());
        }
        Ok(())
    }
}
