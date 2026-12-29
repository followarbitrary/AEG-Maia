//! Resolve listener defaults once per configuration operation. TCP, UDP and
//! TLS planning must use the same names even when they select different ports.
use super::{HttpConfig, HttpTlsConfig, RouteConfig, SiteConfig, TcpMode};
use serde::Deserialize;
use std::collections::BTreeSet;
use std::net::SocketAddr;

/// A table in `listen` opts into protocols and TLS independently. In
/// particular, adding a certificate for another port must not change it.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InlineListener {
    address: String,
    versions: Option<Vec<String>>,
    routes: Option<Vec<RouteConfig>>,
    sites: Option<Vec<SiteConfig>>,
    #[serde(default)]
    tls: bool,
}

/// Keep all-string lists on the shared legacy context. When tables are
/// present, preserve the list order for TCP, UDP and TLS context indices.
pub(super) fn take_inline_listen(
    value: &mut toml::Value,
) -> Result<Vec<HttpListenerConfig>, String> {
    let Some(entries) = value.get_mut("listen").and_then(toml::Value::as_array_mut) else {
        return Ok(Vec::new());
    };
    if entries.iter().all(toml::Value::is_str) {
        return Ok(Vec::new());
    }
    entries
        .drain(..)
        .enumerate()
        .map(|(i, entry)| {
            if let toml::Value::String(address) = entry {
                return Ok(HttpListenerConfig {
                    address,
                    ..Default::default()
                });
            }
            if !entry.is_table() {
                return Err(format!(
                    "HTTP listen[{i}] must be an address string or table"
                ));
            }
            let listener = entry
                .try_into::<InlineListener>()
                .map_err(|error| format!("HTTP listen[{i}]: {error}"))?;
            Ok(HttpListenerConfig {
                address: listener.address,
                routes: listener.routes,
                sites: listener.sites,
                version: None,
                versions: Some(listener.versions.unwrap_or_else(|| vec!["v1".into()])),
                tls: Some(ListenerTls::Enabled(listener.tls)),
            })
        })
        .collect()
}

/// One additional listener. Omitted protocols and TLS inherit module defaults.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HttpListenerConfig {
    pub address: String,
    /// Declaring either table replaces both module defaults. An explicit
    /// empty list must not accidentally publish the module's routes.
    pub routes: Option<Vec<RouteConfig>>,
    pub sites: Option<Vec<SiteConfig>>,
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

    pub(crate) fn effective_tls<'a>(&'a self, config: &'a HttpConfig) -> Option<&'a HttpTlsConfig> {
        match &self.tls {
            Some(ListenerTls::Enabled(false)) => None,
            Some(ListenerTls::Inline(tls)) => Some(tls.as_ref()),
            _ => config.tls.as_ref(),
        }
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

/// A single routing configuration. All listeners inheriting the module's
/// routes share one scope, independent listeners each have their own.
#[derive(Clone, Copy)]
pub(crate) struct RoutingScope<'a> {
    pub routes: &'a [RouteConfig],
    pub sites: &'a [SiteConfig],
    pub listener: Option<&'a HttpListenerConfig>,
    index: usize,
    versions: &'a [String],
}

impl RoutingScope<'_> {
    // The scope's own protocol list. Inheriting listeners can override
    // module protocols, so consult their ListenerGroup for actual support.
    pub(crate) fn supports(&self, version: &str) -> bool {
        self.versions.iter().any(|v| v == version)
    }

    /// Stable across declaration order and equivalent address spellings.
    /// TCP and UDP may be split into separate listeners on the same port.
    pub fn key(&self) -> Option<String> {
        let listener = self.listener?;
        let address = listener
            .address
            .parse::<SocketAddr>()
            .map(|a| a.to_string())
            .unwrap_or_else(|_| listener.address.clone());
        let transport = if self.supports("v1") || self.supports("v2") {
            "tcp"
        } else {
            "udp"
        };
        Some(format!("{transport}/{address}"))
    }

    pub fn prefix(&self) -> String {
        self.listener
            .map_or_else(String::new, |_| format!("listeners[{}].", self.index))
    }

    pub(super) fn multiplexed_version(&self, config: &HttpConfig) -> Option<u8> {
        [("v2", 2), ("v3", 3)]
            .into_iter()
            .find(|(version, _)| {
                if self.listener.is_some() {
                    self.supports(version)
                } else {
                    config
                        .listener_groups()
                        .any(|group| group.routing.listener.is_none() && group.supports(version))
                }
            })
            .map(|(_, n)| n)
    }
}

/// Legacy string addresses share one context. Each explicit listener has
/// its own context, even when it inherits the same certificate paths.
pub(crate) struct ListenerGroup<'a> {
    index: Option<usize>,
    pub routing: RoutingScope<'a>,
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

    pub(crate) fn default_routing(&self) -> RoutingScope<'_> {
        RoutingScope {
            routes: &self.routes,
            sites: &self.sites,
            listener: None,
            index: 0,
            versions: self.enabled_versions(),
        }
    }

    fn listener_routing(&self, index: usize) -> Option<RoutingScope<'_>> {
        let listener = &self.listeners[index];
        if listener.routes.is_none() && listener.sites.is_none() {
            return None;
        }
        Some(RoutingScope {
            routes: listener.routes.as_deref().unwrap_or_default(),
            sites: listener.sites.as_deref().unwrap_or_default(),
            listener: Some(listener),
            index,
            versions: listener
                .protocols()
                .unwrap_or_else(|| self.enabled_versions()),
        })
    }

    /// Visit each definition once, even when several listeners inherit it.
    pub(crate) fn routing_scopes(&self) -> impl Iterator<Item = RoutingScope<'_>> {
        std::iter::once(self.default_routing())
            .chain((0..self.listeners.len()).filter_map(|i| self.listener_routing(i)))
    }

    // With no listeners the implicit group keeps standalone module defaults.
    pub(crate) fn uses_default_routing(&self) -> bool {
        self.listener_groups()
            .any(|group| group.routing.listener.is_none())
    }

    pub(crate) fn listener_groups(&self) -> impl Iterator<Item = ListenerGroup<'_>> {
        let defaults = self.enabled_versions();
        let legacy =
            (!self.listen.is_empty() || self.listeners.is_empty()).then_some(ListenerGroup {
                index: None,
                routing: self.default_routing(),
                addresses: &self.listen,
                versions: defaults,
                tls: self.tls.as_ref(),
            });
        legacy
            .into_iter()
            .chain(self.listeners.iter().enumerate().map(move |(i, listener)| {
                ListenerGroup {
                    index: Some(self.listen.len() + i),
                    routing: self
                        .listener_routing(i)
                        .unwrap_or_else(|| self.default_routing()),
                    addresses: std::slice::from_ref(&listener.address),
                    versions: listener.protocols().unwrap_or(defaults),
                    tls: listener.effective_tls(self),
                }
            }))
    }

    pub(super) fn validate_listeners(&self) -> Result<(), String> {
        if self.versions.is_some() && self.version != "v1" {
            return Err("HTTP version and versions are mutually exclusive".into());
        }
        validate_versions(self.enabled_versions())?;
        for listener in &self.listeners {
            let address = &listener.address;
            if listener.version.is_some() && listener.versions.is_some() {
                return Err(format!(
                    "HTTP listener {address:?}: version and versions are mutually exclusive"
                ));
            }
            if let Some(versions) = listener.protocols() {
                validate_versions(versions)
                    .map_err(|e| format!("HTTP listener {address:?}: {e}"))?;
            }
            if matches!(listener.tls, Some(ListenerTls::Enabled(true))) && self.tls.is_none() {
                return Err(format!(
                    "HTTP listener {address:?}: tls = true requires [modules.http.tls]"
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
                        "HTTP v3 requires [modules.http.tls] with tls = true or independent listener TLS on {:?}",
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
