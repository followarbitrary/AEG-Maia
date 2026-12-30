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
    #[serde(default)]
    proxy_protocol: bool,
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
                proxy_protocol: listener.proxy_protocol,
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
    /// Require one PROXY v1 or v2 header before TLS or plaintext HTTP.
    #[serde(default)]
    pub proxy_protocol: bool,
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
    proxy_protocol: bool,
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

    /// SNI and Host are unavailable until the entire TCP preamble has been read.
    pub fn proxy_protocol(&self) -> bool {
        self.tcp_mode().is_some()
            && (self.proxy_protocol || self.routing.sites.iter().any(|site| site.proxy_protocol))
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
                proxy_protocol: false,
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
                    proxy_protocol: listener.proxy_protocol,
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
        // Inherited sites may be shared by TCP and QUIC listeners. A site's
        // PROXY setting needs at least one TCP binding in its routing scope.
        let shared_tcp = self
            .listener_groups()
            .any(|g| g.routing.listener.is_none() && g.tcp_mode().is_some());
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
            if group.tcp_mode().is_none()
                && (group.proxy_protocol
                    || ((group.routing.listener.is_some() || !shared_tcp)
                        && group.routing.sites.iter().any(|site| site.proxy_protocol)))
            {
                return Err(format!(
                    "HTTP proxy_protocol requires TCP on {:?}",
                    group.addresses
                ));
            }
            let minimum = aeg_maia::net::proxy_protocol::MAX_V2_BYTES;
            if self.max_buffer_bytes < minimum
                && !group.addresses.is_empty()
                && group.proxy_protocol()
            {
                return Err(format!(
                    "HTTP proxy_protocol requires max_buffer_bytes of at least {minimum} for one pending header"
                ));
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

#[cfg(test)]
mod proxy_protocol_tests {
    use super::*;

    fn parse(text: &str) -> Result<HttpConfig, String> {
        HttpConfig::parse(Some(&text.parse().unwrap()))
    }

    #[test]
    fn proxy_protocol_is_opt_in_for_each_tcp_listener_and_its_sites() {
        let text = r#"
listen = [{address="127.0.0.1:8001", proxy_protocol=true}, "127.0.0.1:8002"]
[[listeners]]
address = "127.0.0.1:8003"
proxy_protocol = false
[[listeners.sites]]
server_names = ["a.example"]
[[listeners.sites]]
server_names = ["b.example"]
proxy_protocol = true
"#;
        for config in [
            parse(text).unwrap(),
            toml::from_str::<HttpConfig>(text).unwrap(),
        ] {
            let policies: Vec<_> = config
                .listener_groups()
                .map(|g| g.proxy_protocol())
                .collect();
            assert_eq!(policies, [true, false, true]);
            assert!(config.trusted_proxies.is_empty());
        }
        let cfg = parse(
            r#"listen=["127.0.0.1:9001"]
[[sites]]
server_names=["*"]
proxy_protocol=true
[[listeners]]
address="127.0.0.1:9002"
sites=[]
"#,
        )
        .unwrap();
        assert_eq!(
            cfg.listener_groups()
                .map(|g| g.proxy_protocol())
                .collect::<Vec<_>>(),
            [true, false]
        );
        assert!(
            parse("listen = [{address='127.0.0.1:8000', versions=['v3'], proxy_protocol=true}]")
                .unwrap_err()
                .contains("proxy_protocol")
        );
        assert!(parse("listen = [{address='127.0.0.1:8000', proxy_protocol='true'}]").is_err());
    }

    #[test]
    fn required_proxy_header_must_fit_the_shared_buffer_budget() {
        let site = "listen=['127.0.0.1:9080']\n[[sites]]\nserver_names=['*']\nproxy_protocol=true";
        let err = parse(&format!("max_buffer_bytes=4095\n{site}")).unwrap_err();
        assert!(err.contains("max_buffer_bytes") && err.contains("4096"));
        parse(&format!("max_buffer_bytes=4096\n{site}")).unwrap();
        parse("max_buffer_bytes=4095\nlisten=['127.0.0.1:9080']").unwrap();
    }

    #[test]
    fn proxy_protocol_on_shared_sites_leaves_quic_on_the_same_port_alone() {
        let cfg = parse(
            r#"
listen = [
    {address="127.0.0.1:8443",versions=["v1","v2"]},
    {address="127.0.0.1:8443",versions=["v3"],tls=true},
]
tls = {certificate="c",private_key="k"}
[[sites]]
server_names=["localhost"]
proxy_protocol=true
"#,
        )
        .unwrap();
        assert_eq!(
            cfg.listener_groups()
                .map(|g| g.proxy_protocol())
                .collect::<Vec<_>>(),
            [true, false]
        );
    }

    #[test]
    fn named_upstream_routes_cannot_override_send_proxy_protocol_even_with_off() {
        let group =
            "[upstreams.pool]\nbackends=[{address='localhost:9000'}]\nsend_proxy_protocol='v2'";
        for mode in ["off", "auto", "v1", "v2"] {
            let route = format!("proxy_upstream='pool'\nsend_proxy_protocol='{mode}'");
            let raw: toml::Value = route.parse().unwrap();
            for decoded in [
                toml::from_str::<RouteConfig>(&route).unwrap(),
                raw.try_into::<RouteConfig>().unwrap(),
            ] {
                assert!(decoded.send_proxy_protocol.is_some());
                let error = decoded.validate().unwrap_err();
                assert!(error.contains("send_proxy_protocol"), "{error}");
            }
            for config in [
                format!("{group}\n[[routes]]\n{route}"),
                format!("{group}\n[[sites]]\nserver_names=['*']\n[[sites.routes]]\n{route}"),
                format!(
                    "{group}\n[[listeners]]\naddress='127.0.0.1:8080'\n[[listeners.routes]]\n{route}"
                ),
                format!(
                    "listen=[{{address='127.0.0.1:8080',sites=[{{server_names=['*'],routes=[{{send_proxy_protocol='{mode}',proxy_upstream='pool'}}]}}]}}]\n{group}"
                ),
            ] {
                let raw: toml::Value = config.parse().unwrap();
                for error in [
                    toml::from_str::<HttpConfig>(&config)
                        .unwrap()
                        .validate()
                        .unwrap_err(),
                    HttpConfig::parse(Some(&raw)).unwrap_err(),
                    HttpConfig::parse_for_runtime(Some(&raw)).unwrap_err(),
                ] {
                    assert!(error.contains("on the named upstream group"), "{error}");
                }
            }
        }
        let valid = parse(&format!("{group}\n[[routes]]\nproxy_upstream='pool'")).unwrap();
        assert_eq!(valid.routes[0].send_proxy_protocol, None);
        assert_eq!(
            valid.upstreams["pool"].send_proxy_protocol,
            crate::SendProxyProtocol::V2
        );
    }

    #[test]
    fn send_proxy_protocol_requires_an_eligible_tcp_origin() {
        for mode in ["off", "auto", "v1", "v2"] {
            parse(&format!(
                "[[routes]]\nproxy_pass='localhost:9000'\nsend_proxy_protocol='{mode}'"
            ))
            .unwrap();
        }
        parse("[upstreams.pool]\nbackends=[{address='localhost:9000'}]\nsend_proxy_protocol='auto'\n[[routes]]\nproxy_upstream='pool'").unwrap();
        for text in [
            "[[routes]]\nsend_proxy_protocol='auto'",
            "[[routes]]\nsend_proxy_protocol='v1'\nfastcgi_pass='localhost:9000'",
            "[[routes]]\nsend_proxy_protocol='v2'\nproxy_pass='unix:/tmp/app.sock'",
            "[[routes]]\nsend_proxy_protocol='v3'\nproxy_pass='localhost:9000'",
            "[[routes]]\nsend_proxy_protocol='v2'\nproxy_pass='https://localhost'\nproxy_http_version='v3'",
            "[upstreams.pool]\nbackends=[{address='https://example.org'}]\nsend_proxy_protocol='v2'\n[[routes]]\nproxy_upstream='pool'\nwebsocket=true\nwebsocket_upstream_version='v3'",
            "[upstreams.pool]\nbackends=[{address='localhost:9000'}]\n[[routes]]\nproxy_upstream='pool'\nsend_proxy_protocol='auto'",
        ] {
            assert!(parse(text).is_err(), "{text}");
        }
    }
}
