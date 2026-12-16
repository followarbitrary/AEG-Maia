//! Pure, bounded HTTP module configuration. No listener is opened here.

pub use super::proxy::TrustedProxy;
use super::tls::HttpTlsConfig;
use super::types::{MAX_RESPONSE_BODY_BYTES, is_token, parse_authority, valid_header_value};
use serde::{Deserialize, Deserializer, de::Error as _};
use std::collections::{BTreeMap, BTreeSet};
use std::net::{IpAddr, SocketAddr};

const MAX_ROUTES: usize = 1024;
const MAX_TRUSTED_PROXIES: usize = 256;
const MAX_IP_OVERRIDES: usize = 256;
// Reserve capacity for X-Request-Id, Date, Content-Type, Content-Length and
// Connection, plus the status line and terminating CRLF in the byte budget.
const RESERVED_RESPONSE_HEADERS: usize = 5;
const RESERVED_RESPONSE_HEADER_BYTES: usize = 512;
const MAX_ROUTE_HEADERS: usize = 64 - RESERVED_RESPONSE_HEADERS;
const MAX_ROUTE_HEADER_BYTES: usize = 16 * 1024 - RESERVED_RESPONSE_HEADER_BYTES;
const MAX_METHOD_BYTES: usize = 32;
// This also bounds the generated Allow field, including an implicit HEAD, to
// fewer than 33 * (32 + 2) bytes, well below the encoder header byte budget.
const MAX_METHODS_PER_PATH: usize = 32;

/// How a configured route path is interpreted.
#[derive(Copy, Clone, Debug, Default, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum MatchType {
    #[default]
    Exact,
    Prefix,
    Regex,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct HttpConfig {
    pub version: String,
    pub listen: Vec<String>,
    /// Disable Nagle's algorithm for HTTP and HTTPS connections.
    pub tcp_nodelay: bool,
    /// Inline server TLS configuration; applies to all HTTP listeners when present.
    pub tls: Option<HttpTlsConfig>,
    pub allowed_hosts: Vec<String>,
    pub routes: Vec<RouteConfig>,
    pub max_connections: usize,
    /// Per-worker IP quota for direct connections and active requests via trusted
    /// proxies, counted together (zero disables the default quota).
    pub max_connections_per_ip: usize,
    /// Per-client exceptions, for example a shared NAT address. Never grants proxy trust.
    #[serde(deserialize_with = "deserialize_ip_limits")]
    pub max_connections_per_ip_overrides: BTreeMap<IpAddr, usize>,
    /// Only these TCP peers and proxy hops may supply X-Forwarded-For addresses.
    pub trusted_proxies: Vec<TrustedProxy>,
    /// Aggregate capacity of retained HTTP buffers in each worker.
    pub max_buffer_bytes: usize,
    pub max_header_bytes: usize,
    pub max_body_bytes: usize,
    pub idle_timeout_ms: u64,
    /// Absolute header and whole-body deadlines, both from the first request byte.
    pub header_timeout_ms: u64,
    pub body_timeout_ms: u64,
    /// Minimum average rate for headers and body separately (zero disables).
    pub min_read_bytes_per_sec: u64,
    pub min_read_grace_ms: u64,
    /// Per-response deadline, including flushing queued TLS records.
    pub write_timeout_ms: u64,
    /// Minimum average transport write rate per response (zero disables).
    pub min_write_bytes_per_sec: u64,
    pub min_write_grace_ms: u64,
    pub keep_alive: bool,
    pub keep_alive_timeout_ms: Option<u64>,
    pub keep_alive_max_requests: usize,
    pub chunked_response: bool,
    pub access_log: bool,
    /// Include potentially sensitive query strings in the uri and request_url log fields.
    pub access_log_include_query: bool,
}

impl Default for HttpConfig {
    fn default() -> Self {
        Self {
            version: "v1".into(),
            listen: Vec::new(),
            tcp_nodelay: true,
            tls: None,
            allowed_hosts: vec!["*".into()],
            routes: Vec::new(),
            max_connections: 1024,
            max_connections_per_ip: 64,
            max_connections_per_ip_overrides: BTreeMap::new(),
            trusted_proxies: Vec::new(),
            max_buffer_bytes: 64 * 1024 * 1024,
            max_header_bytes: 16384,
            max_body_bytes: 65536,
            idle_timeout_ms: 15000,
            header_timeout_ms: 5000,
            body_timeout_ms: 30000,
            min_read_bytes_per_sec: 128,
            min_read_grace_ms: 2000,
            write_timeout_ms: 30000,
            min_write_bytes_per_sec: 128,
            min_write_grace_ms: 2000,
            keep_alive: true,
            keep_alive_timeout_ms: None,
            keep_alive_max_requests: 0,
            chunked_response: false,
            access_log: true,
            access_log_include_query: false,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RouteConfig {
    pub match_type: MatchType,
    pub path: String,
    pub method: String,
    pub status: u16,
    pub body: String,
    pub headers: BTreeMap<String, String>,
}

impl Default for RouteConfig {
    fn default() -> Self {
        Self {
            match_type: MatchType::Exact,
            path: "/".into(),
            method: "GET".into(),
            status: 200,
            body: String::new(),
            headers: BTreeMap::new(),
        }
    }
}

// Distinct TOML keys can represent the same IPv6 address. Reject conflicting
// entries instead of letting insertion order silently select a quota.
fn deserialize_ip_limits<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<BTreeMap<IpAddr, usize>, D::Error> {
    let mut limits = BTreeMap::new();
    for (key, limit) in BTreeMap::<String, usize>::deserialize(deserializer)? {
        let ip = key.parse::<IpAddr>().map_err(|_| {
            D::Error::custom(format!(
                "HTTP max_connections_per_ip_overrides requires numeric IP addresses, got {key:?}"
            ))
        })?;
        if limits.insert(ip, limit).is_some() {
            return Err(D::Error::custom(format!(
                "HTTP max_connections_per_ip_overrides contains duplicate IP {ip}"
            )));
        }
    }
    Ok(limits)
}

impl HttpConfig {
    /// Resolve a per-client exception, falling back to the worker's default quota.
    pub fn connection_limit_for(&self, ip: IpAddr) -> usize {
        self.max_connections_per_ip_overrides
            .get(&ip.to_canonical())
            .copied()
            .unwrap_or(self.max_connections_per_ip)
    }

    /// Idle timeout between persistent requests, falling back to the I/O timeout.
    pub fn effective_keep_alive_timeout_ms(&self) -> u64 {
        self.keep_alive_timeout_ms.unwrap_or(self.idle_timeout_ms)
    }

    /// Deserialize and validate a module TOML table without performing I/O.
    pub fn parse(value: Option<&toml::Value>) -> Result<Self, String> {
        let config = match value {
            Some(value) => value
                .clone()
                .try_into::<Self>()
                .map_err(|error| format!("invalid HTTP configuration: {error}"))?,
            None => Self::default(),
        };
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> Result<(), String> {
        match self.version.as_str() {
            "v1" => {}
            "v2" | "v3" => return Err(format!("HTTP {} is not implemented", self.version)),
            _ => {
                return Err(format!(
                    "unsupported HTTP version {:?}; expected v1",
                    self.version
                ));
            }
        }
        if !(1..=65536).contains(&self.max_connections) {
            return Err("HTTP max_connections must be between 1 and 65536".into());
        }
        if self.max_connections_per_ip > 65536 {
            return Err("HTTP max_connections_per_ip must not exceed 65536".into());
        }
        if self.max_connections_per_ip_overrides.len() > MAX_IP_OVERRIDES {
            return Err(format!(
                "HTTP max_connections_per_ip_overrides must not contain more than {MAX_IP_OVERRIDES} entries"
            ));
        }
        for (&ip, &limit) in &self.max_connections_per_ip_overrides {
            if ip != ip.to_canonical() {
                return Err(format!(
                    "HTTP max_connections_per_ip_overrides requires IPv4 key {} instead of {ip}",
                    ip.to_canonical()
                ));
            }
            if limit > 65536 {
                return Err(format!(
                    "HTTP max_connections_per_ip_overrides limit for {ip} must not exceed 65536"
                ));
            }
        }
        if self.trusted_proxies.len() > MAX_TRUSTED_PROXIES {
            return Err(format!(
                "HTTP trusted_proxies must not contain more than {MAX_TRUSTED_PROXIES} entries"
            ));
        }
        if self.max_buffer_bytes == 0 {
            return Err("HTTP max_buffer_bytes must be positive".into());
        }
        if let Some(tls) = &self.tls {
            tls.validate_structure()?;
        }
        if !(128..=65536).contains(&self.max_header_bytes) {
            return Err("HTTP max_header_bytes must be between 128 and 65536".into());
        }
        if self.max_body_bytes > 1048576 {
            return Err("HTTP max_body_bytes must not exceed 1048576".into());
        }
        for (name, value) in [
            ("idle_timeout_ms", self.idle_timeout_ms),
            ("header_timeout_ms", self.header_timeout_ms),
            ("body_timeout_ms", self.body_timeout_ms),
            ("min_read_grace_ms", self.min_read_grace_ms),
            ("write_timeout_ms", self.write_timeout_ms),
            ("min_write_grace_ms", self.min_write_grace_ms),
        ] {
            if !(1..=86400000).contains(&value) {
                return Err(format!("HTTP {name} must be between 1 and 86400000"));
            }
        }
        if self
            .keep_alive_timeout_ms
            .is_some_and(|timeout| !(1..=86400000).contains(&timeout))
        {
            return Err("HTTP keep_alive_timeout_ms must be between 1 and 86400000".into());
        }
        if self.keep_alive_max_requests > 1000000 {
            return Err("HTTP keep_alive_max_requests must not exceed 1000000".into());
        }
        let mut addresses = BTreeSet::new();
        for address in &self.listen {
            let parsed = address.parse::<SocketAddr>().map_err(|error| {
                format!("HTTP listen requires a numeric socket address {address:?}: {error}")
            })?;
            if parsed.port() == 0 {
                return Err(format!(
                    "HTTP listen address {address:?} must have a nonzero port"
                ));
            }
            if !addresses.insert(parsed) {
                return Err(format!(
                    "HTTP listen contains duplicate address {address:?}"
                ));
            }
        }
        for host in &self.allowed_hosts {
            if host != "*" {
                parse_authority(host).map_err(|error| {
                    format!("HTTP allowed_hosts contains invalid authority {host:?}: {error}")
                })?;
            }
        }
        if self.routes.len() > MAX_ROUTES {
            return Err(format!(
                "HTTP routes must not contain more than {MAX_ROUTES} entries"
            ));
        }
        let mut routes = BTreeSet::new();
        let mut methods_per_path: BTreeMap<(MatchType, &str), usize> = BTreeMap::new();
        for (index, route) in self.routes.iter().enumerate() {
            route
                .validate()
                .map_err(|error| format!("HTTP routes[{index}]: {error}"))?;
            if !routes.insert((route.match_type, &route.method, &route.path)) {
                return Err(format!(
                    "HTTP routes contains duplicate {:?} {} {}",
                    route.match_type, route.method, route.path
                ));
            }
            let methods = methods_per_path
                .entry((route.match_type, route.path.as_str()))
                .or_default();
            *methods += 1;
            if *methods > MAX_METHODS_PER_PATH {
                return Err(format!(
                    "HTTP {:?} route path {:?} must not contain more than {MAX_METHODS_PER_PATH} distinct methods (reserved Allow response budget)",
                    route.match_type, route.path
                ));
            }
        }
        Ok(())
    }
}

impl RouteConfig {
    pub fn validate(&self) -> Result<(), String> {
        super::matcher::compile(self.match_type, &self.path)?;
        if self.method.len() > MAX_METHOD_BYTES
            || !is_token(&self.method)
            || self.method.bytes().any(|byte| byte.is_ascii_lowercase())
        {
            return Err(format!(
                "method must be an uppercase ASCII HTTP token of at most {MAX_METHOD_BYTES} bytes (reserved Allow response budget)"
            ));
        }
        if !(200..=599).contains(&self.status) {
            return Err("status must be between 200 and 599".into());
        }
        if matches!(self.status, 204 | 205 | 304) && !self.body.is_empty() {
            return Err(format!("status {} requires an empty body", self.status));
        }
        if self.body.len() > MAX_RESPONSE_BODY_BYTES {
            return Err(format!(
                "body must not exceed {MAX_RESPONSE_BODY_BYTES} UTF-8 bytes"
            ));
        }
        if self.headers.len() > MAX_ROUTE_HEADERS {
            return Err(format!(
                "headers must not contain more than {MAX_ROUTE_HEADERS} entries ({RESERVED_RESPONSE_HEADERS} headers reserved for the HTTP transport)"
            ));
        }
        let mut header_bytes = 0usize;
        let mut names = BTreeSet::new();
        for (name, value) in &self.headers {
            if !is_token(name) {
                return Err(format!("invalid header name {name:?}"));
            }
            let lower = name.to_ascii_lowercase();
            if !names.insert(lower.clone()) {
                return Err(format!("duplicate case-insensitive header name {name:?}"));
            }
            if matches!(
                lower.as_str(),
                "content-length"
                    | "transfer-encoding"
                    | "connection"
                    | "upgrade"
                    | "trailer"
                    | "keep-alive"
                    | "te"
                    | "proxy-connection"
                    | "proxy-authenticate"
                    | "proxy-authorization"
                    | "x-request-id"
            ) {
                return Err(format!(
                    "header {name:?} is reserved for the HTTP transport"
                ));
            }
            if !valid_header_value(value) || value.bytes().any(|byte| byte.is_ascii_control()) {
                return Err(format!("header {name:?} contains a control character"));
            }
            // Count the complete serialized field, including colon, space and CRLF.
            header_bytes = header_bytes
                .saturating_add(name.len())
                .saturating_add(value.len())
                .saturating_add(4);
            if header_bytes > MAX_ROUTE_HEADER_BYTES {
                return Err(format!(
                    "headers must not exceed {MAX_ROUTE_HEADER_BYTES} serialized bytes ({RESERVED_RESPONSE_HEADER_BYTES} bytes reserved for the HTTP transport)"
                ));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(text: &str) -> Result<HttpConfig, String> {
        HttpConfig::parse(Some(&text.parse::<toml::Value>().unwrap()))
    }

    #[test]
    fn unified_runtime_example_keeps_optional_tables_disabled() {
        let config: aeg_maia::config::Config =
            toml::from_str(include_str!("../../../examples/maia.toml"))
                .expect("valid unified core configuration");
        config.validate().unwrap();
        let http = HttpConfig::parse(config.modules.get("http")).unwrap();
        assert_eq!(http.listen, ["127.0.0.1:8080"]);
        assert_eq!(http.routes.len(), 6);
        assert!(http.tls.is_none());
        assert_eq!(config.modules.len(), 1);
        assert!(config.process.listen.is_empty());
    }

    #[test]
    fn defaults_are_bounded_and_listen_is_opt_in() {
        for config in [HttpConfig::parse(None).unwrap(), parse("").unwrap()] {
            assert_eq!(config.version, "v1");
            assert!(config.listen.is_empty());
            assert!(config.tls.is_none());
            assert_eq!(config.allowed_hosts, ["*"]);
            assert!(config.routes.is_empty());
            assert_eq!(config.max_connections, 1024);
            assert_eq!(config.max_connections_per_ip, 64);
            assert!(config.max_connections_per_ip_overrides.is_empty());
            assert!(config.trusted_proxies.is_empty());
            assert_eq!(config.max_buffer_bytes, 64 * 1024 * 1024);
            assert_eq!(config.header_timeout_ms, 5000);
            assert_eq!(config.body_timeout_ms, 30000);
            assert_eq!(config.min_read_bytes_per_sec, 128);
            assert_eq!(config.min_read_grace_ms, 2000);
            assert_eq!(config.write_timeout_ms, 30000);
            assert_eq!(config.min_write_bytes_per_sec, 128);
            assert_eq!(config.min_write_grace_ms, 2000);
            assert_eq!(config.max_header_bytes, 16384);
            assert_eq!(config.max_body_bytes, 65536);
            assert_eq!(config.idle_timeout_ms, 15000);
            assert!(config.keep_alive);
            assert_eq!(config.keep_alive_timeout_ms, None);
            assert_eq!(config.effective_keep_alive_timeout_ms(), 15000);
            assert_eq!(config.keep_alive_max_requests, 0);
            assert!(!config.chunked_response);
            assert!(config.access_log);
            assert!(!config.access_log_include_query);
        }
        let config = parse("[[routes]]").unwrap();
        let route = &config.routes[0];
        assert_eq!(route.match_type, MatchType::Exact);
        assert_eq!(route.path, "/");
        assert_eq!(route.method, "GET");
        assert_eq!(route.status, 200);
        assert!(route.body.is_empty());
        assert!(route.headers.is_empty());
    }

    #[test]
    fn tcp_nodelay_is_an_optional_boolean() {
        assert!(parse("").unwrap().tcp_nodelay);
        for value in [true, false] {
            assert_eq!(
                parse(&format!("tcp_nodelay = {value}"))
                    .unwrap()
                    .tcp_nodelay,
                value
            );
        }
        for value in ["0", "1", "'true'"] {
            assert!(parse(&format!("tcp_nodelay = {value}")).is_err());
        }
    }

    #[test]
    fn legacy_tls_profile_is_an_unknown_field() {
        for value in ["''", "'   '", "1", "true", "[]", "{}"] {
            let error = parse(&format!("tls_profile = {value}")).unwrap_err();
            assert!(error.contains("unknown field `tls_profile`"), "{error}");
        }
    }

    #[test]
    fn persistence_and_chunked_options_parse_and_timeout_falls_back() {
        let config = parse(
            "keep_alive = false\nkeep_alive_timeout_ms = 250\nkeep_alive_max_requests = 12\nchunked_response = true\nidle_timeout_ms = 500",
        )
        .unwrap();
        assert!(!config.keep_alive);
        assert_eq!(config.keep_alive_timeout_ms, Some(250));
        assert_eq!(config.effective_keep_alive_timeout_ms(), 250);
        assert_eq!(config.keep_alive_max_requests, 12);
        assert!(config.chunked_response);
        let mut config = parse("idle_timeout_ms = 123").unwrap();
        assert_eq!(config.effective_keep_alive_timeout_ms(), 123);
        config.idle_timeout_ms = 456;
        assert_eq!(config.effective_keep_alive_timeout_ms(), 456);
    }

    #[test]
    fn persistence_and_chunked_options_have_strict_types_and_ranges() {
        for field in ["keep_alive", "chunked_response"] {
            for value in ["0", "1", "\"true\"", "[]", "{}"] {
                let text = format!("{field} = {value}");
                assert!(parse(&text).is_err(), "accepted {text}");
            }
        }
        for field in ["keep_alive_timeout_ms", "keep_alive_max_requests"] {
            for value in ["-1", "1.5", "true", "\"1\"", "[]", "{}"] {
                let text = format!("{field} = {value}");
                assert!(parse(&text).is_err(), "accepted {text}");
            }
        }
        for text in [
            "keep_alive_timeout_ms = 0",
            "keep_alive_timeout_ms = 86400001",
            "keep_alive_max_requests = 1000001",
            "keep_alive = false\nkeep_alive_timeout_ms = 0",
            "keep_alive = false\nkeep_alive_max_requests = 1000001",
        ] {
            assert!(parse(text).is_err(), "accepted {text}");
        }
        for timeout in [1, 86400000] {
            let config = parse(&format!("keep_alive_timeout_ms = {timeout}")).unwrap();
            assert_eq!(config.effective_keep_alive_timeout_ms(), timeout);
        }
        for limit in [0, 1, 1000000] {
            let config = parse(&format!("keep_alive_max_requests = {limit}")).unwrap();
            assert_eq!(config.keep_alive_max_requests, limit);
        }
    }

    #[test]
    fn match_types_deserialize_and_validate_their_own_syntax() {
        assert_eq!(MatchType::default(), MatchType::Exact);
        for (name, expected, path) in [
            ("exact", MatchType::Exact, "/literal/:id"),
            ("prefix", MatchType::Prefix, "/:id/{id}/*"),
            ("regex", MatchType::Regex, "/ab?(?:c|d)#?"),
        ] {
            let config = parse(&format!(
                "[[routes]]\nmatch_type = {name:?}\npath = {path:?}"
            ))
            .unwrap();
            assert_eq!(config.routes[0].match_type, expected);
            assert_eq!(config.routes[0].path, path);
        }
        for value in [
            "Exact", "PREFIX", "pattern", "PATTERN", "glob", "", "regex ",
        ] {
            assert!(parse(&format!("[[routes]]\nmatch_type = {value:?}")).is_err());
        }
        for value in ["1", "false", "[]", "{}"] {
            assert!(parse(&format!("[[routes]]\nmatch_type = {value}")).is_err());
        }
        for (name, path) in [("prefix", "relative"), ("regex", "[")] {
            let error = parse(&format!(
                "[[routes]]\nmatch_type = {name:?}\npath = {path:?}"
            ))
            .unwrap_err();
            assert!(error.contains("routes[0]"), "{error}");
            assert!(error.to_ascii_lowercase().contains(name), "{error}");
        }
        for name in ["exact", "prefix"] {
            assert!(
                parse(&format!(
                    "[[routes]]\nmatch_type = {name:?}\npath = '/a?b#c'"
                ))
                .is_err()
            );
        }
    }

    #[test]
    fn uniqueness_and_allow_budget_are_scoped_to_mode_and_path() {
        let modes = [MatchType::Exact, MatchType::Prefix, MatchType::Regex];
        let mut config = HttpConfig {
            routes: modes
                .into_iter()
                .flat_map(|match_type| {
                    (0..32).map(move |index| RouteConfig {
                        match_type,
                        path: "/shared".into(),
                        method: format!("M{index}"),
                        ..RouteConfig::default()
                    })
                })
                .collect(),
            ..HttpConfig::default()
        };
        assert!(config.validate().is_ok());
        for mode in modes {
            config.routes.push(RouteConfig {
                match_type: mode,
                path: "/shared".into(),
                method: "EXTRA".into(),
                ..RouteConfig::default()
            });
            let error = config.validate().unwrap_err();
            assert!(error.contains("32 distinct methods"), "{error}");
            assert!(error.contains(&format!("{mode:?}")), "{error}");
            config.routes.pop();
        }
        config.routes.push(config.routes[32].clone());
        let error = config.validate().unwrap_err();
        assert!(error.contains("duplicate Prefix M0 /shared"), "{error}");
    }

    #[test]
    fn deserialization_rejects_unknown_fields_and_wrong_types() {
        for text in [
            "max_connection = 5",
            "[[routes]]\nunknown = 1",
            "max_connections = -1",
            "max_connections = 1.5",
            "access_log = 1",
            "listen = \"127.0.0.1:80\"",
            "routes = [\"bad\"]",
            "[[routes]]\nstatus = 70000",
            "[[routes]]\nstatus = -1",
        ] {
            assert!(parse(text).is_err(), "accepted {text:?}");
        }
        assert!(HttpConfig::parse(Some(&toml::Value::String("bad".into()))).is_err());
    }

    #[test]
    fn version_and_numeric_limits_are_validated() {
        for version in ["v2", "v3"] {
            let error = parse(&format!("version = {version:?}")).unwrap_err();
            assert!(error.contains("not implemented"), "{error}");
        }
        assert!(parse("version = \"HTTP/1.1\"").is_err());
        for text in [
            "max_connections = 0",
            "max_connections = 65537",
            "max_connections_per_ip = 65537",
            "max_buffer_bytes = 0",
            "header_timeout_ms = 0",
            "header_timeout_ms = 86400001",
            "body_timeout_ms = 0",
            "body_timeout_ms = 86400001",
            "write_timeout_ms = 0",
            "write_timeout_ms = 86400001",
            "min_write_bytes_per_sec = -1",
            "min_write_grace_ms = 0",
            "min_write_grace_ms = 86400001",
            "min_read_bytes_per_sec = -1",
            "min_read_grace_ms = 0",
            "min_read_grace_ms = 86400001",
            "max_header_bytes = 127",
            "max_header_bytes = 65537",
            "max_body_bytes = 1048577",
            "idle_timeout_ms = 0",
            "idle_timeout_ms = 86400001",
        ] {
            assert!(parse(text).is_err(), "accepted {text}");
        }
        for text in [
            "max_connections = 1",
            "max_connections = 65536",
            "max_connections_per_ip = 0",
            "max_connections_per_ip = 65536",
            "max_buffer_bytes = 8192",
            "header_timeout_ms = 1",
            "body_timeout_ms = 86400000",
            "write_timeout_ms = 1",
            "write_timeout_ms = 86400000",
            "min_write_bytes_per_sec = 0",
            "min_write_grace_ms = 1",
            "min_read_bytes_per_sec = 0",
            "min_read_grace_ms = 1",
            "max_header_bytes = 128",
            "max_header_bytes = 65536",
            "max_body_bytes = 0",
            "max_body_bytes = 1048576",
            "idle_timeout_ms = 1",
            "idle_timeout_ms = 86400000",
            "access_log = false",
        ] {
            assert!(parse(text).is_ok(), "rejected {text}");
        }
    }

    #[test]
    fn per_ip_exceptions_are_exact_and_do_not_grant_proxy_trust() {
        let mut config = parse(
            r#"
            max_connections_per_ip = 3
            max_connections_per_ip_overrides = { "203.0.113.8" = 256, "2001:db8::1" = 0 }
            "#,
        )
        .unwrap();
        for (address, expected) in [
            ("203.0.113.8", 256),
            ("::ffff:203.0.113.8", 256),
            ("203.0.113.9", 3),
            ("2001:db8::1", 0),
            ("2001:db8::2", 3),
        ] {
            let ip = address.parse().unwrap();
            assert_eq!(config.connection_limit_for(ip), expected);
            assert!(!config.is_trusted_proxy(ip));
        }
        config.max_connections_per_ip = 0;
        assert_eq!(
            config.connection_limit_for("203.0.113.8".parse().unwrap()),
            256
        );
        assert_eq!(
            config.connection_limit_for("203.0.113.9".parse().unwrap()),
            0
        );
    }

    #[test]
    fn rejects_ambiguous_or_invalid_per_ip_exceptions() {
        for table in [
            r#""host" = 1"#,
            r#""192.0.2.0/24" = 1"#,
            r#""192.0.2.1:80" = 1"#,
            r#""::ffff:192.0.2.1" = 1"#,
            r#""::1" = 1, "0:0:0:0:0:0:0:1" = 0"#,
            r#""192.0.2.1" = -1"#,
            r#""192.0.2.1" = 65537"#,
        ] {
            let text = format!("max_connections_per_ip_overrides = {{ {table} }}");
            assert!(parse(&text).is_err(), "accepted {text:?}");
        }
        let mut config = HttpConfig::default();
        for n in 0..MAX_IP_OVERRIDES {
            config.max_connections_per_ip_overrides.insert(
                IpAddr::V4(std::net::Ipv4Addr::new(192, 0, 2, n as u8)),
                65536,
            );
        }
        config.validate().unwrap();
        config
            .max_connections_per_ip_overrides
            .insert("::1".parse().unwrap(), 0);
        assert!(config.validate().is_err());
    }

    #[test]
    fn listen_and_allowed_hosts_validation_is_pure() {
        assert!(parse("listen = [\"127.0.0.1:1\", \"[::1]:65535\"]").is_ok());
        for addresses in [
            vec!["localhost:80"],
            vec!["127.0.0.1:0"],
            vec!["[::1]:0"],
            vec!["127.0.0.1:80", "127.0.0.1:80"],
            vec!["[::1]:80", "[0:0:0:0:0:0:0:1]:80"],
        ] {
            let config = HttpConfig {
                listen: addresses.into_iter().map(str::to_owned).collect(),
                ..HttpConfig::default()
            };
            assert!(config.validate().is_err());
        }
        for host in [
            "*",
            "EXAMPLE.com.",
            "example.com:80",
            "127.0.0.1",
            "[::1]:443",
        ] {
            let config = HttpConfig {
                allowed_hosts: vec![host.into()],
                ..HttpConfig::default()
            };
            assert!(config.validate().is_ok(), "{host}");
        }
        for host in [
            "*.example.com",
            "例子.test",
            "example.com:0",
            "example.com/a",
            "a,b",
        ] {
            let config = HttpConfig {
                allowed_hosts: vec![host.into()],
                ..HttpConfig::default()
            };
            assert!(config.validate().is_err(), "{host}");
        }
        assert!(parse("allowed_hosts = []").is_ok());
    }

    #[test]
    fn route_paths_methods_and_uniqueness_are_strict() {
        for path in [
            "",
            "relative",
            "http://a/",
            "/a b",
            "/a?b",
            "/a#b",
            "/中文",
            "/a\t",
            "/a\u{7f}",
        ] {
            let route = RouteConfig {
                path: path.into(),
                ..RouteConfig::default()
            };
            assert!(route.validate().is_err(), "{path:?}");
        }
        for method in ["", "get", "Get", "G ET", "GET:", "中文"] {
            let route = RouteConfig {
                method: method.into(),
                ..RouteConfig::default()
            };
            assert!(route.validate().is_err(), "{method:?}");
        }
        for method in ["GET", "HEAD", "POST", "CUSTOM-123", "M!X"] {
            let route = RouteConfig {
                method: method.into(),
                path: "/a%20b".into(),
                ..RouteConfig::default()
            };
            assert!(route.validate().is_ok());
        }
        let mut config = HttpConfig {
            routes: vec![RouteConfig::default(); 2],
            ..HttpConfig::default()
        };
        assert!(config.validate().unwrap_err().contains("duplicate"));
        config.routes[1].method = "HEAD".into();
        assert!(config.validate().is_ok());
    }

    #[test]
    fn route_count_and_utf8_body_limits_count_bytes() {
        let mut config = HttpConfig {
            routes: (0..1024)
                .map(|i| RouteConfig {
                    path: format!("/{i}"),
                    ..RouteConfig::default()
                })
                .collect(),
            ..HttpConfig::default()
        };
        assert!(config.validate().is_ok());
        config.routes.push(RouteConfig {
            path: "/overflow".into(),
            ..RouteConfig::default()
        });
        assert!(config.validate().is_err());
        let mut route = RouteConfig {
            body: "é".repeat(MAX_RESPONSE_BODY_BYTES / 2),
            ..RouteConfig::default()
        };
        assert_eq!(route.body.len(), MAX_RESPONSE_BODY_BYTES);
        assert!(route.validate().is_ok());
        route.body.push('x');
        assert!(route.validate().is_err());
    }

    #[test]
    fn every_response_status_obeys_empty_body_rules() {
        for status in 0..=700u16 {
            let mut route = RouteConfig {
                status,
                ..RouteConfig::default()
            };
            assert_eq!(
                route.validate().is_ok(),
                (200..=599).contains(&status),
                "empty status {status}"
            );
            route.body = "body".into();
            assert_eq!(
                route.validate().is_ok(),
                (200..=599).contains(&status) && !matches!(status, 204 | 205 | 304),
                "body status {status}"
            );
        }
    }

    #[test]
    fn route_headers_reject_injection_framing_and_hop_by_hop_fields() {
        for name in [
            "Content-Length",
            "TRANSFER-ENCODING",
            "Connection",
            "Upgrade",
            "Trailer",
            "Keep-Alive",
            "TE",
            "Proxy-Connection",
            "Proxy-Authenticate",
            "Proxy-Authorization",
            "X-Request-Id",
            "",
            "Bad Name",
            "Bad:",
        ] {
            let route = RouteConfig {
                headers: [(name.into(), "x".into())].into(),
                ..RouteConfig::default()
            };
            assert!(route.validate().is_err(), "{name}");
        }
        for value in ["x\r\nInjected: true", "x\n", "x\0", "x\t", "x\u{7f}"] {
            let route = RouteConfig {
                headers: [("X-Test".into(), value.into())].into(),
                ..RouteConfig::default()
            };
            assert!(route.validate().is_err(), "{value:?}");
        }
        let route = RouteConfig {
            headers: [
                ("Content-Type".into(), "text/plain; charset=utf-8".into()),
                ("X-Unicode".into(), "中文".into()),
            ]
            .into(),
            ..RouteConfig::default()
        };
        assert!(route.validate().is_ok());
        let route = RouteConfig {
            headers: [
                ("X-Test".into(), "one".into()),
                ("x-test".into(), "two".into()),
            ]
            .into(),
            ..RouteConfig::default()
        };
        assert!(route.validate().is_err());
    }

    #[test]
    fn route_header_count_and_aggregate_serialized_bytes_are_bounded() {
        let mut route = RouteConfig {
            headers: (0..59)
                .map(|index| (format!("X-{index}"), "".into()))
                .collect(),
            ..RouteConfig::default()
        };
        assert!(route.validate().is_ok());
        route.headers.insert("X-Overflow".into(), "".into());
        assert_eq!(route.headers.len(), 60);
        assert!(route.validate().unwrap_err().contains("5 headers reserved"));
        route.headers = [("X".into(), "a".repeat(MAX_ROUTE_HEADER_BYTES - 5))].into();
        assert!(route.validate().is_ok());
        route.headers.get_mut("X").unwrap().push('a');
        assert!(route.validate().unwrap_err().contains("512 bytes reserved"));
    }

    #[test]
    fn method_length_and_distinct_methods_per_path_reserve_allow_budget() {
        let mut route = RouteConfig {
            method: "M".repeat(32),
            ..RouteConfig::default()
        };
        assert!(route.validate().is_ok());
        route.method.push('M');
        assert!(route.validate().unwrap_err().contains("at most 32 bytes"));
        let mut config = HttpConfig {
            routes: (0..32)
                .map(|index| RouteConfig {
                    method: format!("M{index:031}"),
                    ..RouteConfig::default()
                })
                .collect(),
            ..HttpConfig::default()
        };
        assert!(config.validate().is_ok());
        config.routes.push(RouteConfig {
            method: "GET".into(),
            ..RouteConfig::default()
        });
        assert!(
            config
                .validate()
                .unwrap_err()
                .contains("32 distinct methods")
        );
        config.routes.last_mut().unwrap().path = "/other".into();
        assert!(
            config.validate().is_ok(),
            "method budgets apply per path, not globally"
        );
    }
}
