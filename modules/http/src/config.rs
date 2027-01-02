//! Pure, bounded HTTP module configuration. No listener is opened here.

mod listeners;

pub use super::proxy::TrustedProxy;
use super::tls::HttpTlsConfig;
use super::types::{
    MAX_HEADERS, MAX_METHOD_BYTES, MAX_RESPONSE_BODY_BYTES, MAX_RESPONSE_HEADER_BYTES, is_token,
    parse_authority, valid_h2_h3_field, valid_header_value,
};
use aeg_maia::net::quic::{DEFAULT_CONCURRENT_BIDI_STREAMS, MAX_CONCURRENT_BIDI_STREAMS};
pub(crate) use listeners::RoutingScope;
pub use listeners::{HttpListenerConfig, ListenerTls};
use serde::{Deserialize, Deserializer, de::Error as _};
use std::collections::{BTreeMap, BTreeSet};
use std::net::IpAddr;

const MAX_SITES: usize = 256;
const MAX_ROUTES: usize = 1024;
const MAX_CACHE_OBJECT_BYTES: usize = 16 * 1024 * 1024;
const MAX_UPSTREAMS: usize = 1024;
const MAX_TRUSTED_PROXIES: usize = 256;
const MAX_IP_OVERRIDES: usize = 256;
// Reserve capacity for X-Request-Id, Date, Content-Type, Content-Length and
// Connection, plus the status line and terminating CRLF in the byte budget.
const RESERVED_RESPONSE_HEADERS: usize = 5;
const RESERVED_RESPONSE_HEADER_BYTES: usize = 512;
// Content-Encoding, Vary: Accept-Encoding and space to weaken an ETag.
const COMPRESSION_HEADERS: usize = 2;
const COMPRESSION_HEADER_BYTES: usize = 64;

pub(crate) fn response_limits(compress: bool) -> (usize, usize) {
    let enabled = usize::from(compress);
    (
        MAX_HEADERS - RESERVED_RESPONSE_HEADERS - enabled * COMPRESSION_HEADERS,
        MAX_RESPONSE_HEADER_BYTES
            - RESERVED_RESPONSE_HEADER_BYTES
            - enabled * COMPRESSION_HEADER_BYTES,
    )
}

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

/// Selection performed once per TCP listener at worker startup.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum TcpMode {
    Http1,
    Http2,
    Negotiate,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(remote = "Self", default, deny_unknown_fields)]
pub struct HttpConfig {
    /// Legacy single protocol, default v1. Mutually exclusive with versions in TOML.
    pub version: String,
    /// Default protocols for listeners. TCP prefers h2, QUIC uses h3.
    pub versions: Option<Vec<String>>,
    /// Plain string address lists use the module defaults.
    pub listen: Vec<String>,
    /// Inline `listen` entries followed by any explicit `listeners` tables.
    pub listeners: Vec<HttpListenerConfig>,
    /// Disable Nagle's algorithm for HTTP and HTTPS connections.
    pub tcp_nodelay: bool,
    /// Allow tiny synchronous HTTP/3 replies to share a turn with HEADERS
    /// while a MAX_STREAMS update is pending. Credit batching is independent.
    /// Opt in after measuring the target client's tail latency.
    pub http3_coalesce_small_responses: bool,
    /// Accept 0-RTT packets on session resumption. Dispatch after client Finished.
    pub http3_zero_rtt: bool,
    /// Minimum Linux receive queues per HTTP/3 address. One disables
    /// automatic reservation. Existing groups never resize in place.
    pub http3_receive_queues: Option<usize>,
    /// Request streams allowed to wait for QPACK inserts (0..=16).
    /// Zero permits dynamic references only after the decoder confirms them.
    pub http3_qpack_blocked_streams: u8,
    /// Default inbound TLS configuration.
    pub tls: Option<HttpTlsConfig>,
    pub allowed_hosts: Vec<String>,
    pub routes: Vec<RouteConfig>,
    pub sites: Vec<SiteConfig>,
    /// Derived before the worker discards compiled route definitions.
    #[doc(hidden)]
    #[serde(skip)]
    pub websocket_routes_compiled: bool,
    /// Enabled instances, in declaration order within a priority.
    pub phase_modules: Vec<crate::PhaseConfig>,
    /// Named groups share scheduling and health across routes and workers sharing a mapping.
    pub upstreams: BTreeMap<String, UpstreamConfig>,
    /// Maximum simultaneous proxy exchanges in this worker.
    pub proxy_max_in_flight: usize,
    /// Maximum idle upstream connections across all origins in one worker.
    /// Zero disables idle retention. Active HTTP/2 and HTTP/3 streams can still share a connection.
    pub proxy_pool_max_idle: usize,
    pub proxy_pool_idle_timeout_ms: u64,
    /// Wait for a complete upstream response head, then each body read.
    /// Defaults to idle_timeout_ms, independently of idle pool expiry.
    pub proxy_response_timeout_ms: Option<u64>,
    /// Concurrent TCP and QUIC connections across all workers sharing a mapping.
    pub max_connections: usize,
    /// Concurrent streams per HTTP/2 or HTTP/3 connection, including
    /// upstream connections regardless of the listener protocol.
    pub max_concurrent_streams: u32,
    /// All inbound WebSocket, HTTP/2 or HTTP/3 frames per second, per connection.
    pub max_frames_per_sec: u32,
    /// WebSocket or weighted HTTP/2 or HTTP/3 control frames per second, per connection.
    pub max_control_frames_per_sec: u32,
    /// HTTP/2 HEADERS or new peer QUIC streams per second, including refusals.
    pub max_streams_per_sec: u32,
    /// Client RST_STREAM or QUIC RESET_STREAM / STOP_SENDING frames per second, per connection.
    pub max_resets_per_sec: u32,
    /// Compressed HTTP/2 field-block octets per second, per connection.
    pub max_hpack_bytes_per_sec: u32,
    /// Encoded HTTP/3 field sections and QPACK instructions per second.
    pub max_qpack_bytes_per_sec: u32,
    /// Shared IP quota for direct connections and active requests via trusted
    /// proxies, counted together (zero disables the default quota).
    pub max_connections_per_ip: usize,
    /// Per-client exceptions, for example a shared NAT address. Never grants proxy trust.
    #[serde(deserialize_with = "deserialize_ip_limits")]
    pub max_connections_per_ip_overrides: BTreeMap<IpAddr, usize>,
    /// Peers and hops trusted for X-Forwarded-For after PROXY decoding.
    /// This setting never gates reception of the PROXY header itself.
    pub trusted_proxies: Vec<TrustedProxy>,
    /// Aggregate capacity of retained HTTP buffers across all workers.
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

// Serde's remote derive supplies the ordinary field decoder. Both embedded
// configurations and the runtime must normalize `listen` before decoding.
impl<'de> Deserialize<'de> for HttpConfig {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Self::from_section(toml::Value::deserialize(deserializer)?).map_err(D::Error::custom)
    }
}

impl Default for HttpConfig {
    fn default() -> Self {
        Self {
            version: "v1".into(),
            versions: None,
            listen: Vec::new(),
            listeners: Vec::new(),
            tcp_nodelay: true,
            http3_coalesce_small_responses: false,
            http3_zero_rtt: false,
            http3_receive_queues: None,
            http3_qpack_blocked_streams: 0,
            tls: None,
            allowed_hosts: vec!["*".into()],
            routes: Vec::new(),
            sites: Vec::new(),
            websocket_routes_compiled: false,
            phase_modules: Vec::new(),
            upstreams: BTreeMap::new(),
            proxy_max_in_flight: 1024,
            proxy_pool_max_idle: 128,
            proxy_pool_idle_timeout_ms: 30_000,
            proxy_response_timeout_ms: None,
            max_connections: 1024,
            max_concurrent_streams: DEFAULT_CONCURRENT_BIDI_STREAMS as u32,
            max_frames_per_sec: 262_144,
            max_control_frames_per_sec: 16_384,
            max_streams_per_sec: 16_384,
            max_resets_per_sec: 1_024,
            max_hpack_bytes_per_sec: 16 * 1024 * 1024,
            max_qpack_bytes_per_sec: 16 * 1024 * 1024,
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

/// One virtual host and its aliases. Static paths, caches, upstreams and
/// method tables belong to this site. Transport limits stay listener-wide.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SiteConfig {
    /// A single opt-in requires PROXY on the site's entire TCP listener.
    #[serde(default)]
    pub proxy_protocol: bool,
    pub server_names: Vec<String>,
    #[serde(default)]
    pub routes: Vec<RouteConfig>,
    #[serde(default)]
    pub upstreams: BTreeMap<String, UpstreamConfig>,
    pub tls: Option<SiteTlsConfig>,
}

pub(crate) struct ResolvedUpstream<'a> {
    pub key: String,
    pub group: &'a UpstreamConfig,
    pub scope: Option<ProxyScope>,
}

// Keep the original authority tuple for legacy shared-memory identities.
pub(crate) type ProxyScope = (String, Option<u16>);

pub(crate) struct ProxyTable<'a> {
    pub routing: RoutingScope<'a>,
    pub site: Option<(usize, &'a SiteConfig)>,
    pub routes: &'a [RouteConfig],
}

#[cfg(test)]
thread_local! {
    pub(crate) static PROXY_TABLE_SCANS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub(crate) static DRAIN_TIMEOUT_SCANS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

impl ProxyTable<'_> {
    pub fn scope(&self) -> Option<ProxyScope> {
        // '@' and '/' cannot occur in a canonical authority. An independent
        // listener's default routes also need a partition of their own.
        let listener = self.routing.key();
        let Some((_, site)) = self.site else {
            return listener.map(|key| (format!("@{key}"), None));
        };
        let primary = site.server_names.first()?;
        let (host, port) = if primary == "*" {
            (primary.clone(), None)
        } else {
            let authority = parse_authority(primary).ok()?;
            (authority.host, authority.port)
        };
        let host = match listener {
            Some(key) => format!("@{key}/{host}"),
            None => host,
        };
        Some((host, port))
    }
}

/// Optional certificate for the exact DNS aliases of one virtual host.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SiteTlsConfig {
    pub certificate: String,
    pub private_key: String,
}

/// Backend selection for a named or inline upstream group.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProxyBalance {
    /// Smooth weighted round robin.
    #[default]
    RoundRobin,
    /// Lowest number of active exchanges relative to weight.
    LeastConn,
    /// Stable assignment by URI, path, request header or cookie.
    ConsistentHash,
    /// Stable assignment by the effective client IP address.
    IpHash,
    /// Issue a routing cookie and prefer the indicated backend.
    Sticky,
}

impl ProxyBalance {
    pub(crate) const DEFAULT_HASH_KEY: &'static str = "uri";
    pub(crate) const DEFAULT_STICKY_COOKIE: &'static str = "MAIA_ROUTE";

    pub(crate) fn validate(
        self,
        hash_key: Option<&str>,
        sticky_cookie: Option<&str>,
    ) -> Result<(), String> {
        let valid_name = |name: &str| name.len() <= 128 && is_token(name);
        if let Some(key) = hash_key {
            if self != Self::ConsistentHash {
                return Err("hash_key requires consistent_hash".into());
            }
            if !matches!(key, "uri" | "path")
                && !key.strip_prefix("header:").is_some_and(valid_name)
                && !key.strip_prefix("cookie:").is_some_and(valid_name)
            {
                return Err(
                    "hash_key requires uri, path, header:NAME or cookie:NAME with an HTTP token of at most 128 bytes".into(),
                );
            }
        }
        if let Some(name) = sticky_cookie {
            if self != Self::Sticky {
                return Err("sticky_cookie requires sticky".into());
            }
            if !valid_name(name) {
                return Err("sticky_cookie requires an HTTP token of at most 128 bytes".into());
            }
            let lower = name.to_ascii_lowercase();
            if lower.starts_with("__host-") || lower.starts_with("__secure-") {
                return Err("sticky_cookie cannot use a __Host- or __Secure- prefix".into());
            }
        }
        Ok(())
    }
}

/// A weighted set of origins with common scheduling, TLS and health policies.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UpstreamConfig {
    /// Connection policy shared by all routes and probes using this group.
    #[serde(default)]
    pub send_proxy_protocol: SendProxyProtocol,
    pub backends: Vec<crate::ProxyBackend>,
    #[serde(default)]
    pub balance: ProxyBalance,
    /// For consistent_hash, one of uri (default), path, header:NAME or cookie:NAME.
    pub hash_key: Option<String>,
    /// Name of the routing cookie for sticky, default MAIA_ROUTE.
    pub sticky_cookie: Option<String>,
    /// Shared by every route referencing this group within the worker.
    #[serde(default = "default_group_limit")]
    pub max_in_flight: usize,
    pub tls: Option<crate::ProxyTlsConfig>,
    pub health: Option<crate::ProxyHealthConfig>,
}

pub(crate) fn default_group_limit() -> usize {
    512
}

pub(crate) fn validate_proxy_limit(name: &str, limit: usize) -> Result<(), String> {
    if !(1..=65536).contains(&limit) {
        return Err(format!("{name} must be between 1 and 65536"));
    }
    Ok(())
}

fn validate_upstream_name(name: &str) -> Result<(), String> {
    if !(1..=64).contains(&name.len())
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        return Err(
            "upstream name must contain 1 to 64 ASCII letters, digits, '.', '_' or '-'".into(),
        );
    }
    Ok(())
}

/// Content codings for a single route. Each source of encoded bytes is opt-in.
#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct CompressionConfig {
    /// Dynamically encode eligible responses with gzip.
    pub gzip: bool,
    /// Dynamically encode eligible responses with Brotli.
    pub brotli: bool,
    /// Negotiate .br and .gz siblings of static files independently of the encoders.
    pub precompressed: bool,
    /// Skip dynamic compression below this many bytes when the length is known.
    pub min_length: usize,
}

impl Default for CompressionConfig {
    fn default() -> Self {
        Self {
            gzip: false,
            brotli: false,
            precompressed: false,
            min_length: 1024,
        }
    }
}

impl CompressionConfig {
    pub(crate) fn enabled(self) -> bool {
        self.gzip || self.brotli || self.precompressed
    }
}

/// Response cache limits for one GET route in one worker.
#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct CacheConfig {
    /// Maximum freshness lifetime in seconds.
    pub ttl_secs: u64,
    pub max_entries: usize,
    pub max_bytes: usize,
    /// Maximum response body size eligible for storage.
    pub max_object_bytes: usize,
    /// Collapse concurrent GET misses across workers sharing a cache namespace.
    pub coalesce: bool,
    pub coalesce_timeout_ms: u64,
    /// Stale windows after freshness expires. Zero disables each policy.
    pub stale_if_error_secs: u64,
    pub stale_while_revalidate_secs: u64,
    /// Allow PURGE only from a loopback client over a loopback connection.
    pub purge: bool,
    /// Dedicated second-level cache directory, outside the served tree.
    pub disk_path: Option<std::path::PathBuf>,
    pub disk_max_bytes: u64,
}

impl Default for CacheConfig {
    fn default() -> Self {
        Self {
            ttl_secs: 60,
            max_entries: 1024,
            max_bytes: 8 * 1024 * 1024,
            max_object_bytes: MAX_RESPONSE_BODY_BYTES,
            coalesce: false,
            coalesce_timeout_ms: 1000,
            stale_if_error_secs: 0,
            stale_while_revalidate_secs: 0,
            purge: false,
            disk_path: None,
            disk_max_bytes: 256 * 1024 * 1024,
        }
    }
}

impl CacheConfig {
    pub(crate) fn validate(&self) -> Result<(), String> {
        if !(1..=604_800).contains(&self.ttl_secs) {
            return Err("cache.ttl_secs must be between 1 and 604800".into());
        }
        if !(1..=65_536).contains(&self.max_entries) {
            return Err("cache.max_entries must be between 1 and 65536".into());
        }
        if self.max_bytes == 0 || self.max_bytes > isize::MAX as usize {
            return Err("cache.max_bytes must be between 1 and isize::MAX".into());
        }
        if !(1..=MAX_CACHE_OBJECT_BYTES).contains(&self.max_object_bytes) {
            return Err(format!(
                "cache.max_object_bytes must be between 1 and {MAX_CACHE_OBJECT_BYTES}"
            ));
        }
        if !(1..=86_400_000).contains(&self.coalesce_timeout_ms) {
            return Err("cache.coalesce_timeout_ms must be between 1 and 86400000".into());
        }
        if self
            .stale_if_error_secs
            .max(self.stale_while_revalidate_secs)
            > 604_800
        {
            return Err("cache stale windows must not exceed 604800 seconds".into());
        }
        if self
            .disk_path
            .as_ref()
            .is_some_and(|path| path.as_os_str().is_empty())
        {
            return Err("cache.disk_path must not be empty".into());
        }
        if self.disk_max_bytes == 0 {
            return Err("cache.disk_max_bytes must be positive".into());
        }
        if self.max_object_bytes > self.max_bytes {
            return Err("cache.max_object_bytes must not exceed cache.max_bytes".into());
        }
        Ok(())
    }
}

/// A PROXY header is sent exactly once on a fresh upstream TCP connection.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Hash, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SendProxyProtocol {
    #[default]
    Off,
    /// Match the incoming PROXY version, defaulting to v2 for direct clients.
    Auto,
    V1,
    V2,
}

/// Upstream HTTP protocol, independent of the listener.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ProxyHttpVersion {
    #[default]
    V1,
    V2,
    V3,
}

/// WebSocket handshake protocol, selected separately for upgraded requests.
pub use ProxyHttpVersion as WebSocketUpstream;

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RouteConfig {
    pub match_type: MatchType,
    pub path: String,
    pub method: String,
    /// Enable WebSocket Upgrade or extended CONNECT. Proxy routes relay to their
    /// configured upstream. Standalone routes echo messages locally.
    pub websocket: bool,
    /// Defaults to HTTP/1.1 Upgrade. v2 and v3 require extended CONNECT.
    pub websocket_upstream_version: Option<WebSocketUpstream>,
    /// Omit to disable caching for this route.
    #[serde(deserialize_with = "deserialize_table")]
    pub cache: Option<CacheConfig>,
    /// Negotiate response codings for this route.
    #[serde(deserialize_with = "deserialize_table")]
    pub compression: Option<CompressionConfig>,
    /// Serve the normalized path under this directory instead of an inline body.
    pub static_root: Option<std::path::PathBuf>,
    /// FastCGI Responder over host:port or unix:/absolute/path.
    pub fastcgi_pass: Option<String>,
    /// Fixed absolute filename on the application host (required by PHP-FPM).
    pub fastcgi_script: Option<String>,
    /// Proxy origin, e.g. `localhost:9000` or `https://api.example.org`.
    pub proxy_pass: Option<String>,
    /// A weighted group of origins instead of a single proxy_pass.
    pub proxy_backends: Option<Vec<crate::ProxyBackend>>,
    /// Inline group policy. Named groups provide their own policy.
    pub proxy_balance: Option<ProxyBalance>,
    pub proxy_hash_key: Option<String>,
    pub proxy_sticky_cookie: Option<String>,
    /// Case-sensitive reference to a group in HttpConfig::upstreams.
    pub proxy_upstream: Option<String>,
    /// Ordinary requests use HTTP/1.1 unless v2 or v3 is selected.
    pub proxy_http_version: Option<ProxyHttpVersion>,
    /// Inline proxy groups only. A named group owns this setting even when off.
    pub send_proxy_protocol: Option<SendProxyProtocol>,
    /// Total setup budget for resolution, connection, handshakes and retries.
    pub proxy_connect_timeout_ms: Option<u64>,
    /// Override the module's response head and body read timeouts.
    pub proxy_response_timeout_ms: Option<u64>,
    /// Exact HTTP Host or :authority, independent of the dial target and SNI.
    pub proxy_host: Option<String>,
    /// Replace all matching incoming fields, or insert a missing field.
    pub proxy_set_headers: BTreeMap<String, String>,
    /// Append an additional field after the forwarded request headers.
    pub proxy_add_headers: BTreeMap<String, String>,
    /// Omit all matching incoming fields.
    pub proxy_remove_headers: Vec<String>,
    /// Per-worker group limit for proxy_pass or proxy_backends.
    pub proxy_max_in_flight: Option<usize>,
    /// Passive health policy and optional active GET checks.
    pub proxy_health: Option<crate::ProxyHealthConfig>,
    /// Override the TLS defaults for HTTPS or enable TLS for a bare host:port.
    pub proxy_tls: Option<crate::ProxyTlsConfig>,
    pub status: u16,
    pub body: String,
    pub headers: BTreeMap<String, String>,
    /// Replace all matching response fields, or insert a missing field.
    pub response_set_headers: BTreeMap<String, String>,
    /// Append a separate field to the response sent to the client.
    pub response_add_headers: BTreeMap<String, String>,
    /// Remove every instance of each named response field.
    pub response_remove_headers: Vec<String>,
}

impl Default for RouteConfig {
    fn default() -> Self {
        Self {
            match_type: MatchType::Exact,
            path: "/".into(),
            method: "GET".into(),
            websocket: false,
            websocket_upstream_version: None,
            cache: None,
            compression: None,
            static_root: None,
            fastcgi_pass: None,
            fastcgi_script: None,
            proxy_pass: None,
            proxy_backends: None,
            proxy_balance: None,
            proxy_hash_key: None,
            proxy_sticky_cookie: None,
            proxy_upstream: None,
            proxy_http_version: None,
            send_proxy_protocol: None,
            proxy_connect_timeout_ms: None,
            proxy_response_timeout_ms: None,
            proxy_host: None,
            proxy_set_headers: BTreeMap::new(),
            proxy_add_headers: BTreeMap::new(),
            proxy_remove_headers: Vec::new(),
            proxy_max_in_flight: None,
            proxy_health: None,
            proxy_tls: None,
            status: 200,
            body: String::new(),
            headers: BTreeMap::new(),
            response_set_headers: BTreeMap::new(),
            response_add_headers: BTreeMap::new(),
            response_remove_headers: Vec::new(),
        }
    }
}

// Serde also accepts positional struct fields. In particular, cache = []
// would silently enable all defaults, so require an explicit TOML table.
fn deserialize_table<'de, D: Deserializer<'de>, T: serde::de::DeserializeOwned>(
    d: D,
) -> Result<Option<T>, D::Error> {
    toml::Table::deserialize(d)?
        .try_into()
        .map(Some)
        .map_err(D::Error::custom)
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

fn websocket_address(address: &str) -> bool {
    address.split_once("://").is_some_and(|(scheme, _)| {
        scheme.eq_ignore_ascii_case("ws") || scheme.eq_ignore_ascii_case("wss")
    })
}

impl HttpConfig {
    /// Resolve a per-client exception, falling back to the default IP quota.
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

    pub fn effective_proxy_response_timeout_ms(&self) -> u64 {
        self.proxy_response_timeout_ms
            .unwrap_or(self.idle_timeout_ms)
    }

    /// A draining HTTP/3 connection can still serve any admitted route.
    pub(crate) fn max_proxy_response_timeout_ms(&self) -> u64 {
        #[cfg(test)]
        DRAIN_TIMEOUT_SCANS.set(DRAIN_TIMEOUT_SCANS.get() + 1);
        self.all_routes()
            .filter_map(|route| route.proxy_response_timeout_ms)
            .fold(self.effective_proxy_response_timeout_ms(), u64::max)
    }

    fn from_section(mut value: toml::Value) -> Result<Self, String> {
        if value.get("versions").is_some() && value.get("version").is_some() {
            return Err("HTTP version and versions are mutually exclusive".into());
        }
        let inline = listeners::take_inline_listen(&mut value)?;
        let mut config = Self::deserialize(value)
            .map_err(|error| format!("invalid HTTP configuration: {error}"))?;
        config.listeners.splice(..0, inline);
        Ok(config)
    }

    /// Deserialize and validate a module TOML table without performing I/O.
    pub fn parse(value: Option<&toml::Value>) -> Result<Self, String> {
        let config = match value {
            Some(value) => Self::from_section(value.clone())?,
            None => Self::default(),
        };
        config.validate()?;
        Ok(config)
    }

    // Validate and count all definitions first. Shared memory planning and
    // worker startup only need published routes. Named module upstreams can
    // still be referenced by any listener, even when none inherit routes.
    pub(crate) fn parse_for_runtime(value: Option<&toml::Value>) -> Result<Self, String> {
        let mut config = Self::parse(value)?;
        if !config.uses_default_routing() {
            config.routes = Vec::new();
            config.sites = Vec::new();
        }
        Ok(config)
    }

    pub(crate) fn all_routes(&self) -> impl Iterator<Item = &RouteConfig> {
        self.routing_scopes().flat_map(|scope| {
            scope
                .routes
                .iter()
                .chain(scope.sites.iter().flat_map(|site| &site.routes))
        })
    }

    // Standalone handlers without a listener matcher use all configured routes.
    // Worker sessions advertise and validate CONNECT from their bound matcher.
    #[doc(hidden)]
    pub fn has_websocket_routes(&self) -> bool {
        self.websocket_routes_compiled || self.all_routes().any(|route| route.websocket)
    }

    /// Identify a borrowed route supplied to Router::with_handler_factory.
    /// A detached route does not belong to a site. Only used during startup.
    pub fn site_for_route(&self, route: &RouteConfig) -> Option<&SiteConfig> {
        self.routing_scopes()
            .flat_map(|scope| scope.sites)
            .find(|site| route.belongs_to(&site.routes))
    }

    pub(crate) fn proxy_tables(&self) -> impl Iterator<Item = ProxyTable<'_>> {
        #[cfg(test)]
        PROXY_TABLE_SCANS.set(PROXY_TABLE_SCANS.get() + 1);
        self.routing_scopes().flat_map(|routing| {
            let default = ProxyTable {
                routing,
                site: None,
                routes: routing.routes,
            };
            std::iter::once(default).chain(routing.sites.iter().enumerate().map(
                move |(index, site)| ProxyTable {
                    routing,
                    site: Some((index, site)),
                    routes: &site.routes,
                },
            ))
        })
    }

    // Global references intentionally share a single handler. A site's own
    // groups take precedence and are keyed independently of site order.
    pub(crate) fn resolve_upstream<'a>(
        &'a self,
        table: &ProxyTable<'a>,
        name: &str,
    ) -> Option<ResolvedUpstream<'a>> {
        if let Some((_, site)) = table.site {
            if let Some(group) = site.upstreams.get(name) {
                let scope = table.scope()?;
                return Some(ResolvedUpstream {
                    key: format!("site {scope:?}/{name}"),
                    group,
                    scope: Some(scope),
                });
            }
        }
        self.upstreams.get(name).map(|group| ResolvedUpstream {
            key: name.into(),
            group,
            scope: None,
        })
    }

    // Compute one protocol for each shared health schedule. TLS preflight
    // retains unpublished tables to check files, but their references must
    // not activate groups or alter the protocol used by published routes.
    pub(crate) fn referenced_upstreams(
        &self,
    ) -> BTreeMap<String, (&UpstreamConfig, ProxyHttpVersion)> {
        let mut used = BTreeMap::new();
        let defaults = self.uses_default_routing();
        for table in self.proxy_tables() {
            if !defaults && table.routing.listener.is_none() {
                continue;
            }
            for route in table.routes {
                let Some(name) = &route.proxy_upstream else {
                    continue;
                };
                // A standalone factory can be created before validation.
                // RouteHandlers::build reports unresolved names to its caller.
                let Some(resolved) = self.resolve_upstream(&table, name) else {
                    continue;
                };
                let version = route.proxy_http_version.unwrap_or_default();
                let (_, highest) = used
                    .entry(resolved.key)
                    .or_insert((resolved.group, version));
                *highest = (*highest).max(version);
            }
        }
        used
    }

    pub fn validate(&self) -> Result<(), String> {
        self.validate_listeners()?;
        if !(1..=MAX_CONCURRENT_BIDI_STREAMS as u32).contains(&self.max_concurrent_streams) {
            return Err(format!(
                "HTTP max_concurrent_streams must be between 1 and {MAX_CONCURRENT_BIDI_STREAMS}"
            ));
        }
        if let Some(count) = self.http3_receive_queues {
            aeg_maia::module::QuicReceiveQueues::AtLeast(count)
                .validate()
                .map_err(|e| format!("HTTP http3_receive_queues {e}"))?;
        }
        if self.http3_qpack_blocked_streams > 16 {
            return Err("HTTP http3_qpack_blocked_streams must not exceed 16".into());
        }
        for (name, rate) in [
            ("max_frames_per_sec", self.max_frames_per_sec),
            (
                "max_control_frames_per_sec",
                self.max_control_frames_per_sec,
            ),
            ("max_streams_per_sec", self.max_streams_per_sec),
            ("max_resets_per_sec", self.max_resets_per_sec),
            ("max_hpack_bytes_per_sec", self.max_hpack_bytes_per_sec),
            ("max_qpack_bytes_per_sec", self.max_qpack_bytes_per_sec),
        ] {
            if rate == 0 {
                return Err(format!("HTTP {name} must be positive"));
            }
        }
        if !(1..=65536).contains(&self.max_connections) {
            return Err("HTTP max_connections must be between 1 and 65536".into());
        }
        validate_proxy_limit("HTTP proxy_max_in_flight", self.proxy_max_in_flight)?;
        if self.proxy_pool_max_idle > 1024 {
            return Err("HTTP proxy_pool_max_idle must not exceed 1024".into());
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
        if self
            .routing_scopes()
            .map(|scope| scope.sites.len())
            .sum::<usize>()
            > MAX_SITES
        {
            return Err(format!(
                "HTTP sites must not contain more than {MAX_SITES} entries"
            ));
        }
        for scope in self.routing_scopes() {
            if scope.sites.iter().any(|s| s.server_names.len() > 256) {
                return Err("HTTP sites accept at most 256 server_names per site".into());
            }
            crate::router::SiteIndex::new(scope)?;
        }
        for tls in self.effective_tls()? {
            tls.validate_structure()?;
        }
        if !(128..=65536).contains(&self.max_header_bytes) {
            return Err("HTTP max_header_bytes must be between 128 and 65536".into());
        }
        if self.supports("v2") {
            let minimum = crate::v2::minimum_buffer_bytes(self);
            if self.max_buffer_bytes < minimum {
                return Err(format!(
                    "HTTP v2 max_buffer_bytes must be at least {minimum} for one connection and response"
                ));
            }
        }
        for (name, value) in [
            ("idle_timeout_ms", self.idle_timeout_ms),
            (
                "proxy_response_timeout_ms",
                self.effective_proxy_response_timeout_ms(),
            ),
            (
                "proxy_pool_idle_timeout_ms",
                self.proxy_pool_idle_timeout_ms,
            ),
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
        for host in &self.allowed_hosts {
            if host != "*" {
                parse_authority(host).map_err(|error| {
                    format!("HTTP allowed_hosts contains invalid authority {host:?}: {error}")
                })?;
            }
        }
        if self.upstreams.len()
            + self
                .routing_scopes()
                .flat_map(|scope| scope.sites)
                .map(|s| s.upstreams.len())
                .sum::<usize>()
            > MAX_UPSTREAMS
        {
            return Err(format!(
                "HTTP upstreams must not contain more than {MAX_UPSTREAMS} entries"
            ));
        }
        if self.all_routes().count() > MAX_ROUTES {
            return Err(format!(
                "HTTP routes must not contain more than {MAX_ROUTES} entries"
            ));
        }
        Self::validate_upstreams(&self.upstreams)?;
        for scope in self.routing_scopes() {
            let multiplexed = scope.multiplexed_version(self);
            let prefix = scope.prefix();
            self.validate_routes(scope.routes, None, multiplexed)
                .map_err(|e| {
                    if prefix.is_empty() {
                        e
                    } else {
                        format!("HTTP {}: {e}", prefix.trim_end_matches('.'))
                    }
                })?;
            for (index, site) in scope.sites.iter().enumerate() {
                self.validate_routes(&site.routes, Some(site), multiplexed)
                    .map_err(|e| format!("HTTP {prefix}sites[{index}]: {e}"))?;
            }
        }
        Ok(())
    }

    fn validate_upstreams(upstreams: &BTreeMap<String, UpstreamConfig>) -> Result<(), String> {
        for (name, group) in upstreams {
            if group.send_proxy_protocol != SendProxyProtocol::Off
                && group
                    .backends
                    .iter()
                    .any(|node| node.address.starts_with("unix:/"))
            {
                return Err(format!(
                    "HTTP upstreams[{name:?}]: send_proxy_protocol requires TCP backends"
                ));
            }
            validate_upstream_name(name)
                .and_then(|()| {
                    group
                        .balance
                        .validate(group.hash_key.as_deref(), group.sticky_cookie.as_deref())
                })
                .and_then(|()| crate::ReverseProxyHandler::validate_group(group))
                .map_err(|error| format!("HTTP upstreams[{name:?}]: {error}"))?;
        }
        Ok(())
    }

    fn validate_routes(
        &self,
        entries: &[RouteConfig],
        site: Option<&SiteConfig>,
        multiplexed: Option<u8>,
    ) -> Result<(), String> {
        if let Some(site) = site {
            Self::validate_upstreams(&site.upstreams)?;
        }
        let mut routes = BTreeSet::new();
        let mut methods_per_path: BTreeMap<(MatchType, &str), usize> = BTreeMap::new();
        for (index, route) in entries.iter().enumerate() {
            route
                .validate()
                .map_err(|error| format!("HTTP routes[{index}]: {error}"))?;
            if let Some(version) = multiplexed {
                for (name, value) in &route.headers {
                    if !valid_h2_h3_field(name, value) {
                        return Err(format!(
                            "HTTP routes[{index}]: invalid HTTP/{version} response header {name:?}"
                        ));
                    }
                }
            }
            if let Some(name) = &route.proxy_upstream {
                let group = site
                    .and_then(|s| s.upstreams.get(name))
                    .or_else(|| self.upstreams.get(name))
                    .ok_or_else(|| {
                        format!(
                            "HTTP routes[{index}]: proxy_upstream references unknown group {name:?}"
                        )
                    })?;
                if group.balance == ProxyBalance::Sticky {
                    route
                        .validate_sticky_response_headers(group.sticky_cookie.as_deref())
                        .map_err(|error| format!("HTTP routes[{index}]: {error}"))?;
                }
                if route.requires_quic() {
                    if group.send_proxy_protocol != SendProxyProtocol::Off {
                        return Err(format!(
                            "HTTP routes[{index}]: send_proxy_protocol requires TCP upstreams"
                        ));
                    }
                    crate::ReverseProxyHandler::validate_quic_group(group)
                        .map_err(|error| format!("HTTP routes[{index}]: {error}"))?;
                }
                if !route.websocket
                    && group
                        .backends
                        .iter()
                        .any(|node| websocket_address(&node.address))
                {
                    return Err(format!(
                        "HTTP routes[{index}]: ws and wss upstreams require websocket = true"
                    ));
                }
            }
            let purge = route.cache.as_ref().is_some_and(|cache| cache.purge);
            if purge && !routes.insert((route.match_type, "PURGE", &route.path)) {
                return Err("cache.purge conflicts with an explicit PURGE route".into());
            }
            if !routes.insert((route.match_type, route.method.as_str(), &route.path)) {
                return Err(format!(
                    "HTTP routes contains duplicate {:?} {} {}",
                    route.match_type, route.method, route.path
                ));
            }
            let methods = methods_per_path
                .entry((route.match_type, route.path.as_str()))
                .or_default();
            *methods += 1 + usize::from(purge);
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
    pub(crate) fn has_proxy_overrides(&self) -> bool {
        self.proxy_connect_timeout_ms.is_some()
            || self.proxy_response_timeout_ms.is_some()
            || self.proxy_host.is_some()
            || !self.proxy_set_headers.is_empty()
            || !self.proxy_add_headers.is_empty()
            || !self.proxy_remove_headers.is_empty()
    }

    pub(crate) fn validate_proxy_timeouts_and_host(&self) -> Result<(), String> {
        for (name, value) in [
            ("proxy_connect_timeout_ms", self.proxy_connect_timeout_ms),
            ("proxy_response_timeout_ms", self.proxy_response_timeout_ms),
        ] {
            if value.is_some_and(|ms| !(1..=86_400_000).contains(&ms)) {
                return Err(format!("{name} must be between 1 and 86400000"));
            }
        }
        if let Some(host) = &self.proxy_host {
            parse_authority(host).map_err(|error| format!("proxy_host: {error}"))?;
            // Bound the original spelling too (a decimal port may have leading zeros).
            if host.len() > 260 {
                return Err("proxy_host must not exceed 260 bytes".into());
            }
        }
        Ok(())
    }

    pub(crate) fn requires_quic(&self) -> bool {
        self.proxy_http_version == Some(ProxyHttpVersion::V3)
            || self.websocket_upstream_version == Some(WebSocketUpstream::V3)
    }

    // Structurally identical routes can belong to different sites.
    pub(crate) fn belongs_to(&self, routes: &[Self]) -> bool {
        routes.as_ptr_range().contains(&std::ptr::from_ref(self))
    }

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
        if let Some(cache) = &self.cache {
            if self.method != "GET" {
                return Err("cache requires a GET route".into());
            }
            cache.validate()?;
        }
        if let Some(compression) = self.compression {
            if self.websocket {
                return Err("compression is incompatible with websocket routes".into());
            }
            if compression.precompressed && self.static_root.is_none() {
                return Err("compression.precompressed requires static_root".into());
            }
        }
        let inline_proxy = self.proxy_pass.is_some() || self.proxy_backends.is_some();
        if self.proxy_upstream.is_some() && self.send_proxy_protocol.is_some() {
            return Err("configure send_proxy_protocol on the named upstream group".into());
        }
        if self.send_proxy_protocol.unwrap_or_default() != SendProxyProtocol::Off {
            if !inline_proxy {
                return Err("send_proxy_protocol requires proxy_pass or proxy_backends".into());
            }
            if self.requires_quic()
                || self
                    .proxy_pass
                    .as_deref()
                    .is_some_and(|s| s.starts_with("unix:/"))
                || self
                    .proxy_backends
                    .iter()
                    .flatten()
                    .any(|node| node.address.starts_with("unix:/"))
            {
                return Err("send_proxy_protocol requires TCP upstreams".into());
            }
        }
        if self.has_proxy_overrides() {
            if !inline_proxy && self.proxy_upstream.is_none() {
                return Err("proxy timeouts, proxy_host and request header rules require proxy_pass, proxy_backends or proxy_upstream".into());
            }
            self.validate_proxy_timeouts_and_host()?;
            crate::reverse_proxy::validate_proxy_headers(self)?;
        }
        if let Some(address) = &self.fastcgi_pass {
            if inline_proxy
                || self.proxy_upstream.is_some()
                || self.websocket
                || self.static_root.is_some()
                || self.status != 200
                || !self.body.is_empty()
                || !self.headers.is_empty()
            {
                return Err("fastcgi_pass cannot be combined with another content handler".into());
            }
            if self.method == "CONNECT" {
                return Err("fastcgi_pass does not support CONNECT tunnels".into());
            }
            crate::FastCgiHandler::new(address, self.fastcgi_script.as_deref())?;
        } else if self.fastcgi_script.is_some() {
            return Err("fastcgi_script requires fastcgi_pass".into());
        }
        if self.proxy_http_version.is_some() && !inline_proxy && self.proxy_upstream.is_none() {
            return Err("proxy_http_version requires a proxy route".into());
        }
        if self.websocket_upstream_version.is_some()
            && (!self.websocket || (!inline_proxy && self.proxy_upstream.is_none()))
        {
            return Err("websocket_upstream_version requires a WebSocket proxy route".into());
        }
        if !self.websocket
            && (self.proxy_pass.as_deref().is_some_and(websocket_address)
                || self
                    .proxy_backends
                    .iter()
                    .flatten()
                    .any(|node| websocket_address(&node.address)))
        {
            return Err("ws and wss upstreams require websocket = true".into());
        }
        if self.websocket
            && (self.method != "GET"
                || self.cache.is_some()
                || self.static_root.is_some()
                || self.status != 200
                || !self.body.is_empty()
                || !self.headers.is_empty())
        {
            return Err(
                "websocket requires a GET route without a cache, files or configured response"
                    .into(),
            );
        }
        if self.proxy_max_in_flight.is_some() && !inline_proxy {
            return Err("proxy_max_in_flight requires proxy_pass or proxy_backends".into());
        }
        if self.proxy_backends.is_none()
            && (self.proxy_balance.is_some()
                || self.proxy_hash_key.is_some()
                || self.proxy_sticky_cookie.is_some())
        {
            return Err(
                "proxy_balance, proxy_hash_key and proxy_sticky_cookie require proxy_backends"
                    .into(),
            );
        }
        self.proxy_balance
            .unwrap_or_default()
            .validate(
                self.proxy_hash_key.as_deref(),
                self.proxy_sticky_cookie.as_deref(),
            )
            .map_err(|error| format!("proxy_{error}"))?;
        if self.proxy_balance == Some(ProxyBalance::Sticky) {
            self.validate_sticky_response_headers(self.proxy_sticky_cookie.as_deref())?;
        }
        if inline_proxy || self.proxy_upstream.is_some() {
            if let Some(name) = &self.proxy_upstream {
                validate_upstream_name(name).map_err(|error| format!("proxy_upstream: {error}"))?;
                if inline_proxy || self.proxy_tls.is_some() || self.proxy_health.is_some() {
                    return Err(
                        "proxy_upstream cannot be combined with proxy_pass, proxy_backends, proxy_tls or proxy_health".into()
                    );
                }
            } else {
                crate::ReverseProxyHandler::validate_route(self)?;
            }
            if self.static_root.is_some()
                || self.status != 200
                || !self.body.is_empty()
                || !self.headers.is_empty()
            {
                return Err(
                    "proxy routes cannot be combined with static_root or a configured response"
                        .into(),
                );
            }
            if self.method == "CONNECT" {
                return Err("proxy routes do not support CONNECT tunnels".into());
            }
        } else if self.proxy_tls.is_some() || self.proxy_health.is_some() {
            return Err("proxy_tls and proxy_health require proxy_pass or proxy_backends".into());
        }
        if let Some(root) = &self.static_root {
            if root.as_os_str().is_empty() || root.as_os_str().as_encoded_bytes().contains(&0) {
                return Err("HTTP static_root requires a nonempty directory path".into());
            }
            if !cfg!(any(unix, windows)) {
                return Err("HTTP static_root requires Unix or Windows".into());
            }
            if !matches!(self.method.as_str(), "GET" | "HEAD") {
                return Err("static_root requires GET or HEAD".into());
            }
            if self.status != 200 || !self.body.is_empty() {
                return Err("static_root cannot be combined with a custom status or body".into());
            }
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
        let (max_headers, max_bytes) =
            response_limits(self.compression.is_some_and(CompressionConfig::enabled));
        let reserved = MAX_HEADERS - max_headers;
        let reserved_bytes = MAX_RESPONSE_HEADER_BYTES - max_bytes;
        if self.headers.len() > max_headers {
            return Err(format!(
                "headers must not contain more than {max_headers} entries ({reserved} headers reserved for generated fields)"
            ));
        }
        let mut header_bytes = 0usize;
        let mut names = BTreeSet::new();
        for (name, value) in &self.headers {
            if !is_token(name) {
                return Err(format!("invalid header name {name:?}"));
            }
            let lower = name.to_ascii_lowercase();
            if self.static_root.is_some()
                && matches!(
                    lower.as_str(),
                    "accept-ranges" | "content-range" | "etag" | "last-modified"
                )
            {
                return Err(format!("header {name:?} is managed by static_root"));
            }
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
            if header_bytes > max_bytes {
                return Err(format!(
                    "headers must not exceed {max_bytes} serialized bytes ({reserved_bytes} bytes reserved for generated fields)"
                ));
            }
        }
        // Content-Type is already reserved by the transport. Each file
        // route also needs nosniff and room for all four range/validator fields.
        if self.static_root.is_some() {
            let custom = names.len()
                - usize::from(names.contains("content-type"))
                - usize::from(names.contains("x-content-type-options"));
            let max_custom = max_headers - 5;
            if custom > max_custom {
                return Err(format!(
                    "static_root permits at most {max_custom} headers besides Content-Type and X-Content-Type-Options"
                ));
            }
        }
        crate::response::HeaderRules::compile(self)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MAX_ROUTE_HEADER_BYTES: usize =
        MAX_RESPONSE_HEADER_BYTES - RESERVED_RESPONSE_HEADER_BYTES;

    fn parse(text: &str) -> Result<HttpConfig, String> {
        HttpConfig::parse(Some(&text.parse::<toml::Value>().unwrap()))
    }

    #[test]
    fn fastcgi_has_a_distinct_transport_and_fixed_script() {
        let base = "[[routes]]\nfastcgi_pass = '127.0.0.1:9000'\n";
        let php = format!("{base}fastcgi_script = '/srv/app/index.php'\n");
        for valid in [
            base,
            &php,
            "[[routes]]\nfastcgi_pass = '[::1]:9000'",
            "[[sites]]\nserver_names = ['app.test']\n[[sites.routes]]\nfastcgi_pass = 'fpm.local:9000'",
        ] {
            let cfg = parse(valid).unwrap();
            let route = cfg.all_routes().next().unwrap();
            let app = route.build_handler().unwrap();
            let ctx = crate::HttpContext::new(
                crate::v1::parser::parse_request(
                    b"GET / HTTP/1.1\r\nHost: app.test\r\n\r\n",
                    crate::v1::parser::ParseLimits {
                        max_header_bytes: 1024,
                        max_body_bytes: 0,
                    },
                )
                .unwrap()
                .unwrap()
                .request,
                "id".into(),
            );
            assert!(matches!(app.respond(&ctx), crate::Reply::Pending(_)));
        }
        for extra in [
            "proxy_pass = 'localhost:80'",
            "proxy_backends = [{address = 'localhost:80'}]",
            "proxy_http_version = 'v2'",
            "proxy_tls = {}",
            "static_root = '/srv'",
            "headers = { foo = 'bar' }",
            "websocket = true",
            "body = 'oops'",
            "method = 'CONNECT'",
            "fastcgi_script = 'index.php'",
            "fastcgi_script = '/srv/'",
        ] {
            assert!(parse(&format!("{base}{extra}")).is_err(), "{extra}");
        }
        for invalid in [
            "fastcgi_script = '/srv/app/index.php'",
            "fastcgi_pass = 'http://localhost:9000'",
            "fastcgi_pass = 'unix:relative.sock'",
            "fastcgi_pass = '127.0.0.1:0'",
        ] {
            assert!(
                parse(&format!("[[routes]]\n{invalid}")).is_err(),
                "{invalid}"
            );
        }
    }

    #[test]
    fn websocket_requires_a_get_route() {
        let route = "[[routes]]\npath = '/ws'\nwebsocket = true\n";
        assert!(parse(route).unwrap().routes[0].websocket);
        assert!(parse(&format!("version = 'v2'\n{route}")).unwrap().routes[0].websocket);
        for option in [
            "method = 'POST'",
            "cache = {}",
            "static_root = '.'",
            "proxy_pass = 'ws://localhost:9090/path'",
            "proxy_pass = 'ws://localhost:9090'\nproxy_tls = {}",
            "proxy_pass = 'wss://localhost:9090'\ncache = {}",
            "status = 204",
            "headers = { Foo = 'bar' }",
            "body = 'hello'",
        ] {
            assert!(parse(&format!("{route}{option}")).is_err(), "{option}");
        }
    }

    #[test]
    fn proxy_http_version_validates_targets_and_resolves_site_groups() {
        for (version, target) in [
            ("v1", "proxy_pass='localhost:8000'"),
            ("v2", "proxy_pass='http://localhost'"),
            ("v2", "proxy_pass='https://localhost'"),
            ("v3", "proxy_pass='localhost:8443'\nproxy_tls={}"),
            ("v3", "proxy_backends=[{address='https://localhost'}]"),
            (
                "v3",
                "proxy_upstream='api'\n[upstreams.api]\nbackends=[{address='https://localhost'}]",
            ),
        ] {
            let cfg = parse(&format!(
                "[[routes]]\nproxy_http_version='{version}'\n{target}"
            ))
            .unwrap();
            assert!(cfg.routes[0].proxy_http_version.is_some());
        }
        for invalid in [
            "[[routes]]\nproxy_http_version='v2'",
            "[[routes]]\nproxy_http_version='v4'\nproxy_pass='https://localhost'",
            "[[routes]]\nproxy_http_version='v3'\nproxy_pass='localhost:8000'",
            "[[routes]]\nproxy_http_version='v3'\nproxy_backends=[{address='http://localhost'}]",
            "[upstreams.api]\nbackends=[{address='https://localhost'}]\n[[sites]]\nserver_names=['a.test']\n[sites.upstreams.api]\nbackends=[{address='localhost:8000'}]\n[[sites.routes]]\nproxy_http_version='v3'\nproxy_upstream='api'",
        ] {
            assert!(parse(invalid).is_err(), "{invalid}");
        }
    }

    #[test]
    fn websocket_upstream_protocol_is_explicit_and_validated_across_groups() {
        let route = "[[routes]]\nwebsocket=true\nwebsocket_upstream_version=";
        for (v, endpoint) in [
            ("v1", "proxy_pass='ws://localhost'"),
            ("v2", "proxy_pass='ws://localhost:8000'"),
            ("v2", "proxy_pass='wss://localhost'"),
            ("v3", "proxy_pass='wss://localhost'"),
            ("v3", "proxy_pass='localhost:8443'\nproxy_tls={}"),
            ("v3", "proxy_backends=[{address='https://localhost'}]"),
            (
                "v3",
                "proxy_upstream='a'\n[upstreams.a]\nbackends=[{address='wss://localhost'}]",
            ),
        ] {
            let cfg = parse(&format!("{route}'{v}'\n{endpoint}")).unwrap();
            assert!(cfg.routes[0].websocket_upstream_version.is_some());
        }
        for config in [
            "[[routes]]\nwebsocket_upstream_version='v2'\nproxy_pass='localhost:8000'",
            "[[routes]]\nwebsocket=true\nwebsocket_upstream_version='v2'",
            "[[routes]]\nwebsocket=true\nwebsocket_upstream_version='v4'\nproxy_pass='wss://localhost'",
            "[[routes]]\nwebsocket=true\nwebsocket_upstream_version='v3'\nproxy_pass='ws://localhost'",
            "[[routes]]\nwebsocket=true\nwebsocket_upstream_version='v3'\nproxy_upstream='a'\n[upstreams.a]\nbackends=[{address='localhost:8000'}]",
        ] {
            assert!(parse(config).is_err(), "{config}");
        }
    }

    #[test]
    fn websocket_quic_validation_uses_the_same_group_as_site_routing() {
        let site = r#"
            [[sites]]
            server_names = ["chat.test"]
            [[sites.routes]]
            websocket = true
            websocket_upstream_version = "v3"
            proxy_upstream = "chat"
        "#;
        let group = |scheme: &str| format!("backends = [{{address = '{scheme}://origin.test'}}]");
        for (global, local, valid) in [
            ("ws", Some("wss"), true),
            ("wss", Some("ws"), false),
            ("wss", None, true),
            ("ws", None, false),
        ] {
            let mut text = format!("[upstreams.chat]\n{}{site}", group(global));
            if let Some(local) = local {
                text.push_str(&format!("[sites.upstreams.chat]\n{}", group(local)));
            }
            assert_eq!(parse(&text).is_ok(), valid, "{text}");
        }
    }

    #[test]
    fn websocket_proxy_supports_inline_and_named_groups() {
        for option in [
            "proxy_pass = 'localhost:9090'",
            "proxy_pass = 'http://origin.test'",
            "proxy_pass = 'ws://origin.test'",
            "proxy_pass = 'wss://origin.test'",
            "proxy_backends = [{address='wss://example.test'}, {address='https://other.test'}]",
            "proxy_upstream = 'backend'\n[upstreams.backend]\nbackends = [{address='ws://example.test'}]",
        ] {
            let cfg = parse(&format!("[[routes]]\nwebsocket = true\n{option}")).unwrap();
            assert!(cfg.routes[0].websocket);
        }
        assert!(parse("[[routes]]\nproxy_pass = 'ws://example.test'").is_err());
    }

    #[test]
    fn proxy_route_overrides_accept_inline_named_and_site_proxies_only() {
        let options = r#"
            proxy_connect_timeout_ms = 1
            proxy_response_timeout_ms = 86400000
            proxy_host = "[2001:db8::1]:8443"
            proxy_set_headers = { X-User = "edge" }
            proxy_add_headers = { X-Tag = "new" }
            proxy_remove_headers = ["X-Other"]
        "#;
        for source in [
            "[[routes]]\nproxy_pass = 'localhost:9000'",
            "[[routes]]\nproxy_backends = [{address='localhost:9000'}]",
            "[[sites]]\nserver_names=['edge.test']\n[sites.upstreams.api]\nbackends=[{address='localhost:9000'}]\n[[sites.routes]]\nproxy_upstream='api'",
        ] {
            let config = parse(&format!("{source}\n{options}")).unwrap();
            let mut handlers = config.route_handlers();
            handlers.build(config.all_routes().next().unwrap()).unwrap();
        }
        for option in options.lines().map(str::trim).filter(|s| !s.is_empty()) {
            for other in [
                "",
                "websocket=true",
                "static_root='.'",
                "fastcgi_pass='localhost:9000'",
            ] {
                assert!(
                    parse(&format!("[[routes]]\n{other}\n{option}")).is_err(),
                    "{other}: {option}"
                );
            }
        }
    }

    #[test]
    fn proxy_route_timeouts_and_authority_are_checked_before_startup() {
        let parse_route = |option: &str| {
            parse(&format!(
                "[[routes]]\nproxy_pass='localhost:9000'\n{option}"
            ))
        };
        for timeout in ["proxy_connect_timeout_ms", "proxy_response_timeout_ms"] {
            for ms in [0, 86400001] {
                assert!(parse_route(&format!("{timeout}={ms}")).is_err());
            }
            for ms in [1, 86400000] {
                parse_route(&format!("{timeout}={ms}")).unwrap();
            }
        }
        for host in [
            "",
            "https://a",
            "example.org/dir",
            "name@a",
            "a:0",
            "::1",
            "a\r\nFoo: bar",
            "*",
        ] {
            assert!(
                parse_route(&format!("proxy_host={host:?}")).is_err(),
                "{host:?}"
            );
        }
        for host in [
            "example.test",
            "Api.Example.test:9443",
            "127.0.0.1",
            "[::1]",
        ] {
            parse_route(&format!("proxy_host={host:?}")).unwrap();
        }
    }

    #[test]
    fn proxy_response_timeout_is_bounded_and_independent_of_pool_expiry() {
        assert_eq!(
            parse("idle_timeout_ms = 123")
                .unwrap()
                .effective_proxy_response_timeout_ms(),
            123
        );
        for ms in [1, 86400000] {
            let config = parse(&format!(
                "idle_timeout_ms = 50\nproxy_pool_idle_timeout_ms = 100\nproxy_response_timeout_ms = {ms}"
            )).unwrap();
            assert_eq!(config.effective_proxy_response_timeout_ms(), ms);
            assert_eq!(config.proxy_pool_idle_timeout_ms, 100);
            assert_eq!(config.idle_timeout_ms, 50);
        }
        for ms in [0, 86400001] {
            assert!(parse(&format!("proxy_response_timeout_ms = {ms}")).is_err());
        }
    }

    #[test]
    fn unified_runtime_example_keeps_optional_tables_disabled() {
        use std::path::PathBuf;

        let root = std::env::var_os("AEG_MAIA_TEST_ROOT")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../.."));
        let config = aeg_maia::config::Config::load(root.join("examples/maia.toml")).unwrap();
        let http = HttpConfig::parse(config.modules.get("http")).unwrap();
        let groups: Vec<_> = http.listener_groups().collect();
        assert_eq!(groups.len(), 1);
        assert_eq!(groups[0].addresses, ["127.0.0.1:8080"]);
        assert!(groups[0].tls.is_none());
        assert_eq!(http.allowed_hosts, ["localhost", "127.0.0.1", "[::1]"]);
        assert!(http.keep_alive);
        // The example pins the between-request timeout independently of idle_timeout_ms.
        assert_eq!(http.keep_alive_timeout_ms, Some(15_000));
        assert!(http.access_log);
        assert!(!http.access_log_include_query);
        assert!(http.routes.is_empty());
        let routes = groups[0].routing.routes;
        assert_eq!(routes.len(), 7);
        for (path, mode) in [("/", MatchType::Exact), ("/docs/", MatchType::Prefix)] {
            let route = routes.iter().find(|r| r.path == path).unwrap();
            assert_eq!(route.method, "GET");
            assert_eq!(route.match_type, mode);
            assert_eq!(
                route.static_root.as_deref(),
                Some(std::path::Path::new("html"))
            );
            assert!(route.compression.is_none());
        }
        let health = routes.iter().find(|route| route.path == "/health").unwrap();
        assert_eq!(health.body, "ok\n");
        assert!(http.tls.is_none());
        assert_eq!(config.modules.len(), 1);
    }

    #[test]
    fn defaults_are_bounded_and_listen_is_opt_in() {
        for config in [HttpConfig::parse(None).unwrap(), parse("").unwrap()] {
            assert_eq!(config.version, "v1");
            assert!(config.listen.is_empty());
            assert!(config.tls.is_none());
            assert_eq!(config.allowed_hosts, ["*"]);
            assert!(config.routes.is_empty());
            assert!(config.upstreams.is_empty());
            assert_eq!(config.proxy_pool_max_idle, 128);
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
        assert!(route.proxy_upstream.is_none());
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
            "upstreams = []",
            "[[routes]]\nproxy_upstream = 1",
            "[upstreams.api]\nbackends = ['localhost:80']",
            "[[routes]]\nstatus = 70000",
            "[[routes]]\nstatus = -1",
        ] {
            assert!(parse(text).is_err(), "accepted {text:?}");
        }
        assert!(HttpConfig::parse(Some(&toml::Value::String("bad".into()))).is_err());
    }

    #[test]
    fn upstream_pool_is_bounded_independently_of_client_keep_alive() {
        assert_eq!(parse("").unwrap().proxy_pool_max_idle, 128);
        for limit in [0, 1, 32, 96, 128, 256, 1024] {
            for keep_alive in [false, true] {
                let config = parse(&format!(
                    "keep_alive = {keep_alive}\nproxy_pool_max_idle = {limit}"
                ))
                .unwrap();
                assert_eq!(config.proxy_pool_max_idle, limit);
            }
        }
        assert!(parse("proxy_pool_max_idle = 1024\nproxy_pool_idle_timeout_ms = 1").is_ok());
        assert!(parse("proxy_pool_max_idle = 1025").is_err());
        assert!(parse("proxy_pool_idle_timeout_ms = 0").is_err());
        assert!(parse("proxy_pool_idle_timeout_ms = 86400001").is_err());
    }

    #[test]
    fn proxy_concurrency_limits_are_independent_of_idle_pool_size() {
        for value in [1, 65536, 0, 65537] {
            for settings in [
                format!("proxy_max_in_flight = {value}"),
                format!("[[routes]]\nproxy_pass='localhost:80'\nproxy_max_in_flight = {value}"),
                format!(
                    "[upstreams.api]\nbackends=[{{address='localhost:80'}}]\nmax_in_flight = {value}"
                ),
                format!(
                    "[[routes]]\nproxy_backends=[{{address='localhost:80',max_in_flight={value}}}]"
                ),
            ] {
                assert_eq!(
                    parse(&settings).is_ok(),
                    (1..=65536).contains(&value),
                    "{settings}"
                );
            }
        }
        assert!(parse("[[routes]]\nproxy_max_in_flight = 1").is_err());
        assert!(parse("[[routes]]\nproxy_upstream='api'\nproxy_max_in_flight=1\n[upstreams.api]\nbackends=[{address='localhost:80'}]").is_err());
    }

    #[test]
    fn compression_is_opt_in_for_regular_and_site_routes() {
        let config = parse(
            r#"
            [[routes]]
            body = "plain"
            [[routes]]
            path = "/defaults"
            compression = {}
            [[routes]]
            path = "/api"
            proxy_pass = "localhost:80"
            cache = {}
            compression = { gzip = true, brotli = true, min_length = 0 }
            [[sites]]
            server_names = ["site.test"]
            [[sites.routes]]
            [sites.routes.compression]
            brotli = true
            "#,
        )
        .unwrap();
        assert!(config.routes[0].compression.is_none());
        let defaults = config.routes[1].compression.unwrap();
        assert!(!defaults.gzip && !defaults.brotli && !defaults.precompressed);
        assert_eq!(defaults.min_length, 1024);
        let dynamic = config.routes[2].compression.unwrap();
        assert!(dynamic.gzip && dynamic.brotli && !dynamic.precompressed);
        assert_eq!(dynamic.min_length, 0);
        let site = config.sites[0].routes[0].compression.unwrap();
        assert!(site.brotli && !site.gzip);
    }

    #[test]
    fn compression_requires_a_table_and_compatible_route() {
        for value in [
            "true",
            "[]",
            "[true]",
            "{ br = true }",
            "{ gzip = 1 }",
            "{ min_length = -1 }",
        ] {
            assert!(
                parse(&format!("[[routes]]\ncompression = {value}")).is_err(),
                "{value}"
            );
        }
        for (settings, reason) in [
            ("compression = { precompressed = true }", "static_root"),
            (
                "websocket = true\ncompression = { gzip = true }",
                "websocket",
            ),
        ] {
            let error = parse(&format!("[[routes]]\n{settings}")).unwrap_err();
            assert!(
                error.contains("compression") && error.contains(reason),
                "{error}"
            );
        }
    }

    #[test]
    fn compression_reserves_header_space_only_when_enabled() {
        let mut route = parse("[[routes]]\ncompression = { gzip = true }")
            .unwrap()
            .routes
            .remove(0);
        route.headers = (0..57).map(|i| (format!("X-{i}"), String::new())).collect();
        assert!(route.validate().is_ok());
        route.headers.insert("X-More".into(), String::new());
        assert!(route.validate().is_err());
        route.headers = [("X".into(), "a".repeat(MAX_ROUTE_HEADER_BYTES - 64 - 5))].into();
        assert!(route.validate().is_ok());
        route.headers.get_mut("X").unwrap().push('a');
        assert!(route.validate().is_err());
        let mut disabled = parse("[[routes]]\ncompression = {}")
            .unwrap()
            .routes
            .remove(0);
        disabled.headers = route.headers;
        assert!(disabled.validate().is_ok());
    }

    #[cfg(any(unix, windows))]
    #[test]
    fn precompressed_files_can_be_enabled_independently() {
        let mut route = parse("[[routes]]\nstatic_root='public'\ncompression={precompressed=true}")
            .unwrap()
            .routes
            .remove(0);
        let files = route.compression.unwrap();
        assert!(files.precompressed && !files.brotli && !files.gzip);
        route.headers = (0..52).map(|i| (format!("X-{i}"), String::new())).collect();
        assert!(route.validate().is_ok());
        route.headers.insert("X-More".into(), String::new());
        assert!(route.validate().is_err());
    }

    #[test]
    fn cache_is_opt_in_and_bounded_per_get_route() {
        let config = parse(
            r#"
            [[routes]]
            body = "uncached"
            [[routes]]
            path = "/cached"
            body = "cached"
            cache = {}
            [[routes]]
            path = "/api"
            proxy_pass = "localhost:80"
            [routes.cache]
            ttl_secs = 5
            "#,
        )
        .unwrap();
        assert!(config.routes[0].cache.is_none());
        let cache = config.routes[1].cache.as_ref().unwrap();
        assert_eq!(cache.ttl_secs, 60);
        assert_eq!(cache.max_entries, 1024);
        assert_eq!(cache.max_bytes, 8 * 1024 * 1024);
        assert_eq!(cache.max_object_bytes, 64 * 1024);
        assert_eq!(config.routes[2].cache.as_ref().unwrap().ttl_secs, 5);

        for settings in [
            "coalesce=true, stale_if_error_secs=30, stale_while_revalidate_secs=5, purge=true",
            "disk_path='cache', disk_max_bytes=1048576",
            "ttl_secs=1, max_entries=1, max_bytes=1, max_object_bytes=1",
            "ttl_secs=604800, max_entries=65536, max_bytes=16777216, max_object_bytes=16777216",
        ] {
            parse(&format!("[[routes]]\ncache={{ {settings} }}")).unwrap();
        }
        for value in ["true", "[]", "[60, 1]"] {
            assert!(
                parse(&format!("[[routes]]\ncache={value}")).is_err(),
                "{value}"
            );
        }
        for settings in [
            "unknown=1",
            "ttl_secs='60'",
            "ttl_secs=0",
            "ttl_secs=604801",
            "stale_if_error_secs=604801",
            "stale_while_revalidate_secs=604801",
            "disk_path=''",
            "disk_path='cache', disk_max_bytes=0",
            "coalesce_timeout_ms=0",
            "max_entries=0",
            "max_entries=65537",
            "max_bytes=0",
            "max_object_bytes=0",
            "max_object_bytes=16777217, max_bytes=33554432",
            "max_bytes=100, max_object_bytes=101",
        ] {
            assert!(
                parse(&format!("[[routes]]\ncache={{ {settings} }}")).is_err(),
                "{settings}"
            );
        }
        let too_large = CacheConfig {
            max_bytes: isize::MAX as usize + 1,
            ..Default::default()
        };
        assert!(too_large.validate().is_err());
    }

    #[test]
    fn cache_rejects_non_get_routes() {
        for fields in [
            "method='POST'\nbody='inline'",
            "method='HEAD'\nstatic_root='public'",
            "method='PUT'\nproxy_pass='localhost:80'",
        ] {
            let error = parse(&format!("[[routes]]\n{fields}\ncache={{}}")).unwrap_err();
            assert!(error.contains("cache") && error.contains("GET"), "{error}");
        }
    }

    #[test]
    fn named_upstreams_can_be_shared_by_multiple_routes() {
        for name in ["A", "api.v2_blue-1", &"x".repeat(64)] {
            let text = format!(
                r#"
                [[routes]]
                proxy_upstream = "{name}"
                [[routes]]
                method = "POST"
                proxy_upstream = "{name}"
                [upstreams."{name}"]
                backends = [{{address="127.0.0.1:8001", weight=2}}, {{address="localhost:8002"}}]
                tls = {{ca_file="missing/ca.pem", server_name="origin.test"}}
                health = {{path="/health", interval_ms=300, timeout_ms=150, fall=1, rise=1}}
                "#
            );
            let config = parse(&text).unwrap();
            assert_eq!(config.upstreams.len(), 1);
            let group = &config.upstreams[name];
            assert_eq!(group.backends[0].weight, 2);
            assert_eq!(group.backends[1].weight, 1);
            assert_eq!(group.health.as_ref().unwrap().interval_ms, 300);
            assert!(group.tls.is_some());
            for route in config.routes {
                assert_eq!(route.proxy_upstream.as_deref(), Some(name));
            }
        }
    }

    #[test]
    fn named_upstream_count_is_bounded_even_without_routes() {
        let mut config = parse("[upstreams.api]\nbackends = [{address='localhost:8001'}]").unwrap();
        let group = config.upstreams["api"].clone();
        for n in 1..1024 {
            config.upstreams.insert(format!("api-{n}"), group.clone());
        }
        config.validate().unwrap();
        config.upstreams.insert("overflow".into(), group);
        let error = config.validate().unwrap_err();
        assert!(
            error.contains("upstreams") && error.contains("1024"),
            "{error}"
        );
    }

    #[test]
    fn named_upstreams_validate_unreferenced_groups() {
        for fields in [
            "health = {}",
            "backends = []",
            "backends = [{address='localhost:80'}]\nunknown = true",
            "backends = [{address='localhost:80',weight=0}]",
            "backends = [{address='localhost:80'}, {address='http://LOCALHOST'}]",
            "backends = [{address='localhost:80'}]\nhealth = {path='relative'}",
            "backends = [{address='localhost:80'}]\ntls = {client_key='k.pem'}",
        ] {
            assert!(
                parse(&format!("[upstreams.api]\n{fields}")).is_err(),
                "{fields}"
            );
        }
        for name in ["", "a/b", "a b", "例子", &"x".repeat(65)] {
            let group = format!("[upstreams.'{name}']\nbackends = [{{address='localhost:80'}}]");
            assert!(parse(&group).is_err(), "{name:?}");
            let route: RouteConfig = toml::from_str(&format!("proxy_upstream = '{name}'")).unwrap();
            assert!(route.validate().is_err(), "{name:?}");
        }
    }

    #[test]
    fn named_proxy_routes_require_one_existing_group_and_no_overrides() {
        let group = "[upstreams.api]\nbackends = [{address='localhost:8001'}]";
        let missing = parse(&format!("{group}\n[[routes]]\nproxy_upstream = 'API'")).unwrap_err();
        assert!(
            missing.contains("routes[0]") && missing.contains("API"),
            "{missing}"
        );
        for extra in [
            "proxy_pass = 'localhost:80'",
            "proxy_backends = [{address='localhost:80'}]",
            "proxy_tls = {}",
            "proxy_health = {}",
            "body = 'inline'",
            "headers = {x='y'}",
            "static_root = 'public'",
            "status = 403",
            "method = 'CONNECT'",
        ] {
            let route: RouteConfig =
                toml::from_str(&format!("proxy_upstream = 'api'\n{extra}")).unwrap();
            assert!(route.validate().is_err(), "{extra}");
        }
    }

    fn balance_configs(options: &str) -> [String; 3] {
        let backends = "backends=[{address='localhost:8001'}, {address='localhost:8002'}]";
        let inline = options
            .lines()
            .map(|line| format!("proxy_{line}"))
            .collect::<Vec<_>>()
            .join("\n");
        [
            format!("[upstreams.api]\n{backends}\n{options}"),
            format!(
                "[[sites]]\nserver_names=['a.test']\n[sites.upstreams.api]\n{backends}\n{options}"
            ),
            format!("[[routes]]\nproxy_{backends}\n{inline}"),
        ]
    }

    #[test]
    fn proxy_balance_accepts_named_site_and_inline_policies() {
        for options in [
            "balance='round_robin'",
            "balance='least_conn'",
            "balance='ip_hash'",
            "balance='consistent_hash'",
            "balance='consistent_hash'\nhash_key='uri'",
            "balance='consistent_hash'\nhash_key='path'",
            "balance='consistent_hash'\nhash_key='header:X-Tenant'",
            "balance='consistent_hash'\nhash_key='cookie:__Host-session'",
            "balance='sticky'",
            "balance='sticky'\nsticky_cookie='api_route'",
        ] {
            for config in balance_configs(options) {
                parse(&config).unwrap();
            }
        }
    }

    #[test]
    fn proxy_balance_rejects_misplaced_or_invalid_keys_and_cookies() {
        for options in [
            "balance='bogus'",
            "hash_key='path'",
            "sticky_cookie='route'",
            "balance='ip_hash'\nhash_key='uri'",
            "balance='sticky'\nhash_key='cookie:session'",
            "balance='consistent_hash'\nsticky_cookie='route'",
            "balance='consistent_hash'\nhash_key='query'",
            "balance='consistent_hash'\nhash_key='header:'",
            "balance='consistent_hash'\nhash_key='header:bad name'",
            "balance='consistent_hash'\nhash_key='cookie:a=b'",
            "balance='sticky'\nsticky_cookie=''",
            "balance='sticky'\nsticky_cookie='name; Path=/'",
            "balance='sticky'\nsticky_cookie='__Host-route'",
            "balance='sticky'\nsticky_cookie='__secure-route'",
            &format!("balance='sticky'\nsticky_cookie='{}'", "x".repeat(129)),
        ] {
            for config in balance_configs(options) {
                assert!(parse(&config).is_err(), "{config}");
            }
        }
        for target in ["", "proxy_pass='localhost:8001'", "proxy_upstream='api'"] {
            let group = "[upstreams.api]\nbackends=[{address='localhost:8001'}]";
            let config = format!("{group}\n[[routes]]\n{target}\nproxy_balance='least_conn'");
            assert!(parse(&config).is_err(), "{config}");
        }
    }

    #[test]
    fn balanced_routes_validate_nodes_and_health_checks_before_loading_files() {
        let group =
            "proxy_backends = [{address='localhost:8001', weight=2}, {address='localhost:8002'}]";
        for fields in [
            group,
            &format!(
                "{group}\nproxy_health = {{ path='/ready', interval_ms=200, timeout_ms=120, fall=1, rise=2 }}"
            ),
            &format!("{group}\nproxy_tls = {{ca_file='missing.pem'}}"),
            "proxy_pass = 'https://origin.test'\nproxy_tls = { verify = false }",
            "proxy_backends = [{address='https://one.test',tls={client_cert='c.pem',client_key='k.pem'}}]",
        ] {
            parse(&format!("[[routes]]\n{fields}")).unwrap();
        }
        for fields in [
            "proxy_backends = []",
            "proxy_backends = [{address='localhost:9000', weight=0}]",
            "proxy_backends = [{address='localhost:9000', weight=65536}]",
            "proxy_backends = [{address='http://localhost'}, {address='LOCALHOST:80'}]",
            "proxy_backends = [{address='https://secure.test'}, {address='plain.test:80'}]",
            "proxy_backends = [{address='localhost:90', tls={client_key='key.pem'}}]",
            "proxy_backends = [{address='invalid host:90'}]",
            "proxy_health = {path='/ready'}",
            &format!("{group}\nproxy_pass='other:80'"),
            &format!("{group}\nbody='inline'"),
            &format!("{group}\nstatic_root='static'"),
            &format!("{group}\nproxy_health = {{ path='bad path' }}"),
            &format!("{group}\nproxy_health = {{ path='/a%0D%0A' }}"),
            &format!("{group}\nproxy_health = {{ interval_ms=0 }}"),
            &format!("{group}\nproxy_health = {{ timeout_ms=0 }}"),
            &format!("{group}\nproxy_health = {{ fall=0 }}"),
            &format!("{group}\nproxy_health = {{ rise=0 }}"),
        ] {
            assert!(parse(&format!("[[routes]]\n{fields}")).is_err(), "{fields}");
        }
    }

    #[test]
    fn upstream_tls_policy_is_checked_without_opening_files_or_resolving_dns() {
        for fields in [
            "proxy_pass = 'https://localhost:443'",
            "proxy_pass = 'https://origin.example'",
            "proxy_pass = 'https://[::1]:8443'",
            "proxy_pass = 'http://origin.example'",
            "proxy_pass = '127.0.0.1:443'\nproxy_tls = { server_name = 'origin.test', ca_file = 'missing/ca.pem' }",
        ] {
            parse(&format!("[[routes]]\n{fields}")).unwrap();
        }
        for fields in [
            "proxy_tls = {}",
            "proxy_pass = 'http://origin.test'\nproxy_tls = {}",
            "proxy_pass = 'https://'",
            "proxy_pass = 'https://origin.test:0'",
            "proxy_pass = 'https://user@origin.test'",
            "proxy_pass = 'https://origin.test/path'",
            "proxy_pass = 'ftp://origin.test:21'",
            "proxy_pass = 'https://origin.test'\nproxy_tls = { server_name = 'x:443' }",
            "proxy_pass = 'https://origin.test'\nproxy_tls = { handshake_timeout_ms = 0 }",
        ] {
            assert!(parse(&format!("[[routes]]\n{fields}")).is_err(), "{fields}");
        }
    }

    #[test]
    fn proxy_routes_require_an_explicit_peer_and_one_content_source() {
        for peer in [
            "127.0.0.1:8080",
            "[::1]:80",
            "localhost:80",
            "API.internal.invalid:9000",
        ] {
            let route = format!("[[routes]]\nmethod = 'POST'\nproxy_pass = '{peer}'\n");
            assert!(parse(&route).is_ok(), "{peer}");
            for field in [
                "body = 'x'",
                "status = 301",
                "static_root = 'public'",
                "headers = { x = 'y' }",
            ] {
                assert!(parse(&format!("{route}{field}")).is_err(), "{field}");
            }
        }
        for peer in [
            "",
            "localhost",
            "a..b:80",
            "host:0",
            "127.0.1:80",
            "127.0.0.256:80",
            "localhost:65536",
            "edge@upstream:80",
            "foo:80/path",
            "a b:80",
            "0.0.0.0:80",
            "[::]:80",
            "127.0.0.1:0",
            "http://localhost/",
            "127.0.0.1:80/path",
        ] {
            assert!(
                parse(&format!("[[routes]]\nproxy_pass = '{peer}'")).is_err(),
                "{peer}"
            );
        }
        assert!(parse("proxy_pass = '127.0.0.1:8080'").is_err());
    }

    #[cfg(any(unix, windows))]
    #[test]
    fn static_routes_reserve_file_validators_and_range_headers() {
        let mut route = RouteConfig {
            static_root: Some("public".into()),
            ..Default::default()
        };
        for name in ["eTAG", "Last-Modified", "Accept-Ranges", "content-RANGE"] {
            route.headers = [(name.into(), "custom".into())].into();
            assert!(route.validate().is_err(), "{name}");
            assert!(
                RouteConfig {
                    static_root: None,
                    ..route.clone()
                }
                .validate()
                .is_ok()
            );
        }
    }

    #[cfg(any(unix, windows))]
    #[test]
    fn static_content_is_selected_per_route_and_validation_never_opens_the_root() {
        let text = "[[routes]]\nmatch_type = \"prefix\"\npath = \"/assets/\"\nstatic_root = \"missing/site\"\n";
        assert!(parse(text).is_ok());
        assert!(parse(&format!("{text}cache = {{ ttl_secs=15 }}")).is_ok());
        assert!(parse(&format!("{text}method = \"HEAD\"")).is_ok());
        for extra in ["status = 403", "body = \"text\"", "method = \"POST\""] {
            assert!(parse(&format!("{text}{extra}")).is_err(), "{extra}");
        }
        assert!(parse(&text.replace("missing/site", "")).is_err());
        let mut route = parse(text).unwrap().routes.remove(0);
        route.headers = (0..55).map(|i| (format!("X-{i}"), String::new())).collect();
        assert!(route.validate().is_err());
        route.headers.remove("X-0");
        route
            .headers
            .insert("X-Content-Type-Options".into(), "nosniff".into());
        assert!(route.validate().is_ok());
    }

    #[test]
    fn http2_frame_rates_are_positive_and_configurable() {
        for name in [
            "max_frames_per_sec",
            "max_control_frames_per_sec",
            "max_streams_per_sec",
            "max_resets_per_sec",
            "max_hpack_bytes_per_sec",
            "max_qpack_bytes_per_sec",
        ] {
            for value in ["-1", "0", "4294967296"] {
                let error = parse(&format!("version = 'v2'\n{name} = {value}")).unwrap_err();
                assert!(error.contains(name), "{error}");
            }
            for value in [1, u32::MAX] {
                parse(&format!("version = 'v2'\n{name} = {value}")).unwrap();
            }
        }
    }

    #[test]
    fn http3_qpack_blocked_streams_are_bounded() {
        let v3 = "version = 'v3'\ntls = {certificate='cert.pem', private_key='key.pem'}";
        for value in [0, 1, 16] {
            let config = parse(&format!("{v3}\nhttp3_qpack_blocked_streams = {value}")).unwrap();
            assert_eq!(config.http3_qpack_blocked_streams, value);
        }
        for value in [-1, 17] {
            let error = parse(&format!("{v3}\nhttp3_qpack_blocked_streams = {value}")).unwrap_err();
            assert!(error.contains("http3_qpack_blocked_streams"), "{error}");
        }
    }

    #[test]
    fn concurrent_stream_limit_applies_to_listeners_and_websocket_origins() {
        for listener in [
            "version = 'v1'",
            "version = 'v2'",
            "version = 'v3'\ntls = {certificate='cert.pem', private_key='key.pem'}",
            "versions = ['v1','v2','v3']\ntls = {certificate='cert.pem', private_key='key.pem'}",
        ] {
            assert_eq!(parse(listener).unwrap().max_concurrent_streams, 128);
            for limit in [1, 8, 128, 1024] {
                let config =
                    parse(&format!("{listener}\nmax_concurrent_streams = {limit}")).unwrap();
                assert_eq!(config.max_concurrent_streams, limit);
            }
            for limit in [0, 1025] {
                let error =
                    parse(&format!("{listener}\nmax_concurrent_streams = {limit}")).unwrap_err();
                assert!(error.contains("max_concurrent_streams"), "{error}");
            }
        }
    }

    #[test]
    fn protocol_lists_validate_all_enabled_codecs_and_site_routes() {
        for bad in [
            "version = 'v1'\nversions = ['v2']",
            "versions = []",
            "versions = 'v1'",
            "versions = ['v1', 'v2', 'v1']",
            "versions = ['v1', 'v4']",
            "versions = ['v1','v3']",
            "versions = ['v1','v2']\nmax_buffer_bytes = 32768",
            "versions = ['v1','v2']\nmax_header_bytes = 165",
            "versions = ['v1','v2']\n[[sites]]\nserver_names = ['a.test']\n[[sites.routes]]\nheaders = { HTTP2-Settings = 'x' }",
            "[[sites]]\nserver_names = ['a.test']\n[[sites.routes]]\nproxy_upstream = 'api'\n[[sites]]\nserver_names = ['b.test']\n[sites.upstreams.api]\nbackends = [{address='localhost:80'}]",
            "[[sites]]\nserver_names = ['a.test']\n[[sites.routes]]\n[[sites.routes]]",
        ] {
            assert!(parse(bad).is_err(), "{bad}");
        }
        let c = parse("versions = ['v2','v1']").unwrap();
        assert!(c.supports("v2") && c.supports("v1") && !c.supports("v3"));
        assert_eq!(parse("").unwrap().enabled_versions(), ["v1"]);
    }

    #[test]
    fn site_tls_requires_exact_dns_names_and_unambiguous_certificates() {
        let site =
            "[[sites]]\nserver_names = ['a.test']\n[sites.tls]\ncertificate='c'\nprivate_key='k'";
        let tls = "[tls]\ncertificate='cert'\nprivate_key='key'\n";
        assert!(parse(site).is_err());
        assert!(parse(&format!("{tls}{site}")).is_ok());
        for name in ["*", "localhost:443", "192.0.2.1", "a.test."] {
            assert!(parse(&format!("{tls}{}", site.replace("a.test", name))).is_err());
        }
        let conflict = format!("{tls}server_names=['A.TEST']\n{site}");
        assert!(parse(&conflict).unwrap_err().contains("duplicate"));
    }

    #[test]
    fn version_and_numeric_limits_are_validated() {
        assert_eq!(parse("version = 'v2'").unwrap().version, "v2");
        assert!(parse("version = 'v3'").unwrap_err().contains("tls"));
        let v3 = "version = 'v3'\ntls = {certificate='cert.pem', private_key='key.pem'}";
        assert!(parse(v3).is_ok());
        assert!(parse(&format!("{v3}\nchunked_response = true")).is_err());
        assert!(parse(&format!("{v3}\n[[routes]]\nheaders = {{ x = ' a' }}")).is_err());
        assert!(parse("version = 'v2'\nmax_header_bytes = 128").is_err());
        assert!(parse("version = 'v2'\nmax_header_bytes = 166").is_ok());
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
            "max_body_bytes = -1",
            "static_root = \"public\"",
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
            "max_body_bytes = 1073741824",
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
    fn http2_rejects_a_budget_too_small_to_open_one_connection() {
        assert!(parse("version = 'v2'\nmax_buffer_bytes = 65535").is_err());
        assert!(parse("version = 'v1'\nmax_buffer_bytes = 65535").is_ok());
        assert!(parse("version = 'v2'\nmax_buffer_bytes = 131072").is_ok());
    }

    #[test]
    fn http2_config_rejects_unsupported_response_fields_before_start() {
        for (name, value) in [("HTTP2-Settings", "A"), ("X", " a"), ("Y", "a ")] {
            let route = format!("[[routes]]\nheaders = {{ {name} = {value:?} }}");
            assert!(parse(&route).is_ok());
            let error = parse(&format!("version = 'v2'\n{route}")).unwrap_err();
            assert!(
                error.contains("routes[0]") && error.contains(name),
                "{error}"
            );
        }
        assert!(parse("version = 'v2'\n[[routes]]\nheaders = { x = 'a b' }").is_ok());
    }

    #[test]
    fn response_header_rules_apply_to_all_route_kinds_and_reject_conflicts() {
        for handler in [
            "body = 'ok'\nheaders = { X-Old = 'inline' }",
            "static_root = '.'",
            "proxy_pass = '127.0.0.1:9000'\nproxy_set_headers = { X-Test = 'request' }",
            "fastcgi_pass = '127.0.0.1:9000'",
            "websocket = true",
        ] {
            parse(&format!(
                "[[routes]]\n{handler}\nresponse_set_headers = {{ X-Test = 'response' }}\nresponse_add_headers = {{ X-Tag = '' }}\nresponse_remove_headers = ['x-old']"
            )).unwrap();
        }

        for invalid in [
            "response_remove_headers = ['Bad Name']",
            "response_add_headers = { ':status' = '200' }",
            r#"response_set_headers = { X = "a\r\nb" }"#,
            "response_set_headers = { X = ' padded' }",
            "response_add_headers = { X = '1', x = '2' }",
            "response_add_headers = { Date = 'Wed, 30 Dec 2026 00:00:00 GMT' }",
            "response_add_headers = { AGE = '10' }",
            "response_add_headers = { Content-Type = 'text/plain' }",
            "response_remove_headers = ['X', 'x']",
            "response_set_headers = { X = 'a' }\nresponse_remove_headers = ['x']",
            "response_add_headers = { X = 'a' }\nresponse_set_headers = { x = 'b' }",
            "response_set_headers = { Content-Length = '2' }",
            "response_remove_headers = ['X-REQUEST-ID']",
            "response_add_headers = { Transfer-Encoding = 'chunked' }",
            "response_remove_headers = ['Connection']",
            "response_set_headers = { HTTP2-Settings = 'abc' }",
            "websocket = true\nresponse_add_headers = { Sec-WebSocket-Protocol = 'x' }",
            "static_root = '.'\nresponse_set_headers = { ETag = 'custom' }",
            "compression = { gzip = true }\nresponse_remove_headers = ['Content-Encoding']",
            "compression = { gzip = true }\nresponse_set_headers = { Vary = 'Origin' }",
            "compression = { gzip = true }\nresponse_add_headers = { Digest = 'old' }",
            "compression = { gzip = true }\nresponse_set_headers = { ETag = 'strong' }",
            "response_remove_headers = ['Sec-WebSocket-Version']",
        ] {
            let error = parse(&format!("[[routes]]\n{invalid}")).unwrap_err();
            assert!(error.contains("response header"), "{invalid}: {error}");
        }
    }

    #[test]
    fn response_header_rules_preserve_sticky_cookie_and_private_cache_control() {
        let [global, site, inline] = balance_configs("balance='sticky'\nsticky_cookie='route'");
        for route in [
            format!("{global}\n[[routes]]\nproxy_upstream='api'"),
            format!("{site}\n[[sites.routes]]\nproxy_upstream='api'"),
            inline,
        ] {
            parse(&format!(
                "{route}\nresponse_add_headers = {{ Set-Cookie = 'app=ok' }}"
            ))
            .unwrap();
            for rule in [
                "response_set_headers = { Cache-Control = 'public' }",
                "response_remove_headers = ['SET-cookie']",
                "response_add_headers = { set-cookie = 'route=other' }",
            ] {
                let error = parse(&format!("{route}\n{rule}")).unwrap_err();
                assert!(error.contains("sticky"), "{rule}: {error}");
            }
        }
    }

    #[test]
    fn response_header_rules_reserve_space_for_websocket_version_errors() {
        let mut route = RouteConfig {
            websocket: true,
            response_add_headers: (0..59).map(|i| (format!("X-{i}"), "v".into())).collect(),
            ..RouteConfig::default()
        };
        assert!(route.validate().is_err());
        route.response_remove_headers.push("DATE".into());
        route.validate().unwrap();
        route.response_remove_headers.clear();
        route.response_add_headers.remove("X-58");
        route.validate().unwrap();
    }

    #[test]
    fn response_header_rules_reserve_space_for_unsatisfied_file_ranges() {
        let mut route = RouteConfig {
            static_root: Some(".".into()),
            response_set_headers: [("X-Content-Type-Options".into(), "nosniff".into())].into(),
            response_add_headers: (0..54).map(|i| (format!("X-{i}"), "v".into())).collect(),
            ..RouteConfig::default()
        };
        assert!(route.validate().is_err());
        route.response_remove_headers.push("Content-Type".into());
        route.validate().unwrap();
        route.response_remove_headers.clear();
        route.response_add_headers.remove("X-53");
        route.validate().unwrap();
    }

    #[test]
    fn response_header_rules_share_the_configured_header_budget() {
        let fields = (0..59)
            .map(|i| format!("X-{i} = 'v'"))
            .collect::<Vec<_>>()
            .join(", ");
        let base = format!("[[routes]]\nheaders = {{ {fields} }}\n");
        parse(&format!("{base}response_set_headers = {{ x-1 = 'ok' }}")).unwrap();
        parse(&format!(
            "{base}response_remove_headers = ['x-1']\nresponse_add_headers = {{ X = 'ok' }}"
        ))
        .unwrap();
        assert!(parse(&format!("{base}response_add_headers = {{ X = 'v' }}")).is_err());
        let value = "a".repeat(MAX_ROUTE_HEADER_BYTES - 5);
        let base = format!("[[routes]]\nresponse_set_headers = {{ X = '{value}' }}\n");
        parse(&base).unwrap();
        assert!(parse(&format!("{base}headers = {{ Y = '' }}")).is_err());
        let names = (0..65)
            .map(|i| format!("'X-{i}'"))
            .collect::<Vec<_>>()
            .join(",");
        assert!(parse(&format!("[[routes]]\nresponse_remove_headers = [{names}]")).is_err());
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
