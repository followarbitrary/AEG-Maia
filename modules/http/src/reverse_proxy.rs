//! Worker-local HTTP and WebSocket forwarding. Select a configured healthy origin before
//! checking its connection pool. HTTP/2 and HTTP/3 streams may share an origin connection.

mod balance;
#[cfg(test)]
mod cache_tests;
mod capacity;
mod dial;
mod fastcgi;
pub use fastcgi::FastCgiHandler;
mod health;
pub(crate) mod multiplexed;
mod pool;
mod proxy_protocol;
#[cfg(test)]
mod proxy_protocol_tests;
mod request;
mod response;
mod tls;
mod upload;
use upload::{Destination, RequestBody, Upload};

use crate::config::{ProxyScope, default_group_limit, validate_proxy_limit};
pub(crate) use balance::shared::{SharedWorker, regions};
use balance::{
    Group, Policy, Selection,
    affinity::Preference,
    shared::{self, Access},
};
pub use balance::{ProxyBackend, ProxyHealthConfig};
#[cfg(test)]
use capacity::Limit;
use capacity::Permit;
pub(crate) use capacity::WorkerLimit;
use dial::Dial;
pub(crate) use health::Checks;
pub use tls::ProxyTlsConfig;
pub(crate) use tls::declarations as tls_declarations;

use crate::{
    BodyMode, Exchange, ExchangeContext, ExchangePoll, Handler, HttpContext, ProxyHttpVersion,
    Reply, Request, Response, StreamResponse, WebSocketUpstream,
};
use aeg_maia::net::tls::{ClientTlsKey, TlsContextManager};
use aeg_maia::net::{ConnectOptions, RemoteEndpoint, UnixEndpoint};
pub(crate) use pool::Pool;
use pool::Socket;
pub(crate) use proxy_protocol::OriginBindings;
use proxy_protocol::ProtocolHeader;
use response::Decoder;
pub(crate) use response::recycle_fields;
use std::io::{self, Read, Write};
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::task::Waker;
use std::time::{Duration, Instant};

#[derive(Debug, Clone)]
enum Target {
    Fixed(Arc<[RemoteEndpoint]>),
    Unix(UnixEndpoint),
    Name { host: Arc<str>, port: u16 },
}

// The HTTP virtual host, verified server identity and trust roots all have
// to match, even when two routes resolve to the same socket address.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct PoolKey {
    // Local proxies share sockets only within their listener and site.
    // Explicit global groups use the worker's original, unscoped pool.
    site: Option<Arc<ProxyScope>>,
    authority: Arc<str>,
    // Keep both the transport destination (including Unix paths) and the
    // HTTP virtual host in the identity used by all three connection pools.
    proxy_host: Option<Arc<str>>,
    tls: Option<Arc<ClientTlsKey>>,
    // Both HTTP/1 checkout and HTTP/2 streams (including a pending
    // single-flight dial) must agree on the connection's entire PROXY header.
    proxy: Option<Arc<ProtocolHeader>>,
}

struct Upstream {
    host: String,
    target: Target,
    tls: Option<ProxyTlsConfig>,
}

impl Upstream {
    fn parse(value: &str, options: Option<&ProxyTlsConfig>) -> Result<Self, String> {
        // A bare unix:9000 still names a DNS host and a TCP port.
        if value.starts_with("unix:/") {
            if options.is_some() {
                return Err("proxy_tls conflicts with a Unix socket upstream".into());
            }
            let endpoint = value.parse::<UnixEndpoint>().map_err(|e| e.to_string())?;
            return Ok(Self {
                host: "localhost".into(),
                target: Target::Unix(endpoint),
                tls: None,
            });
        }
        let (authority, default_port, tls) = match value.split_once("://") {
            Some((scheme, rest))
                if scheme.eq_ignore_ascii_case("https") || scheme.eq_ignore_ascii_case("wss") =>
            {
                (rest, Some(443), Some(options.cloned().unwrap_or_default()))
            }
            Some((scheme, rest))
                if scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("ws") =>
            {
                if options.is_some() {
                    return Err("proxy_tls conflicts with a plaintext upstream".into());
                }
                (rest, Some(80), None)
            }
            Some(_) => return Err("expected an http, https, ws or wss upstream".into()),
            None => (value, None, options.cloned()),
        };
        let parsed = crate::types::parse_authority(authority)?;
        let port = parsed
            .port
            .or(default_port)
            .ok_or("missing upstream port")?;
        let mut host = parsed.host;
        let target = if let Ok(ip) = host.parse::<IpAddr>() {
            Target::Fixed(Arc::from([
                RemoteEndpoint::new(SocketAddr::new(ip, port)).map_err(|e| e.to_string())?
            ]))
        } else {
            if host.bytes().all(|b| b.is_ascii_digit()) {
                return Err("invalid numeric hostname".into());
            }
            // Preserve explicitly absolute DNS names for the system resolver.
            if authority
                .split(':')
                .next()
                .is_some_and(|h| h.ends_with('.'))
            {
                host.push('.');
            }
            Target::Name {
                host: Arc::from(host.as_str()),
                port,
            }
        };
        Ok(Self { host, target, tls })
    }

    fn authority(&self) -> String {
        match &self.target {
            Target::Fixed(peers) => peers[0].address().to_string(),
            Target::Unix(endpoint) => endpoint.to_string(),
            Target::Name { host, port } => format!("{host}:{port}"),
        }
    }

    fn build(
        self,
        weight: u16,
        max_in_flight: usize,
        site: Option<Arc<ProxyScope>>,
        contexts: &TlsContextManager,
    ) -> Result<Origin, String> {
        let authority = self.authority();
        let tls = self
            .tls
            .map(|policy| tls::ClientTls::prepare(contexts, &policy, &self.host))
            .transpose()?;
        Ok(Origin {
            key: Arc::new(PoolKey {
                site,
                authority: authority.into(),
                proxy: None,
                proxy_host: None,
                tls: tls
                    .as_ref()
                    .map(|client| Arc::new(client.http1.key().clone())),
            }),
            target: self.target,
            tls: tls.map(Arc::new),
            weight,
            max_in_flight,
        })
    }
}

#[derive(Debug, Clone)]
struct Origin {
    key: Arc<PoolKey>,
    target: Target,
    tls: Option<Arc<tls::ClientTls>>,
    weight: u16,
    max_in_flight: usize,
}

impl Origin {
    // The pool and balancing key includes the full Unix path. Never put
    // that filesystem name in Host, :authority or a health probe.
    fn authority(&self) -> &str {
        self.key.proxy_host.as_deref().unwrap_or(match self.target {
            Target::Unix(_) => "localhost",
            _ => &self.key.authority,
        })
    }
}

pub(crate) fn validate_proxy_headers(route: &crate::RouteConfig) -> Result<(), String> {
    request::HeaderRules::compile(route).map(drop)
}

/// Bound once per customized route. The underlying group still owns scheduling,
/// concurrency and probes, including for routes that send a different Host.
#[derive(Debug)]
struct RouteOverrides {
    connect_timeout: Option<Duration>,
    response_timeout_ms: Option<u64>,
    origins: Option<Box<[Arc<Origin>]>>,
    headers: Option<request::HeaderRules>,
}

impl RouteOverrides {
    fn bind(route: &crate::RouteConfig, group: &Group) -> Result<Self, String> {
        route.validate_proxy_timeouts_and_host()?;
        let headers = request::HeaderRules::compile(route)?;
        let origins = route.proxy_host.as_deref().map(|host| {
            let host: Arc<str> = Arc::from(host);
            group
                .nodes
                .iter()
                .map(|node| {
                    let mut origin = node.as_ref().clone();
                    Arc::make_mut(&mut origin.key).proxy_host = Some(host.clone());
                    Arc::new(origin)
                })
                .collect()
        });
        Ok(Self {
            connect_timeout: route.proxy_connect_timeout_ms.map(Duration::from_millis),
            response_timeout_ms: route.proxy_response_timeout_ms,
            origins,
            headers,
        })
    }

    fn origin(route: Option<&Self>, group: &Group, index: usize) -> Arc<Origin> {
        let nodes = route
            .and_then(|r| r.origins.as_deref())
            .unwrap_or(&group.nodes);
        nodes[index].clone()
    }
}

/// One worker's HTTP and WebSocket upstreams. Clones share scheduling and health.
/// Construction binds Core TLS handles. DNS and I/O run on the worker.
/// Only a restrictive worker Host policy bound by `on_worker_start` enables
/// forwarding matching authorities in X-Forwarded-Host.
#[derive(Debug, Clone)]
pub struct ReverseProxyHandler {
    version: ProxyHttpVersion,
    websocket: Option<WebSocketUpstream>,
    overrides: Option<Arc<RouteOverrides>>,
    reserve_compression: bool,
    group: Arc<Group>,
    region: Option<shared::Key>,
    forwarded_hosts: OnceLock<crate::router::HostIndex>,
    worker_limit: OnceLock<Arc<WorkerLimit>>,
}

fn route_nodes(route: &crate::RouteConfig) -> Result<std::borrow::Cow<'_, [ProxyBackend]>, String> {
    use std::borrow::Cow;
    match (&route.proxy_pass, &route.proxy_backends) {
        (Some(address), None) => {
            let mut backend = ProxyBackend::new(address);
            backend.max_in_flight = route
                .proxy_max_in_flight
                .unwrap_or_else(default_group_limit);
            Ok(Cow::Owned(vec![backend]))
        }
        (None, Some(nodes)) => Ok(Cow::Borrowed(nodes)),
        _ => Err("configure exactly one of proxy_pass and proxy_backends".into()),
    }
}

fn parse_nodes(
    backends: &[ProxyBackend],
    options: Option<&ProxyTlsConfig>,
    health: Option<&ProxyHealthConfig>,
) -> Result<Vec<Upstream>, String> {
    if !(1..=balance::MAX_NODES).contains(&backends.len()) {
        return Err("proxy_backends requires 1 to 64 nodes".into());
    }
    if let Some(policy) = health {
        policy.validate()?;
    }
    if let Some(options) = options {
        options
            .validate_structure()
            .map_err(|e| format!("proxy_tls.{e}"))?;
    }
    let mut unique = std::collections::BTreeSet::new();
    let mut secure = None;
    let mut nodes = Vec::with_capacity(backends.len());
    for (index, backend) in backends.iter().enumerate() {
        let validate = || -> Result<Upstream, String> {
            if backend.weight == 0 {
                return Err("weight must be positive".into());
            }
            validate_proxy_limit("max_in_flight", backend.max_in_flight)?;
            let upstream = Upstream::parse(&backend.address, backend.tls.as_ref().or(options))?;
            if let Some(tls) = &upstream.tls {
                tls.identity(&upstream.host)
                    .map_err(|e| format!("proxy_tls.{e}"))?;
            }
            Ok(upstream)
        };
        let node = validate().map_err(|e| format!("proxy backend [{index}]: {e}"))?;
        // A failed HTTPS handshake must never cause a plaintext fallback.
        if *secure.get_or_insert(node.tls.is_some()) != node.tls.is_some() {
            return Err("proxy_backends cannot mix HTTP and HTTPS".into());
        }
        if !unique.insert(node.authority()) {
            return Err(format!("duplicate proxy backend [{}]", node.authority()));
        }
        nodes.push(node);
    }
    Ok(nodes)
}

impl ReverseProxyHandler {
    /// Select the protocol for ordinary requests independently of WebSocket upgrades.
    pub fn with_http_version(mut self, version: ProxyHttpVersion) -> Result<Self, String> {
        self.validate_version(version)?;
        self.version = version;
        Ok(self)
    }

    pub(crate) fn with_route_options(mut self, route: &crate::RouteConfig) -> Result<Self, String> {
        self = self.with_http_version(route.proxy_http_version.unwrap_or_default())?;
        if route.has_proxy_overrides() {
            self.overrides = Some(Arc::new(RouteOverrides::bind(route, &self.group)?));
        }
        self.reserve_compression = route
            .compression
            .is_some_and(crate::CompressionConfig::enabled);
        if route.websocket {
            self =
                self.with_websocket_upstream(route.websocket_upstream_version.unwrap_or_default())?;
        }
        Ok(self)
    }

    /// Allow validated WebSocket upgrades in addition to ordinary HTTP.
    /// Each upgrade uses a fresh upstream connection, never the idle pool.
    pub fn with_websocket(mut self) -> Self {
        self.websocket = Some(WebSocketUpstream::V1);
        self
    }

    /// Enable WebSocket proxying with a specific upstream handshake protocol.
    pub fn with_websocket_upstream(mut self, version: WebSocketUpstream) -> Result<Self, String> {
        self.validate_version(version)?;
        self.websocket = Some(version);
        Ok(self)
    }

    fn validate_version(&self, version: ProxyHttpVersion) -> Result<(), String> {
        if version == ProxyHttpVersion::V3 && self.group.nodes.iter().any(|node| node.tls.is_none())
        {
            return Err(multiplexed::TLS_REQUIRED.into());
        }
        Ok(())
    }

    /// Connect to a plaintext HTTP endpoint.
    pub fn new(upstream: RemoteEndpoint) -> Self {
        let origin = Origin {
            key: Arc::new(PoolKey {
                site: None,
                authority: upstream.address().to_string().into(),
                proxy: None,
                proxy_host: None,
                tls: None,
            }),
            target: Target::Fixed(Arc::from([upstream])),
            weight: 1,
            max_in_flight: default_group_limit(),
            tls: None,
        };
        Self {
            version: ProxyHttpVersion::V1,
            websocket: None,
            overrides: None,
            reserve_compression: false,
            region: None,
            forwarded_hosts: OnceLock::new(),
            worker_limit: OnceLock::new(),
            group: Group::new(vec![origin], None, default_group_limit(), Policy::default()),
        }
    }

    /// Accept `host:port`, `http://host[:port]` or `https://host[:port]`.
    /// On Unix, `unix:/absolute/path` selects a local stream socket.
    /// The `ws` and `wss` aliases select the same transports as HTTP and HTTPS.
    /// Call [`Self::with_websocket`] to enable upgrades on the handler.
    pub fn from_authority(value: &str) -> Result<Self, String> {
        Self::from_upstream(value, None)
    }

    /// HTTPS uses system trust roots by default. Supplying a policy also
    /// enables TLS for a bare host:port, including IP literals.
    pub fn from_upstream(value: &str, options: Option<&ProxyTlsConfig>) -> Result<Self, String> {
        let mut backend = ProxyBackend::new(value);
        backend.max_in_flight = default_group_limit();
        Self::from_backends(&[backend], options, None)
    }

    pub(crate) fn validate_group(group: &crate::UpstreamConfig) -> Result<(), String> {
        validate_proxy_limit("max_in_flight", group.max_in_flight)?;
        parse_nodes(&group.backends, group.tls.as_ref(), group.health.as_ref())?;
        Ok(())
    }

    pub(crate) fn validate_quic_group(group: &crate::UpstreamConfig) -> Result<(), String> {
        // Group validation has already ruled out mixed secure/plaintext nodes.
        let first = group.backends.first().ok_or("empty HTTP upstream")?;
        let node = Upstream::parse(&first.address, first.tls.as_ref().or(group.tls.as_ref()))?;
        if node.tls.is_none() {
            return Err(multiplexed::TLS_REQUIRED.into());
        }
        Ok(())
    }

    pub(crate) fn validate_route(route: &crate::RouteConfig) -> Result<(), String> {
        validate_proxy_limit(
            "proxy_max_in_flight",
            route
                .proxy_max_in_flight
                .unwrap_or_else(default_group_limit),
        )?;
        let nodes = parse_nodes(
            &route_nodes(route)?,
            route.proxy_tls.as_ref(),
            route.proxy_health.as_ref(),
        )?;
        if route.requires_quic() && nodes.iter().any(|node| node.tls.is_none()) {
            return Err(multiplexed::TLS_REQUIRED.into());
        }
        Ok(())
    }

    pub(crate) fn from_named(
        name: &str,
        config: &crate::UpstreamConfig,
        scope: Option<ProxyScope>,
        group_version: ProxyHttpVersion,
        contexts: &TlsContextManager,
    ) -> Result<Self, String> {
        let mut proxy = Self::build_in_scope(
            contexts,
            scope,
            &config.backends,
            config.tls.as_ref(),
            config.health.as_ref(),
            config.max_in_flight,
            Policy {
                send_proxy_protocol: config.send_proxy_protocol,
                balance: config.balance,
                hash_key: config.hash_key.as_deref(),
                sticky_cookie: config.sticky_cookie.as_deref(),
            },
        )?;
        proxy.region = Some(shared::named(name, config, group_version));
        Ok(proxy)
    }

    pub(crate) fn from_route(
        route: &crate::RouteConfig,
        scope: Option<ProxyScope>,
        contexts: &TlsContextManager,
    ) -> Result<Self, String> {
        let region = shared::inline(route, scope.as_ref());
        let mut proxy = Self::build_in_scope(
            contexts,
            scope,
            &route_nodes(route)?,
            route.proxy_tls.as_ref(),
            route.proxy_health.as_ref(),
            route
                .proxy_max_in_flight
                .unwrap_or_else(default_group_limit),
            Policy {
                send_proxy_protocol: route.send_proxy_protocol.unwrap_or_default(),
                balance: route.proxy_balance.unwrap_or_default(),
                hash_key: route.proxy_hash_key.as_deref(),
                sticky_cookie: route.proxy_sticky_cookie.as_deref(),
            },
        )?;
        proxy.region = Some(region);
        proxy.with_route_options(route)
    }

    /// Select healthy origins by smooth weighted round-robin. A per-node
    /// TLS policy replaces the route policy. A health path enables active GETs.
    pub fn from_backends(
        backends: &[ProxyBackend],
        options: Option<&ProxyTlsConfig>,
        health: Option<&ProxyHealthConfig>,
    ) -> Result<Self, String> {
        Self::from_backends_with_limit(backends, options, health, default_group_limit())
    }

    /// As `from_backends`, with an explicit per-worker group capacity.
    pub fn from_backends_with_limit(
        backends: &[ProxyBackend],
        options: Option<&ProxyTlsConfig>,
        health: Option<&ProxyHealthConfig>,
        max_in_flight: usize,
    ) -> Result<Self, String> {
        Self::build_in_scope(
            &TlsContextManager::default(),
            None,
            backends,
            options,
            health,
            max_in_flight,
            Policy::default(),
        )
    }

    fn build_in_scope(
        contexts: &TlsContextManager,
        scope: Option<ProxyScope>,
        backends: &[ProxyBackend],
        options: Option<&ProxyTlsConfig>,
        health: Option<&ProxyHealthConfig>,
        max_in_flight: usize,
        policy: Policy<'_>,
    ) -> Result<Self, String> {
        policy
            .balance
            .validate(policy.hash_key, policy.sticky_cookie)?;
        validate_proxy_limit("max_in_flight", max_in_flight)?;
        let scope = scope.map(Arc::new);
        let nodes = parse_nodes(backends, options, health)?
            .into_iter()
            .zip(backends)
            .enumerate()
            .map(|(index, (node, backend))| {
                node.build(
                    backend.weight,
                    backend.max_in_flight,
                    scope.clone(),
                    contexts,
                )
                .map_err(|e| format!("proxy backend [{index}]: {e}"))
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self {
            version: ProxyHttpVersion::V1,
            websocket: None,
            overrides: None,
            reserve_compression: false,
            region: None,
            forwarded_hosts: OnceLock::new(),
            worker_limit: OnceLock::new(),
            group: Group::new(nodes, health, max_in_flight, policy),
        })
    }

    fn start(&self, request: &Request, streaming: bool) -> Result<Box<Relay>, u16> {
        self.prepare_relay(request, streaming, false)
    }

    fn prepare_relay(
        &self,
        request: &Request,
        streaming: bool,
        upgrade: bool,
    ) -> Result<Box<Relay>, u16> {
        let now = Instant::now();
        let version = if upgrade {
            self.websocket.ok_or(501u16)?
        } else {
            self.version
        };
        let multiplexed = version != ProxyHttpVersion::V1;
        let route = self.overrides.as_deref();
        let prepared = if upgrade && multiplexed {
            request::prepare_extended(request)?
        } else if upgrade {
            request::prepare_websocket(request)?
        } else {
            request::prepare(request, streaming)?
        }
        .with_rules(route.and_then(|r| r.headers.as_ref()))?;
        let bound = self.worker_limit.get();
        let worker_slot = bound.map(|limit| limit.acquire()).transpose()?;
        // The request keeps its group slot while waiting for shared state
        // and between attempts. Only the backend slot changes on failover.
        let reject = || bound.map_or(503, |limit| limit.reject());
        let group_slot = self.group.acquire().ok_or_else(reject)?;
        let preference = self
            .group
            .affinity
            .prepare(request, self.reserve_compression);
        let (selected, pending) = match self.group.select_for(
            0,
            now,
            &preference,
            route.and_then(|r| r.response_timeout_ms),
        ) {
            Ok(Some(selected)) => (Some(selected), None),
            Ok(None) | Err(Access::Failed) => return Err(503),
            Err(Access::Full) => return Err(reject()),
            // No request bytes can leave until the initial selection succeeds.
            Err(Access::Busy) => (None, Some((self.group.clone(), 503))),
        };
        let index = selected.as_ref().map_or(0, |s| s.index);
        let origin = RouteOverrides::origin(route, &self.group, index)
            .for_request(self.group.send_proxy_protocol, request);
        let forward_trailers = prepared.accepts_trailers();
        let poolable = !prepared.private && (!upgrade || multiplexed) && origin.key.can_pool();
        let (upload, host_offset, opening) = if multiplexed {
            let remaining = prepared.remaining();
            let fields = prepared.fields(origin.tls.is_some(), self.forwarded_hosts.get())?;
            (
                RequestBody {
                    remaining,
                    ..Default::default()
                },
                0,
                Some(multiplexed::Opening::new(version, fields)),
            )
        } else {
            let head = prepared.encode(origin.authority(), self.forwarded_hosts.get())?;
            (
                RequestBody {
                    output: head.bytes,
                    remaining: head.remaining,
                    chunked: head.chunked,
                    ..Default::default()
                },
                head.host_offset,
                None,
            )
        };
        let connect_timeout = route.and_then(|r| r.connect_timeout);
        let setup_deadline = now
            + connect_timeout.unwrap_or_else(|| {
                ConnectOptions::default().timeout() + self.group.handshake_budget
            });
        let dial = Dial::for_route(
            now,
            setup_deadline,
            selected.as_ref().map_or(1, |s| s.eligible),
            connect_timeout,
        );
        Ok(Box::new(Relay {
            origin,
            overrides: self.overrides.clone(),
            dial,
            preference,
            tried: if selected.is_some() { 1u64 << index } else { 0 },
            selected,
            worker_slot,
            group_slot: Some(group_slot),
            body_timeout: None,
            pending,
            setup_deadline,
            socket: None,
            started: false,
            decoder: Decoder::new(request.method == "HEAD"),
            opening,
            host_offset,
            head_len: upload.output.len(),
            upload,
            continuation: None,
            trailers: None,
            forward_trailers,
            poolable,
        }))
    }
}

impl Handler for ReverseProxyHandler {
    fn websocket(&self, ctx: &HttpContext) -> Result<crate::websocket::Upgrade, Response> {
        let version = self.websocket.ok_or_else(|| Response::empty(501))?;
        let upstream = (version == WebSocketUpstream::V1 && ctx.version.is_multiplexed())
            .then(|| crate::websocket::handshake::upstream_request(ctx))
            .transpose()
            .map_err(Response::empty)?;
        let mut relay = self
            .prepare_relay(upstream.as_deref().unwrap_or(ctx), false, true)
            .map_err(Response::empty)?;
        relay.preference.reserve_response_headers(ctx);
        ctx.start_upstream();
        Ok(crate::websocket::Upgrade {
            target: crate::websocket::Target::Proxy { relay, upstream },
            protocol: None,
        })
    }

    fn on_worker_start(&self, worker: &ExchangeContext) -> Result<(), String> {
        let hosts = self
            .forwarded_hosts
            .get_or_init(|| worker.forwarded_hosts.clone());
        if hosts != &worker.forwarded_hosts {
            return Err("cannot share a reverse proxy across different Host policies".into());
        }
        let limit = self.worker_limit.get_or_init(|| worker.proxy_limit.clone());
        if !Arc::ptr_eq(limit, &worker.proxy_limit) {
            return Err("cannot share a reverse proxy across different worker contexts".into());
        }
        if let (Some(shared), Some(name)) = (&worker.shared, &self.region) {
            self.group.bind(shared, name)?;
        }
        if self.group.policy.path.is_some() {
            worker
                .checks
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .register(&self.group, self.version);
        }
        Ok(())
    }

    fn begin_body(&self, ctx: &HttpContext) -> Result<BodyMode, u16> {
        let mut relay = self.start(ctx, true)?;
        relay.preference.reserve_response_headers(ctx);
        ctx.start_upstream();
        Ok(BodyMode::Exchange(relay))
    }

    fn respond(&self, ctx: &HttpContext) -> Reply {
        // Usually bodyless. A wrapping handler may also delegate here after
        // buffering a complete body. Never emit framing for bytes we lack.
        let pending = self.start(ctx, false).and_then(|mut exchange| {
            exchange.preference.reserve_response_headers(ctx);
            if exchange
                .upload
                .remaining
                .is_some_and(|n| n != ctx.body.len())
            {
                return Err(400);
            }
            if !ctx.body.is_empty() {
                exchange.chunk(&ctx.body)?;
            }
            Ok(exchange)
        });
        match pending {
            Ok(exchange) => {
                ctx.start_upstream();
                Reply::Pending(exchange)
            }
            Err(status) => Response {
                status,
                headers: vec![],
                body: Default::default(),
            }
            .into(),
        }
    }
}

#[cfg(windows)]
thread_local! {
    // Reuse one full-sized, drained batch across uploads. Short writes keep
    // ownership and the entire charge on the relay until the last byte leaves.
    static UPLOAD_BATCH: std::cell::Cell<Vec<u8>> = const { std::cell::Cell::new(Vec::new()) };
}

/// A successful switch retains all four reservations for the socket's lifetime.
pub(crate) struct Peer {
    socket: multiplexed::Connection,
    _worker: Permit,
    _group: Permit,
    _selected: Selection,
}

pub(crate) enum RelayPoll {
    Http(ExchangePoll),
    Switched {
        peer: Box<Peer>,
        headers: Vec<crate::Header>,
        tail: Vec<u8>,
    },
}

pub(crate) struct Relay {
    origin: Arc<Origin>,
    overrides: Option<Arc<RouteOverrides>>,
    selected: Option<Selection>,
    worker_slot: Option<Permit>,
    group_slot: Option<Permit>,
    body_timeout: Option<Arc<AtomicBool>>,
    pending: Option<(Arc<Group>, u16)>,
    preference: Preference,
    tried: u64,
    setup_deadline: Instant,
    host_offset: usize,
    head_len: usize,
    dial: Dial,
    socket: Option<Socket>,
    opening: Option<Box<multiplexed::Opening>>,
    started: bool,
    decoder: Decoder,
    upload: RequestBody,
    continuation: Option<Box<dyn Exchange>>,
    trailers: Option<crate::ResponseTrailers>,
    forward_trailers: bool,
    poolable: bool,
}

struct Http1Output<'a> {
    hint: &'a mut Option<crate::Http1BodyHint>,
    body: Option<&'a mut Option<Vec<u8>>>,
}

fn local_pressure(error: &io::Error) -> bool {
    if error.kind() == io::ErrorKind::OutOfMemory {
        return true;
    }
    #[cfg(unix)]
    return matches!(
        error.raw_os_error(),
        Some(
            libc::EMFILE
                | libc::ENFILE
                | libc::ENOBUFS
                | libc::ENOMEM
                | libc::EAGAIN
                | libc::ENOSPC
                // A TCP connect with no local bind can exhaust ephemeral ports.
                | libc::EADDRNOTAVAIL
        )
    );
    #[cfg(windows)]
    return matches!(error.raw_os_error(), Some(10024 | 10049 | 10055)); // WSAEMFILE, WSAEADDRNOTAVAIL, WSAENOBUFS
    #[cfg(not(any(unix, windows)))]
    false
}

fn gateway_error(error: io::Error) -> u16 {
    if local_pressure(&error) {
        503
    } else if error.kind() == io::ErrorKind::TimedOut {
        504
    } else {
        502
    }
}

impl Exchange for Relay {
    fn prepare_cache(&mut self, veto: Arc<AtomicBool>) {
        // A cache hit would bypass affinity, including when a full response
        // head prevents us from issuing the first routing cookie.
        if matches!(self.preference, Preference::Sticky { .. })
            || self
                .overrides
                .as_ref()
                .and_then(|r| r.headers.as_ref())
                .is_some_and(|h| h.bypass_cache)
        {
            veto.store(true, Ordering::Relaxed);
            return;
        }
        if let Some(opening) = &mut self.opening {
            opening.cache_veto = Some(veto);
        } else {
            self.decoder.prepare_cache(veto);
        }
    }

    #[cfg(any(windows, target_os = "linux"))]
    fn large_http1_uploads(&self) -> bool {
        self.opening.is_none() && self.origin.tls.is_none() && self.upload.output.is_empty()
    }

    fn uses_proxy_timeouts(&self) -> bool {
        true
    }

    fn proxy_response_timeout_ms(&self) -> Option<u64> {
        self.overrides.as_ref().and_then(|r| r.response_timeout_ms)
    }

    fn buffered_bytes(&self) -> usize {
        (self.upload.buffered_bytes() + self.decoder.buffered_bytes())
            .saturating_add(self.dial.buffered_bytes())
            .saturating_add(self.preference.buffered_bytes())
            .saturating_add(self.opening.as_ref().map_or(0, |o| o.buffered_bytes()))
    }

    fn chunk(&mut self, bytes: &[u8]) -> Result<(), u16> {
        self.upload.chunk(bytes)
    }

    fn trailers(&mut self, fields: Vec<crate::Header>) -> Result<(), u16> {
        if !self.upload.chunked && self.opening.is_none() {
            return Err(400);
        }
        self.upload.trailers(fields)
    }

    fn take_upload(&mut self) -> Option<Box<dyn Exchange>> {
        self.continuation.take()
    }

    fn take_response_trailers(&mut self) -> Option<crate::ResponseTrailers> {
        self.trailers.take()
    }

    fn poll(
        &mut self,
        worker: &ExchangeContext,
        waker: &Waker,
        complete: bool,
    ) -> Result<ExchangePoll, u16> {
        self.poll_request(worker, waker, complete, None)
    }

    fn poll_http1(
        &mut self,
        worker: &ExchangeContext,
        waker: &Waker,
        complete: bool,
        hint: &mut Option<crate::Http1BodyHint>,
    ) -> Result<ExchangePoll, u16> {
        self.poll_request(
            worker,
            waker,
            complete,
            Some(Http1Output { hint, body: None }),
        )
    }

    #[cfg(windows)]
    fn poll_tls_http1(
        &mut self,
        worker: &ExchangeContext,
        waker: &Waker,
        hint: &mut Option<crate::Http1BodyHint>,
        body: &mut Option<Vec<u8>>,
    ) -> Result<ExchangePoll, u16> {
        self.poll_plain_http1(worker, waker, hint, &mut None, body)
    }

    #[cfg(any(target_os = "linux", target_os = "macos", windows))]
    fn poll_plain_http1(
        &mut self,
        worker: &ExchangeContext,
        waker: &Waker,
        hint: &mut Option<crate::Http1BodyHint>,
        _: &mut Option<Box<crate::static_files::Transfer>>,
        body: &mut Option<Vec<u8>>,
    ) -> Result<ExchangePoll, u16> {
        self.poll_request(
            worker,
            waker,
            true,
            Some(Http1Output {
                hint,
                body: Some(body),
            }),
        )
    }

    fn upstream_timeout(&mut self) {
        if let Some(selected) = self.selected.take() {
            selected.report(false, Instant::now());
        }
    }

    fn take_body_timeout(&mut self) -> Option<Arc<AtomicBool>> {
        self.body_timeout.take()
    }
}

impl Relay {
    fn poll_request(
        &mut self,
        worker: &ExchangeContext,
        waker: &Waker,
        complete: bool,
        http1: Option<Http1Output<'_>>,
    ) -> Result<ExchangePoll, u16> {
        // Custom handlers may delegate without forwarding on_worker_start.
        // Health probes call poll_once directly and have their own limit.
        if self.worker_slot.is_none() {
            self.worker_slot = Some(worker.proxy_limit.acquire()?);
        }
        match self.poll_once(worker, waker, complete, http1) {
            Err(status @ 502..=504) => self.on_failure(status),
            result => result,
        }
    }

    fn on_failure(&mut self, status: u16) -> Result<ExchangePoll, u16> {
        let Some(selected) = self.selected.take() else {
            return Err(status);
        };
        let now = Instant::now();
        let group = selected.group.clone();
        // Retrying another origin consumes the same scarce local resources.
        // Drop also returns a half-open trial without a health verdict.
        if status == 503 {
            return Err(status);
        }
        selected.report(false, now);
        // Even one accepted byte (including a queued TLS write) commits the
        // request. Never replay an upload or an operation with side effects.
        // A sole backend has no retry target. Finish now so another request
        // can acquire its slot without waiting for a redundant scheduling turn.
        if self.started || now >= self.setup_deadline || group.nodes.len() == 1 {
            return Err(status);
        }
        self.socket = None;
        self.dial.cancel();
        if let Some(opening) = &mut self.opening {
            opening.cancel();
        }
        self.pending = Some((group, status));
        Ok(ExchangePoll::Yield)
    }

    fn select_pending(
        &mut self,
        worker: &ExchangeContext,
        group: Arc<Group>,
        status: u16,
    ) -> Result<Option<ExchangePoll>, u16> {
        let now = Instant::now();
        if now >= self.setup_deadline {
            return Err(504);
        }
        let next = match group.select_for(
            self.tried,
            now,
            &self.preference,
            self.proxy_response_timeout_ms(),
        ) {
            Ok(Some(selected)) => selected,
            Ok(None) => return Err(status),
            Err(Access::Failed) => return Err(503),
            Err(Access::Full) => return Err(worker.proxy_limit.reject()),
            Err(Access::Busy) => {
                self.pending = Some((group, status));
                return Ok(Some(ExchangePoll::Wait(Some(
                    now + Duration::from_millis(1),
                ))));
            }
        };
        let route = self.overrides.as_deref();
        let origin = RouteOverrides::origin(route, &group, next.index)
            .with_proxy(self.origin.key.proxy.clone());
        // The encoder recorded the exact span of the synthetic Host. Retain
        // all other header and body bytes, including buffered chunk framing.
        if self.opening.is_none() && self.origin.authority() != origin.authority() {
            let old_len = self.origin.authority().len();
            self.head_len = self.head_len - old_len + origin.authority().len();
            if self.head_len > request::MAX_HEAD_BYTES {
                return Err(431);
            }
            self.upload.output.splice(
                self.host_offset..self.host_offset + old_len,
                origin.authority().bytes(),
            );
        }
        self.socket = None;
        self.origin = origin;
        self.tried |= 1u64 << next.index;
        self.dial = Dial::for_route(
            now,
            self.setup_deadline,
            next.eligible,
            route.and_then(|r| r.connect_timeout),
        );
        self.selected = Some(next);
        Ok(None)
    }

    fn poll_once(
        &mut self,
        worker: &ExchangeContext,
        waker: &Waker,
        complete: bool,
        http1: Option<Http1Output<'_>>,
    ) -> Result<ExchangePoll, u16> {
        match self.poll_relay(worker, waker, complete, http1, None)? {
            RelayPoll::Http(poll) => Ok(poll),
            RelayPoll::Switched { .. } => unreachable!("HTTP decoder rejects 101"),
        }
    }

    pub(crate) fn poll_websocket(
        &mut self,
        worker: &ExchangeContext,
        waker: &Waker,
        ctx: &HttpContext,
        hint: Option<&mut Option<crate::Http1BodyHint>>,
    ) -> Result<RelayPoll, u16> {
        if self.worker_slot.is_none() {
            self.worker_slot = Some(worker.proxy_limit.acquire()?);
        }
        let output = hint.map(|hint| Http1Output { hint, body: None });
        match self.poll_relay(worker, waker, true, output, Some(ctx)) {
            Err(status @ 502..=504) => self.on_failure(status).map(RelayPoll::Http),
            result => result,
        }
    }

    fn poll_relay(
        &mut self,
        worker: &ExchangeContext,
        waker: &Waker,
        complete: bool,
        http1: Option<Http1Output<'_>>,
        upgrade: Option<&HttpContext>,
    ) -> Result<RelayPoll, u16> {
        if complete {
            self.upload.finish()?;
        }
        if let Some((group, status)) = self.pending.take() {
            if let Some(wait) = self.select_pending(worker, group, status)? {
                return Ok(RelayPoll::Http(wait));
            }
        }
        if self.opening.is_some() {
            return self.poll_multiplexed(worker, waker, upgrade);
        }
        let acquiring = self.socket.is_none();
        if acquiring {
            let pooled = self.selected.as_ref().filter(|_| self.poolable);
            self.socket = self.dial.poll(
                &self.origin,
                pooled,
                complete && http1.is_some(),
                false,
                worker,
                waker,
            )?;
            if self.dial.pool_yields != 0 {
                return Ok(RelayPoll::Http(ExchangePoll::Yield));
            }
            if self.socket.is_none() {
                // DNS publication and TCP readiness wake the exchange. The
                // timer bounds the current attempt, including address fallback.
                return Ok(RelayPoll::Http(ExchangePoll::Wait(Some(self.dial.wake_at))));
            }
        }
        let socket = &mut self.socket.as_mut().expect("connected").connection;
        // Never enqueue request bytes before the reactor has authenticated
        // the peer. Handshake progress and deadlines use the same I/O waker.
        if !self.started
            && self.origin.tls.is_some()
            && !socket.tls_ready().map_err(gateway_error)?
        {
            return Ok(RelayPoll::Http(ExchangePoll::Wait(None)));
        }
        let sent_all = complete
            && self.upload.output.is_empty()
            && (self.origin.tls.is_none() || !socket.wants_write());
        // Read early rejections even when the upload is blocked, but never
        // accept a response before sending any part of the current request.
        let head = if self.started {
            let result = match upgrade {
                Some(ctx) => self.decoder.read_websocket_head(socket, ctx),
                None => self.decoder.read_head(socket),
            };
            // An early final head may arrive in several fragments. Remember
            // its first bytes even if the last CRLF follows a full upload.
            if !sent_all && self.decoder.has_partial_head() {
                self.poolable = false;
            }
            match result {
                Ok(head) => head,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {
                    return Ok(RelayPoll::Http(ExchangePoll::Yield));
                }
                Err(e) => return Err(gateway_error(e)),
            }
        } else {
            None
        };
        if let Some(mut head) = head {
            if let Some(selected) = &self.selected {
                selected.apply_cookie(&self.preference, head.status, &mut head.headers);
            }
            if head.status == 101 {
                if upgrade.is_none() || !sent_all {
                    return Err(502);
                }
                // The transport emits 101 (Upgrade) or 200 (extended CONNECT)
                // before forwarding any coalesced frames.
                socket.set_interest(false, false);
                let mut selected = self.selected.take().expect("selected websocket backend");
                selected.record(true, Instant::now());
                let peer = Box::new(Peer {
                    socket: multiplexed::Connection::Upgrade(
                        self.socket.take().expect("upgraded socket"),
                    ),
                    _worker: self.worker_slot.take().expect("worker reservation"),
                    _group: self.group_slot.take().expect("group reservation"),
                    _selected: selected,
                });
                return Ok(RelayPoll::Switched {
                    peer,
                    headers: head.headers,
                    tail: self.decoder.take_websocket_tail(),
                });
            }
            let mut selected = self.selected.take();
            if head.status >= 500 {
                if let Some(attempt) = &mut selected {
                    attempt.record(false, Instant::now());
                }
            }
            let body_hint = self.decoder.prepare_reader(http1.is_some());
            // A fully buffered HTTP/1 body needs no more socket reads.
            // Preserve the existing watch for the idle pool, but allow at
            // most one wake if the peer sends data or FIN before handoff.
            let buffered_http1 = matches!(body_hint, Some(crate::Http1BodyHint::Complete));
            let keep_watch = self.poolable && sent_all && buffered_http1;
            socket.set_interest_once(keep_watch, false);
            if let Some(out) = http1 {
                *out.hint = body_hint;
                if let Some(body) = out.body {
                    // The driver pays for the prefetch. The reader must
                    // still finish any remainder before returning the socket.
                    *body = self.decoder.take_large_body();
                    if body.is_some() {
                        *out.hint = None;
                    }
                }
                #[cfg(windows)]
                if out.hint.is_none() {
                    *out.hint = self.decoder.track_prefix();
                }
            }
            // A complete HTTP/1 prefix needs no more upstream reads, even
            // though completion and socket reuse still require consumption.
            self.body_timeout = (!buffered_http1
                && head.status < 500
                && selected.as_ref().is_some_and(Selection::managed)
                && !self.decoder.complete())
            .then(Arc::default);
            let duplex = !sent_all
                && head.status < 300
                && upgrade.is_none()
                && !self.decoder.body_buffered()
                && crate::response::send_body(head.status, head.length, self.decoder.head_request);
            if self.forward_trailers && head.length.is_none() {
                self.trailers = self.decoder.capture_trailers();
                if let Some(slot) = &mut self.trailers {
                    slot.declare(head.declaration);
                }
            }
            let body = UpstreamBody {
                read_blocked: false,
                write_blocked: false,
                keep_watch,
                selected,
                _worker_slot: self.worker_slot.take(),
                _group_slot: self.group_slot.take(),
                timeout: self.body_timeout.clone(),
                socket: self.socket.take(),
                return_to: (self.poolable && sent_all)
                    .then(|| (worker.upstreams.clone(), self.origin.key.clone())),
                decoder: std::mem::replace(&mut self.decoder, Decoder::new(false)),
            };
            let buffered_bytes = body.decoder.buffered_bytes();
            let response = if duplex {
                let shared = Arc::new(std::sync::Mutex::new(body));
                self.continuation = Some(Upload::take(self, Destination::Http1(shared.clone())));
                StreamResponse::new(
                    head.status,
                    head.headers,
                    head.length,
                    upload::Reader(shared),
                )
            } else {
                StreamResponse::new(head.status, head.headers, head.length, body)
            };
            return Ok(RelayPoll::Http(ExchangePoll::Ready {
                buffered_bytes,
                response,
            }));
        }
        let end = self.upload.output.len();
        if self.upload.sent < end {
            match socket.write(&self.upload.output[self.upload.sent..end]) {
                Ok(n) if n > 0 => {
                    self.started = true;
                    self.upload.sent += n;
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {
                    return Ok(RelayPoll::Http(ExchangePoll::Yield));
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    socket.set_interest_once(true, true);
                    return Ok(RelayPoll::Http(ExchangePoll::Wait(None)));
                }
                Err(e) if local_pressure(&e) => return Err(503),
                // The peer can close between the pool probe and our write.
                // Reconnect once only if the kernel accepted zero bytes.
                _ if self.dial.reused && !self.started => {
                    self.dial.reused = false;
                    self.socket = None;
                    return Ok(RelayPoll::Http(ExchangePoll::Yield));
                }
                Ok(_) => return Err(502),
                Err(e) => return Err(gateway_error(e)),
            }
            if self.upload.sent < end {
                // A successful short write is progress, not EAGAIN. A
                // continuously writable edge-triggered socket need not
                // signal again. Retry on a bounded continuation first.
                #[cfg(target_os = "linux")]
                if self.origin.tls.is_none() {
                    return Ok(RelayPoll::Http(ExchangePoll::Yield));
                }
                socket.set_interest_once(true, true);
                return Ok(RelayPoll::Http(ExchangePoll::Wait(None)));
            }
            self.upload.output.clear();
            self.upload.sent = 0;
            #[cfg(windows)]
            if end == crate::v1::SOCKET_CHUNK
                && self.upload.output.capacity() == end
                && !self.upload.chunked
                && self.upload.remaining.is_some()
                && self.origin.tls.is_none()
            {
                UPLOAD_BATCH.set(std::mem::take(&mut self.upload.output));
            }
        }
        // A successful TLS write only queues plaintext. Drain ciphertext
        // before pulling another batch from the downstream request body.
        if self.origin.tls.is_some() {
            match socket.flush() {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    return Ok(RelayPoll::Http(ExchangePoll::Wait(None)));
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {
                    return Ok(RelayPoll::Http(ExchangePoll::Yield));
                }
                Err(e) => return Err(gateway_error(e)),
            }
        }
        // Once an HTTP/1 upload is complete the worker polls each head
        // notification. Keep the read watch through fragmented heads and
        // pool handoff. Other waits can be stalled by downstream pressure.
        if complete && http1.is_some() {
            // Dial and pool checkout both install a persistent read watch.
            // A first plaintext write that completed without yielding hasn't
            // changed it. A resumed write may still have a one-shot watch.
            if !acquiring || self.origin.tls.is_some() {
                socket.set_interest(true, false);
            }
        } else {
            socket.set_interest_once(true, false);
        }
        if complete {
            crate::wire::release(
                &crate::wire::REQUEST,
                std::mem::take(&mut self.upload.output),
            );
            Ok(RelayPoll::Http(ExchangePoll::Wait(None)))
        } else {
            Ok(RelayPoll::Http(ExchangePoll::Receive))
        }
    }
}

struct UpstreamBody {
    read_blocked: bool,
    write_blocked: bool,
    keep_watch: bool,
    selected: Option<Selection>,
    _worker_slot: Option<Permit>,
    _group_slot: Option<Permit>,
    timeout: Option<Arc<AtomicBool>>,
    socket: Option<Socket>,
    return_to: Option<(Arc<Pool>, Arc<PoolKey>)>,
    decoder: Decoder,
}

impl Read for UpstreamBody {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        let socket = &mut self.socket.as_mut().expect("active response").connection;
        let result = self.decoder.read_body(socket, out);
        if let Err(error) = &result {
            if !matches!(
                error.kind(),
                io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
            ) && !local_pressure(error)
            {
                if let Some(attempt) = self.selected.take() {
                    attempt.report(false, Instant::now());
                }
            }
        }
        // One wake suffices even if client flow control delays the next read.
        if !self.keep_watch {
            self.read_blocked = matches!(&result, Err(e) if e.kind() == io::ErrorKind::WouldBlock);
            socket.set_interest_once(self.read_blocked, self.write_blocked);
        }
        result
    }
}

impl Drop for UpstreamBody {
    fn drop(&mut self) {
        // The transport may drop without a final read for HEAD, zero length
        // and the last fixed-length block. Cancellation never implies EOF.
        if let Some(mut attempt) = self.selected.take().filter(Selection::managed) {
            if self.decoder.complete() {
                attempt.complete(true, Instant::now);
            } else if self
                .timeout
                .as_ref()
                .is_some_and(|flag| flag.load(Ordering::Acquire))
            {
                attempt.report(false, Instant::now());
            }
        }
        if self.decoder.reusable() {
            if let (Some(socket), Some((pool, key))) = (self.socket.take(), self.return_to.take()) {
                pool.put(key, socket);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Version;
    use crate::v1::parser::{ParseLimits, parse_request};
    use std::net::TcpListener;

    pub(super) fn test_request() -> Request {
        parse_request(
            b"GET / HTTP/1.1\r\nHost: edge.test\r\n\r\n",
            ParseLimits {
                max_header_bytes: 1024,
                max_body_bytes: 0,
            },
        )
        .unwrap()
        .unwrap()
        .request
    }

    #[test]
    fn proxy_route_host_and_connect_budget_survive_failover_without_changing_group() {
        let config = crate::HttpConfig::parse(Some(
            &toml::from_str(
                r#"
            [[routes]]
            proxy_backends = [{address="127.0.0.1:80"}, {address="127.0.0.1:8081"}]
            proxy_host = "app.example:9443"
            proxy_connect_timeout_ms = 24000
            proxy_response_timeout_ms = 100
        "#,
            )
            .unwrap(),
        ))
        .unwrap();
        let worker = ExchangeContext::new(
            aeg_maia::net::Connector::new(),
            aeg_maia::timer::TimerService::new(),
            &config,
        );
        let handler =
            ReverseProxyHandler::from_route(&config.routes[0], None, &Default::default()).unwrap();
        let start = Instant::now();
        let mut relay = handler.start(&test_request(), false).unwrap();
        let end = relay.setup_deadline;
        assert!(end >= start + Duration::from_secs(24));
        assert!(end <= Instant::now() + Duration::from_secs(24));
        // Each eligible node gets a share, without the legacy five-second cap.
        assert!(relay.dial.deadline >= start + Duration::from_secs(12));
        assert_eq!(relay.dial.deadline, relay.dial.setup_deadline);
        assert!(relay.dial.deadline < end);
        let head = relay.upload.output.clone();
        assert!(
            std::str::from_utf8(&head)
                .unwrap()
                .contains("\r\nHost: app.example:9443\r\n")
        );
        assert_ne!(relay.origin.key, handler.group.nodes[0].key);
        assert_eq!(handler.group.nodes[0].authority(), "127.0.0.1:80");
        assert!(matches!(relay.on_failure(502), Ok(ExchangePoll::Yield)));
        let (group, status) = relay.pending.take().unwrap();
        assert!(
            relay
                .select_pending(&worker, group, status)
                .unwrap()
                .is_none()
        );
        assert_eq!(relay.origin.key.authority.as_ref(), "127.0.0.1:8081");
        assert_eq!(relay.origin.authority(), "app.example:9443");
        assert_eq!(relay.upload.output, head);
        assert_eq!(relay.dial.deadline, end);
    }

    #[test]
    fn proxy_route_connect_budget_caps_tls_without_changing_identity() {
        let config = crate::HttpConfig::parse(Some(
            &toml::from_str(
                r#"
            [[routes]]
            proxy_pass = "https://127.0.0.1:443"
            proxy_host = "app.example"
            proxy_tls = { verify = false, handshake_timeout_ms = 8000 }
            proxy_connect_timeout_ms = 50
        "#,
            )
            .unwrap(),
        ))
        .unwrap();
        let handler =
            ReverseProxyHandler::from_route(&config.routes[0], None, &Default::default()).unwrap();
        let relay = handler.start(&test_request(), false).unwrap();
        assert!(relay.setup_deadline <= Instant::now() + Duration::from_millis(50));
        assert_eq!(relay.dial.deadline, relay.setup_deadline);
        let node = &handler.group.nodes[0];
        assert_eq!(relay.origin.key.tls, node.key.tls);
        assert_eq!(relay.origin.key.authority, node.key.authority);
        assert_eq!(relay.origin.authority(), "app.example");
        assert_eq!(node.authority(), "127.0.0.1:443");
    }

    #[test]
    fn request_policy_distinguishes_connection_bound_auth_and_hop_te() {
        let handler = ReverseProxyHandler::new(
            RemoteEndpoint::new("127.0.0.1:8080".parse().unwrap()).unwrap(),
        );
        let mut request = test_request();
        let relay = handler.start(&request, false).unwrap();
        assert!(!relay.forward_trailers && relay.poolable);
        for (name, value) in [
            ("TE", "deflate"),
            ("te", "gzip, TRAILERS"),
            ("Authorization", "Bearer abc"),
        ] {
            request.headers.push(crate::Header {
                name: name.into(),
                value: value.into(),
            });
        }
        let relay = handler.start(&request, false).unwrap();
        assert!(relay.forward_trailers && relay.poolable);
        let encoded = |relay: &Relay| String::from_utf8(relay.upload.output.clone()).unwrap();
        assert!(!encoded(&relay).contains("TE: trailers"));
        request.headers.push(crate::Header {
            name: "Connection".into(),
            value: "keep-alive, Te".into(),
        });
        for scheme in ["ntlm", "NEGOTIATE"] {
            request.headers.push(crate::Header {
                name: "authorization".into(),
                value: format!("{scheme} key"),
            });
            let relay = handler.start(&request, false).unwrap();
            assert!(relay.forward_trailers && !relay.poolable);
            assert_eq!(encoded(&relay).matches("TE: trailers").count(), 1);
            request.headers.pop();
        }
    }

    #[test]
    fn buffered_http1_skips_timeout_only_for_a_complete_managed_body() {
        for (http1, prefix, cancel) in [
            (true, "ok", false),
            (true, "ok", true),
            (true, "o", false),
            (false, "ok", false),
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            listener.set_nonblocking(true).unwrap();
            let other = TcpListener::bind("127.0.0.1:0").unwrap();
            let backends = [&listener, &other]
                .map(|socket| ProxyBackend::new(socket.local_addr().unwrap().to_string()));
            let handler = ReverseProxyHandler::from_backends(&backends, None, None).unwrap();
            let worker = ExchangeContext::new(
                aeg_maia::net::Connector::new(),
                aeg_maia::timer::TimerService::new(),
                &crate::HttpConfig::default(),
            );
            let mut relay = handler.start(&test_request(), false).unwrap();
            let poll = |relay: &mut Relay| {
                if http1 {
                    relay.poll_http1(&worker, Waker::noop(), true, &mut None)
                } else {
                    relay.poll(&worker, Waker::noop(), true)
                }
                .unwrap()
            };
            let deadline = Instant::now() + Duration::from_secs(3);
            while !matches!(poll(&mut relay), ExchangePoll::Wait(None)) {
                assert!(Instant::now() < deadline);
                std::thread::yield_now();
            }
            let _peer = loop {
                match listener.accept() {
                    Ok((peer, _)) => break peer,
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                        assert!(Instant::now() < deadline);
                        std::thread::yield_now();
                    }
                    Err(e) => panic!("accept: {e}"),
                }
            };
            // Control exactly how many bytes arrived with the head.
            let wire = format!("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{prefix}");
            relay.decoder.buffer_for_test(wire.as_bytes());
            let ExchangePoll::Ready { mut response, .. } = poll(&mut relay) else {
                panic!("expected response head");
            };
            let missing = prefix.len() < 2;
            let timeout = relay.take_body_timeout();
            assert_eq!(timeout.is_some(), !http1 || missing);
            if !cancel {
                let mut bytes = [0; 2];
                response
                    .reader
                    .read_exact(&mut bytes[..prefix.len()])
                    .unwrap();
                assert_eq!(&bytes[..prefix.len()], prefix.as_bytes());
                if missing {
                    let error = response.reader.read(&mut bytes).unwrap_err();
                    assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
                    timeout.unwrap().store(true, Ordering::Release);
                }
            }
            drop(response);
            // Only a timeout counts against health. Cancellation with a
            // complete prefix must still discard the unread socket.
            let next = handler.start(&test_request(), false).unwrap();
            assert_eq!(next.selected.unwrap().eligible, if missing { 1 } else { 2 });
            if !missing {
                let mut again = handler.start(&test_request(), false).unwrap();
                assert_eq!(again.selected.as_ref().unwrap().index, 0);
                poll(&mut again);
                assert_eq!(again.dial.reused, !cancel);
            }
        }
    }

    #[test]
    fn buffered_http1_body_keeps_one_read_wake_until_pool_handoff() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let handler =
            ReverseProxyHandler::new(RemoteEndpoint::new(listener.local_addr().unwrap()).unwrap());
        let worker = ExchangeContext::new(
            aeg_maia::net::Connector::new(),
            aeg_maia::timer::TimerService::new(),
            &crate::HttpConfig::default(),
        );
        let mut relay = handler.start(&test_request(), false).unwrap();
        let deadline = Instant::now() + Duration::from_secs(3);
        let mut hint = None;
        let mut poll = |relay: &mut Relay| {
            relay
                .poll_http1(&worker, Waker::noop(), true, &mut hint)
                .unwrap()
        };
        while !matches!(poll(&mut relay), ExchangePoll::Wait(None)) {
            assert!(Instant::now() < deadline);
            std::thread::yield_now();
        }
        let (mut peer, _) = listener.accept().unwrap();
        // TCP may split a write between headers and body. Model both
        // already buffered, then use the real socket for the next wake.
        relay
            .decoder
            .buffer_for_test(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok");
        let mut response = loop {
            if let ExchangePoll::Ready { response, .. } = poll(&mut relay) {
                break response;
            }
            assert!(Instant::now() < deadline);
            std::thread::yield_now();
        };
        assert!(matches!(hint, Some(crate::Http1BodyHint::Complete)));
        let mut body = [0; 2];
        response.reader.read_exact(&mut body).unwrap();
        assert_eq!(&body, b"ok");

        // Unsolicited bytes can wake the current owner once. They must
        // never become the next pooled request's response.
        peer.write_all(b"x").unwrap();
        let dispatch = || worker.connector.dispatch_network_events().unwrap();
        while dispatch() == 0 {
            assert!(Instant::now() < deadline, "lost the upstream read watch");
            std::thread::yield_now();
        }
        assert_eq!(dispatch(), 0);
        drop(response);
        let mut next = handler.start(&test_request(), false).unwrap();
        next.poll_http1(&worker, Waker::noop(), true, &mut None)
            .unwrap();
        assert!(!next.dial.reused);
    }

    #[cfg(any(target_os = "linux", target_os = "macos", windows))]
    #[test]
    fn large_prefetch_handoff_and_legacy_reader_both_return_clean_sockets() {
        for (plain, excess, tail, cancel, managed) in [
            (false, "", "", false, false),
            (true, "", "", false, false),
            (true, "extra", "", false, false),
            (true, "", "xy", false, false),
            (true, "", "xy", true, false),
            (true, "", "", false, true),
            (true, "", "xy", false, true),
            (true, "", "xy", true, true),
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let backend = ProxyBackend::new(listener.local_addr().unwrap().to_string());
            let health = managed.then(ProxyHealthConfig::default);
            let handler =
                ReverseProxyHandler::from_backends(&[backend], None, health.as_ref()).unwrap();
            let worker = ExchangeContext::new(
                aeg_maia::net::Connector::new(),
                aeg_maia::timer::TimerService::new(),
                &crate::HttpConfig::default(),
            );
            let mut relay = handler.start(&test_request(), false).unwrap();
            let deadline = Instant::now() + Duration::from_secs(3);
            let mut hint = None;
            let mut body = None;
            let mut poll = |relay: &mut Relay| {
                if plain {
                    relay.poll_plain_http1(&worker, Waker::noop(), &mut hint, &mut None, &mut body)
                } else {
                    relay.poll_http1(&worker, Waker::noop(), true, &mut hint)
                }
                .unwrap()
            };
            while !matches!(poll(&mut relay), ExchangePoll::Wait(None)) {
                assert!(Instant::now() < deadline);
                std::thread::yield_now();
            }
            let (mut peer, _) = listener.accept().unwrap();
            // Supply a deterministic coalesced read, independent of TCP splits.
            let payload = "abcdef".repeat(1024);
            let wire = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{payload}{excess}",
                payload.len() + tail.len()
            );
            relay.decoder.buffer_for_test(wire.as_bytes());
            let ExchangePoll::Ready {
                mut response,
                buffered_bytes,
            } = poll(&mut relay)
            else {
                panic!("expected prefetched response");
            };
            assert_eq!(response.length, Some((payload.len() + tail.len()) as u64));
            if plain {
                assert!(body.as_deref() == Some(payload.as_bytes()));
                assert!(hint.is_none());
                assert_eq!(buffered_bytes, 0);
                assert_eq!(
                    relay.take_body_timeout().is_some(),
                    managed && !tail.is_empty()
                );
                if !tail.is_empty() && !cancel {
                    let mut bytes = [0; 2];
                    let error = response.reader.read(&mut bytes).unwrap_err();
                    assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
                    peer.write_all(tail.as_bytes()).unwrap();
                    let mut n = 0;
                    while n < bytes.len() {
                        assert!(Instant::now() < deadline);
                        match response.reader.read(&mut bytes[n..]) {
                            Ok(0) => panic!("early end of body"),
                            Ok(count) => n += count,
                            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                                std::thread::yield_now()
                            }
                            Err(e) => panic!("{e}"),
                        }
                    }
                    assert_eq!(bytes, tail.as_bytes());
                }
            } else {
                assert!(body.is_none());
                assert!(matches!(hint, Some(crate::Http1BodyHint::Complete)));
                assert!(buffered_bytes >= payload.len());
                let mut bytes = Vec::new();
                response.reader.read_to_end(&mut bytes).unwrap();
                assert_eq!(bytes, payload.as_bytes());
            }
            drop(response);
            let mut next = handler.start(&test_request(), false).unwrap();
            next.poll_http1(&worker, Waker::noop(), true, &mut None)
                .unwrap();
            assert_eq!(next.dial.reused, excess.is_empty() && !cancel);
        }
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn partial_plain_upload_yields_until_blocked_and_observes_early_response() {
        use std::os::fd::AsRawFd;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        // Keep the upstream receive window small and don't read the upload.
        let window: libc::c_int = 4096;
        // SAFETY: the listener is live and window has the requested size.
        let rc = unsafe {
            libc::setsockopt(
                listener.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_RCVBUF,
                std::ptr::from_ref(&window).cast(),
                std::mem::size_of_val(&window) as libc::socklen_t,
            )
        };
        assert_eq!(rc, 0);
        let handler =
            ReverseProxyHandler::new(RemoteEndpoint::new(listener.local_addr().unwrap()).unwrap());
        let worker = ExchangeContext::new(
            aeg_maia::net::Connector::new(),
            aeg_maia::timer::TimerService::new(),
            &crate::HttpConfig::default(),
        );
        let mut request = test_request();
        request.method = "POST".into();
        let bytes = 8 * 1024 * 1024;
        request.headers.push(crate::Header {
            name: "Content-Length".into(),
            value: bytes.to_string(),
        });
        let mut relay = handler.start(&request, true).unwrap();
        relay.upload.output.reserve_exact(bytes);
        let chunk = [b'x'; 8192];
        for _ in 0..bytes / chunk.len() {
            relay.chunk(&chunk).unwrap();
        }
        let deadline = Instant::now() + Duration::from_secs(5);
        let poll = |r: &mut Relay| {
            r.poll_http1(&worker, Waker::noop(), true, &mut None)
                .unwrap()
        };
        let ready = || {
            while worker.connector.dispatch_network_events().unwrap() == 0 {
                assert!(Instant::now() < deadline);
                std::thread::yield_now();
            }
        };
        let mut sent = 0;
        loop {
            assert!(Instant::now() < deadline);
            match poll(&mut relay) {
                ExchangePoll::Wait(Some(_)) => ready(),
                ExchangePoll::Yield => {
                    assert!(
                        relay.upload.sent > sent && relay.upload.sent < relay.upload.output.len()
                    );
                    sent = relay.upload.sent;
                }
                ExchangePoll::Wait(None) => {
                    assert!(sent > 0 && sent == relay.upload.sent);
                    break;
                }
                _ => panic!("expected a partial upload"),
            }
        }
        let (mut peer, _) = listener.accept().unwrap();
        peer.write_all(b"HTTP/1.1 413 Too Large\r\nContent-Length: 0\r\n\r\n")
            .unwrap();
        ready();
        loop {
            assert!(Instant::now() < deadline);
            match poll(&mut relay) {
                ExchangePoll::Ready { response, .. } => {
                    assert_eq!(response.status, 413);
                    break;
                }
                ExchangePoll::Wait(None) => ready(),
                ExchangePoll::Yield => continue,
                _ => panic!("expected the early response"),
            }
        }
    }

    #[test]
    fn http1_response_head_stays_readable_but_body_waits_are_one_shot() {
        use std::sync::atomic::AtomicUsize;

        #[derive(Default)]
        struct Counter(AtomicUsize);
        impl std::task::Wake for Counter {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let handler =
            ReverseProxyHandler::new(RemoteEndpoint::new(listener.local_addr().unwrap()).unwrap());
        let worker = ExchangeContext::new(
            aeg_maia::net::Connector::new(),
            aeg_maia::timer::TimerService::new(),
            &crate::HttpConfig::default(),
        );
        let counter = Arc::new(Counter::default());
        let waker = Waker::from(counter.clone());
        let mut relay = handler.start(&test_request(), false).unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        let dispatch = || worker.connector.dispatch_network_events().unwrap();
        let wait_ready = || {
            let before = counter.0.load(Ordering::Relaxed);
            while dispatch() == 0 {
                assert!(Instant::now() < deadline, "missing upstream notification");
                std::thread::sleep(Duration::from_millis(1));
            }
            assert_eq!(counter.0.load(Ordering::Relaxed), before + 1);
        };
        let mut poll = || relay.poll_http1(&worker, &waker, true, &mut None).unwrap();
        loop {
            match poll() {
                ExchangePoll::Wait(Some(_)) => wait_ready(),
                ExchangePoll::Wait(None) => break,
                _ => panic!("expected a TCP connect or response head wait"),
            }
        }
        let (mut peer, _) = listener.accept().unwrap();
        peer.set_nonblocking(false).unwrap();
        peer.set_write_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        peer.set_nodelay(true).unwrap();

        // A persistent read watch receives an edge for each fragment on
        // Linux. Other backends repeat readiness while data remains unread.
        peer.write_all(b"H").unwrap();
        wait_ready();
        let before = counter.0.load(Ordering::Relaxed);
        let repeat = usize::from(!cfg!(target_os = "linux"));
        assert_eq!(dispatch(), repeat);
        assert_eq!(counter.0.load(Ordering::Relaxed), before + repeat);
        assert!(matches!(poll(), ExchangePoll::Wait(None)));
        assert_eq!(dispatch(), 0);
        peer.write_all(b"TTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n")
            .unwrap();
        let mut response = loop {
            wait_ready();
            match poll() {
                ExchangePoll::Ready { response, .. } => break response,
                ExchangePoll::Wait(None) => assert!(Instant::now() < deadline),
                _ => panic!("expected a fragmented response head"),
            }
        };
        assert_eq!(response.status, 200);

        // Each WouldBlock rearms one wake. Simulate downstream backpressure
        // by leaving the newly delivered byte unread across another dispatch.
        for byte in *b"ok" {
            let mut out = [0];
            let error = response.reader.read(&mut out).unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
            peer.write_all(&[byte]).unwrap();
            wait_ready();
            assert_eq!(dispatch(), 0);
            assert_eq!(response.reader.read(&mut out).unwrap(), 1);
            assert_eq!(out, [byte]);
        }
        assert_eq!(response.reader.read(&mut [0]).unwrap(), 0);
    }

    #[test]
    fn plain_poll_reserves_full_chunk_buffer_for_legacy_http1_wrappers() {
        // A decorator forwarding only Exchange::poll cannot negotiate a
        // larger charge when a long chunk extension arrives after the head.
        let origin = TcpListener::bind("127.0.0.1:0").unwrap();
        origin.set_nonblocking(true).unwrap();
        let handler =
            ReverseProxyHandler::new(RemoteEndpoint::new(origin.local_addr().unwrap()).unwrap());
        let worker = ExchangeContext::new(
            aeg_maia::net::Connector::new(),
            aeg_maia::timer::TimerService::new(),
            &crate::HttpConfig::default(),
        );
        let ctx = HttpContext::new(test_request(), "proxy-test".into());
        let Reply::Pending(mut exchange) = handler.respond(&ctx) else {
            panic!("expected proxy exchange")
        };
        let deadline = Instant::now() + Duration::from_secs(2);
        let mut peer = None;
        loop {
            assert!(Instant::now() < deadline);
            match exchange.poll(&worker, Waker::noop(), true).unwrap() {
                ExchangePoll::Wait(None) if peer.is_none() => {
                    let (mut socket, _) = origin.accept().unwrap();
                    socket.set_nonblocking(false).unwrap();
                    socket
                        .set_write_timeout(Some(Duration::from_secs(1)))
                        .unwrap();
                    socket
                        .write_all(b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n")
                        .unwrap();
                    peer = Some(socket);
                }
                ExchangePoll::Ready { buffered_bytes, .. } => {
                    assert_eq!(buffered_bytes, 8192);
                    break;
                }
                ExchangePoll::Wait(_) => std::thread::sleep(Duration::from_millis(1)),
                ExchangePoll::Yield => continue,
                _ => panic!("unexpected relay state"),
            }
        }
    }

    #[test]
    fn failed_single_backend_does_not_hold_the_only_slot_for_a_retry() {
        let worker = ExchangeContext::new(
            aeg_maia::net::Connector::new(),
            aeg_maia::timer::TimerService::new(),
            &crate::HttpConfig::default(),
        );
        let mut node = ProxyBackend::new("127.0.0.1:80");
        node.max_in_flight = 1;
        let handler =
            ReverseProxyHandler::from_backends_with_limit(&[node], None, None, 2).unwrap();
        handler.on_worker_start(&worker).unwrap();
        let request = test_request();
        let mut relay = handler.start(&request, false).unwrap();
        assert!(matches!(relay.on_failure(502), Err(502)));
        assert!(relay.pending.is_none());
        drop(relay);
        assert!(handler.start(&request, false).is_ok());
        assert_eq!(worker.proxy_overload_rejections(), 0);
    }

    #[test]
    fn proxy_concurrency_unmanaged_single_backend_uses_one_slot_for_both_limits() {
        let worker = ExchangeContext::new(
            aeg_maia::net::Connector::new(),
            aeg_maia::timer::TimerService::new(),
            &crate::HttpConfig {
                proxy_max_in_flight: 2,
                ..Default::default()
            },
        );
        let other = ReverseProxyHandler::from_authority("localhost:81").unwrap();
        other.on_worker_start(&worker).unwrap();
        let request = test_request();
        for (group_max, node_max) in [(1, 2), (2, 1), (1, 1)] {
            let mut node = ProxyBackend::new("127.0.0.1:80");
            node.max_in_flight = node_max;
            let handler =
                ReverseProxyHandler::from_backends_with_limit(&[node], None, None, group_max)
                    .unwrap();
            handler.on_worker_start(&worker).unwrap();
            let before = worker.proxy_overload_rejections();
            let key = &handler.group.nodes[0].key;
            let references = Arc::strong_count(key);
            let first = handler.start(&request, false).unwrap();
            assert!(!first.selected.as_ref().unwrap().managed());
            // Cloning the immutable origin must not touch each of its Arcs.
            assert_eq!(Arc::strong_count(key), references);
            assert!(handler.group.acquire().is_none());
            assert!(matches!(handler.start(&request, false), Err(503)));
            let active = other.start(&request, false).unwrap();
            assert!(matches!(other.start(&request, false), Err(503)));
            drop(first);
            let fresh = handler.start(&request, false).unwrap();
            assert_eq!(worker.proxy_overload_rejections(), before + 2);
            drop((fresh, active));
        }
    }

    #[test]
    fn proxy_concurrency_skips_full_backends_and_refunds_on_cancel() {
        let config: crate::HttpConfig = toml::from_str(
            r#"
            proxy_max_in_flight = 3
            [upstreams.api]
            max_in_flight = 2
            backends = [
                {address='127.0.0.1:8001', weight=100, max_in_flight=1},
                {address='127.0.0.1:8002', max_in_flight=2}
            ]
        "#,
        )
        .unwrap();
        let worker = ExchangeContext::new(
            aeg_maia::net::Connector::new(),
            aeg_maia::timer::TimerService::new(),
            &config,
        );
        let handler = ReverseProxyHandler::from_named(
            "api",
            &config.upstreams["api"],
            None,
            ProxyHttpVersion::V1,
            &TlsContextManager::default(),
        )
        .unwrap();
        let other = ReverseProxyHandler::from_authority("localhost:80").unwrap();
        handler.on_worker_start(&worker).unwrap();
        other.on_worker_start(&worker).unwrap();
        let request = test_request();
        let first = handler.start(&request, false).unwrap();
        let second = handler.start(&request, false).unwrap();
        assert_eq!(first.selected.as_ref().unwrap().index, 0);
        assert_eq!(second.selected.as_ref().unwrap().index, 1);
        assert!(matches!(handler.start(&request, false), Err(503)));
        let third = other.start(&request, false).unwrap();
        assert!(matches!(other.start(&request, false), Err(503)));
        drop(first);
        let retry = handler.start(&request, false).unwrap();
        assert_eq!(retry.selected.as_ref().unwrap().index, 0);
        drop((retry, second, third));
        let fresh = handler.start(&request, false).unwrap();
        assert_eq!(fresh.selected.as_ref().unwrap().eligible, 2);
        assert_eq!(worker.proxy_overload_rejections(), 2);
    }

    #[test]
    fn proxy_concurrency_keeps_slots_through_error_bodies_and_pool_reuse() {
        check_error_body_and_reuse(None);
        check_error_body_and_reuse(Some(&ProxyHealthConfig {
            fall: 2,
            ..Default::default()
        }));
    }

    fn check_error_body_and_reuse(health: Option<&ProxyHealthConfig>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let mut node = ProxyBackend::new(listener.local_addr().unwrap().to_string());
        node.max_in_flight = 1;
        let handler =
            ReverseProxyHandler::from_backends_with_limit(&[node], None, health, 2).unwrap();
        let worker = ExchangeContext::new(
            aeg_maia::net::Connector::new(),
            aeg_maia::timer::TimerService::new(),
            &crate::HttpConfig::default(),
        );
        handler.on_worker_start(&worker).unwrap();
        let request = test_request();
        let send = || {
            let mut relay = handler.start(&request, false).unwrap();
            let deadline = Instant::now() + Duration::from_secs(2);
            loop {
                assert!(Instant::now() < deadline);
                match relay.poll(&worker, Waker::noop(), true).unwrap() {
                    ExchangePoll::Wait(None) => return relay,
                    ExchangePoll::Wait(Some(_)) => std::thread::sleep(Duration::from_millis(1)),
                    _ => panic!("expected a connection or a write"),
                }
            }
        };
        let mut first = send();
        let (mut peer, _) = listener.accept().unwrap();
        peer.set_nonblocking(false).unwrap();
        peer.set_write_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        peer.write_all(b"HTTP/1.1 503 Busy\r\nContent-Length: 1\r\n\r\nx")
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(2);
        let mut response = loop {
            assert!(Instant::now() < deadline);
            if let ExchangePoll::Ready { response, .. } =
                first.poll(&worker, Waker::noop(), true).unwrap()
            {
                break response;
            }
            std::thread::sleep(Duration::from_millis(1));
        };
        drop(first);
        assert_eq!(response.status, 503);
        assert!(matches!(handler.start(&request, false), Err(503)));
        assert_eq!(worker.proxy_overload_rejections(), 1);
        let mut body = [0; 1];
        loop {
            assert!(Instant::now() < deadline);
            match response.reader.read(&mut body) {
                Ok(1) => break,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    std::thread::sleep(Duration::from_millis(1))
                }
                _ => panic!("expected one response byte"),
            }
        }
        assert_eq!(&body, b"x");
        drop(response);
        // With health enabled a 503 head records exactly one failure.
        // Finishing its body does not record a success.
        let mut second = send();
        assert!(second.dial.reused);
        assert!(matches!(handler.start(&request, false), Err(503)));
        second.upstream_timeout();
        drop(second);
        // Only a managed backend goes down after two independent failures.
        if health.is_some() {
            assert!(matches!(handler.start(&request, false), Err(503)));
        } else {
            assert!(handler.start(&request, false).is_ok());
        }
        assert_eq!(worker.proxy_overload_rejections(), 2);
    }

    #[test]
    fn proxy_concurrency_failover_keeps_worker_and_group_slots_and_releases_the_old_node() {
        let worker = ExchangeContext::new(
            aeg_maia::net::Connector::new(),
            aeg_maia::timer::TimerService::new(),
            &crate::HttpConfig {
                proxy_max_in_flight: 2,
                ..Default::default()
            },
        );
        let mut first = ProxyBackend::new("127.0.0.1:80");
        first.max_in_flight = 1;
        let handler = ReverseProxyHandler::from_backends_with_limit(
            &[first, ProxyBackend::new("127.0.0.1:81")],
            None,
            None,
            1,
        )
        .unwrap();
        handler.on_worker_start(&worker).unwrap();
        let other = ReverseProxyHandler::from_authority("127.0.0.1:82").unwrap();
        other.on_worker_start(&worker).unwrap();
        let request = test_request();
        let mut relay = handler.start(&request, false).unwrap();
        assert!(handler.group.backend_limits[0].full());
        assert!(matches!(relay.on_failure(502), Ok(ExchangePoll::Yield)));
        assert!(!handler.group.backend_limits[0].full());
        // The worker still has room, but this group's retry owns its only slot.
        assert!(matches!(handler.start(&request, false), Err(503)));
        let active = other.start(&request, false).unwrap();
        assert!(matches!(other.start(&request, false), Err(503)));
        let (group, status) = relay.pending.take().unwrap();
        assert!(
            relay
                .select_pending(&worker, group, status)
                .unwrap()
                .is_none()
        );
        assert_eq!(relay.selected.as_ref().unwrap().index, 1);
        assert!(matches!(relay.on_failure(503), Err(503)));
        drop(relay);
        let replacement = handler.start(&request, false).unwrap();
        assert_eq!(replacement.selected.as_ref().unwrap().index, 1);
        assert_eq!(worker.proxy_overload_rejections(), 2);
        drop(active);
    }

    #[test]
    fn local_pressure_does_not_retry_or_mark_a_backend_down() {
        let request = parse_request(
            b"GET / HTTP/1.1\r\nHost: edge.test\r\n\r\n",
            ParseLimits {
                max_header_bytes: 1024,
                max_body_bytes: 0,
            },
        )
        .unwrap()
        .unwrap()
        .request;
        let handler = ReverseProxyHandler::from_backends(
            &[
                ProxyBackend::new("127.0.0.1:80"),
                ProxyBackend::new("127.0.0.1:81"),
            ],
            None,
            None,
        )
        .unwrap();
        let mut exchange = handler.start(&request, false).unwrap();
        assert!(matches!(exchange.on_failure(503), Err(503)));
        assert!(exchange.pending.is_none());
        assert_eq!(
            handler
                .start(&request, false)
                .unwrap()
                .selected
                .unwrap()
                .eligible,
            2
        );
        assert_eq!(gateway_error(io::ErrorKind::OutOfMemory.into()), 503);
        #[cfg(unix)]
        for code in [
            libc::EMFILE,
            libc::ENFILE,
            libc::ENOBUFS,
            libc::ENOMEM,
            libc::EADDRNOTAVAIL,
            libc::ENOSPC,
        ] {
            assert_eq!(gateway_error(io::Error::from_raw_os_error(code)), 503);
        }
        #[cfg(windows)]
        assert_eq!(gateway_error(io::Error::from_raw_os_error(10049)), 503);
        assert_eq!(gateway_error(io::ErrorKind::AddrNotAvailable.into()), 502);
        assert_eq!(gateway_error(io::ErrorKind::ConnectionRefused.into()), 502);
        assert_eq!(gateway_error(io::ErrorKind::TimedOut.into()), 504);
    }

    #[test]
    fn cold_dns_wakes_the_relay_without_a_repeating_timer() {
        struct Notify(std::sync::mpsc::Sender<()>);
        impl std::task::Wake for Notify {
            fn wake(self: Arc<Self>) {
                let _ = self.0.send(());
            }
        }
        let (tx, rx) = std::sync::mpsc::channel();
        let waker = Waker::from(Arc::new(Notify(tx)));
        let worker = ExchangeContext::new(
            aeg_maia::net::Connector::new(),
            aeg_maia::timer::TimerService::new(),
            &crate::HttpConfig::default(),
        );
        let handler = ReverseProxyHandler::from_authority("localhost:80").unwrap();
        let request = parse_request(
            b"GET / HTTP/1.1\r\nHost: edge.test\r\n\r\n",
            ParseLimits {
                max_header_bytes: 1024,
                max_body_bytes: 0,
            },
        )
        .unwrap()
        .unwrap()
        .request;
        let mut exchange = handler.start(&request, false).unwrap();
        let ExchangePoll::Wait(Some(wake)) = exchange.poll(&worker, &waker, true).unwrap() else {
            panic!("expected a pending lookup");
        };
        assert_eq!(wake, exchange.dial.deadline);
        rx.recv_timeout(Duration::from_secs(3)).unwrap();
        assert!(worker.resolver.lookup("localhost", 80).unwrap().is_some());
    }

    #[test]
    fn forwarded_host_requires_a_restrictive_worker_policy_and_a_matching_authority() {
        let request = parse_request(
            b"POST / HTTP/1.1\r\nHost: Public.test:8080\r\nX-Forwarded-Host: forged\r\nx_forwarded_host: forged\r\n\r\n",
            ParseLimits {
                max_header_bytes: 1024,
                max_body_bytes: 0,
            },
        )
        .unwrap()
        .unwrap()
        .request;
        // A custom handler can delegate a different request to the proxy,
        // so recheck the actual authority even after the router's admission.
        for (hosts, expected) in [
            (None, false),
            (Some(vec!["*"]), false),
            (Some(vec!["public.test", "*"]), false),
            (Some(vec!["other.test"]), false),
            (Some(vec!["public.test:8081"]), false),
            (Some(vec!["public.test"]), true),
            (Some(vec!["PUBLIC.test:8080"]), true),
        ] {
            let handler = ReverseProxyHandler::from_authority("origin.test:80").unwrap();
            if let Some(hosts) = hosts {
                let worker = ExchangeContext::new(
                    aeg_maia::net::Connector::new(),
                    aeg_maia::timer::TimerService::new(),
                    &crate::HttpConfig {
                        allowed_hosts: hosts.into_iter().map(String::from).collect(),
                        ..Default::default()
                    },
                );
                handler.on_worker_start(&worker).unwrap();
            }
            for streaming in [false, true] {
                let relay = handler.start(&request, streaming).unwrap();
                let wire = std::str::from_utf8(&relay.upload.output).unwrap();
                assert!(wire.contains("\r\nHost: origin.test:80\r\n"));
                assert!(!wire.contains("forged"));
                assert_eq!(wire.contains("Public.test:8080"), expected, "{wire}");
            }
        }
    }

    #[cfg(unix)]
    #[test]
    fn unix_proxy_reuses_only_the_same_socket_path_and_sends_localhost() {
        use std::os::unix::net::UnixListener;
        let worker = ExchangeContext::new(
            aeg_maia::net::Connector::new(),
            aeg_maia::timer::TimerService::new(),
            &crate::HttpConfig::default(),
        );
        let mut listeners = Vec::new();
        for suffix in ["a", "b"] {
            let path = format!("/tmp/maia-proxy-{}-{suffix}.sock", std::process::id());
            let listener = UnixListener::bind(&path).unwrap();
            let handler = ReverseProxyHandler::from_authority(&format!("unix:{path}")).unwrap();
            listeners.push((listener, handler, path));
        }
        let mut peers = [None, None];
        for (index, reused) in [(0, false), (1, false), (0, true)] {
            let (listener, handler, path) = &listeners[index];
            let mut relay = handler.start(&test_request(), false).unwrap();
            let deadline = Instant::now() + Duration::from_secs(2);
            let poll = |r: &mut Relay| {
                assert!(Instant::now() < deadline);
                r.poll(&worker, Waker::noop(), true).unwrap()
            };
            while !matches!(poll(&mut relay), ExchangePoll::Wait(None)) {
                std::thread::yield_now();
            }
            assert_eq!(relay.dial.reused, reused);
            let mut peer = if reused {
                peers[index].take().unwrap()
            } else {
                listener.accept().unwrap().0
            };
            peer.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
            let mut bytes = Vec::new();
            while !bytes.ends_with(b"\r\n\r\n") {
                let mut buf = [0; 1024];
                let n = peer.read(&mut buf).unwrap();
                assert_ne!(n, 0);
                bytes.extend_from_slice(&buf[..n]);
            }
            let wire = std::str::from_utf8(&bytes).unwrap();
            assert!(wire.contains("\r\nHost: localhost\r\n"));
            assert!(!wire.contains(path));
            peer.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
                .unwrap();
            let mut response = loop {
                if let ExchangePoll::Ready { response, .. } = poll(&mut relay) {
                    break response;
                }
                std::thread::yield_now();
            };
            let mut body = [0; 2];
            response.reader.read_exact(&mut body).unwrap();
            assert_eq!(&body, b"ok");
            peers[index] = Some(peer);
        }
        for (_, _, path) in listeners {
            std::fs::remove_file(path).unwrap();
        }
    }

    #[cfg(unix)]
    #[test]
    fn unix_proxy_reconnects_after_a_stale_checkout_without_checking_out_again() {
        use std::os::unix::net::UnixListener;
        let path = format!("/tmp/maia-retry-{}.sock", std::process::id());
        let listener = UnixListener::bind(&path).unwrap();
        let handler = ReverseProxyHandler::from_authority(&format!("unix:{path}")).unwrap();
        let worker = ExchangeContext::new(
            aeg_maia::net::Connector::new(),
            aeg_maia::timer::TimerService::new(),
            &crate::HttpConfig::default(),
        );
        let mut relay = handler.start(&test_request(), false).unwrap();
        let idle = || {
            let mut dial = Dial::new(Instant::now(), relay.setup_deadline, 1);
            let socket = loop {
                if let Some(socket) = dial
                    .poll(&relay.origin, None, false, false, &worker, Waker::noop())
                    .unwrap()
                {
                    break socket;
                }
                std::thread::yield_now();
            };
            worker.upstreams.put(relay.origin.key.clone(), socket);
            listener.accept().unwrap().0
        };
        let _older = idle();
        let newest = idle();
        relay.socket = relay
            .dial
            .poll(
                &relay.origin,
                relay.selected.as_ref(),
                true,
                false,
                &worker,
                Waker::noop(),
            )
            .unwrap();
        assert!(relay.dial.reused);
        // Close after the idle probe and before the first request byte.
        drop(newest);
        let poll = |relay: &mut Relay| relay.poll(&worker, Waker::noop(), true).unwrap();
        assert!(matches!(poll(&mut relay), ExchangePoll::Yield));
        assert!(!relay.started && relay.socket.is_none());
        while !matches!(poll(&mut relay), ExchangePoll::Wait(None)) {
            std::thread::yield_now();
        }
        std::fs::remove_file(path).unwrap();
        assert!(!relay.dial.reused);
        listener.set_nonblocking(true).unwrap();
        listener.accept().expect("fresh Unix connection");
    }

    #[test]
    fn unix_hostname_with_a_port_remains_a_dns_target() {
        let tls = ProxyTlsConfig::default();
        for policy in [None, Some(&tls)] {
            let upstream = Upstream::parse("unix:9000", policy).unwrap();
            assert_eq!(upstream.authority(), "unix:9000");
            assert!(matches!(upstream.target, Target::Name { port: 9000, .. }));
            assert_eq!(upstream.tls.is_some(), policy.is_some());
        }
        assert!(Upstream::parse("unix:relative.sock", None).is_err());
    }

    #[cfg(unix)]
    #[test]
    fn unix_backend_config_validates_transport_before_dial() {
        let parse = |t: &str| crate::HttpConfig::parse(Some(&toml::from_str(t).unwrap()));
        let base = "[[routes]]\nproxy_pass = 'unix:/run/app.sock'\n";
        assert!(parse(base).is_ok());
        assert!(parse(&format!("{base}proxy_http_version = 'v2'")).is_ok());
        assert!(parse(&format!("{base}proxy_http_version = 'v3'")).is_err());
        assert!(parse(&format!("{base}proxy_tls = {{}}")).is_err());
        assert!(parse("[[routes]]\nproxy_pass = 'unix:app.sock'").is_err());
        assert!(parse("[upstreams.app]\nbackends = [{address='unix:/run/app.sock'}]\n[[routes]]\nproxy_upstream = 'app'").is_ok());
    }

    #[test]
    fn scheme_defaults_and_verification_identity_determine_reuse() {
        let default = Upstream::parse("HTTPS://Origin.Test", None).unwrap();
        assert!(default.tls.unwrap().verify);
        // This key comparison should also run in images without a root store.
        let policy = ProxyTlsConfig {
            verify: false,
            ..Default::default()
        };
        let https =
            ReverseProxyHandler::from_upstream("HTTPS://Origin.Test", Some(&policy)).unwrap();
        assert_eq!(
            https.group.nodes[0].key.authority.as_ref(),
            "origin.test:443"
        );
        assert!(https.group.nodes[0].key.tls.is_some());
        let explicit =
            ReverseProxyHandler::from_upstream("origin.test:443", Some(&policy)).unwrap();
        assert_eq!(explicit.group.nodes[0].key, https.group.nodes[0].key);
        let plain = ReverseProxyHandler::from_authority("origin.test:443").unwrap();
        assert_ne!(plain.group.nodes[0].key, https.group.nodes[0].key);
        assert!(plain.group.nodes[0].tls.is_none());
        let http = ReverseProxyHandler::from_authority("http://[::1]").unwrap();
        assert_eq!(http.group.nodes[0].key.authority.as_ref(), "[::1]:80");
        assert!(http.group.nodes[0].key.tls.is_none());
        let absolute =
            ReverseProxyHandler::from_upstream("https://origin.test.", Some(&policy)).unwrap();
        assert_eq!(
            absolute.group.nodes[0].key.authority.as_ref(),
            "origin.test.:443"
        );
        assert_eq!(
            absolute.group.nodes[0].key.tls,
            https.group.nodes[0].key.tls
        );
    }

    fn upload_context(wire: &[u8]) -> HttpContext {
        let request = parse_request(
            wire,
            ParseLimits {
                max_header_bytes: 1024,
                max_body_bytes: 3,
            },
        )
        .unwrap()
        .unwrap()
        .request;
        HttpContext::new(request, "proxy-test".into())
    }

    #[test]
    fn http2_and_http3_uploads_without_length_can_be_streamed_or_delegated_after_buffering() {
        let handler = ReverseProxyHandler::from_authority("localhost:80").unwrap();
        let mut ctx = upload_context(b"POST / HTTP/1.1\r\nHost: a\r\n\r\n");
        for version in [Version::Http2, Version::Http3] {
            ctx.request.version = version;
            ctx.request.body.clear();
            let BodyMode::Exchange(mut relay) = handler.begin_body(&ctx).unwrap() else {
                panic!("missing relay")
            };
            relay.chunk(b"abc").unwrap();
            ctx.request.body = b"abc".to_vec();
            assert!(matches!(handler.respond(&ctx), Reply::Pending(_)));
        }
    }

    #[test]
    fn fixed_length_http2_and_http3_relays_defer_the_terminator_until_validation() {
        let origin = TcpListener::bind("127.0.0.1:0").unwrap();
        origin.set_nonblocking(true).unwrap();
        let handler =
            ReverseProxyHandler::new(RemoteEndpoint::new(origin.local_addr().unwrap()).unwrap());
        let worker = ExchangeContext::new(
            aeg_maia::net::Connector::new(),
            aeg_maia::timer::TimerService::new(),
            &crate::HttpConfig::default(),
        );
        let drive = |relay: &mut dyn Exchange, complete| {
            let deadline = Instant::now() + Duration::from_secs(2);
            loop {
                assert!(Instant::now() < deadline);
                match relay.poll(&worker, Waker::noop(), complete).unwrap() {
                    ExchangePoll::Receive if !complete => break,
                    ExchangePoll::Wait(None) if complete => break,
                    ExchangePoll::Wait(_) => std::thread::sleep(Duration::from_millis(1)),
                    ExchangePoll::Yield => continue,
                    _ => panic!("unexpected relay state"),
                }
            }
        };
        for body in ["", "a", "abc"] {
            let wire = format!(
                "POST / HTTP/1.1\r\nHost: a\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            );
            let mut ctx = upload_context(wire.as_bytes());
            ctx.request.body.clear();
            let send = |ctx: &HttpContext, complete| {
                let BodyMode::Exchange(mut relay) = handler.begin_body(ctx).unwrap() else {
                    panic!("missing relay")
                };
                drive(&mut *relay, false);
                for byte in body.as_bytes().chunks(1) {
                    relay.chunk(byte).unwrap();
                    drive(&mut *relay, false);
                }
                // Repeat the poll while waiting for a possible trailer block.
                drive(&mut *relay, false);
                if complete {
                    drive(&mut *relay, true);
                }
                drop(relay);
                let (mut peer, _) = origin.accept().unwrap();
                peer.set_nonblocking(false).unwrap();
                peer.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
                let mut received = String::new();
                peer.read_to_string(&mut received).unwrap();
                received
            };
            let full = send(&ctx, false);
            assert!(full.contains(&format!("Content-Length: {}\r\n", body.len())));
            assert!(full.ends_with(&format!("\r\n\r\n{body}")));
            for version in [Version::Http2, Version::Http3] {
                ctx.request.version = version;
                let partial = send(&ctx, false);
                assert!(partial.contains("Transfer-Encoding: chunked\r\n"));
                assert!(!partial.contains("Content-Length:"));
                let chunks: String = body.chars().map(|b| format!("1\r\n{b}\r\n")).collect();
                assert!(partial.ends_with(&format!("\r\n\r\n{chunks}")));
                assert_eq!(send(&ctx, true), format!("{partial}0\r\n\r\n"));
            }
        }
    }

    #[cfg(windows)]
    #[test]
    fn full_windows_upload_batches_reuse_only_drained_storage() {
        use crate::v1::SOCKET_CHUNK;
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let handler =
            ReverseProxyHandler::new(RemoteEndpoint::new(listener.local_addr().unwrap()).unwrap());
        let worker = ExchangeContext::new(
            aeg_maia::net::Connector::new(),
            aeg_maia::timer::TimerService::new(),
            &crate::HttpConfig::default(),
        );
        let mut request = test_request();
        request.method = "POST".into();
        request.headers.push(crate::Header {
            name: "Content-Length".into(),
            value: (2 * SOCKET_CHUNK).to_string(),
        });
        let mut relay = handler.start(&request, true).unwrap();
        let head = relay.upload.output.clone();
        let deadline = Instant::now() + Duration::from_secs(5);
        let flush = |relay: &mut Relay, complete| loop {
            assert!(Instant::now() < deadline);
            match relay.poll(&worker, Waker::noop(), complete).unwrap() {
                ExchangePoll::Receive if !complete => break,
                ExchangePoll::Wait(None) if complete && relay.upload.output.is_empty() => break,
                ExchangePoll::Wait(_) | ExchangePoll::Yield => std::thread::yield_now(),
                _ => panic!("unexpected relay state"),
            }
        };
        flush(&mut relay, false);
        let mut peer = listener.accept().unwrap().0;
        peer.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        let mut received = vec![0; head.len()];
        peer.read_exact(&mut received).unwrap();
        assert_eq!(received, head);
        let mut allocation = None;
        for &byte in b"ab" {
            let batch = vec![byte; SOCKET_CHUNK];
            relay.chunk(&batch).unwrap();
            assert_eq!(relay.buffered_bytes(), SOCKET_CHUNK);
            let ptr = relay.upload.output.as_ptr();
            assert_eq!(*allocation.get_or_insert(ptr), ptr);
            flush(&mut relay, byte == b'b');
            assert_eq!(relay.buffered_bytes(), 0);
            received.resize(SOCKET_CHUNK, 0);
            peer.read_exact(&mut received).unwrap();
            assert_eq!(received, batch);
        }
    }

    #[cfg(any(windows, target_os = "linux"))]
    #[test]
    fn large_upload_batches_require_a_drained_plaintext_relay_and_grow_exactly() {
        let mut request = test_request();
        request.method = "POST".into();
        request.headers.push(crate::Header {
            name: "Content-Length".into(),
            value: "65536".into(),
        });
        let plain = ReverseProxyHandler::from_authority("origin.test:80").unwrap();
        let mut relay = plain.start(&request, true).unwrap();
        assert!(!relay.large_http1_uploads()); // The request head is still queued.
        for size in [12 * 1024, 16 * 1024] {
            relay.upload.output.clear();
            relay.upload.sent = 0;
            assert!(relay.large_http1_uploads());
            relay.chunk(&vec![b'x'; size]).unwrap();
            assert_eq!(relay.buffered_bytes(), size);
            relay.upload.sent = size - 1;
            assert!(!relay.large_http1_uploads());
        }

        let policy = ProxyTlsConfig {
            verify: false,
            ..Default::default()
        };
        let tls = ReverseProxyHandler::from_upstream("https://origin.test", Some(&policy)).unwrap();
        let mut relay = tls.start(&request, true).unwrap();
        relay.upload.output.clear();
        assert!(!relay.large_http1_uploads());
    }

    #[test]
    fn custom_uploads_cannot_exceed_or_shorten_the_forwarded_length() {
        let handler = ReverseProxyHandler::from_authority("localhost:80").unwrap();
        let ctx = upload_context(b"POST / HTTP/1.1\r\nHost: a\r\nContent-Length: 3\r\n\r\nabc");
        let BodyMode::Exchange(mut long) = handler.begin_body(&ctx).unwrap() else {
            panic!()
        };
        assert_eq!(long.chunk(b"abcd"), Err(400));
        let BodyMode::Exchange(mut short) = handler.begin_body(&ctx).unwrap() else {
            panic!()
        };
        short.chunk(b"a").unwrap();
        let worker = ExchangeContext::new(
            aeg_maia::net::Connector::new(),
            aeg_maia::timer::TimerService::new(),
            &crate::HttpConfig::default(),
        );
        assert!(matches!(short.poll(&worker, Waker::noop(), true), Err(400)));
    }

    #[test]
    fn respond_can_be_delegated_a_previously_buffered_upload() {
        // A wrapper can choose the proxy after its own buffered body checks.
        let origin = TcpListener::bind("127.0.0.1:0").unwrap();
        origin.set_nonblocking(true).unwrap();
        let handler =
            ReverseProxyHandler::new(RemoteEndpoint::new(origin.local_addr().unwrap()).unwrap());
        for (field, data, expected) in [
            ("Content-Length: 3", "abc", "abc"),
            (
                "Transfer-Encoding: chunked",
                "3\r\nabc\r\n0\r\n\r\n",
                "3\r\nabc\r\n0\r\n\r\n",
            ),
        ] {
            let wire = format!("POST / HTTP/1.1\r\nHost: example.org\r\n{field}\r\n\r\n{data}");
            let ctx = upload_context(wire.as_bytes());
            let Reply::Pending(mut exchange) = handler.respond(&ctx) else {
                panic!()
            };
            let worker = ExchangeContext::new(
                aeg_maia::net::Connector::new(),
                aeg_maia::timer::TimerService::new(),
                &crate::HttpConfig::default(),
            );
            let deadline = Instant::now() + Duration::from_secs(2);
            loop {
                assert!(Instant::now() < deadline);
                match exchange.poll(&worker, Waker::noop(), true).unwrap() {
                    ExchangePoll::Wait(None) => break,
                    ExchangePoll::Wait(Some(_)) => std::thread::sleep(Duration::from_millis(1)),
                    ExchangePoll::Yield => continue,
                    _ => panic!("expected response wait"),
                }
            }
            let (mut peer, _) = origin.accept().unwrap();
            peer.set_nonblocking(false).unwrap();
            peer.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
            drop(exchange);
            let mut received = String::new();
            peer.read_to_string(&mut received).unwrap();
            assert_eq!(received.split_once("\r\n\r\n").unwrap().1, expected);
        }
    }
}
