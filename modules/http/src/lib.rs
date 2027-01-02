//! Versioned HTTP service. Configuration and routing are shared; wire codecs live
//! in `v1`, `v2`, and `v3`. HTTP/1, HTTP/2 and HTTP/3 are implemented.
//!
//! The master validates and declares shared listeners and regions. Accepted connections,
//! parser buffers and access contexts belong to each worker. Request IDs use fresh
//! OS randomness, timestamps and bounded HTTP header samples for each request.
//! No business socket or request state is created while registering this module.

mod access;
mod admission;
mod byteclass;
mod cache;
mod clock;
mod compression;
pub mod config;
#[cfg(test)]
mod config_includes;
mod exchange;
mod fields;
mod handlers;
mod huffman;
mod matcher;
mod negotiation;
#[cfg(test)]
mod parity;
pub mod phase;
mod proxy;
mod proxy_protocol;
pub use proxy_protocol::ProxyTransport;
mod rate;
mod request_id;
mod response;
mod reverse_proxy;
pub mod router;
mod scheduler;
mod static_files;
mod timeout;
pub mod tls;
pub mod types;
mod upload;
pub mod v1;
pub mod v2;
pub mod v3;
pub mod websocket;
mod wire;

pub use config::{
    CacheConfig, CompressionConfig, HttpConfig, HttpListenerConfig, ListenerTls, MatchType,
    ProxyBalance, ProxyHttpVersion, RouteConfig, SendProxyProtocol, SiteConfig, SiteTlsConfig,
    TrustedProxy, UpstreamConfig, WebSocketUpstream,
};
#[doc(hidden)]
pub use exchange::ResponseTrailers;
pub use handlers::RouteHandlers;
pub use phase::{
    Continuation, HttpSubmodule, Phase, PhaseAction, PhaseConfig, PhaseHandler, PhaseLog,
    PhaseRegistry,
};
pub use reverse_proxy::{
    FastCgiHandler, ProxyBackend, ProxyHealthConfig, ProxyTlsConfig, ReverseProxyHandler,
};
pub use router::Router;
pub use static_files::StaticFileHandler;
pub use tls::HttpTlsConfig;
pub use types::{
    AccessLog, BodyMode, BodySink, Exchange, ExchangePoll, Handler, Header, Http1BodyHint,
    HttpContext, Reply, Request, Response, StreamResponse, TcpMetadata, Version,
};

use admission::Admission;
use aeg_maia::config::Config;
use aeg_maia::logging::Level;
use aeg_maia::module::{Module, QuicReceiveQueues, WorkerContext};
use aeg_maia::net::tls::{ClientTlsDeclaration, TcpTlsContext, TlsContextManager, TlsContextSpec};
use aeg_maia::net::{AcceptedConnection, Connector, ListenerSpec, Resolver, quic};
use aeg_maia::timer::TimerService;
use aeg_maia::variables::RegistryBuilder;
use config::TcpMode;
use scheduler::Scheduler;
use std::borrow::Cow;
use std::collections::HashMap;
use std::io::{Read, Write};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
#[cfg(windows)]
use std::time::Duration;
use std::time::Instant;

const CONNECTIONS_PER_TICK: usize = 64;
const UNAVAILABLE: &[u8] =
    b"HTTP/1.1 503 Service Unavailable\r\nConnection: close\r\nContent-Length: 0\r\n\r\n";
pub const VARIABLES: [&str; 21] = [
    "remote_addr",
    "client_ip",
    "remote_port",
    "server_addr",
    "server_port",
    "peer_addr",
    "http_host",
    "request_id",
    "request_time",
    "upstream_response_time",
    "path",
    "uri",
    "request_url",
    "http_method",
    "http_status",
    "tls_server_name",
    "tls_alpn",
    "tls_version",
    "tls_cipher_suite",
    "tls_resumed",
    "tls_client_cert_sha256",
];

/// Register the HTTP instance without creating worker resources.
pub fn register(registry: &mut aeg_maia::module::Registry) -> Result<(), String> {
    registry.register(Arc::new(HttpModule::new()))
}

type HandlerFactory =
    dyn Fn(&WorkerContext, &HttpConfig) -> Result<Arc<dyn Handler>, String> + Send + Sync;

/// Shared storage is reserved even before the first listener is enabled. Variable
/// definitions are available even when a record has no HTTP request context.
#[derive(Default)]
pub struct HttpModule {
    handler_factory: Option<Box<HandlerFactory>>,
    submodules: Vec<Box<dyn HttpSubmodule>>,
    early_handlers: Vec<phase::EarlyHandlerFactory>,
    state: Mutex<Option<WorkerState>>,
}

/// I/O services shared by exchanges on one worker. Create after fork,
/// using the same connector and timer service that drive the worker loop.
pub struct ExchangeContext {
    pub connector: Connector,
    pub resolver: Resolver,
    forwarded_hosts: router::HostIndex,
    upstreams: Arc<reverse_proxy::Pool>,
    upstream_buffers: Option<admission::BufferHint>,
    proxy_limit: Arc<reverse_proxy::WorkerLimit>,
    checks: Mutex<reverse_proxy::Checks>,
    shared: Option<Arc<reverse_proxy::SharedWorker>>,
    cache_refreshes: Arc<cache::Refreshes>,
    cache_generation: u64,
    cache_epochs: Option<Arc<cache::shared::Epochs>>,
    cache_hot: Option<Arc<cache::hot::Hot>>,
    files: static_files::Files,
    timers: TimerService,
    phases: phase::PhaseEngine,
}

impl ExchangeContext {
    pub fn new(connector: Connector, timers: TimerService, config: &HttpConfig) -> Self {
        Self::for_worker(
            connector,
            timers,
            config,
            router::forwarded_hosts(config),
            1,
        )
    }

    fn for_worker(
        connector: Connector,
        timers: TimerService,
        config: &HttpConfig,
        forwarded_hosts: router::HostIndex,
        workers: usize,
    ) -> Self {
        Self {
            connector,
            resolver: Resolver::default(),
            phases: phase::PhaseEngine::default(),
            forwarded_hosts,
            upstreams: reverse_proxy::Pool::new(timers.clone(), config),
            upstream_buffers: None,
            timers,
            proxy_limit: reverse_proxy::WorkerLimit::new(config.proxy_max_in_flight),
            checks: Mutex::default(),
            shared: None,
            cache_refreshes: cache::Refreshes::new(config),
            cache_generation: 0,
            cache_epochs: None,
            cache_hot: None,
            files: static_files::Files::new(config, workers),
        }
    }

    /// Cumulative worker-local refusals due to proxy concurrency and socket
    /// budgets. Upstream HTTP statuses and health failures are not counted.
    pub fn proxy_overload_rejections(&self) -> usize {
        self.proxy_limit.rejected()
    }
}

struct TcpListenerPolicy {
    proxy_protocol: bool,
    send_proxy: bool,
    // A wildcard requires getsockname on each accepted socket.
    tcp: Option<Arc<TcpMetadata>>,
    mode: TcpMode,
    tls: Option<TcpTlsContext>,
    matcher: Arc<router::VirtualHostMatcher>,
}

struct WorkerState {
    tcp: HashMap<String, TcpListenerPolicy>,
    config: Arc<HttpConfig>,
    #[cfg(target_os = "linux")]
    balance_proxy_connections: bool,
    access_fields: types::AccessFields,
    connections: Scheduler,
    // A rejected connection can only receive the fixed 503. Never parse a
    // request or assign application buffers to one of these sockets.
    #[cfg(windows)]
    rejected: Vec<(Instant, AcceptedConnection)>,
    quic: Vec<v3::Server>,
    #[cfg(target_os = "linux")]
    quic_batch: quic::ReceiveBatch,
    // Stop after draining/dropping requests and before dropping worker services.
    _phase_modules: phase::Started,
    exchanges: Arc<ExchangeContext>,
    refresh_allowed: bool,
    admission: Admission,
    draining: bool,
}

#[cfg(windows)]
impl WorkerState {
    fn reject_http1(&mut self, mut connection: AcceptedConnection, now: Instant) {
        // On Windows an accept can race the client's first write. Closing
        // immediately in that gap can reset the socket before it reads 503.
        // Bound both the number of pending rejections and their lifetime.
        const MAX_DEFERRED: usize = 16;
        if matches!(connection.read(&mut [0; 1024]), Err(e) if e.kind() == std::io::ErrorKind::WouldBlock)
            && self.rejected.len() < MAX_DEFERRED
        {
            self.rejected
                .push((now + Duration::from_millis(25), connection));
        } else {
            let _ = connection.write_all(UNAVAILABLE);
        }
    }

    fn flush_rejections(&mut self) {
        if self.rejected.is_empty() {
            return;
        }
        let now = Instant::now();
        self.rejected.retain_mut(|(deadline, connection)| {
            if matches!(connection.read(&mut [0; 1024]), Err(e) if e.kind() == std::io::ErrorKind::WouldBlock)
                && now < *deadline
            {
                return true;
            }
            let _ = connection.write_all(UNAVAILABLE);
            false
        });
    }
}

impl HttpModule {
    /// Construct an inert module. Runtime state is created only by worker start.
    pub fn new() -> Self {
        Self::default()
    }

    /// Add a statically linked implementation to the HTTP catalog. Configuration
    /// selects enabled instances. The same catalog must be built in each process.
    pub fn with_submodule(mut self, module: impl HttpSubmodule + 'static) -> Self {
        self.submodules.push(Box::new(module));
        self
    }

    /// Attach a PostRead handler directly, without a phase_modules entry.
    /// These hooks run in insertion order before configured callbacks, after
    /// admission and target validation. The canonical path prefix is compared
    /// literally against the original URI. Check the full target and method
    /// before returning [`PhaseAction::EarlyRespond`], or pass with [`PhaseAction::Next`].
    ///
    /// Like [`HttpSubmodule::register`], the factory must be pure and create a
    /// fresh handler for each compilation. Bind resources in on_worker_start.
    pub fn with_early_handler<F>(mut self, prefix: impl Into<String>, factory: F) -> Self
    where
        F: Fn() -> Arc<dyn PhaseHandler> + Send + Sync + 'static,
    {
        self.early_handlers.push(phase::EarlyHandlerFactory {
            prefix: prefix.into(),
            build: Box::new(factory),
        });
        self
    }

    fn compile_phases(&self, config: &HttpConfig) -> Result<phase::PhaseEngine, String> {
        phase::PhaseEngine::compile_with_early(config, &self.submodules, &self.early_handlers)
    }

    /// Replace configured routing with a fork-safe handler. Module-wide host,
    /// path, framing and admission checks still apply. Use with_handler_factory
    /// to allocate resources after fork or delegate to the configured router.
    pub fn with_handler(handler: Arc<dyn Handler>) -> Self {
        Self::with_handler_factory(move |_, _| Ok(handler.clone()))
    }

    /// The factory runs once at worker start. The closure itself must be inert
    /// in the master. Use [`Router::with_handler_factory`] for per-route handlers.
    pub fn with_handler_factory<F>(factory: F) -> Self
    where
        F: Fn(&WorkerContext, &HttpConfig) -> Result<Arc<dyn Handler>, String>
            + Send
            + Sync
            + 'static,
    {
        Self {
            handler_factory: Some(Box::new(factory)),
            ..Self::default()
        }
    }
}

fn listener_specs(config: &Config, udp: bool) -> Result<Vec<ListenerSpec>, String> {
    let config = HttpConfig::parse(config.modules.get("http"))?;
    let mut specs = Vec::new();
    for group in config.listener_groups() {
        let enabled = if udp {
            group.supports("v3")
        } else {
            group.tcp_mode().is_some()
        };
        if !enabled {
            continue;
        }
        for (offset, address) in group.addresses.iter().enumerate() {
            specs.push(ListenerSpec {
                name: group.name(offset),
                address: address
                    .parse()
                    .map_err(|error| format!("HTTP listen {address}: {error}"))?,
            });
        }
    }
    Ok(specs)
}

fn quic_listener_limits(
    config: &HttpConfig,
    shared: &mut Option<quic::Config>,
    handshake_timeout_ms: u64,
) -> quic::Config {
    // The drain timeout scans every published route. Only the handshake
    // timeout varies between the worker's QUIC listeners.
    let base = shared.get_or_insert_with(|| v3::limits(config, handshake_timeout_ms));
    quic::Config {
        handshake_timeout_ms,
        ..*base
    }
}

#[cfg(any(target_os = "linux", test))]
fn multiplexed_accept_budget(config: &HttpConfig, workers: usize, budget: usize) -> usize {
    // ALPN is still unknown at accept time. A TLS burst can grow the core
    // batch enough to place a whole group of persistent H2 sockets on one
    // worker. Limit that burst without reducing service for existing peers.
    if budget <= 1 || workers <= 1 || !config.supports("v2") || !config.supports("v3") {
        return budget;
    }
    // Every worker now handles QUIC, even for one UDP address. Listener
    // count no longer tells us whether another worker is less busy.
    budget.min(2)
}

#[cfg(any(target_os = "linux", test))]
fn balance_proxy_connections(config: &HttpConfig) -> bool {
    config.supports("v1")
        && config.all_routes().any(|route| {
            route.fastcgi_pass.is_some()
                || route.proxy_pass.is_some()
                || route.proxy_backends.is_some()
                || route.proxy_upstream.is_some()
        })
}

// Admission has recorded whether HTTP/1 can serve static files. TCP and
// HTTP/3 share one immutable worker policy after route compilation.
fn worker_config(mut config: HttpConfig) -> Arc<HttpConfig> {
    config.websocket_routes_compiled = config.has_websocket_routes();
    config.routes = Vec::new();
    config.phase_modules = Vec::new();
    config.sites = Vec::new();
    config.upstreams.clear();
    // The core resolver owns the normalized SNI index and certified keys.
    // Listener policies have already been bound. Keep the union of protocols
    // for shared capacity and scheduling decisions, without scanning listeners
    // on every accept or retaining their TLS source material.
    if !config.listeners.is_empty() {
        config.versions = Some(
            ["v1", "v2", "v3"]
                .into_iter()
                .filter(|version| config.supports(version))
                .map(str::to_owned)
                .collect(),
        );
        config.version = "v1".into();
        config.listen.extend(
            std::mem::take(&mut config.listeners)
                .into_iter()
                .map(|l| l.address),
        );
    }
    if let Some(tls) = &mut config.tls {
        tls.server_names = Vec::new();
        tls.sni = Vec::new();
    }
    Arc::new(config)
}

fn log_seconds(elapsed: std::time::Duration) -> Cow<'static, str> {
    if elapsed < std::time::Duration::from_millis(1) {
        return Cow::Borrowed("0.000");
    }
    Cow::Owned(format!(
        "{}.{:03}",
        elapsed.as_secs(),
        elapsed.subsec_millis()
    ))
}

fn tls_log_hex(prefix: &str, bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut hex = String::with_capacity(prefix.len() + bytes.len() * 2);
    hex.push_str(prefix);
    for &byte in bytes {
        hex.push(HEX[(byte >> 4) as usize] as char);
        hex.push(HEX[(byte & 15) as usize] as char);
    }
    hex
}

impl Module for HttpModule {
    fn name(&self) -> &str {
        "http"
    }

    fn validate(&self, config: Option<&toml::Value>) -> Result<(), String> {
        for spec in self.validate_and_declare_tls(config)? {
            spec.validate()?;
        }
        TlsContextManager::validate_clients(self.client_tls_policies(config)?)
    }

    fn validate_and_declare_tls(
        &self,
        config: Option<&toml::Value>,
    ) -> Result<Vec<TlsContextSpec>, String> {
        let config = HttpConfig::parse(config)?;
        self.compile_phases(&config)?;
        config.effective_tls()
    }

    fn client_tls_policies(
        &self,
        config: Option<&toml::Value>,
    ) -> Result<Vec<ClientTlsDeclaration>, String> {
        reverse_proxy::tls_declarations(&HttpConfig::parse(config)?)
    }

    fn register_variables(
        &self,
        _config: &Config,
        variables: &mut RegistryBuilder,
    ) -> Result<(), String> {
        for name in VARIABLES {
            variables.register(name, move |context| {
                let Some(access) = context.get::<AccessLog>() else {
                    return Ok(None);
                };
                let value = match name {
                    "remote_addr" | "client_ip" => {
                        access.client_ip.map(|ip| Cow::Owned(ip.to_string()))
                    }
                    "remote_port" => access
                        .peer_addr
                        .map(|addr| Cow::Owned(addr.port().to_string())),
                    "server_addr" => access
                        .local_addr
                        .map(|addr| Cow::Owned(addr.ip().to_string())),
                    "server_port" => access
                        .local_addr
                        .map(|addr| Cow::Owned(addr.port().to_string())),
                    "peer_addr" => access.peer_addr.map(|addr| Cow::Owned(addr.to_string())),
                    "http_host" => access.http_host.as_deref().map(Cow::Borrowed),
                    "request_id" => Some(Cow::Borrowed(access.request_id.as_str())),
                    "request_time" => access.request_time.map(log_seconds),
                    "upstream_response_time" => access.upstream_response_time.map(log_seconds),
                    "path" => access.path().map(Cow::Borrowed),
                    "uri" => access.uri.as_deref().map(Cow::Borrowed),
                    "request_url" => access.request_url.as_deref().map(Cow::Borrowed),
                    "http_method" => access.method.as_deref().map(Cow::Borrowed),
                    "http_status" => Some(Cow::Owned(access.status.to_string())),
                    "tls_server_name" => access
                        .tls
                        .as_ref()
                        .and_then(|tls| tls.server_name.as_deref())
                        .map(Cow::Borrowed),
                    "tls_alpn" => access
                        .tls
                        .as_ref()
                        .and_then(|tls| tls.negotiated_alpn.as_deref())
                        .map(|alpn| match std::str::from_utf8(alpn) {
                            Ok(value) if !value.chars().any(char::is_control) => {
                                Cow::Borrowed(value)
                            }
                            _ => Cow::Owned(tls_log_hex("0x", alpn)),
                        }),
                    "tls_version" => access
                        .tls
                        .as_ref()
                        .and_then(|tls| tls.protocol_version)
                        .map(|version| match version {
                            0x0303 => Cow::Borrowed("TLSv1.2"),
                            0x0304 => Cow::Borrowed("TLSv1.3"),
                            _ => Cow::Owned(format!("0x{version:04x}")),
                        }),
                    "tls_cipher_suite" => access
                        .tls
                        .as_ref()
                        .and_then(|tls| tls.cipher_suite)
                        .map(|cipher| Cow::Owned(format!("0x{cipher:04x}"))),
                    "tls_client_cert_sha256" => access
                        .tls
                        .as_ref()
                        .and_then(|tls| tls.client_cert_sha256.as_ref())
                        .map(|fingerprint| Cow::Owned(tls_log_hex("", fingerprint))),
                    "tls_resumed" => access
                        .tls
                        .as_ref()
                        .map(|tls| Cow::Borrowed(if tls.resumed { "true" } else { "false" })),
                    _ => unreachable!("static HTTP variable set"),
                };
                Ok(value)
            })?;
        }
        Ok(())
    }

    fn listeners(&self, config: &Config) -> Result<Vec<ListenerSpec>, String> {
        listener_specs(config, false)
    }

    fn udp_listeners(&self, config: &Config) -> Result<Vec<ListenerSpec>, String> {
        listener_specs(config, true)
    }

    fn is_quic_listener(&self, _name: &str) -> bool {
        true
    }

    fn quic_receive_queues(&self, config: &Config) -> Result<QuicReceiveQueues, String> {
        let http = HttpConfig::parse(config.modules.get(self.name()))?;
        Ok(http
            .http3_receive_queues
            .map_or(QuicReceiveQueues::Auto, QuicReceiveQueues::AtLeast))
    }

    fn shared_regions(&self, config: &Config) -> Result<Vec<aeg_maia::memory::RegionSpec>, String> {
        let http = HttpConfig::parse_for_runtime(config.modules.get(self.name()))?;
        // Keep one immutable layout across changes to listeners, routing,
        // worker counts and live limits. Older workers may still be draining.
        let bytes = config.memory.region_bytes;
        let admission = admission::region(&http, bytes)?;
        let hot = cache::hot::region(bytes);
        let pool = (bytes / 8 * 3).saturating_sub(hot.bytes + 256);
        let mut regions = reverse_proxy::regions(&http, pool, config.process.workers)?;
        regions.push(admission);
        regions.push(cache::shared::region(bytes));
        regions.push(hot);
        Ok(regions)
    }

    fn shared_zones(&self, config: &Config) -> Result<Vec<aeg_maia::memory::ZoneSpec>, String> {
        // These tags identify key semantics, not a particular generation.
        // Groups with different effective configurations already get distinct
        // keys within one pool. Live quota changes keep all committed leases.
        self.shared_regions(config)?
            .into_iter()
            .map(|spec| {
                let keys = match spec.name.as_str() {
                    "admission" => *b"LEASEIP2",
                    "upstream_pool" => *b"UPGROUP1",
                    cache::shared::NAME => return Ok(cache::shared::zone(spec)),
                    cache::hot::NAME => {
                        return Ok(
                            aeg_maia::memory::ZoneSpec::from(spec).schema(1, cache::hot::SCHEMA)
                        );
                    }
                    _ => return Err(format!("unknown HTTP shared region {:?}", spec.name)),
                };
                Ok(aeg_maia::memory::ZoneSpec::from(spec).schema(1, u64::from_le_bytes(keys)))
            })
            .collect()
    }

    fn start(&self, ctx: &WorkerContext) -> Result<(), String> {
        let mut config = HttpConfig::parse_for_runtime(ctx.config.modules.get(self.name()))?;
        let phases = self.compile_phases(&config)?;
        config.access_log &= ctx.logger.enabled(Level::Info);
        let enabled = config.has_listeners();
        let custom = self
            .handler_factory
            .as_ref()
            .map(|factory| factory(ctx, &config))
            .transpose()?;
        let (handler, forwarded_hosts) = router::worker_handler(&config, custom, &ctx.tls)?;
        // Resolve every handle before starting hooks. Each QUIC endpoint owns
        // all receive queues for its listeners and no queues from other policies.
        // Only routes that emit a preamble need a downstream-specific pool.
        // Resolve named groups in their own routing scope, once at startup.
        let send_proxy_scopes: std::collections::HashSet<_> = config
            .proxy_tables()
            .filter(|table| {
                table.routes.iter().any(|route| {
                    route.send_proxy_protocol.unwrap_or_default() != SendProxyProtocol::Off
                        || route
                            .proxy_upstream
                            .as_deref()
                            .and_then(|name| config.resolve_upstream(table, name))
                            .is_some_and(|resolved| {
                                resolved.group.send_proxy_protocol != SendProxyProtocol::Off
                            })
                })
            })
            .map(|table| table.routing.key())
            .collect();
        let mut tcp = HashMap::new();
        let mut quic = Vec::new();
        let mut shared_limits = None;
        for group in config.listener_groups() {
            if group.addresses.is_empty() {
                continue;
            }
            let context = group.context_name();
            let routing_key = group.routing.key();
            let matcher = Arc::new(handler.for_listener(routing_key.as_deref())?);
            if let Some(mode) = group.tcp_mode() {
                let tls = group
                    .tls
                    .map(|_| ctx.tls.tcp(self.name(), &context).cloned())
                    .transpose()?;
                let proxy_protocol = group.proxy_protocol();
                // Custom handlers may construct proxy routes independently of
                // the static tables. Give those connections the same identity
                // and pool retirement as a configured sending route.
                let send_proxy = self.handler_factory.is_some()
                    || phases.custom_content
                    || send_proxy_scopes.contains(&routing_key);
                for (offset, address) in group.addresses.iter().enumerate() {
                    let fixed = address
                        .parse::<std::net::SocketAddr>()
                        .ok()
                        .filter(|address| !address.ip().is_unspecified() && address.port() != 0)
                        .map(|local| {
                            Arc::new(TcpMetadata {
                                local_addr: Some(local),
                                proxy_transport: None,
                            })
                        });
                    tcp.insert(
                        group.name(offset),
                        TcpListenerPolicy {
                            proxy_protocol,
                            send_proxy,
                            tcp: fixed,
                            mode,
                            tls: tls.clone(),
                            matcher: matcher.clone(),
                        },
                    );
                }
            }
            if group.supports("v3") {
                let tls = ctx.tls.quic(self.name(), &context)?;
                let mut sockets = Vec::new();
                for offset in 0..group.addresses.len() {
                    sockets.extend(
                        ctx.connector
                            .udp_listeners(self.name(), &group.name(offset)),
                    );
                }
                // Derive the drain guard before worker_config drops route definitions.
                let limits =
                    quic_listener_limits(&config, &mut shared_limits, tls.handshake_timeout_ms());
                quic.push((matcher, tls, limits, sockets));
            }
        }
        let mut exchanges = ExchangeContext::for_worker(
            ctx.connector.clone(),
            ctx.timers.clone(),
            &config,
            forwarded_hosts,
            ctx.config.process.workers,
        );
        exchanges.phases = phases;
        let memory = ctx.shared.clone();
        exchanges.cache_generation = memory.generation_id(ctx.generation);
        exchanges.cache_epochs = Some(cache::shared::Epochs::attach(&memory)?);
        exchanges.cache_hot = Some(cache::hot::Hot::attach(
            &memory,
            exchanges.cache_generation,
            ctx.peers.shared_slot(ctx.slot),
            ctx.incarnation,
            Some(ctx.peers.clone()),
        )?);
        exchanges.shared = Some(reverse_proxy::SharedWorker::new(
            memory.clone(),
            &config,
            ctx,
        )?);
        #[cfg(target_os = "linux")]
        let balance_proxy_connections = balance_proxy_connections(&config);
        let admission = Admission::shared(
            memory,
            &config,
            admission::capacity(ctx.config.memory.region_bytes),
            ctx.peers.shared_slot(ctx.slot),
            ctx.incarnation,
        )?;
        let config = worker_config(config);
        // A replacement may be the first survivor to see a confirmed exit.
        admission.flush(ctx.peers.shared_reaped())?;
        exchanges.files.budget = Some(admission.buffer_hint());
        exchanges.upstream_buffers = Some(admission.buffer_hint());
        let _ = exchanges
            .cache_refreshes
            .budget
            .set(admission.buffer_hint());
        let phase_modules = if enabled {
            exchanges.phases.start(ctx, &exchanges)?
        } else {
            phase::Started::default()
        };
        let mut state = WorkerState {
            _phase_modules: phase_modules,
            tcp,
            #[cfg(target_os = "linux")]
            balance_proxy_connections,
            quic: Vec::with_capacity(quic.len()),
            #[cfg(target_os = "linux")]
            quic_batch: quic::ReceiveBatch::default(),
            admission,
            access_fields: types::AccessFields::for_logger(&ctx.logger),
            exchanges: Arc::new(exchanges),
            refresh_allowed: false,
            config,
            connections: Scheduler::new(ctx.timers.clone()),
            #[cfg(windows)]
            rejected: Vec::new(),
            draining: false,
        };
        if enabled {
            handler.on_worker_start(&state.exchanges)?;
            for (matcher, tls, limits, sockets) in quic {
                state
                    .quic
                    .push(v3::start(ctx, &state, matcher, tls, limits, sockets));
            }
        }
        *self.state.lock().map_err(|_| "http state poisoned")? = Some(state);
        if enabled {
            let _ = ctx.logger.info(self.name(), "HTTP module started");
        }
        Ok(())
    }

    #[cfg(target_os = "linux")]
    fn prefer_single_accept(&self, ctx: &WorkerContext) -> bool {
        self.accept_budget(ctx, 2) <= 1
    }

    #[cfg(target_os = "linux")]
    fn accept_budget(&self, ctx: &WorkerContext, budget: usize) -> usize {
        let Ok(guard) = self.state.try_lock() else {
            return budget;
        };
        match guard.as_ref() {
            Some(state) if state.balance_proxy_connections => state.admission.accept_budget(
                // The shared admission count includes QUIC connections.
                // Count both locally, including pending handshakes, so the
                // worker's TCP budget reflects its actual combined load.
                state.connections.len()
                    + state
                        .quic
                        .iter()
                        .map(v3::Server::connection_count)
                        .sum::<usize>(),
                ctx.config.process.workers,
                budget,
            ),
            Some(state) => {
                multiplexed_accept_budget(&state.config, ctx.config.process.workers, budget)
            }
            _ => budget,
        }
    }

    fn on_connection(
        &self,
        listener: &str,
        connection: AcceptedConnection,
        ctx: &WorkerContext,
    ) -> Result<(), String> {
        let mut connection = connection;
        let mut guard = self.state.lock().map_err(|_| "http state poisoned")?;
        let state = guard.as_mut().ok_or("HTTP module has not started")?;
        let policy = state
            .tcp
            .get(listener)
            .ok_or_else(|| format!("unknown HTTP TCP listener {listener:?}"))?;
        let mode = policy.mode;
        let transport = admission::Transport::Tcp {
            http1_only: mode == TcpMode::Http1,
            tls: policy.tls.is_some(),
        };
        let now = Instant::now();
        let lease = if state.draining || !ctx.accepting.load(Ordering::Acquire) {
            None
        } else {
            connection.peer_addr().ok().and_then(|peer| {
                state.admission.reserve_transport(
                    peer,
                    &state.config,
                    transport,
                    policy.proxy_protocol,
                )
            })
        };
        let Some(mut lease) = lease else {
            let warning = state.admission.rejection_warning(now);
            if !policy.proxy_protocol && transport.plain_http1() {
                #[cfg(windows)]
                state.reject_http1(connection, now);
                #[cfg(not(windows))]
                {
                    // Discard one pending fragment to avoid a TCP reset on close.
                    let _ = connection.read(&mut [0; 1024]);
                    let _ = connection.write(UNAVAILABLE);
                }
            }
            drop(guard);
            if let Some(count) = warning {
                let _ = ctx.logger.warn(
                    self.name(),
                    format_args!("HTTP connection rejected: capacity or draining (count={count})"),
                );
            }
            return Ok(());
        };
        // Apply the HTTP policy after admission and outside the accept mutex.
        connection
            .set_tcp_nodelay(state.config.tcp_nodelay)
            .map_err(|error| format!("set TCP_NODELAY: {error}"))?;
        let local = if let Some(tcp) = &policy.tcp {
            lease.tcp = Some(tcp.clone());
            tcp.local_addr.expect("fixed listener address")
        } else {
            let Ok(local) = connection.local_addr() else {
                return Ok(());
            };
            lease.tcp = Some(Arc::new(TcpMetadata {
                local_addr: Some(local),
                proxy_transport: None,
            }));
            local
        };
        let exchanges = state.exchanges.clone();
        let fields = state.access_fields;
        if !policy.proxy_protocol {
            if policy.send_proxy {
                let pair = aeg_maia::net::proxy_protocol::ProxyEndpoints {
                    source: lease.peer_addr,
                    destination: local,
                };
                lease.set_transport(None, Some(pair), Some(&exchanges));
            }
            if let Some(tls) = &policy.tls {
                if connection.start_tls_context(tls).is_err() {
                    // TLS setup failure affects only this connection.
                    return Ok(());
                }
            }
        }
        ctx.connector
            .register_connection(&connection)
            .map_err(|error| error.to_string())?;
        let connection = if policy.proxy_protocol {
            scheduler::Connection::Proxy(Some(proxy_protocol::Handshake::new(
                connection, policy, now, lease, exchanges, fields,
            )))
        } else {
            scheduler::Connection::start_tcp(connection, mode, now, lease, exchanges, fields)
        };
        state
            .connections
            .insert(connection, &state.config, policy.matcher.clone())
            .map(|_| ())
    }

    fn on_network_ready(&self, ids: &[u64], ctx: &WorkerContext) -> Result<(), String> {
        let logs = {
            let mut guard = self.state.lock().map_err(|_| "http state poisoned")?;
            let state = guard.as_mut().ok_or("HTTP module has not started")?;
            state
                .connections
                .network_ready(ids, &state.config, state.draining)?
        };
        // As with callbacks in tick, never invoke log resolvers under the state lock.
        for access in logs {
            let _ = ctx
                .logger
                .info_with_context(self.name(), "HTTP request handled", &access);
        }
        Ok(())
    }

    fn tick(&self, ctx: &WorkerContext) -> Result<(), String> {
        let mut warning = None;
        let refusals;
        let (tcp_logs, udp_logs) = {
            let mut guard = self.state.lock().map_err(|_| "http state poisoned")?;
            let state = guard.as_mut().ok_or("HTTP module has not started")?;
            #[cfg(windows)]
            state.flush_rejections();
            let reaped = ctx.peers.shared_reaped();
            if let Some(shared) = &state.exchanges.shared {
                shared.reap(&reaped)?;
                shared.flush()?;
            }
            let accepting = !state.draining && ctx.accepting.load(Ordering::Acquire);
            let h3_workers = if accepting && !state.quic.is_empty() {
                ctx.config.process.workers
            } else {
                0
            };
            refusals = state.admission.begin_turn(reaped, h3_workers)?;
            state.refresh_allowed = accepting;
            if accepting {
                state.exchanges.poll_health_checks();
                state.exchanges.poll_cache_refreshes();
            }
            // Both transports get their own bounded turn on mixed listeners.
            let tcp_logs = if !state.tcp.is_empty() {
                state.connections.tick(&state.config, state.draining)?
            } else {
                Vec::new()
            };
            let mut udp_logs = Vec::new();
            let mut rejected = 0u64;
            for quic in &mut state.quic {
                let admit = |peer| state.admission.acquire_quic(peer, &state.config);
                #[cfg(target_os = "linux")]
                let logs = quic.tick_with_batch(&mut state.quic_batch, admit)?;
                #[cfg(not(target_os = "linux"))]
                let logs = quic.tick(admit)?;
                rejected = rejected.saturating_add(quic.take_capacity_rejections());
                if udp_logs.is_empty() {
                    udp_logs = logs;
                } else {
                    udp_logs.extend(logs);
                }
            }
            if rejected > 0 {
                warning = state.admission.rejection_batch(Instant::now(), rejected);
            }
            (tcp_logs, udp_logs)
        };
        // Resolve getters and enqueue rendered records outside the state mutex.
        if let Some(counts) = refusals {
            if counts.busy != 0 || counts.buffer != 0 {
                let _ = ctx.logger.warn(
                    self.name(),
                    format_args!(
                        "HTTP reservations refused: admission_busy={} buffer_limit={}",
                        counts.busy, counts.buffer
                    ),
                );
            }
            if counts.deferred() {
                let _ = ctx.logger.info(
                    self.name(),
                    format_args!(
                        "HTTP stream admission deferred: h2_deferred={} h3_deferred={} h1_deferred={}",
                        counts.h2_deferred, counts.h3_deferred, counts.h1_deferred
                    ),
                );
            }
        }
        if let Some(count) = warning {
            let _ = ctx.logger.warn(
                self.name(),
                format_args!("HTTP/3 connection attempts rejected: capacity (count={count})"),
            );
        }
        for access in tcp_logs.into_iter().chain(udp_logs) {
            let _ = ctx
                .logger
                .info_with_context(self.name(), "HTTP request handled", &access);
        }
        Ok(())
    }

    fn has_pending_work(&self) -> bool {
        self.state.lock().is_ok_and(|state| {
            state.as_ref().is_some_and(|s| {
                s.exchanges
                    .cache_refreshes
                    .has_pending_work(s.refresh_allowed)
                    || s.connections.has_pending_work()
                    || s.quic.iter().any(v3::Server::has_pending_work)
            })
        })
    }

    fn quiesce(&self, ctx: &WorkerContext) {
        let enabled = self
            .state
            .lock()
            .map(|mut state| {
                state.as_mut().is_some_and(|state| {
                    state.draining = true;
                    state.exchanges.cache_refreshes.close();
                    state.exchanges.upstreams.close();
                    state
                        .exchanges
                        .checks
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .clear();
                    state.connections.wake_all();
                    for quic in &mut state.quic {
                        quic.quiesce();
                    }
                    state.config.has_listeners()
                })
            })
            .unwrap_or(false);
        if enabled {
            let _ = ctx.logger.info(self.name(), "HTTP module quiescing");
        }
    }

    fn is_drained(&self) -> bool {
        self.state
            .lock()
            .map(|state| {
                state.as_ref().is_none_or(|state| {
                    #[cfg(windows)]
                    if !state.rejected.is_empty() {
                        return false;
                    }
                    state.connections.is_empty()
                        && state.quic.iter().all(v3::Server::is_drained)
                        && state
                            .exchanges
                            .shared
                            .as_ref()
                            .is_none_or(|shared| shared.is_drained(Instant::now()))
                })
            })
            .unwrap_or(false)
    }

    fn stop(&self, ctx: &WorkerContext) {
        // Let request destructors and submodule stop callbacks run outside the lock.
        let state = self.state.lock().ok().and_then(|mut state| state.take());
        let enabled = state.is_some_and(|state| state.config.has_listeners());
        if enabled {
            let _ = ctx.logger.info(self.name(), "HTTP module stopped");
        }
    }
}

#[cfg(test)]
mod tests {
    mod custom_proxy_protocol;
    use super::*;
    use aeg_maia::module::Registry;
    use aeg_maia::variables::Scope;

    #[test]
    fn http3_receive_queues_defaults_to_auto_and_bounds_explicit_reservations() {
        let module = HttpModule::new();
        let v3 = "version = 'v3'\ntls = {certificate='cert.pem', private_key='key.pem'}";
        let policy = |option: &str| {
            let mut config = Config::default();
            config
                .modules
                .insert("http".into(), format!("{v3}\n{option}").parse().unwrap());
            module.quic_receive_queues(&config)
        };
        assert_eq!(policy("").unwrap(), QuicReceiveQueues::Auto);
        for value in ["-1", "0", "257", "true", "'4'"] {
            let error = policy(&format!("http3_receive_queues = {value}")).unwrap_err();
            assert!(error.contains("http3_receive_queues"), "{error}");
        }
        for count in [1, 4, 256] {
            let result = policy(&format!("http3_receive_queues = {count}"));
            #[cfg(not(windows))]
            assert_eq!(result.unwrap(), QuicReceiveQueues::AtLeast(count));
            #[cfg(windows)]
            assert!(result.unwrap_err().contains("requires Linux"));
        }
    }

    #[test]
    fn http3_drain_covers_site_proxy_timeouts_without_changing_the_default() {
        let config = HttpConfig {
            proxy_response_timeout_ms: Some(1000),
            sites: vec![SiteConfig {
                server_names: vec!["tenant.test".into()],
                routes: vec![RouteConfig {
                    proxy_pass: Some("localhost:9000".into()),
                    proxy_response_timeout_ms: Some(60_000),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        };
        config::DRAIN_TIMEOUT_SCANS.set(0);
        let mut shared_limits = None;
        let limits = quic_listener_limits(&config, &mut shared_limits, 5_000);
        let other = quic_listener_limits(&config, &mut shared_limits, 7_000);
        assert_eq!(limits.handshake_timeout_ms, 5_000);
        assert_eq!(other.handshake_timeout_ms, 7_000);
        assert_eq!(limits.drain_timeout_ms, other.drain_timeout_ms);
        assert_eq!(config::DRAIN_TIMEOUT_SCANS.get(), 1);
        let config = worker_config(config);
        assert_eq!(config.effective_proxy_response_timeout_ms(), 1000);
        assert_eq!(limits.drain_timeout_ms, 30_000 + 15_000 + 60_000 + 30_000);
    }

    #[test]
    fn worker_config_releases_compiled_sni_entries_before_sharing_with_http3() {
        let config = HttpConfig {
            versions: Some(vec!["v1".into(), "v2".into(), "v3".into()]),
            tls: Some(HttpTlsConfig {
                client_auth: tls::ClientAuth::Required,
                client_ca_file: Some("ca.pem".into()),
                certificate: "cert.pem".into(),
                private_key: "key.pem".into(),
                server_names: vec!["*.edge.test".into()],
                sni: vec![tls::SniCertificateConfig {
                    server_names: vec!["api.edge.test".into()],
                    certificate: "api-cert.pem".into(),
                    private_key: "api-key.pem".into(),
                }],
                ..Default::default()
            }),
            ..Default::default()
        };
        let config = worker_config(config);
        assert!(config.supports("v3"));
        assert!(matches!(
            config.listener_groups().next().unwrap().tcp_mode(),
            Some(TcpMode::Negotiate)
        ));
        let tls = config.tls.as_ref().unwrap();
        assert_eq!(tls.sni.capacity(), 0);
        assert_eq!(tls.server_names.capacity(), 0);
        assert_eq!(tls.client_auth, tls::ClientAuth::Required);
    }

    #[test]
    fn log_seconds_borrows_submillisecond_values() {
        use std::time::Duration;
        for elapsed in [Duration::ZERO, Duration::from_nanos(999_999)] {
            assert!(matches!(log_seconds(elapsed), Cow::Borrowed("0.000")));
        }
        assert_eq!(log_seconds(Duration::from_millis(1)), "0.001");
        assert_eq!(log_seconds(Duration::from_secs(1)), "1.000");
    }

    #[test]
    fn tls_log_hex_preserves_every_octet_and_prefix() {
        let bytes: Vec<u8> = (0..=255).collect();
        let expected: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
        assert_eq!(tls_log_hex("", &bytes), expected);
        assert_eq!(tls_log_hex("0x", &bytes), format!("0x{expected}"));
    }

    #[test]
    fn mixed_accept_bursts_share_tcp_independently_of_udp_address_count() {
        let mut config = HttpConfig {
            listen: vec!["127.0.0.1:8443".into()],
            versions: Some(vec!["v1".into(), "v2".into(), "v3".into()]),
            ..Default::default()
        };
        for budget in [0, 1, 2, 4, 8, 16] {
            assert_eq!(multiplexed_accept_budget(&config, 1, budget), budget);
            assert_eq!(multiplexed_accept_budget(&config, 4, budget), budget.min(2));
        }
        config.versions = Some(vec!["v2".into(), "v3".into()]);
        assert_eq!(multiplexed_accept_budget(&config, 2, 8), 2);
        config.listen.push("127.0.0.1:9443".into());
        assert_eq!(multiplexed_accept_budget(&config, 2, 8), 2);
        for versions in [vec!["v1", "v2"], vec!["v1", "v3"], vec!["v2"], vec!["v3"]] {
            config.versions = Some(versions.into_iter().map(str::to_owned).collect());
            assert_eq!(multiplexed_accept_budget(&config, 4, 16), 16);
        }
    }

    #[test]
    fn enabling_quic_keeps_tcp_proxy_accept_balancing_for_site_routes() {
        let mut config = HttpConfig {
            versions: Some(vec!["v1".into(), "v2".into()]),
            sites: vec![SiteConfig {
                server_names: vec!["a.test".into()],
                routes: vec![RouteConfig {
                    proxy_pass: Some("127.0.0.1:9000".into()),
                    ..Default::default()
                }],
                ..Default::default()
            }],
            ..Default::default()
        };
        assert!(balance_proxy_connections(&config));
        config.versions.as_mut().unwrap().push("v3".into());
        assert!(balance_proxy_connections(&config));
        config.versions = Some(vec!["v3".into()]);
        assert!(!balance_proxy_connections(&config));
        config.versions = None;
        config.sites.clear();
        assert!(!balance_proxy_connections(&config));
    }

    #[test]
    fn http_zone_identities_cover_the_schema_and_allow_new_groups() {
        let mut registry = Registry::new();
        register(&mut registry).unwrap();
        let mut config = Config::default();
        let zones = registry.zone_plan(&config).unwrap();
        assert_eq!(zones.len(), 4);
        assert_eq!(zones[2].kind, aeg_maia::memory::LayoutKind::Atomic);
        assert_ne!(zones[0].compatibility, zones[1].compatibility);
        assert_ne!(zones[0].compatibility, zones[2].compatibility);
        assert_ne!(zones[1].compatibility, zones[2].compatibility);
        assert!(
            zones
                .iter()
                .all(|zone| zone.shards == 1 && zone.version == 1 && zone.compatibility != 0)
        );
        config.process.workers = 3;
        config.modules.insert(
            "http".into(),
            toml::from_str(
                r#"
            listen = ["127.0.0.1:8080"]
            max_connections = 456
            [upstreams.api]
            backends = [{address='localhost:8081'}, {address='localhost:8082'}]
            [[routes]]
            proxy_upstream = "api"
            cache = {}
        "#,
            )
            .unwrap(),
        );
        assert_eq!(registry.zone_plan(&config).unwrap(), zones);
    }

    #[test]
    fn shared_layout_is_stable_across_enablement_scaling_and_limit_changes() {
        let mut registry = Registry::new();
        register(&mut registry).unwrap();
        let mut config = Config::default();
        let plan = registry.shared_plan(&config).unwrap();
        assert_eq!(plan.len(), 4);
        assert_eq!(plan[0].name, "http::upstream_pool");
        assert_eq!(plan[1].name, "http::admission");
        assert_eq!(plan[2].name, "http::cache_epochs");
        assert_eq!(plan[2].bytes, 32 * 1024);
        assert_eq!(plan[3].name, "http::cache_hot");
        assert!(plan.iter().map(|s| s.bytes).sum::<usize>() < config.memory.region_bytes);
        for (workers, limit) in [(1, 1), (2, 1024), (8, 8192), (1, 8193), (2, 65536)] {
            config.process.workers = workers;
            config.modules.insert(
                "http".into(),
                toml::from_str(&format!(
                    "listen = ['127.0.0.1:8080']\nmax_connections = {limit}"
                ))
                .unwrap(),
            );
            if limit <= 8192 {
                assert_eq!(registry.shared_plan(&config).unwrap(), plan);
            } else {
                assert!(
                    registry
                        .shared_plan(&config)
                        .unwrap_err()
                        .contains("memory.region_bytes")
                );
            }
        }
        config.memory.region_bytes = 8 * 1024 * 1024;
        assert!(registry.shared_plan(&config).is_ok());
    }

    #[test]
    fn unpublished_defaults_still_validate_but_do_not_open_static_directories() {
        let source = r#"
            listen = [{address = "127.0.0.1:8080", sites = []}]
            routes = [{static_root = "missing/unused-static-root"}]
        "#;
        let value = source.parse().unwrap();
        let configured = HttpConfig::parse(Some(&value)).unwrap();
        assert!(Router::new(&configured).is_err());
        let runtime = HttpConfig::parse_for_runtime(Some(&value)).unwrap();
        router::worker_handler(&runtime, None, &Default::default()).unwrap();
        let invalid = source
            .replace("missing/unused-static-root", "")
            .parse()
            .unwrap();
        let error = HttpConfig::parse_for_runtime(Some(&invalid)).unwrap_err();
        assert!(error.contains("static_root"), "{error}");
    }

    #[test]
    fn unpublished_default_probes_do_not_reserve_stream_capacity() {
        let mut config = Config::default();
        let capacity = admission::capacity(config.memory.region_bytes);
        let source = format!(
            r#"
            max_connections = {capacity}
            [upstreams.api]
            backends = [{{address = "127.0.0.1:8082"}}]
            health = {{path = "/ready"}}
            [[routes]]
            proxy_upstream = "api"
            proxy_http_version = "v2"
            [[listeners]]
            address = "127.0.0.1:8080"
            routes = [{{proxy_upstream = "api"}}]
            "#
        );
        let module = HttpModule::new();
        config
            .modules
            .insert("http".into(), source.parse().unwrap());
        module.shared_regions(&config).unwrap();
        let inherited = format!("{source}\n[[listeners]]\naddress='127.0.0.1:8081'");
        config
            .modules
            .insert("http".into(), inherited.parse().unwrap());
        let error = module.shared_regions(&config).unwrap_err();
        assert!(error.contains("plus 1 stream records"), "{error}");
    }

    #[test]
    fn unpublished_defaults_validate_explicit_tls_files_without_binding_contexts() {
        let value = toml::from_str(
            r#"
            [upstreams.api]
            backends = [{address = "https://live.test"}]
            tls = {verify = false}
            [upstreams.unused]
            backends = [{address = "https://unused.test"}]
            [[routes]]
            proxy_upstream = "unused"
            [[sites]]
            server_names = ["inactive.test"]
            [[sites.routes]]
            proxy_pass = "https://inactive.test"
            proxy_tls = {ca_file = "missing/roots.pem"}
            [[listeners]]
            address = "127.0.0.1:8080"
            routes = [{proxy_upstream = "api"}]
            "#,
        )
        .unwrap();
        let module = HttpModule::new();
        let declarations = module.client_tls_policies(Some(&value)).unwrap();
        let bound: Vec<_> = declarations
            .iter()
            .filter(|decl| !decl.protocols.is_empty())
            .map(|decl| decl.location.as_str())
            .collect();
        assert_eq!(bound, [r#"upstreams["api"].tls"#]);
        let error = module.validate(Some(&value)).unwrap_err();
        assert!(
            error.contains("sites[0].routes[0].proxy_tls.ca_file"),
            "{error}"
        );
    }

    #[test]
    fn module_check_reports_unreadable_upstream_roots_before_worker_start() {
        let config = toml::from_str(
            "[[routes]]\nproxy_pass = 'https://example.test'\nproxy_tls = { ca_file = 'missing/roots.pem' }",
        )
        .unwrap();
        assert!(
            HttpModule::new()
                .validate_and_declare_tls(Some(&config))
                .is_ok()
        );
        let error = HttpModule::new().validate(Some(&config)).unwrap_err();
        assert!(
            error.contains("routes[0]") && error.contains("proxy_tls.ca_file"),
            "{error}"
        );
    }

    fn assert_http_protocols(declaration: &ClientTlsDeclaration) {
        use aeg_maia::net::tls::ClientTlsProtocol::{Quic, Tcp};
        assert_eq!(
            declaration.protocols,
            [
                Tcp(b"http/1.1".to_vec()),
                Tcp(b"h2".to_vec()),
                Quic(b"h3".to_vec())
            ],
            "{}",
            declaration.location,
        );
    }

    #[test]
    fn implicit_upstream_tls_is_declared_for_bound_https_and_wss_only() {
        let config = toml::from_str(
            r#"
            [upstreams.fallback]
            backends = [{address="https://global.test"}]
            [upstreams.shadowed]
            backends = [{address="https://unused.test"}]
            [[routes]]
            proxy_pass = "HTTPS://origin.test"
            [[routes]]
            path = "/plain"
            proxy_pass = "http://plain.test"
            [[routes]]
            path = "/socket"
            websocket = true
            proxy_backends = [{address="wSs://socket.test"}]
            [[sites]]
            server_names = ["site.test"]
            [sites.upstreams.shadowed]
            backends = [{address="wss://site-socket.test"}]
            [[sites.routes]]
            proxy_upstream = "shadowed"
            websocket = true
            [[sites.routes]]
            path = "/shared"
            proxy_upstream = "fallback"
            [[sites.routes]]
            path = "/local"
            proxy_pass = "https://local.test"
            "#,
        )
        .unwrap();
        let declarations = HttpModule::new()
            .client_tls_policies(Some(&config))
            .unwrap();
        let mut locations = declarations
            .iter()
            .map(|d| d.location.as_str())
            .collect::<Vec<_>>();
        locations.sort_unstable();
        assert_eq!(
            locations,
            [
                "routes[0].proxy_pass",
                "routes[2].proxy_backends[0].address",
                "sites[0].routes[2].proxy_pass",
                "sites[0].upstreams[\"shadowed\"].backends[0].address",
                "upstreams[\"fallback\"].backends[0].address",
            ]
        );
        assert!(
            declarations
                .iter()
                .all(|d| d.policy.verify && d.policy.ca_file.is_none())
        );
        for declaration in declarations {
            assert_http_protocols(&declaration);
        }
    }

    #[test]
    fn upstream_declarations_cover_unused_and_overridden_policies_without_io() {
        let config = toml::from_str(
            r#"
            [upstreams.unused]
            tls = {ca_file = "unused.pem"}
            backends = [{address="https://origin.test", tls={ca_file="node.pem"}}]
            [[routes]]
            proxy_pass = "https://origin.test"
            proxy_tls = {ca_file="route.pem"}
            [[sites]]
            server_names = ["site.test"]
            [sites.upstreams.api]
            tls = {ca_file = "site.pem"}
            backends = [{address="https://origin.test", tls={ca_file="site-node.pem"}}]
            [[sites.routes]]
            proxy_backends = [{address="https://origin.test", tls={ca_file="backend.pem"}}]
            proxy_tls = {ca_file="site-route.pem"}
            "#,
        )
        .unwrap();
        let declarations = HttpModule::new()
            .client_tls_policies(Some(&config))
            .unwrap();
        let locations: std::collections::BTreeMap<_, _> = declarations
            .iter()
            .map(|d| (d.policy.ca_file.as_deref().unwrap(), d.location.as_str()))
            .collect();
        assert_eq!(locations.len(), 7);
        for declaration in &declarations {
            match declaration.policy.ca_file.as_deref().unwrap() {
                "route.pem" | "backend.pem" => assert_http_protocols(declaration),
                _ => assert!(declaration.protocols.is_empty(), "{}", declaration.location),
            }
        }
        assert_eq!(locations["unused.pem"], "upstreams[\"unused\"].tls");
        assert_eq!(
            locations["node.pem"],
            "upstreams[\"unused\"].backends[0].tls"
        );
        assert_eq!(locations["route.pem"], "routes[0].proxy_tls");
        assert_eq!(locations["site.pem"], "sites[0].upstreams[\"api\"].tls");
        assert_eq!(
            locations["site-node.pem"],
            "sites[0].upstreams[\"api\"].backends[0].tls"
        );
        assert_eq!(
            locations["backend.pem"],
            "sites[0].routes[0].proxy_backends[0].tls"
        );
        assert_eq!(locations["site-route.pem"], "sites[0].routes[0].proxy_tls");
    }

    #[test]
    fn registration_adds_one_http_instance_without_worker_state() {
        let mut registry = Registry::new();
        let existing = registry.modules().len();
        register(&mut registry).unwrap();
        assert_eq!(registry.modules().len(), existing + 1);
        let http = &registry.modules()[existing];
        assert_eq!(http.name(), "http");
        assert!(http.is_drained());
        assert!(http.listeners(&Config::default()).unwrap().is_empty());
        assert!(register(&mut registry).is_err());
    }

    #[test]
    fn unconfigured_http_declares_no_listeners_and_getters_are_lazy() {
        let http = HttpModule::new();
        http.validate(None).unwrap();
        assert!(http.listeners(&Config::default()).unwrap().is_empty());
        assert!(http.is_drained());
        let mut builder = RegistryBuilder::new();
        http.register_variables(&Config::default(), &mut builder)
            .unwrap();
        let variables = builder.build();
        for name in VARIABLES {
            assert!(variables.contains(name));
            assert!(variables.resolve(name, &Scope::new()).unwrap().is_none());
        }
    }

    #[test]
    fn inline_tls_listener_planning_does_not_load_worker_keys() {
        let http = HttpModule::new();
        let mut config = Config::default();
        config.modules.insert(
            "http".into(),
            toml::Value::Table(toml::toml! {
                listen = ["127.0.0.1:443"]
                [tls]
                certificate = "missing.crt"
                private_key = "missing.key"
            }),
        );
        let listeners = http.listeners(&config).unwrap();
        assert_eq!(listeners.len(), 1);
        assert_eq!(listeners[0].address.to_string(), "127.0.0.1:443");
    }

    #[test]
    fn request_values_are_resolved_through_the_common_registry() {
        let mut builder = RegistryBuilder::new();
        HttpModule::new()
            .register_variables(&Config::default(), &mut builder)
            .unwrap();
        let variables = builder.build();
        let request = Request {
            peer_addr: Some("[2001:db8::1]:1234".parse().unwrap()),
            tcp: None,
            client_ip: Some("192.0.2.4".parse().unwrap()),
            tls: None,
            method: "GET".into(),
            uri: "/health?probe=one".into(),
            version: Version::Http11,
            headers: vec![Header {
                name: "Host".into(),
                value: "audit.test:7777".into(),
            }],
            body: vec![],
        };
        let mut access = AccessLog::from_request(&request, "r-42".into(), 200);
        let scope = Scope::new().with_data(&access);
        for name in ["request_time", "upstream_response_time"] {
            assert!(variables.resolve(name, &scope).unwrap().is_none());
        }
        access.request_time = Some(std::time::Duration::from_micros(1_002_999));
        access.upstream_response_time = Some(std::time::Duration::ZERO);
        let scope = Scope::new().with_data(&access);
        for (name, expected) in [
            ("remote_addr", "192.0.2.4"),
            ("client_ip", "192.0.2.4"),
            ("remote_port", "1234"),
            ("peer_addr", "[2001:db8::1]:1234"),
            ("http_host", "audit.test:7777"),
            ("request_id", "r-42"),
            ("request_time", "1.002"),
            ("upstream_response_time", "0.000"),
            ("uri", "/health"),
            ("request_url", "http://audit.test:7777/health"),
            ("path", "/health"),
            ("http_method", "GET"),
            ("http_status", "200"),
        ] {
            assert_eq!(variables.resolve(name, &scope).unwrap().unwrap(), expected);
        }
    }

    #[test]
    fn tls_variables_resolve_from_scope_and_render_binary_alpn_safely() {
        use aeg_maia::net::TlsHandshakeInfo;
        let mut builder = RegistryBuilder::new();
        HttpModule::new()
            .register_variables(&Config::default(), &mut builder)
            .unwrap();
        let variables = builder.build();
        let mut access = AccessLog {
            peer_addr: None,
            local_addr: None,
            client_ip: None,
            tls: Some(Arc::new(TlsHandshakeInfo {
                client_cert_sha256: Some([0x0a; 32]),
                server_name: Some("example.test".into()),
                negotiated_alpn: Some(b"http/1.1".to_vec()),
                protocol_version: Some(0x0304),
                cipher_suite: Some(0x1301),
                resumed: false,
                client_hello: None,
            })),
            http_host: None,
            request_id: "error-id".into(),
            request_time: None,
            upstream_response_time: None,
            uri: None,
            request_url: None,
            method: None,
            status: 400,
        };
        for (name, expected) in [
            ("tls_server_name", "example.test"),
            ("tls_alpn", "http/1.1"),
            ("tls_version", "TLSv1.3"),
            ("tls_cipher_suite", "0x1301"),
            ("tls_resumed", "false"),
            (
                "tls_client_cert_sha256",
                "0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a",
            ),
        ] {
            assert_eq!(
                variables
                    .resolve(name, &Scope::new().with_data(&access))
                    .unwrap()
                    .unwrap(),
                expected
            );
        }
        for (bytes, expected) in [(vec![0xff, 0], "0xff00"), (b"a\nb".to_vec(), "0x610a62")] {
            Arc::make_mut(access.tls.as_mut().unwrap()).negotiated_alpn = Some(bytes);
            assert_eq!(
                variables
                    .resolve("tls_alpn", &Scope::new().with_data(&access))
                    .unwrap()
                    .unwrap(),
                expected
            );
        }
        for (version, expected) in [(0x0303, "TLSv1.2"), (0x1234, "0x1234")] {
            Arc::make_mut(access.tls.as_mut().unwrap()).protocol_version = Some(version);
            assert_eq!(
                variables
                    .resolve("tls_version", &Scope::new().with_data(&access))
                    .unwrap()
                    .unwrap(),
                expected
            );
        }
        let tls = Arc::make_mut(access.tls.as_mut().unwrap());
        tls.server_name = None;
        tls.negotiated_alpn = None;
        tls.protocol_version = None;
        tls.cipher_suite = None;
        tls.client_cert_sha256 = None;
        tls.resumed = true;
        for name in [
            "tls_server_name",
            "tls_alpn",
            "tls_version",
            "tls_cipher_suite",
            "tls_client_cert_sha256",
        ] {
            assert!(
                variables
                    .resolve(name, &Scope::new().with_data(&access))
                    .unwrap()
                    .is_none()
            );
        }
        assert_eq!(
            variables
                .resolve("tls_resumed", &Scope::new().with_data(&access))
                .unwrap()
                .unwrap(),
            "true"
        );
        access.tls = None;
        for name in [
            "tls_server_name",
            "tls_alpn",
            "tls_version",
            "tls_cipher_suite",
            "tls_client_cert_sha256",
            "tls_resumed",
        ] {
            assert!(
                variables
                    .resolve(name, &Scope::new().with_data(&access))
                    .unwrap()
                    .is_none()
            );
        }
    }

    #[test]
    fn http_variables_are_known_before_logging_consumer_validation() {
        let mut modules = Registry::new();
        modules.register(Arc::new(HttpModule::new())).unwrap();
        let mut config = Config::default();
        config.logging.format = "{http_host} {request_id} {request_time} {upstream_response_time} {uri} {request_url} {http_status} {tls_server_name} {tls_alpn} {tls_version} {tls_cipher_suite} {tls_resumed} {tls_client_cert_sha256}".into();
        modules.validate(&config).unwrap();
        config.logging.format = "{http_typo}".into();
        assert!(modules.validate(&config).unwrap_err().contains("http_typo"));
    }

    #[test]
    fn v2_uses_tcp_and_v3_requires_tls() {
        let http = HttpModule::new();
        let v2 = "version = 'v2'\nlisten = ['127.0.0.1:8080']"
            .parse()
            .unwrap();
        http.validate(Some(&v2)).unwrap();
        let mut config = Config::default();
        config.modules.insert("http".into(), v2);
        assert_eq!(http.listeners(&config).unwrap().len(), 1);
        assert!(http.udp_listeners(&config).unwrap().is_empty());
        assert!(
            http.validate(Some(&"version = 'v3'".parse().unwrap()))
                .unwrap_err()
                .contains("requires [modules.http.tls]")
        );
    }

    #[test]
    fn http_module_can_be_shared_as_a_module_handle() {
        fn send_sync<T: Send + Sync>() {}
        send_sync::<HttpModule>();
    }
}
