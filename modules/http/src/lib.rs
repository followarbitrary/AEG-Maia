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
pub mod config;
mod exchange;
mod fields;
mod handlers;
mod huffman;
mod matcher;
#[cfg(test)]
mod parity;
pub mod phase;
mod proxy;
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
    CacheConfig, HttpConfig, MatchType, RouteConfig, TrustedProxy, UpstreamConfig,
    WebSocketUpstream,
};
pub use handlers::RouteHandlers;
pub use phase::{
    Continuation, HttpSubmodule, Phase, PhaseAction, PhaseConfig, PhaseHandler, PhaseLog,
    PhaseRegistry,
};
pub use reverse_proxy::{ProxyBackend, ProxyHealthConfig, ProxyTlsConfig, ReverseProxyHandler};
pub use router::Router;
pub use static_files::StaticFileHandler;
pub use tls::HttpTlsConfig;
pub use types::{
    AccessLog, BodyMode, BodySink, Exchange, ExchangePoll, Handler, Header, Http1BodyHint,
    HttpContext, Reply, Request, Response, StreamResponse, Version,
};

use admission::Admission;
use aeg_maia::config::Config;
use aeg_maia::logging::Level;
use aeg_maia::module::{Module, WorkerContext};
use aeg_maia::net::tls::rustls;
use aeg_maia::net::{AcceptedConnection, Connector, ListenerSpec, Resolver};
use aeg_maia::timer::TimerService;
use aeg_maia::variables::RegistryBuilder;
use scheduler::Scheduler;
use std::borrow::Cow;
use std::io::{Read, Write};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const CONNECTIONS_PER_TICK: usize = 64;
const UNAVAILABLE: &[u8] =
    b"HTTP/1.1 503 Service Unavailable\r\nConnection: close\r\nContent-Length: 0\r\n\r\n";
pub const VARIABLES: [&str; 16] = [
    "remote_addr",
    "client_ip",
    "remote_port",
    "peer_addr",
    "http_host",
    "request_id",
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
    // Inherited across fork. On Windows the worker rebuilding the admission
    // table derives its shared IP hash salt from this private seed.
    admission_hash: std::hash::RandomState,
    handler_factory: Option<Box<HandlerFactory>>,
    submodules: Vec<Box<dyn HttpSubmodule>>,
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
            files: static_files::Files::new(config, workers),
        }
    }

    /// Cumulative worker-local refusals due to proxy concurrency and socket
    /// budgets. Upstream HTTP statuses and health failures are not counted.
    pub fn proxy_overload_rejections(&self) -> usize {
        self.proxy_limit.rejected()
    }
}

struct WorkerState {
    config: HttpConfig,
    #[cfg(target_os = "linux")]
    balance_proxy_connections: bool,
    access_fields: types::AccessFields,
    handler: Arc<dyn Handler>,
    connections: Scheduler,
    // A rejected connection can only receive the fixed 503. Never parse a
    // request or assign application buffers to one of these sockets.
    #[cfg(windows)]
    rejected: Vec<(Instant, AcceptedConnection)>,
    quic: Option<v3::Server>,
    // Stop after draining/dropping requests and before dropping worker services.
    _phase_modules: phase::Started,
    exchanges: Arc<ExchangeContext>,
    admission: Admission,
    draining: bool,
    tls: Option<(Arc<rustls::ServerConfig>, Duration)>,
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
    if (config.version == "v3") != udp {
        return Ok(Vec::new());
    }
    config
        .listen
        .iter()
        .enumerate()
        .map(|(index, address)| {
            Ok(ListenerSpec {
                name: format!("http-{index}"),
                address: address
                    .parse()
                    .map_err(|error| format!("http.listen[{index}]: {error}"))?,
            })
        })
        .collect()
}

impl Module for HttpModule {
    fn name(&self) -> &str {
        "http"
    }

    fn validate(&self, config: Option<&toml::Value>) -> Result<(), String> {
        let config = HttpConfig::parse(config)?;
        phase::PhaseEngine::compile(&config, &self.submodules)?;
        if let Some(tls) = &config.tls {
            tls.load_for_version(&config.version)?;
        }
        for (name, group) in &config.upstreams {
            if let Some(tls) = &group.tls {
                tls.validate_files()
                    .map_err(|e| format!("HTTP upstreams[{name:?}]: {e}"))?;
            }
            for (index, node) in group.backends.iter().enumerate() {
                if let Some(tls) = &node.tls {
                    tls.validate_files()
                        .map_err(|e| format!("HTTP upstreams[{name:?}].backends[{index}]: {e}"))?;
                }
            }
        }
        for (index, route) in config.routes.iter().enumerate() {
            if let Some(tls) = &route.proxy_tls {
                tls.validate_files()
                    .map_err(|e| format!("HTTP routes[{index}]: {e}"))?;
            }
            if let Some(nodes) = &route.proxy_backends {
                for (node, backend) in nodes.iter().enumerate() {
                    if let Some(tls) = &backend.tls {
                        tls.validate_files().map_err(|e| {
                            format!("HTTP routes[{index}].proxy_backends[{node}]: {e}")
                        })?;
                    }
                }
            }
        }
        Ok(())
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
                    "peer_addr" => access.peer_addr.map(|addr| Cow::Owned(addr.to_string())),
                    "http_host" => access.http_host.as_deref().map(Cow::Borrowed),
                    "request_id" => Some(Cow::Borrowed(access.request_id.as_str())),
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
                            _ => Cow::Owned(format!(
                                "0x{}",
                                alpn.iter()
                                    .map(|byte| format!("{byte:02x}"))
                                    .collect::<String>()
                            )),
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

    fn shared_regions(&self, config: &Config) -> Result<Vec<aeg_maia::memory::RegionSpec>, String> {
        let http = HttpConfig::parse(config.modules.get(self.name()))?;
        // Keep one immutable layout across changes to listeners, routing,
        // worker counts and live limits. Older workers may still be draining.
        let bytes = config.memory.region_bytes;
        let admission = admission::region(&http, bytes)?;
        let mut regions = reverse_proxy::regions(&http, bytes / 8 * 3, config.process.workers)?;
        regions.push(admission);
        Ok(regions)
    }

    fn start(&self, ctx: &WorkerContext) -> Result<(), String> {
        let mut config = HttpConfig::parse(ctx.config.modules.get(self.name()))?;
        let phases = phase::PhaseEngine::compile(&config, &self.submodules)?;
        config.access_log &= ctx.logger.enabled(Level::Info);
        let enabled = !config.listen.is_empty();
        let custom = self
            .handler_factory
            .as_ref()
            .map(|factory| factory(ctx, &config))
            .transpose()?;
        let (handler, forwarded_hosts) = router::worker_handler(&config, custom)?;
        // Certificate/key I/O and rustls state are worker-private, loaded once.
        let tls = config
            .tls
            .as_ref()
            .map(|tls| {
                let timeout = Duration::from_millis(tls.handshake_timeout_ms);
                tls.load_for_version(&config.version)
                    .map(|server| (server, timeout))
            })
            .transpose()?;
        let mut exchanges = ExchangeContext::for_worker(
            ctx.connector.clone(),
            ctx.timers.clone(),
            &config,
            forwarded_hosts,
            ctx.config.process.workers,
        );
        exchanges.phases = phases;
        let memory = ctx.shared.clone();
        exchanges.shared = Some(reverse_proxy::SharedWorker::new(
            memory.clone(),
            &config,
            ctx,
        )?);
        #[cfg(target_os = "linux")]
        let balance_proxy_connections = config.version == "v1"
            && config.routes.iter().any(|route| {
                route.proxy_pass.is_some()
                    || route.proxy_backends.is_some()
                    || route.proxy_upstream.is_some()
            });
        config.websocket_routes_compiled = websocket::extended::enabled(&config);
        let admission = Admission::shared(
            memory,
            &config,
            admission::capacity(ctx.config.memory.region_bytes),
            self.admission_hash.clone(),
            ctx.slot,
            ctx.incarnation,
        )?;
        // Admission has recorded whether HTTP/1 can serve static files.
        // The handler and phase engine now own the compiled configuration.
        config.routes = Vec::new();
        config.phase_modules = Vec::new();
        config.upstreams.clear();
        // A replacement may be the first survivor to see a confirmed exit.
        admission.flush(ctx.peers.reaped())?;
        exchanges.files.budget = Some(admission.buffer_hint());
        exchanges.upstream_buffers = Some(admission.buffer_hint());
        let phase_modules = if enabled {
            exchanges.phases.start(ctx, &exchanges)?
        } else {
            phase::Started::default()
        };
        let mut state = WorkerState {
            _phase_modules: phase_modules,
            #[cfg(target_os = "linux")]
            balance_proxy_connections,
            quic: None,
            admission,
            access_fields: types::AccessFields::for_logger(&ctx.logger),
            exchanges: Arc::new(exchanges),
            config,
            handler,
            connections: Scheduler::new(ctx.timers.clone()),
            #[cfg(windows)]
            rejected: Vec::new(),
            draining: false,
            tls,
        };
        if enabled {
            state.handler.on_worker_start(&state.exchanges)?;
            if state.config.version == "v3" {
                let (tls, _) = state.tls.take().ok_or("HTTP v3 requires TLS")?;
                state.quic = Some(v3::start(ctx, &state, tls));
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
                state.connections.len(),
                ctx.config.process.workers,
                budget,
            ),
            _ => budget,
        }
    }

    fn on_connection(
        &self,
        _listener: &str,
        connection: AcceptedConnection,
        ctx: &WorkerContext,
    ) -> Result<(), String> {
        let mut connection = connection;
        let mut guard = self.state.lock().map_err(|_| "http state poisoned")?;
        let state = guard.as_mut().ok_or("HTTP module has not started")?;
        if state.config.version == "v3" {
            return Err("HTTP v3 requires a UDP listener".into());
        }
        let now = Instant::now();
        let lease = if state.draining || !ctx.accepting.load(Ordering::Acquire) {
            None
        } else {
            connection
                .peer_addr()
                .ok()
                .and_then(|peer| state.admission.acquire(peer, &state.config))
        };
        let Some(lease) = lease else {
            let warning = state.admission.rejection_warning(now);
            let plaintext_v1 = state.tls.is_none() && state.config.version == "v1";
            if plaintext_v1 {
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
        if let Some((server, timeout)) = &state.tls {
            if connection
                .start_tls_server(server.clone(), *timeout)
                .is_err()
            {
                // TLS setup failure affects only this connection.
                return Ok(());
            }
        }
        ctx.connector
            .register_connection(&connection)
            .map_err(|error| error.to_string())?;
        if state.config.version == "v2" {
            state.connections.insert(
                v2::Connection::new(
                    connection,
                    now,
                    lease,
                    state.exchanges.clone(),
                    state.access_fields,
                ),
                &state.config,
            )
        } else {
            state.connections.insert(
                v1::Connection::new(connection, now)
                    .with_exchanges(state.exchanges.clone())
                    .with_limits(lease)
                    .with_access_fields(state.access_fields),
                &state.config,
            )
        }
        .map(|_| ())
    }

    fn on_network_ready(&self, ids: &[u64], ctx: &WorkerContext) -> Result<(), String> {
        let logs = {
            let mut guard = self.state.lock().map_err(|_| "http state poisoned")?;
            let state = guard.as_mut().ok_or("HTTP module has not started")?;
            state.connections.network_ready(
                ids,
                &state.config,
                state.handler.as_ref(),
                state.draining,
            )?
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
        let logs = {
            let mut guard = self.state.lock().map_err(|_| "http state poisoned")?;
            let state = guard.as_mut().ok_or("HTTP module has not started")?;
            #[cfg(windows)]
            state.flush_rejections();
            refusals = state.admission.flush(ctx.peers.reaped())?;
            if let Some(shared) = &state.exchanges.shared {
                shared.flush()?;
            }
            if !state.draining && ctx.accepting.load(Ordering::Acquire) {
                state.exchanges.poll_health_checks();
            }
            if let Some(quic) = &mut state.quic {
                let logs = quic.tick(|peer| state.admission.acquire(peer, &state.config))?;
                let rejected = quic.take_capacity_rejections();
                if rejected > 0 {
                    warning = state.admission.rejection_batch(Instant::now(), rejected);
                }
                logs
            } else {
                state
                    .connections
                    .tick(&state.config, state.handler.as_ref(), state.draining)?
            }
        };
        // Resolve getters and enqueue rendered records outside the state mutex.
        if let Some(counts) = refusals {
            let _ = ctx.logger.warn(
                self.name(),
                format_args!(
                    "HTTP reservations refused: admission_busy={} buffer_limit={}",
                    counts.busy, counts.buffer
                ),
            );
        }
        if let Some(count) = warning {
            let _ = ctx.logger.warn(
                self.name(),
                format_args!("HTTP/3 connection attempts rejected: capacity (count={count})"),
            );
        }
        for access in logs {
            let _ = ctx
                .logger
                .info_with_context(self.name(), "HTTP request handled", &access);
        }
        Ok(())
    }

    fn has_pending_work(&self) -> bool {
        self.state.lock().is_ok_and(|state| {
            state.as_ref().is_some_and(|s| {
                s.connections.has_pending_work()
                    || s.quic.as_ref().is_some_and(v3::Server::has_pending_work)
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
                    state.exchanges.upstreams.close();
                    state
                        .exchanges
                        .checks
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .clear();
                    state.connections.wake_all();
                    if let Some(quic) = &mut state.quic {
                        quic.quiesce();
                    }
                    !state.config.listen.is_empty()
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
                        && state.quic.as_ref().is_none_or(v3::Server::is_drained)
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
        let enabled = state.is_some_and(|state| !state.config.listen.is_empty());
        if enabled {
            let _ = ctx.logger.info(self.name(), "HTTP module stopped");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aeg_maia::module::Registry;
    use aeg_maia::variables::Scope;

    #[test]
    fn shared_layout_is_stable_across_enablement_scaling_and_limit_changes() {
        let mut registry = Registry::new();
        register(&mut registry).unwrap();
        let mut config = Config::default();
        let plan = registry.shared_plan(&config).unwrap();
        assert_eq!(plan.len(), 2);
        assert_eq!(plan[0].name, "http::upstream_pool");
        assert_eq!(plan[1].name, "http::admission");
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
    fn module_check_reports_unreadable_upstream_roots_before_worker_start() {
        let config = toml::from_str(
            "[[routes]]\nproxy_pass = 'https://example.test'\nproxy_tls = { ca_file = 'missing/roots.pem' }",
        )
        .unwrap();
        let error = HttpModule::new().validate(Some(&config)).unwrap_err();
        assert!(
            error.contains("routes[0]") && error.contains("proxy_tls.ca_file"),
            "{error}"
        );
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
        let access = AccessLog::from_request(&request, "r-42".into(), 200);
        let scope = Scope::new().with_data(&access);
        for (name, expected) in [
            ("remote_addr", "192.0.2.4"),
            ("client_ip", "192.0.2.4"),
            ("remote_port", "1234"),
            ("peer_addr", "[2001:db8::1]:1234"),
            ("http_host", "audit.test:7777"),
            ("request_id", "r-42"),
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
            client_ip: None,
            tls: Some(Arc::new(TlsHandshakeInfo {
                server_name: Some("example.test".into()),
                negotiated_alpn: Some(b"http/1.1".to_vec()),
                protocol_version: Some(0x0304),
                cipher_suite: Some(0x1301),
                resumed: false,
                client_hello: None,
            })),
            http_host: None,
            request_id: "error-id".into(),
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
        tls.resumed = true;
        for name in [
            "tls_server_name",
            "tls_alpn",
            "tls_version",
            "tls_cipher_suite",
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
        config.logging.format = "{http_host} {request_id} {uri} {request_url} {http_status} {tls_server_name} {tls_alpn} {tls_version} {tls_cipher_suite} {tls_resumed}".into();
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
