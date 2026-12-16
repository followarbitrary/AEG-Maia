//! Versioned HTTP service. Configuration and routing are shared; wire codecs live
//! in `v1`, `v2`, and `v3`. Only HTTP/1 is implemented.
//!
//! The master only validates and declares shared listeners. Accepted connections,
//! parser buffers and access contexts belong to each worker. Request IDs use fresh
//! OS randomness, timestamps and bounded HTTP header samples for each request.
//! No business socket or request state is created while registering this module.

mod admission;
mod byteclass;
pub mod config;
mod matcher;
mod proxy;
mod request_id;
pub mod router;
mod scheduler;
pub mod tls;
pub mod types;
pub mod v1;
pub mod v2;
pub mod v3;

pub use config::{HttpConfig, MatchType, RouteConfig, TrustedProxy};
pub use router::Router;
pub use tls::HttpTlsConfig;
pub use types::{AccessLog, Handler, Header, Request, Response, Version};

use admission::Admission;
use aeg_maia::config::Config;
use aeg_maia::logging::Level;
use aeg_maia::module::{Module, WorkerContext};
use aeg_maia::net::tls::rustls;
use aeg_maia::net::{AcceptedConnection, ListenerSpec};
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

/// Without a `[modules.http]` listener this module remains inert. Variable
/// definitions are available even when a record has no HTTP request context.
#[derive(Default)]
pub struct HttpModule {
    state: Mutex<Option<WorkerState>>,
}

struct WorkerState {
    config: HttpConfig,
    access_fields: types::AccessFields,
    router: Arc<Router>,
    connections: Scheduler,
    admission: Admission,
    draining: bool,
    tls: Option<(Arc<rustls::ServerConfig>, Duration)>,
}

impl HttpModule {
    /// Construct an inert module. Runtime state is created only by worker start.
    pub fn new() -> Self {
        Self::default()
    }
}

impl Module for HttpModule {
    fn name(&self) -> &str {
        "http"
    }

    fn validate(&self, config: Option<&toml::Value>) -> Result<(), String> {
        let config = HttpConfig::parse(config)?;
        if let Some(tls) = &config.tls {
            tls.validate()?;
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
        let config = HttpConfig::parse(config.modules.get(self.name()))?;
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

    fn start(&self, ctx: &WorkerContext) -> Result<(), String> {
        let mut config = HttpConfig::parse(ctx.config.modules.get(self.name()))?;
        config.access_log &= ctx.logger.enabled(Level::Info);
        let enabled = !config.listen.is_empty();
        let router = Arc::new(Router::new(&config)?);
        // The router now owns the compiled routes and shared response bodies.
        config.routes = Vec::new();
        // Certificate/key I/O and rustls state are worker-private, loaded once.
        let tls = config
            .tls
            .as_ref()
            .map(|tls| {
                let timeout = Duration::from_millis(tls.handshake_timeout_ms);
                tls.load().map(|server| (server, timeout))
            })
            .transpose()?;
        let state = WorkerState {
            admission: Admission::new(config.max_buffer_bytes),
            access_fields: types::AccessFields::for_logger(&ctx.logger),
            config,
            router,
            connections: Scheduler::new(ctx.timers.clone()),
            draining: false,
            tls,
        };
        *self.state.lock().map_err(|_| "http state poisoned")? = Some(state);
        if enabled {
            let _ = ctx.logger.info(self.name(), "HTTP module started");
        }
        Ok(())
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
        let now = Instant::now();
        let lease = if state.draining
            || !ctx.accepting.load(Ordering::Acquire)
            || state.connections.len() >= state.config.max_connections
        {
            None
        } else {
            connection
                .peer_addr()
                .ok()
                .and_then(|peer| state.admission.acquire(peer, &state.config))
        };
        let Some(lease) = lease else {
            let warning = state.admission.rejection_warning(now);
            let plaintext = state.tls.is_none();
            drop(guard);
            if plaintext {
                // Discard one pending fragment to avoid a TCP reset on close.
                // Neither wait on a slow peer nor send plaintext on a TLS port.
                let _ = connection.read(&mut [0; 1024]);
                let _ = connection.write(UNAVAILABLE);
            }
            drop(connection);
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
        state.connections.insert(
            v1::Connection::new(connection, now)
                .with_limits(lease)
                .with_access_fields(state.access_fields),
            &state.config,
        )
    }

    fn tick(&self, ctx: &WorkerContext) -> Result<(), String> {
        let logs = {
            let mut guard = self.state.lock().map_err(|_| "http state poisoned")?;
            let state = guard.as_mut().ok_or("HTTP module has not started")?;
            let WorkerState {
                config,
                router,
                connections,
                draining,
                ..
            } = state;
            connections.tick(config, router.as_ref(), *draining)?
        };
        // Resolve getters and enqueue rendered records outside the state mutex.
        for access in logs {
            let _ = ctx
                .logger
                .info_with_context(self.name(), "HTTP request handled", &access);
        }
        Ok(())
    }

    fn has_pending_work(&self) -> bool {
        self.state.lock().is_ok_and(|state| {
            state
                .as_ref()
                .is_some_and(|s| s.connections.has_pending_work())
        })
    }

    fn quiesce(&self, ctx: &WorkerContext) {
        let enabled = self
            .state
            .lock()
            .map(|mut state| {
                state.as_mut().is_some_and(|state| {
                    state.draining = true;
                    state.connections.wake_all();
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
                state
                    .as_ref()
                    .is_none_or(|state| state.connections.is_empty())
            })
            .unwrap_or(false)
    }

    fn stop(&self, ctx: &WorkerContext) {
        let enabled = self
            .state
            .lock()
            .map(|mut state| {
                state
                    .take()
                    .is_some_and(|state| !state.config.listen.is_empty())
            })
            .unwrap_or(false);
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
    fn protocol_versions_two_and_three_are_explicitly_unimplemented() {
        let http = HttpModule::new();
        for version in ["v2", "v3"] {
            let config: toml::Value = format!("version = {version:?}").parse().unwrap();
            assert!(http.validate(Some(&config)).is_err());
        }
    }

    #[test]
    fn http_module_can_be_shared_as_a_module_handle() {
        fn send_sync<T: Send + Sync>() {}
        send_sync::<HttpModule>();
    }
}
