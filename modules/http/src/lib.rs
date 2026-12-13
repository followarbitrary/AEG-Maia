//! Versioned HTTP service. Configuration and routing are shared; wire codecs live
//! in `v1`, `v2`, and `v3`. Only HTTP/1 is implemented.
//!
//! The master only validates and declares shared listeners. Accepted connections,
//! parser buffers, request counters, and access contexts belong to each worker.
//! No business socket or request state is created while registering this module.

pub mod config;
mod matcher;
pub mod router;
pub mod types;
pub mod v1;
pub mod v2;
pub mod v3;

pub use config::{HttpConfig, MatchType, RouteConfig};
pub use router::Router;
pub use types::{AccessLog, Handler, Header, Request, Response, Version};

use aeg_maia::config::Config;
use aeg_maia::logging::Level;
use aeg_maia::module::{Module, WorkerContext};
use aeg_maia::net::{AcceptedConnection, ListenerSpec};
use aeg_maia::variables::{RegistryBuilder, Scope};
use std::borrow::Cow;
use std::collections::VecDeque;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Instant;

const CONNECTIONS_PER_TICK: usize = 64;
pub const VARIABLES: [&str; 6] = [
    "http_host",
    "request_id",
    "uri",
    "request_url",
    "http_method",
    "http_status",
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
    router: Arc<Router>,
    connections: VecDeque<v1::Connection>,
    draining: bool,
    id_prefix: String,
    next_request: u64,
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
        HttpConfig::parse(config).map(|_| ())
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
                    "http_host" => access.http_host.as_deref().map(Cow::Borrowed),
                    "request_id" => Some(Cow::Borrowed(access.request_id.as_str())),
                    "uri" => access.uri.as_deref().map(Cow::Borrowed),
                    "request_url" => access.request_url.as_deref().map(Cow::Borrowed),
                    "http_method" => access.method.as_deref().map(Cow::Borrowed),
                    "http_status" => Some(Cow::Owned(access.status.to_string())),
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
        let state = WorkerState {
            config,
            router,
            connections: VecDeque::new(),
            draining: false,
            id_prefix: format!(
                "{:x}-{:x}-{:x}",
                std::process::id(),
                ctx.generation,
                ctx.slot
            ),
            next_request: 1,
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
        let admitted = {
            let mut state = self.state.lock().map_err(|_| "http state poisoned")?;
            let state = state.as_mut().ok_or("HTTP module has not started")?;
            if state.draining
                || !ctx.accepting.load(Ordering::Acquire)
                || state.connections.len() >= state.config.max_connections
            {
                false
            } else {
                state
                    .connections
                    .push_back(v1::Connection::new(connection, Instant::now()));
                true
            }
        };
        if !admitted {
            let _ = ctx.logger.warn(
                self.name(),
                "HTTP connection rejected: capacity or draining",
            );
        }
        Ok(())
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
                id_prefix,
                next_request,
            } = state;
            let count = connections.len().min(CONNECTIONS_PER_TICK);
            let mut logs = Vec::new();
            let mut next_id = || {
                let id = format!("{id_prefix}-{:x}", *next_request);
                *next_request = next_request.wrapping_add(1);
                id
            };
            for _ in 0..count {
                let Some(mut connection) = connections.pop_front() else {
                    break;
                };
                let v1::TickResult {
                    alive,
                    logs: connection_logs,
                } = connection.tick(config, router.as_ref(), *draining, &mut next_id);
                logs.extend(connection_logs);
                if alive {
                    connections.push_back(connection);
                }
            }
            logs
        };
        // Potentially blocking log output must never run under the state mutex.
        for access in logs {
            let _ = ctx.logger.info_with_context(
                self.name(),
                "HTTP request handled",
                &Scope::new().with_data(&access),
            );
        }
        Ok(())
    }

    fn quiesce(&self, ctx: &WorkerContext) {
        let enabled = self
            .state
            .lock()
            .map(|mut state| {
                state.as_mut().is_some_and(|state| {
                    state.draining = true;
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
    fn request_values_are_resolved_through_the_common_registry() {
        let mut builder = RegistryBuilder::new();
        HttpModule::new()
            .register_variables(&Config::default(), &mut builder)
            .unwrap();
        let variables = builder.build();
        let request = Request {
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
            ("http_host", "audit.test:7777"),
            ("request_id", "r-42"),
            ("uri", "/health?probe=one"),
            ("request_url", "http://audit.test:7777/health?probe=one"),
            ("http_method", "GET"),
            ("http_status", "200"),
        ] {
            assert_eq!(variables.resolve(name, &scope).unwrap().unwrap(), expected);
        }
    }

    #[test]
    fn http_variables_are_known_before_logging_consumer_validation() {
        let mut modules = Registry::new();
        modules.register(Arc::new(HttpModule::new())).unwrap();
        let mut config = Config::default();
        config.logging.format = "{http_host} {request_id} {uri} {request_url} {http_status}".into();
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
