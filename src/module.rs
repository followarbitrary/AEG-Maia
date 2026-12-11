//! Module lifecycle and peer messaging contracts.
//!
//! # Direct-fork safety contract
//!
//! Module objects are constructed and registered in the single-threaded master,
//! then inherited by direct `fork`. Constructors, `name`, registration, and
//! `validate` are master-side operations: they MUST NOT create threads, initialize
//! threaded runtimes, or leave any lock held across fork. Validation must not
//! create runtime resources or mutate live worker state. Names must remain stable
//! after registration. Create threads, connection state, and other worker-local
//! runtime resources only in `start`, after fork. Never reuse master-held locks or
//! thread-owned resources in a child. Modules are responsible for honoring this
//! contract; `Send + Sync` alone does not make an object fork-safe.

use crate::config::Config;
use crate::event::EventBus;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::net::TcpListener;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

/// Identity of a worker in a peer transport snapshot.
///
/// A slot may be reused: generation and incarnation distinguish stale identities.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerInfo {
    pub slot: usize,
    pub pid: i32,
    pub generation: u64,
    pub incarnation: u64,
}

/// Snapshot of the worker channel table. Business communication uses shared memory;
/// control sockets are not exposed as an unbounded business-message transport.
pub trait PeerDirectory: Send + Sync {
    fn peers(&self) -> Vec<PeerInfo>;
}

/// Resources created for a worker after fork.
///
/// Listener sockets are inherited from the master. Modules, not the core, accept
/// business connections. A module must check `accepting` before accepting: it is
/// false before activation and becomes false again when graceful draining starts.
/// Existing connections should continue draining after that transition.
pub struct WorkerContext {
    pub slot: usize,
    pub generation: u64,
    pub config: Arc<Config>,
    pub events: Arc<EventBus>,
    pub pool: crate::memory::BufferPool,
    pub shared: Arc<crate::memory::SharedMemory>,
    pub listeners: Vec<TcpListener>,
    pub accepting: AtomicBool,
    pub peers: Arc<dyn PeerDirectory>,
}

/// A module has pure master-side validation and a worker-side lifecycle.
/// See the module-level direct-fork safety contract before implementing this trait.
pub trait Module: Send + Sync {
    fn name(&self) -> &str;

    /// Called in the master, before fork; do not start threads or acquire resources.
    fn validate(&self, _config: Option<&toml::Value>) -> Result<(), String> {
        Ok(())
    }

    /// Allocate runtime resources here, in the worker after fork.
    fn start(&self, _ctx: &WorkerContext) -> Result<(), String> {
        Ok(())
    }

    /// Perform bounded/nonblocking work; honor `ctx.accepting` for new connections.
    fn tick(&self, _ctx: &WorkerContext) -> Result<(), String> {
        Ok(())
    }

    /// Stop creating work, but preserve existing connections until they drain.
    fn quiesce(&self, _ctx: &WorkerContext) {}

    fn is_drained(&self) -> bool {
        true
    }

    /// Release worker-local resources, including any threads started by the module.
    fn stop(&self, _ctx: &WorkerContext) {}
}

/// Insertion-ordered collection built in the master before any worker is forked.
#[derive(Default)]
pub struct Registry {
    modules: Vec<Arc<dyn Module>>,
}

impl Registry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Register an inert module. Duplicate and empty names are rejected.
    /// This runs in the master and must obey the direct-fork safety contract.
    pub fn register(&mut self, module: Arc<dyn Module>) -> Result<(), String> {
        let name = module.name();
        if name.is_empty() {
            return Err("module name must not be empty".into());
        }
        if self.modules.iter().any(|existing| existing.name() == name) {
            return Err(format!("duplicate module name {name:?}"));
        }
        self.modules.push(module);
        Ok(())
    }

    /// Reject unknown configuration sections before validating all registered modules.
    /// A module without a configuration section receives `None`.
    pub fn validate(&self, config: &Config) -> Result<(), String> {
        let names: BTreeSet<&str> = self.modules.iter().map(|module| module.name()).collect();
        for name in config.modules.keys() {
            if !names.contains(name.as_str()) {
                return Err(format!("configuration refers to unknown module {name:?}"));
            }
        }
        for module in &self.modules {
            module
                .validate(config.modules.get(module.name()))
                .map_err(|error| format!("module {:?}: {error}", module.name()))?;
        }
        Ok(())
    }

    pub fn modules(&self) -> &[Arc<dyn Module>] {
        &self.modules
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    struct Named(&'static str);
    impl Module for Named {
        fn name(&self) -> &str {
            self.0
        }
    }

    #[test]
    fn registry_preserves_registration_order_and_rejects_duplicates() {
        let mut registry = Registry::new();
        registry.register(Arc::new(Named("second"))).unwrap();
        registry.register(Arc::new(Named("first"))).unwrap();
        assert!(
            registry
                .register(Arc::new(Named("second")))
                .unwrap_err()
                .contains("duplicate")
        );
        assert!(registry.register(Arc::new(Named(""))).is_err());
        let names: Vec<_> = registry
            .modules()
            .iter()
            .map(|module| module.name())
            .collect();
        assert_eq!(names, ["second", "first"]);
        registry.validate(&Config::default()).unwrap();
        assert!(registry.modules()[0].is_drained());
    }

    struct Validating {
        name: &'static str,
        seen: Arc<Mutex<Vec<Option<toml::Value>>>>,
    }
    impl Module for Validating {
        fn name(&self) -> &str {
            self.name
        }
        fn validate(&self, config: Option<&toml::Value>) -> Result<(), String> {
            self.seen.lock().unwrap().push(config.cloned());
            if config
                .and_then(|value| value.get("fail"))
                .and_then(toml::Value::as_bool)
                == Some(true)
            {
                Err("invalid module settings".into())
            } else {
                Ok(())
            }
        }
    }

    #[test]
    fn validation_passes_present_and_absent_configuration() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let mut registry = Registry::new();
        registry
            .register(Arc::new(Validating {
                name: "configured",
                seen: Arc::clone(&seen),
            }))
            .unwrap();
        registry
            .register(Arc::new(Validating {
                name: "defaults",
                seen: Arc::clone(&seen),
            }))
            .unwrap();
        let config: Config = toml::from_str("[modules.configured]\nvalue = 42").unwrap();
        registry.validate(&config).unwrap();
        let values = seen.lock().unwrap();
        assert_eq!(values[0].as_ref().unwrap()["value"].as_integer(), Some(42));
        assert_eq!(values[1], None);
    }

    #[test]
    fn unknown_module_is_rejected_before_callbacks() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let mut registry = Registry::new();
        registry
            .register(Arc::new(Validating {
                name: "demo",
                seen: Arc::clone(&seen),
            }))
            .unwrap();
        let config: Config = toml::from_str("[modules.typo]\nenabled = true").unwrap();
        assert!(
            registry
                .validate(&config)
                .unwrap_err()
                .contains("unknown module \"typo\"")
        );
        assert!(seen.lock().unwrap().is_empty());
    }

    #[test]
    fn module_errors_include_name_and_original_reason() {
        let mut registry = Registry::new();
        registry
            .register(Arc::new(Validating {
                name: "demo",
                seen: Arc::default(),
            }))
            .unwrap();
        let config: Config = toml::from_str("[modules.demo]\nfail = true").unwrap();
        let error = registry.validate(&config).unwrap_err();
        assert!(error.contains("demo"));
        assert!(error.contains("invalid module settings"));
    }

    #[test]
    fn peer_identity_round_trips() {
        let peer = PeerInfo {
            slot: 3,
            pid: 123,
            generation: 4,
            incarnation: 5,
        };
        let encoded = serde_json::to_string(&peer).unwrap();
        assert_eq!(serde_json::from_str::<PeerInfo>(&encoded).unwrap(), peer);
    }

    #[test]
    fn public_worker_contract_is_send_and_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<WorkerContext>();
        assert_send_sync::<Registry>();
    }
}
