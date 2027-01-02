//! Module lifecycle and peer messaging contracts.
//!
//! # Worker startup and direct-fork safety contract
//!
//! Module objects are constructed and registered in the single-threaded master,
//! then inherited by direct `fork` on Linux. On Windows the same executable
//! builds an equivalent registry in every worker and repeats validation and
//! shared layout planning from the master's snapshot. Constructors, `name`, registration,
//! `validate`, `certificate_providers`, `validate_and_declare_tls`, `client_tls_policies`,
//! `register_variables`, `validate_variables`, `listeners`,
//! `udp_listeners`, `udp_policy`, `is_quic_listener`, `quic_receive_queues`, `shared_regions`
//! and `shared_zones` are pure declaration
//! operations: they MUST NOT create threads or sockets, initialize threaded
//! runtimes, or leave any lock held across fork. Validation and requirement
//! planning must not acquire runtime resources or mutate live worker state.
//! Names and declarations must remain stable for a given configuration.
//!
//! Create business state and other worker-local resources in [`Module::start`]
//! or, for managed UDP listeners, in [`Module::udp_handler`].
//! Modules declare TCP and UDP listeners through [`Module::listeners`] and
//! [`Module::udp_listeners`]. The master manages the sockets across generations.
//! Accepted TCP connections arrive through `on_connection`. Worker-local outbound sockets are
//! created through `WorkerContext::connector`, never in configuration hooks. Never reuse
//! master-held locks or thread-owned resources in a child. Private module state
//! and `WorkerContext` must never be placed in shared-memory mappings. Modules
//! are responsible for honoring this contract; `Send + Sync` alone does not make
//! an object fork-safe.

use crate::config::Config;
use crate::event::EventBus;
use crate::memory::{RegionSpec, ZoneSpec};
use crate::net::tls::{
    CertificateDeclaration, ClientTlsDeclaration, TlsContextManager, TlsContextSpec,
};
use crate::net::{AcceptedConnection, ListenerBinding, ListenerSpec};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

/// Identity of a worker in a peer metadata snapshot.
///
/// A slot may be reused: generation and incarnation distinguish stale identities.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PeerInfo {
    pub slot: usize,
    pub pid: i32,
    pub generation: u64,
    pub incarnation: u64,
}

/// Snapshot of other workers' identities, without peer sockets or descriptors.
/// Direct business messages use `WorkerContext::peer_transport`; shared memory
/// remains available for shared state. Neither uses supervisor control packets.
pub trait PeerDirectory: Send + Sync {
    fn peers(&self) -> Vec<PeerInfo>;

    /// Current identity in one slot. Implementations can avoid cloning the
    /// entire directory for each direct datagram.
    fn peer(&self, slot: usize) -> Option<PeerInfo> {
        self.peers().into_iter().find(|peer| peer.slot == slot)
    }

    /// Latest incarnation the master has confirmed exited in each slot.
    /// A missing live peer alone does not prove exit. Only reclaim resources
    /// whose owner incarnation is at most this value for the same slot.
    /// The runtime returns the same snapshot until a removal advances it.
    fn reaped(&self) -> Arc<BTreeMap<usize, u64>> {
        Arc::default()
    }

    /// Pair this slot with the worker incarnation for leases in shared zones.
    /// Peer messaging and status continue to use the supervisor-local slot.
    fn shared_slot(&self, local: usize) -> usize {
        local
    }

    /// Exit watermarks for shared_slot, including overlapping binary upgrades.
    fn shared_reaped(&self) -> Arc<BTreeMap<usize, u64>> {
        self.reaped()
    }
}

/// Resources created for a worker at startup.
///
/// The core owns all listener descriptors. Workers dispatch accepted TCP
/// connections to [`Module::on_connection`] and provide assigned UDP handles
/// through [`crate::net::Connector::udp_listeners`] or a core QUIC endpoint
/// via [`crate::net::Connector::quic_server`]. Managed UDP listeners are
/// driven by the core and call [`crate::net::udp::Handler`]. Module state and this
/// context are process-private and must never be stored in shared mmap.
pub struct WorkerContext {
    pub slot: usize,
    pub generation: u64,
    /// Assigned by this master for each spawn, including same-slot restarts.
    pub incarnation: u64,
    pub config: Arc<Config>,
    pub events: Arc<EventBus>,
    /// Worker-private timer queue using the configured wheel or red-black backend.
    /// Callbacks run on the core event loop, including during drain. Cancel module
    /// timers in quiesce/stop as appropriate;
    /// timers do not independently keep a draining worker alive. Do not dispatch here.
    pub timers: crate::timer::TimerService,
    /// Process-private queued logger. Use the module name as target.
    /// Bind module/request metadata with `Logger::with_fields`, or use
    /// `Logger::info_with_fields` (and other levels) for one-record fields.
    /// Log outside locks. Getters run here, and a full queue drops the new
    /// record and returns WouldBlock instead of waiting for the writer.
    pub logger: crate::logging::Logger,
    /// Configuration-time variable definitions and dynamic getters, privately inherited.
    /// Runtime request data is supplied through `variables::Scope`, never registered here.
    pub variables: crate::variables::Registry,
    /// Core capabilities for worker-private outbound TCP and assigned UDP listeners.
    pub connector: crate::net::Connector,
    /// Inbound and outbound TLS contexts with worker-private session caches.
    pub tls: TlsContextManager,
    pub pool: crate::memory::BufferPool,
    /// Persistent mapping inherited by every generation of this master.
    pub shared: Arc<crate::memory::SharedMemory>,
    /// Read-only lifecycle observation for modules, not permission to call accept.
    /// The core sets this false before activation and when draining starts;
    /// modules must not change it and should continue draining existing work.
    pub accepting: AtomicBool,
    pub peers: Arc<dyn PeerDirectory>,
    /// Bounded, nonblocking direct messages to another worker's module.
    /// Separate from the master control channel; retry WouldBlock explicitly.
    pub peer_transport: Arc<dyn crate::peer::PeerTransport>,
}

/// Receive and ownership policy of one non-QUIC UDP listener.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub enum UdpPolicy {
    /// A single socket assigned to one worker.
    #[default]
    PlainSingle,
    /// A fixed Linux SO_REUSEPORT group. Each queue has exactly one reader.
    PlainGroup(usize),
    /// Concurrent readers of one exclusively bound Windows socket.
    SharedConcurrent,
    /// The core drives the sockets and preserves session ownership across reloads.
    Managed(crate::net::udp::ManagedUdp),
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum UdpReceivePlan {
    Plain(UdpPolicy),
    Quic(QuicReceiveQueues),
}

/// Initial Linux SO_REUSEPORT group size for a module's QUIC listeners.
/// Each group keeps its original size until the address is released.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum QuicReceiveQueues {
    /// Start with one receive queue per worker.
    PerWorker,
    /// Allow the supervisor to reserve spare queues for later growth.
    Auto,
    /// At least this many queues per address, including on reload.
    AtLeast(usize),
}

impl QuicReceiveQueues {
    /// Largest useful reservation, matching the process worker ceiling.
    pub const MAX: usize = 256;

    pub fn validate(self) -> Result<(), String> {
        if let Self::AtLeast(count) = self {
            if !(1..=Self::MAX).contains(&count) {
                return Err(format!("must be between 1 and {}", Self::MAX));
            }
            #[cfg(windows)]
            return Err("requires Linux".into());
        }
        Ok(())
    }
}

/// A module has pure master-side validation and a worker-side lifecycle.
/// See the module-level direct-fork safety contract before implementing this trait.
pub trait Module: Send + Sync {
    fn name(&self) -> &str;

    /// Expand module-specific file references into the master configuration
    /// after core `include` expansion and before module validation.
    /// Skipped when reload-if-changed finds identical core inputs. Module
    /// resources alone require a forced reload. Never called on a worker
    /// snapshot. Use [ConfigSource::open](crate::config::ConfigSource::open)
    /// and return all input identities for PID and log conflict checks.
    /// Retain no live resources.
    fn expand_config(
        &self,
        _config: &mut toml::Value,
        _directory: &std::path::Path,
    ) -> Result<Vec<crate::config::ConfigSource>, String> {
        Ok(Vec::new())
    }

    /// Called during configuration validation. Do not start threads or acquire resources.
    fn validate(&self, _config: Option<&toml::Value>) -> Result<(), String> {
        Ok(())
    }

    /// Declare dynamic certificate bindings before any module's inbound TLS
    /// contexts are prepared. Return metadata only. The worker can obtain
    /// a publisher for each declaration from `WorkerContext::tls` at startup.
    fn certificate_providers(
        &self,
        _config: Option<&toml::Value>,
    ) -> Result<Vec<CertificateDeclaration>, String> {
        Ok(Vec::new())
    }

    /// Validate the module and declare inbound TLS policy in one pass. The
    /// registry calls this instead of `validate` so core can prepare every
    /// identity once, before the generation is started. Return only policy
    /// and paths or provider references. Existing modules without TLS retain
    /// their validation hook.
    fn validate_and_declare_tls(
        &self,
        config: Option<&toml::Value>,
    ) -> Result<Vec<TlsContextSpec>, String> {
        self.validate(config)?;
        Ok(Vec::new())
    }

    /// Declare outbound policies and their transport/ALPN variants, including
    /// implicit defaults. Core prepares them before the generation starts.
    /// Resolve prebuilt handles in `start` via `WorkerContext::tls`.
    fn client_tls_policies(
        &self,
        _config: Option<&toml::Value>,
    ) -> Result<Vec<ClientTlsDeclaration>, String> {
        Ok(Vec::new())
    }

    /// Declare variable names and inert dynamic resolvers during configuration.
    /// Do not call resolvers, acquire runtime resources, or capture live request/worker state.
    fn register_variables(
        &self,
        _config: &Config,
        _variables: &mut crate::variables::RegistryBuilder,
    ) -> Result<(), String> {
        Ok(())
    }

    /// Validate variable consumers only after every module has registered its definitions.
    fn validate_variables(
        &self,
        _config: &Config,
        _variables: &crate::variables::Registry,
    ) -> Result<(), String> {
        Ok(())
    }

    /// Declare TCP listeners without creating sockets or other resources.
    /// Names are module-local; the registry validates names and address ownership.
    fn listeners(&self, _config: &Config) -> Result<Vec<ListenerSpec>, String> {
        Ok(vec![])
    }

    /// Declare UDP listeners without creating sockets. By default each address
    /// has one receiving worker. During start, obtain the assigned listeners
    /// through [`crate::net::Connector::udp_listener`] or attach them to
    /// [`crate::net::Connector::quic_server`]. Poll in bounded worker ticks.
    fn udp_listeners(&self, _config: &Config) -> Result<Vec<ListenerSpec>, String> {
        Ok(vec![])
    }

    /// Select a policy by module-local listener name. With
    /// [`UdpPolicy::PlainGroup`], consume every assigned socket through
    /// [`crate::net::Connector::udp_listeners`]. QUIC listeners must leave
    /// this at the default and use [`Self::quic_receive_queues`].
    fn udp_policy(&self, _config: &Config, _name: &str) -> Result<UdpPolicy, String> {
        Ok(UdpPolicy::PlainSingle)
    }

    /// Construct the handler without opening resources. Configuration
    /// preflight checks its schema and drops it. Each assigned worker
    /// constructs its own instance before module startup.
    fn udp_handler(
        &self,
        _config: &Config,
        _name: &str,
    ) -> Result<Box<dyn crate::net::udp::Handler>, String> {
        Err("managed UDP requires a handler".into())
    }

    /// Opt this UDP listener into multi-worker QUIC dispatch. Only declare
    /// sockets driven through the core QUIC server. It attaches every assigned
    /// receive queue, preserves flow affinity and relays across generations.
    /// Plain datagram protocols keep one reader per address by default.
    fn is_quic_listener(&self, _name: &str) -> bool {
        false
    }

    /// Choose the initial group size for QUIC addresses on Linux. The
    /// supervisor assigns every queue to a live reader, including spares.
    fn quic_receive_queues(&self, _config: &Config) -> Result<QuicReceiveQueues, String> {
        Ok(QuicReceiveQueues::PerWorker)
    }

    /// Declare shared data regions in the master without acquiring resources.
    /// Layout must stay stable across reloads. All workers inherit the same mapping.
    /// Names are module-local; the registry adds the `module::` namespace prefix.
    fn shared_regions(&self, _config: &Config) -> Result<Vec<RegionSpec>, String> {
        Ok(vec![])
    }

    /// Complete zone plan, including key semantics, synchronization and capacity.
    /// Legacy declarations get a single raw shard. Override this for typed zones.
    fn shared_zones(&self, config: &Config) -> Result<Vec<ZoneSpec>, String> {
        Ok(self
            .shared_regions(config)?
            .into_iter()
            .map(Into::into)
            .collect())
    }

    /// Called once in the master after a generation can no longer roll back.
    /// Candidates may already have acknowledged activation. Publish only a
    /// bounded, nonblocking notification here (e.g. a shared atomic store).
    /// Worker restarts in the same generation do not trigger this callback.
    fn on_generation_committed(
        &self,
        _generation: u64,
        _shared: &Arc<crate::memory::SharedMemory>,
    ) {
    }

    /// Create private business state in the worker; active TCP uses `ctx.connector`.
    /// Do not bind global listeners or issue raw socket/connect/accept syscalls.
    fn start(&self, _ctx: &WorkerContext) -> Result<(), String> {
        Ok(())
    }

    /// Best-effort batch hint for Linux workers sharing a TCP listener.
    /// Called before taking the accept mutex. Do not block or reserve slots.
    /// Returning true still allows one connection this turn.
    #[cfg(target_os = "linux")]
    fn prefer_single_accept(&self, _ctx: &WorkerContext) -> bool {
        false
    }

    /// Limit a Linux multi-worker batch before the accept mutex is taken.
    /// Nonblocking. Return zero to briefly yield to other workers. The
    /// core bounds consecutive deferrals and ignores increases.
    #[cfg(target_os = "linux")]
    fn accept_budget(&self, ctx: &WorkerContext, budget: usize) -> usize {
        if budget > 1 && self.prefer_single_accept(ctx) {
            1
        } else {
            budget
        }
    }

    /// Receive a nonblocking connection accepted by the worker core.
    /// `listener` is the module-local name from `ListenerSpec`. Retain unfinished
    /// I/O only in private worker state, never in a shared-memory region.
    fn on_connection(
        &self,
        _listener: &str,
        _connection: AcceptedConnection,
        _ctx: &WorkerContext,
    ) -> Result<(), String> {
        Err("module has no connection handler".into())
    }

    /// Handle a message delivered directly from another worker, without master relay.
    /// The sender identity is checked by the transport. Callback work must be bounded
    /// and nonblocking; an error rejects this message, not the entire worker.
    /// Callbacks continue during drain so modules can finish in-flight peer work.
    fn on_peer_message(
        &self,
        _message: crate::peer::PeerMessage,
        _ctx: &WorkerContext,
    ) -> Result<(), String> {
        Err("module has no peer message handler".into())
    }

    /// Handle consecutive socket wakes in OS readiness order. Only modules
    /// opting in via [`crate::net::dispatch_ready`] receive these IDs. Validate
    /// slot generations and arrange a continuation if an I/O budget runs out.
    fn on_network_ready(&self, _ids: &[u64], _ctx: &WorkerContext) -> Result<(), String> {
        Err("module has no direct network handler".into())
    }

    /// Perform bounded/nonblocking work, including polling core Connector attempts.
    /// Never accept or bypass core network ownership with raw socket syscalls.
    fn tick(&self, _ctx: &WorkerContext) -> Result<(), String> {
        Ok(())
    }

    /// Whether a bounded turn left immediately runnable work. The worker still
    /// checks control, network and timers, but does not sleep before the next turn.
    /// Return false while waiting for socket readiness or a future deadline.
    fn has_pending_work(&self) -> bool {
        false
    }

    /// Stop creating work, but preserve existing connections until they drain.
    fn quiesce(&self, _ctx: &WorkerContext) {}

    fn is_drained(&self) -> bool {
        true
    }

    /// Release worker-local resources, including any threads started by the module.
    fn stop(&self, _ctx: &WorkerContext) {}
}

/// Insertion-ordered business modules built before worker startup.
/// Core logging is always present and is not stored in this collection.
#[derive(Default)]
pub struct Registry {
    modules: Vec<Arc<dyn Module>>,
}

impl Registry {
    pub fn new() -> Self {
        Self::default()
    }

    /// Register an inert business module. Duplicate/empty names, `::`, and the
    /// core-reserved names `logging` and `include` are rejected.
    /// This runs in the master and must obey the direct-fork safety contract.
    pub fn register(&mut self, module: Arc<dyn Module>) -> Result<(), String> {
        let name = module.name();
        if name.is_empty() {
            return Err("module name must not be empty".into());
        }
        if name == "logging" {
            return Err("module name logging is reserved for core logging".into());
        }
        if name == "include" {
            return Err("module name include is reserved for configuration imports".into());
        }
        if name.contains("::") {
            return Err("module name must not contain ::".into());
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
        self.validate_with_variables(config).map(|_| ())
    }

    /// Validate all pure configuration hooks and keep the variable snapshot they checked.
    pub fn validate_with_variables(
        &self,
        config: &Config,
    ) -> Result<crate::variables::Registry, String> {
        self.validate_with_contexts(config)
            .map(|(variables, _)| variables)
    }

    /// Prepare the immutable variable plan and TLS contexts for a
    /// single configuration. Nothing is installed globally or in the registry.
    pub fn validate_with_contexts(
        &self,
        config: &Config,
    ) -> Result<(crate::variables::Registry, TlsContextManager), String> {
        self.prepare_contexts(config, &mut Vec::new())
    }

    pub(crate) fn prepare_contexts(
        &self,
        config: &Config,
        sources: &mut Vec<crate::config::ConfigSource>,
    ) -> Result<(crate::variables::Registry, TlsContextManager), String> {
        crate::logging::LoggingModule::validate(config.modules.get("logging"))?;
        let names: BTreeSet<&str> = self.modules.iter().map(|module| module.name()).collect();
        for name in config.modules.keys() {
            if !names.contains(name.as_str()) {
                return Err(format!("configuration refers to unknown module {name:?}"));
            }
        }
        let mut tls = TlsContextManager::for_registry();
        // A consumer may occur before its certificate provider in the manifest.
        for module in &self.modules {
            module
                .certificate_providers(config.modules.get(module.name()))
                .and_then(|entries| tls.declare_providers(module.name(), entries))
                .map_err(|error| format!("module {:?}: {error}", module.name()))?;
        }
        for module in &self.modules {
            let section = config.modules.get(module.name());
            module
                .validate_and_declare_tls(section)
                .and_then(|specs| tls.register(module.name(), specs, sources))
                .and_then(|()| module.client_tls_policies(section))
                .and_then(|policies| tls.register_clients(policies, sources))
                .map_err(|error| format!("module {:?}: {error}", module.name()))?;
        }
        tls.check_providers_used()?;
        self.validate_listener_plan(config)?;
        self.zone_plan(config)?;
        Ok((self.variable_plan(config)?, tls))
    }

    /// Two-phase variable planning: core logging metadata is registered first, then
    /// every business provider, before logging and business consumers validate.
    /// The result contains only immutable private definitions; it is not serialized or mmap data.
    pub fn variable_plan(&self, config: &Config) -> Result<crate::variables::Registry, String> {
        let mut builder = crate::variables::RegistryBuilder::new();
        crate::logging::LoggingModule::register_variables(&mut builder)
            .map_err(|error| format!("core logging variables: {error}"))?;
        for module in &self.modules {
            module
                .register_variables(config, &mut builder)
                .map_err(|error| format!("module {:?} variables: {error}", module.name()))?;
        }
        let variables = builder.build();
        crate::logging::LoggingModule::validate_variables(config, &variables)
            .map_err(|error| format!("core logging variable validation: {error}"))?;
        for module in &self.modules {
            module
                .validate_variables(config, &variables)
                .map_err(|error| {
                    format!("module {:?} variable validation: {error}", module.name())
                })?;
        }
        Ok(variables)
    }

    fn validate_listener_plan(&self, config: &Config) -> Result<(), String> {
        let tcp = self.listener_plan(config)?.len();
        let udp = self.udp_receive_plan(config)?;
        // Every explicit group assigns its remainder starting at the first
        // worker. Reject impossible requests even during an offline check.
        // Existing groups can be wider, so runtime checks are still needed.
        let reserved: usize = udp
            .iter()
            .filter_map(|(_, policy)| match policy {
                UdpReceivePlan::Quic(QuicReceiveQueues::AtLeast(count))
                | UdpReceivePlan::Plain(UdpPolicy::PlainGroup(count)) => {
                    Some(count.div_ceil(config.process.workers.max(1)))
                }
                UdpReceivePlan::Plain(UdpPolicy::SharedConcurrent) => Some(1),
                UdpReceivePlan::Plain(UdpPolicy::Managed(plan)) => Some(
                    plan.receive_queues()
                        .div_ceil(config.process.workers.max(1)),
                ),
                _ => None,
            })
            .sum();
        if reserved > crate::ipc::MAX_COLLECTION_ITEMS {
            return Err(format!(
                "too many UDP queues for handoff ({reserved} reserved per worker)"
            ));
        }
        // A single hot partition can hold all sessions for its listener.
        // Worker zero receives every managed listener. Reserve a readiness
        // set per listener and one custody channel across them all.
        let managed = udp.iter().fold(0u64, |sum, (_, policy)| match policy {
            UdpReceivePlan::Plain(UdpPolicy::Managed(plan)) => {
                sum.saturating_add(plan.max_sessions as u64 + 1)
            }
            _ => sum,
        });
        // Include the worker control channel, direct mailbox, poller and
        // one accepted connection. Actual log and inherited FDs vary.
        let needed =
            managed.saturating_add((tcp + reserved + 4 + usize::from(managed != 0)) as u64);
        if reserved != 0
            && config
                .process
                .worker_limits
                .nofile
                .is_some_and(|limit| limit < needed)
        {
            return Err(format!(
                "process.worker_limits.nofile needs at least {needed} for the requested UDP receive queues"
            ));
        }
        Ok(())
    }

    /// Validate declarative TCP listener ownership without creating any sockets.
    /// Bindings preserve module registration order and per-module declaration order.
    pub fn listener_plan(&self, config: &Config) -> Result<Vec<ListenerBinding>, String> {
        self.plan_listeners(|module| module.listeners(config))
    }

    /// UDP has an independent name and address space. TCP and UDP can share a
    /// port, but wildcard conflicts are rejected within each transport.
    pub fn udp_listener_plan(&self, config: &Config) -> Result<Vec<ListenerBinding>, String> {
        self.plan_listeners(|module| module.udp_listeners(config))
            .map_err(|error| format!("UDP {error}"))
    }

    /// Preserve declaration order. Ask each QUIC module for its queue count
    /// once, even when it declares many addresses.
    pub(crate) fn udp_receive_plan(
        &self,
        config: &Config,
    ) -> Result<Vec<(ListenerBinding, UdpReceivePlan)>, String> {
        let mut policies = Vec::new();
        let bindings = self
            .plan_listeners(|module| {
                let specs = module.udp_listeners(config)?;
                let mut policy = None;
                for spec in &specs {
                    let plain = module.udp_policy(config, &spec.name)?;
                    if !module.is_quic_listener(&spec.name) {
                        match &plain {
                            UdpPolicy::PlainGroup(count) => {
                                if !(1..=256).contains(count) {
                                    return Err(
                                        "plain UDP queue count must be between 1 and 256".into()
                                    );
                                }
                                if !cfg!(target_os = "linux") {
                                    return Err("plain UDP queue groups require Linux".into());
                                }
                            }
                            UdpPolicy::SharedConcurrent if !cfg!(windows) => {
                                return Err(
                                    "concurrent shared UDP reception requires Windows".into()
                                );
                            }
                            UdpPolicy::Managed(plan) => plan.validate(config)?,
                            _ => {}
                        }
                        policies.push(UdpReceivePlan::Plain(plain));
                        continue;
                    }
                    if plain != UdpPolicy::PlainSingle {
                        return Err(format!(
                            "listener {:?} cannot combine QUIC with an ordinary UDP policy",
                            spec.name
                        ));
                    }
                    let queues = if let Some(queues) = policy {
                        queues
                    } else {
                        let queues = module.quic_receive_queues(config)?;
                        queues
                            .validate()
                            .map_err(|e| format!("QUIC receive queue count {e}"))?;
                        policy = Some(queues);
                        queues
                    };
                    policies.push(UdpReceivePlan::Quic(queues));
                }
                Ok(specs)
            })
            .map_err(|error| format!("UDP {error}"))?;
        // Leases may be quarantined without any live socket. Check all
        // declarations, even listeners from other modules and protocols.
        for policy in &policies {
            if let UdpReceivePlan::Plain(UdpPolicy::Managed(plan)) = policy {
                if let Some(binding) = bindings.iter().find(|b| plan.conflicts(b.address)) {
                    return Err(format!(
                        "UDP listener {}::{} ({}) overlaps a managed UDP source pool",
                        binding.module, binding.name, binding.address
                    ));
                }
            }
        }
        Ok(bindings.into_iter().zip(policies).collect())
    }

    fn plan_listeners(
        &self,
        mut declare: impl FnMut(&dyn Module) -> Result<Vec<ListenerSpec>, String>,
    ) -> Result<Vec<ListenerBinding>, String> {
        let mut plan = Vec::new();
        let mut addresses: Vec<std::net::SocketAddr> = Vec::new();
        for module in &self.modules {
            let mut names = BTreeSet::new();
            let specs = declare(module.as_ref())
                .map_err(|error| format!("module {:?} listeners: {error}", module.name()))?;
            for spec in specs {
                if spec.name.is_empty() || spec.name.contains("::") {
                    return Err(format!(
                        "module {:?}: listener name {:?} must be nonempty and must not contain ::",
                        module.name(),
                        spec.name
                    ));
                }
                if !names.insert(spec.name.clone()) {
                    return Err(format!(
                        "module {:?}: duplicate listener name {:?}",
                        module.name(),
                        spec.name
                    ));
                }
                if spec.address.port() == 0 {
                    return Err(format!(
                        "module {:?} listener {:?}: port must be greater than zero",
                        module.name(),
                        spec.name
                    ));
                }
                if let Some(existing) = addresses.iter().find(|existing| {
                    existing.port() == spec.address.port()
                        && existing.is_ipv4() == spec.address.is_ipv4()
                        && (existing.ip() == spec.address.ip()
                            || existing.ip().is_unspecified()
                            || spec.address.ip().is_unspecified())
                }) {
                    return Err(format!(
                        "module {:?} listener {:?}: conflicting listener address {} (already requested {}); shared-port routing is unsupported",
                        module.name(),
                        spec.name,
                        spec.address,
                        existing
                    ));
                }
                addresses.push(spec.address);
                plan.push(ListenerBinding {
                    module: module.name().to_owned(),
                    name: spec.name,
                    address: spec.address,
                });
            }
        }
        Ok(plan)
    }

    /// Legacy projection with only qualified name and per-shard byte count.
    /// Use [Self::zone_plan] to create or verify a typed or sharded mapping.
    pub fn shared_plan(&self, config: &Config) -> Result<Vec<RegionSpec>, String> {
        Ok(self
            .zone_plan(config)?
            .iter()
            .map(ZoneSpec::legacy)
            .collect())
    }

    /// Qualify each module-local name. Allocation and native capacity checks
    /// belong to SharedMemory. This callback only builds a private plan.
    pub fn zone_plan(&self, config: &Config) -> Result<Vec<ZoneSpec>, String> {
        let mut plan = Vec::new();
        let mut global_names = BTreeSet::new();
        for module in &self.modules {
            let mut names = BTreeSet::new();
            let specs = module
                .shared_zones(config)
                .map_err(|error| format!("module {:?} shared regions: {error}", module.name()))?;
            for spec in specs {
                if spec.name.is_empty() || spec.name.contains("::") {
                    return Err(format!(
                        "module {:?}: shared region name {:?} must be nonempty and must not contain ::",
                        module.name(),
                        spec.name
                    ));
                }
                if !names.insert(spec.name.clone()) {
                    return Err(format!(
                        "module {:?}: duplicate shared region name {:?}",
                        module.name(),
                        spec.name
                    ));
                }
                if spec.bytes == 0 {
                    return Err(format!(
                        "module {:?} shared region {:?}: bytes must be greater than zero",
                        module.name(),
                        spec.name
                    ));
                }
                let name = format!("{}::{}", module.name(), spec.name);
                if !global_names.insert(name.clone()) {
                    return Err(format!("duplicate shared region name {name:?}"));
                }
                if spec.shards == 0 || spec.version == 0 {
                    return Err(format!("invalid shared zone {name:?}"));
                }
                plan.push(ZoneSpec {
                    name,
                    owner_len: module.name().len(),
                    ..spec
                });
            }
        }
        crate::net::udp::zones(self, config, &mut plan)?;
        Ok(plan)
    }

    pub fn modules(&self) -> &[Arc<dyn Module>] {
        &self.modules
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    struct VariableProvider {
        name: &'static str,
        registrations: Arc<std::sync::atomic::AtomicUsize>,
        evaluations: Arc<std::sync::atomic::AtomicUsize>,
    }
    impl Module for VariableProvider {
        fn name(&self) -> &str {
            self.name
        }
        fn register_variables(
            &self,
            config: &Config,
            builder: &mut crate::variables::RegistryBuilder,
        ) -> Result<(), String> {
            self.registrations
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let value = config.process.workers.to_string();
            let evaluations = self.evaluations.clone();
            builder.register("configured_workers", move |_| {
                evaluations.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(Some(std::borrow::Cow::Owned(value.clone())))
            })
        }
    }
    struct LateVariableConsumer;
    impl Module for LateVariableConsumer {
        fn name(&self) -> &str {
            "consumer"
        }
        fn validate_variables(
            &self,
            _config: &Config,
            variables: &crate::variables::Registry,
        ) -> Result<(), String> {
            if variables.contains("configured_workers") && variables.is_readonly("message") {
                Ok(())
            } else {
                Err("configured_workers or core log metadata is missing".into())
            }
        }
    }

    #[test]
    fn variable_planning_is_two_phase_lazy_and_generation_private() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let registrations = Arc::new(AtomicUsize::new(0));
        let evaluations = Arc::new(AtomicUsize::new(0));
        let mut registry = Registry::new();
        registry.register(Arc::new(LateVariableConsumer)).unwrap();
        registry
            .register(Arc::new(VariableProvider {
                name: "provider",
                registrations: registrations.clone(),
                evaluations: evaluations.clone(),
            }))
            .unwrap();
        let mut config = Config::default();
        let old = registry.validate_with_variables(&config).unwrap();
        assert_eq!(registrations.load(Ordering::SeqCst), 1);
        assert_eq!(evaluations.load(Ordering::SeqCst), 0);
        config.process.workers = 7;
        let new = registry.validate_with_variables(&config).unwrap();
        assert_eq!(registrations.load(Ordering::SeqCst), 2);
        assert_eq!(evaluations.load(Ordering::SeqCst), 0);
        let context = crate::variables::Scope::new();
        assert_eq!(
            old.resolve("configured_workers", &context)
                .unwrap()
                .unwrap(),
            "2"
        );
        assert_eq!(
            new.resolve("configured_workers", &context)
                .unwrap()
                .unwrap(),
            "7"
        );
        assert_eq!(evaluations.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn variable_provider_conflicts_include_module_name() {
        let mut registry = Registry::new();
        for name in ["first_provider", "second_provider"] {
            registry
                .register(Arc::new(VariableProvider {
                    name,
                    registrations: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                    evaluations: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                }))
                .unwrap();
        }
        let error = registry
            .validate_with_variables(&Config::default())
            .unwrap_err();
        assert!(error.contains("second_provider"), "{error}");
        assert!(error.contains("configured_workers"), "{error}");
    }

    #[test]
    fn core_logging_checks_all_business_providers_before_opening() {
        let mut registry = Registry::new();
        let mut config = Config::default();
        config.logging.format = "{configured_workers} [{level}] {message}".into();
        config.validate().unwrap(); // Syntax only; registration is the module plan's job.
        assert!(
            registry
                .validate_with_variables(&config)
                .unwrap_err()
                .contains("configured_workers")
        );
        registry
            .register(Arc::new(VariableProvider {
                name: "provider",
                registrations: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                evaluations: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            }))
            .unwrap();
        let variables = registry.validate_with_variables(&config).unwrap();
        assert!(variables.contains("configured_workers"));
        assert!(variables.contains("timestamp"));
        assert!(variables.is_readonly("pid"));
        crate::logging::LoggingModule::prepare(&config.logging, variables).unwrap();
    }

    struct Named(&'static str);
    impl Module for Named {
        fn name(&self) -> &str {
            self.0
        }
    }

    #[test]
    fn empty_business_registry_still_has_core_log_metadata() {
        let registry = Registry::new();
        assert!(registry.modules().is_empty());
        let variables = registry
            .validate_with_variables(&Config::default())
            .unwrap();
        let builtins = crate::logging::builtin_variables();
        assert_eq!(
            variables.names().collect::<Vec<_>>(),
            builtins.names().collect::<Vec<_>>(),
        );
        for name in builtins.names() {
            assert!(variables.is_readonly(name), "{name}");
        }
    }

    #[test]
    fn logging_name_is_reserved_even_for_an_unrelated_module() {
        let mut registry = Registry::new();
        let error = registry.register(Arc::new(Named("logging"))).unwrap_err();
        assert!(
            error.contains("reserved") && error.contains("logging"),
            "{error}"
        );
        assert!(registry.modules().is_empty());
    }

    #[test]
    fn include_is_reserved_as_an_exact_instance_name() {
        let mut registry = Registry::new();
        let error = registry.register(Arc::new(Named("include"))).unwrap_err();
        assert!(
            error.contains("reserved") && error.contains("include"),
            "{error}"
        );
        assert!(registry.modules().is_empty());
        for name in ["Include", "include_extra"] {
            registry.register(Arc::new(Named(name))).unwrap();
        }
    }

    struct MetadataOverride {
        variable: &'static str,
        readonly: bool,
    }
    impl Module for MetadataOverride {
        fn name(&self) -> &str {
            "metadata_override"
        }
        fn register_variables(
            &self,
            _config: &Config,
            builder: &mut crate::variables::RegistryBuilder,
        ) -> Result<(), String> {
            if self.readonly {
                builder.register_readonly(self.variable, |_| Ok(None))
            } else {
                builder.register_value(self.variable)
            }
        }
    }

    #[test]
    fn business_providers_cannot_redefine_any_core_log_metadata() {
        for variable in [
            "timestamp",
            "unix_ms",
            "level",
            "pid",
            "role",
            "generation",
            "slot",
            "target",
            "message",
        ] {
            for readonly in [false, true] {
                let mut registry = Registry::new();
                registry
                    .register(Arc::new(MetadataOverride { variable, readonly }))
                    .unwrap();
                let error = registry.variable_plan(&Config::default()).unwrap_err();
                assert!(error.contains("metadata_override"), "{error}");
                assert!(
                    error.contains(variable) && error.contains("already registered"),
                    "{error}"
                );
            }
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
        assert!(
            registry
                .register(Arc::new(Named("parent::child")))
                .unwrap_err()
                .contains("must not contain ::")
        );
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
    fn modules_logging_is_rejected_before_business_callbacks() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let mut registry = Registry::new();
        registry
            .register(Arc::new(Validating {
                name: "demo",
                seen: Arc::clone(&seen),
            }))
            .unwrap();
        let config: Config = toml::from_str("[modules.logging]\nformat = '{message}'").unwrap();
        let error = registry.validate(&config).unwrap_err();
        assert!(error.contains("top-level [logging]"), "{error}");
        assert!(error.contains("[modules.logging]"), "{error}");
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

    struct Requirements {
        name: &'static str,
        listeners: Vec<ListenerSpec>,
        regions: Vec<RegionSpec>,
    }

    impl Module for Requirements {
        fn name(&self) -> &str {
            self.name
        }

        fn listeners(&self, _config: &Config) -> Result<Vec<ListenerSpec>, String> {
            Ok(self.listeners.clone())
        }

        fn shared_regions(&self, _config: &Config) -> Result<Vec<RegionSpec>, String> {
            Ok(self.regions.clone())
        }
    }

    fn listener(name: &str, address: &str) -> ListenerSpec {
        ListenerSpec {
            name: name.into(),
            address: address.parse().unwrap(),
        }
    }

    fn region(name: &str, bytes: usize) -> RegionSpec {
        RegionSpec {
            name: name.into(),
            bytes,
        }
    }

    fn requirements_registry(listeners: Vec<ListenerSpec>, regions: Vec<RegionSpec>) -> Registry {
        let mut registry = Registry::new();
        registry
            .register(Arc::new(Requirements {
                name: "demo",
                listeners,
                regions,
            }))
            .unwrap();
        registry
    }

    #[test]
    fn default_module_declares_no_network_or_shared_regions() {
        let config = Config::default();
        let module = Named("background");
        assert!(module.listeners(&config).unwrap().is_empty());
        assert_eq!(
            module.quic_receive_queues(&config).unwrap(),
            QuicReceiveQueues::PerWorker
        );
        assert!(module.shared_regions(&config).unwrap().is_empty());
        let mut registry = Registry::new();
        registry.register(Arc::new(module)).unwrap();
        assert!(registry.listener_plan(&config).unwrap().is_empty());
        assert!(registry.shared_plan(&config).unwrap().is_empty());
        registry.validate(&config).unwrap();
    }

    #[test]
    fn listener_plan_preserves_module_and_local_names_in_registration_order() {
        let mut registry = Registry::new();
        registry
            .register(Arc::new(Requirements {
                name: "second",
                listeners: vec![
                    listener("http", "127.0.0.1:18080"),
                    listener("metrics", "0.0.0.0:19090"),
                ],
                regions: vec![],
            }))
            .unwrap();
        registry
            .register(Arc::new(Requirements {
                name: "first",
                listeners: vec![listener("http", "[::1]:28080")],
                regions: vec![],
            }))
            .unwrap();
        assert_eq!(
            registry.listener_plan(&Config::default()).unwrap(),
            vec![
                ListenerBinding {
                    module: "second".into(),
                    name: "http".into(),
                    address: "127.0.0.1:18080".parse().unwrap()
                },
                ListenerBinding {
                    module: "second".into(),
                    name: "metrics".into(),
                    address: "0.0.0.0:19090".parse().unwrap()
                },
                ListenerBinding {
                    module: "first".into(),
                    name: "http".into(),
                    address: "[::1]:28080".parse().unwrap()
                },
            ]
        );
        registry.validate(&Config::default()).unwrap();
    }

    #[test]
    fn listener_plan_rejects_invalid_names_zero_ports_and_local_duplicates() {
        let cases = [
            (vec![listener("", "127.0.0.1:18080")], "nonempty"),
            (
                vec![listener("web::http", "127.0.0.1:18080")],
                "must not contain ::",
            ),
            (vec![listener("http", "127.0.0.1:0")], "port"),
            (
                vec![
                    listener("http", "127.0.0.1:18080"),
                    listener("http", "127.0.0.1:18081"),
                ],
                "duplicate listener name",
            ),
            (
                vec![
                    listener("http", "127.0.0.1:18080"),
                    listener("other", "127.0.0.1:18080"),
                ],
                "conflicting listener address",
            ),
        ];
        for (listeners, expected) in cases {
            let registry = requirements_registry(listeners, vec![]);
            let error = registry.listener_plan(&Config::default()).unwrap_err();
            assert!(error.contains(expected), "{error}");
            assert!(
                registry
                    .validate(&Config::default())
                    .unwrap_err()
                    .contains(expected)
            );
        }
    }

    #[test]
    fn listener_address_cannot_be_shared_across_modules() {
        let mut registry = requirements_registry(vec![listener("http", "127.0.0.1:18080")], vec![]);
        registry
            .register(Arc::new(Requirements {
                name: "another",
                listeners: vec![listener("other", "127.0.0.1:18080")],
                regions: vec![],
            }))
            .unwrap();
        let error = registry.listener_plan(&Config::default()).unwrap_err();
        assert!(error.contains("conflicting listener address"));
        assert!(error.contains("another"));
        assert!(registry.validate(&Config::default()).is_err());
    }

    #[test]
    fn wildcard_listener_conflicts_with_concrete_address_in_either_order() {
        for (wildcard, concrete) in [
            ("0.0.0.0:18080", "127.0.0.1:18080"),
            ("[::]:18080", "[::1]:18080"),
        ] {
            for addresses in [[wildcard, concrete], [concrete, wildcard]] {
                let mut registry =
                    requirements_registry(vec![listener("http", addresses[0])], vec![]);
                registry
                    .register(Arc::new(Requirements {
                        name: "another",
                        listeners: vec![listener("http", addresses[1])],
                        regions: vec![],
                    }))
                    .unwrap();
                assert!(
                    registry
                        .validate(&Config::default())
                        .unwrap_err()
                        .contains("conflicting listener address")
                );
            }
        }
    }

    #[test]
    fn listener_ip_families_and_disjoint_concrete_ips_are_independent() {
        // The master uses IPV6_V6ONLY, so IPv6 wildcard does not own IPv4 ports.
        let registry = requirements_registry(
            vec![
                listener("ipv4", "0.0.0.0:18080"),
                listener("ipv6", "[::]:18080"),
                listener("loopback", "127.0.0.1:18081"),
                listener("other", "127.0.0.2:18081"),
            ],
            vec![],
        );
        assert_eq!(registry.listener_plan(&Config::default()).unwrap().len(), 4);
        registry.validate(&Config::default()).unwrap();
    }

    #[test]
    fn udp_listeners_validate_independently_from_tcp_without_binding() {
        struct Udp(Vec<ListenerSpec>);
        impl Module for Udp {
            fn name(&self) -> &str {
                "datagrams"
            }
            fn udp_listeners(&self, _: &Config) -> Result<Vec<ListenerSpec>, String> {
                Ok(self.0.clone())
            }
        }
        let config = Config::default();
        let occupied = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let address = occupied.local_addr().unwrap();
        let first = listener("http", &address.to_string());
        let mut registry = requirements_registry(vec![first.clone()], vec![]);
        registry
            .register(Arc::new(Udp(vec![first.clone()])))
            .unwrap();
        registry.validate(&config).unwrap();
        assert_eq!(
            registry.udp_listener_plan(&config).unwrap(),
            vec![ListenerBinding {
                module: "datagrams".into(),
                name: "http".into(),
                address
            }]
        );
        for other in [
            listener("name", "127.0.0.1:0"),
            listener("http", "[::1]:8443"),
            listener("other", &address.to_string()),
            listener("all", &format!("0.0.0.0:{}", address.port())),
        ] {
            let mut registry = Registry::new();
            registry
                .register(Arc::new(Udp(vec![first.clone(), other])))
                .unwrap();
            assert!(registry.validate(&config).unwrap_err().contains("UDP"));
        }
    }

    #[cfg(not(windows))]
    #[test]
    fn quic_queue_preflight_counts_each_address_against_worker_limits() {
        struct Reserved(usize);
        impl Module for Reserved {
            fn name(&self) -> &str {
                "reserved"
            }
            fn udp_listeners(&self, _: &Config) -> Result<Vec<ListenerSpec>, String> {
                Ok((0..self.0)
                    .map(|i| listener(&i.to_string(), &format!("127.0.0.1:{}", 8000 + i)))
                    .collect())
            }
            fn is_quic_listener(&self, _: &str) -> bool {
                true
            }
            fn quic_receive_queues(&self, _: &Config) -> Result<QuicReceiveQueues, String> {
                Ok(QuicReceiveQueues::AtLeast(256))
            }
        }
        let check = |addresses, workers, nofile| {
            let mut registry = Registry::new();
            registry.register(Arc::new(Reserved(addresses))).unwrap();
            let mut config = Config::default();
            config.process.workers = workers;
            config.process.worker_limits.nofile = nofile;
            registry.validate(&config)
        };
        assert!(
            check(17, 1, None)
                .unwrap_err()
                .contains("too many UDP queues")
        );
        check(17, 2, None).unwrap();
        assert!(
            check(2, 2, Some(200))
                .unwrap_err()
                .contains("worker_limits.nofile")
        );
        check(2, 4, Some(200)).unwrap();
    }

    #[test]
    fn udp_policy_checks_platform_purpose_and_cross_module_source_leases() {
        struct Declared(&'static str, &'static str, UdpPolicy, bool);
        impl Module for Declared {
            fn name(&self) -> &str {
                self.0
            }
            fn udp_listeners(&self, _: &Config) -> Result<Vec<ListenerSpec>, String> {
                Ok(vec![listener("rx", self.1)])
            }
            fn udp_policy(&self, _: &Config, name: &str) -> Result<UdpPolicy, String> {
                assert_eq!(name, "rx");
                Ok(self.2.clone())
            }
            fn is_quic_listener(&self, _: &str) -> bool {
                self.3
            }
        }
        let check = |policy, quic| {
            let mut registry = Registry::new();
            registry
                .register(Arc::new(Declared("plain", "127.0.0.1:9000", policy, quic)))
                .unwrap();
            registry.udp_receive_plan(&Config::default())
        };
        assert_eq!(
            check(UdpPolicy::PlainSingle, false).unwrap()[0].1,
            UdpReceivePlan::Plain(UdpPolicy::PlainSingle)
        );
        assert!(matches!(
            check(UdpPolicy::PlainSingle, true).unwrap()[0].1,
            UdpReceivePlan::Quic(_)
        ));
        assert!(
            check(UdpPolicy::PlainGroup(4), true)
                .unwrap_err()
                .contains("QUIC")
        );
        for count in [0, 257, usize::MAX] {
            assert!(check(UdpPolicy::PlainGroup(count), false).is_err());
        }
        assert_eq!(
            check(UdpPolicy::PlainGroup(4), false).is_ok(),
            cfg!(target_os = "linux")
        );
        assert_eq!(
            check(UdpPolicy::SharedConcurrent, false).is_ok(),
            cfg!(windows)
        );
        let mut registry = Registry::new();
        let plan = crate::net::udp::ManagedUdp::default();
        let mut cfg = Config::default();
        cfg.process.workers = 1;
        let needed = (plan.max_sessions + plan.receive_queues + 6) as u64;
        registry
            .register(Arc::new(Declared(
                "proxy",
                "127.0.0.1:9000",
                UdpPolicy::Managed(plan),
                false,
            )))
            .unwrap();
        cfg.process.worker_limits.nofile = Some(needed - 1);
        assert!(
            registry
                .validate_listener_plan(&cfg)
                .unwrap_err()
                .contains("nofile")
        );
        cfg.process.worker_limits.nofile = Some(needed);
        registry.validate_listener_plan(&cfg).unwrap();
        for (address, valid) in [
            ("127.0.0.1:20000", false),
            ("0.0.0.0:20000", false),
            ("127.0.0.2:20000", true),
            ("127.0.0.1:9001", true),
        ] {
            let mut registry = Registry::new();
            registry
                .register(Arc::new(Declared(
                    "other",
                    address,
                    UdpPolicy::PlainSingle,
                    true,
                )))
                .unwrap();
            registry
                .register(Arc::new(Declared(
                    "proxy",
                    "127.0.0.1:9000",
                    UdpPolicy::Managed(Default::default()),
                    false,
                )))
                .unwrap();
            let plan = registry.udp_receive_plan(&Config::default());
            assert_eq!(plan.is_ok(), valid, "{address}");
            if let Ok(plan) = plan {
                assert!(matches!(
                    plan[1].1,
                    UdpReceivePlan::Plain(UdpPolicy::Managed(_))
                ));
            }
        }
    }

    #[test]
    fn listener_planning_does_not_bind_or_probe_sockets() {
        // An already-bound address is valid as a declaration: planning/check must
        // not attempt to bind it. Binding remains a separate master operation.
        let occupied = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let registry = requirements_registry(
            vec![ListenerSpec {
                name: "http".into(),
                address: occupied.local_addr().unwrap(),
            }],
            vec![],
        );
        registry.validate(&Config::default()).unwrap();
        assert_eq!(
            registry.listener_plan(&Config::default()).unwrap()[0].address,
            occupied.local_addr().unwrap()
        );
    }

    #[test]
    fn shared_plan_namespaces_regions_and_preserves_order() {
        let mut registry =
            requirements_registry(vec![], vec![region("stats", 8), region("cache", 64)]);
        registry
            .register(Arc::new(Requirements {
                name: "another",
                listeners: vec![],
                regions: vec![region("stats", 16)],
            }))
            .unwrap();
        let plan = registry.shared_plan(&Config::default()).unwrap();
        assert_eq!(
            plan,
            vec![
                region("demo::stats", 8),
                region("demo::cache", 64),
                region("another::stats", 16)
            ]
        );
        registry.validate(&Config::default()).unwrap();
    }

    #[test]
    fn zone_reload_distinguishes_owners_with_identical_qualified_names() {
        let plan = |owner, local| {
            let mut registry = Registry::new();
            registry
                .register(Arc::new(Requirements {
                    name: owner,
                    listeners: vec![],
                    regions: vec![region(local, 8)],
                }))
                .unwrap();
            registry.zone_plan(&Config::default()).unwrap()
        };
        let current = plan("a", ":state");
        let candidate = plan("a:", "state");
        assert_eq!(current[0].name, candidate[0].name);
        assert_eq!(current[0].owner(), Some("a"));
        assert_eq!(candidate[0].owner(), Some("a:"));
        assert_ne!(current, candidate);
        #[cfg(any(target_os = "linux", windows))]
        {
            let memory = crate::memory::SharedMemory::create_with_zones(4096, &current).unwrap();
            assert!(memory.check_zones(&candidate).is_err());
            memory.check_zones(&current).unwrap();
        }
    }

    #[test]
    fn shared_plan_rejects_invalid_local_names_sizes_and_duplicates() {
        let cases = [
            (vec![region("", 8)], "nonempty"),
            (vec![region("demo::stats", 8)], "must not contain ::"),
            (vec![region("stats", 0)], "bytes"),
            (vec![region("stats", 8), region("stats", 16)], "duplicate"),
        ];
        for (regions, expected) in cases {
            let registry = requirements_registry(vec![], regions);
            let error = registry.shared_plan(&Config::default()).unwrap_err();
            assert!(error.contains(expected), "{error}");
            assert!(
                registry
                    .validate(&Config::default())
                    .unwrap_err()
                    .contains(expected)
            );
        }
    }

    struct FailingRequirements;
    impl Module for FailingRequirements {
        fn name(&self) -> &str {
            "failing"
        }
        fn listeners(&self, _config: &Config) -> Result<Vec<ListenerSpec>, String> {
            Err("invalid listener settings".into())
        }
        fn shared_regions(&self, _config: &Config) -> Result<Vec<RegionSpec>, String> {
            Err("invalid region settings".into())
        }
    }

    #[test]
    fn requirement_errors_include_module_and_original_reason() {
        let mut registry = Registry::new();
        registry.register(Arc::new(FailingRequirements)).unwrap();
        let error = registry.listener_plan(&Config::default()).unwrap_err();
        assert!(error.contains("failing") && error.contains("invalid listener settings"));
        let error = registry.shared_plan(&Config::default()).unwrap_err();
        assert!(error.contains("failing") && error.contains("invalid region settings"));
    }

    #[test]
    fn public_worker_contract_is_send_and_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<WorkerContext>();
        assert_send_sync::<Registry>();
    }
}
