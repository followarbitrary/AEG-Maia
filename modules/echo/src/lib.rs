//! Bounded, nonblocking Echo demo module with primary and secondary instances.

use aeg_maia::config::Config;
use aeg_maia::containers::Counter;
use aeg_maia::logging::Level;
use aeg_maia::memory::{RegionSpec, ZoneSpec};
use aeg_maia::module::{Module, WorkerContext};
use aeg_maia::net::{AcceptedConnection, ListenerSpec};
use aeg_maia::variables::{self, Scope};
use serde::Deserialize;
use std::borrow::Cow;
use std::collections::{HashMap, VecDeque};
use std::io::{self, Read, Write};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Wake;

/// Register both instances in callback-routing order without starting workers.
pub fn register(registry: &mut aeg_maia::module::Registry) -> Result<(), String> {
    registry.register(Arc::new(Echo::new("echo")))?;
    registry.register(Arc::new(Echo::new("echo_secondary")))
}

// Each response is one line followed by the request bytes.
const MAX_PENDING_BYTES: usize = 256 * 1024;
const READ_HIGH_WATER: usize = MAX_PENDING_BYTES / 2;
const IO_BUDGET: usize = 64 * 1024;
const CONNECTIONS_PER_TICK: usize = 64;

#[derive(Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct EchoSettings {
    listen: Vec<String>,
    max_connections: usize,
    max_line_bytes: usize,
    startup_delay_ms: u64,
}

impl Default for EchoSettings {
    fn default() -> Self {
        Self {
            listen: Vec::new(),
            max_connections: 1024,
            max_line_bytes: 16 * 1024,
            startup_delay_ms: 0,
        }
    }
}

impl EchoSettings {
    fn parse(value: Option<&toml::Value>) -> Result<Self, String> {
        let settings: Self = match value {
            Some(value) => value
                .clone()
                .try_into()
                .map_err(|e| format!("echo configuration: {e}"))?,
            None => Self::default(),
        };
        if !(1..=65536).contains(&settings.max_connections) {
            return Err("echo.max_connections must be between 1 and 65536".into());
        }
        if !(1..=64 * 1024).contains(&settings.max_line_bytes) {
            return Err("echo.max_line_bytes must be between 1 and 65536".into());
        }
        if settings.startup_delay_ms > 60_000 {
            return Err("echo.startup_delay_ms must not exceed 60000".into());
        }
        Ok(settings)
    }
}

struct Echo {
    name: &'static str,
    // This ordinary mutex and all connection state are process-private, never mapped.
    state: Mutex<Option<EchoState>>,
}
// Runtime-only typed data. The registered getter borrows this call's listener;
// neither configuration nor the registry captures connection/module state.
struct EchoLogContext {
    listener: String,
}

type Ready = Arc<Mutex<VecDeque<u64>>>;

struct Signal {
    id: u64,
    ready: Ready,
    queued: AtomicBool,
}

impl Signal {
    fn new(id: u64, ready: Ready) -> Arc<Self> {
        Arc::new(Self {
            id,
            ready,
            queued: AtomicBool::new(false),
        })
    }

    fn resume_io(self: &Arc<Self>, readable: bool, received: usize, sent: usize, pending: usize) {
        // Reads precede writes, so pending + sent is the exact size when
        // reading stopped. Crossing below the high-water mark can leave the
        // socket continuously readable, with no new edge to resume us.
        let read_yielded = received == IO_BUDGET || pending + sent >= READ_HIGH_WATER;
        if (readable && read_yielded) || (pending != 0 && sent == IO_BUDGET) {
            self.wake_by_ref();
        }
    }
}

impl Wake for Signal {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        if !self.queued.swap(true, Ordering::AcqRel) {
            self.ready
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .push_back(self.id);
        }
    }
}

struct EchoState {
    stats: Counter,
    settings: EchoSettings,
    connections: HashMap<u64, Connection>,
    next_id: u64,
    ready: Ready,
}
struct Connection {
    stream: AcceptedConnection,
    signal: Arc<Signal>,
    listener: String,
    input: Vec<u8>,
    output: VecDeque<u8>,
    eof: bool,
}

impl Echo {
    fn new(name: &'static str) -> Self {
        Self {
            name,
            state: Mutex::new(None),
        }
    }
}

impl Module for Echo {
    fn name(&self) -> &str {
        self.name
    }
    fn validate(&self, value: Option<&toml::Value>) -> Result<(), String> {
        EchoSettings::parse(value).map(|_| ())
    }
    fn register_variables(
        &self,
        _config: &Config,
        builder: &mut variables::RegistryBuilder,
    ) -> Result<(), String> {
        // The two Echo instances share a typed provider, not duplicate global keys.
        if self.name == "echo" {
            builder.register("listener", |ctx| {
                Ok(ctx
                    .get::<EchoLogContext>()
                    .map(|data| Cow::Borrowed(data.listener.as_str())))
            })?;
        }
        Ok(())
    }
    fn listeners(&self, config: &Config) -> Result<Vec<ListenerSpec>, String> {
        let settings = EchoSettings::parse(config.modules.get(self.name))?;
        settings
            .listen
            .iter()
            .enumerate()
            .map(|(index, address)| {
                Ok(ListenerSpec {
                    name: format!("tcp-{index}"),
                    address: address
                        .parse()
                        .map_err(|error| format!("{}.listen[{index}]: {error}", self.name))?,
                })
            })
            .collect()
    }
    fn shared_regions(&self, _config: &Config) -> Result<Vec<RegionSpec>, String> {
        Ok(vec![RegionSpec {
            name: "stats".into(),
            bytes: 8,
        }])
    }
    fn shared_zones(&self, _config: &Config) -> Result<Vec<ZoneSpec>, String> {
        Ok(vec![Counter::zone("stats")])
    }
    fn start(&self, ctx: &WorkerContext) -> Result<(), String> {
        let settings = EchoSettings::parse(ctx.config.modules.get(self.name))?;
        // Optional demo startup work; never delay master-side configuration validation.
        if settings.startup_delay_ms != 0 {
            std::thread::sleep(std::time::Duration::from_millis(settings.startup_delay_ms));
        }
        let region = ctx
            .shared
            .region(&format!("{}::stats", self.name))
            .map_err(|e| e.to_string())?;
        let stats = Counter::attach(region).map_err(|e| e.to_string())?;
        *self.state.lock().map_err(|_| "echo state poisoned")? = Some(EchoState {
            stats,
            settings,
            connections: HashMap::new(),
            next_id: 0,
            ready: Ready::default(),
        });
        // Release the private state mutex before resolving log variables.
        let _ = ctx.logger.info(self.name(), format_args!("module started"));
        Ok(())
    }
    fn on_connection(
        &self,
        listener: &str,
        mut connection: AcceptedConnection,
        ctx: &WorkerContext,
    ) -> Result<(), String> {
        let admitted = {
            let mut state = self.state.lock().map_err(|_| "echo state poisoned")?;
            let state = state.as_mut().ok_or("echo has not started")?;
            if state.connections.len() >= state.settings.max_connections {
                false
            } else {
                state.next_id = state
                    .next_id
                    .checked_add(1)
                    .ok_or("Echo connection ID exhausted")?;
                let signal = Signal::new(state.next_id, state.ready.clone());
                ctx.connector
                    .register_connection(&connection)
                    .map_err(|error| error.to_string())?;
                connection.watch_io(signal.clone().into());
                state.connections.insert(
                    state.next_id,
                    Connection {
                        stream: connection,
                        signal,
                        listener: listener.to_owned(),
                        input: Vec::new(),
                        output: VecDeque::new(),
                        eof: false,
                    },
                );
                true
            }
        };
        // Logging is best-effort and always outside the module state lock. Only
        // connection admission is logged, never each request or event-loop tick.
        if admitted {
            if ctx.logger.enabled(Level::Debug) {
                let context = EchoLogContext {
                    listener: listener.to_owned(),
                };
                let _ = ctx.logger.debug_with_context(
                    self.name(),
                    format_args!("connection accepted listener={listener}"),
                    &Scope::new().with_data(&context),
                );
            }
        } else if ctx.logger.enabled(Level::Warn) {
            // Dropping this accepted connection leaves the worker healthy.
            let context = EchoLogContext {
                listener: listener.to_owned(),
            };
            let _ = ctx.logger.warn_with_context(
                self.name(),
                format_args!("connection rejected: capacity reached listener={listener}"),
                &Scope::new().with_data(&context),
            );
        }
        Ok(())
    }
    fn tick(&self, ctx: &WorkerContext) -> Result<(), String> {
        let mut state = self.state.lock().map_err(|_| "echo state poisoned")?;
        let state = state.as_mut().ok_or("echo has not started")?;
        // Snapshot before running callbacks so a hot connection gets one turn.
        let mut batch = [0; CONNECTIONS_PER_TICK];
        let count = {
            let mut ready = state.ready.lock().unwrap_or_else(|p| p.into_inner());
            let count = ready.len().min(batch.len());
            for (slot, id) in batch.iter_mut().zip(ready.drain(..count)) {
                *slot = id;
            }
            count
        };
        if count == 0 {
            return Ok(());
        }
        let mut scratch = ctx.pool.acquire(8192);
        for id in &batch[..count] {
            let Some(connection) = state.connections.get_mut(id) else {
                continue;
            };
            connection.signal.queued.store(false, Ordering::Release);
            if !connection.tick(
                ctx,
                self.name,
                &state.stats,
                &mut scratch,
                state.settings.max_line_bytes,
            ) {
                state.connections.remove(id);
            }
        }
        Ok(())
    }
    fn has_pending_work(&self) -> bool {
        self.state.lock().is_ok_and(|state| {
            state.as_ref().is_some_and(|state| {
                !state
                    .ready
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .is_empty()
            })
        })
    }
    fn quiesce(&self, ctx: &WorkerContext) {
        // Core has already removed listen fds from epoll. Keep existing streams
        // alive: tick continues servicing them until peers close.
        let _ = ctx
            .logger
            .info(self.name(), format_args!("module quiescing"));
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
        if let Ok(mut state) = self.state.lock() {
            *state = None;
        }
        let _ = ctx.logger.info(self.name(), format_args!("module stopped"));
    }
}

fn feed_lines(
    pending: &mut Vec<u8>,
    bytes: &[u8],
    max_line_bytes: usize,
    mut emit: impl FnMut(&[u8]) -> bool,
) -> bool {
    // Each byte is scanned only on arrival. Complete lines can borrow the
    // current read directly. Only a line crossing a read boundary needs a copy.
    for part in bytes.split_inclusive(|&byte| byte == b'\n') {
        let complete = part.ends_with(b"\n");
        if pending.len() + part.len() > max_line_bytes + usize::from(complete) {
            return false;
        }
        if complete && pending.is_empty() {
            if !emit(part) {
                return false;
            }
        } else {
            pending.extend_from_slice(part);
            if complete {
                if !emit(pending) {
                    return false;
                }
                pending.clear();
            }
        }
    }
    true
}

impl Connection {
    fn tick(
        &mut self,
        ctx: &WorkerContext,
        module: &str,
        stats: &Counter,
        scratch: &mut [u8],
        max_line_bytes: usize,
    ) -> bool {
        // Bound CPU and memory per connection per tick. Slow peers cannot grow
        // an unlimited response queue or block another worker connection.
        let mut received = 0;
        while !self.eof && received < IO_BUDGET && self.output.len() < READ_HIGH_WATER {
            let end = scratch.len().min(IO_BUDGET - received);
            match self.stream.read(&mut scratch[..end]) {
                Ok(0) => {
                    self.eof = true;
                    break;
                }
                Ok(count) => {
                    received += count;
                    if !feed_lines(&mut self.input, &scratch[..count], max_line_bytes, |line| {
                        let shared = ctx.shared.increment_counter();
                        let module_shared = stats.add(1).wrapping_add(1);
                        let prefix = format!(
                            "generation={} slot={} pid={} shared={} peers={} module={} listener={} module_shared={} request=",
                            ctx.generation,
                            ctx.slot,
                            std::process::id(),
                            shared,
                            ctx.peers.peers().len(),
                            module,
                            self.listener,
                            module_shared
                        );
                        if self.output.len() + prefix.len() + line.len() > MAX_PENDING_BYTES {
                            return false;
                        }
                        self.output.extend(prefix.as_bytes());
                        self.output.extend(line);
                        true
                    }) {
                        return false;
                    }
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(_) => return false,
            }
        }
        let mut sent = 0;
        while !self.output.is_empty() && sent < IO_BUDGET {
            let head = self.output.as_slices().0;
            let end = head.len().min(IO_BUDGET - sent);
            match self.stream.write(&head[..end]) {
                Ok(0) => return false,
                Ok(count) => {
                    self.output.drain(..count);
                    sent += count;
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(_) => return false,
            }
        }
        let readable = !self.eof && self.output.len() < READ_HIGH_WATER;
        self.stream.set_interest(readable, !self.output.is_empty());
        self.signal
            .resume_io(readable, received, sent, self.output.len());
        !(self.eof && self.output.is_empty())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use aeg_maia::module::Registry;

    #[test]
    fn repeated_readiness_enqueues_each_connection_once() {
        let ready = Ready::default();
        let first = Signal::new(1, ready.clone());
        let second = Signal::new(2, ready.clone());
        for _ in 0..64 {
            first.wake_by_ref();
        }
        second.wake_by_ref();
        assert_eq!(*ready.lock().unwrap(), [1, 2]);
    }

    #[test]
    fn edge_triggered_budget_yields_resume_once_and_would_block_parks() {
        let ready = Ready::default();
        let signal = Signal::new(7, ready.clone());
        for (readable, received, sent, pending) in [
            (true, IO_BUDGET, 0, 0),           // unread bytes may remain
            (false, 0, IO_BUDGET, 1),          // EOF with a partial write
            (true, IO_BUDGET, IO_BUDGET, 1),   // both budgets exhausted
            (true, 0, 1, READ_HIGH_WATER - 1), // read resumed after backpressure
        ] {
            signal.resume_io(readable, received, sent, pending);
            assert_eq!(*ready.lock().unwrap(), [7]);
            signal.wake_by_ref(); // an overlapping network event must coalesce
            assert_eq!(*ready.lock().unwrap(), [7]);
            ready.lock().unwrap().clear();
            signal.queued.store(false, Ordering::Release);
            signal.resume_io(true, 0, 0, pending);
            assert!(ready.lock().unwrap().is_empty());
        }
    }

    #[test]
    fn edge_triggered_backpressure_eof_and_complete_writes_do_not_spin() {
        let ready = Ready::default();
        let signal = Signal::new(1, ready.clone());
        signal.resume_io(false, IO_BUDGET, 0, READ_HIGH_WATER);
        signal.resume_io(false, 0, 1, READ_HIGH_WATER);
        signal.resume_io(false, 0, 1, READ_HIGH_WATER - 1);
        signal.resume_io(true, 0, IO_BUDGET, 0);
        signal.resume_io(true, 1, 1, 1);
        assert!(ready.lock().unwrap().is_empty());
    }

    #[test]
    fn complete_lines_are_borrowed_and_only_unfinished_lines_are_buffered() {
        let mut pending = Vec::new();
        let mut count = 0;
        assert!(feed_lines(&mut pending, &b"x\n".repeat(4096), 1, |line| {
            assert_eq!(line, b"x\n");
            count += 1;
            true
        }));
        assert_eq!(count, 4096);
        assert_eq!(pending.capacity(), 0);
        let mut output = Vec::new();
        for bytes in [b"ab".as_slice(), b"cd", b"\n\na\r\nb"] {
            assert!(feed_lines(&mut pending, bytes, 4, |line| {
                output.extend_from_slice(line);
                true
            }));
        }
        assert_eq!(output, b"abcd\n\na\r\n");
        assert_eq!(pending, b"b");
        assert!(!feed_lines(&mut pending, b"cdef", 4, |_| panic!()));
        assert!(!feed_lines(&mut Vec::new(), b"abcde\n", 4, |_| panic!()));
        let mut calls = 0;
        assert!(!feed_lines(&mut Vec::new(), b"a\nb\n", 4, |_| {
            calls += 1;
            false
        }));
        assert_eq!(calls, 1);
    }

    #[test]
    fn registration_preserves_instance_order_and_primary_only_provider() {
        let mut registry = Registry::new();
        let existing = registry.modules().len();
        register(&mut registry).unwrap();
        assert_eq!(
            registry.modules()[existing..]
                .iter()
                .map(|module| module.name())
                .collect::<Vec<_>>(),
            ["echo", "echo_secondary"],
        );
        let variables = registry.variable_plan(&Config::default()).unwrap();
        assert_eq!(
            variables.names().filter(|name| *name == "listener").count(),
            1
        );
        assert!(register(&mut registry).is_err());
    }

    #[test]
    fn echo_listeners_are_opt_in_for_both_instances() {
        let mut registry = Registry::new();
        register(&mut registry).unwrap();
        for text in [
            "",
            "[modules.echo]\nmax_connections = 8",
            "[modules.echo_secondary]",
        ] {
            let config: Config = toml::from_str(text).unwrap();
            assert!(
                registry.listener_plan(&config).unwrap().is_empty(),
                "{text}"
            );
        }
    }

    #[test]
    fn echo_listener_plan_rejects_invalid_or_duplicate_addresses() {
        let mut registry = Registry::new();
        register(&mut registry).unwrap();
        for addresses in [
            "['localhost:8080']",
            "['127.0.0.1']",
            "['127.0.0.1:0']",
            "['127.0.0.1:65536']",
            "['127.0.0.1:8080', '127.0.0.1:8080']",
            "['[::1]:8080', '[0:0:0:0:0:0:0:1]:8080']",
        ] {
            let config: Config =
                toml::from_str(&format!("[modules.echo]\nlisten = {addresses}")).unwrap();
            assert!(registry.listener_plan(&config).is_err(), "{addresses}");
        }
    }

    #[test]
    fn echo_listener_declarations_are_indexed_and_instance_specific() {
        let mut config: Config =
            toml::from_str("[modules.echo]\nlisten = ['127.0.0.1:19001', '127.0.0.1:19002']")
                .unwrap();
        let primary = Echo::new("echo");
        let secondary = Echo::new("echo_secondary");
        let listeners = primary.listeners(&config).unwrap();
        assert_eq!(listeners.len(), 2);
        assert_eq!(listeners[0].name, "tcp-0");
        assert_eq!(listeners[1].name, "tcp-1");
        assert_eq!(listeners[1].address.to_string(), "127.0.0.1:19002");
        assert!(secondary.listeners(&config).unwrap().is_empty());
        config.modules.insert(
            "echo_secondary".into(),
            "listen = [\"127.0.0.1:19003\"]".parse().unwrap(),
        );
        assert_eq!(
            secondary.listeners(&config).unwrap()[0].address.to_string(),
            "127.0.0.1:19003"
        );
        config
            .modules
            .insert("echo".into(), "listen = []".parse().unwrap());
        assert!(primary.listeners(&config).unwrap().is_empty());
        for module in [&primary, &secondary] {
            let regions = module.shared_regions(&config).unwrap();
            assert_eq!(regions.len(), 1);
            assert_eq!(regions[0].name, "stats");
            assert_eq!(regions[0].bytes, 8);
            assert_eq!(
                module.shared_zones(&config).unwrap(),
                [aeg_maia::containers::Counter::zone("stats")]
            );
            // Pure metadata never starts a worker or initializes private state.
            assert!(module.state.lock().unwrap().is_none());
        }
    }
    #[test]
    fn echo_variable_definition_is_shared_once_and_reads_runtime_data_each_time() {
        let config = Config::default();
        let primary = Echo::new("echo");
        let secondary = Echo::new("echo_secondary");
        let mut builder = variables::RegistryBuilder::new();
        primary.register_variables(&config, &mut builder).unwrap();
        secondary.register_variables(&config, &mut builder).unwrap();
        let variables = builder.build();
        assert_eq!(variables.names().collect::<Vec<_>>(), ["listener"]);
        assert!(primary.state.lock().unwrap().is_none());
        assert!(secondary.state.lock().unwrap().is_none());
        assert!(
            variables
                .resolve("listener", &Scope::new())
                .unwrap()
                .is_none()
        );

        // Only runtime operations construct data. Both instances use this same
        // typed provider; a later call cannot reuse a cached listener value.
        let mut context = EchoLogContext {
            listener: "tcp-0".to_owned(),
        };
        assert_eq!(
            variables
                .resolve("listener", &Scope::new().with_data(&context))
                .unwrap()
                .as_deref(),
            Some("tcp-0"),
        );
        context.listener = "tcp-1".to_owned();
        assert_eq!(
            variables
                .resolve("listener", &Scope::new().with_data(&context))
                .unwrap()
                .as_deref(),
            Some("tcp-1"),
        );
        assert!(
            variables
                .resolve("listener", &Scope::new())
                .unwrap()
                .is_none()
        );
    }
    #[test]
    fn echo_configuration_is_strict_and_bounded() {
        assert_eq!(EchoSettings::parse(None).unwrap().startup_delay_ms, 0);
        assert_eq!(
            EchoSettings::parse(Some(
                &"startup_delay_ms = 60000".parse::<toml::Value>().unwrap()
            ))
            .unwrap()
            .startup_delay_ms,
            60_000
        );
        for text in [
            "max_connections = 0",
            "max_line_bytes = 65537",
            "startup_delay_ms = 60001",
            "startup_delay_ms = -1",
            "typo = 1",
        ] {
            assert!(EchoSettings::parse(Some(&text.parse::<toml::Value>().unwrap())).is_err());
        }
    }
}
