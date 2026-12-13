//! Command-line entry point and a deliberately small, nonblocking demo module.
use aeg_maia::config::Config;
use aeg_maia::logging::{self, Level};
use aeg_maia::memory::RegionSpec;
use aeg_maia::module::{Module, Registry, WorkerContext};
use aeg_maia::net::{AcceptedConnection, ListenerSpec};
use aeg_maia::variables::{self, Scope};
use serde::Deserialize;
use std::borrow::Cow;
use std::env;
use std::ffi::OsString;
use std::io::{self, Read, Write};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

const HELP: &str = "aeg-maia - foreground modular worker runtime

USAGE:
  aeg-maia run [-c PATH]
  aeg-maia check [-c PATH]
  aeg-maia -s reload|stop|restart [-c PATH] [-p PIDFILE]
  aeg-maia --help

OPTIONS:
  -c PATH      Configuration file (default: maia.toml)
  -p PIDFILE   Control target, relative to the current directory
               (default: aeg-maia.pid); not accepted by run or check
  -h, --help   Show this help

CONTROL (Linux only):
  reload       Send SIGHUP only; the master validates configuration asynchronously
  stop         Send SIGQUIT; gracefully drain every generation
  restart      Stop, wait for the old master to exit, then run in this foreground
               process. -p selects ONLY the old master; the new master uses the
               pid_file from -c. This is not a reload.

run also uses process.pid_file from the configuration, relative to the current
directory. Windows supports check/help; run and control are Unsupported.
";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Action {
    Help,
    Run,
    Check,
    Reload,
    Stop,
    Restart,
}

#[derive(Debug)]
struct Arguments {
    action: Action,
    config: PathBuf,
    pid_file: PathBuf,
}

fn parse_arguments(args: impl IntoIterator<Item = OsString>) -> Result<Arguments, String> {
    let args: Vec<_> = args.into_iter().collect();
    if args.is_empty() || args.iter().any(|arg| arg == "--help" || arg == "-h") {
        return Ok(Arguments {
            action: Action::Help,
            config: "maia.toml".into(),
            pid_file: "aeg-maia.pid".into(),
        });
    }
    let mut action = None;
    let mut config = None;
    let mut pid_file = None;
    let mut args = args.into_iter();
    while let Some(arg) = args.next() {
        match arg.to_str() {
            Some("run") => set_action(&mut action, Action::Run)?,
            Some("check") => set_action(&mut action, Action::Check)?,
            Some("-s") => {
                let command = args.next().ok_or("-s requires reload, stop, or restart")?;
                let command = match command.to_str() {
                    Some("reload") => Action::Reload,
                    Some("stop") => Action::Stop,
                    Some("restart") => Action::Restart,
                    _ => return Err("-s requires reload, stop, or restart".into()),
                };
                set_action(&mut action, command)?;
            }
            Some("-c") => {
                if config.is_some() {
                    return Err("-c may only be supplied once".into());
                }
                config = Some(PathBuf::from(args.next().ok_or("-c requires a path")?));
            }
            Some("-p") => {
                if pid_file.is_some() {
                    return Err("-p may only be supplied once".into());
                }
                pid_file = Some(PathBuf::from(args.next().ok_or("-p requires a path")?));
            }
            _ => return Err(format!("unknown argument: {}", arg.to_string_lossy())),
        }
    }
    let action = action.ok_or("expected run, check, or -s reload|stop|restart")?;
    if pid_file.is_some() && matches!(action, Action::Run | Action::Check) {
        return Err(
            "-p is only supported for control commands; set process.pid_file for run".into(),
        );
    }
    Ok(Arguments {
        action,
        config: config.unwrap_or_else(|| "maia.toml".into()),
        pid_file: pid_file.unwrap_or_else(|| "aeg-maia.pid".into()),
    })
}

fn set_action(action: &mut Option<Action>, value: Action) -> Result<(), String> {
    if action.replace(value).is_some() {
        Err("specify exactly one command".into())
    } else {
        Ok(())
    }
}

fn registry() -> Result<Registry, String> {
    let mut registry = Registry::new();
    // Logging is an explicit module and consumes the common variable registry.
    registry.register(Arc::new(logging::LoggingModule))?;
    // HTTP supplies real request-scoped variables even when no listeners are configured.
    registry.register(Arc::new(aeg_maia::http::HttpModule::new()))?;
    // No worker resources or threads exist in the master. start initializes state after fork.
    registry.register(Arc::new(Echo::new("echo")))?;
    // Another instance demonstrates callback routing, not a second core protocol.
    registry.register(Arc::new(Echo::new("echo_secondary")))?;
    Ok(registry)
}

fn execute(args: Arguments) -> Result<(), String> {
    match args.action {
        Action::Help => {
            print!("{HELP}");
            Ok(())
        }
        Action::Check => {
            aeg_maia::check(&args.config, &registry()?)?;
            println!("ok");
            Ok(())
        }
        Action::Run => {
            #[cfg(target_os = "linux")]
            {
                aeg_maia::run(&args.config, registry()?)
            }
            #[cfg(not(target_os = "linux"))]
            {
                Err("Unsupported: run requires the Linux process backend".into())
            }
        }
        Action::Reload | Action::Stop | Action::Restart => control(args),
    }
}

#[cfg(target_os = "linux")]
fn control(args: Arguments) -> Result<(), String> {
    use aeg_maia::process::{self, Control};
    let command = if args.action == Action::Reload {
        Control::Reload
    } else {
        Control::Stop
    };
    // In particular, reload must never open or validate the configuration here.
    process::control(&args.pid_file, command)?;
    if args.action == Action::Restart {
        // The persistent pidfile is unlocked only after every old worker exits.
        // A zombie PID can still look alive, and unlinking would create an inode
        // race with a concurrent master; the held file lock is the authority.
        while process::is_master_running(&args.pid_file) {
            std::thread::sleep(std::time::Duration::from_millis(25));
        }
        aeg_maia::run(&args.config, registry()?)?;
    }
    Ok(())
}

#[cfg(not(target_os = "linux"))]
fn control(args: Arguments) -> Result<(), String> {
    let _ = args.pid_file;
    Err("Unsupported: control commands require the Linux process backend".into())
}

fn main() -> std::process::ExitCode {
    match parse_arguments(env::args_os().skip(1)).and_then(execute) {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("aeg-maia: {error}");
            std::process::ExitCode::FAILURE
        }
    }
}

// This Echo demo is intentionally binary-only and independent of the library's
// HTTP module. Each response is one line followed by the request bytes.
const MAX_PENDING_BYTES: usize = 256 * 1024;
const IO_BUDGET: usize = 64 * 1024;

#[derive(Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct EchoSettings {
    listen: Option<Vec<String>>,
    max_connections: usize,
    max_line_bytes: usize,
    startup_delay_ms: u64,
}

impl Default for EchoSettings {
    fn default() -> Self {
        Self {
            listen: None,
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

struct EchoState {
    settings: EchoSettings,
    connections: Vec<Connection>,
}
struct Connection {
    stream: AcceptedConnection,
    listener: String,
    input: Vec<u8>,
    output: Vec<u8>,
    written: usize,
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
        // process.listen is only a compatibility template for the primary demo.
        // The core listens exclusively to module declarations, never this field.
        let addresses = settings.listen.as_deref().unwrap_or_else(|| {
            if self.name == "echo" {
                &config.process.listen
            } else {
                &[]
            }
        });
        addresses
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
    fn start(&self, ctx: &WorkerContext) -> Result<(), String> {
        let settings = EchoSettings::parse(ctx.config.modules.get(self.name))?;
        // Optional demo startup work; never delay master-side configuration validation.
        if settings.startup_delay_ms != 0 {
            std::thread::sleep(std::time::Duration::from_millis(settings.startup_delay_ms));
        }
        *self.state.lock().map_err(|_| "echo state poisoned")? = Some(EchoState {
            settings,
            connections: Vec::new(),
        });
        // Release the private state mutex before potentially blocking log output.
        let _ = ctx.logger.info(self.name(), format_args!("module started"));
        Ok(())
    }
    fn on_connection(
        &self,
        listener: &str,
        connection: AcceptedConnection,
        ctx: &WorkerContext,
    ) -> Result<(), String> {
        let admitted = {
            let mut state = self.state.lock().map_err(|_| "echo state poisoned")?;
            let state = state.as_mut().ok_or("echo has not started")?;
            if state.connections.len() >= state.settings.max_connections {
                false
            } else {
                state.connections.push(Connection {
                    stream: connection,
                    listener: listener.to_owned(),
                    input: Vec::new(),
                    output: Vec::new(),
                    written: 0,
                    eof: false,
                });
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
        let mut scratch = ctx.pool.acquire(8192);
        let max_line_bytes = state.settings.max_line_bytes;
        state
            .connections
            .retain_mut(|connection| connection.tick(ctx, self.name, &mut scratch, max_line_bytes));
        Ok(())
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

// Count demo responses in business bytes, independent of the legacy shared=
// atomic. Busy locks skip this optional statistic rather than blocking a worker.
fn increment_business_stat(ctx: &WorkerContext, module: &str) -> Option<u64> {
    let mut stats = ctx.shared.try_region(&format!("{module}::stats")).ok()??;
    let owner_died = stats.owner_died();
    let value = stats.with_bytes(|data| {
        if owner_died {
            // A dead writer may have torn these bytes. Reset this disposable
            // business statistic before accumulating another response.
            data[..8].fill(0);
        }
        let mut bytes = [0; 8];
        bytes.copy_from_slice(&data[..8]);
        let value = u64::from_le_bytes(bytes).wrapping_add(1);
        data[..8].copy_from_slice(&value.to_le_bytes());
        value
    });
    if owner_died {
        // The closure has finished repairing the bytes; no borrowed view escapes.
        stats.make_consistent().ok()?;
    }
    Some(value)
}

impl Connection {
    fn tick(
        &mut self,
        ctx: &WorkerContext,
        module: &str,
        scratch: &mut [u8],
        max_line_bytes: usize,
    ) -> bool {
        // Bound CPU and memory per connection per tick. Slow peers cannot grow
        // an unlimited response queue or block another worker connection.
        let mut received = 0;
        while !self.eof && received < IO_BUDGET && self.output.len() < MAX_PENDING_BYTES / 2 {
            match self.stream.read(scratch) {
                Ok(0) => {
                    self.eof = true;
                    break;
                }
                Ok(count) => {
                    received += count;
                    self.input.extend_from_slice(&scratch[..count]);
                    while let Some(end) = self.input.iter().position(|byte| *byte == b'\n') {
                        if end > max_line_bytes {
                            return false;
                        }
                        let shared = ctx.shared.increment_counter();
                        // Zero denotes a skipped (contended/unavailable) optional statistic.
                        let module_shared = increment_business_stat(ctx, module).unwrap_or(0);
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
                        if self.output.len() + prefix.len() + end + 1 > MAX_PENDING_BYTES {
                            return false;
                        }
                        self.output.extend_from_slice(prefix.as_bytes());
                        self.output.extend(self.input.drain(..=end));
                    }
                    if self.input.len() > max_line_bytes {
                        return false;
                    }
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(_) => return false,
            }
        }
        let mut sent = 0;
        while self.written < self.output.len() && sent < IO_BUDGET {
            let end = self.output.len().min(self.written + IO_BUDGET - sent);
            match self.stream.write(&self.output[self.written..end]) {
                Ok(0) => return false,
                Ok(count) => {
                    self.written += count;
                    sent += count;
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(_) => return false,
            }
        }
        if self.written == self.output.len() {
            self.output.clear();
            self.written = 0;
        }
        // Compact partial output, otherwise already-sent bytes count against the cap.
        else if self.written > 0 {
            self.output.drain(..self.written);
            self.written = 0;
        }
        !(self.eof && self.output.is_empty())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn parse(args: &[&str]) -> Result<Arguments, String> {
        parse_arguments(args.iter().map(OsString::from))
    }
    #[test]
    fn command_line_defaults_and_restrictions() {
        let args = parse(&["run"]).unwrap();
        assert_eq!(args.action, Action::Run);
        assert_eq!(args.config, PathBuf::from("maia.toml"));
        assert_eq!(
            parse(&["-s", "reload"]).unwrap().pid_file,
            PathBuf::from("aeg-maia.pid")
        );
        assert_eq!(
            parse(&["-s", "restart", "-c", "other.toml", "-p", "old.pid"])
                .unwrap()
                .action,
            Action::Restart
        );
        for args in [
            &["run", "-p", "x"][..],
            &["check", "-p", "x"],
            &["run", "check"],
            &["-s", "unknown"],
            &["-c"],
            &["run", "--wat"],
        ] {
            assert!(parse(args).is_err(), "{args:?}");
        }
        assert_eq!(parse(&["--help"]).unwrap().action, Action::Help);
    }
    #[test]
    fn echo_listener_declarations_are_indexed_and_instance_specific() {
        let mut config = Config::default();
        config.process.listen = vec!["127.0.0.1:19001".into(), "127.0.0.1:19002".into()];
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
    fn binary_explicitly_registers_logging_http_and_echo_variable_providers() {
        let registry = registry().unwrap();
        assert_eq!(
            registry
                .modules()
                .iter()
                .map(|module| module.name())
                .collect::<Vec<_>>(),
            ["logging", "http", "echo", "echo_secondary"],
        );
        let mut config = Config::default();
        config.logging.format = "{level} {message} listener={listener}".into();
        config.validate().unwrap();
        let variables = registry.variable_plan(&config).unwrap();
        assert!(variables.contains("listener"));
        assert!(variables.contains("message"));
        for name in [
            "http_host",
            "request_id",
            "uri",
            "request_url",
            "http_method",
            "http_status",
        ] {
            assert!(variables.contains(name), "HTTP must register {name}");
            assert!(variables.resolve(name, &Scope::new()).unwrap().is_none());
        }
        config.logging.format = "{http_host}".into();
        config.validate().unwrap();
        registry.validate(&config).unwrap();
        config.logging.format = "{unregistered_typo}".into();
        // Config only checks grammar. Unknown names are rejected once every
        // provider had an opportunity to register, even though Logging is first.
        config.validate().unwrap();
        let error = registry.validate(&config).unwrap_err();
        assert!(error.contains("unknown variable"), "{error}");
        assert!(error.contains("unregistered_typo"), "{error}");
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
