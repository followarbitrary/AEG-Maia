//! Command-line entry point and a deliberately small, nonblocking demo module.
use aeg_maia::module::{Module, Registry, WorkerContext};
use serde::Deserialize;
use std::env;
use std::ffi::OsString;
use std::io::{self, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::Ordering;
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
    // No worker resources or threads exist in the master. start initializes state after fork.
    registry.register(Arc::new(Echo::new()))?;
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

// This module is intentionally binary-only: the runtime library contains no
// application protocol. Each response is one line followed by the request bytes.
const MAX_PENDING_BYTES: usize = 256 * 1024;
const IO_BUDGET: usize = 64 * 1024;

#[derive(Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct EchoSettings {
    max_connections: usize,
    max_line_bytes: usize,
    startup_delay_ms: u64,
}

impl Default for EchoSettings {
    fn default() -> Self {
        Self {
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
        if !(1..=65_536).contains(&settings.max_connections) {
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
    state: Mutex<Option<EchoState>>,
}
struct EchoState {
    settings: EchoSettings,
    listeners: Vec<TcpListener>,
    accepting: bool,
    connections: Vec<Connection>,
}
struct Connection {
    stream: TcpStream,
    input: Vec<u8>,
    output: Vec<u8>,
    written: usize,
    eof: bool,
}

impl Echo {
    fn new() -> Self {
        Self {
            state: Mutex::new(None),
        }
    }
}

impl Module for Echo {
    fn name(&self) -> &str {
        "echo"
    }
    fn validate(&self, value: Option<&toml::Value>) -> Result<(), String> {
        EchoSettings::parse(value).map(|_| ())
    }
    fn start(&self, ctx: &WorkerContext) -> Result<(), String> {
        let settings = EchoSettings::parse(ctx.config.modules.get("echo"))?;
        // Optional demo startup work; never delay master-side configuration validation.
        if settings.startup_delay_ms != 0 {
            std::thread::sleep(std::time::Duration::from_millis(settings.startup_delay_ms));
        }
        let listeners = ctx
            .listeners
            .iter()
            .map(|listener| {
                let listener = listener.try_clone().map_err(|e| e.to_string())?;
                listener.set_nonblocking(true).map_err(|e| e.to_string())?;
                Ok(listener)
            })
            .collect::<Result<Vec<_>, String>>()?;
        *self.state.lock().map_err(|_| "echo state poisoned")? = Some(EchoState {
            settings,
            listeners,
            accepting: true,
            connections: Vec::new(),
        });
        Ok(())
    }
    fn tick(&self, ctx: &WorkerContext) -> Result<(), String> {
        let mut state = self.state.lock().map_err(|_| "echo state poisoned")?;
        let state = state.as_mut().ok_or("echo has not started")?;
        if state.accepting && ctx.accepting.load(Ordering::Acquire) {
            for listener in &state.listeners {
                for _ in 0..32 {
                    if state.connections.len() >= state.settings.max_connections {
                        break;
                    }
                    match listener.accept() {
                        Ok((stream, _)) => {
                            stream.set_nonblocking(true).map_err(|e| e.to_string())?;
                            let _ = stream.set_nodelay(true);
                            state.connections.push(Connection {
                                stream,
                                input: Vec::new(),
                                output: Vec::new(),
                                written: 0,
                                eof: false,
                            });
                        }
                        Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                        Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                        Err(error) => return Err(format!("echo accept: {error}")),
                    }
                }
            }
        }
        let mut scratch = ctx.pool.acquire(8192);
        let max_line_bytes = state.settings.max_line_bytes;
        state
            .connections
            .retain_mut(|connection| connection.tick(ctx, &mut scratch, max_line_bytes));
        Ok(())
    }
    fn quiesce(&self, _ctx: &WorkerContext) {
        if let Ok(mut state) = self.state.lock() {
            if let Some(state) = state.as_mut() {
                state.accepting = false;
                state.listeners.clear();
            }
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
    fn stop(&self, _ctx: &WorkerContext) {
        if let Ok(mut state) = self.state.lock() {
            *state = None;
        }
    }
}

impl Connection {
    fn tick(&mut self, ctx: &WorkerContext, scratch: &mut [u8], max_line_bytes: usize) -> bool {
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
                        let prefix = format!(
                            "generation={} slot={} pid={} shared={} peers={} request=",
                            ctx.generation,
                            ctx.slot,
                            std::process::id(),
                            shared,
                            ctx.peers.peers().len()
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
