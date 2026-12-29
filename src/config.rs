//! Strict TOML configuration and validation, performed before workers are started.

mod include;
mod worker;
pub use crate::affinity::WorkerCpuAffinity;
pub use worker::{WorkerCredentials, WorkerLimits};

use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{File, OpenOptions};
use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

/// Longest accepted finite timeout (24 hours), in milliseconds.
pub const MAX_TIMEOUT_MS: u64 = 24 * 60 * 60 * 1_000;
/// Minimum configured size for the persistent shared mapping.
pub const MIN_SHARED_BYTES: usize = 4 * 1_024;
/// Number of ready events a worker can fetch per network poll by default.
pub const DEFAULT_NETWORK_EVENT_BATCH: usize = 512;
/// Bound the event buffer allocated by each worker.
pub const MAX_NETWORK_EVENT_BATCH: usize = 65_536;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub process: ProcessConfig,
    pub memory: MemoryConfig,
    pub timer: TimerConfig,
    pub logging: crate::logging::LogConfig,
    pub modules: BTreeMap<String, toml::Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct TimerConfig {
    /// Master/Worker process-local queue implementation; changing it requires a master restart.
    pub backend: crate::timer::TimerBackend,
}

impl Default for TimerConfig {
    fn default() -> Self {
        Self {
            backend: crate::timer::TimerBackend::Wheel,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ProcessConfig {
    pub workers: usize,
    /// Per-generation CPU assignment, empty by default.
    pub worker_cpu_affinity: WorkerCpuAffinity,
    /// Explicit non-root Linux worker credentials. The master keeps its identity.
    pub worker_identity: Option<WorkerCredentials>,
    /// Linux worker soft and hard limits. Omitted resources are inherited.
    pub worker_limits: WorkerLimits,
    /// Upper bound on ready events per worker network poll.
    pub network_event_batch: usize,
    /// Compatibility defaults consumed by the demo module when declaring listeners.
    /// The core binds only module-registered ListenerSpec addresses; [] is allowed.
    pub listen: Vec<String>,
    pub pid_file: PathBuf,
    pub startup_timeout_ms: u64,
    /// Zero means that graceful draining has no time limit.
    pub drain_timeout_ms: u64,
    pub kill_timeout_ms: u64,
    pub max_draining_generations: usize,
    pub draining_overflow: DrainingOverflow,
    pub restart: RestartConfig,
}

impl Default for ProcessConfig {
    fn default() -> Self {
        Self {
            workers: 2,
            worker_cpu_affinity: WorkerCpuAffinity::default(),
            worker_identity: None,
            worker_limits: WorkerLimits::default(),
            network_event_batch: DEFAULT_NETWORK_EVENT_BATCH,
            listen: vec!["127.0.0.1:8080".into()],
            pid_file: PathBuf::from("aeg-maia.pid"),
            startup_timeout_ms: 5_000,
            drain_timeout_ms: 0,
            kill_timeout_ms: 5_000,
            max_draining_generations: 2,
            draining_overflow: DrainingOverflow::Reject,
            restart: RestartConfig::default(),
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DrainingOverflow {
    #[default]
    Reject,
    TerminateOldest,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RestartConfig {
    /// Zero disables automatic restarts.
    pub max_retries: u32,
    pub window_ms: u64,
    /// Zero permits an immediate retry.
    pub backoff_ms: u64,
    pub max_backoff_ms: u64,
}

impl Default for RestartConfig {
    fn default() -> Self {
        Self {
            max_retries: 5,
            window_ms: 60_000,
            backoff_ms: 100,
            max_backoff_ms: 5_000,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct MemoryConfig {
    pub pool_max_cached_bytes: usize,
    pub pool_idle_ms: u64,
    pub shared_bytes: usize,
    /// Extra space for all named regions, including locks and alignment.
    /// Only the declared layout is allocated, once for the master's lifetime.
    #[serde(alias = "generation_shared_bytes")]
    pub region_bytes: usize,
}

impl Default for MemoryConfig {
    fn default() -> Self {
        Self {
            pool_max_cached_bytes: 8 * 1_024 * 1_024,
            pool_idle_ms: 30_000,
            shared_bytes: 1_024 * 1_024,
            region_bytes: 1_024 * 1_024,
        }
    }
}

/// Validate the spelling before absolute() or file_name() can silently
/// remove a trailing "/." or resolve a drive-relative Windows path.
pub(crate) fn input_file_name<'a>(
    path: &'a Path,
    kind: &str,
) -> Result<&'a std::ffi::OsStr, String> {
    #[cfg(windows)]
    crate::platform::windows::validate_file_path(path, kind)?;
    path.file_name()
        .filter(|name| {
            path.as_os_str()
                .as_encoded_bytes()
                .ends_with(name.as_encoded_bytes())
        })
        .ok_or_else(|| format!("invalid {kind} file name {path:?}"))
}

/// Identity of the file actually read by the master. Keeping the identity
/// instead of the open handle avoids retaining one descriptor per include.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConfigSource {
    #[cfg(unix)]
    pub(crate) id: (u64, u64),
    #[cfg(windows)]
    pub(crate) id: crate::platform::windows::FileId,
}

impl ConfigSource {
    /// Open a regular configuration input. Read the returned file directly
    /// and return its identity from the module's expansion hook.
    pub fn open(path: &Path) -> io::Result<(File, Self)> {
        #[cfg(windows)]
        crate::platform::windows::validate_file_path(path, "configuration")
            .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?;
        let mut options = OpenOptions::new();
        options.read(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            // A FIFO substituted for the path must not block the supervisor.
            options.custom_flags(libc::O_NONBLOCK | libc::O_NOCTTY);
        }
        let file = options.open(path)?;
        let metadata = file.metadata()?;
        if !metadata.is_file() {
            return Err(io::Error::other(
                "configuration input must be a regular file",
            ));
        }
        #[cfg(unix)]
        let id = {
            use std::os::unix::fs::MetadataExt;
            (metadata.dev(), metadata.ino())
        };
        #[cfg(windows)]
        let id = crate::platform::windows::file_id(&file)?;
        Ok((
            file,
            Self {
                #[cfg(any(unix, windows))]
                id,
            },
        ))
    }
}

pub(crate) type ConfigFingerprint = [u8; 32];

/// The entry directory and fingerprint are private to the master. Neither
/// belongs in the worker's serialized configuration.
pub(crate) struct LoadedConfig {
    pub config: Config,
    pub directory: PathBuf,
    #[cfg_attr(not(any(target_os = "linux", windows, test)), allow(dead_code))]
    pub fingerprint: ConfigFingerprint,
}

impl Config {
    /// Expand TOML includes and validate the core settings. Relative PID paths
    /// are intentionally left relative to the master's startup working directory.
    pub fn load(path: impl AsRef<Path>) -> Result<Self, String> {
        Self::load_with_sources(path.as_ref(), &mut Vec::new()).map(|loaded| loaded.config)
    }

    /// Retain opened identities even on failure. Reload diagnostics must not
    /// be written through a log handle that now aliases an input.
    pub(crate) fn load_with_sources(
        path: &Path,
        sources: &mut Vec<ConfigSource>,
    ) -> Result<LoadedConfig, String> {
        sources.clear();
        let mut loaded = include::load(path, sources)?;
        loaded
            .config
            .validate()
            .map_err(|error| format!("invalid configuration {}: {error}", path.display()))?;
        // Canonical keys ensure equivalent IPv6 spellings reuse the same listener.
        for address in &mut loaded.config.process.listen {
            *address = address
                .parse::<SocketAddr>()
                .expect("validated socket address")
                .to_string();
        }
        Ok(loaded)
    }

    pub fn validate(&self) -> Result<(), String> {
        self.logging
            .validate()
            .map_err(|error| format!("logging: {error}"))?;
        for outputs in [
            &self.logging.outputs.trace,
            &self.logging.outputs.debug,
            &self.logging.outputs.info,
            &self.logging.outputs.warn,
            &self.logging.outputs.error,
        ] {
            for output in outputs {
                if output.strip_prefix("file:").is_some_and(|path| {
                    self.logging
                        .resolve_file_path(Path::new(path))
                        .components()
                        .filter(|part| *part != std::path::Component::CurDir)
                        .eq(self
                            .process
                            .pid_file
                            .components()
                            .filter(|part| *part != std::path::Component::CurDir))
                }) {
                    return Err("logging file must not be the process.pid_file".into());
                }
            }
        }
        fn finite(value: &toml::Value) -> bool {
            match value {
                toml::Value::Float(f) => f.is_finite(),
                toml::Value::Array(values) => values.iter().all(finite),
                toml::Value::Table(values) => values.values().all(finite),
                _ => true,
            }
        }
        if !self.modules.values().all(finite) {
            return Err(
                "module configuration floats must be finite for binary configuration snapshots"
                    .into(),
            );
        }
        let process = &self.process;
        if !(1..=256).contains(&process.workers) {
            return Err("process.workers must be between 1 and 256".into());
        }
        process.worker_cpu_affinity.validate(process.workers)?;
        process.validate_worker_policy()?;
        if !(1..=MAX_NETWORK_EVENT_BATCH).contains(&process.network_event_batch) {
            return Err(format!(
                "process.network_event_batch must be between 1 and {MAX_NETWORK_EVENT_BATCH}"
            ));
        }
        let mut addresses = BTreeSet::new();
        for address in &process.listen {
            let parsed: SocketAddr = address.parse().map_err(|error| {
                format!(
                    "process.listen contains invalid numeric socket address {address:?}: {error}"
                )
            })?;
            if parsed.port() == 0 {
                return Err(format!(
                    "process.listen address {address:?} must have a nonzero port"
                ));
            }
            if !addresses.insert(parsed) {
                return Err(format!(
                    "process.listen contains duplicate address {address:?}"
                ));
            }
        }
        #[cfg(windows)]
        crate::platform::windows::validate_file_path(&process.pid_file, "process.pid_file")?;
        if process.pid_file.as_os_str().is_empty() || process.pid_file.file_name().is_none() {
            return Err("process.pid_file must name a file".into());
        }
        if process
            .pid_file
            .as_os_str()
            .to_string_lossy()
            .contains('\0')
        {
            return Err("process.pid_file must not contain NUL bytes".into());
        }
        timeout(
            "process.startup_timeout_ms",
            process.startup_timeout_ms,
            false,
        )?;
        timeout("process.drain_timeout_ms", process.drain_timeout_ms, true)?;
        timeout("process.kill_timeout_ms", process.kill_timeout_ms, false)?;
        if !(1..=256).contains(&process.max_draining_generations) {
            return Err("process.max_draining_generations must be between 1 and 256".into());
        }
        timeout(
            "process.restart.window_ms",
            process.restart.window_ms,
            false,
        )?;
        timeout(
            "process.restart.backoff_ms",
            process.restart.backoff_ms,
            true,
        )?;
        timeout(
            "process.restart.max_backoff_ms",
            process.restart.max_backoff_ms,
            true,
        )?;
        if process.restart.backoff_ms > process.restart.max_backoff_ms {
            return Err("process.restart.backoff_ms must not exceed max_backoff_ms".into());
        }
        if self.memory.pool_max_cached_bytes == 0
            || self.memory.pool_max_cached_bytes > isize::MAX as usize
        {
            return Err("memory.pool_max_cached_bytes must be between 1 and isize::MAX".into());
        }
        timeout("memory.pool_idle_ms", self.memory.pool_idle_ms, false)?;
        if !(MIN_SHARED_BYTES..=isize::MAX as usize).contains(&self.memory.shared_bytes) {
            return Err(format!(
                "memory.shared_bytes must be between {MIN_SHARED_BYTES} and isize::MAX"
            ));
        }
        if self.memory.region_bytes > isize::MAX as usize {
            return Err("memory.region_bytes must be between 0 and isize::MAX".into());
        }
        Ok(())
    }
}

fn timeout(name: &str, value: u64, allow_zero: bool) -> Result<(), String> {
    if (!allow_zero && value == 0) || value > MAX_TIMEOUT_MS {
        let min = u64::from(!allow_zero);
        return Err(format!(
            "{name} must be between {min} and {MAX_TIMEOUT_MS} milliseconds"
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ipc::{ControlMessage, InitFrame, Packet, WorkerIdentity};

    fn worker_snapshot(config: &Config) -> Config {
        let frame = ControlMessage::Init(InitFrame {
            config: Box::new(config.clone()),
            worker: WorkerIdentity {
                slot: 0,
                generation: 1,
                incarnation: 1,
            },
        });
        match ControlMessage::decode(&frame.encode().unwrap()).unwrap() {
            ControlMessage::Init(frame) => *frame.config,
            _ => panic!("Init frame changed kind"),
        }
    }

    #[test]
    fn logging_configuration_survives_toml_and_worker_snapshots() {
        let config: Config = toml::from_str(
            r#"
[logging]
format = "{level:>5}|{pid}|{target}|{message}|{http_host}|{request_id}|{uri}|{request_url}"
directory = "custom-logs"
worker_queue_records = 32768
worker_queue_wait_ms = 50
[logging.outputs]
trace = []
debug = ["/dev/null"]
info = ["file:app.log"]
warn = ["console", "file:warn.log"]
error = ["console"]
[logging.rotation]
max_bytes = 1048576
interval_secs = 3600
daily = true
daily_at = "03:14:15"
cron = "*/10 8-18/2 * * 1,3,5"
keep = 7
compress = true
"#,
        )
        .unwrap();
        config.validate().unwrap();
        let from_binary = worker_snapshot(&config);
        let from_toml: Config = toml::from_str(&toml::to_string(&config).unwrap()).unwrap();
        for snapshot in [from_binary, from_toml] {
            snapshot.validate().unwrap();
            assert_eq!(snapshot.logging.format, config.logging.format);
            assert_eq!(
                toml::to_string(&snapshot.logging).unwrap(),
                toml::to_string(&config.logging).unwrap()
            );
            assert_eq!(snapshot.logging.directory, PathBuf::from("custom-logs"));
            assert_eq!(snapshot.logging.outputs.warn, ["console", "file:warn.log"]);
            assert_eq!(snapshot.logging.outputs.info, ["file:app.log"]);
            assert!(snapshot.logging.outputs.trace.is_empty());
        }
    }

    #[test]
    fn worker_log_queue_has_a_bounded_capacity() {
        for records in [0, 1, 32768, 65536, 65537] {
            let config: Config =
                toml::from_str(&format!("[logging]\nworker_queue_records = {records}")).unwrap();
            assert_eq!(config.validate().is_ok(), (1..=65536).contains(&records));
        }
    }

    #[test]
    fn worker_log_queue_wait_is_optional_and_bounded() {
        for ms in [0, 1, 1000, 1001] {
            let config: Config =
                toml::from_str(&format!("[logging]\nworker_queue_wait_ms = {ms}")).unwrap();
            assert_eq!(config.validate().is_ok(), ms <= 1000);
        }
    }

    #[test]
    fn daily_rotation_is_optional_and_can_be_the_only_trigger() {
        let defaults = Config::default().logging.rotation;
        assert!(!defaults.enabled());
        let disabled: Config = toml::from_str("[logging.rotation]\ndaily = false").unwrap();
        assert_eq!(disabled.logging.rotation, defaults);
        for extra in [
            "",
            "keep = 3\ncompress = true",
            "max_bytes = 1",
            "interval_secs = 1",
        ] {
            let config: Config =
                toml::from_str(&format!("[logging.rotation]\ndaily = true\n{extra}")).unwrap();
            config.validate().unwrap();
            assert!(config.logging.rotation.enabled());
            assert_eq!(
                worker_snapshot(&config).logging.rotation,
                config.logging.rotation
            );
        }
        assert!(toml::from_str::<Config>("[logging.rotation]\ndaily = 1").is_err());
    }

    #[test]
    fn daily_at_and_cron_can_trigger_rotation_independently_or_together() {
        for fields in [
            "daily_at = '00:00'",
            "daily_at = '23:59:59'",
            "daily = true\ndaily_at = '03:04'",
            "cron = '*/15 * * * *'",
            "cron = '0 0 * * MON'",
            "daily_at = '18:30:01'\ncron = '0,30 8-18/2 * * 1-5'",
        ] {
            let config: Config = toml::from_str(&format!(
                "[logging.rotation]\n{fields}\nkeep = 3\ncompress = true"
            ))
            .unwrap();
            config.validate().unwrap();
            assert!(config.logging.rotation.enabled());
            assert_eq!(
                worker_snapshot(&config).logging.rotation,
                config.logging.rotation
            );
        }
    }

    #[test]
    fn invalid_rotation_schedules_are_rejected_even_with_another_trigger() {
        for field in [
            "daily_at = ''",
            "daily_at = '1:02'",
            "daily_at = '24:00'",
            "daily_at = '12:60'",
            "daily_at = '12:00:60'",
            "cron = ''",
            "cron = '* * * *'",
            "cron = '0 0 0 * * *'",
            "cron = '*/0 * * * *'",
            "cron = '60 0 * * *'",
            "cron = '0 0 * * XYZ'",
            "cron = '0 0 31 2 *'",
        ] {
            let config: Config =
                toml::from_str(&format!("[logging.rotation]\ndaily = true\n{field}")).unwrap();
            assert!(config.validate().is_err(), "accepted {field}");
        }
        for field in ["daily_at = 12:34:56", "cron = true"] {
            assert!(toml::from_str::<Config>(&format!("[logging.rotation]\n{field}")).is_err());
        }
    }

    #[test]
    fn rotation_requires_a_trigger_and_positive_limits() {
        for fields in [
            "max_bytes = 0",
            "interval_secs = 0",
            "compress = true",
            "keep = 3",
            "max_bytes = 10\nkeep = 0",
            "daily = false\nkeep = 3",
            "daily = false\ncompress = true",
            "daily = true\nkeep = 0",
            "daily = true\ninterval_secs = 0",
            "daily = true\nmax_bytes = 0",
        ] {
            let config: Config = toml::from_str(&format!("[logging.rotation]\n{fields}")).unwrap();
            assert!(
                config.validate().unwrap_err().contains("logging"),
                "{fields}"
            );
        }
    }

    #[test]
    fn invalid_logging_is_rejected_by_the_top_level_validator() {
        for text in [
            "[logging]\nformat = \"{bad-name}\"",
            "[logging.outputs]\ninfo = [\"network\"]",
            "[logging.outputs]\ninfo = [\"file:\"]",
        ] {
            let config: Config = toml::from_str(text).unwrap();
            assert!(config.validate().unwrap_err().contains("logging"));
        }
        for path in ["aeg-maia.pid", "./aeg-maia.pid"] {
            let mut config = Config::default();
            config.logging.directory = PathBuf::from(".");
            config.logging.outputs.info = vec![format!("file:{path}")];
            assert!(config.validate().unwrap_err().contains("pid_file"));
        }
        assert!(toml::from_str::<Config>("[logging]\nunknown = true").is_err());
        assert!(toml::from_str::<Config>("[logging.outputs]\nwarning = [\"console\"]").is_err());
    }

    #[test]
    fn log_template_static_validation_defers_variable_registration() {
        let config: Config = toml::from_str(r#"
[logging]
format = "{timestamp} [{level:<5}] [{target}] {message} {http_host} {request_id} {uri} {request_url}"
"#).unwrap();
        config.validate().unwrap();
        for invalid in ["{bad-name}", "{9request_id}", "{http.host}"] {
            let mut config = config.clone();
            config.logging.format = invalid.into();
            assert!(config.validate().unwrap_err().contains("logging"));
        }
    }

    #[test]
    fn logging_pid_protection_uses_resolved_file_destinations() {
        let mut config = Config::default();
        config.logging.outputs.info = vec!["file:aeg-maia.pid".into()];
        // A matching basename in the default log directory is not the CWD PID file.
        config.validate().unwrap();
        config.process.pid_file = config.logging.directory.join("aeg-maia.pid");
        assert!(config.validate().unwrap_err().contains("pid_file"));

        config.logging.directory = PathBuf::from("state/logs");
        config.process.pid_file = PathBuf::from("state/logs/aeg-maia.pid");
        assert!(config.validate().unwrap_err().contains("pid_file"));

        let absolute_pid = std::env::current_dir().unwrap().join("aeg-maia.pid");
        config.process.pid_file = absolute_pid.clone();
        config.logging.outputs.info = vec![format!("file:{}", absolute_pid.display())];
        // Absolute file paths take precedence over the configured log directory.
        assert!(config.validate().unwrap_err().contains("pid_file"));
    }

    #[test]
    fn defaults_are_valid_and_match_empty_toml() {
        let config: Config = toml::from_str("").unwrap();
        config.validate().unwrap();
        assert_eq!(config.timer.backend, crate::timer::TimerBackend::Wheel);
        assert_eq!(Config::default().timer.backend, config.timer.backend);
        let empty_timer: Config = toml::from_str("[timer]\n").unwrap();
        assert_eq!(empty_timer.timer.backend, config.timer.backend);
        assert_eq!(config.process.workers, 2);
        assert_eq!(config.process.network_event_batch, 512);
        assert_eq!(config.logging.directory, std::env::temp_dir().join("maia"));
        assert_eq!(config.process.listen, ["127.0.0.1:8080"]);
        assert_eq!(config.process.pid_file, PathBuf::from("aeg-maia.pid"));
        assert_eq!(config.process.startup_timeout_ms, 5_000);
        assert_eq!(config.process.drain_timeout_ms, 0);
        assert_eq!(config.process.kill_timeout_ms, 5_000);
        assert_eq!(config.process.max_draining_generations, 2);
        assert_eq!(config.process.draining_overflow, DrainingOverflow::Reject);
        assert_eq!(config.process.restart.max_retries, 5);
        assert_eq!(config.process.restart.window_ms, 60_000);
        assert_eq!(config.process.restart.backoff_ms, 100);
        assert_eq!(config.process.restart.max_backoff_ms, 5_000);
        assert_eq!(config.memory.pool_max_cached_bytes, 8 * 1_024 * 1_024);
        assert_eq!(config.memory.pool_idle_ms, 30_000);
        assert_eq!(config.memory.shared_bytes, 1_024 * 1_024);
        assert_eq!(config.memory.region_bytes, 1_024 * 1_024);
        assert!(config.modules.is_empty());
    }

    #[test]
    fn network_event_batch_is_bounded_and_reaches_the_worker() {
        let omitted: Config = toml::from_str("[process]\nworkers = 1").unwrap();
        assert_eq!(omitted.process.network_event_batch, 512);
        for size in [1, 37, 512, MAX_NETWORK_EVENT_BATCH] {
            let config: Config =
                toml::from_str(&format!("[process]\nnetwork_event_batch = {size}")).unwrap();
            config.validate().unwrap();
            assert_eq!(worker_snapshot(&config).process.network_event_batch, size);
        }
        for size in [0, MAX_NETWORK_EVENT_BATCH + 1] {
            let config: Config =
                toml::from_str(&format!("[process]\nnetwork_event_batch = {size}")).unwrap();
            assert!(
                config
                    .validate()
                    .unwrap_err()
                    .contains("process.network_event_batch")
            );
        }
    }

    #[test]
    fn legacy_region_budget_deserializes_to_the_single_shared_plan() {
        let config: Config = toml::from_str("[memory]\ngeneration_shared_bytes = 4096").unwrap();
        assert_eq!(config.memory.region_bytes, 4096);
        assert!(
            toml::to_string(&config)
                .unwrap()
                .contains("region_bytes = 4096")
        );
    }

    #[test]
    fn timer_configuration_survives_toml_and_worker_snapshots() {
        use crate::timer::TimerBackend;

        for (name, backend) in [
            ("wheel", TimerBackend::Wheel),
            ("rbtree", TimerBackend::RbTree),
        ] {
            let config: Config =
                toml::from_str(&format!("[timer]\nbackend = \"{name}\"\n")).unwrap();
            config.validate().unwrap();
            assert_eq!(config.timer.backend, backend);
            let encoded = toml::to_string(&config).unwrap();
            let serialized: toml::Value = toml::from_str(&encoded).unwrap();
            assert_eq!(serialized["timer"]["backend"].as_str(), Some(name));
            let from_toml: Config = toml::from_str(&encoded).unwrap();
            for snapshot in [worker_snapshot(&config), from_toml] {
                snapshot.validate().unwrap();
                assert_eq!(snapshot.timer.backend, backend);
            }
        }
    }

    #[test]
    fn invalid_timer_backends_and_unknown_fields_are_rejected() {
        for text in [
            "[timer]\nbackend = \"heap\"",
            "[timer]\nbackend = \"Wheel\"",
            "[timer]\nbackend = \"rb_tree\"",
            "[timer]\nbackend = \"\"",
            "[timer]\nbackend = 0",
            "[timer]\nbackend = true",
            "[timer]\nbackend = []",
            "[timer]\nbackend = { wheel = {} }",
            "[timer]\nbackend = { rbtree = {} }",
            "[timer]\nunknown = true",
            "[timer]\nbackend = \"wheel\"\nunknown = true",
            "[timer]\nbackend = \"rbtree\"\nunknown = true",
        ] {
            assert!(toml::from_str::<Config>(text).is_err(), "accepted {text}");
        }
    }

    #[test]
    fn unified_example_selects_wheel_and_survives_worker_snapshots() {
        let root = std::env::var_os("AEG_MAIA_TEST_ROOT")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from(env!("CARGO_MANIFEST_DIR")));
        let config = Config::load(root.join("examples/maia.toml")).unwrap();
        assert_eq!(config.timer.backend, crate::timer::TimerBackend::Wheel);
        assert!(config.process.listen.is_empty());
        assert_eq!(config.modules.len(), 1);
        assert!(config.modules.contains_key("http"));
        let snapshot = worker_snapshot(&config);
        assert!(snapshot.logging.rotation.daily);
        assert!(snapshot.logging.rotation.compress);
        assert_eq!(snapshot.logging.rotation.max_bytes, None);
        assert_eq!(snapshot.logging.rotation.interval_secs, None);
        assert_eq!(snapshot.timer.backend, config.timer.backend);
        assert_eq!(snapshot.modules, config.modules);
    }

    #[test]
    fn nested_defaults_and_modules_round_trip() {
        let config: Config = toml::from_str(
            "[process]\nworkers = 3\ndraining_overflow = \"terminate_oldest\"\n\
             [modules.demo]\nmessage = \"hello\"\n",
        )
        .unwrap();
        assert_eq!(config.process.workers, 3);
        assert_eq!(config.process.restart.window_ms, 60_000);
        assert_eq!(
            config.process.draining_overflow,
            DrainingOverflow::TerminateOldest
        );
        assert_eq!(config.modules["demo"]["message"].as_str(), Some("hello"));
        let encoded = toml::to_string(&config).unwrap();
        let decoded: Config = toml::from_str(&encoded).unwrap();
        decoded.validate().unwrap();
        assert_eq!(decoded.modules, config.modules);
    }

    #[test]
    fn binary_snapshot_preserves_module_types_and_rejects_nonfinite_floats() {
        let config: Config = toml::from_str(
            "[modules.demo]\ndate = 2026-12-11T12:00:00Z\nratio = 1.25\nitems = [1, 2]\n"
                .replace("\\n", "\n")
                .as_str(),
        )
        .unwrap();
        let decoded = worker_snapshot(&config);
        assert_eq!(decoded.modules, config.modules);
        for value in ["nan", "inf", "-inf"] {
            let config: Config =
                toml::from_str(&format!("[modules.demo]\nvalue = {value}\n").replace("\\n", "\n"))
                    .unwrap();
            assert!(config.validate().unwrap_err().contains("finite"));
        }
    }

    #[test]
    fn unknown_fields_and_wrong_types_are_rejected() {
        for text in [
            "unknown = true",
            "[process]\nworker = 2",
            "[process.restart]\nwindows_ms = 2",
            "[memory]\nshared_byte = 4096",
            "[process]\nworkers = -1",
            "[process]\nnetwork_event_batch = -1",
            "[process]\nnetwork_event_batch = \"512\"",
            "[process]\ndraining_overflow = \"terminate-oldest\"",
        ] {
            assert!(toml::from_str::<Config>(text).is_err(), "accepted {text}");
        }
    }

    #[test]
    fn invalid_numeric_limits_are_rejected() {
        let cases: &[fn(&mut Config)] = &[
            |c| c.process.workers = 0,
            |c| c.process.workers = 257,
            |c| c.process.startup_timeout_ms = 0,
            |c| c.process.startup_timeout_ms = MAX_TIMEOUT_MS + 1,
            |c| c.process.drain_timeout_ms = u64::MAX,
            |c| c.process.kill_timeout_ms = 0,
            |c| c.process.max_draining_generations = 0,
            |c| c.process.max_draining_generations = 257,
            |c| c.process.restart.window_ms = 0,
            |c| c.process.restart.window_ms = u64::MAX,
            |c| c.process.restart.backoff_ms = 5_001,
            |c| c.process.restart.max_backoff_ms = u64::MAX,
            |c| c.memory.pool_max_cached_bytes = 0,
            |c| c.memory.pool_max_cached_bytes = usize::MAX,
            |c| c.memory.pool_idle_ms = 0,
            |c| c.memory.pool_idle_ms = u64::MAX,
            |c| c.memory.shared_bytes = MIN_SHARED_BYTES - 1,
            |c| c.memory.shared_bytes = usize::MAX,
            |c| c.memory.region_bytes = usize::MAX,
        ];
        for (index, change) in cases.iter().enumerate() {
            let mut config = Config::default();
            change(&mut config);
            assert!(config.validate().is_err(), "accepted invalid case {index}");
        }
    }

    #[test]
    fn boundary_values_and_disabled_restarts_are_valid() {
        let mut config = Config::default();
        config.process.workers = 256;
        config.process.max_draining_generations = 256;
        config.process.startup_timeout_ms = MAX_TIMEOUT_MS;
        config.process.restart.max_retries = 0;
        config.process.restart.backoff_ms = 0;
        config.process.restart.max_backoff_ms = 0;
        config.memory.shared_bytes = MIN_SHARED_BYTES;
        config.memory.region_bytes = 0;
        config.process.listen = vec!["[::1]:8080".into()];
        config.validate().unwrap();
    }

    #[test]
    fn invalid_listeners_and_pid_paths_are_rejected() {
        let mut no_network = Config::default();
        no_network.process.listen.clear();
        no_network.validate().unwrap();
        for listen in [
            vec!["localhost:8080".into()],
            vec!["127.0.0.1".into()],
            vec!["127.0.0.1:0".into()],
            vec!["127.0.0.1:65536".into()],
            vec!["127.0.0.1:8080".into(), "127.0.0.1:8080".into()],
            vec!["[::1]:8080".into(), "[0:0:0:0:0:0:0:1]:8080".into()],
        ] {
            let mut config = Config::default();
            config.process.listen = listen;
            assert!(config.validate().is_err());
        }
        let mut config = Config::default();
        config.process.pid_file = PathBuf::new();
        assert!(config.validate().is_err());
        config.process.pid_file = PathBuf::from("bad\0pid");
        assert!(config.validate().is_err());
        #[cfg(windows)]
        for invalid in [
            r"C:maia.pid",
            r"\rooted.pid",
            "file:maia.pid",
            r"\\.\pipe\maia",
            r"\\?\pipe\maia",
            r"\\?\GLOBALROOT\Device\NamedPipe\maia",
            r"\\localhost\PIPE\maia",
            r"\\?\UNC\localhost\pipe\maia",
            "NUL.pid",
            "aux",
            "lpt1.pid",
        ] {
            config.process.pid_file = PathBuf::from(invalid);
            assert!(
                config.validate().unwrap_err().contains("pid_file"),
                "{invalid}"
            );
        }
    }

    #[test]
    fn load_validates_and_preserves_relative_pid_path() {
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "aeg-maia-config-{}-{unique}.toml",
            std::process::id()
        ));
        std::fs::write(&path, "[process]\npid_file = \"run/maia.pid\"\n").unwrap();
        let result = Config::load(&path);
        std::fs::remove_file(&path).unwrap();
        assert_eq!(
            result.unwrap().process.pid_file,
            PathBuf::from("run/maia.pid")
        );
        std::fs::write(&path, "[process]\nworkers = 0\n").unwrap();
        let error = Config::load(&path).unwrap_err();
        std::fs::remove_file(&path).unwrap();
        assert!(error.contains("process.workers"));
        assert!(
            Config::load(&path)
                .unwrap_err()
                .contains("read configuration")
        );
    }
}
