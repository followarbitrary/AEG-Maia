//! Thin modular runtime. Linux uses a single-threaded master and direct fork.
//! Windows starts the same executable with a private worker bootstrap channel.
#[path = "process/affinity.rs"]
mod affinity;
pub mod cli;
pub mod config;
pub mod containers;
pub mod event;
pub mod ipc;
pub mod logging;
pub mod memory;
pub mod module;
pub mod net;
pub mod peer;
pub mod platform;
#[cfg(target_os = "linux")]
pub mod process;
#[cfg(windows)]
#[path = "process/windows.rs"]
pub mod process;
pub mod timer;
pub mod variables;

use config::{Config, ConfigSource, LoadedConfig};
use ipc::WorkerIdentity;
use module::Registry;
use std::path::Path;

pub fn check(path: impl AsRef<Path>, registry: &Registry) -> Result<Config, String> {
    check_with_variables(path, registry).map(|(config, _)| config)
}

/// Validate and retain the exact immutable variable plan for this configuration.
/// Linux workers inherit this plan. Windows workers repeat registration from
/// the validated configuration. No callbacks travel over IPC.
pub fn check_with_variables(
    path: impl AsRef<Path>,
    registry: &Registry,
) -> Result<(Config, variables::Registry), String> {
    check_with_sources(path.as_ref(), registry).map(|(config, variables, _)| (config, variables))
}

fn check_with_sources(
    path: &Path,
    registry: &Registry,
) -> Result<(Config, variables::Registry, Vec<ConfigSource>), String> {
    let mut sources = Vec::new();
    let loaded = Config::load_with_sources(path, &mut sources)?;
    let (config, variables, _) = validate_loaded(loaded, registry, &mut sources)?;
    Ok((config, variables, sources))
}

fn validate_loaded(
    loaded: LoadedConfig,
    registry: &Registry,
    sources: &mut Vec<ConfigSource>,
) -> Result<(Config, variables::Registry, net::tls::TlsContextManager), String> {
    let LoadedConfig {
        mut config,
        directory,
        ..
    } = loaded;
    // Only the supervisor has the original CPU mask. Never resolve it
    // again from a worker already pinned to one CPU.
    #[cfg(any(target_os = "linux", windows))]
    config
        .process
        .worker_cpu_affinity
        .preflight(config.process.workers)?;
    for module in registry.modules() {
        if let Some(value) = config.modules.get_mut(module.name()) {
            let inputs = module
                .expand_config(value, &directory)
                .map_err(|error| format!("module {:?}: {error}", module.name()))?;
            sources.extend(inputs);
        }
    }
    // Check the complete Init frame, including expanded module values, before
    // check, startup or reload can accept a snapshot that workers cannot read.
    ipc::encode_init(
        &config,
        &WorkerIdentity {
            slot: usize::MAX,
            generation: u64::MAX,
            incarnation: u64::MAX,
        },
    )
    .map_err(|e| format!("configuration snapshot: {e}"))?;
    let (variables, tls) = registry.prepare_contexts(&config, sources)?;
    #[cfg(any(target_os = "linux", windows))]
    process::ownership::layout(&config, registry)?;
    Ok((config, variables, tls))
}

/// Preflight and allocation must use exactly the same native layout and limit.
#[cfg(any(target_os = "linux", windows))]
fn shared_layout(
    config: &Config,
    registry: &Registry,
) -> Result<(usize, Vec<memory::ZoneSpec>), String> {
    use memory::SharedMemory;
    let plan = registry.zone_plan(config)?;
    let layout_error = |error| format!("shared memory layout: {error}");
    // Keep the full base counter capacity, charging only additional locks,
    // padding and payloads against the named-region budget.
    let extra = SharedMemory::minimum_zone_bytes(&plan).map_err(layout_error)?
        - SharedMemory::minimum_zone_bytes(&[]).map_err(layout_error)?;
    let limit = config.memory.region_bytes;
    if extra > limit {
        return Err(format!(
            "shared regions require {extra} bytes, exceeding memory.region_bytes = {limit}"
        ));
    }
    let bytes = config
        .memory
        .shared_bytes
        .checked_add(extra)
        .ok_or("shared memory layout: size overflow")?;
    SharedMemory::validate_zones(bytes, &plan).map_err(layout_error)?;
    Ok((bytes, plan))
}

/// Run the foreground master. Modules must not start threads or acquire locks in
/// registration/configuration callbacks: resources belong in worker `start`.
/// On Windows the executable must re-enter this function with an equivalent registry.
/// The Linux backend verifies the master is single-threaded before every fork.
pub fn run(path: impl AsRef<Path>, registry: Registry) -> Result<(), String> {
    #[cfg(any(target_os = "linux", windows))]
    {
        process::run(path.as_ref(), registry)
    }
    #[cfg(not(any(target_os = "linux", windows)))]
    {
        let _ = (path, registry);
        Err("process backend unavailable: requires Linux or Windows".into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // These tests need the last close of a writer or PID file to release its
    // lock. A fork in another test can otherwise retain an unrelated copy.
    #[cfg(unix)]
    pub(super) fn isolate_lock_test(name: &str) -> bool {
        const CHILD: &str = "AEG_MAIA_LOCK_TEST_CHILD";
        if std::env::var(CHILD).as_deref() == Ok(name) {
            return false;
        }
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", name, "--test-threads=1"])
            .env(CHILD, name)
            .output()
            .unwrap();
        let report = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && report.contains("1 passed"),
            "{name}: {report} {}",
            String::from_utf8_lossy(&output.stderr),
        );
        true
    }

    #[cfg(all(any(target_os = "linux", windows), target_has_atomic = "64"))]
    #[test]
    fn named_regions_preserve_base_counters_and_charge_only_their_layout() {
        struct WithRegion;
        impl module::Module for WithRegion {
            fn name(&self) -> &str {
                "test"
            }
            fn shared_regions(&self, _: &Config) -> Result<Vec<memory::RegionSpec>, String> {
                Ok(vec![memory::RegionSpec {
                    name: "state".into(),
                    bytes: 19,
                }])
            }
        }
        let mut config = Config::default();
        let mut registry = Registry::new();
        config.memory.region_bytes = 0;
        config.memory.shared_bytes = 4096;
        assert_eq!(shared_layout(&config, &registry).unwrap(), (4096, vec![]));
        registry.register(std::sync::Arc::new(WithRegion)).unwrap();
        assert!(
            shared_layout(&config, &registry)
                .unwrap_err()
                .contains("region_bytes")
        );
        config.memory.region_bytes = 4096;
        let (bytes, plan) = shared_layout(&config, &registry).unwrap();
        assert!((4096 + 19..8192).contains(&bytes));
        assert_eq!(plan[0].name, "test::state");
        assert_eq!(
            memory::SharedMemory::create_with_zones(bytes, &plan)
                .unwrap()
                .len(),
            memory::SharedMemory::create(4096).unwrap().len()
        );
        config.memory.region_bytes = bytes - 4096;
        assert!(shared_layout(&config, &registry).is_ok());
        config.memory.region_bytes -= 1;
        assert!(shared_layout(&config, &registry).is_err());
        config.memory.region_bytes = 4096;
        config.memory.shared_bytes = isize::MAX as usize;
        assert!(shared_layout(&config, &registry).is_err());
    }

    #[test]
    fn check_accepts_no_business_modules_without_opening_runtime_resources() {
        struct TestDir(std::path::PathBuf);
        impl Drop for TestDir {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }
        let dir = TestDir(std::env::temp_dir().join(format!(
            "maia-core-check-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
        )));
        std::fs::create_dir(&dir.0).unwrap();
        let path = dir.0.join("maia.toml");
        let mut config = Config::default();
        config.process.pid_file = dir.0.join("must-not-open.pid");
        config.logging.directory = dir.0.join("must-not-create");
        config.logging.outputs.info = vec!["file:nested/runtime.log".into()];
        std::fs::write(&path, toml::to_string(&config).unwrap()).unwrap();

        let registry = Registry::new();
        let (checked, variables) = check_with_variables(&path, &registry).unwrap();
        assert!(registry.modules().is_empty());
        assert!(variables.is_readonly("message"));
        assert!(variables.is_readonly("pid"));
        assert!(!checked.process.pid_file.exists());
        assert!(!checked.logging.directory.exists());

        config.logging.format = "{business_variable_not_registered}".into();
        std::fs::write(&path, toml::to_string(&config).unwrap()).unwrap();
        let error = check(&path, &registry).unwrap_err();
        assert!(
            error.contains("business_variable_not_registered"),
            "{error}"
        );
        assert!(!config.process.pid_file.exists());
        assert!(!config.logging.directory.exists());
    }
}
