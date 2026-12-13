//! Thin modular runtime. Linux uses a single-threaded master and direct fork.
//! Windows process/IPC backend is intentionally not implemented yet.
pub mod cli;
pub mod config;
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
pub mod timer;
pub mod variables;

use config::Config;
use module::Registry;
use std::path::Path;

pub fn check(path: impl AsRef<Path>, registry: &Registry) -> Result<Config, String> {
    check_with_variables(path, registry).map(|(config, _)| config)
}

/// Validate and retain the exact immutable variable plan for this configuration.
/// Registration runs once in the master; workers inherit this snapshot, never callbacks over IPC.
pub fn check_with_variables(
    path: impl AsRef<Path>,
    registry: &Registry,
) -> Result<(Config, variables::Registry), String> {
    let config = Config::load(path)?;
    let variables = registry.validate_with_variables(&config)?;
    #[cfg(target_os = "linux")]
    memory::SharedMemory::validate_layout(
        config.memory.shared_bytes,
        &registry.shared_plan(&config)?,
    )
    .map_err(|error| format!("shared memory layout: {error}"))?;
    Ok((config, variables))
}

/// Run the foreground master. Modules must not start threads or acquire locks in
/// registration/configuration callbacks: resources belong in worker `start`.
/// The Linux backend verifies the master is single-threaded before every fork.
pub fn run(path: impl AsRef<Path>, registry: Registry) -> Result<(), String> {
    #[cfg(target_os = "linux")]
    {
        process::run(path.as_ref(), registry)
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (path, registry);
        Err("process backend unavailable: Linux is implemented; Windows is pending".into())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
