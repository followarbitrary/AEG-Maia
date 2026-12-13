//! Thin modular runtime. Linux uses a single-threaded master and direct fork.
//! Windows process/IPC backend is intentionally not implemented yet.
pub mod config;
pub mod event;
pub mod http;
pub mod ipc;
pub mod logging;
pub mod memory;
pub mod module;
pub mod net;
pub mod peer;
pub mod platform;
#[cfg(target_os = "linux")]
pub mod process;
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
    if !registry
        .modules()
        .iter()
        .any(|module| module.name() == "logging")
    {
        return Err("LoggingModule must be explicitly registered before run/check".into());
    }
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
