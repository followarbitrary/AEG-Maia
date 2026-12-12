//! Thin modular runtime. Linux uses a single-threaded master and direct fork.
//! Windows process/IPC backend is intentionally not implemented yet.
pub mod config;
pub mod event;
pub mod logging;
pub mod memory;
pub mod module;
pub mod net;
pub mod platform;
#[cfg(target_os = "linux")]
pub mod process;

use config::Config;
use module::Registry;
use std::path::Path;

pub fn check(path: impl AsRef<Path>, registry: &Registry) -> Result<Config, String> {
    let config = Config::load(path)?;
    registry.validate(&config)?;
    #[cfg(target_os = "linux")]
    memory::SharedMemory::validate_layout(
        config.memory.shared_bytes,
        &registry.shared_plan(&config)?,
    )
    .map_err(|error| format!("shared memory layout: {error}"))?;
    Ok(config)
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
