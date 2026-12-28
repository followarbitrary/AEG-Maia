//! Bind a worker before it starts any threads. The supervisor's own affinity is
//! never changed. Worker order is generation-local, independent of process slots.

use serde::{Deserialize, Serialize};

/// CPUs for workers in startup order. An empty list keeps the inherited mask.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkerCpuAffinity {
    /// Cycle over the allowed logical CPUs in ascending order.
    Auto,
    /// One logical CPU per worker. Repeated CPU IDs are allowed.
    #[serde(untagged)]
    Explicit(Vec<usize>),
}

impl Default for WorkerCpuAffinity {
    fn default() -> Self {
        Self::Explicit(Vec::new())
    }
}

impl WorkerCpuAffinity {
    pub(crate) fn validate(&self, workers: usize) -> Result<(), String> {
        if let Self::Explicit(cpus) = self {
            if !cpus.is_empty() && cpus.len() != workers {
                return Err(
                    "process.worker_cpu_affinity must be empty or specify one CPU per worker"
                        .into(),
                );
            }
        }
        Ok(())
    }

    /// Freeze assignments when preparing a generation. Workers can occupy
    /// sparse slots across reloads, but their generation-local order is stable.
    #[cfg(any(target_os = "linux", windows))]
    pub(crate) fn resolve(&self, workers: usize) -> Result<Vec<usize>, String> {
        if matches!(self, Self::Explicit(cpus) if cpus.is_empty()) {
            return Ok(Vec::new());
        }
        self.plan(workers, &allowed_cpus()?)
    }

    #[cfg(any(test, target_os = "linux", windows))]
    fn plan(&self, workers: usize, allowed: &[usize]) -> Result<Vec<usize>, String> {
        self.validate(workers)?;
        if allowed.is_empty() {
            return Err("process.worker_cpu_affinity found no allowed CPUs".into());
        }
        match self {
            Self::Auto => Ok(allowed.iter().copied().cycle().take(workers).collect()),
            Self::Explicit(cpus) => {
                if let Some(cpu) = cpus.iter().find(|cpu| !allowed.contains(cpu)) {
                    return Err(format!(
                        "process.worker_cpu_affinity CPU {cpu} is outside the allowed CPU mask"
                    ));
                }
                Ok(cpus.clone())
            }
        }
    }
}

#[cfg(any(target_os = "linux", windows))]
pub(crate) fn apply(cpu: usize) -> Result<(), String> {
    // Recheck the worker mask in case of CPU hotplug or different process
    // restrictions. A worker must never expand its inherited mask.
    if !allowed_cpus()?.contains(&cpu) {
        return Err(format!(
            "process.worker_cpu_affinity CPU {cpu} is unavailable in worker"
        ));
    }
    pin(cpu).map_err(|e| format!("process.worker_cpu_affinity cannot bind CPU {cpu}: {e}"))
}

#[cfg(target_os = "linux")]
fn allowed_cpus() -> Result<Vec<usize>, String> {
    // SAFETY: cpu_set_t is a bit set. The kernel writes at most the specified
    // size, and the zeroed tail covers kernels with a smaller native mask.
    let mut mask: libc::cpu_set_t = unsafe { std::mem::zeroed() };
    let bytes = std::mem::size_of_val(&mask);
    if unsafe { libc::sched_getaffinity(0, bytes, &mut mask) } != 0 {
        return Err(format!(
            "process.worker_cpu_affinity sched_getaffinity: {}",
            std::io::Error::last_os_error()
        ));
    }
    // SAFETY: only inspect bits inside the supplied mask.
    Ok((0..bytes * 8)
        .filter(|&cpu| unsafe { libc::CPU_ISSET(cpu, &mask) })
        .collect())
}

#[cfg(target_os = "linux")]
fn pin(cpu: usize) -> std::io::Result<()> {
    // SAFETY: cpu was selected from the same sized mask above. Calling with
    // pid 0 sets the calling thread's mask, inherited by future worker threads.
    let mut mask: libc::cpu_set_t = unsafe { std::mem::zeroed() };
    unsafe {
        libc::CPU_SET(cpu, &mut mask);
        if libc::sched_setaffinity(0, std::mem::size_of_val(&mask), &mask) != 0 {
            return Err(std::io::Error::last_os_error());
        }
    }
    Ok(())
}

#[cfg(windows)]
fn allowed_cpus() -> Result<Vec<usize>, String> {
    use windows_sys::Win32::System::Threading::{GetCurrentProcess, GetProcessAffinityMask};
    let (mut process, mut system) = (0, 0);
    // SAFETY: both mask outputs are valid. The current process pseudo-handle
    // needs no cleanup. CPU numbers refer to bits in the primary group mask.
    if unsafe { GetProcessAffinityMask(GetCurrentProcess(), &mut process, &mut system) } == 0 {
        return Err(format!(
            "process.worker_cpu_affinity GetProcessAffinityMask: {}",
            std::io::Error::last_os_error()
        ));
    }
    Ok((0..usize::BITS as usize)
        .filter(|cpu| process & system & (1usize << cpu) != 0)
        .collect())
}

#[cfg(windows)]
fn pin(cpu: usize) -> std::io::Result<()> {
    use windows_sys::Win32::System::Threading::{GetCurrentProcess, SetProcessAffinityMask};
    // SAFETY: cpu is a bit in the allowed process mask obtained above.
    if unsafe { SetProcessAffinityMask(GetCurrentProcess(), 1usize << cpu) } == 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::WorkerCpuAffinity::{self, Auto, Explicit};
    use crate::config::Config;

    #[test]
    fn configuration_round_trips_and_defaults_to_inheritance() {
        let disabled = WorkerCpuAffinity::default();
        assert_eq!(disabled, Explicit(vec![]));
        #[cfg(any(target_os = "linux", windows))]
        assert!(disabled.resolve(2).unwrap().is_empty());
        for (value, expected) in [
            (r#""auto""#, Auto),
            ("[]", disabled),
            ("[2, 2]", Explicit(vec![2, 2])),
        ] {
            let config: Config =
                toml::from_str(&format!("[process]\nworker_cpu_affinity = {value}")).unwrap();
            assert_eq!(config.process.worker_cpu_affinity, expected);
            let decoded: Config = toml::from_str(&toml::to_string(&config).unwrap()).unwrap();
            assert_eq!(decoded.process.worker_cpu_affinity, expected);
            expected.validate(2).unwrap();
        }
        for value in [r#""automatic""#, "[0, -1]", "[0, true]", "false", "0"] {
            assert!(
                toml::from_str::<Config>(&format!("[process]\nworker_cpu_affinity = {value}"))
                    .is_err(),
                "{value}"
            );
        }
        assert!(Explicit(vec![1]).validate(2).is_err());
    }

    #[test]
    fn selects_from_sparse_allowed_mask_and_wraps_only_in_auto_mode() {
        let allowed = [2, 5, 11];
        assert_eq!(Auto.plan(5, &allowed).unwrap(), [2, 5, 11, 2, 5]);
        let explicit = Explicit(vec![11, 5, 5]);
        assert_eq!(explicit.plan(3, &allowed).unwrap(), [11, 5, 5]);
        assert!(explicit.plan(4, &allowed).is_err());
        assert!(Auto.plan(1, &[]).is_err());
        assert!(Explicit(vec![0]).plan(1, &allowed).is_err());
        assert!(Explicit(vec![usize::MAX]).plan(1, &allowed).is_err());
    }
}
