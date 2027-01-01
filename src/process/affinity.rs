//! Bind a worker before it starts any threads. The supervisor's own affinity is
//! never changed. Worker order is generation-local, independent of process slots.

use serde::{Deserialize, Serialize};

/// CPUs for workers in startup order. An empty list keeps the inherited mask.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkerCpuAffinity {
    /// Cycle over the allowed logical CPUs in ascending order.
    Auto,
    /// Linux only. Prefer CPUs with lower cumulative NET_RX counts at startup.
    AutoAvoidRx,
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
        #[cfg(windows)]
        if matches!(self, Self::AutoAvoidRx) {
            return Err("process.worker_cpu_affinity = \"auto_avoid_rx\" requires Linux".into());
        }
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

    /// The mask can be validated without sampling softirqs during config checks.
    #[cfg(any(target_os = "linux", windows))]
    pub(crate) fn preflight(&self, workers: usize) -> Result<(), String> {
        #[cfg(target_os = "linux")]
        if matches!(self, Self::AutoAvoidRx) {
            return Self::Auto.resolve(workers).map(drop);
        }
        self.resolve(workers).map(drop)
    }

    /// Freeze assignments when preparing a generation. Workers can occupy
    /// sparse slots across reloads, but their generation-local order is stable.
    #[cfg(any(target_os = "linux", windows))]
    pub(crate) fn resolve(&self, workers: usize) -> Result<Vec<usize>, String> {
        if matches!(self, Self::Explicit(cpus) if cpus.is_empty()) {
            return Ok(Vec::new());
        }
        let allowed = allowed_cpus()?;
        #[cfg(target_os = "linux")]
        if matches!(self, Self::AutoAvoidRx) {
            let mut ordered = allowed;
            if let Ok(snapshot) = std::fs::read_to_string("/proc/softirqs") {
                let _ = order_by_net_rx(&mut ordered, &snapshot);
            }
            return self.plan(workers, &ordered);
        }
        self.plan(workers, &allowed)
    }

    #[cfg(any(test, target_os = "linux", windows))]
    fn plan(&self, workers: usize, allowed: &[usize]) -> Result<Vec<usize>, String> {
        self.validate(workers)?;
        if allowed.is_empty() {
            return Err("process.worker_cpu_affinity found no allowed CPUs".into());
        }
        match self {
            Self::Auto | Self::AutoAvoidRx => {
                Ok(allowed.iter().copied().cycle().take(workers).collect())
            }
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

/// Header labels can be sparse. Leave the automatic order untouched unless
/// the entire NET_RX row parses and covers every CPU in the inherited mask.
#[cfg(any(target_os = "linux", test))]
fn order_by_net_rx(allowed: &mut [usize], snapshot: &str) -> Option<()> {
    let mut lines = snapshot.lines();
    let header = lines.next()?;
    let mut rows = lines.filter_map(|line| line.trim_start().strip_prefix("NET_RX:"));
    let mut counts = rows.next()?.split_ascii_whitespace();
    let mut rx = std::collections::BTreeMap::new();
    for label in header.split_ascii_whitespace() {
        let cpu = label.strip_prefix("CPU")?.parse::<usize>().ok()?;
        let count = counts.next()?.parse::<u64>().ok()?;
        if rx.insert(cpu, count).is_some() {
            return None;
        }
    }
    if counts.next().is_some()
        || rows.next().is_some()
        || !allowed.iter().all(|cpu| rx.contains_key(cpu))
    {
        return None;
    }
    allowed.sort_unstable_by_key(|cpu| (rx[cpu], *cpu));
    Some(())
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
    use super::WorkerCpuAffinity::{self, Auto, AutoAvoidRx, Explicit};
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

    #[test]
    fn auto_avoid_rx_is_opt_in_and_requires_linux_for_runtime_use() {
        let config: Config =
            toml::from_str("[process]\nworker_cpu_affinity = \"auto_avoid_rx\"").unwrap();
        assert_eq!(config.process.worker_cpu_affinity, AutoAvoidRx);
        let decoded: Config = toml::from_str(&toml::to_string(&config).unwrap()).unwrap();
        assert_eq!(decoded.process.worker_cpu_affinity, AutoAvoidRx);
        #[cfg(windows)]
        assert!(decoded.validate().unwrap_err().contains("Linux"));
        #[cfg(not(windows))]
        decoded.validate().unwrap();
    }

    #[test]
    fn ranks_only_allowed_cpus_using_net_rx_and_cpu_id_for_ties() {
        let snapshot = "   CPU0  CPU2  CPU11  CPU5\n\
                        NET_TX: 9 2 1 3\n\
                        NET_RX: 0 4294967297 9 9\n";
        let mut cpus = [2, 5, 11];
        super::order_by_net_rx(&mut cpus, snapshot).unwrap();
        assert_eq!(cpus, [5, 11, 2]);
        #[cfg(not(windows))]
        assert_eq!(AutoAvoidRx.plan(5, &cpus).unwrap(), [5, 11, 2, 5, 11]);
    }

    #[test]
    fn invalid_softirq_snapshots_preserve_auto_order() {
        for snapshot in [
            "",
            "CPU2 CPU5\nNET_TX: 5 0",
            "CPU2 CPU3\nNET_RX: 5 0",
            "CPU2 CPU5\nNET_RX: 5",
            "CPU2 CPU5\nNET_RX: 5 0 2",
            "CPU2 CPU5\nNET_RX: 5 x",
            "CPU2 CPU5 CPU5\nNET_RX: 5 0 1",
            "CPU2 CPU5\nNET_RX: 5 0\nNET_RX: 5 1",
        ] {
            let mut cpus = [2, 5];
            assert_eq!(
                super::order_by_net_rx(&mut cpus, snapshot),
                None,
                "{snapshot}"
            );
            assert_eq!(cpus, [2, 5]);
        }
    }
}
