//! Read-only supervisor snapshots. Only an authenticated local query walks
//! the worker table. The status channel never carries control requests.
#[cfg_attr(target_os = "linux", path = "status/linux.rs")]
#[cfg_attr(windows, path = "status/windows.rs")]
mod transport;

use super::{Child, Master, PidFile, Result};
#[cfg(target_os = "linux")]
use crate::process::running_master as status_target;
#[cfg(windows)]
use crate::process::status_target;
use crate::{logging::archive::file_id, module::PeerInfo};
use serde::{Deserialize, Serialize};
use std::{
    path::Path,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

// 256 workers per generation, up to 256 draining, one active and one pending.
// Each compact JSON worker record fits in 240 bytes even at maximum widths.
const MAX_BYTES: usize = 16 * 1024 * 1024;
const TIMEOUT: Duration = Duration::from_secs(3);
#[cfg(target_os = "linux")]
pub(super) const WAKE: u64 = u64::MAX - 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MasterState {
    Starting,
    Running,
    Stopping,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkerState {
    Starting,
    Ready,
    Activated,
    Active,
    Draining,
    Terminating,
    Exiting,
    Failed,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct WorkerStatus {
    #[serde(flatten)]
    pub identity: PeerInfo,
    pub state: WorkerState,
    /// The worker has acknowledged that new admissions have stopped.
    pub quiesced: bool,
}

impl WorkerStatus {
    pub(super) fn new(child: &Child, active: Option<u64>) -> Self {
        let state = if child.channel_failed {
            WorkerState::Failed
        } else if child.terminated.is_some() || child.kill_requested {
            WorkerState::Terminating
        } else if child.awaiting_exit {
            WorkerState::Exiting
        } else if child.retiring.is_some() {
            WorkerState::Draining
        } else if child.activated && Some(child.info.generation) == active {
            WorkerState::Active
        } else if child.activated {
            WorkerState::Activated
        } else if child.ready {
            WorkerState::Ready
        } else {
            WorkerState::Starting
        };
        Self {
            identity: child.info.clone(),
            state,
            quiesced: child.quiesced,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ReloadMode {
    #[serde(rename = "reload")]
    Force,
    #[serde(rename = "reload-if-changed")]
    IfChanged,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ReloadResult {
    Success,
    /// Committed with an incomplete UDP roster. Recovery needs a new reload.
    Degraded,
    Skipped,
    Rejected,
    RolledBack,
    Cancelled,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReloadStatus {
    /// Completion order within this master. Signals may coalesce.
    pub sequence: u64,
    pub completed_at_unix_ms: u64,
    pub command: ReloadMode,
    pub result: ReloadResult,
    /// The candidate's generation, if one was assigned.
    pub generation: Option<u64>,
    pub reason: Option<String>,
}

/// Supervisor progress for opt-in managed UDP listeners only.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UdpPhase {
    Preparing,
    Pausing,
    Freezing,
    /// All previous owners are frozen. Waiting for the candidate to seal.
    Sealing,
    Restoring,
    /// A separate stop command is waiting for release proof or OS exit.
    Isolating,
    /// Rollback sent, awaiting the old readers' acknowledgements.
    Resuming,
    /// Only a subset of the new generation has acknowledged service.
    PartialServing,
    /// Every reader is parked, with registered sockets retained.
    Unavailable,
    Detaching,
    Serving,
    Stopping,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ManagedUdpStatus {
    /// Attempt corresponding to the following monotonic timestamps. Zero
    /// timestamps indicate an absent or incomplete event. These record
    /// supervisor observations, not the instant a packet crossed the NIC.
    #[serde(default)]
    pub timing_generation: u64,
    /// Before preparing the candidate's first worker.
    #[serde(default)]
    pub generation_start_us: u64,
    /// Last candidate attached after fork (Windows: process creation).
    #[serde(default)]
    pub fork_done_us: u64,
    /// Start of the old-reader pause barrier.
    #[serde(default)]
    pub pause_us: u64,
    /// Ownership committed to the candidate.
    #[serde(default)]
    pub commit_us: u64,
    /// First acknowledged read loop in this generation.
    #[serde(default)]
    pub first_read_us: u64,
    /// All readers acknowledged their first service sweep.
    #[serde(default)]
    pub covered_us: u64,
    /// Most recently observed exit of an older worker after commit.
    #[serde(default)]
    pub retired_us: u64,
    pub phase: UdpPhase,
    /// Retained upstream sockets, excluding unacknowledged local creations.
    pub registered_sessions: usize,
    /// Released slots waiting on outstanding cross-process references.
    pub pending_releases: usize,
    /// Worker roles with an acknowledged first service pass.
    #[serde(default)]
    pub serving_readers: usize,
    /// Confirmed UDP detachments and exits without a scheduled replacement.
    #[serde(default)]
    pub parked_readers: usize,
    /// Successful same-PID UDP reinstallations during this master lifetime.
    #[serde(default)]
    pub reinstalled_readers: u64,
    /// Original idle deadlines reached without a replacement reader.
    #[serde(default)]
    pub expired_parked_sessions: u64,
    /// Logical partitions across all managed listeners.
    #[serde(default)]
    pub expected_partitions: usize,
    /// Exact partition assignments acknowledged after the initial scan.
    #[serde(default)]
    pub serving_partitions: usize,
    /// Observed refusals and drops, excluding unobservable network loss.
    #[serde(default)]
    pub detected_losses: u64,
    /// Handoffs blocked by a change in the cumulative loss tally.
    #[serde(default)]
    pub loss_rollbacks: u64,
    /// Additional credential imports discarded for already registered ids.
    #[serde(default)]
    pub duplicate_registrations: u64,
    /// Slow stop proofs. A timeout does not grant permission to reassign.
    #[serde(default)]
    pub stop_timeouts: u64,
    /// Completed replacements of a failed registry stream within one access.
    #[serde(default)]
    pub registry_reconnects: u64,
    /// Independent single-partition reinstalls acknowledged by their owner.
    #[serde(default)]
    pub partition_repairs: u64,
}

/// One consistent view of the master identified by the PID file.
#[derive(Debug, Serialize, Deserialize)]
pub struct RuntimeStatus {
    pub master_pid: u32,
    pub state: MasterState,
    pub active_generation: Option<u64>,
    pub pending_generation: Option<u64>,
    pub draining_generations: Vec<u64>,
    pub configured_workers: usize,
    pub restarting_slots: Vec<usize>,
    pub workers: Vec<WorkerStatus>,
    /// Also set while waiting for space to start a deferred generation.
    pub reload_in_progress: Option<ReloadMode>,
    pub last_reload: Option<ReloadStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub managed_udp: Option<ManagedUdpStatus>,
}

/// Query a running master without loading its configuration or signalling it.
pub fn status(path: &Path) -> std::result::Result<RuntimeStatus, String> {
    (|| -> Result<RuntimeStatus> {
        let (file, pid) = status_target(path)?;
        let bytes = transport::query(&file, pid)
            .map_err(|e| format!("cannot query status of master {pid}: {e}"))?;
        let snapshot: RuntimeStatus = serde_json::from_slice(&bytes)?;
        // A binary upgrade may publish a successor while the reply is in flight.
        let (current, owner) = status_target(path)?;
        if pid != owner
            || snapshot.master_pid != pid as u32
            || file_id(&file)? != file_id(&current)?
        {
            return Err("master changed during status query".into());
        }
        Ok(snapshot)
    })()
    .map_err(|e| format!("status for {}: {e}", path.display()))
}

pub(super) struct Service {
    endpoint: transport::Endpoint,
    pub(super) current: Option<ReloadMode>,
    last: Option<ReloadStatus>,
}

impl Service {
    pub(super) fn bind(
        pid: &PidFile,
        #[cfg(target_os = "linux")] poller: &crate::platform::Poller,
    ) -> Result<Self> {
        let endpoint = transport::Endpoint::bind(pid)?;
        #[cfg(target_os = "linux")]
        endpoint.watch(poller)?;
        Ok(Self {
            endpoint,
            current: None,
            last: None,
        })
    }

    #[cfg(target_os = "linux")]
    pub(super) fn close_in_child(&self, fds: &mut Vec<std::os::fd::RawFd>) {
        self.endpoint.close_in_child(fds);
    }

    // Busy rejections complete independently of the reload already in flight.
    pub(super) fn reject(&mut self, mode: ReloadMode, reason: &'static str) {
        self.record(mode, ReloadResult::Rejected, None, Some(reason));
    }

    pub(super) fn finish(
        &mut self,
        result: ReloadResult,
        generation: Option<u64>,
        reason: Option<&'static str>,
    ) {
        // Initial startup is not a reload. A spawn error can also reach the
        // caller after abort_pending has already recorded a rollback.
        if let Some(mode) = self.current.take() {
            self.record(mode, result, generation, reason);
        }
    }

    fn record(
        &mut self,
        command: ReloadMode,
        result: ReloadResult,
        generation: Option<u64>,
        reason: Option<&'static str>,
    ) {
        self.last = Some(ReloadStatus {
            sequence: self.last.as_ref().map_or(1, |r| r.sequence + 1),
            completed_at_unix_ms: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64,
            command,
            result,
            generation,
            // Raw loader or module diagnostics can contain configuration text.
            reason: reason.map(str::to_owned),
        });
    }
}

impl Master {
    pub(super) fn serve_status(&mut self) {
        self.status.endpoint.serve(|| {
            let mut draining_generations: Vec<_> = self.draining.keys().copied().collect();
            // During final stop the active generation is retired in place.
            if let Some(active) = self.active.filter(|&generation| {
                self.stopping
                    && self
                        .children
                        .values()
                        .any(|c| c.info.generation == generation)
            }) {
                draining_generations.push(active);
            }
            let snapshot = RuntimeStatus {
                master_pid: std::process::id(),
                state: if self.stopping {
                    MasterState::Stopping
                } else if self.active.is_some() {
                    MasterState::Running
                } else {
                    MasterState::Starting
                },
                active_generation: self.active,
                pending_generation: self.pending.as_ref().map(|p| p.generation),
                draining_generations,
                configured_workers: self.config.process.workers,
                restarting_slots: self.restarts.keys().copied().collect(),
                workers: self
                    .children
                    .values()
                    .map(|c| {
                        WorkerStatus::new(c, self.active.filter(|_| self.broker.live(c.info.slot)))
                    })
                    .collect(),
                reload_in_progress: self.status.current,
                last_reload: self.status.last.clone(),
                managed_udp: self.broker.status(self.pending.is_some(), self.stopping),
            };
            serde_json::to_vec(&snapshot).expect("status has only JSON-compatible fields")
        });
    }
}
