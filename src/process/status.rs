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
    pub(super) fn bind(pid: &PidFile) -> Result<Self> {
        Ok(Self {
            endpoint: transport::Endpoint::bind(pid)?,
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
                    .map(|c| WorkerStatus::new(c, self.active))
                    .collect(),
                reload_in_progress: self.status.current,
                last_reload: self.status.last.clone(),
            };
            serde_json::to_vec(&snapshot).expect("status has only JSON-compatible fields")
        });
    }
}
