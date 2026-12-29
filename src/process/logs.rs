//! Log management stays in the single-threaded supervisor. Each worker can
//! have at most one file in flight. Only acknowledgements (or reaping the
//! original worker) release an archive for compression and retention.
use super::{Child, ConfigSource, Level, Logger, Master, PeerInfo, Result, Wire};
use crate::logging::{
    LogConfig, archive,
    schedule::{LocalTime, Schedule},
};
#[cfg(target_os = "linux")]
use std::os::fd::{AsRawFd, RawFd};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    fs::{self, File, OpenOptions},
    io,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

type Files = BTreeMap<PathBuf, Arc<File>>;

struct Transfer {
    incarnation: u64,
    // Indices differ across generations, even for the same filename.
    files: Arc<Vec<(usize, Arc<File>)>>,
    sent: bool,
    next: usize,
    retry: Option<Instant>,
    warned: bool,
}

impl Transfer {
    fn send(&self, child: &Child) -> io::Result<()> {
        let (index, file) = &self.files[self.next];
        #[cfg(target_os = "linux")]
        {
            child
                .channel
                .send(&Wire::ReopenLog(*index), Some(file.as_raw_fd()))
        }
        #[cfg(windows)]
        {
            use std::os::windows::io::AsRawHandle;
            child.channel.send(
                &Wire::ReopenHandle {
                    index: *index,
                    pid: std::process::id(),
                    handle: file.as_raw_handle() as usize,
                    id: crate::platform::windows::file_id(file)?,
                },
                None,
            )
        }
    }
}

struct Archive {
    active: PathBuf,
    raw: PathBuf,
    id: archive::FileId,
    keep: Option<u32>,
    compress: bool,
}

// Start at the normal supervisor tick. When traffic grows, aim halfway
// to the estimated cut, with a floor even under extreme bursts.
const SIZE_INTERVAL: Duration = Duration::from_millis(20);

fn size_delay(elapsed: Duration, growth: u64, remaining: u64) -> Duration {
    if growth == 0 {
        return SIZE_INTERVAL;
    }
    let millis =
        elapsed.as_millis().saturating_mul(u128::from(remaining)) / (2 * u128::from(growth));
    Duration::from_millis(millis.clamp(4, SIZE_INTERVAL.as_millis()) as u64)
}

// Prepared with the candidate logger and installed only on promotion.
// Deadlines are in the same order as LogConfig::file_paths().
#[derive(Default)]
pub(super) struct CalendarPlan {
    schedule: Option<Schedule>,
    deadlines: Vec<LocalTime>,
}

// Mtime cannot encode a blocked cut, a repeated local hour or a rule
// activated on an older, quiet file. It can also change between masters'
// samples. Send one authoritative deadline per distinct scheduled file.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(super) struct LogDeadline {
    pub(super) id: archive::FileId,
    schedule: Schedule,
    next: LocalTime,
}

fn unix_seconds(time: SystemTime) -> u64 {
    time.duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

struct Output {
    path: PathBuf,
    opened: Instant,
    deadline: Option<LocalTime>,
    sampled: Instant,
    length: u64,
    retry: Option<Instant>,
}

#[derive(Default)]
pub(super) struct Management {
    pub(super) requested: bool,
    confirming: Option<usize>,
    // A predecessor has a separate control plane and may still be draining.
    pub(super) predecessor: Option<super::upgrade::Predecessor>,
    outputs: Vec<Output>,
    schedule: Option<Schedule>,
    sampled_time: Option<(u64, Option<LocalTime>)>,
    size_check: Option<Instant>,
    pending: BTreeMap<usize, Transfer>,
    // Never overlap descriptor transfers. Only this batch waits for ACKs.
    switching: Vec<Archive>,
    compressor: archive::Compressor,
    overflow_warning: Option<Instant>,
    retention: VecDeque<(PathBuf, u32)>,
    pruning: Option<(PathBuf, archive::Pruner)>,
    compress_next: bool,
    archive_after: Option<Instant>,
}

impl Management {
    fn reset_intervals(&mut self, config: &LogConfig, plan: CalendarPlan) {
        let now = Instant::now();
        self.schedule = plan.schedule;
        let mut deadlines = plan.deadlines.into_iter();
        self.size_check = config.rotation.max_bytes.map(|_| now + SIZE_INTERVAL);
        self.outputs.clear();
        if config.rotation.enabled() {
            self.outputs
                .extend(config.file_paths().into_iter().map(|path| Output {
                    path,
                    opened: now,
                    deadline: deadlines.next(),
                    sampled: now,
                    length: 0,
                    retry: None,
                }));
        }
        debug_assert!(deadlines.next().is_none());
        debug_assert!(
            self.outputs
                .iter()
                .all(|o| o.deadline.is_some() == self.schedule.is_some())
        );
    }

    // Re-evaluate outstanding scans on reload. A cursor using the old keep
    // value must not prune files published under a more generous policy.
    pub(super) fn reconfigure(&mut self, config: &LogConfig, plan: CalendarPlan) {
        self.reset_intervals(config, plan);
        if let Some((path, _)) = self.pruning.take() {
            if let Some(keep) = config.rotation.keep {
                self.schedule_retention(path, keep);
            }
        }
        if self.switching.is_empty() && self.retention.is_empty() {
            return;
        }
        let paths: BTreeSet<_> = self.outputs.iter().map(|output| &output.path).collect();
        let canonical: BTreeSet<_> = paths
            .iter()
            .filter_map(|p| fs::canonicalize(p).ok())
            .collect();
        let limit = |path: &PathBuf| {
            config.rotation.keep.filter(|_| {
                paths.contains(path) || fs::canonicalize(path).is_ok_and(|p| canonical.contains(&p))
            })
        };
        self.retention.retain_mut(|(path, keep)| {
            if let Some(limit) = limit(path) {
                *keep = limit;
                return true;
            }
            false
        });
        for archive in &mut self.switching {
            archive.keep = limit(&archive.active);
        }
    }

    // Size sampling can run every 4 ms. Convert to local time at most
    // once per wall-clock second for the entire supervisor.
    fn local_time(&mut self, logger: &Logger) -> Option<LocalTime> {
        self.schedule?;
        let now = unix_seconds(SystemTime::now());
        if let Some((sample, local)) = self.sampled_time {
            if now == sample {
                return local;
            }
        }
        let local = LocalTime::from_unix(now)
            .inspect_err(|error| logger.report(Level::Warn, "master", error))
            .ok();
        self.sampled_time = Some((now, local));
        local
    }

    fn due(&mut self, health: bool) -> bool {
        let Some(next) = self.size_check.as_mut() else {
            return health && !self.outputs.is_empty();
        };
        let now = Instant::now();
        if now < *next {
            return false;
        }
        // Advance even during a reload or a stalled transfer: an overdue
        // deadline must never keep the supervisor in a zero-wait loop.
        *next = now + SIZE_INTERVAL;
        true
    }

    pub(super) fn poll_limit(&self) -> Duration {
        let idle = Duration::from_millis(20);
        let next = match (self.size_check, self.archive_after) {
            (Some(a), Some(b)) => a.min(b),
            (Some(at), None) | (None, Some(at)) => at,
            (None, None) => return idle,
        };
        next.saturating_duration_since(Instant::now()).min(idle)
    }

    #[cfg(target_os = "linux")]
    pub(super) fn close_in_child(&self, fds: &mut Vec<RawFd>) {
        self.compressor.close_in_child(fds);
    }

    fn schedule_retention(&mut self, path: PathBuf, keep: u32) {
        // A new cut during a scan requests one more pass. Never restart a
        // large directory before reaching its end.
        if !self.retention.iter().any(|(p, _)| p == &path) {
            self.retention.push_back((path, keep));
        }
    }

    fn release_archives(&mut self, logger: &Logger) {
        for archive in std::mem::take(&mut self.switching) {
            if let Some(keep) = archive.keep {
                self.schedule_retention(archive.active, keep);
            }
            if archive.compress && !self.compressor.enqueue(archive.raw, archive.id) {
                let now = Instant::now();
                if self.overflow_warning.is_none_or(|next| now >= next) {
                    self.overflow_warning = Some(now + Duration::from_secs(60));
                    logger.report(
                        Level::Warn,
                        "master",
                        "master: log compression queue full, retaining plain archives subject to keep",
                    );
                }
            }
        }
    }

    #[cfg(target_os = "linux")]
    pub(super) fn discard_in_worker(&mut self) {
        // An in-flight transfer can also own the selected logger's Arc<File>.
        // Drop these extra references, otherwise a later swap in this worker
        // would keep the previous file and its shared lock until process exit.
        self.pending.clear();
        // The worker never drops the inherited supervisor stack. Close the
        // directory cursor here as well as the file descriptors above.
        self.pruning = None;
    }

    pub(super) fn acknowledge(&mut self, peer: &PeerInfo, index: usize, success: bool) {
        let Some(transfer) = self.pending.get_mut(&peer.slot) else {
            return;
        };
        if transfer.incarnation != peer.incarnation
            || !transfer.sent
            || transfer.files[transfer.next].0 != index
        {
            return;
        }
        transfer.sent = false;
        if success {
            transfer.next += 1;
            transfer.warned = false;
        } else {
            transfer.retry = Some(Instant::now() + Duration::from_secs(1));
        }
    }

    fn progress(&mut self, children: &BTreeMap<usize, Child>, logger: &Logger) {
        self.pending.retain(|slot, transfer| {
            let Some(child) = children.get(slot) else {
                return false;
            };
            if child.info.incarnation != transfer.incarnation
                || transfer.next == transfer.files.len()
            {
                return false;
            }
            if transfer.retry.is_some() && !transfer.warned {
                transfer.warned = true;
                logger.report(
                    Level::Warn,
                    "master",
                    format_args!(
                        "master: worker slot={slot} could not install log index={}, retrying",
                        transfer.files[transfer.next].0
                    ),
                );
            }
            // Never bypass an existing control backlog or count a disconnected
            // worker as finished while its writer might still be draining.
            if !transfer.sent
                && child.accepts_control()
                && child.outbox.is_empty()
                && transfer.retry.is_none_or(|at| Instant::now() >= at)
            {
                transfer.retry = None;
                match transfer.send(child) {
                    Ok(()) => transfer.sent = true,
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                    Err(e) => {
                        if !transfer.warned {
                            transfer.warned = true;
                            logger.report(
                                Level::Warn,
                                "master",
                                format_args!("master: reopen slot={slot}: {e}, retrying"),
                            );
                        }
                        transfer.retry = Some(Instant::now() + Duration::from_secs(1));
                    }
                }
            }
            true
        });
    }
}

// No accumulated credit: even a busy poller or a long idle period permits
// just one 64 KiB chunk per 4 ms. A slow chunk gets proportionally more rest.
fn archive_delay(work: Duration) -> Duration {
    work.saturating_mul(5).max(Duration::from_millis(4))
}

impl Management {
    pub(super) fn prepare_upgrade(config: &LogConfig, logger: &Logger) -> Result<Self> {
        let mut logs = Self::default();
        let plan = logs.calendar_plan(config, logger.files(), None)?;
        logs.reset_intervals(config, plan);
        Ok(logs)
    }

    pub(super) fn calendar_plan(
        &self,
        config: &LogConfig,
        files: impl Iterator<Item = Arc<File>>,
        current: Option<&Logger>,
    ) -> Result<CalendarPlan> {
        let Some(schedule) = Schedule::compile(&config.rotation)? else {
            return Ok(CalendarPlan::default());
        };
        let now = unix_seconds(SystemTime::now());
        let local = LocalTime::from_unix(now)?;
        let next = schedule.next_after(local);
        let mut previous = BTreeMap::new();
        if let Some(current) = current {
            // Retain outstanding deadlines by file identity, even for reordered
            // paths. Changing the schedule cannot cancel an overdue cut
            // blocked by a descriptor transfer. Carry it over exactly once.
            for (index, file) in current.files().enumerate() {
                let deadline = self
                    .outputs
                    .get(index)
                    .and_then(|o| o.deadline)
                    .filter(|at| self.schedule == Some(schedule) || *at <= local)
                    .unwrap_or(next);
                previous.insert(archive::file_id(&file)?, deadline);
            }
        }
        let deadlines = files
            .map(|file| {
                let prior = previous.get(&archive::file_id(&file)?).copied();
                let meta = file.metadata()?;
                if meta.len() == 0 {
                    return Ok(prior.unwrap_or(next).max(next));
                }
                if let Some(deadline) = prior {
                    return Ok(deadline);
                }
                // A file first seen after downtime can be overdue. Never use
                // a future mtime to postpone the next scheduled cut.
                let modified = unix_seconds(meta.modified()?).min(now);
                Ok(schedule.next_after(LocalTime::from_unix(modified)?))
            })
            .collect::<io::Result<_>>()?;
        Ok(CalendarPlan {
            schedule: Some(schedule),
            deadlines,
        })
    }

    pub(super) fn handoff(&self, logger: &Logger) -> Result<Vec<LogDeadline>> {
        let Some(schedule) = self.schedule else {
            return Ok(Vec::new());
        };
        let mut overrides = BTreeMap::new();
        for (output, file) in self.outputs.iter().zip(logger.files()) {
            let Some(next) = output.deadline else {
                continue;
            };
            let id = archive::file_id(&file)?;
            overrides.insert(id, LogDeadline { id, schedule, next });
        }
        Ok(overrides.into_values().collect())
    }
}

impl CalendarPlan {
    pub(super) fn inherit(
        &mut self,
        logger: &Logger,
        overrides: &BTreeMap<archive::FileId, LogDeadline>,
    ) -> Result<()> {
        if !overrides.is_empty() {
            for (deadline, file) in self.deadlines.iter_mut().zip(logger.files()) {
                if let Some(old) = overrides.get(&archive::file_id(&file)?) {
                    // Only compare the peer's rule. Never execute an
                    // unvalidated schedule received over the upgrade channel.
                    if self.schedule == Some(old.schedule) {
                        if !old.next.is_valid() {
                            return Err("invalid log deadline during binary upgrade".into());
                        }
                        *deadline = old.next;
                    }
                }
            }
        }
        Ok(())
    }
}

impl Master {
    fn archive_step(&mut self) -> io::Result<()> {
        // Retention takes priority over gzip. Do not publish a gzip in
        // the middle of a scan that may still be holding the raw name.
        if self.logs.pruning.is_none() {
            // Reserve a turn between scans even if another busy log has
            // already requested retention. Otherwise gzip could starve.
            if std::mem::take(&mut self.logs.compress_next) && !self.logs.compressor.is_empty() {
                return self.logs.compressor.step();
            }
            let Some((path, keep)) = self.logs.retention.pop_front() else {
                return self.logs.compressor.step();
            };
            let scan = archive::Pruner::start(&path, keep)?;
            self.logs.pruning = Some((path, scan));
        }
        if self.prune_logs()? {
            self.logs.pruning = None;
            self.logs.compress_next = !self.logs.compressor.is_empty();
        }
        Ok(())
    }

    fn progress_archive(&mut self) {
        if self.logs.pruning.is_none()
            && self.logs.retention.is_empty()
            && !self.logs.compressor.has_ready(Instant::now())
        {
            self.logs.archive_after = None;
            return;
        }
        let start = Instant::now();
        if self.logs.archive_after.is_some_and(|at| start < at) {
            return;
        }
        if let Err(error) = self.archive_step() {
            self.logs.pruning = None;
            self.logger.report(
                Level::Warn,
                "master",
                format_args!("master: log archive maintenance: {error}"),
            );
        }
        let done = Instant::now();
        self.logs.archive_after = Some(done + archive_delay(done.duration_since(start)));
    }

    pub(super) fn manage_logs(&mut self, health: bool) {
        self.manage_switches(health);
        // Never stall an older, already released batch on new worker ACKs.
        self.progress_archive();
    }

    // Workers keep appending while the master is busy. A successor taking
    // its first mtime sample *after* the deadline cannot reconstruct a missed
    // cut. Check before the handoff freezes rotation and before a reload
    // replaces the schedule. The new generation reopens the active name.
    pub(super) fn settle_log_deadline(&mut self) {
        let Some(now) = self.logs.local_time(&self.logger) else {
            return;
        };
        if !self
            .logs
            .outputs
            .iter()
            .any(|o| o.deadline.is_some_and(|at| at <= now))
        {
            return;
        }
        if let Some(check) = &mut self.logs.size_check {
            *check = Instant::now();
        }
        self.manage_switches(true);
    }

    fn manage_switches(&mut self, health: bool) {
        if health
            && self
                .logs
                .predecessor
                .as_ref()
                .is_some_and(|p| !p.is_alive())
        {
            self.logs.predecessor = None;
        }
        if self.logs.requested {
            // Coalesce signals received during a transfer. Only confirm
            // the most recent request, once every potential writer is gone.
            self.logs.confirming = None;
            if self.stopping {
                self.logs.requested = false;
                self.logger.report(
                    Level::Warn,
                    "master",
                    "master: reopen rejected while stopping, retry on the new master after upgrade",
                );
            }
        }
        let automatic = self.logs.due(health);
        if !self.logs.pending.is_empty() {
            self.logs.progress(&self.children, &self.logger);
            if !self.logs.pending.is_empty() {
                return;
            }
        }
        self.logs.release_archives(&self.logger);
        if self.logs.predecessor.is_none() {
            if let Some(count) = self.logs.confirming.take() {
                self.logger.report(
                    Level::Info,
                    "master",
                    format_args!("master: reopened {count} log files"),
                );
            }
        }

        if (!self.logs.requested && !automatic)
            || self.stopping
            || self.active.is_none()
            || self.pending.is_some()
            || self.deferred_reload.is_some()
            || self.upgrade.busy()
            || self.children.values().any(|c| !c.ready)
        {
            return;
        }
        let manual = std::mem::take(&mut self.logs.requested);
        let files = if manual {
            match self.reopen_files() {
                Ok((files, plan)) => {
                    self.logs.reset_intervals(&self.config.logging, plan);
                    files
                }
                Err(error) => {
                    // Never append the rejection to an input relinked to
                    // the currently open warning sink.
                    Logger::default().report(
                        Level::Warn,
                        "master",
                        format_args!("master: reopen rejected: {error}"),
                    );
                    return;
                }
            }
        } else {
            // An older master still appends to its original inode. Waiting
            // for its last connection here could stall every later cut.
            // Compression and retention independently check for writers.
            let local = self.logs.local_time(&self.logger);
            self.rotate_files(local)
        };
        if !files.is_empty() {
            self.install_files(&files);
        }
        if manual {
            self.logs.confirming = Some(files.len());
        }
    }

    fn prune_logs(&mut self) -> io::Result<bool> {
        // Reload or upgrade can change protected inputs between scan batches.
        let Some(pid) = self.pid_file.as_ref() else {
            return Ok(true);
        };
        let mut protected = vec![archive::file_id(&pid.file)?];
        protected.extend(self.logs.switching.iter().map(|a| a.id));
        if let Ok((_, current)) = ConfigSource::open(&self.path) {
            protected.push(current.id);
        }
        let mut seen = BTreeSet::new();
        for bindings in std::iter::once(&self.bindings)
            .chain(self.children.values().map(|child| &child.bindings))
            .chain(self.pending.iter().map(|pending| &pending.bindings))
        {
            if seen.insert(Arc::as_ptr(bindings)) {
                protected.extend(bindings.sources.iter().map(|source| source.id));
            }
        }
        if let Some(candidate) = &self.deferred_reload {
            protected.extend(candidate.sources.iter().map(|source| source.id));
            for file in candidate.logger.files() {
                protected.push(archive::file_id(&file)?);
            }
        }
        self.logs
            .pruning
            .as_mut()
            .unwrap()
            .1
            .step(&protected, &mut self.logs.compressor)
    }

    /// Prepare every distinct active/draining path before switching any. A
    /// failed open or identity check leaves all running processes untouched.
    fn reopen_files(&self) -> Result<(Files, CalendarPlan)> {
        let active = self.config.logging.file_paths();
        let mut paths: BTreeSet<_> = active.iter().cloned().collect();
        let mut sources = self.bindings.sources.clone();
        let mut generations = BTreeSet::from([self.active.unwrap()]);
        for child in self.children.values() {
            if generations.insert(child.info.generation) {
                paths.extend(child.config.logging.file_paths());
                sources.extend_from_slice(&child.bindings.sources);
            }
        }
        // Also protect a replaced entry without reading or parsing the TOML.
        if let Ok((_, current)) = ConfigSource::open(&self.path) {
            sources.push(current);
        }
        let mut files = Files::new();
        for path in paths {
            let file = Logger::open_file(&path)?;
            #[cfg(target_os = "linux")]
            {
                super::validate_log_fds(vec![file.as_raw_fd()], self.pid_file(), &sources)?;
                archive::mark_writer(&file)?;
            }
            #[cfg(windows)]
            {
                let id = crate::platform::windows::file_id(&file)?;
                if id == self.pid_file().id || sources.iter().any(|s| s.id == id) {
                    return Err("log refers to PID or configuration file".into());
                }
            }
            files.insert(path, Arc::new(file));
        }
        let plan = self.logs.calendar_plan(
            &self.config.logging,
            active.iter().map(|path| files[path].clone()),
            Some(&self.logger),
        )?;
        Ok((files, plan))
    }

    fn install_files(&mut self, files: &Files) {
        // A reload may spell the same path differently. Remap aliases
        // against the replacement's canonical name, including old plans.
        let canonical: BTreeMap<_, _> = files
            .iter()
            .filter_map(|(path, file)| fs::canonicalize(path).ok().map(|path| (path, file)))
            .collect();
        let select = |config: &LogConfig| {
            Arc::new(
                config
                    .file_paths()
                    .into_iter()
                    .enumerate()
                    .filter_map(|(i, path)| {
                        let file = files
                            .get(&path)
                            .or_else(|| canonical.get(&fs::canonicalize(path).ok()?).copied())?;
                        Some((i, file.clone()))
                    })
                    .collect::<Vec<_>>(),
            )
        };
        let active = select(&self.config.logging);
        // Multiple path spellings can install the same replacement. In
        // particular an alias still in retry backoff must consume the cut
        // made through the other name, or it will rotate the new file again.
        if active.len() > files.len() {
            let cuts: BTreeMap<_, _> = self
                .logs
                .outputs
                .iter()
                .filter_map(|output| {
                    let file = files.get(&output.path)?;
                    Some((Arc::as_ptr(file), (output.opened, output.deadline)))
                })
                .collect();
            for (index, file) in active.iter() {
                if let Some(&(opened, deadline)) = cuts.get(&Arc::as_ptr(file)) {
                    let output = &mut self.logs.outputs[*index];
                    output.opened = opened;
                    output.deadline = deadline;
                    output.sampled = opened;
                    output.length = 0;
                    output.retry = None;
                }
            }
        }
        for (index, file) in active.iter() {
            // The supervisor has no writer thread and owns the current plan.
            assert!(
                self.logger
                    .try_replace_file(*index, file)
                    .expect("validated log index")
            );
        }
        let mut plans = BTreeMap::from([(self.active.unwrap(), active)]);
        for (&slot, child) in &self.children {
            let plan = plans
                .entry(child.info.generation)
                .or_insert_with(|| select(&child.config.logging));
            if !plan.is_empty() {
                self.logs.pending.insert(
                    slot,
                    Transfer {
                        incarnation: child.info.incarnation,
                        files: plan.clone(),
                        sent: false,
                        next: 0,
                        retry: None,
                        warned: false,
                    },
                );
            }
        }
        self.logs.progress(&self.children, &self.logger);
    }

    fn rotate_files(&mut self, local: Option<LocalTime>) -> Files {
        let mut files = Files::new();
        let config = &self.config.logging;
        let policy = &config.rotation;
        let mut rotated = BTreeSet::new();
        let mut next_deadline = None;
        let mut delay = SIZE_INTERVAL;
        let now = Instant::now();
        for (output, file) in self.logs.outputs.iter_mut().zip(self.logger.files()) {
            if output.retry.is_some_and(|at| now < at) {
                continue;
            }
            let scheduled = local
                .zip(output.deadline)
                .filter(|(now, deadline)| now >= deadline);
            let time_due = scheduled.is_some()
                || policy
                    .interval_secs
                    .is_some_and(|secs| now.duration_since(output.opened).as_secs() >= secs);
            // Calendar-only logging needs no file stat on ordinary ticks.
            if !time_due && policy.max_bytes.is_none() {
                continue;
            }
            let path = &output.path;
            let result = (|| -> io::Result<()> {
                let len = file.metadata()?.len();
                if let Some(limit) = policy.max_bytes {
                    let remaining = if len >= limit { limit } else { limit - len };
                    delay = delay.min(size_delay(
                        now.duration_since(output.sampled),
                        len.saturating_sub(output.length),
                        remaining,
                    ));
                    output.sampled = now;
                    output.length = len;
                    if !time_due && len < limit {
                        return Ok(());
                    }
                }
                if len != 0 {
                    let id = archive::file_id(&file)?;
                    if !rotated.contains(&id) {
                        let (raw, next) = rotate(path, &file)?;
                        rotated.insert(id);
                        files.insert(path.clone(), Arc::new(next));
                        self.logs.switching.push(Archive {
                            active: path.clone(),
                            raw,
                            id,
                            keep: policy.keep,
                            compress: policy.compress,
                        });
                    }
                    output.opened = now;
                    output.retry = None;
                    output.length = 0;
                }
                // Consume the deadline on success or an empty file. Skip
                // missed occurrences in one step, never on a failed cut.
                if let Some((at, _)) = scheduled {
                    let schedule = self
                        .logs
                        .schedule
                        .expect("calendar deadline without schedule");
                    output.deadline =
                        Some(*next_deadline.get_or_insert_with(|| schedule.next_after(at)));
                }
                Ok(())
            })();
            if let Err(error) = result {
                // A broken path must not cause one warning per size tick.
                output.retry = Some(now + Duration::from_secs(1));
                self.logger.report(
                    Level::Warn,
                    "master",
                    format_args!("master: rotate {path:?}: {error}"),
                );
            }
        }
        if policy.max_bytes.is_some() {
            self.logs.size_check = Some(now + delay);
        }
        files
    }
}

// Reserve a unique archive without clobbering anything, then atomically
// replace the active name. The open file remains writable until every ACK.
fn rotate(path: &Path, current: &File) -> io::Result<(PathBuf, File)> {
    archive::verify_name(current, path)?;
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::fs::MetadataExt;
        if current.metadata()?.nlink() != 1 {
            return Err(io::Error::other("rotation requires a single-link log file"));
        }
    }
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(io::Error::other)?
        .as_nanos();
    let mut name = path.as_os_str().to_owned();
    name.push(format!(".maia-{nanos:020}-{:010}", std::process::id()));
    let raw = PathBuf::from(name);
    #[cfg(target_os = "linux")]
    let next = {
        use std::os::unix::fs::OpenOptionsExt;
        // The empty replacement reserves the final archive name. One
        // exchange gives both inodes their final names, with no intermediate
        // multi-link active log that a crash could leave unrotatable.
        let next = OpenOptions::new()
            .create_new(true)
            .append(true)
            .mode(0o600)
            .open(&raw)?;
        let publish = || -> io::Result<()> {
            archive::mark_writer(&next)?;
            archive::verify_name(&next, &raw)?;
            archive::verify_name(current, path)?;
            exchange(path, &raw)?;
            if let Err(error) = archive::verify_name(current, &raw) {
                // An external rename raced the exchange. Restore its file
                // if our empty replacement is still at the active path.
                archive::verify_name(&next, path)?;
                exchange(path, &raw)?;
                return Err(error);
            }
            Ok(())
        };
        if let Err(error) = publish() {
            if archive::verify_name(&next, &raw).is_ok() && next.metadata()?.len() == 0 {
                let _ = fs::remove_file(&raw);
            }
            return Err(error);
        }
        next
    };
    #[cfg(windows)]
    let next = rotate_windows(path, current, &raw)?;
    Ok((raw, next))
}

#[cfg(target_os = "linux")]
fn exchange(active: &Path, raw: &Path) -> io::Result<()> {
    use std::{ffi::CString, os::unix::ffi::OsStrExt};
    let active = CString::new(active.as_os_str().as_bytes())?;
    let raw = CString::new(raw.as_os_str().as_bytes())?;
    // SAFETY: both NUL-terminated paths live through the syscall. Use the
    // kernel ABI directly for libc implementations without a renameat2 shim.
    let rc = unsafe {
        libc::syscall(
            libc::SYS_renameat2,
            libc::AT_FDCWD,
            active.as_ptr(),
            libc::AT_FDCWD,
            raw.as_ptr(),
            libc::RENAME_EXCHANGE,
        )
    };
    if rc == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[cfg(windows)]
fn rotate_windows(path: &Path, current: &File, raw: &Path) -> io::Result<File> {
    let mut staged = raw.as_os_str().to_owned();
    staged.push(".next");
    let staged = PathBuf::from(staged);
    let next = OpenOptions::new()
        .create_new(true)
        .append(true)
        .open(&staged)?;
    let publish = || -> io::Result<()> {
        fs::hard_link(path, raw)?;
        let replace = || -> io::Result<()> {
            archive::verify_name(current, raw)?;
            archive::verify_name(current, path)?;
            archive::verify_name(&next, &staged)?;
            fs::rename(&staged, path)
        };
        if let Err(error) = replace() {
            if archive::verify_name(current, raw).is_ok()
                && archive::verify_name(current, path).is_ok()
            {
                let _ = fs::remove_file(raw);
            }
            return Err(error);
        }
        Ok(())
    };
    if let Err(error) = publish() {
        if archive::verify_name(&next, &staged).is_ok() {
            let _ = fs::remove_file(staged);
        }
        return Err(error);
    }
    Ok(next)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(target_os = "linux")]
    fn calendar(config: &LogConfig, deadline: LocalTime) -> CalendarPlan {
        CalendarPlan {
            schedule: Schedule::compile(&config.rotation).unwrap(),
            deadlines: vec![deadline],
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn handoff_settles_overdue_cut_even_after_writes_have_advanced_mtime() {
        super::super::tests::with_test_master(crate::timer::TimerBackend::Wheel, |master| {
            let logging = &mut Arc::make_mut(&mut master.config).logging;
            logging.directory = master.path.parent().unwrap().to_owned();
            logging.outputs.info = vec!["file:current.log".into()];
            logging.rotation.daily = true;
            logging.rotation.cron = Some("0 0 * * *".into());
            logging.rotation.max_bytes = Some(u64::MAX);
            master.logger = Logger::open(logging).unwrap();
            let missed = LocalTime::new(2020, 1, 1, 3, 0);
            master.logs.reconfigure(logging, calendar(logging, missed));
            master.logger.info("test", "late write").unwrap();
            let successor = Management::prepare_upgrade(logging, &master.logger).unwrap();
            assert!(successor.outputs[0].deadline.unwrap() > missed);

            master.logs.outputs[0].retry = Some(Instant::now() + Duration::from_secs(60));
            master.settle_log_deadline();
            assert_eq!(master.logs.outputs[0].deadline, Some(missed));
            let overrides = master.logs.handoff(&master.logger).unwrap();
            assert_eq!(overrides.len(), 1);
            assert_eq!(overrides[0].next, missed);
            master.logs.outputs[0].retry = None;
            master.settle_log_deadline();
            assert_eq!(master.logs.switching.len(), 1);
            let raw = &master.logs.switching[0].raw;
            assert!(fs::read_to_string(raw).unwrap().contains("late write"));
            master.logger.info("test", "after cut").unwrap();
            master.settle_log_deadline();
            assert_eq!(master.logs.switching.len(), 1);
            let new_logger = Logger::open(&master.config.logging).unwrap();
            let plan = successor
                .calendar_plan(&master.config.logging, new_logger.files(), None)
                .unwrap();
            assert_eq!(Some(plan.deadlines[0]), master.logs.outputs[0].deadline);
        });
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn rollback_handoff_preserves_the_consumed_slot_only_for_the_same_rule_and_inode() {
        super::super::tests::with_test_master(crate::timer::TimerBackend::Wheel, |master| {
            let mut logging = master.config.logging.clone();
            logging.directory = master.path.parent().unwrap().to_owned();
            logging.outputs.info = vec!["file:current.log".into()];
            logging.rotation.daily_at = Some("01:30".into());
            logging.rotation.cron = Some("30 1 * * *".into());
            let original = Logger::open(&logging).unwrap();
            let first = LocalTime::new(2026, 11, 1, 0, 5400);
            let tomorrow = LocalTime::new(2026, 11, 2, 1, 5400);
            master
                .logs
                .reconfigure(&logging, calendar(&logging, tomorrow));
            let overrides = master
                .logs
                .handoff(&original)
                .unwrap()
                .into_iter()
                .map(|v| (v.id, v))
                .collect();
            // The successor's sample at the second 01:05 would otherwise
            // replay the first 01:30 after daylight saving time ends.
            let mut next = calendar(&logging, first);
            next.inherit(&original, &overrides).unwrap();
            assert_eq!(next.deadlines, [tomorrow]);
            let mut other = logging.clone();
            other.rotation.cron = None;
            let mut changed = calendar(&other, first);
            changed.inherit(&original, &overrides).unwrap();
            assert_eq!(changed.deadlines, [first]);
            fs::rename(
                logging.directory.join("current.log"),
                logging.directory.join("old.log"),
            )
            .unwrap();
            let mut replaced = calendar(&logging, first);
            replaced
                .inherit(&Logger::open(&logging).unwrap(), &overrides)
                .unwrap();
            assert_eq!(replaced.deadlines, [first]);
        });
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn reload_replaces_pending_retention_even_when_the_log_path_changes() {
        super::super::tests::with_test_master(crate::timer::TimerBackend::Wheel, |master| {
            let dir = master.path.parent().unwrap();
            let mut logging = master.config.logging.clone();
            logging.directory = dir.to_owned();
            fs::create_dir(dir.join("other")).unwrap();
            fs::write(dir.join("current.log"), "test").unwrap();
            logging.outputs.info = vec!["file:other/../current.log".into()];
            logging.rotation.daily = true;
            logging.rotation.keep = Some(5);
            let old = dir.join("current.log");
            master.logs.switching.push(Archive {
                active: old.clone(),
                raw: dir.join("archive"),
                id: archive::file_id(&File::open(&old).unwrap()).unwrap(),
                keep: Some(1),
                compress: false,
            });
            master.logs.schedule_retention(old, 1);
            let next = LocalTime::new(2030, 1, 1, 2, 0);
            master.logs.reconfigure(&logging, calendar(&logging, next));
            assert_eq!(master.logs.switching[0].keep, Some(5));
            assert_eq!(master.logs.retention[0].1, 5);
            logging.rotation = Default::default();
            master.logs.reconfigure(&logging, CalendarPlan::default());
            master.logs.release_archives(&master.logger);
            assert!(master.logs.retention.is_empty());
        });
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn upgrade_keeps_deadline_before_listener_handoff_only_for_same_file() {
        super::super::tests::with_test_master(crate::timer::TimerBackend::Wheel, |master| {
            let dir = master.path.parent().unwrap();
            let mut logging = master.config.logging.clone();
            logging.directory = dir.into();
            logging.outputs.info = vec!["file:one.log".into(), "file:two.log".into()];
            logging.rotation.cron = Some("*/15 * * * *".into());
            let initial = Logger::open(&logging).unwrap();
            initial.info("test", "before handoff").unwrap();
            for file in initial.files() {
                file.set_modified(UNIX_EPOCH + Duration::from_secs(1_000_000_000))
                    .unwrap();
            }
            master.logs = Management::prepare_upgrade(&logging, &initial).unwrap();
            let before = master.logs.outputs[0].deadline.unwrap();
            // The old master is still serving and may have already rotated
            // a different file just before it accepted the upgrade.
            initial.info("test", "during handoff").unwrap();
            fs::rename(dir.join("two.log"), dir.join("two.old")).unwrap();
            let reopened = Logger::open(&logging).unwrap();
            let plan = master
                .logs
                .calendar_plan(&logging, reopened.files(), Some(&initial))
                .unwrap();
            assert_eq!(plan.deadlines[0], before);
            assert!(plan.deadlines[1] > before);
            logging.rotation.cron = Some("30 2 * * *".into());
            let changed = master
                .logs
                .calendar_plan(&logging, reopened.files(), Some(&initial))
                .unwrap();
            assert_eq!(changed.deadlines[0], before);
        });
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn cron_coalesces_missed_slots_and_rearms_an_alias_waiting_to_retry() {
        super::super::tests::with_test_master(crate::timer::TimerBackend::Wheel, |master| {
            let logging = &mut Arc::make_mut(&mut master.config).logging;
            logging.directory = master.path.parent().unwrap().to_owned();
            fs::create_dir(logging.directory.join("other")).unwrap();
            logging.outputs.debug = vec!["file:other/../current.log".into()];
            logging.outputs.info = vec!["file:current.log".into()];
            logging.rotation.cron = Some("*/15 * * * *".into());
            master.logger = Logger::open(logging).unwrap();
            let at = |minute: u32| LocalTime::new(2026, 1, 1, 4, minute * 60);
            let mut plan = calendar(logging, at(15));
            plan.deadlines.push(at(15));
            master.logs.reconfigure(logging, plan);
            master.logger.info("test", "before").unwrap();
            master.logs.outputs[0].retry = Some(Instant::now() + Duration::from_secs(1));
            let files = master.rotate_files(Some(at(49)));
            assert_eq!(files.len(), 1);
            master.install_files(&files);
            master.logger.info("test", "after").unwrap();
            for output in &master.logs.outputs {
                assert_eq!(output.deadline, Some(at(60)));
                assert!(output.retry.is_none());
            }
            for minute in [49, 15, 45, 59] {
                assert!(master.rotate_files(Some(at(minute))).is_empty());
            }
            assert_eq!(master.rotate_files(Some(at(60))).len(), 1);
        });
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn daily_cut_survives_reopen_and_retries_without_rotating_twice() {
        super::super::tests::with_test_master(crate::timer::TimerBackend::Wheel, |master| {
            let dir = master.path.parent().unwrap();
            let path = dir.join("current.log");
            let moved = dir.join("moved.log");
            let logging = &mut Arc::make_mut(&mut master.config).logging;
            logging.directory = dir.to_owned();
            logging.outputs.info = vec!["file:current.log".into()];
            logging.rotation.daily = true;
            master.logger = Logger::open(logging).unwrap();
            let yesterday = LocalTime::new(2025, 12, 31, 3, 0);
            let today = LocalTime::new(2026, 1, 1, 4, 0);
            master.logs.reconfigure(logging, calendar(logging, today));
            master.logger.info("test", "old record").unwrap();

            // Even if writes have touched mtime after midnight, reopening
            // the same inode must not lose the outstanding daily cut.
            master.logs.requested = true;
            master.manage_logs(true);
            assert_eq!(master.logs.outputs[0].deadline, Some(today));
            fs::rename(&path, &moved).unwrap();
            assert!(master.rotate_files(Some(today)).is_empty());
            assert_eq!(master.logs.outputs[0].deadline, Some(today));
            fs::rename(&moved, &path).unwrap();
            master.logs.outputs[0].retry = None;
            let files = master.rotate_files(Some(today));
            assert_eq!(files.len(), 1);
            master.install_files(&files);
            assert_eq!(master.logs.switching.len(), 1);
            master.logger.info("test", "new record").unwrap();
            for date in [today, yesterday, today] {
                assert!(master.rotate_files(Some(date)).is_empty());
            }
            assert!(fs::read_to_string(&path).unwrap().contains("new record"));
            assert_eq!(
                master
                    .rotate_files(Some(LocalTime::new(2026, 1, 5, 1, 0)))
                    .len(),
                1
            );
        });
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn empty_midnight_and_combined_triggers_advance_the_daily_boundary_once() {
        super::super::tests::with_test_master(crate::timer::TimerBackend::Wheel, |master| {
            let logging = &mut Arc::make_mut(&mut master.config).logging;
            logging.directory = master.path.parent().unwrap().to_owned();
            logging.outputs.info = vec!["file:current.log".into()];
            logging.rotation.daily = true;
            logging.rotation.max_bytes = Some(256);
            master.logger = Logger::open(logging).unwrap();
            let today = LocalTime::new(2026, 1, 3, 6, 0);
            master.logs.reconfigure(logging, calendar(logging, today));
            assert!(master.rotate_files(Some(today)).is_empty());
            master.logger.info("test", "first record of day").unwrap();
            assert!(master.rotate_files(Some(today)).is_empty());
            master.logger.info("test", "x".repeat(300)).unwrap();
            let tomorrow = LocalTime::new(2026, 1, 4, 0, 0);
            let files = master.rotate_files(Some(tomorrow));
            assert_eq!(files.len(), 1);
            master.install_files(&files);
            master.logger.info("test", "after cut").unwrap();
            assert!(master.rotate_files(Some(tomorrow)).is_empty());
            assert_eq!(master.logs.switching.len(), 1);
        });
    }

    #[test]
    fn size_sampling_tracks_recent_growth_without_busy_polling() {
        let ms = Duration::from_millis;
        // At 1 MiB/ms with 12 MiB left, sample halfway to the trigger.
        assert_eq!(size_delay(ms(20), 20, 12), ms(6));
        assert_eq!(size_delay(ms(20), 20, 1), ms(4));
        assert_eq!(size_delay(ms(20), 0, 1), ms(20));
        assert_eq!(size_delay(ms(20), 1, u64::MAX), ms(20));
        assert_eq!(size_delay(Duration::ZERO, u64::MAX, 0), ms(4));
    }

    #[test]
    fn archival_paces_fast_chunks_and_backs_off_after_slow_work() {
        let ms = Duration::from_millis;
        assert_eq!(archive_delay(Duration::ZERO), ms(4));
        assert_eq!(archive_delay(ms(3)), ms(15));
        let mut logs = Management::default();
        assert_eq!(logs.poll_limit(), ms(20));
        logs.archive_after = Some(Instant::now() + ms(1000));
        assert_eq!(logs.poll_limit(), ms(20));
        logs.archive_after = Some(Instant::now());
        assert_eq!(logs.poll_limit(), Duration::ZERO);
    }
}
