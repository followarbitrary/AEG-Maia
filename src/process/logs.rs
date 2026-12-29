//! Log management stays in the single-threaded supervisor. Each worker can
//! have at most one file in flight. Only acknowledgements (or reaping the
//! original worker) release an archive for compression and retention.
use super::{Child, ConfigSource, Level, Logger, Master, PeerInfo, Result, Wire};
use crate::logging::{LogConfig, LogRotation, archive};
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
    policy: LogRotation,
}

#[derive(Default)]
pub(super) struct Management {
    pub(super) requested: bool,
    confirming: Option<usize>,
    // A predecessor has a separate control plane and may still be draining.
    pub(super) predecessor: Option<super::upgrade::Predecessor>,
    opened: BTreeMap<PathBuf, Instant>,
    pending: BTreeMap<usize, Transfer>,
    archives: VecDeque<Archive>,
    compression: Option<archive::Compression>,
    pruning: Option<archive::Pruner>,
    archive_after: Option<Instant>,
}

impl Management {
    pub(super) fn reset_intervals(&mut self, config: &LogConfig) {
        self.opened.clear();
        if config.rotation.enabled() {
            let now = Instant::now();
            self.opened
                .extend(config.file_paths().into_iter().map(|path| (path, now)));
        }
    }

    pub(super) fn poll_limit(&self) -> Duration {
        let idle = Duration::from_millis(20);
        if self.pending.is_empty() {
            if let Some(at) = self.archive_after {
                return at.saturating_duration_since(Instant::now()).min(idle);
            }
        }
        idle
    }

    #[cfg(target_os = "linux")]
    pub(super) fn close_in_child(&self, fds: &mut Vec<RawFd>) {
        if let Some(job) = &self.compression {
            fds.extend(job.fds());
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

impl Master {
    fn archive_step(&mut self) -> io::Result<bool> {
        let logs = &mut self.logs;
        let archive = logs.archives.front().unwrap();
        if logs.pruning.is_none() {
            if archive.policy.compress {
                if logs.compression.is_none() {
                    logs.compression = Some(archive::Compression::start(&archive.raw, archive.id)?);
                }
                if !logs.compression.as_mut().unwrap().step()? {
                    return Ok(false);
                }
                logs.compression = None;
            }
            let Some(keep) = archive.policy.keep else {
                return Ok(true);
            };
            logs.pruning = Some(archive::Pruner::start(&archive.active, keep)?);
        }
        self.prune_logs()
    }

    fn progress_archive(&mut self) {
        if self.logs.archives.is_empty() {
            return;
        }
        let start = Instant::now();
        if self.logs.archive_after.is_some_and(|at| start < at) {
            return;
        }
        match self.archive_step() {
            Ok(false) => {}
            result => {
                self.logs.compression = None;
                self.logs.pruning = None;
                let archive = self.logs.archives.pop_front().unwrap();
                if let Err(error) = result {
                    self.logger.report(
                        Level::Warn,
                        "master",
                        format_args!("master: archive {:?}: {error}", archive.raw),
                    );
                }
            }
        }
        self.logs.archive_after = (!self.logs.archives.is_empty()).then(|| {
            let done = Instant::now();
            done + archive_delay(done.duration_since(start))
        });
    }

    pub(super) fn manage_logs(&mut self, health: bool) {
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
        if !self.logs.pending.is_empty() {
            self.logs.progress(&self.children, &self.logger);
            if !self.logs.pending.is_empty() {
                return;
            }
        }
        if self.logs.predecessor.is_none() {
            if let Some(count) = self.logs.confirming.take() {
                self.logger.report(
                    Level::Info,
                    "master",
                    format_args!("master: reopened {count} log files"),
                );
            }
        }
        self.progress_archive();

        let automatic =
            health && self.config.logging.rotation.enabled() && self.logs.archives.is_empty();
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
                Ok(files) => {
                    self.logs.reset_intervals(&self.config.logging);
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
            if self.logs.predecessor.is_some() {
                return;
            }
            self.rotate_files()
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
        self.logs.pruning.as_mut().unwrap().step(&protected)
    }

    /// Prepare every distinct active/draining path before switching any. A
    /// failed open or identity check leaves all running processes untouched.
    fn reopen_files(&self) -> Result<Files> {
        let mut paths: BTreeSet<_> = self.config.logging.file_paths().into_iter().collect();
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
        Ok(files)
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

    fn rotate_files(&mut self) -> Files {
        let mut files = Files::new();
        let config = &self.config.logging;
        let policy = config.rotation;
        let mut rotated = BTreeSet::new();
        let now = Instant::now();
        for (path, file) in config.file_paths().into_iter().zip(self.logger.files()) {
            let since = self.logs.opened.entry(path.clone()).or_insert(now);
            let result = (|| -> io::Result<()> {
                let len = file.metadata()?.len();
                let due = policy.max_bytes.is_some_and(|limit| len >= limit)
                    || policy
                        .interval_secs
                        .is_some_and(|secs| now.duration_since(*since).as_secs() >= secs);
                if len == 0 || !due {
                    return Ok(());
                }
                let id = archive::file_id(&file)?;
                if rotated.contains(&id) {
                    return Ok(());
                }
                let (raw, next) = rotate(&path, &file)?;
                rotated.insert(id);
                *since = now;
                files.insert(path.clone(), Arc::new(next));
                self.logs.archives.push_back(Archive {
                    active: path.clone(),
                    raw,
                    id,
                    policy,
                });
                Ok(())
            })();
            if let Err(error) = result {
                self.logger.report(
                    Level::Warn,
                    "master",
                    format_args!("master: rotate {path:?}: {error}"),
                );
            }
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
