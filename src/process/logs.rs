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
    pub(super) predecessor: Option<i32>,
    opened: BTreeMap<PathBuf, Instant>,
    pending: BTreeMap<usize, Transfer>,
    archives: VecDeque<Archive>,
    compression: Option<archive::Compression>,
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
        Duration::from_millis(if self.compression.is_some() { 1 } else { 20 })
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
                        logger.report(
                            Level::Warn,
                            "master",
                            format_args!("master: reopen slot={slot}: {e}"),
                        );
                        transfer.retry = Some(Instant::now() + Duration::from_secs(1));
                    }
                }
            }
            true
        });
    }

    fn archive_step(&mut self) -> io::Result<bool> {
        let archive = self.archives.front().unwrap();
        if archive.policy.compress {
            if self.compression.is_none() {
                self.compression = Some(archive::Compression::start(&archive.raw, archive.id)?);
            }
            if !self.compression.as_mut().unwrap().step()? {
                return Ok(false);
            }
            self.compression = None;
        }
        Ok(true)
    }
}

impl Master {
    pub(super) fn manage_logs(&mut self, health: bool) {
        if !self.logs.pending.is_empty() {
            self.logs.progress(&self.children, &self.logger);
            if !self.logs.pending.is_empty() {
                return;
            }
        }
        if let Some(count) = self.logs.confirming.take() {
            self.logger.report(
                Level::Info,
                "master",
                format_args!("master: reopened {count} log files"),
            );
        }
        if !self.logs.archives.is_empty() {
            match self.logs.archive_step() {
                Ok(false) => {}
                result => {
                    self.logs.compression = None;
                    let archive = self.logs.archives.pop_front().unwrap();
                    if let Err(error) = result.and_then(|_| self.prune_logs(&archive)) {
                        self.logger.report(
                            Level::Warn,
                            "master",
                            format_args!("master: archive {:?}: {error}", archive.raw),
                        );
                    }
                }
            }
        }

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
            if self.logs.predecessor.is_some_and(crate::process::is_alive) {
                return;
            }
            self.logs.predecessor = None;
            self.rotate_files()
        };
        if !files.is_empty() {
            self.install_files(&files);
        }
        if manual {
            self.logs.confirming = Some(files.len());
        }
    }

    fn prune_logs(&self, archive: &Archive) -> io::Result<()> {
        let (Some(keep), Some(pid)) = (archive.policy.keep, self.pid_file.as_ref()) else {
            return Ok(());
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
        archive::prune(&archive.active, keep, &protected)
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
                if self.logs.archives.iter().any(|archive| archive.id == id) {
                    return Ok(());
                }
                let (raw, next) = rotate(&path, &file)?;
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
    let raw = PathBuf::from(&name);
    name.push(".next");
    let staged = PathBuf::from(name);
    let mut options = OpenOptions::new();
    options.create_new(true).append(true);
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let next = options.open(&staged)?;
    let publish = || -> io::Result<()> {
        #[cfg(target_os = "linux")]
        archive::mark_writer(&next)?;
        fs::hard_link(path, &raw)?;
        let replace = || -> io::Result<()> {
            archive::verify_name(current, &raw)?;
            archive::verify_name(current, path)?;
            archive::verify_name(&next, &staged)?;
            fs::rename(&staged, path)
        };
        if let Err(error) = replace() {
            if archive::verify_name(current, &raw).is_ok()
                && archive::verify_name(current, path).is_ok()
            {
                let _ = fs::remove_file(&raw);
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
    Ok((raw, next))
}
