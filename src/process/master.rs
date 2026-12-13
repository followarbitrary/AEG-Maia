use super::{
    PidFile, Result,
    protocol::{InitFrame, PeerKey, RemovePeerFrame, Wire, WorkerIdentity},
    require_single_thread, worker,
};
use crate::{
    config::{Config, DrainingOverflow},
    ipc::Packet,
    logging::{Level, Logger, LoggingModule},
    memory::SharedMemory,
    module::{PeerInfo, Registry},
    net::ListenerBinding,
    peer::linux::PeerNamespace,
    platform::{Channel, Poller, Signals},
};
use std::{
    collections::{BTreeMap, VecDeque},
    net::{SocketAddr, TcpListener},
    os::{
        fd::{AsRawFd, RawFd},
        unix::fs::MetadataExt,
    },
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};

// A forked child exits with _exit and never drops the inherited Master stack.
// Close each unselected descriptor exactly once, but preserve the selected
// logger even when its cloned handles also appear in the supervisor's fields.
fn child_close_fds(selected_log_fds: &[RawFd], mut supervisor_fds: Vec<RawFd>) -> Vec<RawFd> {
    supervisor_fds.retain(|fd| !selected_log_fds.contains(fd));
    supervisor_fds.sort_unstable();
    supervisor_fds.dedup();
    supervisor_fds
}

// Compare opened files, not names: hard links and symlinks must not turn the
// PID file or current configuration into log text. Opening never writes or truncates.
fn validate_log_fds(log_fds: Vec<RawFd>, pid_file: &PidFile, config_path: &Path) -> Result<()> {
    let pid_metadata = pid_file.file.metadata()?;
    let config_metadata = std::fs::metadata(config_path)?;
    for fd in log_fds {
        let mut metadata: libc::stat = unsafe { std::mem::zeroed() };
        if unsafe { libc::fstat(fd, &mut metadata) } != 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        if metadata.st_dev == pid_metadata.dev() && metadata.st_ino == pid_metadata.ino() {
            return Err("logging file must not refer to the PID file".into());
        }
        if metadata.st_dev == config_metadata.dev() && metadata.st_ino == config_metadata.ino() {
            return Err("logging file must not refer to the configuration file".into());
        }
    }
    Ok(())
}

// A stalled Activated worker has no startup deadline. Bound both metadata churn
// and large frames. Flush before enforcing either limit so a batch of topology
// updates cannot be mistaken for backpressure while the socket is writable.
const MAX_OUTBOX_FRAMES: usize = 1024;
const MAX_OUTBOX_BYTES: usize = 1024 * 1024;

struct Queued {
    message: Wire,
    byte_len: usize,
}

struct Child {
    info: PeerInfo,
    channel: Channel,
    outbox: VecDeque<Queued>,
    outbox_bytes: usize,
    config: Arc<Config>,
    bindings: Arc<Vec<ListenerBinding>>,
    ready: bool,
    activated: bool,
    quiesced: bool,
    deadline: Instant,
    retiring: Option<Instant>,
    terminated: Option<Instant>,
    channel_closed: bool,
}
impl Child {
    fn queue(&mut self, message: Wire, poller: &Poller, logger: &Logger) {
        if self.channel_closed {
            return;
        }
        let byte_len = match message.encode() {
            Ok(bytes) => bytes.len(),
            Err(error) => {
                self.fail_channel(
                    poller,
                    logger,
                    format_args!("outbox encode failed: {error}"),
                );
                return;
            }
        };
        if self.outbox.len() >= MAX_OUTBOX_FRAMES
            || byte_len > MAX_OUTBOX_BYTES.saturating_sub(self.outbox_bytes)
        {
            // Reap can broadcast many generations' removals in one batch before
            // the event loop's regular flush. Only evict when an actual send
            // attempt cannot free enough budget, preserving FIFO and accounting.
            self.flush(poller, logger);
            if self.channel_closed {
                return;
            }
        }
        if self.outbox.len() >= MAX_OUTBOX_FRAMES {
            self.fail_channel(poller, logger, "outbox frame limit exceeded (1024 frames)");
            return;
        }
        if byte_len > MAX_OUTBOX_BYTES.saturating_sub(self.outbox_bytes) {
            self.fail_channel(poller, logger, "outbox byte limit exceeded (1048576 bytes)");
            return;
        }
        self.outbox.push_back(Queued { message, byte_len });
        self.outbox_bytes += byte_len;
    }

    fn flush(&mut self, poller: &Poller, logger: &Logger) {
        if self.channel_closed {
            return;
        }
        while let Some(queued) = self.outbox.front() {
            match self.channel.send(&queued.message, None) {
                Ok(()) => {
                    self.outbox_bytes -= self.outbox.pop_front().unwrap().byte_len;
                }
                // Preserve the complete head frame and its byte charge for retry.
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(error) => {
                    self.fail_channel(poller, logger, error);
                    break;
                }
            }
        }
    }

    fn fail_channel(&mut self, poller: &Poller, logger: &Logger, reason: impl std::fmt::Display) {
        if self.channel_closed {
            return;
        }
        self.channel_closed = true;
        self.outbox.clear();
        self.outbox_bytes = 0;
        let _ = poller.delete(self.channel.as_raw_fd());
        logger.report(
            Level::Error,
            "master",
            format_args!("master: channel failure slot={}: {reason}", self.info.slot),
        );
        // Keep tracking this child until waitpid: reaping still broadcasts its
        // identity removal and applies the normal active-generation restart policy.
        unsafe {
            libc::kill(self.info.pid, libc::SIGKILL);
        }
    }
}
struct Pending {
    generation: u64,
    logger: Logger,
    config: Arc<Config>,
    deadline: Instant,
    bindings: Arc<Vec<ListenerBinding>>,
    activating: bool,
}
struct Restart {
    at: Instant,
    generation: u64,
    config: Arc<Config>,
    bindings: Arc<Vec<ListenerBinding>>,
}
struct Master {
    peer_namespace: PeerNamespace,
    path: PathBuf,
    registry: Registry,
    config: Arc<Config>,
    logger: Logger,
    // PidFile is explicitly last: no new master until all workers are reaped.
    signals: Signals,
    poller: Poller,
    shared: Arc<SharedMemory>,
    listeners: BTreeMap<SocketAddr, TcpListener>,
    bindings: Arc<Vec<ListenerBinding>>,
    children: BTreeMap<usize, Child>,
    restarts: BTreeMap<usize, Restart>,
    failures: BTreeMap<usize, VecDeque<Instant>>,
    active: Option<u64>,
    pending: Option<Pending>,
    draining: BTreeMap<u64, Instant>,
    next_generation: u64,
    next_incarnation: u64,
    stopping: bool,
    ever_active: bool,
    deferred_reload: Option<(Arc<Config>, Logger)>,
    pid_file: PidFile,
}

pub(super) fn run(path: &Path, registry: Registry) -> Result<()> {
    require_single_thread()?;
    // Freeze the entry's CWD, not its symlink target: every reload follows the
    // current entry. PID/log relative paths retain their existing CWD semantics.
    let path = std::path::absolute(path)?;
    let (config, variables) = crate::check_with_variables(&path, &registry)?;
    let config = Arc::new(config);
    // Block control signals before the PID/lock becomes externally visible,
    // including slow log preparation. Restore the caller's mask only after the
    // master (and its workers, signalfd and PID lock) has been dropped on all exits.
    let _signal_mask = super::SignalMask::save()?;
    let signals = Signals::new()?;
    let pid_file = PidFile::acquire(&config.process.pid_file, &path)?;
    // Prepare once in the master; workers inherit the selected sinks and variable getters.
    let logger =
        LoggingModule::prepare(&config.logging, variables)?.with_context("master", None, None);
    validate_log_fds(logger.file_fds(), &pid_file, &path)?;
    let poller = Poller::new()?;
    poller.add(signals.as_raw_fd(), 0)?;
    let regions = registry.shared_plan(&config)?;
    let shared = Arc::new(SharedMemory::create_with_regions(
        config.memory.shared_bytes,
        &regions,
    )?);
    let bindings = Arc::new(registry.listener_plan(&config)?);
    let mut master = Master {
        peer_namespace: PeerNamespace::new()?,
        path,
        registry,
        config: config.clone(),
        logger: logger.clone(),
        signals,
        poller,
        shared,
        listeners: BTreeMap::new(),
        bindings,
        children: BTreeMap::new(),
        restarts: BTreeMap::new(),
        failures: BTreeMap::new(),
        active: None,
        pending: None,
        draining: BTreeMap::new(),
        next_generation: 1,
        next_incarnation: 1,
        stopping: false,
        ever_active: false,
        deferred_reload: None,
        pid_file,
    };
    master.begin_generation(config, logger)?;
    master.event_loop()
}

impl Master {
    fn begin_generation(&mut self, config: Arc<Config>, logger: Logger) -> Result<()> {
        let bindings = Arc::new(self.registry.listener_plan(&config)?);
        if self.registry.shared_plan(&config)? != self.shared.region_specs() {
            return Err("shared region layout is immutable until master restart".into());
        }
        // Encode the complete binary frame, including its header, before any fork.
        if Wire::Init(InitFrame {
            config: Box::new((*config).clone()),
            worker: WorkerIdentity {
                slot: usize::MAX,
                generation: u64::MAX,
                incarnation: u64::MAX,
            },
        })
        .encode()?
        .len()
            > crate::platform::MAX_PACKET
        {
            return Err("configuration snapshot is too large for a binary control frame".into());
        }
        // Bind new listener addresses transactionally. Existing descriptors remain open.
        let mut added = Vec::new();
        for binding in bindings.iter() {
            let socket_address = binding.address;
            if !self.listeners.contains_key(&socket_address) {
                let socket = socket2::Socket::new(
                    socket2::Domain::for_address(socket_address),
                    socket2::Type::STREAM,
                    Some(socket2::Protocol::TCP),
                )?;
                socket.set_reuse_address(true)?;
                if socket_address.is_ipv6() {
                    socket.set_only_v6(true)?;
                }
                socket.set_nonblocking(true)?;
                socket.bind(&socket_address.into())?;
                socket.listen(1024)?;
                let listener: TcpListener = socket.into();
                added.push((socket_address, listener));
            }
        }
        self.listeners.extend(added);
        // Both active and candidate log files are already open, so /proc/self/fd
        // includes their actual FD budget (do not count cloned Loggers again).
        // Also account for parent channels and temporary pre-fork listener
        // duplicates and the one temporary direct-message inbox for the new child.
        // Peer snapshots contain metadata only, never other workers' descriptors.
        // Fail before creating a partial generation under low nofile.
        let mut limit: libc::rlimit = unsafe { std::mem::zeroed() };
        if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } != 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        let open = std::fs::read_dir("/proc/self/fd")?.count();
        let needed = open
            .saturating_add(config.process.workers.saturating_mul(2))
            .saturating_add(bindings.len())
            .saturating_add(8);
        if needed as u64 > limit.rlim_cur {
            self.cleanup_listeners();
            return Err(format!(
                "RLIMIT_NOFILE too low: need approximately {needed}, soft limit {}",
                limit.rlim_cur
            )
            .into());
        }
        let generation = self.next_generation;
        self.next_generation += 1;
        self.pending = Some(Pending {
            generation,
            logger: logger.with_context("master", None, None),
            config: config.clone(),
            deadline: Instant::now() + Duration::from_millis(config.process.startup_timeout_ms),
            bindings: bindings.clone(),
            activating: false,
        });
        for _ in 0..config.process.workers {
            let slot = (0..)
                .find(|s| !self.children.contains_key(s) && !self.restarts.contains_key(s))
                .unwrap();
            self.failures.remove(&slot);
            let logger = self.pending.as_ref().unwrap().logger.clone();
            if let Err(error) =
                self.spawn(slot, generation, config.clone(), bindings.clone(), logger)
            {
                self.abort_pending(&format!("fork failed: {error}"));
                return Err(error);
            }
        }
        self.logger.report(
            Level::Info,
            "master",
            format_args!(
                "master: starting generation={generation} workers={}",
                config.process.workers
            ),
        );
        Ok(())
    }

    fn spawn(
        &mut self,
        slot: usize,
        generation: u64,
        config: Arc<Config>,
        bindings: Arc<Vec<ListenerBinding>>,
        logger: Logger,
    ) -> Result<()> {
        require_single_thread()?;
        let (parent, child) = Channel::pair()?;
        let incarnation = self.next_incarnation;
        self.next_incarnation += 1;
        // A distinct mailbox, not a duplicate of any supervisor control endpoint.
        // The parent closes its copy immediately after fork; payloads bypass master.
        let peer_inbox = self.peer_namespace.bind(slot, incarnation)?;
        let peers = self
            .children
            .values()
            .filter(|other| !other.channel_closed)
            .map(|other| other.info.clone())
            .collect();
        let mut inherited_listeners = Vec::new();
        for binding in bindings.iter() {
            inherited_listeners.push((
                binding.clone(),
                self.listeners[&binding.address].try_clone()?,
            ));
        }
        // Capture every supervisor-owned descriptor that the child must not retain.
        let mut close_fds = vec![
            parent.as_raw_fd(),
            self.signals.as_raw_fd(),
            self.poller.as_raw_fd(),
            self.pid_file.file.as_raw_fd(),
        ];
        close_fds.extend(self.children.values().map(|c| c.channel.as_raw_fd()));
        close_fds.extend(self.listeners.values().map(AsRawFd::as_raw_fd));
        for supervisor_logger in std::iter::once(&self.logger)
            .chain(self.pending.as_ref().map(|pending| &pending.logger))
            .chain(self.deferred_reload.as_ref().map(|(_, logger)| logger))
        {
            close_fds.extend(supervisor_logger.file_fds());
        }
        let close_fds = child_close_fds(&logger.file_fds(), close_fds);
        let worker_logger = logger.with_context("worker", Some(generation), Some(slot));
        let master_pid = std::process::id() as i32;
        // SAFETY: master is single-threaded, callbacks are forbidden to retain locks or
        // create threads before fork. Child never unwinds into inherited supervisor state.
        let pid = unsafe { libc::fork() };
        if pid < 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        if pid == 0 {
            for fd in close_fds {
                unsafe {
                    libc::close(fd);
                }
            }
            // A killed master must not leave workers (and inherited listeners) orphaned.
            unsafe {
                libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL);
            }
            if unsafe { libc::getppid() } != master_pid {
                unsafe {
                    libc::_exit(1);
                }
            }
            let code = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                worker::run(
                    child,
                    peers,
                    peer_inbox,
                    inherited_listeners,
                    self.shared.clone(),
                    &self.registry,
                    worker_logger.clone(),
                )
            })) {
                Ok(Ok(())) => 0,
                Ok(Err(error)) => {
                    worker_logger.report(Level::Error, "worker", format_args!("worker: {error}"));
                    1
                }
                Err(_) => {
                    worker_logger.report(Level::Error, "worker", "worker: panicked");
                    101
                }
            };
            unsafe {
                libc::_exit(code);
            }
        }
        drop(child);
        drop(peers);
        drop(peer_inbox);
        drop(inherited_listeners);
        let info = PeerInfo {
            slot,
            pid,
            generation,
            incarnation,
        };
        let deadline = Instant::now() + Duration::from_millis(config.process.startup_timeout_ms);
        self.children.insert(
            slot,
            Child {
                info: info.clone(),
                channel: parent,
                outbox: VecDeque::new(),
                outbox_bytes: 0,
                config: config.clone(),
                bindings,
                ready: false,
                activated: false,
                quiesced: false,
                deadline,
                retiring: None,
                terminated: None,
                channel_closed: false,
            },
        );
        // The table owns the child immediately, even if epoll registration later fails.
        self.poller
            .add(self.children[&slot].channel.as_raw_fd(), slot as u64 + 1)?;
        self.queue(
            slot,
            Wire::Init(InitFrame {
                config: Box::new((*config).clone()),
                worker: WorkerIdentity {
                    slot,
                    generation,
                    incarnation,
                },
            }),
        );
        let recipients: Vec<_> = self
            .children
            .keys()
            .copied()
            .filter(|s| *s != slot)
            .collect();
        for recipient in recipients {
            self.queue(recipient, Wire::AddPeer(info.clone()));
        }
        self.logger.report(Level::Info, "master", format_args!(
            "master: spawned generation={generation} slot={slot} pid={pid} incarnation={incarnation}"
        ));
        self.flush();
        Ok(())
    }

    fn queue(&mut self, slot: usize, message: Wire) {
        if let Some(child) = self.children.get_mut(&slot) {
            child.queue(message, &self.poller, &self.logger);
        }
    }
    fn flush(&mut self) {
        for child in self.children.values_mut() {
            child.flush(&self.poller, &self.logger);
        }
    }

    fn receive(&mut self, slot: usize) {
        loop {
            let packet = match self.children.get(&slot) {
                Some(c) if !c.channel_closed => c.channel.recv::<Wire>(),
                _ => return,
            };
            match packet {
                Ok(Some(packet)) => match packet.message {
                    Wire::Ready => {
                        if let Some(c) = self.children.get_mut(&slot) {
                            c.ready = true;
                            if Some(c.info.generation) == self.active && c.retiring.is_none() {
                                self.queue(slot, Wire::Activate);
                            }
                        }
                    }
                    Wire::Activated => {
                        if let Some(c) = self.children.get_mut(&slot) {
                            c.activated = true;
                        }
                    }
                    Wire::Quiesced => {
                        if let Some(c) = self.children.get_mut(&slot) {
                            if c.retiring.is_some() {
                                c.quiesced = true;
                                self.logger.report(
                                    Level::Info,
                                    "master",
                                    format_args!(
                                        "master: quiesced generation={} slot={slot}",
                                        c.info.generation
                                    ),
                                );
                            }
                        }
                    }
                    Wire::Failed(failure) => {
                        self.logger.report(
                            Level::Error,
                            "master",
                            format_args!("master: worker slot={slot} failed: {}", failure.message),
                        );
                        if let Some(c) = self.children.get(&slot) {
                            unsafe {
                                libc::kill(c.info.pid, libc::SIGKILL);
                            }
                        }
                    }
                    _ => self.logger.report(
                        Level::Warn,
                        "master",
                        format_args!("master: unexpected binary control frame from slot={slot}"),
                    ),
                },
                Ok(None) => return,
                Err(error) => {
                    if let Some(c) = self.children.get_mut(&slot) {
                        // SIGCHLD/waitpid is authoritative for process lifetime;
                        // a broken control channel is fatal regardless of exit status.
                        c.fail_channel(&self.poller, &self.logger, error);
                    }
                    return;
                }
            }
        }
    }

    fn reload(&mut self) {
        if self.stopping || self.pending.is_some() || self.deferred_reload.is_some() {
            self.logger.report(
                Level::Warn,
                "master",
                format_args!("master: reload rejected: stop/start in progress"),
            );
            return;
        }
        if self.children.values().any(|c| {
            Some(c.info.generation) != self.active
                && !self.draining.contains_key(&c.info.generation)
        }) {
            self.logger.report(
                Level::Warn,
                "master",
                format_args!("master: reload rejected: rollback cleanup in progress"),
            );
            return;
        }
        let result = (|| -> Result<()> {
            let (candidate, variables) = crate::check_with_variables(&self.path, &self.registry)?;
            let candidate = Arc::new(candidate);
            if self.registry.shared_plan(&candidate)? != self.shared.region_specs() {
                return Err("shared region layout is immutable until master restart".into());
            }
            if candidate.memory.shared_bytes != self.config.memory.shared_bytes {
                return Err("shared_bytes is immutable until master restart".into());
            }
            if candidate.process.pid_file != self.config.process.pid_file {
                return Err("pid_file is immutable until master restart".into());
            }
            // Prepare before disturbing any generation. The candidate logger owns its
            // variable snapshot, including while deferred; active workers keep the old one.
            let logger = LoggingModule::prepare(&candidate.logging, variables)?;
            validate_log_fds(logger.file_fds(), &self.pid_file, &self.path)?;
            if self.draining.len() >= candidate.process.max_draining_generations {
                match candidate.process.draining_overflow {
                    DrainingOverflow::Reject => {
                        return Err("draining generation limit reached".into());
                    }
                    DrainingOverflow::TerminateOldest => {
                        // Kill first, but keep tracking until waitpid confirms exit. Do not
                        // exceed the bound just because SIGKILL has been sent.
                        let count =
                            self.draining.len() - candidate.process.max_draining_generations + 1;
                        let oldest: Vec<_> = self.draining.keys().copied().take(count).collect();
                        for c in self
                            .children
                            .values()
                            .filter(|c| oldest.contains(&c.info.generation))
                        {
                            unsafe {
                                libc::kill(c.info.pid, libc::SIGKILL);
                            }
                        }
                        self.reap();
                        if self.draining.len() >= candidate.process.max_draining_generations {
                            // Defer this validated candidate until the oldest is reaped.
                            self.deferred_reload = Some((candidate, logger));
                            self.logger.report(Level::Warn, "master", format_args!(
                                "master: reload waiting for oldest draining generation={oldest:?}"
                            ));
                            return Ok(());
                        }
                    }
                }
            }
            self.begin_generation(candidate, logger)
        })();
        if let Err(error) = result {
            self.logger.report(
                Level::Warn,
                "master",
                format_args!("master: reload rejected: {error}"),
            );
        }
    }

    fn progress_pending(&mut self) {
        let Some(pending) = &self.pending else {
            return;
        };
        let generation = pending.generation;
        let members: Vec<_> = self
            .children
            .iter()
            .filter(|(_, c)| c.info.generation == generation)
            .map(|(s, _)| *s)
            .collect();
        if members.len() != pending.config.process.workers {
            self.abort_pending("worker exited during startup");
            return;
        }
        if Instant::now() >= pending.deadline {
            self.abort_pending("startup timeout");
            return;
        }
        if !pending.activating && members.iter().all(|s| self.children[s].ready) {
            self.pending.as_mut().unwrap().activating = true;
            for slot in &members {
                self.queue(*slot, Wire::Activate);
            }
        }
        if !members.iter().all(|s| self.children[s].activated) {
            return;
        }
        let pending = self.pending.take().unwrap();
        let previous = self.active.replace(generation);
        self.logger = pending.logger;
        self.config = pending.config;
        self.bindings = pending.bindings;
        self.ever_active = true;
        if let Some(old) = previous {
            let now = Instant::now();
            let slots: Vec<_> = self
                .children
                .iter()
                .filter(|(_, c)| c.info.generation == old)
                .map(|(s, _)| *s)
                .collect();
            if !slots.is_empty() {
                self.draining.insert(old, now);
            }
            self.restarts.retain(|_, r| r.generation != old);
            for slot in slots {
                self.retire(slot, now);
            }
        }
        self.logger.report(
            Level::Info,
            "master",
            format_args!("master: active generation={generation}"),
        );
    }

    fn retire(&mut self, slot: usize, now: Instant) {
        if let Some(c) = self.children.get_mut(&slot) {
            if c.retiring.is_some() {
                return;
            }
            c.retiring = Some(now);
            self.queue(slot, Wire::Quit);
        }
    }
    fn abort_pending(&mut self, reason: &str) {
        if let Some(pending) = self.pending.take() {
            self.logger.report(
                Level::Warn,
                "master",
                format_args!(
                    "master: rollback generation={}: {reason}",
                    pending.generation
                ),
            );
            for c in self
                .children
                .values_mut()
                .filter(|c| c.info.generation == pending.generation)
            {
                c.retiring = Some(Instant::now());
                unsafe {
                    libc::kill(c.info.pid, libc::SIGKILL);
                }
            }
        }
    }

    fn reap(&mut self) {
        // Only wait for our tracked children; do not consume unrelated library users' children.
        let slots: Vec<_> = self.children.keys().copied().collect();
        for slot in slots {
            let mut status = 0;
            let pid = self.children[&slot].info.pid;
            let rc = unsafe { libc::waitpid(pid, &mut status, libc::WNOHANG) };
            if rc == 0
                || (rc < 0 && std::io::Error::last_os_error().raw_os_error() != Some(libc::ECHILD))
            {
                continue;
            }
            let child = self.children.remove(&slot).unwrap();
            let _ = self.poller.delete(child.channel.as_raw_fd());
            self.logger.report(
                Level::Info,
                "master",
                format_args!(
                    "master: reaped generation={} slot={slot} pid={pid} status={status}",
                    child.info.generation
                ),
            );
            let recipients: Vec<_> = self.children.keys().copied().collect();
            for recipient in recipients {
                self.queue(
                    recipient,
                    Wire::RemovePeer(RemovePeerFrame {
                        peer: PeerKey {
                            slot,
                            incarnation: child.info.incarnation,
                        },
                    }),
                );
            }
            if !self.stopping
                && child.retiring.is_none()
                && Some(child.info.generation) == self.active
            {
                self.schedule_restart(slot, child.info.generation, child.config, child.bindings);
            }
        }
        self.draining.retain(|generation, _| {
            self.children
                .values()
                .any(|c| c.info.generation == *generation)
        });
        self.cleanup_listeners();
    }

    fn schedule_restart(
        &mut self,
        slot: usize,
        generation: u64,
        config: Arc<Config>,
        bindings: Arc<Vec<ListenerBinding>>,
    ) {
        let now = Instant::now();
        let policy = &config.process.restart;
        let history = self.failures.entry(slot).or_default();
        while history
            .front()
            .is_some_and(|t| now.duration_since(*t) >= Duration::from_millis(policy.window_ms))
        {
            history.pop_front();
        }
        if history.len() >= policy.max_retries as usize {
            self.logger.report(Level::Error, "master", format_args!(
                "master: restart limit exhausted slot={slot} generation={generation}; slot disabled until reload"
            ));
            return;
        }
        let delay = policy
            .backoff_ms
            .saturating_mul(1u64 << history.len().min(31))
            .min(policy.max_backoff_ms);
        history.push_back(now);
        self.restarts.insert(
            slot,
            Restart {
                at: now + Duration::from_millis(delay),
                generation,
                config,
                bindings,
            },
        );
        self.logger.report(
            Level::Warn,
            "master",
            format_args!("master: restart scheduled slot={slot} backoff_ms={delay}"),
        );
    }

    fn timers(&mut self) {
        let now = Instant::now();
        for c in self.children.values_mut() {
            if let Some(start) = c.retiring {
                let timeout = c.config.process.drain_timeout_ms;
                if c.terminated.is_none()
                    && timeout > 0
                    && now.duration_since(start) >= Duration::from_millis(timeout)
                {
                    unsafe {
                        libc::kill(c.info.pid, libc::SIGTERM);
                    }
                    c.terminated = Some(now);
                    self.logger.report(
                        Level::Warn,
                        "master",
                        format_args!("master: terminate slot={}", c.info.slot),
                    );
                }
                if c.terminated.is_some_and(|start| {
                    now.duration_since(start)
                        >= Duration::from_millis(c.config.process.kill_timeout_ms)
                }) {
                    unsafe {
                        libc::kill(c.info.pid, libc::SIGKILL);
                    }
                }
            } else if !c.activated && Some(c.info.generation) == self.active && now >= c.deadline {
                unsafe {
                    libc::kill(c.info.pid, libc::SIGKILL);
                }
            }
        }
        let due: Vec<_> = self
            .restarts
            .iter()
            .filter(|(_, r)| r.at <= now)
            .map(|(s, _)| *s)
            .collect();
        for slot in due {
            let restart = self.restarts.remove(&slot).unwrap();
            if !self.stopping && Some(restart.generation) == self.active {
                if let Err(error) = self.spawn(
                    slot,
                    restart.generation,
                    restart.config.clone(),
                    restart.bindings.clone(),
                    self.logger.clone(),
                ) {
                    self.logger.report(
                        Level::Error,
                        "master",
                        format_args!("master: respawn failed slot={slot}: {error}"),
                    );
                    if let Some(c) = self.children.get_mut(&slot) {
                        unsafe {
                            libc::kill(c.info.pid, libc::SIGKILL);
                        }
                    } else {
                        self.schedule_restart(
                            slot,
                            restart.generation,
                            restart.config,
                            restart.bindings,
                        );
                    }
                }
            }
        }
        if !self.stopping
            && self.pending.is_none()
            && self
                .deferred_reload
                .as_ref()
                .is_some_and(|(c, _)| self.draining.len() < c.process.max_draining_generations)
        {
            let (config, logger) = self.deferred_reload.take().unwrap();
            if let Err(error) = self.begin_generation(config, logger) {
                self.logger.report(
                    Level::Warn,
                    "master",
                    format_args!("master: deferred reload failed: {error}"),
                );
            }
        }
    }

    fn cleanup_listeners(&mut self) {
        self.listeners.retain(|address, _| {
            (!self.stopping && self.bindings.iter().any(|b| &b.address == address))
                || self
                    .pending
                    .as_ref()
                    .is_some_and(|p| p.bindings.iter().any(|b| &b.address == address))
                || self
                    .children
                    .values()
                    .any(|c| !c.quiesced && c.bindings.iter().any(|b| &b.address == address))
        });
    }
    fn stop(&mut self, fast: bool) {
        self.stopping = true;
        self.deferred_reload = None;
        self.restarts.clear();
        self.abort_pending("master stopping");
        let slots: Vec<_> = self.children.keys().copied().collect();
        let now = Instant::now();
        for slot in slots {
            self.retire(slot, now);
            if fast {
                let c = self.children.get_mut(&slot).unwrap();
                unsafe {
                    libc::kill(c.info.pid, libc::SIGTERM);
                }
                c.terminated = Some(now);
            }
        }
    }
    fn event_loop(&mut self) -> Result<()> {
        loop {
            self.flush();
            let events = match self.poller.wait(20) {
                Ok(v) => v,
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e.into()),
            };
            for token in events {
                if token == 0 {
                    for signal in self.signals.drain()? {
                        match signal {
                            libc::SIGHUP => self.reload(),
                            libc::SIGQUIT => self.stop(false),
                            libc::SIGTERM | libc::SIGINT => self.stop(true),
                            libc::SIGCHLD => {}
                            _ => {}
                        }
                    }
                } else {
                    self.receive((token - 1) as usize);
                }
            }
            self.reap();
            self.progress_pending();
            self.timers();
            if self.stopping && self.children.is_empty() {
                return Ok(());
            }
            if !self.ever_active && self.pending.is_none() && self.children.is_empty() {
                return Err("initial worker generation failed".into());
            }
        }
    }
}
impl Drop for Master {
    fn drop(&mut self) {
        for child in self.children.values() {
            unsafe {
                libc::kill(child.info.pid, libc::SIGKILL);
            }
        }
        for child in self.children.values() {
            loop {
                let rc = unsafe { libc::waitpid(child.info.pid, std::ptr::null_mut(), 0) };
                if rc >= 0
                    || std::io::Error::last_os_error().kind() != std::io::ErrorKind::Interrupted
                {
                    break;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct TestDir(PathBuf);
    impl TestDir {
        fn new(label: &str) -> Self {
            let unique = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            let path = std::env::temp_dir().join(format!(
                "maia-master-{label}-{}-{unique}",
                std::process::id()
            ));
            std::fs::create_dir(&path).unwrap();
            Self(path)
        }
    }
    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    // Every test Child owns an actual unreaped subprocess; no synthetic PID can
    // accidentally signal an unrelated process, even when an assertion fails.
    struct TestProcess(libc::pid_t);
    impl TestProcess {
        fn spawn() -> Self {
            // The child uses only async-signal-safe syscalls and never unwinds
            // into the multithreaded Rust test harness or inherited destructors.
            let pid = unsafe { libc::fork() };
            assert!(pid >= 0, "fork: {}", std::io::Error::last_os_error());
            if pid == 0 {
                unsafe {
                    libc::poll(std::ptr::null_mut(), 0, 10_000);
                    libc::_exit(0);
                }
            }
            Self(pid)
        }

        fn assert_killed(&mut self) {
            let mut status = 0;
            loop {
                let rc = unsafe { libc::waitpid(self.0, &mut status, 0) };
                if rc == self.0 {
                    self.0 = 0;
                    break;
                }
                assert_eq!(
                    std::io::Error::last_os_error().kind(),
                    std::io::ErrorKind::Interrupted
                );
            }
            assert!(libc::WIFSIGNALED(status));
            assert_eq!(libc::WTERMSIG(status), libc::SIGKILL);
        }
    }
    impl Drop for TestProcess {
        fn drop(&mut self) {
            if self.0 > 0 {
                unsafe {
                    libc::kill(self.0, libc::SIGKILL);
                    while libc::waitpid(self.0, std::ptr::null_mut(), 0) < 0 {
                        if std::io::Error::last_os_error().kind() != std::io::ErrorKind::Interrupted
                        {
                            break;
                        }
                    }
                }
            }
        }
    }

    fn test_child(slot: usize, poller: &Poller) -> (Child, Channel, TestProcess) {
        // Fork before opening the endpoints so the dummy process cannot retain
        // a copy and hide channel EOF from send/receive failure tests.
        let process = TestProcess::spawn();
        let (channel, peer) = Channel::pair().unwrap();
        poller.add(channel.as_raw_fd(), slot as u64 + 1).unwrap();
        let child = Child {
            info: PeerInfo {
                slot,
                pid: process.0,
                generation: 1,
                incarnation: 1,
            },
            channel,
            outbox: VecDeque::new(),
            outbox_bytes: 0,
            config: Arc::new(Config::default()),
            bindings: Arc::new(Vec::new()),
            ready: true,
            activated: true,
            quiesced: false,
            deadline: Instant::now(),
            retiring: None,
            terminated: None,
            channel_closed: false,
        };
        (child, peer, process)
    }

    fn fill_channel(channel: &Channel) -> usize {
        let mut sent = 0;
        loop {
            match channel.send(&Wire::Ready, None) {
                Ok(()) => sent += 1,
                Err(error) => {
                    assert_eq!(error.kind(), std::io::ErrorKind::WouldBlock);
                    return sent;
                }
            }
            assert!(sent < 100_000, "channel did not reach WouldBlock");
        }
    }

    fn isolated_test(name: &str) -> bool {
        const CHILD: &str = "AEG_MAIA_MASTER_OUTBOX_TEST";
        if std::env::var(CHILD).as_deref() == Ok(name) {
            return false;
        }
        // Other parallel fork tests may otherwise transiently inherit our peer
        // endpoint and hide EOF. Exec closes their CLOEXEC channels first.
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                &format!("process::master::tests::{name}"),
                "--test-threads=1",
            ])
            .env(CHILD, name)
            .status()
            .unwrap();
        assert!(status.success(), "isolated test {name} failed: {status}");
        true
    }

    #[test]
    fn startup_signals_are_blocked_before_pid_and_restore_mask_on_success_and_error() {
        let dir = TestDir::new("signals");
        let config = dir.0.join("maia.toml");
        std::fs::write(&config, "").unwrap();
        // Only this test thread's mask changes; thread-directed signals cannot
        // hit an unblocked test-harness thread. Preserve an unrelated mask bit.
        let _original = crate::process::SignalMask::save().unwrap();
        let mut baseline = crate::process::SignalMask::save().unwrap().0;
        unsafe {
            libc::sigaddset(&mut baseline, libc::SIGWINCH);
            for signal in [libc::SIGHUP, libc::SIGQUIT, libc::SIGTERM] {
                libc::sigdelset(&mut baseline, signal);
            }
            assert_eq!(
                libc::pthread_sigmask(libc::SIG_SETMASK, &baseline, std::ptr::null_mut()),
                0
            );
        }
        for fail in [false, true] {
            let result = (|| -> Result<()> {
                let _signal_mask = crate::process::SignalMask::save()?;
                let signals = Signals::new()?;
                let _pid = PidFile::acquire(&dir.0.join("master.pid"), &config)?;
                let mask = crate::process::SignalMask::save()?.0;
                for signal in [libc::SIGHUP, libc::SIGQUIT, libc::SIGTERM, libc::SIGWINCH] {
                    assert_eq!(unsafe { libc::sigismember(&mask, signal) }, 1);
                }
                for signal in [libc::SIGHUP, libc::SIGQUIT] {
                    assert_eq!(
                        unsafe { libc::pthread_kill(libc::pthread_self(), signal) },
                        0
                    );
                }
                let mut received = signals.drain()?;
                received.sort_unstable();
                assert_eq!(received, vec![libc::SIGHUP, libc::SIGQUIT]);
                if fail {
                    Err("injected startup failure".into())
                } else {
                    Ok(())
                }
            })();
            assert_eq!(result.is_err(), fail);
            let restored = crate::process::SignalMask::save().unwrap().0;
            for signal in 1..=64 {
                assert_eq!(unsafe { libc::sigismember(&restored, signal) }, unsafe {
                    libc::sigismember(&baseline, signal)
                });
            }
        }
    }

    #[test]
    fn absolute_config_entry_follows_retargeted_symlink_and_protects_current_inode() {
        use std::os::unix::fs::symlink;
        let dir = TestDir::new("config-entry");
        let first = dir.0.join("first.toml");
        let second = dir.0.join("second.toml");
        std::fs::write(&first, "[process]\nworkers = 1\n").unwrap();
        std::fs::write(&second, "[process]\nworkers = 2\n").unwrap();
        let entry = dir.0.join("current.toml");
        symlink(&first, &entry).unwrap();
        let path = std::path::absolute(&entry).unwrap();
        assert_eq!(path, entry);
        assert_ne!(path, std::fs::canonicalize(&entry).unwrap());
        assert_eq!(
            crate::check(&path, &Registry::new())
                .unwrap()
                .process
                .workers,
            1
        );
        let pid = PidFile::acquire(&dir.0.join("master.pid"), &path).unwrap();
        std::fs::remove_file(&entry).unwrap();
        symlink(&second, &entry).unwrap();
        let candidate = crate::check(&path, &Registry::new()).unwrap();
        assert_eq!(candidate.process.workers, 2);
        assert_eq!(
            candidate.process.pid_file,
            Config::default().process.pid_file
        );
        let current = std::fs::File::open(&second).unwrap();
        assert!(validate_log_fds(vec![current.as_raw_fd()], &pid, &path).is_err());
        let old = std::fs::File::open(&first).unwrap();
        validate_log_fds(vec![old.as_raw_fd()], &pid, &path).unwrap();
    }

    #[test]
    fn full_channel_preserves_fifo_identity_and_byte_counts_until_successful_flush() {
        if isolated_test(
            "full_channel_preserves_fifo_identity_and_byte_counts_until_successful_flush",
        ) {
            return;
        }
        let poller = Poller::new().unwrap();
        let logger = Logger::open(&Config::default().logging).unwrap();
        let (mut child, peer, _process) = test_child(0, &poller);
        let filled = fill_channel(&child.channel);
        let old = PeerInfo {
            slot: 7,
            pid: child.info.pid,
            generation: 3,
            incarnation: 10,
        };
        let new = PeerInfo {
            generation: 4,
            incarnation: 11,
            ..old.clone()
        };
        let mut expected = Vec::new();
        // Three 256-worker topology bursts fit, including generation/identity
        // replacement and a final lifecycle frame, even with a full real socket.
        for _ in 0..256 {
            for message in [
                Wire::AddPeer(old.clone()),
                Wire::RemovePeer(RemovePeerFrame {
                    peer: PeerKey {
                        slot: 7,
                        incarnation: 10,
                    },
                }),
                Wire::AddPeer(new.clone()),
            ] {
                expected.push(message.encode().unwrap());
                child.queue(message, &poller, &logger);
            }
        }
        expected.push(Wire::Quit.encode().unwrap());
        child.queue(Wire::Quit, &poller, &logger);
        let charged = expected.iter().map(Vec::len).sum::<usize>();
        child.flush(&poller, &logger);
        assert!(!child.channel_closed);
        assert_eq!(child.outbox.len(), expected.len());
        assert_eq!(child.outbox_bytes, charged);
        for _ in 0..filled {
            assert!(matches!(
                peer.recv::<Wire>().unwrap().unwrap().message,
                Wire::Ready
            ));
        }
        let mut received = Vec::new();
        for _ in 0..expected.len() {
            if child.outbox.is_empty() {
                break;
            }
            let before = child.outbox_bytes;
            child.flush(&poller, &logger);
            assert!(child.outbox_bytes < before);
            assert_eq!(
                child.outbox_bytes,
                child
                    .outbox
                    .iter()
                    .map(|frame| frame.byte_len)
                    .sum::<usize>()
            );
            while let Some(packet) = peer.recv::<Wire>().unwrap() {
                received.push(packet.message.encode().unwrap());
            }
        }
        assert!(child.outbox.is_empty());
        assert_eq!(child.outbox_bytes, 0);
        assert_eq!(received, expected);
    }

    #[test]
    fn writable_channel_flushes_at_frame_and_byte_limits_before_rejecting() {
        use crate::ipc::FailureFrame;
        if isolated_test("writable_channel_flushes_at_frame_and_byte_limits_before_rejecting") {
            return;
        }
        let poller = Poller::new().unwrap();
        let logger = Logger::open(&Config::default().logging).unwrap();
        for byte_limit in [false, true] {
            let (mut child, peer, _process) = test_child(0, &poller);
            let mut messages = Vec::new();
            if byte_limit {
                let overhead = Wire::Failed(FailureFrame {
                    message: String::new(),
                })
                .encode()
                .unwrap()
                .len();
                for _ in 0..MAX_OUTBOX_BYTES / crate::platform::MAX_PACKET {
                    messages.push(Wire::Failed(FailureFrame {
                        message: "x".repeat(crate::platform::MAX_PACKET - overhead),
                    }));
                }
                messages.push(Wire::Quit);
            } else {
                // In particular, the 1025th broadcast must try the writable
                // socket instead of killing a healthy recipient at queue cap.
                for incarnation in 0..=MAX_OUTBOX_FRAMES {
                    messages.push(Wire::RemovePeer(RemovePeerFrame {
                        peer: PeerKey {
                            slot: 7,
                            incarnation: incarnation as u64,
                        },
                    }));
                }
            }
            let expected: Vec<_> = messages
                .iter()
                .map(|message| message.encode().unwrap())
                .collect();
            for message in messages {
                child.queue(message, &poller, &logger);
            }
            assert!(!child.channel_closed);
            assert!(child.outbox.len() < expected.len());
            assert!(child.outbox.len() <= MAX_OUTBOX_FRAMES);
            assert!(child.outbox_bytes <= MAX_OUTBOX_BYTES);
            let mut received = Vec::new();
            loop {
                while let Some(packet) = peer.recv::<Wire>().unwrap() {
                    received.push(packet.message.encode().unwrap());
                }
                if child.outbox.is_empty() {
                    break;
                }
                let before = child.outbox_bytes;
                child.flush(&poller, &logger);
                assert!(!child.channel_closed);
                assert!(child.outbox_bytes < before);
                assert_eq!(
                    child.outbox_bytes,
                    child
                        .outbox
                        .iter()
                        .map(|frame| frame.byte_len)
                        .sum::<usize>()
                );
            }
            assert_eq!(child.outbox_bytes, 0);
            assert_eq!(received, expected);
        }
    }

    #[test]
    fn outbox_frame_overflow_kills_only_congested_child_and_logs_once() {
        if isolated_test("outbox_frame_overflow_kills_only_congested_child_and_logs_once") {
            return;
        }
        let dir = TestDir::new("outbox-overflow");
        let mut log_config = Config::default().logging;
        log_config.directory = dir.0.clone();
        log_config.outputs.error = vec!["file:failure.log".into()];
        let logger = Logger::open(&log_config).unwrap();
        let mut poller = Poller::new().unwrap();
        let (mut stalled, stalled_peer, mut stalled_process) = test_child(0, &poller);
        let (mut healthy, healthy_peer, healthy_process) = test_child(1, &poller);
        fill_channel(&stalled.channel);
        for _ in 0..MAX_OUTBOX_FRAMES {
            stalled.queue(Wire::Activate, &poller, &logger);
        }
        stalled.flush(&poller, &logger);
        assert!(!stalled.channel_closed);
        assert_eq!(stalled.outbox.len(), MAX_OUTBOX_FRAMES);
        // Make the fd readable to prove failure removes it from epoll.
        stalled_peer.send(&Wire::Activated, None).unwrap();
        assert_eq!(poller.wait(0).unwrap(), vec![1]);
        stalled.queue(Wire::Quit, &poller, &logger);
        assert!(stalled.channel_closed);
        assert!(stalled.outbox.is_empty());
        assert_eq!(stalled.outbox_bytes, 0);
        assert!(poller.wait(0).unwrap().is_empty());
        stalled.queue(Wire::Quit, &poller, &logger);
        stalled.flush(&poller, &logger);
        stalled.fail_channel(&poller, &logger, "duplicate failure");
        assert_eq!(
            std::fs::read_to_string(dir.0.join("failure.log"))
                .unwrap()
                .lines()
                .count(),
            1
        );
        healthy.queue(Wire::Activate, &poller, &logger);
        healthy.flush(&poller, &logger);
        assert!(matches!(
            healthy_peer.recv::<Wire>().unwrap().unwrap().message,
            Wire::Activate
        ));
        assert!(!healthy.channel_closed);
        assert_eq!(
            unsafe { libc::waitpid(healthy_process.0, std::ptr::null_mut(), libc::WNOHANG) },
            0
        );
        stalled_process.assert_killed();
    }

    #[test]
    fn outbox_byte_overflow_encode_failure_and_send_failure_clear_all_accounting() {
        use crate::ipc::FailureFrame;
        if isolated_test(
            "outbox_byte_overflow_encode_failure_and_send_failure_clear_all_accounting",
        ) {
            return;
        }
        let poller = Poller::new().unwrap();
        let logger = Logger::open(&Config::default().logging).unwrap();
        for failure in ["bytes", "encode", "send"] {
            let (mut child, peer, mut process) = test_child(0, &poller);
            if failure == "bytes" {
                // Byte exhaustion is fatal only after a genuine WouldBlock; a
                // writable socket must get its chance to flush the queued data.
                fill_channel(&child.channel);
                let overhead = Wire::Failed(FailureFrame {
                    message: String::new(),
                })
                .encode()
                .unwrap()
                .len();
                for _ in 0..MAX_OUTBOX_BYTES / crate::platform::MAX_PACKET {
                    child.queue(
                        Wire::Failed(FailureFrame {
                            message: "x".repeat(crate::platform::MAX_PACKET - overhead),
                        }),
                        &poller,
                        &logger,
                    );
                }
                assert_eq!(child.outbox_bytes, MAX_OUTBOX_BYTES);
                assert!(!child.channel_closed);
                assert!(child.outbox.len() < MAX_OUTBOX_FRAMES);
                child.queue(Wire::Quit, &poller, &logger);
            } else if failure == "encode" {
                child.queue(Wire::Activate, &poller, &logger);
                child.queue(
                    Wire::Failed(FailureFrame {
                        message: "x".repeat(crate::platform::MAX_PACKET),
                    }),
                    &poller,
                    &logger,
                );
            } else {
                child.queue(Wire::Activate, &poller, &logger);
                drop(peer);
                child.flush(&poller, &logger);
            }
            assert!(child.channel_closed, "{failure}");
            assert!(child.outbox.is_empty(), "{failure}");
            assert_eq!(child.outbox_bytes, 0, "{failure}");
            process.assert_killed();
        }
    }

    #[test]
    fn child_descriptor_cleanup_preserves_selected_logs_and_deduplicates() {
        // Active + pending + deferred snapshots can repeat shared file handles.
        // A candidate worker preserves its own logs and discards the active logs.
        assert_eq!(
            child_close_fds(&[12, 14], vec![9, 7, 12, 11, 9, 14, 12, 13, 11]),
            vec![7, 9, 11, 13]
        );
        // A respawn of the active generation does the inverse, even mid-reload.
        assert_eq!(
            child_close_fds(&[9, 11], vec![9, 7, 12, 11, 9, 14, 12, 13, 11]),
            vec![7, 12, 13, 14]
        );
        assert_eq!(child_close_fds(&[], vec![5, 3, 5]), vec![3, 5]);
    }

    #[test]
    fn logger_files_reject_pid_and_config_inodes_including_aliases() {
        use std::{fs::OpenOptions, os::unix::fs::symlink, time::SystemTime};
        let unique = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let dir =
            std::env::temp_dir().join(format!("maia-log-inodes-{}-{unique}", std::process::id()));
        std::fs::create_dir(&dir).unwrap();
        let pid_path = dir.join("master.pid");
        let config_path = dir.join("maia.toml");
        std::fs::write(&pid_path, "123\n").unwrap();
        std::fs::write(&config_path, "# preserved configuration\n").unwrap();
        let pid_file = PidFile {
            file: OpenOptions::new()
                .read(true)
                .write(true)
                .open(&pid_path)
                .unwrap(),
        };
        for (label, protected) in [("pid", &pid_path), ("config", &config_path)] {
            let hard = dir.join(format!("{label}.hard"));
            let symbolic = dir.join(format!("{label}.symlink"));
            std::fs::hard_link(protected, &hard).unwrap();
            symlink(protected, &symbolic).unwrap();
            for alias in [protected, &hard, &symbolic] {
                let log = OpenOptions::new().append(true).open(alias).unwrap();
                let error =
                    validate_log_fds(vec![log.as_raw_fd()], &pid_file, &config_path).unwrap_err();
                assert!(error.to_string().contains(if label == "pid" {
                    "PID file"
                } else {
                    "configuration file"
                }));
            }
        }
        let separate = OpenOptions::new()
            .create_new(true)
            .append(true)
            .open(dir.join("runtime.log"))
            .unwrap();
        validate_log_fds(vec![separate.as_raw_fd()], &pid_file, &config_path).unwrap();
        validate_log_fds(Vec::new(), &pid_file, &config_path).unwrap();
        assert_eq!(std::fs::read_to_string(&pid_path).unwrap(), "123\n");
        assert_eq!(
            std::fs::read_to_string(&config_path).unwrap(),
            "# preserved configuration\n"
        );
        drop(separate);
        drop(pid_file);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
