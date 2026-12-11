use super::{PidFile, Result, protocol::Wire, require_single_thread, worker};
use crate::{
    config::{Config, DrainingOverflow},
    memory::SharedMemory,
    module::{PeerInfo, Registry},
    net::ListenerBinding,
    platform::{Channel, Poller, Signals},
};
use std::{
    collections::{BTreeMap, VecDeque},
    net::{SocketAddr, TcpListener},
    os::fd::{AsRawFd, BorrowedFd, OwnedFd},
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};

fn duplicate(fd: i32) -> std::io::Result<OwnedFd> {
    // SAFETY: caller retains ownership for the duration of this duplication.
    unsafe { BorrowedFd::borrow_raw(fd) }.try_clone_to_owned()
}

struct Outbound {
    message: Wire,
    fd: Option<(usize, u64)>,
}
struct Child {
    info: PeerInfo,
    channel: Channel,
    outbox: VecDeque<Outbound>,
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
struct Pending {
    generation: u64,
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
    path: PathBuf,
    registry: Registry,
    config: Arc<Config>,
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
    deferred_reload: Option<Arc<Config>>,
    pid_file: PidFile,
}

pub(super) fn run(path: &Path, registry: Registry) -> Result<()> {
    require_single_thread()?;
    let config = Arc::new(crate::check(path, &registry)?);
    let pid_file = PidFile::acquire(&config.process.pid_file)?;
    let _signal_mask = super::SignalMask::save()?;
    let signals = Signals::new()?;
    let poller = Poller::new()?;
    poller.add(signals.as_raw_fd(), 0)?;
    let regions = registry.shared_plan(&config)?;
    let shared = Arc::new(SharedMemory::create_with_regions(
        config.memory.shared_bytes,
        &regions,
    )?);
    let bindings = Arc::new(registry.listener_plan(&config)?);
    let mut master = Master {
        path: std::fs::canonicalize(path)?,
        registry,
        config: config.clone(),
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
    master.begin_generation(config)?;
    master.event_loop()
}

impl Master {
    fn begin_generation(&mut self, config: Arc<Config>) -> Result<()> {
        let bindings = Arc::new(self.registry.listener_plan(&config)?);
        if self.registry.shared_plan(&config)? != self.shared.region_specs() {
            return Err("shared region layout is immutable until master restart".into());
        }
        // The config snapshot must fit a single seqpacket, including wire metadata.
        if serde_json::to_vec(&Wire::Init {
            config: (*config).clone(),
            slot: 0,
            generation: u64::MAX,
            incarnation: u64::MAX,
        })?
        .len()
            + 64
            > crate::platform::MAX_PACKET
        {
            return Err("configuration snapshot is too large for a control packet".into());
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
        // Account for parent channels and the temporary pre-fork peer/listener
        // duplicates. Fail before creating a partial generation under low nofile.
        let mut limit: libc::rlimit = unsafe { std::mem::zeroed() };
        if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } != 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        let open = std::fs::read_dir("/proc/self/fd")?.count();
        let needed = open
            .saturating_add(self.children.len())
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
            if let Err(error) = self.spawn(slot, generation, config.clone(), bindings.clone()) {
                self.abort_pending(&format!("fork failed: {error}"));
                return Err(error);
            }
        }
        eprintln!(
            "master: starting generation={generation} workers={}",
            config.process.workers
        );
        Ok(())
    }

    fn spawn(
        &mut self,
        slot: usize,
        generation: u64,
        config: Arc<Config>,
        bindings: Arc<Vec<ListenerBinding>>,
    ) -> Result<()> {
        require_single_thread()?;
        let (parent, child) = Channel::pair()?;
        let incarnation = self.next_incarnation;
        self.next_incarnation += 1;
        let mut peers = Vec::new();
        for other in self.children.values() {
            if !other.channel_closed {
                peers.push((other.info.clone(), duplicate(other.channel.as_raw_fd())?));
            }
        }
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
                    inherited_listeners,
                    self.shared.clone(),
                    &self.registry,
                )
            })) {
                Ok(Ok(())) => 0,
                Ok(Err(error)) => {
                    eprintln!("worker: {error}");
                    1
                }
                Err(_) => 101,
            };
            unsafe {
                libc::_exit(code);
            }
        }
        drop(child);
        drop(peers);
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
            Wire::Init {
                config: (*config).clone(),
                slot,
                generation,
                incarnation,
            },
            None,
        );
        let recipients: Vec<_> = self
            .children
            .keys()
            .copied()
            .filter(|s| *s != slot)
            .collect();
        for recipient in recipients {
            self.queue(
                recipient,
                Wire::AddPeer(info.clone()),
                Some((slot, incarnation)),
            );
        }
        eprintln!(
            "master: spawned generation={generation} slot={slot} pid={pid} incarnation={incarnation}"
        );
        self.flush();
        Ok(())
    }

    fn queue(&mut self, slot: usize, message: Wire, fd: Option<(usize, u64)>) {
        if let Some(child) = self.children.get_mut(&slot) {
            child.outbox.push_back(Outbound { message, fd });
        }
    }
    fn flush(&mut self) {
        // Borrow live descriptors only while sending, never duplicate one per queued
        // topology update (which grows quadratically and exhausts RLIMIT_NOFILE).
        let descriptors: BTreeMap<_, _> = self
            .children
            .values()
            .map(|c| ((c.info.slot, c.info.incarnation), c.channel.as_raw_fd()))
            .collect();
        for child in self.children.values_mut() {
            if child.channel_closed {
                continue;
            }
            while let Some(item) = child.outbox.front() {
                let fd = match item.fd {
                    Some(key) => match descriptors.get(&key) {
                        Some(fd) => Some(*fd),
                        None => {
                            child.outbox.pop_front();
                            continue;
                        }
                    },
                    None => None,
                };
                match child.channel.send(&item.message, fd) {
                    Ok(()) => {
                        child.outbox.pop_front();
                    }
                    Err(e)
                        if e.kind() == std::io::ErrorKind::WouldBlock
                            || e.raw_os_error() == Some(libc::ETOOMANYREFS) =>
                    {
                        break;
                    }
                    Err(error) => {
                        eprintln!("master: channel failure slot={}: {error}", child.info.slot);
                        child.channel_closed = true;
                        child.outbox.clear();
                        let _ = self.poller.delete(child.channel.as_raw_fd());
                        unsafe {
                            libc::kill(child.info.pid, libc::SIGKILL);
                        }
                        break;
                    }
                }
            }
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
                                self.queue(slot, Wire::Activate, None);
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
                                eprintln!(
                                    "master: quiesced generation={} slot={slot}",
                                    c.info.generation
                                );
                            }
                        }
                    }
                    Wire::Failed(error) => {
                        eprintln!("master: worker slot={slot} failed: {error}");
                        if let Some(c) = self.children.get(&slot) {
                            unsafe {
                                libc::kill(c.info.pid, libc::SIGKILL);
                            }
                        }
                    }
                    _ => eprintln!("master: unexpected control frame from slot={slot}"),
                },
                Ok(None) => return,
                Err(_) => {
                    if let Some(c) = self.children.get_mut(&slot) {
                        c.channel_closed = true;
                        c.outbox.clear();
                        let _ = self.poller.delete(c.channel.as_raw_fd());
                        // Peer writers may retain this endpoint, so EOF is not a liveness
                        // detector. SIGCHLD/waitpid is authoritative. A broken channel is fatal.
                        unsafe {
                            libc::kill(c.info.pid, libc::SIGKILL);
                        }
                    }
                    return;
                }
            }
        }
    }

    fn reload(&mut self) {
        if self.stopping || self.pending.is_some() || self.deferred_reload.is_some() {
            eprintln!("master: reload rejected: stop/start in progress");
            return;
        }
        if self.children.values().any(|c| {
            Some(c.info.generation) != self.active
                && !self.draining.contains_key(&c.info.generation)
        }) {
            eprintln!("master: reload rejected: rollback cleanup in progress");
            return;
        }
        let result = (|| -> Result<()> {
            let candidate = Arc::new(crate::check(&self.path, &self.registry)?);
            if self.registry.shared_plan(&candidate)? != self.shared.region_specs() {
                return Err("shared region layout is immutable until master restart".into());
            }
            if candidate.memory.shared_bytes != self.config.memory.shared_bytes {
                return Err("shared_bytes is immutable until master restart".into());
            }
            if candidate.process.pid_file != self.config.process.pid_file {
                return Err("pid_file is immutable until master restart".into());
            }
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
                            self.deferred_reload = Some(candidate);
                            eprintln!(
                                "master: reload waiting for oldest draining generation={oldest:?}"
                            );
                            return Ok(());
                        }
                    }
                }
            }
            self.begin_generation(candidate)
        })();
        if let Err(error) = result {
            eprintln!("master: reload rejected: {error}");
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
                self.queue(*slot, Wire::Activate, None);
            }
        }
        if !members.iter().all(|s| self.children[s].activated) {
            return;
        }
        let pending = self.pending.take().unwrap();
        let previous = self.active.replace(generation);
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
        eprintln!("master: active generation={generation}");
    }

    fn retire(&mut self, slot: usize, now: Instant) {
        if let Some(c) = self.children.get_mut(&slot) {
            if c.retiring.is_some() {
                return;
            }
            c.retiring = Some(now);
            self.queue(slot, Wire::Quit, None);
        }
    }
    fn abort_pending(&mut self, reason: &str) {
        if let Some(pending) = self.pending.take() {
            eprintln!(
                "master: rollback generation={}: {reason}",
                pending.generation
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
            eprintln!(
                "master: reaped generation={} slot={slot} pid={pid} status={status}",
                child.info.generation
            );
            let recipients: Vec<_> = self.children.keys().copied().collect();
            for recipient in recipients {
                self.queue(
                    recipient,
                    Wire::RemovePeer {
                        slot,
                        incarnation: child.info.incarnation,
                    },
                    None,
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
            eprintln!(
                "master: restart limit exhausted slot={slot} generation={generation}; slot disabled until reload"
            );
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
        eprintln!("master: restart scheduled slot={slot} backoff_ms={delay}");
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
                    eprintln!("master: terminate slot={}", c.info.slot);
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
                ) {
                    eprintln!("master: respawn failed slot={slot}: {error}");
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
                .is_some_and(|c| self.draining.len() < c.process.max_draining_generations)
        {
            let config = self.deferred_reload.take().unwrap();
            if let Err(error) = self.begin_generation(config) {
                eprintln!("master: deferred reload failed: {error}");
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
