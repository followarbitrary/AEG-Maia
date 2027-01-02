use super::{
    PidFile, Result,
    protocol::{FailureFrame, PeerKey, RemovePeerFrame, Wire, WorkerIdentity},
    worker,
};
#[path = "logs.rs"]
mod logs;
#[path = "status.rs"]
pub(super) mod status;
use status::{ReloadMode, ReloadResult};
#[path = "upgrade.rs"]
mod upgrade;
use crate::{
    config::{Config, ConfigFingerprint, ConfigSource, DrainingOverflow},
    ipc::EncodedControl,
    logging::{Level, Logger, LoggingModule},
    memory::SharedMemory,
    module::{PeerInfo, QuicReceiveQueues, Registry, UdpPolicy, UdpReceivePlan},
    net::{ListenerBinding, tls::TlsContextManager},
    timer::{DispatchBudget, TimerId, TimerService},
};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    net::{SocketAddr, TcpListener, UdpSocket},
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
#[cfg(target_os = "linux")]
use {
    super::require_single_thread,
    crate::{
        peer::linux::PeerNamespace,
        platform::{Channel, Poller, Signals, reset_worker_signals},
    },
    std::os::{
        fd::{AsRawFd, RawFd},
        unix::fs::MetadataExt,
    },
};
#[cfg(windows)]
use {
    super::{Poller, validate_logs},
    crate::platform::windows::{Channel, Job, Namespace as PeerNamespace},
};

// A forked child exits with _exit and never drops the inherited Master stack.
// Close each unselected descriptor exactly once, but preserve the selected
// logger even when its cloned handles also appear in the supervisor's fields.
#[cfg(target_os = "linux")]
fn child_close_fds(selected_log_fds: &[RawFd], mut supervisor_fds: Vec<RawFd>) -> Vec<RawFd> {
    supervisor_fds.retain(|fd| !selected_log_fds.contains(fd));
    supervisor_fds.sort_unstable();
    supervisor_fds.dedup();
    supervisor_fds
}

// Child only. Keep the control endpoint alive until pending diagnostics
// are flushed. A Failed frame or EOF permits the master to kill us.
pub(super) fn run_worker(
    channel: &Channel,
    logger: Logger,
    run: impl FnOnce(Logger) -> Result<worker::Exit>,
) -> i32 {
    #[cfg(target_os = "linux")]
    let writer = reset_worker_signals().and_then(|()| logger.with_worker_writer());
    #[cfg(windows)]
    let writer = logger.with_worker_writer();
    let (logger, writer) = match writer {
        Ok(worker) => worker,
        Err(error) => {
            // The writer is unavailable. Only the nonblocking control
            // channel can safely report initialization failure here.
            let _ = channel.send(
                &Wire::Failed(FailureFrame {
                    message: format!("worker initialization: {error}"),
                }),
                None,
            );
            return 1;
        }
    };
    let mut failure = None;
    let code = match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| run(logger.clone())))
    {
        Ok(Ok(worker::Exit::Drained)) => 0,
        Ok(Ok(worker::Exit::StartFailed(frame))) => {
            logger.report(
                Level::Error,
                "worker",
                format_args!("worker: {}", frame.message),
            );
            failure = Some(frame);
            1
        }
        Ok(Err(error)) => {
            logger.report(Level::Error, "worker", format_args!("worker: {error}"));
            1
        }
        Err(_) => {
            logger.report(Level::Error, "worker", "worker: panicked");
            101
        }
    };
    drop(writer);
    if let Some(frame) = failure {
        let _ = channel.send(&Wire::Failed(frame), None);
    }
    code
}

// Compare opened files, not names: hard links and symlinks must not turn the
// PID file or current configuration into log text. Opening never writes or truncates.
#[cfg(target_os = "linux")]
fn validate_logs(logger: &Logger, pid: &PidFile, configs: &[ConfigSource]) -> Result<()> {
    validate_log_fds(logger.file_fds(), pid, configs)
}

#[cfg(target_os = "linux")]
fn validate_log_fds(
    log_fds: Vec<RawFd>,
    pid_file: &PidFile,
    configs: &[ConfigSource],
) -> Result<()> {
    let pid_metadata = pid_file.file.metadata()?;
    for fd in log_fds {
        let mut metadata: libc::stat = unsafe { std::mem::zeroed() };
        if unsafe { libc::fstat(fd, &mut metadata) } != 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        if metadata.st_dev == pid_metadata.dev() && metadata.st_ino == pid_metadata.ino() {
            return Err("logging file must not refer to the PID file".into());
        }
        if configs
            .iter()
            .any(|source| source.id == (metadata.st_dev, metadata.st_ino))
        {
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

// Only this process drives this queue. Callbacks never signal/fork or borrow
// Master: they publish an identity-tagged action, handled after dispatch returns.
type SupervisorInbox = Arc<Mutex<VecDeque<SupervisorEvent>>>;

#[derive(Clone)]
enum SupervisorAction {
    PendingStartup(u64),
    ChildStartup(PeerInfo),
    Drain(PeerInfo),
    Kill(PeerInfo),
    Restart(PeerInfo),
}

struct SupervisorEvent {
    timer: TimerId,
    action: SupervisorAction,
}

fn schedule_supervisor(
    timers: &TimerService,
    inbox: &SupervisorInbox,
    deadline: Instant,
    action: SupervisorAction,
) -> TimerId {
    let inbox = inbox.clone();
    timers
        .schedule_at(deadline, move |timer| {
            inbox
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .push_back(SupervisorEvent {
                    timer,
                    action: action.clone(),
                });
        })
        // Config validates the bounded millisecond timeouts before any fork;
        // the private service remains open until Master::drop.
        .expect("validated supervisor deadline on an open timer service")
}

fn cancel_timer(timers: &TimerService, timer: &mut Option<TimerId>) {
    if let Some(timer) = timer.take() {
        timers.cancel(timer);
    }
}

// Keep TLS bound to the same generation as the listener assignments, even
// while deferred or awaiting a same-slot restart. No key material goes over IPC.
#[cfg(target_os = "linux")]
type GenerationTls = TlsContextManager;
#[cfg(windows)]
type GenerationTls = [u8; 32];

fn generation_tls(contexts: TlsContextManager) -> GenerationTls {
    #[cfg(target_os = "linux")]
    {
        contexts
    }
    #[cfg(windows)]
    {
        contexts.certificate_digest()
    }
}

type UdpGroups = BTreeMap<SocketAddr, Vec<UdpSocket>>;

struct UdpAssignment {
    binding: ListenerBinding,
    queue: usize,
    quic: bool,
}

impl UdpAssignment {
    fn socket(&self) -> (SocketAddr, usize) {
        (self.binding.address, self.queue)
    }

    fn key(&self) -> ((SocketAddr, usize), &str) {
        (self.socket(), &self.binding.module)
    }
}

/// Freeze UDP assignments alongside listener declarations. Supervisor slots
/// span generations, so even the first worker may be far from slot zero.
/// A replacement for the same slot always inherits the same assignments.
#[derive(Default)]
struct Bindings {
    // Keep input identities until the last worker of this generation exits.
    sources: Vec<ConfigSource>,
    // Resolved once from the supervisor mask in generation-local order.
    cpus: BTreeMap<usize, usize>,
    tls: GenerationTls,
    tcp: Vec<ListenerBinding>,
    // The legacy grant and relay protocols index only this vector.
    udp: BTreeMap<usize, Vec<UdpAssignment>>,
    #[cfg(target_os = "linux")]
    managed_cpus: usize,
    managed_udp: BTreeMap<usize, Vec<UdpAssignment>>,
    managed: BTreeMap<SocketAddr, crate::net::udp::ManagedUdp>,
    slots: Vec<usize>,
    // Includes an explicit one-queue group and the shared Windows mode.
    plain_groups: BTreeSet<SocketAddr>,
    udp_queues: BTreeMap<SocketAddr, usize>,
    // Anonymous and private to this generation. Each worker counts its
    // undrained multi-queue QUIC endpoints in one dense slot.
    #[cfg(target_os = "linux")]
    udp_activity: Option<Arc<SharedMemory>>,
    // Stable across same-generation respawn. The public routing label is
    // opaque, independent of the worker's slot, PID and incarnation.
    udp_labels: std::hash::RandomState,
}

#[cfg(target_os = "linux")]
fn descriptor_usage() -> std::io::Result<(usize, libc::rlim_t)> {
    // SAFETY: both fields are integers. getrlimit writes to a live rlimit.
    let mut limit: libc::rlimit = unsafe { std::mem::zeroed() };
    if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok((super::policy::descriptor_budget_used()?, limit.rlim_cur))
}

/// Reserve only for a single QUIC address. Each extra socket costs both
/// descriptors and per-reader buffers, even before a later scale-out.
#[cfg(target_os = "linux")]
fn automatic_quic_queues(config: &Config, workers: usize, tcp: usize, plain_udp: usize) -> usize {
    let limits = config.process.worker_limits;
    if workers >= 4 || limits.nofile.is_some() || limits.address_space_bytes.is_some() {
        return workers;
    }
    // SAFETY: both fields are integers. getrlimit writes to a live rlimit.
    let mut memory: libc::rlimit = unsafe { std::mem::zeroed() };
    if unsafe { libc::getrlimit(libc::RLIMIT_AS, &mut memory) } != 0
        || memory.rlim_cur != libc::RLIM_INFINITY
    {
        return workers;
    }
    let Ok((open, soft)) = descriptor_usage() else {
        return workers;
    };
    let cpus = std::thread::available_parallelism()
        .map(usize::from)
        .unwrap_or(1);
    budget_quic_queues(
        config,
        workers,
        tcp,
        plain_udp,
        cpus,
        soft.saturating_sub(open as u64),
    )
}

#[cfg(target_os = "linux")]
fn budget_quic_queues(
    config: &Config,
    workers: usize,
    tcp: usize,
    plain_udp: usize,
    cpus: usize,
    available_fds: u64,
) -> usize {
    // Keep the current generation balanced. A spare queue on only one
    // worker would give it twice as many flows as its peers.
    let queues = cpus.min(4) / workers * workers;
    if queues <= workers
        || queues / workers + (plain_udp + 1).div_ceil(workers) > crate::ipc::MAX_COLLECTION_ITEMS
    {
        return workers;
    }
    // Reserve enough for a forced reload with the same configuration.
    // Current log files are already open. Each distinct path is reopened
    // once by the candidate, even when several levels share it.
    let outputs = &config.logging.outputs;
    let log_fds = [
        &outputs.trace,
        &outputs.debug,
        &outputs.info,
        &outputs.warn,
        &outputs.error,
    ]
    .into_iter()
    .flatten()
    .filter_map(|sink| sink.strip_prefix("file:"))
    .map(|path| config.logging.resolve_file_path(path))
    .collect::<BTreeSet<_>>()
    .len();
    // Count all binds as new, pre-fork listener duplicates, the control
    // channel budget of both generations and begin_generation's headroom.
    let needed = 2 * (tcp + plain_udp) + queues + queues / workers + 4 * workers + log_fds + 8;
    if needed as u64 > available_fds {
        workers
    } else {
        queues
    }
}

impl Bindings {
    fn managed_layout(&self, slot: usize, bank: usize) -> Option<super::udp::Layout> {
        // Workers without a physical queue still join the generation barrier.
        if self.managed.is_empty() {
            return None;
        }
        Some(super::udp::Layout {
            reader: self
                .slots
                .iter()
                .position(|&s| s == slot)
                .expect("planned worker slot"),
            workers: self.slots.len(),
            bank,
            sockets: self
                .managed_udp
                .get(&slot)
                .into_iter()
                .flatten()
                .map(|a| (a.binding.clone(), a.queue))
                .collect(),
        })
    }

    #[cfg(target_os = "linux")]
    fn udp_count(&self, slot: usize) -> usize {
        self.udp.get(&slot).map_or(0, Vec::len) + self.managed_udp.get(&slot).map_or(0, Vec::len)
    }

    fn check_managed_reload(&self, next: &Self) -> Result<()> {
        if self.managed.len() != next.managed.len() {
            return Err("changing managed UDP listeners requires a master restart".into());
        }
        for (&address, current) in &self.managed {
            if !next
                .managed
                .get(&address)
                .is_some_and(|new| current.compatible(new))
            {
                return Err(format!(
                    "changing managed UDP listener {address} or its layout requires a master restart"
                ).into());
            }
        }
        // Every managed address has queue zero on the first generation-local
        // worker, on both platforms. Compare by address, not declaration order.
        let identities = |plan: &Self| {
            plan.slots
                .first()
                .and_then(|slot| plan.managed_udp.get(slot))
                .into_iter()
                .flatten()
                .filter(|a| a.queue == 0)
                .map(|a| (a.binding.address, a.binding.clone()))
                .collect::<BTreeMap<_, _>>()
        };
        if identities(self) != identities(next) {
            return Err(
                "changing a managed UDP listener name or module requires a master restart".into(),
            );
        }
        Ok(())
    }

    #[cfg(target_os = "linux")]
    fn activity_slot(&self, slot: usize) -> Option<(Arc<SharedMemory>, usize)> {
        let activity = self.udp_activity.as_ref()?;
        let index = self.udp.keys().position(|&owner| owner == slot)?;
        Some((activity.clone(), index))
    }

    fn label(&self, slot: usize, assigned: &UdpAssignment) -> u64 {
        use std::hash::BuildHasher;
        self.udp_labels.hash_one((slot, assigned.key()))
    }

    fn plan(
        registry: &Registry,
        config: &Config,
        slots: &[usize],
        existing: impl Fn(SocketAddr) -> Option<usize>,
    ) -> Result<Self> {
        let mut udp = BTreeMap::<usize, Vec<UdpAssignment>>::new();
        let mut managed_udp = BTreeMap::<usize, Vec<UdpAssignment>>::new();
        let mut managed = BTreeMap::new();
        let mut plain_groups = BTreeSet::new();
        let mut udp_queues = BTreeMap::new();
        let tcp = registry.listener_plan(config)?;
        let listeners = registry.udp_receive_plan(config)?;
        #[cfg(target_os = "linux")]
        let single_quic = listeners
            .iter()
            .filter(|(_, policy)| matches!(policy, UdpReceivePlan::Quic(_)))
            .count()
            == 1;
        #[cfg(target_os = "linux")]
        let other_listeners = listeners
            .iter()
            .map(|(_, plan)| match plan {
                UdpReceivePlan::Quic(_) => 0,
                UdpReceivePlan::Plain(UdpPolicy::PlainGroup(count)) => *count,
                UdpReceivePlan::Plain(UdpPolicy::Managed(options)) => options.receive_queues(),
                UdpReceivePlan::Plain(_) => 1,
            })
            .sum();
        for (index, (binding, policy)) in listeners.into_iter().enumerate() {
            // Never add or remove a group member on reload. Even an uncommitted
            // candidate would immediately divert packets from the active readers.
            let bound = existing(binding.address);
            let quic = matches!(&policy, UdpReceivePlan::Quic(_));
            let (assignments, queues, readers, base) = match policy {
                UdpReceivePlan::Plain(UdpPolicy::PlainSingle) => (&mut udp, 1, 1, index),
                UdpReceivePlan::Plain(UdpPolicy::PlainGroup(count)) => {
                    plain_groups.insert(binding.address);
                    (&mut udp, count, count, 0)
                }
                UdpReceivePlan::Plain(UdpPolicy::SharedConcurrent) => {
                    plain_groups.insert(binding.address);
                    (&mut udp, 1, slots.len(), 0)
                }
                UdpReceivePlan::Plain(UdpPolicy::Managed(options)) => {
                    let count = options.receive_queues();
                    let readers = if cfg!(windows) { slots.len() } else { count };
                    managed.insert(binding.address, options);
                    (&mut managed_udp, count, readers, 0)
                }
                UdpReceivePlan::Quic(policy) => {
                    let queues = match (bound, policy) {
                        (Some(bound), QuicReceiveQueues::AtLeast(minimum)) if minimum > bound => {
                            return Err(format!(
                                "UDP {} has {bound} QUIC receive queues; increasing to {minimum} \
                                 requires a master restart",
                                binding.address,
                            )
                            .into());
                        }
                        (Some(bound), _) => bound,
                        #[cfg(target_os = "linux")]
                        (None, QuicReceiveQueues::AtLeast(minimum)) => slots.len().max(minimum),
                        #[cfg(target_os = "linux")]
                        (None, QuicReceiveQueues::Auto) if single_quic => {
                            automatic_quic_queues(config, slots.len(), tcp.len(), other_listeners)
                        }
                        (None, _) if cfg!(target_os = "linux") => slots.len(),
                        _ => 1,
                    };
                    // Keep every existing queue live on shrink. On growth
                    // beyond that width, QUIC can dispatch by CID between readers.
                    (&mut udp, queues, slots.len().max(queues), 0)
                }
            };
            if bound.is_some_and(|width| width != queues) {
                return Err(format!(
                    "changing the UDP queue count at {} requires a master restart",
                    binding.address
                )
                .into());
            }
            udp_queues.insert(binding.address, queues);
            // Queue numbers are stable across generations. Worker slots need
            // not be contiguous and can change on every reload.
            for i in 0..readers {
                assignments
                    .entry(slots[(base + i) % slots.len()])
                    .or_default()
                    .push(UdpAssignment {
                        binding: binding.clone(),
                        queue: i % queues,
                        quic,
                    });
            }
        }
        // A single grant/release must be encodable before any worker starts.
        // In particular a shrink can place many old queues on one new worker.
        for slot in slots {
            let count =
                udp.get(slot).map_or(0, Vec::len) + managed_udp.get(slot).map_or(0, Vec::len);
            if count == 0 && managed.is_empty() {
                continue;
            }
            if count > crate::ipc::MAX_COLLECTION_ITEMS {
                return Err(format!(
                    "worker slot {slot}: too many UDP queues for handoff ({count})"
                )
                .into());
            }
            #[cfg(windows)]
            if tcp.len() + count > crate::ipc::MAX_COLLECTION_ITEMS {
                return Err(format!(
                    "worker slot {slot}: too many listeners for Windows bootstrap"
                )
                .into());
            }
            // Offline validation only knows the requested minimum. A live
            // group can be wider, especially after shrinking the worker set.
            // Reject this before TerminateOldest can disturb any generation.
            if let Some(limit) = config.process.worker_limits.nofile {
                // A single hot partition may hold the entire listener quota.
                let sessions = managed_udp
                    .get(slot)
                    .into_iter()
                    .flatten()
                    .map(|a| a.binding.address)
                    .collect::<BTreeSet<_>>()
                    .iter()
                    .fold(0usize, |sum, addr| {
                        sum.saturating_add(managed[addr].max_sessions + 1)
                    });
                let needed = (tcp.len() + count + 4 + usize::from(!managed.is_empty()))
                    .saturating_add(sessions);
                if limit < needed as u64 {
                    return Err(format!(
                        "worker slot {slot}: process.worker_limits.nofile needs at least {needed} for assigned listeners, got {limit}"
                    ).into());
                }
            }
        }
        #[cfg(target_os = "linux")]
        let udp_activity = if udp
            .values()
            .flatten()
            .any(|b| b.quic && udp_queues[&b.binding.address] > 1)
        {
            // minimum_bytes includes slot zero. This mapping needs neither
            // application regions nor changes to the upgrade protocol.
            let bytes = SharedMemory::minimum_bytes(&[])? + (udp.len() - 1) * size_of::<u64>();
            Some(Arc::new(SharedMemory::create(bytes)?))
        } else {
            None
        };
        Ok(Self {
            sources: Vec::new(),
            tls: Default::default(),
            cpus: slots
                .iter()
                .copied()
                .zip(
                    config
                        .process
                        .worker_cpu_affinity
                        .resolve(config.process.workers)?,
                )
                .collect(),
            tcp,
            udp,
            #[cfg(target_os = "linux")]
            managed_cpus: if managed.is_empty() {
                0
            } else {
                std::thread::available_parallelism()
                    .map(usize::from)
                    .unwrap_or(usize::MAX)
            },
            managed_udp,
            managed,
            slots: slots.to_vec(),
            plain_groups,
            udp_queues,
            #[cfg(target_os = "linux")]
            udp_activity,
            udp_labels: Default::default(),
        })
    }
}

fn control_closed(error: &std::io::Error) -> bool {
    use std::io::ErrorKind::{BrokenPipe, ConnectionReset, UnexpectedEof};
    matches!(error.kind(), UnexpectedEof | ConnectionReset | BrokenPipe)
}

struct Child {
    info: PeerInfo,
    channel: Channel,
    outbox: VecDeque<EncodedControl>,
    outbox_bytes: usize,
    config: Arc<Config>,
    bindings: Arc<Bindings>,
    ready: bool,
    activated: bool,
    quiesced: bool,
    // Private sender for a successor's QUIC relay, never a worker control channel.
    #[cfg(target_os = "linux")]
    upgrade_tx: Option<Arc<Channel>>,
    #[cfg(windows)]
    upgrade_tx: Option<Arc<crate::platform::windows::relay::Sender>>,
    // All queue indices ever granted to this worker. Keep the set through
    // quiescence to distinguish retired readers from ungranted candidates.
    udp_granted: BTreeSet<usize>,
    // Indices retained only while draining a removed QUIC address. A later
    // generation may claim the address again before this worker is reaped.
    udp_retained: BTreeSet<usize>,
    udp_release: Option<Vec<usize>>,
    startup_timer: Option<TimerId>,
    drain_timer: Option<TimerId>,
    kill_timer: Option<TimerId>,
    retiring: Option<Instant>,
    terminated: Option<Instant>,
    // A forced kill can precede reap without a graceful termination timer.
    kill_requested: bool,
    channel_failed: bool,
    awaiting_exit: bool,
}
impl Child {
    fn kill(&mut self) {
        self.kill_requested = true;
        #[cfg(target_os = "linux")]
        unsafe {
            libc::kill(self.info.pid, libc::SIGKILL);
        }
        #[cfg(windows)]
        {
            // TerminateProcess closes the pipe before try_wait necessarily
            // observes the exit. This is an intentional stop, not a channel fault.
            self.awaiting_exit = true;
            self.channel.kill();
        }
    }

    fn exit_status(&mut self) -> Option<i32> {
        #[cfg(target_os = "linux")]
        {
            let mut status = 0;
            let rc = unsafe { libc::waitpid(self.info.pid, &mut status, libc::WNOHANG) };
            (rc > 0
                || (rc < 0 && std::io::Error::last_os_error().raw_os_error() == Some(libc::ECHILD)))
            .then_some(status)
        }
        #[cfg(windows)]
        self.channel.exit_status()
    }

    fn accepts_control(&self) -> bool {
        !self.channel_failed && !self.awaiting_exit
    }

    // A retired worker can outlive its QUIC inbox. Do not turn a pruned
    // sender into an unobserved route, as used during active restart gaps.
    fn relay_finished(&self) -> bool {
        self.quiesced && self.upgrade_tx.is_none()
    }

    fn cancel_timers(&mut self, timers: &TimerService) {
        cancel_timer(timers, &mut self.startup_timer);
        cancel_timer(timers, &mut self.drain_timer);
        cancel_timer(timers, &mut self.kill_timer);
    }

    // Only a close racing retirement needs the supervisor to drain replies.
    fn enqueue(
        &mut self,
        frame: std::io::Result<EncodedControl>,
        poller: &Poller,
        logger: &Logger,
    ) -> Option<std::io::Error> {
        if !self.accepts_control() {
            return None;
        }
        let frame = match frame {
            Ok(frame) => frame,
            Err(error) => {
                self.fail_channel(
                    poller,
                    logger,
                    format_args!("outbox encode failed: {error}"),
                );
                return None;
            }
        };
        let byte_len = frame.bytes().len();
        if self.outbox.len() >= MAX_OUTBOX_FRAMES
            || byte_len > MAX_OUTBOX_BYTES.saturating_sub(self.outbox_bytes)
        {
            // Reap can broadcast many generations' removals in one batch before
            // the event loop's regular flush. Only evict when an actual send
            // attempt cannot free enough budget, preserving FIFO and accounting.
            let closed = self.flush(poller, logger);
            if closed.is_some() || self.channel_failed {
                return closed;
            }
        }
        if self.outbox.len() >= MAX_OUTBOX_FRAMES {
            self.fail_channel(poller, logger, "outbox frame limit exceeded (1024 frames)");
            return None;
        }
        if byte_len > MAX_OUTBOX_BYTES.saturating_sub(self.outbox_bytes) {
            self.fail_channel(poller, logger, "outbox byte limit exceeded (1048576 bytes)");
            return None;
        }
        self.outbox.push_back(frame);
        self.outbox_bytes += byte_len;
        None
    }

    fn flush(&mut self, poller: &Poller, logger: &Logger) -> Option<std::io::Error> {
        if !self.accepts_control() {
            return None;
        }
        while let Some(queued) = self.outbox.front() {
            match self.channel.send_control(queued) {
                Ok(()) => {
                    self.outbox_bytes -= self.outbox.pop_front().unwrap().bytes().len();
                }
                // Preserve the complete head frame and its byte charge for retry.
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(error) if self.retiring.is_some() && control_closed(&error) => {
                    return Some(error);
                }
                Err(error) => {
                    self.fail_channel(poller, logger, error);
                    break;
                }
            }
        }
        None
    }

    fn detach_control(&mut self, poller: &Poller) {
        self.outbox.clear();
        self.outbox_bytes = 0;
        #[cfg(target_os = "linux")]
        let _ = poller.delete(self.channel.as_raw_fd());
        #[cfg(windows)]
        let _ = poller;
    }

    fn fail_channel(&mut self, poller: &Poller, logger: &Logger, reason: impl std::fmt::Display) {
        if self.channel_failed {
            return;
        }
        self.channel_failed = true;
        self.detach_control(poller);
        logger.report(
            Level::Error,
            "master",
            format_args!("master: channel failure slot={}: {reason}", self.info.slot),
        );
        // Keep tracking this child until waitpid: reaping still broadcasts its
        // identity removal and applies the normal active-generation restart policy.
        self.kill();
    }
}

// Keep these together even if the generation is deferred. The files may
// have changed again by the time its workers are started or activated.
struct Candidate {
    sources: Vec<ConfigSource>,
    tls: GenerationTls,
    config: Arc<Config>,
    fingerprint: ConfigFingerprint,
    logger: Logger,
}
struct Pending {
    generation: u64,
    candidate: Candidate,
    log_calendar: logs::CalendarPlan,
    startup_timer: TimerId,
    // Final commit guard only: dispatch's clock snapshot (and wheel rounding)
    // must not let activation cross the aggregate hard startup boundary.
    startup_deadline: Instant,
    bindings: Arc<Bindings>,
    activating: bool,
}
struct Restart {
    source: PeerInfo,
    timer: TimerId,
    config: Arc<Config>,
    bindings: Arc<Bindings>,
}

// A frozen cohort can be CPU-bound inside close(epfd) even after its
// successor covers every queue. Pace only large, oversubscribed handoffs.
// Never delay a mixed listener, a short drain or a small replacement.
#[cfg(target_os = "linux")]
fn spread_udp_quit(sessions: usize, old: usize, new: usize, cpus: usize, drain_ms: u64) -> bool {
    old > 1 && sessions / old >= 4096 && old + new > cpus && (drain_ms == 0 || drain_ms >= 500)
}

struct UdpQuit {
    generation: u64,
    // Before the first Quit, wait for coverage. After it, only wait for
    // the last selected worker. Never extend the absolute budget.
    next: Instant,
    finish: Instant,
    last: Option<usize>,
}

impl UdpQuit {
    fn new(generation: u64, now: Instant, spread: bool) -> Self {
        Self {
            generation,
            next: now + Duration::from_millis(10),
            finish: if spread {
                now + Duration::from_millis(48)
            } else {
                now
            },
            last: None,
        }
    }
}

struct Master {
    logs: logs::Management,
    peer_namespace: PeerNamespace,
    path: PathBuf,
    registry: Registry,
    config: Arc<Config>,
    fingerprint: ConfigFingerprint,
    logger: Logger,
    #[cfg(target_os = "linux")]
    signals: Signals,
    upgrade: upgrade::Endpoint,
    status: status::Service,
    #[cfg(windows)]
    job: Job,
    poller: Poller,
    // Every generation and replacement worker uses this same mapping.
    shared: Arc<SharedMemory>,
    backing: upgrade::Backing,
    next_health: Instant,
    reported_zones: std::collections::BTreeSet<(String, usize)>,
    listeners: BTreeMap<SocketAddr, TcpListener>,
    udp_listeners: UdpGroups,
    broker: super::udp::Broker,
    // Only transitions that remove a plan or release an owner need a sweep.
    listeners_dirty: bool,
    // Re-evaluate address conflicts once per batch of ownership changes.
    udp_changed: bool,
    bindings: Arc<Bindings>,
    children: BTreeMap<usize, Child>,
    // One entry per reused slot, independent of the number of worker exits.
    reaped: BTreeMap<usize, u64>,
    restarts: BTreeMap<usize, Restart>,
    failures: BTreeMap<usize, VecDeque<Instant>>,
    active: Option<u64>,
    pending: Option<Pending>,
    draining: BTreeMap<u64, Instant>,
    next_generation: u64,
    next_incarnation: u64,
    stopping: bool,
    ever_active: bool,
    deferred_reload: Option<Candidate>,
    deferred_udp_quit: Option<UdpQuit>,
    timers: TimerService,
    supervisor_inbox: SupervisorInbox,
    // Drop last unless ownership has passed to an activated successor.
    pid_file: Option<PidFile>,
}

pub(super) fn run(path: &Path, registry: Registry, upgrade_from: Option<&Path>) -> Result<()> {
    #[cfg(target_os = "linux")]
    require_single_thread()?;
    // The first socket in a successor can come from WSASocketW, before std::net.
    #[cfg(windows)]
    let _winsock = crate::platform::windows::Winsock::start()?;
    crate::config::input_file_name(path, "configuration")?;
    // Freeze the entry's CWD, not its symlink target: every reload follows the
    // current entry. PID/log relative paths retain their existing CWD semantics.
    let path = std::path::absolute(path)?;
    let mut sources = Vec::new();
    let loaded = Config::load_with_sources(&path, &mut sources)?;
    let fingerprint = loaded.fingerprint;
    let (config, variables, tls) = crate::validate_loaded(loaded, &registry, &mut sources)?;
    let config = Arc::new(config);
    // Block control signals before the PID/lock becomes externally visible,
    // including slow log preparation. Restore the caller's mask only after the
    // master (and its workers, signalfd and PID lock) has been dropped on all exits.
    #[cfg(target_os = "linux")]
    let _signal_mask = super::SignalMask::save()?;
    #[cfg(target_os = "linux")]
    let signals = Signals::new()?;
    let pid_file = if upgrade_from.is_some() {
        PidFile::open(&config.process.pid_file, &sources, false)?
    } else {
        PidFile::prepare(&config.process.pid_file, &sources)?
    };
    #[cfg(windows)]
    let poller = Poller::new(&pid_file)?;
    // Linux workers inherit these sinks. Windows workers reopen and verify them.
    let logger =
        LoggingModule::prepare(&config.logging, variables)?.with_context("master", None, None);
    validate_logs(&logger, &pid_file, &sources)?;
    // Do not overwrite an existing log that aliases the PID path.
    #[cfg(target_os = "linux")]
    let poller = Poller::new()?;
    #[cfg(target_os = "linux")]
    poller.add(signals.as_raw_fd(), 0)?;
    // Snapshot deadlines before connecting: the serving master may defer
    // rotation during the handshake while its workers keep updating mtime.
    let logs = if upgrade_from.is_some() {
        logs::Management::prepare_upgrade(&config.logging, &logger)?
    } else {
        logs::Management::default()
    };
    let status = status::Service::bind(
        &pid_file,
        #[cfg(target_os = "linux")]
        &poller,
    )?;
    let upgrade = upgrade::Endpoint::prepare(&poller, &pid_file, upgrade_from)?;
    let mut inherited = if let Some(source) = &upgrade.source {
        // Validate listener identity before attaching any shared state. No
        // temporary mapping or new mutexes are created by a compatible peer.
        let slots: Vec<_> = (0..config.process.workers).collect();
        let bindings = Bindings::plan(&registry, &config, &slots, |_| None)?;
        Some(source.receive_listeners(
            &bindings,
            config.process.startup_timeout_ms,
            #[cfg(target_os = "linux")]
            &signals,
            #[cfg(windows)]
            &poller,
        )?)
    } else {
        None
    };
    let offered = inherited
        .as_mut()
        .and_then(|resources| resources.shared.take());
    let attached = offered.is_some();
    if inherited.is_some() && !attached {
        logger.report(
            Level::Warn,
            "master",
            format_args!(
                "master: legacy upgrade peer has no transferable shared state, starting fresh"
            ),
        );
    }
    let (backing, shared) = upgrade::Backing::prepare(&config, &registry, offered)?;
    let next_incarnation = shared.generation_base + 1;
    let peer_namespace = PeerNamespace::new()?;
    let mut master = Master {
        logs,
        peer_namespace,
        path,
        registry,
        config: config.clone(),
        fingerprint,
        logger: logger.clone(),
        #[cfg(target_os = "linux")]
        signals,
        status,
        upgrade,
        #[cfg(windows)]
        job: Job::new()?,
        poller,
        shared,
        backing,
        next_health: Instant::now(),
        reported_zones: Default::default(),
        listeners: BTreeMap::new(),
        udp_listeners: BTreeMap::new(),
        broker: Default::default(),
        listeners_dirty: false,
        udp_changed: false,
        bindings: Arc::default(),
        children: BTreeMap::new(),
        reaped: BTreeMap::new(),
        restarts: BTreeMap::new(),
        failures: BTreeMap::new(),
        active: None,
        pending: None,
        draining: BTreeMap::new(),
        next_generation: 1,
        next_incarnation,
        stopping: false,
        ever_active: false,
        deferred_reload: None,
        deferred_udp_quit: None,
        // Construct before the initial fork, with no dispatch/callback/lock
        // active at fork. A child never drives this inherited supervisor queue;
        // worker::run creates its own independent business timer service.
        timers: TimerService::with_backend(config.timer.backend),
        supervisor_inbox: Arc::new(Mutex::new(VecDeque::new())),
        pid_file: Some(pid_file),
    };
    master.start_generation(
        Candidate {
            sources,
            tls: generation_tls(tls),
            config,
            fingerprint,
            logger,
        },
        inherited,
    )?;
    master.event_loop()?;
    if upgrade_from.is_some() && !master.ever_active {
        return Err("binary upgrade cancelled before commit".into());
    }
    Ok(())
}

impl Master {
    fn pid_file(&self) -> &PidFile {
        self.pid_file.as_ref().expect("master still owns PID file")
    }

    fn check_shared_layout(&self, candidate: &Config) -> Result<()> {
        if candidate.memory.shared_bytes != self.config.memory.shared_bytes {
            return Err("shared_bytes is immutable until master restart".into());
        }
        if candidate.memory.region_bytes != self.config.memory.region_bytes {
            return Err("region_bytes is immutable until master restart".into());
        }
        let (_, declared) = crate::shared_layout(candidate, &self.registry)?;
        self.shared.check_zones(&declared)?;
        Ok(())
    }

    fn plan_generation(&self, config: &Config) -> Result<(Vec<usize>, Bindings)> {
        let slots: Vec<_> = (0..)
            .filter(|s| !self.children.contains_key(s) && !self.restarts.contains_key(s))
            .take(config.process.workers)
            .collect();
        let bindings = Bindings::plan(&self.registry, config, &slots, |addr| {
            self.udp_listeners.get(&addr).map(Vec::len)
        })?;
        if self.active.is_some() {
            self.bindings.check_managed_reload(&bindings)?;
            // A detached generation can still pin an address via its reply
            // handle. Never reinterpret that group as a QUIC or legacy socket.
            let mut seen = BTreeSet::new();
            for prior in std::iter::once(&self.bindings)
                .chain(self.children.values().map(|child| &child.bindings))
                .filter(|plan| seen.insert(Arc::as_ptr(plan)))
            {
                for address in prior
                    .plain_groups
                    .symmetric_difference(&bindings.plain_groups)
                {
                    if prior.udp_queues.contains_key(address)
                        && bindings.udp_queues.contains_key(address)
                        && self.udp_listeners.contains_key(address)
                    {
                        return Err(format!(
                            "changing the plain UDP receive mode at {address} requires a master restart"
                        ).into());
                    }
                }
            }
        }
        Ok((slots, bindings))
    }

    fn begin_generation(&mut self, candidate: Candidate) -> Result<()> {
        self.start_generation(candidate, None)
    }

    fn start_generation(
        &mut self,
        mut candidate: Candidate,
        inherited: Option<upgrade::Inherited>,
    ) -> Result<()> {
        let config = candidate.config.clone();
        self.check_shared_layout(&config)?;
        if self.next_generation >= super::ownership::EPOCH {
            return Err("generation identity space exhausted".into());
        }
        let mut inherited_logs = None;
        let mut sessions = Vec::new();
        if let Some(inherited) = inherited {
            if let Some(bank) = inherited.bank {
                self.broker.inherit_bank(bank);
                sessions = inherited.sessions;
            }
            self.listeners = inherited.tcp;
            inherited_logs = Some(inherited.logs);
            self.udp_listeners = inherited.udp;
            self.upgrade.routes = inherited.routes;
        }
        // Plan against the actual widths, including queues inherited from
        // a predecessor with a different worker count.
        let (slots, mut bindings) = self.plan_generation(&config)?;
        // The predecessor may have rotated between our first open and
        // accepting the upgrade. It now defers rotations until the decision.
        if self.upgrade.source.is_some() {
            let logger =
                LoggingModule::prepare(&config.logging, candidate.logger.variables().clone())?
                    .with_context("master", None, None);
            validate_logs(&logger, self.pid_file(), &candidate.sources)?;
            candidate.logger = logger;
        }
        #[cfg(target_os = "linux")]
        for file in candidate.logger.files() {
            crate::logging::archive::mark_writer(&file)?;
        }
        // Plan calendar deadlines before startup messages can change file mtimes.
        // No archive is published until this generation actually commits.
        let upgrading = self.upgrade.source.is_some();
        let mut log_calendar = self.logs.calendar_plan(
            &config.logging,
            candidate.logger.files(),
            (self.active.is_some() || upgrading).then_some(&self.logger),
        )?;
        if let Some(logs) = inherited_logs {
            log_calendar.inherit(&candidate.logger, &logs)?;
            self.logger = candidate.logger.clone();
        }
        bindings.sources = std::mem::take(&mut candidate.sources);
        bindings.tls = std::mem::take(&mut candidate.tls);
        let bindings = Arc::new(bindings);
        // validate_loaded already encoded this immutable worker snapshot
        // before any preparation or deferral of the generation.
        // Bind new listener addresses transactionally. Existing descriptors remain open.
        let mut added = Vec::new();
        for binding in &bindings.tcp {
            let socket_address = binding.address;
            if !self.listeners.contains_key(&socket_address) {
                let socket = socket2::Socket::new(
                    socket2::Domain::for_address(socket_address),
                    socket2::Type::STREAM,
                    Some(socket2::Protocol::TCP),
                )?;
                #[cfg(target_os = "linux")]
                socket.set_reuse_address(true)?;
                #[cfg(windows)]
                crate::platform::windows::exclusive(&socket)?;
                if socket_address.is_ipv6() {
                    socket.set_only_v6(true)?;
                }
                socket.set_nonblocking(true)?;
                socket.bind(&socket_address.into())?;
                #[cfg(windows)]
                super::acceptor::listen_tcp(&socket)?;
                #[cfg(target_os = "linux")]
                socket.listen(1024)?;
                let listener: TcpListener = socket.into();
                added.push((socket_address, listener));
            }
        }
        let mut added_udp = Vec::new();
        for (&address, &queues) in &bindings.udp_queues {
            if !self.udp_listeners.contains_key(&address) {
                #[cfg(target_os = "linux")]
                let group = crate::net::bind_udp_group(address, queues);
                #[cfg(windows)]
                let group = {
                    debug_assert_eq!(queues, 1);
                    crate::net::bind_udp_listener(address).map(|socket| vec![socket])
                };
                let group = group.map_err(|error| format!("bind UDP {address}: {error}"))?;
                added_udp.push((address, group));
            }
        }
        // Both active and candidate log files are already open, so /proc/self/fd
        // includes their actual FD budget (do not count cloned Loggers again).
        // Also account for parent channels and temporary pre-fork listener
        // duplicates and the one temporary direct-message inbox for the new child.
        // Peer snapshots contain metadata only, never other workers' descriptors.
        // Fail before creating a partial generation under low nofile.
        #[cfg(target_os = "linux")]
        {
            let (open, soft) = descriptor_usage()?;
            let channels = 2 + usize::from(!bindings.managed.is_empty());
            let capacity = bindings
                .managed
                .values()
                .fold(0usize, |sum, p| sum.saturating_add(p.max_sessions));
            let needed = open
                .saturating_add(capacity.saturating_sub(self.broker.retained() + sessions.len()))
                .saturating_add(bindings.managed.len())
                .saturating_add(config.process.workers.saturating_mul(channels))
                .saturating_add(bindings.tcp.len())
                .saturating_add(
                    slots
                        .iter()
                        .map(|&slot| bindings.udp_count(slot))
                        .max()
                        .unwrap_or_default(),
                )
                .saturating_add(8);
            if needed as u64 > soft {
                return Err(format!(
                    "RLIMIT_NOFILE too low: need approximately {needed}, soft limit {soft}"
                )
                .into());
            }
        }
        self.broker.begin(&self.shared, &bindings.managed)?;
        for (meta, socket) in sessions {
            self.broker.import_session(meta, socket, false)?;
        }
        self.listeners.extend(added);
        self.udp_listeners.extend(added_udp);
        let generation = self.next_generation;
        self.next_generation += 1;
        let startup_deadline =
            Instant::now() + Duration::from_millis(config.process.startup_timeout_ms);
        let startup_timer = schedule_supervisor(
            &self.timers,
            &self.supervisor_inbox,
            startup_deadline,
            SupervisorAction::PendingStartup(generation),
        );
        self.pending = Some(Pending {
            generation,
            candidate,
            log_calendar,
            startup_timer,
            startup_deadline,
            bindings: bindings.clone(),
            activating: false,
        });
        for slot in slots {
            self.failures.remove(&slot);
            // Creating a Windows process can take a substantial fraction of
            // the aggregate deadline. Stop launching a doomed generation.
            #[cfg(windows)]
            if Instant::now() >= startup_deadline {
                self.abort_pending("startup timeout");
                return Ok(());
            }
            let logger = self.pending.as_ref().unwrap().candidate.logger.clone();
            if let Err(error) =
                self.spawn(slot, generation, config.clone(), bindings.clone(), logger)
            {
                self.abort_pending(&format!("worker spawn failed: {error}"));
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

    // Child only. The inherited table is a point-in-time fork snapshot.
    #[cfg(target_os = "linux")]
    fn take_worker_peers(&mut self) -> worker::PeerTable {
        let live = self
            .children
            .values()
            .filter(|child| child.accepts_control())
            .map(|child| child.info.clone());
        worker::PeerTable::new(live, std::mem::take(&mut self.reaped))
    }

    /// Freeze a one-hop route to each older receiver of this exact address
    /// and module. Include the active assignment even during a restart gap:
    /// the worker checks live identity at send time, including incarnation.
    fn udp_handoff(
        &self,
        slot: usize,
        generation: u64,
        bindings: &Bindings,
    ) -> Vec<crate::net::quic::Handoff> {
        use crate::net::quic::{Handoff, LocalInbox, Target};
        let Some(assigned) = bindings.udp.get(&slot) else {
            return vec![];
        };
        let indices: BTreeMap<_, _> = assigned
            .iter()
            .enumerate()
            .filter(|(_, b)| b.quic)
            .map(|(i, b)| (b.key(), i))
            .collect();
        // Linux can choose a different SO_REUSEPORT queue after a path
        // change. Keep a single CID table per module and listener, even
        // when this worker owns many of its queues after a shrink.
        #[cfg(target_os = "linux")]
        let mut groups = BTreeMap::new();
        #[cfg(target_os = "linux")]
        for (index, b) in assigned.iter().enumerate() {
            if b.quic && bindings.udp_queues[&b.binding.address] > 1 {
                let (range, _, _) = groups
                    .entry(b.binding.address)
                    .or_insert_with(|| (index..index, vec![], vec![]));
                // Bindings::plan emits one contiguous group per listener.
                range.end = index + 1;
            }
        }
        let mut plan: Vec<_> = assigned
            .iter()
            .map(|b| Handoff {
                quic: b.quic,
                label: bindings.label(slot, b),
                shared: vec![],
                previous: vec![],
                #[cfg(target_os = "linux")]
                group: None,
                external: if b.quic && bindings.udp_queues[&b.binding.address] == 1 {
                    self.upgrade.routes.for_binding(b)
                } else {
                    vec![]
                },
            })
            .collect();
        let mut include = |owner: usize, old_generation: u64, old: &Bindings| {
            if let Some(sockets) = old.udp.get(&owner) {
                // Windows verifies the dedicated pipe at Ready. During a
                // restart gap the live peer directory remains authoritative.
                let inbox = self
                    .children
                    .get(&owner)
                    .filter(|child| {
                        old_generation != generation
                            && child.ready
                            && child.info.generation == old_generation
                    })
                    .and_then(|child| {
                        Some(LocalInbox::new(
                            child.info.incarnation,
                            child.upgrade_tx.as_ref()?.clone(),
                        ))
                    });
                for (index, b) in sockets.iter().enumerate() {
                    if !b.quic {
                        continue;
                    }
                    let target = || Target {
                        label: old.label(owner, b),
                        generation: old_generation,
                        slot: owner,
                        index,
                        inbox: inbox.clone(),
                    };
                    #[cfg(target_os = "linux")]
                    if let Some((range, current, previous)) = groups.get_mut(&b.binding.address) {
                        if assigned[range.start].binding.module != b.binding.module {
                            continue;
                        }
                        if old_generation != generation {
                            previous.push(target());
                            continue;
                        }
                        if owner != slot {
                            current.push(target());
                        }
                    }
                    if let Some(&i) = indices.get(&b.key()) {
                        if old_generation == generation {
                            plan[i].shared.push(target());
                        } else {
                            plan[i].previous.push(target());
                        }
                    }
                }
            }
        };
        // Every reader of the same kernel queue must see the same ordered
        // list, including itself. Sibling queues only need CID routes.
        if assigned.iter().any(|b| b.quic) {
            for &owner in bindings.udp.keys() {
                include(owner, generation, bindings);
            }
        }
        if let Some(active) = self.active.filter(|&a| a < generation) {
            for &owner in self.bindings.udp.keys() {
                include(owner, active, &self.bindings);
            }
        }
        for old in self.children.values().filter(|c| {
            c.info.generation < generation
                && !c.udp_granted.is_empty()
                && c.retiring.is_some()
                && c.accepts_control()
                && !c.relay_finished()
        }) {
            include(old.info.slot, old.info.generation, &old.bindings);
        }
        for handoff in &mut plan {
            if handoff.shared.len() == 1 {
                handoff.shared.clear();
            }
        }
        #[cfg(target_os = "linux")]
        let activity = bindings.activity_slot(slot);
        #[cfg(target_os = "linux")]
        for (_, (range, current, previous)) in groups {
            let external = self.upgrade.routes.for_listener(&assigned[range.start]);
            Handoff::share_routes(
                &mut plan[range],
                current,
                previous,
                external,
                activity.clone(),
            );
        }
        plan
    }

    #[cfg(target_os = "linux")]
    fn fork_worker(
        &mut self,
        slot: usize,
        generation: u64,
        incarnation: u64,
        bindings: &Bindings,
        process: &crate::config::ProcessConfig,
        logger: Logger,
    ) -> Result<(i32, Channel, Option<Arc<Channel>>)> {
        require_single_thread()?;
        if let Some(identity) = process.worker_identity {
            super::policy::check_supervision(identity.uid)?;
        }
        let (parent, child) = Channel::pair()?;
        // A distinct mailbox, not a duplicate of any supervisor control endpoint.
        // The parent closes its copy immediately after fork; payloads bypass master.
        let peer_inbox = self.peer_namespace.bind(slot, incarnation)?;
        let (upgrade_tx, upgrade_inbox) = if bindings.udp.contains_key(&slot) {
            let (tx, rx) = Channel::pair()?;
            (Some(Arc::new(tx)), Some(rx))
        } else {
            (None, None)
        };
        let layout = bindings.managed_layout(slot, self.broker.bank(generation));
        let (registry_parent, managed) = if let Some(layout) = &layout {
            let (tx, rx) = Channel::pair()?;
            let sockets = layout
                .sockets
                .iter()
                .map(|(binding, queue)| self.udp_listeners[&binding.address][*queue].try_clone())
                .collect::<std::io::Result<_>>()?;
            let start = super::udp::Start {
                channel: super::udp_channel::UdpChannel::new(rx, std::process::id()),
                layout: layout.clone(),
                inherited: Vec::new(),
                sockets,
            };
            (Some(tx), Some(start))
        } else {
            (None, None)
        };
        let mut inherited_listeners = worker::Listeners {
            upgrade_inbox,
            managed,
            tls: Default::default(),
            tcp: Vec::with_capacity(bindings.tcp.len()),
            udp: Vec::new(),
            handoff: self.udp_handoff(slot, generation, bindings),
        };
        for binding in &bindings.tcp {
            inherited_listeners.tcp.push((
                binding.clone(),
                self.listeners[&binding.address].try_clone()?,
            ));
        }
        for assigned in bindings.udp.get(&slot).into_iter().flatten() {
            inherited_listeners.udp.push((
                assigned.binding.clone(),
                self.udp_listeners[&assigned.binding.address][assigned.queue].try_clone()?,
            ));
        }
        // Capture every supervisor-owned descriptor that the child must not retain.
        let mut close_fds = vec![
            parent.as_raw_fd(),
            self.signals.as_raw_fd(),
            self.poller.as_raw_fd(),
            self.pid_file().file.as_raw_fd(),
            self.upgrade.listener.as_raw_fd(),
            self.backing.file.as_raw_fd(),
        ];
        close_fds.extend(upgrade_tx.iter().map(|tx| tx.as_raw_fd()));
        close_fds.extend(self.children.values().map(|c| c.channel.as_raw_fd()));
        close_fds.extend(self.listeners.values().map(AsRawFd::as_raw_fd));
        close_fds.extend(
            self.udp_listeners
                .values()
                .flatten()
                .map(AsRawFd::as_raw_fd),
        );
        for supervisor_logger in std::iter::once(&self.logger)
            .chain(self.pending.iter().map(|p| &p.candidate.logger))
            .chain(self.deferred_reload.iter().map(|c| &c.logger))
        {
            close_fds.extend(supervisor_logger.file_fds());
        }
        self.logs.close_in_child(&mut close_fds);
        self.status.close_in_child(&mut close_fds);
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
            // Also contain unwinding during policy setup and writer initialization.
            let code = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                // These descriptors are owned by RAII values, never close them
                // a second time through close_fds. Retain only this child's
                // registry endpoint and its selected listener copies.
                drop(registry_parent);
                let custody = std::mem::take(&mut self.broker);
                if let Some(start) = &mut inherited_listeners.managed {
                    custody.inherit(start);
                } else {
                    drop(custody)
                }
                self.upgrade.discard_in_worker();
                self.logs.discard_in_worker();
                // Drop the supervisor's references, preserving only the
                // senders selected by this worker's local handoff plan.
                for previous in self.children.values_mut() {
                    previous.upgrade_tx.take();
                }
                if let Err(error) =
                    super::policy::apply(process, bindings.cpus.get(&slot).copied(), master_pid)
                {
                    // The child can fail before the supervisor has even sent
                    // Init. Closing with unread packets would reset SOCK_SEQPACKET
                    // and lose the diagnostic. Let the supervisor consume Failed
                    // and kill us, or leave on hangup / startup deadline.
                    let failure = Wire::Failed(FailureFrame {
                        message: format!("worker process policy: {error}"),
                    });
                    if child.send(&failure, None).is_ok() {
                        let mut fd = libc::pollfd {
                            fd: child.as_raw_fd(),
                            events: 0,
                            revents: 0,
                        };
                        // SAFETY: one live descriptor. Timeout is validated <= 24h.
                        unsafe {
                            libc::poll(&mut fd, 1, process.startup_timeout_ms as i32);
                        }
                    }
                    return 1;
                }
                let peers = self.take_worker_peers();
                run_worker(&child, worker_logger, |logger| {
                    inherited_listeners.tls = bindings.tls.for_worker()?;
                    worker::run(
                        &child,
                        peers,
                        peer_inbox,
                        inherited_listeners,
                        self.shared.clone(),
                        &self.registry,
                        logger,
                    )
                })
            }))
            .unwrap_or(101);
            unsafe {
                libc::_exit(code);
            }
        }
        drop(child);
        drop(peer_inbox);
        drop(inherited_listeners);
        if let (Some(layout), Some(channel)) = (layout, registry_parent) {
            self.broker.add(
                slot,
                generation,
                layout,
                super::udp_channel::UdpChannel::new(channel, pid as u32),
            );
        }
        Ok((pid, parent, upgrade_tx))
    }

    fn spawn(
        &mut self,
        slot: usize,
        generation: u64,
        config: Arc<Config>,
        bindings: Arc<Bindings>,
        logger: Logger,
    ) -> Result<()> {
        #[cfg(windows)]
        if Some(generation) == self.active {
            self.broker.reset()?;
        }
        if self.next_incarnation >= self.shared.generation_base + super::ownership::EPOCH {
            return Err("worker identity space exhausted".into());
        }
        let incarnation = self.next_incarnation;
        self.next_incarnation += 1;
        #[cfg(target_os = "linux")]
        let (pid, parent, upgrade_tx) = self.fork_worker(
            slot,
            generation,
            incarnation,
            &bindings,
            &config.process,
            logger,
        )?;
        #[cfg(windows)]
        let (pid, parent, upgrade_tx) = {
            let layout = bindings.managed_layout(slot, self.broker.bank(generation));
            let registry = if layout.is_some() {
                let token = PeerNamespace::new()?.0;
                let pipe = Channel::listen(&token)?;
                Some((token, pipe))
            } else {
                None
            };
            let tcp = bindings
                .tcp
                .iter()
                .map(|b| (b, &self.listeners[&b.address]));
            let udp = bindings
                .udp
                .get(&slot)
                .into_iter()
                .flatten()
                .map(|b| (&b.binding, &self.udp_listeners[&b.binding.address][b.queue]));
            let live = self
                .children
                .values()
                .filter(|c| c.ready && c.accepts_control())
                .map(|c| c.info.clone());
            let spawned = super::spawn_worker(
                &self.job,
                &self.peer_namespace,
                &self.backing.namespace,
                incarnation,
                bindings.tls,
                bindings.cpus.get(&slot).copied(),
                tcp,
                udp,
                layout
                    .as_ref()
                    .zip(registry.as_ref().map(|(token, _)| token.as_str())),
                bindings
                    .managed_udp
                    .get(&slot)
                    .into_iter()
                    .flatten()
                    .map(|b| &self.udp_listeners[&b.binding.address][b.queue]),
                self.udp_handoff(slot, generation, &bindings),
                live,
                &self.reaped,
                &logger,
            )?;
            if let (Some(layout), Some((_, channel))) = (layout, registry) {
                self.broker.add(
                    slot,
                    generation,
                    layout,
                    super::udp_channel::UdpChannel::new(channel, spawned.0 as u32),
                );
            }
            spawned
        };
        self.broker.identify(slot, incarnation);
        let info = PeerInfo {
            slot,
            pid,
            generation,
            incarnation,
        };
        // Pending generations have one aggregate hard startup timer. Only an
        // active-generation replacement needs an individual startup timer.
        let startup_timer = (Some(generation) == self.active).then(|| {
            schedule_supervisor(
                &self.timers,
                &self.supervisor_inbox,
                Instant::now() + Duration::from_millis(config.process.startup_timeout_ms),
                SupervisorAction::ChildStartup(info.clone()),
            )
        });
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
                upgrade_tx,
                udp_granted: BTreeSet::new(),
                udp_retained: BTreeSet::new(),
                udp_release: None,
                startup_timer,
                drain_timer: None,
                kill_timer: None,
                retiring: None,
                terminated: None,
                kill_requested: false,
                channel_failed: false,
                awaiting_exit: false,
            },
        );
        // The table owns the child immediately, even if epoll registration later fails.
        #[cfg(target_os = "linux")]
        self.poller
            .add(self.children[&slot].channel.as_raw_fd(), slot as u64 + 1)?;
        #[cfg(target_os = "linux")]
        self.broker.watch(&self.poller, slot)?;
        self.enqueue(
            slot,
            EncodedControl::init(
                &config,
                &WorkerIdentity {
                    slot,
                    generation,
                    incarnation,
                },
            ),
        );
        // Linux binds the mailbox before fork. Windows workers create theirs
        // during startup, so publish those identities only on Ready.
        #[cfg(target_os = "linux")]
        self.announce(&info);
        self.logger.report(Level::Info, "master", format_args!(
            "master: spawned generation={generation} slot={slot} pid={pid} incarnation={incarnation}"
        ));
        self.flush();
        Ok(())
    }

    fn announce(&mut self, info: &PeerInfo) {
        let recipients: Vec<_> = self
            .children
            .keys()
            .copied()
            .filter(|s| *s != info.slot)
            .collect();
        for recipient in recipients {
            self.queue(recipient, Wire::AddPeer(info.clone()));
        }
    }

    fn queue(&mut self, slot: usize, message: Wire) {
        self.enqueue(slot, EncodedControl::message(&message));
    }

    fn enqueue(&mut self, slot: usize, frame: std::io::Result<EncodedControl>) {
        if let Some(child) = self.children.get_mut(&slot) {
            if let Some(error) = child.enqueue(frame, &self.poller, &self.logger) {
                self.drain_control(slot, Some(error));
            } else if child.channel_failed {
                child.cancel_timers(&self.timers);
            }
        }
    }
    fn flush(&mut self) {
        let mut closed = Vec::new();
        for child in self.children.values_mut() {
            if let Some(error) = child.flush(&self.poller, &self.logger) {
                closed.push((child.info.slot, error));
            } else if child.channel_failed {
                child.cancel_timers(&self.timers);
            }
        }
        for (slot, error) in closed {
            self.drain_control(slot, Some(error));
        }
    }

    fn receive(&mut self, slot: usize) {
        self.drain_control(slot, None);
    }

    // A peer removal can race a worker closing after its last drain tick.
    // Even if the write failed, Quiesced may still be in the receive queue.
    fn drain_control(&mut self, slot: usize, mut close: Option<std::io::Error>) {
        let mut retried_reset = false;
        loop {
            let packet = match self.children.get(&slot) {
                Some(c) if c.accepts_control() => c.channel.recv::<Wire>(),
                _ => return,
            };
            match packet {
                Ok(Some(packet)) => match packet.message {
                    Wire::Ready => {
                        #[cfg(windows)]
                        if !self.children[&slot].ready {
                            let child = self.children.get_mut(&slot).unwrap();
                            if let Err(error) =
                                child.upgrade_tx.as_ref().map(|tx| tx.verify()).transpose()
                            {
                                child.fail_channel(&self.poller, &self.logger, error);
                                child.cancel_timers(&self.timers);
                                return;
                            }
                            self.announce(&self.children[&slot].info.clone());
                        }
                        if let Some(c) = self.children.get_mut(&slot) {
                            c.ready = true;
                            if Some(c.info.generation) == self.active && c.retiring.is_none() {
                                self.queue(slot, Wire::Activate);
                            }
                        }
                    }
                    Wire::LogReopened { index, success } => {
                        self.logs
                            .acknowledge(&self.children[&slot].info, index, success);
                    }
                    Wire::Activated => {
                        if let Some(c) = self.children.get_mut(&slot) {
                            c.activated = true;
                            self.broker
                                .activated(slot, c.config.process.startup_timeout_ms);
                            cancel_timer(&self.timers, &mut c.startup_timer);
                            // Same-generation replacement. Candidates are
                            // considered together only after commit.
                            self.udp_changed |= Some(c.info.generation) == self.active
                                && c.bindings.udp.contains_key(&slot);
                        }
                    }
                    Wire::RegistryLost { access, epoch } => {
                        self.broker.registry_lost(slot, access, epoch)
                    }
                    Wire::ManagedUdpStopped(access) => {
                        self.broker.stopped(slot, access);
                    }
                    Wire::UdpRelease(indices) => {
                        if let Some(c) = self.children.get_mut(&slot) {
                            if c.udp_release.as_ref() == Some(&indices) {
                                c.udp_release = None;
                                for i in indices {
                                    c.udp_retained.remove(&i);
                                }
                                self.udp_changed = true;
                            }
                        }
                    }
                    Wire::Quiesced => {
                        if let Some(c) = self.children.get_mut(&slot) {
                            if c.retiring.is_some() {
                                self.listeners_dirty |= !c.quiesced;
                                c.quiesced = true;
                                self.broker.quiesced(slot);
                                cancel_timer(&self.timers, &mut c.startup_timer);
                                self.udp_changed |= !c.udp_granted.is_empty() || self.stopping;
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
                        if let Some(c) = self.children.get_mut(&slot) {
                            c.cancel_timers(&self.timers);
                            c.kill();
                        }
                    }
                    _ => self.logger.report(
                        Level::Warn,
                        "master",
                        format_args!("master: unexpected binary control frame from slot={slot}"),
                    ),
                },
                // Linux can report the pending reset before delivering
                // already-queued replies. Probe again once, retaining the
                // error even if the next read would block.
                Err(error)
                    if !retried_reset
                        && error.kind() == std::io::ErrorKind::ConnectionReset
                        && self.children[&slot].retiring.is_some()
                        && !self.children[&slot].quiesced =>
                {
                    retried_reset = true;
                    close = Some(error);
                }
                other => {
                    // A read error (including malformed data) takes priority.
                    // WouldBlock ends a normal read, but cannot clear a failed write.
                    let Some(error) = other.err().or(close) else {
                        return;
                    };
                    if let Some(c) = self.children.get_mut(&slot) {
                        // Closing SOCK_SEQPACKET with unread peer updates can
                        // reset the socket instead of reporting EOF. Only after
                        // Quit was acknowledged may we wait for the exit status
                        // with a bounded fallback, even during unlimited drains.
                        if control_closed(&error) && c.retiring.is_some() && c.quiesced {
                            c.awaiting_exit = true;
                            c.detach_control(&self.poller);
                            if c.kill_timer.is_none() {
                                c.kill_timer = Some(schedule_supervisor(
                                    &self.timers,
                                    &self.supervisor_inbox,
                                    Instant::now()
                                        + Duration::from_millis(c.config.process.kill_timeout_ms),
                                    SupervisorAction::Kill(c.info.clone()),
                                ));
                            }
                            return;
                        }
                        c.fail_channel(&self.poller, &self.logger, error);
                        c.cancel_timers(&self.timers);
                    }
                    return;
                }
            }
        }
    }

    fn udp_handoff_settled(&self) -> bool {
        // A stopped (parked) reader may outlive broker membership. Never
        // let the next commit overwrite its outstanding Quit schedule.
        self.deferred_udp_quit.is_none() && self.broker.settled()
    }

    fn reload(&mut self, mode: ReloadMode) {
        let busy = if self.upgrade.busy() {
            Some("binary upgrade in progress")
        } else if self.stopping
            || self.pending.is_some()
            || self.deferred_reload.is_some()
            || self.status.current.is_some()
        {
            Some("stop/start in progress")
        } else if self.children.values().any(|c| {
            Some(c.info.generation) != self.active
                && !self.draining.contains_key(&c.info.generation)
        }) {
            Some("rollback cleanup in progress")
        } else if !self.udp_handoff_settled() {
            Some("managed UDP handoff or recovery in progress")
        } else {
            None
        };
        if let Some(reason) = busy {
            self.status.reject(mode, reason);
            self.logger.report(
                Level::Warn,
                "master",
                format_args!("master: reload rejected: {reason}"),
            );
            return;
        }
        let mut sources = Vec::new();
        let loaded = Config::load_with_sources(&self.path, &mut sources);
        // A file may have been relinked to an active log since activation,
        // even with identical bytes. Neither the skip nor a parse failure
        // may append a diagnostic to that input. Use the console only.
        if let Err(error) = validate_logs(&self.logger, self.pid_file(), &sources) {
            self.status.reject(mode, "log file identity check failed");
            Logger::default().report(
                Level::Warn,
                "master",
                format_args!("master: reload rejected: {error}"),
            );
            return;
        }
        self.status.current = Some(mode);
        let mut rejection = "configuration load failed";
        let result = (|| -> Result<()> {
            let loaded = loaded?;
            let fingerprint = loaded.fingerprint;
            // Skip before module hooks, reopening logs or evicting a draining
            // generation. Never re-read the files between comparison and use.
            if matches!(mode, ReloadMode::IfChanged) && fingerprint == self.fingerprint {
                self.status
                    .finish(ReloadResult::Skipped, None, Some("configuration unchanged"));
                self.logger.report(
                    Level::Info,
                    "master",
                    "master: reload skipped: configuration unchanged",
                );
                return Ok(());
            }
            rejection = "configuration validation failed";
            let (config, variables, tls) =
                crate::validate_loaded(loaded, &self.registry, &mut sources)?;
            // Never promote a mixed-identity generation (especially a reload
            // that accidentally omitted the previous drop policy).
            if config.process.worker_identity != self.config.process.worker_identity {
                return Err("process.worker_identity is immutable until master restart".into());
            }
            if config.timer.backend != self.config.timer.backend {
                return Err("timer.backend is immutable until master restart".into());
            }
            self.check_shared_layout(&config)?;
            if config.process.pid_file != self.config.process.pid_file {
                return Err("pid_file is immutable until master restart".into());
            }
            // Do not starve an overdue cut with back-to-back reloads. A
            // failed cut must not prevent a reload repairing the log path.
            rejection = "log preparation failed";
            self.settle_log_deadline();
            // Prepare before disturbing any generation. The candidate logger owns its
            // variable snapshot, including while deferred; active workers keep the old one.
            let logger = LoggingModule::prepare(&config.logging, variables)?
                .with_context("master", None, None);
            validate_logs(&logger, self.pid_file(), &sources)?;
            let candidate = Candidate {
                sources,
                tls: generation_tls(tls),
                config: Arc::new(config),
                fingerprint,
                logger,
            };
            let process = &candidate.config.process;
            rejection = "generation preparation failed";
            if self.draining.len() >= process.max_draining_generations {
                match process.draining_overflow {
                    DrainingOverflow::Reject => {
                        rejection = "draining generation limit reached";
                        return Err("draining generation limit reached".into());
                    }
                    DrainingOverflow::TerminateOldest => {
                        // Reject incompatible queue reservations before killing
                        // a draining worker. Slots can change during reap.
                        self.plan_generation(&candidate.config)?;
                        // Kill first, but keep tracking until waitpid confirms exit. Do not
                        // exceed the bound just because SIGKILL has been sent.
                        let count = self.draining.len() - process.max_draining_generations + 1;
                        let oldest: Vec<_> = self.draining.keys().copied().take(count).collect();
                        for c in self
                            .children
                            .values_mut()
                            .filter(|c| oldest.contains(&c.info.generation))
                        {
                            c.cancel_timers(&self.timers);
                            c.kill();
                        }
                        self.reap();
                        if self.draining.len() >= process.max_draining_generations {
                            // Defer this validated candidate until the oldest is reaped.
                            self.deferred_reload = Some(candidate);
                            self.logger.report(Level::Warn, "master", format_args!(
                                "master: reload waiting for oldest draining generation={oldest:?}"
                            ));
                            return Ok(());
                        }
                    }
                }
            }
            self.begin_generation(candidate)
        })();
        if let Err(error) = result {
            self.status
                .finish(ReloadResult::Rejected, None, Some(rejection));
            self.logger.report(
                Level::Warn,
                "master",
                format_args!("master: reload rejected: {error}"),
            );
        }
    }

    /// A second reload can remove an address while the previous handoff is
    /// still waiting for revocation. In that case the active generation must
    /// obtain its read grants before retiring. It will be the last relay for
    /// the older generation's ACKs. A successor keeping the address can take
    /// the queues directly and does not have to wait.
    fn awaiting_removed_relay(&self, next: &Bindings) -> bool {
        if self.draining.is_empty() {
            return false;
        }
        let mut missing = BTreeSet::new();
        for (slot, assigned) in &self.bindings.udp {
            let active = self
                .children
                .get(slot)
                .filter(|c| Some(c.info.generation) == self.active);
            if active.is_some_and(|c| c.udp_granted.len() == assigned.len())
                || (active.is_none() && !self.restarts.contains_key(slot))
            {
                continue;
            }
            for (index, queue) in assigned.iter().enumerate() {
                if queue.quic
                    && !next.udp_queues.contains_key(&queue.binding.address)
                    && !active.is_some_and(|c| c.udp_granted.contains(&index))
                {
                    missing.insert(queue.key());
                }
            }
        }
        if missing.is_empty() {
            return false;
        }
        // One surviving reader of a shared queue suffices even if another
        // reader is still restarting. Only wait for actual older receivers.
        for c in self
            .children
            .values()
            .filter(|c| Some(c.info.generation) == self.active)
        {
            for &i in &c.udp_granted {
                missing.remove(&c.bindings.udp[&c.info.slot][i].key());
            }
        }
        self.children.values().any(|c| {
            c.retiring.is_some()
                && c.udp_granted
                    .iter()
                    .any(|&i| missing.contains(&c.bindings.udp[&c.info.slot][i].key()))
        })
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
        if members.len() != pending.candidate.config.process.workers {
            self.abort_pending("worker exited during startup");
            return;
        }
        // Activated can be followed by a broken channel before the OS
        // reports process exit. Never retire the healthy generation in that gap.
        if members.iter().any(|s| !self.children[s].accepts_control()) {
            self.abort_pending("worker lost control channel during startup");
            return;
        }
        // Hold off Activate as well as promotion. In the meantime the usual
        // supervisor loop continues granting queues and enforcing the startup
        // deadline. A grant precedes any subsequent Quit on the same channel.
        if self.awaiting_removed_relay(&pending.bindings) {
            return;
        }
        if !pending.activating && members.iter().all(|s| self.children[s].ready) {
            self.pending.as_mut().unwrap().activating = true;
            for slot in &members {
                self.queue(
                    *slot,
                    if self.upgrade.source.is_some() {
                        Wire::PrepareUpgrade
                    } else {
                        Wire::Activate
                    },
                );
            }
        }
        if !members.iter().all(|s| self.children[s].activated) {
            return;
        }
        if let Some(source) = &mut self.upgrade.source {
            match source.receive_changes(&mut self.broker, members.len()) {
                Ok(true) => {}
                Ok(false) => return,
                Err(e) => {
                    self.abort_pending(&format!("UDP upgrade failed: {e}"));
                    return;
                }
            }
        }
        match self.broker.prepare(generation, members.len()) {
            Ok(true) => {}
            Ok(false) => return,
            Err(e) => {
                self.abort_pending(&e.to_string());
                return;
            }
        }
        // This O(1) transition guard is not a deadline sweep. Actual timeout
        // actions are timer-driven, including while workers never become Ready.
        if Instant::now() >= self.pending.as_ref().unwrap().startup_deadline {
            self.abort_pending("startup timeout");
            return;
        }
        let upgrading = self.upgrade.source.is_some();
        if let Some(mut source) = self.upgrade.source.take() {
            let deadline = self.pending.as_ref().unwrap().startup_deadline;
            match source.commit(self, deadline) {
                Ok(None) => {
                    self.upgrade.source = Some(source);
                    return;
                }
                Ok(Some(locked)) => {
                    self.logs.predecessor = Some(source.predecessor);
                    self.pid_file = Some(locked);
                }
                Err(error) => {
                    self.abort_pending(&format!("binary upgrade failed: {error}"));
                    return;
                }
            }
        }
        let pending = self.pending.take().unwrap();
        self.timers.cancel(pending.startup_timer);
        let previous = self.active.replace(generation);
        self.broker.commit(generation, members.len());
        // The frozen cohort cannot read again. Let the new readers cover
        // their queues before releasing every old epoll watch and socket
        // at once. Mixed listeners still quiesce immediately and retirement
        // deadlines always run from commit, including on a failed handoff.
        if let Some(old) = previous {
            let drain = self.config.process.drain_timeout_ms;
            if !self.bindings.managed.is_empty()
                && self.bindings.tcp.is_empty()
                && self.bindings.udp.is_empty()
                && (drain == 0 || drain >= 100)
            {
                #[cfg(target_os = "linux")]
                let spread = pending.bindings.tcp.is_empty()
                    && pending.bindings.udp.is_empty()
                    && spread_udp_quit(
                        self.broker.retained(),
                        self.bindings.slots.len(),
                        members.len(),
                        pending.bindings.managed_cpus,
                        drain,
                    );
                #[cfg(windows)]
                let spread = false;
                self.deferred_udp_quit = Some(UdpQuit::new(old, Instant::now(), spread));
            }
        }
        self.logger = pending.candidate.logger;
        self.config = pending.candidate.config;
        self.logs
            .reconfigure(&self.config.logging, pending.log_calendar);
        self.fingerprint = pending.candidate.fingerprint;
        self.bindings = pending.bindings;
        self.listeners_dirty = true;
        self.udp_changed = !self.bindings.udp.is_empty();
        self.backing.commit();
        self.ever_active = true;
        for module in self.registry.modules() {
            module.on_generation_committed(generation, &self.shared);
        }
        if !self.broker.enabled() {
            self.status
                .finish(ReloadResult::Success, Some(generation), None);
        }
        if upgrading {
            for slot in &members {
                self.queue(*slot, Wire::Activate);
            }
        }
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
            self.restarts.retain(|_, r| {
                if r.source.generation == old {
                    self.timers.cancel(r.timer);
                    false
                } else {
                    true
                }
            });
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

    // Candidates may acknowledge Activate before the generation commits. Do
    // not let them consume datagrams until rollback is impossible and each
    // previous receiver for their addresses has acknowledged revocation or
    // exited. A stalled worker must not block unrelated UDP listeners.
    fn grant_udp(&mut self) {
        if !std::mem::take(&mut self.udp_changed) || self.bindings.udp.is_empty() {
            return;
        }
        // Reuseport members are distinct queues, even on the same address.
        // Multiple old readers of one shared queue must all relinquish it.
        let mut held = BTreeSet::new();
        let mut messages = Vec::new();
        for c in self
            .children
            .values_mut()
            .filter(|c| !c.udp_granted.is_empty() && c.retiring.is_some())
        {
            let sockets = &c.bindings.udp[&c.info.slot];
            if !c.quiesced {
                held.extend(c.udp_granted.iter().map(|&i| sockets[i].socket()));
                continue;
            }
            let mut release = Vec::new();
            for &i in &c.udp_retained {
                if self
                    .bindings
                    .udp_queues
                    .contains_key(&sockets[i].binding.address)
                {
                    held.insert(sockets[i].socket());
                    release.push(i);
                }
            }
            if !release.is_empty() && c.udp_release.is_none() {
                c.udp_release = Some(release.clone());
                messages.push((c.info.slot, Wire::UdpRelease(release)));
            }
        }
        for (slot, assigned) in &self.bindings.udp {
            if let Some(c) = self.children.get_mut(slot) {
                // QuitAwaitUdp keeps the committed relay alive even when
                // graceful stop arrives while the previous owner is revoking.
                let ready = if self.stopping {
                    c.quiesced && c.terminated.is_none()
                } else {
                    c.activated && c.retiring.is_none()
                };
                if Some(c.info.generation) != self.active
                    || !ready
                    || c.udp_granted.len() == assigned.len()
                    || !c.accepts_control()
                {
                    continue;
                }
                let mut grants = Vec::new();
                for (index, assignment) in assigned.iter().enumerate() {
                    if !held.contains(&assignment.socket()) && c.udp_granted.insert(index) {
                        grants.push(index);
                    }
                }
                if c.udp_granted.len() == assigned.len() {
                    messages.push((*slot, Wire::UdpOwnership(true)));
                } else if !grants.is_empty() {
                    messages.push((*slot, Wire::UdpGrant(grants)));
                }
            }
        }
        // An inline flush on a full outbox may see a retiring worker
        // close. Use the supervisor queue so it drains any final replies.
        for (slot, message) in messages {
            self.queue(slot, message);
        }
    }

    fn retire(&mut self, slot: usize, now: Instant) {
        if let Some(c) = self.children.get_mut(&slot) {
            if c.retiring.is_some() {
                return;
            }
            c.retiring = Some(now);
            // A replacement still blocked in start cannot process Quit. Its
            // startup deadline must survive even an unlimited graceful drain.
            // Activated or Quiesced proves it has reached the control loop.
            if c.activated {
                cancel_timer(&self.timers, &mut c.startup_timer);
            }
            // Zero explicitly means unlimited graceful drain, never an
            // immediate TERM and never an automatic KILL.
            if c.config.process.drain_timeout_ms > 0 {
                c.drain_timer = Some(schedule_supervisor(
                    &self.timers,
                    &self.supervisor_inbox,
                    now + Duration::from_millis(c.config.process.drain_timeout_ms),
                    SupervisorAction::Drain(c.info.clone()),
                ));
            }
            if self
                .deferred_udp_quit
                .as_ref()
                .is_some_and(|plan| c.info.generation == plan.generation)
            {
                return;
            }
            let awaiting_udp = self.stopping
                && Some(c.info.generation) == self.active
                && c.bindings
                    .udp
                    .get(&slot)
                    .is_some_and(|assigned| c.udp_granted.len() < assigned.len());
            // Preserve reads during final graceful shutdown, when there can
            // be no successor waiting for the same datagrams.
            if !c.udp_granted.is_empty() && !self.stopping {
                let sockets = &c.bindings.udp[&slot];
                let release: Vec<_> = c
                    .udp_granted
                    .iter()
                    .copied()
                    .filter(|&i| {
                        self.bindings
                            .udp_queues
                            .contains_key(&sockets[i].binding.address)
                    })
                    .collect();
                if release.len() == c.udp_granted.len() {
                    self.queue(slot, Wire::UdpOwnership(false));
                } else {
                    // An unclaimed socket remains the only path for ACKs and
                    // request data. Quit will stop all new QUIC admissions.
                    c.udp_retained.clone_from(&c.udp_granted);
                    c.udp_release = Some(release.clone());
                    self.queue(slot, Wire::UdpRelease(release));
                }
            }
            self.queue(
                slot,
                if awaiting_udp {
                    Wire::QuitAwaitUdp
                } else {
                    Wire::Quit
                },
            );
        }
    }
    fn release_udp_quit(&mut self) {
        if self.deferred_udp_quit.is_some() {
            self.release_udp_quit_at(Instant::now());
        }
    }
    fn release_udp_quit_at(&mut self, now: Instant) {
        let Some(plan) = &self.deferred_udp_quit else {
            return;
        };
        let spread = !self.stopping && now < plan.finish;
        if !self.stopping && now < plan.next {
            let waiting = match plan.last {
                None => !self.broker.serving(),
                Some(slot) => {
                    spread
                        && self.children.get(&slot).is_some_and(|c| {
                            c.info.generation == plan.generation && !c.quiesced && !c.channel_failed
                        })
                }
            };
            if waiting {
                return;
            }
        }
        // The cohort is frozen at commit. No same-generation replacements
        // can be added, and a reaped slot can only belong to a newer cohort.
        let mut pending = self
            .children
            .iter()
            .filter(|(slot, c)| {
                plan.last.is_none_or(|last| **slot > last)
                    && c.info.generation == plan.generation
                    && c.retiring.is_some()
                    && !c.quiesced
            })
            .map(|(&slot, _)| slot);
        if spread {
            if let Some(slot) = pending.next() {
                if pending.next().is_some() {
                    let plan = self.deferred_udp_quit.as_mut().unwrap();
                    plan.last = Some(slot);
                    plan.next = now + Duration::from_millis(12);
                } else {
                    self.deferred_udp_quit = None;
                }
                self.queue(slot, Wire::Quit);
            } else {
                self.deferred_udp_quit = None;
            }
            return;
        }
        let slots: Vec<_> = pending.collect();
        self.deferred_udp_quit = None;
        for slot in slots {
            self.queue(slot, Wire::Quit);
        }
    }
    fn abort_pending(&mut self, reason: &str) {
        if let Some(pending) = self.pending.take() {
            self.broker.abort(pending.generation);
            let (result, summary) = if self.stopping {
                (ReloadResult::Cancelled, "master stopping")
            } else if reason == "startup timeout" {
                (ReloadResult::RolledBack, "startup timeout")
            } else {
                (ReloadResult::RolledBack, "worker startup failed")
            };
            self.status
                .finish(result, Some(pending.generation), Some(summary));
            self.upgrade.source.take();
            self.listeners_dirty = true;
            self.timers.cancel(pending.startup_timer);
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
                c.cancel_timers(&self.timers);
                c.retiring = Some(Instant::now());
                c.kill();
            }
        }
    }

    fn reap(&mut self) {
        // Only wait for our tracked children; do not consume unrelated library users' children.
        let slots: Vec<_> = self.children.keys().copied().collect();
        for slot in slots {
            let Some(status) = self.children.get_mut(&slot).unwrap().exit_status() else {
                continue;
            };
            let mut child = self.children.remove(&slot).unwrap();
            self.broker.reap(slot, child.info.generation);
            // A crashed worker cannot release its endpoint counts. Reset
            // only after waitpid and before the same slot can be restarted.
            #[cfg(target_os = "linux")]
            if let Some((activity, index)) = child.bindings.activity_slot(slot) {
                activity.store(index, 0).expect("worker index");
            }
            self.listeners_dirty = true;
            let pid = child.info.pid;
            // A replacement can be the only survivor; it cannot rely on
            // seeing the RemovePeer frame sent to already-running workers.
            self.reaped.insert(slot, child.info.incarnation);
            super::ownership::exited(&self.shared, child.info.incarnation);
            self.udp_changed |= !child.udp_granted.is_empty()
                && (!child.quiesced || !child.udp_retained.is_empty());
            child.cancel_timers(&self.timers);
            #[cfg(target_os = "linux")]
            let _ = self.poller.delete(child.channel.as_raw_fd());
            self.logger.report(
                if child.awaiting_exit && status != 0 {
                    Level::Error
                } else {
                    Level::Info
                },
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
                self.schedule_restart(child.info, child.config, child.bindings);
            }
        }
        self.draining.retain(|generation, _| {
            self.children
                .values()
                .any(|c| c.info.generation == *generation)
        });
        self.cleanup_listeners();
    }

    // Send the new channel only after the independent lifecycle pipe has
    // authenticated the previous epoch. A dying child must not consume two
    // restart credits just because its registry EOF won the race with reap.
    fn reconnect_registry(&mut self, slot: usize) -> std::io::Result<bool> {
        let Some((access, epoch, through)) = self.broker.renewal(slot) else {
            return Ok(false);
        };
        let Some(child) = self.children.get(&slot) else {
            return Ok(false);
        };
        if self.stopping
            || !child.accepts_control()
            || child.retiring.is_some()
            || child.kill_requested
            || Some(child.info.generation) != self.active
        {
            return Ok(false);
        }
        let policy = &child.config.process.restart;
        let history = self.failures.entry(slot).or_default();
        let now = Instant::now();
        history.retain(|t| now.duration_since(*t) < Duration::from_millis(policy.window_ms));
        if history.len() >= policy.max_retries as usize {
            return Ok(false);
        }
        // Do not repeatedly poll a dead pipe during the proof window.
        #[cfg(target_os = "linux")]
        self.broker.unwatch(slot, &self.poller);
        if !child.outbox.is_empty() || !self.broker.registry_requested(slot) {
            return Ok(self.broker.defer_registry(slot));
        }
        #[cfg(target_os = "linux")]
        let (tx, rx) = Channel::pair()?;
        #[cfg(target_os = "linux")]
        self.poller.add(tx.as_raw_fd(), super::udp::CUSTODY_TOKEN)?;
        #[cfg(target_os = "linux")]
        let (token, fd) = (String::new(), Some(rx.as_raw_fd()));
        #[cfg(windows)]
        let (token, fd) = (PeerNamespace::new()?.0, None);
        #[cfg(windows)]
        let tx = Channel::listen(&token)?;
        if let Err(e) = child.channel.send(
            &Wire::RegistryResume {
                access,
                epoch,
                through,
                pid: std::process::id(),
                token,
            },
            fd,
        ) {
            if e.kind() == std::io::ErrorKind::WouldBlock {
                return Ok(self.broker.defer_registry(slot));
            }
            return Err(e);
        }
        history.push_back(now);
        self.broker.rebind(
            slot,
            super::udp_channel::UdpChannel::new(tx, child.info.pid as u32),
            epoch,
            through,
            child.config.process.startup_timeout_ms,
        )?;
        self.logger.report(Level::Info,"master",format_args!("master: renewing UDP registry slot={slot} access={access} epoch={epoch} through={through}"));
        Ok(true)
    }

    fn repair_udp(&mut self) -> std::io::Result<()> {
        let Some((slot, previous)) = self.broker.repair() else {
            return Ok(());
        };
        if self.stopping {
            return Ok(());
        }
        let Some(child) = self.children.get(&slot) else {
            self.broker.cancel_repair(slot);
            return Ok(());
        };
        if !child.accepts_control()
            || child.retiring.is_some()
            || child.kill_requested
            || Some(child.info.generation) != self.active
        {
            self.broker.cancel_repair(slot);
            return Ok(());
        }
        let policy = &child.config.process.restart;
        let history = self.failures.entry(slot).or_default();
        let now = Instant::now();
        history.retain(|t| now.duration_since(*t) < Duration::from_millis(policy.window_ms));
        if history.len() >= policy.max_retries as usize {
            self.broker.cancel_repair(slot);
            return Ok(());
        }
        if self.broker.repair_overdue(slot) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "UDP reinstall send timeout",
            ));
        }
        if !child.outbox.is_empty() {
            return Ok(());
        }
        let layout = child
            .bindings
            .managed_layout(slot, self.broker.bank(child.info.generation))
            .ok_or_else(|| std::io::Error::other("missing UDP repair plan"))?;
        let access = super::udp::Broker::repair_access(previous, self.next_incarnation)?;
        #[cfg(target_os = "linux")]
        let (tx, rx) = Channel::pair()?;
        #[cfg(target_os = "linux")]
        self.poller.add(tx.as_raw_fd(), super::udp::CUSTODY_TOKEN)?;
        #[cfg(target_os = "linux")]
        let (token, fd) = (String::new(), Some(rx.as_raw_fd()));
        #[cfg(windows)]
        let (token, fd) = (PeerNamespace::new()?.0, None);
        #[cfg(windows)]
        let tx = Channel::listen(&token)?;
        if let Err(error) = child.channel.send(
            &Wire::RestoreManagedUdp {
                previous,
                access,
                pid: std::process::id(),
                token,
            },
            fd,
        ) {
            if error.kind() == std::io::ErrorKind::WouldBlock {
                return Ok(());
            }
            return Err(error);
        }
        self.next_incarnation += 1;
        history.push_back(now);
        self.broker.reinstall(
            slot,
            access,
            layout,
            super::udp_channel::UdpChannel::new(tx, child.info.pid as u32),
            child.config.process.startup_timeout_ms,
        );
        self.logger.report(
            Level::Info,
            "master",
            format_args!(
                "master: reinstalling UDP slot={slot} pid={} previous={previous} access={access}",
                child.info.pid
            ),
        );
        Ok(())
    }

    fn schedule_restart(&mut self, source: PeerInfo, config: Arc<Config>, bindings: Arc<Bindings>) {
        let slot = source.slot;
        let generation = source.generation;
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
            self.broker.park(slot);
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
        let timer = schedule_supervisor(
            &self.timers,
            &self.supervisor_inbox,
            now + Duration::from_millis(delay),
            SupervisorAction::Restart(source.clone()),
        );
        if let Some(previous) = self.restarts.insert(
            slot,
            Restart {
                source,
                timer,
                config,
                bindings,
            },
        ) {
            self.timers.cancel(previous.timer);
        }
        self.logger.report(
            Level::Warn,
            "master",
            format_args!("master: restart scheduled slot={slot} backoff_ms={delay}"),
        );
    }

    fn terminate(&mut self, slot: usize, now: Instant) {
        let Some(c) = self.children.get_mut(&slot) else {
            return;
        };
        c.cancel_timers(&self.timers);
        #[cfg(windows)]
        c.kill();
        #[cfg(target_os = "linux")]
        unsafe {
            libc::kill(c.info.pid, libc::SIGTERM);
        }
        c.terminated = Some(now);
        c.kill_timer = Some(schedule_supervisor(
            &self.timers,
            &self.supervisor_inbox,
            now + Duration::from_millis(c.config.process.kill_timeout_ms),
            SupervisorAction::Kill(c.info.clone()),
        ));
        self.logger.report(
            Level::Warn,
            "master",
            format_args!("master: terminate slot={slot}"),
        );
    }

    fn process_supervisor_event(&mut self, event: SupervisorEvent) {
        let SupervisorEvent { timer, action } = event;
        match action {
            SupervisorAction::PendingStartup(generation) => {
                if self.pending.as_ref().is_some_and(|pending| {
                    pending.generation == generation && pending.startup_timer == timer
                }) {
                    self.abort_pending("startup timeout");
                }
            }
            SupervisorAction::ChildStartup(info) => {
                if let Some(c) = self.children.get_mut(&info.slot) {
                    if c.info == info
                        && c.startup_timer == Some(timer)
                        && (Some(info.generation) == self.active || c.retiring.is_some())
                        && !c.activated
                        && !c.quiesced
                        && !c.channel_failed
                    {
                        c.cancel_timers(&self.timers);
                        c.kill();
                    }
                }
            }
            SupervisorAction::Drain(info) => {
                if self.children.get(&info.slot).is_some_and(|c| {
                    c.info == info
                        && c.drain_timer == Some(timer)
                        && c.retiring.is_some()
                        && c.terminated.is_none()
                        && c.config.process.drain_timeout_ms > 0
                        && !c.channel_failed
                }) {
                    self.terminate(info.slot, Instant::now());
                }
            }
            SupervisorAction::Kill(info) => {
                if let Some(c) = self.children.get_mut(&info.slot) {
                    if c.info == info
                        && c.kill_timer == Some(timer)
                        && c.retiring.is_some()
                        && (c.terminated.is_some() || c.awaiting_exit)
                        && !c.channel_failed
                    {
                        c.cancel_timers(&self.timers);
                        if c.awaiting_exit {
                            c.fail_channel(
                                &self.poller,
                                &self.logger,
                                "worker did not exit after control EOF",
                            );
                            return;
                        }
                        c.kill();
                    }
                }
            }
            SupervisorAction::Restart(info) => {
                // A fired one-shot can already be in the inbox when cancelled.
                // Never remove a replacement Restart or touch a reused slot.
                if !self
                    .restarts
                    .get(&info.slot)
                    .is_some_and(|restart| restart.source == info && restart.timer == timer)
                {
                    return;
                }
                let restart = self.restarts.remove(&info.slot).unwrap();
                self.timers.cancel(restart.timer);
                if self.stopping
                    || Some(info.generation) != self.active
                    || self.children.contains_key(&info.slot)
                {
                    return;
                }
                if let Err(error) = self.spawn(
                    info.slot,
                    info.generation,
                    restart.config.clone(),
                    restart.bindings.clone(),
                    self.logger.clone(),
                ) {
                    self.logger.report(
                        Level::Error,
                        "master",
                        format_args!("master: respawn failed slot={}: {error}", info.slot),
                    );
                    if let Some(c) = self.children.get_mut(&info.slot) {
                        c.cancel_timers(&self.timers);
                        c.kill();
                    } else {
                        self.schedule_restart(info, restart.config, restart.bindings);
                    }
                }
            }
        }
    }

    fn dispatch_supervisor(&mut self) -> bool {
        let stats = self.timers.dispatch_with_budget(DispatchBudget::default());
        // Release the inbox lock before any handler can fork. Dispatch has also
        // returned, so no inherited timer service lock/callback is active.
        let events = {
            let mut inbox = self
                .supervisor_inbox
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            std::mem::take(&mut *inbox)
        };
        for event in events {
            self.process_supervisor_event(event);
        }
        stats.has_pending
    }

    fn progress_deferred_reload(&mut self) {
        if !self.stopping
            && self.pending.is_none()
            && self.udp_handoff_settled()
            && self
                .deferred_reload
                .as_ref()
                .is_some_and(|c| self.draining.len() < c.config.process.max_draining_generations)
        {
            let candidate = self.deferred_reload.take().unwrap();
            if let Err(error) = self.begin_generation(candidate) {
                self.status.finish(
                    ReloadResult::Rejected,
                    None,
                    Some("deferred generation preparation failed"),
                );
                self.logger.report(
                    Level::Warn,
                    "master",
                    format_args!("master: deferred reload failed: {error}"),
                );
            }
        }
    }

    fn cleanup_listeners(&mut self) {
        if !std::mem::take(&mut self.listeners_dirty) {
            return;
        }
        let mut tcp = BTreeSet::new();
        let mut udp = BTreeSet::new();
        let mut seen = BTreeSet::new();
        for plan in std::iter::once(&self.bindings)
            .filter(|_| !self.stopping)
            .chain(self.pending.iter().map(|p| &p.bindings))
        {
            seen.insert(Arc::as_ptr(plan));
            tcp.extend(plan.tcp.iter().map(|b| b.address));
            udp.extend(plan.udp_queues.keys().copied());
        }
        // A quiesced UDP worker retains its socket for final sends. Keep a
        // reusable master descriptor until the last such worker exits, even if
        // a reload temporarily removes and then re-adds this address.
        for c in self.children.values() {
            // Every worker shares its generation's TCP plan.
            if !c.quiesced && seen.insert(Arc::as_ptr(&c.bindings)) {
                tcp.extend(c.bindings.tcp.iter().map(|b| b.address));
            }
            if let Some(assigned) = c.bindings.udp.get(&c.info.slot) {
                udp.extend(assigned.iter().map(|b| b.binding.address));
            }
            if let Some(assigned) = c.bindings.managed_udp.get(&c.info.slot) {
                udp.extend(assigned.iter().map(|b| b.binding.address));
            }
        }
        self.listeners.retain(|address, _| tcp.contains(address));
        self.udp_listeners
            .retain(|address, _| udp.contains(address));
    }
    fn stop(&mut self, fast: bool) {
        self.cancel_upgrade();
        self.stopping = true;
        self.release_udp_quit();
        // No more workers or successors can inherit these senders. Readers
        // forwarding for older binaries already have their own copies.
        self.upgrade.routes = Default::default();
        self.listeners_dirty = true;
        if self.deferred_reload.take().is_some() {
            self.status
                .finish(ReloadResult::Cancelled, None, Some("master stopping"));
        }
        for (_, restart) in std::mem::take(&mut self.restarts) {
            self.timers.cancel(restart.timer);
        }
        self.abort_pending("master stopping");
        if self.status.current.is_some() {
            self.status.finish(
                ReloadResult::Cancelled,
                self.active,
                Some("master stopping"),
            );
        }
        let slots: Vec<_> = self.children.keys().copied().collect();
        let now = Instant::now();
        for slot in slots {
            self.retire(slot, now);
            if fast {
                self.terminate(slot, now);
            }
        }
    }
    fn event_loop(&mut self) -> Result<()> {
        let mut exit_watch = super::ownership::ExitWatch::new(&self.shared)?;
        loop {
            self.flush();
            // next_timeout returns zero for due/unfinished timer work, including
            // maintenance or callbacks left over by the default dual budget.
            let timeout = self.timers.next_timeout(self.logs.poll_limit());
            let timeout_ms = timeout
                .as_nanos()
                .div_ceil(1_000_000)
                .min(self.broker.wait_limit_ms())
                .min(self.upgrade.wait_limit_ms())
                .min(if self.deferred_udp_quit.is_some() {
                    1
                } else {
                    20
                }) as i32;
            #[cfg(target_os = "linux")]
            {
                let events = match self.poller.wait(timeout_ms) {
                    Ok(v) => v,
                    Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(e) => return Err(e.into()),
                };
                for token in events {
                    if token == 0 {
                        // Signal numbers are not control priorities. Do not
                        // launch workers when a stop is in the same batch.
                        // A forced reload also covers any conditional request.
                        let signals = self.signals.drain()?;
                        if signals.contains(&libc::SIGTERM) || signals.contains(&libc::SIGINT) {
                            self.stop(true);
                        } else if signals.contains(&libc::SIGQUIT) {
                            self.stop(false);
                        } else {
                            self.logs.requested |= signals.contains(&libc::SIGUSR2);
                            if signals.contains(&libc::SIGHUP) {
                                self.reload(ReloadMode::Force);
                            } else if signals.contains(&libc::SIGUSR1) {
                                self.reload(ReloadMode::IfChanged);
                            }
                        }
                    } else if token == upgrade::LISTEN {
                        self.accept_upgrade();
                    } else if !matches!(
                        token,
                        upgrade::SESSION | super::udp::CUSTODY_TOKEN | status::WAKE
                    ) {
                        self.receive((token - 1) as usize);
                    }
                }
            }
            #[cfg(windows)]
            {
                // Control pipes are nonblocking. Check all children at least once
                // per supervision turn, independent of Win32's 64-handle wait limit.
                // The candidate already owns socket handles here. Its
                // bindings are only published after the ownership barrier.
                let timeout_ms = if self.broker.enabled() && timeout_ms > 0 {
                    std::thread::sleep(Duration::from_micros(500));
                    0
                } else if !self.upgrade.busy() {
                    timeout_ms
                } else if self.udp_listeners.is_empty() {
                    timeout_ms.min(1)
                } else {
                    // A 1ms Win32 wait may round up to a full system tick.
                    // Several such waits in succession stall UDP reception.
                    // Use Rust's high-resolution sleep only in handoff.
                    if timeout_ms > 0 {
                        std::thread::sleep(Duration::from_micros(250));
                    }
                    0
                };
                match self.poller.wait(timeout_ms as u32)? {
                    Some(super::Control::Reload) => self.reload(ReloadMode::Force),
                    Some(super::Control::ReloadIfChanged) => self.reload(ReloadMode::IfChanged),
                    Some(super::Control::Stop) => self.stop(false),
                    Some(super::Control::Reopen) => self.logs.requested = true,
                    None => {}
                }
                for slot in self.children.keys().copied().collect::<Vec<_>>() {
                    self.receive(slot);
                }
            }
            self.reap();
            exit_watch.poll();
            for (slot, error) in self.broker.service_with_clock(&mut self.next_incarnation) {
                match self.reconnect_registry(slot) {
                    Ok(true) => continue,
                    Err(e) => self.logger.report(
                        Level::Warn,
                        "master",
                        format_args!("registry replacement failed: {e}"),
                    ),
                    _ => {}
                }
                if let Some(child) = self.children.get_mut(&slot) {
                    if child.retiring.is_none() && !self.stopping {
                        if self.broker.awaiting_stop(slot) {
                            self.logger.report(
                                Level::Warn,
                                "master",
                                format_args!(
                                    "master: retaining UDP isolation slot={slot}: {error}"
                                ),
                            );
                        } else if let Some(access) = self.broker.revoke(slot) {
                            #[cfg(target_os = "linux")]
                            self.broker.unwatch(slot, &self.poller);
                            self.logger.report(Level::Warn,"master", format_args!("master: isolating managed UDP slot={slot} access={access}: {error}"));
                            self.queue(slot, Wire::StopManagedUdp(access));
                        } else {
                            child.fail_channel(
                                &self.poller,
                                &self.logger,
                                format_args!("UDP custody: {error}"),
                            );
                        }
                    }
                }
            }
            if let Err(error) = self.repair_udp() {
                if let Some((slot, _)) = self.broker.repair() {
                    self.broker.cancel_repair(slot);
                    self.logger.report(
                        Level::Warn,
                        "master",
                        format_args!("master: UDP restore remains parked slot={slot}: {error}"),
                    );
                }
            }
            // Consume queued UDP release acknowledgements from a cancelled
            // offer before snapshotting owners for an immediate retry.
            #[cfg(windows)]
            if !self.upgrade.busy() {
                self.accept_upgrade();
            }
            self.progress_upgrade();
            let health = Instant::now() >= self.next_health;
            self.manage_logs(health);
            if health {
                self.next_health = Instant::now() + Duration::from_secs(1);
                self.upgrade.routes.prune();
                // Quiescence stops new accepts, but only a closed inbox
                // proves that the worker no longer needs relayed datagrams.
                #[cfg(target_os = "linux")]
                for child in self.children.values_mut().filter(|c| c.quiesced) {
                    child
                        .upgrade_tx
                        .take_if(|tx| !crate::net::quic::inbox_alive(tx));
                }
                for (name, shard) in self.shared.quarantined() {
                    if self.reported_zones.insert((name.to_owned(), shard)) {
                        self.logger.report(
                            Level::Error,
                            "master",
                            format_args!("master: shared zone {name} shard={shard} quarantined"),
                        );
                    }
                }
            }
            // Do not commit a pending generation while budgeted due work can
            // still contain its hard startup timeout. Drain the backlog with
            // zero-wait turns, keeping control I/O and reaping ahead of timers.
            if !self.dispatch_supervisor() {
                self.progress_pending();
            }
            self.grant_udp();
            self.release_udp_quit();
            self.progress_deferred_reload();
            if self.status.current.is_some()
                && self.pending.is_none()
                && self.deferred_reload.is_none()
                && self.broker.enabled()
                && self.broker.serving()
                && !self.stopping
            {
                if self.broker.degraded() {
                    self.status.finish(
                        ReloadResult::Degraded,
                        self.active,
                        Some("managed UDP readers parked"),
                    );
                } else {
                    self.status.finish(ReloadResult::Success, self.active, None);
                }
            }
            self.serve_status();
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
        self.timers.shutdown();
        self.supervisor_inbox
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clear();
        for child in self.children.values_mut() {
            child.kill();
        }
        // A supervisor error can bypass the normal reap loop. The other
        // master may still be using this mapping after we return.
        for child in self.children.values_mut() {
            #[cfg(windows)]
            let exited = {
                child.channel.wait();
                child.exit_status().is_some()
            };
            #[cfg(target_os = "linux")]
            let exited = loop {
                let rc = unsafe { libc::waitpid(child.info.pid, std::ptr::null_mut(), 0) };
                if rc > 0 {
                    break true;
                }
                let error = std::io::Error::last_os_error();
                if error.kind() != std::io::ErrorKind::Interrupted {
                    break error.raw_os_error() == Some(libc::ECHILD);
                }
            };
            if exited {
                super::ownership::exited(&self.shared, child.info.incarnation);
            }
        }
        #[cfg(target_os = "linux")]
        if let Some(pid) = self.pid_file.as_ref().filter(|_| self.ever_active) {
            // A timed-out successor may still have a duplicate flock FD
            // queued in its socket. Only the last committed master releases
            // the lock, after reaping workers and closing its listeners.
            // A master that handed off successfully has no pid_file here.
            self.listeners.clear();
            self.udp_listeners.clear();
            // SAFETY: the PID file remains open for the entire call.
            unsafe { libc::flock(pid.file.as_raw_fd(), libc::LOCK_UN) };
        }
    }
}

#[cfg(test)]
mod udp_binding_tests {
    use super::*;
    use crate::{module::Module, net::ListenerSpec};

    struct Mixed;
    impl Module for Mixed {
        fn name(&self) -> &str {
            "mixed"
        }
        fn udp_listeners(&self, _: &Config) -> std::result::Result<Vec<ListenerSpec>, String> {
            Ok(["plain", "managed", "quic"]
                .into_iter()
                .enumerate()
                .map(|(i, name)| ListenerSpec {
                    name: name.into(),
                    address: SocketAddr::from(([127, 0, 0, 1], 8100 + i as u16)),
                })
                .collect())
        }
        fn is_quic_listener(&self, name: &str) -> bool {
            name == "quic"
        }
        fn udp_policy(&self, _: &Config, name: &str) -> std::result::Result<UdpPolicy, String> {
            Ok(match name {
                "managed" => UdpPolicy::Managed(Default::default()),
                #[cfg(target_os = "linux")]
                "plain" => UdpPolicy::PlainGroup(3),
                #[cfg(windows)]
                "plain" => UdpPolicy::SharedConcurrent,
                _ => UdpPolicy::PlainSingle,
            })
        }
    }

    #[test]
    fn mixed_udp_plans_preserve_legacy_indices_and_generation_local_readers() {
        let mut registry = Registry::new();
        registry.register(Arc::new(Mixed)).unwrap();
        let build = |slots: &[usize], active: &Bindings| {
            let mut config = Config::default();
            config.process.workers = slots.len();
            Bindings::plan(&registry, &config, slots, |addr| {
                active.udp_queues.get(&addr).copied()
            })
            .unwrap()
        };
        let full = build(&[8, 2, 9, 11], &Bindings::default());
        assert_eq!(full.plain_groups.len(), 1);
        assert_eq!(full.managed.len(), 1);
        let mut shrunk = build(&[1, 13], &full);
        let grown = build(&[3, 5, 6, 12, 14, 16], &shrunk);
        full.check_managed_reload(&shrunk).unwrap();
        shrunk.check_managed_reload(&grown).unwrap();
        for plan in [&full, &shrunk, &grown] {
            for (reader, &slot) in plan.slots.iter().enumerate() {
                let layout = plan.managed_layout(slot, 1).unwrap();
                assert_eq!(
                    (layout.reader, layout.workers, layout.bank),
                    (reader, plan.slots.len(), 1)
                );
                assert!(layout.sockets.iter().all(|(b, _)| b.name == "managed"));
                let managed: Vec<_> = layout.sockets.iter().map(|(_, q)| *q).collect();
                let assigned = &plan.udp[&slot];
                let last = assigned.last().unwrap();
                assert!(last.quic && last.binding.name == "quic");
                let plain: Vec<_> = assigned
                    .iter()
                    .filter(|b| !b.quic)
                    .map(|b| {
                        assert_eq!(b.binding.name, "plain");
                        b.queue
                    })
                    .collect();
                #[cfg(target_os = "linux")]
                {
                    let queues = |count| {
                        (reader..count)
                            .step_by(plan.slots.len())
                            .collect::<Vec<_>>()
                    };
                    assert_eq!(plain, queues(3));
                    assert_eq!(managed, queues(8));
                    // Retain the four original QUIC queues. Two workers each
                    // drive two queues after shrink, then six share four.
                    let quic: Vec<_> = assigned
                        .iter()
                        .filter(|a| a.quic)
                        .map(|a| a.queue)
                        .collect();
                    let width = full.slots.len();
                    let expected: Vec<_> = queues(width.max(plan.slots.len()))
                        .into_iter()
                        .map(|i| i % width)
                        .collect();
                    assert_eq!(quic, expected);
                }
                #[cfg(windows)]
                {
                    assert_eq!(plain, [0]);
                    assert_eq!(managed, [0]);
                }
            }
        }
        shrunk.managed_udp.get_mut(&1).unwrap()[0].binding.name = "new".into();
        assert!(full.check_managed_reload(&shrunk).is_err());
        assert!(full.check_managed_reload(&Bindings::default()).is_err());
        assert!(Bindings::default().check_managed_reload(&full).is_err());
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use crate::ipc::{InitFrame, Packet};

    impl Child {
        fn queue(
            &mut self,
            message: Wire,
            poller: &Poller,
            logger: &Logger,
        ) -> Option<std::io::Error> {
            self.enqueue(EncodedControl::message(&message), poller, logger)
        }
    }

    struct TestDir(PathBuf);
    impl TestDir {
        fn new(label: &str) -> Self {
            use std::sync::atomic::{AtomicU64, Ordering};
            static SERIAL: AtomicU64 = AtomicU64::new(0);
            let unique = SERIAL.fetch_add(1, Ordering::Relaxed);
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

    #[test]
    fn worker_error_and_unwind_diagnostics_drain_before_control_closes() {
        // run_worker resets signal dispositions, so run outside the suite.
        if isolated_test("worker_error_and_unwind_diagnostics_drain_before_control_closes") {
            return;
        }
        let dir = TestDir::new("worker-exit");
        for (case, expected_code, diagnostic) in [
            ("start", 1, "module failed"),
            ("run", 1, "run failed"),
            ("panic", 101, "panicked"),
        ] {
            let mut config = Config::default().logging;
            config.directory = dir.0.clone();
            config.format = "{message}".into();
            config.outputs.info = vec![format!("file:{case}")];
            config.outputs.error = config.outputs.info.clone();
            let (master, child) = Channel::pair().unwrap();
            let code = run_worker(&child, Logger::open(&config).unwrap(), |logger| {
                logger.info("test", "before")?;
                match case {
                    "start" => Ok(worker::Exit::StartFailed(FailureFrame {
                        message: diagnostic.into(),
                    })),
                    "run" => Err(diagnostic.into()),
                    _ => panic!("injected worker panic"),
                }
            });
            assert_eq!(code, expected_code);
            assert_eq!(
                std::fs::read_to_string(dir.0.join(case)).unwrap(),
                format!("before\nworker: {diagnostic}\n")
            );
            if case == "start" {
                let frame = master.recv::<Wire>().unwrap().unwrap();
                assert!(
                    matches!(frame.message, Wire::Failed(error) if error.message == diagnostic)
                );
            }
            assert!(master.recv::<Wire>().unwrap().is_none());
        }
    }

    #[test]
    fn dummy_worker() {
        if std::env::var_os("AEG_MAIA_DUMMY_WORKER").is_some() {
            std::thread::sleep(Duration::from_secs(10));
        }
    }

    // Every test Child owns an actual unreaped subprocess; no synthetic PID can
    // accidentally signal an unrelated process, even when an assertion fails.
    struct TestProcess(libc::pid_t);
    impl TestProcess {
        fn spawn() -> Self {
            // exec closes earlier workers' CLOEXEC channels and locks before
            // spawn returns. TestProcess or Master owns the waitpid below.
            let pid = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "process::master::tests::dummy_worker",
                    "--test-threads=1",
                ])
                .env("AEG_MAIA_DUMMY_WORKER", "1")
                .stdout(std::process::Stdio::null())
                .spawn()
                .unwrap()
                .id();
            Self(pid as libc::pid_t)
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

    #[test]
    fn later_test_child_does_not_keep_an_earlier_channel_open() {
        if isolated_test("later_test_child_does_not_keep_an_earlier_channel_open") {
            return;
        }
        let mut poller = Poller::new().unwrap();
        let (first, peer, _first_process) = test_child(0, &poller);
        let (second, _second_peer, _second_process) = test_child(1, &poller);
        drop(peer);
        assert_eq!(poller.wait(1000).unwrap(), [1]);
        assert!(matches!(
            first.channel.recv::<Wire>(),
            Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof
        ));
        assert_pid_running(second.info.pid);
    }

    fn test_child(slot: usize, poller: &Poller) -> (Child, Channel, TestProcess) {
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
            bindings: Arc::default(),
            ready: true,
            activated: true,
            quiesced: false,
            upgrade_tx: None,
            udp_granted: BTreeSet::new(),
            udp_retained: BTreeSet::new(),
            udp_release: None,
            startup_timer: None,
            drain_timer: None,
            kill_timer: None,
            retiring: None,
            terminated: None,
            kill_requested: false,
            channel_failed: false,
            awaiting_exit: false,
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
        // Isolate child-owning tests from other tests' signal state and forked
        // descriptor copies. Production reap targets tracked PIDs; exec also
        // closes inherited CLOEXEC endpoints that could otherwise hide peer EOF.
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
    fn descriptor_usage_counts_sparse_open_files_and_one_directory_slot() {
        if isolated_test("descriptor_usage_counts_sparse_open_files_and_one_directory_slot") {
            return;
        }
        let baseline = descriptor_usage().unwrap().0;
        let mut files = (0..16)
            .map(|_| std::fs::File::open("/dev/null").unwrap())
            .collect::<Vec<_>>();
        files.remove(1);
        files.remove(3);
        let open = descriptor_usage().unwrap().0;
        assert_eq!(open, baseline + files.len());
        assert_eq!(open, std::fs::read_dir("/proc/self/fd").unwrap().count());
        drop(files);
        assert_eq!(descriptor_usage().unwrap().0, baseline);
    }

    pub(super) fn with_test_master<T>(
        backend: crate::timer::TimerBackend,
        test: impl FnOnce(&mut Master) -> T,
    ) -> T {
        let dir = TestDir::new("supervisor-timers");
        let _mask = super::super::SignalMask::save().unwrap();
        let path = dir.0.join("maia.toml");
        std::fs::write(&path, "").unwrap();
        let mut config = Config::default();
        config.process.workers = 1;
        config.timer.backend = backend;
        let config = Arc::new(config);
        let logger = Logger::open(&config.logging).unwrap();
        let signals = Signals::new().unwrap();
        let poller = Poller::new().unwrap();
        poller.add(signals.as_raw_fd(), 0).unwrap();
        let pid_file = PidFile::prepare(
            &dir.0.join("master.pid"),
            &[ConfigSource::open(&path).unwrap().1],
        )
        .unwrap();
        let upgrade = upgrade::Endpoint::prepare(&poller, &pid_file, None).unwrap();
        let (backing, shared) = upgrade::Backing::prepare(&config, &Registry::new(), None).unwrap();
        let mut master = Master {
            logs: logs::Management::default(),
            peer_namespace: PeerNamespace::new().unwrap(),
            path: path.clone(),
            registry: Registry::new(),
            config,
            fingerprint: [1; 32],
            logger,
            signals,
            status: status::Service::bind(&pid_file, &poller).unwrap(),
            upgrade,
            poller,
            shared,
            backing,
            next_health: Instant::now(),
            reported_zones: Default::default(),
            listeners: BTreeMap::new(),
            udp_listeners: BTreeMap::new(),
            broker: Default::default(),
            listeners_dirty: false,
            udp_changed: false,
            bindings: Arc::default(),
            children: BTreeMap::new(),
            reaped: BTreeMap::new(),
            restarts: BTreeMap::new(),
            failures: BTreeMap::new(),
            active: Some(1),
            pending: None,
            draining: BTreeMap::new(),
            next_generation: 2,
            next_incarnation: 2,
            stopping: false,
            ever_active: true,
            deferred_reload: None,
            deferred_udp_quit: None,
            timers: TimerService::with_backend(backend),
            supervisor_inbox: Arc::new(Mutex::new(VecDeque::new())),
            pid_file: Some(pid_file),
        };
        test(&mut master)
        // Master drops first, shutting down timers and reaping every owned PID,
        // even on assertion failure; only then is this thread's mask restored.
    }

    fn test_candidate(master: &Master) -> Candidate {
        Candidate {
            sources: Vec::new(),
            tls: Default::default(),
            config: master.config.clone(),
            logger: master.logger.clone(),
            fingerprint: [2; 32],
        }
    }

    fn insert_test_child(master: &mut Master, slot: usize) -> Channel {
        let (mut child, peer, mut process) = test_child(slot, &master.poller);
        child.config = master.config.clone();
        master.children.insert(slot, child);
        // Transfer exclusive PID ownership to Master, including panic cleanup.
        process.0 = 0;
        peer
    }

    fn future_event(master: &Master, action: SupervisorAction) -> TimerId {
        schedule_supervisor(
            &master.timers,
            &master.supervisor_inbox,
            Instant::now() + Duration::from_secs(60),
            action,
        )
    }

    fn assert_child_running(master: &Master, slot: usize) {
        assert_pid_running(master.children[&slot].info.pid);
    }

    fn assert_pid_running(pid: libc::pid_t) {
        // Leave the PID reserved for TestProcess or Master even on failure.
        let mut status: libc::siginfo_t = unsafe { std::mem::zeroed() };
        assert_eq!(
            unsafe {
                libc::waitid(
                    libc::P_PID,
                    pid as libc::id_t,
                    &mut status,
                    libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
                )
            },
            0
        );
        assert_eq!(unsafe { status.si_pid() }, 0, "worker {pid} exited early");
    }

    fn wait_child_exit(master: &Master, slot: usize) {
        // Observe without reaping: Master retains a real, unreaped PID through
        // all assertions, and is always responsible for the authoritative reap.
        let mut status: libc::siginfo_t = unsafe { std::mem::zeroed() };
        loop {
            let result = unsafe {
                libc::waitid(
                    libc::P_PID,
                    master.children[&slot].info.pid as libc::id_t,
                    &mut status,
                    libc::WEXITED | libc::WNOWAIT,
                )
            };
            if result == 0 {
                break;
            }
            assert_eq!(
                std::io::Error::last_os_error().kind(),
                std::io::ErrorKind::Interrupted
            );
        }
        assert_eq!(unsafe { status.si_status() }, libc::SIGKILL);
    }

    #[test]
    fn supervisor_child_events_reject_stale_generation_incarnation_and_token() {
        if isolated_test("supervisor_child_events_reject_stale_generation_incarnation_and_token") {
            return;
        }
        use crate::timer::TimerBackend::{RbTree, Wheel};
        for backend in [Wheel, RbTree] {
            with_test_master(backend, |master| {
                let _peer = insert_test_child(master, 0);
                let info = master.children[&0].info.clone();
                for kind in 0..3 {
                    let action = |info| match kind {
                        0 => SupervisorAction::ChildStartup(info),
                        1 => SupervisorAction::Drain(info),
                        _ => SupervisorAction::Kill(info),
                    };
                    let timer = future_event(master, action(info.clone()));
                    let wrong_timer = future_event(master, action(info.clone()));
                    {
                        let c = master.children.get_mut(&0).unwrap();
                        c.cancel_timers(&master.timers);
                        c.activated = false;
                        c.retiring = (kind > 0).then(Instant::now);
                        c.terminated = (kind == 2).then(Instant::now);
                        Arc::make_mut(&mut c.config).process.drain_timeout_ms = 10;
                        match kind {
                            0 => c.startup_timer = Some(timer),
                            1 => c.drain_timer = Some(timer),
                            _ => c.kill_timer = Some(timer),
                        }
                    }
                    for stale in [
                        PeerInfo {
                            generation: 2,
                            ..info.clone()
                        },
                        PeerInfo {
                            incarnation: 2,
                            ..info.clone()
                        },
                        PeerInfo {
                            slot: 1,
                            ..info.clone()
                        },
                        PeerInfo {
                            pid: info.pid + 1,
                            ..info.clone()
                        },
                    ] {
                        master.process_supervisor_event(SupervisorEvent {
                            timer,
                            action: action(stale),
                        });
                    }
                    master.process_supervisor_event(SupervisorEvent {
                        timer: wrong_timer,
                        action: action(info.clone()),
                    });
                    assert!(master.timers.contains(timer));
                    assert_child_running(master, 0);
                    master.timers.cancel(wrong_timer);
                }
            });
        }
    }

    #[test]
    fn supervisor_pending_rejects_stale_generation_and_already_queued_token() {
        if isolated_test("supervisor_pending_rejects_stale_generation_and_already_queued_token") {
            return;
        }
        use crate::timer::TimerBackend::{RbTree, Wheel};
        for backend in [Wheel, RbTree] {
            with_test_master(backend, |master| {
                let _peer = insert_test_child(master, 0);
                let old = schedule_supervisor(
                    &master.timers,
                    &master.supervisor_inbox,
                    Instant::now() - Duration::from_secs(1),
                    SupervisorAction::PendingStartup(1),
                );
                assert_eq!(master.timers.dispatch(1), 1);
                assert!(!master.timers.cancel(old)); // Already in the inbox.
                let current = future_event(master, SupervisorAction::PendingStartup(1));
                master.pending = Some(Pending {
                    generation: 1,
                    candidate: test_candidate(master),
                    log_calendar: Default::default(),
                    startup_timer: current,
                    startup_deadline: Instant::now() + Duration::from_secs(60),
                    bindings: master.bindings.clone(),
                    activating: false,
                });
                master.process_supervisor_event(SupervisorEvent {
                    timer: current,
                    action: SupervisorAction::PendingStartup(2),
                });
                master.dispatch_supervisor();
                assert_eq!(master.pending.as_ref().unwrap().startup_timer, current);
                assert_child_running(master, 0);
                master.process_supervisor_event(SupervisorEvent {
                    timer: current,
                    action: SupervisorAction::PendingStartup(1),
                });
                assert!(master.pending.is_none());
                assert!(!master.timers.contains(current));
                assert!(master.children[&0].retiring.is_some());
                wait_child_exit(master, 0);
                master.reap();
                assert!(master.children.is_empty());
                assert!(master.restarts.is_empty());
            });
        }
    }

    #[test]
    fn quiesced_eof_waits_for_reap_but_active_eof_is_fatal() {
        if isolated_test("quiesced_eof_waits_for_reap_but_active_eof_is_fatal") {
            return;
        }
        with_test_master(crate::timer::TimerBackend::Wheel, |master| {
            let peer = insert_test_child(master, 0);
            master.retire(0, Instant::now());
            peer.send(&Wire::Quiesced, None).unwrap();
            drop(peer);
            master.receive(0);
            assert!(master.children[&0].quiesced);
            assert!(!master.children[&0].channel_failed);
            master.flush();
            master.reap();
            assert_child_running(master, 0);
            let child = &master.children[&0];
            assert!(!child.accepts_control());
            assert!(child.outbox.is_empty());
            let event = SupervisorEvent {
                timer: child.kill_timer.unwrap(),
                action: SupervisorAction::Kill(child.info.clone()),
            };
            master.process_supervisor_event(event);
            assert!(master.children[&0].channel_failed);
            wait_child_exit(master, 0);

            // A live worker that has not quiesced cannot detach from supervision.
            drop(insert_test_child(master, 1));
            master.receive(1);
            assert!(master.children[&1].channel_failed);
            wait_child_exit(master, 1);
        });
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn large_udp_retirement_limits_bursts_without_holding_drain() {
        if isolated_test("large_udp_retirement_limits_bursts_without_holding_drain") {
            return;
        }
        assert!(spread_udp_quit(100_000, 3, 2, 4, 0));
        assert!(!spread_udp_quit(100_000, 3, 2, 8, 0));
        assert!(!spread_udp_quit(100_000, 3, 2, 4, 100));
        assert!(!spread_udp_quit(500, 3, 2, 4, 0));
        for mode in 0..6 {
            with_test_master(crate::timer::TimerBackend::Wheel, |master| {
                let peers = [0, 2, 3].map(|slot| insert_test_child(master, slot));
                let next = insert_test_child(master, 1);
                master.children.get_mut(&1).unwrap().info.generation = 2;
                master.active = Some(2);
                let now = Instant::now();
                master.deferred_udp_quit = Some(UdpQuit::new(1, now, true));
                for slot in [0, 2, 3] {
                    master.retire(slot, now);
                    assert_eq!(master.children[&slot].retiring, Some(now));
                }
                let check = |master: &mut Master, expected: [bool; 3]| {
                    master.release_udp_quit_at(now);
                    master.flush();
                    for (peer, expected) in peers.iter().zip(expected) {
                        let wire = peer.recv::<Wire>().unwrap();
                        assert_eq!(wire.is_some(), expected);
                        if let Some(wire) = wire {
                            assert!(matches!(wire.message, Wire::Quit));
                        }
                    }
                    assert!(next.recv::<Wire>().unwrap().is_none());
                };
                check(master, [true, false, false]);
                check(master, [false; 3]);
                // A parked reader may still have a process and control pipe
                // after it is gone from the broker.
                assert!(master.broker.settled());
                assert!(!master.udp_handoff_settled());
                match mode {
                    0 => {
                        peers[0].send(&Wire::Quiesced, None).unwrap();
                        master.receive(0);
                    }
                    1 => master.deferred_udp_quit.as_mut().unwrap().next = now,
                    2 => master.stopping = true,
                    3 => master.deferred_udp_quit.as_mut().unwrap().finish = now,
                    4 => master.children.get_mut(&0).unwrap().info.generation = 2,
                    _ => master.children.get_mut(&0).unwrap().channel_failed = true,
                }
                let all = matches!(mode, 2 | 3);
                check(master, [false, true, all]);
                if !all {
                    check(master, [false; 3]);
                    master.stopping = true;
                    check(master, [false, false, true]);
                }
                check(master, [false; 3]);
                assert!(master.deferred_udp_quit.is_none());
                assert!(master.udp_handoff_settled());
            });
        }
    }

    #[test]
    fn udp_quit_waits_only_for_coverage_deadline_or_stop() {
        if isolated_test("udp_quit_waits_only_for_coverage_deadline_or_stop") {
            return;
        }
        use crate::net::udp::{ManagedUdp, name};
        for mode in 0..3 {
            with_test_master(crate::timer::TimerBackend::Wheel, |master| {
                let peer = insert_test_child(master, 0);
                let successor = insert_test_child(master, 1);
                master.children.get_mut(&1).unwrap().info.generation = 2;
                let addr = "127.0.0.1:9250".parse().unwrap();
                let plan = ManagedUdp::default();
                let zone = plan.state_zone(&name(addr)).unwrap();
                let bytes = SharedMemory::minimum_zone_bytes(std::slice::from_ref(&zone)).unwrap();
                let shared = Arc::new(SharedMemory::create_with_zones(bytes, &[zone]).unwrap());
                master
                    .broker
                    .begin(&shared, &BTreeMap::from([(addr, plan)]))
                    .unwrap();
                master.broker.commit(2, 1);
                master.active = Some(2);
                let now = Instant::now();
                master.deferred_udp_quit =
                    Some(UdpQuit::new(1, now + Duration::from_secs(30), false));
                master.retire(0, now);
                master.release_udp_quit();
                master.flush();
                assert_eq!(master.children[&0].retiring, Some(now));
                assert!(peer.recv::<Wire>().unwrap().is_none());
                match mode {
                    0 => master.broker.park(1),
                    1 => master.deferred_udp_quit.as_mut().unwrap().next = now,
                    _ => master.stopping = true,
                }
                master.release_udp_quit();
                master.release_udp_quit();
                master.flush();
                assert!(master.deferred_udp_quit.is_none());
                assert!(matches!(
                    peer.recv::<Wire>().unwrap().unwrap().message,
                    Wire::Quit
                ));
                assert!(peer.recv::<Wire>().unwrap().is_none());
                assert!(successor.recv::<Wire>().unwrap().is_none());
            });
        }
    }

    fn retiring_peer(master: &mut Master) -> Channel {
        let peer = insert_test_child(master, 0);
        master.retire(0, Instant::now());
        master.flush();
        assert!(matches!(
            peer.recv::<Wire>().unwrap().unwrap().message,
            Wire::Quit
        ));
        peer
    }

    fn queue_removal(master: &mut Master) {
        master.queue(
            0,
            Wire::RemovePeer(RemovePeerFrame {
                peer: PeerKey {
                    slot: 1,
                    incarnation: 1,
                },
            }),
        );
    }

    fn assert_waiting_for_reap(master: &Master) {
        let child = &master.children[&0];
        assert!(child.quiesced && child.awaiting_exit);
        assert!(!child.channel_failed);
        assert!(child.outbox.is_empty());
        assert_eq!(child.outbox_bytes, 0);
        assert!(master.timers.contains(child.kill_timer.unwrap()));
        assert_child_running(master, 0);
    }

    #[test]
    fn retiring_peer_close_with_unread_removal_waits_for_reap() {
        if isolated_test("retiring_peer_close_with_unread_removal_waits_for_reap") {
            return;
        }
        for read_ack in [true, false] {
            with_test_master(crate::timer::TimerBackend::Wheel, |master| {
                let peer = retiring_peer(master);
                peer.send(&Wire::Quiesced, None).unwrap();
                if read_ack {
                    master.receive(0);
                }
                // A draining worker must still see peer updates until it exits.
                queue_removal(master);
                master.flush();
                assert!(matches!(
                    peer.recv::<Wire>().unwrap().unwrap().message,
                    Wire::RemovePeer(_)
                ));
                // The next update races the worker's final close. Linux reports
                // ECONNRESET instead of EOF when the packet is left unread.
                queue_removal(master);
                master.flush();
                drop(peer);
                master.receive(0);
                assert_waiting_for_reap(master);
            });
        }
    }

    #[test]
    fn retiring_peer_close_during_broadcast_requires_quiesced() {
        if isolated_test("retiring_peer_close_during_broadcast_requires_quiesced") {
            return;
        }
        for ack in ["received", "pending", "missing"] {
            with_test_master(crate::timer::TimerBackend::Wheel, |master| {
                let peer = retiring_peer(master);
                if ack != "missing" {
                    peer.send(&Wire::Quiesced, None).unwrap();
                }
                if ack == "received" {
                    master.receive(0);
                }
                // The supervisor flushes broadcasts before polling for ACKs.
                queue_removal(master);
                drop(peer);
                master.flush();
                if ack == "missing" {
                    assert!(master.children[&0].channel_failed);
                    wait_child_exit(master, 0);
                } else {
                    assert_waiting_for_reap(master);
                }
            });
        }
    }

    #[test]
    fn supervisor_activation_cancels_startup_even_after_callback_queued() {
        if isolated_test("supervisor_activation_cancels_startup_even_after_callback_queued") {
            return;
        }
        use crate::timer::TimerBackend::{RbTree, Wheel};
        for backend in [Wheel, RbTree] {
            with_test_master(backend, |master| {
                let peer = insert_test_child(master, 0);
                let info = master.children[&0].info.clone();
                let timer = schedule_supervisor(
                    &master.timers,
                    &master.supervisor_inbox,
                    Instant::now() - Duration::from_secs(1),
                    SupervisorAction::ChildStartup(info),
                );
                let c = master.children.get_mut(&0).unwrap();
                c.activated = false;
                c.startup_timer = Some(timer);
                assert_eq!(master.timers.dispatch(1), 1);
                peer.send(&Wire::Activated, None).unwrap();
                master.receive(0);
                master.dispatch_supervisor();
                assert!(master.children[&0].activated);
                assert!(master.children[&0].startup_timer.is_none());
                assert_child_running(master, 0);
            });
        }
    }

    #[test]
    fn supervisor_active_replacement_startup_timeout_kills_and_restarts() {
        if isolated_test("supervisor_active_replacement_startup_timeout_kills_and_restarts") {
            return;
        }
        use crate::timer::TimerBackend::{RbTree, Wheel};
        for backend in [Wheel, RbTree] {
            with_test_master(backend, |master| {
                let _peer = insert_test_child(master, 0);
                let info = master.children[&0].info.clone();
                let startup = schedule_supervisor(
                    &master.timers,
                    &master.supervisor_inbox,
                    Instant::now() - Duration::from_secs(1),
                    SupervisorAction::ChildStartup(info.clone()),
                );
                let c = master.children.get_mut(&0).unwrap();
                c.activated = false;
                c.startup_timer = Some(startup);
                master.dispatch_supervisor();
                assert!(master.children[&0].startup_timer.is_none());
                assert!(!master.timers.contains(startup));
                wait_child_exit(master, 0);
                master.reap();
                assert!(master.children.is_empty());
                assert_eq!(master.restarts[&0].source, info);
                master.stop(false);
                assert!(master.timers.is_empty());
            });
        }
    }

    #[test]
    fn supervisor_zero_drain_is_unlimited_and_fast_stop_still_arms_kill() {
        if isolated_test("supervisor_zero_drain_is_unlimited_and_fast_stop_still_arms_kill") {
            return;
        }
        use crate::timer::TimerBackend::{RbTree, Wheel};
        for backend in [Wheel, RbTree] {
            with_test_master(backend, |master| {
                let _peer = insert_test_child(master, 0);
                let info = master.children[&0].info.clone();
                let startup = future_event(master, SupervisorAction::ChildStartup(info));
                master.children.get_mut(&0).unwrap().startup_timer = Some(startup);
                master.retire(0, Instant::now() - Duration::from_secs(1));
                master.dispatch_supervisor();
                let c = &master.children[&0];
                assert!(c.retiring.is_some());
                assert!(c.startup_timer.is_none());
                assert!(c.drain_timer.is_none());
                assert!(c.kill_timer.is_none());
                assert!(c.terminated.is_none());
                assert!(master.timers.is_empty());
                assert_child_running(master, 0);
                master.stop(true);
                assert!(master.children[&0].terminated.is_some());
                assert!(master.children[&0].kill_timer.is_some());
            });
        }
    }

    #[test]
    fn supervisor_drain_fires_term_then_kill_and_reap_cancels_handles() {
        if isolated_test("supervisor_drain_fires_term_then_kill_and_reap_cancels_handles") {
            return;
        }
        use crate::timer::TimerBackend::{RbTree, Wheel};
        for backend in [Wheel, RbTree] {
            with_test_master(backend, |master| {
                let _peer = insert_test_child(master, 0);
                let pid = master.children[&0].info.pid;
                unsafe {
                    libc::kill(pid, libc::SIGSTOP);
                }
                let mut status = 0;
                assert_eq!(
                    unsafe { libc::waitpid(pid, &mut status, libc::WUNTRACED) },
                    pid
                );
                assert!(libc::WIFSTOPPED(status));
                Arc::make_mut(&mut master.children.get_mut(&0).unwrap().config)
                    .process
                    .drain_timeout_ms = 10;
                master.retire(0, Instant::now() - Duration::from_secs(1));
                let drain = master.children[&0].drain_timer.unwrap();
                master.dispatch_supervisor();
                assert!(!master.timers.contains(drain));
                let c = &master.children[&0];
                assert!(c.drain_timer.is_none());
                assert!(c.terminated.is_some());
                let kill = c.kill_timer.unwrap();
                let info = c.info.clone();
                assert!(master.timers.contains(kill));
                master.process_supervisor_event(SupervisorEvent {
                    timer: kill,
                    action: SupervisorAction::Kill(info),
                });
                wait_child_exit(master, 0);
                master.reap();
                assert!(master.children.is_empty());
                assert!(master.restarts.is_empty());
                assert!(master.timers.is_empty());
            });
        }
    }

    #[test]
    fn worker_snapshot_inherits_confirmed_exits_even_without_restarts() {
        if isolated_test("worker_snapshot_inherits_confirmed_exits_even_without_restarts") {
            return;
        }
        use crate::module::PeerDirectory;
        with_test_master(crate::timer::TimerBackend::Wheel, |master| {
            Arc::make_mut(&mut master.config)
                .process
                .restart
                .max_retries = 0;
            let _peer = insert_test_child(master, 7);
            let child = master.children.get_mut(&7).unwrap();
            let info = child.info.clone();
            child.channel_failed = true;
            master.reap();
            let before = master.take_worker_peers();
            assert!(before.peers().is_empty());
            assert!(before.reaped().is_empty());
            unsafe {
                libc::kill(info.pid, libc::SIGKILL);
            }
            wait_child_exit(master, 7);
            master.reap();
            assert!(master.restarts.is_empty());
            let after = master.take_worker_peers();
            assert_eq!(*after.reaped(), BTreeMap::from([(7, info.incarnation)]));
        });
    }

    #[test]
    fn supervisor_reap_cancels_child_handles_and_stop_cancels_restart() {
        if isolated_test("supervisor_reap_cancels_child_handles_and_stop_cancels_restart") {
            return;
        }
        use crate::timer::TimerBackend::{RbTree, Wheel};
        for backend in [Wheel, RbTree] {
            with_test_master(backend, |master| {
                let _peer = insert_test_child(master, 0);
                let info = master.children[&0].info.clone();
                let startup = future_event(master, SupervisorAction::ChildStartup(info.clone()));
                let drain = future_event(master, SupervisorAction::Drain(info.clone()));
                let kill = future_event(master, SupervisorAction::Kill(info.clone()));
                let c = master.children.get_mut(&0).unwrap();
                c.startup_timer = Some(startup);
                c.drain_timer = Some(drain);
                c.kill_timer = Some(kill);
                unsafe {
                    libc::kill(info.pid, libc::SIGKILL);
                }
                wait_child_exit(master, 0);
                master.reap();
                for timer in [startup, drain, kill] {
                    assert!(!master.timers.contains(timer));
                }
                assert_eq!(master.restarts[&0].source, info);
                let restart = master.restarts[&0].timer;
                assert!(master.timers.contains(restart));
                master.stop(false);
                assert!(master.restarts.is_empty());
                assert!(!master.timers.contains(restart));
                master.process_supervisor_event(SupervisorEvent {
                    timer: restart,
                    action: SupervisorAction::Restart(info),
                });
                assert!(master.children.is_empty());
            });
        }
    }

    #[test]
    fn supervisor_restart_rejects_stale_tokens_identities_and_occupied_slots() {
        if isolated_test("supervisor_restart_rejects_stale_tokens_identities_and_occupied_slots") {
            return;
        }
        use crate::timer::TimerBackend::{RbTree, Wheel};
        for backend in [Wheel, RbTree] {
            with_test_master(backend, |master| {
                let _peer = insert_test_child(master, 0);
                let info = master.children[&0].info.clone();
                master.schedule_restart(
                    info.clone(),
                    master.config.clone(),
                    master.bindings.clone(),
                );
                let old = master.restarts[&0].timer;
                master.schedule_restart(
                    info.clone(),
                    master.config.clone(),
                    master.bindings.clone(),
                );
                let current = master.restarts[&0].timer;
                assert!(!master.timers.contains(old));
                for stale in [
                    PeerInfo {
                        generation: 2,
                        ..info.clone()
                    },
                    PeerInfo {
                        incarnation: 2,
                        ..info.clone()
                    },
                ] {
                    master.process_supervisor_event(SupervisorEvent {
                        timer: current,
                        action: SupervisorAction::Restart(stale),
                    });
                }
                master.process_supervisor_event(SupervisorEvent {
                    timer: old,
                    action: SupervisorAction::Restart(info.clone()),
                });
                assert_eq!(master.restarts[&0].timer, current);
                master.process_supervisor_event(SupervisorEvent {
                    timer: current,
                    action: SupervisorAction::Restart(info),
                });
                assert!(master.restarts.is_empty());
                assert_eq!(master.children.len(), 1);
                assert_child_running(master, 0);
            });
        }
    }

    #[test]
    fn generation_preflight_rejects_a_changed_shared_budget_before_spawning() {
        if isolated_test("generation_preflight_rejects_a_changed_shared_budget_before_spawning") {
            return;
        }
        with_test_master(crate::timer::TimerBackend::Wheel, |master| {
            master.shared.store(0, 7).unwrap();
            let mut changed_shared = (*master.config).clone();
            changed_shared.memory.shared_bytes += 4096;
            let mut changed_regions = (*master.config).clone();
            changed_regions.memory.region_bytes += 4096;
            for (candidate, setting) in [
                (changed_shared, "shared_bytes"),
                (changed_regions, "region_bytes"),
            ] {
                let error = master
                    .begin_generation(Candidate {
                        config: Arc::new(candidate),
                        ..test_candidate(master)
                    })
                    .unwrap_err();
                assert!(
                    error
                        .to_string()
                        .contains(&format!("{setting} is immutable")),
                    "{error}"
                );
            }
            // A failure after waiting for an old generation to exit must not
            // advance the baseline either.
            let mut deferred = test_candidate(master);
            Arc::make_mut(&mut deferred.config).memory.shared_bytes += 4096;
            master.deferred_reload = Some(deferred);
            master.progress_deferred_reload();
            assert!(master.deferred_reload.is_none());
            assert_eq!(master.fingerprint, [1; 32]);
            assert!(master.pending.is_none());
            assert_eq!(master.next_generation, 2);
            assert_eq!(master.shared.counter(), 7);
        });
    }

    #[test]
    fn candidate_and_respawned_workers_update_the_same_named_region() {
        if isolated_test("candidate_and_respawned_workers_update_the_same_named_region") {
            return;
        }
        use crate::{
            memory::RegionSpec,
            module::{Module, WorkerContext},
        };
        struct Probe;
        impl Module for Probe {
            fn name(&self) -> &str {
                "probe"
            }
            fn shared_regions(
                &self,
                config: &Config,
            ) -> std::result::Result<Vec<RegionSpec>, String> {
                Ok(vec![RegionSpec {
                    name: "state".into(),
                    bytes: config.process.workers,
                }])
            }
            fn start(&self, ctx: &WorkerContext) -> std::result::Result<(), String> {
                let mut guard = ctx.shared.try_region("probe::state").unwrap().unwrap();
                guard.with_bytes(|bytes| {
                    bytes[0] += 1;
                    assert_eq!(u64::from(bytes[0]), ctx.incarnation);
                });
                Ok(())
            }
        }
        with_test_master(crate::timer::TimerBackend::Wheel, |master| {
            master.registry.register(Arc::new(Probe)).unwrap();
            (master.backing, master.shared) =
                upgrade::Backing::prepare(&master.config, &master.registry, None).unwrap();
            master.check_shared_layout(&master.config).unwrap();
            let mut incompatible = (*master.config).clone();
            incompatible.process.workers += 1;
            assert!(
                master
                    .check_shared_layout(&incompatible)
                    .unwrap_err()
                    .to_string()
                    .contains("shared region layout")
            );

            // Run the normal worker initialization and stop hooks without
            // forking the multithreaded test harness.
            for (slot, generation, incarnation) in [(0, 1, 1), (1, 2, 2), (0, 1, 3)] {
                let (parent, child) = Channel::pair().unwrap();
                let init = Wire::Init(InitFrame {
                    config: Box::new((*master.config).clone()),
                    worker: WorkerIdentity {
                        slot,
                        generation,
                        incarnation,
                    },
                });
                parent.send(&init, None).unwrap();
                parent.send(&Wire::Quit, None).unwrap();
                let exit = worker::run(
                    &child,
                    master.take_worker_peers(),
                    master.peer_namespace.bind(slot, incarnation).unwrap(),
                    worker::Listeners::default(),
                    master.shared.clone(),
                    &master.registry,
                    master.logger.clone(),
                )
                .unwrap();
                assert!(matches!(exit, worker::Exit::Drained));
            }
        });
    }

    struct TestDatagrams(Vec<SocketAddr>);

    impl crate::module::Module for TestDatagrams {
        fn name(&self) -> &str {
            "datagrams"
        }

        fn udp_listeners(
            &self,
            _: &Config,
        ) -> std::result::Result<Vec<crate::net::ListenerSpec>, String> {
            Ok(self
                .0
                .iter()
                .enumerate()
                .map(|(index, &address)| crate::net::ListenerSpec {
                    name: index.to_string(),
                    address,
                })
                .collect())
        }
    }

    struct TestQuic(Vec<SocketAddr>, QuicReceiveQueues);

    impl crate::module::Module for TestQuic {
        fn name(&self) -> &str {
            "quic"
        }

        fn udp_listeners(
            &self,
            config: &Config,
        ) -> std::result::Result<Vec<crate::net::ListenerSpec>, String> {
            TestDatagrams(self.0.clone()).udp_listeners(config)
        }

        fn is_quic_listener(&self, _: &str) -> bool {
            true
        }

        fn quic_receive_queues(
            &self,
            _: &Config,
        ) -> std::result::Result<QuicReceiveQueues, String> {
            Ok(self.1)
        }
    }

    #[test]
    fn quic_auto_balances_queues_and_reserves_reload_descriptors() {
        let mut config = Config::default();
        config.logging.outputs.info = vec!["file:access.log".into()];
        config.logging.outputs.warn = vec!["file:access.log".into(), "file:errors.log".into()];
        let queues = |workers, cpus, fds| budget_quic_queues(&config, workers, 1, 0, cpus, fds);
        assert_eq!(queues(1, 12, 100), 4);
        assert_eq!(queues(2, 3, 100), 2);
        assert_eq!(queues(3, 4, 100), 3);
        assert_eq!(queues(3, 1, 100), 3);
        // 2 TCP + 4 UDP + 2 UDP duplicates + 8 control + 2 logs + 8 spare.
        assert_eq!(queues(2, 4, 20), 2);
        assert_eq!(queues(2, 4, 25), 2);
        assert_eq!(queues(2, 4, 26), 4);
    }

    #[test]
    fn quic_shrink_checks_actual_queue_width_before_terminating_oldest() {
        let mut registry = Registry::new();
        let address = SocketAddr::from(([127, 0, 0, 1], 8080));
        registry
            .register(Arc::new(TestQuic(
                vec![address],
                QuicReceiveQueues::AtLeast(1),
            )))
            .unwrap();
        let mut config = Config::default();
        config.process.workers = 1;
        config.process.draining_overflow = DrainingOverflow::TerminateOldest;
        config.process.worker_limits.nofile = Some(16);
        registry.validate(&config).unwrap();
        assert!(
            Bindings::plan(&registry, &config, &[7], |_| Some(32)).is_err_and(|e| e
                .to_string()
                .contains("worker slot 7: process.worker_limits.nofile needs at least 36"))
        );
        config.process.worker_limits.nofile = Some(36);
        assert_eq!(
            Bindings::plan(&registry, &config, &[7], |_| Some(32))
                .unwrap()
                .udp[&7]
                .len(),
            32
        );
    }

    #[test]
    fn quic_receive_queues_respect_resources_and_existing_groups() {
        use QuicReceiveQueues::{AtLeast, Auto, PerWorker};
        let addr = SocketAddr::from(([127, 0, 0, 1], 8080));
        let other = SocketAddr::from(([127, 0, 0, 1], 8081));
        let plan = |config: &Config, addresses, policy, slots: &[usize], bound| {
            let mut registry = Registry::new();
            registry
                .register(Arc::new(TestQuic(addresses, policy)))
                .unwrap();
            Bindings::plan(&registry, config, slots, |_| bound)
        };
        let mut config = Config::default();
        config.process.workers = 1;
        let single = |cfg: &Config, policy| {
            plan(cfg, vec![addr], policy, &[5], None)
                .unwrap()
                .udp_queues[&addr]
        };
        assert_eq!(single(&config, PerWorker), 1);
        assert_eq!(single(&config, AtLeast(4)), 4);
        let cap = std::thread::available_parallelism()
            .map(usize::from)
            .unwrap_or(1)
            .min(4);
        assert!((1..=cap).contains(&single(&config, Auto)));
        let multi = plan(&config, vec![addr, other], Auto, &[5], None).unwrap();
        assert_eq!(multi.udp_queues, BTreeMap::from([(addr, 1), (other, 1)]));
        config.process.worker_limits.nofile = Some(64);
        assert_eq!(single(&config, Auto), 1);
        assert_eq!(single(&config, AtLeast(4)), 4);
        config.process.worker_limits.nofile = None;
        config.process.worker_limits.address_space_bytes = Some(1 << 30);
        assert_eq!(single(&config, Auto), 1);

        config.process.workers = 4;
        let slots = [4, 6, 7, 9];
        let start = plan(&config, vec![addr], AtLeast(1), &slots, None).unwrap();
        assert_eq!(start.udp_queues[&addr], 4);
        let reload = |policy| plan(&config, vec![addr], policy, &slots, Some(2));
        for policy in [Auto, PerWorker, AtLeast(1), AtLeast(2)] {
            let bindings = reload(policy).unwrap();
            assert_eq!(bindings.udp_queues[&addr], 2);
            assert_eq!(slots.map(|slot| bindings.udp[&slot][0].queue), [0, 1, 0, 1]);
        }
        assert!(
            reload(AtLeast(3)).is_err_and(|error| error.to_string().contains("master restart"))
        );
    }

    #[test]
    fn quic_reload_preflights_the_grant_and_release_frame_bound() {
        let mut registry = Registry::new();
        // Simulate a shrink from 256 to one worker without allocating
        // thousands of descriptors. Only the queue count matters in plan().
        let addresses: Vec<_> = (8100..8117)
            .map(|port| SocketAddr::from(([127, 0, 0, 1], port)))
            .collect();
        registry
            .register(Arc::new(TestQuic(addresses, QuicReceiveQueues::PerWorker)))
            .unwrap();
        assert!(
            Bindings::plan(&registry, &Config::default(), &[1], |_| Some(256))
                .is_err_and(|e| e.to_string().contains("too many UDP queues"))
        );
    }

    #[test]
    fn quic_reap_releases_only_the_dead_workers_multi_queue_activity() {
        if isolated_test("quic_reap_releases_only_the_dead_workers_multi_queue_activity") {
            return;
        }
        with_test_master(crate::timer::TimerBackend::Wheel, |master| {
            let address = SocketAddr::from(([127, 0, 0, 1], 8443));
            master
                .registry
                .register(Arc::new(TestQuic(
                    vec![address],
                    QuicReceiveQueues::PerWorker,
                )))
                .unwrap();
            let plan = |width| {
                Bindings::plan(&master.registry, &master.config, &[3, 8], |_| Some(width)).unwrap()
            };
            assert!(plan(1).udp_activity.is_none());
            master.bindings = Arc::new(plan(2));
            let (activity, first) = master.bindings.activity_slot(3).unwrap();
            let (_, second) = master.bindings.activity_slot(8).unwrap();
            assert_eq!((activity.len(), first, second), (2, 0, 1));
            activity.store(first, 1).unwrap();
            activity.store(second, 3).unwrap();

            let _peer = insert_test_child(master, 8);
            let child = master.children.get_mut(&8).unwrap();
            child.bindings = master.bindings.clone();
            child.kill();
            wait_child_exit(master, 8);
            master.reap();
            assert_eq!(activity.load(first).unwrap(), 1);
            assert_eq!(activity.load(second).unwrap(), 0);
        });
    }

    #[test]
    fn quic_handoff_releases_independent_queues_and_handles_partial_stop() {
        if isolated_test("quic_handoff_releases_independent_queues_and_handles_partial_stop") {
            return;
        }
        for stop in [false, true] {
            with_test_master(crate::timer::TimerBackend::Wheel, |master| {
                let sockets =
                    crate::net::bind_udp_group("127.0.0.1:0".parse().unwrap(), 2).unwrap();
                let address = sockets[0].local_addr().unwrap();
                let extra = SocketAddr::from(([127, 0, 0, 2], address.port()));
                master
                    .registry
                    .register(Arc::new(TestQuic(
                        vec![address],
                        QuicReceiveQueues::PerWorker,
                    )))
                    .unwrap();
                master.bindings = Arc::new(
                    Bindings::plan(&master.registry, &master.config, &[0, 1], |_| None).unwrap(),
                );
                assert_eq!(master.bindings.udp_queues[&address], 2);
                let dedicated = master.udp_handoff(0, 1, &master.bindings);
                assert!(dedicated[0].shared.is_empty());
                let group = dedicated[0].group.as_ref().unwrap();
                assert!(group.previous.is_empty());
                assert_eq!(group.current.len(), 1);
                assert_eq!(group.current[0].slot, 1);
                assert_eq!(
                    group.current[0].label,
                    master.bindings.label(1, &master.bindings.udp[&1][0])
                );
                master.udp_listeners.insert(address, sockets);
                let old = [insert_test_child(master, 0), insert_test_child(master, 1)];
                for (slot, peer) in old.iter().enumerate() {
                    master.children.get_mut(&slot).unwrap().bindings = master.bindings.clone();
                    peer.send(&Wire::Activated, None).unwrap();
                    master.receive(slot);
                }
                master.grant_udp();

                // A single candidate worker now drives two old queues and
                // one newly declared address. No grants before commit.
                let mut registry = Registry::new();
                registry
                    .register(Arc::new(TestQuic(
                        vec![address, extra],
                        QuicReceiveQueues::PerWorker,
                    )))
                    .unwrap();
                let new = Arc::new(
                    Bindings::plan(&registry, &master.config, &[2], |addr| {
                        master.udp_listeners.get(&addr).map(Vec::len)
                    })
                    .unwrap(),
                );
                let handoff = master.udp_handoff(2, 2, &new);
                assert_eq!(handoff.len(), 3);
                let group = handoff[0].group.as_ref().unwrap();
                assert!(Arc::ptr_eq(group, handoff[1].group.as_ref().unwrap()));
                assert!(handoff[2].group.is_none() && handoff[2].previous.is_empty());
                assert!(group.current.is_empty());
                assert_eq!(group.previous.len(), 2);
                for slot in 0..2 {
                    let target = group.previous.iter().find(|t| t.slot == slot).unwrap();
                    assert_eq!(target.index, 0);
                    assert_eq!(
                        target.label,
                        master.bindings.label(slot, &master.bindings.udp[&slot][0])
                    );
                }
                let next = insert_test_child(master, 2);
                let candidate = master.children.get_mut(&2).unwrap();
                candidate.info.generation = 2;
                candidate.bindings = new.clone();
                next.send(&Wire::Activated, None).unwrap();
                master.receive(2);
                master.grant_udp();
                master.flush();
                assert!(next.recv::<Wire>().unwrap().is_none());

                master.bindings = new;
                master.active = Some(2);
                master.udp_changed = true;
                for slot in 0..2 {
                    master.retire(slot, Instant::now());
                }
                master.grant_udp();
                master.flush();
                assert!(
                    matches!(next.recv::<Wire>().unwrap().unwrap().message, Wire::UdpGrant(v) if v == [2])
                );
                old[0].send(&Wire::Quiesced, None).unwrap();
                master.receive(0);
                master.grant_udp();
                master.flush();
                assert!(
                    matches!(next.recv::<Wire>().unwrap().unwrap().message, Wire::UdpGrant(v) if v == [0])
                );
                assert!(next.recv::<Wire>().unwrap().is_none());

                // Model a respawn after slot 0's inbox has been pruned.
                // Slot 1 has yet to quiesce and must still be reachable.
                let replacement = master.udp_handoff(2, 2, &master.bindings);
                let previous = &replacement[0].group.as_ref().unwrap().previous;
                assert_eq!(previous.len(), 1);
                assert_eq!(previous[0].slot, 1);

                if stop {
                    master.stop(false);
                    master.flush();
                    assert!(matches!(
                        next.recv::<Wire>().unwrap().unwrap().message,
                        Wire::QuitAwaitUdp
                    ));
                    next.send(&Wire::Quiesced, None).unwrap();
                    master.receive(2);
                    master.grant_udp();
                    master.flush();
                    assert!(next.recv::<Wire>().unwrap().is_none());
                    old[1].send(&Wire::Quiesced, None).unwrap();
                    master.receive(1);
                    master.grant_udp();
                    master.flush();
                    assert!(matches!(
                        next.recv::<Wire>().unwrap().unwrap().message,
                        Wire::UdpOwnership(true)
                    ));
                } else {
                    // A second reload removes both addresses. Only queues
                    // actually granted may be retained to drain connections.
                    master.active = Some(3);
                    master.bindings = Arc::default();
                    master.retire(2, Instant::now());
                    master.flush();
                    assert_eq!(master.children[&2].udp_retained, BTreeSet::from([0, 2]));
                    assert!(
                        matches!(next.recv::<Wire>().unwrap().unwrap().message, Wire::UdpRelease(v) if v.is_empty())
                    );
                    assert!(matches!(
                        next.recv::<Wire>().unwrap().unwrap().message,
                        Wire::Quit
                    ));
                }
            });
        }
    }

    #[test]
    fn removing_quic_during_handoff_preserves_the_last_relay() {
        if isolated_test("removing_quic_during_handoff_preserves_the_last_relay") {
            return;
        }
        with_test_master(crate::timer::TimerBackend::Wheel, |master| {
            let address = SocketAddr::from(([127, 0, 0, 1], 8443));
            master
                .registry
                .register(Arc::new(TestQuic(
                    vec![address],
                    QuicReceiveQueues::PerWorker,
                )))
                .unwrap();
            let bindings = |slot| {
                Arc::new(
                    Bindings::plan(&master.registry, &master.config, &[slot], |_| Some(1)).unwrap(),
                )
            };
            let first = bindings(0);
            let second = bindings(1);
            let old = insert_test_child(master, 0);
            let relay = insert_test_child(master, 1);
            let next = insert_test_child(master, 2);
            let retiring = master.children.get_mut(&0).unwrap();
            retiring.bindings = first;
            retiring.udp_granted.insert(0);
            let active = master.children.get_mut(&1).unwrap();
            active.info.generation = 2;
            active.bindings = second.clone();
            master.active = Some(2);
            master.bindings = second;
            master.draining.insert(1, Instant::now());
            master.retire(0, Instant::now());

            let candidate = master.children.get_mut(&2).unwrap();
            candidate.info.generation = 3;
            candidate.activated = false;
            master.pending = Some(Pending {
                generation: 3,
                candidate: test_candidate(master),
                log_calendar: Default::default(),
                startup_timer: future_event(master, SupervisorAction::PendingStartup(3)),
                startup_deadline: Instant::now() + Duration::from_secs(60),
                bindings: Arc::default(),
                activating: false,
            });
            // G1 has not acknowledged revocation yet. G3 removes the
            // listener, so G2 needs its grant before G3 can take over.
            assert!(!master.awaiting_removed_relay(&master.bindings));
            master.progress_pending();
            master.flush();
            assert!(next.recv::<Wire>().unwrap().is_none());
            assert!(relay.recv::<Wire>().unwrap().is_none());

            old.send(&Wire::Quiesced, None).unwrap();
            master.receive(0);
            master.grant_udp();
            master.progress_pending();
            master.flush();
            assert!(matches!(
                next.recv::<Wire>().unwrap().unwrap().message,
                Wire::Activate
            ));
            next.send(&Wire::Activated, None).unwrap();
            master.receive(2);
            master.progress_pending();
            master.flush();
            assert_eq!(master.active, Some(3));
            assert_eq!(master.children[&1].udp_retained, BTreeSet::from([0]));
            assert!(matches!(
                relay.recv::<Wire>().unwrap().unwrap().message,
                Wire::UdpOwnership(true)
            ));
            assert!(
                matches!(relay.recv::<Wire>().unwrap().unwrap().message, Wire::UdpRelease(v) if v.is_empty())
            );
            assert!(matches!(
                relay.recv::<Wire>().unwrap().unwrap().message,
                Wire::Quit
            ));
        });
    }

    #[test]
    fn udp_listener_assignments_use_generation_local_worker_order() {
        let mut registry = Registry::new();
        let addresses = (8100..8105)
            .map(|port| SocketAddr::from(([127, 0, 0, 1], port)))
            .collect();
        registry
            .register(Arc::new(TestDatagrams(addresses)))
            .unwrap();
        let bindings = Bindings::plan(&registry, &Config::default(), &[1, 3, 4], |_| None).unwrap();
        assert!(bindings.tcp.is_empty());
        assert_eq!(bindings.udp.len(), 3);
        for (slot, expected) in [
            (1, vec![8100, 8103]),
            (3, vec![8101, 8104]),
            (4, vec![8102]),
        ] {
            assert_eq!(
                bindings.udp[&slot]
                    .iter()
                    .map(|b| b.binding.address.port())
                    .collect::<Vec<_>>(),
                expected
            );
        }
    }

    #[test]
    fn udp_handoff_waits_for_old_owner_and_final_stop_preserves_reads() {
        if !isolated_test("udp_handoff_waits_for_old_owner_and_final_stop_preserves_reads") {
            check_udp_handoff(false);
        }
    }

    #[test]
    fn udp_handoff_can_finish_during_final_stop() {
        if !isolated_test("udp_handoff_can_finish_during_final_stop") {
            check_udp_handoff(true);
        }
    }

    fn check_udp_handoff(quit_during_handoff: bool) {
        with_test_master(crate::timer::TimerBackend::Wheel, |master| {
            master
                .registry
                .register(Arc::new(TestDatagrams(vec![SocketAddr::from((
                    [127, 0, 0, 1],
                    8443,
                ))])))
                .unwrap();
            master.bindings =
                Arc::new(Bindings::plan(&master.registry, &master.config, &[0], |_| None).unwrap());
            let old = insert_test_child(master, 0);
            master.children.get_mut(&0).unwrap().bindings = master.bindings.clone();
            old.send(&Wire::Activated, None).unwrap();
            master.receive(0);
            let next = insert_test_child(master, 1);
            let candidate = master.children.get_mut(&1).unwrap();
            candidate.info.generation = 2;
            candidate.bindings =
                Arc::new(Bindings::plan(&master.registry, &master.config, &[1], |_| None).unwrap());
            master.grant_udp();
            master.flush();
            assert!(matches!(
                old.recv::<Wire>().unwrap().unwrap().message,
                Wire::UdpOwnership(true)
            ));
            assert!(next.recv::<Wire>().unwrap().is_none());

            master.pending = Some(Pending {
                generation: 2,
                candidate: test_candidate(master),
                log_calendar: Default::default(),
                startup_timer: future_event(master, SupervisorAction::PendingStartup(2)),
                startup_deadline: Instant::now() + Duration::from_secs(60),
                bindings: master.children[&1].bindings.clone(),
                activating: true,
            });
            master.progress_pending();
            master.grant_udp();
            master.flush();
            assert!(matches!(
                old.recv::<Wire>().unwrap().unwrap().message,
                Wire::UdpOwnership(false)
            ));
            assert!(matches!(
                old.recv::<Wire>().unwrap().unwrap().message,
                Wire::Quit
            ));
            assert!(next.recv::<Wire>().unwrap().is_none());
            if quit_during_handoff {
                master.stop(false);
                master.grant_udp();
                master.flush();
                assert!(matches!(
                    next.recv::<Wire>().unwrap().unwrap().message,
                    Wire::QuitAwaitUdp
                ));
                next.send(&Wire::Quiesced, None).unwrap();
                master.receive(1);
                master.grant_udp();
                master.flush();
                // New owner is draining but still cannot race the old reader.
                assert!(next.recv::<Wire>().unwrap().is_none());
            }
            old.send(&Wire::Quiesced, None).unwrap();
            master.receive(0);
            master.grant_udp();
            master.grant_udp();
            master.flush();
            assert!(matches!(
                next.recv::<Wire>().unwrap().unwrap().message,
                Wire::UdpOwnership(true)
            ));
            assert!(next.recv::<Wire>().unwrap().is_none());

            if !quit_during_handoff {
                master.stop(false);
                master.flush();
                assert!(matches!(
                    next.recv::<Wire>().unwrap().unwrap().message,
                    Wire::Quit
                ));
                assert!(next.recv::<Wire>().unwrap().is_none());
            }
        });
    }

    #[test]
    fn udp_release_flush_handles_retiring_peer_close() {
        if isolated_test("udp_release_flush_handles_retiring_peer_close") {
            return;
        }
        with_test_master(crate::timer::TimerBackend::Wheel, |master| {
            // An old generation retained a removed listener. A later reload
            // wants the same address while the old worker is exiting.
            let peer = retiring_peer(master);
            master
                .registry
                .register(Arc::new(TestDatagrams(vec![SocketAddr::from((
                    [127, 0, 0, 1],
                    8443,
                ))])))
                .unwrap();
            let child = master.children.get_mut(&0).unwrap();
            child.bindings =
                Arc::new(Bindings::plan(&master.registry, &master.config, &[0], |_| None).unwrap());
            child.udp_granted.insert(0);
            child.udp_retained.insert(0);
            master.bindings =
                Arc::new(Bindings::plan(&master.registry, &master.config, &[1], |_| None).unwrap());
            peer.send(&Wire::Quiesced, None).unwrap();
            master.receive(0);
            for _ in 0..MAX_OUTBOX_FRAMES {
                queue_removal(master);
            }
            drop(peer);
            // Enqueuing UdpRelease must handle the close from the inline
            // flush without relying on a subsequent poll or regular flush.
            master.grant_udp();
            assert_waiting_for_reap(master);
        });
    }

    #[test]
    fn udp_handoff_only_waits_for_conflicting_receivers() {
        if isolated_test("udp_handoff_only_waits_for_conflicting_receivers") {
            return;
        }
        with_test_master(crate::timer::TimerBackend::Wheel, |master| {
            // Same port, different IP addresses. One old receiver can remain
            // stuck indefinitely when graceful drain has no timeout.
            master
                .registry
                .register(Arc::new(TestDatagrams(vec![
                    SocketAddr::from(([127, 0, 0, 1], 8443)),
                    SocketAddr::from(([127, 0, 0, 2], 8443)),
                ])))
                .unwrap();
            master.bindings = Arc::new(
                Bindings::plan(&master.registry, &master.config, &[0, 1], |_| None).unwrap(),
            );
            let old = [insert_test_child(master, 0), insert_test_child(master, 1)];
            for (slot, peer) in old.iter().enumerate() {
                master.children.get_mut(&slot).unwrap().bindings = master.bindings.clone();
                peer.send(&Wire::Activated, None).unwrap();
                master.receive(slot);
            }
            master.grant_udp();
            for slot in 0..2 {
                master.retire(slot, Instant::now());
            }
            master.active = Some(2);
            master.bindings = Arc::new(
                Bindings::plan(&master.registry, &master.config, &[2, 3], |_| None).unwrap(),
            );
            let first = insert_test_child(master, 2);
            let second = insert_test_child(master, 3);
            for (slot, peer) in [(2, &first), (3, &second)] {
                let child = master.children.get_mut(&slot).unwrap();
                child.info.generation = 2;
                child.bindings = master.bindings.clone();
                peer.send(&Wire::Activated, None).unwrap();
                master.receive(slot);
            }
            master.grant_udp();
            master.flush();
            assert!(first.recv::<Wire>().unwrap().is_none());
            assert!(second.recv::<Wire>().unwrap().is_none());
            old[0].send(&Wire::Quiesced, None).unwrap();
            master.receive(0);
            master.grant_udp();
            master.flush();
            assert!(matches!(
                first.recv::<Wire>().unwrap().unwrap().message,
                Wire::UdpOwnership(true)
            ));
            assert!(second.recv::<Wire>().unwrap().is_none());

            old[1].send(&Wire::Quiesced, None).unwrap();
            master.receive(1);
            master.grant_udp();
            master.flush();
            assert!(first.recv::<Wire>().unwrap().is_none());
            assert!(matches!(
                second.recv::<Wire>().unwrap().unwrap().message,
                Wire::UdpOwnership(true)
            ));
        });
    }

    #[test]
    fn cleanup_releases_tcp_at_quiescence_and_udp_only_after_reap() {
        if isolated_test("cleanup_releases_tcp_at_quiescence_and_udp_only_after_reap") {
            return;
        }
        with_test_master(crate::timer::TimerBackend::Wheel, |master| {
            let peer = insert_test_child(master, 0);
            let tcp = TcpListener::bind("127.0.0.1:0").unwrap();
            let udp = UdpSocket::bind("127.0.0.1:0").unwrap();
            let tcp_addr = tcp.local_addr().unwrap();
            let udp_addr = udp.local_addr().unwrap();
            let binding = |address| ListenerBinding {
                name: "old".into(),
                module: "test".into(),
                address,
            };
            master.listeners.insert(tcp_addr, tcp);
            master.udp_listeners.insert(udp_addr, vec![udp]);
            master.children.get_mut(&0).unwrap().bindings = Arc::new(Bindings {
                tcp: vec![binding(tcp_addr)],
                udp: BTreeMap::from([(
                    0,
                    vec![UdpAssignment {
                        binding: binding(udp_addr),
                        queue: 0,
                        quic: false,
                    }],
                )]),
                ..Bindings::default()
            });
            master.listeners_dirty = true;
            master.reap();
            assert!(!master.listeners_dirty);
            assert!(master.listeners.contains_key(&tcp_addr));
            assert!(master.udp_listeners.contains_key(&udp_addr));
            master.retire(0, Instant::now());
            peer.send(&Wire::Quiesced, None).unwrap();
            master.receive(0);
            assert!(master.listeners_dirty);
            master.reap();
            assert!(!master.listeners_dirty);
            assert!(master.listeners.is_empty());
            assert!(master.udp_listeners.contains_key(&udp_addr));
            master.children.get_mut(&0).unwrap().kill();
            wait_child_exit(master, 0);
            master.reap();
            assert!(master.udp_listeners.is_empty());
        });
    }

    #[test]
    fn udp_bind_failure_keeps_active_sockets_and_rolls_back_new_ones() {
        if isolated_test("udp_bind_failure_keeps_active_sockets_and_rolls_back_new_ones") {
            return;
        }
        with_test_master(crate::timer::TimerBackend::Wheel, |master| {
            let active = UdpSocket::bind("127.0.0.1:0").unwrap();
            let occupied = UdpSocket::bind("127.0.0.1:0").unwrap();
            let new = UdpSocket::bind("127.0.0.1:0")
                .unwrap()
                .local_addr()
                .unwrap();
            let active_addr = active.local_addr().unwrap();
            master.udp_listeners.insert(active_addr, vec![active]);
            master
                .registry
                .register(Arc::new(TestDatagrams(vec![
                    active_addr,
                    new,
                    occupied.local_addr().unwrap(),
                ])))
                .unwrap();
            let error = master
                .begin_generation(test_candidate(master))
                .unwrap_err()
                .to_string();
            assert!(error.contains("bind UDP"), "{error}");
            assert!(master.pending.is_none());
            assert_eq!(master.udp_listeners.len(), 1);
            assert!(master.udp_listeners.contains_key(&active_addr));
            assert!(UdpSocket::bind(new).is_ok());
        });
    }

    struct CommitProbe;

    impl crate::module::Module for CommitProbe {
        fn name(&self) -> &str {
            "commit-probe"
        }

        fn on_generation_committed(&self, generation: u64, shared: &Arc<SharedMemory>) {
            assert_eq!(shared.load(1).unwrap(), 0);
            shared.store(1, generation).unwrap();
        }
    }

    #[test]
    fn supervisor_generation_commit_cancels_pending_and_previous_restart_handles() {
        if isolated_test(
            "supervisor_generation_commit_cancels_pending_and_previous_restart_handles",
        ) {
            return;
        }
        use crate::timer::TimerBackend::{RbTree, Wheel};
        for backend in [Wheel, RbTree] {
            with_test_master(backend, |master| {
                let _old_peer = insert_test_child(master, 0);
                let _new_peer = insert_test_child(master, 1);
                master.children.get_mut(&1).unwrap().info.generation = 2;
                let mut source = master.children[&0].info.clone();
                source.slot = 3;
                master.schedule_restart(source, master.config.clone(), master.bindings.clone());
                let restart = master.restarts[&3].timer;
                let startup = future_event(master, SupervisorAction::PendingStartup(2));
                master.registry.register(Arc::new(CommitProbe)).unwrap();
                let original = master.shared.clone();
                original.store(0, 7).unwrap();
                master.pending = Some(Pending {
                    generation: 2,
                    candidate: test_candidate(master),
                    log_calendar: Default::default(),
                    startup_timer: startup,
                    startup_deadline: Instant::now() + Duration::from_secs(60),
                    bindings: master.bindings.clone(),
                    activating: true,
                });
                master.progress_pending();
                assert_eq!(master.active, Some(2));
                assert_eq!(master.fingerprint, [2; 32]);
                assert!(Arc::ptr_eq(&master.shared, &original));
                assert_eq!(master.shared.counter(), 7);
                assert_eq!(master.shared.load(1).unwrap(), 2);
                assert!(master.pending.is_none());
                assert!(!master.timers.contains(startup));
                assert!(!master.timers.contains(restart));
                assert!(master.restarts.is_empty());
                assert!(master.children[&0].retiring.is_some());
                assert!(master.children[&1].retiring.is_none());
            });
        }
    }

    #[test]
    fn supervisor_cannot_promote_activated_worker_with_failed_channel() {
        if isolated_test("supervisor_cannot_promote_activated_worker_with_failed_channel") {
            return;
        }
        with_test_master(crate::timer::TimerBackend::Wheel, |master| {
            let _peer = insert_test_child(master, 0);
            let child = master.children.get_mut(&0).unwrap();
            child.info.generation = 2;
            assert!(child.activated);
            child.fail_channel(&master.poller, &master.logger, "broken pipe");
            master.pending = Some(Pending {
                generation: 2,
                candidate: test_candidate(master),
                log_calendar: Default::default(),
                startup_timer: future_event(master, SupervisorAction::PendingStartup(2)),
                startup_deadline: Instant::now() + Duration::from_secs(10),
                bindings: master.bindings.clone(),
                activating: true,
            });
            master.progress_pending();
            assert_eq!(master.active, Some(1));
            assert!(master.pending.is_none());
            wait_child_exit(master, 0);
            master.reap();
            assert!(master.restarts.is_empty());
        });
    }

    #[test]
    fn supervisor_pending_commit_guard_rejects_deadline_crossed_after_dispatch() {
        if isolated_test("supervisor_pending_commit_guard_rejects_deadline_crossed_after_dispatch")
        {
            return;
        }
        use crate::timer::TimerBackend::{RbTree, Wheel};
        for backend in [Wheel, RbTree] {
            with_test_master(backend, |master| {
                let _peer = insert_test_child(master, 0);
                master.children.get_mut(&0).unwrap().info.generation = 2;
                // Simulate crossing the boundary after dispatch's clock sample,
                // before its rounded timer callback is eligible/delivered.
                let startup = future_event(master, SupervisorAction::PendingStartup(2));
                master.registry.register(Arc::new(CommitProbe)).unwrap();
                let original = master.shared.clone();
                original.store(0, 7).unwrap();
                master.pending = Some(Pending {
                    generation: 2,
                    candidate: test_candidate(master),
                    log_calendar: Default::default(),
                    startup_timer: startup,
                    startup_deadline: Instant::now() - Duration::from_secs(1),
                    bindings: master.bindings.clone(),
                    activating: true,
                });
                assert!(!master.dispatch_supervisor());
                master.progress_pending();
                assert_eq!(master.active, Some(1));
                assert_eq!(master.fingerprint, [1; 32]);
                assert!(Arc::ptr_eq(&master.shared, &original));
                assert_eq!(master.shared.counter(), 7);
                assert_eq!(master.shared.load(1).unwrap(), 0);
                assert!(master.pending.is_none());
                assert!(!master.timers.contains(startup));
                // Status can be served in the same turn, before the next reap.
                assert_eq!(
                    status::WorkerStatus::new(&master.children[&0], master.active).state,
                    status::WorkerState::Terminating
                );
                wait_child_exit(master, 0);
                master.reap();
                assert!(master.children.is_empty());
                assert!(master.restarts.is_empty());
            });
        }
    }

    #[test]
    fn supervisor_drop_reports_exits_to_the_surviving_master() {
        if isolated_test("supervisor_drop_reports_exits_to_the_surviving_master") {
            return;
        }
        use crate::process::ownership::Owner;
        let (observer, slot, incarnation) =
            with_test_master(crate::timer::TimerBackend::Wheel, |master| {
                let _channel = insert_test_child(master, 0);
                let incarnation = master.children[&0].info.incarnation;
                let slot = Owner::enter(&master.shared, incarnation).unwrap().slot;
                let observer = Owner::enter(&master.shared, incarnation + 1).unwrap();
                (observer, slot, incarnation)
            });
        let mut snapshot = Arc::default();
        observer.refresh(&mut None, &mut snapshot);
        assert_eq!(snapshot.get(&slot), Some(&incarnation));
    }

    #[test]
    fn supervisor_master_drop_shuts_down_private_service() {
        if isolated_test("supervisor_master_drop_shuts_down_private_service") {
            return;
        }
        use crate::timer::{
            TimerBackend::{RbTree, Wheel},
            TimerError,
        };
        for backend in [Wheel, RbTree] {
            let timers = with_test_master(backend, |master| {
                future_event(master, SupervisorAction::PendingStartup(9));
                master.timers.clone()
            });
            assert!(timers.is_empty());
            assert_eq!(
                timers.schedule_once(Duration::ZERO, |_| {}),
                Err(TimerError::Closed)
            );
        }
    }

    #[test]
    fn startup_signals_are_blocked_before_pid_and_restore_mask_on_success_and_error() {
        if isolated_test(
            "startup_signals_are_blocked_before_pid_and_restore_mask_on_success_and_error",
        ) {
            return;
        }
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
                let pid =
                    PidFile::prepare(&dir.0.join("master.pid"), &[ConfigSource::open(&config)?.1])?;
                pid.publish()?;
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
            if fail {
                assert_eq!(result.unwrap_err().to_string(), "injected startup failure");
            } else {
                result.unwrap();
            }
            let restored = crate::process::SignalMask::save().unwrap().0;
            for signal in 1..=64 {
                assert_eq!(unsafe { libc::sigismember(&restored, signal) }, unsafe {
                    libc::sigismember(&baseline, signal)
                });
            }
        }
    }

    #[test]
    fn retargeting_after_load_does_not_release_the_input_inode_for_output() {
        let directory = TestDir::new("config-output-alias");
        let main = directory.0.join("main.toml");
        let alias = directory.0.join("output");
        std::fs::write(&main, "# original").unwrap();
        std::fs::hard_link(&main, &alias).unwrap();
        let (_, _, inputs) = crate::check_with_sources(&main, &Registry::new()).unwrap();
        let next = directory.0.join("next.toml");
        std::fs::write(&next, "# replacement").unwrap();
        std::fs::rename(next, &main).unwrap();
        assert!(PidFile::prepare(&alias, &inputs).is_err());
        let pid = PidFile::prepare(&directory.0.join("master.pid"), &inputs).unwrap();
        let log = std::fs::File::open(&alias).unwrap();
        assert!(validate_log_fds(vec![log.as_raw_fd()], &pid, &inputs).is_err());
        assert_eq!(std::fs::read_to_string(alias).unwrap(), "# original");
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
        let pid = PidFile::prepare(
            &dir.0.join("master.pid"),
            &[ConfigSource::open(&path).unwrap().1],
        )
        .unwrap();
        std::fs::remove_file(&entry).unwrap();
        symlink(&second, &entry).unwrap();
        let (candidate, _, sources) = crate::check_with_sources(&path, &Registry::new()).unwrap();
        assert_eq!(candidate.process.workers, 2);
        assert_eq!(
            candidate.process.pid_file,
            Config::default().process.pid_file
        );
        let current = std::fs::File::open(&second).unwrap();
        assert!(validate_log_fds(vec![current.as_raw_fd()], &pid, &sources).is_err());
        let old = std::fs::File::open(&first).unwrap();
        validate_log_fds(vec![old.as_raw_fd()], &pid, &sources).unwrap();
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
        let queued = child.outbox.front().unwrap().bytes().as_ptr();
        child.flush(&poller, &logger);
        assert_eq!(queued, child.outbox.front().unwrap().bytes().as_ptr());
        assert!(!child.channel_failed);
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
                    .map(|frame| frame.bytes().len())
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
            assert!(!child.channel_failed);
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
                assert!(!child.channel_failed);
                assert!(child.outbox_bytes < before);
                assert_eq!(
                    child.outbox_bytes,
                    child
                        .outbox
                        .iter()
                        .map(|frame| frame.bytes().len())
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
        assert!(!stalled.channel_failed);
        assert_eq!(stalled.outbox.len(), MAX_OUTBOX_FRAMES);
        // Make the fd readable to prove failure removes it from epoll.
        stalled_peer.send(&Wire::Activated, None).unwrap();
        assert_eq!(poller.wait(0).unwrap(), vec![1]);
        stalled.queue(Wire::Quit, &poller, &logger);
        assert!(stalled.channel_failed);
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
        assert!(!healthy.channel_failed);
        assert_pid_running(healthy_process.0);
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
                assert!(!child.channel_failed);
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
            assert!(child.channel_failed, "{failure}");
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
        let sources = [ConfigSource::open(&config_path).unwrap().1];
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
                    validate_log_fds(vec![log.as_raw_fd()], &pid_file, &sources).unwrap_err();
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
        validate_log_fds(vec![separate.as_raw_fd()], &pid_file, &sources).unwrap();
        validate_log_fds(Vec::new(), &pid_file, &sources).unwrap();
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
