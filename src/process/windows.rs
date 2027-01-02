//! Windows re-enters the host program for each worker. The process lifecycle,
//! policies, control messages and module event loop are shared with Linux.
#[path = "acceptor.rs"]
mod acceptor;
#[path = "master.rs"]
mod master;
pub(crate) mod ownership;
pub use master::status::{
    ManagedUdpStatus, MasterState, ReloadMode, ReloadResult, ReloadStatus, RuntimeStatus, UdpPhase,
    WorkerState, WorkerStatus, status,
};
#[path = "protocol.rs"]
mod protocol;
mod udp;
#[path = "udp_channel.rs"]
mod udp_channel;
#[path = "worker.rs"]
mod worker;

use crate::{
    config::ConfigSource,
    ipc::{InitFrame, MAX_FRAME_SIZE, Packet},
    logging::Logger,
    memory::SharedMemory,
    module::{PeerInfo, Registry},
    net::ListenerBinding,
    platform::windows::{
        Channel, FileId, Job, Namespace, Winsock, duplicate, duplicate_handle, file_id, import,
        owned, wide,
    },
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, VecDeque},
    fs::{File, OpenOptions},
    io::{self, Read, Write},
    net::{TcpListener, UdpSocket},
    os::windows::{
        fs::{MetadataExt, OpenOptionsExt},
        io::{AsRawHandle, OwnedHandle},
        process::CommandExt,
    },
    path::Path,
    process::{Command, Stdio},
    ptr::null,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use windows_sys::Win32::{
    Foundation::*,
    Storage::FileSystem::*,
    System::{Console::*, IO::OVERLAPPED, Threading::*},
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const BOOTSTRAP: &str = "AEG_MAIA_WORKER_BOOTSTRAP";

#[derive(Serialize, Deserialize)]
struct LogFile {
    handle: usize,
    id: FileId,
}

impl LogFile {
    fn snapshot(file: &File) -> io::Result<Self> {
        Ok(Self {
            handle: file.as_raw_handle() as usize,
            id: file_id(file)?,
        })
    }

    fn duplicate(&self, master: &OwnedHandle) -> io::Result<File> {
        let copy = File::from(duplicate_handle(master, self.handle)?);
        if file_id(&copy)? != self.id {
            return Err(io::Error::other("worker log file identity mismatch"));
        }
        Ok(copy)
    }
}

fn reopen_handle(pid: u32, handle: usize, id: FileId) -> io::Result<File> {
    // SAFETY: request a non-inheritable, scoped handle to the supervisor.
    let master = unsafe { owned(OpenProcess(PROCESS_DUP_HANDLE, 0, pid)) }?;
    LogFile { handle, id }.duplicate(&master)
}

fn worker_logger(
    pid: u32,
    init: &InitFrame,
    variables: crate::variables::Registry,
    files: Vec<LogFile>,
) -> Result<Logger> {
    // Only request duplication rights for the duration of log setup.
    let master = if files.is_empty() {
        None
    } else {
        // SAFETY: request a fresh process handle, without inheritance.
        Some(unsafe { owned(OpenProcess(PROCESS_DUP_HANDLE, 0, pid)) }?)
    };
    let mut files = files.into_iter();
    let logger = Logger::open_with_files(&init.config.logging, variables, |_| {
        let (Some(file), Some(master)) = (files.next(), &master) else {
            return Err(io::Error::other("missing worker log handle"));
        };
        file.duplicate(master)
    })?;
    if files.next().is_some() {
        return Err("unexpected worker log handle".into());
    }
    Ok(logger.with_context(
        "worker",
        Some(init.worker.generation),
        Some(init.worker.slot),
    ))
}

fn validate_logs(logger: &Logger, pid: &PidFile, configs: &[ConfigSource]) -> Result<()> {
    for file in logger.files() {
        let id = file_id(&file)?;
        if id == pid.id || configs.iter().any(|source| id == source.id) {
            return Err("logging file must not refer to the PID file or configuration file".into());
        }
    }
    Ok(())
}

#[derive(Clone, Copy, Debug)]
pub enum Control {
    Reload,
    Stop,
    ReloadIfChanged,
    Reopen,
}

fn pid_file(path: &Path, create: bool) -> io::Result<File> {
    crate::platform::windows::validate_file_path(path, "PID")
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
    let file = OpenOptions::new()
        .read(true)
        .write(create)
        .create(create)
        .truncate(false)
        // Only the master writes PID text. A byte lock beyond the text
        // does not itself prevent a second process from truncating it.
        .share_mode(if create {
            FILE_SHARE_READ
        } else {
            FILE_SHARE_READ | FILE_SHARE_WRITE
        })
        .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
        .open(path)?;
    let meta = file.metadata()?;
    if !meta.is_file() || meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
        return Err(io::Error::other("PID path must be a regular file"));
    }
    Ok(file)
}

const MAX_PID_BYTES: u64 = 32;
const PID_SLOT: u32 = 4096;
const PUBLICATION: u32 = PID_SLOT + 2;

// Byte-range locks belong to the locking process. Each successor locks the
// other byte before publication. Control readers test both in one operation.
fn try_lock(file: &File, slot: Option<u32>) -> io::Result<bool> {
    match slot {
        Some(index) => try_lock_range(file, PID_SLOT + index, 1, true),
        None => try_lock_range(file, PID_SLOT, 2, false),
    }
}

// The lock is released by closing this independent open of the PID file.
fn try_lock_range(file: &File, offset: u32, len: u32, exclusive: bool) -> io::Result<bool> {
    let mut position = OVERLAPPED::default();
    position.Anonymous.Anonymous.Offset = offset;
    let flags = LOCKFILE_FAIL_IMMEDIATELY
        | if exclusive {
            LOCKFILE_EXCLUSIVE_LOCK
        } else {
            0
        };
    // SAFETY: synchronous file and stack-owned offset for the whole call.
    if unsafe { LockFileEx(file.as_raw_handle(), flags, 0, len, 0, &mut position) } != 0 {
        return Ok(true);
    }
    let err = io::Error::last_os_error();
    if err.raw_os_error() == Some(ERROR_LOCK_VIOLATION as i32) {
        Ok(false)
    } else {
        Err(err)
    }
}

fn try_publish(file: &File) -> io::Result<bool> {
    try_lock_range(file, PUBLICATION, 1, true)
}

struct PidFile {
    file: File,
    id: FileId,
    // Only the write handle is duplicated. Dropping the separate lock file
    // always frees this master's byte, even while a successor is running.
    _lock: Option<File>,
    slot: u32,
}
impl PidFile {
    fn prepare(path: &Path, configs: &[ConfigSource]) -> Result<Self> {
        Self::open(path, configs, true)
    }

    fn open(path: &Path, configs: &[ConfigSource], create: bool) -> Result<Self> {
        let file = match pid_file(path, create) {
            Err(e) if e.raw_os_error() == Some(ERROR_SHARING_VIOLATION as i32) => {
                return Err(format!("master already running or PID file in use: {e}").into());
            }
            file => file?,
        };
        let id = file_id(&file)?;
        if configs.iter().any(|source| id == source.id) {
            return Err("PID file must not refer to the configuration file".into());
        }
        if !create {
            return Ok(Self {
                file,
                id,
                _lock: None,
                slot: 0,
            });
        }
        Self::locked(file, pid_file(path, false)?, 0)
    }

    fn locked(file: File, lock: File, slot: u32) -> Result<Self> {
        let id = file_id(&file)?;
        if slot > 1 || file_id(&lock)? != id {
            return Err("invalid PID lock identity".into());
        }
        if !try_lock(&lock, Some(slot))? {
            return Err("master already running".into());
        }
        Ok(Self {
            file,
            id,
            _lock: Some(lock),
            slot,
        })
    }
    fn publish(&self) -> io::Result<()> {
        self.file.set_len(0)?;
        writeln!(&self.file, "{}", std::process::id())?;
        self.file.sync_all()
    }
}

pub fn is_master_running(path: &Path) -> bool {
    pid_file(path, false)
        .and_then(|file| try_lock(&file, None))
        .is_ok_and(|free| !free)
}

pub fn is_alive(pid: i32) -> bool {
    if pid <= 1 {
        return false;
    }
    // SAFETY: no inherited handles, zero-time wait on an owned process handle.
    unsafe {
        match owned(OpenProcess(PROCESS_SYNCHRONIZE, 0, pid as u32)) {
            Ok(process) => WaitForSingleObject(process.as_raw_handle(), 0) == WAIT_TIMEOUT,
            Err(e) => e.kind() == io::ErrorKind::PermissionDenied,
        }
    }
}

fn event(id: FileId, pid: u32, control: Control) -> Vec<u16> {
    wide(&format!(
        r"Local\aeg-maia-{}-{}-{}-{pid}-{control:?}",
        id.0, id.1, id.2
    ))
}

fn running_master(path: &Path) -> Result<(File, i32)> {
    let file = pid_file(path, false)?;
    let pid = read_running_pid(&file)?;
    Ok((file, pid))
}

fn read_running_pid(file: &File) -> Result<i32> {
    if try_lock(file, None)? {
        return Err("pid file is not locked by a running master".into());
    }
    let mut value = String::new();
    file.take(MAX_PID_BYTES + 1).read_to_string(&mut value)?;
    let pid: i32 = value.trim().parse()?;
    if pid <= 1 || value.len() as u64 > MAX_PID_BYTES {
        return Err("invalid master pid".into());
    }
    Ok(pid)
}

// A tentative PID may still be rolled back until the decision is final.
// Keep this open through event delivery, or release the lock before querying.
fn published_master(path: &Path) -> Result<(File, i32)> {
    let file = pid_file(path, false)?;
    let deadline = Instant::now() + Duration::from_secs(1);
    while !try_lock_range(&file, PUBLICATION, 1, false)? {
        if Instant::now() >= deadline {
            return Err("timed out waiting for PID publication".into());
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    let pid = read_running_pid(&file)?;
    Ok((file, pid))
}

pub(crate) fn status_target(path: &Path) -> Result<(File, i32)> {
    let (file, pid) = published_master(path)?;
    // A read-only client must not delay a binary upgrade while waiting
    // for the snapshot. Keep the same file open to identify the endpoint.
    let mut position = OVERLAPPED::default();
    position.Anonymous.Anonymous.Offset = PUBLICATION;
    // SAFETY: release exactly the byte this synchronous handle just locked.
    if unsafe { UnlockFileEx(file.as_raw_handle(), 0, 1, 0, &mut position) } == 0 {
        return Err(io::Error::last_os_error().into());
    }
    Ok((file, pid))
}

/// Success acknowledges event delivery. The master handles commands asynchronously.
pub fn control(path: &Path, command: Control) -> std::result::Result<i32, String> {
    (|| -> Result<i32> {
        let (file, pid) = published_master(path)?;
        let name = event(file_id(&file)?, pid as u32, command);
        // SAFETY: name is NUL-terminated and the event is owned until SetEvent returns.
        unsafe {
            let signal = owned(OpenEventW(EVENT_MODIFY_STATE, 0, name.as_ptr()))?;
            if SetEvent(signal.as_raw_handle()) == 0 {
                return Err(io::Error::last_os_error().into());
            }
        }
        Ok(pid)
    })()
    .map_err(|e| e.to_string())
}

static INTERRUPTED: AtomicBool = AtomicBool::new(false);
unsafe extern "system" fn console_handler(code: u32) -> i32 {
    if code == CTRL_C_EVENT || code == CTRL_BREAK_EVENT {
        INTERRUPTED.store(true, Ordering::Release);
        1
    } else {
        0
    }
}

// A console broadcasts Ctrl+Break even to CREATE_NEW_PROCESS_GROUP workers.
// Only the master polls INTERRUPTED. Workers acknowledge the event and stay
// alive until the master sends Quit over their control channel.
struct ConsoleHandler(bool);
impl ConsoleHandler {
    fn install() -> Self {
        // SAFETY: a static handler using only an atomic. Detached hosts may
        // have no console, in which case control events still work.
        Self(unsafe { SetConsoleCtrlHandler(Some(console_handler), 1) } != 0)
    }
}
impl Drop for ConsoleHandler {
    fn drop(&mut self) {
        if self.0 {
            // SAFETY: unregister exactly the static callback installed above.
            unsafe {
                SetConsoleCtrlHandler(Some(console_handler), 0);
            }
        }
    }
}

struct Poller {
    stop: OwnedHandle,
    reload: OwnedHandle,
    reload_if_changed: OwnedHandle,
    reopen: OwnedHandle,
    _console: ConsoleHandler,
}
impl Poller {
    // A stop can arrive after the last supervisor wait and before PID
    // publication. Preserve it for the next turn if it vetoes a handoff.
    fn stop_pending(&self) -> io::Result<bool> {
        // SAFETY: this is a zero-time wait on our live auto-reset stop event.
        match unsafe { WaitForSingleObject(self.stop.as_raw_handle(), 0) } {
            WAIT_OBJECT_0 => {
                INTERRUPTED.store(true, Ordering::Release);
                Ok(true)
            }
            WAIT_TIMEOUT => Ok(INTERRUPTED.load(Ordering::Acquire)),
            _ => Err(io::Error::last_os_error()),
        }
    }

    fn new(pid: &PidFile) -> io::Result<Self> {
        let create = |control| -> io::Result<OwnedHandle> {
            let name = event(pid.id, std::process::id(), control);
            // SAFETY: auto-reset event with a terminated, session-local name.
            unsafe {
                SetLastError(0);
                let handle = owned(CreateEventW(null(), 0, 0, name.as_ptr()))?;
                if GetLastError() == ERROR_ALREADY_EXISTS {
                    return Err(io::ErrorKind::AlreadyExists.into());
                }
                Ok(handle)
            }
        };
        let stop = create(Control::Stop)?;
        let reload = create(Control::Reload)?;
        let reload_if_changed = create(Control::ReloadIfChanged)?;
        let reopen = create(Control::Reopen)?;
        INTERRUPTED.store(false, Ordering::Release);
        Ok(Self {
            stop,
            reload,
            reload_if_changed,
            reopen,
            _console: ConsoleHandler::install(),
        })
    }

    fn wait(&self, timeout_ms: u32) -> io::Result<Option<Control>> {
        if INTERRUPTED.swap(false, Ordering::AcqRel) {
            return Ok(Some(Control::Stop));
        }
        // Wait-any selects the first signalled handle. A stop takes precedence
        // over reloads and reopen. A forced reload precedes a conditional one.
        let events = [
            self.stop.as_raw_handle(),
            self.reload.as_raw_handle(),
            self.reload_if_changed.as_raw_handle(),
            self.reopen.as_raw_handle(),
        ];
        // SAFETY: all handles remain live through this bounded synchronous wait.
        match unsafe { WaitForMultipleObjects(events.len() as u32, events.as_ptr(), 0, timeout_ms) }
        {
            WAIT_OBJECT_0 => Ok(Some(Control::Stop)),
            1 => Ok(Some(Control::Reload)),
            2 => Ok(Some(Control::ReloadIfChanged)),
            3 => Ok(Some(Control::Reopen)),
            WAIT_TIMEOUT => Ok(None),
            _ => Err(io::Error::last_os_error()),
        }
    }
}

#[derive(Serialize, Deserialize)]
struct RelayRoute {
    listener: usize,
    label: u64,
    index: usize,
    handle: usize,
}

type RelaySender = crate::platform::windows::relay::Sender;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Snapshot {
    memory_namespace: String,
    cpu: Option<usize>,
    tls_certificates: [u8; 32],
    namespace: String,
    tcp: Vec<ListenerBinding>,
    udp: Vec<ListenerBinding>,
    managed: Option<(udp::Layout, String)>,
    handoff: Vec<crate::net::quic::Handoff>,
    relay_token: Option<String>,
    routes: Vec<RelayRoute>,
    // One (incarnation, source handle) per local predecessor, shared across listeners.
    local_inboxes: BTreeMap<usize, (u64, usize)>,
    peers: Vec<PeerInfo>,
    reaped: BTreeMap<usize, u64>,
    logs: Vec<LogFile>,
}

struct WorkerStart {
    namespace: String,
    init: InitFrame,
}

#[allow(clippy::too_many_arguments)]
fn spawn_worker<'a>(
    job: &Job,
    namespace: &Namespace,
    memory_namespace: &str,
    incarnation: u64,
    tls_certificates: [u8; 32],
    cpu: Option<usize>,
    tcp: impl Iterator<Item = (&'a ListenerBinding, &'a TcpListener)>,
    udp: impl Iterator<Item = (&'a ListenerBinding, &'a UdpSocket)>,
    managed: Option<(&udp::Layout, &str)>,
    managed_sockets: impl Iterator<Item = &'a UdpSocket>,
    handoff: Vec<crate::net::quic::Handoff>,
    live: impl Iterator<Item = PeerInfo>,
    reaped: &BTreeMap<usize, u64>,
    logger: &Logger,
) -> Result<(i32, Channel, Option<Arc<RelaySender>>)> {
    let (tcp, tcp_sockets): (Vec<_>, Vec<_>) = tcp.map(|(b, s)| (b.clone(), s)).unzip();
    let (udp, udp_sockets): (Vec<_>, Vec<_>) = udp.map(|(b, s)| (b.clone(), s)).unzip();
    let managed_sockets: Vec<_> = managed_sockets.collect();
    if managed_sockets.len() != managed.map_or(0, |(layout, _)| layout.sockets.len()) {
        return Err("managed UDP bootstrap plan does not match the socket count".into());
    }
    let mut pinned = BTreeMap::new();
    let mut routes = Vec::new();
    let mut local_inboxes = BTreeMap::new();
    for (listener, plan) in handoff.iter().enumerate() {
        for target in &plan.previous {
            if let Some(inbox) = &target.inbox {
                local_inboxes.entry(target.slot).or_insert_with(|| {
                    let (incarnation, sender) = inbox.snapshot();
                    let handle = sender.handle();
                    pinned.insert(handle, sender);
                    (incarnation, handle)
                });
            }
        }
        for target in &plan.external {
            let handle = target.tx.handle();
            pinned.entry(handle).or_insert_with(|| target.tx.clone());
            routes.push(RelayRoute {
                listener,
                label: target.label,
                index: target.index,
                handle,
            });
        }
    }
    let (relay_token, relay) = if udp.is_empty() {
        (None, None)
    } else {
        let (token, relay) = RelaySender::listen()?;
        (Some(token), Some(relay))
    };
    let snapshot = serde_json::to_vec(&Snapshot {
        memory_namespace: memory_namespace.to_owned(),
        cpu,
        tls_certificates,
        namespace: namespace.0.clone(),
        tcp,
        udp,
        managed: managed.map(|(layout, token)| (layout.clone(), token.to_owned())),
        handoff,
        relay_token,
        routes,
        local_inboxes,
        peers: live.collect(),
        reaped: reaped.clone(),
        logs: logger
            .files()
            .map(|file| LogFile::snapshot(&file))
            .collect::<io::Result<_>>()?,
    })?;
    if snapshot.len() > MAX_FRAME_SIZE
        || tcp_sockets.len() + udp_sockets.len() + managed_sockets.len() > 4096
    {
        return Err("Windows worker bootstrap exceeds snapshot or listener limit".into());
    }
    let token = format!("{}-{incarnation}", Namespace::new()?.0);
    let mut channel = Channel::listen(&token)?;
    let mut child = Command::new(std::env::current_exe()?)
        .args(std::env::args_os().skip(1))
        .env(BOOTSTRAP, format!("{}:{token}", std::process::id()))
        .stdin(Stdio::null())
        .creation_flags(CREATE_NEW_PROCESS_GROUP)
        .spawn()?;
    let pid = child.id();
    let setup = (|| -> Result<_> {
        job.assign(&child)?;
        let mut startup = VecDeque::from([snapshot]);
        for socket in tcp_sockets {
            startup.push_back(duplicate(socket, pid)?);
        }
        for socket in udp_sockets.into_iter().chain(managed_sockets) {
            startup.push_back(duplicate(socket, pid)?);
        }
        Ok(startup)
    })();
    match setup {
        Ok(startup) => channel.attach(child, startup),
        Err(e) => {
            let _ = child.kill();
            let _ = child.wait();
            return Err(e);
        }
    }
    let sender =
        relay.map(|pipe| Arc::new(RelaySender::new(pipe, pid, pinned.into_values().collect())));
    Ok((pid as i32, channel, sender))
}

pub(crate) fn is_worker() -> bool {
    std::env::var_os(BOOTSTRAP).is_some()
}

fn run_child(bootstrap: &str, registry: Registry) -> Result<()> {
    let (pid, token) = bootstrap
        .split_once(':')
        .ok_or("invalid worker bootstrap")?;
    if token.is_empty()
        || token.len() > 64
        || !token
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || c == b'-')
    {
        return Err("invalid worker pipe name".into());
    }
    let pid = pid.parse()?;
    let _console = ConsoleHandler::install();
    let channel = Channel::connect(token, pid)?;
    // SAFETY: Windows serializes environment operations. Do not propagate this
    // private capability to any subprocesses launched by business modules.
    unsafe {
        std::env::remove_var(BOOTSTRAP);
    }
    let code = match bootstrap_worker(&channel, pid, registry) {
        Ok(code) => code,
        Err(error) => {
            let _ = channel.send(
                &protocol::Wire::Failed(protocol::FailureFrame {
                    message: format!("worker bootstrap: {error}"),
                }),
                None,
            );
            return Err(error);
        }
    };
    match code {
        0 => Ok(()),
        _ => Err(format!("worker failed with status {code}").into()),
    }
}

fn bootstrap_worker(channel: &Channel, pid: u32, registry: Registry) -> Result<i32> {
    use crate::net::quic::{LocalInbox, UpgradeTarget};
    let deadline = Instant::now() + Duration::from_secs(30);
    let snapshot: Snapshot = serde_json::from_slice(&channel.initial(deadline)?)?;
    let managed_count = snapshot
        .managed
        .as_ref()
        .map_or(0, |(layout, _)| layout.sockets.len());
    if snapshot.tcp.len() + snapshot.udp.len() + managed_count > 4096
        || snapshot.udp.len() != snapshot.handoff.len()
        || snapshot
            .handoff
            .iter()
            .any(|plan| !plan.quic && (!plan.shared.is_empty() || !plan.previous.is_empty()))
        || snapshot.udp.is_empty() != snapshot.relay_token.is_none()
    {
        return Err("invalid worker listener count".into());
    }
    if let Some(cpu) = snapshot.cpu {
        crate::affinity::apply(cpu)?;
    }
    let _winsock = Winsock::start()?;
    let mut listeners = worker::Listeners {
        handoff: snapshot.handoff,
        upgrade_inbox: snapshot
            .relay_token
            .map(|token| Channel::connect(&token, pid))
            .transpose()?,
        ..Default::default()
    };
    let mut senders = BTreeMap::new();
    let mut local_inboxes = BTreeMap::new();
    for (slot, (incarnation, handle)) in snapshot.local_inboxes {
        let tx = RelaySender::import(&mut senders, pid, handle)?;
        local_inboxes.insert(slot, LocalInbox::new(incarnation, tx.clone()));
    }
    for plan in &mut listeners.handoff {
        for target in &mut plan.previous {
            target.inbox = local_inboxes.get(&target.slot).cloned();
        }
    }
    drop(local_inboxes);
    for route in snapshot.routes {
        let plan = listeners
            .handoff
            .get_mut(route.listener)
            .filter(|plan| plan.quic)
            .ok_or("invalid QUIC relay listener")?;
        let tx = RelaySender::import(&mut senders, pid, route.handle)?;
        plan.external.push(UpgradeTarget {
            label: route.label,
            index: route.index,
            tx: tx.clone(),
        });
    }
    // The per-listener plans now own the live routes. Don't pin stale
    // handles on the bootstrap stack for the entire worker lifetime.
    drop(senders);
    for binding in snapshot.tcp {
        let socket = TcpListener::from(import(&channel.initial(deadline)?)?);
        if socket.local_addr()? != binding.address {
            return Err("TCP listener identity mismatch".into());
        }
        listeners.tcp.push((binding, socket));
    }
    for binding in snapshot.udp {
        let socket = UdpSocket::from(import(&channel.initial(deadline)?)?);
        if socket.local_addr()? != binding.address {
            return Err("UDP listener identity mismatch".into());
        }
        listeners.udp.push((binding, socket));
    }
    if let Some((layout, token)) = snapshot.managed {
        if layout.reader >= layout.workers || layout.bank > 1 {
            return Err("invalid managed UDP worker layout".into());
        }
        let registry = Channel::connect(&token, pid)?;
        let mut sockets = Vec::with_capacity(layout.sockets.len());
        for (binding, queue) in &layout.sockets {
            let socket = UdpSocket::from(import(&channel.initial(deadline)?)?);
            if *queue != 0 || socket.local_addr()? != binding.address {
                return Err("managed UDP listener identity mismatch".into());
            }
            sockets.push(socket);
        }
        listeners.managed = Some(udp::Start {
            channel: udp_channel::UdpChannel::new(registry, pid),
            layout,
            sockets,
        });
    }
    let protocol::Wire::Init(init) = protocol::Wire::decode(&channel.initial(deadline)?)? else {
        return Err("expected initial binary configuration snapshot".into());
    };
    let (variables, tls) = registry.validate_with_contexts(&init.config)?;
    // Every reader must receive the complete set of managed listeners, even
    // when it owns no logical partition. Reject a missing channel too.
    let expected = registry
        .udp_receive_plan(&init.config)?
        .into_iter()
        .filter_map(|(binding, plan)| {
            matches!(
                plan,
                crate::module::UdpReceivePlan::Plain(crate::module::UdpPolicy::Managed(_))
            )
            .then_some((binding, 0))
        })
        .collect::<Vec<_>>();
    match &listeners.managed {
        None if expected.is_empty() => {}
        Some(start)
            if !expected.is_empty()
                && start.layout.workers == init.config.process.workers
                && start.layout.sockets == expected => {}
        _ => {
            return Err("managed UDP layout differs from the validated generation".into());
        }
    }
    drop(expected);
    if tls.certificate_digest() != snapshot.tls_certificates {
        return Err(
            "worker TLS certificates or trust roots differ from the validated generation".into(),
        );
    }
    listeners.tls = tls;
    let plan = ownership::layout(&init.config, &registry)?;
    let mut memory =
        SharedMemory::open_named_zones(&snapshot.memory_namespace, plan.bytes, &plan.zones)?;
    memory.generation_base = init.worker.incarnation & !(ownership::EPOCH - 1);
    let memory = Arc::new(memory);
    ownership::bind_counters(&memory, plan.declared, plan.counters, false)?;
    let logger = worker_logger(pid, &init, variables, snapshot.logs)?;
    let peers = worker::PeerTable::new(snapshot.peers, snapshot.reaped);
    Ok(master::run_worker(channel, logger, |logger| {
        worker::run(
            channel,
            peers,
            WorkerStart {
                namespace: snapshot.namespace,
                init,
            },
            listeners,
            memory,
            &registry,
            logger,
        )
    }))
}

pub fn run(path: &Path, registry: Registry) -> std::result::Result<(), String> {
    run_or_bootstrap(path, registry, None).map_err(|e| e.to_string())
}

/// Become the new foreground master using a running Windows master's listeners.
/// Workers re-enter the same command line and consume only their private bootstrap.
pub fn upgrade(
    path: &Path,
    pid_file: &Path,
    registry: Registry,
) -> std::result::Result<(), String> {
    run_or_bootstrap(path, registry, Some(pid_file)).map_err(|e| format!("upgrade: {e}"))
}

fn run_or_bootstrap(path: &Path, registry: Registry, from: Option<&Path>) -> Result<()> {
    match std::env::var(BOOTSTRAP) {
        Ok(token) => run_child(&token, registry),
        Err(std::env::VarError::NotPresent) => master::run(path, registry, from),
        Err(e) => Err(e.into()),
    }
}

#[test]
fn control_times_out_without_reading_a_tentative_pid() {
    let path =
        std::env::temp_dir().join(format!("maia-control-{}.pid", Namespace::new().unwrap().0));
    let pid = PidFile::prepare(&path, &[]).unwrap();
    let publication = pid_file(&path, false).unwrap();
    assert!(try_publish(&publication).unwrap());
    // Until publication completes, even a locked, empty PID file must not
    // be parsed or used for delivery. A stuck writer cannot hang the CLI.
    assert_eq!(
        control(&path, Control::Stop).unwrap_err(),
        "timed out waiting for PID publication"
    );
    assert_eq!(
        status_target(&path).unwrap_err().to_string(),
        "timed out waiting for PID publication"
    );
    pid.publish().unwrap();
    drop(publication);
    assert_eq!(running_master(&path).unwrap().1, std::process::id() as i32);
    let (target, selected) = status_target(&path).unwrap();
    assert_eq!(selected, std::process::id() as i32);
    assert!(try_publish(&pid_file(&path, false).unwrap()).unwrap());
    drop(target);
    drop(pid);
    std::fs::remove_file(path).unwrap();
}

#[test]
fn pending_controls_prioritize_stop_then_unconditional_reload() {
    let path =
        std::env::temp_dir().join(format!("maia-control-{}.pid", Namespace::new().unwrap().0));
    let pid = PidFile::prepare(&path, &[]).unwrap();
    let poller = Poller::new(&pid).unwrap();
    pid.publish().unwrap();
    for command in [
        Control::Reopen,
        Control::ReloadIfChanged,
        Control::Reload,
        Control::Stop,
    ] {
        assert_eq!(control(&path, command).unwrap(), std::process::id() as i32);
    }
    assert!(poller.stop_pending().unwrap());
    assert!(matches!(poller.wait(0).unwrap(), Some(Control::Stop)));
    assert!(matches!(poller.wait(0).unwrap(), Some(Control::Reload)));
    assert!(matches!(
        poller.wait(0).unwrap(),
        Some(Control::ReloadIfChanged)
    ));
    assert!(matches!(poller.wait(0).unwrap(), Some(Control::Reopen)));
    assert!(poller.wait(0).unwrap().is_none());
    drop(pid);
    std::fs::remove_file(path).unwrap();
}
