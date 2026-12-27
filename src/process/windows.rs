//! Windows re-enters the host program for each worker. The process lifecycle,
//! policies, control messages and module event loop are shared with Linux.
#[path = "acceptor.rs"]
mod acceptor;
#[path = "master.rs"]
mod master;
#[path = "protocol.rs"]
mod protocol;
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
        Channel, FileId, Job, Namespace, Winsock, duplicate, file_id, import, owned, wide,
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
    ptr::{null, null_mut},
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
        let mut raw = null_mut();
        // SAFETY: the source handle belongs to the PID-checked pipe server.
        // DuplicateHandle creates a new, noninheritable handle in this process.
        // Never take ownership of a raw value read directly from the wire.
        let copy = unsafe {
            if DuplicateHandle(
                master.as_raw_handle(),
                self.handle as HANDLE,
                GetCurrentProcess(),
                &mut raw,
                0,
                0,
                DUPLICATE_SAME_ACCESS,
            ) == 0
            {
                return Err(io::Error::last_os_error());
            }
            File::from(owned(raw)?)
        };
        if file_id(&copy)? != self.id {
            return Err(io::Error::other("worker log file identity mismatch"));
        }
        Ok(copy)
    }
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
        let id = file_id(file)?;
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

// Windows byte locks are mandatory. Lock a byte beyond any PID text, so
// control clients can still read the PID. Closing the handle releases the lock.
fn try_lock(file: &File, exclusive: bool) -> io::Result<bool> {
    let mut position = OVERLAPPED::default();
    position.Anonymous.Anonymous.Offset = 4096;
    let flags = LOCKFILE_FAIL_IMMEDIATELY
        | if exclusive {
            LOCKFILE_EXCLUSIVE_LOCK
        } else {
            0
        };
    // SAFETY: synchronous file and stack-owned offset for the whole call.
    if unsafe { LockFileEx(file.as_raw_handle(), flags, 0, 1, 0, &mut position) } != 0 {
        return Ok(true);
    }
    let err = io::Error::last_os_error();
    if err.raw_os_error() == Some(ERROR_LOCK_VIOLATION as i32) {
        Ok(false)
    } else {
        Err(err)
    }
}

struct PidFile {
    file: File,
    id: FileId,
}
impl PidFile {
    fn prepare(path: &Path, configs: &[ConfigSource]) -> Result<Self> {
        let file = match pid_file(path, true) {
            Err(e) if e.raw_os_error() == Some(ERROR_SHARING_VIOLATION as i32) => {
                return Err(format!("master already running or PID file in use: {e}").into());
            }
            file => file?,
        };
        let id = file_id(&file)?;
        if configs.iter().any(|source| id == source.id) {
            return Err("PID file must not refer to the configuration file".into());
        }
        if !try_lock(&file, true)? {
            return Err("master already running".into());
        }
        Ok(Self { file, id })
    }
    fn publish(&self) -> io::Result<()> {
        self.file.set_len(0)?;
        writeln!(&self.file, "{}", std::process::id())?;
        self.file.sync_all()
    }
}

pub fn is_master_running(path: &Path) -> bool {
    pid_file(path, false)
        .and_then(|file| try_lock(&file, false))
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

/// Success acknowledges event delivery. The running master validates reloads.
pub fn control(path: &Path, command: Control) -> std::result::Result<i32, String> {
    (|| -> Result<i32> {
        let file = pid_file(path, false)?;
        if try_lock(&file, false)? {
            return Err("pid file is not locked by a running master".into());
        }
        let mut value = String::new();
        (&file).take(32).read_to_string(&mut value)?;
        let pid: i32 = value.trim().parse()?;
        if pid <= 1 {
            return Err("invalid master pid".into());
        }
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
    _console: ConsoleHandler,
}
impl Poller {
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
        INTERRUPTED.store(false, Ordering::Release);
        Ok(Self {
            stop,
            reload,
            reload_if_changed,
            _console: ConsoleHandler::install(),
        })
    }

    fn wait(&self, timeout_ms: u32) -> io::Result<Option<Control>> {
        if INTERRUPTED.swap(false, Ordering::AcqRel) {
            return Ok(Some(Control::Stop));
        }
        // Wait-any selects the first signalled handle. A stop takes precedence
        // over either reload, and an unconditional reload takes precedence over a check.
        let events = [
            self.stop.as_raw_handle(),
            self.reload.as_raw_handle(),
            self.reload_if_changed.as_raw_handle(),
        ];
        // SAFETY: all handles remain live through this bounded synchronous wait.
        match unsafe { WaitForMultipleObjects(events.len() as u32, events.as_ptr(), 0, timeout_ms) }
        {
            WAIT_OBJECT_0 => Ok(Some(Control::Stop)),
            1 => Ok(Some(Control::Reload)),
            2 => Ok(Some(Control::ReloadIfChanged)),
            WAIT_TIMEOUT => Ok(None),
            _ => Err(io::Error::last_os_error()),
        }
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Snapshot {
    cpu: Option<usize>,
    tls_certificates: [u8; 32],
    namespace: String,
    tcp: Vec<ListenerBinding>,
    udp: Vec<ListenerBinding>,
    handoff: Vec<crate::net::quic::Handoff>,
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
    incarnation: u64,
    tls_certificates: [u8; 32],
    cpu: Option<usize>,
    tcp: impl Iterator<Item = (&'a ListenerBinding, &'a TcpListener)>,
    udp: impl Iterator<Item = (&'a ListenerBinding, &'a UdpSocket)>,
    handoff: Vec<crate::net::quic::Handoff>,
    live: impl Iterator<Item = PeerInfo>,
    reaped: &BTreeMap<usize, u64>,
    logger: &Logger,
) -> Result<(i32, Channel)> {
    let (tcp, tcp_sockets): (Vec<_>, Vec<_>) = tcp.map(|(b, s)| (b.clone(), s)).unzip();
    let (udp, udp_sockets): (Vec<_>, Vec<_>) = udp.map(|(b, s)| (b.clone(), s)).unzip();
    let snapshot = serde_json::to_vec(&Snapshot {
        cpu,
        tls_certificates,
        namespace: namespace.0.clone(),
        tcp,
        udp,
        handoff,
        peers: live.collect(),
        reaped: reaped.clone(),
        logs: logger
            .files()
            .map(LogFile::snapshot)
            .collect::<io::Result<_>>()?,
    })?;
    if snapshot.len() > MAX_FRAME_SIZE || (tcp_sockets.len() + udp_sockets.len()) > 4096 {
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
        for socket in udp_sockets {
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
    Ok((pid as i32, channel))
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
    let deadline = Instant::now() + Duration::from_secs(30);
    let snapshot: Snapshot = serde_json::from_slice(&channel.initial(deadline)?)?;
    if let Some(cpu) = snapshot.cpu {
        crate::affinity::apply(cpu)?;
    }
    if snapshot.tcp.len() + snapshot.udp.len() > 4096 {
        return Err("invalid worker listener count".into());
    }
    let _winsock = Winsock::start()?;
    let mut listeners = worker::Listeners {
        handoff: snapshot.handoff,
        ..Default::default()
    };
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
    let protocol::Wire::Init(init) = protocol::Wire::decode(&channel.initial(deadline)?)? else {
        return Err("expected initial binary configuration snapshot".into());
    };
    let (variables, tls) = registry.validate_with_contexts(&init.config)?;
    if tls.certificate_digest() != snapshot.tls_certificates {
        return Err(
            "worker TLS certificates or trust roots differ from the validated generation".into(),
        );
    }
    listeners.tls = tls;
    let (bytes, regions) = crate::shared_layout(&init.config, &registry)?;
    let memory = SharedMemory::open_named_zones(&snapshot.namespace, bytes, &regions)?;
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
            Arc::new(memory),
            &registry,
            logger,
        )
    }))
}

pub fn run(path: &Path, registry: Registry) -> std::result::Result<(), String> {
    match std::env::var(BOOTSTRAP) {
        Ok(token) => run_child(&token, registry),
        Err(std::env::VarError::NotPresent) => master::run(path, registry),
        Err(e) => Err(e.into()),
    }
    .map_err(|e| e.to_string())
}

#[test]
fn pending_controls_prioritize_stop_then_unconditional_reload() {
    let path =
        std::env::temp_dir().join(format!("maia-control-{}.pid", Namespace::new().unwrap().0));
    let pid = PidFile::prepare(&path, &[]).unwrap();
    let poller = Poller::new(&pid).unwrap();
    pid.publish().unwrap();
    for command in [Control::ReloadIfChanged, Control::Reload, Control::Stop] {
        assert_eq!(control(&path, command).unwrap(), std::process::id() as i32);
    }
    assert!(matches!(poller.wait(0).unwrap(), Some(Control::Stop)));
    assert!(matches!(poller.wait(0).unwrap(), Some(Control::Reload)));
    assert!(matches!(
        poller.wait(0).unwrap(),
        Some(Control::ReloadIfChanged)
    ));
    assert!(poller.wait(0).unwrap().is_none());
    drop(pid);
    std::fs::remove_file(path).unwrap();
}
