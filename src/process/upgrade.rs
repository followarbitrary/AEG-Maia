//! Binary upgrade. Masters exchange versioned frames and private QUIC
//! relay endpoints. Each keeps its own worker ABI, mappings and peers.
//!
//! successor <- running master     Welcome / Busy      (authenticated local peer)
//! successor -> running master     Request
//! successor <- running master     LogDeadline* Listener* (Datagram Route+)* End
//! successor -> running master     Activated           (all workers confirmed)
//! successor <- running master     Lock                (UDP reads revoked)
//! successor -> running master     Commit              (lock verified)
//! successor <- running master     Committed           (PID published, drain)
//!
//! The serving master never waits on its successor. A failed exchange drops the
//! session and leaves the running generation and its listener table intact.
#[cfg(target_os = "linux")]
#[path = "upgrade/predecessor.rs"]
mod predecessor;
#[path = "upgrade/udp.rs"]
mod udp;
#[cfg(windows)]
#[path = "upgrade/windows.rs"]
mod windows;

#[cfg(windows)]
use super::Poller as Signals;
#[cfg(target_os = "linux")]
use super::Signals;
use super::logs::LogDeadline;
use super::{Bindings, Channel, Level, Master, PidFile, Poller, Result, UdpAssignment, UdpGroups};
#[cfg(target_os = "linux")]
use crate::platform::Received;
use crate::{
    ipc::Packet,
    process::{MAX_PID_BYTES, running_master},
};
#[cfg(target_os = "linux")]
pub(super) use predecessor::Predecessor;
#[cfg(target_os = "linux")]
use socket2::{Domain, SockAddr, Socket};
use socket2::{Protocol, Type};
#[cfg(target_os = "linux")]
use std::os::{
    fd::{AsRawFd, RawFd},
    unix::fs::{FileExt, MetadataExt},
};
#[cfg(target_os = "linux")]
use std::path::Path;
use std::{
    collections::BTreeMap,
    fs::File,
    io,
    net::{SocketAddr, TcpListener, UdpSocket},
    time::{Duration, Instant},
};
#[cfg(windows)]
use std::{os::windows::fs::FileExt, rc::Rc};
#[cfg(windows)]
pub(super) use windows::Peer as Predecessor;
#[cfg(windows)]
use windows::same_file;

// Master epoll uses 0 for signals and slot + 1 for worker controls.
#[cfg(target_os = "linux")]
pub(super) const LISTEN: u64 = u64::MAX;
#[cfg(target_os = "linux")]
pub(super) const SESSION: u64 = u64::MAX - 1;

enum Resource<'a> {
    Tcp(&'a TcpListener),
    Udp(&'a UdpSocket),
    Relay(&'a crate::net::quic::UpgradeTarget),
}

#[cfg(target_os = "linux")]
impl AsRawFd for Resource<'_> {
    fn as_raw_fd(&self) -> RawFd {
        match self {
            Self::Tcp(socket) => socket.as_raw_fd(),
            Self::Udp(socket) => socket.as_raw_fd(),
            Self::Relay(target) => target.tx.as_raw_fd(),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum Frame {
    Welcome,
    Request,
    LogDeadline(LogDeadline),
    Listener,
    End,
    Activated,
    Lock,
    Commit,
    Committed,
    Busy,
    UdpUnsupported,
    // Each nonblocking UDP socket is followed by its private relay rights.
    // The address comes from getsockname, never from the sender's payload.
    Datagram {
        module: String,
        queue: usize,
        queues: usize,
    },
    Route {
        label: u64,
        index: u32,
    },
}

impl Packet for Frame {
    fn encode(&self) -> io::Result<Vec<u8>> {
        let kind = match self {
            Self::Welcome => 0,
            Self::Request => 1,
            Self::LogDeadline(_) => 13,
            Self::Listener => 2,
            Self::End => 3,
            Self::Activated => 4,
            Self::Lock => 5,
            Self::Commit => 6,
            Self::Committed => 7,
            Self::Busy => 8,
            Self::UdpUnsupported => 9,
            // Preserve the original single-socket wire format. An older
            // successor must reject a multi-queue group before activation.
            Self::Datagram { queues: 1, .. } => 10,
            Self::Datagram { .. } => 12,
            Self::Route { .. } => 11,
        };
        let mut bytes = vec![b'M', b'U', 1, kind];
        match self {
            Self::LogDeadline(value) => serde_json::to_writer(&mut bytes, value)?,
            Self::Datagram {
                module,
                queue,
                queues,
            } => {
                if *queue >= *queues || *queues > crate::module::QuicReceiveQueues::MAX {
                    return Err(io::ErrorKind::InvalidInput.into());
                }
                if *queues > 1 {
                    bytes.extend_from_slice(&[*queue as u8, (*queues - 1) as u8]);
                }
                bytes.extend_from_slice(module.as_bytes());
            }
            Self::Route { label, index } => {
                bytes.extend_from_slice(&label.to_be_bytes());
                bytes.extend_from_slice(&index.to_be_bytes());
            }
            _ => (),
        }
        Ok(bytes)
    }

    fn decode(bytes: &[u8]) -> io::Result<Self> {
        let [b'M', b'U', 1, kind, body @ ..] = bytes else {
            return Err(io::ErrorKind::InvalidData.into());
        };
        Ok(match (kind, body) {
            (0, []) => Self::Welcome,
            (1, []) => Self::Request,
            (13, body) if body.len() <= 1024 => Self::LogDeadline(
                serde_json::from_slice(body).map_err(|_| io::ErrorKind::InvalidData)?,
            ),
            (2, []) => Self::Listener,
            (3, []) => Self::End,
            (4, []) => Self::Activated,
            (5, []) => Self::Lock,
            (6, []) => Self::Commit,
            (7, []) => Self::Committed,
            (8, []) => Self::Busy,
            (9, []) => Self::UdpUnsupported,
            (10, bytes) if !bytes.is_empty() => Self::Datagram {
                module: std::str::from_utf8(bytes)
                    .map_err(|_| io::ErrorKind::InvalidData)?
                    .to_owned(),
                queue: 0,
                queues: 1,
            },
            #[cfg(target_os = "linux")]
            (12, [queue, last, bytes @ ..]) if *last != 0 && queue <= last && !bytes.is_empty() => {
                Self::Datagram {
                    module: std::str::from_utf8(bytes)
                        .map_err(|_| io::ErrorKind::InvalidData)?
                        .to_owned(),
                    queue: usize::from(*queue),
                    queues: usize::from(*last) + 1,
                }
            }
            (11, bytes) if bytes.len() == 12 => Self::Route {
                label: u64::from_be_bytes(bytes[..8].try_into().unwrap()),
                index: u32::from_be_bytes(bytes[8..].try_into().unwrap()),
            },
            _ => return Err(io::ErrorKind::InvalidData.into()),
        })
    }

    fn descriptor_count(&self) -> usize {
        usize::from(matches!(
            self,
            Self::Listener | Self::Lock | Self::Datagram { .. } | Self::Route { .. }
        ))
    }
}

#[cfg(target_os = "linux")]
fn address(file: &File, pid: i32) -> io::Result<SockAddr> {
    let meta = file.metadata()?;
    // Linux abstract namespace. No on-disk socket to unlink or replace.
    SockAddr::unix(format!(
        "\0maia-upgrade-v1/{pid}/{}/{}",
        meta.dev(),
        meta.ino()
    ))
}

#[cfg(target_os = "linux")]
fn socket() -> io::Result<Socket> {
    Socket::new(Domain::UNIX, Type::SEQPACKET.nonblocking(), None)
}

#[cfg(target_os = "linux")]
fn peer_pid(socket: &Socket) -> Result<i32> {
    let mut cred = libc::ucred {
        pid: 0,
        uid: 0,
        gid: 0,
    };
    let mut len = size_of_val(&cred) as libc::socklen_t;
    // SAFETY: both outputs are writable and the socket is live for the call.
    if unsafe {
        libc::getsockopt(
            socket.as_raw_fd(),
            libc::SOL_SOCKET,
            libc::SO_PEERCRED,
            std::ptr::addr_of_mut!(cred).cast(),
            &mut len,
        )
    } != 0
    {
        return Err(io::Error::last_os_error().into());
    }
    if len as usize != size_of_val(&cred)
        || cred.pid <= 1
        || cred.pid == std::process::id() as i32
        || cred.uid != unsafe { libc::geteuid() }
    {
        return Err("upgrade peer must be another process with the same effective UID".into());
    }
    Ok(cred.pid)
}

#[cfg(target_os = "linux")]
fn same_file(a: &File, b: &File) -> Result<()> {
    let (a, b) = (a.metadata()?, b.metadata()?);
    if (a.dev(), a.ino()) != (b.dev(), b.ino()) {
        return Err("binary upgrade requires the same PID file".into());
    }
    Ok(())
}

pub(super) struct Endpoint {
    #[cfg(target_os = "linux")]
    pub(super) listener: Socket,
    #[cfg(windows)]
    listener: Rc<Channel>,
    pub(super) source: Option<Source>,
    offer: Option<Offer>,
    pub(super) routes: udp::Routes,
}

impl Endpoint {
    #[cfg(target_os = "linux")]
    pub(super) fn prepare(poller: &Poller, pid: &PidFile, from: Option<&Path>) -> Result<Self> {
        let listener = socket()?;
        listener.bind(&address(&pid.file, std::process::id() as i32)?)?;
        listener.listen(4)?;
        poller.add(listener.as_raw_fd(), LISTEN)?;
        let source = if let Some(path) = from {
            let (file, old_pid) = running_master(path)?;
            same_file(&file, &pid.file)?;
            let socket = socket()?;
            socket.connect(&address(&file, old_pid)?).map_err(|e| {
                format!("cannot connect to upgrade endpoint of master {old_pid}: {e}")
            })?;
            if peer_pid(&socket)? != old_pid {
                return Err("upgrade peer does not match the running master".into());
            }
            poller.add(socket.as_raw_fd(), SESSION)?;
            Some(Source {
                channel: Channel::from_owned(socket.into()),
                predecessor: Predecessor::new(old_pid),
                old_pid,
                requested_lock: false,
            })
        } else {
            pid.publish()?;
            None
        };
        Ok(Self {
            listener,
            source,
            offer: None,
            routes: udp::Routes::default(),
        })
    }

    // The forked worker never drops its inherited Master. Drop these
    // references explicitly, so only the relays selected by its handoff
    // remain live. Their last Arc can close the fd when an ancestor exits.
    #[cfg(target_os = "linux")]
    pub(super) fn discard_in_worker(&mut self) {
        self.source = None;
        self.offer = None;
        self.routes = udp::Routes::default();
    }

    pub(super) fn busy(&self) -> bool {
        self.offer.is_some() || self.source.is_some()
    }
}

#[derive(Default)]
pub(super) struct Inherited {
    pub(super) logs: BTreeMap<crate::logging::archive::FileId, LogDeadline>,
    pub(super) tcp: BTreeMap<SocketAddr, TcpListener>,
    pub(super) udp: UdpGroups,
    pub(super) routes: udp::Routes,
}

pub(super) struct Source {
    channel: Channel,
    pub(super) predecessor: Predecessor,
    old_pid: i32,
    requested_lock: bool,
}

// Linux drops flow information and redundant unicast scope IDs on bind.
// Match the kernel endpoint but store the exact address from the new plan.
// In particular never collapse two different link-local interfaces.
fn listener_key(mut address: SocketAddr) -> SocketAddr {
    if let SocketAddr::V6(v6) = &mut address {
        v6.set_flowinfo(0);
        if !v6.ip().is_unicast_link_local() && !v6.ip().is_multicast() {
            v6.set_scope_id(0);
        }
    }
    address
}

#[cfg(target_os = "linux")]
fn watch(fd: RawFd) -> libc::pollfd {
    libc::pollfd {
        fd,
        events: libc::POLLIN,
        revents: 0,
    }
}

#[cfg(target_os = "linux")]
fn wait_readable(fds: &mut [libc::pollfd], deadline: Instant) -> io::Result<()> {
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "binary upgrade timed out",
            ));
        }
        let ms = remaining
            .as_nanos()
            .div_ceil(1_000_000)
            .min(i32::MAX as u128);
        // SAFETY: the slice stays writable for the bounded poll.
        let ready = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as _, ms as i32) };
        if ready > 0 {
            return Ok(());
        }
        if ready < 0 {
            let error = io::Error::last_os_error();
            if error.kind() != io::ErrorKind::Interrupted {
                return Err(error);
            }
        }
    }
}

impl Source {
    // Only the starting process waits. A queued batch must not bypass the
    // aggregate transfer deadline or a pending cancellation.
    #[cfg(target_os = "linux")]
    fn receive(&self, deadline: Instant, signals: &Signals) -> Result<Received<Frame>> {
        let mut fds = [watch(self.channel.as_raw_fd()), watch(signals.as_raw_fd())];
        loop {
            wait_readable(&mut fds, deadline)?;
            if fds[1].revents != 0
                && signals
                    .drain()?
                    .into_iter()
                    .any(|s| matches!(s, libc::SIGQUIT | libc::SIGTERM | libc::SIGINT))
            {
                return Err("binary upgrade cancelled during listener transfer".into());
            }
            if let Some(packet) = self.channel.recv()? {
                if Instant::now() >= deadline {
                    return Err("binary upgrade timed out during listener transfer".into());
                }
                return Ok(packet);
            }
        }
    }

    // After Activated, a worker can only report failure or close its channel.
    // Monitor every candidate until the serving master publishes its decision.
    #[cfg(target_os = "linux")]
    fn confirm(&self, master: &Master, deadline: Instant) -> Result<()> {
        let mut fds = vec![watch(self.channel.as_raw_fd())];
        fds.extend(
            master
                .children
                .values()
                .map(|c| watch(c.channel.as_raw_fd())),
        );
        let cancellation = loop {
            if let Err(error) = wait_readable(&mut fds, deadline) {
                break error;
            }
            if fds[1..].iter().any(|worker| worker.revents != 0) {
                break io::Error::other("candidate worker lost during binary upgrade");
            }
            if let Some(packet) = self.channel.recv()? {
                return match packet.message {
                    Frame::Committed => Ok(()),
                    _ => Err("running master did not commit binary upgrade".into()),
                };
            }
        };
        // Close admission before the last read. An already queued Committed
        // wins the race. Otherwise the send fails and the old master rolls back.
        // SAFETY: the channel owns this descriptor throughout shutdown.
        unsafe { libc::shutdown(self.channel.as_raw_fd(), libc::SHUT_RD) };
        if matches!(self.channel.recv::<Frame>(), Ok(Some(packet)) if packet.message == Frame::Committed)
        {
            return Ok(());
        }
        Err(cancellation.into())
    }

    pub(super) fn receive_listeners(
        &self,
        bindings: &Bindings,
        timeout_ms: u64,
        signals: &Signals,
    ) -> Result<Inherited> {
        let mut expected: BTreeMap<_, _> = bindings
            .tcp
            .iter()
            .map(|b| (listener_key(b.address), b.address))
            .collect();
        let mut expected_udp: BTreeMap<_, _> = bindings
            .udp
            .values()
            .flatten()
            .map(|b| (listener_key(b.binding.address), (b, None)))
            .collect();
        let mut listeners = Inherited::default();
        let mut current_udp = None;
        #[cfg(target_os = "linux")]
        let mut udp_sockets = std::collections::BTreeSet::new();
        let mut senders = BTreeMap::new();
        let deadline = Instant::now() + Duration::from_millis(timeout_ms);
        match self.receive(deadline, signals)?.message {
            Frame::Busy => return Err("running master is busy or stopping".into()),
            Frame::UdpUnsupported => {
                return Err("running master cannot transfer UDP/QUIC listeners".into());
            }
            Frame::Welcome => (),
            _ => return Err("invalid binary upgrade greeting".into()),
        }
        self.channel.send(&Frame::Request, None)?;
        loop {
            let packet = self.receive(deadline, signals)?;
            match packet.message {
                Frame::End if !expected.is_empty() => {
                    return Err("missing TCP listener for binary upgrade".into());
                }
                Frame::End if !expected_udp.is_empty() || !listeners.routes.complete() => {
                    return Err("missing UDP listener or QUIC route for binary upgrade".into());
                }
                Frame::End => return Ok(listeners),
                Frame::LogDeadline(value) if listeners.tcp.is_empty() && current_udp.is_none() => {
                    // One bounded output collection per level.
                    if listeners.logs.len() >= 5 * crate::ipc::MAX_COLLECTION_ITEMS
                        || listeners.logs.insert(value.id, value).is_some()
                    {
                        return Err("invalid log deadline list during binary upgrade".into());
                    }
                }
                Frame::Listener if current_udp.is_none() => {
                    #[cfg(target_os = "linux")]
                    let socket = Socket::from(packet.fd.unwrap());
                    #[cfg(windows)]
                    let socket = windows::import_listener(packet.fd, true)?;
                    #[cfg(target_os = "linux")]
                    if !socket.is_listener()? || !socket.nonblocking()? {
                        return Err("invalid TCP listener for binary upgrade".into());
                    }
                    if socket.protocol()? != Some(Protocol::TCP) {
                        return Err("invalid TCP listener for binary upgrade".into());
                    }
                    let listener = TcpListener::from(socket);
                    let addr = listener.local_addr()?;
                    let requested = expected.remove(&listener_key(addr)).ok_or_else(|| {
                        format!("unexpected TCP listener {addr} for binary upgrade")
                    })?;
                    listeners.tcp.insert(requested, listener);
                }
                Frame::Datagram {
                    module,
                    queue,
                    queues,
                } => {
                    #[cfg(target_os = "linux")]
                    let socket = Socket::from(packet.fd.unwrap());
                    #[cfg(windows)]
                    let socket = windows::import_listener(packet.fd, false)?;
                    #[cfg(target_os = "linux")]
                    if !socket.nonblocking()? {
                        return Err("blocking UDP listener for binary upgrade".into());
                    }
                    if socket.r#type()? != Type::DGRAM
                        || socket.protocol()? != Some(Protocol::UDP)
                        || !matches!(socket.peer_addr(), Err(e) if e.kind() == io::ErrorKind::NotConnected)
                    {
                        return Err("invalid UDP listener for binary upgrade".into());
                    }
                    let listener = UdpSocket::from(socket);
                    let addr = listener.local_addr()?;
                    let key = listener_key(addr);
                    let (binding, width) = expected_udp.get_mut(&key)
                        .filter(|(b, _)| b.binding.module == module && (queues == 1 || b.quic))
                        .ok_or_else(|| format!("unexpected UDP listener {addr} for module {module} during binary upgrade"))?;
                    let addr = binding.binding.address;
                    let group = listeners.udp.entry(addr).or_default();
                    if group.len() != queue || *width.get_or_insert(queues) != queues {
                        return Err("inconsistent UDP queue group during binary upgrade".into());
                    }
                    #[cfg(target_os = "linux")]
                    let listener = {
                        use std::os::fd::OwnedFd;
                        let file = File::from(OwnedFd::from(listener));
                        let meta = file.metadata()?;
                        if !udp_sockets.insert((meta.dev(), meta.ino())) {
                            return Err("duplicate UDP socket during binary upgrade".into());
                        }
                        UdpSocket::from(OwnedFd::from(file))
                    };
                    group.push(listener);
                    if group.len() == queues {
                        expected_udp.remove(&key);
                    }
                    listeners.routes.start((addr, queue), module);
                    current_udp = Some((addr, queue));
                }
                Frame::Route { label, index } => {
                    let socket = current_udp.ok_or("QUIC route without UDP listener")?;
                    listeners.routes.add(
                        socket,
                        label,
                        index,
                        #[cfg(target_os = "linux")]
                        Socket::from(packet.fd.unwrap()),
                        #[cfg(windows)]
                        (
                            self.old_pid as u32,
                            packet.fd.ok_or("missing QUIC relay handle")?,
                        ),
                        &mut senders,
                    )?;
                }
                _ => return Err("invalid binary upgrade listener frame".into()),
            }
        }
    }

    #[cfg(target_os = "linux")]
    pub(super) fn commit(&mut self, master: &Master, deadline: Instant) -> Result<Option<PidFile>> {
        // Stay in the supervisor loop through lock delivery. Each turn reaps
        // children and rechecks worker health and the aggregate deadline.
        if !self.requested_lock {
            self.channel.send(&Frame::Activated, None)?;
            self.requested_lock = true;
            return Ok(None);
        }
        let Some(lock) = self.channel.recv::<Frame>()? else {
            return Ok(None);
        };
        if lock.message != Frame::Lock {
            return Err("missing upgrade PID lock".into());
        }
        let file = File::from(lock.fd.unwrap());
        same_file(&master.pid_file().file, &file)?;
        let (target, current) = running_master(&master.config.process.pid_file)?;
        same_file(&target, &file)?;
        // flock on the same open file description succeeds even though a
        // separately opened file is locked out. Never unlock during handoff.
        if current != self.old_pid
            || unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0
        {
            return Err("running master PID or lock changed during upgrade".into());
        }
        if Instant::now() >= deadline {
            return Err("binary upgrade startup timeout".into());
        }
        // After requesting publication, resolve the decision before reacting
        // to signals or timers. Bound this final round trip independently of
        // potentially long module startup timeouts.
        self.channel.send(&Frame::Commit, None)?;
        let decision = deadline.min(Instant::now() + Duration::from_secs(1));
        self.confirm(master, decision)?;
        Ok(Some(PidFile { file }))
    }
}

enum Stage {
    Request,
    Sending(usize),
    Activated,
    Releasing,
    Commit,
    Publishing,
}

struct Offer {
    #[cfg(target_os = "linux")]
    channel: Channel,
    #[cfg(windows)]
    channel: windows::Session,
    pid: i32,
    deadline: Instant,
    stage: Stage,
    logs: Vec<LogDeadline>,
    udp: udp::Snapshot,
}

impl Offer {
    fn rollback(&self, master: &mut Master) {
        if matches!(
            self.stage,
            Stage::Releasing | Stage::Commit | Stage::Publishing
        ) {
            self.udp.restore(master);
        }
    }

    fn progress(&mut self, master: &mut Master) -> Result<bool> {
        if Instant::now() >= self.deadline {
            return Err("binary upgrade timed out".into());
        }
        let released = self.udp.check(master)?;
        if matches!(self.stage, Stage::Publishing) {
            return self.publish(master);
        }
        if matches!(self.stage, Stage::Releasing) && released {
            #[cfg(target_os = "linux")]
            self.channel
                .send(&Frame::Lock, Some(master.pid_file().file.as_raw_fd()))?;
            #[cfg(windows)]
            self.channel.send_lock(master.pid_file())?;
            self.stage = Stage::Commit;
            return Ok(false);
        }
        if let Stage::Sending(ref mut index) = self.stage {
            let tcp = &master.bindings.tcp;
            // Retry the exact unsent descriptor after backpressure. The active
            // table is pinned by rejecting reload until this session ends.
            for _ in 0..128 {
                if let Some(log) = self.logs.last() {
                    match self.channel.send(&Frame::LogDeadline(*log), None) {
                        Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(false),
                        Err(e) => return Err(e.into()),
                        Ok(()) => {
                            self.logs.pop();
                            continue;
                        }
                    }
                }
                let (frame, resource) = if let Some(binding) = tcp.get(*index) {
                    (
                        Frame::Listener,
                        Some(Resource::Tcp(&master.listeners[&binding.address])),
                    )
                } else if let Some((frame, fd)) = self.udp.descriptor(master, *index - tcp.len()) {
                    (frame, Some(fd))
                } else {
                    (Frame::End, None)
                };
                #[cfg(target_os = "linux")]
                let sent = self
                    .channel
                    .send(&frame, resource.as_ref().map(AsRawFd::as_raw_fd));
                #[cfg(windows)]
                let sent = self
                    .channel
                    .send_resource(frame, resource.as_ref(), self.pid as u32);
                match sent {
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(false),
                    Err(e) => return Err(e.into()),
                    Ok(()) if resource.is_none() => {
                        self.stage = Stage::Activated;
                        return Ok(false);
                    }
                    Ok(()) => *index += 1,
                }
            }
            return Ok(false);
        }
        let Some(packet) = self.channel.recv::<Frame>()? else {
            return Ok(false);
        };
        match (&self.stage, packet.message) {
            (Stage::Request, Frame::Request) => {
                self.stage = Stage::Sending(0);
                self.progress(master)
            }
            (Stage::Activated, Frame::Activated) => {
                // Limit the pause in UDP reads even for configurations with
                // a very long module startup timeout.
                if !master.bindings.udp.is_empty() {
                    self.deadline = self.deadline.min(Instant::now() + Duration::from_secs(1));
                }
                self.stage = Stage::Releasing;
                self.udp.release(master);
                self.progress(master)
            }
            (Stage::Commit, Frame::Commit) => {
                self.stage = Stage::Publishing;
                self.publish(master)
            }
            _ => Err("unexpected binary upgrade frame".into()),
        }
    }

    fn publish(&self, master: &Master) -> Result<bool> {
        let file = &master.pid_file().file;
        let (target, current) = running_master(&master.config.process.pid_file)?;
        same_file(&target, file)?;
        if current != std::process::id() as i32 {
            return Err("PID changed during binary upgrade".into());
        }
        #[cfg(windows)]
        {
            self.channel.check_lock(&target, master.pid_file())?;
            // Keep the independent target open (and locked) through any
            // rollback. Never block the supervisor on a control process.
            if !crate::process::try_publish(&target)? {
                return Ok(false);
            }
        }
        let confirm = || {
            #[cfg(windows)]
            if master.poller.stop_pending()? {
                return Err(io::Error::other("master stopping"));
            }
            if Instant::now() >= self.deadline {
                return Err(io::ErrorKind::TimedOut.into());
            }
            #[cfg(target_os = "linux")]
            return self.channel.send(&Frame::Committed, None);
            #[cfg(windows)]
            self.channel.commit()
        };
        if Instant::now() >= self.deadline {
            return Err("binary upgrade timed out".into());
        }
        if let Err(error) = replace_pid(file, self.pid).and_then(|()| confirm()) {
            replace_pid(file, current)?;
            return Err(error.into());
        }
        Ok(true)
    }
}

fn replace_pid(file: &File, pid: i32) -> io::Result<()> {
    // One positional write: readers see a complete old or new number, even
    // across changes in digit count. SCM_RIGHTS shares the open file offset.
    let mut text = format!("{pid}\n").into_bytes();
    let len = text.len();
    let old_len = file.metadata()?.len();
    if old_len > MAX_PID_BYTES {
        return Err(io::ErrorKind::InvalidData.into());
    }
    text.resize(len.max(old_len as usize), b'\n');
    #[cfg(target_os = "linux")]
    let written = file.write_at(&text, 0)?;
    #[cfg(windows)]
    let written = file.seek_write(&text, 0)?;
    if written != text.len() {
        return Err(io::ErrorKind::WriteZero.into());
    }
    if len < text.len() {
        file.set_len(len as u64)?;
    }
    Ok(())
}

impl Master {
    pub(super) fn accept_upgrade(&mut self) {
        #[cfg(target_os = "linux")]
        let (channel, pid) = {
            let Ok((socket, _)) = self.upgrade.listener.accept() else {
                return;
            };
            let Ok(pid) = peer_pid(&socket) else { return };
            (Channel::from_owned(socket.into()), pid)
        };
        #[cfg(windows)]
        let Some((channel, pid)) = windows::Session::accept(&self.upgrade.listener) else {
            return;
        };
        let deadline =
            Instant::now() + Duration::from_millis(self.config.process.startup_timeout_ms);
        if self.stopping
            || self.active.is_none()
            || self.pending.is_some()
            || self.deferred_reload.is_some()
            || self.upgrade.busy()
        {
            let _ = channel.send(&Frame::Busy, None);
            return;
        }
        self.settle_log_deadline();
        let snapshot = self
            .logs
            .handoff(&self.logger)
            .and_then(|logs| udp::Snapshot::capture(self).map(|udp| (logs, udp)));
        let (logs, udp) = match snapshot {
            Ok(snapshot) => snapshot,
            Err(error) => {
                self.logger.report(
                    Level::Warn,
                    "master",
                    format_args!("master: upgrade rejected: {error}"),
                );
                let _ = channel.send(&Frame::Busy, None);
                return;
            }
        };
        if channel.send(&Frame::Welcome, None).is_err() {
            return;
        }
        #[cfg(target_os = "linux")]
        if let Err(error) = self.poller.add(channel.as_raw_fd(), SESSION) {
            self.logger.report(
                Level::Warn,
                "master",
                format_args!("master: upgrade rejected: {error}"),
            );
            return;
        }
        self.upgrade.offer = Some(Offer {
            channel,
            pid,
            deadline,
            stage: Stage::Request,
            logs,
            udp,
        });
    }

    pub(super) fn cancel_upgrade(&mut self) {
        self.upgrade.source = None;
        if let Some(offer) = self.upgrade.offer.take() {
            offer.rollback(self);
        }
    }

    pub(super) fn progress_upgrade(&mut self) {
        if let Some(source) = &self.upgrade.source {
            if !source.requested_lock && !matches!(source.channel.recv::<Frame>(), Ok(None)) {
                self.cancel_upgrade();
                self.abort_pending("binary upgrade cancelled by running master");
            }
            return;
        }
        let Some(mut offer) = self.upgrade.offer.take() else {
            return;
        };
        match offer.progress(self) {
            Ok(false) => self.upgrade.offer = Some(offer),
            Err(error) => {
                offer.rollback(self);
                self.logger.report(
                    Level::Warn,
                    "master",
                    format_args!("master: binary upgrade cancelled: {error}"),
                );
            }
            Ok(true) => {
                // The successor holds its lock before we close our reference.
                // An unlimited old drain must not outlive the new PID lock.
                self.pid_file.take();
                // No more forks after commit. Draining workers keep their
                // own sockets for final sends, independently of this table.
                self.udp_listeners.clear();
                self.logger.report(
                    Level::Info,
                    "master",
                    format_args!(
                        "master: binary upgrade committed pid={}, draining",
                        offer.pid
                    ),
                );
                self.stop(false);
            }
        }
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use crate::net::ListenerBinding;
    use std::sync::Arc;

    #[test]
    fn binary_upgrade_shares_one_relay_fd_per_worker_across_udp_listeners() {
        let _mask = crate::process::SignalMask::save().unwrap();
        let signals = Signals::new().unwrap();
        let (old, new) = Channel::pair().unwrap();
        let (tx, _rx) = Channel::pair().unwrap();
        let mut plan = Bindings::default();
        let assigned = plan.udp.entry(0).or_default();
        old.send(&Frame::Welcome, None).unwrap();
        for index in 0..2 {
            let listener = crate::net::bind_udp_listener("[::1]:0".parse().unwrap()).unwrap();
            let SocketAddr::V6(mut addr) = listener.local_addr().unwrap() else {
                unreachable!()
            };
            addr.set_scope_id(1);
            let module = "probe".to_string();
            assigned.push(UdpAssignment {
                binding: ListenerBinding {
                    module: module.clone(),
                    name: index.to_string(),
                    address: SocketAddr::V6(addr),
                },
                queue: 0,
                quic: true,
            });
            old.send(
                &Frame::Datagram {
                    module,
                    queue: 0,
                    queues: 1,
                },
                Some(listener.as_raw_fd()),
            )
            .unwrap();
            old.send(
                &Frame::Route {
                    label: 10 + u64::from(index),
                    index,
                },
                Some(tx.as_raw_fd()),
            )
            .unwrap();
        }
        old.send(&Frame::End, None).unwrap();
        let source = Source {
            channel: new,
            predecessor: Predecessor::new(2),
            old_pid: 2,
            requested_lock: false,
        };
        let inherited = source.receive_listeners(&plan, 1000, &signals).unwrap();
        let a = inherited.routes.for_binding(&plan.udp[&0][0]);
        let b = inherited.routes.for_binding(&plan.udp[&0][1]);
        assert_eq!(inherited.udp.len(), 2);
        assert_eq!((a[0].index, b[0].index), (0, 1));
        assert!(Arc::ptr_eq(&a[0].tx, &b[0].tx));
        assert_ne!(
            listener_key("[fe80::1%1]:443".parse().unwrap()),
            listener_key("[fe80::1%2]:443".parse().unwrap()),
        );
    }

    #[test]
    fn binary_upgrade_keeps_single_udp_wire_format_and_bounds_group_width() {
        let frame = |queue, queues| Frame::Datagram {
            module: "http".into(),
            queue,
            queues,
        };
        let old = b"MU\x01\x0ahttp";
        assert_eq!(frame(0, 1).encode().unwrap(), old);
        assert_eq!(Frame::decode(old).unwrap(), frame(0, 1));
        for queue in [0, 1, 255] {
            let message = frame(queue, 256);
            let bytes = message.encode().unwrap();
            assert_eq!(bytes[3], 12);
            assert_eq!(Frame::decode(&bytes).unwrap(), message);
            assert_eq!(message.descriptor_count(), 1);
        }
        assert!(frame(0, 257).encode().is_err());
        assert!(frame(2, 2).encode().is_err());
        assert!(Frame::decode(b"MU\x01\x0c\x02\x01http").is_err());
        assert!(Frame::decode(b"MU\x01\x0c\x00\x00http").is_err());
    }

    #[test]
    fn binary_upgrade_requires_complete_ordered_distinct_udp_queues() {
        let _mask = crate::process::SignalMask::save().unwrap();
        let signals = Signals::new().unwrap();
        let sockets = crate::net::bind_quic_group("127.0.0.1:0".parse().unwrap(), 2).unwrap();
        let address = sockets[0].local_addr().unwrap();
        let assignment = |queue| UdpAssignment {
            binding: ListenerBinding {
                module: "http".into(),
                name: "test".into(),
                address,
            },
            queue,
            quic: true,
        };
        // The successor initially plans just one queue per address.
        let mut plan = Bindings::default();
        plan.udp.insert(0, vec![assignment(0)]);
        let (tx, _rx) = Channel::pair().unwrap();
        let receive = |items: &[(usize, usize, usize)]| {
            let (old, new) = Channel::pair().unwrap();
            old.send(&Frame::Welcome, None).unwrap();
            for &(queue, queues, socket) in items {
                old.send(
                    &Frame::Datagram {
                        module: "http".into(),
                        queue,
                        queues,
                    },
                    Some(sockets[socket].as_raw_fd()),
                )
                .unwrap();
                old.send(
                    &Frame::Route {
                        label: 40 + queue as u64,
                        index: queue as u32,
                    },
                    Some(tx.as_raw_fd()),
                )
                .unwrap();
            }
            old.send(&Frame::End, None).unwrap();
            Source {
                channel: new,
                predecessor: Predecessor::new(2),
                old_pid: 2,
                requested_lock: false,
            }
            .receive_listeners(&plan, 1000, &signals)
        };
        assert!(receive(&[(0, 2, 0)]).is_err());
        assert!(receive(&[(1, 2, 1), (0, 2, 0)]).is_err());
        assert!(receive(&[(0, 3, 0), (1, 2, 1)]).is_err());
        assert!(receive(&[(0, 2, 0), (1, 2, 0)]).is_err());
        let inherited = receive(&[(0, 2, 0), (1, 2, 1)]).unwrap();
        assert_eq!(inherited.udp[&address].len(), 2);
        for queue in 0..2 {
            let targets = inherited.routes.for_binding(&assignment(queue));
            assert_eq!(targets.len(), 1);
            assert_eq!(targets[0].label, 40 + queue as u64);
            assert_eq!(targets[0].index, queue);
            let group = inherited.routes.for_listener(&assignment(queue));
            assert_eq!(group.len(), 2);
            assert_eq!(group[1 - queue].index, 1 - queue);
        }
        let mut other = assignment(0);
        other.binding.module = "other".into();
        assert!(inherited.routes.for_listener(&other).is_empty());
    }
}
