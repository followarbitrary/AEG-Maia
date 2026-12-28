//! Linux binary upgrade. Masters exchange versioned frames and private QUIC
//! relay endpoints. Each keeps its own worker ABI, mappings and peers.
//!
//! successor <- running master     Welcome / Busy      (same effective UID)
//! successor -> running master     Request
//! successor <- running master     Listener* (Datagram Route+)* End
//! successor -> running master     Activated           (all workers confirmed)
//! successor <- running master     Lock                (UDP reads revoked, same flock)
//! successor -> running master     Commit              (lock verified)
//! successor <- running master     Committed           (PID published, drain)
//!
//! The serving master never waits on its successor. A failed exchange drops the
//! session and leaves the running generation and its listener table intact.
#[path = "upgrade/udp.rs"]
mod udp;

use super::{Bindings, Channel, Level, Master, PidFile, Poller, Result, Signals};
use crate::{
    ipc::Packet,
    platform::Received,
    process::{MAX_PID_BYTES, running_master},
};
use socket2::{Domain, Protocol, SockAddr, Socket, Type};
use std::{
    collections::BTreeMap,
    fs::File,
    io,
    net::{SocketAddr, TcpListener, UdpSocket},
    os::{
        fd::{AsRawFd, RawFd},
        unix::fs::{FileExt, MetadataExt},
    },
    path::Path,
    time::{Duration, Instant},
};

// Master epoll uses 0 for signals and slot + 1 for worker controls.
pub(super) const LISTEN: u64 = u64::MAX;
pub(super) const SESSION: u64 = u64::MAX - 1;

#[derive(Debug, PartialEq, Eq)]
enum Frame {
    Welcome,
    Request,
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
    Datagram(String),
    Route { label: u64, index: u32 },
}

impl Packet for Frame {
    fn encode(&self) -> io::Result<Vec<u8>> {
        let kind = match self {
            Self::Welcome => 0,
            Self::Request => 1,
            Self::Listener => 2,
            Self::End => 3,
            Self::Activated => 4,
            Self::Lock => 5,
            Self::Commit => 6,
            Self::Committed => 7,
            Self::Busy => 8,
            Self::UdpUnsupported => 9,
            Self::Datagram(_) => 10,
            Self::Route { .. } => 11,
        };
        let mut bytes = vec![b'M', b'U', 1, kind];
        match self {
            Self::Datagram(module) => bytes.extend_from_slice(module.as_bytes()),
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
            (2, []) => Self::Listener,
            (3, []) => Self::End,
            (4, []) => Self::Activated,
            (5, []) => Self::Lock,
            (6, []) => Self::Commit,
            (7, []) => Self::Committed,
            (8, []) => Self::Busy,
            (9, []) => Self::UdpUnsupported,
            (10, bytes) if !bytes.is_empty() => Self::Datagram(
                std::str::from_utf8(bytes)
                    .map_err(|_| io::ErrorKind::InvalidData)?
                    .to_owned(),
            ),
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
            Self::Listener | Self::Lock | Self::Datagram(_) | Self::Route { .. }
        ))
    }
}

fn address(file: &File, pid: i32) -> io::Result<SockAddr> {
    let meta = file.metadata()?;
    // Linux abstract namespace. No on-disk socket to unlink or replace.
    SockAddr::unix(format!(
        "\0maia-upgrade-v1/{pid}/{}/{}",
        meta.dev(),
        meta.ino()
    ))
}

fn socket() -> io::Result<Socket> {
    Socket::new(Domain::UNIX, Type::SEQPACKET.nonblocking(), None)
}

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

fn same_file(a: &File, b: &File) -> Result<()> {
    let (a, b) = (a.metadata()?, b.metadata()?);
    if (a.dev(), a.ino()) != (b.dev(), b.ino()) {
        return Err("binary upgrade requires the same PID file".into());
    }
    Ok(())
}

pub(super) struct Endpoint {
    pub(super) listener: Socket,
    pub(super) source: Option<Source>,
    offer: Option<Offer>,
    pub(super) routes: udp::Routes,
}

impl Endpoint {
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
    pub(super) tcp: BTreeMap<SocketAddr, TcpListener>,
    pub(super) udp: BTreeMap<SocketAddr, UdpSocket>,
    pub(super) routes: udp::Routes,
}

pub(super) struct Source {
    channel: Channel,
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

fn watch(fd: RawFd) -> libc::pollfd {
    libc::pollfd {
        fd,
        events: libc::POLLIN,
        revents: 0,
    }
}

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
            .map(|b| (listener_key(b.address), b))
            .collect();
        let mut listeners = Inherited::default();
        let mut current_udp = None;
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
                Frame::Listener if current_udp.is_none() => {
                    let socket = Socket::from(packet.fd.unwrap());
                    if !socket.is_listener()?
                        || !socket.nonblocking()?
                        || socket.protocol()? != Some(Protocol::TCP)
                    {
                        return Err("invalid TCP listener for binary upgrade".into());
                    }
                    let listener = TcpListener::from(socket);
                    let addr = listener.local_addr()?;
                    let requested = expected.remove(&listener_key(addr)).ok_or_else(|| {
                        format!("unexpected TCP listener {addr} for binary upgrade")
                    })?;
                    listeners.tcp.insert(requested, listener);
                }
                Frame::Datagram(module) => {
                    let socket = Socket::from(packet.fd.unwrap());
                    if socket.r#type()? != Type::DGRAM
                        || !socket.nonblocking()?
                        || socket.protocol()? != Some(Protocol::UDP)
                        || !matches!(socket.peer_addr(), Err(e) if e.kind() == io::ErrorKind::NotConnected)
                    {
                        return Err("invalid UDP listener for binary upgrade".into());
                    }
                    let listener = UdpSocket::from(socket);
                    let addr = listener.local_addr()?;
                    let binding = expected_udp.remove(&listener_key(addr))
                        .filter(|b| b.module == module)
                        .ok_or_else(|| format!("unexpected UDP listener {addr} for module {module} during binary upgrade"))?;
                    let addr = binding.address;
                    listeners.udp.insert(addr, listener);
                    listeners.routes.start(addr, module);
                    current_udp = Some(addr);
                }
                Frame::Route { label, index } => {
                    let addr = current_udp.ok_or("QUIC route without UDP listener")?;
                    listeners.routes.add(
                        addr,
                        label,
                        index,
                        Socket::from(packet.fd.unwrap()),
                        &mut senders,
                    )?;
                }
                _ => return Err("invalid binary upgrade listener frame".into()),
            }
        }
    }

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
}

struct Offer {
    channel: Channel,
    pid: i32,
    deadline: Instant,
    stage: Stage,
    udp: udp::Snapshot,
}

impl Offer {
    fn rollback(&self, master: &mut Master) {
        if matches!(self.stage, Stage::Releasing | Stage::Commit) {
            self.udp.restore(master);
        }
    }

    fn progress(&mut self, master: &mut Master) -> Result<bool> {
        if Instant::now() >= self.deadline {
            return Err("binary upgrade timed out".into());
        }
        let released = self.udp.check(master)?;
        if matches!(self.stage, Stage::Releasing) && released {
            self.channel
                .send(&Frame::Lock, Some(master.pid_file().file.as_raw_fd()))?;
            self.stage = Stage::Commit;
            return Ok(false);
        }
        if let Stage::Sending(ref mut index) = self.stage {
            let tcp = &master.bindings.tcp;
            // Retry the exact unsent descriptor after backpressure. The active
            // table is pinned by rejecting reload until this session ends.
            for _ in 0..128 {
                let (frame, fd) = if let Some(binding) = tcp.get(*index) {
                    (
                        Frame::Listener,
                        Some(master.listeners[&binding.address].as_raw_fd()),
                    )
                } else if let Some((frame, fd)) = self.udp.descriptor(master, *index - tcp.len()) {
                    (frame, Some(fd))
                } else {
                    (Frame::End, None)
                };
                match self.channel.send(&frame, fd) {
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(false),
                    Err(e) => return Err(e.into()),
                    Ok(()) if fd.is_none() => {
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
                let file = &master.pid_file().file;
                let (target, current) = running_master(&master.config.process.pid_file)?;
                same_file(&target, file)?;
                if current != std::process::id() as i32 {
                    return Err("PID changed during binary upgrade".into());
                }
                if let Err(error) = replace_pid(file, self.pid)
                    .and_then(|()| self.channel.send(&Frame::Committed, None))
                {
                    replace_pid(file, current)?;
                    return Err(error.into());
                }
                Ok(true)
            }
            _ => Err("unexpected binary upgrade frame".into()),
        }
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
    if file.write_at(&text, 0)? != text.len() {
        return Err(io::ErrorKind::WriteZero.into());
    }
    if len < text.len() {
        file.set_len(len as u64)?;
    }
    Ok(())
}

impl Master {
    pub(super) fn accept_upgrade(&mut self) {
        let Ok((socket, _)) = self.upgrade.listener.accept() else {
            return;
        };
        let Ok(pid) = peer_pid(&socket) else { return };
        let channel = Channel::from_owned(socket.into());
        if self.stopping
            || self.active.is_none()
            || self.pending.is_some()
            || self.deferred_reload.is_some()
            || self.upgrade.busy()
        {
            let _ = channel.send(&Frame::Busy, None);
            return;
        }
        let udp = match udp::Snapshot::capture(self) {
            Ok(udp) => udp,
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
            deadline: Instant::now()
                + Duration::from_millis(self.config.process.startup_timeout_ms),
            stage: Stage::Request,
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
                // Closing just our reference preserves the successor's flock.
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

#[cfg(test)]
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
            assigned.push(ListenerBinding {
                module: module.clone(),
                name: index.to_string(),
                address: SocketAddr::V6(addr),
            });
            old.send(&Frame::Datagram(module), Some(listener.as_raw_fd()))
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
}
