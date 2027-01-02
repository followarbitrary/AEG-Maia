//! A local, single-instance message pipe serializes upgrade attempts. The
//! server holds the original sockets and relay handles throughout the offer.
//! Workers are never joined to the other master's job or control namespace.
use super::{Channel, Endpoint, Frame, Master, Packet, PidFile, Poller, Resource, Result, Source};
use crate::{
    platform::windows::{
        FileId, Namespace, duplicate, duplicate_handle, file_id, import, owned, wide,
    },
    process::{Control, running_master},
};
use socket2::{Socket, Type};
use std::{
    fs::File,
    io,
    os::windows::io::{AsRawHandle, AsRawSocket, OwnedHandle},
    path::Path,
    ptr::{null, null_mut},
    rc::Rc,
    sync::atomic::{AtomicI64, AtomicU32, Ordering},
    time::{Duration, Instant},
};
use windows_sys::Win32::{
    Foundation::*,
    Networking::WinSock::{
        SO_ACCEPTCONN, SOL_SOCKET, WSAGetLastError, WSAPROTOCOL_INFOW, getsockopt,
    },
    Security::{
        GetTokenInformation, TOKEN_QUERY, TOKEN_STATISTICS, TokenSessionId, TokenStatistics,
    },
    System::{
        Memory::*,
        Performance::{QueryPerformanceCounter, QueryPerformanceFrequency},
        Threading::*,
    },
};

pub(super) fn same_file(a: &File, b: &File) -> Result<()> {
    if file_id(a)? != file_id(b)? {
        return Err("binary upgrade requires the same PID file".into());
    }
    Ok(())
}

fn address(id: FileId, pid: u32) -> String {
    format!("upgrade-v1-{pid}-{}-{}-{}", id.0, id.1, id.2)
}

// Compare the token's logon LUID as well as its Windows session. A readable
// PID file and a connection to a predictable pipe do not authorize a transfer.
pub(in crate::process::master) fn identity(process: HANDLE) -> io::Result<(u32, i32, u32)> {
    let mut token = null_mut();
    let mut stats = TOKEN_STATISTICS::default();
    let mut session = 0u32;
    let mut len = 0;
    // SAFETY: both queries have fixed-size, correctly aligned outputs. Keep
    // the query-only token open until both have completed.
    unsafe {
        if OpenProcessToken(process, TOKEN_QUERY, &mut token) == 0 {
            return Err(io::Error::last_os_error());
        }
        let token = owned(token)?;
        if GetTokenInformation(
            token.as_raw_handle(),
            TokenStatistics,
            std::ptr::from_mut(&mut stats).cast(),
            size_of_val(&stats) as u32,
            &mut len,
        ) == 0
            || GetTokenInformation(
                token.as_raw_handle(),
                TokenSessionId,
                std::ptr::from_mut(&mut session).cast(),
                size_of_val(&session) as u32,
                &mut len,
            ) == 0
        {
            return Err(io::Error::last_os_error());
        }
    }
    Ok((
        stats.AuthenticationId.LowPart,
        stats.AuthenticationId.HighPart,
        session,
    ))
}

pub(in crate::process::master) struct Peer(OwnedHandle);

impl Peer {
    fn open(pid: u32) -> io::Result<Self> {
        if pid <= 1 || pid > i32::MAX as u32 || pid == std::process::id() {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        // SAFETY: no inheritance. Pin the process for the entire exchange,
        // including all target-specific Winsock duplication calls.
        let peer = unsafe {
            let access =
                PROCESS_QUERY_LIMITED_INFORMATION | PROCESS_DUP_HANDLE | PROCESS_SYNCHRONIZE;
            let process = owned(OpenProcess(access, 0, pid))?;
            if identity(process.as_raw_handle())? != identity(GetCurrentProcess())? {
                return Err(io::ErrorKind::PermissionDenied.into());
            }
            Self(process)
        };
        peer.check()?;
        Ok(peer)
    }

    pub(in crate::process::master) fn is_alive(&self) -> bool {
        // Keep the authenticated handle across commit so PID reuse does not
        // make an unrelated process look like the draining master.
        // SAFETY: this process handle remains live during the zero-time wait.
        unsafe { WaitForSingleObject(self.0.as_raw_handle(), 0) == WAIT_TIMEOUT }
    }

    fn check(&self) -> io::Result<()> {
        if !self.is_alive() {
            return Err(io::ErrorKind::BrokenPipe.into());
        }
        Ok(())
    }
}

impl Endpoint {
    pub(in crate::process::master) fn prepare(
        _: &Poller,
        pid: &PidFile,
        from: Option<&Path>,
    ) -> Result<Self> {
        let listener = Rc::new(Channel::listen(&address(pid.id, std::process::id()))?);
        let source = if let Some(path) = from {
            let (file, old_pid) = running_master(path)?;
            same_file(&file, &pid.file)?;
            let peer = Peer::open(old_pid as u32)?;
            let name = address(pid.id, old_pid as u32);
            // A rejected client may exit a turn before the serving master
            // observes EOF and recycles its single pipe instance.
            let until = Instant::now() + Duration::from_millis(50);
            let channel = loop {
                match Channel::connect(&name, old_pid as u32) {
                    Ok(channel) => break channel,
                    Err(e) if e.raw_os_error() == Some(ERROR_PIPE_BUSY as i32) => {
                        if Instant::now() >= until {
                            return Err("running master is busy or stopping".into());
                        }
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    Err(e) => {
                        return Err(format!(
                            "cannot connect to upgrade endpoint of master {old_pid}: {e}"
                        )
                        .into());
                    }
                }
            };
            Some(Source {
                channel,
                predecessor: peer,
                old_pid,
                requested_lock: false,
            })
        } else {
            pid.publish()?;
            None
        };
        Ok(Self {
            listener,
            refusal: None,
            source,
            offer: None,
            routes: Default::default(),
        })
    }

    pub(super) fn refuse(&mut self, session: Session, reason: Frame) {
        // Session::drop disconnects the pipe and discards unread messages.
        // Keep only this pipe alive until the client closes it or times out.
        // There is no offer, so reload and normal service can still proceed.
        if session.send(&reason, None).is_ok() {
            self.refusal = Some((session, Instant::now() + Duration::from_secs(1)));
        }
    }

    pub(super) fn accept_session(&mut self) -> Option<(Session, i32)> {
        if self
            .refusal
            .as_ref()
            .is_some_and(|(session, deadline)| Instant::now() < *deadline && session.is_idle())
        {
            return None;
        }
        self.refusal = None;
        Session::accept(&self.listener)
    }
}

// Ordinary control messages are the common MU frames. Resource messages wrap
// exactly one such frame and its target-specific record in a single pipe write.
pub(super) struct Transfer {
    pub(super) message: Frame,
    pub(super) fd: Option<Vec<u8>>,
}

const WORD: usize = size_of::<usize>();
const TOKEN_BYTES: usize = 32;

impl Packet for Transfer {
    fn encode(&self) -> io::Result<Vec<u8>> {
        let frame = self.message.encode()?;
        let Some(record) = &self.fd else {
            return Ok(frame);
        };
        let mut bytes = b"MW\x01".to_vec();
        bytes.extend_from_slice(&(frame.len() as u32).to_le_bytes());
        bytes.extend(frame);
        bytes.extend(record);
        Ok(bytes)
    }

    fn decode(bytes: &[u8]) -> io::Result<Self> {
        let (frame, fd) = if let [b'M', b'W', 1, a, b, c, d, body @ ..] = bytes {
            let len = u32::from_le_bytes([*a, *b, *c, *d]) as usize;
            let (frame, record) = body
                .split_at_checked(len)
                .ok_or(io::ErrorKind::InvalidData)?;
            (frame, Some(record.to_vec()))
        } else {
            (bytes, None)
        };
        let message = Frame::decode(frame)?;
        let expected = match message {
            Frame::Listener | Frame::Datagram { .. } | Frame::Plain(_) => {
                Some(size_of::<WSAPROTOCOL_INFOW>())
            }
            Frame::Managed(_) if message.descriptor_count() == 1 => {
                Some(size_of::<WSAPROTOCOL_INFOW>())
            }
            Frame::Route { .. } => Some(WORD),
            Frame::Lock => Some(WORD + 4 + TOKEN_BYTES),
            _ => None,
        };
        if fd.as_ref().map(Vec::len) != expected {
            return Err(io::ErrorKind::InvalidData.into());
        }
        Ok(Self { message, fd })
    }

    fn descriptor_count(&self) -> usize {
        0
    }
}

pub(super) fn import_listener(record: Option<Vec<u8>>, tcp: bool) -> Result<Socket> {
    let socket = Socket::from(import(&record.ok_or("missing Winsock record")?)?);
    if tcp {
        let mut listening = 0i32;
        let mut len = size_of_val(&listening) as i32;
        // SAFETY: Winsock fills a single integer on a live socket.
        unsafe {
            if getsockopt(
                socket.as_raw_socket() as _,
                SOL_SOCKET,
                SO_ACCEPTCONN,
                std::ptr::from_mut(&mut listening).cast(),
                &mut len,
            ) != 0
            {
                return Err(io::Error::from_raw_os_error(WSAGetLastError()).into());
            }
        }
        if listening == 0 || socket.r#type()? != Type::STREAM {
            return Err("invalid TCP listener for binary upgrade".into());
        }
    }
    // Winsock has no nonblocking-mode query. Both masters require FIONBIO.
    socket.set_nonblocking(true)?;
    Ok(socket)
}

// The last pipe write is not a durable acknowledgement: DisconnectNamedPipe
// can discard unread data. Arbitrate commit versus cancellation with a single
// shared word. Both sides keep their views until they have observed a decision.
const PENDING: u32 = 0;
const COMMITTED: u32 = 1;
const CANCELLED: u32 = 2;

#[repr(C)]
struct SharedDecision {
    state: AtomicU32,
    // QPC ticks use the same monotonic clock in both processes. The serving
    // side enforces the candidate's timeout even if the candidate is paused.
    expires: AtomicI64,
}

fn counter() -> io::Result<i64> {
    let mut now = 0;
    // SAFETY: writable counter output for this call.
    if unsafe { QueryPerformanceCounter(&mut now) } == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(now)
}

struct Decision {
    token: String,
    _section: OwnedHandle,
    view: MEMORY_MAPPED_VIEW_ADDRESS,
}

impl Decision {
    fn create() -> io::Result<Self> {
        // Unlike the PID writer, this section lives only for one attempt.
        // A delayed client must never import a recycled section handle.
        let token = Namespace::new()?.0;
        let name = wide(&format!(r"Local\maia-upgrade-{token}"));
        // SAFETY: the name is terminated. Reject existing objects so the new
        // page-file section always starts at PENDING.
        let handle = unsafe {
            SetLastError(0);
            let handle = owned(CreateFileMappingW(
                INVALID_HANDLE_VALUE,
                null(),
                PAGE_READWRITE,
                0,
                size_of::<SharedDecision>() as u32,
                name.as_ptr(),
            ))?;
            if GetLastError() == ERROR_ALREADY_EXISTS {
                return Err(io::ErrorKind::AlreadyExists.into());
            }
            handle
        };
        Self::map(token, handle)
    }

    fn open(token: &[u8]) -> io::Result<Self> {
        if token.len() != TOKEN_BYTES || !token.iter().all(u8::is_ascii_hexdigit) {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let token = std::str::from_utf8(token).unwrap();
        let name = wide(&format!(r"Local\maia-upgrade-{token}"));
        // SAFETY: the name is terminated and was received over the PID-checked pipe.
        let section = unsafe { owned(OpenFileMappingW(FILE_MAP_WRITE, 0, name.as_ptr()))? };
        Self::map(token.to_owned(), section)
    }

    fn map(token: String, section: OwnedHandle) -> io::Result<Self> {
        // SAFETY: request a writable, page-aligned mapping of the entire record.
        let view = unsafe {
            MapViewOfFile(
                section.as_raw_handle(),
                FILE_MAP_WRITE,
                0,
                0,
                size_of::<SharedDecision>(),
            )
        };
        if view.Value.is_null() {
            return Err(io::Error::last_os_error());
        }
        Ok(Self {
            token,
            _section: section,
            view,
        })
    }

    fn shared(&self) -> &SharedDecision {
        // SAFETY: the mapping lives as long as self. Both processes use only
        // aligned atomic accesses to the zero-initialized fields.
        unsafe { &*self.view.Value.cast::<SharedDecision>() }
    }

    fn state(&self) -> u32 {
        self.shared().state.load(Ordering::Acquire)
    }

    fn arm(&self, deadline: Instant) -> io::Result<()> {
        let mut hz = 0;
        // SAFETY: writable frequency output for this call.
        if unsafe { QueryPerformanceFrequency(&mut hz) } == 0 || hz <= 0 {
            return Err(io::Error::last_os_error());
        }
        let now = counter()?;
        // Sample Instant second so preemption can only shorten the budget.
        let remaining = deadline.saturating_duration_since(Instant::now());
        let ticks = remaining.as_nanos() * hz as u128 / 1_000_000_000;
        if ticks == 0 {
            return Err(io::ErrorKind::TimedOut.into());
        }
        // The caller limits remaining to one second.
        let expires = now
            .checked_add(ticks as i64)
            .ok_or(io::ErrorKind::InvalidData)?;
        self.shared().expires.store(expires, Ordering::Release);
        Ok(())
    }

    fn check_deadline(&self) -> io::Result<()> {
        if self.shared().expires.load(Ordering::Acquire) <= counter()? {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "binary upgrade timed out",
            ));
        }
        Ok(())
    }

    fn decide(&self, choice: u32) -> bool {
        self.shared()
            .state
            .compare_exchange(PENDING, choice, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }
}

impl Drop for Decision {
    fn drop(&mut self) {
        // SAFETY: this is the only owner of the mapped view in this process.
        unsafe { UnmapViewOfFile(self.view) };
    }
}

pub(super) struct Session {
    channel: Rc<Channel>,
    peer: Peer,
    pending: Option<Transfer>,
    decision: Decision,
}

impl std::ops::Deref for Session {
    type Target = Channel;
    fn deref(&self) -> &Channel {
        &self.channel
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        self.decision.decide(CANCELLED);
        self.channel.disconnect();
    }
}

impl Session {
    pub(super) fn accept(channel: &Rc<Channel>) -> Option<(Self, i32)> {
        match channel.accept_client(|pid| Ok((pid, Peer::open(pid)?, Decision::create()?))) {
            Ok(Some((pid, peer, decision))) => Some((
                Self {
                    channel: channel.clone(),
                    peer,
                    decision,
                    pending: None,
                },
                pid as i32,
            )),
            Ok(None) => None,
            Err(_) => {
                channel.disconnect();
                None
            }
        }
    }

    pub(super) fn send_resource(
        &mut self,
        frame: Frame,
        resource: Option<&Resource<'_>>,
        pid: u32,
    ) -> io::Result<()> {
        let Some(resource) = resource else {
            return self.send(&frame, None);
        };
        // Duplicate exactly once per socket. Backpressure retries the original
        // record, never another WSADuplicateSocket for the same transfer.
        let packet = match &self.pending {
            Some(packet) => packet,
            None => {
                let bytes = match resource {
                    Resource::Tcp(s) => duplicate(*s, pid)?,
                    Resource::Udp(s) => duplicate(*s, pid)?,
                    Resource::Relay(t) => t.tx.handle().to_le_bytes().to_vec(),
                };
                self.pending.insert(Transfer {
                    message: frame,
                    fd: Some(bytes),
                })
            }
        };
        self.channel.send(packet, None)?;
        self.pending = None;
        Ok(())
    }

    pub(super) fn send_lock(&self, pid: &PidFile) -> io::Result<()> {
        let mut record = (pid.file.as_raw_handle() as usize).to_le_bytes().to_vec();
        record.extend_from_slice(&(1 - pid.slot).to_le_bytes());
        record.extend_from_slice(self.decision.token.as_bytes());
        self.channel.send(
            &Transfer {
                message: Frame::Lock,
                fd: Some(record),
            },
            None,
        )
    }

    pub(super) fn check_lock(&self, target: &File, pid: &PidFile) -> Result<()> {
        self.peer.check()?;
        self.decision.check_deadline()?;
        // Probe the successor's byte through a separate open. If it is free,
        // the candidate never took the lock or already abandoned the exchange.
        if self.decision.state() != PENDING || crate::process::try_lock(target, Some(1 - pid.slot))?
        {
            return Err("candidate did not retain its PID lock".into());
        }
        Ok(())
    }

    pub(super) fn commit(&self) -> io::Result<()> {
        self.peer.check()?;
        self.decision.check_deadline()?;
        if !self.decision.decide(COMMITTED) {
            return Err(io::ErrorKind::ConnectionAborted.into());
        }
        Ok(())
    }
}

impl Source {
    pub(super) fn receive(&self, deadline: Instant, poller: &Poller) -> Result<Transfer> {
        loop {
            if matches!(poller.wait(0)?, Some(Control::Stop)) {
                return Err("binary upgrade cancelled during listener transfer".into());
            }
            if Instant::now() >= deadline {
                return Err("binary upgrade timed out during listener transfer".into());
            }
            match self.channel.recv::<Transfer>() {
                // The server may stop or expire a stalled greeting.
                Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
                    return Err(
                        "running master is busy, stopping, or cancelled binary upgrade".into(),
                    );
                }
                Err(e) => return Err(e.into()),
                Ok(Some(packet)) => {
                    if Instant::now() >= deadline {
                        return Err("binary upgrade timed out during listener transfer".into());
                    }
                    return Ok(packet.message);
                }
                Ok(None) => {}
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    pub(in crate::process::master) fn commit(
        &mut self,
        master: &Master,
        deadline: Instant,
    ) -> Result<Option<PidFile>> {
        if !self.requested_lock {
            self.channel.send(&Frame::Activated, None)?;
            self.requested_lock = true;
            return Ok(None);
        }
        let Some(packet) = self.channel.recv::<Transfer>()? else {
            return Ok(None);
        };
        let Transfer {
            message: Frame::Lock,
            fd: Some(record),
        } = packet.message
        else {
            return Err("missing upgrade PID lock".into());
        };
        // Transfer::decode validated the exact record size for this platform.
        let decision = Decision::open(&record[WORD + 4..])?;
        let handle = usize::from_le_bytes(record[..WORD].try_into().unwrap());
        let writer = File::from(duplicate_handle(&self.predecessor.0, handle)?);
        let slot = u32::from_le_bytes(record[WORD..WORD + 4].try_into().unwrap());
        let (target, current) = running_master(&master.config.process.pid_file)?;
        same_file(&master.pid_file().file, &writer)?;
        if current != self.old_pid || decision.state() != PENDING {
            return Err("running master PID or lock changed during upgrade".into());
        }
        let locked = PidFile::locked(writer, target, slot)?;
        if master.poller.stop_pending()? {
            return Err("binary upgrade cancelled before commit".into());
        }
        let deadline = deadline.min(Instant::now() + Duration::from_secs(1));
        decision.arm(deadline)?;
        self.channel.send(&Frame::Commit, None)?;
        // From here cancellation must win the shared decision before we can
        // drop the PID lock. A stop losing the race remains pending.
        loop {
            match decision.state() {
                COMMITTED => return Ok(Some(locked)),
                PENDING => {}
                _ => return Err("running master did not commit binary upgrade".into()),
            }
            let error = if !matches!(master.poller.stop_pending(), Ok(false)) {
                "binary upgrade cancelled during commit"
            } else if Instant::now() >= deadline {
                "binary upgrade timed out"
            } else if self.predecessor.check().is_err() {
                "running master lost during binary upgrade"
            } else if master
                .children
                .values()
                .any(|child| !child.channel.is_idle())
            {
                "candidate worker lost during binary upgrade"
            } else {
                std::thread::sleep(Duration::from_millis(1));
                continue;
            };
            if decision.decide(CANCELLED) {
                return Err(error.into());
            }
            // Publication won the race, or the serving master cancelled first.
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn managed_udp_retries_the_same_winsock_record_on_a_full_pipe() {
        use crate::ipc::{ControlMessage, FailureFrame, HEADER_SIZE, MAX_FRAME_SIZE};
        use std::net::UdpSocket;

        let pid = std::process::id();
        let name = Namespace::new().unwrap().0;
        let channel = Rc::new(Channel::listen(&name).unwrap());
        let client = Channel::connect(&name, pid).unwrap();
        assert_eq!(channel.accept_client(Ok).unwrap(), Some(pid));
        // SAFETY: keep a private non-inherited handle to the test process.
        let peer = unsafe { owned(OpenProcess(PROCESS_SYNCHRONIZE, 0, pid)).unwrap() };
        let mut session = Session {
            channel,
            peer: Peer(peer),
            pending: None,
            decision: Decision::create().unwrap(),
        };
        let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
        let backend = UdpSocket::bind("127.0.0.1:0").unwrap();
        let addr = backend.local_addr().unwrap();
        socket.connect(addr).unwrap();
        socket.set_nonblocking(true).unwrap();
        let source = socket.local_addr().unwrap();
        let install: super::super::Change = serde_json::from_value(serde_json::json!({
            "Install": {
                "key": [addr, 7], "slot": 0, "partition": 0,
                "client": addr, "local": addr, "source": source, "backend": addr
            }
        }))
        .unwrap();
        let send = |s: &mut Session| {
            s.send_resource(
                Frame::Managed(Box::new(install.clone())),
                Some(&Resource::Udp(&socket)),
                pid,
            )
        };
        let fill = ControlMessage::Failed(FailureFrame {
            message: "x".repeat(MAX_FRAME_SIZE - HEADER_SIZE - 4),
        });
        session.send(&fill, None).unwrap();
        assert_eq!(
            send(&mut session).unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        let cached = session.pending.as_ref().unwrap().fd.clone();
        assert_eq!(
            send(&mut session).unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        assert!(client.recv::<ControlMessage>().unwrap().is_some());
        send(&mut session).unwrap();
        assert!(session.pending.is_none());
        let packet = client.recv::<Transfer>().unwrap().unwrap().message;
        assert_eq!(packet.message, Frame::Managed(Box::new(install)));
        assert_eq!(packet.fd, cached);
        assert!(Transfer::decode(&packet.message.encode().unwrap()).is_err());
        let imported = super::super::udp::import_session(packet.fd).unwrap();
        assert_eq!(imported.local_addr().unwrap(), source);
        assert_eq!(imported.peer_addr().unwrap(), addr);
        assert!(client.recv::<Transfer>().unwrap().is_none());
    }

    #[test]
    fn only_one_side_can_decide_the_handoff() {
        for (first, other) in [(COMMITTED, CANCELLED), (CANCELLED, COMMITTED)] {
            let server = Decision::create().unwrap();
            let client = Decision::open(server.token.as_bytes()).unwrap();
            assert_eq!(client.state(), PENDING);
            assert!(server.decide(first));
            drop(server);
            assert!(!client.decide(other));
            assert_eq!(client.state(), first);
        }
    }

    #[test]
    fn candidate_deadline_is_visible_to_the_serving_master() {
        let server = Decision::create().unwrap();
        let client = Decision::open(server.token.as_bytes()).unwrap();
        assert!(server.check_deadline().is_err());
        assert!(client.arm(Instant::now()).is_err());
        client.arm(Instant::now() + Duration::from_secs(1)).unwrap();
        server.check_deadline().unwrap();
        client
            .shared()
            .expires
            .store(counter().unwrap(), Ordering::Release);
        assert_eq!(
            server.check_deadline().unwrap_err().kind(),
            io::ErrorKind::TimedOut
        );
        assert_eq!(client.state(), PENDING);
    }

    #[test]
    fn transfer_rejects_missing_extra_and_truncated_records() {
        let record = Transfer {
            message: Frame::Datagram {
                module: "probe".into(),
                queue: 0,
                queues: 1,
            },
            fd: Some(vec![7; size_of::<WSAPROTOCOL_INFOW>()]),
        };
        let bytes = record.encode().unwrap();
        let decoded = Transfer::decode(&bytes).unwrap();
        assert_eq!(decoded.message, record.message);
        assert_eq!(decoded.fd, record.fd);
        assert!(Transfer::decode(&bytes[..8]).is_err());
        assert!(Transfer::decode(&bytes[..bytes.len() - 1]).is_err());
        let short_lock = Transfer {
            message: Frame::Lock,
            fd: Some(vec![0; WORD + 4 + TOKEN_BYTES - 1]),
        };
        assert!(Transfer::decode(&short_lock.encode().unwrap()).is_err());
        assert!(Transfer::decode(&Frame::Lock.encode().unwrap()).is_err());
        let extra = Transfer {
            message: Frame::End,
            fd: Some(vec![1]),
        };
        assert!(Transfer::decode(&extra.encode().unwrap()).is_err());
    }
}
