//! Nonblocking, descriptor-owning Linux process primitives.

use std::cell::Cell;
use std::io;
use std::mem::{self, size_of};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::ptr;
use std::sync::Arc;

/// Maximum complete binary IPC frame size, including its codec header.
pub const MAX_PACKET: usize = crate::ipc::MAX_FRAME_SIZE;

// Control messages permit at most one descriptor. The dedicated UDP
// registry can receive this many. Linux closes excess rights on MSG_CTRUNC.
const CONTROL_FDS: usize = 16;
const MANAGED_SIGNALS: [i32; 7] = [
    libc::SIGHUP,
    libc::SIGTERM,
    libc::SIGINT,
    libc::SIGQUIT,
    libc::SIGCHLD,
    libc::SIGUSR1,
    libc::SIGUSR2,
];

/// One complete IPC message and its optional close-on-exec descriptor.
#[derive(Debug)]
pub struct Received<T> {
    pub message: T,
    pub fd: Option<OwnedFd>,
}

struct ReceiveBuffers {
    bytes: Vec<u8>,
    control: Vec<usize>,
}

thread_local! {
    // Master receives from many channels on one thread. Cache one frame per
    // receiving thread instead of retaining MAX_PACKET per supervised worker.
    static RECEIVE_BUFFERS: Cell<Option<ReceiveBuffers>> = const { Cell::new(None) };
}

/// An owning, nonblocking Unix sequenced-packet endpoint.
#[derive(Debug)]
pub struct Channel {
    fd: OwnedFd,
}

impl Channel {
    pub fn pair() -> io::Result<(Self, Self)> {
        let mut fds = [-1; 2];
        // SAFETY: fds points to storage for the two output descriptors.
        if unsafe {
            libc::socketpair(
                libc::AF_UNIX,
                libc::SOCK_SEQPACKET | libc::SOCK_CLOEXEC | libc::SOCK_NONBLOCK,
                0,
                fds.as_mut_ptr(),
            )
        } < 0
        {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: successful socketpair returned two fresh, owned descriptors.
        let pair = unsafe {
            (
                Self::from_owned(OwnedFd::from_raw_fd(fds[0])),
                Self::from_owned(OwnedFd::from_raw_fd(fds[1])),
            )
        };
        // A default Unix send buffer can be smaller than MAX_PACKET. Linux
        // doubles this request (subject to its system-wide buffer limit).
        let buffer = (MAX_PACKET * 2) as libc::c_int;
        for channel in [&pair.0, &pair.1] {
            // SAFETY: buffer is a valid c_int and the socket is owned/alive.
            if unsafe {
                libc::setsockopt(
                    channel.as_raw_fd(),
                    libc::SOL_SOCKET,
                    libc::SO_SNDBUF,
                    ptr::from_ref(&buffer).cast(),
                    size_of::<libc::c_int>() as libc::socklen_t,
                )
            } < 0
            {
                return Err(io::Error::last_os_error());
            }
        }
        Ok(pair)
    }

    /// Adopt an endpoint without duplicating it or changing its flags.
    ///
    /// The caller supplies an AF_UNIX/SOCK_SEQPACKET socket. Send and receive
    /// also use MSG_DONTWAIT, so even an adopted blocking socket never blocks.
    pub fn from_owned(fd: OwnedFd) -> Self {
        Self { fd }
    }

    /// Send one atomic binary frame, optionally passing a borrowed descriptor.
    /// WouldBlock is returned to the caller for queuing; this never waits.
    pub fn send<T: crate::ipc::Packet>(&self, msg: &T, fd: Option<RawFd>) -> io::Result<()> {
        // Validate before encoding: even a failed send never takes ownership of
        // the borrowed descriptor or emits a frame with missing/excess rights.
        if msg.descriptor_count() != usize::from(fd.is_some()) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "IPC packet descriptor count does not match supplied descriptor",
            ));
        }
        let bytes = msg.encode()?;
        self.send_encoded(&bytes, fd.as_slice())
    }

    pub(crate) fn send_control(&self, frame: &crate::ipc::EncodedControl) -> io::Result<()> {
        self.send_encoded(frame.bytes(), &[])
    }

    pub(crate) fn send_registry(&self, bytes: &[u8], descriptors: &[RawFd]) -> io::Result<()> {
        if descriptors.len() > CONTROL_FDS || bytes.is_empty() {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        self.send_encoded(bytes, descriptors)
    }

    fn send_encoded(&self, bytes: &[u8], descriptors: &[RawFd]) -> io::Result<()> {
        if bytes.len() > MAX_PACKET {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "IPC packet exceeds MAX_PACKET",
            ));
        }
        send_packet(self.as_raw_fd(), bytes, descriptors)
    }

    /// Receive one packet. None means WouldBlock; peer EOF is UnexpectedEof.
    pub fn recv<T: crate::ipc::Packet>(&self) -> io::Result<Option<Received<T>>> {
        self.recv_with(None)
    }

    /// At RLIMIT_NOFILE Linux may deliver a complete control frame but discard
    /// its SCM_RIGHTS. Let the worker reject that reopen and keep its old log.
    pub(crate) fn recv_worker_control(
        &self,
    ) -> io::Result<Option<Received<crate::ipc::ControlMessage>>> {
        self.recv_with(Some(|message| {
            matches!(
                message,
                crate::ipc::ControlMessage::ReopenLog(_)
                    | crate::ipc::ControlMessage::RestoreManagedUdp { .. }
                    | crate::ipc::ControlMessage::RegistryResume { .. }
            )
        }))
    }

    fn recv_with<T: crate::ipc::Packet>(
        &self,
        allow_lost_fd: Option<fn(&T) -> bool>,
    ) -> io::Result<Option<Received<T>>> {
        Ok(self
            .recv_many(allow_lost_fd, 1)?
            .map(|(message, mut fds)| Received {
                message,
                fd: fds.pop(),
            }))
    }

    pub(crate) fn recv_registry<T: crate::ipc::Packet>(
        &self,
    ) -> io::Result<Option<(T, Vec<OwnedFd>)>> {
        self.recv_many(None, CONTROL_FDS)
    }

    fn recv_many<T: crate::ipc::Packet>(
        &self,
        allow_lost_fd: Option<fn(&T) -> bool>,
        limit: usize,
    ) -> io::Result<Option<(T, Vec<OwnedFd>)>> {
        // Take the buffers out while decoding: a custom Packet::decode may
        // itself receive another packet without aliasing the current frame.
        let mut buffers = RECEIVE_BUFFERS.take().unwrap_or_else(|| ReceiveBuffers {
            bytes: vec![0; MAX_PACKET],
            control: control_buffer(CONTROL_FDS),
        });
        let result = self.recv_into(&mut buffers, allow_lost_fd, limit);
        RECEIVE_BUFFERS.set(Some(buffers));
        result
    }

    fn recv_into<T: crate::ipc::Packet>(
        &self,
        buffers: &mut ReceiveBuffers,
        allow_lost_fd: Option<fn(&T) -> bool>,
        limit: usize,
    ) -> io::Result<Option<(T, Vec<OwnedFd>)>> {
        let ReceiveBuffers { bytes, control } = buffers;
        loop {
            let mut iov = libc::iovec {
                iov_base: bytes.as_mut_ptr().cast(),
                iov_len: bytes.len(),
            };
            // SAFETY: zero is a valid initialization for msghdr.
            let mut header: libc::msghdr = unsafe { mem::zeroed() };
            header.msg_iov = ptr::from_mut(&mut iov);
            header.msg_iovlen = 1;
            header.msg_control = control.as_mut_ptr().cast();
            header.msg_controllen = (control.len() * size_of::<usize>()) as _;
            // SAFETY: all header buffers are valid, writable and live.
            let length = unsafe {
                libc::recvmsg(
                    self.as_raw_fd(),
                    &mut header,
                    libc::MSG_DONTWAIT | libc::MSG_CMSG_CLOEXEC,
                )
            };
            if length < 0 {
                let error = io::Error::last_os_error();
                match error.kind() {
                    io::ErrorKind::Interrupted => continue,
                    io::ErrorKind::WouldBlock => return Ok(None),
                    _ => return Err(error),
                }
            }
            // Adopt all installed descriptors BEFORE validating anything else.
            // Every error path then closes them, including decode and EOF errors.
            let descriptors = collect_descriptors(&header)?;
            let truncation = header.msg_flags & (libc::MSG_TRUNC | libc::MSG_CTRUNC);
            if truncation != 0 {
                if let Some(allowed) = allow_lost_fd.filter(|_| {
                    truncation == libc::MSG_CTRUNC
                        && header.msg_controllen == 0
                        && descriptors.is_empty()
                        && length > 0
                }) {
                    let message = T::decode(&bytes[..length as usize])?;
                    if allowed(&message) {
                        return Ok(Some((message, descriptors)));
                    }
                }
                return Err(invalid_data("truncated IPC packet or ancillary data"));
            }
            if descriptors.len() > limit {
                return Err(invalid_data("IPC packet contains more than one descriptor"));
            }
            if length == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "IPC peer closed",
                ));
            }
            let message = T::decode(&bytes[..length as usize])?;
            if message.descriptor_count() != descriptors.len() {
                return Err(invalid_data(
                    "IPC packet descriptor count does not match received descriptors",
                ));
            }
            return Ok(Some((message, descriptors)));
        }
    }
}

impl AsRawFd for Channel {
    fn as_raw_fd(&self) -> RawFd {
        self.fd.as_raw_fd()
    }
}

fn invalid_data(error: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, error)
}

// usize storage gives cmsghdr the alignment required by the CMSG macros.
fn control_buffer(descriptors: usize) -> Vec<usize> {
    // SAFETY: the small, bounded argument fits c_uint.
    let bytes = unsafe { libc::CMSG_SPACE((descriptors * size_of::<RawFd>()) as u32) } as usize;
    vec![0; bytes.div_ceil(size_of::<usize>())]
}

fn send_packet(socket: RawFd, bytes: &[u8], descriptors: &[RawFd]) -> io::Result<()> {
    let mut iov = libc::iovec {
        iov_base: bytes.as_ptr().cast_mut().cast(),
        iov_len: bytes.len(),
    };
    let mut control = control_buffer(descriptors.len());
    // SAFETY: zero is a valid initialization for msghdr.
    let mut header: libc::msghdr = unsafe { mem::zeroed() };
    header.msg_iov = ptr::from_mut(&mut iov);
    header.msg_iovlen = 1;
    if !descriptors.is_empty() {
        header.msg_control = control.as_mut_ptr().cast();
        header.msg_controllen = (control.len() * size_of::<usize>()) as _;
        // SAFETY: control is aligned, writable and sized for all descriptors.
        unsafe {
            let cmsg = libc::CMSG_FIRSTHDR(&header);
            (*cmsg).cmsg_level = libc::SOL_SOCKET;
            (*cmsg).cmsg_type = libc::SCM_RIGHTS;
            (*cmsg).cmsg_len = libc::CMSG_LEN(mem::size_of_val(descriptors) as u32) as _;
            ptr::copy_nonoverlapping(
                descriptors.as_ptr().cast::<u8>(),
                libc::CMSG_DATA(cmsg),
                mem::size_of_val(descriptors),
            );
        }
    }
    loop {
        // SAFETY: header and its borrowed buffers remain alive for the call.
        let sent =
            unsafe { libc::sendmsg(socket, &header, libc::MSG_DONTWAIT | libc::MSG_NOSIGNAL) };
        if sent < 0 {
            let error = io::Error::last_os_error();
            if error.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return Err(error);
        }
        if sent as usize != bytes.len() {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "incomplete SOCK_SEQPACKET send",
            ));
        }
        return Ok(());
    }
}

// libc uses usize for these lengths on glibc, but u32 on 64-bit musl.
#[allow(clippy::unnecessary_cast)]
fn collect_descriptors(header: &libc::msghdr) -> io::Result<Vec<OwnedFd>> {
    let mut descriptors = Vec::new();
    let mut invalid = false;
    // SAFETY: called only with the live, kernel-populated recvmsg buffer.
    unsafe {
        let mut cmsg = libc::CMSG_FIRSTHDR(header);
        while !cmsg.is_null() {
            let offset = cmsg
                .cast::<u8>()
                .offset_from(header.msg_control.cast::<u8>()) as usize;
            let base_length = libc::CMSG_LEN(0) as usize;
            let length = (*cmsg).cmsg_len as usize;
            if length < base_length
                || length > (header.msg_controllen as usize).saturating_sub(offset)
            {
                return Err(invalid_data("invalid ancillary header length"));
            }
            if (*cmsg).cmsg_level == libc::SOL_SOCKET && (*cmsg).cmsg_type == libc::SCM_RIGHTS {
                let data_length = length - base_length;
                invalid |= data_length % size_of::<RawFd>() != 0;
                for index in 0..data_length / size_of::<RawFd>() {
                    let fd = ptr::read_unaligned(libc::CMSG_DATA(cmsg).cast::<RawFd>().add(index));
                    if fd < 0 {
                        invalid = true;
                    } else {
                        // Each descriptor installed by recvmsg is freshly owned.
                        descriptors.push(OwnedFd::from_raw_fd(fd));
                    }
                }
            } else {
                invalid = true;
            }
            cmsg = libc::CMSG_NXTHDR(header, cmsg);
        }
    }
    if invalid {
        return Err(invalid_data("invalid IPC ancillary data"));
    }
    Ok(descriptors)
}

// A worker shares one epoll instance with its connection reactor. Control
// and TCP listeners occupy the low range, with UDP queues just below
// NETWORK_TAG. The top three values remain reserved for lifecycle events.
pub(crate) const NETWORK_TAG: u64 = 1 << 63;
pub(crate) const NETWORK_LIMIT: u64 = u64::MAX - 2;

// Once separated from listener/control tokens the tag bit is free. Carry
// terminal status with the ID so a short read cannot hide a coalesced FIN.
pub(crate) fn network_event(token: u64, events: u32) -> u64 {
    let terminal = (libc::EPOLLRDHUP | libc::EPOLLHUP | libc::EPOLLERR) as u32;
    if events & terminal == 0 {
        token
    } else {
        token | NETWORK_TAG
    }
}

/// Process-local epoll. Control and listening sockets use level readiness.
/// A worker's connection reactor registers its edge-triggered sockets directly.
pub struct Poller {
    fd: Arc<OwnedFd>,
    events: Vec<libc::epoll_event>,
}

impl std::fmt::Debug for Poller {
    fn fmt(&self, fmt: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        fmt.debug_struct("Poller")
            .field("fd", &self.fd)
            .field("batch", &self.events.len())
            .finish()
    }
}

impl Poller {
    pub fn new() -> io::Result<Self> {
        // SAFETY: epoll_create1 has no pointer arguments.
        let fd = unsafe { libc::epoll_create1(libc::EPOLL_CLOEXEC) };
        if fd < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: epoll_create1 returned a fresh descriptor.
        Ok(Self {
            fd: Arc::new(unsafe { OwnedFd::from_raw_fd(fd) }),
            events: vec![libc::epoll_event { events: 0, u64: 0 }; 128],
        })
    }

    pub(crate) fn shared_fd(&self) -> Arc<OwnedFd> {
        self.fd.clone()
    }

    /// Apply the validated worker batch once, after receipt of its Init frame.
    pub(crate) fn set_event_batch(&mut self, count: usize) {
        debug_assert!(count > 0 && count <= i32::MAX as usize);
        self.events
            .resize(count, libc::epoll_event { events: 0, u64: 0 });
    }

    pub fn add(&self, fd: RawFd, token: u64) -> io::Result<()> {
        self.read_interest(libc::EPOLL_CTL_ADD, fd, token, true)
    }

    /// Reserve the epoll watch without waking for queued datagrams.
    pub(crate) fn add_inactive(&self, fd: RawFd, token: u64) -> io::Result<()> {
        self.read_interest(libc::EPOLL_CTL_ADD, fd, token, false)
    }

    pub(crate) fn set_readable(&self, fd: RawFd, token: u64, enabled: bool) -> io::Result<()> {
        self.read_interest(libc::EPOLL_CTL_MOD, fd, token, enabled)
    }

    fn read_interest(
        &self,
        op: libc::c_int,
        fd: RawFd,
        token: u64,
        enabled: bool,
    ) -> io::Result<()> {
        let mut event = libc::epoll_event {
            events: if enabled { libc::EPOLLIN as u32 } else { 0 },
            u64: token,
        };
        // SAFETY: event is a valid epoll_event; descriptors are kernel-checked.
        if unsafe { libc::epoll_ctl(self.fd.as_raw_fd(), op, fd, &mut event) } < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    pub fn delete(&self, fd: RawFd) -> io::Result<()> {
        // SAFETY: Linux ignores the event pointer for EPOLL_CTL_DEL.
        if unsafe {
            libc::epoll_ctl(
                self.fd.as_raw_fd(),
                libc::EPOLL_CTL_DEL,
                fd,
                ptr::null_mut(),
            )
        } < 0
        {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }

    pub fn wait(&mut self, timeout_ms: i32) -> io::Result<Vec<u64>> {
        let mut tokens = Vec::new();
        self.wait_into(timeout_ms, &mut tokens)?;
        Ok(tokens)
    }

    pub(crate) fn wait_into(&mut self, timeout_ms: i32, tokens: &mut Vec<u64>) -> io::Result<()> {
        tokens.clear();
        tokens.extend(self.poll(timeout_ms)?.iter().map(|event| event.u64));
        Ok(())
    }

    /// Split a single kernel batch, preserving return order within each class.
    /// Token zero on the connection side denotes its eventfd, never control.
    pub(crate) fn wait_worker(
        &mut self,
        timeout_ms: i32,
        other: &mut Vec<u64>,
        network: &mut Vec<u64>,
    ) -> io::Result<()> {
        other.clear();
        network.clear();
        for event in self.poll(timeout_ms)? {
            let token = event.u64;
            if (NETWORK_TAG..NETWORK_LIMIT).contains(&token) {
                network.push(network_event(token - NETWORK_TAG, event.events));
            } else {
                other.push(token);
            }
        }
        Ok(())
    }

    fn poll(&mut self, timeout_ms: i32) -> io::Result<&[libc::epoll_event]> {
        let events = &mut self.events;
        // SAFETY: events has space for exactly the supplied count.
        let count = unsafe {
            libc::epoll_wait(
                self.fd.as_raw_fd(),
                events.as_mut_ptr(),
                events.len() as i32,
                timeout_ms,
            )
        };
        if count < 0 {
            let error = io::Error::last_os_error();
            // Let the runtime service timers/queues after any interruption.
            if error.kind() == io::ErrorKind::Interrupted {
                return Ok(&[]);
            }
            return Err(error);
        }
        Ok(&events[..count as usize])
    }
}

impl AsRawFd for Poller {
    fn as_raw_fd(&self) -> RawFd {
        self.fd.as_raw_fd()
    }
}

/// The master main thread blocks managed signals and receives them via this fd.
///
/// Construct before forking or starting threads. In a child, drop the inherited
/// Signals instance, then call reset_worker_signals before running worker code.
/// Dropping Signals closes its fd but deliberately does not alter a thread mask.
#[derive(Debug)]
pub struct Signals {
    fd: OwnedFd,
}

impl Signals {
    pub fn new() -> io::Result<Self> {
        let set = managed_signal_set()?;
        // SAFETY: zero is a valid storage initialization for sigset_t.
        let mut previous: libc::sigset_t = unsafe { mem::zeroed() };
        // SAFETY: both sigset_t pointers are initialized and valid.
        let result = unsafe { libc::pthread_sigmask(libc::SIG_BLOCK, &set, &mut previous) };
        if result != 0 {
            return Err(io::Error::from_raw_os_error(result));
        }
        // SAFETY: set is valid and -1 requests a new descriptor.
        let fd = unsafe { libc::signalfd(-1, &set, libc::SFD_NONBLOCK | libc::SFD_CLOEXEC) };
        if fd < 0 {
            let error = io::Error::last_os_error();
            // SAFETY: restore exactly the caller's previous mask on failure.
            unsafe { libc::pthread_sigmask(libc::SIG_SETMASK, &previous, ptr::null_mut()) };
            return Err(error);
        }
        // SAFETY: signalfd returned a fresh descriptor.
        Ok(Self {
            fd: unsafe { OwnedFd::from_raw_fd(fd) },
        })
    }

    pub fn drain(&self) -> io::Result<Vec<i32>> {
        let mut signals = Vec::new();
        loop {
            // SAFETY: zero initializes the integer fields of signalfd_siginfo.
            let mut info: libc::signalfd_siginfo = unsafe { mem::zeroed() };
            // SAFETY: info is writable and correctly sized.
            let count = unsafe {
                libc::read(
                    self.as_raw_fd(),
                    ptr::from_mut(&mut info).cast(),
                    size_of::<libc::signalfd_siginfo>(),
                )
            };
            if count < 0 {
                let error = io::Error::last_os_error();
                match error.kind() {
                    io::ErrorKind::Interrupted => continue,
                    io::ErrorKind::WouldBlock => return Ok(signals),
                    _ => return Err(error),
                }
            }
            if count as usize != size_of::<libc::signalfd_siginfo>() {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "short signalfd read",
                ));
            }
            signals.push(info.ssi_signo as i32);
        }
    }
}

impl AsRawFd for Signals {
    fn as_raw_fd(&self) -> RawFd {
        self.fd.as_raw_fd()
    }
}

fn managed_signal_set() -> io::Result<libc::sigset_t> {
    // SAFETY: storage is initialized by sigemptyset before use.
    let mut set: libc::sigset_t = unsafe { mem::zeroed() };
    // SAFETY: set points to valid writable storage.
    if unsafe { libc::sigemptyset(&mut set) } < 0 {
        return Err(io::Error::last_os_error());
    }
    for signal in MANAGED_SIGNALS {
        // SAFETY: set is initialized and each signal number is valid.
        if unsafe { libc::sigaddset(&mut set, signal) } < 0 {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(set)
}

/// Reset child signal handling after closing the inherited master signalfd.
/// QUIT-driven graceful shutdown is an IPC command, not a worker signal handler.
pub fn reset_worker_signals() -> io::Result<()> {
    // Set dispositions before unblocking: a pending TERM/INT must use defaults.
    for (signal, handler) in [
        (libc::SIGPIPE, libc::SIG_IGN),
        (libc::SIGTERM, libc::SIG_DFL),
        (libc::SIGINT, libc::SIG_DFL),
    ] {
        // SAFETY: sigaction consists of integer fields and a sigset_t.
        let mut action: libc::sigaction = unsafe { mem::zeroed() };
        action.sa_sigaction = handler;
        // SAFETY: action is valid writable storage.
        if unsafe { libc::sigemptyset(&mut action.sa_mask) } < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: action is initialized; no previous disposition is requested.
        if unsafe { libc::sigaction(signal, &action, ptr::null_mut()) } < 0 {
            return Err(io::Error::last_os_error());
        }
    }
    let set = managed_signal_set()?;
    // SAFETY: set is valid; preserve unrelated signal-mask entries.
    let result = unsafe { libc::pthread_sigmask(libc::SIG_UNBLOCK, &set, ptr::null_mut()) };
    if result != 0 {
        return Err(io::Error::from_raw_os_error(result));
    }
    Ok(())
}

pub fn send_signal(pid: i32, signal: i32) -> io::Result<()> {
    // SAFETY: kill has no pointer arguments; the kernel validates both inputs.
    if unsafe { libc::kill(pid, signal) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ipc::{ControlMessage, FailureFrame, Packet};
    use crate::module::PeerInfo;

    fn test_peer() -> PeerInfo {
        PeerInfo {
            slot: 3,
            pid: 1234,
            generation: 42,
            incarnation: 17,
        }
    }

    fn failure(message: String) -> ControlMessage {
        ControlMessage::Failed(FailureFrame { message })
    }

    // Keep generic SCM_RIGHTS coverage independent of the control codec.
    #[derive(Debug)]
    struct DescriptorPacket;

    impl Packet for DescriptorPacket {
        fn encode(&self) -> io::Result<Vec<u8>> {
            Ok(b"test descriptor packet".to_vec())
        }

        fn decode(bytes: &[u8]) -> io::Result<Self> {
            if bytes != b"test descriptor packet" {
                return Err(invalid_data("invalid test descriptor packet"));
            }
            Ok(Self)
        }

        fn descriptor_count(&self) -> usize {
            1
        }
    }

    fn pipe() -> (OwnedFd, OwnedFd) {
        let mut fds = [-1; 2];
        // SAFETY: fds provides two output slots.
        assert_eq!(
            unsafe { libc::pipe2(fds.as_mut_ptr(), libc::O_NONBLOCK | libc::O_CLOEXEC) },
            0
        );
        // SAFETY: successful pipe2 returns two fresh owned descriptors.
        unsafe { (OwnedFd::from_raw_fd(fds[0]), OwnedFd::from_raw_fd(fds[1])) }
    }

    fn assert_pipe_eof(reader: &OwnedFd) {
        // Parallel direct-fork tests can transiently inherit this writer before
        // it is dropped locally. Their bounded children must exit before EOF;
        // a real leaked writer in this process never reaches EOF and still fails.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
        loop {
            let mut byte = 0_u8;
            // SAFETY: byte is valid writable storage and reader remains owned.
            let count =
                unsafe { libc::read(reader.as_raw_fd(), ptr::from_mut(&mut byte).cast(), 1) };
            if count == 0 {
                return;
            }
            let error = io::Error::last_os_error();
            assert!(
                count == -1
                    && (error.kind() == io::ErrorKind::WouldBlock
                        || error.kind() == io::ErrorKind::Interrupted),
                "unexpected pipe read: {count}, {error}"
            );
            assert!(
                std::time::Instant::now() < deadline,
                "a passed pipe writer leaked: {error}"
            );
            let mut pollfd = libc::pollfd {
                fd: reader.as_raw_fd(),
                events: libc::POLLIN | libc::POLLHUP,
                revents: 0,
            };
            // SAFETY: pollfd points to a live descriptor; timeout bounds the wait.
            unsafe {
                libc::poll(&mut pollfd, 1, 10);
            }
        }
    }

    fn assert_channel_eof(receiver: &Channel) {
        // A concurrent direct-fork test may briefly inherit the sender. Never
        // assume immediate EOF, but fail rather than hang if an owner leaks it.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
        loop {
            match receiver.recv::<ControlMessage>() {
                Err(error) => {
                    assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
                    return;
                }
                Ok(None) => {
                    assert!(
                        std::time::Instant::now() < deadline,
                        "channel sender leaked"
                    );
                    let mut pollfd = libc::pollfd {
                        fd: receiver.as_raw_fd(),
                        events: libc::POLLIN | libc::POLLHUP,
                        revents: 0,
                    };
                    // SAFETY: live descriptor, one initialized pollfd, bounded wait.
                    unsafe {
                        libc::poll(&mut pollfd, 1, 10);
                    }
                }
                Ok(Some(_)) => panic!("unexpected extra channel frame"),
            }
        }
    }

    #[test]
    fn channel_pair_flags_and_owned_adoption() {
        let (sender, receiver) = Channel::pair().unwrap();
        for fd in [sender.as_raw_fd(), receiver.as_raw_fd()] {
            // SAFETY: both fcntl commands only query a live descriptor.
            assert_ne!(
                unsafe { libc::fcntl(fd, libc::F_GETFD) } & libc::FD_CLOEXEC,
                0
            );
            assert_ne!(
                unsafe { libc::fcntl(fd, libc::F_GETFL) } & libc::O_NONBLOCK,
                0
            );
        }
        let original = sender.as_raw_fd();
        let adopted = Channel::from_owned(sender.fd);
        assert_eq!(adopted.as_raw_fd(), original);
        adopted.send(&ControlMessage::Ready, None).unwrap();
        let received = receiver.recv::<ControlMessage>().unwrap().unwrap();
        assert!(matches!(received.message, ControlMessage::Ready));
        assert!(received.fd.is_none());
    }

    #[test]
    fn signals_are_drained_and_worker_mask_reset() {
        // Dispositions are process-wide; exercise reset only in a fresh test
        // process, never concurrently with another test in the parent.
        const CHILD: &str = "AEG_MAIA_PLATFORM_SIGNAL_TEST_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "platform::linux::tests::signals_are_drained_and_worker_mask_reset",
                ])
                .env(CHILD, "1")
                .status()
                .unwrap();
            assert!(status.success());
            return;
        }
        let signals = Signals::new().unwrap();
        assert!(signals.drain().unwrap().is_empty());
        // Target this thread, since the Rust test runner also has a main thread
        // that did not call Signals::new and has not blocked these signals.
        assert_eq!(
            unsafe { libc::pthread_kill(libc::pthread_self(), libc::SIGUSR1) },
            0
        );
        assert_eq!(signals.drain().unwrap(), vec![libc::SIGUSR1]);
        assert!(signals.drain().unwrap().is_empty());
        drop(signals);
        reset_worker_signals().unwrap();
        // SAFETY: these output structs are correctly sized and writable.
        unsafe {
            let mut mask: libc::sigset_t = mem::zeroed();
            assert_eq!(
                libc::pthread_sigmask(libc::SIG_SETMASK, ptr::null(), &mut mask),
                0
            );
            for signal in MANAGED_SIGNALS {
                assert_eq!(libc::sigismember(&mask, signal), 0);
            }
            for (signal, handler) in [
                (libc::SIGPIPE, libc::SIG_IGN),
                (libc::SIGTERM, libc::SIG_DFL),
                (libc::SIGINT, libc::SIG_DFL),
            ] {
                let mut action: libc::sigaction = mem::zeroed();
                assert_eq!(libc::sigaction(signal, ptr::null(), &mut action), 0);
                assert_eq!(action.sa_sigaction, handler);
            }
            send_signal(libc::getpid(), 0).unwrap();
        }
    }

    #[test]
    fn binary_control_roundtrip_without_descriptors() {
        let (sender, receiver) = Channel::pair().unwrap();
        assert!(receiver.recv::<ControlMessage>().unwrap().is_none());
        let expected = ControlMessage::AddPeer(test_peer());
        assert_eq!(expected.descriptor_count(), 0);
        sender.send(&expected, None).unwrap();
        let received = receiver.recv::<ControlMessage>().unwrap().unwrap();
        let ControlMessage::AddPeer(peer) = received.message else {
            panic!("expected AddPeer frame");
        };
        assert_eq!(peer, test_peer());
        assert!(received.fd.is_none());
        receiver.send(&ControlMessage::Activated, None).unwrap();
        let received = sender.recv::<ControlMessage>().unwrap().unwrap();
        assert!(matches!(received.message, ControlMessage::Activated));
        assert!(received.fd.is_none());
        drop(sender);
        assert_channel_eof(&receiver);
    }

    #[test]
    fn receive_buffers_are_reused_across_channels_and_empty_reads() {
        let (a, b) = Channel::pair().unwrap();
        assert!(a.recv::<ControlMessage>().unwrap().is_none());
        let buffers = RECEIVE_BUFFERS.take().unwrap();
        let pointers = (buffers.bytes.as_ptr(), buffers.control.as_ptr());
        RECEIVE_BUFFERS.set(Some(buffers));

        for (sender, receiver) in [(&a, &b), (&b, &a)] {
            sender.send(&ControlMessage::Ready, None).unwrap();
            let packet = receiver.recv::<ControlMessage>().unwrap().unwrap();
            assert!(matches!(packet.message, ControlMessage::Ready));
            assert!(receiver.recv::<ControlMessage>().unwrap().is_none());
            let buffers = RECEIVE_BUFFERS.take().unwrap();
            assert_eq!(pointers, (buffers.bytes.as_ptr(), buffers.control.as_ptr()));
            RECEIVE_BUFFERS.set(Some(buffers));
        }
    }

    #[test]
    fn generic_packet_descriptor_ownership_roundtrip() {
        let (sender, receiver) = Channel::pair().unwrap();
        assert!(receiver.recv::<DescriptorPacket>().unwrap().is_none());
        let expected = DescriptorPacket;
        assert_eq!(expected.descriptor_count(), 1);
        let (reader, writer) = pipe();
        sender.send(&expected, Some(writer.as_raw_fd())).unwrap();
        drop(writer);
        let received = receiver.recv::<DescriptorPacket>().unwrap().unwrap();
        assert_eq!(received.message.descriptor_count(), 1);
        let writer = received.fd.unwrap();
        // SAFETY: fcntl F_GETFD has no variadic argument.
        assert_ne!(
            unsafe { libc::fcntl(writer.as_raw_fd(), libc::F_GETFD) } & libc::FD_CLOEXEC,
            0
        );
        // SAFETY: the byte string and descriptor remain live during write.
        assert_eq!(
            unsafe { libc::write(writer.as_raw_fd(), b"x".as_ptr().cast(), 1) },
            1
        );
        let mut byte = 0_u8;
        // SAFETY: byte points to valid writable storage.
        assert_eq!(
            unsafe { libc::read(reader.as_raw_fd(), ptr::from_mut(&mut byte).cast(), 1) },
            1
        );
        assert_eq!(byte, b'x');
        // The received FD is the only remaining writer: Received owns it, and
        // dropping that ownership must really close the installed descriptor.
        drop(writer);
        assert_pipe_eof(&reader);
        drop(sender);
        assert_channel_eof(&receiver);
    }

    #[test]
    fn fork_inherited_sender_eof_has_a_bounded_wait() {
        struct Child(libc::pid_t);
        impl Drop for Child {
            fn drop(&mut self) {
                if self.0 > 0 {
                    // SAFETY: this unreaped child cannot have a reused PID.
                    // Kill on any assertion failure so a failed test leaks no child.
                    unsafe {
                        libc::kill(self.0, libc::SIGKILL);
                        while libc::waitpid(self.0, ptr::null_mut(), 0) < 0 {
                            if io::Error::last_os_error().kind() != io::ErrorKind::Interrupted {
                                break;
                            }
                        }
                    }
                }
            }
        }

        let (sender, receiver) = Channel::pair().unwrap();
        let (release_reader, release_writer) = pipe();
        // SAFETY: the child only calls async-signal-safe syscalls, then _exit;
        // it never enters the allocator/test harness or runs Rust destructors.
        let pid = unsafe { libc::fork() };
        assert!(pid >= 0, "fork failed: {}", io::Error::last_os_error());
        if pid == 0 {
            unsafe {
                libc::close(receiver.as_raw_fd());
                libc::close(release_writer.as_raw_fd());
                let mut pollfd = libc::pollfd {
                    fd: release_reader.as_raw_fd(),
                    events: libc::POLLIN,
                    revents: 0,
                };
                let ready = libc::poll(&mut pollfd, 1, 3000);
                let mut byte = 0_u8;
                let count = if ready > 0 {
                    libc::read(
                        release_reader.as_raw_fd(),
                        ptr::from_mut(&mut byte).cast(),
                        1,
                    )
                } else {
                    -1
                };
                // The kernel closes the inherited sender on process exit.
                libc::_exit(if count == 1 && byte == b'x' { 0 } else { 1 });
            }
        }
        let mut child = Child(pid);
        drop(release_reader);
        drop(sender);
        // Our sender is gone, but the child still owns its inherited copy.
        assert!(receiver.recv::<ControlMessage>().unwrap().is_none());
        // SAFETY: release_writer and the one-byte string are live.
        assert_eq!(
            unsafe { libc::write(release_writer.as_raw_fd(), b"x".as_ptr().cast(), 1) },
            1
        );
        drop(release_writer);
        assert_channel_eof(&receiver);
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
        loop {
            let mut status = 0;
            // SAFETY: child is ours, status is writable, WNOHANG never blocks.
            let result = unsafe { libc::waitpid(pid, &mut status, libc::WNOHANG) };
            if result == pid {
                child.0 = 0;
                assert!(libc::WIFEXITED(status));
                assert_eq!(libc::WEXITSTATUS(status), 0);
                break;
            }
            if result < 0 {
                assert_eq!(
                    io::Error::last_os_error().kind(),
                    io::ErrorKind::Interrupted
                );
            }
            assert!(
                std::time::Instant::now() < deadline,
                "fork child did not exit"
            );
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }

    #[test]
    fn malformed_binary_frames_close_passed_descriptor() {
        let valid = ControlMessage::AddPeer(test_peer()).encode().unwrap();
        let mut wrong_magic = valid.clone();
        wrong_magic[0] ^= 0xff;
        let mut legacy_fd_policy = valid.clone();
        legacy_fd_policy[12..14].copy_from_slice(&1u16.to_le_bytes());
        let mut legacy_version = legacy_fd_policy.clone();
        legacy_version[4..6].copy_from_slice(&1u16.to_le_bytes());
        let mut trailing_byte = valid.clone();
        trailing_byte.push(0);
        for bytes in [
            b"not a binary frame".to_vec(),
            wrong_magic,
            legacy_fd_policy,
            legacy_version,
            valid[..3].to_vec(),
            valid[..valid.len() - 1].to_vec(),
            trailing_byte,
        ] {
            let (sender, receiver) = Channel::pair().unwrap();
            let (reader, writer) = pipe();
            send_packet(sender.as_raw_fd(), &bytes, &[writer.as_raw_fd()]).unwrap();
            drop(writer);
            assert_eq!(
                receiver.recv::<ControlMessage>().unwrap_err().kind(),
                io::ErrorKind::InvalidData
            );
            assert_pipe_eof(&reader);
        }
    }

    #[test]
    fn send_checks_descriptor_count_before_encode_without_taking_ownership() {
        struct MustNotEncode(usize);
        impl Packet for MustNotEncode {
            fn encode(&self) -> io::Result<Vec<u8>> {
                panic!("descriptor mismatch must be checked before encoding");
            }

            fn decode(_: &[u8]) -> io::Result<Self> {
                unreachable!("send-only test packet")
            }

            fn descriptor_count(&self) -> usize {
                self.0
            }
        }

        let (sender, receiver) = Channel::pair().unwrap();
        let (reader, writer) = pipe();
        for (count, fd) in [
            (1, None),
            (0, Some(writer.as_raw_fd())),
            (2, None),
            (2, Some(writer.as_raw_fd())),
        ] {
            assert_eq!(
                sender.send(&MustNotEncode(count), fd).unwrap_err().kind(),
                io::ErrorKind::InvalidInput
            );
        }
        // Also exercise the real codec's expected rights counts.
        assert_eq!(
            sender
                .send(&ControlMessage::Ready, Some(writer.as_raw_fd()))
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(
            sender
                .send(
                    &ControlMessage::AddPeer(test_peer()),
                    Some(writer.as_raw_fd()),
                )
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidInput
        );
        // SAFETY: F_GETFD only queries this still-borrowed descriptor.
        assert!(unsafe { libc::fcntl(writer.as_raw_fd(), libc::F_GETFD) } >= 0);
        assert!(receiver.recv::<ControlMessage>().unwrap().is_none());
        drop(writer);
        assert_pipe_eof(&reader);
    }

    #[test]
    fn valid_frames_with_mismatched_descriptor_counts_are_rejected() {
        let (sender, receiver) = Channel::pair().unwrap();
        for no_rights in [ControlMessage::Ready, ControlMessage::AddPeer(test_peer())] {
            let (reader, writer) = pipe();
            assert_eq!(no_rights.descriptor_count(), 0);
            send_packet(
                sender.as_raw_fd(),
                &no_rights.encode().unwrap(),
                &[writer.as_raw_fd()],
            )
            .unwrap();
            drop(writer);
            assert_eq!(
                receiver.recv::<ControlMessage>().unwrap_err().kind(),
                io::ErrorKind::InvalidData
            );
            assert_pipe_eof(&reader);
        }

        let needs_rights = DescriptorPacket;
        assert_eq!(needs_rights.descriptor_count(), 1);
        send_packet(sender.as_raw_fd(), &needs_rights.encode().unwrap(), &[]).unwrap();
        assert_eq!(
            receiver.recv::<DescriptorPacket>().unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        // Rejection consumed exactly one frame, without corrupting the channel.
        sender.send(&ControlMessage::Ready, None).unwrap();
        let received = receiver.recv::<ControlMessage>().unwrap().unwrap();
        assert!(matches!(received.message, ControlMessage::Ready));
        assert!(received.fd.is_none());
    }

    #[test]
    fn only_worker_reopen_survives_descriptor_exhaustion() {
        // RLIMIT_NOFILE affects the whole process. Queue every descriptor
        // before lowering it so only recvmsg encounters the limit.
        const CHILD: &str = "AEG_MAIA_PLATFORM_NOFILE_TEST_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "platform::linux::tests::only_worker_reopen_survives_descriptor_exhaustion",
                ])
                .env(CHILD, "1")
                .status()
                .unwrap();
            assert!(status.success());
            return;
        }
        let (sender, receiver) = Channel::pair().unwrap();
        let (reader, writer) = pipe();
        let reopen = ControlMessage::ReopenLog(7).encode().unwrap();
        let ready = ControlMessage::Ready.encode().unwrap();
        for bytes in [
            &reopen[..],
            &reopen[..],
            &ready[..],
            &reopen[..reopen.len() - 1],
        ] {
            send_packet(sender.as_raw_fd(), bytes, &[writer.as_raw_fd()]).unwrap();
        }
        let mut oversized = reopen.clone();
        oversized.push(0);
        send_packet(sender.as_raw_fd(), &oversized, &[writer.as_raw_fd()]).unwrap();
        drop(writer);
        sender.send(&ControlMessage::Ready, None).unwrap();
        // SAFETY: both limits are initialized. Only this isolated child
        // reduces its soft limit, leaving all previously opened FDs valid.
        unsafe {
            let mut limits: libc::rlimit = mem::zeroed();
            assert_eq!(libc::getrlimit(libc::RLIMIT_NOFILE, &mut limits), 0);
            limits.rlim_cur = 0;
            assert_eq!(libc::setrlimit(libc::RLIMIT_NOFILE, &limits), 0);
        }

        let packet = receiver.recv_worker_control().unwrap().unwrap();
        assert!(matches!(packet.message, ControlMessage::ReopenLog(7)));
        assert!(packet.fd.is_none());
        assert_eq!(
            receiver.recv::<ControlMessage>().unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        // Neither a different control nor an incomplete reopen is recoverable.
        for _ in 0..2 {
            assert_eq!(
                receiver.recv_worker_control().unwrap_err().kind(),
                io::ErrorKind::InvalidData
            );
        }
        // Even a valid prefix is rejected when MSG_TRUNC accompanies MSG_CTRUNC.
        let mut buffers = RECEIVE_BUFFERS.take().unwrap();
        buffers.bytes.truncate(reopen.len());
        RECEIVE_BUFFERS.set(Some(buffers));
        assert_eq!(
            receiver.recv_worker_control().unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        assert!(matches!(
            receiver.recv_worker_control().unwrap().unwrap().message,
            ControlMessage::Ready
        ));
        assert_pipe_eof(&reader);
    }

    #[test]
    fn worker_reopen_still_requires_exactly_one_descriptor_without_exhaustion() {
        let (sender, receiver) = Channel::pair().unwrap();
        let (reader, writer) = pipe();
        let reopen = ControlMessage::ReopenLog(3);
        for count in [0, 2, CONTROL_FDS * 2] {
            send_packet(
                sender.as_raw_fd(),
                &reopen.encode().unwrap(),
                &vec![writer.as_raw_fd(); count],
            )
            .unwrap();
            assert_eq!(
                receiver.recv_worker_control().unwrap_err().kind(),
                io::ErrorKind::InvalidData
            );
        }
        sender.send(&reopen, Some(writer.as_raw_fd())).unwrap();
        drop(writer);
        let packet = receiver.recv_worker_control().unwrap().unwrap();
        assert!(matches!(packet.message, ControlMessage::ReopenLog(3)));
        assert!(packet.fd.is_some());
        drop(packet);
        assert_pipe_eof(&reader);
    }

    #[test]
    fn excess_and_truncated_rights_are_all_closed() {
        for count in [2, CONTROL_FDS * 2] {
            let (sender, receiver) = Channel::pair().unwrap();
            let (reader, writer) = pipe();
            send_packet(
                sender.as_raw_fd(),
                &DescriptorPacket.encode().unwrap(),
                &vec![writer.as_raw_fd(); count],
            )
            .unwrap();
            drop(writer);
            assert_eq!(
                receiver.recv::<DescriptorPacket>().unwrap_err().kind(),
                io::ErrorKind::InvalidData
            );
            assert_pipe_eof(&reader);
        }
    }

    #[test]
    fn truncated_packet_closes_passed_descriptor() {
        let (sender, receiver) = Channel::pair().unwrap();
        let (reader, writer) = pipe();
        send_packet(
            sender.as_raw_fd(),
            &vec![0; MAX_PACKET + 1],
            &[writer.as_raw_fd()],
        )
        .unwrap();
        drop(writer);
        assert_eq!(
            receiver.recv::<ControlMessage>().unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        assert_pipe_eof(&reader);
    }

    #[test]
    fn empty_packet_closes_passed_descriptor_before_eof_error() {
        let (sender, receiver) = Channel::pair().unwrap();
        let (reader, writer) = pipe();
        send_packet(sender.as_raw_fd(), &[], &[writer.as_raw_fd()]).unwrap();
        drop(writer);
        assert_eq!(
            receiver.recv::<ControlMessage>().unwrap_err().kind(),
            io::ErrorKind::UnexpectedEof
        );
        assert_pipe_eof(&reader);
    }

    #[test]
    fn exact_frame_limit_roundtrips_and_oversized_frame_is_rejected() {
        // Deliberately bypass codec-side length validation to exercise Channel's
        // independent complete-frame bound as well.
        struct OversizedPacket;
        impl Packet for OversizedPacket {
            fn encode(&self) -> io::Result<Vec<u8>> {
                Ok(vec![0; MAX_PACKET + 1])
            }

            fn decode(_: &[u8]) -> io::Result<Self> {
                unreachable!("send-only test packet")
            }

            fn descriptor_count(&self) -> usize {
                0
            }
        }

        let (sender, receiver) = Channel::pair().unwrap();
        assert_eq!(MAX_PACKET, 256 * 1024);
        let error = sender.send(&OversizedPacket, None).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert!(receiver.recv::<ControlMessage>().unwrap().is_none());
        // Header and binary string-length prefix both count toward the limit.
        let overhead = failure(String::new()).encode().unwrap().len();
        let message = failure("x".repeat(MAX_PACKET - overhead));
        assert_eq!(message.encode().unwrap().len(), MAX_PACKET);
        sender.send(&message, None).unwrap();
        let received = receiver.recv::<ControlMessage>().unwrap().unwrap();
        let ControlMessage::Failed(frame) = received.message else {
            panic!("expected Failed frame");
        };
        assert_eq!(frame.message, "x".repeat(MAX_PACKET - overhead));
        assert!(received.fd.is_none());
    }

    #[test]
    fn worker_batch_counts_control_and_network_events_together() {
        let mut poller = Poller::new().unwrap();
        let mut channels = Vec::new();
        for token in std::iter::once(0).chain((1..=64).map(|n| NETWORK_TAG + n)) {
            let (sender, receiver) = Channel::pair().unwrap();
            poller.add(receiver.as_raw_fd(), token).unwrap();
            sender.send(&ControlMessage::Ready, None).unwrap();
            channels.push((sender, receiver));
        }
        let (mut other, mut network) = (Vec::new(), Vec::new());
        // All watches stay level-ready while we change the configured cap.
        for limit in [65, 3, 1, 128] {
            poller.set_event_batch(limit);
            poller.wait_worker(0, &mut other, &mut network).unwrap();
            assert_eq!(other.len() + network.len(), limit.min(channels.len()));
            if limit >= channels.len() {
                assert_eq!(other, [0]);
                assert_eq!(network.len(), 64);
            }
        }
    }

    #[test]
    fn worker_drains_edge_triggered_events_at_the_configured_batch_size() {
        let mut poller = Poller::new().unwrap();
        let mut channels = Vec::new();
        let batch = 65;
        poller.set_event_batch(batch);
        let count = (2 * batch + 1) as u64;
        for token in 1..=count {
            let (sender, receiver) = Channel::pair().unwrap();
            let mut event = libc::epoll_event {
                events: (libc::EPOLLIN | libc::EPOLLET) as u32,
                u64: NETWORK_TAG + token,
            };
            // SAFETY: the receiver and the event are live for this call.
            assert_eq!(
                unsafe {
                    libc::epoll_ctl(
                        poller.as_raw_fd(),
                        libc::EPOLL_CTL_ADD,
                        receiver.as_raw_fd(),
                        &mut event,
                    )
                },
                0
            );
            sender.send(&ControlMessage::Ready, None).unwrap();
            channels.push((sender, receiver));
        }
        let mut other = Vec::new();
        let mut network = Vec::new();
        let mut seen = Vec::new();
        // Each socket receives a single edge. Even after a slow turn the
        // next wait should fetch a full batch of the remaining ready sockets.
        for expected in [batch, batch, 1, 0] {
            poller.wait_worker(0, &mut other, &mut network).unwrap();
            assert!(other.is_empty());
            assert_eq!(network.len(), expected);
            seen.extend_from_slice(&network);
            if seen.len() == batch {
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
        }
        seen.sort_unstable();
        assert_eq!(seen, (1..=count).collect::<Vec<_>>());
    }

    #[test]
    fn worker_epoll_splits_a_bounded_batch_without_reordering_network_edges() {
        let mut poller = Poller::new().unwrap();
        let tokens = [
            NETWORK_TAG + 7,
            0,
            NETWORK_TAG + 2,
            NETWORK_LIMIT,
            1,
            NETWORK_TAG,
            u64::MAX,
            NETWORK_LIMIT - 1,
            NETWORK_TAG + 4,
        ];
        let mut channels = Vec::new();
        for token in tokens {
            let (sender, receiver) = Channel::pair().unwrap();
            poller.add(receiver.as_raw_fd(), token).unwrap();
            sender.send(&ControlMessage::Ready, None).unwrap();
            channels.push((sender, receiver));
        }
        let (mut other, mut network) = (Vec::new(), Vec::new());
        // These channel watches remain readable until consumed. Compare to
        // the raw kernel result, without assuming a particular epoll order.
        for batch in [1, 3, tokens.len()] {
            poller.set_event_batch(batch);
            poller.wait_worker(100, &mut other, &mut network).unwrap();
            assert_eq!(other.len() + network.len(), batch);
            let raw = poller.events.iter().map(|event| event.u64);
            assert!(network.iter().copied().eq(raw.clone().filter_map(|token| {
                (token >> 63 == 1 && token < NETWORK_LIMIT).then_some(token & !NETWORK_TAG)
            })));
            assert!(
                other
                    .iter()
                    .copied()
                    .eq(raw.filter(|&token| matches!(token, 0 | 1 | NETWORK_LIMIT | u64::MAX)))
            );
        }
        assert_eq!((network.len(), other.len()), (5, 4));
        for (_, receiver) in &channels {
            receiver.recv::<ControlMessage>().unwrap().unwrap();
        }
        poller.wait_worker(0, &mut other, &mut network).unwrap();
        assert!(network.is_empty() && other.is_empty());
    }

    #[test]
    fn epoll_reports_level_triggered_readiness() {
        let (sender, receiver) = Channel::pair().unwrap();
        let mut poller = Poller::new().unwrap();
        let token = 0x1234_5678_abcd_ef01;
        poller.add(receiver.as_raw_fd(), token).unwrap();
        assert!(poller.wait(0).unwrap().is_empty());
        sender.send(&ControlMessage::Ready, None).unwrap();
        assert_eq!(poller.wait(100).unwrap(), vec![token]);
        assert_eq!(poller.wait(0).unwrap(), vec![token]);
        assert!(matches!(
            receiver.recv::<ControlMessage>().unwrap().unwrap().message,
            ControlMessage::Ready
        ));
        assert!(poller.wait(0).unwrap().is_empty());
        poller.delete(receiver.as_raw_fd()).unwrap();
        sender.send(&ControlMessage::Activated, None).unwrap();
        assert!(poller.wait(0).unwrap().is_empty());
    }

    #[test]
    fn full_socket_returns_would_block_without_partial_packets() {
        let (sender, receiver) = Channel::pair().unwrap();
        let text = "x".repeat(32 * 1024);
        let message = failure(text.clone());
        let mut sent = 0;
        loop {
            match sender.send(&message, None) {
                Ok(()) => sent += 1,
                Err(error) => {
                    assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
                    break;
                }
            }
            assert!(sent < 1024, "socket queue unexpectedly unbounded");
        }
        let mut received = 0;
        while let Some(packet) = receiver.recv::<ControlMessage>().unwrap() {
            let ControlMessage::Failed(frame) = packet.message else {
                panic!("expected Failed frame");
            };
            assert_eq!(frame.message, text);
            assert!(packet.fd.is_none());
            received += 1;
        }
        assert_eq!(sent, received);
    }
}
