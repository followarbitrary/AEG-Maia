//! Nonblocking, descriptor-owning Linux process primitives.

use std::io;
use std::mem::{self, size_of};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::ptr;

use serde::{Serialize, de::DeserializeOwned};

/// Maximum serialized JSON packet size, including any framing (there is none).
pub const MAX_PACKET: usize = 256 * 1024;

// More than one descriptor is invalid. Space for several lets us explicitly
// collect/close extras; Linux closes undisclosed descriptors on MSG_CTRUNC.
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

    /// Send one atomic JSON packet, optionally passing a borrowed descriptor.
    /// WouldBlock is returned to the caller for queuing; this never waits.
    pub fn send<T: Serialize>(&self, msg: &T, fd: Option<RawFd>) -> io::Result<()> {
        let bytes = serde_json::to_vec(msg).map_err(invalid_data)?;
        if bytes.len() > MAX_PACKET {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "IPC packet exceeds MAX_PACKET",
            ));
        }
        send_packet(self.as_raw_fd(), &bytes, fd.as_slice())
    }

    /// Receive one packet. None means WouldBlock; peer EOF is UnexpectedEof.
    pub fn recv<T: DeserializeOwned>(&self) -> io::Result<Option<Received<T>>> {
        let mut bytes = vec![0_u8; MAX_PACKET];
        let mut control = control_buffer(CONTROL_FDS);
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
            header.msg_controllen = control.len() * size_of::<usize>();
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
            // Every error path then closes them, including JSON and EOF errors.
            let mut descriptors = collect_descriptors(&header)?;
            if header.msg_flags & (libc::MSG_TRUNC | libc::MSG_CTRUNC) != 0 {
                return Err(invalid_data("truncated IPC packet or ancillary data"));
            }
            if descriptors.len() > 1 {
                return Err(invalid_data("IPC packet contains more than one descriptor"));
            }
            if length == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "IPC peer closed",
                ));
            }
            let message =
                serde_json::from_slice(&bytes[..length as usize]).map_err(invalid_data)?;
            return Ok(Some(Received {
                message,
                fd: descriptors.pop(),
            }));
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
        header.msg_controllen = control.len() * size_of::<usize>();
        // SAFETY: control is aligned, writable and sized for all descriptors.
        unsafe {
            let cmsg = libc::CMSG_FIRSTHDR(&header);
            (*cmsg).cmsg_level = libc::SOL_SOCKET;
            (*cmsg).cmsg_type = libc::SCM_RIGHTS;
            (*cmsg).cmsg_len = libc::CMSG_LEN(mem::size_of_val(descriptors) as u32) as usize;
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
            let length = (*cmsg).cmsg_len;
            if length < base_length || length > header.msg_controllen.saturating_sub(offset) {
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

/// Level-triggered read readiness. Outbound queues are flushed by the runtime.
#[derive(Debug)]
pub struct Poller {
    fd: OwnedFd,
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
            fd: unsafe { OwnedFd::from_raw_fd(fd) },
        })
    }

    pub fn add(&self, fd: RawFd, token: u64) -> io::Result<()> {
        let mut event = libc::epoll_event {
            events: libc::EPOLLIN as u32,
            u64: token,
        };
        // SAFETY: event is a valid epoll_event; descriptors are kernel-checked.
        if unsafe { libc::epoll_ctl(self.fd.as_raw_fd(), libc::EPOLL_CTL_ADD, fd, &mut event) } < 0
        {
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
        let mut events = [libc::epoll_event { events: 0, u64: 0 }; 128];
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
                return Ok(Vec::new());
            }
            return Err(error);
        }
        Ok(events[..count as usize]
            .iter()
            .map(|event| event.u64)
            .collect())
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
    use serde::{Deserialize, Serialize};

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Message {
        generation: u64,
        text: String,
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
        adopted.send(&1_u8, None).unwrap();
        assert_eq!(receiver.recv::<u8>().unwrap().unwrap().message, 1);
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
    fn serde_and_descriptor_roundtrip() {
        let (sender, receiver) = Channel::pair().unwrap();
        assert!(receiver.recv::<Message>().unwrap().is_none());
        let expected = Message {
            generation: 42,
            text: "hello worker".into(),
        };
        let (reader, writer) = pipe();
        sender.send(&expected, Some(writer.as_raw_fd())).unwrap();
        drop(writer);
        let received = receiver.recv::<Message>().unwrap().unwrap();
        assert_eq!(received.message, expected);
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
        receiver.send(&17_u64, None).unwrap();
        assert_eq!(sender.recv::<u64>().unwrap().unwrap().message, 17);
        drop(sender);
        // Concurrent direct-fork tests can briefly inherit the sender, just as
        // they can inherit pipe writers in assert_pipe_eof. EOF is eventual.
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
        loop {
            match receiver.recv::<Message>() {
                Err(error) => {
                    assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
                    break;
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
                Ok(Some(_)) => panic!("unexpected extra channel packet"),
            }
        }
    }

    #[test]
    fn malformed_json_closes_passed_descriptor() {
        let (sender, receiver) = Channel::pair().unwrap();
        let (reader, writer) = pipe();
        send_packet(sender.as_raw_fd(), b"not JSON", &[writer.as_raw_fd()]).unwrap();
        drop(writer);
        assert_eq!(
            receiver.recv::<Message>().unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        assert_pipe_eof(&reader);
    }

    #[test]
    fn excess_and_truncated_rights_are_all_closed() {
        for count in [2, CONTROL_FDS * 2] {
            let (sender, receiver) = Channel::pair().unwrap();
            let (reader, writer) = pipe();
            send_packet(
                sender.as_raw_fd(),
                b"null",
                &vec![writer.as_raw_fd(); count],
            )
            .unwrap();
            drop(writer);
            assert_eq!(
                receiver.recv::<serde_json::Value>().unwrap_err().kind(),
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
            &vec![b' '; MAX_PACKET + 1],
            &[writer.as_raw_fd()],
        )
        .unwrap();
        drop(writer);
        assert_eq!(
            receiver.recv::<serde_json::Value>().unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        assert_pipe_eof(&reader);
    }

    #[test]
    fn oversized_serialized_packet_is_rejected() {
        let (sender, receiver) = Channel::pair().unwrap();
        let error = sender.send(&"x".repeat(MAX_PACKET), None).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert!(receiver.recv::<String>().unwrap().is_none());
        // JSON string quotes count toward the exact byte limit.
        sender.send(&"x".repeat(MAX_PACKET - 2), None).unwrap();
        assert_eq!(
            receiver.recv::<String>().unwrap().unwrap().message.len(),
            MAX_PACKET - 2
        );
    }

    #[test]
    fn epoll_reports_level_triggered_readiness() {
        let (sender, receiver) = Channel::pair().unwrap();
        let mut poller = Poller::new().unwrap();
        let token = 0x1234_5678_abcd_ef01;
        poller.add(receiver.as_raw_fd(), token).unwrap();
        assert!(poller.wait(0).unwrap().is_empty());
        sender.send(&7_u64, None).unwrap();
        assert_eq!(poller.wait(100).unwrap(), vec![token]);
        assert_eq!(poller.wait(0).unwrap(), vec![token]);
        assert_eq!(receiver.recv::<u64>().unwrap().unwrap().message, 7);
        assert!(poller.wait(0).unwrap().is_empty());
        poller.delete(receiver.as_raw_fd()).unwrap();
        sender.send(&8_u64, None).unwrap();
        assert!(poller.wait(0).unwrap().is_empty());
    }

    #[test]
    fn full_socket_returns_would_block_without_partial_packets() {
        let (sender, receiver) = Channel::pair().unwrap();
        let message = "x".repeat(32 * 1024);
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
        while let Some(packet) = receiver.recv::<String>().unwrap() {
            assert_eq!(packet.message, message);
            received += 1;
        }
        assert_eq!(sent, received);
    }
}
