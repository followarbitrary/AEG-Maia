//! Worker-private readiness driver. Registration is weak and tokens never repeat.
use super::{Completion, Connection, ConnectionState};
use std::{
    collections::BTreeMap,
    io,
    sync::{Arc, Mutex, Weak},
};
const DISPATCH_BUDGET: usize = 64;
#[derive(Default)]
pub(super) struct ConnectionReactor {
    next_token: u64,
    entries: BTreeMap<u64, Entry>,
    backend: Option<sys::Backend>,
    #[cfg(not(target_os = "linux"))]
    cursor: u64,
}
struct Entry {
    state: Weak<Mutex<ConnectionState>>,
    interest: (bool, bool),
}
impl std::fmt::Debug for ConnectionReactor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConnectionReactor")
            .field("registrations", &self.entries.len())
            .finish()
    }
}
impl ConnectionReactor {
    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.entries.is_empty() && self.backend.is_none()
    }
    #[cfg(test)]
    pub(super) fn write_interests_disabled(&self) -> bool {
        self.entries.values().all(|entry| !entry.interest.1)
    }
    #[cfg(test)]
    pub(super) fn no_registrations(&self) -> bool {
        self.entries.is_empty()
    }
    pub(super) fn register(&mut self, connection: &Connection) -> io::Result<()> {
        let weak = Arc::downgrade(&connection.state);
        if self.entries.values().any(|e| e.state.ptr_eq(&weak)) {
            return Ok(());
        }
        self.next_token = self
            .next_token
            .checked_add(1)
            .ok_or_else(|| io::Error::other("connection token space exhausted"))?;
        self.entries.insert(
            self.next_token,
            Entry {
                state: weak,
                interest: (false, false),
            },
        );
        Ok(())
    }
    fn backend(&mut self) -> io::Result<&mut sys::Backend> {
        if self.backend.is_none() {
            self.backend = Some(sys::Backend::new()?);
        }
        Ok(self.backend.as_mut().unwrap())
    }
    #[cfg(target_os = "linux")]
    pub(super) fn fd(&mut self) -> io::Result<std::os::fd::RawFd> {
        Ok(self.backend()?.fd())
    }
    /// Timeout/interest maintenance only. No socket reads or writes here.
    pub(super) fn service(&mut self, completions: &mut Vec<Completion>) -> io::Result<()> {
        let mut dead = Vec::new();
        let mut changes = Vec::new();
        for (&token, entry) in &mut self.entries {
            let Some(state) = entry.state.upgrade() else {
                dead.push(token);
                continue;
            };
            let mut state = state.lock().unwrap_or_else(|p| p.into_inner());
            if state.cancelled {
                dead.push(token);
                continue;
            }
            if let Some(completion) = state.advance(false) {
                completions.push(completion);
            }
            let interest = state.interest();
            if interest != entry.interest {
                changes.push((token, entry.state.clone(), entry.interest, interest));
            }
        }
        // Do NOT DEL a dead registration by its old fd: a closed fd may already
        // identify a completely different socket. close removed it from epoll.
        for token in dead {
            self.entries.remove(&token);
        }
        for (token, weak, old, new) in changes {
            let Some(state) = weak.upgrade() else {
                continue;
            };
            let state = state.lock().unwrap_or_else(|p| p.into_inner());
            if state.cancelled {
                continue;
            }
            if let Some(socket) = state.socket() {
                self.backend()?.interest(socket, token, old, new)?;
                if let Some(entry) = self.entries.get_mut(&token) {
                    entry.interest = new;
                }
            }
        }
        Ok(())
    }
    pub(super) fn dispatch(&mut self, completions: &mut Vec<Completion>) -> io::Result<usize> {
        self.service(completions)?;
        #[cfg(target_os = "linux")]
        let ready = if let Some(backend) = &mut self.backend {
            backend.ready()?
        } else {
            Vec::new()
        };
        #[cfg(not(target_os = "linux"))]
        let ready = {
            let mut ready = Vec::new();
            // Start after the last dispatched token so a busy socket cannot starve others.
            for (&token, entry) in self
                .entries
                .range((
                    std::ops::Bound::Excluded(self.cursor),
                    std::ops::Bound::Unbounded,
                ))
                .chain(self.entries.range(..=self.cursor))
            {
                if entry.interest == (false, false) {
                    continue;
                }
                if let Some(state) = entry.state.upgrade() {
                    let state = state.lock().unwrap_or_else(|p| p.into_inner());
                    if let Some(socket) = state.socket() {
                        if sys::ready(socket, entry.interest)? {
                            ready.push(token);
                        }
                    }
                }
                if ready.len() == DISPATCH_BUDGET {
                    break;
                }
            }
            if let Some(&token) = ready.last() {
                self.cursor = token;
            }
            ready
        };
        let mut count = 0;
        for token in ready.into_iter().take(DISPATCH_BUDGET) {
            let Some(entry) = self.entries.get(&token) else {
                continue;
            };
            let Some(state) = entry.state.upgrade() else {
                continue;
            };
            let mut state = state.lock().unwrap_or_else(|p| p.into_inner());
            if state.cancelled || state.interest() == (false, false) {
                continue;
            }
            if let Some(completion) = state.advance(true) {
                completions.push(completion);
            }
            count += 1;
        }
        // Immediately disarm EPOLLOUT after ciphertext drains, before outer wait.
        self.service(completions)?;
        Ok(count)
    }
}
#[cfg(target_os = "linux")]
mod sys {
    use super::*;
    use std::{
        net::TcpStream,
        os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
    };
    pub(super) struct Backend(OwnedFd);
    impl Backend {
        pub(super) fn new() -> io::Result<Self> {
            // SAFETY: epoll_create1 takes no pointers; returned fd is newly owned.
            let fd = unsafe { libc::epoll_create1(libc::EPOLL_CLOEXEC) };
            if fd < 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(Self(unsafe { OwnedFd::from_raw_fd(fd) }))
        }
        pub(super) fn fd(&self) -> RawFd {
            self.0.as_raw_fd()
        }
        pub(super) fn interest(
            &self,
            socket: &TcpStream,
            token: u64,
            old: (bool, bool),
            new: (bool, bool),
        ) -> io::Result<()> {
            let op = if new == (false, false) {
                libc::EPOLL_CTL_DEL
            } else if old == (false, false) {
                libc::EPOLL_CTL_ADD
            } else {
                libc::EPOLL_CTL_MOD
            };
            let mut event = libc::epoll_event {
                events: (if new.0 { libc::EPOLLIN } else { 0 }
                    | if new.1 { libc::EPOLLOUT } else { 0 }) as u32,
                u64: token,
            };
            // SAFETY: socket remains owned under its state lock, event is initialized.
            if unsafe { libc::epoll_ctl(self.fd(), op, socket.as_raw_fd(), &mut event) } < 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        }
        pub(super) fn ready(&mut self) -> io::Result<Vec<u64>> {
            let mut events = [libc::epoll_event { events: 0, u64: 0 }; DISPATCH_BUDGET];
            // SAFETY: array is live and sized exactly as passed. Zero timeout never waits.
            let count =
                unsafe { libc::epoll_wait(self.fd(), events.as_mut_ptr(), events.len() as i32, 0) };
            if count < 0 {
                let e = io::Error::last_os_error();
                if e.kind() == io::ErrorKind::Interrupted {
                    return Ok(Vec::new());
                }
                return Err(e);
            }
            Ok(events[..count as usize].iter().map(|e| e.u64).collect())
        }
    }
}
#[cfg(not(target_os = "linux"))]
mod sys {
    use super::*;
    use std::net::TcpStream;
    pub(super) struct Backend;
    impl Backend {
        pub(super) fn new() -> io::Result<Self> {
            Ok(Self)
        }
        pub(super) fn interest(
            &self,
            _: &TcpStream,
            _: u64,
            _: (bool, bool),
            _: (bool, bool),
        ) -> io::Result<()> {
            Ok(())
        }
    }
    #[cfg(unix)]
    pub(super) fn ready(socket: &TcpStream, interest: (bool, bool)) -> io::Result<bool> {
        use std::os::fd::AsRawFd;
        let mut fd = libc::pollfd {
            fd: socket.as_raw_fd(),
            events: (if interest.0 { libc::POLLIN } else { 0 })
                | (if interest.1 { libc::POLLOUT } else { 0 }),
            revents: 0,
        };
        // SAFETY: one live descriptor; timeout zero performs readiness detection only.
        let result = unsafe { libc::poll(&mut fd, 1, 0) };
        if result < 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(result > 0)
    }
    #[cfg(windows)]
    pub(super) fn ready(socket: &TcpStream, interest: (bool, bool)) -> io::Result<bool> {
        use std::os::windows::io::{AsRawSocket, RawSocket};
        #[repr(C)]
        struct PollFd {
            fd: RawSocket,
            events: i16,
            revents: i16,
        }
        #[link(name = "Ws2_32")]
        unsafe extern "system" {
            fn WSAPoll(fds: *mut PollFd, count: u32, timeout: i32) -> i32;
            fn WSAGetLastError() -> i32;
        }
        let mut fd = PollFd {
            fd: socket.as_raw_socket(),
            events: (if interest.0 { 0x0100 } else { 0 }) | (if interest.1 { 0x0010 } else { 0 }),
            revents: 0,
        };
        // SAFETY: one initialized Winsock pollfd; zero timeout cannot block.
        let result = unsafe { WSAPoll(&mut fd, 1, 0) };
        if result < 0 {
            return Err(io::Error::from_raw_os_error(unsafe { WSAGetLastError() }));
        }
        Ok(result > 0)
    }
    #[cfg(not(any(unix, windows)))]
    pub(super) fn ready(_: &TcpStream, _: (bool, bool)) -> io::Result<bool> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "readiness backend unavailable",
        ))
    }
}
