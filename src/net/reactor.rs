//! Worker-private readiness driver. Registration is weak and tokens never repeat.
use super::{Connection, ConnectionState, Notifications};
use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    sync::{Arc, Mutex, Weak},
    time::Instant,
};
const DISPATCH_BUDGET: usize = 64;
// Application I/O only marks changed tokens. The worker consumes these after
// each turn without visiting idle connections or nesting the reactor lock in
// a connection lock. Repeated mutations of one connection coalesce.
type Changes = Mutex<BTreeSet<u64>>;

pub(super) struct Registration {
    token: u64,
    changes: Weak<Changes>,
}
impl Registration {
    pub(super) fn mark(&self) {
        if let Some(changes) = self.changes.upgrade() {
            changes
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .insert(self.token);
        }
    }
}

#[derive(Default)]
pub(super) struct ConnectionReactor {
    next_token: u64,
    changes: Arc<Changes>,
    handshakes: BTreeSet<(Instant, u64)>,
    entries: BTreeMap<u64, Entry>,
    backend: Option<sys::Backend>,
    #[cfg(test)]
    pub(super) next_interest_error: Option<io::Error>,
    #[cfg(not(target_os = "linux"))]
    cursor: u64,
}
struct Entry {
    state: Weak<Mutex<ConnectionState>>,
    interest: (bool, bool),
    deadline: Option<Instant>,
}

fn registration_pressure(error: &io::Error) -> bool {
    // epoll_ctl(ADD) can exhaust max_user_watches. ENOMEM can also
    // affect a single interest change. Keep invalid reactor errors fatal.
    #[cfg(unix)]
    if error.raw_os_error() == Some(libc::ENOSPC) {
        return true;
    }
    error.kind() == io::ErrorKind::OutOfMemory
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
    #[cfg(test)]
    pub(super) fn has_pending_changes(&self) -> bool {
        !self.changes.lock().unwrap().is_empty()
    }
    pub(super) fn register(&mut self, connection: &Connection) -> io::Result<()> {
        let mut state = connection.lock();
        if let Some(changes) = state
            .registration
            .as_ref()
            .and_then(|r| r.changes.upgrade())
        {
            if Arc::ptr_eq(&changes, &self.changes) {
                return Ok(());
            }
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "connection belongs to another live reactor",
            ));
        }
        self.next_token = self
            .next_token
            .checked_add(1)
            .ok_or_else(|| io::Error::other("connection token space exhausted"))?;
        self.entries.insert(
            self.next_token,
            Entry {
                state: Arc::downgrade(&connection.state),
                interest: (false, false),
                deadline: None,
            },
        );
        state.registration = Some(Registration {
            token: self.next_token,
            changes: Arc::downgrade(&self.changes),
        });
        state.changed();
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
    #[cfg(target_os = "linux")]
    pub(super) fn worker_waker(&mut self) -> io::Result<std::task::Waker> {
        self.backend()?.worker_waker()
    }
    /// Timeout/interest maintenance only. No socket reads or writes here.
    pub(super) fn service(&mut self, notifications: &mut Notifications) -> io::Result<()> {
        let mut changes =
            std::mem::take(&mut *self.changes.lock().unwrap_or_else(|p| p.into_inner()));
        let now = Instant::now();
        while let Some(&(deadline, token)) = self.handshakes.first() {
            if deadline > now {
                break;
            }
            self.handshakes.pop_first();
            changes.insert(token);
        }
        for token in changes {
            self.update(token, false, notifications)?;
        }
        Ok(())
    }

    fn update(
        &mut self,
        token: u64,
        ready: bool,
        notifications: &mut Notifications,
    ) -> io::Result<bool> {
        let Some(entry) = self.entries.get(&token) else {
            return Ok(false);
        };
        let Some(state) = entry.state.upgrade() else {
            self.remove(token);
            return Ok(false);
        };
        let mut state = state.lock().unwrap_or_else(|p| p.into_inner());
        if state.cancelled {
            self.remove(token);
            return Ok(false);
        }
        if ready && state.interest() == (false, false) {
            return Ok(false);
        }
        state.advance(ready, notifications);
        let old = entry.interest;
        let previous_deadline = entry.deadline;
        let mut new = state.interest();
        if new != old {
            if let Some(socket) = state.socket() {
                #[cfg(test)]
                let injected = self.next_interest_error.take();
                #[cfg(not(test))]
                let injected = None;
                let backend = self.backend()?;
                let result =
                    injected.map_or_else(|| backend.interest(socket, token, old, new), Err);
                if let Err(error) = result {
                    let disabled = (false, false);
                    if new == disabled || !registration_pressure(&error) {
                        return Err(error);
                    }
                    // A failed MOD leaves the old watch live. Failing to
                    // remove it is fatal: stale readiness could spin the loop.
                    if old != disabled {
                        backend.interest(socket, token, old, disabled)?;
                    }
                    state.failure = Some(error);
                    new = disabled;
                    // The sticky error prevents further I/O. Finish any TLS
                    // callback and wake once if the ready path did not already.
                    state.advance(!ready, notifications);
                }
            }
        }
        let deadline = state.handshake_deadline();
        if old == new && deadline == previous_deadline {
            return Ok(true);
        }
        let entry = self.entries.get_mut(&token).unwrap();
        entry.interest = new;
        if deadline != entry.deadline {
            if let Some(previous) = entry.deadline {
                self.handshakes.remove(&(previous, token));
            }
            if let Some(deadline) = deadline {
                self.handshakes.insert((deadline, token));
            }
            entry.deadline = deadline;
        }
        Ok(true)
    }

    fn remove(&mut self, token: u64) {
        // Do NOT DEL a dead registration by its old fd. close removed it from
        // epoll and that fd may already identify a completely different socket.
        if let Some(deadline) = self.entries.remove(&token).and_then(|entry| entry.deadline) {
            self.handshakes.remove(&(deadline, token));
        }
    }

    pub(super) fn dispatch(&mut self, notifications: &mut Notifications) -> io::Result<usize> {
        self.service(notifications)?;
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
            // Reconcile each TLS interest immediately, including disarming
            // writable after all ciphertext drains.
            if self.update(token, true, notifications)? {
                count += 1;
            }
        }
        Ok(count)
    }
}
#[cfg(target_os = "linux")]
mod sys {
    use super::*;
    use std::{
        fs::File,
        io::{Read, Write},
        net::TcpStream,
        os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
        task::{Wake, Waker},
    };

    // Connection tokens start at one. A single eventfd counter coalesces
    // completions and keeps the outer worker epoll readable until dispatch.
    const WAKE_TOKEN: u64 = 0;
    struct Signal(File);

    impl Wake for Signal {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }
        fn wake_by_ref(self: &Arc<Self>) {
            // A saturated nonblocking counter is already readable.
            let _ = (&self.0).write_all(&1u64.to_ne_bytes());
        }
    }

    pub(super) struct Backend {
        epoll: OwnedFd,
        signal: Option<Arc<Signal>>,
    }
    impl Backend {
        pub(super) fn new() -> io::Result<Self> {
            // SAFETY: epoll_create1 takes no pointers; returned fd is newly owned.
            let fd = unsafe { libc::epoll_create1(libc::EPOLL_CLOEXEC) };
            if fd < 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(Self {
                epoll: unsafe { OwnedFd::from_raw_fd(fd) },
                signal: None,
            })
        }
        pub(super) fn fd(&self) -> RawFd {
            self.epoll.as_raw_fd()
        }
        pub(super) fn worker_waker(&mut self) -> io::Result<Waker> {
            if let Some(signal) = &self.signal {
                return Ok(signal.clone().into());
            }
            // SAFETY: eventfd takes no pointers and returns an owned descriptor.
            let fd = unsafe { libc::eventfd(0, libc::EFD_CLOEXEC | libc::EFD_NONBLOCK) };
            if fd < 0 {
                return Err(io::Error::last_os_error());
            }
            // SAFETY: the successful eventfd call transfers a fresh descriptor.
            let signal = Arc::new(Signal(unsafe { File::from_raw_fd(fd) }));
            let mut event = libc::epoll_event {
                events: libc::EPOLLIN as u32,
                u64: WAKE_TOKEN,
            };
            // SAFETY: both descriptors are live and event is initialized.
            if unsafe { libc::epoll_ctl(self.fd(), libc::EPOLL_CTL_ADD, fd, &mut event) } < 0 {
                return Err(io::Error::last_os_error());
            }
            self.signal = Some(signal.clone());
            Ok(signal.into())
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
            let mut tokens = Vec::with_capacity(count as usize);
            for event in &events[..count as usize] {
                if event.u64 == WAKE_TOKEN {
                    // A read consumes all notifications up to this point.
                    // The next module tick processes the published work.
                    if let Some(signal) = &self.signal {
                        (&signal.0).read_exact(&mut [0; 8])?;
                    }
                } else {
                    tokens.push(event.u64);
                }
            }
            Ok(tokens)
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
