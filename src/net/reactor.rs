//! Worker-private readiness driver. Registration is weak and tokens never repeat.
use super::{Connection, ConnectionState, Notifications};
use std::{
    collections::{BTreeMap, BTreeSet},
    io,
    sync::{Arc, Mutex, Weak},
    time::Instant,
};
#[cfg(feature = "quic-client")]
use std::{
    net::UdpSocket,
    sync::atomic::{AtomicBool, Ordering},
    task::Waker,
};

// Explicit, standalone polls have no process configuration. Worker polls
// use the caller's entire, configurable batch without a second limit.
#[cfg(target_os = "linux")]
pub(super) const DISPATCH_BUDGET: usize = crate::config::DEFAULT_NETWORK_EVENT_BATCH;
#[cfg(not(target_os = "linux"))]
pub(super) const DISPATCH_BUDGET: usize = 64;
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
enum Source {
    Stream {
        state: Weak<Mutex<ConnectionState>>,
        #[cfg(windows)]
        socket: Weak<socket2::Socket>,
    },
    #[cfg(feature = "quic-client")]
    Udp(Weak<DatagramState>),
}
struct Entry {
    source: Source,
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
    fn next_token(&mut self) -> io::Result<u64> {
        self.next_token = self
            .next_token
            .checked_add(1)
            .ok_or_else(|| io::Error::other("connection token space exhausted"))?;
        #[cfg(target_os = "linux")]
        if self.next_token >= crate::platform::NETWORK_LIMIT - crate::platform::NETWORK_TAG {
            return Err(io::Error::other("worker network token space exhausted"));
        }
        Ok(self.next_token)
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
        let token = self.next_token()?;
        self.entries.insert(
            token,
            Entry {
                source: Source::Stream {
                    state: Arc::downgrade(&connection.state),
                    #[cfg(windows)]
                    socket: state
                        .socket()
                        .map(|s| Arc::downgrade(&s.inner))
                        .unwrap_or_default(),
                },
                interest: (false, false),
                deadline: None,
            },
        );
        state.registration = Some(Registration {
            token,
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
    pub(super) fn attach_worker_poller(
        &mut self,
        epoll: Arc<std::os::fd::OwnedFd>,
    ) -> io::Result<()> {
        if self.backend.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "reactor already attached",
            ));
        }
        self.backend = Some(sys::Backend::worker(epoll));
        Ok(())
    }

    #[cfg(target_os = "linux")]
    pub(super) fn dispatch_ready(
        &mut self,
        tokens: &[u64],
        notifications: &mut Notifications,
    ) -> io::Result<usize> {
        let mut dispatched = 0;
        for &token in tokens {
            if token == 0 {
                self.backend.as_ref().unwrap().drain_signal()?;
            } else if self.update(token, true, notifications)? {
                dispatched += 1;
            }
        }
        Ok(dispatched)
    }

    #[cfg(any(target_os = "linux", windows))]
    pub(super) fn worker_waker(&mut self) -> io::Result<std::task::Waker> {
        self.backend()?.worker_waker()
    }
    /// Timeout/interest maintenance only. No socket reads or writes here.
    pub(super) fn service(&mut self, notifications: &mut Notifications) -> io::Result<()> {
        let mut changes =
            std::mem::take(&mut *self.changes.lock().unwrap_or_else(|p| p.into_inner()));
        if !self.handshakes.is_empty() {
            let now = Instant::now();
            while let Some(&(deadline, token)) = self.handshakes.first() {
                if deadline > now {
                    break;
                }
                self.handshakes.pop_first();
                changes.insert(token);
            }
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
        #[cfg(target_os = "linux")]
        let (token, terminal) = (
            token & !crate::platform::NETWORK_TAG,
            token & crate::platform::NETWORK_TAG != 0,
        );
        let Some(entry) = self.entries.get(&token) else {
            return Ok(false);
        };
        let state = match &entry.source {
            Source::Stream { state, .. } => state,
            #[cfg(feature = "quic-client")]
            Source::Udp(state) => {
                let Some(state) = state
                    .upgrade()
                    .filter(|s| !s.watch.cancellation.load(Ordering::Acquire))
                else {
                    self.remove(token);
                    return Ok(false);
                };
                if ready {
                    notifications.ready.push(state.watch.clone());
                }
                return Ok(ready);
            }
        };
        let Some(state) = state.upgrade() else {
            self.remove(token);
            return Ok(false);
        };
        let mut state = state.lock().unwrap_or_else(|p| p.into_inner());
        if state.cancelled {
            self.remove(token);
            return Ok(false);
        }
        #[cfg(target_os = "linux")]
        if ready {
            state.read_drained = false;
            state.terminal_edge |= terminal;
        }
        // A plaintext event on an unchanged watch only
        // needs notification. Leave one-shot disarming, interest changes,
        // errors and TLS handshake progress to the full update below.
        if ready
            && !state.plain_once
            && state.failure.is_none()
            && matches!(state.transport, Some(super::Transport::Plain(_)))
            && state.plain_interest == entry.interest
            && entry.interest != (false, false)
        {
            state.notify_ready(notifications);
            return Ok(true);
        }
        if ready && state.interest() == (false, false) {
            return Ok(false);
        }
        let retry = state.advance(ready, notifications);
        let old = entry.interest;
        let previous_deadline = entry.deadline;
        let mut new = state.interest();
        // A bounded TLS driver may stop before EAGAIN. MOD asks epoll
        // to re-evaluate a still-ready descriptor even with the same mask.
        let upgraded =
            !ready && previous_deadline.is_none() && state.handshake_deadline().is_some();
        if new != old || (cfg!(target_os = "linux") && (retry || upgraded) && new != (false, false))
        {
            if let Some(socket) = state.socket() {
                #[cfg(test)]
                let injected = self.next_interest_error.take();
                #[cfg(not(test))]
                let injected = None;
                let backend = self.backend()?;
                let result = injected.map_or_else(
                    || backend.interest(socket.inner.as_ref(), token, old, new),
                    Err,
                );
                if let Err(error) = result {
                    let disabled = (false, false);
                    if new == disabled || !registration_pressure(&error) {
                        return Err(error);
                    }
                    // A failed MOD leaves the old watch live. Failing to
                    // remove it is fatal: stale readiness could spin the loop.
                    if old != disabled {
                        backend.interest(socket.inner.as_ref(), token, old, disabled)?;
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
        let mut batch = [0; DISPATCH_BUDGET];
        #[cfg(target_os = "linux")]
        let ready = if let Some(backend) = &mut self.backend {
            let count = backend.ready(&mut batch)?;
            &batch[..count]
        } else {
            &batch[..0]
        };
        #[cfg(windows)]
        let ready = self.windows_ready()?;
        #[cfg(not(any(target_os = "linux", windows)))]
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
                match &entry.source {
                    Source::Stream { state, .. } => {
                        if let Some(state) = state.upgrade() {
                            let state = state.lock().unwrap_or_else(|p| p.into_inner());
                            if let Some(socket) = state.socket() {
                                if sys::ready(socket.inner.as_ref(), entry.interest)? {
                                    ready.push(token);
                                }
                            }
                        }
                    }
                    #[cfg(feature = "quic-client")]
                    Source::Udp(state) => {
                        if let Some(state) = state.upgrade() {
                            if sys::ready(state.socket.as_ref(), entry.interest)? {
                                ready.push(token);
                            }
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
        for &token in ready.iter().take(DISPATCH_BUDGET) {
            // Reconcile each TLS interest immediately, including disarming
            // writable after all ciphertext drains.
            if self.update(token, true, notifications)? {
                count += 1;
            }
        }
        #[cfg(windows)]
        self.recycle_windows_ready(ready);
        Ok(count)
    }
}
// A connected UDP socket is private to its client. Like TCP, it is weakly
// registered and its token cannot be reused after cancellation. The owner
// drains a bounded batch on every wake; UDP needs no TLS or timer service here.
#[cfg(feature = "quic-client")]
struct DatagramState {
    socket: Arc<UdpSocket>,
    watch: Arc<super::IoWatch>,
}

#[cfg(feature = "quic-client")]
pub(super) struct DatagramWatch {
    state: Arc<DatagramState>,
    registration: Registration,
    reactor: Arc<Mutex<ConnectionReactor>>,
    writable: bool,
}

#[cfg(feature = "quic-client")]
impl DatagramWatch {
    pub(super) fn new(
        connector: &super::Connector,
        socket: UdpSocket,
        waker: &Waker,
    ) -> io::Result<Self> {
        let state = Arc::new(DatagramState {
            socket: Arc::new(socket),
            watch: Arc::new(super::IoWatch {
                cancellation: Arc::new(AtomicBool::new(false)),
                waker: waker.clone(),
            }),
        });
        let mut reactor = connector.reactor.lock().unwrap_or_else(|p| p.into_inner());
        let token = reactor.next_token()?;
        let interest = (true, false);
        reactor
            .backend()?
            .interest(state.socket.as_ref(), token, (false, false), interest)?;
        reactor.entries.insert(
            token,
            Entry {
                source: Source::Udp(Arc::downgrade(&state)),
                interest,
                deadline: None,
            },
        );
        Ok(Self {
            state,
            registration: Registration {
                token,
                changes: Arc::downgrade(&reactor.changes),
            },
            reactor: connector.reactor.clone(),
            writable: false,
        })
    }

    pub(super) fn socket(&self) -> &UdpSocket {
        &self.state.socket
    }

    pub(super) fn wake(&self) {
        self.state.watch.waker.wake_by_ref();
    }

    // Keep the read watch active. Enable writes only while the
    // kernel has rejected a whole datagram with WouldBlock.
    pub(super) fn writable(&mut self, enabled: bool) -> io::Result<()> {
        if self.writable == enabled {
            return Ok(());
        }
        let mut reactor = self.reactor.lock().unwrap_or_else(|p| p.into_inner());
        let token = self.registration.token;
        let interest = (true, enabled);
        reactor
            .backend()?
            .interest(self.socket(), token, (true, self.writable), interest)?;
        reactor.entries.get_mut(&token).unwrap().interest = interest;
        self.writable = enabled;
        Ok(())
    }
}

#[cfg(feature = "quic-client")]
impl Drop for DatagramWatch {
    fn drop(&mut self) {
        self.state.watch.cancellation.store(true, Ordering::Release);
        self.registration.mark();
    }
}

#[cfg(target_os = "linux")]
mod sys {
    use super::*;
    use std::{
        fs::File,
        io::{Read, Write},
        os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
        sync::atomic::{AtomicBool, Ordering},
        task::{Wake, Waker},
    };

    // Connection tokens start at one. A single eventfd counter coalesces
    // completions in the same poller as the registered TCP sockets.
    const WAKE_TOKEN: u64 = 0;
    struct Signal {
        file: File,
        pending: AtomicBool,
    }

    impl Wake for Signal {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }
        fn wake_by_ref(self: &Arc<Self>) {
            // Work is published before wake. Only the first producer in
            // a burst needs to make the descriptor readable.
            if !self.pending.swap(true, Ordering::AcqRel) {
                if let Err(error) = (&self.file).write_all(&1u64.to_ne_bytes()) {
                    // A saturated counter is already readable.
                    if error.kind() != io::ErrorKind::WouldBlock {
                        self.pending.store(false, Ordering::Release);
                    }
                }
            }
        }
    }

    #[test]
    fn completion_burst_writes_eventfd_once_until_drained() {
        let mut backend = Backend::new().unwrap();
        let wake = backend.worker_waker().unwrap();
        for _ in 0..32 {
            wake.wake_by_ref();
        }
        let mut value = [0; 8];
        (&backend.signal.as_ref().unwrap().file)
            .read_exact(&mut value)
            .unwrap();
        assert_eq!(u64::from_ne_bytes(value), 1);
        backend.drain_signal().unwrap();
        wake.wake();
        (&backend.signal.as_ref().unwrap().file)
            .read_exact(&mut value)
            .unwrap();
        assert_eq!(u64::from_ne_bytes(value), 1);
    }

    #[test]
    fn notifications_racing_with_rearm_are_seen_by_this_or_the_next_tick() {
        use std::sync::atomic::AtomicUsize;
        let mut backend = Backend::new().unwrap();
        let wake = backend.worker_waker().unwrap();
        let work = AtomicUsize::new(0);
        const JOBS: usize = 8192;
        std::thread::scope(|scope| {
            scope.spawn(|| {
                for job in 1..=JOBS {
                    work.store(job, Ordering::Relaxed);
                    wake.wake_by_ref();
                }
            });
            let mut event = libc::epoll_event { events: 0, u64: 0 };
            loop {
                // SAFETY: one writable event and a live epoll descriptor.
                let n = unsafe { libc::epoll_wait(backend.fd(), &mut event, 1, 3000) };
                if n < 0 && io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                assert_eq!(n, 1, "worker stalled");
                backend.drain_signal().unwrap();
                if work.load(Ordering::Relaxed) == JOBS {
                    break;
                }
            }
        });
    }

    pub(super) struct Backend {
        epoll: Arc<OwnedFd>,
        tag: u64,
        signal: Option<Arc<Signal>>,
    }
    impl Backend {
        pub(super) fn worker(epoll: Arc<OwnedFd>) -> Self {
            Self {
                epoll,
                tag: crate::platform::NETWORK_TAG,
                signal: None,
            }
        }
        pub(super) fn new() -> io::Result<Self> {
            // SAFETY: epoll_create1 takes no pointers; returned fd is newly owned.
            let fd = unsafe { libc::epoll_create1(libc::EPOLL_CLOEXEC) };
            if fd < 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(Self {
                epoll: Arc::new(unsafe { OwnedFd::from_raw_fd(fd) }),
                tag: 0,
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
            let signal = Arc::new(Signal {
                file: unsafe { File::from_raw_fd(fd) },
                pending: AtomicBool::new(false),
            });
            let mut event = libc::epoll_event {
                events: (libc::EPOLLIN | libc::EPOLLET) as u32,
                u64: self.tag | WAKE_TOKEN,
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
            socket: &impl AsRawFd,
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
                events: (libc::EPOLLET
                    | if new.0 {
                        libc::EPOLLIN | libc::EPOLLRDHUP
                    } else {
                        0
                    }
                    | if new.1 { libc::EPOLLOUT } else { 0 }) as u32,
                u64: self.tag | token,
            };
            // SAFETY: socket remains owned under its state lock, event is initialized.
            if unsafe { libc::epoll_ctl(self.fd(), op, socket.as_raw_fd(), &mut event) } < 0 {
                return Err(io::Error::last_os_error());
            }
            Ok(())
        }
        pub(super) fn drain_signal(&self) -> io::Result<()> {
            if let Some(signal) = &self.signal {
                match (&signal.file).read_exact(&mut [0; 8]) {
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                    result => result?,
                }
                // Re-arm after the read and before the worker checks its
                // queues. A racing wake either publishes into this tick
                // through the exchange or writes a fresh event for the next.
                signal.pending.swap(false, Ordering::AcqRel);
            }
            Ok(())
        }

        pub(super) fn ready(&mut self, tokens: &mut [u64; DISPATCH_BUDGET]) -> io::Result<usize> {
            // A module explicitly polling a worker connector must never
            // consume control, listener or other modules' events.
            if self.tag != 0 {
                return Ok(0);
            }
            let mut events = [libc::epoll_event { events: 0, u64: 0 }; DISPATCH_BUDGET];
            // SAFETY: array is live and sized exactly as passed. Zero timeout never waits.
            let count =
                unsafe { libc::epoll_wait(self.fd(), events.as_mut_ptr(), events.len() as i32, 0) };
            if count < 0 {
                let e = io::Error::last_os_error();
                if e.kind() == io::ErrorKind::Interrupted {
                    return Ok(0);
                }
                return Err(e);
            }
            let mut len = 0;
            for event in &events[..count as usize] {
                if event.u64 == WAKE_TOKEN {
                    // A read consumes all notifications up to this point.
                    // The next module tick processes the published work.
                    self.drain_signal()?;
                } else {
                    tokens[len] = crate::platform::network_event(event.u64, event.events);
                    len += 1;
                }
            }
            Ok(len)
        }
    }
}
#[cfg(windows)]
#[path = "reactor_windows.rs"]
mod sys;
#[cfg(not(any(target_os = "linux", windows)))]
mod sys {
    use super::*;
    pub(super) struct Backend;
    impl Backend {
        pub(super) fn new() -> io::Result<Self> {
            Ok(Self)
        }
        pub(super) fn interest(
            &self,
            _: &impl Sized,
            _: u64,
            _: (bool, bool),
            _: (bool, bool),
        ) -> io::Result<()> {
            Ok(())
        }
    }
    #[cfg(unix)]
    pub(super) fn ready(
        socket: &impl std::os::fd::AsRawFd,
        interest: (bool, bool),
    ) -> io::Result<bool> {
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
    #[cfg(not(any(unix, windows)))]
    pub(super) fn ready(_: &impl Sized, _: (bool, bool)) -> io::Result<bool> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "readiness backend unavailable",
        ))
    }
}
