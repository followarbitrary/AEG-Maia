//! Outbound TCP establishment. No resolver, executor, threads, or blocking waits.

use super::{ConnectedConnection, Connection, reactor::ConnectionReactor};
use socket2::{Domain, Protocol, Socket, Type};
use std::io;
use std::net::{SocketAddr, TcpStream};
use std::str::FromStr;
use std::time::{Duration, Instant};

/// A validated numeric remote address; wildcards and port zero are not peers.
/// Construction never performs DNS resolution or opens a socket.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RemoteEndpoint(SocketAddr);

impl RemoteEndpoint {
    pub fn new(address: SocketAddr) -> io::Result<Self> {
        if address.ip().is_unspecified() || address.port() == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "remote endpoint requires a concrete IP address and nonzero port",
            ));
        }
        Ok(Self(address))
    }

    pub fn address(&self) -> SocketAddr {
        self.0
    }
}

impl FromStr for RemoteEndpoint {
    type Err = io::Error;

    fn from_str(address: &str) -> io::Result<Self> {
        Self::new(
            address
                .parse::<SocketAddr>()
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))?,
        )
    }
}

/// Validated per-attempt options. The timeout includes connection establishment
/// only, not subsequent business I/O. No options open descriptors.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConnectOptions {
    timeout: Duration,
    tcp_nodelay: Option<bool>,
}

impl Default for ConnectOptions {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(5),
            tcp_nodelay: None,
        }
    }
}

impl ConnectOptions {
    pub fn new(timeout: Duration) -> io::Result<Self> {
        if timeout.is_zero() || Instant::now().checked_add(timeout).is_none() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "connect timeout must be positive and fit a monotonic deadline",
            ));
        }
        Ok(Self {
            timeout,
            ..Self::default()
        })
    }

    pub fn timeout(&self) -> Duration {
        self.timeout
    }

    pub fn with_tcp_nodelay(mut self, enabled: bool) -> Self {
        self.tcp_nodelay = Some(enabled);
        self
    }

    pub fn tcp_nodelay(&self) -> Option<bool> {
        self.tcp_nodelay
    }
}

/// A pure description of one outbound attempt, safe to prepare in configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConnectRequest {
    endpoint: RemoteEndpoint,
    options: ConnectOptions,
}

impl ConnectRequest {
    pub fn new(endpoint: RemoteEndpoint, options: ConnectOptions) -> Self {
        Self { endpoint, options }
    }

    pub fn endpoint(&self) -> RemoteEndpoint {
        self.endpoint
    }

    pub fn options(&self) -> ConnectOptions {
        self.options
    }
}

/// Worker-private UDP handles and active TCP connections, distinct from the passive
/// acceptor. Construction is resource-free; call `connect` only from worker
/// start/tick callbacks, never from master/configuration callbacks. Each attempt
/// owns its descriptor locally. After a pending poll, use [`Connecting::watch_io`]
/// to wait for a readiness event and arm the returned deadline.
/// Clones are handles to the same worker reactor. They do not duplicate sockets.
///
/// ```no_run
/// use aeg_maia::net::{ConnectOptions, ConnectRequest, Connector};
/// let request = ConnectRequest::new("127.0.0.1:443".parse()?, ConnectOptions::default());
/// let mut pending = Connector::new().connect(request)?;
/// // Call once per bounded worker tick, rather than spinning until completion.
/// if let Some(connection) = pending.poll()? {
///     assert!(connection.peer_addr()?.ip().is_loopback());
///     // Retain the connection in private module state for nonblocking I/O.
/// }
/// # Ok::<(), std::io::Error>(())
/// ```
#[derive(Clone, Debug, Default)]
pub struct Connector {
    pub(super) reactor: std::sync::Arc<std::sync::Mutex<ConnectionReactor>>,
    pub(super) udp: std::sync::Arc<[(super::ListenerBinding, super::DatagramSocket)]>,
}

impl Connector {
    pub fn new() -> Self {
        Self::default()
    }

    /// Attach an accepted connection without exposing or cloning its socket.
    /// Registration is idempotent on the same connector and may precede an
    /// in-place TLS upgrade. A second live reactor cannot own this connection.
    /// Call [`Connection::watch_io`] to receive readiness notifications.
    pub fn register_connection(&self, connection: &Connection) -> io::Result<()> {
        self.reactor
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .register(connection)
    }

    /// Maintain handshake deadlines and readiness interests, with no network I/O.
    pub fn service_connections(&self) -> io::Result<()> {
        #[cfg(windows)]
        return self.service_into(&mut super::Notifications::default());
        #[cfg(not(windows))]
        {
            let mut notifications = super::Notifications::default();
            let result = self
                .reactor
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .service(&mut notifications);
            notifications.deliver();
            result
        }
    }

    #[cfg(windows)]
    pub(crate) fn service_into(&self, notifications: &mut super::Notifications) -> io::Result<()> {
        let result = self
            .reactor
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .service(notifications);
        notifications.deliver();
        result
    }

    /// Dispatch at most 64 genuinely ready connections without blocking.
    /// Linux workers call this only after the nested epoll becomes readable.
    /// It is also an explicit portable event-loop entry point for tests.
    pub fn dispatch_network_events(&self) -> io::Result<usize> {
        #[cfg(windows)]
        return self.dispatch_into(&mut super::Notifications::default());
        #[cfg(not(windows))]
        {
            let mut notifications = super::Notifications::default();
            let result = self
                .reactor
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .dispatch(&mut notifications);
            notifications.deliver();
            result
        }
    }

    #[cfg(windows)]
    pub(crate) fn dispatch_into(
        &self,
        notifications: &mut super::Notifications,
    ) -> io::Result<usize> {
        let result = self
            .reactor
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .dispatch(notifications);
        notifications.deliver();
        result
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn reactor_fd(&self) -> io::Result<std::os::fd::RawFd> {
        self.reactor.lock().unwrap_or_else(|p| p.into_inner()).fd()
    }

    /// Notify the worker loop after posting background work to a module's
    /// own ready queue. All handles share a single wakeup source. Waking
    /// is nonblocking and does not itself schedule any module or connection.
    #[cfg(any(target_os = "linux", windows))]
    pub fn worker_waker(&self) -> io::Result<std::task::Waker> {
        self.reactor
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .worker_waker()
    }

    /// Initiate one numeric-address connection without waiting for the peer.
    pub fn connect(&self, request: ConnectRequest) -> io::Result<Connecting> {
        let deadline = Instant::now()
            .checked_add(request.options.timeout)
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidInput, "connect deadline overflow")
            })?;
        let address = request.endpoint.address();
        // socket2 sets Unix CLOEXEC / Windows noninheritability at creation.
        let socket = Socket::new(
            Domain::for_address(address),
            Type::STREAM,
            Some(Protocol::TCP),
        )?;
        // Must precede connect: even the very first system call cannot block.
        socket.set_nonblocking(true)?;
        if let Some(enabled) = request.options.tcp_nodelay {
            socket.set_tcp_nodelay(enabled)?;
        }
        match socket.connect(&address.into()) {
            Ok(()) => {}
            Err(error) if connect_pending(&error) => {}
            Err(error) => return Err(error), // RAII closes every failed socket.
        }
        Ok(Connecting {
            stream: Some(Connection::connected(socket.into())),
            deadline,
            reactor: self.reactor.clone(),
        })
    }
}

/// An owned in-flight connection. `None` means pending, `Some` transfers the
/// connection exactly once. Errors, cancellation, success, and drop close or
/// transfer ownership of the socket; polling a terminal attempt returns
/// `NotConnected`, never a second success. No raw socket escapes this API.
#[derive(Debug)]
#[must_use = "poll the attempt on worker ticks or drop/cancel it"]
pub struct Connecting {
    // A pending socket shares the normal one-shot readiness path. Only a
    // successful peer and SO_ERROR check can transfer the I/O capability.
    stream: Option<Connection>,
    deadline: Instant,
    pub(super) reactor: std::sync::Arc<std::sync::Mutex<ConnectionReactor>>,
}

impl Connecting {
    /// Subscribe to writability or a socket error once. Arm a timer at the
    /// returned deadline too. Poll on either notification and rearm if still
    /// pending. Cancellation drops the registration with the descriptor.
    pub fn watch_io(&mut self, waker: std::task::Waker) -> io::Result<Instant> {
        let connection = self.stream.as_mut().ok_or(io::ErrorKind::NotConnected)?;
        self.reactor
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .register(connection)?;
        connection.watch_io(waker);
        connection.set_interest_once(false, true);
        Ok(self.deadline)
    }

    /// Check progress once, without sleeping, spinning, or waiting for readiness.
    pub fn poll(&mut self) -> io::Result<Option<ConnectedConnection>> {
        self.poll_at(Instant::now())
    }

    /// Idempotently cancel this attempt, immediately closing its owned socket.
    pub fn cancel(&mut self) {
        self.stream = None;
    }

    fn poll_at(&mut self, now: Instant) -> io::Result<Option<ConnectedConnection>> {
        let stream = self.stream.as_ref().ok_or_else(|| {
            io::Error::new(io::ErrorKind::NotConnected, "connect attempt is terminal")
        })?;
        let result = {
            let state = stream.lock();
            // The reactor installs a watch after the poll that requested it.
            // A failed registration must survive both readiness and timeout.
            if let Err(error) = state.check_failure() {
                Err(error)
            } else if now >= self.deadline {
                Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "TCP connect timed out",
                ))
            } else {
                check_connected(state.socket().expect("active TCP attempt"))
            }
        };
        match result {
            Ok(false) => Ok(None),
            Ok(true) => {
                let mut connection = self.stream.take().unwrap();
                // A caller can also poll before its one-shot signal arrives.
                connection.set_interest(false, false);
                self.reactor
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .register(&connection)?;
                Ok(Some(connection))
            }
            Err(error) => {
                self.stream = None;
                Err(error)
            }
        }
    }
}

fn connect_pending(error: &io::Error) -> bool {
    if error.kind() == io::ErrorKind::WouldBlock || super::socket_interrupted(error) {
        return true;
    }
    #[cfg(unix)]
    {
        matches!(
            error.raw_os_error(),
            Some(libc::EINPROGRESS | libc::EALREADY)
        )
    }
    #[cfg(windows)]
    {
        // WSAEWOULDBLOCK, WSAEINPROGRESS, WSAEALREADY.
        matches!(error.raw_os_error(), Some(10035..=10037))
    }
    #[cfg(not(any(unix, windows)))]
    {
        false
    }
}

fn peer_pending(error: &io::Error) -> bool {
    error.kind() == io::ErrorKind::NotConnected || connect_pending(error)
}

fn check_connected(stream: &TcpStream) -> io::Result<bool> {
    let readiness = match sys::readiness(stream) {
        Ok(None) => return Ok(false),
        Ok(Some(readiness)) => readiness,
        Err(error) if super::socket_interrupted(&error) => return Ok(false),
        Err(error) => return Err(error),
    };
    // SO_ERROR alone is insufficient: it can be zero before connect completes,
    // and reading it clears a saved error. Only examine it after readiness and
    // require a real peer before reporting success. Errors terminalize the owner.
    if let Some(error) = stream.take_error()? {
        if connect_pending(&error) {
            return Ok(false);
        }
        return Err(error);
    }
    match stream.peer_addr() {
        Ok(_) => Ok(true),
        Err(error) if peer_pending(&error) && !readiness.closed => Ok(false),
        Err(error) if peer_pending(&error) => Err(io::Error::new(
            io::ErrorKind::ConnectionAborted,
            "socket closed before TCP connect completed",
        )),
        Err(error) => Err(error),
    }
}

struct Readiness {
    closed: bool,
}

#[cfg(unix)]
mod sys {
    use super::*;
    use std::os::fd::AsRawFd;

    pub(super) fn readiness(stream: &TcpStream) -> io::Result<Option<Readiness>> {
        let mut descriptor = libc::pollfd {
            fd: stream.as_raw_fd(),
            events: libc::POLLOUT,
            revents: 0,
        };
        // SAFETY: one initialized pollfd remains live, with an exact count.
        let result = unsafe { libc::poll(&mut descriptor, 1, 0) };
        if result < 0 {
            return Err(io::Error::last_os_error());
        }
        if descriptor.revents & libc::POLLNVAL != 0 {
            return Err(io::Error::from_raw_os_error(libc::EBADF));
        }
        Ok((result > 0).then_some(Readiness {
            closed: descriptor.revents & (libc::POLLERR | libc::POLLHUP) != 0,
        }))
    }
}

#[cfg(windows)]
mod sys {
    use super::*;
    use std::os::windows::io::AsRawSocket;
    use windows_sys::Win32::Networking::WinSock::{
        POLLERR, POLLHUP, POLLNVAL, POLLWRNORM, WSAENOTSOCK, WSAGetLastError, WSAPOLLFD, WSAPoll,
    };

    pub(super) fn readiness(stream: &TcpStream) -> io::Result<Option<Readiness>> {
        let mut descriptor = WSAPOLLFD {
            fd: stream.as_raw_socket() as _,
            events: POLLWRNORM,
            revents: 0,
        };
        // SAFETY: WSAPoll gets one valid, initialized descriptor; timeout zero
        // makes this call a readiness probe, never a blocking wait.
        let result = unsafe { WSAPoll(&mut descriptor, 1, 0) };
        if result < 0 {
            // SAFETY: thread-local Winsock error must be read immediately.
            return Err(io::Error::from_raw_os_error(unsafe { WSAGetLastError() }));
        }
        if descriptor.revents & POLLNVAL != 0 {
            return Err(io::Error::from_raw_os_error(WSAENOTSOCK));
        }
        Ok((result > 0).then_some(Readiness {
            closed: descriptor.revents & (POLLERR | POLLHUP) != 0,
        }))
    }
}

#[cfg(not(any(unix, windows)))]
mod sys {
    use super::*;

    pub(super) fn readiness(_: &TcpStream) -> io::Result<Option<Readiness>> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "TCP readiness backend unavailable",
        ))
    }
}

#[cfg(test)]
#[path = "connector_tests.rs"]
mod tests;
