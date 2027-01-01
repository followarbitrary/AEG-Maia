//! Declarative listeners and worker-private, nonblocking TCP, Unix stream and UDP capabilities.
//!
//! The master owns cross-worker listener setup, not all network descriptors.
//! Workers accept passive connections and initiate active connections through
//! [`Connector`]. Modules only request/poll connections and use bounded I/O.

mod connector;
mod datagram;
mod direct;
pub use direct::dispatch_ready;
#[cfg(any(target_os = "linux", target_os = "macos"))]
mod sendfile;
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub use sendfile::FileSender;
#[cfg(target_os = "linux")]
pub(crate) mod packet_info;
#[cfg(windows)]
#[path = "net/packet_info_windows.rs"]
pub(crate) mod packet_info;
#[cfg(target_os = "linux")]
pub(crate) use packet_info::bind_udp_group;
#[cfg(any(all(test, target_os = "linux"), windows))]
pub(crate) use packet_info::bind_udp_listener;
pub mod proxy_protocol;
pub mod quic;
mod reactor;
mod resolver;
pub mod tls;
pub mod udp;

pub use connector::{
    ConnectOptions, ConnectRequest, Connecting, Connector, RemoteEndpoint, UnixEndpoint,
};
pub use datagram::DatagramSocket;
pub use resolver::{ResolveWatch, Resolver};

use serde::{Deserialize, Serialize};
use socket2::Socket;
use std::io::{self, IoSlice, IoSliceMut, Read, Write};
use std::net::SocketAddr;
#[cfg(any(target_os = "linux", windows, test))]
use std::net::TcpStream;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::task::Waker;

/// A listener requested by a module, with a name local to that module.
///
/// Names must be nonempty, must not contain `::`, and must be unique within the
/// module. Addresses are numeric (no hostname resolution); port zero is rejected
/// by the registry. Unspecified IP addresses such as `0.0.0.0` are permitted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListenerSpec {
    pub name: String,
    pub address: SocketAddr,
}

/// A validated listener requirement routed to one module and one local name.
///
/// A socket address can have only one binding per transport (TCP or UDP).
/// Within an IP family, a wildcard binding also conflicts with any concrete IP
/// on that port. IPv4/IPv6 listeners are independent (the core uses IPV6_V6ONLY).
/// Shared-port routing and implicit round-robin dispatch are not supported.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListenerBinding {
    pub module: String,
    pub name: String,
    pub address: SocketAddr,
}

/// How the worker core established a business connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectionOrigin {
    Accepted,
    Connected,
}

/// Handshake metadata copied out without exposing a socket or TLS engine.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TlsHandshakeInfo {
    pub negotiated_alpn: Option<Vec<u8>>,
    /// SHA-256 of the authenticated inbound client's DER leaf certificate.
    /// Absent for anonymous clients and for outbound connections.
    pub client_cert_sha256: Option<[u8; 32]>,
    /// The immutable first incoming ClientHello, absent on outbound TLS.
    pub client_hello: Option<Arc<tls::hello::ClientHello>>,
    /// Incoming SNI or the outbound DNS name used for certificate verification.
    pub server_name: Option<String>,
    pub protocol_version: Option<u16>,
    pub cipher_suite: Option<u16>,
    pub resumed: bool,
}
#[derive(Debug, Clone)]
pub struct TlsFailure {
    pub kind: io::ErrorKind,
    pub message: String,
}
impl std::fmt::Display for TlsFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}
impl std::error::Error for TlsFailure {}
impl From<io::Error> for TlsFailure {
    fn from(e: io::Error) -> Self {
        Self::from(&e)
    }
}
impl From<&io::Error> for TlsFailure {
    fn from(e: &io::Error) -> Self {
        Self {
            kind: e.kind(),
            message: e.to_string(),
        }
    }
}

// Repeated observations of a terminal transport error must still distinguish
// resource pressure (e.g. ENOBUFS) from a peer failure of the same ErrorKind.
fn copy_io_error(error: &io::Error) -> io::Error {
    error
        .raw_os_error()
        .map(io::Error::from_raw_os_error)
        .unwrap_or_else(|| io::Error::new(error.kind(), error.to_string()))
}

pub(crate) fn socket_interrupted(error: &io::Error) -> bool {
    // std::io does not consistently map Winsock's WSAEINTR to Interrupted.
    #[cfg(windows)]
    if error.raw_os_error() == Some(windows_sys::Win32::Networking::WinSock::WSAEINTR) {
        return true;
    }
    error.kind() == io::ErrorKind::Interrupted
}

type HandshakeCallback = Box<dyn FnOnce(Result<TlsHandshakeInfo, TlsFailure>) + Send + 'static>;
type Completion = (
    Arc<AtomicBool>,
    HandshakeCallback,
    Result<TlsHandshakeInfo, TlsFailure>,
);
// Queue one Arc per wake. All generations of a socket's watch share the
// cancellation flag so closing it suppresses even a previous owner's wakes.
struct IoWatch {
    cancellation: Arc<AtomicBool>,
    waker: Waker,
}
#[derive(Default)]
pub(crate) struct Notifications {
    handshakes: Vec<Completion>,
    ready: Vec<Arc<IoWatch>>,
    #[cfg(target_os = "linux")]
    direct: direct::Batch,
    #[cfg(target_os = "linux")]
    ready_limit: usize,
}
impl Notifications {
    // Both kinds of user code may reenter the connector. Never invoke them with
    // the connection or reactor locked.
    fn deliver(&mut self) {
        self.deliver_handshakes();
        self.deliver_ready();
    }

    fn deliver_handshakes(&mut self) {
        for (cancelled, callback, outcome) in self.handshakes.drain(..) {
            if !cancelled.load(Ordering::Acquire) {
                callback(outcome);
            }
        }
    }

    fn deliver_ready(&mut self) {
        for watch in self.ready.drain(..) {
            if !watch.cancellation.load(Ordering::Acquire) {
                watch.waker.wake_by_ref();
            }
        }
        // A burst of expired TLS handshakes can exceed the normal dispatch
        // batch. Do not let its peak allocation persist in the worker.
        if self.handshakes.capacity() > reactor::DISPATCH_BUDGET {
            self.handshakes = Vec::new();
        }
        #[cfg(target_os = "linux")]
        let limit = self.ready_limit.max(reactor::DISPATCH_BUDGET);
        #[cfg(not(target_os = "linux"))]
        let limit = reactor::DISPATCH_BUDGET;
        if self.ready.capacity() > limit {
            self.ready = Vec::new();
        }
    }

    #[cfg(target_os = "linux")]
    fn deliver_network(&mut self, count: usize) {
        // Handshake completions are user callbacks, not socket wakers.
        self.deliver_handshakes();
        self.ready_limit = self.ready_limit.max(count.next_power_of_two());
        let mut batch = std::mem::take(&mut self.direct);
        batch.capture(|| self.deliver_ready());
        self.direct = batch;
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn dispatch_modules(
        &mut self,
        registry: &crate::module::Registry,
        ctx: &crate::module::WorkerContext,
    ) -> Result<(), String> {
        self.direct.visit(|name, ids| {
            let module = registry
                .modules()
                .iter()
                .find(|m| m.name() == name)
                .ok_or_else(|| format!("unknown network module {name}"))?;
            module.on_network_ready(ids, ctx)
        })
    }
}
// Pin sockets during Windows polling and off-thread file sends without
// holding the reactor lock or exposing a raw socket to a module.
struct TransportSocket {
    inner: Arc<Socket>,
    tcp: bool,
}
impl TransportSocket {
    // socket2 passes the entire vector to recvmsg/sendmsg. Like TcpStream,
    // submit a legal prefix so oversized requests can make partial progress.
    fn iov_count(len: usize) -> usize {
        #[cfg(target_os = "linux")]
        let len = len.min(libc::UIO_MAXIOV as usize);
        #[cfg(target_os = "macos")]
        let len = len.min(libc::IOV_MAX as usize);
        len
    }
    fn peek_byte(&self) -> io::Result<usize> {
        self.peek(&mut [std::mem::MaybeUninit::uninit()])
    }
    fn tcp_socket(&self) -> io::Result<&Arc<Socket>> {
        if !self.tcp {
            return Err(io::ErrorKind::Unsupported.into());
        }
        Ok(&self.inner)
    }
}
impl std::ops::Deref for TransportSocket {
    type Target = Socket;
    fn deref(&self) -> &Socket {
        &self.inner
    }
}
impl Read for TransportSocket {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.inner.as_ref().read(buf)
    }
    fn read_vectored(&mut self, bufs: &mut [IoSliceMut<'_>]) -> io::Result<usize> {
        let count = Self::iov_count(bufs.len());
        self.inner.as_ref().read_vectored(&mut bufs[..count])
    }
}
impl Write for TransportSocket {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.inner.as_ref().write(buf)
    }
    fn write_vectored(&mut self, bufs: &[IoSlice<'_>]) -> io::Result<usize> {
        let count = Self::iov_count(bufs.len());
        self.inner.as_ref().write_vectored(&bufs[..count])
    }
    fn flush(&mut self) -> io::Result<()> {
        self.inner.as_ref().flush()
    }
}

enum Transport {
    Plain(TransportSocket),
    Tls(Box<tls::TlsStream<TransportSocket>>),
}
pub(super) struct ConnectionState {
    transport: Option<Transport>,
    registration: Option<reactor::Registration>,
    watch: Option<Arc<IoWatch>>,
    plain_interest: (bool, bool),
    plain_once: bool,
    write_shutdown: bool,
    #[cfg(target_os = "linux")]
    read_drained: bool,
    #[cfg(target_os = "linux")]
    terminal_edge: bool,
    callback: Option<HandshakeCallback>,
    outcome: Option<Result<TlsHandshakeInfo, TlsFailure>>,
    failure: Option<io::Error>,
    callback_registered: bool,
    cancelled: bool,
    cancellation: Arc<AtomicBool>,
}
impl ConnectionState {
    fn changed(&self) {
        if let Some(registration) = &self.registration {
            registration.mark();
        }
    }
    fn handshake_deadline(&self) -> Option<std::time::Instant> {
        match &self.transport {
            Some(Transport::Tls(s)) if self.failure.is_none() => s.handshake_deadline(),
            _ => None,
        }
    }
    fn socket(&self) -> Option<&TransportSocket> {
        match self.transport.as_ref()? {
            Transport::Plain(s) => Some(s),
            Transport::Tls(s) => Some(s.get_ref()),
        }
    }
    fn check_failure(&self) -> io::Result<()> {
        match &self.failure {
            Some(e) => Err(copy_io_error(e)),
            None => Ok(()),
        }
    }
    fn idle_transport(&mut self) -> bool {
        #[cfg(target_os = "linux")]
        if self.terminal_edge {
            return false;
        }
        if self.cancelled || self.write_shutdown || self.failure.is_some() {
            return false;
        }
        let socket = match &mut self.transport {
            Some(Transport::Plain(socket)) => socket,
            Some(Transport::Tls(stream)) => {
                if !stream.idle_client() {
                    return false;
                }
                stream.get_ref()
            }
            None => return false,
        };
        matches!(socket.peek_byte(), Err(e) if e.kind() == io::ErrorKind::WouldBlock)
    }
    fn info(&self) -> Option<TlsHandshakeInfo> {
        match self.transport.as_ref()? {
            Transport::Tls(s) if !s.is_handshaking() && self.failure.is_none() => {
                // The immutable handshake snapshot already includes the client
                // fingerprint. Reuse it for callbacks and protocol consumers.
                if let Some(Ok(info)) = &self.outcome {
                    return Some(info.clone());
                }
                Some(TlsHandshakeInfo {
                    negotiated_alpn: s.negotiated_alpn().map(|a| a.to_vec()),
                    client_hello: s.shared_client_hello(),
                    client_cert_sha256: s.client_cert_sha256(),
                    server_name: s.server_name().map(str::to_owned),
                    protocol_version: s.protocol_version(),
                    cipher_suite: s.cipher_suite(),
                    resumed: s.resumed(),
                })
            }
            _ => None,
        }
    }
    fn advance(&mut self, ready: bool, notifications: &mut Notifications) -> bool {
        if self.cancelled {
            return false;
        }
        let mut retry = false;
        // The reactor reconciles interests before delivering notifications.
        if ready && self.plain_once {
            self.plain_interest = (false, false);
        }
        let mut notify = ready;
        if self.failure.is_none() {
            if let Some(Transport::Tls(tls)) = &mut self.transport {
                let result = if ready {
                    tls.poll_bounded().map(|again| retry = again)
                } else {
                    tls.check_timeout()
                };
                if let Err(error) = result {
                    // Stop the failed transport immediately but retain TLS/ClientHello metadata.
                    let _ = tls.get_ref().shutdown(std::net::Shutdown::Both);
                    self.failure = Some(error);
                    notify = true;
                }
            }
        }
        if self.outcome.is_none() {
            if let Some(error) = &self.failure {
                self.outcome = Some(Err(error.into()));
            } else if let Some(info) = self.info() {
                self.outcome = Some(Ok(info));
            }
        }
        if let Some(outcome) = &self.outcome {
            if let Some(callback) = self.callback.take() {
                notifications.handshakes.push((
                    self.cancellation.clone(),
                    callback,
                    outcome.clone(),
                ));
            }
        }
        if notify {
            self.notify_ready(notifications);
        }
        retry
    }
    fn notify_ready(&self, notifications: &mut Notifications) {
        if let Some(watch) = &self.watch {
            notifications.ready.push(watch.clone());
        }
    }
    fn interest(&self) -> (bool, bool) {
        if self.cancelled || self.failure.is_some() {
            return (false, false);
        }
        match &self.transport {
            Some(Transport::Tls(s)) => (s.wants_read(), s.wants_write()),
            Some(Transport::Plain(_)) => self.plain_interest,
            None => (false, false),
        }
    }
}
/// Owned TCP or Unix stream capability. TLS upgrades replace its internal Read/Write dispatch.
/// The reactor retains only Weak state; neither socket extraction nor cloning is exposed.
pub struct Connection {
    state: std::sync::Arc<std::sync::Mutex<ConnectionState>>,
    origin: ConnectionOrigin,
}
impl std::fmt::Debug for Connection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Connection")
            .field("origin", &self.origin)
            .field("tls", &self.is_tls())
            .finish_non_exhaustive()
    }
}
pub type AcceptedConnection = Connection;
pub type ConnectedConnection = Connection;
impl Connection {
    fn from_stream(stream: Socket, origin: ConnectionOrigin, tcp: bool) -> Self {
        let stream = TransportSocket {
            inner: Arc::new(stream),
            tcp,
        };
        Self {
            origin,
            state: std::sync::Arc::new(std::sync::Mutex::new(ConnectionState {
                transport: Some(Transport::Plain(stream)),
                registration: None,
                watch: None,
                plain_interest: (false, false),
                plain_once: false,
                write_shutdown: false,
                #[cfg(target_os = "linux")]
                read_drained: false,
                #[cfg(target_os = "linux")]
                terminal_edge: false,
                callback: None,
                outcome: None,
                failure: None,
                callback_registered: false,
                cancelled: false,
                cancellation: Default::default(),
            })),
        }
    }
    #[cfg(any(target_os = "linux", windows, test))]
    pub(crate) fn new(stream: TcpStream) -> Self {
        Self::from_stream(stream.into(), ConnectionOrigin::Accepted, true)
    }
    fn connected(stream: Socket, tcp: bool) -> Self {
        Self::from_stream(stream, ConnectionOrigin::Connected, tcp)
    }
    fn lock(&self) -> std::sync::MutexGuard<'_, ConnectionState> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }
    pub fn origin(&self) -> ConnectionOrigin {
        self.origin
    }
    /// Arrange readiness notifications (edge-triggered on Linux) after registration with the worker
    /// connector. Plain connections start read-only. TLS derives its interests
    /// from the engine and also wakes on handshake failure without socket I/O.
    /// The waker runs outside core locks and should enqueue bounded module work.
    pub fn watch_io(&mut self, waker: Waker) {
        Self::install_watch(self.lock(), waker);
    }

    /// Hand an idle connection to a new I/O owner only if a nonblocking
    /// peek finds no EOF, errors or data, including buffered TLS records.
    /// A failed check leaves the previous watch and any queued bytes intact.
    /// The caller must independently verify application framing before reuse.
    pub fn try_watch_idle(&mut self, waker: Waker) -> bool {
        let mut state = self.lock();
        if !state.idle_transport() {
            return false;
        }
        Self::install_watch(state, waker);
        true
    }

    fn install_watch(mut state: std::sync::MutexGuard<'_, ConnectionState>, waker: Waker) {
        // Pooled sockets change owners twice per exchange. Reuse private
        // storage, but never redirect a notification already queued for
        // the previous owner. Both paths drop user wakers after unlocking.
        let previous = if let Some(slot) = state.watch.as_mut().and_then(Arc::get_mut) {
            (Some(std::mem::replace(&mut slot.waker, waker)), None)
        } else {
            let watch = Arc::new(IoWatch {
                cancellation: state.cancellation.clone(),
                waker,
            });
            (None, state.watch.replace(watch))
        };
        // The reactor reads the current waker at dispatch. Handing a pooled
        // socket to a new owner need not queue another interest update.
        let already_readable = matches!(state.transport, Some(Transport::Plain(_)))
            && state.plain_interest == (true, false);
        state.plain_interest = (true, false);
        state.plain_once = false;
        if !already_readable {
            state.changed();
        }
        drop(state);
        drop(previous);
    }

    /// Linux readiness is edge-triggered. Drain to WouldBlock or explicitly
    /// reschedule unfinished I/O before yielding. Arm writable only when blocked
    /// on a write, since a socket with send space is continuously writable.
    /// TLS ciphertext interests remain under reactor control.
    pub fn set_interest(&mut self, readable: bool, writable: bool) {
        self.set_plain_interest(readable, writable, false);
    }

    /// Disarm the plaintext socket on the first readiness notification.
    /// Use when a consumer may be paused by another socket's backpressure.
    /// Rearm after retrying I/O. TLS keeps its engine-driven interests.
    pub fn set_interest_once(&mut self, readable: bool, writable: bool) {
        self.set_plain_interest(readable, writable, true);
    }

    fn set_plain_interest(&mut self, readable: bool, writable: bool, once: bool) {
        let mut state = self.lock();
        if !matches!(state.transport, Some(Transport::Plain(_))) {
            return;
        }
        state.plain_once = once;
        let interest = (readable, writable && !state.write_shutdown);
        if state.plain_interest != interest {
            state.plain_interest = interest;
            state.changed();
        }
    }

    /// The remote IP address, or `Unsupported` for a Unix stream.
    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        self.lock()
            .socket()
            .ok_or_else(|| io::Error::from(io::ErrorKind::NotConnected))?
            .peer_addr()?
            .as_socket()
            .ok_or_else(|| io::ErrorKind::Unsupported.into())
    }
    /// The local IP address, or `Unsupported` for a Unix stream.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.lock()
            .socket()
            .ok_or_else(|| io::Error::from(io::ErrorKind::NotConnected))?
            .local_addr()?
            .as_socket()
            .ok_or_else(|| io::ErrorKind::Unsupported.into())
    }
    /// Change TCP_NODELAY on this connection without exposing the socket.
    /// Accepted sockets keep their OS defaults until their module opts in.
    /// Returns `Unsupported` for a Unix stream.
    pub fn set_tcp_nodelay(&self, enabled: bool) -> io::Result<()> {
        self.lock()
            .socket()
            .ok_or_else(|| io::Error::from(io::ErrorKind::NotConnected))?
            .tcp_socket()?
            .set_tcp_nodelay(enabled)
    }
    /// Check for a pending plain-stream transport error without consuming
    /// application bytes. A peer's orderly write shutdown is not an error.
    /// Preserve observed transport errors for later reads and writes.
    pub fn check_plain_error(&self) -> io::Result<()> {
        let mut state = self.lock();
        state.check_failure()?;
        let Some(Transport::Plain(socket)) = &state.transport else {
            return Err(io::ErrorKind::Unsupported.into());
        };
        let error = socket.take_error()?;
        // Winsock can report a reset on recv while SO_ERROR is still zero.
        // MSG_PEEK leaves early data queued and returns Ok(0) on a clean FIN.
        #[cfg(windows)]
        let error = error.or_else(|| {
            socket
                .peek_byte()
                .err()
                .filter(|e| e.kind() != io::ErrorKind::WouldBlock && !socket_interrupted(e))
        });
        if let Some(error) = error {
            state.failure = Some(error);
            state.changed();
        }
        state.check_failure()
    }
    /// Finish the write half of a plain stream, keeping reads and their
    /// readiness notifications active. Drain application buffers and
    /// release any reserved file sender first.
    /// Repeated calls are harmless. TLS streams require [`Self::send_close_notify`].
    pub fn shutdown_write(&self) -> io::Result<()> {
        let mut state = self.lock();
        if state.write_shutdown {
            return Ok(());
        }
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        state.check_no_file_sender()?;
        match &state.transport {
            Some(Transport::Plain(socket)) => socket.shutdown(std::net::Shutdown::Write)?,
            Some(Transport::Tls(_)) => return Err(io::ErrorKind::Unsupported.into()),
            None => return Err(io::ErrorKind::NotConnected.into()),
        }
        state.write_shutdown = true;
        if state.plain_interest.1 {
            state.plain_interest.1 = false;
            state.changed();
        }
        Ok(())
    }
    /// Create the per-connection TLS engine after admission using the
    /// worker's prepared server policy. No file access or registry lookup.
    pub fn start_tls_context(&mut self, context: &tls::TcpTlsContext) -> io::Result<()> {
        self.start_tls_server(
            context.server_config().clone(),
            std::time::Duration::from_millis(context.handshake_timeout_ms()),
        )
    }

    /// Upgrade in place before any application I/O; register with the worker connector.
    pub fn start_tls_server(
        &mut self,
        config: std::sync::Arc<tls::rustls::ServerConfig>,
        timeout: std::time::Duration,
    ) -> io::Result<()> {
        self.start_tls(timeout, |socket| {
            tls::TlsStream::new(socket, config, timeout)
        })
    }

    /// Create a fresh client handshake from a worker-local TCP context.
    /// The caller may shorten the timeout to the remaining connection budget.
    pub fn start_tls_client_context(
        &mut self,
        context: &tls::TcpClientTlsContext,
        timeout: std::time::Duration,
    ) -> io::Result<()> {
        self.start_tls_client(
            context.client_config().clone(),
            context.server_name().clone(),
            timeout,
        )
    }

    /// Upgrade an outbound TCP connection before writing application data.
    /// The connector already registered the socket. Its reactor sends the
    /// ClientHello and validates the peer against the supplied name and config.
    /// Use `watch_io` for notifications and `tls_ready` to check the result.
    pub fn start_tls_client(
        &mut self,
        config: Arc<tls::rustls::ClientConfig>,
        server_name: tls::rustls::pki_types::ServerName<'static>,
        timeout: std::time::Duration,
    ) -> io::Result<()> {
        self.start_tls(timeout, |socket| {
            tls::TlsStream::new_client(socket, config, server_name, timeout)
        })
    }

    fn start_tls(
        &mut self,
        timeout: std::time::Duration,
        build: impl FnOnce(TransportSocket) -> io::Result<tls::TlsStream<TransportSocket>>,
    ) -> io::Result<()> {
        let mut state = self.lock();
        if state.write_shutdown || !matches!(state.transport, Some(Transport::Plain(_))) {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "connection already upgraded or closed",
            ));
        }
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        state.check_no_file_sender()?;
        if timeout.is_zero() || std::time::Instant::now().checked_add(timeout).is_none() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid TLS timeout",
            ));
        }
        let Some(Transport::Plain(socket)) = state.transport.take() else {
            unreachable!()
        };
        state.changed();
        match build(socket) {
            Ok(tls) => {
                state.transport = Some(Transport::Tls(Box::new(tls)));
                Ok(())
            }
            Err(error) => {
                state.failure = Some(copy_io_error(&error));
                Err(error)
            }
        }
    }
    /// Register one completion callback. Execution is deferred to reactor service, outside locks.
    /// Dropping the connection cancels callbacks that have not begun, including queued ones.
    pub fn on_tls_handshake(
        &mut self,
        callback: impl FnOnce(Result<TlsHandshakeInfo, TlsFailure>) + Send + 'static,
    ) -> io::Result<()> {
        let mut state = self.lock();
        if !matches!(state.transport, Some(Transport::Tls(_))) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "connection is not TLS",
            ));
        }
        if state.callback_registered {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "handshake callback already registered",
            ));
        }
        state.callback_registered = true;
        state.callback = Some(Box::new(callback));
        state.changed();
        Ok(())
    }
    pub fn is_tls(&self) -> bool {
        matches!(self.lock().transport, Some(Transport::Tls(_)))
    }
    /// False after success or failure; failed Read/Write/flush return the sticky error.
    pub fn is_handshaking(&self) -> bool {
        let state = self.lock();
        state.failure.is_none()
            && matches!(&state.transport, Some(Transport::Tls(s)) if s.is_handshaking())
    }
    /// Return false while the handshake is pending, true on success, or the
    /// sticky failure (including timeout). Plain streams are invalid input.
    /// This checks the deadline without driving any network I/O.
    pub fn tls_ready(&self) -> io::Result<bool> {
        let mut state = self.lock();
        state.check_failure()?;
        match &mut state.transport {
            Some(Transport::Tls(stream)) => {
                stream.check_timeout()?;
                Ok(!stream.is_handshaking())
            }
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "connection is not TLS",
            )),
        }
    }

    /// A Linux stream short read exhausted that edge. A coalesced close/error
    /// or any subsequent readiness notification requires a fresh read.
    #[cfg(target_os = "linux")]
    pub fn can_park_read(&self) -> bool {
        let state = self.lock();
        state.read_drained
            && state.plain_interest.0
            && state.registration.is_some()
            && !state.terminal_edge
            && state.failure.is_none()
            && matches!(state.transport, Some(Transport::Plain(_)))
    }

    /// Check the transport before returning a fully framed response to
    /// an idle pool. Checkout must still verify that the socket is idle.
    pub fn can_pool(&self, tls: bool) -> bool {
        let mut state = self.lock();
        #[cfg(target_os = "linux")]
        if state.terminal_edge {
            return false;
        }
        if tls {
            matches!(state.transport, Some(Transport::Tls(_))) && state.idle_transport()
        } else {
            !state.write_shutdown
                && state.failure.is_none()
                && matches!(state.transport, Some(Transport::Plain(_)))
        }
    }

    /// Snapshot whether an outbound TLS client has no pending data, partial
    /// records or shutdown. A single nonblocking peek checks for unread wire
    /// bytes or EOF. The caller must also verify application framing and check
    /// again before assigning an idle socket to a new exchange.
    pub fn is_reusable_tls(&self) -> bool {
        let mut state = self.lock();
        matches!(state.transport, Some(Transport::Tls(_))) && state.idle_transport()
    }

    pub fn tls_info(&self) -> Option<TlsHandshakeInfo> {
        self.lock().info()
    }
    /// Share the captured hello even if the TLS handshake subsequently failed.
    pub fn client_hello(&self) -> Option<Arc<tls::hello::ClientHello>> {
        match &self.lock().transport {
            Some(Transport::Tls(s)) => s.shared_client_hello(),
            _ => None,
        }
    }
    pub fn io_progress(&self) -> u64 {
        match &self.lock().transport {
            Some(Transport::Tls(s)) => s.io_progress(),
            _ => 0,
        }
    }
    /// Wrapping count of ciphertext bytes written to the TLS socket. Plain
    /// connections return zero and report progress directly through Write.
    pub fn tls_write_progress(&self) -> u64 {
        match &self.lock().transport {
            Some(Transport::Tls(s)) => s.write_progress(),
            _ => 0,
        }
    }
    /// Whether the TLS engine has authenticated data ready for an application
    /// read. Inspecting the queue neither consumes bytes nor drives the socket.
    pub fn has_tls_plaintext(&self) -> bool {
        match &mut self.lock().transport {
            Some(Transport::Tls(s)) => s.has_plaintext(),
            _ => false,
        }
    }
    pub fn wants_write(&self) -> bool {
        self.lock().interest().1
    }
    /// Queue a close-notify without socket I/O. Retain the connection until flush succeeds.
    pub fn send_close_notify(&mut self) {
        let mut state = self.lock();
        if let Some(Transport::Tls(s)) = &mut state.transport {
            s.send_close_notify();
            state.changed();
        }
    }
}
impl Drop for Connection {
    fn drop(&mut self) {
        let (callback, transport, watch) = {
            let mut state = self.lock();
            state.cancelled = true;
            state.changed();
            state
                .cancellation
                .store(true, std::sync::atomic::Ordering::Release);
            (
                state.callback.take(),
                state.transport.take(),
                state.watch.take(),
            )
        };
        // Captured callback objects may themselves reenter a connector or drop connections.
        drop(callback);
        drop(watch);
        drop(transport);
    }
}
impl Read for Connection {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let mut state = self.lock();
        state.check_failure()?;
        match &mut state.transport {
            Some(Transport::Plain(s)) => {
                let result = s.read(buf);
                #[cfg(target_os = "linux")]
                {
                    // Only stream sockets have the short-read guarantee.
                    state.read_drained = matches!(result, Ok(n) if n != 0 && n < buf.len());
                }
                result
            }
            Some(Transport::Tls(s)) => {
                let result = s.read(buf);
                state.changed();
                result
            }
            None => Err(io::ErrorKind::NotConnected.into()),
        }
    }
    fn read_vectored(&mut self, bufs: &mut [IoSliceMut<'_>]) -> io::Result<usize> {
        let mut state = self.lock();
        state.check_failure()?;
        match &mut state.transport {
            Some(Transport::Plain(s)) => {
                let result = s.read_vectored(bufs);
                #[cfg(target_os = "linux")]
                {
                    state.read_drained = false;
                }
                result
            }
            Some(Transport::Tls(s)) => {
                let result = s.read_vectored(bufs);
                state.changed();
                result
            }
            None => Err(io::ErrorKind::NotConnected.into()),
        }
    }
}
impl Write for Connection {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let mut state = self.lock();
        state.check_failure()?;
        match &mut state.transport {
            Some(Transport::Plain(s)) => s.write(buf),
            Some(Transport::Tls(s)) => {
                let result = s.write(buf);
                state.changed();
                result
            }
            None => Err(io::ErrorKind::NotConnected.into()),
        }
    }
    fn write_vectored(&mut self, bufs: &[IoSlice<'_>]) -> io::Result<usize> {
        let mut state = self.lock();
        state.check_failure()?;
        match &mut state.transport {
            Some(Transport::Plain(s)) => s.write_vectored(bufs),
            Some(Transport::Tls(s)) => {
                let result = s.write_vectored(bufs);
                state.changed();
                result
            }
            None => Err(io::ErrorKind::NotConnected.into()),
        }
    }
    fn flush(&mut self) -> io::Result<()> {
        let mut state = self.lock();
        state.check_failure()?;
        match &mut state.transport {
            Some(Transport::Plain(s)) => s.flush(),
            Some(Transport::Tls(s)) => s.flush(),
            None => Err(io::ErrorKind::NotConnected.into()),
        }
    }
}

#[cfg(test)]
#[path = "net/reactor_tests.rs"]
mod reactor_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;
    use std::time::Duration;

    #[test]
    fn listener_contracts_round_trip_and_require_numeric_addresses() {
        let spec = ListenerSpec {
            name: "http".into(),
            address: "127.0.0.1:8080".parse().unwrap(),
        };
        let encoded = serde_json::to_string(&spec).unwrap();
        assert_eq!(
            serde_json::from_str::<ListenerSpec>(&encoded).unwrap(),
            spec
        );
        let binding = ListenerBinding {
            module: "web".into(),
            name: spec.name,
            address: spec.address,
        };
        let encoded = serde_json::to_string(&binding).unwrap();
        assert_eq!(
            serde_json::from_str::<ListenerBinding>(&encoded).unwrap(),
            binding
        );
        assert!(
            serde_json::from_str::<ListenerSpec>(r#"{"name":"http","address":"localhost:8080"}"#)
                .is_err()
        );
    }

    #[test]
    fn accepted_connection_preserves_addresses_and_nonblocking_io() {
        // Only the test core creates sockets; modules see the wrapper alone.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let (stream, peer) = listener.accept().unwrap();
        stream.set_nonblocking(true).unwrap();
        let mut connection = AcceptedConnection::new(stream);
        assert_eq!(connection.origin(), ConnectionOrigin::Accepted);
        assert_eq!(connection.peer_addr().unwrap(), peer);
        assert_eq!(
            connection.peer_addr().unwrap(),
            client.local_addr().unwrap()
        );
        assert_eq!(
            connection.local_addr().unwrap(),
            client.peer_addr().unwrap()
        );
        let mut byte = [0; 1];
        assert_eq!(
            connection.read(&mut byte).unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        connection.write_all(b"hello").unwrap();
        connection.flush().unwrap();
        let mut message = [0; 5];
        client.read_exact(&mut message).unwrap();
        assert_eq!(&message, b"hello");

        client.write_all(b"world").unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        let mut received = Vec::new();
        while received.len() < 5 {
            match connection.read(&mut message) {
                Ok(0) => panic!("connection closed before the request arrived"),
                Ok(count) => received.extend_from_slice(&message[..count]),
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    assert!(std::time::Instant::now() < deadline, "request timed out");
                    std::thread::yield_now();
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => panic!("request read failed: {error}"),
            }
        }
        assert_eq!(received, b"world");
    }
}
