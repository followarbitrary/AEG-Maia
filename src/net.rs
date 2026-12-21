//! Declarative listeners and worker-private, nonblocking TCP and UDP capabilities.
//!
//! The master owns cross-worker listener setup, not all network descriptors.
//! Workers accept passive connections and initiate active connections through
//! [`Connector`]. Modules only request/poll connections and use bounded I/O.

mod connector;
mod datagram;
#[cfg(any(target_os = "linux", target_os = "macos"))]
mod sendfile;
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub use sendfile::FileSender;
#[cfg(target_os = "linux")]
mod packet_info;
#[cfg(windows)]
#[path = "net/packet_info_windows.rs"]
mod packet_info;
#[cfg(any(target_os = "linux", windows))]
pub(crate) use packet_info::bind_udp_listener;
pub mod quic;
mod reactor;
mod resolver;
pub mod tls;

pub use connector::{ConnectOptions, ConnectRequest, Connecting, Connector, RemoteEndpoint};
pub use datagram::DatagramSocket;
pub use resolver::{ResolveWatch, Resolver};

use serde::{Deserialize, Serialize};
use std::io::{self, IoSlice, IoSliceMut, Read, Write};
use std::net::{SocketAddr, TcpStream};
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
#[derive(Default)]
pub(crate) struct Notifications {
    handshakes: Vec<Completion>,
    ready: Vec<(Arc<AtomicBool>, Arc<Waker>)>,
}
impl Notifications {
    // Both kinds of user code may reenter the connector. Never invoke them with
    // the connection or reactor locked.
    #[cfg(not(windows))]
    fn deliver(self) {
        for (cancelled, callback, outcome) in self.handshakes {
            if !cancelled.load(Ordering::Acquire) {
                callback(outcome);
            }
        }
        for (cancelled, waker) in self.ready {
            if !cancelled.load(Ordering::Acquire) {
                waker.wake_by_ref();
            }
        }
    }

    #[cfg(windows)]
    fn deliver(&mut self) {
        for (cancelled, callback, outcome) in self.handshakes.drain(..) {
            if !cancelled.load(Ordering::Acquire) {
                callback(outcome);
            }
        }
        for (cancelled, waker) in self.ready.drain(..) {
            if !cancelled.load(Ordering::Acquire) {
                waker.wake_by_ref();
            }
        }
        // A burst of expired TLS handshakes can exceed the normal dispatch
        // batch. Do not let its peak allocation persist in a Windows worker.
        if self.handshakes.capacity() > reactor::DISPATCH_BUDGET {
            self.handshakes = Vec::new();
        }
        if self.ready.capacity() > reactor::DISPATCH_BUDGET {
            self.ready = Vec::new();
        }
    }
}
// Pin sockets during Windows polling and off-thread file sends without
// holding the reactor lock or exposing a raw socket to a module.
struct TransportSocket(Arc<TcpStream>);
impl std::ops::Deref for TransportSocket {
    type Target = TcpStream;
    fn deref(&self) -> &TcpStream {
        &self.0
    }
}
impl Read for TransportSocket {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.0.as_ref().read(buf)
    }
    fn read_vectored(&mut self, bufs: &mut [IoSliceMut<'_>]) -> io::Result<usize> {
        self.0.as_ref().read_vectored(bufs)
    }
}
impl Write for TransportSocket {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.as_ref().write(buf)
    }
    fn write_vectored(&mut self, bufs: &[IoSlice<'_>]) -> io::Result<usize> {
        self.0.as_ref().write_vectored(bufs)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.0.as_ref().flush()
    }
}

enum Transport {
    Plain(TransportSocket),
    Tls(Box<tls::TlsStream<TransportSocket>>),
}
pub(super) struct ConnectionState {
    transport: Option<Transport>,
    registration: Option<reactor::Registration>,
    waker: Option<Arc<Waker>>,
    plain_interest: (bool, bool),
    plain_once: bool,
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
    fn info(&self) -> Option<TlsHandshakeInfo> {
        match self.transport.as_ref()? {
            Transport::Tls(s) if !s.is_handshaking() && self.failure.is_none() => {
                Some(TlsHandshakeInfo {
                    negotiated_alpn: s.negotiated_alpn().map(|a| a.to_vec()),
                    client_hello: s.shared_client_hello(),
                    server_name: s.server_name().map(str::to_owned),
                    protocol_version: s.protocol_version(),
                    cipher_suite: s.cipher_suite(),
                    resumed: s.resumed(),
                })
            }
            _ => None,
        }
    }
    fn advance(&mut self, ready: bool, notifications: &mut Notifications) {
        if self.cancelled {
            return;
        }
        // The reactor reconciles interests before delivering notifications.
        if ready && self.plain_once {
            self.plain_interest = (false, false);
        }
        let mut notify = ready;
        if self.failure.is_none() {
            if let Some(Transport::Tls(tls)) = &mut self.transport {
                let result = if ready {
                    tls.poll_io()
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
            if let Some(waker) = &self.waker {
                notifications
                    .ready
                    .push((self.cancellation.clone(), waker.clone()));
            }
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
/// Owned TCP capability. TLS upgrades replace its internal Read/Write dispatch.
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
    fn from_stream(stream: TcpStream, origin: ConnectionOrigin) -> Self {
        let stream = TransportSocket(Arc::new(stream));
        Self {
            origin,
            state: std::sync::Arc::new(std::sync::Mutex::new(ConnectionState {
                transport: Some(Transport::Plain(stream)),
                registration: None,
                waker: None,
                plain_interest: (false, false),
                plain_once: false,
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
        Self::from_stream(stream, ConnectionOrigin::Accepted)
    }
    fn connected(stream: TcpStream) -> Self {
        Self::from_stream(stream, ConnectionOrigin::Connected)
    }
    fn lock(&self) -> std::sync::MutexGuard<'_, ConnectionState> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }
    pub fn origin(&self) -> ConnectionOrigin {
        self.origin
    }
    /// Arrange level-triggered notifications after registration with the worker
    /// connector. Plain connections start read-only. TLS derives its interests
    /// from the engine and also wakes on handshake failure without socket I/O.
    /// The waker runs outside core locks and should enqueue bounded module work.
    pub fn watch_io(&mut self, waker: Waker) {
        let mut state = self.lock();
        // Pooled sockets change owners twice per exchange. Reuse private
        // storage, but never redirect a notification already queued for
        // the previous owner. Both paths drop user wakers after unlocking.
        let previous = if let Some(slot) = state.waker.as_mut().and_then(Arc::get_mut) {
            (Some(std::mem::replace(slot, waker)), None)
        } else {
            (None, state.waker.replace(Arc::new(waker)))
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

    /// Change the plaintext socket interests. Arm writable only when blocked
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
        let interest = (readable, writable);
        if state.plain_interest != interest {
            state.plain_interest = interest;
            state.changed();
        }
    }

    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        self.lock()
            .socket()
            .ok_or_else(|| io::Error::from(io::ErrorKind::NotConnected))?
            .peer_addr()
    }
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.lock()
            .socket()
            .ok_or_else(|| io::Error::from(io::ErrorKind::NotConnected))?
            .local_addr()
    }
    /// Change TCP_NODELAY on this connection without exposing the socket.
    /// Accepted sockets keep their OS defaults until their module opts in.
    pub fn set_tcp_nodelay(&self, enabled: bool) -> io::Result<()> {
        self.lock()
            .socket()
            .ok_or_else(|| io::Error::from(io::ErrorKind::NotConnected))?
            .set_nodelay(enabled)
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
        if !matches!(state.transport, Some(Transport::Plain(_))) {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "connection already upgraded or closed",
            ));
        }
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        // Only a live FileSender holds a weak socket reference.
        if state.socket().is_some_and(|s| Arc::weak_count(&s.0) != 0) {
            return Err(io::Error::other("plaintext file transfer in progress"));
        }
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
    /// sticky failure (including timeout). Plain TCP is an invalid input.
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

    /// Snapshot whether an outbound TLS client has no pending data, partial
    /// records or shutdown. A single nonblocking peek checks for unread wire
    /// bytes or EOF. The caller must also verify application framing and check
    /// again before assigning an idle socket to a new exchange.
    pub fn is_reusable_tls(&self) -> bool {
        let mut state = self.lock();
        if state.failure.is_some() {
            return false;
        }
        let Some(Transport::Tls(stream)) = &mut state.transport else {
            return false;
        };
        stream.idle_client()
            && matches!(stream.get_ref().peek(&mut [0; 1]), Err(e) if e.kind() == io::ErrorKind::WouldBlock)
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
        let (callback, transport, waker) = {
            let mut state = self.lock();
            state.cancelled = true;
            state.changed();
            state
                .cancellation
                .store(true, std::sync::atomic::Ordering::Release);
            (
                state.callback.take(),
                state.transport.take(),
                state.waker.take(),
            )
        };
        // Captured callback objects may themselves reenter a connector or drop connections.
        drop(callback);
        drop(waker);
        drop(transport);
    }
}
impl Read for Connection {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let mut state = self.lock();
        state.check_failure()?;
        match &mut state.transport {
            Some(Transport::Plain(s)) => s.read(buf),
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
            Some(Transport::Plain(s)) => s.read_vectored(bufs),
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
