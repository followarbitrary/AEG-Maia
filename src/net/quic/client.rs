//! A multiplexed outbound QUIC v1 connection. The worker owns scheduling;
//! quinn-proto owns packet protection, flow control, ACKs and retransmission.
use crate::net::{
    ConnectOptions, Connector, RemoteEndpoint, reactor::DatagramWatch, socket_interrupted,
};
use quinn_proto::{
    ClientConfig, Connection, ConnectionHandle, DatagramEvent, Dir, Endpoint, EndpointConfig,
    Event, ReadError, Side, StreamEvent, StreamId, TransportConfig, VarInt, WriteError,
    crypto::rustls::{HandshakeData, QuicClientConfig},
};
use rustls::pki_types::ServerName;
use std::io::{self, ErrorKind};
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket};
use std::sync::Arc;
use std::task::Waker;
use std::time::{Duration, Instant};

const BATCH: usize = 32;
const PAYLOAD: usize = 1472;
/// Largest supported limit for [Client::connect_with_stream_limit].
pub const MAX_CLIENT_BIDI_STREAMS: usize = super::MAX_CONCURRENT_BIDI_STREAMS;
const WRITE_QUANTUM: usize = 16 * 1024;
const SEND_WINDOW: u32 = 128 * 1024;
// quinn retains stopped receivers until the peer supplies a final offset.
// Rotate after this many early stops even if the peer keeps granting new
// streams without ever finishing the previous ones.
const MAX_EARLY_STOPS: usize = 1024;
const CRYPTO: usize = 16 * 1024;
const LOCAL_UNI: usize = 3;
const REMOTE_UNI: usize = 8;

// For wider pools keep the default payload reservation below 1.5 MiB.
// quinn-proto may defer advertising MAX_DATA until the application has
// returned one eighth of its receive window. Leave this much slack beyond
// every request and peer control stream's allowance so even the last
// unblocked reader can keep advancing when all its siblings are stalled.
fn receive_windows(max_streams: usize) -> (u32, u32) {
    let stream = if max_streams <= 64 {
        16 * 1024
    } else {
        8 * 1024
    };
    let total = (max_streams + REMOTE_UNI) as u32 * stream;
    (stream, total + total.div_ceil(7))
}

struct Stream {
    id: StreamId,
    eof: bool,
    stopped: bool,
    reset: Option<VarInt>,
    flushed: bool,
}

/// One nonblocking QUIC connection with reusable bidirectional stream slots,
/// up to three local unidirectional streams and eight peer unidirectional streams.
/// Call [Self::release] or [Self::cancel] when a request owner goes away.
/// The connection waker stays registered even when there are no requests.
///
/// Call [Self::drive] on each wake or [Self::deadline], and after stream I/O.
/// Stream operations report `WouldBlock` while pending. An error from
/// [Self::drive] is terminal. Dropping the client cancels the UDP watch.
pub struct Client {
    io: Option<DatagramWatch>,
    peer_close: Option<u64>,
    remote: SocketAddr,
    endpoint: Endpoint,
    handle: ConnectionHandle,
    conn: Connection,
    alpn: Vec<u8>,
    handshake: Option<Instant>,
    deadline: Option<Instant>,
    packet: Vec<u8>,
    streams: Vec<Stream>,
    stream_limit: usize,
    receive_window: u32,
    active_bidi: usize,
    early_stops: usize,
    exhausted: bool,
}

impl Client {
    #[cfg(test)]
    pub(super) fn rebind_for_test(
        &mut self,
        connector: &Connector,
        waker: &Waker,
    ) -> (SocketAddr, DatagramWatch) {
        let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
        socket.set_nonblocking(true).unwrap();
        socket.connect(self.remote).unwrap();
        let addr = socket.local_addr().unwrap();
        let watch = DatagramWatch::new(connector, socket, waker).unwrap();
        let previous = self.io.replace(watch).unwrap();
        self.conn.local_address_changed();
        (addr, previous)
    }

    /// Start the TLS 1.3 handshake using the supplied server identity and
    /// trust policy. The sole configured ALPN must be negotiated by the peer.
    pub fn connect(
        connector: &Connector,
        remote: RemoteEndpoint,
        tls: Arc<rustls::ClientConfig>,
        server_name: ServerName<'static>,
        timeout: Duration,
        waker: &Waker,
    ) -> io::Result<Self> {
        Self::connect_with_stream_limit(
            connector,
            remote,
            tls,
            server_name,
            timeout,
            waker,
            super::DEFAULT_CONCURRENT_BIDI_STREAMS,
        )
    }

    /// Start a new handshake from a worker-local QUIC context.
    pub fn connect_with_context(
        connector: &Connector,
        remote: RemoteEndpoint,
        tls: &crate::net::tls::QuicClientTlsContext,
        timeout: Duration,
        waker: &Waker,
        max_streams: usize,
    ) -> io::Result<Self> {
        Self::connect_with_stream_limit(
            connector,
            remote,
            tls.client_config().clone(),
            tls.server_name().clone(),
            timeout,
            waker,
            max_streams,
        )
    }

    /// Start a connection with a local limit on simultaneous requests
    /// (1 through [MAX_CLIENT_BIDI_STREAMS]). Peer stream credit still
    /// applies. This limit does not restrict the lifetime request count.
    pub fn connect_with_stream_limit(
        connector: &Connector,
        remote: RemoteEndpoint,
        tls: Arc<rustls::ClientConfig>,
        server_name: ServerName<'static>,
        timeout: Duration,
        waker: &Waker,
        max_streams: usize,
    ) -> io::Result<Self> {
        if !(1..=MAX_CLIENT_BIDI_STREAMS).contains(&max_streams) {
            return Err(ErrorKind::InvalidInput.into());
        }
        let now = Instant::now();
        let deadline = now + ConnectOptions::new(timeout)?.timeout();
        let remote = remote.address();
        let [alpn] = tls.alpn_protocols.as_slice() else {
            return Err(ErrorKind::InvalidInput.into());
        };
        if !(1..=255).contains(&alpn.len()) {
            return Err(ErrorKind::InvalidInput.into());
        }
        let alpn = alpn.clone();
        tls.check_quic()
            .map_err(|e| io::Error::new(ErrorKind::InvalidInput, e))?;
        let crypto = QuicClientConfig::try_from(tls)
            .map_err(|e| io::Error::new(ErrorKind::InvalidInput, e))?;
        let (stream_window, receive_window) = receive_windows(max_streams);
        let mut transport = TransportConfig::default();
        transport
            .max_concurrent_bidi_streams(0u32.into())
            .max_concurrent_uni_streams((REMOTE_UNI as u32).into())
            .stream_receive_window(stream_window.into())
            .receive_window(receive_window.into())
            .send_window(SEND_WINDOW.into())
            .send_fairness(true)
            .crypto_buffer_size(CRYPTO)
            .datagram_receive_buffer_size(None)
            .datagram_send_buffer_size(0)
            // The application owns the idle deadline; honor the peer's limit.
            .max_idle_timeout(None);
        let mut config = ClientConfig::new(Arc::new(crypto));
        config.transport_config(Arc::new(transport));
        let mut params = EndpointConfig::default();
        params
            .max_udp_payload_size(PAYLOAD as u16)
            .map_err(io::Error::other)?;
        // This socket does not require DF support or segmentation offload.
        let mut endpoint = Endpoint::new(Arc::new(params), None, false, None);
        let (handle, conn) = endpoint
            .connect(now, config, remote, &server_name.to_str())
            .map_err(|e| io::Error::new(ErrorKind::InvalidInput, e))?;
        let socket = match remote {
            SocketAddr::V4(_) => UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0))?,
            SocketAddr::V6(_) => UdpSocket::bind((Ipv6Addr::UNSPECIFIED, 0))?,
        };
        socket.set_nonblocking(true)?;
        socket.connect(remote)?;
        let mut client = Self {
            io: Some(DatagramWatch::new(connector, socket, waker)?),
            peer_close: None,
            remote,
            endpoint,
            handle,
            conn,
            alpn,
            handshake: Some(deadline),
            deadline: None,
            packet: Vec::with_capacity(PAYLOAD),
            streams: Vec::with_capacity(max_streams + LOCAL_UNI + REMOTE_UNI),
            stream_limit: max_streams,
            receive_window,
            active_bidi: 0,
            early_stops: 0,
            exhausted: false,
        };
        client.drive()?;
        Ok(client)
    }

    /// Process a bounded batch in each direction. True means the handshake
    /// succeeded and the negotiated ALPN matches the requested protocol.
    pub fn drive(&mut self) -> io::Result<bool> {
        self.drive_inner(None)
    }

    /// Drive like [Self::drive], routing individual bidirectional stream
    /// events to their current owners instead of waking the entire endpoint.
    /// The connection waker still handles handshake, control and UDP events.
    pub fn drive_with_streams(&mut self, mut ready: impl FnMut(u64)) -> io::Result<bool> {
        self.drive_inner(Some(&mut ready))
    }

    fn drive_inner(&mut self, mut ready: Option<&mut dyn FnMut(u64)>) -> io::Result<bool> {
        let now = Instant::now();
        if self.handshake.is_some_and(|at| now >= at) {
            return Err(ErrorKind::TimedOut.into());
        }
        self.receive(now)?;
        if self.conn.poll_timeout().is_some_and(|at| at <= now) {
            self.conn.handle_timeout(now);
        }
        while let Some(event) = self.conn.poll_endpoint_events() {
            if let Some(reply) = self.endpoint.handle_event(self.handle, event) {
                self.conn.handle_event(reply);
            }
        }
        let mut wake = false;
        while let Some(event) = self.conn.poll() {
            match event {
                Event::ConnectionLost { reason } => {
                    let _ = self.transmit(now);
                    if let quinn_proto::ConnectionError::ApplicationClosed(close) = &reason {
                        self.peer_close = Some(close.error_code.into_inner());
                    }
                    // A peer can close as soon as its last data is ACKed.
                    // Retain received data, but stop watching the UDP socket.
                    self.deadline = None;
                    self.io = None;
                    return Err(reason.into());
                }
                Event::Connected => {
                    let data = self
                        .conn
                        .crypto_session()
                        .handshake_data()
                        .and_then(|data| data.downcast::<HandshakeData>().ok());
                    if data.as_ref().and_then(|data| data.protocol.as_ref()) != Some(&self.alpn) {
                        return Err(io::Error::new(ErrorKind::InvalidData, "QUIC ALPN mismatch"));
                    }
                    self.handshake = None;
                    wake = true;
                }
                Event::Stream(event) => {
                    let target = match &event {
                        StreamEvent::Readable { id }
                        | StreamEvent::Writable { id }
                        | StreamEvent::Finished { id }
                        | StreamEvent::Stopped { id, .. }
                            if id.dir() == Dir::Bi =>
                        {
                            Some(*id)
                        }
                        _ => None,
                    };
                    match event {
                        StreamEvent::Finished { id } => {
                            // An ACK can outlive its request owner. Stream IDs
                            // never repeat, so it cannot complete a newer one.
                            if let Some(stream) = self.stream_mut(id) {
                                stream.flushed = true;
                            }
                        }
                        StreamEvent::Stopped { id, error_code } => {
                            // STOP_SENDING does not close the receive half.
                            if let Some(stream) = self.stream_mut(id) {
                                stream.stopped = true;
                            }
                            let _ = self.conn.send_stream(id).reset(error_code);
                        }
                        _ => {}
                    }
                    if let (Some(id), Some(notify)) = (target, ready.as_mut()) {
                        notify(id.into());
                    } else {
                        wake = true;
                    }
                }
                _ => {}
            }
        }
        if self.conn.is_closed() {
            return Err(ErrorKind::NotConnected.into());
        }
        self.transmit(now)?;
        self.deadline = self
            .handshake
            .into_iter()
            .chain(self.conn.poll_timeout())
            .min();
        if wake {
            if let Some(io) = &self.io {
                io.wake();
            }
        }
        Ok(self.handshake.is_none())
    }

    fn receive(&mut self, now: Instant) -> io::Result<()> {
        let io = self.io.as_mut().ok_or(ErrorKind::NotConnected)?;
        // A spare byte detects truncation of datagrams beyond the advertised limit.
        let mut buf = [0; PAYLOAD + 1];
        let mut response = Vec::new();
        for _ in 0..BATCH {
            let n = match io.socket().recv(&mut buf) {
                Ok(n) if n <= PAYLOAD => n,
                Ok(_) => continue,
                Err(error) if error.kind() == ErrorKind::WouldBlock => return Ok(()),
                Err(error) if socket_interrupted(&error) => continue,
                #[cfg(windows)]
                Err(error)
                    if error.raw_os_error()
                        == Some(windows_sys::Win32::Networking::WinSock::WSAEMSGSIZE) =>
                {
                    continue;
                }
                Err(error) => return Err(error),
            };
            response.clear();
            match self.endpoint.handle(
                now,
                self.remote,
                None,
                None,
                (&buf[..n]).into(),
                &mut response,
            ) {
                Some(DatagramEvent::ConnectionEvent(_, event)) => self.conn.handle_event(event),
                Some(DatagramEvent::Response(tx)) => {
                    // Stateless replies to unrelated packets are best effort.
                    let _ = io.socket().send(&response[..tx.size]);
                }
                _ => {}
            }
        }
        io.wake();
        Ok(())
    }

    fn transmit(&mut self, now: Instant) -> io::Result<()> {
        let io = self.io.as_mut().ok_or(ErrorKind::NotConnected)?;
        for _ in 0..BATCH {
            // Never advance the protocol past an unsent datagram.
            if self.packet.is_empty() {
                let Some(tx) = self.conn.poll_transmit(now, 1, &mut self.packet) else {
                    self.packet.clear();
                    return io.writable(false);
                };
                self.packet.truncate(tx.size);
            }
            match io.socket().send(&self.packet) {
                Ok(n) if n == self.packet.len() => self.packet.clear(),
                Ok(_) => return Err(ErrorKind::WriteZero.into()),
                Err(error) if error.kind() == ErrorKind::WouldBlock => {
                    return io.writable(true);
                }
                Err(error) if socket_interrupted(&error) => continue,
                Err(error) => return Err(error),
            }
        }
        io.wake();
        io.writable(false)
    }

    /// Peer application close code, if received. The transport is terminal,
    /// but [Self::read] can still drain bytes received before the close.
    pub fn peer_close_code(&self) -> Option<u64> {
        self.peer_close
    }

    /// Next required maintenance time, including handshake and loss timers.
    pub fn deadline(&self) -> Option<Instant> {
        self.deadline
    }

    /// Configured maximum number of active bidirectional request streams.
    pub fn stream_limit(&self) -> usize {
        self.stream_limit
    }

    /// Reserve full transport payload windows even while idle. The protocol
    /// does not expose an instantaneous byte count for out-of-order data.
    pub fn buffered_bytes(&self) -> usize {
        (self.receive_window + SEND_WINDOW) as usize
            + CRYPTO
            + self.packet.capacity()
            + self.alpn.capacity()
            + self.streams.capacity() * size_of::<Stream>()
    }

    fn ready(&self) -> io::Result<()> {
        if self.handshake.is_some() {
            return Err(ErrorKind::WouldBlock.into());
        }
        Ok(())
    }

    // A small ordered array gives logarithmic lookups for every read,
    // write and stream event while preserving the fixed reservation.
    fn index(&self, id: u64) -> Option<usize> {
        self.streams
            .binary_search_by_key(&id, |s| u64::from(s.id))
            .ok()
    }

    fn stream_mut(&mut self, id: StreamId) -> Option<&mut Stream> {
        let index = self.index(id.into())?;
        Some(&mut self.streams[index])
    }

    fn track(&mut self, id: StreamId) -> u64 {
        // Bidirectional IDs increase monotonically; control streams may
        // still be accepted between them.
        let index = self
            .streams
            .partition_point(|s| u64::from(s.id) < u64::from(id));
        self.streams.insert(
            index,
            Stream {
                id,
                eof: false,
                stopped: false,
                reset: None,
                flushed: false,
            },
        );
        id.into()
    }

    /// False means the connection should drain without taking new requests.
    /// A temporary shortage of local slots or peer credit does not retire it.
    pub fn reusable(&self) -> bool {
        !self.conn.is_closed() && !self.exhausted && self.early_stops < MAX_EARLY_STOPS
    }

    /// Open a local stream. A pool may try another connection on `WouldBlock`
    /// without disturbing any streams already using this one.
    pub fn open(&mut self, bidi: bool) -> io::Result<u64> {
        self.ready()?;
        let dir = if bidi {
            if !self.reusable() {
                return Err(ErrorKind::NotConnected.into());
            }
            // Bound both live request state and outstanding FIN/reset state
            // retained by the transport after an owner releases its slot.
            if self.active_bidi >= self.stream_limit
                || self.conn.streams().send_streams() >= 2 * self.stream_limit + LOCAL_UNI
            {
                return Err(ErrorKind::WouldBlock.into());
            }
            Dir::Bi
        } else {
            if self
                .streams
                .iter()
                .filter(|s| s.id.initiator() == Side::Client && s.id.dir() == Dir::Uni)
                .count()
                >= LOCAL_UNI
            {
                return Err(ErrorKind::InvalidInput.into());
            }
            Dir::Uni
        };
        let id = self.conn.streams().open(dir).ok_or(ErrorKind::WouldBlock)?;
        if bidi {
            self.active_bidi += 1;
            self.exhausted = id.index() == (1 << 60) - 1;
        }
        Ok(self.track(id))
    }

    /// Release a completed request. Preserve any pending FIN and its data
    /// until acknowledged. Stop unread response data if the owner finished
    /// early. Releasing an already released or non-request stream is a no-op.
    pub fn release(&mut self, id: u64) {
        self.retire(id, None);
    }

    /// Abandon one request with RESET_STREAM and STOP_SENDING, leaving
    /// siblings untouched. The application error code must fit a QUIC varint.
    /// A code outside that range falls back to zero.
    pub fn cancel(&mut self, id: u64, error_code: u64) {
        self.retire(id, Some(VarInt::from_u64(error_code).unwrap_or_default()));
    }

    fn retire(&mut self, id: u64, reset: Option<VarInt>) {
        let Some(index) = self
            .index(id)
            .filter(|&i| self.streams[i].id.dir() == Dir::Bi)
        else {
            return;
        };
        let stream = self.streams.remove(index);
        self.active_bidi -= 1;
        if !stream.eof && stream.reset.is_none() {
            let mut receive = self.conn.recv_stream(stream.id);
            // An exact-size application read may have consumed the last byte
            // without ever asking for EOF. Retire those receivers normally.
            let finished = match receive.read(true) {
                Ok(mut chunks) => matches!(chunks.next(1), Ok(None) | Err(ReadError::Reset(_))),
                Err(_) => true,
            };
            if !finished && receive.stop(reset.unwrap_or_default()).is_ok() {
                self.early_stops += 1;
            }
        }
        if !stream.flushed && !stream.stopped {
            let mut send = self.conn.send_stream(stream.id);
            if let Some(code) = reset {
                let _ = send.reset(code);
            } else {
                let _ = send.finish();
            }
        }
        // An owner may release from Drop, with no subsequent application
        // traffic. Schedule the final control frames and credit updates.
        if let Some(io) = &self.io {
            io.wake();
        }
    }

    /// Accept a server-initiated unidirectional stream.
    pub fn accept_uni(&mut self) -> io::Result<u64> {
        self.ready()?;
        let id = self
            .conn
            .streams()
            .accept(Dir::Uni)
            .ok_or(ErrorKind::WouldBlock)?;
        if id.index() >= REMOTE_UNI as u64 {
            return Err(ErrorKind::InvalidData.into());
        }
        Ok(self.track(id))
    }

    /// Read in stream order. Zero indicates EOF for a nonempty destination.
    pub fn read(&mut self, id: u64, buf: &mut [u8]) -> io::Result<usize> {
        self.ready()?;
        let index = self.index(id).ok_or(ErrorKind::InvalidInput)?;
        let stream = &mut self.streams[index];
        if stream.id.initiator() == Side::Client && stream.id.dir() == Dir::Uni {
            return Err(ErrorKind::InvalidInput.into());
        }
        if let Some(code) = stream.reset {
            return Err(io::Error::new(
                ErrorKind::ConnectionReset,
                ReadError::Reset(code),
            ));
        }
        if buf.is_empty() || stream.eof {
            return Ok(0);
        }
        let mut recv = self.conn.recv_stream(stream.id);
        let mut chunks = recv.read(true).map_err(io::Error::other)?;
        let mut n = 0;
        while n < buf.len() {
            match chunks.next(buf.len() - n) {
                Ok(Some(chunk)) => {
                    let end = n + chunk.bytes.len();
                    buf[n..end].copy_from_slice(&chunk.bytes);
                    n = end;
                }
                Ok(None) => {
                    stream.eof = true;
                    break;
                }
                Err(ReadError::Blocked) if n > 0 => break,
                Err(ReadError::Blocked) if self.peer_close.is_some() => {
                    return Err(ErrorKind::UnexpectedEof.into());
                }
                Err(ReadError::Blocked) => return Err(ErrorKind::WouldBlock.into()),
                Err(ReadError::Reset(code)) => {
                    stream.reset = Some(code);
                    return Err(io::Error::new(
                        ErrorKind::ConnectionReset,
                        ReadError::Reset(code),
                    ));
                }
            }
        }
        let _ = chunks.finalize();
        Ok(n)
    }

    fn send_id(&self, id: u64) -> io::Result<StreamId> {
        self.ready()?;
        let index = self
            .index(id)
            .filter(|&i| self.streams[i].id.initiator() == Side::Client)
            .ok_or(ErrorKind::InvalidInput)?;
        let stream = &self.streams[index];
        if stream.stopped || self.conn.is_closed() {
            return Err(ErrorKind::BrokenPipe.into());
        }
        Ok(stream.id)
    }

    /// Queue at most one stream quantum so a large write leaves room for
    /// siblings in the shared send window.
    pub fn write(&mut self, id: u64, buf: &[u8]) -> io::Result<usize> {
        let id = self.send_id(id)?;
        let buf = &buf[..buf.len().min(WRITE_QUANTUM)];
        self.conn.send_stream(id).write(buf).map_err(|e| match e {
            WriteError::Blocked => ErrorKind::WouldBlock.into(),
            _ => io::Error::new(ErrorKind::BrokenPipe, e),
        })
    }

    /// Queue FIN after the last write. Continue driving until [Self::flushed].
    pub fn finish(&mut self, id: u64) -> io::Result<()> {
        let id = self.send_id(id)?;
        self.conn
            .send_stream(id)
            .finish()
            .map_err(|e| io::Error::new(ErrorKind::BrokenPipe, e))
    }

    /// Has the peer requested cancellation of this stream's send half?
    pub fn stopped(&self, id: u64) -> bool {
        self.index(id).is_some_and(|i| self.streams[i].stopped)
    }

    /// True only after acknowledgement of all stream data and FIN.
    pub fn flushed(&self, id: u64) -> bool {
        self.index(id)
            .is_some_and(|i| self.streams[i].flushed && !self.streams[i].stopped)
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        let Some(io) = &self.io else { return };
        if self.conn.is_closed() {
            return;
        }
        // Best effort only. No retransmission or wait after cancellation.
        let now = Instant::now();
        self.conn.close(now, 0u32.into(), Default::default());
        self.packet.clear();
        if let Some(tx) = self.conn.poll_transmit(now, 1, &mut self.packet) {
            let _ = io.socket().send(&self.packet[..tx.size]);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::net::Notifications;
    use crate::net::quic::{
        Ready, Signal,
        handshake::tests::{ALPN, configs},
    };
    use std::sync::atomic::{AtomicBool, Ordering};

    #[test]
    fn missing_alpn_and_invalid_timeout_fail_before_registration() {
        let connector = Connector::new();
        for (alpn, timeout) in [(&[][..], Duration::from_secs(1)), (ALPN, Duration::ZERO)] {
            let (_, tls) = configs(alpn);
            let result = Client::connect(
                &connector,
                "127.0.0.1:443".parse().unwrap(),
                tls,
                "localhost".try_into().unwrap(),
                timeout,
                Waker::noop(),
            );
            assert!(matches!(result, Err(e) if e.kind() == ErrorKind::InvalidInput));
        }
        assert!(connector.reactor.lock().unwrap().is_empty());
    }

    #[test]
    fn stream_limits_are_validated_before_registration_and_windows_match_the_budget() {
        let connector = Connector::new();
        let peer = UdpSocket::bind("127.0.0.1:0").unwrap();
        let remote = RemoteEndpoint::new(peer.local_addr().unwrap()).unwrap();
        let (_, tls) = configs(ALPN);
        let connect = |limit| {
            Client::connect_with_stream_limit(
                &connector,
                remote,
                tls.clone(),
                "localhost".try_into().unwrap(),
                Duration::from_secs(5),
                Waker::noop(),
                limit,
            )
        };
        for limit in [0, 1025, usize::MAX] {
            assert!(matches!(connect(limit), Err(e) if e.kind() == ErrorKind::InvalidInput));
        }
        assert!(connector.reactor.lock().unwrap().is_empty());
        for limit in [1, 32, 64, 65, 128, 1024] {
            let client = connect(limit).unwrap();
            assert_eq!(client.stream_limit(), limit);
            let (stream, connection) = receive_windows(limit);
            // Even if every stream is paused, the connection can always
            // reach the next QUIC credit-update threshold.
            assert!(connection - connection / 8 >= stream * (limit + REMOTE_UNI) as u32);
            assert!(client.buffered_bytes() >= connection as usize + SEND_WINDOW as usize + CRYPTO);
            if limit == 128 {
                assert!(client.buffered_bytes() <= 1536 * 1024);
            }
        }
    }

    #[test]
    fn silent_peer_uses_deadline_and_cancel_suppresses_pending_wake() {
        let connector = Connector::new();
        let peer = UdpSocket::bind("127.0.0.1:0").unwrap();
        let remote = RemoteEndpoint::new(peer.local_addr().unwrap()).unwrap();
        let signal = Arc::new(Signal {
            id: Default::default(),
            ready: Ready::default(),
            queued: AtomicBool::new(false),
        });
        let (_, tls) = configs(ALPN);
        let mut client = Client::connect(
            &connector,
            remote,
            tls,
            "localhost".try_into().unwrap(),
            Duration::from_secs(5),
            &signal.clone().into(),
        )
        .unwrap();
        assert_eq!(client.stream_limit(), 128);
        assert!(!client.drive().unwrap());
        assert!(client.deadline().unwrap() <= client.handshake.unwrap());
        assert_eq!(connector.dispatch_network_events().unwrap(), 0);
        assert!(!signal.queued.load(Ordering::Acquire));

        // Force a writable notification, then cancel between snapshot and
        // delivery. No stale callback may resurrect the dropped connection.
        client.io.as_mut().unwrap().writable(true).unwrap();
        let mut notes = Notifications::default();
        assert_eq!(
            connector
                .reactor
                .lock()
                .unwrap()
                .dispatch(&mut notes)
                .unwrap(),
            1
        );
        client.io.as_mut().unwrap().writable(false).unwrap();
        assert_eq!(connector.dispatch_network_events().unwrap(), 0);
        client.handshake = Some(Instant::now());
        assert_eq!(client.drive().unwrap_err().kind(), ErrorKind::TimedOut);
        drop(client);
        notes.deliver();
        assert!(!signal.queued.load(Ordering::Acquire));
        connector.service_connections().unwrap();
        assert!(connector.reactor.lock().unwrap().no_registrations());
    }
}
