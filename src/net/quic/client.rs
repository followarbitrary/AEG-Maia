//! A dedicated outbound QUIC v1 connection. The worker owns scheduling;
//! quinn-proto owns packet protection, flow control, ACKs and retransmission.
use crate::net::{
    ConnectOptions, Connector, RemoteEndpoint, reactor::DatagramWatch, socket_interrupted,
};
use quinn_proto::{
    ClientConfig, Connection, ConnectionHandle, DatagramEvent, Dir, Endpoint, EndpointConfig,
    Event, ReadError, Side, StreamEvent, StreamId, TransportConfig, WriteError,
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
const WINDOW: u32 = 64 * 1024;
const CRYPTO: usize = 16 * 1024;
const LOCAL_UNI: usize = 3;
const REMOTE_UNI: usize = 8;

struct Stream {
    id: StreamId,
    eof: bool,
    stopped: bool,
    flushed: bool,
}

/// One nonblocking QUIC connection with one local bidirectional stream,
/// up to three local unidirectional streams and eight peer unidirectional streams.
/// All limits are per connection, including streams that have finished.
///
/// Call [Self::drive] on each wake or [Self::deadline], and after stream I/O.
/// Stream operations report `WouldBlock` while pending. An error from
/// [Self::drive] is terminal. Dropping the client cancels the UDP watch.
pub struct Client {
    io: DatagramWatch,
    remote: SocketAddr,
    endpoint: Endpoint,
    handle: ConnectionHandle,
    conn: Connection,
    alpn: Vec<u8>,
    handshake: Option<Instant>,
    deadline: Option<Instant>,
    packet: Vec<u8>,
    streams: Vec<Stream>,
}

impl Client {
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
        let mut transport = TransportConfig::default();
        transport
            .max_concurrent_bidi_streams(0u32.into())
            .max_concurrent_uni_streams((REMOTE_UNI as u32).into())
            // A backpressured data stream must leave some connection credit
            // for the peer's control streams.
            .stream_receive_window((WINDOW * 3 / 4).into())
            .receive_window(WINDOW.into())
            .send_window(WINDOW.into())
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
            io: DatagramWatch::new(connector, socket, waker)?,
            remote,
            endpoint,
            handle,
            conn,
            alpn,
            handshake: Some(deadline),
            deadline: None,
            packet: Vec::with_capacity(PAYLOAD),
            streams: Vec::with_capacity(1 + LOCAL_UNI + REMOTE_UNI),
        };
        client.drive()?;
        Ok(client)
    }

    /// Process a bounded batch in each direction. True means the handshake
    /// succeeded and the negotiated ALPN matches the requested protocol.
    pub fn drive(&mut self) -> io::Result<bool> {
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
                    match event {
                        StreamEvent::Finished { id } => {
                            self.stream_mut(id)?.flushed = true;
                        }
                        StreamEvent::Stopped { id, error_code } => {
                            // STOP_SENDING does not close the receive half.
                            self.stream_mut(id)?.stopped = true;
                            let _ = self.conn.send_stream(id).reset(error_code);
                        }
                        _ => {}
                    }
                    wake = true;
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
            self.io.wake();
        }
        Ok(self.handshake.is_none())
    }

    fn receive(&mut self, now: Instant) -> io::Result<()> {
        // A spare byte detects truncation of datagrams beyond the advertised limit.
        let mut buf = [0; PAYLOAD + 1];
        let mut response = Vec::new();
        for _ in 0..BATCH {
            let n = match self.io.socket().recv(&mut buf) {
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
                    let _ = self.io.socket().send(&response[..tx.size]);
                }
                _ => {}
            }
        }
        self.io.wake();
        Ok(())
    }

    fn transmit(&mut self, now: Instant) -> io::Result<()> {
        for _ in 0..BATCH {
            // Never advance the protocol past an unsent datagram.
            if self.packet.is_empty() {
                let Some(tx) = self.conn.poll_transmit(now, 1, &mut self.packet) else {
                    self.packet.clear();
                    return self.io.writable(false);
                };
                self.packet.truncate(tx.size);
            }
            match self.io.socket().send(&self.packet) {
                Ok(n) if n == self.packet.len() => self.packet.clear(),
                Ok(_) => return Err(ErrorKind::WriteZero.into()),
                Err(error) if error.kind() == ErrorKind::WouldBlock => {
                    return self.io.writable(true);
                }
                Err(error) if socket_interrupted(&error) => continue,
                Err(error) => return Err(error),
            }
        }
        self.io.wake();
        self.io.writable(false)
    }

    /// Next required maintenance time, including handshake and loss timers.
    pub fn deadline(&self) -> Option<Instant> {
        self.deadline
    }

    /// Reserve full transport payload windows even while idle. The protocol
    /// does not expose an instantaneous byte count for out-of-order data.
    pub fn buffered_bytes(&self) -> usize {
        2 * WINDOW as usize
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

    fn stream_mut(&mut self, id: StreamId) -> io::Result<&mut Stream> {
        self.streams
            .iter_mut()
            .find(|s| s.id == id)
            .ok_or(ErrorKind::InvalidInput.into())
    }

    fn track(&mut self, id: StreamId) -> u64 {
        self.streams.push(Stream {
            id,
            eof: false,
            stopped: false,
            flushed: false,
        });
        id.into()
    }

    /// Open a local stream when the peer grants stream credit.
    pub fn open(&mut self, bidi: bool) -> io::Result<u64> {
        self.ready()?;
        let dir = if bidi { Dir::Bi } else { Dir::Uni };
        let limit = if bidi { 1 } else { LOCAL_UNI };
        if self
            .streams
            .iter()
            .filter(|s| s.id.initiator() == Side::Client && s.id.dir() == dir)
            .count()
            >= limit
        {
            return Err(ErrorKind::InvalidInput.into());
        }
        let id = self.conn.streams().open(dir).ok_or(ErrorKind::WouldBlock)?;
        Ok(self.track(id))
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
        let stream = self
            .streams
            .iter_mut()
            .find(|s| u64::from(s.id) == id)
            .ok_or(ErrorKind::InvalidInput)?;
        if stream.id.initiator() == Side::Client && stream.id.dir() == Dir::Uni {
            return Err(ErrorKind::InvalidInput.into());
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
                Err(ReadError::Blocked) => return Err(ErrorKind::WouldBlock.into()),
                Err(error) => return Err(io::Error::new(ErrorKind::ConnectionReset, error)),
            }
        }
        let _ = chunks.finalize();
        Ok(n)
    }

    fn send_id(&self, id: u64) -> io::Result<StreamId> {
        self.ready()?;
        let stream = self
            .streams
            .iter()
            .find(|s| u64::from(s.id) == id && s.id.initiator() == Side::Client)
            .ok_or(ErrorKind::InvalidInput)?;
        if stream.stopped {
            return Err(ErrorKind::BrokenPipe.into());
        }
        Ok(stream.id)
    }

    /// Queue as many bytes as transport and stream credit allow.
    pub fn write(&mut self, id: u64, buf: &[u8]) -> io::Result<usize> {
        let id = self.send_id(id)?;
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
        self.streams
            .iter()
            .any(|s| u64::from(s.id) == id && s.stopped)
    }

    /// True only after acknowledgement of all stream data and FIN.
    pub fn flushed(&self, id: u64) -> bool {
        self.streams
            .iter()
            .any(|s| u64::from(s.id) == id && s.flushed && !s.stopped)
    }
}

impl Drop for Client {
    fn drop(&mut self) {
        if self.conn.is_closed() {
            return;
        }
        // Best effort only. No retransmission or wait after cancellation.
        let now = Instant::now();
        self.conn.close(now, 0u32.into(), Default::default());
        self.packet.clear();
        if let Some(tx) = self.conn.poll_transmit(now, 1, &mut self.packet) {
            let _ = self.io.socket().send(&self.packet[..tx.size]);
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
    fn silent_peer_uses_deadline_and_cancel_suppresses_pending_wake() {
        let connector = Connector::new();
        let peer = UdpSocket::bind("127.0.0.1:0").unwrap();
        let remote = RemoteEndpoint::new(peer.local_addr().unwrap()).unwrap();
        let signal = Arc::new(Signal {
            id: [0; 8],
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
        assert!(!client.drive().unwrap());
        assert!(client.deadline().unwrap() <= client.handshake.unwrap());
        assert_eq!(connector.dispatch_network_events().unwrap(), 0);
        assert!(!signal.queued.load(Ordering::Acquire));

        // Force a writable notification, then cancel between snapshot and
        // delivery. No stale callback may resurrect the dropped connection.
        client.io.writable(true).unwrap();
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
        client.io.writable(false).unwrap();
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
