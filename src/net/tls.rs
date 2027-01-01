//! Protocol-neutral, bounded nonblocking TLS for accepted and outbound connections.
//! No sockets, threads, or process-global crypto provider are created.

mod client;
pub use client::{
    ClientTlsContext, ClientTlsDeclaration, ClientTlsKey, ClientTlsPolicy, ClientTlsProtocol,
    QuicClientTlsContext, TcpClientTlsContext,
};
mod context;
pub use context::{
    ClientAuth, QuicTlsContext, SniCertificateConfig, SniPolicy, TcpTlsContext, TlsContextManager,
    TlsContextSpec, normalize_server_name,
};
mod provider;
pub use provider::{CertificateDeclaration, CertificatePublisher, validate_certificate};
pub use rustls;
pub mod hello;
pub mod session;
pub use session::{SessionPolicy, configure_sessions};

use rustls::pki_types::pem::{self, PemObject};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use std::fs::File;
use std::io::{self, IoSlice, Read, Write};
use std::sync::Arc;
use std::time::{Duration, Instant};

const BUFFER_LIMIT: usize = 64 * 1024;
const IO_BUDGET: usize = 64 * 1024;
const IO_ROUNDS: usize = 16;
const MAX_PEM_BYTES: u64 = 1024 * 1024;

/// Load bounded PEM certificate/key files with an explicit ring provider.
/// The configuration has no ALPN protocols; protocol modules choose their own.
/// File handles are closed before return; no global provider is installed.
pub fn load_server_config(
    cert_path: &str,
    key_path: &str,
) -> Result<Arc<rustls::ServerConfig>, String> {
    TlsContextSpec {
        certificate: cert_path.into(),
        private_key: key_path.into(),
        tcp_alpn: Some(Vec::new()),
        ..Default::default()
    }
    .load_tcp()
}

/// Load bounded PEM material for a certificate resolver.
/// Uses the explicit ring provider and verifies certificate/key consistency.
pub fn load_certified_key(
    cert_path: &str,
    key_path: &str,
) -> Result<Arc<rustls::sign::CertifiedKey>, String> {
    load_certified_key_with(cert_path, key_path, |path| File::open(path))
}

fn load_certified_key_with(
    cert_path: &str,
    key_path: &str,
    mut open: impl FnMut(&str) -> io::Result<File>,
) -> Result<Arc<rustls::sign::CertifiedKey>, String> {
    let mut read_pem = |path: &str| {
        let file = open(path).map_err(|e| format!("TLS file {path:?}: {e}"))?;
        let mut bytes = Vec::new();
        file.take(MAX_PEM_BYTES + 1)
            .read_to_end(&mut bytes)
            .map_err(|e| format!("TLS file {path:?}: {e}"))?;
        if bytes.len() as u64 > MAX_PEM_BYTES {
            return Err(format!("TLS file {path:?} exceeds 1 MiB"));
        }
        Ok(bytes)
    };
    let cert_bytes = read_pem(cert_path)?;
    let key_bytes = read_pem(key_path)?;
    certified_key_from_pem(&cert_bytes, &key_bytes)
}

fn certified_key_from_pem(
    cert_bytes: &[u8],
    key_bytes: &[u8],
) -> Result<Arc<rustls::sign::CertifiedKey>, String> {
    if cert_bytes.len() as u64 > MAX_PEM_BYTES || key_bytes.len() as u64 > MAX_PEM_BYTES {
        return Err("TLS certificate or private key exceeds 1 MiB".into());
    }
    let certificates = parse_certificates(cert_bytes).map_err(|e| match e {
        pem::Error::NoItemsFound => "certificate PEM must contain only X509 certificates".into(),
        _ => format!("certificate PEM: {e}"),
    })?;
    if certificates.is_empty() {
        return Err("certificate PEM has no certificates".into());
    }
    let mut keys = parse_pem::<PrivateKeyDer<'static>>(key_bytes).map_err(|e| match e {
        pem::Error::NoItemsFound => "private_key PEM must contain only a private key".into(),
        _ => format!("private_key PEM: {e}"),
    })?;
    if keys.len() != 1 {
        return Err("private_key PEM must contain exactly one key".into());
    }
    // Explicitly choose ring: no global provider or aws-lc build, and no PQ support.
    #[allow(deprecated)]
    let provider = rustls::crypto::ring::default_provider();
    let certified_key =
        rustls::sign::CertifiedKey::from_der(certificates, keys.remove(0), &provider)
            .map_err(|e| format!("TLS certificate/private_key: {e}"))?;
    Ok(Arc::new(certified_key))
}

struct Material<T> {
    sha256: [u8; 32],
    value: Arc<T>,
}

// Use the same bounded, strict CA loader for both sides of a TLS connection.
fn load_roots(file: File) -> Result<Material<rustls::RootCertStore>, String> {
    use ring::digest::{SHA256, digest};
    let mut roots = rustls::RootCertStore::empty();
    let metadata = file.metadata().map_err(|e| e.to_string())?;
    if !metadata.is_file() || metadata.len() > MAX_PEM_BYTES {
        return Err("expected a regular PEM file of at most 1 MiB".into());
    }
    let mut pem = Vec::with_capacity(metadata.len() as usize);
    file.take(MAX_PEM_BYTES + 1)
        .read_to_end(&mut pem)
        .map_err(|e| e.to_string())?;
    if pem.len() as u64 > MAX_PEM_BYTES {
        return Err("PEM file exceeds 1 MiB".into());
    }
    let certificates = parse_certificates(&pem).map_err(|e| match e {
        rustls::pki_types::pem::Error::NoItemsFound => "expected only PEM certificates",
        _ => "invalid certificate PEM",
    })?;
    if certificates.is_empty() {
        return Err("PEM file contains no certificates".into());
    }
    for cert in certificates {
        roots
            .add(cert)
            .map_err(|e| format!("invalid trust anchor: {e}"))?;
    }
    Ok(Material {
        sha256: digest(&SHA256, &pem)
            .as_ref()
            .try_into()
            .expect("SHA-256 length"),
        value: Arc::new(roots),
    })
}

/// Parse every X.509 section, rejecting unrelated material. Whitespace alone
/// yields an empty chain, which callers must reject when certificates are required.
pub fn parse_certificates(bytes: &[u8]) -> Result<Vec<CertificateDer<'static>>, pem::Error> {
    parse_pem(bytes)
}

// Typed PEM iterators silently skip other sections and surrounding text. Give
// rustls one complete section at a time and reject everything it would skip.
fn parse_pem<T: PemObject>(mut bytes: &[u8]) -> Result<Vec<T>, pem::Error> {
    let mut items = Vec::new();
    bytes = bytes.trim_ascii_start();
    while !bytes.is_empty() {
        let mut lines = bytes.split_inclusive(|b| matches!(b, b'\r' | b'\n'));
        let begin = lines.next().unwrap();
        let label = begin
            .trim_ascii_end()
            .strip_prefix(b"-----BEGIN ")
            .and_then(|line| line.strip_suffix(b"-----"))
            .ok_or(pem::Error::NoItemsFound)?;
        let mut len = begin.len();
        for line in lines {
            len += line.len();
            if line.starts_with(b"-----") {
                let end = line
                    .trim_ascii_end()
                    .strip_prefix(b"-----END ")
                    .and_then(|line| line.strip_suffix(b"-----"));
                if end != Some(label) {
                    return Err(pem::Error::NoItemsFound);
                }
                break;
            }
        }
        items.push(T::from_pem_slice(&bytes[..len])?);
        bytes = bytes[len..].trim_ascii_start();
    }
    Ok(items)
}

// Called for inbound connections only, after successful authentication.
pub(super) fn leaf_sha256(chain: Option<&[CertificateDer<'_>]>) -> Option<[u8; 32]> {
    let leaf = chain?.first()?;
    Some(
        ring::digest::digest(&ring::digest::SHA256, leaf.as_ref())
            .as_ref()
            .try_into()
            .expect("SHA-256 length"),
    )
}

/// TLS over a caller-supplied **nonblocking** transport.
///
/// `poll_io` is the only network driver. Each call
/// performs at most 16 rounds and reads/writes at most 64 KiB per direction.
/// `Read`/`Write` only access rustls plaintext queues; writes during handshake
/// return `WouldBlock`. The rustls application writer has a 64 KiB buffer limit;
/// handshake/control records are not covered by that application-data limit.
/// There is deliberately no public raw-transport accessor or socket-specific API.
pub struct TlsStream<S: Read + Write> {
    io: S,
    connection: rustls::Connection,
    started: Instant,
    timeout: Duration,
    transport_eof: bool,
    peer_closed: bool,
    local_closed: bool,
    bytes_read: u64,
    bytes_written: u64,
    failure: Option<io::Error>,
    incoming: Incoming,
}

impl<S: Read + Write> TlsStream<S> {
    /// Create an inbound server stream and capture its first ClientHello.
    pub fn new(io: S, config: Arc<rustls::ServerConfig>, timeout: Duration) -> io::Result<Self> {
        let connection = rustls::ServerConnection::new(config)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
        Self::with_engine(
            io,
            rustls::Connection::Server(connection),
            Incoming::Server(hello::ClientHelloCapture::new()),
            timeout,
        )
    }

    pub(super) fn new_client(
        io: S,
        config: Arc<rustls::ClientConfig>,
        server_name: ServerName<'static>,
        timeout: Duration,
    ) -> io::Result<Self> {
        let connection = rustls::ClientConnection::new(config, server_name.clone())
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
        Self::with_engine(
            io,
            rustls::Connection::Client(connection),
            Incoming::Client {
                server_name,
                records: RecordBoundary::default(),
            },
            timeout,
        )
    }

    fn with_engine(
        io: S,
        mut connection: rustls::Connection,
        incoming: Incoming,
        timeout: Duration,
    ) -> io::Result<Self> {
        if timeout.is_zero() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "TLS handshake timeout must be positive",
            ));
        }
        connection.set_buffer_limit(Some(BUFFER_LIMIT));
        Ok(Self {
            io,
            connection,
            started: Instant::now(),
            timeout,
            transport_eof: false,
            peer_closed: false,
            local_closed: false,
            bytes_read: 0,
            bytes_written: 0,
            failure: None,
            incoming,
        })
    }

    pub fn is_handshaking(&self) -> bool {
        self.connection.is_handshaking()
    }

    pub(super) fn handshake_deadline(&self) -> Option<Instant> {
        if self.is_handshaking() {
            self.started.checked_add(self.timeout)
        } else {
            None
        }
    }

    /// Successful ciphertext bytes read/written, wrapping on overflow.
    /// Compare snapshots to detect actual wire progress (including handshake traffic).
    pub fn io_progress(&self) -> u64 {
        self.bytes_read.wrapping_add(self.bytes_written)
    }

    /// Ciphertext accepted by the transport, wrapping on overflow. Enqueuing
    /// plaintext and receiving records do not advance this counter.
    pub fn write_progress(&self) -> u64 {
        self.bytes_written
    }

    pub(super) fn has_plaintext(&mut self) -> bool {
        self.connection
            .reader()
            .into_first_chunk()
            .is_ok_and(|chunk| !chunk.is_empty())
    }

    /// A completed control record (such as a session ticket) need not prevent
    /// reuse. A partial inbound record may still contain application data.
    pub(super) fn idle_client(&mut self) -> bool {
        matches!(&self.incoming, Incoming::Client { records, .. } if records.is_aligned())
            && self.failure.is_none()
            && !self.is_handshaking()
            && !self.local_closed
            && !self.peer_closed
            && !self.transport_eof
            && !self.connection.wants_write()
            && !self.has_plaintext()
    }

    /// Check the sticky error and handshake deadline without any transport I/O.
    pub fn check_timeout(&mut self) -> io::Result<()> {
        if let Some(error) = &self.failure {
            return Err(super::copy_io_error(error));
        }
        if self.is_handshaking() && self.started.elapsed() >= self.timeout {
            return self.fail(io::Error::new(
                io::ErrorKind::TimedOut,
                "TLS handshake timed out",
            ));
        }
        Ok(())
    }

    /// Whether the reactor should watch transport readability.
    pub fn wants_read(&self) -> bool {
        self.failure.is_none()
            && !self.transport_eof
            && !self.peer_closed
            && self.connection.wants_read()
    }

    /// Whether ciphertext is queued for the reactor to write.
    pub fn wants_write(&self) -> bool {
        self.failure.is_none() && self.connection.wants_write()
    }

    pub fn negotiated_alpn(&self) -> Option<&[u8]> {
        self.connection.alpn_protocol()
    }

    /// Incoming SNI for servers or the configured DNS identity for clients.
    /// IP address identities have no DNS name.
    pub fn server_name(&self) -> Option<&str> {
        match (&self.connection, &self.incoming) {
            (rustls::Connection::Server(server), _) => server.server_name(),
            (
                _,
                Incoming::Client {
                    server_name: ServerName::DnsName(name),
                    ..
                },
            ) => Some(name.as_ref()),
            _ => None,
        }
    }

    /// DER leaf fingerprint after a successful inbound mTLS handshake.
    pub fn client_cert_sha256(&self) -> Option<[u8; 32]> {
        match &self.connection {
            rustls::Connection::Server(server)
                if self.failure.is_none() && !server.is_handshaking() =>
            {
                leaf_sha256(server.peer_certificates())
            }
            _ => None,
        }
    }

    pub fn protocol_version(&self) -> Option<u16> {
        self.connection.protocol_version().map(u16::from)
    }

    pub fn cipher_suite(&self) -> Option<u16> {
        self.connection
            .negotiated_cipher_suite()
            .map(|suite| u16::from(suite.suite()))
    }

    pub fn resumed(&self) -> bool {
        self.connection.handshake_kind() == Some(rustls::HandshakeKind::Resumed)
    }

    /// The first raw ClientHello, captured before rustls processes its ciphertext.
    /// Available even if rustls subsequently rejects the handshake. The capture
    /// freezes after that first hello; a HelloRetryRequest second hello is ignored.
    pub fn client_hello(&self) -> Option<&hello::ClientHello> {
        match &self.incoming {
            Incoming::Server(capture) => capture.client_hello(),
            Incoming::Client { .. } => None,
        }
    }

    pub(super) fn shared_client_hello(&self) -> Option<Arc<hello::ClientHello>> {
        match &self.incoming {
            Incoming::Server(capture) => capture.shared_client_hello(),
            Incoming::Client { .. } => None,
        }
    }

    // Only the core reactor may inspect its owned transport (e.g. descriptor).
    pub(crate) fn get_ref(&self) -> &S {
        &self.io
    }

    fn fail<T>(&mut self, error: io::Error) -> io::Result<T> {
        self.failure = Some(super::copy_io_error(&error));
        Err(error)
    }

    /// Low-level reactor driver: advance bounded pending TLS operations.
    ///
    /// Call only from core readiness/event callbacks, not business protocol code.
    /// Lack of readiness is not an error. `Read`, `Write`, `flush`, and timeout
    /// checks never drive network I/O; `Connection` encapsulates this interface.
    pub fn poll_io(&mut self) -> io::Result<()> {
        self.poll_bounded().map(|_| ())
    }

    /// True when a budget or interruption prevented draining an edge.
    pub(super) fn poll_bounded(&mut self) -> io::Result<bool> {
        self.check_timeout()?;
        let mut retry = false;
        let mut read_budget = IO_BUDGET;
        let mut write_budget = IO_BUDGET;
        for round in 0..IO_ROUNDS {
            let mut progressed = false;
            if self.connection.wants_write() && write_budget > 0 {
                let mut writer = LimitedWriter {
                    io: &mut self.io,
                    remaining: write_budget,
                };
                match self.connection.write_tls(&mut writer) {
                    Ok(0) => {
                        return self.fail(io::Error::new(
                            io::ErrorKind::WriteZero,
                            "TLS transport write returned zero",
                        ));
                    }
                    Ok(n) => {
                        write_budget -= n;
                        self.bytes_written = self.bytes_written.wrapping_add(n as u64);
                        progressed = true;
                    }
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                    Err(e) if super::socket_interrupted(&e) => retry = true,
                    Err(e) => return self.fail(e),
                }
            }
            if !self.transport_eof
                && !self.peer_closed
                && self.connection.wants_read()
                && read_budget > 0
            {
                let mut reader = ObservedReader {
                    io: &mut self.io,
                    incoming: &mut self.incoming,
                    remaining: read_budget,
                };
                match self.connection.read_tls(&mut reader) {
                    Ok(n) => {
                        read_budget -= n;
                        self.bytes_read = self.bytes_read.wrapping_add(n as u64);
                        self.transport_eof = n == 0;
                        progressed = n > 0 || progressed;
                        match self.connection.process_new_packets() {
                            Ok(state) => self.peer_closed = state.peer_has_closed(),
                            Err(e) => {
                                return self.fail(io::Error::new(io::ErrorKind::InvalidData, e));
                            }
                        }
                        if (self.transport_eof || self.peer_closed) && self.is_handshaking() {
                            return self.fail(io::Error::new(
                                io::ErrorKind::UnexpectedEof,
                                "TLS transport closed during handshake",
                            ));
                        }
                    }
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                    Err(e) if super::socket_interrupted(&e) => retry = true,
                    Err(e) => return self.fail(e),
                }
            }
            if !progressed {
                break;
            }
            retry |= round + 1 == IO_ROUNDS;
        }
        self.check_timeout()?;
        Ok(retry || read_budget == 0 || write_budget == 0)
    }

    /// Queue a TLS close-notify. The core reactor must poll to send it.
    pub fn send_close_notify(&mut self) {
        if !self.local_closed {
            self.connection.send_close_notify();
            self.local_closed = true;
        }
    }
}

impl<S: Read + Write> Read for TlsStream<S> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        self.check_timeout()?;
        self.connection.reader().read(buf)
    }
}

impl<S: Read + Write> TlsStream<S> {
    fn write_plaintext(
        &mut self,
        write: impl FnOnce(&mut rustls::Writer<'_>) -> io::Result<usize>,
    ) -> io::Result<usize> {
        self.check_timeout()?;
        if self.local_closed {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "TLS write after close-notify",
            ));
        }
        if self.is_handshaking() {
            return Err(would_block());
        }
        match write(&mut self.connection.writer()) {
            Ok(0) => Err(would_block()),
            result => result,
        }
    }
}

impl<S: Read + Write> Write for TlsStream<S> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        self.write_plaintext(|writer| writer.write(buf))
    }

    fn write_vectored(&mut self, bufs: &[IoSlice<'_>]) -> io::Result<usize> {
        if bufs.iter().all(|buf| buf.is_empty()) {
            return Ok(0);
        }
        self.write_plaintext(|writer| writer.write_vectored(bufs))
    }

    /// Inspect pending TLS output only; never read, write, or flush the transport.
    fn flush(&mut self) -> io::Result<()> {
        self.check_timeout()?;
        if self.is_handshaking() || self.connection.wants_write() {
            return Err(would_block());
        }
        Ok(())
    }
}

fn would_block() -> io::Error {
    io::Error::from(io::ErrorKind::WouldBlock)
}

enum Incoming {
    Server(hello::ClientHelloCapture),
    Client {
        server_name: ServerName<'static>,
        records: RecordBoundary,
    },
}

// rustls buffers partial records internally without exposing the byte count.
// Track only the five-byte record header and the remaining ciphertext length.
// rustls alone validates and interprets the contents.
#[derive(Default)]
struct RecordBoundary {
    header: [u8; 5],
    filled: usize,
    remaining: usize,
}

impl RecordBoundary {
    fn is_aligned(&self) -> bool {
        self.filled == 0 && self.remaining == 0
    }

    fn observe(&mut self, mut bytes: &[u8]) {
        while !bytes.is_empty() {
            if self.remaining != 0 {
                let n = self.remaining.min(bytes.len());
                self.remaining -= n;
                bytes = &bytes[n..];
                continue;
            }
            let n = (self.header.len() - self.filled).min(bytes.len());
            self.header[self.filled..self.filled + n].copy_from_slice(&bytes[..n]);
            self.filled += n;
            bytes = &bytes[n..];
            if self.filled == self.header.len() {
                self.remaining = u16::from_be_bytes([self.header[3], self.header[4]]) as usize;
                self.filled = 0;
            }
        }
    }
}

// Observe each successful transport read before rustls receives those bytes.
// A capture error prevents the bytes reaching rustls and becomes sticky.
struct ObservedReader<'a, S> {
    io: &'a mut S,
    incoming: &'a mut Incoming,
    remaining: usize,
}

impl<S: Read> Read for ObservedReader<'_, S> {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        let limit = bytes.len().min(self.remaining);
        if limit == 0 {
            return Err(would_block());
        }
        let n = self.io.read(&mut bytes[..limit])?;
        self.remaining -= n;
        match &mut self.incoming {
            Incoming::Server(capture) => capture.feed(&bytes[..n])?,
            Incoming::Client { records, .. } => records.observe(&bytes[..n]),
        }
        Ok(n)
    }
}

struct LimitedWriter<'a, S> {
    io: &'a mut S,
    remaining: usize,
}
impl<S: Write> Write for LimitedWriter<'_, S> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let limit = bytes.len().min(self.remaining);
        if limit == 0 {
            return Err(would_block());
        }
        let n = self.io.write(&bytes[..limit])?;
        self.remaining -= n;
        Ok(n)
    }

    fn write_vectored(&mut self, bufs: &[IoSlice<'_>]) -> io::Result<usize> {
        let Some(first) = bufs.iter().position(|slice| !slice.is_empty()) else {
            return Ok(0);
        };
        let bufs = &bufs[first..];
        if bufs.len() == 1 || bufs[0].len() >= self.remaining {
            return self.write(&bufs[0]);
        }
        // Most rustls batches fit in the remaining budget. Only construct a
        // temporary descriptor list when the budget cuts through a record.
        let mut left = self.remaining;
        let mut count = 0;
        while count < bufs.len() && bufs[count].len() <= left {
            left -= bufs[count].len();
            count += 1;
        }
        let n = if count == bufs.len() || left == 0 || count >= 64 {
            self.io.write_vectored(&bufs[..count])?
        } else {
            let mut prefix = [IoSlice::new(&[]); 64];
            prefix[..count].copy_from_slice(&bufs[..count]);
            prefix[count] = IoSlice::new(&bufs[count][..left]);
            self.io.write_vectored(&prefix[..=count])?
        };
        self.remaining -= n;
        Ok(n)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.io.flush()
    }
}

#[cfg(test)]
mod tests;
