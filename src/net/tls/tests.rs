use super::*;
use std::cell::RefCell;
use std::collections::VecDeque;
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::atomic::{AtomicUsize, Ordering};

#[derive(Clone)]
struct TestProfile {
    certificate: String,
    private_key: String,
}
impl TestProfile {
    fn load(&self) -> Result<Arc<rustls::ServerConfig>, String> {
        load_server_config(&self.certificate, &self.private_key)
    }
}

struct Fixture {
    directory: PathBuf,
    profile: TestProfile,
    certificate: rustls::pki_types::CertificateDer<'static>,
}
impl Fixture {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let directory = std::env::temp_dir().join(format!(
            "maia-tls-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&directory).unwrap();
        let generated = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        let cert = directory.join("server.pem");
        let key = directory.join("key.pem");
        std::fs::write(&cert, generated.cert.pem()).unwrap();
        std::fs::write(&key, generated.key_pair.serialize_pem()).unwrap();
        Self {
            directory,
            profile: TestProfile {
                certificate: cert.to_string_lossy().into_owned(),
                private_key: key.to_string_lossy().into_owned(),
            },
            certificate: generated.cert.der().clone(),
        }
    }

    fn client(&self) -> rustls::ClientConnection {
        let mut roots = rustls::RootCertStore::empty();
        roots.add(self.certificate.clone()).unwrap();
        #[allow(deprecated)] // ring is deliberately the sole crypto backend.
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let mut config = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        config.alpn_protocols = vec![b"http/1.1".to_vec()];
        rustls::ClientConnection::new(Arc::new(config), "localhost".try_into().unwrap()).unwrap()
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

#[derive(Default)]
struct Wire {
    bytes: VecDeque<u8>,
    eof: bool,
    blocked: bool,
    zero_write: bool,
}
#[derive(Default, Clone, Copy, Debug, PartialEq, Eq)]
struct Counts {
    reads: usize,
    writes: usize,
    flushes: usize,
    received: usize,
    sent: usize,
}
struct Endpoint {
    incoming: Rc<RefCell<Wire>>,
    outgoing: Rc<RefCell<Wire>>,
    counts: Rc<RefCell<Counts>>,
    chunk: usize,
}
fn pair(chunk: usize) -> (Endpoint, Endpoint) {
    let a = Rc::new(RefCell::new(Wire::default()));
    let b = Rc::new(RefCell::new(Wire::default()));
    (
        Endpoint {
            incoming: a.clone(),
            outgoing: b.clone(),
            counts: Default::default(),
            chunk,
        },
        Endpoint {
            incoming: b,
            outgoing: a,
            counts: Default::default(),
            chunk,
        },
    )
}
impl Read for Endpoint {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        self.counts.borrow_mut().reads += 1;
        let mut wire = self.incoming.borrow_mut();
        let n = bytes.len().min(wire.bytes.len()).min(self.chunk);
        if n == 0 {
            return if wire.eof { Ok(0) } else { Err(would_block()) };
        }
        for byte in &mut bytes[..n] {
            *byte = wire.bytes.pop_front().unwrap();
        }
        self.counts.borrow_mut().received += n;
        Ok(n)
    }
}
impl Write for Endpoint {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.counts.borrow_mut().writes += 1;
        let mut wire = self.outgoing.borrow_mut();
        if wire.blocked {
            return Err(would_block());
        }
        if wire.zero_write {
            return Ok(0);
        }
        let n = bytes.len().min(self.chunk);
        wire.bytes.extend(&bytes[..n]);
        self.counts.borrow_mut().sent += n;
        Ok(n)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.counts.borrow_mut().flushes += 1;
        Ok(())
    }
}

fn client_poll(client: &mut rustls::ClientConnection, io: &mut Endpoint) {
    for _ in 0..16 {
        if client.wants_write() {
            match client.write_tls(io) {
                Ok(_) => {}
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                Err(e) => panic!("client write: {e}"),
            }
        }
        if client.wants_read() {
            match client.read_tls(io) {
                Ok(_) => {
                    client.process_new_packets().unwrap();
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                Err(e) => panic!("client read: {e}"),
            }
        }
    }
}

fn handshake(
    server: &mut TlsStream<Endpoint>,
    client: &mut rustls::ClientConnection,
    io: &mut Endpoint,
) {
    for _ in 0..2000 {
        client_poll(client, io);
        server.poll_io().unwrap();
        if !server.is_handshaking() && !client.is_handshaking() {
            // Drain post-handshake session tickets before assertions on wire state.
            for _ in 0..20 {
                server.poll_io().unwrap();
                client_poll(client, io);
            }
            return;
        }
    }
    panic!("handshake did not complete");
}

#[test]
#[cfg(unix)]
fn sticky_tls_error_retains_the_io_code() {
    let fixture = Fixture::new();
    let (io, _peer) = pair(64);
    let mut stream =
        TlsStream::new(io, fixture.profile.load().unwrap(), Duration::from_secs(5)).unwrap();
    let _ = stream.fail::<()>(io::Error::from_raw_os_error(libc::ENOBUFS));
    assert_eq!(
        stream.check_timeout().unwrap_err().raw_os_error(),
        Some(libc::ENOBUFS)
    );
}

#[test]
fn pem_supports_the_three_unencrypted_key_encodings_and_crlf() {
    for label in ["PRIVATE KEY", "RSA PRIVATE KEY", "EC PRIVATE KEY"] {
        let pem = format!(" \r\n-----BEGIN {label}-----\r\nAQID\r\n-----END {label}-----");
        let keys = parse_pem::<PrivateKeyDer<'static>>(pem.as_bytes()).unwrap();
        assert_eq!(keys.len(), 1);
        assert_eq!(keys[0].secret_der(), &[1, 2, 3]);
    }
}

#[test]
fn pem_rejects_unknown_mixed_or_trailing_material_in_both_files() {
    let fixture = Fixture::new();
    let cert = std::fs::read_to_string(&fixture.profile.certificate).unwrap();
    let key = std::fs::read_to_string(&fixture.profile.private_key).unwrap();
    for (path, original, wrong, field) in [
        (&fixture.profile.certificate, &cert, &key, "certificate PEM"),
        (&fixture.profile.private_key, &key, &cert, "private_key PEM"),
    ] {
        for extra in [
            "-----BEGIN UNKNOWN-----\nAAAA\n-----END UNKNOWN-----",
            "trailing data",
            wrong.as_str(),
        ] {
            std::fs::write(path, format!("{original}\n{extra}")).unwrap();
            assert!(fixture.profile.load().unwrap_err().contains(field));
        }
        for invalid in [
            format!("-----BEGIN UNKNOWN-----\n{original}"),
            format!("{}junk", original.trim_end()),
        ] {
            std::fs::write(path, invalid).unwrap();
            assert!(fixture.profile.load().unwrap_err().contains(field));
        }
        std::fs::write(path, original).unwrap();
    }
    std::fs::write(&fixture.profile.certificate, format!("{cert}\n{cert}")).unwrap();
    fixture.profile.load().unwrap();
    std::fs::write(&fixture.profile.private_key, format!("{key}\n{key}")).unwrap();
    assert!(
        fixture
            .profile
            .load()
            .unwrap_err()
            .contains("exactly one key")
    );
}

#[test]
fn load_checks_pem_key_match_and_alpn_without_global_provider() {
    let fixture = Fixture::new();
    assert!(rustls::crypto::CryptoProvider::get_default().is_none());
    assert!(fixture.profile.load().unwrap().alpn_protocols.is_empty());
    let other = Fixture::new();
    let mut profile = fixture.profile.clone();
    profile.private_key = other.profile.private_key.clone();
    assert!(profile.load().is_err());
    std::fs::write(&fixture.profile.private_key, "not a key").unwrap();
    assert!(fixture.profile.load().is_err());
    std::fs::write(
        &fixture.profile.certificate,
        "-----BEGIN CERTIFICATE-----
invalid!
-----END CERTIFICATE-----",
    )
    .unwrap();
    assert!(fixture.profile.load().is_err());
    std::fs::write(
        &fixture.profile.certificate,
        vec![b'x'; MAX_PEM_BYTES as usize + 1],
    )
    .unwrap();
    assert!(fixture.profile.load().unwrap_err().contains("exceeds"));
}

#[test]
fn encrypted_round_trip_with_partial_io_and_clean_close() {
    let fixture = Fixture::new();
    let (server_io, mut client_io) = pair(37);
    let wire = client_io.incoming.clone();
    let counts = server_io.counts.clone();
    let mut server = TlsStream::new(
        server_io,
        fixture.profile.load().unwrap(),
        Duration::from_secs(10),
    )
    .unwrap();
    let mut client = fixture.client();
    assert_eq!(
        server.write(b"early").unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    assert_eq!(
        server.read(&mut [0; 1]).unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    handshake(&mut server, &mut client, &mut client_io);
    assert_eq!(client.alpn_protocol(), None);
    assert_eq!(server.negotiated_alpn(), None);
    assert!(server.client_hello().is_some());
    let progress = server.io_progress();
    assert!(progress > 0);
    let before_write = server.write_progress();
    assert_eq!(server.write(b"secret response").unwrap(), 15);
    assert_eq!(server.write_progress(), before_write);
    assert_eq!(
        server.io_progress(),
        progress,
        "plaintext writes are not wire progress"
    );
    assert!(
        wire.borrow().bytes.is_empty(),
        "write must not access transport"
    );
    assert_eq!(
        server.flush().unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    assert_eq!(server.io_progress(), progress);
    server.poll_io().unwrap();
    server.flush().unwrap();
    assert!(server.io_progress() > progress);
    let ciphertext: Vec<_> = wire.borrow().bytes.iter().copied().collect();
    assert_eq!(
        server.write_progress() - before_write,
        ciphertext.len() as u64
    );
    assert!(!ciphertext.windows(15).any(|w| w == b"secret response"));
    client_poll(&mut client, &mut client_io);
    let mut response = [0; 15];
    client.reader().read_exact(&mut response).unwrap();
    assert_eq!(&response, b"secret response");
    let written = server.write_progress();
    let progress = server.io_progress();
    client.writer().write_all(b"secret request").unwrap();
    client_poll(&mut client, &mut client_io);
    server.poll_io().unwrap();
    assert!(server.io_progress() > progress);
    assert_eq!(
        server.write_progress(),
        written,
        "reads cannot count as writes"
    );
    let before = *counts.borrow();
    let mut request = [0; 14];
    server.read_exact(&mut request).unwrap();
    assert_eq!(&request, b"secret request");
    assert_eq!(
        counts.borrow().reads,
        before.reads,
        "plaintext reads do not poll"
    );
    let progress = server.io_progress();
    server.poll_io().unwrap();
    assert_eq!(
        server.io_progress(),
        progress,
        "WouldBlock is not wire progress"
    );
    client.send_close_notify();
    client_poll(&mut client, &mut client_io);
    server.poll_io().unwrap();
    assert_eq!(server.read(&mut [0; 1]).unwrap(), 0);
    server.send_close_notify();
    server.send_close_notify();
    assert!(server.wants_write());
    assert_eq!(
        server.flush().unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    server.poll_io().unwrap();
    server.flush().unwrap();
    assert_eq!(
        server.write(b"x").unwrap_err().kind(),
        io::ErrorKind::BrokenPipe
    );
    client_poll(&mut client, &mut client_io);
    assert_eq!(client.reader().read(&mut [0; 1]).unwrap(), 0);
}

#[test]
fn vectored_plaintext_uses_one_record_and_respects_backpressure() {
    use std::io::IoSlice;
    let fixture = Fixture::new();
    let (io, mut peer) = pair(usize::MAX);
    let counts = io.counts.clone();
    let mut server =
        TlsStream::new(io, fixture.profile.load().unwrap(), Duration::from_secs(10)).unwrap();
    let mut client = fixture.client();
    let parts = [
        IoSlice::new(b"head"),
        IoSlice::new(b""),
        IoSlice::new(b"body"),
    ];
    assert_eq!(server.write_vectored(&[]).unwrap(), 0);
    assert_eq!(
        server.write_vectored(&parts).unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    handshake(&mut server, &mut client, &mut peer);
    let before = counts.borrow().writes;
    assert_eq!(server.write_vectored(&parts).unwrap(), 8);
    assert_eq!(counts.borrow().writes, before);
    server.poll_io().unwrap();
    assert_eq!(counts.borrow().writes, before + 1);
    client_poll(&mut client, &mut peer);
    let mut received = [0; 8];
    client.reader().read_exact(&mut received).unwrap();
    assert_eq!(&received, b"headbody");

    let large = vec![7; BUFFER_LIMIT * 2];
    let written = server
        .write_vectored(&[IoSlice::new(b"h"), IoSlice::new(&large)])
        .unwrap();
    assert!(written > 1 && written <= BUFFER_LIMIT);
    assert_eq!(
        server.write_vectored(&parts).unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    server.send_close_notify();
    assert_eq!(
        server.write_vectored(&parts).unwrap_err().kind(),
        io::ErrorKind::BrokenPipe
    );
}

#[test]
fn limited_ciphertext_vectors_honor_budget_short_writes_and_would_block() {
    use std::io::IoSlice;
    let parts = [
        IoSlice::new(b""),
        IoSlice::new(b"abc"),
        IoSlice::new(b"def"),
    ];
    let mut buffer = Vec::new();
    let mut writer = LimitedWriter {
        io: &mut buffer,
        remaining: 5,
    };
    assert_eq!(writer.write_vectored(&parts).unwrap(), 5);
    assert_eq!(writer.remaining, 0);
    assert_eq!(
        writer.write_vectored(&parts).unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    assert_eq!(buffer, b"abcde");

    let (mut io, _) = pair(2);
    let mut writer = LimitedWriter {
        io: &mut io,
        remaining: 7,
    };
    writer.io.outgoing.borrow_mut().blocked = true;
    assert_eq!(
        writer.write_vectored(&parts).unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    assert_eq!(writer.remaining, 7);
    writer.io.outgoing.borrow_mut().blocked = false;
    assert_eq!(writer.write_vectored(&parts).unwrap(), 2);
    assert_eq!(writer.remaining, 5);
}

#[test]
fn slow_ciphertext_writer_has_bounded_buffer_and_flush_pending() {
    let fixture = Fixture::new();
    let (server_io, mut client_io) = pair(usize::MAX);
    let wire = server_io.outgoing.clone();
    let counts = server_io.counts.clone();
    let mut server = TlsStream::new(
        server_io,
        fixture.profile.load().unwrap(),
        Duration::from_secs(10),
    )
    .unwrap();
    let mut client = fixture.client();
    handshake(&mut server, &mut client, &mut client_io);
    wire.borrow_mut().blocked = true;
    let data = vec![b'a'; BUFFER_LIMIT * 4];
    let n = server.write(&data).unwrap();
    assert!(n <= BUFFER_LIMIT);
    assert_eq!(
        server.write(&data).unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    let before = *counts.borrow();
    assert_eq!(
        server.flush().unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    let after = *counts.borrow();
    assert_eq!(after.writes, before.writes);
    assert_eq!(after.reads, before.reads);
    wire.borrow_mut().blocked = false;
    for _ in 0..10 {
        server.poll_io().unwrap();
        match server.flush() {
            Ok(()) => break,
            Err(e) => assert_eq!(e.kind(), io::ErrorKind::WouldBlock),
        }
        client_poll(&mut client, &mut client_io);
    }
    let mut received = Vec::new();
    for _ in 0..100 {
        client_poll(&mut client, &mut client_io);
        let mut bytes = [0; 16 * 1024];
        match client.reader().read(&mut bytes) {
            Ok(n) => received.extend_from_slice(&bytes[..n]),
            Err(e) => assert_eq!(e.kind(), io::ErrorKind::WouldBlock),
        }
        if received.len() == n {
            break;
        }
    }
    assert_eq!(received, data[..n]);
}

#[test]
fn handshake_timeout_is_sticky_and_zero_timeout_rejected() {
    let fixture = Fixture::new();
    let config = fixture.profile.load().unwrap();
    let (io, _) = pair(100);
    assert!(TlsStream::new(io, config.clone(), Duration::ZERO).is_err());
    let (io, _) = pair(100);
    let counts = io.counts.clone();
    let mut stream = TlsStream::new(io, config, Duration::from_millis(10)).unwrap();
    assert!(stream.wants_read());
    assert!(!stream.wants_write());
    stream.check_timeout().unwrap();
    stream.started = Instant::now() - Duration::from_secs(1);
    assert_eq!(
        stream.check_timeout().unwrap_err().kind(),
        io::ErrorKind::TimedOut
    );
    assert_eq!(counts.borrow().reads, 0);
    assert_eq!(counts.borrow().writes, 0);
    assert!(!stream.wants_read());
    assert!(!stream.wants_write());
    assert_eq!(
        stream.poll_io().unwrap_err().kind(),
        io::ErrorKind::TimedOut
    );
    assert_eq!(
        stream.read(&mut [0; 1]).unwrap_err().kind(),
        io::ErrorKind::TimedOut
    );
    assert_eq!(
        stream.write(b"x").unwrap_err().kind(),
        io::ErrorKind::TimedOut
    );
}

#[test]
fn plaintext_and_handshake_eof_are_rejected() {
    let fixture = Fixture::new();
    let config = fixture.profile.load().unwrap();
    let (io, mut peer) = pair(100);
    peer.write_all(
        b"GET / HTTP/1.1
Host: localhost

",
    )
    .unwrap();
    let mut stream = TlsStream::new(io, config.clone(), Duration::from_secs(10)).unwrap();
    assert_eq!(
        stream.poll_io().unwrap_err().kind(),
        io::ErrorKind::InvalidData
    );
    assert_eq!(
        stream.poll_io().unwrap_err().kind(),
        io::ErrorKind::InvalidData
    );
    let (io, _) = pair(100);
    io.incoming.borrow_mut().eof = true;
    let mut stream = TlsStream::new(io, config, Duration::from_secs(10)).unwrap();
    assert_eq!(
        stream.poll_io().unwrap_err().kind(),
        io::ErrorKind::UnexpectedEof
    );
}

#[test]
fn unclean_eof_delivers_queued_plaintext_before_unexpected_eof() {
    let fixture = Fixture::new();
    let (io, mut peer) = pair(usize::MAX);
    let incoming = io.incoming.clone();
    let mut stream =
        TlsStream::new(io, fixture.profile.load().unwrap(), Duration::from_secs(10)).unwrap();
    let mut client = fixture.client();
    handshake(&mut stream, &mut client, &mut peer);
    client.writer().write_all(b"last data").unwrap();
    client_poll(&mut client, &mut peer);
    incoming.borrow_mut().eof = true;
    stream.poll_io().unwrap();
    let mut bytes = [0; 9];
    stream.read_exact(&mut bytes).unwrap();
    assert_eq!(&bytes, b"last data");
    // rustls applies read backpressure while plaintext is queued; the next poll
    // can observe transport EOF only after the application drains that plaintext.
    stream.poll_io().unwrap();
    assert_eq!(
        stream.read(&mut [0; 1]).unwrap_err().kind(),
        io::ErrorKind::UnexpectedEof
    );
}

#[test]
fn poll_budget_and_transport_write_zero() {
    let fixture = Fixture::new();
    let (io, mut peer) = pair(1);
    let counts = io.counts.clone();
    let outgoing = io.outgoing.clone();
    let mut stream =
        TlsStream::new(io, fixture.profile.load().unwrap(), Duration::from_secs(10)).unwrap();
    let mut client = fixture.client();
    // Queue the ClientHello with a larger write chunk, then force one-byte server reads.
    peer.chunk = usize::MAX;
    client_poll(&mut client, &mut peer);
    stream.poll_io().unwrap();
    assert!(counts.borrow().reads <= IO_ROUNDS);
    assert!(counts.borrow().received <= IO_BUDGET);
    outgoing.borrow_mut().zero_write = true;
    for _ in 0..200 {
        match stream.poll_io() {
            Ok(()) => {}
            Err(e) => {
                assert_eq!(e.kind(), io::ErrorKind::WriteZero);
                return;
            }
        }
    }
    panic!("expected WriteZero");
}

#[test]
fn alpn_is_opt_in_and_application_hooks_never_touch_transport() {
    let fixture = Fixture::new();
    let mut config = fixture.profile.load().unwrap();
    Arc::make_mut(&mut config).alpn_protocols = vec![b"http/1.1".to_vec()];
    let (io, mut peer) = pair(usize::MAX);
    let counts = io.counts.clone();
    let mut stream = TlsStream::new(io, config, Duration::from_secs(10)).unwrap();
    let mut client = fixture.client();
    assert!(stream.client_hello().is_none());
    let before = *counts.borrow();
    assert_eq!(
        stream.flush().unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    stream.check_timeout().unwrap();
    assert_eq!(*counts.borrow(), before);
    handshake(&mut stream, &mut client, &mut peer);
    assert_eq!(stream.negotiated_alpn(), Some(b"http/1.1".as_slice()));
    assert_eq!(client.alpn_protocol(), stream.negotiated_alpn());
    // A completed handshake is not subject to its old handshake deadline.
    stream.started = Instant::now() - Duration::from_secs(60);
    let before = *counts.borrow();
    stream.flush().unwrap();
    stream.check_timeout().unwrap();
    assert_eq!(
        stream.read(&mut [0; 1]).unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    assert_eq!(stream.write(b"queued").unwrap(), 6);
    assert!(stream.wants_write());
    assert_eq!(
        stream.flush().unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    stream.send_close_notify();
    assert_eq!(
        *counts.borrow(),
        before,
        "only poll_io may use the transport"
    );
}

#[test]
fn raw_client_hello_survives_rejected_handshake_and_sticky_failure() {
    let fixture = Fixture::new();
    let mut config = fixture.profile.load().unwrap();
    // The client offers only HTTP/1.1: rustls rejects this ALPN mismatch.
    Arc::make_mut(&mut config).alpn_protocols = vec![b"h2".to_vec()];
    let (io, mut peer) = pair(37);
    let counts = io.counts.clone();
    let incoming = io.incoming.clone();
    let mut stream = TlsStream::new(io, config, Duration::from_secs(10)).unwrap();
    let mut client = fixture.client();
    client_poll(&mut client, &mut peer);
    let offered: Vec<_> = incoming.borrow().bytes.iter().copied().collect();
    assert_eq!(offered[0], 22);
    let record_len = u16::from_be_bytes([offered[3], offered[4]]) as usize;
    assert_eq!(offered.len(), record_len + 5);
    for _ in 0..100 {
        client_poll(&mut client, &mut peer);
        if let Err(error) = stream.poll_io() {
            assert_eq!(error.kind(), io::ErrorKind::InvalidData);
            let hello = stream
                .client_hello()
                .expect("capture precedes rustls rejection");
            assert_eq!(hello.raw_handshake[0], 1);
            assert_eq!(hello.legacy_version, 0x0303);
            assert!(!hello.cipher_suites.is_empty());
            assert_eq!(hello.raw_handshake, offered[5..]);
            assert_eq!(hello.alpn().unwrap().unwrap(), vec![b"http/1.1".as_slice()]);
            assert_eq!(hello.server_name().unwrap(), Some(b"localhost".as_slice()));
            let raw = hello.raw_handshake.clone();
            let before = *counts.borrow();
            assert_eq!(stream.poll_io().unwrap_err().kind(), error.kind());
            assert_eq!(stream.check_timeout().unwrap_err().kind(), error.kind());
            assert_eq!(stream.client_hello().unwrap().raw_handshake, raw);
            assert_eq!(*counts.borrow(), before);
            return;
        }
    }
    panic!("expected ALPN rejection");
}

#[test]
fn pem_loader_rejects_empty_extra_and_wrong_kind_material() {
    let fixture = Fixture::new();
    let certificate = std::fs::read(&fixture.profile.certificate).unwrap();
    let key = std::fs::read(&fixture.profile.private_key).unwrap();
    std::fs::write(&fixture.profile.certificate, b"").unwrap();
    assert!(
        fixture
            .profile
            .load()
            .unwrap_err()
            .contains("no certificates")
    );
    std::fs::write(&fixture.profile.certificate, &key).unwrap();
    assert!(fixture.profile.load().unwrap_err().contains("only X509"));
    std::fs::write(&fixture.profile.certificate, &certificate).unwrap();
    std::fs::write(&fixture.profile.private_key, [&key[..], &key[..]].concat()).unwrap();
    assert!(fixture.profile.load().unwrap_err().contains("exactly one"));
    std::fs::write(&fixture.profile.private_key, &certificate).unwrap();
    assert!(
        fixture
            .profile
            .load()
            .unwrap_err()
            .contains("only a private key")
    );
}

#[test]
fn tls12_round_trip_uses_protocol_neutral_core() {
    let fixture = Fixture::new();
    let mut roots = rustls::RootCertStore::empty();
    roots.add(fixture.certificate.clone()).unwrap();
    #[allow(deprecated)] // ring is the explicit, process-local provider.
    let mut client_config = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_protocol_versions(&[&rustls::version::TLS12])
    .unwrap()
    .with_root_certificates(roots)
    .with_no_client_auth();
    client_config.alpn_protocols = vec![b"custom-protocol".to_vec()];
    let mut server_config = fixture.profile.load().unwrap();
    Arc::make_mut(&mut server_config).alpn_protocols = vec![b"custom-protocol".to_vec()];
    let (io, mut peer) = pair(37);
    let mut stream = TlsStream::new(io, server_config, Duration::from_secs(10)).unwrap();
    let mut client =
        rustls::ClientConnection::new(Arc::new(client_config), "localhost".try_into().unwrap())
            .unwrap();
    handshake(&mut stream, &mut client, &mut peer);
    assert_eq!(
        client.protocol_version(),
        Some(rustls::ProtocolVersion::TLSv1_2)
    );
    assert_eq!(
        stream.negotiated_alpn(),
        Some(b"custom-protocol".as_slice())
    );
    assert!(stream.client_hello().is_some());
    stream.write_all(b"custom payload").unwrap();
    stream.poll_io().unwrap();
    client_poll(&mut client, &mut peer);
    let mut payload = [0; 14];
    client.reader().read_exact(&mut payload).unwrap();
    assert_eq!(&payload, b"custom payload");
}

fn versioned_client_config(
    fixture: &Fixture,
    version: &'static rustls::SupportedProtocolVersion,
) -> Arc<rustls::ClientConfig> {
    let mut roots = rustls::RootCertStore::empty();
    roots.add(fixture.certificate.clone()).unwrap();
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    Arc::new(
        rustls::ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(&[version])
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth(),
    )
}

// Reuse this exact ClientConfig Arc for subsequent connections: its shared
// session store receives post-handshake TLS 1.3 tickets in handshake().
fn session_handshake(
    server_config: Arc<rustls::ServerConfig>,
    client_config: Arc<rustls::ClientConfig>,
    expected: rustls::HandshakeKind,
) {
    let (io, mut peer) = pair(37);
    let mut stream = TlsStream::new(io, server_config, Duration::from_secs(10)).unwrap();
    assert_eq!(stream.server_name(), None);
    assert_eq!(stream.protocol_version(), None);
    assert_eq!(stream.cipher_suite(), None);
    assert!(!stream.resumed());
    let mut client =
        rustls::ClientConnection::new(client_config, "localhost".try_into().unwrap()).unwrap();
    handshake(&mut stream, &mut client, &mut peer);
    assert_eq!(client.handshake_kind(), Some(expected));
    assert_eq!(stream.connection.handshake_kind(), Some(expected));
    assert_eq!(stream.resumed(), expected == rustls::HandshakeKind::Resumed);
    assert_eq!(stream.server_name(), Some("localhost"));
    assert_eq!(
        stream.protocol_version(),
        client.protocol_version().map(u16::from)
    );
    assert_eq!(
        stream.cipher_suite(),
        client
            .negotiated_cipher_suite()
            .map(|suite| u16::from(suite.suite()))
    );
    assert!(stream.client_hello().is_some());
    // A resumed handshake still carries application data normally.
    stream.write_all(b"session payload").unwrap();
    stream.poll_io().unwrap();
    client_poll(&mut client, &mut peer);
    let mut payload = [0; 15];
    client.reader().read_exact(&mut payload).unwrap();
    assert_eq!(&payload, b"session payload");
}

#[test]
fn tls12_and_tls13_resume_with_shared_config_arc() {
    let fixture = Fixture::new();
    for version in [&rustls::version::TLS12, &rustls::version::TLS13] {
        let server = fixture.profile.load().unwrap();
        let client = versioned_client_config(&fixture, version);
        assert!(server.session_storage.can_cache());
        assert!(!server.ticketer.enabled(), "resumption is stateful only");
        assert_eq!(server.send_tls13_tickets, 2);
        session_handshake(server.clone(), client.clone(), rustls::HandshakeKind::Full);
        session_handshake(
            server.clone(),
            client.clone(),
            rustls::HandshakeKind::Resumed,
        );
        session_handshake(server, client, rustls::HandshakeKind::Resumed);
    }
}

#[test]
fn tls12_and_tls13_disabled_sessions_always_perform_full_handshakes() {
    let fixture = Fixture::new();
    for version in [&rustls::version::TLS12, &rustls::version::TLS13] {
        let mut server = fixture.profile.load().unwrap();
        let client = versioned_client_config(&fixture, version);
        session_handshake(server.clone(), client.clone(), rustls::HandshakeKind::Full);
        configure_sessions(
            Arc::make_mut(&mut server),
            &SessionPolicy {
                enabled: false,
                ..SessionPolicy::default()
            },
        )
        .unwrap();
        assert!(!server.session_storage.can_cache());
        assert!(!server.ticketer.enabled());
        assert_eq!(server.send_tls13_tickets, 0);
        // The client still holds tickets/sessions from the enabled configuration.
        session_handshake(server.clone(), client.clone(), rustls::HandshakeKind::Full);
        session_handshake(server, client, rustls::HandshakeKind::Full);
    }
}

#[test]
fn separately_loaded_and_reconfigured_generations_never_share_sessions() {
    let fixture = Fixture::new();
    for version in [&rustls::version::TLS12, &rustls::version::TLS13] {
        let server = fixture.profile.load().unwrap();
        let other = fixture.profile.load().unwrap();
        assert!(!Arc::ptr_eq(
            &server.session_storage,
            &other.session_storage
        ));
        let client = versioned_client_config(&fixture, version);
        session_handshake(server.clone(), client.clone(), rustls::HandshakeKind::Full);
        let mut next_generation = (*server).clone();
        configure_sessions(&mut next_generation, &SessionPolicy::default()).unwrap();
        assert!(!Arc::ptr_eq(
            &server.session_storage,
            &next_generation.session_storage
        ));
        session_handshake(
            Arc::new(next_generation),
            client.clone(),
            rustls::HandshakeKind::Full,
        );
        // Refresh tickets from the original configuration before probing an
        // independently loaded configuration with identical certificate material.
        let client = versioned_client_config(&fixture, version);
        session_handshake(server, client.clone(), rustls::HandshakeKind::Full);
        session_handshake(other, client, rustls::HandshakeKind::Full);
    }
}

#[test]
fn configuration_failure_is_atomic_and_zero_tls13_tickets_does_not_disable_tls12() {
    let fixture = Fixture::new();
    let mut server = (*fixture.profile.load().unwrap()).clone();
    #[allow(deprecated)]
    let ticketer = rustls::crypto::ring::Ticketer::new().unwrap();
    server.ticketer = ticketer;
    let previous = server.session_storage.clone();
    assert!(
        configure_sessions(
            &mut server,
            &SessionPolicy {
                capacity: 0,
                ..SessionPolicy::default()
            }
        )
        .is_err()
    );
    assert!(Arc::ptr_eq(&server.session_storage, &previous));
    assert_eq!(server.send_tls13_tickets, 2);
    assert!(
        server.ticketer.enabled(),
        "invalid policy must not alter existing ticketer"
    );
    configure_sessions(
        &mut server,
        &SessionPolicy {
            tls13_tickets: 0,
            ..SessionPolicy::default()
        },
    )
    .unwrap();
    assert!(
        !server.ticketer.enabled(),
        "valid policy replaces even a previously enabled stateless ticketer"
    );
    let server = Arc::new(server);
    for version in [&rustls::version::TLS12, &rustls::version::TLS13] {
        let client = versioned_client_config(&fixture, version);
        session_handshake(server.clone(), client.clone(), rustls::HandshakeKind::Full);
        let expected = if version == &rustls::version::TLS12 {
            rustls::HandshakeKind::Resumed
        } else {
            rustls::HandshakeKind::Full
        };
        session_handshake(server.clone(), client, expected);
    }
}

mod context;
