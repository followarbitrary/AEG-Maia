use super::*;

fn ipv4() -> ProxyEndpoints {
    ProxyEndpoints {
        source: "192.0.2.11:4567".parse().unwrap(),
        destination: "198.51.100.22:443".parse().unwrap(),
    }
}

#[test]
fn encodes_text_and_network_byte_order_and_accepts_fragmented_headers() {
    let text = b"PROXY TCP4 192.0.2.11 198.51.100.22 4567 443\r\n";
    let binary =
        b"\r\n\r\n\0\r\nQUIT\n\x21\x11\0\x0c\xc0\0\x02\x0b\xc6\x33\x64\x16\x11\xd7\x01\xbb";
    for (version, expected) in [(Version::V1, &text[..]), (Version::V2, &binary[..])] {
        assert_eq!(encode(version, Some(ipv4())).unwrap(), expected);
        for split in 0..expected.len() {
            assert_eq!(decode(&expected[..split]).unwrap(), None);
        }
        let (info, consumed) = decode(&[expected, b"payload"].concat()).unwrap().unwrap();
        assert_eq!(consumed, expected.len());
        assert_eq!(info.version, version);
        assert_eq!(info.endpoints, Some(ipv4()));
        assert_eq!(info.tlvs().count(), 0);
    }
}

fn ipv6() -> ProxyEndpoints {
    ProxyEndpoints {
        source: "[2001:db8::1]:0".parse().unwrap(),
        destination: "[::1]:65535".parse().unwrap(),
    }
}

fn invalid(input: &[u8]) {
    assert_eq!(
        decode(input).unwrap_err().kind(),
        ErrorKind::InvalidData,
        "{input:?}"
    );
}

fn v2(command: u8, family: u8, payload: &[u8]) -> Vec<u8> {
    let mut input = b"\r\n\r\n\0\r\nQUIT\n".to_vec();
    input.extend([command, family]);
    input.extend((payload.len() as u16).to_be_bytes());
    input.extend(payload);
    input
}

#[test]
fn ipv6_ports_and_mismatched_families() {
    for version in [Version::V1, Version::V2] {
        let wire = encode(version, Some(ipv6())).unwrap();
        match version {
            Version::V1 => assert_eq!(wire, b"PROXY TCP6 2001:db8::1 ::1 0 65535\r\n"),
            Version::V2 => {
                assert_eq!(&wire[12..20], &[0x21, 0x21, 0, 36, 0x20, 1, 0xd, 0xb8]);
                assert_eq!(&wire[47..], &[1, 0, 0, 255, 255]);
            }
        }
        assert_eq!(decode(&wire).unwrap().unwrap().0.endpoints, Some(ipv6()));
        let mixed = ProxyEndpoints {
            source: ipv4().source,
            ..ipv6()
        };
        assert_eq!(
            encode(version, Some(mixed)).unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
    }
}

#[test]
fn v1_mapped_ipv6_uses_hexadecimal_tcp6_for_both_addresses() {
    let pair = ProxyEndpoints {
        source: "[::ffff:192.0.2.1]:4567".parse().unwrap(),
        destination: "[::ffff:198.51.100.22]:443".parse().unwrap(),
    };
    let expected = b"PROXY TCP6 ::ffff:c000:201 ::ffff:c633:6416 4567 443\r\n";
    assert_eq!(encode(Version::V1, Some(pair)).unwrap(), expected);
    assert_eq!(decode(expected).unwrap().unwrap().0.endpoints, Some(pair));
    // Keep accepting the mixed notation used by some proxies.
    let mixed = b"PROXY TCP6 ::ffff:192.0.2.1 ::ffff:198.51.100.22 4567 443\r\n";
    assert_eq!(decode(mixed).unwrap().unwrap().0.endpoints, Some(pair));
}

#[test]
fn sender_encodes_maximum_tcp_headers_inline_like_the_public_codec() {
    let address = "[ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff]:65535"
        .parse()
        .unwrap();
    let max = ProxyEndpoints {
        source: address,
        destination: address,
    };
    for (version, expected) in [
        (Version::V1, b"PROXY TCP6 ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff 65535 65535\r\n".to_vec()),
        (Version::V2, v2(0x21, 0x21, &[0xff; 36])),
    ] {
        assert_eq!(encode(version, Some(max)).unwrap(), expected);
        for endpoints in [Some(max), Some(ipv4()), None] {
            let mut sender = Sender::new(version, endpoints).unwrap();
            let mut emitted = Vec::new();
            assert_eq!(sender.send(&mut emitted).unwrap(), Progress::Ready(()));
            assert_eq!(emitted, encode(version, endpoints).unwrap());
        }
    }
    assert!(!std::mem::needs_drop::<Sender>());
}

#[test]
fn unknown_or_local_never_supplies_an_identity() {
    assert_eq!(encode(Version::V1, None).unwrap(), b"PROXY UNKNOWN\r\n");
    assert_eq!(encode(Version::V2, None).unwrap(), v2(0x21, 0, &[]));
    let mut local = Vec::new();
    assert_eq!(
        Sender::local().send(&mut local).unwrap(),
        Progress::Ready(())
    );
    assert_eq!(local, v2(0x20, 0, &[]));
    for wire in [
        b"PROXY UNKNOWN\r\n".to_vec(),
        b"PROXY UNKNOWN address data ignored\r\n".to_vec(),
        v2(0x21, 0, &[]),
        v2(0x21, 0x12, &[0; 12]),
        v2(0x21, 0x22, &[0; 36]),
        v2(0x21, 0x31, &[0; 216]),
        v2(0x21, 0x32, &[0; 216]),
        v2(0x20, 0xff, &[0xcc; 13]),
    ] {
        let (info, consumed) = decode(&wire).unwrap().unwrap();
        assert_eq!(consumed, wire.len());
        assert_eq!(info.endpoints, None);
        assert_eq!(info.command == Command::Local, wire[12] == 0x20);
        assert_eq!(info.tlvs().count(), 0);
    }
}

#[test]
fn v1_unknown_ignores_the_suffix_only_within_a_valid_line() {
    let wire = b"PROXY UNKNOWN health\tcheck \xff\0\r\n";
    for split in 0..wire.len() {
        assert_eq!(decode(&wire[..split]).unwrap(), None);
    }
    let (info, consumed) = decode(&[&wire[..], b"payload"].concat()).unwrap().unwrap();
    assert_eq!(info.version, Version::V1);
    assert_eq!(info.endpoints, None);
    assert_eq!(consumed, wire.len());
    invalid(b"PROXY UNKNOWN\tcheck\r\n");
    invalid(b"PROXY UNKNOWN health\rcheck\r\n");
    invalid(b"PROXY UNKNOWN health\ncheck\r\n");
    invalid(b"PROXY UNKNOWNx health\tcheck\r\n");
}

#[test]
fn text_rejects_invalid_framing_addresses_and_ports() {
    for invalid_line in [
        "GET / HTTP/1.1\r\n",
        "PROXY  UNKNOWN\r\n",
        "PROXY UNKNOWNB\r\n",
        "PROXY UNKNOWN\rX\r\n",
        "PROXY UNKNOWN\n",
        "PROXY TCP4 1.2.3.4 1.2.3.4 10\r\n",
        "PROXY TCP4 01.2.3.4 1.2.3.4 10 20\r\n",
        "PROXY TCP4 1.2.3.4 1.2.3.4 10 20 \r\n",
        "PROXY TCP4 1.2.3.4 1.2.3.4 10 65536\r\n",
        "PROXY TCP4 1.2.3.4 1.2.3.4 +10 20\r\n",
        "PROXY TCP4 1.2.3.4 1.2.3.4 10 00\r\n",
        "PROXY TCP4 1.2.3.4 ::1 10 20\r\n",
        "PROXY TCP6 1.2.3.4 1.2.3.4 10 20\r\n",
        "PROXY TCP6 ::1 ::2 10 20 extra\r\n",
    ] {
        invalid(invalid_line.as_bytes());
    }
    let mut max = b"PROXY UNKNOWN ".to_vec();
    max.resize(MAX_V1_BYTES - 2, b'x');
    max.extend(b"\r\n");
    assert_eq!(decode(&max).unwrap().unwrap().1, 107);
    max.insert(14, b'x');
    invalid(&max);
}

#[test]
fn v2_length_limits_and_family_minimums() {
    for (command, family, len) in [
        (0x22, 0x11, 12),
        (0x11, 0x11, 12),
        (0x21, 0xff, 0),
        (0x21, 0x11, 11),
        (0x21, 0x21, 35),
        (0x21, 0x31, 215),
    ] {
        invalid(&v2(command, family, &vec![0; len]));
    }
    let mut limit = v2(0x20, 0x11, &[0; MAX_V2_BYTES - 16]);
    assert_eq!(decode(&limit).unwrap().unwrap().1, MAX_V2_BYTES);
    limit[15] += 1;
    invalid(&limit[..16]);
    limit[11] = b'!';
    invalid(&limit[..12]);
}

#[test]
fn verifies_crc32c_over_exact_frame_and_exposes_tlvs_in_wire_order() {
    let mut wire = encode(Version::V2, Some(ipv4())).unwrap();
    wire[15] += 16;
    wire.extend(b"\x01\0\x02h2\x03\0\x04\x2a\xa3\x6d\x07\xea\0\x01Z");
    wire.extend(b"payload");
    let (info, len) = decode(&wire).unwrap().unwrap();
    assert_eq!(len, 44);
    assert_eq!(
        info.tlvs().collect::<Vec<_>>(),
        [
            (1, &b"h2"[..]),
            (3, &b"\x2a\xa3\x6d\x07"[..]),
            (0xea, &b"Z"[..]),
        ]
    );
    wire[16] ^= 1;
    invalid(&wire);
    wire[16] ^= 1;
    wire[43] ^= 1;
    invalid(&wire);
}

#[test]
fn rejects_truncated_tlvs_bad_crc_sizes_and_malformed_ssl_sub_tlvs() {
    for payload in [
        &b"\x01"[..],
        b"\x01\0",
        b"\x01\0\x02x",
        b"\x03\0\x01x",
        b"\x03\0\x04xxxx\x03\0\x04xxxx",
        b"\x20\0\x04xxxx",
        b"\x20\0\x06xxxxx\x21",
        b"\x20\0\x08xxxxx\x21\0\x01",
    ] {
        invalid(&v2(0x21, 0, payload));
    }
    let tls = v2(0x21, 0, b"\x20\0\x09xxxxx\x21\0\x01x");
    assert_eq!(decode(&tls).unwrap().unwrap().0.tlvs().count(), 1);
}

use std::net::{TcpListener, TcpStream};
use std::time::{Duration, Instant};

fn pair() -> (TcpStream, Connection) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    client.set_nodelay(true).unwrap();
    let (stream, _) = listener.accept().unwrap();
    stream.set_nonblocking(true).unwrap();
    let mut connection = Connection::new(stream);
    connection.watch_io(std::task::Waker::noop().clone());
    (client, connection)
}

fn finish(receiver: &mut Receiver, socket: &mut Connection) -> io::Result<ProxyInfo> {
    let end = Instant::now() + Duration::from_secs(5);
    loop {
        match receiver.poll(socket)? {
            Progress::Ready(info) => return Ok(info),
            Progress::Pending | Progress::Yield => {
                assert!(Instant::now() < end, "stuck receiving header");
                std::thread::yield_now();
            }
        }
    }
}

#[test]
fn receiver_handles_fragments_and_leaves_coalesced_tls_record_untouched() {
    for version in [Version::V1, Version::V2] {
        let wire = encode(version, Some(ipv6())).unwrap();
        let (mut client, mut socket) = pair();
        let mut rx = Receiver::new();
        assert_eq!(rx.poll(&mut socket).unwrap(), Progress::Pending);
        for byte in &wire[..wire.len() - 1] {
            client.write_all(&[*byte]).unwrap();
            assert!(matches!(
                rx.poll(&mut socket).unwrap(),
                Progress::Pending | Progress::Yield
            ));
        }
        let hello = b"\x16\x03\x01\x00\x01\x01";
        client
            .write_all(&[&wire[wire.len() - 1..], hello].concat())
            .unwrap();
        let info = finish(&mut rx, &mut socket).unwrap();
        assert_eq!(info.endpoints, Some(ipv6()));
        assert_eq!(rx.large.capacity(), 0);
        assert_eq!(
            rx.poll(&mut socket).unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
        let end = Instant::now() + Duration::from_secs(5);
        let mut tail = [0; 6];
        let mut read = 0;
        while read < tail.len() {
            assert!(Instant::now() < end, "coalesced bytes lost");
            match socket.read(&mut tail[read..]) {
                Ok(0) => panic!("peer closed before the expected payload"),
                Ok(n) => read += n,
                Err(e) if e.kind() == ErrorKind::WouldBlock => std::thread::yield_now(),
                Err(e) => panic!("{e}"),
            }
        }
        assert_eq!(&tail, hello);
    }
}

#[test]
fn receiver_transfers_only_one_bounded_large_buffer_and_errors_on_eof() {
    let (mut client, mut socket) = pair();
    let mut payload = vec![0x04, 0x0f, 0xed];
    payload.resize(MAX_V2_BYTES - 16, b'z');
    let wire = v2(0x21, 0, &payload);
    let mut rx = Receiver::new();
    client.write_all(&wire[..15]).unwrap();
    assert_eq!(rx.poll(&mut socket).unwrap(), Progress::Pending);
    assert_eq!(rx.large.capacity(), 0);
    client.write_all(&wire[15..]).unwrap();
    let info = finish(&mut rx, &mut socket).unwrap();
    assert_eq!(info.tlvs().next().unwrap().1, &payload[3..]);
    assert!(info.tlvs.capacity() <= MAX_V2_BYTES);
    assert_eq!(rx.large.capacity(), 0);

    let (mut client, mut socket) = pair();
    client.write_all(b"PROXY UNKNOWN\r").unwrap();
    client.shutdown(std::net::Shutdown::Write).unwrap();
    assert_eq!(
        finish(&mut Receiver::new(), &mut socket)
            .unwrap_err()
            .kind(),
        ErrorKind::UnexpectedEof
    );
}

#[test]
fn sender_resumes_short_writes_after_interrupt_and_would_block_without_replay() {
    #[derive(Default)]
    struct ByteWriter {
        output: Vec<u8>,
        calls: usize,
    }
    impl Write for ByteWriter {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.calls += 1;
            match self.calls {
                1 => Err(ErrorKind::Interrupted.into()),
                3 => Err(ErrorKind::WouldBlock.into()),
                _ => {
                    self.output.push(bytes[0]);
                    Ok(1)
                }
            }
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let mut sender = Sender::new(Version::V1, Some(ipv4())).unwrap();
    let mut writer = ByteWriter::default();
    assert_eq!(sender.send(&mut writer).unwrap(), Progress::Pending);
    assert_eq!(sender.send(&mut writer).unwrap(), Progress::Yield);
    while sender.send(&mut writer).unwrap() == Progress::Yield {}
    assert_eq!(writer.output, encode(Version::V1, Some(ipv4())).unwrap());
    assert_eq!(
        sender.send(&mut writer).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
}

#[test]
fn sender_and_receiver_enforce_socket_direction_and_restore_read_interest() {
    let (client, mut inbound) = pair();
    client.set_nonblocking(true).unwrap();
    let mut outbound = Connection::connected(client.into(), true);
    outbound.watch_io(std::task::Waker::noop().clone());
    outbound.set_interest(false, true);
    let mut sender = Sender::local();
    assert_eq!(
        sender.poll(&mut inbound).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    let mut rx = Receiver::new();
    assert_eq!(
        rx.poll(&mut outbound).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
    assert_eq!(sender.poll(&mut outbound).unwrap(), Progress::Ready(()));
    assert_eq!(outbound.lock().plain_interest, (true, false));
    assert_eq!(
        finish(&mut rx, &mut inbound).unwrap().command,
        Command::Local
    );
}

// Force the receiver's original readable event to cover both the header and
// ClientHello. A TLS upgrade on the same registration must not lose that edge.
#[test]
fn registered_sockets_upgrade_to_tls_with_client_hello_already_readable() {
    use crate::net::{Connector, tls::rustls};
    use std::sync::Arc;
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let server_config = Arc::new(
        rustls::ServerConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(
                vec![cert.cert.der().clone()],
                rustls::pki_types::PrivatePkcs8KeyDer::from(cert.key_pair.serialize_der()).into(),
            )
            .unwrap(),
    );
    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert.cert.der().clone()).unwrap();
    let client_config = Arc::new(
        rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth(),
    );

    for version in [Version::V1, Version::V2] {
        let timeout = Duration::from_secs(5);
        let deadline = Instant::now() + timeout;
        let (client, mut server) = pair();
        let connector = Connector::new();
        client.set_nonblocking(true).unwrap();
        let mut client = Connection::connected(client.into(), true);
        client.watch_io(std::task::Waker::noop().clone());
        connector.register_connection(&server).unwrap();
        connector.register_connection(&client).unwrap();
        connector.service_connections().unwrap();
        let mut sender = Sender::new(version, Some(ipv4())).unwrap();
        assert_eq!(sender.poll(&mut client).unwrap(), Progress::Ready(()));
        client
            .start_tls_client(
                client_config.clone(),
                "localhost".try_into().unwrap(),
                timeout,
            )
            .unwrap();
        let mut bytes = [std::mem::MaybeUninit::<u8>::uninit(); MAX_V1_BYTES + 5];
        loop {
            assert!(Instant::now() < deadline, "ClientHello was not sent");
            connector.dispatch_network_events().unwrap();
            let peek = server.lock().socket().unwrap().peek(&mut bytes);
            if matches!(peek, Ok(n) if n > usize::from(sender.len)) {
                break;
            }
            std::thread::yield_now();
        }
        connector.dispatch_network_events().unwrap();
        let info = finish(&mut Receiver::new(), &mut server).unwrap();
        assert_eq!(info.endpoints, Some(ipv4()));
        server
            .start_tls_server(server_config.clone(), timeout)
            .unwrap();
        while !client.tls_ready().unwrap() || !server.tls_ready().unwrap() {
            assert!(Instant::now() < deadline, "TLS handshake stalled");
            connector.dispatch_network_events().unwrap();
            std::thread::yield_now();
        }
        assert_eq!(
            server.tls_info().unwrap().server_name.as_deref(),
            Some("localhost")
        );
        assert_eq!(
            Receiver::new().poll(&mut server).unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
        assert_eq!(
            Sender::local().poll(&mut client).unwrap_err().kind(),
            ErrorKind::InvalidInput
        );
    }
}

#[test]
fn rejected_length_is_terminal_even_if_the_caller_repolls() {
    let (mut client, mut socket) = pair();
    let mut invalid = v2(0x21, 0x11, &[]);
    invalid[14..].copy_from_slice(&u16::MAX.to_be_bytes());
    client.write_all(&invalid).unwrap();
    let mut rx = Receiver::new();
    assert_eq!(
        finish(&mut rx, &mut socket).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    assert_eq!(rx.large.capacity(), 0);
    assert_eq!(
        rx.poll(&mut socket).unwrap_err().kind(),
        ErrorKind::InvalidInput
    );
}
