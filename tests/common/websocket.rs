//! Exercise the same RFC 6455 wire exchange over TCP and verified TLS.
use std::io::{BufRead, BufReader, Read, Write};

pub const UPGRADE: &str = "GET /ws HTTP/1.1\r\nHost: localhost\r\n\
    Connection: keep-alive, Upgrade\r\nUpgrade: websocket\r\n\
    Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\r\n";

pub fn configure(mut text: String) -> String {
    text.push_str("\n[[modules.http.routes]]\npath = \"/ws\"\nwebsocket = true\n");
    text
}

pub fn send(client: &mut impl Write, first: u8, data: &[u8]) {
    let len = u16::try_from(data.len()).unwrap();
    let mut frame = vec![first];
    if len < 126 {
        frame.push(0x80 | len as u8);
    } else {
        frame.push(0xfe);
        frame.extend_from_slice(&len.to_be_bytes());
    }
    let mask = [0x37, 0xfa, 0x21, 0x3d];
    frame.extend_from_slice(&mask);
    frame.extend(data.iter().enumerate().map(|(i, b)| b ^ mask[i % 4]));
    client.write_all(&frame).unwrap();
    client.flush().unwrap();
}

pub fn receive(client: &mut impl Read, opcode: u8) -> Vec<u8> {
    let mut header = [0; 2];
    client.read_exact(&mut header).unwrap();
    assert_eq!(header[0], 0x80 | opcode);
    let len = match header[1] {
        len @ 0..=125 => len as usize,
        126 if opcode == 2 => {
            let mut bytes = [0; 2];
            client.read_exact(&mut bytes).unwrap();
            u16::from_be_bytes(bytes) as usize
        }
        byte => panic!("unexpected mask or length: {byte:#x}"),
    };
    let mut payload = vec![0; len];
    client.read_exact(&mut payload).unwrap();
    payload
}

pub fn exercise_echo<T: Read + Write>(mut client: BufReader<T>) {
    // Put the first frames in the handshake write and keep the same buffered
    // reader across the upgrade. Both sides may read ahead across the boundary.
    let mut request = UPGRADE.as_bytes().to_vec();
    send(&mut request, 0x01, b"Hel");
    send(&mut request, 0x89, b"ping");
    client.get_mut().write_all(&request).unwrap();
    client.get_mut().flush().unwrap();

    let mut head = String::new();
    while !head.ends_with("\r\n\r\n") {
        assert!(client.read_line(&mut head).unwrap() > 0, "EOF in handshake");
        assert!(head.len() <= 16384);
    }
    assert!(head.starts_with("HTTP/1.1 101 "), "{head}");
    for field in ["Upgrade: websocket", "Connection: Upgrade"] {
        assert!(
            head.lines().any(|s| s.eq_ignore_ascii_case(field)),
            "{head}"
        );
    }
    let (_, value) = head
        .lines()
        .filter_map(|s| s.split_once(':'))
        .find(|(name, _)| name.eq_ignore_ascii_case("Sec-WebSocket-Accept"))
        .expect("missing accept");
    assert_eq!(value.trim(), "s3pPLMBiTxaQ9kYGzzhZRbK+xOo=");
    let lower = head.to_ascii_lowercase();
    assert!(lower.contains("\r\nx-request-id: "));
    assert!(!lower.contains("\r\ncontent-length:"));
    assert!(!lower.contains("\r\ntransfer-encoding:"));
    assert_eq!(receive(&mut client, 10), b"ping");

    send(client.get_mut(), 0x80, b"lo");
    assert_eq!(receive(&mut client, 1), b"Hello");

    // Cross both the worker's per-turn I/O budget and TLS record boundaries.
    let binary: Vec<_> = (0_u16..20 * 1024).flat_map(u16::to_be_bytes).collect();
    send(client.get_mut(), 0x82, &binary);
    assert!(receive(&mut client, 2) == binary);

    let close = 1000_u16.to_be_bytes();
    send(client.get_mut(), 0x88, &close);
    assert_eq!(receive(&mut client, 8), close);
    assert_eq!(client.read(&mut [0]).unwrap(), 0);
}
