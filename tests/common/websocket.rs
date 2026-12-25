//! Exercise the same RFC 6455 wire exchange over TCP and verified TLS.
use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::SocketAddr;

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

fn upgrade_head(reader: &mut impl BufRead, start: &str) -> BTreeMap<String, String> {
    let mut head = String::new();
    while !head.ends_with("\r\n\r\n") {
        assert!(reader.read_line(&mut head).unwrap() > 0, "EOF in handshake");
        assert!(head.len() <= 16384);
    }
    assert!(head.starts_with(start), "{head}");
    let mut headers = BTreeMap::new();
    for line in head.lines().skip(1).take_while(|s| !s.is_empty()) {
        let (name, value) = line.split_once(':').unwrap();
        assert!(
            headers
                .insert(name.to_ascii_lowercase(), value.trim().to_owned())
                .is_none(),
            "duplicate field in {head}"
        );
    }
    assert!(headers["upgrade"].eq_ignore_ascii_case("websocket"));
    assert!(headers["connection"].eq_ignore_ascii_case("upgrade"));
    assert!(!headers.contains_key("transfer-encoding"));
    headers
}

pub fn switching(client: &mut impl BufRead) -> BTreeMap<String, String> {
    let headers = upgrade_head(client, "HTTP/1.1 101 ");
    assert_eq!(
        headers["sec-websocket-accept"],
        "s3pPLMBiTxaQ9kYGzzhZRbK+xOo="
    );
    assert!(!headers["x-request-id"].is_empty());
    assert!(!headers.contains_key("content-length"));
    headers
}

pub fn exercise_echo<T: Read + Write>(mut client: BufReader<T>) {
    // Put the first frames in the handshake write and keep the same buffered
    // reader across the upgrade. Both sides may read ahead across the boundary.
    let mut request = UPGRADE.as_bytes().to_vec();
    send(&mut request, 0x01, b"Hel");
    send(&mut request, 0x89, b"ping");
    client.get_mut().write_all(&request).unwrap();
    client.get_mut().flush().unwrap();

    switching(&mut client);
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

pub const SWITCHING: &str = "HTTP/1.1 101 Switching Protocols\r\n\
    Upgrade: websocket\r\nConnection: Upgrade\r\n\
    Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n\r\n";

// Verify the entire client frame on the origin, including the original mask.
fn expect_masked(origin: &mut impl Read, first: u8, payload: &[u8]) {
    let mut expected = Vec::new();
    send(&mut expected, first, payload);
    let mut actual = vec![0; expected.len()];
    origin.read_exact(&mut actual).unwrap();
    assert_eq!(actual, expected);
}

pub fn start_proxy(client: &mut impl Write) {
    let mut wire = UPGRADE
        .replace("/ws ", "/ws?room=a%20b ")
        .replace("keep-alive, Upgrade", "keep-alive, Upgrade, X-Hop")
        .replace(
            "\r\n\r\n",
            "\r\nSec-WebSocket-Protocol: chat, chat.v2\r\n\
             Sec-WebSocket-Extensions: permessage-deflate; client_max_window_bits\r\n\
             X-Hop: private\r\nX-Public: keep\r\nX-Forwarded-For: 192.0.2.8\r\n\
             X-Forwarded-Proto: forged\r\nX-Forwarded-Host: forged\r\n\r\n",
        )
        .into_bytes();
    send(&mut wire, 0x82, b"\x00\xff");
    client.write_all(&wire).unwrap();
    client.flush().unwrap();
}

pub fn exercise_proxy(
    client: &mut BufReader<impl Read + Write>,
    origin: &mut BufReader<impl Read + Write>,
    address: SocketAddr,
    scheme: &str,
) {
    let headers = upgrade_head(origin, "GET /ws?room=a%20b HTTP/1.1\r\n");
    assert_eq!(headers["host"], address.to_string());
    assert_eq!(headers["x-forwarded-for"], "127.0.0.1");
    assert_eq!(headers["x-forwarded-proto"], scheme);
    if let Some(host) = headers.get("x-forwarded-host") {
        assert_eq!(host, "localhost");
    }
    assert_eq!(headers["x-public"], "keep");
    assert!(!headers.contains_key("x-hop"));
    assert_eq!(headers["sec-websocket-version"], "13");
    assert_eq!(headers["sec-websocket-key"], "dGhlIHNhbXBsZSBub25jZQ==");
    assert_eq!(headers["sec-websocket-protocol"], "chat, chat.v2");
    assert!(!headers.contains_key("sec-websocket-extensions"));

    // Both opening heads share a write with the first frame. The client
    // sends binary and the origin pushes different data before reading it.
    let mut reply = SWITCHING
        .replace(
            "\r\n\r\n",
            "\r\nSec-WebSocket-Protocol: chat.v2\r\nSet-Cookie: room=1\r\n\r\n",
        )
        .into_bytes();
    reply.extend_from_slice(b"\x81\x05ready");
    origin.get_mut().write_all(&reply).unwrap();
    origin.get_mut().flush().unwrap();
    let headers = switching(client);
    assert_eq!(headers["sec-websocket-protocol"], "chat.v2");
    assert_eq!(headers["set-cookie"], "room=1");
    assert!(!headers.contains_key("sec-websocket-extensions"));
    assert_eq!(receive(client, 1), b"ready");
    expect_masked(origin, 0x82, b"\x00\xff");

    // A fresh origin write must wake an otherwise idle tunnel. Only the
    // client may produce the matching masked Pong.
    origin.get_mut().write_all(b"\x89\x03ask").unwrap();
    origin.get_mut().flush().unwrap();
    assert_eq!(receive(client, 9), b"ask");
    send(client.get_mut(), 0x8a, b"ask");
    expect_masked(origin, 0x8a, b"ask");

    send(client.get_mut(), 0x88, b"\x03\xe8bye");
    expect_masked(origin, 0x88, b"\x03\xe8bye");
    origin.get_mut().write_all(b"\x88\x04\x03\xe8ok").unwrap();
    origin.get_mut().flush().unwrap();
    assert_eq!(receive(client, 8), b"\x03\xe8ok");
    assert_eq!(client.read(&mut [0]).unwrap(), 0);
}

use super::h2_client::H2Client;

fn next_frame(client: &mut H2Client<impl Read + Write>) -> (u8, u8, u32, Vec<u8>) {
    for _ in 0..64 {
        let frame = client.read_frame();
        // WINDOW_UPDATE can follow the previous stream's END_STREAM.
        if frame.0 != 8 {
            return frame;
        }
    }
    panic!("missing HTTP/2 response");
}

pub fn send_connect(client: &mut H2Client<impl Read + Write>, id: u32, path: &str, tls: bool) {
    // HPACK literals with static names :method, :authority and :path, an
    // indexed :scheme and two new names. The request stream stays open.
    let mut block = b"\x02\x07CONNECT".to_vec();
    block.push(if tls { 0x87 } else { 0x86 });
    block.extend_from_slice(b"\x01\x09localhost\x04");
    block.push(path.len() as u8);
    block.extend_from_slice(path.as_bytes());
    block.extend_from_slice(b"\0\x09:protocol\x09websocket\0\x15sec-websocket-version\x0213");
    client.frame(1, 4, id, &block);
}

pub fn connect(client: &mut H2Client<impl Read + Write>, id: u32, path: &str, tls: bool) {
    send_connect(client, id, path, tls);
    let (kind, flags, stream, response) = next_frame(client);
    assert_eq!((kind, flags, stream), (1, 4, id));
    assert_eq!(response[0], 0x88, "expected :status 200 for {path}");
    // The response encoder writes literal names for non-static WS fields.
    for forbidden in [
        "sec-websocket-key",
        "sec-websocket-accept",
        "sec-websocket-extensions",
    ] {
        assert!(
            !response
                .windows(forbidden.len())
                .any(|name| name == forbidden.as_bytes())
        );
    }
}

pub fn expect_data(client: &mut H2Client<impl Read + Write>, stream: u32, expected: &[u8]) {
    // HTTP DATA boundaries and WebSocket frame boundaries are independent.
    let mut received = Vec::new();
    for _ in 0..64 {
        let (kind, flags, id, bytes) = next_frame(client);
        assert_eq!((kind, flags, id), (0, 0, stream));
        received.extend_from_slice(&bytes);
        assert!(expected.starts_with(&received), "{received:?}");
        if received.len() == expected.len() {
            return;
        }
    }
    panic!("missing DATA for stream {stream}");
}

pub fn exercise_h2(io: impl Read + Write, tls: bool) {
    let mut client = H2Client::preface(io, tls);
    let settings = client.exchange_settings(&[]);
    assert!(settings.chunks_exact(6).any(|s| s == [0, 8, 0, 0, 0, 1]));

    for (id, path) in [(1, "/ws"), (5, "/proxy")] {
        connect(&mut client, id, path, tls);
        let mut data = Vec::new();
        send(&mut data, 0x81, b"hello");
        send(&mut data, 0x89, b"ping");
        client.frame(0, 0, id, &data[..3]);
        // Keep the mask incomplete while another stream exchanges HTTP.
        client.request(id + 2, "GET", "localhost", "/health");
        assert_eq!(client.body(id + 2), b"ok\n");
        client.frame(0, 0, id, &data[3..]);
        expect_data(&mut client, id, b"\x81\x05hello\x8a\x04ping");

        // Cross the default flow-control window and cumulative HTTP body
        // limit. Credit is returned for DATA, not whole WebSocket messages.
        for value in 0..3 {
            let payload = vec![value; 32000];
            let mut frame = Vec::new();
            send(&mut frame, 0x82, &payload);
            for chunk in frame.chunks(8192) {
                client.frame(0, 0, id, chunk);
            }
            let mut expected = vec![0x82, 126, 0x7d, 0];
            expected.extend_from_slice(&payload);
            expect_data(&mut client, id, &expected);
            for stream in [id, 0] {
                client.frame(8, 0, stream, &(expected.len() as u32).to_be_bytes());
            }
        }

        let mut close = Vec::new();
        send(&mut close, 0x88, &1000_u16.to_be_bytes());
        client.frame(0, 1, id, &close);
        assert_eq!(client.read_body(id, true), b"\x88\x02\x03\xe8");
    }
    client.request(9, "GET", "localhost", "/health");
    assert_eq!(client.body(9), b"ok\n");
}
