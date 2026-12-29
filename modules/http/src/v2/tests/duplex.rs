use super::*;
use aeg_maia::net::RemoteEndpoint;
use std::net::{TcpListener, TcpStream};

const FIRST: &[u8] = b"\x00\x00\x00\x00\x01a";
const SECOND: &[u8] = b"\x00\x00\x00\x00\x01b";

struct Proxy {
    client: Client,
    handler: crate::ReverseProxyHandler,
    origin: TcpStream,
    pending: Vec<u8>,
}

impl Proxy {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let handler = crate::ReverseProxyHandler::new(
            RemoteEndpoint::new(listener.local_addr().unwrap()).unwrap(),
        )
        .with_http_version(crate::ProxyHttpVersion::V2)
        .unwrap();
        let mut client = Client::new();
        // The first response message consumes all client stream credit.
        push(&mut client.peer.input, SETTINGS, 0, 0, &[0, 4, 0, 0, 0, 6]);
        let fields = hpack::Encoder::request(&[
            (b":method", b"POST"),
            (b":scheme", b"http"),
            (b":authority", b"example.test"),
            (b":path", b"/echo.Chat/Chat"),
            (b"content-type", b"application/grpc"),
            (b"te", b"trailers"),
            (b"trailer", b"X-Final"),
        ]);
        headers(&mut client.peer.input, 1, false, &fields);
        push(&mut client.peer.input, DATA, 0, 1, FIRST);
        let origin = loop {
            client.worker.connector.dispatch_network_events().unwrap();
            assert!(client.tick_with(0, &handler));
            match listener.accept() {
                Ok((socket, _)) => break socket,
                Err(e) if e.kind() == ErrorKind::WouldBlock => (),
                Err(e) => panic!("{e}"),
            }
            assert!(client.start.elapsed() < Duration::from_secs(3));
        };
        origin.set_nonblocking(true).unwrap();
        origin.set_nodelay(true).unwrap();
        let mut proxy = Self {
            client,
            handler,
            origin,
            pending: Vec::new(),
        };
        let mut settings = Vec::new();
        push(&mut settings, SETTINGS, 0, 0, &[]);
        proxy.origin.write_all(&settings).unwrap();
        while proxy.pending.len() < PREFACE.len() {
            proxy.tick();
        }
        assert!(proxy.pending.starts_with(PREFACE));
        proxy.pending.drain(..PREFACE.len());
        proxy
    }

    fn tick(&mut self) {
        let client = &mut self.client;
        assert!(
            client.start.elapsed() < Duration::from_secs(3),
            "stalled proxy"
        );
        client.worker.connector.dispatch_network_events().unwrap();
        assert!(client.tick_with(0, &self.handler));
        let mut buf = [0; 2048];
        match self.origin.read(&mut buf) {
            Ok(n) => self.pending.extend_from_slice(&buf[..n]),
            Err(e) if e.kind() == ErrorKind::WouldBlock => (),
            Err(e) => panic!("{e}"),
        }
        std::thread::yield_now();
    }

    fn receive(&mut self, kind: u8, end: bool) -> Vec<u8> {
        loop {
            let Some(frame) = parse(&self.pending).unwrap() else {
                self.tick();
                continue;
            };
            let len = 9 + frame.payload.len();
            if frame.id == 1 && frame.kind != WINDOW_UPDATE {
                assert_eq!(frame.kind, kind);
                assert_eq!(frame.flags & END_STREAM != 0, end);
                let payload = frame.payload.to_vec();
                self.pending.drain(..len);
                return payload;
            }
            self.pending.drain(..len);
        }
    }

    fn finish(&mut self, expected_blocks: usize) -> (Vec<Fields>, Vec<u8>) {
        while !self.client.session.streams.is_empty() {
            self.tick();
        }
        let mut decoder = hpack::Decoder::default();
        let mut wire = self.client.peer.wire.as_slice();
        let mut body = Vec::new();
        let mut blocks = Vec::new();
        while let Some(frame) = parse(wire).unwrap() {
            wire = &wire[9 + frame.payload.len()..];
            if frame.id != 1 || frame.kind == WINDOW_UPDATE {
                continue;
            }
            assert!(blocks.len() < expected_blocks);
            match frame.kind {
                HEADERS => blocks.push(decoder.decode(frame.payload, 4096).unwrap().unwrap()),
                DATA => body.extend_from_slice(frame.payload),
                _ => panic!("unexpected frame {frame:?}"),
            }
            assert_eq!(
                frame.flags & END_STREAM != 0,
                blocks.len() == expected_blocks
            );
        }
        assert_eq!(blocks.len(), expected_blocks);
        assert_eq!(self.client.logs.len(), 1);
        crate::access::assert_upstream_time(&self.client.logs[0]);
        assert_eq!(self.client.logs[0].uri.as_deref(), Some("/echo.Chat/Chat"));
        (blocks, body)
    }
}

#[test]
fn grpc_proxy_forwards_trailers_and_continues_upload_at_zero_response_credit() {
    let mut proxy = Proxy::start();
    let mut decoder = hpack::Decoder::default();
    let head = decoder
        .decode(&proxy.receive(HEADERS, false), 4096)
        .unwrap()
        .unwrap();
    assert!(head.contains(&(b":path".into(), b"/echo.Chat/Chat".to_vec())));
    assert_eq!(proxy.receive(DATA, false), FIRST);
    let mut reply = vec![];
    push(&mut reply, SETTINGS, ACK, 0, &[]);
    headers(
        &mut reply,
        1,
        false,
        &hpack::Encoder::request(&[(b":status", b"200"), (b"content-type", b"application/grpc")]),
    );
    push(&mut reply, DATA, 0, 1, FIRST);
    push(&mut reply, DATA, 0, 1, SECOND);
    proxy.origin.write_all(&reply).unwrap();
    while super::regression::delivered(&proxy.client.peer.wire)[0] == 0 {
        proxy.tick();
    }
    // Allow the reader's one-block lookahead to fill. Its window stall must
    // not delay the next request message or the trailing request HEADERS.
    proxy.tick();
    let input = &mut proxy.client.peer.input;
    push(input, DATA, 0, 1, SECOND);
    headers(
        input,
        1,
        true,
        &hpack::Encoder::request(&[(b"x-final", b"ok")]),
    );
    assert_eq!(proxy.receive(DATA, false), SECOND);
    let tail = decoder
        .decode(&proxy.receive(HEADERS, true), 4096)
        .unwrap()
        .unwrap();
    assert_eq!(tail, [(b"x-final".into(), b"ok".to_vec())]);
    assert!(head.contains(&(b"te".into(), b"trailers".to_vec())));
    assert_eq!(
        super::regression::delivered(&proxy.client.peer.wire),
        [6, 0]
    );
    let mut trailers = Vec::new();
    headers(
        &mut trailers,
        1,
        true,
        &hpack::Encoder::request(&[
            (b"grpc-status", b"7"),
            (b"grpc-message", b"access%20denied"),
            (b"x-meta-bin", b"YQ=="),
            (b"x-meta-bin", b"Yg=="),
        ]),
    );
    proxy.origin.write_all(&trailers).unwrap();
    credit(&mut proxy.client.peer.input, 1, 6);
    let (blocks, body) = proxy.finish(2);
    assert_eq!(body, [FIRST, SECOND].concat());
    assert_eq!(blocks[0][0].1, b"200");
    assert_eq!(
        blocks[1],
        [
            (b"grpc-status".into(), b"7".to_vec()),
            (b"grpc-message".into(), b"access%20denied".to_vec()),
            (b"x-meta-bin".into(), b"YQ==".to_vec()),
            (b"x-meta-bin".into(), b"Yg==".to_vec()),
        ]
    );
}

#[test]
fn grpc_trailers_only_and_fixed_length_with_trailers_finish_on_headers() {
    for initial_only in [true, false] {
        let mut proxy = Proxy::start();
        proxy.receive(HEADERS, false);
        assert_eq!(proxy.receive(DATA, false), FIRST);
        push(&mut proxy.client.peer.input, DATA, END_STREAM, 1, &[]);
        assert!(proxy.receive(DATA, true).is_empty());

        let mut reply = Vec::new();
        let mut head: Vec<(&[u8], &[u8])> =
            vec![(b":status", b"200"), (b"content-type", b"application/grpc")];
        if initial_only {
            head.push((b"grpc-status", b"12"));
        } else {
            head.push((b"content-length", b"6"));
        }
        headers(&mut reply, 1, initial_only, &hpack::Encoder::request(&head));
        if !initial_only {
            push(&mut reply, DATA, 0, 1, SECOND);
            headers(
                &mut reply,
                1,
                true,
                &hpack::Encoder::request(&[(b"grpc-status", b"0")]),
            );
        }
        proxy.origin.write_all(&reply).unwrap();

        let (blocks, body) = proxy.finish(if initial_only { 1 } else { 2 });
        if initial_only {
            assert!(blocks[0].contains(&(b"grpc-status".into(), b"12".to_vec())));
            assert!(body.is_empty());
        } else {
            assert_eq!(body, SECOND);
            assert_eq!(blocks[1], [(b"grpc-status".into(), b"0".to_vec())]);
        }
    }
}

#[test]
fn invalid_request_trailers_after_response_head_reset_the_stream() {
    let mut proxy = Proxy::start();
    proxy.receive(HEADERS, false);
    proxy.receive(DATA, false);
    let mut reply = vec![];
    headers(
        &mut reply,
        1,
        false,
        &hpack::Encoder::request(&[(b":status", b"200"), (b"content-type", b"application/grpc")]),
    );
    proxy.origin.write_all(&reply).unwrap();
    while proxy.client.logs.is_empty() {
        proxy.tick();
    }
    // The original Trailer declaration survives the log handoff.
    headers(
        &mut proxy.client.peer.input,
        1,
        true,
        &hpack::Encoder::request(&[(b"x-other", b"bad")]),
    );
    while !proxy.client.session.streams.is_empty() {
        proxy.tick();
    }
    let mut wire = proxy.client.peer.wire.as_slice();
    let mut kinds = Vec::new();
    while let Some(frame) = parse(wire).unwrap() {
        wire = &wire[9 + frame.payload.len()..];
        if frame.id == 1 && frame.kind != WINDOW_UPDATE {
            kinds.push(frame.kind);
        }
    }
    assert_eq!(kinds, [HEADERS, RST_STREAM]);
    assert_eq!(proxy.client.logs.len(), 1);
}

#[test]
fn early_fixed_response_exposes_all_data_before_upload_eof_even_for_zero_length() {
    for length in [b"0", b"6"] {
        let mut proxy = Proxy::start();
        proxy.receive(HEADERS, false);
        assert_eq!(proxy.receive(DATA, false), FIRST);
        let mut reply = Vec::new();
        headers(
            &mut reply,
            1,
            false,
            &hpack::Encoder::request(&[
                (b":status", b"200"),
                (b"content-length", length),
                (b"trailer", b"x-done, x-request-id"),
            ]),
        );
        if length == b"6" {
            push(&mut reply, DATA, 0, 1, FIRST);
        }
        proxy.origin.write_all(&reply).unwrap();
        // The origin deliberately waits for the upload before sending
        // trailing HEADERS. The client waits for all declared response DATA.
        let expected = if length == b"6" { FIRST } else { &[] };
        while proxy.client.logs.is_empty()
            || super::regression::delivered(&proxy.client.peer.wire)[0] < expected.len()
        {
            proxy.tick();
        }
        assert_eq!(proxy.client.logs.len(), 1, "head stalled");
        assert_eq!(
            super::regression::delivered(&proxy.client.peer.wire)[0],
            expected.len()
        );
        push(&mut proxy.client.peer.input, DATA, END_STREAM, 1, SECOND);
        assert_eq!(proxy.receive(DATA, false), SECOND);
        assert!(proxy.receive(DATA, true).is_empty());
        let mut end = Vec::new();
        headers(
            &mut end,
            1,
            true,
            &hpack::Encoder::request(&[(b"x-done", b"yes")]),
        );
        proxy.origin.write_all(&end).unwrap();
        let (blocks, body) = proxy.finish(2);
        assert_eq!(body, expected);
        assert!(blocks[0].contains(&(b"trailer".into(), b"x-done".to_vec())));
        assert_eq!(blocks[1], [(b"x-done".into(), b"yes".to_vec())]);
    }
}

#[test]
fn blocked_downstream_socket_does_not_park_the_upload_or_keep_reading_responses() {
    let mut proxy = Proxy::start();
    proxy.receive(HEADERS, false);
    assert_eq!(proxy.receive(DATA, false), FIRST);
    credit(&mut proxy.client.peer.input, 1, 3 * CHUNK);
    proxy.client.peer.blocked = true;

    let mut reply = Vec::new();
    headers(
        &mut reply,
        1,
        false,
        &hpack::Encoder::request(&[(b":status", b"200")]),
    );
    for _ in 0..3 {
        push(&mut reply, DATA, 0, 1, &[b'a'; CHUNK]);
    }
    proxy.origin.write_all(&reply).unwrap();
    while proxy.client.session.output.len() < 2 * CHUNK {
        proxy.tick();
    }
    let blocked_at = proxy.client.session.output.len();
    push(&mut proxy.client.peer.input, DATA, 0, 1, SECOND);
    headers(
        &mut proxy.client.peer.input,
        1,
        true,
        &hpack::Encoder::request(&[(b"x-final", b"ok")]),
    );
    proxy.tick();
    assert_eq!(proxy.client.session.streams.get_mut(1).unwrap().queued(), 0);
    assert_eq!(proxy.receive(DATA, false), SECOND);
    let tail = proxy.receive(HEADERS, true);
    assert_eq!(tail, hpack::Encoder::request(&[(b"x-final", b"ok")]));
    assert_eq!(proxy.client.session.output.len(), blocked_at);

    reply.clear();
    headers(
        &mut reply,
        1,
        true,
        &hpack::Encoder::request(&[(b"grpc-status", b"0")]),
    );
    proxy.origin.write_all(&reply).unwrap();
    proxy.client.peer.blocked = false;
    let (blocks, body) = proxy.finish(2);
    assert_eq!(body, vec![b'a'; 3 * CHUNK]);
    assert_eq!(blocks[1], [(b"grpc-status".into(), b"0".to_vec())]);
}
