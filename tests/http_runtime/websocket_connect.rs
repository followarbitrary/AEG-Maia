//! RFC 8441 over a prior-knowledge HTTP/2 connection.
use super::*;

type Client = h2_client::H2Client<TcpStream>;

fn next_frame(client: &mut Client) -> (u8, u8, u32, Vec<u8>) {
    for _ in 0..64 {
        let frame = client.read_frame();
        // WINDOW_UPDATE can follow the previous stream's END_STREAM.
        if frame.0 != 8 {
            return frame;
        }
    }
    panic!("missing HTTP/2 response");
}

fn send_connect(client: &mut Client, id: u32, path: &str) {
    // HPACK literals with static names :method, :authority and :path, an
    // indexed :scheme=http and two new names. The request stream stays open.
    let mut block = b"\x02\x07CONNECT\x86\x01\x09localhost\x04".to_vec();
    block.push(path.len() as u8);
    block.extend_from_slice(path.as_bytes());
    block.extend_from_slice(b"\0\x09:protocol\x09websocket\0\x15sec-websocket-version\x0213");
    client.frame(1, 4, id, &block);
}

fn connect(client: &mut Client, id: u32, path: &str) {
    send_connect(client, id, path);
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

fn expect_data(client: &mut Client, stream: u32, expected: &[u8]) {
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

#[test]
fn http2_echo_and_http1_proxy_share_the_connection_with_normal_requests() {
    let mut origin = Runtime::start_configured("ws-h2-origin", "root", &["*"], |text| {
        text + "\n[[modules.http.routes]]\npath = '/proxy'\nwebsocket = true\n"
    });
    let mut runtime = Runtime::start_configured("ws-h2", "root", &["localhost"], |text| {
        websocket::configure(http2_config(text))
            + &format!(
                "\n[[modules.http.routes]]\npath = '/proxy'\nwebsocket = true\nproxy_pass = 'ws://{}'\n",
                origin.address
            )
    });
    let mut client = Client::preface(runtime.connect().0.into_inner(), false);
    let settings = client.exchange_settings(&[]);
    assert!(settings.chunks_exact(6).any(|s| s == [0, 8, 0, 0, 0, 1]));

    for (id, path) in [(1, "/ws"), (5, "/proxy")] {
        connect(&mut client, id, path);
        let mut data = Vec::new();
        websocket::send(&mut data, 0x81, b"hello");
        websocket::send(&mut data, 0x89, b"ping");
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
            websocket::send(&mut frame, 0x82, &payload);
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
        websocket::send(&mut close, 0x88, &1000_u16.to_be_bytes());
        client.frame(0, 1, id, &close);
        assert_eq!(client.read_body(id, true), b"\x88\x02\x03\xe8");
    }
    client.request(9, "GET", "localhost", "/health");
    assert_eq!(client.body(9), b"ok\n");
    origin.wait_log("|method=GET|status=101|path=/proxy|");
    drop(client);
    runtime.stop();
    origin.stop();
}

#[test]
fn rejected_connects_never_switch_or_share_challenges_and_release_proxy_capacity() {
    let origin = TcpListener::bind("127.0.0.1:0").unwrap();
    origin.set_nonblocking(true).unwrap();
    let address = origin.local_addr().unwrap();
    let mut runtime = Runtime::start_configured("ws-h2-refusal", "root", &["localhost"], |text| {
        http2_config(text)
            + &format!(
                "\n[[modules.http.routes]]\npath = '/ws'\nwebsocket = true\nproxy_pass = 'ws://{address}'\nproxy_max_in_flight = 1\n"
            )
    });
    let mut client = runtime.connect_h2();
    let mut keys = std::collections::BTreeSet::new();
    for (id, origin_reply, expected) in [
        (1, "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n", 502),
        (3, websocket::SWITCHING, 502), // accept for a different challenge
        (
            5,
            "HTTP/1.1 403 Forbidden\r\nContent-Length: 6\r\n\r\ndenied",
            403,
        ),
    ] {
        send_connect(&mut client, id, "/ws");
        let mut peer = accept_upstream(&origin);
        let mut line = String::new();
        peer.0.read_line(&mut line).unwrap();
        assert_eq!(line, "GET /ws HTTP/1.1\r\n");
        let fields = peer.headers();
        assert_eq!(fields["host"], address.to_string());
        assert_eq!(fields["sec-websocket-version"], "13");
        assert_eq!(fields["sec-websocket-key"].len(), 24);
        assert!(keys.insert(fields["sec-websocket-key"].clone()));
        peer.send(origin_reply);
        let body = client.body(id);
        if expected == 403 {
            assert_eq!(body, b"denied");
        }
        runtime.wait_log(&format!("|method=CONNECT|status={expected}|path=/ws|"));
        peer.assert_closed();
    }
    client.request(7, "GET", "localhost", "/health");
    assert_eq!(client.body(7), b"ok\n");
    drop(client);
    runtime.stop();
}
