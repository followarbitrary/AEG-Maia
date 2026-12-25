//! HTTP/1.1 WebSocket proxy, with a test-owned upstream on the loopback.
use super::*;

fn start(worker: usize, group: usize) -> (Runtime, TcpListener) {
    start_with(worker, group, "")
}

fn start_with(worker: usize, group: usize, options: &str) -> (Runtime, TcpListener) {
    let origin = TcpListener::bind("127.0.0.1:0").unwrap();
    origin.set_nonblocking(true).unwrap();
    let address = origin.local_addr().unwrap();
    let runtime = Runtime::start_configured("ws-proxy", "root", &["localhost"], |text| {
        let config = text.replace(
            "max_connections = 128",
            &format!("max_connections = 128\nproxy_max_in_flight = {worker}\n{options}"),
        );
        format!(
            "{config}\n[[modules.http.routes]]\npath = '/ws'\nwebsocket = true\n\
             proxy_pass = 'ws://{address}'\nproxy_max_in_flight = {group}\n"
        )
    });
    (runtime, origin)
}

fn opening(runtime: &Runtime, origin: &TcpListener) -> (Client, Client) {
    let mut client = runtime.connect();
    client.send(websocket::UPGRADE);
    let mut peer = accept_upstream(origin);
    let mut line = String::new();
    peer.0.read_line(&mut line).unwrap();
    assert_eq!(line, "GET /ws HTTP/1.1\r\n");
    assert!(peer.headers()["upgrade"].eq_ignore_ascii_case("websocket"));
    (client, peer)
}

#[test]
fn forwards_both_handshake_tails_and_control_frames() {
    let (mut runtime, origin) = start(4, 4);
    let mut client = runtime.connect();
    websocket::start_proxy(client.0.get_mut());
    let mut peer = accept_upstream(&origin);
    // A connected origin alone is insufficient to switch protocols.
    client.assert_no_response_yet();
    websocket::exercise_proxy(
        &mut client.0,
        &mut peer.0,
        origin.local_addr().unwrap(),
        "http",
    );
    peer.assert_closed();
    runtime.wait_log("|status=101|path=/ws|");
    runtime.stop();
}

#[test]
fn validates_origin_switch_before_committing_and_preserves_refusals() {
    let (mut runtime, origin) = start(4, 4);
    let switching = websocket::SWITCHING;
    for invalid in [
        switching.replace("s3pPL", "wrong"),
        switching.replace("\r\n\r\n", "\r\nSec-WebSocket-Protocol: unoffered\r\n\r\n"),
        switching.replace(
            "\r\n\r\n",
            "\r\nSec-WebSocket-Extensions: permessage-deflate\r\n\r\n",
        ),
    ] {
        let (mut client, mut peer) = opening(&runtime, &origin);
        peer.send(&invalid);
        assert_eq!(client.response(false).status, 502, "{invalid}");
        client.assert_closed();
        peer.assert_closed();
    }

    let (mut client, mut peer) = opening(&runtime, &origin);
    peer.send("HTTP/1.1 403 Forbidden\r\nConnection: close\r\nX-Policy: denied\r\nContent-Length: 6\r\n\r\ndenied");
    let rejection = client.response(false);
    assert_eq!(rejection.status, 403);
    assert_eq!(rejection.header("x-policy"), "denied");
    assert_eq!(rejection.body, b"denied");
    assert!(!rejection.headers.contains_key("upgrade"));
    runtime.stop();
}

#[test]
fn holds_proxy_capacity_until_disconnect_then_forwards_http_on_the_same_route() {
    for (worker, group) in [(1, 4), (4, 1)] {
        let (mut runtime, origin) = start(worker, group);
        let (mut client, mut peer) = opening(&runtime, &origin);
        peer.send(websocket::SWITCHING);
        assert_eq!(client.response(false).status, 101);
        let plain = "GET /ws HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
        for request in [websocket::UPGRADE, plain] {
            assert_eq!(runtime.exchange(request, false).status, 503);
        }
        assert_eq!(
            origin.accept().unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );

        drop(client);
        peer.assert_closed();
        let mut next = runtime.connect();
        next.send(plain);
        let (mut fresh, headers) = upstream_request(&origin, "GET /ws");
        assert!(!headers.contains_key("upgrade"));
        fresh.send("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok");
        assert_eq!(next.response(false).body, b"ok");
        next.assert_closed();
        runtime.stop();
    }
}

#[test]
fn relays_frames_larger_than_one_io_turn_and_flushes_before_origin_eof() {
    let (mut runtime, origin) = start(4, 4);
    let (mut client, mut peer) = opening(&runtime, &origin);
    peer.send(websocket::SWITCHING);
    assert_eq!(client.response(false).status, 101);

    let payload: Vec<_> = (0_u16..24 * 1024).flat_map(u16::to_be_bytes).collect();
    let mut masked = Vec::new();
    websocket::send(&mut masked, 0x82, &payload);
    client.0.get_mut().write_all(&masked).unwrap();
    let mut received = vec![0; masked.len()];
    peer.0.read_exact(&mut received).unwrap();
    assert!(received == masked);

    // No subsequent read event or client data should be needed to deliver
    // the complete unmasked payload when EOF follows immediately.
    let mut message = vec![0x82, 126];
    message.extend_from_slice(&(payload.len() as u16).to_be_bytes());
    message.extend_from_slice(&payload);
    peer.0.get_mut().write_all(&message).unwrap();
    peer.0
        .get_mut()
        .shutdown(std::net::Shutdown::Write)
        .unwrap();
    assert!(websocket::receive(&mut client.0, 2) == payload);
    client.assert_closed();
    peer.assert_closed();
    runtime.stop();
}

#[test]
fn named_upstream_shares_its_permit_but_enables_upgrades_per_route() {
    let origin = TcpListener::bind("127.0.0.1:0").unwrap();
    origin.set_nonblocking(true).unwrap();
    let address = origin.local_addr().unwrap();
    let mut runtime = Runtime::start_configured("ws-named", "root", &["localhost"], |text| {
        format!(
            r#"{text}
[modules.http.upstreams.shared]
max_in_flight = 1
backends = [{{ address = "http://{address}" }}]
[[modules.http.routes]]
path = "/ws"
websocket = true
proxy_upstream = "shared"
[[modules.http.routes]]
path = "/http"
proxy_upstream = "shared"
"#
        )
    });

    let disabled = websocket::UPGRADE.replace("/ws ", "/http ");
    assert_eq!(runtime.exchange(&disabled, false).status, 501);
    assert_eq!(
        origin.accept().unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );

    let (mut client, mut peer) = opening(&runtime, &origin);
    peer.send(websocket::SWITCHING);
    assert_eq!(client.response(false).status, 101);
    let plain = "GET /http HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
    assert_eq!(runtime.exchange(plain, false).status, 503);
    drop(client);
    peer.assert_closed();

    // After the tunnel releases the shared permit, a pending ordinary
    // request takes the same permit and blocks a new WebSocket handshake.
    let mut http = runtime.connect();
    http.send(plain);
    let (mut fresh, headers) = upstream_request(&origin, "GET /http");
    assert!(!headers.contains_key("upgrade"));
    assert_eq!(runtime.exchange(websocket::UPGRADE, false).status, 503);
    assert_eq!(
        origin.accept().unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    fresh.send("HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n");
    assert_eq!(http.response(false).status, 204);
    runtime.stop();
}

#[test]
fn incorrect_mask_from_either_peer_sends_protocol_close_in_both_directions() {
    let (mut runtime, origin) = start(4, 4);
    for from_client in [true, false] {
        let (mut client, mut peer) = opening(&runtime, &origin);
        peer.send(websocket::SWITCHING);
        assert_eq!(client.response(false).status, 101);
        if from_client {
            client.0.get_mut().write_all(&[0x81, 0]).unwrap();
        } else {
            websocket::send(peer.0.get_mut(), 0x81, b"");
        }

        let code = 1002_u16.to_be_bytes();
        assert_eq!(websocket::receive(&mut client.0, 8), code);
        expect_masked_close(&mut peer, code);
        client.assert_closed();
        peer.assert_closed();
    }
    runtime.stop();
}

#[test]
fn blocked_downstream_does_not_stop_reverse_traffic_and_resumes_in_order() {
    let (mut runtime, origin) = start(4, 4);
    let (mut client, mut peer) = opening(&runtime, &origin);
    peer.send(websocket::SWITCHING);
    assert_eq!(client.response(false).status, 101);

    // Stop reading until TCP backpressure reaches the origin. Keep the
    // socket's other direction open so the proxy must still service it.
    socket2::SockRef::from(client.0.get_ref())
        .set_recv_buffer_size(65536)
        .unwrap();
    socket2::SockRef::from(peer.0.get_ref())
        .set_send_buffer_size(65536)
        .unwrap();
    peer.0
        .get_ref()
        .set_write_timeout(Some(Duration::from_millis(200)))
        .unwrap();
    let mut frame = vec![0u8; 65536];
    frame[..4].copy_from_slice(&[0x82, 126, 0xff, 0xfc]);
    let mut sent = 0;
    loop {
        assert!(
            sent < 32 * 1024 * 1024,
            "origin never experienced backpressure"
        );
        let offset = sent % frame.len();
        frame[4] = (sent / frame.len()) as u8;
        match peer.0.get_mut().write(&frame[offset..]) {
            Ok(0) => panic!("origin write closed"),
            Ok(n) => sent += n,
            Err(err)
                if matches!(
                    err.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                ) =>
            {
                break;
            }
            Err(err) => panic!("origin write failed {err}"),
        }
    }
    let mut expected = Vec::new();
    websocket::send(&mut expected, 0x89, b"reverse");
    client.0.get_mut().write_all(&expected).unwrap();
    let mut received = vec![0; expected.len()];
    peer.0.read_exact(&mut received).unwrap();
    assert_eq!(received, expected);

    // The last write may be a partial frame. Read exactly what was sent.
    let mut received = vec![0; frame.len()];
    for offset in (0..sent).step_by(frame.len()) {
        frame[4] = (offset / frame.len()) as u8;
        let len = (sent - offset).min(frame.len());
        client.0.read_exact(&mut received[..len]).unwrap();
        assert!(received[..len] == frame[..len]);
    }
    drop(client);
    peer.assert_closed();
    runtime.stop();
}

#[test]
fn reload_sends_going_away_to_both_peers_and_reaps_the_worker() {
    let (mut runtime, origin) = start(4, 4);
    let (mut client, mut peer) = opening(&runtime, &origin);
    peer.send(websocket::SWITCHING);
    assert_eq!(client.response(false).status, 101);

    runtime.write_config(&configuration(runtime.address, "new", &["localhost"]));
    runtime.master.signal(libc::SIGHUP);
    runtime.wait_generation(2);
    let code = 1001_u16.to_be_bytes();
    assert_eq!(websocket::receive(&mut client.0, 8), code);
    expect_masked_close(&mut peer, code);
    client.assert_closed();
    peer.assert_closed();
    runtime.wait_log("master: reaped generation=1 ");
    runtime.stop();
}

fn expect_masked_close(peer: &mut Client, code: [u8; 2]) {
    let mut masked = [0; 8];
    peer.0.read_exact(&mut masked).unwrap();
    assert_eq!(&masked[..2], &[0x88, 0x82]);
    assert_eq!([masked[6] ^ masked[2], masked[7] ^ masked[3]], code);
}

#[test]
fn upgrade_bypasses_idle_http_pool_even_when_the_origin_refuses() {
    let (mut runtime, origin) = start(4, 4);
    let plain = "GET /ws HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n";
    let mut client = runtime.connect();
    client.send(plain);
    let (mut pooled, _) = upstream_request(&origin, "GET /ws");
    pooled.send("HTTP/1.1 204 No Content\r\n\r\n");
    assert_eq!(client.response(false).status, 204);
    client.assert_closed();

    // A fresh socket receives the upgrade. A persistent refusal must
    // also close this socket and discard any prefetched client bytes.
    let (mut upgrade, mut peer) = opening(&runtime, &origin);
    peer.send("HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n");
    assert_eq!(upgrade.response(false).status, 403);
    upgrade.assert_closed();
    peer.assert_closed();

    let mut client = runtime.connect();
    client.send(plain);
    read_upstream_request(
        &mut pooled,
        "GET /ws",
        &origin.local_addr().unwrap().to_string(),
    );
    pooled.send("HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n");
    assert_eq!(client.response(false).status, 204);
    runtime.stop();
}

#[test]
fn incomplete_origin_handshake_times_out_and_releases_its_permit() {
    let (mut runtime, origin) = start_with(1, 1, "proxy_response_timeout_ms = 300");
    let (mut client, mut peer) = opening(&runtime, &origin);
    peer.send("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n");
    assert_eq!(client.response(false).status, 504);
    client.assert_closed();
    peer.assert_closed();

    let (mut client, mut peer) = opening(&runtime, &origin);
    peer.send(websocket::SWITCHING);
    assert_eq!(client.response(false).status, 101);
    // Only idle_timeout_ms bounds an idle connection after the switch.
    thread::sleep(Duration::from_millis(450));
    peer.0.get_mut().write_all(b"\x81\x02ok").unwrap();
    assert_eq!(websocket::receive(&mut client.0, 1), b"ok");
    drop(client);
    peer.assert_closed();
    runtime.stop();
}
