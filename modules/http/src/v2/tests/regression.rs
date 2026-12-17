use super::*;
use aeg_maia::net::RemoteEndpoint;
use std::net::TcpListener;

struct Download;

impl Handler for Download {
    fn handle(&self, _: &Request) -> Response {
        Response {
            status: 200,
            headers: vec![],
            body: vec![0; 64 * 1024].into(),
        }
    }
}

fn delivered(mut wire: &[u8]) -> [usize; 2] {
    let mut bytes = [0, 0];
    while !wire.is_empty() {
        let frame = parse(wire).unwrap().unwrap();
        if frame.kind == DATA {
            assert!(matches!(frame.id, 1 | 3));
            bytes[(frame.id / 2) as usize] += frame.payload.len();
        }
        wire = &wire[9 + frame.payload.len()..];
    }
    bytes
}

#[test]
fn small_connection_window_updates_are_shared_between_ready_downloads() {
    for portion in [4096, 8192] {
        let mut client = Client::new();
        for id in [1, 3] {
            headers(&mut client.peer.input, id, true, POST);
        }
        for ms in 0..6 {
            assert!(client.tick_with(ms, &Download));
        }
        assert_eq!(
            delivered(&client.peer.wire).iter().sum::<usize>(),
            INITIAL_WINDOW as usize
        );
        client.peer.wire.clear();
        for ms in 6..12 {
            credit(&mut client.peer.input, 0, portion);
            assert!(client.tick_with(ms, &Download));
        }
        assert_eq!(delivered(&client.peer.wire), [3 * portion; 2]);
    }
}

#[test]
fn a_connection_window_update_resumes_a_prefetched_unknown_length_body() {
    struct Unknown;
    impl Handler for Unknown {
        fn respond(&self, _: &Request) -> crate::Reply {
            crate::StreamResponse::new(200, vec![], None, io::Cursor::new(b"ok")).into()
        }
    }

    let mut client = Client::new();
    headers(&mut client.peer.input, 1, true, POST);
    for ms in 0..9 {
        assert!(client.tick_with(ms, &Download));
    }
    assert_eq!(delivered(&client.peer.wire), [INITIAL_WINDOW as usize, 0]);
    client.peer.wire.clear();
    headers(&mut client.peer.input, 3, true, POST);
    assert!(client.tick_with(9, &Unknown));
    assert!(client.tick_with(10, &Unknown));
    assert_eq!(delivered(&client.peer.wire), [0, 0]);
    credit(&mut client.peer.input, 0, 2);
    assert!(client.tick_with(11, &Unknown));
    assert_eq!(delivered(&client.peer.wire), [0, 2]);
    assert!(client.tick_with(12, &Unknown));
    assert_eq!(client.session.streams.len(), 1);
}

#[test]
fn repeated_wakes_of_earlier_streams_do_not_starve_later_notifications() {
    use std::sync::Mutex;
    #[derive(Clone, Default)]
    struct Parked(Arc<Mutex<Vec<Waker>>>);
    impl Handler for Parked {
        fn respond(&self, _: &Request) -> crate::Reply {
            crate::Reply::Pending(Box::new(self.clone()))
        }
    }
    impl crate::Exchange for Parked {
        fn chunk(&mut self, _: &[u8]) -> Result<(), u16> {
            unreachable!()
        }
        fn buffered_bytes(&self) -> usize {
            0
        }
        fn poll(
            &mut self,
            _: &ExchangeContext,
            waker: &Waker,
            _: bool,
        ) -> Result<crate::ExchangePoll, u16> {
            self.0.lock().unwrap().push(waker.clone());
            Ok(crate::ExchangePoll::Wait(None))
        }
    }

    let mut client = Client::new();
    let app = Parked::default();
    for id in (1..=17).step_by(2) {
        headers(&mut client.peer.input, id, true, POST);
    }
    for ms in 0..4 {
        assert!(client.tick_with(ms, &app));
    }
    let parked = std::mem::take(&mut *app.0.lock().unwrap());
    assert_eq!(parked.len(), 9);
    // One more stream than the per-turn poll budget. A second notification
    // must not overtake an earlier notification that missed the first turn.
    for ms in 4..6 {
        for waker in &parked {
            waker.wake_by_ref();
        }
        assert!(client.tick_with(ms, &app));
    }
    let polled = app.0.lock().unwrap();
    for waker in &parked {
        assert!(polled.iter().any(|seen| seen.will_wake(waker)));
    }
}

#[test]
fn cancelling_a_response_awaiting_flush_releases_its_proxy_quota() {
    let mut client = Client::new();
    client.cfg.max_connections_per_ip = 1;
    client.cfg.trusted_proxies = vec!["127.0.0.1".parse().unwrap()];
    let mut lease = Admission::new(client.cfg.max_buffer_bytes)
        .acquire("127.0.0.1:1".parse().unwrap(), &client.cfg)
        .unwrap();
    assert!(lease.retain(connection_reserve()));
    client.session.lease = lease;
    headers(&mut client.peer.input, 1, true, POST);
    assert!(client.tick(0));
    client.peer.blocked = true;
    assert!(client.tick(1));
    assert_eq!(client.session.flushing.len(), 1);
    reset(&mut client.peer.input, 1, CANCEL);
    assert!(client.tick(2));
    assert!(client.session.flushing.is_empty());
    headers(&mut client.peer.input, 3, true, POST);
    assert!(client.tick(3));
    assert_eq!(client.logs[1].status, 200);
    client.peer.blocked = false;
    assert!(client.tick(4));
    assert!(client.session.flushing.is_empty());
}

#[test]
fn stalled_downloads_do_not_delay_another_streams_upload_timeout() {
    let mut client = Client::new();
    client.cfg.body_timeout_ms = 100;
    for id in [1, 3] {
        headers(&mut client.peer.input, id, true, POST);
    }
    headers(&mut client.peer.input, 5, false, POST);
    assert!(client.tick_with(0, &Download));
    client.peer.blocked = true;
    assert!(client.tick_with(1, &Download));
    assert!(client.session.output.len() >= 2 * CHUNK);
    assert!(client.tick_with(99, &Download));
    assert_eq!(client.logs.len(), 2);
    assert!(client.tick_with(100, &Download));
    assert_eq!(client.logs[2].status, 408);
    assert_eq!(client.session.streams.len(), 2);
    client.peer.blocked = false;
    assert!(client.tick_with(101, &Download));
    assert_eq!(client.logs.len(), 3);
}

#[test]
fn a_partial_data_frame_header_keeps_the_header_deadline() {
    let mut client = Client::new();
    client.cfg.min_read_bytes_per_sec = 0;
    client.cfg.header_timeout_ms = 100;
    client.cfg.body_timeout_ms = 2000;
    headers(&mut client.peer.input, 1, false, POST);
    let mut data = vec![];
    push(&mut data, DATA, END_STREAM, 1, b"ok");
    client.peer.input.extend_from_slice(&data[..4]);
    assert!(client.tick(0));
    assert_eq!(
        client.io.deadline(&client.session, &client.cfg),
        Some(client.start + Duration::from_millis(100))
    );
}

#[test]
fn a_ready_upstream_does_not_repeatedly_wake_a_window_blocked_stream() {
    fn wait_for(mut ready: impl FnMut() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(2);
        while !ready() {
            assert!(
                Instant::now() < deadline,
                "timed out waiting for loopback I/O"
            );
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let app = crate::ReverseProxyHandler::new(
        RemoteEndpoint::new(listener.local_addr().unwrap()).unwrap(),
    );
    let mut client = Client::new();
    let tick = |c: &mut Client| {
        let events = c.worker.connector.dispatch_network_events().unwrap();
        assert!(c.tick_with(c.start.elapsed().as_millis() as u64, &app));
        events
    };
    headers(&mut client.peer.input, 1, true, POST);
    let mut origin = None;
    let mut request = vec![];
    wait_for(|| {
        tick(&mut client);
        if origin.is_none() {
            match listener.accept() {
                Ok((socket, _)) => {
                    socket.set_nonblocking(true).unwrap();
                    origin = Some(socket);
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => return false,
                Err(e) => panic!("{e}"),
            }
        }
        let mut buf = [0; 1024];
        match origin.as_mut().unwrap().read(&mut buf) {
            Ok(0) => panic!("proxy closed before forwarding the request"),
            Ok(n) => request.extend_from_slice(&buf[..n]),
            Err(e) if e.kind() == ErrorKind::WouldBlock => return false,
            Err(e) => panic!("{e}"),
        }
        request.ends_with(b"\r\n\r\n")
    });
    let mut origin = origin.unwrap();
    origin
        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n")
        .unwrap();
    wait_for(|| {
        tick(&mut client);
        !client.logs.is_empty()
    });
    assert_eq!(client.logs[0].status, 200);
    tick(&mut client); // The first body read arms the upstream socket.
    push(&mut client.peer.input, SETTINGS, 0, 0, &[0, 4, 0, 0, 0, 0]);
    tick(&mut client);
    origin.write_all(b"ok").unwrap();
    wait_for(|| tick(&mut client) > 0);
    for _ in 0..3 {
        assert_eq!(tick(&mut client), 0);
    }
    assert_eq!(delivered(&client.peer.wire), [0, 0]);
    credit(&mut client.peer.input, 1, 2);
    tick(&mut client);
    assert_eq!(delivered(&client.peer.wire), [2, 0]);
    assert!(client.session.streams.is_empty());
}
