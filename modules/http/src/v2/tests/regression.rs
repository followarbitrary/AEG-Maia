use super::*;
use aeg_maia::net::RemoteEndpoint;
use std::net::TcpListener;

struct Download;

impl Handler for Download {
    fn handle(&self, _: &HttpContext) -> Response {
        Response {
            status: 200,
            headers: vec![],
            body: vec![0; 64 * 1024].into(),
        }
    }
}

pub(super) fn delivered(mut wire: &[u8]) -> [usize; 2] {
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

#[cfg(any(unix, windows))]
#[test]
fn static_range_and_not_modified_finish_independent_streams() {
    use crate::static_files::tests::{Fixture, Signal};

    let files = Fixture::new();
    std::fs::write(files.root().join("index.html"), b"0123456789").unwrap();
    let handler = crate::StaticFileHandler::open(&files.root()).unwrap();
    let mut client = Client::new();
    // GET / with a literal Range. Only stream 3 has a matching precondition.
    let mut get = b"\x82\x86\x84\x01\x01a\x00\x05range\x09bytes=2-5".to_vec();
    headers(&mut client.peer.input, 1, true, &get);
    get.extend_from_slice(b"\x00\x0dif-none-match\x01*");
    headers(&mut client.peer.input, 3, true, &get);
    let (tx, ready) = std::sync::mpsc::channel();
    let waker = Waker::from(Arc::new(Signal(tx)));
    loop {
        assert!(client.tick_watched(0, &handler, &waker));
        if client.session.streams.is_empty() {
            break;
        }
        ready.recv_timeout(Duration::from_secs(3)).unwrap();
    }

    let mut decoder = hpack::Decoder::default();
    let mut wire = client.peer.wire.as_slice();
    let mut ended = Vec::new();
    let mut data = Vec::new();
    while let Some(frame) = parse(wire).unwrap() {
        wire = &wire[9 + frame.payload.len()..];
        match frame.kind {
            HEADERS => {
                let fields = decoder.decode(frame.payload, 4096).unwrap().unwrap();
                assert!(fields.iter().any(|(name, _)| name.as_ref() == b"etag"));
                if frame.id == 1 {
                    assert_eq!(fields[0].1, b"206");
                    assert!(fields.contains(&(b"content-range".into(), b"bytes 2-5/10".to_vec())));
                    assert!(fields.contains(&(b"content-length".into(), b"4".to_vec())));
                } else {
                    assert_eq!(fields[0].1, b"304");
                    assert_ne!(frame.flags & END_STREAM, 0);
                }
            }
            DATA => {
                assert_eq!(frame.id, 1);
                data.extend_from_slice(frame.payload);
            }
            _ => continue,
        }
        if frame.flags & END_STREAM != 0 {
            ended.push(frame.id);
        }
    }
    ended.sort_unstable();
    assert_eq!(ended, [1, 3]);
    assert_eq!(data, b"2345");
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
        fn respond(&self, _: &HttpContext) -> crate::Reply {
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
        fn respond(&self, _: &HttpContext) -> crate::Reply {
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
    push(&mut client.peer.input, SETTINGS, 0, 0, &[0, 4, 0, 0, 0, 0]);
    headers(&mut client.peer.input, 1, true, POST);
    assert!(client.tick(0));
    client.peer.blocked = true;
    credit(&mut client.peer.input, 1, 2);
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

pub(super) struct PausedUpload;

impl Handler for PausedUpload {
    fn begin_body(&self, _: &HttpContext) -> Result<crate::BodyMode, u16> {
        Ok(crate::BodyMode::Exchange(Box::new(PausedUpload)))
    }
}

impl crate::Exchange for PausedUpload {
    fn chunk(&mut self, _: &[u8]) -> Result<(), u16> {
        panic!("paused upload must not consume any credit")
    }

    fn buffered_bytes(&self) -> usize {
        0
    }

    fn poll(
        &mut self,
        _: &ExchangeContext,
        _: &Waker,
        _: bool,
    ) -> Result<crate::ExchangePoll, u16> {
        Ok(crate::ExchangePoll::Wait(None))
    }
}

fn stall_receive_window(client: &mut Client) {
    headers(&mut client.peer.input, 1, false, POST);
    assert!(client.tick_with(0, &PausedUpload));
    headers(&mut client.peer.input, 3, false, POST);
    assert!(client.tick(0));
    for n in [MAX_FRAME, MAX_FRAME, MAX_FRAME, MAX_FRAME - 1] {
        push(&mut client.peer.input, DATA, 0, 1, &vec![1; n]);
        assert!(client.tick(300));
    }
    assert_eq!(
        client.session.streams.get_mut(1).unwrap().queued(),
        INITIAL_WINDOW as usize
    );
}

#[test]
fn connection_credit_pauses_only_the_unavailable_part_of_the_upload_rate_window() {
    let mut client = Client::with_budget(256 * 1024);
    stall_receive_window(&mut client);
    // Stream 3 already spent 300 ms of grace. Stream 5 opens during the stall.
    headers(&mut client.peer.input, 5, false, POST);
    assert!(client.tick(700));
    assert!(client.tick(1700));
    assert!(client.logs.is_empty());

    // An incomplete WINDOW_UPDATE gives the peer no usable credit.
    client.peer.write_limit = Some(12);
    reset(&mut client.peer.input, 1, CANCEL);
    assert!(client.tick(2000));
    assert_eq!(client.session.output.len(), 13);
    assert_eq!(client.io.written, 12);
    assert!(client.tick(3000));
    assert!(client.logs.is_empty());

    client.peer.write_limit = None;
    assert!(client.tick(3100));
    assert_eq!(
        client.session.streams.deadline(false),
        Some(client.start + Duration::from_millis(3800))
    );
    assert!(client.tick(3800));
    assert_eq!(client.logs.len(), 1);
    assert_eq!(client.logs[0].status, 408);
    assert!(client.session.streams.get_mut(5).is_some());
    push(&mut client.peer.input, DATA, END_STREAM, 5, b"ok");
    assert!(client.tick(4000));
    assert!(client.tick(4001));
    assert_eq!(client.logs[1].status, 200);
}

#[test]
fn connection_credit_never_extends_the_absolute_upload_deadline() {
    let mut client = Client::with_budget(256 * 1024);
    client.cfg.body_timeout_ms = 3000;
    stall_receive_window(&mut client);
    assert!(client.tick(2999));
    assert!(client.logs.is_empty());
    assert!(client.tick(3000));
    assert_eq!(client.logs.len(), 2);
    assert!(client.logs.iter().all(|entry| entry.status == 408));
}

#[test]
fn an_idle_connection_can_finish_a_full_stream_batch_in_one_write() {
    let mut client = Client::new();
    assert!(client.tick(0));
    let writes = client.peer.writes;
    for id in (1..=17).step_by(2) {
        headers(&mut client.peer.input, id, true, POST);
    }
    assert!(client.tick(1));
    assert_eq!(client.logs.len(), 8);
    assert_eq!(client.peer.writes, writes + 1);
    assert!(!client.io.input.is_empty());
    assert!(client.tick(2));
    assert_eq!(client.logs.len(), 9);
    assert!(client.logs.iter().all(|entry| entry.status == 200));
}

#[test]
fn pending_upload_keeps_the_smaller_accept_budget() {
    let mut client = Client::new();
    headers(&mut client.peer.input, 1, false, POST);
    assert!(client.tick(0));
    for id in (3..=11).step_by(2) {
        headers(&mut client.peer.input, id, true, POST);
    }
    assert!(client.tick(1));
    assert_eq!(client.logs.len(), 4);
    assert!(!client.io.input.is_empty());
    push(&mut client.peer.input, DATA, END_STREAM, 1, b"ok");
    assert!(client.tick(2));
    // Consuming DATA yields the upload until the next stream turn.
    assert_eq!(client.logs.len(), 5);
    assert!(client.io.input.is_empty());
    assert!(client.tick(3));
    assert_eq!(client.logs.len(), 6);
    assert!(client.session.streams.is_empty());
    assert!(client.logs.iter().all(|entry| entry.status == 200));
}

#[test]
fn a_split_header_block_counts_towards_the_next_stream_batch() {
    let mut client = Client::new();
    push(&mut client.peer.input, HEADERS, END_STREAM, 1, &POST[..3]);
    assert!(client.tick(0));
    push(
        &mut client.peer.input,
        CONTINUATION,
        END_HEADERS,
        1,
        &POST[3..],
    );
    for id in (3..=17).step_by(2) {
        headers(&mut client.peer.input, id, true, POST);
    }
    assert!(client.tick(1));
    assert!(!client.io.input.is_empty());
    assert_eq!(client.logs.len(), 8);
    assert!(client.tick(2));
    assert_eq!(client.logs.len(), 9);
    assert!(client.logs.iter().all(|entry| entry.status == 200));
}

#[test]
fn a_buffered_reset_gets_another_read_turn_under_write_backpressure() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::Wake;
    #[derive(Default)]
    struct Wakes(AtomicUsize);
    impl Wake for Wakes {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
    let mut client = Client::new();
    headers(&mut client.peer.input, 1, false, POST);
    push(&mut client.peer.input, DATA, 0, 1, &[0; 4096]);
    assert!(client.tick_with(0, &PausedUpload));
    for id in [3, 5] {
        headers(&mut client.peer.input, id, true, POST);
    }
    assert!(client.tick_with(0, &Download));
    client.peer.blocked = true;
    assert!(client.tick_with(0, &Download));
    assert_eq!(client.session.output.len(), 2 * (CHUNK + 9));
    for id in [7, 9, 11, 13] {
        headers(&mut client.peer.input, id, true, POST);
    }
    reset(&mut client.peer.input, 1, CANCEL);
    let wakes = Arc::new(Wakes::default());
    let waker = Waker::from(wakes.clone());
    assert!(client.tick_watched(1, &App, &waker));
    assert_eq!(client.io.input.len(), 13);
    assert!(client.peer.input.is_empty());
    assert_eq!(wakes.0.swap(0, Ordering::Relaxed), 1);
    let before = client.session.lease.buffer_limit();
    assert!(client.tick_watched(2, &App, &waker));
    assert!(client.session.streams.get_mut(1).is_none());
    assert!(client.session.lease.buffer_limit() >= before + 4096);
    assert_eq!(wakes.0.load(Ordering::Relaxed), 0);
    // A partial frame alone must not keep the connection runnable.
    client.peer.input.push(0);
    assert!(client.tick_watched(3, &App, &waker));
    assert_eq!(wakes.0.load(Ordering::Relaxed), 0);
}

#[test]
fn upload_dispatch_preserves_the_selected_route_through_completion() {
    let mut client = Client::new();
    client.cfg.routes.push(crate::RouteConfig {
        method: "POST".into(),
        status: 201,
        body: "ok".into(),
        ..Default::default()
    });
    let router = crate::Router::new(&client.cfg).unwrap();
    crate::router::POLICY_CHECKS.set(0);
    headers(&mut client.peer.input, 1, false, POST);
    push(&mut client.peer.input, DATA, END_STREAM, 1, b"sample");
    for ms in 0..3 {
        assert!(client.tick_with(ms, &router));
    }
    assert_eq!(client.logs[0].status, 201);
    assert_eq!(crate::router::POLICY_CHECKS.get(), 1);
}

#[test]
fn small_inline_replies_fit_the_shared_budget_with_closed_stream_windows() {
    let mut client = Client::with_budget(128 * 1024);
    let handler = crate::RouteConfig {
        body: "ok".into(),
        ..Default::default()
    }
    .build_handler()
    .unwrap();
    push(&mut client.peer.input, SETTINGS, 0, 0, &[0, 4, 0, 0, 0, 0]);
    for id in (1..=35).step_by(2) {
        headers(&mut client.peer.input, id, true, POST);
    }
    for ms in 0..6 {
        assert!(client.tick_with(ms, handler.as_ref()));
    }
    assert_eq!(client.logs.len(), 18);
    assert!(client.logs.iter().all(|entry| entry.status == 200));
    assert_eq!(client.session.streams.len(), 18);
    for id in (1..=35).step_by(2) {
        credit(&mut client.peer.input, id, 2);
    }
    for ms in 6..10 {
        assert!(client.tick_with(ms, handler.as_ref()));
    }
    assert!(client.session.streams.is_empty());
}

#[test]
fn coalescing_does_not_disconnect_a_stalled_writer_under_buffer_pressure() {
    struct Fixed;
    impl Handler for Fixed {
        fn respond(&self, _: &HttpContext) -> crate::Reply {
            crate::StreamResponse::new(200, vec![], Some(5 * 1024), io::repeat(1)).into()
        }
    }

    // A batch of three bodies fits within the write high-water mark. With
    // 9 KiB spare only the Vec's excess capacity would exceed the budget.
    // With 6 KiB spare even the encoded frames would exceed it.
    for spare in [9 * 1024, 6 * 1024] {
        let mut client = Client::with_budget(minimum_buffer_bytes(&HttpConfig::default()));
        assert!(client.tick(0));
        client.peer.wire.clear();
        let mut held = client.session.lease.for_stream().unwrap();
        assert!(held.retain(client.cfg.max_buffer_bytes - connection_reserve() - CHUNK - spare));
        client.peer.flush_blocked = true;
        for id in [1, 3, 5] {
            headers(&mut client.peer.input, id, true, POST);
        }
        assert!(client.tick_with(1, &Fixed), "spare={spare}");
        assert!(client.session.output.len() <= CHUNK);
        assert_eq!(client.session.streams.len(), 1);
        // The deferred sender can still use the ordinary write queue.
        assert!(client.tick_with(2, &Fixed), "spare={spare}");
        assert!(client.session.output.len() > CHUNK);
        assert!(client.session.output.capacity() <= CHUNK + spare);
        client.peer.flush_blocked = false;
        assert!(client.tick_with(3, &Fixed));
        assert!(client.session.streams.is_empty());
        assert!(client.session.flushing.is_empty());
        let statuses: Vec<_> = client.logs.iter().map(|log| log.status).collect();
        assert_eq!(statuses, [200, 200, 503]);
        assert_eq!(delivered(&client.peer.wire), [5 * 1024; 2]);
    }
}

#[test]
fn short_response_uses_one_write_without_overtaking_an_older_sender() {
    let mut client = Client::new();
    assert!(client.tick(0));
    client.peer.wire.clear();
    let writes = client.peer.writes;
    headers(&mut client.peer.input, 1, true, POST);
    assert!(client.tick(1));
    assert_eq!(delivered(&client.peer.wire), [2, 0]);
    assert_eq!(client.peer.writes, writes + 1);
    assert!(client.session.streams.is_empty());

    let mut client = Client::new();
    headers(&mut client.peer.input, 1, true, POST);
    for ms in 0..9 {
        assert!(client.tick_with(ms, &Download));
    }
    client.peer.wire.clear();
    headers(&mut client.peer.input, 3, true, POST);
    credit(&mut client.peer.input, 1, 1);
    credit(&mut client.peer.input, 0, 2);
    assert!(client.tick(10));
    assert_eq!(delivered(&client.peer.wire)[0], 1);
}

#[test]
fn queued_plaintext_credit_does_not_resume_minimum_rate_before_transport_flush() {
    let mut client = Client::with_budget(256 * 1024);
    stall_receive_window(&mut client);
    // Model TLS accepting plaintext while the ciphertext cannot drain yet.
    client.peer.flush_blocked = true;
    reset(&mut client.peer.input, 1, CANCEL);
    assert!(client.tick(400));
    assert_eq!(client.io.written, 13);
    push(&mut client.peer.input, PING, 0, 0, &[1; 8]);
    assert!(client.tick(1400));
    assert!(client.logs.is_empty());
    client.peer.flush_blocked = false;
    assert!(client.tick(1600));
    assert_eq!(
        client.session.streams.deadline(false),
        Some(client.start + Duration::from_millis(2300))
    );
}

#[test]
fn a_short_synchronous_read_yields_and_an_early_eof_resets_only_its_stream() {
    struct Truncated;
    impl Handler for Truncated {
        fn respond(&self, _: &HttpContext) -> crate::Reply {
            crate::StreamResponse::new(200, vec![], Some(2), io::Cursor::new(b"x")).into()
        }
    }
    let mut client = Client::new();
    headers(&mut client.peer.input, 1, true, POST);
    assert!(client.tick_with(0, &Truncated));
    assert_eq!(delivered(&client.peer.wire), [1, 0]);
    client.peer.wire.clear();
    headers(&mut client.peer.input, 3, true, POST);
    assert!(client.tick(1));
    let rst = parse(&client.peer.wire).unwrap().unwrap();
    assert_eq!(
        (rst.kind, rst.id, number(rst.payload)),
        (RST_STREAM, 1, INTERNAL_ERROR)
    );
    assert_eq!(delivered(&client.peer.wire), [0, 2]);
}
