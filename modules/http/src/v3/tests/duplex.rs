//! Drive the HTTP/3 application with QUIC receive/send credit and a loopback
//! origin. Neither peer sends its second chunk before seeing the other's first.
use super::*;
use std::io::{Read, Write};
use std::net::TcpListener;

#[test]
fn h3_duplex_proxy_streams_both_directions_and_trailers() {
    proxy_round_trip(true);
}

#[test]
fn h3_duplex_upload_keeps_trailer_declarations_without_access_log_or_phases() {
    proxy_round_trip(false);
}

fn proxy_round_trip(access_log: bool) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let config: HttpConfig = toml::from_str(&format!(
        r#"
        access_log = {access_log}
        [[routes]]
        method = "POST"
        proxy_pass = "{}"
        "#,
        listener.local_addr().unwrap()
    ))
    .unwrap();
    let router = Router::new(&config).unwrap();
    let mut session = Session::new(config, router);
    assert!(!session.app.exchanges.phases.extended("/"));
    session
        .app
        .handler
        .on_worker_start(&session.app.exchanges)
        .unwrap();
    let budget = session.lease.buffer_limit();
    let mut ch = session.open(
        &head(
            b"/",
            &[
                (b"content-length", b"6"),
                (b"trailer", b"digest"),
                (b"te", b"trailers"),
            ],
        ),
        false,
    );
    ch.append(&frame::data(b"one"), false);
    let deadline = Instant::now() + Duration::from_secs(3);
    let tick = |ch: &mut Channel, s: &mut Session, allowance| {
        assert!(Instant::now() < deadline, "proxy stream stalled");
        s.app.exchanges.connector.dispatch_network_events().unwrap();
        let action = ch.poll_limited(s, 1, allowance, Waker::noop()).unwrap();
        assert!(!ch.stream.reset);
        std::thread::yield_now();
        action
    };
    let mut peer = loop {
        tick(&mut ch, &mut session, 0);
        match listener.accept() {
            Ok((peer, _)) => break peer,
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
            Err(e) => panic!("{e}"),
        }
    };
    peer.set_nonblocking(true).unwrap();
    peer.set_nodelay(true).unwrap();
    let mut request = Vec::new();
    let mut until = |suffix: &[u8], ch: &mut Channel, s: &mut Session| {
        while !request.ends_with(suffix) {
            tick(ch, s, 0);
            let mut buf = [0; 1024];
            match (&peer).read(&mut buf) {
                Ok(0) => panic!("origin disconnected"),
                Ok(n) => request.extend_from_slice(&buf[..n]),
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                Err(e) => panic!("{e}"),
            }
        }
    };
    until(b"3\r\none\r\n", &mut ch, &mut session);
    (&peer)
        .write_all(
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nTrailer: x-check\r\n\r\n2\r\nok\r\n",
        )
        .unwrap();
    while ch.tx.data.is_empty() {
        assert_eq!(tick(&mut ch, &mut session, 0), quic::Action::Continue);
    }
    let bytes = ch.drain();
    let mut wire = bytes.as_slice();
    let initial = response_fields(&mut wire);
    assert_eq!(initial[0].1, b"200");
    assert!(initial.contains(&(b"trailer".into(), b"x-check".to_vec())));
    assert!(wire.is_empty());
    while ch.tx.data.is_empty() {
        assert_eq!(tick(&mut ch, &mut session, 2), quic::Action::Continue);
    }
    assert_eq!(ch.drain(), frame::data(b"ok"));
    assert!(
        session.control.feedback.is_empty(),
        "still receiving trailers"
    );
    ch.append(&frame::data(b"two"), false);
    ch.append(&frame::headers(&[(b"digest", b"done")]), true);
    // Even zero downstream write credit must allow the upload to finish.
    until(b"0\r\ndigest: done\r\n\r\n", &mut ch, &mut session);
    assert!(request.ends_with(b"3\r\ntwo\r\n0\r\ndigest: done\r\n\r\n"));
    let request = std::str::from_utf8(&request).unwrap().to_ascii_lowercase();
    assert!(!request.contains("content-length:"));
    assert!(request.contains("\r\ntransfer-encoding: chunked\r\n"));
    assert!(request.contains("\r\ntrailer: digest\r\n"));
    // A partial origin trailer block can remain pending across reads.
    let available = session.lease.buffer_limit();
    peer.write_all(b"0\r\nX-Check: a\r\n").unwrap();
    while session.lease.buffer_limit() >= available {
        tick(&mut ch, &mut session, 32);
        assert!(!ch.tx.finish && ch.tx.data.is_empty());
    }
    peer.write_all(b"X-Check: b\r\n\r\n").unwrap();
    while !ch.tx.finish {
        tick(&mut ch, &mut session, 32);
    }
    let bytes = ch.drain();
    let mut wire = bytes.as_slice();
    assert_eq!(
        response_fields(&mut wire),
        vec![
            (b"x-check".into(), b"a".to_vec()),
            (b"x-check".into(), b"b".to_vec())
        ]
    );
    assert!(wire.is_empty());
    if access_log {
        crate::access::assert_upstream_time(&session.logs[0]);
    }
    assert_eq!(session.logs.len(), usize::from(access_log));
    assert_eq!(session.lease.buffer_limit(), budget);
}

// Force a ready response even when the origin has not drained its last
// upload batch. The response reader has one fixed-length byte to send.
#[derive(Clone, Default)]
struct Early {
    upload: Origin,
    tail_bytes: usize,
    trailers: crate::ResponseTrailers,
}

impl Handler for Early {
    fn begin_body(&self, _: &HttpContext) -> Result<BodyMode, u16> {
        Ok(BodyMode::Exchange(Box::new(self.clone())))
    }
}

impl Exchange for Early {
    fn chunk(&mut self, _: &[u8]) -> Result<(), u16> {
        unreachable!()
    }

    fn poll(&mut self, _: &ExchangeContext, _: &Waker, _: bool) -> Result<ExchangePoll, u16> {
        Ok(ExchangePoll::Ready {
            response: StreamResponse::new(200, vec![], Some(1), self.clone()),
            buffered_bytes: 1,
        })
    }

    fn take_upload(&mut self) -> Option<Box<dyn Exchange>> {
        Some(Box::new(self.upload.clone()))
    }

    fn take_response_trailers(&mut self) -> Option<crate::ResponseTrailers> {
        Some(self.trailers.clone())
    }

    fn buffered_bytes(&self) -> usize {
        0
    }
}

impl Read for Early {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if self.upload.blocked.load(Ordering::Acquire) {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        out[0] = b'x';
        self.trailers.set(vec![crate::Header {
            name: "x-result".into(),
            value: "r".repeat(self.tail_bytes),
        }]);
        Ok(1)
    }
}

#[test]
fn fixed_response_trailers_follow_last_data_and_obey_peer_and_memory_limits() {
    for (tail_bytes, peer_limit, reset) in
        [(1, 1000, false), (1100, 1000, true), (8192, 10_000, true)]
    {
        let mut session = Session::new(
            HttpConfig {
                max_buffer_bytes: 4096,
                ..Default::default()
            },
            Early {
                tail_bytes,
                ..Default::default()
            },
        );
        session.control.max_field_section_size = peer_limit;
        let mut ch = session.open(&head(b"/", &[]), false);
        ch.tick(&mut session, 0).unwrap();
        let head = ch.drain();
        assert_eq!(response_fields(&mut head.as_slice())[0].1, b"200");
        ch.tick_limited(&mut session, 1, 0).unwrap();
        assert!(!ch.tx.finish && ch.tx.data.is_empty());
        ch.tick_limited(&mut session, 2, 1).unwrap();
        assert_eq!(ch.stream.reset, reset);
        if !reset {
            let bytes = ch.drain();
            let mut wire = bytes.strip_prefix(frame::data(b"x").as_slice()).unwrap();
            assert_eq!(
                response_fields(&mut wire),
                [(b"x-result".into(), b"r".to_vec())]
            );
            assert!(wire.is_empty() && ch.tx.finish);
            assert!(
                !session.control.feedback.is_empty(),
                "cancel an unfinished upload at response EOF"
            );
        }
        assert_eq!(session.logs.len(), 1);
        assert_eq!(session.lease.buffer_limit(), 4096);
    }
}

#[test]
fn late_upload_failure_resets_only_this_stream_without_a_second_response() {
    let handler = Early::default();
    handler.upload.blocked.store(true, Ordering::Release);
    let mut session = Session::new(
        HttpConfig {
            body_timeout_ms: 10,
            ..Default::default()
        },
        handler.clone(),
    );
    let post = head(b"/", &[(b"trailer", b"digest")]);
    for fail_at in [1, 10] {
        let mut ch = session.open(&post, false);
        ch.tick(&mut session, 0).unwrap();
        ch.drain();
        ch.append(&frame::data(b"abc"), false);
        ch.append(&frame::headers(&[(b"x-undeclared", b"no")]), true);
        handler.upload.blocked.store(true, Ordering::Release);
        ch.tick_limited(&mut session, 1, 0).unwrap();
        assert!(!ch.rx.is_empty() && !ch.stream.reset);
        handler.upload.blocked.store(false, Ordering::Release);
        let action = ch
            .poll_limited(&mut session, fail_at, 0, Waker::noop())
            .unwrap();
        assert_eq!(action, quic::Action::Reset);
        assert!(ch.tx.data.is_empty());
    }
    // Only the first rejected upload resumed before its timeout.
    assert_eq!(handler.upload.received.load(Ordering::Relaxed), 3);
    assert_eq!(session.logs.len(), 2);
    assert!(session.logs.iter().all(|log| log.status == 200));
}

#[test]
fn early_response_must_fit_alongside_an_unread_request_suffix() {
    let mut s = Session::new(
        HttpConfig {
            max_buffer_bytes: 4096,
            ..Default::default()
        },
        Early::default(),
    );
    let request = [head(b"/", &[]), frame::data(&[7; 3990])].concat();
    assert!(request.len() < 4096);
    let mut ch = s.open(&request, false);
    ch.tick_limited(&mut s, 0, 0).unwrap();
    let bytes = ch.drain();
    assert_eq!(response_fields(&mut bytes.as_slice())[0].1, b"503");
    assert_eq!(s.logs.len(), 1);
    assert_eq!(s.lease.buffer_limit(), 4096);
}

#[test]
fn a_zero_credit_probe_holds_its_trailers_until_last_data_can_be_written() {
    let handler = Early {
        tail_bytes: 1536,
        ..Default::default()
    };
    handler.upload.blocked.store(true, Ordering::Release);
    let mut s = Session::new(Default::default(), handler.clone());
    let mut ch = s.open(&head(b"/", &[]), false);
    ch.tick(&mut s, 0).unwrap();
    ch.drain();
    ch.tick_limited(&mut s, 1, 1).unwrap();
    let free = s.lease.buffer_limit();
    handler.upload.blocked.store(false, Ordering::Release);
    ch.tick_limited(&mut s, 2, 0).unwrap();
    assert!(ch.tx.data.is_empty() && !ch.tx.finish && !ch.stream.reset);
    assert!(s.lease.buffer_limit() <= free - 1536);
    ch.tick_limited(&mut s, 3, 1).unwrap();
    let bytes = ch.drain();
    let mut wire = bytes.strip_prefix(frame::data(b"x").as_slice()).unwrap();
    assert_eq!(response_fields(&mut wire)[0].1.len(), 1536);
    assert!(wire.is_empty() && ch.tx.finish);
    assert_eq!(s.lease.buffer_limit(), s.app.config.max_buffer_bytes);
}

#[test]
fn final_trailers_and_upload_cancellation_share_the_same_memory_grant() {
    let value = "r".repeat(4096);
    let trailers = frame::headers(&[(b"x-result", value.as_bytes())]);
    let wire = Output::queued_capacity(frame::data(b"x").len() + trailers.len());
    // Stream 64 takes two bytes on the QPACK decoder stream.
    let minimum = wire + Output::queued_capacity(2);
    for budget in [minimum - 1, minimum] {
        let mut session = Session::new(
            HttpConfig {
                max_buffer_bytes: budget,
                ..Default::default()
            },
            Early {
                tail_bytes: value.len(),
                ..Default::default()
            },
        );
        let mut ch = session.open_id(64, &head(b"/", &[]), false);
        ch.tick(&mut session, 0).unwrap();
        assert_eq!(session.logs[0].status, 200);
        ch.drain();
        let action = ch.poll_limited(&mut session, 1, 1, Waker::noop()).unwrap();
        if budget < minimum {
            assert_eq!(action, quic::Action::Reset);
            Http3::abandon_bidi(&mut session.control, 64);
        } else {
            assert_eq!(action, quic::Action::StopReceiving);
            assert!(ch.tx.finish);
            assert_eq!(Output::queued_capacity(ch.tx.data.len()), wire);
            assert_eq!(wire + Http3::session_buffered(&session.control), budget);
        }
        assert_eq!(Http3::take_uni(&mut session.control, 11), [0x7f, 1]);
    }
}

#[test]
fn pending_upload_leaves_space_for_the_trailer_acknowledgment() {
    let ack = Output::queued_capacity(1);
    for free in [ack - 1, ack] {
        let mut session = Session::new(
            HttpConfig {
                max_buffer_bytes: 4096,
                ..Default::default()
            },
            Early::default(),
        );
        let mut ch = session.open(&head(b"/", &[(b"trailer", b"digest")]), false);
        ch.tick(&mut session, 0).unwrap();
        assert_eq!(session.logs[0].status, 200);
        ch.tx.data = Default::default(); // QUIC releases the queued head after sending.

        // Insert a dynamic digest field, then leave only the exact space
        // for acknowledging the trailing HEADERS while the upload waits.
        session
            .app
            .receive_uni_at(
                &mut session.control,
                &mut frame::UniStream::default(),
                b"\x02\x3f\x61\x46digest\x02ok",
                false,
                session.start,
            )
            .unwrap();
        assert_eq!(Http3::take_uni(&mut session.control, 11), [1]);
        assert!(session.lease.retain(session.lease.buffer_limit() - free));
        ch.append(&[1, 3, 2, 0, 0x80], true);
        let action = ch.poll_limited(&mut session, 1, 0, Waker::noop()).unwrap();
        assert_eq!(Http3::take_uni(&mut session.control, 11), [0x80]);
        assert_eq!(
            action,
            if free < ack {
                quic::Action::Reset
            } else {
                quic::Action::Continue
            }
        );
    }
}
