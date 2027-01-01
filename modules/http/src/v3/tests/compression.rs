use super::*;

// Dynamic :authority (absolute index 0), following static GET, https and /.
const REQUEST_DYNAMIC: &[u8] = &[1, 6, 2, 0, 0xd1, 0xd7, 0xc1, 0x80];
const INSERT_AUTHORITY: &[u8] = b"\x02\x3f\x61\xc0\x0cexample.test";

#[test]
fn default_settings_keep_the_table_without_risking_a_blocked_request() {
    let mut s = Session::new(Default::default(), Echo);
    let mut peer = Session::new(Default::default(), Echo);
    feed_uni(&mut peer, &s.app.start(&mut s.control).unwrap());
    let fields: &[(&[u8], &[u8])] = &[(b"cache-control", b"private")];
    let mut instructions = vec![2]; // QPACK encoder stream.
    // Until the insert arrives, even the second request must be independent.
    for id in [0, 4] {
        let block = peer.control.encoder.encode(id, fields, &mut instructions);
        assert_eq!(block[0], 0);
    }
    assert!(instructions.len() > 1);
    feed_uni(&mut s, &instructions);
    feed_uni(&mut peer, &Http3::take_uni(&mut s.control, 11));
    let block = peer.control.encoder.encode(8, fields, &mut instructions);
    assert_eq!(block[0], 2); // Required Insert Count 1.
}

#[test]
fn default_decoder_rejects_missing_inserts_and_accepts_confirmed_entries() {
    let mut s = Session::new(Default::default(), Echo);
    s.open(&method_head(b"GET", b"/", &[]), true)
        .reply(&mut s, 0, 200);
    let mut second = s.open_id(4, REQUEST_DYNAMIC, true);
    assert_eq!(second.tick(&mut s, 1), Err(0x200));
    assert!(!Http3::receive_blocked(&second.stream));

    let mut s = Session::new(Default::default(), Echo);
    feed_uni(&mut s, INSERT_AUTHORITY);
    assert_eq!(Http3::take_uni(&mut s.control, 11), [1]);
    s.open(REQUEST_DYNAMIC, true).reply(&mut s, 1, 200);
    assert_eq!(s.logs[0].http_host.as_deref(), Some("example.test"));
    assert_eq!(Http3::take_uni(&mut s.control, 11), [0x80]);
}

fn with_blocking(limit: u8) -> Session {
    let config = HttpConfig {
        http3_qpack_blocked_streams: limit,
        ..Default::default()
    };
    Session::new(config, Echo)
}

#[test]
fn dynamic_head_waits_for_split_instruction_even_after_fin() {
    let mut session = with_blocking(1);
    let mut first = session.open(REQUEST_DYNAMIC, true);
    first.tick(&mut session, 0).unwrap();
    assert!(session.logs.is_empty() && first.tx.data.is_empty());
    assert!(Http3::receive_blocked(&first.stream));
    let mut other = session.open_id(4, &head(b"/other", &[]), true);
    assert!(other.reply(&mut session, 1, 200).is_empty());
    let mut encoder = frame::UniStream::default();
    for byte in INSERT_AUTHORITY.chunks(1) {
        session
            .app
            .receive_uni_at(
                &mut session.control,
                &mut encoder,
                byte,
                false,
                session.start,
            )
            .unwrap();
    }
    assert!(first.reply(&mut session, 2, 200).is_empty());
    assert_eq!(session.logs[1].http_host.as_deref(), Some("example.test"));
}

fn feed_uni(session: &mut Session, bytes: &[u8]) {
    session
        .app
        .receive_uni_at(
            &mut session.control,
            &mut frame::UniStream::default(),
            bytes,
            false,
            session.start,
        )
        .unwrap();
}

#[test]
fn reset_checks_the_unread_stream_type_before_discarding_data() {
    for kind in [0, 2, 3] {
        let mut control = frame::Control::default();
        let mut stream = frame::UniStream::default();
        assert_eq!(
            Http3::reset_uni_pending(&mut control, &mut stream, &[kind, 0xff]),
            Err(frame::CLOSED_CRITICAL_STREAM)
        );
    }
    // A two-byte type can straddle a poll and the reset batch.
    let mut s = Session::new(Default::default(), Echo);
    let mut stream = frame::UniStream::default();
    s.app
        .receive_uni_at(&mut s.control, &mut stream, &[0x40], false, s.start)
        .unwrap();
    assert_eq!(
        Http3::reset_uni_pending(&mut s.control, &mut stream, &[2]),
        Err(frame::CLOSED_CRITICAL_STREAM)
    );
}

#[test]
fn reset_tolerates_incomplete_or_unknown_types_and_rejects_illegal_streams() {
    let mut s = Session::new(Default::default(), Echo);
    feed_uni(&mut s, &[2]);
    let mut reset = |bytes: &[u8]| {
        Http3::reset_uni_pending(&mut s.control, &mut frame::UniStream::default(), bytes)
    };
    assert_eq!(reset(&[]), Ok(()));
    assert_eq!(reset(&[0x40]), Ok(()));
    assert_eq!(reset(&[0x21, 0, 2, 3]), Ok(()));
    assert_eq!(reset(&[1]), Err(0x103)); // Client push stream.
    assert_eq!(reset(&[2]), Err(0x103)); // Duplicate encoder stream.
}

#[test]
fn response_table_uses_peer_settings_and_acknowledgments() {
    // Keep a non-static application value so this test still requires
    // encoder instructions for content-type.
    struct ExplicitType;
    impl Handler for ExplicitType {
        fn respond(&self, _: &HttpContext) -> Reply {
            Response {
                status: 200,
                headers: vec![crate::Header {
                    name: "Content-Type".into(),
                    value: "text/plain; charset=utf-8".into(),
                }],
                body: Vec::new().into(),
            }
            .into()
        }
    }
    let mut s = Session::new(Default::default(), ExplicitType);
    s.app.start(&mut s.control).unwrap();
    assert_eq!(Http3::take_uni(&mut s.control, 7), [2]);
    assert_eq!(Http3::take_uni(&mut s.control, 11), [3]);
    feed_uni(&mut s, &frame::settings(16384, 16, false));
    let mut ch = s.open(&head(b"/", &[]), true);
    ch.tick(&mut s, 0).unwrap();
    let bytes = ch.drain();
    let mut wire = &bytes[..];
    assert_eq!(varint(&mut wire), Some(1));
    let size = varint(&mut wire).unwrap() as usize;
    let mut peer = qpack::Decoder::default();
    let required = peer.required(wire).unwrap();
    assert!(required > 0);
    let instructions = Http3::take_uni(&mut s.control, 7);
    let mut rest = instructions.as_slice();
    while !rest.is_empty() {
        rest = &rest[peer.instruction(rest).unwrap().unwrap()..];
    }
    let fields = peer.decode(&wire[..size], required, 16384).unwrap();
    assert!(fields.contains(&(
        b"content-type".into(),
        b"text/plain; charset=utf-8".to_vec()
    )));
    feed_uni(&mut s, &[3, 0x80]);
    assert!(Http3::session_buffered(&s.control) > 0);
}

#[test]
fn blocked_request_slots_are_bounded_and_released_on_abandonment() {
    for limit in [1, 16] {
        let mut s = with_blocking(limit);
        assert_eq!(
            s.app.start(&mut s.control),
            Some(frame::settings(s.app.config.max_header_bytes, limit, false))
        );
        let mut channels = Vec::new();
        let next = 4 * u64::from(limit);
        for id in (0..next).step_by(4) {
            let mut ch = s.open_id(id, REQUEST_DYNAMIC, true);
            ch.tick(&mut s, 0).unwrap();
            channels.push(ch);
        }
        let mut extra = s.open_id(next, REQUEST_DYNAMIC, true);
        assert_eq!(extra.tick(&mut s, 1), Err(0x200));
        Http3::abandon_bidi(&mut s.control, 0);
        assert_eq!(Http3::take_uni(&mut s.control, 11), [3, 0x40]);
        let mut replacement = s.open_id(next + 4, REQUEST_DYNAMIC, true);
        replacement.tick(&mut s, 2).unwrap();
        assert!(replacement.tx.data.is_empty());
    }
}

#[test]
fn blocked_trailers_resume_without_double_charging_or_redelivering_data() {
    let mut s = with_blocking(1);
    let head = head(b"/", &[]);
    let trailer = [1, 3, 2, 0, 0x80];
    let insert = b"\x02\x3f\x61\x46digest\x02ok";
    s.config_mut().max_qpack_bytes_per_sec = (head.len() - 2 + 3 + insert.len() - 1) as u32;
    let mut ch = s.open(&head, false);
    ch.append(&frame::data(b"hello"), false);
    ch.append(&trailer, true);
    ch.tick(&mut s, 0).unwrap();
    assert!(s.logs.is_empty());
    feed_uni(&mut s, insert);
    assert_eq!(ch.reply(&mut s, 0, 200), b"hello");
    assert_eq!(Http3::take_uni(&mut s.control, 11), [1, 0x80]);
}

#[test]
fn new_table_entries_must_fit_alongside_the_buffered_response() {
    // Space for the literal response including its first DATA fragment, but
    // not for new table storage, outstanding references and instructions too.
    let budget = 4096 + 220;
    let config = HttpConfig {
        max_buffer_bytes: budget,
        ..Default::default()
    };
    let mut s = Session::new(config, Buffered(vec![5; 4096].into()));
    feed_uni(&mut s, &frame::settings(16384, 16, false));
    let mut ch = s.open(&method_head(b"GET", b"/", &[]), true);
    ch.tick(&mut s, 0).unwrap();
    assert_eq!(s.logs[0].status, 200);
    let head = Output::queued_capacity(ch.tx.data.len());
    let control = Http3::session_buffered(&s.control);
    assert!(
        4096 + head + control + Output::queued_capacity(4) <= budget,
        "head {head} + control {control} exceed available space"
    );
}

#[test]
fn early_error_reserves_cancellation_before_committing_headers() {
    let (header, _) = super::super::headers::response(
        400,
        vec![],
        crate::fields::ResponseMode::Http {
            declaration: None,
            length: Some(0),
            head_only: false,
        },
        "a".repeat(32).as_str().into(),
        u64::MAX,
        frame::headers,
    )
    .unwrap();
    // Stream 64 requires a two-byte cancellation on the decoder stream.
    let minimum = Output::queued_capacity(header.len()) + Output::queued_capacity(2);
    for budget in [minimum - 1, minimum] {
        let mut s = Session::new(
            HttpConfig {
                max_buffer_bytes: budget,
                ..Default::default()
            },
            Echo,
        );
        let mut ch = s.open_id(64, &[], true);
        ch.tick(&mut s, 0).unwrap();
        if budget < minimum {
            assert!(ch.stream.reset && ch.tx.data.is_empty() && s.logs.is_empty());
            // The transport owns cancellation on reset.
            Http3::abandon_bidi(&mut s.control, 64);
        } else {
            assert!(!ch.stream.reset && ch.tx.finish);
            assert_eq!(s.logs[0].status, 400);
            assert!(
                Output::queued_capacity(ch.tx.data.len()) + Http3::session_buffered(&s.control)
                    <= budget
            );
        }
        assert_eq!(Http3::take_uni(&mut s.control, 11), [0x7f, 1]);
    }
}

#[test]
fn blocked_head_retains_its_deadline_and_cancels_on_timeout() {
    let mut s = Session::new(
        HttpConfig {
            header_timeout_ms: 10,
            http3_qpack_blocked_streams: 1,
            ..Default::default()
        },
        Echo,
    );
    let mut ch = s.open(REQUEST_DYNAMIC, false);
    ch.append(&frame::data(b"queued"), true);
    ch.tick(&mut s, 0).unwrap();
    assert_eq!(ch.rx, frame::data(b"queued"));
    ch.reply(&mut s, 10, 408);
    assert_eq!(Http3::take_uni(&mut s.control, 11), [0x40]);
    feed_uni(&mut s, INSERT_AUTHORITY);
    assert_eq!(Http3::take_uni(&mut s.control, 11), [1]);
}

#[test]
fn only_ready_waiters_wake_after_a_complete_instruction() {
    #[derive(Default)]
    struct Count(AtomicUsize);
    impl std::task::Wake for Count {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
    let wake = Arc::<Count>::default();
    let waker = Waker::from(wake.clone());
    let mut s = with_blocking(3);
    let mut streams = [0, 4, 8].map(frame::RequestStream::new);
    for (i, stream) in streams.iter_mut().enumerate() {
        let mut wire = REQUEST_DYNAMIC.to_vec();
        if i == 1 {
            wire[2] = 3; // Needs a second insert.
        }
        assert_eq!(
            stream.next_at(
                &mut wire.as_slice(),
                &s.app.config,
                None,
                &mut s.control,
                s.start,
                &waker
            ),
            Ok(None)
        );
    }
    Http3::abandon_bidi(&mut s.control, 8);
    let mut encoder = frame::UniStream::default();
    let mut feed = |b: &[u8]| {
        s.app
            .receive_uni_at(&mut s.control, &mut encoder, b, false, s.start)
            .unwrap()
    };
    let (last, prefix) = INSERT_AUTHORITY.split_last().unwrap();
    feed(prefix);
    assert_eq!(wake.0.load(Ordering::Relaxed), 0);
    feed(&[*last]);
    assert_eq!(wake.0.load(Ordering::Relaxed), 1);
    feed(&[0, 0]); // Duplicate twice in one receive batch.
    assert_eq!(wake.0.load(Ordering::Relaxed), 2);
    assert_eq!(Http3::take_uni(&mut s.control, 11), [0x48, 1, 2]);
}
