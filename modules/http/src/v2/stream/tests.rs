use super::*;
use crate::StreamResponse;
use crate::types::AccessFields;
use crate::{Admission, Connector, ExchangeContext, Handler, Response, RouteConfig, TimerService};
use crate::{ExchangePoll, Reply};
use std::io::{ErrorKind, Read};
use std::sync::{Arc, atomic::AtomicBool};
use std::task::Waker;

fn with_stream(
    handler: &dyn Handler,
    end: bool,
    budget: usize,
    check: impl FnOnce(&mut Stream, &mut Turn<'_>, &Lease),
) {
    let config = HttpConfig {
        version: "v2".into(),
        access_log: true,
        ..Default::default()
    };
    let connection = Admission::new(budget)
        .acquire("127.0.0.1:1".parse().unwrap(), &config)
        .unwrap();
    let mut turn = Turn {
        now: Instant::now(),
        rate_now: Instant::now(),
        coalesce: false,
        write_blocked: false,
        config: &config,
        handler,
        worker: &ExchangeContext::new(Connector::new(), TimerService::new(), &config),
        tls: &None,
        fields: AccessFields::ALL,
        logs: &mut vec![],
        waker: Waker::noop(),
    };
    let fields = [
        (":method", "GET"),
        (":scheme", "http"),
        (":authority", "a"),
        (":path", "/"),
    ]
    .map(|(name, value)| (name.as_bytes().into(), value.as_bytes().to_vec()));
    let mut stream = Stream::new(
        1,
        message::request(fields.into(), false, &config, false),
        end,
        turn.now,
        0,
        connection.for_stream().unwrap(),
        &turn,
    )
    .unwrap();
    check(&mut stream, &mut turn, &connection);
}

struct Buffered(Arc<[u8]>);
impl Handler for Buffered {
    fn handle(&self, _: &HttpContext) -> Response {
        Response {
            status: 200,
            headers: vec![],
            body: self.0.clone(),
        }
    }
}

#[test]
fn only_configured_inline_responses_share_the_body_budget() {
    let dynamic = Buffered(vec![1; CHUNK].into());
    with_stream(&dynamic, true, 2 * CHUNK, |stream, turn, conn| {
        stream.advance(turn, &mut vec![], &mut 0, &mut Default::default());
        assert_eq!(turn.logs[0].status, 200);
        assert_eq!(conn.buffer_limit(), 0);
    });
    let inline = RouteConfig {
        body: "x".repeat(CHUNK),
        ..Default::default()
    }
    .build_handler()
    .unwrap();
    for (handler, status) in [(&dynamic as &dyn Handler, 503), (inline.as_ref(), 200)] {
        with_stream(handler, true, CHUNK, |stream, turn, _| {
            stream.advance(turn, &mut vec![], &mut 0, &mut Default::default());
            assert_eq!(turn.logs[0].status, status);
        });
    }
}

#[test]
fn rejected_head_keeps_its_original_id_when_header_storage_is_released() {
    #[derive(Default)]
    struct Trace(std::sync::OnceLock<String>);
    impl Handler for Trace {
        fn validate_head(&self, ctx: &HttpContext) -> Result<(), u16> {
            self.0.set(ctx.request_id.clone()).unwrap();
            Ok(())
        }
    }
    for budget in [0, request_id::ID_BYTES - 1, request_id::ID_BYTES] {
        let trace = Trace::default();
        with_stream(&trace, false, budget, |stream, turn, connection| {
            // The rejection can wait behind other streams even if the lease
            // cannot cover a single heap-allocated request ID.
            assert_eq!(connection.buffer_limit(), budget);
            let mut wire = vec![];
            assert!(matches!(
                stream.advance(turn, &mut wire, &mut 0, &mut Default::default()),
                Outcome::Finished
            ));
            let log = &turn.logs[0];
            assert_eq!(log.status, 503);
            assert!(log.uri.is_none());
            assert_eq!(&log.request_id, trace.0.get().unwrap());
            let frame = frame::parse(&wire).unwrap().unwrap();
            let fields = hpack::Decoder::default()
                .decode(frame.payload, 1024)
                .unwrap()
                .unwrap();
            assert!(fields.contains(&(b":status".into(), b"503".to_vec())));
            assert!(fields.contains(&(b"x-request-id".into(), log.request_id.as_bytes().to_vec())));
        });
    }
}

#[test]
fn upload_budget_failure_preserves_only_previously_queued_bytes() {
    with_stream(
        &Buffered(Arc::default()),
        false,
        CHUNK,
        |stream, turn, conn| {
            let before = conn.buffer_limit();
            stream.data(&[1; 1024], false, turn).unwrap();
            assert!(conn.buffer_limit() <= before - 1024);
            stream.data(&[2; CHUNK], false, turn).unwrap();
            assert_eq!(stream.queued(), 1024);
            stream.advance(turn, &mut vec![], &mut 0, &mut Default::default());
            assert_eq!(turn.logs[0].status, 503);
        },
    );
}

#[test]
fn a_waiting_fixed_reader_can_disarm_after_the_window_closes() {
    struct Reader(bool);
    impl Read for Reader {
        fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
            if !std::mem::replace(&mut self.0, true) {
                return Err(ErrorKind::WouldBlock.into());
            }
            out.fill(7);
            Ok(out.len())
        }
    }
    with_stream(&Buffered(Arc::default()), true, CHUNK, |stream, turn, _| {
        let mut output = vec![];
        stream.phase = Phase::Response(Outgoing {
            upload: None,
            upload_runnable: false,
            body: Body::Reader(Box::new(Reader(false))),
            remaining: Some(CHUNK as u64),
            pending: vec![],
            offset: 0,
            source: Source {
                asynchronous: true,
                ..Default::default()
            },
            started: turn.now,
            last_progress: turn.now,
            sent: 0,
        });
        stream.window = CHUNK as i64;
        assert!(stream.wants_window());
        assert!(matches!(
            stream.advance(turn, &mut output, &mut 1, &mut Default::default()),
            Outcome::Pending
        ));
        assert!(!stream.wants_window());
        // A file reader uses the ordinary idle limit. A slow read should
        // not use up the downstream rate window or inherit proxy settings.
        let mut cfg = turn.config.clone();
        cfg.proxy_response_timeout_ms = Some(100);
        assert_eq!(
            stream.timeout_deadline(&cfg),
            turn.now + Duration::from_secs(15)
        );
        turn.now += Duration::from_secs(3);
        assert!(matches!(
            stream.advance(turn, &mut output, &mut 0, &mut Default::default()),
            Outcome::Pending
        ));
        assert_eq!(
            stream.timeout_deadline(&cfg),
            turn.now + Duration::from_secs(2)
        );
        let Phase::Response(body) = &stream.phase else {
            unreachable!()
        };
        assert_eq!(body.pending.len(), CHUNK);
        assert!(stream.wants_window());
        assert!(output.is_empty());
        assert!(matches!(
            stream.advance(
                turn,
                &mut output,
                &mut (CHUNK as i64),
                &mut Default::default()
            ),
            Outcome::Finished
        ));
        assert_eq!(frame::parse(&output).unwrap().unwrap().payload, &[7; CHUNK]);
    });
}

#[test]
fn trailers_held_past_a_read_must_fit_the_lease_even_when_data_was_sent() {
    struct LastByte(crate::ResponseTrailers);
    impl Read for LastByte {
        fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
            self.0.set(vec![crate::Header {
                name: "x-meta".into(),
                value: "x".repeat(CHUNK),
            }]);
            out[0] = 42;
            Ok(1)
        }
    }

    for (credit, remaining) in [(0, Some(1)), (1, None)] {
        with_stream(&Buffered(Arc::default()), true, CHUNK, |stream, turn, _| {
            let trailers = crate::ResponseTrailers::default();
            let mut source = Source {
                trailers: Some(trailers.clone()),
                asynchronous: true,
                ..Default::default()
            };
            // A fixed-length reader may lose credit before the last byte. An
            // encoder can publish the same trailers while it still has encoded
            // bytes to send, with EOF deferred to the next read.
            stream.window = credit;
            let mut window = credit;
            source.progress.wait_for_source(turn.now);
            stream.phase = Phase::Response(Outgoing {
                upload: None,
                upload_runnable: false,
                body: Body::Reader(Box::new(LastByte(trailers))),
                remaining,
                pending: vec![],
                offset: 0,
                source,
                started: turn.now,
                last_progress: turn.now,
                sent: 0,
            });
            let mut out = Vec::new();
            assert!(matches!(
                stream.advance(turn, &mut out, &mut window, &mut Default::default()),
                Outcome::Reset(frame::ENHANCE_YOUR_CALM)
            ));
            assert_eq!(out.is_empty(), credit == 0);
        });
    }
}

#[test]
fn changing_window_sizes_cannot_grow_the_send_buffer_past_one_block() {
    let app = Buffered(vec![0; 3 * CHUNK].into());
    with_stream(&app, true, 4 * CHUNK, |stream, turn, _| {
        stream.advance(turn, &mut vec![], &mut 0, &mut Default::default());
        for grant in [5000, CHUNK] {
            let mut wire = vec![];
            stream.window = grant as i64;
            stream.advance(
                turn,
                &mut wire,
                &mut (CHUNK as i64),
                &mut Default::default(),
            );
            assert_eq!(frame::parse(&wire).unwrap().unwrap().payload.len(), grant);
            let Phase::Response(body) = &stream.phase else {
                unreachable!()
            };
            assert!(body.pending.capacity() <= CHUNK);
            assert_eq!(body.offset, body.pending.len());
        }
    });
}

#[test]
fn a_scheduled_wake_is_not_an_upload_timeout() {
    with_stream(
        &Buffered(Arc::default()),
        false,
        CHUNK,
        |stream, turn, _| {
            let timeout = stream.timeout_deadline(turn.config);
            let Phase::Request(input) = &mut stream.phase else {
                unreachable!()
            };
            input.wake_at = Some(turn.now);
            assert_eq!(stream.wake_before(timeout), Some(turn.now));
            assert_eq!(stream.timeout_deadline(turn.config), timeout);
            assert!(timeout > turn.now);
        },
    );
}

#[test]
fn late_timer_does_not_blame_the_source_when_the_write_deadline_expired_first() {
    let app = Buffered(Arc::from(&b"x"[..]));
    with_stream(&app, true, 2 * CHUNK, |stream, turn, _| {
        let mut wire = vec![];
        stream.window = 1;
        assert!(matches!(
            stream.advance(turn, &mut wire, &mut 1, &mut Default::default()),
            Outcome::Progress
        ));
        let Phase::Response(body) = &mut stream.phase else {
            unreachable!()
        };
        let timed_out = Arc::new(AtomicBool::new(false));
        body.source.timeout = Some(timed_out.clone());
        // The reader starts waiting one second before the absolute deadline.
        // By the time the worker wakes both the write and gap timers are due.
        let absolute = turn.now + Duration::from_millis(turn.config.write_timeout_ms);
        body.source
            .progress
            .wait_for_source(absolute - Duration::from_secs(1));
        turn.now = absolute + Duration::from_millis(turn.config.idle_timeout_ms);
        assert!(matches!(
            stream.advance(turn, &mut wire, &mut 1, &mut Default::default()),
            Outcome::Reset(frame::CANCEL)
        ));
        assert!(!timed_out.load(Ordering::Acquire));
    });
}

#[test]
fn downstream_backpressure_does_not_report_an_upstream_timeout() {
    #[derive(Clone)]
    struct Origin {
        reading_body: bool,
        timed_out: Arc<AtomicBool>,
    }
    impl Handler for Origin {
        fn respond(&self, _: &HttpContext) -> Reply {
            Reply::Pending(Box::new(self.clone()))
        }
    }
    impl Read for Origin {
        fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
            Err(ErrorKind::WouldBlock.into())
        }
    }
    impl crate::Exchange for Origin {
        fn uses_proxy_timeouts(&self) -> bool {
            true
        }
        fn chunk(&mut self, _: &[u8]) -> Result<(), u16> {
            unreachable!()
        }
        fn buffered_bytes(&self) -> usize {
            0
        }
        fn upstream_timeout(&mut self) {
            self.timed_out.store(true, Ordering::Release);
        }
        fn take_body_timeout(&mut self) -> Option<Arc<AtomicBool>> {
            Some(self.timed_out.clone())
        }
        fn poll(&mut self, _: &ExchangeContext, _: &Waker, _: bool) -> Result<ExchangePoll, u16> {
            if !self.reading_body {
                return Ok(ExchangePoll::Wait(None));
            }
            Ok(ExchangePoll::Ready {
                response: StreamResponse::new(200, vec![], Some(1), self.clone()),
                buffered_bytes: 0,
            })
        }
    }

    for (reading_body, lookahead) in [(false, false), (true, false), (true, true)] {
        for blocked in [false, true] {
            let origin = Origin {
                reading_body,
                timed_out: Arc::default(),
            };
            with_stream(&origin, true, CHUNK, |stream, turn, _| {
                let mut wire = vec![];
                stream.window = 1;
                assert!(matches!(
                    stream.advance(turn, &mut wire, &mut 1, &mut Default::default()),
                    Outcome::Progress
                ));
                assert!(stream.is_exchange());
                if reading_body {
                    assert!(matches!(
                        stream.advance(turn, &mut wire, &mut 1, &mut Default::default()),
                        Outcome::Progress
                    ));
                    if lookahead {
                        // Unknown-length responses probe for EOF even when
                        // the last DATA frame used the remaining window.
                        let Phase::Response(body) = &mut stream.phase else {
                            unreachable!()
                        };
                        body.remaining = None;
                        stream.window = 0;
                    }
                }
                assert!(matches!(
                    stream.advance(turn, &mut wire, &mut 1, &mut Default::default()),
                    Outcome::Pending
                ));
                stream.window = 1;
                // Partial DATA after END_STREAM is not upload progress.
                stream.partial_data(1, turn.now + Duration::from_secs(1));
                turn.write_blocked = blocked;
                // The stream is waiting for its origin, even after the
                // downstream minimum-rate grace period has elapsed.
                let mut config = turn.config.clone();
                config.proxy_response_timeout_ms = Some(20_000);
                assert_eq!(
                    stream.timeout_deadline(&config),
                    turn.now + Duration::from_secs(20)
                );
                assert_eq!(
                    stream.timeout_deadline(turn.config),
                    turn.now + Duration::from_secs(15)
                );
                turn.now = stream.timeout_deadline(turn.config);
                let result = stream.advance(turn, &mut wire, &mut 1, &mut Default::default());
                if reading_body {
                    assert!(matches!(result, Outcome::Reset(frame::CANCEL)));
                } else {
                    assert!(matches!(result, Outcome::Finished));
                    assert_eq!(turn.logs[0].status, 504);
                }
                assert_eq!(origin.timed_out.load(Ordering::Acquire), !blocked);
            });
        }
    }
}

#[test]
fn fixed_length_replies_charge_only_their_maximum_read_size() {
    struct Body(Option<u64>);
    impl Handler for Body {
        fn respond(&self, _: &HttpContext) -> Reply {
            StreamResponse::new(200, vec![], self.0, std::io::repeat(1)).into()
        }
    }
    for length in [Some(0), Some(1), Some(8191), Some(8192), Some(8193), None] {
        with_stream(&Body(length), true, CHUNK, |stream, turn, conn| {
            stream.advance(turn, &mut vec![], &mut 0, &mut Default::default());
            assert_eq!(turn.logs[0].status, 200);
            let reserve = length.unwrap_or(CHUNK as u64).min(CHUNK as u64) as usize;
            assert_eq!(conn.buffer_limit(), CHUNK - reserve, "{length:?}");
        });
    }
}

#[test]
fn discarded_data_preserves_length_limits_rate_and_memory() {
    let inline = RouteConfig {
        body: "ok".into(),
        ..Default::default()
    }
    .build_handler()
    .unwrap();
    for extra in [false, true] {
        with_stream(inline.as_ref(), false, CHUNK, |stream, turn, conn| {
            let before = conn.buffer_limit();
            for i in 1..=4 {
                turn.now += Duration::from_millis(1);
                stream.data(&[0; 16384], false, turn).unwrap();
                assert_eq!(stream.queued(), 0);
                assert_eq!(conn.buffer_limit(), before);
                let Phase::Request(input) = &stream.phase else {
                    panic!()
                };
                assert_eq!(input.received, 16384 * i);
                assert_eq!(input.last_progress, turn.now);
                assert_eq!(
                    input.rate_deadline(turn.config),
                    turn.config
                        .read_rate_deadline(input.rate_start, input.received as u64)
                );
            }
            stream
                .data(if extra { &[0] } else { &[] }, true, turn)
                .unwrap();
            stream.advance(turn, &mut vec![], &mut 0, &mut Default::default());
            assert_eq!(turn.logs[0].status, if extra { 413 } else { 200 });
        });
    }
    for length in [1, 3] {
        with_stream(inline.as_ref(), false, CHUNK, |stream, turn, _| {
            let Phase::Request(input) = &mut stream.phase else {
                panic!()
            };
            input.expected = Some(4);
            stream.data(&[1, 2], false, turn).unwrap();
            assert_eq!(
                stream.data(&[3, 4, 5][..length], true, turn),
                Err(frame::PROTOCOL_ERROR)
            );
        });
    }
}

#[test]
fn configured_body_is_sliced_at_window_edges_without_a_staging_allocation() {
    let text = "abCDeF".repeat(2048);
    let config = HttpConfig {
        routes: vec![RouteConfig {
            body: text.clone(),
            ..Default::default()
        }],
        ..Default::default()
    };
    let router = crate::Router::new(&config).unwrap();
    with_stream(&router, true, CHUNK, |stream, turn, _| {
        let mut wire = vec![];
        stream.advance(turn, &mut wire, &mut 0, &mut Default::default());
        let mut cursor = 0;
        for (i, grant) in [1, 0, 8192, 4095].into_iter().enumerate() {
            stream.window = grant as i64;
            wire.clear();
            let outcome = stream.advance(
                turn,
                &mut wire,
                &mut (CHUNK as i64),
                &mut Default::default(),
            );
            if grant == 0 {
                assert!(matches!(outcome, Outcome::Pending));
                assert!(wire.is_empty());
                continue;
            }
            let frame = frame::parse(&wire).unwrap().unwrap();
            assert_eq!(frame.kind, frame::DATA);
            assert_eq!(frame.payload, &text.as_bytes()[cursor..cursor + grant]);
            assert_eq!(frame.flags & frame::END_STREAM != 0, i == 3);
            let Phase::Response(body) = &stream.phase else {
                panic!()
            };
            assert_eq!(body.pending.capacity(), 0);
            cursor += grant;
        }
        assert_eq!(cursor, text.len());
    });
}

#[test]
fn buffered_upload_queues_credit_without_a_second_payload_copy() {
    with_stream(
        &Buffered(Arc::default()),
        false,
        4 * CHUNK,
        |stream, turn, _| {
            stream.data(&[1; CHUNK], false, turn).unwrap();
            stream.data(&[2; 37], true, turn).unwrap();
            assert_eq!(stream.queued(), CHUNK + 37);
            let Phase::Request(input) = &stream.phase else {
                panic!()
            };
            assert_eq!(input.data.capacity(), 0);
            let body = &input.context.as_ref().unwrap().body;
            assert_eq!(body[..CHUNK], [1; CHUNK]);
            assert_eq!(body[CHUNK..], [2; 37]);
            for remaining in [37, 0] {
                stream.advance(turn, &mut vec![], &mut 0, &mut Default::default());
                assert_eq!(stream.queued(), remaining);
            }
            stream.advance(turn, &mut vec![], &mut 0, &mut Default::default());
            assert_eq!(turn.logs[0].status, 200);
        },
    );
}

#[test]
fn a_drained_proxy_accepts_one_frame_directly_and_preserves_upload_backpressure() {
    #[derive(Default)]
    struct Upload {
        pending: Vec<u8>,
        blocked: bool,
        polled: bool,
    }
    impl crate::Exchange for Upload {
        fn chunk(&mut self, bytes: &[u8]) -> Result<(), u16> {
            assert!(self.pending.is_empty(), "multiple batches between polls");
            self.pending.extend_from_slice(bytes);
            Ok(())
        }
        fn buffered_bytes(&self) -> usize {
            self.pending.capacity()
        }
        fn large_http2_uploads(&self) -> bool {
            true
        }
        fn poll(&mut self, _: &ExchangeContext, _: &Waker, _: bool) -> Result<ExchangePoll, u16> {
            assert!(
                !self.polled || !self.pending.is_empty(),
                "idle upload polled"
            );
            self.polled = true;
            if !self.pending.is_empty() && !self.blocked {
                self.blocked = true;
                Ok(ExchangePoll::Wait(None))
            } else {
                self.pending.clear();
                Ok(ExchangePoll::Receive)
            }
        }
    }
    with_stream(
        &Buffered(Arc::default()),
        false,
        6 * CHUNK,
        |stream, turn, conn| {
            let input = stream.phase.input_mut().unwrap();
            input.mode = BodyMode::Exchange(Box::new(Upload::default()));
            input.response_charge = Some(CHUNK);
            let poll = |stream: &mut Stream, turn: &mut Turn<'_>| {
                stream.advance(turn, &mut vec![], &mut 0, &mut Default::default())
            };
            assert!(matches!(poll(stream, turn), Outcome::Pending));
            // A response-only wake has no upload work to flush.
            assert!(matches!(poll(stream, turn), Outcome::Pending));
            let before = conn.buffer_limit();
            stream.data(&[1; frame::MAX_FRAME], false, turn).unwrap();
            let input = stream.phase.input().unwrap();
            assert_eq!(input.data.capacity(), 0);
            assert_eq!(input.mode.exchange_bytes(), frame::MAX_FRAME);
            assert_eq!(before - conn.buffer_limit(), frame::MAX_FRAME);
            assert_eq!(stream.queued(), frame::MAX_FRAME);
            stream.data(b"tail", false, turn).unwrap();
            assert!(matches!(poll(stream, turn), Outcome::Pending));
            assert_eq!(stream.queued(), 4);
            assert!(matches!(poll(stream, turn), Outcome::Progress));
            assert_eq!(stream.queued(), 0);
            assert!(matches!(poll(stream, turn), Outcome::Pending));
            stream.data(&[1; frame::MAX_FRAME], false, turn).unwrap();
            assert_eq!(stream.phase.input().unwrap().data.capacity(), 0);
        },
    );
}
