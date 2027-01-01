//! Exercise the HTTP/3 state machine without sockets or wall-clock sleeps.
//! Streams share connection admission and worker services, as in Flows.

use super::{Http3, frame, qpack, stream::Stream};
use crate::admission::{Admission, Lease};
use crate::router::VirtualHostMatcher;
use crate::types::AccessFields;
use crate::{
    AccessLog, BodyMode, BodySink, Exchange, ExchangeContext, ExchangePoll, Handler, HttpConfig,
    HttpContext, Reply, Response, RouteConfig, Router, StreamResponse, Version,
};
use aeg_maia::net::quic::{self, Application, Input, Output, varint};
use aeg_maia::net::{Connector, TlsHandshakeInfo};
use aeg_maia::timer::TimerService;
use std::io::{self, Cursor};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::Waker;
use std::time::{Duration, Instant};

fn head(path: &[u8], extra: &[(&[u8], &[u8])]) -> Vec<u8> {
    method_head(b"POST", path, extra)
}

fn method_head(method: &[u8], path: &[u8], extra: &[(&[u8], &[u8])]) -> Vec<u8> {
    let mut fields: Vec<(&[u8], &[u8])> = vec![
        (b":method", method),
        (b":scheme", b"https"),
        (b":authority", b"example.test"),
        (b":path", path),
    ];
    fields.extend_from_slice(extra);
    frame::headers(&fields)
}

fn response_fields(wire: &mut &[u8]) -> qpack::Fields {
    assert_eq!(varint(wire), Some(1));
    let size = varint(wire).unwrap() as usize;
    let fields = qpack::decode(&wire[..size], 65536).unwrap();
    *wire = &wire[size..];
    fields
}

struct Session {
    control: frame::Control,
    start: Instant,
    app: Http3,
    lease: Lease,
    tls: Arc<TlsHandshakeInfo>,
    logs: Vec<AccessLog>,
}

impl Session {
    fn new(config: HttpConfig, handler: impl Handler + 'static) -> Self {
        let admission = Admission::new(config.max_buffer_bytes);
        let mut session = Self {
            control: frame::Control::default(),
            start: Instant::now(),
            lease: admission
                .acquire("10.0.0.1:4433".parse().unwrap(), &config)
                .unwrap(),
            app: Http3 {
                handler: Arc::new(
                    VirtualHostMatcher::with_custom(&config, Arc::new(handler)).unwrap(),
                ),
                exchanges: Arc::new(ExchangeContext::new(
                    Connector::new(),
                    TimerService::new(),
                    &config,
                )),
                fields: AccessFields::ALL,
                config: Arc::new(config),
            },
            tls: Arc::new(TlsHandshakeInfo {
                client_cert_sha256: None,
                server_name: Some("example.test".into()),
                negotiated_alpn: Some(b"h3".to_vec()),
                client_hello: None,
                protocol_version: Some(0x0304),
                cipher_suite: Some(0x1301),
                resumed: false,
            }),
            logs: Vec::new(),
        };
        // Most stream tests skip sending the connection's control preface.
        session.control.advertised_connect =
            session.app.handler.websocket_enabled(&session.app.config);
        session
    }

    fn config_mut(&mut self) -> &mut HttpConfig {
        Arc::get_mut(&mut self.app.config).unwrap()
    }

    fn open(&self, bytes: &[u8], fin: bool) -> Channel {
        self.open_id(0, bytes, fin)
    }

    fn open_id(&self, id: u64, bytes: &[u8], fin: bool) -> Channel {
        let mut ch = Channel {
            rx: Vec::new(),
            fin: false,
            tx: Output::default(),
            stream: self.app.open(&self.lease, id, self.start).unwrap(),
        };
        ch.append(bytes, fin);
        ch
    }
}

#[test]
fn enforces_connection_work_limits_across_streams_and_resets() {
    let cfg = HttpConfig {
        max_streams_per_sec: 1,
        max_resets_per_sec: 1,
        max_frames_per_sec: 2,
        max_control_frames_per_sec: 1,
        ..Default::default()
    };
    let mut session = Session::new(cfg, Echo);
    let mut control = frame::Control::default();
    let now = session.start;
    let app = &session.app;
    app.on_stream(&mut control, now).unwrap();
    assert_eq!(app.on_stream(&mut control, now), Err(Http3::OVERLOADED));
    app.on_reset(&mut control, now).unwrap();
    assert_eq!(app.on_reset(&mut control, now), Err(Http3::OVERLOADED));
    app.on_stream(&mut control, now + Duration::from_secs(1))
        .unwrap();
    let mut ch = session.open(&[head(b"/", &[]), vec![0, 0, 0, 0]].concat(), true);
    assert_eq!(ch.tick(&mut session, 0), Err(Http3::OVERLOADED));
}

#[test]
fn control_budget_counts_each_setting_even_across_fragments() {
    let session = Session::new(
        HttpConfig {
            max_control_frames_per_sec: 1,
            ..Default::default()
        },
        Echo,
    );
    let mut control = frame::Control::default();
    let mut stream = frame::UniStream::default();
    let mut feed = |bytes: &[u8]| {
        session
            .app
            .receive_uni_at(&mut control, &mut stream, bytes, false, session.start)
    };
    feed(&[0, 4, 4, 1, 0]).unwrap();
    assert_eq!(feed(&[6, 12]), Err(Http3::OVERLOADED));
}

#[test]
fn ignored_frames_yield_before_consuming_an_unbounded_batch() {
    let mut session = Session::new(HttpConfig::default(), Echo);
    let frames = [[33, 0].repeat(64), head(b"/", &[])].concat();
    let mut ch = session.open(&frames, true);
    ch.tick(&mut session, 0).unwrap();
    assert_eq!(ch.rx.len(), frames.len() - 64);
    assert!(session.logs.is_empty());
    ch.tick(&mut session, 1).unwrap();
    ch.tick(&mut session, 2).unwrap();
    assert_eq!(session.logs[0].status, 200);
}

#[test]
fn control_frames_and_qpack_instructions_are_metered() {
    let cfg = HttpConfig {
        max_control_frames_per_sec: 1,
        ..Default::default()
    };
    let session = Session::new(cfg, Echo);
    let mut control = frame::Control::default();
    let mut stream = frame::UniStream::default();
    let mut feed = |bytes: &[u8]| {
        session
            .app
            .receive_uni_at(&mut control, &mut stream, bytes, false, session.start)
    };
    feed(&[0, 4]).unwrap();
    feed(&[0]).unwrap();
    assert_eq!(feed(&[33, 0]), Err(Http3::OVERLOADED));
    let mut control = frame::Control::default();
    assert_eq!(
        session.app.receive_uni_at(
            &mut control,
            &mut frame::UniStream::default(),
            &[2, 0x20, 0x20],
            false,
            session.start
        ),
        Err(Http3::OVERLOADED)
    );
}

#[test]
fn qpack_budget_spans_fragmented_sections_and_cannot_reset_on_new_stream() {
    let bytes = head(b"/", &[]);
    let mut frame = bytes.as_slice();
    assert_eq!(varint(&mut frame), Some(1));
    let size = varint(&mut frame).unwrap() as u32;
    let cfg = HttpConfig {
        max_qpack_bytes_per_sec: size,
        ..Default::default()
    };
    let mut session = Session::new(cfg, Echo);
    let mut ch = session.open(&bytes[..3], false);
    ch.tick(&mut session, 0).unwrap();
    ch.append(&bytes[3..], true);
    ch.tick(&mut session, 0).unwrap();
    assert_eq!(session.logs[0].status, 200);
    let mut other = session.open(&bytes, true);
    assert_eq!(other.tick(&mut session, 0), Err(Http3::OVERLOADED));
}

struct Channel {
    rx: Vec<u8>,
    fin: bool,
    tx: Output,
    stream: Stream,
}

impl Channel {
    fn append(&mut self, bytes: &[u8], fin: bool) {
        assert!(!self.fin);
        self.rx.extend_from_slice(bytes);
        self.fin = fin;
    }

    fn tick(&mut self, session: &mut Session, elapsed_ms: u64) -> Result<(), u64> {
        self.tick_limited(session, elapsed_ms, usize::MAX)
    }

    fn tick_limited(
        &mut self,
        session: &mut Session,
        elapsed_ms: u64,
        max: usize,
    ) -> Result<(), u64> {
        self.poll_limited(session, elapsed_ms, max, Waker::noop())
            .map(|_| ())
    }

    fn poll_limited(
        &mut self,
        session: &mut Session,
        elapsed_ms: u64,
        max: usize,
        waker: &Waker,
    ) -> Result<quic::Action, u64> {
        let now = session.start + Duration::from_millis(elapsed_ms);
        let mut ctx = quic::Context::new(
            &session.app,
            &session.tls,
            &mut session.logs,
            now,
            waker,
            now + Duration::from_secs(60),
        );
        ctx.allowance = if max == 0 {
            0
        } else {
            max.saturating_add(super::DATA_PREFIX)
                .min(quic::WRITE_QUANTUM)
        };
        if self.fin && self.tx.data.is_empty() {
            ctx.reply_credit = ctx.allowance;
        }
        let mut input = Input::new(&self.rx, self.fin);
        let result = Http3::poll(
            &mut session.control,
            &mut self.stream,
            &mut input,
            &mut self.tx,
            &mut ctx,
        );
        let consumed = self.rx.len() - input.available().len();
        self.rx.drain(..consumed);
        result
    }

    fn drain(&mut self) -> Vec<u8> {
        self.tx.data.drain(..).collect()
    }

    /// Drain the final reply, checking framing and correlation with the access log.
    fn reply(&mut self, session: &mut Session, ms: u64, status: u16) -> Vec<u8> {
        self.reply_with_fields(session, ms, status).1
    }

    fn reply_with_fields(
        &mut self,
        session: &mut Session,
        ms: u64,
        status: u16,
    ) -> (qpack::Fields, Vec<u8>) {
        let mut output = Vec::new();
        for _ in 0..64 {
            self.tick(session, ms).unwrap();
            assert!(!self.stream.reset);
            output.extend(self.drain());
            if self.tx.finish {
                break;
            }
        }
        assert!(self.tx.finish, "response stalled");
        let mut wire = &output[..];
        let fields = response_fields(&mut wire);
        let log = session.logs.last().unwrap();
        assert_eq!(log.status, status);
        assert_eq!(
            fields[0],
            (b":status".into(), status.to_string().into_bytes())
        );
        assert!(fields.contains(&(b"x-request-id".into(), log.request_id.as_bytes().to_vec())));
        let mut body = Vec::new();
        while !wire.is_empty() {
            assert_eq!(varint(&mut wire), Some(0));
            let len = varint(&mut wire).unwrap() as usize;
            assert!((1..=8189).contains(&len));
            body.extend_from_slice(&wire[..len]);
            wire = &wire[len..];
        }
        (fields, body)
    }
}

struct Echo;

impl Handler for Echo {
    fn begin_body(&self, request: &HttpContext) -> Result<BodyMode, u16> {
        assert_eq!(request.version, Version::Http3);
        assert!(request.peer_addr.is_some() && request.client_ip.is_some());
        assert_eq!(
            request.tls.as_ref().unwrap().negotiated_alpn.as_deref(),
            Some(b"h3".as_slice())
        );
        match request.path() {
            "/sink" => Ok(BodyMode::Stream(Box::new(Sink::default()))),
            "/reject" => Err(422),
            _ => Ok(BodyMode::Buffer),
        }
    }

    fn respond(&self, request: &HttpContext) -> Reply {
        match request.path() {
            "/short" => StreamResponse::new(200, vec![], Some(1), io::empty()).into(),
            "/stream" => {
                StreamResponse::new(200, vec![], None, Cursor::new(vec![42; 17_000])).into()
            }
            _ => Response {
                status: 200,
                headers: vec![],
                body: request.body.clone().into(),
            }
            .into(),
        }
    }
}

#[derive(Default)]
struct Sink(Vec<u8>);

impl BodySink for Sink {
    fn chunk(&mut self, bytes: &[u8]) -> Result<(), u16> {
        assert!((1..=8192).contains(&bytes.len()));
        self.0.extend_from_slice(bytes);
        Ok(())
    }

    fn finish(self: Box<Self>, request: &HttpContext) -> Reply {
        assert!(request.body.is_empty());
        assert_eq!(request.header("digest"), None);
        StreamResponse::new(201, vec![], None, Cursor::new(self.0)).into()
    }
}

#[test]
fn interleaved_uploads_keep_their_context_even_when_the_response_is_replaced() {
    struct Trace(Arc<std::sync::Mutex<Vec<String>>>);
    impl Handler for Trace {
        fn validate_head(&self, ctx: &HttpContext) -> Result<(), u16> {
            assert!(ctx.tls.is_none());
            self.0.lock().unwrap().push(ctx.request_id.clone());
            Ok(())
        }

        fn handle(&self, ctx: &HttpContext) -> Response {
            assert!(ctx.tls.is_some());
            assert_eq!(ctx.body, ctx.request_id.as_bytes());
            Response {
                status: 200,
                headers: vec![],
                // The full reply cannot fit alongside its HEADERS frame.
                body: if ctx.path() == "/large" {
                    vec![1; 4096].into()
                } else {
                    ctx.body.clone().into()
                },
            }
        }
    }
    let config = HttpConfig {
        max_buffer_bytes: 4096,
        ..Default::default()
    };
    let ids = Arc::new(std::sync::Mutex::new(Vec::new()));
    let mut session = Session::new(config, Trace(ids.clone()));
    let mut first = session.open_id(0, &head(b"/large", &[]), false);
    let mut second = session.open_id(4, &head(b"/small", &[]), false);
    first.tick(&mut session, 0).unwrap();
    second.tick(&mut session, 1).unwrap();
    let ids = ids.lock().unwrap().clone();
    assert_eq!(ids.len(), 2);
    assert_ne!(ids[0], ids[1]);
    second.append(&frame::data(ids[1].as_bytes()), true);
    assert_eq!(second.reply(&mut session, 2, 200), ids[1].as_bytes());
    first.append(&frame::data(ids[0].as_bytes()), true);
    assert!(first.reply(&mut session, 3, 503).is_empty());
    assert_eq!(session.logs[0].request_id, ids[1]);
    assert_eq!(session.logs[1].request_id, ids[0]);
}

#[test]
fn concurrent_streams_share_one_direct_quota_but_keep_their_own_bodies_and_ids() {
    let config = HttpConfig {
        max_connections_per_ip: 1,
        ..Default::default()
    };
    let mut session = Session::new(config, Echo);
    let head = head(b"/data?secret=1", &[(b"x-forwarded-for", b"192.0.2.5")]);
    let mut first = session.open(&head, false);
    first.append(&frame::data(b"first"), false);
    first.tick(&mut session, 0).unwrap();
    assert!(first.tx.data.is_empty());
    let mut second = session.open(&head, false);
    second.append(&frame::data(b"second"), true);
    assert_eq!(second.reply(&mut session, 1, 200), b"second");
    first.append(&frame::data(b" part"), true);
    assert_eq!(first.reply(&mut session, 2, 200), b"first part");
    assert_eq!(session.logs.len(), 2);
    assert_ne!(session.logs[0].request_id, session.logs[1].request_id);
    for log in &session.logs {
        assert_eq!(log.client_ip, Some(session.lease.peer_addr.ip()));
        assert_eq!(log.uri.as_deref(), Some("/data"));
        assert_eq!(
            log.request_url.as_deref(),
            Some("https://example.test/data")
        );
        assert_eq!(log.tls.as_ref(), Some(&session.tls));
    }
}

#[test]
fn migration_moves_only_the_connection_quota_and_new_streams() {
    let initial = "192.0.2.1:3000".parse().unwrap();
    let rebound = "[::ffff:192.0.2.1]:3010".parse().unwrap();
    let target = "[2001:db8::1]:3020".parse().unwrap();
    let proxy = "10.0.0.1:3030".parse().unwrap();
    let config = HttpConfig {
        max_connections_per_ip: 1,
        trusted_proxies: vec!["10.0.0.1".parse().unwrap()],
        ..Default::default()
    };
    let admission = Admission::new(config.max_buffer_bytes);
    let mut session = Session::new(config, Echo);
    session.lease = admission
        .acquire_quic(initial, &session.app.config)
        .unwrap();
    session.lease.address_validated();
    let request = head(b"/", &[(b"x-forwarded-for", b"192.0.2.9")]);
    let mut old = session.open_id(0, &request, false);
    old.tick(&mut session, 0).unwrap();

    let app = &session.app;
    let lease = &mut session.lease;
    admission.set_fixture_busy(true);
    assert!(app.migrate(lease, rebound));
    assert_eq!(lease.peer_addr, rebound);
    assert!(!app.migrate(lease, target));
    admission.set_fixture_busy(false);
    let occupied = admission.acquire(target, &app.config).unwrap();
    assert!(!app.migrate(lease, target));
    assert!(!app.migrate(lease, proxy));
    assert_eq!(lease.peer_addr, rebound);
    assert!(admission.acquire(initial, &app.config).is_none());
    drop(occupied);
    assert!(app.migrate(lease, target));
    assert!(admission.acquire(initial, &app.config).is_some());
    assert!(admission.acquire(target, &app.config).is_none());
    let mut trusted = admission.acquire_quic(proxy, &app.config).unwrap();
    trusted.address_validated();
    assert!(!app.migrate(&mut trusted, initial));
    assert_eq!(trusted.peer_addr, proxy);

    session
        .open_id(4, &request, true)
        .reply(&mut session, 1, 200);
    old.append(&[], true);
    old.reply(&mut session, 2, 200);
    assert_eq!(session.logs[0].peer_addr, Some(target));
    assert_eq!(session.logs[0].client_ip, Some(target.ip()));
    assert_eq!(session.logs[1].peer_addr, Some(initial));
    assert_eq!(session.logs[1].client_ip, Some(initial.ip()));
    drop(session.lease);
    assert!(admission.acquire(target, &session.app.config).is_some());
}

#[test]
fn proxy_quota_follows_the_forwarded_client_until_each_stream_is_retired() {
    let config = HttpConfig {
        max_connections_per_ip: 1,
        trusted_proxies: vec!["10.0.0.1".parse().unwrap()],
        ..Default::default()
    };
    let mut session = Session::new(config, Echo);
    let request = |ip: &[u8]| head(b"/", &[(b"x-forwarded-for", ip)]);
    let client = request(b"192.0.2.5, 10.0.0.1");
    let mut first = session.open(&client, false);
    first.tick(&mut session, 0).unwrap();
    session.open(&client, true).reply(&mut session, 1, 503);
    assert_eq!(
        session.logs[0].client_ip,
        Some("192.0.2.5".parse().unwrap())
    );
    session
        .open(&request(b"192.0.2.6"), true)
        .reply(&mut session, 2, 200);
    session
        .open(&request(b"malformed"), true)
        .reply(&mut session, 2, 400);
    first.append(&[], true);
    first.reply(&mut session, 3, 200);
    session.open(&client, true).reply(&mut session, 3, 503);
    drop(first);
    session.open(&client, true).reply(&mut session, 4, 200);
}

#[test]
fn streaming_upload_gets_one_continue_and_commits_only_after_valid_trailers_and_fin() {
    let mut session = Session::new(Default::default(), Echo);
    let post = head(
        b"/sink",
        &[(b"expect", b"100-continue"), (b"trailer", b"digest")],
    );
    let mut upload = session.open(&post, false);
    upload.tick(&mut session, 0).unwrap();
    assert_eq!(frame::continue_response(), upload.drain());
    upload.append(&frame::data(&[7; 17_000]), false);
    upload.tick(&mut session, 1).unwrap();
    upload.append(&frame::headers(&[(b"digest", b"ok")]), false);
    upload.tick(&mut session, 2).unwrap();
    assert!(upload.tx.data.is_empty() && session.logs.is_empty());
    upload.append(&[], true);
    assert_eq!(upload.reply(&mut session, 3, 201), vec![7; 17_000]);
    assert_eq!(session.logs.len(), 1);
    let mut invalid = session.open(&post, false);
    invalid.tick(&mut session, 0).unwrap();
    assert_eq!(frame::continue_response(), invalid.drain());
    invalid.append(&frame::data(b"x"), false);
    invalid.append(&frame::headers(&[(b"host", b"other")]), true);
    assert!(invalid.reply(&mut session, 1, 400).is_empty());
}

#[test]
fn invalid_heads_and_handler_rejections_never_send_continue() {
    let config = HttpConfig {
        max_body_bytes: 4,
        ..Default::default()
    };
    let mut session = Session::new(config, Echo);
    for (path, length, status) in [("/reject", "1", 422), ("/%2f", "2", 400), ("/", "5", 413)] {
        let wire = head(
            path.as_bytes(),
            &[
                (b"expect", b"100-continue"),
                (b"content-length", length.as_bytes()),
            ],
        );
        assert!(
            session
                .open(&wire, false)
                .reply(&mut session, 0, status)
                .is_empty()
        );
    }
}

#[test]
fn incomplete_uploads_charge_shared_capacity_until_cancelled() {
    let config = HttpConfig {
        max_buffer_bytes: 6000,
        ..Default::default()
    };
    let mut session = Session::new(config, Echo);
    let wire = [head(b"/", &[]), frame::data(&[1; 4096])].concat();
    let mut waiting = session.open(&wire, false);
    waiting.tick(&mut session, 0).unwrap();
    assert!(waiting.tx.data.is_empty() && session.lease.buffer_limit() < 2000);
    session.open(&wire, true).reply(&mut session, 0, 503);
    drop(waiting);
    assert_eq!(session.lease.buffer_limit(), 6000);
    assert_eq!(
        session.open(&wire, true).reply(&mut session, 1, 200),
        vec![1; 4096]
    );
}

#[cfg(all(any(target_os = "linux", windows), target_has_atomic = "64"))]
#[test]
fn inline_get_with_fin_needs_no_head_reservation_under_contention() {
    use aeg_maia::memory::SharedMemory;
    use std::hash::RandomState;

    const REGION: &str = "http::admission";
    let config = HttpConfig {
        max_connections: 2,
        routes: vec![RouteConfig {
            body: "ok".into(),
            ..Default::default()
        }],
        ..Default::default()
    };
    let bytes = 4 * 128;
    let mut spec = crate::admission::region(&config, bytes).unwrap();
    spec.name = REGION.into();
    let memory = Arc::new(SharedMemory::create_with_regions(4096 + bytes, &[spec]).unwrap());
    let admission = Admission::shared(
        memory.clone(),
        &config,
        crate::admission::capacity(bytes),
        RandomState::new(),
        0,
        1,
    )
    .unwrap();
    let router = Router::new(&config).unwrap();
    let mut session = Session::new(config, router);
    session.lease = admission
        .acquire_quic(session.lease.peer_addr, &session.app.config)
        .unwrap();
    session.lease.address_validated();
    let get = method_head(b"GET", b"/", &[]);
    // Acquire the stream slots before contending with the head reservations.
    let mut complete = session.open_id(0, &get, true);
    let mut waiting = session.open_id(4, &get, false);
    let guard = memory.try_region(REGION).unwrap().unwrap();
    assert!(
        session
            .app
            .try_open(&session.lease, 8, session.start)
            .is_pending()
    );
    assert_eq!(complete.reply(&mut session, 0, 200), b"ok");
    assert_eq!(session.logs.len(), 1);
    // A late FIN would leave the head alive across polls. Without a
    // reservation the stream must fail before keeping that state.
    assert!(waiting.reply(&mut session, 0, 503).is_empty());
    drop(guard);
    let counts = admission.flush(Arc::default()).unwrap().unwrap();
    assert_eq!(
        (
            counts.busy,
            counts.buffer,
            counts.h3_deferred,
            counts.h2_deferred
        ),
        (1, 0, 1, 0)
    );
    // The slots are still held. Actual exhaustion is final.
    assert!(matches!(
        session.app.try_open(&session.lease, 8, session.start),
        std::task::Poll::Ready(None)
    ));
    drop(complete);
    assert!(matches!(
        session.app.try_open(&session.lease, 8, session.start),
        std::task::Poll::Ready(Some(_))
    ));
    assert_eq!(
        session.lease.buffer_limit(),
        session.app.config.max_buffer_bytes
    );
}

struct Buffered(Arc<[u8]>);

impl Handler for Buffered {
    fn validate_head(&self, _: &HttpContext) -> Result<(), u16> {
        // This handler rejects uploads. A bodyless GET or HEAD is allowed.
        Err(422)
    }

    fn handle(&self, _: &HttpContext) -> Response {
        Response {
            status: 200,
            headers: vec![],
            // A clone outside the transport doesn't make this a static route.
            body: self.0.clone(),
        }
    }
}

#[test]
fn buffered_replies_hold_capacity_until_the_last_read_or_cancellation() {
    let config = HttpConfig {
        max_buffer_bytes: 6000,
        ..Default::default()
    };
    let mut session = Session::new(config, Buffered(vec![5; 4096].into()));
    let get = method_head(b"GET", b"/", &[]);
    let mut first = session.open(&get, true);
    first.tick(&mut session, 0).unwrap();
    first.drain();
    assert_eq!(session.lease.buffer_limit(), 1904);
    assert!(
        session
            .open(&get, true)
            .reply(&mut session, 0, 503)
            .is_empty()
    );
    assert_eq!(session.lease.buffer_limit(), 1904);
    first.tick_limited(&mut session, 1, 2048).unwrap();
    assert_eq!(first.drain(), frame::data(&[5; 2048]));
    assert_eq!(session.lease.buffer_limit(), 1904);
    first.tick(&mut session, 2).unwrap();
    assert!(first.tx.finish);
    assert_eq!(session.lease.buffer_limit(), 6000);
    let mut cancelled = session.open(&get, true);
    cancelled.tick(&mut session, 3).unwrap();
    assert_eq!(session.lease.buffer_limit(), 1904);
    drop(cancelled);
    assert_eq!(session.lease.buffer_limit(), 6000);
}

#[test]
fn buffered_reply_must_fit_its_head_but_head_requests_do_not_retain_the_body() {
    let config = HttpConfig {
        max_buffer_bytes: 4096,
        header_timeout_ms: 100,
        body_timeout_ms: 2,
        min_write_grace_ms: 5,
        ..Default::default()
    };
    let mut session = Session::new(config, Buffered(vec![9; 4096].into()));
    let mut get = session.open(&method_head(b"GET", b"/", &[]), true);
    assert!(get.reply(&mut session, 0, 503).is_empty());
    let head_only = method_head(b"HEAD", b"/", &[(b"expect", b"100-continue")]);
    let mut request = session.open(&head_only, true);
    request.tick(&mut session, 4).unwrap();
    let output = request.drain();
    let mut wire = &output[..];
    let headers = response_fields(&mut wire);
    assert_eq!(headers[0].1, b"200");
    assert!(headers.contains(&(b"content-length".into(), b"4096".to_vec())));
    assert!(wire.is_empty() && request.tx.finish && !request.stream.sending());
    assert_eq!(session.lease.buffer_limit(), 4096);
    request.tick(&mut session, 10).unwrap();
    assert!(
        !request.stream.reset,
        "only the FIN acknowledgment is pending"
    );
    session
        .open(&head(b"/", &[]), false)
        .reply(&mut session, 0, 422);
    session
        .open(&method_head(b"GET", b"/%2f", &[]), true)
        .reply(&mut session, 0, 400);
}

#[test]
fn retained_body_must_leave_room_for_stream_framing_and_one_data_fragment() {
    let (header, _) = super::headers::response(
        200,
        vec![],
        crate::fields::ResponseMode::Http {
            declaration: None,
            length: Some(4096),
            head_only: false,
        },
        "a".repeat(32).as_str().into(),
        u64::MAX,
        frame::headers,
    )
    .unwrap();
    let head_bytes = Output::queued_capacity(header.len());
    let minimum = 4096 + head_bytes + Output::queued_capacity(4);
    for (budget, status) in [
        (4096 + header.len(), 503),
        (minimum - 1, 503),
        (minimum, 200),
    ] {
        let config = HttpConfig {
            max_buffer_bytes: budget,
            ..Default::default()
        };
        let mut session = Session::new(config, Buffered(vec![5; 4096].into()));
        let mut get = session.open(&method_head(b"GET", b"/", &[]), true);
        get.tick(&mut session, 0).unwrap();
        assert_eq!(session.logs[0].status, status);
        assert_eq!(get.stream.sending(), status == 200);
        assert!(!get.stream.reset);
    }
}

#[cfg(any(unix, windows))]
#[test]
fn static_range_and_not_modified_share_the_file_validator() {
    use crate::static_files::tests::{Fixture, Signal};

    let files = Fixture::new();
    std::fs::write(files.root().join("index.html"), b"0123456789").unwrap();
    let handler = crate::StaticFileHandler::open(&files.root()).unwrap();
    let mut session = Session::new(HttpConfig::default(), handler);
    let mut get = |id, extra: &[(&[u8], &[u8])]| {
        let (tx, ready) = std::sync::mpsc::channel();
        let waker = Waker::from(Arc::new(Signal(tx)));
        let mut ch = session.open_id(id, &method_head(b"GET", b"/", extra), true);
        let mut bytes = Vec::new();
        while !ch.tx.finish {
            ch.poll_limited(&mut session, 0, usize::MAX, &waker)
                .unwrap();
            assert!(!ch.stream.reset);
            if ch.tx.data.is_empty() && !ch.tx.finish {
                ready.recv_timeout(Duration::from_secs(3)).unwrap();
            }
            bytes.extend(ch.drain());
        }
        bytes
    };

    let partial = get(0, &[(b"range", b"bytes=-3")]);
    let mut wire = partial.as_slice();
    let fields = response_fields(&mut wire);
    assert_eq!(fields[0].1, b"206");
    assert!(fields.contains(&(b"content-range".into(), b"bytes 7-9/10".to_vec())));
    assert!(fields.contains(&(b"content-length".into(), b"3".to_vec())));
    assert_eq!(wire, frame::data(b"789"));
    let etag = fields
        .iter()
        .find(|(name, _)| name.as_ref() == b"etag")
        .unwrap();
    let modified = fields
        .iter()
        .find(|(name, _)| name.as_ref() == b"last-modified")
        .unwrap();
    let conditional = get(4, &[(b"if-modified-since", &modified.1)]);
    let mut wire = conditional.as_slice();
    let fields = response_fields(&mut wire);
    assert_eq!(fields[0].1, b"304");
    assert!(fields.contains(etag));
    assert!(wire.is_empty(), "304 carried a DATA frame");
}

#[test]
fn cached_get_keeps_the_body_and_uses_a_fresh_request_id() {
    let config = HttpConfig {
        routes: vec![RouteConfig {
            cache: Some(Default::default()),
            body: "ok".into(),
            ..Default::default()
        }],
        ..Default::default()
    };
    let router = Router::new(&config).unwrap();
    let mut session = Session::new(config, router);
    let get = method_head(b"GET", b"/", &[]);
    for id in [0, 4] {
        let mut ch = session.open_id(id, &get, true);
        ch.tick_limited(&mut session, id, 0).unwrap();
        let fields = response_fields(&mut &ch.drain()[..]);
        let log = session.logs.last().unwrap();
        assert_eq!(log.status, 200);
        assert_eq!(
            fields.iter().any(|(name, _)| name.as_ref() == b"age"),
            id == 4
        );
        assert!(fields.contains(&(b"x-request-id".into(), log.request_id.as_bytes().to_vec())));
        ch.tick(&mut session, id + 1).unwrap();
        assert_eq!(ch.drain(), frame::data(b"ok"));
        assert!(ch.tx.finish);
    }
    assert_ne!(session.logs[0].request_id, session.logs[1].request_id);
}

#[test]
fn shared_inline_replies_respect_each_read_allowance_without_per_stream_body_charges() {
    let config = HttpConfig {
        max_buffer_bytes: 10000,
        write_timeout_ms: 10,
        routes: vec![RouteConfig {
            body: "x".repeat(16384),
            headers: [("X-Route".into(), "inline".into())].into(),
            ..Default::default()
        }],
        ..Default::default()
    };
    let router = Router::new(&config).unwrap();
    let mut session = Session::new(config, router);
    let get = method_head(b"GET", b"/", &[]);
    let mut a = session.open(&get, true);
    let mut b = session.open(&get, true);
    for stream in [&mut a, &mut b] {
        stream.tick_limited(&mut session, 0, 0).unwrap();
        let head = stream.drain();
        let fields = response_fields(&mut &head[..]);
        assert!(fields.contains(&(b"x-route".into(), b"inline".to_vec())));
        assert!(fields.contains(&(b"content-length".into(), b"16384".to_vec())));
        stream.tick_limited(&mut session, 1, 0).unwrap();
        assert!(stream.tx.data.is_empty() && stream.stream.sending());
    }
    assert_eq!(session.lease.buffer_limit(), 10000);
    a.tick_limited(&mut session, 2, 17).unwrap();
    assert_eq!(a.drain(), frame::data(&[b'x'; 17]));
    a.tick(&mut session, 3).unwrap();
    assert_eq!(a.drain().len(), 8192);
    b.tick_limited(&mut session, 10, 0).unwrap();
    assert!(b.stream.reset && !b.stream.sending());
}

#[test]
fn header_and_upload_deadlines_are_absolute_and_failure_is_local_to_one_request() {
    let config = HttpConfig {
        header_timeout_ms: 10,
        body_timeout_ms: 20,
        ..Default::default()
    };
    let mut session = Session::new(config, Echo);
    let header = head(b"/", &[]);
    let mut partial = session.open(&header[..4], false);
    partial.tick(&mut session, 9).unwrap();
    assert!(partial.tx.data.is_empty());
    partial.reply(&mut session, 10, 408);
    let mut body = session.open(&header, false);
    body.tick(&mut session, 9).unwrap();
    body.append(&frame::data(b"x"), false);
    body.tick(&mut session, 19).unwrap();
    assert!(body.tx.data.is_empty());
    body.reply(&mut session, 20, 408);
    session.open(&header, true).reply(&mut session, 1, 200);
}

#[test]
fn blocked_writes_and_short_readers_reset_only_the_failed_stream() {
    let config = HttpConfig {
        write_timeout_ms: 50,
        ..Default::default()
    };
    let mut session = Session::new(config, Echo);
    let mut blocked = session.open(&head(b"/stream", &[]), true);
    blocked.tick(&mut session, 0).unwrap();
    assert!(!blocked.drain().is_empty());
    blocked.tick_limited(&mut session, 49, 0).unwrap();
    assert!(blocked.tx.data.is_empty() && !blocked.stream.reset);
    blocked.tick_limited(&mut session, 50, 0).unwrap();
    assert!(blocked.stream.reset);
    let mut short = session.open(&head(b"/short", &[]), true);
    short.tick(&mut session, 0).unwrap();
    short.drain();
    short.tick(&mut session, 1).unwrap();
    assert!(short.stream.reset && !short.tx.finish);
    assert_eq!(
        session
            .open(&head(b"/stream", &[]), true)
            .reply(&mut session, 2, 200),
        vec![42; 17_000]
    );
}

#[derive(Clone, Default)]
struct Origin {
    proxy: bool,
    fixed: bool,
    blocked: Arc<AtomicBool>,
    yielding: bool,
    ready: Arc<AtomicBool>,
    received: Arc<AtomicUsize>,
    timed_out: Arc<AtomicBool>,
}

impl Handler for Origin {
    fn begin_body(&self, _: &HttpContext) -> Result<BodyMode, u16> {
        Ok(BodyMode::Exchange(Box::new(self.clone())))
    }

    fn respond(&self, _: &HttpContext) -> Reply {
        Reply::Pending(Box::new(self.clone()))
    }
}

impl Exchange for Origin {
    fn uses_proxy_timeouts(&self) -> bool {
        self.proxy
    }

    fn chunk(&mut self, data: &[u8]) -> Result<(), u16> {
        assert!(!self.blocked.load(Ordering::Acquire));
        self.received.fetch_add(data.len(), Ordering::Relaxed);
        Ok(())
    }

    fn poll(
        &mut self,
        _: &ExchangeContext,
        _: &Waker,
        complete: bool,
    ) -> Result<ExchangePoll, u16> {
        if self.proxy && self.ready.load(Ordering::Acquire) {
            return Ok(ExchangePoll::Ready {
                response: StreamResponse::new(200, vec![], self.fixed.then_some(1), self.clone()),
                buffered_bytes: 0,
            });
        }
        if self.ready.load(Ordering::Acquire) {
            return Ok(ExchangePoll::Ready {
                response: StreamResponse::new(413, vec![], Some(5), Cursor::new(b"early")),
                buffered_bytes: 5,
            });
        }
        if self.yielding {
            return Ok(ExchangePoll::Yield);
        }
        if self.blocked.load(Ordering::Acquire) || complete {
            Ok(ExchangePoll::Wait(None))
        } else {
            Ok(ExchangePoll::Receive)
        }
    }

    fn upstream_timeout(&mut self) {
        self.timed_out.store(true, Ordering::Release);
    }

    fn take_body_timeout(&mut self) -> Option<Arc<AtomicBool>> {
        Some(self.timed_out.clone())
    }

    fn buffered_bytes(&self) -> usize {
        0
    }
}

impl io::Read for Origin {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if self.fixed && !self.blocked.load(Ordering::Acquire) {
            assert_eq!(out.len(), 1);
            assert_eq!(self.received.fetch_add(1, Ordering::Relaxed), 0);
            out[0] = b'x';
            return Ok(1);
        }
        Err(io::ErrorKind::WouldBlock.into())
    }
}

#[test]
fn get_with_fin_charges_a_pending_response_without_replaying_the_handler() {
    struct Pending(Origin, Arc<AtomicUsize>);
    impl Handler for Pending {
        fn respond(&self, _: &HttpContext) -> Reply {
            self.1.fetch_add(1, Ordering::Relaxed);
            Reply::Pending(Box::new(self.0.clone()))
        }
    }

    let origin = Origin::default();
    let calls = Arc::new(AtomicUsize::new(0));
    let mut session = Session::new(Default::default(), Pending(origin.clone(), calls.clone()));
    let budget = session.lease.buffer_limit();
    let mut get = session.open(&method_head(b"GET", b"/", &[]), true);
    get.tick(&mut session, 0).unwrap();
    let free = session.lease.buffer_limit();
    assert!(free < budget && get.tx.data.is_empty());
    get.tick(&mut session, 1).unwrap();
    assert_eq!(session.lease.buffer_limit(), free);
    origin.ready.store(true, Ordering::Release);
    assert_eq!(get.reply(&mut session, 2, 413), b"early");
    assert_eq!(session.lease.buffer_limit(), budget);
    assert_eq!(calls.load(Ordering::Relaxed), 1);
}

#[test]
fn pending_response_keeps_log_fields_but_releases_the_buffered_upload() {
    struct Buffered(Origin);
    impl Handler for Buffered {
        fn respond(&self, ctx: &HttpContext) -> Reply {
            assert_eq!(ctx.body, [1; 4096]);
            assert_eq!(ctx.header("x").unwrap().len(), 1024);
            Reply::Pending(Box::new(self.0.clone()))
        }
    }

    let origin = Origin::default();
    let mut session = Session::new(Default::default(), Buffered(origin.clone()));
    let request = head(b"/log?query=private", &[(b"x", &[b'a'; 1024])]);
    let mut ch = session.open(&request, false);
    ch.append(&frame::data(&[1; 4096]), false);
    ch.tick(&mut session, 0).unwrap();
    let uploading = session.lease.buffer_limit();
    ch.append(&[], true);
    ch.tick(&mut session, 1).unwrap();
    assert!(ch.tx.data.is_empty());
    assert!(session.lease.buffer_limit() >= uploading + 4096 + 1024);
    origin.ready.store(true, Ordering::Release);
    assert_eq!(ch.reply(&mut session, 2, 413), b"early");
    let log = &session.logs[0];
    assert_eq!(log.method.as_deref(), Some("POST"));
    assert_eq!(log.request_url.as_deref(), Some("https://example.test/log"));
}

#[test]
fn short_reader_grants_receive_initialized_storage_on_every_call() {
    struct Reader;
    impl Handler for Reader {
        fn respond(&self, _: &HttpContext) -> Reply {
            StreamResponse::new(200, vec![], Some(385), Reader).into()
        }
    }
    impl io::Read for Reader {
        fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
            assert!(bytes.iter().all(|b| *b == 0));
            bytes.fill(7);
            Ok(bytes.len())
        }
    }
    let mut session = Session::new(Default::default(), Reader);
    let mut ch = session.open(&head(b"/", &[]), true);
    ch.tick_limited(&mut session, 0, 0).unwrap();
    ch.drain();
    for grant in [1, 127, 128, 129] {
        ch.tick_limited(&mut session, 1, grant).unwrap();
        assert_eq!(ch.drain(), frame::data(&vec![7; grant]));
    }
    assert!(ch.tx.finish);
}

#[test]
fn fixed_reader_wake_at_zero_credit_ends_the_source_wait_and_finishes_once() {
    let origin = Origin {
        proxy: true,
        fixed: true,
        ..Origin::default()
    };
    origin.ready.store(true, Ordering::Release);
    origin.blocked.store(true, Ordering::Release);
    let mut s = Session::new(
        HttpConfig {
            proxy_response_timeout_ms: Some(10),
            write_timeout_ms: 200,
            ..Default::default()
        },
        origin.clone(),
    );
    let mut ch = s.open(&head(b"/", &[]), true);
    ch.tick(&mut s, 0).unwrap();
    ch.drain();
    ch.tick(&mut s, 1).unwrap();
    origin.blocked.store(false, Ordering::Release);
    for ms in [2, 11, 12] {
        ch.tick_limited(&mut s, ms, 0).unwrap();
        assert!(!ch.stream.reset && ch.tx.data.is_empty() && !ch.tx.finish);
    }
    assert_eq!(origin.received.load(Ordering::Acquire), 1);
    ch.tick_limited(&mut s, 13, 1).unwrap();
    assert_eq!(ch.drain(), frame::data(b"x"));
    assert!(ch.tx.finish && !ch.stream.reset && !origin.timed_out.load(Ordering::Acquire));
}

#[test]
fn upload_pins_the_prepared_handler_through_data_and_fin() {
    struct Dispatch;
    impl Handler for Dispatch {
        fn prepare_upload(&self, req: &HttpContext) -> Result<Option<Arc<dyn Handler>>, u16> {
            assert!(req.client_ip.is_none());
            Ok(Some(Arc::new(Echo)))
        }

        fn begin_body(&self, _: &HttpContext) -> Result<BodyMode, u16> {
            Err(409)
        }
    }
    let mut session = Session::new(HttpConfig::default(), Dispatch);
    for fields in [
        vec![],
        vec![(b"content-length".as_slice(), b"3".as_slice())],
    ] {
        crate::router::POLICY_CHECKS.set(0);
        let mut upload = session.open(&head(b"/", &fields), false);
        upload.tick(&mut session, 0).unwrap();
        upload.append(&frame::data(b"abc"), true);
        assert_eq!(upload.reply(&mut session, 1, 200), b"abc");
        assert_eq!(crate::router::POLICY_CHECKS.get(), 1);
    }
}

#[test]
fn complete_buffered_response_shares_the_headers_turn_only_with_credit_and_memory() {
    let request = method_head(b"GET", b"/", &[]);
    for (budget, grant, inline) in [
        (10_000, quic::WRITE_QUANTUM, true),
        (10_000, 4096, false),
        (6000, quic::WRITE_QUANTUM, false),
    ] {
        let config = HttpConfig {
            max_buffer_bytes: budget,
            ..Default::default()
        };
        let mut s = Session::new(config, Buffered(vec![7; 4096].into()));
        let mut ch = s.open(&request, true);
        ch.tick_limited(&mut s, 0, grant - super::DATA_PREFIX)
            .unwrap();
        let bytes = ch.drain();
        let mut wire = bytes.as_slice();
        assert_eq!(response_fields(&mut wire)[0].1, b"200");
        assert_eq!(ch.tx.finish, inline);
        assert_eq!(ch.stream.sending(), !inline);
        if inline {
            assert_eq!(wire, frame::data(&[7; 4096]));
            assert_eq!(s.lease.buffer_limit(), budget);
        } else {
            assert!(wire.is_empty());
            assert_eq!(s.lease.buffer_limit(), budget - 4096);
        }
    }
}

#[test]
fn buffered_reply_credit_never_pulls_a_reader_or_overwrites_continue() {
    struct Reader;
    impl Handler for Reader {
        fn respond(&self, _: &HttpContext) -> Reply {
            StreamResponse::new(200, vec![], Some(4096), Reader).into()
        }
    }
    impl io::Read for Reader {
        fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
            panic!("reader polled during the HEADERS turn");
        }
    }
    let mut s = Session::new(Default::default(), Reader);
    let mut ch = s.open(&method_head(b"GET", b"/", &[]), true);
    ch.tick(&mut s, 0).unwrap();
    let headers = ch.tx.data.clone();
    assert!(!Http3::append_buffered_fin(&mut ch.stream, &mut ch.tx.data, 8192).unwrap());
    assert_eq!(ch.tx.data, headers);
    assert!(Http3::take_buffered_fin(&mut ch.stream, 8192).is_none());
    assert!(ch.stream.sending() && !ch.tx.finish);

    let mut s = Session::new(Default::default(), Echo);
    let mut ch = s.open(&head(b"/", &[(b"expect", b"100-continue")]), false);
    ch.tick(&mut s, 0).unwrap();
    ch.append(&frame::data(&[7; 4096]), true);
    ch.tick(&mut s, 1).unwrap();
    let bytes = ch.drain();
    let mut wire = bytes.as_slice();
    assert_eq!(response_fields(&mut wire)[0].1, b"100");
    assert_eq!(response_fields(&mut wire)[0].1, b"200");
    assert!(wire.is_empty());
    ch.tick(&mut s, 2).unwrap();
    assert_eq!(ch.drain(), frame::data(&[7; 4096]));
    assert!(ch.tx.finish);
}

#[test]
fn small_synchronous_body_shares_the_headers_turn_only_when_it_fits() {
    let mut session = Session::new(HttpConfig::default(), Buffered(b"ok".as_slice().into()));
    let request = method_head(b"GET", b"/", &[]);
    let mut standard = session.open(&request, true);
    standard.tick(&mut session, 0).unwrap();
    assert!(standard.stream.sending());
    let bytes = standard.drain();
    let mut wire = bytes.as_slice();
    assert_eq!(response_fields(&mut wire)[0].1, b"200");
    assert!(wire.is_empty());
    standard.tick(&mut session, 1).unwrap();
    assert_eq!(standard.drain(), frame::data(b"ok"));
    drop(standard);

    session.config_mut().http3_coalesce_small_responses = true;
    let mut fast = session.open(&request, true);
    fast.tick(&mut session, 0).unwrap();
    assert!(fast.tx.finish && !fast.stream.sending());
    let bytes = fast.drain();
    let mut wire = bytes.as_slice();
    assert_eq!(response_fields(&mut wire)[0].1, b"200");
    assert_eq!(wire, frame::data(b"ok"));
    assert_eq!(
        session.lease.buffer_limit(),
        session.app.config.max_buffer_bytes
    );

    let mut limited = session.open(&request, true);
    limited.tick_limited(&mut session, 0, 1).unwrap();
    assert!(!limited.tx.finish && limited.stream.sending());
    let bytes = limited.drain();
    let mut wire = bytes.as_slice();
    assert_eq!(response_fields(&mut wire)[0].1, b"200");
    assert!(wire.is_empty());
    limited.tick_limited(&mut session, 1, 2).unwrap();
    assert_eq!(limited.drain(), frame::data(b"ok"));
    assert!(limited.tx.finish);
}

#[test]
fn proxy_response_timeout_covers_head_and_idle_body_gaps() {
    let config = HttpConfig {
        proxy_response_timeout_ms: Some(100),
        idle_timeout_ms: 300,
        min_write_grace_ms: 5,
        ..Default::default()
    };
    let origin = Origin {
        proxy: true,
        ..Origin::default()
    };
    let mut session = Session::new(config, origin.clone());
    let mut pending = session.open(&head(b"/", &[]), true);
    pending.tick(&mut session, 0).unwrap();
    pending.tick(&mut session, 99).unwrap();
    assert!(pending.tx.data.is_empty());
    pending.reply(&mut session, 100, 504);

    origin.ready.store(true, Ordering::Release);
    for grant in [0, 1] {
        origin.timed_out.store(false, Ordering::Release);
        let mut body = session.open(&head(b"/", &[]), true);
        body.tick(&mut session, 0).unwrap();
        assert!(!body.drain().is_empty());
        body.tick(&mut session, 1).unwrap();
        body.tick(&mut session, 100).unwrap();
        assert!(!body.stream.reset);
        body.tick_limited(&mut session, 101, grant).unwrap();
        assert!(body.stream.reset);
        assert_eq!(origin.timed_out.load(Ordering::Acquire), grant != 0);
    }
}

#[test]
fn waiting_exchange_gets_timeout_notification_and_a_gateway_status() {
    let config = HttpConfig {
        idle_timeout_ms: 20,
        write_timeout_ms: 10,
        ..Default::default()
    };
    let handler = Origin::default();
    let mut session = Session::new(config, handler.clone());
    let mut pending = session.open(&head(b"/", &[]), true);
    pending.tick(&mut session, 1).unwrap();
    pending.tick(&mut session, 20).unwrap();
    assert!(pending.tx.data.is_empty() && !handler.timed_out.load(Ordering::Acquire));
    pending.reply(&mut session, 21, 504);
    assert!(handler.timed_out.load(Ordering::Acquire));
}

#[test]
fn upstream_can_reject_after_receive_without_another_client_fragment() {
    let origin = Origin::default();
    let mut session = Session::new(Default::default(), origin.clone());
    let request = head(b"/", &[(b"content-length", b"8")]);
    let mut upload = session.open(&request, false);
    upload.append(&frame::data(b"abc"), false);
    upload.tick(&mut session, 0).unwrap();
    assert_eq!(origin.received.load(Ordering::Relaxed), 3);
    assert!(upload.tx.data.is_empty());

    // Only the upstream wakes the stream. No client DATA or FIN arrived.
    origin.ready.store(true, Ordering::Release);
    upload.tick_limited(&mut session, 1, 0).unwrap();
    assert!(upload.stream.sending());
    assert_eq!(
        session.lease.buffer_limit(),
        session.app.config.max_buffer_bytes - 5
    );
    upload.append(&frame::data(b"defgh"), true);
    assert_eq!(upload.reply(&mut session, 2, 413), b"early");
    assert_eq!(session.logs.len(), 1);
    assert_eq!(origin.received.load(Ordering::Relaxed), 3);
    assert_eq!(
        session.lease.buffer_limit(),
        session.app.config.max_buffer_bytes
    );
    assert!(!origin.timed_out.load(Ordering::Acquire));
}

#[test]
fn upload_backpressure_pauses_rate_checks_and_response_wait_starts_at_fin() {
    let config = HttpConfig {
        min_read_bytes_per_sec: 1000,
        min_read_grace_ms: 2,
        idle_timeout_ms: 10,
        write_timeout_ms: 30,
        ..Default::default()
    };
    let origin = Origin::default();
    let mut session = Session::new(config, origin.clone());
    origin.blocked.store(true, Ordering::Release);
    let request = head(b"/", &[(b"content-length", b"3")]);
    let mut upload = session.open(&request, false);
    upload.append(&frame::data(b"abc"), true);
    upload.tick(&mut session, 0).unwrap();
    upload.tick(&mut session, 5).unwrap();
    assert_eq!(origin.received.load(Ordering::Relaxed), 0);
    origin.blocked.store(false, Ordering::Release);
    upload.tick(&mut session, 6).unwrap();
    assert_eq!(origin.received.load(Ordering::Relaxed), 3);
    upload.tick(&mut session, 15).unwrap();
    assert!(upload.tx.data.is_empty());
    upload.reply(&mut session, 16, 504);
    assert!(origin.timed_out.load(Ordering::Acquire));
}

#[test]
fn absolute_upload_deadline_applies_during_backpressure_and_yield() {
    for (blocked, yielding) in [(false, false), (true, false), (false, true)] {
        let config = HttpConfig {
            body_timeout_ms: 20,
            ..Default::default()
        };
        let origin = Origin {
            proxy: true,
            yielding,
            ..Default::default()
        };
        origin.blocked.store(blocked, Ordering::Release);
        let mut session = Session::new(config, origin.clone());
        let mut upload = session.open(&head(b"/", &[(b"content-length", b"3")]), false);
        upload.tick(&mut session, 1).unwrap();
        upload.tick(&mut session, 19).unwrap();
        assert!(upload.tx.data.is_empty());
        upload.reply(&mut session, 20, 408);
        // The absolute upload budget also includes time spent receiving the
        // request. Neither backpressure nor a cooperative yield proves failure.
        assert!(!origin.timed_out.load(Ordering::Acquire));
    }
}

#[test]
fn minimum_rates_count_entity_bytes_and_enforce_the_grace_period() {
    let config = HttpConfig {
        min_read_bytes_per_sec: 100,
        min_read_grace_ms: 5,
        min_write_bytes_per_sec: 100,
        min_write_grace_ms: 5,
        ..Default::default()
    };
    let mut session = Session::new(config, Echo);
    let wire = [head(b"/", &[]), frame::data(b"x")].concat();
    let mut upload = session.open(&wire, false);
    upload.tick(&mut session, 0).unwrap();
    upload.tick(&mut session, 10).unwrap();
    assert!(upload.tx.data.is_empty());
    upload.reply(&mut session, 11, 408);

    // No send credit. A queued response head is not body progress.
    let mut download = session.open(&head(b"/stream", &[]), true);
    download.tick_limited(&mut session, 0, 0).unwrap();
    download.tick_limited(&mut session, 4, 0).unwrap();
    assert!(!download.stream.reset);
    download.tick_limited(&mut session, 5, 0).unwrap();
    assert!(download.stream.reset);
}

#[test]
fn quic_streams_inherit_the_listener_even_for_identical_sni_and_authority() {
    let config: HttpConfig = toml::from_str(
        r#"
        versions=["v3"]
        [tls]
        certificate = "cert.pem"
        private_key = "key.pem"
        [[listeners]]
        address="127.0.0.1:8443"
        [[listeners.sites]]
        server_names = ["example.test"]
        [[listeners.sites.routes]]
        body = "first"
        [[listeners]]
        address="127.0.0.1:9443"
        [[listeners.sites]]
        server_names = ["example.test"]
        [[listeners.sites.routes]]
        body = "second"
        "#,
    )
    .unwrap();
    let router = Router::new(&config).unwrap();
    let get = method_head(b"GET", b"/", &[]);
    for (listener, expected) in config.listener_groups().zip(["first", "second"]) {
        let mut session = Session::new(config.clone(), Echo);
        session.app.handler = Arc::new(
            router
                .for_listener(listener.routing.key().as_deref())
                .unwrap(),
        );
        for id in [0, 4] {
            let mut ch = session.open_id(id, &get, true);
            assert_eq!(ch.reply(&mut session, 0, 200), expected.as_bytes());
        }
    }
}

#[test]
fn declared_and_incremental_body_limits_apply_before_committing_the_upload() {
    let config = HttpConfig {
        max_body_bytes: 2 * 1024 * 1024,
        ..Default::default()
    };
    let mut session = Session::new(config, Echo);
    let oversized = head(
        b"/",
        &[
            (b"content-length", b"1048577"),
            (b"expect", b"100-continue"),
        ],
    );
    session.open(&oversized, false).reply(&mut session, 0, 413);
    session.config_mut().max_body_bytes = 3;
    let mut streaming = session.open(&head(b"/sink", &[]), false);
    streaming.append(&frame::data(b"ab"), false);
    streaming.tick(&mut session, 0).unwrap();
    streaming.append(&frame::data(b"cd"), true);
    streaming.reply(&mut session, 1, 413);
    let mut short = session.open(&head(b"/sink", &[(b"content-length", b"3")]), false);
    short.append(&frame::data(b"ab"), true);
    short.reply(&mut session, 1, 400);
}

#[test]
fn control_stream_and_shutdown_codes_belong_to_http3() {
    let s = Session::new(Default::default(), Echo);
    let mut control = frame::Control::default();
    let mut uni = frame::UniStream::default();
    assert_eq!(
        s.app.start(&mut control),
        Some(frame::settings(s.app.config.max_header_bytes, 0, false))
    );
    assert_eq!(Http3::reset_uni(None), Err(frame::CLOSED_CRITICAL_STREAM));
    assert!(Http3::reset_uni(Some(&uni)).is_ok());
    s.app
        .receive_uni_at(
            &mut control,
            &mut uni,
            &frame::settings(1024, 16, false),
            false,
            s.start,
        )
        .unwrap();
    assert_eq!(control.max_field_section_size, 1024);
    assert_eq!(
        Http3::reset_uni(Some(&uni)),
        Err(frame::CLOSED_CRITICAL_STREAM)
    );
    assert!(!Http3::draining(&control));
    s.app
        .receive_uni_at(&mut control, &mut uni, &frame::goaway(0), false, s.start)
        .unwrap();
    assert!(Http3::draining(&control));
    assert_eq!(Http3::drain(&mut control, 8), frame::goaway(8));
}

#[test]
fn full_data_frame_fits_the_core_write_quantum_including_prefix() {
    let mut s = Session::new(Default::default(), Echo);
    let mut ch = s.open(&head(b"/stream", &[]), true);
    ch.tick(&mut s, 0).unwrap();
    ch.drain();
    for ms in 1..=2 {
        ch.tick(&mut s, ms).unwrap();
        let batch = ch.drain();
        assert_eq!(batch.len(), quic::WRITE_QUANTUM);
        assert_eq!(batch, frame::data(&vec![42; quic::WRITE_QUANTUM - 3]));
    }
}

#[test]
fn buffered_upload_accepts_the_same_body_across_batch_sizes_and_parser_yields() {
    for (size, batch) in [(1000, 1), (1000, 8), (200, 40)] {
        let config = HttpConfig {
            max_buffer_bytes: 12_500,
            ..Default::default()
        };
        let mut s = Session::new(config, Echo);
        let mut ch = s.open(&head(b"/", &[(b"content-length", b"8000")]), false);
        ch.tick(&mut s, 0).unwrap();
        for i in 1..=8000 / size {
            ch.append(&frame::data(&vec![7; size]), i * size == 8000);
            if i % batch == 0 {
                ch.tick(&mut s, i as u64).unwrap();
            }
        }
        if batch == 40 {
            assert!(
                s.logs.is_empty(),
                "the 32-event turn should yield before FIN"
            );
        }
        assert_eq!(ch.reply(&mut s, 41, 200), vec![7; 8000]);
        assert_eq!(s.lease.buffer_limit(), 12_500);
    }
}

#[test]
fn exhausted_shared_stream_records_do_not_cancel_an_existing_http3_request() {
    let mut session = Session::new(
        HttpConfig {
            version: "v3".into(),
            ..Default::default()
        },
        Echo,
    );
    let wire = head(b"/", &[(b"content-length", b"3")]);
    let mut first = session.open(&wire, false);
    first.tick(&mut session, 0).unwrap();
    let mut reservations: Vec<_> = std::iter::from_fn(|| session.lease.for_stream())
        .take(1024)
        .collect();
    assert!(!reservations.is_empty());
    assert!(session.app.open(&session.lease, 4, session.start).is_none());
    assert!(session.logs.is_empty());
    first.append(&frame::data(b"one"), true);
    assert_eq!(first.reply(&mut session, 1, 200), b"one");
    reservations.pop();
    assert!(session.app.open(&session.lease, 8, session.start).is_some());
}

#[test]
fn unknown_length_eof_needs_no_credit_after_the_last_data_frame() {
    let mut session = Session::new(HttpConfig::default(), Echo);
    let mut ch = session.open(&head(b"/stream", &[]), true);
    ch.tick(&mut session, 0).unwrap();
    ch.drain();
    for size in [8189, 8189, 622] {
        ch.tick_limited(&mut session, 0, size).unwrap();
        assert_eq!(ch.drain().len(), size + 3);
    }
    ch.tick_limited(&mut session, 1, 0).unwrap();
    // A final STREAM with an empty payload needs no extra byte credit.
    assert!(ch.tx.finish && !ch.stream.reset);
}

#[test]
fn zero_credit_reads_at_most_one_byte_and_sends_it_when_credit_returns() {
    struct Source(Arc<AtomicUsize>);
    impl Handler for Source {
        fn respond(&self, _: &HttpContext) -> Reply {
            StreamResponse::new(200, vec![], None, Source(self.0.clone())).into()
        }
    }
    impl io::Read for Source {
        fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
            if self.0.fetch_add(1, Ordering::Relaxed) == 0 {
                assert_eq!(out.len(), 1);
                out[0] = b'x';
                Ok(1)
            } else {
                Ok(0)
            }
        }
    }
    let reads = Arc::new(AtomicUsize::new(0));
    let mut session = Session::new(Default::default(), Source(reads.clone()));
    let mut ch = session.open(&head(b"/", &[]), true);
    ch.tick(&mut session, 0).unwrap();
    ch.drain();
    for ms in 1..=3 {
        ch.tick_limited(&mut session, ms, 0).unwrap();
        assert!(ch.tx.data.is_empty() && !ch.tx.finish);
        assert_eq!(reads.load(Ordering::Relaxed), 1);
    }
    ch.tick_limited(&mut session, 4, 1).unwrap();
    assert_eq!(ch.drain(), frame::data(b"x"));
    ch.tick_limited(&mut session, 5, 0).unwrap();
    assert!(ch.tx.finish && !ch.stream.reset);
    assert_eq!(reads.load(Ordering::Relaxed), 2);
}

#[test]
fn absolute_write_deadline_does_not_mark_a_short_source_wait_as_failed() {
    let config = HttpConfig {
        proxy_response_timeout_ms: Some(1000),
        write_timeout_ms: 200,
        ..Default::default()
    };
    let origin = Origin {
        proxy: true,
        ..Origin::default()
    };
    origin.ready.store(true, Ordering::Release);
    let mut session = Session::new(config, origin.clone());
    let mut body = session.open(&head(b"/", &[]), true);
    body.tick(&mut session, 0).unwrap();
    assert!(!body.drain().is_empty());
    body.tick(&mut session, 175).unwrap();
    body.tick(&mut session, 200).unwrap();
    assert!(body.stream.reset);
    assert!(
        !origin.timed_out.load(Ordering::Acquire),
        "marked upstream failed after only 25ms of waiting"
    );
}

#[test]
fn minimum_header_size_must_accommodate_a_basic_https_request() {
    let parse = |size: usize| {
        let text = format!(
            "version = 'v3'\nmax_header_bytes={size}\ntls = {{certificate='cert.pem', private_key='key.pem'}}"
        );
        HttpConfig::parse(Some(&toml::from_str(&text).unwrap()))
    };
    let cfg = parse(167).unwrap();
    let mut session = Session::new(cfg, Echo);
    let fields: Vec<(&[u8], &[u8])> = vec![
        (b":method", b"GET"),
        (b":path", b"/"),
        (b":scheme", b"https"),
        (b":authority", b"a"),
    ];
    let mut ch = session.open(&frame::headers(&fields), true);
    ch.tick(&mut session, 0).unwrap();
    assert_eq!(session.logs[0].status, 200);
    assert!(
        parse(128).is_err(),
        "configuration must reject a limit that cannot hold the required request fields"
    );
}

mod compression;
mod duplex;
mod phases;
mod websocket;

crate::parity::tests!();

fn run_compression(
    cfg: HttpConfig,
    router: Router,
    method: &str,
    accept: &str,
) -> (qpack::Fields, Vec<u8>) {
    let mut session = Session::new(cfg, router);
    let wire = method_head(
        method.as_bytes(),
        b"/",
        &[(b"accept-encoding", accept.as_bytes())],
    );
    session
        .open(&wire, true)
        .reply_with_fields(&mut session, 0, 200)
}

fn run_parity(case: crate::parity::Case) {
    use crate::parity::{Probe, check_fields};
    let probe = Probe::new(case);
    let mut session = Session::new(case.config(), probe.clone());
    let wire = if case.has_length() {
        head(b"/", &[(b"content-length", b"3")])
    } else {
        head(b"/", &[])
    };
    let mut channel = session.open(&wire, case.end_on_headers());
    let log = probe.run(|ms, body| {
        match body {
            Some([]) => channel.append(&[], true),
            Some(bytes) => channel.append(&frame::data(bytes), true),
            None => {}
        }
        channel.tick(&mut session, ms).unwrap();
        std::mem::take(&mut session.logs)
    });
    let bytes = channel.drain();
    let mut wire = bytes.as_slice();
    check_fields(&log, &response_fields(&mut wire));
    if case == crate::parity::Case::TimeoutFallback {
        let mut body = wire.to_vec();
        if !channel.tx.finish {
            channel.tick(&mut session, 101).unwrap();
            body.extend(channel.drain());
        }
        assert!(channel.tx.finish && !channel.stream.reset);
        assert_eq!(body, frame::data(b"stale"));
    }
}

#[test]
fn combined_data_fin_preserves_headers_and_charges_only_the_suffix_to_credit() {
    for n in [2, 63, 64, 512] {
        let body = vec![7; n];
        let mut session = Session::new(HttpConfig::default(), Buffered(body.clone().into()));
        let mut ch = session.open(&method_head(b"GET", b"/", &[]), true);
        ch.tick(&mut session, 0).unwrap();
        let mut data = std::mem::take(&mut ch.tx.data);
        let headers = Vec::from(data.clone());
        let mut wire = headers.as_slice();
        assert_eq!(response_fields(&mut wire)[0].1, b"200");
        assert!(wire.is_empty());

        let suffix = frame::data(&body);
        let capacity = Output::queued_capacity(headers.len() + suffix.len());
        // Exercise both the original QPACK buffer and a pre-reserved
        // transport buffer. Excess encoder capacity need not be retained
        // later when the transport constructs the reliable STREAM.
        if n == 63 {
            data.reserve_exact(capacity - data.len());
        }
        let before = data.capacity();
        let original = data.as_slices().0.as_ptr();
        assert!(!Http3::append_buffered_fin(&mut ch.stream, &mut data, suffix.len() - 1).unwrap());
        assert_eq!(data, headers);
        assert!(ch.stream.sending());
        assert_eq!(
            session.lease.buffer_limit(),
            session.app.config.max_buffer_bytes - n
        );

        assert!(Http3::append_buffered_fin(&mut ch.stream, &mut data, suffix.len()).unwrap());
        assert!(!ch.stream.sending());
        assert_eq!(
            session.lease.buffer_limit(),
            session.app.config.max_buffer_bytes
        );
        assert!(!Http3::append_buffered_fin(&mut ch.stream, &mut data, suffix.len()).unwrap());
        assert!(data.capacity() >= capacity);
        if before >= capacity {
            assert_eq!(data.capacity(), before);
            assert_eq!(data.as_slices().0.as_ptr(), original);
        }
        assert_eq!(Vec::from(data), [headers, suffix].concat());
    }
}

#[test]
fn separate_data_fin_requires_a_complete_synchronous_body_and_exact_credit() {
    let mut session = Session::new(HttpConfig::default(), Buffered(b"ok".as_slice().into()));
    let mut ch = session.open(&method_head(b"GET", b"/", &[]), true);
    ch.tick(&mut session, 0).unwrap();
    let bytes = ch.drain();
    let mut wire = bytes.as_slice();
    assert_eq!(response_fields(&mut wire)[0].1, b"200");
    assert!(wire.is_empty());
    assert!(Http3::take_buffered_fin(&mut ch.stream, 3).is_none());
    assert!(ch.stream.sending());
    assert_eq!(
        session.lease.buffer_limit(),
        session.app.config.max_buffer_bytes - 2
    );
    let data = Http3::take_buffered_fin(&mut ch.stream, 4).unwrap();
    assert_eq!(data.capacity(), Output::queued_capacity(data.len()));
    assert_eq!(Vec::from(data), frame::data(b"ok"));
    assert!(!ch.stream.sending());
    assert!(Http3::take_buffered_fin(&mut ch.stream, 4).is_none());
    assert_eq!(
        session.lease.buffer_limit(),
        session.app.config.max_buffer_bytes
    );
}
