//! Deterministic worker turns with a synthetic clock and a nonblocking peer.
use super::*;
use crate::{Admission, Connector, HttpContext, Response, TimerService};
use frame::*;
use std::io;

const POST: &[u8] = b"\x83\x86\x84\x01\x01a";

struct App;
impl Handler for App {
    fn handle(&self, _: &HttpContext) -> Response {
        Response {
            status: 200,
            headers: vec![],
            body: Arc::from(&b"ok"[..]),
        }
    }
}

#[derive(Default)]
struct Peer {
    wire: Vec<u8>,
    input: Vec<u8>,
    blocked: bool,
    flush_blocked: bool,
    eof: bool,
    write_limit: Option<usize>,
    writes: usize,
}

impl Read for Peer {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        if self.input.is_empty() && !self.eof {
            return Err(ErrorKind::WouldBlock.into());
        }
        let n = bytes.len().min(self.input.len());
        bytes[..n].copy_from_slice(&self.input[..n]);
        self.input.drain(..n);
        Ok(n)
    }
}

impl Write for Peer {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self.blocked || self.write_limit == Some(0) {
            return Err(ErrorKind::WouldBlock.into());
        }
        let n = bytes.len().min(self.write_limit.unwrap_or(usize::MAX));
        if let Some(left) = &mut self.write_limit {
            *left -= n;
        }
        self.writes += 1;
        self.wire.extend_from_slice(&bytes[..n]);
        Ok(n)
    }
    fn flush(&mut self) -> io::Result<()> {
        if self.flush_blocked {
            return Err(ErrorKind::WouldBlock.into());
        }
        Ok(())
    }
}

struct Client {
    start: Instant,
    cfg: HttpConfig,
    io: Transport,
    session: Session,
    peer: Peer,
    worker: ExchangeContext,
    logs: Vec<AccessLog>,
}

impl Client {
    fn new() -> Self {
        Self::with_budget(HttpConfig::default().max_buffer_bytes)
    }
    fn with_budget(max_buffer_bytes: usize) -> Self {
        let start = Instant::now();
        let cfg = HttpConfig {
            version: "v2".into(),
            max_buffer_bytes,
            access_log: true,
            min_read_bytes_per_sec: 1024,
            min_read_grace_ms: 1000,
            min_write_bytes_per_sec: 0,
            write_timeout_ms: 5000,
            idle_timeout_ms: 10000,
            ..HttpConfig::default()
        };
        let mut lease = Admission::new(cfg.max_buffer_bytes)
            .acquire("127.0.0.1:1".parse().unwrap(), &cfg)
            .unwrap();
        assert!(lease.retain(connection_reserve()));
        let mut session = Session::new(lease);
        session.start(&cfg, &App, start);
        let mut peer = Peer::default();
        peer.input.extend_from_slice(PREFACE);
        push(&mut peer.input, SETTINGS, 0, 0, &[]);
        push(&mut peer.input, SETTINGS, ACK, 0, &[]);
        let worker = ExchangeContext::new(Connector::new(), TimerService::new(), &cfg);
        Self {
            start,
            cfg,
            io: Transport::new(start),
            session,
            peer,
            worker,
            logs: vec![],
        }
    }
    fn tick(&mut self, ms: u64) -> bool {
        self.tick_with(ms, &App)
    }

    fn tick_with(&mut self, ms: u64, handler: &dyn Handler) -> bool {
        self.tick_watched(ms, handler, Waker::noop())
    }

    fn tick_watched(&mut self, ms: u64, handler: &dyn Handler, waker: &Waker) -> bool {
        self.tick_mode(ms, handler, waker, false)
    }

    fn tick_mode(&mut self, ms: u64, handler: &dyn Handler, waker: &Waker, draining: bool) -> bool {
        let mut turn = Turn {
            write_blocked: false,
            rate_now: self.start + Duration::from_millis(ms),
            coalesce: false,
            now: self.start + Duration::from_millis(ms),
            config: &self.cfg,
            handler,
            worker: &self.worker,
            tls: &None,
            fields: AccessFields::ALL,
            logs: &mut self.logs,
            waker,
        };
        self.io
            .drive(&mut self.peer, &mut self.session, &mut turn, draining)
    }
}

#[test]
fn edge_triggered_frame_and_write_budgets_wake_without_another_socket_event() {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::Wake;

    #[derive(Default)]
    struct Ready(AtomicBool);
    impl Wake for Ready {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::Release);
        }
    }

    let ready = Arc::new(Ready::default());
    let waker = Waker::from(ready.clone());
    let mut client = Client::new();
    assert!(client.tick(0));
    // Exactly one read can deliver more complete frames than a turn admits.
    for _ in 0..FRAME_BUDGET {
        push(&mut client.peer.input, 0xfa, 0, 0, &[]);
    }
    headers(&mut client.peer.input, 1, true, POST);
    assert!(client.tick_watched(1, &App, &waker));
    assert!(client.peer.input.is_empty() && client.logs.is_empty());
    assert!(ready.0.swap(false, Ordering::AcqRel));
    assert!(client.tick_watched(2, &App, &waker));
    assert_eq!(client.logs.len(), 1);
    assert!(client.session.output.is_empty());
    ready.0.store(false, Ordering::Release);
    // A partial flush due to our quota must not wait for another EPOLLOUT.
    while client.session.output.len() <= IO_BUDGET {
        push(&mut client.session.output, PING, ACK, 0, &[0; 8]);
    }
    assert!(client.tick_watched(3, &App, &waker));
    assert_eq!(client.io.written, IO_BUDGET);
    assert!(ready.0.swap(false, Ordering::AcqRel));
    assert!(client.tick_watched(4, &App, &waker));
    assert!(client.session.output.is_empty());
    assert!(!ready.0.load(Ordering::Acquire));
}

#[test]
fn partial_data_counts_towards_both_frame_and_upload_rates() {
    let mut client = Client::new();
    headers(&mut client.peer.input, 1, false, POST);
    push(&mut client.peer.input, DATA, END_STREAM, 1, &[0; 4096]);
    let tail = client.peer.input.split_off(client.peer.input.len() - 1024);
    assert!(client.tick(0));
    let now = client.start + Duration::from_secs(2);
    assert!(client.io.deadline(&client.session, &client.cfg).unwrap() > now);
    assert!(client.session.streams.deadline(false).unwrap() > now);
    client.peer.input = tail;
    assert!(client.tick(2000));
    assert!(client.tick(2001));
    assert_eq!(client.logs[0].status, 200);
}

#[test]
fn blocked_write_does_not_hide_peer_cancellation() {
    let mut client = Client::new();
    headers(&mut client.peer.input, 1, false, POST);
    assert!(client.tick(0));
    client.peer.blocked = true;
    push(&mut client.peer.input, PING, 0, 0, &[1; 8]);
    assert!(client.tick(1));
    reset(&mut client.peer.input, 1, CANCEL);
    assert!(client.tick(2));
    assert!(client.session.streams.is_empty());
}

#[test]
fn stalled_final_data_keeps_the_original_write_deadline() {
    let mut client = Client::new();
    // Defer DATA independently of whether a short body can be coalesced.
    push(&mut client.peer.input, SETTINGS, 0, 0, &[0, 4, 0, 0, 0, 0]);
    headers(&mut client.peer.input, 1, true, POST);
    assert!(client.tick(0));
    client.peer.blocked = true;
    credit(&mut client.peer.input, 1, 2);
    assert!(client.tick(4000));
    assert!(client.session.streams.is_empty());
    assert_eq!(
        client.io.deadline(&client.session, &client.cfg),
        Some(client.start + Duration::from_secs(5))
    );
}

#[test]
fn late_trailers_after_reset_update_the_table_without_closing_other_streams() {
    let mut client = Client::new();
    headers(&mut client.peer.input, 1, false, b"\x83\x83");
    headers(&mut client.peer.input, 1, true, b"\x40\x01x\x01y");
    headers(
        &mut client.peer.input,
        3,
        true,
        b"\x83\x86\x84\x01\x01a\xbe",
    );
    assert!(client.tick(0));
    assert_eq!(client.logs[0].status, 200);
}

#[test]
fn a_half_close_after_a_complete_request_still_allows_the_reply() {
    let mut client = Client::new();
    headers(&mut client.peer.input, 1, true, POST);
    client.peer.eof = true;
    assert!(!client.tick(0));
    assert_eq!(client.logs[0].status, 200);
    let mut wire = client.peer.wire.as_slice();
    while !wire.is_empty() {
        let frame = parse(wire).unwrap().unwrap();
        if frame.kind == DATA {
            assert_eq!(frame.flags, END_STREAM);
            assert_eq!(frame.payload, b"ok");
            return;
        }
        wire = &wire[9 + frame.payload.len()..];
    }
    panic!("missing reply after half-close");
}

#[test]
fn a_queued_window_update_does_not_grant_credit_to_a_blocked_peer() {
    // Keep the original 65,535-byte connection and stream windows.
    let mut client = Client::with_budget(256 * 1024);
    headers(&mut client.peer.input, 1, false, POST);
    assert!(client.tick(0));
    client.peer.blocked = true;
    // The application consumes data on every turn, but none of the
    // WINDOW_UPDATE frames reach the client. Byte 65,536 is over budget.
    for _ in 0..4 {
        push(&mut client.peer.input, DATA, 0, 1, &[0; MAX_FRAME]);
        assert!(client.tick(1));
    }
    assert!(client.session.closing);
    let mut output = &client.session.output[..];
    while let Some(frame) = parse(output).unwrap() {
        if frame.kind == GOAWAY {
            assert_eq!(number(&frame.payload[4..]), FLOW_CONTROL_ERROR);
            return;
        }
        output = &output[9 + frame.payload.len()..];
    }
    panic!("missing GOAWAY");
}

#[test]
fn a_blocked_output_queue_cannot_bypass_the_shared_byte_budget() {
    let mut client = Client::with_budget(minimum_buffer_bytes(&HttpConfig::default()));
    assert!(client.tick(0));
    // Other connections have already reserved the rest of the budget.
    let mut held = client.session.lease.for_stream().unwrap();
    assert!(held.retain(client.cfg.max_buffer_bytes - connection_reserve() - 2 * CHUNK));
    client.peer.blocked = true;
    for _ in 0..20 {
        for _ in 0..FRAME_BUDGET {
            push(&mut client.peer.input, PING, 0, 0, &[0; 8]);
        }
        if !client.tick(1) {
            return;
        }
    }
    panic!(
        "unaccounted output capacity {}",
        client.session.output.capacity()
    );
}

#[test]
fn the_minimum_connection_budget_serves_a_small_request() {
    let mut client = Client::with_budget(minimum_buffer_bytes(&HttpConfig::default()));
    headers(&mut client.peer.input, 1, true, POST);
    assert!(client.tick(0));
    assert!(client.tick(1));
    assert_eq!(client.logs[0].status, 200);
    assert_eq!(
        client.session.lease.buffer_limit(),
        client.cfg.max_buffer_bytes
    );
}

#[test]
fn request_ids_follow_interleaved_uploads_to_their_own_headers_and_logs() {
    #[derive(Default)]
    struct Trace(std::sync::Mutex<Vec<String>>);
    impl Handler for Trace {
        fn validate_head(&self, ctx: &HttpContext) -> Result<(), u16> {
            self.0.lock().unwrap().push(ctx.request_id.clone());
            Ok(())
        }

        fn handle(&self, ctx: &HttpContext) -> Response {
            assert_eq!(ctx.body, ctx.request_id.as_bytes());
            App.handle(ctx)
        }
    }
    let mut client = Client::new();
    let trace = Trace::default();
    for id in [1, 3] {
        headers(&mut client.peer.input, id, false, POST);
    }
    assert!(client.tick_with(0, &trace));
    let ids = trace.0.lock().unwrap().clone();
    assert_eq!(ids.len(), 2);
    assert_ne!(ids[0], ids[1]);
    for (ms, id, request_id) in [(1, 3, &ids[1]), (3, 1, &ids[0])] {
        push(
            &mut client.peer.input,
            DATA,
            END_STREAM,
            id,
            request_id.as_bytes(),
        );
        assert!(client.tick_with(ms, &trace));
        assert!(client.tick_with(ms + 1, &trace));
        assert_eq!(&client.logs.last().unwrap().request_id, request_id);
    }
    let mut decoder = hpack::Decoder::default();
    let mut wire = client.peer.wire.as_slice();
    let mut replies = vec![];
    while let Some(frame) = parse(wire).unwrap() {
        if frame.kind == HEADERS {
            let fields = decoder.decode(frame.payload, 1024).unwrap().unwrap();
            let id = &ids[(frame.id / 2) as usize];
            assert!(fields.contains(&(b"x-request-id".into(), id.as_bytes().to_vec())));
            replies.push(frame.id);
        }
        wire = &wire[9 + frame.payload.len()..];
    }
    assert_eq!(replies, [3, 1]);
}

#[test]
fn streaming_handler_sees_metadata_after_validation_and_finishes_after_trailers() {
    struct Upload(Vec<u8>);
    impl Handler for Upload {
        fn validate_head(&self, req: &HttpContext) -> Result<(), u16> {
            assert_eq!(req.version, crate::Version::Http2);
            assert!(req.peer_addr.is_none() && req.client_ip.is_none());
            Ok(())
        }
        fn begin_body(&self, req: &HttpContext) -> Result<crate::BodyMode, u16> {
            assert_eq!(req.client_ip, Some(req.peer_addr.unwrap().ip()));
            Ok(crate::BodyMode::Stream(Box::new(Upload(vec![]))))
        }
    }
    impl crate::BodySink for Upload {
        fn chunk(&mut self, bytes: &[u8]) -> Result<(), u16> {
            self.0.extend_from_slice(bytes);
            Ok(())
        }
        fn finish(self: Box<Self>, req: &HttpContext) -> crate::Reply {
            assert_eq!(self.0, b"payload");
            assert!(req.body.is_empty());
            assert!(req.header("x").is_none());
            App.respond(req)
        }
    }
    let mut client = Client::new();
    let app = Upload(vec![]);
    headers(&mut client.peer.input, 1, false, POST);
    push(&mut client.peer.input, DATA, 0, 1, b"pay");
    assert!(client.tick_with(0, &app));
    push(&mut client.peer.input, DATA, 0, 1, b"load");
    assert!(client.tick_with(1, &app));
    assert!(client.logs.is_empty());
    headers(&mut client.peer.input, 1, true, b"\x00\x01x\x01y");
    assert!(client.tick_with(2, &app));
    assert_eq!(client.logs[0].status, 200);
}

#[test]
fn proxy_response_timeout_is_per_stream_even_on_one_named_upstream() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let value = toml::from_str(&format!(
        r#"
            version = "v2"
            proxy_response_timeout_ms = 80
            [upstreams.shared]
            backends = [{{address = "{}"}}]
            [[routes]]
            proxy_upstream = "shared"
            proxy_response_timeout_ms = 30
            [[routes]]
            method = "POST"
            proxy_upstream = "shared"
        "#,
        listener.local_addr().unwrap()
    ))
    .unwrap();
    let mut client = Client::new();
    client.cfg = HttpConfig::parse(Some(&value)).unwrap();
    let router = crate::Router::new(&client.cfg).unwrap();
    headers(&mut client.peer.input, 1, true, b"\x82\x86\x84\x01\x01a");
    headers(&mut client.peer.input, 3, true, POST);
    for (ms, finished) in [(0, 0), (29, 0), (30, 1), (79, 1), (80, 2)] {
        assert!(client.tick_with(ms, &router));
        assert_eq!(client.logs.len(), finished, "at {ms} ms");
    }
    assert_eq!(client.logs[0].method.as_deref(), Some("GET"));
    assert_eq!(client.logs[1].method.as_deref(), Some("POST"));
    assert!(client.logs.iter().all(|log| log.status == 504));
}

#[test]
fn only_expired_source_waits_with_client_credit_mark_the_reader_failed() {
    use std::sync::atomic::{AtomicBool, Ordering};
    struct Origin(Arc<AtomicBool>);
    impl Handler for Origin {
        fn respond(&self, _: &HttpContext) -> crate::Reply {
            crate::Reply::Pending(Box::new(Origin(self.0.clone())))
        }
    }
    impl Read for Origin {
        fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
            Err(ErrorKind::WouldBlock.into())
        }
    }
    impl crate::Exchange for Origin {
        fn chunk(&mut self, _: &[u8]) -> Result<(), u16> {
            unreachable!()
        }
        fn buffered_bytes(&self) -> usize {
            0
        }
        fn take_body_timeout(&mut self) -> Option<Arc<AtomicBool>> {
            Some(self.0.clone())
        }
        fn poll(
            &mut self,
            _: &ExchangeContext,
            _: &Waker,
            _: bool,
        ) -> Result<crate::ExchangePoll, u16> {
            Ok(crate::ExchangePoll::Ready {
                response: crate::StreamResponse::new(200, vec![], Some(10), Origin(self.0.clone())),
                buffered_bytes: 0,
            })
        }
    }
    for (stall_client, gap_ms) in [(false, 100), (true, 100), (false, 10_000)] {
        let mut client = Client::new();
        client.cfg.idle_timeout_ms = gap_ms;
        let app = Origin(Arc::default());
        headers(&mut client.peer.input, 1, true, POST);
        for ms in 0..3 {
            assert!(client.tick_with(ms, &app));
        }
        if stall_client {
            push(&mut client.peer.input, SETTINGS, 0, 0, &[0, 4, 0, 0, 0, 0]);
        }
        assert!(client.tick_with(3, &app));
        assert!(client.tick_with(5002, &app));
        assert_eq!(
            app.0.load(Ordering::Acquire),
            !stall_client && gap_ms == 100
        );
    }
}

#[test]
fn an_expired_upload_never_starts_the_handler_or_sends_continue() {
    struct Unused;
    impl Handler for Unused {
        fn begin_body(&self, _: &HttpContext) -> Result<crate::BodyMode, u16> {
            panic!("expired uploads cannot start a body handler")
        }
    }
    let mut client = Client::new();
    client.cfg.body_timeout_ms = 500;
    push(&mut client.peer.input, HEADERS, 0, 1, POST);
    assert!(client.tick_with(0, &Unused));
    push(
        &mut client.peer.input,
        CONTINUATION,
        END_HEADERS,
        1,
        b"\x0f\x14\x0c100-continue",
    );
    client.peer.blocked = true;
    assert!(client.tick_with(501, &Unused));
    assert_eq!(client.logs[0].status, 408);
    let response = parse(&client.session.output).unwrap().unwrap();
    assert_eq!(response.kind, HEADERS);
    assert!(response.payload.starts_with(b"\x08\x03408"));
}

#[test]
fn waiting_exchanges_only_poll_when_their_own_waker_fires() {
    use std::sync::Mutex;
    #[derive(Clone, Default)]
    struct Waiting(Arc<Mutex<Vec<Waker>>>);
    impl Handler for Waiting {
        fn respond(&self, _: &HttpContext) -> crate::Reply {
            crate::Reply::Pending(Box::new(self.clone()))
        }
    }
    impl crate::Exchange for Waiting {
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
    let mut c = Client::new();
    let app = Waiting::default();
    for id in (1..=63).step_by(2) {
        headers(&mut c.peer.input, id, true, POST);
    }
    for ms in 0..20 {
        assert!(c.tick_with(ms, &app));
    }
    let signals = std::mem::take(&mut *app.0.lock().unwrap());
    assert_eq!(signals.len(), 32);
    for w in &signals {
        w.wake_by_ref();
        w.wake_by_ref();
    }
    assert!(c.tick_with(21, &app));
    assert_eq!(app.0.lock().unwrap().len(), 8);
    for ms in 22..27 {
        assert!(c.tick_with(ms, &app));
    }
    assert_eq!(app.0.lock().unwrap().len(), 32);
    for id in (1..=63).step_by(2) {
        reset(&mut c.peer.input, id, CANCEL);
    }
    assert!(c.tick_with(28, &app));
    for w in signals {
        w.wake();
    }
    assert!(c.tick_with(29, &app));
    assert_eq!(app.0.lock().unwrap().len(), 32);
}

#[test]
fn idle_connections_fit_the_default_connection_limit_without_reserving_unreceived_data() {
    let mut c = Client::new();
    assert!(c.tick(0));
    let allowance = c.cfg.max_buffer_bytes / c.cfg.max_connections;
    assert!(connection_reserve() + c.io.input.capacity() <= allowance);
}

#[cfg(all(any(target_os = "linux", windows), target_has_atomic = "64"))]
mod admission;
mod compression;
mod duplex;
mod phases;
mod receive;
mod regression;
mod websocket;

#[test]
fn header_quota_survives_turns_and_limits_only_the_offending_connection() {
    let mut client = Client::new();
    client.cfg.max_streams_per_sec = 1;
    headers(&mut client.peer.input, 1, true, POST);
    assert!(client.tick(0));
    assert!(client.tick(1));
    client.peer.wire.clear();
    headers(&mut client.peer.input, 3, true, POST);
    assert!(!client.tick(10));
    let end = parse(&client.peer.wire).unwrap().unwrap();
    assert_eq!(end.kind, GOAWAY);
    assert_eq!(number(end.payload), 1);
    assert_eq!(number(&end.payload[4..]), ENHANCE_YOUR_CALM);
    assert_eq!(client.logs.len(), 1);

    let mut other = Client::new();
    other.cfg.max_streams_per_sec = 1;
    for (id, at) in [(1, 0), (3, 1000)] {
        headers(&mut other.peer.input, id, true, POST);
        assert!(other.tick(at));
        assert!(other.tick(at + 1));
    }
    assert_eq!(other.logs.len(), 2);
}

#[test]
fn a_fragmented_field_block_is_charged_even_when_the_stream_will_be_refused() {
    let mut client = Client::new();
    client.cfg.max_concurrent_streams = 1;
    client.cfg.max_hpack_bytes_per_sec = (POST.len() * 2 - 1) as u32;
    headers(&mut client.peer.input, 1, false, POST);
    assert!(client.tick(0));
    client.peer.wire.clear();
    push(&mut client.peer.input, HEADERS, END_STREAM, 3, &POST[..3]);
    assert!(client.tick(1));
    push(
        &mut client.peer.input,
        CONTINUATION,
        END_HEADERS,
        3,
        &POST[3..],
    );
    assert!(!client.tick(2));
    let end = parse(&client.peer.wire).unwrap().unwrap();
    assert_eq!(end.kind, GOAWAY);
    assert_eq!(number(&end.payload[4..]), ENHANCE_YOUR_CALM);
}

#[test]
fn expired_stream_at_the_hard_write_limit_leaves_its_peers_alive() {
    let mut client = Client::new();
    client.cfg.body_timeout_ms = 50;
    headers(&mut client.peer.input, 1, false, POST);
    assert!(client.tick(0));
    headers(&mut client.peer.input, 3, false, POST);
    assert!(client.tick(25));
    client.peer.blocked = true;
    while client.session.output.len() < IO_BUDGET {
        push(&mut client.session.output, PING, ACK, 0, &[0; 8]);
    }
    let before = client.session.output.len();
    assert!(client.tick(50));
    assert_eq!(client.session.streams.len(), 1);
    let end = parse(&client.session.output[before..]).unwrap().unwrap();
    assert_eq!((end.kind, end.id), (RST_STREAM, 1));
    assert_eq!(number(end.payload), CANCEL);
    client.peer.blocked = false;
    push(&mut client.peer.input, DATA, END_STREAM, 3, &[]);
    for now in 51..55 {
        assert!(client.tick(now));
    }
    assert_eq!(client.logs.last().unwrap().status, 200);
}

#[test]
fn partial_transport_writes_refresh_the_rate_deadline_until_flush() {
    struct Content;
    impl Handler for Content {
        fn handle(&self, _: &HttpContext) -> Response {
            Response {
                status: 200,
                headers: vec![crate::Header {
                    name: "x-notes".into(),
                    value: "a".repeat(4096),
                }],
                body: vec![42; 8192].into(),
            }
        }
    }
    struct Slow(Peer, usize);
    impl Read for Slow {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            self.0.read(buf)
        }
    }
    impl Write for Slow {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            if self.1 == 0 {
                return Err(ErrorKind::WouldBlock.into());
            }
            let n = buf.len().min(self.1);
            self.1 -= n;
            self.0.write(&buf[..n])
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    let mut client = Client::new();
    client.cfg.min_write_bytes_per_sec = 128;
    client.cfg.write_timeout_ms = 30000;
    assert!(client.tick(0));
    let mut slow = Slow(std::mem::take(&mut client.peer), 0);
    headers(&mut slow.0.input, 1, true, POST);
    for ms in [0, 500, 1000, 1500] {
        slow.1 = if ms == 0 { 32 } else { 512 };
        let mut turn = Turn {
            write_blocked: false,
            rate_now: client.start + Duration::from_millis(ms),
            coalesce: false,
            now: client.start + Duration::from_millis(ms),
            config: &client.cfg,
            handler: &Content,
            worker: &client.worker,
            tls: &None,
            fields: AccessFields::ALL,
            logs: &mut client.logs,
            waker: Waker::noop(),
        };
        assert!(
            client
                .io
                .drive(&mut slow, &mut client.session, &mut turn, false)
        );
    }
    // The large header is still in the same batch, but transport progress
    // already exceeds the minimum of 128 bytes/s by a wide margin.
    assert!(client.io.sent >= 1500);
    let end = client.io.deadline(&client.session, &client.cfg).unwrap();
    assert!(
        end > client.start + Duration::from_secs(2),
        "deadline frozen at {:?}",
        end - client.start
    );
}

#[test]
fn full_data_frames_reuse_the_output_buffer_until_the_download_finishes() {
    struct Download;
    impl Handler for Download {
        fn respond(&self, _: &HttpContext) -> crate::Reply {
            crate::StreamResponse::new(200, vec![], Some((3 * CHUNK) as u64), io::repeat(42)).into()
        }
    }
    let mut client = Client::new();
    headers(&mut client.peer.input, 1, true, POST);
    assert!(client.tick_with(0, &Download));
    assert!(client.tick_with(1, &Download));
    assert!(client.session.output.capacity() >= CHUNK + 9);
    let buffer = client.session.output.as_ptr();
    assert!(client.tick_with(2, &Download));
    assert_eq!(client.session.output.as_ptr(), buffer);
    assert!(client.tick_with(3, &Download));
    assert!(client.session.output.capacity() <= CHUNK);

    // RST_STREAM can remove the final stream without producing another flush.
    headers(&mut client.peer.input, 3, true, POST);
    assert!(client.tick_with(4, &Download));
    assert!(client.tick_with(5, &Download));
    assert!(client.session.output.capacity() >= CHUNK + 9);
    reset(&mut client.peer.input, 3, CANCEL);
    assert!(client.tick_with(6, &Download));
    assert!(client.session.streams.is_empty());
    assert!(client.session.output.capacity() <= CHUNK);
}

crate::parity::tests!();

fn run_compression(
    cfg: HttpConfig,
    router: crate::Router,
    method: &str,
    accept: &str,
) -> (Fields, Vec<u8>) {
    let mut client = Client::new();
    client.cfg = cfg;
    // Literal :method and accept-encoding with indexed names (2 and 16).
    let mut block = vec![2, method.len() as u8];
    block.extend_from_slice(method.as_bytes());
    block.extend_from_slice(b"\x86\x84\x01\x0cexample.test\x0f\x01");
    block.push(accept.len() as u8);
    block.extend_from_slice(accept.as_bytes());
    headers(&mut client.peer.input, 1, true, &block);
    for ms in 0..64 {
        assert!(client.tick_with(ms, &router));
        if !client.logs.is_empty()
            && client.session.output.is_empty()
            && client.session.streams.is_empty()
        {
            break;
        }
    }
    split_response(&client.peer.wire)
}

fn split_response(mut wire: &[u8]) -> (Fields, Vec<u8>) {
    let mut fields = Vec::new();
    let mut body = Vec::new();
    while let Some(frame) = parse(wire).unwrap() {
        if frame.id == 1 {
            match frame.kind {
                HEADERS => {
                    fields = hpack::Decoder::default()
                        .decode(frame.payload, 1024)
                        .unwrap()
                        .unwrap()
                }
                DATA => body.extend_from_slice(frame.payload),
                _ => panic!("unexpected frame {frame:?}"),
            }
            if frame.flags & END_STREAM != 0 {
                return (fields, body);
            }
        }
        wire = &wire[9 + frame.payload.len()..];
    }
    panic!("response did not finish");
}

fn run_parity(case: crate::parity::Case) {
    use crate::parity::{Probe, check_fields};
    let probe = Probe::new(case);
    let mut client = Client::new();
    client.cfg = case.config();
    let mut block = b"\x83\x86\x84\x01\x0cexample.test".to_vec();
    if case.has_length() {
        block.extend_from_slice(b"\x00\x0econtent-length\x013");
    }
    headers(&mut client.peer.input, 1, case.end_on_headers(), &block);
    let log = probe.run(|ms, body| {
        if let Some(bytes) = body {
            push(&mut client.peer.input, DATA, END_STREAM, 1, bytes);
        }
        client.tick_with(ms, &probe);
        std::mem::take(&mut client.logs)
    });
    let (fields, body) = split_response(&client.peer.wire);
    check_fields(&log, &fields);
    if case == crate::parity::Case::TimeoutFallback {
        assert_eq!(body, b"stale");
    }
}
