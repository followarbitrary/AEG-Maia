use super::*;
use crate::admission::Admission;
use crate::{Continuation, PhaseAction};
use std::sync::Mutex;
use std::task::Poll;

#[test]
fn early_response_validates_headers_and_waits_for_a_valid_upload() {
    let now = Instant::now();
    let cfg = HttpConfig::default();
    let mut worker = ExchangeContext::new(Connector::new(), TimerService::new(), &cfg);
    worker.phases = crate::phase::test_early(&cfg);
    let worker = Arc::new(worker);
    let app = TestHandler::new();
    let upload =
        b"POST /probe HTTP/1.1\r\nHost: example.test\r\nTransfer-Encoding: chunked\r\n\r\n";
    let mut valid = upload.to_vec();
    valid.extend_from_slice(b"3\r\nabc\r\n0\r\n\r\n");
    let mut malformed = upload.to_vec();
    malformed.extend_from_slice(b"ZZ\r\n");
    for (bytes, status) in [
        (request("/probe"), 203),
        (valid, 203),
        (malformed, 400),
        (request("/probe/malformed"), 500),
    ] {
        let mut state = State::new(now);
        state.exchanges = Some(worker.clone());
        let mut io = ScriptedIo::new(&bytes);
        let result = tick(&mut state, &mut io, &cfg, &app, false, now);
        assert_eq!(result.logs[0].status, status);
        assert!(text(&io).starts_with(&format!("HTTP/1.1 {status} ")));
        assert_eq!(text(&io).ends_with("early"), status == 203);
    }
    assert_eq!(app.count(), 0);
}

#[derive(Default)]
struct Gate {
    starts: AtomicUsize,
    drops: AtomicUsize,
    buffered: AtomicUsize,
    result: Mutex<Option<Result<(), u16>>>,
    waker: Mutex<Option<Waker>>,
}

impl Gate {
    fn complete(&self, result: Result<(), u16>) {
        *self.result.lock().unwrap() = Some(result);
        let signal = self.waker.lock().unwrap().take().unwrap();
        signal.wake();
    }
}

struct Wait(Arc<Gate>);

impl Continuation for Wait {
    fn poll(&mut self, _: &ExchangeContext, waker: &Waker, _: Instant) -> Poll<Result<(), u16>> {
        if let Some(done) = self.0.result.lock().unwrap().take() {
            return Poll::Ready(done);
        }
        *self.0.waker.lock().unwrap() = Some(waker.clone());
        Poll::Pending
    }

    fn buffered_bytes(&self) -> usize {
        self.0.buffered.load(Ordering::Relaxed)
    }
}

impl Drop for Wait {
    fn drop(&mut self) {
        self.0.waker.lock().unwrap().take();
        self.0.drops.fetch_add(1, Ordering::Relaxed);
    }
}

fn gated(now: Instant, cfg: &HttpConfig) -> (State, Arc<Gate>) {
    let gate = Arc::new(Gate::default());
    let mut worker = ExchangeContext::new(Connector::new(), TimerService::new(), cfg);
    let shared = gate.clone();
    crate::phase::test_access(&mut worker, move |ctx| {
        if ctx.path() != "/wait" {
            return PhaseAction::Next;
        }
        assert!(ctx.body.is_empty());
        shared.starts.fetch_add(1, Ordering::Relaxed);
        PhaseAction::Suspend(Box::new(Wait(shared.clone())))
    });
    let mut state = State::new(now);
    state.exchanges = Some(Arc::new(worker));
    state.waker = Some(Waker::noop().clone());
    (state, gate)
}

const EXPECT: &[u8] =
    b"POST /wait HTTP/1.1\r\nHost: example.test\r\nExpect: 100-continue\r\nContent-Length: 3\r\n\r\n";

#[test]
fn busy_proxy_admission_preserves_the_body_pipeline_and_single_access_callback() {
    let now = Instant::now();
    let cfg = HttpConfig {
        trusted_proxies: vec!["10.0.0.1".parse().unwrap()],
        max_connections_per_ip: 0,
        ..HttpConfig::default()
    };
    let app = TestHandler::new();
    let (mut state, gate) = gated(now, &cfg);
    let admission = Admission::new(cfg.max_buffer_bytes);
    state.lease = admission.acquire("10.0.0.1:90".parse().unwrap(), &cfg);
    let mut input = EXPECT[..EXPECT.len() - 2].to_vec();
    input.extend(b"X-Forwarded-For: 192.0.2.1\r\n\r\nabc");
    input.extend(request("/next"));
    let mut io = ScriptedIo::new(&input);
    let mut ids = ["first", "second"].into_iter();
    let mut drive = |s: &mut State, io: &mut ScriptedIo, t| {
        s.tick(
            io,
            &cfg,
            &app,
            false,
            &mut |_| ids.next().map(String::from),
            t,
        )
    };
    admission.set_fixture_busy(true);
    let pending = drive(&mut state, &mut io, now);
    assert!(pending.alive && pending.logs.is_empty() && state.waiting);
    let retry = state.wake_at.unwrap();
    assert_eq!(state.deadline(&cfg), Some(retry));
    assert_eq!(state.input, input);
    assert!(state.lease.as_ref().unwrap().covers(state.retained_bytes()));
    assert_eq!(gate.starts.load(Ordering::Relaxed), 0);
    assert_eq!(app.count(), 0);
    assert!(io.output.is_empty());
    admission.set_fixture_busy(false);
    let pending = drive(&mut state, &mut io, retry);
    assert!(pending.alive && pending.logs.is_empty() && state.waiting);
    assert!(io.output.is_empty());
    assert_eq!(io.read_calls, 1);
    let client = "192.0.2.1:88".parse().unwrap();
    let mut stricter = cfg.clone();
    stricter.max_connections_per_ip = 1;
    assert!(admission.acquire(client, &stricter).is_none());
    gate.complete(Ok(()));
    // Closing the first IP reservation and opening the next one both
    // encounter a busy table. The refund must precede the next admission.
    admission.set_fixture_busy(true);
    let flushed = drive(&mut state, &mut io, retry);
    assert!(flushed.alive && state.waiting);
    assert_eq!(flushed.logs.len(), 1);
    assert_eq!(flushed.logs[0].request_id, "first");
    assert_eq!(flushed.logs[0].client_ip, Some(client.ip()));
    admission.set_fixture_busy(false);
    let retry = state.wake_at.unwrap();
    let done = drive(&mut state, &mut io, retry);
    assert!(done.alive && !state.waiting);
    assert_eq!(gate.starts.load(Ordering::Relaxed), 1);
    assert_eq!(app.count(), 2);
    assert_eq!(done.logs.len(), 1);
    assert_eq!(done.logs[0].request_id, "second");
    assert!(text(&io).contains("\r\n\r\nabcHTTP/1.1 200 "));
    assert!(text(&io).ends_with("/next"));
    assert!(admission.acquire(client, &stricter).is_some());
}

#[test]
fn phase_log_sees_final_status_before_request_id_reuse_without_access_logging() {
    #[derive(Clone, Default)]
    struct Observer(Arc<Mutex<Vec<Option<u16>>>>);

    impl crate::HttpSubmodule for Observer {
        fn name(&self) -> &'static str {
            "observer"
        }

        fn register(
            &self,
            _: &toml::Table,
            phases: &mut crate::PhaseRegistry,
        ) -> Result<(), String> {
            phases.register(crate::Phase::Log, 0, Arc::new(self.clone()))
        }
    }

    impl crate::PhaseHandler for Observer {
        fn log(&self, record: crate::PhaseLog<'_>) {
            assert_eq!(record.request_id, "transport-id");
            self.0.lock().unwrap().push(record.status);
        }
    }

    let now = Instant::now();
    let cfg = HttpConfig {
        access_log: false,
        phase_modules: vec![toml::from_str("name = 'observer'").unwrap()],
        ..Default::default()
    };
    let observer = Observer::default();
    let mut worker = ExchangeContext::new(Connector::new(), TimerService::new(), &cfg);
    worker.phases =
        crate::phase::PhaseEngine::compile(&cfg, &[Box::new(observer.clone())]).unwrap();
    let mut state = State::new(now);
    state.exchanges = Some(Arc::new(worker));
    let mut app = TestHandler::new();
    for invalid in [false, true] {
        app.invalid = invalid;
        let mut io = ScriptedIo::new(&request("/log"));
        let result = tick(&mut state, &mut io, &cfg, &app, false, now);
        assert!(result.logs.is_empty());
    }
    assert_eq!(*observer.0.lock().unwrap(), [Some(200), Some(500)]);

    // A parsed head may time out or exceed the buffer budget while
    // waiting for IP admission, before the access phase can start.
    for budget in [4096, 128 * 1024] {
        let cfg = HttpConfig {
            max_connections: 4,
            max_buffer_bytes: budget,
            trusted_proxies: vec!["10.0.0.1".parse().unwrap()],
            body_timeout_ms: 1,
            ..cfg.clone()
        };
        let admission = Admission::new(budget);
        let mut pending = State::new(now);
        pending.exchanges = state.exchanges.clone();
        pending.lease = admission.acquire("10.0.0.1:90".parse().unwrap(), &cfg);
        admission.set_fixture_busy(true);
        let mut io =
            ScriptedIo::new(b"POST /log HTTP/1.1\r\nHost: test\r\nContent-Length: 1\r\n\r\na");
        let first = tick(&mut pending, &mut io, &cfg, &app, false, now);
        assert!(first.logs.is_empty());
        if first.alive {
            let timeout = tick(
                &mut pending,
                &mut io,
                &cfg,
                &app,
                false,
                now + Duration::from_millis(1),
            );
            assert!(!timeout.alive && timeout.logs.is_empty());
        }
    }
    assert_eq!(
        *observer.0.lock().unwrap(),
        [Some(200), Some(500), Some(503), Some(408)]
    );
}

#[test]
fn resumed_access_delivers_same_packet_body_then_pipeline_before_parking() {
    let now = Instant::now();
    let cfg = HttpConfig::default();
    let app = TestHandler::new();
    let (mut state, gate) = gated(now, &cfg);
    let mut io = ScriptedIo::new(EXPECT);
    io.input.extend(b"abc");
    io.input.extend(request("/next"));
    let mut ids = ["first", "second"].into_iter();
    let mut drive = |state: &mut State, io: &mut ScriptedIo| {
        state.tick(
            io,
            &cfg,
            &app,
            false,
            &mut |_| ids.next().map(String::from),
            now,
        )
    };
    let blocked = drive(&mut state, &mut io);
    assert!(blocked.alive && blocked.logs.is_empty() && state.waiting);
    assert_eq!(io.read_calls, 1);
    assert!(io.input.is_empty());
    assert!(io.output.is_empty());
    assert_eq!(app.count(), 0);
    gate.complete(Ok(()));
    let done = drive(&mut state, &mut io);
    assert!(done.alive && !state.waiting);
    // ScriptedIo cannot confirm a drained Linux read edge. Only a final
    // WouldBlock probe is needed after both buffered replies are flushed.
    assert_eq!(io.read_calls, if cfg!(target_os = "linux") { 2 } else { 1 });
    assert_eq!(gate.starts.load(Ordering::Relaxed), 1);
    assert_eq!(gate.drops.load(Ordering::Relaxed), 1);
    assert_eq!(app.count(), 2);
    assert_eq!(done.logs.len(), 2);
    assert_eq!(done.logs[0].request_id, "first");
    assert_eq!(done.logs[1].request_id, "second");
    let wire = text(&io);
    assert!(!wire.contains("100 Continue"));
    assert!(wire.contains("\r\n\r\nabcHTTP/1.1 200 "));
    assert!(wire.ends_with("/next"));
}

#[cfg(target_os = "linux")]
#[test]
fn access_wake_drains_the_remaining_read_edge_and_fin() {
    let now = Instant::now();
    let cfg = HttpConfig::default();
    let app = TestHandler::new();
    let (mut state, gate) = gated(now, &cfg);
    let first = request("/wait");
    let mut io = ScriptedIo::new(&first);
    io.input.extend(request("/next"));
    io.read_quantum = first.len();
    io.eof = true;

    let blocked = tick(&mut state, &mut io, &cfg, &app, false, now);
    assert!(blocked.alive && state.waiting && blocked.logs.is_empty());
    assert_eq!(io.read_calls, 1);
    assert!(!io.input.is_empty());
    gate.complete(Ok(()));
    let done = tick(&mut state, &mut io, &cfg, &app, false, now);
    assert!(!done.alive);
    assert_eq!(io.read_calls, 3);
    assert_eq!(io.write_calls, 2);
    assert_eq!(
        done.logs.iter().map(AccessLog::path).collect::<Vec<_>>(),
        [Some("/wait"), Some("/next")]
    );
}

#[test]
fn suspended_access_keeps_proxy_lease_and_defers_continue_and_upload_rate_clock() {
    let now = Instant::now();
    let cfg = HttpConfig {
        trusted_proxies: vec!["10.0.0.1".parse().unwrap()],
        max_connections_per_ip: 1,
        min_read_grace_ms: 50,
        body_timeout_ms: 2_000,
        ..HttpConfig::default()
    };
    let app = TestHandler::new();
    let (mut state, gate) = gated(now, &cfg);
    let admission = Admission::new(cfg.max_buffer_bytes);
    let client = "192.0.2.1:88".parse().unwrap();
    state.lease = admission.acquire("10.0.0.1:90".parse().unwrap(), &cfg);
    let mut io = ScriptedIo::new(&EXPECT[..EXPECT.len() - 2]);
    io.input.extend(b"X-Forwarded-For: 192.0.2.1\r\n\r\n");
    let initial = tick(&mut state, &mut io, &cfg, &app, false, now);
    assert!(initial.alive && initial.logs.is_empty() && state.waiting);
    assert_eq!(state.deadline(&cfg), Some(cfg.body_deadline(now)));
    assert!(admission.acquire(client, &cfg).is_none());
    let later = now + Duration::from_millis(500);
    assert!(tick(&mut state, &mut io, &cfg, &app, false, later).alive);
    assert!(io.output.is_empty());
    assert_eq!(io.read_calls, 1);
    gate.complete(Ok(()));
    assert!(tick(&mut state, &mut io, &cfg, &app, false, later).alive);
    assert_eq!(text(&io), "HTTP/1.1 100 Continue\r\n\r\n");
    assert!(admission.acquire(client, &cfg).is_none());
    io.input.extend(b"abc");
    let done = tick(&mut state, &mut io, &cfg, &app, false, later);
    assert_eq!(done.logs.len(), 1);
    assert_eq!(done.logs[0].status, 200);
    assert_eq!(done.logs[0].client_ip, Some(client.ip()));
    assert_eq!(text(&io).matches("100 Continue").count(), 1);
    assert!(admission.acquire(client, &cfg).is_some());
}

#[test]
fn access_waker_resumes_bodyless_denial_and_preserves_the_next_request() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let (stream, _peer) = core_pair(&listener);
    let now = Instant::now();
    let cfg = HttpConfig::default();
    let app = Arc::new(TestHandler::new());
    let (mut state, gate) = gated(now, &cfg);
    // Preload the pipeline so the only event after suspension is the
    // continuation's notification through the real connection scheduler.
    state.input = request("/wait");
    state.input.extend(request("/next"));
    state.request_started = Some(now);
    let mut conn = Connection::new(stream, now);
    conn.state = state;
    let mut scheduler = Scheduler::new(TimerService::new());
    scheduler.insert(conn, &cfg, app.clone()).unwrap();
    scheduler.wake_all();
    assert!(scheduler.tick(&cfg, false).unwrap().is_empty());
    assert!(!scheduler.has_pending_work());
    gate.complete(Err(403));
    assert!(scheduler.has_pending_work());
    let logs = scheduler.tick(&cfg, false).unwrap();
    assert_eq!(
        logs.iter().map(|r| r.status).collect::<Vec<_>>(),
        [403, 200]
    );
    assert_ne!(logs[0].request_id, logs[1].request_id);
    assert_eq!(app.count(), 1);
    assert!(!scheduler.has_pending_work());
}

#[test]
fn access_denial_closes_before_unconsumed_upload_and_pipeline() {
    let now = Instant::now();
    let cfg = HttpConfig::default();
    let app = TestHandler::new();
    let (mut state, gate) = gated(now, &cfg);
    let mut io = ScriptedIo::new(EXPECT);
    io.input.extend(b"abc");
    io.input.extend(request("/next"));
    assert!(tick(&mut state, &mut io, &cfg, &app, false, now).alive);
    gate.complete(Err(403));
    let done = tick(&mut state, &mut io, &cfg, &app, false, now);
    assert!(!done.alive);
    assert_eq!(done.logs.len(), 1);
    assert_eq!(done.logs[0].status, 403);
    assert!(text(&io).starts_with("HTTP/1.1 403 "));
    assert_eq!(app.count(), 0);
}

#[test]
fn access_timeout_precedes_late_success_and_cancels_the_task_once() {
    let now = Instant::now();
    let cfg = HttpConfig {
        header_timeout_ms: 1,
        body_timeout_ms: 10,
        idle_timeout_ms: 20,
        ..HttpConfig::default()
    };
    let app = TestHandler::new();
    for (wire, ms, status) in [(request("/wait"), 20, 504), (EXPECT.to_vec(), 10, 408)] {
        let (mut state, gate) = gated(now, &cfg);
        let mut io = ScriptedIo::new(&wire);
        assert!(tick(&mut state, &mut io, &cfg, &app, false, now).alive);
        let deadline = now + Duration::from_millis(ms);
        assert_eq!(state.deadline(&cfg), Some(deadline));
        gate.complete(Ok(()));
        let done = tick(&mut state, &mut io, &cfg, &app, false, deadline);
        assert!(!done.alive);
        assert_eq!(done.logs.len(), 1);
        assert_eq!(done.logs[0].status, status);
        assert_eq!(gate.drops.load(Ordering::Relaxed), 1);
        assert_eq!(app.count(), 0);
        assert!(!text(&io).contains("100 Continue"));
    }
}

#[test]
fn paused_access_recharges_growth_and_releases_on_drop() {
    let now = Instant::now();
    let cfg = HttpConfig::default();
    let app = TestHandler::new();
    for grow in [true, false] {
        let (mut state, gate) = gated(now, &cfg);
        let mut io = ScriptedIo::new(&request("/wait"));
        assert!(tick(&mut state, &mut io, &cfg, &app, false, now).alive);
        if grow {
            gate.buffered.store(cfg.max_buffer_bytes, Ordering::Relaxed);
            let done = tick(&mut state, &mut io, &cfg, &app, false, now);
            assert!(!done.alive);
            assert_eq!(done.logs[0].status, 503);
        }
        drop(state);
        assert_eq!(gate.drops.load(Ordering::Relaxed), 1);
        assert!(gate.waker.lock().unwrap().is_none());
        assert_eq!(app.count(), 0);
    }
}
