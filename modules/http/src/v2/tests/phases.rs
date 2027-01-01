use super::*;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::Poll;

const EXPECT: &[u8] = b"\x83\x86\x84\x01\x01a\x0f\x14\x0c100-continue";

#[test]
fn early_response_does_not_affect_sibling_streams() {
    let mut client = Client::new();
    client.worker.phases = crate::phase::test_early(&client.cfg);
    headers(
        &mut client.peer.input,
        1,
        true,
        b"\x82\x86\x04\x06/probe\x01\x01a",
    );
    headers(&mut client.peer.input, 3, true, POST);
    assert!(client.tick(0));
    let mut replies = statuses(&client.peer.wire);
    replies.sort_unstable();
    assert_eq!(replies, [(1, 203), (3, 200)]);
    assert!(client.peer.wire.windows(5).any(|bytes| bytes == b"early"));
}

#[derive(Default)]
struct Gate {
    signal: Mutex<Option<Waker>>,
    status: AtomicUsize,
    buffered: AtomicUsize,
    drops: AtomicUsize,
}

struct Wait(Arc<Gate>);

impl crate::Continuation for Wait {
    fn poll(&mut self, _: &ExchangeContext, waker: &Waker, _: Instant) -> Poll<Result<(), u16>> {
        *self.0.signal.lock().unwrap() = Some(waker.clone());
        match self.0.status.load(Ordering::Acquire) {
            0 => Poll::Pending,
            200 => Poll::Ready(Ok(())),
            status => Poll::Ready(Err(status as u16)),
        }
    }

    fn buffered_bytes(&self) -> usize {
        self.0.buffered.load(Ordering::Relaxed)
    }
}

impl Drop for Wait {
    fn drop(&mut self) {
        self.0.drops.fetch_add(1, Ordering::Relaxed);
    }
}

fn waiting() -> (Client, Arc<Gate>) {
    let mut client = Client::new();
    let gate = Arc::new(Gate::default());
    let state = gate.clone();
    crate::phase::test_access(&mut client.worker, move |ctx| {
        if ctx.header("expect").is_some() {
            crate::PhaseAction::Suspend(Box::new(Wait(state.clone())))
        } else {
            crate::PhaseAction::Next
        }
    });
    headers(&mut client.peer.input, 1, false, EXPECT);
    assert!(client.tick(0));
    assert!(client.logs.is_empty());
    assert!(gate.signal.lock().unwrap().is_some());
    (client, gate)
}

fn statuses(mut wire: &[u8]) -> Vec<(u32, u16)> {
    let mut decoder = hpack::Decoder::default();
    let mut statuses = Vec::new();
    while let Some(frame) = parse(wire).unwrap() {
        if frame.kind == HEADERS {
            let fields = decoder.decode(frame.payload, 1024).unwrap().unwrap();
            let status = std::str::from_utf8(&fields[0].1).unwrap().parse().unwrap();
            statuses.push((frame.id, status));
        }
        wire = &wire[9 + frame.payload.len()..];
    }
    statuses
}

#[test]
fn access_waker_resumes_its_stream_before_continue_without_delaying_a_sibling() {
    let (mut client, gate) = waiting();
    headers(&mut client.peer.input, 3, true, POST);
    // No client read-rate timeout while the application blocks the upload.
    assert!(client.tick(1500));
    assert_eq!(statuses(&client.peer.wire), [(3, 200)]);
    let signal = gate.signal.lock().unwrap().take().unwrap();
    gate.status.store(200, Ordering::Release);
    signal.wake_by_ref();
    signal.wake_by_ref();
    assert!(client.tick(1501));
    assert_eq!(statuses(&client.peer.wire), [(3, 200), (1, 100)]);
    push(&mut client.peer.input, DATA, END_STREAM, 1, b"ok");
    assert!(client.tick(1502));
    assert!(client.tick(1503));
    assert_eq!(statuses(&client.peer.wire), [(3, 200), (1, 100), (1, 200)]);
    assert_eq!(gate.drops.load(Ordering::Relaxed), 1);
}

#[test]
fn access_preserves_data_and_fin_without_returning_credit_or_sending_late_continue() {
    struct Upload;
    impl Handler for Upload {
        fn handle(&self, ctx: &HttpContext) -> Response {
            assert_eq!(ctx.body, b"payload");
            App.handle(ctx)
        }
    }
    let (mut client, gate) = waiting();
    push(&mut client.peer.input, DATA, END_STREAM, 1, b"payload");
    assert!(client.tick_with(1, &Upload));
    let stream = client.session.streams.get_mut(1).unwrap();
    assert_eq!(stream.queued(), 7);
    assert_eq!(stream.uncredited, 7);
    assert!(statuses(&client.peer.wire).is_empty());
    gate.status.store(200, Ordering::Release);
    gate.signal.lock().unwrap().take().unwrap().wake();
    for ms in 2..5 {
        assert!(client.tick_with(ms, &Upload));
    }
    assert_eq!(statuses(&client.peer.wire), [(1, 200)]);
}

#[test]
fn access_deadlines_survive_data_and_do_not_allow_a_late_wake() {
    for (body_timeout, status) in [(500, 408), (30_000, 504)] {
        let (mut client, gate) = waiting();
        client.cfg.body_timeout_ms = body_timeout;
        let limit = body_timeout.min(client.cfg.idle_timeout_ms);
        push(&mut client.peer.input, DATA, 0, 1, b"partial");
        assert!(client.tick(limit - 1));
        assert!(statuses(&client.peer.wire).is_empty());
        assert!(client.tick(limit));
        assert_eq!(gate.drops.load(Ordering::Relaxed), 1);
        gate.signal.lock().unwrap().take().unwrap().wake();
        assert!(client.tick(limit + 1));
        assert_eq!(statuses(&client.peer.wire), [(1, status)]);
    }
}

#[test]
fn reset_drops_the_access_task_and_invalidates_its_waker() {
    let (mut client, gate) = waiting();
    reset(&mut client.peer.input, 1, CANCEL);
    assert!(client.tick(1));
    assert_eq!(gate.drops.load(Ordering::Relaxed), 1);
    gate.status.store(200, Ordering::Release);
    gate.signal.lock().unwrap().take().unwrap().wake();
    headers(&mut client.peer.input, 3, true, POST);
    assert!(client.tick(2));
    assert_eq!(statuses(&client.peer.wire), [(3, 200)]);
}

#[test]
fn access_denial_and_task_growth_reject_without_continue_or_content() {
    for status in [403, 503] {
        let (mut client, gate) = waiting();
        if status == 403 {
            gate.status.store(403, Ordering::Release);
        } else {
            gate.buffered
                .store(client.cfg.max_buffer_bytes, Ordering::Relaxed);
        }
        gate.signal.lock().unwrap().take().unwrap().wake();
        assert!(client.tick(1));
        assert_eq!(gate.drops.load(Ordering::Relaxed), 1);
        assert_eq!(statuses(&client.peer.wire), [(1, status)]);
        assert_eq!(client.logs.len(), 1);
    }
}

#[test]
fn log_observer_sees_commit_reset_and_head_budget_failure_with_access_log_off() {
    #[derive(Clone, Default)]
    struct Audit(Arc<Mutex<Vec<Option<u16>>>>);
    impl crate::HttpSubmodule for Audit {
        fn name(&self) -> &'static str {
            "audit"
        }
        fn register(
            &self,
            _: &toml::Table,
            phases: &mut crate::PhaseRegistry,
        ) -> Result<(), String> {
            phases.register(crate::Phase::Log, 0, Arc::new(self.clone()))
        }
    }
    impl crate::PhaseHandler for Audit {
        fn log(&self, record: crate::PhaseLog<'_>) {
            assert!(!record.request_id.is_empty());
            self.0.lock().unwrap().push(record.status);
        }
    }

    let mut client = Client::new();
    client.cfg.access_log = false;
    let observer = Audit::default();
    let config = toml::from_str(
        "phase_modules = [{name='audit'}, {name='delay', options={ms=500, path='/wait'}}]",
    )
    .unwrap();
    client.worker.phases = crate::phase::PhaseEngine::compile(
        &HttpConfig::parse(Some(&config)).unwrap(),
        &[Box::new(observer.clone())],
    )
    .unwrap();
    headers(&mut client.peer.input, 1, true, POST);
    headers(
        &mut client.peer.input,
        3,
        true,
        b"\x83\x86\x04\x05/wait\x01\x01a",
    );
    assert!(client.tick(0));
    assert_eq!(client.worker.timers.len(), 1);
    reset(&mut client.peer.input, 3, CANCEL);
    assert!(client.tick(1));
    assert!(client.worker.timers.is_empty());
    // With no spare memory the last stream can keep only an inline ID.
    assert!(client.session.lease.retain(client.cfg.max_buffer_bytes));
    headers(&mut client.peer.input, 5, true, POST);
    assert!(client.tick(2));
    assert_eq!(statuses(&client.peer.wire), [(1, 200), (5, 503)]);
    assert_eq!(*observer.0.lock().unwrap(), [Some(200), None, Some(503)]);
    // When reset in the same input batch, the low-budget rejection never
    // commits HEADERS. Its inline request ID must still reach the observer.
    assert!(client.session.lease.retain(client.cfg.max_buffer_bytes));
    headers(&mut client.peer.input, 7, true, POST);
    reset(&mut client.peer.input, 7, CANCEL);
    assert!(client.tick(3));
    assert_eq!(statuses(&client.peer.wire), [(1, 200), (5, 503)]);
    assert_eq!(
        *observer.0.lock().unwrap(),
        [Some(200), None, Some(503), None]
    );
    assert!(client.logs.is_empty());
}

#[test]
fn log_phase_sees_committed_status_and_is_excluded_from_rejected_head_timing() {
    #[derive(Clone, Default)]
    struct Observer {
        statuses: Arc<Mutex<Vec<Option<u16>>>>,
        entered: Arc<Mutex<Option<Instant>>>,
    }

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
            *self.entered.lock().unwrap() = Some(Instant::now());
            self.statuses.lock().unwrap().push(record.status);
        }
    }

    let mut client = Client::new();
    client.cfg.access_log = false;
    client
        .cfg
        .phase_modules
        .push(toml::from_str("name = 'observer'").unwrap());
    let observer = Observer::default();
    client.worker.phases =
        crate::phase::PhaseEngine::compile(&client.cfg, &[Box::new(observer.clone())]).unwrap();
    headers(&mut client.peer.input, 1, true, POST);
    assert!(client.tick(0));
    assert_eq!(statuses(&client.peer.wire), [(1, 200)]);
    assert!(client.logs.is_empty());
    assert_eq!(*observer.statuses.lock().unwrap(), [Some(200)]);

    // A head that cannot fit the lease keeps only its ID and Log observers.
    // Its elapsed time must stop before the callback, just like a normal head.
    client.cfg.access_log = true;
    assert!(client.session.lease.retain(client.cfg.max_buffer_bytes));
    headers(&mut client.peer.input, 3, true, POST);
    assert!(client.tick(0));
    assert_eq!(*observer.statuses.lock().unwrap(), [Some(200), Some(503)]);
    let entered = observer.entered.lock().unwrap().unwrap();
    assert_eq!(client.logs[0].status, 503);
    assert!(client.logs[0].request_time.unwrap() <= entered.duration_since(client.start));
}

#[test]
fn extended_connect_waits_for_access_and_keeps_early_data_until_allowed() {
    use super::websocket::{CONNECT, TEXT, data, enabled};
    use crate::websocket::Echo;

    for status in [200, 403] {
        let mut client = enabled(Client::new());
        // The two-byte WebSocket message fits. Its eight-byte masked
        // frame would exceed the same limit if treated as an HTTP upload.
        client.cfg.max_body_bytes = 2;
        client.cfg.body_timeout_ms = 500;
        let gate = Arc::new(Gate::default());
        let state = gate.clone();
        crate::phase::test_access(&mut client.worker, move |ctx| {
            assert_eq!(ctx.method, "CONNECT");
            crate::PhaseAction::Suspend(Box::new(Wait(state.clone())))
        });
        headers(&mut client.peer.input, 1, false, CONNECT);
        push(&mut client.peer.input, DATA, 0, 1, TEXT);
        assert!(client.tick_with(0, &Echo));
        // Pass the upload deadline and read-rate grace while Access waits.
        assert!(client.tick_with(1500, &Echo));
        assert!(statuses(&client.peer.wire).is_empty());
        assert_eq!(
            client.session.streams.get_mut(1).unwrap().queued(),
            TEXT.len()
        );
        gate.status.store(status, Ordering::Release);
        gate.signal.lock().unwrap().take().unwrap().wake();
        for ms in 1501..1506 {
            assert!(client.tick_with(ms, &Echo));
        }
        assert_eq!(statuses(&client.peer.wire), [(1, status as u16)]);
        assert_eq!(client.logs.len(), 1);
        assert_eq!(client.logs[0].status, status as u16);
        if status == 200 {
            assert_eq!(data(&client, 1), b"\x81\x02ok");
        } else {
            assert!(data(&client, 1).is_empty());
            assert!(client.session.streams.is_empty());
        }
    }
}

#[test]
fn rewritten_extended_connect_cannot_bypass_access_denial() {
    use super::websocket::{CONNECT, enabled};
    let mut client = enabled(Client::new());
    let config = toml::from_str(
        "phase_modules = [{name='rewrite',options={from='/',to='/private'}}, \
                          {name='deny',options={path='/private',status=403}}]",
    )
    .unwrap();
    client.worker.phases = crate::phase::PhaseEngine::compile(&config, &[]).unwrap();
    headers(&mut client.peer.input, 1, false, CONNECT);
    assert!(client.tick_with(0, &crate::websocket::Echo));
    assert_eq!(statuses(&client.peer.wire), [(1, 403)]);
    assert_eq!(client.logs[0].path(), Some("/private"));
    assert!(client.session.streams.is_empty());
}
