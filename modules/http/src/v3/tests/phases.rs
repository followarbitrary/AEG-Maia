use super::*;
use std::sync::Mutex;
use std::task::{Poll, Wake};

#[test]
fn early_response_is_framed_and_logged_on_the_request_stream() {
    let mut session = Session::new(HttpConfig::default(), Echo);
    Arc::get_mut(&mut session.app.exchanges).unwrap().phases =
        crate::phase::test_early(&session.app.config);
    let mut request = session.open(&method_head(b"GET", b"/probe", &[]), true);
    assert_eq!(request.reply(&mut session, 0, 203), b"early");
}

#[derive(Default)]
struct Gate {
    waker: Mutex<Option<Waker>>,
    status: AtomicUsize,
    buffered: AtomicUsize,
    drops: AtomicUsize,
}

struct Wait(Arc<Gate>);

impl crate::Continuation for Wait {
    fn poll(&mut self, _: &ExchangeContext, waker: &Waker, _: Instant) -> Poll<Result<(), u16>> {
        *self.0.waker.lock().unwrap() = Some(waker.clone());
        match self.0.status.load(Ordering::Relaxed) {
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
        self.0.waker.lock().unwrap().take();
        self.0.drops.fetch_add(1, Ordering::Relaxed);
    }
}

fn gated(config: HttpConfig) -> (Session, Arc<Gate>) {
    let mut session = Session::new(config, Echo);
    let gate = Arc::new(Gate::default());
    let state = gate.clone();
    let worker = Arc::get_mut(&mut session.app.exchanges).unwrap();
    crate::phase::test_access(worker, move |ctx| {
        if ctx.path() == "/free" {
            return crate::PhaseAction::Next;
        }
        assert!(ctx.body.is_empty());
        crate::PhaseAction::Suspend(Box::new(Wait(state.clone())))
    });
    (session, gate)
}

fn expect() -> Vec<u8> {
    head(b"/sink", &[(b"expect", b"100-continue")])
}

#[test]
fn access_defers_continue_and_the_rate_clock_without_blocking_a_sibling() {
    struct Signal(AtomicBool);
    impl Wake for Signal {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::Relaxed);
        }
    }
    let signal = Arc::new(Signal(AtomicBool::new(false)));
    let (mut session, gate) = gated(HttpConfig {
        min_read_bytes_per_sec: 1024,
        min_read_grace_ms: 50,
        ..Default::default()
    });
    let mut upload = session.open(&expect(), false);
    upload
        .poll_limited(&mut session, 0, 0, &Waker::from(signal.clone()))
        .unwrap();
    assert!(Http3::receive_blocked(&upload.stream));
    assert!(upload.drain().is_empty());
    let mut free = session.open_id(4, &head(b"/free", &[]), true);
    free.reply(&mut session, 10, 200);
    gate.status.store(200, Ordering::Relaxed);
    assert!(!signal.0.load(Ordering::Relaxed));
    gate.waker.lock().unwrap().take().unwrap().wake();
    assert!(signal.0.load(Ordering::Relaxed));
    upload.tick(&mut session, 500).unwrap();
    assert!(!Http3::receive_blocked(&upload.stream));
    assert_eq!(frame::continue_response(), upload.drain());
    upload.append(&frame::data(b"ok"), true);
    assert_eq!(upload.reply(&mut session, 501, 201), b"ok");
    assert_eq!(gate.drops.load(Ordering::Relaxed), 1);
}

#[test]
fn access_keeps_data_in_quic_and_preserves_the_original_upload_on_fin() {
    for payload in [b"payload".as_slice(), b""] {
        let (mut session, gate) = gated(Default::default());
        let mut upload = session.open(&expect(), false);
        upload.tick(&mut session, 0).unwrap();
        let bytes = if payload.is_empty() {
            vec![]
        } else {
            frame::data(payload)
        };
        upload.append(&bytes, true);
        upload.tick(&mut session, 1).unwrap();
        assert_eq!(upload.rx, bytes);
        assert!(upload.drain().is_empty());
        gate.status.store(200, Ordering::Relaxed);
        assert_eq!(upload.reply(&mut session, 2, 201), payload);
    }
}

#[test]
fn access_ends_on_denial_absolute_upload_timeout_or_idle_without_continue() {
    for (fin, grant, elapsed, status) in [
        (false, 403, 1, 403),
        (false, 200, 500, 408),
        (true, 200, 2000, 504),
    ] {
        let (mut session, gate) = gated(HttpConfig {
            body_timeout_ms: 500,
            idle_timeout_ms: 2000,
            ..Default::default()
        });
        let mut upload = session.open(&expect(), fin);
        upload.tick(&mut session, 0).unwrap();
        assert!(upload.drain().is_empty());
        if fin {
            // Headers carrying FIN have no upload deadline.
            upload.tick(&mut session, 501).unwrap();
            assert!(upload.drain().is_empty());
        }
        gate.status.store(grant, Ordering::Relaxed);
        assert!(upload.reply(&mut session, elapsed, status).is_empty());
        assert_eq!(gate.drops.load(Ordering::Relaxed), 1);
        assert_eq!(session.logs.len(), 1);
    }
}

#[test]
fn access_buffer_growth_is_charged_and_cancellation_refunds_the_lease() {
    let (mut session, gate) = gated(Default::default());
    let initial = session.lease.buffer_limit();
    let mut client = session.open(&expect(), false);
    client.tick(&mut session, 0).unwrap();
    let remaining = session.lease.buffer_limit();
    gate.buffered.store(4096, Ordering::Relaxed);
    client.tick(&mut session, 1).unwrap();
    assert!(session.lease.buffer_limit() <= remaining - 4096);
    drop(client);
    assert_eq!(gate.drops.load(Ordering::Relaxed), 1);
    assert_eq!(session.lease.buffer_limit(), initial);
    let mut next = session.open_id(4, &expect(), false);
    next.tick(&mut session, 2).unwrap();
    gate.buffered.store(initial, Ordering::Relaxed);
    next.reply(&mut session, 3, 503);
    assert_eq!(gate.drops.load(Ordering::Relaxed), 2);
}

#[test]
fn suspended_stream_keeps_its_worker_access_order_and_drops_the_delay_timer() {
    let config = toml::from_str(
        "phase_modules = [{name='delay', options={ms=10}}, {name='deny', options={status=403}}]",
    )
    .unwrap();
    let config = HttpConfig::parse(Some(&config)).unwrap();
    let mut old = Session::new(config, Echo);
    Arc::get_mut(&mut old.app.exchanges).unwrap().phases =
        crate::phase::PhaseEngine::compile(&old.app.config, &[]).unwrap();
    let request = head(b"/", &[]);
    let mut waiting = old.open(&request, true);
    waiting.tick(&mut old, 0).unwrap();
    assert_eq!(old.app.exchanges.timers.len(), 1);
    assert!(old.logs.is_empty());
    let mut new = Session::new(Default::default(), Echo);
    new.open(&request, true).reply(&mut new, 0, 200);
    waiting.reply(&mut old, 10, 403);
    assert!(old.app.exchanges.timers.is_empty());
    assert_eq!(old.logs.len(), 1);
}

#[test]
fn phase_log_survives_access_log_disabled_and_drops_request_before_fin() {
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
            self.0.lock().unwrap().push(record.status);
        }
    }

    let mut session = Session::new(
        HttpConfig {
            access_log: false,
            phase_modules: vec![toml::from_str("name = 'observer'").unwrap()],
            ..Default::default()
        },
        Echo,
    );
    let observer = Observer::default();
    Arc::get_mut(&mut session.app.exchanges).unwrap().phases =
        crate::phase::PhaseEngine::compile(&session.app.config, &[Box::new(observer.clone())])
            .unwrap();
    let mut wire = head(b"/", &[(b"content-length", b"4096")]);
    wire.extend(frame::data(&[42; 4096]));
    let mut upload = session.open(&wire, true);
    // Keep the full response from sharing the HEADERS turn.
    upload.tick_limited(&mut session, 0, 1).unwrap();
    assert!(!upload.tx.finish);
    assert_eq!(Arc::strong_count(&session.tls), 1);
    assert_eq!(*observer.0.lock().unwrap(), [Some(200)]);
    upload.drain();
    upload.tick(&mut session, 1).unwrap();
    assert!(upload.tx.finish);
    assert!(session.logs.is_empty());
    assert_eq!(*observer.0.lock().unwrap(), [Some(200)]);
}
