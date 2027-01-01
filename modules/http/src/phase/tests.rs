use super::*;
use crate::{BodyMode, HttpModule, Router};
use aeg_maia::module::Module;
use aeg_maia::net::Connector;
use aeg_maia::timer::TimerService;
use std::time::Duration;

fn config(modules: &str) -> HttpConfig {
    let input = format!(
        r#"
        allowed_hosts = ["example.test"]
        phase_modules = [{modules}]
        routes = [
            {{ path = "/from", body = "unmodified" }},
            {{ path = "/to", body = "content", cache = {{}} }},
        ]
    "#
    );
    HttpConfig::parse(Some(&toml::from_str(&input).unwrap())).unwrap()
}

fn request(path: &str) -> HttpContext {
    let head = format!("GET {path} HTTP/1.1\r\nHost: example.test\r\n\r\n");
    let parsed = crate::v1::parser::parse_request(
        head.as_bytes(),
        crate::v1::parser::ParseLimits {
            max_header_bytes: 4096,
            max_body_bytes: 0,
        },
    )
    .unwrap()
    .unwrap();
    HttpContext::new(parsed.request, "probe-id".into())
}

fn worker(c: &HttpConfig) -> ExchangeContext {
    let mut worker = ExchangeContext::new(Connector::new(), TimerService::new(), c);
    worker.phases = PhaseEngine::compile(c, &[]).unwrap();
    worker
}

#[test]
fn bad_candidate_is_rejected_before_worker_start() {
    for modules in [
        "[{name='absent'}]",
        "[{name='deny'}, {name='deny'}]",
        "[{name='delay',options={ms=0}}]",
        "[{name='rewrite',options={from='/from',to='/../to'}}]",
        "[{name='deny',options={status=200}}]",
        "[{name='deny',options={typo='/to'}}]",
    ] {
        let t = toml::from_str(&format!("phase_modules = {modules}")).unwrap();
        assert!(HttpModule::new().validate(Some(&t)).is_err(), "{modules}");
    }
}

#[test]
fn rewrite_keeps_query_and_selects_the_new_handler() {
    let c = config("{name='rewrite',options={from='/from',to='/to'}}");
    let (worker, router) = (worker(&c), Router::new(&c).unwrap());
    let mut ctx = request("/from?q=%61");
    ctx.admit(&c, None, None, &router, false, Some(&worker))
        .unwrap();
    assert_eq!(ctx.uri, "/to?q=%61");
    assert_eq!(ctx.original_uri(), "/from?q=%61");
    assert_eq!(ctx.for_cache_lookup().original_uri(), ctx.original_uri());
    let Reply::Buffered(r) = ctx.finish_http1(&router, BodyMode::Buffer, &mut None) else {
        panic!()
    };
    assert_eq!(&*r.body, b"content");
}

#[test]
fn waiting_resumes_the_next_access_check_only() {
    let c = config("{name='deny',priority=20}, {name='delay',priority=1,options={ms=5}}");
    let (worker, router) = (worker(&c), Router::new(&c).unwrap());
    let mut ctx = request("/to");
    ctx.admit(&c, None, None, &router, false, Some(&worker))
        .unwrap();
    assert!(ctx.phase_pending());
    let now = Instant::now();
    assert!(
        ctx.poll_phase(&worker, Waker::noop(), now, &router)
            .is_pending()
    );
    assert_eq!(
        ctx.poll_phase(
            &worker,
            Waker::noop(),
            now + Duration::from_millis(8),
            &router
        ),
        Poll::Ready(Ok(()))
    );
    let Reply::Buffered(reply) = ctx.finish_http1(&router, BodyMode::Buffer, &mut None) else {
        panic!()
    };
    assert_eq!(reply.status, 403);
    assert!(!ctx.phase_pending());
}

fn reply(status: u16) -> Reply {
    crate::Response {
        status,
        headers: vec![],
        body: Default::default(),
    }
    .into()
}

fn dispatch(worker: &ExchangeContext, router: &Router, c: &HttpConfig, uri: &str) -> u16 {
    let mut ctx = request(uri);
    ctx.admit(c, None, None, router, false, Some(worker))
        .unwrap();
    assert!(!ctx.phase_pending());
    let Reply::Buffered(r) = ctx.finish_http1(router, BodyMode::Buffer, &mut None) else {
        panic!()
    };
    ctx.finish_phases(r.status);
    r.status
}

struct Early;
impl PhaseHandler for Early {
    fn handle(&self, phase: Phase, ctx: &HttpContext) -> PhaseAction {
        assert_eq!(phase, Phase::PostRead);
        assert!(ctx.original_uri().starts_with("/probe"));
        let mut response = Response::empty(203);
        match ctx.original_uri() {
            "/probe" => response.body = Arc::from(&b"early"[..]),
            "/probe/malformed" => response.headers.push(crate::Header {
                name: "bad\r\nheader".into(),
                value: "no".into(),
            }),
            "/probe/oversized" => {
                response.body = vec![0; crate::types::MAX_RESPONSE_BODY_BYTES + 1].into()
            }
            "/probe/interim" => response.status = 100,
            _ => return PhaseAction::Next,
        }
        PhaseAction::EarlyRespond(response)
    }
}

pub(crate) fn test_early(config: &HttpConfig) -> PhaseEngine {
    HttpModule::new()
        .with_early_handler("/probe", || Arc::new(Early))
        .compile_phases(config)
        .unwrap()
}

#[test]
fn injected_post_read_preserves_the_fast_path_and_validates_requests_and_replies() {
    let c = config("");
    let (mut w, router) = (worker(&c), Router::new(&c).unwrap());
    w.phases = test_early(&c);
    assert!(!w.phases.custom_content);
    assert!(!w.phases.extended("/from"));
    assert!(!w.phases.extended("/%70robe"));
    assert!(w.phases.extended("/probe"));
    assert_eq!(dispatch(&w, &router, &c, "/from"), 200);
    assert_eq!(dispatch(&w, &router, &c, "/probe"), 203);
    assert_eq!(dispatch(&w, &router, &c, "/probe?other"), 404);
    assert_eq!(dispatch(&w, &router, &c, "/probe/../from"), 400);
    assert_eq!(dispatch(&w, &router, &c, "/probe/oversized"), 500);
    assert_eq!(dispatch(&w, &router, &c, "/probe/interim"), 500);
    let mut ctx = request("/probe");
    ctx.request.headers[0].value = "denied.test".into();
    assert_eq!(ctx.admit(&c, None, None, &router, true, Some(&w)), Err(403));
    let mut ctx = request("/probe");
    assert_eq!(
        ctx.finish_admission(Err(429), None, None, &router, false, Some(&w)),
        Err(429)
    );
    assert!(ctx.phases.is_none());
    for prefix in ["", "probe", "/bad/../probe", "/probe?", "/probe#"] {
        assert!(
            HttpModule::new()
                .with_early_handler(prefix, || Arc::new(Early))
                .validate(None)
                .is_err()
        );
    }
}

#[test]
fn injected_prefix_misses_still_run_configured_phases() {
    let c = config("{name='deny',options={path='/from'}}");
    let (mut w, router) = (worker(&c), Router::new(&c).unwrap());
    w.phases = test_early(&c);
    assert!(w.phases.always_run);
    assert_eq!(dispatch(&w, &router, &c, "/from"), 403);
    assert_eq!(dispatch(&w, &router, &c, "/to"), 200);
    assert_eq!(dispatch(&w, &router, &c, "/probe"), 203);
}

#[test]
fn injected_post_read_precedes_configured_callbacks_and_logs_the_final_status() {
    let events = Events::default();
    let c = config(
        "{name='probe',priority=-32768,options={id=2}},
         {name='server_rewrite',options={from='/probe',to='/from'}},
         {name='deny',options={path='/from'}}",
    );
    let trace = events.clone();
    let module = HttpModule::new()
        .with_submodule(Catalog(events.clone()))
        .with_early_handler("/probe", move || Arc::new(Probe(trace.clone(), 1)))
        .with_early_handler("/probe", || Arc::new(Early));
    let router = Router::new(&c).unwrap();
    let mut w = ExchangeContext::new(Connector::new(), TimerService::new(), &c);
    w.phases = module.compile_phases(&c).unwrap();
    let another = module.compile_phases(&c).unwrap();
    assert!(!Arc::ptr_eq(&w.phases.startup[0], &another.startup[0]));
    assert_eq!(dispatch(&w, &router, &c, "/probe"), 203);
    assert_eq!(
        *events.lock().unwrap(),
        [(1, Phase::PostRead, None), (2, Phase::Log, Some(203))]
    );
    events.lock().unwrap().clear();
    assert_eq!(dispatch(&w, &router, &c, "/probe?q"), 403);
    {
        let calls = events.lock().unwrap();
        assert_eq!(calls[0], (1, Phase::PostRead, None));
        assert_eq!(calls[1], (2, Phase::PostRead, None));
    }
    assert_eq!(dispatch(&w, &router, &c, "/from"), 403);
}

#[test]
fn early_respond_is_only_legal_in_post_read() {
    struct Claim;
    impl PhaseHandler for Claim {
        fn handle(&self, _: Phase, _: &HttpContext) -> PhaseAction {
            PhaseAction::EarlyRespond(Response::empty(204))
        }
    }
    let c = config("");
    let (mut w, router) = (worker(&c), Router::new(&c).unwrap());
    for phase in ORDER.into_iter().filter(|&p| p != Phase::Log) {
        let mut registry = PhaseRegistry::default();
        registry.register(phase, 0, Arc::new(Claim)).unwrap();
        w.phases = registry.freeze(4096);
        assert_eq!(
            dispatch(&w, &router, &c, "/from"),
            if phase == Phase::PostRead { 204 } else { 500 },
        );
    }
}

#[test]
fn rewrite_budget_and_original_policy_apply_before_content() {
    let c = config(
        "{name='a',kind='rewrite',options={from='/from',to='/to'}},
                    {name='b',kind='rewrite',options={from='/to',to='/from'}}",
    );
    let (w, router) = (worker(&c), Router::new(&c).unwrap());
    assert_eq!(dispatch(&w, &router, &c, "/from"), 500);
    assert_eq!(dispatch(&w, &router, &c, "/not-found"), 404);
    let mut denied = request("/from");
    denied.request.headers[0].value = "denied.test".into();
    denied
        .admit(&c, None, None, &router, false, Some(&w))
        .unwrap();
    let Reply::Buffered(r) = denied.finish_http1(&router, BodyMode::Buffer, &mut None) else {
        panic!()
    };
    assert_eq!(r.status, 403);
    assert_eq!(denied.uri, "/from");
}

#[test]
fn rerouted_cache_hits_do_not_skip_access_or_lose_the_query() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Counted(AtomicUsize);
    impl Handler for Counted {
        fn handle(&self, _: &HttpContext) -> crate::Response {
            self.0.fetch_add(1, Ordering::Relaxed);
            crate::Response {
                status: 200,
                headers: vec![],
                body: Default::default(),
            }
        }
    }
    let c = config("{name='rewrite',options={from='/from',to='/to'}}");
    let counted = Arc::new(Counted(AtomicUsize::new(0)));
    let router = Router::with_handler_factory(&c, |_| Ok(counted.clone())).unwrap();
    let allowed = worker(&c);
    let mut denied = worker(&c);
    denied.phases = PhaseEngine::compile(
        &config(
            "{name='rewrite',options={from='/from',to='/to'}}, {name='deny',options={path='/to'}}",
        ),
        &[],
    )
    .unwrap();
    assert_eq!(dispatch(&allowed, &router, &c, "/to?q=a"), 200);
    assert_eq!(dispatch(&denied, &router, &c, "/fr%6Fm?q=a"), 403);
    assert_eq!(dispatch(&allowed, &router, &c, "/from?q=a"), 200);
    assert_eq!(counted.0.load(Ordering::Relaxed), 1);
    assert_eq!(dispatch(&allowed, &router, &c, "/from?q=b"), 200);
    assert_eq!(counted.0.load(Ordering::Relaxed), 2);
}

const ORDER: [Phase; 9] = [
    Phase::PostRead,
    Phase::ServerRewrite,
    Phase::Routing,
    Phase::Rewrite,
    Phase::PreAccess,
    Phase::Access,
    Phase::PreContent,
    Phase::Content,
    Phase::Log,
];

type Events = Arc<Mutex<Vec<(i64, Phase, Option<u16>)>>>;

struct Probe(Events, i64);
impl PhaseHandler for Probe {
    fn handle(&self, phase: Phase, ctx: &HttpContext) -> PhaseAction {
        assert_eq!(ctx.request_id, "probe-id");
        self.0.lock().unwrap().push((self.1, phase, None));
        PhaseAction::Next
    }
    fn log(&self, record: PhaseLog<'_>) {
        assert_eq!(record.request_id, "probe-id");
        self.0
            .lock()
            .unwrap()
            .push((self.1, Phase::Log, record.status));
    }
    fn on_worker_stop(&self) {
        self.0.lock().unwrap().push((self.1, Phase::Log, Some(0)));
    }
}

struct Catalog(Events);
impl HttpSubmodule for Catalog {
    fn name(&self) -> &'static str {
        "probe"
    }
    fn register(&self, options: &toml::Table, registry: &mut PhaseRegistry) -> Result<(), String> {
        let handler = Arc::new(Probe(self.0.clone(), options["id"].as_integer().unwrap()));
        for phase in ORDER.into_iter().rev() {
            registry.register(phase, 0, handler.clone())?;
        }
        Ok(())
    }
}

#[test]
fn freeze_sorts_by_phase_priority_and_declaration_and_starts_each_instance_once() {
    let events = Events::default();
    let c = config(
        "{name='a',kind='probe',options={id=1}},
                    {name='b',kind='probe',priority=-1,options={id=2}},
                    {name='c',kind='probe',options={id=3}}",
    );
    let mut w = ExchangeContext::new(Connector::new(), TimerService::new(), &c);
    w.phases = PhaseEngine::compile(&c, &[Box::new(Catalog(events.clone()))]).unwrap();
    let mut starts = 0;
    let started = w
        .phases
        .start_with(|_| {
            starts += 1;
            Ok(())
        })
        .unwrap();
    assert_eq!(starts, 3);
    let router = Router::new(&c).unwrap();
    assert_eq!(dispatch(&w, &router, &c, "/to"), 200);
    let mut expected: Vec<_> = ORDER
        .into_iter()
        .flat_map(|p| [2, 1, 3].map(|id| (id, p, (p == Phase::Log).then_some(200))))
        .collect();
    assert_eq!(*events.lock().unwrap(), expected);
    drop(started);
    expected.extend([3, 2, 1].map(|id| (id, Phase::Log, Some(0))));
    assert_eq!(*events.lock().unwrap(), expected);

    events.lock().unwrap().clear();
    let mut attempts = 0;
    assert!(
        w.phases
            .start_with(|_| {
                attempts += 1;
                if attempts == 3 {
                    Err("startup failed".into())
                } else {
                    Ok(())
                }
            })
            .is_err()
    );
    assert_eq!(
        *events.lock().unwrap(),
        [(2, Phase::Log, Some(0)), (1, Phase::Log, Some(0))]
    );
}

#[test]
fn only_log_registration_can_observe_completion_or_cancellation_once() {
    let c = config("");
    let (mut w, router) = (worker(&c), Router::new(&c).unwrap());
    let events = Events::default();
    let mut registry = PhaseRegistry::default();
    let handler = Arc::new(Probe(events.clone(), 1));
    registry.register(Phase::Log, 0, handler.clone()).unwrap();
    assert!(registry.register(Phase::Log, 1, handler).is_err());
    w.phases = registry.freeze(4096);
    assert_eq!(dispatch(&w, &router, &c, "/to"), 200);
    let mut ctx = request("/from");
    ctx.admit(&c, None, None, &router, false, Some(&w)).unwrap();
    drop(ctx);
    assert_eq!(
        *events.lock().unwrap(),
        [(1, Phase::Log, Some(200)), (1, Phase::Log, None)]
    );
}

#[test]
fn invalid_actions_are_closed_and_claimed_uploads_discard_only_after_access() {
    struct Claim;
    impl PhaseHandler for Claim {
        fn handle(&self, phase: Phase, _: &HttpContext) -> PhaseAction {
            if phase == Phase::Access {
                PhaseAction::Reject(200)
            } else {
                PhaseAction::Respond(reply(201))
            }
        }
    }
    let c = config("");
    let (mut w, router) = (worker(&c), Router::new(&c).unwrap());
    for phase in [
        Phase::PostRead,
        Phase::Access,
        Phase::PreContent,
        Phase::Content,
    ] {
        let mut registry = PhaseRegistry::default();
        registry.register(phase, 0, Arc::new(Claim)).unwrap();
        w.phases = registry.freeze(4096);
        let mut ctx = request("/from");
        let result = ctx.admit(&c, None, None, &router, true, Some(&w));
        if phase < Phase::PreContent {
            assert_eq!(result, Err(500));
        } else {
            result.unwrap();
            let mode = ctx.begin_body(&router, Some(20)).unwrap();
            assert!(matches!(mode, BodyMode::Discard));
            let Reply::Buffered(reply) = ctx.finish_http1(&router, mode, &mut None) else {
                panic!()
            };
            assert_eq!(reply.status, 201);
        }
    }
}

#[test]
fn custom_upload_dispatch_retains_original_validation_and_metadata_order() {
    use crate::{admission::Admission, router::VirtualHostMatcher};
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[derive(Default)]
    struct Upload(AtomicUsize);
    impl Handler for Upload {
        fn validate_head(&self, ctx: &HttpContext) -> Result<(), u16> {
            assert_eq!(self.0.fetch_add(1, Ordering::Relaxed), 0);
            assert_eq!(ctx.request_id, "probe-id");
            assert_eq!(ctx.uri, "/to?part=1");
            assert_eq!(ctx.original_uri(), "/from?part=1");
            assert!(ctx.client_ip.is_none() && ctx.peer_addr.is_none() && ctx.tls.is_none());
            Ok(())
        }
        fn begin_body(&self, ctx: &HttpContext) -> Result<BodyMode, u16> {
            assert_eq!(self.0.fetch_add(1, Ordering::Relaxed), 1);
            assert_eq!(ctx.peer_addr.unwrap().ip(), ctx.client_ip.unwrap());
            Ok(BodyMode::Buffer)
        }
        fn handle(&self, ctx: &HttpContext) -> crate::Response {
            assert_eq!(self.0.fetch_add(1, Ordering::Relaxed), 2);
            assert_eq!(ctx.body, b"abc");
            crate::Response {
                status: 202,
                headers: vec![],
                body: Default::default(),
            }
        }
    }
    let c = config("{name='server_rewrite',options={from='/from',to='/to'}}");
    let w = worker(&c);
    let inner = Arc::new(Upload::default());
    let outer = VirtualHostMatcher::with_custom(&c, inner.clone()).unwrap();
    let admission = Admission::new(c.max_buffer_bytes);
    let mut lease = admission
        .acquire("192.0.2.8:1234".parse().unwrap(), &c)
        .unwrap();
    let mut ctx = request("/from?part=1");
    ctx.request.method = "POST".into();
    ctx.admit(&c, Some(&mut lease), None, &outer, true, Some(&w))
        .unwrap();
    let mode = ctx.begin_body(&outer, Some(3)).unwrap();
    ctx.request.body = b"abc".to_vec();
    let Reply::Buffered(r) = ctx.finish_http1(&outer, mode, &mut None) else {
        panic!()
    };
    assert_eq!(r.status, 202);
    assert_eq!(inner.0.load(Ordering::Relaxed), 3);
}

#[test]
fn consecutive_suspensions_keep_the_route_and_advance_exactly_once() {
    let c = config(
        "{name='rewrite',options={from='/from',to='/to'}},
                    {name='one',kind='delay',options={ms=10}},
                    {name='two',kind='delay',options={ms=20}}",
    );
    let (w, router) = (worker(&c), Router::new(&c).unwrap());
    let mut ctx = request("/from");
    ctx.admit(&c, None, None, &router, false, Some(&w)).unwrap();
    let start = Instant::now();
    for ms in [0, 5, 10, 29] {
        assert!(
            ctx.poll_phase(
                &w,
                Waker::noop(),
                start + Duration::from_millis(ms),
                &router
            )
            .is_pending()
        );
        assert_eq!(w.timers.len(), 1);
        assert_eq!(ctx.original_uri(), "/from");
        assert_eq!(ctx.uri, "/to");
    }
    assert_eq!(
        ctx.poll_phase(
            &w,
            Waker::noop(),
            start + Duration::from_millis(30),
            &router
        ),
        Poll::Ready(Ok(()))
    );
    assert!(w.timers.is_empty());
    let Reply::Buffered(reply) = ctx.finish_http1(&router, BodyMode::Buffer, &mut None) else {
        panic!()
    };
    assert_eq!(&*reply.body, b"content");
}

#[test]
fn phases_share_the_checked_target_and_reselect_after_rewrite() {
    for (modules, expected) in [
        ("{name='deny',options={path='/to'}}", 200),
        ("{name='deny',options={path='/from'}}", 403),
        (
            "{name='rewrite',options={from='/from',to='/to'}}, {name='deny',options={path='/to'}}",
            403,
        ),
    ] {
        let c = config(modules);
        let (w, router) = (worker(&c), Router::new(&c).unwrap());
        crate::router::POLICY_CHECKS.set(0);
        assert_eq!(dispatch(&w, &router, &c, "/fr%6Fm?q=x"), expected);
        assert_eq!(crate::router::POLICY_CHECKS.get(), 1);
    }
}

#[test]
fn suspended_access_retains_the_normalized_path_until_the_last_rule() {
    let c =
        config("{name='delay',options={ms=1,path='/from'}}, {name='deny',options={path='/from'}}");
    let (worker, router) = (worker(&c), Router::new(&c).unwrap());
    let mut ctx = request("/fr%6Fm?q=value");
    crate::router::POLICY_CHECKS.set(0);
    ctx.admit(&c, None, None, &router, false, Some(&worker))
        .unwrap();
    let now = Instant::now();
    assert!(
        ctx.poll_phase(&worker, Waker::noop(), now, &router)
            .is_pending()
    );
    assert_eq!(
        ctx.poll_phase(
            &worker,
            Waker::noop(),
            now + Duration::from_millis(5),
            &router
        ),
        Poll::Ready(Ok(()))
    );
    assert_eq!(ctx.request.uri, "/fr%6Fm?q=value");
    let Reply::Buffered(r) = ctx.finish_http1(&router, BodyMode::Buffer, &mut None) else {
        panic!()
    };
    assert_eq!(r.status, 403);
    assert_eq!(crate::router::POLICY_CHECKS.get(), 1);
}

#[test]
fn suspended_access_drops_the_decoded_path_after_the_last_filter() {
    let c = config("{name='delay',options={ms=1,path='/from'}}");
    let (worker, router) = (worker(&c), Router::new(&c).unwrap());
    let mut ctx = request("/fr%6Fm");
    ctx.admit(&c, None, None, &router, false, Some(&worker))
        .unwrap();
    let waiting = ctx.phases.as_ref().unwrap().waiting.as_ref().unwrap();
    assert!(waiting.lock().unwrap().normalized.is_none());
}
