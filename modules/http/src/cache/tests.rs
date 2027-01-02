use crate::handlers::Multiplexed;
use crate::v1::parser::{ParseLimits, parse_request};
use crate::{Handler, Header, HttpConfig, HttpContext, Reply, Response, Router, Version};
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};

struct Counter {
    calls: AtomicU8,
    headers: Vec<Header>,
}

impl Handler for Counter {
    fn respond(&self, _: &HttpContext) -> Reply {
        Reply::Buffered(Response {
            status: 200,
            headers: self.headers.clone(),
            body: Arc::from([self.calls.fetch_add(1, Ordering::Relaxed)]),
        })
    }
}

fn router(headers: &[(&str, &str)]) -> Router {
    let config: HttpConfig = toml::from_str(
        r#"
        [[routes]]
        cache = {}
        [[routes]]
        path = "/live"
        [[routes]]
        path = "/explicit"
        cache = {}
        [[routes]]
        path = "/explicit"
        method = "HEAD"
        "#,
    )
    .unwrap();
    let handler = Arc::new(Counter {
        calls: AtomicU8::new(0),
        headers: headers
            .iter()
            .map(|&(name, value)| Header {
                name: name.into(),
                value: value.into(),
            })
            .collect(),
    });
    Router::with_handler_factory(&config, |_| Ok(handler.clone())).unwrap()
}

pub(super) fn request(method: &str, uri: &str, headers: &str) -> HttpContext {
    let wire = format!("{method} {uri} HTTP/1.1\r\n{headers}\r\n\r\n");
    let request = parse_request(
        wire.as_bytes(),
        ParseLimits {
            max_header_bytes: 1024,
            max_body_bytes: 0,
        },
    )
    .unwrap()
    .unwrap()
    .request;
    HttpContext::new(request, "test".into())
}

// Return the handler invocation that produced this representation.
fn call(router: &Router, method: &str, uri: &str, headers: &str) -> u8 {
    let Reply::Buffered(response) = router.respond(&request(method, uri, headers)) else {
        panic!("expected a buffered response");
    };
    assert_eq!(response.status, 200);
    response.body[0]
}

#[test]
fn cache_is_bound_to_the_selected_route_even_with_a_shared_handler() {
    let router = router(&[]);
    let run = |method, path| call(&router, method, path, "Host: a");
    assert_eq!(run("GET", "/"), 0);
    assert_eq!(run("HEAD", "/"), 0);
    assert_eq!(run("GET", "/live"), 1);
    assert_eq!(run("GET", "/live"), 2);
    assert_eq!(run("GET", "/explicit"), 3);
    assert_eq!(run("HEAD", "/explicit"), 4);
    assert_eq!(run("GET", "/explicit"), 3);
    assert_eq!(run("GET", "/"), 0);
}

#[test]
fn host_raw_query_and_negotiated_encoding_select_distinct_representations() {
    let router = router(&[("Vary", "Accept-Encoding")]);
    let variants = [
        ("/?q=a", "Host: a"),
        ("/?q=a", "Host: b"),
        ("/?q=%61", "Host: a"),
        ("/?q=a", "Host: a\r\nAccept-Encoding: gzip"),
        ("/?q=a", "Host: a\r\nAccept-Encoding: br"),
    ];
    for _ in 0..2 {
        for (id, (uri, headers)) in variants.iter().enumerate() {
            assert_eq!(usize::from(call(&router, "GET", uri, headers)), id);
        }
    }
}

#[test]
fn read_keys_match_write_targets_without_normalizing_ports_or_raw_uris() {
    let uri = "/page?q=%61";
    for host in [
        "Example.TEST:80",
        "example.test:80",
        "[FE80::1]:8080",
        "MiXeD.",
    ] {
        let ctx = request("GET", uri, &format!("Accept: */*\r\nhOsT: {host}"));
        let key = super::key(&ctx, super::CacheKind::Inline).unwrap();
        let write = request("POST", uri, &format!("Host: {}", host.to_ascii_lowercase()));
        assert_eq!(key.0, super::target(&write));
        let mut duplicate = ctx.request;
        duplicate.headers.push(Header {
            name: "Host".into(),
            value: "other".into(),
        });
        assert!(super::key(&duplicate, super::CacheKind::Inline).is_none());
    }
    let get = request("GET", uri, "Host: Example.TEST:80");
    let read = super::key(&get, super::CacheKind::Inline).unwrap();
    assert_ne!(
        read.0,
        super::target(&request("POST", uri, "Host: example.test"))
    );
    assert_ne!(
        read.0,
        super::target(&request("POST", "/page?q=a", "Host: example.test:80"))
    );
}

#[test]
fn bypass_requests_neither_read_nor_replace_a_public_entry() {
    let router = router(&[]);
    let public = call(&router, "GET", "/", "Host: a");
    for field in [
        "cookie: session=x",
        "Authorization: Bearer x",
        "Range: bytes=0-1",
        "If-None-Match: \"x\"",
        "Cache-Control: no-cache",
        "Connection: x-custom",
        "X-Custom: private",
    ] {
        let headers = format!("Host: a\r\n{field}");
        let first = call(&router, "GET", "/", &headers);
        assert_ne!(first, public, "{field}");
        assert_ne!(first, call(&router, "GET", "/", &headers), "{field}");
        assert_eq!(call(&router, "GET", "/", "Host: a"), public, "{field}");
    }
}

#[test]
fn private_and_non_storable_buffered_responses_are_not_reused() {
    for field in [
        ("Cache-Control", "no-store"),
        ("Cache-Control", "private, max-age=60"),
        ("Set-Cookie", "session=x"),
    ] {
        let router = router(&[field]);
        let get = || call(&router, "GET", "/", "Host: a");
        assert_eq!((get(), get()), (0, 1), "{field:?}");
    }
}

#[test]
fn static_keys_ignore_incidental_headers_but_still_validate_requests() {
    let key = |headers: &str| {
        super::key(
            &request("GET", "/file", headers),
            crate::handlers::CacheKind::Static,
        )
    };
    let base = key("Host: a").unwrap();
    for fields in [
        "Host: a\r\nReferer: https://example.org/a\r\nUser-Agent: a",
        "Host: a\r\nUser-Agent: b\r\nReferer: https://example.org/b",
        "Host: a\r\nAccept: text/plain\r\nSec-Fetch-Mode: navigate",
    ] {
        assert!(key(fields) == Some(base), "{fields}");
    }
    assert!(key("Host: b") != Some(base));
    for field in [
        "Cookie: a=b",
        "Range: bytes=1-",
        "Cache-Control: no-cache",
        "X-Test: a",
    ] {
        assert!(key(&format!("Host: a\r\n{field}")).is_none(), "{field}");
    }
}

#[test]
fn cached_multiplexed_inline_shares_the_route_body_on_misses_hits_and_bypass() {
    let config: HttpConfig = toml::from_str("[[routes]]\ncache = {}\nbody = 'test'").unwrap();
    let router = Router::new(&config).unwrap();
    let Reply::Buffered(first) = router.respond(&request("GET", "/", "Host: a")) else {
        panic!("expected an inline HTTP/1 response");
    };
    // A handler called directly also keeps the route-owned storage. The
    // compatibility response still exposes the body through a reader.
    let mut direct = request("GET", "/?direct", "Host: a");
    direct.request.version = Version::Http2;
    let Reply::Stream(mut stream) = router.respond(&direct) else {
        panic!("expected an inline reader for a direct multiplexed call");
    };
    assert_eq!(
        std::io::copy(&mut stream.reader, &mut std::io::sink()).unwrap(),
        4
    );
    for version in [Version::Http2, Version::Http3] {
        let uri = format!("/?version={version:?}");
        for (method, path, fields, hit) in [
            ("GET", "/", "Host: a", true),
            ("GET", "/?direct", "Host: a", true),
            ("GET", uri.as_str(), "Host: a", false),
            ("GET", &uri, "Host: a", true),
            ("HEAD", &uri, "Host: a", true),
            ("GET", &uri, "Host: a\r\nCookie: a=b", false),
        ] {
            let mut ctx = request(method, path, fields);
            ctx.request.version = version;
            let Multiplexed::Inline(reply) = router.respond_multiplexed(&ctx) else {
                panic!("lost inline body on {version:?} {method} {path}");
            };
            assert!(Arc::ptr_eq(&first.body, &reply.body));
            assert_eq!(
                reply
                    .headers
                    .iter()
                    .any(|h| h.name.eq_ignore_ascii_case("age")),
                hit
            );
        }
    }
}

#[test]
fn custom_buffered_handler_keeps_its_variants_and_per_stream_accounting() {
    let router = router(&[]);
    for _ in 0..2 {
        for n in 0..2 {
            let mut ctx = request(
                "GET",
                "/",
                &format!("Host: a\r\nReferer: https://example.org/{n}"),
            );
            ctx.request.version = Version::Http2;
            let Multiplexed::Ordinary(Reply::Buffered(reply)) = router.respond_multiplexed(&ctx)
            else {
                panic!("a custom body must be charged to each stream");
            };
            assert_eq!(reply.body[0], n);
        }
    }
}

#[test]
fn cache_counts_the_route_owned_inline_allocation_only_once() {
    let config: HttpConfig = toml::from_str(&format!(
        "[[routes]]\ncache={{max_object_bytes=1024,max_bytes=1600}}\nbody='{}'",
        "x".repeat(1024)
    ))
    .unwrap();
    let router = Router::new(&config).unwrap();
    for hit in [false, true] {
        for path in ["/?a", "/?b"] {
            let ctx = request("GET", path, "Host: a");
            let Reply::Buffered(response) = router.respond(&ctx) else {
                panic!("expected inline");
            };
            assert_eq!(
                response
                    .headers
                    .iter()
                    .any(|h| h.name.eq_ignore_ascii_case("age")),
                hit
            );
        }
    }
}

fn configured(settings: &str, handler: Arc<dyn Handler>) -> (Router, crate::ExchangeContext) {
    let config: HttpConfig =
        toml::from_str(&format!("[[routes]]\ncache = {{ {settings} }}")).unwrap();
    let router = Router::with_handler_factory(&config, |_| Ok(handler.clone())).unwrap();
    let worker = crate::ExchangeContext::new(
        aeg_maia::net::Connector::new(),
        aeg_maia::timer::TimerService::new(),
        &config,
    );
    router.on_worker_start(&worker).unwrap();
    (router, worker)
}

fn counter() -> Arc<Counter> {
    Arc::new(Counter {
        calls: AtomicU8::new(0),
        headers: vec![],
    })
}

#[test]
fn purge_only_accepts_loopback_and_invalidates_all_variants_of_one_target() {
    let (router, _worker) = configured("purge=true", counter());
    let read = |path, host| call(&router, "GET", path, host);
    assert_eq!(read("/", "Host: a"), 0);
    assert_eq!(read("/", "Host: a\r\nAccept: text/plain"), 1);
    assert_eq!(read("/?v", "Host: a"), 2);
    let mut ctx = request("PURGE", "/", "Host: A");
    for (peer, client) in [("192.0.2.1:1", "127.0.0.1"), ("127.0.0.1:1", "192.0.2.1")] {
        ctx.request.peer_addr = Some(peer.parse().unwrap());
        ctx.request.client_ip = Some(client.parse().unwrap());
        assert_eq!(router.handle(&ctx).status, 403);
        assert_eq!(read("/", "Host: a"), 0);
    }
    ctx.request.client_ip = Some("127.0.0.1".parse().unwrap());
    // A PROXY source cannot grant local-only access to a nonlocal socket.
    use aeg_maia::net::proxy_protocol::{ProxyEndpoints, Version};
    let mut transport = crate::ProxyTransport::new(Some(Version::V1), None);
    transport.socket_endpoints = Some(ProxyEndpoints {
        source: "192.0.2.5:4000".parse().unwrap(),
        destination: "127.0.0.1:80".parse().unwrap(),
    });
    ctx.request.tcp = Some(Arc::new(crate::TcpMetadata {
        proxy_transport: Some(Arc::new(transport)),
        ..Default::default()
    }));
    assert_eq!(router.handle(&ctx).status, 403);
    ctx.request.tcp = None;
    assert_eq!(router.handle(&ctx).status, 204);
    assert_eq!(read("/", "Host: a"), 3);
    assert_eq!(read("/", "Host: a\r\nAccept: text/plain"), 4);
    assert_eq!(read("/?v", "Host: a"), 2);
}

struct Streams(AtomicU8);
impl Handler for Streams {
    fn respond(&self, _: &HttpContext) -> Reply {
        let n = self.0.fetch_add(1, Ordering::Relaxed);
        crate::StreamResponse::new(200, vec![], Some(1), std::io::Cursor::new([n])).into()
    }
}

fn collect(reply: Reply, worker: &crate::ExchangeContext) -> Vec<u8> {
    use std::io::Read;
    let mut stream = match reply {
        Reply::Pending(mut exchange) => {
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(3);
            loop {
                if let crate::ExchangePoll::Ready { response, .. } = exchange
                    .poll(worker, std::task::Waker::noop(), true)
                    .unwrap()
                {
                    break response;
                }
                assert!(std::time::Instant::now() < deadline);
                std::thread::yield_now();
            }
        }
        Reply::Stream(stream) => stream,
        Reply::Buffered(response) => return response.body.to_vec(),
    };
    assert_eq!(stream.status, 200);
    let mut body = vec![];
    stream.reader.read_to_end(&mut body).unwrap();
    body
}

#[test]
fn simultaneous_gets_share_a_stream_only_after_completion_and_recover_from_cancellation() {
    let handler = Arc::new(Streams(AtomicU8::new(0)));
    let (router, worker) = configured("coalesce=true", handler.clone());
    let get = |path| router.respond(&request("GET", path, "Host: a"));
    let first = get("/");
    let mut ctx = request("GET", "/", "Host: a");
    let fields = crate::types::AccessFields::ALL;
    fields.start(&mut ctx, &HttpConfig::default(), std::time::Instant::now());
    let Reply::Pending(mut second) = router.respond(&ctx) else {
        panic!("expected a waiter")
    };
    assert!(matches!(
        second.poll(&worker, std::task::Waker::noop(), true),
        Ok(crate::ExchangePoll::Wait(_))
    ));
    assert_eq!(collect(first, &worker), [0]);
    assert_eq!(collect(Reply::Pending(second), &worker), [0]);
    // Neither the coalesced hit nor a separate refresh is a foreground
    // origin exchange for the waiting request.
    ctx.for_cache_lookup().start_upstream();
    assert!(fields.elapsed(&ctx).1.is_none());
    let first = get("/?cancel");
    let second = get("/?cancel");
    drop(first);
    assert_eq!(collect(second, &worker), [2]);
    assert_eq!(handler.0.load(Ordering::Relaxed), 3);
}

#[test]
fn expired_fill_releases_followers_even_if_the_first_reader_is_parked() {
    let (router, worker) = configured(
        "ttl_secs=1, coalesce=true, coalesce_timeout_ms=60000",
        Arc::new(Streams(AtomicU8::new(0))),
    );
    let get = || router.respond(&request("GET", "/", "Host: a"));
    let parked = get();
    let Reply::Pending(mut follower) = get() else {
        panic!("expected a waiter");
    };
    let poll = |exchange: &mut dyn crate::Exchange| {
        exchange
            .poll(&worker, std::task::Waker::noop(), true)
            .unwrap()
    };
    assert!(matches!(
        poll(follower.as_mut()),
        crate::ExchangePoll::Wait(_)
    ));
    std::thread::sleep(std::time::Duration::from_millis(1050));
    worker.timers.dispatch(8);
    let crate::ExchangePoll::Ready { response, .. } = poll(follower.as_mut()) else {
        panic!("waiter still attached to an expired fill");
    };
    assert_eq!(collect(Reply::Stream(response), &worker), [1]);
    assert_eq!(collect(parked, &worker), [0]);
    assert_eq!(collect(get(), &worker), [1]);
}

struct Unavailable(AtomicU8);
impl Handler for Unavailable {
    fn respond(&self, _: &HttpContext) -> Reply {
        let n = self.0.fetch_add(1, Ordering::Relaxed);
        Response::empty(if n == 0 { 200 } else { 503 }).into()
    }
}

#[test]
fn stale_error_fallback_and_refresh_are_separate_and_use_one_background_job() {
    let (errors, _worker) = configured(
        "ttl_secs=1, stale_if_error_secs=30",
        Arc::new(Unavailable(AtomicU8::new(0))),
    );
    let handler = counter();
    let (refresh, worker) = configured(
        "ttl_secs=1, stale_while_revalidate_secs=30",
        handler.clone(),
    );
    let admission = crate::admission::Admission::new(4096);
    assert!(
        worker
            .cache_refreshes
            .budget
            .set(admission.buffer_hint())
            .is_ok()
    );
    let get = || errors.respond(&request("GET", "/", "Host: a"));
    let read = || call(&refresh, "GET", "/", "Host: a");
    assert!(matches!(
        get(),
        Reply::Buffered(Response { status: 200, .. })
    ));
    assert_eq!(read(), 0);
    std::thread::sleep(std::time::Duration::from_millis(1050));
    assert!(matches!(
        get(),
        Reply::Buffered(Response { status: 200, .. })
    ));
    assert_eq!((read(), read()), (0, 0));
    assert_eq!(handler.calls.load(Ordering::Relaxed), 1);
    assert!(admission.buffer_hint().free_bytes() < 4096);
    worker.poll_cache_refreshes();
    assert_eq!(admission.buffer_hint().free_bytes(), 4096);
    assert_eq!(read(), 1);
    assert_eq!(handler.calls.load(Ordering::Relaxed), 2);
}

#[test]
fn disk_restores_an_evicted_object_and_respects_purge() {
    let dir = std::env::temp_dir().join(format!("maia-cache-restore-{}", std::process::id()));
    let handler = counter();
    let (router, worker) = configured(
        &format!(
            "max_entries=1, purge=true, disk_path='{}', disk_max_bytes=1048576",
            dir.display()
        ),
        handler.clone(),
    );
    let read = |path| collect(router.respond(&request("GET", path, "Host: a")), &worker);
    assert_eq!(read("/"), [0]);
    assert_eq!(read("/?second"), [1]);
    assert_eq!(read("/"), [0]);
    let mut ctx = request("PURGE", "/", "Host: a");
    ctx.request.peer_addr = Some("127.0.0.1:1".parse().unwrap());
    ctx.request.client_ip = Some("127.0.0.1".parse().unwrap());
    assert_eq!(router.handle(&ctx).status, 204);
    assert_eq!(read("/"), [2]);
    assert_eq!(read("/?second"), [1]);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn refresh_that_retracts_an_object_must_retire_the_stale_copy() {
    struct Gone;
    impl crate::Exchange for Gone {
        fn buffered_bytes(&self) -> usize {
            0
        }

        fn chunk(&mut self, _: &[u8]) -> Result<(), u16> {
            unreachable!()
        }
        fn poll(
            &mut self,
            _: &crate::ExchangeContext,
            _: &std::task::Waker,
            _: bool,
        ) -> Result<crate::ExchangePoll, u16> {
            Err(410)
        }
    }

    struct Retract(AtomicU8);
    impl Handler for Retract {
        fn respond(&self, ctx: &HttpContext) -> Reply {
            let n = self.0.fetch_add(1, Ordering::Relaxed);
            if n == 0 {
                return Response::empty(200).into();
            }
            if ctx.uri == "/?async" && n == 1 {
                return Reply::Pending(Box::new(Gone));
            }
            if ctx.uri == "/?private" {
                let mut response = Response::empty(200);
                response.body = Arc::from([1; 64]);
                response.headers.push(Header {
                    name: "Cache-Control".into(),
                    value: "private, no-store".into(),
                });
                return response.into();
            }
            Response::empty(404).into()
        }
    }
    let routers = ["/", "/?private", "/?async"].map(|uri| {
        let (router, worker) = configured(
            "ttl_secs=1, max_object_bytes=1, stale_while_revalidate_secs=30",
            Arc::new(Retract(AtomicU8::new(0))),
        );
        let ctx = request("GET", uri, "Host: a");
        drop(router.respond(&ctx));
        (router, worker, ctx)
    });
    std::thread::sleep(std::time::Duration::from_millis(1050));
    for (router, worker, ctx) in routers {
        drop(router.respond(&ctx));
        worker.poll_cache_refreshes();
        let Reply::Buffered(reply) = router.respond(&ctx) else {
            panic!()
        };
        assert!(
            !reply
                .headers
                .iter()
                .any(|h| h.name.eq_ignore_ascii_case("age")),
            "{}",
            ctx.uri
        );
    }
}

#[test]
fn coalescing_does_not_wait_for_a_get_that_was_invalidated_while_streaming() {
    let handler = Arc::new(Streams(AtomicU8::new(0)));
    let (router, worker) = configured("coalesce=true, purge=true", handler);
    let get = || router.respond(&request("GET", "/", "Host: a"));
    let first = get();
    let mut ctx = request("PURGE", "/", "Host: a");
    ctx.request.peer_addr = Some("127.0.0.1:1".parse().unwrap());
    ctx.request.client_ip = Some("127.0.0.1".parse().unwrap());
    assert_eq!(router.handle(&ctx).status, 204);
    let next = get();
    assert!(matches!(next, Reply::Stream(_)));
    assert_eq!(collect(next, &worker), [1]);
    assert_eq!(collect(first, &worker), [0]);
    assert_eq!(collect(get(), &worker), [1]);
}

#[test]
fn a_deferred_origin_preserves_the_buffered_response_limit() {
    struct TooBig;
    impl Handler for TooBig {
        fn respond(&self, _: &HttpContext) -> Reply {
            let mut response = Response::empty(200);
            response.body = vec![0; crate::types::MAX_RESPONSE_BODY_BYTES + 1].into();
            response.into()
        }
    }
    let (router, worker) = configured("disk_path='unused'", Arc::new(TooBig));
    let Reply::Pending(mut exchange) = router.respond(&request("GET", "/", "Host: a")) else {
        panic!()
    };
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(1);
    loop {
        match exchange.poll(&worker, std::task::Waker::noop(), true) {
            Ok(crate::ExchangePoll::Wait(_)) => assert!(std::time::Instant::now() < deadline),
            Err(500) => break,
            _ => panic!("invalid buffered body escaped through an asynchronous lookup"),
        }
    }
}

#[test]
fn multiplexed_cache_wait_preserves_the_resumed_origin_timeout() {
    use crate::{BodyMode, ExchangePoll, RouteConfig};
    use std::time::{Duration, Instant};

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let proxy = RouteConfig {
        proxy_pass: Some(listener.local_addr().unwrap().to_string()),
        proxy_response_timeout_ms: Some(75),
        ..Default::default()
    };
    let cfg = HttpConfig {
        idle_timeout_ms: 50,
        ..Default::default()
    };
    let (router, worker) = configured("coalesce=true", proxy.build_handler().unwrap());
    let mut ctx = request("GET", "/", "Host: a");
    ctx.request.version = Version::Http2;
    let leader = router.respond(&ctx);
    let fields = crate::types::AccessFields::ALL;
    fields.start(&mut ctx, &cfg, Instant::now());
    let Reply::Pending(mut follower) = router.respond(&ctx) else {
        panic!("expected a coalesced wait")
    };
    let waker = std::task::Waker::noop();
    let ExchangePoll::Wait(Some(retry)) = follower.poll(&worker, waker, true).unwrap() else {
        panic!("missing retry deadline")
    };
    assert!(fields.elapsed(&ctx).1.is_none());
    let completed = Instant::now() - Duration::from_millis(250);
    let deadline = |mode: &BodyMode| mode.request_deadline(&cfg, completed, completed, true);
    let mut mode = BodyMode::Exchange(follower);
    assert!(deadline(&mode) > retry);
    drop(leader);
    let BodyMode::Exchange(follower) = &mut mode else {
        unreachable!()
    };
    let before = Instant::now();
    assert!(matches!(
        follower.poll(&worker, waker, true),
        Ok(ExchangePoll::Wait(_) | ExchangePoll::Yield)
    ));
    let timeout = Duration::from_millis(75);
    let end = deadline(&mode);
    assert!((before + timeout..=Instant::now() + timeout).contains(&end));
    let upstream = fields
        .elapsed(&ctx)
        .1
        .expect("resumed origin must be timed");
    assert!(upstream <= before.elapsed());
}

#[test]
fn coalescing_timeout_allows_progress_without_replacing_the_unfinished_leader() {
    let handler = Arc::new(Streams(AtomicU8::new(0)));
    let (router, worker) = configured("coalesce=true, coalesce_timeout_ms=1", handler);
    let get = || router.respond(&request("GET", "/", "Host: a"));
    let leader = get();
    let follower = get();
    assert!(matches!(follower, Reply::Pending(_)));
    std::thread::sleep(std::time::Duration::from_millis(3));
    assert_eq!(collect(follower, &worker), [1]);
    assert_eq!(collect(leader, &worker), [0]);
    assert_eq!(collect(get(), &worker), [0]);
}

#[test]
fn purge_is_opt_in_and_cannot_shadow_a_configured_route() {
    let ctx = request("PURGE", "/", "Host: a");
    assert_eq!(router(&[]).handle(&ctx).status, 405);
    for routes in [
        "[[routes]]\ncache={purge=true}\n[[routes]]\nmethod='PURGE'",
        "[[routes]]\nmethod='PURGE'\n[[routes]]\ncache={purge=true}",
    ] {
        let config: HttpConfig = toml::from_str(routes).unwrap();
        assert!(config.validate().unwrap_err().contains("PURGE"));
    }
}

#[cfg(any(target_os = "linux", windows))]
#[test]
fn two_workers_share_one_fill_and_reload_respects_route_and_upstream_changes() {
    use aeg_maia::{config::Config, memory::SharedMemory, module::Registry};
    let mut registry = Registry::new();
    crate::register(&mut registry).unwrap();
    let zones = registry.zone_plan(&Config::default()).unwrap();
    let bytes = SharedMemory::minimum_zone_bytes(&zones).unwrap();
    let memory = Arc::new(SharedMemory::create_with_zones(bytes, &zones).unwrap());
    let origin = Arc::new(Streams(AtomicU8::new(0)));
    let worker = |generation, backend, policy| {
        let config: HttpConfig = toml::from_str(&format!(
            "[upstreams.api]\nbackends=[{{address='127.0.0.1:{backend}'}}]\n[[routes]]\nproxy_upstream='api'\ncache={{coalesce=true, ttl_secs={policy}}}",
        )).unwrap();
        let router = Router::with_handler_factory(&config, |_| Ok(origin.clone())).unwrap();
        let mut worker = crate::ExchangeContext::new(
            aeg_maia::net::Connector::new(),
            aeg_maia::timer::TimerService::new(),
            &config,
        );
        worker.cache_generation = generation;
        worker.cache_epochs = Some(super::shared::Epochs::attach(&memory).unwrap());
        worker.cache_hot = Some(super::hot::Hot::attach(&memory, generation, 0, 1, None).unwrap());
        router.on_worker_start(&worker).unwrap();
        (router, worker)
    };
    let (one, a) = worker(1, 8000, 60);
    let (two, b) = worker(1, 8000, 60);
    let req = request("GET", "/", "Host: a");
    let first = one.respond(&req);
    let second = two.respond(&req);
    assert_eq!(
        origin.0.load(Ordering::Relaxed),
        1,
        "duplicate cross-worker fetch"
    );
    assert!(matches!(second, Reply::Pending(_)));
    assert_eq!(collect(first, &a), [0]);
    assert_eq!(collect(second, &b), [0]);
    // A contended publication must not release the flight and lose a
    // complete result. Hold the zone through the last read, then retry.
    let busy = request("GET", "/?busy", "Host: a");
    let first = one.respond(&busy);
    let second = two.respond(&busy);
    let lock = memory.try_region("http::cache_hot").unwrap().unwrap();
    assert_eq!(collect(first, &a), [1]);
    drop(lock);
    std::thread::sleep(std::time::Duration::from_millis(4));
    a.timers.dispatch(8);
    assert_eq!(collect(second, &b), [1]);
    assert_eq!(origin.0.load(Ordering::Relaxed), 2);
    drop((one, two, a, b));
    for (generation, backend, policy, expected) in
        [(2, 8000, 60, 0), (3, 8001, 60, 2), (4, 8001, 30, 3)]
    {
        let (router, worker) = worker(generation, backend, policy);
        assert_eq!(collect(router.respond(&req), &worker), [expected]);
    }
}

#[cfg(any(target_os = "linux", windows))]
#[test]
fn shared_namespace_survives_reload_and_changes_with_origin_or_listener() {
    use super::{
        Cache,
        shared::{self, Epochs},
    };
    let memory = shared::tests::mapping();
    let namespace = |generation, port, backend| {
        let config: HttpConfig = toml::from_str(&format!(
            "listen=['127.0.0.1:{port}']\n[[routes]]\nproxy_pass='127.0.0.1:{backend}'\ncache={{disk_path='cache'}}",
        )).unwrap();
        let route = &config.routes[0];
        let scope = shared::Scope::new(&config, config.default_routing(), None);
        let cache = Cache::for_route(route.cache.as_ref().unwrap(), 0, 0, &scope, None);
        let mut worker = crate::ExchangeContext::new(
            aeg_maia::net::Connector::new(),
            aeg_maia::timer::TimerService::new(),
            &config,
        );
        worker.cache_generation = generation;
        worker.cache_epochs = Some(Epochs::attach(&memory).unwrap());
        cache.namespace(&worker)
    };
    let first = namespace(1, 8000, 9000);
    assert_eq!(namespace(2, 8000, 9000), first);
    assert_ne!(namespace(2, 8000, 9001), first);
    assert_ne!(namespace(2, 8001, 9000), first);
}
