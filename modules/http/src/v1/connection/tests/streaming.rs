use super::*;
use crate::admission::Admission;
use crate::{BodySink, StreamResponse};

#[test]
fn http_context_follows_a_fragmented_upload_and_changes_on_the_next_request() {
    struct App;
    impl Handler for App {
        fn validate_head(&self, ctx: &HttpContext) -> Result<(), u16> {
            assert_eq!(ctx.request_id, "first");
            assert_eq!(ctx.request.version, Version::Http11);
            assert!(ctx.peer_addr.is_none() && ctx.body.is_empty());
            Ok(())
        }

        fn begin_body(&self, ctx: &HttpContext) -> Result<BodyMode, u16> {
            assert_eq!(ctx.request_id, "first");
            assert_eq!(ctx.peer_addr.unwrap().port(), 1234);
            assert_eq!(ctx.header("x-request-id"), Some("client"));
            Ok(BodyMode::Buffer)
        }

        fn handle(&self, ctx: &HttpContext) -> Response {
            match ctx.path() {
                "/upload" => {
                    assert_eq!(ctx.request_id, "first");
                    assert_eq!(ctx.body, b"abc");
                }
                "/next" => {
                    assert_eq!(ctx.request_id, "second");
                    assert_eq!(ctx.version, Version::Http10);
                    assert!(ctx.body.is_empty());
                }
                path => panic!("unexpected request {path}"),
            }
            Response {
                status: 200,
                headers: vec![],
                body: Default::default(),
            }
        }
    }

    let now = Instant::now();
    let cfg = HttpConfig::default();
    let admission = Admission::new(cfg.max_buffer_bytes);
    let mut state = State::new(now);
    state.lease = admission.acquire("127.0.0.1:1234".parse().unwrap(), &cfg);
    let mut io = ScriptedIo::new(
        b"POST /upload HTTP/1.1\r\nHost: test\r\nX-Request-Id: client\r\nContent-Length: 3\r\n\r\na",
    );
    let mut ids = ["first", "second"].into_iter();
    let mut next = |_: &[u8]| Some(ids.next().unwrap().to_owned());
    let partial = state.tick(&mut io, &cfg, &App, false, &mut next, now);
    assert!(partial.alive && partial.logs.is_empty());
    io.input.extend(b"bcGET /next HTTP/1.0\r\n\r\n");
    let done = state.tick(&mut io, &cfg, &App, false, &mut next, now);
    assert_eq!(done.logs.len(), 2);
    let wire = text(&io);
    for (log, id) in done.logs.iter().zip(["first", "second"]) {
        assert_eq!(log.request_id, id);
        assert_eq!(wire.matches(&format!("X-Request-Id: {id}\r\n")).count(), 1);
    }
}

#[test]
fn cache_wait_outlasts_short_idle_timeout_before_origin_poll() {
    use crate::parity::{Case, Probe};

    let cfg: HttpConfig = toml::from_str(
        "idle_timeout_ms=50\n[[routes]]\ncache={coalesce=true, coalesce_timeout_ms=1000}",
    )
    .unwrap();
    let router = crate::Router::with_handler_factory(&cfg, |_| {
        Ok(Arc::new(Probe::new(Case::PendingResponse)))
    })
    .unwrap();
    let now = Instant::now();
    let mut leader = parity_state(now, &cfg);
    let mut follower = parity_state(now, &cfg);
    for state in [&mut leader, &mut follower] {
        let mut io = ScriptedIo::new(&request("/"));
        let result = tick(state, &mut io, &cfg, &router, false, now);
        assert!(result.logs.is_empty());
    }
    // The coalescing timer is a wakeup to retry, never a 504.
    assert!(follower.wake_at.is_some());
    assert_eq!(follower.deadline(&cfg), follower.wake_at);
}

#[test]
fn pipelined_cache_hit_uses_the_second_request_id() {
    let cfg = HttpConfig {
        routes: vec![crate::RouteConfig {
            cache: Some(Default::default()),
            body: "ok".into(),
            ..Default::default()
        }],
        ..Default::default()
    };
    let router = crate::Router::new(&cfg).unwrap();
    let mut io = ScriptedIo::new(&request("/").repeat(2));
    let mut ids = ["first", "second"].into_iter();
    let mut next = |_: &[u8]| ids.next().map(str::to_owned);
    let now = Instant::now();
    let result = State::new(now).tick(&mut io, &cfg, &router, false, &mut next, now);
    assert_eq!(result.logs.len(), 2);
    let wire = text(&io);
    let (first, second) = wire.split_once("\r\n\r\nok").unwrap();
    assert!(first.contains("X-Request-Id: first"));
    assert!(second.contains("X-Request-Id: second"));
    assert!(!first.to_ascii_lowercase().contains("\r\nage: "));
    assert!(second.to_ascii_lowercase().contains("\r\nage: "));
    assert!(second.ends_with("\r\n\r\nok"));
}

#[test]
fn response_header_rules_leave_room_for_age_on_cache_hits() {
    for count in [57, 58] {
        let cfg = HttpConfig {
            keep_alive: false,
            routes: vec![crate::RouteConfig {
                cache: Some(Default::default()),
                body: "ok".into(),
                headers: (0..count).map(|i| (format!("X-{i}"), "v".into())).collect(),
                response_add_headers: [("X-Tag".into(), "extra".into())].into(),
                ..Default::default()
            }],
            ..Default::default()
        };
        let router = crate::Router::new(&cfg).unwrap();
        for i in 0..2 {
            let now = Instant::now();
            let mut io = ScriptedIo::new(&request("/"));
            tick(&mut State::new(now), &mut io, &cfg, &router, false, now);
            let wire = text(&io);
            assert!(wire.starts_with("HTTP/1.1 200 "), "{wire}");
            assert!(wire.contains("X-Tag: extra\r\n"));
            assert_eq!(wire.contains("\r\nAge: "), i == 1 && count == 57);
        }
    }
}

#[test]
fn proxy_response_header_rules_run_once_after_cache_lookup_and_fill() {
    let origin = TcpListener::bind("127.0.0.1:0").unwrap();
    origin.set_nonblocking(true).unwrap();
    let cfg: HttpConfig = toml::from_str(&format!(
        r#"
        proxy_pool_max_idle = 0
        [[routes]]
        proxy_pass = "{}"
        cache = {{ ttl_secs = 60 }}
        response_set_headers = {{ cache-control = "no-store" }}
        response_add_headers = {{ X-Tag = "edge" }}
        response_remove_headers = ["X-Internal"]
        "#,
        origin.local_addr().unwrap()
    ))
    .unwrap();
    let router = crate::Router::new(&cfg).unwrap();
    let now = Instant::now();
    let mut state = parity_state(now, &cfg);
    let worker = state.exchanges.clone().unwrap();
    let mut io = ScriptedIo::new(&request("/").repeat(2));
    io.input
        .extend(b"HEAD / HTTP/1.1\r\nHost: example.test\r\n\r\n");
    let mut peer = None;
    while state.requests_handled < 3 || !io.output.ends_with(b"\r\n\r\n") {
        assert!(now.elapsed() < Duration::from_secs(3), "{}", text(&io));
        worker.connector.dispatch_network_events().unwrap();
        assert!(tick(&mut state, &mut io, &cfg, &router, false, now).alive);
        if let Ok((mut stream, _)) = origin.accept() {
            // Downstream no-store must not prevent the origin response being cached.
            assert!(peer.is_none(), "cache hit opened a second connection");
            stream.set_nonblocking(false).unwrap();
            stream
                .write_all(
                    b"HTTP/1.1 200 OK\r\nCache-Control: public, max-age=60\r\n\
                      x-tag: origin\r\nX-Internal: one\r\nx-internal: two\r\n\
                      Content-Length: 2\r\n\r\nok",
                )
                .unwrap();
            peer = Some(stream);
        }
        std::thread::yield_now();
    }
    let wire = text(&io).to_ascii_lowercase();
    let replies: Vec<_> = wire.split("http/1.1 200 ok\r\n").skip(1).collect();
    assert_eq!(replies.len(), 3, "{wire}");
    for (i, reply) in replies.iter().enumerate() {
        let (head, body) = reply.split_once("\r\n\r\n").unwrap();
        assert_eq!(head.lines().any(|line| line.starts_with("age: ")), i > 0);
        assert_eq!(head.matches("cache-control:").count(), 1);
        assert!(head.contains("cache-control: no-store"));
        assert!(!head.contains("x-internal:"));
        let tags: Vec<_> = head
            .lines()
            .filter_map(|s| s.strip_prefix("x-tag: "))
            .collect();
        assert_eq!(tags, ["origin", "edge"]);
        assert!(head.contains("content-length: 2"));
        assert_eq!(body, if i == 2 { "" } else { "ok" });
    }
}

#[test]
fn cached_stream_sends_the_pinned_slice_through_partial_writes_without_double_charging() {
    const SIZE: usize = 128 * 1024 + 17;
    struct App(Arc<[u8]>);
    impl Handler for App {
        fn respond(&self, _: &HttpContext) -> Reply {
            StreamResponse::new(
                200,
                vec![],
                Some(SIZE as u64),
                io::Cursor::new(self.0.clone()),
            )
            .into()
        }
    }

    let cfg = HttpConfig {
        max_buffer_bytes: 4096,
        routes: vec![crate::RouteConfig {
            cache: Some(crate::CacheConfig {
                max_object_bytes: SIZE,
                ..Default::default()
            }),
            ..Default::default()
        }],
        ..Default::default()
    };
    let expected: Arc<[u8]> = (0..SIZE).map(|i| (i % 251) as u8).collect();
    let router =
        crate::Router::with_handler_factory(&cfg, |_| Ok(Arc::new(App(expected.clone())))).unwrap();
    let handler = crate::router::VirtualHostMatcher::with_custom(&cfg, Arc::new(router)).unwrap();
    let now = Instant::now();
    let mut state = State::new(now);
    let mut io = ScriptedIo::new(&request("/"));
    let mut ids = ["miss", "hit", "head"].into_iter();
    let mut drive = |state: &mut State, io: &mut ScriptedIo| {
        let mut next = |_: &[u8]| ids.next().map(str::to_owned);
        assert!(state.tick(io, &cfg, &handler, false, &mut next, now).alive);
    };
    while !io.input.is_empty() || !state.output.is_empty() {
        drive(&mut state, &mut io);
    }
    assert!(io.output.ends_with(&expected));

    io.output.clear();
    io.input.extend(request("/"));
    io.write_allowance = 307;
    drive(&mut state, &mut io);
    let head = state.output.len();
    let headers = std::str::from_utf8(&io.output[..head]).unwrap();
    assert!(headers.contains("X-Request-Id: hit"));
    assert!(headers.to_ascii_lowercase().contains("\r\nage: "));
    assert!(
        state.response_body.is_none(),
        "cache hit used a streaming copy"
    );
    let pinned = state.payload.as_ref().unwrap().bytes();
    assert_eq!(pinned.len(), SIZE);
    let ptr = pinned.as_ptr();
    io.write_allowance = usize::MAX;
    io.write_quantum = 721;
    while !state.output.is_empty() {
        assert_eq!(state.payload.as_ref().unwrap().bytes().as_ptr(), ptr);
        assert!(state.retained_bytes() <= cfg.max_buffer_bytes);
        let before = io.output.len();
        drive(&mut state, &mut io);
        assert!(io.output.len() - before <= IO_BUDGET);
    }
    assert_eq!(&io.output[head..], &*expected);
    assert!(state.payload.is_none());

    io.output.clear();
    io.input
        .extend(b"HEAD / HTTP/1.1\r\nHost: example.test\r\n\r\n");
    drive(&mut state, &mut io);
    let wire = text(&io);
    assert!(wire.contains("X-Request-Id: head"));
    assert!(wire.contains(&format!("Content-Length: {SIZE}")));
    assert!(wire.ends_with("\r\n\r\n"));
}

#[test]
fn fragmented_uploads_resolve_each_policy_once_and_never_reuse_a_pipeline_route() {
    use crate::router::{POLICY_CHECKS, VirtualHostMatcher};
    let cfg = HttpConfig {
        allowed_hosts: vec!["test".into()],
        routes: vec![crate::RouteConfig {
            method: "POST".into(),
            path: "/upload".into(),
            ..Default::default()
        }],
        ..Default::default()
    };
    for guarded in [false, true] {
        let app = Arc::new(TestHandler::new());
        let router = crate::Router::with_handler_factory(&cfg, |_| Ok(app.clone())).unwrap();
        let handler: Arc<dyn Handler> = if guarded {
            Arc::new(VirtualHostMatcher::with_custom(&cfg, Arc::new(router)).unwrap())
        } else {
            Arc::new(router)
        };
        let now = Instant::now();
        let mut state = State::new(now);
        let mut io =
            ScriptedIo::new(b"POST /%75pload HTTP/1.1\r\nHost: test\r\nContent-Length: 3\r\n\r\na");
        POLICY_CHECKS.set(0);
        let waiting = tick(&mut state, &mut io, &cfg, handler.as_ref(), false, now);
        assert!(waiting.alive && waiting.logs.is_empty());
        io.input
            .extend(b"bcGET /upload HTTP/1.1\r\nHost: test\r\nContent-Length: 1\r\n\r\nx");
        io.input
            .extend(b"POST /other HTTP/1.1\r\nHost: test\r\nContent-Length: 1\r\n\r\ny");
        io.input
            .extend(b"POST /upload HTTP/1.1\r\nHost: denied\r\nContent-Length: 1\r\n\r\nz");
        let result = tick(&mut state, &mut io, &cfg, handler.as_ref(), false, now);
        assert_eq!(
            result.logs.iter().map(|log| log.status).collect::<Vec<_>>(),
            [200, 405, 404, 403]
        );
        assert_eq!(app.count(), 1);
        assert!(text(&io).contains("abcHTTP/1.1 405 "));
        assert!(text(&io).contains("Allow: POST\r\n"));
        // The outer guard rejects the denied host before the inner router.
        assert_eq!(POLICY_CHECKS.get(), if guarded { 7 } else { 4 });
    }
}

#[test]
fn continue_is_flushed_once_before_upload_and_keeps_the_proxy_lease() {
    let now = Instant::now();
    let cfg = HttpConfig {
        trusted_proxies: vec!["10.0.0.1".parse().unwrap()],
        max_connections_per_ip: 1,
        ..Default::default()
    };
    let admission = Admission::new(cfg.max_buffer_bytes);
    let client = "192.0.2.1:88".parse().unwrap();
    let mut state = State::new(now);
    state.lease = admission.acquire("10.0.0.1:90".parse().unwrap(), &cfg);
    let handler = TestHandler::new();
    let mut io = ScriptedIo::new(b"POST / HTTP/1.1\r\nHost: example.test\r\nX-Forwarded-For: 192.0.2.1\r\nExpect: 100-CoNtInUe\r\nContent-Length: 3\r\n\r\n");
    io.write_allowance = 6;
    let first = tick(&mut state, &mut io, &cfg, &handler, false, now);
    assert!(first.alive && first.logs.is_empty());
    assert_eq!(io.output, b"HTTP/1");
    io.write_allowance = usize::MAX;
    for _ in 0..3 {
        let waiting = tick(&mut state, &mut io, &cfg, &handler, false, now);
        assert!(waiting.alive && waiting.logs.is_empty());
        assert!(admission.acquire(client, &cfg).is_none());
        assert_eq!(handler.count(), 0);
        assert_eq!(state.requests_handled, 0);
        assert_eq!(io.output, b"HTTP/1.1 100 Continue\r\n\r\n");
    }
    io.input.extend(b"abc");
    io.input.extend(request("/next"));
    let done = tick(&mut state, &mut io, &cfg, &handler, false, now);
    assert_eq!(done.logs.len(), 2);
    assert_eq!(done.logs[0].client_ip, Some(client.ip()));
    assert!(admission.acquire(client, &cfg).is_some());
    assert!(text(&io).contains("abcHTTP/1.1 200 "));
    assert_eq!(text(&io).matches("X-Request-Id:").count(), 2);
}

#[test]
fn continue_is_skipped_on_final_decisions_and_http10() {
    let now = Instant::now();
    let cfg = HttpConfig {
        max_body_bytes: 4,
        allowed_hosts: vec!["test".into()],
        routes: vec![crate::RouteConfig::default()],
        ..Default::default()
    };
    let handler = crate::Router::new(&cfg).unwrap();
    for (version, host, rest, status) in [
        ("1.1", "other", "Content-Length: 1\r\n\r\n", 403),
        ("1.1", "test", "Content-Length: 5\r\n\r\n", 413),
        ("1.1", "test", "Content-Length: 0\r\n\r\n", 200),
        ("1.1", "test", "Content-Length: 1\r\n\r\nx", 200),
        ("1.0", "test", "Content-Length: 1\r\n\r\nx", 200),
        (
            "1.1",
            "test",
            "Transfer-Encoding: chunked\r\n\r\n5\r\n",
            413,
        ),
    ] {
        let wire =
            format!("GET / HTTP/{version}\r\nHost: {host}\r\nExpect: 100-continue\r\n{rest}");
        let mut io = ScriptedIo::new(wire.as_bytes());
        let done = tick(&mut State::new(now), &mut io, &cfg, &handler, false, now);
        assert_eq!(done.logs[0].status, status);
        assert!(text(&io).starts_with(&format!("HTTP/{version} {status} ")));
    }
}

#[derive(Default)]
struct Counter(Arc<AtomicUsize>);

impl Handler for Counter {
    fn begin_body(&self, _: &HttpContext) -> Result<BodyMode, u16> {
        Ok(BodyMode::Stream(Box::new(Self(self.0.clone()))))
    }

    fn handle(&self, request: &HttpContext) -> Response {
        assert_eq!(request.path(), "/next");
        Response {
            status: 204,
            headers: vec![],
            body: Default::default(),
        }
    }
}

impl BodySink for Counter {
    fn chunk(&mut self, bytes: &[u8]) -> Result<(), u16> {
        assert!(!bytes.is_empty() && bytes.len() <= READ_CHUNK);
        assert!(bytes.iter().all(|&b| b == b'x'));
        self.0.fetch_add(bytes.len(), Ordering::Relaxed);
        Ok(())
    }

    fn finish(self: Box<Self>, request: &HttpContext) -> Reply {
        assert!(request.body.is_empty());
        let size = self.0.load(Ordering::Relaxed);
        StreamResponse::new(201, vec![], Some(size as u64), io::repeat(b'y')).into()
    }
}

#[test]
fn large_streaming_exchanges_are_incremental_bounded_and_pipeline_safe() {
    let now = Instant::now();
    let size = 1024 * 1024 + 17;
    let cfg = HttpConfig {
        max_body_bytes: size,
        max_buffer_bytes: 32 * 1024,
        ..Default::default()
    };
    for chunked in [true, false] {
        let mut state = State::new(now);
        let handler = Counter::default();
        let framing = if chunked {
            format!("Transfer-Encoding: chunked\r\n\r\n{size:x}\r\n")
        } else {
            format!("Content-Length: {size}\r\n\r\n")
        };
        let mut io =
            ScriptedIo::new(format!("POST / HTTP/1.1\r\nHost: test\r\n{framing}xxx").as_bytes());
        let first = tick(&mut state, &mut io, &cfg, &handler, false, now);
        assert!(first.alive && first.logs.is_empty());
        assert_eq!(handler.0.load(Ordering::Relaxed), 3);
        assert_eq!(state.parser.body_bytes(state.input.len()), 3);
        io.input.extend(std::iter::repeat_n(b'x', size - 3));
        if chunked {
            io.input.extend(b"\r\n0\r\nX-Note: ok\r\n\r\n");
        }
        io.input.extend(request("/next"));
        io.write_quantum = 317;
        let mut statuses = vec![];
        for _ in 0..200 {
            let result = tick(&mut state, &mut io, &cfg, &handler, false, now);
            assert!(result.alive);
            assert!(state.retained_bytes() <= cfg.max_buffer_bytes);
            statuses.extend(result.logs.into_iter().map(|log| log.status));
            if !state.yielded {
                break;
            }
        }
        assert_eq!(statuses, [201, 204]);
        let wire = std::str::from_utf8(&io.output).unwrap();
        let (headers, rest) = wire.split_once("\r\n\r\n").unwrap();
        assert!(headers.contains(&format!("Content-Length: {size}")));
        assert_eq!(&rest[..size], "y".repeat(size));
        assert!(rest[size..].starts_with("HTTP/1.1 204 "));
        assert_eq!(handler.0.load(Ordering::Relaxed), size);
    }
}

struct Generator {
    length: Option<u64>,
    reads: Arc<AtomicUsize>,
}

impl Handler for Generator {
    fn respond(&self, _: &HttpContext) -> Reply {
        struct Source(Arc<AtomicUsize>);
        impl Read for Source {
            fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
                let step = self.0.fetch_add(1, Ordering::Relaxed);
                if step >= 2 {
                    return Ok(0);
                }
                out[0] = b'a' + step as u8;
                Ok(1)
            }
        }
        StreamResponse::new(200, vec![], self.length, Source(self.reads.clone())).into()
    }
}

#[test]
fn response_reader_never_receives_socket_scratch() {
    struct Source;
    impl Read for Source {
        fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
            assert_eq!(out, [0, 0]);
            out.copy_from_slice(b"ok");
            Ok(2)
        }
    }
    struct App;
    impl Handler for App {
        fn respond(&self, _: &HttpContext) -> Reply {
            StreamResponse::new(200, vec![], Some(2), Source).into()
        }
    }
    let now = Instant::now();
    for path in ["/private", "/"] {
        let mut io = ScriptedIo::new(&request(path));
        let result = tick(
            &mut State::new(now),
            &mut io,
            &HttpConfig::default(),
            &App,
            false,
            now,
        );
        assert_eq!(result.logs[0].path(), Some(path));
        assert!(io.output.ends_with(b"\r\n\r\nok"));
    }
}

#[test]
fn unknown_length_streams_wait_for_output_and_use_version_specific_framing() {
    let cfg = HttpConfig::default();
    let now = Instant::now();
    for version in ["1.1", "1.0"] {
        for method in ["HEAD", "GET"] {
            let handler = Generator {
                length: None,
                reads: Default::default(),
            };
            let mut state = State::new(now);
            let mut io = ScriptedIo::new(
                format!(
                    "{method} / HTTP/{version}\r\nHost: test\r\nConnection: keep-alive\r\n\r\n"
                )
                .as_bytes(),
            );
            io.write_allowance = 1;
            assert!(tick(&mut state, &mut io, &cfg, &handler, false, now).alive);
            assert_eq!(handler.reads.load(Ordering::Relaxed), 0);
            io.write_allowance = usize::MAX;
            let done = tick(&mut state, &mut io, &cfg, &handler, false, now);
            let wire = text(&io);
            assert!(!wire.contains("Content-Length"));
            if method == "HEAD" {
                assert_eq!(handler.reads.load(Ordering::Relaxed), 0);
                assert!(wire.ends_with("\r\n\r\n"));
                assert!(done.alive);
            } else if version == "1.1" {
                assert!(wire.contains("Transfer-Encoding: chunked\r\n"));
                assert!(wire.ends_with("\r\n\r\n1\r\na\r\n1\r\nb\r\n0\r\n\r\n"));
                assert!(done.alive);
            } else {
                assert!(wire.contains("Connection: close\r\n"));
                assert!(wire.ends_with("\r\n\r\nab"));
                assert!(!done.alive);
            }
        }
    }
}

#[test]
fn truncated_source_never_reuses_the_connection() {
    let now = Instant::now();
    let handler = Generator {
        length: Some(4),
        reads: Default::default(),
    };
    let mut io = ScriptedIo::new(&[request("/"), request("/next")].concat());
    let result = tick(
        &mut State::new(now),
        &mut io,
        &HttpConfig::default(),
        &handler,
        false,
        now,
    );
    assert!(!result.alive);
    assert_eq!(result.logs.len(), 1);
    assert!(text(&io).ends_with("\r\n\r\nab"));
}

#[test]
fn custom_handlers_keep_module_policy_and_can_read_a_buffered_request() {
    let cfg = HttpConfig {
        allowed_hosts: vec!["test".into()],
        ..Default::default()
    };
    let app = Arc::new(TestHandler::new());
    let handler = crate::router::VirtualHostMatcher::with_custom(&cfg, app.clone()).unwrap();
    let now = Instant::now();
    let mut io = ScriptedIo::new(
        b"GET / HTTP/1.1\r\nHost: other\r\n\r\n\
          POST /custom HTTP/1.1\r\nHost: test\r\nContent-Length: 3\r\n\r\nabc\
          POST /%2f HTTP/1.1\r\nHost: test\r\nExpect: 100-continue\r\nContent-Length: 1\r\n\r\n",
    );
    let result = tick(&mut State::new(now), &mut io, &cfg, &handler, false, now);
    assert_eq!(
        result.logs.iter().map(|log| log.status).collect::<Vec<_>>(),
        [403, 200, 400]
    );
    assert_eq!(app.count(), 1);
    assert!(text(&io).contains("abcHTTP/1.1 400 "));
}

#[test]
fn streamed_chunks_and_buffered_bodies_keep_separate_limits() {
    let now = Instant::now();
    let mut cfg = HttpConfig {
        max_body_bytes: 4,
        ..Default::default()
    };
    let sink = Counter::default();
    let mut state = State::new(now);
    let mut io = ScriptedIo::new(
        b"POST / HTTP/1.1\r\nHost: test\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nxxx\r\n",
    );
    assert!(tick(&mut state, &mut io, &cfg, &sink, false, now).alive);
    io.input.extend(b"2\r\nxx\r\n0\r\n\r\n");
    assert!(!tick(&mut state, &mut io, &cfg, &sink, false, now).alive);
    assert!(text(&io).starts_with("HTTP/1.1 413 "));
    assert_eq!(sink.0.load(Ordering::Relaxed), 3);
    cfg.max_body_bytes = 2 * 1024 * 1024;
    for framing in [
        "Content-Length: 1048577\r\n\r\n",
        "Transfer-Encoding: chunked\r\n\r\n100001\r\n",
    ] {
        let mut io = ScriptedIo::new(
            format!("POST / HTTP/1.1\r\nHost: test\r\nExpect: 100-continue\r\n{framing}")
                .as_bytes(),
        );
        let app = TestHandler::new();
        assert!(!tick(&mut State::new(now), &mut io, &cfg, &app, false, now).alive);
        assert!(text(&io).starts_with("HTTP/1.1 413 "));
        assert_eq!(app.count(), 0);
    }
}

#[test]
fn ordinary_hex_sizes_scale_with_the_upload_while_redundant_digits_are_bounded() {
    let now = Instant::now();
    let cfg = HttpConfig {
        max_header_bytes: 128,
        ..Default::default()
    };
    for (size, status) in [("10", 201), ("010", 431)] {
        let mut io =
            ScriptedIo::new(b"POST / HTTP/1.1\r\nHost: test\r\nTransfer-Encoding: chunked\r\n\r\n");
        io.input.extend(
            format!("{size}\r\nxxxxxxxxxxxxxxxx\r\n")
                .repeat(300)
                .bytes(),
        );
        io.input.extend(b"0\r\n\r\n");
        let handler = Counter::default();
        let outcome = tick(&mut State::new(now), &mut io, &cfg, &handler, false, now);
        assert_eq!(outcome.logs[0].status, status);
        if status == 201 {
            assert_eq!(handler.0.load(Ordering::Relaxed), 4800);
        }
    }
}

#[test]
fn partial_upload_charges_the_id_and_adjusts_reads_to_a_small_budget() {
    let now = Instant::now();
    let cfg = HttpConfig {
        max_buffer_bytes: 4096,
        ..Default::default()
    };
    let mut state = State::new(now);
    let handler = Counter::default();
    let mut io = ScriptedIo::new(b"POST / HTTP/1.1\r\nHost: test\r\nContent-Length: 16384\r\n\r\n");
    let waiting = tick(&mut state, &mut io, &cfg, &handler, false, now);
    assert!(waiting.alive);
    let mut other = State::new(now);
    let mut same_head = ScriptedIo::new(&state.input);
    let larger_id = "transport-id".to_string() + "-more";
    let extra = larger_id.capacity() - "transport-id".len();
    let mut id = Some(larger_id);
    let waiting = other.tick(
        &mut same_head,
        &cfg,
        &handler,
        false,
        &mut |_| id.take(),
        now,
    );
    assert!(waiting.alive);
    assert_eq!(other.retained_bytes(), state.retained_bytes() + extra);
    io.input.extend(std::iter::repeat_n(b'x', 16384));
    let result = tick(&mut state, &mut io, &cfg, &handler, false, now);
    assert_eq!(result.logs[0].status, 201);
    assert!(result.alive && state.retained_bytes() <= 4096);
    assert!(tick(&mut state, &mut io, &cfg, &handler, false, now).alive);
    assert!(text(&io).ends_with(&"y".repeat(16384)));
}

#[test]
fn rejected_or_incomplete_uploads_never_call_finish_or_dispatch_a_successor() {
    struct Upload;
    impl Handler for Upload {
        fn validate_head(&self, ctx: &HttpContext) -> Result<(), u16> {
            assert_eq!(ctx.request_id, "original");
            if ctx.path() == "/reject-head" {
                return Err(409);
            }
            Ok(())
        }
        fn begin_body(&self, request: &HttpContext) -> Result<BodyMode, u16> {
            assert_eq!(request.request_id, "original");
            if request.path() == "/deny" {
                return Err(403);
            }
            Ok(BodyMode::Stream(Box::new(Self)))
        }
        fn respond(&self, _: &HttpContext) -> Reply {
            panic!("unexpected dispatch")
        }
    }
    impl BodySink for Upload {
        fn chunk(&mut self, bytes: &[u8]) -> Result<(), u16> {
            if bytes.contains(&b'!') {
                Err(422)
            } else {
                Ok(())
            }
        }
        fn finish(self: Box<Self>, _: &HttpContext) -> Reply {
            panic!("unexpected commit")
        }
    }
    let now = Instant::now();
    for (path, framing, status) in [
        ("/reject-head", "Content-Length: 2\r\n\r\n", 409),
        (
            "/deny",
            "Expect: 100-continue\r\nContent-Length: 2\r\n\r\n",
            403,
        ),
        (
            "/",
            "Content-Length: 2\r\n\r\na!GET /next HTTP/1.0\r\n\r\n",
            422,
        ),
        (
            "/",
            "Transfer-Encoding: chunked\r\n\r\n1\r\na\r\n0\r\nHost: x\r\n\r\n",
            400,
        ),
        ("/", "Content-Length: 3\r\n\r\na", 400),
    ] {
        let mut io =
            ScriptedIo::new(format!("POST {path} HTTP/1.1\r\nHost: test\r\n{framing}").as_bytes());
        io.eof = true;
        let mut id = Some("original".to_owned());
        let result = State::new(now).tick(
            &mut io,
            &HttpConfig::default(),
            &Upload,
            false,
            &mut |_| id.take(),
            now,
        );
        assert!(!result.alive);
        assert_eq!(result.logs.len(), 1);
        assert_eq!(result.logs[0].request_id, "original");
        assert!(text(&io).contains("X-Request-Id: original\r\n"));
        assert!(text(&io).starts_with(&format!("HTTP/1.1 {status} ")));
    }
}

#[test]
fn waiting_on_continue_flush_never_extends_the_body_deadline() {
    let now = Instant::now();
    let cfg = HttpConfig {
        body_timeout_ms: 50,
        ..Default::default()
    };
    let mut state = State::new(now);
    let mut io = ScriptedIo::new(
        b"POST / HTTP/1.1\r\nHost: test\r\nExpect: 100-continue\r\nContent-Length: 5\r\n\r\n",
    );
    io.block_flush = true;
    let app = TestHandler::new();
    assert!(tick(&mut state, &mut io, &cfg, &app, false, now).alive);
    let deadline = now + Duration::from_millis(50);
    assert_eq!(state.deadline(&cfg), Some(deadline));
    io.input.extend(b"bytes");
    assert!(!tick(&mut state, &mut io, &cfg, &app, false, deadline).alive);
    assert_eq!(text(&io), "HTTP/1.1 100 Continue\r\n\r\n");
    assert_eq!(app.count(), 0);
}

#[test]
fn streaming_write_rate_and_deadline_cover_all_blocks_through_flush() {
    struct Big;
    impl Handler for Big {
        fn respond(&self, _: &HttpContext) -> Reply {
            StreamResponse::new(200, vec![], Some(64 * 1024), io::repeat(b'x')).into()
        }
    }
    let cfg = HttpConfig {
        min_write_bytes_per_sec: 32768,
        min_write_grace_ms: 100,
        write_timeout_ms: 1500,
        ..Default::default()
    };
    let now = Instant::now();
    let mut io = ScriptedIo::new(&request("/"));
    io.block_flush = true;
    let mut state = State::new(now);
    assert!(tick(&mut state, &mut io, &cfg, &Big, false, now).alive);
    assert_eq!(state.transport_sent, io.output.len() as u64);
    assert!(state.deadline(&cfg).unwrap() > now + Duration::from_millis(900));
    for elapsed in [900, 1200] {
        assert!(
            tick(
                &mut state,
                &mut io,
                &cfg,
                &Big,
                false,
                now + Duration::from_millis(elapsed)
            )
            .alive
        );
    }
    assert!(io.flush_calls > 0);
    let deadline = now + Duration::from_millis(1500);
    assert_eq!(state.deadline(&cfg), Some(deadline));
    assert!(!tick(&mut state, &mut io, &cfg, &Big, false, deadline).alive);
}

#[test]
fn passive_health_charges_only_timeouts_waiting_for_the_origin_body() {
    use crate::{ProxyBackend, ProxyHealthConfig, ReverseProxyHandler};

    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Stop {
        Idle,
        Write,
        EarlyReply,
        LateBody,
        ClientBlocked,
        TlsBlocked,
        ClientGone,
        Drain,
    }

    for stop in [
        Stop::Idle,
        Stop::Write,
        Stop::EarlyReply,
        Stop::LateBody,
        Stop::ClientBlocked,
        Stop::TlsBlocked,
        Stop::ClientGone,
        Stop::Drain,
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let handler = ReverseProxyHandler::from_backends(
            &[ProxyBackend::new(
                listener.local_addr().unwrap().to_string(),
            )],
            None,
            Some(&ProxyHealthConfig::default()),
        )
        .unwrap();
        let cfg = HttpConfig {
            body_timeout_ms: if stop == Stop::LateBody { 10 } else { 500 },
            idle_timeout_ms: if matches!(stop, Stop::Idle | Stop::EarlyReply | Stop::LateBody) {
                50
            } else {
                500
            },
            write_timeout_ms: 100,
            ..Default::default()
        };
        let now = Instant::now();
        let mut state = State::new(now);
        state.exchanges = Some(Arc::new(ExchangeContext::new(
            Connector::new(),
            TimerService::new(),
            &cfg,
        )));
        state.waker = Some(Waker::noop().clone());
        let mut io = if matches!(stop, Stop::EarlyReply | Stop::LateBody) {
            ScriptedIo::new(b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 100\r\n\r\na")
        } else {
            ScriptedIo::new(&request("/"))
        };
        if stop == Stop::ClientBlocked {
            io.write_allowance = 1;
        }
        if stop == Stop::TlsBlocked {
            io.block_flush = true;
            state.tls = Some(Arc::new(TlsHandshakeInfo {
                client_cert_sha256: None,
                server_name: None,
                negotiated_alpn: None,
                protocol_version: None,
                cipher_suite: None,
                resumed: false,
                client_hello: None,
            }));
        }
        // Keep the real origin socket open after a partial 200. Advance only
        // the downstream clock, so this test never depends on timer jitter.
        let mut peer = None;
        let limit = now + Duration::from_secs(3);
        while state.response_body.is_none() {
            assert!(Instant::now() < limit, "origin head stalled: {stop:?}");
            assert!(tick(&mut state, &mut io, &cfg, &handler, false, now).alive);
            if peer.is_none() {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        stream.set_nonblocking(false).unwrap();
                        stream
                            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\na")
                            .unwrap();
                        peer = Some(stream);
                    }
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                    Err(e) => panic!("{e}"),
                }
            }
            std::thread::yield_now();
        }
        assert_eq!(
            state.waiting,
            !matches!(stop, Stop::ClientBlocked | Stop::TlsBlocked),
            "{stop:?}"
        );
        if stop == Stop::ClientGone {
            io.fail_write = true;
            peer.as_mut().unwrap().write_all(b"b").unwrap();
            while tick(&mut state, &mut io, &cfg, &handler, false, now).alive {
                assert!(Instant::now() < limit);
                std::thread::yield_now();
            }
        } else {
            if stop == Stop::Drain {
                state.drain_deadline = Some(now + Duration::from_millis(10));
            }
            let mut end = state.deadline(&cfg).unwrap();
            if stop == Stop::LateBody {
                // A delayed timer observes both an expired client upload and
                // a later source deadline. Only the client stalled first.
                assert_eq!(end, now + Duration::from_millis(10));
                end += Duration::from_millis(50);
            }
            assert!(!tick(&mut state, &mut io, &cfg, &handler, false, end).alive);
        }
        if stop != Stop::ClientBlocked {
            assert!(text(&io).starts_with("HTTP/1.1 200 "));
            assert_eq!(text(&io).matches("HTTP/1.1").count(), 1);
        }
        let next = crate::v1::parser::parse_request(
            &request("/"),
            ParseLimits {
                max_header_bytes: 1024,
                max_body_bytes: 0,
            },
        )
        .unwrap()
        .unwrap()
        .request;
        assert_eq!(
            matches!(
                handler.respond(&HttpContext::new(next, "next".into())),
                Reply::Buffered(Response { status: 503, .. })
            ),
            matches!(stop, Stop::Idle | Stop::EarlyReply),
            "{stop:?}"
        );
    }
}

fn proxy_gate(independent: bool) -> (impl Handler, Arc<AtomicBool>) {
    #[derive(Clone)]
    struct Gate(Arc<AtomicBool>, bool);
    impl Handler for Gate {
        fn respond(&self, _: &HttpContext) -> Reply {
            Reply::Pending(Box::new(self.clone()))
        }
    }
    impl Exchange for Gate {
        fn chunk(&mut self, _: &[u8]) -> Result<(), u16> {
            unreachable!()
        }
        fn uses_proxy_timeouts(&self) -> bool {
            true
        }
        fn independent_of_http_pool(&self) -> bool {
            self.1
        }
        fn buffered_bytes(&self) -> usize {
            0
        }
        fn poll(
            &mut self,
            _: &ExchangeContext,
            _: &Waker,
            complete: bool,
        ) -> Result<ExchangePoll, u16> {
            assert!(complete);
            Ok(if self.0.load(Ordering::Relaxed) {
                ExchangePoll::Ready {
                    response: StreamResponse::new(200, vec![], Some(0), io::empty()),
                    buffered_bytes: 0,
                }
            } else {
                ExchangePoll::Wait(None)
            })
        }
    }

    let open = Arc::new(AtomicBool::new(false));
    (Gate(open.clone(), independent), open)
}

#[test]
fn repeated_proxy_wait_preserves_the_unread_pipeline() {
    let cfg = HttpConfig {
        proxy_pool_max_idle: 1,
        ..HttpConfig::default()
    };
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let (gate, _) = proxy_gate(false);
    for pipelined in [false, true] {
        let (stream, _peer) = core_pair(&listener);
        let exchanges = Arc::new(ExchangeContext::new(
            Connector::new(),
            TimerService::new(),
            &cfg,
        ));
        let mut conn = Connection::new(stream, Instant::now()).with_exchanges(exchanges);
        conn.watch_io(Waker::noop().clone());
        // Supply the entire batch so TCP segmentation cannot hide the second head.
        conn.state.input = request("/first");
        if pipelined {
            conn.state.input.extend_from_slice(&request("/second"));
        }
        for _ in 0..2 {
            let result = conn.tick(&cfg, &gate, false, &mut |_| Some("id".into()));
            assert!(result.alive && result.logs.is_empty() && conn.state.waiting);
            let unread = &conn.state.input[conn.state.input_start..];
            if pipelined {
                assert_eq!(unread, request("/second"));
            } else {
                assert!(unread.is_empty());
            }
        }
    }
}

#[test]
fn proxy_wait_notifies_once_without_consuming_a_pipeline_or_extending_the_deadline() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    for (pipeline, pool, independent) in [
        (false, 1, false),
        (true, 1, false),
        (true, 0, false),
        (true, 0, true),
    ] {
        let cfg = HttpConfig {
            proxy_response_timeout_ms: Some(3_000),
            proxy_pool_max_idle: pool,
            ..HttpConfig::default()
        };
        let connector = Connector::new();
        let exchanges = Arc::new(ExchangeContext::new(
            connector.clone(),
            TimerService::new(),
            &cfg,
        ));
        let (stream, mut peer) = core_pair(&listener);
        connector.register_connection(&stream).unwrap();
        let mut conn = Connection::new(stream, Instant::now()).with_exchanges(exchanges);
        conn.watch_io(Waker::noop().clone());
        let (gate, open) = proxy_gate(independent);
        let drive =
            |conn: &mut Connection| conn.tick(&cfg, &gate, false, &mut |_| Some("id".into()));
        let wait_readable = || {
            let end = Instant::now() + Duration::from_secs(2);
            while connector.dispatch_network_events().unwrap() == 0 {
                assert!(Instant::now() < end, "missing downstream notification");
                std::thread::yield_now();
            }
        };
        peer.write_all(&request("/first")).unwrap();
        wait_readable();
        assert!(drive(&mut conn).alive && conn.state.waiting);
        let deadline = conn.deadline(&cfg);
        assert_eq!(
            deadline,
            Some(conn.state.last_activity + Duration::from_secs(3))
        );
        if pipeline {
            peer.write_all(&request("/second")).unwrap();
        }
        peer.shutdown(Shutdown::Write).unwrap();
        if pool != 0 || (cfg!(target_os = "linux") && independent) {
            wait_readable();
        } else {
            // With pooling disabled, keep the original suspended watch.
            let end = Instant::now() + Duration::from_millis(25);
            while Instant::now() < end {
                assert_eq!(connector.dispatch_network_events().unwrap(), 0);
                std::thread::yield_now();
            }
        }
        assert_eq!(connector.dispatch_network_events().unwrap(), 0);
        let pending = drive(&mut conn);
        assert!(pending.alive && pending.logs.is_empty() && conn.state.waiting);
        assert!(conn.state.input.is_empty() && !conn.state.eof);
        assert_eq!(conn.deadline(&cfg), deadline);
        assert_eq!(connector.dispatch_network_events().unwrap(), 0);
        open.store(true, Ordering::Relaxed);
        let done = drive(&mut conn);
        assert_eq!(done.logs.len(), if pipeline { 2 } else { 1 });
        assert!(done.logs.iter().all(|log| log.status == 200));
        if done.alive {
            // The FIN may arrive separately from the pipelined request.
            wait_readable();
            assert!(!drive(&mut conn).alive);
        }
    }
}

#[test]
fn blocked_exchange_pauses_client_reads_and_the_rate_clock_but_not_the_upload_limit() {
    struct Pause(Arc<AtomicUsize>);
    impl Handler for Pause {
        fn begin_body(&self, _: &HttpContext) -> Result<BodyMode, u16> {
            Ok(BodyMode::Exchange(Box::new(Self(self.0.clone()))))
        }
    }
    impl Exchange for Pause {
        fn chunk(&mut self, bytes: &[u8]) -> Result<(), u16> {
            self.0.fetch_add(bytes.len(), Ordering::Relaxed);
            Ok(())
        }

        fn poll(
            &mut self,
            _: &ExchangeContext,
            _: &Waker,
            complete: bool,
        ) -> Result<ExchangePoll, u16> {
            Ok(if complete {
                ExchangePoll::Ready {
                    response: StreamResponse::new(200, vec![], Some(0), io::empty()),
                    buffered_bytes: 0,
                }
            } else if self.0.load(Ordering::Relaxed) == 1 {
                ExchangePoll::Wait(None)
            } else {
                ExchangePoll::Receive
            })
        }

        fn buffered_bytes(&self) -> usize {
            0
        }
    }

    let cfg = HttpConfig {
        min_read_grace_ms: 100,
        body_timeout_ms: 2_000,
        ..HttpConfig::default()
    };
    let now = Instant::now();
    let handler = Pause(Arc::new(AtomicUsize::new(0)));
    let mut state = State::new(now);
    state.exchanges = Some(Arc::new(ExchangeContext::new(
        aeg_maia::net::Connector::new(),
        aeg_maia::timer::TimerService::new(),
        &cfg,
    )));
    state.waker = Some(Waker::noop().clone());
    let mut io =
        ScriptedIo::new(b"POST / HTTP/1.1\r\nHost: localhost\r\nContent-Length: 3\r\n\r\na");
    let first = tick(&mut state, &mut io, &cfg, &handler, false, now);
    assert!(first.alive && state.waiting && !state.yielded);
    assert_eq!(state.deadline(&cfg), Some(now + Duration::from_secs(2)));
    io.input.extend(b"bc");
    let later = now + Duration::from_millis(500);
    assert!(tick(&mut state, &mut io, &cfg, &handler, false, later).alive);
    assert_eq!(io.read_calls, 1);
    assert_eq!(io.input.len(), 2);
    handler.0.store(0, Ordering::Relaxed);
    let result = tick(&mut state, &mut io, &cfg, &handler, false, later);
    assert_eq!(result.logs.len(), 1);
    assert_eq!(result.logs[0].status, 200);
    assert_eq!(handler.0.load(Ordering::Relaxed), 2);
    assert!(io.input.is_empty());
}

#[test]
fn proxy_response_timeout_allows_sparse_bytes_but_still_bounds_client_stalls() {
    for (idle, global, route) in [
        (10_000, 3_000, None),
        (100, 4_000, None),
        (10_000, 9_000, Some(3_000)),
        (100, 500, Some(4_000)),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let cfg = HttpConfig {
            idle_timeout_ms: idle,
            proxy_response_timeout_ms: Some(global),
            routes: vec![crate::RouteConfig {
                proxy_pass: Some(listener.local_addr().unwrap().to_string()),
                proxy_response_timeout_ms: route,
                // Both wrappers must preserve the selected exchange's policy.
                cache: route.map(|_| Default::default()),
                compression: route.map(|_| crate::CompressionConfig {
                    gzip: true,
                    ..Default::default()
                }),
                ..Default::default()
            }],
            ..Default::default()
        };
        let app = crate::Router::new(&cfg).unwrap();
        let now = Instant::now();
        let mut state = State::new(now);
        state.exchanges = Some(Arc::new(ExchangeContext::new(
            Connector::new(),
            TimerService::new(),
            &cfg,
        )));
        state.waker = Some(Waker::noop().clone());
        let mut io = ScriptedIo::new(&request("/"));
        let limit = Instant::now() + Duration::from_secs(3);
        let mut peer = loop {
            assert!(Instant::now() < limit);
            assert!(tick(&mut state, &mut io, &cfg, &app, false, now).alive);
            match listener.accept() {
                Ok((peer, _)) => break peer,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => std::thread::yield_now(),
                Err(e) => panic!("{e}"),
            }
        };
        peer.set_nonblocking(false).unwrap();
        let gap = Duration::from_millis(route.unwrap_or(global));
        while state.wake_at.is_some() {
            assert!(Instant::now() < limit);
            assert!(tick(&mut state, &mut io, &cfg, &app, false, now).alive);
        }
        assert_eq!(state.deadline(&cfg), Some(now + gap));
        peer.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\na")
            .unwrap();
        for (second, expected) in [(1, "a"), (2, "ab"), (4, "abc")] {
            let at = now + Duration::from_secs(second);
            while !text(&io).ends_with(expected) {
                assert!(Instant::now() < limit);
                assert!(tick(&mut state, &mut io, &cfg, &app, false, at).alive);
            }
            assert_eq!(state.deadline(&cfg), Some(at + gap));
            // Spurious wakes cannot extend the idle gap.
            assert!(
                tick(
                    &mut state,
                    &mut io,
                    &cfg,
                    &app,
                    false,
                    at + Duration::from_millis(50)
                )
                .alive
            );
            assert_eq!(state.deadline(&cfg), Some(at + gap));
            peer.write_all(&[b'a' + expected.len() as u8]).unwrap();
        }
        io.write_allowance = 0;
        let stalled = now + Duration::from_secs(5);
        while state.waiting {
            assert!(Instant::now() < limit);
            assert!(tick(&mut state, &mut io, &cfg, &app, false, stalled).alive);
        }
        let deadline = stalled + Duration::from_millis(idle.min(cfg.min_write_grace_ms));
        assert_eq!(state.deadline(&cfg), Some(deadline));
        assert!(!tick(&mut state, &mut io, &cfg, &app, false, deadline).alive);
        assert!(text(&io).ends_with("abc"));
    }
}

#[test]
fn fixed_stream_reserves_only_one_bounded_body_block_without_chunk_framing() {
    for n in [1_usize, 2, 8191, 8192, 8193] {
        let mut state = State::new(Instant::now());
        let handler = Generator {
            length: Some(n as u64),
            reads: Arc::default(),
        };
        let mut io = ScriptedIo::new(&request("/"));
        io.write_allowance = 0;
        let result = tick(
            &mut state,
            &mut io,
            &HttpConfig::default(),
            &handler,
            false,
            Instant::now(),
        );
        assert!(result.alive);
        let reserve = state.output.capacity();
        assert!(reserve >= n.min(READ_CHUNK));
        assert!(
            reserve <= n.clamp(1024, READ_CHUNK),
            "length {n}, reserved {reserve}"
        );
        assert_eq!(handler.reads.load(Ordering::Relaxed), 0);
    }
}

#[test]
fn reader_growth_trades_sent_space_and_checks_the_shared_charge_before_retry() {
    let cfg = HttpConfig {
        max_buffer_bytes: 4096,
        ..Default::default()
    };
    let admission = Admission::new(cfg.max_buffer_bytes);
    let mut state = State::new(Instant::now());
    state.lease = admission.acquire("192.0.2.1:90".parse().unwrap(), &cfg);
    let other = admission
        .acquire("192.0.2.2:90".parse().unwrap(), &cfg)
        .unwrap();
    let growth = Arc::new(AtomicUsize::new(0));
    state.output = vec![0; 3072];
    state.written = state.output.len();
    state.response_body = Some(OutgoingBody {
        first: true,
        reader: Box::new(io::repeat(b'x')),
        chunked: true,
        remaining: None,
        source: Some(AsyncSource {
            trailers: None,
            buffered_bytes: 1024,
            hint: Some(crate::Http1BodyHint::Grow(growth.clone())),
            timeout: None,
        }),
    });
    // Zero is a valid initial value for a custom reader. A successful
    // read before the first growth request must not suppress later checks.
    let body = state.response_body.as_mut().unwrap();
    body.read_next(&mut state.output, &mut state.written)
        .unwrap();
    assert_eq!(body.source.as_ref().unwrap().buffered_bytes, 1024);
    state.written = state.output.len();
    growth.store(2048, Ordering::Relaxed);
    assert!(state.reserve_reader_growth(cfg.max_buffer_bytes));
    assert_eq!(state.output.capacity(), 2048);
    assert_eq!(other.buffer_limit(), 0);
    assert_eq!(state.written, state.output.len());
    assert!(!state.output.is_empty());
    growth.store(4096, Ordering::Relaxed);
    assert!(!state.reserve_reader_growth(cfg.max_buffer_bytes));
    drop(state);
    assert_eq!(other.buffer_limit(), 4096);
}

fn parsed_get(id: &str) -> HttpContext {
    let request = crate::v1::parser::parse_request(
        &request("/"),
        ParseLimits {
            max_header_bytes: 1024,
            max_body_bytes: 0,
        },
    )
    .unwrap()
    .unwrap()
    .request;
    HttpContext::new(request, id.into())
}

#[test]
fn only_a_complete_short_async_body_shares_the_header_write() {
    for (ready, bytes, expected, status) in [
        (true, &b"ok"[..], 1, 200),
        (false, &b"ok"[..], 2, 200),
        (true, &b"x"[..], 1, 502),
    ] {
        let cfg = HttpConfig {
            chunked_response: true,
            ..Default::default()
        };
        let now = Instant::now();
        let mut state = State::new(now);
        let source = AsyncSource {
            trailers: None,
            buffered_bytes: bytes.len(),
            timeout: None,
            hint: ready.then_some(crate::Http1BodyHint::Complete),
        };
        let mut logs = vec![];
        state.finish_response(
            parsed_get("ready"),
            Ok(StreamResponse::new(200, vec![], Some(2), bytes).into()),
            Some(source),
            &cfg,
            &mut logs,
            cfg.max_buffer_bytes,
        );
        let mut io = ScriptedIo::new(b"");
        tick(&mut state, &mut io, &cfg, &TestHandler::new(), false, now);
        assert_eq!(io.write_calls, expected);
        assert_eq!(logs[0].status, status);
        if status == 200 {
            assert!(text(&io).contains("Content-Length: 2\r\n"));
            assert!(text(&io).ends_with("\r\n\r\nok"));
        }
    }
}

fn queue_short_proxy_response(state: &mut State, cfg: &HttpConfig) {
    state.finish_response(
        parsed_get("first"),
        Ok(StreamResponse::new(200, vec![], Some(2), &b"ok"[..]).into()),
        Some(AsyncSource {
            trailers: None,
            buffered_bytes: 2,
            timeout: None,
            hint: Some(crate::Http1BodyHint::Complete),
        }),
        cfg,
        &mut vec![],
        cfg.max_buffer_bytes,
    );
}

#[test]
fn short_proxy_write_parks_only_if_no_buffered_pipeline_needs_work() {
    let cfg = HttpConfig::default();
    let now = Instant::now();
    let next = request("/second");
    for buffered in [false, true] {
        let mut state = State::new(now);
        state.waker = Some(Waker::noop().clone());
        if buffered {
            state.input.extend_from_slice(&next);
        }
        queue_short_proxy_response(&mut state, &cfg);
        let mut io = ScriptedIo::new(b"");
        let done = tick(&mut state, &mut io, &cfg, &TestHandler::new(), false, now);
        assert!(done.alive && !state.yielded && !state.waiting);
        assert_eq!(done.logs.len(), usize::from(buffered));
        assert_eq!(io.write_calls, if buffered { 2 } else { 1 });
        if !buffered {
            // An edge-triggered watch needs a terminating WouldBlock.
            assert_eq!(io.read_calls, usize::from(cfg!(target_os = "linux")));
        }
    }
}

#[test]
fn completed_proxy_write_handles_unread_data_after_a_fired_one_shot() {
    let cfg = HttpConfig::default();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let connector = Connector::new();
    let (stream, mut peer) = core_pair(&listener);
    connector.register_connection(&stream).unwrap();
    let mut conn = Connection::new(stream, Instant::now());
    conn.watch_io(Waker::noop().clone());
    conn.stream.set_interest_once(true, false);
    let wait = || {
        let end = Instant::now() + Duration::from_secs(2);
        while connector.dispatch_network_events().unwrap() == 0 {
            assert!(Instant::now() < end, "missing downstream notification");
            std::thread::yield_now();
        }
    };
    peer.write_all(&request("/second")).unwrap();
    wait();
    assert_eq!(connector.dispatch_network_events().unwrap(), 0);
    queue_short_proxy_response(&mut conn.state, &cfg);
    let handler = TestHandler::new();
    let drive =
        |conn: &mut Connection| conn.tick(&cfg, &handler, false, &mut |_| Some("id".into()));
    let first = drive(&mut conn);
    assert!(first.alive && !conn.yielded());
    if cfg!(target_os = "linux") {
        // No notification is guaranteed for the unread suffix of the edge.
        assert_eq!(first.logs.len(), 1);
    } else {
        assert!(first.logs.is_empty());
        wait();
        let second = drive(&mut conn);
        assert!(second.alive);
        assert_eq!(second.logs.len(), 1);
    }
    peer.shutdown(Shutdown::Write).unwrap();
    wait();
    assert!(!drive(&mut conn).alive);
}

#[test]
fn fixed_async_body_coalescing_respects_size_and_partial_writes() {
    struct Counted(io::Cursor<Vec<u8>>, Arc<AtomicUsize>);
    impl Read for Counted {
        fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
            self.1.fetch_add(1, Ordering::Relaxed);
            self.0.read(out)
        }
    }

    let cfg = HttpConfig::default();
    let now = Instant::now();
    let handler = TestHandler::new();
    for (len, complete, coalesced) in [
        (2048, true, true),
        (2049, true, true),
        (4096, true, true),
        (4097, true, false),
        (2048, false, false),
    ] {
        let mut state = State::new(now);
        let data: Vec<u8> = (0..len).map(|i| (i % 251) as u8).collect();
        let reads = Arc::new(AtomicUsize::new(0));
        let reader = Counted(io::Cursor::new(data.clone()), reads.clone());
        let response = StreamResponse::new(200, vec![], Some(len as u64), reader);
        let source = AsyncSource {
            trailers: None,
            buffered_bytes: len,
            timeout: None,
            hint: complete.then_some(crate::Http1BodyHint::Complete),
        };
        state.finish_response(
            parsed_get("ready"),
            Ok(response.into()),
            Some(source),
            &cfg,
            &mut vec![],
            cfg.max_buffer_bytes,
        );
        assert_eq!(reads.load(Ordering::Relaxed), usize::from(coalesced));
        let mut io = ScriptedIo::new(b"");
        // Stall inside the combined body, or inside the headers for a stream.
        let first = if coalesced { 1024 } else { 1 };
        io.write_allowance = first;
        assert!(tick(&mut state, &mut io, &cfg, &handler, false, now).alive);
        assert_eq!(io.output.len(), first);
        assert_eq!(reads.load(Ordering::Relaxed), usize::from(coalesced));
        let writes = io.write_calls;
        io.write_allowance = usize::MAX;
        assert!(tick(&mut state, &mut io, &cfg, &handler, false, now).alive);
        assert_eq!(io.write_calls - writes, if coalesced { 1 } else { 2 });
        assert_eq!(reads.load(Ordering::Relaxed), 1);
        let end = io.output.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
        let head = std::str::from_utf8(&io.output[..end]).unwrap();
        assert!(head.contains(&format!("Content-Length: {len}\r\n")));
        assert_eq!(&io.output[end..], data);
    }
}

#[test]
fn complete_stream_replaces_spoofed_ids_and_fits_the_exact_wire_budget() {
    let cfg = HttpConfig::default();
    let mut state = State::new(Instant::now());
    let fields = ["x-request-id", "X-ReQuEsT-Id"].map(|name| Header {
        name: name.into(),
        value: "spoofed".into(),
    });
    let response = StreamResponse::new(200, fields.into(), Some(2), &b"ok"[..]);
    let source = AsyncSource {
        trailers: None,
        buffered_bytes: 64,
        timeout: None,
        hint: Some(crate::Http1BodyHint::Complete),
    };
    let size = concat!(
        "HTTP/1.1 200 OK\r\nX-Request-Id: transport\r\n",
        "Date: Sun, 06 Nov 1994 08:49:37 GMT\r\n",
        "Content-Type: text/plain; charset=utf-8\r\n",
        "Content-Length: 2\r\n\r\nok",
    )
    .len();
    state.finish_response(
        parsed_get("transport"),
        Ok(response.into()),
        Some(source),
        &cfg,
        &mut vec![],
        size,
    );
    let wire = std::str::from_utf8(&state.output).unwrap();
    assert_eq!(wire.len(), size);
    assert!(wire.starts_with("HTTP/1.1 200 OK\r\nX-Request-Id: transport\r\n"));
    assert!(!wire.contains("spoofed"));
    assert!(wire.ends_with("\r\n\r\nok"));
    assert_eq!(state.retained_bytes(), size);
    assert!(state.response_body.is_none());
}

#[test]
fn complete_proxy_reader_is_released_on_first_write_even_if_client_stalls() {
    let now = Instant::now();
    let mut state = State::new(now);
    let cfg = HttpConfig::default();
    state.output = b"head".to_vec();
    state.response_body = Some(OutgoingBody {
        first: true,
        reader: Box::new(&b"ok"[..]),
        remaining: Some(2),
        source: None,
        chunked: false,
    });
    state.append_complete_body().unwrap();
    assert_eq!(state.output, b"headok");
    assert!(state.response_body.is_some());
    let mut io = ScriptedIo::new(b"");
    io.write_allowance = 0;
    assert!(tick(&mut state, &mut io, &cfg, &TestHandler::new(), false, now).alive);
    assert_eq!(io.write_calls, 1);
    assert!(state.response_body.is_none());
    io.write_allowance = usize::MAX;
    assert!(tick(&mut state, &mut io, &cfg, &TestHandler::new(), false, now).alive);
    assert_eq!(io.output, b"headok");
}

crate::parity::tests!();

fn parity_state(now: Instant, cfg: &HttpConfig) -> State {
    let mut state = State::new(now);
    state.exchanges = Some(Arc::new(ExchangeContext::new(
        Connector::new(),
        TimerService::new(),
        cfg,
    )));
    state.waker = Some(Waker::noop().clone());
    state
}

fn run_parity(case: crate::parity::Case) {
    use crate::parity::{Case, Probe};
    let probe = Probe::new(case);
    let cfg = case.config();
    let now = Instant::now();
    let mut state = parity_state(now, &cfg);
    let framing = if case.has_length() {
        "Content-Length: 3\r\n"
    } else if case == Case::EmptyUpload {
        "Transfer-Encoding: chunked\r\n"
    } else {
        ""
    };
    let wire = format!("POST / HTTP/1.1\r\nHost: example.test\r\n{framing}\r\n");
    let mut io = ScriptedIo::new(wire.as_bytes());
    let log = probe.run(|ms, body| {
        match body {
            Some([]) => io.input.extend(b"0\r\n\r\n"),
            Some(bytes) => io.input.extend(bytes),
            None => {}
        }
        tick(
            &mut state,
            &mut io,
            &cfg,
            &probe,
            false,
            now + Duration::from_millis(ms),
        )
        .logs
    });
    let (fields, body) = split_response(&io.output);
    crate::parity::check_fields(&log, &fields);
    if case == Case::TimeoutFallback {
        assert_eq!(body, b"stale");
    }
    if matches!(log.status, 204 | 205) {
        assert!(body.is_empty());
    }
}

fn split_response(wire: &[u8]) -> (Vec<crate::fields::Field>, &[u8]) {
    let end = memchr::memmem::find(wire, b"\r\n\r\n").unwrap();
    let head = std::str::from_utf8(&wire[..end]).unwrap();
    let mut lines = head.lines();
    let status = lines.next().unwrap().strip_prefix("HTTP/1.1 ").unwrap();
    let mut fields = vec![(b":status".into(), status.as_bytes()[..3].to_vec())];
    for line in lines {
        let (name, value) = line.split_once(": ").unwrap();
        fields.push((
            name.to_ascii_lowercase().into_bytes().into(),
            value.as_bytes().to_vec(),
        ));
    }
    (fields, &wire[end + 4..])
}

fn run_compression(
    cfg: HttpConfig,
    router: crate::Router,
    method: &str,
    accept: &str,
) -> (Vec<crate::fields::Field>, Vec<u8>) {
    let now = Instant::now();
    let mut state = parity_state(now, &cfg);
    let request =
        format!("{method} / HTTP/1.1\r\nHost: example.test\r\nAccept-Encoding: {accept}\r\n\r\n");
    let mut io = ScriptedIo::new(request.as_bytes());
    for _ in 0..64 {
        assert!(tick(&mut state, &mut io, &cfg, &router, false, now).alive);
        if state.output.is_empty() && state.response_body.is_none() && !io.output.is_empty() {
            break;
        }
    }
    let (fields, mut wire) = split_response(&io.output);
    if method == "HEAD" || !fields.contains(&(b"transfer-encoding".into(), b"chunked".to_vec())) {
        return (fields, wire.to_vec());
    }
    assert!(!fields.iter().any(|(k, _)| k.as_ref() == b"content-length"));
    let mut body = Vec::new();
    while wire != b"0\r\n\r\n" {
        let end = memchr::memmem::find(wire, b"\r\n").unwrap();
        let n = usize::from_str_radix(std::str::from_utf8(&wire[..end]).unwrap(), 16).unwrap();
        let (chunk, rest) = wire[end + 2..].split_at(n);
        body.extend_from_slice(chunk);
        wire = rest.strip_prefix(b"\r\n").unwrap();
    }
    (fields, body)
}

#[test]
fn complete_four_kib_body_streams_if_only_the_separate_buffers_fit() {
    let cfg = HttpConfig {
        max_buffer_bytes: 4096,
        ..Default::default()
    };
    let now = Instant::now();
    let mut state = State::new(now);
    let source = AsyncSource {
        trailers: None,
        buffered_bytes: 64,
        timeout: None,
        hint: Some(crate::Http1BodyHint::Complete),
    };
    let response = StreamResponse::new(200, vec![], Some(4096), io::repeat(b'a').take(4096));
    let mut logs = vec![];
    state.finish_response(
        parsed_get("id"),
        Ok(response.into()),
        Some(source),
        &cfg,
        &mut logs,
        cfg.max_buffer_bytes,
    );
    assert_eq!(logs[0].status, 200);
    assert_eq!(state.retained_bytes(), cfg.max_buffer_bytes);
    let mut client = ScriptedIo::new(b"");
    assert!(
        tick(
            &mut state,
            &mut client,
            &cfg,
            &TestHandler::new(),
            false,
            now
        )
        .alive
    );
    let wire = text(&client);
    let (_, body) = wire.split_once("\r\n\r\n").unwrap();
    assert_eq!(body, "a".repeat(4096));
}

#[cfg(any(windows, target_os = "linux"))]
#[test]
fn large_upload_respects_framing_receive_credit_turn_limit_and_pipeline() {
    #[derive(Clone)]
    struct Upload {
        batches: Arc<std::sync::Mutex<Vec<usize>>>,
        allow_large: bool,
        paused: bool,
        capacity: usize,
    }
    impl Handler for Upload {
        fn begin_body(&self, _: &HttpContext) -> Result<BodyMode, u16> {
            Ok(BodyMode::Exchange(Box::new(self.clone())))
        }
        fn handle(&self, ctx: &HttpContext) -> Response {
            assert_eq!(ctx.path(), "/next");
            Response {
                status: 200,
                headers: vec![],
                body: b"done".as_slice().into(),
            }
        }
    }
    impl Exchange for Upload {
        fn large_http1_uploads(&self) -> bool {
            self.allow_large
        }
        fn chunk(&mut self, bytes: &[u8]) -> Result<(), u16> {
            assert!(bytes.iter().all(|b| *b == b'x'));
            self.batches.lock().unwrap().push(bytes.len());
            // A drained relay reuses its largest batch allocation.
            self.capacity = self.capacity.max(bytes.len());
            Ok(())
        }
        fn poll(
            &mut self,
            _: &ExchangeContext,
            _: &Waker,
            complete: bool,
        ) -> Result<ExchangePoll, u16> {
            if complete {
                return Ok(ExchangePoll::Ready {
                    response: StreamResponse::new(200, vec![], Some(0), io::empty()),
                    buffered_bytes: 0,
                });
            }
            if !self.paused && !self.batches.lock().unwrap().is_empty() {
                self.paused = true;
                return Ok(ExchangePoll::Wait(None));
            }
            Ok(ExchangePoll::Receive)
        }
        fn buffered_bytes(&self) -> usize {
            self.capacity
        }
    }
    for (large, budget, chunked) in [
        (true, 131072, false),
        (false, 131072, false),
        (true, 131072, true),
        (true, 12288, false),
        #[cfg(windows)]
        (true, 32768, false),
    ] {
        let app = Upload {
            batches: Arc::default(),
            allow_large: large,
            paused: false,
            capacity: 0,
        };
        let cfg = HttpConfig {
            max_buffer_bytes: budget,
            ..Default::default()
        };
        let now = Instant::now();
        let mut state = State::new(now);
        state.exchanges = Some(Arc::new(ExchangeContext::new(
            Connector::new(),
            TimerService::new(),
            &cfg,
        )));
        state.waker = Some(Waker::noop().clone());
        let admission = Admission::new(budget);
        state.lease = admission.acquire("127.0.0.1:1234".parse().unwrap(), &cfg);
        let mut client = ScriptedIo::new(if chunked {
            b"POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n10000\r\n"
        } else {
            b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 65536\r\n\r\n"
        });
        client.input.extend(std::iter::repeat_n(b'x', 65536));
        if chunked {
            client.input.extend(b"\r\n0\r\n\r\n");
        }
        client.input.extend(request("/next"));
        let mut logs = Vec::new();
        for turn in 0..8 {
            let start = client.read_bytes;
            let result = tick(&mut state, &mut client, &cfg, &app, false, now);
            assert!(result.alive && client.read_bytes - start <= IO_BUDGET);
            if turn == 0 {
                assert!(state.waiting);
                assert_eq!(client.read_bytes, READ_CHUNK);
            }
            assert!(state.retained_bytes() <= budget);
            logs.extend(result.logs);
            if logs.len() == 2 {
                break;
            }
        }
        assert_eq!(logs.len(), 2);
        assert!(logs.iter().all(|log| log.status == 200));
        assert!(text(&client).ends_with("done"));
        let batches = app.batches.lock().unwrap();
        assert_eq!(batches.iter().sum::<usize>(), 65536);
        let max = *batches.iter().max().unwrap();
        if !large || chunked || (cfg!(windows) && budget <= 2 * READ_CHUNK) {
            assert!(max <= READ_CHUNK);
        } else if cfg!(windows) && budget == IO_BUDGET {
            // With one batch already retained, expansion leaves at least
            // one ordinary receive block free for the next read.
            assert!(max > READ_CHUNK);
            assert!(max + batches[0] + READ_CHUNK <= budget);
        } else if budget < SOCKET_CHUNK {
            assert!(max < budget);
        } else {
            assert_eq!(max, SOCKET_CHUNK);
        }
    }
}

#[cfg(any(windows, target_os = "linux"))]
#[test]
fn fixed_exchange_consumes_one_batch_without_retaining_another_copy() {
    struct App(Arc<AtomicUsize>);
    impl Handler for App {
        fn begin_body(&self, _: &HttpContext) -> Result<BodyMode, u16> {
            Ok(BodyMode::Exchange(Box::new(Self(self.0.clone()))))
        }
        fn handle(&self, ctx: &HttpContext) -> Response {
            assert_eq!(ctx.path(), "/next");
            Response {
                status: 200,
                headers: vec![],
                body: b"next".as_slice().into(),
            }
        }
    }
    impl Exchange for App {
        fn chunk(&mut self, bytes: &[u8]) -> Result<(), u16> {
            if bytes.first() == Some(&b'!') {
                return Err(413);
            }
            assert!(bytes.iter().all(|b| *b == b'x'));
            self.0.fetch_add(bytes.len(), Ordering::Relaxed);
            Ok(())
        }
        fn poll(
            &mut self,
            _: &ExchangeContext,
            _: &Waker,
            complete: bool,
        ) -> Result<ExchangePoll, u16> {
            if !complete {
                return Ok(ExchangePoll::Receive);
            }
            assert_eq!(self.0.load(Ordering::Relaxed), 6146);
            Ok(ExchangePoll::Ready {
                response: StreamResponse::new(200, vec![], Some(0), io::empty()),
                buffered_bytes: 0,
            })
        }
        fn buffered_bytes(&self) -> usize {
            self.0.load(Ordering::Relaxed)
        }
    }

    for (together, reject) in [(true, false), (false, false), (false, true)] {
        let cfg = HttpConfig {
            max_buffer_bytes: 16384,
            ..Default::default()
        };
        let now = Instant::now();
        let mut state = State::new(now);
        state.exchanges = Some(Arc::new(ExchangeContext::new(
            Connector::new(),
            TimerService::new(),
            &cfg,
        )));
        state.waker = Some(Waker::noop().clone());
        let admission = Admission::new(cfg.max_buffer_bytes);
        state.lease = admission.acquire("127.0.0.1:1234".parse().unwrap(), &cfg);
        let handler = App(Arc::default());
        let mut client =
            ScriptedIo::new(b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 6146\r\n\r\n");
        if !together {
            assert!(tick(&mut state, &mut client, &cfg, &handler, false, now).alive);
        }
        client.input.extend([b'x'; 6144]);
        assert!(tick(&mut state, &mut client, &cfg, &handler, false, now).alive);
        assert_eq!(state.parser.body_bytes(state.input.len()), 6144);
        assert!(state.input.capacity() < 1024);
        assert!(admission.buffer_hint().free_bytes() > 8192);
        client.input.extend(if reject { b"!!" } else { b"xx" });
        client.input.extend(request("/next"));
        let done = tick(&mut state, &mut client, &cfg, &handler, false, now);
        if reject {
            assert!(!done.alive);
            assert_eq!(done.logs.len(), 1);
            assert_eq!(done.logs[0].status, 413);
        } else {
            assert_eq!(done.logs.len(), 2);
            assert!(text(&client).ends_with("next"));
        }
    }
}

#[test]
fn fixed_discard_skips_later_receive_blocks_without_eating_pipeline() {
    struct Ignore;
    impl Handler for Ignore {
        fn begin_body(&self, _: &HttpContext) -> Result<BodyMode, u16> {
            Ok(BodyMode::Discard)
        }
        fn handle(&self, ctx: &HttpContext) -> Response {
            assert!(ctx.body.is_empty());
            Response {
                status: 200,
                headers: vec![],
                body: Arc::from(ctx.path().as_bytes()),
            }
        }
    }
    for trailing in [false, true] {
        let cfg = HttpConfig::default();
        let now = Instant::now();
        let mut state = State::new(now);
        let mut client =
            ScriptedIo::new(b"POST /one HTTP/1.1\r\nHost: x\r\nContent-Length: 65536\r\n\r\n");
        assert!(tick(&mut state, &mut client, &cfg, &Ignore, false, now).alive);
        let cap = state.input.capacity();
        client.input.extend(vec![1; 65536 - 17]);
        while !client.input.is_empty() {
            assert!(tick(&mut state, &mut client, &cfg, &Ignore, false, now).alive);
            assert_eq!(state.input.capacity(), cap);
            assert!(client.output.is_empty());
        }
        assert_eq!(state.parser.body_bytes(state.input.len()), 65536 - 17);
        client.input.extend(vec![2; 17]);
        if trailing {
            client.input.extend(request("/two"));
        }
        let ticked = tick(&mut state, &mut client, &cfg, &Ignore, false, now);
        assert_eq!(ticked.logs.len(), if trailing { 2 } else { 1 });
        assert!(text(&client).ends_with(if trailing { "/two" } else { "/one" }));
    }
}

#[test]
fn pipeline_advances_in_place_across_turns_then_compacts_a_fragment() {
    let cfg = HttpConfig::default();
    let handler = TestHandler::new();
    let now = Instant::now();
    let mut state = State::new(now);
    let mut batch: Vec<u8> = (0..12).flat_map(|i| request(&format!("/{i}"))).collect();
    let last = request("/fragment");
    batch.extend(&last[..7]);
    let mut client = ScriptedIo::new(&batch);
    for step in 1..=3 {
        let turn = tick(&mut state, &mut client, &cfg, &handler, false, now);
        assert!(turn.alive);
        assert_eq!(handler.count(), step * REQUEST_BUDGET);
        assert!(state.input_start > 0);
        assert_eq!(state.input, batch);
    }
    assert!(tick(&mut state, &mut client, &cfg, &handler, false, now).alive);
    assert_eq!(state.input_start, 0);
    assert_eq!(state.input, &last[..7]);
    client.input.extend(&last[7..]);
    assert!(tick(&mut state, &mut client, &cfg, &handler, false, now).alive);
    assert_eq!(handler.count(), 13);
    assert!(text(&client).ends_with("/fragment"));
}

#[test]
fn shared_large_response_retains_original_slice_until_final_write() {
    let data: Arc<[u8]> = (0..65536)
        .map(|n| (n % 251) as u8)
        .collect::<Vec<u8>>()
        .into();
    let now = Instant::now();
    let cfg = HttpConfig::default();
    let mut state = State::new(now);
    let response = Response {
        status: 200,
        headers: vec![],
        body: data.clone(),
    };
    state.finish_response(
        parsed_get("id"),
        Ok(response.into()),
        None,
        &cfg,
        &mut vec![],
        cfg.max_buffer_bytes,
    );
    let head = state.output.len();
    assert!(head < 1024);
    let mut client = ScriptedIo::new(b"");
    let handler = TestHandler::new();
    client.write_quantum = 317;
    while !state.output.is_empty() {
        assert_eq!(
            state.payload.as_ref().unwrap().bytes().as_ptr(),
            data.as_ptr()
        );
        assert_eq!(state.retained_bytes(), state.output.capacity() + data.len());
        assert!(tick(&mut state, &mut client, &cfg, &handler, false, now).alive);
    }
    assert_eq!(Arc::strong_count(&data), 1);
    assert!(client.output[head..] == *data);
}

#[test]
fn pending_exchange_releases_upload_and_keeps_only_requested_log_data() {
    struct PendingReply;
    impl Handler for PendingReply {
        fn respond(&self, ctx: &HttpContext) -> Reply {
            assert_eq!(ctx.body.len(), 4096);
            assert_eq!(ctx.header("x-pad").unwrap().len(), 1024);
            Reply::Pending(Box::new(Self))
        }
    }
    impl Exchange for PendingReply {
        fn chunk(&mut self, _: &[u8]) -> Result<(), u16> {
            unreachable!()
        }
        fn buffered_bytes(&self) -> usize {
            0
        }
        fn poll(&mut self, _: &ExchangeContext, _: &Waker, _: bool) -> Result<ExchangePoll, u16> {
            Ok(ExchangePoll::Wait(None))
        }
    }
    for (access_log, query, want) in [
        (true, true, "/path?q=abc"),
        (true, false, "/path"),
        (false, true, ""),
    ] {
        let cfg = HttpConfig {
            access_log,
            access_log_include_query: query,
            ..Default::default()
        };
        let now = Instant::now();
        let mut state = State::new(now);
        state.exchanges = Some(Arc::new(ExchangeContext::new(
            Connector::new(),
            TimerService::new(),
            &cfg,
        )));
        state.waker = Some(Waker::noop().clone());
        let input = format!(
            "POST /path?q=abc HTTP/1.1\r\nHost: x\r\nX-Pad: {}\r\nContent-Length: 4096\r\n\r\n{}",
            "a".repeat(1024),
            "b".repeat(4096)
        );
        let mut client = ScriptedIo::new(input.as_bytes());
        assert!(tick(&mut state, &mut client, &cfg, &PendingReply, false, now).alive);
        let ctx = &state.pending.as_ref().unwrap().ctx;
        assert_eq!(ctx.body.capacity(), 0);
        assert_eq!(ctx.uri, want);
        assert_eq!(ctx.method, "POST");
        assert_eq!(ctx.host(), access_log.then_some("x"));
        assert_eq!(ctx.headers.len(), usize::from(access_log));
        assert!(state.request_storage() < 256);
    }
}

#[test]
fn parked_exchange_checks_memory_once_per_boundary() {
    use std::sync::atomic::AtomicUsize;
    struct PendingReply(Arc<AtomicUsize>);
    impl Handler for PendingReply {
        fn respond(&self, _: &HttpContext) -> Reply {
            Reply::Pending(Box::new(Self(self.0.clone())))
        }
    }
    impl Exchange for PendingReply {
        fn chunk(&mut self, _: &[u8]) -> Result<(), u16> {
            unreachable!()
        }
        fn buffered_bytes(&self) -> usize {
            self.0.fetch_add(1, Ordering::Relaxed);
            0
        }
        fn poll(&mut self, _: &ExchangeContext, _: &Waker, _: bool) -> Result<ExchangePoll, u16> {
            Ok(ExchangePoll::Wait(None))
        }
    }
    let cfg = HttpConfig::default();
    let now = Instant::now();
    let mut state = State::new(now);
    state.exchanges = Some(Arc::new(ExchangeContext::new(
        Connector::new(),
        TimerService::new(),
        &cfg,
    )));
    state.waker = Some(Waker::noop().clone());
    let mut client = ScriptedIo::new(&request("/pending"));
    let handler = PendingReply(Arc::default());
    for _ in 0..2 {
        assert!(tick(&mut state, &mut client, &cfg, &handler, false, now).alive);
        assert!(state.waiting);
        // Check the limit before/after polling, plus at most one final charge.
        assert!(handler.0.swap(0, Ordering::Relaxed) <= 3);
    }
}

#[test]
fn completed_unlogged_request_recycles_only_empty_exact_size_strings() {
    type Snapshot = (usize, usize, String, String);
    struct Inspect(std::sync::Mutex<Vec<Snapshot>>);
    impl Handler for Inspect {
        fn handle(&self, ctx: &HttpContext) -> Response {
            self.0.lock().unwrap().push((
                ctx.method.as_ptr() as usize,
                ctx.request_id.as_ptr() as usize,
                ctx.method.clone(),
                ctx.request_id.clone(),
            ));
            Response {
                status: 200,
                headers: vec![],
                body: Default::default(),
            }
        }
    }
    let handler = Inspect(Default::default());
    let cfg = HttpConfig {
        access_log: false,
        ..HttpConfig::default()
    };
    let now = Instant::now();
    let mut state = State::new(now);
    let mut io=ScriptedIo::new(b"GET /one HTTP/1.1\r\nHost: x\r\n\r\nPUT /two HTTP/1.1\r\nHost: x\r\nContent-Length: 0\r\n\r\n");
    assert!(
        state
            .tick(
                &mut io,
                &cfg,
                &handler,
                false,
                &mut crate::request_id::for_turn(2),
                now
            )
            .alive
    );
    let seen = handler.0.lock().unwrap();
    assert_eq!(seen.len(), 2);
    assert_eq!(seen[0].0, seen[1].0);
    assert_eq!(seen[0].1, seen[1].1);
    assert_eq!(seen[0].2, "GET");
    assert_eq!(seen[1].2, "PUT");
    assert_ne!(seen[0].3, seen[1].3);
}

#[test]
fn proxy_duplex_streams_both_directions_and_keeps_trailers_separate() {
    // Both directions fit a small lease when the response reserves only
    // part of the available credit for its next output block.
    let cfg = HttpConfig {
        max_buffer_bytes: 4096,
        ..Default::default()
    };
    let origin = TcpListener::bind("127.0.0.1:0").unwrap();
    origin.set_nonblocking(true).unwrap();
    let proxy =
        crate::ReverseProxyHandler::from_authority(&origin.local_addr().unwrap().to_string())
            .unwrap();
    let worker = Arc::new(ExchangeContext::new(
        Connector::new(),
        TimerService::new(),
        &cfg,
    ));
    let mut state = State::new(Instant::now());
    state.exchanges = Some(worker.clone());
    state.waker = Some(Waker::noop().clone());
    let mut client = ScriptedIo::new(b"POST /chat HTTP/1.1\r\nHost: chat\r\nTransfer-Encoding: chunked\r\nTrailer: Checksum\r\nTE: trailers\r\nConnection: TE\r\n\r\n1\r\na\r\n");
    let deadline = Instant::now() + Duration::from_secs(3);
    let mut logs = vec![];
    let mut drive = |client: &mut ScriptedIo| {
        assert!(Instant::now() < deadline, "stalled with {:?}", text(client));
        worker.connector.dispatch_network_events().unwrap();
        let result = tick(&mut state, client, &cfg, &proxy, false, Instant::now());
        logs.extend(result.logs);
        std::thread::yield_now();
        result.alive
    };
    let mut peer = loop {
        assert!(drive(&mut client));
        if let Ok((peer, _)) = origin.accept() {
            break peer;
        }
    };
    peer.set_nonblocking(true).unwrap();
    let mut upstream = Vec::new();
    let mut recv = |peer: &mut TcpStream| {
        let mut buf = [0; 1024];
        match peer.read(&mut buf) {
            Ok(0) => panic!("upstream closed early"),
            Ok(n) => upstream.extend_from_slice(&buf[..n]),
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
            Err(e) => panic!("{e}"),
        }
        String::from_utf8_lossy(&upstream).to_ascii_lowercase()
    };
    while !recv(&mut peer).ends_with("\r\n\r\n1\r\na\r\n") {
        assert!(drive(&mut client));
    }
    peer.write_all(
        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nTrailer: X-End, Foo, X-Request-Id, Set-Cookie\r\nConnection: Foo\r\n\r\n1\r\nx\r\n",
    )
    .unwrap();
    while !text(&client).ends_with("\r\n\r\n1\r\nx\r\n") {
        assert!(drive(&mut client));
    }
    let head = text(&client).to_ascii_lowercase();
    assert!(head.contains("\r\ntrailer: x-end\r\n"), "{head}");
    // A single chunk can exceed the entire lease. The parser and writer
    // need to share the available space for each partial delivery.
    client.input.extend(b"4000\r\n");
    client.input.extend(std::iter::repeat_n(b'z', 16384));
    client.input.extend(b"\r\n");
    while recv(&mut peer).bytes().filter(|&b| b == b'z').count() < 16384 {
        assert!(drive(&mut client));
    }
    client.read_quantum = 2;
    client.input.extend(b"1\r\nb\r\n0\r\nChecksum: 42\r\n\r\n");
    assert!(drive(&mut client));
    assert!(
        client.input.is_empty(),
        "final response headers stopped the upload"
    );
    while !recv(&mut peer).ends_with("1\r\nb\r\n0\r\nchecksum: 42\r\n\r\n") {
        assert!(drive(&mut client));
    }
    peer.write_all(b"1\r\ny\r\n0\r\nX-End: one\r\nX-End: two\r\n\r\n")
        .unwrap();
    while !text(&client)
        .to_ascii_lowercase()
        .ends_with("1\r\ny\r\n0\r\nx-end: one\r\nx-end: two\r\n\r\n")
    {
        if !drive(&mut client) {
            break;
        }
    }
    assert!(
        text(&client)
            .to_ascii_lowercase()
            .ends_with("1\r\ny\r\n0\r\nx-end: one\r\nx-end: two\r\n\r\n")
    );
    assert_eq!(logs.len(), 1);
    crate::access::assert_upstream_time(&logs[0]);
    assert_eq!(logs[0].status, 200);
}

#[test]
fn duplex_response_progress_cannot_extend_the_final_upload_deadline() {
    enum Duplex {
        Pending,
        Reply,
        Writer,
    }
    impl Handler for Duplex {
        fn begin_body(&self, _: &HttpContext) -> Result<BodyMode, u16> {
            Ok(BodyMode::Exchange(Box::new(Self::Pending)))
        }
    }
    impl Exchange for Duplex {
        fn chunk(&mut self, _: &[u8]) -> Result<(), u16> {
            Ok(())
        }
        fn buffered_bytes(&self) -> usize {
            0
        }
        fn uses_proxy_timeouts(&self) -> bool {
            true
        }
        fn proxy_response_timeout_ms(&self) -> Option<u64> {
            Some(30)
        }
        fn poll(
            &mut self,
            _: &ExchangeContext,
            _: &Waker,
            complete: bool,
        ) -> Result<ExchangePoll, u16> {
            Ok(match self {
                Self::Pending => {
                    *self = Self::Reply;
                    ExchangePoll::Wait(None)
                }
                Self::Reply => ExchangePoll::Ready {
                    response: StreamResponse::new(200, vec![], Some(256 * 1024), io::repeat(b'x')),
                    buffered_bytes: 0,
                },
                Self::Writer if !complete => ExchangePoll::Receive,
                Self::Writer => ExchangePoll::Wait(None),
            })
        }
        fn take_upload(&mut self) -> Option<Box<dyn Exchange>> {
            Some(Box::new(Self::Writer))
        }
    }

    let cfg = HttpConfig {
        proxy_response_timeout_ms: Some(500),
        ..Default::default()
    };
    let now = Instant::now();
    for complete_before_reply in [false, true] {
        let mut state = parity_state(now, &cfg);
        let mut client =
            ScriptedIo::new(b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 2\r\n\r\na");
        if complete_before_reply {
            client.input.push_back(b'b');
        }
        let at = |ms| now + Duration::from_millis(ms);
        let drive = |state: &mut State, client: &mut ScriptedIo, ms| {
            tick(state, client, &cfg, &Duplex::Pending, false, at(ms))
        };
        assert!(drive(&mut state, &mut client, 0).alive);
        let reply = drive(&mut state, &mut client, 10);
        assert!(reply.alive && reply.logs[0].status == 200);
        let end = if complete_before_reply {
            30
        } else {
            client.input.push_back(b'b');
            assert!(drive(&mut state, &mut client, 20).alive);
            50
        };
        let written = client.output.len();
        assert!(drive(&mut state, &mut client, end - 1).alive);
        assert!(client.output.len() > written);
        assert_eq!(state.deadline(&cfg), Some(at(end)));
        let expired = drive(&mut state, &mut client, end);
        assert!(!expired.alive && expired.logs.is_empty());
        assert_eq!(text(&client).matches("HTTP/1.1").count(), 1);
    }
}

#[test]
fn over_budget_duplex_reply_releases_upload_before_error_drains() {
    struct App(bool);
    impl Handler for App {
        fn begin_body(&self, _: &HttpContext) -> Result<BodyMode, u16> {
            Ok(BodyMode::Exchange(Box::new(Self(false))))
        }
    }
    impl Exchange for App {
        fn chunk(&mut self, _: &[u8]) -> Result<(), u16> {
            Ok(())
        }
        fn buffered_bytes(&self) -> usize {
            if self.0 { 4096 } else { 0 }
        }
        fn poll(&mut self, _: &ExchangeContext, _: &Waker, _: bool) -> Result<ExchangePoll, u16> {
            assert!(!self.0, "cancelled writer was polled");
            Ok(ExchangePoll::Ready {
                response: StreamResponse::new(200, vec![], None, io::empty()),
                buffered_bytes: 0,
            })
        }
        fn take_upload(&mut self) -> Option<Box<dyn Exchange>> {
            Some(Box::new(Self(true)))
        }
    }

    let cfg = HttpConfig {
        max_buffer_bytes: 4096,
        ..Default::default()
    };
    let now = Instant::now();
    let mut state = State::new(now);
    state.exchanges = Some(Arc::new(ExchangeContext::new(
        Connector::new(),
        TimerService::new(),
        &cfg,
    )));
    state.waker = Some(Waker::noop().clone());
    let mut client = ScriptedIo::new(b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 3\r\n\r\na");
    client.write_allowance = 0;
    let result = tick(&mut state, &mut client, &cfg, &App(false), false, now);
    assert!(result.alive);
    assert_eq!(result.logs[0].status, 503);
    assert!(state.parser.exchange().is_none());
    assert!(state.retained_bytes() <= cfg.max_buffer_bytes);
    assert!(state.body_started.is_none() && state.request_started.is_none());
}

#[test]
fn fragmented_response_trailers_reuse_the_sent_block_within_a_tight_lease() {
    check_response_trailer_budget(4096, 16, TrailerTiming::DuringRead);
}

#[test]
fn empty_response_with_ready_trailers_fits_a_tight_lease() {
    check_response_trailer_budget(4096, 16, TrailerTiming::Ready);
}

#[test]
fn large_response_trailers_fit_without_geometric_wire_growth() {
    check_response_trailer_budget(12000, 4700, TrailerTiming::AtEof);
}

#[test]
fn trailers_published_with_payload_preserve_blocked_wire_bytes() {
    check_response_trailer_budget(4096, 16, TrailerTiming::WithData);
}

#[derive(Clone, Copy, PartialEq)]
enum TrailerTiming {
    Ready,
    DuringRead,
    WithData,
    AtEof,
}

fn check_response_trailer_budget(limit: usize, len: usize, timing: TrailerTiming) {
    struct Reader(Option<crate::ResponseTrailers>, usize, TrailerTiming);
    impl Read for Reader {
        fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
            if let Some(slot) = self.0.take() {
                for name in ["x-first", "x-last"] {
                    slot.push(crate::Header {
                        name: name.into(),
                        value: "a".repeat(self.1),
                    });
                }
                match self.2 {
                    TrailerTiming::DuringRead => return Err(io::ErrorKind::WouldBlock.into()),
                    TrailerTiming::WithData => {
                        out[..2].copy_from_slice(b"ok");
                        return Ok(2);
                    }
                    _ => {}
                }
            }
            Ok(0)
        }
    }

    let now = Instant::now();
    let cfg = HttpConfig {
        max_buffer_bytes: limit,
        ..Default::default()
    };
    let mut state = State::new(now);
    let admission = Admission::new(limit);
    state.lease = admission.acquire("192.0.2.1:90".parse().unwrap(), &cfg);
    let slot = crate::ResponseTrailers::default();
    let source = AsyncSource {
        trailers: Some(slot.clone()),
        buffered_bytes: 0,
        timeout: None,
        hint: None,
    };
    let mut body = Reader(Some(slot), len, timing);
    if timing == TrailerTiming::Ready {
        // A zero-length upstream stream may finish its trailing HEADERS
        // before the HTTP/1 driver sees the head.
        assert_eq!(body.read(&mut [0]).unwrap(), 0);
    }
    state.finish_response(
        parsed_get("id"),
        Ok(StreamResponse::new(200, vec![], None, body).into()),
        Some(source),
        &cfg,
        &mut vec![],
        limit,
    );
    let mut client = ScriptedIo::new(b"");
    if timing == TrailerTiming::WithData {
        // A compressed reader can publish trailers along with its last
        // payload bytes. Block the client immediately after the head.
        client.write_allowance = state.output.len();
    }
    let app = TestHandler::new();
    assert!(tick(&mut state, &mut client, &cfg, &app, false, now).alive);
    if matches!(timing, TrailerTiming::DuringRead | TrailerTiming::WithData) {
        assert!(state.retained_bytes() <= limit);
        assert!(text(&client).ends_with("\r\n\r\n"));
        client.write_allowance = usize::MAX;
        assert!(tick(&mut state, &mut client, &cfg, &app, false, now).alive);
    }
    let value = "a".repeat(len);
    let payload = if timing == TrailerTiming::WithData {
        "2\r\nok\r\n"
    } else {
        ""
    };
    assert!(text(&client).ends_with(&format!(
        "\r\n\r\n{payload}0\r\nx-first: {value}\r\nx-last: {value}\r\n\r\n"
    )));
}
