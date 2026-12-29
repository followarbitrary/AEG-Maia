use super::*;

fn site(names: &[&str], body: &str) -> crate::config::SiteConfig {
    crate::config::SiteConfig {
        server_names: names.iter().map(|name| (*name).into()).collect(),
        routes: vec![route(MatchType::Exact, "/", "GET", body)],
        ..Default::default()
    }
}

#[test]
fn sites_match_canonical_authorities_before_method_and_path_lookup() {
    let mut cfg = HttpConfig {
        routes: vec![route(MatchType::Prefix, "/", "GET", "default")],
        sites: vec![
            site(&["A.test.", "alias.test", "[2001:db8::1]"], "main"),
            site(&["a.test:8443"], "port"),
        ],
        ..Default::default()
    };
    cfg.sites[1]
        .routes
        .push(route(MatchType::Regex, "/item/[0-9]+", "POST", "created"));
    let router = Router::new(&cfg).unwrap();
    for (host, body) in [
        ("a.test:8443", "port"),
        ("A.TEST.:8444", "main"),
        ("ALIAS.test", "main"),
        ("[2001:0db8:0::1]:8443", "main"),
        ("other.test", "default"),
    ] {
        let reply = router.handle(&request("GET", "/", Some(host)));
        assert_eq!(reply.body.as_ref(), body.as_bytes(), "{host}");
    }
    for (host, status, allow) in [
        ("a.test", 404, "GET, HEAD, OPTIONS"),
        ("a.test:8443", 405, "GET, HEAD, OPTIONS, POST"),
        ("other.test", 200, "GET, HEAD, OPTIONS"),
    ] {
        let reply = router.handle(&request("GET", "/item/42", Some(host)));
        assert_eq!(reply.status, status, "{host}");
        let reply = router.handle(&request("OPTIONS", "*", Some(host)));
        assert_eq!(reply.headers[0].value, allow, "{host}");
    }
}

#[test]
fn named_sites_reject_unknown_hosts_unless_given_a_default() {
    let mut cfg = HttpConfig {
        sites: vec![site(&["a.test"], "a")],
        ..Default::default()
    };
    let unknown = request("GET", "/", Some("other.test"));
    let mut no_host = request("GET", "/", None);
    no_host.request.version = Version::Http10;
    let router = Router::new(&cfg).unwrap();
    for ctx in [&unknown, &no_host] {
        assert_eq!(router.handle(ctx).status, 421);
    }
    cfg.sites.push(site(&["*"], "wildcard"));
    let router = Router::new(&cfg).unwrap();
    for ctx in [&unknown, &no_host] {
        assert_eq!(router.handle(ctx).body.as_ref(), b"wildcard");
    }
    assert_eq!(
        router
            .handle(&request("GET", "/", Some("a.test")))
            .body
            .as_ref(),
        b"a"
    );
    cfg.allowed_hosts = vec!["a.test".into()];
    let router = Router::new(&cfg).unwrap();
    assert_eq!(router.handle(&unknown).status, 403);
    assert_eq!(router.handle(&request("GET", "/", Some("a/b"))).status, 400);
}

#[test]
fn site_names_and_fallback_must_be_unambiguous() {
    for names in [
        vec![],
        vec!["*.test"],
        vec!["a.test:0"],
        vec!["a.test", "A.test."],
        vec!["[::1]:80", "[0::1]:080"],
        vec!["*", "*"],
    ] {
        let cfg = HttpConfig {
            sites: vec![site(&names, "")],
            ..Default::default()
        };
        assert!(cfg.validate().is_err(), "{names:?}");
    }
    let mut cfg = config(&["*"]);
    cfg.sites = vec![site(&["*"], "")];
    assert!(cfg.validate().is_err());
    cfg.sites = vec![site(&["a.test"], ""), site(&["A.TEST."], "")];
    assert!(cfg.validate().is_err());
}

#[test]
fn tls_site_identity_is_checked_before_upload_and_for_each_request() {
    let cfg = HttpConfig {
        sites: vec![
            site(&["a.test", "alias.test"], "main"),
            site(&["b.test", "a.test:8443"], "other"),
            site(&["*"], "default"),
        ],
        ..Default::default()
    };
    let mut phased = cfg.clone();
    phased.phase_modules =
        vec![toml::from_str("name='rewrite'\noptions={from='/entry',to='/'}").unwrap()];
    let mut worker = crate::ExchangeContext::new(
        aeg_maia::net::Connector::new(),
        aeg_maia::timer::TimerService::new(),
        &phased,
    );
    worker.phases = crate::phase::PhaseEngine::compile(&phased, &[]).unwrap();
    let tls = Arc::new(aeg_maia::net::TlsHandshakeInfo {
        client_cert_sha256: None,
        server_name: Some("A.test".into()),
        negotiated_alpn: None,
        protocol_version: None,
        cipher_suite: None,
        resumed: false,
        client_hello: None,
    });
    for custom in [None, Some(Fallback::reply(200, None))] {
        let (handler, _) = worker_handler(&cfg, custom, &TlsContextManager::default()).unwrap();
        for version in [Version::Http11, Version::Http2, Version::Http3] {
            for (host, accepted) in [
                ("b.test", false),
                ("alias.test", true),
                ("unknown.test", false),
                ("b.test:8443", true),
                ("alias.test:8443", false),
            ] {
                for (config, path, exchanges) in
                    [(&cfg, "/", None), (&phased, "/entry", Some(&worker))]
                {
                    let mut ctx = request("GET", path, Some(host));
                    ctx.request.version = version;
                    let result =
                        ctx.admit(config, None, Some(tls.clone()), &handler, true, exchanges);
                    assert_eq!(result, if accepted { Ok(()) } else { Err(421) }, "{host}");
                    // A mismatched site must fail before the rewrite handler can run.
                    assert_eq!(ctx.path(), if accepted { "/" } else { path });
                    let status = match handler.respond(&ctx) {
                        Reply::Buffered(response) => response.status,
                        Reply::Stream(response) => response.status,
                        Reply::Pending(_) => panic!("unexpected asynchronous response"),
                    };
                    assert_eq!(status, if accepted { 200 } else { 421 }, "{host}");
                }
            }
        }
    }
}

#[test]
fn shared_handler_starts_once_with_independent_site_cache_budgets() {
    use std::sync::atomic::{AtomicU8, Ordering};

    struct Counter(AtomicU8);
    impl Handler for Counter {
        fn handle(&self, _: &HttpContext) -> Response {
            Response {
                body: Arc::from([self.0.fetch_add(1, Ordering::Relaxed)]),
                ..Response::empty(200)
            }
        }
    }

    let mut cfg = HttpConfig {
        sites: vec![site(&["a.test"], "a"), site(&["b.test"], "b")],
        ..Default::default()
    };
    for site in &mut cfg.sites {
        site.routes[0].cache = Some(crate::CacheConfig {
            max_entries: 1,
            ..Default::default()
        });
    }
    let shared = Arc::new(Counter(AtomicU8::new(0)));
    let mut calls = Vec::new();
    let router = Router::with_handler_factory(&cfg, |route| {
        calls.push(route.body.clone());
        Ok(shared.clone())
    })
    .unwrap();
    assert_eq!(calls, ["a", "b"]);
    assert_eq!(router.worker.as_ref().unwrap().startup.len(), 1);
    for _ in 0..2 {
        for (host, count) in [("a.test", 0), ("b.test", 1)] {
            let Reply::Buffered(reply) = router.respond(&request("GET", "/", Some(host))) else {
                panic!("expected buffered response");
            };
            assert_eq!(reply.body.as_ref(), &[count], "{host}");
        }
    }
}

#[test]
fn listener_sites_scope_names_ports_fallbacks_and_sni_before_rewrites() {
    let cfg: HttpConfig = toml::from_str(
        r#"
        listen = ["127.0.0.1:8000"]
        phase_modules = [{ name = "rewrite", options = {from = "/start", to = "/"} }]
        routes = [{body = "legacy"}]
        [[sites]]
        server_names = ["alias.test"]
        routes = [{body = "inherited"}]
        [[listeners]]
        address = "127.0.0.1:8001"
        routes = [{body = "fallback"}]
        [[listeners.sites]]
        server_names = ["same.test", "alias.test"]
        routes = [{body = "a"}]
        [[listeners]]
        address = "127.0.0.1:8002"
        [[listeners.sites]]
        server_names = ["same.test:8002"]
        routes = [{body = "b"}]
        [[listeners]]
        address = "127.0.0.1:8003"
        [[listeners.sites]]
        server_names = ["same.test", "alias.test"]
        routes = [{body = "c"}]
        "#,
    )
    .unwrap();
    let router = Router::new(&cfg).unwrap();
    let mut worker = crate::ExchangeContext::new(
        aeg_maia::net::Connector::new(),
        aeg_maia::timer::TimerService::new(),
        &cfg,
    );
    worker.phases = crate::phase::PhaseEngine::compile(&cfg, &[]).unwrap();
    let admission = crate::admission::Admission::new(cfg.max_buffer_bytes);
    for (group, host, expected) in [
        (0, "same.test:8002", "legacy"),
        (0, "alias.test", "inherited"),
        (1, "alias.test", "a"),
        (1, "same.test:8002", "a"),
        (1, "other.test", "fallback"),
        (2, "same.test:8002", "b"),
        (2, "same.test", ""),
        (2, "alias.test", ""),
        (3, "same.test", "c"),
        (3, "other.test", ""),
    ] {
        let mut lease = admission
            .acquire("127.0.0.1:9000".parse().unwrap(), &cfg)
            .unwrap();
        let router = router
            .for_listener(
                cfg.listener_groups()
                    .nth(group)
                    .unwrap()
                    .routing
                    .key()
                    .as_deref(),
            )
            .unwrap();
        let mut ctx = request("GET", "/start", Some(host));
        ctx.admit(&cfg, Some(&mut lease), None, &router, false, Some(&worker))
            .unwrap();
        let Reply::Buffered(reply) = ctx.finish_http1(&router, BodyMode::Buffer, &mut None) else {
            panic!("unexpected stream")
        };
        assert_eq!(
            reply.status,
            if expected.is_empty() { 421 } else { 200 },
            "{group} {host}"
        );
        assert_eq!(reply.body.as_ref(), expected.as_bytes(), "{group} {host}");
    }

    let guarded = VirtualHostMatcher::with_custom(&cfg, Fallback::reply(200, None)).unwrap();
    let mut ctx = request("GET", "/", Some("alias.test"));
    ctx.pending_tls = Some(Arc::new(aeg_maia::net::TlsHandshakeInfo {
        server_name: Some("same.test".into()),
        client_cert_sha256: None,
        negotiated_alpn: None,
        protocol_version: None,
        cipher_suite: None,
        resumed: false,
        client_hello: None,
    }));
    for (group, expected) in [(0, Err(421)), (1, Ok(())), (2, Err(421)), (3, Ok(()))] {
        let listener = cfg.listener_groups().nth(group).unwrap();
        let router = router
            .for_listener(listener.routing.key().as_deref())
            .unwrap();
        let guarded = guarded
            .for_listener(listener.routing.key().as_deref())
            .unwrap();
        assert_eq!(router.check_target(&ctx), expected);
        assert_eq!(guarded.check_target(&ctx), expected);
    }
}

#[test]
fn factory_router_uses_the_same_virtual_hosts_as_its_listener() {
    let cfg: HttpConfig = toml::from_str(
        r#"
        listen = ["127.0.0.1:8000"]
        routes = [{path="/",body="public"}, {path="/only-public",body="public"}]
        [[listeners]]
        address = "127.0.0.1:8001"
        [[listeners.sites]]
        server_names = ["example.test"]
        routes = [{path="/",body="private"}]
        "#,
    )
    .unwrap();
    let mut handlers = cfg.route_handlers();
    let custom = Router::with_handler_factory(&cfg, |route| handlers.build(route)).unwrap();
    let (matcher, _) =
        worker_handler(&cfg, Some(Arc::new(custom)), &TlsContextManager::default()).unwrap();
    for (listener, (expected, status)) in cfg
        .listener_groups()
        .zip([("public", 200), ("private", 404)])
    {
        let matcher = matcher
            .for_listener(listener.routing.key().as_deref())
            .unwrap();
        let get = |path| matcher.handle(&request("GET", path, Some("example.test")));
        assert_eq!(get("/").body.as_ref(), expected.as_bytes());
        assert_eq!(get("/only-public").status, status);
    }

    // A router from an unrelated factory must not silently serve its
    // module default in place of the independent listener.
    let other = Router::new(&HttpConfig::default()).unwrap();
    assert!(VirtualHostMatcher::with_custom(&cfg, Arc::new(other)).is_err());
}

#[test]
fn wrapped_factory_router_does_not_fall_back_to_inherited_routes() {
    struct Wrapper(Router);
    impl Handler for Wrapper {
        fn handle(&self, ctx: &HttpContext) -> Response {
            self.0.handle(ctx)
        }
    }
    let config: HttpConfig = toml::from_str(
        r#"
        listen = ["127.0.0.1:8000"]
        routes = [{ path = "/public", body = "public" }]
        [[listeners]]
        address = "127.0.0.1:8001"
        routes = [{ path = "/local", body = "local" }]
        [[listeners]]
        address = "127.0.0.1:8002"
        routes = []
        "#,
    )
    .unwrap();
    let inner = Arc::new(Wrapper(Router::new(&config).unwrap()));
    let factory = VirtualHostMatcher::with_custom(&config, inner).unwrap();
    for (listener, statuses) in config
        .listener_groups()
        .zip([[200, 404], [404, 200], [404, 404]])
    {
        let handler = factory
            .for_listener(listener.routing.key().as_deref())
            .unwrap();
        for (path, status) in ["/public", "/local"].into_iter().zip(statuses) {
            let ctx = request("GET", path, Some("same.test"));
            assert_eq!(handler.handle(&ctx).status, status, "{path}");
        }
    }
}

#[test]
fn inherited_inline_and_empty_listener_tables_never_mix() {
    let cfg: HttpConfig = toml::from_str(
        r#"
        listen = [
            "127.0.0.1:8080",
            {address="127.0.0.1:8081", routes=[{body="local"}]},
            {address="127.0.0.1:8082", sites=[{server_names=["a.test"], routes=[{body="site"}]}]},
            {address="127.0.0.1:8083", routes=[]},
            {address="127.0.0.1:8084", sites=[]},
        ]
        routes = [{body="legacy"}]
        [[sites]]
        server_names=["a.test"]
        routes=[{body="legacy-site"}]
        [[listeners]]
        address="127.0.0.1:8085"
        [[listeners]]
        address="127.0.0.1:8086"
        routes=[{body="default"}, {path="/default-only", body="default-only"}]
        [[listeners.sites]]
        server_names=["a.test"]
        routes=[{body="isolated"}]
        "#,
    )
    .unwrap();
    let compiled = Router::new(&cfg).unwrap();
    let expected = [
        ("legacy-site", 200, "legacy"),
        ("local", 200, "local"),
        ("site", 421, ""),
        ("", 404, ""),
        ("", 404, ""),
        ("legacy-site", 200, "legacy"),
        ("isolated", 200, "default"),
    ];
    assert_eq!(cfg.listener_groups().count(), expected.len());
    for (listener, (a, status, other)) in cfg.listener_groups().zip(expected) {
        let router = compiled
            .for_listener(listener.routing.key().as_deref())
            .unwrap();
        let get = |host, path| router.handle(&request("GET", path, Some(host)));
        assert_eq!(get("a.test", "/").body.as_ref(), a.as_bytes());
        let response = get("other.test", "/");
        assert_eq!(response.status, status);
        assert_eq!(response.body.as_ref(), other.as_bytes());
        assert_eq!(get("a.test", "/default-only").status, 404);
    }
}

#[test]
fn invalid_listener_routes_and_removed_site_references_are_rejected() {
    for (entries, error) in [
        ("sites=['old-name']", "invalid type"),
        (
            "[[listeners.sites]]\nname='old-name'\nserver_names=['a.test']",
            "unknown field",
        ),
        (
            "sites=[{server_names=['a.test']},{server_names=['A.TEST.']}]",
            "duplicate authority",
        ),
        (
            "sites=[{server_names=['*']},{server_names=['*']}]",
            "duplicate authority",
        ),
        (
            "routes=[{}]\nsites=[{server_names=['*']}]",
            "wildcard conflicts",
        ),
        ("routes=[{},{}]", "duplicate"),
        (
            "sites=[{server_names=['a.test'],routes=[{},{}]}]",
            "duplicate",
        ),
        ("routes=[{proxy_upstream='missing'}]", "unknown group"),
    ] {
        let value = format!("[[listeners]]\naddress='127.0.0.1:8000'\n{entries}")
            .parse()
            .unwrap();
        let message = HttpConfig::parse(Some(&value)).unwrap_err();
        assert!(message.contains(error), "{entries}: {message}");
    }
    let named = "[[sites]]\nname='removed'\nserver_names=['a.test']"
        .parse()
        .unwrap();
    assert!(
        HttpConfig::parse(Some(&named))
            .unwrap_err()
            .contains("unknown field")
    );
}

#[test]
fn response_header_validation_tracks_only_reachable_protocols() {
    let config = r#"
        [[listeners]]
        address = "127.0.0.1:8080"
        versions = ["v1"]
        [[listeners.sites]]
        server_names = ["a.test"]
        routes = [{headers = {X = " leading space"}}]
        [[listeners]]
        address = "127.0.0.1:8081"
        versions = ["v2"]
        [[listeners.sites]]
        server_names = ["a.test"]
    "#;
    HttpConfig::parse(Some(&config.parse().unwrap())).unwrap();
    let shared = config.replace("v1", "v2");
    let error = HttpConfig::parse(Some(&shared.parse().unwrap())).unwrap_err();
    assert!(error.contains("HTTP/2 response header"), "{error}");
}

#[test]
fn listener_caches_and_methods_only_belong_to_their_own_virtual_host() {
    let cfg: HttpConfig = toml::from_str(
        r#"
        [[listeners]]
        address = "127.0.0.1:9101"
        [[listeners.routes]]
        path = "/file"
        method = "POST"
        body = "write"
        [[listeners.sites]]
        server_names = ["app.test"]
        [[listeners.sites.routes]]
        path = "/file"
        body = "one"
        cache = {}
        [[listeners]]
        address = "127.0.0.1:9102"
        [[listeners.routes]]
        path = "/file"
        body = "two"
        cache = {}
        "#,
    )
    .unwrap();
    let compiled = Router::new(&cfg).unwrap();
    let worker = crate::ExchangeContext::new(
        aeg_maia::net::Connector::new(),
        aeg_maia::timer::TimerService::new(),
        &cfg,
    );
    compiled.on_worker_start(&worker).unwrap();
    for (listener, expected) in cfg.listener_groups().zip(["one", "two"]) {
        let router = compiled
            .for_listener(listener.routing.key().as_deref())
            .unwrap();
        for hit in [false, true] {
            let response = router.handle(&request("GET", "/file", Some("app.test")));
            assert_eq!(response.body.as_ref(), expected.as_bytes());
            assert_eq!(
                response
                    .headers
                    .iter()
                    .any(|h| h.name.eq_ignore_ascii_case("age")),
                hit
            );
        }
        let method = router.handle(&request("POST", "/file", Some("app.test")));
        assert_eq!(method.status, 405);
        assert_eq!(method.headers[0].value, "GET, HEAD");
    }
}

#[test]
fn listener_limits_count_definitions_once_across_the_whole_module() {
    let mut cfg: HttpConfig = toml::from_str(
        r#"
        listen = ["127.0.0.1:9100", "127.0.0.1:9101"]
        routes = [{body="inherited"}]
        [[listeners]]
        address = "127.0.0.1:9102"
        [[listeners]]
        address = "127.0.0.1:9103"
        [[listeners.sites]]
        server_names = ["app.test"]
        routes = [{body="custom"}]
        "#,
    )
    .unwrap();
    assert_eq!(cfg.all_routes().count(), 2);
    cfg.listeners[1].routes = Some(vec![RouteConfig::default(); 1023]);
    assert!(cfg.validate().unwrap_err().contains("1024 entries"));
    cfg.listeners[1].routes = None;
    cfg.sites = (0..256)
        .map(|n| site(&[&format!("s{n}.test")], "ok"))
        .collect();
    assert!(cfg.validate().unwrap_err().contains("256 entries"));
}
