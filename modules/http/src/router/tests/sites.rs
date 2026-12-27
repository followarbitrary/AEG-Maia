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
                    let result = ctx.admit(
                        config,
                        None,
                        Some(tls.clone()),
                        handler.as_ref(),
                        true,
                        exchanges,
                    );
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
    assert_eq!(router.startup.len(), 1);
    for _ in 0..2 {
        for (host, count) in [("a.test", 0), ("b.test", 1)] {
            let Reply::Buffered(reply) = router.respond(&request("GET", "/", Some(host))) else {
                panic!("expected buffered response");
            };
            assert_eq!(reply.body.as_ref(), &[count], "{host}");
        }
    }
}
