//! Bind the shipped listener and exercise the published manual through its router.
use super::*;

fn example_router() -> crate::Router {
    let root = std::env::var_os("AEG_MAIA_TEST_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../.."));
    let config = aeg_maia::config::Config::load(root.join("examples/maia.toml")).unwrap();
    let mut http = crate::HttpConfig::parse(config.modules.get("http")).unwrap();
    // The example runs from the repository root. Never change the test process's cwd.
    for route in http.listeners[0].routes.as_mut().unwrap() {
        if let Some(dir) = &mut route.static_root {
            *dir = root.join(&*dir);
        }
    }
    let router = crate::Router::new(&http).unwrap();
    // The unbound module's empty route table still returns 404.
    assert_eq!(router.handle(&request("GET", "/")).status, 404);
    let key = http.listener_groups().next().unwrap().routing.key();
    router.for_listener(key.as_deref()).unwrap()
}

#[test]
fn example_serves_the_manual_with_file_validators_and_typed_assets() {
    let router = example_router();
    let worker = Worker::new();
    let html = "text/html; charset=utf-8";
    for (path, mime) in [
        ("/", html),
        ("/docs/", html),
        ("/docs/index.html", html),
        ("/docs/config/maia/", html),
        ("/docs/config/http/", html),
        ("/docs/config/https/", html),
        ("/docs/config/stream/", html),
        ("/docs/config/acme/", html),
        ("/docs/core/new-module/", html),
        ("/docs/core/module-api/", html),
        ("/docs/core/worker-api/", html),
        ("/docs/core/status-api/", html),
        ("/docs/core/ipc-api/", html),
        ("/docs/core/network-api/", html),
        ("/docs/core/quic-api/", html),
        ("/docs/core/shared-api/", html),
        ("/docs/core/shared-api/index.html", html),
        ("/docs/core/shared-containers/", html),
        ("/docs/core/shared-slab/", html),
        ("/docs/http/", html),
        ("/docs/http/websocket/", html),
        ("/docs/http/handler/", html),
        ("/docs/http/rust-api/", html),
        ("/docs/http/pipeline/", html),
        ("/docs/tls/renewal/", html),
        ("/docs/stream/capacity/", html),
        ("/docs/dev/tests/", html),
        ("/docs/ops/", html),
        ("/docs/reports/", html),
        ("/docs/_static/maia.svg", "image/svg+xml"),
        ("/docs/_static/site.css?v=1", "text/css; charset=utf-8"),
        ("/docs/_static/settings.css?v=1", "text/css; charset=utf-8"),
        (
            "/docs/_static/site.js?v=1",
            "text/javascript; charset=utf-8",
        ),
    ] {
        let (mut response, _) = worker.serve(&router, &request("GET", path));
        assert_eq!(response.status, 200, "{path}");
        assert_eq!(field(&response, "Content-Type"), Some(mime), "{path}");
        let body = worker.body(&mut response);
        assert!(!body.is_empty(), "{path}");
        assert_eq!(response.length, Some(body.len() as u64));
        if path == "/" {
            let page = std::str::from_utf8(&body).unwrap();
            assert!(page.contains("AEG Maia") && page.contains("文档"));
        }

        let tag = field(&response, "ETag").unwrap();
        let (mut head, _) = worker.serve(&router, &request("HEAD", path));
        assert_eq!((head.status, head.length), (200, response.length));
        assert_eq!(field(&head, "ETag"), Some(tag));
        assert!(worker.body(&mut head).is_empty());
        let mut conditional = request("GET", path);
        conditional.request.headers.push(Header {
            name: "If-None-Match".into(),
            value: tag.into(),
        });
        let (mut fresh, _) = worker.serve(&router, &conditional);
        assert_eq!(fresh.status, 304, "{path}");
        assert!(worker.body(&mut fresh).is_empty());
    }
}

#[test]
fn example_keeps_demo_routes_and_path_misses_separate_from_the_manual() {
    let router = example_router();
    for (path, expected) in [
        ("/health", "ok\n"),
        ("/json", r#"{"service":"maia","ok":true}"#),
        ("/users/1", "matched users\n"),
        ("/assets/logo.svg", "matched assets\n"),
        ("/items/42", "matched a numeric item\n"),
    ] {
        let response = router.handle(&request("GET", path));
        assert_eq!(response.status, 200, "{path}");
        assert_eq!(response.body.as_ref(), expected.as_bytes(), "{path}");
    }
    for path in ["/", "/docs/"] {
        assert_eq!(router.handle(&request("POST", path)).status, 405);
    }
    for path in ["/missing", "/index.html", "/docs-other/", "/items/abc"] {
        assert_eq!(router.handle(&request("GET", path)).status, 404);
    }
    let worker = Worker::new();
    let (missing, _) = worker.serve(&router, &request("GET", "/docs/_static/missing.css"));
    assert_eq!(missing.status, 404);
}
