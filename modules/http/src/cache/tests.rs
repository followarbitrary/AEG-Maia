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

fn request(method: &str, uri: &str, headers: &str) -> HttpContext {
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
