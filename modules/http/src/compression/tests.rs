use crate::parity::decode;
use crate::v1::parser::{ParseLimits, parse_request};
use crate::{Handler, Header, HttpConfig, HttpContext, Reply, Response, Router};

fn request(fields: &str) -> HttpContext {
    let wire = format!("GET / HTTP/1.1\r\nHost: edge.test\r\n{fields}\r\n");
    let request = parse_request(
        wire.as_bytes(),
        ParseLimits {
            max_header_bytes: 4096,
            max_body_bytes: 0,
        },
    )
    .unwrap()
    .unwrap()
    .request;
    HttpContext::new(request, "compression-test".into())
}

fn header<'a>(fields: &'a [Header], name: &str) -> Option<&'a str> {
    fields
        .iter()
        .find(|h| h.name.eq_ignore_ascii_case(name))
        .map(|h| h.value.as_str())
}

fn route(headers: &str) -> Router {
    let config: HttpConfig = toml::from_str(&format!(
        r#"
        [[routes]]
        compression = {{ gzip = true, brotli = true }}
        cache = {{}}
        body = "{}"
        headers = {{ {headers} }}
    "#,
        "aaaa".repeat(256)
    ))
    .unwrap();
    Router::new(&config).unwrap()
}

fn get(router: &Router, fields: &str) -> Response {
    let Reply::Buffered(response) = router.respond(&request(fields)) else {
        panic!("expected buffered response");
    };
    response
}

#[test]
fn coding_weights_override_wildcard_and_cache_entries_are_separate() {
    let router = route(
        r#"Vary = "Accept-Language", ETag = '"hello"', Digest = "obsolete", Accept-Ranges = "bytes""#,
    );
    for (fields, expected) in [
        ("", None),
        ("Accept-Encoding: gzip, br\r\n", Some("br")),
        (
            "Accept-Encoding: GZIP; Q=0.125\r\nAccept-Encoding: Br;q=0.1\r\n",
            Some("gzip"),
        ),
        ("Accept-Encoding: br;q=0, *\r\n", Some("gzip")),
        ("Accept-Encoding: x-gzip\r\n", Some("gzip")),
        ("Accept-Encoding: *;q=0.3, identity;q=0.4\r\n", None),
        ("Accept-Encoding: gzip;q=0, br;q=0\r\n", None),
        ("Accept-Encoding: gzip;q=0.1234, br;q=1.001\r\n", None),
        (
            "Accept-Encoding: gzip\r\nCache-Control: no-transform\r\n",
            None,
        ),
        ("Accept-Encoding: \r\n", None),
        ("Accept-Encoding: *\r\n", Some("br")),
        ("Accept-Encoding: gzip, br\r\n", Some("br")),
    ] {
        let r = get(&router, fields);
        assert_eq!(r.status, 200);
        let h = |name| header(&r.headers, name);
        assert_eq!(h("content-encoding"), expected, "{fields}");
        assert_eq!(h("vary"), Some("Accept-Language, Accept-Encoding"));
        if let Some(coding) = expected {
            assert_eq!(h("etag"), Some("W/\"hello\""));
            assert_eq!(h("digest"), None);
            assert_eq!(h("accept-ranges"), None);
            assert_eq!(decode(coding, &r.body), vec![b'a'; 1024]);
        } else {
            assert_eq!(h("etag"), Some("\"hello\""));
            assert_eq!(&*r.body, vec![b'a'; 1024]);
        }
    }
}

#[test]
fn refuses_unacceptable_identity_and_preserves_existing_content_codings() {
    for headers in [
        r#"Content-Type = "image/jpeg""#,
        r#"Cache-Control = "public, No-Transform""#,
        r#"Content-Type = "text/event-stream""#,
    ] {
        let router = route(headers);
        assert_eq!(get(&router, "Accept-Encoding: br\r\n").body.len(), 1024);
        let response = get(&router, "Accept-Encoding: identity;q=0, gzip\r\n");
        assert_eq!(response.status, 406);
        assert!(response.body.is_empty());
        assert_eq!(header(&response.headers, "vary"), Some("Accept-Encoding"));
    }
    let router = route(r#"Content-Encoding = "gzip", Vary = "*""#);
    let response = get(&router, "Accept-Encoding: gzip, br\r\n");
    assert_eq!(header(&response.headers, "content-encoding"), Some("gzip"));
    assert_eq!(header(&response.headers, "vary"), Some("*"));
    assert_eq!(response.body.len(), 1024);
}

#[test]
fn varies_without_duplicating_existing_tokens() {
    for vary in ["*", "aCCept-encoding, User-Agent"] {
        let router = route(&format!("vArY = {vary:?}"));
        let r = get(&router, "Accept-Encoding: gzip\r\n");
        assert_eq!(header(&r.headers, "vary"), Some(vary));
        assert_eq!(
            r.headers
                .iter()
                .filter(|h| h.name.eq_ignore_ascii_case("vary"))
                .count(),
            1
        );
        assert_eq!(header(&r.headers, "content-encoding"), Some("gzip"));
    }
    let router = route("");
    assert_eq!(get(&router, "Accept-Encoding: *;q=0\r\n").status, 406);
}

#[test]
fn write_invalidates_get_even_when_the_result_has_no_acceptable_coding() {
    let config: HttpConfig = toml::from_str(
        r#"
        [[routes]]
        body = "cached"
        cache = {}
        [[routes]]
        method = "POST"
        body = "saved"
        compression = { gzip = true }
    "#,
    )
    .unwrap();
    let router = Router::new(&config).unwrap();
    assert!(header(&get(&router, "").headers, "age").is_none());
    assert!(header(&get(&router, "").headers, "age").is_some());
    let mut write = request("Accept-Encoding: *;q=0\r\n");
    write.request.method = "POST".into();
    assert_eq!(router.handle(&write).status, 406);
    assert!(header(&get(&router, "").headers, "age").is_none());
}

#[test]
fn unencoded_304_does_not_restore_identity_validators_on_a_dynamic_variant() {
    let config: HttpConfig = toml::from_str(
        r#"
        [[routes]]
        status = 304
        compression = { gzip = true }
        headers = { ETag = '"original"', Content-Digest = "stale" }
    "#,
    )
    .unwrap();
    let router = Router::new(&config).unwrap();
    let r = get(&router, "Accept-Encoding: gzip\r\n");
    assert_eq!(r.status, 304);
    assert_eq!(header(&r.headers, "etag"), Some("W/\"original\""));
    assert_eq!(header(&r.headers, "content-digest"), None);
    assert_eq!(header(&r.headers, "vary"), Some("Accept-Encoding"));
    assert_eq!(header(&r.headers, "content-encoding"), None);
    assert_eq!(
        header(&get(&router, "").headers, "etag"),
        Some("\"original\"")
    );
}

#[test]
fn leave_room_for_transport_fields_on_large_handler_responses() {
    struct Large;
    impl Handler for Large {
        fn handle(&self, _: &HttpContext) -> Response {
            Response {
                status: 200,
                headers: (0..59)
                    .map(|n| Header {
                        name: format!("X-{n}"),
                        value: "a".into(),
                    })
                    .collect(),
                body: vec![b'a'; 1024].into(),
            }
        }
    }
    let config: HttpConfig = toml::from_str("[[routes]]\ncompression = {gzip=true}").unwrap();
    let router = Router::with_handler_factory(&config, |_| Ok(std::sync::Arc::new(Large))).unwrap();
    let r = get(&router, "Accept-Encoding: gzip\r\n");
    assert_eq!(r.status, 200);
    assert_eq!(r.headers.len(), 59);
    assert_eq!(r.body.len(), 1024);
}

#[test]
fn dynamic_compression_reserves_space_for_response_header_rules() {
    struct Large(Vec<Header>);
    impl Handler for Large {
        fn handle(&self, _: &HttpContext) -> Response {
            Response {
                status: 200,
                headers: self.0.clone(),
                body: vec![b'a'; 1024].into(),
            }
        }
    }
    let config: HttpConfig = toml::from_str(
        "[[routes]]\ncompression = { gzip = true }\nresponse_add_headers = { Y = 'a' }",
    )
    .unwrap();
    let (fields, bytes) = crate::config::response_limits(true);
    // "X: " + CRLF costs five bytes. The additional "Y: a" costs six.
    for (count, len, fits) in [
        (fields - 1, 1, true),
        (fields, 1, false),
        (1, bytes - 11, true),
        (1, bytes - 10, false),
    ] {
        let handler = std::sync::Arc::new(Large(vec![
            Header {
                name: "X".into(),
                value: "v".repeat(len),
            };
            count
        ]));
        let router = Router::with_handler_factory(&config, |_| Ok(handler.clone())).unwrap();
        let r = get(&router, "Accept-Encoding: gzip\r\n");
        assert_eq!(r.status, 200);
        assert_eq!(
            header(&r.headers, "content-encoding"),
            fits.then_some("gzip")
        );
        if !fits {
            assert_eq!(r.body.len(), 1024);
            assert_eq!(
                get(&router, "Accept-Encoding: gzip, identity;q=0\r\n").status,
                406
            );
        }
    }
}

#[test]
fn synchronous_streams_cannot_park_without_a_waker() {
    use std::io::{self, Read};
    struct WouldBlock;
    impl Read for WouldBlock {
        fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
            Err(io::ErrorKind::WouldBlock.into())
        }
    }
    impl Handler for WouldBlock {
        fn respond(&self, _: &HttpContext) -> Reply {
            crate::StreamResponse::new(200, vec![], None, WouldBlock).into()
        }
    }
    let config: HttpConfig = toml::from_str("[[routes]]\ncompression = {gzip=true}").unwrap();
    let router =
        Router::with_handler_factory(&config, |_| Ok(std::sync::Arc::new(WouldBlock))).unwrap();
    let Reply::Pending(mut exchange) = router.respond(&request("Accept-Encoding: gzip\r\n")) else {
        panic!()
    };
    let ctx = crate::ExchangeContext::new(
        aeg_maia::net::Connector::new(),
        aeg_maia::timer::TimerService::new(),
        &config,
    );
    let crate::ExchangePoll::Ready {
        mut response,
        buffered_bytes,
    } = exchange.poll(&ctx, std::task::Waker::noop(), true).unwrap()
    else {
        panic!()
    };
    assert!(buffered_bytes > 0);
    assert_ne!(
        response.reader.read(&mut [0; 8]).unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
}

#[test]
fn immutable_inline_variants_are_shared_without_a_response_cache() {
    use crate::handlers::Multiplexed;
    let config: HttpConfig = toml::from_str(
        r#"
        [[routes]]
        body = "common response"
        compression = { gzip = true, brotli = true, min_length = 1 }
        [[routes]]
        method = "POST"
        body = "common response"
        compression = { gzip = true, brotli = true, min_length = 1 }
    "#,
    )
    .unwrap();
    let router = Router::new(&config).unwrap();
    for method in ["GET", "POST"] {
        for coding in ["br", "gzip", "identity"] {
            let mut ctx = request(&format!("Accept-Encoding: {coding}\r\n"));
            ctx.request.method = method.into();
            let first = router.handle(&ctx);
            ctx.request.version = crate::Version::Http2;
            let Multiplexed::Inline(second) = router.respond_multiplexed(&ctx) else {
                panic!("lost inline body ownership");
            };
            assert!(std::sync::Arc::ptr_eq(&first.body, &second.body));
            if coding != "identity" {
                assert_eq!(decode(coding, &first.body), b"common response");
            }
        }
    }
}

#[test]
fn compression_follows_the_actual_handler_on_customized_file_routes() {
    struct Custom;
    impl Handler for Custom {
        fn handle(&self, _: &HttpContext) -> Response {
            Response {
                status: 200,
                headers: vec![],
                body: vec![b'a'; 1024].into(),
            }
        }
    }
    let config: HttpConfig =
        toml::from_str("[[routes]]\nstatic_root='unused'\ncompression = {gzip=true}").unwrap();
    let router =
        Router::with_handler_factory(&config, |_| Ok(std::sync::Arc::new(Custom))).unwrap();
    let r = get(&router, "Accept-Encoding: gzip\r\n");
    assert_eq!(header(&r.headers, "Content-Encoding"), Some("gzip"));
    assert_eq!(decode("gzip", &r.body), vec![b'a'; 1024]);
}

#[test]
fn grpc_message_coding_is_independent_of_http_content_coding() {
    let router = route(r#"Content-Type = "application/grpc+json""#);
    let r = get(&router, "Accept-Encoding: gzip\r\n");
    assert!(header(&r.headers, "content-encoding").is_none());
    assert_eq!(r.body.len(), 1024);
}

#[test]
fn compressed_proxy_trailers_follow_the_selected_representation() {
    use crate::{Exchange, ExchangeContext, ExchangePoll, ResponseTrailers, StreamResponse};
    use std::task::Waker;
    struct Upstream;
    impl Handler for Upstream {
        fn respond(&self, _: &HttpContext) -> Reply {
            Reply::Pending(Box::new(Upstream))
        }
    }
    impl Exchange for Upstream {
        fn chunk(&mut self, _: &[u8]) -> Result<(), u16> {
            Ok(())
        }
        fn buffered_bytes(&self) -> usize {
            0
        }
        fn take_upload(&mut self) -> Option<Box<dyn Exchange>> {
            Some(Box::new(Upstream))
        }
        fn take_response_trailers(&mut self) -> Option<ResponseTrailers> {
            let slot = ResponseTrailers::default();
            slot.set(
                ["digest", "x-final"]
                    .into_iter()
                    .map(|name| Header {
                        name: name.into(),
                        value: "ok".into(),
                    })
                    .collect(),
            );
            Some(slot)
        }
        fn poll(&mut self, _: &ExchangeContext, _: &Waker, _: bool) -> Result<ExchangePoll, u16> {
            Ok(ExchangePoll::Ready {
                response: StreamResponse::new(200, vec![], None, std::io::Cursor::new(b"body")),
                buffered_bytes: 4,
            })
        }
    }
    let config: HttpConfig = toml::from_str("[[routes]]\ncompression = {gzip=true}").unwrap();
    let router =
        Router::with_handler_factory(&config, |_| Ok(std::sync::Arc::new(Upstream))).unwrap();
    let worker = ExchangeContext::new(
        aeg_maia::net::Connector::new(),
        aeg_maia::timer::TimerService::new(),
        &config,
    );
    for coding in ["identity", "gzip", "*;q=0"] {
        let Reply::Pending(mut pending) =
            router.respond(&request(&format!("Accept-Encoding: {coding}\r\n")))
        else {
            panic!()
        };
        let ExchangePoll::Ready { response, .. } =
            pending.poll(&worker, Waker::noop(), false).unwrap()
        else {
            panic!()
        };
        let trailers = pending.take_response_trailers();
        if coding == "*;q=0" {
            assert_eq!(response.status, 406);
            assert!(trailers.is_none() && pending.take_upload().is_none());
        } else {
            assert!(pending.take_upload().is_some());
            let trailers = trailers.unwrap().take();
            assert_eq!(header(&trailers, "x-final"), Some("ok"));
            assert_eq!(header(&trailers, "digest").is_some(), coding == "identity");
        }
    }
}
