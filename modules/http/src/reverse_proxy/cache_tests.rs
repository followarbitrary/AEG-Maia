//! Exercise configured routes through a real upstream socket on one worker.

use super::tests::test_request;
use crate::{
    ExchangeContext, ExchangePoll, Handler, HttpConfig, HttpContext, Reply, Router, StreamResponse,
};
use aeg_maia::{net::Connector, timer::TimerService};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::task::Waker;
use std::time::{Duration, Instant};

struct Proxy {
    router: Router,
    worker: ExchangeContext,
    origin: TcpListener,
    accept_encoding: Option<&'static str>,
}

impl Proxy {
    fn new() -> Self {
        Self::with_get_options("")
    }

    fn with_get_options(options: &str) -> Self {
        Self::configured("", options)
    }

    fn configured(upstream: &str, options: &str) -> Self {
        let origin = TcpListener::bind("127.0.0.1:0").unwrap();
        origin.set_nonblocking(true).unwrap();
        let config: HttpConfig = toml::from_str(&format!(
            r#"
            proxy_pool_max_idle = 0
            [upstreams.api]
            backends = [{{address = "{}"}}]
            {upstream}
            [[routes]]
            proxy_upstream = "api"
            cache = {{ttl_secs = 60}}
            {options}
            [[routes]]
            method = "POST"
            proxy_upstream = "api"
            "#,
            origin.local_addr().unwrap()
        ))
        .unwrap();
        let router = Router::new(&config).unwrap();
        let worker = ExchangeContext::new(Connector::new(), TimerService::new(), &config);
        router.on_worker_start(&worker).unwrap();
        Self {
            router,
            worker,
            origin,
            accept_encoding: None,
        }
    }

    fn request(&self, method: &str) -> Reply {
        let mut req = test_request();
        req.method = method.into();
        if let Some(coding) = self.accept_encoding {
            req.headers.push(crate::Header {
                name: "Accept-Encoding".into(),
                value: coding.into(),
            });
        }
        self.router
            .respond(&HttpContext::new(req, "cache-test".into()))
    }

    fn forward(&self, method: &str, wire: &str) -> (StreamResponse, Vec<u8>) {
        let Reply::Pending(mut exchange) = self.request(method) else {
            panic!("expected {method} to reach the upstream");
        };
        let deadline = Instant::now() + Duration::from_secs(3);
        while !matches!(
            exchange.poll(&self.worker, Waker::noop(), true).unwrap(),
            ExchangePoll::Wait(None)
        ) {
            assert!(Instant::now() < deadline);
            std::thread::yield_now();
        }
        // Wait(None) can race the listener's readiness notification on macOS.
        let mut peer = loop {
            match self.origin.accept() {
                Ok((peer, _)) => break peer,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    assert!(Instant::now() < deadline);
                    std::thread::yield_now();
                }
                Err(e) => panic!("{e}"),
            }
        };
        peer.set_nonblocking(false).unwrap();
        peer.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
        let mut lines = BufReader::new(&peer).lines();
        assert_eq!(
            lines.next().unwrap().unwrap(),
            format!("{method} / HTTP/1.1")
        );
        while !lines.next().unwrap().unwrap().is_empty() {}
        let date = crate::types::current_http_date();
        let reply = format!(
            "HTTP/1.1 200 OK\r\nDate: {date}\r\nCache-Control: public, max-age=60\r\nAge: 4\r\n{wire}"
        );
        peer.write_all(reply.as_bytes()).unwrap();
        drop(peer);

        loop {
            assert!(Instant::now() < deadline);
            #[cfg(any(target_os = "linux", target_os = "macos", windows))]
            let (poll, prefix) = {
                let mut prefix = None;
                let poll = exchange.poll_plain_http1(
                    &self.worker,
                    Waker::noop(),
                    &mut None,
                    &mut None,
                    &mut prefix,
                );
                (poll, prefix.unwrap_or_default())
            };
            #[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
            let (poll, prefix) = (exchange.poll(&self.worker, Waker::noop(), true), Vec::new());
            if let ExchangePoll::Ready { response, .. } = poll.unwrap() {
                assert_eq!(response.status, 200);
                return (response, prefix);
            }
            std::thread::yield_now();
        }
    }

    fn hit(&self, method: &str, expected: &[u8]) {
        let Reply::Stream(response) = self.request(method) else {
            panic!("expected cached {method}");
        };
        assert_eq!(response.status, 200);
        // HEAD keeps the representation length. The wire encoder omits the body.
        assert_eq!(response.length, Some(expected.len() as u64));
        let mut ages = response
            .headers
            .iter()
            .filter(|h| h.name.eq_ignore_ascii_case("age"));
        assert!(ages.next().unwrap().value.parse::<u64>().unwrap() >= 4);
        assert!(ages.next().is_none());
        assert_eq!(collect((response, Vec::new())).unwrap(), expected);
    }
}

fn collect((mut response, mut body): (StreamResponse, Vec<u8>)) -> io::Result<Vec<u8>> {
    let deadline = Instant::now() + Duration::from_secs(3);
    // Like the transport, stop exactly at Content-Length without an EOF probe.
    while response.length != Some(body.len() as u64) {
        assert!(Instant::now() < deadline);
        let mut buf = [0; 1024];
        match response.reader.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => body.extend_from_slice(&buf[..n]),
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                ) =>
            {
                std::thread::yield_now();
            }
            Err(e) => return Err(e),
        }
    }
    Ok(body)
}

#[test]
fn route_injected_credentials_and_cache_directives_prevent_proxy_cache_fills() {
    for rule in [
        "proxy_set_headers = { Authorization = 'Bearer service' }",
        "proxy_add_headers = { cookie = 'tenant=a' }",
        "proxy_set_headers = { Cache-Control = 'no-store' }",
        "proxy_set_headers = { Range = 'bytes=1-' }",
        "proxy_add_headers = { If-None-Match = '*' }",
    ] {
        let proxy = Proxy::with_get_options(rule);
        let wire = "Content-Length: 3\r\n\r\nabc";
        assert_eq!(collect(proxy.forward("GET", wire)).unwrap(), b"abc");
        assert!(matches!(proxy.request("GET"), Reply::Pending(_)), "{rule}");
    }
}

#[test]
fn cached_get_and_head_include_the_entire_http1_prefetch_and_reader_tail() {
    for size in [6144, 12288] {
        let proxy = Proxy::new();
        let body = "abcdef".repeat(size / 6);
        let wire = format!("Content-Length: {size}\r\n\r\n{body}");
        assert_eq!(
            collect(proxy.forward("GET", &wire)).unwrap(),
            body.as_bytes()
        );
        proxy.hit("GET", body.as_bytes());
        proxy.hit("HEAD", body.as_bytes());
    }
}

#[test]
fn caches_decoded_chunks_until_a_successful_write_on_another_route() {
    let proxy = Proxy::new();
    let wire = "Transfer-Encoding: chunked\r\n\r\n2\r\nab\r\n1\r\nc\r\n0\r\n\r\n";
    assert_eq!(collect(proxy.forward("GET", wire)).unwrap(), b"abc");
    proxy.hit("GET", b"abc");
    drop(proxy.forward("POST", "Content-Length: 0\r\n\r\n"));
    assert!(matches!(proxy.request("GET"), Reply::Pending(_)));
}

#[test]
fn h2_proxy_cache_waits_for_end_stream_and_skips_trailers_or_bad_lengths() {
    let mut proxy = Proxy::with_get_options("proxy_http_version = 'v2'");
    // Exhaust spare records. The private response lease must cover DATA
    // that arrives after the reader's single buffer charge at handoff.
    let hint = crate::admission::Admission::new(1024 * 1024).buffer_hint();
    let _busy: Vec<_> = std::iter::from_fn(|| hint.upstream_buffers()).collect();
    proxy.worker.upstream_buffers = Some(hint);
    for (body, trailers) in [
        ("ab", false),
        ("abcd", false),
        ("abc", true),
        ("abc", false),
    ] {
        let Reply::Pending(mut exchange) = proxy.request("GET") else {
            panic!("incomplete or trailed response reached the cache");
        };
        let deadline = Instant::now() + Duration::from_secs(3);
        let poll = |exchange: &mut dyn crate::Exchange| {
            assert!(Instant::now() < deadline);
            exchange.poll(&proxy.worker, Waker::noop(), true).unwrap()
        };
        let mut peer = loop {
            poll(&mut *exchange);
            if let Ok((socket, _)) = proxy.origin.accept() {
                break socket;
            }
        };
        peer.set_nonblocking(false).unwrap();
        peer.set_nodelay(true).unwrap();
        peer.write_all(&[0, 0, 0, 4, 0, 0, 0, 0, 0]).unwrap();
        while !matches!(poll(&mut *exchange), ExchangePoll::Wait(None)) {}
        // Indexed :status 200, literal content-length 3 and age 4.
        peer.write_all(&[
            0, 0, 9, 1, 4, 0, 0, 0, 1, 0x88, 0x0f, 13, 1, b'3', 0x0f, 6, 1, b'4',
        ])
        .unwrap();
        peer.write_all(&[0, 0, body.len() as u8, 0, 0, 0, 0, 0, 1])
            .unwrap();
        peer.write_all(body.as_bytes()).unwrap();
        let mut response = loop {
            if let ExchangePoll::Ready {
                response,
                buffered_bytes,
            } = poll(&mut *exchange)
            {
                assert!(buffered_bytes >= 65535);
                break response;
            }
        };
        assert_eq!(response.length, Some(3));
        let mut received = Vec::new();
        let mut buf = [0; 3];
        loop {
            match response.reader.read(&mut buf) {
                Ok(n) => {
                    assert_ne!(n, 0);
                    received.extend_from_slice(&buf[..n]);
                    assert!(received.len() < 3);
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(e) if body.len() > 3 && e.kind() == io::ErrorKind::InvalidData => break,
                other => panic!("{other:?}"),
            }
        }
        if trailers {
            // A trailing HEADERS with a literal x: y, no prior announcement.
            peer.write_all(&[0, 0, 5, 1, 5, 0, 0, 0, 1, 0, 1, b'x', 1, b'y'])
                .unwrap();
        } else {
            peer.write_all(&[0, 0, 0, 0, 1, 0, 0, 0, 1]).unwrap();
        }
        let result = collect((response, received));
        if body.len() == 3 {
            assert_eq!(result.unwrap(), b"abc");
        } else {
            assert!(result.is_err());
        }
    }
    proxy.hit("GET", b"abc");
}

#[test]
fn cancelled_and_truncated_responses_never_become_hits() {
    let proxy = Proxy::new();
    drop(proxy.forward("GET", "Content-Length: 4\r\n\r\nab"));
    for wire in [
        "Content-Length: 4\r\n\r\nab",
        "Transfer-Encoding: chunked\r\n\r\n2\r\nab\r\n",
    ] {
        let err = collect(proxy.forward("GET", wire)).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::UnexpectedEof);
    }
    assert!(matches!(proxy.request("GET"), Reply::Pending(_)));
}

#[test]
fn sticky_blocks_shared_replay_of_a_public_response_without_losing_origin_fields() {
    let proxy = Proxy::configured("balance = 'sticky'", "");
    let wire = "Cache-Control: no-transform\r\nSet-Cookie: app=1\r\nContent-Length: 4\r\n\r\ndata";
    let fresh = proxy.forward("GET", wire);
    let controls: Vec<_> = fresh
        .0
        .headers
        .iter()
        .filter(|h| h.name.eq_ignore_ascii_case("cache-control"))
        .flat_map(|h| h.value.split(',').map(str::trim))
        .collect();
    assert!(controls.contains(&"no-store"));
    assert!(controls.contains(&"no-transform"));
    let cookies: Vec<_> = fresh
        .0
        .headers
        .iter()
        .filter(|h| h.name.eq_ignore_ascii_case("set-cookie"))
        .map(|h| h.value.as_str())
        .collect();
    assert_eq!(cookies.len(), 2);
    assert_eq!(cookies[0], "app=1");
    assert!(cookies[1].starts_with("MAIA_ROUTE="));
    assert_eq!(collect(fresh).unwrap(), b"data");
}

#[test]
fn sticky_reserves_space_for_response_header_rules() {
    let (max_fields, _) = crate::config::response_limits(false);
    let proxy = Proxy::configured(
        "balance = 'sticky'",
        "response_add_headers = { X-Edge = 'v' }",
    );
    // The fixture supplies Date, Cache-Control and Age. The binding requires
    // a pair of fields and the outgoing rule requires one more.
    for (count, issued) in [(max_fields - 6, true), (max_fields - 5, false)] {
        let extra = "X-Field: v\r\n".repeat(count);
        let wire = format!("{extra}Content-Length: 4\r\n\r\ndata");
        let fresh = proxy.forward("GET", &wire);
        let headers = &fresh.0.headers;
        assert_eq!(
            headers
                .iter()
                .any(|h| h.name.eq_ignore_ascii_case("set-cookie")),
            issued
        );
        assert_eq!(
            headers.iter().any(|h| h.value == "private, no-store"),
            issued
        );
        assert_eq!(collect(fresh).unwrap(), b"data");
    }
}

#[test]
fn sticky_reserves_compression_headers_per_route_and_skips_cache_fills() {
    let mut proxy = Proxy::configured(
        "balance = 'sticky'",
        "compression = { gzip = true, min_length = 1 }",
    );
    // The fixture supplies Date, Cache-Control and Age. Leave just enough
    // room for compression on GET and use the same upstream for plain POST.
    let (fields, _) = crate::config::response_limits(true);
    let extra = "X-Field: v\r\n".repeat(fields - 3);
    let wire = format!("{extra}Content-Length: 4\r\n\r\ndata");
    let has_cookie = |r: &StreamResponse| {
        r.headers
            .iter()
            .any(|h| h.name.eq_ignore_ascii_case("set-cookie"))
    };
    proxy.accept_encoding = Some("gzip, identity;q=0");
    let compressed = proxy.forward("GET", &wire);
    assert!(!has_cookie(&compressed.0));
    assert_eq!(
        crate::parity::decode("gzip", &collect(compressed).unwrap()),
        b"data"
    );
    assert!(matches!(proxy.request("GET"), Reply::Pending(_)));

    proxy.accept_encoding = None;
    let plain = proxy.forward("POST", &wire);
    assert!(has_cookie(&plain.0));
    assert_eq!(collect(plain).unwrap(), b"data");
}

#[test]
fn compressed_proxy_caches_only_complete_encoded_variants() {
    let mut proxy =
        Proxy::with_get_options("compression = { gzip = true, brotli = true, min_length = 1 }");
    let original = "plain upstream response\n".repeat(1024);
    let full = format!("Content-Length: {}\r\n\r\n{original}", original.len());
    let check = |response: &StreamResponse, coding: Option<&str>| {
        let field = |name| {
            response
                .headers
                .iter()
                .find(|h| h.name.eq_ignore_ascii_case(name))
                .map(|h| h.value.as_str())
        };
        assert_eq!(field("Content-Encoding"), coding);
        assert_eq!(field("Vary"), Some("Accept-Encoding"));
    };

    for (coding, truncated) in [
        ("gzip", "Content-Length: 4\r\n\r\nab"),
        ("br", "Transfer-Encoding: chunked\r\n\r\n2\r\nab\r\n"),
    ] {
        proxy.accept_encoding = Some(coding);
        let partial = proxy.forward("GET", truncated);
        check(&partial.0, Some(coding));
        assert_eq!(
            collect(partial).unwrap_err().kind(),
            io::ErrorKind::UnexpectedEof
        );
    }

    let mut variants = Vec::new();
    for coding in [Some("gzip"), Some("br"), None] {
        proxy.accept_encoding = coding;
        // A previous truncated fill or another coding must not satisfy this miss.
        let fresh = proxy.forward("GET", &full);
        check(&fresh.0, coding);
        let bytes = collect(fresh).unwrap();
        if let Some(coding) = coding {
            assert_eq!(crate::parity::decode(coding, &bytes), original.as_bytes());
        } else {
            assert_eq!(bytes, original.as_bytes());
        }
        variants.push((coding, bytes));
    }
    for (coding, bytes) in variants {
        proxy.accept_encoding = coding;
        let Reply::Stream(hit) = proxy.request("GET") else {
            panic!("missing cached variant {coding:?}");
        };
        check(&hit, coding);
        assert_eq!(hit.length, Some(bytes.len() as u64));
        assert_eq!(collect((hit, Vec::new())).unwrap(), bytes);
    }
}

#[test]
fn a_get_during_a_duplex_write_cannot_repopulate_the_cache_after_commit() {
    let proxy = Proxy::new();
    let wire = "Content-Length: 3\r\n\r\nold";
    assert_eq!(collect(proxy.forward("GET", wire)).unwrap(), b"old");
    let mut request = test_request();
    request.method = "POST".into();
    request.headers.push(crate::Header {
        name: "Content-Length".into(),
        value: "2".into(),
    });
    let ctx = HttpContext::new(request, "duplex-write".into());
    let crate::BodyMode::Exchange(mut exchange) = proxy.router.begin_body(&ctx).unwrap() else {
        panic!("expected streaming proxy");
    };
    exchange.chunk(b"a").unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    let poll = |exchange: &mut dyn crate::Exchange, complete| {
        assert!(Instant::now() < deadline);
        proxy.worker.connector.dispatch_network_events().unwrap();
        exchange
            .poll(&proxy.worker, Waker::noop(), complete)
            .unwrap()
    };
    while !matches!(poll(&mut *exchange, false), ExchangePoll::Receive) {
        std::thread::yield_now();
    }
    let mut peer = loop {
        if let Ok((socket, _)) = proxy.origin.accept() {
            break socket;
        }
        assert!(Instant::now() < deadline);
        std::thread::yield_now();
    };
    peer.set_nonblocking(false).unwrap();
    peer.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    peer.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\no")
        .unwrap();
    let response = loop {
        if let ExchangePoll::Ready { response, .. } = poll(&mut *exchange, false) {
            break response;
        }
    };
    let mut upload = exchange.take_upload().unwrap();
    drop(exchange);
    // The write has not reached the origin in full. A concurrent GET can
    // still observe the previous value even after the first invalidation.
    assert_eq!(collect(proxy.forward("GET", wire)).unwrap(), b"old");
    upload.chunk(b"b").unwrap();
    while !matches!(poll(&mut *upload, true), ExchangePoll::Receive) {}
    drop(upload);
    let mut input = BufReader::new(&peer);
    let mut line = String::new();
    while !line.ends_with("\r\n\r\n") {
        assert_ne!(input.read_line(&mut line).unwrap(), 0);
    }
    let mut body = [0; 2];
    input.read_exact(&mut body).unwrap();
    assert_eq!(&body, b"ab");
    peer.write_all(b"k").unwrap();
    assert_eq!(collect((response, vec![])).unwrap(), b"ok");
    assert!(
        matches!(proxy.request("GET"), Reply::Pending(_)),
        "stale GET survived the completed write"
    );
}
