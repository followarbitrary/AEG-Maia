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
        let origin = TcpListener::bind("127.0.0.1:0").unwrap();
        origin.set_nonblocking(true).unwrap();
        let config: HttpConfig = toml::from_str(&format!(
            r#"
            proxy_pool_max_idle = 0
            [upstreams.api]
            backends = [{{address = "{}"}}]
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
