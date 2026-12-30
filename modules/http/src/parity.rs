//! Run the same application and assertions through each protocol's in-memory driver.
//! Only framing and the way worker turns are advanced belong in the adapters.

use crate::{
    AccessLog, BodyMode, BodySink, Exchange, ExchangeContext, ExchangePoll, Handler, Header,
    HttpConfig, HttpContext, Reply, Response, StreamResponse,
};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::task::Waker;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Case {
    InvalidAsyncHeader,
    TooManyRequestIds,
    RejectedHead,
    PausedUpload,
    PausedUploadIdle,
    FinalUploadWait,
    YieldingUpload,
    PendingResponse,
    TimeoutFallback,
    YieldingResponse,
    EmptyUpload,
    BufferedUpload,
    StreamedUpload,
    DiscardedUpload,
}

impl Case {
    pub(crate) fn config(self) -> HttpConfig {
        HttpConfig {
            body_timeout_ms: 20,
            write_timeout_ms: 30,
            idle_timeout_ms: if matches!(self, Self::PausedUploadIdle | Self::YieldingUpload) {
                10
            } else {
                100
            },
            min_read_bytes_per_sec: 0,
            access_log: true,
            ..Default::default()
        }
    }

    pub(crate) fn end_on_headers(self) -> bool {
        !self.has_length() && self != Self::EmptyUpload
    }

    pub(crate) fn has_length(self) -> bool {
        matches!(
            self,
            Self::RejectedHead
                | Self::PausedUpload
                | Self::PausedUploadIdle
                | Self::FinalUploadWait
                | Self::YieldingUpload
                | Self::BufferedUpload
                | Self::StreamedUpload
                | Self::DiscardedUpload
        )
    }
}

#[derive(Clone)]
pub(crate) struct Probe {
    case: Case,
    timeouts: Arc<AtomicUsize>,
    received: bool,
}

impl Probe {
    pub(crate) fn new(case: Case) -> Self {
        Self {
            case,
            timeouts: Arc::default(),
            received: false,
        }
    }

    pub(crate) fn run(
        &self,
        mut tick: impl FnMut(u64, Option<&[u8]>) -> Vec<AccessLog>,
    ) -> AccessLog {
        let expected = match self.case {
            Case::InvalidAsyncHeader => 502,
            Case::TooManyRequestIds => 500,
            Case::RejectedHead | Case::EmptyUpload => 422,
            Case::PausedUpload => 408,
            Case::PendingResponse
            | Case::YieldingResponse
            | Case::PausedUploadIdle
            | Case::YieldingUpload
            | Case::FinalUploadWait => 504,
            Case::BufferedUpload | Case::TimeoutFallback => 200,
            Case::StreamedUpload => 205,
            Case::DiscardedUpload => 204,
        };
        // Allow multiple scheduling turns at the same time before crossing a deadline.
        for ms in [0, 0, 1, 2, 3, 9, 10, 19, 20, 30, 99, 100] {
            // An empty slice ends an unknown-length upload on a later turn.
            let body = match (self.case, ms) {
                (Case::EmptyUpload, 1) => Some(&[][..]),
                (
                    Case::BufferedUpload
                    | Case::StreamedUpload
                    | Case::DiscardedUpload
                    | Case::FinalUploadWait,
                    1,
                ) => Some(&b"abc"[..]),
                _ => None,
            };
            let mut logs = tick(ms, body);
            if logs.is_empty() {
                continue;
            }
            assert_eq!(logs.len(), 1);
            let log = logs.pop().unwrap();
            assert_eq!(log.status, expected);
            match self.case {
                Case::EmptyUpload => assert_eq!(ms, 0, "begin_body must run before FIN"),
                Case::PausedUpload => assert_eq!(ms, 20),
                Case::PausedUploadIdle | Case::YieldingUpload | Case::FinalUploadWait => {
                    assert_eq!(ms, 10)
                }
                Case::PendingResponse | Case::YieldingResponse | Case::TimeoutFallback => {
                    assert_eq!(ms, 100)
                }
                _ => assert!(ms < 19),
            }
            let timeout = matches!(
                self.case,
                Case::PausedUploadIdle
                    | Case::PendingResponse
                    | Case::FinalUploadWait
                    | Case::TimeoutFallback
            );
            assert_eq!(self.timeouts.load(Ordering::Relaxed), usize::from(timeout));
            assert!(!log.request_id.is_empty());
            assert_eq!(log.method.as_deref(), Some("POST"));
            assert_eq!(log.http_host.as_deref(), Some("example.test"));
            assert_eq!(log.uri.as_deref(), Some("/"));
            return log;
        }
        panic!("request did not complete");
    }
}

impl Handler for Probe {
    fn validate_head(&self, _: &HttpContext) -> Result<(), u16> {
        if self.case == Case::RejectedHead {
            return Err(422);
        }
        Ok(())
    }

    fn begin_body(&self, _: &HttpContext) -> Result<BodyMode, u16> {
        match self.case {
            Case::PausedUpload
            | Case::PausedUploadIdle
            | Case::YieldingUpload
            | Case::FinalUploadWait => Ok(BodyMode::Exchange(Box::new(self.clone()))),
            Case::EmptyUpload => Err(422),
            Case::BufferedUpload => Ok(BodyMode::Buffer),
            Case::StreamedUpload => Ok(BodyMode::Stream(Box::new(Sink(Vec::new())))),
            Case::DiscardedUpload => Ok(BodyMode::Discard),
            _ => panic!("unexpected upload"),
        }
    }

    fn respond(&self, ctx: &HttpContext) -> Reply {
        let headers = match self.case {
            Case::InvalidAsyncHeader
            | Case::PendingResponse
            | Case::TimeoutFallback
            | Case::YieldingResponse => {
                return Reply::Pending(Box::new(self.clone()));
            }
            Case::TooManyRequestIds => vec![
                Header {
                    name: "X-Request-Id".into(),
                    value: "caller".into(),
                };
                65
            ],
            Case::BufferedUpload => {
                assert_eq!(ctx.body, b"abc");
                vec![Header {
                    name: "X-Request-Id".into(),
                    value: "caller".into(),
                }]
            }
            Case::DiscardedUpload => {
                assert!(ctx.body.is_empty());
                return Response {
                    status: 204,
                    headers: vec![],
                    body: Default::default(),
                }
                .into();
            }
            _ => panic!("upload unexpectedly reached respond"),
        };
        Response {
            status: 200,
            headers,
            body: Default::default(),
        }
        .into()
    }
}

struct Sink(Vec<u8>);

impl BodySink for Sink {
    fn chunk(&mut self, bytes: &[u8]) -> Result<(), u16> {
        assert!(!bytes.is_empty());
        self.0.extend_from_slice(bytes);
        Ok(())
    }

    fn finish(self: Box<Self>, ctx: &HttpContext) -> Reply {
        assert_eq!(self.0, b"abc");
        assert!(ctx.body.is_empty());
        StreamResponse::new(205, vec![], None, std::io::empty()).into()
    }
}

impl Exchange for Probe {
    fn chunk(&mut self, bytes: &[u8]) -> Result<(), u16> {
        assert!(self.case == Case::FinalUploadWait);
        assert_eq!(bytes, b"abc");
        self.received = true;
        Ok(())
    }

    fn uses_proxy_timeouts(&self) -> bool {
        self.case == Case::FinalUploadWait
    }

    fn proxy_response_timeout_ms(&self) -> Option<u64> {
        self.uses_proxy_timeouts().then_some(9)
    }

    fn buffered_bytes(&self) -> usize {
        0
    }

    fn upstream_timeout(&mut self) {
        self.timeouts.fetch_add(1, Ordering::Relaxed);
    }

    fn take_timeout_response(&mut self) -> Option<StreamResponse> {
        assert_eq!(self.timeouts.load(Ordering::Relaxed), 1);
        match self.case {
            Case::TimeoutFallback => Some(StreamResponse::new(
                200,
                vec![],
                Some(5),
                std::io::Cursor::new(b"stale"),
            )),
            Case::PendingResponse | Case::FinalUploadWait => None,
            _ => panic!("not a completed request waiting for a response"),
        }
    }

    fn poll(
        &mut self,
        _: &ExchangeContext,
        _: &Waker,
        complete: bool,
    ) -> Result<ExchangePoll, u16> {
        if self.case == Case::FinalUploadWait {
            // The last DATA arrived at 1 ms, but the upstream cannot flush it.
            return Ok(if self.received {
                ExchangePoll::Wait(None)
            } else {
                ExchangePoll::Receive
            });
        }
        assert_eq!(
            complete,
            !matches!(
                self.case,
                Case::PausedUpload | Case::PausedUploadIdle | Case::YieldingUpload
            )
        );
        if self.case == Case::InvalidAsyncHeader {
            let header = Header {
                name: "invalid name".into(),
                value: "x".into(),
            };
            return Ok(ExchangePoll::Ready {
                response: StreamResponse::new(200, vec![header], Some(0), std::io::empty()),
                buffered_bytes: 0,
            });
        }
        if matches!(self.case, Case::YieldingUpload | Case::YieldingResponse) {
            return Ok(ExchangePoll::Yield);
        }
        Ok(ExchangePoll::Wait(None))
    }
}

pub(crate) fn check_fields(log: &AccessLog, fields: &[(impl AsRef<[u8]>, Vec<u8>)]) {
    assert_eq!(fields[0].0.as_ref(), b":status");
    assert_eq!(fields[0].1, log.status.to_string().into_bytes());
    let values = |name: &[u8]| {
        fields
            .iter()
            .filter(|(key, _)| key.as_ref() == name)
            .map(|(_, v)| v.as_slice())
            .collect::<Vec<_>>()
    };
    assert_eq!(values(b"x-request-id"), [log.request_id.as_bytes()]);
    match log.status {
        204 => assert!(values(b"content-length").is_empty()),
        205 => assert_eq!(values(b"content-length"), [b"0".as_slice()]),
        _ => {}
    }
}

pub(crate) fn decode(coding: &str, bytes: &[u8]) -> Vec<u8> {
    use std::io::Read;
    let mut out = Vec::new();
    match coding {
        "gzip" => flate2::read::GzDecoder::new(bytes)
            .read_to_end(&mut out)
            .unwrap(),
        "br" => brotli::Decompressor::new(bytes, 4096)
            .read_to_end(&mut out)
            .unwrap(),
        _ => panic!("unexpected coding {coding}"),
    };
    out
}

pub(crate) fn compression(
    run: impl Fn(HttpConfig, crate::Router, &str, &str) -> (Vec<crate::fields::Field>, Vec<u8>),
    streamed: bool,
) {
    use std::io::Cursor;
    struct Stream(Arc<[u8]>);
    impl Handler for Stream {
        fn respond(&self, _: &HttpContext) -> Reply {
            StreamResponse::new(200, vec![], None, Cursor::new(self.0.clone())).into()
        }
    }

    let mut route: crate::RouteConfig =
        toml::from_str("compression = { gzip = true, brotli = true, min_length = 1 }").unwrap();
    route.body = "response across multiple reads\n".repeat(1000);
    let cfg = HttpConfig {
        routes: vec![route],
        ..Default::default()
    };
    let original = cfg.routes[0].body.as_bytes();
    let router = if streamed {
        crate::Router::with_handler_factory(&cfg, |_| Ok(Arc::new(Stream(original.into()))))
    } else {
        crate::Router::new(&cfg)
    }
    .unwrap();
    for (accept, coding) in [
        ("gzip, br", Some("br")),
        ("gzip, br;q=0.1", Some("gzip")),
        ("identity", None),
    ] {
        let (get, body) = run(cfg.clone(), router.clone(), "GET", accept);
        let (head, empty) = run(cfg.clone(), router.clone(), "HEAD", accept);
        assert!(empty.is_empty());
        for fields in [get, head] {
            let values = |name: &[u8]| {
                fields
                    .iter()
                    .filter(|(k, _)| k.as_ref() == name)
                    .map(|(_, v)| std::str::from_utf8(v).unwrap())
                    .collect::<Vec<_>>()
            };
            assert_eq!(values(b":status"), ["200"]);
            assert_eq!(values(b"content-encoding"), coding.as_slice());
            assert_eq!(values(b"vary"), ["Accept-Encoding"]);
            if streamed {
                assert!(values(b"content-length").is_empty());
            } else {
                assert_eq!(values(b"content-length"), [body.len().to_string()]);
            }
        }
        let decoded = match coding {
            Some(coding) => decode(coding, &body),
            None => body,
        };
        assert_eq!(decoded.len(), original.len());
        assert_eq!(decoded, original);
    }
}

pub(crate) fn response_headers(
    run: impl Fn(HttpConfig, crate::Router, &str, &str) -> (Vec<crate::fields::Field>, Vec<u8>),
) {
    // Use the same asynchronous handoff as a proxy without socket timing.
    struct Origin;
    impl Handler for Origin {
        fn respond(&self, _: &HttpContext) -> Reply {
            Reply::Pending(Box::new(Origin))
        }
    }
    impl Exchange for Origin {
        fn chunk(&mut self, _: &[u8]) -> Result<(), u16> {
            unreachable!()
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
            let headers = [
                ("x-test", "old"),
                ("X-TEST", "older"),
                ("X-Hidden", "a"),
                ("x-hidden", "b"),
                ("set-cookie", "a=1"),
                ("Set-Cookie", "b=2"),
            ]
            .map(|(name, value)| Header {
                name: name.into(),
                value: value.into(),
            })
            .into();
            Ok(ExchangePoll::Ready {
                response: StreamResponse::new(200, headers, Some(2), std::io::Cursor::new(b"ok")),
                buffered_bytes: 0,
            })
        }
    }

    let cfg: HttpConfig = toml::from_str(
        r#"
        [[routes]]
        response_set_headers = { X-Test = "new", X-New = "added" }
        response_add_headers = { Set-Cookie = "c=3" }
        response_remove_headers = ["X-HIDDEN", "Content-Type", "date"]
        "#,
    )
    .unwrap();
    let router = crate::Router::with_handler_factory(&cfg, |_| Ok(Arc::new(Origin))).unwrap();
    for method in ["GET", "HEAD"] {
        let (fields, body) = run(cfg.clone(), router.clone(), method, "identity");
        let values = |name: &[u8]| {
            fields
                .iter()
                .filter(|(k, _)| k.as_ref() == name)
                .map(|(_, v)| std::str::from_utf8(v).unwrap())
                .collect::<Vec<_>>()
        };
        assert_eq!(values(b":status"), ["200"]);
        assert_eq!(values(b"x-test"), ["new"]);
        assert_eq!(values(b"x-new"), ["added"]);
        assert!(values(b"x-hidden").is_empty());
        assert!(values(b"content-type").is_empty());
        assert!(values(b"date").is_empty());
        assert_eq!(values(b"x-request-id").len(), 1);
        assert_eq!(values(b"set-cookie"), ["a=1", "b=2", "c=3"]);
        assert_eq!(values(b"content-length"), ["2"]);
        assert_eq!(body, if method == "GET" { "ok" } else { "" }.as_bytes());
    }
}

macro_rules! tests {
    () => {
        mod parity {
            use $crate::parity::Case;
            #[test]
            fn route_response_headers() {
                $crate::parity::response_headers(super::run_compression);
            }
            #[test]
            fn inline_compression() {
                $crate::parity::compression(super::run_compression, false);
            }
            #[test]
            fn stream_compression() {
                $crate::parity::compression(super::run_compression, true);
            }
            #[test]
            fn invalid_async_header() {
                super::run_parity(Case::InvalidAsyncHeader);
            }
            #[test]
            fn raw_header_limit_precedes_request_id_removal() {
                super::run_parity(Case::TooManyRequestIds);
            }
            #[test]
            fn rejected_head_keeps_access_fields() {
                super::run_parity(Case::RejectedHead);
            }
            #[test]
            fn paused_upload_expires_at_body_deadline() {
                super::run_parity(Case::PausedUpload);
            }
            #[test]
            fn idle_paused_upload_notifies_upstream() {
                super::run_parity(Case::PausedUploadIdle);
            }
            #[test]
            fn stalled_final_upload_uses_route_response_timeout() {
                super::run_parity(Case::FinalUploadWait);
            }
            #[test]
            fn local_yield_does_not_report_upstream_failure() {
                super::run_parity(Case::YieldingUpload);
            }
            #[test]
            fn pending_response_uses_idle_timeout() {
                super::run_parity(Case::PendingResponse);
            }
            #[test]
            fn timeout_can_supply_an_alternate_response_before_the_head() {
                super::run_parity(Case::TimeoutFallback);
            }
            #[test]
            fn yielding_response_has_no_timeout_fallback() {
                super::run_parity(Case::YieldingResponse);
            }
            #[test]
            fn unknown_length_empty_upload_calls_begin_body() {
                super::run_parity(Case::EmptyUpload);
            }
            #[test]
            fn buffered_upload() {
                super::run_parity(Case::BufferedUpload);
            }
            #[test]
            fn streamed_upload_finishes_with_zero_length_205() {
                super::run_parity(Case::StreamedUpload);
            }
            #[test]
            fn discarded_upload_finishes_without_length_on_204() {
                super::run_parity(Case::DiscardedUpload);
            }
        }
    };
}
pub(crate) use tests;
