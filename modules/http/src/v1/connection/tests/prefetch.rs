use super::*;
use crate::ReverseProxyHandler;
use crate::admission::Admission;

// Model a single short writev which can cross the head/body boundary.
struct Client(ScriptedIo, usize);

impl ClientIo for Client {}

impl Read for Client {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        self.0.read(out)
    }
}

impl Write for Client {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.write(bytes)
    }

    fn write_vectored(&mut self, bufs: &[io::IoSlice<'_>]) -> io::Result<usize> {
        self.1 += 1;
        let mut sent = 0;
        for buf in bufs {
            sent += self.write(buf)?;
            if self.0.write_allowance == 0 {
                break;
            }
        }
        Ok(sent)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.0.flush()
    }
}

#[test]
fn cached_small_stream_uses_one_vectored_write_for_head_and_body() {
    struct App;
    impl Handler for App {
        fn respond(&self, _: &HttpContext) -> Reply {
            crate::StreamResponse::new(200, vec![], Some(2), &b"ok"[..]).into()
        }
    }
    let cfg = HttpConfig {
        routes: vec![crate::RouteConfig {
            cache: Some(Default::default()),
            ..Default::default()
        }],
        ..Default::default()
    };
    let router = crate::Router::with_handler_factory(&cfg, |_| Ok(Arc::new(App))).unwrap();
    let now = Instant::now();
    for tls in [None, Some(test_tls())] {
        let mut state = State::new(now);
        state.tls = tls;
        let mut client = Client(ScriptedIo::new(&request("/").repeat(2)), 0);
        let result = state.tick(
            &mut client,
            &cfg,
            &router,
            false,
            &mut |_| Some("id".into()),
            now,
        );
        assert_eq!(result.logs.len(), 2);
        let wire = text(&client.0);
        assert_eq!(wire.matches("\r\n\r\nok").count(), 2);
        assert_eq!(wire.to_ascii_lowercase().matches("\r\nage: ").count(), 1);
        assert_eq!(
            client.1, 1,
            "only the hit supplies a vectored header and body"
        );
    }
}

#[test]
fn proxy_prefetch_charges_one_body_and_resumes_short_vectored_writes() {
    check_prefetch(None);
}

#[cfg(windows)]
#[test]
fn tls_proxy_prefetch_keeps_the_same_budget_and_resumes_short_writes() {
    check_prefetch(Some(test_tls()));
}

fn test_tls() -> Arc<TlsHandshakeInfo> {
    Arc::new(TlsHandshakeInfo {
        client_cert_sha256: None,
        server_name: None,
        negotiated_alpn: None,
        protocol_version: None,
        cipher_suite: None,
        resumed: false,
        client_hello: None,
    })
}

fn check_prefetch(tls: Option<Arc<TlsHandshakeInfo>>) {
    for (kib, status, tail, repeats) in [
        (7, 200, 0, 1024),
        (6, 503, 0, 1024),
        (7, 200, 1024, 1024),
        #[cfg(windows)]
        (16, 200, 8192, 512),
    ] {
        let payload = "abcdef".repeat(repeats);
        let length = payload.len() + tail;
        let wire = format!("HTTP/1.1 200 OK\r\nContent-Length: {length}\r\n\r\n{payload}");
        let cfg = HttpConfig {
            max_buffer_bytes: kib * 1024,
            ..Default::default()
        };
        let admission = Admission::new(cfg.max_buffer_bytes);
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let app = ReverseProxyHandler::from_authority(&listener.local_addr().unwrap().to_string())
            .unwrap();
        let now = Instant::now();
        let mut state = State::new(now);
        state.tls = tls.clone();
        state.exchanges = Some(Arc::new(ExchangeContext::new(
            Connector::new(),
            TimerService::new(),
            &cfg,
        )));
        state.waker = Some(Waker::noop().clone());
        state.lease = admission.acquire("192.0.2.10:9876".parse().unwrap(), &cfg);
        let mut client = Client(ScriptedIo::new(&request("/")), 0);
        let drive = |state: &mut State, client: &mut Client| {
            assert!(Instant::now() < now + Duration::from_secs(3));
            state.tick(client, &cfg, &app, false, &mut |_| Some("id".into()), now)
        };
        let mut peer = loop {
            assert!(drive(&mut state, &mut client).alive);
            match listener.accept() {
                Ok((peer, _)) => break peer,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => std::thread::yield_now(),
                Err(e) => panic!("{e}"),
            }
        };
        while state.wake_at.is_some() {
            assert!(drive(&mut state, &mut client).alive);
        }
        // Queue the header and prefix before the relay's next turn.
        peer.set_nonblocking(false).unwrap();
        peer.write_all(wire.as_bytes()).unwrap();
        client.0.write_allowance = 3;
        loop {
            let result = drive(&mut state, &mut client);
            assert!(result.alive);
            if let Some(log) = result.logs.first() {
                assert_eq!(log.status, status);
                break;
            }
            std::thread::yield_now();
        }
        assert_eq!(client.0.output, b"HTT");
        let retained = state.retained_bytes();
        assert_eq!(
            admission.buffer_hint().free_bytes() + retained,
            cfg.max_buffer_bytes
        );
        if status == 503 {
            assert!(state.payload.is_none());
            client.0.write_allowance = usize::MAX;
            assert!(!drive(&mut state, &mut client).alive);
            assert!(client.0.output.starts_with(b"HTTP/1.1 503 "));
            assert!(!text(&client.0).contains("abcdef"));
            continue;
        }

        if payload.len() as u64 <= crate::v1::response::MAX_COALESCED_BODY {
            // A smaller partial prefix stays with the decoder. The origin
            // then stalls, so the charge must fall before the next read.
            assert!(state.payload.is_none());
            let head = state.output.len();
            client.0.write_allowance = usize::MAX;
            while client.0.output.len() < head + payload.len() || !state.waiting {
                assert!(drive(&mut state, &mut client).alive);
                std::thread::yield_now();
            }
            assert_eq!(&client.0.output[head..], payload.as_bytes());
            assert_eq!(
                state.retained_bytes(),
                state.input.capacity() + state.output.capacity()
            );
            assert_eq!(
                admission.buffer_hint().free_bytes() + state.retained_bytes(),
                cfg.max_buffer_bytes
            );
            continue;
        }
        let Some(Payload::Prefetched(bytes)) = &state.payload else {
            panic!("expected the proxy's owned buffer");
        };
        assert_eq!(bytes.len(), payload.len());
        let ptr = bytes.as_ptr();
        assert_eq!(state.response_body.is_some(), tail > 0);
        assert_eq!(
            retained,
            state.input.capacity() + state.output.capacity() + bytes.capacity()
        );
        let head = state.output.len();
        client.0.write_allowance = head - 3 + 79;
        assert!(drive(&mut state, &mut client).alive);
        assert_eq!(client.0.output.len(), head + 79);
        assert_eq!(state.payload.as_ref().unwrap().bytes().as_ptr(), ptr);
        assert_eq!(state.retained_bytes(), retained);
        client.0.write_allowance = usize::MAX;
        assert!(drive(&mut state, &mut client).alive);
        assert!(text(&client.0).starts_with("HTTP/1.1 200 "));
        assert!(text(&client.0).contains(&format!("Content-Length: {length}\r\n")));
        assert!(&client.0.output[head..] == payload.as_bytes());
        assert!(state.payload.is_none());
        if tail > 0 {
            // A partial handoff must park for the origin and reuse its
            // allocation, without exposing the read buffer to the client.
            assert!(state.waiting);
            assert_eq!(state.output.as_ptr(), ptr);
            assert_eq!(
                state.retained_bytes(),
                state.input.capacity() + state.output.capacity()
            );
            assert!(drive(&mut state, &mut client).alive);
            assert!(state.waiting);
            assert_eq!(client.0.output.len(), head + payload.len());
            let suffix = vec![b'x'; tail];
            peer.write_all(&suffix).unwrap();
            while state.waiting {
                assert!(drive(&mut state, &mut client).alive);
                std::thread::yield_now();
            }
            assert!(client.0.output[head + payload.len()..] == suffix);
        }
        assert_eq!(state.retained_bytes(), state.input.capacity());
        assert_eq!(
            admission.buffer_hint().free_bytes() + state.retained_bytes(),
            cfg.max_buffer_bytes
        );
    }
}
