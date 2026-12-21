use super::*;
use crate::StaticFileHandler;
use std::{fs, path::PathBuf};

pub(super) struct Fixture(pub(super) PathBuf);

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

pub(super) fn setup(size: usize) -> (Fixture, Vec<u8>, StaticFileHandler, State) {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let dir = std::env::temp_dir().join(format!(
        "maia-sendfile-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ));
    fs::create_dir(&dir).unwrap();
    let data: Vec<_> = (0..size).map(|n| (n % 251) as u8).collect();
    fs::write(dir.join("large"), &data).unwrap();
    fs::write(dir.join("tail"), b"done").unwrap();
    let handler = StaticFileHandler::open(&dir).unwrap();
    let mut state = State::new(Instant::now());
    state.exchanges = Some(Arc::new(ExchangeContext::new(
        Connector::new(),
        TimerService::new(),
        &HttpConfig::default(),
    )));
    state.waker = Some(Waker::noop().clone());
    (Fixture(dir), data, handler, state)
}

pub(super) fn after_head(input: &[u8], length: usize) -> &[u8] {
    let end = input.windows(4).position(|s| s == b"\r\n\r\n").unwrap() + 4;
    let header = std::str::from_utf8(&input[..end]).unwrap();
    assert!(header.starts_with("HTTP/1.1 200 "));
    assert!(header.contains(&format!("\r\nContent-Length: {length}\r\n")));
    &input[end..]
}

#[cfg(not(windows))]
#[test]
fn native_file_after_head_preserves_pipeline_and_validated_descriptor() {
    let (fixture, data, handler, mut state) = setup(1024 * 1024 + 17);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let (mut stream, mut peer) = core_pair(&listener);
    let mut input = b"HEAD /large HTTP/1.1\r\nHost: x\r\n\r\n".to_vec();
    input.extend(request("/large"));
    input.extend(request("/tail"));
    peer.write_all(&input).unwrap();
    peer.set_nonblocking(true).unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut wire = Vec::new();
    let mut native = false;
    let cfg = HttpConfig {
        max_buffer_bytes: 8192,
        ..Default::default()
    };
    while !wire.ends_with(b"done") {
        assert!(
            Instant::now() < deadline,
            "stalled after {} bytes",
            wire.len()
        );
        let result = state.tick(
            &mut stream,
            &cfg,
            &handler,
            false,
            &mut |_| Some("id".into()),
            Instant::now(),
        );
        assert!(result.alive);
        if let Some(file) = &state.file {
            assert_eq!(state.requests_handled, 2);
            assert!(state.retained_bytes() < 8192);
            if !native && file.remaining() < data.len() as u64 {
                fs::rename(fixture.0.join("large"), fixture.0.join("moved")).unwrap();
                fs::write(fixture.0.join("large"), b"replacement").unwrap();
                native = true;
            }
        }
        let mut buf = [0; 16384];
        match peer.read(&mut buf) {
            Ok(n) => wire.extend_from_slice(&buf[..n]),
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => std::thread::yield_now(),
            Err(e) => panic!("{e}"),
        }
    }
    assert!(native && state.file.is_none());
    let body = after_head(after_head(&wire, data.len()), data.len());
    assert!(body[..data.len()] == data);
    assert_eq!(after_head(&body[data.len()..], 4), b"done");
}

#[cfg(not(windows))]
#[test]
fn unsupported_socket_resumes_with_charged_file_blocks_after_short_header_write() {
    let (_dir, data, handler, mut state) = setup(65536);
    let cfg = HttpConfig {
        max_buffer_bytes: 4096,
        ..Default::default()
    };
    let mut client = ScriptedIo::new(&request("/large"));
    client.write_allowance = 3;
    let deadline = Instant::now() + Duration::from_secs(5);
    while state.file.is_none() {
        assert!(Instant::now() < deadline);
        assert!(
            tick(
                &mut state,
                &mut client,
                &cfg,
                &handler,
                false,
                Instant::now()
            )
            .alive
        );
    }
    assert_eq!(client.output, b"HTT");
    assert_eq!(state.file.as_ref().unwrap().remaining(), 65536);
    client.write_allowance = usize::MAX;
    while !state.output.is_empty() {
        assert!(Instant::now() < deadline);
        assert!(
            tick(
                &mut state,
                &mut client,
                &cfg,
                &handler,
                false,
                Instant::now()
            )
            .alive
        );
        assert!(state.retained_bytes() <= cfg.max_buffer_bytes);
        assert!(state.file.is_none());
        std::thread::yield_now();
    }
    assert!(after_head(&client.output, data.len()) == data);
}

#[test]
fn truncated_file_closes_after_the_original_head_without_a_second_status() {
    let (fixture, _, handler, mut state) = setup(65536);
    let cfg = HttpConfig::default();
    let mut gated = ScriptedIo::new(&[request("/large"), request("/tail")].concat());
    gated.write_allowance = 0;
    let deadline = Instant::now() + Duration::from_secs(5);
    while state.file.is_none() {
        assert!(Instant::now() < deadline);
        assert!(
            tick(
                &mut state,
                &mut gated,
                &cfg,
                &handler,
                false,
                Instant::now()
            )
            .alive
        );
    }
    assert!(gated.output.is_empty());
    fs::write(fixture.0.join("large"), b"").unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let (mut stream, mut peer) = core_pair(&listener);
    while state
        .tick(
            &mut stream,
            &cfg,
            &handler,
            false,
            &mut |_| Some("id".into()),
            Instant::now(),
        )
        .alive
    {
        assert!(Instant::now() < deadline);
        std::thread::yield_now();
    }
    assert!(state.file.is_none());
    assert_eq!(state.requests_handled, 1);
    drop(stream);
    let mut wire = Vec::new();
    peer.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    peer.read_to_end(&mut wire).unwrap();
    assert!(after_head(&wire, 65536).is_empty());
}

#[test]
fn outer_head_suppresses_even_a_delegated_get_file() {
    struct Delegate(StaticFileHandler);
    impl Handler for Delegate {
        fn respond(&self, ctx: &HttpContext) -> Reply {
            let mut request = ctx.request.clone();
            request.method = "GET".into();
            self.0
                .respond(&HttpContext::new(request, ctx.request_id.clone()))
        }
    }
    let (_fixture, data, handler, mut state) = setup(65536);
    let delegate = Delegate(handler);
    let cfg = HttpConfig::default();
    let mut client = ScriptedIo::new(b"HEAD /large HTTP/1.1\r\nHost: x\r\n\r\n");
    let deadline = Instant::now() + Duration::from_secs(3);
    while client.output.is_empty() {
        assert!(Instant::now() < deadline);
        assert!(
            tick(
                &mut state,
                &mut client,
                &cfg,
                &delegate,
                false,
                Instant::now()
            )
            .alive
        );
        assert!(state.file.is_none());
        std::thread::yield_now();
    }
    assert!(after_head(&client.output, data.len()).is_empty());
}
