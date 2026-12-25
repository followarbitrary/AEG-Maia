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

#[cfg(all(target_os = "linux", target_pointer_width = "64"))]
#[test]
fn static_keepalive_can_finish_a_second_get_under_shared_table_contention() {
    check_contended_static_get::<false>();
}

#[cfg(all(target_os = "linux", target_pointer_width = "64"))]
#[test]
fn unsupported_small_sendfile_stays_within_credit_under_shared_table_contention() {
    check_contended_static_get::<true>();
}

#[cfg(all(target_os = "linux", target_pointer_width = "64"))]
fn check_contended_static_get<const DIRECT: bool>() {
    // Emulate a transport where the kernel rejects native sends after
    // the head. Both the source block and its copy need to fit the lease.
    struct Socket<const NATIVE: bool>(ScriptedIo, usize);
    impl<const NATIVE: bool> ClientIo for Socket<NATIVE> {
        const SMALL_SENDFILE: bool = NATIVE;
        fn file_sender(&mut self) -> io::Result<aeg_maia::net::FileSender> {
            self.1 += 1;
            Err(io::ErrorKind::Unsupported.into())
        }
    }
    impl<const NATIVE: bool> Read for Socket<NATIVE> {
        fn read(&mut self, b: &mut [u8]) -> io::Result<usize> {
            self.0.read(b)
        }
    }
    impl<const NATIVE: bool> Write for Socket<NATIVE> {
        fn write(&mut self, b: &[u8]) -> io::Result<usize> {
            self.0.write(b)
        }
        fn flush(&mut self) -> io::Result<()> {
            self.0.flush()
        }
    }
    let (fixture, data, handler, mut state) = setup(1024);
    let cfg = HttpConfig {
        max_connections: 4,
        max_buffer_bytes: 4 * 32 * 1024,
        routes: vec![crate::RouteConfig {
            static_root: Some(fixture.0.clone()),
            ..Default::default()
        }],
        ..Default::default()
    };
    let mut spec = crate::admission::region(&cfg, 512).unwrap();
    spec.name = "http::admission".into();
    let memory =
        Arc::new(aeg_maia::memory::SharedMemory::create_with_regions(4608, &[spec]).unwrap());
    let admission =
        crate::admission::Admission::shared(memory.clone(), &cfg, 4, Default::default(), 0, 1)
            .unwrap();
    state.lease = Some(
        admission
            .acquire("192.0.2.1:1".parse().unwrap(), &cfg)
            .unwrap(),
    );
    Arc::get_mut(state.exchanges.as_mut().unwrap())
        .unwrap()
        .files
        .budget = Some(admission.buffer_hint());
    let mut io = Socket::<DIRECT>(ScriptedIo::new(&[]), 0);
    let mut alive = true;
    for attempt in 0..2 {
        let guard = (attempt == 1).then(|| memory.try_region("http::admission").unwrap().unwrap());
        io.0.output.clear();
        io.0.input.extend(request("/large"));
        let deadline = Instant::now() + Duration::from_secs(3);
        while alive && !io.0.output.ends_with(&data) {
            assert!(Instant::now() < deadline);
            alive = state
                .tick(
                    &mut io,
                    &cfg,
                    &handler,
                    false,
                    &mut |_| Some("id".into()),
                    Instant::now(),
                )
                .alive;
            std::thread::yield_now();
        }
        drop(guard);
        let busy = admission
            .flush(Arc::default())
            .unwrap()
            .map_or(0, |r| r.busy);
        assert_eq!(
            (attempt, alive, io.0.output.len() > data.len(), busy),
            (attempt, true, true, 0)
        );
        assert_eq!(after_head(&io.0.output, data.len()), data);
    }
    if handler.local_sendfile {
        assert_eq!(io.1, usize::from(DIRECT));
    }
}

#[cfg(not(windows))]
#[test]
fn small_file_keeps_the_same_allocation_across_a_partial_vectored_write() {
    struct Sink {
        io: ScriptedIo,
        body: usize,
    }
    impl ClientIo for Sink {}
    impl Read for Sink {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            self.io.read(buf)
        }
    }
    impl Write for Sink {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            assert_eq!(buf.as_ptr() as usize, self.body + 17);
            self.io.write(buf)
        }
        fn write_vectored(&mut self, slices: &[io::IoSlice<'_>]) -> io::Result<usize> {
            assert_eq!(slices.len(), 2);
            assert_eq!(slices[1].len(), 1024);
            self.body = slices[1].as_ptr() as usize;
            self.io.output.extend_from_slice(&slices[0]);
            self.io.output.extend_from_slice(&slices[1][..17]);
            self.io.write_allowance = 0;
            Ok(slices[0].len() + 17)
        }
        fn flush(&mut self) -> io::Result<()> {
            self.io.flush()
        }
    }
    let (_dir, data, handler, mut state) = setup(1024);
    let mut sink = Sink {
        io: ScriptedIo::new(&request("/large")),
        body: 0,
    };
    let cfg = HttpConfig::default();
    let deadline = Instant::now() + Duration::from_secs(3);
    while sink.body == 0 {
        assert!(Instant::now() < deadline);
        assert!(
            state
                .tick(
                    &mut sink,
                    &cfg,
                    &handler,
                    false,
                    &mut |_| Some("id".into()),
                    Instant::now()
                )
                .alive
        );
        std::thread::yield_now();
    }
    let Some(Payload::Prefetched(bytes)) = &state.payload else {
        panic!("expected owned body")
    };
    assert_eq!(bytes.as_ptr() as usize, sink.body);
    assert!((1024..2048).contains(&state.retained_bytes()));
    sink.io.write_allowance = 4096;
    assert!(
        state
            .tick(
                &mut sink,
                &cfg,
                &handler,
                false,
                &mut |_| Some("id".into()),
                Instant::now()
            )
            .alive
    );
    assert_eq!(after_head(&sink.io.output, data.len()), data);
    assert!(state.payload.is_none());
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

#[cfg(target_os = "linux")]
#[test]
fn partial_inline_send_then_backpressure_can_resume_in_file_pool() {
    struct Socket(CoreConnection, usize);
    impl Read for Socket {
        fn read(&mut self, data: &mut [u8]) -> io::Result<usize> {
            self.0.read(data)
        }
    }
    impl Write for Socket {
        fn write(&mut self, data: &[u8]) -> io::Result<usize> {
            self.0.write(data)
        }
        fn flush(&mut self) -> io::Result<()> {
            self.0.flush()
        }
    }
    impl ClientIo for Socket {
        const SMALL_SENDFILE: bool = true;
        fn send_file_at(&mut self, file: &fs::File, at: u64, _: usize) -> io::Result<usize> {
            self.1 += 1;
            match self.1 {
                1 => self.0.send_file_at(file, at, 7),
                2 => Err(io::ErrorKind::WouldBlock.into()),
                _ => panic!("expired transfer must use the pool"),
            }
        }
        fn file_sender(&mut self) -> io::Result<aeg_maia::net::FileSender> {
            self.0.file_sender()
        }
    }
    let (_dir, data, handler, mut state) = setup(1024);
    if !handler.local_sendfile {
        return;
    }
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let (stream, mut peer) = core_pair(&listener);
    let mut io = Socket(stream, 0);
    let cfg = HttpConfig::default();
    let end = Instant::now() + Duration::from_secs(4);
    peer.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    // The first request warms the file. The second stalls after seven bytes.
    for i in 1..=2 {
        peer.write_all(&request("/large")).unwrap();
        while state.requests_handled < i || !state.output.is_empty() {
            assert!(Instant::now() < end);
            assert!(
                state
                    .tick(
                        &mut io,
                        &cfg,
                        &handler,
                        false,
                        &mut |_| Some("id".into()),
                        Instant::now()
                    )
                    .alive
            );
            if io.1 == 2 {
                if let Some(file) = state.file.as_mut().filter(|f| f.inline()) {
                    assert_eq!(file.remaining(), 1017);
                    file.expire_warm_hint();
                }
            }
            std::thread::yield_now();
        }
        let mut wire = Vec::new();
        while !wire.ends_with(b"\r\n\r\n") {
            let mut byte = [0];
            peer.read_exact(&mut byte).unwrap();
            wire.push(byte[0]);
        }
        assert!(after_head(&wire, data.len()).is_empty());
        let mut received = vec![0; data.len()];
        peer.read_exact(&mut received).unwrap();
        assert_eq!(received, data);
    }
    assert_eq!(io.1, 2);
}

#[cfg(target_os = "linux")]
#[test]
fn hot_file_completes_in_one_worker_turn_and_revalidates_replacements() {
    for size in [1, 1024, 8192] {
        let (dir, data, handler, mut state) = setup(size);
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let (mut stream, mut peer) = core_pair(&listener);
        peer.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
        let cfg = HttpConfig::default();
        let mut get = |expected: &[u8], direct: bool| {
            let requests = state.requests_handled;
            peer.write_all(&request("/large")).unwrap();
            let deadline = Instant::now() + Duration::from_secs(3);
            loop {
                let result = state.tick(
                    &mut stream,
                    &cfg,
                    &handler,
                    false,
                    &mut |_| Some("id".into()),
                    Instant::now(),
                );
                assert!(result.alive && Instant::now() < deadline);
                if state.waiting {
                    assert!(
                        !direct || !handler.local_sendfile,
                        "unexpected file job for {size} bytes"
                    );
                }
                if state.requests_handled > requests
                    && state.pending.is_none()
                    && state.output.is_empty()
                {
                    break;
                }
                std::thread::yield_now();
            }
            let mut wire = Vec::new();
            while !wire.ends_with(b"\r\n\r\n") {
                let mut b = [0];
                peer.read_exact(&mut b).unwrap();
                wire.push(b[0]);
            }
            assert!(after_head(&wire, expected.len()).is_empty());
            let mut body = vec![0; expected.len()];
            peer.read_exact(&mut body).unwrap();
            assert_eq!(body, expected);
        };
        get(&data, false);
        get(&data, true);
        let replacement = vec![7; size];
        fs::write(dir.0.join("new"), &replacement).unwrap();
        fs::rename(dir.0.join("new"), dir.0.join("large")).unwrap();
        get(&replacement, false);
        get(&replacement, true);
        if size == 8192 {
            // The fourth response must span worker turns: four complete
            // bodies alone exhaust the 32 KiB budget. Verify every boundary.
            peer.write_all(&request("/large").repeat(4)).unwrap();
            peer.set_nonblocking(true).unwrap();
            let deadline = Instant::now() + Duration::from_secs(3);
            let mut wire = Vec::new();
            let mut turns = 0;
            while state.requests_handled < 8 || !state.output.is_empty() || state.pending.is_some()
            {
                assert!(Instant::now() < deadline);
                let result = state.tick(
                    &mut stream,
                    &cfg,
                    &handler,
                    false,
                    &mut |_| Some("id".into()),
                    Instant::now(),
                );
                assert!(result.alive);
                turns += 1;
                if turns == 1 {
                    assert!(!state.output.is_empty() || state.requests_handled < 8);
                }
                let mut buf = [0; 4096];
                while let Ok(n) = peer.read(&mut buf) {
                    assert_ne!(n, 0);
                    wire.extend_from_slice(&buf[..n]);
                }
                std::thread::yield_now();
            }
            assert!(turns >= 2);
            drop(stream);
            peer.set_nonblocking(false).unwrap();
            peer.read_to_end(&mut wire).unwrap();
            let mut tail = &wire[..];
            for _ in 0..4 {
                tail = after_head(tail, size);
                assert_eq!(&tail[..size], &replacement);
                tail = &tail[size..];
            }
            assert!(tail.is_empty());
        }
    }
}
