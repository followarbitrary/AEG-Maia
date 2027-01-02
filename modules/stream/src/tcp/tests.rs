use super::*;

#[test]
fn timer_and_network_wakes_coalesce_and_drop_cancels_deadline() {
    let ready = Ready::default();
    let signal = Arc::new(Signal {
        id: 1,
        ready: ready.clone(),
        pending: AtomicU8::new(0),
    });
    let due = Instant::now();
    let timers = TimerService::new();
    let mut alarm = Alarm {
        timers: timers.clone(),
        current: None,
    };
    let later = Instant::now() + Duration::from_secs(60);
    alarm.arm(later, &signal).unwrap();
    alarm.arm(due, &signal).unwrap();
    assert_eq!(timers.len(), 1);
    assert_eq!(timers.dispatch(64), 1);
    signal.wake_by_ref();
    Arc::new(ClientWake(signal.clone())).wake();
    assert_eq!(*ready.lock().unwrap(), [1]);
    assert_eq!(alarm.take_events(&signal), CLIENT | BACKEND | TIMER);
    alarm.arm(later, &signal).unwrap();
    assert_eq!(timers.len(), 1);
    drop(alarm);
    assert!(timers.is_empty());
}

struct Limited {
    bytes: Vec<u8>,
    available: usize,
}

impl Write for Limited {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        if self.available == 0 {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        let n = self.available.min(data.len());
        self.bytes.extend_from_slice(&data[..n]);
        self.available -= n;
        Ok(n)
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn blocked_write_stops_reading_and_resumes_the_exact_tail_before_eof() {
    let mut pipe = Pipe::default();
    let mut scratch = Scratch {
        pool: &BufferPool::new(4096, Duration::from_secs(1)),
        bytes: 4,
        spare: &mut None,
    };
    let mut input = &b"abcdefgh"[..];
    let mut target = Limited {
        bytes: vec![],
        available: 2,
    };
    let mut progress = false;
    assert_eq!(
        pipe.copy(&mut input, &mut target, &mut scratch, &mut progress, |_| {
            false
        })
        .unwrap(),
        Wait::Write
    );
    assert!(progress);
    assert_eq!(input, b"efgh");
    assert_eq!(target.bytes, b"ab");
    assert!(scratch.spare.is_none());

    progress = false;
    assert_eq!(
        pipe.copy(&mut input, &mut target, &mut scratch, &mut progress, |_| {
            false
        })
        .unwrap(),
        Wait::Write
    );
    assert!(!progress);
    assert_eq!(input, b"efgh");
    target.available = 6;
    assert_eq!(
        pipe.copy(&mut input, &mut target, &mut scratch, &mut progress, |_| {
            false
        })
        .unwrap(),
        Wait::Finished
    );
    assert_eq!(target.bytes, b"abcdefgh");
    assert!(scratch.spare.is_some());
    assert!(pipe.pending.is_none());
}

#[test]
fn hot_stream_yields_before_eof_on_call_or_byte_budget() {
    for size in [1024, BYTES_PER_DIRECTION] {
        let mut pipe = Pipe::default();
        let mut scratch = Scratch {
            pool: &BufferPool::new(0, Duration::ZERO),
            bytes: size,
            spare: &mut None,
        };
        let payload = vec![0xa7; BYTES_PER_DIRECTION + 1];
        let mut input = &payload[..];
        let mut output = vec![];
        let mut progress = false;
        assert_eq!(
            pipe.copy(&mut input, &mut output, &mut scratch, &mut progress, |_| {
                false
            })
            .unwrap(),
            Wait::Yield
        );
        assert_eq!(
            output.len(),
            BYTES_PER_DIRECTION.min(size * (CALLS_PER_DIRECTION / 2))
        );
        assert!(progress);
        assert!(!input.is_empty());
    }
}

#[test]
fn extending_idle_deadlines_keeps_the_pending_check() {
    let signal = Arc::new(Signal {
        id: 9,
        ready: Ready::default(),
        pending: AtomicU8::new(0),
    });
    let mut alarm = Alarm {
        timers: TimerService::new(),
        current: None,
    };
    let first = Instant::now() + Duration::from_secs(10);
    alarm.arm(first, &signal).unwrap();
    let original = alarm.current;
    for offset in 1..=100 {
        alarm
            .arm(first + Duration::from_millis(offset), &signal)
            .unwrap();
    }
    assert_eq!(alarm.current, original);
    let shorter = first - Duration::from_secs(1);
    alarm.arm(shorter, &signal).unwrap();
    assert_eq!(alarm.current.unwrap().1, shorter);
}

#[test]
fn only_peer_specific_establishment_errors_are_retried() {
    for kind in [
        io::ErrorKind::ConnectionRefused,
        io::ErrorKind::TimedOut,
        io::ErrorKind::NetworkUnreachable,
        io::ErrorKind::ConnectionReset,
    ] {
        assert!(retryable(&kind.into()));
    }
    for kind in [
        io::ErrorKind::OutOfMemory,
        io::ErrorKind::AddrNotAvailable,
        io::ErrorKind::InvalidInput,
        io::ErrorKind::Other,
        io::ErrorKind::PermissionDenied,
    ] {
        assert!(!retryable(&kind.into()));
        assert!(!unsupported_family(&kind.into()));
    }
}

#[cfg(any(target_os = "linux", windows))]
#[test]
fn a_missing_address_family_allows_fallback_without_a_peer_failure() {
    #[cfg(target_os = "linux")]
    let codes = [
        libc::EAFNOSUPPORT,
        libc::EPFNOSUPPORT,
        libc::EPROTONOSUPPORT,
    ];
    #[cfg(windows)]
    let codes = [10047, 10046, 10043];
    for code in codes {
        let error = io::Error::from_raw_os_error(code);
        assert!(unsupported_family(&error));
        assert!(!retryable(&error));
    }
}

#[test]
fn tls_flush_progress_counts_once_even_without_a_runnable_pipe() {
    let mut written = TlsWrites {
        client: Some(1200),
        server: Some(400),
    };
    // Handshake bytes already in the counters cannot keep the session alive.
    assert!(!written.advanced(TIMER, || 1200, || 400));
    // A slow flush can keep making progress without accepting more plaintext.
    assert!(written.advanced(CLIENT, || 1234, || unreachable!()));
    assert!(written.advanced(BACKEND, || unreachable!(), || 420));
    assert!(!written.advanced(TIMER, || 1234, || 420));
    // Record both deltas when the timer races with coalesced writable events.
    assert!(written.advanced(TIMER | CLIENT | BACKEND, || 1260, || 500));
    assert!(!written.advanced(TIMER, || 1260, || 500));
    written.client = None;
    assert!(!written.advanced(CLIENT, || unreachable!(), || unreachable!()));
}

#[test]
fn dial_attempts_share_the_remaining_deadline() {
    let now = Instant::now();
    let cap = Duration::from_secs(5);
    let end = now + 2 * cap;
    assert_eq!(attempt_timeout(cap, end, now, 1), cap);
    assert_eq!(attempt_timeout(cap, end, now, 7), cap / 4);
    assert_eq!(
        attempt_timeout(cap, end, end - Duration::from_millis(6), 1),
        Duration::from_millis(3)
    );
    assert!(attempt_timeout(cap, end, end, 0).is_zero());
}

#[test]
fn wake_only_retries_a_direction_waiting_on_that_endpoint() {
    let mut pipe = Pipe::default();
    assert!(pipe.ready(RESUME, CLIENT, BACKEND));
    pipe.wait = Wait::Read;
    assert!(!pipe.ready(RESUME | TIMER | BACKEND, CLIENT, BACKEND));
    assert!(pipe.ready(CLIENT, CLIENT, BACKEND));
    pipe.wait = Wait::Write;
    assert!(!pipe.ready(RESUME | TIMER | CLIENT, CLIENT, BACKEND));
    assert!(pipe.ready(BACKEND, CLIENT, BACKEND));
    pipe.wait = Wait::Finished;
    assert!(!pipe.ready(CLIENT | BACKEND | RESUME | TIMER, CLIENT, BACKEND));
}

#[test]
fn a_short_read_hint_does_not_survive_backpressure() {
    let mut pipe = Pipe::default();
    let mut scratch = Scratch {
        pool: &BufferPool::new(4096, Duration::from_secs(1)),
        bytes: 4,
        spare: &mut None,
    };
    let mut out = Limited {
        bytes: Vec::new(),
        available: 1,
    };
    let mut input = &b"abc"[..];
    let mut progress = false;
    assert_eq!(
        pipe.copy(&mut input, &mut out, &mut scratch, &mut progress, |_| true)
            .unwrap(),
        Wait::Write
    );
    out.available = 8;
    input = b"next";
    assert_eq!(
        pipe.copy(&mut input, &mut out, &mut scratch, &mut progress, |_| true)
            .unwrap(),
        Wait::Finished
    );
    assert_eq!(out.bytes, b"abcnext");
}

#[test]
fn scratch_rounds_capacity_without_raising_the_configured_read_limit() {
    let mut pipe = Pipe::default();
    let mut scratch = Scratch {
        pool: &BufferPool::new(4096, Duration::from_secs(1)),
        bytes: 1025,
        spare: &mut None,
    };
    let mut out = Limited {
        bytes: Vec::new(),
        available: 0,
    };
    let mut input = &[1u8; 2048][..];
    let mut progress = false;
    assert_eq!(
        pipe.copy(&mut input, &mut out, &mut scratch, &mut progress, |_| false)
            .unwrap(),
        Wait::Write
    );
    assert_eq!(input.len(), 2048 - 1025);
    assert_eq!(pipe.pending.unwrap().buffer.len(), 2048);
}

#[test]
fn limited_pipe_parks_until_timer_and_never_replays_a_short_write() {
    let mut scratch = Scratch {
        pool: &BufferPool::new(0, Duration::ZERO),
        bytes: 4,
        spare: &mut None,
    };
    let mut pipe = Pipe::new(1);
    let mut input = &b"12345678"[..];
    let mut output = Vec::new();
    let mut progress = false;
    pipe.wait = pipe
        .copy(&mut input, &mut output, &mut scratch, &mut progress, |_| {
            false
        })
        .unwrap();
    assert!(matches!(pipe.wait, Wait::Rate(_)));
    assert!(!pipe.ready(RESUME | CLIENT | BACKEND, CLIENT, BACKEND));
    assert_eq!(output, b"1");
    assert_eq!(input, b"5678");
    pipe.wait = Wait::Rate(Instant::now());
    assert!(pipe.ready(TIMER, CLIENT, BACKEND));
    pipe.rate = None;
    let mut reverse = Pipe::new(0);
    assert_eq!(
        reverse
            .copy(
                &mut &b"reply"[..],
                &mut output,
                &mut scratch,
                &mut progress,
                |_| false
            )
            .unwrap(),
        Wait::Finished
    );
    assert_eq!(
        pipe.copy(&mut input, &mut output, &mut scratch, &mut progress, |_| {
            false
        })
        .unwrap(),
        Wait::Finished
    );
    assert_eq!(output, b"1reply2345678");
}

#[test]
fn large_preread_respects_the_turn_budget_and_does_not_replace_the_spare_bucket() {
    let pool = BufferPool::new(0, Duration::ZERO);
    let mut scratch = Scratch {
        pool: &pool,
        bytes: 1024,
        spare: &mut None,
    };
    let mut wire = pool.acquire(2 * BYTES_PER_DIRECTION);
    wire.fill(0x55);
    let mut upload = Pipe {
        pending: Some(Chunk {
            buffer: wire,
            start: 0,
            end: BYTES_PER_DIRECTION + 1,
        }),
        ..Default::default()
    };
    let mut input = &b"more"[..];
    let mut output = Vec::new();
    let mut progress = false;
    assert_eq!(
        upload
            .copy(&mut input, &mut output, &mut scratch, &mut progress, |_| {
                false
            })
            .unwrap(),
        Wait::Yield
    );
    assert_eq!(output.len(), BYTES_PER_DIRECTION);
    assert_eq!(
        upload
            .copy(&mut input, &mut output, &mut scratch, &mut progress, |_| {
                false
            })
            .unwrap(),
        Wait::Finished
    );
    assert_eq!(&output[BYTES_PER_DIRECTION..], b"\x55more");
    assert_eq!(scratch.spare.as_ref().unwrap().len(), 1024);
}

#[test]
fn planned_rate_pauses_do_not_spend_the_idle_timeout() {
    let now = Instant::now();
    let idle = Duration::from_millis(100);
    let mut deadline = now + idle;
    let upload = now + Duration::from_secs(1);
    let download = now + Duration::from_millis(250);
    assert_eq!(
        next_deadline(
            &mut deadline,
            idle,
            Wait::Rate(upload),
            Wait::Rate(download)
        ),
        download
    );
    assert_eq!(deadline, upload + idle);
    assert_eq!(
        next_deadline(&mut deadline, idle, Wait::Rate(upload), Wait::Read),
        upload
    );
    assert_eq!(
        next_deadline(&mut deadline, idle, Wait::Write, Wait::Read),
        upload + idle
    );
}

#[test]
fn a_late_rate_timer_resumes_a_parked_write_even_if_a_network_wake_wins() {
    let now = Instant::now();
    let idle = Duration::from_millis(1);
    let at = now - 2 * idle;
    let mut deadline = at;
    let pipe = Pipe {
        wait: Wait::Rate(at),
        ..Default::default()
    };
    assert_eq!(
        next_deadline(&mut deadline, idle, pipe.wait, Wait::Read),
        at
    );
    assert!(now > deadline);
    assert!(pipe.wait.rate_due(now));
    assert!(pipe.ready(CLIENT, CLIENT, BACKEND));
    assert!(pipe.ready(TIMER, CLIENT, BACKEND));
    assert!(!Wait::Write.rate_due(now));
    assert!(!Wait::Rate(now + idle).rate_due(now));
}
