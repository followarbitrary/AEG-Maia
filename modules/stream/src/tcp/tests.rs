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
    }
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
