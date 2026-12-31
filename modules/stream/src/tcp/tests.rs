use super::*;

#[test]
fn timer_and_network_wakes_coalesce_and_drop_cancels_deadline() {
    let ready = Ready::default();
    let signal = Arc::new(Signal {
        id: 1,
        ready: ready.clone(),
        queued: AtomicBool::new(false),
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
    assert_eq!(*ready.lock().unwrap(), [1]);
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
        pipe.copy(&mut input, &mut target, &mut scratch, &mut progress)
            .unwrap(),
        Wait::Write
    );
    assert!(progress);
    assert_eq!(input, b"efgh");
    assert_eq!(target.bytes, b"ab");
    assert!(scratch.spare.is_none());

    progress = false;
    assert_eq!(
        pipe.copy(&mut input, &mut target, &mut scratch, &mut progress)
            .unwrap(),
        Wait::Write
    );
    assert!(!progress);
    assert_eq!(input, b"efgh");
    target.available = 6;
    assert_eq!(
        pipe.copy(&mut input, &mut target, &mut scratch, &mut progress)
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
            pipe.copy(&mut input, &mut output, &mut scratch, &mut progress)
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
