use std::time::{Instant, SystemTime};

// Older static musl resolvers miss the vDSO on GNU-hash-only kernels.
// Keep the same realtime clock and precision, with a syscall fallback in rustix.
// Never use wall time to run timers, expire sockets or update shared state.
#[inline]
pub(crate) fn wall_time() -> SystemTime {
    #[cfg(all(target_os = "linux", target_env = "musl"))]
    {
        use rustix::time::{ClockId, clock_gettime};
        let ts = clock_gettime(ClockId::Realtime);
        if let Some(now) = from_realtime(ts.tv_sec, ts.tv_nsec as u32) {
            return now;
        }
    }
    SystemTime::now()
}

#[cfg(all(target_os = "linux", any(test, target_env = "musl")))]
fn from_realtime(seconds: i64, nanos: u32) -> Option<SystemTime> {
    use std::time::{Duration, UNIX_EPOCH};
    if seconds < 0 {
        UNIX_EPOCH
            .checked_sub(Duration::from_secs(seconds.unsigned_abs()))?
            .checked_add(Duration::from_nanos(nanos.into()))
    } else {
        UNIX_EPOCH.checked_add(Duration::new(seconds as u64, nanos))
    }
}

// Linux Instant and rustix both read CLOCK_MONOTONIC. Read the raw clock
// first so the Instant anchor plus elapsed raw time is an upper bound.
// Preemption between the two only adds slack. Never use this estimate for
// scheduling, shared state or declaring expiry.
#[inline]
pub(super) fn deadline_reached(deadline: Instant) -> bool {
    #[cfg(all(target_os = "linux", target_env = "musl"))]
    {
        use rustix::time::{ClockId, Timespec, clock_gettime};
        use std::sync::OnceLock;
        static BASE: OnceLock<(Timespec, Instant)> = OnceLock::new();
        let &(raw, anchor) =
            BASE.get_or_init(|| (clock_gettime(ClockId::Monotonic), Instant::now()));
        let delta = clock_gettime(ClockId::Monotonic)
            .checked_sub(raw)
            .and_then(|ts| ts.try_into().ok());
        reached_since(deadline, anchor, delta, Instant::now)
    }
    #[cfg(not(all(target_os = "linux", target_env = "musl")))]
    {
        Instant::now() >= deadline
    }
}

// Clock values written to the mapping must have the same origin across fork
// and worker replacement. Never store a Rust Instant or use wall clock time.
#[cfg(target_os = "linux")]
pub(crate) fn origin() -> (Instant, u64) {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    let now = Instant::now();
    // SAFETY: ts is writable and CLOCK_MONOTONIC is defined on Linux.
    let result = unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut ts) };
    assert_eq!(result, 0, "CLOCK_MONOTONIC unavailable");
    (
        now,
        1 + ts.tv_sec as u64 * 1000 + ts.tv_nsec as u64 / 1_000_000,
    )
}

#[cfg(windows)]
pub(crate) fn origin() -> (Instant, u64) {
    use std::sync::OnceLock;
    use windows_sys::Win32::System::Performance::{
        QueryPerformanceCounter, QueryPerformanceFrequency,
    };

    // Use the same high-resolution counter as Instant. A GetTickCount64
    // calibration can shift probe deadlines by an entire timer tick when
    // another process takes over. Share one calibration across all groups.
    static ORIGIN: OnceLock<(Instant, u64)> = OnceLock::new();
    *ORIGIN.get_or_init(|| {
        let mut frequency = 0;
        // SAFETY: writable output storage remains live until the call returns.
        assert_ne!(unsafe { QueryPerformanceFrequency(&mut frequency) }, 0);
        // Select the shortest sample to avoid skew from a preempted worker.
        let (span, start, counter) = (0..3)
            .map(|_| {
                let mut counter = 0;
                let start = Instant::now();
                // SAFETY: the performance counter is written synchronously.
                assert_ne!(unsafe { QueryPerformanceCounter(&mut counter) }, 0);
                (start.elapsed(), start, counter)
            })
            .min_by_key(|&(span, _, _)| span)
            .unwrap();
        align_counter(start + span / 2, counter as u64, frequency as u64)
    })
}

#[cfg(windows)]
fn align_counter(sample: Instant, counter: u64, frequency: u64) -> (Instant, u64) {
    use std::time::Duration;
    // Align each process's anchor to the previous whole millisecond. A
    // caller adds elapsed whole milliseconds, and zero is the unset marker.
    let nanos = counter as u128 * 1_000_000_000 / frequency as u128;
    let fraction = Duration::from_nanos((nanos % 1_000_000) as u64);
    (sample - fraction, 1 + (nanos / 1_000_000) as u64)
}

#[cfg(all(test, windows))]
#[test]
fn independent_counter_samples_agree_at_the_same_deadline() {
    use std::time::Duration;
    let start = Instant::now();
    let deadline = start + Duration::from_millis(50);
    let anchor = |offset: u64| {
        // Simulate separate workers sampling a 10 MHz counter. The starting
        // count is deliberately large enough to overflow u64 nanosecond math.
        let sample = start + Duration::from_micros(offset);
        let (instant, millis) = align_counter(sample, 1_000_000_000_000 + offset * 10, 10_000_000);
        millis + deadline.duration_since(instant).as_millis() as u64
    };
    for offset in [0, 10, 998, 1_001, 15_500, 49_999] {
        assert_eq!(anchor(offset), 100_000_051);
    }
}

#[cfg(not(any(target_os = "linux", windows)))]
pub(crate) fn origin() -> (Instant, u64) {
    (Instant::now(), 1)
}

#[cfg(all(test, target_os = "linux"))]
#[test]
fn wall_time_preserves_nanoseconds_on_either_side_of_epoch() {
    use std::time::{Duration, UNIX_EPOCH};
    for (seconds, nanos, expected) in [
        (-2, 1, UNIX_EPOCH - Duration::new(1, 999_999_999)),
        (-1, 999_999_999, UNIX_EPOCH - Duration::from_nanos(1)),
        (0, 0, UNIX_EPOCH),
        (
            0,
            999_999_999,
            UNIX_EPOCH + Duration::from_nanos(999_999_999),
        ),
        (
            1_800_000_000,
            3,
            UNIX_EPOCH + Duration::new(1_800_000_000, 3),
        ),
    ] {
        assert_eq!(from_realtime(seconds, nanos), Some(expected));
    }
}

#[cfg(any(test, all(target_os = "linux", target_env = "musl")))]
fn reached_since(
    deadline: Instant,
    anchor: Instant,
    delta: Option<std::time::Duration>,
    now: impl FnOnce() -> Instant,
) -> bool {
    if delta.is_some_and(|d| d < deadline.saturating_duration_since(anchor)) {
        return false;
    }
    now() >= deadline
}

#[test]
fn deadline_fast_path_never_decides_expiry_from_an_upper_bound() {
    use std::time::Duration;
    let start = Instant::now();
    let due = start + Duration::from_secs(1);
    let one = Duration::from_secs(1);
    let early = one - Duration::from_nanos(1);
    for estimate in [None, Some(one), Some(one + one)] {
        assert!(!reached_since(due, start, estimate, || start + early));
        assert!(reached_since(due, start, estimate, || due));
    }
    assert!(reached_since(start, start, Some(Duration::ZERO), || start));
    assert!(!reached_since(due, start, Some(early), || panic!(
        "redundant clock read"
    )));
}
