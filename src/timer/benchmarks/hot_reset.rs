//! One fixed hot ID among seeded, untouched cold timers. Only the reset batch is
//! timed; setup, deadline generation, atomics/length checks and synthetic draining
//! are outside it. No per-operation clock sampling or tail-latency claims.
//!
//! Run `cargo test --release --lib timer::benchmarks::hot_reset::compare_hot_timer_resets -- --ignored --nocapture`.
//! `AEG_TIMER_HOT_SIZES=10000,50000,100000`, `AEG_TIMER_HOT_UPDATES=1000000`,
//! `AEG_TIMER_HOT_REPEATS=5`; optional `AEG_TIMER_HOT_WARMUP=1`. Present values
//! must be positive decimal integers (warmup accepts only 1).
//!
//! The primary comparison is production TimerService Wheel versus intrusive
//! RbTree, including their current reset behavior. The boxed LLRB is a separate
//! reference, never a proxy for production RB. Absolute scenarios use precomputed
//! Instants; relative_reset uses the same public reset(id, 30s) for both production
//! backends and an equivalent clock/add/reset_at wrapper for the LLRB reference.

use super::*;

// Keep the 30s hot timeout near the middle of background deadline order,
// rather than measuring only a near-minimum tree key among multi-hour timers.
const COLD_RANGE: u64 = 1 << 16;
const RELATIVE_DELAY: Duration = Duration::from_secs(30);
const BACKENDS: [Mode; 3] = [Mode::WheelBudgeted, Mode::IntrusiveRbTree, Mode::RbBudgeted];

#[derive(Clone, Copy, Debug)]
enum Scenario {
    SameDeadline,
    SameBucket,
    CrossBucket,
    CrossLevel,
    RelativeReset,
}

impl Scenario {
    const ALL: [Self; 5] = [
        Self::SameDeadline,
        Self::SameBucket,
        Self::CrossBucket,
        Self::CrossLevel,
        Self::RelativeReset,
    ];

    fn name(self) -> &'static str {
        match self {
            Self::SameDeadline => "same_deadline",
            Self::SameBucket => "same_bucket",
            Self::CrossBucket => "cross_bucket",
            Self::CrossLevel => "cross_level",
            Self::RelativeReset => "relative_reset",
        }
    }

    fn tick(self, update: usize) -> u64 {
        match self {
            Self::SameDeadline | Self::RelativeReset => 30_016,
            Self::SameBucket => 29_952 + 64 + (update % 128) as u64,
            Self::CrossBucket => 30_016 + 256 * (update % 128) as u64,
            Self::CrossLevel => [128, 30_016, 300_000, 20_000_000][update % 4],
        }
    }
}

struct TrialResult {
    wall: Duration,
    cpu: Option<Duration>,
}

fn cold_ticks(n: usize) -> Vec<u64> {
    // Restart the same generator for every size; all modes and every repeat
    // receive exactly these ticks, in exactly the same insertion order.
    let mut random = Random(SEED);
    (0..n).map(|_| 1 + random.next() % COLD_RANGE).collect()
}

fn owner(queue: &Queue) -> u64 {
    match queue {
        Queue::Production(service) => service.inner.owner,
        Queue::Rb(service) => service.inner.owner,
    }
}

fn hot_snapshot(queue: &Queue, id: TimerId, callback: &Callback, n: usize) -> u64 {
    assert_eq!(id.owner, owner(queue));
    match queue {
        Queue::Production(service) => {
            let state = service
                .inner
                .state
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            assert_eq!(state.wheel.next_sequence, n as u64, "no new IDs");
            let entry = state.wheel.entries.get(&id.sequence).expect("same hot ID");
            assert!(Arc::ptr_eq(&entry.task.callback, callback));
            assert_eq!(entry.task.interval, None);
            match state.wheel.backend {
                TimerBackend::Wheel => assert!(!entry.rb.linked),
                TimerBackend::RbTree => {
                    assert_eq!(entry.rb.linked, entry.bucket == READY + 1);
                    if entry.rb.linked {
                        assert_eq!(entry.previous, None);
                        assert_eq!(entry.next, None);
                    } else {
                        assert_eq!(entry.bucket, READY);
                    }
                }
            }
            entry.deadline
        }
        Queue::Rb(service) => {
            let state = service
                .inner
                .state
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            assert_eq!(state.next_sequence, n as u64, "no new IDs");
            let entry = state.entries.get(&id.sequence).expect("same hot ID");
            assert!(Arc::ptr_eq(&entry.task.callback, callback));
            assert_eq!(entry.task.interval, None);
            entry.deadline
        }
    }
}

fn relative_reset(queue: &Queue, id: TimerId, delay: Duration) -> bool {
    match queue {
        Queue::Production(service) => service.reset(id, delay),
        Queue::Rb(service) => {
            let deadline = Instant::now()
                .checked_add(delay)
                .ok_or(TimerError::OutOfRange)
                .expect("representable relative deadline");
            service.reset_at(id, deadline)
        }
    }
    .expect("valid hot reset")
}

#[cfg(target_os = "linux")]
fn thread_cpu_time() -> Option<Duration> {
    let mut time = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: time is a live, aligned, writable timespec, and the constant names
    // the calling thread's CPU clock. No pointers escape the synchronous call.
    let result = unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut time) };
    assert_eq!(
        result,
        0,
        "thread CPU clock: {}",
        std::io::Error::last_os_error()
    );
    Some(Duration::new(
        u64::try_from(time.tv_sec).expect("nonnegative CPU seconds"),
        u32::try_from(time.tv_nsec).expect("nonnegative CPU nanoseconds"),
    ))
}

#[cfg(not(target_os = "linux"))]
fn thread_cpu_time() -> Option<Duration> {
    None
}

fn drain_to(queue: &Queue, origin: Instant, cutoff: u64, n: usize) {
    let budget = DispatchBudget {
        max_duration: Duration::MAX,
        ..DispatchBudget::default()
    };
    for _ in 0..n.saturating_mul(LEVELS + 4).saturating_add(1024) {
        let stats = queue.dispatch_at(instant_at(origin, cutoff), budget);
        assert!(!stats.busy);
        assert!(stats.callbacks <= budget.max_callbacks);
        assert!(stats.maintenance <= budget.max_maintenance);
        if !stats.has_pending {
            return;
        }
    }
    panic!("hot-reset verification dispatch did not converge");
}

fn check_cutoff(
    queue: &Queue,
    origin: Instant,
    cutoff: u64,
    final_ticks: &[u64],
    hits: &[AtomicUsize],
) {
    drain_to(queue, origin, cutoff, final_ticks.len());
    let mut remaining = 0;
    for (sequence, &tick) in final_ticks.iter().enumerate() {
        let expected = usize::from(tick <= cutoff);
        assert_eq!(
            hits[sequence].load(Ordering::Relaxed),
            expected,
            "ID {sequence}, deadline {tick}, cutoff {cutoff}: early, missing or duplicate callback"
        );
        remaining += 1 - expected;
    }
    assert_eq!(queue.len(), remaining);
}

fn run_trial(cold: &[u64], updates: usize, scenario: Scenario, mode: Mode) -> TrialResult {
    assert!(!cold.is_empty());
    assert!(updates > 0);
    let n = cold.len();
    let hot_index = n / 2;
    let origin = Instant::now();
    let queue = Queue::new(mode, origin);
    let expected_owner = owner(&queue);
    let hits: Arc<Vec<AtomicUsize>> = Arc::new((0..n).map(|_| AtomicUsize::new(0)).collect());
    let seen = hits.clone();
    let cold_callback: Callback = Arc::new(move |id| {
        assert_eq!(id.owner, expected_owner, "callback retained original owner");
        seen[id.sequence as usize].fetch_add(1, Ordering::Relaxed);
    });
    let seen_hot = hits.clone();
    let hot_callback: Callback = Arc::new(move |id| {
        assert_eq!(
            id.owner, expected_owner,
            "hot callback retained original owner"
        );
        assert_eq!(
            id.sequence as usize, hot_index,
            "original hot ID in callback"
        );
        seen_hot[hot_index].fetch_add(1, Ordering::Relaxed);
    });
    let mut final_ticks = cold.to_vec();
    final_ticks[hot_index] = scenario.tick(0);
    let initial_deadlines: Vec<_> = final_ticks
        .iter()
        .map(|&tick| instant_at(origin, tick))
        .collect();
    // Materialize the complete absolute sequence outside the measured batch:
    // there is no modulo, clock read or Instant construction per absolute reset.
    let deadlines: Vec<_> = if matches!(scenario, Scenario::RelativeReset) {
        Vec::new()
    } else {
        (0..updates)
            .map(|update| instant_at(origin, scenario.tick(update)))
            .collect()
    };
    let mut ids = Vec::with_capacity(n);
    for (sequence, &deadline) in initial_deadlines.iter().enumerate() {
        let callback = if sequence == hot_index {
            &hot_callback
        } else {
            &cold_callback
        };
        let id = queue.schedule(deadline, None, callback.clone());
        assert_eq!(id.sequence as usize, sequence);
        ids.push(id);
    }
    assert_eq!(queue.len(), n);
    let hot = black_box(ids[hot_index]);
    assert_eq!(
        hot_snapshot(&queue, hot, &hot_callback, n),
        scenario.tick(0)
    );
    assert!(hits.iter().all(|hit| hit.load(Ordering::Relaxed) == 0));

    let input = black_box(deadlines.as_slice());
    let delay = black_box(RELATIVE_DELAY);
    let update_count = black_box(updates);
    let input_queue = black_box(&queue);
    let mut successes = 0usize;
    // Two CPU-clock reads for the entire batch, never per operation. CPU includes
    // the two outer wall-clock reads; setup and all correctness checks are out.
    let cpu_start = thread_cpu_time();
    let wall_start = Instant::now();
    if matches!(scenario, Scenario::RelativeReset) {
        for _ in 0..update_count {
            successes += usize::from(relative_reset(input_queue, hot, delay));
        }
    } else {
        for &deadline in input {
            successes += usize::from(input_queue.reset_at(hot, black_box(deadline)));
        }
    }
    let wall_end = Instant::now();
    let cpu_end = thread_cpu_time();
    let result = TrialResult {
        wall: wall_end.duration_since(wall_start),
        cpu: cpu_start
            .zip(cpu_end)
            .map(|(start, end)| end.checked_sub(start).expect("monotonic thread CPU clock")),
    };

    assert_eq!(
        black_box(successes),
        updates,
        "all resets kept the same hot ID"
    );
    assert_eq!(queue.len(), n);
    assert!(hits.iter().all(|hit| hit.load(Ordering::Relaxed) == 0));
    let final_hot_tick = hot_snapshot(&queue, hot, &hot_callback, n);
    if matches!(scenario, Scenario::RelativeReset) {
        // The real clock advances in this scenario. Read the actual stored tick
        // instead of pretending it has the absolute scenarios' fixed deadlines.
        let earliest = ceil_ticks((wall_start + RELATIVE_DELAY).duration_since(origin)).unwrap();
        let latest = ceil_ticks((wall_end + RELATIVE_DELAY).duration_since(origin)).unwrap();
        assert!((earliest..=latest).contains(&final_hot_tick));
    } else {
        assert_eq!(final_hot_tick, scenario.tick(updates - 1));
    }
    final_ticks[hot_index] = final_hot_tick;
    assert!(final_hot_tick > 0);
    check_cutoff(&queue, origin, final_hot_tick - 1, &final_ticks, &hits);
    assert_eq!(
        hits[hot_index].load(Ordering::Relaxed),
        0,
        "hot never early"
    );
    assert_eq!(hot_snapshot(&queue, hot, &hot_callback, n), final_hot_tick);
    check_cutoff(&queue, origin, final_hot_tick, &final_ticks, &hits);
    assert_eq!(
        hits[hot_index].load(Ordering::Relaxed),
        1,
        "hot exactly once"
    );
    let last_tick = *final_ticks.iter().max().unwrap();
    check_cutoff(&queue, origin, last_tick, &final_ticks, &hits);
    check_cutoff(&queue, origin, last_tick + 1, &final_ticks, &hits);
    assert_eq!(queue.len(), 0);
    assert!(hits.iter().all(|hit| hit.load(Ordering::Relaxed) == 1));
    result
}

fn parse_positive(value: &str) -> Option<usize> {
    if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    value.parse().ok().filter(|&number| number > 0)
}

fn parse_sizes(value: &str) -> Option<Vec<usize>> {
    value
        .split(',')
        .map(|size| parse_positive(size.trim()))
        .collect()
}

fn env_value(name: &str) -> Option<String> {
    match std::env::var(name) {
        Ok(value) => Some(value),
        Err(std::env::VarError::NotPresent) => None,
        Err(error) => panic!("{name}: {error}"),
    }
}

fn positive_setting(name: &str, default: usize) -> usize {
    env_value(name).map_or(default, |value| {
        parse_positive(&value)
            .unwrap_or_else(|| panic!("{name} must be a positive decimal integer"))
    })
}

#[test]
fn fixed_hot_id_resets_preserve_identity_callbacks_and_deadlines() {
    for n in [1, 257] {
        let cold = cold_ticks(n);
        for scenario in Scenario::ALL {
            for mode in BACKENDS {
                black_box(run_trial(&cold, 1_000, scenario, mode));
            }
        }
    }
}

#[test]
fn absolute_patterns_cover_the_intended_wheel_buckets() {
    for &scenario in &Scenario::ALL[..4] {
        let origin = Instant::now();
        let service = TimerService::with_origin(origin);
        let hot = service
            .schedule(instant_at(origin, scenario.tick(0)), None, Arc::new(|_| {}))
            .unwrap();
        for update in 0..256 {
            let tick = scenario.tick(update);
            let (level, slot) = match scenario {
                Scenario::SameDeadline | Scenario::SameBucket => (1, 117),
                Scenario::CrossBucket => (1, 117 + update % 128),
                Scenario::CrossLevel => [(0, 128), (1, 117), (2, 4), (3, 1)][update % 4],
                Scenario::RelativeReset => unreachable!(),
            };
            assert!(service.reset_at(hot, instant_at(origin, tick)).unwrap());
            let state = service
                .inner
                .state
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            let entry = &state.wheel.entries[&hot.sequence];
            assert_eq!(entry.deadline, tick);
            assert_eq!(
                entry.bucket,
                level * SLOTS + slot,
                "{scenario:?}, update {update}"
            );
        }
    }
    assert_eq!(Scenario::SameDeadline.tick(255), 30_016);
    assert_ne!(Scenario::SameBucket.tick(0), Scenario::SameBucket.tick(1));
}

#[test]
fn configuration_requires_nonzero_decimal_values() {
    assert_eq!(parse_sizes("1, 257,100000"), Some(vec![1, 257, 100_000]));
    assert_eq!(parse_positive("1000000"), Some(1_000_000));
    for value in ["", "0", "-1", "+1", "1.0", " 1", "1 ", "no"] {
        assert_eq!(parse_positive(value), None, "{value:?}");
    }
    for value in ["", "0", "1,0", "1,", ",1", "1,,2", "-1"] {
        assert_eq!(parse_sizes(value), None, "{value:?}");
    }
    assert_eq!(parse_positive(&format!("{}0", usize::MAX)), None);
}

#[test]
#[ignore = "release-mode fixed-hot-ID reset microbenchmark; no per-op latency sampling"]
#[allow(
    clippy::assertions_on_constants,
    reason = "Refuse accidental debug-profile measurements of this ignored benchmark"
)]
fn compare_hot_timer_resets() {
    assert!(!cfg!(debug_assertions), "run this benchmark with --release");
    let sizes = env_value("AEG_TIMER_HOT_SIZES")
        .map(|value| {
            parse_sizes(&value)
                .expect("AEG_TIMER_HOT_SIZES must be comma-separated positive integers")
        })
        .unwrap_or_else(|| vec![10_000, 50_000, 100_000]);
    let updates = positive_setting("AEG_TIMER_HOT_UPDATES", 1_000_000);
    let repeats = positive_setting("AEG_TIMER_HOT_REPEATS", 5);
    let warmup = env_value("AEG_TIMER_HOT_WARMUP").is_some_and(|value| {
        assert_eq!(
            value, "1",
            "AEG_TIMER_HOT_WARMUP accepts only 1 when present"
        );
        true
    });
    println!(
        "# fixed hot ID=n/2 for every update; n-1 untouched cold timers; seed={SEED:#x}; cold uniform 1..={COLD_RANGE}ms"
    );
    println!(
        "# primary=production TimerService wheel_budgeted vs intrusive_rbtree; llrb_budgeted=boxed reference only; current reset behavior, no benchmark-specific optimization"
    );
    println!(
        "# first four scenarios=fixed absolute reset_at with precomputed Instants; relative_reset=same public reset(id,30s) for production backends, equivalent LLRB now()+30s/reset_at wrapper"
    );
    println!(
        "# batch-only timings, no per-operation samples/P99/network; updates_per_sec / 1e6 = M updates/s; setup/checks excluded"
    );
    println!(
        "# Linux thread CPU clock read once before/after batch; CPU includes two wall-clock reads; non-Linux CPU fields empty; backend order rotates per repeat"
    );
    println!(
        "scenario,n,updates,repeat,backend,wall_us,ns_per_update,updates_per_sec,cpu_us,cpu_ns_per_update"
    );
    for n in sizes {
        let cold = cold_ticks(n);
        if warmup {
            for scenario in Scenario::ALL {
                for mode in BACKENDS {
                    black_box(run_trial(&cold, updates, scenario, mode));
                }
            }
        }
        for repeat in 0..repeats {
            for scenario in Scenario::ALL {
                for order in 0..BACKENDS.len() {
                    let mode = BACKENDS[(order + repeat) % BACKENDS.len()];
                    let result = run_trial(&cold, updates, scenario, mode);
                    let cpu_us = result
                        .cpu
                        .map_or_else(String::new, |cpu| format!("{:.3}", cpu.as_secs_f64() * 1e6));
                    let cpu_ns = result.cpu.map_or_else(String::new, |cpu| {
                        format!("{:.3}", cpu.as_secs_f64() * 1e9 / updates as f64)
                    });
                    println!(
                        "{},{},{},{},{},{:.3},{:.3},{:.3},{},{}",
                        scenario.name(),
                        n,
                        updates,
                        repeat + 1,
                        mode.name(),
                        result.wall.as_secs_f64() * 1e6,
                        result.wall.as_secs_f64() * 1e9 / updates as f64,
                        updates as f64 / result.wall.as_secs_f64(),
                        cpu_us,
                        cpu_ns
                    );
                }
            }
        }
    }
}
