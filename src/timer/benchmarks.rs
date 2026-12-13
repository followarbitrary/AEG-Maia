//! Reproducible, service-level queue microbenchmark; no sockets or HTTP workload.
//!
//! Run in release mode (the test is ignored during normal correctness runs):
//! `cargo test --release --lib timer::benchmarks::compare_timer_queues -- --ignored --nocapture`
//! `AEG_TIMER_BENCH_SIZES=10000,100000` and `AEG_TIMER_BENCH_REPEATS=3` are defaults.
//! Optional `AEG_TIMER_BENCH_WARMUP=1` runs an unreported trial before each size.
//! Each reported repeat rotates backend order to reduce systematic order bias.
//! Both wheel modes use the current occupancy bitmap implementation; the
//! unbounded-maintenance mode is not the historical full-bucket-scanning wheel.
//!
//! The primary comparison uses the same production TimerService with its Wheel
//! and intrusive RbTree backends: shared event storage, Mutex, HashMap ID index,
//! Arc callbacks, dispatch guard, and ceiling millisecond deadlines. The separate
//! llrb_budgeted mode is only a boxed safe-Rust LLRB reference, not production RB.
//! The shared callback performs one relaxed atomic increment for its timer ID.
//! No sleeps, actual deadline waits, network traffic, or HTTP latency are measured.
//! Synthetic dispatch cutoffs make the same deadlines/operations reproducible.
//!
//! Maintenance units are backend-specific: wheel bucket moves / READY insertion
//! versus RB due-node removal. They are NOT normalized CPU work. RB has no wheel
//! cascade: due nodes remain ordered until selected for a callback.
//! All modes retain the same 64-callback cap. Only the unbounded-maintenance
//! wheel disables maintenance/time limits, isolating the new maintenance budget.
//! Budgets are cooperative, not hard real-time bounds. Compare wall-time samples
//! and identical operation results, not maintenance ratios or HTTP P99 claims.

use super::*;
use std::hint::black_box;
use std::sync::atomic::AtomicUsize;

mod hot_reset;
mod rbtree;
use rbtree::RbTree;

struct RbEntry {
    deadline: u64,
    task: Task,
}

struct RbState {
    origin: Instant,
    observed: u64,
    next_sequence: u64,
    closed: bool,
    tree: RbTree<(u64, u64), ()>,
    entries: HashMap<u64, RbEntry>,
}

impl RbState {
    fn deadline_tick(&self, deadline: Instant) -> Result<u64, TimerError> {
        let tick = ceil_ticks(deadline.saturating_duration_since(self.origin))?;
        self.origin
            .checked_add(Duration::from_millis(tick))
            .ok_or(TimerError::OutOfRange)?;
        Ok(tick.max(self.observed))
    }

    fn has_pending(&self) -> bool {
        self.tree
            .first()
            .is_some_and(|(&(deadline, _), _)| deadline <= self.observed)
    }
}

struct RbInner {
    owner: u64,
    state: Mutex<RbState>,
    dispatching: AtomicBool,
}

/// Boxed LLRB reference only, not the production intrusive RbTree backend. Retains
/// synchronization and ID/callback ownership overhead instead of a naked tree.
#[derive(Clone)]
struct RbService {
    inner: Arc<RbInner>,
}

impl RbService {
    fn with_origin(origin: Instant) -> Self {
        let owner = NEXT_OWNER
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
            .expect("timer service IDs exhausted");
        Self {
            inner: Arc::new(RbInner {
                owner,
                state: Mutex::new(RbState {
                    origin,
                    observed: 0,
                    next_sequence: 0,
                    closed: false,
                    tree: RbTree::new(),
                    entries: HashMap::new(),
                }),
                dispatching: AtomicBool::new(false),
            }),
        }
    }

    fn schedule(
        &self,
        deadline: Instant,
        interval: Option<u64>,
        callback: Callback,
    ) -> Result<TimerId, TimerError> {
        let mut state = self.inner.state.lock().unwrap_or_else(|p| p.into_inner());
        if state.closed {
            return Err(TimerError::Closed);
        }
        let tick = state.deadline_tick(deadline)?;
        let sequence = state.next_sequence;
        state.next_sequence = sequence.checked_add(1).expect("timer IDs exhausted");
        state.entries.insert(
            sequence,
            RbEntry {
                deadline: tick,
                task: Task { callback, interval },
            },
        );
        state.tree.insert((tick, sequence), ());
        Ok(TimerId {
            owner: self.inner.owner,
            sequence,
        })
    }

    fn cancel(&self, id: TimerId) -> bool {
        if id.owner != self.inner.owner {
            return false;
        }
        let removed = {
            let mut state = self.inner.state.lock().unwrap_or_else(|p| p.into_inner());
            let removed = state.entries.remove(&id.sequence);
            if let Some(entry) = removed.as_ref() {
                state
                    .tree
                    .remove(&(entry.deadline, id.sequence))
                    .expect("RB ID index invariant");
            }
            removed
        };
        removed.is_some()
    }

    fn reset_at(&self, id: TimerId, deadline: Instant) -> Result<bool, TimerError> {
        let mut state = self.inner.state.lock().unwrap_or_else(|p| p.into_inner());
        if state.closed {
            return Err(TimerError::Closed);
        }
        if id.owner != self.inner.owner {
            return Ok(false);
        }
        let tick = state.deadline_tick(deadline)?;
        let Some(entry) = state.entries.get_mut(&id.sequence) else {
            return Ok(false);
        };
        let old_deadline = std::mem::replace(&mut entry.deadline, tick);
        state
            .tree
            .remove(&(old_deadline, id.sequence))
            .expect("RB ID index invariant");
        state.tree.insert((tick, id.sequence), ());
        Ok(true)
    }

    fn len(&self) -> usize {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .entries
            .len()
    }

    fn dispatch_at(&self, now: Instant, budget: DispatchBudget) -> DispatchStats {
        let started = Instant::now();
        if self
            .inner
            .dispatching
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .is_err()
        {
            return DispatchStats {
                busy: true,
                elapsed: started.elapsed(),
                ..DispatchStats::default()
            };
        }
        struct Guard<'a>(&'a AtomicBool);
        impl Drop for Guard<'_> {
            fn drop(&mut self) {
                self.0.store(false, Ordering::Release);
            }
        }
        let _guard = Guard(&self.inner.dispatching);
        {
            let mut state = self.inner.state.lock().unwrap_or_else(|p| p.into_inner());
            if state.closed {
                return DispatchStats {
                    elapsed: started.elapsed(),
                    ..DispatchStats::default()
                };
            }
            let target = u64::try_from(now.saturating_duration_since(state.origin).as_millis())
                .unwrap_or(u64::MAX);
            state.observed = state.observed.max(target);
        }
        let mut stats = DispatchStats::default();
        while stats.callbacks < budget.max_callbacks
            && stats.maintenance < budget.max_maintenance
            && started.elapsed() < budget.max_duration
        {
            let (id, task) = {
                let mut state = self.inner.state.lock().unwrap_or_else(|p| p.into_inner());
                if !state.has_pending() {
                    break;
                }
                let ((deadline, sequence), ()) = state.tree.pop_first().unwrap();
                let entry = state
                    .entries
                    .remove(&sequence)
                    .expect("RB ID index invariant");
                stats.maintenance += 1;
                if let Some(interval) = entry.task.interval {
                    let periods = (state.observed - deadline) as u128 / interval as u128 + 1;
                    let next = deadline as u128 + periods * interval as u128;
                    if let Ok(next) = u64::try_from(next) {
                        if state
                            .origin
                            .checked_add(Duration::from_millis(next))
                            .is_some()
                        {
                            state.entries.insert(
                                sequence,
                                RbEntry {
                                    deadline: next,
                                    task: Task {
                                        callback: entry.task.callback.clone(),
                                        interval: Some(interval),
                                    },
                                },
                            );
                            state.tree.insert((next, sequence), ());
                        }
                    }
                }
                (
                    TimerId {
                        owner: self.inner.owner,
                        sequence,
                    },
                    entry.task,
                )
            };
            (task.callback)(id);
            stats.callbacks += 1;
        }
        stats.has_pending = self
            .inner
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .has_pending();
        stats.elapsed = started.elapsed();
        stats
    }
}

#[derive(Clone, Copy)]
enum Mode {
    WheelUnboundedMaintenance,
    WheelBudgeted,
    IntrusiveRbTree,
    RbBudgeted,
}

impl Mode {
    const ALL: [Self; 4] = [
        Self::WheelUnboundedMaintenance,
        Self::WheelBudgeted,
        Self::IntrusiveRbTree,
        Self::RbBudgeted,
    ];

    fn name(self) -> &'static str {
        match self {
            Self::WheelUnboundedMaintenance => "wheel_unbounded_maintenance",
            Self::WheelBudgeted => "wheel_budgeted",
            Self::IntrusiveRbTree => "intrusive_rbtree",
            Self::RbBudgeted => "llrb_budgeted",
        }
    }

    fn budget(self) -> DispatchBudget {
        match self {
            Self::WheelUnboundedMaintenance => DispatchBudget {
                max_maintenance: usize::MAX,
                max_callbacks: DispatchBudget::default().max_callbacks,
                max_duration: Duration::MAX,
            },
            _ => DispatchBudget::default(),
        }
    }
}

enum Queue {
    Production(TimerService),
    Rb(RbService),
}

impl Queue {
    fn new(mode: Mode, origin: Instant) -> Self {
        match mode {
            Mode::RbBudgeted => Self::Rb(RbService::with_origin(origin)),
            Mode::IntrusiveRbTree => Self::Production(TimerService::with_origin_backend(
                origin,
                TimerBackend::RbTree,
            )),
            _ => Self::Production(TimerService::with_origin_backend(
                origin,
                TimerBackend::Wheel,
            )),
        }
    }

    fn schedule(&self, deadline: Instant, interval: Option<u64>, callback: Callback) -> TimerId {
        match self {
            Self::Production(service) => service.schedule(deadline, interval, callback),
            Self::Rb(service) => service.schedule(deadline, interval, callback),
        }
        .unwrap()
    }

    fn cancel(&self, id: TimerId) -> bool {
        match self {
            Self::Production(service) => service.cancel(id),
            Self::Rb(service) => service.cancel(id),
        }
    }

    fn reset_at(&self, id: TimerId, deadline: Instant) -> bool {
        match self {
            Self::Production(service) => service.reset_at(id, deadline),
            Self::Rb(service) => service.reset_at(id, deadline),
        }
        .unwrap()
    }

    fn len(&self) -> usize {
        match self {
            Self::Production(service) => service.len(),
            Self::Rb(service) => service.len(),
        }
    }

    fn dispatch_at(&self, now: Instant, budget: DispatchBudget) -> DispatchStats {
        match self {
            Self::Production(service) => service.dispatch_with_budget_at(now, budget),
            Self::Rb(service) => service.dispatch_at(now, budget),
        }
    }
}

struct Random(u64);
impl Random {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
}

#[derive(Clone, Copy)]
enum Operation {
    Cancel(usize),
    Reset(usize, u64),
}

struct Workload {
    name: &'static str,
    deadlines: Vec<u64>,
    intervals: Vec<Option<u64>>,
    operations: Vec<Operation>,
    phases: Vec<(&'static str, u64)>,
}

const SEED: u64 = 0x6d61_6961_7469_6d65;

fn workloads(n: usize) -> Vec<Workload> {
    let mut random = Random(SEED);
    // Randomized insertion order and uniform deadline distribution, fixed seed.
    let uniform: Vec<_> = (0..n).map(|_| 1 + random.next() % 1_000_000).collect();
    let phases = vec![
        ("quarter", 250_000),
        ("half", 500_000),
        ("three_quarters", 750_000),
        ("drain", 1_000_000),
    ];
    let mut operations = Vec::with_capacity(n * 2);
    for _ in 0..n * 2 {
        let index = (random.next() % n as u64) as usize;
        operations.push(if random.next() % 3 == 0 {
            Operation::Cancel(index)
        } else {
            Operation::Reset(index, 1 + random.next() % 1_000_000)
        });
    }
    vec![
        Workload {
            name: "uniform_spread",
            deadlines: uniform.clone(),
            intervals: vec![None; n],
            operations: vec![],
            phases: phases.clone(),
        },
        Workload {
            name: "cancel_reset_churn",
            deadlines: uniform,
            intervals: vec![None; n],
            operations,
            phases,
        },
        Workload {
            name: "coarse_boundary_not_due",
            deadlines: (0..n).map(|_| 65_537 + random.next() % 255).collect(),
            intervals: vec![None; n],
            operations: vec![],
            phases: vec![("cascade_only", 65_536), ("drain", 65_791)],
        },
        Workload {
            name: "concentrated_expiry",
            deadlines: vec![65_536; n],
            intervals: vec![None; n],
            operations: vec![],
            phases: vec![("drain", 65_536)],
        },
        Workload {
            name: "long_pause",
            deadlines: (0..n).map(|_| 1 + random.next() % 86_400_000).collect(),
            intervals: (0..n)
                .map(|index| if index % 8 == 0 { Some(1_000) } else { None })
                .collect(),
            operations: vec![],
            // Seven-day pause: missed periods must coalesce to one callback.
            phases: vec![
                ("resume_after_7d", 604_800_000),
                ("next_period", 604_801_000),
            ],
        },
    ]
}

fn instant_at(origin: Instant, tick: u64) -> Instant {
    origin.checked_add(Duration::from_millis(tick)).unwrap()
}

fn deadline_at(origin: Instant, ceil_tick: u64) -> Instant {
    // Exercise ceiling rather than silently relying only on integral deadlines.
    origin
        .checked_add(Duration::from_micros(ceil_tick * 1_000 - 250))
        .unwrap()
}

struct PhaseResult {
    phase: &'static str,
    enqueue: Duration,
    churn: Duration,
    drain: Duration,
    samples: Vec<Duration>,
    callbacks: usize,
    maintenance: usize,
    remaining: usize,
}

fn run_workload(work: &Workload, mode: Mode) -> Vec<PhaseResult> {
    let n = work.deadlines.len();
    let origin = Instant::now();
    let queue = Queue::new(mode, origin);
    let hits: Arc<Vec<AtomicUsize>> = Arc::new((0..n).map(|_| AtomicUsize::new(0)).collect());
    let seen = hits.clone();
    let callback: Callback = Arc::new(move |id| {
        seen[id.sequence as usize].fetch_add(1, Ordering::Relaxed);
    });
    let mut ids = Vec::with_capacity(n);
    let started = Instant::now();
    for (index, &tick) in work.deadlines.iter().enumerate() {
        ids.push(queue.schedule(
            deadline_at(origin, tick),
            work.intervals[index],
            callback.clone(),
        ));
    }
    let enqueue = started.elapsed();
    assert_eq!(queue.len(), n);
    for (sequence, id) in ids.iter().enumerate() {
        assert_eq!(id.sequence as usize, sequence);
    }

    let mut deadlines = work.deadlines.clone();
    let mut active = vec![true; n];
    let mut expected_outcomes = Vec::with_capacity(work.operations.len());
    for &operation in &work.operations {
        let outcome = match operation {
            Operation::Cancel(index) => {
                let old = active[index];
                active[index] = false;
                old
            }
            Operation::Reset(index, tick) => {
                if active[index] {
                    deadlines[index] = tick;
                }
                active[index]
            }
        };
        expected_outcomes.push(outcome);
    }
    let mut actual_outcomes = Vec::with_capacity(work.operations.len());
    let started = Instant::now();
    for &operation in &work.operations {
        actual_outcomes.push(match operation {
            Operation::Cancel(index) => queue.cancel(black_box(ids[index])),
            Operation::Reset(index, tick) => {
                queue.reset_at(black_box(ids[index]), deadline_at(origin, tick))
            }
        });
    }
    let churn = started.elapsed();
    assert_eq!(
        actual_outcomes,
        expected_outcomes,
        "{} {} churn outcomes",
        work.name,
        mode.name()
    );
    assert_eq!(queue.len(), active.iter().filter(|&&live| live).count());

    let budget = mode.budget();
    let mut expected_hits = vec![0; n];
    let mut results = Vec::new();
    for &(phase, now) in &work.phases {
        let mut expected_callbacks = 0;
        for index in 0..n {
            if active[index] && deadlines[index] <= now {
                expected_hits[index] += 1;
                expected_callbacks += 1;
                if let Some(interval) = work.intervals[index] {
                    deadlines[index] += ((now - deadlines[index]) / interval + 1) * interval;
                } else {
                    active[index] = false;
                }
            }
        }
        let mut samples = Vec::with_capacity(n / 32 + 16);
        let mut callbacks = 0;
        let mut maintenance = 0;
        let cutoff = instant_at(origin, now);
        let started = Instant::now();
        loop {
            let call_started = Instant::now();
            let stats = black_box(queue.dispatch_at(cutoff, budget));
            samples.push(call_started.elapsed());
            assert!(!stats.busy);
            assert!(stats.callbacks <= budget.max_callbacks);
            assert!(stats.maintenance <= budget.max_maintenance);
            callbacks += stats.callbacks;
            maintenance += stats.maintenance;
            if !stats.has_pending {
                break;
            }
            assert!(
                samples.len() < n.saturating_mul(32).saturating_add(1024),
                "dispatch failed to converge"
            );
        }
        let drain = started.elapsed();
        assert_eq!(
            callbacks,
            expected_callbacks,
            "{} {} {} callback total",
            work.name,
            phase,
            mode.name()
        );
        for (index, count) in expected_hits.iter().enumerate() {
            assert_eq!(
                hits[index].load(Ordering::Relaxed),
                *count,
                "{} {} {} timer {}",
                work.name,
                phase,
                mode.name(),
                index
            );
        }
        let remaining = active.iter().filter(|&&live| live).count();
        assert_eq!(queue.len(), remaining, "{} {} remaining", work.name, phase);
        if phase == "cascade_only" {
            assert_eq!(
                callbacks, 0,
                "coarse boundary must not fire callbacks early"
            );
            assert_eq!(remaining, n);
        }
        samples.sort_unstable();
        results.push(PhaseResult {
            phase,
            enqueue,
            churn,
            drain,
            samples,
            callbacks,
            maintenance,
            remaining,
        });
    }
    results
}

fn percentile(samples: &[Duration], percentile: usize) -> Duration {
    samples[(samples.len() * percentile).div_ceil(100).saturating_sub(1)]
}

fn positive_env(name: &str, default: usize) -> usize {
    match std::env::var(name) {
        Ok(value) => value
            .parse::<usize>()
            .ok()
            .filter(|&value| value > 0)
            .unwrap_or_else(|| panic!("{name} must be a positive integer")),
        Err(std::env::VarError::NotPresent) => default,
        Err(error) => panic!("{name}: {error}"),
    }
}

#[test]
fn benchmark_modes_use_the_selected_production_backends() {
    let origin = Instant::now();
    for (mode, backend) in [
        (Mode::WheelUnboundedMaintenance, TimerBackend::Wheel),
        (Mode::WheelBudgeted, TimerBackend::Wheel),
        (Mode::IntrusiveRbTree, TimerBackend::RbTree),
    ] {
        let Queue::Production(service) = Queue::new(mode, origin) else {
            panic!("{} must use production TimerService", mode.name());
        };
        assert_eq!(service.backend(), backend, "{}", mode.name());
    }
    assert!(matches!(Queue::new(Mode::RbBudgeted, origin), Queue::Rb(_)));
}

#[test]
fn service_level_workloads_match_independent_model() {
    for work in workloads(257) {
        for mode in Mode::ALL {
            run_workload(&work, mode);
        }
    }
}

#[test]
fn rb_service_rejects_foreign_ids_and_never_fires_before_ceil_tick() {
    let origin = Instant::now();
    let service = RbService::with_origin(origin);
    let foreign = RbService::with_origin(origin);
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let id = service
        .schedule(
            origin + Duration::from_micros(1),
            None,
            Arc::new(move |_| {
                seen.fetch_add(1, Ordering::Relaxed);
            }),
        )
        .unwrap();
    assert!(!foreign.cancel(id));
    assert!(!foreign.reset_at(id, origin).unwrap());
    assert_eq!(
        service
            .dispatch_at(
                origin + Duration::from_micros(999),
                DispatchBudget::default()
            )
            .callbacks,
        0
    );
    assert_eq!(
        service
            .dispatch_at(
                instant_at(origin, 1),
                DispatchBudget {
                    max_duration: Duration::MAX,
                    ..DispatchBudget::default()
                },
            )
            .callbacks,
        1
    );
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert!(!service.cancel(id));
    assert_eq!(service.len(), 0);
}

#[test]
#[ignore = "release-mode service queue microbenchmark; not an HTTP latency benchmark"]
fn compare_timer_queues() {
    let sizes =
        std::env::var("AEG_TIMER_BENCH_SIZES").unwrap_or_else(|_| "10000,100000".to_owned());
    let sizes: Vec<usize> = sizes
        .split(',')
        .map(|size| {
            size.trim()
                .parse::<usize>()
                .ok()
                .filter(|&n| n > 0)
                .expect("AEG_TIMER_BENCH_SIZES must be comma-separated positive integers")
        })
        .collect();
    let repeats = positive_env("AEG_TIMER_BENCH_REPEATS", 3);
    let warmup = std::env::var("AEG_TIMER_BENCH_WARMUP").is_ok_and(|value| value == "1");
    println!(
        "# service-level queue microbenchmark; no network/HTTP; synthetic cutoffs; seed={SEED:#x}"
    );
    println!(
        "# bounded=256 maintenance/64 callbacks/1ms soft wall time; unbounded_maintenance=unlimited maintenance/time, same 64-callback cap"
    );
    println!(
        "# both wheel modes use the current occupancy bitmap, not the historical full-bucket scan"
    );
    println!(
        "# primary=production TimerService wheel_budgeted vs intrusive_rbtree; llrb_budgeted=boxed reference only"
    );
    println!(
        "# maintenance=wheel node moves versus RB due removals (NOT equal CPU units); callbacks=one atomic ID counter increment"
    );
    println!(
        "# samples=external single-dispatch wall occupancy, nearest-rank percentiles; drain includes driver bookkeeping/count assertions, excludes per-ID/model validation"
    );
    println!(
        "# enqueue/churn repeated on phase rows for the same trial, not additional operations; each phase verifies every ID count and remaining length"
    );
    println!(
        "scenario,n,repeat,mode,phase,enqueue_us,churn_ops,churn_us,dispatch_calls,dispatch_p50_us,dispatch_p95_us,dispatch_p99_us,dispatch_max_us,drain_us,callbacks,maintenance,remaining"
    );
    for n in sizes {
        let work = workloads(n);
        if warmup {
            for workload in &work {
                for mode in Mode::ALL {
                    black_box(run_workload(workload, mode));
                }
            }
        }
        for repeat in 0..repeats {
            for workload in &work {
                for order in 0..Mode::ALL.len() {
                    let mode = Mode::ALL[(order + repeat) % Mode::ALL.len()];
                    for result in run_workload(workload, mode) {
                        println!(
                            "{},{},{},{},{},{:.3},{},{:.3},{},{:.3},{:.3},{:.3},{:.3},{:.3},{},{},{}",
                            workload.name,
                            n,
                            repeat + 1,
                            mode.name(),
                            result.phase,
                            result.enqueue.as_secs_f64() * 1e6,
                            workload.operations.len(),
                            result.churn.as_secs_f64() * 1e6,
                            result.samples.len(),
                            percentile(&result.samples, 50).as_secs_f64() * 1e6,
                            percentile(&result.samples, 95).as_secs_f64() * 1e6,
                            percentile(&result.samples, 99).as_secs_f64() * 1e6,
                            result.samples.last().unwrap().as_secs_f64() * 1e6,
                            result.drain.as_secs_f64() * 1e6,
                            result.callbacks,
                            result.maintenance,
                            result.remaining
                        );
                    }
                }
            }
        }
    }
}
