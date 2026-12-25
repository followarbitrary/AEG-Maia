//! Process-local, cooperatively driven timers with intrusive wheel and red-black queues.
//!
//! The master supervisor and each post-fork worker own private `TimerService`s,
//! driven on their event-loop thread. Timer state is never shared across processes.
//! Standalone users must call [`TimerService::dispatch`] themselves. No thread, OS
//! timer, async runtime, wall clock, or cross-worker state is involved.
//!
//! ```
//! use aeg_maia::timer::TimerService;
//! use std::sync::{Arc, atomic::{AtomicUsize, Ordering}};
//! use std::time::Duration;
//!
//! let timers = TimerService::new();
//! let calls = Arc::new(AtomicUsize::new(0));
//! let observed = calls.clone();
//! let id = timers.schedule_once(Duration::ZERO, move |_| {
//!     observed.fetch_add(1, Ordering::Relaxed);
//! })?;
//! assert_eq!(calls.load(Ordering::Relaxed), 0); // never called inline
//! // An embedding event loop calls timers.dispatch(budget) after waiting for
//! // timers.next_timeout(max_wait). Workers already do this for ctx.timers.
//! assert!(timers.cancel(id));
//! timers.shutdown();
//! # Ok::<(), aeg_maia::timer::TimerError>(())
//! ```

use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

mod rbtree;

const LEVELS: usize = 8;
const SLOTS: usize = 256;
const READY: usize = LEVELS * SLOTS;
const TICK: Duration = Duration::from_millis(1);
static NEXT_OWNER: AtomicU64 = AtomicU64::new(1);

// Only uniqueness matters. The checked CAS keeps exhaustion permanent without
// relying on try_update, which is newer than the minimum supported Rust.
fn allocate_owner(next: &AtomicU64) -> u64 {
    let mut id = next.load(Ordering::Relaxed);
    loop {
        let successor = id.checked_add(1).expect("timer service IDs exhausted");
        match next.compare_exchange_weak(id, successor, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => return id,
            Err(observed) => id = observed,
        }
    }
}

/// Pending-deadline index. Both backends share timer identities and dispatch semantics.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum TimerBackend {
    /// Eight-level hierarchical timing wheel (the default).
    #[default]
    #[serde(rename = "wheel")]
    Wheel,
    /// Intrusive red-black tree ordered by deadline and stable timer identity.
    #[serde(rename = "rbtree")]
    RbTree,
}

impl<'de> Deserialize<'de> for TimerBackend {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        // Deriving enum Deserialize would also accept externally tagged tables.
        // Configuration intentionally accepts only these two string values.
        match String::deserialize(deserializer)?.as_str() {
            "wheel" => Ok(Self::Wheel),
            "rbtree" => Ok(Self::RbTree),
            value => Err(serde::de::Error::unknown_variant(
                value,
                &["wheel", "rbtree"],
            )),
        }
    }
}

/// Independent work limits for one cooperative event-loop turn.
///
/// Maintenance counts each event moved between wheel buckets or into the ready
/// queue. For the tree, each due event removed into READY is one unit; internal
/// rotations are part of that unit. Callback execution has its own count.
/// `max_duration` is a soft total
/// wall-time limit checked before each node move and callback; it cannot preempt
/// a callback, capture destructor, OS scheduling, or mutex wait already in progress.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DispatchBudget {
    pub max_maintenance: usize,
    pub max_callbacks: usize,
    pub max_duration: Duration,
}

impl Default for DispatchBudget {
    fn default() -> Self {
        Self {
            max_maintenance: 256,
            max_callbacks: 64,
            max_duration: Duration::from_millis(1),
        }
    }
}

/// Work performed by a dispatch. Counts do not exceed their respective budgets.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct DispatchStats {
    pub maintenance: usize,
    pub callbacks: usize,
    /// Ready callbacks or unfinished maintenance at the observed time cutoff.
    /// This is a snapshot, not a promise that no new work can arrive afterward.
    pub has_pending: bool,
    /// Another (possibly recursive) dispatch owns the service; no work was done.
    /// When true, `has_pending` is not sampled.
    pub busy: bool,
    pub elapsed: Duration,
}

/// Opaque, non-reused identity, valid only on the service that created it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TimerId {
    owner: u64,
    sequence: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimerError {
    /// The deadline/interval cannot be represented by the wheel or monotonic clock.
    OutOfRange,
    /// Periodic timers require a strictly positive interval.
    ZeroInterval,
    /// Shutdown is permanent; this service no longer accepts timers or resets.
    Closed,
}

impl fmt::Display for TimerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::OutOfRange => "timer deadline or interval is out of range",
            Self::ZeroInterval => "timer interval must be greater than zero",
            Self::Closed => "timer service is closed",
        })
    }
}
impl std::error::Error for TimerError {}

type Callback = Arc<dyn Fn(TimerId) + Send + Sync>;

struct Task {
    callback: Callback,
    interval: Option<u64>,
}

#[derive(Default, Clone, Copy)]
struct Bucket {
    head: Option<u64>,
    tail: Option<u64>,
    activation: u64,
}

// Queue links live in the event itself. IDs are stable identity keys, not pointers:
// HashMap growth can relocate events without invalidating any queue link. No queue
// allocates wrapper nodes or owns a second copy of an event/callback.
struct TimerEvent {
    deadline: u64,
    task: Task,
    bucket: usize,
    previous: Option<u64>,
    next: Option<u64>,
    rb: rbtree::Links,
}

// Preserve the internal name used by existing wheel white-box tests and benches.
type Entry = TimerEvent;

// Intrusive bucket lists permit expected O(1) insertion, reset and cancellation,
// with no tombstones retaining cancelled callbacks. Only occupied bucket
// boundaries are visited: a long pause never loops over every elapsed ms.
struct TimingWheel {
    backend: TimerBackend,
    root: Option<u64>,
    minimum: Option<u64>,
    origin: Instant,
    // Processing position may lag observed while a bucket is partially cascaded.
    cursor: u64,
    observed: u64,
    next_sequence: u64,
    buckets: Vec<Bucket>,
    occupied: [[u64; SLOTS / 64]; LEVELS],
    entries: HashMap<u64, Entry>,
}

fn ceil_ticks(duration: Duration) -> Result<u64, TimerError> {
    let ticks = duration.as_nanos().div_ceil(TICK.as_nanos());
    u64::try_from(ticks).map_err(|_| TimerError::OutOfRange)
}

impl TimingWheel {
    fn new(origin: Instant) -> Self {
        Self::with_backend(origin, TimerBackend::Wheel)
    }

    fn with_backend(origin: Instant, backend: TimerBackend) -> Self {
        Self {
            backend,
            root: None,
            minimum: None,
            origin,
            cursor: 0,
            observed: 0,
            next_sequence: 0,
            buckets: vec![Bucket::default(); READY + 1],
            occupied: [[0; SLOTS / 64]; LEVELS],
            entries: HashMap::new(),
        }
    }

    fn deadline_tick(&self, deadline: Instant) -> Result<u64, TimerError> {
        let tick = ceil_ticks(deadline.saturating_duration_since(self.origin))?;
        self.instant(tick).ok_or(TimerError::OutOfRange)?;
        Ok(tick.max(self.cursor))
    }

    fn instant(&self, tick: u64) -> Option<Instant> {
        self.origin.checked_add(Duration::from_millis(tick))
    }

    fn insert(&mut self, deadline: u64, task: Task) -> u64 {
        let sequence = self.next_sequence;
        self.next_sequence = sequence.checked_add(1).expect("timer IDs exhausted");
        self.entries.insert(
            sequence,
            Entry {
                deadline,
                task,
                bucket: READY,
                previous: None,
                next: None,
                rb: rbtree::Links::default(),
            },
        );
        self.place(sequence);
        sequence
    }

    fn place(&mut self, sequence: u64) {
        let deadline = self.entries[&sequence].deadline;
        if self.backend == TimerBackend::RbTree {
            if deadline <= self.cursor {
                self.link_bucket(sequence, READY, self.cursor);
            } else {
                self.rb_insert(sequence);
            }
            return;
        }
        let (bucket, activation) = Self::wheel_slot(self.cursor, deadline);
        self.link_bucket(sequence, bucket, activation);
    }

    fn wheel_slot(cursor: u64, deadline: u64) -> (usize, u64) {
        let delta = deadline.saturating_sub(cursor);
        if delta == 0 {
            (READY, cursor)
        } else {
            let level = ((63 - delta.leading_zeros()) / 8) as usize;
            let shift = level * 8;
            let slot = ((deadline >> shift) & 255) as usize;
            (level * SLOTS + slot, (deadline >> shift) << shift)
        }
    }

    fn link_bucket(&mut self, sequence: u64, bucket: usize, activation: u64) {
        let previous = self.buckets[bucket].tail;
        let entry = self.entries.get_mut(&sequence).unwrap();
        entry.bucket = bucket;
        entry.previous = previous;
        entry.next = None;
        if let Some(previous) = previous {
            if bucket != READY {
                debug_assert_eq!(self.buckets[bucket].activation, activation);
            }
            self.entries.get_mut(&previous).unwrap().next = Some(sequence);
        } else {
            self.buckets[bucket].head = Some(sequence);
            self.buckets[bucket].activation = activation;
            if bucket != READY {
                self.occupied[bucket / SLOTS][bucket % SLOTS / 64] |= 1 << (bucket % 64);
            }
        }
        self.buckets[bucket].tail = Some(sequence);
    }

    fn unlink(&mut self, sequence: u64) {
        if self.entries[&sequence].rb.linked {
            self.rb_remove(sequence);
            return;
        }
        let entry = &self.entries[&sequence];
        let (bucket, previous, next) = (entry.bucket, entry.previous, entry.next);
        if let Some(previous) = previous {
            self.entries.get_mut(&previous).unwrap().next = next;
        } else {
            self.buckets[bucket].head = next;
        }
        if let Some(next) = next {
            self.entries.get_mut(&next).unwrap().previous = previous;
        } else {
            self.buckets[bucket].tail = previous;
        }
        if bucket != READY && self.buckets[bucket].head.is_none() {
            self.occupied[bucket / SLOTS][bucket % SLOTS / 64] &= !(1 << (bucket % 64));
        }
    }

    fn remove(&mut self, sequence: u64) -> Option<Entry> {
        self.entries.get(&sequence)?;
        self.unlink(sequence);
        self.entries.remove(&sequence)
    }

    fn reset(&mut self, sequence: u64, deadline: u64) -> bool {
        let Some(entry) = self.entries.get_mut(&sequence) else {
            return false;
        };
        if deadline > self.observed {
            // Neither index needs to move a future timer with an unchanged key.
            if entry.deadline == deadline {
                return true;
            }
            if self.backend == TimerBackend::Wheel {
                // A future coarse bucket uses the precise deadline only when
                // cascading. Check its absolute activation as slots wrap, and
                // leave buckets awaiting maintenance on the normal path.
                let (bucket, activation) = Self::wheel_slot(self.cursor, deadline);
                if bucket == entry.bucket
                    && activation > self.observed
                    && self.buckets[bucket].activation == activation
                {
                    entry.deadline = deadline;
                    return true;
                }
            }
        }
        self.unlink(sequence);
        self.entries.get_mut(&sequence).unwrap().deadline = deadline;
        self.place(sequence);
        true
    }

    // First occupied slot in circular slot order. At most five word probes,
    // rather than walking all 256 buckets (including in an otherwise idle loop).
    fn occupied_from(&self, level: usize, start: usize) -> Option<usize> {
        let words = &self.occupied[level];
        let word = start / 64;
        let mask = u64::MAX << (start % 64);
        let high = words[word] & mask;
        if high != 0 {
            return Some(word * 64 + high.trailing_zeros() as usize);
        }
        for offset in 1..SLOTS / 64 {
            let index = (word + offset) % (SLOTS / 64);
            if words[index] != 0 {
                return Some(index * 64 + words[index].trailing_zeros() as usize);
            }
        }
        let low = words[word] & !mask;
        (low != 0).then(|| word * 64 + low.trailing_zeros() as usize)
    }

    fn next_activation(&self) -> Option<(usize, u64)> {
        if self.backend == TimerBackend::RbTree {
            return self
                .minimum
                .map(|id| (READY + 1, self.entries[&id].deadline));
        }
        (0..LEVELS)
            .filter_map(|level| {
                let current = ((self.cursor >> (level * 8)) & 255) as usize;
                let index = level * SLOTS + current;
                let slot = if self.buckets[index].head.is_some()
                    && self.buckets[index].activation <= self.cursor
                {
                    // A partially processed bucket stays selectable at cursor.
                    current
                } else {
                    // The current slot may also belong to the NEXT revolution;
                    // in that case it must sort after every other occupied slot.
                    self.occupied_from(level, (current + 1) % SLOTS)?
                };
                let index = level * SLOTS + slot;
                Some((index, self.buckets[index].activation))
            })
            .min_by_key(|(_, activation)| *activation)
    }

    fn observe(&mut self, now: Instant) {
        let elapsed = now.saturating_duration_since(self.origin).as_millis();
        self.observed = u64::try_from(elapsed)
            .unwrap_or(u64::MAX)
            .max(self.cursor)
            .max(self.observed);
    }

    fn has_pending(&self) -> bool {
        self.buckets[READY].head.is_some()
            || self
                .next_activation()
                .is_some_and(|(_, tick)| tick <= self.observed)
    }

    // Return the move count and the pending-work snapshot under this lock.
    // The wheel already knows whether it stopped inside a due bucket.
    fn advance(&mut self, budget: DispatchBudget, started: Instant) -> (usize, bool) {
        if self.backend == TimerBackend::RbTree {
            let moved = self.rb_advance(budget, started);
            return (moved, self.has_pending());
        }
        let mut moved = 0;
        while let Some((bucket, activation)) = self.next_activation() {
            if activation > self.observed {
                break;
            }
            while let Some(sequence) = self.buckets[bucket].head {
                if moved >= budget.max_maintenance || started.elapsed() >= budget.max_duration {
                    // Do not jump to observed or detach the rest of this bucket.
                    // Its links, occupancy and activation survive the next turn.
                    return (moved, true);
                }
                self.cursor = activation;
                self.unlink(sequence);
                self.place(sequence);
                moved += 1;
            }
        }
        self.cursor = self.observed;
        (moved, self.buckets[READY].head.is_some())
    }
}

struct State {
    wheel: TimingWheel,
    closed: bool,
}
struct Inner {
    owner: u64,
    state: Mutex<State>,
    dispatching: AtomicBool,
}

/// Cloneable process-local timer capability, safe to share with module threads.
///
/// Deadlines use `Instant` and are rounded **up** to a 1ms wheel tick; callbacks
/// never run before their deadline, but event-loop load can delay them. All eight
/// 256-slot levels cover the full u64 millisecond range (also limited by Instant).
/// Callbacks run synchronously, without the state lock, on the dispatching thread.
/// Keep them bounded and nonblocking. Panics propagate, without poisoning this
/// service. Recursive/concurrent dispatch returns zero instead of running callbacks
/// concurrently. Ordering of timers with the same deadline is unspecified.
///
/// Cancelling/resetting a timer is effective until it is selected for execution;
/// an already-selected callback may still run. Dropping `TimerId` does not cancel.
/// Dropping a service clone does not shut down other clones. Callbacks capturing
/// a clone must be cancelled or shut down to break possible reference cycles.
/// This service does not wake a sleeping poller: cross-thread scheduling can incur
/// the embedding loop's maximum idle wait (10ms in a worker), plus event-loop load.
#[derive(Clone)]
pub struct TimerService {
    inner: Arc<Inner>,
}

impl Default for TimerService {
    fn default() -> Self {
        Self::new()
    }
}

impl TimerService {
    pub fn new() -> Self {
        Self::with_origin(Instant::now())
    }

    /// Create a service with the selected deadline index. No thread is started.
    pub fn with_backend(backend: TimerBackend) -> Self {
        Self::with_origin_backend(Instant::now(), backend)
    }

    /// The backend selected at construction; it remains fixed for this service.
    pub fn backend(&self) -> TimerBackend {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .wheel
            .backend
    }

    fn with_origin(origin: Instant) -> Self {
        Self::with_origin_backend(origin, TimerBackend::Wheel)
    }

    fn with_origin_backend(origin: Instant, backend: TimerBackend) -> Self {
        Self {
            inner: Arc::new(Inner {
                owner: allocate_owner(&NEXT_OWNER),
                state: Mutex::new(State {
                    wheel: match backend {
                        TimerBackend::Wheel => TimingWheel::new(origin),
                        TimerBackend::RbTree => TimingWheel::with_backend(origin, backend),
                    },
                    closed: false,
                }),
                dispatching: AtomicBool::new(false),
            }),
        }
    }

    /// Schedule once. Even a zero delay waits for its rounded wheel deadline and
    /// a dispatch; registration never calls the callback inline.
    pub fn schedule_once<F>(&self, delay: Duration, callback: F) -> Result<TimerId, TimerError>
    where
        F: Fn(TimerId) + Send + Sync + 'static,
    {
        let deadline = Instant::now()
            .checked_add(delay)
            .ok_or(TimerError::OutOfRange)?;
        self.schedule(deadline, None, Arc::new(callback))
    }

    /// Schedule at a monotonic deadline. Past deadlines are eligible once their
    /// rounded wheel tick is reached (immediately if that tick was already reached).
    pub fn schedule_at<F>(&self, deadline: Instant, callback: F) -> Result<TimerId, TimerError>
    where
        F: Fn(TimerId) + Send + Sync + 'static,
    {
        self.schedule(deadline, None, Arc::new(callback))
    }

    /// First fire after one interval, then at fixed-rate wheel deadlines. Intervals
    /// are rounded up to 1ms. Missed periods are coalesced, never replayed in a burst.
    /// The next occurrence is installed before the callback, so it can cancel/reset
    /// itself. Its ID remains stable. A panic leaves that next occurrence installed.
    /// Explicitly resetting to an already-due deadline can fire again in the same
    /// dispatch, subject to its budget; only automatic missed periods are coalesced.
    /// If the next deadline exceeds the clock/wheel range, the final occurrence is
    /// delivered once and the timer expires instead of wrapping around.
    pub fn schedule_interval<F>(
        &self,
        interval: Duration,
        callback: F,
    ) -> Result<TimerId, TimerError>
    where
        F: Fn(TimerId) + Send + Sync + 'static,
    {
        if interval.is_zero() {
            return Err(TimerError::ZeroInterval);
        }
        let ticks = ceil_ticks(interval)?;
        let deadline = Instant::now()
            .checked_add(Duration::from_millis(ticks))
            .ok_or(TimerError::OutOfRange)?;
        self.schedule(deadline, Some(ticks), Arc::new(callback))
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
        let tick = state.wheel.deadline_tick(deadline)?;
        let sequence = state.wheel.insert(tick, Task { callback, interval });
        Ok(TimerId {
            owner: self.inner.owner,
            sequence,
        })
    }

    /// Cancel pending work and promptly release its captures outside the state lock.
    /// Returns false for foreign, cancelled, or already-fired one-shot IDs.
    pub fn cancel(&self, id: TimerId) -> bool {
        if id.owner != self.inner.owner {
            return false;
        }
        let removed = {
            let mut state = self.inner.state.lock().unwrap_or_else(|p| p.into_inner());
            state.wheel.remove(id.sequence)
        };
        removed.is_some()
    }

    /// Preserve identity and callback, replacing the deadline. Periodic phase restarts
    /// at this deadline; its interval is unchanged. Invalid resets leave work intact.
    pub fn reset(&self, id: TimerId, delay: Duration) -> Result<bool, TimerError> {
        let deadline = Instant::now()
            .checked_add(delay)
            .ok_or(TimerError::OutOfRange)?;
        self.reset_at(id, deadline)
    }

    pub fn reset_at(&self, id: TimerId, deadline: Instant) -> Result<bool, TimerError> {
        let mut state = self.inner.state.lock().unwrap_or_else(|p| p.into_inner());
        if state.closed {
            return Err(TimerError::Closed);
        }
        if id.owner != self.inner.owner {
            return Ok(false);
        }
        let tick = state.wheel.deadline_tick(deadline)?;
        Ok(state.wheel.reset(id.sequence, tick))
    }

    pub fn contains(&self, id: TimerId) -> bool {
        id.owner == self.inner.owner
            && self
                .inner
                .state
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .wheel
                .entries
                .contains_key(&id.sequence)
    }

    /// Pending timer count, including the next occurrence of a running periodic timer.
    pub fn len(&self) -> usize {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .wheel
            .entries
            .len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Compatibility shorthand: default maintenance/time limits, with at most
    /// `budget` callbacks. Zero does no work. Use `dispatch_with_budget` to choose
    /// both limits or inspect pending maintenance. Only the core should dispatch
    /// a service obtained from WorkerContext; standalone owners drive their own.
    pub fn dispatch(&self, budget: usize) -> usize {
        if budget == 0 {
            return 0;
        }
        self.dispatch_with_budget(DispatchBudget {
            max_callbacks: budget,
            ..DispatchBudget::default()
        })
        .callbacks
    }

    /// Cooperatively advance and dispatch within independent node/callback limits
    /// and a soft total time limit. Either count may be zero. Partial cascades stay
    /// indexed and can be cancelled/reset between turns; pending due work makes
    /// `next_timeout` return zero. Maintenance and callback ordering are not a
    /// global deadline ordering guarantee. Newly eligible work may join this turn.
    ///
    /// Under load maintenance may lag wall time. Periodic coalescing still uses the
    /// observed cutoff, never the lagging wheel cursor, to avoid replaying misses.
    pub fn dispatch_with_budget(&self, budget: DispatchBudget) -> DispatchStats {
        self.dispatch_with_budget_at(Instant::now(), budget)
    }

    fn dispatch_with_budget_at(&self, now: Instant, budget: DispatchBudget) -> DispatchStats {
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
        struct DispatchGuard<'a>(&'a AtomicBool);
        impl Drop for DispatchGuard<'_> {
            fn drop(&mut self) {
                self.0.store(false, Ordering::Release);
            }
        }
        let _guard = DispatchGuard(&self.inner.dispatching);
        let maintenance = {
            let mut state = self.inner.state.lock().unwrap_or_else(|p| p.into_inner());
            if state.closed {
                return DispatchStats {
                    elapsed: started.elapsed(),
                    ..DispatchStats::default()
                };
            }
            state.wheel.observe(now);
            let (moved, has_pending) = state.wheel.advance(budget, started);
            // No callback can change this snapshot before we unlock. Avoid
            // relocking for an empty queue and scanning the wheel again.
            if state.wheel.buckets[READY].head.is_none() {
                return DispatchStats {
                    maintenance: moved,
                    has_pending,
                    elapsed: started.elapsed(),
                    ..DispatchStats::default()
                };
            }
            moved
        };
        let mut count = 0;
        while count < budget.max_callbacks && started.elapsed() < budget.max_duration {
            let (id, task) = {
                let mut state = self.inner.state.lock().unwrap_or_else(|p| p.into_inner());
                let wheel = &mut state.wheel;
                let Some(sequence) = wheel.buckets[READY].head else {
                    break;
                };
                let id = TimerId {
                    owner: self.inner.owner,
                    sequence,
                };
                let entry = &wheel.entries[&sequence];
                let next = entry.task.interval.and_then(|interval| {
                    let periods = (wheel.observed - entry.deadline) as u128 / interval as u128 + 1;
                    let tick =
                        u64::try_from(entry.deadline as u128 + periods * interval as u128).ok()?;
                    wheel.instant(tick).map(|_| tick)
                });
                let task = if let Some(next) = next {
                    // Reuse the stored event and its embedded links. Install its
                    // next phase BEFORE releasing the lock/calling user code, so
                    // self-cancel/reset and callback panics have identical semantics.
                    wheel.unlink(sequence);
                    let entry = wheel.entries.get_mut(&sequence).unwrap();
                    entry.deadline = next;
                    let task = Task {
                        callback: entry.task.callback.clone(),
                        interval: entry.task.interval,
                    };
                    wheel.place(sequence);
                    task
                } else {
                    // One-shot, or the last periodic occurrence at the clock horizon.
                    wheel.remove(sequence).unwrap().task
                };
                (id, task)
            };
            (task.callback)(id);
            count += 1;
        }
        let has_pending = self
            .inner
            .state
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .wheel
            .has_pending();
        DispatchStats {
            maintenance,
            callbacks: count,
            has_pending,
            busy: false,
            elapsed: started.elapsed(),
        }
    }

    /// Maximum safe poller sleep, capped by `max_wait`. Coarse wheel boundaries
    /// may wake the caller early for cascading; unfinished due maintenance or
    /// ready backlog returns zero, including after a dispatch used up its budget.
    pub fn next_timeout(&self, max_wait: Duration) -> Duration {
        self.next_timeout_at(Instant::now(), max_wait)
    }

    fn next_timeout_at(&self, now: Instant, max_wait: Duration) -> Duration {
        let state = self.inner.state.lock().unwrap_or_else(|p| p.into_inner());
        let next = state.wheel.next_activation();
        if state.wheel.buckets[READY].head.is_some()
            || next.is_some_and(|(_, tick)| tick <= state.wheel.observed)
        {
            return Duration::ZERO;
        }
        next.and_then(|(_, tick)| state.wheel.instant(tick))
            .map_or(max_wait, |deadline| {
                deadline.saturating_duration_since(now).min(max_wait)
            })
    }

    /// Permanently close all clones and discard pending timers without callbacks.
    /// Already-selected callbacks may finish. Captured destructors run without the
    /// state lock; calls are idempotent. Workers do this after module stop hooks.
    pub fn shutdown(&self) {
        let removed = {
            let mut state = self.inner.state.lock().unwrap_or_else(|p| p.into_inner());
            state.closed = true;
            let wheel = &mut state.wheel;
            wheel.buckets.fill(Bucket::default());
            wheel.occupied.fill([0; SLOTS / 64]);
            wheel.root = None;
            wheel.minimum = None;
            std::mem::take(&mut wheel.entries)
        };
        drop(removed);
    }
}

#[cfg(test)]
mod backend_tests;
#[cfg(test)]
mod benchmarks;
#[cfg(test)]
mod tests;
