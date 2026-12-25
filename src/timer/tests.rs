use super::*;
use std::collections::{BTreeMap, HashSet};
use std::sync::atomic::AtomicUsize;
use std::sync::{Barrier, Weak, mpsc};

// Keep the original functional suite independent of the cooperative defaults.
impl TimerService {
    fn dispatch_at(&self, now: Instant, callbacks: usize) -> usize {
        if callbacks == 0 {
            return 0;
        }
        self.dispatch_with_budget_at(
            now,
            DispatchBudget {
                max_maintenance: usize::MAX,
                max_callbacks: callbacks,
                max_duration: Duration::MAX,
            },
        )
        .callbacks
    }
}

fn at(origin: Instant, millis: u64) -> Instant {
    origin.checked_add(Duration::from_millis(millis)).unwrap()
}

fn recording_task(calls: &Arc<Mutex<Vec<TimerId>>>) -> Callback {
    let calls = calls.clone();
    Arc::new(move |id| calls.lock().unwrap().push(id))
}

fn pending(service: &TimerService, id: TimerId) -> u64 {
    service.inner.state.lock().unwrap().wheel.entries[&id.sequence].deadline
}

fn assert_links(wheel: &TimingWheel) {
    assert_eq!(wheel.backend, TimerBackend::Wheel);
    assert_eq!(wheel.root, None);
    assert_eq!(wheel.minimum, None);
    let mut seen = HashSet::new();
    for (index, bucket) in wheel.buckets.iter().enumerate() {
        let mut previous = None;
        let mut current = bucket.head;
        while let Some(sequence) = current {
            assert!(
                seen.insert(sequence),
                "duplicate or cyclic entry {sequence}"
            );
            let entry = &wheel.entries[&sequence];
            assert!(!entry.rb.linked, "wheel entry must not use the RB hook");
            assert_eq!(entry.bucket, index);
            assert_eq!(entry.previous, previous);
            if index != READY {
                let shift = index / SLOTS * 8;
                assert_eq!((entry.deadline >> shift) << shift, bucket.activation);
                // A cooperative dispatch may stop partway through this bucket.
                assert!(bucket.activation >= wheel.cursor);
            } else {
                assert!(entry.deadline <= wheel.cursor);
            }
            previous = current;
            current = entry.next;
        }
        assert_eq!(previous, bucket.tail);
        assert_eq!(bucket.head.is_none(), bucket.tail.is_none());
        if index != READY {
            let occupied =
                wheel.occupied[index / SLOTS][index % SLOTS / 64] & (1u64 << (index % 64)) != 0;
            assert_eq!(
                occupied,
                bucket.head.is_some(),
                "occupancy for bucket {index}"
            );
        }
    }
    assert_eq!(seen.len(), wheel.entries.len());
    let naive_activation = wheel.buckets[..READY]
        .iter()
        .filter(|bucket| bucket.head.is_some())
        .map(|bucket| bucket.activation)
        .min();
    assert_eq!(
        wheel.next_activation().map(|(_, activation)| activation),
        naive_activation,
        "bitmap selection must match a full bucket scan"
    );
}

#[test]
fn empty_service_clone_and_type_contract() {
    fn send_sync<T: Send + Sync>() {}
    send_sync::<TimerService>();
    send_sync::<TimerId>();
    let origin = Instant::now();
    let service = TimerService::with_origin(origin);
    let clone = service.clone();
    assert!(service.is_empty());
    assert_eq!(service.len(), 0);
    assert_eq!(service.dispatch_at(origin, 64), 0);
    assert_eq!(
        service.next_timeout_at(origin, Duration::from_millis(10)),
        Duration::from_millis(10)
    );
    let id = service.schedule_at(at(origin, 1), |_| {}).unwrap();
    assert!(clone.contains(id));
    assert!(clone.cancel(id));
    assert!(service.is_empty());
    let default_service = TimerService::default();
    assert!(default_service.is_empty());
}

#[test]
fn zero_delay_is_not_inline_and_one_shot_fires_exactly_once() {
    let service = TimerService::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = calls.clone();
    let id = service
        .schedule_once(Duration::ZERO, move |_| {
            observed.fetch_add(1, Ordering::SeqCst);
        })
        .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    let now = Instant::now() + Duration::from_secs(1);
    assert_eq!(service.dispatch_at(now, 64), 1);
    assert_eq!(service.dispatch_at(now, 64), 0);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(!service.contains(id));
    assert!(!service.cancel(id));
    assert_eq!(service.reset_at(id, now), Ok(false));
}

#[test]
fn absolute_deadlines_round_up_without_firing_early() {
    let origin = Instant::now();
    let service = TimerService::with_origin(origin);
    let calls = Arc::new(Mutex::new(Vec::new()));
    let cases = [
        (0, 0),
        (1, 1),
        (999_999, 1),
        (1_000_000, 1),
        (1_000_001, 2),
        (1_100_000, 2),
    ];
    let mut ids = Vec::new();
    for (nanos, expected_tick) in cases {
        let id = service
            .schedule(
                origin + Duration::from_nanos(nanos),
                None,
                recording_task(&calls),
            )
            .unwrap();
        assert_eq!(pending(&service, id), expected_tick);
        ids.push((id, expected_tick));
    }
    assert_eq!(service.dispatch_at(origin, 64), 1);
    assert_eq!(
        service.dispatch_at(origin + Duration::from_nanos(999_999), 64),
        0
    );
    assert_eq!(service.dispatch_at(at(origin, 1), 64), 3);
    assert_eq!(
        service.dispatch_at(origin + Duration::from_nanos(1_999_999), 64),
        0
    );
    assert_eq!(service.dispatch_at(at(origin, 2), 64), 2);
    let observed = calls.lock().unwrap();
    assert_eq!(observed.len(), ids.len());
    for (id, _) in ids {
        assert_eq!(observed.iter().filter(|&&seen| seen == id).count(), 1);
    }
}

#[test]
fn past_deadlines_and_backwards_samples_do_not_rewind_cursor() {
    let origin = Instant::now();
    let service = TimerService::with_origin(origin);
    service.dispatch_at(at(origin, 1000), 1);
    let id = service.schedule_at(origin, |_| {}).unwrap();
    assert_eq!(pending(&service, id), 1000);
    assert_eq!(service.dispatch_at(origin, 1), 1);
    assert_eq!(service.inner.state.lock().unwrap().wheel.cursor, 1000);
    let before = origin.checked_sub(Duration::from_secs(1)).unwrap();
    let second = service.schedule_at(before, |_| {}).unwrap();
    assert_eq!(pending(&service, second), 1000);
    assert_eq!(service.dispatch_at(before, 1), 1);
}

#[test]
fn all_eight_levels_and_u64_horizon_place_without_shift_overflow() {
    let origin = Instant::now();
    let mut wheel = TimingWheel::new(origin);
    for level in 0..LEVELS {
        let tick = 1u64 << (8 * level);
        let sequence = wheel.insert(
            tick,
            Task {
                callback: Arc::new(|_| {}),
                interval: None,
            },
        );
        assert_eq!(wheel.entries[&sequence].bucket / SLOTS, level);
    }
    let last = wheel.insert(
        u64::MAX,
        Task {
            callback: Arc::new(|_| {}),
            interval: None,
        },
    );
    assert_eq!(wheel.entries[&last].bucket, READY - 1);
    assert_links(&wheel);
    for sequence in 0..=last {
        assert!(wheel.remove(sequence).is_some());
        assert_links(&wheel);
    }
    assert!(wheel.next_activation().is_none());
}

#[test]
fn each_representable_level_boundary_fires_only_at_its_deadline() {
    let origin = Instant::now();
    let mut checked_levels = 0;
    for level in 1..LEVELS {
        let boundary = 1u64 << (8 * level);
        let Some(last) = origin.checked_add(Duration::from_millis(boundary + 1)) else {
            continue;
        };
        checked_levels += 1;
        let service = TimerService::with_origin(origin);
        let calls = Arc::new(Mutex::new(Vec::new()));
        for tick in [boundary - 1, boundary, boundary + 1] {
            service
                .schedule(at(origin, tick), None, recording_task(&calls))
                .unwrap();
        }
        assert_eq!(service.dispatch_at(at(origin, boundary - 2), 64), 0);
        assert_eq!(service.dispatch_at(at(origin, boundary - 1), 64), 1);
        assert_eq!(service.dispatch_at(at(origin, boundary), 64), 1);
        assert_eq!(service.dispatch_at(last, 64), 1);
        assert_eq!(calls.lock().unwrap().len(), 3);
        assert_links(&service.inner.state.lock().unwrap().wheel);
    }
    assert!(
        checked_levels >= 3,
        "platform must support practical multi-level deadlines"
    );
}

#[test]
fn long_jump_and_shared_activation_boundaries_preserve_all_timers() {
    let origin = Instant::now();
    let service = TimerService::with_origin(origin);
    let calls = Arc::new(Mutex::new(Vec::new()));
    let ticks = [
        1,
        255,
        256,
        257,
        511,
        512,
        65_535,
        65_536,
        65_537,
        16_777_215,
        16_777_216,
        16_777_217,
        4_294_967_296,
    ];
    for tick in ticks {
        service
            .schedule(at(origin, tick), None, recording_task(&calls))
            .unwrap();
    }
    let end = at(origin, 4_294_967_300);
    assert_eq!(service.dispatch_at(end, 5), 5);
    assert_eq!(
        service.next_timeout_at(end, Duration::from_secs(1)),
        Duration::ZERO
    );
    assert_eq!(service.dispatch_at(end, 64), ticks.len() - 5);
    assert_eq!(
        calls
            .lock()
            .unwrap()
            .iter()
            .copied()
            .collect::<HashSet<_>>()
            .len(),
        ticks.len()
    );
    assert!(service.is_empty());
    assert_links(&service.inner.state.lock().unwrap().wheel);
}

#[test]
fn reused_slot_after_multiple_revolutions_does_not_keep_old_activation() {
    let origin = Instant::now();
    let service = TimerService::with_origin(origin);
    for round in 0..8 {
        let base = round * 65_536;
        for offset in [1, 255, 256, 257, 65_535] {
            let id = service
                .schedule_at(at(origin, base + offset), |_| {})
                .unwrap();
            assert_eq!(service.dispatch_at(at(origin, base + offset - 1), 64), 0);
            assert_eq!(service.dispatch_at(at(origin, base + offset), 64), 1);
            assert!(!service.contains(id));
        }
        assert_links(&service.inner.state.lock().unwrap().wheel);
    }
}

#[test]
fn cancel_unlinks_head_middle_tail_and_releases_captures_immediately() {
    let origin = Instant::now();
    let service = TimerService::with_origin(origin);
    let mut ids = Vec::new();
    let mut captures = Vec::new();
    for _ in 0..7 {
        let capture = Arc::new(());
        let weak = Arc::downgrade(&capture);
        ids.push(
            service
                .schedule_at(at(origin, 700), move |_| {
                    let _ = &capture;
                })
                .unwrap(),
        );
        captures.push(weak);
    }
    for index in [0, 3, 6, 1, 5, 2, 4] {
        assert!(service.cancel(ids[index]));
        assert!(!service.cancel(ids[index]));
        assert!(captures[index].upgrade().is_none());
        assert_links(&service.inner.state.lock().unwrap().wheel);
    }
    assert!(service.is_empty());
    assert_eq!(service.dispatch_at(at(origin, 1_000_000), 64), 0);
}

#[test]
fn ready_backlog_can_be_cancelled_reset_and_extended_between_budgeted_dispatches() {
    let origin = Instant::now();
    let service = TimerService::with_origin(origin);
    let calls = Arc::new(Mutex::new(Vec::new()));
    let ids: Vec<_> = (0..150)
        .map(|_| {
            service
                .schedule(origin, None, recording_task(&calls))
                .unwrap()
        })
        .collect();
    assert_eq!(service.dispatch_at(origin, 0), 0);
    assert_eq!(service.dispatch_at(at(origin, 100), 64), 64);
    let called: HashSet<_> = calls.lock().unwrap().iter().copied().collect();
    let remaining: Vec<_> = ids.into_iter().filter(|id| !called.contains(id)).collect();
    for &id in &remaining[..10] {
        assert!(service.cancel(id));
    }
    for &id in &remaining[10..20] {
        assert_eq!(service.reset_at(id, at(origin, 200)), Ok(true));
    }
    let extra = service
        .schedule(at(origin, 100), None, recording_task(&calls))
        .unwrap();
    assert_links(&service.inner.state.lock().unwrap().wheel);
    assert_eq!(service.dispatch_at(at(origin, 100), 64), 64);
    assert_eq!(service.dispatch_at(at(origin, 100), 64), 3);
    assert!(calls.lock().unwrap().contains(&extra));
    assert_eq!(service.dispatch_at(at(origin, 199), 64), 0);
    assert_eq!(service.dispatch_at(at(origin, 200), 64), 10);
    assert_eq!(calls.lock().unwrap().len(), 141);
    assert!(service.is_empty());
}

#[test]
fn resetting_the_same_future_tick_keeps_the_pending_links() {
    let origin = Instant::now();
    let service = TimerService::with_origin(origin);
    let deadline = at(origin, 30_000);
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = calls.clone();
    let first = service
        .schedule_at(deadline, move |_| {
            seen.fetch_add(1, Ordering::Relaxed);
        })
        .unwrap();
    let second = service.schedule_at(deadline, |_| {}).unwrap();
    // Both deadlines round up to the same tick. Resetting the first timer
    // should not unlink it and append it to the end of the bucket.
    assert!(
        service
            .reset_at(first, deadline - Duration::from_micros(100))
            .unwrap()
    );
    {
        let state = service.inner.state.lock().unwrap();
        assert_eq!(
            state.wheel.entries[&first.sequence].next,
            Some(second.sequence)
        );
        assert_links(&state.wheel);
    }
    assert!(service.cancel(second));
    assert_eq!(
        service.dispatch_at(deadline - Duration::from_micros(1), 2),
        0
    );
    assert_eq!(service.dispatch_at(deadline, 2), 1);
    assert_eq!(calls.load(Ordering::Relaxed), 1);
    assert!(!service.reset_at(first, deadline).unwrap());
}

#[test]
fn resetting_within_a_future_coarse_bucket_keeps_links_and_updates_deadlines() {
    let origin = Instant::now();
    let service = TimerService::with_origin(origin);
    let calls = Arc::new(Mutex::new(Vec::new()));
    let first = service
        .schedule(at(origin, 30_000), None, recording_task(&calls))
        .unwrap();
    let second = service
        .schedule(at(origin, 30_020), None, recording_task(&calls))
        .unwrap();

    // Both moves stay in the 29_952..30_208 ms bucket. The cascade must
    // use the new deadlines, even though the links keep their original order.
    assert_eq!(service.reset_at(first, at(origin, 30_040)), Ok(true));
    {
        let state = service.inner.state.lock().unwrap();
        assert_eq!(
            state.wheel.entries[&first.sequence].next,
            Some(second.sequence)
        );
        assert_links(&state.wheel);
    }
    assert_eq!(service.reset_at(second, at(origin, 29_999)), Ok(true));
    assert_eq!(service.dispatch_at(at(origin, 29_998), 2), 0);
    assert_eq!(service.dispatch_at(at(origin, 29_999), 2), 1);
    assert_eq!(service.dispatch_at(at(origin, 30_039), 2), 0);
    assert_eq!(service.dispatch_at(at(origin, 30_040), 2), 1);
    assert_eq!(*calls.lock().unwrap(), [second, first]);
    assert!(service.is_empty());
}

#[test]
fn resetting_near_a_coarse_activation_moves_the_timer_to_the_fine_level() {
    let origin = Instant::now();
    let service = TimerService::with_origin(origin);
    let id = service.schedule_at(at(origin, 30_000), |_| {}).unwrap();
    let now = at(origin, 29_940);
    assert_eq!(service.dispatch_at(now, 1), 0);
    assert_eq!(service.reset_at(id, at(origin, 30_001)), Ok(true));
    assert_eq!(
        service.next_timeout_at(now, Duration::from_secs(1)),
        Duration::from_millis(61)
    );
    assert_eq!(service.dispatch_at(at(origin, 30_000), 1), 0);
    assert_eq!(service.dispatch_at(at(origin, 30_001), 1), 1);
}

#[test]
fn resets_keep_identity_move_across_levels_and_invalidate_old_deadlines() {
    let origin = Instant::now();
    let service = TimerService::with_origin(origin);
    let calls = Arc::new(Mutex::new(Vec::new()));
    let id = service
        .schedule(at(origin, 1), None, recording_task(&calls))
        .unwrap();
    assert_eq!(service.reset_at(id, at(origin, 65_537)), Ok(true));
    assert_eq!(service.dispatch_at(at(origin, 1), 64), 0);
    assert_eq!(service.reset_at(id, at(origin, 256)), Ok(true));
    assert_eq!(service.dispatch_at(at(origin, 255), 64), 0);
    assert_eq!(service.reset_at(id, origin), Ok(true));
    assert_eq!(service.dispatch_at(at(origin, 255), 64), 1);
    assert_eq!(*calls.lock().unwrap(), [id]);
    assert_eq!(service.dispatch_at(at(origin, 100_000), 64), 0);
}

#[test]
fn timeout_is_capped_uses_coarse_activation_and_reports_ready_backlog() {
    let origin = Instant::now();
    let service = TimerService::with_origin(origin);
    let maximum = Duration::from_millis(10);
    assert_eq!(service.next_timeout_at(origin, maximum), maximum);
    let id = service.schedule_at(at(origin, 511), |_| {}).unwrap();
    assert_eq!(
        service.next_timeout_at(origin, Duration::from_secs(1)),
        Duration::from_millis(256)
    );
    assert_eq!(
        service.next_timeout_at(at(origin, 255), maximum),
        Duration::from_millis(1)
    );
    assert_eq!(
        service.next_timeout_at(at(origin, 256), maximum),
        Duration::ZERO
    );
    assert_eq!(service.dispatch_at(at(origin, 256), 1), 0);
    assert_eq!(
        service.next_timeout_at(at(origin, 510), maximum),
        Duration::from_millis(1)
    );
    assert_eq!(
        service.next_timeout_at(at(origin, 510) + Duration::from_micros(500), maximum),
        Duration::from_micros(500)
    );
    assert_eq!(
        service.next_timeout_at(at(origin, 512), maximum),
        Duration::ZERO
    );
    assert_eq!(
        service.next_timeout_at(origin, Duration::ZERO),
        Duration::ZERO
    );
    assert!(service.cancel(id));
    assert_eq!(service.next_timeout_at(origin, maximum), maximum);
}

#[test]
fn fixed_seed_random_operations_match_a_deadline_oracle() {
    let origin = Instant::now();
    let service = TimerService::with_origin(origin);
    let calls = Arc::new(Mutex::new(Vec::new()));
    let mut model = BTreeMap::<u64, u64>::new();
    let mut seed = 0x98ca_45f1_1320_776du64;
    let mut random = || {
        seed = seed
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        seed
    };
    let mut now = 0u64;
    for step in 0..2400 {
        let number = random();
        let action = number % 7;
        let distance = random() % 100_000;
        let target = if number & 8 == 0 {
            now.saturating_sub(distance)
        } else {
            now.saturating_add(distance)
        };
        if action < 3 || model.is_empty() {
            let id = service
                .schedule(at(origin, target), None, recording_task(&calls))
                .unwrap();
            model.insert(id.sequence, target.max(now));
        } else if action < 5 {
            let sequence = *model.keys().nth(random() as usize % model.len()).unwrap();
            let id = TimerId {
                owner: service.inner.owner,
                sequence,
            };
            if action == 3 {
                assert!(service.cancel(id));
                model.remove(&sequence);
            } else {
                assert_eq!(service.reset_at(id, at(origin, target)), Ok(true));
                model.insert(sequence, target.max(now));
            }
        } else {
            now += random() % 30_000;
            let budget = (random() % 19) as usize + 1;
            let due = model.values().filter(|&&deadline| deadline <= now).count();
            assert_eq!(
                service.dispatch_at(at(origin, now), budget),
                due.min(budget),
                "step {step}"
            );
            let fired = std::mem::take(&mut *calls.lock().unwrap());
            assert_eq!(fired.len(), due.min(budget));
            for id in fired {
                let deadline = model
                    .remove(&id.sequence)
                    .expect("unknown/duplicate callback");
                assert!(deadline <= now, "early callback at step {step}");
            }
        }
        assert_eq!(service.len(), model.len(), "step {step}");
        assert_links(&service.inner.state.lock().unwrap().wheel);
        if let Some(deadline) = model.values().min() {
            assert!(
                service.next_timeout_at(at(origin, now), Duration::from_secs(1))
                    <= Duration::from_millis(deadline.saturating_sub(now))
                        .min(Duration::from_secs(1))
            );
        }
    }
    let remaining = model.len();
    assert_eq!(
        service.dispatch_at(at(origin, now + 1_000_000), usize::MAX),
        remaining
    );
    assert_eq!(calls.lock().unwrap().len(), remaining);
    assert!(service.is_empty());
}

#[test]
fn periodic_deadlines_coalesce_without_drift_and_keep_the_same_id() {
    let origin = Instant::now();
    let service = TimerService::with_origin(origin);
    let calls = Arc::new(Mutex::new(Vec::new()));
    let id = service
        .schedule(at(origin, 5), Some(7), recording_task(&calls))
        .unwrap();
    for (now, count, next) in [
        (4, 0, 5),
        (5, 1, 12),
        (100, 1, 103),
        (100, 0, 103),
        (103, 1, 110),
        (10_000, 1, 10_001),
    ] {
        assert_eq!(service.dispatch_at(at(origin, now), 64), count);
        assert_eq!(pending(&service, id), next);
    }
    assert_eq!(*calls.lock().unwrap(), [id; 4]);
    assert_eq!(service.len(), 1);
    assert!(service.cancel(id));
}

#[test]
fn periodic_callback_can_cancel_its_preinstalled_next_occurrence() {
    let origin = Instant::now();
    let service = TimerService::with_origin(origin);
    let callback_service = service.clone();
    let id = service
        .schedule(
            at(origin, 1),
            Some(1),
            Arc::new(move |id| {
                assert!(callback_service.contains(id));
                assert!(callback_service.cancel(id));
            }),
        )
        .unwrap();
    assert_eq!(service.dispatch_at(at(origin, 100), 64), 1);
    assert!(!service.contains(id));
    assert_eq!(service.dispatch_at(at(origin, 200), 64), 0);
}

#[test]
fn periodic_callback_can_reset_phase_without_being_overwritten() {
    let origin = Instant::now();
    let service = TimerService::with_origin(origin);
    let callback_service = service.clone();
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = calls.clone();
    let id = service
        .schedule(
            at(origin, 10),
            Some(10),
            Arc::new(move |id| {
                if observed.fetch_add(1, Ordering::SeqCst) == 0 {
                    assert_eq!(callback_service.reset_at(id, at(origin, 55)), Ok(true));
                }
            }),
        )
        .unwrap();
    assert_eq!(service.dispatch_at(at(origin, 10), 64), 1);
    assert_eq!(pending(&service, id), 55);
    assert_eq!(service.dispatch_at(at(origin, 54), 64), 0);
    assert_eq!(service.dispatch_at(at(origin, 55), 64), 1);
    assert_eq!(pending(&service, id), 65);
    service.shutdown();
}

#[test]
fn periodic_explicit_reset_to_now_remains_bounded_and_can_continue_next_dispatch() {
    let origin = Instant::now();
    let service = TimerService::with_origin(origin);
    let callback_service = service.clone();
    let id = service
        .schedule(
            origin,
            Some(1),
            Arc::new(move |id| {
                assert_eq!(callback_service.reset_at(id, origin), Ok(true));
            }),
        )
        .unwrap();
    assert_eq!(service.dispatch_at(origin, 8), 8);
    assert!(service.contains(id));
    assert_eq!(service.dispatch_at(origin, 3), 3);
    assert!(service.cancel(id));
    assert_eq!(service.dispatch_at(origin, 8), 0);
    assert!(!service.contains(id));
}

#[test]
fn interval_validation_and_submillisecond_quantization_are_explicit() {
    let service = TimerService::new();
    assert_eq!(
        service.schedule_interval(Duration::ZERO, |_| {}),
        Err(TimerError::ZeroInterval)
    );
    let id = service
        .schedule_interval(Duration::from_nanos(1), |_| {})
        .unwrap();
    assert_eq!(
        service.inner.state.lock().unwrap().wheel.entries[&id.sequence]
            .task
            .interval,
        Some(1)
    );
    assert!(service.cancel(id));
    let id = service
        .schedule_interval(Duration::from_micros(1500), |_| {})
        .unwrap();
    assert_eq!(
        service.inner.state.lock().unwrap().wheel.entries[&id.sequence]
            .task
            .interval,
        Some(2)
    );
    assert!(service.cancel(id));
}

#[test]
fn callback_can_schedule_cancel_reset_and_attempt_recursive_dispatch() {
    let origin = Instant::now();
    let service = TimerService::with_origin(origin);
    let cancelled = service
        .schedule_at(at(origin, 100), |_| panic!("cancelled task ran"))
        .unwrap();
    let moved = service.schedule_at(at(origin, 100), |_| {}).unwrap();
    let callback_service = service.clone();
    service
        .schedule_at(origin, move |_| {
            assert_eq!(callback_service.dispatch_at(origin, 64), 0);
            assert!(callback_service.cancel(cancelled));
            assert_eq!(callback_service.reset_at(moved, origin), Ok(true));
            callback_service.schedule_at(origin, |_| {}).unwrap();
        })
        .unwrap();
    assert_eq!(service.dispatch_at(origin, 64), 3);
    assert!(service.is_empty());
}

#[test]
fn callback_panic_releases_dispatch_gate_and_does_not_poison_state() {
    let origin = Instant::now();
    let service = TimerService::with_origin(origin);
    service
        .schedule_at(origin, |_| panic!("intentional timer callback panic"))
        .unwrap();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        service.dispatch_at(origin, 64)
    }));
    assert!(result.is_err());
    assert!(!service.inner.dispatching.load(Ordering::Acquire));
    assert!(!service.inner.state.is_poisoned());
    service.schedule_at(origin, |_| {}).unwrap();
    assert_eq!(service.dispatch_at(origin, 64), 1);
}

#[test]
fn periodic_panic_leaves_one_future_occurrence_installed() {
    let origin = Instant::now();
    let service = TimerService::with_origin(origin);
    let id = service
        .schedule(
            origin,
            Some(10),
            Arc::new(|_| panic!("intentional periodic panic")),
        )
        .unwrap();
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(
            || service.dispatch_at(origin, 64)
        ))
        .is_err()
    );
    assert!(service.contains(id));
    assert_eq!(pending(&service, id), 10);
    assert_eq!(service.dispatch_at(at(origin, 9), 64), 0);
    assert!(service.cancel(id));
}

struct CaptureProbe {
    inner: Weak<Inner>,
    dropped: Arc<AtomicUsize>,
    unlocked: Arc<AtomicBool>,
}
impl Drop for CaptureProbe {
    fn drop(&mut self) {
        self.dropped.fetch_add(1, Ordering::SeqCst);
        if let Some(inner) = self.inner.upgrade() {
            let is_unlocked = inner.state.try_lock().is_ok();
            self.unlocked.fetch_and(is_unlocked, Ordering::SeqCst);
            // Avoid deadlocking the suite on a regression, while exercising actual
            // reentry whenever the destructor was correctly called outside the lock.
            if is_unlocked {
                let _ = TimerService { inner }.len();
            }
        }
    }
}
fn probe_callback(service: &TimerService) -> (Callback, Arc<AtomicUsize>, Arc<AtomicBool>) {
    let dropped = Arc::new(AtomicUsize::new(0));
    let unlocked = Arc::new(AtomicBool::new(true));
    let capture = CaptureProbe {
        inner: Arc::downgrade(&service.inner),
        dropped: dropped.clone(),
        unlocked: unlocked.clone(),
    };
    (
        Arc::new(move |_| {
            let _ = &capture;
        }),
        dropped,
        unlocked,
    )
}

#[test]
fn captured_destructors_reenter_after_cancel_fire_shutdown_and_closed_rejection() {
    let origin = Instant::now();
    for action in 0..4 {
        let service = TimerService::with_origin(origin);
        let (callback, dropped, unlocked) = probe_callback(&service);
        if action == 3 {
            service.shutdown();
            assert_eq!(
                service.schedule(origin, None, callback),
                Err(TimerError::Closed)
            );
        } else {
            let id = service.schedule(origin, None, callback).unwrap();
            match action {
                0 => assert!(service.cancel(id)),
                1 => assert_eq!(service.dispatch_at(origin, 1), 1),
                _ => service.shutdown(),
            }
        }
        assert_eq!(dropped.load(Ordering::SeqCst), 1);
        assert!(
            unlocked.load(Ordering::SeqCst),
            "capture dropped under lock for action {action}"
        );
    }
}

#[test]
fn reset_does_not_drop_captures_but_cancel_does() {
    let origin = Instant::now();
    let service = TimerService::with_origin(origin);
    let (callback, dropped, unlocked) = probe_callback(&service);
    let id = service.schedule(origin, Some(10), callback).unwrap();
    assert_eq!(service.reset_at(id, at(origin, 100)), Ok(true));
    assert_eq!(dropped.load(Ordering::SeqCst), 0);
    assert_eq!(service.dispatch_at(at(origin, 100), 1), 1);
    assert_eq!(dropped.load(Ordering::SeqCst), 0);
    assert!(service.cancel(id));
    assert_eq!(dropped.load(Ordering::SeqCst), 1);
    assert!(unlocked.load(Ordering::SeqCst));
}

#[test]
fn callback_shutdown_discards_other_work_and_breaks_strong_capture_cycles() {
    let origin = Instant::now();
    let service = TimerService::with_origin(origin);
    let weak = Arc::downgrade(&service.inner);
    let captured = service.clone();
    service
        .schedule(origin, Some(1), Arc::new(move |_| captured.shutdown()))
        .unwrap();
    service
        .schedule_at(at(origin, 100), |_| {
            panic!("shutdown did not discard pending work")
        })
        .unwrap();
    assert_eq!(service.dispatch_at(origin, 64), 1);
    assert!(service.is_empty());
    assert_eq!(service.dispatch_at(at(origin, 100), 64), 0);
    drop(service);
    assert!(weak.upgrade().is_none());
}

#[test]
fn concurrent_dispatch_is_excluded_and_selected_callback_survives_shutdown() {
    let origin = Instant::now();
    let service = TimerService::with_origin(origin);
    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let release_rx = Mutex::new(release_rx);
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = calls.clone();
    service
        .schedule_at(origin, move |_| {
            entered_tx.send(()).unwrap();
            release_rx
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(10))
                .unwrap();
            observed.fetch_add(1, Ordering::SeqCst);
        })
        .unwrap();
    std::thread::scope(|scope| {
        let driver = scope.spawn(|| service.dispatch_at(origin, 64));
        entered_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        assert_eq!(service.dispatch_at(origin, 64), 0);
        let pending = service
            .schedule_at(origin, |_| panic!("shutdown failed"))
            .unwrap();
        assert!(service.contains(pending));
        service.shutdown();
        assert!(!service.contains(pending));
        release_tx.send(()).unwrap();
        assert_eq!(driver.join().unwrap(), 1);
    });
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(!service.inner.dispatching.load(Ordering::Acquire));
    assert_eq!(service.dispatch_at(origin, 64), 0);
}

#[test]
fn concurrent_registration_and_cancellation_preserve_unique_ids_and_links() {
    let origin = Instant::now();
    let service = TimerService::with_origin(origin);
    let barrier = Barrier::new(5);
    let ids = Arc::new(Mutex::new(Vec::new()));
    std::thread::scope(|scope| {
        for _ in 0..4 {
            let ids = ids.clone();
            let service = &service;
            let barrier = &barrier;
            scope.spawn(move || {
                barrier.wait();
                for index in 0..100 {
                    let id = service.schedule_at(at(origin, 500), |_| {}).unwrap();
                    if index % 2 == 0 {
                        assert!(service.cancel(id));
                    }
                    ids.lock().unwrap().push(id);
                }
            });
        }
        barrier.wait();
    });
    assert_eq!(
        ids.lock()
            .unwrap()
            .iter()
            .copied()
            .collect::<HashSet<_>>()
            .len(),
        400
    );
    assert_eq!(service.len(), 200);
    assert_links(&service.inner.state.lock().unwrap().wheel);
    assert_eq!(service.dispatch_at(at(origin, 500), 300), 200);
}

#[test]
fn foreign_and_stale_ids_cannot_affect_another_timer() {
    let origin = Instant::now();
    let first = TimerService::with_origin(origin);
    let second = TimerService::with_origin(origin);
    let a = first.schedule_at(origin, |_| {}).unwrap();
    let b = second.schedule_at(origin, |_| {}).unwrap();
    assert_eq!(a.sequence, b.sequence);
    assert_ne!(a, b);
    assert!(!first.contains(b));
    assert!(!first.cancel(b));
    assert_eq!(first.reset_at(b, origin), Ok(false));
    assert!(first.cancel(a));
    let replacement = first.schedule_at(origin, |_| {}).unwrap();
    assert_ne!(replacement, a);
    assert!(!first.cancel(a));
    assert_eq!(first.reset_at(a, origin), Ok(false));
    assert!(first.contains(replacement));
    assert!(second.contains(b));
}

#[test]
fn shutdown_is_permanent_idempotent_and_shared_by_clones() {
    let origin = Instant::now();
    let service = TimerService::with_origin(origin);
    let clone = service.clone();
    let id = service
        .schedule_at(origin, |_| panic!("closed timer ran"))
        .unwrap();
    clone.shutdown();
    service.shutdown();
    assert!(service.is_empty());
    assert!(!service.contains(id));
    assert!(!service.cancel(id));
    assert_eq!(service.dispatch_at(origin, 64), 0);
    assert_eq!(service.schedule_at(origin, |_| {}), Err(TimerError::Closed));
    assert_eq!(
        service.schedule_once(Duration::ZERO, |_| {}),
        Err(TimerError::Closed)
    );
    assert_eq!(
        service.schedule_interval(Duration::from_millis(1), |_| {}),
        Err(TimerError::Closed)
    );
    assert_eq!(service.reset_at(id, origin), Err(TimerError::Closed));
    assert_eq!(service.reset(id, Duration::ZERO), Err(TimerError::Closed));
    assert_eq!(
        service.next_timeout_at(origin, Duration::from_millis(10)),
        Duration::from_millis(10)
    );
}

#[test]
fn dropping_one_service_clone_does_not_cancel_other_clones() {
    let origin = Instant::now();
    let service = TimerService::with_origin(origin);
    let clone = service.clone();
    let id = service.schedule_at(origin, |_| {}).unwrap();
    drop(service);
    assert!(clone.contains(id));
    assert_eq!(clone.dispatch_at(origin, 1), 1);
}

#[test]
fn duration_overflow_and_invalid_reset_do_not_change_pending_work() {
    assert_eq!(ceil_ticks(Duration::ZERO), Ok(0));
    assert_eq!(ceil_ticks(Duration::from_nanos(1)), Ok(1));
    assert_eq!(ceil_ticks(Duration::from_millis(u64::MAX)), Ok(u64::MAX));
    assert_eq!(
        ceil_ticks(Duration::from_millis(u64::MAX) + Duration::from_nanos(1)),
        Err(TimerError::OutOfRange)
    );
    assert_eq!(ceil_ticks(Duration::MAX), Err(TimerError::OutOfRange));
    let origin = Instant::now();
    let service = TimerService::with_origin(origin);
    let id = service.schedule_at(at(origin, 10), |_| {}).unwrap();
    assert_eq!(
        service.schedule_once(Duration::MAX, |_| {}),
        Err(TimerError::OutOfRange)
    );
    assert_eq!(
        service.schedule_interval(Duration::MAX, |_| {}),
        Err(TimerError::OutOfRange)
    );
    assert_eq!(
        service.reset(id, Duration::MAX),
        Err(TimerError::OutOfRange)
    );
    assert_eq!(pending(&service, id), 10);
    assert_eq!(service.dispatch_at(at(origin, 10), 1), 1);
}

#[test]
fn owner_exhaustion_never_wraps_even_after_a_caught_panic() {
    let next = AtomicU64::new(u64::MAX - 1);
    assert_eq!(allocate_owner(&next), u64::MAX - 1);
    assert!(std::panic::catch_unwind(|| allocate_owner(&next)).is_err());
    assert_eq!(next.load(Ordering::Relaxed), u64::MAX);
}

#[test]
fn sequence_exhaustion_never_reuses_or_partially_inserts_an_id() {
    let mut wheel = TimingWheel::new(Instant::now());
    wheel.next_sequence = u64::MAX - 1;
    let id = wheel.insert(
        1,
        Task {
            callback: Arc::new(|_| {}),
            interval: None,
        },
    );
    assert_eq!(id, u64::MAX - 1);
    assert!(
        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            wheel.insert(
                2,
                Task {
                    callback: Arc::new(|_| {}),
                    interval: None,
                },
            );
        }))
        .is_err()
    );
    assert_eq!(wheel.entries.len(), 1);
    assert_eq!(wheel.next_sequence, u64::MAX);
    assert_links(&wheel);
}

#[test]
fn periodic_overflow_executes_last_occurrence_without_wrapping() {
    let origin = Instant::now();
    let service = TimerService::with_origin(origin);
    let calls = Arc::new(Mutex::new(Vec::new()));
    let sequence = {
        let mut state = service.inner.state.lock().unwrap();
        state.wheel.cursor = u64::MAX - 2;
        state.wheel.observed = u64::MAX - 2;
        state.wheel.insert(
            u64::MAX - 2,
            Task {
                callback: recording_task(&calls),
                interval: Some(5),
            },
        )
    };
    let id = TimerId {
        owner: service.inner.owner,
        sequence,
    };
    assert_eq!(service.dispatch_at(origin, 64), 1);
    assert_eq!(*calls.lock().unwrap(), [id]);
    assert!(!service.contains(id));
    assert_eq!(service.dispatch_at(origin, 64), 0);
}

#[test]
fn errors_implement_display_and_standard_error() {
    fn standard_error(_: &dyn std::error::Error) {}
    for error in [
        TimerError::OutOfRange,
        TimerError::ZeroInterval,
        TimerError::Closed,
    ] {
        standard_error(&error);
        assert!(!error.to_string().is_empty());
    }
}

fn work_budget(maintenance: usize, callbacks: usize) -> DispatchBudget {
    DispatchBudget {
        max_maintenance: maintenance,
        max_callbacks: callbacks,
        max_duration: Duration::MAX,
    }
}

fn drain_budgeted(
    service: &TimerService,
    now: Instant,
    maintenance: usize,
    callbacks: usize,
) -> usize {
    let mut total = 0;
    for round in 0..20_000 {
        let stats = service.dispatch_with_budget_at(now, work_budget(maintenance, callbacks));
        assert!(!stats.busy);
        assert!(stats.maintenance <= maintenance, "round {round}: {stats:?}");
        assert!(stats.callbacks <= callbacks, "round {round}: {stats:?}");
        total += stats.callbacks;
        assert_links(&service.inner.state.lock().unwrap().wheel);
        if !stats.has_pending {
            return total;
        }
        assert_eq!(
            service.next_timeout_at(now, Duration::from_secs(1)),
            Duration::ZERO,
            "unfinished work must not let the poller sleep: round {round}"
        );
        assert!(
            stats.maintenance + stats.callbacks > 0,
            "stalled: {stats:?}"
        );
    }
    panic!("bounded dispatch did not finish");
}

#[test]
fn empty_ready_queue_distinguishes_partial_and_finished_cascades_at_the_same_tick() {
    let origin = Instant::now();
    let service = TimerService::with_origin(origin);
    let calls = Arc::new(Mutex::new(Vec::new()));
    let first = service
        .schedule(at(origin, 257), None, recording_task(&calls))
        .unwrap();
    let second = service
        .schedule(at(origin, 258), None, recording_task(&calls))
        .unwrap();
    // Both deadlines cascade at 256. Each turn uses its entire move budget,
    // but only the first must keep the poller awake.
    let now = at(origin, 256);
    for (pending, wait_ms) in [(true, 0), (false, 1)] {
        let stats = service.dispatch_with_budget_at(now, work_budget(1, 1));
        assert!(!stats.busy);
        assert_eq!((stats.maintenance, stats.callbacks), (1, 0));
        assert_eq!(stats.has_pending, pending);
        assert_eq!(
            service.next_timeout_at(now, Duration::from_secs(1)),
            Duration::from_millis(wait_ms)
        );
    }
    assert!(calls.lock().unwrap().is_empty());
    assert_eq!(service.dispatch_at(at(origin, 257), 1), 1);
    assert_eq!(service.dispatch_at(at(origin, 258), 1), 1);
    assert_eq!(*calls.lock().unwrap(), [first, second]);
}

#[test]
fn empty_ready_queue_keeps_due_siblings_when_maintenance_cannot_progress() {
    for backend in [TimerBackend::Wheel, TimerBackend::RbTree] {
        let origin = Instant::now();
        let service = TimerService::with_origin_backend(origin, backend);
        let now = at(origin, 1);
        for _ in 0..2 {
            service.schedule_at(now, |_| {}).unwrap();
        }
        let first = service.dispatch_with_budget_at(now, work_budget(1, 1));
        assert_eq!(first.callbacks, 1);
        // The cursor has reached the cutoff, but a sibling is still due.
        let blocked = service.dispatch_with_budget_at(now, work_budget(0, 1));
        assert!(!blocked.busy);
        assert_eq!((blocked.maintenance, blocked.callbacks), (0, 0));
        assert!(blocked.has_pending);
        assert_eq!(
            service.next_timeout_at(now, Duration::from_secs(1)),
            Duration::ZERO
        );
        let last = service.dispatch_with_budget_at(now, work_budget(1, 1));
        assert_eq!(last.callbacks, 1);
        assert!(!last.has_pending);
        assert!(service.is_empty());
    }
}

#[test]
fn dispatch_budget_bitmap_selection_skips_current_coarse_slot_from_next_revolution() {
    let origin = Instant::now();
    let service = TimerService::with_origin(origin);
    assert_eq!(service.dispatch_at(at(origin, 1), 1), 0);
    let calls = Arc::new(Mutex::new(Vec::new()));
    let far = service
        .schedule(at(origin, 65_536), None, recording_task(&calls))
        .unwrap();
    let near = service
        .schedule(at(origin, 257), None, recording_task(&calls))
        .unwrap();
    {
        let state = service.inner.state.lock().unwrap();
        let wheel = &state.wheel;
        assert_eq!(wheel.cursor, 1);
        assert_eq!(wheel.entries[&far.sequence].bucket, SLOTS);
        assert_eq!(wheel.entries[&near.sequence].bucket, SLOTS + 1);
        assert_eq!(wheel.next_activation().map(|(_, tick)| tick), Some(256));
        assert_links(wheel);
    }
    assert_eq!(
        service.next_timeout_at(at(origin, 1), Duration::from_secs(100)),
        Duration::from_millis(255)
    );
    assert_eq!(drain_budgeted(&service, at(origin, 256), 1, 1), 0);
    assert_eq!(drain_budgeted(&service, at(origin, 257), 1, 1), 1);
    assert_eq!(*calls.lock().unwrap(), [near]);
    assert_eq!(drain_budgeted(&service, at(origin, 65_535), 1, 1), 0);
    assert_eq!(drain_budgeted(&service, at(origin, 65_536), 1, 1), 1);
    assert_eq!(*calls.lock().unwrap(), [near, far]);
}

#[test]
fn dispatch_budget_defaults_and_public_shorthands_are_usable() {
    let budget = DispatchBudget::default();
    assert_eq!(budget.max_maintenance, 256);
    assert_eq!(budget.max_callbacks, 64);
    assert_eq!(budget.max_duration, Duration::from_millis(1));
    let origin = Instant::now();
    let service = TimerService::with_origin(origin);
    let calls = Arc::new(Mutex::new(Vec::new()));
    for _ in 0..3 {
        service
            .schedule(origin, None, recording_task(&calls))
            .unwrap();
    }
    let stats = service.dispatch_with_budget(work_budget(0, 1));
    assert_eq!(stats.maintenance, 0);
    assert_eq!(stats.callbacks, 1);
    assert!(stats.has_pending);
    assert!(!stats.busy);
    assert_eq!(service.dispatch(0), 0);
    assert_eq!(service.len(), 2);
    // The compatibility wrapper's soft 1ms limit may expire under OS scheduling.
    let compatibility_count = service.dispatch(1);
    assert!(compatibility_count <= 1);
    assert_eq!(calls.lock().unwrap().len(), 1 + compatibility_count);
    assert_eq!(service.len(), 2 - compatibility_count);
    let stats = service.dispatch_with_budget(work_budget(0, 2));
    assert_eq!(stats.callbacks, 2 - compatibility_count);
    assert!(!stats.has_pending);
    assert_eq!(calls.lock().unwrap().len(), 3);
}

#[test]
fn dispatch_budget_zero_duration_performs_neither_maintenance_nor_callbacks() {
    let origin = Instant::now();
    let service = TimerService::with_origin(origin);
    let calls = Arc::new(Mutex::new(Vec::new()));
    let ready = service
        .schedule(origin, None, recording_task(&calls))
        .unwrap();
    let coarse = service
        .schedule(at(origin, 65_793), None, recording_task(&calls))
        .unwrap();
    let before = {
        let state = service.inner.state.lock().unwrap();
        (
            state.wheel.cursor,
            state.wheel.entries[&coarse.sequence].bucket,
        )
    };
    let stats = service.dispatch_with_budget_at(
        at(origin, 70_000),
        DispatchBudget {
            max_duration: Duration::ZERO,
            ..work_budget(usize::MAX, usize::MAX)
        },
    );
    assert_eq!(stats.maintenance, 0);
    assert_eq!(stats.callbacks, 0);
    assert!(stats.has_pending);
    assert!(!stats.busy);
    assert!(service.contains(ready));
    assert!(calls.lock().unwrap().is_empty());
    let state = service.inner.state.lock().unwrap();
    assert_eq!(
        (
            state.wheel.cursor,
            state.wheel.entries[&coarse.sequence].bucket
        ),
        before
    );
    assert_links(&state.wheel);
    drop(state);
    assert_eq!(drain_budgeted(&service, at(origin, 70_000), 2, 1), 2);
}

#[test]
fn dispatch_budget_large_shared_coarse_bucket_moves_only_two_or_three_nodes_per_turn() {
    for maintenance in [2, 3] {
        let origin = Instant::now();
        let service = TimerService::with_origin(origin);
        let calls = Arc::new(Mutex::new(Vec::new()));
        let ids: Vec<_> = (0..1025)
            .map(|_| {
                service
                    .schedule(at(origin, 65_793), None, recording_task(&calls))
                    .unwrap()
            })
            .collect();
        let coarse_bucket =
            service.inner.state.lock().unwrap().wheel.entries[&ids[0].sequence].bucket;
        assert_eq!(coarse_bucket / SLOTS, 2);
        let now = at(origin, 70_000);
        let mut total_moved = 0;
        let mut rounds = 0;
        loop {
            let before: BTreeMap<_, _> = {
                let state = service.inner.state.lock().unwrap();
                state
                    .wheel
                    .entries
                    .iter()
                    .map(|(&id, entry)| (id, entry.bucket))
                    .collect()
            };
            let stats = service.dispatch_with_budget_at(now, work_budget(maintenance, 0));
            rounds += 1;
            assert_eq!(stats.callbacks, 0);
            assert!(stats.maintenance > 0 && stats.maintenance <= maintenance);
            assert!(stats.has_pending);
            assert!(!stats.busy);
            total_moved += stats.maintenance;
            let state = service.inner.state.lock().unwrap();
            let wheel = &state.wheel;
            let changed = wheel
                .entries
                .iter()
                .filter(|(id, entry)| before[id] != entry.bucket)
                .count();
            assert!(changed <= stats.maintenance);
            assert!(changed <= maintenance);
            assert_eq!(wheel.observed, 70_000);
            assert_links(wheel);
            if wheel.buckets[coarse_bucket].head.is_some() {
                assert_eq!(
                    wheel.cursor, 65_536,
                    "partial bucket must hold its progress position"
                );
                assert!(wheel.cursor < wheel.observed);
            }
            let maintenance_pending = wheel
                .next_activation()
                .is_some_and(|(_, tick)| tick <= wheel.observed);
            drop(state);
            assert_eq!(
                service.next_timeout_at(now, Duration::from_secs(1)),
                Duration::ZERO
            );
            if !maintenance_pending {
                break;
            }
            assert!(rounds < ids.len() * LEVELS);
        }
        assert!(rounds > ids.len() / maintenance);
        assert!(
            total_moved >= ids.len() * 2,
            "coarse timers must cascade through multiple levels"
        );
        assert!(calls.lock().unwrap().is_empty());
        assert_eq!(drain_budgeted(&service, now, 0, 7), ids.len());
        let seen: HashSet<_> = calls.lock().unwrap().iter().copied().collect();
        assert_eq!(seen, ids.into_iter().collect());
        assert!(service.is_empty());
    }
}

#[test]
fn dispatch_budget_ready_callbacks_are_independent_of_zero_maintenance_budget() {
    let origin = Instant::now();
    let service = TimerService::with_origin(origin);
    let calls = Arc::new(Mutex::new(Vec::new()));
    let ready: Vec<_> = (0..7)
        .map(|_| {
            service
                .schedule(origin, None, recording_task(&calls))
                .unwrap()
        })
        .collect();
    let coarse = service
        .schedule(at(origin, 65_793), None, recording_task(&calls))
        .unwrap();
    let bucket = service.inner.state.lock().unwrap().wheel.entries[&coarse.sequence].bucket;
    for expected in [3, 3, 1] {
        let stats = service.dispatch_with_budget_at(at(origin, 70_000), work_budget(0, 3));
        assert_eq!(stats.maintenance, 0);
        assert_eq!(stats.callbacks, expected);
        assert!(
            stats.has_pending,
            "unmaintained coarse work remains even after READY is drained"
        );
        assert!(!stats.busy);
        let state = service.inner.state.lock().unwrap();
        assert_eq!(state.wheel.cursor, 0);
        assert_eq!(state.wheel.entries[&coarse.sequence].bucket, bucket);
        assert_links(&state.wheel);
    }
    assert_eq!(
        calls
            .lock()
            .unwrap()
            .iter()
            .copied()
            .collect::<HashSet<_>>(),
        ready.into_iter().collect()
    );
    assert_eq!(drain_budgeted(&service, at(origin, 70_000), 2, 1), 1);
}

#[test]
fn dispatch_budget_zero_callbacks_can_finish_maintenance_without_executing_ready_work() {
    let origin = Instant::now();
    let service = TimerService::with_origin(origin);
    let calls = Arc::new(Mutex::new(Vec::new()));
    for _ in 0..11 {
        service
            .schedule(at(origin, 65_793), None, recording_task(&calls))
            .unwrap();
    }
    let stats = service.dispatch_with_budget_at(at(origin, 70_000), work_budget(usize::MAX, 0));
    assert!(stats.maintenance >= 22);
    assert_eq!(stats.callbacks, 0);
    assert!(stats.has_pending);
    assert!(calls.lock().unwrap().is_empty());
    {
        let state = service.inner.state.lock().unwrap();
        assert_eq!(state.wheel.cursor, 70_000);
        assert!(
            state
                .wheel
                .entries
                .values()
                .all(|entry| entry.bucket == READY)
        );
        assert_links(&state.wheel);
    }
    assert_eq!(drain_budgeted(&service, at(origin, 70_000), 0, 2), 11);
}

#[test]
fn dispatch_budget_partial_bucket_head_middle_tail_cancel_reset_and_insert_preserve_deadlines() {
    for reset in [false, true] {
        let origin = Instant::now();
        let service = TimerService::with_origin(origin);
        let calls = Arc::new(Mutex::new(Vec::new()));
        let mut oracle = BTreeMap::new();
        let ids: Vec<_> = (0..19)
            .map(|_| {
                let id = service
                    .schedule(at(origin, 65_793), None, recording_task(&calls))
                    .unwrap();
                oracle.insert(id.sequence, 65_793);
                id
            })
            .collect();
        let bucket = service.inner.state.lock().unwrap().wheel.entries[&ids[0].sequence].bucket;
        let stats = service.dispatch_with_budget_at(at(origin, 70_000), work_budget(2, 0));
        assert_eq!(stats.maintenance, 2);
        assert!(stats.has_pending);
        let remaining = {
            let state = service.inner.state.lock().unwrap();
            let mut sequences = Vec::new();
            let mut next = state.wheel.buckets[bucket].head;
            while let Some(sequence) = next {
                sequences.push(sequence);
                next = state.wheel.entries[&sequence].next;
            }
            sequences
        };
        assert_eq!(remaining.len(), ids.len() - 2);
        let selected = [
            remaining[0],
            remaining[remaining.len() / 2],
            *remaining.last().unwrap(),
        ];
        for (sequence, deadline) in selected.into_iter().zip([65_537, 70_001, 1_000_000]) {
            let id = TimerId {
                owner: service.inner.owner,
                sequence,
            };
            if reset {
                assert_eq!(service.reset_at(id, at(origin, deadline)), Ok(true));
                oracle.insert(sequence, deadline);
            } else {
                assert!(service.cancel(id));
                oracle.remove(&sequence);
            }
            assert_links(&service.inner.state.lock().unwrap().wheel);
        }
        // Add before cursor, earlier than the unfinished bucket, and after target.
        for deadline in [1, 65_538, 65_794, 80_000] {
            let id = service
                .schedule(at(origin, deadline), None, recording_task(&calls))
                .unwrap();
            oracle.insert(id.sequence, deadline);
            assert_links(&service.inner.state.lock().unwrap().wheel);
        }
        for now in [70_000, 70_001, 79_999, 80_000, 999_999, 1_000_000] {
            let expected = oracle.values().filter(|&&deadline| deadline <= now).count();
            assert_eq!(drain_budgeted(&service, at(origin, now), 2, 3), expected);
            let fired = std::mem::take(&mut *calls.lock().unwrap());
            assert_eq!(fired.len(), expected);
            for id in fired {
                let deadline = oracle
                    .remove(&id.sequence)
                    .expect("unknown, cancelled, or duplicate callback");
                assert!(
                    deadline <= now,
                    "reset/inserted callback ran before its new deadline"
                );
            }
            assert_eq!(service.len(), oracle.len());
        }
        assert!(oracle.is_empty());
        assert!(service.is_empty());
    }
}

#[test]
fn dispatch_budget_cross_level_large_jumps_match_a_deadline_oracle_over_many_turns() {
    let origin = Instant::now();
    let service = TimerService::with_origin(origin);
    let calls = Arc::new(Mutex::new(Vec::new()));
    let mut oracle = BTreeMap::new();
    let bases = [
        0,
        1,
        254,
        255,
        256,
        257,
        511,
        512,
        65_535,
        65_536,
        65_537,
        16_777_215,
        16_777_216,
        16_777_217,
        4_294_967_295,
        4_294_967_296,
        4_294_967_297,
        1_099_511_627_777,
    ];
    let mut seed = 0x3b29_ace7_14d0_385fu64;
    for index in 0..360 {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        let deadline = bases[index % bases.len()] + seed % 17;
        let id = service
            .schedule(at(origin, deadline), None, recording_task(&calls))
            .unwrap();
        oracle.insert(id.sequence, deadline);
    }
    for (index, now) in [257, 65_536, 16_777_217, 4_294_967_297, 1_099_511_627_800]
        .into_iter()
        .enumerate()
    {
        let expected = oracle.values().filter(|&&deadline| deadline <= now).count();
        let maintenance = 2 + index % 2;
        let callbacks = 3 - index % 2;
        let mut observed = 0;
        for round in 0..5000 {
            let stats = service
                .dispatch_with_budget_at(at(origin, now), work_budget(maintenance, callbacks));
            assert!(stats.maintenance <= maintenance);
            assert!(stats.callbacks <= callbacks);
            assert!(!stats.busy);
            let fired = std::mem::take(&mut *calls.lock().unwrap());
            assert_eq!(fired.len(), stats.callbacks);
            observed += fired.len();
            for id in fired {
                let deadline = oracle
                    .remove(&id.sequence)
                    .expect("callback was lost, repeated, or unregistered");
                assert!(
                    deadline <= now,
                    "early callback at jump {index}, round {round}"
                );
            }
            assert_eq!(service.len(), oracle.len());
            assert_links(&service.inner.state.lock().unwrap().wheel);
            if !stats.has_pending {
                break;
            }
            assert_eq!(
                service.next_timeout_at(at(origin, now), Duration::from_secs(1)),
                Duration::ZERO
            );
            assert!(stats.maintenance + stats.callbacks > 0);
            assert!(round < 4999, "large jump did not converge");
        }
        assert_eq!(observed, expected, "jump {index}");
    }
    assert!(oracle.is_empty());
    assert!(service.is_empty());
}

#[test]
fn dispatch_budget_backwards_samples_keep_observed_cutoff_and_pending_timeout() {
    let origin = Instant::now();
    let service = TimerService::with_origin(origin);
    let calls = Arc::new(Mutex::new(Vec::new()));
    for _ in 0..17 {
        service
            .schedule(at(origin, 65_793), None, recording_task(&calls))
            .unwrap();
    }
    let future = service
        .schedule(at(origin, 70_001), None, recording_task(&calls))
        .unwrap();
    let stats = service.dispatch_with_budget_at(at(origin, 70_000), work_budget(2, 0));
    assert!(stats.has_pending);
    assert_eq!(service.inner.state.lock().unwrap().wheel.observed, 70_000);
    assert_eq!(
        service.next_timeout_at(origin, Duration::from_secs(1)),
        Duration::ZERO
    );
    assert_eq!(drain_budgeted(&service, origin, 2, 3), 17);
    assert_eq!(service.inner.state.lock().unwrap().wheel.cursor, 70_000);
    assert_eq!(service.inner.state.lock().unwrap().wheel.observed, 70_000);
    assert!(service.contains(future));
    assert_eq!(drain_budgeted(&service, at(origin, 69_999), 2, 3), 0);
    assert_eq!(drain_budgeted(&service, at(origin, 70_001), 2, 3), 1);
    assert_eq!(calls.lock().unwrap().len(), 18);
}

#[test]
fn dispatch_budget_periodic_coalescing_uses_observed_cutoff_not_lagging_cursor() {
    let origin = Instant::now();
    let service = TimerService::with_origin(origin);
    let calls = Arc::new(Mutex::new(Vec::new()));
    let periodic = service
        .schedule(origin, Some(7), recording_task(&calls))
        .unwrap();
    for _ in 0..65 {
        service
            .schedule(at(origin, 65_793), None, recording_task(&calls))
            .unwrap();
    }
    let now = at(origin, 1_000_000);
    let stats = service.dispatch_with_budget_at(now, work_budget(2, 1));
    assert_eq!(stats.maintenance, 2);
    assert_eq!(stats.callbacks, 1);
    assert!(stats.has_pending);
    {
        let state = service.inner.state.lock().unwrap();
        assert!(state.wheel.cursor < state.wheel.observed);
        assert_eq!(state.wheel.observed, 1_000_000);
        assert_links(&state.wheel);
    }
    assert_eq!(*calls.lock().unwrap(), [periodic]);
    assert_eq!(pending(&service, periodic), 1_000_006);
    assert_eq!(drain_budgeted(&service, now, 2, 3), 65);
    assert_eq!(
        calls
            .lock()
            .unwrap()
            .iter()
            .filter(|&&id| id == periodic)
            .count(),
        1
    );
    assert_eq!(pending(&service, periodic), 1_000_006);
    assert_eq!(drain_budgeted(&service, at(origin, 1_000_005), 2, 3), 0);
    assert_eq!(drain_budgeted(&service, at(origin, 1_000_006), 2, 3), 1);
    assert_eq!(pending(&service, periodic), 1_000_013);
    assert!(service.cancel(periodic));
}

#[test]
fn dispatch_budget_shutdown_clears_partially_cascaded_nodes_and_releases_captures() {
    let origin = Instant::now();
    let service = TimerService::with_origin(origin);
    let mut probes = Vec::new();
    for _ in 0..19 {
        let (callback, dropped, unlocked) = probe_callback(&service);
        service
            .schedule(at(origin, 65_793), None, callback)
            .unwrap();
        probes.push((dropped, unlocked));
    }
    let stats = service.dispatch_with_budget_at(at(origin, 70_000), work_budget(2, 0));
    assert_eq!(stats.maintenance, 2);
    assert!(stats.has_pending);
    service.shutdown();
    assert!(service.is_empty());
    assert_links(&service.inner.state.lock().unwrap().wheel);
    for (dropped, unlocked) in probes {
        assert_eq!(dropped.load(Ordering::SeqCst), 1);
        assert!(unlocked.load(Ordering::SeqCst));
    }
    let stats = service.dispatch_with_budget_at(at(origin, 1_000_000), work_budget(2, 3));
    assert_eq!(stats.maintenance, 0);
    assert_eq!(stats.callbacks, 0);
    assert!(!stats.has_pending);
    assert!(!stats.busy);
    assert_eq!(
        service.next_timeout_at(origin, Duration::from_secs(1)),
        Duration::from_secs(1)
    );
}

#[test]
fn dispatch_budget_callback_shutdown_interrupts_work_and_clears_pending_stats() {
    let origin = Instant::now();
    let service = TimerService::with_origin(origin);
    let callback_service = service.clone();
    service
        .schedule_at(origin, move |_| callback_service.shutdown())
        .unwrap();
    for _ in 0..19 {
        service
            .schedule_at(at(origin, 65_793), |_| {
                panic!("shutdown failed to discard pending callback")
            })
            .unwrap();
    }
    let stats = service.dispatch_with_budget_at(at(origin, 70_000), work_budget(2, 64));
    assert!(stats.maintenance <= 2);
    assert_eq!(stats.callbacks, 1);
    assert!(!stats.has_pending);
    assert!(!stats.busy);
    assert!(service.is_empty());
    assert_links(&service.inner.state.lock().unwrap().wheel);
}

#[test]
fn dispatch_budget_concurrent_and_recursive_dispatch_report_busy_without_work() {
    let origin = Instant::now();
    let service = TimerService::with_origin(origin);
    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let release_rx = Mutex::new(release_rx);
    let callback_service = service.clone();
    service
        .schedule_at(origin, move |_| {
            let recursive = callback_service.dispatch_with_budget_at(origin, work_budget(2, 3));
            assert!(recursive.busy);
            assert_eq!(recursive.maintenance, 0);
            assert_eq!(recursive.callbacks, 0);
            entered_tx.send(()).unwrap();
            release_rx
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(10))
                .unwrap();
        })
        .unwrap();
    service.schedule_at(origin, |_| {}).unwrap();
    std::thread::scope(|scope| {
        let driver = scope.spawn(|| service.dispatch_with_budget_at(origin, work_budget(2, 3)));
        entered_rx.recv_timeout(Duration::from_secs(10)).unwrap();
        let busy = service.dispatch_with_budget_at(origin, work_budget(2, 3));
        release_tx.send(()).unwrap();
        let finished = driver.join().unwrap();
        assert!(busy.busy);
        assert_eq!(busy.maintenance, 0);
        assert_eq!(busy.callbacks, 0);
        // Pending work is intentionally not sampled on the busy fast path.
        assert!(!finished.busy);
        assert_eq!(finished.callbacks, 2);
        assert!(!finished.has_pending);
    });
    let stats = service.dispatch_with_budget_at(origin, work_budget(2, 3));
    assert!(!stats.busy);
    assert_eq!(stats.callbacks, 0);
    assert!(!service.inner.dispatching.load(Ordering::Acquire));
}

#[test]
fn dispatch_budget_callback_overrun_yields_before_selecting_another_callback_without_sleep() {
    let origin = Instant::now();
    let service = TimerService::with_origin(origin);
    let callback_service = service.clone();
    let calls = Arc::new(AtomicUsize::new(0));
    let observed = calls.clone();
    let duration = Duration::from_millis(10);
    service
        .schedule_at(origin, move |_| {
            observed.fetch_add(1, Ordering::SeqCst);
            for _ in 0..2 {
                let observed = observed.clone();
                callback_service
                    .schedule_at(origin, move |_| {
                        observed.fetch_add(1, Ordering::SeqCst);
                    })
                    .unwrap();
            }
            // Begin timing only after entry: the dispatch must already have spent
            // at least this long when it attempts to select the second callback.
            let entered = Instant::now();
            while entered.elapsed() < duration {
                std::hint::spin_loop();
            }
        })
        .unwrap();
    let budget = DispatchBudget {
        max_duration: duration,
        ..work_budget(0, 3)
    };
    let mut ran = false;
    for _ in 0..32 {
        let stats = service.dispatch_with_budget_at(origin, budget);
        assert_eq!(stats.maintenance, 0);
        assert!(stats.has_pending);
        if stats.callbacks == 0 {
            // An OS preemption before the first selection may spend the entire
            // soft limit. No callback was selected; retry without assuming speed.
            assert_eq!(calls.load(Ordering::SeqCst), 0);
            continue;
        }
        assert_eq!(stats.callbacks, 1);
        assert!(stats.elapsed >= duration);
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(service.len(), 2);
        ran = true;
        break;
    }
    assert!(
        ran,
        "no callback could be selected in 32 independent time slices"
    );
    assert_eq!(drain_budgeted(&service, origin, 0, 3), 2);
    assert_eq!(calls.load(Ordering::SeqCst), 3);
}
