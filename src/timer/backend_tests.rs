//! Tests for the production intrusive tree and backend-independent contracts.

use super::*;
use std::collections::{BTreeMap, HashSet};
use std::sync::Barrier;
use std::sync::atomic::AtomicUsize;

const BACKENDS: [TimerBackend; 2] = [TimerBackend::Wheel, TimerBackend::RbTree];

fn at(origin: Instant, tick: u64) -> Instant {
    origin + Duration::from_millis(tick)
}
fn budget(maintenance: usize, callbacks: usize) -> DispatchBudget {
    DispatchBudget {
        max_maintenance: maintenance,
        max_callbacks: callbacks,
        max_duration: Duration::MAX,
    }
}

fn assert_tree(wheel: &TimingWheel) {
    fn walk(
        wheel: &TimingWheel,
        id: Option<u64>,
        parent: Option<u64>,
        lower: Option<(u64, u64)>,
        upper: Option<(u64, u64)>,
        seen: &mut HashSet<u64>,
    ) -> usize {
        let Some(id) = id else {
            return 1;
        };
        assert!(seen.insert(id), "cycle or duplicate event {id}");
        let event = &wheel.entries[&id];
        let key = (event.deadline, id);
        assert!(lower.is_none_or(|lower| lower < key));
        assert!(upper.is_none_or(|upper| key < upper));
        assert!(event.rb.linked);
        assert_eq!(event.bucket, READY + 1);
        assert_eq!(event.rb.parent, parent);
        assert!(event.previous.is_none() && event.next.is_none());
        if event.rb.red {
            for child in [event.rb.left, event.rb.right].into_iter().flatten() {
                assert!(!wheel.entries[&child].rb.red, "consecutive red nodes");
            }
        }
        let left = walk(wheel, event.rb.left, Some(id), lower, Some(key), seen);
        let right = walk(wheel, event.rb.right, Some(id), Some(key), upper, seen);
        assert_eq!(left, right, "black height differs at {id}");
        left + usize::from(!event.rb.red)
    }
    assert_eq!(wheel.backend, TimerBackend::RbTree);
    if let Some(root) = wheel.root {
        assert!(!wheel.entries[&root].rb.red);
    }
    let mut seen = HashSet::new();
    walk(wheel, wheel.root, None, None, None, &mut seen);
    let expected_min = seen
        .iter()
        .min_by_key(|&&id| (wheel.entries[&id].deadline, id))
        .copied();
    assert_eq!(wheel.minimum, expected_min);
    let mut node = wheel.buckets[READY].head;
    let mut previous = None;
    while let Some(id) = node {
        assert!(seen.insert(id), "event is in both tree and READY");
        let event = &wheel.entries[&id];
        assert!(!event.rb.linked);
        assert!(event.rb.parent.is_none() && event.rb.left.is_none() && event.rb.right.is_none());
        assert_eq!(event.bucket, READY);
        assert_eq!(event.previous, previous);
        assert!(event.deadline <= wheel.cursor);
        previous = node;
        node = event.next;
    }
    assert_eq!(wheel.buckets[READY].tail, previous);
    assert_eq!(seen.len(), wheel.entries.len(), "unindexed event");
    assert!(
        wheel.buckets[..READY]
            .iter()
            .all(|bucket| bucket.head.is_none() && bucket.tail.is_none())
    );
    assert!(wheel.occupied.iter().flatten().all(|&word| word == 0));
}

fn random(seed: &mut u64) -> u64 {
    *seed ^= *seed << 13;
    *seed ^= *seed >> 7;
    *seed ^= *seed << 17;
    *seed
}

#[test]
fn backend_selection_and_serde_are_explicit_and_strict() {
    assert_eq!(TimerBackend::default(), TimerBackend::Wheel);
    assert_eq!(TimerService::new().backend(), TimerBackend::Wheel);
    for (backend, text) in [
        (TimerBackend::Wheel, "wheel"),
        (TimerBackend::RbTree, "rbtree"),
    ] {
        assert_eq!(TimerService::with_backend(backend).backend(), backend);
        assert_eq!(
            serde_json::to_value(backend).unwrap(),
            serde_json::json!(text)
        );
        assert_eq!(
            serde_json::from_value::<TimerBackend>(serde_json::json!(text)).unwrap(),
            backend
        );
    }
    for invalid in ["Wheel", "RbTree", "rb_tree", "btree", "0", "null"] {
        assert!(serde_json::from_value::<TimerBackend>(serde_json::json!(invalid)).is_err());
    }
    for invalid in [
        serde_json::json!(0),
        serde_json::json!(null),
        serde_json::json!({"wheel": {}}),
        serde_json::json!({"rbtree": {}}),
    ] {
        assert!(serde_json::from_value::<TimerBackend>(invalid).is_err());
    }
}

#[test]
fn intrusive_tree_rotations_transplants_and_equal_deadlines_preserve_identity() {
    for reverse in [false, true] {
        let mut wheel = TimingWheel::with_backend(Instant::now(), TimerBackend::RbTree);
        let mut ids = Vec::new();
        for n in 0..384 {
            let deadline = if reverse { 384 - n } else { n + 1 };
            let callback: Callback = Arc::new(move |_| {
                let _ = n;
            });
            let id = wheel.insert(
                deadline,
                Task {
                    callback: callback.clone(),
                    interval: None,
                },
            );
            ids.push((id, callback));
            assert_tree(&wheel);
        }
        // All insertion paths rotate on these ordered inputs. Alternating root
        // and minimum deletion exercises both-child successor transplants.
        for n in 0..384 {
            let id = if n % 2 == 0 {
                wheel.root.unwrap()
            } else {
                wheel.minimum.unwrap()
            };
            let original = &ids[id as usize].1;
            assert!(Arc::ptr_eq(&wheel.entries[&id].task.callback, original));
            let removed = wheel.remove(id).unwrap();
            assert!(Arc::ptr_eq(&removed.task.callback, original));
            for (&other, event) in &wheel.entries {
                assert!(Arc::ptr_eq(&event.task.callback, &ids[other as usize].1));
            }
            assert_tree(&wheel);
        }
        for _ in 0..257 {
            wheel.insert(
                17,
                Task {
                    callback: Arc::new(|_| {}),
                    interval: None,
                },
            );
            assert_tree(&wheel);
        }
        while let Some(id) = wheel.root {
            wheel.remove(id);
            assert_tree(&wheel);
        }
    }
}

#[test]
fn intrusive_tree_three_seed_insert_remove_reset_matches_btree_oracle() {
    for mut seed in [
        0x19ab_37de_2221_1023,
        0xfeed_baab_5511_7273,
        0x7afa_19ff_1289_0001,
    ] {
        let mut wheel = TimingWheel::with_backend(Instant::now(), TimerBackend::RbTree);
        let mut oracle = BTreeMap::<u64, (u64, Callback)>::new();
        for _ in 0..6000 {
            let sample = random(&mut seed);
            let deadline = 1 + random(&mut seed) % 100_000;
            if oracle.is_empty() || sample % 10 < 5 && oracle.len() < 200 {
                let callback: Callback = Arc::new(move |_| {
                    let _ = sample;
                });
                let id = wheel.insert(
                    deadline,
                    Task {
                        callback: callback.clone(),
                        interval: None,
                    },
                );
                oracle.insert(id, (deadline, callback));
            } else {
                let index = random(&mut seed) as usize % oracle.len();
                let id = *oracle.keys().nth(index).unwrap();
                if sample % 10 < 8 {
                    assert!(wheel.reset(id, deadline));
                    oracle.get_mut(&id).unwrap().0 = deadline;
                } else if sample % 10 == 8 {
                    assert!(wheel.remove(id).is_some());
                    oracle.remove(&id);
                } else {
                    // The minimum is an actual production-tree index, not a
                    // second ordered container that could mask link defects.
                    let id = wheel.minimum.unwrap();
                    assert!(wheel.remove(id).is_some());
                    oracle.remove(&id);
                }
            }
            assert_tree(&wheel);
            assert_eq!(wheel.entries.len(), oracle.len());
            for (&id, (deadline, callback)) in &oracle {
                assert_eq!(wheel.entries[&id].deadline, *deadline);
                assert!(Arc::ptr_eq(&wheel.entries[&id].task.callback, callback));
            }
            let expected = oracle
                .iter()
                .map(|(&id, (deadline, _))| (*deadline, id))
                .min();
            assert_eq!(
                wheel.minimum.map(|id| (wheel.entries[&id].deadline, id)),
                expected
            );
        }
    }
}

#[test]
fn both_backends_match_shared_randomized_deadline_and_periodic_model() {
    for initial_seed in [
        0x1234_9988_7321_ffff,
        0x7711_abcd_9834_0099,
        0x3210_5555_6789_1212,
    ] {
        let origin = Instant::now();
        let services = BACKENDS.map(|backend| TimerService::with_origin_backend(origin, backend));
        let records: [_; 2] = std::array::from_fn(|_| Arc::new(Mutex::new(Vec::new())));
        let mut oracle = BTreeMap::<usize, (u64, Option<u64>, [TimerId; 2])>::new();
        let mut seed = initial_seed;
        let mut now = 0;
        for logical in 0..1800 {
            let sample = random(&mut seed);
            match sample % 5 {
                0 | 1 => {
                    let deadline = now + random(&mut seed) % 257;
                    let interval = (sample % 7 == 0).then_some(1 + sample % 19);
                    let ids = std::array::from_fn(|index| {
                        let records = records[index].clone();
                        services[index]
                            .schedule(
                                at(origin, deadline),
                                interval,
                                Arc::new(move |id| {
                                    records.lock().unwrap().push((logical, id));
                                }),
                            )
                            .unwrap()
                    });
                    oracle.insert(logical, (deadline, interval, ids));
                }
                2 | 3 if !oracle.is_empty() => {
                    let key = *oracle.keys().nth(sample as usize % oracle.len()).unwrap();
                    let &(_, _, ids) = &oracle[&key];
                    if sample % 5 == 2 {
                        for index in 0..2 {
                            assert!(services[index].cancel(ids[index]));
                        }
                        oracle.remove(&key);
                    } else {
                        let deadline = now + sample % 513;
                        for index in 0..2 {
                            assert_eq!(
                                services[index].reset_at(ids[index], at(origin, deadline)),
                                Ok(true)
                            );
                        }
                        oracle.get_mut(&key).unwrap().0 = deadline;
                    }
                }
                _ => {
                    now += sample % 101;
                    let expected: Vec<_> = oracle
                        .iter()
                        .filter(|(_, (deadline, _, _))| *deadline <= now)
                        .map(|(&key, _)| key)
                        .collect();
                    for index in 0..2 {
                        let stats = services[index].dispatch_with_budget_at(
                            at(origin, now),
                            budget(usize::MAX, usize::MAX),
                        );
                        assert_eq!(stats.callbacks, expected.len());
                        assert!(!stats.has_pending);
                        let mut actual = std::mem::take(&mut *records[index].lock().unwrap());
                        for &(logical, id) in &actual {
                            assert_eq!(id, oracle[&logical].2[index]);
                        }
                        actual.sort_by_key(|&(logical, _)| logical);
                        assert_eq!(
                            actual
                                .into_iter()
                                .map(|(logical, _)| logical)
                                .collect::<Vec<_>>(),
                            expected
                        );
                    }
                    oracle.retain(|_, (deadline, interval, _)| {
                        if *deadline <= now {
                            if let Some(interval) = interval {
                                *deadline += ((now - *deadline) / *interval + 1) * *interval;
                            } else {
                                return false;
                            }
                        }
                        true
                    });
                }
            }
            for (index, service) in services.iter().enumerate() {
                assert_eq!(service.len(), oracle.len());
                let state = service.inner.state.lock().unwrap();
                if index == 1 {
                    assert_tree(&state.wheel);
                }
                for &(deadline, _, ids) in oracle.values() {
                    assert_eq!(state.wheel.entries[&ids[index].sequence].deadline, deadline);
                }
            }
        }
        for service in services {
            service.shutdown();
        }
    }
}

#[test]
fn shared_rounding_timeout_independent_budgets_and_observed_backlog() {
    for backend in BACKENDS {
        let origin = Instant::now();
        let service = TimerService::with_origin_backend(origin, backend);
        let calls = Arc::new(AtomicUsize::new(0));
        for _ in 0..23 {
            let calls = calls.clone();
            service
                .schedule_at(at(origin, 65_792) + Duration::from_nanos(1), move |_| {
                    calls.fetch_add(1, Ordering::SeqCst);
                })
                .unwrap();
        }
        assert_eq!(
            service
                .dispatch_with_budget_at(at(origin, 65_792), budget(1000, 1000))
                .callbacks,
            0
        );
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        let now = at(origin, 70_000);
        let no_work = service.dispatch_with_budget_at(now, budget(0, 100));
        assert_eq!((no_work.maintenance, no_work.callbacks), (0, 0));
        assert!(no_work.has_pending);
        assert_eq!(
            service.next_timeout_at(origin, Duration::from_secs(1)),
            Duration::ZERO
        );
        let zero_time = service.dispatch_with_budget_at(
            now,
            DispatchBudget {
                max_duration: Duration::ZERO,
                ..budget(100, 100)
            },
        );
        assert_eq!((zero_time.maintenance, zero_time.callbacks), (0, 0));
        let maintenance_only = service.dispatch_with_budget_at(now, budget(2, 0));
        assert_eq!(maintenance_only.maintenance, 2);
        assert_eq!(maintenance_only.callbacks, 0);
        assert!(maintenance_only.has_pending);
        let ready_before = {
            let state = service.inner.state.lock().unwrap();
            state
                .wheel
                .entries
                .values()
                .filter(|entry| entry.bucket == READY)
                .count()
        };
        let callbacks_only = service.dispatch_with_budget_at(origin, budget(0, 100));
        assert_eq!(callbacks_only.maintenance, 0);
        assert_eq!(callbacks_only.callbacks, ready_before);
        let mut total = callbacks_only.callbacks;
        for round in 0..200 {
            let stats = service.dispatch_with_budget_at(origin, budget(2, 3));
            assert!(stats.maintenance <= 2 && stats.callbacks <= 3);
            total += stats.callbacks;
            if backend == TimerBackend::RbTree {
                assert_tree(&service.inner.state.lock().unwrap().wheel);
            }
            if !stats.has_pending {
                break;
            }
            assert_eq!(
                service.next_timeout_at(origin, Duration::from_secs(1)),
                Duration::ZERO
            );
            assert!(round < 199);
        }
        assert_eq!(total, 23);
        assert_eq!(calls.load(Ordering::SeqCst), 23);
        assert!(service.is_empty());
        assert_eq!(
            service.next_timeout_at(now, Duration::from_secs(1)),
            Duration::from_secs(1)
        );
    }
}

#[test]
fn rbtree_timeout_uses_exact_minimum_and_partial_maintenance_preserves_all_links() {
    let origin = Instant::now();
    let service = TimerService::with_origin_backend(origin, TimerBackend::RbTree);
    let a = service.schedule_at(at(origin, 70_001), |_| {}).unwrap();
    let b = service.schedule_at(at(origin, 90_000), |_| {}).unwrap();
    assert_eq!(
        service.next_timeout_at(at(origin, 69_999), Duration::from_secs(10)),
        Duration::from_millis(2)
    );
    assert!(service.reset_at(b, at(origin, 70_000)).unwrap());
    assert_eq!(
        service.next_timeout_at(at(origin, 69_999), Duration::from_secs(10)),
        Duration::from_millis(1)
    );
    let stats = service.dispatch_with_budget_at(at(origin, 100_000), budget(1, 0));
    assert_eq!(
        (stats.maintenance, stats.callbacks, stats.has_pending),
        (1, 0, true)
    );
    assert_tree(&service.inner.state.lock().unwrap().wheel);
    assert!(service.cancel(a));
    assert!(service.reset_at(b, at(origin, 110_000)).unwrap());
    assert_tree(&service.inner.state.lock().unwrap().wheel);
    assert_eq!(
        service.next_timeout_at(at(origin, 100_000), Duration::from_secs(1)),
        Duration::from_millis(10_000).min(Duration::from_secs(1))
    );
    assert_eq!(
        service
            .dispatch_with_budget_at(at(origin, 110_000), budget(1, 1))
            .callbacks,
        1
    );
    assert_tree(&service.inner.state.lock().unwrap().wheel);
}

#[test]
fn shared_periodic_coalescing_self_reset_cancel_and_panic_preserve_identity() {
    for backend in BACKENDS {
        let origin = Instant::now();
        let service = TimerService::with_origin_backend(origin, backend);
        let callback_service = service.clone();
        let calls = Arc::new(AtomicUsize::new(0));
        let callback_calls = calls.clone();
        let periodic = service
            .schedule(
                origin,
                Some(7),
                Arc::new(move |id| {
                    let next = callback_service.inner.state.lock().unwrap().wheel.entries
                        [&id.sequence]
                        .deadline;
                    assert!(next > 1_000_000);
                    assert!(callback_service.dispatch_with_budget(budget(10, 10)).busy);
                    match callback_calls.fetch_add(1, Ordering::SeqCst) {
                        0 => {
                            assert_eq!(next, 1_000_006);
                            assert_eq!(
                                callback_service.reset_at(id, at(origin, 1_000_020)),
                                Ok(true)
                            );
                        }
                        _ => {
                            assert!(callback_service.cancel(id));
                        }
                    }
                }),
            )
            .unwrap();
        // Due maintenance is still unfinished when the existing READY periodic
        // callback runs. Its next phase must use observed, not cursor.
        for _ in 0..20 {
            service.schedule_at(at(origin, 65_793), |_| {}).unwrap();
        }
        let stats = service.dispatch_with_budget_at(at(origin, 1_000_000), budget(2, 1));
        assert_eq!(stats.callbacks, 1);
        assert!(stats.has_pending);
        assert_eq!(
            service.inner.state.lock().unwrap().wheel.entries[&periodic.sequence].deadline,
            1_000_020
        );
        service.dispatch_with_budget_at(at(origin, 1_000_020), budget(usize::MAX, usize::MAX));
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert!(!service.contains(periodic));
        let panic_id = service
            .schedule(
                at(origin, 1_000_020),
                Some(10),
                Arc::new(|_| panic!("expected callback panic")),
            )
            .unwrap();
        assert!(
            std::panic::catch_unwind(
                || service.dispatch_with_budget_at(at(origin, 1_000_020), budget(100, 100))
            )
            .is_err()
        );
        assert_eq!(
            service.inner.state.lock().unwrap().wheel.entries[&panic_id.sequence].deadline,
            1_000_030
        );
        assert!(service.cancel(panic_id));
        assert!(
            !service
                .dispatch_with_budget_at(origin, budget(100, 100))
                .busy
        );
        service.shutdown();
    }
}

#[test]
fn shared_concurrent_dispatch_gate_and_selected_callback_survive_shutdown() {
    for backend in BACKENDS {
        let origin = Instant::now();
        let service = TimerService::with_origin_backend(origin, backend);
        let entered = Arc::new(Barrier::new(2));
        let release = Arc::new(Barrier::new(2));
        let callback_entered = entered.clone();
        let callback_release = release.clone();
        let fired = Arc::new(AtomicUsize::new(0));
        let callback_fired = fired.clone();
        let selected = service
            .schedule_at(origin, move |_| {
                callback_entered.wait();
                callback_release.wait();
                callback_fired.fetch_add(1, Ordering::SeqCst);
            })
            .unwrap();
        let dispatcher = service.clone();
        let thread = std::thread::spawn(move || {
            dispatcher.dispatch_with_budget_at(origin, budget(100, 100))
        });
        entered.wait();
        let stats = service.dispatch_with_budget_at(origin, budget(100, 100));
        assert!(stats.busy);
        assert_eq!((stats.maintenance, stats.callbacks), (0, 0));
        assert!(!service.cancel(selected));
        service.shutdown();
        release.wait();
        assert_eq!(thread.join().unwrap().callbacks, 1);
        assert_eq!(fired.load(Ordering::SeqCst), 1);
        assert!(
            !service
                .dispatch_with_budget_at(origin, budget(100, 100))
                .has_pending
        );
    }
}

#[test]
fn shared_cancel_shutdown_and_closed_rejection_drop_captures_outside_lock() {
    struct Probe {
        service: TimerService,
        drops: Arc<AtomicUsize>,
    }
    impl Drop for Probe {
        fn drop(&mut self) {
            assert!(self.service.inner.state.try_lock().is_ok());
            self.drops.fetch_add(1, Ordering::SeqCst);
        }
    }
    for backend in BACKENDS {
        let origin = Instant::now();
        let service = TimerService::with_origin_backend(origin, backend);
        let drops = Arc::new(AtomicUsize::new(0));
        let make_callback = || {
            let probe = Probe {
                service: service.clone(),
                drops: drops.clone(),
            };
            move |_| {
                let _ = &probe;
            }
        };
        let cancelled = service
            .schedule_at(at(origin, 99_999), make_callback())
            .unwrap();
        assert!(service.cancel(cancelled));
        assert_eq!(drops.load(Ordering::SeqCst), 1);
        service.schedule_at(origin, make_callback()).unwrap();
        assert_eq!(
            service
                .dispatch_with_budget_at(origin, budget(100, 100))
                .callbacks,
            1
        );
        assert_eq!(drops.load(Ordering::SeqCst), 2);
        for _ in 0..20 {
            service
                .schedule_at(at(origin, 65_793), make_callback())
                .unwrap();
        }
        service.dispatch_with_budget_at(at(origin, 70_000), budget(2, 0));
        service.shutdown();
        assert_eq!(drops.load(Ordering::SeqCst), 22);
        assert_eq!(
            service.schedule_at(origin, make_callback()),
            Err(TimerError::Closed)
        );
        assert_eq!(drops.load(Ordering::SeqCst), 23);
        assert_eq!(service.reset_at(cancelled, origin), Err(TimerError::Closed));
        if backend == TimerBackend::RbTree {
            assert_tree(&service.inner.state.lock().unwrap().wheel);
        }
        let weak = Arc::downgrade(&service.inner);
        drop(service);
        assert!(
            weak.upgrade().is_none(),
            "shutdown must release strong callback cycles"
        );
    }
}

#[test]
fn shared_foreign_ids_invalid_resets_and_periodic_horizon_are_safe() {
    for backend in BACKENDS {
        let origin = Instant::now();
        let service = TimerService::with_origin_backend(origin, backend);
        let foreign = TimerService::with_origin_backend(origin, backend);
        let id = service.schedule_at(at(origin, 100), |_| {}).unwrap();
        assert!(!foreign.cancel(id));
        assert_eq!(foreign.reset_at(id, origin), Ok(false));
        assert_eq!(
            service.reset(id, Duration::MAX),
            Err(TimerError::OutOfRange)
        );
        assert_eq!(
            service.inner.state.lock().unwrap().wheel.entries[&id.sequence].deadline,
            100
        );
        assert!(service.cancel(id));
        let calls = Arc::new(AtomicUsize::new(0));
        let sequence = {
            let mut state = service.inner.state.lock().unwrap();
            state.wheel.cursor = u64::MAX - 2;
            state.wheel.observed = u64::MAX - 2;
            let calls = calls.clone();
            state.wheel.insert(
                u64::MAX - 2,
                Task {
                    callback: Arc::new(move |_| {
                        calls.fetch_add(1, Ordering::SeqCst);
                    }),
                    interval: Some(5),
                },
            )
        };
        assert_eq!(
            service
                .dispatch_with_budget_at(origin, budget(100, 100))
                .callbacks,
            1
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(!service.contains(TimerId {
            owner: service.inner.owner,
            sequence
        }));
        assert!(service.is_empty());
    }
}

#[test]
fn shared_soft_time_budget_yields_after_an_overrunning_callback() {
    for backend in BACKENDS {
        let origin = Instant::now();
        let service = TimerService::with_origin_backend(origin, backend);
        let slow_calls = Arc::new(AtomicUsize::new(0));
        let fast_calls = Arc::new(AtomicUsize::new(0));
        let slow = slow_calls.clone();
        service
            .schedule_at(origin, move |_| {
                let started = Instant::now();
                while started.elapsed() < Duration::from_millis(3) {
                    std::hint::spin_loop();
                }
                slow.fetch_add(1, Ordering::SeqCst);
            })
            .unwrap();
        let fast = fast_calls.clone();
        service
            .schedule_at(origin, move |_| {
                fast.fetch_add(1, Ordering::SeqCst);
            })
            .unwrap();
        // A heavily preempted dispatch may use up its budget before selecting
        // anything; retry only those no-work turns, never duplicate a callback.
        let mut selected = false;
        for _ in 0..100 {
            let stats = service.dispatch_with_budget_at(
                origin,
                DispatchBudget {
                    max_duration: Duration::from_millis(2),
                    ..budget(0, 100)
                },
            );
            assert_eq!(stats.maintenance, 0);
            if stats.callbacks == 0 {
                continue;
            }
            assert_eq!(stats.callbacks, 1);
            assert!(stats.has_pending);
            assert!(stats.elapsed >= Duration::from_millis(2));
            selected = true;
            break;
        }
        assert!(selected);
        assert_eq!(slow_calls.load(Ordering::SeqCst), 1);
        assert_eq!(fast_calls.load(Ordering::SeqCst), 0);
        assert_eq!(
            service.next_timeout_at(origin, Duration::from_secs(1)),
            Duration::ZERO
        );
        assert_eq!(
            service
                .dispatch_with_budget_at(origin, budget(0, 100))
                .callbacks,
            1
        );
        assert_eq!(fast_calls.load(Ordering::SeqCst), 1);
    }
}
