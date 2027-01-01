use super::*;

#[test]
fn policy_defaults_and_all_strict_boundaries() {
    let default = SessionPolicy::default();
    assert_eq!(
        default,
        SessionPolicy {
            enabled: true,
            capacity: 256,
            lifetime_secs: 86_400,
            tls13_tickets: 2
        }
    );
    for enabled in [true, false] {
        for capacity in [0, 65_537, usize::MAX] {
            assert!(
                SessionPolicy {
                    enabled,
                    capacity,
                    ..default.clone()
                }
                .validate()
                .is_err()
            );
        }
        for lifetime_secs in [0, 604_801, u64::MAX] {
            assert!(
                SessionPolicy {
                    enabled,
                    lifetime_secs,
                    ..default.clone()
                }
                .validate()
                .is_err()
            );
        }
        for tls13_tickets in [9, usize::MAX] {
            assert!(
                SessionPolicy {
                    enabled,
                    tls13_tickets,
                    ..default.clone()
                }
                .validate()
                .is_err()
            );
        }
        for (capacity, lifetime_secs, tls13_tickets) in [(1, 1, 0), (65_536, 604_800, 8)] {
            SessionPolicy {
                enabled,
                capacity,
                lifetime_secs,
                tls13_tickets,
            }
            .validate()
            .unwrap();
        }
    }
}

#[test]
fn fifo_capacity_replacement_get_and_take() {
    let mut state = CacheState::default();
    let now = Instant::now();
    let ttl = Duration::from_secs(10);
    assert!(state.put(vec![1], vec![11], now, 2, ttl));
    assert!(state.put(vec![2], vec![22], now, 2, ttl));
    assert_eq!(state.get(&[1], now, ttl), Some(vec![11]));
    state.put(vec![3], vec![33], now, 2, ttl);
    assert_eq!(
        state.get(&[1], now, ttl),
        None,
        "get does not refresh FIFO order"
    );
    assert_eq!(state.get(&[2], now, ttl), Some(vec![22]));
    state.put(vec![2], vec![44], now, 2, ttl);
    state.put(vec![4], vec![55], now, 2, ttl);
    assert_eq!(
        state.get(&[3], now, ttl),
        None,
        "replacement refreshes insertion order"
    );
    assert_eq!(state.take(&[2], now, ttl), Some(vec![44]));
    assert_eq!(state.take(&[2], now, ttl), None);
    assert_eq!(state.get(&[2], now, ttl), None);
    assert_eq!(state.entries.len(), 1);
    assert_eq!(state.keys.len(), 1);
}

#[test]
fn ttl_exact_boundary_checked_by_get_take_and_put_without_sleep() {
    let now = Instant::now();
    let ttl = Duration::from_secs(1);
    for take in [true, false] {
        let mut state = CacheState::default();
        state.put(vec![1], vec![11], now, 2, ttl);
        assert_eq!(
            state.get(&[1], now + ttl - Duration::from_nanos(1), ttl),
            Some(vec![11])
        );
        let value = if take {
            state.take(&[1], now + ttl, ttl)
        } else {
            state.get(&[1], now + ttl, ttl)
        };
        assert_eq!(value, None);
        assert!(state.keys.is_empty());
        assert!(state.entries.is_empty());
    }
    let mut state = CacheState::default();
    state.put(vec![1], vec![11], now, 2, ttl);
    state.put(vec![2], vec![22], now + ttl, 2, ttl);
    assert_eq!(state.keys.len(), 1);
    assert_eq!(state.get(&[2], now + ttl, ttl), Some(vec![22]));
}

#[test]
fn expired_backlog_is_incremental_and_never_returns_a_stale_target() {
    let now = Instant::now();
    let ttl = Duration::from_secs(1);
    let mut state = CacheState::default();
    for i in 0..128 {
        state.put(vec![i], vec![i], now, 128, ttl);
    }
    let later = now + ttl;
    assert_eq!(state.get(&[127], later, ttl), None);
    assert!(state.entries.len() > 64);
    assert!(!state.keys.contains_key(&[127][..]));
    assert_eq!(state.take(&[126], later, ttl), None);
    assert_eq!(state.entries.len(), state.keys.len());
    state.put(vec![125], vec![42], later, 128, ttl);
    assert_eq!(state.get(&[125], later, ttl), Some(vec![42]));
    for _ in 0..128 {
        state.get(&[0], later, ttl);
    }
    assert_eq!(state.entries.len(), 1);
    assert_eq!(state.take(&[125], later, ttl), Some(vec![42]));
    assert!(state.keys.is_empty());
}

#[test]
fn replacement_refreshes_ttl_and_indexes_never_accumulate_tombstones() {
    let mut state = CacheState::default();
    let now = Instant::now();
    let ttl = Duration::from_secs(10);
    state.put(vec![1], vec![11], now, 1, ttl);
    state.put(vec![1], vec![22], now + ttl / 2, 1, ttl);
    assert_eq!(state.get(&[1], now + ttl, ttl), Some(vec![22]));
    assert_eq!(state.take(&[1], now + ttl + ttl / 2, ttl), None);
    for _ in 0..10_000 {
        state.put(vec![1], vec![11], now, 1, ttl);
        state.put(vec![1], vec![22], now, 1, ttl);
        assert_eq!(state.entries.len(), 1);
        assert_eq!(state.keys.len(), 1);
        assert_eq!(state.take(&[1], now, ttl), Some(vec![22]));
        assert!(state.entries.is_empty());
        assert!(state.keys.is_empty());
    }
}

#[test]
fn cache_trait_and_debug_keep_secret_bytes_private() {
    let cache = SessionCache::new(1, Duration::from_secs(10));
    assert!(cache.can_cache());
    cache.put(
        b"session-id-secret".to_vec(),
        b"session-value-secret".to_vec(),
    );
    let debug = format!("{cache:?}");
    assert!(!debug.contains("session-id-secret"));
    assert!(!debug.contains("session-value-secret"));
    assert_eq!(
        cache.get(b"session-id-secret"),
        Some(b"session-value-secret".to_vec())
    );
    assert_eq!(
        cache.take(b"session-id-secret"),
        Some(b"session-value-secret".to_vec())
    );
    assert_eq!(cache.get(b"session-id-secret"), None);
}

#[test]
fn sequence_wrap_preserves_fifo_without_dropping_live_entries() {
    let mut state = CacheState::default();
    let now = Instant::now();
    let ttl = Duration::from_secs(10);
    state.put(vec![1], vec![11], now, 2, ttl);
    state.next = u64::MAX;
    state.put(vec![2], vec![22], now, 2, ttl);
    assert_eq!(state.get(&[1], now, ttl), Some(vec![11]));
    state.put(vec![3], vec![33], now, 2, ttl);
    assert_eq!(state.get(&[1], now, ttl), None);
    assert_eq!(state.take(&[2], now, ttl), Some(vec![22]));
    assert_eq!(state.take(&[3], now, ttl), Some(vec![33]));
}

#[test]
fn overlapping_rotations_drain_the_cache_until_both_handshake_windows_close() {
    let cache = Arc::new(SessionCache::new(4, Duration::from_secs(60)));
    assert!(cache.put(vec![1], vec![2]));
    let first = cache.clone().rotate(Duration::from_secs(10));
    let second = cache.clone().rotate(Duration::from_secs(10));
    assert_eq!(cache.get(&[1]), None);
    assert!(!cache.put(vec![1], vec![2]));
    drop(first);
    assert!(!cache.put(vec![1], vec![2]));
    drop(second);
    let mut state = cache.state.lock().unwrap();
    let until = state.resume_writes.unwrap();
    let put = |state: &mut CacheState, now| {
        state.put(vec![1], vec![2], now, cache.capacity, cache.lifetime)
    };
    assert!(!put(&mut state, until - Duration::from_nanos(1)));
    assert!(put(&mut state, until));
}
