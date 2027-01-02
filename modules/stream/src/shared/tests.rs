use super::*;

fn worker(base: &Shared, slot: u32, incarnation: u64) -> Arc<Shared> {
    Arc::new(Shared {
        worker: Owner { slot, incarnation },
        pool: base.pool.clone(),
        ips: base.ips.clone(),
        timeout: base.timeout,
        last: Mutex::default(),
        deferred: Mutex::default(),
    })
}

fn group(shared: &Arc<Shared>, name: &str, mode: Balance) -> Group {
    shared
        .group(name, &[2, 1], mode, Health::default())
        .unwrap()
}

fn pick(group: &Group) -> Reservation {
    group.reserve(u64::MAX, &[]).unwrap()
}

#[test]
fn checked_capacity_includes_sni_and_every_worker_but_layout_is_stable() {
    let mut config: Config = toml::from_str(
        r#"
        [process]
        workers = 2
        [[modules.stream.tcp]]
        name = 'in'
        listen = '127.0.0.1:80'
        backends = ['127.0.0.1:81']
        sni_routes = { 'a.test' = ['127.0.0.1:82'], 'b.test' = ['127.0.0.1:83'] }
    "#,
    )
    .unwrap();
    let before = zones(&config).unwrap();
    config.process.workers = 8;
    assert_eq!(zones(&config).unwrap(), before);
    config.memory.region_bytes = 80 * 26 * pool::BLOCK;
    assert!(zones(&config).is_err());
    config.memory.region_bytes = 80 * 27 * pool::BLOCK;
    assert!(zones(&config).is_ok());
    config.process.workers = usize::MAX;
    assert!(zones(&config).unwrap_err().contains("overflow"));
}

#[test]
fn workers_continue_the_same_weighted_sequence_without_sharing_other_groups() {
    let first = Shared::fixture();
    let next = worker(&first, 1, 2);
    let a = group(&first, "listener", Balance::RoundRobin);
    let b = group(&next, "listener", Balance::RoundRobin);
    let c = group(&next, "sni", Balance::RoundRobin);
    let sequence = [&a, &b, &b, &a, &a, &b].map(|g| pick(g).index());
    assert_eq!(sequence, [0, 1, 0, 0, 1, 0]);
    assert_eq!(pick(&b).index(), 0);
    assert_eq!(pick(&c).index(), 0);
    assert_eq!(pick(&a).index(), 1);
}

#[test]
fn admission_follows_effective_canonical_ip_and_reaps_only_exited_incarnations() {
    let old = Shared::fixture();
    let next = worker(&old, 0, 2);
    let peer = worker(&old, 1, 1);
    let ip = "192.0.2.1".parse().unwrap();
    let mapped = "::ffff:192.0.2.1".parse().unwrap();
    let _dead = old.admit("public", ip, 1).unwrap();
    assert!(next.admit("public", mapped, 1).is_none());
    assert!(next.admit("internal", mapped, 1).is_some());
    assert!(next.admit("public", ip, 0).is_some());
    let alive = next.admit("public", mapped, 2).unwrap();
    assert!(peer.admit("public", ip, 2).is_none());
    let exits = Arc::new(Exits::from([(0, 1)]));
    for _ in 0..5 {
        peer.reap(exits.clone(), false).unwrap();
    }
    assert!(peer.admit("public", ip, 1).is_none());
    assert!(peer.admit("public", ip, 2).is_some());
    drop(alive);
    assert!(peer.admit("public", ip, 1).is_some());
}

#[test]
fn least_conn_charges_span_all_rows_reap_and_release() {
    let old = Shared::fixture();
    let current = worker(&old, 0, 2);
    let shared = |worker: &Arc<Shared>| {
        worker
            .group("large", &[1; 64], Balance::LeastConn, Health::default())
            .unwrap()
    };
    let a = shared(&old);
    let b = shared(&current);
    let _lost = a.reserve(1 << 63, &[]).unwrap();
    let held = b.reserve(1 << 63, &[]).unwrap();
    current.reap(Arc::new(Exits::from([(0, 1)])), true).unwrap();
    let mut leases = Vec::new();
    for _ in 0..63 {
        let reservation = pick(&b);
        assert_ne!(reservation.index(), 63);
        leases.push(reservation);
    }
    drop(held);
    assert_eq!(pick(&b).index(), 63);
}

#[test]
fn contended_refunds_and_failure_reports_retry_outside_drop() {
    let shared = Shared::fixture();
    let group = group(&shared, "test", Balance::LeastConn);
    let ip = "127.0.0.1".parse().unwrap();
    let lease = shared.admit("test", ip, 1).unwrap();
    let first = pick(&group);
    let Storage::Fixture(bytes) = &shared.ips else {
        unreachable!()
    };
    let guard = bytes.lock().unwrap();
    drop(lease);
    first.report(false);
    drop(first);
    shared.flush().unwrap();
    assert_eq!(shared.deferred.lock().unwrap().len(), 3);
    drop(guard);
    assert!(shared.admit("test", ip, 1).is_none());
    shared.flush().unwrap();
    assert!(shared.deferred.lock().unwrap().is_empty());
    assert_eq!(pick(&group).index(), 1);
    assert!(shared.admit("test", ip, 1).is_some());
}

#[test]
fn passive_ejection_filters_hash_and_retries_and_rejects_stale_success() {
    let a = Shared::fixture();
    let b = worker(&a, 1, 2);
    let policy = Health {
        max_fails: 2,
        ..Default::default()
    };
    let group = |w: &Arc<Shared>| w.group("g", &[1, 1], Balance::IpHash, policy).unwrap();
    let first = group(&a);
    let second = group(&b);
    let select = |g: &Group| g.reserve(3, &[1, 0]).unwrap();
    let stale = select(&first);
    assert_eq!(stale.index(), 1);
    select(&second).report(false);
    assert_eq!(select(&first).index(), 1);
    select(&first).report(false);
    stale.report(true);
    assert_eq!(select(&second).index(), 0);
    assert!(second.reserve(2, &[1, 0]).is_none());
    first.report(0, false);
    second.report(0, false);
    assert!(first.reserve(3, &[1, 0]).is_none());
}

#[test]
fn probes_have_one_owner_and_recover_with_rise_fall_hysteresis() {
    let shared = Shared::fixture();
    let other = worker(&shared, 1, 2);
    let policy = Health {
        interval_ms: 10000,
        rise: 2,
        fall: 2,
        ..Default::default()
    };
    let a = shared
        .group("g", &[1], Balance::RoundRobin, policy)
        .unwrap();
    let b = other.group("g", &[1], Balance::RoundRobin, policy).unwrap();
    let claim = a
        .claim_probe(0, policy.interval_ms, policy.timeout_ms)
        .unwrap();
    assert!(
        b.claim_probe(0, policy.interval_ms, policy.timeout_ms)
            .is_none()
    );
    claim.report(false);
    claim.report(true);
    assert!(b.reserve(1, &[]).is_some());
    let layout = &b.binding.layout;
    let Storage::Fixture(bytes) = &shared.pool else {
        unreachable!()
    };
    let mut data = bytes.lock().unwrap();
    let start = now_ms() + 11000;
    let abandoned = layout.claim(&mut data, 0, start, 500).unwrap();
    assert!(layout.claim(&mut data, 0, start + 499, 500).is_none());
    let reserve = |data: &mut [u8], now| layout.reserve(data, 1, &[], &[1], policy, now).is_some();
    for (step, (success, ready)) in [(false, false), (true, false), (true, true)]
        .into_iter()
        .enumerate()
    {
        let now = start + 1000 * (step as u64 + 1);
        let lease = layout.claim(&mut data, 0, now, 500).unwrap();
        let report = |(nonce, epoch), success| pool::Report::Active {
            nonce,
            epoch,
            now,
            interval: 800,
            success,
        };
        layout.report(&mut data, 0, policy, &report(abandoned, true));
        layout.report(&mut data, 0, policy, &report(lease, success));
        assert_eq!(reserve(&mut data, now), ready);
        assert!(layout.claim(&mut data, 0, now + 799, 500).is_none());
    }
}

#[test]
fn cooldown_expires_even_when_there_is_only_one_backend() {
    let mut data = vec![0u8; pool::BLOCK * 2];
    let worker = Owner {
        slot: 0,
        incarnation: 1,
    };
    let layout = pool::bind(&mut data, key(b"A"), worker, 1, Balance::RoundRobin).unwrap();
    let policy = Health::default();
    layout.report(
        &mut data,
        0,
        policy,
        &pool::Report::Passive {
            success: false,
            epoch: None,
            now: 42,
        },
    );
    let reserve = |d: &mut [u8], now| layout.reserve(d, 1, &[], &[1], policy, now);
    assert!(reserve(&mut data, 41 + policy.fail_timeout_ms).is_none());
    assert!(reserve(&mut data, 42 + policy.fail_timeout_ms).is_some());
    let next = Owner {
        slot: 0,
        incarnation: 2,
    };
    assert!(pool::bind(&mut data, key(b"B"), next, 1, Balance::RoundRobin).is_err());
    assert!(pool::reap(&mut data, &Exits::from([(0, 1)])));
    let next = pool::bind(&mut data, key(b"B"), next, 1, Balance::RoundRobin).unwrap();
    assert!(next.reserve(&mut data, 1, &[], &[1], policy, 43).is_some());
}

#[test]
fn mandatory_refunds_do_not_allow_an_unbounded_waiting_queue() {
    let shared = Shared::fixture();
    let group = group(&shared, "g", Balance::LeastConn);
    let ip = "127.0.0.1".parse().unwrap();
    let held = shared.admit("g", ip, 1).unwrap();
    let Storage::Fixture(bytes) = &shared.ips else {
        unreachable!()
    };
    let guard = bytes.lock().unwrap();
    drop(held);
    for _ in 1..MAX_PENDING {
        drop(pick(&group));
    }
    assert!(group.reserve(3, &[]).is_none());
    drop(guard);
    for _ in 0..MAX_PENDING.div_ceil(128) {
        shared.flush().unwrap();
    }
    assert!(group.reserve(3, &[]).is_some());
    assert!(shared.admit("g", ip, 1).is_some());
}

#[cfg(all(any(target_os = "linux", windows), target_has_atomic = "64"))]
#[test]
fn native_mapping_recovers_interrupted_totals_from_member_charges() {
    use aeg_maia::memory::SharedMemory;
    let zones = [
        ZoneSpec::raw("pool", 4096),
        ZoneSpec::raw("admission", 4000),
    ];
    let bytes = SharedMemory::minimum_zone_bytes(&zones).unwrap();
    let memory = Arc::new(SharedMemory::create_with_zones(bytes, &zones).unwrap());
    let shared = Arc::new(Shared {
        pool: Storage::Mapped(memory.region("pool").unwrap()),
        ips: Storage::Mapped(memory.region("admission").unwrap()),
        worker: Owner {
            slot: 0,
            incarnation: 3,
        },
        timeout: Duration::from_secs(1),
        last: Mutex::default(),
        deferred: Mutex::default(),
    });
    let a = group(&shared, "test", Balance::LeastConn);
    let b = group(&worker(&shared, 1, 4), "test", Balance::LeastConn);
    let _held = a.reserve(1, &[]).unwrap();
    let pool = memory.region("pool").unwrap();
    let mut guard = pool.try_lock(0).unwrap().unwrap();
    assert!(!guard.begin_update());
    // Simulate an interrupted update: only the member row was published.
    guard.with_bytes(|data| {
        for row in data.chunks_exact_mut(pool::BLOCK) {
            if row[0] == 1 {
                write(row, 4, 0);
            }
        }
    });
    drop(guard);
    assert_eq!(pick(&b).index(), 1);
    assert!(memory.quarantined().is_empty());
}

#[test]
fn admission_wraparound_and_deletion_never_hide_another_workers_charge() {
    let mut data = vec![0; 8 * admission::ROW];
    let mut same = [0u8; 16];
    same[0] = 7;
    let mut collision = same;
    collision[15] = 1;
    let a = Owner {
        slot: 1,
        incarnation: 2,
    };
    let b = Owner {
        slot: 2,
        incarnation: 2,
    };
    let first = admission::reserve(&mut data, same, a, 2).unwrap();
    let second = admission::reserve(&mut data, same, b, 2).unwrap();
    assert_eq!(second, 0);
    admission::release(&mut data, first, a);
    assert!(admission::reserve(&mut data, same, a, 1).is_none());
    assert_eq!(admission::reserve(&mut data, collision, a, 1), Some(first));
    admission::release(&mut data, first, a);
    assert!(admission::reserve(&mut data, same, a, 1).is_none());
    admission::release(&mut data, second, b);
    assert!(data.chunks_exact(admission::ROW).all(|row| row[0] == 0));
}

#[test]
fn contention_is_distinct_from_an_empty_pool_or_exhausted_quota() {
    let shared = Shared::fixture();
    let group = group(&shared, "g", Balance::LeastConn);
    let ip = "127.0.0.1".parse().unwrap();
    let held = shared.admit("g", ip, 1).unwrap();
    assert!(matches!(shared.try_admit("g", ip, 1), Ok(None)));
    assert!(matches!(group.try_reserve(0, &[]), Ok(None)));
    let Storage::Fixture(ips) = &shared.ips else {
        unreachable!()
    };
    let Storage::Fixture(pool) = &shared.pool else {
        unreachable!()
    };
    let guard = (ips.lock().unwrap(), pool.lock().unwrap());
    assert!(shared.try_admit("g", ip, 1).is_err());
    assert!(group.try_reserve(3, &[]).is_err());
    drop(held);
    drop(guard);
    assert!(shared.try_admit("g", ip, 1).is_err());
    shared.flush().unwrap();
    assert!(shared.try_admit("g", ip, 1).unwrap().is_some());
    assert!(group.try_reserve(3, &[]).unwrap().is_some());
}

#[test]
fn a_draining_worker_yields_its_probe_without_recording_a_failure() {
    let first = Shared::fixture();
    let next = worker(&first, 1, 2);
    let old = group(&first, "listener", Balance::RoundRobin);
    let new = group(&next, "listener", Balance::RoundRobin);
    let claim = old.claim_probe(0, 60_000, 30_000).unwrap();
    assert!(new.claim_probe(0, 60_000, 30_000).is_none());
    claim.cancel();
    assert!(new.claim_probe(0, 60_000, 30_000).is_some());
    assert!(new.reserve(1, &[]).is_some());
}

#[test]
fn available_mask_excludes_unhealthy_and_tried_but_keeps_busy_peers() {
    let shared = Shared::fixture();
    let policy = Health {
        fall: 1,
        interval_ms: 60_000,
        ..Default::default()
    };
    let group = shared
        .group("g", &[1; 64], Balance::LeastConn, policy)
        .unwrap();
    let _busy = group.reserve(1 << 63, &[]).unwrap();
    group.report(1, false);
    group
        .claim_probe(2, policy.interval_ms, policy.timeout_ms)
        .unwrap()
        .report(false);
    // Node 3 was already tried. The least-loaded node is 0, but node 63
    // remains eligible on a retry. Neither ejected node affects the budget.
    let pick = group.reserve((1 << 63) | 0b0111, &[]).unwrap();
    assert_eq!(pick.index(), 0);
    assert_eq!(pick.available(), (1 << 63) | 1);
}

#[test]
fn a_probe_started_before_passive_ejection_cannot_clear_the_new_cooldown() {
    let a = Shared::fixture();
    let b = worker(&a, 1, 2);
    let policy = Health {
        interval_ms: 60_000,
        fail_timeout_ms: 120_000,
        ..Default::default()
    };
    let group = |shared: &Arc<Shared>| {
        shared
            .group("health", &[1], Balance::RoundRobin, policy)
            .unwrap()
    };
    let probing = group(&a);
    let serving = group(&b);
    let probe = probing
        .claim_probe(0, policy.interval_ms, policy.timeout_ms)
        .unwrap();

    let Storage::Fixture(storage) = &a.pool else {
        unreachable!()
    };
    let lock = storage.lock().unwrap();
    probe.report(true);
    drop(lock);
    serving.report(0, false);
    assert!(serving.reserve(1, &[]).is_none());

    a.flush().unwrap();
    assert!(serving.reserve(1, &[]).is_none());
    assert!(
        probing
            .claim_probe(0, policy.interval_ms, policy.timeout_ms)
            .is_none()
    );
    // The next probe, after the normal interval but before the passive
    // cooldown expires, can recover the node.
    let now = now_ms() + policy.interval_ms + 1;
    let layout = &probing.binding.layout;
    let mut bytes = storage.lock().unwrap();
    let (nonce, epoch) = layout.claim(&mut bytes, 0, now, policy.timeout_ms).unwrap();
    layout.report(
        &mut bytes,
        0,
        policy,
        &pool::Report::Active {
            nonce,
            epoch,
            now,
            interval: policy.interval_ms,
            success: true,
        },
    );
    assert!(
        layout
            .reserve(&mut bytes, 1, &[], &[1], policy, now)
            .is_some()
    );
}

#[test]
fn formerly_full_ip_table_recovers_short_lookups_without_hiding_colliding_owners() {
    for capacity in [8, 512, 513] {
        let mut bytes = vec![0; capacity * admission::ROW];
        let id = [0; 16];
        let owner = |slot| Owner {
            slot,
            incarnation: 1,
        };
        let n = capacity.min(512);
        // All charges collide. For 513 entries a separate listener owns
        // the row just beyond the maximum displacement.
        for slot in 0..n {
            let row = admission::reserve(&mut bytes, id, owner(slot as u32), n).unwrap();
            assert_eq!(row, slot * admission::ROW);
        }
        let mut other = id;
        put(&mut other, 0, 512);
        if capacity > n {
            assert!(admission::reserve(&mut bytes, other, owner(512), 1).is_some());
        }
        for slot in (1..n - 1).rev() {
            admission::release(&mut bytes, slot * admission::ROW, owner(slot as u32));
        }
        admission::release(&mut bytes, 0, owner(0));
        assert!(admission::reserve(&mut bytes, id, owner(0), 1).is_none());
        admission::release(&mut bytes, (n - 1) * admission::ROW, owner((n - 1) as u32));
        let row = admission::reserve(&mut bytes, id, owner(0), 1).unwrap();
        admission::release(&mut bytes, row, owner(0));
        assert_eq!(bytes[0], 0, "capacity {capacity}");
        if capacity > n {
            assert!(admission::reserve(&mut bytes, other, owner(0), 1).is_none());
        }
    }
}
