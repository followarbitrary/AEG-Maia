use super::*;
use crate::admission::{Admission, Lease};

const CAPACITY: usize = 1088;

fn setup() -> (Arc<SharedMemory>, HttpConfig, Admission, Admission) {
    let config = HttpConfig {
        version: "v3".into(),
        listen: vec!["127.0.0.1:8080".into()],
        max_connections: 8,
        max_concurrent_streams: 2,
        max_connections_per_ip: 1,
        trusted_proxies: vec!["10.0.0.1".parse().unwrap()],
        ..Default::default()
    };
    let bytes = CAPACITY * BYTES_PER_SLOT;
    let mut spec = region(&config, bytes).unwrap();
    spec.name = NAME.into();
    let memory = Arc::new(SharedMemory::create_with_regions(4096 + bytes, &[spec]).unwrap());
    let hash = RandomState::new();
    let worker = |slot, incarnation| {
        let w = Admission::shared(
            memory.clone(),
            &config,
            CAPACITY,
            hash.clone(),
            slot,
            incarnation,
        )
        .unwrap();
        w.begin_turn(Arc::default(), 2).unwrap();
        w
    };
    let (first, second) = (worker(0, 1), worker(1, 2));
    (memory, config, first, second)
}

fn quic(worker: &Admission, config: &HttpConfig, peer: &str) -> Lease {
    worker.acquire_quic(peer.parse().unwrap(), config).unwrap()
}

fn open(parent: &Lease) -> Lease {
    parent
        .try_for_stream(StreamAdmission::Http3)
        .ok()
        .flatten()
        .unwrap()
}

#[test]
fn a_paid_slot_moves_between_direct_parents_once_and_expires_when_idle() {
    let (memory, c, worker, _) = setup();
    let a = quic(&worker, &c, "192.0.2.1:1");
    let b = quic(&worker, &c, "192.0.2.2:1");
    let count = || worker.usage.lock().unwrap().h3.slots.len();
    let probes = || worker.usage.lock().unwrap().probes;
    let first = open(&a);
    let id = first.id;
    let before = probes();
    drop(first);
    worker.begin_turn(Arc::default(), 2).unwrap();
    let next = open(&b);
    assert_eq!((next.id, next.peer_addr, count()), (id, b.peer_addr, 0));
    assert_eq!(probes(), before);
    drop(next);
    for _ in 0..H3Slots::IDLE_TURNS {
        worker.begin_turn(Arc::default(), 2).unwrap();
        assert_eq!(count(), 1);
    }
    worker.begin_turn(Arc::default(), 2).unwrap();
    assert_eq!(count(), 0);
    let cap = (CAPACITY - c.max_connections) / 16 / 2;
    let live: Vec<_> = (0..=cap).map(|_| open(&a)).collect();
    drop(live);
    assert_eq!(count(), cap);
    let guard = memory.try_region(NAME).unwrap().unwrap();
    worker.begin_turn(Arc::default(), 0).unwrap();
    drop(guard);
    let before = probes();
    drop(open(&b));
    assert!(probes() > before);
    assert_eq!(count(), 0);
}

#[test]
fn a_child_proxy_or_previously_charged_stream_cannot_recycle_a_slot() {
    let (memory, c, worker, other) = setup();
    let a = quic(&worker, &c, "192.0.2.1:1");
    let proxy = quic(&worker, &c, "10.0.0.1:1");
    let count = || worker.usage.lock().unwrap().h3.slots.len();
    let mut child = open(&a);
    drop(open(&a));
    assert_eq!(count(), 1);
    assert!(matches!(
        child.try_for_stream(StreamAdmission::Http3),
        Ok(None)
    ));
    drop(open(&a));
    let mut forwarded = open(&proxy);
    assert_eq!(count(), 1);
    forwarded.admit_head(&c, &[]).unwrap();
    drop(forwarded);
    assert_eq!(count(), 1);
    assert!(child.retain(512));
    assert!(child.retain(0));
    drop(child);
    assert_eq!(count(), 1);
    let mut dirty = open(&a);
    assert!(dirty.retain(512));
    drop(open(&a));
    let guard = memory.try_region(NAME).unwrap().unwrap();
    assert!(dirty.retain(0));
    drop(dirty);
    assert!(a.try_for_stream(StreamAdmission::Http3).is_err());
    drop(guard);
    assert_eq!(other.buffer_hint().free_bytes(), c.max_buffer_bytes - 512);
    worker.begin_turn(Arc::default(), 0).unwrap();
    assert_eq!(count(), 0);
    assert_eq!(other.buffer_hint().free_bytes(), c.max_buffer_bytes);
}

#[test]
fn stream_and_physical_headroom_are_independent_across_generations() {
    let (_m, mut c, first, second) = setup();
    let a = quic(&first, &c, "192.0.2.1:1");
    c.max_connections = 128;
    second.usage.lock().unwrap().stream_limit = CAPACITY - c.max_connections;
    let b = quic(&second, &c, "192.0.2.2:1");
    drop(open(&b));
    assert!(second.usage.lock().unwrap().h3.slots.is_empty());
    drop(open(&a));
    assert_eq!(first.usage.lock().unwrap().h3.slots.len(), 1);
    let _held: Vec<_> = (0..64)
        .map(|_| second.acquire("10.0.0.1:1".parse().unwrap(), &c).unwrap())
        .collect();
    // The cached record stays charged. A steady loop must still
    // observe pressure from the other generation in bounded work.
    let probes = first.usage.lock().unwrap().probes;
    for _ in 0..H3Slots::HITS {
        drop(open(&a));
    }
    let usage = first.usage.lock().unwrap();
    assert!(usage.probes > probes);
    assert!(usage.h3.slots.is_empty());
}

#[test]
fn intermittent_hits_cannot_keep_an_old_burst_under_pressure() {
    let (_, c, first, second) = setup();
    let a = quic(&first, &c, "192.0.2.1:1");
    drop((open(&a), open(&a)));
    // Another worker fills the last slots. Only one paid record
    // is reused per turn, too little to exhaust the hit budget.
    let b = quic(&second, &c, "192.0.2.2:1");
    let _busy: Vec<_> = (0..64).map(|_| b.for_stream().unwrap()).collect();
    for _ in 1..H3Slots::CHECK_TURNS {
        first.begin_turn(Arc::default(), 2).unwrap();
        drop(open(&a));
        assert_eq!(first.usage.lock().unwrap().h3.slots.len(), 2);
    }
    first.begin_turn(Arc::default(), 2).unwrap();
    assert!(first.usage.lock().unwrap().h3.slots.is_empty());
}

#[test]
fn unrepresentable_usage_and_quarantine_disable_paid_hits() {
    let (memory, c, first, second) = setup();
    let a = quic(&first, &c, "192.0.2.1:1");
    let mut b = quic(&second, &c, "192.0.2.2:1");
    second.usage.lock().unwrap().budget = 1 << 32;
    drop(open(&a));
    assert!(b.retain(u32::MAX as usize));
    assert_eq!(memory.region_hint(NAME), None);
    drop(open(&a));
    assert!(first.usage.lock().unwrap().h3.slots.is_empty());
    assert!(b.retain(0));
    drop(open(&a));
    assert_eq!(first.usage.lock().unwrap().h3.slots.len(), 1);
    memory.try_region(NAME).unwrap().unwrap().quarantine();
    assert!(matches!(a.try_for_stream(StreamAdmission::Http3), Ok(None)));
    assert!(first.begin_turn(Arc::default(), 2).is_err());
}

#[test]
fn an_unflushed_owner_stays_charged_through_rebuild_until_confirmed_reap() {
    let (memory, c, first, second) = setup();
    let a = quic(&first, &c, "192.0.2.1:1");
    let b = quic(&second, &c, "192.0.2.2:1");
    drop(open(&a));
    assert_eq!(first.usage.lock().unwrap().h3.slots.len(), 1);
    second.usage.lock().unwrap().stream_limit = 1;
    let mut guard = memory.try_region(NAME).unwrap().unwrap();
    drop((a, first)); // The dying worker cannot settle its records.
    guard.begin_update(); // Force the survivor to rebuild the indices.
    drop(guard);
    assert!(b.for_stream().is_none());
    second
        .begin_turn(Arc::new(BTreeMap::from([(0, 1)])), 2)
        .unwrap();
    let _live = b.for_stream().unwrap();
    assert!(b.for_stream().is_none());
}
