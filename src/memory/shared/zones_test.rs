use super::*;

#[test]
fn checked_zone_attach_and_fixed_layout() {
    let zone = ZoneSpec::raw("stats::v1", 19).sharded(2).schema(4, 42);
    let memory =
        Arc::new(SharedMemory::create_with_zones(4096, std::slice::from_ref(&zone)).unwrap());
    let region = memory.region("stats::v1").unwrap();
    let head = region.header().unwrap();
    assert_eq!((head.version, head.shards, head.bytes), (4, 2, 19));
    assert!(head.ready && head.root_offset > 0);
    assert_eq!(
        region.shard(b"hello"),
        memory.region("stats::v1").unwrap().shard(b"hello")
    );
    assert!(region.try_lock(2).is_err());
    assert!(region.try_lock_immediate(usize::MAX).is_err());
    let mut a = region.try_lock(0).unwrap().unwrap();
    assert_eq!(region.owner_pid(0).unwrap(), Some(std::process::id()));
    assert!(region.try_lock(0).unwrap().is_none());
    assert!(region.try_lock_immediate(0).unwrap().is_none());
    region
        .try_lock(1)
        .unwrap()
        .unwrap()
        .write(8, &[3; 8], 8)
        .unwrap();
    a.write(8, &[7; 8], 8).unwrap();
    assert!(a.write(9, &[1], 8).is_err());
    assert!(a.write(12, &[1], 0).is_err());
    assert!(a.write(usize::MAX, &[1], 1).is_err());
    assert!(a.write(16, &[1; 4], 1).is_err());
    assert_eq!(a.read(8, 8, 8).unwrap(), [7; 8]);
    drop(a);
    assert_eq!(region.owner_pid(0).unwrap(), None);
    for changed in [
        zone.clone().sharded(1),
        zone.clone().schema(5, 42),
        zone.clone().schema(4, 43),
        ZoneSpec::raw("other::v1", 19),
        ZoneSpec::raw("stats::v1", 20),
    ] {
        assert!(memory.check_zones(&[changed]).is_err());
    }
    memory.check_zones(&[zone]).unwrap();
    drop(memory);
    assert_eq!(
        region.try_lock(1).unwrap().unwrap().read(8, 8, 8).unwrap(),
        [3; 8]
    );
}

#[test]
fn atomic_payload_never_aliases_legacy_or_locked_bytes() {
    let memory = Arc::new(
        SharedMemory::create_with_zones(1024, &[ZoneSpec::atomic("test::count", 16)]).unwrap(),
    );
    let region = memory.region("test::count").unwrap();
    assert!(memory.try_region("test::count").is_err());
    assert!(region.try_lock(0).is_err());
    assert!(region.try_lock_immediate(0).is_err());
    assert_eq!(
        region.atomic(0, 8).unwrap().fetch_add(1, Ordering::SeqCst),
        0
    );
    for offset in [1, 16, usize::MAX] {
        assert!(region.atomic(0, offset).is_err());
    }
    assert!(region.atomic(1, 0).is_err());
    for spec in [
        ZoneSpec::atomic("test", 7),
        ZoneSpec::raw("test", 88).sharded(0),
        ZoneSpec::raw("test", 88).sharded(usize::MAX),
    ] {
        assert!(SharedMemory::create_with_zones(4096, &[spec]).is_err());
    }
}

#[test]
fn registry_qualifies_zone_and_carries_business_schema() {
    struct Module;
    impl crate::module::Module for Module {
        fn name(&self) -> &str {
            "example"
        }
        fn shared_zones(&self, cfg: &crate::config::Config) -> Result<Vec<ZoneSpec>, String> {
            Ok(vec![
                ZoneSpec::raw("state", 64).schema(2, cfg.process.workers as u64),
            ])
        }
    }
    let mut registry = crate::module::Registry::new();
    registry.register(Arc::new(Module)).unwrap();
    let mut cfg = crate::config::Config::default();
    let (size, zones) = crate::shared_layout(&cfg, &registry).unwrap();
    assert_eq!(zones[0].name, "example::state");
    let shared = SharedMemory::create_with_zones(size, &zones).unwrap();
    cfg.process.workers += 1;
    let (_, new) = crate::shared_layout(&cfg, &registry).unwrap();
    assert!(shared.check_zones(&new).is_err());
}

#[test]
fn dynamic_shard_dirty_panic_quarantines_only_one_allocator() {
    use crate::memory::Error;
    let zone = ZoneSpec::slab("cache", 16384, 16).sharded(2);
    let memory = Arc::new(SharedMemory::create_with_zones(65536, &[zone]).unwrap());
    let r = memory.region("cache").unwrap();
    assert!(r.try_lock(0).is_err());
    assert!(r.try_lock_immediate(0).is_err());
    let h = r.with_slab(1, |_| Ok(()), |s| s.alloc(40)).unwrap();
    let panic = std::panic::catch_unwind(|| {
        let _: crate::memory::Result<()> = r.with_slab(
            0,
            |_| Ok(()),
            |s| {
                s.alloc(64)?;
                panic!("interrupted");
            },
        );
    });
    assert!(panic.is_err());
    assert_eq!(
        r.with_slab(0, |_| Ok(()), |s| s.alloc(32)),
        Err(Error::Corrupt)
    );
    assert_eq!(
        r.with_slab(0, |_| Ok(()), |s| s.alloc(32)),
        Err(Error::Quarantined)
    );
    r.with_slab(
        1,
        |_| Ok(()),
        |s| {
            s.validate()?;
            assert_eq!(s.live()?, 1);
            s.free(h)?;
            assert_eq!(s.free(h), Err(Error::Stale));
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(memory.quarantined(), vec![("cache", 0)]);
}

#[test]
#[cfg(any(windows, target_pointer_width = "64"))]
fn accept_diagnostic_tracks_guard_lifetime() {
    let memory = SharedMemory::create(4096).unwrap();
    assert_eq!(memory.accept_owner_pid(), None);
    let held = memory.try_accept_lock().unwrap().unwrap();
    assert_eq!(memory.accept_owner_pid(), Some(std::process::id()));
    assert!(memory.try_accept_lock().unwrap().is_none());
    drop(held);
    assert_eq!(memory.accept_owner_pid(), None);
}

#[cfg(any(windows, target_pointer_width = "64"))]
#[test]
fn hints_are_per_shard_and_never_authorize_access_to_other_shards() {
    let plan = ZoneSpec::raw("app::cache", 16).sharded(2);
    let shared = Arc::new(SharedMemory::create_with_zones(4096, &[plan]).unwrap());
    let region = shared.region("app::cache").unwrap();
    region.try_lock(0).unwrap().unwrap().set_hint(11);
    region.try_lock_immediate(1).unwrap().unwrap().set_hint(22);
    assert_eq!(region.hint(), None);
    assert_eq!(shared.region_hint("app::cache"), None);
    assert_eq!(region.shard_hint(0), Some(11));
    assert_eq!(region.shard_hint(1), Some(22));
    assert_eq!(region.shard_hint(usize::MAX), None);
    let mut g = region.try_lock(1).unwrap().unwrap();
    assert_eq!(region.shard_hint(1), None);
    assert_eq!(region.shard_hint(0), Some(11));
    g.write(0, &[1], 1).unwrap();
    drop(g);
    assert_eq!(region.shard_hint(1), None);
    assert_eq!(region.shard_hint(0), Some(11));
}
