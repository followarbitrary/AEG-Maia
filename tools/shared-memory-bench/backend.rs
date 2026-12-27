use super::*;
use aeg_maia::memory::{Error, ZoneSpec};

pub fn run(case: &str, workers: usize, shards: usize, hot: bool) {
    if case == "micro" {
        let spec = ZoneSpec::raw("bench::table", KEYS * 8 / shards).sharded(shards);
        let mem = Arc::new(SharedMemory::create_with_zones(BYTES, &[spec]).unwrap());
        let region = mem.region("bench::table").unwrap();
        raw(&mem, workers, shards, hot, |i| region.try_lock(i).unwrap());
        return;
    }
    assert_eq!(case, "slab");
    let spec = ZoneSpec::slab("bench::alloc", 1024 * 1024 / shards, 8).sharded(shards);
    let mem = Arc::new(SharedMemory::create_with_zones(1024 * 1024 + BYTES, &[spec]).unwrap());
    let region = mem.region("bench::alloc").unwrap();
    // Keep one allocation per shard live. This measures an occupied size
    // class without conflating contention and first-fit scans on empty pages.
    let pinned: Vec<_> = (0..shards)
        .map(|i| region.with_slab(i, |_| Ok(()), |s| s.alloc(64)).unwrap())
        .collect();
    measure(&mem, workers, hot, |key, tally| {
        loop {
            match region.with_slab(
                key % shards,
                |_| Ok(()),
                |s| {
                    tally.acquired();
                    let h = s.alloc(64)?;
                    s.get_mut(h)?[0] = key as u8;
                    increment(s.root_mut());
                    s.free(h)
                },
            ) {
                Err(Error::Busy) => tally.miss(),
                result => return result.unwrap(),
            }
        }
    });
    let total: u64 = (0..shards)
        .map(|i| {
            region
                .with_slab(
                    i,
                    |_| Ok(()),
                    |s| {
                        s.validate()?;
                        assert_eq!(s.live()?, 1);
                        s.free(pinned[i])?;
                        assert_eq!(s.live()?, 0);
                        Ok(u64::from_ne_bytes(s.root().try_into().unwrap()))
                    },
                )
                .unwrap()
        })
        .sum();
    assert_eq!(total as usize, OPS * workers);
}
