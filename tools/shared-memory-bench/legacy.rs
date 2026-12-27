//! Compare the original API using one named region per lock.
use super::*;
use aeg_maia::memory::RegionSpec;
pub fn run(case: &str, workers: usize, shards: usize, hot: bool) {
    assert_eq!(case, "micro");
    let specs = (0..shards)
        .map(|i| RegionSpec {
            name: format!("bench::table{i}"),
            bytes: KEYS * 8 / shards,
        })
        .collect::<Vec<_>>();
    let mem = SharedMemory::create_with_regions(BYTES, &specs).unwrap();
    raw(&mem, workers, shards, hot, |i| {
        mem.try_region(&specs[i].name).unwrap()
    });
}
