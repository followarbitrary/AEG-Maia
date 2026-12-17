use std::time::Instant;

// Clock values written to the mapping must have the same origin across fork
// and worker replacement. Never store a Rust Instant or use wall clock time.
#[cfg(target_os = "linux")]
pub(crate) fn origin() -> (Instant, u64) {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    let now = Instant::now();
    // SAFETY: ts is writable and CLOCK_MONOTONIC is defined on Linux.
    let result = unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut ts) };
    assert_eq!(result, 0, "CLOCK_MONOTONIC unavailable");
    (
        now,
        1 + ts.tv_sec as u64 * 1000 + ts.tv_nsec as u64 / 1_000_000,
    )
}

#[cfg(not(target_os = "linux"))]
pub(crate) fn origin() -> (Instant, u64) {
    (Instant::now(), 1)
}
