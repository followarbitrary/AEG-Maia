//! Process-local reusable buffers and a minimal, fork-inherited atomic mapping.
//!
//! Create each [`BufferPool`] **after** forking its worker: its ordinary Rust
//! mutex is process-local, not an interprocess synchronization primitive. The
//! pool starts no threads; workers call [`BufferPool::reclaim_idle`] on ticks.
//!
//! Create [`SharedMemory`] once in the single-threaded Linux master, before
//! forking either generation of workers. The mapping contains only native
//! `AtomicU64` slots, never Rust pointers, containers, or process-local locks.
//! Slot zero is reserved by convention for the demonstration counter. This is
//! an atomic shared region, **not** a transactional mailbox or reliable queue:
//! modules must define their own multi-slot consistency and crash protocol.

use std::collections::BTreeMap;
use std::ops::{Deref, DerefMut};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

/// A bounded, power-of-two-bucketed, process-local buffer cache.
///
/// Clones share the cache. The limit applies to idle backing bytes, not checked
/// out buffers or allocator/bookkeeping overhead. A zero limit or zero idle
/// duration disables caching. There is no background reclamation thread.
#[derive(Clone)]
pub struct BufferPool {
    inner: Arc<PoolInner>,
}

struct PoolInner {
    max_cached_bytes: usize,
    idle: Duration,
    state: Mutex<PoolState>,
}

#[derive(Default)]
struct PoolState {
    buckets: BTreeMap<usize, Vec<CachedBuffer>>,
    cached_bytes: usize,
}

struct CachedBuffer {
    bytes: Box<[u8]>,
    returned_at: Instant,
}

impl PoolInner {
    fn lock(&self) -> MutexGuard<'_, PoolState> {
        // No user code runs while locked. Recovering poison also makes Drop
        // non-panicking if a future internal change introduces an unwind.
        self.state.lock().unwrap_or_else(|error| error.into_inner())
    }
}

impl BufferPool {
    pub fn new(max_cached_bytes: usize, idle: Duration) -> Self {
        Self {
            inner: Arc::new(PoolInner {
                max_cached_bytes,
                idle,
                state: Mutex::new(PoolState::default()),
            }),
        }
    }

    /// Acquire exactly `len` visible, zero-filled bytes.
    ///
    /// The backing allocation is rounded up to a power of two. Like `Vec`,
    /// this infallible API panics for an unrepresentable allocation size and
    /// uses the standard allocation-error handler on allocation failure.
    pub fn acquire(&self, len: usize) -> PooledBuffer {
        let capacity = if len == 0 {
            0
        } else {
            len.checked_next_power_of_two()
                .filter(|capacity| *capacity <= isize::MAX as usize)
                .expect("buffer size exceeds the supported allocation size")
        };
        let cached = {
            let mut state = self.inner.lock();
            let cached = state.buckets.get_mut(&capacity).and_then(Vec::pop);
            if cached.is_some() {
                state.cached_bytes -= capacity;
                if state.buckets.get(&capacity).is_some_and(Vec::is_empty) {
                    state.buckets.remove(&capacity);
                }
            }
            cached
        };
        let bytes = cached.map_or_else(
            || vec![0; capacity].into_boxed_slice(),
            |cached| cached.bytes,
        );
        PooledBuffer {
            bytes,
            len,
            pool: Arc::clone(&self.inner),
        }
    }

    /// Remove buffers idle for at least the configured duration.
    ///
    /// Returns backing bytes actually removed from the cache, excluding
    /// checked-out buffers. Workers should invoke this method on their ticks.
    pub fn reclaim_idle(&self) -> usize {
        let now = Instant::now();
        let mut state = self.inner.lock();
        let mut reclaimed = 0;
        state.buckets.retain(|capacity, buffers| {
            buffers.retain(|buffer| {
                let expired = now.saturating_duration_since(buffer.returned_at) >= self.inner.idle;
                if expired {
                    reclaimed += *capacity;
                }
                !expired
            });
            !buffers.is_empty()
        });
        state.cached_bytes -= reclaimed;
        reclaimed
    }

    pub fn cached_bytes(&self) -> usize {
        self.inner.lock().cached_bytes
    }
}

/// A zero-filled buffer whose entire backing allocation is cleared on return.
///
/// Only the requested length is exposed, not bucket padding. Keeping a buffer
/// alive also keeps its pool alive. Clearing prevents subsequent pool tenants
/// from observing old data; it is not a cryptographic secure-erasure promise.
pub struct PooledBuffer {
    bytes: Box<[u8]>,
    len: usize,
    pool: Arc<PoolInner>,
}

impl Deref for PooledBuffer {
    type Target = [u8];

    fn deref(&self) -> &Self::Target {
        &self.bytes[..self.len]
    }
}

impl DerefMut for PooledBuffer {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.bytes[..self.len]
    }
}

impl Drop for PooledBuffer {
    fn drop(&mut self) {
        // Clear padding too: a later tenant can request more of this bucket.
        self.bytes.fill(0);
        let capacity = self.bytes.len();
        if capacity == 0 || capacity > self.pool.max_cached_bytes || self.pool.idle.is_zero() {
            return;
        }
        let mut state = self.pool.lock();
        if capacity > self.pool.max_cached_bytes - state.cached_bytes {
            return;
        }
        let bytes = std::mem::take(&mut self.bytes);
        state
            .buckets
            .entry(capacity)
            .or_default()
            .push(CachedBuffer {
                bytes,
                returned_at: Instant::now(),
            });
        state.cached_bytes += capacity;
    }
}

#[cfg(all(target_os = "linux", target_has_atomic = "64"))]
mod shared {
    use std::io;
    use std::mem::size_of;
    use std::ptr::NonNull;
    use std::sync::atomic::{AtomicU64, Ordering};

    /// An anonymous shared mapping inherited across direct Linux `fork`.
    ///
    /// `create(bytes)` maps exactly that byte budget; `len()` is the number of
    /// whole `AtomicU64` slots. Any trailing partial slot is unused. All slots
    /// start at zero; slot zero is reserved by convention for the counter.
    ///
    /// Individual operations are sequentially consistent and cannot tear.
    /// There is no lock, owner PID, or in-progress writer state: a worker death
    /// cannot wedge another worker. A killed operation may or may not have
    /// taken effect, and there is no multi-slot transaction, durability,
    /// delivery guarantee, or way to infer whether a dead worker committed.
    /// Application protocols must account for that uncertainty explicitly.
    ///
    /// This object exposes no mutable slices or arbitrary Rust objects. Keep
    /// it in an `Arc` for threads. Parent/child mappings have independent
    /// lifetimes: dropping one unmaps only that process's view. New and old
    /// workers must inherit the same master mapping; recreating the mapping
    /// would create unrelated storage. Its size cannot be changed in place.
    #[derive(Debug)]
    pub struct SharedMemory {
        slots: NonNull<AtomicU64>,
        mapped_bytes: usize,
        slot_count: usize,
    }

    // SAFETY: mmap is page aligned; every slot is initialized before Self is
    // published. The address and bounds never change. Only native lock-free
    // AtomicU64 operations access these slots (target_has_atomic = "64"); no
    // non-atomic aliases or process-local synchronization state exist. Linux
    // MAP_SHARED preserves cache-coherent atomic access across inherited
    // mappings. Moving Self transfers mapping ownership, not slot contents.
    unsafe impl Send for SharedMemory {}
    // SAFETY: shared references expose only atomic operations. Drop requires
    // exclusive ownership, so safe references/Arc users cannot race munmap.
    // A different process's munmap does not invalidate this process's view.
    unsafe impl Sync for SharedMemory {}

    impl SharedMemory {
        pub fn create(bytes: usize) -> io::Result<Self> {
            if bytes < size_of::<AtomicU64>() || bytes > isize::MAX as usize {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "shared memory requires at least one AtomicU64 and at most isize::MAX bytes",
                ));
            }
            // SAFETY: an anonymous read/write mapping needs no file
            // descriptor. bytes was checked to be nonzero and representable.
            let mapping = unsafe {
                libc::mmap(
                    std::ptr::null_mut(),
                    bytes,
                    libc::PROT_READ | libc::PROT_WRITE,
                    libc::MAP_SHARED | libc::MAP_ANONYMOUS,
                    -1,
                    0,
                )
            };
            if mapping == libc::MAP_FAILED {
                return Err(io::Error::last_os_error());
            }
            let Some(slots) = NonNull::new(mapping.cast::<AtomicU64>()) else {
                // SAFETY: a successful zero-address mapping still must be
                // unmapped, but cannot support Rust references/NonNull.
                unsafe { libc::munmap(mapping, bytes) };
                return Err(io::Error::other("mmap returned a null address"));
            };
            let slot_count = bytes / size_of::<AtomicU64>();
            for index in 0..slot_count {
                // SAFETY: page alignment satisfies AtomicU64 alignment. Each
                // complete slot lies in this exclusively owned mapping; no
                // process/thread can access it before create returns.
                unsafe { slots.as_ptr().add(index).write(AtomicU64::new(0)) };
            }
            Ok(Self {
                slots,
                mapped_bytes: bytes,
                slot_count,
            })
        }

        /// Total slots, including the reserved counter slot at index zero.
        pub fn len(&self) -> usize {
            self.slot_count
        }

        /// A successfully created Linux mapping is never empty.
        pub fn is_empty(&self) -> bool {
            self.slot_count == 0
        }

        fn slot(&self, index: usize) -> io::Result<&AtomicU64> {
            if index >= self.slot_count {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "shared atomic slot index is out of bounds",
                ));
            }
            // SAFETY: the index is in bounds, the slot was initialized, and
            // &self keeps the mapping alive. Only shared atomic access escapes.
            Ok(unsafe { &*self.slots.as_ptr().add(index) })
        }

        pub fn load(&self, index: usize) -> io::Result<u64> {
            Ok(self.slot(index)?.load(Ordering::SeqCst))
        }

        pub fn store(&self, index: usize, value: u64) -> io::Result<()> {
            self.slot(index)?.store(value, Ordering::SeqCst);
            Ok(())
        }

        /// Add modulo 2^64, returning the value **before** the addition.
        pub fn fetch_add(&self, index: usize, delta: u64) -> io::Result<u64> {
            Ok(self.slot(index)?.fetch_add(delta, Ordering::SeqCst))
        }

        /// Increment reserved slot zero, returning its **new** value.
        ///
        /// Overflow wraps modulo 2^64, as for every other shared atomic slot.
        pub fn increment_counter(&self) -> u64 {
            // SAFETY: create requires at least one initialized atomic slot.
            unsafe { self.slots.as_ref() }
                .fetch_add(1, Ordering::SeqCst)
                .wrapping_add(1)
        }

        pub fn counter(&self) -> u64 {
            // SAFETY: create requires at least one initialized atomic slot.
            unsafe { self.slots.as_ref() }.load(Ordering::SeqCst)
        }
    }

    impl Drop for SharedMemory {
        fn drop(&mut self) {
            // SAFETY: this is the original address/length from mmap; unique
            // ownership means no safe local references remain. AtomicU64 has
            // no destructor, and no other process's mapping is invalidated.
            unsafe {
                libc::munmap(self.slots.as_ptr().cast(), self.mapped_bytes);
            }
        }
    }
}

#[cfg(not(all(target_os = "linux", target_has_atomic = "64")))]
mod shared {
    use std::io;

    /// Linux-only shared atomic mapping. Construction is unsupported here.
    ///
    /// All fallible operations return `Unsupported`. The infallible counter
    /// methods cannot be reached through safe construction on this platform.
    #[derive(Debug)]
    pub struct SharedMemory {
        _private: (),
    }

    fn unsupported() -> io::Error {
        io::Error::new(
            io::ErrorKind::Unsupported,
            "shared memory requires Linux and native 64-bit atomics",
        )
    }

    impl SharedMemory {
        pub fn create(_bytes: usize) -> io::Result<Self> {
            Err(unsupported())
        }

        pub fn len(&self) -> usize {
            0
        }

        pub fn is_empty(&self) -> bool {
            true
        }

        pub fn load(&self, _index: usize) -> io::Result<u64> {
            Err(unsupported())
        }

        pub fn store(&self, _index: usize, _value: u64) -> io::Result<()> {
            Err(unsupported())
        }

        pub fn fetch_add(&self, _index: usize, _delta: u64) -> io::Result<u64> {
            Err(unsupported())
        }

        pub fn increment_counter(&self) -> u64 {
            unreachable!("SharedMemory::create is unsupported on this platform")
        }

        pub fn counter(&self) -> u64 {
            unreachable!("SharedMemory::create is unsupported on this platform")
        }
    }
}

pub use shared::SharedMemory;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn buffers_expose_exact_zeroed_lengths() {
        let pool = BufferPool::new(1024, Duration::from_secs(60));
        for len in [0, 1, 3, 8, 65] {
            let buffer = pool.acquire(len);
            assert_eq!(buffer.len(), len);
            assert!(buffer.iter().all(|byte| *byte == 0));
        }
    }

    #[test]
    fn rounded_bucket_is_reused_and_all_padding_is_cleared() {
        let pool = BufferPool::new(64, Duration::from_secs(60));
        let mut buffer = pool.acquire(5);
        assert_eq!(buffer.bytes.len(), 8);
        let allocation = buffer.as_ptr();
        buffer[..].fill(42);
        // Simulate sensitive bytes anywhere in the backing allocation.
        buffer.bytes[7] = 99;
        drop(buffer);
        assert_eq!(pool.cached_bytes(), 8);
        let buffer = pool.acquire(7);
        assert_eq!(buffer.as_ptr(), allocation);
        assert!(buffer.bytes.iter().all(|byte| *byte == 0));
        assert_eq!(pool.cached_bytes(), 0);
        assert!(pool.inner.lock().buckets.is_empty());
    }

    #[test]
    fn byte_budget_counts_bucket_capacity_and_rejects_excess_returns() {
        let pool = BufferPool::new(12, Duration::from_secs(60));
        let eight = pool.acquire(5);
        let four = pool.acquire(3);
        let excess_four = pool.acquire(4);
        let oversized = pool.acquire(9);
        drop(eight);
        assert_eq!(pool.cached_bytes(), 8);
        drop(four);
        assert_eq!(pool.cached_bytes(), 12);
        drop(excess_four);
        drop(oversized);
        assert_eq!(pool.cached_bytes(), 12);
    }

    #[test]
    fn clones_share_cache_and_checked_out_buffers_are_not_counted() {
        let pool = BufferPool::new(64, Duration::from_secs(60));
        let clone = pool.clone();
        let first = pool.acquire(5);
        let second = clone.acquire(5);
        assert_eq!(clone.cached_bytes(), 0);
        drop(first);
        assert_eq!(clone.cached_bytes(), 8);
        drop(second);
        assert_eq!(pool.cached_bytes(), 16);
    }

    #[test]
    fn tick_reclaims_only_expired_idle_buffers() {
        let pool = BufferPool::new(64, Duration::from_secs(60));
        let old = pool.acquire(5);
        let fresh = pool.acquire(3);
        let checked_out = pool.acquire(9);
        drop(old);
        drop(fresh);
        {
            let mut state = pool.inner.lock();
            state.buckets.get_mut(&8).unwrap()[0].returned_at =
                Instant::now() - Duration::from_secs(120);
        }
        assert_eq!(pool.reclaim_idle(), 8);
        assert_eq!(pool.cached_bytes(), 4);
        assert_eq!(pool.reclaim_idle(), 0);
        drop(checked_out);
        assert_eq!(pool.cached_bytes(), 20);
    }

    #[test]
    fn zero_budget_or_zero_idle_disables_cache() {
        for pool in [
            BufferPool::new(0, Duration::from_secs(60)),
            BufferPool::new(64, Duration::ZERO),
        ] {
            drop(pool.acquire(5));
            drop(pool.acquire(0));
            assert_eq!(pool.cached_bytes(), 0);
            assert_eq!(pool.reclaim_idle(), 0);
        }
    }

    #[test]
    fn outstanding_buffer_keeps_its_pool_alive() {
        let pool = BufferPool::new(64, Duration::from_secs(60));
        let weak = Arc::downgrade(&pool.inner);
        let buffer = pool.acquire(5);
        drop(pool);
        assert!(weak.upgrade().is_some());
        drop(buffer);
        assert!(weak.upgrade().is_none());
    }

    #[test]
    fn simultaneous_pool_users_never_see_previous_tenant_bytes() {
        let pool = BufferPool::new(64, Duration::from_secs(60));
        let threads: Vec<_> = (1..=8)
            .map(|tenant| {
                let pool = pool.clone();
                std::thread::spawn(move || {
                    for iteration in 0..500 {
                        let mut buffer = pool.acquire(1 + iteration % 16);
                        assert!(buffer.iter().all(|byte| *byte == 0));
                        buffer.fill(tenant);
                        drop(buffer);
                        assert!(pool.cached_bytes() <= 64);
                        if iteration % 31 == 0 {
                            pool.reclaim_idle();
                        }
                    }
                })
            })
            .collect();
        for thread in threads {
            thread.join().unwrap();
        }
        assert!(pool.cached_bytes() <= 64);
    }

    #[test]
    #[should_panic(expected = "buffer size exceeds")]
    fn unrepresentable_bucket_panics_before_allocating() {
        let pool = BufferPool::new(64, Duration::from_secs(60));
        let _ = pool.acquire(usize::MAX);
    }

    #[cfg(not(all(target_os = "linux", target_has_atomic = "64")))]
    #[test]
    fn shared_memory_is_explicitly_unsupported_on_other_platforms() {
        let error = SharedMemory::create(64).unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::Unsupported);
    }

    #[cfg(all(target_os = "linux", target_has_atomic = "64"))]
    mod linux {
        use super::*;
        use std::io;
        use std::sync::atomic::AtomicU64;

        #[test]
        fn shared_slots_are_zeroed_bounded_and_byte_budgeted() {
            let shared = SharedMemory::create(3 * std::mem::size_of::<AtomicU64>() + 1).unwrap();
            assert_eq!(shared.len(), 3);
            assert!(!shared.is_empty());
            for index in 0..shared.len() {
                assert_eq!(shared.load(index).unwrap(), 0);
            }
            shared.store(1, 41).unwrap();
            assert_eq!(shared.fetch_add(1, 1).unwrap(), 41);
            assert_eq!(shared.load(1).unwrap(), 42);
            assert_eq!(shared.load(2).unwrap(), 0);
            for index in [3, usize::MAX] {
                assert_eq!(
                    shared.load(index).unwrap_err().kind(),
                    io::ErrorKind::InvalidInput
                );
                assert_eq!(
                    shared.store(index, 5).unwrap_err().kind(),
                    io::ErrorKind::InvalidInput
                );
                assert_eq!(
                    shared.fetch_add(index, 5).unwrap_err().kind(),
                    io::ErrorKind::InvalidInput
                );
            }
            assert_eq!(shared.load(1).unwrap(), 42);
        }

        #[test]
        fn invalid_mapping_sizes_fail_without_mapping() {
            for bytes in [0, std::mem::size_of::<AtomicU64>() - 1, usize::MAX] {
                assert_eq!(
                    SharedMemory::create(bytes).unwrap_err().kind(),
                    io::ErrorKind::InvalidInput
                );
            }
        }

        #[test]
        fn counter_and_slot_arithmetic_wrap_without_panicking() {
            let shared = SharedMemory::create(16).unwrap();
            assert_eq!(shared.counter(), 0);
            assert_eq!(shared.increment_counter(), 1);
            assert_eq!(shared.counter(), 1);
            shared.store(0, u64::MAX).unwrap();
            assert_eq!(shared.increment_counter(), 0);
            shared.store(1, u64::MAX).unwrap();
            assert_eq!(shared.fetch_add(1, 2).unwrap(), u64::MAX);
            assert_eq!(shared.load(1).unwrap(), 1);
        }

        #[test]
        fn shared_atomics_support_arc_and_concurrent_updates() {
            fn assert_send_sync<T: Send + Sync>() {}
            assert_send_sync::<SharedMemory>();
            let shared = Arc::new(SharedMemory::create(16).unwrap());
            let threads: Vec<_> = (0..8)
                .map(|_| {
                    let shared = Arc::clone(&shared);
                    std::thread::spawn(move || {
                        for _ in 0..1000 {
                            shared.increment_counter();
                            shared.fetch_add(1, 2).unwrap();
                        }
                    })
                })
                .collect();
            for thread in threads {
                thread.join().unwrap();
            }
            assert_eq!(shared.counter(), 8000);
            assert_eq!(shared.load(1).unwrap(), 16000);
        }

        #[test]
        fn fork_inherits_the_same_atomic_counter() {
            let shared = SharedMemory::create(8).unwrap();
            // A Rust test harness is multithreaded. The child intentionally
            // executes ONLY native atomics and async-signal-safe _exit: no
            // allocation, Rust mutex, formatting, panic, or destructors.
            // Production creates/forks from a single-threaded master instead.
            let pid = unsafe { libc::fork() };
            if pid == 0 {
                for _ in 0..1000 {
                    shared.increment_counter();
                }
                unsafe { libc::_exit(0) };
            }
            assert!(pid > 0, "fork failed: {}", io::Error::last_os_error());
            for _ in 0..1000 {
                shared.increment_counter();
            }
            let mut status = 0;
            loop {
                let waited = unsafe { libc::waitpid(pid, &mut status, 0) };
                if waited == pid {
                    break;
                }
                assert_eq!(
                    io::Error::last_os_error().kind(),
                    io::ErrorKind::Interrupted
                );
            }
            assert!(libc::WIFEXITED(status));
            assert_eq!(libc::WEXITSTATUS(status), 0);
            assert_eq!(shared.counter(), 2000);
        }
    }
}
