//! Process-local buffer pools and robustly locked shared bytes.
//!
//! Create each [`BufferPool`] inside its worker: its ordinary Rust
//! mutex is process-local, not an interprocess synchronization primitive. The
//! pool starts no threads; workers call [`BufferPool::reclaim_idle`] on ticks.
//!
//! Create [`SharedMemory`] in the master before spawning workers. On Linux they
//! inherit the mapping through fork. Windows workers open the same page-file
//! mapping and kernel mutexes by name. Native zone headers and relative offsets
//! are shared. Rust ownership and the authoritative plan stay process-private.
//! Never fork a process while it or its other threads hold a guard. Locks held
//! in other worker processes do not prevent master-side fork. Modules must
//! validate or repair their own state. See [crate::containers] for typed layouts.

pub(crate) mod slab;
pub use slab::{Handle, Slab};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Invalid,
    Busy,
    Full,
    Stale,
    Corrupt,
    Quarantined,
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "shared memory: {self:?}")
    }
}
impl std::error::Error for Error {}
pub type Result<T, E = Error> = std::result::Result<T, E>;

#[cfg(all(feature = "runtime-tests", target_os = "linux"))]
thread_local! {
    #[doc(hidden)]
    pub static FAULT: std::cell::Cell<&'static str> = const { std::cell::Cell::new("") };
}
#[cfg(all(feature = "runtime-tests", target_os = "linux"))]
pub(crate) fn fault(point: &str) {
    if FAULT.get() == point {
        // SAFETY: test child stops itself at a deterministic instruction.
        unsafe {
            libc::raise(libc::SIGSTOP);
        }
    }
}

mod zone;
pub use zone::{LayoutKind, Region, RegionHeader, ZoneSpec};

use std::collections::BTreeMap;
use std::ops::{Deref, DerefMut};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

/// Hysteresis for worker-local connection tables that store connections inline.
/// Call once per worker turn, including idle turns, with the current table usage.
#[derive(Default)]
pub struct ConnectionTableReclaim {
    sparse_since: Option<Instant>,
}

impl ConnectionTableReclaim {
    /// Return a target for `shrink_to` after two seconds at or below one quarter
    /// occupancy. Keep spare slots for the next burst. A drained large table
    /// can release its allocation completely.
    #[inline]
    pub fn target(&mut self, len: usize, capacity: usize) -> Option<usize> {
        self.target_at(len, capacity, Instant::now)
    }

    pub(crate) fn target_at(
        &mut self,
        len: usize,
        capacity: usize,
        now: impl FnOnce() -> Instant,
    ) -> Option<usize> {
        // Skip the clock read entirely on small or normally loaded tables.
        if capacity < 64 || len > capacity / 4 {
            self.sparse_since = None;
            return None;
        }
        let now = now();
        let since = self.sparse_since.get_or_insert(now);
        if now.saturating_duration_since(*since) < Duration::from_secs(2) {
            return None;
        }
        self.sparse_since = None;
        Some(if len == 0 { 0 } else { (2 * len).max(16) })
    }
}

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

/// A named, independently locked byte region in a shared mapping.
/// Legacy single-shard declaration. Use [ZoneSpec] for typed data.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RegionSpec {
    pub name: String,
    pub bytes: usize,
}

#[cfg(all(any(target_os = "linux", windows), target_has_atomic = "64"))]
mod shared {
    mod upgrade;
    mod zone;
    use super::{LayoutKind, RegionSpec, ZoneSpec};
    use std::io;
    use std::marker::PhantomData;
    #[cfg(target_os = "linux")]
    use std::mem::MaybeUninit;
    use std::mem::{align_of, size_of};
    use std::ptr::NonNull;
    use std::rc::Rc;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use zone::{Header, Status};

    #[cfg(windows)]
    mod windows;
    #[cfg(windows)]
    use windows::MutexGuard;

    // Only native synchronization fields live in the lock record.
    // No Rust owner, Arc counter, name, pointer or business schema lives here.
    // Keep the accept lock's tail padding in the base budget. A short Windows
    // region must never fit into that padding without paying region_bytes.
    #[cfg_attr(windows, repr(align(8)))]
    #[repr(C)]
    struct SharedMutex {
        #[cfg(target_os = "linux")]
        raw: libc::pthread_mutex_t,
        // Win32 mutexes are recursive. Share a held bit across *all* views to
        // prevent a second exclusive byte borrow on the same thread.
        #[cfg(windows)]
        held: AtomicBool,
        poisoned: AtomicBool,
        // Advisory only. Occupies existing tail padding on both platforms.
        #[cfg(any(windows, target_pointer_width = "64"))]
        hint: std::sync::atomic::AtomicU32,
    }

    // Preserve the accept lock footprint and base atomic capacity.
    #[cfg(all(target_os = "linux", target_pointer_width = "64"))]
    const _: () = {
        let alignment = align_of::<libc::pthread_mutex_t>();
        let bytes = size_of::<libc::pthread_mutex_t>() + size_of::<AtomicBool>();
        assert!(align_of::<SharedMutex>() == alignment);
        assert!(size_of::<SharedMutex>() == bytes.next_multiple_of(alignment));
    };

    #[derive(Debug)]
    struct RegionLayout {
        header: usize,
        stride: usize,
        shards: usize,
        mutex: usize,
        data: usize,
        bytes: usize,
    }

    #[derive(Debug)]
    struct Layout {
        accept: usize,
        regions: Vec<RegionLayout>,
        // Keep declaration order for layout compatibility, but avoid a linear
        // name scan on every acquisition when there are many upstream groups.
        by_name: Vec<usize>,
        atomics: usize,
        slots: usize,
    }

    fn invalid(message: &'static str) -> io::Error {
        io::Error::new(io::ErrorKind::InvalidInput, message)
    }

    fn align_up(offset: usize, alignment: usize) -> io::Result<usize> {
        offset
            .checked_add(alignment - 1)
            .map(|value| value & !(alignment - 1))
            .ok_or_else(|| invalid("shared memory alignment overflow"))
    }

    fn reserve(cursor: &mut usize, bytes: usize, alignment: usize) -> io::Result<usize> {
        let start = align_up(*cursor, alignment)?;
        *cursor = start
            .checked_add(bytes)
            .ok_or_else(|| invalid("shared memory layout overflow"))?;
        Ok(start)
    }

    fn legacy(regions: &[RegionSpec]) -> Vec<ZoneSpec> {
        regions.iter().cloned().map(Into::into).collect()
    }

    impl Layout {
        fn new(bytes: usize, regions: &[RegionSpec]) -> io::Result<Self> {
            Self::zones(bytes, &legacy(regions))
        }
        fn zones(bytes: usize, regions: &[ZoneSpec]) -> io::Result<Self> {
            if bytes == 0 || bytes > isize::MAX as usize {
                return Err(invalid("shared memory capacity must be 1..=isize::MAX"));
            }
            let mut cursor = 0;
            let accept = reserve(
                &mut cursor,
                size_of::<SharedMutex>(),
                align_of::<SharedMutex>(),
            )?;
            let mut layouts = Vec::new();
            layouts
                .try_reserve_exact(regions.len())
                .map_err(io::Error::other)?;
            let mut by_name = Vec::new();
            by_name
                .try_reserve_exact(regions.len())
                .map_err(io::Error::other)?;
            by_name.extend(0..regions.len());
            by_name.sort_unstable_by_key(|&i| &regions[i].name);
            if by_name
                .windows(2)
                .any(|pair| regions[pair[0]].name == regions[pair[1]].name)
            {
                return Err(invalid("duplicate shared region name"));
            }
            for region in regions {
                if region.name.is_empty() || region.bytes == 0 {
                    return Err(invalid(
                        "shared regions require a nonempty name and positive bytes",
                    ));
                }
                if region.shards == 0
                    || region.version == 0
                    || (region.kind == LayoutKind::Atomic && region.bytes % 8 != 0)
                {
                    return Err(invalid("invalid shard count, version or atomic size"));
                }
                if let LayoutKind::Slab { root_bytes } = region.kind {
                    super::slab::validate_size(region.bytes, root_bytes)
                        .map_err(|_| invalid("invalid shared slab geometry"))?;
                }
                let header = reserve(&mut cursor, size_of::<Header>(), align_of::<Header>())?;
                let alignment = align_of::<SharedMutex>().max(8);
                let mutex = reserve(&mut cursor, size_of::<SharedMutex>(), alignment)?;
                reserve(&mut cursor, size_of::<Status>(), 8)?;
                let data = reserve(&mut cursor, region.bytes, 8)?;
                let stride = align_up(cursor - mutex, alignment)?;
                let span = stride
                    .checked_mul(region.shards)
                    .ok_or_else(|| invalid("shard span overflow"))?;
                cursor = mutex
                    .checked_add(span)
                    .ok_or_else(|| invalid("shard layout overflow"))?;
                if cursor > bytes {
                    return Err(invalid("shared region plan exceeds total capacity"));
                }
                layouts.push(RegionLayout {
                    header,
                    stride,
                    shards: region.shards,
                    mutex,
                    data,
                    bytes: region.bytes,
                });
            }
            let atomics = align_up(cursor, align_of::<AtomicU64>())?;
            let minimum = atomics
                .checked_add(size_of::<AtomicU64>())
                .ok_or_else(|| invalid("shared atomic area overflow"))?;
            if minimum > bytes {
                return Err(invalid(
                    "shared memory must also fit its locks and counter slot",
                ));
            }
            Ok(Self {
                accept,
                regions: layouts,
                by_name,
                atomics,
                slots: (bytes - atomics) / size_of::<AtomicU64>(),
            })
        }
    }

    /// A fixed-capacity mapping shared across reloads and compatible upgrades.
    ///
    /// The mapping budget covers headers, lock state, payloads, padding, then the
    /// remaining atomic slots. Windows keeps the mutex handles outside the
    /// mapping. At least slot zero (counter) must fit. Payloads start zeroed
    /// except for allocator metadata. len() counts only base AtomicU64 slots.
    ///
    /// Only byte storage, native atomics and synchronization state
    /// inhabit the mapping. Names, Vecs, layout plans and owner pointers live in this
    /// process-private struct. Never put contexts, process tables, Arcs, application
    /// pointers, ordinary Rust Mutexes, or other Rust-owned values in region bytes.
    ///
    /// Windows workers reopen the master's mapping and mutexes at startup.
    /// On Linux create once in a single-threaded master before forking workers.
    /// **Never fork a process while that process holds an accept or region
    /// guard**, including in any of its other threads; prevent those threads
    /// acquiring guards during fork too. A lock held by a DIFFERENT worker
    /// process does not prevent the master from forking a new generation. A child
    /// of a multithreaded parent must obey the usual async-signal-safety rules
    /// until exec. All workers sharing data must inherit the same mapping and
    /// immutable plan, including workers draining across reloads.
    /// The last process-local Arc owner unmaps only this process's view.
    /// Each guard strongly retains that private mapping owner. Forgetting a
    /// guard deliberately leaks its mapping so the OS can still recover the
    /// lock when the owning thread exits.
    #[derive(Debug)]
    pub struct SharedMemory {
        inner: Arc<Mapping>,
        // Private to this supervisor and its workers, never read back from
        // the latest candidate's reservation while an older master drains.
        pub(crate) generation_base: u64,
        declared: std::sync::OnceLock<Declarations>,
    }

    // A registry sees exactly its declaration order and qualified names.
    // All offsets and payload checks still use the immutable physical plan.
    #[derive(Debug)]
    struct Declarations {
        zones: Vec<ZoneSpec>,
        specs: Vec<RegionSpec>,
        by_name: Vec<(usize, usize)>,
    }

    // Every pointer, Vec, Arc counter and layout field is process-private.
    // Only the allocation referenced by mapping is shared.
    #[derive(Debug)]
    struct Mapping {
        mapping: NonNull<u8>,
        #[cfg(target_os = "linux")]
        mapped_bytes: usize,
        #[cfg(windows)]
        native: windows::Handles,
        layout: Layout,
        region_specs: Vec<RegionSpec>,
        zones: Vec<ZoneSpec>,
    }

    // SAFETY: Layout checks all additions, alignment and bounds before mapping.
    // Accept lock, each region lock/data interval and atomic area are
    // pairwise disjoint. The page-aligned base satisfies both native alignments.
    // Every slot/lock/poison flag is initialized before publication. AtomicU64
    // references touch only their slots; AtomicBool references only their own
    // disjoint lock fields. Bytes are borrowed only inside an HRTB closure under
    // their nonrecursive robust lock. No byte reference escapes even a leaked
    // guard whose thread later dies (robust recovery could otherwise alias it).
    // Guards are !Send/!Sync, so unlock runs on the acquiring thread. Private
    // metadata is immutable. Both platforms provide cache-coherent shared views.
    unsafe impl Send for Mapping {}
    // SAFETY: same disjointness/locking argument for &Self. Every acquired guard
    // retains a strong private Arc, even if forgotten, so a robust-list entry
    // cannot outlive its mapped mutex. Another process's munmap cannot invalidate us.
    unsafe impl Sync for Mapping {}

    #[cfg(target_os = "linux")]
    struct MutexAttributes(libc::pthread_mutexattr_t);

    #[cfg(target_os = "linux")]
    impl MutexAttributes {
        fn new() -> io::Result<Self> {
            let mut attributes = MaybeUninit::uninit();
            // SAFETY: pthread initializes a correctly sized local out-pointer.
            let status = unsafe { libc::pthread_mutexattr_init(attributes.as_mut_ptr()) };
            if status != 0 {
                return Err(io::Error::from_raw_os_error(status));
            }
            // SAFETY: init succeeded; attributes stay process-private.
            let mut attributes = Self(unsafe { attributes.assume_init() });
            for status in [
                // SAFETY: each setter receives initialized, exclusive attrs.
                unsafe {
                    libc::pthread_mutexattr_setpshared(
                        &mut attributes.0,
                        libc::PTHREAD_PROCESS_SHARED,
                    )
                },
                unsafe {
                    libc::pthread_mutexattr_setrobust(&mut attributes.0, libc::PTHREAD_MUTEX_ROBUST)
                },
                // NORMAL trylock returns EBUSY even on same-thread reentry.
                unsafe {
                    libc::pthread_mutexattr_settype(&mut attributes.0, libc::PTHREAD_MUTEX_NORMAL)
                },
            ] {
                if status != 0 {
                    return Err(io::Error::from_raw_os_error(status));
                }
            }
            Ok(attributes)
        }
    }

    #[cfg(target_os = "linux")]
    impl Drop for MutexAttributes {
        fn drop(&mut self) {
            // SAFETY: destroys only this initialized process-local attribute.
            unsafe { libc::pthread_mutexattr_destroy(&mut self.0) };
        }
    }

    impl SharedMemory {
        pub fn create(bytes: usize) -> io::Result<Self> {
            Self::create_with_regions(bytes, &[])
        }

        /// Check names, all offsets/alignment/overflow and total capacity without
        /// mapping memory or creating synchronization primitives.
        pub fn validate_layout(bytes: usize, regions: &[RegionSpec]) -> io::Result<()> {
            Layout::new(bytes, regions).map(|_| ())
        }

        /// Exact minimum mapping length including native locks, padding and
        /// one counter slot. Does not allocate a mapping or initialize locks.
        pub fn minimum_bytes(regions: &[RegionSpec]) -> io::Result<usize> {
            let layout = Layout::new(isize::MAX as usize, regions)?;
            // Layout::new already checked this sum against the supplied limit.
            Ok(layout.atomics + size_of::<AtomicU64>())
        }

        #[cfg(target_os = "linux")]
        pub fn create_with_regions(bytes: usize, regions: &[RegionSpec]) -> io::Result<Self> {
            Self::create_with_zones(bytes, &legacy(regions))
        }
        #[cfg(target_os = "linux")]
        pub fn create_with_zones(bytes: usize, zones: &[ZoneSpec]) -> io::Result<Self> {
            let layout = Layout::zones(bytes, zones)?;
            Self::map_zones(bytes, zones, layout, -1, true)
        }
        #[cfg(target_os = "linux")]
        fn map_zones(
            bytes: usize,
            zones: &[ZoneSpec],
            layout: Layout,
            fd: std::os::fd::RawFd,
            create: bool,
        ) -> io::Result<Self> {
            // Clone metadata before publishing/forking; none of it is mapped.
            let region_specs = zones.iter().map(ZoneSpec::legacy).collect();
            // SAFETY: layout validated the nonzero representable total length.
            let address = unsafe {
                libc::mmap(
                    std::ptr::null_mut(),
                    bytes,
                    libc::PROT_READ | libc::PROT_WRITE,
                    libc::MAP_SHARED | if fd == -1 { libc::MAP_ANONYMOUS } else { 0 },
                    fd,
                    0,
                )
            };
            if address == libc::MAP_FAILED {
                return Err(io::Error::last_os_error());
            }
            let Some(mapping) = NonNull::new(address.cast::<u8>()) else {
                // SAFETY: even unusable zero-address success must be unmapped.
                unsafe { libc::munmap(address, bytes) };
                return Err(io::Error::other("mmap returned a null address"));
            };
            let shared = Self {
                generation_base: 0,
                declared: Default::default(),
                inner: Arc::new(Mapping {
                    mapping,
                    mapped_bytes: bytes,
                    layout,
                    region_specs,
                    zones: zones.to_vec(),
                }),
            };
            if address as usize % align_of::<AtomicU64>() != 0
                || address as usize % align_of::<SharedMutex>() != 0
            {
                return Err(io::Error::other(
                    "mmap base does not satisfy native alignment",
                ));
            }
            if !create {
                shared.check_zones(zones)?;
                return Ok(shared);
            }
            let attributes = MutexAttributes::new()?;
            for offset in std::iter::once(shared.inner.layout.accept).chain(
                shared
                    .inner
                    .layout
                    .regions
                    .iter()
                    .flat_map(RegionLayout::offsets),
            ) {
                // SAFETY: repr(C) lock storage is aligned/disjoint and private
                // during construction; initialize only the atomic fields here.
                unsafe {
                    std::ptr::addr_of_mut!((*shared.mutex_storage(offset)).poisoned)
                        .write(AtomicBool::new(false));
                    #[cfg(target_pointer_width = "64")]
                    std::ptr::addr_of_mut!((*shared.mutex_storage(offset)).hint)
                        .write(std::sync::atomic::AtomicU32::new(0));
                }
                // SAFETY: each aligned, disjoint interval is exclusively owned;
                // no thread/process can see the mapping before create returns.
                let status =
                    unsafe { libc::pthread_mutex_init(shared.mutex(offset), &attributes.0) };
                if status != 0 {
                    // Drop unmaps partial initialization too, without destroying
                    // any mutex in a potentially inherited shared mapping.
                    return Err(io::Error::from_raw_os_error(status));
                }
            }
            for index in 0..shared.inner.layout.slots {
                // SAFETY: complete initialized slots fit the checked interval.
                unsafe { shared.atomics().add(index).write(AtomicU64::new(0)) };
            }
            shared.publish()?;
            Ok(shared)
        }

        /// A monotonic ID for the local generation within this mapping.
        /// Use it for shared publication fences across binary upgrades.
        /// Status and peer messages retain the master-local generation.
        pub fn generation_id(&self, generation: u64) -> u64 {
            self.generation_base + generation
        }

        pub fn region_specs(&self) -> &[RegionSpec] {
            self.declared
                .get()
                .map_or(&self.inner.region_specs, |view| &view.specs)
        }

        /// Application AtomicU64 slots, including counter zero; excludes the
        /// internal AtomicBool terminal-poison flags.
        pub fn len(&self) -> usize {
            self.inner.layout.slots
        }

        /// A successfully created mapping always has at least slot zero.
        pub fn is_empty(&self) -> bool {
            self.len() == 0
        }

        fn mutex_storage(&self, offset: usize) -> *mut SharedMutex {
            // SAFETY: all callers use a checked, aligned storage offset.
            unsafe { self.inner.mapping.as_ptr().add(offset).cast() }
        }

        #[cfg(target_os = "linux")]
        fn mutex(&self, offset: usize) -> *mut libc::pthread_mutex_t {
            // SAFETY: repr(C) places raw first; no reference to the surrounding
            // storage is created while pthread mutates its own field.
            unsafe { std::ptr::addr_of_mut!((*self.mutex_storage(offset)).raw) }
        }

        fn poisoned(&self, offset: usize) -> &AtomicBool {
            // SAFETY: only this initialized atomic field is borrowed, never the
            // native pthread field or the surrounding shared storage as a whole.
            unsafe { &*std::ptr::addr_of!((*self.mutex_storage(offset)).poisoned) }
        }

        fn atomics(&self) -> *mut AtomicU64 {
            // SAFETY: checked atomic interval is initialized and disjoint.
            unsafe {
                self.inner
                    .mapping
                    .as_ptr()
                    .add(self.inner.layout.atomics)
                    .cast()
            }
        }

        fn slot(&self, index: usize) -> io::Result<&AtomicU64> {
            if index >= self.len() {
                return Err(invalid("shared atomic slot index is out of bounds"));
            }
            // SAFETY: index is in bounds; only atomic references escape.
            Ok(unsafe { &*self.atomics().add(index) })
        }

        pub fn load(&self, index: usize) -> io::Result<u64> {
            Ok(self.slot(index)?.load(Ordering::SeqCst))
        }
        pub fn store(&self, index: usize, value: u64) -> io::Result<()> {
            self.slot(index)?.store(value, Ordering::SeqCst);
            Ok(())
        }
        /// Add modulo 2^64, returning the value BEFORE the addition.
        pub fn fetch_add(&self, index: usize, delta: u64) -> io::Result<u64> {
            Ok(self.slot(index)?.fetch_add(delta, Ordering::SeqCst))
        }
        /// Increment reserved slot zero, returning its new (wrapping) value.
        pub fn increment_counter(&self) -> u64 {
            // SAFETY: construction reserves at least one initialized atomic.
            unsafe { &*self.atomics() }
                .fetch_add(1, Ordering::SeqCst)
                .wrapping_add(1)
        }
        pub fn counter(&self) -> u64 {
            // SAFETY: construction reserves at least one initialized atomic.
            unsafe { &*self.atomics() }.load(Ordering::SeqCst)
        }

        #[cfg(target_os = "linux")]
        // Keep the busy path in the caller. Returning successive nested
        // Result<Option<Guard>> values otherwise spills the guard at each layer.
        #[inline(always)]
        fn try_mutex(&self, offset: usize) -> io::Result<Option<MutexGuard<'_>>> {
            let poisoned = self.poisoned(offset);
            if poisoned.load(Ordering::Acquire) {
                return Err(io::Error::from_raw_os_error(libc::ENOTRECOVERABLE));
            }
            let mutex = self.mutex(offset);
            // glibc BZ #27458: trylock may return ENOTRECOVERABLE without
            // releasing its lock word, making subsequent calls return EBUSY.
            // Shared terminal poison bypasses that path after an unrepaired
            // Drop. In-flight calls recheck poison below; even if one hits that
            // glibc bug, its error path clears pending and never enqueues the
            // mutex. The unusable native lock word need not be inspected/reset.
            // Do NOT substitute timedlock: some glibc timeout paths leave the
            // robust-list pending pointer uncleared, creating a lifetime hazard.
            // SAFETY: initialized robust NORMAL mutex is protected by self.inner.
            // Success immediately gives the guard another strong mapping owner.
            let status = unsafe { libc::pthread_mutex_trylock(mutex) };
            let result = match status {
                0 | libc::EOWNERDEAD => Ok(Some(MutexGuard {
                    mutex,
                    poisoned: poisoned as *const AtomicBool,
                    owner_died: status == libc::EOWNERDEAD,
                    needs_consistent: status == libc::EOWNERDEAD,
                    _owner: PhantomData,
                    _mapping: Arc::clone(&self.inner),
                    _not_send_sync: PhantomData,
                })),
                libc::EBUSY => Ok(None),
                libc::ENOTRECOVERABLE => {
                    poisoned.store(true, Ordering::Release);
                    Err(io::Error::from_raw_os_error(status))
                }
                status => Err(io::Error::from_raw_os_error(status)),
            };
            // Recheck ALL paths, including successful owner-death acquisition:
            // a poison publisher could die between publishing and unlocking.
            // Never hand terminal data back to a module. Dropping a just-created
            // internal guard unlocks it (without making owner-dead data valid).
            if poisoned.load(Ordering::Acquire) {
                drop(result);
                Err(io::Error::from_raw_os_error(libc::ENOTRECOVERABLE))
            } else {
                result
            }
        }

        /// Nonblocking global accept admission shared by all worker generations.
        /// Busy (including recursive acquisition) returns None. Owner death is
        /// automatically made consistent because this lock protects no business
        /// state. The RAII guard unlocks on Drop and is neither Send nor Sync.
        pub fn try_accept_lock(&self) -> io::Result<Option<AcceptGuard<'_>>> {
            let Some(mut lock) = self.try_mutex(self.inner.layout.accept)? else {
                return Ok(None);
            };
            lock.make_consistent()?;
            Ok(Some(AcceptGuard {
                #[cfg(any(windows, target_pointer_width = "64"))]
                pid: {
                    let pid = self.hint(self.inner.layout.accept);
                    pid.store(zone::diagnostic_pid(), Ordering::Release);
                    pid
                },
                _lock: lock,
            }))
        }

        /// Advisory PID in the accept lock's otherwise unused hint word.
        #[cfg(any(windows, target_pointer_width = "64"))]
        pub fn accept_owner_pid(&self) -> Option<u32> {
            let pid = self.hint(self.inner.layout.accept).load(Ordering::Acquire);
            (pid != 0).then_some(pid)
        }

        fn region_index(&self, name: &str) -> io::Result<usize> {
            self.lookup_region(name).map(|(_, index)| index)
        }

        fn lookup_region(&self, name: &str) -> io::Result<(Option<usize>, usize)> {
            let Some(view) = self.declared.get() else {
                return self.physical_index(name).map(|index| (None, index));
            };
            let pos = view
                .by_name
                .binary_search_by(|&(i, _)| view.zones[i].name.as_str().cmp(name))
                .map_err(|_| invalid("unknown shared region name"))?;
            let (logical, physical) = view.by_name[pos];
            Ok((Some(logical), physical))
        }

        fn physical_index(&self, name: &str) -> io::Result<usize> {
            let layout = &self.inner.layout;
            let index = layout
                .by_name
                .binary_search_by(|&i| self.inner.region_specs[i].name.as_str().cmp(name))
                .map_err(|_| invalid("unknown shared region name"))?;
            Ok(layout.by_name[index])
        }

        #[cfg(any(windows, target_pointer_width = "64"))]
        fn hint(&self, offset: usize) -> &std::sync::atomic::AtomicU32 {
            // SAFETY: only borrow the initialized atomic field. The adjacent
            // native mutex may be modified by pthread at any time.
            unsafe { &*std::ptr::addr_of!((*self.mutex_storage(offset)).hint) }
        }

        /// A nonzero advisory value from the last completed single-shard update.
        /// For sharded zones use Region::shard_hint with the specific shard.
        /// May be stale immediately. Never use a hint to authorize a reservation
        /// or access the protected bytes without acquiring the region.
        #[cfg(any(windows, target_pointer_width = "64"))]
        pub fn region_hint(&self, name: &str) -> Option<u32> {
            let index = self.region_index(name).ok()?;
            self.shard_hint(index, None)
        }

        #[cfg(any(windows, target_pointer_width = "64"))]
        pub(in crate::memory) fn shard_hint(
            &self,
            index: usize,
            shard: Option<usize>,
        ) -> Option<u32> {
            let layout = &self.inner.layout.regions[index];
            let i = match shard {
                None if layout.shards == 1 => 0,
                Some(i) if i < layout.shards => i,
                _ => return None,
            };
            let offset = layout.mutex + i * layout.stride;
            #[cfg(windows)]
            {
                // SAFETY: checked shard, initialized atomic in the lock prefix.
                let lock = unsafe { &*self.mutex_storage(offset) };
                if lock.held.load(Ordering::Acquire) {
                    return None;
                }
            }
            let hint = self.hint(offset).load(Ordering::Acquire);
            (hint != 0 && !self.poisoned(offset).load(Ordering::Acquire)).then_some(hint)
        }

        /// Borrow named bytes exclusively without blocking a worker.
        /// Busy (including recursion) returns None; an unknown name is InvalidInput.
        /// Owner death grants ownership without repairing bytes. Inspect
        /// owner_died(), validate or repair bytes, then call make_consistent(). Dropping
        /// without repair permanently poisons this region.
        pub fn try_region(&self, name: &str) -> io::Result<Option<RegionGuard<'_>>> {
            let index = self.region_index(name)?;
            if self.inner.zones[index].shards != 1
                || self.inner.zones[index].kind != LayoutKind::Raw
            {
                return Err(invalid("try_region requires one raw shard"));
            }
            self.lock_shard::<true>(index, 0)
        }
    }

    #[cfg(target_os = "linux")]
    #[derive(Debug)]
    struct MutexGuard<'a> {
        mutex: *mut libc::pthread_mutex_t,
        poisoned: *const AtomicBool,
        owner_died: bool,
        needs_consistent: bool,
        _owner: PhantomData<&'a SharedMemory>,
        // Dropped AFTER MutexGuard::drop unlocks/removes the pthread list node.
        // If the guard is forgotten, this Arc is deliberately forgotten too.
        _mapping: Arc<Mapping>,
        _not_send_sync: PhantomData<Rc<()>>,
    }

    #[cfg(target_os = "linux")]
    impl MutexGuard<'_> {
        fn make_consistent(&mut self) -> io::Result<()> {
            if self.needs_consistent {
                // SAFETY: this thread owns this robust mutex with EOWNERDEAD.
                let status = unsafe { libc::pthread_mutex_consistent(self.mutex) };
                if status != 0 {
                    return Err(io::Error::from_raw_os_error(status));
                }
                self.needs_consistent = false;
            }
            Ok(())
        }
    }

    #[cfg(target_os = "linux")]
    impl Drop for MutexGuard<'_> {
        #[inline]
        fn drop(&mut self) {
            // SAFETY: !Send/!Sync keeps unlock on the owning thread; _mapping
            // keeps the mutex mapped until AFTER unlock removes its robust-list
            // node, then automatic field destruction releases the strong Arc.
            // Publish terminal state BEFORE unlocking, including if killed
            // between these operations. This is synchronization state, not a
            // module dirty/commit protocol; ordinary panic still unlocks normally.
            if self.needs_consistent {
                // SAFETY: _mapping retains this initialized disjoint atomic.
                unsafe { &*self.poisoned }.store(true, Ordering::Release);
            }
            // Inconsistent native unlock intentionally poisons too.
            // Drop never panics, even when unlocking a damaged mutex fails.
            unsafe { libc::pthread_mutex_unlock(self.mutex) };
        }
    }

    /// RAII accept admission bound to its acquiring thread and mapping.
    /// Never fork while holding this guard. Neither Send nor Sync.
    #[derive(Debug)]
    pub struct AcceptGuard<'a> {
        #[cfg(any(windows, target_pointer_width = "64"))]
        pid: &'a std::sync::atomic::AtomicU32,
        _lock: MutexGuard<'a>,
    }
    #[cfg(any(windows, target_pointer_width = "64"))]
    impl Drop for AcceptGuard<'_> {
        fn drop(&mut self) {
            self.pid.store(0, Ordering::Release);
        }
    }

    /// Exclusive bytes protected by one process-shared robust mutex.
    /// Never fork while holding this guard. Neither Send nor Sync.
    /// After owner death, validate or repair data then call make_consistent().
    /// Dropping without doing so makes future acquisitions fail permanently.
    ///
    /// Owner death means the owning thread died WITHOUT unlocking. Ordinary Rust
    /// panic unwinding runs Drop and unlocks normally, so it does not set
    /// owner_died() or detect partially written data. Modules needing transactional
    /// consistency must define their own commit/version/dirty protocol, including
    /// panic handling.
    #[derive(Debug)]
    pub struct RegionGuard<'a> {
        _status: zone::Owner<'a>,
        terminal: &'a AtomicBool,
        lock: MutexGuard<'a>,
        #[cfg(any(windows, target_pointer_width = "64"))]
        hint: &'a std::sync::atomic::AtomicU32,
        #[cfg(any(windows, target_pointer_width = "64"))]
        pending_hint: u32,
        data: *mut u8,
        bytes: usize,
    }

    impl RegionGuard<'_> {
        /// True if this acquisition recovered a dead owner's mutex. Stays true
        /// after make_consistent() so the acquisition's history is preserved.
        pub fn owner_died(&self) -> bool {
            self.lock.owner_died
        }
        /// Mark module-repaired bytes consistent; does not itself repair data.
        /// A normal or already repaired guard is a no-op.
        pub fn make_consistent(&mut self) -> io::Result<()> {
            self.lock.make_consistent()
        }

        /// Publish a hint on normal release. Zero or another call to
        /// `with_bytes` invalidates it before publication.
        #[cfg(any(windows, target_pointer_width = "64"))]
        pub fn set_hint(&mut self, value: u32) {
            self.pending_hint = value;
        }

        /// Access bytes only for the dynamic extent of this closure.
        ///
        /// The higher-ranked lifetime prevents either shared or mutable byte
        /// references escaping in R or captured state. This is essential for
        /// robust locks: a leaked guard can outlive its owning thread, whose
        /// death permits another thread to recover the mutex. Deref/DerefMut
        /// would let an escaped reference survive that recovery and alias bytes.
        ///
        /// ```compile_fail
        /// use aeg_maia::memory::RegionGuard;
        /// fn escape<'g>(guard: &'g mut RegionGuard<'_>) -> &'g mut [u8] {
        ///     guard.with_bytes(|bytes| bytes)
        /// }
        /// ```
        ///
        /// ```compile_fail
        /// use aeg_maia::memory::RegionGuard;
        /// fn escape_shared<'g>(guard: &'g mut RegionGuard<'_>) -> &'g [u8] {
        ///     guard.with_bytes(|bytes| &*bytes)
        /// }
        /// ```
        pub fn with_bytes<R>(&mut self, operation: impl for<'a> FnOnce(&'a mut [u8]) -> R) -> R {
            // Invalidate before granting mutable access, including on unwind.
            #[cfg(any(windows, target_pointer_width = "64"))]
            self.set_hint(0);
            // SAFETY: checked, disjoint region interval and exclusive mutex.
            // No reference can escape this HRTB call, even if guard is leaked.
            operation(unsafe { std::slice::from_raw_parts_mut(self.data, self.bytes) })
        }
    }

    #[cfg(any(windows, target_pointer_width = "64"))]
    impl Drop for RegionGuard<'_> {
        #[inline]
        fn drop(&mut self) {
            // The native lock is still held. Never publish an uncommitted
            // value on unwind or on an unrepaired owner-death path.
            if self.pending_hint != 0 && !self.lock.needs_consistent && !std::thread::panicking() {
                self.hint.store(self.pending_hint, Ordering::Release);
            }
        }
    }

    #[cfg(target_os = "linux")]
    impl Drop for Mapping {
        fn drop(&mut self) {
            // SAFETY: original mapping/length; no references or guard Arcs remain.
            // Forgotten guards retain their Arc forever, so a pthread robust-list
            // node cannot refer into a mapping unmapped by this destructor.
            // Do NOT destroy mutexes: another process may still be using them.
            unsafe { libc::munmap(self.mapping.as_ptr().cast(), self.mapped_bytes) };
        }
    }
    #[cfg(test)]
    mod zones_test;
    #[cfg(test)]
    mod tests {
        use super::*;
        use std::sync::Arc;

        fn spec(name: &str, bytes: usize) -> RegionSpec {
            RegionSpec {
                name: name.to_owned(),
                bytes,
            }
        }

        fn minimum_bytes(regions: &[RegionSpec]) -> usize {
            Layout::new(4096, regions).unwrap().atomics + size_of::<AtomicU64>()
        }

        #[test]
        fn shared_slots_are_zeroed_bounded_and_total_byte_budgeted() {
            let overhead = minimum_bytes(&[]) - size_of::<AtomicU64>();
            let shared = SharedMemory::create(overhead + 3 * size_of::<AtomicU64>() + 1).unwrap();
            assert_eq!(shared.len(), 3);
            assert!(!shared.is_empty());
            assert!(shared.region_specs().is_empty());
            for index in 0..shared.len() {
                assert_eq!(shared.load(index).unwrap(), 0);
            }
            shared.store(1, 41).unwrap();
            assert_eq!(shared.fetch_add(1, 1).unwrap(), 41);
            assert_eq!(shared.load(1).unwrap(), 42);
            assert_eq!(shared.load(2).unwrap(), 0);
            for index in [shared.len(), usize::MAX] {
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
        }

        #[test]
        fn invalid_mapping_sizes_and_region_plans_fail_without_mapping() {
            let minimum = minimum_bytes(&[]);
            for bytes in [0, size_of::<AtomicU64>() - 1, minimum - 1, usize::MAX] {
                assert_eq!(
                    SharedMemory::create(bytes).unwrap_err().kind(),
                    io::ErrorKind::InvalidInput
                );
                assert_eq!(
                    SharedMemory::validate_layout(bytes, &[])
                        .unwrap_err()
                        .kind(),
                    io::ErrorKind::InvalidInput
                );
            }
            for regions in [
                vec![spec("", 1)],
                vec![spec("zero", 0)],
                vec![spec("same", 1), spec("same", 2)],
                vec![spec("oversize", 4096)],
                vec![spec("overflow", usize::MAX)],
            ] {
                assert_eq!(
                    SharedMemory::validate_layout(4096, &regions)
                        .unwrap_err()
                        .kind(),
                    io::ErrorKind::InvalidInput
                );
                assert_eq!(
                    SharedMemory::create_with_regions(4096, &regions)
                        .unwrap_err()
                        .kind(),
                    io::ErrorKind::InvalidInput
                );
            }
            // Exercise checked arithmetic directly without attempting huge maps.
            assert_eq!(
                align_up(usize::MAX, align_of::<AtomicU64>())
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::InvalidInput
            );
            let mut cursor = usize::MAX - 1;
            assert!(reserve(&mut cursor, 8, 1).is_err());
            assert!(SharedMemory::validate_layout(minimum, &[]).is_ok());
        }

        #[test]
        fn region_lookup_preserves_unsorted_declaration_offsets() {
            let specs = [spec("z", 1), spec("a", 2), spec("m", 3)];
            let shared = SharedMemory::create_with_regions(4096, &specs).unwrap();
            assert_eq!(shared.region_specs(), specs);
            for spec in specs {
                shared
                    .try_region(&spec.name)
                    .unwrap()
                    .unwrap()
                    .with_bytes(|data| assert_eq!(data.len(), spec.bytes));
            }
        }

        #[test]
        fn regions_and_locks_are_disjoint_aligned_and_fit_exact_capacity() {
            // Odd lengths force padding between bytes, locks and atomic slots.
            let specs = [spec("first", 3), spec("second", 9)];
            let minimum = minimum_bytes(&specs);
            assert_eq!(SharedMemory::minimum_bytes(&specs).unwrap(), minimum);
            assert!(SharedMemory::minimum_bytes(&[spec("overflow", usize::MAX)]).is_err());
            assert!(SharedMemory::validate_layout(minimum - 1, &specs).is_err());
            let shared = SharedMemory::create_with_regions(minimum, &specs).unwrap();
            assert_eq!(shared.len(), 1);
            assert_eq!(shared.region_specs(), specs);
            assert_eq!(shared.inner.layout.accept, 0);
            let mut end = size_of::<SharedMutex>();
            for region in &shared.inner.layout.regions {
                assert!(!shared.poisoned(region.mutex).load(Ordering::Acquire));
                let raw = shared.mutex_storage(region.mutex) as usize;
                let poison = shared.poisoned(region.mutex) as *const AtomicBool as usize;
                #[cfg(target_os = "linux")]
                assert!(poison >= raw + size_of::<libc::pthread_mutex_t>());
                #[cfg(windows)]
                assert!(poison >= raw + size_of::<AtomicBool>());
                assert!(poison + size_of::<AtomicBool>() <= raw + size_of::<SharedMutex>());
                assert_eq!(region.mutex % align_of::<SharedMutex>(), 0);
                assert!(region.mutex >= end);
                assert!(region.data >= region.mutex + size_of::<SharedMutex>());
                end = region.data + region.bytes;
            }
            assert_eq!(shared.inner.layout.accept % align_of::<SharedMutex>(), 0);
            assert!(
                shared.inner.layout.regions[0].mutex
                    >= shared.inner.layout.accept + size_of::<SharedMutex>()
            );
            assert_eq!(shared.inner.layout.atomics % align_of::<AtomicU64>(), 0);
            assert!(shared.inner.layout.atomics >= end);
            assert_eq!(
                shared.inner.layout.atomics + size_of::<AtomicU64>(),
                minimum
            );
            let mut first = shared.try_region("first").unwrap().unwrap();
            let mut second = shared.try_region("second").unwrap().unwrap();
            let accept = shared.try_accept_lock().unwrap().unwrap();
            first.with_bytes(|bytes| {
                assert_eq!(bytes.len(), 3);
                assert_eq!(bytes, &[0; 3]);
                bytes.fill(0x55);
            });
            second.with_bytes(|bytes| {
                assert_eq!(bytes.len(), 9);
                assert_eq!(bytes, &[0; 9]);
                bytes.fill(0xaa);
            });
            shared.store(0, u64::MAX).unwrap();
            first.with_bytes(|bytes| assert_eq!(bytes, &[0x55; 3]));
            second.with_bytes(|bytes| assert_eq!(bytes, &[0xaa; 9]));
            assert!(shared.try_region("first").unwrap().is_none());
            assert!(shared.try_region("second").unwrap().is_none());
            assert!(shared.try_accept_lock().unwrap().is_none());
            assert!(!first.owner_died());
            first.make_consistent().unwrap(); // ordinary guards are a no-op
            drop((first, second, accept));
            assert!(shared.try_region("first").unwrap().is_some());
            assert!(shared.try_region("second").unwrap().is_some());
            assert!(shared.try_accept_lock().unwrap().is_some());
            assert_eq!(
                shared.try_region("absent").unwrap_err().kind(),
                io::ErrorKind::InvalidInput
            );
            assert_eq!(shared.counter(), u64::MAX);
        }

        #[test]
        fn region_specs_are_an_owned_private_snapshot() {
            let mut plan = vec![spec("original", 7)];
            let shared = SharedMemory::create_with_regions(512, &plan).unwrap();
            plan[0].name.clear();
            plan[0].bytes = 100;
            assert_eq!(shared.region_specs(), &[spec("original", 7)]);
            assert_eq!(
                shared
                    .try_region("original")
                    .unwrap()
                    .unwrap()
                    .with_bytes(|bytes| bytes.len()),
                7
            );
        }

        #[test]
        fn counter_and_slot_arithmetic_wrap_without_panicking() {
            let shared = SharedMemory::create(minimum_bytes(&[]) + size_of::<AtomicU64>()).unwrap();
            assert_eq!(shared.counter(), 0);
            assert_eq!(shared.increment_counter(), 1);
            shared.store(0, u64::MAX).unwrap();
            assert_eq!(shared.increment_counter(), 0);
            shared.store(1, u64::MAX).unwrap();
            assert_eq!(shared.fetch_add(1, 2).unwrap(), u64::MAX);
            assert_eq!(shared.load(1).unwrap(), 1);
        }

        #[test]
        fn shared_atomic_slots_are_safe_for_simultaneous_threads() {
            let shared = Arc::new(SharedMemory::create(512).unwrap());
            let threads: Vec<_> = (0..8)
                .map(|_| {
                    let shared = Arc::clone(&shared);
                    std::thread::spawn(move || {
                        for _ in 0..2000 {
                            shared.increment_counter();
                        }
                    })
                })
                .collect();
            for thread in threads {
                thread.join().unwrap();
            }
            assert_eq!(shared.counter(), 16000);
        }

        #[test]
        fn region_threads_serialize_bytes_without_blocking_other_regions() {
            let shared = Arc::new(
                SharedMemory::create_with_regions(512, &[spec("count", 8), spec("independent", 1)])
                    .unwrap(),
            );
            let mut independent = shared.try_region("independent").unwrap().unwrap();
            let threads: Vec<_> = (0..8)
                .map(|_| {
                    let shared = Arc::clone(&shared);
                    std::thread::spawn(move || {
                        for _ in 0..500 {
                            loop {
                                if let Some(mut guard) = shared.try_region("count").unwrap() {
                                    guard.with_bytes(|bytes| {
                                        let value =
                                            u64::from_ne_bytes(bytes[..].try_into().unwrap());
                                        bytes.copy_from_slice(&(value + 1).to_ne_bytes());
                                    });
                                    break;
                                }
                                std::thread::yield_now();
                            }
                        }
                    })
                })
                .collect();
            for thread in threads {
                thread.join().unwrap();
            }
            let mut guard = shared.try_region("count").unwrap().unwrap();
            assert_eq!(
                guard.with_bytes(|bytes| u64::from_ne_bytes(bytes[..].try_into().unwrap())),
                4000
            );
            independent.with_bytes(|bytes| assert_eq!(bytes, &[0]));
        }

        // These tests run inside cargo's multithreaded harness. Child branches
        // NEVER allocate, format, assert, unwind, reconfigure a lock, or run Rust
        // destructors. All state/pointers and pthread mutexes predate fork. Only
        // native atomic/raw byte access, existing pthread trylock/unlock, POSIX
        // descriptor/signal calls and _exit execute in the child.
        #[cfg(target_os = "linux")]
        fn wait_child(pid: libc::pid_t) -> i32 {
            let mut status = 0;
            loop {
                let result = unsafe { libc::waitpid(pid, &mut status, 0) };
                if result == pid {
                    return status;
                }
                let error = io::Error::last_os_error();
                if result == -1 && error.raw_os_error() == Some(libc::EINTR) {
                    continue;
                }
                panic!("waitpid failed: {error}");
            }
        }

        #[cfg(target_os = "linux")]
        #[test]
        fn forked_worker_generations_share_regions_and_atomics() {
            let shared = SharedMemory::create_with_regions(512, &[spec("generation", 1)]).unwrap();
            let mutex = shared.mutex(shared.inner.layout.regions[0].mutex);
            let data = unsafe {
                shared
                    .inner
                    .mapping
                    .as_ptr()
                    .add(shared.inner.layout.regions[0].data)
            };
            let counter = shared.atomics();
            for expected in 1..=2 {
                // No guard is held in parent or another thread at this fork.
                let pid = unsafe { libc::fork() };
                assert!(pid >= 0, "fork: {}", io::Error::last_os_error());
                if pid == 0 {
                    unsafe {
                        if libc::pthread_mutex_trylock(mutex) != 0 {
                            libc::_exit(70);
                        }
                        data.write(data.read().wrapping_add(1));
                        (*counter).fetch_add(1, Ordering::SeqCst);
                        if libc::pthread_mutex_unlock(mutex) != 0 {
                            libc::_exit(71);
                        }
                        libc::_exit(0);
                    }
                }
                let status = wait_child(pid);
                assert!(libc::WIFEXITED(status));
                assert_eq!(libc::WEXITSTATUS(status), 0);
                assert_eq!(shared.counter(), expected);
                assert_eq!(
                    shared
                        .try_region("generation")
                        .unwrap()
                        .unwrap()
                        .with_bytes(|bytes| bytes[0]),
                    expected as u8
                );
                assert_eq!(shared.region_specs(), &[spec("generation", 1)]);
            }
        }

        #[cfg(target_os = "linux")]
        fn kill_child_holding(shared: &SharedMemory, offset: usize, data: *mut u8) {
            let mutex = shared.mutex(offset);
            let mut pipe = [-1; 2];
            assert_eq!(
                unsafe { libc::pipe2(pipe.as_mut_ptr(), libc::O_CLOEXEC) },
                0
            );
            let pid = unsafe { libc::fork() };
            if pid < 0 {
                unsafe {
                    libc::close(pipe[0]);
                    libc::close(pipe[1]);
                }
                panic!("fork: {}", io::Error::last_os_error());
            }
            if pid == 0 {
                unsafe {
                    libc::close(pipe[0]);
                    if libc::pthread_mutex_trylock(mutex) != 0 {
                        libc::_exit(70);
                    }
                    if !data.is_null() {
                        data.write(0xa5);
                    }
                    let ready = 1u8;
                    if libc::write(pipe[1], (&ready as *const u8).cast(), 1) != 1 {
                        libc::_exit(71);
                    }
                    loop {
                        libc::pause();
                    }
                }
            }
            unsafe {
                libc::close(pipe[1]);
            }
            // A bounded handshake avoids both readiness races and hanging the
            // suite if child setup fails. Always kill/reap before any assertion.
            let mut descriptor = libc::pollfd {
                fd: pipe[0],
                events: libc::POLLIN,
                revents: 0,
            };
            let ready = unsafe { libc::poll(&mut descriptor, 1, 10000) };
            let mut byte = 0u8;
            let read = if ready > 0 {
                unsafe { libc::read(pipe[0], (&mut byte as *mut u8).cast(), 1) }
            } else {
                -1
            };
            let busy = matches!(shared.try_mutex(offset), Ok(None));
            let killed = unsafe { libc::kill(pid, libc::SIGKILL) };
            unsafe {
                libc::close(pipe[0]);
            }
            let status = wait_child(pid);
            assert_eq!(read, 1, "child did not acquire its mutex");
            assert_eq!(byte, 1);
            assert!(busy, "other process must not acquire a live owner's lock");
            assert_eq!(killed, 0);
            assert!(libc::WIFSIGNALED(status));
            assert_eq!(libc::WTERMSIG(status), libc::SIGKILL);
        }

        #[test]
        fn normal_guards_release_private_mapping_owners_after_unlock() {
            let shared = SharedMemory::create_with_regions(512, &[spec("state", 1)]).unwrap();
            let mapping = Arc::downgrade(&shared.inner);
            let accept = shared.try_accept_lock().unwrap().unwrap();
            let region = shared.try_region("state").unwrap().unwrap();
            assert_eq!(mapping.strong_count(), 3);
            drop(accept);
            assert_eq!(mapping.strong_count(), 2);
            assert!(shared.try_accept_lock().unwrap().is_some());
            drop(region);
            assert_eq!(mapping.strong_count(), 1);
            assert!(shared.try_region("state").unwrap().is_some());
            drop(shared);
            assert!(mapping.upgrade().is_none());
        }

        #[cfg(any(windows, target_pointer_width = "64"))]
        #[test]
        fn region_hint_is_private_while_locked_and_invalidated_before_mutation() {
            let shared = SharedMemory::create_with_regions(512, &[spec("state", 1)]).unwrap();
            assert_eq!(shared.region_hint("absent"), None);
            assert_eq!(shared.region_hint("state"), None);
            let mut guard = shared.try_region("state").unwrap().unwrap();
            guard.set_hint(u32::MAX);
            assert_eq!(shared.region_hint("state"), None);
            drop(guard);
            assert_eq!(shared.region_hint("state"), Some(u32::MAX));
            let guard = shared.try_region("state").unwrap().unwrap();
            assert_eq!(shared.region_hint("state"), None);
            drop(guard);
            assert_eq!(shared.region_hint("state"), Some(u32::MAX));
            let mut guard = shared.try_region("state").unwrap().unwrap();
            guard.set_hint(17);
            guard.with_bytes(|bytes| bytes[0] = 1);
            drop(guard);
            assert_eq!(shared.region_hint("state"), None);
            let result = std::panic::catch_unwind(|| {
                let mut guard = shared.try_region("state").unwrap().unwrap();
                guard.set_hint(23);
                panic!("interrupted update");
            });
            assert!(result.is_err());
            assert_eq!(shared.region_hint("state"), None);
        }

        #[cfg(any(windows, target_pointer_width = "64"))]
        #[test]
        fn abandoned_region_cannot_publish_an_unrepaired_hint() {
            let shared = SharedMemory::create_with_regions(512, &[spec("state", 1)]).unwrap();
            for repair in [true, false] {
                shared.try_region("state").unwrap().unwrap().set_hint(1);
                std::thread::scope(|scope| {
                    // Wait for native thread exit and robust mutex cleanup,
                    // not just completion of the scoped closure.
                    scope
                        .spawn(|| {
                            let mut guard = shared.try_region("state").unwrap().unwrap();
                            guard.set_hint(2);
                            std::mem::forget(guard);
                        })
                        .join()
                        .unwrap();
                });
                assert_eq!(shared.region_hint("state"), None);
                let mut guard = shared.try_region("state").unwrap().unwrap();
                assert!(guard.owner_died());
                guard.with_bytes(|bytes| bytes.fill(0));
                if repair {
                    guard.make_consistent().unwrap();
                }
                guard.set_hint(3);
                drop(guard);
                assert_eq!(shared.region_hint("state"), repair.then_some(3));
            }
        }

        fn forgotten_guard_retains_mapping(forget_accept: bool) {
            let shared = SharedMemory::create_with_regions(512, &[spec("state", 1)]).unwrap();
            let mapping = Arc::downgrade(&shared.inner);
            if forget_accept {
                std::mem::forget(shared.try_accept_lock().unwrap().unwrap());
            } else {
                let mut guard = shared.try_region("state").unwrap().unwrap();
                guard.with_bytes(|bytes| bytes[0] = 7);
                std::mem::forget(guard);
            }
            assert_eq!(mapping.strong_count(), 2);
            drop(shared);
            // The leaked guard is still linked into this thread's native robust
            // list. Its private Arc must keep that mutex mapped after owner Drop.
            assert_eq!(mapping.strong_count(), 1);
            assert!(mapping.upgrade().is_some());
            // Manipulate the same native robust list using other live mutexes;
            // the forgotten mapping must remain valid throughout and at exit.
            let other = SharedMemory::create_with_regions(512, &[spec("other", 1)]).unwrap();
            let accept = other.try_accept_lock().unwrap().unwrap();
            let mut region = other.try_region("other").unwrap().unwrap();
            region.with_bytes(|bytes| bytes[0] = 9);
            drop((region, accept));
            drop(other);
            assert_eq!(mapping.strong_count(), 1);
            // Intentionally leak one mapping/Arc for safety, never munmap a
            // pthread robust-list entry merely because its Rust guard was lost.
        }

        #[test]
        fn forgotten_accept_guard_keeps_mapping_alive_after_owner_drop() {
            forgotten_guard_retains_mapping(true);
        }

        #[test]
        fn forgotten_region_guard_keeps_mapping_alive_after_owner_drop() {
            forgotten_guard_retains_mapping(false);
        }

        #[test]
        fn leaked_region_guard_recovers_after_its_owner_thread_exits() {
            let shared =
                Arc::new(SharedMemory::create_with_regions(512, &[spec("state", 1)]).unwrap());
            let worker_shared = Arc::clone(&shared);
            std::thread::spawn(move || {
                let mut guard = worker_shared.try_region("state").unwrap().unwrap();
                guard.with_bytes(|bytes| bytes[0] = 42);
                // Safe Rust may forget/leak a guard. Thread death must recover
                // it, but HRTB access guarantees no live reference escaped.
                std::mem::forget(guard);
            })
            .join()
            .unwrap();
            let mut guard = shared.try_region("state").unwrap().unwrap();
            assert!(guard.owner_died());
            guard.with_bytes(|bytes| {
                assert_eq!(bytes[0], 42);
                bytes.fill(0);
            });
            guard.make_consistent().unwrap();
            drop(guard);
            assert!(!shared.try_region("state").unwrap().unwrap().owner_died());
        }

        #[cfg(target_os = "linux")]
        #[test]
        fn sigkilled_accept_owner_is_automatically_recovered() {
            let shared = SharedMemory::create(512).unwrap();
            kill_child_holding(&shared, shared.inner.layout.accept, std::ptr::null_mut());
            let guard = shared.try_accept_lock().unwrap().unwrap();
            assert!(shared.try_accept_lock().unwrap().is_none());
            drop(guard);
            // An unrepaired robust unlock would make this ENOTRECOVERABLE.
            assert!(shared.try_accept_lock().unwrap().is_some());
        }

        #[cfg(target_os = "linux")]
        #[test]
        fn sigkilled_region_owner_requires_explicit_business_repair() {
            let shared = SharedMemory::create_with_regions(512, &[spec("state", 4)]).unwrap();
            let region = &shared.inner.layout.regions[0];
            let data = unsafe { shared.inner.mapping.as_ptr().add(region.data) };
            kill_child_holding(&shared, region.mutex, data);
            let mut guard = shared.try_region("state").unwrap().unwrap();
            assert!(guard.owner_died());
            guard.with_bytes(|bytes| {
                assert_eq!(bytes[0], 0xa5); // no implicit application-data recovery
                bytes.fill(0);
            });
            guard.make_consistent().unwrap();
            guard.make_consistent().unwrap(); // idempotent after recovery
            assert!(guard.owner_died());
            drop(guard);
            let mut guard = shared.try_region("state").unwrap().unwrap();
            assert!(!guard.owner_died());
            guard.with_bytes(|bytes| assert_eq!(bytes, &[0; 4]));
        }

        #[cfg(target_os = "linux")]
        #[test]
        fn unrepaired_owner_dead_drop_poisons_only_that_region() {
            let shared =
                SharedMemory::create_with_regions(512, &[spec("bad", 1), spec("good", 1)]).unwrap();
            let region = &shared.inner.layout.regions[0];
            let data = unsafe { shared.inner.mapping.as_ptr().add(region.data) };
            kill_child_holding(&shared, region.mutex, data);
            let guard = shared.try_region("bad").unwrap().unwrap();
            assert!(guard.owner_died());
            drop(guard); // deliberately omit make_consistent
            assert!(shared.poisoned(region.mutex).load(Ordering::Acquire));
            assert!(
                !shared
                    .poisoned(shared.inner.layout.regions[1].mutex)
                    .load(Ordering::Acquire)
            );
            // Every attempt must remain an error, not become busy after one
            // ENOTRECOVERABLE result (glibc trylock regression BZ #27458).
            for _ in 0..4 {
                assert_eq!(
                    shared.try_region("bad").unwrap_err().raw_os_error(),
                    Some(libc::ENOTRECOVERABLE)
                );
            }
            std::thread::scope(|scope| {
                scope
                    .spawn(|| {
                        for _ in 0..4 {
                            assert_eq!(
                                shared.try_region("bad").unwrap_err().raw_os_error(),
                                Some(libc::ENOTRECOVERABLE)
                            );
                        }
                    })
                    .join()
                    .unwrap();
            });
            shared
                .try_region("good")
                .unwrap()
                .unwrap()
                .with_bytes(|bytes| bytes[0] = 7);
            assert_eq!(
                shared
                    .try_region("good")
                    .unwrap()
                    .unwrap()
                    .with_bytes(|bytes| bytes[0]),
                7
            );
            assert!(shared.try_accept_lock().unwrap().is_some());
            assert_eq!(shared.increment_counter(), 1);
        }
    }
}

#[cfg(not(all(any(target_os = "linux", windows), target_has_atomic = "64")))]
mod shared {
    use super::{Region, RegionHeader, RegionSpec, ZoneSpec};
    use std::io;
    use std::marker::PhantomData;
    use std::rc::Rc;
    use std::sync::{Arc, atomic::AtomicU64};

    /// All fallible APIs return Unsupported here.
    #[derive(Debug)]
    pub struct SharedMemory {
        _private: (),
    }
    /// Unsupported guard; cannot be constructed through this public API.
    #[derive(Debug)]
    pub struct AcceptGuard<'a> {
        _private: PhantomData<(&'a SharedMemory, Rc<()>)>,
    }
    /// Unsupported guard; cannot be constructed through this public API.
    #[derive(Debug)]
    pub struct RegionGuard<'a> {
        _private: PhantomData<(&'a SharedMemory, Rc<()>)>,
    }

    fn unsupported() -> io::Error {
        io::Error::new(
            io::ErrorKind::Unsupported,
            "shared memory requires Linux or Windows and native 64-bit atomics",
        )
    }
    impl Region {
        pub fn try_lock_immediate(&self, _shard: usize) -> io::Result<Option<RegionGuard<'_>>> {
            Err(unsupported())
        }
        pub fn try_lock(&self, _shard: usize) -> io::Result<Option<RegionGuard<'_>>> {
            Err(unsupported())
        }
        pub fn owner_pid(&self, _shard: usize) -> io::Result<Option<u32>> {
            Err(unsupported())
        }
        pub fn header(&self) -> io::Result<RegionHeader> {
            Err(unsupported())
        }
        pub fn atomic(&self, _shard: usize, _offset: usize) -> io::Result<&AtomicU64> {
            Err(unsupported())
        }
        #[cfg(test)]
        pub(crate) fn atomic_words(&self, _shard: usize) -> io::Result<&[AtomicU64]> {
            Err(unsupported())
        }
    }
    impl SharedMemory {
        pub fn accept_owner_pid(&self) -> Option<u32> {
            None
        }
        pub fn quarantined(&self) -> Vec<(&str, usize)> {
            vec![]
        }
        pub(super) fn lock_shard<const PACE: bool>(
            &self,
            _index: usize,
            _shard: usize,
        ) -> io::Result<Option<RegionGuard<'_>>> {
            Err(unsupported())
        }
        pub fn region(self: &Arc<Self>, _name: &str) -> io::Result<Region> {
            Err(unsupported())
        }
        pub fn zones(&self) -> &[ZoneSpec] {
            &[]
        }
        pub fn check_zones(&self, _zones: &[ZoneSpec]) -> io::Result<()> {
            Err(unsupported())
        }
        pub fn generation_id(&self, generation: u64) -> u64 {
            generation
        }
        pub fn create_with_zones(_bytes: usize, _zones: &[ZoneSpec]) -> io::Result<Self> {
            Err(unsupported())
        }
        pub fn validate_zones(_bytes: usize, _zones: &[ZoneSpec]) -> io::Result<()> {
            Err(unsupported())
        }
        pub fn minimum_zone_bytes(_zones: &[ZoneSpec]) -> io::Result<usize> {
            Err(unsupported())
        }
    }
    impl SharedMemory {
        pub fn create(_bytes: usize) -> io::Result<Self> {
            Err(unsupported())
        }
        pub fn create_with_regions(_bytes: usize, _regions: &[RegionSpec]) -> io::Result<Self> {
            Err(unsupported())
        }
        pub fn validate_layout(_bytes: usize, _regions: &[RegionSpec]) -> io::Result<()> {
            Err(unsupported())
        }
        pub fn minimum_bytes(_regions: &[RegionSpec]) -> io::Result<usize> {
            Err(unsupported())
        }
        pub fn region_specs(&self) -> &[RegionSpec] {
            &[]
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
        pub fn try_accept_lock(&self) -> io::Result<Option<AcceptGuard<'_>>> {
            Err(unsupported())
        }
        pub fn try_region(&self, _name: &str) -> io::Result<Option<RegionGuard<'_>>> {
            Err(unsupported())
        }
        pub fn increment_counter(&self) -> u64 {
            unreachable!("SharedMemory construction is unsupported on this platform")
        }
        pub fn counter(&self) -> u64 {
            unreachable!("SharedMemory construction is unsupported on this platform")
        }
    }
    impl RegionGuard<'_> {
        pub fn begin_update(&mut self) -> bool {
            false
        }
        pub fn commit_update(&mut self) {}
        pub fn quarantine(&mut self) {}
        pub(crate) fn dirty(&self) -> bool {
            false
        }
        pub fn owner_died(&self) -> bool {
            false
        }
        pub fn make_consistent(&mut self) -> io::Result<()> {
            Err(unsupported())
        }
        /// Same lifetime-confined byte API as Linux; construction is unsupported.
        ///
        /// ```compile_fail
        /// use aeg_maia::memory::RegionGuard;
        /// fn escape<'g>(guard: &'g mut RegionGuard<'_>) -> &'g mut [u8] {
        ///     guard.with_bytes(|bytes| bytes)
        /// }
        /// ```
        ///
        /// ```compile_fail
        /// use aeg_maia::memory::RegionGuard;
        /// fn escape_shared<'g>(guard: &'g mut RegionGuard<'_>) -> &'g [u8] {
        ///     guard.with_bytes(|bytes| &*bytes)
        /// }
        /// ```
        pub fn with_bytes<R>(&mut self, _operation: impl for<'a> FnOnce(&'a mut [u8]) -> R) -> R {
            unreachable!("RegionGuard construction is unsupported on this platform")
        }
    }
}

pub use shared::{AcceptGuard, RegionGuard, SharedMemory};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sparse_connection_tables_shrink_only_after_sustained_low_usage() {
        let mut policy = ConnectionTableReclaim::default();
        let mut table: std::collections::HashMap<_, _> = (0..1024).map(|n| (n, n * 2)).collect();
        let capacity = table.capacity();
        let start = Instant::now();
        let after = |seconds| start + Duration::from_secs(seconds);
        let no_clock = || panic!("hot tables must not read the clock");
        assert_eq!(policy.target_at(table.len(), capacity, no_clock), None);
        assert_eq!(policy.target_at(0, 32, no_clock), None);
        table.retain(|&id, _| id < 32);
        assert_eq!(policy.target_at(32, capacity, || start), None);
        assert_eq!(policy.target_at(32, capacity, || after(1)), None);
        // A brief return to normal load restarts the delay.
        assert_eq!(policy.target_at(capacity / 4 + 1, capacity, no_clock), None);
        assert_eq!(policy.target_at(32, capacity, || after(3)), None);
        let target = policy.target_at(32, capacity, || after(5)).unwrap();
        assert_eq!(target, 64);
        table.shrink_to(target);
        assert!(table.capacity() < capacity);
        assert!((0..32).all(|id| table.get(&id) == Some(&(2 * id))));
        table.clear();
        let sparse_capacity = table.capacity();
        assert_eq!(policy.target_at(0, sparse_capacity, || after(6)), None);
        table.shrink_to(policy.target_at(0, sparse_capacity, || after(8)).unwrap());
        assert_eq!(table.capacity(), 0);
    }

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

    #[cfg(not(all(any(target_os = "linux", windows), target_has_atomic = "64")))]
    #[test]
    fn shared_memory_is_explicitly_unsupported_on_other_platforms() {
        let error = SharedMemory::create(64).unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::Unsupported);
        let plan = [RegionSpec {
            name: "state".into(),
            bytes: 8,
        }];
        assert_eq!(
            SharedMemory::create_with_regions(512, &plan)
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::Unsupported
        );
        assert_eq!(
            SharedMemory::validate_layout(512, &plan)
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::Unsupported
        );
        assert_eq!(
            SharedMemory::minimum_bytes(&plan).unwrap_err().kind(),
            std::io::ErrorKind::Unsupported
        );
    }

    #[test]
    fn shared_owner_is_send_sync_but_guards_are_thread_bound() {
        fn send_sync<T: Send + Sync>() {}
        send_sync::<SharedMemory>();
        // If a guard ever acquires Send/Sync, inference becomes ambiguous and
        // this test fails to compile. No external static-assertions dependency.
        trait AmbiguousIfSend<A> {
            fn marker() {}
        }
        struct IsSend;
        impl<T: ?Sized> AmbiguousIfSend<()> for T {}
        impl<T: ?Sized + Send> AmbiguousIfSend<IsSend> for T {}
        let _ = <AcceptGuard<'static> as AmbiguousIfSend<_>>::marker;
        let _ = <RegionGuard<'static> as AmbiguousIfSend<_>>::marker;
        trait AmbiguousIfSync<A> {
            fn marker() {}
        }
        struct IsSync;
        impl<T: ?Sized> AmbiguousIfSync<()> for T {}
        impl<T: ?Sized + Sync> AmbiguousIfSync<IsSync> for T {}
        let _ = <AcceptGuard<'static> as AmbiguousIfSync<_>>::marker;
        let _ = <RegionGuard<'static> as AmbiguousIfSync<_>>::marker;
    }
}
