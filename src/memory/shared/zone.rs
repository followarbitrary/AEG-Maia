//! Native layout access. Offsets always come from the immutable private plan,
//! never from mapped bytes, even when verifying a damaged header.
use super::super::{Region, RegionHeader};
use super::*;
use ring::rand::{SecureRandom, SystemRandom};
use std::sync::atomic::AtomicU32;

const FORMAT: u64 = u64::from_le_bytes(*b"MAIAZN01");
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Description {
    format: u64,
    name: u64,
    version: u64,
    bytes: u64,
    root: u64,
    stride: u64,
    shards: u64,
    compatibility: u64,
    parameter: u64,
    kind: u64,
    seed: u64,
}
#[repr(C)]
pub(super) struct Header {
    ready: AtomicU64,
    description: Description,
}

#[repr(C)]
#[derive(Debug)]
pub(super) struct Status {
    pid: AtomicU32,
    dirty: AtomicU32,
}

fn random_word() -> io::Result<u64> {
    let mut bytes = [0; 8];
    SystemRandom::new()
        .fill(&mut bytes)
        .map_err(|_| io::Error::other("shared seed unavailable"))?;
    Ok(u64::from_ne_bytes(bytes))
}

impl RegionLayout {
    pub(super) fn offsets(&self) -> impl Iterator<Item = usize> + '_ {
        (0..self.shards).map(|i| self.mutex + i * self.stride)
    }
    fn description(&self, spec: &ZoneSpec, seed: u64) -> Description {
        // Bind the seed to the qualified name. A fresh attachment must not
        // silently diverge from an existing worker that cached the old seed.
        let mut hash = ring::digest::Context::new(&ring::digest::SHA256);
        hash.update(&seed.to_le_bytes());
        hash.update(&spec.key_schema.to_le_bytes());
        hash.update(&(spec.owner_len as u64).to_le_bytes());
        hash.update(spec.name.as_bytes());
        let digest = hash.finish();
        Description {
            format: FORMAT,
            name: u64::from_le_bytes(digest.as_ref()[..8].try_into().unwrap()),
            version: spec.version as u64,
            bytes: spec.bytes as u64,
            root: (self.data - self.header) as u64,
            stride: self.stride as u64,
            shards: self.shards as u64,
            compatibility: spec.compatibility,
            parameter: spec.parameter,
            kind: match spec.kind {
                LayoutKind::Raw => 0,
                LayoutKind::Atomic => 1,
                LayoutKind::Slab { root_bytes } => 2 + root_bytes as u64,
            },
            seed,
        }
    }
}

impl SharedMemory {
    pub fn zones(&self) -> &[ZoneSpec] {
        self.declared
            .get()
            .map_or(&self.inner.zones, |view| &view.zones)
    }

    pub(in crate::memory) fn region_spec(
        &self,
        physical: usize,
        logical: Option<usize>,
    ) -> &ZoneSpec {
        match logical {
            Some(i) => &self.zones()[i],
            None => &self.inner.zones[physical],
        }
    }

    pub(crate) fn bind_declarations(
        &self,
        zones: Vec<ZoneSpec>,
        aliases: &[(usize, String)],
    ) -> io::Result<()> {
        let mut by_name = Vec::with_capacity(zones.len());
        for (i, zone) in zones.iter().enumerate() {
            let mut expected = zone.clone();
            if let Some((_, name)) = aliases.iter().find(|(index, _)| *index == i) {
                expected.name.clone_from(name);
                expected.owner_len = 0;
            }
            let index = self.physical_index(&expected.name)?;
            // An alias can rename a payload, never change its type or size.
            if self.inner.zones[index] != expected {
                return Err(invalid("incompatible shared region binding"));
            }
            by_name.push((i, index));
        }
        by_name.sort_unstable_by_key(|&(i, _)| &zones[i].name);
        let specs = zones.iter().map(ZoneSpec::legacy).collect();
        self.declared
            .set(super::Declarations {
                zones,
                specs,
                by_name,
            })
            .map_err(|_| invalid("shared region declarations already bound"))
    }

    pub fn minimum_zone_bytes(zones: &[ZoneSpec]) -> io::Result<usize> {
        Ok(Layout::zones(isize::MAX as usize, zones)?.atomics + size_of::<AtomicU64>())
    }
    pub fn validate_zones(bytes: usize, zones: &[ZoneSpec]) -> io::Result<()> {
        Layout::zones(bytes, zones).map(drop)
    }

    fn header_ptr(&self, layout: &RegionLayout) -> *mut Header {
        // SAFETY: Layout reserves an aligned header outside all writable payloads.
        unsafe { self.inner.mapping.as_ptr().add(layout.header).cast() }
    }
    pub(super) fn publish(&self) -> io::Result<()> {
        let _ = diagnostic_pid();
        for (layout, spec) in self.inner.layout.regions.iter().zip(&self.inner.zones) {
            if let LayoutKind::Slab { root_bytes } = spec.kind {
                for shard in 0..spec.shards {
                    // SAFETY: only during exclusive creation, before publishing
                    // ready. Layout checked each disjoint shard payload in full.
                    let bytes = unsafe {
                        std::slice::from_raw_parts_mut(
                            self.inner
                                .mapping
                                .as_ptr()
                                .add(layout.data + shard * layout.stride),
                            layout.bytes,
                        )
                    };
                    super::super::slab::initialize(bytes, root_bytes, random_word()?)
                        .map_err(io::Error::other)?;
                    #[cfg(all(feature = "runtime-tests", target_os = "linux"))]
                    if super::super::FAULT.get() == "initialize" {
                        return Err(io::Error::other("test initialization failure"));
                    }
                }
            }
            let header = self.header_ptr(layout);
            let description = layout.description(spec, random_word()?);
            // SAFETY: only the creator writes the immutable description before
            // publishing. Both native mappings start zero-filled. Attachers
            // read only ready until the release/acquire pair completes.
            unsafe {
                std::ptr::addr_of_mut!((*header).description).write(description);
            }
        }
        // All fallible work for the entire mapping has succeeded.
        for layout in &self.inner.layout.regions {
            // SAFETY: initialized, disjoint atomic, written only by the creator.
            unsafe {
                (*self.header_ptr(layout)).ready.store(1, Ordering::Release);
            }
        }
        Ok(())
    }
    fn inspect(&self, index: usize) -> io::Result<RegionHeader> {
        let layout = &self.inner.layout.regions[index];
        let spec = &self.inner.zones[index];
        let header = self.header_ptr(layout);
        // SAFETY: ready is initialized to zero by the OS before any access.
        if unsafe { (*header).ready.load(Ordering::Acquire) } != 1 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "shared zone is not ready",
            ));
        }
        // SAFETY: after Acquire, description is initialized and immutable.
        let desc = unsafe { std::ptr::addr_of!((*header).description).read() };
        if desc != layout.description(spec, desc.seed) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid shared zone header",
            ));
        }
        Ok(RegionHeader {
            format: desc.format,
            version: spec.version,
            bytes: spec.bytes,
            root_offset: layout.data - layout.header,
            stride: layout.stride,
            ready: true,
            key_schema: spec.key_schema,
            shards: spec.shards,
            compatibility: spec.compatibility,
            parameter: spec.parameter,
            seed: desc.seed,
        })
    }
    pub fn check_zones(&self, zones: &[ZoneSpec]) -> io::Result<()> {
        if zones != self.zones() {
            return Err(invalid(
                "shared region layout is immutable until master restart",
            ));
        }
        for i in 0..self.inner.zones.len() {
            self.inspect(i)?;
        }
        Ok(())
    }
    pub fn region(self: &Arc<Self>, name: &str) -> io::Result<Region> {
        let (declaration, index) = self.lookup_region(name)?;
        self.attach_region(declaration, index)
    }

    pub(crate) fn supervisor_region(self: &Arc<Self>, name: &str) -> io::Result<Region> {
        self.attach_region(None, self.physical_index(name)?)
    }

    fn attach_region(
        self: &Arc<Self>,
        declaration: Option<usize>,
        index: usize,
    ) -> io::Result<Region> {
        let seed = self.inspect(index)?.seed;
        Ok(Region {
            memory: self.clone(),
            declaration,
            index,
            seed,
        })
    }
    fn status(&self, layout: &RegionLayout, shard: usize) -> &Status {
        // SAFETY: each checked shard has a separate aligned status immediately
        // before its data. Only atomic fields are ever accessed here.
        unsafe {
            &*self
                .inner
                .mapping
                .as_ptr()
                .add(layout.data + shard * layout.stride - size_of::<Status>())
                .cast()
        }
    }
    #[inline(always)]
    pub(in crate::memory) fn lock_shard<const PACE: bool>(
        &self,
        index: usize,
        shard: usize,
    ) -> io::Result<Option<RegionGuard<'_>>> {
        let region = &self.inner.layout.regions[index];
        if shard >= region.shards || self.inner.zones[index].kind == LayoutKind::Atomic {
            return Err(invalid("invalid shard or atomic payload"));
        }
        let shift = shard * region.stride;
        let offset = region.mutex + shift;
        // Space competing probes slightly while another owner is active.
        // A stale PID (including after SIGKILL) only costs two CPU hints.
        // Never poll it or skip the single native robust trylock below.
        #[cfg(target_os = "linux")]
        if PACE && self.status(region, shard).pid.load(Ordering::Relaxed) != 0 {
            std::hint::spin_loop();
            std::hint::spin_loop();
        }
        let Some(lock) = self.try_mutex(offset)? else {
            return Ok(None);
        };

        let status = self.status(region, shard);
        // Advisory only. Mutual exclusion and ordering of these two PID
        // stores across successive owners come from the native lock. Readers
        // cannot use the PID to publish data, detect death or grant access.
        status.pid.store(diagnostic_pid(), Ordering::Relaxed);
        #[cfg(any(windows, target_pointer_width = "64"))]
        let hint = self.hint(offset);
        #[cfg(any(windows, target_pointer_width = "64"))]
        let pending_hint = {
            // Only the mutex owner can publish hints. If none was published
            // there is nothing to invalidate. Avoid an atomic RMW on every
            // acquisition of a shard that never uses hints (e.g. Slab).
            let old = if hint.load(Ordering::Relaxed) == 0 {
                0
            } else {
                hint.swap(0, Ordering::AcqRel)
            };
            if lock.owner_died { 0 } else { old }
        };
        Ok(Some(RegionGuard {
            _status: Owner(status),
            terminal: self.poisoned(offset),
            lock,
            #[cfg(any(windows, target_pointer_width = "64"))]
            hint,
            #[cfg(any(windows, target_pointer_width = "64"))]
            pending_hint,
            // SAFETY: the private plan proves the entire interval is disjoint
            // and covered by this shard's exclusive, thread-bound lock.
            data: unsafe { self.inner.mapping.as_ptr().add(region.data + shift) },
            bytes: region.bytes,
        }))
    }
}

// Field order in RegionGuard clears this diagnostic before native unlock.
#[derive(Debug)]
pub(super) struct Owner<'a>(pub(super) &'a Status);
impl Drop for Owner<'_> {
    #[inline]
    fn drop(&mut self) {
        self.0.pid.store(0, Ordering::Relaxed);
    }
}
impl Region {
    pub fn header(&self) -> io::Result<RegionHeader> {
        self.memory.inspect(self.index)
    }
    /// Advisory. May be stale after a crash. Never grants ownership.
    pub fn owner_pid(&self, shard: usize) -> io::Result<Option<u32>> {
        let layout = &self.memory.inner.layout.regions[self.index];
        if shard >= layout.shards {
            return Err(invalid("invalid shard"));
        }
        let pid = self
            .memory
            .status(layout, shard)
            .pid
            .load(Ordering::Relaxed);
        Ok((pid != 0).then_some(pid))
    }
    /// One nonblocking probe. On Linux a contended shard gets two CPU
    /// pause hints before the probe, even when the old owner has died.
    #[inline]
    pub fn try_lock(&self, shard: usize) -> io::Result<Option<RegionGuard<'_>>> {
        self.probe::<true>(shard)
    }
    /// Same ownership and recovery contract as [Self::try_lock], without
    /// pause hints. Use when the caller already spaces its own probes.
    // Keep the native probe out of bounded retry loops. Inlining the
    // robust path here prevents loop unrolling on Linux ARM64.
    #[cfg_attr(target_os = "linux", inline(never))]
    pub fn try_lock_immediate(&self, shard: usize) -> io::Result<Option<RegionGuard<'_>>> {
        self.probe::<false>(shard)
    }
    #[inline(always)]
    fn probe<const PACE: bool>(&self, shard: usize) -> io::Result<Option<RegionGuard<'_>>> {
        if self.spec().kind != LayoutKind::Raw {
            return Err(invalid("not a raw region"));
        }
        self.memory.lock_shard::<PACE>(self.index, shard)
    }
    /// Only atomics can ever borrow this interval. The region retains the map.
    pub fn atomic(&self, shard: usize, offset: usize) -> io::Result<&AtomicU64> {
        if offset % size_of::<AtomicU64>() != 0 {
            return Err(invalid("invalid shared atomic offset"));
        }
        self.atomic_words(shard)?
            .get(offset / size_of::<AtomicU64>())
            .ok_or_else(|| invalid("invalid shared atomic offset"))
    }

    /// Borrow exactly one atomic payload. The caller supplies publication
    /// ordering for compound values. No header or neighbouring shard is exposed.
    #[inline]
    pub(crate) fn atomic_words(&self, shard: usize) -> io::Result<&[AtomicU64]> {
        let layout = &self.memory.inner.layout.regions[self.index];
        if self.spec().kind != LayoutKind::Atomic || shard >= layout.shards {
            return Err(invalid("invalid shared atomic offset"));
        }
        // SAFETY: Layout::zones reserves each aligned shard inside this
        // mapping, with a nonzero whole number of u64 words. Offsets and
        // capacity come only from that private layout. Atomic zones never
        // permit mutable byte access. The Region keeps the mapping alive.
        Ok(unsafe {
            std::slice::from_raw_parts(
                self.memory
                    .inner
                    .mapping
                    .as_ptr()
                    .add(layout.data + shard * layout.stride)
                    .cast(),
                layout.bytes / size_of::<AtomicU64>(),
            )
        })
    }
}

#[cfg(test)]
#[test]
fn atomic_words_are_limited_to_the_selected_shard() {
    let zones = [
        ZoneSpec::atomic("words", 24).sharded(2),
        ZoneSpec::raw("raw", 24),
    ];
    let bytes = SharedMemory::minimum_zone_bytes(&zones).unwrap();
    let shared = Arc::new(SharedMemory::create_with_zones(bytes, &zones).unwrap());
    let region = shared.region("words").unwrap();
    assert!(shared.region("raw").unwrap().atomic_words(0).is_err());
    drop(shared);
    let words = region.atomic_words(1).unwrap();
    assert_eq!(words.len(), 3);
    words[2].store(42, Ordering::Release);
    assert_eq!(region.atomic(1, 16).unwrap().load(Ordering::Acquire), 42);
    assert_eq!(
        region.atomic_words(0).unwrap()[2].load(Ordering::Relaxed),
        0
    );
    assert!(region.atomic(1, 17).is_err());
    assert!(region.atomic(1, 24).is_err());
    assert!(region.atomic_words(2).is_err());
}

impl RegionGuard<'_> {
    pub(crate) fn dirty(&self) -> bool {
        self._status.0.dirty.load(Ordering::Acquire) != 0
    }
    /// Mark a transaction in progress. True means a prior write was interrupted.
    #[inline]
    pub fn begin_update(&mut self) -> bool {
        self._status.0.dirty.swap(1, Ordering::AcqRel) != 0
    }
    /// Publish only after all data and allocator changes are complete.
    #[inline]
    pub fn commit_update(&mut self) {
        self._status.0.dirty.store(0, Ordering::Release);
    }
    /// Permanently stop new acquisitions. Does not unlock or reset data.
    pub fn quarantine(&mut self) {
        self.terminal.store(true, Ordering::Release);
    }
}

impl SharedMemory {
    /// Diagnostic snapshot for the supervisor. No business locks or byte access.
    pub fn quarantined(&self) -> Vec<(&str, usize)> {
        let mut bad = Vec::new();
        for (layout, spec) in self.inner.layout.regions.iter().zip(&self.inner.zones) {
            for (shard, offset) in layout.offsets().enumerate() {
                if self.poisoned(offset).load(Ordering::Acquire) {
                    bad.push((spec.name.as_str(), shard));
                }
            }
        }
        bad
    }
}

// getpid is a syscall on Linux. Keep this diagnostic out of the critical
// path. The cache lives in private pages, never in the mapping.
#[cfg(target_os = "linux")]
pub(super) fn diagnostic_pid() -> u32 {
    static PID: AtomicU32 = AtomicU32::new(0);
    extern "C" fn child() {
        // No allocation or locks between fork and return to the child.
        PID.store(0, Ordering::Relaxed);
    }
    // Only cache a PID after registration succeeds. In a forked child the
    // callback above forces a fresh lookup before the first acquisition.
    let pid = PID.load(Ordering::Relaxed);
    if pid != 0 {
        return pid;
    }
    static REGISTERED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    if !*REGISTERED.get_or_init(|| {
        // SAFETY: the callback has static lifetime and only stores a native
        // atomic. Registration runs at mapping creation, before worker fork.
        unsafe { libc::pthread_atfork(None, None, Some(child)) == 0 }
    }) {
        return std::process::id();
    }
    let pid = std::process::id();
    PID.store(pid, Ordering::Relaxed);
    pid
}

#[cfg(windows)]
pub(super) fn diagnostic_pid() -> u32 {
    std::process::id()
}

#[cfg(test)]
#[test]
fn attach_checks_the_seed_and_publication_marker() {
    let spec = ZoneSpec::raw("test::seed", 16);
    let memory = Arc::new(SharedMemory::create_with_zones(1024, &[spec]).unwrap());
    let header = memory.header_ptr(&memory.inner.layout.regions[0]);
    // SAFETY: private test mapping with no concurrent borrowers or children.
    unsafe {
        (*header).ready.store(0, Ordering::Release);
        assert!(memory.region("test::seed").is_err());
        (*header).ready.store(1, Ordering::Release);
        (*header).description.seed ^= 1;
    }
    assert!(memory.region("test::seed").is_err());
    assert!(memory.check_zones(memory.zones()).is_err());
}
