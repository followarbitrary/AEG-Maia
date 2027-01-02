//! A plan is process-local. Only the checked numeric description is mapped.
use super::{Error, RegionGuard, RegionSpec, Result, SharedMemory, Slab};
use std::io;
use std::sync::Arc;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum LayoutKind {
    Raw,
    Atomic,
    Slab { root_bytes: usize },
}

/// Names are module-local until qualified by Registry. Capacity is per shard.
/// Use key_schema for module-defined key semantics, including for typed containers.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ZoneSpec {
    pub name: String,
    // Module prefix byte length in the qualified name, zero for standalone
    // regions. The separator alone is ambiguous for names containing ':'.
    pub(crate) owner_len: usize,
    pub bytes: usize,
    pub version: u32,
    pub shards: usize,
    pub compatibility: u64,
    pub key_schema: u64,
    pub parameter: u64,
    pub kind: LayoutKind,
}
impl From<RegionSpec> for ZoneSpec {
    fn from(value: RegionSpec) -> Self {
        Self::raw(value.name, value.bytes)
    }
}
impl ZoneSpec {
    pub fn raw(name: impl Into<String>, bytes: usize) -> Self {
        Self {
            name: name.into(),
            owner_len: 0,
            bytes,
            version: 1,
            shards: 1,
            compatibility: 0,
            key_schema: 0,
            parameter: 0,
            kind: LayoutKind::Raw,
        }
    }
    pub fn slab(name: impl Into<String>, bytes: usize, root_bytes: usize) -> Self {
        Self {
            kind: LayoutKind::Slab { root_bytes },
            ..Self::raw(name, bytes)
        }
    }
    pub fn atomic(name: impl Into<String>, bytes: usize) -> Self {
        Self {
            kind: LayoutKind::Atomic,
            ..Self::raw(name, bytes)
        }
    }
    pub fn schema(mut self, version: u32, compatibility: u64) -> Self {
        self.version = version;
        self.compatibility = compatibility;
        self
    }
    /// Changes to a module's key encoding or equivalence rules require a
    /// different value. Independent of the container's own schema.
    pub fn key_schema(mut self, id: u64) -> Self {
        self.key_schema = id;
        self
    }
    /// Module that declared the zone, if qualified by a Registry.
    pub fn owner(&self) -> Option<&str> {
        self.name.get(..self.owner_len).filter(|s| !s.is_empty())
    }
    pub(crate) fn matches_layout(&self, mut expected: Self) -> bool {
        expected.owner_len = self.owner_len;
        *self == expected.key_schema(self.key_schema)
    }
    pub fn sharded(mut self, shards: usize) -> Self {
        self.shards = shards;
        self
    }
    pub fn parameter(mut self, parameter: u64) -> Self {
        self.parameter = parameter;
        self
    }
    pub(crate) fn legacy(&self) -> RegionSpec {
        RegionSpec {
            name: self.name.clone(),
            bytes: self.bytes,
        }
    }
}

/// Snapshot. The first shard root is relative to the start of this zone header.
#[derive(Debug, Clone, Copy)]
pub struct RegionHeader {
    pub format: u64,
    pub version: u32,
    pub bytes: usize,
    pub ready: bool,
    pub root_offset: usize,
    pub stride: usize,
    pub shards: usize,
    pub compatibility: u64,
    pub key_schema: u64,
    pub parameter: u64,
    pub seed: u64,
}

/// Process-private attachment. Keeps the view mapped, never a borrow of payload.
#[derive(Clone, Debug)]
pub struct Region {
    pub(super) memory: Arc<SharedMemory>,
    pub(super) index: usize,
    #[cfg(all(any(target_os = "linux", windows), target_has_atomic = "64"))]
    pub(super) declaration: Option<usize>,
    pub(super) seed: u64,
}

impl Region {
    pub fn spec(&self) -> &ZoneSpec {
        #[cfg(all(any(target_os = "linux", windows), target_has_atomic = "64"))]
        {
            self.memory.region_spec(self.index, self.declaration)
        }
        #[cfg(not(all(any(target_os = "linux", windows), target_has_atomic = "64")))]
        {
            &self.memory.zones()[self.index]
        }
    }
    /// FNV-1a with a per-zone salt and a final avalanche. Stable across workers.
    pub fn hash(&self, key: &[u8]) -> u64 {
        let mut hash = self.seed ^ 0xcbf29ce484222325;
        for &byte in key {
            hash = (hash ^ byte as u64).wrapping_mul(0x100000001b3);
        }
        hash ^= hash >> 33;
        hash = hash.wrapping_mul(0xff51afd7ed558ccd);
        hash ^ (hash >> 33)
    }
    pub fn shard(&self, key: &[u8]) -> usize {
        (self.hash(key) % self.spec().shards as u64) as usize
    }

    /// Advisory hint for a single-shard zone. Returns None for multiple shards.
    #[cfg(any(windows, all(target_os = "linux", target_pointer_width = "64")))]
    pub fn hint(&self) -> Option<u32> {
        self.memory.shard_hint(self.index, None)
    }

    /// Advisory only. An absent or stale hint never authorizes a reservation.
    #[cfg(any(windows, all(target_os = "linux", target_pointer_width = "64")))]
    pub fn shard_hint(&self, shard: usize) -> Option<u32> {
        self.memory.shard_hint(self.index, Some(shard))
    }
}
impl RegionGuard<'_> {
    /// Checked copy relative to the locked shard. Alignment is a power of two
    /// up to eight. No guard lifetime can escape through the returned copy.
    pub fn read(&mut self, offset: usize, len: usize, align: usize) -> io::Result<Vec<u8>> {
        self.with_bytes(|data| Ok(range(data, offset, len, align)?.to_vec()))
    }
    pub fn write(&mut self, offset: usize, src: &[u8], align: usize) -> io::Result<()> {
        self.with_bytes(|data| {
            range(data, offset, src.len(), align)?.copy_from_slice(src);
            Ok(())
        })
    }
}
fn range(data: &mut [u8], offset: usize, len: usize, align: usize) -> io::Result<&mut [u8]> {
    let bad = || {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid shared byte range or alignment",
        )
    };
    if !align.is_power_of_two() || align > 8 || offset % align != 0 {
        return Err(bad());
    }
    data.get_mut(offset..offset.checked_add(len).ok_or_else(bad)?)
        .ok_or_else(bad)
}

impl Region {
    /// A short synchronous operation under one nonrecursive shard lock.
    /// The module supplies a bounded, read-only invariant check for owner death.
    /// No I/O, await, other locks or untrusted callbacks inside either closure.
    /// Returning an ordinary error does not roll back preceding writes. Return
    /// Corrupt for an invalid state. Interrupted writes are always isolated.
    pub fn with_slab<T>(
        &self,
        shard: usize,
        validate: impl FnOnce(&Slab<'_>) -> Result<()>,
        operation: impl FnOnce(&mut Slab<'_>) -> Result<T>,
    ) -> Result<T> {
        self.slab_access::<true, _>(shard, validate, operation)
    }

    /// Read-only access uses the same recovery procedure. An interrupted read
    /// leaves no dirty marker. Views are confined to the synchronous closure.
    pub fn read_slab<T>(
        &self,
        shard: usize,
        validate: impl FnOnce(&Slab<'_>) -> Result<()>,
        read: impl FnOnce(&Slab<'_>) -> Result<T>,
    ) -> Result<T> {
        self.slab_access::<false, _>(shard, validate, |s| read(s))
    }

    fn slab_access<const WRITE: bool, T>(
        &self,
        shard: usize,
        validate: impl FnOnce(&Slab<'_>) -> Result<()>,
        operation: impl FnOnce(&mut Slab<'_>) -> Result<T>,
    ) -> Result<T> {
        let LayoutKind::Slab { root_bytes } = self.spec().kind else {
            return Err(Error::Invalid);
        };
        self.guarded::<WRITE, _>(
            shard,
            |bytes| {
                let slab = Slab::open(bytes, root_bytes)?;
                slab.validate()?;
                validate(&slab)
            },
            |bytes| operation(&mut Slab::open(bytes, root_bytes)?),
        )
    }

    /// Check a raw layout without marking a write. The same check authorizes
    /// recovery after a dead owner, so it must be safe to run twice.
    pub(crate) fn validate_raw(
        &self,
        shard: usize,
        check: impl Fn(&[u8]) -> Result<()>,
    ) -> Result<()> {
        if self.spec().kind != LayoutKind::Raw {
            return Err(Error::Invalid);
        }
        self.guarded::<false, _>(shard, |bytes| check(bytes), |bytes| check(bytes))
    }

    pub(crate) fn transaction<T>(
        &self,
        shard: usize,
        validate: impl FnOnce(&mut [u8]) -> Result<()>,
        operation: impl FnOnce(&mut [u8]) -> Result<T>,
    ) -> Result<T> {
        self.guarded::<true, _>(shard, validate, operation)
    }

    fn guarded<const WRITE: bool, T>(
        &self,
        shard: usize,
        validate: impl FnOnce(&mut [u8]) -> Result<()>,
        operation: impl FnOnce(&mut [u8]) -> Result<T>,
    ) -> Result<T> {
        if shard >= self.spec().shards || self.spec().kind == LayoutKind::Atomic {
            return Err(Error::Invalid);
        }
        let mut guard = self
            .memory
            .lock_shard::<false>(self.index, shard)
            .map_err(|_| Error::Quarantined)?
            .ok_or(Error::Busy)?;
        #[cfg(all(feature = "runtime-tests", target_os = "linux"))]
        super::fault("locked");
        if guard.owner_died() {
            #[cfg(all(feature = "runtime-tests", target_os = "linux"))]
            super::fault("recovery");
            // A clean marker alone cannot authorize recovery. The allocator and
            // business data must both pass, even if the previous recovery died.
            let valid = guard.with_bytes(validate).is_ok();
            if !valid || guard.dirty() {
                guard.quarantine();
                return Err(Error::Corrupt);
            }
            guard.make_consistent().map_err(|_| Error::Quarantined)?;
        }
        let dirty = if WRITE {
            guard.begin_update()
        } else {
            guard.dirty()
        };
        if dirty {
            guard.quarantine();
            return Err(Error::Corrupt);
        }
        #[cfg(all(feature = "runtime-tests", target_os = "linux"))]
        if !WRITE {
            super::fault("read");
        }
        let result = guard.with_bytes(operation);
        if matches!(result, Err(Error::Corrupt)) {
            guard.quarantine();
        } else if WRITE {
            guard.commit_update();
        }
        result
    }
}
