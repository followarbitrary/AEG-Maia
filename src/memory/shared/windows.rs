//! Page-file sections and Win32 mutexes. The master keeps every kernel object
//! open for its entire lifetime, including gaps between worker generations.

use super::*;
use crate::platform::windows::{owned, wide};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::os::windows::io::{AsRawHandle, OwnedHandle};
use std::ptr::null;
use windows_sys::Win32::{
    Foundation::{
        ERROR_ALREADY_EXISTS, GetLastError, HANDLE, INVALID_HANDLE_VALUE, SetLastError,
        WAIT_ABANDONED, WAIT_OBJECT_0, WAIT_TIMEOUT,
    },
    System::{
        Memory::{
            CreateFileMappingW, FILE_MAP_WRITE, MEMORY_MAPPED_VIEW_ADDRESS, MapViewOfFile,
            OpenFileMappingW, PAGE_READWRITE, UnmapViewOfFile,
        },
        Threading::{
            CreateMutexW, MUTEX_MODIFY_STATE, OpenMutexW, ReleaseMutex,
            SYNCHRONIZATION_SYNCHRONIZE, WaitForSingleObject,
        },
    },
};

#[derive(Debug)]
pub(super) struct Handles {
    _section: OwnedHandle,
    locks: std::collections::BTreeMap<usize, OwnedHandle>,
}

// Create* also succeeds for preexisting objects. Never join an existing
// namespace on creation, even if the other master has the same layout.
fn object(create: bool, acquire: impl FnOnce() -> HANDLE) -> io::Result<OwnedHandle> {
    // SAFETY: only the current thread's last-error slot is affected.
    unsafe { SetLastError(0) };
    let raw = acquire();
    // SAFETY: capture the status immediately, before any further system calls.
    let status = unsafe { GetLastError() };
    // SAFETY: the mapping and mutex create/open functions return new handles.
    let handle = unsafe { owned(raw) }?;
    if create && status == ERROR_ALREADY_EXISTS {
        return Err(io::Error::from_raw_os_error(status as i32));
    }
    Ok(handle)
}

impl SharedMemory {
    /// Create a standalone, unnamed mapping for use in this process.
    pub fn create_with_regions(bytes: usize, regions: &[RegionSpec]) -> io::Result<Self> {
        Self::map(None, bytes, regions, true)
    }

    pub(crate) fn create_named(
        name: &str,
        bytes: usize,
        regions: &[RegionSpec],
    ) -> io::Result<Self> {
        Self::map(Some(name), bytes, regions, true)
    }

    pub(crate) fn open_named(name: &str, bytes: usize, regions: &[RegionSpec]) -> io::Result<Self> {
        Self::map(Some(name), bytes, regions, false)
    }

    fn map(
        name: Option<&str>,
        bytes: usize,
        regions: &[RegionSpec],
        create: bool,
    ) -> io::Result<Self> {
        let layout = Layout::new(bytes, regions)?;
        if name.is_some_and(|n| {
            n.is_empty() || n.len() > 120 || !n.bytes().all(|b| b.is_ascii_alphanumeric())
        }) {
            return Err(invalid("invalid shared memory namespace"));
        }
        let prefix = name.map(|name| format!("Local\\maia-memory-{name}"));
        let section = {
            let name = prefix.as_deref().map(wide);
            let ptr = name.as_ref().map_or(null(), |n| n.as_ptr());
            // SAFETY: names are null or terminated UTF-16 until the call returns.
            // INVALID_HANDLE_VALUE selects zero-initialized page-file storage.
            object(create, || unsafe {
                if create {
                    CreateFileMappingW(
                        INVALID_HANDLE_VALUE,
                        null(),
                        PAGE_READWRITE,
                        ((bytes as u64) >> 32) as u32,
                        bytes as u32,
                        ptr,
                    )
                } else {
                    OpenFileMappingW(FILE_MAP_WRITE, 0, ptr)
                }
            })?
        };

        // Encode every interval and the exact region count in the mutex names.
        // A worker with a different plan cannot open a mismatched set of locks
        // or interpret another region's bytes as atomic slots. The name digest
        // additionally detects accidental renames, independent of this check.
        let mut locks = std::collections::BTreeMap::new();
        let mut add = |offset: usize, length: usize, label: &str| -> io::Result<()> {
            let name = prefix.as_ref().map(|prefix| {
                let mut hash = DefaultHasher::new();
                label.hash(&mut hash);
                wide(&format!(
                    "{prefix}-{:x}-{offset:x}-{length:x}-{:x}",
                    regions.len(),
                    hash.finish()
                ))
            });
            let ptr = name.as_ref().map_or(null(), |n| n.as_ptr());
            // SAFETY: the name is valid for this call. The kernel owns lock
            // storage, and the handles are private to the creating process.
            let mutex = object(create, || unsafe {
                if create {
                    CreateMutexW(null(), 0, ptr)
                } else {
                    OpenMutexW(SYNCHRONIZATION_SYNCHRONIZE | MUTEX_MODIFY_STATE, 0, ptr)
                }
            })?;
            locks.insert(offset, mutex);
            Ok(())
        };
        add(layout.accept, bytes, "")?;
        for (region, spec) in layout.regions.iter().zip(regions) {
            add(region.mutex, region.bytes, &spec.name)?;
        }
        let region_specs = regions.to_vec();
        // SAFETY: the active section grants shared read/write access to this
        // exact extent. The base is aligned to Windows allocation granularity.
        let view = unsafe { MapViewOfFile(section.as_raw_handle(), FILE_MAP_WRITE, 0, 0, bytes) };
        let mapping = NonNull::new(view.Value.cast()).ok_or_else(io::Error::last_os_error)?;
        // Zero bytes are valid initial AtomicBool(false) and AtomicU32/U64(0)
        // representations. Never initialize again when attaching new workers.
        Ok(Self {
            inner: Arc::new(Mapping {
                mapping,
                native: Handles {
                    _section: section,
                    locks,
                },
                layout,
                region_specs,
            }),
        })
    }

    /// Read a best-effort numeric hint without acquiring the kernel mutex.
    /// Unknown, busy, poisoned and unpublished regions may return None. The
    /// value can be stale immediately, so always reserve under the region lock.
    /// This never grants access to the region's protected bytes.
    pub fn region_hint(&self, name: &str) -> Option<u32> {
        let region = self.region_layout(name).ok()?;
        // SAFETY: the checked lock interval contains only initialized atomics,
        // disjoint from the byte slice that a live RegionGuard can borrow.
        let lock = unsafe { &*self.mutex_storage(region.mutex) };
        if lock.held.load(Ordering::Acquire) || lock.poisoned.load(Ordering::Acquire) {
            return None;
        }
        let hint = lock.hint.load(Ordering::Acquire);
        (hint != 0).then_some(hint)
    }

    pub(super) fn try_mutex(&self, offset: usize) -> io::Result<Option<MutexGuard<'_>>> {
        let poisoned = self.poisoned(offset);
        let unrecoverable = || io::Error::other("shared mutex owner died without repair");
        if poisoned.load(Ordering::Acquire) {
            return Err(unrecoverable());
        }
        let mutex = self.inner.native.locks[&offset].as_raw_handle();
        // SAFETY: self keeps this kernel mutex handle open. Zero wait keeps the
        // worker event loop nonblocking. WAIT_ABANDONED also grants ownership.
        let owner_died = match unsafe { WaitForSingleObject(mutex, 0) } {
            WAIT_TIMEOUT => return Ok(None),
            WAIT_OBJECT_0 => false,
            WAIT_ABANDONED => true,
            _ => return Err(io::Error::last_os_error()),
        };
        // SAFETY: the caller supplies a validated, disjoint lock offset.
        let lock = unsafe { &*self.mutex_storage(offset) };
        if lock.held.swap(true, Ordering::Acquire) && !owner_died {
            // SAFETY: undo exactly this recursive wait, retaining the original
            // owner's lock. Never give a second guard access to the bytes.
            unsafe { ReleaseMutex(mutex) };
            return Ok(None);
        }
        let guard = MutexGuard {
            mutex,
            held: &lock.held,
            hint: &lock.hint,
            poisoned,
            owner_died,
            needs_consistent: owner_died,
            _mapping: self.inner.clone(),
            _not_send_sync: PhantomData,
        };
        // An owner may have published poison after our initial check.
        if poisoned.load(Ordering::Acquire) {
            return Err(unrecoverable());
        }
        Ok(Some(guard))
    }
}

impl RegionGuard<'_> {
    /// Publish an advisory value for SharedMemory::region_hint. Zero clears
    /// it. Every subsequent with_bytes call invalidates the previous value.
    pub fn set_hint(&mut self, value: u32) {
        self.lock.hint.store(value, Ordering::Release);
    }
}

#[derive(Debug)]
pub(super) struct MutexGuard<'a> {
    mutex: HANDLE,
    held: &'a AtomicBool,
    hint: &'a std::sync::atomic::AtomicU32,
    poisoned: &'a AtomicBool,
    pub(super) owner_died: bool,
    needs_consistent: bool,
    _mapping: Arc<Mapping>,
    _not_send_sync: PhantomData<Rc<()>>,
}

impl MutexGuard<'_> {
    pub(super) fn make_consistent(&mut self) -> io::Result<()> {
        self.needs_consistent = false;
        Ok(())
    }
}

impl Drop for MutexGuard<'_> {
    fn drop(&mut self) {
        if self.needs_consistent {
            self.poisoned.store(true, Ordering::Release);
        }
        self.held.store(false, Ordering::Release);
        // SAFETY: the guard is thread-bound and retains its mapping and handles.
        unsafe { ReleaseMutex(self.mutex) };
    }
}

impl Drop for Mapping {
    fn drop(&mut self) {
        // SAFETY: this is the original mapped view, and no guard references it.
        unsafe {
            UnmapViewOfFile(MEMORY_MAPPED_VIEW_ADDRESS {
                Value: self.mapping.as_ptr().cast(),
            })
        };
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn plan() -> [RegionSpec; 3] {
        ["busy", "repair", "poison"].map(|name| RegionSpec {
            name: name.into(),
            bytes: 7,
        })
    }

    #[test]
    fn region_hints_are_shared_separately_from_mutable_bytes_and_application_slots() {
        assert_eq!(size_of::<SharedMutex>(), 8);
        let name = format!("hints{}", std::process::id());
        let first = SharedMemory::create_named(&name, 512, &plan()).unwrap();
        let second = SharedMemory::open_named(&name, 512, &plan()).unwrap();
        assert_eq!(second.region_hint("missing"), None);
        assert_eq!(second.region_hint("busy"), None);
        let mut guard = first.try_region("busy").unwrap().unwrap();
        guard.with_bytes(|bytes| bytes.fill(7));
        guard.set_hint(u32::MAX);
        assert_eq!(second.region_hint("busy"), None);
        drop(guard);
        assert_eq!(second.region_hint("busy"), Some(u32::MAX));
        assert_eq!(second.region_hint("repair"), None);
        assert_eq!(second.counter(), 0);
        second
            .try_region("busy")
            .unwrap()
            .unwrap()
            .with_bytes(|bytes| {
                assert_eq!(bytes, &[7; 7]);
            });
        assert_eq!(first.region_hint("busy"), None);
    }

    #[test]
    fn incompatible_named_views_are_rejected_and_recursive_locks_never_alias() {
        let name = format!("views{}", std::process::id());
        let mut regions = plan();
        let original = SharedMemory::create_named(&name, 512, &regions).unwrap();
        assert_eq!(
            SharedMemory::create_named(&name, 512, &regions)
                .unwrap_err()
                .kind(),
            io::ErrorKind::AlreadyExists
        );
        let second = SharedMemory::open_named(&name, 512, &regions).unwrap();
        let mut guard = original.try_region("busy").unwrap().unwrap();
        guard.with_bytes(|bytes| {
            bytes[4] = 9;
            assert!(second.try_region("busy").unwrap().is_none());
        });
        drop(guard);
        second
            .try_region("busy")
            .unwrap()
            .unwrap()
            .with_bytes(|b| assert_eq!(b[4], 9));
        assert!(SharedMemory::open_named(&name, 511, &regions).is_err());
        assert!(SharedMemory::open_named(&name, 512, &regions[..2]).is_err());
        regions.swap(0, 2);
        assert!(SharedMemory::open_named(&name, 512, &regions).is_err());
        regions.swap(0, 2);
        regions[2].bytes -= 1;
        assert!(SharedMemory::open_named(&name, 512, &regions).is_err());
        drop((original, second));
        assert!(SharedMemory::open_named(&name, 512, &plan()).is_err());
        assert_eq!(
            SharedMemory::create_named(&name, 512, &plan())
                .unwrap()
                .counter(),
            0
        );
    }

    #[test]
    fn process_death_recovers_accept_and_preserves_repair_and_poison_semantics() {
        const CHILD: &str = "AEG_MAIA_TEST_MEMORY_CHILD";
        if let Ok(name) = std::env::var(CHILD) {
            let worker = SharedMemory::open_named(&name, 512, &plan()).unwrap();
            assert!(worker.try_region("busy").unwrap().is_none());
            assert_eq!(worker.increment_counter(), 42);
            let _accept = worker.try_accept_lock().unwrap().unwrap();
            let _poison = worker.try_region("poison").unwrap().unwrap();
            let mut repair = worker.try_region("repair").unwrap().unwrap();
            repair.with_bytes(|bytes| bytes.fill(0xa5));
            repair.set_hint(7);
            // Exit with three owned mutexes, without running guard destructors.
            std::process::exit(70);
        }
        let name = format!("abandoned{}", std::process::id());
        let master = SharedMemory::create_named(&name, 512, &plan()).unwrap();
        master.store(0, 41).unwrap();
        let busy = master.try_region("busy").unwrap().unwrap();
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "memory::shared::windows::tests::process_death_recovers_accept_and_preserves_repair_and_poison_semantics",
                "--test-threads=1",
            ])
            .env(CHILD, &name)
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(70));
        assert_eq!(master.counter(), 42);
        drop(busy);

        let worker = SharedMemory::open_named(&name, 512, &plan()).unwrap();
        assert!(worker.try_accept_lock().unwrap().is_some());
        assert!(master.try_accept_lock().unwrap().is_some());
        assert_eq!(worker.region_hint("repair"), None);
        let mut guard = worker.try_region("repair").unwrap().unwrap();
        assert!(guard.owner_died());
        guard.with_bytes(|bytes| {
            assert_eq!(bytes, &[0xa5; 7]);
            bytes.fill(0);
        });
        guard.make_consistent().unwrap();
        guard.set_hint(1);
        drop(guard);
        assert_eq!(master.region_hint("repair"), Some(1));
        let mut poisoned = worker.try_region("poison").unwrap().unwrap();
        assert!(poisoned.owner_died());
        poisoned.set_hint(2);
        drop(poisoned);
        drop(worker);
        assert_eq!(master.region_hint("poison"), None);
        assert!(master.try_region("poison").is_err());
        assert!(
            SharedMemory::open_named(&name, 512, &plan())
                .unwrap()
                .try_region("poison")
                .is_err()
        );
        let mut repaired = master.try_region("repair").unwrap().unwrap();
        assert!(!repaired.owner_died());
        repaired.with_bytes(|bytes| assert_eq!(bytes, &[0; 7]));
    }
}
