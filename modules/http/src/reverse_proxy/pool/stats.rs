//! Optional Linux diagnostics. Set AEG_MAIA_POOL_STATS_DIR to a fresh, trusted
//! directory for each run. Read <pid>.pool at the warmup and drain barriers.
//! Never write to or truncate an active mapping. Each field is independent;
//! snapshots during live traffic need not represent the same instant.
//!
//! The first 512 bytes contain space-separated names padded with zeroes. The
//! rest contains the corresponding native-endian u64 counters in that order.
//! Each checkout ends in exactly one of hit, empty, unmatched, unavailable or
//! probe_limit. A discarded socket need not end a checkout. A recheck hit is
//! also a hit. Only a zero-byte plaintext read counts as EOF.
//! Dial counts cover TCP attempts on the pooled path only (no active health
//! probes). Success precedes TLS. Errors are connector results, excluding
//! cancellation or a deadline reached before polling the connector again.

use std::fs::OpenOptions;
use std::io::{self, Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicU64, Ordering};

macro_rules! counters {
    ($($name:ident),+ $(,)?) => {
        const NAMES: &str = concat!($(stringify!($name), " "),+);
        #[repr(C)]
        pub(in crate::reverse_proxy) struct Counters {
            $(pub(in crate::reverse_proxy) $name: AtomicU64),+
        }
    };
}

counters!(
    hit,
    empty,
    unmatched,
    unavailable,
    probe_limit,
    put,
    evict_full,
    evict_fd,
    expire_checkout,
    expire_timer,
    probe_eof,
    probe_data,
    probe_error,
    probe_tls,
    wake_eof,
    wake_data,
    wake_error,
    wake_unready,
    wake_tls,
    recheck_start,
    recheck_hit,
    recheck_fallback,
    yields,
    dial_attempt,
    dial_success,
    dial_error,
);

const HEADER: usize = 512;
const LENGTH: usize = HEADER + size_of::<Counters>();
const _: () = assert!(NAMES.len() <= HEADER && HEADER % align_of::<Counters>() == 0);

pub(in crate::reverse_proxy) struct Mapping(NonNull<u8>);

// SAFETY: the mapping has one owner and all counter accesses are atomic.
unsafe impl Send for Mapping {}
// SAFETY: shared access exposes only immutable references to atomic fields.
unsafe impl Sync for Mapping {}

impl Mapping {
    /// Called only after a matched idle wake has committed to removing the
    /// socket. Never probe a checked-out socket or react to a stale wake.
    pub(super) fn record_removal(&self, entry: &mut super::Idle) {
        let reason = if entry.key.tls.is_some() {
            &self.wake_tls
        } else {
            match entry.socket.connection.read(&mut [0; 1]) {
                Ok(0) => &self.wake_eof,
                Ok(_) => &self.wake_data,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => &self.wake_unready,
                Err(_) => &self.wake_error,
            }
        };
        reason.fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn create(path: &Path) -> io::Result<Self> {
        let mut file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .mode(0o400)
            .open(path)?;
        let mut bytes = [0u8; LENGTH];
        bytes[..NAMES.len()].copy_from_slice(NAMES.as_bytes());
        file.write_all(&bytes)?;
        // SAFETY: new private file initialized to the full mapping length.
        // MAP_SHARED keeps the reader's view current without per-event I/O.
        let base = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                LENGTH,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED,
                file.as_raw_fd(),
                0,
            )
        };
        if base == libc::MAP_FAILED {
            return Err(io::Error::last_os_error());
        }
        let Some(base) = NonNull::new(base.cast::<u8>()) else {
            // SAFETY: even a successful null mapping needs to be released.
            unsafe { libc::munmap(base, LENGTH) };
            return Err(io::Error::other("null pool stats mapping"));
        };
        Ok(Self(base))
    }
}

impl std::ops::Deref for Mapping {
    type Target = Counters;

    fn deref(&self) -> &Counters {
        // SAFETY: mmap is page-aligned and HEADER is aligned for Counters.
        // The initialized zeroes are valid atomic values. The reference is
        // bounded by the lifetime of this mapping.
        unsafe { &*self.0.as_ptr().add(HEADER).cast::<Counters>() }
    }
}

impl Drop for Mapping {
    fn drop(&mut self) {
        // SAFETY: exclusive owner of the original address and length.
        unsafe { libc::munmap(self.0.as_ptr().cast(), LENGTH) };
    }
}
