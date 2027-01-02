//! Native mappings may be attached only after the private layout and native
//! synchronization ABI match. Never derive a mapped offset from the peer.
use super::*;
use ring::digest::{Context, SHA256};

impl SharedMemory {
    pub(crate) fn upgrade_signature(
        bytes: usize,
        budget: usize,
        zones: &[ZoneSpec],
    ) -> io::Result<[u8; 32]> {
        let layout = Layout::zones(bytes, zones)?;
        let mut digest = Context::new(&SHA256);
        digest.update(b"maia-shared-v1");
        digest.update(std::env::consts::ARCH.as_bytes());
        digest.update(&[
            cfg!(target_endian = "little") as u8,
            cfg!(target_env = "musl") as u8,
            cfg!(target_env = "gnu") as u8,
            cfg!(target_env = "msvc") as u8,
        ]);
        for value in [
            bytes,
            budget,
            size_of::<SharedMutex>(),
            align_of::<SharedMutex>(),
            size_of::<Header>(),
            size_of::<Status>(),
            layout.atomics,
            zones.len(),
        ] {
            digest.update(&(value as u64).to_be_bytes());
        }
        for (zone, native) in zones.iter().zip(layout.regions) {
            let kind = match zone.kind {
                LayoutKind::Raw => 0,
                LayoutKind::Atomic => 1,
                LayoutKind::Slab { root_bytes } => 2 + root_bytes as u64,
            };
            for value in [
                zone.name.len() as u64,
                zone.owner_len as u64,
                zone.bytes as u64,
                zone.shards as u64,
                zone.version as u64,
                zone.compatibility,
                zone.key_schema,
                zone.parameter,
                kind,
                native.header as u64,
                native.mutex as u64,
                native.stride as u64,
                native.data as u64,
            ] {
                digest.update(&value.to_be_bytes());
            }
            digest.update(zone.name.as_bytes());
        }
        Ok(digest.finish().as_ref().try_into().unwrap())
    }
}

#[cfg(target_os = "linux")]
mod linux {
    use super::*;
    use std::{
        fs::File,
        os::fd::{AsRawFd, FromRawFd},
    };

    const SEALS: libc::c_int = libc::F_SEAL_GROW | libc::F_SEAL_SHRINK | libc::F_SEAL_SEAL;

    impl SharedMemory {
        pub(crate) fn create_transferable(
            bytes: usize,
            zones: &[ZoneSpec],
        ) -> io::Result<(Self, File)> {
            let layout = Layout::zones(bytes, zones)?;
            // SAFETY: the kernel copies this static NUL-terminated name.
            let fd = unsafe {
                libc::memfd_create(
                    c"maia-zones".as_ptr(),
                    libc::MFD_CLOEXEC | libc::MFD_ALLOW_SEALING,
                )
            };
            if fd < 0 {
                return Err(io::Error::last_os_error());
            }
            // SAFETY: successful creation returns a new private descriptor.
            let file = unsafe { File::from_raw_fd(fd) };
            file.set_len(bytes as u64)?;
            // SAFETY: a size-sealed descriptor cannot later truncate a live view.
            if unsafe { libc::fcntl(fd, libc::F_ADD_SEALS, SEALS) } < 0 {
                return Err(io::Error::last_os_error());
            }
            Ok((Self::map_zones(bytes, zones, layout, fd, true)?, file))
        }

        pub(crate) fn attach_transferable(
            file: &File,
            bytes: usize,
            zones: &[ZoneSpec],
        ) -> io::Result<Self> {
            let layout = Layout::zones(bytes, zones)?;
            let fd = file.as_raw_fd();
            // SAFETY: F_GET_SEALS has no third argument.
            let seals = unsafe { libc::fcntl(fd, libc::F_GET_SEALS) };
            if seals < 0 || seals & SEALS != SEALS || file.metadata()?.len() != bytes as u64 {
                return Err(invalid("invalid or unsealed binary upgrade mapping"));
            }
            Self::map_zones(bytes, zones, layout, fd, false)
        }
    }

    #[cfg(test)]
    #[test]
    fn upgrade_reattaches_without_reinitializing_locks_seeds_or_counters() {
        let plan = [ZoneSpec::raw("http::leases", 64)];
        let (memory, file) = SharedMemory::create_transferable(4096, &plan).unwrap();
        memory.increment_counter();
        let mut guard = memory.try_region("http::leases").unwrap().unwrap();
        guard.with_bytes(|data| data[0] = 7);
        let next = SharedMemory::attach_transferable(&file, 4096, &plan).unwrap();
        assert_eq!(next.counter(), 1);
        assert!(next.try_region("http::leases").unwrap().is_none());
        drop(guard);
        drop(memory);
        assert_eq!(
            next.try_region("http::leases")
                .unwrap()
                .unwrap()
                .with_bytes(|data| data[0]),
            7
        );
        assert!(file.set_len(0).is_err());
        assert!(SharedMemory::attach_transferable(&file, 4095, &plan).is_err());
        let changed = [plan[0].clone().schema(2, 1)];
        assert!(SharedMemory::attach_transferable(&file, 4096, &changed).is_err());
        assert_ne!(
            SharedMemory::upgrade_signature(4096, 4096, &plan).unwrap(),
            SharedMemory::upgrade_signature(4096, 4096, &changed).unwrap()
        );
    }
}
