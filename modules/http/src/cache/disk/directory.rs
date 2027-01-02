//! A shard lock serializes admission, replacement and cleanup across processes.
//! Readers need no lock. Only a complete entry is renamed into its final path.

use super::record::{DIGEST, OVERHEAD, checksum};
use super::{Charge, Id, Record};
use std::fmt::Write as _;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, Write};
#[cfg(unix)]
use std::os::fd::AsRawFd;
#[cfg(unix)]
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
#[cfg(windows)]
use std::os::windows::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::SystemTime;

const ENTRIES: usize = 256;
const TEMP: &str = "incoming.tmp";

pub(super) struct Directory {
    root: PathBuf,
    shards: u64,
    quota: u64,
    max_body: usize,
    bound: AtomicBool,
    owner: OnceLock<([u8; 16], u64)>,
}

fn name(id: Id) -> String {
    let mut out = String::with_capacity(69);
    for byte in id {
        let _ = write!(out, "{byte:02x}");
    }
    out.push_str(".maia");
    out
}

fn open() -> OpenOptions {
    let mut options = OpenOptions::new();
    #[cfg(unix)]
    options
        .mode(0o600)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
    #[cfg(windows)]
    options.custom_flags(windows_sys::Win32::Storage::FileSystem::FILE_FLAG_OPEN_REPARSE_POINT);
    options
}

pub(super) struct DirectoryLock {
    pub(super) file: File,
}

#[cfg(unix)]
impl Drop for DirectoryLock {
    fn drop(&mut self) {
        // A concurrent spawn can retain the open file description until exec.
        // Unlock now so the next write need not wait for that last close.
        // SAFETY: The guard still owns the descriptor and its exclusive lock.
        unsafe { libc::flock(self.file.as_raw_fd(), libc::LOCK_UN) };
    }
}

pub(super) fn lock(path: &Path) -> io::Result<DirectoryLock> {
    let mut options = open();
    #[cfg(windows)]
    options.share_mode(0);
    let file = options
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path.join("lock"))?;
    #[cfg(unix)]
    {
        // SAFETY: The file stays open for the lifetime of the guard.
        if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(DirectoryLock { file })
}

impl Directory {
    pub(super) fn new(path: &Path, max_bytes: u64, max_body: usize) -> Self {
        // Even the largest admissible object fits an empty shard when it
        // fits the disk budget. Limit the metadata work for each insertion.
        let shards = (max_bytes / (max_body + OVERHEAD) as u64).clamp(1, 256);
        Self {
            root: path.join("maia-v1"),
            shards,
            quota: max_bytes / shards,
            max_body,
            bound: AtomicBool::new(false),
            owner: OnceLock::new(),
        }
    }

    pub(super) fn bind(&self, worker: &crate::ExchangeContext) {
        // Standalone routers have no generation ordering.
        if worker.cache_generation != 0 {
            let mut master = [0; 16];
            if let Some(epochs) = &worker.cache_epochs {
                let hash = ring::digest::digest(&ring::digest::SHA256, &epochs.nonce());
                master.copy_from_slice(&hash.as_ref()[..16]);
            }
            let _ = self.owner.set((master, worker.cache_generation));
        }
    }

    fn shard(&self, id: Id) -> PathBuf {
        self.root
            .join(format!("{:02x}", u64::from(id[0]) % self.shards))
    }

    pub(super) fn buckets(&self) -> impl Iterator<Item = PathBuf> {
        self.list_shards().unwrap_or_default().into_iter()
    }

    fn list_shards(&self) -> io::Result<Vec<PathBuf>> {
        if !self.root.symlink_metadata()?.is_dir() {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let mut dirs = Vec::new();
        for item in fs::read_dir(&self.root)? {
            let item = item?;
            let name = item.file_name();
            let bytes = name.as_encoded_bytes();
            if bytes.len() == 2
                && bytes.iter().all(u8::is_ascii_hexdigit)
                && item.file_type()?.is_dir()
            {
                dirs.push(item.path());
            }
        }
        Ok(dirs)
    }

    fn limit(&self, dir: &Path) -> Option<u64> {
        let index = u64::from_str_radix(dir.file_name()?.to_str()?, 16).ok()?;
        Some(if index < self.shards { self.quota } else { 0 })
    }

    // Lock the directory only until we hold the destination shard. A layout
    // change must acquire each old shard in turn before publishing its new
    // limits. A busy writer or incomplete scan leaves the old layout in force.
    fn lock_shard(&self, dir: &Path) -> Option<DirectoryLock> {
        let mut root_lock = lock(&self.root).ok()?;
        let root = &mut root_lock.file;
        // The root lock stores two lengths, a master fingerprint and its
        // big-endian generation number. Incomplete markers force a rescan.
        let mut previous = [0; 40];
        let mut layout = [0; 40];
        layout[..8].copy_from_slice(&self.shards.to_le_bytes());
        layout[8..16].copy_from_slice(&self.quota.to_le_bytes());
        if let Some((master, generation)) = self.owner.get() {
            layout[16..32].copy_from_slice(master);
            layout[32..].copy_from_slice(&generation.to_be_bytes());
        }
        let complete = match root.read_exact(&mut previous) {
            Ok(()) => true,
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => false,
            Err(_) => return None,
        };
        if !complete || previous != layout {
            // A draining worker may not have touched this directory until
            // after the new generation took over. Compare only within a master.
            let changed = !complete || previous[..16] != layout[..16];
            let superseded = self.bound.load(Ordering::Relaxed)
                || (self.owner.get().is_some()
                    && previous[16..32] == layout[16..32]
                    && previous[32..] >= layout[32..]);
            if complete && superseded {
                return if changed { None } else { lock(dir).ok() };
            }
            if changed {
                for path in self.list_shards().ok()? {
                    let _guard = lock(&path).ok()?;
                    trim(&path, self.limit(&path)?, None).ok()?;
                }
            }
            root.rewind().ok()?;
            root.set_len(0).ok()?;
            root.write_all(&layout).ok()?;
        }
        self.bound.store(true, Ordering::Relaxed);
        lock(dir).ok()
    }

    pub(super) fn read(&self, id: Id) -> Option<(Record, Charge)> {
        let dir = self.shard(id);
        if !self.root.symlink_metadata().ok()?.is_dir() || !dir.symlink_metadata().ok()?.is_dir() {
            return None;
        }
        let mut file = open().read(true).open(dir.join(name(id))).ok()?;
        let info = file.metadata().ok()?;
        if !info.is_file()
            || info.len() > self.quota
            || info.len() > (self.max_body + OVERHEAD) as u64
        {
            return None;
        }
        let charge = Charge::reserve(info.len() as usize)?;
        let mut bytes = vec![0; info.len() as usize];
        file.read_exact(&mut bytes).ok()?;
        let record = Record::decode(id, &bytes, self.max_body)?;
        Some((record, charge))
    }

    #[cfg(test)]
    pub(super) fn write(&self, id: Id, record: &Record) -> Option<()> {
        self.write_if_current(id, record, || true)
    }

    pub(super) fn write_if_current(
        &self,
        id: Id,
        record: &Record,
        mut current: impl FnMut() -> bool,
    ) -> Option<()> {
        if record.body.len() > self.max_body || !current() {
            return None;
        }
        let metadata = record.metadata()?;
        let len = (metadata.len() + record.body.len() + DIGEST) as u64;
        let available = self.quota.checked_sub(len)?;
        let expires = record.stored.checked_add(record.retention)?;
        let hash = checksum(id, &metadata, &record.body);
        let dir = self.shard(id);
        let mut builder = fs::DirBuilder::new();
        #[cfg(unix)]
        builder.mode(0o700);
        builder.recursive(true).create(&self.root).ok()?;
        if !self.root.symlink_metadata().ok()?.is_dir() {
            return None;
        }
        builder.create(&dir).ok()?;
        if !dir.symlink_metadata().ok()?.is_dir() {
            return None;
        }
        let _guard = self.lock_shard(&dir)?;
        if !current() {
            return None;
        }
        let target = dir.join(name(id));
        trim(&dir, available, Some(&target)).ok()?;
        let temp = dir.join(TEMP);
        let mut file = open().write(true).create_new(true).open(&temp).ok()?;
        let result = (|| -> io::Result<()> {
            file.write_all(&metadata)?;
            file.write_all(&record.body)?;
            file.write_all(hash.as_ref())?;
            // Cleanup uses the expiry hint without opening every body.
            // The checksummed record itself is authoritative on reads.
            file.set_modified(expires)?;
            drop(file);
            // The write can outlive a lease. Recheck with the shard still
            // locked so a late writer cannot replace its successor's file.
            if !current() {
                return Err(io::ErrorKind::Interrupted.into());
            }
            fs::rename(&temp, target)
        })();
        if result.is_err() {
            let _ = fs::remove_file(temp);
        }
        result.ok()
    }

    pub(super) fn clean(&self, dir: &Path) {
        if let (Some(quota), Some(_guard)) = (self.limit(dir), self.lock_shard(dir)) {
            let _ = trim(dir, quota, None);
        }
    }
}

// Never unlink arbitrary caller files. A crashed writer leaves at most one
// temporary file per shard. Acquiring the lock proves it is safe to discard.
fn trim(dir: &Path, limit: u64, replacing: Option<&Path>) -> io::Result<()> {
    let now = SystemTime::now();
    let mut retained = Vec::new();
    let mut used = 0u64;
    for item in fs::read_dir(dir)? {
        let item = item?;
        let filename = item.file_name();
        let bytes = filename.as_encoded_bytes();
        if filename == TEMP {
            fs::remove_file(item.path())?;
            continue;
        }
        if bytes.len() != 69
            || !bytes.ends_with(b".maia")
            || !bytes[..64].iter().all(u8::is_ascii_hexdigit)
        {
            continue;
        }
        let path = item.path();
        if Some(path.as_path()) == replacing {
            continue;
        }
        let info = item.metadata()?;
        if !info.is_file() {
            continue;
        }
        let expires = info.modified()?;
        if expires <= now || retained.len() >= ENTRIES {
            fs::remove_file(path)?;
            continue;
        }
        used = used
            .checked_add(info.len())
            .ok_or(io::ErrorKind::InvalidData)?;
        retained.push((expires, info.len(), path));
    }
    let slots = ENTRIES - usize::from(replacing.is_some());
    if used > limit || retained.len() > slots {
        retained.sort_unstable_by_key(|entry| entry.0);
        let mut count = retained.len();
        for (_, bytes, path) in retained {
            fs::remove_file(path)?;
            used -= bytes;
            count -= 1;
            if used <= limit && count <= slots {
                break;
            }
        }
    }
    Ok(())
}
