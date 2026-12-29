//! A shard lock serializes admission, replacement and cleanup across processes.
//! Readers need no lock. Only a complete entry is renamed into its final path.

use super::record::{DIGEST, OVERHEAD, checksum};
use super::{Charge, Id, Record};
use std::fmt::Write as _;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
#[cfg(unix)]
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
#[cfg(windows)]
use std::os::windows::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

const ENTRIES: usize = 256;
const TEMP: &str = "incoming.tmp";

pub(super) struct Directory {
    root: PathBuf,
    shards: u64,
    quota: u64,
    max_body: usize,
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

pub(super) fn lock(path: &Path) -> io::Result<File> {
    let mut options = open();
    #[cfg(windows)]
    options.share_mode(0);
    let file = options
        .write(true)
        .create(true)
        .truncate(false)
        .open(path.join("lock"))?;
    #[cfg(unix)]
    {
        use std::os::fd::AsRawFd;
        // SAFETY: The returned File keeps this descriptor and its exclusive
        // advisory lock alive until the caller finishes the directory update.
        if unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(file)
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
        }
    }

    fn shard(&self, id: Id) -> PathBuf {
        self.root
            .join(format!("{:02x}", u64::from(id[0]) % self.shards))
    }

    pub(super) fn buckets(&self) -> impl Iterator<Item = PathBuf> {
        self.root
            .symlink_metadata()
            .ok()
            .filter(|info| info.is_dir())
            .and_then(|_| fs::read_dir(&self.root).ok())
            .into_iter()
            .flatten()
            .flatten()
            .filter(|item| {
                let name = item.file_name();
                let bytes = name.as_encoded_bytes();
                bytes.len() == 2
                    && bytes.iter().all(u8::is_ascii_hexdigit)
                    && item.file_type().is_ok_and(|ty| ty.is_dir())
            })
            .map(|item| item.path())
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

    pub(super) fn write(&self, id: Id, record: &Record) -> Option<()> {
        if record.body.len() > self.max_body {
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
        let _guard = lock(&dir).ok()?;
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
            fs::rename(&temp, target)
        })();
        if result.is_err() {
            let _ = fs::remove_file(temp);
        }
        result.ok()
    }

    pub(super) fn clean(&self, dir: &Path) {
        let index = dir
            .file_name()
            .and_then(|s| s.to_str())
            .and_then(|s| u64::from_str_radix(s, 16).ok());
        if let (Some(index), Ok(_guard)) = (index, lock(dir)) {
            // A smaller disk budget can reduce the number of shards.
            let quota = if index < self.shards { self.quota } else { 0 };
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
