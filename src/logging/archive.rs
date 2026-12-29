//! Incremental archival for the single-threaded master. Only start after
//! every writer has released the rotated file.
use flate2::write::GzEncoder;
use std::{
    collections::{BTreeMap, VecDeque},
    ffi::OsString,
    fs::{self, File, Metadata, OpenOptions},
    io::{self, Read, Seek, Write},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

#[cfg(unix)]
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
#[cfg(windows)]
use std::os::windows::fs::{MetadataExt, OpenOptionsExt};
#[cfg(windows)]
use windows_sys::Win32::Storage::FileSystem::{
    FILE_ATTRIBUTE_REPARSE_POINT, FILE_FLAG_OPEN_REPARSE_POINT,
};

#[cfg(unix)]
pub(crate) type FileId = (u64, u64);
#[cfg(windows)]
pub(crate) type FileId = crate::platform::windows::FileId;

#[cfg(unix)]
pub(crate) fn file_id(file: &File) -> io::Result<FileId> {
    let meta = file.metadata()?;
    Ok((meta.dev(), meta.ino()))
}

#[cfg(windows)]
pub(crate) use crate::platform::windows::file_id;

#[cfg(unix)]
fn lock(file: &File, mode: libc::c_int) -> io::Result<()> {
    use std::os::fd::AsRawFd;
    // SAFETY: flock references an open descriptor and never waits.
    if unsafe { libc::flock(file.as_raw_fd(), mode | libc::LOCK_NB) } == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

/// A shared lock follows the open file description through fork and
/// SCM_RIGHTS. An earlier master may still be draining across several upgrades.
#[cfg(unix)]
pub(crate) fn mark_writer(file: &File) -> io::Result<()> {
    lock(file, libc::LOCK_SH)
}

fn regular(meta: &Metadata) -> bool {
    #[cfg(windows)]
    if meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
        return false;
    }
    meta.is_file()
}

fn open_raw(path: &Path, idle: bool) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_NOCTTY);
    #[cfg(windows)]
    {
        use windows_sys::Win32::Storage::FileSystem::{FILE_SHARE_DELETE, FILE_SHARE_READ};
        options.custom_flags(FILE_FLAG_OPEN_REPARSE_POINT);
        if idle {
            // Do not archive while any process still has write access.
            options.share_mode(FILE_SHARE_READ | FILE_SHARE_DELETE);
        }
    }
    let file = options.open(path)?;
    #[cfg(unix)]
    if idle {
        lock(&file, libc::LOCK_EX)?;
    }
    if !regular(&file.metadata()?) {
        return Err(io::Error::other("expected a regular log archive"));
    }
    Ok(file)
}

pub(crate) fn verify_name(file: &File, path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    let same = {
        let opened = file.metadata()?;
        let named = fs::symlink_metadata(path)?;
        regular(&named) && opened.dev() == named.dev() && opened.ino() == named.ino()
    };
    #[cfg(windows)]
    let same = { file_id(file)? == file_id(&open_raw(path, false)?)? };
    if !same {
        return Err(io::Error::other("log archive name was replaced"));
    }
    Ok(())
}

/// The FIFO owns only names and identities. Only its head can have open
/// files. Backpressure must not pin a live log or consume unbounded memory.
#[derive(Default)]
pub(crate) struct Compressor {
    waiting: VecDeque<(PathBuf, FileId)>,
    current: Option<Compression>,
}

impl Compressor {
    const CAPACITY: usize = 32;

    pub(crate) fn enqueue(&mut self, raw: PathBuf, id: FileId) -> bool {
        if self.waiting.len() >= Self::CAPACITY {
            // Keep the uncompressed file. Retention applies independently.
            return false;
        }
        self.waiting.push_back((raw, id));
        true
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.waiting.is_empty()
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn close_in_child(&self, fds: &mut Vec<std::os::fd::RawFd>) {
        if let Some(job) = &self.current {
            fds.extend(job.fds());
        }
    }

    pub(crate) fn step(&mut self) -> io::Result<()> {
        let Some((path, id)) = self.waiting.front() else {
            return Ok(());
        };
        let result = (|| {
            if self.current.is_none() {
                self.current = Some(Compression::start(path, *id)?);
            }
            self.current.as_mut().unwrap().step()
        })();
        if !matches!(result, Ok(false)) {
            self.current = None;
            let (path, _) = self.waiting.pop_front().unwrap();
            result.map_err(|e| io::Error::new(e.kind(), format!("compress {path:?}: {e}")))?;
        }
        Ok(())
    }

    fn owns(&self, path: &Path) -> bool {
        self.current.as_ref().is_some_and(|job| job.raw == path)
    }

    fn cancel(&mut self, path: &Path, id: FileId) {
        if let Some(index) = self.waiting.iter().position(|(p, i)| *i == id && p == path) {
            if index == 0 {
                // Drop the exclusive input lock and remove only our .part
                // before the pruner re-opens and revalidates the raw file.
                self.current = None;
            }
            self.waiting.remove(index);
        }
    }
}

struct Compression {
    raw: PathBuf,
    input: File,
    original: Metadata,
    remaining: u64,
    buffer: Box<[u8]>,
    partial: PathBuf,
    output: GzEncoder<File>,
    synced: u64,
}

impl Compression {
    fn start(path: &Path, expected: FileId) -> io::Result<Self> {
        let input = open_raw(path, true)?;
        if file_id(&input)? != expected {
            return Err(io::Error::other("log archive replaced before compression"));
        }
        let original = input.metadata()?;
        let mut partial = path.as_os_str().to_owned();
        partial.push(".gz.part");
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        options.mode(0o600);
        #[cfg(windows)]
        {
            use windows_sys::Win32::Storage::FileSystem::{FILE_SHARE_DELETE, FILE_SHARE_READ};
            options.share_mode(FILE_SHARE_READ | FILE_SHARE_DELETE);
        }
        let file = options.open(&partial)?;
        Ok(Self {
            raw: path.to_owned(),
            input,
            remaining: original.len(),
            buffer: vec![0; original.len().min(64 * 1024) as usize].into_boxed_slice(),
            original,
            partial: partial.into(),
            output: GzEncoder::new(file, flate2::Compression::fast()),
            synced: 0,
        })
    }

    #[cfg(target_os = "linux")]
    fn fds(&self) -> Vec<std::os::fd::RawFd> {
        use std::os::fd::AsRawFd;
        vec![self.input.as_raw_fd(), self.output.get_ref().as_raw_fd()]
    }

    fn verify_input(&self) -> io::Result<()> {
        let after = self.input.metadata()?;
        #[cfg(unix)]
        let changed = (after.ctime(), after.ctime_nsec())
            != (self.original.ctime(), self.original.ctime_nsec());
        #[cfg(windows)]
        let changed = false;
        if changed
            || after.len() != self.original.len()
            || after.modified()? != self.original.modified()?
        {
            return Err(io::Error::other("log archive changed while compressing"));
        }
        verify_name(&self.input, &self.raw)
    }

    // An external truncate keeps the inode but leaves our file position
    // beyond EOF. A later write would silently fill the gap with zeroes.
    fn check_output(&mut self, finished: bool) -> io::Result<()> {
        let file = self.output.get_mut();
        let written = file.stream_position()?;
        if written != file.metadata()?.len() {
            return Err(io::Error::other("partial gzip changed during compression"));
        }
        // Spread writeback across large archives, and catch delayed write
        // errors before removing the original. The scheduler charges sync
        // time to this chunk just like compression and read time.
        if finished || written.saturating_sub(self.synced) >= 4 * 1024 * 1024 {
            file.sync_data()?;
            self.synced = written;
        }
        Ok(())
    }

    /// Compress at most one chunk per supervision turn. Bound reads by the
    /// original length so even an unexpected appender cannot keep us busy.
    fn step(&mut self) -> io::Result<bool> {
        self.check_output(false)?;
        let n = self.remaining.min(self.buffer.len() as u64) as usize;
        self.input.read_exact(&mut self.buffer[..n])?;
        self.output.write_all(&self.buffer[..n])?;
        self.remaining -= n as u64;
        if self.remaining > 0 {
            return Ok(false);
        }
        self.output.try_finish()?;
        self.check_output(true)?;
        self.verify_input()?;
        verify_name(self.output.get_ref(), &self.partial)?;
        let gzip = self.partial.with_extension("");
        // A hard link publishes the finished stream without overwriting a
        // competing archive. Unsupported filesystems retain the plain file.
        fs::hard_link(&self.partial, &gzip)?;
        verify_name(self.output.get_ref(), &gzip)?;
        self.verify_input()?;
        fs::remove_file(&self.raw)?;
        Ok(true)
    }
}

impl Drop for Compression {
    fn drop(&mut self) {
        if verify_name(self.output.get_ref(), &self.partial).is_ok() {
            let _ = fs::remove_file(&self.partial);
        }
    }
}

fn archive_name(active: &[u8], name: &[u8]) -> bool {
    let Some(suffix) = name
        .strip_prefix(active)
        .and_then(|s| s.strip_prefix(b".maia-"))
    else {
        return false;
    };
    let suffix = suffix.strip_suffix(b".gz").unwrap_or(suffix);
    suffix.len() == 31
        && suffix[20] == b'-'
        && suffix[..20].iter().all(u8::is_ascii_digit)
        && suffix[21..].iter().all(u8::is_ascii_digit)
}

/// Keep the directory cursor between supervisor turns. The fixed-width
/// timestamp and PID sort chronologically within each log. A raw file and
/// its published gzip can coexist after interruption and count as one cut.
pub(crate) struct Pruner {
    name: OsString,
    entries: fs::ReadDir,
    keep: usize,
    newest: BTreeMap<PathBuf, Vec<(PathBuf, FileId)>>,
}

impl Pruner {
    pub(crate) fn start(active: &Path, keep: u32) -> io::Result<Self> {
        let name = active
            .file_name()
            .ok_or_else(|| io::Error::other("missing log name"))?;
        let parent = active
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        Ok(Self {
            name: name.to_owned(),
            entries: fs::read_dir(parent)?,
            keep: keep as usize,
            newest: BTreeMap::new(),
        })
    }

    pub(crate) fn step(
        &mut self,
        protected: &[FileId],
        compressor: &mut Compressor,
    ) -> io::Result<bool> {
        let start = Instant::now();
        for _ in 0..128 {
            let Some(entry) = self.entries.next() else {
                return Ok(true);
            };
            if let Err(error) = self.consider(entry?, protected, compressor) {
                // External rotation and other masters can change a directory
                // between batches. A vanished or still-open file isn't fatal.
                if !matches!(
                    error.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::WouldBlock
                ) {
                    #[cfg(windows)]
                    if error.raw_os_error()
                        == Some(windows_sys::Win32::Foundation::ERROR_SHARING_VIOLATION as i32)
                    {
                        continue;
                    }
                    return Err(error);
                }
            }
            if start.elapsed() >= Duration::from_micros(500) {
                break;
            }
        }
        Ok(false)
    }

    fn consider(
        &mut self,
        entry: fs::DirEntry,
        protected: &[FileId],
        compressor: &mut Compressor,
    ) -> io::Result<()> {
        if !archive_name(
            self.name.as_encoded_bytes(),
            entry.file_name().as_encoded_bytes(),
        ) || !regular(&entry.metadata()?)
        {
            return Ok(());
        }
        let path = entry.path();
        // Count our own in-progress raw file even while the compressor
        // holds its exclusive lock. All deletions still require a fresh lock.
        let file = open_raw(&path, !compressor.owns(&path))?;
        let id = file_id(&file)?;
        if protected.contains(&id) {
            return Ok(());
        }
        drop(file);
        let key = if path.extension().is_some_and(|ext| ext == "gz") {
            path.with_extension("")
        } else {
            path.clone()
        };
        self.newest.entry(key).or_default().push((path, id));
        if self.newest.len() > self.keep {
            let (_, expired) = self.newest.pop_first().unwrap();
            for (old, expected) in expired {
                if protected.contains(&expected) {
                    continue;
                }
                compressor.cancel(&old, expected);
                let file = open_raw(&old, true)?;
                if file_id(&file)? == expected {
                    verify_name(&file, &old)?;
                    fs::remove_file(old)?;
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::read::GzDecoder;
    use std::fs;
    use std::io::Read;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    struct Dir(PathBuf);

    impl Dir {
        fn new() -> Self {
            static SERIAL: AtomicU64 = AtomicU64::new(0);
            let path = std::env::temp_dir().join(format!(
                "maia-archive-{}-{}",
                std::process::id(),
                SERIAL.fetch_add(1, Ordering::Relaxed)
            ));
            fs::create_dir(&path).unwrap();
            Self(path)
        }

        fn path(&self, suffix: &str) -> PathBuf {
            self.0.join(format!("access.log{suffix}"))
        }
    }

    impl Drop for Dir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn prune(active: &Path, keep: u32, protected: &[FileId]) -> io::Result<()> {
        let mut job = Pruner::start(active, keep)?;
        while !job.step(protected, &mut Compressor::default())? {}
        Ok(())
    }

    #[test]
    fn bounded_compression_queue_leaves_overflow_as_plain_logs() {
        let dir = Dir::new();
        let mut queue = Compressor::default();
        let mut paths = Vec::new();
        for i in 0..=Compressor::CAPACITY {
            let raw = dir.path(&format!(".maia-{i:020}-0000000002"));
            fs::write(&raw, "record").unwrap();
            assert_eq!(
                queue.enqueue(raw.clone(), id(&raw)),
                i < Compressor::CAPACITY
            );
            paths.push(raw);
        }
        let mut pruner = Pruner::start(&dir.path(""), 2).unwrap();
        while !pruner.step(&[], &mut queue).unwrap() {}
        assert_eq!(queue.waiting.len(), 1);
        queue.step().unwrap();
        assert!(queue.is_empty());
        assert!(
            fs::read_dir(&dir.0).unwrap().any(|e| e
                .unwrap()
                .path()
                .extension()
                .is_some_and(|ext| ext == "gz"))
        );
        assert_eq!(fs::read(paths.last().unwrap()).unwrap(), b"record");
    }

    #[test]
    fn large_directories_are_scanned_across_turns() {
        let dir = Dir::new();
        for i in 0..300 {
            fs::write(dir.path(&format!(".maia-{i:020}-0000000002")), []).unwrap();
        }
        let mut job = Pruner::start(&dir.path(""), 3).unwrap();
        assert!(!job.step(&[], &mut Compressor::default()).unwrap());
        assert!(!job.step(&[], &mut Compressor::default()).unwrap());
        while !job.step(&[], &mut Compressor::default()).unwrap() {}
        assert_eq!(fs::read_dir(&dir.0).unwrap().count(), 3);
        for i in 297..300 {
            assert!(dir.path(&format!(".maia-{i:020}-0000000002")).exists());
        }
    }

    fn id(path: &Path) -> FileId {
        file_id(&File::open(path).unwrap()).unwrap()
    }

    #[test]
    fn rejects_an_archive_replaced_while_workers_were_switching() {
        let dir = Dir::new();
        let raw = dir.path("");
        fs::write(&raw, "original").unwrap();
        let expected = id(&raw);
        fs::rename(&raw, dir.path(".moved")).unwrap();
        fs::write(&raw, "other").unwrap();
        assert!(Compression::start(&raw, expected).is_err());
        assert_eq!(fs::read(&raw).unwrap(), b"other");
    }

    #[test]
    #[cfg(unix)]
    fn an_inherited_writer_prevents_compression_and_pruning() {
        let dir = Dir::new();
        let raw = dir.path(".maia-00000000000000000001-0000000002");
        fs::write(&raw, "original").unwrap();
        let writer = OpenOptions::new().append(true).open(&raw).unwrap();
        mark_writer(&writer).unwrap();
        let inherited = writer.try_clone().unwrap();
        drop(writer);
        assert!(Compression::start(&raw, id(&raw)).is_err());
        prune(&dir.path(""), 0, &[]).unwrap();
        assert!(raw.exists());
        drop(inherited);
        prune(&dir.path(""), 0, &[id(&raw)]).unwrap();
        assert!(raw.exists());
        finish(&mut Compression::start(&raw, id(&raw)).unwrap()).unwrap();
    }

    fn finish(job: &mut Compression) -> io::Result<()> {
        for _ in 0..64 {
            if job.step()? {
                return Ok(());
            }
        }
        panic!("archive failed to make progress");
    }

    #[test]
    fn gzip_is_incremental_and_only_publishes_a_complete_stream() {
        let dir = Dir::new();
        let raw = dir.path("");
        let bytes = b"test log\n".repeat(65536);
        fs::write(&raw, &bytes).unwrap();
        let mut job = Compression::start(&raw, id(&raw)).unwrap();
        for _ in 0..4 {
            assert!(!job.step().unwrap());
            assert!(raw.exists());
            assert!(!dir.path(".gz").exists());
        }
        finish(&mut job).unwrap();
        drop(job);
        let mut decoded = Vec::new();
        GzDecoder::new(fs::File::open(dir.path(".gz")).unwrap())
            .read_to_end(&mut decoded)
            .unwrap();
        assert_eq!(decoded, bytes);
        assert!(!raw.exists());
        assert!(!dir.path(".gz.part").exists());
    }

    #[test]
    fn truncating_the_partial_stream_preserves_the_original() {
        let dir = Dir::new();
        let raw = dir.path("");
        let bytes = b"test log\n".repeat(65536);
        fs::write(&raw, &bytes).unwrap();
        let mut job = Compression::start(&raw, id(&raw)).unwrap();
        assert!(!job.step().unwrap());
        let part = dir.path(".gz.part");
        assert!(part.metadata().unwrap().len() > 0);
        // A copytruncate-style operation preserves the inode.
        if fs::write(&part, []).is_ok() {
            assert!(finish(&mut job).is_err());
        }
        drop(job);
        assert_eq!(fs::read(&raw).unwrap(), bytes);
        assert!(!dir.path(".gz").exists());
        assert!(!part.exists());
    }

    #[test]
    fn pruning_does_not_count_an_unremoved_raw_copy_twice() {
        let dir = Dir::new();
        let first = dir.path(".maia-00000000000000000001-0000000002");
        let second = dir.path(".maia-00000000000000000002-0000000002");
        fs::write(&first, "first").unwrap();
        fs::write(&second, "second").unwrap();
        fs::write(
            dir.path(".maia-00000000000000000002-0000000002.gz"),
            "second",
        )
        .unwrap();
        prune(&dir.path(""), 2, &[]).unwrap();
        assert!(first.exists());
        assert!(second.exists());
    }

    #[test]
    fn dropping_or_losing_a_publication_race_preserves_the_original() {
        let dir = Dir::new();
        let raw = dir.path("");
        fs::write(&raw, "original").unwrap();
        let partial = dir.path(".gz.part");
        let job = Compression::start(&raw, id(&raw)).unwrap();
        assert!(partial.exists());
        assert!(Compression::start(&raw, id(&raw)).is_err());
        drop(job);
        assert!(!partial.exists());
        let mut job = Compression::start(&raw, id(&raw)).unwrap();
        fs::write(dir.path(".gz"), "winner").unwrap();
        assert!(finish(&mut job).is_err());
        drop(job);
        assert_eq!(fs::read(&raw).unwrap(), b"original");
        assert_eq!(fs::read(dir.path(".gz")).unwrap(), b"winner");
        assert!(!partial.exists());
    }

    #[test]
    fn changing_or_replacing_the_input_or_partial_cancels_publication() {
        for case in ["modified", "replaced", "partial"] {
            let dir = Dir::new();
            let raw = dir.path("");
            let part = dir.path(".gz.part");
            fs::write(&raw, "initial").unwrap();
            let mut job = Compression::start(&raw, id(&raw)).unwrap();
            match case {
                #[cfg(unix)]
                "modified" => fs::write(&raw, "modified").unwrap(),
                #[cfg(windows)]
                "modified" => {
                    // The reader withholds FILE_SHARE_WRITE, so the OS
                    // refuses an in-place change before it can happen.
                    assert!(fs::write(&raw, "modified").is_err());
                    drop(job);
                    assert_eq!(fs::read(&raw).unwrap(), b"initial");
                    assert!(!part.exists());
                    continue;
                }
                "replaced" => {
                    fs::rename(&raw, dir.path(".old")).unwrap();
                    fs::write(&raw, "changed").unwrap();
                }
                _ => {
                    fs::rename(&part, dir.path(".old")).unwrap();
                    fs::write(&part, "foreign").unwrap();
                }
            }
            let expected = fs::read(&raw).unwrap();
            assert!(finish(&mut job).is_err(), "{case}");
            drop(job);
            assert_eq!(fs::read(&raw).unwrap(), expected);
            assert!(!dir.path(".gz").exists());
            if case == "partial" {
                assert_eq!(fs::read(part).unwrap(), b"foreign");
            } else {
                assert!(!part.exists());
            }
        }
    }

    #[cfg(unix)]
    #[test]
    fn archives_never_follow_log_or_output_symlinks() {
        use std::os::unix::fs::symlink;
        let dir = Dir::new();
        let raw = dir.path("");
        let other = dir.path(".other");
        fs::write(&other, "other").unwrap();
        symlink(&other, &raw).unwrap();
        assert!(Compression::start(&raw, id(&raw)).is_err());
        fs::remove_file(&raw).unwrap();
        fs::write(&raw, "raw").unwrap();
        symlink(&other, dir.path(".gz.part")).unwrap();
        assert!(Compression::start(&raw, id(&raw)).is_err());
        fs::remove_file(dir.path(".gz.part")).unwrap();
        let mut job = Compression::start(&raw, id(&raw)).unwrap();
        symlink(&other, dir.path(".gz")).unwrap();
        assert!(finish(&mut job).is_err());
        drop(job);
        assert_eq!(fs::read(&raw).unwrap(), b"raw");
        assert_eq!(fs::read(other).unwrap(), b"other");
        assert!(dir.path(".gz").is_symlink());
    }

    #[test]
    fn prune_keeps_the_newest_raw_and_gzip_archives_by_exact_name() {
        let dir = Dir::new();
        let active = dir.path("");
        let archive =
            |time: u64, suffix: &str| dir.path(&format!(".maia-{time:020}-0000000123{suffix}"));
        for path in [archive(3, ".gz"), archive(2, ""), archive(1, ".gz")] {
            fs::write(path, "archive").unwrap();
        }
        let preserve = [
            active.clone(),
            archive(0, ".gz.part"),
            archive(0, ".gz.gz"),
            dir.path(".maia-00000000000000000000-0000000foo"),
            dir.path(".maia-0000000000000000000a-0000000000"),
            dir.path(".maia-0000000000000000000-0000000000"),
            dir.path(".maia-00000000000000000000-000000000"),
            dir.path(".1.maia-00000000000000000000-0000000000"),
        ];
        for item in &preserve {
            fs::write(item, "keep").unwrap();
        }
        fs::create_dir(archive(4, "")).unwrap();
        #[cfg(unix)]
        std::os::unix::fs::symlink(&active, archive(5, "")).unwrap();
        prune(&active, 2, &[]).unwrap();
        assert!(!archive(1, ".gz").exists());
        assert!(archive(2, "").exists());
        assert!(archive(3, ".gz").exists());
        prune(&active, 0, &[]).unwrap();
        assert!(!archive(2, "").exists());
        assert!(!archive(3, ".gz").exists());
        for item in preserve {
            assert_eq!(fs::read(item).unwrap(), b"keep");
        }
        assert!(archive(4, "").is_dir());
        #[cfg(unix)]
        assert!(archive(5, "").is_symlink());
    }
}
