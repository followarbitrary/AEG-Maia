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
fn flock(file: &File, mode: libc::c_int) -> io::Result<()> {
    use std::os::fd::AsRawFd;
    // SAFETY: flock references an open descriptor and never waits.
    if unsafe { libc::flock(file.as_raw_fd(), mode) } == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

/// A shared lock follows the open file description through fork and
/// SCM_RIGHTS. An earlier master may still be draining across several upgrades.
#[cfg(unix)]
pub(crate) fn mark_writer(file: &File) -> io::Result<()> {
    flock(file, libc::LOCK_SH | libc::LOCK_NB)
}

// A master from before mark_writer can outlive several successors. Probe
// for *all* existing write handles, including those inherited by fork.
// The archive namespace is private: no worker opens an archive by name.
#[cfg(target_os = "linux")]
fn check_writers(file: &File) -> io::Result<()> {
    use std::os::fd::AsRawFd;
    // Linux UAPI F_SETSIG is missing from libc on most architectures.
    const F_SETSIG: libc::c_int = 10;
    // Never hold a lease over a compression chunk. Direct any break
    // notification during the probe to a normally ignored signal, not SIGIO.
    for (command, arg) in [
        (F_SETSIG, libc::SIGURG),
        (libc::F_SETLEASE, libc::F_RDLCK),
        (libc::F_SETLEASE, libc::F_UNLCK),
    ] {
        // SAFETY: all three commands take an integer, and file stays open.
        if unsafe { libc::fcntl(file.as_raw_fd(), command, arg) } < 0 {
            return Err(io::Error::last_os_error());
        }
    }
    Ok(())
}

fn busy(error: &io::Error) -> bool {
    #[cfg(windows)]
    if error.raw_os_error() == Some(windows_sys::Win32::Foundation::ERROR_SHARING_VIOLATION as i32)
    {
        return true;
    }
    error.kind() == io::ErrorKind::WouldBlock
}

fn regular(meta: &Metadata) -> bool {
    #[cfg(windows)]
    if meta.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
        return false;
    }
    meta.is_file()
}

fn open_raw(path: &Path, _idle: bool) -> io::Result<File> {
    let mut options = OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_NOCTTY);
    #[cfg(windows)]
    {
        use windows_sys::Win32::Storage::FileSystem::{FILE_SHARE_DELETE, FILE_SHARE_READ};
        options.custom_flags(FILE_FLAG_OPEN_REPARSE_POINT);
        if _idle {
            // Do not archive while any process still has write access.
            options.share_mode(FILE_SHARE_READ | FILE_SHARE_DELETE);
        }
    }
    let file = options.open(path)?;
    if !regular(&file.metadata()?) {
        return Err(io::Error::other("expected a regular log archive"));
    }
    Ok(file)
}

struct IdleArchive {
    file: File,
}

impl IdleArchive {
    fn open(path: &Path) -> io::Result<Self> {
        let file = open_raw(path, true)?;
        #[cfg(unix)]
        flock(&file, libc::LOCK_EX | libc::LOCK_NB)?;
        let archive = Self { file };
        #[cfg(target_os = "linux")]
        if path.extension().is_none_or(|ext| ext != "gz") {
            check_writers(&archive.file)?;
        }
        Ok(archive)
    }
}

#[cfg(unix)]
impl Drop for IdleArchive {
    fn drop(&mut self) {
        // A forked worker may still have our input open when retention
        // cancels compression and immediately reopens the archive.
        let _ = flock(&self.file, libc::LOCK_UN);
    }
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

struct Job {
    raw: PathBuf,
    id: FileId,
    retry: Option<Instant>,
}

/// Waiting jobs own only names and identities. Only the current job has open
/// files. Backpressure must not pin a live log or consume unbounded memory.
#[derive(Default)]
pub(crate) struct Compressor {
    waiting: VecDeque<Job>,
    current: Option<Compression>,
}

impl Compressor {
    const CAPACITY: usize = 32;

    pub(crate) fn enqueue(&mut self, raw: PathBuf, id: FileId) -> bool {
        if self.waiting.len() + usize::from(self.current.is_some()) >= Self::CAPACITY {
            // Keep the uncompressed file. Retention applies independently.
            return false;
        }
        self.waiting.push_back(Job {
            raw,
            id,
            retry: None,
        });
        true
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.current.is_none() && self.waiting.is_empty()
    }

    #[cfg(any(target_os = "linux", windows))]
    pub(crate) fn has_ready(&self, now: Instant) -> bool {
        self.current.is_some() || self.ready_index(now).is_some()
    }

    fn ready_index(&self, now: Instant) -> Option<usize> {
        self.waiting
            .iter()
            .position(|job| job.retry.is_none_or(|at| now >= at))
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn close_in_child(&self, fds: &mut Vec<std::os::fd::RawFd>) {
        if let Some(job) = &self.current {
            fds.extend(job.fds());
        }
    }

    pub(crate) fn step(&mut self) -> io::Result<()> {
        self.step_at(Instant::now())
    }

    fn step_at(&mut self, now: Instant) -> io::Result<()> {
        if self.current.is_none() {
            let Some(index) = self.ready_index(now) else {
                return Ok(());
            };
            let mut job = self.waiting.remove(index).unwrap();
            match Compression::start(&job.raw, job.id) {
                Ok(current) => self.current = Some(current),
                Err(error) if busy(&error) => {
                    // A predecessor may still be draining. Neither pin the
                    // inode nor block later archives behind this writer.
                    job.retry = Some(now + Duration::from_secs(1));
                    self.waiting.push_back(job);
                    return Ok(());
                }
                Err(error) => {
                    return Err(io::Error::new(
                        error.kind(),
                        format!("compress {:?}: {error}", job.raw),
                    ));
                }
            }
        }
        let result = self.current.as_mut().unwrap().step();
        if !matches!(result, Ok(false)) {
            let job = self.current.take().unwrap();
            result.map_err(|e| io::Error::new(e.kind(), format!("compress {:?}: {e}", job.raw)))?;
        }
        Ok(())
    }

    fn expire(&mut self, path: &Path, id: FileId) -> io::Result<()> {
        // Reload may have changed the directory spelling. Drop our lock
        // and partial before the pruner re-opens and revalidates the file.
        let matches = |raw: &Path, expected| expected == id && raw.file_name() == path.file_name();
        if self
            .current
            .as_ref()
            .is_some_and(|job| matches(&job.raw, job.id))
        {
            self.current = None;
        }
        // Keep a delayed job queued if an old writer still holds the raw
        // file. A failed deletion does not make that archive disappear.
        let archive = IdleArchive::open(path)?;
        if file_id(&archive.file)? == id {
            verify_name(&archive.file, path)?;
            fs::remove_file(path)?;
            self.waiting.retain(|job| !matches(&job.raw, job.id));
        }
        Ok(())
    }
}

struct Compression {
    raw: PathBuf,
    id: FileId,
    input: IdleArchive,
    original: Metadata,
    remaining: u64,
    buffer: Box<[u8]>,
    partial: PathBuf,
    output: GzEncoder<File>,
    synced: u64,
}

impl Compression {
    fn start(path: &Path, expected: FileId) -> io::Result<Self> {
        let input = IdleArchive::open(path)?;
        if file_id(&input.file)? != expected {
            return Err(io::Error::other("log archive replaced before compression"));
        }
        let original = input.file.metadata()?;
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
            id: expected,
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
        vec![
            self.input.file.as_raw_fd(),
            self.output.get_ref().as_raw_fd(),
        ]
    }

    fn verify_input(&self) -> io::Result<()> {
        let after = self.input.file.metadata()?;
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
        verify_name(&self.input.file, &self.raw)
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
        self.input.file.read_exact(&mut self.buffer[..n])?;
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

fn archive_timestamp(active: &[u8], name: &[u8]) -> Option<u128> {
    let suffix = name.strip_prefix(active)?.strip_prefix(b".maia-")?;
    let suffix = suffix.strip_suffix(b".gz").unwrap_or(suffix);
    if suffix.len() != 31
        || suffix[20] != b'-'
        || !suffix[..20].iter().all(u8::is_ascii_digit)
        || !suffix[21..].iter().all(u8::is_ascii_digit)
    {
        return None;
    }
    std::str::from_utf8(&suffix[..20]).ok()?.parse().ok()
}

/// Keep the directory cursor between supervisor turns. A raw file and its
/// published gzip can coexist after interruption and count as one cut.
pub(crate) struct Pruner {
    name: OsString,
    entries: fs::ReadDir,
    keep: usize,
    // After a clock rollback even a previous master's archives can sort
    // ahead of new cuts. Exclude future names for this entire scan.
    cutoff_ns: u128,
    newest: BTreeMap<PathBuf, Vec<(PathBuf, FileId)>>,
}

impl Pruner {
    fn now_ns() -> io::Result<u128> {
        use std::time::{SystemTime, UNIX_EPOCH};
        Ok(SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(io::Error::other)?
            .as_nanos())
    }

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
            cutoff_ns: Self::now_ns()?,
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
        // A rollback between batches can invalidate entries already in
        // newest. Leave them for a fresh scan on the next rotation.
        if Self::now_ns()? < self.cutoff_ns {
            return Ok(true);
        }
        let start = Instant::now();
        for _ in 0..128 {
            let Some(entry) = self.entries.next() else {
                return Ok(true);
            };
            if let Err(error) = self.consider(entry?, protected, compressor) {
                // External rotation and other masters can change a directory
                // between batches. A vanished or still-open file isn't fatal.
                if error.kind() != io::ErrorKind::NotFound && !busy(&error) {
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
        let timestamp = archive_timestamp(
            self.name.as_encoded_bytes(),
            entry.file_name().as_encoded_bytes(),
        );
        if timestamp.is_none_or(|ns| ns > self.cutoff_ns) || !regular(&entry.metadata()?) {
            return Ok(());
        }
        let path = entry.path();
        // Count every published cut, even while a writer or compressor
        // holds it. Only deletion needs the exclusive lock and writer probe.
        let file = open_raw(&path, false)?;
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
                compressor.expire(&old, expected)?;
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

    // Other tests can fork while fs::write has the fixture open for writing.
    // On Linux, establish that those copies have closed before testing the
    // first compression or retention attempt. Never retry the operation under test.
    fn write_idle(path: impl AsRef<Path>, data: impl AsRef<[u8]>) {
        let path = path.as_ref();
        fs::write(path, data).unwrap();
        #[cfg(target_os = "linux")]
        if path.extension().is_none_or(|ext| ext != "gz") {
            let file = File::open(path).unwrap();
            let deadline = Instant::now() + Duration::from_secs(3);
            while let Err(error) = check_writers(&file) {
                assert!(
                    busy(&error) && Instant::now() < deadline,
                    "{path:?}: {error}"
                );
                std::thread::yield_now();
            }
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
            write_idle(&raw, "record");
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
            write_idle(dir.path(&format!(".maia-{i:020}-0000000002")), []);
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
        write_idle(&raw, "other");
        assert!(Compression::start(&raw, expected).is_err());
        assert_eq!(fs::read(&raw).unwrap(), b"other");
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn a_writer_from_before_shared_locks_cannot_lose_its_tail() {
        if crate::tests::isolate_lock_test(
            "logging::archive::tests::a_writer_from_before_shared_locks_cannot_lose_its_tail",
        ) {
            return;
        }
        let dir = Dir::new();
        let raw = dir.path(".maia-00000000000000000001-0000000002");
        fs::write(&raw, "first\n").unwrap();
        let mut old = OpenOptions::new().append(true).open(&raw).unwrap();
        let mut queue = Compressor::default();
        assert!(queue.enqueue(raw.clone(), id(&raw)));
        queue.step().unwrap();
        let mut pruner = Pruner::start(&dir.path(""), 0).unwrap();
        while !pruner.step(&[], &mut queue).unwrap() {}
        assert!(raw.exists());
        assert!(!queue.is_empty());

        // Draining this archive must not stall work on another one.
        let next = dir.path(".next");
        fs::write(&next, "second\n").unwrap();
        assert!(queue.enqueue(next.clone(), id(&next)));
        queue.step().unwrap();
        assert!(dir.path(".next.gz").exists());
        old.write_all(b"last\n").unwrap();
        drop(old);
        let retry = Instant::now() + Duration::from_secs(2);
        assert!(queue.has_ready(retry));
        queue.step_at(retry).unwrap();
        assert!(queue.is_empty());
        let mut records = String::new();
        GzDecoder::new(File::open(dir.path(".maia-00000000000000000001-0000000002.gz")).unwrap())
            .read_to_string(&mut records)
            .unwrap();
        assert_eq!(records, "first\nlast\n");
        assert!(!raw.exists());
    }

    #[test]
    #[cfg(unix)]
    fn expiring_a_compression_does_not_wait_for_inherited_input_descriptors() {
        let dir = Dir::new();
        let raw = dir.path(".maia-00000000000000000001-0000000002");
        write_idle(&raw, vec![0; 128 * 1024]);
        let expected = id(&raw);
        let mut queue = Compressor::default();
        assert!(queue.enqueue(raw.clone(), expected));
        queue.step().unwrap();
        // A worker forked between chunks may not have closed its copy yet.
        let job = queue.current.as_ref().unwrap();
        let inherited = job.input.file.try_clone().unwrap();
        let partial = job.partial.clone();
        assert!(partial.exists());
        queue.expire(&raw, expected).unwrap();
        assert!(queue.is_empty());
        assert!(!raw.exists());
        assert!(!partial.exists());
        drop(inherited);
    }

    #[test]
    #[cfg(unix)]
    fn an_inherited_writer_prevents_compression_and_pruning() {
        if crate::tests::isolate_lock_test(
            "logging::archive::tests::an_inherited_writer_prevents_compression_and_pruning",
        ) {
            return;
        }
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
        write_idle(&raw, &bytes);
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
        write_idle(&raw, &bytes);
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
    fn pruning_excludes_future_cuts_until_the_clock_catches_up() {
        let dir = Dir::new();
        let active = dir.path("");
        let archive = |ns: u128, ext: &str| dir.path(&format!(".maia-{ns:020}-0000000002{ext}"));
        let old = archive(100, ".gz");
        let current = archive(200, "");
        let future = [archive(300, ""), archive(300, ".gz"), archive(400, ".gz")];
        for path in [&old, &current].into_iter().chain(&future) {
            write_idle(path, "record");
        }

        // A scan after rollback must keep the cut exactly at its start,
        // even with multiple later timestamps left by a previous process.
        let mut scan = Pruner::start(&active, 1).unwrap();
        scan.cutoff_ns = 200;
        while !scan.step(&[], &mut Compressor::default()).unwrap() {}
        assert!(!old.exists());
        assert!(current.exists());
        assert!(future.iter().all(|path| path.exists()));

        // At the next scan the raw and published copy at 300 count once.
        prune(&active, 2, &[]).unwrap();
        assert!(!current.exists());
        assert!(future.iter().all(|path| path.exists()));
        prune(&active, 1, &[]).unwrap();
        assert!(!future[0].exists());
        assert!(!future[1].exists());
        assert!(future[2].exists());
    }

    #[test]
    fn a_scan_started_before_a_clock_rollback_stops_pruning() {
        let dir = Dir::new();
        let active = dir.path("");
        let old = dir.path(".maia-00000000000000000300-0000000002");
        let current = dir.path(".maia-00000000000000000200-0000000002");
        fs::write(&old, "before rollback").unwrap();
        fs::write(&current, "after rollback").unwrap();
        let mut scan = Pruner::start(&active, 1).unwrap();
        scan.cutoff_ns = u128::MAX;
        assert!(scan.step(&[], &mut Compressor::default()).unwrap());
        assert!(old.exists());
        assert!(current.exists());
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
        write_idle(&raw, "original");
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
            write_idle(&raw, "initial");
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
        write_idle(&raw, "raw");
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
            write_idle(path, "archive");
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
