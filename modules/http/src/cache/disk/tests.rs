use super::*;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;
use std::task::Wake;

struct Dir(PathBuf);

impl Dir {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "maia-disk-{}-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
            NEXT.fetch_add(1, Ordering::Relaxed),
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn file(&self, key: u8) -> PathBuf {
        self.0
            .join("maia-v1/00")
            .join(format!("{}.maia", format!("{key:02x}").repeat(32)))
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct Signal(mpsc::Sender<()>);

impl Wake for Signal {
    fn wake(self: Arc<Self>) {
        let _ = self.0.send(());
    }
}

fn read(disk: &Disk, key: u8) -> Option<Record> {
    let mut job = disk.read([key; 32]).expect("queue should have capacity");
    let (tx, rx) = mpsc::channel();
    let waker = Waker::from(Arc::new(Signal(tx)));
    if let Poll::Ready(value) = job.poll(&waker) {
        return value;
    }
    rx.recv_timeout(Duration::from_secs(3))
        .expect("wake on completion");
    let Poll::Ready(value) = job.poll(&waker) else {
        panic!("wake before completion");
    };
    value
}

fn entry(body: &[u8]) -> Record {
    Record {
        headers: vec![Header {
            name: "Vary".into(),
            value: "Accept-Encoding".into(),
        }],
        body: Arc::from(body),
        stored: SystemTime::now() - Duration::from_secs(10),
        age: Duration::from_millis(1734),
        lifetime: Duration::from_secs(5),
        retention: Duration::from_secs(60),
    }
}

#[test]
fn a_second_cache_recovers_the_original_age_and_stale_window() {
    let dir = Dir::new();
    let first = Disk::new(&dir.0, 4096, 1024);
    let second = Disk::new(&dir.0, 4096, 1024);
    let entry = entry(b"hello");
    let stored = entry.stored;
    first.write([1; 32], entry);
    let cached = read(&second, 1).unwrap();
    assert_eq!(cached.body.as_ref(), b"hello");
    assert_eq!(cached.headers[0].value, "Accept-Encoding");
    assert_eq!(cached.stored, stored);
    assert_eq!(cached.age, Duration::from_millis(1734));
    assert_eq!(cached.lifetime, Duration::from_secs(5));
    assert_eq!(cached.retention, Duration::from_secs(60));
    assert!(read(&second, 2).is_none());
}

#[test]
fn corrupt_truncated_oversized_and_swapped_records_are_misses() {
    let dir = Dir::new();
    let disk = Disk::new(&dir.0, 4096, 1024);
    disk.write([1; 32], entry(b"first"));
    assert!(read(&disk, 1).is_some());
    assert!(read(&Disk::new(&dir.0, 4096, 4), 1).is_none());
    let file = dir.file(1);
    fs::copy(&file, dir.file(2)).unwrap();
    assert!(read(&disk, 2).is_none());
    let mut bytes = fs::read(&file).unwrap();
    bytes[10] ^= 1;
    fs::write(&file, bytes).unwrap();
    assert!(read(&disk, 1).is_none());
    for bytes in [vec![], vec![1; 32], vec![1; 20000]] {
        fs::write(&file, bytes).unwrap();
        assert!(read(&disk, 1).is_none());
    }
}

#[test]
fn capacity_applies_to_the_directory_and_only_complete_responses_are_replaced() {
    let dir = Dir::new();
    let first = Disk::new(&dir.0, 160, 40);
    let other = Disk::new(&dir.0, 160, 40);
    first.write([1; 32], entry(b"first"));
    assert!(read(&first, 1).is_some());
    other.write([2; 32], entry(b"second"));
    assert_eq!(read(&other, 2).unwrap().body.as_ref(), b"second");
    assert!(!dir.file(1).exists());
    first.write([2; 32], entry(&[7; 41]));
    assert_eq!(read(&other, 2).unwrap().body.as_ref(), b"second");
    first.write([2; 32], entry(b"last"));
    assert_eq!(read(&other, 2).unwrap().body.as_ref(), b"last");
}

#[test]
fn a_lost_lease_before_rename_preserves_the_replacement_record() {
    let dir = Dir::new();
    let directory = Directory::new(&dir.0, 4096, 1024);
    let id = [1; 32];
    directory.write(id, &entry(b"new")).unwrap();
    let temp = dir.file(1).with_file_name("incoming.tmp");
    let mut staged = false;
    let result = directory.write_if_current(id, &entry(b"old"), || {
        staged |= temp.exists();
        !staged
    });
    assert!(staged);
    assert!(result.is_none());
    assert!(!temp.exists());
    assert_eq!(directory.read(id).unwrap().0.body.as_ref(), b"new");
}

#[test]
fn a_reload_cannot_spend_the_directory_budget_under_two_shard_layouts() {
    const MIB: usize = 1024 * 1024;
    let dir = Dir::new();
    let old = Directory::new(&dir.0, MIB as u64, MIB);
    let current = Directory::new(&dir.0, MIB as u64, 64 * 1024);
    let large = entry(&vec![1; 900 * 1024]);
    let small = entry(&vec![2; 60 * 1024]);
    old.write([0; 32], &large).unwrap();
    for key in 1..=3 {
        current.write([key; 32], &small).unwrap();
    }
    // The old writer used a single shard. A new layout reserves space in
    // other shards, so the old object must go before the periodic sweep.
    assert!(old.read([0; 32]).is_none());
    assert!(old.write([0; 32], &large).is_none());
    for bucket in old.buckets() {
        old.clean(&bucket);
    }
    for key in 1..=3 {
        assert!(current.read([key; 32]).is_some());
    }
}

#[test]
fn layout_change_waits_for_previous_shard_owners_without_blocking() {
    let dir = Dir::new();
    let old = Directory::new(&dir.0, 1 << 20, 4096);
    let current = Directory::new(&dir.0, 256, 128);
    old.write([7; 32], &entry(&[1; 256])).unwrap();
    let shard = directory::lock(&dir.0.join("maia-v1/07")).unwrap();
    assert!(current.write([0; 32], &entry(b"new")).is_none());
    assert!(old.read([7; 32]).is_some());
    drop(shard);
    current.write([0; 32], &entry(b"new")).unwrap();
    assert!(old.read([7; 32]).is_none());
}

fn worker(generation: u64) -> crate::ExchangeContext {
    let mut worker = crate::ExchangeContext::new(
        aeg_maia::net::Connector::new(),
        aeg_maia::timer::TimerService::new(),
        &crate::HttpConfig::default(),
    );
    worker.cache_generation = generation;
    worker
}

#[test]
fn a_cold_old_worker_cannot_revert_the_new_budget() {
    let dir = Dir::new();
    let old = Disk::new(&dir.0, 1 << 20, 4096);
    old.start(&worker(1));
    let current = Disk::new(&dir.0, 256, 128);
    current.start(&worker(2));
    current.directory.write([0; 32], &entry(b"new")).unwrap();
    // This is the previous generation's first attempt to use the directory.
    assert!(old.directory.write([7; 32], &entry(&[1; 256])).is_none());
    current.directory.write([1; 32], &entry(b"later")).unwrap();
    assert!(current.directory.read([1; 32]).is_some());
}

#[test]
fn standalone_routers_can_change_layout_and_reclaim_inactive_shards() {
    let dir = Dir::new();
    let old = Directory::new(&dir.0, 1 << 20, 4096);
    let current = Directory::new(&dir.0, 256, 128);
    old.bind(&worker(0));
    current.bind(&worker(0));
    old.write([7; 32], &entry(&[1; 256])).unwrap();
    current.write([0; 32], &entry(b"new")).unwrap();
    assert!(old.read([7; 32]).is_none());
    assert!(current.read([0; 32]).is_some());
}

#[test]
fn expired_records_future_timestamps_and_unusable_paths_are_misses() {
    let dir = Dir::new();
    let disk = Disk::new(&dir.0, 4096, 1024);
    let now = SystemTime::now();
    let offset = Duration::from_secs(100);
    for stored in [now + offset, now - offset] {
        let mut stale = entry(b"expired");
        stale.stored = stored;
        disk.write([1; 32], stale);
        assert!(read(&disk, 1).is_none());
    }
    let path = dir.0.join("file");
    fs::write(&path, b"preserve").unwrap();
    let unavailable = Disk::new(&path, 4096, 1024);
    unavailable.write([1; 32], entry(b"hi"));
    assert!(read(&unavailable, 1).is_none());
    assert_eq!(fs::read(path).unwrap(), b"preserve");
}

#[test]
fn periodic_maintenance_removes_expired_records_orphans_and_obsolete_shards() {
    let dir = Dir::new();
    let disk = Disk::new(&dir.0, 4096, 1024);
    disk.write([1; 32], entry(b"first"));
    disk.write([2; 32], entry(b"second"));
    assert!(read(&disk, 1).is_some());
    let path = dir.file(1);
    let shard = path.parent().unwrap();
    std::fs::File::options()
        .write(true)
        .open(&path)
        .unwrap()
        .set_modified(SystemTime::now() - Duration::from_secs(3))
        .unwrap();
    fs::write(shard.join("incoming.tmp"), b"partial").unwrap();
    fs::write(shard.join("other.maia"), b"preserve").unwrap();
    let old = shard.with_file_name("ff");
    fs::create_dir(&old).unwrap();
    let previous = old.join(path.file_name().unwrap());
    fs::copy(dir.file(2), &previous).unwrap();
    // No request drives this consumer. It must still sweep the directory.
    let (sender, receiver) = mpsc::sync_channel(1);
    let routes = Arc::new(Mutex::new(vec![Arc::downgrade(&disk.directory)]));
    let cleaner =
        std::thread::spawn(move || Pool::run(receiver, routes, Duration::from_millis(10)));
    let deadline = Instant::now() + Duration::from_secs(3);
    while (path.exists() || previous.exists()) && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(2));
    }
    drop(sender);
    cleaner.join().unwrap();
    assert!(!path.exists());
    assert!(!previous.exists());
    assert!(!shard.join("incoming.tmp").exists());
    assert_eq!(fs::read(shard.join("other.maia")).unwrap(), b"preserve");
    assert!(read(&disk, 2).is_some());
}

#[cfg(unix)]
#[test]
fn releasing_a_lock_does_not_wait_for_inherited_descriptors() {
    let dir = Dir::new();
    let guard = directory::lock(&dir.0).unwrap();
    // Model a concurrent spawn retaining the same open file description
    // until exec, without depending on the timing of an actual child.
    let inherited = guard.file.try_clone().unwrap();
    assert!(matches!(
        directory::lock(&dir.0),
        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock
    ));
    drop(guard);
    let _next = directory::lock(&dir.0).unwrap();
    drop(inherited);
}

#[cfg(unix)]
#[test]
fn maintenance_does_not_follow_cache_subdirectory_symlinks() {
    let dir = Dir::new();
    let outside = Dir::new();
    let fake = outside.0.join("00");
    fs::create_dir(&fake).unwrap();
    let temp = fake.join("incoming.tmp");
    fs::write(&temp, b"preserve").unwrap();
    std::os::unix::fs::symlink(&outside.0, dir.0.join("maia-v1")).unwrap();
    let disk = Disk::new(&dir.0, 4096, 1024);
    for bucket in disk.directory.buckets() {
        disk.directory.clean(&bucket);
    }
    assert_eq!(fs::read(temp).unwrap(), b"preserve");
}

#[test]
fn replacements_skip_a_busy_shard_without_blocking_reads() {
    // Use a second process so this also exercises independent file handles
    // and the OS lock across worker boundaries.
    const CHILD: &str = "MAIA_TEST_DISK_SHARD";
    if let Some(path) = std::env::var_os(CHILD) {
        let second = Disk::new(Path::new(&path), 4096, 1024);
        second.write([1; 32], entry(b"second"));
        assert_eq!(read(&second, 1).unwrap().body.as_ref(), b"first");
        return;
    }
    let dir = Dir::new();
    let disk = Disk::new(&dir.0, 4096, 1024);
    disk.write([1; 32], entry(b"first"));
    assert!(read(&disk, 1).is_some());
    let guard = directory::lock(dir.file(1).parent().unwrap()).unwrap();
    let child = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "cache::disk::tests::replacements_skip_a_busy_shard_without_blocking_reads",
        ])
        .env(CHILD, &dir.0)
        .output()
        .unwrap();
    let report = String::from_utf8_lossy(&child.stdout);
    assert!(
        child.status.success() && report.contains("1 passed"),
        "{report} {}",
        String::from_utf8_lossy(&child.stderr)
    );
    assert_eq!(read(&disk, 1).unwrap().body.as_ref(), b"first");
    drop(guard);
    disk.write([1; 32], entry(b"second"));
    assert_eq!(read(&disk, 1).unwrap().body.as_ref(), b"second");
}

#[test]
fn saturated_queue_skips_new_work_and_cancelled_reads_do_not_wake() {
    let dir = Dir::new();
    let disk = Disk::new(&dir.0, 4096, 1024);
    let (jobs, rx) = mpsc::sync_channel(1);
    assert!(
        disk.pool
            .set(Some(Arc::new(Pool {
                jobs,
                routes: Routes::default()
            })))
            .is_ok()
    );
    let mut job = disk.read([1; 32]).unwrap();
    let (tx, signals) = mpsc::channel();
    assert!(job.poll(&Waker::from(Arc::new(Signal(tx)))).is_pending());
    assert!(disk.read([2; 32]).is_none());
    let value = entry(b"unqueued");
    let body = Arc::downgrade(&value.body);
    disk.write([3; 32], value);
    assert_eq!(body.strong_count(), 0);
    drop(job);
    rx.try_recv().unwrap()();
    assert!(matches!(
        signals.try_recv(),
        Err(mpsc::TryRecvError::Disconnected)
    ));
    assert!(rx.try_recv().is_err());
}
