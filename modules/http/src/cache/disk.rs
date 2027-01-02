//! All disk routes in a worker share one bounded queue. Only its consumer
//! touches the filesystem. A busy queue or an I/O failure is a cache miss.

mod directory;
pub(super) mod record;
#[cfg(test)]
mod tests;

use crate::Header;
use directory::Directory;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::mpsc::{self, RecvTimeoutError, SyncSender};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::task::{Poll, Waker};
use std::time::{Duration, Instant, SystemTime};

type Id = [u8; 32];

pub(super) struct Record {
    pub headers: Vec<Header>,
    pub body: Arc<[u8]>,
    pub stored: SystemTime,
    pub age: Duration,
    pub lifetime: Duration,
    pub retention: Duration,
}

// Include completed reads until their request takes or abandons the result.
// A bounded channel alone would allow arbitrarily many parked readers.
static PENDING: AtomicUsize = AtomicUsize::new(0);
const MAX_PENDING_BYTES: usize = 64 * 1024 * 1024;

struct Charge(usize);

impl Charge {
    fn reserve(body: usize) -> Option<Self> {
        let bytes = body.checked_add(crate::types::MAX_RESPONSE_HEADER_BYTES + 8192)?;
        crate::admission::try_update_count(&PENDING, |used| {
            used.checked_add(bytes).filter(|&n| n <= MAX_PENDING_BYTES)
        })?;
        Some(Self(bytes))
    }
}

impl Drop for Charge {
    fn drop(&mut self) {
        PENDING.fetch_sub(self.0, Relaxed);
    }
}

pub(super) struct Disk {
    directory: Arc<Directory>,
    pool: OnceLock<Option<Arc<Pool>>>,
    worker: OnceLock<Waker>,
}

#[derive(Default)]
struct ResultSlot {
    ready: Option<Option<(Record, Charge)>>,
    signal: Option<Waker>,
}

pub(super) struct ReadJob(Arc<Mutex<ResultSlot>>);

impl ReadJob {
    pub(super) fn poll(&mut self, waker: &Waker) -> Poll<Option<Record>> {
        let mut slot = self.0.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(result) = slot.ready.take() {
            return Poll::Ready(result.map(|(entry, _charge)| entry));
        }
        slot.signal = Some(waker.clone());
        Poll::Pending
    }
}

impl Disk {
    pub(super) fn new(path: &Path, max_bytes: u64, max_object_bytes: usize) -> Self {
        Self {
            directory: Arc::new(Directory::new(path, max_bytes, max_object_bytes)),
            pool: OnceLock::new(),
            worker: OnceLock::new(),
        }
    }

    pub(super) fn start(&self, worker: &crate::ExchangeContext) {
        self.directory.bind(worker);
        #[cfg(any(target_os = "linux", windows))]
        if let Ok(signal) = worker.connector.worker_waker() {
            let _ = self.worker.set(signal);
        }
        self.pool();
    }

    fn pool(&self) -> Option<&Pool> {
        self.pool
            .get_or_init(|| Pool::register(&self.directory))
            .as_deref()
    }

    pub(super) fn read(&self, id: Id) -> Option<ReadJob> {
        let pool = self.pool()?;
        let directory = self.directory.clone();
        let worker = self.worker.get().cloned();
        let job = ReadJob(Arc::default());
        let slot = Arc::downgrade(&job.0);
        pool.jobs
            .try_send(Box::new(move || {
                if slot.strong_count() == 0 {
                    return;
                }
                let result = directory.read(id);
                if let Some(slot) = slot.upgrade() {
                    let mut slot = slot.lock().unwrap_or_else(|p| p.into_inner());
                    slot.ready = Some(result);
                    let signal = slot.signal.take();
                    drop(slot);
                    if let Some(signal) = signal {
                        signal.wake();
                        // The request waker enqueues work. Interrupt a sleeping
                        // reactor only after the continuation has been posted.
                        if let Some(worker) = worker {
                            worker.wake();
                        }
                    }
                }
            }))
            .ok()?;
        Some(job)
    }

    #[cfg(test)]
    pub(super) fn write(&self, id: Id, record: Record) {
        self.write_with_lease(id, record, None);
    }

    pub(super) fn write_with_lease(
        &self,
        id: Id,
        record: Record,
        lease: Option<super::hot::Lease>,
    ) {
        let (Some(pool), Some(charge)) = (self.pool(), Charge::reserve(record.body.len())) else {
            return;
        };
        let directory = self.directory.clone();
        let _ = pool.jobs.try_send(Box::new(move || {
            let _charge = charge;
            // A queued writer may have lost its lease to a new leader.
            directory.write_if_current(id, &record, || {
                lease.as_ref().is_none_or(super::hot::Lease::current)
            });
            drop(lease); // Keep followers parked through atomic rename.
        }));
    }
}

type Job = Box<dyn FnOnce() + Send>;
type Routes = Arc<Mutex<Vec<Weak<Directory>>>>;

struct Pool {
    jobs: SyncSender<Job>,
    routes: Routes,
}

impl Pool {
    fn register(directory: &Arc<Directory>) -> Option<Arc<Self>> {
        static ACTIVE: Mutex<Weak<Pool>> = Mutex::new(Weak::new());
        let mut active = ACTIVE.lock().unwrap_or_else(|p| p.into_inner());
        let pool = if let Some(pool) = active.upgrade() {
            pool
        } else {
            let (jobs, rx) = mpsc::sync_channel(32);
            let routes = Routes::default();
            let pool = Arc::new(Self {
                jobs,
                routes: routes.clone(),
            });
            std::thread::Builder::new()
                .name("maia-cache".into())
                .spawn(move || Self::run(rx, routes, Duration::from_secs(30)))
                .ok()?;
            *active = Arc::downgrade(&pool);
            pool
        };
        pool.routes
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .push(Arc::downgrade(directory));
        Some(pool)
    }

    // Serialize writes with reads queued on this worker. Between jobs, clean
    // one shard at a time, also advancing when there is no request traffic.
    fn run(rx: mpsc::Receiver<Job>, routes: Routes, interval: Duration) {
        let mut deadline = Instant::now() + interval;
        loop {
            if Instant::now() >= deadline {
                let pending = {
                    let mut routes = routes.lock().unwrap_or_else(|p| p.into_inner());
                    routes.retain(|dir| dir.strong_count() != 0);
                    routes.clone()
                };
                for dir in pending.into_iter().filter_map(|weak| weak.upgrade()) {
                    for bucket in dir.buckets() {
                        dir.clean(&bucket);
                        match rx.try_recv() {
                            Ok(job) => job(),
                            Err(mpsc::TryRecvError::Disconnected) => return,
                            Err(mpsc::TryRecvError::Empty) => {}
                        }
                    }
                }
                deadline = Instant::now() + interval;
            }
            match rx.recv_timeout(deadline.saturating_duration_since(Instant::now())) {
                Ok(job) => job(),
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => break,
            }
        }
    }
}
