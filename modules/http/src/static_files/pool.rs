//! One file pool per HTTP worker, shared across all static roots.
use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{SyncSender, sync_channel};
use std::sync::{Arc, Mutex, Weak};
use std::task::Waker;
use std::thread::{self, JoinHandle};

pub(super) const THREADS: usize = 2;
pub(super) const CAPACITY: usize = 128;
type Job = Box<dyn FnOnce() + Send>;

pub(super) struct Pool {
    jobs: Option<Arc<SyncSender<Job>>>,
    active: Arc<AtomicUsize>,
    threads: Vec<JoinHandle<()>>,
}

impl Pool {
    pub(super) fn start(worker: &crate::ExchangeContext) -> io::Result<Self> {
        let (jobs, rx) = sync_channel::<Job>(CAPACITY);
        let mut pool = Self {
            jobs: Some(Arc::new(jobs)),
            active: Arc::default(),
            threads: vec![],
        };
        let rx = Arc::new(Mutex::new(rx));
        #[cfg(any(target_os = "linux", windows))]
        let wake = worker.connector.worker_waker()?;
        #[cfg(not(any(target_os = "linux", windows)))]
        let _ = worker; // Standalone transports drive their own event loop.
        for _ in 0..THREADS {
            let rx = rx.clone();
            #[cfg(any(target_os = "linux", windows))]
            let wake = wake.clone();
            let handle = thread::Builder::new()
                .name("maia-static".into())
                .spawn(move || {
                    loop {
                        // Only file threads wait on this receiver. Release the lock
                        // before doing any I/O, so both threads can make progress.
                        let job = rx.lock().unwrap_or_else(|p| p.into_inner()).recv();
                        let Ok(job) = job else { break };
                        job();
                        #[cfg(any(target_os = "linux", windows))]
                        wake.wake_by_ref();
                    }
                })?;
            pool.threads.push(handle);
        }
        Ok(pool)
    }

    // Reserve capacity before lookup. Only one task can own this slot at a
    // time, so a busy queue cannot truncate a previously accepted transfer.
    pub(super) fn reserve(&self) -> Result<Slot, u16> {
        let active = self.active.fetch_add(1, Ordering::Relaxed);
        if active >= CAPACITY {
            self.active.fetch_sub(1, Ordering::Relaxed);
            return Err(503);
        }
        Ok(Slot {
            jobs: Arc::downgrade(self.jobs.as_ref().unwrap()),
            active: self.active.clone(),
        })
    }
}

impl Drop for Pool {
    fn drop(&mut self) {
        // Slots never keep the sender alive. Disconnect even on partial startup.
        // In-flight kernel reads must finish before worker shutdown.
        self.jobs.take();
        for handle in self.threads.drain(..) {
            let _ = handle.join();
        }
    }
}

pub(super) struct Slot {
    jobs: Weak<SyncSender<Job>>,
    active: Arc<AtomicUsize>,
}

impl Drop for Slot {
    fn drop(&mut self) {
        self.active.fetch_sub(1, Ordering::Relaxed);
    }
}

struct State<T> {
    action: Option<Box<dyn FnOnce() -> T + Send>>,
    ready: Option<(Slot, T)>,
    waker: Waker,
}

pub(super) struct Pending<T>(Arc<Mutex<State<T>>>);

impl<T> Pending<T> {
    pub(super) fn take(&self, waker: &Waker) -> Option<(Slot, T)> {
        let mut state = self.0.lock().unwrap_or_else(|p| p.into_inner());
        state.waker.clone_from(waker);
        state.ready.take()
    }
}

impl Slot {
    pub(super) fn submit<T: Send + 'static>(
        self,
        waker: &Waker,
        task: impl FnOnce() -> T + Send + 'static,
    ) -> io::Result<Pending<T>> {
        let jobs = self.jobs.upgrade().ok_or(io::ErrorKind::BrokenPipe)?;
        let pending = Pending(Arc::new(Mutex::new(State {
            action: Some(Box::new(task)),
            ready: None,
            waker: waker.clone(),
        })));
        let result = Arc::downgrade(&pending.0);
        jobs.try_send(Box::new(move || {
            // Keep the slot but only a weak reference in the queue. Cancellation
            // frees queued paths, files and buffers even if both threads stall.
            let task = {
                let Some(state) = result.upgrade() else {
                    return;
                };
                let mut state = state.lock().unwrap_or_else(|p| p.into_inner());
                state.action.take().expect("single file task")
            };
            let value = task();
            if let Some(state) = result.upgrade() {
                let mut state = state.lock().unwrap_or_else(|p| p.into_inner());
                state.ready = Some((self, value));
                let waker = state.waker.clone();
                drop(state);
                waker.wake();
            }
        }))
        .map_err(|_| io::ErrorKind::BrokenPipe)?;
        Ok(pending)
    }
}
