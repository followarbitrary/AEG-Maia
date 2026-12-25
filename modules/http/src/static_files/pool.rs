//! One file pool per HTTP worker, shared across all static roots.
use std::collections::VecDeque;
use std::io;
use std::sync::mpsc::{SyncSender, sync_channel};
use std::sync::{Arc, Mutex, Weak};
use std::task::Waker;
use std::thread::{self, JoinHandle};

pub(super) const THREADS: usize = 2;
pub(super) const CAPACITY: usize = 128;
// A short burst can concentrate on one worker. Keep at most three more
// batches waiting for admission. They do not hold a file, job or body.
const MAX_WAITING: usize = 3 * CAPACITY;
type Job = Box<dyn FnOnce() + Send>;

type Ticket = Arc<Mutex<Option<Waker>>>;

#[derive(Default)]
struct Admission {
    active: usize,
    queue: VecDeque<Ticket>,
}

impl Admission {
    // Transfer ownership directly, so a new request cannot steal a slot
    // between waking an existing waiter and its next poll.
    fn release(&mut self) -> Option<Waker> {
        if let Some(ticket) = self.queue.pop_front() {
            return ticket.lock().unwrap_or_else(|p| p.into_inner()).take();
        }
        self.active -= 1;
        None
    }
}

pub(super) struct Waiting {
    admission: Arc<Mutex<Admission>>,
    ticket: Option<Ticket>,
}

impl Drop for Waiting {
    fn drop(&mut self) {
        let Some(ticket) = self.ticket.take() else {
            return; // The request has taken ownership of its slot.
        };
        let mut admission = self.admission.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(i) = admission.queue.iter().position(|t| Arc::ptr_eq(t, &ticket)) {
            admission.queue.remove(i);
            return;
        }
        // Cancelled after handoff, before the worker could poll this request.
        let next = admission.release();
        drop(admission);
        if let Some(waker) = next {
            waker.wake();
        }
    }
}

pub(super) struct Pool {
    jobs: Option<Arc<SyncSender<Job>>>,
    admission: Arc<Mutex<Admission>>,
    threads: Vec<JoinHandle<()>>,
}

impl Pool {
    pub(super) fn start(worker: &crate::ExchangeContext) -> io::Result<Self> {
        let (jobs, rx) = sync_channel::<Job>(CAPACITY);
        let mut pool = Self {
            jobs: Some(Arc::new(jobs)),
            admission: Arc::default(),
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
    fn slot(&self) -> Slot {
        Slot {
            jobs: Arc::downgrade(self.jobs.as_ref().unwrap()),
            admission: self.admission.clone(),
        }
    }

    #[cfg(any(target_os = "linux", test))]
    pub(super) fn reserve(&self) -> Result<Slot, u16> {
        let mut admission = self.admission.lock().unwrap_or_else(|p| p.into_inner());
        if admission.active == CAPACITY {
            return Err(503);
        }
        admission.active += 1;
        Ok(self.slot())
    }

    pub(super) fn reserve_or_wait(
        &self,
        waiting: &mut Option<Waiting>,
        waker: &Waker,
    ) -> Result<Option<Slot>, u16> {
        // A handoff is only valid in the pool that granted it. Return its
        // capacity there if an exchange is polled in a different context.
        if waiting
            .as_ref()
            .is_some_and(|wait| !Arc::ptr_eq(&wait.admission, &self.admission))
        {
            *waiting = None;
        }
        if let Some(wait) = waiting {
            let ticket = wait.ticket.as_ref().unwrap();
            let mut signal = ticket.lock().unwrap_or_else(|p| p.into_inner());
            if let Some(current) = signal.as_mut() {
                current.clone_from(waker);
                return Ok(None);
            }
            drop(signal);
            wait.ticket = None;
            *waiting = None;
            return Ok(Some(self.slot()));
        }
        let mut admission = self.admission.lock().unwrap_or_else(|p| p.into_inner());
        if admission.active < CAPACITY {
            admission.active += 1;
            return Ok(Some(self.slot()));
        }
        if admission.queue.len() == MAX_WAITING {
            return Err(503);
        }
        let ticket = Arc::new(Mutex::new(Some(waker.clone())));
        admission.queue.push_back(ticket.clone());
        *waiting = Some(Waiting {
            admission: self.admission.clone(),
            ticket: Some(ticket),
        });
        Ok(None)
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
    admission: Arc<Mutex<Admission>>,
}

impl Drop for Slot {
    fn drop(&mut self) {
        let next = self
            .admission
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .release();
        if let Some(waker) = next {
            waker.wake();
        }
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
