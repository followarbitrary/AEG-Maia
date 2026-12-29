//! Refresh public GETs on the same worker, with its connector, file service,
//! upstream pools and timeouts. Jobs never outlive worker quiescence.
use super::{Action, Cached, Miss, flight::Flight};
use crate::admission::{BufferHint, UpstreamBuffers};
use crate::{ExchangeContext, ExchangePoll, HttpContext, Reply, StreamResponse};
use std::io::ErrorKind;
use std::sync::{
    Arc, Mutex, OnceLock, Weak,
    atomic::{AtomicBool, Ordering},
};
use std::task::Wake;
use std::time::{Duration, Instant};

const MAX_ACTIVE: usize = 8;

pub(crate) struct Refreshes {
    queue: Mutex<Queue>,
    timeout: Duration,
    pub(crate) budget: OnceLock<BufferHint>,
}

#[derive(Default)]
struct Queue {
    closed: bool,
    jobs: Vec<Job>,
}

enum Work {
    Start(Arc<dyn crate::Handler>, Box<HttpContext>, Miss),
    Pending(Box<dyn crate::Exchange>),
    Read(StreamResponse),
}

#[derive(Default)]
struct Ready(AtomicBool);

impl Wake for Ready {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Release);
    }
}

struct Job {
    flight: Weak<Flight>,
    lease: Option<Arc<UpstreamBuffers>>,
    held: usize,
    work: Option<Work>,
    deadline: Instant,
    wake_at: Instant,
    ready: Arc<Ready>,
}

impl Cached {
    pub(super) fn refresh(&self, ctx: &HttpContext, miss: Miss) {
        let Some(queue) = self.cache.refreshes.get().and_then(Weak::upgrade) else {
            return;
        };
        let timeout = queue.timeout;
        let budget = queue.budget.get();
        let mut queue = queue.queue.lock().unwrap_or_else(|p| p.into_inner());
        if queue.closed || queue.jobs.len() >= MAX_ACTIVE {
            return;
        }
        let now = Instant::now();
        let ctx = Box::new(ctx.for_cache_lookup());
        let held = ctx.head_bytes();
        // Background work has no client lease. Reserve a spare stream record
        // for just this job and release all its bytes on every exit path.
        let lease = if let Some(budget) = budget {
            let Some(lease) = budget.upstream_buffers() else {
                return;
            };
            if !lease.resize(0, held) {
                return;
            }
            Some(lease)
        } else {
            None // Standalone ExchangeContext without shared admission.
        };
        queue.jobs.push(Job {
            held,
            lease,
            flight: miss.leader.as_ref().expect("refresh owns flight").token(),
            work: Some(Work::Start(self.inner.clone(), ctx, miss)),
            deadline: now + timeout,
            wake_at: now,
            ready: Arc::default(),
        });
    }
}

impl Job {
    fn retain(&mut self, bytes: usize) -> bool {
        if self
            .lease
            .as_ref()
            .is_some_and(|lease| !lease.resize(self.held, bytes))
        {
            return false;
        }
        self.held = bytes;
        true
    }

    fn step(&mut self, worker: &ExchangeContext, now: Instant) -> bool {
        if now >= self.deadline {
            if let Some(Work::Pending(source)) = &mut self.work {
                source.upstream_timeout();
            }
            return false;
        }
        if !self.ready.0.swap(false, Ordering::AcqRel) && now < self.wake_at {
            return true;
        }
        self.wake_at = now;
        let mut work = self.work.take().unwrap();
        if let Work::Start(handler, ctx, miss) = work {
            if miss.stale_reply(true).is_none() {
                return false;
            }
            work = match Action::Fill(miss).observe(handler.respond(&ctx)) {
                Reply::Buffered(_) => return false,
                Reply::Stream(response) => Work::Read(response),
                Reply::Pending(source) => {
                    if let Some(ms) = source.proxy_response_timeout_ms() {
                        self.deadline = now + Duration::from_millis(ms.min(30_000));
                    }
                    Work::Pending(source)
                }
            };
        }
        if let Work::Pending(source) = &mut work {
            let waker = self.ready.clone().into();
            match source.poll(worker, &waker, true) {
                Err(_) | Ok(ExchangePoll::Receive) => return false,
                Ok(ExchangePoll::Wait(at)) => self.wake_at = at.unwrap_or(self.deadline),
                Ok(ExchangePoll::Yield) => {}
                Ok(ExchangePoll::Ready {
                    mut response,
                    buffered_bytes,
                }) => {
                    if !self.retain(buffered_bytes) {
                        return false;
                    }
                    response.headers = Vec::new();
                    work = Work::Read(response);
                }
            }
        }
        if let Work::Pending(source) = &work {
            if !self.retain(source.buffered_bytes()) {
                return false;
            }
        }
        if let Work::Read(response) = &mut work {
            // Stop reading as soon as admission, a trailer veto, or an
            // object limit has released the reservation.
            if response.status != 200 || self.flight.strong_count() == 0 {
                return false;
            }
            let mut buf = [0; 8192];
            for _ in 0..4 {
                if response.length == Some(0) {
                    return false;
                }
                match response.reader.read(&mut buf) {
                    Ok(0) => return false,
                    Ok(n) => {
                        if self.flight.strong_count() == 0 {
                            return false;
                        }
                        if let Some(remaining) = &mut response.length {
                            *remaining = remaining.saturating_sub(n as u64);
                        }
                    }
                    Err(e) if e.kind() == ErrorKind::WouldBlock => {
                        self.wake_at = self.deadline;
                        break;
                    }
                    Err(e) if e.kind() == ErrorKind::Interrupted => break,
                    Err(_) => return false,
                }
            }
        }
        self.work = Some(work);
        true
    }
}

impl Refreshes {
    pub(crate) fn new(config: &crate::HttpConfig) -> Arc<Self> {
        Arc::new(Self {
            queue: Mutex::default(),
            budget: OnceLock::new(),
            timeout: Duration::from_millis(
                config.effective_proxy_response_timeout_ms().min(30_000),
            ),
        })
    }
    pub(crate) fn close(&self) {
        let mut queue = self.queue.lock().unwrap_or_else(|p| p.into_inner());
        queue.closed = true;
        queue.jobs.clear();
    }
}

impl ExchangeContext {
    pub(crate) fn poll_cache_refreshes(&self) {
        let queue = &self.cache_refreshes.queue;
        let mut jobs = {
            let mut queue = queue.lock().unwrap_or_else(|p| p.into_inner());
            if queue.jobs.is_empty() {
                return;
            }
            std::mem::take(&mut queue.jobs)
        };
        let now = Instant::now();
        jobs.retain_mut(|job| job.step(self, now));
        let mut queue = queue.lock().unwrap_or_else(|p| p.into_inner());
        if !queue.closed {
            jobs.append(&mut queue.jobs);
            jobs.truncate(MAX_ACTIVE);
            queue.jobs = jobs;
        }
    }
}
