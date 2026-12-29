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
const MAX_DURATION: Duration = Duration::from_secs(30);

pub(crate) struct Refreshes {
    queue: Mutex<Queue>,
    has_jobs: AtomicBool,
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
    Read(StreamResponse, Option<Arc<AtomicBool>>),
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
    wait_until: Option<Instant>,
    ready: Arc<Ready>,
}

impl Cached {
    pub(super) fn refresh(&self, ctx: &HttpContext, miss: Miss) {
        let Some(refreshes) = self.cache.refreshes.get().and_then(Weak::upgrade) else {
            return;
        };
        let budget = refreshes.budget.get();
        let mut queue = refreshes.queue.lock().unwrap_or_else(|p| p.into_inner());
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
            deadline: now + MAX_DURATION,
            wait_until: None,
            ready: Arc::default(),
        });
        refreshes.has_jobs.store(true, Ordering::Release);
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
        // The cache can revoke the fill while its reader is parked. Drop
        // the reader and its lease before attributing any timeout to origin.
        if self.flight.strong_count() == 0 {
            return false;
        }
        if now >= self.deadline {
            // Only a parked exchange or reader can blame the upstream. An
            // exhausted read quantum or a queued wake just needs CPU time.
            if self.wait_until.is_some() && !self.ready.0.load(Ordering::Acquire) {
                match &mut self.work {
                    Some(Work::Pending(source)) => source.upstream_timeout(),
                    Some(Work::Read(_, Some(timeout))) => timeout.store(true, Ordering::Release),
                    _ => {}
                }
            }
            return false;
        }
        if !self.ready.0.swap(false, Ordering::AcqRel) && self.wait_until.is_some_and(|at| now < at)
        {
            return true;
        }
        self.wait_until = None;
        let mut work = self.work.take().unwrap();
        if let Work::Start(handler, ctx, miss) = work {
            if miss.stale_reply(true).is_none() {
                return false;
            }
            work = match Action::Fill(miss).observe(handler.respond(&ctx)) {
                Reply::Buffered(_) => return false,
                Reply::Stream(response) => Work::Read(response, None),
                Reply::Pending(source) => Work::Pending(source),
            };
            // Only the running exchange knows the route override. Queue time
            // counts against the total cap, not the origin's response budget.
            let timeout = match &work {
                Work::Pending(source) if source.uses_proxy_timeouts() => source
                    .proxy_response_timeout_ms()
                    .map(Duration::from_millis),
                _ => None,
            }
            .unwrap_or(worker.cache_refreshes.timeout);
            self.deadline = self.deadline.min(now + timeout.min(MAX_DURATION));
        }
        if let Work::Pending(source) = &mut work {
            let waker = self.ready.clone().into();
            match source.poll(worker, &waker, true) {
                Err(_) | Ok(ExchangePoll::Receive) => return false,
                Ok(ExchangePoll::Wait(at)) => {
                    self.wait_until = Some(at.unwrap_or(self.deadline).min(self.deadline))
                }
                Ok(ExchangePoll::Yield) => {}
                Ok(ExchangePoll::Ready {
                    mut response,
                    buffered_bytes,
                }) => {
                    if !self.retain(buffered_bytes) {
                        return false;
                    }
                    response.headers = Vec::new();
                    work = Work::Read(response, source.take_body_timeout());
                }
            }
        }
        if let Work::Pending(source) = &work {
            if !self.retain(source.buffered_bytes()) {
                return false;
            }
        }
        if let Work::Read(response, _) = &mut work {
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
                        self.wait_until = Some(self.deadline);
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
    // New jobs, local read continuations and wakeups get another turn.
    // Parked jobs waiting for I/O must let the worker go back to sleep.
    pub(crate) fn has_pending_work(&self, accepting: bool) -> bool {
        if !accepting || !self.has_jobs.load(Ordering::Acquire) {
            return false;
        }
        let queue = self.queue.lock().unwrap_or_else(|p| p.into_inner());
        let now = Instant::now();
        queue.jobs.iter().any(|job| {
            job.wait_until.is_none_or(|at| now >= at)
                || job.ready.0.load(Ordering::Acquire)
                || job.flight.strong_count() == 0
        })
    }

    pub(crate) fn new(config: &crate::HttpConfig) -> Arc<Self> {
        Arc::new(Self {
            queue: Mutex::default(),
            has_jobs: AtomicBool::new(false),
            budget: OnceLock::new(),
            timeout: Duration::from_millis(config.effective_proxy_response_timeout_ms()),
        })
    }
    pub(crate) fn close(&self) {
        let mut queue = self.queue.lock().unwrap_or_else(|p| p.into_inner());
        queue.closed = true;
        queue.jobs.clear();
        self.has_jobs.store(false, Ordering::Release);
    }
}

impl ExchangeContext {
    pub(crate) fn poll_cache_refreshes(&self) {
        if !self.cache_refreshes.has_jobs.load(Ordering::Acquire) {
            return;
        }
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
            if queue.jobs.is_empty() {
                self.cache_refreshes
                    .has_jobs
                    .store(false, Ordering::Release);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache::{Cache, Lookup, disk, key, tests::request};
    use crate::{CacheConfig, Exchange, Handler, HttpConfig};
    use std::time::SystemTime;

    #[derive(Clone)]
    enum Origin {
        Waiting(Option<u64>),
        Body {
            timeout: Arc<AtomicBool>,
            blocked: bool,
        },
    }

    impl Handler for Origin {
        fn respond(&self, _: &HttpContext) -> Reply {
            Reply::Pending(Box::new(self.clone()))
        }
    }

    impl std::io::Read for Origin {
        fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
            if matches!(self, Self::Body { blocked: true, .. }) {
                return Err(ErrorKind::WouldBlock.into());
            }
            out.fill(1);
            Ok(out.len())
        }
    }

    impl Exchange for Origin {
        fn chunk(&mut self, _: &[u8]) -> Result<(), u16> {
            unreachable!()
        }
        fn buffered_bytes(&self) -> usize {
            0
        }
        fn uses_proxy_timeouts(&self) -> bool {
            true
        }
        fn proxy_response_timeout_ms(&self) -> Option<u64> {
            match self {
                Self::Waiting(ms) => *ms,
                Self::Body { .. } => Some(30_000),
            }
        }
        fn take_body_timeout(&mut self) -> Option<Arc<AtomicBool>> {
            match self {
                Self::Body { timeout, .. } => Some(timeout.clone()),
                _ => None,
            }
        }
        fn poll(
            &mut self,
            _: &ExchangeContext,
            _: &std::task::Waker,
            complete: bool,
        ) -> Result<ExchangePoll, u16> {
            assert!(complete);
            match self {
                Self::Waiting(_) => Ok(ExchangePoll::Wait(None)),
                Self::Body { .. } => Ok(ExchangePoll::Ready {
                    response: StreamResponse::new(200, vec![], Some(65536), self.clone()),
                    buffered_bytes: 8192,
                }),
            }
        }
    }

    fn queued(origin: Origin, budget: usize) -> (ExchangeContext, Arc<Cache>) {
        let worker = ExchangeContext::new(
            aeg_maia::net::Connector::new(),
            aeg_maia::timer::TimerService::new(),
            &HttpConfig {
                proxy_response_timeout_ms: Some(2),
                ..Default::default()
            },
        );
        let admission = crate::admission::Admission::new(budget);
        assert!(
            worker
                .cache_refreshes
                .budget
                .set(admission.buffer_hint())
                .is_ok()
        );
        let cache = Cache::new(&CacheConfig {
            stale_while_revalidate_secs: 60,
            ..Default::default()
        });
        cache.start(&worker);
        let ctx = request("GET", "/", "Host: test");
        let origin = Arc::new(origin);
        let k = key(&ctx, origin.cache_kind()).unwrap();
        let Lookup::Miss(mut miss) = cache.lookup(k, Instant::now()) else {
            unreachable!()
        };
        miss.restore(disk::Record {
            headers: vec![],
            body: Arc::from([1]),
            stored: SystemTime::now() - Duration::from_secs(3),
            lifetime: Duration::from_secs(2),
            retention: Duration::from_secs(62),
            age: Duration::ZERO,
        });
        assert!(matches!(cache.bind(origin).respond(&ctx), Reply::Stream(_)));
        (worker, cache)
    }

    #[test]
    fn refresh_selects_its_timeout_on_first_poll_and_keeps_the_total_cap() {
        for (route, expected_ms) in [(None, 2), (Some(1000), 1000), (Some(60_000), 29_990)] {
            let (worker, _) = queued(Origin::Waiting(route), 65536);
            let mut job = worker
                .cache_refreshes
                .queue
                .lock()
                .unwrap()
                .jobs
                .pop()
                .unwrap();
            let start = job.deadline - MAX_DURATION + Duration::from_millis(10);
            assert!(job.step(&worker, start));
            assert_eq!(job.deadline, start + Duration::from_millis(expected_ms));
            assert!(!job.step(&worker, job.deadline));
        }
    }

    #[test]
    fn only_runnable_refreshes_on_an_accepting_worker_request_another_turn() {
        let (worker, _) = queued(Origin::Waiting(Some(30_000)), 65536);
        let refreshes = &worker.cache_refreshes;
        assert!(!refreshes.has_pending_work(false));
        assert!(refreshes.has_pending_work(true));
        worker.poll_cache_refreshes();
        assert!(!refreshes.has_pending_work(true));

        let ready = refreshes.queue.lock().unwrap().jobs[0].ready.clone();
        ready.wake();
        assert!(!refreshes.has_pending_work(false));
        assert!(refreshes.has_pending_work(true));
        worker.poll_cache_refreshes();
        assert!(!refreshes.has_pending_work(true));

        refreshes.queue.lock().unwrap().jobs[0].wait_until = Some(Instant::now());
        assert!(refreshes.has_pending_work(true));
        refreshes.close();
        assert!(!refreshes.has_pending_work(true));
    }

    #[test]
    fn refresh_reports_a_body_timeout_only_while_waiting_for_data() {
        for (blocked, woken) in [(false, false), (true, true), (true, false)] {
            let timeout = Arc::new(AtomicBool::new(false));
            let (worker, _) = queued(
                Origin::Body {
                    timeout: timeout.clone(),
                    blocked,
                },
                65536,
            );
            worker.poll_cache_refreshes();
            let refreshes = &worker.cache_refreshes;
            assert_eq!(refreshes.has_pending_work(true), !blocked);
            let mut job = refreshes.queue.lock().unwrap().jobs.pop().unwrap();
            if woken {
                job.ready.clone().wake();
            }
            assert!(!job.step(&worker, job.deadline));
            assert_eq!(timeout.load(Ordering::Acquire), blocked && !woken);
        }
    }

    #[test]
    fn cancellation_and_capacity_rejection_do_not_report_a_body_timeout() {
        for budget in [4096, 65536] {
            let timeout = Arc::new(AtomicBool::new(false));
            let (worker, _) = queued(
                Origin::Body {
                    timeout: timeout.clone(),
                    blocked: true,
                },
                budget,
            );
            worker.poll_cache_refreshes();
            let refreshes = &worker.cache_refreshes;
            assert_eq!(
                refreshes.queue.lock().unwrap().jobs.is_empty(),
                budget < 8192
            );
            refreshes.close();
            assert!(!timeout.load(Ordering::Acquire));
            assert_eq!(refreshes.budget.get().unwrap().free_bytes(), budget);
        }
    }

    #[test]
    fn a_revoked_fill_releases_its_parked_reader_without_waiting_for_the_origin() {
        let timeout = Arc::new(AtomicBool::new(false));
        let (worker, cache) = queued(
            Origin::Body {
                timeout: timeout.clone(),
                blocked: true,
            },
            65536,
        );
        worker.poll_cache_refreshes();
        cache.invalidate(crate::cache::target(&request("GET", "/", "Host: test")));
        assert!(worker.cache_refreshes.has_pending_work(true));
        worker.poll_cache_refreshes();
        assert_eq!(
            worker.cache_refreshes.budget.get().unwrap().free_bytes(),
            65536
        );
        assert!(worker.cache_refreshes.queue.lock().unwrap().jobs.is_empty());
        assert!(!timeout.load(Ordering::Acquire));
    }
}
