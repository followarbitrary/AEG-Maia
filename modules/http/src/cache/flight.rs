//! A miss owns its flight from before the origin is called until the last
//! body byte is published. Followers hold no connection to the origin.
use super::{
    Action, Cache, Cached, Key, Lookup, Miss,
    disk::ReadJob,
    hot::{Lease, Probe},
};
use crate::{Exchange, ExchangeContext, ExchangePoll, HttpContext, Reply, StreamResponse};
use std::collections::BTreeMap;
use std::ops::ControlFlow::{self, Break, Continue};
use std::sync::{
    Arc, Mutex, Weak,
    atomic::{AtomicBool, Ordering},
};
use std::task::{Poll, Waker};
use std::time::{Duration, Instant};

#[derive(Default)]
pub(super) struct Flights(Mutex<BTreeMap<Key, Arc<Flight>>>);

#[derive(Default)]
struct Notice {
    waker: Option<Waker>,
    finished: bool,
    stale_generation: Option<u64>,
}

type Signal = Mutex<Notice>;

pub(super) struct Flight {
    generation: u64,
    waiting: Mutex<Option<Vec<Weak<Signal>>>>,
    stale: AtomicBool,
}

impl Flight {
    fn subscribe(&self) -> Option<Arc<Signal>> {
        const MAX_WAITERS: usize = 256;
        let mut waiting = self.waiting.lock().unwrap_or_else(|e| e.into_inner());
        let waiters = waiting.as_mut()?;
        if waiters.len() >= MAX_WAITERS {
            waiters.retain(|w| w.strong_count() != 0);
            if waiters.len() >= MAX_WAITERS {
                return None;
            }
        }
        let signal = Arc::new(Signal::default());
        waiters.push(Arc::downgrade(&signal));
        Some(signal)
    }
}

pub(super) struct Leader {
    pub(super) shared: Option<Lease>,
    cache: Weak<Cache>,
    key: Key,
    flight: Arc<Flight>,
}

impl Leader {
    pub(super) fn token(&self) -> Weak<Flight> {
        Arc::downgrade(&self.flight)
    }
}

impl Drop for Leader {
    fn drop(&mut self) {
        if let Some(cache) = self.cache.upgrade() {
            let mut active = cache.flights.0.lock().unwrap_or_else(|e| e.into_inner());
            if active
                .get(&self.key)
                .is_some_and(|f| Arc::ptr_eq(f, &self.flight))
            {
                active.remove(&self.key);
            }
        }
        let waiters = self
            .flight
            .waiting
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        for signal in waiters.into_iter().flatten().filter_map(|w| w.upgrade()) {
            let mut notice = signal.lock().unwrap_or_else(|e| e.into_inner());
            notice.finished = true;
            if self.flight.stale.load(Ordering::Relaxed) {
                notice.stale_generation = Some(self.flight.generation);
            }
            let waker = notice.waker.take();
            drop(notice);
            if let Some(waker) = waker {
                waker.wake();
            }
        }
    }
}

enum Claim {
    Leader,
    Following(Arc<Flight>),
    Full,
}

impl Miss {
    fn read_disk(&self) -> Option<ReadJob> {
        if self.stale {
            return None;
        }
        let disk = self.cache.disk.as_ref()?;
        disk.read(self.cache.shared_id(self.key, self.generation)?)
    }

    // Only the worker's local leader polls the shared table. Other local
    // followers keep using their wakers and never touch the shared lock.
    fn shared(&mut self) -> Poll<Option<Reply>> {
        let Some(hot) = self.cache.hot.get() else {
            return Poll::Ready(None);
        };
        let Some(id) = self.cache.shared_id(self.key, self.generation) else {
            return Poll::Ready(None);
        };
        let options = &self.cache.options;
        let timeout = if self.leader.is_some() && options.coalesce {
            options.coalesce_timeout_ms
        } else {
            0
        };
        match hot.probe(id, options.max_object_bytes, options.coalesce, timeout) {
            Probe::Hit(record) => {
                self.restore(record);
                if let Lookup::Hit(reply) = self.cache.lookup(self.key, Instant::now()) {
                    return Poll::Ready(Some(reply));
                }
            }
            Probe::Lead(lease) => self.leader.as_mut().unwrap().shared = Some(lease),
            Probe::Wait => return Poll::Pending,
            Probe::Skip => {}
        }
        Poll::Ready(None)
    }

    pub(super) fn notify_stale(&self) {
        if let Some(leader) = &self.leader {
            leader.flight.stale.store(true, Ordering::Relaxed);
        }
    }

    fn claim(&mut self) -> Claim {
        let mut active = self
            .cache
            .flights
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(flight) = active.get(&self.key) {
            if flight.generation == self.generation {
                return Claim::Following(flight.clone());
            }
        } else if active.len() >= self.cache.options.max_entries.min(1024) {
            return Claim::Full;
        }
        let flight = Arc::new(Flight {
            generation: self.generation,
            stale: AtomicBool::new(false),
            waiting: Mutex::new(Some(Vec::new())),
        });
        active.insert(self.key, flight.clone());
        self.leader = Some(Leader {
            shared: None,
            cache: Arc::downgrade(&self.cache),
            key: self.key,
            flight,
        });
        Claim::Leader
    }
}

enum Waiting {
    Remote(Miss),
    Read(ReadJob, Miss),
    Fill(Arc<Signal>),
}

enum Fetch {
    Ready(Reply),
    Wait(Waiting, u64),
}

const DISK_WAIT_MS: u64 = 250;

struct Deferred {
    handler: Cached,
    generation: u64,
    ctx: Option<HttpContext>,
    key: Key,
    waiting: Option<Waiting>,
    // Initially the scheduled retry, then the actual start of origin work.
    origin_at: Instant,
    source: Option<Box<dyn Exchange>>,
}

impl Cached {
    pub(super) fn fetch(
        &self,
        ctx: &HttpContext,
        miss: Miss,
        run: impl FnOnce() -> Reply,
    ) -> Reply {
        let key = miss.key;
        let generation = miss.generation;
        match self.begin_fetch(ctx, miss, run) {
            Fetch::Ready(reply) => reply,
            Fetch::Wait(waiting, delay) => {
                let mut deferred = ctx.for_cache_lookup();
                ctx.share_upstream_timer(&mut deferred);
                Reply::Pending(Box::new(Deferred {
                    handler: self.clone(),
                    ctx: Some(deferred),
                    key,
                    generation,
                    waiting: Some(waiting),
                    origin_at: Instant::now() + Duration::from_millis(delay),
                    source: None,
                }))
            }
        }
    }

    fn begin_fetch(&self, ctx: &HttpContext, mut miss: Miss, run: impl FnOnce() -> Reply) -> Fetch {
        let get = ctx.method == "GET";
        let timeout = self.cache.options.coalesce_timeout_ms;
        let stale = miss.stale_reply(true);
        if get && (self.cache.options.coalesce || stale.is_some()) {
            match miss.claim() {
                Claim::Leader => {}
                _ if stale.is_some() => return Fetch::Ready(stale.unwrap()),
                Claim::Following(flight) => {
                    if let Some(signal) = flight.subscribe() {
                        return Fetch::Wait(Waiting::Fill(signal), timeout);
                    }
                    return Fetch::Ready(Self::origin(miss, get, run));
                }
                Claim::Full => return Fetch::Ready(Self::origin(miss, get, run)),
            }
        }
        match miss.shared() {
            Poll::Pending => {
                return stale
                    .map_or_else(|| Fetch::Wait(Waiting::Remote(miss), timeout), Fetch::Ready);
            }
            Poll::Ready(Some(reply)) => return Fetch::Ready(reply),
            Poll::Ready(None) => {}
        }
        if let Some(stale) = stale {
            if get {
                self.refresh(ctx, miss);
            }
            return Fetch::Ready(stale);
        }
        if let Some(job) = miss.read_disk() {
            return Fetch::Wait(Waiting::Read(job, miss), DISK_WAIT_MS);
        }
        Fetch::Ready(Self::origin(miss, get, run))
    }

    fn origin(miss: Miss, get: bool, run: impl FnOnce() -> Reply) -> Reply {
        if get {
            Action::Fill(miss).observe(run())
        } else if miss.stale_enabled() {
            Action::Head(miss).observe(run())
        } else {
            run()
        }
    }
}

impl Deferred {
    fn resume(&mut self, waker: &Waker) -> ControlFlow<ExchangePoll, Reply> {
        let now = Instant::now();
        let deadline = self.origin_at;
        let mut stale_generation = None;
        let mut check_disk = false;
        let mut restored = None;
        match self.waiting.as_mut().expect("waiting for a cache lookup") {
            Waiting::Remote(miss) => {
                if miss.current() {
                    match miss.shared() {
                        Poll::Pending if now < deadline => {
                            let retry = deadline.min(now + Duration::from_millis(4));
                            return Break(ExchangePoll::Wait(Some(retry)));
                        }
                        Poll::Pending => {}
                        Poll::Ready(hit) => {
                            restored = hit;
                            check_disk = true;
                        }
                    }
                }
            }
            Waiting::Fill(signal) => {
                let mut slot = signal.lock().unwrap_or_else(|e| e.into_inner());
                if !slot.finished && now < deadline {
                    slot.waker = Some(waker.clone());
                    return Break(ExchangePoll::Wait(Some(deadline)));
                }
                stale_generation = slot.stale_generation;
            }
            Waiting::Read(job, miss) => match job.poll(waker) {
                Poll::Pending if now < deadline => {
                    return Break(ExchangePoll::Wait(Some(deadline)));
                }
                Poll::Ready(Some(record)) => miss.restore(record),
                _ => {}
            },
        }
        let waiting = self.waiting.take().unwrap();
        self.origin_at = now;
        let ctx = self.ctx.take().unwrap();
        if let Some(hit) = restored {
            return Continue(hit);
        }
        let run = || self.handler.inner.respond(&ctx);
        Continue(match self.handler.cache.lookup(self.key, Instant::now()) {
            Lookup::Hit(reply) => reply,
            Lookup::Miss(mut miss) => {
                if self.generation != miss.generation && now < deadline {
                    // A write changed the key while we were parked. Rejoin
                    // the new flight without nesting exchanges or letting
                    // repeated invalidations extend the original deadline.
                    drop(waiting);
                    self.generation = miss.generation;
                    match self.handler.begin_fetch(&ctx, miss, run) {
                        Fetch::Ready(reply) => return Continue(reply),
                        Fetch::Wait(next, delay) => {
                            self.waiting = Some(next);
                            self.origin_at = deadline.min(now + Duration::from_millis(delay));
                            self.ctx = Some(ctx);
                            return Break(ExchangePoll::Yield);
                        }
                    }
                }
                if stale_generation == Some(miss.generation) {
                    if let Some(stale) = miss.stale_reply(false) {
                        return Continue(stale);
                    }
                }
                if let Waiting::Read(_, original) | Waiting::Remote(original) = waiting {
                    if original.generation == miss.generation {
                        miss.leader = original.leader;
                    }
                }
                if let Some(stale) = miss.stale_reply(true) {
                    if ctx.method == "GET"
                        && (miss.leader.is_some() || matches!(miss.claim(), Claim::Leader))
                    {
                        self.handler.refresh(&ctx, miss);
                    }
                    return Continue(stale);
                }
                if check_disk {
                    if let Some(job) = miss.read_disk() {
                        self.waiting = Some(Waiting::Read(job, miss));
                        self.origin_at = now + Duration::from_millis(DISK_WAIT_MS);
                        self.ctx = Some(ctx);
                        // Poll the new job to register its waker before sleep.
                        return Break(ExchangePoll::Yield);
                    }
                }
                Cached::origin(miss, ctx.method == "GET", run)
            }
            _ => run(),
        })
    }
}

impl Exchange for Deferred {
    fn chunk(&mut self, _: &[u8]) -> Result<(), u16> {
        Err(500)
    }
    fn buffered_bytes(&self) -> usize {
        self.ctx.as_ref().map_or(0, HttpContext::head_bytes)
            + self.source.as_ref().map_or(0, |e| e.buffered_bytes())
    }
    fn uses_proxy_timeouts(&self) -> bool {
        self.source
            .as_ref()
            .is_some_and(|e| e.uses_proxy_timeouts())
    }
    fn proxy_response_timeout_ms(&self) -> Option<u64> {
        self.source.as_ref()?.proxy_response_timeout_ms()
    }
    fn response_wait_start(&self, _: Instant) -> Instant {
        if self.waiting.is_some() {
            // A late wake must still poll the lookup before timing out.
            self.origin_at.max(Instant::now())
        } else {
            self.origin_at
        }
    }
    fn upstream_timeout(&mut self) {
        if let Some(source) = &mut self.source {
            source.upstream_timeout();
        }
    }
    fn take_timeout_response(&mut self) -> Option<StreamResponse> {
        self.source.as_mut()?.take_timeout_response()
    }
    fn take_body_timeout(&mut self) -> Option<Arc<AtomicBool>> {
        self.source.as_mut()?.take_body_timeout()
    }
    fn take_response_trailers(&mut self) -> Option<crate::ResponseTrailers> {
        self.source.as_mut()?.take_response_trailers()
    }
    fn take_upload(&mut self) -> Option<Box<dyn Exchange>> {
        self.source.as_mut()?.take_upload()
    }
    fn poll(
        &mut self,
        worker: &ExchangeContext,
        waker: &Waker,
        complete: bool,
    ) -> Result<ExchangePoll, u16> {
        if self.source.is_none() {
            match self.resume(waker) {
                Break(poll) => return Ok(poll),
                Continue(Reply::Pending(source)) => self.source = Some(source),
                Continue(reply) => {
                    if let Reply::Buffered(response) = &reply {
                        crate::response::buffered_length(response.body.len())
                            .map_err(|_| 500u16)?;
                    }
                    return Ok(super::ready(reply));
                }
            }
        }
        self.source.as_mut().unwrap().poll(worker, waker, complete)
    }
}
