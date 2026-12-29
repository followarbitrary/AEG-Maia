//! A miss owns its flight from before the origin is called until the last
//! body byte is published. Followers hold no connection to the origin.
use super::{Action, Cache, Cached, Key, Lookup, Miss, disk::ReadJob};
use crate::{Exchange, ExchangeContext, ExchangePoll, HttpContext, Reply, StreamResponse};
use std::collections::BTreeMap;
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
            cache: Arc::downgrade(&self.cache),
            key: self.key,
            flight,
        });
        Claim::Leader
    }
}

enum Waiting {
    Read(ReadJob, Miss),
    Fill(Arc<Signal>),
}

struct Deferred {
    handler: Cached,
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
        mut miss: Miss,
        run: impl FnOnce() -> Reply,
    ) -> Reply {
        let get = ctx.method == "GET";
        let key = miss.key;
        let defer = |waiting, delay| {
            let mut deferred = ctx.for_cache_lookup();
            ctx.share_upstream_timer(&mut deferred);
            Reply::Pending(Box::new(Deferred {
                handler: self.clone(),
                ctx: Some(deferred),
                key,
                waiting: Some(waiting),
                origin_at: Instant::now() + Duration::from_millis(delay),
                source: None,
            }))
        };

        if let Some(stale) = miss.stale_reply(true) {
            if get && matches!(miss.claim(), Claim::Leader) {
                self.refresh(ctx, miss);
            }
            return stale;
        }
        if get && self.cache.options.coalesce {
            match miss.claim() {
                Claim::Following(flight) => {
                    if let Some(signal) = flight.subscribe() {
                        return defer(
                            Waiting::Fill(signal),
                            self.cache.options.coalesce_timeout_ms,
                        );
                    }
                    return Self::origin(miss, get, run);
                }
                Claim::Full => return Self::origin(miss, get, run),
                Claim::Leader => {}
            }
        }
        if !miss.stale {
            if let Some(job) = self
                .cache
                .disk_id(key, miss.generation)
                .and_then(|id| self.cache.disk.as_ref()?.read(id))
            {
                return defer(Waiting::Read(job, miss), 250);
            }
        }
        Self::origin(miss, get, run)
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
    fn resume(&mut self, waker: &Waker) -> Option<Reply> {
        let now = Instant::now();
        let mut stale_generation = None;
        match self.waiting.as_mut()? {
            Waiting::Fill(signal) => {
                let mut slot = signal.lock().unwrap_or_else(|e| e.into_inner());
                if !slot.finished && now < self.origin_at {
                    slot.waker = Some(waker.clone());
                    return None;
                }
                stale_generation = slot.stale_generation;
            }
            Waiting::Read(job, miss) => match job.poll(waker) {
                Poll::Pending if now < self.origin_at => return None,
                Poll::Ready(Some(record)) => miss.restore(record),
                _ => {}
            },
        }
        let waiting = self.waiting.take()?;
        self.origin_at = now;
        let ctx = self.ctx.take()?;
        let run = || self.handler.inner.respond(&ctx);
        Some(match self.handler.cache.lookup(self.key, Instant::now()) {
            Lookup::Hit(reply) => reply,
            Lookup::Miss(mut miss) => {
                if stale_generation == Some(miss.generation) {
                    if let Some(stale) = miss.stale_reply(false) {
                        return Some(stale);
                    }
                }
                if let Waiting::Read(_, original) = waiting {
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
                    return Some(stale);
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
                None => return Ok(ExchangePoll::Wait(Some(self.origin_at))),
                Some(Reply::Pending(source)) => self.source = Some(source),
                Some(reply) => {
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
