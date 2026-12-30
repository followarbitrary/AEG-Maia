//! A worker owns one registry. Active streams and the idle queue hold
//! strong references. The registry and the reactor never pin a descriptor.
use super::{Field, Multiplexer, ProxyHttpVersion, RequestFields};
use crate::admission::{BufferHint, UpstreamBuffers};
use crate::reverse_proxy::dial::{Candidates, Endpoint};
use crate::reverse_proxy::{Permit, Pool, PoolKey};
#[cfg(test)]
use aeg_maia::net::RemoteEndpoint;
use aeg_maia::timer::{TimerId, TimerService};
use std::collections::HashMap;
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};
use std::task::{Wake, Waker};
use std::time::Instant;

const MAX_PROBES: usize = 4;

#[cfg(test)]
thread_local! {
    static ROUTE_CHECKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[derive(Default)]
pub(in crate::reverse_proxy) struct Registry {
    shared: Mutex<Entries>,
    downstreams: OnceLock<Arc<Mutex<Downstreams>>>,
    buffers: Mutex<Weak<UpstreamBuffers>>,
    closed: AtomicBool,
}

#[derive(Default)]
struct Entries {
    connections: Vec<Weak<Shared>>,
    dialing: Vec<Weak<Flight>>,
}

// PoolKey includes the downstream identity and the PROXY version. Keep DNS
// candidates out of the key: a new answer can overlap multiple old answers.
type Downstreams = HashMap<Arc<PoolKey>, Weak<Bucket>>;

// Only live flights and published connections keep their bucket registered.
// The map lock is never held while probing sockets or evicting idle entries.
struct Bucket {
    key: Arc<PoolKey>,
    registry: Weak<Mutex<Downstreams>>,
    entries: Mutex<Entries>,
}

impl Drop for Bucket {
    fn drop(&mut self) {
        let Some(registry) = self.registry.upgrade() else {
            return;
        };
        let mut map = registry.lock().unwrap_or_else(|p| p.into_inner());
        // A concurrent checkout can replace a dead Weak before we get here.
        if map
            .get(&self.key)
            .is_some_and(|old| std::ptr::eq(old.as_ptr(), self))
        {
            map.remove(&self.key);
        }
    }
}

#[derive(Clone)]
pub(super) struct Route {
    pub key: Arc<PoolKey>,
    pub version: ProxyHttpVersion,
    pub endpoint: Endpoint,
}

impl Route {
    fn matches(&self, route: &Self, peers: Candidates<'_>) -> bool {
        #[cfg(test)]
        ROUTE_CHECKS.set(ROUTE_CHECKS.get() + 1);
        self.version == route.version && self.key == route.key && peers.contains(self.endpoint)
    }
}

// Single-flight covers DNS-resolved TCP/TLS/QUIC and protocol SETTINGS.
// Each waiter retains its own admission, handshake deadline and request.
// Weak waiters allow cancellation without retaining a downstream task.
pub(super) struct Flight {
    route: Route,
    waiters: Mutex<Vec<Weak<Waker>>>,
    _bucket: Option<Arc<Bucket>>,
}

impl Flight {
    fn new(route: Route, bucket: Option<&Arc<Bucket>>) -> Arc<Self> {
        Arc::new(Self {
            route,
            waiters: Mutex::default(),
            _bucket: bucket.cloned(),
        })
    }
}

impl Drop for Flight {
    fn drop(&mut self) {
        for waiter in self.waiters.get_mut().unwrap_or_else(|p| p.into_inner()) {
            if let Some(waker) = waiter.upgrade() {
                waker.wake_by_ref();
            }
        }
    }
}

pub(super) struct Waiter {
    flight: Weak<Flight>,
    _waker: Arc<Waker>,
}

impl Waiter {
    pub fn pending(&self) -> bool {
        self.flight.strong_count() != 0
    }
}

pub(super) enum Checkout {
    Open(Stream),
    Dial(Arc<Flight>),
    Wait(Waiter),
}

impl Registry {
    #[cfg(test)]
    fn bucket_count(&self) -> usize {
        self.downstreams
            .get()
            .map_or(0, |registry| registry.lock().unwrap().len())
    }

    pub(in crate::reverse_proxy) fn close(&self) {
        self.closed.store(true, Ordering::Release);
        *self.shared.lock().unwrap_or_else(|p| p.into_inner()) = Entries::default();
        if let Some(registry) = self.downstreams.get() {
            *registry.lock().unwrap_or_else(|p| p.into_inner()) = HashMap::new();
        }
    }

    fn with_entries<T>(
        &self,
        key: &Arc<PoolKey>,
        op: impl FnOnce(&mut Entries, Option<&Arc<Bucket>>) -> T,
    ) -> Option<T> {
        if key.downstream().is_none() {
            // The common, unbound path needs neither a map nor a key hash.
            let mut shared = self.shared.lock().unwrap_or_else(|p| p.into_inner());
            return (!self.closed.load(Ordering::Acquire)).then(|| op(&mut shared, None));
        }
        let registry = self.downstreams.get_or_init(Default::default);
        let bucket = {
            let mut map = registry.lock().unwrap_or_else(|p| p.into_inner());
            if self.closed.load(Ordering::Acquire) {
                return None;
            }
            map.get(key).and_then(Weak::upgrade).unwrap_or_else(|| {
                let bucket = Arc::new(Bucket {
                    key: key.clone(),
                    registry: Arc::downgrade(registry),
                    entries: Mutex::default(),
                });
                map.insert(key.clone(), Arc::downgrade(&bucket));
                bucket
            })
        };
        let mut entries = bucket.entries.lock().unwrap_or_else(|p| p.into_inner());
        Some(op(&mut entries, Some(&bucket)))
    }

    pub(super) fn checkout(
        &self,
        route: Route,
        peers: Candidates<'_>,
        fields: RequestFields<'_>,
        waker: &Waker,
    ) -> io::Result<Checkout> {
        self.with_entries(&route.key, |entries, bucket| {
            entries.checkout(&route, peers, fields, waker, bucket)
        })
        .unwrap_or_else(|| Ok(Checkout::Dial(Flight::new(route, None))))
    }

    fn account(&self, hint: &BufferHint) -> Option<Arc<UpstreamBuffers>> {
        let mut current = self.buffers.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(buffers) = current.upgrade() {
            return Some(buffers);
        }
        let buffers = hint.upstream_buffers()?;
        *current = Arc::downgrade(&buffers);
        Some(buffers)
    }
}

impl Entries {
    fn checkout(
        &mut self,
        route: &Route,
        peers: Candidates<'_>,
        fields: RequestFields<'_>,
        waker: &Waker,
        bucket: Option<&Arc<Bucket>>,
    ) -> io::Result<Checkout> {
        self.connections.retain(|owner| owner.strong_count() > 0);
        self.dialing.retain(|flight| flight.strong_count() > 0);
        let mut probes = MAX_PROBES;
        for owner in self.connections.iter().rev().filter_map(Weak::upgrade) {
            if probes == 0 {
                break;
            }
            if owner.route.matches(route, peers) {
                if let Some(stream) = owner.try_open(fields, waker, &mut probes)? {
                    return Ok(Checkout::Open(stream));
                }
            }
        }
        for flight in self.dialing.iter().filter_map(Weak::upgrade) {
            if flight.route.matches(route, peers) {
                let waker = Arc::new(waker.clone());
                let mut waiters = flight.waiters.lock().unwrap_or_else(|p| p.into_inner());
                if waiters.len() == waiters.capacity() {
                    waiters.retain(|waiter| waiter.strong_count() > 0);
                }
                waiters.push(Arc::downgrade(&waker));
                return Ok(Checkout::Wait(Waiter {
                    flight: Arc::downgrade(&flight),
                    _waker: waker,
                }));
            }
        }
        let flight = Flight::new(route.clone(), bucket);
        self.dialing.push(Arc::downgrade(&flight));
        Ok(Checkout::Dial(flight))
    }
}

// Socket callbacks can run synchronously inside the protocol driver.
// Keep this lock separate and never drive I/O from inside a wake.
#[derive(Default)]
pub(super) struct Signal(Mutex<Listeners>);

#[derive(Default)]
struct Listeners {
    active: Vec<(u64, Waker)>,
    driver: Option<Arc<Driver>>,
}

impl Listeners {
    fn wake_all(&self) {
        for (_, waker) in &self.active {
            waker.wake_by_ref();
        }
    }

    fn arm(&self, when: Instant) -> bool {
        self.driver.as_ref().is_some_and(|driver| driver.arm(when))
    }
}

impl Wake for Signal {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let listeners = self.0.lock().unwrap_or_else(|p| p.into_inner());
        // A single tunnel drives its own connection. Shared sockets use
        // one worker callback, independent of downstream backpressure.
        if !listeners.arm(Instant::now()) {
            listeners.wake_all();
        }
    }
}

// Coalesce readiness and transport deadlines onto a single worker timer.
// Idle connections still owe control frames, ACKs and QUIC retransmissions.
// A weak callback can never pin a checked-out or evicted connection.
struct Driver {
    owner: Weak<Shared>,
    timers: TimerService,
    next: Mutex<Option<(Instant, TimerId)>>,
}

impl Driver {
    fn arm(self: &Arc<Self>, when: Instant) -> bool {
        let mut next = self.next.lock().unwrap_or_else(|p| p.into_inner());
        if next.is_some_and(|(at, _)| at <= when) {
            return true;
        }
        let weak = Arc::downgrade(self);
        let Ok(id) = self.timers.schedule_at(when, move |timer| {
            if let Some(driver) = weak.upgrade() {
                driver.run(timer);
            }
        }) else {
            return false;
        };
        if let Some((_, old)) = next.replace((when, id)) {
            self.timers.cancel(old);
        }
        true
    }

    fn run(self: &Arc<Self>, timer: TimerId) {
        let Some(owner) = self.owner.upgrade() else {
            return;
        };
        let mut state = owner.lock();
        let mut next = self.next.lock().unwrap_or_else(|p| p.into_inner());
        if next.map(|(_, id)| id) != Some(timer) {
            return;
        }
        *next = None;
        drop(next);
        if !owner
            .listeners()
            .driver
            .as_ref()
            .is_some_and(|driver| Arc::ptr_eq(driver, self))
        {
            return;
        }
        // GOAWAY prevents reuse but in-flight streams keep their driver.
        let idle = state.users == 0;
        if state.drive().is_err()
            || (idle && !state.io.reusable())
            || state.io.deadline().is_some_and(|d| !self.arm(d))
        {
            let mut listeners = owner.listeners();
            listeners.driver = None;
            listeners.wake_all();
            drop(listeners);
            if idle {
                if let Some(pool) = owner.pool.upgrade() {
                    pool.take_extended(&owner);
                }
            }
        }
    }
}

impl Drop for Driver {
    fn drop(&mut self) {
        if let Some((_, id)) = self
            .next
            .get_mut()
            .unwrap_or_else(|p| p.into_inner())
            .take()
        {
            self.timers.cancel(id);
        }
    }
}

pub(in crate::reverse_proxy) struct Shared {
    route: Route,
    pool: Weak<Pool>,
    signal: Arc<Signal>,
    state: Mutex<State>,
    _descriptor: Permit,
}

struct State {
    io: Box<dyn Multiplexer>,
    users: usize,
    failure: Option<io::ErrorKind>,
    published: bool,
    _bucket: Option<Arc<Bucket>>,
    account: Option<Arc<UpstreamBuffers>>,
    charged: usize,
    private_limit: Option<usize>,
}

impl State {
    fn private_charge(&self) -> usize {
        if self.account.is_some() {
            0
        } else {
            self.private_limit
                .unwrap_or_else(|| self.io.buffered_bytes())
        }
    }

    fn charge(&mut self) -> io::Result<()> {
        if let Some(account) = &self.account {
            let bytes = self.io.buffered_bytes();
            if !account.resize(self.charged, bytes) {
                return Err(io::ErrorKind::OutOfMemory.into());
            }
            self.charged = bytes;
        } else if self
            .private_limit
            .is_some_and(|limit| self.io.buffered_bytes() > limit)
        {
            return Err(io::ErrorKind::OutOfMemory.into());
        }
        Ok(())
    }

    fn drive(&mut self) -> io::Result<()> {
        if let Some(kind) = self.failure {
            return Err(kind.into());
        }
        let result = self.io.drive().and_then(|()| self.charge());
        // A driver or sibling can hit the worker budget first. Nobody
        // sharing this transport should report that as a backend failure.
        if let Err(error) = &result {
            self.failure = Some(if crate::reverse_proxy::local_pressure(error) {
                io::ErrorKind::OutOfMemory
            } else {
                io::ErrorKind::ConnectionAborted
            });
        }
        result
    }

    fn open(&mut self, fields: RequestFields<'_>, waker: &Waker) -> io::Result<Option<u64>> {
        let Some(id) = self.io.open(fields, waker)? else {
            return Ok(None);
        };
        if let Err(error) = self.charge() {
            // No I/O intervenes between open and release. The parser stays
            // synchronized, and unsent headers cannot affect other streams.
            self.io.release(id);
            self.charge()?;
            return Err(error);
        }
        self.users += 1;
        Ok(Some(id))
    }
}

impl Drop for State {
    fn drop(&mut self) {
        if let Some(account) = &self.account {
            account.resize(self.charged, 0);
        }
    }
}

impl Shared {
    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn listeners(&self) -> std::sync::MutexGuard<'_, Listeners> {
        self.signal.0.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn driver(self: &Arc<Self>, pool: &Pool) -> Arc<Driver> {
        Arc::new(Driver {
            owner: Arc::downgrade(self),
            timers: pool.timers.clone(),
            next: Mutex::default(),
        })
    }

    fn attach(self: &Arc<Self>, id: u64, waker: &Waker) -> Stream {
        self.listeners().active.push((id, waker.clone()));
        Stream {
            owner: self.clone(),
            id,
        }
    }

    fn try_open(
        self: &Arc<Self>,
        fields: RequestFields<'_>,
        waker: &Waker,
        probes: &mut usize,
    ) -> io::Result<Option<Stream>> {
        let Some(pool) = self.pool.upgrade() else {
            return Ok(None);
        };
        let mut state = self.lock();
        // The worker limits both protocols. The peer can grant fewer
        // streams, which the transport checks again when reserving a slot.
        if state.failure.is_some() || state.users >= pool.stream_limit || !state.io.reusable() {
            return Ok(None);
        }
        let idle = state.users == 0;
        *probes -= 1;
        // Consume queued FIN, GOAWAY and new peer limits before committing
        // a request. A stale idle connection is simply a pool miss.
        if state.drive().is_err() || !state.io.reusable() {
            if idle {
                pool.take_extended(self);
                self.listeners().driver = None;
            } else if state.failure.is_some() {
                // GOAWAY already notified the excluded streams.
                self.listeners().wake_all();
            }
            return Ok(None);
        }
        // An idle origin may need a later MAX_STREAMS or SETTINGS before
        // taking new work. Keep its original expiry and control driver until
        // a slot has actually been reserved. open() never writes to the wire.
        let opened = state.open(fields, waker);
        if idle {
            if let Ok(Some(id)) = opened {
                self.listeners().driver = None;
                if !pool.take_extended(self) {
                    state.io.release(id);
                    state.users -= 1;
                    return Ok(None);
                }
            } else if let Some(driver) = &self.listeners().driver {
                driver.arm(Instant::now());
            }
        }
        if state.users == 2 && matches!(opened, Ok(Some(_))) {
            let mut listeners = self.listeners();
            listeners.driver = Some(self.driver(&pool));
            // Cover in-flight readiness previously routed to the sole
            // listener, even if that downstream is now backpressured.
            listeners.arm(Instant::now());
        }
        Ok(opened?.map(|id| self.attach(id, waker)))
    }

    fn park(self: &Arc<Self>, state: &mut State) {
        let Some(pool) = self.pool.upgrade() else {
            return;
        };
        if !state.published || pool.limit == 0 || !state.io.reusable() {
            return;
        }
        let driver = self.driver(&pool);
        self.listeners().driver = Some(driver.clone());
        if driver.arm(Instant::now()) {
            pool.put_extended(self.route.key.clone(), self.clone());
        }
    }
}

pub(in crate::reverse_proxy) struct Stream {
    owner: Arc<Shared>,
    id: u64,
}

impl Stream {
    pub(super) fn first(
        worker: &crate::ExchangeContext,
        route: Route,
        signal: Arc<Signal>,
        (io, permit): (Box<dyn Multiplexer>, Permit),
        fields: RequestFields<'_>,
        waker: &Waker,
        probe: bool,
    ) -> io::Result<Self> {
        let account = worker
            .upstream_buffers
            .as_ref()
            .and_then(|hint| worker.upstreams.extended.account(hint));
        // Probes have no downstream lease for a private charge. Skip this
        // round without a health verdict when all records are in use.
        if probe && worker.upstream_buffers.is_some() && account.is_none() {
            return Err(io::ErrorKind::OutOfMemory.into());
        }
        // With no spare admission record this connection stays private.
        // Unlike tunnels, an ordinary reader reports its lease only once.
        // Reserve room for one receive window, framing, control queues and
        // header decompression, and enforce that ceiling throughout I/O.
        const PRIVATE_HEADROOM: usize = 256 * 1024;
        let private_limit = (worker.upstream_buffers.is_some()
            && account.is_none()
            && !fields.iter().any(|&(name, _)| name == b":protocol"))
        .then(|| io.buffered_bytes().saturating_add(PRIVATE_HEADROOM));
        let mut state = State {
            io,
            users: 0,
            failure: None,
            published: false,
            _bucket: None,
            account,
            charged: 0,
            private_limit,
        };
        let id = state
            .open(fields, waker)?
            .ok_or(io::ErrorKind::NotConnected)?;
        let owner = Arc::new(Shared {
            route,
            pool: Arc::downgrade(&worker.upstreams),
            signal,
            state: Mutex::new(state),
            _descriptor: permit,
        });
        Ok(owner.attach(id, waker))
    }

    // Publish after SETTINGS and the first request bytes. A slow application
    // response must not hold up unrelated streams to the same origin.
    pub(super) fn publish(&self, worker: &crate::ExchangeContext, flight: Option<&Arc<Flight>>) {
        worker
            .upstreams
            .extended
            .with_entries(&self.owner.route.key, |entries, bucket| {
                // A private bucket can stay idle for the lifetime of a
                // downstream. Unlink the completed flight now so its Weak
                // does not retain the allocation until the next request.
                if let (Some(_), Some(flight)) = (bucket, flight) {
                    entries
                        .dialing
                        .retain(|f| !std::ptr::eq(f.as_ptr(), Arc::as_ptr(flight)));
                    if entries.dialing.is_empty() {
                        entries.dialing = Vec::new();
                    }
                }
                let mut state = self.owner.lock();
                // If admission had no spare record, keep this one connection private
                // and charge it to its only downstream lease as before.
                if state.failure.is_none()
                    && !state.published
                    && state.io.reusable()
                    && (state.account.is_some() || worker.upstream_buffers.is_none())
                {
                    state.published = true;
                    state._bucket = bucket.cloned();
                    if bucket.is_some() && entries.connections.capacity() == 0 {
                        entries.connections.reserve_exact(1);
                    }
                    entries.connections.push(Arc::downgrade(&self.owner));
                }
            });
    }

    fn with_io<T>(
        &self,
        op: impl FnOnce(&mut dyn Multiplexer, u64) -> io::Result<T>,
    ) -> io::Result<T> {
        let mut state = self.owner.lock();
        if let Some(kind) = state.failure {
            return Err(kind.into());
        }
        let result = op(state.io.as_mut(), self.id);
        if let Err(error) = state.charge() {
            state.failure = Some(error.kind());
            self.owner.listeners().wake_all();
            return Err(error);
        }
        // Even a read returning WouldBlock can send new flow-control credit
        // and advance the loss timer. Body readers cannot return deadlines.
        if let Some(at) = state.io.deadline() {
            self.owner.listeners().arm(at);
        }
        result
    }

    pub(super) fn drive(&self) -> io::Result<()> {
        let mut state = self.owner.lock();
        let failed = state.failure.is_some();
        let result = state.drive();
        if !failed && state.failure.is_some() {
            self.owner.listeners().wake_all();
        }
        result
    }

    pub(in crate::reverse_proxy) fn interest(&self, read: bool, write: bool) {
        self.owner.lock().io.interest(self.id, read, write);
    }

    // ExchangePoll::Receive and the response reader cannot return a timer
    // deadline. Drive QUIC loss recovery even with one backpressured user.
    pub(super) fn maintain_quic(&self) -> Result<(), u16> {
        if self.owner.route.version == ProxyHttpVersion::V3 {
            let pool = self.owner.pool.upgrade().ok_or(503u16)?;
            let mut listeners = self.owner.listeners();
            if listeners.driver.is_none() {
                let driver = self.owner.driver(&pool);
                if !driver.arm(Instant::now()) {
                    return Err(503);
                }
                listeners.driver = Some(driver);
            }
        }
        Ok(())
    }

    pub(in crate::reverse_proxy) fn deadline(&self) -> Option<Instant> {
        let state = self.owner.lock();
        state
            .io
            .deadline()
            .filter(|&at| !self.owner.listeners().arm(at))
    }

    pub(super) fn buffered_bytes(&self) -> usize {
        self.owner.lock().private_charge()
    }

    pub(super) fn response_info(&self) -> (usize, bool) {
        let state = self.owner.lock();
        (state.private_charge(), state.io.trailers_possible(self.id))
    }

    pub(in crate::reverse_proxy) fn is_http2(&self) -> bool {
        self.owner.route.version == ProxyHttpVersion::V2
    }

    pub(super) fn started(&self) -> bool {
        self.owner.lock().io.started(self.id)
    }

    pub(super) fn has_trailers(&self) -> bool {
        self.owner.lock().io.has_trailers(self.id)
    }

    pub(super) fn take_trailers(&self) -> Vec<crate::Header> {
        let mut state = self.owner.lock();
        let fields = state.io.take_trailers(self.id);
        // Taking a validated section only shrinks this connection's charge.
        if fields.capacity() != 0 {
            let _ = state.charge();
        }
        fields
    }

    pub(in crate::reverse_proxy) fn send_trailers(
        &self,
        fields: RequestFields<'_>,
    ) -> io::Result<()> {
        self.with_io(|io, id| io.send_trailers(id, fields))
    }

    pub(super) fn poll_head(&self, end_request: bool) -> io::Result<Option<Vec<Field>>> {
        self.with_io(|io, id| io.poll_head(id, end_request))
    }

    pub(in crate::reverse_proxy) fn shutdown(&self) -> io::Result<()> {
        self.with_io(|io, id| io.shutdown(id))
    }

    pub(super) fn read(&self, buf: &mut [u8]) -> io::Result<usize> {
        self.with_io(|io, id| io.read(id, buf))
    }

    pub(in crate::reverse_proxy) fn write(&self, buf: &[u8]) -> io::Result<usize> {
        self.with_io(|io, id| io.write(id, buf))
    }

    pub(in crate::reverse_proxy) fn flush(&self) -> io::Result<()> {
        self.with_io(|io, id| io.flush(id))
    }
}

impl Drop for Stream {
    fn drop(&mut self) {
        let mut state = self.owner.lock();
        state.users -= 1;
        {
            let mut listeners = self.owner.listeners();
            listeners.active.retain(|(id, _)| *id != self.id);
            if state.users == 1 && self.owner.route.version != ProxyHttpVersion::V3 {
                listeners.driver = None;
                listeners.wake_all();
            }
        }
        state.io.release(self.id);
        if state.failure.is_some() {
            return;
        }
        if state.drive().is_err() {
            self.owner.listeners().wake_all();
        } else if state.users == 0 {
            self.owner.park(&mut state);
        } else if state.users > 1 || self.owner.route.version == ProxyHttpVersion::V3 {
            // A reset can advance the next QUIC retransmission deadline.
            if let Some(at) = state.io.deadline() {
                self.owner.listeners().arm(at);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admission::Admission;
    use crate::reverse_proxy::proxy_protocol_tests::downstream;
    use crate::{ReverseProxyHandler, RouteConfig, SendProxyProtocol};
    use std::sync::atomic::{AtomicUsize, Ordering};

    pub(super) fn route(port: u16) -> Route {
        Route {
            key: Arc::new(PoolKey {
                proxy: None,
                proxy_host: None,
                site: None,
                authority: "example.test".into(),
                tls: None,
            }),
            version: ProxyHttpVersion::V2,
            endpoint: Endpoint::Ip(RemoteEndpoint::new(([127, 0, 0, 1], port).into()).unwrap()),
        }
    }

    pub(super) fn proxy_handler(port: u16) -> ReverseProxyHandler {
        let config = RouteConfig {
            proxy_pass: Some(format!("127.0.0.1:{port}")),
            proxy_http_version: Some(ProxyHttpVersion::V2),
            send_proxy_protocol: Some(SendProxyProtocol::V2),
            ..Default::default()
        };
        ReverseProxyHandler::from_route(&config, None, &Default::default()).unwrap()
    }

    #[test]
    fn downstream_dials_skip_other_owners_and_retire_on_cancel() {
        let registry = Registry::default();
        let handler = proxy_handler(80);
        let requests: Vec<_> = (0..128).map(|_| downstream(None)).collect();
        let checkout = |request, port| {
            let mut target = route(port);
            target.key = handler.start(request, false).unwrap().origin.key.clone();
            let peers = [target.endpoint.ip()];
            registry
                .checkout(target, Candidates::Ip(&peers), &[], Waker::noop())
                .unwrap()
        };
        ROUTE_CHECKS.set(0);
        let mut leaders = Vec::new();
        for req in &requests {
            let Checkout::Dial(flight) = checkout(req, 80) else {
                panic!("different downstream joined the dial")
            };
            leaders.push(flight);
        }
        assert_eq!(ROUTE_CHECKS.get(), 0);
        assert_eq!(registry.bucket_count(), requests.len());
        let mut changed = leaders[0].route.clone();
        let old = changed.endpoint.ip();
        changed.endpoint = route(81).endpoint;
        let new = changed.endpoint.ip();
        let Checkout::Wait(overlap) = registry
            .checkout(changed, Candidates::Ip(&[new, old]), &[], Waker::noop())
            .unwrap()
        else {
            panic!("an overlapping DNS answer missed the existing flight")
        };
        assert_eq!(ROUTE_CHECKS.get(), 1);
        // Same key, but DNS now points elsewhere. Both flights must survive
        // until their own cancellation, without waking the other's waiters.
        let Checkout::Dial(second) = checkout(&requests[0], 81) else {
            panic!("a stale DNS answer joined the dial")
        };
        let Checkout::Wait(waiter) = checkout(&requests[0], 81) else {
            panic!("same downstream missed its flight")
        };
        assert!(ROUTE_CHECKS.get() <= 4);
        drop(leaders);
        assert!(!overlap.pending());
        assert!(waiter.pending());
        assert_eq!(registry.bucket_count(), 1);
        drop(second);
        assert!(!waiter.pending());
        assert_eq!(registry.bucket_count(), 0);
        let Checkout::Dial(_draining) = checkout(&requests[0], 80) else {
            panic!("cancelled dial retained")
        };
        registry.close();
        let Checkout::Dial(_late) = checkout(&requests[0], 80) else {
            panic!("closed registry retained a dial")
        };
        assert!(matches!(checkout(&requests[0], 80), Checkout::Dial(_)));
        assert_eq!(registry.bucket_count(), 0);
    }

    #[derive(Default)]
    struct Count(AtomicUsize);
    impl Wake for Count {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    #[test]
    fn only_matching_dials_wait_and_cancellation_notifies_live_waiters_once() {
        let registry = Registry::default();
        let count = Arc::new(Count::default());
        let waker = Waker::from(count.clone());
        let checkout = |route: Route| {
            let peers = [route.endpoint.ip()];
            registry
                .checkout(route, Candidates::Ip(&peers), &[], &waker)
                .unwrap()
        };
        let primary = route(80);
        let Checkout::Dial(leader) = checkout(primary.clone()) else {
            panic!()
        };
        let Checkout::Wait(waiter) = checkout(primary.clone()) else {
            panic!()
        };
        assert!(waiter.pending());
        for _ in 0..100 {
            assert!(matches!(checkout(primary.clone()), Checkout::Wait(_)));
        }
        assert!(matches!(checkout(route(81)), Checkout::Dial(_)));
        let mut other = primary.clone();
        other.version = ProxyHttpVersion::V3;
        assert!(matches!(checkout(other), Checkout::Dial(_)));
        let mut other = primary.clone();
        other.key = Arc::new(PoolKey {
            proxy: None,
            proxy_host: None,
            site: None,
            authority: "other.test".into(),
            tls: None,
        });
        assert!(matches!(checkout(other), Checkout::Dial(_)));
        // A different route Host must not join another virtual host's dial.
        let mut custom = route(80);
        Arc::get_mut(&mut custom.key).unwrap().proxy_host = Some("custom.test".into());
        let Checkout::Dial(_custom_leader) = checkout(custom.clone()) else {
            panic!("custom authority joined the default dial")
        };
        assert!(matches!(checkout(custom), Checkout::Wait(_)));
        let mut other = route(80);
        Arc::get_mut(&mut other.key).unwrap().proxy_host = Some("other.test".into());
        assert!(matches!(checkout(other), Checkout::Dial(_)));
        // An identical origin in another site cannot join this dial.
        let mut local = route(80);
        Arc::get_mut(&mut local.key).unwrap().site = Some(Arc::new(("api.test".into(), None)));
        assert!(matches!(checkout(local), Checkout::Dial(_)));
        drop(leader);
        assert!(!waiter.pending());
        assert_eq!(count.0.load(Ordering::Relaxed), 1);
        assert!(matches!(checkout(primary), Checkout::Dial(_)));
        assert!(registry.downstreams.get().is_none());
    }

    #[test]
    fn shared_worker_charge_survives_partial_release_and_is_refunded_on_last_drop() {
        let registry = Registry::default();
        let admission = Admission::new(1024);
        let hint = admission.buffer_hint();
        let first = registry.account(&hint).unwrap();
        let second = registry.account(&hint).unwrap();
        assert!(Arc::ptr_eq(&first, &second));
        assert!(first.resize(0, 640));
        assert!(!second.resize(0, 400));
        assert_eq!(hint.free_bytes(), 384);
        assert!(second.resize(0, 300));
        assert!(first.resize(640, 0));
        drop(first);
        assert_eq!(hint.free_bytes(), 724);
        drop(second);
        assert_eq!(hint.free_bytes(), 1024);
    }
}

#[cfg(test)]
mod driver_tests {
    use super::*;
    use crate::{ExchangeContext, HttpConfig, ReverseProxyHandler, admission::Admission};
    use aeg_maia::net::{ConnectOptions, ConnectRequest, Connector};
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    #[derive(Default)]
    struct Count(AtomicUsize);
    impl Wake for Count {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn read_frame(peer: &mut TcpStream) -> u8 {
        let mut header = [0; 9];
        peer.read_exact(&mut header).unwrap();
        let len = u32::from_be_bytes([0, header[0], header[1], header[2]]);
        peer.read_exact(&mut vec![0; len as usize]).unwrap();
        header[3]
    }

    fn open_http2(
        worker: &ExchangeContext,
        listener: &TcpListener,
        probe: bool,
    ) -> Result<Stream, u16> {
        let handler =
            ReverseProxyHandler::from_authority(&listener.local_addr().unwrap().to_string())
                .unwrap()
                .with_http_version(ProxyHttpVersion::V2)
                .unwrap();
        connect_http2(
            worker,
            &handler,
            &crate::reverse_proxy::tests::test_request(),
            probe,
        )
        .map(|(stream, _)| stream)
    }

    fn connect_http2(
        worker: &ExchangeContext,
        handler: &ReverseProxyHandler,
        request: &crate::Request,
        probe: bool,
    ) -> Result<(Stream, Option<Arc<Flight>>), u16> {
        let mut relay = handler.start(request, false)?;
        if probe {
            // A health probe has no downstream selection or buffer lease.
            relay.selected = None;
            relay.poolable = false;
        }
        let mut opening = relay.opening.take().unwrap();
        let end = Instant::now() + Duration::from_secs(3);
        while opening
            .connect(&mut relay, worker, Waker::noop())?
            .is_some()
        {
            assert!(Instant::now() < end);
            worker.connector.dispatch_network_events().unwrap();
            std::thread::yield_now();
        }
        Ok((opening.stream.take().unwrap(), opening.flight.take()))
    }

    #[test]
    fn downstream_connections_skip_unrelated_active_and_idle_sockets() {
        use crate::reverse_proxy::proxy_protocol_tests::downstream;

        let worker = ExchangeContext::new(
            Connector::new(),
            TimerService::new(),
            &HttpConfig::default(),
        );
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let handler = super::tests::proxy_handler(listener.local_addr().unwrap().port());
        let requests: Vec<_> = (0..8).map(|_| downstream(None)).collect();
        let open = |req| connect_http2(&worker, &handler, req, false).unwrap().0;
        let mut peers = Vec::new();
        let mut streams = Vec::new();
        ROUTE_CHECKS.set(0);
        for req in &requests {
            let (stream, flight) = connect_http2(&worker, &handler, req, false).unwrap();
            let flight = flight.expect("first dial");
            let mut peer = listener.accept().unwrap().0;
            peer.write_all(&[0, 0, 0, 4, 0, 0, 0, 0, 0]).unwrap();
            let end = Instant::now() + Duration::from_secs(3);
            while !stream.started() {
                assert!(stream.poll_head(false).unwrap().is_none());
                assert!(Instant::now() < end);
            }
            stream.publish(&worker, Some(&flight));
            // A published connection must not pin its completed flight,
            // even if there is no second request to trim dead references.
            assert_eq!(Arc::weak_count(&flight), 0);
            streams.push(stream);
            peers.push(peer);
        }
        assert_eq!(ROUTE_CHECKS.get(), 0);
        let registry = &worker.upstreams.extended;
        assert_eq!(registry.bucket_count(), requests.len());
        let first = Arc::downgrade(&streams[0].owner);
        let sibling = open(&requests[0]);
        assert!(Arc::ptr_eq(&sibling.owner, &streams[0].owner));
        assert_eq!(ROUTE_CHECKS.get(), 1);
        drop((sibling, streams));
        let reused = open(&requests[0]);
        assert!(first.ptr_eq(&Arc::downgrade(&reused.owner)));
        assert_eq!(ROUTE_CHECKS.get(), 2);
        drop(reused);
        worker.close_downstream(requests[0].proxy_transport().unwrap());
        assert_eq!(first.strong_count(), 0);
        assert_eq!(registry.bucket_count(), requests.len() - 1);
        // A failed active connection is never parked. A live one can finish
        // during worker drain but must not re-publish or return to idle.
        let failed = open(&requests[1]);
        failed.owner.lock().failure = Some(io::ErrorKind::ConnectionAborted);
        drop(failed);
        assert_eq!(registry.bucket_count(), requests.len() - 2);
        let draining = open(&requests[2]);
        let weak = Arc::downgrade(&draining.owner);
        worker.upstreams.close();
        assert_eq!(registry.bucket_count(), 0);
        drop(draining);
        assert_eq!(weak.strong_count(), 0);
    }

    #[test]
    fn only_downstream_requests_can_fall_back_to_a_private_charge() {
        let mut worker = ExchangeContext::new(
            Connector::new(),
            TimerService::new(),
            &HttpConfig::default(),
        );
        let hint = Admission::new(1 << 20).buffer_hint();
        let records: Vec<_> = std::iter::from_fn(|| hint.upstream_buffers()).collect();
        worker.upstream_buffers = Some(hint);
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let ordinary = open_http2(&worker, &listener, false).unwrap();
        assert!(ordinary.buffered_bytes() >= 256 * 1024);
        assert!(matches!(open_http2(&worker, &listener, true), Err(503)));
        drop(records);
        let probe = open_http2(&worker, &listener, true).unwrap();
        assert_eq!(probe.buffered_bytes(), 0);
    }

    #[test]
    fn shared_charge_failure_stays_local_for_all_siblings() {
        for driver in [false, true] {
            let mut worker = ExchangeContext::new(
                Connector::new(),
                TimerService::new(),
                &HttpConfig::default(),
            );
            let hint = Admission::new(1 << 20).buffer_hint();
            let pressure = hint.upstream_buffers().unwrap();
            worker.upstream_buffers = Some(hint);
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let first = open_http2(&worker, &listener, false).unwrap();
            let mut peer = listener.accept().unwrap().0;
            let end = Instant::now() + Duration::from_secs(3);
            peer.write_all(&[0, 0, 0, 4, 0, 0, 0, 0, 0]).unwrap();
            while !first.started() {
                assert!(first.poll_head(false).unwrap().is_none());
                assert!(Instant::now() < end);
            }
            first.publish(&worker, None);
            let sibling = open_http2(&worker, &listener, false).unwrap();
            assert!(Arc::ptr_eq(&first.owner, &sibling.owner));
            sibling.drive().unwrap();
            let spare = worker.upstream_buffers.as_ref().unwrap().free_bytes();
            assert!(pressure.resize(0, spare));
            // The new response head grows the shared connection's charge.
            peer.write_all(&[0, 0, 1, 1, 4, 0, 0, 0, 1, 0x88]).unwrap();
            loop {
                let result = if driver { first.drive() } else { first.flush() };
                if let Err(e) = result {
                    assert_eq!(e.kind(), io::ErrorKind::OutOfMemory);
                    break;
                }
                assert!(Instant::now() < end);
            }
            assert_eq!(
                sibling.poll_head(false).unwrap_err().kind(),
                io::ErrorKind::OutOfMemory
            );
            assert_eq!(
                sibling.drive().unwrap_err().kind(),
                io::ErrorKind::OutOfMemory
            );
        }
    }

    #[test]
    fn shared_readiness_drives_once_and_wakes_only_the_ready_tunnel() {
        let timers = TimerService::new();
        let connector = Connector::new();
        let worker =
            ExchangeContext::new(connector.clone(), timers.clone(), &HttpConfig::default());
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let route = super::tests::route(listener.local_addr().unwrap().port());
        let mut attempt = connector
            .connect(ConnectRequest::new(
                route.endpoint.ip(),
                ConnectOptions::default().with_tcp_nodelay(true),
            ))
            .unwrap();
        let mut peer = listener.accept().unwrap().0;
        peer.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
        peer.set_nodelay(true).unwrap();
        let end = Instant::now() + Duration::from_secs(3);
        let socket = loop {
            if let Some(socket) = attempt.poll().unwrap() {
                break socket;
            }
            assert!(Instant::now() < end);
        };
        let signal = Arc::new(Signal::default());
        let client = crate::v2::client::Client::new(socket, &signal.clone().into()).unwrap();
        let fields: &[(&[u8], &[u8])] = &[
            (b":method", b"CONNECT"),
            (b":protocol", b"websocket"),
            (b":authority", b"example.test"),
        ];
        let counters: Vec<_> = (0..128).map(|_| Arc::new(Count::default())).collect();
        let first = Stream::first(
            &worker,
            route.clone(),
            signal.clone(),
            (Box::new(client), worker.upstreams.reserve_socket().unwrap()),
            fields,
            &counters[0].clone().into(),
            false,
        )
        .unwrap();
        assert!(first.poll_head(false).unwrap().is_none());
        let mut preface = [0; 24];
        peer.read_exact(&mut preface).unwrap();
        assert_eq!(read_frame(&mut peer), 4);
        peer.write_all(&[0, 0, 6, 4, 0, 0, 0, 0, 0, 0, 8, 0, 0, 0, 1])
            .unwrap();
        while !first.started() {
            assert!(first.poll_head(false).unwrap().is_none());
            assert!(Instant::now() < end);
        }
        assert_eq!(read_frame(&mut peer), 4);
        assert_eq!(read_frame(&mut peer), 1);
        first.publish(&worker, None);
        let mut streams = vec![first];
        for count in &counters[1..] {
            let Checkout::Open(stream) = worker
                .upstreams
                .extended
                .checkout(
                    route.clone(),
                    Candidates::Ip(&[route.endpoint.ip()]),
                    fields,
                    &count.clone().into(),
                )
                .unwrap()
            else {
                panic!("pool miss")
            };
            stream.drive().unwrap();
            assert_eq!(read_frame(&mut peer), 1);
            assert_eq!(read_frame(&mut peer), 8);
            streams.push(stream);
        }
        let mut heads = Vec::new();
        for s in &streams {
            heads.extend([0, 0, 1, 1, 4, 0, 0, 0, s.id as u8, 0x88]);
        }
        peer.write_all(&heads).unwrap();
        for stream in &streams {
            while stream.poll_head(false).unwrap().is_none() {
                assert!(Instant::now() < end);
            }
            stream.interest(true, false);
        }
        timers.dispatch(10);
        for count in &counters {
            count.0.store(0, Ordering::Relaxed);
        }
        peer.write_all(&[0, 0, 1, 0, 0, 0, 0, 0, 123, b'A'])
            .unwrap();
        signal.wake_by_ref();
        signal.wake_by_ref();
        assert!(counters.iter().all(|c| c.0.load(Ordering::Relaxed) == 0));
        while counters[61].0.load(Ordering::Relaxed) == 0 {
            timers.dispatch(1);
            connector.dispatch_network_events().unwrap();
            assert!(Instant::now() < end);
        }
        for (i, count) in counters.iter().enumerate() {
            assert_eq!(count.0.load(Ordering::Relaxed), usize::from(i == 61));
        }
        let mut out = [0];
        assert_eq!(streams[61].read(&mut out).unwrap(), 1);
        assert_eq!(out, [b'A']);
        streams.truncate(2);
        timers.dispatch(10);
        // A shared close deadline belongs to the driver, then returns to
        // the sole survivor when the other streams are cancelled.
        assert_eq!(
            streams[0].shutdown().unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        // Operations that install a transport timer must notify the driver
        // even if the caller cannot separately request a deadline.
        assert_eq!(timers.len(), 1);
        assert!(streams[0].deadline().is_none());
        assert_eq!(timers.len(), 1);
        signal.wake_by_ref();
        streams.truncate(1);
        assert!(streams[0].deadline().is_some());
        let prior = counters[0].0.load(Ordering::Relaxed);
        signal.wake_by_ref();
        assert_eq!(counters[0].0.load(Ordering::Relaxed), prior + 1);
        assert_eq!(timers.dispatch(10), 0);
    }
}
