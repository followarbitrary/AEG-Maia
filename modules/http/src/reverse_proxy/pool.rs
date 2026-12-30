//! HTTP/1.1 sockets and idle extended-CONNECT transports share one
//! worker-local expiry and eviction queue. Active transports live outside it.

use super::PoolKey;
use super::capacity::{self, Limit, Permit};
use super::dial::{Candidates, Endpoint};
use super::multiplexed::{Registry, Shared};
use super::proxy_protocol::Owner;
use crate::HttpConfig;
use aeg_maia::net::ConnectedConnection;
#[cfg(test)]
use aeg_maia::net::RemoteEndpoint;
use aeg_maia::timer::{TimerId, TimerService};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
#[cfg(test)]
use std::io::{ErrorKind, Read};
use std::sync::{Arc, Mutex, Weak};
use std::task::{Wake, Waker};
use std::time::{Duration, Instant};

pub(super) struct Socket {
    pub(super) connection: ConnectedConnection,
    pub(super) endpoint: Endpoint,
    pub(super) _descriptor: Permit,
    idle_wake: Option<Arc<IdleWake>>,
}

impl Socket {
    pub(super) fn new(
        connection: ConnectedConnection,
        endpoint: Endpoint,
        descriptor: Permit,
    ) -> Self {
        Self {
            connection,
            endpoint,
            _descriptor: descriptor,
            idle_wake: None,
        }
    }

    fn watch_idle(&mut self, pool: &Arc<Pool>, id: u64) {
        // Checkout replaced the connection's waker. A notification still
        // queued in the reactor must retain its original pool and idle ID.
        match self.idle_wake.as_mut().and_then(Arc::get_mut) {
            Some(wake) if wake.pool.as_ptr() == Arc::as_ptr(pool) => wake.id = id,
            _ => {
                self.idle_wake = Some(Arc::new(IdleWake {
                    pool: Arc::downgrade(pool),
                    id,
                }));
            }
        }
        let wake = self.idle_wake.as_ref().expect("installed idle wake");
        self.connection.watch_io(wake.clone().into());
    }
}

enum Resource {
    Http(Socket),
    Extended(Arc<Shared>),
}

struct Idle {
    key: Arc<PoolKey>,
    socket: Resource,
    expires: Instant,
    id: u64,
}

#[cfg(test)]
thread_local! {
    static KEY_CHECKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

// For small pools a bounded reverse walk is cheaper than maintaining both
// indexes. Once more sockets arrive, keep just the newest unindexed: it is
// often checked out immediately, without hashing or shifting other entries.
const SMALL_POOL: usize = 64;

#[derive(Default)]
struct Entries {
    recent: VecDeque<Idle>,
    // Increasing idle IDs also give global expiry and eviction order.
    older: BTreeMap<u64, Indexed>,
    latest: HashMap<IdleTarget, u64>,
    // Only populated for PROXY-enabled connections. Closing a downstream
    // removes its idle HTTP/1 and HTTP/2 transports without scanning the pool.
    downstreams: HashMap<Owner, DownstreamIdle>,
}

// Usually a downstream has only one idle socket. Keep that ID inline so a
// checkout/return pair does not free and allocate a tree on every request.
struct DownstreamIdle {
    first: u64,
    more: BTreeSet<u64>,
}

#[derive(PartialEq, Eq, Hash)]
enum IdleTarget {
    Http(Arc<PoolKey>, Endpoint),
    // The entry retains a strong reference while its address is indexed.
    Extended(usize),
}

impl Idle {
    fn matches_http(&self, key: &PoolKey, peers: Candidates<'_>) -> bool {
        #[cfg(test)]
        KEY_CHECKS.set(KEY_CHECKS.get() + 1);
        let pooled = self.key.as_ref();
        (std::ptr::eq(pooled, key) || pooled == key)
            && matches!(&self.socket, Resource::Http(s) if peers.contains(s.endpoint))
    }

    fn target(&self) -> IdleTarget {
        match &self.socket {
            Resource::Http(s) => IdleTarget::Http(self.key.clone(), s.endpoint),
            Resource::Extended(owner) => IdleTarget::Extended(Arc::as_ptr(owner) as usize),
        }
    }
}

// Link sockets sharing an endpoint in order of return. An idle wake can
// unlink a middle entry without scanning its siblings or any other origin.
struct Indexed {
    idle: Idle,
    previous: Option<u64>,
    next: Option<u64>,
}

impl Entries {
    fn len(&self) -> usize {
        self.older.len() + self.recent.len()
    }

    fn front(&self) -> Option<&Idle> {
        self.older
            .first_key_value()
            .map(|(_, node)| &node.idle)
            .or(self.recent.front())
    }

    fn pop_front(&mut self) -> Option<Idle> {
        if let Some((&id, _)) = self.older.first_key_value() {
            return self.remove(id);
        }
        self.remove_recent(0)
    }

    fn push_back(&mut self, idle: Idle) {
        if self.recent.len() == SMALL_POOL || !self.older.is_empty() {
            self.index_recent();
        }
        if let Some(owner) = idle.key.downstream() {
            self.downstreams
                .entry(owner.clone())
                .and_modify(|ids| {
                    ids.more.insert(idle.id);
                })
                .or_insert_with(|| DownstreamIdle {
                    first: idle.id,
                    more: BTreeSet::new(),
                });
        }
        self.recent.push_back(idle);
    }

    fn index_recent(&mut self) {
        while let Some(idle) = self.recent.pop_front() {
            let previous = self.latest.insert(idle.target(), idle.id);
            if let Some(id) = previous {
                self.older.get_mut(&id).unwrap().next = Some(idle.id);
            }
            self.older.insert(
                idle.id,
                Indexed {
                    idle,
                    previous,
                    next: None,
                },
            );
        }
    }

    fn get_mut(&mut self, id: u64) -> Option<&mut Idle> {
        self.recent
            .iter_mut()
            .find(|entry| entry.id == id)
            .or_else(|| self.older.get_mut(&id).map(|node| &mut node.idle))
    }

    fn detach(&mut self, idle: &Idle) {
        let Some(owner) = idle.key.downstream() else {
            return;
        };
        if let Some(ids) = self.downstreams.get_mut(owner) {
            if ids.first != idle.id {
                ids.more.remove(&idle.id);
            } else if let Some(next) = ids.more.pop_first() {
                ids.first = next;
            } else {
                self.downstreams.remove(owner);
            }
        }
    }

    fn remove_recent(&mut self, index: usize) -> Option<Idle> {
        let idle = self.recent.remove(index)?;
        self.detach(&idle);
        Some(idle)
    }

    fn remove(&mut self, id: u64) -> Option<Idle> {
        if let Some(i) = self.recent.iter().position(|entry| entry.id == id) {
            return self.remove_recent(i);
        }
        let node = self.older.remove(&id)?;
        if let Some(previous) = node.previous {
            self.older.get_mut(&previous).unwrap().next = node.next;
        }
        if let Some(next) = node.next {
            self.older.get_mut(&next).unwrap().previous = node.previous;
        } else if let Some(previous) = node.previous {
            *self.latest.get_mut(&node.idle.target()).unwrap() = previous;
        } else {
            self.latest.remove(&node.idle.target());
        }
        if self.older.is_empty() {
            self.latest = HashMap::new();
        }
        self.detach(&node.idle);
        Some(node.idle)
    }

    fn take_http(&mut self, key: &Arc<PoolKey>, peers: Candidates<'_>) -> Option<Idle> {
        if let Some(owner) = key.downstream() {
            let ids = self.downstreams.get(owner)?;
            if ids.more.is_empty() {
                // A private socket may belong to a different route or a
                // previous DNS answer. The owner alone never grants a hit.
                let id = ids.first;
                if let Some(i) = self.recent.iter().rposition(|entry| entry.id == id) {
                    if self.recent[i].matches_http(key, peers) {
                        return self.remove_recent(i);
                    }
                    return None;
                }
                if self.older.get(&id)?.idle.matches_http(key, peers) {
                    return self.remove(id);
                }
                return None;
            }
        }
        if let Some(i) = self
            .recent
            .iter()
            .rposition(|entry| entry.matches_http(key, peers))
        {
            return self.remove_recent(i);
        }
        if self.older.is_empty() {
            return None;
        }
        // Prefer the newest eligible socket globally, irrespective of DNS order.
        let id = peers
            .iter()
            .filter_map(|peer| self.latest.get(&IdleTarget::Http(key.clone(), peer)))
            .copied()
            .max()?;
        self.remove(id)
    }

    fn take_extended(&mut self, owner: &Arc<Shared>) -> Option<Idle> {
        if let Some(i) = self.recent.iter().rposition(|entry|
            matches!(&entry.socket, Resource::Extended(shared) if Arc::ptr_eq(shared, owner))) {
            return self.remove_recent(i);
        }
        let id = *self
            .latest
            .get(&IdleTarget::Extended(Arc::as_ptr(owner) as usize))?;
        self.remove(id)
    }
}

#[derive(Default)]
struct IdleQueue {
    entries: Entries,
    next_id: u64,
    timer: Option<Expiry>,
}

struct Expiry {
    id: TimerId,
    // The callback owns the only strong reference, including while dispatch
    // has selected it but is still waiting for the pool lock.
    pending: Weak<()>,
}

pub(crate) struct Pool {
    pub(super) timers: TimerService,
    pub(super) extended: Registry,
    pub(super) limit: usize,
    pub(super) stream_limit: usize,
    timeout: Duration,
    descriptors: Arc<Limit>,
    // Newest last. None permanently disables returns when the worker drains.
    idle: Mutex<Option<IdleQueue>>,
}

impl crate::ExchangeContext {
    pub(crate) fn close_downstream(&self, transport: &Arc<crate::ProxyTransport>) {
        // Mark before obtaining the idle lock, so late response drops and
        // background cache refreshes cannot put an orphan back in the pool.
        transport.close();
        let mut guard = self
            .upstreams
            .idle
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let Some(idle) = guard.as_mut() else { return };
        if let Some(ids) = idle.entries.downstreams.remove(&Owner::new(transport)) {
            for id in std::iter::once(ids.first).chain(ids.more) {
                idle.entries.remove(id);
            }
        }
    }
}

impl Pool {
    pub(crate) fn new(timers: TimerService, config: &HttpConfig) -> Arc<Self> {
        Arc::new(Self {
            timers,
            extended: Registry::default(),
            limit: config.proxy_pool_max_idle,
            stream_limit: config.max_concurrent_streams as usize,
            timeout: Duration::from_millis(config.proxy_pool_idle_timeout_ms),
            descriptors: capacity::socket_limit(),
            idle: Mutex::new((config.proxy_pool_max_idle != 0).then(IdleQueue::default)),
        })
    }

    /// Permits include connecting and busy sockets. On Linux, avoid toggling
    /// epoll for every request when a single ready batch can take us over
    /// the idle limit. Cap this allowance for small pools. This hint never
    /// changes the number of sockets admitted or retained by the pool.
    pub(crate) fn keep_downstream_watch(&self) -> bool {
        let margin = if cfg!(target_os = "linux") {
            (self.limit / 2).min(crate::CONNECTIONS_PER_TICK)
        } else {
            0
        };
        self.limit != 0 && self.descriptors.used() <= self.limit.saturating_add(margin)
    }

    /// In-flight requests include those without a socket. Do not delay
    /// filling a cold pool or wait for returns once draining has begun.
    #[cfg(target_os = "linux")]
    pub(super) fn can_recheck(&self, yields: u8, last_return: &mut u64) -> bool {
        // Keep an absolute turn bound even under continuous pool activity.
        if yields >= 10 || self.descriptors.used() < self.limit {
            return false;
        }
        let guard = self.idle.lock().unwrap_or_else(|p| p.into_inner());
        let Some(idle) = guard.as_ref() else {
            return false;
        };
        let progressed = idle.next_id != *last_return;
        *last_return = idle.next_id;
        if yields < 3 {
            return true;
        }
        if idle.entries.len() != 0 {
            return false;
        }
        // A burst can consume the entire idle pool before the responses
        // are ready. For a warmed pool, allow one request and one response
        // turn per full ready batch, capped at two batches. The return
        // sequence counts check-ins, not distinct sockets or origins.
        let batches = (self.limit / crate::CONNECTIONS_PER_TICK).min(2) as u8;
        let warm = idle.next_id >= self.limit as u64;
        progressed || (warm && yields < 3 + 2 * batches)
    }

    /// A pool hit keeps its existing permit. For a new connection prefer
    /// discarding the oldest idle socket over rejecting a live exchange.
    pub(super) fn reserve_socket(&self) -> Option<Permit> {
        if let Some(slot) = self.descriptors.acquire() {
            return Some(slot);
        }
        let oldest = self
            .idle
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_mut()?
            .entries
            .pop_front()?;
        drop(oldest);
        self.descriptors.acquire()
    }

    pub(super) fn checkout(
        &self,
        key: &Arc<PoolKey>,
        peers: Candidates<'_>,
        waker: &Waker,
    ) -> Option<Socket> {
        // A late FIN or unsolicited byte on the newest socket should not
        // force a fresh dial while another matching socket is idle. Bound
        // work when a whole batch closes before its I/O notifications run.
        for _ in 0..4 {
            let entry = {
                let mut guard = self.idle.lock().unwrap_or_else(|p| p.into_inner());
                guard.as_mut()?.entries.take_http(key, peers)?
            };
            if crate::clock::deadline_reached(entry.expires) {
                continue;
            }
            // EOF or unsolicited bytes might already be queued before the worker
            // dispatches the idle waker. TLS must also check buffered records.
            let Resource::Http(mut http) = entry.socket else {
                unreachable!()
            };
            if http.connection.try_watch_idle(waker.clone()) {
                return Some(http);
            }
        }
        None
    }

    pub(super) fn put(self: &Arc<Self>, key: Arc<PoolKey>, socket: Socket) {
        if !socket.connection.can_pool(key.tls.is_some()) {
            return;
        }
        self.retain(key, Resource::Http(socket));
    }

    pub(super) fn put_extended(self: &Arc<Self>, key: Arc<PoolKey>, owner: Arc<Shared>) {
        self.retain(key, Resource::Extended(owner));
    }

    // Claim this particular idle interval before admitting its first new stream.
    // A weak reference from a late I/O callback cannot undo eviction or expiry.
    pub(super) fn take_extended(&self, owner: &Arc<Shared>) -> bool {
        let mut guard = self.idle.lock().unwrap_or_else(|p| p.into_inner());
        let Some(idle) = guard.as_mut() else {
            return false;
        };
        idle.entries
            .take_extended(owner)
            .is_some_and(|entry| entry.expires > Instant::now())
    }

    fn retain(self: &Arc<Self>, key: Arc<PoolKey>, mut socket: Resource) {
        let mut guard = self.idle.lock().unwrap_or_else(|p| p.into_inner());
        let Some(idle) = guard.as_mut() else { return };
        if !key.can_pool() {
            return;
        }
        let Some(expires) = Instant::now().checked_add(self.timeout) else {
            return;
        };
        let Some(id) = idle.next_id.checked_add(1) else {
            return;
        };
        // The same idle timeout applies to every socket. We take the time
        // under the lock, so later returns cannot expire before older ones.
        // Even an empty pool can reuse its outstanding (earlier) deadline.
        if let Some(timer) = &idle.timer {
            if timer.pending.strong_count() == 0 {
                // An external owner shut down the timer service, discarding
                // the callback. Do not retain sockets without an expiry.
                let stale = guard.take();
                drop(guard);
                drop(stale);
                return;
            }
        } else {
            let Some(timer) = self.schedule(expires) else {
                return;
            };
            idle.timer = Some(timer);
        }
        // Replace the previous client's waker. Only TLS control messages
        // can legitimately arrive while an HTTP connection is idle.
        if let Resource::Http(http) = &mut socket {
            http.watch_idle(self, id);
        }
        if idle.entries.len() >= self.limit {
            let victim = idle.entries.pop_front().expect("nonempty idle pool");
            #[cfg(target_os = "linux")]
            if matches!(victim.socket, Resource::Http(_)) {
                if let Some(owner) = victim.key.downstream() {
                    owner.note_eviction();
                }
            }
            drop(victim);
        }
        idle.entries.push_back(Idle {
            key,
            socket,
            expires,
            id,
        });
        idle.next_id = id;
    }

    fn schedule(self: &Arc<Self>, deadline: Instant) -> Option<Expiry> {
        let pool = Arc::downgrade(self);
        let token = Arc::new(());
        let pending = Arc::downgrade(&token);
        let id = self
            .timers
            .schedule_at(deadline, move |timer| {
                let _keep_alive = &token;
                if let Some(pool) = pool.upgrade() {
                    pool.expire(timer);
                }
            })
            .ok()?;
        Some(Expiry { id, pending })
    }

    fn expire(self: &Arc<Self>, timer: TimerId) {
        let mut guard = self.idle.lock().unwrap_or_else(|p| p.into_inner());
        let Some(idle) = guard.as_mut() else { return };
        if idle.timer.as_ref().map(|t| t.id) != Some(timer) {
            return;
        }
        idle.timer = None;
        // An early wake is possible after checkout or eviction. Expire at
        // most one socket per callback to preserve the timer dispatch budget.
        if idle
            .entries
            .front()
            .is_some_and(|entry| Instant::now() >= entry.expires)
        {
            idle.entries.pop_front();
        }
        if let Some(first) = idle.entries.front() {
            idle.timer = self.schedule(first.expires);
            if idle.timer.is_none() {
                // Never leave idle sockets behind without a deadline.
                let entries = std::mem::take(&mut idle.entries);
                drop(guard);
                drop(entries);
            }
        }
    }

    fn remove(&self, id: u64) {
        let mut guard = self.idle.lock().unwrap_or_else(|p| p.into_inner());
        let Some(idle) = guard.as_mut() else { return };
        if let Some(entry) = idle.entries.get_mut(id) {
            let Resource::Http(socket) = &mut entry.socket else {
                return;
            };
            if entry.key.tls.is_some() && socket.connection.is_reusable_tls() {
                return;
            }
            idle.entries.remove(id);
        }
    }

    pub(crate) fn close(&self) {
        self.extended.close();
        let idle = self.idle.lock().unwrap_or_else(|p| p.into_inner()).take();
        if let Some(timer) = idle.and_then(|queue| queue.timer) {
            self.timers.cancel(timer.id);
        }
    }
}

impl Drop for Pool {
    fn drop(&mut self) {
        self.close();
    }
}

// A pool-local ID uniquely identifies an idle interval. A delayed wake from an
// earlier checkout cannot invalidate the next use of the same connection.
struct IdleWake {
    pool: Weak<Pool>,
    id: u64,
}

impl Wake for IdleWake {
    fn wake(self: Arc<Self>) {
        if let Some(pool) = self.pool.upgrade() {
            pool.remove(self.id);
        }
    }
}

#[test]
fn pool_pressure_follows_socket_permits_and_recovers_on_release() {
    let config = HttpConfig {
        proxy_pool_max_idle: 1,
        ..HttpConfig::default()
    };
    let mut pool = Pool::new(TimerService::new(), &config);
    // Keep the boundary independent of the test runner's open file count.
    Arc::get_mut(&mut pool).unwrap().descriptors = Limit::new(2);
    let _first = pool.reserve_socket().unwrap();
    assert!(pool.keep_downstream_watch());
    let second = pool.reserve_socket().unwrap();
    assert!(!pool.keep_downstream_watch());
    drop(second);
    assert!(pool.keep_downstream_watch());
}

#[cfg(target_os = "linux")]
#[test]
fn downstream_watch_margin_is_bounded_by_batch_and_pool_size() {
    for (limit, extra) in [(0, 0), (4, 2), (256, crate::CONNECTIONS_PER_TICK)] {
        let config = HttpConfig {
            proxy_pool_max_idle: limit,
            ..Default::default()
        };
        let mut pool = Pool::new(TimerService::new(), &config);
        Arc::get_mut(&mut pool).unwrap().descriptors = Limit::new(limit + extra + 1);
        let _active = (0..limit + extra)
            .map(|_| pool.reserve_socket().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(pool.keep_downstream_watch(), limit != 0);
        let excess = pool.reserve_socket().unwrap();
        assert!(!pool.keep_downstream_watch());
        drop(excess);
        assert_eq!(pool.keep_downstream_watch(), limit != 0);
    }
}

#[cfg(test)]
mod idle_tests {
    use super::*;
    use crate::ExchangeContext;
    use aeg_maia::net::{ConnectOptions, ConnectRequest, Connector};
    use std::net::{Shutdown, TcpListener, TcpStream};

    fn key() -> Arc<PoolKey> {
        Arc::new(PoolKey {
            proxy: None,
            proxy_host: None,
            site: None,
            authority: "pool.test".into(),
            tls: None,
        })
    }

    fn socket(pool: &Pool) -> (Socket, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        pair(pool, &Connector::new(), &listener)
    }

    fn pair(pool: &Pool, connector: &Connector, listener: &TcpListener) -> (Socket, TcpStream) {
        let endpoint = RemoteEndpoint::new(listener.local_addr().unwrap()).unwrap();
        let request = ConnectRequest::new(endpoint, ConnectOptions::default());
        // Parallel loopback tests can briefly hit WSAENOBUFS on Windows.
        // Retry only fixture setup, before any connection or pool permit exists.
        let deadline = Instant::now() + Duration::from_secs(1);
        let mut attempt = loop {
            match connector.connect(request) {
                Err(e)
                    if cfg!(windows)
                        && e.raw_os_error() == Some(10055)
                        && Instant::now() < deadline =>
                {
                    std::thread::sleep(Duration::from_millis(10));
                }
                result => break result.unwrap(),
            }
        };
        let peer = listener.accept().unwrap().0;
        let connection = loop {
            if let Some(connection) = attempt.poll().unwrap() {
                break connection;
            }
            std::thread::yield_now();
        };
        (
            Socket::new(
                connection,
                Endpoint::Ip(endpoint),
                pool.reserve_socket().unwrap(),
            ),
            peer,
        )
    }

    fn wait_for_fin(socket: &mut Socket, peer: &TcpStream) {
        peer.shutdown(Shutdown::Write).unwrap();
        // Ensure FIN reached the reader without dispatching I/O notifications.
        let end = Instant::now() + Duration::from_secs(2);
        loop {
            match socket.connection.read(&mut [0; 1]) {
                Ok(0) => break,
                Err(e) if e.kind() == ErrorKind::WouldBlock => {
                    assert!(Instant::now() < end);
                    std::thread::sleep(Duration::from_millis(1));
                }
                result => panic!("expected FIN, got {result:?}"),
            }
        }
    }

    #[test]
    fn downstream_close_removes_indexed_and_recent_sockets_and_refuses_late_returns() {
        let worker = ExchangeContext::new(
            Connector::new(),
            TimerService::new(),
            &HttpConfig::default(),
        );
        let pool = &worker.upstreams;
        let owner = Arc::new(crate::ProxyTransport::new(None, None));
        let mut bound = key();
        Arc::get_mut(&mut bound).unwrap().proxy =
            Some(crate::reverse_proxy::ProtocolHeader::forward(
                aeg_maia::net::proxy_protocol::Version::V2,
                &owner,
            ));
        let (indexed, _indexed_peer) = socket(pool);
        let (recent, _recent_peer) = socket(pool);
        let (other, _other_peer) = socket(pool);
        let (late, _late_peer) = socket(pool);
        pool.put(bound.clone(), indexed);
        pool.put(key(), other);
        pool.idle
            .lock()
            .unwrap()
            .as_mut()
            .unwrap()
            .entries
            .index_recent();
        pool.put(bound.clone(), recent);
        worker.close_downstream(&owner);
        pool.put(bound, late);
        let idle = pool.idle.lock().unwrap();
        let entries = &idle.as_ref().unwrap().entries;
        assert!(entries.downstreams.is_empty());
        assert_eq!(entries.len(), 1);
        assert_eq!(entries.front().unwrap().key, key());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn private_eviction_only_paces_the_evicted_downstream_and_never_rechecks() {
        use super::super::{ReverseProxyHandler, proxy_protocol_tests::downstream};
        use crate::{Exchange, ExchangePoll, RouteConfig, SendProxyProtocol};
        let worker = ExchangeContext::new(
            Connector::new(),
            TimerService::new(),
            &HttpConfig {
                proxy_pool_max_idle: 1,
                ..Default::default()
            },
        );
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let handler = ReverseProxyHandler::from_route(
            &RouteConfig {
                proxy_pass: Some(listener.local_addr().unwrap().to_string()),
                send_proxy_protocol: Some(SendProxyProtocol::V2),
                ..Default::default()
            },
            None,
            &Default::default(),
        )
        .unwrap();
        let a = downstream(None);
        let b = downstream(None);
        let c = downstream(None);
        let mut first = handler.start(&a, false).unwrap();
        let second = handler.start(&b, false).unwrap();
        let mut unrelated = handler.start(&c, false).unwrap();
        let pool = &worker.upstreams;
        let (old, _peer1) = pair(pool, &worker.connector, &listener);
        let (new, _peer2) = pair(pool, &worker.connector, &listener);
        pool.put(first.origin.key.clone(), old);
        pool.put(second.origin.key.clone(), new);
        let _busy = pool.reserve_socket().unwrap();
        let poll = |r: &mut super::super::Relay| {
            r.poll_http1(&worker, Waker::noop(), true, &mut None)
                .unwrap()
        };
        assert!(!matches!(poll(&mut unrelated), ExchangePoll::Yield));
        assert!(matches!(poll(&mut first), ExchangePoll::Yield));
        // A subsequent check-in is not a reason to repeat the failed
        // lookup or to extend the bound on the original dial.
        let (late, _peer3) = pair(pool, &worker.connector, &listener);
        pool.put(first.origin.key.clone(), late);
        for _ in 0..3 {
            assert!(matches!(poll(&mut first), ExchangePoll::Yield));
        }
        assert!(!matches!(poll(&mut first), ExchangePoll::Yield));
        assert!(!first.dial.reused);
        let mut next = handler.start(&a, false).unwrap();
        assert!(!matches!(poll(&mut next), ExchangePoll::Yield));
        assert!(next.dial.reused);
    }

    #[test]
    fn private_checkout_only_checks_the_owners_socket_and_still_checks_host_and_dns() {
        let pool = Pool::new(TimerService::new(), &HttpConfig::default());
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let connector = Connector::new();
        let mut clients = Vec::new();
        for _ in 0..8 {
            let owner = Arc::new(crate::ProxyTransport::new(None, None));
            let mut bound = key();
            Arc::get_mut(&mut bound).unwrap().proxy =
                Some(crate::reverse_proxy::ProtocolHeader::forward(
                    aeg_maia::net::proxy_protocol::Version::V2,
                    &owner,
                ));
            let (socket, peer) = pair(&pool, &connector, &listener);
            pool.put(bound.clone(), socket);
            clients.push((owner, bound, peer));
        }
        let (_, first, peer) = &clients[0];
        let endpoints = [RemoteEndpoint::new(listener.local_addr().unwrap()).unwrap()];
        let checkout = |key: &Arc<PoolKey>, peers: &[RemoteEndpoint]| {
            pool.checkout(key, Candidates::Ip(peers), Waker::noop())
        };
        let mut other = first.clone();
        Arc::make_mut(&mut other).proxy_host = Some("other.test".into());
        assert!(checkout(&other, &endpoints).is_none());
        assert!(checkout(first, &[]).is_none());
        KEY_CHECKS.set(0);
        let hit = checkout(first, &endpoints).unwrap();
        assert_eq!(KEY_CHECKS.get(), 1);
        assert_eq!(
            hit.connection.local_addr().unwrap(),
            peer.peer_addr().unwrap()
        );
        assert!(checkout(first, &endpoints).is_none());
        assert_eq!(KEY_CHECKS.get(), 1);
    }

    #[test]
    fn indexed_checkout_skips_unrelated_authorities_and_preserves_eviction_order() {
        let pool = Pool::new(
            TimerService::new(),
            &HttpConfig {
                proxy_pool_max_idle: SMALL_POOL + 1,
                ..Default::default()
            },
        );
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let connector = Connector::new();
        let name = |i| {
            Arc::new(PoolKey {
                proxy: None,
                proxy_host: None,
                site: None,
                authority: format!("site-{i}.test").into(),
                tls: None,
            })
        };
        let mut peers = Vec::new();
        for i in 0..=SMALL_POOL {
            let (socket, peer) = pair(&pool, &connector, &listener);
            peers.push(peer);
            pool.put(name(i), socket);
        }
        let endpoints = [RemoteEndpoint::new(listener.local_addr().unwrap()).unwrap()];
        // An otherwise identical route with a custom Host must leave the
        // original connection available for its own virtual host.
        let mut custom = name(8);
        Arc::get_mut(&mut custom).unwrap().proxy_host = Some("custom.test".into());
        assert!(
            pool.checkout(&custom, Candidates::Ip(&endpoints), Waker::noop())
                .is_none()
        );
        KEY_CHECKS.set(0);
        let checked = pool
            .checkout(&name(8), Candidates::Ip(&endpoints), Waker::noop())
            .unwrap();
        assert!(
            KEY_CHECKS.get() <= 2,
            "unexpected pool scan: {}",
            KEY_CHECKS.get()
        );
        assert_eq!(
            checked.connection.local_addr().unwrap(),
            peers[8].peer_addr().unwrap()
        );
        pool.put(name(8), checked);
        let (next, _peer) = pair(&pool, &connector, &listener);
        pool.put(name(SMALL_POOL + 1), next);
        assert!(
            pool.checkout(&name(0), Candidates::Ip(&endpoints), Waker::noop())
                .is_none()
        );
        for i in 1..=SMALL_POOL + 1 {
            assert!(
                pool.checkout(&name(i), Candidates::Ip(&endpoints), Waker::noop())
                    .is_some()
            );
        }
        assert_eq!(pool.descriptors.used(), 0);
    }

    #[test]
    fn newest_matching_endpoint_wins_and_middle_notification_unlinks_once() {
        let pool = Pool::new(TimerService::new(), &HttpConfig::default());
        let a = TcpListener::bind("127.0.0.1:0").unwrap();
        let b = TcpListener::bind("127.0.0.1:0").unwrap();
        let connector = Connector::new();
        let mut peers = Vec::new();
        for listener in [&a, &a, &a, &b, &b] {
            let (socket, peer) = pair(&pool, &connector, listener);
            peers.push(peer);
            pool.put(key(), socket);
        }
        let a = RemoteEndpoint::new(a.local_addr().unwrap()).unwrap();
        let b = RemoteEndpoint::new(b.local_addr().unwrap()).unwrap();
        pool.idle
            .lock()
            .unwrap()
            .as_mut()
            .unwrap()
            .entries
            .index_recent();
        pool.remove(2);
        pool.remove(2);
        for (endpoints, i) in [(&[a][..], 2), (&[a, b], 4), (&[a, b], 3), (&[a], 0)] {
            let socket = pool
                .checkout(&key(), Candidates::Ip(endpoints), Waker::noop())
                .unwrap();
            assert_eq!(
                socket.connection.local_addr().unwrap(),
                peers[i].peer_addr().unwrap()
            );
        }
        assert_eq!(pool.descriptors.used(), 0);
    }

    #[test]
    fn capacity_eviction_and_late_fin_release_socket_permits() {
        let pool = Pool::new(
            TimerService::new(),
            &HttpConfig {
                proxy_pool_max_idle: 1,
                ..Default::default()
            },
        );
        let (first, _peer) = socket(&pool);
        let (second, closing) = socket(&pool);
        let peers = [second.endpoint.ip()];
        assert!(
            pool.checkout(&key(), Candidates::Ip(&peers), Waker::noop())
                .is_none()
        );
        pool.put(key(), first);
        assert!(
            pool.checkout(&key(), Candidates::Ip(&[]), Waker::noop())
                .is_none()
        );
        assert_eq!(pool.descriptors.used(), 2);
        pool.put(key(), second);
        assert_eq!(pool.descriptors.used(), 1);
        let mut checked = pool
            .checkout(&key(), Candidates::Ip(&peers), Waker::noop())
            .unwrap();
        wait_for_fin(&mut checked, &closing);
        pool.put(key(), checked);
        assert!(
            pool.checkout(&key(), Candidates::Ip(&peers), Waker::noop())
                .is_none()
        );
        assert_eq!(pool.descriptors.used(), 0);
    }

    #[test]
    fn checkout_skips_a_late_fin_without_crossing_authorities() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let timers = TimerService::new();
        let worker = ExchangeContext::new(Connector::new(), timers.clone(), &HttpConfig::default());
        let pool = &worker.upstreams;
        let key = Arc::new(PoolKey {
            proxy: None,
            proxy_host: None,
            site: None,
            authority: "a.example".into(),
            tls: None,
        });
        let other = Arc::new(PoolKey {
            proxy: None,
            proxy_host: None,
            site: None,
            authority: "b.example".into(),
            tls: None,
        });
        let (good, good_peer) = pair(&worker.upstreams, &worker.connector, &listener);
        let peers = [good.endpoint.ip()];
        pool.put(key.clone(), good);
        let (foreign, _foreign_peer) = pair(&worker.upstreams, &worker.connector, &listener);
        pool.put(other.clone(), foreign);
        let (mut stale, closing_peer) = pair(&worker.upstreams, &worker.connector, &listener);
        wait_for_fin(&mut stale, &closing_peer);
        pool.put(key.clone(), stale);
        assert_eq!(timers.len(), 1);
        let timer = current_timer(pool);
        let socket = pool
            .checkout(&key, Candidates::Ip(&peers), Waker::noop())
            .unwrap();
        assert_eq!(
            socket.connection.local_addr().unwrap(),
            good_peer.peer_addr().unwrap()
        );
        assert_eq!(timers.len(), 1);
        assert!(
            pool.checkout(&key, Candidates::Ip(&peers), Waker::noop())
                .is_none()
        );
        assert!(
            pool.checkout(&other, Candidates::Ip(&peers), Waker::noop())
                .is_some()
        );
        // An empty queue keeps its shared deadline until expiry or drain.
        assert_eq!(current_timer(pool), timer);
        pool.close();
        assert!(timers.is_empty());
    }

    #[cfg(any(target_os = "linux", windows))]
    #[test]
    fn a_small_pool_miss_rechecks_before_connecting_with_a_bounded_wait() {
        use super::super::{ReverseProxyHandler, tests::test_request};
        use crate::{Exchange, ExchangePoll};

        for limit in [0, 1, 32] {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let endpoint = RemoteEndpoint::new(listener.local_addr().unwrap()).unwrap();
            let handler = ReverseProxyHandler::new(endpoint);
            let timers = TimerService::new();
            let config = HttpConfig {
                proxy_pool_max_idle: limit,
                ..Default::default()
            };
            let worker = ExchangeContext::new(Connector::new(), timers.clone(), &config);
            let request = test_request();
            let busy = handler.start(&request, false).unwrap();
            let mut relay = handler.start(&request, false).unwrap();
            let poll = |relay: &mut super::super::Relay| {
                relay
                    .poll_http1(&worker, Waker::noop(), true, &mut None)
                    .unwrap()
            };
            if limit != 1 {
                // Disabled and unsaturated pools initiate a dial immediately.
                let (socket, _peer) = pair(&worker.upstreams, &worker.connector, &listener);
                assert!(matches!(poll(&mut relay), ExchangePoll::Wait(_)));
                worker.upstreams.put(busy.origin.key.clone(), socket);
                assert_eq!(timers.len(), usize::from(limit != 0));
                continue;
            }
            let (old, _peer) = pair(&worker.upstreams, &worker.connector, &listener);
            assert!(matches!(poll(&mut relay), ExchangePoll::Yield));
            worker.upstreams.put(busy.origin.key.clone(), old);
            let (socket, current_peer) = pair(&worker.upstreams, &worker.connector, &listener);
            worker.upstreams.put(busy.origin.key.clone(), socket);
            assert_eq!(timers.len(), 1);
            assert!(matches!(poll(&mut relay), ExchangePoll::Wait(None)));
            assert!(relay.dial.reused);
            assert_eq!(
                relay
                    .socket
                    .as_ref()
                    .unwrap()
                    .connection
                    .local_addr()
                    .unwrap(),
                current_peer.peer_addr().unwrap()
            );
            assert_eq!(timers.len(), 1);
            let mut miss = handler.start(&request, false).unwrap();
            for _ in 0..3 {
                assert!(matches!(poll(&mut miss), ExchangePoll::Yield));
            }
            assert!(matches!(poll(&mut miss), ExchangePoll::Wait(_)));
            assert!(!miss.dial.reused);
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn busy_pool_allows_more_rechecks_only_while_sockets_return() {
        use super::super::{ReverseProxyHandler, tests::test_request};
        use crate::{Exchange, ExchangePoll};

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = RemoteEndpoint::new(listener.local_addr().unwrap()).unwrap();
        let handler = ReverseProxyHandler::new(endpoint);
        let worker = ExchangeContext::new(
            Connector::new(),
            TimerService::new(),
            &HttpConfig {
                proxy_pool_max_idle: 1,
                ..HttpConfig::default()
            },
        );
        let request = test_request();
        let busy = handler.start(&request, false).unwrap();
        let key = busy.origin.key.clone();
        let pool = &worker.upstreams;
        let (mut socket, _peer) = pair(pool, &worker.connector, &listener);
        let poll = |relay: &mut super::super::Relay| {
            relay
                .poll_http1(&worker, Waker::noop(), true, &mut None)
                .unwrap()
        };
        // Another exchange consumes every returned socket before this one
        // gets its next turn. A later return can still avoid a new dial.
        let mut relay = handler.start(&request, false).unwrap();
        for _ in 0..4 {
            assert!(matches!(poll(&mut relay), ExchangePoll::Yield));
            pool.put(key.clone(), socket);
            socket = pool
                .checkout(&key, Candidates::Ip(&[endpoint]), Waker::noop())
                .unwrap();
        }
        let mut stalled = handler.start(&request, false).unwrap();
        for _ in 0..4 {
            assert!(matches!(poll(&mut stalled), ExchangePoll::Yield));
            pool.put(key.clone(), socket);
            socket = pool
                .checkout(&key, Candidates::Ip(&[endpoint]), Waker::noop())
                .unwrap();
        }
        assert!(matches!(poll(&mut stalled), ExchangePoll::Yield));
        assert!(matches!(poll(&mut stalled), ExchangePoll::Wait(_)));
        assert!(!stalled.dial.reused);

        let mut bounded = handler.start(&request, false).unwrap();
        for _ in 0..10 {
            assert!(matches!(poll(&mut bounded), ExchangePoll::Yield));
            pool.put(key.clone(), socket);
            socket = pool
                .checkout(&key, Candidates::Ip(&[endpoint]), Waker::noop())
                .unwrap();
        }
        assert!(matches!(poll(&mut bounded), ExchangePoll::Wait(_)));
        assert!(!bounded.dial.reused);

        pool.put(key, socket);
        assert!(matches!(poll(&mut relay), ExchangePoll::Wait(None)));
        assert!(relay.dial.reused);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn rechecks_allow_bounded_request_and_response_batches_after_warmup() {
        for (batches, turns) in [(1, 5), (2, 7), (4, 7)] {
            let limit = crate::CONNECTIONS_PER_TICK * batches;
            let mut pool = Pool::new(
                TimerService::new(),
                &HttpConfig {
                    proxy_pool_max_idle: limit,
                    ..Default::default()
                },
            );
            Arc::get_mut(&mut pool).unwrap().descriptors = Limit::new(limit);
            let _sockets: Vec<_> = (0..limit).map(|_| pool.reserve_socket().unwrap()).collect();
            let count = || {
                let mut last = 0;
                (0..=10)
                    .take_while(|&n| pool.can_recheck(n, &mut last))
                    .count()
            };
            // Merely owning this many permits is not evidence of any returns.
            assert_eq!(count(), 3);
            pool.idle.lock().unwrap().as_mut().unwrap().next_id = limit as u64;
            assert_eq!(count(), turns);
            pool.close();
            assert_eq!(count(), 0);
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn rechecks_respect_authority_and_turn_limit_under_unrelated_returns() {
        use super::super::{ReverseProxyHandler, tests::test_request};
        use crate::{Exchange, ExchangePoll};

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = RemoteEndpoint::new(listener.local_addr().unwrap()).unwrap();
        let handler = ReverseProxyHandler::new(endpoint);
        let worker = ExchangeContext::new(
            Connector::new(),
            TimerService::new(),
            &HttpConfig {
                proxy_pool_max_idle: 1,
                ..Default::default()
            },
        );
        let pool = &worker.upstreams;
        let request = test_request();
        let busy = handler.start(&request, false).unwrap();
        let other = key();
        assert_ne!(busy.origin.key, other);
        let poll = |relay: &mut super::super::Relay| {
            relay
                .poll_http1(&worker, Waker::noop(), true, &mut None)
                .unwrap()
        };
        let (mut socket, _peer) = pair(pool, &worker.connector, &listener);
        let mut miss = handler.start(&request, false).unwrap();
        for _ in 0..3 {
            assert!(matches!(poll(&mut miss), ExchangePoll::Yield));
        }
        // Same IP and port, but a different virtual host. Its idle socket
        // cannot justify extending the wait or be handed to this request.
        pool.put(other.clone(), socket);
        assert!(matches!(poll(&mut miss), ExchangePoll::Wait(_)));
        assert!(!miss.dial.reused);
        socket = pool
            .checkout(&other, Candidates::Ip(&[endpoint]), Waker::noop())
            .unwrap();

        // Returns consumed by competing requests advance a pool-wide hint.
        // They cannot push this request past the absolute turn bound.
        let mut bounded = handler.start(&request, false).unwrap();
        for _ in 0..10 {
            assert!(matches!(poll(&mut bounded), ExchangePoll::Yield));
            pool.put(other.clone(), socket);
            socket = pool
                .checkout(&other, Candidates::Ip(&[endpoint]), Waker::noop())
                .unwrap();
        }
        assert!(matches!(poll(&mut bounded), ExchangePoll::Wait(_)));
        assert!(!bounded.dial.reused);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn pool_recheck_skips_multiplexed_requests_uploads_and_managed_backends() {
        use super::super::{
            ProxyBackend, ProxyHealthConfig, ReverseProxyHandler, tests::test_request,
        };
        use crate::{Exchange, ExchangePoll};

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let worker = ExchangeContext::new(
            Connector::new(),
            TimerService::new(),
            &HttpConfig {
                proxy_pool_max_idle: 1,
                ..Default::default()
            },
        );
        let request = test_request();
        let handler = ReverseProxyHandler::new(RemoteEndpoint::new(addr).unwrap());
        let _busy = handler.start(&request, false).unwrap();
        let _socket = pair(&worker.upstreams, &worker.connector, &listener);
        let mut other = handler.start(&request, false).unwrap();
        assert!(matches!(
            other.poll(&worker, Waker::noop(), true),
            Ok(ExchangePoll::Wait(_))
        ));
        let mut upload = handler.start(&request, true).unwrap();
        assert!(matches!(
            upload.poll_http1(&worker, Waker::noop(), false, &mut None),
            Ok(ExchangePoll::Wait(_) | ExchangePoll::Receive)
        ));

        let managed = ReverseProxyHandler::from_backends(
            &[ProxyBackend::new(addr.to_string())],
            None,
            Some(&ProxyHealthConfig::default()),
        )
        .unwrap();
        let _active = managed.start(&request, false).unwrap();
        let mut next = managed.start(&request, false).unwrap();
        assert!(matches!(
            next.poll_http1(&worker, Waker::noop(), true, &mut None),
            Ok(ExchangePoll::Wait(_))
        ));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn pool_recheck_stops_on_pressure_relief_or_the_original_deadline() {
        use super::super::{ReverseProxyHandler, tests::test_request};
        use crate::{Exchange, ExchangePoll};

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let handler =
            ReverseProxyHandler::new(RemoteEndpoint::new(listener.local_addr().unwrap()).unwrap());
        let worker = ExchangeContext::new(
            Connector::new(),
            TimerService::new(),
            &HttpConfig {
                proxy_pool_max_idle: 1,
                proxy_max_in_flight: 1,
                ..Default::default()
            },
        );
        let request = test_request();
        let busy = handler.start(&request, false).unwrap();
        let poll = |relay: &mut super::super::Relay| {
            relay.poll_plain_http1(&worker, Waker::noop(), &mut None, &mut None, &mut None)
        };
        // A burst of admitted requests alone does not imply sockets can
        // return to this pool. The first dial must be free to make progress.
        let mut cold = handler.start(&request, false).unwrap();
        assert!(matches!(poll(&mut cold), Ok(ExchangePoll::Wait(_))));
        drop(cold);
        let _socket = pair(&worker.upstreams, &worker.connector, &listener);
        let mut expired = handler.start(&request, false).unwrap();
        let deadline = expired.dial.deadline;
        assert!(matches!(poll(&mut expired), Ok(ExchangePoll::Yield)));
        assert_eq!(expired.dial.deadline, deadline);
        expired.dial.deadline = Instant::now();
        assert!(matches!(poll(&mut expired), Err(504)));
        drop(expired);
        let mut pending = handler.start(&request, false).unwrap();
        assert!(matches!(poll(&mut pending), Ok(ExchangePoll::Yield)));
        drop(busy);
        assert!(matches!(poll(&mut pending), Ok(ExchangePoll::Wait(_))));
        assert!(!pending.dial.reused);
        drop(pending);

        let _other = handler.start(&request, false).unwrap();
        let mut draining = handler.start(&request, false).unwrap();
        assert!(matches!(poll(&mut draining), Ok(ExchangePoll::Yield)));
        worker.upstreams.close();
        assert!(matches!(poll(&mut draining), Ok(ExchangePoll::Wait(_))));
    }

    #[test]
    fn idle_sockets_share_one_timer_and_drain_rejects_returns() {
        let pool = Pool::new(TimerService::new(), &HttpConfig::default());
        let (a, _peer_a) = socket(&pool);
        let (b, _peer_b) = socket(&pool);
        let b_addr = b.endpoint.ip();
        pool.put(key(), a);
        pool.put(key(), b);
        assert_eq!(pool.timers.len(), 1);
        let active = pool
            .checkout(&key(), Candidates::Ip(&[b_addr]), Waker::noop())
            .unwrap();
        assert_eq!(pool.timers.len(), 1);
        pool.close();
        assert!(pool.timers.is_empty());
        pool.put(key(), active);
        assert_eq!(pool.descriptors.used(), 0);
        assert!(pool.timers.is_empty());
    }

    fn current_timer(pool: &Pool) -> TimerId {
        pool.idle
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .timer
            .as_ref()
            .unwrap()
            .id
    }

    #[test]
    fn shared_pool_key_still_checks_peers_and_equivalent_keys_can_reuse() {
        let pool = Pool::new(TimerService::new(), &HttpConfig::default());
        let (socket, _peer) = socket(&pool);
        let peers = [socket.endpoint.ip()];
        let shared = key();
        pool.put(shared.clone(), socket);
        assert!(
            pool.checkout(&shared, Candidates::Ip(&[]), Waker::noop())
                .is_none()
        );
        let equivalent = key();
        assert!(!Arc::ptr_eq(&shared, &equivalent));
        let checked = pool
            .checkout(&equivalent, Candidates::Ip(&peers), Waker::noop())
            .unwrap();
        pool.put(shared.clone(), checked);
        assert!(
            pool.checkout(&shared, Candidates::Ip(&peers), Waker::noop())
                .is_some()
        );
    }

    #[test]
    fn reuse_keeps_the_idle_wake_but_releases_each_request_waker() {
        struct Request;
        impl Wake for Request {
            fn wake(self: Arc<Self>) {
                panic!("unexpected request wake");
            }
        }

        let pool = Pool::new(TimerService::new(), &HttpConfig::default());
        let (socket, _peer) = socket(&pool);
        let peers = [socket.endpoint.ip()];
        let key = key();
        pool.put(key.clone(), socket);
        let mut allocation = None;
        for id in 1..=3 {
            let request = Arc::new(Request);
            let checked = pool
                .checkout(&key, Candidates::Ip(&peers), &Waker::from(request.clone()))
                .unwrap();
            assert_eq!(Arc::strong_count(&request), 2);
            let wake = checked.idle_wake.as_ref().unwrap();
            let address = Arc::as_ptr(wake);
            assert_eq!(address, *allocation.get_or_insert(address));
            assert_eq!(wake.id, id);
            pool.put(key.clone(), checked);
            assert_eq!(Arc::strong_count(&request), 1);
        }
        pool.close();
        assert_eq!(Arc::weak_count(&pool), 0);
    }

    #[test]
    fn late_read_wake_and_early_timer_cannot_retire_a_reused_socket() {
        let pool = Pool::new(TimerService::new(), &HttpConfig::default());
        let (a, _peer) = socket(&pool);
        let endpoint = a.endpoint.ip();
        pool.put(key(), a);
        let first = current_timer(&pool);
        let id = pool
            .idle
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .entries
            .front()
            .unwrap()
            .id;
        let checked = pool
            .checkout(&key(), Candidates::Ip(&[endpoint]), Waker::noop())
            .unwrap();
        // Keep an actual notification from the previous idle interval alive.
        let stale = checked.idle_wake.as_ref().unwrap().clone();
        pool.put(key(), checked);
        assert_eq!(current_timer(&pool), first);
        assert_eq!(stale.id, id);
        stale.wake();
        // Simulate the old deadline arriving before the new idle interval ends.
        assert!(pool.timers.cancel(first));
        pool.expire(first);
        let second = current_timer(&pool);
        assert_ne!(second, first);
        assert_eq!(pool.timers.len(), 1);
        assert!(
            pool.checkout(&key(), Candidates::Ip(&[endpoint]), Waker::noop())
                .is_some()
        );
        pool.close();
        assert!(pool.timers.is_empty());
    }

    #[test]
    fn expiration_obeys_callback_budget_and_checkout_rechecks_deadlines() {
        let past = Instant::now();
        let budget = aeg_maia::timer::DispatchBudget {
            max_callbacks: 1,
            max_duration: Duration::from_secs(3),
            ..Default::default()
        };
        let pool = Pool::new(TimerService::new(), &HttpConfig::default());
        let (a, _peer_a) = socket(&pool);
        let (b, _peer_b) = socket(&pool);
        let endpoint = b.endpoint.ip();
        pool.put(key(), a);
        pool.put(key(), b);
        let first = current_timer(&pool);
        {
            let mut guard = pool.idle.lock().unwrap();
            let entries = &mut guard.as_mut().unwrap().entries;
            for entry in &mut entries.recent {
                entry.expires = past;
            }
        }
        assert!(pool.timers.reset_at(first, past).unwrap());
        assert_eq!(pool.timers.dispatch_with_budget(budget).callbacks, 1);
        assert_eq!(pool.descriptors.used(), 1);
        assert_eq!(pool.timers.len(), 1);
        assert!(
            pool.checkout(&key(), Candidates::Ip(&[endpoint]), Waker::noop())
                .is_none()
        );
        assert_eq!(pool.descriptors.used(), 0);
        assert_eq!(pool.timers.dispatch_with_budget(budget).callbacks, 1);
        assert!(pool.timers.is_empty());
    }

    #[test]
    fn returning_last_checkout_after_timer_shutdown_drops_the_socket() {
        let pool = Pool::new(TimerService::new(), &HttpConfig::default());
        let (a, _peer) = socket(&pool);
        let endpoint = a.endpoint.ip();
        pool.put(key(), a);
        let active = pool
            .checkout(&key(), Candidates::Ip(&[endpoint]), Waker::noop())
            .unwrap();
        pool.timers.shutdown();
        pool.put(key(), active);
        assert_eq!(pool.descriptors.used(), 0);
    }

    #[test]
    fn closed_timer_service_drops_sockets_when_rearm_fails() {
        let pool = Pool::new(TimerService::new(), &HttpConfig::default());
        let (a, _peer) = socket(&pool);
        pool.put(key(), a);
        let timer = current_timer(&pool);
        // A callback already selected by dispatch may run after shutdown.
        pool.timers.shutdown();
        pool.expire(timer);
        assert_eq!(pool.descriptors.used(), 0);
        let (b, _peer_b) = socket(&pool);
        pool.put(key(), b);
        assert_eq!(pool.descriptors.used(), 0);
        // A failed return must not count as warmup or recheck progress.
        assert_eq!(pool.idle.lock().unwrap().as_ref().unwrap().next_id, 1);
    }
}
