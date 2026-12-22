//! Idle HTTP/1.1 sockets belong to one worker. A checked-out socket has a
//! single owner and is completely absent from this pool until response EOF.

use super::PoolKey;
use super::capacity::{self, Limit, Permit};
use crate::HttpConfig;
use aeg_maia::net::{ConnectedConnection, RemoteEndpoint};
use aeg_maia::timer::{TimerId, TimerService};
use std::collections::VecDeque;
use std::io::{ErrorKind, Read};
use std::sync::{Arc, Mutex, Weak};
use std::task::{Wake, Waker};
use std::time::{Duration, Instant};

#[cfg(all(target_os = "linux", feature = "proxy-pool-stats"))]
mod stats;

// Compile out both the counters and their conditions in production builds.
macro_rules! record {
    ($pool:expr, $name:ident) => {{
        #[cfg(all(target_os = "linux", feature = "proxy-pool-stats"))]
        if let Some(stats) = &$pool.stats {
            stats
                .$name
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }};
    ($pool:expr, $name:ident, if $condition:expr) => {{
        #[cfg(all(target_os = "linux", feature = "proxy-pool-stats"))]
        if $condition {
            record!($pool, $name);
        }
    }};
}
pub(super) use record;

pub(super) struct Socket {
    pub(super) connection: ConnectedConnection,
    pub(super) endpoint: RemoteEndpoint,
    pub(super) _descriptor: Permit,
}

struct Idle {
    key: Arc<PoolKey>,
    socket: Socket,
    expires: Instant,
    id: u64,
}

#[derive(Default)]
struct IdleQueue {
    entries: VecDeque<Idle>,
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
    #[cfg(all(target_os = "linux", feature = "proxy-pool-stats"))]
    pub(super) stats: Option<stats::Mapping>,
    timers: TimerService,
    pub(super) limit: usize,
    timeout: Duration,
    descriptors: Arc<Limit>,
    // Newest last. None permanently disables returns when the worker drains.
    idle: Mutex<Option<IdleQueue>>,
}

impl Pool {
    pub(crate) fn new(timers: TimerService, config: &HttpConfig) -> Arc<Self> {
        Arc::new(Self {
            #[cfg(all(target_os = "linux", feature = "proxy-pool-stats"))]
            stats: None,
            timers,
            limit: config.proxy_pool_max_idle,
            timeout: Duration::from_millis(config.proxy_pool_idle_timeout_ms),
            descriptors: capacity::socket_limit(),
            idle: Mutex::new((config.proxy_pool_max_idle != 0).then(IdleQueue::default)),
        })
    }

    #[cfg(all(target_os = "linux", feature = "proxy-pool-stats"))]
    pub(crate) fn enable_stats(self: &mut Arc<Self>) -> Result<(), String> {
        if let Some(dir) = std::env::var_os("AEG_MAIA_POOL_STATS_DIR") {
            let path = std::path::PathBuf::from(dir).join(format!("{}.pool", std::process::id()));
            let mapping = stats::Mapping::create(&path)
                .map_err(|e| format!("create proxy pool stats {}: {e}", path.display()))?;
            Arc::get_mut(self).expect("new worker pool").stats = Some(mapping);
        }
        Ok(())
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
        if !idle.entries.is_empty() {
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
        record!(self, evict_fd);
        drop(oldest);
        self.descriptors.acquire()
    }

    pub(super) fn checkout(
        &self,
        key: &PoolKey,
        peers: &[RemoteEndpoint],
        waker: &Waker,
    ) -> Option<Socket> {
        // A late FIN or unsolicited byte on the newest socket should not
        // force a fresh dial while another matching socket is idle. Bound
        // work when a whole batch closes before its I/O notifications run.
        for _ in 0..4 {
            let mut entry = {
                let mut guard = self.idle.lock().unwrap_or_else(|p| p.into_inner());
                record!(self, unavailable, if guard.is_none());
                let idle = &mut guard.as_mut()?.entries;
                let index = idle.iter().rposition(|entry| {
                    entry.key.as_ref() == key && peers.contains(&entry.socket.endpoint)
                });
                #[cfg(all(target_os = "linux", feature = "proxy-pool-stats"))]
                if index.is_none() {
                    if idle.is_empty() {
                        record!(self, empty);
                    } else {
                        record!(self, unmatched);
                    }
                }
                idle.remove(index?)?
            };
            if Instant::now() >= entry.expires {
                record!(self, expire_checkout);
                continue;
            }
            // EOF or unsolicited bytes might already be queued before the worker
            // dispatches the idle waker. TLS must also check buffered records.
            let socket = &mut entry.socket.connection;
            let ready = if key.tls.is_some() {
                socket.is_reusable_tls()
            } else {
                let result = socket.read(&mut [0; 1]);
                #[cfg(all(target_os = "linux", feature = "proxy-pool-stats"))]
                match &result {
                    Ok(0) => record!(self, probe_eof),
                    Ok(_) => record!(self, probe_data),
                    Err(e) if e.kind() != ErrorKind::WouldBlock => record!(self, probe_error),
                    Err(_) => {}
                }
                matches!(result, Err(e) if e.kind() == ErrorKind::WouldBlock)
            };
            if !ready {
                record!(self, probe_tls, if key.tls.is_some());
                continue;
            }
            socket.watch_io(waker.clone());
            record!(self, hit);
            return Some(entry.socket);
        }
        record!(self, probe_limit);
        None
    }

    pub(super) fn put(self: &Arc<Self>, key: Arc<PoolKey>, mut socket: Socket) {
        if socket.connection.is_tls() != key.tls.is_some()
            || (key.tls.is_some() && !socket.connection.is_reusable_tls())
        {
            return;
        }
        let mut guard = self.idle.lock().unwrap_or_else(|p| p.into_inner());
        let Some(idle) = guard.as_mut() else { return };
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
        socket.connection.watch_io(
            Arc::new(IdleWake {
                pool: Arc::downgrade(self),
                id,
            })
            .into(),
        );
        if idle.entries.len() >= self.limit {
            idle.entries.pop_front();
            record!(self, evict_full);
        }
        idle.entries.push_back(Idle {
            key,
            socket,
            expires,
            id,
        });
        idle.next_id = id;
        record!(self, put);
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
            record!(self, expire_timer);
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
        if let Some(index) = idle.entries.iter().position(|entry| entry.id == id) {
            let entry = &mut idle.entries[index];
            if entry.key.tls.is_some() && entry.socket.connection.is_reusable_tls() {
                return;
            }
            #[cfg(all(target_os = "linux", feature = "proxy-pool-stats"))]
            if let Some(stats) = &self.stats {
                stats.record_removal(entry);
            }
            idle.entries.remove(index);
        }
    }

    pub(crate) fn close(&self) {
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
        let mut attempt = connector
            .connect(ConnectRequest::new(endpoint, ConnectOptions::default()))
            .unwrap();
        let peer = listener.accept().unwrap().0;
        let connection = loop {
            if let Some(connection) = attempt.poll().unwrap() {
                break connection;
            }
            std::thread::yield_now();
        };
        (
            Socket {
                endpoint,
                connection,
                _descriptor: pool.reserve_socket().unwrap(),
            },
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

    #[cfg(all(target_os = "linux", feature = "proxy-pool-stats"))]
    #[test]
    fn pool_stats_distinguish_capacity_empty_mismatch_and_fin() {
        let mut pool = Pool::new(
            TimerService::new(),
            &HttpConfig {
                proxy_pool_max_idle: 1,
                ..Default::default()
            },
        );
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let path = std::env::temp_dir().join(format!("maia-{}-{nonce}.pool", std::process::id()));
        Arc::get_mut(&mut pool).unwrap().stats = Some(stats::Mapping::create(&path).unwrap());
        assert!(stats::Mapping::create(&path).is_err());
        let (first, _peer) = socket(&pool);
        let (stale, closing) = socket(&pool);
        let peers = [stale.endpoint];
        assert!(pool.checkout(&key(), &peers, Waker::noop()).is_none());
        pool.put(key(), first);
        assert!(pool.checkout(&key(), &[], Waker::noop()).is_none());
        pool.put(key(), stale);
        let mut checked = pool.checkout(&key(), &peers, Waker::noop()).unwrap();
        wait_for_fin(&mut checked, &closing);
        pool.put(key(), checked);
        assert!(pool.checkout(&key(), &peers, Waker::noop()).is_none());
        let (other, _live) = socket(&pool);
        pool.put(key(), other);
        let id = pool.idle.lock().unwrap().as_ref().unwrap().entries[0].id;
        pool.remove(id);
        pool.remove(id); // stale wake does not count again
        let (mut closed, peer) = socket(&pool);
        wait_for_fin(&mut closed, &peer);
        pool.put(key(), closed);
        let id = pool.idle.lock().unwrap().as_ref().unwrap().entries[0].id;
        pool.remove(id);
        let bytes = std::fs::read(&path).unwrap();
        std::fs::remove_file(path).unwrap();
        let names = std::str::from_utf8(&bytes[..512])
            .unwrap()
            .trim_end_matches('\0');
        let values = bytes[512..]
            .chunks_exact(8)
            .map(|v| u64::from_ne_bytes(v.try_into().unwrap()));
        assert_eq!(names.split_whitespace().count(), values.len());
        let counts: std::collections::HashMap<_, _> =
            names.split_whitespace().zip(values).collect();
        assert_eq!(counts["put"], 5);
        assert_eq!(counts["empty"], 2);
        assert_eq!(counts["unmatched"], 1);
        assert_eq!(counts["evict_full"], 1);
        assert_eq!(counts["hit"], 1);
        assert_eq!(counts["probe_eof"], 1);
        assert_eq!(counts["wake_eof"], 1);
        assert_eq!(counts["wake_unready"], 1);
    }

    #[test]
    fn checkout_skips_a_late_fin_without_crossing_authorities() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let timers = TimerService::new();
        let worker = ExchangeContext::new(Connector::new(), timers.clone(), &HttpConfig::default());
        let pool = &worker.upstreams;
        let key = Arc::new(PoolKey {
            authority: "a.example".into(),
            tls: None,
        });
        let other = Arc::new(PoolKey {
            authority: "b.example".into(),
            tls: None,
        });
        let (good, good_peer) = pair(&worker.upstreams, &worker.connector, &listener);
        let peers = [good.endpoint];
        pool.put(key.clone(), good);
        let (foreign, _foreign_peer) = pair(&worker.upstreams, &worker.connector, &listener);
        pool.put(other.clone(), foreign);
        let (mut stale, closing_peer) = pair(&worker.upstreams, &worker.connector, &listener);
        wait_for_fin(&mut stale, &closing_peer);
        pool.put(key.clone(), stale);
        assert_eq!(timers.len(), 1);
        let timer = current_timer(pool);
        let socket = pool.checkout(&key, &peers, Waker::noop()).unwrap();
        assert_eq!(
            socket.connection.local_addr().unwrap(),
            good_peer.peer_addr().unwrap()
        );
        assert_eq!(timers.len(), 1);
        assert!(pool.checkout(&key, &peers, Waker::noop()).is_none());
        assert!(pool.checkout(&other, &peers, Waker::noop()).is_some());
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
            socket = pool.checkout(&key, &[endpoint], Waker::noop()).unwrap();
        }
        let mut stalled = handler.start(&request, false).unwrap();
        for _ in 0..4 {
            assert!(matches!(poll(&mut stalled), ExchangePoll::Yield));
            pool.put(key.clone(), socket);
            socket = pool.checkout(&key, &[endpoint], Waker::noop()).unwrap();
        }
        assert!(matches!(poll(&mut stalled), ExchangePoll::Yield));
        assert!(matches!(poll(&mut stalled), ExchangePoll::Wait(_)));
        assert!(!stalled.dial.reused);

        let mut bounded = handler.start(&request, false).unwrap();
        for _ in 0..10 {
            assert!(matches!(poll(&mut bounded), ExchangePoll::Yield));
            pool.put(key.clone(), socket);
            socket = pool.checkout(&key, &[endpoint], Waker::noop()).unwrap();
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
        socket = pool.checkout(&other, &[endpoint], Waker::noop()).unwrap();

        // Returns consumed by competing requests advance a pool-wide hint.
        // They cannot push this request past the absolute turn bound.
        let mut bounded = handler.start(&request, false).unwrap();
        for _ in 0..10 {
            assert!(matches!(poll(&mut bounded), ExchangePoll::Yield));
            pool.put(other.clone(), socket);
            socket = pool.checkout(&other, &[endpoint], Waker::noop()).unwrap();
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
        let b_addr = b.endpoint;
        pool.put(key(), a);
        pool.put(key(), b);
        assert_eq!(pool.timers.len(), 1);
        let active = pool.checkout(&key(), &[b_addr], Waker::noop()).unwrap();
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
    fn late_read_wake_and_early_timer_cannot_retire_a_reused_socket() {
        let pool = Pool::new(TimerService::new(), &HttpConfig::default());
        let (a, _peer) = socket(&pool);
        let endpoint = a.endpoint;
        pool.put(key(), a);
        let first = current_timer(&pool);
        let id = pool.idle.lock().unwrap().as_ref().unwrap().entries[0].id;
        let stale = Arc::new(IdleWake {
            pool: Arc::downgrade(&pool),
            id,
        });
        let checked = pool.checkout(&key(), &[endpoint], Waker::noop()).unwrap();
        pool.put(key(), checked);
        assert_eq!(current_timer(&pool), first);
        stale.wake();
        // Simulate the old deadline arriving before the new idle interval ends.
        assert!(pool.timers.cancel(first));
        pool.expire(first);
        let second = current_timer(&pool);
        assert_ne!(second, first);
        assert_eq!(pool.timers.len(), 1);
        assert!(pool.checkout(&key(), &[endpoint], Waker::noop()).is_some());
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
        let endpoint = b.endpoint;
        pool.put(key(), a);
        pool.put(key(), b);
        let first = current_timer(&pool);
        {
            let mut guard = pool.idle.lock().unwrap();
            for entry in &mut guard.as_mut().unwrap().entries {
                entry.expires = past;
            }
        }
        assert!(pool.timers.reset_at(first, past).unwrap());
        assert_eq!(pool.timers.dispatch_with_budget(budget).callbacks, 1);
        assert_eq!(pool.descriptors.used(), 1);
        assert_eq!(pool.timers.len(), 1);
        assert!(pool.checkout(&key(), &[endpoint], Waker::noop()).is_none());
        assert_eq!(pool.descriptors.used(), 0);
        assert_eq!(pool.timers.dispatch_with_budget(budget).callbacks, 1);
        assert!(pool.timers.is_empty());
    }

    #[test]
    fn returning_last_checkout_after_timer_shutdown_drops_the_socket() {
        let pool = Pool::new(TimerService::new(), &HttpConfig::default());
        let (a, _peer) = socket(&pool);
        let endpoint = a.endpoint;
        pool.put(key(), a);
        let active = pool.checkout(&key(), &[endpoint], Waker::noop()).unwrap();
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
