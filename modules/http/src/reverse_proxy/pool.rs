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

pub(super) struct Socket {
    pub(super) connection: ConnectedConnection,
    pub(super) endpoint: RemoteEndpoint,
    pub(super) _descriptor: Permit,
}

struct Idle {
    key: Arc<PoolKey>,
    socket: Socket,
    expires: Instant,
    timer: TimerId,
}

pub(crate) struct Pool {
    timers: TimerService,
    pub(super) limit: usize,
    timeout: Duration,
    descriptors: Arc<Limit>,
    // Newest last. None permanently disables returns when the worker drains.
    idle: Mutex<Option<VecDeque<Idle>>>,
}

impl Pool {
    pub(crate) fn new(timers: TimerService, config: &HttpConfig) -> Arc<Self> {
        Arc::new(Self {
            timers,
            limit: config.proxy_pool_max_idle,
            timeout: Duration::from_millis(config.proxy_pool_idle_timeout_ms),
            descriptors: capacity::socket_limit(),
            idle: Mutex::new((config.proxy_pool_max_idle != 0).then(VecDeque::new)),
        })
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
            .pop_front()?;
        self.timers.cancel(oldest.timer);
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
                let idle = guard.as_mut()?;
                let index = idle.iter().rposition(|entry| {
                    entry.key.as_ref() == key && peers.contains(&entry.socket.endpoint)
                })?;
                idle.remove(index)?
            };
            self.timers.cancel(entry.timer);
            if Instant::now() >= entry.expires {
                continue;
            }
            // EOF or unsolicited bytes might already be queued before the worker
            // dispatches the idle waker. TLS must also check buffered records.
            let socket = &mut entry.socket.connection;
            let ready = if key.tls.is_some() {
                socket.is_reusable_tls()
            } else {
                matches!(socket.read(&mut [0; 1]), Err(e) if e.kind() == ErrorKind::WouldBlock)
            };
            if !ready {
                continue;
            }
            socket.watch_io(waker.clone());
            return Some(entry.socket);
        }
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
        let pool = Arc::downgrade(self);
        let Ok(timer) = self.timers.schedule_at(expires, move |timer| {
            if let Some(pool) = pool.upgrade() {
                pool.remove(timer, false);
            }
        }) else {
            return;
        };
        // Replace the previous client's waker. Only TLS control messages
        // can legitimately arrive while an HTTP connection is idle.
        socket.connection.watch_io(
            Arc::new(IdleWake {
                pool: Arc::downgrade(self),
                timer,
            })
            .into(),
        );
        if idle.len() >= self.limit {
            if let Some(oldest) = idle.pop_front() {
                self.timers.cancel(oldest.timer);
            }
        }
        idle.push_back(Idle {
            key,
            socket,
            expires,
            timer,
        });
    }

    fn remove(&self, timer: TimerId, io_wake: bool) {
        let mut guard = self.idle.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(idle) = guard.as_mut() {
            if let Some(index) = idle.iter().position(|entry| entry.timer == timer) {
                if io_wake
                    && idle[index].key.tls.is_some()
                    && idle[index].socket.connection.is_reusable_tls()
                {
                    return;
                }
                idle.remove(index);
                self.timers.cancel(timer);
            }
        }
    }

    pub(crate) fn close(&self) {
        let entries = self.idle.lock().unwrap_or_else(|p| p.into_inner()).take();
        if let Some(entries) = entries {
            for entry in entries {
                self.timers.cancel(entry.timer);
            }
        }
    }
}

impl Drop for Pool {
    fn drop(&mut self) {
        self.close();
    }
}

// A timer ID uniquely identifies an idle interval. A delayed wake from an
// earlier checkout cannot invalidate the next use of the same connection.
struct IdleWake {
    pool: Weak<Pool>,
    timer: TimerId,
}

impl Wake for IdleWake {
    fn wake(self: Arc<Self>) {
        if let Some(pool) = self.pool.upgrade() {
            pool.remove(self.timer, true);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ExchangeContext;
    use aeg_maia::net::{ConnectOptions, ConnectRequest, Connector};
    use std::net::{Shutdown, TcpListener, TcpStream};

    fn pair(worker: &ExchangeContext, listener: &TcpListener) -> (Socket, TcpStream) {
        let endpoint = RemoteEndpoint::new(listener.local_addr().unwrap()).unwrap();
        let mut attempt = worker
            .connector
            .connect(ConnectRequest::new(endpoint, ConnectOptions::default()))
            .unwrap();
        let connection = loop {
            if let Some(connection) = attempt.poll().unwrap() {
                break connection;
            }
            std::thread::sleep(Duration::from_millis(1));
        };
        let peer = listener.accept().unwrap().0;
        (
            Socket {
                connection,
                endpoint,
                _descriptor: worker.upstreams.reserve_socket().unwrap(),
            },
            peer,
        )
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
        let (good, good_peer) = pair(&worker, &listener);
        let peers = [good.endpoint];
        pool.put(key.clone(), good);
        let (foreign, _foreign_peer) = pair(&worker, &listener);
        pool.put(other.clone(), foreign);
        let (mut stale, closing_peer) = pair(&worker, &listener);
        closing_peer.shutdown(Shutdown::Write).unwrap();
        // Ensure FIN reached the reader without dispatching I/O notifications.
        let end = Instant::now() + Duration::from_secs(2);
        loop {
            match stale.connection.read(&mut [0; 1]) {
                Ok(0) => break,
                Err(e) if e.kind() == ErrorKind::WouldBlock => {
                    assert!(Instant::now() < end);
                    std::thread::sleep(Duration::from_millis(1));
                }
                result => panic!("expected FIN, got {result:?}"),
            }
        }
        pool.put(key.clone(), stale);
        assert_eq!(timers.len(), 3);
        let socket = pool.checkout(&key, &peers, Waker::noop()).unwrap();
        assert_eq!(
            socket.connection.local_addr().unwrap(),
            good_peer.peer_addr().unwrap()
        );
        assert_eq!(timers.len(), 1);
        assert!(pool.checkout(&key, &peers, Waker::noop()).is_none());
        assert!(pool.checkout(&other, &peers, Waker::noop()).is_some());
        assert_eq!(timers.len(), 0);
    }

    #[cfg(windows)]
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
            let poll =
                |relay: &mut super::super::Relay| relay.poll(&worker, Waker::noop(), true).unwrap();
            if limit != 1 {
                // Disabled and unsaturated pools initiate a dial immediately.
                let (socket, _peer) = pair(&worker, &listener);
                assert!(matches!(poll(&mut relay), ExchangePoll::Wait(_)));
                worker.upstreams.put(busy.origin.key.clone(), socket);
                assert_eq!(timers.len(), usize::from(limit != 0));
                continue;
            }
            assert!(matches!(poll(&mut relay), ExchangePoll::Yield));
            let (old, _peer) = pair(&worker, &listener);
            worker.upstreams.put(busy.origin.key.clone(), old);
            let (socket, current_peer) = pair(&worker, &listener);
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
            assert_eq!(timers.len(), 0);
            let mut miss = handler.start(&request, false).unwrap();
            for _ in 0..3 {
                assert!(matches!(poll(&mut miss), ExchangePoll::Yield));
            }
            assert!(matches!(poll(&mut miss), ExchangePoll::Wait(_)));
            assert!(!miss.dial.reused);
        }
    }
}
