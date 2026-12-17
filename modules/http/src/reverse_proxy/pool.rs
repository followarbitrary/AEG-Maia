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
    limit: usize,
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
            return None;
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
            return None;
        }
        socket.watch_io(waker.clone());
        Some(entry.socket)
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
