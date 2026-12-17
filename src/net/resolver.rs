//! Worker-local name resolution. Only the resolver threads call the system
//! resolver, and they never hold a queue or cache lock during that call.

use super::RemoteEndpoint;
use std::collections::{HashMap, VecDeque};
use std::io;
use std::net::{SocketAddr, ToSocketAddrs};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

const THREADS: usize = 2;
const MAX_QUEUE: usize = 64;
const MAX_ENTRIES: usize = 256;
const MAX_PEERS: usize = 8;
const SUCCESS_TTL: Duration = Duration::from_secs(60);
const FAILURE_TTL: Duration = Duration::from_secs(5);

/// Share one resolver across a worker's connections. Construction starts no
/// threads. Only call lookup after fork, never in master or config callbacks.
/// Dropping the resolver cancels queued work and joins the threads. In-flight
/// system lookups cannot be interrupted and may delay worker shutdown.
#[derive(Debug, Default)]
pub struct Resolver {
    pool: Mutex<Option<Pool>>,
}

impl Resolver {
    pub fn new() -> Self {
        Self::default()
    }

    /// Poll a hostname without waiting for name resolution. None means queued
    /// or in flight. Poll again on a later tick with a caller-owned deadline.
    /// A full queue rejects new names with WouldBlock. Cached answers and
    /// in-flight work are shared across ports and ASCII case variants.
    pub fn lookup(&self, host: &str, port: u16) -> io::Result<Option<Arc<[RemoteEndpoint]>>> {
        if host.is_empty()
            || host.len() > 254
            || !host.bytes().all(|b| b.is_ascii_graphic())
            || port == 0
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid host or port",
            ));
        }
        let mut pool = self.pool.lock().unwrap_or_else(|p| p.into_inner());
        if pool.is_none() {
            *pool = Some(Pool::start()?);
        }
        let shared = &pool.as_ref().expect("initialized resolver").shared;
        if host.bytes().any(|b| b.is_ascii_uppercase()) {
            shared.lookup(&host.to_ascii_lowercase(), port)
        } else {
            shared.lookup(host, port)
        }
    }
}

// Threads own only Shared. The resolver owns the handles, so dropping the
// last resolver always reaches Pool::drop, even while threads are waiting.
#[derive(Debug, Default)]
struct Pool {
    shared: Arc<Shared>,
    threads: Vec<JoinHandle<()>>,
}

impl Pool {
    fn start() -> io::Result<Self> {
        let mut pool = Self::default();
        for _ in 0..THREADS {
            let shared = Arc::clone(&pool.shared);
            // Drop also joins any threads created before a spawn failure.
            pool.threads.push(
                thread::Builder::new()
                    .name("maia-resolver".into())
                    .spawn(move || shared.run())?,
            );
        }
        Ok(pool)
    }
}

impl Drop for Pool {
    fn drop(&mut self) {
        {
            let mut state = self.shared.state.lock().unwrap_or_else(|p| p.into_inner());
            state.stopping = true;
            state.queue.clear();
        }
        self.shared.ready.notify_all();
        for handle in self.threads.drain(..) {
            let _ = handle.join();
        }
    }
}

#[derive(Debug, Default)]
struct Shared {
    state: Mutex<State>,
    ready: Condvar,
}

#[derive(Debug, Default)]
struct State {
    queue: VecDeque<(Arc<str>, u16)>,
    entries: HashMap<Arc<str>, Entry>,
    stopping: bool,
}

#[derive(Debug)]
enum Entry {
    Pending,
    Ready {
        until: Instant,
        result: Result<Arc<[RemoteEndpoint]>, io::ErrorKind>,
    },
}

impl Shared {
    fn lookup(&self, host: &str, port: u16) -> io::Result<Option<Arc<[RemoteEndpoint]>>> {
        let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        match state.entries.get(host) {
            Some(Entry::Pending) => return Ok(None),
            Some(Entry::Ready { until, result }) if Instant::now() < *until => {
                let peers = result.as_ref().map_err(|kind| io::Error::from(*kind))?;
                if peers[0].address().port() == port {
                    return Ok(Some(Arc::clone(peers)));
                }
                // DNS names, unlike the endpoints we return, do not depend on the port.
                return peers
                    .iter()
                    .map(|peer| {
                        let mut address = peer.address();
                        address.set_port(port);
                        RemoteEndpoint::new(address)
                    })
                    .collect::<io::Result<_>>()
                    .map(Some);
            }
            _ => {}
        }
        if state.queue.len() >= MAX_QUEUE {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "resolver queue full",
            ));
        }
        if state.entries.len() == MAX_ENTRIES && !state.entries.contains_key(host) {
            // Pending hosts are pinned. At most MAX_QUEUE + THREADS are pending.
            let victim = state
                .entries
                .iter()
                .filter_map(|(key, entry)| match entry {
                    Entry::Pending => None,
                    Entry::Ready { until, .. } => Some((*until, key)),
                })
                .min_by_key(|(until, _)| *until)
                .expect("cache larger than backlog")
                .1
                .clone();
            state.entries.remove(&victim);
        }
        let host: Arc<str> = Arc::from(host);
        state.entries.insert(Arc::clone(&host), Entry::Pending);
        state.queue.push_back((host, port));
        drop(state);
        self.ready.notify_one();
        Ok(None)
    }

    fn run(&self) {
        loop {
            let job = {
                let state = self.state.lock().unwrap_or_else(|p| p.into_inner());
                let mut state = self
                    .ready
                    .wait_while(state, |state| !state.stopping && state.queue.is_empty())
                    .unwrap_or_else(|p| p.into_inner());
                state.queue.pop_front()
            };
            let Some((host, port)) = job else { return };
            let result = (host.as_ref(), port)
                .to_socket_addrs()
                .and_then(endpoints)
                .map_err(|error| error.kind());
            let ttl = if result.is_ok() {
                SUCCESS_TTL
            } else {
                FAILURE_TTL
            };
            let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
            state.entries.insert(
                host,
                Entry::Ready {
                    until: Instant::now() + ttl,
                    result,
                },
            );
        }
    }
}

fn endpoints(addresses: impl IntoIterator<Item = SocketAddr>) -> io::Result<Arc<[RemoteEndpoint]>> {
    let mut peers = Vec::with_capacity(MAX_PEERS);
    for address in addresses {
        let Ok(peer) = RemoteEndpoint::new(address) else {
            continue;
        };
        if peers.contains(&peer) {
            continue;
        }
        if peers.len() < MAX_PEERS {
            peers.push(peer);
        } else if peers
            .iter()
            .all(|p| p.address().is_ipv4() != address.is_ipv4())
        {
            // Keep OS ordering but retain a fallback from the other family.
            peers[MAX_PEERS - 1] = peer;
            break;
        }
    }
    if peers.is_empty() {
        return Err(io::ErrorKind::AddrNotAvailable.into());
    }
    Ok(peers.into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Barrier;

    #[test]
    fn successful_and_failed_answers_expire_and_pending_jobs_are_not_evicted() {
        let shared = Shared::default();
        let now = Instant::now();
        let future = now + SUCCESS_TTL;
        assert!(shared.lookup("pending.test", 80).unwrap().is_none());
        let peers = endpoints(["127.0.0.1:80".parse().unwrap()]).unwrap();
        {
            let mut state = shared.state.lock().unwrap();
            for n in 1..MAX_ENTRIES {
                state.entries.insert(
                    Arc::from(format!("host{n}")),
                    Entry::Ready {
                        until: future + Duration::from_secs(n as u64),
                        result: Ok(peers.clone()),
                    },
                );
            }
        }
        assert!(shared.lookup("new.test", 80).unwrap().is_none());
        {
            let mut state = shared.state.lock().unwrap();
            assert_eq!(state.entries.len(), MAX_ENTRIES);
            assert!(state.entries.contains_key("pending.test"));
            assert!(!state.entries.contains_key("host1"));
            state.entries.insert(
                Arc::from("host2"),
                Entry::Ready {
                    until: future,
                    result: Err(io::ErrorKind::AddrNotAvailable),
                },
            );
        }
        assert_eq!(
            shared.lookup("host2", 80).unwrap_err().kind(),
            io::ErrorKind::AddrNotAvailable
        );
        assert!(shared.lookup("host3", 80).unwrap().is_some());
        for host in ["host2", "host3"] {
            if let Entry::Ready { until, .. } =
                shared.state.lock().unwrap().entries.get_mut(host).unwrap()
            {
                *until = now;
            }
            assert!(shared.lookup(host, 80).unwrap().is_none());
        }
    }

    fn wait(resolver: &Resolver, host: &str, port: u16) -> Arc<[RemoteEndpoint]> {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if let Some(peers) = resolver.lookup(host, port).unwrap() {
                return peers;
            }
            assert!(Instant::now() < deadline, "lookup timed out");
            thread::sleep(Duration::from_millis(2));
        }
    }

    #[test]
    fn localhost_is_lazy_and_cached_across_ports_and_threads() {
        let resolver = Arc::new(Resolver::default());
        for (host, port) in [("", 80), ("local\0host", 80), ("localhost", 0)] {
            assert_eq!(
                resolver.lookup(host, port).unwrap_err().kind(),
                io::ErrorKind::InvalidInput
            );
        }
        assert!(resolver.pool.lock().unwrap().is_none());
        let barrier = Barrier::new(8);
        let results = thread::scope(|scope| {
            let callers: Vec<_> = (0..8)
                .map(|_| {
                    scope.spawn(|| {
                        barrier.wait();
                        wait(&resolver, "LOCALHOST", 8080)
                    })
                })
                .collect();
            callers
                .into_iter()
                .map(|t| t.join().unwrap())
                .collect::<Vec<_>>()
        });
        let peers = &results[0];
        assert!(results.iter().all(|result| Arc::ptr_eq(peers, result)));
        assert!(peers.iter().any(|p| p.address().ip().is_loopback()));
        assert!(peers.iter().all(|p| p.address().port() == 8080));
        let other_port = resolver.lookup("localhost", 443).unwrap().unwrap();
        assert_eq!(peers.len(), other_port.len());
        for (a, b) in peers.iter().zip(other_port.iter()) {
            assert_eq!(a.address().ip(), b.address().ip());
            assert_eq!(b.address().port(), 443);
        }
        let shared = {
            let guard = resolver.pool.lock().unwrap();
            let pool = guard.as_ref().unwrap();
            assert_eq!(pool.threads.len(), THREADS);
            assert_eq!(pool.shared.state.lock().unwrap().entries.len(), 1);
            Arc::downgrade(&pool.shared)
        };
        drop(resolver);
        assert!(
            shared.upgrade().is_none(),
            "resolver workers were not joined"
        );
    }

    #[test]
    fn limits_unique_peers_without_losing_a_late_address_family() {
        let mut addresses: Vec<_> = (1..=32)
            .map(|last| SocketAddr::from(([127, 0, 0, last], 80)))
            .collect();
        addresses.insert(0, addresses[0]);
        addresses.insert(0, "0.0.0.0:80".parse().unwrap());
        addresses.insert(0, "[::1]:0".parse().unwrap());
        addresses.push("[::1]:80".parse().unwrap());
        let peers = endpoints(addresses).unwrap();
        assert_eq!(peers.len(), MAX_PEERS);
        for (i, peer) in peers.iter().enumerate() {
            assert!(!peers[..i].contains(peer));
            assert_eq!(peer.address().port(), 80);
        }
        assert_eq!(peers[0].address(), "127.0.0.1:80".parse().unwrap());
        assert!(peers.iter().any(|p| p.address().is_ipv6()));
        assert!(endpoints(["[::]:80".parse().unwrap()]).is_err());
    }

    #[test]
    fn coalesces_pending_hosts_and_cancels_the_bounded_backlog_on_drop() {
        // Hold the work in a queue without a consumer; no external name is resolved.
        let shared = Arc::new(Shared::default());
        let pool = Pool {
            shared: Arc::clone(&shared),
            threads: vec![],
        };
        for i in 0..MAX_QUEUE {
            for port in [80, 443] {
                assert!(
                    shared
                        .lookup(&format!("site{i}.test"), port)
                        .unwrap()
                        .is_none()
                );
            }
        }
        assert_eq!(shared.state.lock().unwrap().queue.len(), MAX_QUEUE);
        assert_eq!(
            shared.lookup("full.test", 80).unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        drop(pool);
        assert!(shared.state.lock().unwrap().queue.is_empty());
    }
}
