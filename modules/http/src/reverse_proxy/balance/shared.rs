//! Fixed-size snapshots in generation-scoped, process-shared robust regions.
//! All Rust values, including queues, clocks and group handles, remain private.
use super::{Group, State};
use aeg_maia::memory::{RegionSpec, SharedMemory};
use std::collections::{BTreeSet, VecDeque};
use std::sync::{
    Arc, Mutex, Weak,
    atomic::{Ordering, fence},
};
use std::time::Instant;

const NODE_BYTES: usize = 48;

fn size(nodes: usize) -> usize {
    1 + 2 * NODE_BYTES * nodes
}

pub(in crate::reverse_proxy) fn named(name: &str) -> String {
    format!("upstream.{name}")
}

pub(in crate::reverse_proxy) fn inline(route: &crate::RouteConfig) -> String {
    // A route's match kind, method, and path uniquely identify it. No route
    // index is needed, so custom factories may reorder or skip routes.
    let id = format!("{:?} {} {}", route.match_type, route.method, route.path);
    let digest = ring::digest::digest(&ring::digest::SHA256, id.as_bytes());
    let mut key = String::from("route.");
    for byte in digest.as_ref() {
        use std::fmt::Write;
        write!(key, "{byte:02x}").expect("write to String");
    }
    key
}

pub(crate) fn regions(config: &crate::HttpConfig, workers: usize) -> Vec<RegionSpec> {
    if workers < 2 || config.listen.is_empty() {
        return vec![];
    }
    let mut regions = Vec::new();
    let mut used = BTreeSet::new();
    for route in &config.routes {
        if let Some(name) = &route.proxy_upstream {
            if used.insert(name) {
                let config = &config.upstreams[name];
                let nodes = config.backends.len();
                if nodes > 1 || config.health.is_some() {
                    regions.push(RegionSpec {
                        name: named(name),
                        bytes: size(nodes),
                    });
                }
            }
        } else {
            let nodes = route.proxy_backends.as_ref().map_or(1, Vec::len);
            if nodes > 1 || route.proxy_health.is_some() {
                regions.push(RegionSpec {
                    name: inline(route),
                    bytes: size(nodes),
                });
            }
        }
    }
    regions
}

#[derive(Debug)]
pub(crate) struct SharedWorker {
    memory: Arc<SharedMemory>,
    pub(super) trial_timeout_ms: u64,
    // Completion and cancellation can run in Drop, so enqueue when another
    // worker holds the region. Weak groups prevent a reference cycle.
    deferred: Mutex<VecDeque<Weak<Group>>>,
}

impl SharedWorker {
    pub(crate) fn new(memory: Arc<SharedMemory>, config: &crate::HttpConfig) -> Arc<Self> {
        // A passive trial may still be uploading, waiting for the response
        // head or streaming the body. Only reclaim an abandoned attempt after
        // all three bounded phases could have completed.
        let trial_timeout_ms = config.header_timeout_ms.max(config.body_timeout_ms)
            + config.idle_timeout_ms
            + config.write_timeout_ms
            + 100;
        Arc::new(Self {
            memory,
            trial_timeout_ms,
            deferred: Mutex::default(),
        })
    }

    pub(super) fn defer(&self, group: &Arc<Group>) {
        self.deferred
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .push_back(Arc::downgrade(group));
    }

    pub(crate) fn flush(&self) -> Result<(), String> {
        // Never hold the queue mutex while acquiring a group's local lock.
        let queue = || self.deferred.lock().unwrap_or_else(|p| p.into_inner());
        let budget = queue().len().min(128);
        for _ in 0..budget {
            let Some(weak) = queue().pop_front() else {
                break;
            };
            if let Some(group) = weak.upgrade() {
                match group.flush() {
                    Ok(true) => {}
                    Ok(false) | Err(Access::Busy) => queue().push_back(weak),
                    Err(Access::Failed) => {
                        return Err("HTTP upstream shared region unavailable".into());
                    }
                }
            }
        }
        Ok(())
    }
}

#[derive(Debug)]
pub(super) struct Region {
    pub(super) worker: Arc<SharedWorker>,
    name: String,
}

#[derive(Debug)]
pub(in crate::reverse_proxy) enum Access {
    Busy,
    Failed,
}

impl Region {
    pub(super) fn new(
        worker: &Arc<SharedWorker>,
        name: &str,
        nodes: usize,
    ) -> Result<Self, String> {
        let name = format!("http::{name}");
        if !worker
            .memory
            .region_specs()
            .iter()
            .any(|spec| spec.name == name && spec.bytes == size(nodes))
        {
            return Err(format!("missing or invalid HTTP upstream region {name:?}"));
        }
        Ok(Self {
            worker: worker.clone(),
            name,
        })
    }

    pub(super) fn transact<R>(
        &self,
        states: &mut [State],
        update: impl FnOnce(&mut [State]) -> R,
    ) -> Result<R, Access> {
        let mut guard = self
            .worker
            .memory
            .try_region(&self.name)
            .map_err(|_| Access::Failed)?
            .ok_or(Access::Busy)?;
        // The published copy is never overwritten in place. Even if a worker
        // dies halfway through an update, the selected copy remains complete.
        let result = guard.with_bytes(|bytes| {
            let (selector, storage) = bytes.split_first_mut().expect("layout checked");
            let (left, right) = storage.split_at_mut(NODE_BYTES * states.len());
            let (published, next) = if *selector == 0 {
                (left, right)
            } else {
                (right, left)
            };
            for (node, chunk) in states.iter_mut().zip(published.chunks_exact(NODE_BYTES)) {
                *node = decode(chunk);
            }
            let result = update(states);
            for (node, chunk) in states.iter().zip(next.chunks_exact_mut(NODE_BYTES)) {
                encode(node, chunk);
            }
            // Publish with one byte only after every snapshot store.
            fence(Ordering::Release);
            *selector ^= 1;
            result
        });
        if guard.owner_died() {
            guard.make_consistent().map_err(|_| Access::Failed)?;
        }
        Ok(result)
    }
}

fn encode(state: &State, dst: &mut [u8]) {
    dst[..8].copy_from_slice(&state.credit.to_le_bytes());
    dst[8..10].copy_from_slice(&state.failures.to_le_bytes());
    dst[10..12].copy_from_slice(&state.missed_probes.to_le_bytes());
    dst[12..14].copy_from_slice(&state.successes.to_le_bytes());
    dst[16..24].copy_from_slice(&state.down_since.to_le_bytes());
    dst[24..32].copy_from_slice(&state.trial_until.to_le_bytes());
    dst[32..40].copy_from_slice(&state.generation.to_le_bytes());
    dst[40..48].copy_from_slice(&state.probe_at.to_le_bytes());
}

fn decode(src: &[u8]) -> State {
    State {
        credit: i64::from_le_bytes(src[..8].try_into().unwrap()),
        failures: u16::from_le_bytes(src[8..10].try_into().unwrap()),
        missed_probes: u16::from_le_bytes(src[10..12].try_into().unwrap()),
        successes: u16::from_le_bytes(src[12..14].try_into().unwrap()),
        down_since: u64::from_le_bytes(src[16..24].try_into().unwrap()),
        trial_until: u64::from_le_bytes(src[24..32].try_into().unwrap()),
        generation: u64::from_le_bytes(src[32..40].try_into().unwrap()),
        probe_at: u64::from_le_bytes(src[40..48].try_into().unwrap()),
    }
}

// Clock values written to the mapping must have the same origin across fork
// and worker replacement. Never store a Rust Instant or use wall clock time.
#[cfg(target_os = "linux")]
pub(super) fn clock_origin() -> (Instant, u64) {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    let now = Instant::now();
    // SAFETY: ts is writable and CLOCK_MONOTONIC is defined on Linux.
    let result = unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut ts) };
    assert_eq!(result, 0, "CLOCK_MONOTONIC unavailable");
    (
        now,
        1 + ts.tv_sec as u64 * 1000 + ts.tv_nsec as u64 / 1_000_000,
    )
}

#[cfg(not(target_os = "linux"))]
pub(super) fn clock_origin() -> (Instant, u64) {
    (Instant::now(), 1)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::HttpConfig;

    #[test]
    fn only_referenced_managed_groups_and_inline_routes_need_a_region() {
        let value = toml::from_str(
            r#"
            listen = ["127.0.0.1:8080"]
            [upstreams.api]
            backends = [{address="localhost:8001"}, {address="localhost:8002"}]
            [upstreams.unused]
            backends = [{address="localhost:8003"}, {address="localhost:8004"}]
            [upstreams.single]
            backends = [{address="localhost:8005"}]
            [[routes]]
            proxy_upstream = "api"
            [[routes]]
            path = "/b"
            proxy_upstream = "api"
            [[routes]]
            path = "/c"
            proxy_upstream = "single"
            [[routes]]
            path = "/d"
            proxy_pass = "localhost:8001"
            proxy_health = { path = "/health" }
            [[routes]]
            path = "/d"
            method = "POST"
            proxy_backends = [{address="localhost:8001"}, {address="localhost:8002"}]
        "#,
        )
        .unwrap();
        let mut config = HttpConfig::parse(Some(&value)).unwrap();
        assert!(regions(&config, 1).is_empty());
        let plan = regions(&config, 2);
        assert_eq!(plan.len(), 3);
        assert_eq!(plan[0].name, named("api"));
        assert_eq!(plan[0].bytes, size(2));
        assert_eq!(plan[1].bytes, size(1));
        assert_ne!(plan[1].name, plan[2].name);
        config.listen.clear();
        assert!(regions(&config, 2).is_empty());
    }

    #[cfg(all(target_os = "linux", target_has_atomic = "64"))]
    #[test]
    fn contended_completions_keep_their_order_and_trial_leases_cover_long_transfers() {
        use crate::{ProxyBackend, ProxyHealthConfig, ReverseProxyHandler};
        let spec = RegionSpec {
            name: "http::upstream.api".into(),
            bytes: size(1),
        };
        let memory = Arc::new(SharedMemory::create_with_regions(4096, &[spec]).unwrap());
        let config = HttpConfig {
            write_timeout_ms: 60_000,
            ..Default::default()
        };
        let worker = SharedWorker::new(memory.clone(), &config);
        let make_group = |worker: &Arc<SharedWorker>| {
            let health = ProxyHealthConfig {
                fall: 2,
                ..Default::default()
            };
            let group = ReverseProxyHandler::from_backends(
                &[ProxyBackend::new("localhost:8081")],
                None,
                Some(&health),
            )
            .unwrap()
            .group;
            group.bind(worker, "upstream.api").unwrap();
            group
        };
        let a = make_group(&worker);
        let b = make_group(&SharedWorker::new(memory.clone(), &config));
        let now = Instant::now();
        let first = a.select(0, now).unwrap();
        let second = a.select(0, now).unwrap();
        let guard = memory.try_region("http::upstream.api").unwrap().unwrap();
        assert!(matches!(b.try_select(0, now), Err(Access::Busy)));
        first.report(false, now);
        worker.flush().unwrap();
        drop(guard);
        second.report(true, now);
        worker.flush().unwrap();
        b.select(0, now).unwrap().report(false, now);
        a.select(0, now).unwrap().report(false, now);
        assert!(b.select(0, now).is_none());

        let due = now + std::time::Duration::from_secs(6);
        let trial = a.select(0, due).unwrap();
        assert!(
            b.select(0, due + std::time::Duration::from_secs(31))
                .is_none()
        );
        let later = due + std::time::Duration::from_millis(worker.trial_timeout_ms + 10);
        let replacement = b.select(0, later).unwrap();
        trial.report(true, later);
        assert!(a.select(0, later).is_none());
        replacement.report(true, later);
        assert!(a.select(0, later).is_some());
    }

    #[cfg(all(target_os = "linux", target_has_atomic = "64"))]
    #[test]
    fn concurrent_schedulers_recover_only_the_published_snapshot_after_owner_death() {
        use crate::{ProxyBackend, ReverseProxyHandler};
        let spec = RegionSpec {
            name: "http::upstream.api".into(),
            bytes: size(2),
        };
        let memory = Arc::new(SharedMemory::create_with_regions(4096, &[spec]).unwrap());
        let make_group = || {
            let worker = SharedWorker::new(memory.clone(), &HttpConfig::default());
            let mut nodes = [
                ProxyBackend::new("localhost:8081"),
                ProxyBackend::new("localhost:8082"),
            ];
            nodes[0].weight = 2;
            let group = ReverseProxyHandler::from_backends(&nodes, None, None)
                .unwrap()
                .group;
            group.bind(&worker, "upstream.api").unwrap();
            group
        };
        let first = make_group();
        assert_eq!(first.select(0, Instant::now()).unwrap().index, 0);
        let interrupted = memory.clone();
        std::thread::spawn(move || {
            let mut guard = interrupted
                .try_region("http::upstream.api")
                .unwrap()
                .unwrap();
            guard.with_bytes(|bytes| {
                // Simulate death during the next snapshot, before publication.
                let offset = if bytes[0] == 0 { 1 + 2 * NODE_BYTES } else { 1 };
                bytes[offset..offset + NODE_BYTES].fill(0xff);
            });
            // Trigger robust mutex recovery without forking the test harness.
            std::mem::forget(guard);
        })
        .join()
        .unwrap();
        assert_eq!(make_group().select(0, Instant::now()).unwrap().index, 1);
        let handles: Vec<_> = (0..4)
            .map(|_| {
                let group = make_group();
                std::thread::spawn(move || {
                    let mut counts = [0; 2];
                    for _ in 0..300 {
                        loop {
                            match group.try_select(0, Instant::now()) {
                                Ok(Some(pick)) => {
                                    counts[pick.index] += 1;
                                    break;
                                }
                                Err(Access::Busy) => std::thread::yield_now(),
                                _ => panic!("healthy group became unavailable"),
                            }
                        }
                    }
                    counts
                })
            })
            .collect();
        let mut total = [0; 2];
        for handle in handles {
            let counts = handle.join().unwrap();
            total[0] += counts[0];
            total[1] += counts[1];
        }
        assert_eq!(total, [800, 400]);
    }
}
