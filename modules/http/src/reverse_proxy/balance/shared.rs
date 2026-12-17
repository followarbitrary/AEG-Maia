//! Persistent upstream state shared by active, starting and draining workers.
//! Only fixed-width records go in the mapping. All Rust objects stay private.
mod pool;
use super::{Group, State};
use aeg_maia::memory::{RegionSpec, SharedMemory};
use aeg_maia::module::WorkerContext;
use pool::{BLOCK, Binding, Owner};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{
    Arc, Mutex, Weak,
    atomic::{Ordering, fence},
};
use std::time::{Duration, Instant};

const NODE_BYTES: usize = 48;
const POOL: &str = "http::upstream_pool";
pub(in crate::reverse_proxy) type Key = [u8; 32];

// The mapping never outlives this binary. Hash parsed configuration (including
// defaults and ordered backends), not TOML spelling, generation or route index.
fn key(description: String) -> Key {
    ring::digest::digest(&ring::digest::SHA256, description.as_bytes())
        .as_ref()
        .try_into()
        .expect("SHA-256 length")
}

pub(in crate::reverse_proxy) fn named(name: &str, group: &crate::UpstreamConfig) -> Key {
    key(format!("upstream {name:?} {group:?}"))
}

pub(in crate::reverse_proxy) fn inline(route: &crate::RouteConfig) -> Key {
    key(format!(
        "route {:?} {:?} {:?} {:?} {:?} {:?} {:?}",
        route.match_type,
        route.method,
        route.path,
        route.proxy_pass,
        route.proxy_backends,
        route.proxy_tls,
        route.proxy_health
    ))
}

fn requested(config: &crate::HttpConfig) -> BTreeMap<Key, usize> {
    let mut groups = BTreeMap::new();
    if config.listen.is_empty() {
        return groups;
    }
    let mut used = BTreeSet::new();
    for route in &config.routes {
        if let Some(name) = &route.proxy_upstream {
            if used.insert(name) {
                let group = &config.upstreams[name];
                if group.backends.len() > 1 || group.health.is_some() {
                    groups.insert(named(name, group), group.backends.len());
                }
            }
        } else {
            let nodes = route.proxy_backends.as_ref().map_or(1, Vec::len);
            if nodes > 1 || route.proxy_health.is_some() {
                groups.insert(inline(route), nodes);
            }
        }
    }
    groups
}

pub(crate) fn regions(
    config: &crate::HttpConfig,
    bytes: usize,
    workers: usize,
) -> Result<Vec<RegionSpec>, String> {
    let groups = requested(config);
    let blocks = if groups.is_empty() {
        0
    } else {
        workers + groups.len() + groups.values().sum::<usize>()
    };
    if blocks > bytes / BLOCK || bytes / BLOCK > u32::MAX as usize {
        return Err(format!(
            "HTTP upstream pool requires {} bytes, allocated {bytes}",
            blocks * BLOCK
        ));
    }
    Ok(vec![RegionSpec {
        name: "upstream_pool".into(),
        bytes,
    }])
}

#[derive(Debug)]
pub(crate) struct SharedWorker {
    memory: Arc<SharedMemory>,
    bindings: BTreeMap<Key, Binding>,
    pub(super) trial_timeout_ms: u64,
    // Completion and cancellation can run in Drop, so enqueue when another
    // worker holds the region. Weak groups prevent a reference cycle.
    deferred: Mutex<VecDeque<Weak<Group>>>,
}

impl SharedWorker {
    pub(crate) fn new(
        memory: Arc<SharedMemory>,
        config: &crate::HttpConfig,
        ctx: &WorkerContext,
    ) -> Result<Arc<Self>, String> {
        let owner = Owner {
            slot: ctx.slot,
            incarnation: ctx.incarnation,
        };
        Self::attach(
            memory,
            config,
            owner,
            &ctx.peers.reaped(),
            Duration::from_millis(ctx.config.process.startup_timeout_ms),
        )
    }

    fn attach(
        memory: Arc<SharedMemory>,
        config: &crate::HttpConfig,
        owner: Owner,
        reaped: &BTreeMap<usize, u64>,
        timeout: Duration,
    ) -> Result<Arc<Self>, String> {
        let groups = requested(config);
        let bindings = if groups.is_empty() {
            BTreeMap::new()
        } else {
            // Only startup may yield to another worker registering its groups.
            // The runtime path below always uses a single nonblocking attempt.
            let deadline = Instant::now() + timeout;
            let mut guard = loop {
                match memory
                    .try_region(POOL)
                    .map_err(|e| format!("HTTP upstream pool: {e}"))?
                {
                    Some(guard) => break guard,
                    None if Instant::now() < deadline => std::thread::yield_now(),
                    None => return Err("HTTP upstream pool busy during startup".into()),
                }
            };
            let bindings = guard.with_bytes(|bytes| pool::bind(bytes, &groups, owner, reaped));
            if guard.owner_died() {
                guard
                    .make_consistent()
                    .map_err(|e| format!("HTTP upstream pool: {e}"))?;
            }
            bindings?
        };
        // A passive trial may still be uploading, waiting for the response
        // head or streaming the body. Only reclaim an abandoned attempt after
        // all three bounded phases could have completed.
        let trial_timeout_ms = config.header_timeout_ms.max(config.body_timeout_ms)
            + config.effective_proxy_response_timeout_ms()
            + config.write_timeout_ms
            + 100;
        Ok(Arc::new(Self {
            memory,
            bindings,
            trial_timeout_ms,
            deferred: Mutex::default(),
        }))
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
    binding: Binding,
}

#[derive(Debug)]
pub(in crate::reverse_proxy) enum Access {
    Busy,
    Failed,
}

impl Region {
    pub(super) fn new(worker: &Arc<SharedWorker>, key: &Key, nodes: usize) -> Result<Self, String> {
        let binding = worker
            .bindings
            .get(key)
            .filter(|binding| binding.nodes.len() == nodes)
            .ok_or("missing or invalid HTTP upstream binding")?;
        Ok(Self {
            worker: worker.clone(),
            binding: binding.clone(),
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
            .try_region(POOL)
            .map_err(|_| Access::Failed)?
            .ok_or(Access::Busy)?;
        // The published copy is never overwritten in place. Even if a worker
        // dies halfway through an update, the selected copy remains complete.
        let result = guard.with_bytes(|bytes| {
            let selector = self.binding.selector;
            let published = bytes[selector] as usize * NODE_BYTES;
            let next = NODE_BYTES - published;
            for (node, &offset) in states.iter_mut().zip(&self.binding.nodes) {
                *node = decode(&bytes[offset + published..][..NODE_BYTES]);
            }
            let result = update(states);
            for (node, &offset) in states.iter().zip(&self.binding.nodes) {
                encode(node, &mut bytes[offset + next..][..NODE_BYTES]);
            }
            // Publish all nodes together only after every snapshot store.
            fence(Ordering::Release);
            bytes[selector] ^= 1;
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::HttpConfig;

    #[test]
    fn pool_layout_is_fixed_and_only_referenced_managed_groups_need_blocks() {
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
        let groups = requested(&config);
        assert_eq!(groups.len(), 3);
        assert_eq!(groups[&named("api", &config.upstreams["api"])], 2);
        assert_eq!(groups[&inline(&config.routes[3])], 1);
        assert_eq!(groups[&inline(&config.routes[4])], 2);
        // Three groups, five nodes and two workers.
        let bytes = BLOCK * 10;
        let plan = regions(&config, bytes, 2).unwrap();
        assert_eq!(regions(&config, bytes, 1).unwrap(), plan);
        assert!(regions(&config, bytes - 1, 2).is_err());
        config.listen.clear();
        assert!(requested(&config).is_empty());
        assert_eq!(regions(&config, bytes, 2).unwrap(), plan);
    }

    #[test]
    fn identity_includes_backend_order_and_health_and_tls_configuration() {
        let mut group = crate::UpstreamConfig {
            backends: vec![
                crate::ProxyBackend::new("localhost:8081"),
                crate::ProxyBackend::new("localhost:8082"),
            ],
            health: None,
            tls: None,
        };
        let key = named("api", &group);
        assert_ne!(named("other", &group), key);
        group.backends.reverse();
        assert_ne!(named("api", &group), key);
        group.backends.reverse();
        group.backends[0].weight += 1;
        assert_ne!(named("api", &group), key);
        group.backends[0].weight -= 1;
        group.health = Some(crate::ProxyHealthConfig::default());
        assert_ne!(named("api", &group), key);
        group.health = None;
        group.tls = Some(crate::ProxyTlsConfig::default());
        assert_ne!(named("api", &group), key);
    }

    #[cfg(all(target_os = "linux", target_has_atomic = "64"))]
    fn setup(backend: &str) -> (Arc<SharedMemory>, HttpConfig) {
        let spec = RegionSpec {
            name: POOL.into(),
            bytes: BLOCK * 24,
        };
        let memory = Arc::new(SharedMemory::create_with_regions(4096, &[spec]).unwrap());
        let value = toml::from_str(&format!(
            r#"
            listen = ["127.0.0.1:8080"]
            write_timeout_ms = 60000
            [upstreams.api]
            {backend}
            [[routes]]
            proxy_upstream = "api"
        "#
        ))
        .unwrap();
        (memory, HttpConfig::parse(Some(&value)).unwrap())
    }

    #[cfg(all(target_os = "linux", target_has_atomic = "64"))]
    fn make_group(memory: &Arc<SharedMemory>, config: &HttpConfig, slot: usize) -> Arc<Group> {
        let owner = Owner {
            slot,
            incarnation: slot as u64 + 1,
        };
        let worker = SharedWorker::attach(
            memory.clone(),
            config,
            owner,
            &BTreeMap::new(),
            Duration::from_secs(1),
        )
        .unwrap();
        let proxy =
            crate::ReverseProxyHandler::from_named("api", &config.upstreams["api"]).unwrap();
        proxy.group.bind(&worker, &proxy.region.unwrap()).unwrap();
        proxy.group
    }

    #[cfg(all(target_os = "linux", target_has_atomic = "64"))]
    #[test]
    fn contended_completions_keep_their_order_and_trial_leases_cover_long_transfers() {
        let (memory, mut config) =
            setup("backends = [{address='localhost:8081'}]\nhealth = {fall=2}");
        config.proxy_response_timeout_ms = Some(90_000);
        let a = make_group(&memory, &config, 0);
        let b = make_group(&memory, &config, 1);
        let worker = &a.shared.get().unwrap().worker;
        let now = Instant::now();
        let first = a.select(0, now).unwrap();
        let second = a.select(0, now).unwrap();
        let guard = memory.try_region(POOL).unwrap().unwrap();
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
            b.select(0, due + std::time::Duration::from_secs(120))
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
        let (memory, config) =
            setup("backends = [{address='localhost:8081',weight=2}, {address='localhost:8082'}]");
        let first = make_group(&memory, &config, 0);
        assert_eq!(first.select(0, Instant::now()).unwrap().index, 0);
        let binding = first.shared.get().unwrap().binding.clone();
        let interrupted = memory.clone();
        std::thread::spawn(move || {
            let mut guard = interrupted.try_region(POOL).unwrap().unwrap();
            guard.with_bytes(|bytes| {
                // Simulate death during the next snapshot, before publication.
                let offset = binding.nodes[0]
                    + if bytes[binding.selector] == 0 {
                        NODE_BYTES
                    } else {
                        0
                    };
                bytes[offset..offset + NODE_BYTES].fill(0xff);
            });
            // Trigger robust mutex recovery without forking the test harness.
            std::mem::forget(guard);
        })
        .join()
        .unwrap();
        assert_eq!(
            make_group(&memory, &config, 1)
                .select(0, Instant::now())
                .unwrap()
                .index,
            1
        );
        let handles: Vec<_> = (0..4)
            .map(|i| {
                let memory = memory.clone();
                let config = config.clone();
                std::thread::spawn(move || {
                    let group = make_group(&memory, &config, 2 + i);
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
