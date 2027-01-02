//! Persistent upstream state shared by active, starting and draining workers.
//! Only fixed-width records go in the mapping. All Rust objects stay private.
mod pool;
use super::{LocalState, Outcome, ProxyHealthConfig, Report, State};
use aeg_maia::memory::{LayoutKind, Region as PoolRegion, RegionGuard, RegionSpec, SharedMemory};
use aeg_maia::module::WorkerContext;
use pool::{BLOCK, Binding, Layout, Owner};
use std::collections::{BTreeMap, VecDeque};
use std::sync::{
    Arc, Mutex, OnceLock,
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

// Match the effective lookup rules: header names ignore ASCII case, while
// cookie names are case sensitive for both hashing and sticky routing.
fn policy_identity(
    balance: crate::ProxyBalance,
    hash_key: Option<&str>,
    sticky_cookie: Option<&str>,
) -> (crate::ProxyBalance, Option<String>) {
    use crate::ProxyBalance;
    let parameter = match balance {
        ProxyBalance::ConsistentHash => {
            let key = hash_key.unwrap_or(ProxyBalance::DEFAULT_HASH_KEY);
            Some(if key.starts_with("header:") {
                key.to_ascii_lowercase()
            } else {
                key.to_owned()
            })
        }
        ProxyBalance::Sticky => Some(
            sticky_cookie
                .unwrap_or(ProxyBalance::DEFAULT_STICKY_COOKIE)
                .to_owned(),
        ),
        ProxyBalance::RoundRobin | ProxyBalance::LeastConn | ProxyBalance::IpHash => None,
    };
    (balance, parameter)
}

pub(in crate::reverse_proxy) fn named(
    name: &str,
    group: &crate::UpstreamConfig,
    version: crate::ProxyHttpVersion,
) -> Key {
    let crate::UpstreamConfig {
        backends,
        balance,
        hash_key,
        sticky_cookie,
        max_in_flight,
        send_proxy_protocol,
        tls,
        health,
    } = group;
    let policy = policy_identity(*balance, hash_key.as_deref(), sticky_cookie.as_deref());
    key(format!(
        "upstream {name:?} {backends:?} {policy:?} {max_in_flight} {tls:?} {health:?} {version:?} {send_proxy_protocol:?}"
    ))
}

pub(in crate::reverse_proxy) fn inline(
    route: &crate::RouteConfig,
    scope: Option<&crate::config::ProxyScope>,
) -> Key {
    key(format!(
        "route {:?} {:?} {:?} {:?} {:?} {:?} {:?} {:?} {:?} {:?} {:?} {:?}",
        scope,
        route.match_type,
        route.method,
        route.path,
        route.proxy_pass,
        route.proxy_backends,
        policy_identity(
            route.proxy_balance.unwrap_or_default(),
            route.proxy_hash_key.as_deref(),
            route.proxy_sticky_cookie.as_deref(),
        ),
        route.proxy_tls,
        route.proxy_health,
        route.send_proxy_protocol.unwrap_or_default(),
        route.proxy_http_version.unwrap_or_default(),
        route
            .proxy_max_in_flight
            .unwrap_or_else(crate::config::default_group_limit)
    ))
}

fn requested(config: &crate::HttpConfig) -> BTreeMap<Key, Layout> {
    let mut groups = BTreeMap::new();
    if !config.has_listeners() {
        return groups;
    }
    for (name, (group, version)) in config.referenced_upstreams() {
        if group.backends.len() > 1 || group.health.is_some() {
            groups.insert(
                named(&name, group, version),
                Layout::new(group.backends.len(), group.balance),
            );
        }
    }
    for table in config.proxy_tables() {
        let scope = table.scope();
        for route in table.routes.iter().filter(|r| r.proxy_upstream.is_none()) {
            let nodes = route.proxy_backends.as_ref().map_or(1, Vec::len);
            if nodes > 1 || route.proxy_health.is_some() {
                groups.insert(
                    inline(route, scope.as_ref()),
                    Layout::new(nodes, route.proxy_balance.unwrap_or_default()),
                );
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
        workers
            + groups
                .values()
                .map(|g| 1 + g.nodes + (workers + 1) * g.rows)
                .sum::<usize>()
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
    pool: PoolRegion,
    bindings: BTreeMap<Key, Binding>,
    trial_overhead_ms: u64,
    response_timeout_ms: u64,
    // Completion and cancellation can run in Drop, so enqueue when another
    // worker holds the region. Keep pending refunds alive independently
    // of the last handler, without retaining the worker through its group.
    deferred: Mutex<VecDeque<Deferred>>,
    final_flush: OnceLock<Instant>,
    reaped: Option<Mutex<Arc<BTreeMap<usize, u64>>>>,
}

impl SharedWorker {
    // The route that acquired the trial owns its deadline. A long-polling
    // route must not extend the recovery delay for every other route.
    pub(super) fn trial_timeout_ms(&self, response_timeout_ms: Option<u64>) -> u64 {
        self.trial_overhead_ms + response_timeout_ms.unwrap_or(self.response_timeout_ms)
    }

    pub(crate) fn new(
        memory: Arc<SharedMemory>,
        config: &crate::HttpConfig,
        ctx: &WorkerContext,
    ) -> Result<Arc<Self>, String> {
        let owner = Owner {
            slot: ctx.peers.shared_slot(ctx.slot),
            incarnation: ctx.incarnation,
        };
        Self::attach(
            memory,
            config,
            owner,
            &ctx.peers.shared_reaped(),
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
        let pool = memory
            .region(POOL)
            .map_err(|e| format!("HTTP upstream pool: {e}"))?;
        if pool.spec().kind != LayoutKind::Raw || pool.spec().shards != 1 {
            return Err("invalid HTTP upstream pool layout".into());
        }
        let groups = requested(config);
        let bindings = if groups.is_empty() {
            BTreeMap::new()
        } else {
            // Only startup may yield to another worker registering its groups.
            // Runtime acquisition uses a bounded number of nonblocking attempts.
            let deadline = Instant::now() + timeout;
            let mut guard = loop {
                match pool
                    .try_lock(0)
                    .map_err(|e| format!("HTTP upstream pool: {e}"))?
                {
                    Some(guard) => break guard,
                    None if Instant::now() < deadline => std::thread::yield_now(),
                    None => return Err("HTTP upstream pool busy during startup".into()),
                }
            };
            begin_pool_update(&mut guard).map_err(|_| "HTTP upstream pool inconsistent")?;
            let result = guard.with_bytes(|bytes| pool::bind(bytes, &groups, owner, reaped));
            guard.commit_update();
            result?
        };
        // A passive trial may still be uploading, waiting for the response
        // head or streaming the body. Only reclaim an abandoned attempt after
        // all three bounded phases could have completed.
        let trial_overhead_ms =
            config.header_timeout_ms.max(config.body_timeout_ms) + config.write_timeout_ms + 100;
        Ok(Arc::new(Self {
            pool,
            bindings,
            trial_overhead_ms,
            response_timeout_ms: config.effective_proxy_response_timeout_ms(),
            deferred: Mutex::default(),
            final_flush: OnceLock::new(),
            reaped: groups.values().any(|g| g.rows != 0).then(Mutex::default),
        }))
    }

    fn with_pool<R>(&self, op: impl FnOnce(&mut [u8]) -> R) -> Result<R, Access> {
        let mut guard = try_pool_lock(|| self.pool.try_lock_immediate(0))?;
        begin_pool_update(&mut guard)?;
        let result = guard.with_bytes(op);
        guard.commit_update();
        Ok(result)
    }

    // A survivor must also refund a dead worker when respawn is disabled.
    // The master publishes a fresh snapshot only on a confirmed exit.
    pub(crate) fn reap(&self, reaped: &Arc<BTreeMap<usize, u64>>) -> Result<(), String> {
        let Some(last) = &self.reaped else {
            return Ok(());
        };
        let mut last = last.lock().unwrap_or_else(|p| p.into_inner());
        if !Arc::ptr_eq(&last, reaped) {
            if !reaped.is_empty() {
                match self.with_pool(|bytes| pool::reap(bytes, reaped)) {
                    Ok(()) => {}
                    Err(Access::Busy) => return Ok(()),
                    Err(_) => return Err("HTTP upstream shared region unavailable".into()),
                }
            }
            *last = reaped.clone();
        }
        Ok(())
    }

    /// Called only after the last connection has drained. A final request
    /// can enqueue a result *after* this turn's flush. Let ordinary module
    /// ticks retry without keeping the poller awake on a contended region.
    pub(crate) fn is_drained(&self, now: Instant) -> bool {
        self.deferred
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_empty()
            || now.saturating_duration_since(*self.final_flush.get_or_init(|| now))
                >= Duration::from_millis(100)
    }

    pub(crate) fn flush(self: &Arc<Self>) -> Result<(), String> {
        // Never hold the queue mutex while acquiring a group's local lock.
        let queue = || self.deferred.lock().unwrap_or_else(|p| p.into_inner());
        let budget = queue().len().min(128);
        for _ in 0..budget {
            let Some(entry) = queue().pop_front() else {
                break;
            };
            match entry.flush(self) {
                Ok(true) => {}
                Ok(false) | Err(Access::Busy) => queue().push_back(entry),
                Err(Access::Failed | Access::Full) => {
                    return Err("HTTP upstream shared region unavailable".into());
                }
            }
        }
        Ok(())
    }
}

#[derive(Debug)]
pub(super) struct Region {
    pub(super) worker: Arc<SharedWorker>,
    binding: Arc<Binding>,
}

#[derive(Debug)]
struct Deferred {
    binding: Arc<Binding>,
    states: Arc<Mutex<LocalState>>,
    policy: Arc<ProxyHealthConfig>,
}

impl Deferred {
    // A short batch preserves completion order without monopolizing the
    // interprocess lock. Retry any remainder on the next worker tick.
    fn flush(&self, worker: &Arc<SharedWorker>) -> Result<bool, Access> {
        let region = Region {
            worker: worker.clone(),
            binding: self.binding.clone(),
        };
        let mut local = self.states.lock().unwrap_or_else(|p| p.into_inner());
        let LocalState {
            nodes,
            pending,
            queued,
        } = &mut *local;
        match pending.len() {
            0 => {} // A selection or a probe already drained the queue.
            1 => {
                region.report(&self.policy, nodes, pending[0])?;
                pending.pop_front();
            }
            _ => region.transact(nodes, |states, publish| {
                *publish = self.policy.apply_batch(states, pending);
            })?,
        }
        *queued = !pending.is_empty();
        Ok(!*queued)
    }
}

#[derive(Debug)]
pub(in crate::reverse_proxy) enum Access {
    Busy,
    Failed,
    Full,
}

// Interrupted registration, recovery and scheduling use the same publication
// protocol. A panic can leave a dirty update even without native owner death.
fn begin_pool_update(guard: &mut RegionGuard<'_>) -> Result<(), Access> {
    if guard.begin_update() || guard.owner_died() {
        if !guard.with_bytes(pool::recover) {
            guard.quarantine();
            return Err(Access::Failed);
        }
        guard.make_consistent().map_err(|_| Access::Failed)?;
    }
    Ok(())
}

// Retry only before acquiring the lock. Never replay an update or a repair.
fn try_pool_lock<T>(mut acquire: impl FnMut() -> std::io::Result<Option<T>>) -> Result<T, Access> {
    for attempt in 0..8 {
        // Give a short critical section time to finish without repeatedly
        // probing the same cache line. Bound Linux backoff to 2, 4, 8 hints,
        // one yield for a preempted owner, then 8 hints per remaining retry.
        // No delay on the first probe. Never wait while holding the pool lock.
        if cfg!(target_os = "linux") && attempt == 4 {
            std::thread::yield_now();
        } else if attempt != 0 {
            let spins = if cfg!(target_os = "linux") {
                1 << attempt.min(3)
            } else {
                1
            };
            for _ in 0..spins {
                std::hint::spin_loop();
            }
        }
        if let Some(guard) = acquire().map_err(|_| Access::Failed)? {
            return Ok(guard);
        }
    }
    Err(Access::Busy)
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
            binding: Arc::new(binding.clone()),
        })
    }

    pub(super) fn defer(&self, states: &Arc<Mutex<LocalState>>, policy: &Arc<ProxyHealthConfig>) {
        self.worker
            .deferred
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .push_back(Deferred {
                binding: self.binding.clone(),
                states: states.clone(),
                policy: policy.clone(),
            });
    }

    pub(super) fn transact<R>(
        &self,
        states: &mut [State],
        update: impl FnOnce(&mut [State], &mut bool) -> R,
    ) -> Result<R, Access> {
        self.with_region(|bytes, published| self.commit(bytes, published, states, update))
    }

    pub(super) fn report(
        &self,
        policy: &ProxyHealthConfig,
        states: &mut [State],
        report: Report,
    ) -> Result<(), Access> {
        self.with_region(|bytes, published| {
            // A success on an already healthy node usually changes nothing.
            // Read the published state under the same lock as a full update:
            // a failure recorded by another worker must still be cleared.
            if let Outcome::Request { release, .. } = report.outcome {
                let offset = self.binding.nodes[report.index] + published;
                let node = decode(&bytes[offset..][..NODE_BYTES]);
                if report.load_only(&node) {
                    if release {
                        let load = &self.binding.loads[report.index];
                        load.set(bytes, load.active(bytes) - 1);
                    }
                    return;
                }
            }
            self.commit(bytes, published, states, |nodes, publish| {
                *publish = true;
                policy.apply(nodes, report);
            });
        })
    }

    fn with_region<R>(&self, op: impl FnOnce(&mut [u8], usize) -> R) -> Result<R, Access> {
        self.worker.with_pool(|bytes| {
            let published = bytes[self.binding.selector] as usize * NODE_BYTES;
            op(bytes, published)
        })
    }

    // Never overwrite the published copy. If a worker dies halfway through
    // an update, the selected copy remains complete.
    fn commit<R>(
        &self,
        bytes: &mut [u8],
        published: usize,
        states: &mut [State],
        update: impl FnOnce(&mut [State], &mut bool) -> R,
    ) -> R {
        let next = NODE_BYTES - published;
        for (node, &offset) in states.iter_mut().zip(&self.binding.nodes) {
            *node = decode(&bytes[offset + published..][..NODE_BYTES]);
        }
        for (node, load) in states.iter_mut().zip(&self.binding.loads) {
            node.active = load.active(bytes);
        }
        let mut publish = false;
        let result = update(states, &mut publish);
        for (node, load) in states.iter().zip(&self.binding.loads) {
            load.set(bytes, node.active);
        }
        // Active counts live in the charge rows, independently of the
        // health and scheduling snapshot. Never publish a partial copy.
        if !publish {
            return result;
        }
        for (node, &offset) in states.iter().zip(&self.binding.nodes) {
            encode(node, &mut bytes[offset + next..][..NODE_BYTES]);
        }
        fence(Ordering::Release);
        bytes[self.binding.selector] ^= 1;
        result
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
        active: 0,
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
    #[cfg(all(any(target_os = "linux", windows), target_has_atomic = "64"))]
    use super::super::Group;
    use super::*;
    use crate::HttpConfig;

    #[test]
    fn pool_lock_retries_only_busy_attempts_and_stops_at_eight() {
        for ready in [1, 8, 9] {
            let mut attempts = 0;
            let result = try_pool_lock(|| {
                attempts += 1;
                Ok((attempts == ready).then_some(()))
            });
            assert_eq!(attempts, ready.min(8));
            if ready == 9 {
                assert!(matches!(result, Err(Access::Busy)));
            } else {
                result.unwrap();
            }
        }

        let mut attempts = 0;
        let result = try_pool_lock(|| {
            attempts += 1;
            if attempts == 1 {
                Ok(None::<()>)
            } else {
                Err(std::io::ErrorKind::BrokenPipe.into())
            }
        });
        assert!(matches!(result, Err(Access::Failed)));
        assert_eq!(attempts, 2);
    }

    #[test]
    fn listener_routes_and_same_name_sites_have_distinct_pool_and_health_keys() {
        let listener = r#"
            [[listeners]]
            address = "127.0.0.1:8000"
            [[listeners.routes]]
            proxy_pass = "127.0.0.1:8080"
            proxy_health = {path = "/health"}
            [[listeners.sites]]
            server_names = ["edge.test"]
            [[listeners.sites.routes]]
            proxy_pass = "127.0.0.1:8080"
            proxy_health = {path = "/health"}
            [listeners.sites.upstreams.api]
            backends = [{address = "127.0.0.1:8080"}]
            health = {path = "/health"}
            [[listeners.sites.routes]]
            path = "/api"
            proxy_upstream = "api"
        "#;
        let text = format!("{listener}{}", listener.replace(":8000", ":8001"));
        let mut config = HttpConfig::parse(Some(&text.parse().unwrap())).unwrap();
        let keys = |config: &HttpConfig| {
            let regions = requested(config);
            assert_eq!(regions.len(), 6);
            let mut pools = std::collections::HashSet::new();
            for table in config.proxy_tables().skip(1) {
                let proxy = crate::ReverseProxyHandler::from_route(
                    &table.routes[0],
                    table.scope(),
                    &Default::default(),
                )
                .unwrap();
                assert!(pools.insert(proxy.group.nodes[0].key.clone()));
                assert!(regions.contains_key(&proxy.region.unwrap()));
            }
            assert_eq!(pools.len(), 4);
            (pools, regions)
        };
        let before = keys(&config);
        config.listeners.reverse();
        assert_eq!(keys(&config), before);
    }

    #[test]
    fn site_identity_separates_shared_named_and_inline_groups_across_reordering() {
        let site = r#"
            [[sites]]
            server_names = ["first.test"]
            [sites.upstreams.api]
            backends = [{address="localhost:8001"}, {address="localhost:8002"}]
            [[sites.routes]]
            proxy_upstream = "api"
            [[sites.routes]]
            path = "/inline"
            proxy_pass = "localhost:8001"
            proxy_health = { path = "/health" }
        "#;
        let text = format!(
            "listen = ['127.0.0.1:8080']\n{site}{}",
            site.replace("first", "second")
        );
        let mut config = HttpConfig::parse(Some(&text.parse().unwrap())).unwrap();
        let groups = requested(&config);
        assert_eq!(groups.len(), 4);
        assert_eq!(groups.values().map(|g| g.nodes).sum::<usize>(), 6);
        config.sites.reverse();
        assert_eq!(requested(&config), groups);
    }

    #[test]
    fn equivalent_primary_site_names_reuse_both_upstream_keys_on_reload() {
        let value = toml::from_str(
            r#"
            listen = ["127.0.0.1:8080"]
            [[sites]]
            server_names = ["api.test"]
            [sites.upstreams.api]
            backends = [{address="localhost:8001"}, {address="localhost:8002"}]
            [[sites.routes]]
            proxy_upstream = "api"
            [[sites.routes]]
            path = "/inline"
            proxy_pass = "localhost:8001"
            proxy_health = {path = "/health"}
            "#,
        )
        .unwrap();
        let mut config = HttpConfig::parse(Some(&value)).unwrap();
        let mut groups = |name: &str| {
            config.sites[0].server_names[0] = name.to_owned();
            config.validate().unwrap();
            let keys = requested(&config);
            assert_eq!(keys.len(), 2);
            keys
        };
        for (name, equivalent) in [
            ("api.test", "API.test."),
            ("api.test:443", "API.test.:0443"),
            ("[::1]:80", "[0:0::1]:080"),
        ] {
            assert_eq!(groups(name), groups(equivalent), "{name}");
        }
        assert_ne!(groups("api.test"), groups("api.test:443"));
        assert_ne!(groups("[::1]:80"), groups("[::1:80]"));
        assert_ne!(groups("*"), groups("api.test"));
    }

    #[test]
    fn reload_identity_tracks_effective_balance_for_named_and_inline_groups() {
        let keys = |policy: &str| {
            let group: crate::UpstreamConfig = toml::from_str(&format!(
                "backends=[{{address='localhost:8001'}},{{address='localhost:8002'}}]\n{policy}"
            ))
            .unwrap();
            let route = crate::RouteConfig {
                proxy_balance: Some(group.balance),
                proxy_hash_key: group.hash_key.clone(),
                proxy_sticky_cookie: group.sticky_cookie.clone(),
                proxy_backends: Some(group.backends.clone()),
                ..Default::default()
            };
            [
                named("api", &group, crate::ProxyHttpVersion::V1),
                inline(&route, None),
            ]
        };
        let hash = |key: &str| keys(&format!("balance='consistent_hash'\nhash_key='{key}'"));
        let sticky = |name: &str| keys(&format!("balance='sticky'\nsticky_cookie='{name}'"));
        assert_eq!(keys("balance='consistent_hash'"), hash("uri"));
        assert_eq!(keys("balance='sticky'"), sticky("MAIA_ROUTE"));
        assert_eq!(hash("header:X-Tenant"), hash("header:x-tenant"));
        for (before, after) in [
            (keys(""), keys("balance='least_conn'")),
            (keys("balance='ip_hash'"), hash("uri")),
            (hash("uri"), hash("path")),
            (hash("header:x"), hash("header:y")),
            (hash("cookie:Session"), hash("cookie:session")),
            (sticky("ROUTE"), sticky("route")),
        ] {
            assert_ne!(before[0], after[0], "named group");
            assert_ne!(before[1], after[1], "inline group");
        }
    }

    #[test]
    fn reload_identity_tracks_the_effective_inline_http_version() {
        use crate::ProxyHttpVersion::{V1, V2, V3};
        let mut route = crate::RouteConfig {
            proxy_pass: Some("https://localhost".into()),
            proxy_health: Some(Default::default()),
            websocket: true,
            ..Default::default()
        };
        let original = inline(&route, None);
        route.send_proxy_protocol = Some(crate::SendProxyProtocol::Auto);
        assert_ne!(inline(&route, None), original);
        route.send_proxy_protocol = Some(crate::SendProxyProtocol::Off);
        route.proxy_http_version = Some(V1);
        route.websocket_upstream_version = Some(V3);
        assert_eq!(inline(&route, None), original);
        route.proxy_http_version = Some(V2);
        let second = inline(&route, None);
        assert_ne!(second, original);
        route.proxy_http_version = Some(V3);
        assert_ne!(inline(&route, None), second);
    }

    #[test]
    fn reload_identity_uses_the_highest_ordinary_version_per_resolved_group() {
        use crate::ProxyHttpVersion::{V1, V2, V3};
        let value = toml::from_str(
            r#"
            listen = ["127.0.0.1:8080"]
            [upstreams.api]
            backends = [{address="https://localhost:8001"}]
            health = {path="/health"}
            [[routes]]
            proxy_upstream = "api"
            [[routes]]
            path = "/second"
            proxy_upstream = "api"
            proxy_http_version = "v2"
            [[sites]]
            server_names = ["fallback.test"]
            [[sites.routes]]
            proxy_upstream = "api"
            [[sites]]
            server_names = ["override.test"]
            [sites.upstreams.api]
            backends = [{address="https://localhost:8001"}]
            health = {path="/health"}
            [[sites.routes]]
            proxy_upstream = "api"
            proxy_http_version = "v3"
        "#,
        )
        .unwrap();
        let mut config = HttpConfig::parse(Some(&value)).unwrap();
        let original = requested(&config);
        assert_eq!(original.len(), 2);
        config.routes[0].proxy_http_version = Some(V1);
        config.routes.reverse();
        config.sites.reverse();
        assert_eq!(requested(&config), original);
        // The fallback reference participates in the global group. A
        // same-named local override has its own independently versioned key.
        config.sites[1].routes[0].proxy_http_version = Some(V3);
        let promoted = requested(&config);
        assert_eq!(promoted.len(), 2);
        assert_eq!(
            promoted
                .keys()
                .filter(|k| original.contains_key(*k))
                .count(),
            1
        );
        config.routes[0].proxy_http_version = None;
        assert_eq!(requested(&config), promoted);
        config.sites[1].routes[0].proxy_http_version = Some(V2);
        assert_eq!(requested(&config), original);
        config.sites[0].routes[0].proxy_http_version = None;
        assert_ne!(requested(&config), original);
    }

    #[test]
    fn least_conn_capacity_includes_totals_and_worker_charges_only_for_multi_node_groups() {
        for (nodes, rows) in [(1, 0), (2, 1), (23, 1), (24, 2), (64, 3)] {
            let backends = (0..nodes)
                .map(|i| format!("{{address='localhost:{}'}}", 8000 + i))
                .collect::<Vec<_>>()
                .join(",");
            let value = toml::from_str(&format!(
                r#"
                listen = ["127.0.0.1:8080"]
                [[routes]]
                proxy_balance = "least_conn"
                proxy_backends = [{backends}]
                proxy_health = {{fall=2}}
            "#
            ))
            .unwrap();
            let mut config = HttpConfig::parse(Some(&value)).unwrap();
            let bytes = (2 + 1 + nodes + 3 * rows) * BLOCK;
            assert!(regions(&config, bytes, 2).is_ok());
            assert!(regions(&config, bytes - 1, 2).is_err(), "{nodes} nodes");
            let key = inline(&config.routes[0], None);
            config.routes[0].proxy_balance = None;
            assert_ne!(inline(&config.routes[0], None), key);
        }
    }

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
        assert_eq!(
            groups[&named("api", &config.upstreams["api"], crate::ProxyHttpVersion::V1)].nodes,
            2
        );
        assert_eq!(groups[&inline(&config.routes[3], None)].nodes, 1);
        assert_eq!(groups[&inline(&config.routes[4], None)].nodes, 2);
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
            send_proxy_protocol: Default::default(),
            balance: Default::default(),
            hash_key: None,
            sticky_cookie: None,
            max_in_flight: crate::config::default_group_limit(),
            backends: vec![
                crate::ProxyBackend::new("localhost:8081"),
                crate::ProxyBackend::new("localhost:8082"),
            ],
            health: None,
            tls: None,
        };
        let key = named("api", &group, crate::ProxyHttpVersion::V1);
        group.send_proxy_protocol = crate::SendProxyProtocol::V1;
        assert_ne!(named("api", &group, crate::ProxyHttpVersion::V1), key);
        group.send_proxy_protocol = crate::SendProxyProtocol::Off;
        assert_ne!(named("other", &group, crate::ProxyHttpVersion::V1), key);
        group.backends.reverse();
        assert_ne!(named("api", &group, crate::ProxyHttpVersion::V1), key);
        group.backends.reverse();
        group.backends[0].weight += 1;
        assert_ne!(named("api", &group, crate::ProxyHttpVersion::V1), key);
        group.backends[0].weight -= 1;
        group.health = Some(crate::ProxyHealthConfig::default());
        assert_ne!(named("api", &group, crate::ProxyHttpVersion::V1), key);
        group.health = None;
        group.tls = Some(crate::ProxyTlsConfig::default());
        assert_ne!(named("api", &group, crate::ProxyHttpVersion::V1), key);
    }

    #[cfg(all(any(target_os = "linux", windows), target_has_atomic = "64"))]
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

    #[cfg(all(any(target_os = "linux", windows), target_has_atomic = "64"))]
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
        let proxy = crate::ReverseProxyHandler::from_named(
            "api",
            &config.upstreams["api"],
            None,
            config.referenced_upstreams()["api"].1,
            &aeg_maia::net::tls::TlsContextManager::default(),
        )
        .unwrap();
        proxy.group.bind(&worker, &proxy.region.unwrap()).unwrap();
        proxy.group
    }

    #[cfg(all(any(target_os = "linux", windows), target_has_atomic = "64"))]
    #[test]
    fn selection_commits_deferred_results_in_order_without_duplicate_queue_entries() {
        let (memory, config) = setup(
            "balance='least_conn'\nbackends=[{address='localhost:8081'}, {address='localhost:8082'}]\nhealth={fall=2}",
        );
        let a = make_group(&memory, &config, 0);
        let b = make_group(&memory, &config, 1);
        let worker = &a.shared.get().unwrap().worker;
        let now = Instant::now();
        for _ in 0..5 {
            let first = a.select(2, now).unwrap();
            let last = a.select(2, now).unwrap();
            let lock = memory.try_region(POOL).unwrap().unwrap();
            first.report(false, now);
            last.report(true, now);
            assert!(matches!(a.try_select(0, now), Err(Access::Busy)));
            drop(lock);
            // Both charges are visible until a acquires the shared lock.
            assert_eq!(b.with_states(|s| s[0].active).unwrap(), 2);
            let pick = a.select(2, now).unwrap();
            assert_eq!(
                b.with_states(|s| (s[0].active, s[0].failures)).unwrap(),
                (1, 0)
            );
            drop(pick);
            assert_eq!(worker.deferred.lock().unwrap().len(), 1);
        }
        // A stale notification is consumed even if the pool is now busy.
        let lock = memory.try_region(POOL).unwrap().unwrap();
        worker.flush().unwrap();
        assert!(worker.is_drained(now));
        drop(lock);
        assert_eq!(b.with_states(|s| s[0].active).unwrap(), 0);
    }

    #[cfg(all(any(target_os = "linux", windows), target_has_atomic = "64"))]
    #[test]
    fn bounded_inline_refunds_do_not_allow_selection_to_pass_a_queued_failure() {
        let (memory, config) = setup(
            "balance='least_conn'\nbackends=[{address='localhost:8081'}, {address='localhost:8082'}]",
        );
        let a = make_group(&memory, &config, 0);
        let b = make_group(&memory, &config, 1);
        let now = Instant::now();
        let picks: Vec<_> = (0..16).map(|_| a.select(2, now).unwrap()).collect();
        let failed = a.select(2, now).unwrap();
        let lock = memory.try_region(POOL).unwrap().unwrap();
        drop(picks);
        failed.report(false, now);
        drop(lock);
        assert!(matches!(a.try_select(0, now), Err(Access::Busy)));
        assert_eq!(b.with_states(|s| s[0].active).unwrap(), 1);
        assert!(a.select(2, now).is_none());
        assert!(b.select(2, now).is_none());
        assert_eq!(b.with_states(|s| s[0].active).unwrap(), 0);
    }

    #[cfg(all(any(target_os = "linux", windows), target_has_atomic = "64"))]
    #[test]
    fn healthy_affinity_read_and_success_do_not_republish_or_queue() {
        use super::super::Preference;
        let (memory, config) = setup(
            "balance='ip_hash'\nbackends=[{address='localhost:8081'}, {address='localhost:8082'}]",
        );
        let a = make_group(&memory, &config, 0);
        let b = make_group(&memory, &config, 1);
        let region = a.shared.get().unwrap();
        let published = || {
            memory
                .try_region(POOL)
                .unwrap()
                .unwrap()
                .with_bytes(|bytes| bytes[region.binding.selector])
        };
        let pref = Preference::Ranked(Box::new([0, 1]));
        let now = Instant::now();
        let before = published();
        let pick = a.select_for(0, now, &pref, None).unwrap().unwrap();
        assert_eq!(published(), before);
        b.select(2, now).unwrap().report(false, now);
        let lock = memory.try_region(POOL).unwrap().unwrap();
        pick.report(true, now);
        assert!(region.worker.is_drained(now));
        drop(lock);
        assert_eq!(a.select_for(0, now, &pref, None).unwrap().unwrap().index, 1);
        // Check the exact millisecond boundary on the clock that marked
        // the failure. Other workers can round a tick differently.
        let due = now + b.policy.interval();
        b.select(2, due).unwrap().report(true, due);
        assert!(a.select(2, due).is_some());
    }

    #[cfg(all(any(target_os = "linux", windows), target_has_atomic = "64"))]
    #[test]
    fn deferred_load_only_batches_leave_health_snapshot_in_place() {
        let (memory, config) = setup(
            "balance='least_conn'\nbackends=[{address='localhost:8081'}, {address='localhost:8082'}]",
        );
        let a = make_group(&memory, &config, 0);
        let b = make_group(&memory, &config, 1);
        let region = a.shared.get().unwrap();
        let published = || {
            memory
                .try_region(POOL)
                .unwrap()
                .unwrap()
                .with_bytes(|bytes| bytes[region.binding.selector])
        };
        let now = Instant::now();
        let before = published();
        let first = a.select(2, now).unwrap();
        let second = a.select(2, now).unwrap();
        let lock = memory.try_region(POOL).unwrap().unwrap();
        first.report(true, now);
        drop(lock);
        let third = a.select(2, now).unwrap();
        assert_eq!(b.with_states(|s| s[0].active).unwrap(), 2);
        assert_eq!(published(), before, "inline refund");
        let lock = memory.try_region(POOL).unwrap().unwrap();
        drop(second);
        third.report(true, now);
        drop(lock);
        region.worker.flush().unwrap();
        assert_eq!(b.with_states(|s| s[0].active).unwrap(), 0);
        assert_eq!(published(), before, "worker flush");
    }

    #[cfg(all(any(target_os = "linux", windows), target_has_atomic = "64"))]
    #[test]
    fn successful_upgrade_holds_global_load_until_deferred_drop_is_committed() {
        let (memory, config) = setup(
            "balance='least_conn'\nbackends=[{address='localhost:8081'}, {address='localhost:8082'}]",
        );
        let a = make_group(&memory, &config, 0);
        let b = make_group(&memory, &config, 1);
        let now = Instant::now();
        let mut session = a.select(2, now).unwrap();
        let active = || b.with_states(|s| s[0].active).unwrap();
        let lock = memory.try_region(POOL).unwrap().unwrap();
        session.record(true, now);
        assert!(a.shared.get().unwrap().worker.is_drained(now));
        drop(lock);
        assert_eq!(active(), 1);
        let lock = memory.try_region(POOL).unwrap().unwrap();
        drop(session);
        drop(lock);
        assert_eq!(active(), 1);
        let other = a.select(1, now).unwrap();
        assert_eq!(active(), 0);
        a.shared.get().unwrap().worker.flush().unwrap();
        assert_eq!(active(), 0);
        drop(other);
        assert_eq!(b.with_states(|s| s[1].active).unwrap(), 0);
    }

    #[cfg(all(any(target_os = "linux", windows), target_has_atomic = "64"))]
    #[test]
    fn a_deferred_probe_is_published_even_when_the_next_claim_waits() {
        use super::super::Claim;
        let (memory, config) =
            setup("backends = [{address='localhost:8081'}]\nhealth = {path='/ready'}");
        let a = make_group(&memory, &config, 0);
        let b = make_group(&memory, &config, 1);
        let now = Instant::now();
        let Claim::Acquired(probe) = a.claim(0, now).unwrap() else {
            panic!("initial probe unavailable");
        };
        let lock = memory.try_region(POOL).unwrap().unwrap();
        a.finish_probe(0, probe, Some(false), now);
        drop(lock);
        assert!(matches!(a.claim(0, now), Ok(Claim::Later(_))));
        assert!(b.select(0, now).is_none());
        assert_eq!(
            b.with_states(|s| s[0].probe_at).unwrap(),
            a.ticks(now) + a.policy.interval_ms
        );
    }

    #[cfg(all(any(target_os = "linux", windows), target_has_atomic = "64"))]
    #[test]
    fn least_conn_deferred_release_survives_the_last_handler() {
        let (memory, config) = setup(
            "balance='least_conn'\nbackends=[{address='localhost:8081'}, {address='localhost:8082'}]",
        );
        let a = make_group(&memory, &config, 0);
        let b = make_group(&memory, &config, 1);
        let worker = a.shared.get().unwrap().worker.clone();
        let pick = a.select(0, Instant::now()).unwrap();
        let index = pick.index;
        let guard = memory.try_region(POOL).unwrap().unwrap();
        drop(pick);
        drop(a);
        drop(guard);
        worker.flush().unwrap();
        assert_eq!(b.with_states(|s| s[index].active).unwrap(), 0);
    }

    #[cfg(all(any(target_os = "linux", windows), target_has_atomic = "64"))]
    #[test]
    fn cannot_transfer_live_local_reservations_to_shared_memory() {
        for balance in ["least_conn", "round_robin"] {
            let (memory, config) = setup(&format!(
                "balance='{balance}'\nbackends=[{{address='localhost:8081'}}, {{address='localhost:8082'}}]",
            ));
            let bound = make_group(&memory, &config, 0);
            let worker = &bound.shared.get().unwrap().worker;
            let proxy = crate::ReverseProxyHandler::from_named(
                "api",
                &config.upstreams["api"],
                None,
                config.referenced_upstreams()["api"].1,
                &aeg_maia::net::tls::TlsContextManager::default(),
            )
            .unwrap();
            let key = proxy.region.unwrap();
            let pick = proxy.group.select(0, Instant::now()).unwrap();
            let result = proxy.group.bind(worker, &key);
            drop(pick);
            assert!(result.is_err(), "{balance}");
            proxy.group.bind(worker, &key).unwrap();
            assert_eq!(bound.with_states(|s| s[0].active).unwrap(), 0);
        }
    }

    #[cfg(all(any(target_os = "linux", windows), target_has_atomic = "64"))]
    #[test]
    fn least_conn_cancellation_on_healthy_node_needs_no_health_snapshot() {
        let (memory, config) = setup(
            "balance='least_conn'\nbackends=[{address='localhost:8081'}, {address='localhost:8082'}]",
        );
        let group = make_group(&memory, &config, 0);
        let selector = group.shared.get().unwrap().binding.selector;
        let current = || {
            memory
                .try_region(POOL)
                .unwrap()
                .unwrap()
                .with_bytes(|b| b[selector])
        };
        let pick = group.select(0, Instant::now()).unwrap();
        let old = current();
        drop(pick);
        assert_eq!(current(), old);
        assert_eq!(group.with_states(|s| s[0].active).unwrap(), 0);
    }

    #[cfg(all(any(target_os = "linux", windows), target_has_atomic = "64"))]
    #[test]
    fn least_conn_concurrent_reservations_are_globally_weighted() {
        let (memory, config) = setup(
            "balance='least_conn'\nbackends=[{address='localhost:8081',weight=2}, {address='localhost:8082'}]",
        );
        let groups: Vec<_> = (0..4)
            .map(|slot| make_group(&memory, &config, slot))
            .collect();
        let start = std::sync::Barrier::new(groups.len());
        let picks = std::thread::scope(|scope| {
            let handles: Vec<_> = groups
                .iter()
                .map(|group| {
                    let start = &start;
                    scope.spawn(move || {
                        start.wait();
                        let mut held = Vec::new();
                        while held.len() < 50 {
                            match group.try_select(0, Instant::now()) {
                                Ok(Some(pick)) => held.push(pick),
                                Err(Access::Busy) => std::thread::yield_now(),
                                _ => panic!("healthy node unavailable"),
                            }
                        }
                        held
                    })
                })
                .collect();
            handles
                .into_iter()
                .flat_map(|h| h.join().unwrap())
                .collect::<Vec<_>>()
        });
        // With isolated 2:1 schedulers every worker would pick 33 + 17.
        let count = picks.iter().filter(|pick| pick.index == 0).count();
        assert_eq!(count, 133);
        let active = || {
            groups[0]
                .with_states(|states| [states[0].active, states[1].active])
                .unwrap()
        };
        assert_eq!(active(), [133, 67]);
        drop(picks);
        assert_eq!(active(), [0, 0]);
    }

    #[cfg(all(any(target_os = "linux", windows), target_has_atomic = "64"))]
    #[test]
    fn least_conn_retains_failed_bodies_and_refunds_deferred_stale_completions() {
        let (memory, config) = setup(
            "balance='least_conn'\nbackends=[{address='localhost:8081'}, {address='localhost:8082'}]\nhealth={fall=2}",
        );
        let a = make_group(&memory, &config, 0);
        let b = make_group(&memory, &config, 1);
        let now = Instant::now();
        let mut first = a.select(0, now).unwrap();
        first.record(false, now);
        for _ in 0..3 {
            assert_eq!(b.select(0, now).unwrap().index, 1);
        }
        let next = a.select(1 << 1, now).unwrap();
        next.report(false, now);
        let guard = memory.try_region(POOL).unwrap().unwrap();
        drop(first);
        assert!(matches!(a.try_select(0, now), Err(Access::Busy)));
        drop(guard);
        a.shared.get().unwrap().worker.flush().unwrap();
        let due = now + a.policy.interval();
        b.select(1 << 1, due).unwrap().report(true, due);
        let picks = std::array::from_fn::<_, 4, _>(|_| b.select(0, due).unwrap().index);
        assert_eq!(picks, [0, 1, 0, 1]);
    }

    #[cfg(all(target_os = "linux", target_has_atomic = "64"))]
    #[test]
    #[ignore = "shared-region contention measurement, run in release mode on an idle Linux host"]
    fn upstream_contention_benchmark() {
        // One thread per independently attached worker. Exercise the real
        // shared region without socket I/O, process startup or the HTTP 1 ms
        // retry timer. A sample covers selection through committed success.
        const REQUESTS: usize = 50_000;
        for nodes in [2, 16] {
            let backends = (0..nodes)
                .map(|i| format!("{{address='127.0.0.1:{}'}}", 8000 + i))
                .collect::<Vec<_>>()
                .join(",");
            for workers in [1, 4] {
                let (memory, config) = setup(&format!("backends = [{backends}]"));
                let start = Arc::new(std::sync::Barrier::new(workers));
                let threads: Vec<_> = (0..workers)
                    .map(|slot| {
                        let group = make_group(&memory, &config, slot);
                        let start = start.clone();
                        std::thread::spawn(move || {
                            let worker = &group.shared.get().unwrap().worker;
                            let mut samples = Vec::with_capacity(REQUESTS);
                            let mut busy = 0;
                            let mut deferred = 0;
                            start.wait();
                            let begin = Instant::now();
                            for _ in 0..REQUESTS {
                                let now = Instant::now();
                                let slot = group.acquire().unwrap();
                                loop {
                                    match group.try_select(0, now) {
                                        Ok(Some(pick)) => {
                                            pick.report(true, Instant::now());
                                            break;
                                        }
                                        Err(Access::Busy) => {
                                            busy += 1;
                                            std::thread::yield_now();
                                        }
                                        _ => panic!("healthy group became unavailable"),
                                    }
                                }
                                drop(slot);
                                if !worker.deferred.lock().unwrap().is_empty() {
                                    deferred += 1;
                                    loop {
                                        worker.flush().unwrap();
                                        if worker.deferred.lock().unwrap().is_empty() {
                                            break;
                                        }
                                        std::thread::yield_now();
                                    }
                                }
                                samples.push(now.elapsed().as_nanos() as u64);
                            }
                            (samples, busy, deferred, begin.elapsed())
                        })
                    })
                    .collect();
                let mut times = Vec::with_capacity(REQUESTS * workers);
                let mut busy = 0;
                let mut deferred = 0;
                let mut elapsed = Duration::ZERO;
                for thread in threads {
                    let (samples, retries, queued, wall) = thread.join().unwrap();
                    times.extend(samples);
                    busy += retries;
                    deferred += queued;
                    elapsed = elapsed.max(wall);
                }
                times.sort_unstable();
                let count = times.len();
                println!(
                    "workers={workers} nodes={nodes} requests={count} select_busy={:.2}% deferred={:.2}% p50_ns={} p99_ns={} exchanges_per_sec={:.0}",
                    busy as f64 * 100.0 / (count + busy) as f64,
                    deferred as f64 * 100.0 / count as f64,
                    times[count / 2],
                    times[count * 99 / 100],
                    count as f64 / elapsed.as_secs_f64()
                );
            }
        }
    }

    #[cfg(all(any(target_os = "linux", windows), target_has_atomic = "64"))]
    #[test]
    fn a_probe_finishing_after_protocol_reload_only_updates_the_old_schedule() {
        let (memory, mut config) =
            setup("backends = [{address='localhost:8081'}]\nhealth = {path='/ready'}");
        let old = make_group(&memory, &config, 0);
        let now = Instant::now();
        let super::super::Claim::Acquired(lease) = old.claim(0, now).unwrap() else {
            panic!("expected an initial probe");
        };

        config.routes.push(crate::RouteConfig {
            path: "/h2".into(),
            proxy_http_version: Some(crate::ProxyHttpVersion::V2),
            ..config.routes[0].clone()
        });
        let new = make_group(&memory, &config, 1);
        // Binding the default-version route first must still find the new
        // region computed for the entire group.
        let mut worker = crate::ExchangeContext::new(
            aeg_maia::net::Connector::new(),
            aeg_maia::timer::TimerService::new(),
            &config,
        );
        worker.shared = Some(new.shared.get().unwrap().worker.clone());
        let mut handlers = config.route_handlers();
        for route in &config.routes {
            handlers
                .build(route)
                .unwrap()
                .on_worker_start(&worker)
                .unwrap();
        }
        old.finish_probe(0, lease, Some(false), now);
        assert!(old.select(0, now).is_none());
        assert!(new.select(0, now).is_some());
    }

    #[cfg(all(any(target_os = "linux", windows), target_has_atomic = "64"))]
    #[test]
    fn successful_request_only_publishes_when_passive_state_changes() {
        let (memory, config) = setup("backends = [{address='localhost:8081'}]\nhealth = {fall=2}");
        let group = make_group(&memory, &config, 0);
        let selector = group.shared.get().unwrap().binding.selector;
        let current = || {
            memory
                .try_region(POOL)
                .unwrap()
                .unwrap()
                .with_bytes(|b| b[selector])
        };
        let now = Instant::now();
        let first = group.select(0, now).unwrap();
        let old = current();
        first.report(true, now);
        assert_eq!(current(), old, "a healthy success needs no new snapshot");
        let next = group.select(0, now).unwrap();
        let peer = make_group(&memory, &config, 1);
        peer.select(0, now).unwrap().report(false, now);
        let old = current();
        next.report(true, now);
        assert_ne!(current(), old, "an earlier failure must be cleared");
        group.select(0, now).unwrap().report(false, now);
        assert!(group.select(0, now).is_some());
    }

    #[cfg(all(any(target_os = "linux", windows), target_has_atomic = "64"))]
    #[test]
    fn proxy_concurrency_final_flush_is_bounded_even_if_the_lock_stays_busy() {
        let (memory, config) = setup("backends = [{address='localhost:8081'}]\nhealth = {fall=1}");
        let group = make_group(&memory, &config, 0);
        let worker = &group.shared.get().unwrap().worker;
        let now = Instant::now();
        let last = group.select(0, now).unwrap();
        let _guard = memory.try_region(POOL).unwrap().unwrap();
        last.report(false, now);
        assert!(!worker.is_drained(now));
        worker.flush().unwrap();
        assert!(!worker.is_drained(now + Duration::from_millis(99)));
        assert!(worker.is_drained(now + Duration::from_millis(100)));
    }

    #[cfg(all(any(target_os = "linux", windows), target_has_atomic = "64"))]
    #[test]
    fn passive_trial_lease_uses_the_response_budget_of_the_selected_route() {
        use super::super::Preference;
        for timeout in [1_000, 90_000] {
            let (memory, config) =
                setup("backends = [{address='localhost:8081'}]\nhealth = {fall=1}");
            let group = make_group(&memory, &config, 0);
            let peer = make_group(&memory, &config, 1);
            let now = Instant::now();
            group.select(0, now).unwrap().report(false, now);
            let due = now + group.policy.interval();
            let trial = group
                .select_for(0, due, &Preference::None, Some(timeout))
                .unwrap()
                .unwrap();
            // The worker's 15 s global budget would release the trial at 105.1 s.
            let until = due + Duration::from_millis(30_000 + timeout + 60_000 + 100);
            assert!(peer.select(0, until - Duration::from_millis(10)).is_none());
            assert!(peer.select(0, until + Duration::from_millis(10)).is_some());
            drop(trial);
        }
    }

    #[cfg(all(any(target_os = "linux", windows), target_has_atomic = "64"))]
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
        assert!(!worker.is_drained(now));
        worker.flush().unwrap();
        assert!(!worker.is_drained(now + Duration::from_millis(50)));
        drop(guard);
        second.report(true, now);
        worker.flush().unwrap();
        assert!(worker.is_drained(now + Duration::from_millis(60)));
        b.select(0, now).unwrap().report(false, now);
        a.select(0, now).unwrap().report(false, now);
        assert!(b.select(0, now).is_none());

        let due = now + std::time::Duration::from_secs(6);
        let trial = a.select(0, due).unwrap();
        assert!(
            b.select(0, due + std::time::Duration::from_secs(120))
                .is_none()
        );
        let later = due + std::time::Duration::from_millis(worker.trial_timeout_ms(None) + 10);
        let replacement = b.select(0, later).unwrap();
        trial.report(true, later);
        assert!(a.select(0, later).is_none());
        replacement.report(true, later);
        assert!(a.select(0, later).is_some());
    }

    #[cfg(all(any(target_os = "linux", windows), target_has_atomic = "64"))]
    #[test]
    fn invalid_upstream_selector_after_owner_death_is_quarantined() {
        let (memory, config) =
            setup("backends = [{address='localhost:8081'}, {address='localhost:8082'}]");
        let group = make_group(&memory, &config, 0);
        let region = group.shared.get().unwrap();
        let selector = region.binding.selector;
        let interrupted = memory.clone();
        std::thread::spawn(move || {
            let mut guard = interrupted.try_region(POOL).unwrap().unwrap();
            guard.with_bytes(|bytes| bytes[selector] = 2);
            std::mem::forget(guard);
        })
        .join()
        .unwrap();
        assert!(matches!(
            region.worker.with_pool(|_| ()),
            Err(Access::Failed)
        ));
        assert!(memory.try_region(POOL).is_err());
    }

    #[cfg(all(any(target_os = "linux", windows), target_has_atomic = "64"))]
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
