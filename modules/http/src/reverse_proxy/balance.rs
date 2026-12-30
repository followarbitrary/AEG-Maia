//! Health, capacity and backend selection for one upstream group.
//! The lock protects only counters. DNS, TLS and network I/O run outside it.
use super::capacity::{Limit, Permit};
use super::{Origin, ProxyTlsConfig};
use crate::ProxyBalance;
use affinity::{Affinity, Preference};
use serde::Deserialize;
use std::collections::VecDeque;
use std::sync::{Arc, Mutex, OnceLock};
pub(super) mod affinity;
pub(super) mod shared;
use shared::{Access, Region, SharedWorker};
use std::time::{Duration, Instant};

pub(super) const MAX_NODES: usize = u64::BITS as usize;

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProxyBackend {
    pub address: String,
    #[serde(default = "default_weight")]
    pub weight: u16,
    /// Simultaneous exchanges for this backend within one worker and group.
    #[serde(default = "default_backend_limit")]
    pub max_in_flight: usize,
    /// Replace the route's TLS policy for this node.
    pub tls: Option<ProxyTlsConfig>,
}

fn default_weight() -> u16 {
    1
}

fn default_backend_limit() -> usize {
    256
}

impl ProxyBackend {
    pub fn new(address: impl Into<String>) -> Self {
        Self {
            address: address.into(),
            weight: 1,
            max_in_flight: default_backend_limit(),
            tls: None,
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ProxyHealthConfig {
    /// When present, enable periodic GETs even when there are no clients.
    pub path: Option<String>,
    /// Probe interval or, without a path, cooldown before a trial request.
    pub interval_ms: u64,
    pub timeout_ms: u64,
    pub fall: u16,
    pub rise: u16,
}

impl Default for ProxyHealthConfig {
    fn default() -> Self {
        Self {
            path: None,
            interval_ms: 5000,
            timeout_ms: 2000,
            fall: 1,
            rise: 1,
        }
    }
}

impl ProxyHealthConfig {
    pub(super) fn validate(&self) -> Result<(), String> {
        if let Some(path) = &self.path {
            if path.len() > 4096 || crate::matcher::normalize_path(path).as_deref() != Some(path) {
                return Err(
                    "proxy_health.path requires a canonical HTTP path of at most 4096 bytes".into(),
                );
            }
        }
        if !(50..=86_400_000).contains(&self.interval_ms)
            || !(1..=300_000).contains(&self.timeout_ms)
        {
            return Err(
                "proxy_health requires interval_ms in 50..86400000 and timeout_ms in 1..300000"
                    .into(),
            );
        }
        if self.fall == 0 || self.rise == 0 {
            return Err("proxy_health fall and rise must be positive".into());
        }
        Ok(())
    }

    pub(super) fn interval(&self) -> Duration {
        Duration::from_millis(self.interval_ms)
    }
}

#[derive(Default)]
pub(super) struct Policy<'a> {
    pub(super) send_proxy_protocol: crate::SendProxyProtocol,
    pub(super) balance: ProxyBalance,
    pub(super) hash_key: Option<&'a str>,
    pub(super) sticky_cookie: Option<&'a str>,
}

#[derive(Debug, Default)]
struct State {
    credit: i64,
    active: u32,
    failures: u16,
    missed_probes: u16,
    successes: u16,
    down_since: u64,
    trial_until: u64,
    probe_at: u64,
    generation: u64,
}

#[derive(Debug)]
struct LocalState {
    // Scratch space when attached to shared memory, authoritative otherwise.
    nodes: Vec<State>,
    pending: VecDeque<Report>,
    // An inline drain may empty pending before the worker sees its entry.
    // Only the worker that consumes the queue entry clears this flag.
    queued: bool,
}

#[derive(Debug)]
pub(super) struct Group {
    pub(super) send_proxy_protocol: crate::SendProxyProtocol,
    pub(super) nodes: Vec<Arc<Origin>>,
    pub(super) backend_limits: Vec<Arc<Limit>>,
    pub(super) handshake_budget: Duration,
    pub(super) policy: Arc<ProxyHealthConfig>,
    pub(super) affinity: Affinity,
    least_conn: bool,
    states: Option<Arc<Mutex<LocalState>>>,
    shared: OnceLock<Region>,
    clock: (Instant, u64),
    limit: Arc<Limit>,
}

/// A single backend attempt. Old in-flight replies cannot resurrect a node
/// taken out of rotation by a newer health transition.
pub(super) struct Selection {
    pub(super) group: Arc<Group>,
    pub(super) index: usize,
    pub(super) eligible: u32,
    generation: u64,
    trial: bool,
    reported: bool,
    charged: bool,
    _backend_slot: Option<Permit>,
}

#[derive(Debug, Clone, Copy)]
enum Outcome {
    Request {
        generation: u64,
        ok: Option<bool>,
        release: bool,
    },
    Probe {
        lease: ProbeLease,
        ok: Option<bool>,
    },
}

#[derive(Debug, Clone, Copy)]
struct Report {
    index: usize,
    at: u64,
    outcome: Outcome,
}

impl Report {
    // A stale verdict still refunds its own load. A cancelled trial, or
    // a success after another worker's failure, must update health too.
    fn load_only(self, node: &State) -> bool {
        let Outcome::Request { generation, ok, .. } = self.outcome else {
            return false;
        };
        generation != node.generation
            || (node.trial_until == 0
                && (ok.is_none()
                    || (ok == Some(true) && node.down_since == 0 && node.failures == 0)))
    }
}

#[derive(Debug, Clone, Copy)]
pub(super) struct ProbeLease {
    until: u64,
    generation: u64,
}

pub(super) enum Claim {
    Acquired(ProbeLease),
    Later(Duration),
}

impl Group {
    pub(super) fn new(
        nodes: Vec<Origin>,
        health: Option<&ProxyHealthConfig>,
        max_in_flight: usize,
        policy: Policy<'_>,
    ) -> Arc<Self> {
        // Preserve the single proxy_pass behaviour unless health was requested.
        let states = (nodes.len() > 1 || health.is_some()).then(|| {
            Arc::new(Mutex::new(LocalState {
                nodes: nodes.iter().map(|_| State::default()).collect(),
                pending: VecDeque::new(),
                queued: false,
            }))
        });
        let handshake_budget = nodes
            .iter()
            .filter_map(|origin| origin.tls.as_ref().map(|tls| tls.timeout))
            .max()
            .unwrap_or_default();
        // Without scheduling or health checks the sole backend owns each
        // exchange for exactly as long as its group. One permit enforces both
        // limits, including while the response reader owns the socket.
        let (limit, backend_limits) = if states.is_none() {
            (max_in_flight.min(nodes[0].max_in_flight), Vec::new())
        } else {
            (
                max_in_flight,
                nodes
                    .iter()
                    .map(|node| Limit::new(node.max_in_flight))
                    .collect(),
            )
        };
        // The configured origin doubles as the unpoolable fallback for
        // requests without TCP metadata (e.g. HTTP/3). Build it only once.
        let fallback = super::ProtocolHeader::unbound(policy.send_proxy_protocol);
        let nodes: Vec<_> = nodes
            .into_iter()
            .map(|node| Arc::new(node).with_proxy(fallback.clone()))
            .collect();
        Arc::new(Self {
            send_proxy_protocol: policy.send_proxy_protocol,
            affinity: Affinity::new(
                policy.balance,
                policy.hash_key,
                policy.sticky_cookie,
                &nodes,
            ),
            least_conn: policy.balance == ProxyBalance::LeastConn && nodes.len() > 1,
            nodes,
            backend_limits,
            handshake_budget,
            policy: Arc::new(health.cloned().unwrap_or_default()),
            states,
            shared: OnceLock::new(),
            clock: crate::clock::origin(),
            limit: Limit::new(limit),
        })
    }

    pub(super) fn bind(&self, worker: &Arc<SharedWorker>, key: &shared::Key) -> Result<(), String> {
        let Some(states) = &self.states else {
            return Ok(());
        };
        // Serialize registration with selection. A local attempt must never
        // refund a shared reservation or finish another worker's trial.
        let _local = states.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(region) = self.shared.get() {
            return if Arc::ptr_eq(&region.worker, worker) {
                Ok(())
            } else {
                Err("upstream already registered with another worker".into())
            };
        }
        if self.backend_limits.iter().any(|limit| limit.used() != 0) {
            return Err("cannot register upstream with active local reservations".into());
        }
        self.shared
            .set(Region::new(worker, key, self.nodes.len())?)
            .map_err(|_| "upstream already registered".to_string())
    }

    fn ticks(&self, now: Instant) -> u64 {
        self.clock.1 + now.saturating_duration_since(self.clock.0).as_millis() as u64
    }

    #[cfg(all(test, any(target_os = "linux", windows), target_has_atomic = "64"))]
    fn with_states<R>(&self, read: impl FnOnce(&[State]) -> R) -> Result<R, Access> {
        self.update_states(|states, _| read(states))
    }

    fn update_states<R>(
        &self,
        update: impl FnOnce(&mut [State], &mut bool) -> R,
    ) -> Result<R, Access> {
        let mut states = self
            .states
            .as_ref()
            .expect("managed group")
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        match self.shared.get() {
            Some(region) => {
                let LocalState { nodes, pending, .. } = &mut *states;
                region.transact(nodes, |states, publish| {
                    // Resolve older verdicts before observing health or load.
                    // A partial batch is committed, but cannot admit a request.
                    if !pending.is_empty() {
                        *publish = self.policy.apply_batch(states, pending);
                        if !pending.is_empty() {
                            return Err(Access::Busy);
                        }
                    }
                    Ok(update(states, publish))
                })?
            }
            None if !states.pending.is_empty() => Err(Access::Busy),
            None => Ok(update(&mut states.nodes, &mut false)),
        }
    }

    #[cfg(test)]
    fn select(self: &Arc<Self>, tried: u64, now: Instant) -> Option<Selection> {
        self.try_select(tried, now).unwrap()
    }

    pub(super) fn acquire(&self) -> Option<Permit> {
        self.limit.acquire()
    }

    #[cfg(test)]
    pub(super) fn try_select(
        self: &Arc<Self>,
        tried: u64,
        now: Instant,
    ) -> Result<Option<Selection>, Access> {
        self.select_for(tried, now, &Preference::None, None)
    }

    /// Select and reserve together, so the next worker sees the new load.
    pub(super) fn select_for(
        self: &Arc<Self>,
        tried: u64,
        now: Instant,
        preference: &Preference,
        response_timeout_ms: Option<u64>,
    ) -> Result<Option<Selection>, Access> {
        if self.states.is_none() && tried != 0 {
            return Ok(None);
        }
        if self.states.is_none() {
            return Ok(Some(Selection {
                group: self.clone(),
                index: 0,
                eligible: 1,
                generation: 0,
                trial: false,
                reported: false,
                charged: false,
                _backend_slot: None,
            }));
        }
        let now = self.ticks(now);
        self.update_states(|states, publish| {
            let mut eligible = 0u64;
            let mut full = false;
            for (index, state) in states.iter().enumerate() {
                if tried & (1u64 << index) != 0 || now < state.trial_until {
                    continue;
                }
                if state.down_since != 0
                    && (self.policy.path.is_some()
                        || now.saturating_sub(state.down_since) < self.policy.interval_ms)
                {
                    continue;
                }
                if self.backend_limits[index].full() {
                    full = true;
                    continue;
                }
                eligible |= 1u64 << index;
            }
            if eligible == 0 {
                return if full { Err(Access::Full) } else { Ok(None) };
            }
            let index = preference.pick(eligible).unwrap_or_else(|| {
                let candidates = if self.least_conn {
                    self.least_loaded(states, eligible)
                } else {
                    eligible
                };
                // A sole candidate consumes no round-robin credit.
                *publish |= !candidates.is_power_of_two();
                self.round_robin(states, candidates)
            });
            // All selections for a managed group pass through this local
            // lock. Between checking the limit and acquiring a slot only
            // releases can change the count.
            let backend_slot = self.backend_limits[index].acquire().ok_or(Access::Full)?;
            let state = &mut states[index];
            if self.least_conn {
                state.active += 1;
            }
            let trial = state.down_since != 0;
            if trial {
                *publish = true;
                // A killed worker must not own the only half-open attempt forever.
                // Reject a late completion after another worker takes over.
                state.generation = state.generation.wrapping_add(1);
                state.trial_until = self.shared.get().map_or(u64::MAX, |region| {
                    now + region.worker.trial_timeout_ms(response_timeout_ms)
                });
            }
            Ok(Some(Selection {
                group: self.clone(),
                index,
                eligible: eligible.count_ones(),
                charged: self.least_conn,
                generation: state.generation,
                trial,
                reported: false,
                _backend_slot: Some(backend_slot),
            }))
        })?
    }

    fn least_loaded(&self, states: &[State], mut eligible: u64) -> u64 {
        let mut best = eligible.trailing_zeros() as usize;
        let mut tied = 1 << best;
        eligible &= eligible - 1;
        while eligible != 0 {
            let i = eligible.trailing_zeros() as usize;
            eligible &= eligible - 1;
            // Compare active/weight exactly, including when both nodes are idle.
            let a = u64::from(states[i].active) * u64::from(self.nodes[best].weight);
            let b = u64::from(states[best].active) * u64::from(self.nodes[i].weight);
            if a < b {
                tied = 1 << i;
                best = i;
            } else if a == b {
                tied |= 1 << i;
            }
        }
        tied
    }

    fn round_robin(&self, states: &mut [State], mut candidates: u64) -> usize {
        let mut best = candidates.trailing_zeros() as usize;
        if candidates.is_power_of_two() {
            return best;
        }
        let mut total = 0;
        while candidates != 0 {
            let i = candidates.trailing_zeros() as usize;
            candidates &= candidates - 1;
            let weight = i64::from(self.nodes[i].weight);
            states[i].credit += weight;
            total += weight;
            if states[i].credit > states[best].credit {
                best = i;
            }
        }
        states[best].credit -= total;
        best
    }

    /// Only the worker that atomically advances probe_at may open a socket.
    /// A missed deadline (including a worker exit) automatically allows takeover.
    pub(super) fn claim(&self, index: usize, now: Instant) -> Result<Claim, Access> {
        let now = self.ticks(now);
        self.update_states(|states, publish| {
            let node = &mut states[index];
            if now < node.probe_at {
                return Claim::Later(Duration::from_millis(node.probe_at - now));
            }
            *publish = true;
            node.probe_at = now + self.policy.timeout_ms + 100;
            Claim::Acquired(ProbeLease {
                until: node.probe_at,
                generation: node.generation,
            })
        })
    }

    pub(super) fn finish_probe(
        self: &Arc<Self>,
        index: usize,
        lease: ProbeLease,
        ok: Option<bool>,
        now: Instant,
    ) {
        self.report(index, Outcome::Probe { lease, ok }, now)
    }

    fn report(self: &Arc<Self>, index: usize, outcome: Outcome, now: Instant) {
        let Some(states) = &self.states else {
            return;
        };
        let report = Report {
            index,
            outcome,
            at: self.ticks(now),
        };
        let mut local = states.lock().unwrap_or_else(|p| p.into_inner());
        let Some(region) = self.shared.get() else {
            self.policy.apply(&mut local.nodes, report);
            return;
        };
        if local.pending.is_empty() {
            if region
                .report(&self.policy, &mut local.nodes, report)
                .is_ok()
            {
                return;
            }
            if !local.queued {
                local.queued = true;
                region.defer(states, &self.policy);
            }
        }
        local.pending.push_back(report);
    }
}

impl ProxyHealthConfig {
    fn apply_batch(&self, states: &mut [State], pending: &mut VecDeque<Report>) -> bool {
        let mut publish = false;
        for report in pending.drain(..pending.len().min(16)) {
            // Earlier reports in this batch may have changed the generation.
            publish |= !report.load_only(&states[report.index]);
            self.apply(states, report);
        }
        publish
    }

    fn apply(&self, states: &mut [State], report: Report) {
        let now = report.at;
        let state = &mut states[report.index];
        let (passive, ok) = match report.outcome {
            Outcome::Request {
                generation,
                ok,
                release,
            } => {
                // Health generations invalidate verdicts, never reservations.
                if release {
                    state.active -= 1;
                }
                if state.generation != generation {
                    return;
                }
                state.trial_until = 0;
                (true, ok)
            }
            Outcome::Probe { lease, ok } => {
                if state.probe_at != lease.until || now >= lease.until {
                    return;
                }
                state.probe_at = now + self.interval_ms;
                if state.generation != lease.generation {
                    return;
                }
                (false, ok)
            }
        };
        let Some(ok) = ok else {
            return;
        };
        if state.down_since != 0 {
            state.down_since = now;
            state.successes = if ok { state.successes + 1 } else { 0 };
            if state.successes < self.rise {
                return;
            }
            state.down_since = 0;
        } else {
            // A successful client response cannot break a sequence of failed
            // active probes, and a successful probe cannot mask client errors.
            let count = if passive {
                &mut state.failures
            } else {
                &mut state.missed_probes
            };
            *count = if ok { 0 } else { *count + 1 };
            if *count < self.fall {
                return;
            }
            state.down_since = now;
        }
        state.generation = state.generation.wrapping_add(1);
        state.successes = 0;
        state.failures = 0;
        state.missed_probes = 0;
        // Start a fresh round for the new membership.
        for state in states.iter_mut() {
            state.credit = 0;
        }
    }
}

impl Selection {
    pub(super) fn in_flight(&self) -> usize {
        self.group
            .backend_limits
            .get(self.index)
            .unwrap_or(&self.group.limit)
            .used()
    }

    pub(super) fn managed(&self) -> bool {
        self.group.states.is_some()
    }

    pub(super) fn apply_cookie(
        &self,
        preference: &Preference,
        status: u16,
        headers: &mut Vec<crate::Header>,
    ) {
        self.group
            .affinity
            .apply_cookie(preference, self.index, status, headers);
    }

    pub(super) fn report(mut self, ok: bool, now: Instant) {
        self.complete(ok, || now);
    }

    // Terminal body callbacks can publish the verdict and return the load
    // under one shared lock even when the reader only has &mut self.
    // Defer the clock read until we know a timestamp will be published.
    pub(super) fn complete(&mut self, ok: bool, now: impl FnOnce() -> Instant) {
        if !self.reported {
            self.finish(Some(ok), now, self.charged);
        }
    }

    fn finish(&mut self, ok: Option<bool>, now: impl FnOnce() -> Instant, release: bool) {
        self.reported = true;
        // With fall=1 there is never a partial passive failure to reset.
        // A newer failure or trial changes the generation and would ignore
        // this success. Trials and load refunds always need the shared state.
        if ok == Some(true) && !self.trial && !release && self.group.policy.fall == 1 {
            return;
        }
        let now = now();
        self.trial = false;
        if release {
            self.charged = false;
        }
        self.group.report(
            self.index,
            Outcome::Request {
                generation: self.generation,
                ok,
                release,
            },
            now,
        );
    }

    /// A 5xx head is a definitive verdict, but the body still owns a socket
    /// and must keep the backend permit until completion or cancellation.
    pub(super) fn record(&mut self, ok: bool, now: Instant) {
        if self.reported {
            return;
        }
        self.finish(Some(ok), || now, false);
    }
}

impl Drop for Selection {
    fn drop(&mut self) {
        // Client cancellation must neither penalize the origin nor permanently
        // reserve the sole recovery attempt.
        if self.trial || self.charged {
            self.finish(None, Instant::now, self.charged);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ReverseProxyHandler;

    fn group(weights: &[u16], health: &ProxyHealthConfig) -> Arc<Group> {
        let nodes: Vec<_> = weights
            .iter()
            .enumerate()
            .map(|(i, &weight)| ProxyBackend {
                address: format!("localhost:{}", 8080 + i),
                weight,
                max_in_flight: default_backend_limit(),
                tls: None,
            })
            .collect();
        ReverseProxyHandler::from_backends(&nodes, None, Some(health))
            .unwrap()
            .group
    }

    #[test]
    fn successful_completion_reads_time_only_for_a_health_or_load_update() {
        let now = Instant::now();
        let baseline = group(&[1, 1], &ProxyHealthConfig::default());
        let mut pick = baseline.select(0, now).unwrap();
        pick.complete(true, || panic!("no state change on ordinary success"));
        assert!(pick.reported);
        pick.complete(false, || panic!("already reported"));

        let health = ProxyHealthConfig {
            fall: 2,
            ..Default::default()
        };
        let tracked = group(&[1], &health);
        tracked.select(0, now).unwrap().report(false, now);
        let mut reads = 0;
        tracked.select(0, now).unwrap().complete(true, || {
            reads += 1;
            now
        });
        assert_eq!(reads, 1);
        tracked.select(0, now).unwrap().report(false, now);
        assert!(tracked.select(0, now).is_some());

        let trial = group(&[1], &ProxyHealthConfig::default());
        let now = Instant::now();
        trial.select(0, now).unwrap().report(false, now);
        let due = now + trial.policy.interval();
        let mut recovery = trial.select(0, due).unwrap();
        assert!(recovery.trial);
        recovery.complete(true, || {
            reads += 1;
            due
        });
        assert_eq!(reads, 2);
        assert!(!trial.select(0, due).unwrap().trial);

        let charged = configured("least_conn").group;
        let mut pick = charged.select(0, now).unwrap();
        assert!(pick.charged);
        pick.complete(true, || {
            reads += 1;
            now
        });
        assert_eq!(reads, 3);
        assert!(!pick.charged);
        let states = charged.states.as_ref().unwrap().lock().unwrap();
        assert_eq!(states.nodes[pick.index].active, 0);
    }

    #[test]
    fn proxy_concurrency_pending_selection_reserves_capacity_for_other_groups() {
        use crate::reverse_proxy::tests::test_request;
        use crate::{ExchangeContext, Handler, HttpConfig};

        let worker = ExchangeContext::new(
            aeg_maia::net::Connector::new(),
            aeg_maia::timer::TimerService::new(),
            &HttpConfig {
                proxy_max_in_flight: 2,
                ..Default::default()
            },
        );
        let busy = ReverseProxyHandler::from_backends_with_limit(
            &[ProxyBackend::new("127.0.0.1:80")],
            None,
            Some(&ProxyHealthConfig::default()),
            1,
        )
        .unwrap();
        let other = ReverseProxyHandler::from_authority("127.0.0.1:81").unwrap();
        busy.on_worker_start(&worker).unwrap();
        other.on_worker_start(&worker).unwrap();

        // A deferred health report blocks selection until the next flush.
        let states = busy.group.states.as_ref().unwrap();
        states.lock().unwrap().pending.push_back(Report {
            index: 0,
            at: busy.group.ticks(Instant::now()),
            outcome: Outcome::Request {
                release: false,
                generation: 0,
                ok: Some(true),
            },
        });
        let request = test_request();
        let pending = busy.start(&request, false).unwrap();
        assert!(pending.pending.is_some());
        assert!(matches!(busy.start(&request, false), Err(503)));
        let active = other.start(&request, false).unwrap();
        assert_eq!(worker.proxy_overload_rejections(), 1);

        drop(pending);
        let mut retry = busy.start(&request, false).unwrap();
        let (group, status) = retry.pending.take().unwrap();
        states.lock().unwrap().pending.clear();
        assert!(
            retry
                .select_pending(&worker, group, status)
                .unwrap()
                .is_none()
        );
        assert!(retry.selected.is_some());
        drop(active);
    }

    fn configured(policy: &str) -> ReverseProxyHandler {
        let route: crate::RouteConfig = toml::from_str(&format!(
            r#"
            proxy_balance = "{policy}"
            proxy_backends = [
                {{address="localhost:8080", weight=2}},
                {{address="localhost:8081"}},
            ]
            "#
        ))
        .unwrap();
        ReverseProxyHandler::from_route(&route, None, &Default::default()).unwrap()
    }

    #[test]
    fn least_conn_minimizes_normalized_load_and_releases_on_drop() {
        let group = configured("least_conn").group;
        let now = Instant::now();
        let first = group.select(0, now).unwrap();
        assert_eq!(first.index, 0);
        let second = group.select(0, now).unwrap();
        assert_eq!(second.index, 1);
        for _ in 0..4 {
            // Equal absolute counts, but node 0 has twice the weight.
            assert_eq!(group.select(0, now).unwrap().index, 0);
        }
        drop(second);
        for _ in 0..4 {
            assert_eq!(group.select(0, now).unwrap().index, 1);
        }
        drop(first);
        let mut counts = [0; 2];
        for _ in 0..30 {
            counts[group.select(0, now).unwrap().index] += 1;
        }
        assert_eq!(counts, [20, 10]);
    }

    #[test]
    fn sticky_vetoes_cache_fills_and_hash_rankings_charge_the_buffer_budget() {
        use crate::Exchange;
        use crate::reverse_proxy::tests::test_request;
        use std::sync::atomic::{AtomicBool, Ordering};

        let request = test_request();
        let mut sticky = configured("sticky").start(&request, false).unwrap();
        let veto = Arc::new(AtomicBool::new(false));
        sticky.prepare_cache(veto.clone());
        assert!(veto.load(Ordering::Relaxed));
        let hashed = configured("consistent_hash")
            .start(&request, false)
            .unwrap();
        assert_eq!(hashed.buffered_bytes(), sticky.buffered_bytes() + 2);
    }

    #[test]
    fn inline_hash_choice_survives_pending_and_retries_exclude_tried_nodes() {
        use crate::reverse_proxy::tests::test_request;
        let handler = configured("consistent_hash");
        let request = test_request();
        let expected = handler
            .start(&request, false)
            .unwrap()
            .selected
            .as_ref()
            .unwrap()
            .index;
        let worker = crate::ExchangeContext::new(
            aeg_maia::net::Connector::new(),
            aeg_maia::timer::TimerService::new(),
            &crate::HttpConfig::default(),
        );
        let states = handler.group.states.as_ref().unwrap();
        states.lock().unwrap().pending.push_back(Report {
            index: 0,
            at: 1,
            outcome: Outcome::Request {
                release: false,
                generation: 0,
                ok: Some(true),
            },
        });
        let mut relay = handler.start(&request, false).unwrap();
        states.lock().unwrap().pending.clear();
        let (group, status) = relay.pending.take().unwrap();
        relay
            .select_pending(&worker, group.clone(), status)
            .unwrap();
        assert_eq!(relay.selected.take().unwrap().index, expected);
        relay.select_pending(&worker, group, status).unwrap();
        assert_ne!(relay.selected.unwrap().index, expected);
    }

    #[test]
    fn weights_keep_their_ratio_and_retries_exclude_every_attempted_node() {
        let group = group(&[5, 1, 1], &ProxyHealthConfig::default());
        let now = Instant::now();
        for _ in 0..100 {
            let picks = std::array::from_fn::<_, 7, _>(|_| group.select(0, now).unwrap().index);
            assert_eq!(picks, [0, 0, 1, 0, 2, 0, 0]);
        }
        let mut mask = 0;
        for count in (1..=3).rev() {
            let next = group.select(mask, now).unwrap();
            assert_eq!(next.eligible, count);
            mask |= 1 << next.index;
        }
        assert!(group.select(mask, now).is_none());
    }

    #[test]
    fn passive_cooldown_allows_one_trial_and_does_not_count_cancellation() {
        let health = ProxyHealthConfig {
            fall: 2,
            rise: 2,
            ..Default::default()
        };
        let group = group(&[1], &health);
        let now = Instant::now();
        for ok in [false, true, false, false] {
            group.select(0, now).unwrap().report(ok, now);
        }
        let due = now + health.interval();
        assert!(group.select(0, due - Duration::from_millis(1)).is_none());
        let trial = group.select(0, due).unwrap();
        assert!(group.select(0, due).is_none());
        drop(trial);
        group.select(0, due).unwrap().report(true, due);
        assert!(group.select(0, due).is_none());
        let due = due + health.interval();
        group.select(0, due).unwrap().report(true, due);
        let first = group.select(0, due).unwrap();
        assert!(group.select(0, due).is_some());
        drop(first);
    }

    #[test]
    fn active_health_uses_consecutive_probes_and_ignores_old_exchanges() {
        let health = ProxyHealthConfig {
            path: Some("/ok".into()),
            fall: 2,
            rise: 2,
            ..Default::default()
        };
        let group = group(&[1], &health);
        let now = Instant::now();
        let old = group.select(0, now).unwrap();
        let check = |time: Instant, ok| {
            let Claim::Acquired(lease) = group.claim(0, time).unwrap() else {
                panic!("not due")
            };
            group.finish_probe(0, lease, Some(ok), time);
        };
        check(now, false);
        group.select(0, now).unwrap().report(true, now);
        check(now + health.interval(), false);
        let mut later = now + health.interval() * 20;
        assert!(group.select(0, later).is_none());
        old.report(true, later);
        for ok in [true, false, true] {
            check(later, ok);
            assert!(group.select(0, later).is_none());
            later += health.interval();
        }
        check(later, true);
        assert!(group.select(0, later).is_some());
    }

    #[test]
    fn a_probe_cannot_undo_a_newer_passive_removal_or_supersede_its_successor() {
        let health = ProxyHealthConfig {
            path: Some("/ready".into()),
            ..Default::default()
        };
        let group = group(&[1], &health);
        let now = Instant::now();
        let claim = |at| match group.claim(0, at).unwrap() {
            Claim::Acquired(lease) => lease,
            Claim::Later(_) => panic!("probe not due"),
        };
        let old = claim(now);
        group.select(0, now).unwrap().report(false, now);
        group.finish_probe(0, old, Some(true), now);
        assert!(group.select(0, now).is_none());
        let due = now + health.interval();
        let abandoned = claim(due);
        let takeover = due + Duration::from_millis(health.timeout_ms + 100);
        let current = claim(takeover);
        // A queued report can arrive after another worker takes the lease,
        // even if its timestamp precedes the deadline.
        group.finish_probe(0, abandoned, Some(true), due);
        assert!(group.select(0, takeover).is_none());
        group.finish_probe(0, current, Some(true), takeover);
        assert!(group.select(0, takeover).is_some());
    }
}
