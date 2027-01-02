//! Managed UDP retains the chosen numeric endpoint. Only new sessions
//! consult routing state. Private pacing debt is discarded on handoff.
use crate::{
    balance::Pool,
    config::{Target, UdpRoute},
};
use aeg_maia::net::udp::{Flow, Handler};
use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

// Core constructs handlers before Module::start (also during preflight).
// Bind once, on the first callback after startup, including a restored flow.
pub(crate) type Directory = Arc<Mutex<HashMap<String, Arc<Pool>>>>;

pub(crate) struct Proxy {
    directory: Directory,
    name: String,
    pool: Option<Arc<Pool>>,
    rates: [u64; 2],
    accumulate: bool,
    has_names: bool,
    debt: HashMap<u64, [Option<Instant>; 2]>,
}

impl Proxy {
    pub fn new(directory: Directory, route: UdpRoute) -> Self {
        Self {
            directory,
            name: route.name,
            pool: None,
            rates: [route.upload_rate, route.download_rate],
            accumulate: route.health.params.max_fails > 1,
            has_names: route.backends.iter().any(|node| node.host().is_some()),
            debt: HashMap::new(),
        }
    }

    fn pool(&mut self) -> Option<&Arc<Pool>> {
        if self.pool.is_none() {
            self.pool = self.directory.lock().ok()?.get(&self.name).cloned();
        }
        self.pool.as_ref()
    }

    fn report(&mut self, flow: &Flow, success: bool) {
        let has_names = self.has_names;
        let Some(pool) = self.pool() else { return };
        if pool.health.max_fails <= u32::from(success) {
            return;
        }
        // Custody records contain the numeric socket peer, not a node index.
        // Report every current alias of that peer, excluding replacements
        // whose address changed since the flow was installed.
        for (index, node) in pool.nodes.iter().enumerate() {
            let same_peer = match node.target {
                Target::Numeric(peer) => peer.address() == flow.backend,
                Target::Dns(_, port) => {
                    port == flow.backend.port()
                        && pool
                            .udp_peer(index)
                            .is_some_and(|peer| peer.address() == flow.backend)
                }
            };
            if same_peer {
                pool.group.report(index, success);
                if !has_names {
                    break;
                }
            }
        }
    }

    fn allow(&mut self, id: u64, direction: usize, len: usize) -> Option<usize> {
        let rate = self.rates[direction];
        if rate == 0 || len == 0 {
            return Some(len);
        }
        let debt = &mut self.debt.entry(id).or_default()[direction];
        spend(debt, rate, len, Instant::now()).then_some(len)
    }
}

// One second of credit per direction. Preserve datagram boundaries even
// when a single packet costs more than the burst: pay its full debt first.
fn spend(debt: &mut Option<Instant>, rate: u64, length: usize, now: Instant) -> bool {
    let cost = Duration::from_nanos((length as u64 * 1_000_000_000).div_ceil(rate));
    let start = debt.unwrap_or(now).max(now);
    let end = start + cost;
    if start > now && end.duration_since(now) > Duration::from_secs(1) {
        return false;
    }
    *debt = Some(end);
    true
}

impl Handler for Proxy {
    fn upstream(&mut self, client: SocketAddr, local: SocketAddr) -> Option<SocketAddr> {
        self.pool()?.udp_backend(client, local)
    }

    fn on_client(&mut self, flow: &Flow, _: &mut [u8], _: &mut [u8], len: usize) -> Option<usize> {
        self.allow(flow.id, 0, len)
    }

    fn on_upstream(
        &mut self,
        flow: &Flow,
        _: &mut [u8],
        _: &mut [u8],
        len: usize,
    ) -> Option<usize> {
        // Only policies accumulating more than one failure need success
        // reports. Keep the default data path independent of the directory.
        if self.accumulate {
            self.report(flow, true);
        }
        self.allow(flow.id, 1, len)
    }

    fn on_remove(&mut self, id: u64) {
        self.debt.remove(&id);
    }

    fn on_backend_error(&mut self, flow: &Flow) {
        self.report(flow, false);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{balance::Builder, config::Settings, shared::Shared};

    #[test]
    fn udp_aliases_observe_the_same_failure_and_success_but_not_removed_peers() {
        let value = r#"
            [[udp]]
            name = "aliases"
            listen = "127.0.0.1:53"
            backends = ["127.0.0.1:54", "localhost:54", "127.0.0.1:55"]
            health = { max_fails = 2 }
        "#
        .parse()
        .unwrap();
        let mut settings = Settings::parse(Some(&value)).unwrap();
        let pool = Builder::new(Shared::fixture(), &settings)
            .udp(&settings.udp[0])
            .unwrap();
        let directory = Directory::default();
        directory
            .lock()
            .unwrap()
            .insert("aliases".into(), pool.clone());
        let mut proxy = Proxy::new(directory, settings.udp.pop().unwrap());
        let flow = Flow {
            id: 1,
            generation: 1,
            client: "127.0.0.1:1234".parse().unwrap(),
            local: "127.0.0.1:53".parse().unwrap(),
            source: "127.0.0.1:10000".parse().unwrap(),
            backend: "127.0.0.1:54".parse().unwrap(),
            partition: 0,
        };
        let deadline = Instant::now() + Duration::from_secs(3);
        while pool.udp_peer(1).is_none() {
            assert!(Instant::now() < deadline, "localhost resolution timed out");
            std::thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(pool.udp_peer(1).unwrap().address(), flow.backend);
        proxy.on_backend_error(&flow);
        assert_eq!(proxy.on_upstream(&flow, &mut [], &mut [], 0), Some(0));
        proxy.on_backend_error(&flow);
        for mask in [1, 2] {
            assert!(pool.group.reserve(mask, &[]).is_some());
        }
        proxy.on_backend_error(&flow);
        assert!(pool.group.reserve(3, &[]).is_none());
        let removed = Flow {
            backend: "127.0.0.1:56".parse().unwrap(),
            ..flow
        };
        proxy.on_backend_error(&removed);
        proxy.on_backend_error(&removed);
        assert!(pool.group.reserve(4, &[]).is_some());
    }

    #[test]
    fn large_packets_pay_their_whole_cost_without_splitting_or_extending_debt_on_drop() {
        let start = Instant::now();
        let mut debt = None;
        assert!(spend(&mut debt, 100, 200, start));
        assert!(!spend(&mut debt, 100, 1, start + Duration::from_secs(1)));
        assert!(spend(
            &mut debt,
            100,
            10,
            start + Duration::from_millis(1100)
        ));
        assert!(spend(
            &mut debt,
            100,
            100,
            start + Duration::from_millis(2100)
        ));
    }
}
