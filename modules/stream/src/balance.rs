//! A configured name is one scheduling and health identity, even when the
//! worker resolver returns several addresses. Never put DNS results, TLS
//! handles or connection pointers into the master mapping.
use crate::{
    config::{self, Backend, Balance, Families, Health, Settings, Target, TcpRoute, UdpRoute},
    shared::{Group, IpLease, Reservation, Shared},
};
use aeg_maia::net::{Connector, RemoteEndpoint, ResolveWatch, Resolver};
use ring::digest::{Context, SHA256};
use std::{
    collections::{BTreeMap, HashSet},
    io,
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::Arc,
    task::Waker,
};

/// DNS may change after validation. Refuse DNS edges to known local
/// listeners (including other SNI groups) and managed UDP source pools.
#[derive(Default)]
struct Network {
    resolver: Resolver,
    local: HashSet<SocketAddr>,
    tcp: HashSet<SocketAddr>,
    udp: HashSet<SocketAddr>,
    sources: BTreeMap<(IpAddr, u16), u16>,
}

impl Network {
    fn new(settings: &Settings) -> Self {
        let mut net = Self::default();
        for route in &settings.tcp {
            net.tcp.insert(route.listen);
        }
        for route in &settings.udp {
            net.udp.insert(route.listen);
            for &ip in &route.session.source_ips {
                net.local.insert(SocketAddr::new(ip, 0));
                net.sources.insert(
                    (ip, route.session.source_port_first),
                    route.session.source_port_last,
                );
            }
        }
        net.local
            .extend(net.tcp.iter().chain(&net.udp).copied().map(config::host));
        net
    }

    fn allows(&self, addr: SocketAddr, udp: Option<&Families>) -> bool {
        if config::validate_ip(addr).is_err() {
            return false;
        }
        let listeners = if let Some(families) = udp {
            let range = (addr.ip(), 0)..=(addr.ip(), addr.port());
            if !families.allows(addr)
                || self
                    .sources
                    .range(range)
                    .next_back()
                    .is_some_and(|(_, &last)| addr.port() <= last)
            {
                return false;
            }
            &self.udp
        } else {
            &self.tcp
        };
        let any = if addr.is_ipv4() {
            IpAddr::V4(Ipv4Addr::UNSPECIFIED)
        } else {
            IpAddr::V6(Ipv6Addr::UNSPECIFIED)
        };
        !(listeners.contains(&addr)
            || ((addr.ip().is_loopback() || self.local.contains(&config::host(addr)))
                && listeners.contains(&SocketAddr::new(any, addr.port()))))
    }
}

pub(crate) struct Builder {
    shared: Arc<Shared>,
    network: Arc<Network>,
}

impl Builder {
    pub fn new(shared: Arc<Shared>, settings: &Settings) -> Self {
        Self {
            shared,
            network: Arc::new(Network::new(settings)),
        }
    }

    pub fn tcp(
        &self,
        route: &TcpRoute,
        tls: Option<&crate::transport::UpstreamTls>,
    ) -> Result<Pools, String> {
        let build = |pattern: &str, backends: &[Backend]| {
            // All targets on a listener use the same trust and client material.
            // Include its public fingerprints so replacing a CA or client chain
            // at the same path does not inherit a failed TLS handshake's cooldown.
            let credentials = tls.map(|tls| tls.key(&backends[0].target));
            let identity = format!(
                "tcp {:?} {} {pattern:?} {:?} {:?} {credentials:?}",
                route.name, route.listen, route.upstream_tls, route.send_proxy_protocol
            );
            self.pool(identity, backends, route.balance, route.health, None)
        };
        let default = build("", &route.backends)?;
        let mut routes = BTreeMap::new();
        for (pattern, backends) in &route.sni_routes {
            routes.insert(pattern.clone(), build(pattern, backends)?);
        }
        Ok(Pools {
            name: route.name.clone(),
            limit: route.max_connections_per_ip as usize,
            shared: self.shared.clone(),
            default,
            routes,
        })
    }

    pub fn udp(&self, route: &UdpRoute) -> Result<Arc<Pool>, String> {
        let identity = format!(
            "udp {:?} {} {:?} {:?}",
            route.name, route.listen, route.health.send, route.health.expect
        );
        self.pool(
            identity,
            &route.backends,
            route.balance,
            route.health.params,
            Some(Families::new(&route.session.source_ips)),
        )
    }

    fn pool(
        &self,
        mut identity: String,
        backends: &[Backend],
        balance: Balance,
        health: Health,
        udp: Option<Families>,
    ) -> Result<Arc<Pool>, String> {
        use std::fmt::Write;
        let mut weights = Vec::with_capacity(backends.len());
        let mut hashes = Vec::new();
        for backend in backends {
            write!(&mut identity, " {backend}").unwrap();
            weights.push(backend.weight);
            if balance == Balance::ConsistentHash {
                let mut context = Context::new(&SHA256);
                context.update(backend.to_string().as_bytes());
                hashes.push(context);
            }
            // In particular, UDP cannot wait on a name in its synchronous
            // first-datagram callback. Start populating the cache at startup.
            if let Target::Dns(name, port) = &backend.target {
                let _ = self.network.resolver.lookup(name, *port);
            }
        }
        Ok(Arc::new(Pool {
            network: self.network.clone(),
            group: self.shared.group(&identity, &weights, balance, health)?,
            all: u64::MAX >> (64 - backends.len()),
            nodes: backends.to_vec(),
            balance,
            hashes,
            udp,
            health,
        }))
    }
}

pub(crate) struct Pools {
    name: String,
    limit: usize,
    shared: Arc<Shared>,
    default: Arc<Pool>,
    routes: BTreeMap<String, Arc<Pool>>,
}

impl Pools {
    pub fn try_admit(&self, ip: IpAddr) -> Result<Option<IpLease>, ()> {
        self.shared
            .try_admit(&self.name, ip.to_canonical(), self.limit)
    }

    pub fn iter(&self) -> impl Iterator<Item = &Arc<Pool>> {
        std::iter::once(&self.default).chain(self.routes.values())
    }

    pub fn try_select(&self, ip: IpAddr, sni: Option<&str>) -> Result<Option<Selection>, ()> {
        let pool = sni
            .filter(|_| !self.routes.is_empty())
            .and_then(|name| {
                let name = name.to_ascii_lowercase();
                self.routes.get(&name).or_else(|| {
                    let (_, suffix) = name.split_once('.')?;
                    self.routes.get(&format!("*.{suffix}"))
                })
            })
            .unwrap_or(&self.default);
        pool.reserve(ip.to_canonical(), pool.all)
    }
}

pub(crate) struct Pool {
    network: Arc<Network>,
    pub group: Group,
    pub nodes: Vec<Backend>,
    pub health: Health,
    all: u64,
    balance: Balance,
    hashes: Vec<Context>,
    udp: Option<Families>,
}

// Stable across processes, releases and address-family representations.
// Weighted rendezvous uses independent backend identities. Removing a node
// therefore only moves clients that previously chose that node.
fn hash(mut context: Context, ip: IpAddr) -> u64 {
    match ip {
        IpAddr::V4(ip) => context.update(&ip.octets()),
        IpAddr::V6(ip) => context.update(&ip.octets()),
    }
    u64::from_be_bytes(context.finish().as_ref()[..8].try_into().unwrap())
}

impl Pool {
    fn order<'a>(&self, ip: IpAddr, order: &'a mut [usize; 64]) -> &'a [usize] {
        let count = self.nodes.len();
        let order = &mut order[..count];
        match self.balance {
            Balance::RoundRobin | Balance::LeastConn => return &[],
            Balance::IpHash => {
                let total: u64 = self.nodes.iter().map(|b| u64::from(b.weight)).sum();
                let mut ticket = hash(Context::new(&SHA256), ip) % total;
                let first = self
                    .nodes
                    .iter()
                    .position(|node| {
                        let weight = u64::from(node.weight);
                        if ticket < weight {
                            return true;
                        }
                        ticket -= weight;
                        false
                    })
                    .unwrap();
                for (i, slot) in order.iter_mut().enumerate() {
                    *slot = (first + i) % count;
                }
            }
            Balance::ConsistentHash => {
                let mut score = [0.0; 64];
                for (i, slot) in order.iter_mut().enumerate() {
                    let bits = hash(self.hashes[i].clone(), ip) >> 12;
                    let uniform = (bits as f64 + 0.5) / ((1u64 << 52) as f64);
                    score[i] = -uniform.ln() / f64::from(self.nodes[i].weight);
                    *slot = i;
                }
                order.sort_unstable_by(|&a, &b| score[a].total_cmp(&score[b]));
            }
        }
        order
    }

    fn reserve(self: &Arc<Self>, ip: IpAddr, available: u64) -> Result<Option<Selection>, ()> {
        if available == 0 {
            return Ok(None);
        }
        let mut order = [0; 64];
        let Some(reservation) = self
            .group
            .try_reserve(available, self.order(ip, &mut order))?
        else {
            return Ok(None);
        };
        let index = reservation.index();
        let endpoint = match self.nodes[index].target {
            Target::Numeric(endpoint) => Some(endpoint),
            Target::Dns(..) => None,
        };
        Ok(Some(Selection {
            pool: self.clone(),
            remaining: reservation.available() & !(1 << index),
            reservation,
            endpoint,
            dns: None,
            ip,
        }))
    }

    // Keep the same address order for probes and real connections. A TCP
    // check tries every address. UDP retains the first compatible address.
    pub fn probe_peers(&self, index: usize) -> io::Result<Option<Vec<RemoteEndpoint>>> {
        match &self.nodes[index].target {
            Target::Numeric(peer) => Ok(Some(vec![*peer])),
            Target::Dns(name, port) => {
                let Some(peers) = self.network.resolver.lookup(name, *port)? else {
                    return Ok(None);
                };
                let limit = if self.udp.is_some() { 1 } else { peers.len() };
                Ok(Some(
                    peers
                        .iter()
                        .copied()
                        .filter(|&peer| self.allows(peer))
                        .take(limit)
                        .collect(),
                ))
            }
        }
    }

    pub fn udp_peer(&self, index: usize) -> Option<RemoteEndpoint> {
        match &self.nodes[index].target {
            Target::Numeric(peer) => Some(*peer),
            Target::Dns(name, port) => self
                .network
                .resolver
                .lookup(name, *port)
                .ok()??
                .iter()
                .copied()
                .find(|&peer| self.allows(peer)),
        }
    }

    fn allows(&self, endpoint: RemoteEndpoint) -> bool {
        self.network.allows(endpoint.address(), self.udp.as_ref())
    }

    pub fn udp_backend(
        self: &Arc<Self>,
        client: SocketAddr,
        local: SocketAddr,
    ) -> Option<SocketAddr> {
        let mut available = self.all;
        while let Ok(Some(choice)) = self.reserve(client.ip().to_canonical(), available) {
            available = choice.remaining;
            if let Some(peer) = self.udp_peer(choice.reservation.index()) {
                if peer.address() != local {
                    return Some(peer.address());
                }
            }
        }
        None
    }
}

#[derive(Default)]
struct Lookup {
    watch: Option<ResolveWatch>,
    rest: std::vec::IntoIter<RemoteEndpoint>,
    local_failure: bool,
}

pub(crate) struct Selection {
    pool: Arc<Pool>,
    reservation: Reservation,
    endpoint: Option<RemoteEndpoint>,
    dns: Option<Box<Lookup>>,
    remaining: u64,
    ip: IpAddr,
}

impl Selection {
    pub fn target(&self) -> &Target {
        &self.pool.nodes[self.reservation.index()].target
    }

    pub fn host(&self) -> Option<&str> {
        self.pool.nodes[self.reservation.index()].host()
    }

    pub fn resolve(&mut self, connector: &Connector, waker: &Waker) -> io::Result<bool> {
        if self.endpoint.is_some() {
            return Ok(true);
        }
        let Target::Dns(host, port) = &self.pool.nodes[self.reservation.index()].target else {
            unreachable!()
        };
        let dns = self.dns.get_or_insert_with(Box::default);
        let result = self.pool.network.resolver.lookup_watched(
            host,
            *port,
            connector,
            waker,
            &mut dns.watch,
        );
        self.resolved(result)
    }

    fn resolved(&mut self, result: io::Result<Option<Arc<[RemoteEndpoint]>>>) -> io::Result<bool> {
        let dns = self.dns.get_or_insert_with(Box::default);
        let Some(peers) = result.map_err(|error| {
            // Try another backend when this worker cannot enqueue a lookup.
            // No peer was consulted, so don't eject it across all workers.
            dns.local_failure = matches!(
                error.kind(),
                io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted | io::ErrorKind::OutOfMemory
            );
            io::ErrorKind::HostUnreachable
        })?
        else {
            return Ok(false);
        };
        let mut allowed = peers.iter().copied().filter(|&peer| self.pool.allows(peer));
        self.endpoint = Some(allowed.next().ok_or(io::ErrorKind::HostUnreachable)?);
        dns.rest = allowed.collect::<Vec<_>>().into_iter();
        Ok(true)
    }

    pub fn endpoint(&self) -> RemoteEndpoint {
        self.endpoint
            .expect("backend resolution must precede connect")
    }

    pub fn alternatives(&self) -> u32 {
        self.remaining.count_ones() + self.dns.as_ref().map_or(0, |dns| dns.rest.len() as u32)
    }

    pub fn success(&mut self) {
        self.dns = None;
        self.reservation.report(true);
    }

    pub fn failure(&self) {
        // A hostname with a bad AAAA address can still have a working A address.
        if self
            .dns
            .as_ref()
            .is_none_or(|dns| !dns.local_failure && dns.rest.len() == 0)
        {
            self.reservation.report(false);
        }
    }

    pub fn try_retry(&mut self) -> Result<bool, ()> {
        if let Some(peer) = self.dns.as_mut().and_then(|dns| dns.rest.next()) {
            self.endpoint = Some(peer);
            return Ok(true);
        }
        let Some(next) = self.pool.reserve(self.ip, self.remaining)? else {
            return Ok(false);
        };
        *self = next;
        Ok(true)
    }
}

#[cfg(test)]
mod tests;
