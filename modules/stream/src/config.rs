//! Pure configuration. No address resolution or socket creation on the master.
use aeg_maia::{
    config::{Config, MAX_TIMEOUT_MS},
    net::{
        RemoteEndpoint,
        udp::{Granularity, ManagedUdp},
    },
};
use serde::Deserialize;
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
};

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Balance {
    #[default]
    RoundRobin,
    LeastConn,
}

#[derive(Deserialize)]
#[serde(untagged, deny_unknown_fields)]
enum Address {
    Plain(SocketAddr),
    Weighted {
        address: SocketAddr,
        #[serde(default = "unit_weight")]
        weight: u16,
    },
}

fn unit_weight() -> u16 {
    1
}

#[derive(Deserialize)]
#[serde(try_from = "Address")]
pub(crate) struct Backend {
    pub endpoint: RemoteEndpoint,
    pub weight: u16,
}

impl TryFrom<Address> for Backend {
    type Error = String;

    fn try_from(value: Address) -> Result<Self, String> {
        let (address, weight) = match value {
            Address::Plain(address) => (address, 1),
            Address::Weighted { address, weight } => (address, weight),
        };
        if weight == 0 {
            return Err(format!("backend {address} has zero weight"));
        }
        validate_ip(address).map_err(|e| format!("backend {address}: {e}"))?;
        let endpoint =
            RemoteEndpoint::new(address).map_err(|e| format!("backend {address}: {e}"))?;
        Ok(Self { endpoint, weight })
    }
}

pub(crate) const MAX_BUFFER_BYTES: usize = 65536;

#[derive(Clone, Copy)]
pub(crate) struct TcpOptions {
    pub wildcard_port: Option<u16>,
    pub max_connections: usize,
    pub buffer_bytes: usize,
    pub connect_timeout_ms: u64,
    pub connect_budget_ms: u64,
    pub idle_timeout_ms: u64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct TcpRoute {
    pub name: String,
    pub listen: SocketAddr,
    pub backends: Vec<Backend>,
    #[serde(default)]
    pub balance: Balance,
    #[serde(default = "connection_limit")]
    max_connections: usize,
    #[serde(default = "buffer_size")]
    buffer_bytes: usize,
    #[serde(default = "connect_timeout")]
    connect_timeout_ms: u64,
    connect_budget_ms: Option<u64>,
    #[serde(default = "idle_timeout")]
    idle_timeout_ms: u64,
}

fn connection_limit() -> usize {
    1024
}
fn buffer_size() -> usize {
    16 * 1024
}
fn connect_timeout() -> u64 {
    5000
}
fn idle_timeout() -> u64 {
    60_000
}

impl TcpRoute {
    pub fn options(&self) -> TcpOptions {
        TcpOptions {
            wildcard_port: self
                .listen
                .ip()
                .is_unspecified()
                .then_some(self.listen.port()),
            max_connections: self.max_connections,
            buffer_bytes: self.buffer_bytes,
            connect_timeout_ms: self.connect_timeout_ms,
            connect_budget_ms: self.connect_budget_ms.unwrap_or_else(|| {
                self.connect_timeout_ms
                    .saturating_mul(2)
                    .min(MAX_TIMEOUT_MS)
            }),
            idle_timeout_ms: self.idle_timeout_ms,
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct UdpRoute {
    pub name: String,
    pub listen: SocketAddr,
    pub backends: Vec<Backend>,
    #[serde(default)]
    pub balance: Balance,
    #[serde(default)]
    pub session: ManagedUdp,
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct Settings {
    pub tcp: Vec<TcpRoute>,
    pub udp: Vec<UdpRoute>,
}

impl Settings {
    pub fn load(config: &Config) -> Result<Self, String> {
        Self::parse(config.modules.get("stream"))
    }

    pub fn parse(value: Option<&toml::Value>) -> Result<Self, String> {
        let Some(value) = value else {
            return Ok(Self::default());
        };
        let settings: Self = value
            .clone()
            .try_into()
            .map_err(|e| format!("stream configuration: {e}"))?;
        for route in &settings.tcp {
            let name = &route.name;
            validate_backends(name, route.listen, &route.backends)?;
            if !(1..=1_048_576).contains(&route.max_connections) {
                return Err(format!("{name}: max_connections must be in 1..=1048576"));
            }
            if !(1024..=MAX_BUFFER_BYTES).contains(&route.buffer_bytes) {
                return Err(format!(
                    "{name}: buffer_bytes must be in 1024..={MAX_BUFFER_BYTES}"
                ));
            }
            for (field, timeout) in [
                ("connect_timeout_ms", route.connect_timeout_ms),
                ("connect_budget_ms", route.options().connect_budget_ms),
                ("idle_timeout_ms", route.idle_timeout_ms),
            ] {
                if !(1..=MAX_TIMEOUT_MS).contains(&timeout) {
                    return Err(format!("{name}: {field} must be in 1..={MAX_TIMEOUT_MS}"));
                }
            }
        }
        // Source pools must be disjoint (enforced by Core), so only the
        // nearest range starting at or before a backend port can cover it.
        let mut pools = BTreeMap::new();
        let mut local = HashSet::new();
        for route in &settings.udp {
            route.validate()?;
            let plan = &route.session;
            for &ip in &plan.source_ips {
                local.insert(SocketAddr::new(ip, 0));
                pools.insert(
                    (ip, plan.source_port_first),
                    (plan.source_port_last, &route.name),
                );
            }
        }
        for route in &settings.udp {
            for backend in &route.backends {
                let addr = backend.endpoint.address();
                let range = (addr.ip(), 0)..=(addr.ip(), addr.port());
                if let Some((_, (last, owner))) = pools.range(range).next_back() {
                    if addr.port() <= *last {
                        return Err(format!(
                            "{}: UDP backend {addr} overlaps the source pool of {owner}",
                            route.name
                        ));
                    }
                }
            }
        }
        // Both protocols can establish that an address belongs to this
        // host, but a forwarding edge always stays in its own transport.
        let tcp = settings
            .tcp
            .iter()
            .map(|r| (r.listen, r.backends.as_slice()));
        let udp = settings
            .udp
            .iter()
            .map(|r| (r.listen, r.backends.as_slice()));
        for (addr, _) in tcp.clone().chain(udp.clone()) {
            if !addr.ip().is_unspecified() {
                local.insert(host(addr));
            }
        }
        reject_cycles("TCP", tcp, &local)?;
        reject_cycles("UDP", udp, &local)?;
        Ok(settings)
    }

    // Core asks for policy and handler separately per listener. Avoid decoding
    // and validating every TCP and UDP backend again for each such call.
    pub fn udp_route(config: &Config, name: &str) -> Result<UdpRoute, String> {
        let value = config
            .modules
            .get("stream")
            .and_then(|s| s.get("udp"))
            .and_then(toml::Value::as_array)
            .and_then(|routes| {
                routes
                    .iter()
                    .find(|r| r.get("name").and_then(toml::Value::as_str) == Some(name))
            })
            .ok_or_else(|| format!("unknown stream UDP listener {name:?}"))?;
        let route: UdpRoute = value
            .clone()
            .try_into()
            .map_err(|e| format!("stream UDP {name}: {e}"))?;
        route.validate()?;
        Ok(route)
    }
}

impl UdpRoute {
    fn validate(&self) -> Result<(), String> {
        let name = &self.name;
        validate_backends(name, self.listen, &self.backends)?;
        if self.balance != Balance::RoundRobin {
            return Err(format!("{name}: UDP supports only round_robin"));
        }
        if self.session.granularity != Granularity::Datagram {
            return Err(format!("{name}: stream requires UDP datagram granularity"));
        }
        // The runtime can choose any source IP of the backend's family.
        // Summarize each family once, even when all 64 backends use it.
        let mut present = [false; 2];
        let mut loopback = [false; 2];
        for ip in &self.session.source_ips {
            let family = usize::from(ip.is_ipv6());
            present[family] = true;
            loopback[family] |= ip.is_loopback();
        }
        for backend in &self.backends {
            let addr = backend.endpoint.address();
            let family = usize::from(addr.is_ipv6());
            if !present[family] {
                return Err(format!(
                    "{name}: session.source_ips has no matching family for {addr}"
                ));
            }
            if !addr.ip().is_loopback() && loopback[family] {
                return Err(format!(
                    "{name}: session.source_ips needs non-loopback local addresses for {addr}"
                ));
            }
        }
        Ok(())
    }
}

// A selection tracks every attempted backend in one bit mask.
fn validate_backends(name: &str, listen: SocketAddr, backends: &[Backend]) -> Result<(), String> {
    validate_ip(listen).map_err(|e| format!("{name}: listener {listen}: {e}"))?;
    if !(1..=u64::BITS as usize).contains(&backends.len()) {
        return Err(format!("{name}: expected 1..=64 backends"));
    }
    let mut seen = HashSet::with_capacity(backends.len());
    for backend in backends {
        let address = backend.endpoint.address();
        if !seen.insert(address) {
            return Err(format!("{name}: duplicate backend {address}"));
        }
        if listen == address
            || (listen.ip().is_unspecified()
                && listen.is_ipv4() == address.is_ipv4()
                && listen.port() == address.port()
                && address.ip().is_loopback())
        {
            return Err(format!(
                "{name}: backend {address} points to its own listener"
            ));
        }
    }
    Ok(())
}

fn validate_ip(addr: SocketAddr) -> Result<(), &'static str> {
    if addr.ip().is_multicast() || matches!(addr.ip(), IpAddr::V4(ip) if ip.is_broadcast()) {
        return Err("multicast and broadcast addresses are unsupported");
    }
    if let SocketAddr::V6(v6) = addr {
        if v6.ip().to_ipv4_mapped().is_some() {
            return Err("use a native IPv4 address");
        }
        if v6.ip().is_unicast_link_local() != (v6.scope_id() != 0) {
            return Err("a nonzero scope ID is required only for link-local IPv6");
        }
    }
    Ok(())
}

// Preserve the interface index for link-local addresses.
fn host(mut addr: SocketAddr) -> SocketAddr {
    addr.set_port(0);
    addr
}

// Topologically remove listeners that cannot be reached from another
// remaining listener. Include every possible retry, without recursion or
// probing host interfaces. Remote peers may legitimately share a port.
fn reject_cycles<'a>(
    protocol: &str,
    routes: impl Iterator<Item = (SocketAddr, &'a [Backend])>,
    local: &HashSet<SocketAddr>,
) -> Result<(), String> {
    let routes: Vec<_> = routes.collect();
    if routes.is_empty() {
        return Ok(());
    }
    let index: HashMap<_, _> = routes
        .iter()
        .enumerate()
        .map(|(i, &(addr, _))| (addr, i))
        .collect();
    let successors = |i: usize| {
        routes[i].1.iter().filter_map(|backend| {
            let addr = backend.endpoint.address();
            index.get(&addr).copied().or_else(|| {
                if !addr.ip().is_loopback() && !local.contains(&host(addr)) {
                    return None;
                }
                let any = if addr.is_ipv4() {
                    IpAddr::V4(Ipv4Addr::UNSPECIFIED)
                } else {
                    IpAddr::V6(Ipv6Addr::UNSPECIFIED)
                };
                index.get(&SocketAddr::new(any, addr.port())).copied()
            })
        })
    };
    let mut incoming = vec![0usize; routes.len()];
    for i in 0..routes.len() {
        for target in successors(i) {
            incoming[target] += 1;
        }
    }
    let mut ready: Vec<_> = (0..routes.len()).filter(|&i| incoming[i] == 0).collect();
    while let Some(i) = ready.pop() {
        for target in successors(i) {
            incoming[target] -= 1;
            if incoming[target] == 0 {
                ready.push(target);
            }
        }
    }
    if incoming.iter().any(|&n| n != 0) {
        return Err(format!(
            "{protocol} forwarding cycle between local stream listeners"
        ));
    }
    Ok(())
}
