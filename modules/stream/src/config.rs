//! Pure configuration. No address resolution or socket creation on the master.
use aeg_maia::{
    config::{Config, MAX_TIMEOUT_MS},
    net::{
        RemoteEndpoint,
        tls::{ClientTlsPolicy, normalize_server_name},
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
    IpHash,
    ConsistentHash,
}

#[derive(Deserialize)]
#[serde(untagged, deny_unknown_fields)]
enum Address {
    Plain(String),
    Weighted {
        address: String,
        #[serde(default = "unit_weight")]
        weight: u16,
    },
}

fn unit_weight() -> u16 {
    1
}

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub(crate) enum Target {
    Numeric(RemoteEndpoint),
    Dns(String, u16),
}

#[derive(Clone, Debug, Deserialize)]
#[serde(try_from = "Address")]
pub(crate) struct Backend {
    pub target: Target,
    pub weight: u16,
}

impl Backend {
    pub fn host(&self) -> Option<&str> {
        match &self.target {
            Target::Numeric(_) => None,
            Target::Dns(host, _) => Some(host),
        }
    }

    pub fn address(&self) -> Option<SocketAddr> {
        match self.target {
            Target::Numeric(endpoint) => Some(endpoint.address()),
            Target::Dns(..) => None,
        }
    }
}

impl std::fmt::Display for Backend {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.target {
            Target::Numeric(endpoint) => write!(f, "{}", endpoint.address()),
            Target::Dns(host, port) => write!(f, "{host}:{port}"),
        }
    }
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
        let target = if let Ok(addr) = address.parse::<SocketAddr>() {
            validate_ip(addr).map_err(|e| format!("backend {addr}: {e}"))?;
            Target::Numeric(RemoteEndpoint::new(addr).map_err(|e| format!("backend {addr}: {e}"))?)
        } else {
            let invalid = || format!("backend {address:?} requires a DNS name or IP and port");
            let (host, port) = address.rsplit_once(':').ok_or_else(invalid)?;
            if !port.bytes().all(|b| b.is_ascii_digit()) {
                return Err(invalid());
            }
            let port = port
                .parse::<u16>()
                .ok()
                .filter(|&p| p != 0)
                .ok_or_else(invalid)?;
            let name = normalize_server_name(host.strip_suffix('.').unwrap_or(host))
                .map_err(|_| invalid())?;
            // Preserve absolute DNS names, including the trailing dot, for getaddrinfo.
            Target::Dns(
                if host.ends_with('.') {
                    format!("{name}.")
                } else {
                    name
                },
                port,
            )
        };
        Ok(Self { target, weight })
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct Health {
    pub max_fails: u32,
    pub fail_timeout_ms: u64,
    pub interval_ms: u64,
    pub timeout_ms: u64,
    pub rise: u32,
    pub fall: u32,
}

impl Default for Health {
    fn default() -> Self {
        Self {
            max_fails: 1,
            fail_timeout_ms: 10_000,
            interval_ms: 0,
            timeout_ms: 1_000,
            rise: 1,
            fall: 2,
        }
    }
}

impl Health {
    fn validate(self, name: &str) -> Result<(), String> {
        if !(1..=MAX_TIMEOUT_MS).contains(&self.fail_timeout_ms)
            || !(1..=MAX_TIMEOUT_MS).contains(&self.timeout_ms)
            || self.interval_ms > MAX_TIMEOUT_MS
            || self.rise == 0
            || self.fall == 0
        {
            return Err(format!(
                "{name}: invalid health timeout, interval, rise or fall"
            ));
        }
        Ok(())
    }
}

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct UdpHealth {
    #[serde(flatten)]
    pub params: Health,
    pub send: String,
    pub expect: String,
}

pub(crate) const MAX_BUFFER_BYTES: usize = 65536;

#[derive(Clone, Copy)]
pub(crate) struct TcpOptions {
    pub wildcard_port: Option<u16>,
    pub max_connections: usize,
    pub upload_rate: u64,
    pub download_rate: u64,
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
    #[serde(default)]
    pub health: Health,
    #[serde(default)]
    pub max_connections_per_ip: u32,
    #[serde(default)]
    pub upload_rate: u64,
    #[serde(default)]
    pub download_rate: u64,
    #[serde(default)]
    pub sni_routes: BTreeMap<String, Vec<Backend>>,
    #[serde(default)]
    pub proxy_protocol: bool,
    #[serde(default)]
    pub trusted_proxies: Vec<IpAddr>,
    #[serde(default)]
    pub send_proxy_protocol: crate::transport::SendProxy,
    #[serde(default)]
    pub tls: Option<crate::transport::ServerTls>,
    #[serde(default)]
    pub upstream_tls: Option<ClientTlsPolicy>,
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
            upload_rate: self.upload_rate,
            download_rate: self.download_rate,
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
    #[serde(default)]
    pub health: UdpHealth,
    #[serde(default)]
    pub upload_rate: u64,
    #[serde(default)]
    pub download_rate: u64,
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
        let mut settings: Self = value
            .clone()
            .try_into()
            .map_err(|e| format!("stream configuration: {e}"))?;
        for route in &mut settings.tcp {
            let name = &route.name;
            validate_backends(name, route.listen, &route.backends)?;
            for (pattern, backends) in std::mem::take(&mut route.sni_routes) {
                let key = if let Some(suffix) = pattern.strip_prefix("*.") {
                    if !suffix.contains('.') || pattern.len() > 253 {
                        return Err(format!("{name}: invalid SNI wildcard {pattern:?}"));
                    }
                    format!("*.{}", normalize_server_name(suffix)?)
                } else {
                    normalize_server_name(&pattern)?
                };
                validate_backends(name, route.listen, &backends)?;
                if route.sni_routes.insert(key, backends).is_some() {
                    return Err(format!("{name}: duplicate SNI route {pattern:?}"));
                }
            }
            route.health.validate(name)?;
            crate::transport::validate(route)?;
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
                let Some(addr) = backend.address() else {
                    continue;
                };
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
        let tcp = settings.tcp.iter().map(|r| {
            (
                r.listen,
                r.backends
                    .iter()
                    .chain(r.sni_routes.values().flatten())
                    .filter_map(Backend::address)
                    .collect::<Vec<_>>(),
            )
        });
        let udp = settings.udp.iter().map(|r| {
            (
                r.listen,
                r.backends
                    .iter()
                    .filter_map(Backend::address)
                    .collect::<Vec<_>>(),
            )
        });
        for addr in settings
            .tcp
            .iter()
            .map(|r| r.listen)
            .chain(settings.udp.iter().map(|r| r.listen))
        {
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

#[derive(Default)]
pub(crate) struct Families {
    present: [bool; 2],
    loopback: [bool; 2],
}

impl Families {
    pub fn new(ips: &[IpAddr]) -> Self {
        let mut families = Self::default();
        for &ip in ips {
            let i = usize::from(ip.is_ipv6());
            families.present[i] = true;
            families.loopback[i] |= ip.is_loopback();
        }
        families
    }

    pub fn allows(&self, addr: SocketAddr) -> bool {
        let i = usize::from(addr.is_ipv6());
        self.present[i] && (addr.ip().is_loopback() || !self.loopback[i])
    }
}

impl UdpRoute {
    fn validate(&self) -> Result<(), String> {
        let name = &self.name;
        validate_backends(name, self.listen, &self.backends)?;
        if self.balance == Balance::LeastConn {
            return Err(format!("{name}: least_conn requires TCP"));
        }
        self.health.params.validate(name)?;
        if self.health.params.interval_ms != 0 {
            if !(1..=1024).contains(&self.health.send.len())
                || !(1..=1024).contains(&self.health.expect.len())
            {
                return Err(format!(
                    "{name}: active UDP health checks require send and expect (1..=1024 bytes)"
                ));
            }
        } else if !self.health.send.is_empty() || !self.health.expect.is_empty() {
            return Err(format!(
                "{name}: UDP probe payloads require health.interval_ms"
            ));
        }
        if self.session.granularity != Granularity::Datagram {
            return Err(format!("{name}: stream requires UDP datagram granularity"));
        }
        // The runtime can choose any source IP of the backend's family.
        // Summarize each family once, even when all 64 backends use it.
        let families = Families::new(&self.session.source_ips);
        for backend in &self.backends {
            let Some(addr) = backend.address() else {
                continue;
            };
            let family = usize::from(addr.is_ipv6());
            if !families.present[family] {
                return Err(format!(
                    "{name}: session.source_ips has no matching family for {addr}"
                ));
            }
            if !families.allows(addr) {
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
        if !seen.insert(&backend.target) {
            return Err(format!("{name}: duplicate backend {backend}"));
        }
        let Some(address) = backend.address() else {
            continue;
        };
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

pub(crate) fn validate_ip(addr: SocketAddr) -> Result<(), &'static str> {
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
pub(crate) fn host(mut addr: SocketAddr) -> SocketAddr {
    addr.set_port(0);
    addr
}

// Topologically remove listeners that cannot be reached from another
// remaining listener. Include every possible retry, without recursion or
// probing host interfaces. Remote peers may legitimately share a port.
fn reject_cycles(
    protocol: &str,
    routes: impl Iterator<Item = (SocketAddr, Vec<SocketAddr>)>,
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
        routes[i].1.iter().filter_map(|&addr| {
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
