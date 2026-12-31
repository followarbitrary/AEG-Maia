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
    collections::HashSet,
    net::{IpAddr, SocketAddr},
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
        if address.ip().is_multicast()
            || matches!(address.ip(), IpAddr::V4(ip) if ip.is_broadcast())
            || matches!(address.ip(), IpAddr::V6(ip) if ip.to_ipv4_mapped().is_some())
        {
            return Err(format!(
                "backend {address} needs a unicast IPv4 or IPv6 address"
            ));
        }
        let endpoint =
            RemoteEndpoint::new(address).map_err(|e| format!("backend {address}: {e}"))?;
        Ok(Self { endpoint, weight })
    }
}

#[derive(Clone, Copy)]
pub(crate) struct TcpOptions {
    pub max_connections: usize,
    pub buffer_bytes: usize,
    pub connect_timeout_ms: u64,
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
            max_connections: self.max_connections,
            buffer_bytes: self.buffer_bytes,
            connect_timeout_ms: self.connect_timeout_ms,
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
            if !(1024..=65536).contains(&route.buffer_bytes) {
                return Err(format!("{name}: buffer_bytes must be in 1024..=65536"));
            }
            for (field, timeout) in [
                ("connect_timeout_ms", route.connect_timeout_ms),
                ("idle_timeout_ms", route.idle_timeout_ms),
            ] {
                if !(1..=MAX_TIMEOUT_MS).contains(&timeout) {
                    return Err(format!("{name}: {field} must be in 1..={MAX_TIMEOUT_MS}"));
                }
            }
        }
        for route in &settings.udp {
            route.validate()?;
            for backend in &route.backends {
                let addr = backend.endpoint.address();
                if let Some(owner) = settings
                    .udp
                    .iter()
                    .find(|other| other.session.conflicts(addr))
                {
                    return Err(format!(
                        "{}: UDP backend {addr} overlaps the source pool of {}",
                        route.name, owner.name
                    ));
                }
            }
        }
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
        for backend in &self.backends {
            let addr = backend.endpoint.address();
            let mut sources = self
                .session
                .source_ips
                .iter()
                .filter(|ip| ip.is_ipv4() == addr.is_ipv4())
                .peekable();
            if sources.peek().is_none() {
                return Err(format!(
                    "{name}: session.source_ips has no matching family for {addr}"
                ));
            }
            // The runtime can choose any source pool in that address family.
            if !addr.ip().is_loopback() && sources.any(IpAddr::is_loopback) {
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
