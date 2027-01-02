//! Opt-in ordinary UDP sessions. The module supplies application semantics.
//! The runtime alone owns reception, session storage and connected sockets.
use crate::{
    config::Config,
    memory::ZoneSpec,
    module::{Registry, UdpPolicy, UdpReceivePlan},
};
use serde::{Deserialize, Serialize};
use std::net::{IpAddr, SocketAddr};
#[cfg(any(target_os = "linux", windows, test))]
use std::sync::atomic::{AtomicU64, Ordering};

#[cfg(any(windows, test))]
pub(crate) mod forward;
mod request;
#[cfg(any(windows, test))]
pub(crate) mod route;
pub use request::*;
#[cfg(test)]
mod tests;

/// Return the previous value without advancing beyond the last usable sequence.
#[cfg(any(target_os = "linux", windows, test))]
pub(crate) fn fetch_increment_below(
    counter: &AtomicU64,
    limit: u64,
    success: Ordering,
    failure: Ordering,
) -> Option<u64> {
    let mut current = counter.load(failure);
    while current < limit {
        match counter.compare_exchange_weak(current, current + 1, success, failure) {
            Ok(previous) => return Some(previous),
            Err(actual) => current = actual,
        }
    }
    None
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Granularity {
    /// Every datagram received after cutover is handled by the new worker.
    #[default]
    Datagram,
    /// The module identifies request boundaries and saves correlation decisions.
    Request,
    /// Reserved for modules retaining an entire session on its original owner.
    Session,
}

/// Fixed for the lifetime of a master's mapping. Use disjoint source pools.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ManagedUdp {
    pub receive_queues: usize,
    pub owner_partitions: usize,
    pub max_sessions: usize,
    pub idle_timeout_ms: u64,
    pub extension_bytes: usize,
    pub source_ips: Vec<IpAddr>,
    pub source_port_first: u16,
    pub source_port_last: u16,
    pub reuse_hold_ms: u64,
    pub granularity: Granularity,
    /// Application-defined wire format of the fixed-size session extension.
    pub schema: u64,
    pub max_receivers: usize,
    pub forward_descriptors_per_lane: usize,
    /// Windows small, medium and large shared buffers per receiver.
    pub blocks_per_receiver: [usize; 3],
    pub handoff_timeout_ms: u64,
    pub max_pending: usize,
    /// Buffer additional new flows per partition between the survey and
    /// stopping ingress. Each possible source pool gets this entire bound.
    pub lease_tail_burst_per_partition: usize,
    /// Minimum standby endpoints per source IP and partition. None selects
    /// one if the configured pool has spare capacity above max_sessions.
    pub lease_min_per_pool: Option<usize>,
    /// Hard limit on delivered and pending endpoint promises per worker,
    /// aggregated over all partitions, address families and listeners.
    pub max_unused_leases_per_worker: usize,
}

impl Default for ManagedUdp {
    fn default() -> Self {
        Self {
            receive_queues: if cfg!(windows) { 1 } else { 8 },
            owner_partitions: 8,
            max_sessions: 4096,
            idle_timeout_ms: 60000,
            extension_bytes: 0,
            source_ips: vec![IpAddr::V4(std::net::Ipv4Addr::LOCALHOST)],
            source_port_first: 10000,
            source_port_last: 29999,
            reuse_hold_ms: 120000,
            granularity: Granularity::Datagram,
            schema: 0,
            max_receivers: 8,
            forward_descriptors_per_lane: 160,
            blocks_per_receiver: [160, 16, 7],
            handoff_timeout_ms: 500,
            max_pending: 1024,
            lease_tail_burst_per_partition: usize::from(cfg!(windows)),
            lease_min_per_pool: None,
            max_unused_leases_per_worker: 1024,
        }
    }
}

impl ManagedUdp {
    pub(crate) fn candidate_floor(&self) -> usize {
        self.lease_min_per_pool.unwrap_or_else(|| {
            usize::from(
                self.endpoints().saturating_sub(self.max_sessions)
                    >= self.source_ips.len() * self.owner_partitions,
            )
        })
    }

    fn validate_leases(&self, workers: usize) -> Result<(), String> {
        let floor = self.candidate_floor();
        let burst = self.lease_tail_burst_per_partition;
        let quota = self.max_unused_leases_per_worker;
        let per_worker = self.owner_partitions.div_ceil(workers.max(1));
        if !(1..=4096).contains(&quota)
            || burst > self.max_sessions / self.owner_partitions
            || floor.max(burst) > quota / self.source_ips.len() / per_worker
            || floor.saturating_add(burst) > self.ports() / self.owner_partitions
        {
            return Err("insufficient per-pool managed UDP handoff leases or worker quota".into());
        }
        Ok(())
    }
    pub fn receive_queues(&self) -> usize {
        self.receive_queues
    }
    pub(crate) fn handler(
        &self,
        module: &dyn crate::module::Module,
        config: &Config,
        listener: &str,
    ) -> Result<Box<dyn Handler>, String> {
        let handler = module.udp_handler(config, listener)?;
        if handler.request_schema()
            != (self.granularity == Granularity::Request).then_some(self.schema)
        {
            return Err(format!(
                "incompatible managed UDP request schema on {}::{listener}",
                module.name()
            ));
        }
        let limit = handler.max_operations();
        if limit > self.max_pending || (limit != 0 && self.granularity != Granularity::Request) {
            return Err(format!(
                "invalid UDP operation capacity on {}::{listener}",
                module.name()
            ));
        }
        Ok(handler)
    }
    pub fn compatible(&self, next: &Self) -> bool {
        self == next
    }
    pub fn conflicts(&self, addr: SocketAddr) -> bool {
        let listener = addr.ip().to_canonical();
        (self.source_port_first..=self.source_port_last).contains(&addr.port())
            && self.source_ips.iter().any(|ip| {
                *ip == listener || (listener.is_unspecified() && listener.is_ipv4() == ip.is_ipv4())
            })
    }
    pub(crate) fn ports(&self) -> usize {
        usize::from(self.source_port_last - self.source_port_first) + 1
    }
    pub(crate) fn endpoints(&self) -> usize {
        self.ports() * self.source_ips.len()
    }
    pub(crate) fn stride(&self) -> usize {
        // Ownership, endpoint, last activity and immutable claim ID. Only
        // request-aware handlers need the version and two extension images.
        4 + usize::from(self.extension_bytes != 0) + 2 * self.extension_bytes.div_ceil(8)
    }
    pub(crate) fn state_bytes(&self) -> Option<usize> {
        let ports = usize::from(self.source_port_last.checked_sub(self.source_port_first)?) + 1;
        let endpoints = ports.checked_mul(self.source_ips.len())?;
        let slots = self.max_sessions.div_ceil(64);
        // Leave the Windows deletion filter directly after the slot data.
        // The two slot bitmaps and endpoint bitmap are shared by all workers.
        self.max_sessions
            .checked_mul(self.stride())?
            .checked_add(16 + if cfg!(windows) { 1025 } else { 0 })?
            .checked_add(endpoints)?
            .checked_add(2 * slots)?
            .checked_add(endpoints.div_ceil(64))?
            .checked_mul(8)
            .filter(|&bytes| bytes <= isize::MAX as usize)
    }
    pub(crate) fn state_zone(&self, key: &str) -> Option<ZoneSpec> {
        // Equal byte lengths need not put the first slot at the same offset.
        // The master also checks the exact source-pool order before reload.
        let shape = (u64::from(u32::try_from(self.max_sessions).ok()?) << 32)
            | u64::from(u32::try_from(self.extension_bytes).ok()?);
        Some(
            ZoneSpec::atomic(key, self.state_bytes()?)
                .schema(2, self.schema)
                .parameter(shape),
        )
    }
    pub fn validate(&self, config: &Config) -> Result<(), String> {
        if !(1..=4096).contains(&self.owner_partitions)
            || self.receive_queues
                != if cfg!(windows) {
                    1
                } else {
                    self.owner_partitions
                }
            || (cfg!(windows)
                && (!(1..=256).contains(&self.max_receivers)
                    || config.process.workers > self.max_receivers))
        {
            return Err("invalid managed UDP receive queues, receivers or owner partitions".into());
        }
        if self.source_port_first == 0
            || self.source_port_first > self.source_port_last
            || self.source_ips.is_empty()
            || self.source_ips.len() > 4096
            || self.source_ips.iter().any(|ip| {
                ip.is_unspecified()
                    || ip.is_multicast()
                    || matches!(ip, IpAddr::V4(v) if v.is_broadcast())
                    // Source IPs carry no interface scope for link-local IPv6.
                    || matches!(ip, IpAddr::V6(v) if v.to_ipv4_mapped().is_some()
                        || v.segments()[0] & 0xffc0 == 0xfe80)
            })
            || self
                .source_ips
                .iter()
                .collect::<std::collections::BTreeSet<_>>()
                .len()
                != self.source_ips.len()
            || self.max_sessions == 0
            || self.max_sessions > self.endpoints()
        {
            return Err("invalid managed UDP source pool or insufficient endpoints".into());
        }
        if !(1..=86_400_000).contains(&self.idle_timeout_ms)
            || !(1..=86_400_000).contains(&self.reuse_hold_ms)
            || !(1..=60_000).contains(&self.handoff_timeout_ms)
            || !(1..=65536).contains(&self.max_pending)
        {
            return Err("invalid managed UDP timeout or pending limit".into());
        }
        match self.granularity {
            Granularity::Datagram if self.extension_bytes == 0 && self.schema == 0 => {}
            Granularity::Request
                if (1..=4096).contains(&self.extension_bytes) && self.schema != 0 => {}
            _ => return Err("invalid managed UDP granularity, extension size or schema".into()),
        }
        self.state_bytes().ok_or("UDP mapping overflow")?;
        self.validate_leases(config.process.workers)?;
        #[cfg(windows)]
        self.forward().zone("forward").map_err(|e| e.to_string())?;
        Ok(())
    }
    #[cfg(any(windows, test))]
    pub(crate) fn forward(&self) -> forward::Plan {
        forward::Plan {
            max_receivers: self.max_receivers,
            partitions: self.owner_partitions,
            descriptors: self.forward_descriptors_per_lane,
            blocks: self.blocks_per_receiver,
        }
    }
}

pub(crate) fn name(addr: SocketAddr) -> String {
    format!("@maia.udp/{}", addr.to_string().replace(':', "_"))
}
// Reader zero always owns ceil(Q / W) partitions of each listener.
// Candidates and old readers are different processes. Use two totals so
// a large tail on A and large standby floor on B are counted accurately.
#[derive(Default)]
struct LeaseTotals {
    tail: usize,
    standby: usize,
    quota: Option<usize>,
}
impl LeaseTotals {
    fn include(&mut self, p: &ManagedUdp, workers: usize) -> Result<(), String> {
        let rows = p
            .owner_partitions
            .div_ceil(workers.max(1))
            .saturating_mul(p.source_ips.len());
        self.tail = self
            .tail
            .saturating_add(rows.saturating_mul(p.lease_tail_burst_per_partition));
        self.standby = self
            .standby
            .saturating_add(rows.saturating_mul(p.candidate_floor()));
        let quota = self
            .quota
            .unwrap_or(usize::MAX)
            .min(p.max_unused_leases_per_worker);
        self.quota = Some(quota);
        if self.tail.max(self.standby) > quota {
            return Err("aggregate managed UDP lease quota exceeded across listeners".into());
        }
        Ok(())
    }
}
pub(crate) fn zones(
    registry: &Registry,
    config: &Config,
    zones: &mut Vec<ZoneSpec>,
) -> Result<(), String> {
    let mut pools = Vec::new();
    let mut leases = LeaseTotals::default();
    let mut plans = registry.udp_receive_plan(config)?;
    plans.sort_unstable_by_key(|(binding, _)| binding.address);
    for (binding, policy) in plans {
        let UdpReceivePlan::Plain(UdpPolicy::Managed(p)) = policy else {
            continue;
        };
        // Configuration checks must reject incompatible application
        // contracts before opening listeners or disturbing an old generation.
        let module = registry
            .modules()
            .iter()
            .find(|m| m.name() == binding.module)
            .ok_or("unknown managed UDP module")?;
        p.handler(module.as_ref(), config, &binding.name)?;
        leases.include(&p, config.process.workers)?;
        pools.extend(
            p.source_ips
                .iter()
                .map(|&ip| (ip, p.source_port_first, p.source_port_last)),
        );
        let key = name(binding.address);
        zones.push(p.state_zone(&key).ok_or("UDP mapping overflow")?);
        #[cfg(windows)]
        zones.push(
            p.forward()
                .zone(&format!("{key}/forward"))
                .map_err(|e| e.to_string())?,
        );
    }
    pools.sort_unstable();
    if pools
        .windows(2)
        .any(|pair| pair[0].0 == pair[1].0 && pair[0].2 >= pair[1].1)
    {
        return Err("overlapping managed UDP source pools".into());
    }
    Ok(())
}

/// Immutable transport identity. Generation identifies the current handler.
#[derive(Clone, Copy, Debug)]
pub struct Flow {
    pub id: u64,
    pub generation: u64,
    pub client: SocketAddr,
    pub local: SocketAddr,
    pub backend: SocketAddr,
    pub source: SocketAddr,
    pub partition: usize,
}

/// Synchronous worker-local callbacks. Only the supplied state bytes migrate.
/// Return a valid packet length to forward, or None to withhold the datagram.
/// A request handler must persist framing and correlation before returning.
pub trait Handler: Send {
    /// Request an independent reinstall of a locally owned logical partition.
    /// Called on the event loop. Return each request once, without blocking.
    /// The supervisor can decline a request during handoff or under pressure.
    fn poll_partition_repair(&mut self) -> Option<usize> {
        None
    }
    fn upstream(&mut self, client: SocketAddr, local: SocketAddr) -> Option<SocketAddr>;
    /// Called when an individual local record is removed, including during
    /// a partition reinstall. Discard any private bookkeeping for this ID.
    /// Dropping the entire handler does not notify each remaining record.
    fn on_remove(&mut self, _id: u64) {}

    /// A connected socket reported a peer-specific network error. Local
    /// resource pressure and client-facing errors do not trigger this hook.
    fn on_backend_error(&mut self, _flow: &Flow) {}

    fn request_schema(&self) -> Option<u64> {
        None
    }
    /// Maximum number of simultaneous private operations per worker and
    /// listener. Nonzero requires Request and must fit the plan's max_pending.
    fn max_operations(&self) -> usize {
        0
    }

    /// Called for Request mode only. Existing handlers need not override it.
    /// Reserve application state here, before returning Send or Defer.
    fn on_request(&mut self, request: Request<'_>) -> RequestAction {
        let Request {
            flow,
            direction,
            state,
            packet,
            len,
            ..
        } = request;
        match direction {
            Direction::ToUpstream => self.on_client(flow, state, packet, len),
            Direction::ToClient => self.on_upstream(flow, state, packet, len),
        }
        .map_or(RequestAction::Handled, RequestAction::Forward)
    }

    /// Return None for an absent or invalidated slot. Read only the supplied
    /// extension. The worker checks the stamp again before completion and retry.
    fn request_version(&self, _flow: &Flow, _state: &[u8], _slot: u32) -> Option<RequestVersion> {
        None
    }

    /// Submit at most once. Return false only if nothing was started. The
    /// borrowed packet is the input datagram as left by on_request.
    fn start_operation(
        &mut self,
        _op: Operation,
        _flow: &Flow,
        _state: &[u8],
        _packet: &[u8],
    ) -> bool {
        false
    }

    /// Nonblocking. Return a ready token once. The result must remain available
    /// until complete_operation or discard_operation is called for that token.
    fn poll_operation(&mut self) -> Option<Operation> {
        None
    }

    /// Merge a ready result into fresh state. Keep the same request key and
    /// incarnation until on_send_result if returning a packet length. Write
    /// every output byte, because the scratch packet may hold unrelated data.
    fn complete_operation(
        &mut self,
        _op: Operation,
        _flow: &Flow,
        _state: &mut [u8],
        _packet: &mut [u8],
    ) -> Option<usize> {
        None
    }

    /// Release a terminal result whose deadline or request version no longer
    /// matches. This must not restart the operation or repeat its effects.
    fn discard_operation(&mut self, _op: Operation, _reason: CancelReason) {}

    /// Cancel unfinished work. Return true only when cancellation is final.
    /// Otherwise the operation blocks handoff until poll_operation reports its
    /// terminal completion. Detached is the last chance to release all local
    /// resources, including any cancellation awaiting confirmation.
    fn cancel_operation(&mut self, _op: Operation, _reason: CancelReason) -> bool {
        false
    }

    /// Update the reserved association after a terminal send attempt. A stale
    /// request is never given mutable access to its replacement's state.
    fn on_send_result(
        &mut self,
        _op: Operation,
        _flow: &Flow,
        _state: &mut [u8],
        _result: SendResult,
    ) {
    }

    fn on_client(
        &mut self,
        _flow: &Flow,
        _state: &mut [u8],
        _packet: &mut [u8],
        len: usize,
    ) -> Option<usize> {
        Some(len)
    }
    fn on_upstream(
        &mut self,
        _flow: &Flow,
        _state: &mut [u8],
        _packet: &mut [u8],
        len: usize,
    ) -> Option<usize> {
        Some(len)
    }
}

/// A worker-local, connected datagram socket with an ephemeral source port.
/// This handle is for independent outbound exchanges such as health checks.
/// It has no listener, session custody or handoff, and never waits for I/O.
pub struct ConnectedDatagram(std::net::UdpSocket);

impl super::Connector {
    pub fn connect_datagram(
        &self,
        peer: super::RemoteEndpoint,
    ) -> std::io::Result<ConnectedDatagram> {
        let address = peer.address();
        let any = if address.is_ipv4() {
            IpAddr::V4(std::net::Ipv4Addr::UNSPECIFIED)
        } else {
            IpAddr::V6(std::net::Ipv6Addr::UNSPECIFIED)
        };
        let socket = std::net::UdpSocket::bind(SocketAddr::new(any, 0))?;
        socket.set_nonblocking(true)?;
        socket.connect(address)?;
        Ok(ConnectedDatagram(socket))
    }
}

impl ConnectedDatagram {
    pub fn send(&self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.send(bytes)
    }

    pub fn recv(&self, bytes: &mut [u8]) -> std::io::Result<usize> {
        self.0.recv(bytes)
    }
}
