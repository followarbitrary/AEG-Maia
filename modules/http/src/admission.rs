//! One set of limits across all HTTP listeners and workers of the same master.
mod shared;
mod table;

use crate::{Handler, Header, HttpConfig, HttpContext};
use aeg_maia::memory::SharedMemory;
use aeg_maia::net::TlsHandshakeInfo;
use aeg_maia::net::proxy_protocol::{ProxyEndpoints, Version as ProxyVersion};
use shared::Shared;
pub(crate) use shared::{capacity, region};
use std::collections::BTreeMap;
use std::hash::RandomState;
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::task::Poll;
use std::time::Instant;

// A pending HTTP/1 proxy exchange typically retains a few hundred bytes.
// A trusted peer can also park a small head while awaiting IP admission.
// A static file needs room for a 1 KiB read alongside the request and reply
// headers. Even at max_connections, slack
// is bounded to 1/64 of the budget for proxies and 1/16 for static sites.
const SMALL_HTTP1_CHARGE: usize = 512;
pub(crate) const STATIC_HTTP1_CHARGE: usize = 2048;

pub(super) fn can_reuse_http1(config: &HttpConfig) -> bool {
    config.supports("v1")
        && config.max_buffer_bytes / config.max_connections.max(1) >= MIN_AVERAGE_BUDGET
}

// Reserve one small burst of QUIC transport growth. Allow the same
// amount of shrink before refunding, at most 1/4 of the budget at capacity.
const QUIC_HEADROOM: usize = 4096;
const MIN_AVERAGE_BUDGET: usize = 32 * 1024;
// Leave a write quantum free for the stream lease when Flows::tick
// lends rx/tx storage to the application before polling it.
const MIN_SPARE_BUFFER: usize = aeg_maia::net::quic::WRITE_QUANTUM;

/// For quota counters only. No other data is published by the update.
/// Recheck the budget after a race, using atomics available on Rust 1.85.
pub(crate) fn try_update_count(
    count: &AtomicUsize,
    update: impl Fn(usize) -> Option<usize>,
) -> Option<()> {
    let mut current = count.load(Relaxed);
    loop {
        let next = update(current)?;
        match count.compare_exchange_weak(current, next, Relaxed, Relaxed) {
            Ok(_) => return Some(()),
            Err(observed) => current = observed,
        }
    }
}

#[derive(Default)]
pub(crate) struct Refusals {
    pub(crate) busy: u64,
    pub(crate) buffer: u64,
    pub(crate) h1_deferred: u64,
    pub(crate) h2_deferred: u64,
    pub(crate) h3_deferred: u64,
}

impl Refusals {
    pub(crate) fn deferred(&self) -> bool {
        self.h1_deferred != 0 || self.h2_deferred != 0 || self.h3_deferred != 0
    }
}

pub(crate) enum StreamAdmission {
    Immediate,
    Http2 { can_defer: bool },
    Http3,
}

/// The reservation never ran. Only a caller retaining the original input
/// and bounding the number of later attempts may opt into deferral.
pub(crate) struct Deferred;

#[derive(Clone, Copy)]
pub(crate) enum Transport {
    Tcp { http1_only: bool, tls: bool },
    Quic,
}

impl Transport {
    pub(crate) fn plain_http1(self) -> bool {
        matches!(
            self,
            Self::Tcp {
                http1_only: true,
                tls: false
            }
        )
    }
}

pub(crate) struct Admission {
    usage: Arc<Mutex<Shared>>,
    rejected: u64,
}

/// Best-effort headroom for optional allocations, excluding all existing
/// charges. A lease must still reserve the chosen capacity before retaining it.
pub(crate) struct BufferHint(Arc<Mutex<Shared>>);

/// A single charge for the worker's multiplexed origin connections. Only
/// the physical transport owns these buffers, including between sessions.
pub(crate) struct UpstreamBuffers {
    usage: Arc<Mutex<Shared>>,
    id: usize,
    total: Mutex<usize>,
}

impl UpstreamBuffers {
    pub(crate) fn resize(&self, old: usize, new: usize) -> bool {
        if old == new {
            return true;
        }
        let mut total = self.total.lock().unwrap_or_else(|e| e.into_inner());
        let Some(next) = (*total - old).checked_add(new) else {
            return false;
        };
        if !self
            .usage
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(self.id, *total, next)
        {
            return false;
        }
        *total = next;
        true
    }
}

impl Drop for UpstreamBuffers {
    fn drop(&mut self) {
        self.usage
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .release(self.id, true);
    }
}

impl BufferHint {
    pub(crate) fn upstream_buffers(&self) -> Option<Arc<UpstreamBuffers>> {
        let id = self
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .upstream_buffers()?;
        Some(Arc::new(UpstreamBuffers {
            usage: self.0.clone(),
            id,
            total: Mutex::new(0),
        }))
    }

    pub(crate) fn free_bytes(&self) -> usize {
        self.0.try_lock().map_or(0, |mut usage| usage.free_bytes())
    }
}

/// Owned by a TCP or QUIC connection, or by one multiplexed request stream.
/// Every exit path (failed registration, timeout, drain, peer reset) releases it.
pub(crate) struct Lease {
    usage: Arc<Mutex<Shared>>,
    // One-based shared record index.
    id: usize,
    pub(crate) peer_addr: SocketAddr,
    pub(crate) tcp: Option<Arc<crate::TcpMetadata>>,
    // Only the parent TCP lease retires the private upstream pool.
    pool_owner: Option<std::sync::Weak<crate::ExchangeContext>>,
    trusted_proxy: bool,
    // A trusted proxy returns its IP reservation after a single HTTP exchange.
    admitted_head: bool,
    // Preserve the requested identity for logging even when admission fails.
    request_ip: Option<IpAddr>,
    charged: usize,
    reuse_limit: usize,
    prepaid_head: bool,
    quic_headroom: bool,
    // Only direct H3 children that never needed a buffer reservation.
    clean_h3: bool,
}

impl HttpContext {
    /// Shared head processing for all HTTP versions. Validation sees the request
    /// ID but no transport metadata. Attach the addresses and TLS snapshot before
    /// handing the request to a body consumer or logging a rejection.
    pub(crate) fn admit(
        &mut self,
        config: &HttpConfig,
        mut lease: Option<&mut Lease>,
        tls: Option<Arc<TlsHandshakeInfo>>,
        handler: &dyn Handler,
        upload: bool,
        worker: Option<&crate::ExchangeContext>,
    ) -> Result<(), u16> {
        let result = lease
            .as_deref_mut()
            .map_or(Ok(()), |lease| lease.admit_head(config, &self.headers));
        self.finish_admission(result, lease.as_deref(), tls, handler, upload, worker)
    }

    // HTTP/1 can postpone the IP reservation, never a callback below it.
    pub(crate) fn finish_admission(
        &mut self,
        result: Result<(), u16>,
        lease: Option<&Lease>,
        tls: Option<Arc<TlsHandshakeInfo>>,
        handler: &dyn Handler,
        upload: bool,
        worker: Option<&crate::ExchangeContext>,
    ) -> Result<(), u16> {
        let phases = worker.map(|w| &w.phases).filter(|p| p.extended(&self.uri));
        self.pending_tls = tls;
        let result = result.and_then(|()| {
            if upload && phases.is_none() {
                self.prepare_upload(handler)
            } else {
                Ok(())
            }
        });
        if let Some(lease) = lease {
            lease.attach(&mut self.request);
        }
        self.request.tls = self.pending_tls.take();
        if let Some(engine) = phases {
            engine.observe(self);
            result?;
            self.run_phases(engine, handler, upload)
        } else {
            result
        }
    }
}

impl Admission {
    #[cfg(target_os = "linux")]
    pub(crate) fn accept_budget(&self, local: usize, workers: usize, budget: usize) -> usize {
        if workers <= 1 || budget == 0 {
            return budget;
        }
        // A whole batch can overshoot our share even when we start below
        // it. Only catch up to the observed share. Other generations may
        // inflate that estimate. Contention still allows one accept.
        self.usage
            .try_lock()
            .ok()
            .and_then(|mut shared| shared.active_connections())
            .map_or(1, |total| {
                let share = total.div_ceil(workers);
                if local > total / workers {
                    0
                } else {
                    (share - local).clamp(1, budget)
                }
            })
    }

    pub(crate) fn buffer_hint(&self) -> BufferHint {
        BufferHint(self.usage.clone())
    }

    #[cfg(test)]
    pub(crate) fn new(buffer_bytes: usize) -> Self {
        Self::with_usage(Shared::fixture(buffer_bytes))
    }

    #[cfg(test)]
    pub(crate) fn set_fixture_busy(&self, busy: bool) {
        self.usage.lock().unwrap().fixture_busy = busy;
    }

    pub(crate) fn shared(
        memory: Arc<SharedMemory>,
        config: &HttpConfig,
        capacity: usize,
        hash: RandomState,
        slot: usize,
        incarnation: u64,
    ) -> Result<Self, String> {
        let shared = Shared::new(memory, config, capacity, hash, slot, incarnation)?;
        Ok(Self::with_usage(shared))
    }

    fn with_usage(usage: Shared) -> Self {
        Self {
            usage: Arc::new(Mutex::new(usage)),
            rejected: 0,
        }
    }

    pub(crate) fn flush(
        &self,
        reaped: Arc<BTreeMap<usize, u64>>,
    ) -> Result<Option<Refusals>, String> {
        self.begin_turn(reaped, 0)
    }

    pub(crate) fn begin_turn(
        &self,
        reaped: Arc<BTreeMap<usize, u64>>,
        h3_workers: usize,
    ) -> Result<Option<Refusals>, String> {
        self.usage
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .flush(reaped, h3_workers)
    }

    #[cfg(test)]
    pub(crate) fn acquire(&self, peer_addr: SocketAddr, config: &HttpConfig) -> Option<Lease> {
        let group = config.listener_groups().next().unwrap();
        // Fixtures also use this helper to occupy ordinary connection
        // slots alongside unvalidated QUIC handshakes.
        let transport = Transport::Tcp {
            http1_only: group.tcp_mode() == Some(crate::TcpMode::Http1),
            tls: group.tls.is_some(),
        };
        self.acquire_transport(peer_addr, config, transport)
    }

    pub(crate) fn acquire_quic(&self, peer_addr: SocketAddr, config: &HttpConfig) -> Option<Lease> {
        self.acquire_transport(peer_addr, config, Transport::Quic)
    }

    pub(crate) fn acquire_transport(
        &self,
        peer_addr: SocketAddr,
        config: &HttpConfig,
        transport: Transport,
    ) -> Option<Lease> {
        self.reserve_transport(peer_addr, config, transport, false)
    }

    /// An incomplete PROXY header occupies a connection and bounded buffer
    /// capacity, but has no client identity to trust or charge yet.
    pub(crate) fn reserve_transport(
        &self,
        peer_addr: SocketAddr,
        config: &HttpConfig,
        transport: Transport,
        pending_proxy: bool,
    ) -> Option<Lease> {
        let ip = peer_addr.ip().to_canonical();
        let trusted_proxy = !pending_proxy && config.is_trusted_proxy(ip);
        let http1 = matches!(
            transport,
            Transport::Tcp {
                http1_only: true,
                ..
            }
        );
        let (id, charged) = self
            .usage
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .acquire(
                (!pending_proxy && !trusted_proxy).then_some(ip),
                if pending_proxy {
                    0
                } else {
                    config.connection_limit_for(ip)
                },
                config.max_connections,
                transport,
                http1 && trusted_proxy && can_reuse_http1(config),
            )?;
        let mut lease = Lease {
            usage: self.usage.clone(),
            peer_addr,
            tcp: None,
            pool_owner: None,
            id,
            trusted_proxy,
            admitted_head: false,
            request_ip: None,
            charged,
            reuse_limit: 0,
            prepaid_head: false,
            clean_h3: false,
            quic_headroom: matches!(transport, Transport::Quic)
                && config.max_buffer_bytes / config.max_connections.max(1) >= MIN_AVERAGE_BUDGET,
        };
        if http1 {
            lease.selected_http1(config);
        }
        if pending_proxy && !lease.retain(aeg_maia::net::proxy_protocol::MAX_V2_BYTES) {
            return None;
        }
        Some(lease)
    }

    /// The first rejection is visible immediately. Subsequent warnings aggregate
    /// all intervening rejections without formatting a message on the hot path.
    pub(crate) fn rejection_warning(&mut self, now: Instant) -> Option<u64> {
        self.rejection_batch(now, 1)
    }

    pub(crate) fn rejection_batch(&mut self, now: Instant, count: u64) -> Option<u64> {
        if count == 0 {
            return None;
        }
        self.rejected = self.rejected.saturating_add(count);
        let warning = self
            .usage
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .warning(now, self.rejected)?;
        self.rejected = 0;
        warning
    }
}

impl Lease {
    pub(crate) fn attach(&self, request: &mut crate::Request) {
        request.peer_addr = Some(self.peer_addr);
        request.tcp = self.tcp.clone();
        request.client_ip = Some(self.client_ip());
    }

    /// Keep the wire identity separate from per-request XFF resolution.
    pub(crate) fn set_transport(
        &mut self,
        version: Option<ProxyVersion>,
        endpoints: Option<ProxyEndpoints>,
        pool: Option<&Arc<crate::ExchangeContext>>,
    ) {
        let mut transport = crate::ProxyTransport::new(version, endpoints);
        let tcp = Arc::make_mut(self.tcp.get_or_insert_with(Default::default));
        transport.socket_endpoints = tcp.local_addr.map(|destination| ProxyEndpoints {
            source: self.peer_addr,
            destination,
        });
        if let Some(pair) = endpoints {
            self.peer_addr = pair.source;
            tcp.local_addr = Some(pair.destination);
        }
        tcp.proxy_transport = Some(Arc::new(transport));
        self.pool_owner = pool.map(Arc::downgrade);
    }

    /// Called once after the header has been consumed and addresses replaced.
    pub(crate) fn admit_proxy_peer(&mut self, config: &HttpConfig) -> bool {
        if !self.retain(0) {
            return false;
        }
        let ip = self.peer_addr.ip().to_canonical();
        self.trusted_proxy = config.is_trusted_proxy(ip);
        // A direct client keeps its IP slot on the parent for the entire
        // connection. A trusted hop is charged at each validated request head.
        self.trusted_proxy
            || self
                .usage
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .admit_head(self.id, ip, config.connection_limit_for(ip), false)
                .unwrap_or(false)
    }

    // Mixed TCP listeners defer this optimization until the codec is known.
    // HTTP/2 and multiplexed stream leases never use this HTTP/1 policy.
    pub(crate) fn selected_http1(&mut self, config: &HttpConfig) {
        if can_reuse_http1(config) {
            self.reuse_limit = self.charged.max(SMALL_HTTP1_CHARGE);
        }
    }

    pub(crate) fn address_validated(&mut self) {
        self.usage
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .validated(self.id);
    }

    /// A validated path changes the connection and future stream leases.
    /// Existing streams keep their original peer and any forwarded IP charge.
    pub(crate) fn migrate_quic(&mut self, peer: SocketAddr, config: &HttpConfig) -> bool {
        let ip = peer.ip().to_canonical();
        if ip != self.peer_addr.ip().to_canonical() {
            // Preserve how every stream on this connection interprets XFF.
            if config.is_trusted_proxy(ip) != self.trusted_proxy {
                return false;
            }
            if !self.trusted_proxy
                && !self
                    .usage
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .migrate(self.id, ip, config.connection_limit_for(ip))
            {
                return false;
            }
        }
        self.peer_addr = peer;
        true
    }

    /// Direct clients hold their IP charge on the connection. A proxy can
    /// hold several independent client IPs concurrently on the same socket.
    pub(crate) fn for_stream(&self) -> Option<Self> {
        self.try_for_stream(StreamAdmission::Immediate)
            .ok()
            .flatten()
    }

    pub(crate) fn try_for_stream(&self, policy: StreamAdmission) -> Result<Option<Self>, Deferred> {
        let clean_h3 =
            self.quic_headroom && !self.trusted_proxy && matches!(policy, StreamAdmission::Http3);
        let id = self
            .usage
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .stream(self.id, policy, clean_h3)?;
        Ok(id.map(|(id, charged)| Self {
            usage: self.usage.clone(),
            peer_addr: self.peer_addr,
            tcp: self.tcp.clone(),
            pool_owner: None,
            id,
            trusted_proxy: self.trusted_proxy,
            admitted_head: false,
            request_ip: None,
            charged,
            reuse_limit: 0,
            prepaid_head: charged != 0,
            quic_headroom: false,
            clean_h3,
        }))
    }

    /// Run exactly once per validated head, before accepting any body data.
    pub(crate) fn admit_head(
        &mut self,
        config: &HttpConfig,
        headers: &[Header],
    ) -> Result<(), u16> {
        match self.poll_admit_head(config, headers, false) {
            Poll::Ready(result) => result,
            Poll::Pending => unreachable!("immediate head admission"),
        }
    }

    pub(crate) fn poll_admit_head(
        &mut self,
        config: &HttpConfig,
        headers: &[Header],
        can_defer: bool,
    ) -> Poll<Result<(), u16>> {
        if !self.trusted_proxy {
            return Poll::Ready(Ok(()));
        }
        let ip = config
            .forwarded_client_ip(headers)
            .map_err(|_| 400u16)?
            .unwrap_or_else(|| self.peer_addr.ip().to_canonical());
        self.request_ip = Some(ip);
        debug_assert!(!self.admitted_head);
        let Ok(admitted) = self
            .usage
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .admit_head(self.id, ip, config.connection_limit_for(ip), can_defer)
        else {
            return Poll::Pending;
        };
        self.admitted_head = admitted;
        Poll::Ready(if admitted { Ok(()) } else { Err(503) })
    }

    /// A pooled proxy may reuse this connection for any client. Keep the TCP
    /// lease and its buffer charge, but return the slot after the response flush.
    pub(crate) fn finish_request(&mut self) {
        if !self.trusted_proxy {
            return;
        }
        self.request_ip = None;
        if std::mem::take(&mut self.admitted_head) {
            self.usage
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .release(self.id, false);
        }
    }

    /// Before a valid head (including malformed pipelined requests), report
    /// only the socket address, never a prior request's forwarded identity.
    pub(crate) fn client_ip(&self) -> IpAddr {
        self.request_ip
            .unwrap_or_else(|| self.peer_addr.ip().to_canonical())
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    pub(crate) fn has_static_credit(&self) -> bool {
        self.reuse_limit == STATIC_HTTP1_CHARGE && self.charged == STATIC_HTTP1_CHARGE
    }

    /// A per-turn hint. Recheck the actual capacity atomically in retain()
    /// before keeping any buffers across turns, even if another worker grew.
    pub(crate) fn buffer_limit(&self) -> usize {
        self.usage
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .available(self.id, self.charged)
    }

    /// Unlike buffer_limit(), only credit already held by this lease.
    pub(crate) fn covers(&self, bytes: usize) -> bool {
        bytes <= self.charged
    }

    // QUIC repeatedly moves bytes between stream buffers and recovery
    // queues. Reuse only the credit already paid for by this connection.
    pub(crate) fn retain_quic(&mut self, bytes: usize) -> bool {
        if !self.quic_headroom || bytes == 0 {
            return self.retain(bytes);
        }
        if bytes == self.charged {
            return true;
        }
        if bytes < self.charged {
            // An unavailable hint doesn't require giving up paid credit.
            // Sample once, including when refunds are pending on this worker.
            let free = self
                .usage
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .sample_free_bytes();
            if free.is_some_and(|n| n < MIN_SPARE_BUFFER) {
                return self.retain(bytes);
            }
            // Keep one burst paid for even after a large refund. Otherwise
            // the next small ACK or STREAM frame needs the lock again.
            return self.charged - bytes <= 2 * QUIC_HEADROOM || self.retain(bytes + QUIC_HEADROOM);
        }
        let mut usage = self.usage.lock().unwrap_or_else(|e| e.into_inner());
        let Some(charged) = usage.grow(self.id, bytes, QUIC_HEADROOM) else {
            return false;
        };
        self.charged = charged;
        true
    }

    pub(crate) fn retain(&mut self, bytes: usize) -> bool {
        // Never extend local credit past the shared record. A full release
        // and a shrink from a large allocation must go back to the table.
        if self.charged == bytes
            || (bytes != 0 && bytes < self.charged && self.charged <= self.reuse_limit)
        {
            return true;
        }
        // An oversized exchange may have outgrown the original prepayment.
        // Keep only paid credit for the next head, never on full release.
        let bytes = if self.trusted_proxy && self.reuse_limit != 0 && bytes != 0 {
            bytes.max(self.charged.min(SMALL_HTTP1_CHARGE))
        } else {
            bytes
        };
        let mut usage = self.usage.lock().unwrap_or_else(|e| e.into_inner());
        // A short HTTP/2 exchange often shrinks twice (decoded head, then
        // response) before releasing its buffers in the very same turn.
        // Reuse only the original slot prepayment while space is plentiful.
        if self.prepaid_head
            && bytes != 0
            && bytes < self.charged
            && usage.free_bytes() >= MIN_SPARE_BUFFER
        {
            return true;
        }
        if !usage.retain(self.id, self.charged, bytes) {
            return false;
        }
        self.clean_h3 = false;
        self.prepaid_head = false;
        self.charged = bytes;
        true
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        if let Some(worker) = self.pool_owner.as_ref().and_then(std::sync::Weak::upgrade) {
            if let Some(transport) = self.tcp.as_ref().and_then(|t| t.proxy_transport.as_ref()) {
                worker.close_downstream(transport);
            }
        }
        let mut usage = self.usage.lock().unwrap_or_else(|e| e.into_inner());
        if !self.clean_h3 || !usage.recycle_h3(self.id) {
            usage.release(self.id, true);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn count_update_rechecks_the_limit_after_contention() {
        let used = AtomicUsize::new(0);
        let result = try_update_count(&used, |n| {
            if n == 0 {
                // A competing reservation takes the last slot before our CAS.
                used.fetch_add(1, Relaxed);
            }
            (n < 1).then_some(n + 1)
        });
        assert!(result.is_none());
        assert_eq!(used.load(Relaxed), 1);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn accept_hint_limits_batches_to_the_remaining_share_even_on_contention() {
        let admission = Admission::new(1024);
        let config = HttpConfig {
            max_connections_per_ip: 0,
            ..Default::default()
        };
        let mut leases: Vec<_> = (0..32)
            .map(|_| {
                admission
                    .acquire("192.0.2.1:1".parse().unwrap(), &config)
                    .unwrap()
            })
            .collect();
        assert_eq!(admission.accept_budget(0, 4, 16), 8);
        assert_eq!(admission.accept_budget(0, 4, 4), 4);
        assert_eq!(admission.accept_budget(6, 4, 16), 2);
        assert_eq!(admission.accept_budget(8, 4, 16), 1);
        assert_eq!(admission.accept_budget(13, 4, 16), 0);
        assert_eq!(admission.accept_budget(9, 4, 1), 0);
        assert_eq!(admission.accept_budget(32, 1, 16), 16);
        leases.truncate(31);
        assert_eq!(admission.accept_budget(8, 4, 16), 0);
        assert_eq!(admission.accept_budget(7, 4, 16), 1);
        leases.truncate(24);
        assert_eq!(admission.accept_budget(6, 4, 16), 1);
        let _locked = admission.usage.lock().unwrap();
        assert_eq!(admission.accept_budget(12, 4, 16), 1);
        assert_eq!(admission.accept_budget(0, 4, 16), 1);
    }

    #[test]
    fn mixed_tcp_quic_and_stream_charges_remain_exact_before_http1_selection() {
        let config = HttpConfig {
            versions: Some(vec!["v1".into(), "v2".into(), "v3".into()]),
            max_connections: 8,
            max_buffer_bytes: 256 * 1024,
            ..Default::default()
        };
        let admission = Admission::new(config.max_buffer_bytes);
        let peer = "192.0.2.15:443".parse().unwrap();
        let mut tcp = admission.acquire(peer, &config).unwrap();
        let mut stream = tcp.for_stream().unwrap();
        let mut quic = admission.acquire_quic(peer, &config).unwrap();
        for lease in [&mut tcp, &mut stream, &mut quic] {
            assert!(lease.retain(286));
            assert!(lease.retain(40));
            assert_eq!(
                admission.buffer_hint().free_bytes(),
                config.max_buffer_bytes - 40
            );
            assert!(lease.retain(0));
        }
    }

    #[test]
    fn quic_transport_small_budgets_remain_byte_exact() {
        use aeg_maia::net::quic::Budget;
        let config = HttpConfig {
            version: "v3".into(),
            max_connections: 4,
            max_buffer_bytes: 128 * 1024 - 1,
            ..Default::default()
        };
        let admission = Admission::new(config.max_buffer_bytes);
        let peer = "192.0.2.15:443".parse().unwrap();
        let mut quic = admission.acquire_quic(peer, &config).unwrap();
        for bytes in [8192, 8191, 0] {
            assert!(Budget::retain(&mut quic, bytes));
            assert_eq!(
                admission.buffer_hint().free_bytes(),
                config.max_buffer_bytes - bytes
            );
        }
    }

    #[test]
    fn mixed_transports_share_total_capacity_but_only_quic_uses_handshake_slots() {
        let admission = Admission::new(1024);
        let config = HttpConfig {
            versions: Some(vec!["v1".into(), "v2".into(), "v3".into()]),
            max_connections: 2,
            ..Default::default()
        };
        let peer = "192.0.2.15:443".parse().unwrap();
        let first = admission.acquire_quic(peer, &config).unwrap();
        assert!(admission.acquire_quic(peer, &config).is_none());
        let tcp = admission.acquire(peer, &config).unwrap();
        assert!(admission.acquire(peer, &config).is_none());
        drop(first);
        let quic = admission.acquire_quic(peer, &config).unwrap();
        assert!(admission.acquire(peer, &config).is_none());
        drop((quic, tcp));
        let a = admission.acquire(peer, &config).unwrap();
        let b = admission.acquire(peer, &config).unwrap();
        assert!(admission.acquire_quic(peer, &config).is_none());
        drop((a, b));
    }

    #[test]
    fn unvalidated_quic_handshakes_share_a_subquota_until_verified_or_dropped() {
        use aeg_maia::net::quic::Budget;
        let admission = Admission::new(1024);
        let mut config = HttpConfig {
            version: "v3".into(),
            max_connections: 2,
            ..Default::default()
        };
        let peer = "192.0.2.15:443".parse().unwrap();
        let mut first = admission.acquire_quic(peer, &config).unwrap();
        assert!(admission.acquire_quic(peer, &config).is_none());
        first.validated();
        let pending = admission.acquire_quic(peer, &config).unwrap();
        assert!(admission.acquire_quic(peer, &config).is_none());
        drop(pending);
        assert!(admission.acquire_quic(peer, &config).is_some());
        drop(first);
        config.max_connections = 1;
        assert!(admission.acquire_quic(peer, &config).is_some());
    }

    #[test]
    fn admission_counts_ips_without_ports_and_returns_all_resources_on_drop() {
        let admission = Admission::new(1024);
        let config = HttpConfig {
            max_connections_per_ip: 1,
            ..HttpConfig::default()
        };
        let a = "192.0.2.1:1".parse().unwrap();
        let mut first = admission.acquire(a, &config).unwrap();
        assert!(
            admission
                .acquire("192.0.2.1:2".parse().unwrap(), &config)
                .is_none()
        );
        assert!(
            admission
                .acquire("[::ffff:192.0.2.1]:3".parse().unwrap(), &config)
                .is_none()
        );
        let unlimited = HttpConfig {
            max_connections_per_ip: 0,
            ..HttpConfig::default()
        };
        assert!(admission.acquire(a, &unlimited).is_some());
        let mut other = admission
            .acquire("[::1]:1".parse().unwrap(), &config)
            .unwrap();
        assert!(first.retain(768));
        assert_eq!(other.buffer_limit(), 256);
        assert!(!other.retain(257));
        assert!(other.retain(256));
        assert_eq!(first.buffer_limit(), 768);
        assert!(first.retain(512));
        assert_eq!(other.buffer_limit(), 512);
        drop(first);
        assert_eq!(other.buffer_limit(), 1024);
        assert!(admission.acquire(a, &config).is_some());
        drop(other);
        let one = HttpConfig {
            max_connections: 1,
            ..config
        };
        assert!(admission.acquire(a, &one).is_some());
    }

    #[test]
    fn streams_charge_independent_ip_and_buffer_leases_without_returning_tcp_slots() {
        let admission = Admission::new(1024);
        let config = HttpConfig {
            version: "v2".into(),
            max_connections: 1,
            max_connections_per_ip: 1,
            trusted_proxies: vec!["10.0.0.1".parse().unwrap()],
            ..HttpConfig::default()
        };
        let peer = "10.0.0.1:80".parse().unwrap();
        let headers = [Header {
            name: "X-Forwarded-For".into(),
            value: "192.0.2.1".into(),
        }];
        let mut tcp = admission.acquire(peer, &config).unwrap();
        let mut a = tcp.for_stream().unwrap();
        let mut b = tcp.for_stream().unwrap();
        assert!(a.for_stream().is_none());
        a.admit_head(&config, &headers).unwrap();
        assert_eq!(b.admit_head(&config, &headers), Err(503));
        assert!(tcp.retain(128));
        assert!(a.retain(768));
        assert!(!b.retain(129));
        assert!(b.retain(128));
        drop(a);
        b.admit_head(&config, &headers).unwrap();
        assert_eq!(b.buffer_limit(), 896);
        drop(b);
        assert!(admission.acquire(peer, &config).is_none());
        assert_eq!(tcp.buffer_limit(), 1024);
        drop(tcp);
        assert!(admission.acquire(peer, &config).is_some());
    }

    #[test]
    fn quic_rejection_batches_share_the_tcp_warning_interval() {
        let mut admission = Admission::new(1024);
        let now = Instant::now();
        assert_eq!(admission.rejection_batch(now, 0), None);
        assert_eq!(admission.rejection_batch(now, 7), Some(7));
        assert_eq!(admission.rejection_warning(now), None);
        assert_eq!(admission.rejection_batch(now, 9), None);
        let next = now + Duration::from_secs(1);
        assert_eq!(admission.rejection_batch(next, 0), None);
        assert_eq!(admission.rejection_batch(next, 3), Some(13));
    }

    #[test]
    fn rejections_produce_at_most_one_aggregate_warning_per_second() {
        let mut admission = Admission::new(1024);
        let now = Instant::now();
        assert_eq!(admission.rejection_warning(now), Some(1));
        for millis in 1..1000 {
            assert_eq!(
                admission.rejection_warning(now + Duration::from_millis(millis)),
                None
            );
        }
        assert_eq!(
            admission.rejection_warning(now + Duration::from_secs(1)),
            Some(1000)
        );
    }
}

#[cfg(test)]
mod proxy_protocol_tests {
    use super::*;
    const TCP: Transport = Transport::Tcp {
        http1_only: false,
        tls: false,
    };

    #[test]
    fn proxy_protocol_charges_header_then_advertised_peer_and_inherits_across_streams() {
        let admission = Admission::new(8192);
        let config = HttpConfig {
            max_connections_per_ip: 1,
            ..Default::default()
        };
        let physical = "10.0.0.1:1234".parse().unwrap();
        let local = "192.0.2.100:8080".parse().unwrap();
        let endpoints = ProxyEndpoints {
            source: "203.0.113.42:4567".parse().unwrap(),
            destination: "203.0.113.99:80".parse().unwrap(),
        };
        let mut first = admission
            .reserve_transport(physical, &config, TCP, true)
            .unwrap();
        let mut second = admission
            .reserve_transport(physical, &config, TCP, true)
            .unwrap();
        assert!(
            admission
                .reserve_transport(physical, &config, TCP, true)
                .is_none()
        );
        first.tcp = Some(Arc::new(crate::TcpMetadata {
            local_addr: Some(local),
            ..Default::default()
        }));
        first.set_transport(Some(ProxyVersion::V1), Some(endpoints), None);
        assert!(first.admit_proxy_peer(&config));
        let mut stream = first.for_stream().unwrap();
        stream.admit_head(&config, &[]).unwrap();
        let mut request = crate::v1::parser::parse_request(
            b"GET / HTTP/1.1\r\nHost: edge.test\r\n\r\n",
            crate::v1::parser::ParseLimits {
                max_header_bytes: 1024,
                max_body_bytes: 0,
            },
        )
        .unwrap()
        .unwrap()
        .request;
        stream.attach(&mut request);
        assert_eq!(request.peer_addr, Some(endpoints.source));
        assert_eq!(request.local_addr(), Some(endpoints.destination));
        assert_eq!(request.transport_peer_addr(), Some(physical));
        assert_eq!(request.transport_local_addr(), Some(local));
        assert_eq!(request.client_ip, Some(endpoints.source.ip()));
        second.set_transport(Some(ProxyVersion::V2), Some(endpoints), None);
        assert!(!second.admit_proxy_peer(&config));
        drop(second);
        drop(stream);
        assert!(admission.acquire(endpoints.source, &config).is_none());
        drop(first);
        assert!(admission.acquire(endpoints.source, &config).is_some());
    }

    #[test]
    fn proxy_protocol_only_uses_the_replaced_source_for_xff() {
        let config = HttpConfig {
            trusted_proxies: vec!["10.1.1.1".parse().unwrap()],
            ..Default::default()
        };
        let admission = Admission::new(16384);
        for (peer, source, expected) in [
            ("10.1.1.1:1234", "203.0.113.9:123", "203.0.113.9"),
            ("203.0.113.9:1234", "10.1.1.1:123", "192.0.2.5"),
        ] {
            let mut lease = admission
                .reserve_transport(peer.parse().unwrap(), &config, TCP, true)
                .unwrap();
            lease.set_transport(
                Some(ProxyVersion::V2),
                Some(ProxyEndpoints {
                    source: source.parse().unwrap(),
                    destination: "10.0.0.2:443".parse().unwrap(),
                }),
                None,
            );
            assert!(lease.admit_proxy_peer(&config));
            lease
                .admit_head(
                    &config,
                    &[Header {
                        name: "X-Forwarded-For".into(),
                        value: "192.0.2.5".into(),
                    }],
                )
                .unwrap();
            assert_eq!(lease.client_ip(), expected.parse::<IpAddr>().unwrap());
        }
    }
}
