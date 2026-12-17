//! One set of limits across all HTTP listeners and workers of a generation.
mod shared;
mod table;

use crate::{Header, HttpConfig};
use aeg_maia::memory::SharedMemory;
use shared::Shared;
pub(crate) use shared::region;
use std::collections::{BTreeMap, HashMap};
use std::hash::RandomState;
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

pub(crate) struct Admission {
    usage: Arc<Mutex<Usage>>,
    last_warning: Option<Instant>,
    rejected: u64,
}

enum Usage {
    Local(Local),
    Shared(Shared),
}

struct Local {
    connections: usize,
    by_ip: HashMap<IpAddr, usize>,
    remaining: usize,
}

impl Local {
    fn reserve_ip(&mut self, ip: IpAddr, limit: usize) -> bool {
        if limit == 0 {
            return true;
        }
        let count = self.by_ip.entry(ip).or_default();
        if *count >= limit {
            return false;
        }
        *count += 1;
        true
    }

    fn release_ip(&mut self, ip: IpAddr) {
        if let Some(count) = self.by_ip.get_mut(&ip) {
            *count -= 1;
            if *count == 0 {
                self.by_ip.remove(&ip);
            }
        }
    }
}

/// Owned by the HTTP connection, including during TLS setup and shutdown.
/// Every exit path (failed registration, timeout, drain, peer reset) releases it.
pub(crate) struct Lease {
    usage: Arc<Mutex<Usage>>,
    // One-based shared record index. Zero denotes a local lease.
    id: usize,
    pub(crate) peer_addr: SocketAddr,
    trusted_proxy: bool,
    // Held for the TCP connection on direct peers, or a single HTTP exchange on proxies.
    counted_ip: Option<IpAddr>,
    // Preserve the requested identity for logging even when admission fails.
    request_ip: Option<IpAddr>,
    charged: usize,
}

impl Admission {
    pub(crate) fn new(buffer_bytes: usize) -> Self {
        Self::with_usage(Usage::Local(Local {
            connections: 0,
            by_ip: HashMap::new(),
            remaining: buffer_bytes,
        }))
    }

    pub(crate) fn shared(
        memory: Arc<SharedMemory>,
        config: &HttpConfig,
        workers: usize,
        hash: RandomState,
        slot: usize,
        incarnation: u64,
    ) -> Result<Self, String> {
        let shared = Shared::new(memory, config, workers, hash, slot, incarnation)?;
        Ok(Self::with_usage(Usage::Shared(shared)))
    }

    fn with_usage(usage: Usage) -> Self {
        Self {
            usage: Arc::new(Mutex::new(usage)),
            last_warning: None,
            rejected: 0,
        }
    }

    pub(crate) fn flush(&self, reaped: Arc<BTreeMap<usize, u64>>) -> Result<(), String> {
        if let Usage::Shared(shared) = &mut *self.usage.lock().unwrap_or_else(|e| e.into_inner()) {
            shared.flush(reaped)?;
        }
        Ok(())
    }

    pub(crate) fn acquire(&self, peer_addr: SocketAddr, config: &HttpConfig) -> Option<Lease> {
        let ip = peer_addr.ip().to_canonical();
        // Pooled proxies reserve TCP capacity here and IP capacity at each head.
        let trusted_proxy = config.is_trusted_proxy(ip);
        let limit = if trusted_proxy {
            0
        } else {
            config.connection_limit_for(ip)
        };
        let id = match &mut *self.usage.lock().unwrap_or_else(|e| e.into_inner()) {
            Usage::Local(local) => {
                if local.connections >= config.max_connections || !local.reserve_ip(ip, limit) {
                    return None;
                }
                local.connections += 1;
                0
            }
            Usage::Shared(shared) => shared.acquire(ip, limit)?,
        };
        Some(Lease {
            usage: self.usage.clone(),
            peer_addr,
            id,
            trusted_proxy,
            counted_ip: (limit != 0).then_some(ip),
            request_ip: None,
            charged: 0,
        })
    }

    /// The first rejection is visible immediately. Subsequent warnings aggregate
    /// all intervening rejections without formatting a message on the hot path.
    pub(crate) fn rejection_warning(&mut self, now: Instant) -> Option<u64> {
        self.rejected = self.rejected.saturating_add(1);
        if let Usage::Shared(shared) = &mut *self.usage.lock().unwrap_or_else(|e| e.into_inner()) {
            let warning = shared.warning(now, self.rejected)?;
            self.rejected = 0;
            return warning;
        }
        if self
            .last_warning
            .is_some_and(|last| now.saturating_duration_since(last) < Duration::from_secs(1))
        {
            return None;
        }
        self.last_warning = Some(now);
        Some(std::mem::take(&mut self.rejected))
    }
}

impl Lease {
    fn reserve_ip(&mut self, ip: IpAddr, config: &HttpConfig) -> bool {
        debug_assert!(self.counted_ip.is_none());
        let limit = config.connection_limit_for(ip);
        if limit == 0 {
            return true;
        }
        let admitted = match &mut *self.usage.lock().unwrap_or_else(|e| e.into_inner()) {
            Usage::Local(local) => local.reserve_ip(ip, limit),
            Usage::Shared(shared) => shared.admit_head(self.id, ip, limit),
        };
        self.counted_ip = admitted.then_some(ip);
        admitted
    }

    /// Run exactly once per validated head, before accepting any body data.
    pub(crate) fn admit_head(
        &mut self,
        config: &HttpConfig,
        headers: &[Header],
    ) -> Result<(), u16> {
        if !self.trusted_proxy {
            return Ok(());
        }
        let ip = config
            .forwarded_client_ip(headers)
            .map_err(|_| 400u16)?
            .unwrap_or_else(|| self.peer_addr.ip().to_canonical());
        self.request_ip = Some(ip);
        if !self.reserve_ip(ip, config) {
            return Err(503);
        }
        Ok(())
    }

    /// A pooled proxy may reuse this connection for any client. Keep the TCP
    /// lease and its buffer charge, but return the slot after the response flush.
    pub(crate) fn finish_request(&mut self) {
        if !self.trusted_proxy {
            return;
        }
        self.request_ip = None;
        if let Some(ip) = self.counted_ip.take() {
            match &mut *self.usage.lock().unwrap_or_else(|e| e.into_inner()) {
                Usage::Local(local) => local.release_ip(ip),
                Usage::Shared(shared) => shared.release(self.id, false),
            }
        }
    }

    /// Before a valid head (including malformed pipelined requests), report
    /// only the socket address, never a prior request's forwarded identity.
    pub(crate) fn client_ip(&self) -> IpAddr {
        self.request_ip
            .unwrap_or_else(|| self.peer_addr.ip().to_canonical())
    }

    /// A per-turn hint. Recheck the actual capacity atomically in retain()
    /// before keeping any buffers across turns, even if another worker grew.
    pub(crate) fn buffer_limit(&self) -> usize {
        match &mut *self.usage.lock().unwrap_or_else(|e| e.into_inner()) {
            Usage::Local(local) => local.remaining + self.charged,
            Usage::Shared(shared) => shared.available(self.id),
        }
    }

    pub(crate) fn retain(&mut self, bytes: usize) -> bool {
        if self.charged == bytes {
            return true;
        }
        match &mut *self.usage.lock().unwrap_or_else(|e| e.into_inner()) {
            Usage::Local(local) => {
                let Some(remaining) = (local.remaining + self.charged).checked_sub(bytes) else {
                    return false;
                };
                local.remaining = remaining;
            }
            Usage::Shared(shared) => {
                if !shared.retain(self.id, self.charged, bytes) {
                    return false;
                }
            }
        }
        self.charged = bytes;
        true
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        match &mut *self.usage.lock().unwrap_or_else(|e| e.into_inner()) {
            Usage::Local(local) => {
                local.remaining += self.charged;
                local.connections -= 1;
                if let Some(ip) = self.counted_ip {
                    local.release_ip(ip);
                }
            }
            Usage::Shared(shared) => shared.release(self.id, true),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
        assert!(
            matches!(&*admission.usage.lock().unwrap(), Usage::Local(local) if local.by_ip.is_empty() && local.connections == 0)
        );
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
