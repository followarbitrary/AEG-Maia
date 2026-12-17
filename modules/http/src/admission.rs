//! One set of limits across all HTTP listeners and workers of the same master.
mod shared;
mod table;

use crate::{Header, HttpConfig};
use aeg_maia::memory::SharedMemory;
use shared::Shared;
pub(crate) use shared::{capacity, region};
use std::collections::BTreeMap;
use std::hash::RandomState;
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::Instant;

pub(crate) struct Admission {
    usage: Arc<Mutex<Shared>>,
    rejected: u64,
}

/// Owned by the HTTP connection, including during TLS setup and shutdown.
/// Every exit path (failed registration, timeout, drain, peer reset) releases it.
pub(crate) struct Lease {
    usage: Arc<Mutex<Shared>>,
    // One-based shared record index.
    id: usize,
    pub(crate) peer_addr: SocketAddr,
    trusted_proxy: bool,
    // A trusted proxy returns its IP reservation after a single HTTP exchange.
    admitted_head: bool,
    // Preserve the requested identity for logging even when admission fails.
    request_ip: Option<IpAddr>,
    charged: usize,
}

impl Admission {
    #[cfg(test)]
    pub(crate) fn new(buffer_bytes: usize) -> Self {
        Self::with_usage(Shared::fixture(buffer_bytes))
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

    pub(crate) fn flush(&self, reaped: Arc<BTreeMap<usize, u64>>) -> Result<(), String> {
        self.usage
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .flush(reaped)
    }

    pub(crate) fn acquire(&self, peer_addr: SocketAddr, config: &HttpConfig) -> Option<Lease> {
        let ip = peer_addr.ip().to_canonical();
        // Pooled proxies reserve TCP capacity here and IP capacity at each head.
        let trusted_proxy = config.is_trusted_proxy(ip);
        let id = self
            .usage
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .acquire(
                (!trusted_proxy).then_some(ip),
                config.connection_limit_for(ip),
                config.max_connections,
            )?;
        Some(Lease {
            usage: self.usage.clone(),
            peer_addr,
            id,
            trusted_proxy,
            admitted_head: false,
            request_ip: None,
            charged: 0,
        })
    }

    /// The first rejection is visible immediately. Subsequent warnings aggregate
    /// all intervening rejections without formatting a message on the hot path.
    pub(crate) fn rejection_warning(&mut self, now: Instant) -> Option<u64> {
        self.rejected = self.rejected.saturating_add(1);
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
        debug_assert!(!self.admitted_head);
        self.admitted_head = self
            .usage
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .admit_head(self.id, ip, config.connection_limit_for(ip));
        if !self.admitted_head {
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

    /// A per-turn hint. Recheck the actual capacity atomically in retain()
    /// before keeping any buffers across turns, even if another worker grew.
    pub(crate) fn buffer_limit(&self) -> usize {
        self.usage
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .available(self.id)
    }

    pub(crate) fn retain(&mut self, bytes: usize) -> bool {
        if self.charged == bytes {
            return true;
        }
        if !self.usage.lock().unwrap_or_else(|e| e.into_inner()).retain(
            self.id,
            self.charged,
            bytes,
        ) {
            return false;
        }
        self.charged = bytes;
        true
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        self.usage
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .release(self.id, true);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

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
