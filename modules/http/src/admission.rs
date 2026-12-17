//! Worker-local limits shared by plaintext and TLS listeners.
use crate::{Header, HttpConfig};
use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

pub(crate) struct Admission {
    usage: Arc<Mutex<Usage>>,
    last_warning: Option<Instant>,
    rejected: u64,
}

struct Usage {
    by_ip: HashMap<IpAddr, usize>,
    remaining: usize,
}

impl Usage {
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
        Self {
            usage: Arc::new(Mutex::new(Usage {
                by_ip: HashMap::new(),
                remaining: buffer_bytes,
            })),
            last_warning: None,
            rejected: 0,
        }
    }

    pub(crate) fn acquire(&self, peer_addr: SocketAddr, config: &HttpConfig) -> Option<Lease> {
        let ip = peer_addr.ip().to_canonical();
        let mut lease = Lease {
            usage: self.usage.clone(),
            peer_addr,
            trusted_proxy: config.is_trusted_proxy(ip),
            counted_ip: None,
            request_ip: None,
            charged: 0,
        };
        // A trusted proxy can pool connections for many clients. The worker's
        // global connection and buffer limits still apply before the first head.
        if !lease.trusted_proxy && !lease.reserve_ip(ip, config) {
            return None;
        }
        Some(lease)
    }

    /// The first rejection is visible immediately. Subsequent warnings aggregate
    /// all intervening rejections without formatting a message on the hot path.
    pub(crate) fn rejection_warning(&mut self, now: Instant) -> Option<u64> {
        self.rejected = self.rejected.saturating_add(1);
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
    /// A multiplexed stream owns its retained bytes and any forwarded-client
    /// quota. The parent holds the direct peer quota for the entire connection.
    pub(crate) fn stream(&self) -> Self {
        Self {
            usage: self.usage.clone(),
            peer_addr: self.peer_addr,
            trusted_proxy: self.trusted_proxy,
            counted_ip: None,
            request_ip: None,
            charged: 0,
        }
    }

    fn reserve_ip(&mut self, ip: IpAddr, config: &HttpConfig) -> bool {
        debug_assert!(self.counted_ip.is_none());
        let limit = config.connection_limit_for(ip);
        let mut usage = self.usage.lock().unwrap_or_else(|e| e.into_inner());
        let count = usage.by_ip.entry(ip).or_default();
        if limit != 0 && *count >= limit {
            return false;
        }
        *count += 1;
        self.counted_ip = Some(ip);
        true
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
            let mut usage = self.usage.lock().unwrap_or_else(|e| e.into_inner());
            usage.release_ip(ip);
        }
    }

    /// Before a valid head (including malformed pipelined requests), report
    /// only the socket address, never a prior request's forwarded identity.
    pub(crate) fn client_ip(&self) -> IpAddr {
        self.request_ip
            .unwrap_or_else(|| self.peer_addr.ip().to_canonical())
    }

    /// The worker drives one connection at a time under the module state lock.
    /// Reconcile actual retained capacities once per turn instead of per read.
    pub(crate) fn buffer_limit(&self) -> usize {
        self.usage
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remaining
            + self.charged
    }

    pub(crate) fn retain(&mut self, bytes: usize) -> bool {
        if self.charged == bytes {
            return true;
        }
        let mut usage = self.usage.lock().unwrap_or_else(|e| e.into_inner());
        let Some(remaining) = (usage.remaining + self.charged).checked_sub(bytes) else {
            return false;
        };
        usage.remaining = remaining;
        self.charged = bytes;
        true
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        let mut usage = self.usage.lock().unwrap_or_else(|e| e.into_inner());
        usage.remaining += self.charged;
        if let Some(ip) = self.counted_ip {
            usage.release_ip(ip);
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
        assert!(admission.usage.lock().unwrap().by_ip.is_empty());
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
