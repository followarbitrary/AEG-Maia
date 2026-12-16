//! Worker-local limits shared by plaintext and TLS listeners.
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

/// Owned by the HTTP connection, including during TLS setup and shutdown.
/// Every exit path (failed registration, timeout, drain, peer reset) releases it.
pub(crate) struct Lease {
    usage: Arc<Mutex<Usage>>,
    pub(crate) peer_addr: SocketAddr,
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

    pub(crate) fn acquire(&self, peer_addr: SocketAddr, max_per_ip: usize) -> Option<Lease> {
        let mut usage = self.usage.lock().unwrap_or_else(|e| e.into_inner());
        let count = usage
            .by_ip
            .entry(peer_addr.ip().to_canonical())
            .or_default();
        if max_per_ip != 0 && *count >= max_per_ip {
            return None;
        }
        *count += 1;
        Some(Lease {
            usage: self.usage.clone(),
            peer_addr,
            charged: 0,
        })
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
        let ip = self.peer_addr.ip().to_canonical();
        if let Some(count) = usage.by_ip.get_mut(&ip) {
            *count -= 1;
            if *count == 0 {
                usage.by_ip.remove(&ip);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn admission_counts_ips_without_ports_and_returns_all_resources_on_drop() {
        let admission = Admission::new(1024);
        let a = "192.0.2.1:1".parse().unwrap();
        let mut first = admission.acquire(a, 1).unwrap();
        assert!(
            admission
                .acquire("192.0.2.1:2".parse().unwrap(), 1)
                .is_none()
        );
        assert!(
            admission
                .acquire("[::ffff:192.0.2.1]:3".parse().unwrap(), 1)
                .is_none()
        );
        assert!(admission.acquire(a, 0).is_some());
        let mut other = admission.acquire("[::1]:1".parse().unwrap(), 1).unwrap();
        assert!(first.retain(768));
        assert_eq!(other.buffer_limit(), 256);
        assert!(!other.retain(257));
        assert!(other.retain(256));
        assert_eq!(first.buffer_limit(), 768);
        assert!(first.retain(512));
        assert_eq!(other.buffer_limit(), 512);
        drop(first);
        assert_eq!(other.buffer_limit(), 1024);
        assert!(admission.acquire(a, 1).is_some());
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
