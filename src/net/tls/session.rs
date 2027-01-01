//! Worker/configuration-local, stateful TLS session resumption.
//! No ticket encryption keys, process-global state, timers, or callbacks.

use rustls::server::{NoServerSessionStorage, ProducesTickets, StoresServerSessions};
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Bounded session-cache policy. Even disabled policies validate all fields.
#[derive(Clone, Debug, PartialEq, Eq, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SessionPolicy {
    /// Enable stateful resumption (default true).
    pub enabled: bool,
    /// Maximum cached sessions, 1..=65536 (default 256).
    pub capacity: usize,
    /// Server-side cache TTL, 1..=604800 seconds (default 86400).
    /// This does not extend the ticket lifetime advertised by rustls: its
    /// TLS 1.3 stateful tickets currently advertise at most 86400 seconds.
    pub lifetime_secs: u64,
    /// TLS 1.3 tickets per handshake, 0..=8 (default 2).
    pub tls13_tickets: usize,
}

impl Default for SessionPolicy {
    fn default() -> Self {
        Self {
            enabled: true,
            capacity: 256,
            lifetime_secs: 86_400,
            tls13_tickets: 2,
        }
    }
}

impl SessionPolicy {
    pub fn validate(&self) -> Result<(), String> {
        if !(1..=65_536).contains(&self.capacity) {
            return Err("TLS session capacity must be in 1..=65536".into());
        }
        if !(1..=604_800).contains(&self.lifetime_secs) {
            return Err("TLS session lifetime_secs must be in 1..=604800".into());
        }
        if self.tls13_tickets > 8 {
            return Err("TLS session tls13_tickets must be in 0..=8".into());
        }
        Ok(())
    }
}

/// Replace the cache with a fresh, isolated stateful cache on every call.
/// Sharing an `Arc<ServerConfig>` shares its cache; rebuilding policy/configuration
/// must call this again, including for each worker and configuration generation.
/// Stateless tickets are explicitly disabled, including on preconfigured inputs.
/// Validation failure leaves the configuration untouched.
pub fn configure_sessions(
    config: &mut rustls::ServerConfig,
    policy: &SessionPolicy,
) -> Result<(), String> {
    configure_cache(config, policy).map(drop)
}

pub(super) fn configure_cache(
    config: &mut rustls::ServerConfig,
    policy: &SessionPolicy,
) -> Result<Option<Arc<SessionCache>>, String> {
    policy.validate()?;
    let cache = policy.enabled.then(|| {
        Arc::new(SessionCache::new(
            policy.capacity,
            Duration::from_secs(policy.lifetime_secs),
        ))
    });
    config.session_storage = match &cache {
        Some(cache) => cache.clone(),
        None => Arc::new(NoServerSessionStorage {}),
    };
    config.send_tls13_tickets = if policy.enabled {
        policy.tls13_tickets
    } else {
        0
    };
    config.ticketer = Arc::new(NoStatelessTickets);
    Ok(cache)
}

#[derive(Debug)]
struct NoStatelessTickets;
impl ProducesTickets for NoStatelessTickets {
    fn enabled(&self) -> bool {
        false
    }
    fn lifetime(&self) -> u32 {
        0
    }
    fn encrypt(&self, _: &[u8]) -> Option<Vec<u8>> {
        None
    }
    fn decrypt(&self, _: &[u8]) -> Option<Vec<u8>> {
        None
    }
}

// Exactly one order entry per cached value: replacements and take remove both
// indexes. There is no tombstone/expiration queue that can grow without bound.
struct Entry {
    key: Vec<u8>,
    value: Vec<u8>,
    inserted: Instant,
}

impl Entry {
    fn expired(&self, now: Instant, lifetime: Duration) -> bool {
        now.saturating_duration_since(self.inserted) >= lifetime
    }
}
#[derive(Default)]
struct CacheState {
    entries: BTreeMap<u64, Entry>,
    keys: HashMap<Vec<u8>, u64>,
    next: u64,
    rotations: usize,
    resume_writes: Option<Instant>,
}

impl CacheState {
    // Keep a burst of idle expirations off the next handshake's critical path.
    const EXPIRY_BATCH: usize = 16;

    fn remove(&mut self, order: u64) -> Option<Entry> {
        let entry = self.entries.remove(&order)?;
        self.keys.remove(&entry.key);
        Some(entry)
    }

    fn expire(&mut self, now: Instant, lifetime: Duration) {
        for _ in 0..Self::EXPIRY_BATCH {
            let Some((&order, entry)) = self.entries.first_key_value() else {
                break;
            };
            if !entry.expired(now, lifetime) {
                break;
            }
            self.remove(order);
        }
    }

    fn put(
        &mut self,
        key: Vec<u8>,
        value: Vec<u8>,
        now: Instant,
        capacity: usize,
        lifetime: Duration,
    ) -> bool {
        if self.rotations != 0 || self.resume_writes.is_some_and(|until| now < until) {
            return false;
        }
        self.expire(now, lifetime);
        if let Some(&order) = self.keys.get(&key) {
            self.remove(order);
        }
        while self.entries.len() >= capacity {
            let order = *self
                .entries
                .first_key_value()
                .expect("nonempty bounded cache")
                .0;
            self.remove(order);
        }
        // Practically unreachable; preserve ordering even after u64::MAX puts.
        if self.next == u64::MAX {
            let entries = std::mem::take(&mut self.entries);
            self.keys.clear();
            for (order, (_, entry)) in entries.into_iter().enumerate() {
                self.keys.insert(entry.key.clone(), order as u64);
                self.entries.insert(order as u64, entry);
            }
            self.next = self.entries.len() as u64;
        }
        let order = self.next;
        self.next += 1;
        self.keys.insert(key.clone(), order);
        self.entries.insert(
            order,
            Entry {
                key,
                value,
                inserted: now,
            },
        );
        true
    }

    fn get(&mut self, key: &[u8], now: Instant, lifetime: Duration) -> Option<Vec<u8>> {
        self.expire(now, lifetime);
        let order = *self.keys.get(key)?;
        let entry = self.entries.get(&order)?;
        // A hit may lie past this turn's bounded FIFO sweep.
        if entry.expired(now, lifetime) {
            self.remove(order);
            return None;
        }
        Some(entry.value.clone())
    }

    fn take(&mut self, key: &[u8], now: Instant, lifetime: Duration) -> Option<Vec<u8>> {
        self.expire(now, lifetime);
        let order = *self.keys.get(key)?;
        let entry = self.remove(order)?;
        (!entry.expired(now, lifetime)).then_some(entry.value)
    }
}

pub(super) struct SessionCache {
    capacity: usize,
    lifetime: Duration,
    state: Mutex<CacheState>,
}

// Rotation of multiple bindings may overlap in the same context. Keep each
// cache empty until all swaps finish without holding cache locks across swaps.
struct Rotation {
    cache: Arc<SessionCache>,
    timeout: Duration,
    // Drop only after the replacement is visible and both locks are free.
    _retired: CacheState,
}

impl Drop for Rotation {
    fn drop(&mut self) {
        let mut state = self.cache.state.lock().unwrap_or_else(|p| p.into_inner());
        state.rotations -= 1;
        // Rustls gives the store opaque keys, without the handshake's credential.
        // Reject late tickets from handshakes started before the change.
        state.resume_writes = Some(Instant::now() + self.timeout);
    }
}

impl SessionCache {
    #[must_use]
    pub(super) fn rotate(self: Arc<Self>, timeout: Duration) -> impl Drop {
        let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        let old = std::mem::take(&mut *state);
        state.rotations = old.rotations + 1;
        drop(state);
        Rotation {
            cache: self,
            timeout,
            _retired: old,
        }
    }

    fn new(capacity: usize, lifetime: Duration) -> Self {
        Self {
            capacity,
            lifetime,
            state: Mutex::new(CacheState::default()),
        }
    }
}

// Never format the state, session identifiers, or serialized secret session bytes.
impl fmt::Debug for SessionCache {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SessionCache")
            .field("capacity", &self.capacity)
            .field("lifetime", &self.lifetime)
            .finish_non_exhaustive()
    }
}

impl StoresServerSessions for SessionCache {
    fn put(&self, key: Vec<u8>, value: Vec<u8>) -> bool {
        let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        state.put(key, value, Instant::now(), self.capacity, self.lifetime)
    }
    fn get(&self, key: &[u8]) -> Option<Vec<u8>> {
        let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        state.get(key, Instant::now(), self.lifetime)
    }
    fn take(&self, key: &[u8]) -> Option<Vec<u8>> {
        let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        state.take(key, Instant::now(), self.lifetime)
    }
    fn can_cache(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests;
