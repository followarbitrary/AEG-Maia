//! A bounded second level shared by workers. The directory covers both
//! in-flight requests and complete responses in a circular byte buffer.
//! Copy only on a local miss. Never hold the zone lock over I/O or a wait.
use super::{
    Target,
    disk::{self, Record},
};
use aeg_maia::{
    memory::{LayoutKind, Region, RegionSpec, SharedMemory},
    module::PeerDirectory,
};
use std::sync::Arc;
use std::time::Instant;

pub(crate) const NAME: &str = "cache_hot";
pub(crate) const SCHEMA: u64 = u64::from_le_bytes(*b"CACHEHT1");

pub(crate) fn region(bytes: usize) -> RegionSpec {
    RegionSpec {
        name: NAME.into(),
        // Keep room for the new zone header and lock in small mappings.
        bytes: (bytes / 8).saturating_sub(256).clamp(512, 32 << 20),
    }
}

// All fields following the 32-byte ID are little-endian u64s.
// Logical offsets keep a wrapped (partly overwritten) record unreadable.
const CURSOR: usize = 0;
const SEQUENCE: usize = 8;
const HEADER: usize = 16;
const TOKEN: usize = 32;
const UNTIL: usize = 40;
const SLOT: usize = 48;
const INCARNATION: usize = 56;
const GENERATION: usize = 64;
const POSITION: usize = 72;
const LENGTH: usize = 80;
const FRESH: usize = 88;
const ROW: usize = 96;

fn word(bytes: &[u8], offset: usize) -> u64 {
    u64::from_le_bytes(bytes[offset..offset + 8].try_into().unwrap())
}

fn put(bytes: &mut [u8], offset: usize, value: u64) {
    bytes[offset..offset + 8].copy_from_slice(&value.to_le_bytes());
}

struct Table<'a> {
    header: &'a mut [u8],
    rows: &'a mut [u8],
    data: &'a mut [u8],
}

impl<'a> Table<'a> {
    fn open(bytes: &'a mut [u8]) -> Self {
        let count = (bytes.len() / 1024).clamp(1, 8192);
        let (header, rest) = bytes.split_at_mut(HEADER);
        let (rows, data) = rest.split_at_mut(count * ROW);
        Self { header, rows, data }
    }

    // Search the entire probe window before replacing a slot. Never
    // displace an active leader for a different key.
    fn find(&mut self, id: Target, now: u64) -> Option<usize> {
        let count = self.rows.len() / ROW;
        let first = (word(&id, 0) % count as u64) as usize;
        let mut victim = None;
        let mut oldest = u64::MAX;
        for i in 0..count.min(8) {
            let index = ((first + i) % count) * ROW;
            let row = &self.rows[index..];
            if row[..32] == id {
                return Some(index);
            }
            if word(row, UNTIL) <= now && word(row, FRESH) < oldest {
                oldest = word(row, FRESH);
                victim = Some(index);
            }
        }
        let index = victim?;
        let row = &mut self.rows[index..index + ROW];
        row.fill(0);
        row[..32].copy_from_slice(&id);
        Some(index)
    }

    fn read(&self, index: usize, now: u64, skip_generation: Option<u64>) -> Option<Vec<u8>> {
        let row = &self.rows[index..];
        let pos = word(row, POSITION);
        let cursor = word(self.header, CURSOR);
        let capacity = self.data.len() as u64;
        if word(row, FRESH) <= now
            || skip_generation == Some(word(row, GENERATION))
            || pos < cursor.saturating_sub(capacity)
        {
            return None;
        }
        let start = (pos % capacity) as usize;
        let len = usize::try_from(word(row, LENGTH)).ok()?;
        Some(self.data.get(start..start.checked_add(len)?)?.to_vec())
    }

    fn write(&mut self, index: usize, parts: &[&[u8]], generation: u64, fresh: u64) {
        let len = parts.iter().map(|part| part.len()).sum::<usize>();
        if len > self.data.len() {
            return;
        }
        let mut pos = word(self.header, CURSOR);
        let mut start = (pos % self.data.len() as u64) as usize;
        if start + len > self.data.len() {
            pos += (self.data.len() - start) as u64;
            start = 0;
        }
        for part in parts {
            self.data[start..start + part.len()].copy_from_slice(part);
            start += part.len();
        }
        put(self.header, CURSOR, pos + len as u64);
        let row = &mut self.rows[index..];
        put(row, POSITION, pos);
        put(row, LENGTH, len as u64);
        put(row, GENERATION, generation);
        put(row, FRESH, fresh);
    }
}

pub(crate) struct Hot {
    region: Region,
    generation: u64,
    slot: usize,
    incarnation: u64,
    peers: Option<Arc<dyn PeerDirectory>>,
    origin: (Instant, u64),
}

pub(super) enum Probe {
    Hit(Record),
    Wait,
    Lead(Lease),
    Skip,
}

pub(super) enum Publication {
    Current,
    Superseded,
    Busy,
}

pub(super) struct Lease {
    hot: Arc<Hot>,
    index: usize,
    token: u64,
}

impl Lease {
    pub(super) fn current(&self) -> bool {
        self.if_current(|| {})
    }

    pub(super) fn if_current(&self, update: impl FnOnce()) -> bool {
        self.hot
            .access(|table| {
                if word(&table.rows[self.index..], TOKEN) != self.token {
                    return false;
                }
                update();
                true
            })
            .unwrap_or(false)
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        self.hot.access(|table| {
            let row = &mut table.rows[self.index..];
            if word(row, TOKEN) == self.token {
                put(row, TOKEN, 0);
                put(row, UNTIL, 0);
            }
        });
    }
}

impl Hot {
    pub(crate) fn attach(
        memory: &Arc<SharedMemory>,
        generation: u64,
        slot: usize,
        incarnation: u64,
        peers: Option<Arc<dyn PeerDirectory>>,
    ) -> Result<Arc<Self>, String> {
        let region = memory
            .region("http::cache_hot")
            .map_err(|e| format!("HTTP cache: {e}"))?;
        let spec = region.spec();
        if spec.kind != LayoutKind::Raw
            || spec.version != 1
            || spec.compatibility != SCHEMA
            || spec.shards != 1
            || spec.bytes < 512
        {
            return Err("invalid HTTP shared cache layout".into());
        }
        Ok(Arc::new(Self {
            region,
            generation,
            slot,
            incarnation,
            peers,
            origin: crate::clock::origin(),
        }))
    }

    fn access<T>(&self, op: impl FnOnce(&mut Table<'_>) -> T) -> Option<T> {
        // Publish and release also run from Drop. A busy zone can cost a
        // cache hit, never suspend progress in the worker loop.
        for _ in 0..16 {
            let Some(mut guard) = self.region.try_lock(0).ok()? else {
                std::hint::spin_loop();
                continue;
            };
            if guard.owner_died() {
                // Discard the disposable directory, including any torn
                // publication. Retain the sequence to fence delayed writers.
                guard.with_bytes(|bytes| {
                    let table = Table::open(bytes);
                    table.rows.fill(0);
                    put(table.header, CURSOR, 0);
                });
                guard.make_consistent().ok()?;
            }
            return Some(guard.with_bytes(|bytes| op(&mut Table::open(bytes))));
        }
        None
    }

    fn now(&self) -> u64 {
        self.origin.1 + self.origin.0.elapsed().as_millis() as u64
    }

    pub(super) fn fits(&self, length: usize) -> bool {
        let bytes = self.region.spec().bytes;
        length <= bytes - HEADER - (bytes / 1024).clamp(1, 8192) * ROW
    }

    pub(super) fn probe(
        self: &Arc<Self>,
        id: Target,
        max_body: usize,
        coalesce: bool,
        wait_ms: u64,
    ) -> Probe {
        let now = self.now();
        let claim = wait_ms != 0;
        let reaped = self
            .peers
            .as_ref()
            .filter(|_| claim)
            .map(|peers| peers.shared_reaped());
        let result = self.access(|table| {
            let Some(index) = table.find(id, now) else {
                return Err(Probe::Skip);
            };
            if let Some(bytes) = table.read(index, now, (!coalesce).then_some(self.generation)) {
                return Ok(bytes);
            }
            if !claim {
                return Err(Probe::Skip);
            }
            let row = &mut table.rows[index..];
            if word(row, UNTIL) > now
                && reaped
                    .as_ref()
                    .and_then(|reaped| reaped.get(&(word(row, SLOT) as usize)))
                    .is_none_or(|last| *last < word(row, INCARNATION))
            {
                return Err(Probe::Wait);
            }
            let token = word(table.header, SEQUENCE).wrapping_add(1).max(1);
            put(table.header, SEQUENCE, token);
            put(row, TOKEN, token);
            put(row, SLOT, self.slot as u64);
            put(row, INCARNATION, self.incarnation);
            put(row, UNTIL, now.saturating_add(wait_ms));
            Err(Probe::Lead(Lease {
                hot: self.clone(),
                index,
                token,
            }))
        });
        match result {
            Some(Ok(bytes)) => Record::decode(id, &bytes, max_body).map_or(Probe::Skip, Probe::Hit),
            Some(Err(probe)) => probe,
            None if claim => Probe::Wait,
            None => Probe::Skip,
        }
    }

    pub(super) fn publish(
        &self,
        id: Target,
        lease: Option<&Lease>,
        record: &Record,
        expires: Instant,
    ) -> Publication {
        let Some(metadata) = self
            .fits(record.body.len())
            .then(|| record.metadata())
            .flatten()
        else {
            // A disk-only object still needs to fence its local copy.
            return if lease.is_none_or(Lease::current) {
                Publication::Current
            } else {
                Publication::Superseded
            };
        };
        let digest = disk::record::checksum(id, &metadata, &record.body);
        let now = self.now();
        self.access(|table| {
            let Some(index) = lease.map(|l| l.index).or_else(|| table.find(id, now)) else {
                // No lease and no spare row. Keep the worker-local result.
                return Publication::Current;
            };
            let row = &table.rows[index..];
            // A timed-out leader cannot publish over its successor.
            if word(row, TOKEN) != lease.map_or(0, |lease| lease.token) {
                return Publication::Superseded;
            }
            table.write(
                index,
                &[&metadata, &record.body, digest.as_ref()],
                self.generation,
                self.origin.1.saturating_add(
                    expires.saturating_duration_since(self.origin.0).as_millis() as u64,
                ),
            );
            Publication::Current
        })
        .unwrap_or(Publication::Busy)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ring_wrap_discards_partial_records_without_evicting_active_leaders() {
        let mut storage = vec![0; 2048];
        let mut table = Table::open(&mut storage);
        let first = table.find([1; 32], 1).unwrap();
        let second = table.find([2; 32], 1).unwrap();
        assert_ne!(first, second);
        for index in [first, second] {
            put(&mut table.rows[index..], UNTIL, 10);
        }
        assert_eq!(table.find([3; 32], 9), None);
        table.write(first, &[&[1; 1300]], 1, 20);
        assert!(table.read(first, 1, Some(1)).is_none());
        assert_eq!(table.read(first, 1, Some(2)).unwrap(), [1; 1300]);
        table.write(second, &[&[2; 700]], 2, 30);
        assert!(table.read(first, 1, None).is_none());
        assert_eq!(table.read(second, 1, None).unwrap(), [2; 700]);
        assert!(table.read(second, 30, None).is_none());
        assert_eq!(table.find([3; 32], 10), Some(first));
    }

    #[cfg(any(target_os = "linux", windows))]
    #[test]
    fn expired_leader_cannot_release_a_replacement() {
        let memory = crate::cache::shared::tests::mapping();
        let first = Hot::attach(&memory, 1, 0, 1, None).unwrap();
        let second = Hot::attach(&memory, 2, 1, 2, None).unwrap();
        let id = [7; 32];
        let probe = |hot: &Arc<Hot>| hot.probe(id, 4096, true, 60_000);
        let Probe::Lead(old) = probe(&first) else {
            panic!("expected initial lease")
        };
        assert!(matches!(probe(&second), Probe::Wait));
        first
            .access(|table| put(&mut table.rows[old.index..], UNTIL, 0))
            .unwrap();
        let Probe::Lead(new) = probe(&second) else {
            panic!("expected replacement lease")
        };
        assert!(!old.current());
        drop(old);
        assert!(new.current());
        assert!(matches!(probe(&first), Probe::Wait));
        drop(new);
        assert!(matches!(probe(&first), Probe::Lead(_)));
    }

    #[test]
    fn listener_auth_and_forwarding_policy_partition_shared_entries() {
        let identity = |client_ca, proxy, tenant| {
            let config: crate::HttpConfig = toml::from_str(&format!(
                "tls={{certificate='cert', private_key='key', client_auth='required', client_ca_file='{client_ca}'}}\n[[listeners]]\naddress='127.0.0.1:9443'\nproxy_protocol={proxy}\n[[listeners.routes]]\ncache={{}}\nproxy_pass='127.0.0.1:8080'\nproxy_set_headers={{'X-Tenant'='{tenant}'}}"
            )).unwrap();
            let routing = config.routing_scopes().nth(1).unwrap();
            crate::cache::shared::Scope::new(&config, routing, routing.key().as_deref()).route(0, 0)
        };
        let initial = identity("a", false, 1);
        assert_ne!(initial, identity("b", false, 1));
        assert_ne!(initial, identity("a", true, 1));
        assert_ne!(initial, identity("a", false, 2));
    }
}
