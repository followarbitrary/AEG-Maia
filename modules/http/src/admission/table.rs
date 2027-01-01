//! Fixed-size, pointer-free accounting across the entire master. Indices start at
//! one (zero is null). Live records, the worker identities and the IP keys they
//! reference are authoritative. All other indices can be rebuilt after a crash.
use std::hash::{BuildHasher, RandomState};
use std::net::IpAddr;
use std::sync::atomic::{Ordering, fence};

// Header: initialized byte, free lists, retained bytes, rejection counters.
#[cfg(not(windows))]
const HEADER: usize = 48;
// Windows workers construct independent registries. Store the current IP
// index's salt with the table so all workers compute the same bucket.
#[cfg(windows)]
const HASH_SEED: usize = 48;
#[cfg(windows)]
const HEADER: usize = HASH_SEED + 8;
// Bytes 2..4 were reserved. Half of max_connections (at most 65,536)
// fits in u16 without changing the layout shared across reloads.
const UNVERIFIED: usize = 2;
const FREE: usize = 4;
const FREE_IP: usize = 8;
// Free-list links only. A region holds at most 131,072 records. This
// sentinel identifies the first of a contiguous run of untouched slots.
const UNUSED_TAIL: usize = u32::MAX as usize;
const ACTIVE: usize = 12;
const USED: usize = 16;
const REJECTED: usize = 24;
const WARNED: usize = 32;
// Only scan the prefix used by actual owners during normal exit processing.
// At most one list per worker has ever been live at once, even at a large cap.
const OWNER_END: usize = 40;
const STREAMS: usize = 44;

// Lease: committed byte, kind, owner offset, charge, IP or free link,
// and the two links in its worker's list. The kind survives updates and
// determines which count to repair if the owner dies holding the lock.
const CONNECTION: usize = 28;
const IS_STREAM: usize = 1;
const HANDSHAKE: usize = 2;
const OWNER: usize = 4;
const CHARGE: usize = 8;
const IP: usize = 16;
const PREV: usize = 20;
const FOLLOWING: usize = 24;

// Worker slots span multiple generations and need not be dense. Reserve
// one list head per possible lease holder. Even across arbitrary reloads,
// the number of nonempty lists cannot exceed the physical lease capacity.
const WORKER: usize = 16;
const HEAD: usize = 0;
const SLOT: usize = 4;
const INCARNATION: usize = 8;

#[derive(Clone, Copy)]
pub(super) struct Owner {
    pub(super) slot: usize,
    pub(super) incarnation: u64,
    pub(super) offset: usize,
}

// IP: IPv6 key (IPv4 mapped), reference count, hash chain or free link.
const ADDRESS: usize = 24;
const COUNT: usize = 16;
const NEXT: usize = 20;
const BUCKET: usize = 4;

pub(super) fn size(capacity: usize) -> usize {
    // Physical capacity is bounded independently of the active configuration.
    HEADER + capacity * (CONNECTION + ADDRESS + BUCKET + WORKER)
}

#[derive(Clone, Copy)]
pub(super) struct IpLookup {
    key: [u8; 16],
    bucket: usize,
}

fn ip_key(ip: IpAddr) -> [u8; 16] {
    match ip {
        IpAddr::V4(ip) => ip.to_ipv6_mapped().octets(),
        IpAddr::V6(ip) => ip.octets(),
    }
}

// Forked workers retain the same immutable hash state and physical capacity,
// including during index recovery. Windows reads the salt under the lock.
#[cfg(any(target_os = "linux", all(test, not(windows))))]
pub(super) fn prepare_ip(ip: IpAddr, hash: &RandomState, capacity: usize) -> IpLookup {
    let key = ip_key(ip);
    let bucket = bucket_offset(capacity, hash.hash_one(key.as_slice()));
    IpLookup { key, bucket }
}

fn bucket_start(capacity: usize) -> usize {
    HEADER + capacity * (CONNECTION + ADDRESS)
}

fn bucket_offset(capacity: usize, hash: u64) -> usize {
    bucket_start(capacity) + (hash as usize % capacity) * BUCKET
}

pub(super) struct Table<'a> {
    bytes: &'a mut [u8],
    capacity: usize,
    hash: &'a RandomState,
}

impl<'a> Table<'a> {
    #[cfg(test)]
    pub(super) fn open(
        bytes: &'a mut [u8],
        capacity: usize,
        hash: &'a RandomState,
        owner_died: bool,
    ) -> Self {
        Self::try_open(bytes, capacity, hash, owner_died).expect("valid admission table")
    }

    #[inline]
    pub(super) fn try_open(
        bytes: &'a mut [u8],
        capacity: usize,
        hash: &'a RandomState,
        recover: bool,
    ) -> Option<Self> {
        let mut table = Self {
            bytes,
            capacity,
            hash,
        };
        if recover || table.bytes[0] != 1 {
            table.initialize_or_recover(recover)?;
        }
        Some(table)
    }

    #[cold]
    #[inline(never)]
    fn initialize_or_recover(&mut self, interrupted: bool) -> Option<()> {
        // A fresh anonymous region is zero-filled. The first worker only
        // needs the two list heads, not a write to every page of the region.
        // The first lease also records an incarnation outside the header.
        // That identity is never cleared, even after its last lease closes.
        // Interrupted updates always require a complete reconstruction.
        if cfg!(not(windows))
            && !interrupted
            && self.bytes[..HEADER].iter().all(|&b| b == 0)
            && (self.capacity == 0 || self.read(self.workers().start + INCARNATION) == 0)
        {
            self.set_index(OWNER_END, self.workers().start);
            if self.capacity != 0 {
                self.set_index(FREE, 1);
                self.set_index(FREE_IP, 1);
                self.set_index(self.connection(1) + IP, UNUSED_TAIL);
                self.set_index(self.address(1) + NEXT, UNUSED_TAIL);
            }
            fence(Ordering::Release);
            self.bytes[0] = 1;
            return Some(());
        }
        self.validate_records()?;
        self.rebuild();
        Some(())
    }

    // A released slot links directly to the old head, as do all slots
    // reconstructed after a crash. Only first use advances the lazy tail.
    fn pop_free(&mut self, head: usize, id: usize, link: usize, stride: usize) {
        let next = match self.index(link) {
            UNUSED_TAIL if id == self.capacity => 0,
            UNUSED_TAIL => {
                self.set_index(link + stride, UNUSED_TAIL);
                id + 1
            }
            next => next,
        };
        self.set_index(head, next);
    }

    // Only committed leases, their owner identities and IP keys survive
    // reconstruction. Do not follow a suspect link or touch any shared field
    // until every committed record can safely participate in the rebuild.
    fn validate_records(&self) -> Option<()> {
        if self.bytes[0] > 1 {
            return None;
        }
        let workers = self.workers();
        let mut used = 0usize;
        let mut handshakes = 0u16;
        let mut addresses = std::collections::BTreeMap::new();
        let mut owners = std::collections::BTreeMap::new();
        for id in 1..=self.capacity {
            let entry = self.connection(id);
            if self.bytes[entry] == 0 {
                continue;
            }
            let owner = self.index(entry + OWNER);
            let ip = self.index(entry + IP);
            let kind = self.bytes[entry + IS_STREAM];
            let handshake = self.bytes[entry + HANDSHAKE];
            if self.bytes[entry] != 1
                || !workers.contains(&owner)
                || (owner - workers.start) % WORKER != 0
                || ip > self.capacity
                || !matches!((kind, handshake), (0, 0 | 1) | (1, 0))
            {
                return None;
            }
            // Master incarnations start at one. An aligned offset can still
            // point at an unused list, or split a live owner's registrations
            // across two lists. Neither is safe to hand to reap().
            let identity = (self.index(owner + SLOT), self.read(owner + INCARNATION));
            if identity.1 == 0
                || owners
                    .insert(identity, owner)
                    .is_some_and(|other| other != owner)
            {
                return None;
            }
            if ip != 0 {
                // A key split across two records could bypass the per-IP cap.
                let at = self.address(ip);
                if addresses
                    .insert(&self.bytes[at..at + 16], ip)
                    .is_some_and(|other| other != ip)
                {
                    return None;
                }
            }
            handshakes = handshakes.checked_add(handshake as u16)?;
            used = used.checked_add(usize::try_from(self.read(entry + CHARGE)).ok()?)?;
        }
        Some(())
    }

    fn handshakes(&self) -> usize {
        u16::from_ne_bytes(self.bytes[UNVERIFIED..FREE].try_into().unwrap()) as usize
    }

    fn set_handshakes(&mut self, count: usize) {
        self.bytes[UNVERIFIED..FREE].copy_from_slice(&(count as u16).to_ne_bytes());
    }

    fn index(&self, at: usize) -> usize {
        u32::from_ne_bytes(self.bytes[at..at + 4].try_into().unwrap()) as usize
    }

    fn set_index(&mut self, at: usize, value: usize) {
        self.bytes[at..at + 4].copy_from_slice(&(value as u32).to_ne_bytes());
    }

    fn read(&self, at: usize) -> u64 {
        u64::from_ne_bytes(self.bytes[at..at + 8].try_into().unwrap())
    }

    fn write(&mut self, at: usize, value: u64) {
        self.bytes[at..at + 8].copy_from_slice(&value.to_ne_bytes());
    }

    fn connection(&self, id: usize) -> usize {
        HEADER + (id - 1) * CONNECTION
    }

    fn address(&self, id: usize) -> usize {
        HEADER + self.capacity * CONNECTION + (id - 1) * ADDRESS
    }

    fn bucket(&self, key: &[u8]) -> usize {
        #[cfg(not(windows))]
        let hash = self.hash.hash_one(key);
        #[cfg(windows)]
        let hash = {
            use std::hash::{DefaultHasher, Hasher};
            let mut hash = DefaultHasher::new();
            hash.write_u64(self.read(HASH_SEED));
            hash.write(key);
            hash.finish()
        };
        bucket_offset(self.capacity, hash)
    }

    // A writer may only edit its own lease or one confirmed dead by waitpid.
    // Invalidate that record before touching it. If killed mid-change, it can
    // be discarded. A single byte publishes the fully written record last.
    fn begin(&mut self, entry: usize) {
        self.bytes[0] = 0;
        self.bytes[entry] = 0;
        fence(Ordering::Release);
    }

    fn publish(&mut self, entry: usize) {
        fence(Ordering::Release);
        self.bytes[entry] = 1;
        self.bytes[0] = 1;
    }

    fn rebuild(&mut self) {
        self.bytes[0] = 0;
        // Only the worker rebuilding *all* chains can choose a new salt.
        #[cfg(windows)]
        self.write(HASH_SEED, self.hash.hash_one(()));
        self.set_index(FREE, 0);
        self.set_index(FREE_IP, 0);
        let buckets = bucket_start(self.capacity);
        let workers = self.workers();
        self.set_index(OWNER_END, workers.start);
        self.bytes[buckets..workers.start].fill(0);
        for owner in workers.step_by(WORKER) {
            self.set_index(owner + HEAD, 0);
        }
        for id in 1..=self.capacity {
            self.set_index(self.address(id) + COUNT, 0);
        }
        let mut used = 0;
        let mut active = 0;
        let mut streams = 0;
        let mut handshakes = 0;
        for id in (1..=self.capacity).rev() {
            let entry = self.connection(id);
            if self.bytes[entry] == 0 {
                self.set_index(entry + IP, self.index(FREE));
                self.set_index(FREE, id);
                continue;
            }
            self.link(id, self.index(entry + OWNER));
            if self.bytes[entry + IS_STREAM] != 0 {
                streams += 1;
            } else {
                active += 1;
            }
            handshakes += usize::from(self.bytes[entry + HANDSHAKE]);
            used += self.read(entry + CHARGE);
            let ip = self.index(entry + IP);
            if ip != 0 {
                let count = self.address(ip) + COUNT;
                self.set_index(count, self.index(count) + 1);
            }
        }
        self.write(USED, used);
        self.set_index(ACTIVE, active);
        self.set_index(STREAMS, streams);
        self.set_handshakes(handshakes);
        for id in (1..=self.capacity).rev() {
            let node = self.address(id);
            let head = if self.index(node + COUNT) == 0 {
                FREE_IP
            } else {
                self.bucket(&self.bytes[node..node + 16])
            };
            self.set_index(node + NEXT, self.index(head));
            self.set_index(head, id);
        }
        fence(Ordering::Release);
        self.bytes[0] = 1;
    }

    fn workers(&self) -> std::ops::Range<usize> {
        bucket_start(self.capacity) + self.capacity * BUCKET..self.bytes.len()
    }

    fn owner(&mut self, worker: &mut Owner) -> Option<usize> {
        let mut at = worker.offset;
        if at == 0
            || self.index(at + SLOT) != worker.slot
            || self.read(at + INCARNATION) != worker.incarnation
        {
            // Only an empty list can be reused. The cached offset stays
            // valid while this worker owns even one committed connection.
            at = self
                .workers()
                .step_by(WORKER)
                .find(|&i| self.index(i + HEAD) == 0)?;
            self.set_index(at + SLOT, worker.slot);
            self.write(at + INCARNATION, worker.incarnation);
            worker.offset = at;
        }
        Some(at)
    }

    fn link(&mut self, id: usize, owner: usize) {
        let entry = self.connection(id);
        let next = self.index(owner + HEAD);
        if next == 0 && owner >= self.index(OWNER_END) {
            self.set_index(OWNER_END, owner + WORKER);
        }
        self.set_index(entry + PREV, 0);
        self.set_index(entry + FOLLOWING, next);
        if next != 0 {
            self.set_index(self.connection(next) + PREV, id);
        }
        self.set_index(owner + HEAD, id);
    }

    fn unlink(&mut self, entry: usize) {
        let prev = self.index(entry + PREV);
        let next = self.index(entry + FOLLOWING);
        if prev == 0 {
            self.set_index(self.index(entry + OWNER) + HEAD, next);
        } else {
            self.set_index(self.connection(prev) + FOLLOWING, next);
        }
        if next != 0 {
            self.set_index(self.connection(next) + PREV, prev);
        }
    }

    fn lookup_ip(&self, ip: IpAddr) -> IpLookup {
        let key = ip_key(ip);
        let bucket = self.bucket(&key);
        IpLookup { key, bucket }
    }

    // At most one IP per lease. A new distinct IP always fits when an
    // unassigned lease is admitted, even at full capacity.
    fn reserve_ip(&mut self, ip: IpLookup, limit: usize) -> Option<usize> {
        // Record even unlimited clients: the next reload can tighten their limit
        // while these connections or proxy requests are still in flight.
        let IpLookup { key, bucket } = ip;
        debug_assert_eq!(bucket, self.bucket(&key));
        let mut id = self.index(bucket);
        while id != 0 {
            let node = self.address(id);
            if self.bytes[node..node + 16] == key {
                let count = self.index(node + COUNT);
                if limit != 0 && count >= limit {
                    return None;
                }
                self.set_index(node + COUNT, count + 1);
                return Some(id);
            }
            id = self.index(node + NEXT);
        }
        let id = self.index(FREE_IP);
        let node = self.address(id);
        self.pop_free(FREE_IP, id, node + NEXT, ADDRESS);
        self.bytes[node..node + 16].copy_from_slice(&key);
        self.set_index(node + COUNT, 1);
        self.set_index(node + NEXT, self.index(bucket));
        self.set_index(bucket, id);
        Some(id)
    }

    fn release_ip(&mut self, entry: usize) {
        let id = self.index(entry + IP);
        if id == 0 {
            return;
        }
        let node = self.address(id);
        let count = self.index(node + COUNT) - 1;
        self.set_index(node + COUNT, count);
        if count == 0 {
            let mut link = self.bucket(&self.bytes[node..node + 16]);
            while self.index(link) != id {
                link = self.address(self.index(link)) + NEXT;
            }
            self.set_index(link, self.index(node + NEXT));
            self.set_index(node + NEXT, self.index(FREE_IP));
            self.set_index(FREE_IP, id);
        }
        self.set_index(entry + IP, 0);
    }

    pub(super) fn acquire(
        &mut self,
        worker: &mut Owner,
        ip: Option<IpAddr>,
        limit: usize,
        max_connections: usize,
    ) -> Option<usize> {
        let id = self.index(FREE);
        if id == 0 || self.index(ACTIVE) >= max_connections {
            return None;
        }
        let owner = self.owner(worker)?;
        let ip = match ip {
            Some(ip) => self.reserve_ip(self.lookup_ip(ip), limit)?,
            None => 0, // Trusted proxy: the client is identified at request head.
        };
        self.allocate(id, owner, ip, false);
        Some(id)
    }

    // Check and charge both limits under the same shared region lock.
    pub(super) fn acquire_handshake(
        &mut self,
        worker: &mut Owner,
        ip: Option<IpAddr>,
        limit: usize,
        max_connections: usize,
    ) -> Option<usize> {
        if self.handshakes() >= max_connections.div_ceil(2) {
            return None;
        }
        let id = self.acquire(worker, ip, limit, max_connections)?;
        let entry = self.connection(id);
        self.begin(entry);
        self.bytes[entry + HANDSHAKE] = 1;
        self.set_handshakes(self.handshakes() + 1);
        self.publish(entry);
        Some(id)
    }

    pub(super) fn validated(&mut self, id: usize) {
        let entry = self.connection(id);
        if self.bytes[entry + HANDSHAKE] != 0 {
            self.begin(entry);
            self.bytes[entry + HANDSHAKE] = 0;
            self.set_handshakes(self.handshakes() - 1);
            self.publish(entry);
        }
    }

    // Keep the lease, worker links and buffer charge intact. Release the old
    // key first so a full table of distinct addresses needs no spare record.
    // Both changes and any rollback run under the same region lock.
    pub(super) fn migrate(&mut self, id: usize, ip: IpAddr, limit: usize) -> bool {
        let entry = self.connection(id);
        let old = self.index(entry + IP);
        if old == 0 || self.bytes[entry + IS_STREAM] != 0 || self.bytes[entry + HANDSHAKE] != 0 {
            return false;
        }
        let node = self.address(old);
        let key = &self.bytes[node..node + 16];
        let previous = IpLookup {
            key: key.try_into().unwrap(),
            bucket: self.bucket(key),
        };
        self.begin(entry);
        self.release_ip(entry);
        let next = self.reserve_ip(self.lookup_ip(ip), limit);
        let slot = next.unwrap_or_else(|| {
            // Restoring the existing charge cannot be subject to a new cap.
            self.reserve_ip(previous, 0).expect("one IP per lease")
        });
        self.set_index(entry + IP, slot);
        self.publish(entry);
        next.is_some()
    }

    // A worker's upstream buffers can outlive the downstream connection
    // that opened them. Use one spare stream record, without an IP charge.
    pub(super) fn upstream_buffers(&mut self, worker: &mut Owner, limit: usize) -> Option<usize> {
        let id = self.index(FREE);
        if id == 0 || self.index(STREAMS) >= limit {
            return None;
        }
        let owner = self.owner(worker)?;
        self.allocate(id, owner, 0, true);
        Some(id)
    }

    pub(super) fn spare_streams(&self, limit: usize) -> usize {
        // Cached streams require a published, representable usage hint.
        // Do not withhold slots if that hint would always be unavailable.
        if self.read(USED) >= u64::from(u32::MAX) {
            return 0;
        }
        limit
            .min(self.capacity.saturating_sub(self.index(ACTIVE)))
            .saturating_sub(self.index(STREAMS))
    }

    pub(super) fn stream(&mut self, parent: usize, limit: usize) -> Option<usize> {
        let id = self.index(FREE);
        if id == 0 || self.index(STREAMS) >= limit || !(1..=self.capacity).contains(&parent) {
            return None;
        }
        let tcp = self.connection(parent);
        if self.bytes[tcp] == 0 || self.bytes[tcp + IS_STREAM] != 0 {
            return None;
        }
        // A child belongs to the same worker incarnation. It has its own
        // charge and, for trusted proxies, its own client address.
        self.allocate(id, self.index(tcp + OWNER), 0, true);
        Some(id)
    }

    fn allocate(&mut self, id: usize, owner: usize, ip: usize, stream: bool) {
        let entry = self.connection(id);
        self.begin(entry);
        self.pop_free(FREE, id, entry + IP, CONNECTION);
        self.bytes[entry + IS_STREAM] = u8::from(stream);
        self.bytes[entry + HANDSHAKE] = 0;
        let counter = if stream { STREAMS } else { ACTIVE };
        self.set_index(counter, self.index(counter) + 1);
        self.set_index(entry + OWNER, owner);
        self.link(id, owner);
        self.write(entry + CHARGE, 0);
        self.set_index(entry + IP, ip);
        self.publish(entry);
    }

    #[cfg(any(test, not(target_os = "linux")))]
    pub(super) fn admit_head(&mut self, id: usize, ip: IpAddr, limit: usize) -> bool {
        self.admit_prepared(id, self.lookup_ip(ip), limit)
    }

    pub(super) fn admit_prepared(&mut self, id: usize, ip: IpLookup, limit: usize) -> bool {
        let entry = self.connection(id);
        debug_assert_eq!(self.index(entry + IP), 0);
        let Some(ip) = self.reserve_ip(ip, limit) else {
            return false;
        };
        self.begin(entry);
        self.set_index(entry + IP, ip);
        self.publish(entry);
        true
    }

    pub(super) fn release(&mut self, id: usize, close: bool) {
        let entry = self.connection(id);
        self.begin(entry);
        self.release_ip(entry);
        if close {
            self.unlink(entry);
            if self.bytes[entry + HANDSHAKE] != 0 {
                self.set_handshakes(self.handshakes() - 1);
            }
            let counter = if self.bytes[entry + IS_STREAM] != 0 {
                STREAMS
            } else {
                ACTIVE
            };
            self.set_index(counter, self.index(counter) - 1);
            self.write(USED, self.read(USED) - self.read(entry + CHARGE));
            self.set_index(entry + IP, self.index(FREE));
            self.set_index(FREE, id);
            fence(Ordering::Release);
            self.bytes[0] = 1;
        } else {
            self.publish(entry);
        }
    }

    /// Bound recovery work per lock acquisition even if a single worker
    /// held all connections. Other observers see the updated lists.
    pub(super) fn reap(&mut self, deaths: &std::collections::BTreeMap<usize, u64>) -> bool {
        let mut left = 128;
        for owner in (self.workers().start..self.index(OWNER_END)).step_by(WORKER) {
            if self.index(owner + HEAD) == 0
                || deaths
                    .get(&self.index(owner + SLOT))
                    .is_none_or(|&last| self.read(owner + INCARNATION) > last)
            {
                continue;
            }
            while self.index(owner + HEAD) != 0 {
                if left == 0 {
                    return false;
                }
                self.release(self.index(owner + HEAD), true);
                left -= 1;
            }
        }
        true
    }

    #[cfg(any(windows, all(target_os = "linux", target_pointer_width = "64")))]
    pub(super) fn usage_hint(&self) -> u32 {
        // Publish usage, since overlapping generations can have different
        // budgets. Zero means unavailable, including totals at or above 4 GiB - 1.
        u32::try_from(self.read(USED)).map_or(0, |n| n.wrapping_add(1))
    }

    #[cfg(target_os = "linux")]
    pub(super) fn active_connections(&self) -> usize {
        self.index(ACTIVE)
    }

    pub(super) fn free_bytes(&self, budget: usize) -> usize {
        budget.saturating_sub(self.read(USED) as usize)
    }

    pub(super) fn available(&self, id: usize, budget: usize) -> usize {
        // A reload can put total usage over the new budget. Existing bytes
        // remain usable, but no growth is allowed until enough space returns.
        self.free_bytes(budget) + self.read(self.connection(id) + CHARGE) as usize
    }

    pub(super) fn retain(&mut self, id: usize, budget: usize, bytes: usize) -> bool {
        let entry = self.connection(id);
        let old = self.read(entry + CHARGE) as usize;
        let Some(total) = (self.read(USED) as usize - old).checked_add(bytes) else {
            return false;
        };
        if bytes > old && total > budget {
            return false;
        }
        self.begin(entry);
        self.write(entry + CHARGE, bytes as u64);
        self.write(USED, total as u64);
        self.publish(entry);
        true
    }

    pub(super) fn warning(&mut self, now_ms: u64, count: u64) -> Option<u64> {
        let total = self.read(REJECTED).saturating_add(count);
        let last = self.read(WARNED);
        if last != 0 && now_ms.saturating_sub(last) < 1000 {
            self.write(REJECTED, total);
            return None;
        }
        self.write(WARNED, now_ms);
        self.write(REJECTED, 0);
        Some(total)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    #[cfg(not(windows))]
    #[test]
    fn fresh_table_leaves_unused_lease_and_address_storage_zeroed() {
        let hash = RandomState::new();
        let capacity = 8192;
        let mut bytes = vec![0; size(capacity)];
        let mut owner = Owner {
            slot: 0,
            incarnation: 1,
            offset: 0,
        };
        let mut table = Table::open(&mut bytes, capacity, &hash, false);
        let ip = IpAddr::from([192, 0, 2, 1]);
        let parent = table.acquire(&mut owner, Some(ip), 1, capacity).unwrap();
        let child = table.stream(parent, 1).unwrap();
        assert_eq!((parent, child), (1, 2));
        // The next available record can hold a link. None of the remaining
        // records should have been written just to construct free lists.
        assert!(
            table.bytes[table.connection(4)..table.address(1)]
                .iter()
                .all(|&b| b == 0)
        );
        assert!(
            table.bytes[table.address(3)..bucket_start(capacity)]
                .iter()
                .all(|&b| b == 0)
        );
    }

    #[test]
    fn both_free_lists_reuse_released_slots_before_the_unused_tail() {
        for recover in [false, true] {
            let hash = RandomState::new();
            let mut bytes = vec![0; size(5)];
            let mut first = Owner {
                slot: 0,
                incarnation: 1,
                offset: 0,
            };
            let mut second = Owner {
                slot: 1,
                incarnation: 2,
                offset: 0,
            };
            let ip = |n| IpAddr::from([192, 0, 2, n]);
            let mut table = Table::open(&mut bytes, 5, &hash, false);
            let freed = table.acquire(&mut first, Some(ip(1)), 1, 5).unwrap();
            let live = table.acquire(&mut first, Some(ip(2)), 1, 5).unwrap();
            table.release(freed, true);
            let mut table = Table::open(&mut bytes, 5, &hash, recover);
            assert!(table.acquire(&mut second, Some(ip(2)), 1, 5).is_none());
            assert_eq!(table.acquire(&mut second, Some(ip(3)), 1, 5), Some(freed));
            let stream = table.stream(live, 1).unwrap();
            assert!(table.admit_head(stream, ip(4), 1));
            for id in 4..=5 {
                assert_eq!(
                    table.acquire(&mut second, Some(ip(id as u8 + 1)), 1, 5),
                    Some(id)
                );
            }
            assert_eq!(table.index(FREE), 0);
            assert_eq!(table.index(FREE_IP), 0);
            assert!(table.acquire(&mut first, None, 0, 5).is_none());
            // A released slot at full capacity must have a real end marker.
            table.release(stream, true);
            assert_eq!(table.acquire(&mut first, Some(ip(7)), 1, 5), Some(stream));
            assert_eq!(table.index(FREE), 0);
            assert_eq!(table.index(FREE_IP), 0);
        }
    }

    #[test]
    fn zeroed_header_still_recovers_live_records_beyond_the_first_slot() {
        let hash = RandomState::new();
        let mut bytes = vec![0; size(3)];
        let mut first = Owner {
            slot: 0,
            incarnation: 1,
            offset: 0,
        };
        let mut second = Owner {
            slot: 1,
            incarnation: 2,
            offset: 0,
        };
        let mut table = Table::open(&mut bytes, 3, &hash, false);
        let ip = IpAddr::from([192, 0, 2, 1]);
        let old = table.acquire(&mut first, None, 0, 3).unwrap();
        let live = table.acquire(&mut second, Some(ip), 1, 3).unwrap();
        assert!(table.retain(live, 100, 30));
        table.release(old, true);
        for interrupted in [true, false] {
            bytes[..HEADER].fill(0);
            let mut copy = bytes.clone();
            let mut table = Table::open(&mut copy, 3, &hash, interrupted);
            assert_eq!(table.free_bytes(100), 70);
            assert!(table.acquire(&mut first, Some(ip), 1, 3).is_none());
            table.release(live, true);
            assert_eq!(table.free_bytes(100), 100);
        }
    }

    #[test]
    fn interrupted_ip_reservation_does_not_consume_a_slot() {
        let hash = RandomState::new();
        let mut bytes = vec![0; size(2)];
        let mut owner = Owner {
            slot: 0,
            incarnation: 1,
            offset: 0,
        };
        let mut table = Table::open(&mut bytes, 2, &hash, false);
        let ip = |n| IpAddr::from([192, 0, 2, n]);
        assert_eq!(table.reserve_ip(table.lookup_ip(ip(1)), 1), Some(1));
        assert_eq!(bytes[0], 1);
        let mut table = Table::open(&mut bytes, 2, &hash, true);
        assert!(table.acquire(&mut owner, Some(ip(1)), 1, 2).is_some());
        assert!(table.acquire(&mut owner, Some(ip(2)), 1, 2).is_some());
    }

    #[cfg(not(windows))]
    #[test]
    fn prepared_ip_matches_locked_lookup_across_recovery() {
        for capacity in [3, 17, 256] {
            let hash = RandomState::new();
            let mut original = vec![0; size(capacity)];
            let mut owner = Owner {
                slot: 1,
                incarnation: 2,
                offset: 0,
            };
            let mut table = Table::open(&mut original, capacity, &hash, false);
            let first = table.acquire(&mut owner, None, 0, capacity).unwrap();
            let second = table.acquire(&mut owner, None, 0, capacity).unwrap();
            let mut prepared = original.clone();
            for text in ["192.0.2.7", "::ffff:192.0.2.7", "2001:db8::17", "::1"] {
                let ip = text.parse().unwrap();
                let lookup = prepare_ip(ip, &hash, capacity);
                let mut a = Table::open(&mut original, capacity, &hash, false);
                assert_eq!(lookup.bucket, a.bucket(&lookup.key));
                assert!(a.admit_head(first, ip, 1));
                let mut b = Table::open(&mut prepared, capacity, &hash, false);
                assert!(b.admit_prepared(first, lookup, 1));
                assert_eq!(original, prepared);
                let mut a = Table::open(&mut original, capacity, &hash, true);
                let mut b = Table::open(&mut prepared, capacity, &hash, true);
                assert!(!a.admit_head(second, ip, 1));
                assert!(!b.admit_prepared(second, lookup, 1));
                assert!(a.admit_head(second, ip, 0));
                assert!(b.admit_prepared(second, lookup, 0));
                for id in [first, second] {
                    a.release(id, false);
                    b.release(id, false);
                }
                assert_eq!(original, prepared);
            }
        }
    }

    #[cfg(windows)]
    #[test]
    fn independently_started_workers_share_ip_buckets_even_after_recovery() {
        let mut storage = vec![0; size(128)];
        let mut owner = Owner {
            slot: 1,
            incarnation: 1,
            offset: 0,
        };
        let mut other = Owner {
            slot: 2,
            incarnation: 2,
            offset: 0,
        };
        let ip = |n| IpAddr::from([192, 0, 2, n]);
        let first = RandomState::new();
        let mut table = Table::open(&mut storage, 128, &first, false);
        for n in 1..=32 {
            table.acquire(&mut owner, Some(ip(n)), 1, 128).unwrap();
        }
        for rebuild in [false, true, false] {
            let next = RandomState::new();
            let mut table = Table::open(&mut storage, 128, &next, rebuild);
            for n in 1..=32 {
                assert!(table.acquire(&mut other, Some(ip(n)), 1, 128).is_none());
            }
            let extra = table.acquire(&mut other, Some(ip(33)), 1, 128).unwrap();
            table.release(extra, true);
        }
    }

    #[test]
    fn recovery_refuses_unprovable_leases_before_rewriting_indices() {
        let hash = RandomState::new();
        let mut storage = vec![0; size(4)];
        let mut owner = Owner {
            slot: 1,
            incarnation: 3,
            offset: 0,
        };
        let mut table = Table::open(&mut storage, 4, &hash, false);
        let a = table
            .acquire(&mut owner, Some("192.0.2.1".parse().unwrap()), 1, 4)
            .unwrap();
        let b = table
            .acquire(&mut owner, Some("192.0.2.2".parse().unwrap()), 1, 4)
            .unwrap();
        assert!(table.retain(a, 1024, 1));
        let at = table.connection(b);
        let addr = table.address(table.index(at + IP));
        let other = table.address(table.index(table.connection(a) + IP));
        let duplicate = owner.offset + 2 * WORKER;
        table.set_index(duplicate + SLOT, owner.slot);
        table.write(duplicate + INCARNATION, owner.incarnation);
        for (offset, value) in [
            (at + IP, u32::MAX.to_ne_bytes().to_vec()),
            (at + OWNER, (owner.offset as u32 + 1).to_ne_bytes().to_vec()),
            // Aligned but unused owner lists have no valid incarnation.
            (
                at + OWNER,
                ((owner.offset + WORKER) as u32).to_ne_bytes().to_vec(),
            ),
            (at + OWNER, (duplicate as u32).to_ne_bytes().to_vec()),
            (at + CHARGE, u64::MAX.to_ne_bytes().to_vec()),
            (addr, storage[other..other + 16].to_vec()),
        ] {
            let mut bad = storage.clone();
            bad[offset..offset + value.len()].copy_from_slice(&value);
            let before = bad.clone();
            assert!(
                Table::try_open(&mut bad, 4, &hash, true).is_none(),
                "offset {offset}"
            );
            assert_eq!(bad, before);
        }
    }

    #[test]
    fn migration_reuses_the_last_address_record_and_survives_rebuild() {
        let hash = RandomState::new();
        let mut storage = vec![0; size(2)];
        let mut owner = Owner {
            slot: 1,
            incarnation: 1,
            offset: 0,
        };
        let mut table = Table::open(&mut storage, 2, &hash, false);
        let first = IpAddr::from([192, 0, 2, 1]);
        let second = IpAddr::from([192, 0, 2, 2]);
        let third = IpAddr::from([192, 0, 2, 3]);
        let a = table
            .acquire_handshake(&mut owner, Some(first), 1, 2)
            .unwrap();
        let b = table.acquire(&mut owner, Some(second), 1, 2).unwrap();
        assert!(table.retain(a, 1024, 64));
        assert!(!table.migrate(a, third, 1));
        table.validated(a);
        assert_eq!(table.index(FREE_IP), 0);
        assert!(!table.migrate(a, second, 1));
        assert_eq!(table.index(FREE_IP), 0);
        assert!(table.migrate(a, third, 1));
        let mut table = Table::open(&mut storage, 2, &hash, true);
        assert_eq!(table.index(ACTIVE), 2);
        assert_eq!(table.free_bytes(1024), 960);
        table.release(b, true);
        assert!(table.acquire(&mut owner, Some(third), 1, 2).is_none());
        assert!(table.acquire(&mut owner, Some(first), 1, 2).is_some());
        table.release(a, true);
        assert_eq!(table.free_bytes(1024), 1024);
        assert!(table.acquire(&mut owner, Some(third), 1, 2).is_some());
    }

    #[test]
    fn handshake_subquota_survives_validation_owner_death_and_slot_reuse() {
        let hash = RandomState::new();
        let mut storage = vec![0; size(8)];
        let mut table = Table::open(&mut storage, 8, &hash, false);
        let mut alive = Owner {
            slot: 1,
            incarnation: 10,
            offset: 0,
        };
        let mut dying = Owner {
            slot: 2,
            incarnation: 11,
            offset: 0,
        };
        let ip = "192.0.2.80".parse().unwrap();
        let verified = table.acquire_handshake(&mut alive, Some(ip), 1, 5).unwrap();
        let pending = table.acquire_handshake(&mut alive, None, 0, 5).unwrap();
        let abandoned = table.acquire_handshake(&mut dying, None, 0, 5).unwrap();
        assert!(table.acquire_handshake(&mut dying, None, 0, 5).is_none());
        table.validated(verified);
        table.validated(verified);
        assert_eq!(table.handshakes(), 2);
        // Validation refunds only the pending-address reservation.
        assert!(
            table
                .acquire_handshake(&mut dying, Some(ip), 1, 5)
                .is_none()
        );
        assert!(table.retain(abandoned, 1024, 64));
        let interrupted = table.acquire_handshake(&mut dying, None, 0, 5).unwrap();
        table.begin(table.connection(interrupted));
        table.set_handshakes(0);

        let mut table = Table::open(&mut storage, 8, &hash, true);
        assert_eq!(table.handshakes(), 2);
        assert_eq!(table.index(ACTIVE), 3);
        // A new generation sees the surviving claims under a lower limit.
        assert!(table.acquire_handshake(&mut alive, None, 0, 4).is_none());
        let dead = BTreeMap::from([(2, 11)]);
        assert!(table.reap(&dead));
        assert_eq!(table.handshakes(), 1);
        assert_eq!(table.available(verified, 1024), 1024);
        let mut replacement = Owner {
            slot: 2,
            incarnation: 12,
            offset: 0,
        };
        let fresh = table
            .acquire_handshake(&mut replacement, None, 0, 4)
            .unwrap();
        assert!(table.reap(&dead));
        assert_eq!(table.handshakes(), 2);
        table.release(verified, true);
        table.release(pending, true);
        assert_eq!(table.handshakes(), 1);
        let tcp = table.acquire(&mut alive, Some(ip), 1, 4).unwrap();
        let stream = table.stream(tcp, 1).unwrap();
        table.rebuild();
        assert_eq!(table.handshakes(), 1);
        table.validated(fresh);
        table.release(fresh, true);
        table.release(stream, true);
        table.release(tcp, true);
        assert_eq!(table.handshakes(), 0);
        assert_eq!(table.index(ACTIVE), 0);
    }

    #[test]
    fn rebuild_and_reap_preserve_separate_tcp_and_stream_limits() {
        let hash = RandomState::new();
        let mut storage = vec![0; size(5)];
        let mut table = Table::open(&mut storage, 5, &hash, false);
        let mut proxy = Owner {
            slot: 10,
            incarnation: 15,
            offset: 0,
        };
        let mut direct = Owner {
            slot: 11,
            incarnation: 16,
            offset: 0,
        };
        let ip = "192.0.2.80".parse().unwrap();
        let first = table.acquire(&mut proxy, None, 0, 2).unwrap();
        let a = table.stream(first, 3).unwrap();
        let b = table.stream(first, 3).unwrap();
        assert!(table.stream(a, 3).is_none());
        // A successor that reserves more TCP slots sees the old stream usage.
        assert!(table.stream(first, 2).is_none());
        assert!(table.admit_head(a, ip, 2));
        let second = table.acquire(&mut direct, Some(ip), 2, 2).unwrap();
        assert!(!table.admit_head(b, ip, 2));
        assert!(table.acquire(&mut direct, Some(ip), 0, 2).is_none());
        let survivor = table.stream(second, 3).unwrap();
        assert!(table.stream(second, 3).is_none());
        assert!(table.retain(first, 1024, 100));
        assert!(table.retain(a, 1024, 500));
        assert!(table.retain(b, 1024, 200));
        assert!(table.retain(survivor, 1024, 224));
        assert_eq!(table.available(second, 1024), 0);
        // An interrupted stream mutation cannot turn a stream slot into TCP.
        table.begin(table.connection(b));
        let mut table = Table::open(&mut storage, 5, &hash, true);
        assert_eq!(table.available(second, 1024), 200);
        assert!(table.acquire(&mut direct, Some(ip), 0, 2).is_none());
        let recycled = table.stream(first, 3).unwrap();
        assert!(!table.admit_head(recycled, ip, 2));
        table.release(recycled, true);
        assert!(table.acquire(&mut direct, Some(ip), 0, 2).is_none());
        assert!(table.reap(&BTreeMap::from([(10, 15)])));
        assert_eq!(table.available(second, 1024), 800);
        let mut replacement = Owner {
            slot: 10,
            incarnation: 17,
            offset: 0,
        };
        let fresh = table.acquire(&mut replacement, Some(ip), 2, 2).unwrap();
        let fresh_stream = table.stream(fresh, 3).unwrap();
        assert!(!table.admit_head(fresh_stream, ip, 2));
        assert!(table.reap(&BTreeMap::from([(10, 15)])));
        assert!(table.stream(second, 3).is_some());
        assert!(table.stream(second, 3).is_none());
        assert!(table.acquire(&mut direct, Some(ip), 0, 2).is_none());
        table.release(fresh, true);
        assert!(table.stream(second, 3).is_none());
        assert!(table.acquire(&mut replacement, Some(ip), 2, 2).is_some());
    }

    #[test]
    fn interrupted_reuse_of_an_empty_owner_list_cannot_reclaim_a_live_slot() {
        let hash = RandomState::new();
        let mut storage = vec![0; size(3)];
        let mut first = Owner {
            slot: 16,
            incarnation: 17,
            offset: 0,
        };
        let ip = "192.0.2.80".parse().unwrap();
        let mut table = Table::open(&mut storage, 3, &hash, false);
        let id = table.acquire(&mut first, Some(ip), 1, usize::MAX).unwrap();
        table.release(id, true);
        // The writer died after replacing the slot but before the incarnation.
        table.set_index(first.offset + SLOT, 42);
        let mut table = Table::open(&mut storage, 3, &hash, true);
        table.acquire(&mut first, Some(ip), 1, usize::MAX).unwrap();
        assert!(table.reap(&BTreeMap::from([(42, 18)])));
        assert!(table.acquire(&mut first, Some(ip), 1, usize::MAX).is_none());
    }

    #[test]
    fn rebuild_restores_counts_and_lists_after_an_interrupted_charge() {
        let hash = RandomState::new();
        let mut storage = vec![0; size(4)];
        let mut first = Owner {
            slot: 72,
            incarnation: 92,
            offset: 0,
        };
        let mut other = Owner {
            slot: 75,
            incarnation: 93,
            offset: 0,
        };
        let ip = "192.0.2.80".parse().unwrap();
        let mut table = Table::open(&mut storage, 4, &hash, false);
        let good = table.acquire(&mut first, Some(ip), 2, usize::MAX).unwrap();
        let interrupted = table.acquire(&mut other, Some(ip), 2, usize::MAX).unwrap();
        assert!(table.retain(good, 1024, 100));
        assert!(table.retain(interrupted, 1024, 300));
        let entry = table.connection(interrupted);
        table.begin(entry);
        table.write(entry + CHARGE, u64::MAX);
        table.write(USED, u64::MAX);
        table.set_index(FREE, u32::MAX as usize);
        table.set_index(ACTIVE, u32::MAX as usize);
        let mut table = Table::open(&mut storage, 4, &hash, true);
        assert!(table.acquire(&mut first, None, 0, 1).is_none());
        let next = table.acquire(&mut first, Some(ip), 2, 2).unwrap();
        assert_eq!(table.available(next, 1024), 924);
        assert!(table.acquire(&mut first, Some(ip), 2, usize::MAX).is_none());
        table.release(good, true);
        assert_eq!(table.available(next, 1024), 1024);
        table.release(next, true);
        for _ in 0..4 {
            table.acquire(&mut first, Some(ip), 0, usize::MAX).unwrap();
        }
        assert!(table.acquire(&mut first, Some(ip), 0, usize::MAX).is_none());
    }

    #[test]
    fn lower_limits_apply_to_existing_usage_without_preventing_shrinks() {
        let hash = RandomState::new();
        let mut storage = vec![0; size(3)];
        let mut table = Table::open(&mut storage, 3, &hash, false);
        let mut owner = Owner {
            slot: 1,
            incarnation: 1,
            offset: 0,
        };
        let ip = "192.0.2.20".parse().unwrap();
        let a = table.acquire(&mut owner, Some(ip), 0, 3).unwrap();
        let b = table.acquire(&mut owner, None, 0, 3).unwrap();
        assert!(!table.admit_head(b, ip, 1));
        assert!(table.admit_head(b, ip, 0));
        assert!(table.acquire(&mut owner, Some(ip), 2, 3).is_none());
        assert!(table.retain(a, 100, 70));
        assert!(table.retain(b, 100, 30));
        assert_eq!(table.available(b, 40), 30);
        assert!(!table.retain(b, 40, 31));
        assert!(table.retain(b, 40, 15));
        assert_eq!(table.available(a, 100), 85);
        assert!(!table.retain(b, usize::MAX, usize::MAX));
        table.release(a, true);
        assert_eq!(table.available(b, 40), 40);
        assert!(table.retain(b, 40, 40));
    }

    #[test]
    fn reap_runs_in_bounded_batches_and_preserves_survivors_and_new_incarnations() {
        let hash = RandomState::new();
        let mut storage = vec![0; size(512)];
        let mut table = Table::open(&mut storage, 512, &hash, false);
        let mut alive = Owner {
            slot: 41,
            incarnation: 2,
            offset: 0,
        };
        let mut doomed = Owner {
            slot: 57,
            incarnation: 3,
            offset: 0,
        };
        let mut replacement = Owner {
            slot: 57,
            incarnation: 4,
            offset: 0,
        };
        let ip = "192.0.2.1".parse().unwrap();
        let survivor = table
            .acquire(&mut alive, Some(ip), 301, usize::MAX)
            .unwrap();
        assert!(table.retain(survivor, 500, 100));
        for _ in 0..300 {
            let id = table
                .acquire(&mut doomed, Some(ip), 301, usize::MAX)
                .unwrap();
            assert!(table.retain(id, 500, 1));
        }
        assert!(
            table
                .acquire(&mut alive, Some(ip), 301, usize::MAX)
                .is_none()
        );
        let dead = BTreeMap::from([(57, 3)]);
        assert!(!table.reap(&dead));
        assert_eq!(table.available(survivor, 500), 328);
        assert!(!table.reap(&dead));
        assert!(table.reap(&dead));
        assert_eq!(table.available(survivor, 500), 500);
        let fresh = table
            .acquire(&mut replacement, Some(ip), 301, usize::MAX)
            .unwrap();
        assert!(table.retain(fresh, 500, 400));
        table.reap(&dead);
        assert_eq!(table.available(survivor, 500), 100);
        for _ in 0..299 {
            table
                .acquire(&mut alive, Some(ip), 301, usize::MAX)
                .unwrap();
        }
        assert!(
            table
                .acquire(&mut replacement, Some(ip), 301, usize::MAX)
                .is_none()
        );
    }
}
