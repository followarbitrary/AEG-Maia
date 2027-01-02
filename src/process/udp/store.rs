//! One atomic claim per slot and per local endpoint. A session has one
//! writer at a time. The inactive state copy can be abandoned after a crash.
//!
//! The first 16 words hold the last issued ID, two endpoint cursors,
//! admitted count, free token counter, slot cursor adjustment, loss tally, lease epoch and
//! two banks of revocation bits. Next are
//! endpoint leases, dense slot headers, optional extension images, the
//! Windows deletion filter and three bitmaps (occupied, pending, leased).
use super::*;
mod leases;
pub(super) use leases::{Kind, LeaseMsg, Manifest};
use std::sync::atomic::AtomicU64;

pub(super) fn now_ms() -> u64 {
    monotonic::<1000>()
}
pub(super) fn now_us() -> u64 {
    monotonic::<1_000_000>()
}
#[cfg(target_os = "linux")]
fn monotonic<const TICKS_PER_SECOND: u64>() -> u64 {
    let mut t = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: writable timespec, monotonic clock shared by all processes.
    assert_eq!(
        unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut t) },
        0
    );
    t.tv_sec as u64 * TICKS_PER_SECOND + t.tv_nsec as u64 / (1_000_000_000 / TICKS_PER_SECOND)
}
#[cfg(windows)]
fn monotonic<const TICKS_PER_SECOND: u64>() -> u64 {
    use std::sync::OnceLock;
    use windows_sys::Win32::System::Performance::{
        QueryPerformanceCounter, QueryPerformanceFrequency,
    };
    static HZ: OnceLock<u64> = OnceLock::new();
    let hz = *HZ.get_or_init(|| {
        let mut hz = 0;
        // SAFETY: the frequency output is writable for this call.
        assert!(unsafe { QueryPerformanceFrequency(&mut hz) } != 0 && hz > 0);
        hz as u64
    });
    let mut counter = 0;
    // SAFETY: the counter output is writable for this call. Use the same
    // system counter across processes, even for the 2 ms staging limit.
    assert_ne!(unsafe { QueryPerformanceCounter(&mut counter) }, 0);
    (counter as u128 * u128::from(TICKS_PER_SECOND) / u128::from(hz)) as u64
}

const CLAIM: u64 = 1 << 63;
const FREE: u64 = 1 << 62;
// Keep cold-pool searches bounded. One pass covers 512K live slots, but
// inspects at most 1024 individual entries (e.g. expired or held leases).
const GROUP_BUDGET: usize = 8192;
const PROBE_BUDGET: usize = 1024;
const BIND_BUDGET: usize = 8;

fn bit(index: usize) -> u64 {
    1 << (index % 64)
}

fn bind_upstream(source: SocketAddr) -> io::Result<UdpSocket> {
    use socket2::{Domain, Protocol, Socket, Type};
    let socket = Socket::new(
        Domain::for_address(source),
        Type::DGRAM,
        Some(Protocol::UDP),
    )?;
    #[cfg(windows)]
    crate::platform::windows::exclusive(&socket)?;
    if source.is_ipv6() {
        socket.set_only_v6(true)?;
    }
    socket.bind(&source.into())?;
    Ok(socket.into())
}

// An occupancy bitmap is only a shortcut. Ownership is always decided by
// the full slot or endpoint CAS. Half-open ranges can share a bitmap word.
fn candidates(
    busy: &[AtomicU64],
    mut start: usize,
    end: usize,
    groups: &mut usize,
) -> impl Iterator<Item = usize> {
    let mut bits = 0u64;
    let mut base = 0;
    std::iter::from_fn(move || {
        while bits == 0 {
            if start >= end || *groups == 0 {
                return None;
            }
            *groups -= 1;
            base = start & !63;
            let valid = (u64::MAX << (start - base)) & (u64::MAX >> (64 - (end - base).min(64)));
            bits = !busy[base / 64].load(Acquire) & valid;
            start = base + 64;
        }
        let next = base + bits.trailing_zeros() as usize;
        bits &= bits - 1;
        Some(next)
    })
}

pub(super) struct Store {
    pub plan: ManagedUdp,
    region: Region,
    families: [Vec<usize>; 2],
    occupied: usize,
    pending: usize,
    leased: usize,
}
impl Store {
    pub fn new(
        shared: &Arc<SharedMemory>,
        addr: SocketAddr,
        plan: &ManagedUdp,
    ) -> io::Result<Self> {
        let region = shared.region(&name(addr))?;
        let words = region.atomic_words(0)?;
        let spec = region.spec();
        if !spec.matches_layout(
            plan.state_zone(&spec.name)
                .ok_or_else(|| invalid("UDP mapping overflow"))?,
        ) {
            return Err(invalid("UDP mapping layout mismatch"));
        }
        let leased = words.len() - plan.endpoints().div_ceil(64);
        let pending = leased - plan.max_sessions.div_ceil(64);
        let occupied = pending - plan.max_sessions.div_ceil(64);
        let mut families = [Vec::new(), Vec::new()];
        for (index, ip) in plan.source_ips.iter().enumerate() {
            families[usize::from(ip.is_ipv6())].push(index);
        }
        Ok(Self {
            plan: plan.clone(),
            region,
            families,
            occupied,
            pending,
            leased,
        })
    }
    fn words(&self) -> &[AtomicU64] {
        self.region.atomic_words(0).expect("validated UDP mapping")
    }
    fn slot(&self, index: usize) -> &[AtomicU64] {
        // Keep the metadata dense even for 4 KiB request state. A recovery
        // looking at stale pending bits never pages in the extension images.
        let header = 4 + usize::from(self.plan.extension_bytes != 0);
        let start = 16 + self.plan.endpoints() + index * header;
        &self.words()[start..start + header]
    }
    fn image(&self, slot: usize, version: u64) -> &[AtomicU64] {
        let width = self.plan.extension_bytes.div_ceil(8);
        let base = 16 + self.plan.endpoints() + 5 * self.plan.max_sessions;
        let start = base + (2 * slot + (version as usize & 1)) * width;
        &self.words()[start..start + width]
    }
    fn endpoint(&self, index: usize) -> SocketAddr {
        SocketAddr::new(
            self.plan.source_ips[index / self.plan.ports()],
            self.plan.source_port_first + (index % self.plan.ports()) as u16,
        )
    }

    // The supervisor samples this after freezing old writers. An RMW reads
    // the immediately preceding value in the issuing counter's total order.
    // Failed creates may leave holes but cannot reuse an earlier ID.
    pub fn last_issued(&self) -> u64 {
        self.words()[0].fetch_add(0, Acquire)
    }

    // Two sets of four 64-bit words for up to 256 configured workers.
    // Only the supervisor sets or clears a bit. Reuse requires detach or reap.
    pub fn fence(&self, bank: usize, reader: usize, closed: bool) {
        let gate = &self.words()[8 + bank * 4 + reader / 64];
        if closed {
            gate.fetch_or(bit(reader), Release);
        } else {
            gate.fetch_and(!bit(reader), Release);
        }
    }
    pub fn fenced(&self, bank: usize, reader: usize) -> bool {
        self.words()[8 + bank * 4 + reader / 64].load(Acquire) & bit(reader) != 0
    }

    pub fn record_losses(&self, delta: u64) {
        if delta != 0 {
            self.words()[6].fetch_add(delta, Release);
        }
    }
    pub fn losses(&self) -> u64 {
        self.words()[6].load(Acquire)
    }

    fn claim_slot(&self, id: u64, access: u64) -> Option<usize> {
        let words = self.words();
        let busy = &words[self.occupied..self.pending];
        let count = self.plan.max_sessions;
        let bias = words[5].load(Relaxed);
        let start = (id as usize).wrapping_add(bias as usize) % count;
        let mut groups = GROUP_BUDGET;
        let mut probes = PROBE_BUDGET;
        for (first, end) in [(start, count), (0, start)] {
            for slot in candidates(busy, first, end, &mut groups) {
                let owner = &self.slot(slot)[0];
                let old = owner.load(Acquire);
                if old == 0 || old & (FREE | CLAIM) == FREE {
                    // Mark before the claim so any interrupted allocation is
                    // discoverable. Each free token is unique: a delayed CAS
                    // cannot succeed after admission cleared the pending bit.
                    // A losing allocator must never clear another's marker.
                    words[self.pending + slot / 64].fetch_or(bit(slot), AcqRel);
                    if owner
                        .compare_exchange(old, CLAIM | access, AcqRel, Relaxed)
                        .is_ok()
                    {
                        busy[slot / 64].fetch_or(bit(slot), AcqRel);
                        if slot != start {
                            let skipped = (slot + count - start) % count;
                            let _ = words[5].compare_exchange(
                                bias,
                                bias.wrapping_add(skipped as u64),
                                Relaxed,
                                Relaxed,
                            );
                        }
                        return Some(slot);
                    }
                }
                probes -= 1;
                if probes == 0 {
                    words[5].fetch_add(((slot + count - start) % count) as u64, Relaxed);
                    return None;
                }
            }
        }
        if groups == 0 {
            words[5].fetch_add((GROUP_BUDGET * 64 - 64) as u64, Relaxed);
        }
        None
    }
    fn allowed_backend(&self, backend: SocketAddr, access: u64) -> bool {
        (1..FREE).contains(&access)
            && backend.port() != 0
            && !backend.ip().is_unspecified()
            && !backend.ip().is_multicast()
            && backend.ip().to_canonical() == backend.ip()
            && !matches!(backend.ip(), std::net::IpAddr::V4(ip) if ip.is_broadcast())
    }
    fn issue_id(&self) -> Option<u64> {
        crate::net::udp::fetch_increment_below(&self.words()[0], FREE - 1, Release, Relaxed)
            .map(|n| n + 1)
    }
    fn begin_slot(&self, slot: usize, id: u64, now: u64) {
        let state = self.slot(slot);
        state[1].store(0, Relaxed);
        state[2].store(now, Relaxed);
        state[3].store(id, Release);
        if self.plan.extension_bytes != 0 {
            state[4].store(0, Release);
        }
    }
    pub fn create(
        &self,
        backend: SocketAddr,
        access: u64,
        now: u64,
    ) -> Option<(u64, usize, UdpSocket)> {
        let family = usize::from(backend.is_ipv6());
        let bases = &self.families[family];
        let ports = self.plan.ports();
        let count = bases.len() * ports;
        let words = self.words();
        if count == 0
            || !self.allowed_backend(backend, access)
            || words[3].load(Acquire) >= self.plan.max_sessions as u64
        {
            return None;
        }
        let id = self.issue_id()?;
        let slot = self.claim_slot(id, access)?;
        self.begin_slot(slot, id, now);
        let state = self.slot(slot);
        let cursor = &words[1 + family];
        let issued = cursor.fetch_add(1, Relaxed);
        // Interleave the first choice across same-family pools. Sequential
        // pool exhaustion strands standby capacity on every other source.
        let pool = issued as usize % bases.len();
        let offset = (issued as usize / bases.len()) % ports;
        let mut groups = GROUP_BUDGET;
        let mut probes = PROBE_BUDGET;
        let mut binds = BIND_BUDGET;
        let mut advance = 0;
        // Walk only IPs of the requested family. Start and end on the two
        // pieces of the same IP range, including non-word-aligned tails.
        'search: for step in 0..=bases.len() {
            let base = bases[(pool + step) % bases.len()] * ports;
            let first = if step == 0 { offset } else { 0 };
            let end = if step == bases.len() { offset } else { ports };
            let remaining = groups;
            for index in candidates(&words[self.leased..], base + first, base + end, &mut groups) {
                if probes == 0 || binds == 0 {
                    advance += index - base - first;
                    break 'search;
                }
                probes -= 1;
                let lease = &words[16 + index];
                let value = lease.load(Acquire);
                if value > now {
                    continue;
                }
                state[1].store((index + 1) as u64, Release);
                if lease
                    .compare_exchange(value, CLAIM | slot as u64, AcqRel, Relaxed)
                    .is_err()
                {
                    continue;
                }
                words[self.leased + index / 64].fetch_or(bit(index), AcqRel);
                binds -= 1;
                match bind_upstream(self.endpoint(index)) {
                    Ok(socket) => {
                        if socket
                            .set_nonblocking(true)
                            .and_then(|()| socket.connect(backend))
                            .is_ok()
                        {
                            // Skip this busy prefix on the next allocation,
                            // unless a concurrent caller already advanced.
                            // Advance by whole stripes only. On fallback
                            // keep the next pool's original starting point.
                            let skipped = (index - base - first) * bases.len();
                            if step == 0 && skipped != 0 {
                                let next = issued.wrapping_add(1);
                                let _ = cursor.compare_exchange(
                                    next,
                                    next.wrapping_add(skipped as u64),
                                    Relaxed,
                                    Relaxed,
                                );
                            }
                            return Some((id, slot, socket));
                        }
                        self.unlease(index, now + 1000);
                        break 'search;
                    }
                    Err(error) => {
                        self.unlease(index, now + 1000);
                        if error.kind() == io::ErrorKind::AddrNotAvailable {
                            // Retrying the next port on a missing interface
                            // cannot succeed. Try the next IP of this family.
                            break;
                        }
                        if error.kind() != io::ErrorKind::AddrInUse
                            && !(cfg!(windows) && error.kind() == io::ErrorKind::PermissionDenied)
                        {
                            break 'search;
                        }
                    }
                }
            }
            if groups == 0 {
                // Start the next probe where the last inspected word ends.
                let through = ((base + first) & !63) + remaining * 64;
                advance += (end - first).min(through - (base + first));
                break;
            }
            advance += end - first;
        }
        if advance > 1 && advance < count {
            // Skip a quarantined prefix, preserving rotation on the next
            // call even when one source has no usable endpoints.
            cursor.fetch_add(((advance - 1) % ports * bases.len()) as u64, Relaxed);
        }
        self.free_slot(slot);
        None
    }
    pub fn admit(&self, m: Meta, access: u64) -> io::Result<()> {
        if m.slot >= self.plan.max_sessions
            || m.key.1 == 0
            || m.key.1 >= FREE
            || !(1..FREE).contains(&access)
            || m.partition >= self.plan.owner_partitions
        {
            return Err(invalid("invalid UDP registration"));
        }
        let state = self.slot(m.slot);
        let index = state[1].load(Acquire).wrapping_sub(1) as usize;
        if index >= self.plan.endpoints()
            || state[3].load(Acquire) != m.key.1
            || self.endpoint(index) != m.source
            || self.words()[16 + index].load(Acquire) != CLAIM | m.slot as u64
            || state[0]
                .compare_exchange(CLAIM | access, m.key.1, AcqRel, Acquire)
                .is_err()
        {
            return Err(invalid("UDP lease mismatch"));
        }
        self.words()[self.pending + m.slot / 64].fetch_and(!bit(m.slot), AcqRel);
        self.words()[3].fetch_add(1, Release);
        Ok(())
    }
    fn unlease(&self, ep: usize, until: u64) {
        let words = self.words();
        words[self.leased + ep / 64].fetch_and(!bit(ep), AcqRel);
        words[16 + ep].store(until, Release);
    }
    fn free_slot(&self, index: usize) {
        let words = self.words();
        // Keep the pending marker on failed creates. Clearing it before
        // publishing FREE would hide an interrupted release, clearing it
        // afterwards could erase a new claim. Admission removes stale bits.
        words[self.occupied + index / 64].fetch_and(!bit(index), AcqRel);
        // Invalidate the old logical id *before* making this slot
        // claimable again, even by the same reader access.
        self.slot(index)[3].store(0, Release);
        let token = FREE | words[4].fetch_add(1, Relaxed);
        self.slot(index)[0].store(token, Release);
    }
    fn free(&self, index: usize, now: u64) {
        let ep = self.slot(index)[1].load(Acquire).wrapping_sub(1) as usize;
        if ep < self.plan.endpoints() && self.words()[16 + ep].load(Acquire) == CLAIM | index as u64
        {
            self.unlease(ep, now + self.plan.reuse_hold_ms);
        }
        self.free_slot(index);
    }
    pub fn pending(&self, m: Meta, access: u64) -> bool {
        m.slot < self.plan.max_sessions
            && (1..FREE).contains(&m.key.1)
            && self.slot(m.slot)[0].load(Acquire) == (CLAIM | access)
            && self.slot(m.slot)[3].load(Acquire) == m.key.1
    }
    // Preserve the slot and endpoint until the holder closes the original.
    // The high bit is outside the session id range, so a later credential
    // for the same logical registration cannot convert this into admission.
    pub fn reject(&self, m: Meta, access: u64) -> io::Result<()> {
        if !self.pending(m, access)
            || self.slot(m.slot)[3]
                .compare_exchange(m.key.1, FREE | m.key.1, AcqRel, Acquire)
                .is_err()
        {
            return Err(invalid("stale UDP terminal refusal"));
        }
        Ok(())
    }
    pub fn rejected(&self, m: Meta, access: u64) -> bool {
        m.slot < self.plan.max_sessions
            && (1..FREE).contains(&m.key.1)
            && self.slot(m.slot)[0].load(Acquire) == CLAIM | access
            && self.slot(m.slot)[3].load(Acquire) == FREE | m.key.1
    }
    pub fn admitted(&self, m: Meta) -> bool {
        m.slot < self.plan.max_sessions
            && (1..FREE).contains(&m.key.1)
            && self.slot(m.slot)[0].load(Acquire) == m.key.1
    }
    pub fn matches_transport(&self, m: Meta) -> bool {
        if !self.admitted(m) {
            return false;
        }
        let index = self.slot(m.slot)[1].load(Acquire).wrapping_sub(1) as usize;
        index < self.plan.endpoints()
            && self.endpoint(index) == m.source
            && self.words()[16 + index].load(Acquire) == CLAIM | m.slot as u64
    }
    pub fn release(&self, m: Meta) {
        if self.admitted(m) {
            self.free(m.slot, now_ms());
            self.words()[3].fetch_sub(1, Release);
        }
    }
    pub fn abort_create(&self, slot: usize, access: u64) {
        if slot < self.plan.max_sessions
            && (1..FREE).contains(&access)
            && self.slot(slot)[0].load(Acquire) == CLAIM | access
        {
            self.free(slot, now_ms());
        }
    }
    pub fn recover(&self, access: u64) {
        for (group, pending) in self.words()[self.pending..self.leased].iter().enumerate() {
            let mut bits = pending.load(Acquire);
            while bits != 0 {
                let index = group * 64 + bits.trailing_zeros() as usize;
                // After salvaging all complete frames a published claim
                // with no surviving owner represents a registration gap.
                // Ignore stale hint bits, unused reserves and partial claims.
                if index < self.plan.max_sessions && (1..FREE).contains(&access) {
                    let slot = self.slot(index);
                    if slot[0].load(Acquire) == CLAIM | access {
                        if slot[3].load(Acquire) != 0 && slot[1].load(Acquire) != 0 {
                            self.record_losses(1);
                        }
                        self.free(index, now_ms());
                    }
                }
                bits &= bits - 1;
            }
        }
    }
    pub fn last_slot(&self, slot: usize) -> u64 {
        self.slot(slot)[2].load(Acquire)
    }
    #[cfg(test)]
    pub fn last(&self, m: Meta) -> u64 {
        self.last_slot(m.slot)
    }
    pub fn load(&self, m: Meta, bytes: &mut [u8]) {
        if bytes.is_empty() {
            return;
        }
        let state = self.slot(m.slot);
        let version = state[4].load(Acquire);
        if version == 0 {
            bytes.fill(0);
            return;
        }
        for (word, chunk) in self.image(m.slot, version).iter().zip(bytes.chunks_mut(8)) {
            chunk.copy_from_slice(&word.load(Relaxed).to_le_bytes()[..chunk.len()])
        }
    }
    pub fn publish(&self, m: Meta, bytes: &[u8], now: u64) {
        let state = self.slot(m.slot);
        if !bytes.is_empty() {
            let current = state[4].load(Acquire);
            // Request callbacks often read correlation data without changing
            // it. Compare with the active image while it is still cache-hot.
            let changed = if current == 0 {
                bytes.iter().any(|&b| b != 0)
            } else {
                self.image(m.slot, current)
                    .iter()
                    .zip(bytes.chunks(8))
                    .any(|(word, chunk)| word.load(Relaxed).to_le_bytes()[..chunk.len()] != *chunk)
            };
            if changed {
                let version = 1 + (current & 1);
                for (word, chunk) in self.image(m.slot, version).iter().zip(bytes.chunks(8)) {
                    let mut b = [0; 8];
                    b[..chunk.len()].copy_from_slice(chunk);
                    word.store(u64::from_le_bytes(b), Relaxed);
                }
                state[4].store(version, Release);
            }
        }
        if state[2].load(Relaxed) != now {
            state[2].store(now, Release)
        }
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::memory::ZoneSpec;
    pub(in crate::process::udp) fn setup() -> (Store, Meta) {
        with_capacity(2)
    }
    pub(super) fn with_capacity(max_sessions: usize) -> (Store, Meta) {
        // Avoid contention between independent real-socket tests, including
        // the runtime fixtures that use the default start port.
        static FIRST: std::sync::atomic::AtomicU16 = std::sync::atomic::AtomicU16::new(13000);
        let first = FIRST.fetch_add(32, Relaxed);
        let plan = ManagedUdp {
            source_ips: vec!["127.0.0.1".parse().unwrap(), "::1".parse().unwrap()],
            source_port_first: first,
            max_sessions,
            extension_bytes: 13,
            ..Default::default()
        };
        let addr = "127.0.0.1:9200".parse().unwrap();
        let zone = plan.state_zone(&name(addr)).unwrap();
        let bytes = SharedMemory::minimum_zone_bytes(std::slice::from_ref(&zone)).unwrap();
        let shared = Arc::new(SharedMemory::create_with_zones(bytes, &[zone]).unwrap());
        (
            Store::new(&shared, addr, &plan).unwrap(),
            Meta {
                key: (addr, 11),
                slot: 1,
                partition: 0,
                client: addr,
                local: addr,
                source: SocketAddr::new(plan.source_ips[0], first),
                backend: addr,
            },
        )
    }
    #[test]
    fn last_free_slot_outside_a_busy_run_is_reachable() {
        let (store, meta) = with_capacity(129);
        for index in 1..129 {
            store.slot(index)[0].store(index as u64 + 1000, Release);
        }
        let (_, slot, _) = store
            .create(meta.backend, 10, now_ms())
            .expect("last free slot");
        assert_eq!(slot, 0);
    }
    #[test]
    fn free_endpoint_after_a_busy_run_is_reachable() {
        let (store, meta) = setup();
        for lease in &store.words()[16..16 + 128] {
            lease.store(CLAIM, Release);
        }
        let (_, _, socket) = store
            .create(meta.backend, 10, now_ms())
            .expect("free endpoint");
        assert!(socket.local_addr().unwrap().port() >= store.plan.source_port_first + 128);
    }
    #[test]
    fn registration_must_match_the_claimed_session_id() {
        let (store, mut meta) = setup();
        let (id, slot, socket) = store.create(meta.backend, 10, now_ms()).unwrap();
        meta.slot = slot;
        meta.source = socket.local_addr().unwrap();
        meta.key.1 = id + 1;
        assert!(store.admit(meta, 10).is_err());
        meta.key.1 = id;
        store.admit(meta, 10).unwrap();
    }
    #[test]
    fn a_changed_layout_cannot_attach_to_an_equal_sized_region() {
        let plan = ManagedUdp {
            max_sessions: 2,
            ..Default::default()
        };
        let addr = "127.0.0.1:9200".parse().unwrap();
        let zone = ZoneSpec::atomic(name(addr), plan.state_bytes().unwrap());
        let bytes = SharedMemory::minimum_zone_bytes(std::slice::from_ref(&zone)).unwrap();
        let shared = Arc::new(SharedMemory::create_with_zones(bytes, &[zone]).unwrap());
        assert!(Store::new(&shared, addr, &plan).is_err());
    }
    #[test]
    fn a_stale_or_zero_claim_cannot_consume_a_slot() {
        let (store, meta) = setup();
        assert!(store.create(meta.backend, 0, now_ms()).is_none());
        store.words()[0].store(u64::MAX, Relaxed);
        assert!(store.create(meta.backend, 1, now_ms()).is_none());
        assert_eq!(store.words()[0].load(Acquire), u64::MAX);
    }
    #[test]
    fn rejected_backend_does_not_reserve_or_quarantine_local_ports() {
        let (store, _) = setup();
        for addr in [
            "255.255.255.255:9111",
            "[::ffff:127.0.0.1]:9111",
            "127.0.0.1:0",
        ] {
            assert!(store.create(addr.parse().unwrap(), 11, now_ms()).is_none());
            assert_eq!(store.words()[0].load(Acquire), 0);
        }
    }
    #[cfg(windows)]
    #[test]
    fn windows_upstream_binding_is_exclusive() {
        use socket2::{Domain, Protocol, Socket, Type};
        let (store, meta) = setup();
        let (_, _, upstream) = store.create(meta.backend, 11, now_ms()).unwrap();
        let duplicate = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP)).unwrap();
        duplicate.set_reuse_address(true).unwrap();
        assert!(
            duplicate
                .bind(&upstream.local_addr().unwrap().into())
                .is_err()
        );
    }
    #[test]
    fn pending_publication_and_reclamation_are_safe_at_each_crash_point() {
        let (store, mut meta) = setup();
        let words = store.words();
        let owner = &store.slot(1)[0];
        // A worker died before and then just after publishing the claim.
        words[store.pending].fetch_or(bit(1), AcqRel);
        store.recover(12);
        assert_eq!(owner.load(Acquire), 0);
        owner.store(CLAIM | 12, Release);
        store.recover(12);
        let old_free = owner.load(Acquire);
        assert_eq!(old_free & FREE, FREE);
        // The stale endpoint index of a previous incarnation now belongs
        // to a different worker, which must survive this recovery.
        assert_eq!(store.claim_slot(2, 13), Some(0));
        words[16].store(CLAIM, Release);
        words[store.leased].fetch_or(bit(0), AcqRel);
        store.slot(0)[1].store(1, Release);
        store.slot(1)[1].store(1, Release);
        assert_eq!(store.claim_slot(3, 14), Some(1));
        store.recover(14);
        assert_eq!(words[16].load(Acquire), CLAIM);
        assert_eq!(words[store.leased].load(Acquire), bit(0));
        assert_eq!(store.slot(0)[0].load(Acquire), CLAIM | 13);
        assert!(
            owner
                .compare_exchange(old_free, CLAIM | 14, AcqRel, Relaxed)
                .is_err()
        );
        store.recover(13);
        assert_eq!(words[store.leased].load(Acquire), 0);
        assert!(words[16].load(Acquire) < CLAIM);
        let (id, slot, socket) = store.create(meta.backend, 15, now_ms()).unwrap();
        meta.slot = slot;
        meta.key.1 = id;
        meta.source = socket.local_addr().unwrap();
        assert!(!store.admitted(meta));
        store.admit(meta, 15).unwrap();
        store.abort_create(slot, 15);
        assert!(store.admitted(meta));
        store.release(meta);
        assert!(!store.admitted(meta));
    }
    #[test]
    fn concurrent_claims_and_recovery_reuse_the_entire_pool() {
        let (store, _) = with_capacity(257);
        for turn in 0..4 {
            let base = 1 + turn * 4;
            let sets = std::thread::scope(|scope| {
                let handles: Vec<_> = (base..base + 4)
                    .map(|access| {
                        let store = &store;
                        scope.spawn(move || {
                            std::iter::from_fn(|| store.claim_slot(1, access)).collect::<Vec<_>>()
                        })
                    })
                    .collect();
                handles
                    .into_iter()
                    .flat_map(|handle| handle.join().unwrap())
                    .collect::<Vec<_>>()
            });
            assert_eq!(sets.len(), 257);
            assert_eq!(
                sets.into_iter()
                    .collect::<std::collections::BTreeSet<_>>()
                    .len(),
                257
            );
            for access in base..base + 4 {
                store.recover(access);
            }
        }
    }
    #[test]
    fn a_quarantined_run_advances_the_search_and_expiry_restores_capacity() {
        let (store, meta) = setup();
        let now = now_ms();
        assert_eq!(store.last_issued(), 0);
        for lease in &store.words()[16..16 + PROBE_BUDGET] {
            lease.store(now + 1000, Release);
        }
        assert!(store.create(meta.backend, 21, now).is_none());
        let checkpoint = store.last_issued();
        assert_eq!(checkpoint, 1);
        let (id, slot, socket) = store.create(meta.backend, 21, now).expect("next range");
        assert!(id > checkpoint);
        assert_eq!(id, store.last_issued());
        let after_run = usize::from(store.plan.source_port_first) + PROBE_BUDGET;
        assert!(usize::from(socket.local_addr().unwrap().port()) >= after_run);
        store.abort_create(slot, 21);
        store.words()[1].store(0, Relaxed);
        let (_, _, socket) = store
            .create(meta.backend, 21, now + 1000)
            .expect("expired lease");
        assert!(usize::from(socket.local_addr().unwrap().port()) < after_run);
    }
    #[test]
    fn mixed_source_families_do_not_starve_the_second_pool() {
        let (store, _) = setup();
        let backend = "[::1]:9111".parse().unwrap();
        let (_, _, socket) = store.create(backend, 12, now_ms()).expect("IPv6 session");
        assert!(socket.local_addr().unwrap().is_ipv6());
    }
    #[test]
    fn steady_admission_leaves_room_for_each_source_pool_at_full_session_count() {
        let plan = ManagedUdp {
            source_ips: vec!["127.2.99.1".parse().unwrap(), "127.2.99.2".parse().unwrap()],
            source_port_first: 15000,
            source_port_last: 15031,
            max_sessions: 48,
            owner_partitions: 8,
            ..Default::default()
        };
        let addr = "127.0.0.1:9200".parse().unwrap();
        let zone = plan.state_zone(&name(addr)).unwrap();
        let bytes = SharedMemory::minimum_zone_bytes(std::slice::from_ref(&zone)).unwrap();
        let shared = Arc::new(SharedMemory::create_with_zones(bytes, &[zone]).unwrap());
        let store = Store::new(&shared, addr, &plan).unwrap();
        let sockets: Vec<_> = (0..48)
            .map(|_| store.create(addr, 1, now_ms()).unwrap().2)
            .collect();
        let rows: Vec<_> = (0..8).map(|q| (q, 1)).collect();
        let batch = store
            .reserve(Kind::Candidate, 2, 2, &rows)
            .expect("per-source standby floor");
        assert_eq!(batch.count(), 16);
        assert!(batch.valid(&store));
        assert_eq!(sockets.len(), 48);
        batch.retract(&store);
    }
    #[test]
    fn a_missing_local_address_does_not_starve_other_ips_in_the_family() {
        let missing = "192.0.2.1".parse::<std::net::IpAddr>().unwrap();
        if !UdpSocket::bind((missing, 0))
            .is_err_and(|err| err.kind() == io::ErrorKind::AddrNotAvailable)
        {
            // Hosts permitting nonlocal binds do not exercise this case.
            return;
        }
        let plan = ManagedUdp {
            source_ips: vec![missing, "127.0.0.1".parse().unwrap()],
            source_port_first: 15000,
            ..Default::default()
        };
        let addr = "127.0.0.1:9200".parse().unwrap();
        let zone = plan.state_zone(&name(addr)).unwrap();
        let bytes = SharedMemory::minimum_zone_bytes(std::slice::from_ref(&zone)).unwrap();
        let shared = Arc::new(SharedMemory::create_with_zones(bytes, &[zone]).unwrap());
        let store = Store::new(&shared, addr, &plan).unwrap();
        let (_, _, socket) = store.create(addr, 12, now_ms()).expect("healthy source");
        assert_eq!(socket.local_addr().unwrap().ip(), plan.source_ips[1]);
    }
    #[test]
    fn interrupted_extension_write_preserves_last_complete_image() {
        let (store, meta) = setup();
        let mut scratch = [123; 13];
        store.load(meta, &mut scratch);
        assert_eq!(scratch, [0; 13]);
        store.publish(meta, &[32; 13], 191);
        store.image(meta.slot, 2)[0].store(u64::MAX, Relaxed);
        store.load(meta, &mut scratch);
        assert_eq!(scratch, [32; 13]);
        store.publish(meta, &[71; 13], 195);
        store.load(meta, &mut scratch);
        assert_eq!(scratch, [71; 13]);
        assert_eq!(store.last(meta), 195);
    }
    #[test]
    fn unchanged_request_state_updates_only_last_activity() {
        let (store, meta) = setup();
        let version = &store.slot(meta.slot)[4];
        store.publish(meta, &[0; 13], 10);
        assert_eq!(version.load(Acquire), 0);
        store.publish(meta, &[1; 13], 20);
        let first = version.load(Acquire);
        assert_ne!(first, 0);
        store.publish(meta, &[1; 13], 30);
        assert_eq!(version.load(Acquire), first);
        assert_eq!(store.last(meta), 30);
        let mut state = [1; 13];
        state[12] = 7;
        store.publish(meta, &state, 40);
        assert_ne!(version.load(Acquire), first);
        let mut scratch = [0; 13];
        store.load(meta, &mut scratch);
        assert_eq!(state, scratch);
    }
    #[test]
    fn recovery_only_frees_unregistered_slots_and_quarantines_the_endpoint() {
        let (store, meta) = setup();
        let slot = store.slot(meta.slot);
        slot[0].store(CLAIM | 17, Release);
        slot[1].store(1, Release);
        slot[3].store(11, Release);
        let endpoint = &store.words()[16];
        endpoint.store(CLAIM | 1, Release);
        assert!(store.admit(meta, 16).is_err());
        store.recover(16);
        assert_eq!(slot[0].load(Acquire), CLAIM | 17);
        store.admit(meta, 17).unwrap();
        store.recover(17);
        assert_eq!(slot[0].load(Acquire), 11);
        let before = now_ms();
        store.release(meta);
        assert!(endpoint.load(Acquire) >= before + store.plan.reuse_hold_ms);
        assert_eq!(slot[0].load(Acquire) & (CLAIM | FREE), FREE);
        endpoint.store(CLAIM | 1, Release);
        assert_eq!(store.claim_slot(1, 18), Some(1));
        store.recover(18);
        assert_eq!(slot[0].load(Acquire) & (CLAIM | FREE), FREE);
        assert!(endpoint.load(Acquire) < CLAIM);
    }
}
