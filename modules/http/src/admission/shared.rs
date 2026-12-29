//! Worker-private access to the master's admission table. No locks are
//! held across callbacks, I/O, or a return to the event loop.
use super::table::{self, Owner, Table};
use super::{
    Deferred, Refusals, SMALL_HTTP1_CHARGE, STATIC_HTTP1_CHARGE, StreamAdmission, Transport,
    can_reuse_http1,
};
use crate::HttpConfig;
use aeg_maia::memory::{LayoutKind, Region, RegionSpec, SharedMemory};
use std::collections::BTreeMap;
use std::hash::RandomState;
use std::net::IpAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

const NAME: &str = "http::admission";

// Reserve 72 bytes of every 128 bytes for connection, IP and owner records.
// The rest leaves space for the upstream pool, region locks and other modules.
const BYTES_PER_SLOT: usize = 128;

pub(crate) fn capacity(bytes: usize) -> usize {
    (bytes / BYTES_PER_SLOT).min(131_072)
}

fn stream_reserve(config: &HttpConfig) -> usize {
    // Keep the layout stable across protocol switches. Reserve room for
    // one fully multiplexed connection in addition to connection records.
    if config.supports("v2") || config.supports("v3") {
        return config.max_concurrent_streams as usize;
    }
    // Ordinary upstreams can fall back to their downstream lease. A health
    // probe has no such lease and needs a worker buffer record even on v1.
    let active = |version, health: Option<&crate::ProxyHealthConfig>| {
        version != crate::ProxyHttpVersion::V1 && health.is_some_and(|h| h.path.is_some())
    };
    usize::from(
        config.all_routes().any(|route| {
            active(
                route.proxy_http_version.unwrap_or_default(),
                route.proxy_health.as_ref(),
            )
        }) || config
            .referenced_upstreams()
            .values()
            .any(|(group, version)| active(*version, group.health.as_ref())),
    )
}

pub(crate) fn region(config: &HttpConfig, bytes: usize) -> Result<RegionSpec, String> {
    let capacity = capacity(bytes);
    let streams = stream_reserve(config);
    let required = config.max_connections + streams;
    if config.has_listeners() && required > capacity {
        return Err(format!(
            "HTTP max_connections = {} plus {streams} stream records exceeds shared capacity {capacity}, set memory.region_bytes to at least {}",
            config.max_connections,
            required * BYTES_PER_SLOT
        ));
    }
    Ok(RegionSpec {
        name: "admission".into(),
        bytes: table::size(capacity),
    })
}

// Shared by all mandatory reservations in one worker turn, not per socket.
// A preempted lock holder must not stall an entire batch of connections.
const RETRY_BUDGET: Duration = Duration::from_millis(2);

#[derive(PartialEq)]
enum AccessError {
    Busy,
    Failed,
}

enum Storage {
    Mapping(Region),
    // Test the same accounting without requiring a Linux process backend.
    #[cfg(test)]
    Fixture(Vec<u8>),
}

// Contention can delay a refund but must never increase available credit.
// Coalesce to one pending refund per still charged lease.
#[derive(Default)]
struct Refund {
    close: bool,
    finish: bool,
    validated: bool,
    shrink: Option<usize>,
}

// Direct QUIC streams have no per-stream IP. A never-charged child
// record belongs only to the worker incarnation, even across connections.
// Keep the actual record linked and counted until reused or refunded.
#[derive(Default)]
struct H3Slots {
    slots: Vec<usize>,
    capacity: usize,
    idle: u8,
    unchecked: u8,
    remaining: usize,
}

impl H3Slots {
    // At most one receive batch per worker and 1/16 of the generation's
    // stream allowance in aggregate. Stop caching near either the local
    // stream ceiling or the physical ceiling shared by all generations.
    const MAX: usize = 64;
    const SPARE: usize = 1024;
    const HITS: usize = 128;
    // Allow intervening ACK-only turns between receive bursts.
    const IDLE_TURNS: u8 = 4;
    // A single trickle of traffic must not pin a previous burst's slots
    // for hundreds of turns while a peer is short on capacity.
    const CHECK_TURNS: u8 = 8;

    fn expired(&self) -> bool {
        self.capacity == 0 || self.slots.len() > self.capacity || self.idle > Self::IDLE_TURNS
    }

    fn begin_turn(&mut self, workers: usize, limit: usize) -> bool {
        self.capacity = if cfg!(all(target_os = "linux", target_pointer_width = "64"))
            && workers > 1
            && limit > Self::SPARE
        {
            (limit / 16 / workers).min(Self::MAX)
        } else {
            0
        };
        self.idle = self.idle.saturating_add(1);
        self.unchecked = self.unchecked.saturating_add(1);
        if self.expired() || self.unchecked >= Self::CHECK_TURNS {
            // A failed flush must leave the slots charged but ineligible.
            self.remaining = 0;
            return !self.slots.is_empty();
        }
        false
    }

    // Run under the region lock, before any update that might need a slot.
    // No single operation allocates more than one record. A hit spends no
    // new capacity. Periodically force a fresh check even under steady load.
    fn settle(&mut self, table: &mut Table<'_>, limit: usize) -> usize {
        self.unchecked = 0;
        let spare = self.capacity != 0 && table.spare_streams(limit) > Self::SPARE;
        self.remaining = if spare { Self::HITS } else { 0 };
        if self.slots.is_empty() || (spare && !self.expired()) {
            return 0;
        }
        let count = self.slots.len();
        for id in self.slots.drain(..) {
            table.release(id, true);
        }
        count
    }
}

pub(super) struct Shared {
    h3: H3Slots,
    storage: Storage,
    hash: RandomState,
    owner: Owner,
    capacity: usize,
    stream_limit: usize,
    precharge_h2: bool,
    budget: usize,
    static_http1: bool,
    clock: (Instant, u64),
    reaped: Arc<BTreeMap<usize, u64>>,
    refunds: BTreeMap<usize, Refund>,
    failed: bool,
    retry_left: Duration,
    refusals: Refusals,
    last_report: Option<Instant>,
    last_deferral: Option<Instant>,
    #[cfg(test)]
    probes: usize,
    #[cfg(test)]
    pub(super) fixture_busy: bool,
}

impl Shared {
    pub(super) fn new(
        memory: Arc<SharedMemory>,
        config: &HttpConfig,
        capacity: usize,
        hash: RandomState,
        slot: usize,
        incarnation: u64,
    ) -> Result<Self, String> {
        let region = memory
            .region(NAME)
            .map_err(|e| format!("HTTP admission: {e}"))?;
        let spec = region.spec();
        if spec.kind != LayoutKind::Raw || spec.shards != 1 || spec.bytes != table::size(capacity) {
            return Err("missing or invalid HTTP admission region".into());
        }
        let mut shared = Self::open(
            Storage::Mapping(region),
            capacity,
            config,
            hash,
            slot,
            incarnation,
        );
        // Warm the free lists before activation. A busy region here simply
        // means another worker is initializing it or using it on a respawn.
        let _ = shared.access(|_| ());
        if shared.failed {
            return Err("HTTP admission region unavailable".into());
        }
        Ok(shared)
    }

    fn open(
        storage: Storage,
        capacity: usize,
        config: &HttpConfig,
        hash: RandomState,
        slot: usize,
        incarnation: u64,
    ) -> Self {
        Self {
            h3: H3Slots::default(),
            storage,
            hash,
            owner: Owner {
                slot,
                incarnation,
                offset: 0,
            },
            capacity,
            stream_limit: capacity.saturating_sub(config.max_connections),
            precharge_h2: config.max_buffer_bytes / config.max_connections.max(1)
                >= super::MIN_AVERAGE_BUDGET,
            budget: config.max_buffer_bytes,
            static_http1: can_reuse_http1(config)
                && config.all_routes().any(|route| route.static_root.is_some()),
            clock: crate::clock::origin(),
            reaped: Arc::default(),
            refunds: BTreeMap::new(),
            failed: false,
            retry_left: RETRY_BUDGET,
            refusals: Refusals::default(),
            last_report: None,
            last_deferral: None,
            #[cfg(test)]
            probes: 0,
            #[cfg(test)]
            fixture_busy: false,
        }
    }

    #[cfg(test)]
    pub(super) fn fixture(budget: usize) -> Self {
        let config = HttpConfig {
            max_buffer_bytes: budget,
            ..Default::default()
        };
        let capacity = config.max_connections + 1024;
        Self::open(
            Storage::Fixture(vec![0; table::size(capacity)]),
            capacity,
            &config,
            RandomState::new(),
            0,
            1,
        )
    }

    pub(super) fn acquire(
        &mut self,
        ip: Option<IpAddr>,
        limit: usize,
        max_connections: usize,
        transport: Transport,
        proxy_http1: bool,
    ) -> Option<(usize, usize)> {
        let mut owner = self.owner;
        let budget = self.budget;
        let reserve = if transport.plain_http1() && self.static_http1 {
            STATIC_HTTP1_CHARGE
        } else if proxy_http1 {
            SMALL_HTTP1_CHARGE
        } else {
            0
        };
        let result = self
            .reserve(|table| {
                let id = if matches!(transport, Transport::Quic) {
                    table.acquire_handshake(&mut owner, ip, limit, max_connections)
                } else {
                    table.acquire(&mut owner, ip, limit, max_connections)
                }?;
                // Use the same region lock as the connection reservation.
                // Leave at least half the budget for demand-driven growth,
                // including other workers and overlapping generations.
                let charged = if reserve != 0
                    && table.free_bytes(budget) >= budget / 2 + reserve
                    && table.retain(id, budget, reserve)
                {
                    reserve
                } else {
                    0
                };
                Some((id, charged))
            })
            .ok()?;
        self.owner = owner;
        result
    }

    pub(super) fn upstream_buffers(&mut self) -> Option<usize> {
        let mut owner = self.owner;
        let limit = self.stream_limit;
        let result = self
            .reserve(|table| table.upstream_buffers(&mut owner, limit))
            .ok()?;
        self.owner = owner;
        result
    }

    pub(super) fn recycle_h3(&mut self, id: usize) -> bool {
        if self.h3.remaining == 0
            || self.h3.slots.len() >= self.h3.capacity
            || self.failed
            || !self.refunds.is_empty()
        {
            return false;
        }
        self.h3.idle = 0;
        self.h3.slots.push(id);
        true
    }

    pub(super) fn stream(
        &mut self,
        parent: usize,
        policy: StreamAdmission,
        _clean_h3: bool,
    ) -> Result<Option<(usize, usize)>, Deferred> {
        // A hint can disqualify a paid slot but can never grant a new one.
        #[cfg(all(target_os = "linux", target_pointer_width = "64"))]
        if _clean_h3
            && self.h3.remaining != 0
            && !self.h3.slots.is_empty()
            && self.free_hint().is_some()
        {
            self.h3.remaining -= 1;
            return Ok(Some((self.h3.slots.pop().unwrap(), 0)));
        }
        let limit = self.stream_limit;
        let budget = self.budget;
        let precharge = self.precharge_h2 && matches!(policy, StreamAdmission::Http2 { .. });
        let allocate = |table: &mut Table<'_>| {
            let id = table.stream(parent, limit)?;
            // HTTP/2 queues decoded heads before polling them. Pay for
            // the first small head while we still own the slot lock.
            const HEAD: usize = 512;
            let charge = if precharge
                && table.free_bytes(budget) >= HEAD + super::MIN_SPARE_BUFFER
                && table.retain(id, budget, HEAD)
            {
                HEAD
            } else {
                0
            };
            Some((id, charge))
        };
        // Once the worker's retry budget is spent, don't spin and yield
        // for every stream in a receive batch. The final attempt still
        // gets the full probe sequence.
        let can_defer = matches!(
            policy,
            StreamAdmission::Http3 | StreamAdmission::Http2 { can_defer: true }
        );
        let result = if can_defer && self.retry_left.is_zero() {
            self.access_bounded(1, allocate)
        } else {
            self.try_reserve(allocate)
        };
        match result {
            Ok(id) => Ok(id),
            Err(AccessError::Failed) => Ok(None),
            Err(AccessError::Busy) => {
                let deferred = match policy {
                    StreamAdmission::Immediate | StreamAdmission::Http2 { can_defer: false } => {
                        self.refusals.busy = self.refusals.busy.saturating_add(1);
                        return Ok(None);
                    }
                    StreamAdmission::Http2 { can_defer: true } => &mut self.refusals.h2_deferred,
                    StreamAdmission::Http3 => &mut self.refusals.h3_deferred,
                };
                *deferred = deferred.saturating_add(1);
                Err(Deferred)
            }
        }
    }

    fn reserve<T>(&mut self, update: impl FnMut(&mut Table<'_>) -> T) -> Result<T, AccessError> {
        let result = self.try_reserve(update);
        if matches!(result, Err(AccessError::Busy)) {
            self.refusals.busy = self.refusals.busy.saturating_add(1);
        }
        result
    }

    // Only an unexecuted operation can be busy. In particular Ok(false)
    // or Ok(None) is a real refusal, and a failed repair is terminal even
    // if the update already ran. Never replay the operation in either case.
    fn try_reserve<T>(
        &mut self,
        mut update: impl FnMut(&mut Table<'_>) -> T,
    ) -> Result<T, AccessError> {
        let mut result = self.access(&mut update);
        if matches!(result, Err(AccessError::Busy)) && !self.retry_left.is_zero() {
            let start = Instant::now();
            loop {
                std::thread::yield_now();
                result = self.access(&mut update);
                if !matches!(result, Err(AccessError::Busy)) || start.elapsed() >= self.retry_left {
                    break;
                }
            }
            self.retry_left = self.retry_left.saturating_sub(start.elapsed());
        }
        result
    }

    // Reservations get a bounded sequence of probes before the extra
    // per-turn retry budget. Hints and per-request refunds only probe once.
    fn access<T>(&mut self, update: impl FnOnce(&mut Table<'_>) -> T) -> Result<T, AccessError> {
        self.access_bounded(64, update)
    }

    fn access_bounded<T>(
        &mut self,
        attempts: usize,
        update: impl FnOnce(&mut Table<'_>) -> T,
    ) -> Result<T, AccessError> {
        if self.failed {
            return Err(AccessError::Failed);
        }
        // An earlier request on this lease may still hold an IP slot.
        // Always settle queued refunds before reusing any record.
        let apply = |table: &mut Table<'_>| {
            let work = 128 - self.h3.settle(table, self.stream_limit);
            for _ in 0..work {
                let Some((id, refund)) = self.refunds.pop_first() else {
                    break;
                };
                if refund.close || refund.finish {
                    table.release(id, refund.close);
                }
                if !refund.close {
                    if refund.validated {
                        table.validated(id);
                    }
                    if let Some(bytes) = refund.shrink {
                        table.retain(id, self.budget, bytes);
                    }
                }
            }
            self.refunds.is_empty().then(|| update(table))
        };
        #[cfg(not(test))]
        let Storage::Mapping(region) = &self.storage;
        #[cfg(test)]
        let region = match &mut self.storage {
            Storage::Mapping(region) => region,
            Storage::Fixture(_) if self.fixture_busy => return Err(AccessError::Busy),
            Storage::Fixture(bytes) => {
                return apply(&mut Table::open(bytes, self.capacity, &self.hash, false))
                    .ok_or(AccessError::Busy);
            }
        };
        for attempt in 1..=attempts {
            #[cfg(test)]
            {
                self.probes += 1;
            }
            let mut guard = match region.try_lock_immediate(0) {
                Ok(Some(guard)) => guard,
                Ok(None) => {
                    // No delay after the last miss, including one-shot refunds.
                    // Space Linux probes without stacking the Region's pauses
                    // on top of this bounded retry policy.
                    if cfg!(target_os = "linux") && attempt == attempts {
                        continue;
                    }
                    if attempt % 16 == 0 {
                        // Give a preempted holder a chance on busy hosts.
                        std::thread::yield_now();
                    } else {
                        let spins = if cfg!(target_os = "linux") {
                            1 << attempt.min(3)
                        } else {
                            1
                        };
                        for _ in 0..spins {
                            std::hint::spin_loop();
                        }
                    }
                    continue;
                }
                Err(_) => {
                    self.failed = true;
                    return Err(AccessError::Failed);
                }
            };
            let recover = guard.begin_update() || guard.owner_died();
            #[cfg(any(windows, all(target_os = "linux", target_pointer_width = "64")))]
            let mut hint = 0;
            let result = guard.with_bytes(|bytes| {
                let mut table = Table::try_open(bytes, self.capacity, &self.hash, recover)?;
                let result = apply(&mut table);
                #[cfg(any(windows, all(target_os = "linux", target_pointer_width = "64")))]
                {
                    hint = table.usage_hint();
                }
                Some(result)
            });
            let Some(result) = result else {
                guard.quarantine();
                self.failed = true;
                return Err(AccessError::Failed);
            };
            if guard.owner_died() && guard.make_consistent().is_err() {
                self.failed = true;
                return Err(AccessError::Failed);
            }
            #[cfg(any(windows, all(target_os = "linux", target_pointer_width = "64")))]
            guard.set_hint(hint);
            guard.commit_update();
            return result.ok_or(AccessError::Busy);
        }
        Err(AccessError::Busy)
    }

    pub(super) fn admit_head(
        &mut self,
        id: usize,
        ip: IpAddr,
        limit: usize,
        can_defer: bool,
    ) -> Result<bool, Deferred> {
        #[cfg(target_os = "linux")]
        let update = {
            let ip = table::prepare_ip(ip, &self.hash, self.capacity);
            move |table: &mut Table<'_>| table.admit_prepared(id, ip, limit)
        };
        #[cfg(not(target_os = "linux"))]
        let update = |table: &mut Table<'_>| table.admit_head(id, ip, limit);
        if !can_defer {
            return Ok(self.reserve(update).unwrap_or(false));
        }
        let result = if self.retry_left.is_zero() {
            self.access_bounded(1, update)
        } else {
            self.try_reserve(update)
        };
        match result {
            Ok(admitted) => Ok(admitted),
            Err(AccessError::Failed) => Ok(false),
            Err(AccessError::Busy) => {
                self.refusals.h1_deferred = self.refusals.h1_deferred.saturating_add(1);
                Err(Deferred)
            }
        }
    }

    // A pending refund can leave a lease's local charge below its shared
    // record. Reconcile it under the lock before using the local value.
    #[cfg(any(windows, all(target_os = "linux", target_pointer_width = "64")))]
    fn free_hint(&self) -> Option<usize> {
        if self.failed || !self.refunds.is_empty() {
            return None;
        }
        #[cfg(not(test))]
        let Storage::Mapping(region) = &self.storage;
        #[cfg(test)]
        let region = match &self.storage {
            Storage::Mapping(region) => region,
            Storage::Fixture(_) => return None,
        };
        let used = region.hint()? - 1;
        Some(self.budget.saturating_sub(used as usize))
    }

    pub(super) fn available(&mut self, id: usize, _charged: usize) -> usize {
        #[cfg(any(windows, all(target_os = "linux", target_pointer_width = "64")))]
        if let Some(free) = self.free_hint() {
            return free.saturating_add(_charged);
        }
        let budget = self.budget;
        // Do not synthesize a zero limit for an idle keep-alive during
        // contention. Growth must still be committed by retain() this turn.
        self.access_bounded(1, |table| table.available(id, budget))
            .unwrap_or(budget)
    }

    #[cfg(target_os = "linux")]
    pub(super) fn active_connections(&mut self) -> Option<usize> {
        self.access_bounded(1, |table| table.active_connections())
            .ok()
    }

    pub(super) fn sample_free_bytes(&mut self) -> Option<usize> {
        #[cfg(any(windows, all(target_os = "linux", target_pointer_width = "64")))]
        if let Some(free) = self.free_hint() {
            return Some(free);
        }
        let budget = self.budget;
        self.access_bounded(1, |table| table.free_bytes(budget))
            .ok()
    }

    pub(super) fn free_bytes(&mut self) -> usize {
        // Optional growth cannot justify retrying or assuming spare capacity.
        self.sample_free_bytes().unwrap_or(0)
    }

    pub(super) fn validated(&mut self, id: usize) {
        if self.access(|table| table.validated(id)).is_err() {
            self.refunds.entry(id).or_default().validated = true;
        }
    }

    pub(super) fn migrate(&mut self, id: usize, ip: IpAddr, limit: usize) -> bool {
        self.reserve(|table| table.migrate(id, ip, limit))
            .unwrap_or(false)
    }

    pub(super) fn release(&mut self, id: usize, close: bool) {
        // A deferred refund stays charged until the next successful access.
        // Never yield the worker while returning capacity to a busy table.
        if self
            .access_bounded(1, |table| table.release(id, close))
            .is_err()
        {
            let refund = self.refunds.entry(id).or_default();
            refund.close |= close;
            refund.finish = true;
        }
    }

    pub(super) fn grow(&mut self, id: usize, bytes: usize, extra: usize) -> Option<usize> {
        let budget = self.budget;
        let result = self.reserve(|table| {
            // Choose optional headroom under the same lock as the charge.
            // Never reject a real allocation merely because the extra won't fit.
            let charge = if extra != 0
                && table.available(id, budget).saturating_sub(bytes)
                    >= extra + super::MIN_SPARE_BUFFER
            {
                bytes + extra
            } else {
                bytes
            };
            table.retain(id, budget, charge).then_some(charge)
        });
        if result == Ok(None) {
            self.refusals.buffer = self.refusals.buffer.saturating_add(1);
        }
        result.ok().flatten()
    }

    pub(super) fn retain(&mut self, id: usize, old: usize, bytes: usize) -> bool {
        if bytes > old {
            return self.grow(id, bytes, 0).is_some();
        }
        let budget = self.budget;
        match self.access_bounded(1, |table| table.retain(id, budget, bytes)) {
            Ok(result) => result,
            Err(AccessError::Busy) => {
                self.refunds.entry(id).or_default().shrink = Some(bytes);
                true
            }
            Err(AccessError::Failed) => false,
        }
    }

    pub(super) fn warning(&mut self, now: Instant, count: u64) -> Option<Option<u64>> {
        let ms = self.clock.1 + now.saturating_duration_since(self.clock.0).as_millis() as u64;
        self.access(|table| table.warning(ms, count)).ok()
    }

    pub(super) fn flush(
        &mut self,
        reaped: Arc<BTreeMap<usize, u64>>,
        h3_workers: usize,
    ) -> Result<Option<Refusals>, String> {
        self.retry_left = RETRY_BUDGET;
        let check_slots = self.h3.begin_turn(h3_workers, self.stream_limit);
        if !Arc::ptr_eq(&self.reaped, &reaped)
            && (reaped.is_empty() || self.access(|table| table.reap(&reaped)) == Ok(true))
        {
            self.reaped = reaped;
        }
        if (check_slots && self.h3.unchecked != 0) || !self.refunds.is_empty() {
            let _ = self.access(|_| ());
        }
        if self.failed {
            return Err("HTTP admission region unavailable".into());
        }
        // Report per worker without needing the very lock that was busy.
        let refused = self.refusals.busy != 0 || self.refusals.buffer != 0;
        let deferred = self.refusals.deferred();
        if !refused && !deferred {
            return Ok(None);
        }
        // A deferred request may still fail on a later tick. Never let an
        // informational message suppress the first actual refusal warning.
        let now = Instant::now();
        let due = |last: Option<Instant>| {
            last.is_none_or(|at| now.duration_since(at) >= Duration::from_secs(1))
        };
        let mut report = Refusals::default();
        if refused && due(self.last_report) {
            self.last_report = Some(now);
            report.busy = std::mem::take(&mut self.refusals.busy);
            report.buffer = std::mem::take(&mut self.refusals.buffer);
        }
        if deferred && due(self.last_deferral) {
            self.last_deferral = Some(now);
            report.h1_deferred = std::mem::take(&mut self.refusals.h1_deferred);
            report.h2_deferred = std::mem::take(&mut self.refusals.h2_deferred);
            report.h3_deferred = std::mem::take(&mut self.refusals.h3_deferred);
        }
        Ok((report.busy != 0 || report.buffer != 0 || report.deferred()).then_some(report))
    }
}

#[cfg(test)]
mod layout_tests {
    use super::*;
    use crate::admission::Admission;

    fn static_worker(config: &HttpConfig) -> Admission {
        let slots = config.max_connections;
        Admission::with_usage(Shared::open(
            Storage::Fixture(vec![0; table::size(slots)]),
            slots,
            config,
            RandomState::new(),
            0,
            1,
        ))
    }

    pub(super) fn static_config() -> HttpConfig {
        HttpConfig {
            max_connections: 4,
            max_buffer_bytes: 4 * 32 * 1024,
            routes: vec![
                crate::RouteConfig::default(),
                crate::RouteConfig {
                    path: "/assets/".into(),
                    static_root: Some("www".into()),
                    ..Default::default()
                },
            ],
            ..Default::default()
        }
    }

    #[test]
    fn static_http1_credit_survives_route_compilation_and_counts_against_the_budget() {
        let mut config = static_config();
        let admission = static_worker(&config);
        // The worker discards the parsed routes after building its handlers.
        config.routes.clear();
        let hint = admission.buffer_hint();
        let budget = config.max_buffer_bytes;
        let mut a = admission
            .acquire("192.0.2.1:1".parse().unwrap(), &config)
            .unwrap();
        assert_eq!(hint.free_bytes(), budget - 2048);
        for retained in [40, 1152, 1400, 40, 1152] {
            assert!(a.retain(retained));
            assert_eq!(hint.free_bytes(), budget - 2048);
        }
        assert!(a.retain(0));
        assert_eq!(hint.free_bytes(), budget);
        assert!(a.retain(4096));
        assert!(a.retain(40));
        assert_eq!(hint.free_bytes(), budget - 40);
        // The bytes would fit, but spare credit must yield to actual demand.
        assert!(a.retain(budget / 2));
        let mut b = admission
            .acquire("192.0.2.2:1".parse().unwrap(), &config)
            .unwrap();
        assert_eq!(hint.free_bytes(), budget / 2);
        assert!(a.retain(budget - 1024));
        assert_eq!(hint.free_bytes(), 1024);
        assert!(!b.retain(1025));
        assert!(b.retain(1024));
        drop((a, b));
        assert_eq!(hint.free_bytes(), budget);
    }

    #[test]
    fn per_listener_static_reservation_and_shared_connection_limit() {
        let mut config = static_config();
        config.max_connections = 1;
        config.versions = Some(vec!["v1".into(), "v2".into()]);
        let admission = static_worker(&config);
        let peer = "192.0.2.1:1".parse().unwrap();
        let tcp = |mode, tls| {
            admission.acquire_transport(
                peer,
                &config,
                Transport::Tcp {
                    http1_only: mode == crate::TcpMode::Http1,
                    tls,
                },
            )
        };
        let hint = admission.buffer_hint();
        let plain = tcp(crate::TcpMode::Http1, false).unwrap();
        assert_eq!(
            hint.free_bytes(),
            config.max_buffer_bytes - STATIC_HTTP1_CHARGE
        );
        assert!(tcp(crate::TcpMode::Http1, true).is_none());
        assert!(admission.acquire_quic(peer, &config).is_none());
        drop(plain);
        for (mode, tls) in [
            (crate::TcpMode::Http1, true),
            (crate::TcpMode::Negotiate, false),
        ] {
            let _lease = tcp(mode, tls).unwrap();
            assert_eq!(hint.free_bytes(), config.max_buffer_bytes);
        }
    }

    #[test]
    fn static_routes_in_sites_precharge_only_plain_http1_connections() {
        let mut config = static_config();
        config.sites.push(crate::SiteConfig {
            server_names: vec!["assets.test".into()],
            routes: std::mem::take(&mut config.routes),
            ..Default::default()
        });
        let peer = "192.0.2.1:1".parse().unwrap();
        let budget = config.max_buffer_bytes;
        let mut secure_config = config.clone();
        config.versions = Some(vec!["v1".into()]);
        let plain = static_worker(&config);
        config.sites.clear();
        let mut tcp = plain.acquire(peer, &config).unwrap();
        assert!(tcp.retain(40));
        assert_eq!(
            plain.buffer_hint().free_bytes(),
            budget - STATIC_HTTP1_CHARGE
        );
        drop(tcp);
        assert_eq!(plain.buffer_hint().free_bytes(), budget);

        secure_config.versions = Some(vec!["v1".into(), "v3".into()]);
        secure_config.tls = Some(crate::HttpTlsConfig::default());
        let secure = static_worker(&secure_config);
        secure_config.sites.clear();
        let mut quic = secure.acquire_quic(peer, &secure_config).unwrap();
        let tls = secure.acquire(peer, &secure_config).unwrap();
        assert_eq!(secure.buffer_hint().free_bytes(), budget);
        assert!(quic.retain(286));
        assert!(quic.retain(40));
        assert_eq!(secure.buffer_hint().free_bytes(), budget - 40);
        drop((tls, quic));
        assert_eq!(secure.buffer_hint().free_bytes(), budget);
    }

    #[test]
    fn static_routes_never_precharge_an_http2_capable_listener() {
        for versions in [vec!["v2".into()], vec!["v1".into(), "v2".into()]] {
            let mut config = static_config();
            config.versions = Some(versions);
            let admission = static_worker(&config);
            let hint = admission.buffer_hint();
            let budget = config.max_buffer_bytes;
            let mut tcp = admission
                .acquire("192.0.2.1:1".parse().unwrap(), &config)
                .unwrap();
            assert_eq!(hint.free_bytes(), budget);
            assert!(tcp.retain(286));
            assert!(tcp.retain(40));
            assert_eq!(hint.free_bytes(), budget - 40);
            if config.supports("v1") {
                // Selecting H1 permits reuse of up to 512 already charged bytes.
                tcp.selected_http1(&config);
                assert!(tcp.retain(286));
                assert!(tcp.retain(40));
                assert_eq!(hint.free_bytes(), budget - 286);
                assert!(tcp.retain(1152));
                assert!(tcp.retain(40));
                assert_eq!(hint.free_bytes(), budget - 40);
            }
        }
    }

    #[test]
    fn static_credit_is_optional_and_http1_only() {
        for version in ["v1", "v2", "v3"] {
            let mut config = static_config();
            config.version = version.into();
            if version == "v1" {
                config.max_buffer_bytes -= 1;
            }
            let admission = static_worker(&config);
            let mut lease = admission
                .acquire("192.0.2.1:1".parse().unwrap(), &config)
                .unwrap();
            assert_eq!(
                admission.buffer_hint().free_bytes(),
                config.max_buffer_bytes
            );
            assert!(lease.retain(1152));
            assert!(lease.retain(40));
            assert_eq!(
                admission.buffer_hint().free_bytes(),
                config.max_buffer_bytes - 40
            );
        }
    }

    #[test]
    fn v1_needs_a_spare_record_only_for_active_multiplexed_probes() {
        let value = toml::from_str(
            r#"
            listen = ["127.0.0.1:8080"]
            [upstreams.api]
            backends = [{address = "https://localhost"}]
            health = {path = "/ready"}
            [[routes]]
            proxy_upstream = "api"
            websocket = true
            websocket_upstream_version = "v3"
            [[routes]]
            path = "/inline"
            proxy_pass = "localhost:8081"
            proxy_http_version = "v2"
            proxy_health = {}
            [[sites]]
            server_names = ["api.test"]
            [sites.upstreams.api]
            backends = [{address = "https://localhost"}]
            [[sites.routes]]
            proxy_upstream = "api"
            proxy_http_version = "v3"
            "#,
        )
        .unwrap();
        let mut config = HttpConfig::parse(Some(&value)).unwrap();
        let bytes = config.max_connections * BYTES_PER_SLOT;
        let layout = region(&config, bytes).unwrap();
        config.routes[1].proxy_health.as_mut().unwrap().path = Some("/ready".into());
        assert!(region(&config, bytes).is_err());
        assert!(region(&config, bytes + BYTES_PER_SLOT).is_ok());
        config.routes[1].proxy_health = None;
        assert_eq!(region(&config, bytes).unwrap(), layout);
        // The site now falls back to the active global group.
        config.sites[0].upstreams.clear();
        assert!(region(&config, bytes).is_err());
        assert!(region(&config, bytes + BYTES_PER_SLOT).is_ok());
        config.listen.clear();
        assert_eq!(region(&config, bytes).unwrap(), layout);
    }

    #[test]
    fn multiplexed_versions_reserve_stream_slots_and_keep_layout_stable_across_reload() {
        let mut c = HttpConfig {
            listen: vec!["127.0.0.1:1234".into()],
            ..Default::default()
        };
        let budget = 1 << 20;
        let layout = region(&c, budget).unwrap();
        assert_eq!(
            layout.bytes,
            if cfg!(windows) { 56 } else { 48 } + 72 * 8192
        );
        c.version = "v2".into();
        c.max_connections = 8192 - c.max_concurrent_streams as usize;
        assert_eq!(region(&c, budget).unwrap(), layout);
        c.max_connections += 1;
        assert!(
            region(&c, budget)
                .unwrap_err()
                .contains("memory.region_bytes")
        );
        c.listen.clear();
        assert_eq!(region(&c, budget).unwrap(), layout);
        c.listen.push("127.0.0.1:1234".into());
        c.max_connections = 65536;
        c.max_concurrent_streams = 1024;
        assert!(region(&c, (65536 + 1024) * BYTES_PER_SLOT).is_ok());
        c.version = "v3".into();
        c.max_concurrent_streams = 17;
        c.max_connections = 8192 - c.max_concurrent_streams as usize;
        assert_eq!(region(&c, budget).unwrap(), layout);
        c.max_connections += 1;
        assert!(
            region(&c, budget)
                .unwrap_err()
                .contains("memory.region_bytes")
        );
        c.versions = Some(vec!["v1".into(), "v2".into(), "v3".into()]);
        for limit in [16, 1024] {
            c.max_concurrent_streams = limit;
            c.max_connections = 8192 - limit as usize;
            assert_eq!(region(&c, budget).unwrap(), layout);
            c.max_connections += 1;
            assert!(region(&c, budget).is_err());
        }
        assert_eq!(capacity(usize::MAX), 131072);
    }
}

#[cfg(all(test, target_os = "linux", target_pointer_width = "64"))]
mod h3_slot_tests;

#[cfg(all(test, any(target_os = "linux", windows), target_has_atomic = "64"))]
mod tests {
    use super::*;
    use crate::admission::Admission;
    use std::time::Duration;

    fn workers(version: &str) -> (Arc<SharedMemory>, HttpConfig, Admission, Admission) {
        workers_with_limits(version, 1024, 4)
    }

    #[test]
    fn corrupt_admission_after_owner_death_is_quarantined() {
        let (memory, config, first, second) = workers("v1");
        let addr = "192.0.2.1:1".parse().unwrap();
        let _live = first.acquire(addr, &config).unwrap();
        let interrupted = memory.clone();
        std::thread::spawn(move || {
            let mut guard = interrupted.try_region(NAME).unwrap().unwrap();
            guard.with_bytes(|bytes| bytes[0] = 2);
            std::mem::forget(guard);
        })
        .join()
        .unwrap();
        assert!(
            second
                .acquire("192.0.2.2:1".parse().unwrap(), &config)
                .is_none()
        );
        assert!(second.flush(Arc::default()).is_err());
        assert!(memory.try_region(NAME).is_err());
    }

    fn workers_with_limits(
        version: &str,
        budget: usize,
        max_connections: usize,
    ) -> (Arc<SharedMemory>, HttpConfig, Admission, Admission) {
        let config = HttpConfig {
            version: version.into(),
            max_concurrent_streams: 2,
            listen: vec!["127.0.0.1:8080".into()],
            max_connections,
            max_connections_per_ip: 1,
            max_buffer_bytes: budget,
            trusted_proxies: vec!["10.0.0.1".parse().unwrap()],
            ..Default::default()
        };
        workers_with_config(config)
    }

    fn workers_with_config(
        config: HttpConfig,
    ) -> (Arc<SharedMemory>, HttpConfig, Admission, Admission) {
        let slots = config.max_connections + stream_reserve(&config);
        let mut spec = region(&config, slots * BYTES_PER_SLOT).unwrap();
        spec.name = NAME.into();
        let memory = Arc::new(
            SharedMemory::create_with_regions(4096 + slots * BYTES_PER_SLOT, &[spec]).unwrap(),
        );
        #[cfg(not(windows))]
        let hash = RandomState::new();
        let worker = |slot| {
            #[cfg(windows)]
            let hash = RandomState::new();
            Admission::shared(
                memory.clone(),
                &config,
                slots,
                hash.clone(),
                slot,
                slot as u64 + 1,
            )
            .unwrap()
        };
        let (first, second) = (worker(10), worker(11));
        (memory, config, first, second)
    }

    #[cfg(any(windows, target_pointer_width = "64"))]
    #[test]
    fn usage_hints_follow_local_budgets_and_never_authorize_growth() {
        let (memory, config, first, second) = workers("v1");
        let mut a = first
            .acquire("192.0.2.1:1".parse().unwrap(), &config)
            .unwrap();
        let mut b = second
            .acquire("192.0.2.2:1".parse().unwrap(), &config)
            .unwrap();
        assert!(a.retain(768));
        assert_eq!(memory.region_hint(NAME), Some(769));
        assert_eq!(a.buffer_limit(), 1024);
        // A new generation can have a smaller budget on the same mapping.
        second.usage.lock().unwrap().budget = 512;
        assert_eq!(b.buffer_limit(), 0);
        assert_eq!(first.buffer_hint().free_bytes(), 256);

        // Even an optimistic sample cannot bypass the atomic reservation.
        memory.try_region(NAME).unwrap().unwrap().set_hint(1);
        assert_eq!(b.buffer_limit(), 512);
        assert!(!b.retain(1));
        assert_eq!(b.buffer_limit(), 0);

        let guard = memory.try_region(NAME).unwrap().unwrap();
        assert!(a.retain(256));
        drop(guard);
        // A deferred refund must be flushed before adding back a local charge.
        assert_eq!(a.buffer_limit(), 1024);
        assert_eq!(b.buffer_limit(), 256);
        assert!(b.retain(256));
        assert_eq!(a.buffer_limit(), 768);
    }

    #[cfg(target_pointer_width = "64")]
    #[test]
    fn usage_above_the_hint_range_falls_back_to_full_width_accounting() {
        let large = 1usize << 32;
        let (memory, config, first, second) = workers_with_limits("v1", large + 10, 4);
        let mut a = first
            .acquire("192.0.2.1:1".parse().unwrap(), &config)
            .unwrap();
        let b = second
            .acquire("192.0.2.2:1".parse().unwrap(), &config)
            .unwrap();
        for used in [large - 1, large, large + 1] {
            assert!(a.retain(used));
            assert_eq!(memory.region_hint(NAME), None);
            assert_eq!(b.buffer_limit(), large + 10 - used);
        }
        assert!(a.retain(large - 2));
        assert_eq!(memory.region_hint(NAME), Some(u32::MAX));
        assert_eq!(b.buffer_limit(), 12);
    }

    #[test]
    fn optional_buffer_hint_observes_other_workers_and_skips_contention() {
        let (memory, config, first, second) = workers("v1");
        let hint = first.buffer_hint();
        let mut other = second
            .acquire("192.0.2.2:1".parse().unwrap(), &config)
            .unwrap();
        assert!(other.retain(768));
        assert_eq!(hint.free_bytes(), 256);
        let guard = memory.try_region(NAME).unwrap().unwrap();
        assert_eq!(hint.free_bytes(), 0);
        drop(guard);
        assert_eq!(first.usage.lock().unwrap().retry_left, RETRY_BUDGET);
        assert!(first.flush(Arc::default()).unwrap().is_none());
        drop(other);
        assert_eq!(hint.free_bytes(), config.max_buffer_bytes);
    }

    #[test]
    fn lock_busy_and_real_buffer_refusals_are_reported_separately() {
        let (memory, config, first, _) = workers("v1");
        let peer = "192.0.2.1:1".parse().unwrap();
        let mut lease = first.acquire(peer, &config).unwrap();
        assert!(!lease.retain(1025));
        let guard = memory.try_region(NAME).unwrap().unwrap();
        assert!(first.acquire(peer, &config).is_none());
        assert!(!lease.retain(100));
        drop(guard);
        let counts = first.flush(Arc::default()).unwrap().unwrap();
        assert_eq!((counts.busy, counts.buffer), (2, 1));
        assert!(first.flush(Arc::default()).unwrap().is_none());
    }

    #[test]
    fn static_http1_exchanges_need_no_region_lock_until_the_credit_is_exceeded() {
        let (memory, mut config, first, second) =
            workers_with_config(layout_tests::static_config());
        config.routes.clear();
        let mut a = first
            .acquire("192.0.2.1:1".parse().unwrap(), &config)
            .unwrap();
        assert_eq!(
            second.buffer_hint().free_bytes(),
            config.max_buffer_bytes - 2048
        );
        let guard = memory.try_region(NAME).unwrap().unwrap();
        for bytes in [1152, 1400, 40, 1152, 2048] {
            assert!(a.retain(bytes));
        }
        assert_eq!(first.usage.lock().unwrap().retry_left, RETRY_BUDGET);
        assert!(!a.retain(2049));
        drop(a);
        drop(guard);
        let counts = first.flush(Arc::default()).unwrap().unwrap();
        assert_eq!((counts.busy, counts.buffer), (1, 0));
        assert_eq!(second.buffer_hint().free_bytes(), config.max_buffer_bytes);
    }

    #[test]
    fn small_http1_proxy_exchanges_reuse_only_charged_credit_until_release() {
        let budget = 256 * 1024;
        let (memory, config, first, second) = workers_with_limits("v1", budget, 4);
        let mut a = first
            .acquire("192.0.2.1:1".parse().unwrap(), &config)
            .unwrap();
        let mut b = second
            .acquire("192.0.2.2:1".parse().unwrap(), &config)
            .unwrap();
        assert!(a.retain(286));
        assert!(a.retain(40));
        assert_eq!(b.buffer_limit(), budget - 286);
        let guard = memory.try_region(NAME).unwrap().unwrap();
        assert!(a.retain(286));
        assert!(!a.retain(287));
        assert!(first.usage.lock().unwrap().retry_left.is_zero());
        assert!(a.retain(0));
        drop(guard);
        first.flush(Arc::default()).unwrap();
        assert_eq!(first.usage.lock().unwrap().retry_left, RETRY_BUDGET);
        assert!(b.retain(budget));
        assert!(!a.retain(1));
        drop(b);
        assert!(a.retain(4096));
        assert!(a.retain(40));
        let other = second
            .acquire("192.0.2.2:1".parse().unwrap(), &config)
            .unwrap();
        assert_eq!(other.buffer_limit(), budget - 40);
    }

    #[test]
    fn advisory_reads_and_refunds_do_not_spin_behind_a_busy_owner() {
        let (memory, config, first, second) = workers("v1");
        let mut a = first
            .acquire("192.0.2.1:1".parse().unwrap(), &config)
            .unwrap();
        let b = first
            .acquire("192.0.2.2:1".parse().unwrap(), &config)
            .unwrap();
        assert!(a.retain(800));
        let probes = || first.usage.lock().unwrap().probes;
        let guard = memory.try_region(NAME).unwrap().unwrap();
        let before = probes();
        assert_eq!(a.buffer_limit(), config.max_buffer_bytes);
        assert!(a.retain(400));
        drop(b);
        assert_eq!(probes() - before, 3);
        assert_eq!(first.usage.lock().unwrap().retry_left, RETRY_BUDGET);
        drop(guard);
        assert_eq!(second.buffer_hint().free_bytes(), 224);
        first.flush(Arc::default()).unwrap();
        assert_eq!(second.buffer_hint().free_bytes(), 624);
        assert!(
            second
                .acquire("192.0.2.2:1".parse().unwrap(), &config)
                .is_some()
        );
    }

    #[cfg(any(windows, target_pointer_width = "64"))]
    #[test]
    fn http2_reuses_prepaid_bytes_until_zero_growth_or_pressure() {
        let budget = 128 * 1024;
        let (_memory, config, first, second) = workers_with_limits("v2", budget, 4);
        let tcp = first
            .acquire("192.0.2.1:1".parse().unwrap(), &config)
            .unwrap();
        let mut other = second
            .acquire("192.0.2.2:1".parse().unwrap(), &config)
            .unwrap();
        let open = || {
            tcp.try_for_stream(StreamAdmission::Http2 { can_defer: true })
                .ok()
                .flatten()
                .unwrap()
        };
        let mut stream = open();
        let probes = || first.usage.lock().unwrap().probes;
        let before = probes();
        for bytes in [394, 2, 511] {
            assert!(stream.retain(bytes));
            assert_eq!(other.buffer_limit(), budget - 512);
        }
        assert_eq!(probes(), before);
        assert!(stream.retain(0));
        assert_eq!(other.buffer_limit(), budget);
        assert!(stream.retain(32));
        assert_eq!(other.buffer_limit(), budget - 32);
        drop(stream);
        let mut stream = open();
        assert!(stream.retain(513));
        assert!(stream.retain(32));
        assert_eq!(other.buffer_limit(), budget - 32);
        drop(stream);
        let mut stream = open();
        assert!(other.retain(budget - 512));
        assert!(stream.retain(42));
        assert_eq!(other.buffer_limit(), budget - 42);
        assert!(other.retain(budget - 42));
        assert!(!stream.retain(43));
    }

    #[test]
    fn http2_stream_debits_the_first_small_head_with_the_slot_when_possible() {
        let budget = 128 * 1024;
        let (memory, config, first, second) = workers_with_limits("v2", budget, 4);
        let tcp = first
            .acquire("192.0.2.1:1".parse().unwrap(), &config)
            .unwrap();
        let mut other = second
            .acquire("192.0.2.2:1".parse().unwrap(), &config)
            .unwrap();
        let mut stream = tcp
            .try_for_stream(StreamAdmission::Http2 { can_defer: true })
            .ok()
            .flatten()
            .unwrap();
        assert_eq!(other.buffer_limit(), budget - 512);
        let guard = memory.try_region(NAME).unwrap().unwrap();
        assert!(stream.retain(394));
        assert!(!stream.retain(395));
        drop(stream);
        drop(guard);
        first.flush(Arc::default()).unwrap();
        assert!(other.retain(budget - 394));
        let mut stream = tcp
            .try_for_stream(StreamAdmission::Http2 { can_defer: true })
            .ok()
            .flatten()
            .unwrap();
        assert_eq!(other.buffer_limit(), budget);
        assert!(stream.retain(394));
        assert!(!stream.retain(395));
    }

    #[test]
    fn quic_transport_reuses_only_paid_credit_and_honors_pending_refunds() {
        use aeg_maia::net::quic::Budget;
        let budget = 128 * 1024;
        let (memory, config, first, second) = workers_with_limits("v3", budget, 4);
        let mut quic = first
            .acquire_quic("192.0.2.1:1".parse().unwrap(), &config)
            .unwrap();
        let mut other = second
            .acquire("192.0.2.2:1".parse().unwrap(), &config)
            .unwrap();
        assert!(Budget::retain(&mut quic, 8192));
        assert_eq!(other.buffer_limit(), budget - 12288);
        let guard = memory.try_region(NAME).unwrap().unwrap();
        for bytes in [8191, 8193, 4096, 12288] {
            assert!(Budget::retain(&mut quic, bytes));
        }
        assert_eq!(first.usage.lock().unwrap().retry_left, RETRY_BUDGET);
        assert!(!Budget::retain(&mut quic, 12289));
        // A queued shrink immediately revokes local credit, even before
        // the other worker can spend the refund.
        assert!(Budget::retain(&mut quic, 4095));
        assert!(!Budget::retain(&mut quic, 8192));
        assert!(Budget::retain(&mut quic, 8191));
        drop(guard);
        assert_eq!(other.buffer_limit(), budget - 12288);
        first.flush(Arc::default()).unwrap();
        assert_eq!(other.buffer_limit(), budget - 8191);
        assert!(Budget::retain(&mut quic, 8192));
        let guard = memory.try_region(NAME).unwrap().unwrap();
        assert!(Budget::retain(&mut quic, 0));
        assert!(!Budget::retain(&mut quic, 1));
        drop(guard);
        first.flush(Arc::default()).unwrap();
        assert!(other.retain(budget));
        assert!(!Budget::retain(&mut quic, 1));
    }

    #[test]
    fn quic_transport_leaves_room_for_the_stream_when_lending_rx() {
        use aeg_maia::net::quic::Budget;
        let budget = 128 * 1024;
        for reserve_first in [false, true] {
            let (_memory, config, first, second) = workers_with_limits("v3", budget, 4);
            let mut quic = first
                .acquire_quic("192.0.2.1:1".parse().unwrap(), &config)
                .unwrap();
            let mut other = second
                .acquire("192.0.2.2:1".parse().unwrap(), &config)
                .unwrap();
            let mut stream = quic.for_stream().unwrap();
            if reserve_first {
                assert!(Budget::retain(&mut quic, 8192));
                assert_eq!(stream.buffer_limit(), budget - 12288);
            }
            assert!(other.retain(budget - 12288));
            if !reserve_first {
                assert!(Budget::retain(&mut quic, 8192));
                assert_eq!(stream.buffer_limit(), 4096);
            }
            // Flows::tick lends the current stream's receive capacity
            // to the application before polling it.
            assert!(Budget::retain(&mut quic, 7680));
            assert_eq!(stream.buffer_limit(), 4608);
            assert!(stream.retain(4608));
            assert!(!stream.retain(4609));
        }
    }

    #[test]
    fn quic_transport_extra_credit_is_optional_and_visible_across_generations() {
        use aeg_maia::net::quic::Budget;
        let budget = 128 * 1024;
        let (_memory, config, first, second) = workers_with_limits("v3", budget, 4);
        let mut quic = first
            .acquire_quic("192.0.2.1:1".parse().unwrap(), &config)
            .unwrap();
        let mut other = second
            .acquire("192.0.2.2:1".parse().unwrap(), &config)
            .unwrap();
        assert!(other.retain(budget - 10239));
        assert!(Budget::retain(&mut quic, 8192));
        assert_eq!(other.buffer_limit(), budget - 8192);
        assert!(first.flush(Arc::default()).unwrap().is_none());
        assert!(other.retain(budget - 8192));
        assert!(!Budget::retain(&mut quic, 8193));
        let counts = first.flush(Arc::default()).unwrap().unwrap();
        assert_eq!((counts.busy, counts.buffer), (0, 1));
        assert!(other.retain(0));
        assert!(Budget::retain(&mut quic, 8193));
        second.usage.lock().unwrap().budget = 10240;
        assert_eq!(other.buffer_limit(), 0);
        assert!(!other.retain(1));
        drop(quic);
        assert!(other.retain(10240));
    }

    #[test]
    fn transient_contention_does_not_deny_a_new_connection_or_first_growth() {
        // A full refund batch deterministically makes the first access busy
        // without depending on a thread wakeup beating a wall-clock timeout.
        let (memory, config, first, second) = workers_with_limits("v1", 1024, 130);
        let queue_refunds = || {
            let peer = "10.0.0.1:1".parse().unwrap();
            let leases: Vec<_> = (0..129)
                .map(|_| first.acquire(peer, &config).unwrap())
                .collect();
            let _guard = memory.try_region(NAME).unwrap().unwrap();
            drop(leases);
        };
        let addr = "192.0.2.1:1".parse().unwrap();
        queue_refunds();
        let mut lease = first.acquire(addr, &config).expect("busy before accept");
        assert!(second.acquire(addr, &config).is_none());
        first.flush(Arc::default()).unwrap();
        queue_refunds();
        assert!(lease.retain(768));
        let mut other = second
            .acquire("192.0.2.2:1".parse().unwrap(), &config)
            .unwrap();
        assert!(!other.retain(257));
        assert!(other.retain(256));
        assert_eq!(second.usage.lock().unwrap().retry_left, RETRY_BUDGET);
    }

    #[test]
    fn simultaneous_admissions_cannot_oversubscribe_the_last_slots_or_bytes() {
        const N: usize = 8;
        let config = HttpConfig {
            listen: vec!["127.0.0.1:8080".into()],
            max_connections: 5,
            max_connections_per_ip: 2,
            max_buffer_bytes: 1024,
            ..Default::default()
        };
        let mut spec = region(&config, N * BYTES_PER_SLOT).unwrap();
        spec.name = NAME.into();
        let memory = Arc::new(SharedMemory::create_with_regions(4096, &[spec]).unwrap());
        let hash = RandomState::new();
        let workers: Vec<_> = (0..N)
            .map(|i| {
                Admission::shared(memory.clone(), &config, N, hash.clone(), i, i as u64 + 1)
                    .unwrap()
            })
            .collect();
        let start = std::sync::Barrier::new(N);
        // Return every successful lease to the test thread. None is released
        // until all contenders have tried to reserve the same remaining credit.
        let race = |same_ip| {
            std::thread::scope(|scope| {
                let jobs: Vec<_> = workers
                    .iter()
                    .enumerate()
                    .map(|(i, worker)| {
                        let peer = if same_ip { 1 } else { i + 1 };
                        let addr = format!("192.0.2.{peer}:80").parse().unwrap();
                        let (config, start) = (&config, &start);
                        scope.spawn(move || {
                            start.wait();
                            let mut lease = worker.acquire(addr, config)?;
                            let charged = lease.retain(512);
                            Some((lease, charged))
                        })
                    })
                    .collect();
                jobs.into_iter()
                    .filter_map(|job| job.join().unwrap())
                    .collect::<Vec<_>>()
            })
        };
        for same_ip in [true, false] {
            let cap = if same_ip { 2 } else { 5 };
            let mut leases = race(same_ip);
            assert!(!leases.is_empty() && leases.len() <= cap);
            assert!(leases.iter().filter(|(_, charged)| *charged).count() <= 2);

            // A descheduled lock holder can cause early rejection. Once
            // quiescent, every remaining slot and byte must be usable exactly once.
            for i in 0..=cap {
                let ip = if same_ip { 1 } else { 100 + i };
                let peer = format!("192.0.2.{ip}:80").parse().unwrap();
                if let Some(lease) = workers[0].acquire(peer, &config) {
                    leases.push((lease, false));
                }
            }
            assert_eq!(leases.len(), cap);
            for (lease, charged) in &mut leases {
                if !*charged {
                    *charged = lease.retain(512);
                }
            }
            assert_eq!(leases.iter().filter(|(_, charged)| *charged).count(), 2);
        }
    }

    #[test]
    fn contended_stream_refunds_return_ip_and_bytes_but_not_tcp_slots() {
        let (memory, config, first, second) = workers("v2");
        let peer = "10.0.0.1:8080".parse().unwrap();
        let tcp_a = first.acquire(peer, &config).unwrap();
        let tcp_b = second.acquire(peer, &config).unwrap();
        let mut a = tcp_a.for_stream().unwrap();
        let mut b = tcp_b.for_stream().unwrap();
        assert!(tcp_a.for_stream().is_none());
        let _third = first.acquire(peer, &config).unwrap();
        let _fourth = second.acquire(peer, &config).unwrap();
        let headers = [crate::Header {
            name: "X-Forwarded-For".into(),
            value: "192.0.2.8".into(),
        }];
        a.admit_head(&config, &headers).unwrap();
        assert_eq!(b.admit_head(&config, &headers), Err(503));
        assert!(a.retain(768));
        let guard = memory.try_region(NAME).unwrap().unwrap();
        drop(a);
        drop(guard);
        assert_eq!(b.admit_head(&config, &headers), Err(503));
        assert_eq!(b.buffer_limit(), 256);
        first.flush(Arc::default()).unwrap();
        b.admit_head(&config, &headers).unwrap();
        assert_eq!(b.buffer_limit(), 1024);
        assert!(second.acquire(peer, &config).is_none());
        assert!(tcp_b.for_stream().is_some());
    }

    #[test]
    fn busy_proxy_admission_preserves_charges_across_workers_and_limit_changes() {
        let budget = 4 * 32 * 1024;
        let (memory, config, first, second) = workers_with_limits("v1", budget, 4);
        let mut old = config.clone();
        old.max_connections_per_ip = 0;
        let peer = "10.0.0.1:8080".parse().unwrap();
        let client = "192.0.2.1:1234".parse().unwrap();
        let headers = [crate::Header {
            name: "X-Forwarded-For".into(),
            value: "192.0.2.1".into(),
        }];
        let mut proxy = first.acquire(peer, &old).unwrap();
        let hint = second.buffer_hint();
        assert_eq!(hint.free_bytes(), budget - SMALL_HTTP1_CHARGE);
        assert!(proxy.retain(4096));
        assert!(proxy.retain(48));
        assert_eq!(hint.free_bytes(), budget - SMALL_HTTP1_CHARGE);
        let guard = memory.try_region(NAME).unwrap().unwrap();
        assert!(proxy.poll_admit_head(&old, &headers, true).is_pending());
        drop(guard);
        let counts = first.flush(Arc::default()).unwrap().unwrap();
        assert_eq!((counts.h1_deferred, counts.busy), (1, 0));
        proxy.admit_head(&old, &headers).unwrap();
        assert!(second.acquire(client, &config).is_none());
        proxy.finish_request();
        assert!(proxy.retain(0));
        assert_eq!(hint.free_bytes(), budget);
        let _direct = second.acquire(client, &config).unwrap();
        assert_eq!(
            proxy.poll_admit_head(&config, &headers, true),
            std::task::Poll::Ready(Err(503))
        );
        assert!(first.flush(Arc::default()).unwrap().is_none());
    }

    #[test]
    fn shared_warnings_and_direct_and_proxied_ip_charges_span_workers() {
        let (_memory, config, mut first, mut second) = workers("v1");
        let now = Instant::now();
        assert_eq!(first.rejection_warning(now), Some(1));
        assert_eq!(
            second.rejection_warning(now + Duration::from_millis(100)),
            None
        );
        assert_eq!(
            first.rejection_warning(now + Duration::from_secs(2)),
            Some(2)
        );
        let client = "192.0.2.1:1234".parse().unwrap();
        let direct = first.acquire(client, &config).unwrap();
        let mut proxy = second
            .acquire("10.0.0.1:8080".parse().unwrap(), &config)
            .unwrap();
        let headers = [crate::Header {
            name: "X-Forwarded-For".into(),
            value: "::ffff:192.0.2.1".into(),
        }];
        assert_eq!(proxy.admit_head(&config, &headers), Err(503));
        drop(direct);
        proxy.admit_head(&config, &headers).unwrap();
        assert!(first.acquire(client, &config).is_none());
        proxy.finish_request();
        assert!(first.acquire(client, &config).is_some());
    }

    #[test]
    fn contended_shrinks_and_drops_return_credit_without_closing_a_survivor() {
        let (memory, config, first, second) = workers("v1");
        let peer = "192.0.2.1:1".parse().unwrap();
        let mut a = first.acquire(peer, &config).unwrap();
        let mut b = first
            .acquire("192.0.2.2:1".parse().unwrap(), &config)
            .unwrap();
        assert!(a.retain(768));
        assert!(b.retain(256));
        let guard = memory.try_region(NAME).unwrap().unwrap();
        assert!(b.retain(128));
        drop(a);
        assert!(second.acquire(peer, &config).is_none());
        drop(guard);
        first.flush(Arc::default()).unwrap();
        let c = second.acquire(peer, &config).unwrap();
        assert_eq!(c.buffer_limit(), 896);
        drop(b);
        assert_eq!(c.buffer_limit(), 1024);
    }

    #[cfg(windows)]
    #[test]
    fn active_response_can_grow_after_more_than_one_batch_of_contended_refunds() {
        // A stalled owner leaves more than 128 refunds pending. The first
        // access drains one batch without calling the reservation closure.
        const SLOTS: usize = 130;
        let config = HttpConfig {
            listen: vec!["127.0.0.1:8080".into()],
            max_connections: SLOTS,
            max_connections_per_ip: 0,
            max_buffer_bytes: 1024,
            ..Default::default()
        };
        let mut spec = region(&config, SLOTS * BYTES_PER_SLOT).unwrap();
        spec.name = NAME.into();
        let memory =
            Arc::new(SharedMemory::create_with_regions(SLOTS * BYTES_PER_SLOT, &[spec]).unwrap());
        let worker =
            Admission::shared(memory.clone(), &config, SLOTS, RandomState::new(), 0, 1).unwrap();
        let peer = "127.0.0.1:8081".parse().unwrap();
        let mut response = worker.acquire(peer, &config).unwrap();
        assert!(response.retain(128));
        let others: Vec<_> = (1..SLOTS)
            .map(|_| {
                let mut lease = worker.acquire(peer, &config).unwrap();
                assert!(lease.retain(1));
                lease
            })
            .collect();
        let guard = memory.try_region(NAME).unwrap().unwrap();
        drop(others);
        drop(guard);
        // A false result here would close the active connection mid-response.
        assert!(response.retain(1024));
        let mut next = worker.acquire(peer, &config).unwrap();
        assert!(!next.retain(1));
        drop(response);
        assert!(next.retain(1024));
    }

    #[cfg(windows)]
    #[test]
    fn busy_growth_fails_closed_with_a_shared_retry_budget_per_tick() {
        let (memory, config, first, _) = workers("v1");
        let mut a = first
            .acquire("192.0.2.1:1".parse().unwrap(), &config)
            .unwrap();
        let mut b = first
            .acquire("192.0.2.2:1".parse().unwrap(), &config)
            .unwrap();
        let remaining = || first.usage.lock().unwrap().retry_left;
        assert!(a.retain(768));
        assert!(!b.retain(257));
        assert_eq!(remaining(), RETRY_BUDGET);
        let guard = memory.try_region(NAME).unwrap().unwrap();
        assert!(!b.retain(256));
        assert!(remaining().is_zero());
        assert!(!a.retain(769));
        assert!(a.retain(640));
        assert!(remaining().is_zero());
        drop(guard);
        let counts = first.flush(Arc::default()).unwrap().unwrap();
        assert_eq!((counts.busy, counts.buffer), (2, 1));
        assert_eq!(remaining(), RETRY_BUDGET);
        assert!(!b.retain(385));
        assert!(b.retain(384));
    }

    #[test]
    fn robust_owner_death_preserves_existing_leases_and_rechecks_stale_hints() {
        let (memory, config, first, second) = workers("v1");
        let peer = "192.0.2.1:1".parse().unwrap();
        let mut a = first.acquire(peer, &config).unwrap();
        let mut b = second
            .acquire("192.0.2.2:1".parse().unwrap(), &config)
            .unwrap();
        assert_eq!(b.buffer_limit(), 1024);
        assert!(a.retain(768));
        std::thread::spawn(move || {
            let guard = memory.try_region(NAME).unwrap().unwrap();
            std::mem::forget(guard);
        })
        .join()
        .unwrap();
        assert!(!b.retain(257));
        assert!(b.retain(256));
        assert!(second.acquire(peer, &config).is_none());
        drop(a);
        assert_eq!(b.buffer_limit(), 1024);
    }
}
