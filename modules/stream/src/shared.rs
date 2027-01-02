//! Worker-private handles over the master's fixed-size, restart-safe Stream zones.
//! No mapped references, offsets obtained from peers or process-local clocks.
mod admission;
mod pool;
#[cfg(test)]
mod tests;

use crate::config::{Balance, Health, Settings};
use aeg_maia::{
    config::Config,
    memory::{Region, ZoneSpec},
    module::WorkerContext,
};
use ring::digest;
use std::{
    collections::{BTreeMap, VecDeque},
    net::IpAddr,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

const MAX_PENDING: usize = 1024;
type Exits = BTreeMap<usize, u64>;
type Key = [u8; 16];

#[derive(Clone, Copy, Debug, PartialEq)]
struct Owner {
    slot: u32,
    incarnation: u64,
}

impl Owner {
    fn exited(self, exits: &Exits) -> bool {
        exits
            .get(&(self.slot as usize))
            .is_some_and(|&last| self.incarnation <= last)
    }
}

fn key(data: &[u8]) -> Key {
    digest::digest(&digest::SHA256, data).as_ref()[..16]
        .try_into()
        .unwrap()
}

fn read(bytes: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap())
}

fn wide(bytes: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(bytes[at..at + 8].try_into().unwrap())
}

fn write(bytes: &mut [u8], at: usize, value: u32) {
    bytes[at..at + 4].copy_from_slice(&value.to_le_bytes());
}

fn put(bytes: &mut [u8], at: usize, value: u64) {
    bytes[at..at + 8].copy_from_slice(&value.to_le_bytes());
}

// CLOCK_MONOTONIC and the performance counter have a common origin for
// independent workers, including workers of a replacement binary.
#[cfg(target_os = "linux")]
fn now_ms() -> u64 {
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: ts is writable for the duration of the call.
    assert_eq!(
        unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut ts) },
        0
    );
    ts.tv_sec as u64 * 1_000 + ts.tv_nsec as u64 / 1_000_000
}

#[cfg(windows)]
fn now_ms() -> u64 {
    use std::sync::OnceLock;
    use windows_sys::Win32::System::Performance::{
        QueryPerformanceCounter, QueryPerformanceFrequency,
    };
    static HZ: OnceLock<u64> = OnceLock::new();
    let hz = *HZ.get_or_init(|| {
        let mut hz = 0;
        // SAFETY: the frequency output lives until the function returns.
        assert_ne!(unsafe { QueryPerformanceFrequency(&mut hz) }, 0);
        hz as u64
    });
    let mut ticks = 0;
    // SAFETY: ticks is a writable counter output.
    assert_ne!(unsafe { QueryPerformanceCounter(&mut ticks) }, 0);
    (ticks as u128 * 1_000 / hz as u128) as u64
}

#[cfg(not(any(target_os = "linux", windows)))]
fn now_ms() -> u64 {
    static START: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();
    START.get_or_init(Instant::now).elapsed().as_millis() as u64
}

pub(crate) fn zones(config: &Config) -> Result<Vec<ZoneSpec>, String> {
    let routes = Settings::load(config)?;
    if routes.tcp.is_empty() && routes.udp.is_empty() {
        return Ok(vec![]);
    }
    // HTTP reserves about 31/32 of small mappings. Its admission and cache
    // zones cap out at 16 MiB, leaving more space in larger mappings.
    let bytes = config.memory.region_bytes;
    let budget = bytes / 80 + bytes.saturating_sub(16 << 20) / 16;
    let pool = budget.min(256 << 10) / pool::BLOCK * pool::BLOCK;
    let ip = budget.min(4 << 20) / admission::ROW * admission::ROW;
    let workers = config.process.workers;
    let required = routes
        .tcp
        .iter()
        .flat_map(|r| {
            std::iter::once(&r.backends)
                .chain(r.sni_routes.values())
                .map(|nodes| (nodes.len(), r.balance))
        })
        .chain(routes.udp.iter().map(|r| (r.backends.len(), r.balance)))
        .try_fold(0usize, |n, (nodes, mode)| {
            n.checked_add(nodes)?
                .checked_add(workers.checked_mul(pool::rows(nodes, mode))?)
        })
        .and_then(|n| n.checked_mul(pool::BLOCK))
        .ok_or("Stream scheduling capacity overflow")?;
    if required > 256 << 10 {
        return Err(format!(
            "Stream needs {required} bytes of shared scheduling state, maximum is 262144. Reduce the number of groups or workers"
        ));
    }
    if pool < required || ip == 0 {
        return Err(format!(
            "Stream needs at least {required} bytes of shared scheduling state, allocated {pool}. Increase memory.region_bytes"
        ));
    }
    Ok(vec![
        ZoneSpec::raw("pool", pool).schema(1, u64::from_le_bytes(*b"STRPOOL1")),
        ZoneSpec::raw("admission", ip).schema(1, u64::from_le_bytes(*b"STRIP001")),
    ])
}

#[derive(Clone)]
enum Storage {
    Mapped(Region),
    #[cfg(test)]
    Fixture(Arc<Mutex<Vec<u8>>>),
}

enum Access {
    Busy,
    Failed,
}

impl Storage {
    // Only startup may wait. Runtime callbacks and Drop never block on a
    // worker in a different process, including a descheduled lock holder.
    fn access<R>(
        &self,
        pool: bool,
        startup: Option<Instant>,
        op: impl FnOnce(&mut [u8]) -> R,
    ) -> Result<R, Access> {
        let region = match self {
            Self::Mapped(region) => region,
            #[cfg(test)]
            Self::Fixture(bytes) => {
                return Ok(op(&mut bytes.try_lock().map_err(|_| Access::Busy)?[..]));
            }
        };
        let mut attempts: usize = 0;
        let mut guard = loop {
            if let Some(guard) = region.try_lock_immediate(0).map_err(|_| Access::Failed)? {
                break guard;
            }
            attempts += 1;
            if attempts >= 16 && startup.is_none_or(|deadline| Instant::now() >= deadline) {
                return Err(Access::Busy);
            }
            if attempts % 8 == 0 {
                std::thread::yield_now();
            } else {
                for _ in 0..attempts.min(8) {
                    std::hint::spin_loop();
                }
            }
        };
        if guard.begin_update() || guard.owner_died() {
            // IP counts, health and credits use a single commit byte. Only
            // least-conn totals are derived from multiple independent rows.
            if pool && !guard.with_bytes(pool::repair) {
                guard.quarantine();
                return Err(Access::Failed);
            }
            guard.make_consistent().map_err(|_| Access::Failed)?;
        }
        let value = guard.with_bytes(op);
        guard.commit_update();
        Ok(value)
    }
}

pub(crate) struct Shared {
    pool: Storage,
    ips: Storage,
    worker: Owner,
    timeout: Duration,
    last: Mutex<(Arc<Exits>, usize)>,
    deferred: Mutex<VecDeque<Update>>,
}

impl Shared {
    pub(crate) fn new(ctx: &WorkerContext) -> Result<Arc<Self>, String> {
        let region = |name| {
            ctx.shared
                .region(name)
                .map(Storage::Mapped)
                .map_err(|e| format!("{name}: {e}"))
        };
        let shared = Arc::new(Self {
            pool: region("stream::pool")?,
            ips: region("stream::admission")?,
            worker: Owner {
                slot: ctx
                    .peers
                    .shared_slot(ctx.slot)
                    .try_into()
                    .map_err(|_| "stream worker slot overflow")?,
                incarnation: ctx.incarnation,
            },
            timeout: Duration::from_millis(ctx.config.process.startup_timeout_ms),
            last: Mutex::default(),
            deferred: Mutex::default(),
        });
        shared.reap(ctx.peers.shared_reaped(), true)?;
        Ok(shared)
    }

    #[cfg(test)]
    pub(crate) fn fixture() -> Arc<Self> {
        let store = || Storage::Fixture(Arc::new(Mutex::new(vec![0; 65536])));
        Arc::new(Self {
            pool: store(),
            ips: store(),
            worker: Owner {
                slot: 0,
                incarnation: 1,
            },
            timeout: Duration::from_secs(1),
            last: Mutex::default(),
            deferred: Mutex::default(),
        })
    }

    pub(crate) fn group(
        self: &Arc<Self>,
        identity: &str,
        weights: &[u16],
        balance: Balance,
        health: Health,
    ) -> Result<Group, String> {
        if !(1..=64).contains(&weights.len()) || weights.contains(&0) {
            return Err("invalid stream group weights".into());
        }
        let id = key(format!("{identity:?} {weights:?} {balance:?} {health:?}").as_bytes());
        let layout = self
            .pool
            .access(true, Some(Instant::now() + self.timeout), |bytes| {
                pool::bind(bytes, id, self.worker, weights.len(), balance)
            })
            .map_err(|_| "stream scheduling zone unavailable during startup")??;
        Ok(Group {
            shared: self.clone(),
            binding: Arc::new(Binding {
                layout,
                weights: weights.into(),
                health,
            }),
        })
    }

    #[cfg(test)]
    pub(crate) fn admit(
        self: &Arc<Self>,
        listener: &str,
        ip: IpAddr,
        limit: usize,
    ) -> Option<IpLease> {
        self.try_admit(listener, ip, limit).ok().flatten()
    }

    /// Contention is retryable. A definitive quota or capacity refusal is not.
    pub(crate) fn try_admit(
        self: &Arc<Self>,
        listener: &str,
        ip: IpAddr,
        limit: usize,
    ) -> Result<Option<IpLease>, ()> {
        if limit == 0 {
            return Ok(Some(IpLease(None)));
        }
        self.refund_capacity().ok_or(())?;
        let id = admission::identity(listener, ip);
        match self.ips.access(false, None, |bytes| {
            admission::reserve(bytes, id, self.worker, limit)
        }) {
            Ok(Some(slot)) => Ok(Some(IpLease(Some((self.clone(), slot))))),
            Err(Access::Busy) => Err(()),
            // A queued local refund may restore capacity on the next tick.
            Ok(None)
                if self
                    .deferred
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .iter()
                    .any(|update| matches!(update, Update::ReleaseIp(_))) =>
            {
                Err(())
            }
            Ok(None) | Err(Access::Failed) => Ok(None),
        }
    }

    fn reap(&self, exits: Arc<Exits>, startup: bool) -> Result<(), String> {
        let mut last = self.last.lock().unwrap_or_else(|p| p.into_inner());
        if exits.is_empty() || (Arc::ptr_eq(&last.0, &exits) && last.1 == usize::MAX) {
            return Ok(());
        }
        let deadline = startup.then(|| Instant::now() + self.timeout);
        if !Arc::ptr_eq(&last.0, &exits) {
            match self
                .pool
                .access(true, deadline, |data| pool::reap(data, &exits))
            {
                Ok(true) => *last = (exits, 0),
                Err(Access::Busy) if !startup => return Ok(()),
                _ => return Err("stream scheduling zone unavailable during worker recovery".into()),
            }
        }
        // Each survivor must reclaim a worker even if it isn't replaced.
        // Stale IP charges are conservative until their batch is processed.
        match self.ips.access(false, deadline, |data| {
            admission::reap(data, &last.0, last.1, startup)
        }) {
            Ok(next) => last.1 = next,
            Err(Access::Busy) if !startup => (),
            _ => return Err("stream admission zone unavailable during worker recovery".into()),
        }
        Ok(())
    }

    // Existing connections may still close while a worker is stalled.
    // Limit the backlog to MAX_PENDING plus the remaining live leases.
    fn refund_capacity(&self) -> Option<()> {
        let pending = self.deferred.lock().unwrap_or_else(|p| p.into_inner());
        (pending.len() < MAX_PENDING).then_some(())
    }

    fn update(&self, action: Update) {
        let mut pending = self.deferred.lock().unwrap_or_else(|p| p.into_inner());
        if pending.is_empty() && action.apply(self).is_ok() {
            return;
        }
        // Health reports are advisory. Keep mandatory refunds until the
        // accounting has actually changed or the supervisor reaps us.
        if pending.len() < MAX_PENDING || !matches!(action, Update::Health(..)) {
            pending.push_back(action);
        }
    }

    pub(crate) fn tick(&self, ctx: &WorkerContext) -> Result<(), String> {
        self.reap(ctx.peers.shared_reaped(), false)?;
        self.flush()
    }

    fn flush(&self) -> Result<(), String> {
        let mut pending = self.deferred.lock().unwrap_or_else(|p| p.into_inner());
        for _ in 0..128 {
            let Some(action) = pending.front() else { break };
            match action.apply(self) {
                Ok(()) => {
                    pending.pop_front();
                }
                Err(Access::Busy) => break,
                Err(Access::Failed) => return Err("stream shared state unavailable".into()),
            }
        }
        Ok(())
    }
}

enum Update {
    ReleaseIp(usize),
    ReleaseLoad(Arc<Binding>, usize),
    Health(Arc<Binding>, usize, pool::Report),
}

impl Update {
    fn apply(&self, shared: &Shared) -> Result<(), Access> {
        match self {
            Self::ReleaseIp(slot) => shared.ips.access(false, None, |bytes| {
                admission::release(bytes, *slot, shared.worker)
            }),
            Self::ReleaseLoad(binding, index) => shared
                .pool
                .access(true, None, |bytes| binding.layout.release(bytes, *index)),
            Self::Health(binding, index, report) => shared.pool.access(true, None, |bytes| {
                binding.layout.report(bytes, *index, binding.health, report)
            }),
        }
    }
}

pub(crate) struct IpLease(Option<(Arc<Shared>, usize)>);

impl Drop for IpLease {
    fn drop(&mut self) {
        if let Some((shared, slot)) = self.0.take() {
            shared.update(Update::ReleaseIp(slot));
        }
    }
}

struct Binding {
    layout: pool::Layout,
    weights: Box<[u16]>,
    health: Health,
}

#[derive(Clone)]
pub(crate) struct Group {
    shared: Arc<Shared>,
    binding: Arc<Binding>,
}

impl Group {
    #[cfg(test)]
    pub(crate) fn reserve(&self, available: u64, ordered: &[usize]) -> Option<Reservation> {
        self.try_reserve(available, ordered).ok().flatten()
    }

    pub(crate) fn try_reserve(
        &self,
        available: u64,
        ordered: &[usize],
    ) -> Result<Option<Reservation>, ()> {
        let binding = &self.binding;
        if binding.layout.counted() {
            self.shared.refund_capacity().ok_or(())?;
        }
        match self.shared.pool.access(true, None, |data| {
            binding.layout.reserve(
                data,
                available,
                ordered,
                &binding.weights,
                binding.health,
                now_ms(),
            )
        }) {
            Ok(Some((index, epoch, available))) => Ok(Some(Reservation {
                group: self.clone(),
                index,
                epoch,
                available,
            })),
            Err(Access::Busy) => Err(()),
            Ok(None) | Err(Access::Failed) => Ok(None),
        }
    }

    pub(crate) fn claim_probe(
        &self,
        index: usize,
        interval_ms: u64,
        timeout_ms: u64,
    ) -> Option<Probe> {
        if interval_ms == 0 {
            return None;
        }
        let (nonce, epoch) = self
            .shared
            .pool
            .access(true, None, |data| {
                self.binding.layout.claim(data, index, now_ms(), timeout_ms)
            })
            .ok()??;
        Some(Probe {
            group: self.clone(),
            index,
            nonce,
            epoch,
            interval_ms,
        })
    }

    pub(crate) fn report(&self, index: usize, success: bool) {
        self.passive(index, None, success);
    }

    fn passive(&self, index: usize, epoch: Option<u64>, success: bool) {
        // A one-failure policy immediately ejects and clears its counter.
        // Successful connections never need a second lock in that common case.
        if self.binding.health.max_fails > u32::from(success) {
            let report = pool::Report::Passive {
                success,
                epoch,
                now: now_ms(),
            };
            self.shared
                .update(Update::Health(self.binding.clone(), index, report));
        }
    }
}

pub(crate) struct Reservation {
    group: Group,
    index: usize,
    epoch: u64,
    available: u64,
}

impl Reservation {
    pub(crate) fn index(&self) -> usize {
        self.index
    }

    /// Untried, healthy peers at selection time, including the chosen node.
    pub(crate) fn available(&self) -> u64 {
        self.available
    }

    pub(crate) fn report(&self, success: bool) {
        self.group.passive(self.index, Some(self.epoch), success);
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if self.group.binding.layout.counted() {
            self.group
                .shared
                .update(Update::ReleaseLoad(self.group.binding.clone(), self.index));
        }
    }
}

pub(crate) struct Probe {
    group: Group,
    index: usize,
    nonce: u64,
    epoch: u64,
    interval_ms: u64,
}

impl Probe {
    pub(crate) fn cancel(self) {
        self.group.shared.update(Update::Health(
            self.group.binding.clone(),
            self.index,
            pool::Report::Cancelled { nonce: self.nonce },
        ));
    }

    pub(crate) fn report(&self, success: bool) {
        let report = pool::Report::Active {
            success,
            nonce: self.nonce,
            epoch: self.epoch,
            now: now_ms(),
            interval: self.interval_ms,
        };
        self.group.shared.update(Update::Health(
            self.group.binding.clone(),
            self.index,
            report,
        ));
    }
}
