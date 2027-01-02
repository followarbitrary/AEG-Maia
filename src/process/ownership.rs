//! The peer transport uses master-local slots. A worker holding leases in an
//! inherited zone needs a second, mapping-wide slot. A live entry cannot be
//! recycled until a supervisor confirms process exit.
use crate::{
    config::Config,
    memory::{Region, SharedMemory, ZoneSpec},
    module::Registry,
};
use std::{
    collections::BTreeMap,
    io,
    sync::{
        Arc,
        atomic::{
            AtomicU64,
            Ordering::{AcqRel, Acquire, Relaxed, Release},
        },
    },
    time::{Duration, Instant},
};

// No module-qualified name can alias this private supervisor zone. Reserve
// virtual space for two supervisors at maximum drain depth. Only the used
// prefix is touched. These bytes never reduce the application's atomic budget.
const NAME: &str = "worker-exits";
const LIVE: u64 = 1 << 63;
const CLAIMING: u64 = 1 << 62;
const ID_MASK: u64 = CLAIMING - 1;
pub(super) const EPOCH: u64 = 1 << 40;
const SLOTS: usize = 2 * (256 + 2) * 256;
const SERIAL: usize = 0;
const CHANGES: usize = 1;
const END: usize = 2;
// A small bank for optional Counter declarations lets two assemblies
// differ by statistics-only modules without moving any other payload.
const COUNTERS: usize = 16;
const FIRST: usize = 3 + COUNTERS;

pub(crate) struct Plan {
    pub bytes: usize,
    pub zones: Vec<ZoneSpec>,
    pub declared: Vec<ZoneSpec>,
    pub counters: Vec<usize>,
}

pub(crate) fn layout(config: &Config, registry: &Registry) -> Result<Plan, String> {
    let (bytes, declared) = crate::shared_layout(config, registry)?;
    let before = SharedMemory::minimum_zone_bytes(&declared).map_err(|e| e.to_string())?;
    let mut counters = Vec::new();
    let mut plan = Vec::new();
    for (i, zone) in declared.iter().enumerate() {
        if counters.len() < COUNTERS
            && zone.key_schema == 0
            && zone.matches_layout(crate::containers::Counter::zone(&zone.name))
        {
            counters.push(i);
        } else {
            plan.push(zone.clone());
        }
    }
    plan.push(ZoneSpec::atomic(NAME, (FIRST + 2 * SLOTS) * 8));
    for i in 0..COUNTERS {
        plan.push(crate::containers::Counter::zone(&format!("stat-{i}")));
    }
    let after = SharedMemory::minimum_zone_bytes(&plan).map_err(|e| e.to_string())?;
    let bytes = bytes
        .checked_add(after - before)
        .ok_or("supervisor mapping overflow")?;
    SharedMemory::validate_zones(bytes, &plan).map_err(|e| e.to_string())?;
    Ok(Plan {
        bytes,
        zones: plan,
        declared,
        counters,
    })
}

// New names are private to an upgrade attempt until it commits. A timeout
// can leave a stopped candidate alive while another master retries. Never
// let a different attempt acquire or clear that candidate's bindings.
pub(super) struct Reservations {
    directory: Region,
    added: Vec<(usize, Region, u64)>,
}

impl Reservations {
    pub(super) fn commit(mut self) {
        let words = self.directory.atomic_words(0).expect("counter directory");
        for (slot, _, key) in self.added.drain(..) {
            words[3 + slot].store(key, Release);
        }
    }
}

impl Drop for Reservations {
    fn drop(&mut self) {
        // Dropped after the failed master's children have been reaped.
        let words = self.directory.atomic_words(0).expect("counter directory");
        for (slot, region, _) in &self.added {
            region.atomic(0, 0).expect("counter").store(0, Relaxed);
            words[3 + slot].store(0, Release);
        }
    }
}

pub(super) fn bind_counters(
    memory: &Arc<SharedMemory>,
    declared: Vec<ZoneSpec>,
    counters: Vec<usize>,
    reserve: bool,
) -> io::Result<Reservations> {
    let mut bindings = Reservations {
        directory: memory.supervisor_region(NAME)?,
        added: Vec::new(),
    };
    let names = &bindings.directory.atomic_words(0)?[3..FIRST];
    let mut aliases = Vec::new();
    for i in counters {
        let spec = &declared[i];
        let mut digest = ring::digest::Context::new(&ring::digest::SHA256);
        digest.update(&(spec.owner_len as u64).to_be_bytes());
        digest.update(spec.name.as_bytes());
        let key =
            (u64::from_be_bytes(digest.finish().as_ref()[..8].try_into().unwrap()) & !LIVE).max(1);
        let pending = LIVE | (key ^ memory.generation_base);
        // Search all committed entries before filling holes left by rollbacks.
        let slot = if let Some(slot) = names.iter().position(|entry| {
            let value = entry.load(Acquire);
            value == key || (!reserve && value == pending)
        }) {
            slot
        } else if reserve {
            let slot = names
                .iter()
                .position(|entry| entry.compare_exchange(0, pending, AcqRel, Acquire).is_ok())
                .ok_or_else(|| io::Error::other("shared counter name capacity exhausted"))?;
            let region = memory.supervisor_region(&format!("stat-{slot}"))?;
            bindings.added.push((slot, region, key));
            slot
        } else {
            return Err(io::Error::other(
                "worker shared counter binding differs from master",
            ));
        };
        aliases.push((i, format!("stat-{slot}")));
    }
    memory.bind_declarations(declared, &aliases)?;
    Ok(bindings)
}

// Reserve a disjoint range even for a candidate that later rolls back. UDP
// access tokens and worker incarnations both advance inside this range.
pub(super) fn successor(memory: &Arc<SharedMemory>) -> io::Result<u64> {
    let region = memory.supervisor_region(NAME)?;
    let serial = &region.atomic_words(0)?[SERIAL];
    let mut n = serial.load(Acquire);
    loop {
        if n >= CLAIMING / EPOCH - 1 {
            return Err(io::Error::other("master identity space exhausted"));
        }
        match serial.compare_exchange_weak(n, n + 1, AcqRel, Acquire) {
            Ok(_) => return Ok((n + 1) * EPOCH + 1),
            Err(current) => n = current,
        }
    }
}

pub(super) struct Owner {
    pub slot: usize,
    region: Region,
}

impl Owner {
    pub(super) fn enter(memory: &Arc<SharedMemory>, incarnation: u64) -> io::Result<Self> {
        let region = memory.supervisor_region(NAME)?;
        let words = region.atomic_words(0)?;
        if incarnation == 0 || incarnation >= CLAIMING {
            return Err(io::Error::other("invalid worker incarnation"));
        }
        for (slot, pair) in words[FIRST..].chunks_exact(2).enumerate() {
            let entry = &pair[0];
            let previous = entry.load(Acquire);
            // A rolled-back candidate can leave a larger watermark than
            // the still-serving supervisor. Never move a watermark back.
            if previous < incarnation {
                // Publish the scan bound first, even if killed just after CAS.
                words[END].fetch_max(slot as u64 + 1, AcqRel);
                if entry
                    .compare_exchange(previous, CLAIMING | incarnation, AcqRel, Acquire)
                    .is_ok()
                {
                    // A foreign supervisor may probe the PID only after
                    // LIVE publishes the new occupant of this slot.
                    pair[1].store(u64::from(std::process::id()), Relaxed);
                    entry.store(LIVE | incarnation, Release);
                    return Ok(Self { slot, region });
                }
            }
        }
        Err(io::Error::other("no available shared worker slot"))
    }

    pub(super) fn refresh(
        &self,
        revision: &mut Option<u64>,
        snapshot: &mut Arc<BTreeMap<usize, u64>>,
    ) {
        let words = self
            .region
            .atomic_words(0)
            .expect("validated worker directory");
        let change = words[CHANGES].load(Acquire);
        if *revision == Some(change) {
            return;
        }
        let mut exits = BTreeMap::new();
        for (slot, pair) in words[FIRST..]
            .chunks_exact(2)
            .take(words[END].load(Acquire) as usize)
            .enumerate()
        {
            let value = pair[0].load(Acquire);
            // On reuse every earlier occupant has definitely exited.
            let through = if value <= ID_MASK {
                value
            } else {
                (value & ID_MASK) - 1
            };
            if through > 0 {
                exits.insert(slot, through);
            }
        }
        *snapshot = Arc::new(exits);
        *revision = Some(change);
    }
}

fn publish_exit(words: &[AtomicU64], entry: &AtomicU64, expected: u64) {
    // The parent can reap and the slot can be reused while another master
    // is probing the old PID. Never retire any other incarnation.
    if entry
        .compare_exchange(expected, expected & ID_MASK, AcqRel, Acquire)
        .is_ok()
    {
        words[CHANGES].fetch_add(1, AcqRel);
    }
}

pub(super) fn exited(memory: &Arc<SharedMemory>, incarnation: u64) {
    let Ok(region) = memory.supervisor_region(NAME) else {
        return;
    };
    let words = region.atomic_words(0).expect("validated worker directory");
    for pair in words[FIRST..]
        .chunks_exact(2)
        .take(words[END].load(Acquire) as usize)
    {
        let value = pair[0].load(Acquire);
        if value > ID_MASK && value & ID_MASK == incarnation {
            publish_exit(words, &pair[0], value);
            return;
        }
    }
}

// A killed supervisor cannot report its children's exits. Check foreign
// workers in bounded batches outside the data path. A reused PID can delay
// cleanup, but neither PID reuse nor a failed probe can free a live lease.
pub(super) struct ExitWatch {
    region: Region,
    base: u64,
    cursor: usize,
    next: Instant,
}

impl ExitWatch {
    pub(super) fn new(memory: &Arc<SharedMemory>) -> io::Result<Self> {
        Ok(Self {
            region: memory.supervisor_region(NAME)?,
            base: memory.generation_base,
            cursor: 0,
            next: Instant::now(),
        })
    }

    pub(super) fn poll(&mut self) {
        let now = Instant::now();
        if now < self.next {
            return;
        }
        self.next = now + Duration::from_millis(200);
        let words = self
            .region
            .atomic_words(0)
            .expect("validated worker directory");
        if words[SERIAL].load(Acquire) == 0 {
            return;
        }
        let end = (words[END].load(Acquire) as usize).min(SLOTS);
        let mut probes = 0;
        let slots = words[FIRST..].chunks_exact(2).take(end).skip(self.cursor);
        for pair in slots.take(512) {
            self.cursor += 1;
            let value = pair[0].load(Acquire);
            if value & LIVE == 0 || (value & ID_MASK) & !(EPOCH - 1) == self.base {
                continue;
            }
            if confirmed_exit(pair[1].load(Relaxed) as u32) {
                publish_exit(words, &pair[0], value);
            }
            probes += 1;
            if probes == 16 {
                break;
            }
        }
        if self.cursor >= end {
            self.cursor = 0;
        } else {
            self.next = now + Duration::from_millis(20);
        }
    }
}

#[cfg(target_os = "linux")]
fn confirmed_exit(pid: u32) -> bool {
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
    let Some(pid) = i32::try_from(pid).ok().filter(|pid| *pid > 1) else {
        return false;
    };
    // SAFETY: pidfd_open takes a positive PID and zero flags. A readable
    // pidfd also detects a zombie whose new parent hasn't called wait yet.
    let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0) };
    if fd < 0 {
        if io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH) {
            return true;
        }
        // SAFETY: signal zero checks existence on kernels without pidfds.
        return unsafe { libc::kill(pid, 0) } < 0
            && io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH);
    }
    // SAFETY: the successful syscall returned a new owned descriptor.
    let fd = unsafe { OwnedFd::from_raw_fd(fd as i32) };
    let mut status = libc::pollfd {
        fd: fd.as_raw_fd(),
        events: libc::POLLIN,
        revents: 0,
    };
    // SAFETY: one valid pollfd; the probe never blocks the master.
    unsafe { libc::poll(&mut status, 1, 0) == 1 && status.revents & libc::POLLIN != 0 }
}

#[cfg(windows)]
fn confirmed_exit(pid: u32) -> bool {
    use crate::platform::windows::owned;
    use std::os::windows::io::AsRawHandle;
    use windows_sys::Win32::{
        Foundation::{ERROR_INVALID_PARAMETER, WAIT_OBJECT_0},
        System::Threading::{OpenProcess, PROCESS_SYNCHRONIZE, WaitForSingleObject},
    };
    // SAFETY: open only for synchronization. Insufficient rights or a
    // failed wait are not evidence of exit.
    unsafe {
        match owned(OpenProcess(PROCESS_SYNCHRONIZE, 0, pid)) {
            Ok(process) => WaitForSingleObject(process.as_raw_handle(), 0) == WAIT_OBJECT_0,
            Err(error) => pid != 0 && error.raw_os_error() == Some(ERROR_INVALID_PARAMETER as i32),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn a_late_pid_probe_cannot_retire_a_live_replacement() {
        let plan = layout(&Config::default(), &Registry::new()).unwrap();
        let memory = Arc::new(SharedMemory::create_with_zones(plan.bytes, &plan.zones).unwrap());
        let old = Owner::enter(&memory, 1).unwrap();
        let words = old.region.atomic_words(0).unwrap();
        let entry = &words[FIRST + old.slot * 2];
        let pending = entry.load(Acquire);
        exited(&memory, 1);
        let id = successor(&memory).unwrap();
        let replacement = Owner::enter(&memory, id).unwrap();
        assert_eq!(old.slot, replacement.slot);
        publish_exit(words, entry, pending);
        ExitWatch::new(&memory).unwrap().poll();
        assert_eq!(entry.load(Acquire), LIVE | id);
        assert_eq!(words[CHANGES].load(Acquire), 1);
    }

    #[test]
    fn same_local_slot_across_upgrade_and_rollback_never_refunds_a_live_worker() {
        let plan = layout(&Config::default(), &Registry::new()).unwrap();
        let memory = Arc::new(SharedMemory::create_with_zones(plan.bytes, &plan.zones).unwrap());
        let old = Owner::enter(&memory, 1).unwrap();
        let candidate_id = successor(&memory).unwrap();
        let candidate = Owner::enter(&memory, candidate_id).unwrap();
        assert_ne!(old.slot, candidate.slot);
        exited(&memory, candidate_id);
        let replacement = Owner::enter(&memory, 2).unwrap();
        let (mut revision, mut exits) = (None, Arc::default());
        replacement.refresh(&mut revision, &mut exits);
        assert_eq!(exits[&candidate.slot], candidate_id);
        assert!(!exits.contains_key(&old.slot));
        let previous = exits.clone();
        replacement.refresh(&mut revision, &mut exits);
        assert!(Arc::ptr_eq(&previous, &exits));
        exited(&memory, 1);
        let next = Owner::enter(&memory, successor(&memory).unwrap()).unwrap();
        assert_eq!(next.slot, old.slot);
        next.refresh(&mut revision, &mut exits);
        assert!(exits[&old.slot] >= 1);
        assert!(exits[&replacement.slot] < 2);
    }
}
