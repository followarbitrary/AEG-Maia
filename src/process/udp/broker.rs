//! A single writer owns the mapping of logical IDs to retained descriptors.
//! Snapshot and delta share the same ordered pipe. The cursor separates the
//! copied prefix (which needs deltas) from the still-live suffix.
mod handoff;
pub(in crate::process) use handoff::Change;
mod leases;
mod partition;
mod record;
mod recovery;
mod timing;
use super::*;
use record::BrokerRecord;
use std::ops::Bound::{Excluded, Unbounded};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Phase {
    Copy,
    Loading,
    Loaded,
    Sealing,
    Prepared,
    Granting,
    Ready,
    Serving,
    Live,
    Resuming(u64),
    Syncing,
    Retired,
}

struct Member {
    lease: leases::Ledger,
    generation: u64,
    access: u64,
    layout: Layout,
    grants: Vec<Partitions>,
    covered: usize,
    link: Link,
    deferred_write: bool,
    cursor: Option<Key>,
    phase: Phase,
    paused: Option<u64>,
    frozen: Option<u64>,
    failed: bool,
    restore_deadline: Option<Instant>,
    role: Option<RoleCommand>,
    reinstalling: bool,
    revoke_deadline: Option<Instant>,
    stop_overdue: bool,
    part: Option<partition::Repair>,
    registry_requested: bool,
    registry_until: Option<Instant>,
}
struct RoleCommand {
    through: u64,
    sent: bool,
    deadline: Instant,
    probing: bool,
    reading: bool,
}
impl Member {
    fn live(&self) -> bool {
        self.phase == Phase::Live && self.paused.is_none() && !self.failed
    }
    fn command(&mut self, phase: Phase, msg: Msg, probing: bool) {
        if !probing && phase == Phase::Granting {
            for &run in &self.grants {
                self.link.control(Msg::Permit {
                    access: self.access,
                    run,
                });
            }
        }
        if !probing && matches!(phase, Phase::Serving | Phase::Resuming(_)) {
            self.covered = 0;
        }
        self.phase = phase;
        self.link.control(msg);
        self.role = Some(RoleCommand {
            through: self.link.sent + self.link.out.len() as u64,
            sent: false,
            deadline: Instant::now() + Duration::from_secs(2),
            probing,
            reading: false,
        });
    }
    fn check_progress(&mut self) -> io::Result<()> {
        let now = Instant::now();
        if self.restore_deadline.is_some_and(|at| now >= at) {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "UDP restore timeout",
            ));
        }
        let Some(role) = &mut self.role else {
            return Ok(());
        };
        if !role.sent && !role.probing && self.link.sent >= role.through {
            role.sent = true;
            role.deadline = now + Duration::from_secs(2);
        }
        if role.probing && self.link.sent >= role.through {
            role.sent = true;
        }
        if role.deadline <= now {
            if !role.sent || role.probing {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    if role.sent {
                        "UDP role acknowledgement timeout"
                    } else {
                        "UDP role send timeout"
                    },
                ));
            }
            let g = match self.phase {
                Phase::Resuming(g) => g,
                _ => self.generation,
            };
            // A late service turn or a blocked query must not extend
            // the original deadline a second time.
            let until = role.deadline + Duration::from_secs(2);
            let reading = role.reading;
            self.command(self.phase, Msg::CheckRole(g), true);
            let probe = self.role.as_mut().unwrap();
            probe.deadline = until;
            probe.reading = reading;
        }
        Ok(())
    }
    fn owns(&self, partition: usize) -> bool {
        partition % self.layout.workers == self.layout.reader
    }
    fn copied(&self, key: Key) -> bool {
        self.phase != Phase::Copy || self.cursor.is_some_and(|c| key <= c)
    }
    fn copy(&mut self, records: &BTreeMap<Key, BrokerRecord>) {
        if self.phase != Phase::Copy || !self.link.out.is_empty() {
            return;
        }
        let from = self.cursor.map_or(Unbounded, Excluded);
        let mut range = records.range((from, Unbounded));
        for _ in 0..BATCH {
            let Some((&key, record)) = range.next() else {
                self.phase = Phase::Loading;
                self.link.control(Msg::Snapshot);
                return;
            };
            self.cursor = Some(key);
            if self.owns(record.partition()) {
                self.link
                    .queue(Msg::Install(record.meta(key)), Some(&record.socket))
            }
        }
    }
}
struct Barrier {
    generation: u64,
    deadline: Instant,
    freeze: bool,
    seal: bool,
}

#[derive(Default, PartialEq, Eq)]
enum Incoming {
    #[default]
    None,
    Snapshot,
    Sealed,
}

#[derive(Default)]
pub(in crate::process) struct Broker {
    timing: timing::Timing,
    export: Option<handoff::Export>,
    incoming: Incoming,
    members: BTreeMap<usize, Member>,
    stores: BTreeMap<SocketAddr, Store>,
    records: BTreeMap<Key, BrokerRecord>,
    // Keep claims until all other possible references have been detached.
    closing: VecDeque<Meta>,
    // No earlier process can hold IDs allocated after the last fork or
    // snapshot fence. Keep newer releases independent of a stalled retiree.
    inherited_through: BTreeMap<SocketAddr, u64>,
    // Require confirmed exit or independent UDP detach, with no scheduled replacement.
    parked: std::collections::BTreeSet<usize>,
    active: Option<u64>,
    owners: Vec<usize>,
    repairs: BTreeMap<usize, (u64, Instant)>,
    stop_timeouts: u64,
    reap_cursor: Option<Key>,
    next_sweep: Option<Instant>,
    restored: u64,
    registry_reconnects: u64,
    partition_repairs: u64,
    partition_clock: u64,
    preflight_deadline: Option<Instant>,
    expired_parked: u64,
    bank: usize,
    workers: usize,
    barrier: Option<Barrier>,
    // Ordered by reader number, independent of the supervisor slot number.
    candidates: Vec<usize>,
    interrupted: bool,
    baseline: BTreeMap<SocketAddr, u64>,
    loss_rollbacks: u64,
    duplicate_registrations: u64,
    scratch: Vec<usize>,
    #[cfg(windows)]
    forwarding: BTreeMap<SocketAddr, Region>,
    #[cfg(windows)]
    retired: Vec<(usize, u64)>,
}
impl Broker {
    pub fn status(
        &self,
        preparing: bool,
        stopping: bool,
    ) -> Option<crate::process::ManagedUdpStatus> {
        use crate::process::{ManagedUdpStatus, UdpPhase};
        if self.stores.is_empty() {
            return None;
        }
        let phase = if stopping {
            UdpPhase::Stopping
        } else if let Some(barrier) = &self.barrier {
            if barrier.seal {
                UdpPhase::Sealing
            } else if barrier.freeze {
                UdpPhase::Freezing
            } else {
                UdpPhase::Pausing
            }
        } else if self.members.values().any(|m| m.revoke_deadline.is_some()) {
            UdpPhase::Isolating
        } else if preparing {
            UdpPhase::Preparing
        } else if self
            .members
            .values()
            .any(|m| matches!(m.phase, Phase::Resuming(_)))
        {
            UdpPhase::Resuming
        } else if !self.repairs.is_empty()
            || self
                .members
                .values()
                .any(|m| m.part.is_some() || m.phase == Phase::Syncing)
        {
            UdpPhase::Restoring
        } else if self.workers != 0 && self.parked.len() == self.workers {
            UdpPhase::Unavailable
        } else if !self.parked.is_empty() {
            UdpPhase::PartialServing
        } else if self.settled() {
            UdpPhase::Serving
        } else if self.serving() {
            UdpPhase::Detaching
        } else if self.members.values().any(Member::live) {
            UdpPhase::PartialServing
        } else {
            UdpPhase::Restoring
        };
        Some(ManagedUdpStatus {
            timing_generation: self.timing.generation,
            generation_start_us: self.timing.start,
            fork_done_us: self.timing.fork_done,
            pause_us: self.timing.pause,
            commit_us: self.timing.commit,
            first_read_us: self.timing.first_read,
            covered_us: self.timing.covered,
            retired_us: self.timing.retired,
            phase,
            registered_sessions: self.records.len(),
            expected_partitions: self.stores.values().map(|s| s.plan.owner_partitions).sum(),
            serving_partitions: self
                .members
                .values()
                .filter(|m| Some(m.generation) == self.active && m.live())
                .map(|m| {
                    m.grants
                        .iter()
                        .map(|run| run.count)
                        .sum::<usize>()
                        .saturating_sub(usize::from(m.part.is_some()))
                })
                .sum(),
            detected_losses: self
                .stores
                .values()
                .map(Store::losses)
                .fold(0, u64::saturating_add),
            loss_rollbacks: self.loss_rollbacks,
            duplicate_registrations: self.duplicate_registrations,
            stop_timeouts: self.stop_timeouts,
            registry_reconnects: self.registry_reconnects,
            partition_repairs: self.partition_repairs,
            reinstalled_readers: self.restored,
            expired_parked_sessions: self.expired_parked,
            pending_releases: self.closing.len(),
            parked_readers: self.parked.len(),
            serving_readers: self
                .members
                .values()
                .filter(|m| Some(m.generation) == self.active && m.live())
                .count(),
        })
    }
    #[cfg(target_os = "linux")]
    pub fn inherit(self, start: &mut Start) {
        // This runs only on the child's private post-fork image. Drop
        // unrelated descriptors and all inherited custody links before
        // privilege changes or module hooks, even on same-slot recovery.
        let mut unused = close::CloseBatch::new(self.records.len());
        for (key, row) in self.records {
            if row.partition() % start.layout.workers == start.layout.reader {
                start.inherited.push(row.into_record(key));
            } else {
                unused.push(row.socket);
            }
        }
        unused.finish();
    }
    #[cfg(target_os = "linux")]
    pub fn retained(&self) -> usize {
        self.records.len()
    }
    pub fn bank(&self, generation: u64) -> usize {
        if self.active == Some(generation) {
            self.bank
        } else {
            1 - self.bank
        }
    }
    #[cfg(target_os = "linux")]
    pub fn watch(&self, poller: &crate::platform::Poller, slot: usize) -> io::Result<()> {
        use std::os::fd::AsRawFd;
        if let Some(m) = self.members.get(&slot) {
            poller.add(m.link.channel.as_raw_fd(), super::CUSTODY_TOKEN)?;
        }
        Ok(())
    }
    pub fn wait_limit_ms(&self) -> u128 {
        let mut prompt = (cfg!(windows) && self.enabled())
            || !self.closing.is_empty()
            || !self.repairs.is_empty()
            || self
                .members
                .values()
                .any(|m| m.registry_until.is_some() && m.revoke_deadline.is_none())
            || self.reap_cursor.is_some();
        for m in self.members.values().filter(|m| !m.failed) {
            // Pause, Freeze, Seal and role changes can enqueue after pump.
            // Avoid one timer tick before the next regular pump, preserving
            // its expiry checks. A short write or exhausted batch keeps
            // the retry delay even when new frames arrive behind it.
            if !m.deferred_write && !m.link.out.is_empty() {
                return 0;
            }
            prompt |= m.part.is_some()
                || !m.link.out.is_empty()
                || !matches!(m.phase, Phase::Live | Phase::Retired)
                || m.link.channel.buffered();
        }
        if prompt { 1 } else { 20 }
    }
    pub fn enabled(&self) -> bool {
        !self.stores.is_empty()
    }
    pub fn park(&mut self, slot: usize) {
        if self.enabled() && !self.members.contains_key(&slot) {
            self.parked.insert(slot);
        }
    }
    pub fn degraded(&self) -> bool {
        !self.parked.is_empty()
    }
    fn checkpoint(&mut self) {
        for (&addr, store) in &self.stores {
            self.inherited_through.insert(addr, store.last_issued());
        }
    }
    pub fn live(&self, slot: usize) -> bool {
        !self.parked.contains(&slot) && self.members.get(&slot).is_none_or(Member::live)
    }
    pub fn serving(&self) -> bool {
        if !self.repairs.is_empty() || self.members.values().any(|m| m.part.is_some()) {
            return false;
        }
        #[cfg(windows)]
        if !self.retired.is_empty() {
            return false;
        }
        self.members
            .values()
            .filter(|m| Some(m.generation) == self.active && m.live())
            .count()
            + self.parked.len()
            == self.workers
    }
    pub fn settled(&self) -> bool {
        self.members.len() + self.parked.len() == self.workers && self.serving()
    }
    pub fn activated(&mut self, slot: usize, timeout_ms: u64) {
        if let Some(m) = self.members.get_mut(&slot) {
            if self.active == Some(m.generation)
                && matches!(
                    m.phase,
                    Phase::Copy | Phase::Loading | Phase::Loaded | Phase::Sealing
                )
            {
                m.restore_deadline
                    .get_or_insert_with(|| Instant::now() + Duration::from_millis(timeout_ms));
            }
        }
    }
    pub fn begin(
        &mut self,
        shared: &Arc<SharedMemory>,
        plans: &BTreeMap<SocketAddr, ManagedUdp>,
    ) -> io::Result<()> {
        if plans.is_empty() {
            return Ok(());
        }
        if !self.settled() {
            return Err(invalid(
                "managed UDP is still detaching or restoring a worker",
            ));
        }
        self.timing = timing::Timing::begin();
        self.interrupted = false;
        self.baseline.clear();
        for (&addr, plan) in plans {
            let store = Store::new(shared, addr, plan)?;
            // Track before launching the first candidate. No first/last
            // Track acknowledgement race between different worker pipes.
            self.baseline.insert(addr, store.losses());
            self.stores.insert(addr, store);
            #[cfg(windows)]
            {
                let region = shared.region(&format!("{}/forward", name(addr)))?;
                // A delayed, cancelled successor must never reset a bank
                // that the serving master may already have reused.
                if self.incoming == Incoming::None {
                    plan.forward().reset(&region, 1 - self.bank)?;
                }
                self.forwarding.insert(addr, region);
            }
        }
        Ok(())
    }
    #[cfg(windows)]
    pub fn reset(&mut self) -> io::Result<()> {
        let mut busy = false;
        for &(reader, access) in &self.retired {
            for (addr, store) in &self.stores {
                let region = &self.forwarding[addr];
                match store
                    .plan
                    .forward()
                    .reset_member(region, self.bank, reader, access)
                {
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => busy = true,
                    result => result?,
                }
            }
        }
        if busy {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        self.retired.clear();
        Ok(())
    }
    pub fn add(&mut self, slot: usize, generation: u64, layout: Layout, channel: UdpChannel) {
        self.checkpoint();
        if self.incoming == Incoming::None {
            for store in self.stores.values() {
                store.fence(layout.bank, layout.reader, false);
            }
        }
        if Some(generation) != self.active {
            self.candidates.resize(layout.workers, usize::MAX);
            self.candidates[layout.reader] = slot;
            self.timing.spawned(generation);
        }
        let grants = self
            .stores
            .iter()
            .filter_map(|(&addr, store)| {
                let count = store
                    .plan
                    .owner_partitions
                    .saturating_sub(layout.reader)
                    .div_ceil(layout.workers);
                (count > 0 || cfg!(windows)).then_some(Partitions {
                    addr,
                    first: layout.reader,
                    stride: layout.workers,
                    count,
                })
            })
            .collect();
        self.members.insert(
            slot,
            Member {
                lease: Default::default(),
                generation,
                layout,
                grants,
                covered: 0,
                access: 0,
                link: Link::new(channel),
                deferred_write: false,
                cursor: None,
                phase: Phase::Copy,
                paused: None,
                frozen: None,
                failed: false,
                restore_deadline: None,
                role: None,
                reinstalling: false,
                revoke_deadline: None,
                stop_overdue: false,
                part: None,
                registry_requested: false,
                registry_until: None,
            },
        );
        #[cfg(target_os = "linux")]
        {
            // The inherited prefix is the exact registry at fork. Only
            // changes observed after this point need SCM_RIGHTS delivery.
            let m = self.members.get_mut(&slot).unwrap();
            m.phase = Phase::Loading;
            m.link.control(Msg::Snapshot);
        }
    }
    pub fn identify(&mut self, slot: usize, access: u64) {
        if let Some(m) = self.members.get_mut(&slot) {
            m.access = access;
            m.link.book = journal::Book::receiver(access);
        }
    }
    pub fn quiesced(&mut self, slot: usize) {
        // The main pipe can win the race with the dedicated Detached
        // frame. Both are emitted only after the UDP driver is released.
        if self
            .members
            .get(&slot)
            .is_some_and(|m| m.phase == Phase::Retired)
        {
            self.members.remove(&slot);
        }
    }
    pub fn awaiting_stop(&self, slot: usize) -> bool {
        self.members
            .get(&slot)
            .is_some_and(|m| m.revoke_deadline.is_some())
    }
    #[cfg(target_os = "linux")]
    pub fn unwatch(&self, slot: usize, poller: &crate::platform::Poller) {
        use std::os::fd::AsRawFd;
        if let Some(m) = self.members.get(&slot) {
            let _ = poller.delete(m.link.channel.as_raw_fd());
        }
    }
    pub fn revoke(&mut self, slot: usize) -> Option<u64> {
        let m = self.members.get_mut(&slot)?;
        if !m.failed || m.revoke_deadline.is_some() || Some(m.generation) != self.active {
            return None;
        }
        for store in self.stores.values() {
            store.fence(m.layout.bank, m.layout.reader, true);
        }
        m.revoke_deadline = Some(Instant::now() + Duration::from_secs(2));
        Some(m.access)
    }
    pub fn stopped(&mut self, slot: usize, access: u64) {
        let Some(m) = self.members.get(&slot) else {
            return;
        };
        if m.access != access
            || Some(m.generation) != self.active
            || !(m.revoke_deadline.is_some() || m.reinstalling || m.phase == Phase::Syncing)
        {
            return;
        }
        let once = !m.reinstalling;
        self.remove(slot);
        self.park(slot);
        if once {
            self.repairs
                .insert(slot, (access, Instant::now() + Duration::from_secs(2)));
        }
    }
    pub fn repair(&self) -> Option<(usize, u64)> {
        #[cfg(windows)]
        if !self.retired.is_empty() {
            return None;
        }
        self.repairs
            .first_key_value()
            .map(|(&slot, &(access, _))| (slot, access))
    }
    pub fn repair_overdue(&self, slot: usize) -> bool {
        self.repairs
            .get(&slot)
            .is_some_and(|&(_, at)| Instant::now() >= at)
    }
    pub fn cancel_repair(&mut self, slot: usize) {
        self.repairs.remove(&slot);
    }
    // Reinstall and partition repair both consume the supervisor's worker
    // clock. A reader may only receive a new credential from its own epoch.
    pub fn repair_access(previous: u64, next: u64) -> io::Result<u64> {
        use crate::process::ownership::EPOCH;
        if next <= previous || next >= 1 << 62 || next / EPOCH != previous / EPOCH {
            return Err(invalid("UDP repair identity space exhausted"));
        }
        Ok(next)
    }
    pub fn reinstall(
        &mut self,
        slot: usize,
        access: u64,
        layout: Layout,
        channel: UdpChannel,
        timeout: u64,
    ) {
        self.repairs.remove(&slot);
        self.parked.remove(&slot);
        self.add(
            slot,
            self.active.expect("current generation"),
            layout,
            channel,
        );
        let m = self.members.get_mut(&slot).unwrap();
        m.access = access;
        m.link.book = journal::Book::receiver(access);
        // No fork took place. Transfer the registry through fresh credentials,
        // also on Linux. The new copy owns no earlier generation's references.
        m.link.out.clear();
        m.phase = Phase::Copy;
        m.reinstalling = true;
        self.activated(slot, timeout);
    }
    pub fn reap(&mut self, slot: usize, generation: u64) {
        self.timing.retire(generation);
        // An exited reader leaves a reusable supervisor slot. A cancelled
        // candidate in that slot must not revoke the active roster's proof.
        if self.active == Some(generation) && self.parked.remove(&slot) {
            self.repairs.remove(&slot);
            self.interrupted |= !self.candidates.is_empty() || self.export.is_some();
        }
        if self
            .members
            .get(&slot)
            .is_some_and(|m| m.generation == generation)
        {
            self.remove(slot);
        }
    }
    fn remove(&mut self, slot: usize) {
        // A complete registration can be queued before waitpid wins the
        // race with the channel. Salvage that ordered prefix before reclaiming
        // unpublished slots. The sender has exited or dropped its channel.
        if self.members.get(&slot).is_some_and(|m| {
            Some(m.generation) == self.active
                && (!m.failed || m.link.broken || m.revoke_deadline.is_some())
        }) {
            while let Ok(Some((msg, socket))) = self.members.get_mut(&slot).unwrap().link.recv() {
                if self.apply_message(slot, msg, socket).is_err() {
                    break;
                }
            }
        }
        if let Some(mut m) = self.members.remove(&slot) {
            // Before binary commit the predecessor owns every reservation.
            // A candidate killed midway through retraction could otherwise
            // leave an endpoint marked busy beyond the predecessor's rollback.
            if self.incoming == Incoming::None {
                m.release_leases(&self.stores);
            }
            if Some(m.generation) == self.active {
                self.interrupted |= !self.candidates.is_empty() || self.export.is_some();
                for store in self.stores.values() {
                    store.recover(m.access)
                }
                #[cfg(windows)]
                self.retired.push((m.layout.reader, m.access));
            }
        }
    }
    fn delta(&mut self, meta: Meta, msg: Msg, socket: Option<&Arc<UdpSocket>>) {
        if let Some(export) = &mut self.export {
            self.interrupted |= !export.track(meta, socket);
        }
        if self.candidates.is_empty() {
            return;
        }
        let slot = self.candidates[meta.partition % self.candidates.len()];
        if let Some(other) = self.members.get_mut(&slot) {
            if !other.failed
                && other.copied(meta.key)
                && other.phase != Phase::Retired
                && Some(other.generation) != self.active
            {
                if other.link.out.len() >= 8192 {
                    // Never grow the queue or fail the established owner.
                    self.interrupted = true;
                } else {
                    other.link.queue(msg, socket);
                }
            }
        }
    }
    fn apply_message(
        &mut self,
        slot: usize,
        msg: Msg,
        socket: Option<UdpSocket>,
    ) -> io::Result<()> {
        let logged = matches!(msg, Msg::Register(_) | Msg::Release(_) | Msg::Resolve(_));
        self.message(slot, msg, socket)?;
        if logged {
            self.members.get_mut(&slot).unwrap().link.book.applied();
        }
        Ok(())
    }
    fn message(&mut self, slot: usize, msg: Msg, socket: Option<UdpSocket>) -> io::Result<()> {
        let m = self.members.get_mut(&slot).unwrap();
        let active = self.active == Some(m.generation);
        match msg {
            Msg::Partition(part, step) if active => return self.partition(slot, part, step),
            Msg::Lease(msg) => m.lease_reply(msg, &self.stores)?,
            Msg::Query(epoch) if active => m.link.book.query(epoch)?,
            Msg::Reconciled { epoch, issued }
                if active
                    && m.phase == Phase::Syncing
                    && epoch == m.link.book.epoch
                    && issued == m.link.book.processed =>
            {
                m.release_leases(&self.stores);
                m.restore_deadline = None;
                m.command(Phase::Serving, Msg::Serve, false);
            }
            Msg::Loaded if m.phase == Phase::Loading => m.phase = Phase::Loaded,
            Msg::Prepared if m.phase == Phase::Sealing => {
                m.phase = Phase::Prepared;
                m.restore_deadline = None;
            }
            Msg::Ready if active && m.phase == Phase::Granting => {
                #[cfg(windows)]
                for (addr, store) in &self.stores {
                    store.plan.forward().activate_member(
                        &self.forwarding[addr],
                        self.bank,
                        m.layout.reader,
                        m.access,
                    )?;
                }
                m.role = None;
                m.phase = Phase::Ready;
            }
            Msg::Reading { access, attempt }
            | Msg::Covered {
                access, attempt, ..
            } => {
                let expected = match m.phase {
                    Phase::Serving => m.generation,
                    Phase::Resuming(g) => g,
                    _ => return Ok(()),
                };
                if !active || access != m.access || attempt != expected {
                    return Ok(());
                }
                let role = m
                    .role
                    .as_mut()
                    .ok_or_else(|| invalid("no outstanding UDP command"))?;
                if let Msg::Covered { run, .. } = msg {
                    if !role.reading {
                        return Err(invalid("UDP coverage before reading"));
                    }
                    if m.grants.get(m.covered) == Some(&run) {
                        m.covered += 1;
                    } else if !m.grants[..m.covered].contains(&run) {
                        return Err(invalid("wrong UDP partition coverage"));
                    }
                } else if !role.reading {
                    // Opening the read loop and completing a full scan are
                    // distinct. Duplicate ACKs cannot renew either clock.
                    self.timing.reading(attempt);
                    role.reading = true;
                    role.sent = true;
                    role.deadline = Instant::now() + Duration::from_secs(10);
                }
            }
            Msg::Serving if active && m.phase == Phase::Serving => {
                if m.covered != m.grants.len() {
                    return Err(invalid("missing UDP partition coverage"));
                }
                m.release_leases(&self.stores);
                if m.link.book.epoch != 0 {
                    self.registry_reconnects += 1;
                }
                if m.reinstalling {
                    self.restored += 1;
                    m.reinstalling = false;
                }
                m.role = None;
                m.phase = Phase::Live;
                if self.timing.awaiting_coverage(m.generation)
                    && self
                        .members
                        .values()
                        .filter(|reader| Some(reader.generation) == self.active && reader.live())
                        .count()
                        == self.workers
                {
                    self.timing.covered = timing::now_us();
                }
            }
            // A role query may race the original ACK on the ordered pipe.
            Msg::Ready
                if matches!(
                    m.phase,
                    Phase::Ready
                        | Phase::Serving
                        | Phase::Live
                        | Phase::Resuming(_)
                        | Phase::Retired
                ) => {}
            Msg::Serving
                if matches!(m.phase, Phase::Live | Phase::Resuming(_) | Phase::Retired) => {}
            Msg::Resumed(g) => {
                if active && m.phase == Phase::Resuming(g) {
                    if m.covered != m.grants.len() {
                        return Err(invalid("missing UDP rollback coverage"));
                    }
                    m.role = None;
                    m.phase = Phase::Live;
                }
            }
            Msg::Paused(g) | Msg::Frozen(g) | Msg::Unsettled(g) => {
                if active
                    && m.phase == Phase::Live
                    && self.barrier.as_ref().is_some_and(|b| b.generation == g)
                {
                    match msg {
                        Msg::Paused(_) => m.paused = Some(g),
                        Msg::Frozen(_)
                            if self.barrier.as_ref().unwrap().freeze && m.paused == Some(g) =>
                        {
                            m.frozen = Some(g)
                        }
                        _ => self.interrupted = true,
                    }
                }
            }
            Msg::Detached if m.phase == Phase::Retired => {
                self.members.remove(&slot);
            }
            Msg::Register(meta)
                if active
                    && m.owns(meta.partition)
                    && m.frozen.is_none()
                    && matches!(
                        m.phase,
                        Phase::Serving | Phase::Live | Phase::Resuming(_) | Phase::Syncing
                    ) =>
            {
                let key = meta.key;
                if let Some(existing) = self.records.get(&key) {
                    if existing.meta(key) != meta {
                        return Err(invalid("conflicting UDP registration"));
                    }
                    // A repeated import is a new OS reference only. Keep the
                    // originally admitted transport and never issue Add twice.
                    drop(socket);
                    self.duplicate_registrations += 1;
                    m.link.control(Msg::Accepted(key));
                    return Ok(());
                }
                let store = self
                    .stores
                    .get(&key.0)
                    .ok_or_else(|| invalid("unknown UDP listener"))?;
                if m.grants
                    .binary_search_by_key(&key.0, |run| run.addr)
                    .is_err()
                    || meta.partition >= store.plan.owner_partitions
                    || meta.local.port() != key.0.port()
                    || meta.local.ip().is_unspecified()
                    || !key.0.ip().is_unspecified() && key.0.ip() != meta.local.ip()
                    || meta.local.is_ipv4() != key.0.is_ipv4()
                    || meta.client.is_ipv4() != key.0.is_ipv4()
                {
                    return Err(invalid("invalid UDP listener or partition"));
                }
                if !store.pending(meta, m.access) {
                    if key.1 == 0
                        || key.1 > store.last_issued()
                        || meta.slot >= store.plan.max_sessions
                    {
                        return Err(invalid("invalid UDP registration id"));
                    }
                    // A terminal id is never reissued. This includes a
                    // resolved slot already recycled by the same reader.
                    drop(socket);
                    m.link.control(Msg::Resolved(key));
                    return Ok(());
                }
                let record = BrokerRecord::checked(meta, socket)?;
                if m.link.book.expired() {
                    drop(record);
                    store.reject(meta, m.access)?;
                    m.link.control(Msg::Resolved(key));
                    return Ok(());
                }
                store.admit(meta, m.access)?;
                m.link.control(Msg::Accepted(key));
                self.delta(meta, Msg::Install(meta), Some(&record.socket));
                self.records.insert(key, record);
            }
            Msg::Resolve(meta)
                if active
                    && m.owns(meta.partition)
                    && m.frozen.is_none()
                    && matches!(
                        m.phase,
                        Phase::Serving | Phase::Live | Phase::Resuming(_) | Phase::Syncing
                    ) =>
            {
                let key = meta.key;
                let store = self
                    .stores
                    .get(&key.0)
                    .ok_or_else(|| invalid("unknown UDP listener"))?;
                if key.1 == 0 || key.1 > store.last_issued() || meta.slot >= store.plan.max_sessions
                {
                    return Err(invalid("invalid UDP resolution"));
                }
                let registered = self.records.get(&key);
                if registered.is_some_and(|r| r.meta(key) != meta) {
                    return Err(invalid("conflicting UDP resolution"));
                }
                if store.pending(meta, m.access) || store.rejected(meta, m.access) {
                    // Resolve follows all credentials on the ordered link.
                    // The worker has removed its local socket before sending.
                    store.abort_create(meta.slot, m.access);
                }
                // Admission is terminal. A delayed resolution cannot
                // revoke the successful registration, only Release can.
                m.link.control(if registered.is_some() {
                    Msg::Accepted(key)
                } else {
                    Msg::Resolved(key)
                });
            }
            Msg::Release(key)
                if active
                    && m.frozen.is_none()
                    && matches!(
                        m.phase,
                        Phase::Serving | Phase::Live | Phase::Resuming(_) | Phase::Syncing
                    ) =>
            {
                let Some(record) = self.records.get(&key) else {
                    if self
                        .stores
                        .get(&key.0)
                        .is_some_and(|s| key.1 != 0 && key.1 <= s.last_issued())
                    {
                        return Ok(());
                    }
                    return Err(invalid("unknown UDP release"));
                };
                if !m.owns(record.partition()) {
                    return Err(invalid("wrong UDP owner"));
                }
                let meta = self.records.remove(&key).unwrap().meta(key);
                self.delta(meta, Msg::Remove(key), None);
                if self.export.is_none()
                    && self.candidates.is_empty()
                    && key.1 > self.inherited_through[&key.0]
                {
                    self.stores[&key.0].release(meta);
                } else {
                    self.closing.push_back(meta);
                }
            }
            _ => return Err(invalid("unexpected UDP custody transition")),
        }
        Ok(())
    }
    // A single ordered scan feeds all candidate readers. Every reader
    // shares the same prefix, so a concurrent change needs at most one delta.
    #[cfg(windows)]
    fn snapshot(&mut self) {
        if self.candidates.is_empty() || self.interrupted {
            return;
        }
        let mut cursor = None;
        for slot in &self.candidates {
            let Some(m) = self.members.get(slot) else {
                return;
            };
            if m.failed || m.phase != Phase::Copy || !m.link.out.is_empty() {
                return;
            }
            cursor = m.cursor;
        }
        let mut range = self
            .records
            .range((cursor.map_or(Unbounded, Excluded), Unbounded));
        for _ in 0..BATCH {
            let Some((&key, record)) = range.next() else {
                for slot in &self.candidates {
                    let m = self.members.get_mut(slot).unwrap();
                    m.phase = Phase::Loading;
                    m.link.control(Msg::Snapshot);
                }
                return;
            };
            let slot = self.candidates[record.partition() % self.candidates.len()];
            self.members
                .get_mut(&slot)
                .unwrap()
                .link
                .queue(Msg::Install(record.meta(key)), Some(&record.socket));
            cursor = Some(key);
        }
        for slot in &self.candidates {
            self.members.get_mut(slot).unwrap().cursor = cursor;
        }
    }
    fn pump(&mut self, slot: usize) -> io::Result<()> {
        for _ in 0..BATCH {
            let Some(m) = self.members.get_mut(&slot) else {
                return Ok(());
            };
            if m.link.broken {
                return Err(io::ErrorKind::BrokenPipe.into());
            }
            // Reserve registry bandwidth for a partition's new descriptors
            // even under a continuous stream of sibling registrations.
            if m.part.is_some() && m.link.out.len() >= BATCH / 2 {
                break;
            }
            // Backpressure a slow registrant instead of accumulating
            // Accepted replies while it is not reading its channel.
            if Some(m.generation) == self.active && m.link.out.len() >= 2 * BATCH {
                break;
            }
            let Some((msg, socket)) = m.link.recv()? else {
                break;
            };
            self.apply_message(slot, msg, socket)?;
        }
        if let Some(m) = self.members.get_mut(&slot) {
            if self.active == Some(m.generation) {
                m.copy(&self.records);
                if m.part.is_some() {
                    m.progress_partition(&self.records, &self.stores)?;
                }
                if m.phase == Phase::Loaded && m.standby(&self.stores)? {
                    m.lease.verify(&self.stores)?;
                    m.link.control(Msg::Seal);
                    m.phase = Phase::Sealing;
                }
            }
            // Never push a command that expired while blocked. Check again
            // afterwards to start its ACK clock on the actual send turn.
            if m.role.is_some() || m.restore_deadline.is_some() {
                m.check_progress()?;
            }
            m.link.flush()?;
            m.deferred_write = !m.link.out.is_empty();
            if m.role.is_some() {
                m.check_progress()?;
            }
        }
        Ok(())
    }
    // A disabled reader cannot expire its own entries. Maintenance has no
    // data path. Only a settled roster may remove expired parked records,
    // so no candidate, borrowed credential or old fork can retain the FD.
    fn expire_parked(&mut self, now: Instant) {
        if self.parked.is_empty() || self.records.is_empty() {
            self.reap_cursor = None;
            self.next_sweep = None;
            return;
        }
        if self.next_sweep.is_some_and(|when| now < when) || !self.settled() {
            return;
        }
        let time = now_ms();
        let mut dead = Vec::new();
        let from = self.reap_cursor.map_or(Unbounded, Excluded);
        let mut scan = self.records.range((from, Unbounded));
        for _ in 0..BATCH * 8 {
            let Some((&key, r)) = scan.next() else {
                self.reap_cursor = None;
                self.next_sweep = Some(now + Duration::from_millis(50));
                break;
            };
            self.reap_cursor = Some(key);
            if self
                .parked
                .contains(&self.owners[r.partition() % self.workers])
            {
                let store = &self.stores[&key.0];
                if time.saturating_sub(store.last_slot(r.slot())) >= store.plan.idle_timeout_ms {
                    dead.push(key)
                }
            }
        }
        for key in dead {
            let meta = self.records.remove(&key).unwrap().meta(key);
            self.stores[&key.0].release(meta);
            self.expired_parked += 1;
        }
    }
    // Per-queue versions and full reader installations must never reuse
    // an access, including after process death and same-bank reinstallation.
    pub fn service_with_clock(&mut self, next: &mut u64) -> Vec<(usize, io::Error)> {
        self.partition_clock = (*next).saturating_sub(1);
        let errors = self.service();
        *next = self.partition_clock + 1;
        errors
    }
    pub fn service(&mut self) -> Vec<(usize, io::Error)> {
        let mut failures = Vec::new();
        if self.members.is_empty() && self.stores.is_empty() {
            return failures;
        }
        #[cfg(windows)]
        {
            // Fence a dead endpoint immediately, even when restart is
            // disabled. A busy ring must finish before reuse or reload.
            if !self.retired.is_empty() {
                let _ = self.reset();
            }
            self.snapshot();
        }
        let mut slots = std::mem::take(&mut self.scratch);
        slots.clear();
        let now = Instant::now();
        self.expire_parked(now);
        for (&slot, m) in &mut self.members {
            if !m.failed {
                slots.push(slot)
            } else if m.registry_until.is_some() && m.revoke_deadline.is_none() {
                failures.push((slot, io::ErrorKind::BrokenPipe.into()));
            } else if !m.stop_overdue && m.revoke_deadline.is_some_and(|end| end <= now) {
                // Keep one stop on the reliable lifecycle channel. Repeating
                // it could eventually exhaust the control outbox.
                m.stop_overdue = true;
                self.stop_timeouts += 1;
                failures.push((
                    slot,
                    io::Error::new(io::ErrorKind::TimedOut, "independent UDP stop unconfirmed"),
                ));
            }
        }
        for &slot in &slots {
            if let Err(e) = self.pump(slot) {
                let m = self.members.get_mut(&slot).unwrap();
                m.failed = true;
                if m.phase != Phase::Retired {
                    failures.push((slot, e))
                }
            }
        }
        self.scratch = slots;
        // A replacement follows the same restore protocol as a candidate.
        let current = self
            .members
            .values()
            .filter(|m| Some(m.generation) == self.active);
        let all_ready = current.clone().count() + self.parked.len() == self.workers
            && current.clone().all(|m| {
                matches!(m.phase, Phase::Ready | Phase::Serving | Phase::Live) && !m.failed
            });
        let can_release = current.clone().count() == self.members.len() && all_ready;
        for m in self
            .members
            .values_mut()
            .filter(|m| Some(m.generation) == self.active && !m.failed)
        {
            match m.phase {
                Phase::Prepared => {
                    m.command(Phase::Granting, Msg::Grant, false);
                }
                Phase::Ready => {
                    m.command(Phase::Serving, Msg::Serve, false);
                }
                _ => {}
            }
        }
        if can_release && self.export.is_none() {
            for _ in 0..BATCH {
                let Some(meta) = self.closing.pop_front() else {
                    break;
                };
                self.stores[&meta.key.0].release(meta)
            }
        }
        failures
    }
    pub fn prepare(&mut self, g: u64, workers: usize) -> io::Result<bool> {
        if self.stores.is_empty() {
            return Ok(true);
        }
        let candidates = self.members.values().filter(|m| m.generation == g);
        let old = self
            .members
            .values()
            .filter(|m| Some(m.generation) == self.active);
        if !self.interrupted
            && self
                .baseline
                .iter()
                .any(|(addr, &value)| self.stores[addr].losses() != value)
        {
            self.interrupted = true;
            self.loss_rollbacks += 1;
        }
        if self.interrupted {
            return Err(invalid(
                "UDP handoff interrupted by membership change, loss or backlog",
            ));
        }
        if candidates.clone().count() != workers
            || old.clone().count() + self.parked.len() != self.workers
            || candidates.clone().chain(old.clone()).any(|m| m.failed)
            || old
                .clone()
                .any(|m| m.phase != Phase::Live || m.part.is_some())
        {
            return Err(invalid("managed UDP membership changed"));
        }
        let Some(barrier) = self.barrier.as_mut() else {
            if candidates.clone().any(|m| m.phase != Phase::Loaded) {
                return Ok(false);
            }
            let ms = self
                .stores
                .values()
                .map(|s| s.plan.handoff_timeout_ms)
                .min()
                .unwrap();
            let until = *self
                .preflight_deadline
                .get_or_insert_with(|| Instant::now() + Duration::from_millis(ms));
            if Instant::now() >= until {
                return Err(invalid(
                    "UDP handoff deadline exceeded while preallocating leases",
                ));
            }
            if !self.supply(g)? {
                return Ok(false);
            }
            self.preflight_deadline = None;
            if self.export.is_none() {
                self.timing.pause = timing::now_us();
            }
            self.barrier = Some(Barrier {
                generation: g,
                deadline: Instant::now() + Duration::from_millis(ms),
                freeze: false,
                seal: false,
            });
            for m in self
                .members
                .values_mut()
                .filter(|m| Some(m.generation) == self.active)
            {
                m.link.control(Msg::Pause(g))
            }
            return Ok(false);
        };
        if barrier.generation != g || Instant::now() >= barrier.deadline {
            return Err(invalid("UDP handoff deadline exceeded"));
        }
        if !barrier.freeze && old.clone().all(|m| m.paused == Some(g)) {
            barrier.freeze = true;
            for m in self
                .members
                .values_mut()
                .filter(|m| Some(m.generation) == self.active)
            {
                m.link.control(Msg::Freeze(g))
            }
            return Ok(false);
        }
        if barrier.freeze && !barrier.seal && old.clone().all(|m| m.frozen == Some(g)) {
            // Every registration and release is ordered before Frozen. All
            // resulting Install/Remove frames precede Seal on the new pipe.
            for m in candidates.clone() {
                m.lease.verify(&self.stores)?;
            }
            barrier.seal = true;
            for m in self.members.values_mut().filter(|m| m.generation == g) {
                m.link.control(Msg::Seal);
                m.phase = Phase::Sealing
            }
            return Ok(false);
        }
        let prepared = barrier.seal && candidates.clone().all(|m| m.phase == Phase::Prepared);
        if prepared {
            for m in candidates {
                m.lease.verify(&self.stores)?;
            }
        }
        Ok(prepared)
    }
    pub fn commit(&mut self, g: u64, workers: usize) {
        if self.stores.is_empty() {
            return;
        }
        self.timing.commit = timing::now_us();
        self.barrier = None;
        self.checkpoint();
        self.owners = std::mem::take(&mut self.candidates);
        self.reap_cursor = None;
        self.parked.clear();
        self.active = Some(g);
        self.bank = 1 - self.bank;
        self.workers = workers;
        for m in self.members.values_mut() {
            if m.generation == g {
                if self.incoming != Incoming::None {
                    for store in self.stores.values() {
                        store.fence(m.layout.bank, m.layout.reader, false);
                    }
                }
                m.command(Phase::Granting, Msg::Grant, false);
            } else {
                m.release_leases(&self.stores);
                m.phase = Phase::Retired
            }
        }
        self.incoming = Incoming::None;
    }
    pub fn abort(&mut self, g: u64) {
        if self.barrier.as_ref().is_some_and(|b| b.generation != g) {
            return;
        }
        self.checkpoint();
        self.candidates.clear();
        let resume = self.barrier.take().is_some();
        self.preflight_deadline = None;
        for m in self.members.values_mut() {
            // A reader that stopped responding before Pause must also
            // prove it can still serve. Cancel is ordered before the probe.
            let verify = !resume && m.awaiting_preflight(g);
            if self.incoming == Incoming::None {
                m.abort_handoff_leases(&self.stores, g);
            }
            if m.generation == g {
                m.phase = Phase::Retired;
                m.failed = true;
            } else if Some(m.generation) == self.active
                && (resume || verify)
                && m.phase == Phase::Live
                && !m.failed
            {
                m.paused = None;
                m.frozen = None;
                m.command(
                    Phase::Resuming(g),
                    if resume {
                        Msg::Resume(g)
                    } else {
                        Msg::ConfirmLive(g)
                    },
                    false,
                );
            }
        }
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests;
