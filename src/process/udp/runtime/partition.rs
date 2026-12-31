//! Reuse the expiry index as a bounded snapshot iterator. A repairing
//! partition has no inbound dispatch. No O(session count) side index, extra
//! watcher per flow, or process-wide stop is needed.
use super::*;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Stage {
    Draining,
    Detaching,
    Loading,
    Prepared,
    Probing,
}

pub(super) struct Cut {
    part: Partition,
    stage: Stage,
    cursor: (u64, u64),
    high: (u64, u64),
    drain_until: u64,
    accepted: u64,
    registration_limit: u64,
    operation: (u64, u32),
    operation_limit: (u64, u32),
    expected: usize,
    installed: usize,
}

impl Service {
    pub(super) fn on_partition(&self, id: u64, q: usize) -> bool {
        self.records
            .get(&id)
            .is_some_and(|r| r.partition as usize == q)
    }
    pub(super) fn stopped(&self, q: usize) -> bool {
        self.cut
            .as_ref()
            .is_some_and(|tx| tx.part.q == q && tx.stage != Stage::Probing)
    }
    pub(super) fn install_partition(&mut self, r: Record) -> io::Result<()> {
        let Some(tx) = &self.cut else {
            return Err(invalid("unsolicited partition record"));
        };
        if tx.stage != Stage::Loading
            || tx.part.q != r.meta.partition
            || tx.installed == tx.expected
            || !self.store.admitted(r.meta)
        {
            return Err(invalid("invalid partition record"));
        }
        self.install(r)?;
        self.cut.as_mut().unwrap().installed += 1;
        Ok(())
    }

    pub(super) fn partition(
        &mut self,
        link: &mut Link,
        p: Partition,
        step: RepairStep,
        #[cfg(target_os = "linux")] poller: &crate::platform::Poller,
    ) -> io::Result<()> {
        if p.access != self.access
            || p.attempt <= p.access
            || p.q >= self.store.plan.owner_partitions
        {
            return Err(invalid("invalid partition version"));
        }
        #[cfg(target_os = "linux")]
        let index = self
            .sockets
            .binary_search_by_key(&p.q, |(q, _)| *q)
            .map_err(|_| invalid("missing partition socket"))?;
        if step == RepairStep::Stop && self.cut.is_none() && p.attempt > self.last_repair {
            #[cfg(target_os = "linux")]
            poller.set_readable(
                self.sockets[index].1.as_raw_fd(),
                super::super::super::worker::MANAGED_TOKEN,
                false,
            )?;
            self.last_repair = p.attempt;
            self.cut = Some(Cut {
                part: p,
                stage: Stage::Draining,
                cursor: (0, 0),
                high: (0, 0),
                drain_until: now_ms().saturating_add(5000),
                accepted: 0,
                registration_limit: self.pending.last().copied().unwrap_or(0),
                operation: (0, 0),
                operation_limit: self
                    .operations
                    .pending
                    .last_key_value()
                    .map(|(k, _)| *k)
                    .unwrap_or_default(),
                expected: 0,
                installed: 0,
            });
            return Ok(());
        }
        let tx = self
            .cut
            .as_mut()
            .filter(|tx| tx.part == p)
            .ok_or_else(|| invalid("stale partition command"))?;
        match (tx.stage, step) {
            (Stage::Loading, RepairStep::Seal(n)) if n == tx.expected && n == tx.installed => {
                tx.stage = Stage::Prepared;
                link.control(Msg::Partition(p, RepairStep::Prepared));
            }
            (Stage::Prepared, RepairStep::Grant) => {
                self.activate_partition(p.q, p.attempt)?;
                self.probes_left = 1;
                #[cfg(target_os = "linux")]
                {
                    poller.set_readable(
                        self.sockets[index].1.as_raw_fd(),
                        super::super::super::worker::MANAGED_TOKEN,
                        true,
                    )?;
                    self.cursor = index;
                    self.queues_left = 0;
                }
                #[cfg(windows)]
                {
                    self.router.resume_partition(p.q, p.attempt)?;
                    self.ready.begin_cover();
                }
                self.cut.as_mut().unwrap().stage = Stage::Probing;
            }
            _ => return Err(invalid("out of order partition command")),
        }
        Ok(())
    }

    // None means settled. Some(true) requests another slice, Some(false)
    // waits for the head registration or async operation to finish.
    fn scan_drain(&mut self, q: usize) -> Option<bool> {
        use std::ops::Bound::{Excluded, Included};
        let tx = self.cut.as_mut().unwrap();
        let belongs = |id: &u64| {
            self.records
                .get(id)
                .is_some_and(|r| r.partition as usize == q)
        };
        let mut budget = BATCH;
        if tx.accepted < tx.registration_limit {
            for &id in self
                .pending
                .range((Excluded(tx.accepted), Included(tx.registration_limit)))
            {
                if belongs(&id) {
                    return Some(false);
                }
                tx.accepted = id;
                budget -= 1;
                if budget == 0 {
                    return Some(true);
                }
            }
            tx.accepted = tx.registration_limit;
        }
        if tx.operation < tx.operation_limit {
            for (&key, _) in self
                .operations
                .pending
                .range((Excluded(tx.operation), Included(tx.operation_limit)))
            {
                if belongs(&key.0) {
                    return Some(false);
                }
                tx.operation = key;
                budget -= 1;
                if budget == 0 {
                    return Some(true);
                }
            }
            tx.operation = tx.operation_limit;
        }
        None
    }

    pub(super) fn progress_partition(
        &mut self,
        link: &mut Link,
        now: u64,
        #[cfg(target_os = "linux")] poller: &crate::platform::Poller,
    ) -> io::Result<bool> {
        let tx = self.cut.as_ref().unwrap();
        let p = tx.part;
        if tx.stage == Stage::Draining {
            self.settle_held_partition(p.q)?;
            #[cfg(windows)]
            if let Err(e) = self.router.pause_partition(p.q) {
                if e.kind() == io::ErrorKind::WouldBlock {
                    return Ok(false);
                }
                return Err(e);
            }
            if now >= self.cut.as_ref().unwrap().drain_until {
                // No private reference has been removed yet. A slow
                // operation must not force unrelated partitions to stop.
                #[cfg(target_os = "linux")]
                {
                    let index = self
                        .sockets
                        .binary_search_by_key(&p.q, |(q, _)| *q)
                        .map_err(|_| invalid("missing cancelled UDP queue"))?;
                    poller.set_readable(
                        self.sockets[index].1.as_raw_fd(),
                        super::super::super::worker::MANAGED_TOKEN,
                        true,
                    )?;
                }
                #[cfg(windows)]
                self.router.resume_partition(p.q, p.attempt)?;
                self.lease = Default::default();
                self.cut = None;
                link.control(Msg::Partition(p, RepairStep::Cancelled));
                return Ok(false);
            }
            // New operations on this q are fenced. Check a bounded slice
            // of pre-existing keys and never revisit completed siblings.
            if let Some(more) = self.scan_drain(p.q) {
                return Ok(more);
            }
            if self
                .sends
                .iter()
                .any(|send| self.on_partition(send.id, p.q))
            {
                return Ok(false);
            }
            let tx = self.cut.as_mut().unwrap();
            tx.stage = Stage::Detaching;
            tx.high = self.expiry.last().copied().unwrap_or_default();
        }
        if self.cut.as_ref().unwrap().stage != Stage::Detaching {
            return Ok(false);
        }
        use std::ops::Bound::{Excluded, Included};
        let tx = self.cut.as_mut().unwrap();
        let mut ids = [0; BATCH];
        let mut removed = 0;
        let mut rows = self.expiry.range((Excluded(tx.cursor), Included(tx.high)));
        let mut more = true;
        for _ in 0..BATCH {
            let Some(&key) = rows.next() else {
                more = false;
                break;
            };
            tx.cursor = key;
            if self
                .records
                .get(&key.1)
                .is_some_and(|r| r.partition as usize == p.q)
            {
                ids[removed] = key.1;
                removed += 1;
            }
        }
        tx.expected += removed;
        if !more {
            tx.stage = Stage::Loading;
            link.control(Msg::Partition(p, RepairStep::Stopped(tx.expected)));
        }
        for id in &ids[..removed] {
            self.remove(*id)?;
        }
        Ok(more)
    }

    // A due entry must not move past the frozen upper bound of our scan.
    pub(super) fn detach_expired(&mut self, id: u64) -> io::Result<bool> {
        let tx = self.cut.as_mut().unwrap();
        if tx.stage != Stage::Detaching {
            return Ok(false);
        }
        tx.expected += 1;
        self.remove(id)?;
        Ok(true)
    }

    pub(super) fn finish_partition(&mut self, link: &mut Link) -> bool {
        let Some(tx) = self.cut.as_ref() else {
            return false;
        };
        if tx.stage != Stage::Probing || self.held.is_some() || self.probes_left != 0 {
            return false;
        }
        #[cfg(windows)]
        if self.ready.covering() {
            return true;
        }
        link.control(Msg::Partition(tx.part, RepairStep::Covered));
        self.cut = None;
        self.lease = Default::default();
        false
    }
}
