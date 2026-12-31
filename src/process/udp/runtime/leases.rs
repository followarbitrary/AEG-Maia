//! A candidate cannot spend until Permit + Grant. Tail use is bounded to
//! the exact old-reader ledger, without access to unrelated capacity.
use super::super::store::{Kind, LeaseMsg, Manifest};
use super::*;

#[derive(Default)]
pub(super) struct Inventory {
    batch: Option<Manifest>,
    active: bool,
    pub(super) guard: Option<u64>,
}
impl Runtime {
    pub(super) fn release_leases(&mut self) {
        for s in &mut self.services {
            s.lease = Inventory::default();
        }
    }
    pub(super) fn handle_lease(&mut self, msg: LeaseMsg) -> io::Result<()> {
        match msg {
            LeaseMsg::Guard { access, attempt }
                if self.access == access && self.role == Role::Live =>
            {
                for s in &mut self.services {
                    s.lease.guard = Some(attempt)
                }
                self.link
                    .control(Msg::Lease(LeaseMsg::Guarded { access, attempt }));
            }
            LeaseMsg::Cancel { access, attempt } if self.access == access => {
                for s in &mut self.services {
                    if s.lease.guard == Some(attempt)
                        || s.lease.batch.as_ref().is_some_and(|b| b.attempt == attempt)
                    {
                        s.lease = Inventory::default();
                    }
                }
            }
            LeaseMsg::Survey {
                addr,
                access,
                attempt,
                destinations,
            } => {
                if self.access != access || self.role != Role::Live {
                    return Err(invalid("unexpected UDP lease survey"));
                }
                let s = self.service(addr)?;
                s.lease.guard = Some(attempt);
                let counts = s.lease_demand()?;
                self.link.control(Msg::Lease(LeaseMsg::Demand {
                    addr,
                    access,
                    attempt,
                    counts,
                    destinations,
                }));
            }
            LeaseMsg::Offer { addr, batch } => {
                let run = self
                    .grants
                    .iter()
                    .find(|run| run.addr == addr)
                    .ok_or_else(|| invalid("unknown UDP lease address"))?;
                let count = batch.count();
                let role_ok = match batch.kind {
                    Kind::Candidate => {
                        self.role == Role::Standby
                            && batch.attempt == self.generation
                            && batch.partitions().count() == run.count
                    }
                    Kind::Tail | Kind::Partition(_) => self.role == Role::Live,
                };
                let scope_ok = batch.access == self.access
                    && batch.partitions().all(|q| q % run.stride == run.first);
                let access = batch.access;
                let attempt = batch.attempt;
                let epoch = batch.epoch;
                let s = self.service(addr)?;
                let valid = role_ok && scope_ok && batch.valid(&s.store);
                if valid {
                    s.lease = Inventory {
                        batch: Some(batch),
                        active: false,
                        guard: s.lease.guard,
                    };
                }
                self.link.control(Msg::Lease(LeaseMsg::Receipt {
                    addr,
                    access,
                    attempt,
                    epoch,
                    count,
                    valid,
                }));
            }
            _ => return Err(invalid("unexpected UDP lease reply")),
        }
        Ok(())
    }
    pub(super) fn standby_leases(&mut self, activate: bool) -> io::Result<()> {
        for (s, run) in self.services.iter_mut().zip(&self.grants) {
            if run.count != 0 && s.store.plan.candidate_floor() != 0 {
                s.validate_stock(Kind::Candidate, self.generation)?;
                s.lease.active = activate;
            }
        }
        Ok(())
    }
    pub(super) fn arm_tail(&mut self, g: u64) -> io::Result<bool> {
        for (s, run) in self.services.iter_mut().zip(&self.grants) {
            if s.held.is_some() {
                return Ok(false);
            }
            let demand = s.lease_demand()?;
            let stock = s
                .lease
                .batch
                .as_ref()
                .filter(|b| b.kind == Kind::Tail && b.attempt == g);
            if stock.is_some_and(|batch| !batch.valid(&s.store)) {
                return Ok(false);
            }
            for i in 0..run.count {
                let q = run.first + i * run.stride;
                if demand[q].max(s.store.plan.lease_tail_burst_per_partition)
                    > stock.map_or(0, |b| b.remaining(q))
                {
                    return Ok(false);
                }
            }
            if stock.is_none() {
                s.lease.batch = None
            }
            s.lease.active = true;
        }
        Ok(true)
    }
}
impl Service {
    pub(super) fn protect_admission(
        &mut self,
        link: &mut Link,
        admission: Admission,
        forwarded: bool,
    ) {
        debug_assert!(self.held.is_none());
        if !self.lease.active {
            if let Some(attempt) = self.lease.guard {
                link.control(Msg::Lease(LeaseMsg::Short {
                    access: self.access,
                    attempt,
                }));
            }
        }
        self.held = Some(Held {
            packet: self.packet[..admission.len].into(),
            deadline: admission.at.saturating_add(self.store.plan.idle_timeout_ms),
            admission,
            retry_at: 0,
            forwarded,
        });
    }
    pub(super) fn settle_held_partition(&mut self, q: usize) -> io::Result<()> {
        if self
            .held
            .as_ref()
            .is_some_and(|h| h.admission.partition == q)
        {
            #[cfg(windows)]
            if self.held.as_ref().unwrap().forwarded {
                self.router.finish_deferred()?;
            }
            self.held = None;
            self.dropped += 1;
        }
        Ok(())
    }

    fn lease_demand(&self) -> io::Result<Vec<usize>> {
        #[cfg(windows)]
        return self.router.lease_demand();
        #[cfg(target_os = "linux")]
        Ok(vec![0; self.store.plan.owner_partitions])
    }
    fn validate_stock(&self, kind: Kind, attempt: u64) -> io::Result<()> {
        if !self.lease.batch.as_ref().is_some_and(|b| {
            b.kind == kind
                && b.attempt == attempt
                && b.access == self.access
                && b.valid(&self.store)
        }) {
            return Err(invalid("missing UDP standby leases"));
        }
        Ok(())
    }
    pub(super) fn activate_partition(&mut self, q: usize, attempt: u64) -> io::Result<()> {
        if self.store.plan.candidate_floor() > 0 {
            self.validate_stock(Kind::Partition(q), attempt)?;
            self.lease.active = true;
        }
        Ok(())
    }
    pub(super) fn create_with_lease(
        &mut self,
        admission: &Admission,
        now: u64,
    ) -> Option<(u64, usize, UdpSocket)> {
        let q = admission.partition;
        if self.lease.active {
            let batch = self.lease.batch.as_mut()?;
            if batch.kind == Kind::Tail || batch.covers(q) {
                let row = batch.redeem(&self.store, q, admission.backend, self.access, now);
                if row.is_some() || batch.kind == Kind::Tail {
                    return row;
                }
            }
        }
        self.store.create(admission.backend, self.access, now)
    }
}
