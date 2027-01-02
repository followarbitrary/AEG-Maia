//! The ordered custody link carries only bounded manifests. The backing
//! marks already exclude ordinary allocators when the offer is enqueued.
use super::super::store::{Kind, LeaseMsg, Manifest};
use super::*;

type Stores = BTreeMap<SocketAddr, Store>;

#[derive(Default)]
pub(super) struct Ledger {
    request: Option<(u64, Kind)>,
    surveys: BTreeMap<SocketAddr, (Vec<usize>, bool)>,
    destinations: bool,
    guarded: bool,
    batches: BTreeMap<SocketAddr, (Manifest, bool)>,
    offered: bool,
    failed: bool,
    deadline: Option<Instant>,
}

impl Ledger {
    fn begin(&mut self, attempt: u64, kind: Kind) -> io::Result<bool> {
        match self.request {
            Some(r) if r != (attempt, kind) => Err(invalid("UDP lease request still outstanding")),
            Some(_) => Ok(false),
            None => {
                self.request = Some((attempt, kind));
                self.deadline = Some(Instant::now() + Duration::from_secs(2));
                Ok(true)
            }
        }
    }
    fn ready(&self) -> io::Result<bool> {
        if self.failed {
            return Err(invalid("UDP lease acknowledgement mismatch"));
        }
        if self.offered && self.batches.values().all(|(_, ok)| *ok) {
            return Ok(true);
        }
        if self.deadline.is_some_and(|t| t <= Instant::now()) {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "UDP lease acknowledgement timeout",
            ));
        }
        Ok(false)
    }
    pub(super) fn verify(&self, stores: &Stores) -> io::Result<()> {
        if !self.ready()?
            || self
                .batches
                .iter()
                .any(|(addr, (batch, _))| !batch.valid(&stores[addr]))
        {
            return Err(invalid("UDP standby lease lost"));
        }
        Ok(())
    }
}

impl Member {
    // Only unused promises carrying this exact epoch are retracted.
    // Redeemed claims are resolved separately on the registration link.
    pub(super) fn release_leases(&mut self, stores: &Stores) {
        for (addr, (batch, _)) in std::mem::take(&mut self.lease).batches {
            batch.retract(&stores[&addr])
        }
    }
    pub(super) fn cancel_leases(&mut self, stores: &Stores) {
        if let Some((attempt, _)) = self.lease.request {
            if !self.failed {
                self.link.control(Msg::Lease(LeaseMsg::Cancel {
                    access: self.access,
                    attempt,
                }));
            }
            self.release_leases(stores);
        }
    }
    pub(super) fn awaiting_preflight(&self, g: u64) -> bool {
        self.lease.request == Some((g, Kind::Tail)) && !self.lease.ready().unwrap_or(false)
    }
    pub(super) fn abort_handoff_leases(&mut self, stores: &Stores, g: u64) {
        if self.lease.request == Some((g, Kind::Tail)) {
            self.cancel_leases(stores)
        } else if self.lease.request == Some((g, Kind::Candidate)) {
            self.release_leases(stores)
        }
    }
    pub(super) fn lease_reply(&mut self, msg: LeaseMsg, stores: &Stores) -> io::Result<()> {
        let ledger = &mut self.lease;
        match msg {
            LeaseMsg::Guarded { access, attempt } => {
                if access == self.access && ledger.request == Some((attempt, Kind::Tail)) {
                    ledger.guarded = true
                }
            }
            LeaseMsg::Short { access, attempt } => {
                if access == self.access && ledger.request == Some((attempt, Kind::Tail)) {
                    ledger.failed = true
                }
            }
            LeaseMsg::Demand {
                addr,
                access,
                attempt,
                counts,
                destinations,
            } => {
                if access == self.access
                    && ledger.request == Some((attempt, Kind::Tail))
                    && destinations == ledger.destinations
                {
                    if let Some((probe, received)) = ledger.surveys.get_mut(&addr) {
                        if counts.len() != stores[&addr].plan.owner_partitions {
                            ledger.failed = true;
                        } else if !*received {
                            for (q, n) in counts.into_iter().enumerate() {
                                if (q % self.layout.workers == self.layout.reader) == destinations {
                                    probe[q] = n
                                }
                            }
                            *received = true;
                        }
                    }
                }
            }
            LeaseMsg::Receipt {
                addr,
                access,
                attempt,
                epoch,
                count,
                valid,
            } => {
                if let Some((batch, ok)) = ledger.batches.get_mut(&addr) {
                    // A response to a cancelled offer can arrive after a
                    // new attempt starts on the same ordered channel.
                    if (batch.access, batch.attempt, batch.epoch) == (access, attempt, epoch) {
                        *ok = valid && batch.count() == count;
                        ledger.failed |= !*ok;
                    }
                }
            }
            _ => return Err(invalid("unexpected UDP lease command")),
        }
        Ok(())
    }
    // Never replace an outstanding ledger on retry. Offer each address
    // once, and account against the smallest quota on the worker.
    fn provision(
        &mut self,
        stores: &Stores,
        kind: Kind,
        attempt: u64,
        demand: &BTreeMap<SocketAddr, Vec<usize>>,
        scope: Option<SocketAddr>,
    ) -> io::Result<bool> {
        self.lease.begin(attempt, kind)?;
        if self.lease.offered {
            return self.lease.ready();
        }
        let mut spare = self
            .grants
            .iter()
            .map(|r| stores[&r.addr].plan.max_unused_leases_per_worker)
            .min()
            .unwrap_or(0);
        for run in &self.grants {
            if scope.is_some_and(|addr| run.addr != addr) {
                continue;
            }
            let store = &stores[&run.addr];
            let plan = &store.plan;
            let mut rows = Vec::new();
            for i in 0..run.count {
                let q = run.first + i * run.stride;
                let n = match kind {
                    Kind::Tail => demand
                        .get(&run.addr)
                        .map_or(0, |v| v[q])
                        .saturating_add(plan.lease_tail_burst_per_partition),
                    Kind::Partition(one) if q != one => 0,
                    _ => plan.candidate_floor(),
                };
                if n > 0 {
                    spare = spare
                        .checked_sub(n.saturating_mul(plan.source_ips.len()))
                        .ok_or_else(|| {
                            io::Error::new(
                                io::ErrorKind::WouldBlock,
                                "UDP total lease quota exceeded",
                            )
                        })?;
                    rows.push((q, n));
                }
            }
            if !rows.is_empty() {
                let batch = store.reserve(kind, self.access, attempt, &rows)?;
                self.link.control(Msg::Lease(LeaseMsg::Offer {
                    addr: run.addr,
                    batch: batch.clone(),
                }));
                self.lease.batches.insert(run.addr, (batch, false));
            }
        }
        self.lease.offered = true;
        self.lease.ready()
    }
    pub(super) fn standby(&mut self, stores: &Stores) -> io::Result<bool> {
        self.provision(
            stores,
            Kind::Candidate,
            self.generation,
            &BTreeMap::new(),
            None,
        )
    }
    pub(super) fn reserve_partition(
        &mut self,
        stores: &Stores,
        addr: SocketAddr,
        q: usize,
        attempt: u64,
    ) -> io::Result<bool> {
        if !self.grants.iter().any(|r| {
            r.addr == addr && q % r.stride == r.first && q < stores[&addr].plan.owner_partitions
        }) {
            return Err(invalid("bad UDP lease partition"));
        }
        if !self.provision(
            stores,
            Kind::Partition(q),
            attempt,
            &BTreeMap::new(),
            Some(addr),
        )? {
            return Ok(false);
        }
        self.lease.verify(stores)?;
        Ok(true)
    }
}
impl Broker {
    pub(super) fn supply(&mut self, g: u64) -> io::Result<bool> {
        let mut ready = true;
        let mut demand = BTreeMap::<SocketAddr, Vec<usize>>::new();
        // Every Windows source reports its private unposted elements.
        // Every destination reports just its published, unreturned tail.
        // A transfer racing these samples may be counted twice, never zero:
        // each source report must precede the corresponding destination
        // sample (see the second round below).
        if cfg!(windows) {
            for m in self
                .members
                .values_mut()
                .filter(|m| Some(m.generation) == self.active)
            {
                if m.lease.begin(g, Kind::Tail)? {
                    for r in &m.grants {
                        m.lease.surveys.insert(
                            r.addr,
                            (vec![0; self.stores[&r.addr].plan.owner_partitions], false),
                        );
                        m.link.control(Msg::Lease(LeaseMsg::Survey {
                            addr: r.addr,
                            access: m.access,
                            attempt: g,
                            destinations: false,
                        }));
                    }
                }
                if m.lease.surveys.values().any(|(_, ok)| !*ok) {
                    m.lease.ready()?;
                    ready = false;
                }
            }
            if !ready {
                return Ok(false);
            }
            for m in self
                .members
                .values_mut()
                .filter(|m| Some(m.generation) == self.active)
            {
                if !m.lease.destinations {
                    m.lease.destinations = true;
                    for (&addr, (_, received)) in &mut m.lease.surveys {
                        *received = false;
                        m.link.control(Msg::Lease(LeaseMsg::Survey {
                            addr,
                            access: m.access,
                            attempt: g,
                            destinations: true,
                        }));
                    }
                    ready = false;
                }
            }
            if !ready {
                return Ok(false);
            }
            for m in self
                .members
                .values()
                .filter(|m| Some(m.generation) == self.active)
            {
                for (&addr, (v, _)) in &m.lease.surveys {
                    let sums = demand.entry(addr).or_insert_with(|| vec![0; v.len()]);
                    for (n, &extra) in sums.iter_mut().zip(v) {
                        *n = n.saturating_add(extra);
                    }
                }
            }
        } else if self
            .stores
            .values()
            .any(|s| s.plan.candidate_floor() != 0 || s.plan.lease_tail_burst_per_partition != 0)
        {
            // Linux never owns a userspace ingress tail between receive
            // turns. Still protect the old reader before a candidate can
            // lock its first endpoint. One constant-size ACK per reader.
            for m in self
                .members
                .values_mut()
                .filter(|m| Some(m.generation) == self.active)
            {
                if m.lease.begin(g, Kind::Tail)? {
                    m.link.control(Msg::Lease(LeaseMsg::Guard {
                        access: m.access,
                        attempt: g,
                    }));
                }
                if !m.lease.guarded {
                    m.lease.ready()?;
                    ready = false;
                }
            }
            if !ready {
                return Ok(false);
            }
        }
        // Supply the old readers first. Any quota shortfall aborts the
        // whole attempt before the first Pause command is enqueued.
        for m in self
            .members
            .values_mut()
            .filter(|m| Some(m.generation) == self.active)
        {
            ready &= m.provision(&self.stores, Kind::Tail, g, &demand, None)?;
        }
        for m in self.members.values_mut().filter(|m| m.generation == g) {
            ready &= m.standby(&self.stores)?;
        }
        Ok(ready)
    }
}

impl Member {
    pub(super) fn import_lease(
        &mut self,
        stores: &Stores,
        addr: SocketAddr,
        mut batch: Manifest,
    ) -> io::Result<()> {
        let run = self
            .grants
            .iter()
            .find(|r| r.addr == addr)
            .ok_or_else(|| invalid("unexpected UDP upgrade lease"))?;
        if batch.kind != Kind::Candidate
            || !batch.valid(&stores[&addr])
            || !batch
                .partitions()
                .eq((0..run.count).map(|i| run.first + i * run.stride))
            || self.lease.batches.contains_key(&addr)
        {
            return Err(invalid("invalid UDP upgrade lease"));
        }
        batch.access = self.access;
        batch.attempt = self.generation;
        self.link.control(Msg::Lease(LeaseMsg::Offer {
            addr,
            batch: batch.clone(),
        }));
        self.lease.batches.insert(addr, (batch, false));
        Ok(())
    }

    pub(super) fn seal_leases(&mut self, stores: &Stores) -> io::Result<()> {
        if self.grants.iter().any(|run| {
            run.count > 0
                && stores[&run.addr].plan.candidate_floor() != 0
                && !self.lease.batches.contains_key(&run.addr)
        }) {
            return Err(invalid("incomplete UDP upgrade leases"));
        }
        self.lease.begin(self.generation, Kind::Candidate)?;
        self.lease.offered = true;
        Ok(())
    }
}
