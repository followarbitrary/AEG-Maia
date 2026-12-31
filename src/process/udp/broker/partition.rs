//! Single-reader, single-listener repair. No second reference is offered
//! before Stopped. Other queues keep their original access and ordering.
use super::*;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Stage {
    Reserving,
    Stopping,
    Copy,
    Sealing,
    Granting,
}
pub(super) struct Repair {
    part: Partition,
    stage: Stage,
    deadline: Instant,
    cursor: u64,
    high: u64,
    remaining: usize,
    sent: usize,
}

impl Broker {
    pub(super) fn partition(
        &mut self,
        slot: usize,
        mut p: Partition,
        step: RepairStep,
    ) -> io::Result<()> {
        if step == RepairStep::Request
            && (!self.settled() || !self.candidates.is_empty() || self.barrier.is_some())
        {
            return Ok(());
        }
        let m = self.members.get_mut(&slot).unwrap();
        if m.access != p.access {
            return Err(invalid("wrong partition access"));
        }
        if step == RepairStep::Request {
            if !m.live()
                || p.attempt != 0
                || !m.grants.iter().any(|g| {
                    g.addr == p.addr
                        && p.q < self.stores[&p.addr].plan.owner_partitions
                        && p.q % g.stride == g.first
                })
            {
                return Ok(());
            }
            self.partition_clock = self
                .partition_clock
                .max(m.access)
                .checked_add(1)
                .filter(|n| *n < 1 << 62)
                .ok_or_else(|| invalid("partition version overflow"))?;
            p.attempt = self.partition_clock;
            m.part = Some(Repair {
                part: p,
                stage: Stage::Reserving,
                deadline: Instant::now() + Duration::from_secs(10),
                cursor: 0,
                high: 0,
                remaining: 0,
                sent: 0,
            });
            return Ok(());
        }
        let tx = m
            .part
            .as_mut()
            .filter(|tx| tx.part == p)
            .ok_or_else(|| invalid("stale partition transition"))?;
        match (tx.stage, step) {
            (Stage::Stopping, RepairStep::Cancelled) => {
                m.release_leases(&self.stores);
                m.part = None;
            }
            (Stage::Stopping, RepairStep::Stopped(n)) => {
                tx.stage = Stage::Copy;
                tx.high = self.stores[&p.addr].last_issued();
                tx.remaining = n;
            }
            (Stage::Sealing, RepairStep::Prepared) => {
                m.lease.verify(&self.stores)?;
                m.link.control(Msg::Partition(p, RepairStep::Grant));
                tx.stage = Stage::Granting;
            }
            (Stage::Granting, RepairStep::Covered) => {
                m.release_leases(&self.stores);
                m.part = None;
                self.partition_repairs += 1;
            }
            _ => return Err(invalid("out of order partition transition")),
        }
        Ok(())
    }
}

impl Member {
    pub(super) fn progress_partition(
        &mut self,
        records: &BTreeMap<Key, BrokerRecord>,
        stores: &BTreeMap<SocketAddr, Store>,
    ) -> io::Result<()> {
        let tx = self.part.as_ref().unwrap();
        let p = tx.part;
        if tx.stage == Stage::Reserving {
            match self.reserve_partition(stores, p.addr, p.q, p.attempt) {
                Ok(true) => {
                    self.part.as_mut().unwrap().stage = Stage::Stopping;
                    self.link.control(Msg::Partition(p, RepairStep::Stop));
                }
                Ok(false) if Instant::now() < self.part.as_ref().unwrap().deadline => {}
                Err(e)
                    if !matches!(
                        e.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                    ) =>
                {
                    return Err(e);
                }
                _ => {
                    // Nothing was stopped, so the reader remains usable.
                    self.cancel_leases(stores);
                    self.part = None;
                }
            }
            return Ok(());
        }
        if Instant::now() >= tx.deadline {
            return Err(io::ErrorKind::TimedOut.into());
        }
        if tx.stage != Stage::Copy || self.link.out.len() >= BATCH {
            return Ok(());
        }
        let tx = self.part.as_mut().unwrap();
        let mut rows = records.range((
            Excluded((p.addr, tx.cursor)),
            std::ops::Bound::Included((p.addr, tx.high)),
        ));
        for _ in 0..4 * BATCH {
            let Some((&key, r)) = rows.next() else {
                if tx.remaining != 0 {
                    return Err(invalid("incomplete UDP partition registry"));
                }
                tx.stage = Stage::Sealing;
                self.link
                    .control(Msg::Partition(p, RepairStep::Seal(tx.sent)));
                break;
            };
            tx.cursor = key.1;
            if r.partition() == p.q {
                tx.remaining = tx
                    .remaining
                    .checked_sub(1)
                    .ok_or_else(|| invalid("extra UDP partition record"))?;
                self.link.queue(Msg::Install(r.meta(key)), Some(&r.socket));
                tx.sent += 1;
                if self.link.out.len() >= BATCH {
                    break;
                }
            }
        }
        Ok(())
    }
}
