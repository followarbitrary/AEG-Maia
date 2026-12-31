//! Individual grants are epochs in the existing slot and endpoint tables.
//! No pointer, PID, transport handle or executable state crosses the link.
//! Epochs are never reused. An old manifest can only retract unused marks.
use super::*;

#[derive(Serialize, Deserialize, Debug, Clone, Copy, Eq, PartialEq)]
pub(in crate::process::udp) enum Kind {
    Tail,
    Candidate,
    Partition(usize),
}

/// Tail rows have one session slot and a dedicated port on *every* IP.
/// A standby only needs endpoints. It may resume an already full table.
#[derive(Serialize, Deserialize, Debug, Clone, Default, Eq, PartialEq)]
struct Row {
    #[serde(rename = "s")]
    slots: Vec<usize>,
    #[serde(rename = "p")]
    ports: Vec<usize>,
}

#[derive(Serialize, Deserialize, Debug, Clone, Eq, PartialEq)]
pub(in crate::process::udp) struct Manifest {
    pub kind: Kind,
    pub epoch: u64,
    pub access: u64,
    pub attempt: u64,
    rows: BTreeMap<usize, Row>,
}

#[derive(Serialize, Deserialize, Debug, Eq, PartialEq)]
pub(in crate::process::udp) enum LeaseMsg {
    Guard {
        access: u64,
        attempt: u64,
    },
    Guarded {
        access: u64,
        attempt: u64,
    },
    Short {
        access: u64,
        attempt: u64,
    },
    Cancel {
        access: u64,
        attempt: u64,
    },
    Survey {
        destinations: bool,
        addr: SocketAddr,
        access: u64,
        attempt: u64,
    },
    Demand {
        destinations: bool,
        addr: SocketAddr,
        access: u64,
        attempt: u64,
        counts: Vec<usize>,
    },
    Offer {
        addr: SocketAddr,
        batch: Manifest,
    },
    Receipt {
        addr: SocketAddr,
        access: u64,
        attempt: u64,
        epoch: u64,
        count: usize,
        valid: bool,
    },
}

impl Manifest {
    pub fn count(&self) -> usize {
        self.rows.values().map(|row| row.ports.len()).sum()
    }
    pub fn remaining(&self, q: usize) -> usize {
        self.rows.get(&q).map_or(0, |row| row.slots.len())
    }
    pub fn covers(&self, q: usize) -> bool {
        self.rows.get(&q).is_some_and(|row| !row.ports.is_empty())
    }
    pub fn partitions(&self) -> impl Iterator<Item = usize> + '_ {
        self.rows.keys().copied()
    }
    pub fn valid(&self, store: &Store) -> bool {
        let words = store.words();
        let ips = store.plan.source_ips.len();
        if !(1..FREE).contains(&self.epoch)
            || self.rows.is_empty()
            || self.count() > store.plan.max_unused_leases_per_worker
        {
            return false;
        }
        let mut occupied = std::collections::HashSet::with_capacity(self.count());
        let mut slots = std::collections::HashSet::new();
        self.rows.iter().all(|(&q, row)| {
            let n = row.ports.len() / ips;
            q < store.plan.owner_partitions
                && n > 0
                && n * ips == row.ports.len()
                && match self.kind {
                    Kind::Tail => {
                        row.slots.len() == n && n >= store.plan.lease_tail_burst_per_partition
                    }
                    Kind::Candidate => row.slots.is_empty() && n == store.plan.candidate_floor(),
                    Kind::Partition(one) => {
                        q == one && row.slots.is_empty() && n == store.plan.candidate_floor()
                    }
                }
                && row.slots.iter().all(|&i| {
                    i < store.plan.max_sessions
                        && slots.insert(i)
                        && store.slot(i)[0].load(Acquire) == CLAIM | FREE | self.epoch
                })
                && row.ports.iter().enumerate().all(|(i, &p)| {
                    p < store.plan.endpoints()
                        && p / store.plan.ports() == i % ips
                        && occupied.insert(p)
                        && words[16 + p].load(Acquire) == FREE | self.epoch
                })
        })
    }

    // Master only. A racing conversion to CLAIM|access (slot), or
    // CLAIM|slot (endpoint) wins atomically. Never touch the new owner.
    pub fn retract(&self, store: &Store) {
        for row in self.rows.values() {
            for &ep in &row.ports {
                if store.words()[16 + ep]
                    .compare_exchange(FREE | self.epoch, CLAIM | FREE, AcqRel, Acquire)
                    .is_ok()
                {
                    store.unlease(ep, 0);
                }
            }
            for &index in &row.slots {
                if store.slot(index)[0]
                    .compare_exchange(CLAIM | FREE | self.epoch, CLAIM, AcqRel, Acquire)
                    .is_ok()
                {
                    store.free_slot(index);
                }
            }
        }
    }

    /// Redeem at most one row. Bind failure consumes that row and leaves
    /// the chosen endpoint in conflict backoff. Tail callers must abort,
    /// never bypass their hard limit with a regular pool allocation.
    pub fn redeem(
        &mut self,
        store: &Store,
        q: usize,
        backend: SocketAddr,
        access: u64,
        now: u64,
    ) -> Option<(u64, usize, UdpSocket)> {
        if self.access != access || !store.allowed_backend(backend, access) {
            return None;
        }
        let row = self.rows.get_mut(&q)?;
        let ips = store.plan.source_ips.len();
        let start = row.ports.len().checked_sub(ips)?;
        let family = &store.families[usize::from(backend.is_ipv6())];
        if family.is_empty() {
            return None;
        }
        let id = store.issue_id()?;
        let slot = if self.kind == Kind::Tail {
            let i = row.slots.pop()?;
            store.slot(i)[0]
                .compare_exchange(CLAIM | FREE | self.epoch, CLAIM | access, AcqRel, Acquire)
                .ok()?;
            i
        } else {
            store.claim_slot(id, access)?
        };
        store.begin_slot(slot, id, now);
        let offset = (id as usize) % family.len();
        let ep = row.ports[start + family[offset]];
        row.ports.truncate(start);
        let words = store.words();
        store.slot(slot)[1].store((ep + 1) as u64, Release);
        if words[16 + ep]
            .compare_exchange(FREE | self.epoch, CLAIM | slot as u64, AcqRel, Acquire)
            .is_err()
        {
            store.free_slot(slot);
            return None;
        }
        let source = store.endpoint(ep);
        let bound = bind_upstream(source).and_then(|socket| {
            socket.set_nonblocking(true)?;
            socket.connect(backend)?;
            if socket.local_addr()? != source {
                return Err(invalid("UDP lease changed address"));
            }
            Ok(socket)
        });
        if let Ok(socket) = bound {
            return Some((id, slot, socket));
        }
        store.unlease(ep, now.saturating_add(1000));
        store.free_slot(slot);
        None
    }
}

impl Store {
    pub fn reserve(
        &self,
        kind: Kind,
        access: u64,
        attempt: u64,
        demand: &[(usize, usize)],
    ) -> io::Result<Manifest> {
        let epoch =
            crate::net::udp::fetch_increment_below(&self.words()[7], FREE - 1, AcqRel, Acquire)
                .ok_or_else(|| invalid("UDP lease epoch exhausted"))?
                + 1;
        let mut batch = Manifest {
            kind,
            epoch,
            access,
            attempt,
            rows: BTreeMap::new(),
        };
        let now = now_ms();
        let mut offsets = vec![0; self.plan.source_ips.len()];
        let mut cursor = epoch;
        let result = (|| {
            let mut remaining = self.plan.max_unused_leases_per_worker / self.plan.source_ips.len();
            for &(q, n) in demand {
                if n == 0 {
                    continue;
                }
                if q >= self.plan.owner_partitions || n > remaining || batch.rows.contains_key(&q) {
                    return Err(invalid("UDP handoff exceeds per-worker lease quota"));
                }
                remaining -= n;
                let row = batch.rows.entry(q).or_default();
                for _ in 0..n {
                    if kind == Kind::Tail {
                        let i = self.claim_slot(cursor, FREE | epoch).ok_or_else(|| {
                            io::Error::new(
                                io::ErrorKind::WouldBlock,
                                "insufficient UDP tail session slots",
                            )
                        })?;
                        row.slots.push(i);
                        cursor += 1;
                    }
                    for (ip, cursor) in offsets.iter_mut().enumerate() {
                        let ep = self.reserve_ip(ip, cursor, epoch, now).ok_or_else(|| {
                            io::Error::new(io::ErrorKind::WouldBlock, format!(
                                "insufficient UDP handoff endpoints for source {} partition {q}",
                                self.plan.source_ips[ip]
                            ))
                        })?;
                        row.ports.push(ep);
                    }
                }
            }
            Ok(())
        })();
        if let Err(e) = result {
            batch.retract(self);
            return Err(e);
        }
        Ok(batch)
    }
    fn reserve_ip(&self, ip: usize, cursor: &mut usize, epoch: u64, now: u64) -> Option<usize> {
        let words = self.words();
        let start = ip * self.plan.ports();
        let mut budget = GROUP_BUDGET;
        for i in candidates(
            &words[self.leased..],
            start + *cursor,
            start + self.plan.ports(),
            &mut budget,
        ) {
            let w = &words[16 + i];
            let old = w.load(Acquire);
            if old <= now
                && w.compare_exchange(old, FREE | epoch, AcqRel, Acquire)
                    .is_ok()
            {
                words[self.leased + i / 64].fetch_or(bit(i), AcqRel);
                *cursor = i + 1 - start;
                return Some(i);
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::with_capacity;
    use super::*;

    #[test]
    fn short_one_pool_cannot_borrow_or_leak_partial_claims() {
        let (store, _) = with_capacity(65);
        // The second pool has only 64 eligible ports. First pool spare
        // capacity cannot satisfy the 65th promise of another family.
        let base = store.plan.ports();
        for ep in base + 64..store.plan.endpoints() {
            store.words()[16 + ep].store(FREE - 1, Release);
        }
        assert!(store.reserve(Kind::Tail, 1, 1, &[(1, 65)]).is_err());
        let full = store.reserve(Kind::Tail, 1, 1, &[(1, 64)]).unwrap();
        assert!(full.valid(&store));
        assert_eq!(full.count(), 128);
        assert_eq!(full.remaining(1), 64);
        assert!(store.reserve(Kind::Candidate, 2, 1, &[(1, 1)]).is_err());
        full.retract(&store);
        // A stale cancellation cannot revoke a recycled batch.
        let next = store.reserve(Kind::Tail, 1, 2, &[(1, 64)]).unwrap();
        full.retract(&store);
        assert!(next.valid(&store));
        next.retract(&store);
        for ep in base + 64..store.plan.endpoints() {
            assert_eq!(store.words()[16 + ep].load(Acquire), FREE - 1);
        }
    }

    #[test]
    fn hard_tail_slot_limit_blocks_ordinary_use_and_protects_admission() {
        let (store, mut meta) = with_capacity(2);
        let mut tail = store.reserve(Kind::Tail, 7, 3, &[(0, 2)]).unwrap();
        assert!(store.create(meta.backend, 8, now_ms()).is_none());
        assert!(tail.redeem(&store, 1, meta.backend, 7, now_ms()).is_none());
        assert!(tail.redeem(&store, 0, meta.backend, 8, now_ms()).is_none());
        assert_eq!(tail.remaining(0), 2);
        let ledger = tail.clone();
        let (id, slot, socket) = tail.redeem(&store, 0, meta.backend, 7, now_ms()).unwrap();
        meta.key.1 = id;
        meta.slot = slot;
        meta.source = socket.local_addr().unwrap();
        ledger.retract(&store);
        assert!(store.pending(meta, 7));
        store.admit(meta, 7).unwrap();
        store.recover(7);
        assert!(store.admitted(meta));
        // No redemption may allocate another port after cancellation.
        assert!(tail.redeem(&store, 0, meta.backend, 7, now_ms()).is_none());
        assert!(store.create(meta.backend, 8, now_ms()).is_some());
    }

    #[test]
    fn external_bind_conflict_remains_quarantined_after_abort() {
        let (store, meta) = with_capacity(2);
        let mut tail = store.reserve(Kind::Tail, 1, 1, &[(0, 1)]).unwrap();
        let blocked = tail.rows[&0].ports[0];
        let _other = UdpSocket::bind(store.endpoint(blocked)).unwrap();
        let ledger = tail.clone();
        let now = now_ms();
        assert!(tail.redeem(&store, 0, meta.backend, 1, now).is_none());
        ledger.retract(&store);
        assert_eq!(store.words()[16 + blocked].load(Acquire), now + 1000);
        assert!(
            store
                .reserve(Kind::Tail, 1, 2, &[(0, 2)])
                .unwrap()
                .valid(&store)
        );
    }

    #[test]
    fn maximum_batch_fits_custody_frame_and_preserves_identity() {
        // Worst valid geometry uses one row per partition. Endpoint and
        // slot indices cannot exceed 4096 * 65535.
        let batch = Manifest {
            access: FREE - 1,
            epoch: FREE - 1,
            attempt: u64::MAX,
            kind: Kind::Tail,
            rows: (0..4096)
                .map(|q| {
                    (
                        q,
                        Row {
                            slots: vec![268431359],
                            ports: vec![268431359],
                        },
                    )
                })
                .collect(),
        };
        let msg = Msg::Lease(LeaseMsg::Offer {
            addr: "[::1]:65535".parse().unwrap(),
            batch,
        });
        let bytes = codec::encode(&msg);
        assert!(bytes.len() + 1024 < crate::ipc::MAX_FRAME_SIZE);
        assert_eq!(codec::decode(&bytes).unwrap(), msg);
    }
}
