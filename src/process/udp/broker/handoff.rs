//! Binary handoff keeps a single writer for the registry, including endpoint
//! promises. The predecessor streams an ordered prefix while readers are live,
//! then fences them with the same Pause/Freeze barrier used on reload.
use super::super::store::{Kind, Manifest};
use super::*;
use std::collections::BTreeSet;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(in crate::process) struct Standby(Manifest);

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(in crate::process) enum Change {
    Install(Meta),
    Remove(Key),
    Standby {
        reader: usize,
        addr: SocketAddr,
        batch: Standby,
    },
    Seal(usize),
}

type Item = (Change, Option<Arc<UdpSocket>>);

pub(super) struct Export {
    attempt: u64,
    cursor: Option<Key>,
    current: Option<Item>,
    complete: bool,
    // A reader indexes the snapshot by flow before it receives any deltas.
    // A replacement with a newer ID must follow its predecessor's Remove,
    // even when the replacement sorts into the as-yet uncopied suffix.
    released: BTreeSet<(SocketAddr, SocketAddr, SocketAddr)>,
    changes: VecDeque<Item>,
    leases: Vec<(SocketAddr, Manifest)>,
    sealed: bool,
}

impl Export {
    fn deferred(&self, meta: Meta) -> bool {
        self.released
            .contains(&(meta.key.0, meta.client, meta.local))
    }

    pub(super) fn track(&mut self, meta: Meta, socket: Option<&Arc<UdpSocket>>) -> bool {
        if !self.complete && self.cursor.is_none_or(|key| meta.key > key) && !self.deferred(meta) {
            return true;
        }
        if self.sealed || self.changes.len() >= 8192 {
            return false;
        }
        if !self.complete && socket.is_none() {
            self.released.insert((meta.key.0, meta.client, meta.local));
        }
        self.changes.push_back(match socket {
            Some(fd) => (Change::Install(meta), Some(fd.clone())),
            None => (Change::Remove(meta.key), None),
        });
        true
    }
}

impl Broker {
    pub fn inherit_bank(&mut self, bank: usize) {
        self.bank = bank;
        self.incoming = Incoming::Snapshot;
    }

    pub fn start_export(&mut self, attempt: u64) -> io::Result<()> {
        if !self.settled() || self.degraded() || self.export.is_some() {
            return Err(invalid("managed UDP handoff or recovery in progress"));
        }
        // Only the serving supervisor has proved all previous users of
        // the inactive bank detached. Prepare it before the snapshot ends.
        #[cfg(windows)]
        for (addr, store) in &self.stores {
            store
                .plan
                .forward()
                .reset(&self.forwarding[addr], 1 - self.bank)?;
        }
        self.baseline = self
            .stores
            .iter()
            .map(|(&addr, store)| (addr, store.losses()))
            .collect();
        self.interrupted = false;
        self.export = Some(Export {
            attempt,
            cursor: None,
            current: None,
            complete: false,
            released: BTreeSet::new(),
            changes: VecDeque::new(),
            leases: Vec::new(),
            sealed: false,
        });
        Ok(())
    }

    // Keep the exact record pinned across EAGAIN (including the target-specific
    // Winsock duplicate). A simultaneous Release queues a subsequent Remove.
    pub fn export_next(&mut self) -> io::Result<Option<Item>> {
        if self.interrupted {
            return Err(invalid("managed UDP upgrade interrupted"));
        }
        let export = self.export.as_mut().unwrap();
        if export.current.is_none() && !export.complete {
            let from = export.cursor.map_or(Unbounded, Excluded);
            for (&key, record) in self.records.range((from, Unbounded)) {
                export.cursor = Some(key);
                let meta = record.meta(key);
                if !export.deferred(meta) {
                    export.current = Some((Change::Install(meta), Some(record.socket.clone())));
                    break;
                }
            }
            if export.current.is_none() {
                export.complete = true;
                export.released.clear();
            }
        }
        if export.sealed && export.current.is_none() {
            export.current = export.changes.pop_front();
        }
        Ok(export.current.clone())
    }

    pub fn export_sent(&mut self) {
        self.export.as_mut().unwrap().current = None;
    }

    pub fn freeze_export(&mut self, workers: usize) -> io::Result<bool> {
        let g = self.export.as_ref().unwrap().attempt;
        // Zero local candidates: the successor runs the candidate half.
        if !self.prepare(g, 0)? {
            return Ok(false);
        }
        let export = self.export.as_mut().unwrap();
        if !export.sealed {
            // Allocate on the old master. If the successor exits abruptly,
            // every unspent endpoint can still be retracted by epoch.
            for (&addr, store) in &self.stores {
                let floor = store.plan.candidate_floor();
                if floor == 0 {
                    continue;
                }
                for reader in 0..workers.min(store.plan.owner_partitions) {
                    let rows = (reader..store.plan.owner_partitions)
                        .step_by(workers)
                        .map(|q| (q, floor))
                        .collect::<Vec<_>>();
                    let batch = store.reserve(Kind::Candidate, 0, g, &rows)?;
                    export.leases.push((addr, batch.clone()));
                    export.changes.push_back((
                        Change::Standby {
                            reader,
                            addr,
                            batch: Standby(batch),
                        },
                        None,
                    ));
                }
            }
            export
                .changes
                .push_back((Change::Seal(self.records.len()), None));
            export.sealed = true;
        }
        Ok(true)
    }

    pub fn finish_export(&mut self, committed: bool) {
        let Some(export) = self.export.take() else {
            return;
        };
        if !committed {
            for (addr, batch) in export.leases {
                batch.retract(&self.stores[&addr]);
            }
            self.abort(export.attempt);
            return;
        }
        // A committed receiver alone may reclaim live slots. In particular
        // reaping old readers must never run recovery on the new inventory.
        self.active = None;
        self.barrier = None;
        self.workers = 0;
        self.records.clear();
        for m in self.members.values_mut() {
            m.release_leases(&self.stores);
            m.phase = Phase::Retired;
        }
        for meta in self.closing.drain(..) {
            self.stores[&meta.key.0].release(meta);
        }
    }

    pub fn import_session(&mut self, meta: Meta, socket: UdpSocket, delta: bool) -> io::Result<()> {
        let store = self
            .stores
            .get(&meta.key.0)
            .ok_or_else(|| invalid("unknown UDP listener"))?;
        if !store.matches_transport(meta)
            || meta.partition >= store.plan.owner_partitions
            || meta.local.port() != meta.key.0.port()
            || meta.local.ip().is_unspecified()
            || !meta.key.0.ip().is_unspecified() && meta.local.ip() != meta.key.0.ip()
            || meta.local.is_ipv4() != meta.key.0.is_ipv4()
            || meta.client.is_ipv4() != meta.key.0.is_ipv4()
            || self.records.contains_key(&meta.key)
        {
            return Err(invalid("invalid or duplicate UDP upgrade session"));
        }
        let row = BrokerRecord::checked(meta, Some(socket))?;
        if delta {
            self.delta(meta, Msg::Install(meta), Some(&row.socket));
        }
        self.records.insert(meta.key, row);
        Ok(())
    }

    pub fn loaded(&self) -> bool {
        self.members
            .values()
            .all(|m| m.phase == Phase::Loaded && !m.failed)
    }

    pub fn changes_applied(&self) -> bool {
        self.incoming == Incoming::Sealed
    }

    pub fn apply_change(&mut self, change: Change, socket: Option<UdpSocket>) -> io::Result<()> {
        match change {
            Change::Install(meta) => self.import_session(
                meta,
                socket.ok_or_else(|| invalid("missing UDP transport"))?,
                true,
            )?,
            Change::Remove(key) => {
                let row = self
                    .records
                    .remove(&key)
                    .ok_or_else(|| invalid("unknown UDP upgrade release"))?;
                self.delta(row.meta(key), Msg::Remove(key), None);
            }
            Change::Standby {
                reader,
                addr,
                batch,
            } => {
                let slot = self
                    .candidates
                    .get(reader)
                    .ok_or_else(|| invalid("invalid UDP upgrade reader"))?;
                let m = self
                    .members
                    .get_mut(slot)
                    .ok_or_else(|| invalid("missing UDP upgrade reader"))?;
                m.import_lease(&self.stores, addr, batch.0)?;
            }
            Change::Seal(count) => {
                if count != self.records.len() || self.interrupted {
                    return Err(invalid("incomplete UDP upgrade registry"));
                }
                for m in self.members.values_mut() {
                    m.seal_leases(&self.stores)?;
                }
                self.incoming = Incoming::Sealed;
            }
        }
        Ok(())
    }
}
