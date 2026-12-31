//! Partition retirement for an otherwise healthy receiver. One owner writes
//! the gate and the corresponding inbound cursors. Each producer relinquishes
//! its own private staging entries and loans before acknowledging detachment.
//! Closing alone never authorizes a reset, even for a temporarily empty ring.
use super::*;
use layout::INSTALLING;

impl Forward {
    pub(in crate::net::udp) fn target(&self, q: usize) -> io::Result<u64> {
        let words = self.bank.words()?;
        self.validate(words)?;
        if q >= self.layout.plan.partitions {
            return Err(invalid("invalid UDP partition"));
        }
        Ok(self.layout.target(words, self.roster, q))
    }
    pub(in crate::net::udp) fn retirement_due(&self, seen: u64) -> io::Result<bool> {
        let words = self.bank.words()?;
        self.validate(words)?;
        Ok(Layout::changes(words) != seen)
    }

    pub(in crate::net::udp) fn retire_directions(
        &mut self,
        seen: &mut u64,
        mut discard: impl FnMut(usize),
    ) -> io::Result<()> {
        let words = self.bank.words()?;
        self.validate(words)?;
        let changes = Layout::changes(words);
        if *seen == changes {
            return Ok(());
        }
        for q in 0..self.layout.plan.partitions {
            let owner = self.roster.owner(q);
            if owner == self.reader {
                continue;
            }
            let epoch = self.layout.epoch(words, q);
            let gate = epoch.load(SeqCst);
            if gate & INSTALLING == 0 {
                continue;
            }
            let ring = self.layout.ring(words, self.roster, self.reader, q);
            let old = gate & !INSTALLING;
            if ring[DETACHED].load(Acquire) == old {
                continue;
            }
            let member;
            {
                let _visit = Visit::begin(&ring[WRITING]);
                member = Layout::access(words, owner);
                if member == 0 || epoch.load(SeqCst) != gate {
                    continue;
                }
                discard(q);
                self.outputs[q].reclaim(&mut self.pool, 0, ring)?;
                // No further publication for this epoch. Publish the exact
                // epoch, not just a bit, before leaving the producer visit.
                ring[DETACHED].store(old, Release);
            }
            self.notify(owner, member)?;
        }
        *seen = changes;
        Ok(())
    }

    /// Invoked by the owner at a callback boundary, never by a producer.
    /// A blocked peer can make this return WouldBlock; the rest of the
    /// listener remains live. All counters refer to this gate's old epoch.
    pub(in crate::net::udp) fn pause_partition(&self, q: usize) -> io::Result<u64> {
        let words = self.bank.words()?;
        self.validate(words)?;
        if q >= self.layout.plan.partitions || self.roster.owner(q) != self.reader {
            return Err(invalid("UDP partition repair by non-owner"));
        }
        let gate = self.layout.epoch(words, q);
        let current = gate.load(SeqCst);
        let old = if current == 0 {
            self.access
        } else {
            current & !INSTALLING
        };
        if current & INSTALLING == 0 {
            gate.store(old | INSTALLING, SeqCst);
            Layout::changed(words);
            for source in 0..self.roster.workers {
                if source != self.reader {
                    let member = Layout::access(words, source);
                    if member != 0 {
                        self.notify(source, member)?;
                    }
                }
            }
        }
        // First verify *all* proofs. An incomplete attempt must not lose
        // the count of an already quiescent source or reset its ACK.
        for source in 0..self.roster.workers {
            if source == self.reader {
                continue;
            }
            let ring = self.layout.ring(words, self.roster, source, q);
            if ring[RETURNED].load(Acquire) != ring[SETTLED].load(Acquire)
                || (Layout::access(words, source) != 0
                    && (ring[DETACHED].load(Acquire) != old || ring[WRITING].load(SeqCst) != 0))
            {
                return Err(io::ErrorKind::WouldBlock.into());
            }
        }
        let mut losses = 0u64;
        for source in 0..self.roster.workers {
            if source == self.reader {
                continue;
            }
            let ring = self.layout.ring(words, self.roster, source, q);
            let _visit = Visit::begin(&ring[READING]);
            // A revoked source is retired by the supervisor. Do not touch
            // its cursors or its replacement's borrowed pool.
            if Layout::access(words, source) == 0 || ring[DETACHED].load(Acquire) != old {
                continue;
            }
            losses = losses.saturating_add(
                ring[PUBLISHED]
                    .load(Acquire)
                    .saturating_sub(ring[RETURNED].load(Acquire)),
            );
            Layout::reset_ring(ring);
        }
        Ok(losses)
    }

    pub(in crate::net::udp) fn resume_partition(&self, q: usize, access: u64) -> io::Result<()> {
        let words = self.bank.words()?;
        self.validate(words)?;
        if q >= self.layout.plan.partitions
            || self.roster.owner(q) != self.reader
            || access >= INSTALLING
        {
            return Err(invalid("invalid UDP partition grant"));
        }
        let gate = self.layout.epoch(words, q);
        let old = gate.load(SeqCst);
        if old & INSTALLING == 0 || access <= old & !INSTALLING {
            return Err(invalid("stale UDP partition grant"));
        }
        gate.compare_exchange(old, access, SeqCst, SeqCst)
            .map_err(|_| invalid("UDP partition changed during resume"))?;
        Layout::changed(words);
        Ok(())
    }
}
