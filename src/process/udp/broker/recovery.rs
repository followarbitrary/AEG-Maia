//! Replacement channels are conveyed on the authenticated lifecycle link.
//! A watermark is scoped to one worker access, never a slot or PID alone.
use super::*;

impl Broker {
    pub fn registry_lost(&mut self, slot: usize, access: u64, epoch: u64) {
        if let Some(m) = self.members.get_mut(&slot) {
            if m.access == access && (!m.failed || m.link.broken) && m.link.book.epoch == epoch {
                m.registry_requested = true;
                m.link.broken = true;
            }
        }
    }

    pub fn registry_requested(&self, slot: usize) -> bool {
        self.members[&slot].registry_requested
    }
    pub fn defer_registry(&mut self, slot: usize) -> bool {
        let m = self.members.get_mut(&slot).unwrap();
        let end = m
            .registry_until
            .get_or_insert_with(|| Instant::now() + Duration::from_millis(500));
        Instant::now() < *end
    }
    pub fn renewal(&self, slot: usize) -> Option<(u64, u64, u64)> {
        let m = self.members.get(&slot)?;
        if !m.failed
            || !m.link.broken
            || Some(m.generation) != self.active
            || m.revoke_deadline.is_some()
            || m.part.is_some()
            || !matches!(
                m.phase,
                Phase::Serving | Phase::Live | Phase::Resuming(_) | Phase::Syncing
            )
        {
            return None;
        }
        Some((
            m.access,
            m.link.book.epoch.checked_add(1)?,
            m.link.book.processed,
        ))
    }

    pub fn rebind(
        &mut self,
        slot: usize,
        channel: UdpChannel,
        epoch: u64,
        through: u64,
        timeout: u64,
    ) -> io::Result<()> {
        let m = self
            .members
            .get_mut(&slot)
            .ok_or_else(|| invalid("missing UDP reader"))?;
        m.link.replace_channel(channel, epoch, through)?;
        m.registry_requested = false;
        m.registry_until = None;
        m.deferred_write = false;
        m.failed = false;
        m.frozen = None;
        m.paused = None;
        m.role = None;
        m.phase = Phase::Syncing;
        m.restore_deadline = Some(Instant::now() + Duration::from_millis(timeout));
        self.interrupted |= !self.candidates.is_empty() || self.export.is_some();
        Ok(())
    }
}
