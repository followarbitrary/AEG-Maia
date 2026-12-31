//! Renew only the registry pipe. Public queues and connected sockets stay
//! installed, with IO disabled until the broker confirms the entire suffix.
use super::*;

impl Service {
    pub(super) fn finish_refusal(&mut self, meta: Meta) -> io::Result<()> {
        if self.store.pending(meta, self.access) || self.store.admitted(meta) {
            return Err(invalid("UDP refusal without a terminal decision"));
        }
        #[cfg(windows)]
        self.router.deleted(meta.client, meta.local)?;
        self.remove(meta.key.1)?;
        if self.store.rejected(meta, self.access) {
            self.store.abort_create(meta.slot, self.access);
        }
        self.dropped += 1;
        self.store.record_losses(1);
        Ok(())
    }
}

impl Runtime {
    fn stop_registry(
        &mut self,
        #[cfg(target_os = "linux")] poller: &crate::platform::Poller,
    ) -> io::Result<()> {
        if !self.disconnected {
            #[cfg(target_os = "linux")]
            {
                self.interest(poller, false)?;
                poller.delete(self.link.channel.as_raw_fd())?;
            }
            self.disconnected = true;
        }
        Ok(())
    }

    pub fn lost(
        &mut self,
        #[cfg(target_os = "linux")] poller: &crate::platform::Poller,
    ) -> Option<u64> {
        if !self.link.broken || self.disconnected || self.role == Role::Standby {
            return None;
        }
        self.stop_registry(
            #[cfg(target_os = "linux")]
            poller,
        )
        .ok()?;
        Some(self.link.book.epoch)
    }

    pub fn relink(
        &mut self,
        channel: UdpChannel,
        epoch: u64,
        through: u64,
        #[cfg(target_os = "linux")] poller: &crate::platform::Poller,
    ) -> io::Result<()> {
        if self.role == Role::Standby {
            return Err(invalid("standby registry renewal"));
        }
        self.stop_registry(
            #[cfg(target_os = "linux")]
            poller,
        )?;
        // Accepted/Resolved and the watermark may have been lost together.
        // Reconcile the confirmed prefix against the shared terminal marks
        // before discarding it. Released identities are never re-issued.
        let book = &self.link.book;
        if book.epoch.checked_add(1) != Some(epoch)
            || !(book.processed..=book.issued()).contains(&through)
        {
            return Err(invalid("invalid UDP recovery prefix"));
        }
        for entry in book
            .entries
            .iter()
            .take((through - book.processed) as usize)
        {
            let Msg::Register(meta) = entry.msg else {
                continue;
            };
            let i = self
                .services
                .binary_search_by_key(&meta.key.0, |s| s.addr)
                .map_err(|_| invalid("missing registry listener"))?;
            let s = &mut self.services[i];
            let id = meta.key.1;
            if s.pending.remove(&id) && !s.store.admitted(meta) {
                s.finish_refusal(meta)?;
            }
        }
        self.link.replace_channel(channel, epoch, through)?;
        #[cfg(target_os = "linux")]
        poller.add(
            self.link.channel.as_raw_fd(),
            super::super::super::worker::MANAGED_TOKEN,
        )?;
        self.disconnected = false;
        self.release_leases();
        self.role = Role::Owner;
        self.resumed = None;
        self.coverage = None;
        self.replay = Some(0);
        #[cfg(windows)]
        for s in &mut self.services {
            s.router.resume();
        }
        Ok(())
    }

    pub(super) fn replay_batch(&mut self, now: u64) -> io::Result<()> {
        if !self.link.out.is_empty() {
            return Ok(());
        }
        let mut i = self.replay.unwrap();
        let end = (i + BATCH).min(self.link.book.entries.len());
        while i < end {
            let entry = &self.link.book.entries[i];
            let mut resolve = false;
            let mut socket = None;
            if let Msg::Register(meta) = entry.msg {
                let index = self
                    .services
                    .binary_search_by_key(&meta.key.0, |s| s.addr)
                    .map_err(|_| invalid("unknown registry listener"))?;
                let s = &mut self.services[index];
                if let Some(r) = s.records.get(&meta.key.1) {
                    if r.meta(meta.key) != meta {
                        return Err(invalid("changed registry identity"));
                    }
                    if now < entry.deadline && !self.link.book.exhausted(i) {
                        socket = Some(r.socket.clone());
                    } else {
                        // Release the original descriptor before Resolve
                        // lets the master start endpoint quarantine.
                        #[cfg(windows)]
                        s.router.deleted(meta.client, meta.local)?;
                        s.pending.remove(&meta.key.1);
                        s.remove(meta.key.1)?;
                        // The old channel has been fenced and through is
                        // strictly before this operation. No other transfer
                        // can still admit the claim. Account it only once.
                        if s.store.pending(meta, self.access) {
                            s.store.abort_create(meta.slot, self.access);
                        }
                        s.dropped += 1;
                        s.store.record_losses(1);
                    }
                }
                // The original release, if present, remains ordered behind
                // this terminal operation. Never repeat a datagram send.
                resolve = socket.is_none();
            }
            let bytes = self.link.book.replay(i, resolve)?;
            self.link.out.push_back((bytes, socket));
            i += 1;
        }
        if i == self.link.book.entries.len() {
            self.replay = None;
            self.link.control(Msg::Reconciled {
                epoch: self.link.book.epoch,
                issued: self.link.book.issued(),
            });
        } else {
            self.replay = Some(i);
        }
        Ok(())
    }
}
