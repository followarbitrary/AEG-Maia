//! Private, bounded asynchronous work. The worker thread is the sole writer
//! and never holds a mutable state slice while application work is outstanding.
//! Each continuation starts with a fresh read of the latest request image.
use super::*;
use crate::net::udp::{CancelReason, Direction, Operation, Request, RequestAction, RequestVersion};

#[derive(Default)]
pub(super) struct Operations {
    seat: (usize, usize),
    sequence: u64,
    pub(super) pending: BTreeMap<(u64, u32), Operation>,
    deadlines: BTreeSet<(u64, u64, u32)>,
    pub(super) stats: Stats,
}

#[derive(Default, Clone, Copy)]
pub(super) struct Stats {
    pub(super) stale: u64,
    pub(super) cancelled: u64,
    pub(super) foreign: u64,
    pub(super) duplicate: u64,
    pub(super) expired: u64,
    pub(super) merged: u64,
}

pub(super) struct SendGuard {
    op: Operation,
    // A completion may have changed its request from "calculating" to
    // "sending". Preserve its original token for the module and separately
    // validate the exact version of the new reservation before a retry.
    reserved: RequestVersion,
}

impl SendGuard {
    pub(super) fn expired(&self, now: u64) -> bool {
        self.op.deadline_ms <= now
    }
}

impl Operations {
    pub(super) fn new(seat: (usize, usize)) -> Self {
        Self {
            seat,
            ..Default::default()
        }
    }

    fn remove(&mut self, op: Operation) -> bool {
        self.pending.remove(&(op.session, op.slot));
        self.deadlines
            .remove(&(op.deadline_ms, op.session, op.slot))
    }
}

impl Drop for Service {
    fn drop(&mut self) {
        self.discard_private_work();
    }
}

impl Service {
    // Suspension and errors can bypass a graceful drain. Already consumed
    // requests and sends in this worker are not replayable after reinstall.
    // Publish the gap before acknowledging the stop, even if a module
    // cannot confirm the outcome of its external work.
    pub(super) fn discard_private_work(&mut self) {
        let gaps = self.sends.len() + self.operations.pending.len();
        let gaps = gaps + usize::from(self.held.take().is_some());
        self.store.record_losses(gaps as u64);
        self.sends.clear();
        self.send_bytes = 0;
        self.blocked.clear();
        self.operations.deadlines.clear();
        for (_, op) in std::mem::take(&mut self.operations.pending) {
            self.handler.cancel_operation(op, CancelReason::Detached);
        }
    }
    pub(super) fn async_settled(&self) -> bool {
        self.operations.pending.is_empty()
    }

    pub(super) fn revoked(&self) -> bool {
        let (bank, reader) = self.operations.seat;
        self.store.fenced(bank, reader)
    }

    pub(super) fn async_credit(&self) -> bool {
        self.async_settled()
            || self.operations.pending.len()
                < self
                    .handler
                    .max_operations()
                    .min(self.store.plan.max_pending)
    }

    pub(super) fn send_credit(&self) -> bool {
        self.sends.len() < BATCH && self.send_bytes + self.packet.len() <= SEND_BYTES
    }

    pub(super) fn request(&mut self, meta: Meta, upstream: bool, n: usize, now: u64) {
        if self.revoked() {
            self.dropped += 1;
            return;
        }
        let flow = self.flow(meta);
        let direction = if upstream {
            Direction::ToUpstream
        } else {
            Direction::ToClient
        };
        let deadline = now.saturating_add(self.store.plan.idle_timeout_ms);
        self.store.load(meta, &mut self.state);
        let action = self.handler.on_request(Request {
            flow: &flow,
            direction,
            state: &mut self.state,
            packet: &mut self.packet,
            len: n,
            now_ms: now,
            deadline_ms: deadline,
        });
        let (slot, until, len) = match action {
            RequestAction::Forward(len) if len > self.packet.len() => {
                self.dropped += 1;
                return;
            }
            RequestAction::Handled | RequestAction::Forward(_) => {
                if deadline <= now_ms() || self.revoked() {
                    self.dropped += 1;
                    return;
                }
                self.store.publish(meta, &self.state, now);
                if let RequestAction::Forward(len) = action {
                    self.forward(&flow, upstream, len, now, None);
                }
                return;
            }
            RequestAction::Send {
                len,
                slot,
                deadline_ms,
            } => (slot, deadline_ms, Some(len)),
            RequestAction::Defer { slot, deadline_ms } => (slot, deadline_ms, None),
        };
        let until = until.min(deadline);
        if len.is_some_and(|len| len > self.packet.len()) || until <= now_ms() {
            self.dropped += 1;
            return;
        }
        let key = (flow.id, slot);
        // Never replace an unresolved operation. on_request writes only a
        // scratch image, so refusing here preserves the previous association.
        if self.operations.pending.contains_key(&key)
            || self
                .sends
                .iter()
                .any(|r| r.id == flow.id && r.guard.as_ref().is_some_and(|g| g.op.slot == slot))
            || len.is_none()
                && self.operations.pending.len()
                    >= self
                        .handler
                        .max_operations()
                        .min(self.store.plan.max_pending)
        {
            self.refused += 1;
            return;
        }
        let Some(version) = self.handler.request_version(&flow, &self.state, slot) else {
            self.refused += 1;
            return;
        };
        if self.revoked() || until <= now_ms() {
            self.dropped += 1;
            return;
        }
        let Some(sequence) = self.operations.sequence.checked_add(1) else {
            self.refused += 1;
            return;
        };
        self.operations.sequence = sequence;
        let op = Operation {
            listener: self.addr,
            generation: self.generation,
            session: flow.id,
            slot,
            direction,
            version,
            deadline_ms: until,
            access: self.access,
            sequence,
        };
        if let Some(len) = len {
            self.store.publish(meta, &self.state, now);
            self.forward(
                &flow,
                upstream,
                len,
                now,
                Some(SendGuard {
                    op,
                    reserved: version,
                }),
            );
        } else {
            if !self
                .handler
                .start_operation(op, &flow, &self.state, &self.packet[..n])
            {
                self.refused += 1;
                return;
            }
            self.operations.pending.insert(key, op);
            self.operations.deadlines.insert((until, flow.id, slot));
            if !self.revoked() {
                self.store.publish(meta, &self.state, now);
            }
        }
    }

    /// Read the owner's latest image before merging any completion, even
    /// when its activity timestamp has not changed within this millisecond.
    fn reload_request(&mut self, op: Operation, expected: RequestVersion) -> Option<(Meta, Flow)> {
        if op.listener != self.addr
            || op.generation != self.generation
            || op.access != self.access
            || self.revoked()
        {
            return None;
        }
        let meta = self.records.get(&op.session)?.meta((self.addr, op.session));
        self.store.load(meta, &mut self.state);
        let flow = self.flow(meta);
        (self.handler.request_version(&flow, &self.state, op.slot) == Some(expected)
            && !self.revoked())
        .then_some((meta, flow))
    }

    pub(super) fn current_send(&mut self, guard: &SendGuard) -> bool {
        self.reload_request(guard.op, guard.reserved).is_some() && !guard.expired(now_ms())
    }

    pub(super) fn sent(&mut self, guard: Option<&SendGuard>, result: SendResult) {
        let Some(guard) = guard else { return };
        let Some((meta, flow)) = self.reload_request(guard.op, guard.reserved) else {
            self.operations.stats.stale += 1;
            return;
        };
        self.handler
            .on_send_result(guard.op, &flow, &mut self.state, result);
        // Waiting for writes must not extend the lifetime of a session.
        if !self.revoked() {
            self.store
                .publish(meta, &self.state, self.store.last_slot(meta.slot));
        }
    }

    pub(super) fn progress_operations(&mut self, now: u64, protected: bool) -> bool {
        if self.async_settled() || self.revoked() {
            return false;
        }
        for _ in 0..BATCH {
            let Some(&(deadline, id, slot)) = self.operations.deadlines.first() else {
                break;
            };
            if deadline > now || self.revoked() {
                break;
            }
            self.operations.deadlines.pop_first();
            let op = self.operations.pending[&(id, slot)];
            // Ask only once. Unknown external outcomes keep the operation
            // live and prevent Frozen until a terminal result is observed.
            if self.handler.cancel_operation(op, CancelReason::Expired) {
                self.operations.pending.remove(&(id, slot));
                self.operations.stats.cancelled += 1;
            }
            self.operations.stats.expired += 1;
        }
        for _ in 0..BATCH {
            // A ready result can require one full-size reply. Leave it with
            // the module until there is credit during a protected drain.
            if self.revoked() || (protected && !self.send_credit()) {
                return false;
            }
            let Some(op) = self.handler.poll_operation() else {
                return false;
            };
            if self.operations.pending.get(&(op.session, op.slot)) != Some(&op) {
                if op.access != self.access
                    || op.listener != self.addr
                    || op.generation != self.generation
                {
                    self.operations.stats.foreign += 1;
                } else {
                    self.operations.stats.duplicate += 1;
                }
                continue;
            }
            // Consume the token before doing anything that could produce IO.
            let before_cancel = self.operations.remove(op);
            let now = now.max(now_ms());
            if !before_cancel || op.deadline_ms <= now {
                self.handler.discard_operation(op, CancelReason::Expired);
                // Cancellation already counted the original timeout.
                self.operations.stats.expired += u64::from(before_cancel);
                continue;
            }
            let Some((meta, flow)) = self.reload_request(op, op.version) else {
                self.handler.discard_operation(op, CancelReason::Conflict);
                self.operations.stats.stale += 1;
                continue;
            };
            if self.deadline(meta.slot).min(op.deadline_ms) <= now.max(now_ms()) {
                self.handler.discard_operation(op, CancelReason::Expired);
                self.operations.stats.expired += 1;
                continue;
            }
            let output =
                self.handler
                    .complete_operation(op, &flow, &mut self.state, &mut self.packet);
            if output.is_some_and(|len| len > self.packet.len())
                || op.deadline_ms <= now_ms()
                || self.revoked()
            {
                self.dropped += 1;
                continue;
            }
            let last = self.store.last_slot(meta.slot);
            let Some(len) = output else {
                self.store.publish(meta, &self.state, last);
                self.operations.stats.merged += 1;
                continue;
            };
            let Some(reserved) = self
                .handler
                .request_version(&flow, &self.state, op.slot)
                .filter(|v| v.key == op.version.key && v.incarnation == op.version.incarnation)
            else {
                self.dropped += 1;
                continue;
            };
            if self.revoked() || op.deadline_ms <= now_ms() {
                self.dropped += 1;
                continue;
            }
            self.store.publish(meta, &self.state, last);
            self.operations.stats.merged += 1;
            self.forward(
                &flow,
                op.direction == Direction::ToUpstream,
                len,
                now,
                Some(SendGuard { op, reserved }),
            );
        }
        true
    }
}
