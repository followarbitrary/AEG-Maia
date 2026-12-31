use super::*;
use crate::net::udp::{
    CancelReason, Granularity, Operation, Request, RequestAction, RequestVersion, SendResult,
};
use std::sync::Mutex;

#[derive(Default)]
struct Events {
    started: Vec<Operation>,
    ready: VecDeque<Operation>,
    merged: Vec<Operation>,
    sent: Vec<(Operation, SendResult)>,
    cancelled: Vec<(Operation, CancelReason)>,
    discarded: Vec<(Operation, CancelReason)>,
    delay_cancel: bool,
}
struct Requests(Arc<Mutex<Events>>);
impl Handler for Requests {
    fn upstream(&mut self, _: SocketAddr, _: SocketAddr) -> Option<SocketAddr> {
        None
    }
    fn request_schema(&self) -> Option<u64> {
        Some(7)
    }
    fn max_operations(&self) -> usize {
        2
    }
    fn on_request(&mut self, r: Request<'_>) -> RequestAction {
        let slot = u32::from(r.packet[0]);
        let at = slot as usize * 4;
        r.state[at] = r.packet[0];
        r.state[at + 1] += 1;
        r.state[at + 2] = 1;
        if r.len != 1 {
            return RequestAction::Send {
                slot,
                len: r.len,
                deadline_ms: r.deadline_ms,
            };
        }
        RequestAction::Defer {
            slot,
            deadline_ms: r.deadline_ms,
        }
    }
    fn request_version(&self, _: &Flow, state: &[u8], slot: u32) -> Option<RequestVersion> {
        let at = slot as usize * 4;
        Some(RequestVersion {
            key: state[at] as u64,
            incarnation: state[at + 1] as u64,
            revision: state[at + 2] as u64,
            dependency: state[at + 3] as u64,
        })
    }
    fn start_operation(&mut self, op: Operation, _: &Flow, _: &[u8], _: &[u8]) -> bool {
        self.0.lock().unwrap().started.push(op);
        true
    }
    fn poll_operation(&mut self) -> Option<Operation> {
        self.0.lock().unwrap().ready.pop_front()
    }
    fn complete_operation(
        &mut self,
        op: Operation,
        _: &Flow,
        state: &mut [u8],
        packet: &mut [u8],
    ) -> Option<usize> {
        self.0.lock().unwrap().merged.push(op);
        packet[0] = op.slot as u8;
        state[4 * op.slot as usize + 2] = 2;
        Some(1)
    }
    fn cancel_operation(&mut self, op: Operation, reason: CancelReason) -> bool {
        let mut e = self.0.lock().unwrap();
        e.cancelled.push((op, reason));
        !e.delay_cancel
    }
    fn discard_operation(&mut self, op: Operation, reason: CancelReason) {
        self.0.lock().unwrap().discarded.push((op, reason));
    }
    fn on_send_result(&mut self, op: Operation, _: &Flow, state: &mut [u8], result: SendResult) {
        self.0.lock().unwrap().sent.push((op, result));
        state[4 * op.slot as usize + 2] = if result == SendResult::Sent { 3 } else { 4 };
    }
}

fn requests() -> (Fixture, Arc<Mutex<Events>>) {
    let mut f = fixture_with(ManagedUdp {
        granularity: Granularity::Request,
        schema: 7,
        extension_bytes: 16,
        max_sessions: 2,
        idle_timeout_ms: 10_000,
        ..Default::default()
    });
    let events = Arc::<Mutex<Events>>::default();
    f.service.handler = Box::new(Requests(events.clone()));
    (f, events)
}

fn submit(f: &mut Fixture, slot: u8, len: usize) {
    f.service.packet[..2].copy_from_slice(&[slot, 42]);
    f.service.dispatch(f.meta.key.1, true, len, now_ms());
}
fn ready(events: &Mutex<Events>, order: &[usize]) {
    let mut e = events.lock().unwrap();
    for &id in order {
        let op = e.started[id];
        e.ready.push_back(op);
    }
}

#[test]
fn reordered_completion_merges_latest_state_and_cannot_send_twice() {
    let (mut f, events) = requests();
    submit(&mut f, 0, 1);
    submit(&mut f, 1, 1);
    assert_eq!(events.lock().unwrap().started.len(), 2);
    assert_idle(&f.backend);
    // The same operation replayed twice is only allowed to publish once.
    ready(&events, &[1, 1, 0, 0]);
    let (mut runtime, _peer, poller) = driver(f.service);
    runtime.role = Role::Live;
    runtime.step(&poller).unwrap();
    let mut bytes = [0; 16];
    for id in [1, 0] {
        assert_eq!(f.backend.recv(&mut bytes).unwrap(), 1);
        assert_eq!(bytes[0], id);
    }
    assert_idle(&f.backend);
    let stats = runtime.services[0].operations.stats;
    assert_eq!((stats.merged, stats.duplicate), (2, 2));
    let e = events.lock().unwrap();
    assert_eq!(e.merged, [e.started[1], e.started[0]]);
    assert_eq!(
        e.sent,
        [
            (e.started[1], SendResult::Sent),
            (e.started[0], SendResult::Sent)
        ]
    );
    runtime.services[0].store.load(f.meta, &mut bytes);
    assert_eq!((bytes[2], bytes[6]), (3, 3));
}

#[test]
fn stale_generation_dependency_and_slot_reuse_never_send() {
    let (mut f, events) = requests();
    submit(&mut f, 0, 1);
    submit(&mut f, 1, 1);
    assert_eq!(events.lock().unwrap().started.len(), 2);
    let mut state = [0; 16];
    f.service.store.load(f.meta, &mut state);
    state[3] += 1;
    state[5] += 1;
    f.service.store.publish(f.meta, &state, now_ms());
    let mut foreign = events.lock().unwrap().started[0];
    foreign.access += 1;
    events.lock().unwrap().ready.push_back(foreign);
    ready(&events, &[1, 0]);
    let (mut runtime, _peer, poller) = driver(f.service);
    runtime.role = Role::Live;
    runtime.step(&poller).unwrap();
    assert_idle(&f.backend);
    let mut current = [0; 16];
    runtime.services[0].store.load(f.meta, &mut current);
    assert_eq!(current, state);
    let stats = runtime.services[0].operations.stats;
    assert_eq!((stats.foreign, stats.stale), (1, 2));
    let e = events.lock().unwrap();
    assert!(e.merged.is_empty() && e.sent.is_empty());
    assert_eq!(e.discarded.len(), 2);
}

#[test]
fn outstanding_operation_holds_pause_and_finishes_before_freeze() {
    let (mut f, events) = requests();
    submit(&mut f, 0, 1);
    let (mut runtime, mut peer, poller) = driver(f.service);
    runtime.role = Role::Live;
    peer.control(Msg::Pause(2));
    peer.flush().unwrap();
    runtime.step(&poller).unwrap();
    assert!(peer.recv().unwrap().is_none());
    ready(&events, &[0]);
    runtime.step(&poller).unwrap();
    assert_eq!(f.backend.recv(&mut [0; 1]).unwrap(), 1);
    assert!(matches!(peer.recv().unwrap(), Some((Msg::Paused(2), _))));
    peer.control(Msg::Freeze(2));
    peer.flush().unwrap();
    runtime.step(&poller).unwrap();
    assert!(matches!(peer.recv().unwrap(), Some((Msg::Frozen(2), _))));
    ready(&events, &[0]);
    runtime.step(&poller).unwrap();
    assert_eq!(events.lock().unwrap().ready.len(), 1);
}

#[test]
fn tracked_send_commits_on_actual_io_and_cleans_up_expired_retry() {
    let (mut f, events) = requests();
    let id = f.meta.key.1;
    f.service.blocked.insert((id, true));
    submit(&mut f, 0, 2);
    submit(&mut f, 1, 2);
    assert_eq!(f.service.sends.len(), 2);
    assert!(events.lock().unwrap().sent.is_empty());
    f.service.sends[0].at = now_ms() - SEND_TIMEOUT_MS;
    assert!(f.service.retry(now_ms(), false));
    let mut bytes = [0; 16];
    assert_eq!(f.backend.recv(&mut bytes).unwrap(), 2);
    assert_eq!(bytes[..2], [1, 42]);
    assert_idle(&f.backend);
    f.service.store.load(f.meta, &mut bytes);
    assert_eq!((bytes[2], bytes[6]), (4, 3));
    let e = events.lock().unwrap();
    assert_eq!(e.sent[0].1, SendResult::Expired);
    assert_eq!(e.sent[1].1, SendResult::Sent);
}

#[test]
fn refused_operations_and_pending_sends_do_not_overwrite_reserved_slots() {
    let (mut f, events) = requests();
    submit(&mut f, 0, 1);
    submit(&mut f, 1, 1);
    submit(&mut f, 0, 2);
    submit(&mut f, 2, 1);
    f.service.blocked.insert((f.meta.key.1, true));
    submit(&mut f, 2, 2);
    submit(&mut f, 2, 2);
    let mut state = [0; 16];
    f.service.store.load(f.meta, &mut state);
    assert_eq!(f.service.refused, 3);
    assert_eq!((state[1], state[5], state[9]), (1, 1, 1));
    assert_eq!(events.lock().unwrap().started.len(), 2);
    assert_eq!(f.service.sends.len(), 1);
    // A dependent change makes the pending send invalid even if the socket
    // becomes writable later. Never invoke a hook on a replacement slot.
    state[11] += 1;
    f.service.store.publish(f.meta, &state, now_ms());
    assert!(f.service.retry(now_ms(), false));
    assert_idle(&f.backend);
    assert!(events.lock().unwrap().sent.is_empty());
    assert_eq!(f.service.send_bytes, 0);
}

#[test]
fn fencing_authority_blocks_private_callbacks_and_reserved_retries() {
    let (mut f, events) = requests();
    submit(&mut f, 0, 1);
    f.service.blocked.insert((f.meta.key.1, true));
    submit(&mut f, 1, 2);
    ready(&events, &[0]);
    f.service.store.fence(0, 0, true);
    submit(&mut f, 2, 1);
    f.service.retry(now_ms(), false);
    f.service.progress_operations(now_ms(), false);
    assert_idle(&f.backend);
    let e = events.lock().unwrap();
    assert_eq!(e.started.len(), 1);
    assert_eq!(e.ready.len(), 1);
    assert!(e.merged.is_empty());
    assert!(e.sent.is_empty());
    drop(e);
    let (mut runtime, _peer, poller) = driver(f.service);
    runtime.detach(&poller);
    let e = events.lock().unwrap();
    assert_eq!(e.cancelled, [(e.started[0], CancelReason::Detached)]);
}

#[test]
fn unconfirmed_cancellation_blocks_freeze_until_terminal_discard() {
    let (mut f, events) = requests();
    submit(&mut f, 0, 1);
    let op = events.lock().unwrap().started[0];
    events.lock().unwrap().delay_cancel = true;
    f.service.progress_operations(op.deadline_ms, true);
    assert!(!f.service.async_settled());
    f.service.progress_operations(op.deadline_ms, true);
    ready(&events, &[0, 0]);
    f.service.progress_operations(op.deadline_ms, true);
    assert!(f.service.async_settled());
    assert_idle(&f.backend);
    let e = events.lock().unwrap();
    let stats = f.service.operations.stats;
    assert_eq!((stats.expired, stats.cancelled, stats.duplicate), (1, 0, 1));
    assert_eq!(e.cancelled, [(op, CancelReason::Expired)]);
    assert_eq!(e.discarded, [(op, CancelReason::Expired)]);
    assert!(e.merged.is_empty() && e.sent.is_empty());
}

#[test]
fn protected_completion_waits_for_one_worst_case_send_credit() {
    let (mut f, events) = requests();
    submit(&mut f, 0, 1);
    ready(&events, &[0]);
    f.service.send_bytes = SEND_BYTES - f.service.packet.len() + 1;
    f.service.progress_operations(now_ms(), true);
    assert_idle(&f.backend);
    assert!(!f.service.async_settled());
    assert_eq!(events.lock().unwrap().ready.len(), 1);
    f.service.send_bytes = 0;
    f.service.progress_operations(now_ms(), true);
    assert!(f.service.async_settled());
    assert_eq!(f.backend.recv(&mut [0; 1]).unwrap(), 1);
}

#[test]
fn kernel_rejection_and_queue_full_do_not_publish_success() {
    let (mut f, events) = requests();
    // Larger than the maximum IPv4 UDP payload.
    submit(&mut f, 0, 65535);
    f.service.blocked.insert((f.meta.key.1, true));
    f.service.send_bytes = SEND_BYTES;
    submit(&mut f, 1, 2);
    let e = events.lock().unwrap();
    assert_eq!(
        (e.sent[0].1, e.sent[1].1),
        (SendResult::Failed, SendResult::QueueFull)
    );
    let mut state = [0; 16];
    f.service.store.load(f.meta, &mut state);
    assert_eq!((state[2], state[6]), (4, 4));
    assert_idle(&f.backend);
}

#[test]
fn suspension_reports_unresolved_work_without_late_io() {
    let (mut f, events) = requests();
    events.lock().unwrap().delay_cancel = true;
    submit(&mut f, 0, 1);
    f.service.blocked.insert((f.meta.key.1, true));
    submit(&mut f, 1, 2);
    f.service.store.fence(0, 0, true);
    f.service.discard_private_work();
    f.service.discard_private_work();
    assert_eq!(f.service.store.losses(), 2);
    assert!(f.service.async_settled() && f.service.sends.is_empty());
    let e = events.lock().unwrap();
    assert_eq!(e.cancelled, [(e.started[0], CancelReason::Detached)]);
    assert!(e.sent.is_empty() && e.merged.is_empty());
    assert_idle(&f.backend);
}
