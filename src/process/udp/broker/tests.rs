use super::*;
use crate::platform::Channel;

fn member(b: &mut Broker, slot: usize, generation: u64, phase: Phase) -> Link {
    let (left, right) = Channel::pair().unwrap();
    b.add(
        slot,
        generation,
        Layout {
            reader: slot % 2,
            workers: 2,
            bank: b.bank(generation),
            sockets: vec![],
        },
        UdpChannel::new(left, 0),
    );
    b.identify(slot, slot as u64 + 1);
    let m = b.members.get_mut(&slot).unwrap();
    m.phase = phase;
    m.link.out.clear();
    Link::new(UdpChannel::new(right, 0))
}

#[test]
fn healthy_reader_does_not_wait_for_an_unavailable_owner() {
    let mut b = Broker {
        active: Some(1),
        workers: 2,
        ..Default::default()
    };
    let mut reader = member(&mut b, 0, 1, Phase::Ready);
    let _stalled = member(&mut b, 1, 1, Phase::Granting);
    for _ in 0..2 {
        assert!(b.service().is_empty());
    }
    assert!(matches!(reader.recv().unwrap(), Some((Msg::Serve, None))));
    assert!(!b.settled());
}

#[test]
fn rolled_back_does_not_mean_reading_until_resume_ack() {
    let mut b = Broker {
        active: Some(1),
        workers: 1,
        ..Default::default()
    };
    let _reader = member(&mut b, 0, 1, Phase::Live);
    b.barrier = Some(Barrier {
        generation: 2,
        deadline: Instant::now(),
        freeze: false,
        seal: false,
    });
    b.abort(2);
    assert!(!b.live(0));
    assert!(!b.settled());
}

#[test]
fn acknowledgements_from_another_attempt_do_not_move_a_barrier() {
    let mut b = Broker {
        active: Some(1),
        workers: 1,
        ..Default::default()
    };
    let _reader = member(&mut b, 0, 1, Phase::Live);
    b.barrier = Some(Barrier {
        generation: 4,
        deadline: Instant::now(),
        freeze: false,
        seal: false,
    });
    b.message(0, Msg::Paused(3), None).unwrap();
    b.message(0, Msg::Frozen(3), None).unwrap();
    assert_eq!(b.members[&0].paused, None);
    assert_eq!(b.members[&0].frozen, None);
}

#[test]
fn probe_race_and_duplicate_acks_do_not_advance_or_kill_a_live_owner() {
    let mut b = Broker {
        active: Some(1),
        workers: 1,
        ..Default::default()
    };
    let mut peer = member(&mut b, 0, 1, Phase::Prepared);
    assert!(b.service().is_empty());
    let m = b.members.get_mut(&0).unwrap();
    assert!(!m.role.as_ref().unwrap().sent);
    m.link.control(Msg::Seal);
    m.link.flush().unwrap();
    m.check_progress().unwrap();
    assert!(m.role.as_ref().unwrap().sent);
    m.role.as_mut().unwrap().deadline = Instant::now();
    m.check_progress().unwrap();
    m.link.flush().unwrap();
    assert!(matches!(peer.recv().unwrap(), Some((Msg::Grant, None))));
    assert!(matches!(peer.recv().unwrap(), Some((Msg::Seal, None))));
    assert!(matches!(
        peer.recv().unwrap(),
        Some((Msg::CheckRole(1), None))
    ));
    b.message(0, Msg::Ready, None).unwrap();
    assert!(b.service().is_empty());
    b.message(0, Msg::Ready, None).unwrap();
    assert!(!b.settled());
    b.message(0, Msg::Serving, None).unwrap();
    b.message(0, Msg::Serving, None).unwrap();
    assert!(b.settled());
}

#[test]
fn resuming_requires_ack_for_that_attempt_and_detects_unsent_command() {
    let mut b = Broker {
        active: Some(1),
        workers: 1,
        ..Default::default()
    };
    let _reader = member(&mut b, 0, 1, Phase::Live);
    b.barrier = Some(Barrier {
        generation: 7,
        deadline: Instant::now(),
        freeze: true,
        seal: false,
    });
    b.abort(6);
    assert!(b.barrier.is_some());
    b.abort(7);
    b.message(0, Msg::Resumed(6), None).unwrap();
    assert!(!b.settled());
    let m = b.members.get_mut(&0).unwrap();
    m.role.as_mut().unwrap().deadline = Instant::now();
    assert_eq!(
        m.check_progress().unwrap_err().kind(),
        io::ErrorKind::TimedOut
    );
    b.message(0, Msg::Resumed(7), None).unwrap();
    assert!(b.settled());
}

#[test]
fn replacement_stuck_in_loading_and_loss_during_freeze_are_fenced() {
    let mut b = Broker {
        active: Some(1),
        workers: 1,
        ..Default::default()
    };
    let _reader = member(&mut b, 0, 1, Phase::Loading);
    b.activated(0, 0);
    assert_eq!(b.service()[0].1.kind(), io::ErrorKind::TimedOut);
    let _reader = member(&mut b, 0, 1, Phase::Live);
    b.barrier = Some(Barrier {
        generation: 2,
        deadline: Instant::now(),
        freeze: true,
        seal: false,
    });
    b.message(0, Msg::Unsettled(2), None).unwrap();
    assert!(b.interrupted);
}

#[test]
fn registration_batch_is_one_packet_and_keeps_each_socket_in_order() {
    use std::os::fd::AsRawFd;
    let mut b = Broker::default();
    let mut peer = member(&mut b, 0, 1, Phase::Loading);
    let link = &mut b.members.get_mut(&0).unwrap().link;
    let addr: SocketAddr = "127.0.0.1:7443".parse().unwrap();
    let mut sources = Vec::new();
    for id in 1..=16 {
        let socket = Arc::new(UdpSocket::bind("127.0.0.1:0").unwrap());
        socket.set_nonblocking(true).unwrap();
        socket.connect(addr).unwrap();
        let source = socket.local_addr().unwrap();
        sources.push(source);
        link.queue(
            Msg::Register(Meta {
                key: (addr, id),
                slot: 0,
                partition: 0,
                client: addr,
                local: addr,
                source,
                backend: addr,
            }),
            Some(&socket),
        );
    }
    link.flush().unwrap();
    assert!(link.out.is_empty());
    for (i, source) in sources.into_iter().enumerate() {
        let Some((Msg::Register(meta), Some(socket))) = peer.recv().unwrap() else {
            panic!("missing socket")
        };
        assert_eq!(meta.key.1, i as u64 + 1);
        assert_eq!(socket.local_addr().unwrap(), source);
        let mut poll = libc::pollfd {
            fd: peer.channel.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        // SAFETY: the connected receiving descriptor and pollfd are live.
        assert_eq!(unsafe { libc::poll(&mut poll, 1, 0) }, 0);
    }
}

#[test]
fn revocation_needs_independent_proof_from_the_exact_incarnation() {
    let mut b = Broker {
        active: Some(1),
        workers: 1,
        ..Default::default()
    };
    let _reader = member(&mut b, 0, 1, Phase::Live);
    b.stopped(0, 1);
    assert!(b.live(0));
    b.members.get_mut(&0).unwrap().failed = true;
    assert_eq!(b.revoke(0), Some(1));
    b.stopped(0, 2);
    assert!(!b.settled());
    assert!(b.members.contains_key(&0));
    let m = b.members.get_mut(&0).unwrap();
    m.revoke_deadline = Some(Instant::now());
    assert_eq!(b.service()[0].1.kind(), io::ErrorKind::TimedOut);
    // One reliable stop until confirmed. Do not overflow the outbox.
    assert!(b.awaiting_stop(0));
    assert!(b.service().is_empty());
    assert_eq!(b.stop_timeouts, 1);
    assert_eq!(b.revoke(0), None);
    assert!(!b.settled());
    b.stopped(0, 1);
    assert!(!b.members.contains_key(&0));
}

fn registry() -> (Broker, Link, Meta, UdpSocket) {
    let mut b = Broker {
        active: Some(1),
        workers: 1,
        ..Default::default()
    };
    let (store, mut meta) = super::super::store::tests::setup();
    let (id, slot, sock) = store.create(meta.backend, 1, now_ms()).unwrap();
    meta.key.1 = id;
    meta.slot = slot;
    meta.source = sock.local_addr().unwrap();
    b.stores.insert(meta.key.0, store);
    let peer = member(&mut b, 0, 1, Phase::Live);
    b.members.get_mut(&0).unwrap().layout.sockets.push((
        ListenerBinding {
            module: "test".into(),
            name: "test".into(),
            address: meta.key.0,
        },
        0,
    ));
    (b, peer, meta, sock)
}

#[test]
fn registration_retry_or_early_resolve_cannot_add_twice_or_revive() {
    let (mut b, _peer, m, s) = registry();
    for _ in 0..2 {
        b.message(0, Msg::Register(m), Some(s.try_clone().unwrap()))
            .unwrap();
    }
    assert_eq!(b.records.len(), 1);
    let mut changed = m;
    changed.client.set_port(4242);
    assert!(
        b.message(0, Msg::Register(changed), Some(s.try_clone().unwrap()))
            .is_err()
    );
    b.message(0, Msg::Resolve(m), None).unwrap();
    assert_eq!(b.records.len(), 1, "a resolution cannot reverse admission");
    b.message(0, Msg::Release(m.key), None).unwrap();
    b.message(0, Msg::Register(m), Some(s)).unwrap();
    assert!(b.records.is_empty());
    b.message(0, Msg::Release(m.key), None).unwrap();
    let (mut b, _peer, m, s) = registry();
    b.message(0, Msg::Resolve(m), None).unwrap();
    b.message(0, Msg::Register(m), Some(s)).unwrap();
    assert!(b.records.is_empty());
    let store = &b.stores[&m.key.0];
    assert!(!store.admitted(m));
    // Reusing an old slot in this access cannot make a late cancellation
    // target the replacement claim (allocate both slots).
    let mut next = m;
    let mut sockets = Vec::new();
    for _ in 0..2 {
        let (id, slot, socket) = store.create(m.backend, 1, now_ms()).unwrap();
        if slot == m.slot {
            next.key.1 = id;
        }
        sockets.push(socket);
    }
    assert_ne!(next.key, m.key);
    b.message(0, Msg::Resolve(m), None).unwrap();
    assert!(b.stores[&m.key.0].pending(next, 1));
}

#[test]
fn coverage_is_bound_to_the_access_and_exact_attempt_and_clock() {
    let (mut b, _peer, _, _s) = registry();
    let m = b.members.get_mut(&0).unwrap();
    m.command(Phase::Resuming(2), Msg::Resume(2), false);
    let run = m.grants[0];
    for (access, attempt) in [(1, 1), (2, 2)] {
        b.message(0, Msg::Reading { access, attempt }, None)
            .unwrap();
        b.message(
            0,
            Msg::Covered {
                access,
                attempt,
                run,
            },
            None,
        )
        .unwrap();
    }
    assert!(b.message(0, Msg::Resumed(2), None).is_err());
    b.message(
        0,
        Msg::Reading {
            access: 1,
            attempt: 2,
        },
        None,
    )
    .unwrap();
    let at = b.members[&0].role.as_ref().unwrap().deadline;
    b.message(
        0,
        Msg::Reading {
            access: 1,
            attempt: 2,
        },
        None,
    )
    .unwrap();
    assert_eq!(at, b.members[&0].role.as_ref().unwrap().deadline);
    // A slow first sweep may finish between the probe and its reply.
    let m = b.members.get_mut(&0).unwrap();
    m.role.as_mut().unwrap().deadline = Instant::now();
    m.check_progress().unwrap();
    assert!(m.role.as_ref().unwrap().reading);
    let wrong = Partitions {
        first: run.first + 1,
        ..run
    };
    assert!(
        b.message(
            0,
            Msg::Covered {
                access: 1,
                attempt: 2,
                run: wrong
            },
            None
        )
        .is_err()
    );
    for _ in 0..2 {
        b.message(
            0,
            Msg::Covered {
                access: 1,
                attempt: 2,
                run,
            },
            None,
        )
        .unwrap();
    }
    b.message(0, Msg::Resumed(2), None).unwrap();
    assert!(b.settled());
}

#[test]
fn startup_loss_remains_latched_before_the_pause_barrier() {
    let (mut b, _peer, m, _s) = registry();
    let store = &b.stores[&m.key.0];
    b.baseline.insert(m.key.0, store.losses());
    store.record_losses(1);
    assert!(b.prepare(2, 1).is_err());
    assert!(b.interrupted);
    assert_eq!(b.loss_rollbacks, 1);
}

#[test]
fn expired_unsent_grant_is_never_transmitted() {
    let mut b = Broker {
        active: Some(1),
        workers: 1,
        ..Default::default()
    };
    let mut reader = member(&mut b, 0, 1, Phase::Prepared);
    let m = b.members.get_mut(&0).unwrap();
    m.command(Phase::Granting, Msg::Grant, false);
    m.role.as_mut().unwrap().deadline = Instant::now();
    assert_eq!(b.wait_limit_ms(), 0);
    assert!(b.pump(0).is_err());
    assert!(reader.recv().unwrap().is_none());
}

#[test]
fn newly_queued_control_runs_once_before_backoff_and_ack_wait() {
    let mut b = Broker {
        active: Some(1),
        workers: 1,
        ..Default::default()
    };
    let mut reader = member(&mut b, 0, 1, Phase::Prepared);
    assert!(b.service().is_empty());
    assert_eq!(b.wait_limit_ms(), 0);
    let role = b.members[&0].role.as_ref().unwrap();
    assert!(!role.sent);
    let through = role.through;
    assert!(b.service().is_empty());
    assert_eq!(b.wait_limit_ms(), 1);
    let m = &b.members[&0];
    assert_eq!(m.link.sent, through);
    assert!(m.role.as_ref().unwrap().sent);
    assert!(matches!(reader.recv().unwrap(), Some((Msg::Grant, _))));

    // A peer that stops reading eventually stalls even a single frame.
    for _ in 0..4096 {
        let m = b.members.get_mut(&0).unwrap();
        for _ in 0..BATCH {
            m.link.control(Msg::Seal);
        }
        assert_eq!(b.wait_limit_ms(), 0);
        b.pump(0).unwrap();
        if !b.members[&0].link.out.is_empty() {
            assert_eq!(b.wait_limit_ms(), 1);
            b.members.get_mut(&0).unwrap().link.control(Msg::Seal);
            assert_eq!(b.wait_limit_ms(), 1);
            return;
        }
    }
    panic!("expected backpressure on the unread custody channel");
}

#[test]
fn reinstall_and_partition_repair_stay_in_the_readers_master_epoch() {
    use crate::process::ownership::EPOCH;
    let (mut b, _peer, meta, _socket) = registry();
    let access = EPOCH + 1;
    let last = 2 * EPOCH - 1;
    b.identify(0, access);
    assert_eq!(Broker::repair_access(access, last).unwrap(), last);
    assert!(Broker::repair_access(access, last + 1).is_err());
    let request = Partition {
        addr: meta.key.0,
        q: 0,
        access,
        attempt: 0,
    };
    b.partition_clock = last;
    assert!(b.partition(0, request, RepairStep::Request).is_err());
    assert_eq!(b.partition_clock, last);
    assert!(b.members[&0].part.is_none());
    b.partition_clock = last - 1;
    b.partition(0, request, RepairStep::Request).unwrap();
    assert_eq!(b.partition_clock, last);
    assert!(b.members[&0].part.is_some());
}

#[test]
fn lease_offer_must_be_confirmed_for_exact_attempt_epoch_and_partition() {
    use store::{Kind, LeaseMsg};
    let mut b = Broker {
        active: Some(1),
        workers: 2,
        ..Default::default()
    };
    let (s, meta) = store::tests::setup();
    let addr = meta.key.0;
    b.stores.insert(addr, s);
    let mut peer = member(&mut b, 0, 1, Phase::Live);
    let m = b.members.get_mut(&0).unwrap();
    assert!(m.reserve_partition(&b.stores, addr, 1, 88).is_err());
    assert!(!m.reserve_partition(&b.stores, addr, 2, 88).unwrap());
    m.link.flush().unwrap();
    let Some((Msg::Lease(LeaseMsg::Offer { batch, .. }), None)) = peer.recv().unwrap() else {
        panic!()
    };
    assert_eq!(batch.kind, Kind::Partition(2));
    assert!(batch.covers(2));
    assert!(!batch.covers(0));
    let ack = |attempt, epoch| LeaseMsg::Receipt {
        addr,
        access: m.access,
        attempt,
        epoch,
        count: batch.count(),
        valid: true,
    };
    let (stale, wrong, good) = (
        ack(87, batch.epoch),
        ack(88, batch.epoch + 1),
        ack(88, batch.epoch),
    );
    for msg in [stale, wrong] {
        m.lease_reply(msg, &b.stores).unwrap();
        assert!(!m.reserve_partition(&b.stores, addr, 2, 88).unwrap());
    }
    m.lease_reply(good, &b.stores).unwrap();
    assert!(m.reserve_partition(&b.stores, addr, 2, 88).unwrap());
    assert!(m.reserve_partition(&b.stores, addr, 0, 89).is_err());
    assert!(batch.valid(&b.stores[&addr]));
    b.remove(0);
    assert!(!batch.valid(&b.stores[&addr]));
}

#[test]
fn candidate_receipt_and_revocation_gate_the_pause_barrier() {
    use store::LeaseMsg;
    let mut b = Broker::default();
    let (s, meta) = store::tests::setup();
    let addr = meta.key.0;
    b.stores.insert(addr, s);
    let mut peer = member(&mut b, 0, 1, Phase::Loaded);
    assert!(!b.prepare(1, 1).unwrap());
    assert!(b.barrier.is_none());
    b.members.get_mut(&0).unwrap().link.flush().unwrap();
    let Some((Msg::Lease(LeaseMsg::Offer { batch, .. }), None)) = peer.recv().unwrap() else {
        panic!()
    };
    b.message(
        0,
        Msg::Lease(LeaseMsg::Receipt {
            addr,
            access: batch.access,
            attempt: batch.attempt,
            epoch: batch.epoch,
            count: batch.count(),
            valid: true,
        }),
        None,
    )
    .unwrap();
    assert!(!b.prepare(1, 1).unwrap());
    assert!(b.barrier.is_some());
    assert!(!b.prepare(1, 1).unwrap());
    batch.retract(&b.stores[&addr]);
    assert!(b.prepare(1, 1).is_err());
    b.abort(1);
    assert!(!batch.valid(&b.stores[&addr]));
}

#[test]
fn reap_during_registry_renewal_recovers_the_ordered_prefix() {
    let (mut b, mut peer, meta, socket) = registry();
    peer.book = journal::Book::sender(1, 8);
    peer.mutation(
        Msg::Register(meta),
        Some(&Arc::new(socket)),
        now_ms() + 1000,
    );
    peer.flush().unwrap();
    b.registry_lost(0, 1, 0);
    assert_eq!(b.service().len(), 1);
    assert!(b.defer_registry(0));
    drop(peer);
    b.reap(0, 1);
    assert_eq!(b.records[&meta.key].meta(meta.key), meta);
    assert_eq!(b.stores[&meta.key.0].losses(), 0);
}

#[test]
fn unpublished_registration_loss_is_charged_only_once() {
    let (mut b, peer, meta, socket) = registry();
    drop((peer, socket));
    b.reap(0, 1);
    let store = &b.stores[&meta.key.0];
    store.recover(1);
    assert_eq!(store.losses(), 1);
}

#[test]
fn failed_serve_is_not_a_successful_reconnection() {
    let (mut b, _peer, _, _socket) = registry();
    b.registry_lost(0, 1, 0);
    assert_eq!(b.service().len(), 1);
    let (tx, _rx) = Channel::pair().unwrap();
    b.rebind(0, UdpChannel::new(tx, 0), 1, 0, 1000).unwrap();
    b.message(
        0,
        Msg::Reconciled {
            epoch: 1,
            issued: 0,
        },
        None,
    )
    .unwrap();
    assert_eq!(b.registry_reconnects, 0);
    b.registry_lost(0, 1, 0);
    assert!(!b.registry_requested(0));
    let m = b.members.get_mut(&0).unwrap();
    m.covered = m.grants.len();
    b.message(0, Msg::Serving, None).unwrap();
    assert_eq!(b.registry_reconnects, 1);
}

#[test]
fn queued_register_past_deadline_is_terminal_and_keeps_its_slot_until_close() {
    let (mut b, mut peer, meta, socket) = registry();
    peer.book = journal::Book::sender(1, 8);
    let socket = Arc::new(socket);
    peer.mutation(Msg::Register(meta), Some(&socket), 1);
    peer.flush().unwrap();
    b.pump(0).unwrap();
    assert!(!b.records.contains_key(&meta.key));
    assert!(matches!(peer.recv().unwrap(),Some((Msg::Resolved(key),None)) if key==meta.key));
    // Even a valid, newly encoded credential cannot revive a rejected ID.
    peer.mutation(Msg::Register(meta), Some(&socket), now_ms() + 1000);
    peer.flush().unwrap();
    b.pump(0).unwrap();
    assert!(!b.records.contains_key(&meta.key));
    drop(socket);
    peer.mutation(Msg::Resolve(meta), None, now_ms());
    peer.flush().unwrap();
    b.pump(0).unwrap();
    assert_eq!(b.members[&0].link.book.processed, 3);
    b.reap(0, 1);
    assert_eq!(b.stores[&meta.key.0].losses(), 0);
}

#[test]
fn invalid_transport_cannot_publish_a_partial_compact_registration() {
    let (mut broker, _peer, meta, socket) = registry();
    let other = UdpSocket::bind("127.0.0.1:0").unwrap();
    other.connect(meta.backend).unwrap();
    assert!(broker.message(0, Msg::Register(meta), Some(other)).is_err());
    assert!(broker.records.is_empty());
    assert!(broker.members[&0].link.out.is_empty());
    assert!(broker.stores[&meta.key.0].pending(meta, 1));
    broker
        .message(0, Msg::Register(meta), Some(socket))
        .unwrap();
    assert_eq!(broker.records[&meta.key].meta(meta.key), meta);
    assert!(broker.stores[&meta.key.0].admitted(meta));
}

#[test]
fn compact_registry_reconstructs_only_the_selected_ordered_snapshot() {
    use std::net::{Ipv6Addr, SocketAddrV6};
    let (mut broker, _peer, meta, socket) = registry();
    let mut mixed = meta;
    mixed.key = ("[::]:9200".parse().unwrap(), meta.key.1);
    mixed.client = SocketAddr::V6(SocketAddrV6::new("fe80::1".parse().unwrap(), 44200, 123, 7));
    mixed.local = SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 9200, 321, 8));
    mixed.partition = 4094;
    mixed.slot = u32::MAX as usize;
    let mut skipped = meta;
    skipped.key.1 += 1;
    skipped.partition = 4095;
    for m in [mixed, skipped, meta] {
        let row = BrokerRecord::checked(m, Some(socket.try_clone().unwrap())).unwrap();
        assert_eq!(row.meta(m.key), m);
        broker.records.insert(m.key, row);
    }
    let retained = Arc::downgrade(&broker.records[&mixed.key].socket);
    let dropped = Arc::downgrade(&broker.records[&skipped.key].socket);
    let (channel, _) = Channel::pair().unwrap();
    let mut start = Start {
        layout: Layout {
            reader: 0,
            workers: 2,
            bank: 1,
            sockets: vec![],
        },
        sockets: vec![],
        channel: UdpChannel::new(channel, 0),
        inherited: vec![],
    };
    broker.inherit(&mut start);
    let mut expected = [meta, mixed];
    expected.sort_unstable_by_key(|m| m.key);
    assert!(start.inherited.iter().map(|r| r.meta).eq(expected));
    assert!(dropped.upgrade().is_none());
    assert!(retained.upgrade().is_some());
    drop(start);
    assert!(retained.upgrade().is_none());
}

#[test]
fn compact_registry_checks_narrow_fields_before_publication() {
    let (_broker, _peer, mut meta, socket) = registry();
    meta.partition = usize::from(u16::MAX) + 1;
    assert!(BrokerRecord::checked(meta, Some(socket.try_clone().unwrap())).is_err());
    meta.partition = 0;
    if let Some(slot) = (u32::MAX as usize).checked_add(1) {
        meta.slot = slot;
        assert!(BrokerRecord::checked(meta, Some(socket)).is_err());
    }
}

#[test]
fn a_delayed_upgrade_candidate_cannot_reopen_a_revoked_reader() {
    let (store, meta) = store::tests::setup();
    let mut successor = Broker::default();
    successor.inherit_bank(0);
    store.fence(1, 0, true);
    successor.stores.insert(meta.key.0, store);
    let _worker = member(&mut successor, 0, 1, Phase::Prepared);
    assert!(successor.stores[&meta.key.0].fenced(1, 0));
    successor.commit(1, 1);
    assert!(!successor.stores[&meta.key.0].fenced(1, 0));
}

#[test]
fn only_the_serving_master_retracts_uncommitted_upgrade_leases() {
    for abort_before_reap in [false, true] {
        let (store, meta) = store::tests::setup();
        let addr = meta.key.0;
        let mut successor = Broker::default();
        successor.inherit_bank(0);
        let rows: Vec<_> = (0..store.plan.owner_partitions)
            .step_by(2)
            .map(|q| (q, store.plan.candidate_floor()))
            .collect();
        let batch = store.reserve(store::Kind::Candidate, 0, 2, &rows).unwrap();
        successor.stores.insert(addr, store);
        let _worker = member(&mut successor, 0, 1, Phase::Loaded);
        let m = successor.members.get_mut(&0).unwrap();
        m.import_lease(&successor.stores, addr, batch.clone())
            .unwrap();
        m.seal_leases(&successor.stores).unwrap();
        if abort_before_reap {
            successor.abort(1);
        }
        successor.reap(0, 1);
        assert!(batch.valid(&successor.stores[&addr]));
        batch.retract(&successor.stores[&addr]);
        assert!(!batch.valid(&successor.stores[&addr]));
    }
}

#[test]
fn upgrade_backpressure_pins_the_original_socket_until_the_release_is_ordered() {
    let (mut broker, _peer, meta, socket) = registry();
    broker
        .message(0, Msg::Register(meta), Some(socket))
        .unwrap();
    broker.start_export(2).unwrap();
    let (change, socket) = broker.export_next().unwrap().unwrap();
    assert_eq!(change, Change::Install(meta));
    broker.message(0, Msg::Release(meta.key), None).unwrap();
    let (retry, duplicate) = broker.export_next().unwrap().unwrap();
    assert_eq!(retry, change);
    assert!(Arc::ptr_eq(&socket.unwrap(), &duplicate.unwrap()));
    broker.export_sent();
    assert!(broker.export_next().unwrap().is_none());
    assert!(broker.service().is_empty());
    assert!(broker.stores[&meta.key.0].admitted(meta));
    broker.finish_export(false);
    assert!(broker.service().is_empty());
    assert!(!broker.stores[&meta.key.0].admitted(meta));
}

#[test]
fn upgrade_recreated_flow_follows_the_release_instead_of_duplicating_the_snapshot() {
    let (mut broker, _peer, old, socket) = registry();
    broker.message(0, Msg::Register(old), Some(socket)).unwrap();
    broker.start_export(2).unwrap();
    assert_eq!(
        broker.export_next().unwrap().unwrap().0,
        Change::Install(old)
    );
    broker.export_sent();
    broker.message(0, Msg::Release(old.key), None).unwrap();

    let (id, slot, socket) = broker.stores[&old.key.0]
        .create(old.backend, 1, now_ms())
        .unwrap();
    let new = Meta {
        key: (old.key.0, id),
        slot,
        source: socket.local_addr().unwrap(),
        ..old
    };
    broker.message(0, Msg::Register(new), Some(socket)).unwrap();
    assert!(new.key > old.key);
    assert!(broker.export_next().unwrap().is_none());

    broker.barrier = Some(Barrier {
        generation: 2,
        deadline: Instant::now() + Duration::from_secs(1),
        freeze: true,
        seal: true,
    });
    assert!(broker.freeze_export(1).unwrap());
    assert_eq!(
        broker.export_next().unwrap().unwrap().0,
        Change::Remove(old.key)
    );
    broker.export_sent();
    assert_eq!(
        broker.export_next().unwrap().unwrap().0,
        Change::Install(new)
    );
    broker.finish_export(false);
}
