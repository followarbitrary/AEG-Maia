use super::*;
use crate::platform::Channel;

fn replacement() -> (UdpChannel, Link) {
    let (worker, master) = Channel::pair().unwrap();
    (
        UdpChannel::new(worker, 0),
        Link::new(UdpChannel::new(master, 0)),
    )
}

#[test]
fn accepted_without_receipt_survives_a_second_lost_pipe() {
    let f = fixture();
    let (mut rt, peer, poller) = driver(f.service);
    rt.role = Role::Live;
    rt.link.book = journal::Book::sender(1, 8);
    rt.services[0].pending.insert(f.meta.key.1);
    rt.link.mutation(
        Msg::Register(f.meta),
        Some(&rt.services[0].records[&f.meta.key.1].socket),
        now_ms() + 1000,
    );
    drop(peer);
    assert!(rt.step(&poller).is_err());
    assert_eq!(rt.lost(&poller), Some(0));
    assert!(!rt.prompt());
    let (channel, peer) = replacement();
    rt.relink(channel, 1, 1, &poller).unwrap();
    assert!(rt.services[0].pending.is_empty());
    assert!(rt.link.book.entries.is_empty());
    drop(peer);
    assert!(rt.step(&poller).is_err());
    assert_eq!(rt.lost(&poller), Some(1));
    let (channel, mut peer) = replacement();
    rt.relink(channel, 2, 1, &poller).unwrap();
    rt.step(&poller).unwrap();
    assert_eq!(
        peer.recv().unwrap().unwrap().0,
        Msg::Reconciled {
            epoch: 2,
            issued: 1
        }
    );
    assert!(peer.recv().unwrap().is_none());
    f.backend.send_to(b"late", f.meta.source).unwrap();
    rt.step(&poller).unwrap();
    assert_idle(&f.client);
    peer.control(Msg::Serve);
    peer.flush().unwrap();
    rt.step(&poller).unwrap();
    let mut buf = [0; 8];
    assert_eq!(f.client.recv(&mut buf).unwrap(), 4);
    assert_eq!(&buf[..4], b"late");
}

#[test]
fn expired_unconfirmed_entry_is_resolved_without_sending_a_credential() {
    let f = fixture();
    let (mut rt, _peer, poller) = driver(f.service);
    rt.role = Role::Live;
    rt.link.book = journal::Book::sender(1, 8);
    rt.link.mutation(
        Msg::Register(f.meta),
        Some(&rt.services[0].records[&f.meta.key.1].socket),
        1,
    );
    let (channel, mut peer) = replacement();
    peer.book = journal::Book::receiver(1);
    peer.book.rotate(1, 0).unwrap();
    rt.relink(channel, 1, 0, &poller).unwrap();
    rt.step(&poller).unwrap();
    assert!(matches!(peer.recv().unwrap(),Some((Msg::Resolve(meta),None)) if meta==f.meta));
    peer.book.applied();
    assert_eq!(
        peer.recv().unwrap().unwrap().0,
        Msg::Reconciled {
            epoch: 1,
            issued: 1
        }
    );
    assert_idle(&f.backend);
}

#[test]
fn replay_moves_the_cursor_only_over_confirmed_batches() {
    let f = fixture();
    let (mut rt, _peer, poller) = driver(f.service);
    rt.role = Role::Live;
    rt.link.book = journal::Book::sender(1, 3 * BATCH);
    for id in 1..=(BATCH * 2 + 1) as u64 {
        rt.link.mutation(Msg::Release((f.meta.key.0, id)), None, 1);
    }
    let (channel, mut peer) = replacement();
    peer.book = journal::Book::receiver(1);
    peer.book.rotate(1, 0).unwrap();
    rt.relink(channel, 1, 0, &poller).unwrap();
    for _ in 0..3 {
        rt.step(&poller).unwrap();
        while let Some((msg, fd)) = peer.recv().unwrap() {
            assert!(fd.is_none());
            match msg {
                Msg::Release((_, id)) => {
                    peer.book.applied();
                    assert_eq!(id, peer.book.processed);
                }
                Msg::Reconciled { epoch, issued } => {
                    assert_eq!((epoch, issued), (1, (BATCH * 2 + 1) as u64));
                }
                _ => panic!("unexpected {msg:?}"),
            }
        }
        peer.flush().unwrap();
    }
    rt.step(&poller).unwrap();
    assert_eq!(rt.link.book.processed, (2 * BATCH + 1) as u64);
    assert!(rt.link.book.entries.is_empty());
    assert!(rt.replay.is_none());
}

#[test]
fn stale_partition_commands_and_early_grants_do_not_enable_the_listener() {
    let f = fixture();
    let (mut rt, mut peer, poller) = driver(f.service);
    rt.role = Role::Live;
    let p = Partition {
        addr: f.meta.key.0,
        q: 0,
        access: 1,
        attempt: 2,
    };
    peer.control(Msg::Partition(p, RepairStep::Stop));
    peer.flush().unwrap();
    rt.step(&poller).unwrap();
    assert!(rt.services[0].stopped(0));
    assert_eq!(
        peer.recv().unwrap().unwrap().0,
        Msg::Partition(p, RepairStep::Stopped(1))
    );
    for (part, step) in [
        (p, RepairStep::Grant),
        (Partition { attempt: 3, ..p }, RepairStep::Seal(1)),
        (p, RepairStep::Seal(0)),
    ] {
        assert!(
            rt.services[0]
                .partition(&mut rt.link, part, step, &poller)
                .is_err()
        );
        assert!(rt.services[0].stopped(0));
    }
}

#[test]
fn a_held_listener_cannot_confirm_rollback_without_a_real_probe() {
    let f = fixture();
    let (mut rt, mut peer, poller) = driver(f.service);
    rt.role = Role::Paused(2);
    let now = now_ms();
    rt.services[0].held = Some(Held {
        admission: Admission {
            partition: 0,
            client: f.meta.client,
            local: f.meta.local,
            backend: f.meta.backend,
            len: 0,
            at: now,
        },
        packet: Box::default(),
        retry_at: now + 5000,
        deadline: now + 10000,
        forwarded: false,
    });
    peer.control(Msg::Resume(2));
    peer.flush().unwrap();
    assert!(!rt.step(&poller).unwrap());
    assert!(matches!(
        peer.recv().unwrap(),
        Some((Msg::Reading { .. }, None))
    ));
    assert!(peer.recv().unwrap().is_none());
    rt.services[0].held = None;
    rt.step(&poller).unwrap();
    assert!(matches!(
        peer.recv().unwrap(),
        Some((Msg::Covered { .. }, None))
    ));
    assert_eq!(peer.recv().unwrap().unwrap().0, Msg::Resumed(2));
}

#[test]
fn slow_partition_work_can_cancel_before_removing_any_socket() {
    let f = fixture();
    let (mut rt, mut peer, poller) = driver(f.service);
    rt.role = Role::Live;
    let p = Partition {
        addr: f.meta.key.0,
        q: 0,
        access: 1,
        attempt: 2,
    };
    // Simulate a claim waiting on the broker. A bounded local drain
    // should not need to tear down all the other partitions.
    let s = &mut rt.services[0];
    s.pending.insert(f.meta.key.1);
    s.partition(&mut rt.link, p, RepairStep::Stop, &poller)
        .unwrap();
    s.progress_partition(&mut rt.link, now_ms() + 6000, &poller)
        .unwrap();
    rt.link.flush().unwrap();
    assert_eq!(
        peer.recv().unwrap().unwrap().0,
        Msg::Partition(p, RepairStep::Cancelled)
    );
    assert!(s.cut.is_none());
    assert!(s.records.contains_key(&f.meta.key.1));
    assert!(s.pending.contains(&f.meta.key.1));
}
