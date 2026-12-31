use super::*;
use crate::process::udp::store::{Kind, LeaseMsg};

#[test]
fn candidate_cannot_serve_without_its_confirmed_minimum() {
    let mut f = fixture();
    f.service.store.plan.lease_min_per_pool = Some(1);
    let (mut runtime, _, _) = driver(f.service);
    assert!(runtime.standby_leases(true).is_err());
    let batch = runtime.services[0]
        .store
        .reserve(Kind::Candidate, 1, 1, &[(0, 1)])
        .unwrap();
    runtime
        .handle_lease(LeaseMsg::Offer {
            addr: f.meta.key.0,
            batch: batch.clone(),
        })
        .unwrap();
    runtime.standby_leases(false).unwrap();
    batch.retract(&runtime.services[0].store);
    assert!(runtime.standby_leases(true).is_err());
}

#[test]
fn protected_shortfall_preserves_the_selected_backend_and_whole_datagram() {
    let f = fixture();
    let (mut runtime, mut master, poller) = driver(f.service);
    runtime.role = Role::Live;
    runtime
        .handle_lease(LeaseMsg::Guard {
            access: 1,
            attempt: 3,
        })
        .unwrap();
    let s = &mut runtime.services[0];
    let batch = s.store.reserve(Kind::Tail, 1, 3, &[(0, 1)]).unwrap();
    let another = UdpSocket::bind("127.0.0.1:0").unwrap();
    let admission = Admission {
        partition: 0,
        client: another.local_addr().unwrap(),
        local: f.meta.local,
        backend: f.meta.backend,
        len: 5,
        at: now_ms(),
    };
    s.packet[..5].copy_from_slice(b"hello");
    assert!(!s.start(&mut runtime.link, &admission));
    s.protect_admission(&mut runtime.link, admission, false);
    s.packet[..5].fill(0);
    runtime.step(&poller).unwrap();
    assert!(matches!(
        master.recv().unwrap(),
        Some((Msg::Lease(LeaseMsg::Guarded { attempt: 3, .. }), _))
    ));
    assert!(matches!(
        master.recv().unwrap(),
        Some((Msg::Lease(LeaseMsg::Short { attempt: 3, .. }), _))
    ));
    assert_idle(&f.backend);
    batch.retract(&runtime.services[0].store);
    runtime
        .handle_lease(LeaseMsg::Cancel {
            access: 1,
            attempt: 3,
        })
        .unwrap();
    runtime.step(&poller).unwrap();
    let mut bytes = [0; 5];
    assert_eq!(f.backend.recv_from(&mut bytes).unwrap().0, 5);
    assert_eq!(&bytes, b"hello");
    assert!(runtime.services[0].held.is_none());
    assert_eq!(runtime.services[0].store.losses(), 0);
    assert_idle(&f.backend);
}

#[test]
fn a_protected_tail_cannot_borrow_from_ordinary_free_endpoints() {
    let f = fixture();
    let (mut runtime, _, _) = driver(f.service);
    runtime.role = Role::Live;
    assert!(runtime.arm_tail(7).unwrap());
    let s = &mut runtime.services[0];
    let admission = Admission {
        partition: 0,
        client: f.meta.client,
        local: f.meta.local,
        backend: f.meta.backend,
        len: 0,
        at: now_ms(),
    };
    assert!(s.create_with_lease(&admission, now_ms()).is_none());
    assert!(s.store.create(f.meta.backend, 1, now_ms()).is_some());
}
