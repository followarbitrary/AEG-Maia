use super::*;
use std::sync::Arc;

const PLAN: Plan = Plan {
    max_receivers: 2,
    partitions: 4,
    descriptors: 3,
    blocks: [2, 2, 2],
};

struct Fixture {
    plan: Plan,
    mapping: Option<Region>,
    deletions: Option<Region>,
    local_deletions: Arc<[AtomicU64]>,
    #[cfg(not(any(target_os = "linux", windows)))]
    local: [Arc<[AtomicU64]>; 2],
}

impl Fixture {
    fn new(plan: Plan) -> Self {
        let zones = [
            plan.zone("test-forward").unwrap(),
            ZoneSpec::atomic("keys", (17 + 1025) * 8),
        ];
        #[cfg(any(target_os = "linux", windows))]
        let (mapping, deletions) = {
            use crate::memory::SharedMemory;
            let size = SharedMemory::minimum_zone_bytes(&zones).unwrap();
            let shared = Arc::new(SharedMemory::create_with_zones(size, &zones).unwrap());
            (
                Some(shared.region("test-forward").unwrap()),
                Some(shared.region("keys").unwrap()),
            )
        };
        #[cfg(not(any(target_os = "linux", windows)))]
        let (mapping, deletions) = (None, None);
        Self {
            plan,
            mapping,
            deletions,
            local_deletions: (0..1025).map(|_| AtomicU64::new(0)).collect(),
            #[cfg(not(any(target_os = "linux", windows)))]
            local: std::array::from_fn(|_| {
                (0..zones[0].bytes / 8).map(|_| AtomicU64::new(0)).collect()
            }),
        }
    }

    fn bank(&self, bank: usize) -> Bank {
        if let Some(region) = &self.mapping {
            return Bank::Mapped(region.clone(), bank);
        }
        #[cfg(not(any(target_os = "linux", windows)))]
        return Bank::Local(self.local[bank].clone());
        #[cfg(any(target_os = "linux", windows))]
        unreachable!()
    }

    fn open(&self, bank: usize, generation: u64, r: usize, access: u64) -> io::Result<Forward> {
        let worker = self.install(bank, generation, r, access)?;
        worker.activate()?;
        Ok(worker)
    }

    fn install(&self, bank: usize, generation: u64, r: usize, access: u64) -> io::Result<Forward> {
        if let Some(region) = &self.mapping {
            return self
                .plan
                .attach(region.clone(), generation, 2, 0, r, access, bank);
        }
        Layout::new(self.plan)?.install(
            self.bank(bank),
            generation,
            Roster::new(self.plan, 2, 0)?,
            r,
            access,
        )
    }

    fn reset(&self, bank: usize) -> io::Result<()> {
        if let Some(region) = &self.mapping {
            return self.plan.reset(region, bank);
        }
        Layout::new(self.plan)?.reset(self.bank(bank).words()?)
    }

    fn replace(&self, reader: usize, access: u64) -> io::Result<()> {
        if let Some(region) = &self.mapping {
            return self.plan.reset_member(region, 0, reader, access);
        }
        Layout::new(self.plan)?.reset_member(self.bank(0).words()?, reader, access)
    }
}

fn example(sequence: u64) -> Packet {
    Packet {
        peer: "127.0.0.1:57234".parse().unwrap(),
        local: std::net::SocketAddrV6::new("fe80::a".parse().unwrap(), 1234, 13, 23).into(),
        interface: 23,
        sequence,
        received_ms: 9000,
        delete_seq: 81,
        route_sample: 819,
    }
}

#[test]
fn fixed_geometry_and_minimum_reserves() {
    let plan = Plan {
        max_receivers: 8,
        partitions: 8,
        descriptors: 160,
        blocks: [160, 16, 7],
    };
    let zone = plan.zone("udp").unwrap();
    assert_eq!(zone.shards, 2);
    assert_eq!(
        zone.bytes,
        (8 + 16 + 8 * 8 + 8) * 8
            + 8 * (160 * 2064 + 16 * 8208 + 7 * 65552)
            + 56 * (256 + 160 * 192)
    );
    assert!(
        Plan {
            blocks: [160, 16, 6],
            ..plan
        }
        .zone("short")
        .is_err()
    );
    assert!(
        Plan {
            max_receivers: 0,
            ..plan
        }
        .zone("zero")
        .is_err()
    );
    assert!(
        Plan {
            descriptors: usize::MAX,
            ..plan
        }
        .zone("overflow")
        .is_err()
    );
    let layout = Layout::new(plan).unwrap();
    let words: Vec<_> = (0..layout.words).map(|_| AtomicU64::new(0)).collect();
    for w in 1..=8 {
        for base in 0..w {
            let roster = Roster::new(plan, w, base).unwrap();
            let mut starts = std::collections::HashSet::new();
            for q in 0..8 {
                for r in 0..w {
                    if r != roster.owner(q) {
                        assert!(starts.insert(layout.ring(&words, roster, r, q).as_ptr()));
                    }
                }
            }
            assert_eq!(starts.len(), 8 * (w - 1));
        }
    }
}

#[test]
fn exact_datagrams_and_ancillary_identity() {
    let f = Fixture::new(PLAN);
    let mut rx = f.open(0, 1, 0, 11).unwrap();
    let mut tx = f.open(0, 1, 1, 12).unwrap();
    let bytes: Vec<_> = (0..=65536).map(|i| (i % 251) as u8).collect();
    let mut dst = vec![0xaa; 65537];
    for n in [0, 1, 7, 8, 11, 2048, 2049, 8192, 8193, 65507, 65536] {
        let p = example(n as u64);
        assert!(tx.try_send(0, 11, &p, &bytes[..n]).unwrap());
        assert!(rx.has_pending().unwrap());
        if n > 0 {
            assert!(rx.try_recv(1, 12, 0, &mut dst[..n - 1]).is_err());
        }
        dst[n] = 0xaa;
        let (ticket, packet, len) = rx.try_recv(1, 12, 0, &mut dst).unwrap().unwrap();
        assert_eq!(packet, p);
        assert_eq!(len, n);
        assert_eq!(&dst[..len], &bytes[..n]);
        assert_eq!(dst[n], 0xaa);
        assert!(rx.try_recv(1, 12, 0, &mut dst).unwrap().is_none());
        assert!(!tx.is_drained().unwrap());
        assert!(!rx.is_drained().unwrap());
        rx.settle(ticket).unwrap();
        assert!(rx.settle(ticket).is_err());
        assert!(tx.is_drained().unwrap() && rx.is_drained().unwrap());
    }
    assert!(tx.try_send(0, 11, &example(1), &bytes).is_err());
}

#[test]
fn completion_hole_and_slow_owner_do_not_block_sibling_q() {
    let f = Fixture::new(PLAN);
    let mut rx = f.open(0, 1, 0, 11).unwrap();
    let mut tx = f.open(0, 1, 1, 12).unwrap();
    let mut dst = [0; 1];
    let mut tickets = vec![];
    for n in 0..3 {
        assert!(tx.try_send(2, 11, &example(n), b"x").unwrap());
        let (ticket, _, _) = rx.try_recv(1, 12, 2, &mut dst).unwrap().unwrap();
        tickets.push(ticket);
    }
    rx.settle(tickets[2]).unwrap();
    rx.settle(tickets[1]).unwrap();
    assert!(rx.settle(tickets[2]).is_err());
    assert!(!tx.try_send(2, 11, &example(3), b"x").unwrap());
    for n in 0..20 {
        assert!(tx.try_send(0, 11, &example(n), b"x").unwrap());
        let (ticket, packet, _) = rx.try_recv(1, 12, 0, &mut dst).unwrap().unwrap();
        assert_eq!(packet.sequence, n);
        rx.settle(ticket).unwrap();
    }
    rx.settle(tickets[0]).unwrap();
    assert!(tx.is_drained().unwrap());
    assert!(tx.try_send(2, 11, &example(4), b"x").unwrap());
    assert!(!tx.try_send(2, 11, &example(5), b"x").unwrap());
    assert!(tx.try_send(0, 11, &example(6), b"y").unwrap());
    assert!(rx.try_recv(1, 12, 0, &mut dst).unwrap().is_some());
    assert_eq!(dst, *b"y");
}

#[test]
fn stale_slot_and_reused_bank_cannot_complete_new_work() {
    let f = Fixture::new(PLAN);
    let mut rx = f.open(0, 1, 0, 11).unwrap();
    let mut tx = f.open(0, 1, 1, 12).unwrap();
    let mut other = f.open(1, 2, 1, 13).unwrap();
    assert!(f.open(0, 1, 0, 11).is_err());
    assert!(f.open(0, 2, 1, 14).is_err());
    assert!(tx.try_send(0, 11, &example(1), b"a").unwrap());
    let (old, _, _) = rx.try_recv(1, 12, 0, &mut [0]).unwrap().unwrap();
    assert!(f.replace(0, 9).is_err());
    f.replace(0, 11).unwrap();
    assert!(rx.settle(old).is_err());
    assert_eq!(tx.access(0).unwrap(), None);
    assert!(f.open(0, 1, 0, 11).is_err());
    let mut replacement = f.open(0, 1, 0, 15).unwrap();
    assert!(!tx.try_send(0, 11, &example(2), b"x").unwrap());
    assert!(tx.try_send(0, 15, &example(3), b"b").unwrap());
    let (new, packet, _) = replacement.try_recv(1, 12, 0, &mut [0]).unwrap().unwrap();
    assert_eq!(packet.sequence, 3);
    assert!(replacement.settle(old).is_err());
    replacement.settle(new).unwrap();
    assert!(tx.try_send(0, 15, &example(4), b"c").unwrap());
    f.replace(1, 12).unwrap();
    let mut restarted = f.open(0, 1, 1, 16).unwrap();
    assert!(tx.try_send(0, 15, &example(5), b"d").is_err());
    assert!(!replacement.has_pending().unwrap());
    assert!(restarted.try_send(0, 15, &example(6), b"e").unwrap());
    assert!(replacement.try_recv(1, 12, 0, &mut [0]).unwrap().is_none());
    let (ticket, p, _) = replacement.try_recv(1, 16, 0, &mut [0]).unwrap().unwrap();
    assert_eq!(p.sequence, 6);
    replacement.settle(ticket).unwrap();
    assert!(restarted.is_drained().unwrap());
    f.reset(0).unwrap();
    assert!(f.open(0, 3, 0, 15).is_ok());
    assert!(replacement.has_pending().is_err());
    assert!(other.is_drained().unwrap());
}

#[test]
fn threaded_shared_mapping_preserves_fifo_over_many_wraps() {
    let f = Fixture::new(PLAN);
    let mut tx = f.open(0, 1, 1, 2).unwrap();
    let mut rx = f.open(0, 1, 0, 1).unwrap();
    let end = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let producer = std::thread::spawn(move || {
        for n in 1..=4096u64 {
            while !tx.try_send(0, 1, &example(n), &n.to_le_bytes()).unwrap() {
                assert!(std::time::Instant::now() < end);
                std::thread::yield_now();
            }
        }
        tx
    });
    for n in 1..=4096u64 {
        let mut dst = [0; 8];
        loop {
            if let Some((ticket, packet, 8)) = rx.try_recv(1, 2, 0, &mut dst).unwrap() {
                assert_eq!(packet, example(n));
                assert_eq!(u64::from_le_bytes(dst), n);
                rx.settle(ticket).unwrap();
                break;
            }
            assert!(std::time::Instant::now() < end);
            std::thread::yield_now();
        }
    }
    assert!(producer.join().unwrap().is_drained().unwrap());
}

use crate::net::udp::{
    ManagedUdp,
    route::{Deletions, Router},
};

impl Fixture {
    fn router(&self, reader: usize, access: u64) -> Router {
        let mut router = self.standby(reader, access);
        router.activate().unwrap();
        router
    }

    fn standby(&self, reader: usize, access: u64) -> Router {
        self.standby_bank(reader, access, 0)
    }

    fn standby_bank(&self, reader: usize, access: u64, bank: usize) -> Router {
        self.standby_workers(reader, access, bank, 1 + bank as u64, 2)
    }

    fn standby_workers(
        &self,
        reader: usize,
        access: u64,
        bank: usize,
        generation: u64,
        workers: usize,
    ) -> Router {
        let p = ManagedUdp {
            max_receivers: self.plan.max_receivers,
            owner_partitions: self.plan.partitions,
            forward_descriptors_per_lane: self.plan.descriptors,
            blocks_per_receiver: self.plan.blocks,
            ..ManagedUdp::default()
        };
        if let Some(region) = &self.mapping {
            Router::new(
                &p,
                region.clone(),
                generation,
                workers,
                reader,
                access,
                bank,
                (self.deletions.clone().unwrap(), 17),
            )
            .unwrap()
        } else {
            Router::installed(
                Layout::new(self.plan)
                    .unwrap()
                    .install(
                        self.bank(bank),
                        generation,
                        Roster::new(self.plan, workers, 0).unwrap(),
                        reader,
                        access,
                    )
                    .unwrap(),
                123,
                reader,
                workers,
                self.plan.partitions,
                Deletions::Local(self.local_deletions.clone()),
            )
        }
    }
}

fn first_remote(tx: &mut Router, local: SocketAddr) -> SocketAddr {
    for port in 1024..2048 {
        let peer = SocketAddr::from(([127, 0, 0, 1], port));
        tx.sample().unwrap();
        if tx.route(peer, local, b"A", 10).unwrap().is_none() {
            assert_eq!(tx.drops(), 0);
            return peer;
        }
    }
    panic!("no remote partition")
}

#[test]
fn rollback_tail_keeps_its_credit_without_stalling_other_partitions() {
    let f = Fixture::new(PLAN);
    let mut tx = f.router(1, 12);
    let mut rx = f.router(0, 11);
    let local = SocketAddr::from(([127, 0, 0, 1], 443));
    let peer = first_remote(&mut tx, local);
    let q = rx.key(peer, local).0;
    let other = (1024..2048)
        .map(|port| SocketAddr::from(([127, 0, 0, 1], port)))
        .find(|p| rx.key(*p, local).0 == q ^ 2)
        .unwrap();
    let mut dst = [0; 1];
    rx.recv(&mut dst, 10).unwrap().unwrap();
    rx.defer().unwrap();
    assert!(rx.deferred_active().unwrap());
    assert!(!rx.drained().unwrap());
    for _ in 0..12 {
        tx.sample().unwrap();
        tx.route(other, local, b"B", 11).unwrap();
        assert_eq!(rx.recv(&mut dst, 11).unwrap().unwrap().0, q ^ 2);
        rx.settle().unwrap();
    }
    assert!(!rx.drained().unwrap());
    rx.finish_deferred().unwrap();
    assert!(rx.drained().unwrap());
    assert!(rx.finish_deferred().is_err());
}

#[test]
fn router_preserves_fifo_and_tail_until_dispatch_settles() {
    let f = Fixture::new(PLAN);
    let mut tx = f.router(1, 12);
    let mut rx = f.router(0, 11);
    let local = SocketAddr::from(([127, 0, 0, 1], 443));
    let peer = first_remote(&mut tx, local);
    for byte in b'B'..=b'J' {
        tx.sample().unwrap();
        assert!(tx.route(peer, local, &[byte], 10).unwrap().is_none());
    }
    // One reserved block, eight privately staged items, one refused.
    assert_eq!(tx.drops(), 1);
    assert!(!tx.flushed(20).unwrap());
    for byte in b'A'..=b'I' {
        let mut dst = [0; 1];
        let (q, p, l, n) = rx.recv(&mut dst, 20).unwrap().unwrap();
        assert_eq!((q % 2, p, l, n, dst), (0, peer, local, 1, [byte]));
        assert!(!rx.drained().unwrap());
        assert!(rx.recv(&mut dst, 20).is_err());
        rx.settle().unwrap();
        assert!(rx.settle().is_err());
        assert_eq!(tx.flushed(20).unwrap(), byte >= b'H');
    }
    assert_eq!(tx.drops(), 1);
    assert!(tx.drained().unwrap() && rx.drained().unwrap());
    tx.resume();
    tx.sample().unwrap();
    tx.route(peer, local, b"next", 21).unwrap();
    tx.route(peer, local, b"timeout", 21).unwrap();
    assert!(tx.recv(&mut [0; 8], 24).unwrap().is_none());
    assert_eq!(tx.drops(), 2);
}

#[test]
fn slot_reset_waits_for_dispatch_and_rejects_pre_receive_samples() {
    let f = Fixture::new(PLAN);
    let mut tx = f.router(1, 12);
    let mut rx = f.router(0, 11);
    let local = SocketAddr::from(([127, 0, 0, 1], 9123));
    let peer = first_remote(&mut tx, local);
    assert!(rx.recv(&mut [0; 1], 10).unwrap().is_some());
    assert_eq!(
        f.replace(1, 12).unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    rx.settle().unwrap();
    f.replace(1, 12).unwrap();
    f.replace(1, 12).unwrap();
    let mut tx = f.router(1, 13);
    tx.sample().unwrap();
    f.replace(0, 11).unwrap();
    let mut rx = f.router(0, 14);
    tx.route(peer, local, b"old", 11).unwrap();
    assert_eq!(tx.drops(), 1);
    assert!(rx.recv(&mut [0; 3], 11).unwrap().is_none());
    tx.sample().unwrap();
    tx.route(peer, local, b"new", 12).unwrap();
    let mut dst = [0; 3];
    assert!(rx.recv(&mut dst, 12).unwrap().is_some());
    assert_eq!(&dst, b"new");
    rx.settle().unwrap();
    assert!(tx.drained().unwrap());
}

#[test]
fn installing_a_replacement_does_not_publish_a_route_before_grant() {
    let f = Fixture::new(PLAN);
    let mut tx = f.router(1, 12);
    let mut old = f.router(0, 11);
    let local = SocketAddr::from(([127, 0, 0, 1], 5021));
    let peer = first_remote(&mut tx, local);
    f.replace(0, 11).unwrap();
    let mut rx = f.standby(0, 13);
    assert!(old.activate().is_err());
    tx.sample().unwrap();
    tx.route(peer, local, b"a", 11).unwrap();
    tx.sample().unwrap();
    rx.activate().unwrap();
    rx.activate().unwrap();
    tx.route(peer, local, b"b", 12).unwrap();
    assert_eq!(tx.drops(), 2);
    assert!(rx.recv(&mut [0], 12).unwrap().is_none());
    tx.sample().unwrap();
    tx.route(peer, local, b"c", 12).unwrap();
    let mut dst = [0];
    assert!(rx.recv(&mut dst, 12).unwrap().is_some());
    assert_eq!(&dst, b"c");
    rx.settle().unwrap();
    assert!(tx.drained().unwrap());
}

#[test]
fn deletion_rejects_local_staged_and_published_work_without_retagging() {
    let f = Fixture::new(PLAN);
    let mut tx = f.router(1, 12);
    let mut rx = f.router(0, 11);
    let local = SocketAddr::from(([127, 0, 0, 1], 9888));
    let peer = first_remote(&mut tx, local);
    tx.sample().unwrap();
    tx.route(peer, local, b"B", 10).unwrap(); // staged behind A's occupied block
    rx.sample().unwrap();
    rx.deleted(peer, local).unwrap();
    assert_eq!(rx.route(peer, local, b"C", 11).unwrap(), None);
    assert!(rx.recv(&mut [0], 11).unwrap().is_none());
    assert_eq!(rx.drops(), 2);
    assert!(tx.flushed(11).unwrap());
    assert_eq!(tx.drops(), 1);
    assert!(tx.drained().unwrap() && rx.drained().unwrap());
    tx.resume();
    tx.sample().unwrap();
    tx.route(peer, local, b"D", 11).unwrap();
    let mut dst = [0];
    assert!(rx.recv(&mut dst, 11).unwrap().is_some());
    assert_eq!(&dst, b"D");
    rx.settle().unwrap();
    rx.sample().unwrap();
    assert!(rx.route(peer, local, b"E", 11).unwrap().is_some());
}

#[test]
fn deletion_floors_are_shared_across_banks_and_outlive_reset() {
    let f = Fixture::new(PLAN);
    let mut old = f.router(0, 11);
    let mut new = f.standby_bank(0, 15, 1);
    new.activate().unwrap();
    let local = SocketAddr::from(([127, 0, 0, 1], 5321));
    let mut tx = f.router(1, 12);
    let peer = first_remote(&mut tx, local);
    old.recv(&mut [0], 10).unwrap().unwrap();
    old.settle().unwrap();
    new.sample().unwrap();
    old.deleted(peer, local).unwrap();
    f.reset(0).unwrap();
    assert!(new.route(peer, local, b"past", 100).unwrap().is_none());
    assert_eq!(new.drops(), 1);
    new.sample().unwrap();
    assert!(new.route(peer, local, b"fresh", 101).unwrap().is_some());
    assert!(old.activate().is_err());
}

#[test]
fn bucket_collision_rejects_only_older_samples_in_the_affected_bucket() {
    let f = Fixture::new(PLAN);
    let mut routers = [f.router(0, 11), f.router(1, 12)];
    let local = SocketAddr::from(([127, 0, 0, 1], 7111));
    let mut seen = std::collections::HashMap::new();
    // Two owners times 1,024 buckets. The bound guarantees a collision.
    for port in 1..=2049 {
        let peer = SocketAddr::from(([127, 0, 0, 1], port));
        let (q, bucket) = routers[0].key(peer, local);
        if let Some(other) = seen.insert((q % 2, bucket), peer) {
            let router = &mut routers[q % 2];
            let unrelated = (3000..=65535u16)
                .map(|p| SocketAddr::from(([127, 0, 0, 1], p)))
                .find(|p| {
                    let (owner, other) = router.key(*p, local);
                    owner % 2 == q % 2 && other != bucket
                })
                .unwrap();
            router.sample().unwrap();
            router.deleted(other, local).unwrap();
            assert!(router.route(peer, local, b"old", 10).unwrap().is_none());
            assert!(router.route(unrelated, local, b"ok", 10).unwrap().is_some());
            assert_eq!(router.drops(), 1);
            router.sample().unwrap();
            assert!(router.route(peer, local, b"new", 11).unwrap().is_some());
            return;
        }
    }
    unreachable!();
}

#[test]
fn master_grant_only_opens_the_installed_owner() {
    let f = Fixture::new(PLAN);
    let mut tx = f.router(1, 12);
    let mut rx = f.standby(0, 11);
    let grant = |r, access| {
        if let Some(region) = &f.mapping {
            return f.plan.activate_member(region, 0, r, access);
        }
        Layout::new(f.plan)?.activate_member(f.bank(0).words()?, r, access)
    };
    assert!(grant(0, 0).is_err());
    assert!(grant(0, 12).is_err());
    assert!(grant(2, 12).is_err());
    let local = SocketAddr::from(([127, 0, 0, 1], 9000));
    let peer = (1000..1100)
        .map(|port| SocketAddr::from(([127, 0, 0, 1], port)))
        .find(|&peer| rx.owns(tx.key(peer, local).0, peer, local))
        .unwrap();
    assert!(!rx.owns(PLAN.partitions, peer, local));
    tx.sample().unwrap();
    grant(0, 11).unwrap();
    grant(0, 11).unwrap();
    tx.route(peer, local, b"old", 10).unwrap();
    assert_eq!(tx.drops(), 1);
    tx.sample().unwrap();
    tx.route(peer, local, b"new", 11).unwrap();
    let mut dst = [0; 3];
    assert!(rx.recv(&mut dst, 11).unwrap().is_some());
    assert_eq!(&dst, b"new");
    rx.settle().unwrap();
    f.replace(0, 11).unwrap();
    assert!(grant(0, 11).is_err());
}

#[test]
fn returned_credits_drain_a_burst_in_one_poll() {
    let f = Fixture::new(Plan {
        descriptors: 8,
        blocks: [9, 2, 2],
        ..PLAN
    });
    let mut tx = f.router(1, 12);
    let mut rx = f.router(0, 11);
    let local = SocketAddr::from(([127, 0, 0, 1], 4040));
    let peer = first_remote(&mut tx, local);
    for byte in b'B'..=b'P' {
        tx.sample().unwrap();
        tx.route(peer, local, &[byte], 10).unwrap();
    }
    for byte in b'A'..=b'H' {
        let mut dst = [0; 1];
        assert!(rx.recv(&mut dst, 10).unwrap().is_some());
        assert_eq!(dst, [byte]);
        rx.settle().unwrap();
    }
    // No inbound traffic on the sender. All eight credits are now free.
    assert!(tx.recv(&mut [0; 1], 11).unwrap().is_none());
    assert!(tx.flushed(12).unwrap());
    for byte in b'I'..=b'P' {
        let mut dst = [0; 1];
        assert!(rx.recv(&mut dst, 12).unwrap().is_some());
        assert_eq!(dst, [byte]);
        rx.settle().unwrap();
    }
    assert_eq!(tx.drops(), 0);
    assert!(tx.drained().unwrap());
}

#[test]
fn stale_burst_cannot_hide_fresh_work_in_the_same_lane() {
    let f = Fixture::new(Plan {
        descriptors: 8,
        blocks: [9, 2, 2],
        ..PLAN
    });
    let mut tx = f.router(1, 12);
    let mut rx = f.router(0, 11);
    let local = SocketAddr::from(([127, 0, 0, 1], 4040));
    let peer = first_remote(&mut tx, local);
    tx.route(peer, local, b"B", 10).unwrap();
    rx.deleted(peer, local).unwrap();
    tx.sample().unwrap();
    tx.route(peer, local, b"C", 10).unwrap();
    let mut dst = [0; 1];
    assert!(rx.recv(&mut dst, 10).unwrap().is_some());
    assert_eq!(dst, [b'C']);
    rx.settle().unwrap();
    assert_eq!(rx.drops(), 2);
    assert!(tx.drained().unwrap());
}

#[test]
fn producer_loan_metadata_fits_in_four_bytes_per_descriptor() {
    assert!(size_of::<Option<Block>>() <= 4);
}

#[test]
fn notice_words_cover_every_direction_and_skip_local_owners() {
    let plan = Plan {
        max_receivers: 9,
        partitions: 143,
        descriptors: 1,
        blocks: [143; 3],
    };
    for workers in 2..=9 {
        for base in 0..workers {
            let roster = Roster::new(plan, workers, base).unwrap();
            for target in 0..workers {
                let lanes: Vec<_> = roster
                    .owned(target, plan.partitions)
                    .flat_map(|q| {
                        (0..workers)
                            .filter(move |&r| r != target)
                            .map(move |r| (r, q))
                    })
                    .collect();
                for group in lanes.chunks(64) {
                    for (index, &(r, q)) in group.iter().enumerate() {
                        assert_eq!(roster.notice(r, q), (group[0], 1u64 << index));
                    }
                }
            }
        }
    }
}

#[test]
fn missed_notification_is_recovered_by_cursor_check() {
    let f = Fixture::new(PLAN);
    let mut tx = f.router(1, 12);
    let mut rx = f.router(0, 11);
    let local = SocketAddr::from(([127, 0, 0, 1], 9090));
    assert!(rx.recv(&mut [0], 10).unwrap().is_none());
    let peer = first_remote(&mut tx, local);
    let bank = f.bank(0);
    let layout = Layout::new(PLAN).unwrap();
    let ring = layout.ring(
        bank.words().unwrap(),
        Roster::new(PLAN, 2, 0).unwrap(),
        1,
        0,
    );
    let q = tx.key(peer, local).0;
    assert_eq!(ring[NOTICES].swap(0, SeqCst), 1u64 << (q / 2));
    assert!(
        rx.signalled().unwrap(),
        "recheck cursors before sleeping, even in this same millisecond"
    );
    assert!(rx.recv(&mut [0], 10).unwrap().is_some());
    rx.settle().unwrap();
    assert!(tx.drained().unwrap());
}

fn three_worker_queue() -> (Fixture, Router, Forward, Forward, SocketAddr, SocketAddr) {
    let f = Fixture::new(Plan {
        max_receivers: 3,
        partitions: 3,
        descriptors: 8,
        blocks: [9, 2, 2],
    });
    let install = |r: usize| {
        let worker = Layout::new(f.plan)
            .unwrap()
            .install(
                f.bank(0),
                1,
                Roster::new(f.plan, 3, 0).unwrap(),
                r,
                11 + r as u64,
            )
            .unwrap();
        worker.activate().unwrap();
        worker
    };
    let rx = Router::installed(
        install(0),
        555,
        0,
        3,
        3,
        Deletions::Local(f.local_deletions.clone()),
    );
    let tx1 = install(1);
    let tx2 = install(2);
    let local = SocketAddr::from(([127, 0, 0, 1], 8090));
    let peer = (1000..1100)
        .map(|port| SocketAddr::from(([127, 0, 0, 1], port)))
        .find(|&peer| rx.owns(0, peer, local))
        .unwrap();
    (f, rx, tx1, tx2, peer, local)
}

#[test]
fn replacing_the_notice_ring_preserves_sibling_publications() {
    let (f, mut rx, tx1, mut tx2, peer, local) = three_worker_queue();
    let packet = Packet {
        peer,
        local,
        route_sample: 11,
        ..example(1)
    };
    assert!(tx2.try_send(0, 11, &packet, b"ok").unwrap());
    drop(tx1);
    f.replace(1, 12).unwrap();
    let mut data = [0; 2];
    // A frozen clock excludes a periodic cursor sweep.
    assert!(rx.recv(&mut data, 0).unwrap().is_some());
    assert_eq!(&data, b"ok");
    rx.settle().unwrap();
    assert!(tx2.is_drained().unwrap());
}

#[test]
fn simultaneous_publishers_share_notices_without_losing_wakeups() {
    const COUNT: u32 = 4096;
    let (_f, mut rx, tx1, tx2, peer, local) = three_worker_queue();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    let spawn = |mut tx: Forward, source: u8| {
        std::thread::spawn(move || {
            for sequence in 0..COUNT {
                let packet = Packet {
                    peer,
                    local,
                    route_sample: 11,
                    ..example(sequence as u64 + 1)
                };
                let mut bytes = [source; 5];
                bytes[1..].copy_from_slice(&sequence.to_le_bytes());
                while !tx.try_send(0, 11, &packet, &bytes).unwrap() {
                    assert!(std::time::Instant::now() < deadline);
                    std::thread::yield_now();
                }
            }
            tx
        })
    };
    let producers = [spawn(tx1, 0), spawn(tx2, 1)];
    let mut expected = [0; 2];
    let mut data = [0; 5];
    while expected != [COUNT; 2] {
        // Hints alone must suffice when the producer is running.
        if let Some((q, p, l, n)) = rx.recv(&mut data, 0).unwrap() {
            assert_eq!((q, p, l, n), (0, peer, local, 5));
            let source = data[0] as usize;
            assert_eq!(
                expected[source],
                u32::from_le_bytes(data[1..].try_into().unwrap())
            );
            expected[source] += 1;
            rx.settle().unwrap();
        } else {
            assert!(std::time::Instant::now() < deadline);
            std::thread::yield_now();
        }
    }
    for producer in producers {
        assert!(producer.join().unwrap().is_drained().unwrap());
    }
}

#[test]
fn stale_budget_preserves_a_bounded_continuation_without_busy_waiting() {
    let f = Fixture::new(Plan {
        descriptors: 40,
        blocks: [41, 2, 2],
        ..PLAN
    });
    let mut tx = f.router(1, 12);
    let mut rx = f.router(0, 11);
    let local = SocketAddr::from(([127, 0, 0, 1], 8033));
    let peer = first_remote(&mut tx, local);
    for _ in 1..32 {
        tx.route(peer, local, b"x", 10).unwrap();
    }
    rx.deleted(peer, local).unwrap();
    tx.sample().unwrap();
    tx.route(peer, local, b"y", 10).unwrap();
    let mut dst = [0];
    assert!(rx.recv(&mut dst, 10).unwrap().is_none());
    assert!(rx.needs_continuation());
    assert!(rx.recv(&mut dst, 10).unwrap().is_some());
    assert_eq!(dst, [b'y']);
    rx.settle().unwrap();
    assert!(!rx.needs_continuation());
    assert!(rx.recv(&mut dst, 10).unwrap().is_none());
    assert!(!rx.needs_continuation());
}

#[test]
fn preinstall_crash_retires_identity_before_the_first_roster() {
    let f = Fixture::new(PLAN);
    f.replace(0, 11).unwrap();
    assert!(f.install(0, 1, 0, 11).is_err());
    assert!(f.open(0, 1, 0, 12).is_ok());
}

#[test]
fn local_fast_path_requires_a_current_reception_grant() {
    let f = Fixture::new(PLAN);
    let mut rx = f.standby(0, 11);
    let local = SocketAddr::from(([127, 0, 0, 1], 8033));
    let peer = (1000..1100)
        .map(|port| SocketAddr::from(([127, 0, 0, 1], port)))
        .find(|&peer| rx.owns(rx.key(peer, local).0, peer, local))
        .unwrap();
    assert!(rx.route(peer, local, b"before", 0).is_err());
    rx.activate().unwrap();
    rx.sample().unwrap();
    assert!(rx.route(peer, local, b"live", 1).unwrap().is_some());
    f.replace(0, 11).unwrap();
    assert!(rx.route(peer, local, b"after", 2).is_err());
}

#[test]
fn repeated_bank_reuse_keeps_the_session_partition_across_owner_changes() {
    let f = Fixture::new(Plan {
        max_receivers: 8,
        partitions: 8,
        descriptors: 3,
        blocks: [7; 3],
    });
    let layout = Layout::new(f.plan).unwrap();
    let mut retired: [Option<Router>; 2] = [None, None];
    let local = SocketAddr::from(([127, 0, 0, 1], 7111));
    let mut client = None;
    for (round, workers) in [4, 8, 2, 4].into_iter().cycle().take(13).enumerate() {
        let bank = round % 2;
        f.reset(bank).unwrap();
        let generation = round as u64 + 1;
        let install = |reader: usize| {
            let access = generation * 10 + reader as u64;
            let router = f.standby_workers(reader, access, bank, generation, workers);
            layout
                .activate_member(f.bank(bank).words().unwrap(), reader, access)
                .unwrap();
            router
        };
        let mut tx = install(0);
        let mut rx = install(7 % workers);
        let peer = *client.get_or_insert_with(|| {
            (1000..1200)
                .map(|port| SocketAddr::from(([127, 0, 0, 1], port)))
                .find(|&peer| rx.owns(7, peer, local))
                .unwrap()
        });
        assert!(rx.owns(7, peer, local));
        if let Some(mut old) = retired[bank].take() {
            assert!(old.sample().is_err());
            assert!(old.activate().is_err());
        }
        let mut dst = [0; 8];
        assert!(rx.recv(&mut dst, 0).unwrap().is_none());
        tx.sample().unwrap();
        tx.route(peer, local, &generation.to_le_bytes(), 0).unwrap();
        assert_eq!(rx.recv(&mut dst, 0).unwrap(), Some((7, peer, local, 8)));
        assert_eq!(u64::from_le_bytes(dst), generation);
        rx.settle().unwrap();
        assert!(tx.flushed(0).unwrap() && tx.drained().unwrap() && rx.drained().unwrap());
        retired[bank] = Some(tx);
    }
}

#[test]
fn ipv4_interface_survives_staging_and_descriptor_transfer() {
    let f = Fixture::new(PLAN);
    let mut tx = f.router(1, 12);
    let mut rx = f.open(0, 1, 0, 11).unwrap();
    let local = SocketAddr::from(([127, 0, 0, 1], 7112));
    let peer = first_remote(&mut tx, local);
    let q = tx.key(peer, local).0;
    tx.sample().unwrap();
    tx.route_received(peer, local, 42, b"B", 10).unwrap();
    let (first, _, _) = rx.try_recv(1, 12, q, &mut [0]).unwrap().unwrap();
    rx.settle(first).unwrap();
    assert!(tx.flushed(11).unwrap());
    let (second, packet, _) = rx.try_recv(1, 12, q, &mut [0]).unwrap().unwrap();
    assert_eq!(packet.interface, 42);
    assert_eq!(packet.local, local);
    rx.settle(second).unwrap();
    assert!(tx.drained().unwrap());
}

#[test]
fn sleeping_after_first_block_does_not_lose_the_last_credit() {
    let f = Fixture::new(PLAN);
    let mut tx = f.router(1, 12);
    let _rx = f.router(0, 11);
    let local = SocketAddr::from(([127, 0, 0, 1], 443));
    let peer = first_remote(&mut tx, local);
    tx.route(peer, local, b"B", 10).unwrap();
    assert!(
        tx.needs_continuation(),
        "arm a waiter then recheck before sleeping"
    );
    assert!(tx.recv(&mut [0u8; 1], 10).unwrap().is_none());
    assert!(
        !tx.needs_continuation(),
        "a blocked lane alone must not spin"
    );
}

#[test]
fn worker_wakeup_coalesces_listeners_and_returns_payload_credit() {
    let a = Fixture::new(PLAN);
    let b = Fixture::new(PLAN);
    let mut tx = a.router(1, 12);
    let mut rx = a.router(0, 11);
    let mut alt_tx = b.router(1, 12);
    let mut alt_rx = b.router(0, 11);
    let sender = tx
        .forward
        .attach_wake(wake::bind(std::iter::empty()).unwrap())
        .unwrap();
    let target = rx
        .forward
        .attach_wake(wake::bind(std::iter::empty()).unwrap())
        .unwrap();
    alt_tx.forward.share_wake(&sender).unwrap();
    alt_rx.forward.share_wake(&target).unwrap();
    let local = SocketAddr::from(([127, 0, 0, 1], 443));
    target.arm().unwrap();
    assert!(target.armed().unwrap());
    let peer = first_remote(&mut tx, local);
    first_remote(&mut alt_tx, local);
    assert!(!target.armed().unwrap());
    let wait_hint = |wake: &wake::Wake| {
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        let socket = wake.watch(10).unwrap();
        loop {
            match socket.recv_from(&mut [0; 16]) {
                Ok((1, _)) => break,
                Err(e)
                    if e.kind() == io::ErrorKind::WouldBlock
                        && std::time::Instant::now() < deadline =>
                {
                    std::thread::yield_now()
                }
                result => panic!("unexpected wake result {result:?}"),
            }
        }
        assert_eq!(
            socket.recv_from(&mut [0; 16]).unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        wake.drain(10);
        wake.disarm().unwrap();
        assert_eq!(wake.errors(), (0, 0));
    };
    wait_hint(&target);
    assert_eq!(rx.lease_demand().unwrap().iter().sum::<usize>(), 1);
    // Loss of the datagram leaves both ready sets intact.
    assert!(rx.signalled().unwrap() && alt_rx.signalled().unwrap());
    tx.route(peer, local, b"B", 10).unwrap();
    assert!(tx.recv(&mut [0; 1], 10).unwrap().is_none());
    assert!(!tx.signalled().unwrap());
    sender.arm().unwrap();
    let mut buf = [0; 1];
    rx.recv(&mut buf, 10).unwrap().unwrap();
    assert_eq!(buf, [b'A']);
    assert_eq!(rx.lease_demand().unwrap().iter().sum::<usize>(), 0);
    assert!(
        !sender.armed().unwrap(),
        "returning a block wakes the source before settle"
    );
    rx.settle().unwrap();
    wait_hint(&sender);
    assert!(tx.signalled().unwrap());
    tx.recv(&mut [0; 1], 10).unwrap();
    rx.recv(&mut buf, 10).unwrap().unwrap();
    assert_eq!(buf, [b'B']);
    rx.settle().unwrap();
    assert!(!tx.signalled().unwrap());
}

#[test]
fn wake_authority_expires_with_reader_and_never_binds_a_source_pool() {
    let plan = crate::net::udp::ManagedUdp {
        source_port_first: 1024,
        source_port_last: 65535,
        ..Default::default()
    };
    assert_eq!(
        wake::bind([&plan].into_iter()).unwrap_err().kind(),
        io::ErrorKind::AddrNotAvailable
    );
    let f = Fixture::new(PLAN);
    let mut receiver = f.router(0, 11);
    let old = receiver
        .forward
        .attach_wake(wake::bind(std::iter::empty()).unwrap())
        .unwrap();
    old.arm().unwrap();
    f.replace(0, 11).unwrap();
    let mut receiver = f.router(0, 13);
    let new = receiver
        .forward
        .attach_wake(wake::bind(std::iter::empty()).unwrap())
        .unwrap();
    new.arm().unwrap();
    assert!(old.disarm().is_err());
    assert!(new.armed().unwrap());
    assert!(
        receiver
            .forward
            .attach_wake(wake::bind(std::iter::empty()).unwrap())
            .is_err()
    );
    assert!(new.armed().unwrap());
}

#[test]
fn listener_faults_are_isolated_and_truncations_accounted() {
    use crate::net::udp::route::Ingress;
    let mut ingress = Ingress::default();
    assert!(
        !ingress
            .failed(io::ErrorKind::WouldBlock.into(), 10)
            .unwrap()
    );
    assert!(ingress.ready(10));
    assert!(ingress.report().is_none());
    assert!(
        !ingress
            .failed(io::Error::from_raw_os_error(10054), 10)
            .unwrap()
    );
    assert!(!ingress.ready(10));
    assert!(ingress.ready(11));
    ingress.received();
    assert_eq!(ingress.report(), Some((10054, 1, 1, 1)));
    assert!(ingress.report().is_none());
    for e in [
        io::Error::from_raw_os_error(10040),
        io::ErrorKind::InvalidData.into(),
    ] {
        assert!(ingress.failed(e, 11).unwrap());
        assert!(ingress.ready(11));
    }
    assert!(
        ingress
            .failed(io::Error::from_raw_os_error(10038), 11)
            .is_err()
    );
}

#[test]
fn fair_credit_retry_spans_multiple_budgets_without_busy_looping() {
    let f = Fixture::new(Plan {
        partitions: 66,
        blocks: [33; 3],
        descriptors: 1,
        ..PLAN
    });
    let mut tx = f.router(1, 12);
    let mut rx = f.router(0, 11);
    let local = SocketAddr::from(([127, 0, 0, 1], 443));
    tx.sample().unwrap();
    for q in (0..66).step_by(2) {
        let peer = (1024..65535)
            .map(|p| SocketAddr::from(([127, 0, 0, 1], p)))
            .find(|p| tx.key(*p, local).0 == q)
            .unwrap();
        tx.route(peer, local, b"A", 10).unwrap();
        tx.route(peer, local, b"B", 10).unwrap();
    }
    let mut dst = [0];
    assert!(tx.recv(&mut dst, 10).unwrap().is_none());
    assert!(
        tx.needs_continuation(),
        "the last waiter has not been rechecked"
    );
    assert!(tx.recv(&mut dst, 10).unwrap().is_none());
    assert!(!tx.needs_continuation(), "a full blocked pass must yield");
    let (ticket, _, _) = rx.forward.try_recv(1, 12, 64, &mut dst).unwrap().unwrap();
    assert_eq!(dst, [b'A']);
    rx.forward.settle(ticket).unwrap();
    assert!(tx.signalled().unwrap());
    for _ in 0..3 {
        tx.recv(&mut dst, 10).unwrap();
        if !tx.needs_continuation() {
            break;
        }
    }
    let (ticket, _, _) = rx
        .forward
        .try_recv(1, 12, 64, &mut dst)
        .unwrap()
        .expect("q64 credit processed");
    assert_eq!(dst, [b'B']);
    rx.forward.settle(ticket).unwrap();
    assert_eq!(tx.drops(), 0);
}

#[test]
fn sleeping_source_recovers_a_lost_completion_hint_without_a_second_packet() {
    let f = Fixture::new(Plan {
        descriptors: 1,
        ..PLAN
    });
    let mut tx = f.router(1, 12);
    let mut rx = f.router(0, 11);
    let local = SocketAddr::from(([127, 0, 0, 1], 443));
    let peer = first_remote(&mut tx, local);
    tx.route(peer, local, b"B", 10).unwrap();
    let mut data = [0];
    tx.recv(&mut data, 10).unwrap();
    rx.recv(&mut data, 10).unwrap().unwrap();
    tx.recv(&mut data, 10).unwrap();
    assert!(
        !tx.signalled().unwrap(),
        "a block alone cannot release the descriptor"
    );
    rx.settle().unwrap();
    let bank = f.bank(0);
    assert_ne!(
        tx.forward
            .credits(bank.words().unwrap(), 1, 0)
            .unwrap()
            .swap(0, SeqCst),
        0
    );
    assert!(
        tx.signalled().unwrap(),
        "a lost descriptor notice must not stall the source"
    );
    tx.recv(&mut data, 10).unwrap();
    rx.recv(&mut data, 10).unwrap().unwrap();
    assert_eq!(data, [b'B']);
    rx.settle().unwrap();
    assert!(tx.drained().unwrap());
}

fn flow_for(rx: &Router, local: SocketAddr, q: usize) -> SocketAddr {
    (2001..65000)
        .map(|p| SocketAddr::from(([127, 0, 0, 1], p)))
        .find(|&addr| rx.owns(q, addr, local))
        .unwrap()
}

#[test]
fn partition_repair_waits_for_every_live_source_and_leaves_sibling_running() {
    let plan = Plan {
        partitions: 8,
        max_receivers: 4,
        blocks: [6; 3],
        ..PLAN
    };
    let f = Fixture::new(plan);
    let mut owner = f.standby_workers(0, 11, 0, 1, 4);
    let mut first = f.standby_workers(1, 12, 0, 1, 4);
    let mut second = f.standby_workers(2, 13, 0, 1, 4);
    owner.activate().unwrap();
    first.activate().unwrap();
    second.activate().unwrap();
    let local = SocketAddr::from(([127, 0, 0, 1], 7444));
    let q4 = flow_for(&owner, local, 4);
    let q0 = flow_for(&owner, local, 0);
    let mut buf = [0; 4];
    first.sample().unwrap();
    // One borrowed block, one private staging entry and one sibling.
    for body in [b"A", b"B"] {
        first.route(q4, local, body, 10).unwrap();
    }
    first.route(q0, local, b"C", 10).unwrap();
    assert_eq!(owner.lease_demand().unwrap()[4], 1);
    assert_eq!(first.lease_demand().unwrap()[4], 1);
    assert!(first.pause_partition(4).is_err());
    assert!(owner.resume_partition(4, 31).is_err());
    assert_eq!(
        owner.pause_partition(4).unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    assert!(owner.resume_partition(4, 31).is_err());
    // Producer closure must also run when there is no more application traffic.
    first.recv(&mut buf, 10).unwrap();
    assert_eq!(first.lease_demand().unwrap()[4], 0);
    assert_eq!(first.drops(), 1);
    assert_eq!(
        owner.pause_partition(4).unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    assert_eq!(owner.recv(&mut buf, 10).unwrap().unwrap().0, 0);
    assert_eq!(buf[0], b'C');
    owner.settle().unwrap();
    for _ in 0..12 {
        first.sample().unwrap();
        first.route(q0, local, b"D", 10).unwrap();
        assert_eq!(owner.recv(&mut buf, 10).unwrap().unwrap().0, 0);
        owner.settle().unwrap();
    }
    second.recv(&mut buf, 10).unwrap();
    owner.pause_partition(4).unwrap();
    owner.pause_partition(4).unwrap();
    assert_eq!(owner.drops(), 1);
    assert!(first.forward.outputs[4].loans.is_empty());
    assert!(owner.resume_partition(4, 11).is_err());
    assert!(owner.resume_partition(4, 0).is_err());
    owner.resume_partition(4, 31).unwrap();
    assert_eq!(owner.forward.access(0).unwrap(), Some(11));
    first.sample().unwrap();
    first.route(q4, local, b"N", 11).unwrap();
    assert_eq!(owner.recv(&mut buf, 11).unwrap().unwrap().0, 4);
    assert_eq!(buf[0], b'N');
    owner.settle().unwrap();
    assert!(owner.drained().unwrap());
}

#[test]
fn paused_and_stale_local_or_remote_routes_never_cross_partition_epoch() {
    let f = Fixture::new(PLAN);
    let mut owner = f.router(0, 11);
    let mut first = f.router(1, 12);
    let local = SocketAddr::from(([127, 0, 0, 1], 7444));
    let q = flow_for(&owner, local, 2);
    let mut buf = [0; 4];
    first.sample().unwrap();
    owner.sample().unwrap();
    assert_eq!(
        owner.pause_partition(2).unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    assert!(owner.route(q, local, b"L", 0).unwrap().is_none());
    first.recv(&mut buf, 0).unwrap();
    owner.pause_partition(2).unwrap();
    owner.resume_partition(2, 20).unwrap();
    first.route(q, local, b"x", 0).unwrap();
    assert_eq!(first.drops(), 1);
    assert!(owner.route(q, local, b"L", 0).unwrap().is_none());
    owner.sample().unwrap();
    assert_eq!(owner.route(q, local, b"L", 0).unwrap(), Some(2));
    first.sample().unwrap();
    first.route(q, local, b"n", 0).unwrap();
    assert_eq!(owner.recv(&mut buf, 0).unwrap().unwrap().0, 2);
    assert_eq!(buf[0], b'n');
    owner.settle().unwrap();
    assert!(owner.recv(&mut buf, 0).unwrap().is_none());
}

#[test]
fn partition_waits_for_returned_dispatch_and_rejects_its_reused_sequence() {
    let f = Fixture::new(PLAN);
    let mut owner = f.router(0, 11);
    let mut source = f.router(1, 12);
    let mut data = [0; 1];
    assert!(source.forward.try_send(2, 11, &example(1), b"a").unwrap());
    let (old, _, _) = owner
        .forward
        .try_recv(1, 12, 2, &mut data)
        .unwrap()
        .unwrap();
    assert_eq!(
        owner.pause_partition(2).unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    source.recv(&mut data, 1).unwrap();
    assert_eq!(
        owner.pause_partition(2).unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    owner.forward.settle(old).unwrap();
    owner.pause_partition(2).unwrap();
    owner.resume_partition(2, 19).unwrap();
    assert!(source.forward.try_send(2, 19, &example(2), b"b").unwrap());
    let (new, _, _) = owner
        .forward
        .try_recv(1, 12, 2, &mut data)
        .unwrap()
        .unwrap();
    assert_eq!(old.sequence, new.sequence);
    assert!(owner.forward.settle(old).is_err());
    assert!(!source.drained().unwrap());
    owner.forward.settle(new).unwrap();
    assert!(source.drained().unwrap());
}

#[test]
fn partition_recovery_survives_lost_source_and_rejects_reused_owner_epoch() {
    let f = Fixture::new(PLAN);
    let mut owner = f.router(0, 11);
    let mut source = f.router(1, 12);
    assert!(source.forward.try_send(2, 11, &example(1), b"a").unwrap());
    assert_eq!(
        owner.pause_partition(2).unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    drop(source);
    f.replace(1, 12).unwrap();
    owner.pause_partition(2).unwrap();
    owner.resume_partition(2, 21).unwrap();
    let mut source = f.router(1, 22);
    let local = SocketAddr::from(([127, 0, 0, 1], 5000));
    let peer = flow_for(&owner, local, 2);
    source.sample().unwrap();
    assert_eq!(source.forward.target(2).unwrap(), 21);
    drop(owner);
    f.replace(0, 11).unwrap();
    // Whole-member replacement cannot reissue a retired child grant.
    assert!(f.install(0, 1, 0, 21).is_err());
    let mut owner = f.router(0, 23);
    assert_eq!(source.forward.target(2).unwrap(), 23);
    source.route(peer, local, b"x", 1).unwrap();
    assert_eq!(source.drops(), 1);
    source.sample().unwrap();
    source.route(peer, local, b"y", 1).unwrap();
    let mut data = [0; 1];
    assert_eq!(owner.recv(&mut data, 1).unwrap().unwrap().0, 2);
    assert_eq!(data, [b'y']);
    owner.settle().unwrap();
}

#[test]
fn partition_reloads_preserve_idle_wakes_and_never_reuse_detach_proofs() {
    let f = Fixture::new(PLAN);
    let mut owner = f.router(0, 11);
    let mut source = f.router(1, 12);
    let sender = source
        .forward
        .attach_wake(wake::bind(std::iter::empty()).unwrap())
        .unwrap();
    let target = owner
        .forward
        .attach_wake(wake::bind(std::iter::empty()).unwrap())
        .unwrap();
    let local = SocketAddr::from(([127, 0, 0, 1], 5000));
    let peer = flow_for(&owner, local, 2);
    let mut data = [0; 1];
    source.recv(&mut data, 0).unwrap();
    for access in 21..53 {
        assert!(!source.signalled().unwrap());
        sender.arm().unwrap();
        assert_eq!(
            owner.pause_partition(2).unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        assert!(!sender.armed().unwrap());
        sender.drain(access);
        assert!(source.signalled().unwrap(), "close survives a lost wake");
        target.arm().unwrap();
        source.recv(&mut data, access).unwrap();
        assert!(!target.armed().unwrap());
        target.drain(access);
        owner.pause_partition(2).unwrap();
        owner.resume_partition(2, access).unwrap();
        target.arm().unwrap();
        source.sample().unwrap();
        source.route(peer, local, &[access as u8], access).unwrap();
        assert!(
            !target.armed().unwrap(),
            "partition epoch must not replace wake identity"
        );
        target.drain(access);
        assert_eq!(owner.recv(&mut data, access).unwrap().unwrap().0, 2);
        owner.settle().unwrap();
        assert_eq!(data, [access as u8]);
        source.recv(&mut data, access).unwrap();
    }
}

#[test]
fn single_reader_partition_reload_needs_no_self_or_unused_direction() {
    let f = Fixture::new(PLAN);
    let mut owner = f.standby_workers(0, 11, 0, 1, 1);
    owner.activate().unwrap();
    let local = SocketAddr::from(([127, 0, 0, 1], 5000));
    let peer = flow_for(&owner, local, 2);
    owner.sample().unwrap();
    owner.pause_partition(2).unwrap();
    owner.resume_partition(2, 12).unwrap();
    assert!(owner.route(peer, local, b"x", 1).unwrap().is_none());
    assert_eq!(owner.drops(), 1);
    owner.sample().unwrap();
    assert_eq!(owner.route(peer, local, b"y", 1).unwrap(), Some(2));
    assert_eq!(owner.lease_demand().unwrap(), vec![0; 4]);
}

#[test]
fn concurrent_partition_rotation_accounts_every_publication() {
    use std::{
        sync::atomic::AtomicBool,
        time::{Duration, Instant},
    };
    let f = Fixture::new(PLAN);
    let mut owner = f.router(0, 11);
    let mut source = f.router(1, 12);
    let stop = Arc::new(AtomicBool::new(false));
    let deadline = Instant::now() + Duration::from_secs(10);
    let done = stop.clone();
    let producer = std::thread::spawn(move || {
        let mut sent = [0u64; 2];
        while !done.load(Acquire) {
            assert!(Instant::now() < deadline, "owner stalled");
            source.recv(&mut [], 0).unwrap();
            for (i, n) in sent.iter_mut().enumerate() {
                let q = 2 * i;
                let access = source.forward.target(q).unwrap();
                if access != 0
                    && source
                        .forward
                        .try_send(q, access, &example(*n + 1), &access.to_le_bytes())
                        .unwrap()
                {
                    *n += 1;
                }
            }
            std::thread::yield_now();
        }
        (source, sent)
    });
    let mut received = [0u64; 2];
    let mut consume = |rx: &mut Router, q: usize, epoch: u64| {
        let mut data = [0; 8];
        let Some((ticket, packet, n)) = rx.forward.try_recv(1, 12, q, &mut data).unwrap() else {
            return false;
        };
        assert_eq!(n, 8);
        assert_eq!(u64::from_le_bytes(data), epoch);
        received[q / 2] += 1;
        if q == 0 {
            assert_eq!(packet.sequence, received[0]);
        }
        rx.forward.settle(ticket).unwrap();
        true
    };
    let mut epoch = 11;
    for next in 20..148 {
        while !consume(&mut owner, 2, epoch) {
            assert!(Instant::now() < deadline, "no publication after grant");
            std::thread::yield_now();
        }
        while let Err(e) = owner.pause_partition(2) {
            assert_eq!(e.kind(), io::ErrorKind::WouldBlock);
            assert!(Instant::now() < deadline, "missing producer detachment");
            consume(&mut owner, 0, 11);
            std::thread::yield_now();
        }
        while !consume(&mut owner, 0, 11) {
            assert!(Instant::now() < deadline, "sibling stalled during repair");
            std::thread::yield_now();
        }
        owner.resume_partition(2, next).unwrap();
        epoch = next;
    }
    stop.store(true, Release);
    let (mut source, sent) = producer.join().unwrap();
    while consume(&mut owner, 0, 11) {}
    while consume(&mut owner, 2, epoch) {}
    assert_eq!(sent, [received[0], received[1] + owner.drops()]);
    assert!(source.drained().unwrap() && owner.drained().unwrap());
}
