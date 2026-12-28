use super::*;
use crate::{
    module::PeerInfo,
    net::{Connector, ListenerBinding, quic::wire_tests::relay_server},
};
use std::{io, net::UdpSocket};

#[derive(Default)]
struct Mailbox(Mutex<Vec<(usize, Vec<u8>)>>);

impl PeerDirectory for Mailbox {
    fn peers(&self) -> Vec<PeerInfo> {
        (1..=4)
            .map(|slot| PeerInfo {
                slot,
                pid: 1,
                generation: slot as u64,
                incarnation: 1,
            })
            .collect()
    }
}

impl PeerTransport for Mailbox {
    fn try_send(&self, target: &PeerInfo, module: &str, bytes: &[u8]) -> io::Result<()> {
        assert_eq!(module, RELAY_MODULE);
        self.0.lock().unwrap().push((target.slot, bytes.to_vec()));
        Ok(())
    }
}

fn target(slot: usize, label: u64) -> Target {
    Target {
        slot,
        label,
        generation: slot as u64,
        index: slot + 100,
        #[cfg(any(target_os = "linux", windows))]
        inbox: None,
    }
}

fn payload(index: usize, datagram: &Datagram) -> Vec<u8> {
    encode(index, datagram, &mut [0; HEADER + MAX_PAYLOAD])
        .unwrap()
        .to_vec()
}

#[test]
fn handoff_preserves_full_paths_and_rejects_invalid_lengths_and_tags() {
    let mut datagram = Datagram {
        len: MAX_PAYLOAD,
        ..Datagram::default()
    };
    datagram.bytes.fill(0xa5);
    for peer in [
        "192.0.2.1:1234".parse().unwrap(),
        SocketAddr::V6(std::net::SocketAddrV6::new(
            "fe80::1".parse().unwrap(),
            443,
            7654,
            3,
        )),
    ] {
        datagram.peer = peer;
        for local in [Some(peer.ip()), None] {
            datagram.local = local;
            let (index, packet) = Forwarded::decode(payload(4095, &datagram)).unwrap();
            assert_eq!(index, 4095);
            assert_eq!(packet.peer, peer);
            assert_eq!(packet.local, local);
            assert_eq!(&packet.payload[HEADER..], &datagram.bytes[..MAX_PAYLOAD]);
        }
    }
    for len in [0, HEADER - 1, HEADER, HEADER + MAX_PAYLOAD + 1] {
        assert!(Forwarded::decode(vec![0; len]).is_none());
    }
    for tag in [2, 3] {
        let mut bytes = payload(0, &datagram);
        bytes[tag] = 9;
        assert!(Forwarded::decode(bytes).is_none());
    }
    let mut frame = [0; HEADER + MAX_PAYLOAD];
    assert!(encode(65536, &datagram, &mut frame).is_none());
    datagram.len += 1;
    assert!(encode(0, &datagram, &mut frame).is_none());
}

#[test]
fn previous_labels_precede_shared_routes_and_cannot_target_reused_slots() {
    let mailbox = Arc::new(Mailbox::default());
    let relay = Relay::new(
        Handoff {
            #[cfg(any(target_os = "linux", windows))]
            external: vec![],
            label: 77,
            shared: vec![target(4, 77), target(4, 33)],
            previous: vec![
                target(3, 42),
                target(1, 11),
                target(2, 26),
                Target {
                    generation: 1,
                    ..target(3, 51)
                },
            ],
        },
        mailbox.clone(),
        mailbox.clone(),
        #[cfg(windows)]
        Arc::default(),
    );
    let mut datagram = Datagram {
        len: 40,
        ..Datagram::default()
    };
    datagram.bytes[0] = 0x40;
    for (route, slot) in [(11_u64, 1), (26, 2), (42, 3)] {
        datagram.bytes[9..17].copy_from_slice(&route.to_be_bytes());
        assert!(relay.forward(&datagram, &mut Batch::default()));
        let (sent_to, bytes) = mailbox.0.lock().unwrap().pop().unwrap();
        assert_eq!(sent_to, slot);
        assert_eq!(bytes, payload(slot + 100, &datagram));
    }
    for route in [51_u64, 77, 99] {
        datagram.bytes[9..17].copy_from_slice(&route.to_be_bytes());
        assert_eq!(relay.forward(&datagram, &mut Batch::default()), route != 77);
    }
    assert!(mailbox.0.lock().unwrap().is_empty());
}

#[cfg(any(target_os = "linux", windows))]
#[test]
fn shared_reader_keeps_peer_and_upgrade_datagrams_on_their_own_channels() {
    let mailbox = Arc::new(Mailbox::default());
    let (tx, rx) = super::upgrade_tests::pair();
    let relay = Relay::new(
        Handoff {
            label: 77,
            shared: vec![
                Target {
                    generation: 2,
                    ..target(4, 77)
                },
                target(2, 33),
            ],
            previous: vec![target(1, 11)],
            external: vec![UpgradeTarget {
                label: 9,
                index: 3,
                tx: Arc::new(tx),
            }],
        },
        mailbox.clone(),
        mailbox.clone(),
        #[cfg(windows)]
        Arc::default(),
    );
    let peer = (1..=u16::MAX)
        .map(|port| SocketAddr::from(([127, 0, 0, 1], port)))
        .find(|peer| relay.owner(*peer, None).unwrap().label == 33)
        .unwrap();
    let mut packet = Datagram {
        peer,
        len: 40,
        ..Datagram::default()
    };
    let mut batch = Batch::default();
    packet.bytes[..5].copy_from_slice(&[0xc0, 0, 0, 0, 1]);
    assert!(relay.forward(&packet, &mut batch));
    let current = payload(102, &packet);
    assert!(mailbox.0.lock().unwrap().is_empty());

    packet.bytes[0] = 0x40;
    packet.bytes[9..17].copy_from_slice(&11_u64.to_be_bytes());
    assert!(relay.forward(&packet, &mut batch));
    assert_eq!(
        mailbox.0.lock().unwrap().pop(),
        Some((1, payload(101, &packet)))
    );

    packet.bytes[9..17].copy_from_slice(&9_u64.to_be_bytes());
    assert!(relay.forward(&packet, &mut batch));
    let msg = rx.recv::<UpgradeDatagram>().unwrap().unwrap().message;
    let (index, old) = Forwarded::upgrade(msg.0).unwrap();
    assert_eq!(index, 3);
    assert_eq!(old.peer, packet.peer);
    assert_eq!(&old.payload[old.offset..], &packet.bytes[..packet.len]);

    batch.flush(&relay);
    let framed = [(current.len() as u16).to_be_bytes().as_slice(), &current].concat();
    assert_eq!(*mailbox.0.lock().unwrap(), [(2, framed)]);

    #[cfg(windows)]
    {
        use super::super::packet::{self, Level};
        mailbox.0.lock().unwrap().clear();
        // A client-chosen 16-byte Initial DCID can look like this reader's
        // or a local predecessor's label. Only an external match overrides
        // the network-path owner, which is slot 2 in this test.
        for route in [77_u64, 11, 99, 9] {
            let mut cid = Cid::default();
            cid[8..].copy_from_slice(&route.to_be_bytes());
            let keys = packet::initial(&cid);
            let wire =
                packet::seal(Level::Initial, &cid, b"client", 0, &[1], &keys.remote).unwrap();
            packet.len = wire.len();
            packet.bytes[..wire.len()].copy_from_slice(&wire);
            assert!(relay.forward(&packet, &mut batch));
            batch.flush(&relay);
            if route == 9 {
                let msg = rx.recv::<UpgradeDatagram>().unwrap().unwrap().message;
                let (index, old) = Forwarded::upgrade(msg.0).unwrap();
                assert_eq!(index, 3);
                assert_eq!(&old.payload[old.offset..], wire);
            } else {
                let (slot, sent) = mailbox.0.lock().unwrap().pop().unwrap();
                assert_eq!(slot, 2);
                assert_eq!(&sent[2..], payload(102, &packet));
            }
            assert!(mailbox.0.lock().unwrap().is_empty());
            assert!(rx.recv::<UpgradeDatagram>().unwrap().is_none());
        }
    }
}

#[test]
fn shared_messages_group_by_peer_and_preserve_packet_boundaries() {
    let mailbox = Arc::new(Mailbox::default());
    let relay = Relay::new(
        Handoff {
            #[cfg(any(target_os = "linux", windows))]
            external: vec![],
            label: 7,
            shared: vec![],
            previous: vec![],
        },
        mailbox.clone(),
        mailbox.clone(),
        #[cfg(windows)]
        Arc::default(),
    );
    let mut batch = Batch::default();
    let peer = mailbox.peers()[0].clone();
    let large = [0x42; HEADER + MAX_PAYLOAD];
    for _ in 0..SHARED_BATCH {
        batch.push(peer.clone(), &large, &relay);
    }
    let other = mailbox.peers()[1].clone();
    batch.push(other, &[7; HEADER + 1], &relay);
    batch.flush(&relay);
    let sent = mailbox.0.lock().unwrap();
    assert_eq!(sent.len(), 3);
    let mut count = 0;
    for (slot, buf) in &sent[..2] {
        assert_eq!(*slot, peer.slot);
        assert!(buf.len() <= MAX_PEER_PAYLOAD);
        for part in buf.chunks(large.len() + 2) {
            assert_eq!(part[..2], (large.len() as u16).to_be_bytes());
            assert_eq!(part[2..], large);
            count += 1;
        }
    }
    assert_eq!(count, SHARED_BATCH);
    assert_eq!(sent[2].0, 2);
    assert!(batch.0.is_empty());
}

#[test]
fn last_detach_releases_queued_packets_and_blocks_delayed_deliveries() {
    let mailbox = Arc::new(Mailbox::default());
    let relay = Relay::new(
        Handoff {
            #[cfg(any(target_os = "linux", windows))]
            external: vec![],
            label: 7,
            shared: vec![],
            previous: vec![],
        },
        mailbox.clone(),
        mailbox,
        #[cfg(windows)]
        Arc::default(),
    );
    let mut datagram = Datagram {
        len: 40,
        ..Datagram::default()
    };
    datagram.bytes[0] = 0x40;
    datagram.bytes[9..17].copy_from_slice(&7u64.to_be_bytes());
    let packet = || Forwarded::decode(payload(0, &datagram)).unwrap().1;
    relay.attach();
    relay.attach();
    relay.deliver(packet(), Source::Previous, true);
    relay.deliver(packet(), Source::Shared, false);
    assert!(relay.inbox.lock().unwrap().packets.is_empty());
    for _ in 0..=SHARED_BATCH {
        relay.deliver(packet(), Source::Previous, false);
    }
    relay.detach(false);
    assert_eq!(relay.inbox.lock().unwrap().packets.len(), SHARED_BATCH);
    let mut slots: [Datagram; 4] = std::array::from_fn(|_| Datagram::default());
    assert_eq!(relay.receive(&mut slots), 4);
    assert_eq!(slots[3].bytes[..40], datagram.bytes[..40]);
    std::thread::scope(|scope| {
        scope.spawn(|| relay.deliver(packet(), Source::Previous, false));
        relay.detach(false);
    });
    assert!(!relay.in_use());
    assert_eq!(relay.inbox.lock().unwrap().packets.capacity(), 0);
    relay.deliver(packet(), Source::Previous, false);
    relay.attach();
    assert_eq!(relay.receive(&mut slots), 0);
    relay.detach(false);
}

fn shared_connector(queues: u64, mailbox: Arc<Mailbox>) -> Connector {
    let sockets = (0..queues)
        .map(|i| {
            let udp = UdpSocket::bind("127.0.0.1:0").unwrap();
            udp.set_nonblocking(true).unwrap();
            (
                ListenerBinding {
                    address: udp.local_addr().unwrap(),
                    module: "quic".into(),
                    name: i.to_string(),
                },
                udp,
            )
        })
        .collect();
    let connector = Connector::new().with_udp_listeners(sockets);
    connector.install_quic_handoff(
        (0..queues)
            .map(|i| Handoff {
                #[cfg(any(target_os = "linux", windows))]
                external: vec![],
                label: 7 + i,
                shared: vec![target(1, 7 + i), target(2, 12 + i)],
                previous: vec![],
            })
            .collect(),
        mailbox.clone(),
        mailbox,
        #[cfg(windows)]
        &Arc::default(),
    );
    connector
}

#[cfg(windows)]
#[test]
fn busy_shared_reader_sends_two_separately_decodable_batches() {
    let mailbox = Arc::new(Mailbox::default());
    let connector = shared_connector(1, mailbox.clone());
    connector.set_windows_udp_ownership(true).unwrap();
    let mut server = relay_server(&connector);
    let socket = &connector.udp[0].1;
    let addr = socket.local_addr().unwrap();
    let relay = socket.relay().unwrap();
    let client = (0..64)
        .map(|_| UdpSocket::bind("127.0.0.1:0").unwrap())
        .find(|s| {
            relay
                .owner(s.local_addr().unwrap(), Some(addr.ip()))
                .unwrap()
                .slot
                == 2
        })
        .unwrap();
    let data = [0xc0, 0, 0, 0, 1];
    for i in 1..=5 * SHARED_BATCH {
        if i == 4 * SHARED_BATCH {
            // A discarded last packet still ends the first batch.
            client.send_to(&[0; MAX_PAYLOAD + 2], addr).unwrap();
        } else {
            client.send_to(&data, addr).unwrap();
        }
    }
    for expected in [1, 3, 5] {
        server.tick(|_| panic!("unexpected admission")).unwrap();
        assert!(server.has_pending_work());
        let sent = mailbox.0.lock().unwrap();
        assert_eq!(sent.len(), expected);
        for (i, (slot, frame)) in sent.iter().enumerate() {
            assert_eq!(*slot, 2);
            let count = SHARED_BATCH - usize::from(i == 3);
            assert_eq!(frame.len(), (2 + HEADER + data.len()) * count);
        }
    }
    server.tick(|_| panic!("unexpected admission")).unwrap();
    assert!(!server.has_pending_work());
}

#[test]
fn shared_input_drains_peer_batch_and_rotates_between_hot_udp_queues() {
    let connector = shared_connector(2, Arc::default());
    #[cfg(target_os = "linux")]
    let poller = crate::platform::Poller::new().unwrap();
    #[cfg(target_os = "linux")]
    connector.register_udp(&poller, 11).unwrap();
    connector
        .grant_udp(
            None,
            false,
            #[cfg(target_os = "linux")]
            &poller,
            #[cfg(target_os = "linux")]
            11,
        )
        .unwrap();
    let mut server = relay_server(&connector);
    let client = UdpSocket::bind("127.0.0.1:0").unwrap();
    for socket in &server.sockets {
        for byte in 0..=SHARED_BATCH {
            client
                .send_to(&[byte as u8], socket.local_addr().unwrap())
                .unwrap();
        }
    }
    let relay = connector.udp[1].1.relay().unwrap();
    let mut datagram = Datagram {
        len: 1,
        ..Datagram::default()
    };
    datagram.peer = (1..=u16::MAX)
        .map(|port| SocketAddr::from(([127, 0, 0, 1], port)))
        .find(|peer| relay.owner(*peer, None).unwrap().label == relay.label)
        .unwrap();
    let packet = payload(1, &datagram);
    let mut frame = (packet.len() as u16).to_be_bytes().to_vec();
    frame.extend_from_slice(&packet);
    connector.deliver_quic(frame[..frame.len() - 1].to_vec(), true);
    connector.deliver_quic(vec![255, 255], true);
    assert!(relay.inbox.lock().unwrap().packets.is_empty());
    connector.deliver_quic(frame.repeat(SHARED_BATCH + 1), true);
    assert_eq!(relay.inbox.lock().unwrap().packets.len(), SHARED_BATCH);
    connector.deliver_quic(frame.repeat(SHARED_BATCH), true);
    connector.deliver_quic(frame, true);
    assert_eq!(
        relay.inbox.lock().unwrap().packets.len(),
        super::super::SHARED_INBOX
    );
    server.ready.lock().unwrap().push_back(Cid::default());
    for queue in 0..2 {
        server.tick(|_| panic!("unexpected admission")).unwrap();
        assert!(relay.inbox.lock().unwrap().packets.is_empty());
        assert!(server.has_pending_work());
        assert_eq!(server.cursor, 1 - queue);
        let mut remaining = [0];
        server.sockets[queue].recv_from(&mut remaining).unwrap();
        assert_eq!(remaining, [SHARED_BATCH as u8]);
    }
    server.tick(|_| panic!("unexpected admission")).unwrap();
    assert!(!server.has_pending_work());
    #[cfg(windows)]
    {
        // A shared reader can have a final ACK in the peer mailbox when
        // ownership changes. Only the old connection's owner can take it.
        connector.release_udp(&[0, 1]).unwrap();
        let mut ack = Datagram {
            peer: datagram.peer,
            len: 40,
            ..Default::default()
        };
        ack.bytes[0] = 0x40;
        ack.bytes[9..17].copy_from_slice(&relay.label.to_be_bytes());
        connector.route_quic(payload(1, &ack), Source::Shared);
        ack.bytes[9..17].copy_from_slice(&7u64.to_be_bytes());
        connector.route_quic(payload(1, &ack), Source::Shared);
        assert_eq!(relay.inbox.lock().unwrap().packets.len(), 1);
        connector.set_windows_udp_ownership(true).unwrap();
    }
    connector.route_quic(payload(1, &datagram), Source::Shared);
    drop(server);
    assert!(!relay.in_use());
    assert_eq!(relay.inbox.lock().unwrap().packets.capacity(), 0);
}
