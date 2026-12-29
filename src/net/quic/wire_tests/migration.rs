use super::*;

fn established() -> Flight {
    let mut f = flight();
    f.server.receive(&mut |_| None, f.route, &f.datagram, f.now);
    let mut events = vec![];
    drive(&mut f.server, &mut events, f.now);
    assert_eq!(events, [0]);
    f
}

fn receive(f: &mut Flight, peer: &str, pn: u64, frames: &[u8]) {
    let id = *f.server.connections.keys().next().unwrap();
    let wire = packet::seal(Level::Application, &id, CLIENT, pn, frames, &f.app.local).unwrap();
    let route = Route {
        peer: peer.parse().unwrap(),
        ..f.route
    };
    f.server.receive(
        &mut |_| panic!("must reuse connection"),
        route,
        &wire,
        f.now,
    );
}

#[test]
fn rebinding_challenges_the_new_address_without_opening_a_second_connection() {
    let mut f = established();
    receive(&mut f, "127.0.0.1:29001", 1, &[1]);
    let replies = drive(&mut f.server, &mut vec![], f.now);
    assert!(
        replies.iter().any(|packet| {
            let header = packet::parse(packet, CLIENT.len()).unwrap();
            let (_, payload) = packet::open(&header, &f.app.remote, 0).unwrap();
            payload.first() == Some(&0x1a)
        }),
        "authenticated port change needs a PATH_CHALLENGE"
    );
    assert_eq!(f.server.connection_count(), 1);
}

const PORT: &str = "127.0.0.1:29001";
const ADDRESS: &str = "127.0.0.2:29000";
const ORIGINAL_PEER: &str = "127.0.0.1:29000";
const REQUEST: &[u8] = b"\x0b\x04\x02ok";

fn active(f: &Flight) -> SocketAddr {
    f.server
        .connections
        .values()
        .next()
        .unwrap()
        .conn
        .route
        .peer
}

struct Sent {
    peer: SocketAddr,
    len: usize,
    payload: Vec<u8>,
}

fn send(f: &mut Flight, cid: &[u8], events: &mut Vec<u64>) -> Vec<Sent> {
    let mut packets = vec![];
    let conn = &mut f.server.connections.values_mut().next().unwrap().conn;
    conn.drive_with_scratch(
        &f.server.service,
        |to, bytes| {
            let dcid = if to.peer == f.route.peer { CLIENT } else { cid };
            let header = packet::parse(bytes, dcid.len()).unwrap();
            assert_eq!(header.dcid, dcid);
            let (_, payload) = packet::open(&header, &f.app.remote, 0).unwrap();
            packets.push(Sent {
                peer: to.peer,
                len: bytes.len(),
                payload,
            });
            Ok(bytes.len())
        },
        f.now,
        Waker::noop(),
        events,
        &mut f.server.send_scratch,
    )
    .expect("connection remains live");
    packets
}

fn response(packets: &[Sent], peer: &str) -> Vec<u8> {
    let probe = packets
        .iter()
        .find(|packet| {
            packet.peer == peer.parse::<SocketAddr>().unwrap()
                && packet.payload.first() == Some(&0x1a)
        })
        .expect("missing challenge on requested path");
    let mut reply = probe.payload[..9].to_vec();
    reply[0] = 0x1b;
    reply
}

#[test]
fn new_address_waits_for_matching_response_and_releases_one_request() {
    let mut f = established();
    let mut events = vec![];
    receive(&mut f, PORT, 1, REQUEST);
    receive(&mut f, PORT, 1, REQUEST);
    let probes = send(&mut f, CLIENT, &mut events);
    assert_eq!(active(&f), f.route.peer);
    assert!(events.is_empty());
    assert_eq!(probes.len(), 2);
    let reply = response(&probes, PORT);
    assert_ne!(reply, response(&probes, ORIGINAL_PEER));
    assert!(
        probes.iter().find(|p| p.peer != f.route.peer).unwrap().len
            <= 3 * (1 + 16 + 4 + REQUEST.len() + 16)
    );
    let mut wrong = reply.clone();
    wrong[1] ^= 1;
    receive(&mut f, PORT, 2, &wrong);
    assert_eq!(active(&f), f.route.peer);
    assert!(send(&mut f, CLIENT, &mut events).is_empty());
    let mut ack = vec![2, 0, 0, 0, 0];
    ack.extend(reply);
    receive(&mut f, PORT, 3, &ack);
    assert_eq!(active(&f), PORT.parse::<SocketAddr>().unwrap());
    let packets = send(&mut f, CLIENT, &mut events);
    assert_eq!(events, [4]);
    assert!(packets.iter().all(|p| p.peer == active(&f)));
    assert!(
        packets
            .iter()
            .any(|p| p.payload[0] == 0x1a && p.len == 1200)
    );
    assert_eq!(f.server.service.app.validations.load(Ordering::Relaxed), 1);
    receive(&mut f, ORIGINAL_PEER, 1, REQUEST);
    assert!(send(&mut f, CLIENT, &mut events).is_empty());
    assert_eq!(events, [4]);
}

#[test]
fn probing_only_replies_on_incoming_path_then_requires_a_fresh_non_probe() {
    let mut f = established();
    let mut challenge = b"\x1a12345678".to_vec();
    challenge.resize(1163, 0);
    receive(&mut f, ADDRESS, 3, &challenge);
    let packets = send(&mut f, CLIENT, &mut vec![]);
    let probe = packets.iter().find(|p| p.peer != f.route.peer).unwrap();
    assert_eq!(probe.len, 1200);
    assert_eq!(&probe.payload[9..18], b"\x1b12345678");
    receive(&mut f, ORIGINAL_PEER, 4, &response(&packets, ADDRESS));
    assert_eq!(active(&f), f.route.peer);
    receive(&mut f, ORIGINAL_PEER, 6, &[1]);
    receive(&mut f, ADDRESS, 5, &[1]);
    assert_eq!(active(&f), f.route.peer);
    receive(&mut f, ADDRESS, 7, REQUEST);
    assert_eq!(active(&f), ADDRESS.parse::<SocketAddr>().unwrap());
    let mut events = vec![];
    let packets = send(&mut f, CLIENT, &mut events);
    // The original path also receives one validation challenge (RFC 9000 §9.3.3).
    assert_eq!(packets.iter().filter(|p| p.peer == f.route.peer).count(), 1);
    assert!(
        packets
            .iter()
            .all(|p| p.peer == active(&f) || p.payload[0] == 0x1a)
    );
    assert_eq!(events, [4]);
}

#[test]
fn a_mixed_challenge_is_answered_once_even_if_it_carried_a_deferred_request() {
    let mut f = established();
    receive(
        &mut f,
        PORT,
        1,
        &[b"\x1a12345678".as_slice(), REQUEST].concat(),
    );
    let mut events = vec![];
    let probes = send(&mut f, CLIENT, &mut events);
    let reply = response(&probes, PORT);
    receive(&mut f, PORT, 2, &reply);
    let all = probes.into_iter().chain(send(&mut f, CLIENT, &mut events));
    assert_eq!(
        all.filter(|p| p.payload.windows(9).any(|v| v == b"\x1b12345678"))
            .count(),
        1
    );
    assert_eq!(events, [4]);
}

#[test]
fn failed_candidate_does_not_reset_the_old_connection_or_accept_late_validation() {
    let mut f = established();
    f.server.service.config.idle_timeout_ms = 15_000;
    f.server.service.config.keep_alive_timeout_ms = 15_000;
    receive(&mut f, PORT, 1, &[1; 1100]);
    let mut events = vec![];
    let first = response(&send(&mut f, CLIENT, &mut events), PORT);
    f.now += Duration::from_millis(1100);
    let second = response(&send(&mut f, CLIENT, &mut events), PORT);
    assert_ne!(first, second);
    f.now += Duration::from_secs(3);
    receive(&mut f, PORT, 2, &first);
    assert_eq!(active(&f), f.route.peer);
    receive(&mut f, ORIGINAL_PEER, 3, REQUEST);
    let packets = send(&mut f, CLIENT, &mut events);
    assert_eq!(events, [4]);
    assert!(packets.iter().all(|p| p.peer == f.route.peer));
}

#[test]
fn spare_destination_id_migrates_retires_and_routes_the_existing_streams() {
    let mut f = established();
    let primary = *f.server.connections.keys().next().unwrap();
    let spare = *f.server.aliases.keys().find(|&&id| id != primary).unwrap();
    let client = b"spare";
    let mut frame = vec![0x18, 1, 0, 5];
    frame.extend(client);
    frame.extend([7; 16]);
    receive(&mut f, ORIGINAL_PEER, 1, &frame);
    let new_route = Route {
        peer: ADDRESS.parse().unwrap(),
        ..f.route
    };
    let incoming = |f: &mut Flight, pn, bytes: &[u8]| {
        let data =
            packet::seal(Level::Application, &spare, CLIENT, pn, bytes, &f.app.local).unwrap();
        f.server.receive(&mut |_| None, new_route, &data, f.now);
    };
    incoming(&mut f, 2, REQUEST);
    let mut events = vec![];
    let probes = send(&mut f, client, &mut events);
    let mut answer = response(&probes, ADDRESS);
    answer.extend([0x19, 0]);
    incoming(&mut f, 3, &answer);
    assert_eq!(active(&f), new_route.peer);
    let replies = send(&mut f, client, &mut events);
    assert_eq!(events, [4]);
    assert!(
        replies
            .iter()
            .any(|p| p.payload.starts_with(&[0x18, 2, 0, 16]))
    );
    assert!(replies.iter().any(|p| p.payload.starts_with(&[0x19, 0])));
    assert_eq!(f.server.aliases.len(), 3);
    receive(&mut f, ADDRESS, 4, &[0x1e]); // retired primary must not close
    incoming(&mut f, 4, &[0x0b, 8, 1, 42]);
    send(&mut f, client, &mut events);
    assert_eq!(events, [4, 8]);
    incoming(&mut f, 5, &[0x1c, 0, 0, 0]);
    f.server.tick(|_| None).unwrap();
    assert!(f.server.initial.is_empty() && f.server.aliases.is_empty());
}

#[test]
fn invalid_tag_or_wrong_listener_cannot_start_validation() {
    let mut f = established();
    let id = *f.server.connections.keys().next().unwrap();
    let mut wire = packet::seal(Level::Application, &id, CLIENT, 1, REQUEST, &f.app.local).unwrap();
    let new = Route {
        peer: PORT.parse().unwrap(),
        ..f.route
    };
    for route in [
        Route { socket: 1, ..new },
        Route {
            local: Some("127.0.0.2".parse().unwrap()),
            ..new
        },
    ] {
        f.server.receive(&mut |_| None, route, &wire, f.now);
    }
    *wire.last_mut().unwrap() ^= 1;
    f.server.receive(&mut |_| None, new, &wire, f.now);
    assert!(send(&mut f, CLIENT, &mut vec![]).is_empty());
    assert_eq!(active(&f), f.route.peer);
}

#[test]
fn dropped_excess_packets_still_prevent_a_reordered_reverse_migration() {
    let mut f = established();
    for pn in 1..=8 {
        receive(&mut f, PORT, pn, &[1]);
    }
    receive(&mut f, PORT, 12, &[1]);
    let probes = send(&mut f, CLIENT, &mut vec![]);
    receive(&mut f, PORT, 13, &response(&probes, PORT));
    send(&mut f, CLIENT, &mut vec![]);
    receive(&mut f, ORIGINAL_PEER, 10, &[1]);
    assert!(send(&mut f, CLIENT, &mut vec![]).is_empty());
}

#[test]
fn two_challenges_in_a_batch_each_get_one_response_on_the_receiving_path() {
    let mut f = established();
    receive(&mut f, ORIGINAL_PEER, 1, b"\x1a11111111");
    receive(&mut f, ORIGINAL_PEER, 2, b"\x1a22222222");
    let sent = send(&mut f, CLIENT, &mut vec![]);
    for challenge in [b"\x1b11111111", b"\x1b22222222"] {
        assert_eq!(
            sent.iter()
                .filter(|p| p.peer == f.route.peer
                    && p.len >= 1200
                    && p.payload.windows(9).any(|v| v == challenge))
                .count(),
            1
        );
    }
}

#[test]
fn unanswered_mtu_check_retries_on_the_confirmed_path_and_stops_after_response() {
    let mut f = established();
    f.server.service.config.idle_timeout_ms = 10_000;
    f.server.service.config.keep_alive_timeout_ms = 10_000;
    receive(&mut f, PORT, 1, &[1]);
    let packets = send(&mut f, CLIENT, &mut vec![]);
    receive(&mut f, PORT, 2, &response(&packets, PORT));
    let padded = response(&send(&mut f, CLIENT, &mut vec![]), PORT);
    f.now += Duration::from_millis(1100);
    assert_ne!(padded, response(&send(&mut f, CLIENT, &mut vec![]), PORT));
    receive(&mut f, PORT, 3, &padded);
    f.now += Duration::from_millis(1100);
    assert!(
        !send(&mut f, CLIENT, &mut vec![])
            .iter()
            .any(|p| p.payload[0] == 0x1a)
    );
}

#[test]
fn delayed_ack_with_path_response_is_acknowledged_after_promotion() {
    let mut f = established();
    let mut ack = vec![2, 0, 0, 0, 0];
    receive(&mut f, PORT, 1, &ack);
    let probes = send(&mut f, CLIENT, &mut vec![]);
    ack.extend(response(&probes, PORT));
    receive(&mut f, PORT, 2, &ack);
    let packets = send(&mut f, CLIENT, &mut vec![]);
    assert_eq!(active(&f), PORT.parse::<SocketAddr>().unwrap());
    assert!(packets.iter().any(|p| p.payload.starts_with(&[2, 2])));
}

#[test]
fn permanent_send_error_drops_the_old_path_probe_without_losing_the_new_path() {
    let mut f = established();
    receive(&mut f, PORT, 1, REQUEST);
    let conn = &mut f.server.connections.values_mut().next().unwrap().conn;
    let mut reply = None;
    conn.drive_with_scratch(
        &f.server.service,
        |to, bytes| {
            if to == f.route {
                return Err(io::ErrorKind::AddrNotAvailable.into());
            }
            let header = packet::parse(bytes, CLIENT.len()).unwrap();
            let (_, payload) = packet::open(&header, &f.app.remote, 0).unwrap();
            let mut data = payload[..9].to_vec();
            data[0] = 0x1b;
            reply = Some(data);
            Ok(bytes.len())
        },
        f.now,
        Waker::noop(),
        &mut vec![],
        &mut f.server.send_scratch,
    )
    .unwrap();
    receive(&mut f, PORT, 2, &reply.unwrap());
    let mut events = vec![];
    let packets = send(&mut f, CLIENT, &mut events);
    assert_eq!(events, [4]);
    assert!(packets.iter().all(|p| p.peer != f.route.peer));
}

#[test]
fn peer_close_after_rebinding_does_not_wait_for_a_response() {
    let mut f = established();
    receive(&mut f, PORT, 1, &[0x1c, 0, 0, 0]);
    f.server.tick(|_| None).unwrap();
    assert_eq!(f.server.connection_count(), 0);
    assert!(f.server.aliases.is_empty());
}

#[test]
fn reordered_retirements_in_a_single_validation_batch_replace_both_server_ids() {
    let mut f = established();
    let primary = *f.server.connections.keys().next().unwrap();
    let spare = *f.server.aliases.keys().find(|&&id| id != primary).unwrap();
    receive(&mut f, PORT, 2, &[0x19, 1]);
    let probes = send(&mut f, CLIENT, &mut vec![]);
    let wire = packet::seal(
        Level::Application,
        &spare,
        CLIENT,
        1,
        &[0x19, 0],
        &f.app.local,
    )
    .unwrap();
    f.server.receive(
        &mut |_| None,
        Route {
            peer: PORT.parse().unwrap(),
            ..f.route
        },
        &wire,
        f.now,
    );
    receive(&mut f, PORT, 3, &response(&probes, PORT));
    let packets = send(&mut f, CLIENT, &mut vec![]);
    assert_eq!(
        packets
            .iter()
            .filter(|p| p
                .payload
                .windows(4)
                .any(|b| matches!(b, [0x18, 2 | 3, 0, 16])))
            .count(),
        2
    );
    assert!(!f.server.aliases.contains_key(&spare));
}

#[test]
fn rebinding_just_before_idle_timeout_leaves_time_to_validate() {
    let mut f = established();
    let deadline = f
        .server
        .connections
        .values()
        .next()
        .unwrap()
        .conn
        .deadline(&f.server.service.config);
    f.now = deadline - Duration::from_millis(1);
    receive(&mut f, PORT, 1, REQUEST);
    let mut events = vec![];
    let probes = send(&mut f, CLIENT, &mut events);
    f.now += Duration::from_millis(10);
    receive(&mut f, PORT, 2, &response(&probes, PORT));
    assert_eq!(active(&f), PORT.parse::<SocketAddr>().unwrap());
    send(&mut f, CLIENT, &mut events);
    assert_eq!(events, [4]);
}

#[test]
fn full_candidate_buffer_still_answers_challenges_without_acknowledging_discarded_streams() {
    let mut f = established();
    for pn in 1..=8 {
        receive(&mut f, PORT, pn, &[1]);
    }
    let challenge = [b"\x1a12345678".as_slice(), REQUEST].concat();
    receive(&mut f, PORT, 9, &challenge);
    receive(&mut f, PORT, 9, &challenge);
    let mut events = vec![];
    let probes = send(&mut f, CLIENT, &mut events);
    let count = probes
        .iter()
        .filter(|p| p.peer != f.route.peer)
        .flat_map(|p| p.payload.windows(9))
        .filter(|&s| s == b"\x1b12345678")
        .count();
    assert_eq!(count, 1);
    receive(&mut f, PORT, 10, &response(&probes, PORT));
    assert_eq!(active(&f), PORT.parse::<SocketAddr>().unwrap());
    let replies = send(&mut f, CLIENT, &mut events);
    assert!(events.is_empty());
    // ACK for 10 and 0..=8 with a gap for 9.
    assert!(
        replies
            .iter()
            .any(|p| p.payload.starts_with(&[2, 10, 0, 1, 0, 0, 8]))
    );
    receive(&mut f, PORT, 11, REQUEST);
    send(&mut f, CLIENT, &mut events);
    assert_eq!(events, [4]);
}

#[test]
fn timed_out_candidate_does_not_restart_on_reordered_data() {
    let mut f = established();
    f.server.service.config.idle_timeout_ms = 15_000;
    f.server.service.config.keep_alive_timeout_ms = 15_000;
    receive(&mut f, PORT, 9, &[1]);
    send(&mut f, CLIENT, &mut vec![]);
    f.now += Duration::from_secs(4);
    receive(&mut f, ADDRESS, 8, REQUEST);
    let sent = send(&mut f, CLIENT, &mut vec![]);
    assert!(sent.iter().all(|p| p.peer == f.route.peer));
    receive(&mut f, ADDRESS, 10, REQUEST);
    let probes = send(&mut f, CLIENT, &mut vec![]);
    receive(&mut f, ADDRESS, 11, &response(&probes, ADDRESS));
    assert_eq!(active(&f), ADDRESS.parse::<SocketAddr>().unwrap());
}

#[test]
fn pending_old_path_probe_does_not_use_a_retired_destination() {
    let mut f = established();
    receive(&mut f, PORT, 1, &[1]);
    let mut retire = vec![0x18, 1, 1, 5];
    retire.extend(b"spare");
    retire.extend([7; 16]);
    receive(&mut f, PORT, 2, &retire);
    let conn = &mut f.server.connections.values_mut().next().unwrap().conn;
    let mut sent = vec![];
    conn.drive_with_scratch(
        &f.server.service,
        |route, packet| {
            assert_eq!(
                &packet[1..6],
                b"spare",
                "retired client CID sent on {:?}",
                route.peer
            );
            sent.push(route.peer);
            Ok(packet.len())
        },
        f.now,
        Waker::noop(),
        &mut vec![],
        &mut f.server.send_scratch,
    )
    .unwrap();
    assert!(sent.contains(&PORT.parse().unwrap()));
}

#[test]
fn a_blocked_previous_path_probe_must_not_retry_after_cid_retirement() {
    let mut f = established();
    let primary = *f.server.connections.keys().next().unwrap();
    let spare = *f.server.aliases.keys().find(|&&id| id != primary).unwrap();
    let alternate = Route {
        peer: ADDRESS.parse().unwrap(),
        ..f.route
    };
    let incoming = |f: &mut Flight, pn, data: &[u8]| {
        let wire =
            packet::seal(Level::Application, &spare, CLIENT, pn, data, &f.app.local).unwrap();
        f.server.receive(&mut |_| None, alternate, &wire, f.now);
    };
    let mut check = b"\x1a12345678\x18\x01\x00\x05spare".to_vec();
    check.extend([7; 16]);
    incoming(&mut f, 1, &check);
    let mut response = response(&send(&mut f, b"spare", &mut vec![]), ADDRESS);
    response.push(1);
    incoming(&mut f, 2, &response);
    assert_eq!(active(&f), alternate.peer);
    let mut retired = false;
    let conn = &mut f.server.connections.values_mut().next().unwrap().conn;
    conn.drive_with_scratch(
        &f.server.service,
        |route, bytes| {
            if route == f.route {
                return Err(io::ErrorKind::WouldBlock.into());
            }
            let header = packet::parse(bytes, 5).unwrap();
            let (_, data) = packet::open(&header, &f.app.remote, 0).unwrap();
            retired |= data.windows(2).any(|pair| pair == [0x19, 0]);
            Ok(bytes.len())
        },
        f.now,
        Waker::noop(),
        &mut vec![],
        &mut f.server.send_scratch,
    )
    .unwrap();
    assert!(retired);
    f.now += Duration::from_millis(2);
    let retries = send(&mut f, b"spare", &mut vec![]);
    assert!(retries.iter().all(|p| p.peer == alternate.peer));
}

#[test]
fn admission_refusal_drops_pending_data_and_preserves_the_original_connection() {
    let mut f = established();
    f.server.service.app.refuse_migration = true;
    let mut events = vec![];
    receive(&mut f, ADDRESS, 3, REQUEST);
    let probes = send(&mut f, CLIENT, &mut events);
    receive(&mut f, ADDRESS, 4, &response(&probes, ADDRESS));
    assert_eq!(active(&f), f.route.peer);
    assert!(events.is_empty());
    // A delayed packet cannot immediately restart the rejected migration.
    receive(&mut f, ADDRESS, 2, REQUEST);
    receive(&mut f, ORIGINAL_PEER, 5, REQUEST);
    let sent = send(&mut f, CLIENT, &mut events);
    assert_eq!(events, [4]);
    assert!(sent.iter().all(|p| p.peer == f.route.peer));
    assert_eq!(f.server.connection_count(), 1);
}

#[test]
fn migration_completes_with_only_a_replacement_cid_in_the_new_flight() {
    let mut f = established();
    let primary = *f.server.connections.keys().next().unwrap();
    let spare = *f.server.aliases.keys().find(|&&id| id != primary).unwrap();
    let alternate = Route {
        peer: ADDRESS.parse().unwrap(),
        ..f.route
    };
    let incoming = |f: &mut Flight, pn, data: &[u8]| {
        let wire =
            packet::seal(Level::Application, &spare, CLIENT, pn, data, &f.app.local).unwrap();
        f.server.receive(&mut |_| None, alternate, &wire, f.now);
    };
    let mut request = b"\x18\x01\x01\x05spare".to_vec();
    request.extend([7; 16]);
    request.extend(REQUEST);
    incoming(&mut f, 1, &request);
    let mut events = vec![];
    let probes = send(&mut f, b"spare", &mut events);
    assert_eq!(probes.len(), 1);
    assert!(events.is_empty());
    incoming(&mut f, 2, &response(&probes, ADDRESS));
    assert_eq!(active(&f), alternate.peer);
    let replies = send(&mut f, b"spare", &mut events);
    assert!(replies.iter().all(|p| p.peer == alternate.peer));
    assert_eq!(events, [4]);
}

#[test]
fn reordered_mixed_challenge_gets_a_response_but_cannot_reverse_migration() {
    let mut f = established();
    receive(&mut f, ORIGINAL_PEER, 6, &[1]);
    let challenge = [b"\x1a12345678".as_slice(), REQUEST].concat();
    receive(&mut f, PORT, 5, &challenge);
    receive(&mut f, PORT, 5, &challenge);
    let mut events = vec![];
    let packets = send(&mut f, CLIENT, &mut events);
    assert_eq!(
        packets
            .iter()
            .filter(|p| p.peer != f.route.peer)
            .flat_map(|p| p.payload.windows(9))
            .filter(|&s| s == b"\x1b12345678")
            .count(),
        1
    );
    receive(&mut f, PORT, 7, &response(&packets, PORT));
    assert_eq!(active(&f), f.route.peer);
    send(&mut f, CLIENT, &mut events);
    assert!(events.is_empty());
    receive(&mut f, ORIGINAL_PEER, 8, REQUEST);
    send(&mut f, CLIENT, &mut events);
    assert_eq!(events, [4]);
}
