//! Resume a real TLS 1.3 ticket, protecting the client's 0-RTT independently
//! from the server packet parser. The test application is never called early.
use super::*;

fn connect(config: Arc<rustls::ClientConfig>) -> quic::ClientConnection {
    quic::ClientConnection::new(
        config,
        quic::Version::V1,
        "localhost".try_into().unwrap(),
        PARAMS.to_vec(),
    )
    .unwrap()
}

fn ticket() -> (Arc<rustls::ServerConfig>, quic::ClientConnection) {
    let (mut tls, mut config) = handshake::tests::configs(ALPN);
    Arc::get_mut(&mut config).unwrap().enable_early_data = true;
    let server = Arc::get_mut(&mut tls).unwrap();
    server.max_early_data_size = u32::MAX;
    server.send_tls13_tickets = 1;
    let mut client = connect(config.clone());
    let mut flight = client_flight(vec![], flows::WINDOW, tls.clone(), &mut client, &[]);
    finish(&mut flight);
    let mut messages = Vec::new();
    for packet in drive(&mut flight.server, &mut vec![], flight.now) {
        let h = packet::parse(&packet, CLIENT.len()).unwrap();
        let (_, payload) = packet::open(&h, &flight.app.remote, 0).unwrap();
        if payload.first() == Some(&6) {
            crypto_bytes(&payload, &mut messages);
        }
    }
    assert!(!messages.is_empty());
    client
        .read_hs_in_space(&messages, quic::Space::ApplicationData)
        .unwrap();
    let resumed = connect(config);
    assert!(resumed.zero_rtt_keys().is_some());
    (tls, resumed)
}

fn finish(f: &mut Flight) {
    let len = packet::parse(&f.datagram, size_of::<Cid>()).unwrap().len;
    f.server
        .receive(&mut |_| None, f.route, &f.datagram[..len], f.now);
}

fn early(client: &quic::ClientConnection, pn: u8, frames: &[u8]) -> Vec<u8> {
    early_with_header(&client.zero_rtt_keys().unwrap(), pn, frames, 0xd0, ORIGINAL)
}

fn early_with_header(
    keys: &quic::DirectionalKeys,
    pn: u8,
    frames: &[u8],
    first_byte: u8,
    dcid: &[u8],
) -> Vec<u8> {
    let width = usize::from(first_byte & 3) + 1;
    let mut header = vec![first_byte, 0, 0, 0, 1, dcid.len() as u8];
    header.extend(dcid);
    header.push(CLIENT.len() as u8);
    header.extend(CLIENT);
    let mut payload = frames.to_vec();
    payload.resize(frames.len().max(4 - width), 0);
    put(
        (width + payload.len() + keys.packet.tag_len()) as u64,
        &mut header,
    );
    let offset = header.len();
    header.extend(&u32::from(pn).to_be_bytes()[4 - width..]);
    let tag = keys
        .packet
        .encrypt_in_place(pn as u64, &header, &mut payload)
        .unwrap();
    payload.extend(tag.as_ref());
    let (prefix, number) = header.split_at_mut(offset);
    keys.header
        .encrypt_in_place(
            &payload[4 - width..][..keys.header.sample_len()],
            &mut prefix[0],
            number,
        )
        .unwrap();
    header.extend(payload);
    header
}

const REQUEST: &[u8] = b"\x0a\x02\x04echo\x0b\x00\x02ok";

#[test]
fn zero_rtt_without_keys_does_not_hide_a_coalesced_initial() {
    let (tls, mut client) = ticket();
    let mut datagram = early(&client, 0, REQUEST);
    let mut hello = vec![];
    assert!(client.write_hs(&mut hello).is_none());
    datagram.extend(
        packet::seal(
            Level::Initial,
            ORIGINAL,
            CLIENT,
            0,
            &crypto(&hello),
            &packet::initial(ORIGINAL).remote,
        )
        .unwrap(),
    );
    let mut server = Server::new(
        test_config(),
        tls,
        Echo::default(),
        vec![],
        TimerService::new(),
    );
    let route = Route {
        socket: 0,
        peer: "127.0.0.1:29000".parse().unwrap(),
        local: None,
    };
    let now = Instant::now();
    server.receive(&mut |_| Some(TestBudget::default()), route, &datagram, now);
    assert_eq!(server.connection_count(), 1);
    assert!(!drive(&mut server, &mut vec![], now).is_empty());
    assert_eq!(server.service.app.streams.load(Ordering::Relaxed), 0);
}

fn probe_other_path(f: &mut Flight, mut datagram: Vec<u8>) {
    let id = f.server.connections.keys().next().unwrap();
    datagram.extend(
        packet::seal(
            Level::Application,
            id,
            CLIENT,
            1,
            b"\x1a12345678",
            &f.app.local,
        )
        .unwrap(),
    );
    let other = Route {
        peer: "127.0.0.1:29001".parse().unwrap(),
        ..f.route
    };
    f.server.receive(&mut |_| None, other, &datagram, f.now);
}

#[test]
fn first_one_rtt_on_a_probing_path_also_bounds_original_path_zero_rtt() {
    let (tls, mut client) = ticket();
    let earlier = early(&client, 0, REQUEST);
    let later = early(&client, 2, REQUEST);
    let mut f = client_flight(vec![], flows::WINDOW, tls, &mut client, &[]);
    finish(&mut f);
    probe_other_path(&mut f, vec![]);
    f.server.receive(&mut |_| None, f.route, &later, f.now);
    let mut events = vec![];
    drive(&mut f.server, &mut events, f.now);
    assert!(events.is_empty());
    f.server.receive(&mut |_| None, f.route, &earlier, f.now);
    drive(&mut f.server, &mut events, f.now);
    assert_eq!(events, [0]);
}

#[test]
fn wrong_path_zero_rtt_does_not_hide_a_coalesced_one_rtt_probe() {
    let (tls, mut client) = ticket();
    let keys = client.zero_rtt_keys().unwrap();
    let mut f = client_flight(vec![], flows::WINDOW, tls, &mut client, &[]);
    finish(&mut f);
    let id = f.server.connections.keys().next().unwrap();
    let datagram = early_with_header(&keys, 0, REQUEST, 0xd0, id);
    probe_other_path(&mut f, datagram);
    let mut events = vec![];
    let packets = drive(&mut f.server, &mut events, f.now);
    assert!(events.is_empty());
    assert!(packets.iter().any(|bytes| {
        let h = packet::parse(bytes, CLIENT.len()).unwrap();
        let (_, frames) = packet::open(&h, &f.app.remote, 0).unwrap();
        frames.windows(9).any(|frame| frame == b"\x1b12345678")
    }));
}

#[test]
fn coalesced_zero_rtt_waits_for_finished_and_shares_packet_numbers() {
    let (tls, mut client) = ticket();
    let data = early(&client, 0, REQUEST);
    let mut f = client_flight(vec![], flows::WINDOW, tls, &mut client, &data);
    assert!(client.is_early_data_accepted());
    finish(&mut f);
    let mut events = vec![];
    let packets = drive(&mut f.server, &mut events, f.now);
    assert_eq!(events, [0]);
    let first = packet::parse(&packets[0], CLIENT.len()).unwrap();
    assert!(
        packet::open(&first, &f.app.remote, 0)
            .unwrap()
            .1
            .starts_with(&[2, 0, 0, 0, 0])
    );
    let id = f.server.connections.keys().next().unwrap();
    let dup = packet::seal(Level::Application, id, CLIENT, 0, &[5, 0, 0], &f.app.local).unwrap();
    f.server.receive(&mut |_| None, f.route, &dup, f.now);
    assert_eq!(f.server.service.app.resets.load(Ordering::Relaxed), 0);
}

#[test]
fn rejected_zero_rtt_leaves_the_same_stream_available_in_one_rtt() {
    let (mut tls, mut client) = ticket();
    let data = early(&client, 0, REQUEST);
    Arc::make_mut(&mut tls).max_early_data_size = 0;
    let mut f = client_flight(vec![], flows::WINDOW, tls, &mut client, &data);
    assert!(!client.is_early_data_accepted());
    finish(&mut f);
    let mut events = vec![];
    drive(&mut f.server, &mut events, f.now);
    assert!(events.is_empty());
    let id = f.server.connections.keys().next().unwrap();
    let retry = packet::seal(Level::Application, id, CLIENT, 1, REQUEST, &f.app.local).unwrap();
    f.server.receive(&mut |_| None, f.route, &retry, f.now);
    drive(&mut f.server, &mut events, f.now);
    assert_eq!(events, [0]);
}

#[test]
fn reordered_zero_rtt_is_bounded_to_the_original_path_and_key_lifetime() {
    let (tls, mut client) = ticket();
    let request = early(&client, 0, REQUEST);
    let late = early(&client, 1, &[0x0b, 4, 1, 0]);
    let mut f = client_flight(vec![], flows::WINDOW, tls, &mut client, &[]);
    assert!(client.is_early_data_accepted());
    finish(&mut f);
    let id = f.server.connections.keys().next().unwrap();
    let ping = packet::seal(Level::Application, id, CLIENT, 2, &[1], &f.app.local).unwrap();
    let mut events = vec![];
    f.server.receive(&mut |_| None, f.route, &ping, f.now);
    let other = Route {
        peer: "127.0.0.1:29001".parse().unwrap(),
        ..f.route
    };
    f.server.receive(&mut |_| None, other, &request, f.now);
    let mut corrupt = request.clone();
    *corrupt.last_mut().unwrap() ^= 1;
    f.server.receive(&mut |_| None, f.route, &corrupt, f.now);
    drive(&mut f.server, &mut events, f.now);
    assert!(events.is_empty());
    f.server.receive(&mut |_| None, f.route, &request, f.now);
    drive(&mut f.server, &mut events, f.now);
    assert_eq!(events, [0]);
    // Expire the early keys while the connection itself remains live.
    f.server.service.config.idle_timeout_ms = 10_000;
    f.server.service.config.keep_alive_timeout_ms = 10_000;
    let now = f.now + Duration::from_secs(4);
    f.server.receive(&mut |_| None, f.route, &late, now);
    drive(&mut f.server, &mut events, now);
    assert_eq!(events, [0]);
}

#[test]
fn excess_zero_rtt_is_not_acknowledged_or_dispatched() {
    let (tls, mut client) = ticket();
    let pings: Vec<_> = (0..64).map(|pn| early(&client, pn, &[1])).collect();
    let excess = early(&client, 64, REQUEST);
    let mut f = client_flight(vec![], flows::WINDOW, tls, &mut client, &[]);
    for ping in pings {
        f.server.receive(&mut |_| None, f.route, &ping, f.now);
    }
    f.server.receive(&mut |_| None, f.route, &excess, f.now);
    finish(&mut f);
    let mut events = vec![];
    let packets = drive(&mut f.server, &mut events, f.now);
    assert!(events.is_empty());
    let first = packet::parse(&packets[0], CLIENT.len()).unwrap();
    assert!(
        packet::open(&first, &f.app.remote, 0)
            .unwrap()
            .1
            .starts_with(&[2, 63, 0, 0, 63])
    );
    let id = f.server.connections.keys().next().unwrap();
    let retry = packet::seal(Level::Application, id, CLIENT, 65, REQUEST, &f.app.local).unwrap();
    f.server.receive(&mut |_| None, f.route, &retry, f.now);
    drive(&mut f.server, &mut events, f.now);
    assert_eq!(events, [0]);
}

#[test]
fn forbidden_zero_rtt_frames_trigger_protocol_violation() {
    for kind in [2, 3, 6, 7, 0x19, 0x1b, 0x1e] {
        let (tls, mut client) = ticket();
        let data = early(&client, 0, &[1, kind]);
        let mut f = client_flight(vec![], flows::WINDOW, tls, &mut client, &data);
        finish(&mut f);
        assert_protocol_violation(&mut f);
    }
}

#[test]
fn authenticated_zero_rtt_requires_zero_reserved_bits_and_at_least_one_frame() {
    for (first, frames) in [(0xd4, &[1][..]), (0xd8, &[1][..]), (0xd3, &[][..])] {
        let (tls, mut client) = ticket();
        let packet =
            early_with_header(&client.zero_rtt_keys().unwrap(), 0, frames, first, ORIGINAL);
        let mut f = client_flight(vec![], flows::WINDOW, tls, &mut client, &[]);
        finish(&mut f);
        f.server.receive(&mut |_| None, f.route, &packet, f.now);
        assert_protocol_violation(&mut f);
    }
}

fn assert_protocol_violation(f: &mut Flight) {
    let mut packets = vec![];
    let conn = &mut f.server.connections.values_mut().next().unwrap().conn;
    let timeout = conn.drive(
        &f.server.service,
        |p| {
            packets.push(p.to_vec());
            Ok(p.len())
        },
        f.now,
        Waker::noop(),
        &mut vec![],
    );
    assert!(timeout.is_none(), "accepted an invalid 0-RTT packet");
    let h = packet::parse(&packets[0], CLIENT.len()).unwrap();
    assert_eq!(
        packet::open(&h, &f.app.remote, 0).unwrap().1,
        [0x1c, 10, 0, 0]
    );
}
