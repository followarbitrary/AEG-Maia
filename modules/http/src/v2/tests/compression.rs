use super::*;

// These small responses always fit in a single HEADERS frame.
fn blocks(mut wire: &[u8]) -> Vec<&[u8]> {
    let mut blocks = Vec::new();
    while !wire.is_empty() {
        let frame = parse(wire).unwrap().unwrap();
        if frame.kind == HEADERS {
            assert_ne!(frame.flags & END_HEADERS, 0);
            blocks.push(frame.payload);
        }
        wire = &wire[9 + frame.payload.len()..];
    }
    blocks
}

#[test]
fn cached_get_uses_the_new_request_id_in_response_headers_and_logs() {
    let mut client = Client::new();
    client.cfg.routes.push(crate::RouteConfig {
        cache: Some(Default::default()),
        body: "ok".into(),
        ..Default::default()
    });
    let router = crate::Router::new(&client.cfg).unwrap();
    for (ms, id) in [(0, 1), (2, 3)] {
        headers(&mut client.peer.input, id, true, b"\x82\x86\x84\x01\x01a");
        assert!(client.tick_with(ms, &router));
        assert!(client.tick_with(ms + 1, &router));
    }
    let frames = blocks(&client.peer.wire);
    assert_eq!(frames.len(), 2);
    assert_ne!(client.logs[0].request_id, client.logs[1].request_id);
    let mut decoder = hpack::Decoder::default();
    for (index, block) in frames.into_iter().enumerate() {
        let fields = decoder.decode(block, 1024).unwrap().unwrap();
        let id = &client.logs[index].request_id;
        assert_eq!(fields[0].1, b"200");
        assert_eq!(
            fields.iter().any(|(name, _)| name.as_ref() == b"age"),
            index == 1
        );
        assert!(fields.contains(&(b"x-request-id".into(), id.as_bytes().to_vec())));
    }
}

#[test]
fn queued_headers_still_populate_the_table_after_a_stream_reset() {
    let mut client = Client::new();
    assert!(client.tick(0));
    client.peer.blocked = true;
    headers(&mut client.peer.input, 1, true, POST);
    assert!(client.tick(1));
    reset(&mut client.peer.input, 1, CANCEL);
    headers(&mut client.peer.input, 3, true, POST);
    assert!(client.tick(2));
    client.peer.blocked = false;
    assert!(client.tick(3));
    let frames = blocks(&client.peer.wire);
    assert_eq!(frames.len(), 2);
    let mut decoder = hpack::Decoder::default();
    for block in &frames {
        let fields = decoder.decode(block, 1024).unwrap().unwrap();
        assert!(
            fields
                .iter()
                .any(|(n, v)| n.as_ref() == b"content-type" && v == b"text/plain; charset=utf-8")
        );
    }
    assert!(frames[1].len() < frames[0].len());
    assert_eq!(hpack::Decoder::default().decode(frames[1], 1024), Err(()));
}

#[test]
fn smallest_and_final_capacity_follow_acks_on_the_next_interim_response() {
    let mut client = Client::new();
    assert!(client.tick(0));
    client.peer.wire.clear();
    for (ms, capacity) in [128_u32, 0, 64, u32::MAX].into_iter().enumerate() {
        let mut payload = [0, 1, 0, 0, 0, 0];
        payload[2..].copy_from_slice(&capacity.to_be_bytes());
        push(&mut client.peer.input, SETTINGS, 0, 0, &payload);
        assert!(client.tick(ms as u64 + 1));
    }
    headers(
        &mut client.peer.input,
        1,
        false,
        b"\x83\x86\x84\x01\x01a\x0f\x14\x0c100-continue",
    );
    assert!(client.tick(5));
    push(&mut client.peer.input, DATA, END_STREAM, 1, &[]);
    assert!(client.tick(6));
    let mut wire = client.peer.wire.as_slice();
    for _ in 0..4 {
        let frame = parse(wire).unwrap().unwrap();
        assert_eq!((frame.kind, frame.flags), (SETTINGS, ACK));
        wire = &wire[9..];
    }
    let frames = blocks(wire);
    assert_eq!(frames.len(), 2);
    assert_eq!(frames[0], b"\x20\x3f\xe1\x1f\x08\x03100");
    assert_eq!(frames[1][0], 0x88);
}

#[test]
fn zero_capacity_forces_literals_until_the_table_is_reenabled() {
    let mut client = Client::new();
    for (ms, id) in [1, 3, 5, 7, 9].into_iter().enumerate() {
        match id {
            3 => push(&mut client.peer.input, SETTINGS, 0, 0, &[0, 1, 0, 0, 0, 0]),
            7 => push(&mut client.peer.input, SETTINGS, 0, 0, &[0, 1, 0, 0, 1, 0]),
            _ => {}
        }
        headers(&mut client.peer.input, id, true, POST);
        assert!(client.tick(ms as u64));
    }
    let frames = blocks(&client.peer.wire);
    assert_eq!(frames.len(), 5);
    assert!(frames[1].starts_with(b"\x20\x88"));
    assert!(frames[3].starts_with(b"\x3f\xe1\x01\x88"));
    let mut decoder = hpack::Decoder::default();
    for (i, block) in frames.iter().enumerate() {
        decoder.decode(block, 1024).unwrap().unwrap();
        assert_eq!(decoder.decode(&[0xbe], 1024).is_err(), matches!(i, 1 | 2));
    }
    assert_eq!(hpack::Decoder::default().decode(frames[4], 1024), Err(()));
}

#[test]
fn an_unaffordable_body_does_not_commit_its_original_headers() {
    struct Custom(usize);
    impl Handler for Custom {
        fn handle(&self, _: &HttpContext) -> Response {
            Response {
                status: 200,
                headers: vec![crate::Header {
                    name: "server".into(),
                    value: "custom".into(),
                }],
                body: vec![1; self.0].into(),
            }
        }
    }
    let mut client = Client::new();
    assert!(client.tick(0));
    let mut held = client.session.lease.for_stream().unwrap();
    assert!(held.retain(held.buffer_limit() - CHUNK));
    headers(&mut client.peer.input, 1, true, POST);
    assert!(client.tick_with(1, &Custom(CHUNK)));
    drop(held);
    headers(&mut client.peer.input, 3, true, POST);
    assert!(client.tick_with(2, &Custom(0)));
    let frames = blocks(&client.peer.wire);
    assert_eq!(frames.len(), 2);
    let mut decoder = hpack::Decoder::default();
    let first = decoder.decode(frames[0], 1024).unwrap().unwrap();
    assert_eq!(first[0].1, b"503");
    assert!(!first.iter().any(|(n, _)| n.as_ref() == b"server"));
    let second = decoder.decode(frames[1], 1024).unwrap().unwrap();
    assert_eq!(second[0].1, b"200");
    assert!(
        second
            .iter()
            .any(|(n, v)| n.as_ref() == b"server" && v == b"custom")
    );
}

#[test]
fn spare_table_slots_are_charged_or_compacted_without_losing_live_entries() {
    for pressure in [false, true] {
        let mut client = Client::new();
        assert!(client.tick(0));
        let mut held = client.session.lease.for_stream().unwrap();
        let available = held.buffer_limit();
        if pressure {
            assert!(held.retain(available));
        }

        // Grow the deque, then replace many small entries with one large
        // field while both tables still fit the 4096-byte protocol limit.
        let codec = &mut client.session.hpack;
        let mut request = b"\x40\x01x\x01a".repeat(120);
        request.extend_from_slice(b"\x7e\x7f\xa1\x1e"); // 4000 bytes
        request.resize(request.len() + 4000, b'b');
        assert_eq!(codec.decoder.decode(&request, 0), Ok(None));
        let fields = [crate::Header {
            name: "server".into(),
            value: "v".repeat(4000),
        }];
        codec.encoder.encode(200, &fields);
        let extra = codec.extra_capacity();
        assert!(extra > 0);
        assert!(client.tick(1));
        let codec = &mut client.session.hpack;
        let expected = if pressure { 0 } else { extra };
        assert_eq!(codec.extra_capacity(), expected);
        assert_eq!(held.buffer_limit(), available - expected);
        assert_eq!(codec.encoder.encode(200, &fields), b"\x88\xbe");
        let live = codec.decoder.decode(&[0xbe], 4096).unwrap().unwrap();
        assert_eq!(live[0].1, vec![b'b'; 4000]);
    }
}
