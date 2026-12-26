use super::*;
use std::io::Read;

fn status(code: &[u8]) -> Vec<u8> {
    headers(&[(b":status", code)])
}

fn receive(
    response: &mut Response,
    mut input: &[u8],
    fin: bool,
    out: &mut [u8],
) -> io::Result<Reply> {
    response.receive(
        &mut Control::upstream(),
        |bytes| {
            if input.is_empty() && !fin {
                return Err(ErrorKind::WouldBlock.into());
            }
            input.read(bytes)
        },
        out,
        Waker::noop(),
    )
}

#[test]
fn connect_waits_for_complete_positive_setting_and_peer_header_limit() {
    let mut control = Control::upstream();
    let mut stream = UniStream::default();
    for byte in settings(257, 0, true) {
        assert!(!control.ready(256, true).unwrap());
        assert!(!control.ready(256, false).unwrap());
        stream.feed(&[byte], false, &mut control).unwrap();
    }
    assert!(control.ready(257, true).unwrap());
    assert!(control.ready(257, false).unwrap());
    assert!(control.accepting());
    assert!(control.ready(258, true).is_err());
    assert!(control.ready(258, false).is_err());
    for payload in [&[][..], &[8, 0]] {
        let mut control = Control::upstream();
        let mut input = vec![0];
        input.extend(frame(SETTINGS, payload));
        UniStream::default()
            .feed(&input, false, &mut control)
            .unwrap();
        assert!(control.ready(0, true).is_err());
        assert!(control.ready(0, false).unwrap());
        assert!(control.accepting());
    }
    for payload in [[8, 2].as_slice(), &[8, 1, 8, 1]] {
        let mut input = vec![0];
        input.extend(frame(SETTINGS, payload));
        assert_eq!(
            UniStream::default().feed(&input, false, &mut Control::upstream()),
            Err(SETTINGS_ERROR)
        );
    }
}

#[test]
fn goaway_and_push_limits_obey_client_stream_ids() {
    let mut control = Control::upstream();
    let mut stream = UniStream::default();
    stream
        .feed(&settings(16_384, 0, true), false, &mut control)
        .unwrap();
    stream.feed(&goaway(4), false, &mut control).unwrap();
    assert!(!control.accepting());
    assert_eq!(control.goaway, Some(4));
    stream.feed(&goaway(0), false, &mut control).unwrap();
    assert_eq!(control.goaway, Some(0));
    for (illegal, reason) in [
        (goaway(1), ID_ERROR),
        (frame(MAX_PUSH_ID, &[0]), FRAME_UNEXPECTED),
    ] {
        let mut input = settings(16_384, 0, true);
        input.extend(illegal);
        assert_eq!(
            UniStream::default().feed(&input, false, &mut Control::upstream()),
            Err(reason)
        );
    }
}

#[test]
fn static_qpack_allows_idle_peer_streams_and_rejects_inserts() {
    let mut bytes = preface();
    assert_eq!(bytes.remove(0), 0);
    let mut stream = bytes.as_slice();
    assert_eq!(varint(&mut stream), Some(SETTINGS));
    assert_eq!(varint(&mut stream), Some(stream.len() as u64));
    assert_eq!(&stream[..5], [1, 0, 7, 0, 6]);
    stream = &stream[5..];
    assert_eq!(varint(&mut stream), Some(MAX_RESPONSE_HEADER_BYTES as u64));
    assert!(stream.is_empty());
    let mut control = Control::upstream();
    let mut encoder = UniStream::default();
    encoder.feed(&[2, 0x20], false, &mut control).unwrap();
    UniStream::default()
        .feed(&[3], false, &mut control)
        .unwrap();
    assert_eq!(
        encoder.feed(&[0x21], false, &mut control),
        Err(QPACK_ENCODER_STREAM_ERROR)
    );
    assert_eq!(
        UniStream::default().feed(&[2], false, &mut control),
        Err(STREAM_CREATION_ERROR)
    );
    assert_eq!(
        encoder.feed(&[], true, &mut control),
        Err(CLOSED_CRITICAL_STREAM)
    );
}

#[test]
fn fragmented_head_ignores_extensions_and_preserves_coalesced_data_under_backpressure() {
    let mut response = Response::new(true);
    let mut input = [
        status(b"103"),
        frame(0x21, b"padding"),
        headers(&[(b":status", b"202"), (b"x-origin", &[b'a'; 80])]),
    ]
    .concat();
    let last = input.pop().unwrap();
    for byte in input {
        assert_eq!(
            receive(&mut response, &[byte], false, &mut [])
                .unwrap_err()
                .kind(),
            ErrorKind::WouldBlock
        );
    }
    let wire = [vec![last], data(b""), data(b"abcd"), data(b"e")].concat();
    let Reply::Head(fields) = receive(&mut response, &wire, false, &mut []).unwrap() else {
        panic!()
    };
    assert_eq!(fields[0].1, b"202");
    assert!(response.established());
    let mut out = [0; 2];
    for expected in [&b"ab"[..], b"cd", b"e"] {
        let Reply::Data(n) = receive(&mut response, &[], true, &mut out).unwrap() else {
            panic!()
        };
        assert_eq!(&out[..n], expected);
    }
    assert!(matches!(
        receive(&mut response, &[], true, &mut out),
        Ok(Reply::Data(0))
    ));
    assert_eq!(response.buffered_bytes(), DATA_BATCH);
}

#[test]
fn refusal_body_can_have_trailers_but_no_more_data() {
    for tail in [vec![], data(b"bad"), headers(&[])] {
        let mut response = Response::new(true);
        let wire = [
            status(b"403"),
            data(b"no"),
            headers(&[(b"x-end", b"ok")]),
            tail.clone(),
        ]
        .concat();
        assert!(matches!(
            receive(&mut response, &wire, true, &mut []),
            Ok(Reply::Head(_))
        ));
        assert!(!response.established());
        let mut out = [0; 2];
        assert!(matches!(
            receive(&mut response, &[], true, &mut out),
            Ok(Reply::Data(2))
        ));
        assert_eq!(&out, b"no");
        let end = receive(&mut response, &[], true, &mut out);
        if tail.is_empty() {
            assert!(matches!(end, Ok(Reply::Data(0))));
        } else {
            assert_eq!(end.unwrap_err().kind(), INVALID);
        }
    }
}

#[test]
fn invalid_sequences_and_oversized_heads_do_not_open_the_tunnel() {
    let mut overlong = vec![HEADERS as u8];
    put((MAX_RESPONSE_HEADER_BYTES * 4 + 17) as u64, &mut overlong);
    for wire in [
        data(b""),
        frame(SETTINGS, &[]),
        frame(PUSH_PROMISE, &[0]),
        frame(HEADERS, &[1, 0, 0xd9]),
        status(b"101"),
        status(b"000"),
        status(b"600"),
        headers(&[(b":status", b"103"), (b"connection", b"close")]),
        status(b"103").repeat(9),
        headers(&[
            (b":status", b"200"),
            (b"x-over", &[b'x'; MAX_RESPONSE_HEADER_BYTES]),
        ]),
        overlong,
    ] {
        assert_eq!(
            receive(&mut Response::new(true), &wire, false, &mut [])
                .unwrap_err()
                .kind(),
            INVALID
        );
    }
}

#[test]
fn fin_is_invalid_on_success_head_or_mid_frame() {
    assert_eq!(
        receive(&mut Response::new(true), &status(b"200"), true, &mut [])
            .unwrap_err()
            .kind(),
        ErrorKind::UnexpectedEof
    );
    for tail in [vec![0x40], vec![0], vec![0, 1], headers(&[])] {
        let mut response = Response::new(true);
        let wire = [status(b"200"), tail].concat();
        assert!(matches!(
            receive(&mut response, &wire, true, &mut []),
            Ok(Reply::Head(_))
        ));
        assert!(receive(&mut response, &[], true, &mut [0; 1]).is_err());
    }
}
