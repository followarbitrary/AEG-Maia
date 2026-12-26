use super::*;
use aeg_maia::net::{ConnectOptions, ConnectRequest, Connector, RemoteEndpoint};
use std::net::{TcpListener, TcpStream};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::task::Wake;
use std::time::{Duration, Instant};

#[derive(Default)]
struct Calls(AtomicUsize);

impl Wake for Calls {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

const ID: u32 = 1;
const ENABLE: &[u8] = &[0, 8, 0, 0, 0, 1];

fn request() -> RequestFields<'static> {
    &[
        (b":method", b"CONNECT"),
        (b":protocol", b"websocket"),
        (b":scheme", b"https"),
        (b":authority", b"origin.example"),
        (b":path", b"/socket"),
        (b"sec-websocket-version", b"13"),
    ]
}

fn upload() -> RequestFields<'static> {
    &[
        (b":method", b"POST"),
        (b":scheme", b"http"),
        (b":authority", b"origin.example"),
        (b":path", b"/upload"),
        (b"content-length", b"3"),
    ]
}

fn frame(kind: u8, flags: u8, id: u32, payload: &[u8]) -> Frame<'_> {
    Frame {
        kind,
        flags,
        id,
        payload,
    }
}

fn wait<T>(mut poll: impl FnMut() -> io::Result<Option<T>>) -> T {
    let end = Instant::now() + Duration::from_secs(3);
    loop {
        match poll() {
            Ok(Some(value)) => return value,
            Ok(None) => {}
            Err(e) if e.kind() == BLOCKED => {}
            Err(e) => panic!("unexpected HTTP/2 client error: {e:?}"),
        }
        assert!(Instant::now() < end, "no progress on loopback connection");
        std::thread::yield_now();
    }
}

fn read_frame(peer: &mut TcpStream) -> (u8, u8, u32, Vec<u8>) {
    let mut header = [0; 9];
    peer.read_exact(&mut header).unwrap();
    let mut data = vec![0; (number(&header) >> 8) as usize];
    peer.read_exact(&mut data).unwrap();
    (header[3], header[4], number(&header[5..]), data)
}

fn handshake(waker: &Waker, fields: RequestFields<'_>, settings: &[u8]) -> (Client, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = RemoteEndpoint::new(listener.local_addr().unwrap()).unwrap();
    let mut attempt = Connector::new()
        .connect(ConnectRequest::new(endpoint, ConnectOptions::default()))
        .unwrap();
    let mut peer = listener.accept().unwrap().0;
    peer.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
    peer.set_nodelay(true).unwrap();
    let socket = wait(|| attempt.poll());
    let mut client = Client::new(socket, Waker::noop()).unwrap();
    assert_eq!(client.open(fields, waker).unwrap(), Some(1));
    assert!(client.poll_head(1, false).unwrap().is_none());
    let mut preface = [0; PREFACE.len()];
    peer.read_exact(&mut preface).unwrap();
    assert_eq!(preface, PREFACE);
    assert_eq!(read_frame(&mut peer).0, SETTINGS);
    assert!(!client.started(1));

    let mut wire = vec![];
    push(&mut wire, SETTINGS, 0, 0, settings);
    peer.write_all(&wire).unwrap();
    wait(|| {
        assert!(client.poll_head(1, false)?.is_none());
        Ok(client.started(1).then_some(()))
    });
    assert_eq!(read_frame(&mut peer), (SETTINGS, ACK, 0, vec![]));
    assert_eq!(read_frame(&mut peer).0, HEADERS);
    (client, peer)
}

fn loopback(waker: &Waker, read_ahead: &[u8]) -> (Client, TcpStream) {
    let (mut client, mut peer) =
        handshake(waker, request(), &[ENABLE, &[0, 4, 0, 0, 0, 0]].concat());
    let mut wire = vec![];
    push(&mut wire, SETTINGS, ACK, 0, &[]);
    push(&mut wire, HEADERS, END_HEADERS, ID, b"\x88");
    wire.extend_from_slice(read_ahead);
    peer.write_all(&wire).unwrap();
    assert_eq!(wait(|| client.poll_head(1, false))[0].1, b"200");
    (client, peer)
}

#[test]
fn ordinary_post_can_finish_before_response_without_extended_connect() {
    let (mut client, mut peer) = handshake(Waker::noop(), upload(), &[]);
    assert!(client.open(request(), Waker::noop()).unwrap().is_none());
    let mut wire = vec![];
    push(&mut wire, SETTINGS, ACK, 0, &[]);
    push(&mut wire, HEADERS, END_HEADERS, ID, b"\x08\x03100");
    peer.write_all(&wire).unwrap();
    assert!(client.poll_head(1, false).unwrap().is_none());
    assert_eq!(client.write(1, b"abc").unwrap(), 3);
    client.shutdown(1).unwrap();
    assert!(client.deadline().is_none());
    assert_eq!(read_frame(&mut peer), (DATA, 0, ID, b"abc".to_vec()));
    assert_eq!(read_frame(&mut peer), (DATA, END_STREAM, ID, vec![]));
    wire.clear();
    push(&mut wire, HEADERS, END_HEADERS, ID, b"\x88");
    push(&mut wire, DATA, 0, ID, b"ok");
    push(
        &mut wire,
        HEADERS,
        END_HEADERS | END_STREAM,
        ID,
        b"\x00\x01x\x01y",
    );
    peer.write_all(&wire).unwrap();
    assert_eq!(wait(|| client.poll_head(1, false))[0].1, b"200");
    let mut out = [0; 2];
    assert_eq!(wait(|| client.read(1, &mut out).map(Some)), 2);
    assert_eq!(&out, b"ok");
    assert_eq!(wait(|| client.read(1, &mut out).map(Some)), 0);
    assert!(client.has_trailers(1));
    client.release(1);
    assert_eq!(client.open(upload(), Waker::noop()).unwrap(), Some(3));
}

#[test]
fn ordinary_duplex_response_data_precedes_upload_end() {
    let (mut client, mut peer) = handshake(Waker::noop(), upload(), &[]);
    assert_eq!(client.write(1, b"a").unwrap(), 1);
    assert_eq!(read_frame(&mut peer), (DATA, 0, ID, b"a".to_vec()));
    let mut wire = vec![];
    push(&mut wire, HEADERS, END_HEADERS, ID, b"\x88");
    push(&mut wire, DATA, 0, ID, b"first");
    peer.write_all(&wire).unwrap();
    assert_eq!(wait(|| client.poll_head(1, false))[0].1, b"200");
    let mut out = [0; 5];
    assert_eq!(wait(|| client.read(1, &mut out).map(Some)), 5);
    assert_eq!(&out, b"first");
    assert_eq!(wait(|| client.write(1, b"bc").map(Some)), 2);
    assert_eq!(read_frame(&mut peer), (DATA, 0, ID, b"bc".to_vec()));
    wait(|| client.shutdown(1).map(Some));
    assert_eq!(read_frame(&mut peer), (DATA, END_STREAM, ID, vec![]));
    wire.clear();
    push(&mut wire, DATA, END_STREAM, ID, b"last");
    peer.write_all(&wire).unwrap();
    assert_eq!(wait(|| client.read(1, &mut out).map(Some)), 4);
    assert_eq!(&out[..4], b"last");
    client.release(1);
    client.session.assert_accounted();
}

#[test]
fn ordinary_duplex_trailers_end_each_direction_once_without_data_credit() {
    let (mut client, mut peer) = handshake(Waker::noop(), &upload()[..4], &[0, 4, 0, 0, 0, 1]);
    assert_eq!(client.write(1, b"a").unwrap(), 1);
    assert_eq!(read_frame(&mut peer), (DATA, 0, ID, b"a".to_vec()));
    let mut wire = vec![];
    push(&mut wire, HEADERS, END_HEADERS, ID, b"\x88");
    peer.write_all(&wire).unwrap();
    assert_eq!(wait(|| client.poll_head(1, false))[0].1, b"200");

    let fields: RequestFields<'_> = &[(b"digest", b"a"), (b"digest", b"b")];
    wait(|| client.send_trailers(1, fields).map(Some));
    assert_eq!(
        read_frame(&mut peer),
        (
            HEADERS,
            END_STREAM | END_HEADERS,
            ID,
            hpack::Encoder::request(fields)
        )
    );
    client.send_trailers(1, fields).unwrap();
    client.shutdown(1).unwrap();
    assert_eq!(
        client.write(1, b"x").unwrap_err().kind(),
        ErrorKind::BrokenPipe
    );
    wire.clear();
    push(&mut wire, DATA, 0, ID, b"ok");
    let trailers = hpack::Encoder::request(&[
        (b"grpc-status", b"0"),
        (b"x-id", b"a"),
        (b"x-id", b"b"),
        (b"x-request-id", b"bad"),
    ]);
    push(&mut wire, HEADERS, END_STREAM, ID, &trailers[..2]);
    push(&mut wire, CONTINUATION, END_HEADERS, ID, &trailers[2..]);
    push(&mut wire, RST_STREAM, 0, ID, &NO_ERROR.to_be_bytes());
    peer.write_all(&wire).unwrap();
    let mut out = [0; 2];
    assert_eq!(wait(|| client.read(1, &mut out).map(Some)), 2);
    assert_eq!(&out, b"ok");
    assert_eq!(wait(|| client.read(1, &mut out).map(Some)), 0);
    client.session.assert_accounted();
    let trailers = client.take_trailers(1);
    client.session.assert_accounted();
    assert_eq!(
        trailers
            .iter()
            .map(|h| (h.name.as_str(), h.value.as_str()))
            .collect::<Vec<_>>(),
        [("grpc-status", "0"), ("x-id", "a"), ("x-id", "b")]
    );
    assert!(client.take_trailers(1).is_empty());
    assert!(client.has_trailers(1));
    client.release(1);
    assert_eq!(client.open(upload(), Waker::noop()).unwrap(), Some(3));
    assert!(client.poll_head(3, false).unwrap().is_none());
    let (kind, _, id, _) = read_frame(&mut peer);
    assert_eq!((kind, id), (HEADERS, 3));
}

#[test]
fn ordinary_trailers_only_survive_no_error_reset_during_upload() {
    let (mut client, mut peer) = handshake(Waker::noop(), upload(), &[]);
    let mut wire = vec![];
    let fields = hpack::Encoder::request(&[(b":status", b"200"), (b"grpc-status", b"14")]);
    push(&mut wire, HEADERS, END_HEADERS | END_STREAM, ID, &fields);
    push(&mut wire, RST_STREAM, 0, ID, &NO_ERROR.to_be_bytes());
    peer.write_all(&wire).unwrap();
    let head = wait(|| client.poll_head(1, false));
    assert_eq!(head[1].1, b"14");
    client.drive().unwrap();
    assert_eq!(client.write(1, b"abc").unwrap_err().kind(), BLOCKED);
    assert_eq!(client.read(1, &mut [0]).unwrap(), 0);
    client.release(1);
    client.session.assert_accounted();
    assert!(client.reusable());
}

#[test]
fn ordinary_early_response_stops_pending_upload_and_keeps_tunnels_open() {
    let mut session = connected();
    ready(&mut session, ID);
    let calls = Arc::new(Calls::default());
    assert_eq!(
        session.open(upload(), &calls.clone().into()).unwrap(),
        Some(3)
    );
    assert!(session.take_head(3).unwrap().is_none());
    while !session.output.is_empty() {
        send_next(&mut session);
    }
    // A shared driver can send HEADERS while the upload waits for setup.
    assert_eq!(calls.0.swap(0, Ordering::Relaxed), 1);
    assert!(session.take_head(3).unwrap().is_none());
    assert_eq!(session.write(3, b"a").unwrap(), 1);
    session
        .frame(&frame(HEADERS, END_STREAM | END_HEADERS, 3, b"\x89"))
        .unwrap();
    assert_eq!(calls.0.load(Ordering::Relaxed), 1);
    assert_eq!(session.write(3, b"bc").unwrap_err().kind(), BLOCKED);
    assert_eq!(session.take_head(3).unwrap().unwrap()[0].1, b"204");
    assert_eq!(session.read(3, &mut [0]).unwrap(), 0);
    session.release(3);
    let reset = send_next(&mut session);
    assert_eq!(
        parse(&reset).unwrap().unwrap(),
        frame(RST_STREAM, 0, 3, &CANCEL.to_be_bytes())
    );
    assert!(session.output.is_empty());
    assert!(session.writable(ID).unwrap());
    session.assert_accounted();
}

#[test]
fn ordinary_upload_waiting_on_partial_headers_wakes_on_completion() {
    let mut session = connected();
    let calls = Arc::new(Calls::default());
    assert_eq!(
        session.open(upload(), &calls.clone().into()).unwrap(),
        Some(3)
    );
    session.sent(1);
    assert!(session.started(3));
    assert_eq!(session.write(3, b"a").unwrap_err().kind(), BLOCKED);
    send_next(&mut session);
    assert_eq!(calls.0.load(Ordering::Relaxed), 1);
    assert_eq!(session.write(3, b"a").unwrap(), 1);
    session
        .frame(&frame(HEADERS, END_HEADERS, 3, b"\x08\x03413"))
        .unwrap();
    session.frame(&frame(DATA, END_STREAM, 3, b"no")).unwrap();
    session
        .frame(&frame(RST_STREAM, 0, 3, &NO_ERROR.to_be_bytes()))
        .unwrap();
    // Go's HTTP/2 server can reset again for DATA crossing the first
    // reset on the wire. The complete refusal is still authoritative.
    session
        .frame(&frame(RST_STREAM, 0, 3, &STREAM_CLOSED.to_be_bytes()))
        .unwrap();
    assert_eq!(session.take_head(3).unwrap().unwrap()[0].1, b"413");
    assert_eq!(session.get(3).unwrap().data, b"no");
    session.release(3);
    while !session.output.is_empty() {
        assert_eq!(
            parse(&send_next(&mut session)).unwrap().unwrap().kind,
            WINDOW_UPDATE
        );
    }
    session.assert_accounted();
}

#[test]
fn ordinary_server_reset_cancels_pending_end_only_after_complete_response() {
    for complete in [true, false] {
        let mut session = connected();
        assert_eq!(session.open(upload(), Waker::noop()).unwrap(), Some(3));
        while !session.output.is_empty() {
            send_next(&mut session);
        }
        assert_eq!(session.write(3, b"abc").unwrap(), 3);
        send_next(&mut session);
        session.end(3);
        session.get(3).unwrap().write_wait = WriteWait::Flush;
        assert!(session.take_head(3).unwrap().is_none());
        session
            .frame(&frame(HEADERS, END_HEADERS, 3, b"\x88"))
            .unwrap();
        session
            .frame(&frame(
                DATA,
                if complete { END_STREAM } else { 0 },
                3,
                b"ok",
            ))
            .unwrap();
        session
            .frame(&frame(RST_STREAM, 0, 3, &NO_ERROR.to_be_bytes()))
            .unwrap();
        assert!(session.output.is_empty());
        if complete {
            assert!(!session.get(3).unwrap().pending);
            assert_eq!(session.take_head(3).unwrap().unwrap()[0].1, b"200");
            assert_eq!(session.get(3).unwrap().data, b"ok");
            assert!(!session.has_trailers(3));
        } else {
            assert_eq!(
                session.take_head(3).unwrap_err().kind(),
                ErrorKind::ConnectionReset
            );
        }
        session.release(3);
        assert!(session.output.is_empty());
        ready(&mut session, ID);
        session.assert_accounted();
    }
}

#[test]
fn loopback_waits_for_stream_credit_while_delivering_data_and_acknowledging_pings() {
    let mut wire = vec![];
    push(&mut wire, PING, 0, 0, b"pingping");
    push(&mut wire, DATA, 0, ID, b"abc");
    let (mut client, mut peer) = loopback(Waker::noop(), &wire);
    client.interest(1, false, true);
    assert_eq!(client.write(1, b"hello").unwrap_err().kind(), BLOCKED);

    // Receive credit must make progress even while application reads are
    // paused, retaining the intervening bytes within the advertised window.
    wire.clear();
    credit(&mut wire, ID, 3);
    peer.write_all(&wire).unwrap();
    let n = wait(|| {
        client.drive()?;
        client.write(1, b"hello").map(Some)
    });
    assert_eq!(n, 3);
    assert_eq!(read_frame(&mut peer), (PING, ACK, 0, b"pingping".to_vec()));
    assert_eq!(read_frame(&mut peer), (DATA, 0, ID, b"hel".to_vec()));
    let mut out = [0; 3];
    assert_eq!(client.read(1, &mut out).unwrap(), 3);
    assert_eq!(&out, b"abc");

    wire.clear();
    push(&mut wire, DATA, END_STREAM, ID, &[]);
    peer.write_all(&wire).unwrap();
    assert_eq!(wait(|| client.read(1, &mut out).map(Some)), 0);
    // END_STREAM half-closes only the origin's sending direction. The
    // reply to a WebSocket Close may still need more stream credit.
    wire.clear();
    credit(&mut wire, ID, 2);
    peer.write_all(&wire).unwrap();
    assert_eq!(wait(|| client.write(1, b"ok").map(Some)), 2);
    assert_eq!(read_frame(&mut peer), (DATA, 0, ID, b"ok".to_vec()));
    wait(|| client.shutdown(1).map(Some));
    assert_eq!(read_frame(&mut peer), (DATA, END_STREAM, ID, vec![]));
}

#[test]
fn reverse_read_restoring_credit_reschedules_a_stalled_writer_once() {
    let calls = Arc::new(Calls::default());
    let (mut client, mut peer) = loopback(&calls.clone().into(), &[]);
    assert_eq!(client.write(1, b"x").unwrap_err().kind(), BLOCKED);
    client.interest(1, true, true);
    assert_eq!(calls.0.load(Ordering::Relaxed), 0);

    // A WINDOW_UPDATE arriving between the tunnel's write and read calls
    // restores credit but supplies no DATA. Both calls report WouldBlock,
    // so no other transport event is guaranteed to wake this tunnel.
    let mut wire = vec![];
    credit(&mut wire, ID, 1);
    peer.write_all(&wire).unwrap();
    wait(|| {
        assert_eq!(client.read(1, &mut [0]).unwrap_err().kind(), BLOCKED);
        Ok((client.session.writable(1)?).then_some(()))
    });
    client.interest(1, true, true);
    client.interest(1, true, true);
    assert_eq!(calls.0.load(Ordering::Relaxed), 1);
    assert_eq!(client.write(1, b"x").unwrap(), 1);
    assert_eq!(read_frame(&mut peer), (DATA, 0, ID, b"x".to_vec()));
}

fn send_next(session: &mut Session) -> Vec<u8> {
    let wire = session.output.front().unwrap().to_vec();
    session.sent(wire.len());
    session.flushed();
    wire
}

fn pending() -> Session {
    let mut session = Session::new();
    assert_eq!(session.open(request(), Waker::noop()).unwrap(), Some(ID));
    assert_eq!(session.open(request(), Waker::noop()).unwrap(), None);
    let preface = send_next(&mut session);
    assert!(preface.starts_with(PREFACE));
    let settings = parse(&preface[PREFACE.len()..]).unwrap().unwrap();
    assert_eq!(settings.kind, SETTINGS);
    assert_eq!(&settings.payload[..6], &[0, 2, 0, 0, 0, 0]);
    assert!(!session.started(ID));
    session
}

fn connected() -> Session {
    let mut session = pending();
    session.frame(&frame(SETTINGS, 0, 0, ENABLE)).unwrap();
    let wire = send_next(&mut session);
    assert_eq!(parse(&wire).unwrap().unwrap(), frame(SETTINGS, ACK, 0, &[]));
    assert!(!session.started(ID));
    let head = parse(session.output.front().unwrap()).unwrap().unwrap();
    assert_eq!((head.kind, head.flags, head.id), (HEADERS, END_HEADERS, ID));
    assert_eq!(
        hpack::Decoder::default()
            .decode(head.payload, 1024)
            .unwrap()
            .unwrap(),
        request()
            .iter()
            .map(|&(name, value)| (name.to_vec().into(), value.to_vec()))
            .collect::<Fields>()
    );
    session.sent(1);
    assert!(session.started(ID));
    send_next(&mut session);
    session
}

fn another(session: &mut Session, id: u32) {
    assert_eq!(session.open(request(), Waker::noop()).unwrap(), Some(id));
    while !session.output.is_empty() {
        send_next(session);
    }
    assert!(session.started(id));
}

fn ready(session: &mut Session, id: u32) {
    session
        .frame(&frame(HEADERS, END_HEADERS, id, b"\x88"))
        .unwrap();
    assert_eq!(session.take_head(id).unwrap().unwrap()[0].1, b"200");
}

#[test]
fn handshake_requires_opt_in_and_counts_only_request_bytes_as_started() {
    assert!(
        connected()
            .frame(&frame(SETTINGS, 0, 0, &[0, 8, 0, 0, 0, 0]))
            .is_err()
    );
    for payload in [vec![], vec![0, 8, 0, 0, 0, 2]] {
        let mut session = pending();
        assert!(session.frame(&frame(SETTINGS, 0, 0, &payload)).is_err());
        assert!(session.output.is_empty() && !session.started(ID));
    }
    for limit in [[0, 3, 0, 0, 0, 0], [0, 6, 0, 0, 0, 1]] {
        let mut session = pending();
        session
            .frame(&frame(SETTINGS, 0, 0, &[ENABLE, &limit].concat()))
            .unwrap();
        assert!(session.get(ID).is_err() && !session.started(ID));
    }
}

#[test]
fn invalid_stream_responses_do_not_kill_neighboring_tunnels() {
    let mut session = connected();
    another(&mut session, 3);
    session.frame(&frame(HEADERS, 0, ID, b"\x08\x031")).unwrap();
    session
        .frame(&frame(CONTINUATION, END_HEADERS, ID, b"03"))
        .unwrap();
    assert!(session.get(ID).unwrap().head.is_none());
    ready(&mut session, ID);
    session
        .frame(&frame(HEADERS, END_HEADERS | END_STREAM, ID, &[]))
        .unwrap();
    assert!(session.get(ID).is_err());
    ready(&mut session, 3);
    let mut oversize = [0x8f; crate::types::MAX_HEADERS + 2];
    oversize[0] = 0x88;
    for f in [
        frame(HEADERS, END_HEADERS, ID, b"\x08\x03101"),
        frame(HEADERS, END_HEADERS, ID, b"\x08\x03103\x88"),
        frame(HEADERS, END_HEADERS | END_STREAM, ID, b"\x88"),
        frame(HEADERS, END_HEADERS, ID, &oversize),
        frame(DATA, 0, ID, b"early"),
        frame(WINDOW_UPDATE, 0, ID, &[0; 4]),
        frame(RST_STREAM, 0, ID, &CANCEL.to_be_bytes()),
    ] {
        let mut session = connected();
        another(&mut session, 3);
        session.frame(&f).unwrap();
        assert!(session.get(ID).is_err(), "{f:?}");
        ready(&mut session, 3);
    }
}

#[test]
fn invalid_compression_or_interleaved_continuations_are_connection_errors() {
    for f in [
        frame(HEADERS, END_HEADERS, 3, b"\x88"),
        frame(HEADERS, END_HEADERS, ID, b"\x80"),
        frame(CONTINUATION, END_HEADERS, ID, b"\x88"),
        frame(WINDOW_UPDATE, 0, 0, &MAX_WINDOW.to_be_bytes()),
    ] {
        assert!(connected().frame(&f).is_err());
    }
    let mut session = connected();
    session.frame(&frame(HEADERS, 0, ID, b"\x88")).unwrap();
    assert!(session.frame(&frame(PING, 0, 0, &[0; 8])).is_err());
}

#[test]
fn shared_hpack_context_survives_a_reset_mid_header_block() {
    let mut session = connected();
    another(&mut session, 3);
    session
        .frame(&frame(HEADERS, 0, ID, b"\x88\x40\x01x"))
        .unwrap();
    session.release(ID);
    session
        .frame(&frame(CONTINUATION, END_HEADERS, ID, b"\x01y"))
        .unwrap();
    session
        .frame(&frame(HEADERS, END_HEADERS, 3, b"\x88\xbe"))
        .unwrap();
    let reply = session.take_head(3).unwrap().unwrap();
    assert_eq!(reply[1].0.as_ref(), b"x");
    assert_eq!(reply[1].1, b"y");
}

#[test]
fn rejected_connect_returns_data_then_validates_trailers() {
    let mut session = connected();
    session
        .frame(&frame(HEADERS, END_HEADERS, ID, b"\x08\x03403"))
        .unwrap();
    assert_eq!(session.take_head(ID).unwrap().unwrap()[0].1, b"403");
    let wire = send_next(&mut session);
    assert_eq!(
        parse(&wire).unwrap().unwrap(),
        frame(DATA, END_STREAM, ID, &[])
    );
    session.frame(&frame(DATA, 0, ID, b"denied")).unwrap();
    assert!(!session.get(ID).unwrap().remote_end);
    session
        .frame(&frame(
            HEADERS,
            END_HEADERS | END_STREAM,
            ID,
            b"\x00\x01x\x01y",
        ))
        .unwrap();
    session
        .frame(&frame(RST_STREAM, 0, ID, &NO_ERROR.to_be_bytes()))
        .unwrap();
    assert!(session.get(ID).unwrap().remote_end);
    assert_eq!(session.get(ID).unwrap().data, b"denied");
    session.release(ID);
    assert!(session.output.is_empty());
    another(&mut session, 3);
    ready(&mut session, 3);
}

#[test]
fn only_credited_streams_can_write_and_goaway_drains_the_last_accepted_id() {
    let mut session = connected();
    session
        .frame(&frame(SETTINGS, 0, 0, &[0, 3, 0, 0, 0, 2]))
        .unwrap();
    another(&mut session, 3);
    assert!(session.open(request(), Waker::noop()).unwrap().is_none());
    ready(&mut session, ID);
    ready(&mut session, 3);
    session.write(ID, b"abcdefgh").unwrap();
    send_next(&mut session);
    session
        .frame(&frame(SETTINGS, 0, 0, &[0, 4, 0, 0, 0, 0]))
        .unwrap();
    for id in [ID, 3] {
        session
            .frame(&frame(WINDOW_UPDATE, 0, id, &5u32.to_be_bytes()))
            .unwrap();
    }
    assert!(!session.writable(ID).unwrap());
    assert!(session.writable(3).unwrap());
    session
        .frame(&frame(GOAWAY, 0, 0, &[0, 0, 0, 1, 0, 0, 0, 0]))
        .unwrap();
    assert!(!session.reusable());
    assert!(session.get(3).is_err());
    assert!(session.open(request(), Waker::noop()).unwrap().is_none());
    session
        .frame(&frame(WINDOW_UPDATE, 0, ID, &5u32.to_be_bytes()))
        .unwrap();
    assert_eq!(session.write(ID, b"abc").unwrap(), 2);
    session.frame(&frame(GOAWAY, 0, 0, &[0; 8])).unwrap();
    assert!(session.get(ID).is_err());
}

#[test]
fn a_backpressured_stream_does_not_occupy_its_neighbors_credit() {
    let mut session = connected();
    another(&mut session, 3);
    ready(&mut session, ID);
    ready(&mut session, 3);
    let bytes = vec![0; MAX_FRAME];
    for _ in 0..3 {
        session.frame(&frame(DATA, 0, ID, &bytes)).unwrap();
    }
    session.frame(&frame(DATA, 0, ID, &bytes[1..])).unwrap();
    session.frame(&frame(DATA, 8, 3, &[1, b'a', 0])).unwrap();
    assert_eq!(session.get(3).unwrap().data, [b'a']);
    session.release(ID);
    let reset = send_next(&mut session);
    assert_eq!(
        parse(&reset).unwrap().unwrap(),
        frame(RST_STREAM, 0, ID, &CANCEL.to_be_bytes())
    );
    let grant = send_next(&mut session);
    let grant = parse(&grant).unwrap().unwrap();
    assert_eq!(
        (grant.kind, grant.id, number(grant.payload)),
        (WINDOW_UPDATE, 0, INITIAL_WINDOW + 2)
    );
    session.frame(&frame(DATA, 0, ID, &bytes)).unwrap();
    let grant = send_next(&mut session);
    assert_eq!(parse(&grant).unwrap().unwrap().id, 0);
    session.frame(&frame(DATA, 0, 3, &bytes)).unwrap();
    assert_eq!(session.get(3).unwrap().data.len(), MAX_FRAME + 1);
}

#[test]
fn release_removes_unsent_requests_and_finishes_a_partially_sent_header_block() {
    let mut session = connected();
    let charged = session.buffered_bytes();
    assert_eq!(session.open(request(), Waker::noop()).unwrap(), Some(3));
    assert!(!session.started(3));
    session.release(3);
    assert!(session.buffered_bytes() <= charged);
    assert!(session.output.is_empty());

    let mut fields = request().to_vec();
    fields.push((b"x-large", &[b'a'; MAX_FRAME]));
    assert_eq!(session.open(&fields, Waker::noop()).unwrap(), Some(5));
    let wire = session.output.front().unwrap().to_vec();
    assert_eq!(parse(&wire).unwrap().unwrap().flags, 0);
    session.sent(1);
    assert!(session.started(5));
    session.release(5);
    assert_eq!(send_next(&mut session), wire[1..]);
    let reset = send_next(&mut session);
    assert_eq!(
        parse(&reset).unwrap().unwrap(),
        frame(RST_STREAM, 0, 5, &CANCEL.to_be_bytes())
    );
    another(&mut session, 7);
    ready(&mut session, 7);
}

#[test]
fn one_tcp_connection_carries_simultaneous_and_subsequent_tunnels() {
    let (mut client, mut peer) = loopback(Waker::noop(), &[]);
    assert_eq!(client.open(request(), Waker::noop()).unwrap(), Some(3));
    // A neighboring stream drives the physical socket. Commitment must
    // reflect this even before the owner of stream 3 polls its response.
    assert!(!client.started(3));
    assert_eq!(client.read(1, &mut [0]).unwrap_err().kind(), BLOCKED);
    assert!(client.started(3));
    let (kind, _, id, _) = read_frame(&mut peer);
    assert_eq!((kind, id), (HEADERS, 3));
    assert_eq!(read_frame(&mut peer).0, WINDOW_UPDATE);

    let mut wire = vec![];
    push(&mut wire, HEADERS, END_HEADERS, 3, b"\x88");
    push(&mut wire, DATA, 0, 3, b"B");
    push(&mut wire, DATA, 0, 1, b"A");
    peer.write_all(&wire).unwrap();
    let mut out = [0];
    assert_eq!(wait(|| client.read(1, &mut out).map(Some)), 1);
    assert_eq!(&out, b"A");
    assert_eq!(wait(|| client.poll_head(3, false))[0].1, b"200");
    assert_eq!(client.read(3, &mut out).unwrap(), 1);
    assert_eq!(&out, b"B");

    wire.clear();
    reset(&mut wire, 1, CANCEL);
    push(&mut wire, DATA, END_STREAM, 3, b"C");
    peer.write_all(&wire).unwrap();
    assert_eq!(wait(|| client.read(3, &mut out).map(Some)), 1);
    assert_eq!(&out, b"C");
    assert_eq!(
        client.read(1, &mut out).unwrap_err().kind(),
        ErrorKind::ConnectionReset
    );
    client.release(1);
    wait(|| client.shutdown(3).map(Some));
    assert_eq!(read_frame(&mut peer), (DATA, END_STREAM, 3, vec![]));
    client.release(3);
    assert!(client.reusable());

    // Reuse must send only a new HEADERS sequence, with a new odd id.
    assert_eq!(client.open(request(), Waker::noop()).unwrap(), Some(5));
    assert!(client.poll_head(5, false).unwrap().is_none());
    let (kind, _, id, _) = read_frame(&mut peer);
    assert_eq!((kind, id), (HEADERS, 5));
    wire.clear();
    push(&mut wire, HEADERS, END_HEADERS, 5, b"\x88");
    goaway(&mut wire, 5, NO_ERROR);
    peer.write_all(&wire).unwrap();
    assert_eq!(wait(|| client.poll_head(5, false))[0].1, b"200");
    wait(|| {
        client.drive()?;
        Ok((!client.reusable()).then_some(()))
    });
    assert!(client.open(request(), Waker::noop()).unwrap().is_none());
}

#[test]
fn completion_of_one_write_batch_does_not_depend_on_a_later_sender() {
    let mut session = connected();
    another(&mut session, 3);
    ready(&mut session, ID);
    ready(&mut session, 3);
    session.write(ID, b"a").unwrap();
    session.sent(10);
    assert!(session.needs_flush());
    assert!(!session.writable(ID).unwrap());
    session.write(3, b"b").unwrap();
    session.flushed();
    session.sent(10);
    assert!(session.writable(ID).unwrap());
    assert!(!session.writable(3).unwrap());
    session.flushed();
    assert!(session.writable(3).unwrap());
}

#[test]
fn a_reduced_concurrency_limit_cancels_only_uncommitted_requests() {
    let mut session = connected();
    assert_eq!(session.open(request(), Waker::noop()).unwrap(), Some(3));
    session
        .frame(&frame(SETTINGS, 0, 0, &[0, 3, 0, 0, 0, 1]))
        .unwrap();
    assert!(session.get(3).is_err());
    assert!(!session.started(3));
    ready(&mut session, ID);
    while !session.output.is_empty() {
        let wire = send_next(&mut session);
        assert_ne!(parse(&wire).unwrap().unwrap().kind, HEADERS);
    }
}

#[test]
fn buffered_goaway_precedes_a_queued_connect() {
    let (mut client, _peer) = loopback(Waker::noop(), &[]);
    assert_eq!(client.open(request(), Waker::noop()).unwrap(), Some(3));
    let mut wire = vec![];
    goaway(&mut wire, 1, NO_ERROR);
    client
        .input
        .read(&mut wire.as_slice(), crate::v2::CHUNK)
        .unwrap();
    client.drive().unwrap();
    assert!(!client.started(3));
    assert!(client.poll_head(3, false).is_err());
    assert!(!client.reusable());
    assert_eq!(client.read(1, &mut [0]).unwrap_err().kind(), BLOCKED);
}

#[test]
fn unsent_data_reservations_cannot_hide_a_window_overflow() {
    let mut session = connected();
    ready(&mut session, ID);
    session.write(ID, b"x").unwrap();
    let excess = (MAX_WINDOW - INITIAL_WINDOW + 1).to_be_bytes();
    assert!(session.frame(&frame(WINDOW_UPDATE, 0, 0, &excess)).is_err());

    let mut session = connected();
    another(&mut session, 3);
    ready(&mut session, ID);
    ready(&mut session, 3);
    session.write(ID, b"x").unwrap();
    session.release(ID);
    session
        .frame(&frame(
            WINDOW_UPDATE,
            0,
            0,
            &(MAX_WINDOW - INITIAL_WINDOW).to_be_bytes(),
        ))
        .unwrap();
    assert!(
        session
            .frame(&frame(WINDOW_UPDATE, 0, 0, &1u32.to_be_bytes()))
            .is_err()
    );
    assert!(session.writable(3).unwrap());
}

#[test]
fn shutdown_awaits_a_separate_end_stream_but_bounds_an_unresponsive_peer() {
    let (mut client, mut peer) = loopback(Waker::noop(), &[]);
    assert_eq!(client.shutdown(1).unwrap_err().kind(), BLOCKED);
    assert_eq!(read_frame(&mut peer), (DATA, END_STREAM, 1, vec![]));
    assert!(client.deadline().is_some());
    let mut wire = vec![];
    push(&mut wire, DATA, END_STREAM, ID, &[]);
    peer.write_all(&wire).unwrap();
    wait(|| client.shutdown(1).map(Some));
    assert!(client.deadline().is_none());
    client.release(1);
    assert!(client.session.output.is_empty());

    let mut session = connected();
    another(&mut session, 3);
    ready(&mut session, ID);
    ready(&mut session, 3);
    session.end(ID);
    send_next(&mut session);
    assert_eq!(
        session.finish(ID, Instant::now()).unwrap_err().kind(),
        BLOCKED
    );
    let end = session.deadline().unwrap();
    session.expire(end);
    assert!(session.get(ID).is_err());
    session.release(ID);
    let reset = send_next(&mut session);
    assert_eq!(
        parse(&reset).unwrap().unwrap(),
        frame(RST_STREAM, 0, ID, &CANCEL.to_be_bytes())
    );
    assert!(session.writable(3).unwrap());
}

#[test]
fn data_wakes_only_the_waiting_reader_and_retained_bytes_follow_capacity() {
    let mut session = connected();
    let counters: Vec<_> = (0..128).map(|_| Arc::new(Calls::default())).collect();
    for (i, count) in counters.iter().enumerate() {
        let id = 1 + 2 * i as u32;
        if i > 0 {
            another(&mut session, id);
        }
        ready(&mut session, id);
        session.get(id).unwrap().waker = count.clone().into();
        session.interest(id, true, false);
    }
    session.assert_accounted();
    let payload = [12; MAX_FRAME];
    for _ in 0..2 {
        session.frame(&frame(DATA, 0, 123, &payload)).unwrap();
        session.notify();
        session.assert_accounted();
    }
    for (i, count) in counters.iter().enumerate() {
        assert_eq!(count.0.load(Ordering::Relaxed), usize::from(i == 61));
    }
    session.release(123);
    session.assert_accounted();
    for id in (1..256).step_by(2) {
        session.release(id);
        session.assert_accounted();
    }
}

#[test]
fn connection_credit_wakes_waiting_writers_and_skips_cancelled_ones() {
    let mut session = connected();
    ready(&mut session, ID);
    let counters: Vec<_> = (0..3).map(|_| Arc::new(Calls::default())).collect();
    for (id, count) in [3, 5, 7].into_iter().zip(&counters) {
        another(&mut session, id);
        ready(&mut session, id);
        session.get(id).unwrap().waker = count.clone().into();
    }
    let mut remaining = INITIAL_WINDOW as usize;
    while remaining != 0 {
        let n = session.write(ID, &[0; MAX_FRAME]).unwrap();
        remaining -= n;
        send_next(&mut session);
    }
    for id in [3, 5, 7] {
        assert_eq!(session.write(id, b"x").unwrap_err().kind(), BLOCKED);
    }
    session.release(5);
    session.notify();
    assert!(
        counters
            .iter()
            .all(|counter| counter.0.load(Ordering::Relaxed) == 0)
    );
    session
        .frame(&frame(WINDOW_UPDATE, 0, 0, &2_u32.to_be_bytes()))
        .unwrap();
    session.notify();
    session.notify();
    for (i, count) in counters.iter().enumerate() {
        assert_eq!(count.0.load(Ordering::Relaxed), usize::from(i != 1));
    }
    assert_eq!(session.write(3, b"a").unwrap(), 1);
    assert_eq!(session.write(7, b"b").unwrap(), 1);
    session.assert_accounted();
}

#[test]
fn receive_accounting_releases_large_buffers_heads_and_failed_streams() {
    let mut session = connected();
    another(&mut session, 3);
    session
        .frame(&frame(HEADERS, END_HEADERS, ID, b"\x88"))
        .unwrap();
    session
        .frame(&frame(HEADERS, END_HEADERS, 3, b"\x88"))
        .unwrap();
    session.assert_accounted();
    session.take_head(ID).unwrap().unwrap();
    session.assert_accounted();
    for id in [ID, 3] {
        for _ in 0..2 {
            session
                .frame(&frame(DATA, 0, id, &[42; MAX_FRAME]))
                .unwrap();
            session.assert_accounted();
        }
    }
    let mut out = vec![0u8; MAX_FRAME * 2];
    let n = session.read(ID, &mut out).unwrap();
    assert_eq!(n, out.len());
    session.consumed(ID, n);
    session.assert_accounted();
    session
        .frame(&frame(RST_STREAM, 0, 3, &CANCEL.to_be_bytes()))
        .unwrap();
    session.assert_accounted();
    session.release(3);
    session.assert_accounted();
}

#[test]
fn queued_uploads_leave_early_replies_readable_and_throttle_other_writers() {
    let mut session = connected();
    ready(&mut session, ID);
    // Two streams send unknown-length uploads while a tunnel shares the socket.
    for id in [3, 5] {
        assert_eq!(
            session.open(&upload()[..4], Waker::noop()).unwrap(),
            Some(id)
        );
        while !session.output.is_empty() {
            send_next(&mut session);
        }
    }
    for id in [3, 5] {
        assert_eq!(session.write(id, &[0; MAX_FRAME]).unwrap(), MAX_FRAME);
    }
    assert!(!session.writable(ID).unwrap());
    assert!(session.can_read());
    session
        .frame(&frame(HEADERS, END_HEADERS | END_STREAM, 3, b"\x08\x03413"))
        .unwrap();
    assert_eq!(session.take_head(3).unwrap().unwrap()[0].1, b"413");
    assert!(session.writable(ID).unwrap());
    let pending = send_next(&mut session);
    let data = parse(&pending).unwrap().unwrap();
    assert_eq!(
        (data.kind, data.id, data.payload.len()),
        (DATA, 5, MAX_FRAME)
    );
    assert!(session.output.is_empty());
    session.assert_accounted();
}

#[test]
fn queued_control_replies_pause_reads_until_a_complete_frame_drains() {
    let mut session = connected();
    ready(&mut session, ID);
    let ping = frame(PING, 0, 0, &[0; 8]);
    let acks = IO_BUDGET.div_ceil(9 + ping.payload.len());
    for _ in 1..acks {
        session.frame(&ping).unwrap();
    }
    assert_eq!(session.write(ID, &[0; MAX_FRAME]).unwrap(), MAX_FRAME);
    assert!(session.can_read());
    session.frame(&ping).unwrap();
    assert!(!session.can_read());
    session.sent(1);
    assert!(!session.can_read());
    send_next(&mut session);
    assert!(session.can_read());
}

#[test]
fn completed_data_can_skip_the_trailer_slot_but_open_or_trailing_responses_cannot() {
    for trailing in [false, true] {
        let (mut client, mut peer) = handshake(Waker::noop(), upload(), &[]);
        let mut wire = Vec::new();
        push(&mut wire, SETTINGS, ACK, 0, &[]);
        push(&mut wire, HEADERS, END_HEADERS, ID, b"\x88");
        peer.write_all(&wire).unwrap();
        wait(|| client.poll_head(1, false));
        assert!(client.trailers_possible(1));
        wire.clear();
        push(
            &mut wire,
            DATA,
            if trailing { 0 } else { END_STREAM },
            ID,
            b"abc",
        );
        if trailing {
            let block = hpack::Encoder::request(&[(b"x-final", b"ok")]);
            push(&mut wire, HEADERS, END_HEADERS | END_STREAM, ID, &block);
        }
        peer.write_all(&wire).unwrap();
        wait(|| {
            client.drive()?;
            Ok(client.session.get(ID)?.remote_end.then_some(()))
        });
        assert_eq!(client.trailers_possible(1), trailing);
        assert_eq!(client.read(1, &mut [0; 3]).unwrap(), 3);
        if trailing {
            assert_eq!(client.take_trailers(1)[0].value, "ok");
        }
    }
}

#[test]
fn plain_data_commits_credit_once_and_keeps_a_short_write_ahead_of_reset() {
    let data = [0x7b; MAX_FRAME];
    let mut expected = Vec::new();
    push(&mut expected, DATA, 0, ID, &data);
    for limit in [1, 8, 9, 10, MAX_FRAME + 8, MAX_FRAME + 9] {
        let mut session = connected();
        ready(&mut session, ID);
        let before = session.buffered_bytes();
        let mut sent = vec![0; limit];
        assert_eq!(
            session
                .write_plain(ID, &data, &mut sent.as_mut_slice())
                .unwrap(),
            data.len()
        );
        assert_eq!(&sent, &expected[..limit]);
        let credit = (MAX_WINDOW - INITIAL_WINDOW + MAX_FRAME as u32).to_be_bytes();
        session
            .frame(&frame(WINDOW_UPDATE, 0, ID, &credit))
            .unwrap();
        session.frame(&frame(WINDOW_UPDATE, 0, 0, &credit)).unwrap();
        if limit == expected.len() {
            assert!(session.output.is_empty());
            assert!(session.writable(ID).unwrap());
            assert_eq!(session.buffered_bytes(), before);
        } else {
            assert!(!session.writable(ID).unwrap());
        }
        session.release(ID);
        if limit < expected.len() {
            assert_eq!(send_next(&mut session), &expected[limit..]);
        }
        assert_eq!(
            parse(&send_next(&mut session)).unwrap().unwrap().kind,
            RST_STREAM
        );
        assert!(session.output.is_empty());
        session.assert_accounted();
    }
}

#[test]
fn reused_connection_ends_an_empty_request_on_unsent_headers_only() {
    let fields: RequestFields<'_> = &[
        (b":method", b"GET"),
        (b":scheme", b"http"),
        (b":authority", b"origin.example"),
        (b":path", b"/"),
    ];
    for sent in [0, 1, 5] {
        let mut session = connected();
        assert_eq!(session.open(fields, Waker::noop()).unwrap(), Some(3));
        let original = session.output.front().unwrap().to_vec();
        if sent != 0 {
            session.sent(sent);
        }
        session.end(3);
        session.end(3);
        let head = send_next(&mut session);
        if sent == 0 {
            let frame = parse(&head).unwrap().unwrap();
            assert_eq!(frame.flags, END_HEADERS | END_STREAM);
            assert_eq!(frame.kind, HEADERS);
        } else {
            assert_eq!(head, original[sent..]);
            let data = send_next(&mut session);
            assert_eq!(
                parse(&data).unwrap().unwrap(),
                frame(DATA, END_STREAM, 3, &[])
            );
        }
        while !session.output.is_empty() {
            assert_eq!(
                parse(&send_next(&mut session)).unwrap().unwrap().kind,
                WINDOW_UPDATE
            );
        }
        assert!(!session.get(3).unwrap().pending);
        session.assert_accounted();
    }
}
