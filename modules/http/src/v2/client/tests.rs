use super::*;
use aeg_maia::net::{ConnectOptions, ConnectRequest, Connector, RemoteEndpoint};
use std::net::{TcpListener, TcpStream};
use std::time::{Duration, Instant};

const ENABLE: &[u8] = &[0, 8, 0, 0, 0, 1];

fn request() -> Fields {
    [
        (":method", "CONNECT"),
        (":protocol", "websocket"),
        (":scheme", "https"),
        (":authority", "origin.example"),
        (":path", "/socket"),
        ("sec-websocket-version", "13"),
    ]
    .map(|(name, value)| (name.as_bytes().to_vec().into(), value.as_bytes().to_vec()))
    .into()
}

fn frame(kind: u8, flags: u8, id: u32, payload: &[u8]) -> Frame<'_> {
    Frame {
        kind,
        flags,
        id,
        payload,
    }
}

fn connected() -> Stream {
    let mut stream = Stream::new(request()).unwrap();
    stream.sent(stream.output.len());
    stream.frame(&frame(SETTINGS, 0, 0, ENABLE)).unwrap();
    stream.sent(stream.output.len());
    stream
}

#[test]
fn handshake_requires_opt_in_and_counts_only_request_bytes_as_started() {
    let mut stream = Stream::new(request()).unwrap();
    assert!(stream.output.starts_with(PREFACE));
    let settings = parse(&stream.output[PREFACE.len()..]).unwrap().unwrap();
    assert_eq!(settings.kind, SETTINGS);
    assert_eq!(&settings.payload[..6], &[0, 2, 0, 0, 0, 0]);
    stream.sent(stream.output.len());
    assert!(!stream.started);
    stream.frame(&frame(SETTINGS, 0, 0, ENABLE)).unwrap();
    assert_eq!(
        parse(&stream.output).unwrap().unwrap(),
        frame(SETTINGS, ACK, 0, &[])
    );
    let head = parse(&stream.output[9..]).unwrap().unwrap();
    assert_eq!((head.kind, head.flags, head.id), (HEADERS, END_HEADERS, ID));
    assert_eq!(
        hpack::Decoder::default()
            .decode(head.payload, 1024)
            .unwrap()
            .unwrap(),
        request()
    );
    stream.sent(9);
    assert!(!stream.started);
    stream.sent(1);
    assert!(stream.started);
    stream.sent(stream.output.len() - stream.written);
    assert!(stream.request_range.is_none());
    assert!(
        stream
            .frame(&frame(SETTINGS, 0, 0, &[0, 8, 0, 0, 0, 0]))
            .is_err()
    );

    for payload in [
        vec![],
        vec![0, 8, 0, 0, 0, 2],
        [ENABLE, &[0, 3, 0, 0, 0, 0]].concat(),
        [ENABLE, &[0, 6, 0, 0, 0, 1]].concat(),
    ] {
        let mut stream = Stream::new(request()).unwrap();
        stream.sent(stream.output.len());
        assert!(stream.frame(&frame(SETTINGS, 0, 0, &payload)).is_err());
        assert!(stream.output.is_empty() && !stream.started);
    }
}

#[test]
fn responses_validate_continuations_interims_and_end_stream() {
    let mut stream = connected();
    assert!(
        stream
            .frame(&frame(HEADERS, 0, ID, b"\x08\x031"))
            .unwrap()
            .is_none()
    );
    assert!(
        stream
            .frame(&frame(CONTINUATION, END_HEADERS, ID, b"03"))
            .unwrap()
            .is_none()
    );
    let head = stream
        .frame(&frame(HEADERS, END_HEADERS, ID, b"\x88"))
        .unwrap()
        .unwrap();
    assert_eq!(head[0].1, b"200");
    assert!(
        stream
            .frame(&frame(HEADERS, END_HEADERS | END_STREAM, ID, &[]))
            .is_err()
    );

    let mut oversize = [0x8f; crate::types::MAX_HEADERS + 2];
    oversize[0] = 0x88;
    for f in [
        frame(HEADERS, END_HEADERS, ID, b"\x08\x03101"),
        frame(HEADERS, END_HEADERS, ID, b"\x08\x03103\x88"),
        frame(HEADERS, END_HEADERS | END_STREAM, ID, b"\x88"),
        frame(HEADERS, END_HEADERS, ID, &oversize),
        frame(HEADERS, END_HEADERS, 3, b"\x88"),
        frame(DATA, 0, ID, b"early"),
        frame(CONTINUATION, END_HEADERS, ID, b"\x88"),
    ] {
        assert!(connected().frame(&f).is_err(), "{f:?}");
    }
    let mut stream = connected();
    stream.frame(&frame(HEADERS, 0, ID, b"\x88")).unwrap();
    assert!(stream.frame(&frame(PING, 0, 0, &[0; 8])).is_err());
}

#[test]
fn rejected_connect_returns_data_then_validates_trailers() {
    let mut stream = connected();
    let head = stream
        .frame(&frame(HEADERS, END_HEADERS, ID, b"\x08\x03403"))
        .unwrap()
        .unwrap();
    assert_eq!(head[0].1, b"403");
    assert_eq!(
        parse(&stream.output).unwrap().unwrap(),
        frame(DATA, END_STREAM, ID, &[])
    );
    stream.frame(&frame(DATA, 0, ID, b"denied")).unwrap();
    assert!(!stream.remote_end);
    stream
        .frame(&frame(
            HEADERS,
            END_HEADERS | END_STREAM,
            ID,
            b"\x00\x01x\x01y",
        ))
        .unwrap();
    assert!(stream.remote_end);
    assert_eq!(stream.data, b"denied");
    assert!(stream.frame(&frame(DATA, 0, ID, b"late")).is_err());

    let mut stream = connected();
    stream
        .frame(&frame(HEADERS, END_HEADERS, ID, b"\x8d"))
        .unwrap();
    assert!(
        stream
            .frame(&frame(HEADERS, END_HEADERS | END_STREAM, ID, b"\x88"))
            .is_err()
    );
}

#[test]
fn receive_credit_counts_padding_and_waits_for_both_updates_to_flush() {
    let mut stream = connected();
    stream
        .frame(&frame(HEADERS, END_HEADERS, ID, b"\x88"))
        .unwrap();
    stream.frame(&frame(DATA, 8, ID, &[1, b'a', 0])).unwrap();
    assert_eq!(stream.released, 2);
    assert_eq!(stream.data, [b'a']);
    let data = vec![0; MAX_FRAME];
    stream.frame(&frame(DATA, 0, ID, &data)).unwrap();
    stream.credit();
    assert!(stream.output.is_empty());
    stream.released += stream.data.len();
    stream.data.clear();
    stream.credit();
    let receive = INITIAL_WINDOW as usize - 3 - MAX_FRAME;
    for id in [0, ID] {
        let update = parse(&stream.output[stream.written..]).unwrap().unwrap();
        assert_eq!(
            (update.kind, update.id, number(update.payload) as usize),
            (WINDOW_UPDATE, id, MAX_FRAME + 3)
        );
        assert_eq!(stream.receive, receive);
        stream.sent(13);
    }
    assert_eq!(stream.receive, INITIAL_WINDOW as usize);
    for _ in 0..3 {
        stream.frame(&frame(DATA, 0, ID, &data)).unwrap();
    }
    assert!(stream.frame(&frame(DATA, 0, ID, &data)).is_err());
}

#[test]
fn window_changes_and_goaway_respect_the_open_stream() {
    let mut stream = connected();
    stream.stream_window -= 8;
    stream
        .frame(&frame(SETTINGS, 0, 0, &[0, 4, 0, 0, 0, 0]))
        .unwrap();
    assert_eq!(stream.stream_window, -8);
    stream
        .frame(&frame(WINDOW_UPDATE, 0, ID, &10u32.to_be_bytes()))
        .unwrap();
    assert_eq!(stream.capacity(), 2);
    assert!(
        stream
            .frame(&frame(WINDOW_UPDATE, 0, 0, &MAX_WINDOW.to_be_bytes()))
            .is_err()
    );
    assert!(stream.frame(&frame(WINDOW_UPDATE, 0, ID, &[0; 4])).is_err());
    stream.connection_window = 0;
    assert_eq!(stream.capacity(), 0);
    stream
        .frame(&frame(WINDOW_UPDATE, 0, 0, &1u32.to_be_bytes()))
        .unwrap();
    assert_eq!(stream.capacity(), 1);
    stream
        .frame(&frame(GOAWAY, 0, 0, &[0, 0, 0, 1, 0, 0, 0, 0]))
        .unwrap();
    assert!(stream.frame(&frame(GOAWAY, 0, 0, &[0; 8])).is_err());
    assert!(stream.frame(&frame(RST_STREAM, 0, ID, &[0; 4])).is_err());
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

fn loopback(waker: &Waker, read_ahead: &[u8]) -> (Client, TcpStream) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = RemoteEndpoint::new(listener.local_addr().unwrap()).unwrap();
    let mut attempt = Connector::new()
        .connect(ConnectRequest::new(endpoint, ConnectOptions::default()))
        .unwrap();
    let mut peer = listener.accept().unwrap().0;
    peer.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
    peer.set_nodelay(true).unwrap();
    let socket = wait(|| attempt.poll());
    let mut client = Client::new(socket, request(), waker).unwrap();
    assert!(client.poll_head().unwrap().is_none());
    let mut preface = [0; PREFACE.len()];
    peer.read_exact(&mut preface).unwrap();
    assert_eq!(preface, PREFACE);
    assert_eq!(read_frame(&mut peer).0, SETTINGS);
    assert!(!client.started());

    let mut wire = vec![];
    push(
        &mut wire,
        SETTINGS,
        0,
        0,
        &[ENABLE, &[0, 4, 0, 0, 0, 0]].concat(),
    );
    peer.write_all(&wire).unwrap();
    wait(|| {
        assert!(client.poll_head()?.is_none());
        Ok(client.started().then_some(()))
    });
    assert_eq!(read_frame(&mut peer), (SETTINGS, ACK, 0, vec![]));
    assert_eq!(read_frame(&mut peer).0, HEADERS);
    wire.clear();
    push(&mut wire, SETTINGS, ACK, 0, &[]);
    push(&mut wire, HEADERS, END_HEADERS, ID, b"\x88");
    wire.extend_from_slice(read_ahead);
    peer.write_all(&wire).unwrap();
    assert_eq!(wait(|| client.poll_head())[0].1, b"200");
    (client, peer)
}

#[test]
fn loopback_waits_for_stream_credit_while_delivering_data_and_acknowledging_pings() {
    let mut wire = vec![];
    push(&mut wire, PING, 0, 0, b"pingping");
    push(&mut wire, DATA, 0, ID, b"abc");
    let (mut client, mut peer) = loopback(Waker::noop(), &wire);
    client.interest(false, true);
    assert_eq!(client.write(b"hello").unwrap_err().kind(), BLOCKED);

    // Receive credit must make progress even while application reads are
    // paused, retaining the intervening bytes within the advertised window.
    wire.clear();
    credit(&mut wire, ID, 3);
    peer.write_all(&wire).unwrap();
    let n = wait(|| {
        client.drive()?;
        client.write(b"hello").map(Some)
    });
    assert_eq!(n, 3);
    assert_eq!(read_frame(&mut peer), (PING, ACK, 0, b"pingping".to_vec()));
    assert_eq!(read_frame(&mut peer), (DATA, 0, ID, b"hel".to_vec()));
    let mut out = [0; 3];
    assert_eq!(client.read(&mut out).unwrap(), 3);
    assert_eq!(&out, b"abc");

    wire.clear();
    push(&mut wire, DATA, END_STREAM, ID, &[]);
    peer.write_all(&wire).unwrap();
    assert_eq!(wait(|| client.read(&mut out).map(Some)), 0);
    // END_STREAM half-closes only the origin's sending direction. The
    // reply to a WebSocket Close may still need more stream credit.
    wire.clear();
    credit(&mut wire, ID, 2);
    peer.write_all(&wire).unwrap();
    assert_eq!(wait(|| client.write(b"ok").map(Some)), 2);
    assert_eq!(read_frame(&mut peer), (DATA, 0, ID, b"ok".to_vec()));
    wait(|| client.shutdown().map(Some));
    assert_eq!(read_frame(&mut peer), (DATA, END_STREAM, ID, vec![]));
}

#[test]
fn reverse_read_restoring_credit_reschedules_a_stalled_writer_once() {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    use std::task::Wake;

    struct Counter(AtomicUsize);
    impl Wake for Counter {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    let calls = Arc::new(Counter(AtomicUsize::new(0)));
    let (mut client, mut peer) = loopback(&calls.clone().into(), &[]);
    assert_eq!(client.write(b"x").unwrap_err().kind(), BLOCKED);
    client.interest(true, true);
    assert_eq!(calls.0.load(Ordering::Relaxed), 0);

    // A WINDOW_UPDATE arriving between the tunnel's write and read calls
    // restores credit but supplies no DATA. Both calls report WouldBlock,
    // so no other transport event is guaranteed to wake this tunnel.
    let mut wire = vec![];
    credit(&mut wire, ID, 1);
    peer.write_all(&wire).unwrap();
    wait(|| {
        assert_eq!(client.read(&mut [0]).unwrap_err().kind(), BLOCKED);
        Ok((client.stream.capacity() > 0).then_some(()))
    });
    client.interest(true, true);
    client.interest(true, true);
    assert_eq!(calls.0.load(Ordering::Relaxed), 1);
    assert_eq!(client.write(b"x").unwrap(), 1);
    assert_eq!(read_frame(&mut peer), (DATA, 0, ID, b"x".to_vec()));
}
