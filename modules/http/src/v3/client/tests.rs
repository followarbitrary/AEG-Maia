use super::*;
use std::io::{Read, Write};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::Wake;

#[derive(Default)]
struct Count(AtomicUsize);

impl Wake for Count {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

fn request() -> RequestFields<'static> {
    &[
        (b":method", b"CONNECT"),
        (b":protocol", b"websocket"),
        (b":scheme", b"https"),
        (b":authority", b"example.test"),
        (b":path", b"/socket"),
        (b"sec-websocket-version", b"13"),
    ]
}

fn ordinary() -> RequestFields<'static> {
    &[
        (b":method", b"POST"),
        (b":scheme", b"https"),
        (b":authority", b"example.test"),
        (b":path", b"/api"),
    ]
}

#[test]
fn ordinary_stream_accepts_success_with_fin_while_connect_requires_a_tunnel() {
    let mut control = Control::upstream();
    for (fields, tunnel) in [(ordinary(), false), (request(), true)] {
        let mut stream = Stream::new(fields, Waker::noop()).unwrap();
        assert_eq!(stream.response.can_send_data(), !tunnel);
        let head = frame::headers(&[(b":status", b"200")]);
        let mut input = head.as_slice();
        let result =
            stream
                .response
                .receive(&mut control, |b| input.read(b), &mut [], &stream.waker);
        if tunnel {
            assert_eq!(result.unwrap_err().kind(), ErrorKind::UnexpectedEof);
        } else {
            assert!(matches!(result, Ok(Reply::Head(_))));
            assert!(!stream.response.established());
            // The response head leaves the ordinary upload open.
            assert!(stream.response.can_send_data());
            assert!(matches!(
                stream.response.receive(
                    &mut control,
                    |b| input.read(b),
                    &mut [0; 1],
                    &stream.waker
                ),
                Ok(Reply::Data(0))
            ));
            assert!(!stream.response.has_trailers());
        }
    }
}

#[test]
fn ordinary_stream_consumes_interim_headers_body_and_trailers() {
    let mut control = Control::upstream();
    let mut stream = Stream::new(ordinary(), Waker::noop()).unwrap();
    let wire = [
        frame::headers(&[(b":status", b"103")]),
        frame::headers(&[(b":status", b"201")]),
        frame::data(b"ok"),
        frame::headers(&[(b"x-end", b"true")]),
    ]
    .concat();
    let mut input = wire.as_slice();
    let mut read = |out: &mut [u8]| {
        stream
            .response
            .receive(&mut control, |b| input.read(b), out, &stream.waker)
    };
    let Reply::Head(head) = read(&mut []).unwrap() else {
        panic!()
    };
    assert_eq!(head[0].1, b"201");
    let mut out = [0; 2];
    assert!(matches!(read(&mut out), Ok(Reply::Data(2))));
    assert_eq!(&out, b"ok");
    assert!(matches!(read(&mut out), Ok(Reply::Data(0))));
    assert!(stream.response.has_trailers());
    let before = stream.buffered_bytes();
    let trailers = stream.response.take_trailers();
    assert_eq!(
        trailers,
        [crate::Header {
            name: "x-end".into(),
            value: "true".into()
        }]
    );
    assert!(stream.response.take_trailers().is_empty());
    assert!(stream.response.has_trailers());
    assert!(stream.buffered_bytes() < before);
}

#[test]
fn first_request_reserves_id_zero_without_sending_before_settings() {
    use aeg_maia::net::{Connector, RemoteEndpoint, tls::rustls};
    use std::{net::UdpSocket, time::Duration};

    let peer = UdpSocket::bind("127.0.0.1:0").unwrap();
    let endpoint = RemoteEndpoint::new(peer.local_addr().unwrap()).unwrap();
    let connector = Connector::new();
    #[allow(deprecated)]
    let provider = rustls::crypto::ring::default_provider();
    let mut tls = rustls::ClientConfig::builder_with_provider(Arc::new(provider))
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_root_certificates(rustls::RootCertStore::empty())
        .with_no_client_auth();
    tls.alpn_protocols = vec![b"h3".to_vec()];
    let limit = 3;
    let connection = quic::Client::connect_with_stream_limit(
        &connector,
        endpoint,
        Arc::new(tls),
        "localhost".try_into().unwrap(),
        Duration::from_secs(5),
        Waker::noop(),
        limit,
    )
    .unwrap();
    let mut client = Client::new(connection, Waker::noop()).unwrap();
    assert_eq!(client.streams.capacity(), limit);
    let waker = Arc::new(Count::default());
    assert_eq!(
        client.open(request(), &waker.clone().into()).unwrap(),
        Some(0)
    );
    assert!(client.poll_head(0, false).unwrap().is_none());
    assert!(!client.started(0));
    assert!(!client.first_opened);
    assert!(client.deadline().is_some());
    assert_eq!(client.open(request(), Waker::noop()).unwrap(), None);
    assert!(client.reusable());
    let charged = client.buffered_bytes();
    client.release(0);
    client.release(0);
    assert!(client.buffered_bytes() < charged);
    assert_eq!(Arc::strong_count(&waker), 1);
    assert!(client.streams.is_empty());

    // Upload callbacks must not bypass the handshake or send DATA before
    // the HEADERS frame. Cancellation here preserves the first stream ID.
    assert_eq!(client.open(ordinary(), Waker::noop()).unwrap(), Some(0));
    assert_eq!(client.write(0, b"upload").unwrap_err().kind(), BLOCKED);
    assert_eq!(client.shutdown(0).unwrap_err().kind(), BLOCKED);
    assert!(!client.started(0));
    assert_eq!(client.streams[0].output, frame::headers(ordinary()));
    client.release(0);

    // A pooled connection without extended CONNECT can still serve HTTP.
    UniStream::default()
        .feed_at(
            &frame::settings(4096, 0, false),
            false,
            &mut client.control,
            &LIMITS,
            Instant::now(),
        )
        .unwrap();
    client.first_opened = true;
    assert_eq!(client.open(request(), Waker::noop()).unwrap(), None);
    assert!(client.reusable());

    // On a pooled connection a known peer limit rejects only the oversize
    // request, before consuming any stream credit or entering retry policy.
    client.control.max_field_section_size = 1;
    assert_eq!(client.open(ordinary(), Waker::noop()).unwrap(), None);
    assert!(client.reusable());
    assert!(client.streams.is_empty());
}

#[test]
fn decreasing_goaway_only_wakes_unsent_or_rejected_streams_once() {
    let counters: Vec<_> = (0..4).map(|_| Arc::new(Count::default())).collect();
    let mut streams: Vec<_> = counters
        .iter()
        .enumerate()
        .map(|(i, count)| {
            let mut stream = Stream::new(request(), &count.clone().into()).unwrap();
            stream.id = 4 * i as u64;
            stream.started = i != 1;
            stream
        })
        .collect();
    for cutoff in [12, 8, 8] {
        for stream in &mut streams {
            stream.goaway(cutoff);
        }
    }
    assert_eq!(streams[0].failure, None);
    assert_eq!(counters[0].0.load(Ordering::Relaxed), 0);
    for i in 1..4 {
        assert_eq!(streams[i].failure, Some(ErrorKind::ConnectionAborted));
        assert_eq!(counters[i].0.load(Ordering::Relaxed), 1);
    }
    // Cancellation doesn't undo a committed request for retry decisions.
    assert!(!streams[1].started);
    assert!(streams[2].started);
}

#[test]
fn blocked_data_and_malformed_response_leave_sibling_sections_independent() {
    let mut control = Control::upstream();
    let mut first = Stream::new(request(), Waker::noop()).unwrap();
    let mut other = Stream::new(request(), Waker::noop()).unwrap();
    other.id = 4;
    let head = frame::headers(&[(b":status", b"200")]);
    let wire = [head, frame::data(b"first")].concat();
    let mut input = wire.as_slice();
    assert!(matches!(
        first
            .response
            .receive(&mut control, |b| input.read(b), &mut [], &first.waker),
        Ok(Reply::Head(_))
    ));
    let mut prefix = [0; 2];
    assert!(first.response.can_send_data());
    assert!(matches!(
        first
            .response
            .receive(&mut control, |_| panic!(), &mut prefix, &first.waker),
        Ok(Reply::Data(2))
    ));
    assert_eq!(&prefix, b"fi");
    let malformed = frame::data(b"no response headers");
    let mut input = malformed.as_slice();
    let err = other
        .response
        .receive(&mut control, |b| input.read(b), &mut [], &other.waker)
        .unwrap_err();
    assert_eq!(err.kind(), INVALID);
    let mut suffix = [0; 3];
    assert!(matches!(
        first
            .response
            .receive(&mut control, |_| panic!(), &mut suffix, &first.waker),
        Ok(Reply::Data(3))
    ));
    assert_eq!(&suffix, b"rst");
}

#[test]
fn short_writes_resume_even_inside_a_data_prefix_without_spinning_on_block() {
    let count = Arc::new(Count::default());
    let waker = Waker::from(count.clone());
    let payload = [0xaa; 130];
    let mut pending = VecDeque::new();
    let mut wire = Vec::new();
    for limit in [1, 2, 3, 16] {
        frame::append_data(&mut pending, &payload);
        let before = count.0.load(Ordering::Relaxed);
        assert!(!send(&mut pending, |_| Err(BLOCKED.into()), &waker).unwrap());
        assert_eq!(count.0.load(Ordering::Relaxed), before);
        assert!(send(&mut pending, |b| wire.write(&b[..limit]), &waker).unwrap());
        assert_eq!(count.0.load(Ordering::Relaxed), before + 1);
        assert!(send(&mut pending, |b| wire.write(b), &waker).unwrap());
        assert!(pending.is_empty());
        assert_eq!(count.0.load(Ordering::Relaxed), before + 1);
        assert_eq!(wire, frame::data(&payload));
        wire.clear();
    }
}

#[test]
fn bounded_skips_reschedule_buffered_frames_before_parking_for_peer_data() {
    let count = Arc::new(Count::default());
    let waker = Waker::from(count.clone());
    let mut response = Response::default();
    let mut control = Control::upstream();
    let wire = [
        [0x21, 0].repeat(32),
        frame::headers(&[(b":status", b"200")]),
    ]
    .concat();
    let mut input = wire.as_slice();
    let mut read = |b: &mut [u8]| {
        if input.is_empty() {
            Err(BLOCKED.into())
        } else {
            input.read(b)
        }
    };
    assert_eq!(
        response
            .receive(&mut control, &mut read, &mut [], &waker)
            .unwrap_err()
            .kind(),
        BLOCKED
    );
    assert_eq!(count.0.load(Ordering::Relaxed), 1);
    assert!(matches!(
        response.receive(&mut control, &mut read, &mut [], &waker),
        Ok(Reply::Head(_))
    ));
    assert_eq!(count.0.load(Ordering::Relaxed), 1);
}
