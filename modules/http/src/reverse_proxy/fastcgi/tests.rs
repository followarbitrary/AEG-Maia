use crate::{
    BodyMode, ExchangeContext, ExchangePoll, Handler, Header, HttpConfig, HttpContext, Reply,
    Version,
};
use aeg_maia::net::Connector;
use aeg_maia::timer::TimerService;
use std::io::Read;
use std::net::TcpListener;
use std::sync::Arc;
use std::task::Waker;
use std::time::{Duration, Instant};

fn handler(listener: &TcpListener) -> Arc<dyn Handler> {
    let config = HttpConfig::parse(Some(
        &toml::from_str(&format!(
            "[[routes]]\nfastcgi_pass = '{}'\nfastcgi_script = '/srv/app/index.php'",
            listener.local_addr().unwrap()
        ))
        .unwrap(),
    ))
    .unwrap();
    config.routes[0].build_handler().unwrap()
}

fn context() -> HttpContext {
    let mut request = crate::reverse_proxy::tests::test_request();
    request.method = "POST".into();
    request.uri = "/shop/42?q=a%2Bb".into();
    request.peer_addr = Some("127.0.0.1:3210".parse().unwrap());
    request.client_ip = Some("192.0.2.1".parse().unwrap());
    HttpContext::new(request, "trusted".into())
}

fn worker() -> ExchangeContext {
    ExchangeContext::new(
        Connector::new(),
        TimerService::new(),
        &HttpConfig {
            proxy_max_in_flight: 1,
            ..Default::default()
        },
    )
}

#[test]
fn fastcgi_streams_fixed_upload_and_releases_worker_slot_on_cancel() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let app = handler(&listener);
    let worker = worker();
    app.on_worker_start(&worker).unwrap();
    let mut ctx = context();
    ctx.request.headers.push(Header {
        name: "Content-Length".into(),
        value: "70000".into(),
    });
    let BodyMode::Exchange(mut upload) = app.begin_body(&ctx).unwrap() else {
        panic!("expected streaming FastCGI");
    };
    assert!(upload.uses_proxy_timeouts());
    assert!(matches!(app.begin_body(&ctx), Err(503)));
    let deadline = Instant::now() + Duration::from_secs(3);
    let poll = |exchange: &mut dyn crate::Exchange, complete| {
        assert!(Instant::now() < deadline);
        exchange.poll(&worker, Waker::noop(), complete)
    };
    while !matches!(poll(&mut *upload, false).unwrap(), ExchangePoll::Receive) {
        std::thread::yield_now();
    }
    let (mut peer, _) = listener.accept().unwrap();
    peer.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    let mut header = [0; 8];
    peer.read_exact(&mut header).unwrap();
    assert_eq!(header, [1, 1, 0, 1, 0, 8, 0, 0]);
    peer.read_exact(&mut header).unwrap();
    assert_eq!(header, [0, 1, 0, 0, 0, 0, 0, 0]);
    for _ in 0..2 {
        peer.read_exact(&mut header).unwrap();
        assert_eq!(header[1], 4);
        let len = u16::from_be_bytes([header[4], header[5]]) as usize;
        peer.read_exact(&mut vec![0; len + header[6] as usize])
            .unwrap();
    }
    upload.chunk(&[7; 100]).unwrap();
    while !matches!(poll(&mut *upload, false).unwrap(), ExchangePoll::Receive) {
        std::thread::yield_now();
    }
    peer.read_exact(&mut header).unwrap();
    assert_eq!(&header[..6], &[1, 5, 0, 1, 0, 100]);
    let mut data = [0; 100];
    peer.read_exact(&mut data).unwrap();
    assert_eq!(data, [7; 100]);
    assert!(matches!(poll(&mut *upload, true), Err(400)));
    drop(upload);
    assert!(app.begin_body(&ctx).is_ok());
}

#[test]
fn fastcgi_buffers_unknown_lengths_and_filters_cgi_header_aliases() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let app = handler(&listener);
    let mut ctx = context();
    ctx.request.version = Version::Http3;
    for (name, value) in [
        ("Proxy", "hidden"),
        ("X-Forwarded-For", "hidden"),
        ("X_Real_Ip", "hidden"),
        ("X-Request-Id", "hidden"),
        ("Content_Type", "hidden"),
        ("Cookie", "a=1"),
        ("cookie", "b=2"),
        ("Content-Type", "text/plain"),
        ("X-Long", &"x".repeat(128)),
    ] {
        ctx.request.headers.push(Header {
            name: name.into(),
            value: value.into(),
        });
    }
    assert!(matches!(app.begin_body(&ctx), Ok(BodyMode::Buffer)));
    ctx.request.body = b"a\x00b".to_vec();
    let Reply::Pending(mut pending) = app.respond(&ctx) else {
        panic!("missing exchange")
    };
    let worker = worker();
    let end = Instant::now() + Duration::from_secs(3);
    while !matches!(
        pending.poll(&worker, Waker::noop(), true).unwrap(),
        ExchangePoll::Wait(None)
    ) {
        assert!(Instant::now() < end);
        std::thread::yield_now();
    }
    let (mut peer, _) = listener.accept().unwrap();
    drop(pending);
    peer.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    let mut bytes = Vec::new();
    peer.read_to_end(&mut bytes).unwrap();
    let wire = String::from_utf8_lossy(&bytes);
    for (name, value) in [
        ("SCRIPT_FILENAME", "/srv/app/index.php"),
        ("QUERY_STRING", "q=a%2Bb"),
        ("HTTP_COOKIE", "a=1; b=2"),
        ("REMOTE_ADDR", "192.0.2.1"),
        ("CONTENT_LENGTH", "3"),
        ("CONTENT_TYPE", "text/plain"),
        ("SERVER_PROTOCOL", "HTTP/3.0"),
        ("HTTP_X_REQUEST_ID", "trusted"),
    ] {
        assert!(wire.contains(&format!("{name}{value}")), "{name}");
    }
    assert!(!wire.contains("hidden"));
    assert!(
        bytes
            .windows(16)
            .any(|b| b == b"\x0b\x80\0\0\x80HTTP_X_LONG")
    );
    assert!(bytes.ends_with(&[1, 5, 0, 1, 0, 0, 0, 0]));
}

#[test]
fn script_at_filesystem_root_keeps_the_directory_separator() {
    let ctx = context();
    let prepared = super::prepare(&ctx, false).unwrap();
    for (script, root) in [(r"C:\index.php", "C:\\"), ("/index.php", "/")] {
        let wire = super::request::encode(&ctx, &prepared, Some(script), 0).unwrap();
        assert!(String::from_utf8_lossy(&wire).contains(&format!("DOCUMENT_ROOT{root}")));
    }
}

#[test]
fn large_stdin_preserves_the_record_boundary_without_doubling_capacity() {
    let mut wire = Vec::with_capacity(1024);
    wire.resize(500, 1);
    super::request::stdin(&mut wire, &vec![7; 65536]);
    super::request::finish(&mut wire);
    assert_eq!(&wire[500..508], &[1, 5, 0, 1, 255, 255, 0, 0]);
    assert_eq!(
        &wire[508 + 65535..508 + 65535 + 9],
        &[1, 5, 0, 1, 0, 1, 0, 0, 7]
    );
    assert!(wire.capacity() < 70 * 1024);
}

#[cfg(unix)]
#[test]
fn completed_response_survives_a_racing_upload_after_responder_close() {
    use crate::Exchange;
    use std::io::Write;
    use std::os::unix::net::UnixListener;

    let path = format!("/tmp/maia-fcgi-{}.sock", std::process::id());
    let listener = UnixListener::bind(&path).unwrap();
    let app = super::FastCgiHandler::new(&format!("unix:{path}"), None).unwrap();
    let worker = worker();
    let ctx = context();
    let mut pending = app
        .start(&ctx, super::prepare(&ctx, false).unwrap(), 3)
        .unwrap();
    let mut params = vec![0; pending.upload.output.len()];
    let deadline = Instant::now() + Duration::from_secs(2);
    while !matches!(
        pending.poll(&worker, Waker::noop(), false).unwrap(),
        ExchangePoll::Receive
    ) {
        assert!(Instant::now() < deadline);
        std::thread::yield_now();
    }
    let (mut peer, _) = listener.accept().unwrap();
    std::fs::remove_file(path).unwrap();
    peer.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    peer.read_exact(&mut params).unwrap();
    let stdout = b"Content-Length: 2\r\n\r\nok";
    let mut wire = vec![1, 6, 0, 1, 0, stdout.len() as u8, 0, 0];
    wire.extend(stdout);
    wire.extend([1, 3, 0, 1, 0, 8, 0, 0]);
    wire.extend([0; 8]);
    peer.write_all(&wire).unwrap();
    drop(peer);

    pending.chunk(b"end").unwrap();
    let ExchangePoll::Ready { mut response, .. } =
        pending.poll(&worker, Waker::noop(), true).unwrap()
    else {
        panic!("expected early FastCGI response");
    };
    // The HTTP transport can poll a pending writer before reading STDOUT.
    if let Some(mut writer) = pending.take_upload() {
        writer.poll(&worker, Waker::noop(), true).unwrap();
    }
    let mut bytes = Vec::new();
    response.reader.read_to_end(&mut bytes).unwrap();
    assert_eq!(bytes, b"ok");
}
