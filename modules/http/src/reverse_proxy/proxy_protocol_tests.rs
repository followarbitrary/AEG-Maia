use super::*;
use crate::{HttpConfig, ProxyTransport, RouteConfig, SendProxyProtocol};
use aeg_maia::net::Connector;
use aeg_maia::net::proxy_protocol::{ProxyEndpoints, Version};
use aeg_maia::timer::TimerService;
use std::net::{TcpListener, TcpStream};

pub(in crate::reverse_proxy) fn downstream(version: Option<Version>) -> Request {
    let mut req = tests::test_request();
    req.client_ip = Some("203.0.113.99".parse().unwrap());
    req.tcp = Some(Arc::new(crate::TcpMetadata {
        proxy_transport: Some(Arc::new(ProxyTransport::new(
            version,
            Some(ProxyEndpoints {
                source: "192.0.2.10:3456".parse().unwrap(),
                destination: "198.51.100.10:443".parse().unwrap(),
            }),
        ))),
        ..Default::default()
    }));
    req
}

fn worker() -> ExchangeContext {
    ExchangeContext::new(
        Connector::new(),
        TimerService::new(),
        &HttpConfig::default(),
    )
}

fn route(listener: &TcpListener, send: SendProxyProtocol) -> RouteConfig {
    RouteConfig {
        proxy_pass: Some(listener.local_addr().unwrap().to_string()),
        send_proxy_protocol: Some(send),
        ..Default::default()
    }
}

fn handler(route: &RouteConfig) -> ReverseProxyHandler {
    ReverseProxyHandler::from_route(route, None, &Default::default()).unwrap()
}

fn receive(listener: &TcpListener, count: usize, mut poll: impl FnMut()) -> (TcpStream, Vec<u8>) {
    listener.set_nonblocking(true).unwrap();
    let end = Instant::now() + Duration::from_secs(4);
    let mut peer = None;
    let mut wire = Vec::new();
    while wire.len() < count {
        assert!(Instant::now() < end, "upstream timed out after {wire:?}");
        poll();
        if peer.is_none() {
            match listener.accept() {
                Ok((socket, _)) => {
                    socket.set_nonblocking(true).unwrap();
                    peer = Some(socket);
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => continue,
                Err(e) => panic!("{e}"),
            }
        }
        let mut buf = [0; 1024];
        match peer.as_mut().unwrap().read(&mut buf) {
            Ok(0) => panic!("unexpected upstream EOF"),
            Ok(n) => wire.extend_from_slice(&buf[..n]),
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => std::thread::yield_now(),
            Err(e) => panic!("{e}"),
        }
    }
    (peer.unwrap(), wire)
}

const V1: &[u8] = b"PROXY TCP4 192.0.2.10 198.51.100.10 3456 443\r\n";
const V2: &[u8] =
    b"\r\n\r\n\0\r\nQUIT\n\x21\x11\x00\x0c\xc0\x00\x02\x0a\xc6\x33\x64\x0a\x0d\x80\x01\xbb";

#[test]
fn sends_one_header_per_tcp_connection_and_retires_downstream_idle_sockets() {
    let worker = worker();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let handler = handler(&route(&listener, SendProxyProtocol::Auto));
    let a = downstream(Some(Version::V1));
    let b = downstream(Some(Version::V1));
    let mut relay = handler.start(&a, false).unwrap();
    let head = relay.upload.output.clone();
    let (mut peer, wire) = receive(&listener, V1.len() + head.len(), || {
        worker.connector.dispatch_network_events().unwrap();
        relay.poll(&worker, Waker::noop(), true).unwrap();
    });
    assert_eq!(wire, [V1, &head].concat());
    let finish = |peer: &mut TcpStream, relay: &mut Relay| {
        peer.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
            .unwrap();
        let end = Instant::now() + Duration::from_secs(3);
        loop {
            assert!(Instant::now() < end);
            worker.connector.dispatch_network_events().unwrap();
            if let ExchangePoll::Ready { response, .. } =
                relay.poll(&worker, Waker::noop(), true).unwrap()
            {
                assert_eq!(response.status, 200);
                break;
            }
        }
    };
    finish(&mut peer, &mut relay);
    let mut second = handler.start(&a, false).unwrap();
    second.poll(&worker, Waker::noop(), true).unwrap();
    assert!(second.dial.reused);
    peer.set_nonblocking(false).unwrap();
    peer.set_read_timeout(Some(Duration::from_secs(2))).unwrap();
    let mut wire = vec![0; head.len()];
    peer.read_exact(&mut wire).unwrap();
    assert_eq!(wire, head);
    finish(&mut peer, &mut second);
    let mut other = handler.start(&b, false).unwrap();
    let (mut second_peer, wire) = receive(&listener, V1.len() + head.len(), || {
        worker.connector.dispatch_network_events().unwrap();
        other.poll(&worker, Waker::noop(), true).unwrap();
    });
    assert_eq!(wire, [V1, &head].concat());
    finish(&mut second_peer, &mut other);
    worker.close_downstream(a.proxy_transport().unwrap());
    assert_eq!(peer.read(&mut [0u8; 1]).unwrap(), 0);
    let mut still_live = handler.start(&b, false).unwrap();
    still_live.poll(&worker, Waker::noop(), true).unwrap();
    assert!(still_live.dial.reused);
}

#[test]
fn outbound_version_precedes_http2_and_tls_without_using_xff() {
    use SendProxyProtocol::{Auto, V1 as Text, V2 as Binary};
    for (policy, incoming, tls, expected) in [
        (Text, Some(Version::V2), true, V1),
        (Auto, None, true, V2),
        (Binary, Some(Version::V1), false, V2),
        (Auto, Some(Version::V1), false, V1),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut route = route(&listener, policy);
        route.proxy_http_version = Some(ProxyHttpVersion::V2);
        if tls {
            route.proxy_tls = Some(ProxyTlsConfig {
                verify: false,
                ..Default::default()
            });
        }
        let request = downstream(incoming);
        let mut relay = handler(&route).start(&request, false).unwrap();
        let worker = worker();
        let protocol: &[u8] = if tls { b"\x16\x03" } else { crate::v2::PREFACE };
        let (_peer, wire) = receive(&listener, expected.len() + protocol.len(), || {
            worker.connector.dispatch_network_events().unwrap();
            relay.poll(&worker, Waker::noop(), true).unwrap();
        });
        assert!(wire.starts_with(&[expected, protocol].concat()), "{wire:?}");
    }
}

#[test]
fn http2_streams_share_a_connection_only_with_the_same_downstream_and_version() {
    let worker = worker();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let open = |request, policy| {
        let mut route = route(&listener, policy);
        route.proxy_http_version = Some(ProxyHttpVersion::V2);
        handler(&route).start(request, false).unwrap()
    };
    let a = downstream(Some(Version::V1));
    let b = downstream(Some(Version::V1));
    let mut first = open(&a, SendProxyProtocol::Auto);
    let poll = |relay: &mut Relay| {
        worker.connector.dispatch_network_events().unwrap();
        relay.poll(&worker, Waker::noop(), true).unwrap();
    };
    let (mut peer, wire) = receive(&listener, V1.len() + 24, || poll(&mut first));
    assert!(wire.starts_with(&[V1, crate::v2::PREFACE].concat()));
    peer.write_all(&[0, 0, 0, 4, 0, 0, 0, 0, 0]).unwrap();
    let end = Instant::now() + Duration::from_secs(3);
    while !first.started {
        assert!(Instant::now() < end);
        poll(&mut first);
    }
    let mut sibling = open(&a, SendProxyProtocol::V1);
    poll(&mut sibling);
    assert!(sibling.dial.reused);
    for (request, mode, prefix) in [
        (&b, SendProxyProtocol::Auto, V1),
        (&a, SendProxyProtocol::V2, V2),
        (&a, SendProxyProtocol::Off, &[][..]),
    ] {
        let mut other = open(request, mode);
        let (_socket, wire) = receive(&listener, prefix.len() + 24, || poll(&mut other));
        assert!(wire.starts_with(&[prefix, crate::v2::PREFACE].concat()));
        assert!(!other.dial.reused);
    }
    drop((sibling, first));
    worker.close_downstream(a.proxy_transport().unwrap());
    // Drain any outstanding control frames before checking for FIN.
    let end = Instant::now() + Duration::from_secs(3);
    loop {
        assert!(Instant::now() < end);
        match peer.read(&mut [0u8; 1024]) {
            Ok(0) => break,
            Ok(_) => (),
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => std::thread::yield_now(),
            Err(e) => panic!("{e}"),
        }
    }
}

#[test]
fn named_websocket_upstream_preserves_header_across_failover_and_sends_before_upgrade() {
    let worker = worker();
    let listeners = [
        TcpListener::bind("127.0.0.1:0").unwrap(),
        TcpListener::bind("127.0.0.1:0").unwrap(),
    ];
    let group = toml::from_str(&format!(
        "backends = [{{address='{}'}}, {{address='{}'}}]\nsend_proxy_protocol = 'v2'",
        listeners[0].local_addr().unwrap(),
        listeners[1].local_addr().unwrap(),
    ))
    .unwrap();
    let proxy = ReverseProxyHandler::from_named(
        "api",
        &group,
        None,
        ProxyHttpVersion::V1,
        &Default::default(),
    )
    .unwrap()
    .with_websocket();
    let ctx = HttpContext::new(downstream(None), "websocket".into());
    let mut relay = proxy.prepare_relay(&ctx, false, true).unwrap();
    let first = relay.selected.as_ref().unwrap().index;
    assert!(matches!(relay.on_failure(502), Ok(ExchangePoll::Yield)));
    let expected = [V2, b"GET / HTTP/1.1\r\n"].concat();
    let (_socket, wire) = receive(&listeners[1 - first], expected.len(), || {
        worker.connector.dispatch_network_events().unwrap();
        relay
            .poll_websocket(&worker, Waker::noop(), &ctx, None)
            .unwrap();
    });
    assert!(wire.starts_with(&expected));
    assert!(relay.started);
    assert!(matches!(relay.on_failure(502), Err(502)));
}

#[test]
fn requests_without_tcp_metadata_emit_unknown_or_unspec_and_never_pool() {
    let worker = worker();
    for (mode, prefix) in [
        (SendProxyProtocol::V1, b"PROXY UNKNOWN\r\n" as &[u8]),
        (SendProxyProtocol::Auto, b"\r\n\r\n\0\r\nQUIT\n\x21\0\0\0"),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut request = tests::test_request();
        request.version = crate::Version::Http3;
        let mut relay = handler(&route(&listener, mode))
            .start(&request, false)
            .unwrap();
        let expected = [prefix, b"GET "].concat();
        assert!(!relay.poolable);
        let (_socket, wire) = receive(&listener, expected.len(), || {
            worker.connector.dispatch_network_events().unwrap();
            relay.poll(&worker, Waker::noop(), true).unwrap();
        });
        assert!(wire.starts_with(&expected));
    }
}

#[test]
fn health_checks_use_local_or_actual_probe_endpoints() {
    use SendProxyProtocol::{Auto, V1, V2};
    for policy in [V1, V2, Auto] {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut route = route(&listener, policy);
        route.proxy_health = Some(ProxyHealthConfig {
            path: Some("/ready".into()),
            ..Default::default()
        });
        let worker = worker();
        let proxy = handler(&route);
        proxy.on_worker_start(&worker).unwrap();
        let (peer, bytes) = receive(&listener, 60, || {
            worker.connector.dispatch_network_events().unwrap();
            worker.poll_health_checks();
        });
        let mut expected = if policy == V1 {
            format!(
                "PROXY TCP4 127.0.0.1 127.0.0.1 {} {}\r\n",
                peer.peer_addr().unwrap().port(),
                peer.local_addr().unwrap().port()
            )
            .into_bytes()
        } else {
            b"\r\n\r\n\0\r\nQUIT\n\x20\x00\x00\x00".to_vec()
        };
        expected.extend_from_slice(b"GET /ready ");
        assert!(bytes.starts_with(&expected), "{bytes:?}");
    }
}

#[test]
fn repeat_requests_reuse_bound_origins_without_merging_versions_or_downstreams() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let one = handler(&route(&listener, SendProxyProtocol::V1));
    let two = handler(&route(&listener, SendProxyProtocol::V2));
    let a = downstream(None);
    let b = downstream(None);
    let first = one.start(&a, false).unwrap();
    let second = two.start(&a, false).unwrap();
    assert_ne!(first.origin.key, second.origin.key);
    assert_ne!(first.origin.key, one.start(&b, false).unwrap().origin.key);
    for (proxy, expected) in [(&one, &first), (&two, &second)] {
        let again = proxy.start(&a, false).unwrap();
        assert!(Arc::ptr_eq(&expected.origin, &again.origin));
        let no_tcp = tests::test_request();
        let unbound = proxy.start(&no_tcp, false).unwrap();
        assert!(!unbound.poolable);
        assert!(Arc::ptr_eq(
            &unbound.origin,
            &proxy.start(&no_tcp, false).unwrap().origin
        ));
    }
}

#[cfg(any(target_os = "linux", windows))]
#[test]
fn private_pool_miss_does_not_wait_for_unrelated_socket_returns() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let handler = handler(&route(&listener, SendProxyProtocol::Auto));
    let worker = ExchangeContext::new(
        Connector::new(),
        TimerService::new(),
        &HttpConfig {
            proxy_pool_max_idle: 1,
            ..Default::default()
        },
    );
    let a = downstream(None);
    let b = downstream(None);
    let _busy = handler.start(&a, false).unwrap();
    let _permit = worker.upstreams.reserve_socket().unwrap();
    let mut other = handler.start(&b, false).unwrap();
    let status = other
        .poll_http1(&worker, Waker::noop(), true, &mut None)
        .unwrap();
    assert_eq!(other.dial.pool_yields, 0);
    assert!(!matches!(status, ExchangePoll::Yield));
}

#[test]
fn binding_cache_is_bounded_and_respects_host_overrides_and_tls_identity() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let a = downstream(Some(Version::V2));
    let proxy = |host: &str| {
        let mut r = route(&listener, SendProxyProtocol::Auto);
        r.proxy_host = Some(host.to_owned());
        r.proxy_pass = Some(format!("https://{}", listener.local_addr().unwrap()));
        handler(&r)
    };
    let first = proxy("first.test");
    let second = proxy("second.test");
    let third = proxy("third.test");
    let initial = first.start(&a, false).unwrap();
    let configured = &first.group.nodes[0].key;
    assert!(Arc::ptr_eq(
        &configured.authority,
        &initial.origin.key.authority
    ));
    assert!(Arc::ptr_eq(
        configured.tls.as_ref().unwrap(),
        initial.origin.key.tls.as_ref().unwrap()
    ));
    let other = second.start(&a, false).unwrap();
    assert_ne!(initial.origin.key, other.origin.key);
    let older = Arc::downgrade(&other.origin);
    let key = other.origin.key.clone();
    drop(other);
    assert_eq!(older.strong_count(), 1);
    let last = third.start(&a, false).unwrap();
    assert_ne!(last.origin.key, key);
    assert_eq!(older.strong_count(), 0);
    assert_eq!(second.start(&a, false).unwrap().origin.key, key);
    assert!(Arc::ptr_eq(
        &initial.origin,
        &first.start(&a, false).unwrap().origin
    ));
    let identity = Arc::downgrade(a.proxy_transport().unwrap());
    drop(a);
    assert_eq!(identity.strong_count(), 0);
    assert!(!key.can_pool());
}
