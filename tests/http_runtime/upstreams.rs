//! Exercise backend selection through an assembled, single-worker HTTP proxy.
use super::*;
use socket2::{Domain, Protocol, Socket, Type};

const GET: &str = "GET /balanced HTTP/1.1\r\nHost: edge.test\r\nConnection: close\r\n\r\n";
const POST: &str = "POST /balanced HTTP/1.1\r\nHost: edge.test\r\nContent-Length: 4\r\nConnection: close\r\n\r\nonce";

struct Origin {
    listener: TcpListener,
    authority: String,
}

impl Origin {
    fn new(host: &str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let authority = format!("{host}:{}", listener.local_addr().unwrap().port());
        Self {
            listener,
            authority,
        }
    }

    fn receive_post(&self) -> Client {
        let mut peer = accept_upstream(&self.listener);
        let headers = read_upstream_request(&mut peer, "POST /balanced", &self.authority);
        assert_eq!(headers["content-length"], "4");
        let mut body = [0; 4];
        peer.0.read_exact(&mut body).unwrap();
        assert_eq!(&body, b"once");
        peer
    }

    fn assert_no_connection(&self) {
        assert_eq!(
            self.listener.accept().unwrap_err().kind(),
            io::ErrorKind::WouldBlock,
            "unexpected connection to {}",
            self.authority
        );
    }
}

// Hold the port without listening. Other tests cannot claim it between the
// worker reading its configuration and connect() receiving ECONNREFUSED.
fn refused_origin() -> (Socket, String) {
    let socket = Socket::new(Domain::IPV4, Type::STREAM, Some(Protocol::TCP)).unwrap();
    socket
        .bind(&SocketAddr::from(([127, 0, 0, 1], 0)).into())
        .unwrap();
    let address = socket.local_addr().unwrap().as_socket().unwrap();
    (socket, address.to_string())
}

fn balanced(method: &str, first: &str, second: &str, options: &str) -> Runtime {
    Runtime::start_configured("upstreams", "root", &["edge.test"], |text| {
        format!(
            r#"{text}
[[modules.http.routes]]
path = "/balanced"
method = "{method}"
proxy_backends = [
    {{ address = "{first}", weight = 2 }},
    {{ address = "{second}", weight = 1 }},
]
{options}
"#
        )
    })
}

#[test]
fn mixed_sites_isolate_same_named_upstreams_and_inherit_the_global_group() {
    let [one, two, shared] = std::array::from_fn(|_| Origin::new("127.0.0.1"));
    let mut runtime = Runtime::start_configured("site-upstreams", "root", &["*"], |text| {
        let mut config = text.replace("version = \"v1\"", "versions = ['v1', 'v2']");
        config.push_str(&format!(
            r#"
[modules.http.upstreams.backend]
max_in_flight = 1
backends = [{{ address = "{}" }}]
[[modules.http.sites]]
server_names = ["shared.test"]
[[modules.http.sites.routes]]
proxy_upstream = "backend"
"#,
            shared.authority
        ));
        for (host, origin) in [("one.test", &one), ("two.test", &two)] {
            config.push_str(&format!(
                r#"
[[modules.http.sites]]
server_names = ["{host}"]
[modules.http.sites.upstreams.backend]
max_in_flight = 1
backends = [{{ address = "{}" }}]
[[modules.http.sites.routes]]
proxy_upstream = "backend"
"#,
                origin.authority
            ));
        }
        config
    });
    // Hold all three exchanges open on one connection. A shared limit or a
    // reused group handler would prevent one of the origins seeing its GET.
    let mut h2 = runtime.connect_h2();
    let pending = [
        (1, "one.test", one),
        (3, "two.test", two),
        (5, "shared.test", shared),
    ]
    .map(|(id, host, origin)| {
        h2.request(id, "GET", host, "/");
        let (peer, _) = upstream_request(&origin.listener, "GET /");
        (id, peer)
    });
    for (id, mut peer) in pending {
        peer.send(&format!("HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\n{id}"));
        assert_eq!(h2.body(id), id.to_string().as_bytes());
    }
    drop(h2);
    runtime.stop();
}

#[test]
fn same_origin_sockets_stay_with_the_site_or_explicit_global_group() {
    let origin = Origin::new("127.0.0.1");
    let mut runtime = Runtime::start_configured("site-pool", "root", &["*"], |text| {
        let mut config = text.replace("version = \"v1\"", "versions = ['v1', 'v2']");
        config.push_str(&format!(
            r#"
[modules.http.upstreams.common]
backends = [{{address = "{0}"}}]
"#,
            origin.authority
        ));
        for name in ["one", "two"] {
            config.push_str(&format!(
                r#"
[[modules.http.sites]]
server_names = ["{name}.test", "alias.{name}.test"]
[modules.http.sites.upstreams.local]
backends = [{{address = "{addr}"}}]
[[modules.http.sites.routes]]
path = "/named"
proxy_upstream = "local"
[[modules.http.sites.routes]]
path = "/direct"
proxy_pass = "{addr}"
[[modules.http.sites.routes]]
path = "/shared"
proxy_upstream = "common"
"#,
                addr = origin.authority
            ));
        }
        config
    });

    // All three scopes target the same IP, port and Host. Only aliases of
    // the same site or references to the same global group can reuse a socket.
    let mut peers = [None, None, None];
    for (host, path, scope) in [
        ("one.test", "/named", 0),
        ("two.test", "/direct", 1),
        ("one.test", "/shared", 2),
        ("alias.one.test", "/direct", 0),
        ("two.test", "/named", 1),
        ("two.test", "/shared", 2),
    ] {
        let mut c = runtime.connect();
        c.send(&format!(
            "GET {path} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n"
        ));
        let peer = peers[scope].get_or_insert_with(|| accept_upstream(&origin.listener));
        read_upstream_request(peer, &format!("GET {path}"), &origin.authority);
        peer.send(&format!(
            "HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\n{scope}"
        ));
        let response = c.response(false);
        assert_eq!(response.status, 200);
        assert_eq!(response.body, scope.to_string().as_bytes());
    }
    origin.assert_no_connection();
    runtime.stop();
}

#[test]
fn named_upstream_routes_can_shorten_or_extend_the_response_timeout() {
    for (global, route) in [(5000, 200), (200, 5000)] {
        let origin = Origin::new("127.0.0.1");
        let mut runtime =
            Runtime::start_configured("route-timeout", "root", &["edge.test"], |text| {
                let text = text.replace(
                    "[modules.http]",
                    &format!("[modules.http]\nproxy_response_timeout_ms = {global}"),
                );
                format!(
                    r#"{text}
[modules.http.upstreams.api]
backends = [{{ address = "{}" }}]
[[modules.http.routes]]
path = "/custom"
proxy_upstream = "api"
proxy_response_timeout_ms = {route}
[[modules.http.routes]]
path = "/default"
proxy_upstream = "api"
"#,
                    origin.authority
                )
            });
        for (path, timeout) in [("/custom", route), ("/default", global)] {
            let mut client = runtime.connect();
            client.send(&format!(
                "GET {path} HTTP/1.1\r\nHost: edge.test\r\nConnection: close\r\n\r\n"
            ));
            let (mut peer, _) = upstream_request(&origin.listener, &format!("GET {path}"));
            if timeout == 200 {
                // The client's 2 s read timeout will fail the test for a 5 s wait.
                assert_eq!(client.response(false).status, 504);
                peer.assert_closed();
            } else {
                // Both the initial response and the next body fragment take
                // longer than the shorter of the two configured deadlines.
                thread::sleep(Duration::from_millis(350));
                peer.send("HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 2\r\n\r\na");
                thread::sleep(Duration::from_millis(350));
                peer.send("b");
                assert_eq!(client.response(false).body, b"ab");
            }
        }
        runtime.stop();
    }
}

#[test]
fn reverse_proxy_smooth_weighted_round_robin_selects_before_pool_checkout() {
    let origins = [Origin::new("127.0.0.1"), Origin::new("localhost")];
    let mut runtime = balanced("GET", &origins[0].authority, &origins[1].authority, "");
    let mut peers = [None, None];
    for (sequence, index) in [0, 1, 0, 0, 1, 0].into_iter().enumerate() {
        let mut client = runtime.connect();
        let target = format!("GET /balanced?n={sequence}");
        client.send(&format!(
            "{target} HTTP/1.1\r\nHost: edge.test\r\nConnection: close\r\n\r\n"
        ));
        let origin = &origins[index];
        let peer = peers[index].get_or_insert_with(|| accept_upstream(&origin.listener));
        read_upstream_request(peer, &target, &origin.authority);
        peer.send(&format!(
            "HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\n{index}"
        ));
        let response = client.response(false);
        assert_eq!(response.status, 200);
        assert_eq!(response.body, index.to_string().as_bytes());
    }
    for origin in &origins {
        origin.assert_no_connection();
    }
    runtime.stop();
}

#[test]
fn reverse_proxy_refusal_before_first_write_preserves_post_and_rewrites_host() {
    let (_reservation, first) = refused_origin();
    let second = Origin::new("localhost");
    let mut runtime = balanced("POST", &first, &second.authority, "");
    let mut client = runtime.connect();
    client.send(POST);
    let mut peer = second.receive_post();
    peer.send("HTTP/1.1 201 Created\r\nContent-Length: 0\r\n\r\n");
    assert_eq!(client.response(false).status, 201);
    second.assert_no_connection();
    runtime.stop();
}

#[test]
fn reverse_proxy_full_unix_backlog_fails_over_before_first_write() {
    use std::os::unix::net::{UnixListener, UnixStream};

    let directory = TempDirectory::new("backlog");
    let path = directory.0.join("busy.sock");
    let listener = UnixListener::bind(&path).unwrap();
    // Linux accepts one pending client at backlog zero. Keep it queued so
    // the proxy sees EAGAIN from this listener while the TCP peer is healthy.
    socket2::SockRef::from(&listener).listen(0).unwrap();
    let _queued = UnixStream::connect(&path).unwrap();
    let first = format!("unix:{}", path.display());
    let second = Origin::new("127.0.0.1");
    let mut runtime = balanced("POST", &first, &second.authority, "");
    let mut client = runtime.connect();
    client.send(POST);
    let mut peer = second.receive_post();
    peer.send("HTTP/1.1 201 Created\r\nContent-Length: 0\r\n\r\n");
    assert_eq!(client.response(false).status, 201);
    second.assert_no_connection();
    runtime.stop();
}

#[test]
fn reverse_proxy_exhausted_candidates_then_all_backends_unavailable() {
    let (_a, first) = refused_origin();
    let (_b, second) = refused_origin();
    let mut runtime = balanced("GET", &first, &second, "");
    assert_eq!(runtime.exchange(GET, false).status, 502);
    assert_eq!(runtime.exchange(GET, false).status, 503);
    runtime.stop();
}

#[test]
fn reverse_proxy_does_not_replay_a_written_post_after_upstream_eof() {
    let first = Origin::new("127.0.0.1");
    let second = Origin::new("127.0.0.1");
    let mut runtime = balanced("POST", &first.authority, &second.authority, "");
    let mut client = runtime.connect();
    client.send(POST);
    // The first server consumed the entire POST but lost its reply.
    drop(first.receive_post());
    assert_eq!(client.response(false).status, 502);
    first.assert_no_connection();
    second.assert_no_connection();
    runtime.stop();
}

enum Visit {
    Probe(usize),
    Request(usize),
}

// Drive the two fake servers together. Health checks continue while a client
// request is in flight and each response explicitly ends its TCP connection.
fn serve_one(origins: &[Origin; 2], health: [u16; 2]) -> Option<Visit> {
    for (index, origin) in origins.iter().enumerate() {
        let mut peer = match origin.listener.accept() {
            Ok((stream, _)) => Client::from_stream(stream).unwrap(),
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => continue,
            Err(error) => panic!("accept origin: {error}"),
        };
        let mut line = String::new();
        peer.0.read_line(&mut line).unwrap();
        assert_eq!(peer.headers()["host"], origin.authority);
        return Some(match line.as_str() {
            "GET /health HTTP/1.1\r\n" => {
                peer.send(&format!(
                    "HTTP/1.1 {} Probe\r\nConnection: close\r\nContent-Length: 0\r\n\r\n",
                    health[index]
                ));
                Visit::Probe(index)
            }
            "GET /balanced HTTP/1.1\r\n" => {
                peer.send(&format!(
                    "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 1\r\n\r\n{index}"
                ));
                Visit::Request(index)
            }
            _ => panic!("unexpected upstream request: {line:?}"),
        });
    }
    None
}

fn wait_for_probes(origins: &[Origin; 2], health: [u16; 2]) {
    // With rise=fall=1, seeing a second probe on each origin ensures the
    // worker had a chance to process both previous results before routing.
    let mut counts = [0; 2];
    poll("two health checks per backend", || {
        match serve_one(origins, health)? {
            Visit::Probe(index) => counts[index] += 1,
            Visit::Request(_) => panic!("unexpected application request"),
        }
        counts.iter().all(|count| *count >= 2).then_some(())
    });
}

fn selected(runtime: &Runtime, origins: &[Origin; 2], health: [u16; 2]) -> usize {
    let mut client = runtime.connect();
    client.send(GET);
    let index = poll("request on a healthy backend", || {
        match serve_one(origins, health)? {
            Visit::Probe(_) => None,
            Visit::Request(index) => Some(index),
        }
    });
    let response = client.response(false);
    assert_eq!(response.status, 200);
    assert_eq!(response.body, index.to_string().as_bytes());
    index
}

#[test]
fn reverse_proxy_active_checks_remove_and_restore_a_reachable_backend() {
    let origins = [Origin::new("127.0.0.1"), Origin::new("127.0.0.1")];
    let mut runtime = balanced(
        "GET",
        &origins[0].authority,
        &origins[1].authority,
        "proxy_health = { path = '/health', interval_ms = 200, timeout_ms = 120, fall = 1, rise = 1 }",
    );
    // The first listener stays open. Only its probe response makes it unhealthy.
    let degraded = [503, 200];
    wait_for_probes(&origins, degraded);
    for _ in 0..3 {
        assert_eq!(selected(&runtime, &origins, degraded), 1);
    }
    let recovered = [200, 200];
    wait_for_probes(&origins, recovered);
    assert!((0..3).any(|_| selected(&runtime, &origins, recovered) == 0));
    runtime.stop();
}

#[test]
fn passive_5xx_reaches_the_client_once_and_removes_the_origin_from_rotation() {
    let origins = [Origin::new("127.0.0.1"), Origin::new("127.0.0.1")];
    let mut runtime = balanced("GET", &origins[0].authority, &origins[1].authority, "");
    let mut client = runtime.connect();
    client.send(GET);
    let mut peer = accept_upstream(&origins[0].listener);
    read_upstream_request(&mut peer, "GET /balanced", &origins[0].authority);
    peer.send("HTTP/1.1 503 Busy\r\nContent-Length: 4\r\n\r\nbusy");
    let response = client.response(false);
    assert_eq!(response.status, 503);
    assert_eq!(response.body, b"busy");
    origins[1].assert_no_connection();
    for _ in 0..3 {
        assert_eq!(selected(&runtime, &origins, [200, 200]), 1);
    }
    runtime.stop();
}
