//! Exercise cache coordination on real worker sockets, including the HTTP/1 reader path.
use super::*;

const GET: &str = "GET /data HTTP/1.1\r\nHost: edge.test\r\n\r\n";

fn read(client: &mut Client, bytes: &[u8], hit: bool) {
    client.send(GET);
    let response = client.response(false);
    assert_eq!(response.status, 200);
    assert_eq!(response.body, bytes);
    assert_eq!(response.headers.contains_key("age"), hit);
}

#[test]
fn cached_headers_do_not_cross_legacy_and_independent_listeners() {
    let socket = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = socket.local_addr().unwrap();
    let mut runtime =
        Runtime::start_configured("cache-listeners", "root", &["edge.test"], |text| {
            drop(socket);
            format!(
                r#"{text}
[[modules.http.routes]]
path = "/data"
body = "legacy"
headers = {{ "X-Legacy" = "yes" }}
cache = {{}}

[[modules.http.listeners]]
address = "{address}"
[[modules.http.listeners.sites]]
server_names = ["edge.test"]
[[modules.http.listeners.sites.routes]]
path = "/data"
body = "local"
cache = {{}}
[[modules.http.listeners.sites.routes]]
path = "/data"
method = "POST"
status = 204
"#
            )
        });
    let mut legacy = runtime.connect();
    let mut local = Client::connect(address).unwrap();
    read(&mut legacy, b"legacy", false);
    read(&mut local, b"local", false);
    // Both connections run on the same worker and reuse its field buffers.
    for _ in 0..3 {
        legacy.send(GET);
        let first = legacy.response(false);
        assert_eq!(first.body, b"legacy");
        assert_eq!(first.header("x-legacy"), "yes");
        assert!(first.headers.contains_key("age"));
        local.send(GET);
        let second = local.response(false);
        assert_eq!(second.body, b"local");
        assert!(!second.headers.contains_key("x-legacy"));
        assert!(second.headers.contains_key("age"));
        assert_ne!(first.header("x-request-id"), second.header("x-request-id"));
    }
    local.send("POST /data HTTP/1.1\r\nHost: EDGE.test\r\nContent-Length: 0\r\n\r\n");
    assert_eq!(local.response(false).status, 204);
    read(&mut local, b"local", false);
    read(&mut local, b"local", true);
    runtime.stop();
}

fn files(directory: TempDirectory, policy: &str) -> (Runtime, PathBuf) {
    let site = directory.0.join("site");
    fs::create_dir(&site).unwrap();
    let file = site.join("data");
    fs::write(&file, b"old").unwrap();
    let runtime = Runtime::start_in(directory, "root", &["edge.test"], |text| {
        let text = two_workers(&text);
        format!(
            r#"{text}
[[modules.http.routes]]
path = "/data"
static_root = "site"
cache = {{ {policy} }}
[[modules.http.routes]]
path = "/data"
method = "POST"
status = 204
"#
        )
    });
    (runtime, file)
}

#[test]
fn write_invalidates_warm_entries_on_both_workers() {
    let (mut runtime, file) = files(TempDirectory::new("cache-write"), "");
    let [mut writer, mut other] = worker_clients(&mut runtime);
    read(&mut writer, b"old", false);
    read(&mut other, b"old", false);
    fs::write(file, b"new").unwrap();
    read(&mut writer, b"old", true);
    read(&mut other, b"old", true);
    writer.send("POST /data HTTP/1.1\r\nHost: edge.test\r\nContent-Length: 0\r\n\r\n");
    assert_eq!(writer.response(false).status, 204);
    read(&mut writer, b"new", false);
    read(&mut other, b"new", false);
    runtime.stop();
}

#[test]
fn disk_hit_survives_memory_eviction_but_never_a_purge_on_another_worker() {
    let directory = TempDirectory::new("cache-disk");
    let disk = directory.0.join("disk");
    let policy = format!(
        "max_entries = 1, disk_path = '{}', disk_max_bytes = 1048576, purge = true",
        disk.display()
    );
    let (mut runtime, file) = files(directory, &policy);
    let [mut first, mut other] = worker_clients(&mut runtime);
    read(&mut first, b"old", false);
    fs::write(file, b"new").unwrap();
    // A second key evicts the only in-memory entry. The next GET must
    // retrieve the original bytes from disk, even on a cold worker.
    first.send("GET /data?other HTTP/1.1\r\nHost: edge.test\r\n\r\n");
    assert_eq!(first.response(false).body, b"new");
    read(&mut first, b"old", true);
    read(&mut other, b"old", true);

    other.send("PURGE /data HTTP/1.1\r\nHost: edge.test\r\n\r\n");
    assert_eq!(other.response(false).status, 204);
    read(&mut first, b"new", false);
    runtime.stop();
}

fn proxy(policy: &str, configure: impl FnOnce(&str) -> String) -> (Runtime, TcpListener) {
    let origin = TcpListener::bind("127.0.0.1:0").unwrap();
    origin.set_nonblocking(true).unwrap();
    let addr = origin.local_addr().unwrap();
    let runtime = Runtime::start_configured("cache-proxy", "root", &["edge.test"], |text| {
        let text = text.replace("version = \"v1\"", "versions = ['v1', 'v2']");
        let text = configure(&text);
        format!(
            r#"{text}
[[modules.http.routes]]
path = "/data"
proxy_pass = "{addr}"
cache = {{ {policy} }}
[[modules.http.routes]]
path = "/data"
method = "POST"
status = 204
"#
        )
    });
    (runtime, origin)
}

fn origin_reply(mut peer: Client, status: u16, body: &str) {
    peer.send(&format!(
        "HTTP/1.1 {status} Result\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    ));
}

#[test]
fn write_on_another_worker_prevents_a_late_origin_reply_from_repopulating() {
    let (mut runtime, origin) = proxy("", two_workers);
    let [mut writer, mut reader] = worker_clients(&mut runtime);
    reader.send(GET);
    let (peer, _) = upstream_request(&origin, "GET /data");
    writer.send("POST /data HTTP/1.1\r\nHost: edge.test\r\nContent-Length: 0\r\n\r\n");
    assert_eq!(writer.response(false).status, 204);
    // The original in-flight GET may complete, but the next GET must
    // contact the now-offline origin instead of hitting that late reply.
    drop(origin);
    origin_reply(peer, 200, "old");
    assert_eq!(reader.response(false).body, b"old");
    reader.send(GET);
    assert_eq!(reader.response(false).status, 502);
    runtime.stop();
}

#[test]
fn concurrent_misses_share_one_fetch_and_a_later_origin_failure_serves_stale() {
    let (mut runtime, origin) = proxy(
        "ttl_secs = 1, coalesce = true, stale_if_error_secs = 30",
        str::to_owned,
    );
    let mut leader = runtime.connect();
    let mut waiter = runtime.connect_h2();
    leader.send(GET);
    let (peer, _) = upstream_request(&origin, "GET /data");
    // A later stream completes while the first waits on the HTTP/1 fetch.
    waiter.request(1, "GET", "edge.test", "/data");
    waiter.request(3, "GET", "edge.test", "/health");
    assert_eq!(waiter.body(3), b"ok\n");
    origin_reply(peer, 200, "old");
    assert_eq!(leader.response(false).body, b"old");
    assert_eq!(waiter.body(1), b"old");
    drop(waiter);
    assert_eq!(
        origin.accept().unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );

    thread::sleep(Duration::from_millis(1100));
    leader.send(GET);
    let (peer, _) = upstream_request(&origin, "GET /data");
    origin_reply(peer, 503, "unavailable");
    let stale = leader.response(false);
    assert_eq!(stale.status, 200);
    assert_eq!(stale.body, b"old");
    assert!(stale.header("age").parse::<u64>().unwrap() >= 1);
    runtime.stop();
}

#[test]
fn stale_get_returns_while_one_background_fetch_replaces_the_entry() {
    let (mut runtime, origin) = proxy(
        "ttl_secs = 1, stale_while_revalidate_secs = 30",
        str::to_owned,
    );
    let mut client = runtime.connect();
    client.send(GET);
    let (peer, _) = upstream_request(&origin, "GET /data");
    origin_reply(peer, 200, "old");
    assert_eq!(client.response(false).body, b"old");
    thread::sleep(Duration::from_millis(1100));

    // Keep the origin silent until two complete stale responses have been read.
    read(&mut client, b"old", true);
    let (mut peer, _) = upstream_request(&origin, "GET /data");
    read(&mut client, b"old", true);
    peer.send("HTTP/1.1 200 OK\r\nContent-Length: 3\r\nConnection: close\r\n\r\nn");
    read(&mut client, b"old", true);
    peer.send("ew");
    drop(peer);
    poll("published background refresh", || {
        client.send(GET);
        let response = client.response(false);
        assert!(response.headers.contains_key("age"));
        (response.body == b"new").then_some(())
    });
    assert_eq!(
        origin.accept().unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    runtime.stop();
}

#[test]
fn stale_fallback_replaces_real_upstream_head_timeouts_on_http1_and_http2() {
    let (mut runtime, origin) = proxy("ttl_secs = 1, stale_if_error_secs = 30", |text| {
        text.replace(
            "idle_timeout_ms = 15000",
            "idle_timeout_ms = 15000\nproxy_response_timeout_ms = 300",
        )
    });
    let mut client = runtime.connect();
    client.send(GET);
    let (peer, _) = upstream_request(&origin, "GET /data");
    origin_reply(peer, 200, "old");
    assert_eq!(client.response(false).body, b"old");
    thread::sleep(Duration::from_millis(1100));

    client.send(GET);
    let (mut peer, _) = upstream_request(&origin, "GET /data");
    peer.send("HTTP/1.1 200 OK\r\n");
    let stale = client.response(false);
    assert_eq!(stale.status, 200);
    assert_eq!(stale.body, b"old");
    assert!(stale.header("age").parse::<u64>().unwrap() >= 1);
    peer.assert_closed();

    let mut h2 = runtime.connect_h2();
    h2.request(1, "GET", "edge.test", "/data");
    let (mut peer, _) = upstream_request(&origin, "GET /data");
    assert_eq!(h2.body(1), b"old");
    peer.assert_closed();
    h2.request(3, "GET", "edge.test", "/health");
    assert_eq!(h2.body(3), b"ok\n");
    drop(h2);
    runtime.stop();
}
