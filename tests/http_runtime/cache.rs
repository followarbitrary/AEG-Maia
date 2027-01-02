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

fn check_reload(disk: bool) {
    let directory = TempDirectory::new("cache-reload");
    let policy = if disk {
        format!(
            "disk_path = '{}', disk_max_bytes = 1048576, max_entries = 1",
            directory.0.join("disk").display()
        )
    } else {
        String::new()
    };
    let (mut runtime, file) = files(directory, &policy);
    let mut client = runtime.connect();
    read(&mut client, b"old", false);
    fs::write(&file, b"new").unwrap();
    if disk {
        // Evict the original key from this worker's memory before reload.
        client.send("GET /data?other HTTP/1.1\r\nHost: edge.test\r\n\r\n");
        assert_eq!(client.response(false).body, b"new");
    }
    drop(client);
    let config = fs::read_to_string(runtime.directory.0.join("http.toml"))
        .unwrap()
        .replace("workers = 2", "workers = 1");
    runtime.write_config(&config);
    runtime.master.signal(libc::SIGHUP);
    runtime.wait_generation(2);
    read(&mut runtime.connect(), b"old", true);

    let other = runtime.directory.0.join("other");
    fs::create_dir(&other).unwrap();
    fs::write(other.join("data"), b"changed").unwrap();
    runtime.write_config(&config.replace("static_root = \"site\"", "static_root = \"other\""));
    runtime.master.signal(libc::SIGHUP);
    runtime.wait_generation(3);
    read(&mut runtime.connect(), b"changed", false);
    runtime.stop();
}

#[test]
fn compatible_reload_reuses_memory_entries_and_changed_routes_start_cold() {
    check_reload(false);
}

#[test]
fn compatible_reload_reuses_disk_entries_and_changed_routes_start_cold() {
    check_reload(true);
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
fn reload_does_not_reuse_responses_from_a_different_forwarded_host_policy() {
    let (mut runtime, origin) = proxy("", str::to_owned);
    let mut trusted = runtime.connect();
    trusted.send(GET);
    let (peer, headers) = upstream_request(&origin, "GET /data");
    assert_eq!(headers["x-forwarded-host"], "edge.test");
    origin_reply(peer, 200, "trusted");
    assert_eq!(trusted.response(false).body, b"trusted");
    read(&mut trusted, b"trusted", true);
    drop(trusted);

    // Both policies accept this Host, but the wildcard no longer authorizes
    // forwarding it. The origin must see the new request before we reply.
    let config = fs::read_to_string(runtime.directory.0.join("http.toml")).unwrap();
    runtime.write_config(
        &config.replace("allowed_hosts = [\"edge.test\"]", "allowed_hosts = [\"*\"]"),
    );
    runtime.master.signal(libc::SIGHUP);
    runtime.wait_generation(2);
    runtime.wait_log("master: reaped generation=1 ");
    let mut wildcard = runtime.connect();
    wildcard.send(GET);
    wildcard.assert_no_response_yet();
    let (peer, headers) = upstream_request(&origin, "GET /data");
    assert!(!headers.contains_key("x-forwarded-host"));
    origin_reply(peer, 200, "public");
    assert_eq!(wildcard.response(false).body, b"public");
    runtime.stop();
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

fn check_coalescing(disk: bool) {
    let directory = TempDirectory::new("cache-coalesce");
    let mut policy = "coalesce = true, coalesce_timeout_ms = 5000".to_owned();
    let body = if disk {
        // Exceed the default shared response buffer, forcing the waiter to
        // read the completed file after the leader has published it.
        policy.push_str(&format!(
            ", disk_path = '{}', disk_max_bytes = 1048576, max_object_bytes = 262144",
            directory.0.join("disk").display()
        ));
        "shared".repeat(32768)
    } else {
        "shared".into()
    };
    let (mut runtime, origin) = proxy(&policy, two_workers);
    let [mut leader, mut waiter] = worker_clients(&mut runtime);
    leader.send(GET);
    let (peer, _) = upstream_request(&origin, "GET /data");
    waiter.send(GET);
    waiter.assert_no_response_yet();
    assert_eq!(
        origin.accept().unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    origin_reply(peer, 200, &body);
    assert!(leader.response(false).body == body.as_bytes());
    let response = waiter.response(false);
    assert!(response.body == body.as_bytes());
    assert!(response.headers.contains_key("age"));
    read(&mut waiter, body.as_bytes(), true);
    assert_eq!(
        origin.accept().unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    runtime.stop();
}

#[test]
fn concurrent_misses_on_distinct_workers_share_one_memory_response() {
    check_coalescing(false);
}

#[test]
fn concurrent_misses_on_distinct_workers_share_one_disk_response() {
    check_coalescing(true);
}

#[test]
fn compatible_reload_joins_the_in_flight_fetch_on_a_draining_worker() {
    check_draining_fill(false);
}

#[test]
fn binary_upgrade_joins_the_in_flight_fetch_and_keeps_the_filled_response() {
    check_draining_fill(true);
}

fn check_draining_fill(upgrade: bool) {
    let (mut runtime, origin) = proxy("coalesce = true, coalesce_timeout_ms = 5000", str::to_owned);
    let mut old = runtime.connect();
    old.send(GET);
    let (peer, _) = upstream_request(&origin, "GET /data");
    let previous = if upgrade {
        Some(runtime.upgrade())
    } else {
        runtime.master.signal(libc::SIGHUP);
        runtime.wait_generation(2);
        runtime.wait_log("worker: draining generation=1 ");
        None
    };
    let mut new = runtime.connect();
    new.send(GET);
    new.assert_no_response_yet();
    assert_eq!(
        origin.accept().unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    origin_reply(peer, 200, "shared");
    assert_eq!(old.response(false).body, b"shared");
    assert_eq!(new.response(false).body, b"shared");
    runtime.wait_log("master: reaped generation=1 ");
    if let Some(mut previous) = previous {
        assert!(previous.wait().success());
    }
    read(&mut new, b"shared", true);
    if upgrade {
        drop(new);
        let mut previous = runtime.upgrade();
        assert!(previous.wait().success());
        read(&mut runtime.connect(), b"shared", true);
    }
    runtime.stop();
}

#[test]
fn invalidated_remote_waiter_shares_the_replacement_fetch() {
    let (mut runtime, origin) = proxy("coalesce = true, coalesce_timeout_ms = 5000", two_workers);
    let [mut leader, mut waiter] = worker_clients(&mut runtime);
    leader.send(GET);
    let (old, _) = upstream_request(&origin, "GET /data");
    waiter.send(GET);
    waiter.assert_no_response_yet();
    assert_eq!(
        origin.accept().unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    let write = "POST /data HTTP/1.1\r\nHost: edge.test\r\nContent-Length: 0\r\n\r\n";
    assert_eq!(runtime.exchange(write, false).status, 204);
    let (new, _) = upstream_request(&origin, "GET /data");

    // The original client may finish its older request. Its next GET must
    // join the waiter's replacement fetch, even though both were in flight.
    origin_reply(old, 200, "old");
    assert_eq!(leader.response(false).body, b"old");
    leader.send(GET);
    leader.assert_no_response_yet();
    assert_eq!(
        origin.accept().unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    origin_reply(new, 200, "new");
    assert_eq!(waiter.response(false).body, b"new");
    assert_eq!(leader.response(false).body, b"new");
    runtime.stop();
}

#[test]
fn replaced_cache_leader_cannot_publish_a_late_reply_to_its_local_cache() {
    late_reply_after_takeover(200);
}

#[test]
fn replaced_cache_leader_cannot_withdraw_its_successors_fill() {
    late_reply_after_takeover(404);
}

fn late_reply_after_takeover(status: u16) {
    let (mut runtime, origin) = proxy(
        "coalesce = true, coalesce_timeout_ms = 100, stale_if_error_secs = 30",
        two_workers,
    );
    let [mut first, mut replacement] = worker_clients(&mut runtime);
    first.send(GET);
    let (old, _) = upstream_request(&origin, "GET /data");
    replacement.send(GET);
    let (new, _) = upstream_request(&origin, "GET /data");
    origin_reply(new, 200, "new");
    assert_eq!(replacement.response(false).body, b"new");

    // A delayed response can finish the original request. The worker
    // that lost the lease must now read its successor's completed fill.
    origin_reply(old, status, "old");
    let late = first.response(false);
    assert_eq!(late.status, status);
    assert_eq!(late.body, b"old");
    read(&mut first, b"new", true);
    read(&mut replacement, b"new", true);
    runtime.stop();
}

#[test]
fn coalesce_waiter_retries_after_the_owning_worker_dies() {
    let (mut runtime, origin) = proxy("coalesce = true, coalesce_timeout_ms = 5000", two_workers);
    let [mut leader, mut waiter] = worker_clients(&mut runtime);
    leader.send("GET /health HTTP/1.1\r\nHost: edge.test\r\n\r\n");
    let response = leader.response(false);
    let (_, pid) = worker_id(&mut runtime, response.header("x-request-id"));
    leader.send(GET);
    let (mut peer, _) = upstream_request(&origin, "GET /data");
    waiter.send(GET);
    waiter.assert_no_response_yet();
    assert_eq!(
        origin.accept().unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    let started = Instant::now();
    runtime.master.signal_worker(pid, libc::SIGKILL);
    peer.assert_closed();
    let (peer, _) = upstream_request(&origin, "GET /data");
    assert!(started.elapsed() < Duration::from_secs(2));
    origin_reply(peer, 200, "retried");
    assert_eq!(waiter.response(false).body, b"retried");
    read(&mut waiter, b"retried", true);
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
