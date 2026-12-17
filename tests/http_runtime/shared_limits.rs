//! The two keep-alive sockets are pinned to distinct worker PIDs by worker_clients.
use super::*;

fn limited_runtime(settings: &str) -> Runtime {
    Runtime::start_configured("shared-limits", "root", &["edge.test"], |text| {
        two_workers(&text).replace("max_connections = 128", settings)
    })
}

fn assert_at_capacity(runtime: &Runtime) {
    // No request bytes: an excess socket must be refused at accept time.
    let mut excess = runtime.connect();
    let rejected = excess.response(false);
    assert_eq!(rejected.status, 503);
    assert_eq!(rejected.header("connection"), "close");
    excess.assert_closed();
}

fn check_two_slots(settings: &str) {
    let mut runtime = limited_runtime(settings);
    let [mut first, _second] = worker_clients(&mut runtime);
    assert_at_capacity(&runtime);

    first.send("GET /health HTTP/1.1\r\nHost: edge.test\r\nConnection: close\r\n\r\n");
    let response = first.response(false);
    assert_eq!(response.status, 200);
    first.assert_closed();
    runtime.wait_log(response.header("x-request-id"));
    let (_third, _) = local_request(&runtime);
    assert_at_capacity(&runtime);
    runtime.stop();
}

#[test]
fn max_connections_is_shared_even_before_proxy_identification() {
    check_two_slots(
        "max_connections = 2\nmax_connections_per_ip = 0\ntrusted_proxies = ['127.0.0.1']",
    );
}

#[test]
fn direct_ip_override_is_shared_and_released_on_close() {
    check_two_slots(
        "max_connections = 8\nmax_connections_per_ip = 1\nmax_connections_per_ip_overrides = { '127.0.0.1' = 2 }",
    );
}

#[test]
fn proxy_clients_share_a_quota_until_the_final_response() {
    let mut runtime =
        limited_runtime("max_connections_per_ip = 1\ntrusted_proxies = ['127.0.0.1']");
    let [mut first, mut second] = worker_clients(&mut runtime);
    first.send("POST /submit HTTP/1.1\r\nHost: edge.test\r\nX-Forwarded-For: ::ffff:192.0.2.1\r\nExpect: 100-continue\r\nContent-Length: 1\r\n\r\n");
    assert_eq!(first.response(false).status, 100);
    second.send("GET / HTTP/1.1\r\nHost: edge.test\r\nX-Forwarded-For: 2001:db8::1\r\n\r\n");
    assert_eq!(second.response(false).status, 200);
    let same = "GET / HTTP/1.1\r\nHost: edge.test\r\nX-Forwarded-For: 192.0.2.1\r\n\r\n";
    second.send(same);
    assert_eq!(second.response(false).status, 503);
    second.assert_closed();

    first.send("a");
    let response = first.response(false);
    assert_eq!(response.status, 202);
    runtime.wait_log(response.header("x-request-id"));
    assert_eq!(runtime.exchange(same, false).status, 200);
    runtime.stop();
}

fn buffered_runtime(restart: bool) -> Runtime {
    Runtime::start_configured("shared-buffers", "root", &["edge.test"], |text| {
        let config = two_workers(&text)
            .replace(
                "max_connections = 128",
                "max_connections = 2\nmax_connections_per_ip = 2\nmax_buffer_bytes = 102400\nmin_read_bytes_per_sec = 0",
            )
            .replace("max_header_bytes = 16384", "max_header_bytes = 65536");
        if restart {
            config
        } else {
            // Constrain the IP independently of the TCP cap in this case.
            config.replace("max_connections = 2", "max_connections = 3")
                + "\n[process.restart]\nmax_retries = 0\n"
        }
    })
}

fn start_upload(client: &mut Client) -> u16 {
    // Retain both the raw and parsed head while the worker awaits one byte.
    // Two such requests exceed 100 KiB. Each fits on its own.
    client.send(&format!("POST /submit HTTP/1.1\r\nHost: edge.test\r\nExpect: 100-continue\r\nContent-Length: 1\r\nX-Pad: {}\r\n\r\n", "x".repeat(30720)));
    client.response(false).status
}

#[test]
fn retained_buffers_are_shared_and_returned_after_flush() {
    let mut runtime = buffered_runtime(true);
    let [mut first, mut second] = worker_clients(&mut runtime);
    assert_eq!(start_upload(&mut first), 100);
    first.assert_no_response_yet();
    assert_eq!(start_upload(&mut second), 503);
    second.assert_closed();

    first.send("x");
    let response = first.response(false);
    assert_eq!(response.status, 202);
    runtime.wait_log(response.header("x-request-id"));
    let mut third = runtime.connect();
    assert_eq!(start_upload(&mut third), 100);
    third.send("x");
    assert_eq!(third.response(false).status, 202);
    runtime.stop();
}

fn check_worker_death(restart: bool) {
    let mut runtime = buffered_runtime(restart);
    let [mut doomed, mut survivor] = worker_clients(&mut runtime);
    doomed.send("GET /health HTTP/1.1\r\nHost: edge.test\r\n\r\n");
    let response = doomed.response(false);
    let (slot, pid) = worker_id(&mut runtime, response.header("x-request-id"));
    assert_eq!(start_upload(&mut doomed), 100);
    doomed.assert_no_response_yet();
    assert_at_capacity(&runtime);
    if restart {
        replace_worker(&mut runtime, slot, pid);
    } else {
        signal_worker(&runtime, pid, libc::SIGKILL);
        runtime.wait_log(&format!(
            "master: restart limit exhausted slot={slot} generation=1"
        ));
    }
    doomed.assert_closed();

    // The surviving worker can receive the removal after the master's log.
    // Wait for that notification to release both the TCP and IP charges.
    let mut fresh = wait_for_admission(&runtime, "dead worker to return a connection slot");
    fresh.send("GET /health HTTP/1.1\r\nHost: edge.test\r\n\r\n");
    assert_eq!(fresh.response(false).status, 200);
    assert_eq!(start_upload(&mut survivor), 100);
    survivor.send("x");
    assert_eq!(survivor.response(false).status, 202);
    assert_at_capacity(&runtime);
    runtime.stop();
}

#[test]
fn replacing_a_killed_worker_reclaims_only_its_connections_ips_and_buffers() {
    check_worker_death(true);
}

#[test]
fn worker_death_returns_capacity_even_when_restarts_are_disabled() {
    check_worker_death(false);
}

#[test]
fn reload_preserves_live_quotas_on_rejection_and_isolates_draining_workers() {
    let mut runtime = buffered_runtime(true);
    let [mut old, mut idle] = worker_clients(&mut runtime);
    assert_eq!(start_upload(&mut old), 100);
    let original = fs::read_to_string(runtime.directory.0.join("http.toml")).unwrap();
    runtime.write_config(&original.replace("[memory]", "[memory]\ngeneration_shared_bytes = 1"));
    runtime.master.signal(libc::SIGHUP);
    let logs = runtime.wait_log("master: reload rejected:");
    assert!(logs.contains("memory.generation_shared_bytes"), "{logs}");
    assert_at_capacity(&runtime);

    // A new generation can shrink both limits while the old upload still
    // retains over half the buffer budget. Each generation has its own region.
    runtime.write_config(
        &original
            .replace("max_connections = 2", "max_connections = 1")
            .replace("max_connections_per_ip = 2", "max_connections_per_ip = 1"),
    );
    runtime.master.signal(libc::SIGHUP);
    runtime.wait_generation(2);
    idle.assert_closed();
    let mut fresh = runtime.connect();
    assert_eq!(start_upload(&mut fresh), 100);
    old.send("x");
    assert_eq!(old.response(false).status, 202);
    old.assert_closed();
    assert_at_capacity(&runtime);
    fresh.send("x");
    assert_eq!(fresh.response(false).status, 202);
    runtime.stop();
}
