//! Admission across workers, replacement processes, and overlapping generations.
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

fn reload(runtime: &mut Runtime, config: &str) {
    runtime.write_config(config);
    runtime.master.signal(libc::SIGHUP);
    runtime.wait_generation(2);
    // Only probe the new generation once every old listener has stopped.
    poll("old HTTP listeners to quiesce", || {
        let logs = runtime.logs();
        (logs.matches("worker: draining generation=1 ").count()
            == logs.matches("master: spawned generation=1 ").count())
        .then_some(())
    });
}

fn hold_upload(client: &mut Client, extra: &str) {
    client.send(&format!(
        "POST /submit HTTP/1.1\r\nHost: edge.test\r\n{extra}Expect: 100-continue\r\nContent-Length: 1\r\n\r\n"
    ));
    assert_eq!(client.response(false).status, 100);
}

fn finish_draining(runtime: &mut Runtime, mut client: Client) {
    client.send("x");
    let response = client.response(false);
    assert_eq!(response.status, 202);
    client.assert_closed();
    // The peer can observe FIN before the connection's lease is dropped.
    // Access logging happens after the worker has finished its HTTP tick.
    runtime.wait_log(response.header("x-request-id"));
}

#[test]
fn reload_keeps_connection_charges_on_rejection_and_when_shrinking_to_one_worker() {
    let mut runtime = limited_runtime("max_connections = 2\nmax_connections_per_ip = 0");
    let [mut first, mut second] = worker_clients(&mut runtime);
    hold_upload(&mut first, "");
    hold_upload(&mut second, "");
    let original = fs::read_to_string(runtime.directory.0.join("http.toml")).unwrap();
    runtime.write_config(&original.replace("max_connections = 2", "max_connections = 0"));
    runtime.master.signal(libc::SIGHUP);
    assert!(
        runtime
            .wait_log("master: reload rejected:")
            .contains("max_connections")
    );
    assert_at_capacity(&runtime);

    let next = original
        .replace("workers = 2", "workers = 1")
        .replace("max_connections = 2", "max_connections = 1");
    reload(&mut runtime, &next);
    assert_at_capacity(&runtime);
    finish_draining(&mut runtime, first);
    assert_at_capacity(&runtime);
    finish_draining(&mut runtime, second);
    let (_fresh, _) = local_request(&runtime);
    assert_at_capacity(&runtime);
    runtime.stop();
}

#[test]
fn reload_enables_a_direct_ip_limit_over_existing_unlimited_clients() {
    let mut runtime = limited_runtime("max_connections = 8\nmax_connections_per_ip = 0");
    let mut old = runtime.connect();
    hold_upload(&mut old, "");
    let original = fs::read_to_string(runtime.directory.0.join("http.toml")).unwrap();
    reload(
        &mut runtime,
        &original.replace("max_connections_per_ip = 0", "max_connections_per_ip = 1"),
    );
    assert_at_capacity(&runtime);
    finish_draining(&mut runtime, old);
    let (_fresh, _) = local_request(&runtime);
    runtime.stop();
}

#[test]
fn draining_worker_reads_an_ip_charge_created_after_reload() {
    let mut runtime = limited_runtime(
        "max_connections = 8\nmax_connections_per_ip = 1\ntrusted_proxies = ['127.0.0.1']",
    );
    // Begin the request while the old listener owns the socket, but leave the
    // head incomplete so it has no client IP reservation when reload begins.
    let (mut old, _) = local_request(&runtime);
    let forwarded = "X-Forwarded-For: 192.0.2.1\r\n";
    old.send(&format!(
        "GET /health HTTP/1.1\r\nHost: edge.test\r\n{forwarded}"
    ));
    old.assert_no_response_yet();
    let original = fs::read_to_string(runtime.directory.0.join("http.toml")).unwrap();
    reload(&mut runtime, &original);
    let mut new = runtime.connect();
    hold_upload(&mut new, forwarded);

    old.send("\r\n");
    assert_eq!(old.response(false).status, 503);
    old.assert_closed();
    new.send("x");
    assert_eq!(new.response(false).status, 202);
    runtime.stop();
}

#[test]
fn reload_counts_forwarded_clients_and_reclaims_a_killed_draining_worker() {
    let mut runtime = Runtime::start_configured("proxy-reload", "root", &["edge.test"], |text| {
        text.replace("LOG|{generation}", "LOG|{slot}|{pid}|{generation}")
            .replace(
                "max_connections = 128",
                "max_connections = 8\nmax_connections_per_ip = 4\ntrusted_proxies = ['127.0.0.1']",
            )
    });
    let (mut old, id) = local_request(&runtime);
    let (_, pid) = worker_id(&mut runtime, &id);
    hold_upload(&mut old, "X-Forwarded-For: ::ffff:192.0.2.1\r\n");
    let original = fs::read_to_string(runtime.directory.0.join("http.toml")).unwrap();
    let next = original
        .replace("workers = 1", "workers = 2")
        .replace("max_connections_per_ip = 4", "max_connections_per_ip = 1");
    reload(&mut runtime, &next);
    let request = "GET / HTTP/1.1\r\nHost: edge.test\r\nX-Forwarded-For: 192.0.2.1\r\nConnection: close\r\n\r\n";
    assert_eq!(runtime.exchange(request, false).status, 503);
    assert_eq!(
        runtime
            .exchange(&request.replace("192.0.2.1", "2001:db8::1"), false)
            .status,
        200
    );
    signal_worker(&runtime, pid, libc::SIGKILL);
    old.assert_closed();
    runtime.wait_log(&format!(" pid={pid} status={}|", libc::SIGKILL));
    poll(
        "dead draining worker to release its forwarded IP",
        || match runtime.exchange(request, false).status {
            503 => None,
            200 => Some(()),
            status => panic!("unexpected status {status} while waiting for IP release"),
        },
    );
    runtime.stop();
}

#[test]
fn reload_shrinks_buffer_budget_below_draining_usage_without_wrapping() {
    let mut runtime = buffered_runtime(true);
    let mut old = runtime.connect();
    assert_eq!(start_upload(&mut old), 100);
    let original = fs::read_to_string(runtime.directory.0.join("http.toml")).unwrap();
    reload(
        &mut runtime,
        &original.replace("max_buffer_bytes = 102400", "max_buffer_bytes = 32768"),
    );
    // The old head alone costs over 60 KiB. A new request has no credit.
    let request = "GET /health HTTP/1.1\r\nHost: edge.test\r\nConnection: close\r\n\r\n";
    assert_eq!(runtime.exchange(request, false).status, 503);
    finish_draining(&mut runtime, old);
    assert_eq!(runtime.exchange(request, false).status, 200);
    assert!(!runtime.logs().contains("master: restart scheduled"));
    runtime.stop();
}
