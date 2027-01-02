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

fn h2_limited_runtime(settings: &str) -> Runtime {
    Runtime::start_configured("h2-shared-limits", "root", &["edge.test"], |text| {
        http2_config(two_workers(&text)).replace("max_connections = 128", settings)
    })
}

// The first access log identifies the worker after it released the accept
// mutex. Keep it stopped only while the second worker accepts a new socket.
fn on_other_worker<T>(runtime: &Runtime, pid: i32, operation: impl FnOnce(&Runtime) -> T) -> T {
    runtime.master.signal_worker(pid, libc::SIGSTOP);
    poll("HTTP/2 worker stopped", || {
        let status = fs::read_to_string(format!("/proc/{pid}/status")).unwrap();
        status
            .lines()
            .any(|line| line.starts_with("State:\tT"))
            .then_some(())
    });
    let result = operation(runtime);
    runtime.master.signal_worker(pid, libc::SIGCONT);
    result
}

#[test]
fn http2_one_shared_tcp_slot_allows_multiple_streams_but_no_second_socket() {
    let mut runtime = h2_limited_runtime("max_connections = 1\nmax_connections_per_ip = 0");
    let mut client = runtime.connect_h2();
    client.request(1, "POST", "edge.test", "/submit");
    client.request(3, "GET", "edge.test", "/health");
    assert_eq!(client.body(3), b"ok\n");
    let (_, pid) = worker_id(&mut runtime, "|uri=/health|");
    // A rejected HTTP/2 socket must close without a plaintext HTTP/1 503.
    on_other_worker(&runtime, pid, |runtime| runtime.connect().assert_closed());
    client.frame(0, 1, 1, b"done");
    assert_eq!(client.body(1), b"accepted");
    client.request(5, "GET", "edge.test", "/");
    assert_eq!(client.body(5), b"root");
    runtime.connect().assert_closed(); // stream completion keeps the TCP charge
    drop(client);
    runtime.stop();
}

// POST /submit with Expect: 100-continue and a mapped address, followed
// by GET / from the same canonical IPv4 client or an unrelated client.
const H2_UPLOAD: &[u8] = b"\x83\x86\x01\x09edge.test\x04\x07/submit\x0f\x14\x0c100-continue\x00\x0fx-forwarded-for\x10::ffff:192.0.2.1";
const H2_SAME_IP: &[u8] = b"\x82\x86\x01\x09edge.test\x84\x00\x0fx-forwarded-for\x09192.0.2.1";
const H2_OTHER_IP: &[u8] = b"\x82\x86\x01\x09edge.test\x84\x00\x0fx-forwarded-for\x09192.0.2.2";

#[test]
fn http2_forwarded_client_quota_spans_workers_until_response_flush_or_reset() {
    let mut runtime = h2_limited_runtime(
        "max_connections = 2\nmax_connections_per_ip = 1\ntrusted_proxies = ['127.0.0.1']",
    );
    let mut first = runtime.connect_h2();
    first.request(1, "GET", "edge.test", "/health");
    assert_eq!(first.body(1), b"ok\n");
    let (slot, pid) = worker_id(&mut runtime, "|uri=/health|");
    let mut second = on_other_worker(&runtime, pid, Runtime::connect_h2);
    second.request(1, "GET", "edge.test", "/");
    assert_eq!(second.body(1), b"root");
    let (other_slot, other_pid) = worker_id(&mut runtime, "|uri=/|");
    assert_ne!(slot, other_slot);
    assert_ne!(pid, other_pid);

    for (upload_id, get_id, reset) in [(3, 3, false), (5, 9, true)] {
        first.frame(1, 4, upload_id, H2_UPLOAD);
        assert_eq!(first.expect_frame(1, 4, upload_id), b"\x08\x03100");
        second.frame(1, 5, get_id, H2_OTHER_IP);
        assert_eq!(second.body(get_id), b"root");
        second.frame(1, 5, get_id + 2, H2_SAME_IP);
        assert!(
            second
                .expect_frame(1, 5, get_id + 2)
                .starts_with(b"\x08\x03503")
        );

        if reset {
            first.frame(3, 0, upload_id, &8_u32.to_be_bytes());
        } else {
            first.frame(0, 1, upload_id, b"done");
            assert_eq!(first.body(upload_id), b"accepted");
        }
        // Wait until the first worker has processed the reset or flushed DATA.
        first.frame(6, 0, 0, b"released");
        // Discard can finish the response in the DATA turn. Its four-byte
        // connection credit may then follow END_STREAM instead of being
        // consumed by body(). Still require the exact PING acknowledgement.
        let mut ack = first.read_frame();
        if !reset && ack.0 == 8 {
            assert_eq!(ack, (8, 0, 0, 4_u32.to_be_bytes().to_vec()));
            ack = first.read_frame();
        }
        assert_eq!(ack, (6, 1, 0, b"released".to_vec()));
        second.frame(1, 5, get_id + 4, H2_SAME_IP);
        assert_eq!(second.body(get_id + 4), b"root");
        // Wait for the second worker to release the IP before the next upload.
        second.frame(6, 0, 0, b"released");
        assert_eq!(second.expect_frame(6, 1, 0), b"released");
    }
    drop((first, second));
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
        runtime.master.signal_worker(pid, libc::SIGKILL);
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
fn binary_upgrade_preserves_connection_and_buffer_charges_until_old_requests_finish() {
    let mut runtime = buffered_runtime(true);
    let [mut large, mut small] = worker_clients(&mut runtime);
    assert_eq!(start_upload(&mut large), 100);
    hold_upload(&mut small, "");
    let mut previous = runtime.upgrade();
    assert_at_capacity(&runtime);

    // Releasing one slot permits a connection, but not another large head.
    finish_draining(&mut runtime, small);
    let (mut fresh, _) = local_request(&runtime);
    assert_eq!(start_upload(&mut fresh), 503);
    fresh.assert_closed();
    finish_draining(&mut runtime, large);
    assert!(previous.wait().success());

    let mut next = runtime.connect();
    assert_eq!(start_upload(&mut next), 100);
    let (_other, _) = local_request(&runtime);
    assert_at_capacity(&runtime);
    next.send("x");
    assert_eq!(next.response(false).status, 202);
    runtime.stop();
}

#[test]
fn binary_upgrade_rejects_incompatible_layout_without_losing_live_charges() {
    let mut runtime = limited_runtime("max_connections = 1\nmax_connections_per_ip = 1");
    let mut client = runtime.connect();
    hold_upload(&mut client, "");
    let previous = fs::read_to_string(runtime.directory.0.join("http.toml")).unwrap();
    runtime.write_config(&previous.replace("[memory]", "[memory]\nregion_bytes = 2097152"));
    let mut candidate = runtime.successor();
    let status = poll("incompatible upgrade rejection", || {
        assert!(!runtime.logs().contains("master: binary upgrade committed"));
        candidate.child.try_wait().unwrap()
    });
    runtime.master.assert_running();
    assert!(!status.success());
    assert!(
        candidate
            .logs()
            .contains("incompatible shared memory layout")
    );
    assert_at_capacity(&runtime);
    client.send("x");
    assert_eq!(client.response(false).status, 202);
    client.send("GET /health HTTP/1.1\r\nHost: edge.test\r\n\r\n");
    assert_eq!(client.response(false).body, b"ok\n");
    runtime.stop();
}

#[test]
fn binary_upgrade_reclaims_charges_when_a_draining_worker_dies() {
    let mut runtime = limited_runtime("max_connections = 1\nmax_connections_per_ip = 1");
    let (mut old, id) = local_request(&runtime);
    let (_, pid) = worker_id(&mut runtime, &id);
    hold_upload(&mut old, "");
    let mut previous = runtime.upgrade();
    assert_at_capacity(&runtime);
    previous.signal_worker(pid, libc::SIGKILL);
    old.assert_closed();
    runtime.wait_log(&format!(" pid={pid} status={}|", libc::SIGKILL));
    let mut next = wait_for_admission(&runtime, "release of the dead predecessor's slot");
    next.send("GET / HTTP/1.1\r\nHost: edge.test\r\n\r\n");
    assert_eq!(next.response(false).status, 200);
    assert_at_capacity(&runtime);
    previous.wait();
    runtime.stop();
}

#[test]
fn binary_upgrade_reclaims_charges_when_the_draining_master_dies() {
    use std::os::unix::process::ExitStatusExt;

    let mut runtime = buffered_runtime(true);
    let mut old = runtime.connect();
    assert_eq!(start_upload(&mut old), 100);
    let mut previous = runtime.upgrade();
    let (mut survivor, _) = local_request(&runtime);
    assert_at_capacity(&runtime);

    // Kill only the old supervisor. Its worker dies via PDEATHSIG without
    // a waitpid notification from that supervisor to the shared directory.
    previous.signal(libc::SIGKILL);
    assert_eq!(previous.wait().signal(), Some(libc::SIGKILL));
    old.assert_closed();

    // Recover the dead worker's TCP, IP and buffer charges while the
    // successor's existing connection still occupies the other slot.
    let mut next = wait_for_admission(&runtime, "release of the orphaned worker's slot");
    assert_eq!(start_upload(&mut next), 100);
    assert_at_capacity(&runtime);
    next.send("x");
    assert_eq!(next.response(false).status, 202);
    survivor.send("GET /health HTTP/1.1\r\nHost: edge.test\r\n\r\n");
    assert_eq!(survivor.response(false).body, b"ok\n");
    runtime.stop();
}

#[test]
fn binary_upgrade_shares_forwarded_ip_charges_in_both_directions() {
    let mut runtime = limited_runtime(
        "max_connections = 8\nmax_connections_per_ip = 1\ntrusted_proxies = ['127.0.0.1']",
    );
    let [mut uploading, mut incomplete] = worker_clients(&mut runtime);
    hold_upload(&mut uploading, "X-Forwarded-For: 192.0.2.1\r\n");
    let forwarded = "X-Forwarded-For: 192.0.2.2\r\n";
    incomplete.send(&format!(
        "GET /health HTTP/1.1\r\nHost: edge.test\r\n{forwarded}"
    ));
    incomplete.assert_no_response_yet();
    let mut previous = runtime.upgrade();
    let request = "GET / HTTP/1.1\r\nHost: edge.test\r\nX-Forwarded-For: 192.0.2.1\r\nConnection: close\r\n\r\n";
    assert_eq!(runtime.exchange(request, false).status, 503);

    // The predecessor must also see a lease acquired after the handoff.
    let mut new = runtime.connect();
    hold_upload(&mut new, forwarded);
    incomplete.send("\r\n");
    assert_eq!(incomplete.response(false).status, 503);
    incomplete.assert_closed();
    finish_draining(&mut runtime, uploading);
    assert!(previous.wait().success());
    assert_eq!(runtime.exchange(request, false).status, 200);
    new.send("x");
    assert_eq!(new.response(false).status, 202);
    runtime.stop();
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
fn http2_reload_counts_a_draining_proxy_stream_until_its_reset() {
    let mut runtime = h2_limited_runtime(
        "max_connections = 8\nmax_connections_per_ip = 1\ntrusted_proxies = ['127.0.0.1']\nmin_read_bytes_per_sec = 0",
    );
    let mut old = runtime.connect_h2();
    // Keep stream 1 alive to distinguish releasing stream 3's IP from
    // cleaning up a closed connection or a reaped worker.
    old.request(1, "POST", "edge.test", "/submit");
    old.frame(1, 4, 3, H2_UPLOAD);
    assert_eq!(old.expect_frame(1, 4, 3), b"\x08\x03100");
    let original = fs::read_to_string(runtime.directory.0.join("http.toml")).unwrap();
    reload(
        &mut runtime,
        &original.replace("workers = 2", "workers = 1"),
    );
    assert_eq!(
        old.expect_frame(7, 0, 0)[..4],
        0x7fff_ffff_u32.to_be_bytes()
    );
    let ping = old.expect_frame(6, 0, 0);
    old.frame(6, 1, 0, &ping);
    assert_eq!(old.expect_frame(7, 0, 0)[..4], 3_u32.to_be_bytes());

    let mut new = runtime.connect_h2();
    new.frame(1, 5, 1, H2_SAME_IP);
    assert!(new.expect_frame(1, 5, 1).starts_with(b"\x08\x03503"));
    new.frame(1, 5, 3, H2_OTHER_IP);
    assert_eq!(new.body(3), b"root");

    old.frame(3, 0, 3, &8_u32.to_be_bytes());
    old.frame(6, 0, 0, b"released");
    assert_eq!(old.expect_frame(6, 1, 0), b"released");
    new.frame(1, 5, 5, H2_SAME_IP);
    assert_eq!(new.body(5), b"root");
    old.frame(0, 1, 1, b"done");
    assert_eq!(old.body(1), b"accepted");
    drop((old, new));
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
    runtime.master.signal_worker(pid, libc::SIGKILL);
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
