//! Exercise phase changes in the independently assembled Linux application.
use super::*;

fn phases(config: String, modules: &str) -> String {
    config.replace(
        "[modules.http]",
        &format!("[modules.http]\nphase_modules = [{modules}]"),
    )
}

fn activate(runtime: &mut Runtime, config: &str) {
    runtime.write_config(config);
    runtime.master.signal(libc::SIGHUP);
    runtime.wait_generation(2);
    // Wait for the old listener to stop accepting before probing a new socket.
    runtime.wait_log("worker: draining generation=1 ");
}

#[test]
fn rewritten_static_responses_resume_in_order_with_single_event_batches() {
    let directory = TempDirectory::new("phase-static");
    let site = directory.0.join("site");
    fs::create_dir(&site).unwrap();
    let data = vec![b'x'; 1024];
    fs::write(site.join("file.bin"), &data).unwrap();
    let mut runtime = Runtime::start_in(directory, "root", &["*"], |config| {
        phases(
            config
                .replace("workers = 1", "workers = 1\nnetwork_event_batch = 1")
                .replace("access_log = true", "access_log = false"),
            "{name='rewrite', options={from='/alias', to='/file.bin'}},
             {name='delay', options={path='/file.bin', ms=2}}",
        ) + "\n[[modules.http.routes]]\npath = '/file.bin'\nstatic_root = 'site'\n"
    });

    // Warm the small-file path, then deliver all input and FIN together.
    // Neither the timer nor a file lookup can rely on another TCP read edge.
    let request = "GET /alias HTTP/1.1\r\nHost: localhost\r\n\r\n";
    let mut client = runtime.connect();
    client.send(request);
    assert_eq!(client.response(false).body, data);
    client.send(&format!(
        "{request}{request}GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n"
    ));
    client
        .0
        .get_ref()
        .shutdown(std::net::Shutdown::Write)
        .unwrap();
    for _ in 0..2 {
        let reply = client.response(false);
        assert_eq!(reply.status, 200);
        assert_eq!(reply.body, data);
    }
    assert_eq!(client.response(false).body, b"ok\n");
    client.assert_closed();
    runtime.stop();
}

#[test]
fn sighup_keeps_a_suspended_http1_upload_and_its_client_slot() {
    let limited = |config: String| {
        config.replace(
            "max_connections = 128",
            "max_connections = 128\ntrusted_proxies = ['127.0.0.1']\nmax_connections_per_ip = 1",
        )
    };
    let mut runtime = Runtime::start_configured("phase-h1", "old", &["*"], |config| {
        phases(
            limited(config),
            "{name='server_rewrite', options={from='/upload', to='/submit'}},
             {name='delay', options={path='/submit', ms=2500}}",
        )
    });
    let mut old = runtime.connect();
    old.send("POST /upload HTTP/1.1\r\nHost: localhost\r\nX-Forwarded-For: 192.0.2.1\r\nExpect: 100-continue\r\nContent-Length: 1\r\n\r\n");
    old.assert_no_response_yet();
    // A second request for this client proves the old head has passed
    // admission. Its 100 must wait for the original Access continuation.
    let same_ip = "GET /health HTTP/1.1\r\nHost: localhost\r\nX-Forwarded-For: 192.0.2.1\r\n\r\n";
    assert_eq!(runtime.exchange(same_ip, false).status, 503);
    let next = phases(
        limited(configuration(runtime.address, "new", &["*"])),
        "{name='rewrite', options={from='/upload', to='/submit'}}",
    )
    .replace("body = \"accepted\"", "body = \"new-upload\"");
    activate(&mut runtime, &next);
    assert_eq!(runtime.exchange(same_ip, false).status, 503);
    let new = runtime.exchange(
        "POST /upload HTTP/1.1\r\nHost: localhost\r\nContent-Length: 1\r\n\r\ny",
        false,
    );
    assert_eq!(new.status, 202);
    assert_eq!(new.body, b"new-upload");
    old.0.get_mut().set_read_timeout(Some(WAIT)).unwrap();
    assert_eq!(old.response(false).status, 100);
    old.send("x");
    let finished = old.response(false);
    assert_eq!(finished.status, 202);
    assert_eq!(finished.body, b"accepted");
    assert_eq!(finished.header("connection"), "close");
    old.assert_closed();
    runtime.wait_log("master: reaped generation=1 ");
    assert_eq!(runtime.exchange(same_ip, false).status, 200);
    runtime.stop();
}

#[test]
fn sighup_resumes_an_http2_access_task_after_goaway_on_its_old_table() {
    let mut runtime = Runtime::start_configured("phase-h2", "old", &["*"], |config| {
        phases(
            http2_config(config),
            "{name='delay', options={path='/', ms=2500}}",
        )
    });
    let wire = runtime.connect().0.into_inner();
    wire.set_read_timeout(Some(WAIT)).unwrap();
    let mut old = h2_client::H2Client::new(wire, false);
    old.request(1, "GET", "localhost", "/");
    old.request(3, "GET", "localhost", "/health");
    // Stream 3 is a barrier for delivery of stream 1 and must overtake it.
    assert_eq!(old.body(3), b"ok\n");
    let next = phases(
        http2_config(configuration(runtime.address, "new", &["*"])),
        "{name='deny', options={path='/health', status=403}}",
    );
    activate(&mut runtime, &next);
    assert_eq!(
        old.expect_frame(7, 0, 0)[..4],
        0x7fff_ffff_u32.to_be_bytes()
    );
    let ping = old.expect_frame(6, 0, 0);
    old.frame(6, 1, 0, &ping);
    assert_eq!(old.expect_frame(7, 0, 0)[..4], 3_u32.to_be_bytes());

    let mut new = runtime.connect_h2();
    new.request(1, "GET", "localhost", "/");
    assert_eq!(new.body(1), b"new");
    new.request(3, "GET", "localhost", "/health");
    assert!(new.body(3).is_empty());
    runtime.wait_log("|uri=/health|url=http://localhost/health|method=GET|status=403|");
    assert_eq!(old.body(1), b"old");
    drop((old, new));
    runtime.wait_log("master: reaped generation=1 ");
    runtime.stop();
}

#[test]
fn rejected_phase_reload_keeps_the_table_until_a_valid_priority_change() {
    let rules = |priority: i16| {
        format!(
            "{{name='first', kind='deny', priority=0, options={{status=403}}}},
             {{name='second', kind='deny', priority={priority}, options={{status=429}}}}"
        )
    };
    let mut runtime = Runtime::start_configured("phase-order", "root", &["*"], |config| {
        phases(config, &rules(10))
    });
    let request = "GET / HTTP/1.1\r\nHost: localhost\r\n\r\n";
    let mut live = runtime.connect();
    live.send(request);
    assert_eq!(live.response(false).status, 403);
    let config = configuration(runtime.address, "root", &["*"]);
    runtime.write_config(&phases(config.clone(), "{name='delay', options={ms=0}}"));
    runtime.master.signal(libc::SIGHUP);
    let logs = runtime.wait_log("master: reload rejected:");
    assert!(!logs.contains("master: spawned generation=2"), "{logs}");
    live.send(request);
    assert_eq!(live.response(false).status, 403);
    assert_eq!(runtime.exchange(request, false).status, 403);
    // Same modules and declaration order. Only the second priority changes.
    activate(&mut runtime, &phases(config, &rules(-10)));
    live.assert_closed();
    assert_eq!(runtime.exchange(request, false).status, 429);
    runtime.stop();
}
