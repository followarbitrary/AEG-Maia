//! Capacity regressions and a repeatable loopback measurement for assembled servers.
use super::*;

#[test]
fn small_proxy_responses_fit_low_buffer_budgets() {
    for budget in [4096, 8192, 12288] {
        for (encoding, wire) in [
            ("fixed", "Content-Length: 2\r\n\r\nok"),
            (
                "chunked",
                "Transfer-Encoding: chunked\r\n\r\n2\r\nok\r\n0\r\n\r\n",
            ),
        ] {
            let origin = TcpListener::bind("127.0.0.1:0").unwrap();
            origin.set_nonblocking(true).unwrap();
            let address = origin.local_addr().unwrap();
            let mut runtime = Runtime::start_configured("budget-review", "root", &["*"], |text| {
                format!(
                    "{}\n[[modules.http.routes]]\npath='/okay'\nproxy_pass='{address}'\n",
                    text.replace(
                        "access_log = true",
                        &format!("access_log = false\nmax_buffer_bytes = {budget}")
                    )
                )
            });
            let mut client = runtime.connect();
            client.send("GET /okay HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
            let (mut upstream, _) = upstream_request(&origin, "GET /okay");
            upstream.send(&format!("HTTP/1.1 200 OK\r\n{wire}"));
            let res = client.response(false);
            println!("budget={budget} encoding={encoding} status={}", res.status);
            assert_eq!(res.status, 200, "{budget} bytes, {encoding}");
            assert_eq!(res.body, b"ok");
            drop(upstream);
            drop(client);
            runtime.stop();
        }
    }
}
#[test]
fn small_h2_responses_fit_while_data_is_blocked() {
    for budget in [131072, 262144] {
        let mut runtime = Runtime::start_configured("h2-small-budget", "ok", &["*"], |text| {
            http2_config(text).replace(
                "access_log = true",
                &format!("access_log = false\nmax_buffer_bytes = {budget}"),
            )
        });
        let mut client = h2_client::H2Client::with_settings(
            runtime.connect().0.into_inner(),
            false,
            &[0, 4, 0, 0, 0, 0],
        );
        let mut accepted = Vec::new();
        let mut busy = 0;
        for i in 0..18 {
            let stream = 2 * i + 1;
            client.request(stream, "GET", "localhost", "/");
            let (ty, flags, id, head) = client.read_frame();
            assert_eq!((ty, id), (1, stream));
            if head[0] == 0x88 {
                accepted.push(id);
            } else {
                assert!(head.starts_with(b"\x08\x03503"), "{head:?}");
                assert_eq!(flags, 5);
                busy += 1;
            }
        }
        println!(
            "h2 budget={budget} responses=18 length=2 status200={} status503={busy}",
            accepted.len()
        );
        assert_eq!(busy, 0);
        for id in accepted {
            client.frame(8, 0, id, &2_u32.to_be_bytes());
            assert_eq!(client.read_body(id, true), b"ok");
        }
        drop(client);
        runtime.stop();
    }
}

#[test]
fn upstream_limits_span_routes_and_release_on_reset_and_completion() {
    for (scope, worker, group, backend) in [
        ("worker", 1, 8, 8),
        ("group", 8, 1, 8),
        ("backend", 8, 8, 1),
    ] {
        let origin = TcpListener::bind("127.0.0.1:0").unwrap();
        origin.set_nonblocking(true).unwrap();
        let address = origin.local_addr().unwrap();
        let mut runtime = Runtime::start_configured(scope, "root", &["edge.test"], |text| {
            let conf = http2_config(text).replace(
                "max_connections = 128",
                &format!(
                    "max_connections = 1\nproxy_pool_max_idle = 0\nproxy_max_in_flight = {worker}"
                ),
            );
            format!(
                r#"{conf}
[modules.http.upstreams.api]
max_in_flight = {group}
backends = [{{address = "{address}", max_in_flight = {backend}}}]
[[modules.http.routes]]
path = "/a"
proxy_upstream = "api"
[[modules.http.routes]]
path = "/b"
proxy_upstream = "api"
"#
            )
        });
        let mut client = runtime.connect_h2();
        client.request(1, "GET", "edge.test", "/a");
        let (mut first, _) = upstream_request(&origin, "GET /a");
        // Keep the source body pending after headers have been handed off.
        first.send("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n");
        assert_eq!(client.expect_frame(1, 4, 1)[0], 0x88);
        client.request(3, "GET", "edge.test", "/b");
        let (ty, flags, id, head) = client.read_frame();
        assert_eq!((ty, id), (1, 3));
        assert!(head.starts_with(b"\x08\x03503"), "{scope} {head:?}");
        if flags & 1 == 0 {
            client.read_body(id, true);
        }
        assert_eq!(
            origin.accept().unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        client.frame(3, 0, 1, &8u32.to_be_bytes());
        first.assert_closed();
        for id in [5, 7] {
            client.request(id, "GET", "edge.test", "/b");
            let (mut peer, _) = upstream_request(&origin, "GET /b");
            peer.send("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok");
            assert_eq!(client.body(id), b"ok");
        }
        drop(client);
        runtime.stop();
    }
}

#[test]
#[ignore = "loopback measurement, run on an idle Linux host with a release server"]
fn small_h2_round_trips() {
    const WARMUP: u32 = 200;
    const REQUESTS: u32 = 3000;
    for method in ["GET", "POST"] {
        let path = if method == "GET" {
            "/".to_owned()
        } else {
            format!("/submit/{}", "a".repeat(100))
        };
        let mut runtime = Runtime::start_configured("h2-bench", "ok", &["*"], |text| {
            let mut text = http2_config(text).replace("access_log = true", "access_log = false");
            if method == "POST" {
                for i in 0..32 {
                    text.push_str(&format!("\n[[modules.http.routes]]\nmatch_type='regex'\npath='/submit/a+{i}'\nmethod='POST'\nbody='miss'\n"));
                }
                text.push_str("\n[[modules.http.routes]]\nmatch_type='regex'\npath='/submit/a+'\nmethod='POST'\nbody='ok'\n");
            }
            text
        });
        let stream = runtime.connect().0.into_inner();
        stream.set_nodelay(true).unwrap();
        let mut client = h2_client::H2Client::new(stream, false);
        let mut latency = Vec::with_capacity(REQUESTS as usize);
        let mut start = Instant::now();
        for i in 0..WARMUP + REQUESTS {
            if i == WARMUP {
                start = Instant::now();
            }
            let id = 2 * i + 1;
            let now = Instant::now();
            client.request(id, method, "localhost", &path);
            if method == "POST" {
                client.frame(0, 1, id, b"ok");
            }
            assert_eq!(client.body(id), b"ok");
            if i >= WARMUP {
                latency.push(now.elapsed().as_nanos());
            }
        }
        report(method, start.elapsed(), latency);
        drop(client);
        runtime.stop();
    }
}

#[test]
fn chunk_metadata_can_grow_after_the_head_only_with_sufficient_budget() {
    for budget in [4096, 12288] {
        let origin = TcpListener::bind("127.0.0.1:0").unwrap();
        origin.set_nonblocking(true).unwrap();
        let address = origin.local_addr().unwrap();
        let mut runtime = Runtime::start_configured("metadata", "root", &["*"], |text| {
            format!(
                "{}\n[[modules.http.routes]]\npath='/relay'\nproxy_pass='{address}'\n",
                text.replace("access_log = true", &format!("max_buffer_bytes = {budget}"))
            )
        });
        let mut client = runtime.connect();
        client.send("GET /relay HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
        let (mut upstream, _) = upstream_request(&origin, "GET /relay");
        upstream.send("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n");
        let mut status = String::new();
        client.0.read_line(&mut status).unwrap();
        assert!(status.starts_with("HTTP/1.1 200 "), "{status}");
        assert_eq!(client.headers()["transfer-encoding"], "chunked");
        upstream.send(&format!("2;test={}\r\nok\r\n0\r\n\r\n", "a".repeat(7000)));
        if budget > 8192 {
            let mut body = Vec::new();
            assert_eq!(client.read_chunk(&mut body, 2), 2);
            assert_eq!(client.read_chunk(&mut body, 2), 0);
            assert_eq!(body, b"ok");
        }
        // Once headers are committed an over-budget stream is terminated.
        client.assert_closed();
        drop(upstream);
        runtime.stop();
    }
}

#[test]
#[ignore = "loopback measurement, run on an idle Linux host with a release server"]
fn small_proxy_round_trips() {
    const WARMUP: usize = 100;
    let requests = std::env::var("AEG_MAIA_BENCH_PROXY_REQUESTS")
        .map(|s| s.parse::<usize>().unwrap())
        .unwrap_or(1000);
    assert!((100..=100_000).contains(&requests));
    for (kind, response) in [
        ("H1-fixed", "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok"),
        (
            "H1-chunked",
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n2\r\nok\r\n0\r\n\r\n",
        ),
    ] {
        let origin = TcpListener::bind("127.0.0.1:0").unwrap();
        origin.set_nonblocking(true).unwrap();
        let address = origin.local_addr().unwrap();
        let mut runtime = Runtime::start_configured("proxy-bench", "root", &["*"], |text| {
            format!(
                "{}\n[[modules.http.routes]]\npath='/bench'\nproxy_pass='{address}'\n",
                text.replace("access_log = true", "access_log = false")
            )
        });
        let mut client = runtime.connect();
        client.0.get_ref().set_nodelay(true).unwrap();
        // Sample only the main thread of this single worker. No procfs
        // accesses in the timed loop. Some kernels disable scheduler stats.
        let master = runtime.master.child.id();
        let worker = fs::read_to_string(format!("/proc/{master}/task/{master}/children"))
            .ok()
            .and_then(|children| children.trim().parse::<u32>().ok());
        let cpu_ns = || {
            fs::read_to_string(format!("/proc/{}/schedstat", worker?))
                .ok()?
                .split_whitespace()
                .next()?
                .parse::<u64>()
                .ok()
        };
        let minor_faults = || {
            let pid = worker?;
            fs::read_to_string(format!("/proc/{pid}/task/{pid}/stat"))
                .ok()?
                .rsplit_once(") ")?
                .1
                .split_whitespace()
                .nth(7)? // minflt is field 10, following PID and (comm).
                .parse::<u64>()
                .ok()
        };
        thread::scope(|scope| {
            scope.spawn(|| {
                let mut peer = accept_upstream(&origin);
                peer.0.get_ref().set_nodelay(true).unwrap();
                let host = address.to_string();
                for _ in 0..WARMUP + requests {
                    read_upstream_request(&mut peer, "GET /bench", &host);
                    peer.send(response);
                }
            });
            let mut latency = Vec::with_capacity(requests);
            let mut start = Instant::now();
            let mut cpu = None;
            let mut faults = None;
            for i in 0..WARMUP + requests {
                if i == WARMUP {
                    faults = minor_faults();
                    cpu = cpu_ns();
                    start = Instant::now();
                }
                let now = Instant::now();
                client.send("GET /bench HTTP/1.1\r\nHost: localhost\r\n\r\n");
                let res = client.response(false);
                assert_eq!(res.status, 200);
                assert_eq!(res.body, b"ok");
                if i >= WARMUP {
                    latency.push(now.elapsed().as_nanos());
                }
            }
            let elapsed = start.elapsed();
            if let Some((from, to)) = cpu.zip(cpu_ns()).filter(|(a, b)| a < b) {
                println!("worker_ns,{kind},{}", (to - from) / requests as u64);
            }
            if let Some((from, to)) = faults.zip(minor_faults()) {
                println!("minor_faults,{kind},{}", to.saturating_sub(from));
            }
            report(kind, elapsed, latency);
        });
        drop(client);
        runtime.stop();
    }
}

fn report(label: &str, elapsed: Duration, mut latency: Vec<u128>) {
    latency.sort_unstable();
    let count = latency.len();
    println!(
        "sample,{label},{count},{:.0},{},{}",
        count as f64 / elapsed.as_secs_f64(),
        latency[count.div_ceil(2) - 1],
        latency[(count * 99).div_ceil(100) - 1]
    );
}
