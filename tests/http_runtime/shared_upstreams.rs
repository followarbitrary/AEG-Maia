//! Named upstream progress, health and probe ownership across real workers.
use super::*;

struct Origins {
    listeners: [TcpListener; 2],
    health: Option<[u16; 2]>,
    last_probe: [Option<Instant>; 2],
}

impl Origins {
    fn start(health: Option<[u16; 2]>) -> (Runtime, Self) {
        Self::configured(health, "")
    }

    fn configured(health: Option<[u16; 2]>, policy: &str) -> (Runtime, Self) {
        let listeners = std::array::from_fn(|_| {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            listener.set_nonblocking(true).unwrap();
            listener
        });
        let [first, second] = listeners.each_ref().map(|l| l.local_addr().unwrap());
        let checks = if health.is_some() {
            "health = { path = '/health', interval_ms = 300, timeout_ms = 150, fall = 1, rise = 1 }"
        } else {
            ""
        };
        let runtime = Runtime::start_configured("shared-origins", "root", &["edge.test"], |text| {
            let text = two_workers(&text);
            format!(
                r#"{text}
[modules.http.upstreams.api]
backends = [{{address='{first}', weight=2}}, {{address='{second}'}}]
{policy}
{checks}
[[modules.http.routes]]
path = '/a'
proxy_upstream = 'api'
[[modules.http.routes]]
path = '/b'
websocket = true
proxy_upstream = 'api'
"#
            )
        });
        (
            runtime,
            Self {
                listeners,
                health,
                last_probe: [None; 2],
            },
        )
    }

    fn accept(&self) -> Option<(usize, String, Client)> {
        for (index, listener) in self.listeners.iter().enumerate() {
            let mut peer = match listener.accept() {
                Ok((stream, _)) => Client::from_stream(stream).unwrap(),
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => continue,
                Err(e) => panic!("accept upstream: {e}"),
            };
            let mut line = String::new();
            peer.0.read_line(&mut line).unwrap();
            let headers = peer.headers();
            assert_eq!(headers["host"], listener.local_addr().unwrap().to_string());
            return Some((index, line, peer));
        }
        None
    }

    fn reply_probe(&mut self, index: usize, mut peer: Client) {
        let now = Instant::now();
        if let Some(last) = self.last_probe[index].replace(now) {
            // A single 300 ms cadence per backend, even with two workers and
            // two routes. Allow for the polling delay at either end.
            assert!(
                now.duration_since(last) >= Duration::from_millis(200),
                "duplicate probe for backend {index} after {:?}",
                now.duration_since(last)
            );
        }
        let status = self.health.expect("unexpected active probe")[index];
        peer.send(&format!(
            "HTTP/1.1 {status} Probe\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        ));
    }

    fn wait_for_health(&mut self) {
        // The second round confirms the first results reached the worker.
        let mut counts = [0; 2];
        poll("two rounds of shared health probes", || {
            let (index, line, peer) = self.accept()?;
            assert_eq!(line, "GET /health HTTP/1.1\r\n");
            self.reply_probe(index, peer);
            counts[index] += 1;
            counts.iter().all(|&n| n >= 2).then_some(())
        });
    }

    fn route(&mut self, client: &mut Client, path: &str, status: u16) -> usize {
        self.exchange(client, path, "", status).0
    }

    fn begin(&mut self, client: &mut Client, path: &str, headers: &str) -> (usize, Client) {
        client.send(&format!(
            "GET {path} HTTP/1.1\r\nHost: edge.test\r\n{headers}\r\n"
        ));
        poll("request at shared backend", || {
            let (index, line, peer) = self.accept()?;
            if line == "GET /health HTTP/1.1\r\n" {
                self.reply_probe(index, peer);
                return None;
            }
            assert_eq!(line, format!("GET {path} HTTP/1.1\r\n"));
            Some((index, peer))
        })
    }

    fn exchange(
        &mut self,
        client: &mut Client,
        path: &str,
        headers: &str,
        status: u16,
    ) -> (usize, Response) {
        let (index, mut peer) = self.begin(client, path, headers);
        peer.send(&format!(
            "HTTP/1.1 {status} Result\r\nContent-Length: 1\r\nConnection: close\r\n\r\n{index}"
        ));
        let response = client.response(false);
        assert_eq!(response.status, status);
        assert_eq!(response.body, index.to_string().as_bytes());
        (index, response)
    }
}

#[test]
fn least_conn_counts_streaming_bodies_across_workers_and_reload_until_completion() {
    let (mut runtime, mut origins) = Origins::configured(None, "balance = 'least_conn'");
    let [mut first, mut second] = worker_clients(&mut runtime);
    let (busy, mut peer) = origins.begin(&mut first, "/a", "");
    peer.send("HTTP/1.1 200 OK\r\nContent-Length: 1\r\nConnection: close\r\n\r\n");
    // Read the head only. The upstream body reader now owns the reservation.
    let head = first.response(true);
    assert_eq!(head.status, 200);
    for _ in 0..3 {
        assert_ne!(origins.route(&mut second, "/b", 200), busy);
    }
    drop(second);

    runtime.master.signal(libc::SIGHUP);
    runtime.wait_generation(2);
    poll("old listeners to quiesce", || {
        (runtime
            .logs()
            .matches("worker: draining generation=1 ")
            .count()
            == 2)
            .then_some(())
    });
    let mut new = runtime.connect();
    for _ in 0..3 {
        assert_ne!(origins.route(&mut new, "/a", 200), busy);
    }
    peer.send("x");
    let mut byte = [0];
    first.0.read_exact(&mut byte).unwrap();
    assert_eq!(&byte, b"x");
    runtime.wait_log(head.header("x-request-id"));
    // Once both nodes are idle, ties follow the original 2:1 weights.
    let mut counts = [0; 2];
    for _ in 0..3 {
        counts[origins.route(&mut new, "/b", 200)] += 1;
    }
    assert_eq!(counts, [2, 1]);
    runtime.stop();
}

#[test]
fn least_conn_counts_an_upgraded_websocket_until_disconnect() {
    let (mut runtime, mut origins) = Origins::configured(None, "balance = 'least_conn'");
    let [mut first, mut second] = worker_clients(&mut runtime);
    first.send(
        &websocket::UPGRADE
            .replace("localhost", "edge.test")
            .replace("/ws", "/b"),
    );
    let (busy, line, mut peer) = poll("upstream WebSocket handshake", || origins.accept());
    assert_eq!(line, "GET /b HTTP/1.1\r\n");
    peer.send(websocket::SWITCHING);
    assert_eq!(first.response(false).status, 101);
    for _ in 0..3 {
        assert_ne!(origins.route(&mut second, "/a", 200), busy);
    }
    drop(first);
    peer.assert_closed();
    poll("return WebSocket load to the other worker", || {
        (origins.route(&mut second, "/a", 200) == busy).then_some(())
    });
    runtime.stop();
}

#[test]
fn least_conn_reclaims_abandoned_attempts_after_worker_replacement() {
    let (mut runtime, mut origins) = Origins::configured(None, "balance = 'least_conn'");
    let (mut doomed, id) = local_request(&runtime);
    let (slot, pid) = worker_id(&mut runtime, &id);
    let (busy, mut peer) = origins.begin(&mut doomed, "/a", "");
    replace_worker(&mut runtime, slot, pid);
    peer.assert_closed();
    let mut clients = worker_clients(&mut runtime);
    // Even one leaked charge would permanently rule out this node whenever
    // the other is idle. Exercise both the survivor and the replacement.
    for client in &mut clients {
        assert!((0..3).any(|_| origins.route(client, "/b", 200) == busy));
    }
    runtime.stop();
}

#[test]
fn least_conn_survivor_returns_dead_worker_load_without_respawn() {
    let (mut runtime, mut origins) = Origins::configured(
        None,
        "balance = 'least_conn'\n[process.restart]\nmax_retries = 0",
    );
    let [mut doomed, mut survivor] = worker_clients(&mut runtime);
    doomed.send("GET /health HTTP/1.1\r\nHost: edge.test\r\n\r\n");
    let response = doomed.response(false);
    let (slot, pid) = worker_id(&mut runtime, response.header("x-request-id"));
    let (busy, mut peer) = origins.begin(&mut doomed, "/a", "");
    for _ in 0..3 {
        assert_ne!(origins.route(&mut survivor, "/b", 200), busy);
    }
    runtime.master.signal_worker(pid, libc::SIGKILL);
    runtime.wait_log(&format!(
        "master: restart limit exhausted slot={slot} generation=1"
    ));
    peer.assert_closed();
    // The peer notification can arrive after the master's log entry.
    poll(
        "survivor to release the dead worker's backend charge",
        || (origins.route(&mut survivor, "/b", 200) == busy).then_some(()),
    );
    runtime.stop();
}

#[test]
fn consistent_and_ip_hash_keep_affinity_across_workers_and_routes() {
    for (policy, headers) in [
        (
            "balance = 'consistent_hash'\nhash_key = 'header:X-Key'",
            "X-Key: order-12\r\n",
        ),
        ("balance = 'ip_hash'", ""),
    ] {
        let (mut runtime, mut origins) = Origins::configured(None, policy);
        let [mut first, mut second] = worker_clients(&mut runtime);
        let target = origins.exchange(&mut first, "/a", headers, 200).0;
        for _ in 0..3 {
            assert_eq!(origins.exchange(&mut second, "/b", headers, 200).0, target);
        }
        assert_eq!(origins.exchange(&mut first, "/a", headers, 503).0, target);
        assert_ne!(origins.exchange(&mut second, "/b", headers, 200).0, target);
        runtime.stop();
    }
}

#[test]
fn sticky_cookie_crosses_workers_and_is_replaced_on_failover() {
    let (mut runtime, mut origins) =
        Origins::configured(None, "balance = 'sticky'\nsticky_cookie = 'ROUTE'");
    let [mut first, mut second] = worker_clients(&mut runtime);
    let (target, response) = origins.exchange(&mut first, "/a", "", 200);
    let cookie = response.header("set-cookie").split(';').next().unwrap();
    assert!(cookie.starts_with("ROUTE="));
    let headers = format!("Cookie: unrelated=1; {cookie}\r\n");
    let (same, response) = origins.exchange(&mut second, "/b", &headers, 200);
    assert_eq!(same, target);
    assert!(!response.headers.contains_key("set-cookie"));
    assert_eq!(origins.exchange(&mut first, "/a", &headers, 503).0, target);
    let (other, response) = origins.exchange(&mut second, "/b", &headers, 200);
    assert_ne!(other, target);
    let replacement = response.header("set-cookie").split(';').next().unwrap();
    assert!(replacement.starts_with("ROUTE="));
    assert_ne!(replacement, cookie);
    runtime.stop();
}

#[test]
fn named_upstream_shares_weights_and_passive_failures_across_workers_and_routes() {
    let (mut runtime, mut origins) = Origins::start(None);
    let [mut first, mut second] = worker_clients(&mut runtime);
    // A rejected hop-by-hop option must not advance the group's first turn.
    let invalid = runtime.exchange(
        "GET /a HTTP/1.1\r\nHost: edge.test\r\nConnection: Host\r\n\r\n",
        false,
    );
    assert_eq!(invalid.status, 400);
    for (path, a, b) in [("/a", 0, 1), ("/b", 0, 0), ("/a", 1, 0)] {
        assert_eq!(origins.route(&mut first, path, 200), a);
        assert_eq!(origins.route(&mut second, path, 200), b);
    }
    // A failure on /a in one worker also removes that origin from /b in the other.
    assert_eq!(origins.route(&mut first, "/a", 503), 0);
    for _ in 0..3 {
        assert_eq!(origins.route(&mut second, "/b", 200), 1);
    }
    runtime.stop();
}

#[test]
fn replacement_worker_inherits_the_schedule_and_shares_passive_removal() {
    let (mut runtime, mut origins) = Origins::start(None);
    let (mut client, id) = local_request(&runtime);
    let (slot, pid) = worker_id(&mut runtime, &id);
    assert_eq!(origins.route(&mut client, "/a", 200), 0);
    replace_worker(&mut runtime, slot, pid);
    let [mut first, mut second] = worker_clients(&mut runtime);
    // Both slots have to participate in the remaining B, A, A, B turns.
    assert_eq!(origins.route(&mut first, "/b", 200), 1);
    assert_eq!(origins.route(&mut second, "/a", 200), 0);
    assert_eq!(origins.route(&mut first, "/a", 200), 0);
    assert_eq!(origins.route(&mut second, "/b", 503), 1);
    for _ in 0..3 {
        assert_eq!(origins.route(&mut first, "/a", 200), 0);
    }
    runtime.stop();
}

#[test]
fn named_upstream_probes_once_and_shares_removal_and_recovery() {
    let (mut runtime, mut origins) = Origins::start(Some([503, 200]));
    origins.wait_for_health();
    let mut clients = worker_clients(&mut runtime);
    for client in &mut clients {
        for path in ["/a", "/b", "/a"] {
            assert_eq!(origins.route(client, path, 200), 1);
        }
    }
    origins.health = Some([200, 200]);
    origins.wait_for_health();
    for client in &mut clients {
        assert!(
            ["/b", "/a", "/b"]
                .iter()
                .any(|path| origins.route(client, path, 200) == 0)
        );
    }
    runtime.stop();
}

// Follow the accepted probe back to the worker holding the outgoing end of
// that exact TCP connection. Both endpoints use the loopback IPv4 address.
fn probe_owner(runtime: &Runtime, peer: &Client) -> i32 {
    let stream = peer.0.get_ref();
    let ip = u32::from_ne_bytes([127, 0, 0, 1]);
    let local = format!("{ip:08X}:{:04X}", stream.peer_addr().unwrap().port());
    let remote = format!("{ip:08X}:{:04X}", stream.local_addr().unwrap().port());
    let tcp = fs::read_to_string("/proc/net/tcp").unwrap();
    let inode = tcp
        .lines()
        .skip(1)
        .find_map(|row| {
            let fields: Vec<_> = row.split_whitespace().collect();
            (fields[1] == local && fields[2] == remote && fields[3] == "01").then_some(fields[9])
        })
        .expect("established worker probe socket");
    let fd = PathBuf::from(format!("socket:[{inode}]"));
    let master = runtime.master.child.id();
    fs::read_to_string(format!("/proc/{master}/task/{master}/children"))
        .unwrap()
        .split_whitespace()
        .map(|pid| pid.parse::<i32>().unwrap())
        .find(|pid| {
            fs::read_dir(format!("/proc/{pid}/fd"))
                .unwrap()
                .filter_map(|entry| fs::read_link(entry.ok()?.path()).ok())
                .any(|path| path == fd)
        })
        .expect("probe must belong to a worker of the test master")
}

#[test]
fn named_upstream_reclaims_the_probe_after_its_worker_dies() {
    let (mut runtime, mut origins) = Origins::start(Some([200, 200]));
    // Finish the other node's probe first. Both sockets may belong to the
    // same worker, which will drop all of its outstanding TCP connections.
    let (other, line, peer) = poll("first health probe", || origins.accept());
    assert_eq!(line, "GET /health HTTP/1.1\r\n");
    origins.reply_probe(other, peer);
    let (index, line, mut peer) = poll("second health probe", || origins.accept());
    assert_ne!(index, other);
    assert_eq!(line, "GET /health HTTP/1.1\r\n");
    let owner = probe_owner(&runtime, &peer);
    // Kill the owner after the GET was sent, before it can report a result.
    runtime.master.signal_worker(owner, libc::SIGKILL);
    peer.assert_closed();
    runtime.wait_log(&format!(" pid={owner} status={}|", libc::SIGKILL));
    poll("new owner of the abandoned health probe", || {
        let (next, line, peer) = origins.accept()?;
        assert_eq!(line, "GET /health HTTP/1.1\r\n");
        if next == index {
            assert_ne!(probe_owner(&runtime, &peer), owner);
        }
        origins.reply_probe(next, peer);
        (next == index).then_some(())
    });
    runtime.stop();
}

#[test]
fn upstream_reload_preserves_unchanged_groups_and_isolates_new_or_modified_groups() {
    let (mut runtime, mut origins) = Origins::start(None);
    let mut client = runtime.connect();
    assert_eq!(origins.route(&mut client, "/a", 200), 0);
    let original = fs::read_to_string(runtime.directory.0.join("http.toml")).unwrap();
    runtime.write_config(&original.replace("max_connections = 128", "max_connections = 0"));
    runtime.master.signal(libc::SIGHUP);
    let logs = runtime.wait_log("master: reload rejected:");
    assert!(logs.contains("max_connections"), "{logs}");
    assert_eq!(origins.route(&mut client, "/b", 200), 1);
    assert_eq!(origins.route(&mut client, "/a", 200), 0);
    assert_eq!(origins.route(&mut client, "/a", 200), 0);
    drop(client);

    // The old group is due to serve B. The new name and inline route must
    // each start on A, even with identical addresses and weights.
    let [first, second] = origins
        .listeners
        .each_ref()
        .map(|l| l.local_addr().unwrap());
    let updated = format!(
        r#"{original}
[modules.http.upstreams.other]
backends = [{{address='{first}', weight=2}}, {{address='{second}'}}]
[[modules.http.routes]]
path = '/c'
proxy_upstream = 'other'
[[modules.http.routes]]
path = '/inline'
proxy_backends = [{{address='{first}', weight=2}}, {{address='{second}'}}]
"#
    );
    runtime.write_config(&updated);
    runtime.master.signal(libc::SIGHUP);
    runtime.wait_generation(2);
    let mut client = runtime.connect();
    for (path, index) in [("/a", 1), ("/c", 0), ("/b", 0), ("/inline", 0)] {
        assert_eq!(origins.route(&mut client, path, 200), index);
    }
    assert_eq!(origins.route(&mut client, "/b", 503), 0);
    drop(client);

    // Changing the weight must shed the failed node's old health, while
    // both unchanged groups continue their schedules with a single worker.
    let changed = updated
        .replacen("weight=2", "weight=3", 1)
        .replace("workers = 2", "workers = 1");
    runtime.write_config(&changed);
    runtime.master.signal(libc::SIGHUP);
    runtime.wait_generation(3);
    let mut client = runtime.connect();
    for (path, index) in [("/a", 0), ("/c", 1), ("/inline", 1)] {
        assert_eq!(origins.route(&mut client, path, 200), index);
    }
    runtime.stop();
}

#[test]
fn binary_upgrade_continues_the_schedule_and_observes_a_late_failure_from_the_predecessor() {
    let (mut runtime, mut origins) = Origins::start(None);
    let mut old = runtime.connect();
    let (index, mut peer) = origins.begin(&mut old, "/a", "");
    assert_eq!(index, 0);
    let mut previous = runtime.upgrade();
    let mut client = runtime.connect();
    assert_eq!(origins.route(&mut client, "/b", 200), 1);
    peer.send("HTTP/1.1 503 Failed\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
    assert_eq!(old.response(false).status, 503);
    assert!(previous.wait().success());
    // Both of the next two turns would use the failed backend.
    for _ in 0..2 {
        assert_eq!(origins.route(&mut client, "/a", 200), 1);
    }
    runtime.stop();
}

#[test]
fn binary_upgrade_keeps_passive_removal_after_the_old_master_exits() {
    let (mut runtime, mut origins) = Origins::configured(None, "health = { interval_ms = 30000 }");
    assert_eq!(origins.route(&mut runtime.connect(), "/a", 503), 0);
    let mut previous = runtime.upgrade();
    assert!(previous.wait().success());
    let mut client = runtime.connect();
    for _ in 0..3 {
        assert_eq!(origins.route(&mut client, "/b", 200), 1);
    }
    runtime.stop();
}

#[test]
fn upstream_preserves_passive_removal_across_reload() {
    let (mut runtime, mut origins) = Origins::start(None);
    let mut client = runtime.connect();
    assert_eq!(origins.route(&mut client, "/a", 503), 0);
    drop(client);
    runtime.master.signal(libc::SIGHUP);
    runtime.wait_generation(2);
    let mut client = runtime.connect();
    assert_eq!(origins.route(&mut client, "/b", 200), 1);
    runtime.stop();
}
