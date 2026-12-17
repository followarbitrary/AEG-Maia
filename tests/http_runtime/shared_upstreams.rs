//! Named upstream progress, health and probe ownership across real workers.
use super::*;

struct Origins {
    listeners: [TcpListener; 2],
    health: Option<[u16; 2]>,
    last_probe: [Option<Instant>; 2],
}

impl Origins {
    fn start(health: Option<[u16; 2]>) -> (Runtime, Self) {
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
            let text = text
                .replace("workers = 1", "workers = 2")
                .replace("LOG|{generation}", "LOG|{slot}|{pid}|{generation}");
            format!(
                r#"{text}
[modules.http.upstreams.api]
backends = [{{address='{first}', weight=2}}, {{address='{second}'}}]
{checks}
[[modules.http.routes]]
path = '/a'
proxy_upstream = 'api'
[[modules.http.routes]]
path = '/b'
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
        client.send(&format!("GET {path} HTTP/1.1\r\nHost: edge.test\r\n\r\n"));
        let index = poll("request at shared backend", || {
            let (index, line, mut peer) = self.accept()?;
            if line == "GET /health HTTP/1.1\r\n" {
                self.reply_probe(index, peer);
                return None;
            }
            assert_eq!(line, format!("GET {path} HTTP/1.1\r\n"));
            peer.send(&format!(
                "HTTP/1.1 {status} Result\r\nContent-Length: 1\r\nConnection: close\r\n\r\n{index}"
            ));
            Some(index)
        });
        let response = client.response(false);
        assert_eq!(response.status, status);
        assert_eq!(response.body, index.to_string().as_bytes());
        index
    }
}

fn local_request(runtime: &Runtime) -> (Client, String) {
    // A local response identifies the accepted socket without advancing the
    // upstream scheduler. Keep the same socket for subsequent proxy requests.
    let mut client = runtime.connect();
    client.send("GET /health HTTP/1.1\r\nHost: edge.test\r\n\r\n");
    let response = client.response(false);
    assert_eq!(response.body, b"ok\n");
    (client, format!("|id={}|", response.header("x-request-id")))
}

fn worker_id(runtime: &mut Runtime, id: &str) -> (usize, i32) {
    let logs = runtime.wait_log(id);
    let line = logs.lines().find(|line| line.contains(id)).unwrap();
    let mut fields = line.split('|').skip(1);
    let slot = fields.next().unwrap().parse().unwrap();
    let pid = fields.next().unwrap().parse().unwrap();
    (slot, pid)
}

fn signal_worker(runtime: &Runtime, pid: i32, signal: i32) {
    assert!(pid > 1 && pid != runtime.master.group);
    // SAFETY: only signal a known worker of this test's dedicated child group.
    unsafe {
        assert_eq!(libc::getpgid(pid), runtime.master.group);
        assert_eq!(libc::kill(pid, signal), 0);
    }
}

fn worker_clients(runtime: &mut Runtime) -> [Client; 2] {
    let (first, id) = local_request(runtime);
    let (slot, pid) = worker_id(runtime, &id);
    // No other connection is arriving. The completed request and its access
    // log are both outside the accept mutex. Resume before testing the group.
    signal_worker(runtime, pid, libc::SIGSTOP);
    poll("worker stopped", || {
        let status = fs::read_to_string(format!("/proc/{pid}/status")).unwrap();
        status
            .lines()
            .any(|line| line.starts_with("State:\tT"))
            .then_some(())
    });
    let (second, id) = local_request(runtime);
    signal_worker(runtime, pid, libc::SIGCONT);
    let (other_slot, other_pid) = worker_id(runtime, &id);
    assert_ne!(slot, other_slot);
    assert_ne!(pid, other_pid);
    [first, second]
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
    signal_worker(&runtime, pid, libc::SIGKILL);
    runtime.wait_log(&format!(" pid={pid} status={}|", libc::SIGKILL));
    let marker = format!("master: spawned generation=1 slot={slot} ");
    poll("same-generation worker replacement", || {
        runtime.master.assert_running();
        (runtime.logs().matches(&marker).count() == 2).then_some(())
    });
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
    signal_worker(&runtime, owner, libc::SIGKILL);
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
fn upstream_reload_preserves_live_progress_on_rejection_and_isolates_new_groups() {
    let (mut runtime, mut origins) = Origins::start(None);
    let mut client = runtime.connect();
    assert_eq!(origins.route(&mut client, "/a", 200), 0);
    let original = fs::read_to_string(runtime.directory.0.join("http.toml")).unwrap();
    runtime.write_config(&original.replace("[memory]", "[memory]\ngeneration_shared_bytes = 1"));
    runtime.master.signal(libc::SIGHUP);
    let logs = runtime.wait_log("master: reload rejected:");
    assert!(logs.contains("memory.generation_shared_bytes"), "{logs}");
    assert_eq!(origins.route(&mut client, "/b", 200), 1);
    assert_eq!(origins.route(&mut client, "/a", 200), 0);
    assert_eq!(origins.route(&mut client, "/a", 200), 0);
    drop(client);

    // A new group changes the mapping layout. Both groups must start fresh,
    // even when they have exactly the same backend addresses and weights.
    let [first, second] = origins
        .listeners
        .each_ref()
        .map(|l| l.local_addr().unwrap());
    let text = original.replace("[memory]", "[memory]\ngeneration_shared_bytes = 4096");
    runtime.write_config(&format!(
        r#"{text}
[modules.http.upstreams.other]
backends = [{{address='{first}', weight=2}}, {{address='{second}'}}]
[[modules.http.routes]]
path = '/c'
proxy_upstream = 'other'
"#
    ));
    runtime.master.signal(libc::SIGHUP);
    runtime.wait_generation(2);
    let mut client = runtime.connect();
    for (path, index) in [("/a", 0), ("/c", 0), ("/b", 1), ("/c", 1)] {
        assert_eq!(origins.route(&mut client, path, 200), index);
    }
    runtime.stop();
}
