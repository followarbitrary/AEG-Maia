//! Linux loopback continuity and resource check for managed UDP. Reserve
//! ports 10000..29999 on 127.1.i.1 (clients) and 127.2.i.1 (upstream sources).
//! Reserve one session slot for the new backend and a source endpoint
//! per partition and pool for candidate leases, with 20,000 ports per IP.
//! Eight receive queues and up to 4,096 pending registrations per worker.
//!
//!     (ulimit -Sn 65536 && cargo run --release --example udp_sessions -- 10000)
//!
//! On a dedicated host, choose one of 100000, 300000 or 500000, for example
//!
//!     (ulimit -Sn 524288 && cargo run --release --example udp_sessions -- 500000)
//!
//! Budget at least N+256 descriptors per process, ~2N simultaneous UDP
//! sockets and ~2N epoll watches across generations. Check the hard limit,
//! fs.file-max, fs.epoll.max_user_watches and available kernel memory first.
//! The harness never adjusts host settings.
//!
//! Optional flags after the flow count:
//! * --diagnostics samples queue drops, process PSS and open descriptors
//!   outside timed rounds. It prefers iproute2 ss and falls back to /proc.
//! * --rebind closes each client window after all replies and rebinds the
//!   same client tuples next round. Proxy sockets remain registered.
//! * --window=N (1..64) changes the burst size. Both --rebind and --window
//!   are diagnostic workloads and should be reported separately.
//! * --reloads=N keeps one cohort across N handoffs. Starts with four
//!   workers on backend A, then alternates two and three on backend B.
//!
//! * --timeline records the monotonic supervisor stages, window component
//!   timings and per-packet send-to-receive latency during reload. It adds
//!   clock reads. Compare instrumented runs only against the same mode.
//!
//! Each window sends up to 64 datagrams, echoes them from the actual backend
//! and receives every reply before opening the next window. Times below are
//! wall times for whole windows, including the harness. No retries or per-flow
//! instrumentation in workers. The first timeout, misroute or port change fails
//! the run. Summed worker RSS includes shared pages once per worker.

#[cfg(not(target_os = "linux"))]
fn main() {
    eprintln!("This workload requires Linux /proc and SO_REUSEPORT.");
}

#[cfg(target_os = "linux")]
fn main() {
    workload::run();
}

#[cfg(target_os = "linux")]
#[path = "udp_sessions/metrics.rs"]
mod metrics;
#[cfg(target_os = "linux")]
#[path = "udp_sessions/timeline.rs"]
mod timeline;
#[cfg(target_os = "linux")]
mod workload {
    use super::{metrics, timeline};
    use aeg_maia::{
        config::Config,
        module::{Module, Registry, UdpPolicy},
        net::{
            ListenerSpec,
            udp::{Handler, ManagedUdp},
        },
        process::{self, Control, ReloadResult, UdpPhase, WorkerState},
    };
    use std::{
        collections::{BTreeMap, BTreeSet},
        fs,
        net::{IpAddr, SocketAddr, UdpSocket},
        os::unix::process::CommandExt,
        path::{Path, PathBuf},
        process::{Child, Command},
        sync::Arc,
        thread,
        time::{Duration, Instant},
    };

    const WINDOW: usize = 64;
    const TIMEOUT: Duration = Duration::from_secs(15);
    const PORTS: usize = 20_000;
    const FIRST_PORT: u16 = 10_000;
    const PARTITIONS: usize = 8;

    fn client_address(index: usize) -> SocketAddr {
        (
            [127, 1, (index / PORTS) as u8, 1],
            FIRST_PORT + (index % PORTS) as u16,
        )
            .into()
    }

    fn sources(capacity: usize) -> Vec<IpAddr> {
        // The candidate lease consumes one endpoint per partition and IP.
        // Session slots are reserved separately for actual traffic.
        (0..capacity.div_ceil(PORTS - PARTITIONS))
            .map(|i| [127, 2, i as u8, 1].into())
            .collect()
    }

    struct Proxy {
        listen: SocketAddr,
        backends: [SocketAddr; 2],
        capacity: usize,
    }

    struct PassThrough(SocketAddr);
    impl Handler for PassThrough {
        fn upstream(&mut self, _: SocketAddr, _: SocketAddr) -> Option<SocketAddr> {
            Some(self.0)
        }
    }

    impl Module for Proxy {
        fn name(&self) -> &str {
            "proxy"
        }
        fn udp_listeners(&self, _: &Config) -> Result<Vec<ListenerSpec>, String> {
            Ok(vec![ListenerSpec {
                name: "echo".into(),
                address: self.listen,
            }])
        }
        fn udp_policy(&self, _: &Config, _: &str) -> Result<UdpPolicy, String> {
            Ok(UdpPolicy::Managed(ManagedUdp {
                max_sessions: self.capacity,
                receive_queues: PARTITIONS,
                owner_partitions: PARTITIONS,
                lease_min_per_pool: Some(1),
                source_ips: sources(self.capacity),
                source_port_first: FIRST_PORT,
                source_port_last: FIRST_PORT + PORTS as u16 - 1,
                idle_timeout_ms: 900_000,
                handoff_timeout_ms: if self.capacity > PORTS { 5000 } else { 500 },
                max_pending: 4096,
                ..ManagedUdp::default()
            }))
        }
        fn udp_handler(&self, config: &Config, _: &str) -> Result<Box<dyn Handler>, String> {
            let changed = config.process.workers != 4;
            Ok(Box::new(PassThrough(self.backends[usize::from(changed)])))
        }
    }

    struct Master {
        child: Child,
        dir: PathBuf,
    }
    impl Drop for Master {
        fn drop(&mut self) {
            if matches!(self.child.try_wait(), Ok(None)) {
                // SAFETY: only this child's private process group.
                unsafe { libc::kill(-(self.child.id() as i32), libc::SIGKILL) };
                let _ = self.child.wait();
            }
            let _ = fs::remove_dir_all(&self.dir);
        }
    }

    fn configure(dir: &Path, workers: usize, region: usize) {
        fs::write(dir.join("maia.toml"), format!(
            "[process]\nworkers={workers}\nstartup_timeout_ms=120000\n[memory]\nregion_bytes={region}\n"
        )).unwrap();
    }

    fn rss(pid: u32) -> usize {
        let status = fs::read_to_string(format!("/proc/{pid}/status")).unwrap();
        status
            .lines()
            .find_map(|line| line.strip_prefix("VmRSS:"))
            .unwrap()
            .split_whitespace()
            .next()
            .unwrap()
            .parse()
            .unwrap()
    }

    // Network namespace totals, sampled outside timed batches. UDP kernel
    // memory and errors are not part of process RSS.
    fn udp_pressure(label: &str) {
        let Ok(snmp) = fs::read_to_string("/proc/net/snmp") else {
            return;
        };
        let mut udp = snmp.lines().filter_map(|row| row.strip_prefix("Udp: "));
        let (Some(names), Some(values)) = (udp.next(), udp.next()) else {
            return;
        };
        let counters = names
            .split_whitespace()
            .zip(values.split_whitespace())
            .filter(|(key, _)| {
                matches!(
                    *key,
                    "InErrors" | "RcvbufErrors" | "SndbufErrors" | "MemErrors"
                )
            })
            .map(|(key, v)| format!("{key}={v}"))
            .collect::<Vec<_>>()
            .join(" ");
        let stats = fs::read_to_string("/proc/net/sockstat").unwrap_or_default();
        let limits = fs::read_to_string("/proc/sys/net/ipv4/udp_mem").unwrap_or_default();
        let stats = stats
            .lines()
            .find(|line| line.starts_with("UDP:"))
            .unwrap_or("");
        println!(
            "kernel={label} {stats} udp_mem_pages=[{}] {counters}",
            limits.trim()
        );
    }

    fn memory(status: &process::RuntimeStatus) -> String {
        let sum: usize = status
            .workers
            .iter()
            .map(|w| rss(w.identity.pid as u32))
            .sum();
        format!(
            "master_rss_kib={} workers_rss_sum_kib={sum}",
            rss(status.master_pid)
        )
    }

    fn wait_active(pid: &Path, master: u32, generation: u64, workers: usize, start: Instant) {
        while start.elapsed() < Duration::from_secs(125) {
            if let Ok(status) = process::status(pid) {
                assert_eq!(status.master_pid, master);
                if let Some(last) = &status.last_reload {
                    assert_eq!(last.result, ReloadResult::Success, "{last:?}");
                }
                if status.active_generation == Some(generation)
                    && status
                        .managed_udp
                        .as_ref()
                        .is_some_and(|s| s.phase == UdpPhase::Serving)
                    && status.workers.len() == workers
                    && status
                        .workers
                        .iter()
                        .all(|w| w.state == WorkerState::Active)
                    && status.reload_in_progress.is_none()
                {
                    let elapsed = start.elapsed().as_micros();
                    println!(
                        "generation={generation} workers={workers} ready_and_retired_us={elapsed} {}",
                        memory(&status)
                    );
                    return;
                }
            }
            thread::sleep(Duration::from_millis(2));
        }
        panic!("timed out waiting for generation {generation}");
    }

    fn socket(address: SocketAddr) -> UdpSocket {
        let s = UdpSocket::bind(address).unwrap_or_else(|e| panic!("bind {address}: {e}"));
        s.set_read_timeout(Some(TIMEOUT)).unwrap();
        s
    }

    struct Client {
        socket: Option<UdpSocket>,
        source: Option<SocketAddr>,
    }
    impl Client {
        fn new(listen: SocketAddr, index: usize, persistent: bool) -> Self {
            Self {
                socket: persistent.then(|| Self::connect(listen, index)),
                source: None,
            }
        }
        fn connect(listen: SocketAddr, index: usize) -> UdpSocket {
            let s = socket(client_address(index));
            s.connect(listen).unwrap();
            s
        }
    }

    struct Run {
        listen: SocketAddr,
        window: usize,
        persistent: bool,
        details: bool,
        pid: PathBuf,
    }
    impl Run {
        fn wait_registered(&self, count: usize) {
            let start = Instant::now();
            loop {
                let status = process::status(&self.pid).unwrap();
                let udp = status.managed_udp.unwrap();
                let total = udp.registered_sessions;
                if total == count {
                    assert_eq!(udp.phase, UdpPhase::Serving);
                    assert_eq!(udp.pending_releases, 0);
                    assert_eq!(udp.expected_partitions, PARTITIONS);
                    assert_eq!(udp.serving_partitions, udp.expected_partitions);
                    assert_eq!(udp.detected_losses, 0, "UDP driver reported a loss");
                    assert_eq!(udp.serving_readers, status.configured_workers);
                    assert_eq!(udp.parked_readers, 0);
                    assert_eq!(udp.loss_rollbacks, 0);
                    assert_eq!(udp.stop_timeouts, 0);
                    assert_eq!(udp.reinstalled_readers, 0);
                    assert_eq!(udp.partition_repairs, 0);
                    assert_eq!(udp.registry_reconnects, 0);
                    println!(
                        "verified_generation={} registered={total} partitions={}/{} losses={} partition_repairs={} registry_reconnects={}",
                        status.active_generation.unwrap(),
                        udp.serving_partitions,
                        udp.expected_partitions,
                        udp.detected_losses,
                        udp.partition_repairs,
                        udp.registry_reconnects
                    );
                    return;
                }
                assert!(
                    total < count && start.elapsed() < TIMEOUT,
                    "expected {count} registered sockets, got {total}"
                );
                thread::sleep(Duration::from_millis(2));
            }
        }
        fn inspect(&self, phase: &str, server: &UdpSocket) {
            udp_pressure(phase);
            metrics::charge(phase, server);
            if let Ok(s) = process::status(&self.pid) {
                if let Some(udp) = &s.managed_udp {
                    println!(
                        "registry={phase} state={:?} registered={} pending_releases={} partitions={}/{} losses={} duplicates={} stop_timeouts={} partition_repairs={} registry_reconnects={}",
                        udp.phase,
                        udp.registered_sessions,
                        udp.pending_releases,
                        udp.serving_partitions,
                        udp.expected_partitions,
                        udp.detected_losses,
                        udp.duplicate_registrations,
                        udp.stop_timeouts,
                        udp.partition_repairs,
                        udp.registry_reconnects
                    );
                }
                metrics::process(phase, "master", s.master_pid);
                for w in &s.workers {
                    metrics::process(phase, "worker", w.identity.pid as u32)
                }
            }
            metrics::process(phase, "client", std::process::id());
            metrics::queues(phase, self.listen, server.local_addr().unwrap());
        }
        fn sweep(
            &self,
            clients: &mut [Client],
            server: &UdpSocket,
            round: u32,
            phase: &str,
            mut trace: Option<&mut timeline::Trace>,
        ) {
            let start = Instant::now();
            let mut windows = Vec::with_capacity(clients.len().div_ceil(self.window));
            for (batch, group) in clients.chunks_mut(self.window).enumerate() {
                let base = batch * self.window;
                if !self.persistent {
                    for (i, client) in group.iter_mut().enumerate() {
                        if client.socket.is_none() {
                            client.socket = Some(Client::connect(self.listen, base + i));
                        }
                    }
                }
                let request = |i: usize| (u64::from(round) << 32 | (base + i) as u64).to_be_bytes();
                let mut observer = trace
                    .as_ref()
                    .map(|_| timeline::Observer::begin(batch, round));
                let sent = Instant::now();
                for (i, client) in group.iter().enumerate() {
                    if let Some(t) = &mut observer {
                        t.send(i);
                    }
                    client.socket.as_ref().unwrap().send(&request(i)).unwrap();
                }
                if let Some(t) = &mut observer {
                    t.issued();
                }
                let mut bytes = [0; 9];
                for _ in 0..group.len() {
                    let (n, source) = server.recv_from(&mut bytes).unwrap_or_else(|e| {
                        self.inspect("backend_timeout", server);
                        panic!("{phase} round {round} batch {batch}: missing backend packet: {e}")
                    });
                    assert_eq!(n, 8);
                    let id = u32::from_be_bytes(bytes[4..8].try_into().unwrap()) as usize;
                    let i = id.checked_sub(base).unwrap();
                    assert_eq!(bytes[..n], request(i));
                    assert!(source.ip().is_loopback());
                    assert!((FIRST_PORT..FIRST_PORT + PORTS as u16).contains(&source.port()));
                    let prior = group[i].source.get_or_insert(source);
                    assert_eq!(*prior, source, "source changed for client {id}");
                    server.send_to(&bytes[..n], source).unwrap();
                }
                if let Some(t) = &mut observer {
                    t.echoed();
                }
                for (i, client) in group.iter().enumerate() {
                    let n = client
                        .socket
                        .as_ref()
                        .unwrap()
                        .recv(&mut bytes)
                        .unwrap_or_else(|e| {
                            self.inspect("client_timeout", server);
                            panic!(
                                "{phase} round {round} client {}: missing reply: {e}",
                                base + i
                            )
                        });
                    if let Some(t) = &mut observer {
                        t.recv(i);
                    }
                    assert_eq!(bytes[..n], request(i));
                }
                windows.push(sent.elapsed().as_micros());
                if let Some(t) = observer {
                    t.finish(group.len(), trace.as_deref_mut().unwrap());
                }
                if !self.persistent {
                    for client in group {
                        client.socket = None;
                    }
                }
            }
            let elapsed = start.elapsed().as_micros();
            windows.sort_unstable();
            let percentile = |p: usize| windows[(windows.len() * p).div_ceil(1000) - 1];
            println!(
                "phase={phase} round={round} replies={} elapsed_us={elapsed} windows={} window_p50_us={} window_p99_us={} window_p999_us={} window_max_us={}",
                clients.len(),
                windows.len(),
                percentile(500),
                percentile(990),
                percentile(999),
                percentile(1000)
            );
        }
    }

    pub fn run() {
        let mut args = std::env::args().skip(1);
        let first = args.next().unwrap_or_else(|| "10000".into());
        if first == "--master" {
            let mut registry = Registry::new();
            registry
                .register(Arc::new(Proxy {
                    listen: args.next().unwrap().parse().unwrap(),
                    backends: std::array::from_fn(|_| args.next().unwrap().parse().unwrap()),
                    capacity: args.next().unwrap().parse().unwrap(),
                }))
                .unwrap();
            process::run(Path::new("maia.toml"), registry).unwrap();
            return;
        }
        let count: usize = first.parse().expect(
            "usage: udp_sessions [flow_count [--diagnostics] [--rebind] [--window=N] [--reloads=N] [--timeline]]"
        );
        assert!((1..=500_000).contains(&count), "use 1..500000 flows");
        let mut window = WINDOW;
        let mut persistent = true;
        let mut details = false;
        let mut reloads = 1u64;
        let mut timed = false;
        for arg in args {
            if let Some(n) = arg.strip_prefix("--window=") {
                window = n.parse().expect("expected integer window");
                assert!((1..=WINDOW).contains(&window), "window must be 1..=64");
            } else if let Some(n) = arg.strip_prefix("--reloads=") {
                reloads = n.parse().expect("expected integer reload count");
                assert!((1..=1000).contains(&reloads), "reloads must be 1..=1000");
            } else if arg == "--timeline" {
                timed = true;
            } else if arg == "--rebind" {
                persistent = false
            } else if arg == "--diagnostics" {
                details = true
            } else {
                panic!("unsupported workload argument {arg}")
            }
        }
        // SAFETY: reads the current soft limit without changing any settings.
        let limit = unsafe { libc::sysconf(libc::_SC_OPEN_MAX) };
        assert!(
            usize::try_from(limit).is_ok_and(|soft| soft >= count + 256),
            "raise soft nofile to at least {}",
            count + 256
        );
        let capacity = count + 1;
        let region = (128 * capacity).next_power_of_two().max(32 << 20);
        let ips = sources(capacity);
        let workers = if reloads == 1 { "4->2" } else { "4->2->3->..." };
        println!(
            "flows={count} window={window} persistent_clients={persistent} diagnostics={details} timeline={timed} nofile={limit} queues={PARTITIONS} workers={workers} reloads={reloads} source_ips={} slots={capacity} candidate_endpoints={} region_bytes={region}",
            ips.len(),
            PARTITIONS * ips.len()
        );
        udp_pressure("before");
        metrics::plan(count, if persistent { count } else { count.min(window) });
        let any = ([127, 0, 0, 1], 0).into();
        let old = socket(any);
        let new = socket(any);
        let reservation = socket(any);
        let listen = reservation.local_addr().unwrap();
        let dir = std::env::temp_dir().join(format!("maia-udp-load-{}", std::process::id()));
        fs::create_dir(&dir).unwrap();
        let pid = dir.join("aeg-maia.pid");
        configure(&dir, 4, region);
        let start = Instant::now();
        drop(reservation);
        let child = Command::new(std::env::current_exe().unwrap())
            .current_dir(&dir)
            .process_group(0)
            .args([
                "--master",
                &listen.to_string(),
                &old.local_addr().unwrap().to_string(),
                &new.local_addr().unwrap().to_string(),
                &capacity.to_string(),
            ])
            .spawn()
            .unwrap();
        let mut master = Master { child, dir };
        let id = master.child.id();
        wait_active(&pid, id, 1, 4, start);
        let run = Run {
            listen,
            window,
            persistent,
            details,
            pid: pid.clone(),
        };
        let mut clients: Vec<_> = (0..count)
            .map(|i| Client::new(listen, i, persistent))
            .collect();
        if let Some(client) = &clients[0].socket {
            metrics::charge("client_before", client);
        }
        run.sweep(&mut clients, &old, 1, "open", None);
        let sources: BTreeSet<_> = clients.iter().map(|c| c.source.unwrap()).collect();
        assert_eq!(sources.len(), count);
        let mut usage: BTreeMap<_, _> = ips.into_iter().map(|ip| (ip, 0usize)).collect();
        for source in &sources {
            *usage.get_mut(&source.ip()).expect("unexpected source IP") += 1;
        }
        for (ip, active) in usage {
            let free = PORTS - active;
            println!("source_pool={ip} active={active} unused={free} candidate={PARTITIONS}");
            assert!(free >= PARTITIONS, "missing candidate endpoints in {ip}");
        }
        run.sweep(&mut clients, &old, 2, "steady", None);
        if let Some(client) = &clients[0].socket {
            metrics::charge("client_loaded", client);
        }
        run.wait_registered(count);
        if run.details {
            run.inspect("loaded", &old)
        } else {
            udp_pressure("loaded")
        }
        println!("phase=loaded {}", memory(&process::status(&pid).unwrap()));
        let mut round = 3;
        for generation in 2..=reloads + 1 {
            let workers = if generation % 2 == 0 { 2 } else { 3 };
            configure(&master.dir, workers, region);
            let mut trace = timed.then(|| timeline::Trace::new(count, window));
            let start = Instant::now();
            let command = if timed { timeline::now() } else { 0 };
            process::control(&pid, Control::Reload).unwrap();
            thread::scope(|scope| {
                let monitor = scope.spawn(|| wait_active(&pid, id, generation, workers, start));
                loop {
                    run.sweep(&mut clients, &old, round, "reload", trace.as_mut());
                    round += 1;
                    if monitor.is_finished() {
                        break;
                    }
                }
                monitor.join().unwrap();
            });
            if let Some(trace) = trace {
                trace.report(
                    generation,
                    command,
                    &process::status(&pid).unwrap().managed_udp.unwrap(),
                );
            }
            run.sweep(&mut clients, &old, round, "after", None);
            run.wait_registered(count);
            round += 1;
        }
        let mut extra = Client::new(listen, count, true);
        run.sweep(
            std::slice::from_mut(&mut extra),
            &new,
            round,
            "new_backend",
            None,
        );
        assert!(!sources.contains(&extra.source.unwrap()));
        run.wait_registered(count + 1);
        if run.details {
            run.inspect("after", &old)
        } else {
            udp_pressure("after")
        }
        process::control(&pid, Control::Stop).unwrap();
        let stop = Instant::now();
        loop {
            if let Some(exit) = master.child.try_wait().unwrap() {
                assert!(exit.success());
                break;
            }
            assert!(stop.elapsed() < TIMEOUT, "master shutdown timed out");
            thread::sleep(Duration::from_millis(10));
        }
        println!("stable_sources={count} stable_backends={count} new_backend=ok errors=0");
    }

    #[test]
    fn large_layouts_have_room_for_the_new_backend_probe() {
        for n in [10_000, 100_000, 300_000, 500_000] {
            let capacity = n + 1;
            let ips = sources(capacity);
            assert!(ips.len() * (PORTS - PARTITIONS) >= capacity);
            assert!(!ips.contains(&client_address(n).ip()));
            assert_ne!(client_address(n), client_address(n - 1));
            if n >= PORTS {
                assert_eq!(client_address(n).port(), FIRST_PORT);
                assert_ne!(client_address(n).ip(), client_address(n - 1).ip());
            }
        }
    }

    #[test]
    fn per_pool_headroom_crosses_a_port_boundary_without_reducing_flows() {
        assert_eq!(sources(100_001).len(), 6);
        assert_eq!(sources(PORTS - PARTITIONS).len(), 1);
        assert_eq!(sources(PORTS - PARTITIONS + 1).len(), 2);
    }
}
