//! An assembled process test. Linux forks before any threads start and
//! Windows re-enters this binary with the original command line.
#[cfg(not(any(target_os = "linux", windows)))]
fn main() {}

#[cfg(any(target_os = "linux", windows))]
#[path = "udp_sessions/probe.rs"]
mod probe;

#[cfg(any(target_os = "linux", windows))]
fn main() {
    suite::run()
}

#[cfg(any(target_os = "linux", windows))]
#[path = "udp_sessions"]
mod suite {
    use super::probe::{Identity, Probe, Trace};
    use aeg_maia::{
        module::Registry,
        process::{self, Control, ReloadResult, WorkerState},
    };
    #[cfg(target_os = "linux")]
    use std::{collections::BTreeSet, os::unix::process::CommandExt};
    use std::{
        fs,
        net::{SocketAddr, UdpSocket},
        path::{Path, PathBuf},
        process::{Child, Command},
        sync::Arc,
        thread,
        time::{Duration, Instant},
    };

    fn socket() -> UdpSocket {
        let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        socket
    }

    fn receive(socket: &UdpSocket) -> (Vec<u8>, SocketAddr) {
        let mut bytes = vec![0; 65_536];
        let (len, addr) = socket.recv_from(&mut bytes).unwrap();
        bytes.truncate(len);
        (bytes, addr)
    }

    fn wait(what: &str, mut done: impl FnMut() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(20);
        while !done() {
            assert!(Instant::now() < deadline, "timed out waiting for {what}");
            thread::sleep(Duration::from_millis(10));
        }
    }

    #[cfg(target_os = "linux")]
    fn inodes(addr: SocketAddr) -> BTreeSet<u64> {
        let ip = u32::from_ne_bytes([127, 0, 0, 1]);
        let local = format!("{ip:08X}:{:04X}", addr.port());
        fs::read_to_string("/proc/net/udp")
            .unwrap()
            .lines()
            .skip(1)
            .filter_map(|row| {
                let fields: Vec<_> = row.split_whitespace().collect();
                (fields[1] == local).then(|| fields[9].parse().unwrap())
            })
            .collect()
    }

    #[cfg(target_os = "linux")]
    fn owns(pid: u32, inode: u64) -> bool {
        let link = PathBuf::from(format!("socket:[{inode}]"));
        fs::read_dir(format!("/proc/{pid}/fd"))
            .unwrap()
            .flatten()
            .any(|fd| fs::read_link(fd.path()).is_ok_and(|path| path == link))
    }

    #[derive(Clone, Copy)]
    struct Timeouts {
        idle_ms: u64,
        handoff_ms: u64,
        candidate_floor: usize,
    }

    const NORMAL: Timeouts = Timeouts {
        candidate_floor: 1,
        idle_ms: 120_000,
        handoff_ms: 5_000,
    };

    // Spread concurrent runs across pools and retain the pool across reloads.
    fn first_port(listen: SocketAddr) -> u16 {
        10_000 + listen.port() % 80 * 256
    }

    fn config(
        dir: &Path,
        workers: usize,
        listen: SocketAddr,
        backend: SocketAddr,
        request: bool,
        decision: u8,
        timeouts: Timeouts,
    ) {
        let first_port = first_port(listen);
        let Timeouts {
            candidate_floor,
            idle_ms,
            handoff_ms,
        } = timeouts;
        let schema = u64::from(request);
        fs::write(
            dir.join("maia.toml"),
            format!(
                r#"
            [process]
            workers = {workers}
            startup_timeout_ms = 15000
            drain_timeout_ms = 0
            [memory]
            region_bytes = 33554432
            [logging]
            directory = "."
            [logging.outputs]
            info = ["null"]
            warn = ["console", "file:warnings.log"]
            [modules.probe]
            listen = "{listen}"
            backend = "{backend}"
            decision = {decision}
            request = {request}
            schema = {schema}
            first_port = {first_port}
            candidate_floor = {candidate_floor}
            idle_timeout_ms = {idle_ms}
            handoff_timeout_ms = {handoff_ms}
        "#
            ),
        )
        .unwrap();
    }

    mod cleanup;

    struct Master {
        child: Child,
        dir: cleanup::Directory,
        listen: SocketAddr,
        request: bool,
        timeouts: Timeouts,
        upgraded: bool,
        generation: u64,
        active: Vec<u32>,
    }

    impl Master {
        fn start(request: bool, backend: &UdpSocket, timeouts: Timeouts) -> Self {
            Self::with_restart(request, backend, timeouts, true)
        }

        fn with_restart(
            request: bool,
            backend: &UdpSocket,
            timeouts: Timeouts,
            restart: bool,
        ) -> Self {
            Self::with_tcp(request, backend, timeouts, restart, None)
        }

        fn with_tcp(
            request: bool,
            backend: &UdpSocket,
            timeouts: Timeouts,
            restart: bool,
            tcp: Option<SocketAddr>,
        ) -> Self {
            let workers = if tcp.is_some() { 1 } else { 4 };
            let dir = cleanup::Directory::new(request);
            let reservation = socket();
            let listen = reservation.local_addr().unwrap();
            config(
                &dir,
                workers,
                listen,
                backend.local_addr().unwrap(),
                request,
                1,
                timeouts,
            );
            if let Some(addr) = tcp {
                // The initial worker owns all queues and the TCP connection.
                // The candidate may omit TCP and will be rolled back.
                use std::io::Write;
                writeln!(
                    fs::OpenOptions::new()
                        .append(true)
                        .open(dir.join("maia.toml"))
                        .unwrap(),
                    "tcp = \"{addr}\""
                )
                .unwrap();
            }
            if !restart {
                let path = dir.join("maia.toml");
                let mut text = fs::read_to_string(&path).unwrap();
                text.push_str("\n[process.restart]\nmax_retries = 0\n");
                fs::write(&path, text).unwrap();
            }
            let mut cmd = Command::new(std::env::current_exe().unwrap());
            #[cfg(target_os = "linux")]
            cmd.process_group(0);
            drop(reservation);
            let child = cmd
                .arg("--master")
                .current_dir(dir.as_os_str())
                .spawn()
                .unwrap();
            let mut master = Self {
                dir,
                child,
                listen,
                request,
                timeouts,
                generation: 1,
                upgraded: false,
                active: Vec::new(),
            };
            master.wait_active(workers, false);
            master
        }

        fn pid(&self) -> PathBuf {
            self.dir.join("aeg-maia.pid")
        }

        fn wait_active(&mut self, count: usize, hold_first: bool) {
            wait("active generation and retirement", || {
                assert!(self.child.try_wait().unwrap().is_none(), "master exited");
                let Ok(status) = process::status(&self.pid()) else {
                    return false;
                };
                assert_eq!(status.master_pid, self.child.id());
                if let Some(last) = status.last_reload.as_ref() {
                    assert_eq!(last.result, ReloadResult::Success, "{last:?}");
                }
                if status.active_generation != Some(self.generation)
                    || status.reload_in_progress.is_some()
                    || status.managed_udp.as_ref().unwrap().phase != process::UdpPhase::Serving
                {
                    return false;
                }
                let udp = status.managed_udp.as_ref().unwrap();
                assert_eq!(udp.expected_partitions, 8);
                assert_eq!(udp.serving_partitions, 8);
                self.active = status
                    .workers
                    .iter()
                    .filter(|w| {
                        w.state == WorkerState::Active && w.identity.generation == self.generation
                    })
                    .map(|w| w.identity.pid as u32)
                    .collect();
                if self.active.len() != count || status.configured_workers != count {
                    return false;
                }
                if hold_first {
                    status
                        .workers
                        .iter()
                        .filter(|w| w.identity.generation == 1 && w.state == WorkerState::Draining)
                        .count()
                        == 4
                } else {
                    status.workers.len() == count && status.draining_generations.is_empty()
                }
            });
        }

        fn configure_next(&self, count: usize, backend: &UdpSocket) {
            config(
                &self.dir,
                count,
                self.listen,
                backend.local_addr().unwrap(),
                self.request,
                2,
                self.timeouts,
            );
        }

        fn signal_reload(&self, expected: ReloadResult) -> Option<u64> {
            let before = process::status(&self.pid())
                .unwrap()
                .last_reload
                .map_or(0, |r| r.sequence);
            assert_eq!(
                process::control(&self.pid(), Control::Reload).unwrap(),
                self.child.id() as i32
            );
            let mut generation = None;
            wait("reload completion", || {
                let status = process::status(&self.pid()).unwrap();
                let Some(last) = status.last_reload else {
                    return false;
                };
                if last.sequence <= before {
                    return false;
                }
                assert_eq!(last.result, expected, "{last:?}");
                generation = last.generation;
                true
            });
            generation
        }

        fn reload(&mut self, count: usize, backend: &UdpSocket) {
            self.configure_next(count, backend);
            let generation = self.signal_reload(ReloadResult::Success).unwrap();
            assert!(generation > self.generation);
            self.generation = generation;
            self.wait_active(count, !self.dir.join("release").exists());
        }

        fn reject_new_schema(&self) {
            let path = self.dir.join("maia.toml");
            let previous = fs::read_to_string(&path).unwrap();
            let changed = previous.replace("schema = 1", "schema = 2");
            assert_ne!(previous, changed);
            fs::write(&path, changed).unwrap();
            assert!(self.signal_reload(ReloadResult::Rejected).is_none());
            self.wait_original_active();
            fs::write(path, previous).unwrap();
        }

        fn wait_original_active(&self) {
            wait("old workers retained and candidate reaped", || {
                let status = process::status(&self.pid()).unwrap();
                assert_eq!(status.active_generation, Some(self.generation));
                status.pending_generation.is_none()
                    && status.workers.len() == self.active.len()
                    && status.workers.iter().all(|w| {
                        w.state == WorkerState::Active
                            && self.active.contains(&(w.identity.pid as u32))
                    })
            });
        }

        #[cfg(target_os = "linux")]
        fn replace_owner(&mut self, inode: u64) {
            let previous = process::status(&self.pid()).unwrap();
            let victim = previous
                .workers
                .iter()
                .find(|w| owns(w.identity.pid as u32, inode))
                .unwrap();
            assert!(owns(self.child.id(), inode));
            let old = &victim.identity;
            assert!(old.pid > 0 && self.active.contains(&(old.pid as u32)));
            // SAFETY: only the dedicated test worker holding this registered
            // socket is targeted. Its supervisor remains the sole reaper.
            assert_eq!(unsafe { libc::kill(old.pid, libc::SIGKILL) }, 0);
            wait("same-slot replacement owning the retained socket", || {
                let status = process::status(&self.pid()).unwrap();
                assert_eq!(status.active_generation, Some(self.generation));
                status.workers.iter().any(|w| {
                    w.state == WorkerState::Active
                        && w.identity.slot == old.slot
                        && w.identity.incarnation > old.incarnation
                        && w.identity.pid != old.pid
                        && owns(w.identity.pid as u32, inode)
                })
            });
            self.wait_active(previous.workers.len(), false);
        }

        fn trace(&self, from_client: bool) -> Identity {
            self.trace_event(from_client).flow
        }

        fn trace_event(&self, from_client: bool) -> Trace {
            let path = self.dir.join("trace");
            let event: Trace = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
            fs::remove_file(path).unwrap();
            assert_eq!(event.from_client, from_client);
            assert_eq!(event.generation, self.generation);
            assert!(self.active.contains(&event.pid), "{event:?}");
            assert_eq!(
                event.decision,
                if self.generation == 1 && !self.upgraded {
                    1
                } else {
                    2
                }
            );
            assert_eq!(event.flow.local, self.listen);
            event
        }

        fn stop(&mut self) {
            process::control(&self.pid(), Control::Stop).unwrap();
            wait("clean master shutdown", || {
                self.child.try_wait().unwrap().is_some_and(|status| {
                    assert!(status.success(), "{status}");
                    true
                })
            });
            assert!(!process::is_master_running(&self.pid()));
            UdpSocket::bind(self.listen).unwrap();
        }
    }

    impl Drop for Master {
        fn drop(&mut self) {
            cleanup::reap(&mut self.child);
            if thread::panicking() {
                if let Ok(log) = fs::read_to_string(self.dir.join("warnings.log")) {
                    eprintln!("{}:\n{log}", self.dir.display());
                }
            }
        }
    }

    struct Client {
        socket: UdpSocket,
        identity: Option<Identity>,
        owner: u32,
    }

    struct Flight {
        source: SocketAddr,
        wire: Vec<u8>,
        expected: Vec<u8>,
    }

    impl Client {
        fn new() -> Self {
            Self {
                socket: socket(),
                identity: None,
                owner: 0,
            }
        }

        fn send(&mut self, master: &Master, server: &UdpSocket, payload: &[u8]) -> Flight {
            self.socket.send_to(payload, master.listen).unwrap();
            let (wire, source) = receive(server);
            let event = master.trace_event(true);
            self.owner = event.pid;
            let flow = event.flow;
            assert_eq!(flow.client, self.socket.local_addr().unwrap());
            assert_eq!(flow.source, source);
            assert_eq!(flow.backend, server.local_addr().unwrap());
            assert_eq!(self.identity.get_or_insert(flow), &flow);
            let mut expected = payload.to_vec();
            if master.request {
                assert_eq!(wire, &payload[..1]);
                expected.push(if master.generation == 1 && !master.upgraded {
                    1
                } else {
                    2
                });
            } else {
                assert_eq!(wire, payload);
            }
            Flight {
                source,
                wire,
                expected,
            }
        }

        fn reply(&self, master: &Master, server: &UdpSocket, flight: &Flight) {
            server.send_to(&flight.wire, flight.source).unwrap();
            self.check_reply(master, flight);
        }
        fn check_reply(&self, master: &Master, flight: &Flight) -> u32 {
            let (reply, source) = receive(&self.socket);
            assert_eq!(source, master.listen);
            assert_eq!(reply, flight.expected);
            let event = master.trace_event(false);
            assert_eq!(Some(event.flow), self.identity);
            event.pid
        }

        fn exchange(&mut self, master: &Master, server: &UdpSocket, payload: &[u8]) {
            let flight = self.send(master, server, payload);
            self.reply(master, server, &flight);
        }
    }

    // Neither the client nor the upstream drives the next handoff. In the
    // overlap case both older module generations remain in drain.
    fn two_hops(request: bool, overlap: bool) {
        let (a, b) = (socket(), socket());
        let mut master = Master::start(request, &a, NORMAL);
        let mut stream = Client::new();
        let first = stream.send(&master, &a, &[1, 155]);
        #[cfg(target_os = "linux")]
        let original = inodes(first.source);
        if !overlap {
            fs::write(master.dir.join("release"), []).unwrap();
        }
        master.reload(8, &b);
        master.reload(2, &b);
        assert_eq!(master.generation, 3);
        if overlap {
            assert_eq!(
                process::status(&master.pid())
                    .unwrap()
                    .draining_generations
                    .len(),
                2
            );
        }
        stream.reply(&master, &a, &first);
        stream.exchange(&master, &a, &[2, 78]);
        #[cfg(target_os = "linux")]
        {
            assert_eq!(original.len(), 1);
            assert_eq!(inodes(first.source), original);
        }
        fs::write(master.dir.join("release"), []).unwrap();
        master.stop();
    }

    #[cfg(target_os = "linux")]
    fn cancelled_binary_upgrade() {
        use socket2::{Domain, SockAddr, Socket, Type};
        use std::{io::Read, os::unix::fs::MetadataExt};

        let (a, b) = (socket(), socket());
        let mut master = Master::start(true, &a, NORMAL);
        let mut stream = Client::new();
        let pending = stream.send(&master, &a, &[1, 144]);
        let owner = stream.owner;
        let pid = master.child.id();
        wait("registered before simulated upgrade", || {
            process::status(&master.pid())
                .unwrap()
                .managed_udp
                .unwrap()
                .registered_sessions
                == 1
        });
        // Receive all descriptors, then abandon the transaction after the
        // freeze and lock. Discard SCM_RIGHTS records in the kernel.
        let file = fs::metadata(master.pid()).unwrap();
        let socket = Socket::new(Domain::UNIX, Type::SEQPACKET, None).unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let name = format!("\0maia-upgrade-v1/{pid}/{}/{}", file.dev(), file.ino());
        socket.connect(&SockAddr::unix(name).unwrap()).unwrap();
        let recv = || {
            let mut header = [0; 4];
            assert_eq!((&socket).read(&mut header).unwrap(), 4);
            assert_eq!(&header[..3], b"MU\x01");
            header[3]
        };
        assert_eq!(recv(), 0);
        socket.send(b"MU\x01\x01").unwrap();
        assert_eq!(recv(), 14);
        for _ in 0..8 {
            assert_eq!(recv(), 16);
        }
        assert_eq!(recv(), 17); // connected session
        assert_eq!(recv(), 3);
        socket.send(b"MU\x01\x124").unwrap(); // ManagedActivated(4)
        for _ in 0..5 {
            assert_eq!(recv(), 17); // four standby leases and Seal
        }
        assert_eq!(recv(), 5);
        drop(socket);
        master.wait_active(4, false);
        assert_eq!(process::status(&master.pid()).unwrap().master_pid, pid);
        stream.reply(&master, &a, &pending);
        stream.exchange(&master, &a, &[2, 26]);
        assert_eq!(stream.owner, owner);
        fs::write(master.dir.join("release"), []).unwrap();
        master.reload(2, &b);
        stream.exchange(&master, &a, &[3, 82]);
        master.stop();
    }

    fn binary_upgrade(request: bool) {
        let (a, b) = (socket(), socket());
        let mut master = Master::start(request, &a, NORMAL);
        fs::write(master.dir.join("release"), []).unwrap();
        let mut stream = Client::new();
        let first = stream.send(&master, &a, &[1, 155]);
        #[cfg(target_os = "linux")]
        let original = inodes(first.source);
        // An equal-size zone is insufficient: the whole plan must match.
        config(
            &master.dir,
            4,
            master.listen,
            b.local_addr().unwrap(),
            request,
            2,
            Timeouts {
                idle_ms: NORMAL.idle_ms - 1,
                ..NORMAL
            },
        );
        let rejected = Command::new(std::env::current_exe().unwrap())
            .arg("--upgrade")
            .current_dir(&*master.dir)
            .output()
            .unwrap();
        assert!(!rejected.status.success());
        let reason = String::from_utf8_lossy(&rejected.stderr);
        assert!(reason.contains("unexpected UDP listener"), "{reason}");
        master.wait_active(4, false);
        let mut late = Client::new();
        let mut pending = None;
        for workers in [2, 8] {
            if workers == 2 {
                fs::write(master.dir.join("hold-upgrade"), []).unwrap();
            }
            master.configure_next(workers, &b);
            let mut cmd = Command::new(std::env::current_exe().unwrap());
            #[cfg(target_os = "linux")]
            cmd.process_group(0);
            let mut successor = cmd
                .arg("--upgrade")
                .current_dir(&*master.dir)
                .spawn()
                .unwrap();
            if workers == 2 {
                wait("snapshot installed before activation", || {
                    assert!(
                        successor.try_wait().unwrap().is_none(),
                        "successor startup failed"
                    );
                    master.dir.join("snapshot-loaded").exists()
                });
                // New registrations must arrive as deltas after the pre-fork snapshot.
                pending = Some(late.send(&master, &a, &[1, 201]));
                fs::remove_file(master.dir.join("hold-upgrade")).unwrap();
            }
            let mut old = std::mem::replace(&mut master.child, successor);
            wait("managed UDP binary upgrade", || {
                if let Some(exit) = master.child.try_wait().unwrap() {
                    cleanup::reap(&mut old);
                    panic!("managed UDP successor exited: {exit}");
                }
                old.try_wait().unwrap().is_some_and(|exit| {
                    assert!(exit.success());
                    true
                })
            });
            master.upgraded = true;
            master.wait_active(workers, false);
            assert_eq!(
                process::status(&master.pid())
                    .unwrap()
                    .managed_udp
                    .unwrap()
                    .registered_sessions,
                2
            );
        }
        late.reply(&master, &a, pending.as_ref().unwrap());
        late.exchange(&master, &a, &[2, 202]);
        // The response belongs to an operation submitted before both upgrades.
        stream.reply(&master, &a, &first);
        stream.exchange(&master, &a, &[2, 78]);
        #[cfg(target_os = "linux")]
        {
            assert_eq!(original.len(), 1);
            assert_eq!(inodes(first.source), original);
            master.replace_owner(*original.first().unwrap());
            stream.exchange(&master, &a, &[3, 99]);
        }
        let mut fresh = Client::new();
        fresh.exchange(&master, &b, &[1, 22]);
        master.reload(4, &b);
        stream.exchange(&master, &a, &[4, 91]);
        fresh.exchange(&master, &b, &[2, 11]);
        master.stop();
    }

    fn exercise(request: bool) {
        let (a, b) = (socket(), socket());
        let mut master = Master::start(request, &a, NORMAL);
        let mut stream = Client::new();
        stream.exchange(&master, &a, &[1, 92]);
        let original = stream.identity.unwrap();
        #[cfg(target_os = "linux")]
        let (queues, inode) = {
            let queues = inodes(master.listen);
            assert_eq!(queues.len(), 8);
            let sockets = inodes(original.source);
            assert_eq!(sockets.len(), 1);
            let inode = *sockets.first().unwrap();
            wait("master custody of connected socket", || {
                owns(master.child.id(), inode)
            });
            (queues, inode)
        };

        // Two delayed first responses use independent sessions. A second
        // request on the first session is completed before its older reply.
        let (mut delayed, mut after_exit) = (Client::new(), Client::new());
        let first = delayed.send(&master, &a, &[1, 169]);
        #[cfg(target_os = "linux")]
        let delayed_inode = *inodes(first.source).first().unwrap();
        let held = after_exit.send(&master, &a, &[1, 17]);
        if request {
            // ID 20 is admitted while ID 1 is still outstanding. The first
            // fragment produces no wire packet, so wait for the callback.
            delayed
                .socket
                .send_to(&[20, 211, b'+', 97], master.listen)
                .unwrap();
            wait("Gen 1 first fragment", || {
                fs::read(master.dir.join("trace"))
                    .is_ok_and(|bytes| serde_json::from_slice::<Trace>(&bytes).is_ok())
            });
            assert_eq!(Some(master.trace(true)), delayed.identity);
        }
        master.reload(8, &b);
        if request {
            // The old owner has finished dispatching and the new owner is
            // serving. Neither backend may have received a partial request.
            for server in [&a, &b] {
                server.set_nonblocking(true).unwrap();
                assert_eq!(
                    server.peek_from(&mut [0]).unwrap_err().kind(),
                    std::io::ErrorKind::WouldBlock
                );
                server.set_nonblocking(false).unwrap();
            }
            delayed
                .socket
                .send_to(&[20, b'.', 98], master.listen)
                .unwrap();
            let (assembled, source) = receive(&a);
            assert_eq!(assembled, [20, 97, 98]);
            assert_eq!(source, first.source);
            assert_eq!(Some(master.trace(true)), delayed.identity);
            // The server returns only the ID. Gen 2 must recover the tag
            // and V1 decision. Request 2 below uses V2 on this same flow.
            delayed.reply(
                &master,
                &a,
                &Flight {
                    source,
                    wire: vec![20],
                    expected: vec![20, 211, 1],
                },
            );
        }
        stream.exchange(&master, &a, &[2, 83]);
        delayed.exchange(&master, &a, &[2, 55]);
        delayed.reply(&master, &a, &first);
        #[cfg(target_os = "linux")]
        assert_eq!(inodes(first.source), BTreeSet::from([delayed_inode]));
        let mut fresh = Client::new();
        fresh.exchange(&master, &b, &[1, 64]);
        assert_ne!(fresh.identity.unwrap().source, original.source);

        master.wait_active(8, true);
        fs::write(master.dir.join("release"), []).unwrap();
        master.wait_active(8, false);
        stream.exchange(&master, &a, &[3, 121]);
        after_exit.reply(&master, &a, &held);
        if !request {
            for size in [0, 16_383, 16_384, 16_385, 32_768, 65_507] {
                stream.exchange(&master, &a, &vec![31; size]);
            }
            // Two identical sends, no reply to the first, two to the second.
            stream.send(&master, &a, b"same");
            let packet = stream.send(&master, &a, b"same");
            stream.reply(&master, &a, &packet);
            stream.reply(&master, &a, &packet);
        }

        // Twelve reloads, with full worker retirement between every resize.
        for (i, count) in [2, 4, 8, 2, 4, 8, 2, 4, 8, 2, 4].into_iter().enumerate() {
            master.reload(count, &b);
            stream.exchange(&master, &a, &[4 + i as u8, 135]);
            fresh.exchange(&master, &b, &[2 + i as u8, 77]);
            #[cfg(target_os = "linux")]
            {
                assert_eq!(inodes(master.listen), queues);
                assert_eq!(inodes(original.source), BTreeSet::from([inode]));
                assert!(owns(master.child.id(), inode));
                assert_eq!(
                    master
                        .active
                        .iter()
                        .filter(|&&pid| owns(pid, inode))
                        .count(),
                    1
                );
            }
        }
        #[cfg(target_os = "linux")]
        {
            // The same socket has survived a dozen successful custody
            // barriers. Kill the owner after a new request is on the wire.
            let pending = stream.send(&master, &a, &[15, 234]);
            master.replace_owner(inode);
            stream.reply(&master, &a, &pending);
            stream.exchange(&master, &a, &[16, 49]);
            assert_eq!(inodes(original.source), BTreeSet::from([inode]));
        }
        if request {
            let pending = stream.send(&master, &a, &[17, 233]);
            master.reject_new_schema();
            stream.reply(&master, &a, &pending);
            stream.exchange(&master, &a, &[18, 56]);
        }
        master.stop();
        UdpSocket::bind(original.source).unwrap();
    }

    #[cfg(target_os = "linux")]
    fn idle_expiry() {
        let server = socket();
        let mut master = Master::start(
            false,
            &server,
            Timeouts {
                idle_ms: 500,
                ..NORMAL
            },
        );
        fs::write(master.dir.join("release"), []).unwrap();
        // Occupy the first candidate so the allocator's next scan begins at
        // the old endpoint. Round-robin alone must not pass this check.
        let base = first_port(master.listen);
        let _reserved = UdpSocket::bind(("127.0.0.1", base)).ok();
        let mut client = Client::new();
        client.exchange(&master, &server, b"original");
        let prior = client.identity.take().unwrap();
        assert_ne!(prior.source.port(), base);
        let inode = *inodes(prior.source).first().unwrap();
        wait("master ownership before expiry", || {
            owns(master.child.id(), inode)
        });
        wait("idle socket release", || inodes(prior.source).is_empty());
        // The OS can bind this address again. The 120 s hold in the session
        // allocator must still prevent reuse by the same ingress tuple.
        drop(UdpSocket::bind(prior.source).unwrap());
        client.exchange(&master, &server, b"same client after expiry");
        let next = client.identity.unwrap();
        assert_eq!(next.client, prior.client);
        assert_ne!(next.id, prior.id);
        assert_ne!(next.source.port(), prior.source.port());
        client.exchange(&master, &server, b"still live");
        Client::new().exchange(&master, &server, b"another client");
        master.stop();
    }

    #[cfg(target_os = "linux")]
    struct Suspended(i32);
    #[cfg(target_os = "linux")]
    impl Drop for Suspended {
        fn drop(&mut self) {
            // SAFETY: undo this test's stop even when an assertion unwinds.
            unsafe { libc::kill(self.0, libc::SIGCONT) };
        }
    }
    #[cfg(target_os = "linux")]
    fn suspend(pid: i32) -> Suspended {
        assert!(pid > 0);
        // SAFETY: only a worker returned by this test master's status endpoint.
        assert_eq!(unsafe { libc::kill(pid, libc::SIGSTOP) }, 0);
        let guard = Suspended(pid);
        wait("kernel confirmation of stopped UDP worker", || {
            fs::read_to_string(format!("/proc/{pid}/status"))
                .unwrap()
                .lines()
                .any(|l| {
                    l.strip_prefix("State:")
                        .is_some_and(|s| s.trim_start().starts_with('T'))
                })
        });
        guard
    }

    #[cfg(target_os = "linux")]
    fn frozen_response(request: bool) {
        use process::UdpPhase;
        let (a, b) = (socket(), socket());
        // Hold the candidate between the two data-plane barriers. This
        // Linux-only fixture needs no new flows at the cut, so skip the
        // separate preflight round which otherwise also requires the
        // suspended old PID. Other cases exercise the real floor and Guard.
        let mut master = Master::start(
            request,
            &a,
            Timeouts {
                candidate_floor: 0,
                ..NORMAL
            },
        );
        let mut silent = Client::new();
        let flight = silent.send(&master, &a, &[1, 157]);
        let inode = *inodes(flight.source).first().unwrap();
        wait("first request registered", || {
            owns(master.child.id(), inode)
        });
        // Delay old Pause until the new generation has finished preloading.
        let old = suspend(master.active[0] as i32);
        master.configure_next(8, &b);
        process::control(&master.pid(), Control::Reload).unwrap();
        let phase = || {
            process::status(&master.pid())
                .unwrap()
                .managed_udp
                .unwrap()
                .phase
        };
        wait("all candidates preloaded", || phase() == UdpPhase::Pausing);
        let snapshot = process::status(&master.pid()).unwrap();
        let candidate = snapshot
            .workers
            .iter()
            .find(|w| {
                Some(w.identity.generation) == snapshot.pending_generation
                    && owns(w.identity.pid as u32, inode)
            })
            .unwrap();
        // This worker cannot acknowledge Seal until explicitly resumed.
        let next = suspend(candidate.identity.pid);
        drop(old);
        wait("every old owner Frozen", || phase() == UdpPhase::Sealing);
        a.send_to(&flight.wire, flight.source).unwrap();
        wait("response queued on Socket A", || {
            fs::read_to_string("/proc/net/udp")
                .unwrap()
                .lines()
                .skip(1)
                .any(|row| {
                    let fields: Vec<_> = row.split_whitespace().collect();
                    fields[9] == inode.to_string()
                        && fields[4]
                            .split_once(':')
                            .is_some_and(|(_, rx)| u64::from_str_radix(rx, 16).unwrap() > 0)
                })
        });
        assert_eq!(phase(), UdpPhase::Sealing);
        assert!(!master.dir.join("trace").exists());
        // A frozen worker may still be holding references. A second reload
        // must return busy rather than recycle its bank or queue indefinitely.
        let frozen = suspend(master.active[0] as i32);
        drop(next);
        master.generation = snapshot.pending_generation.unwrap();
        wait("new readers serving before old references detach", || {
            let status = process::status(&master.pid()).unwrap();
            status.reload_in_progress.is_none()
                && status.managed_udp.unwrap().phase == UdpPhase::Detaching
        });
        master.active = process::status(&master.pid())
            .unwrap()
            .workers
            .iter()
            .filter(|w| {
                w.identity.generation == master.generation && w.state == WorkerState::Active
            })
            .map(|w| w.identity.pid as u32)
            .collect();
        assert_eq!(master.active.len(), 8);
        silent.check_reply(&master, &flight);
        master.configure_next(2, &b);
        assert!(master.signal_reload(ReloadResult::Rejected).is_none());
        drop(frozen);
        wait("frozen predecessor released", || {
            process::status(&master.pid())
                .unwrap()
                .managed_udp
                .unwrap()
                .phase
                == UdpPhase::Serving
        });
        master.reload(2, &b);
        silent.exchange(&master, &a, &[2, 109]);
        assert_eq!(inodes(flight.source), BTreeSet::from([inode]));
        fs::write(master.dir.join("release"), []).unwrap();
        master.stop();
    }

    #[cfg(target_os = "linux")]
    fn revoke_udp_only(recover: bool) {
        use std::{
            io::{Read, Write},
            net::{TcpListener, TcpStream},
        };
        let (a, b) = (socket(), socket());
        let tcp_addr = recover.then(|| {
            TcpListener::bind("127.0.0.1:0")
                .unwrap()
                .local_addr()
                .unwrap()
        });
        let mut master = Master::with_tcp(
            true,
            &a,
            Timeouts {
                handoff_ms: 300,
                ..NORMAL
            },
            recover,
            tcp_addr,
        );
        let mut tcp = tcp_addr.map(|addr| {
            let conn = TcpStream::connect(addr).unwrap();
            conn.set_read_timeout(Some(Duration::from_secs(4))).unwrap();
            conn
        });
        let mut check_tcp = |pid: u32| {
            if let Some(conn) = tcp.as_mut() {
                conn.write_all(&[7]).unwrap();
                let mut buf = [0; 4];
                conn.read_exact(&mut buf).unwrap();
                assert_eq!(u32::from_le_bytes(buf), pid);
            }
        };
        let mut stream = Client::new();
        let first = stream.send(&master, &a, &[1, 53]);
        let inode = *inodes(first.source).first().unwrap();
        wait("accepted before revocation", || {
            owns(master.child.id(), inode)
        });
        let pid = *master.active.iter().find(|&&pid| owns(pid, inode)).unwrap();
        check_tcp(pid);
        let guard = suspend(pid as i32);
        master.configure_next(8, &b);
        master.signal_reload(ReloadResult::RolledBack).unwrap();
        wait("original and repeated role checks timed out", || {
            let s = process::status(&master.pid()).unwrap();
            assert!(
                s.workers.iter().any(|w| w.identity.pid as u32 == pid),
                "lost the whole worker instead of revoking UDP"
            );
            s.managed_udp.unwrap().phase == process::UdpPhase::Isolating
        });
        if recover {
            wait("late independent stop keeps PID alive", || {
                let s = process::status(&master.pid()).unwrap();
                assert!(s.workers.iter().any(|w| w.identity.pid as u32 == pid));
                let udp = s.managed_udp.unwrap();
                assert_eq!(udp.phase, process::UdpPhase::Isolating);
                udp.stop_timeouts == 1
            });
        }
        // Queue the old reply while this owner still cannot run. A
        // successful reinstallation must consume it without client traffic.
        a.send_to(&first.wire, first.source).unwrap();
        drop(guard);
        if recover {
            let start = Instant::now();
            wait("independent UDP restoration in the original PID", || {
                let status = process::status(&master.pid()).unwrap();
                assert!(status.workers.iter().any(|w| w.identity.pid as u32 == pid));
                let udp = status.managed_udp.unwrap();
                assert!(
                    start.elapsed() < Duration::from_secs(4),
                    "reinstall stalled: {udp:?}"
                );
                udp.phase == process::UdpPhase::Serving
                    && udp.reinstalled_readers == 1
                    && owns(pid, inode)
            });
            check_tcp(pid);
            stream.check_reply(&master, &first);
            stream.exchange(&master, &a, &[2, 74]);
        } else {
            wait("unresponsive UDP owner independently detached", || {
                let s = process::status(&master.pid()).unwrap();
                assert!(s.workers.iter().any(|w| w.identity.pid as u32 == pid));
                s.managed_udp.unwrap().parked_readers == 1 && !owns(pid, inode)
            });
        }
        assert!(owns(master.child.id(), inode));
        fs::write(master.dir.join("release"), []).unwrap();
        master.reload(2, &b);
        if !recover {
            stream.check_reply(&master, &first);
        }
        stream.exchange(&master, &a, &[3, 61]);
        assert_eq!(inodes(first.source), BTreeSet::from([inode]));
        master.stop();
    }

    #[cfg(target_os = "linux")]
    fn parked_expiry() {
        let a = socket();
        let mut master = Master::with_restart(
            false,
            &a,
            Timeouts {
                idle_ms: 600,
                ..NORMAL
            },
            false,
        );
        let mut stream = Client::new();
        let first = stream.send(&master, &a, b"expire while parked");
        let inode = *inodes(first.source).first().unwrap();
        wait("registered before exit", || owns(master.child.id(), inode));
        let pid = *master.active.iter().find(|&&p| owns(p, inode)).unwrap();
        // SAFETY: the isolated test owns this worker and its master.
        assert_eq!(unsafe { libc::kill(pid as i32, libc::SIGKILL) }, 0);
        wait("parked", || {
            process::status(&master.pid())
                .unwrap()
                .managed_udp
                .unwrap()
                .parked_readers
                == 1
        });
        let start = Instant::now();
        wait("parked session no longer retained", || {
            assert!(
                start.elapsed() < Duration::from_secs(4),
                "parked session leaked indefinitely"
            );
            process::status(&master.pid())
                .unwrap()
                .managed_udp
                .unwrap()
                .registered_sessions
                == 0
        });
        assert!(inodes(first.source).is_empty());
        assert_eq!(
            process::status(&master.pid())
                .unwrap()
                .managed_udp
                .unwrap()
                .expired_parked_sessions,
            1
        );
        fs::write(master.dir.join("release"), []).unwrap();
        master.stop();
    }

    #[cfg(target_os = "linux")]
    fn recover_parked() {
        let (a, b) = (socket(), socket());
        let mut master = Master::with_restart(
            true,
            &a,
            Timeouts {
                handoff_ms: 300,
                ..NORMAL
            },
            false,
        );
        let mut stream = Client::new();
        let first = stream.send(&master, &a, &[1, 53]);
        let inode = *inodes(first.source).first().unwrap();
        wait("accepted before parking", || owns(master.child.id(), inode));
        let pid = *master.active.iter().find(|&&pid| owns(pid, inode)).unwrap() as i32;
        // SAFETY: this test owns the isolated process group.
        assert_eq!(unsafe { libc::kill(pid, libc::SIGKILL) }, 0);
        wait("dead owner was reaped without replacement", || {
            let status = process::status(&master.pid()).unwrap();
            status.workers.len() == 3
                && status.restarting_slots.is_empty()
                && status.managed_udp.unwrap().phase == process::UdpPhase::PartialServing
        });
        // A candidate reuses the empty supervisor slot. Cancelling that
        // candidate must not forget the original parked reader.
        let guard = suspend(*master.active.iter().find(|&&p| p != pid as u32).unwrap() as i32);
        master.configure_next(8, &b);
        master.signal_reload(ReloadResult::RolledBack).unwrap();
        drop(guard);
        wait("rollback with the other three readers restored", || {
            let s = process::status(&master.pid()).unwrap();
            s.workers.len() == 3 && s.managed_udp.unwrap().serving_readers == 3
        });
        let udp = process::status(&master.pid()).unwrap().managed_udp.unwrap();
        assert_eq!(udp.parked_readers, 1);
        a.send_to(&first.wire, first.source).unwrap();
        fs::write(master.dir.join("release"), []).unwrap();
        master.reload(2, &b);
        stream.check_reply(&master, &first);
        stream.exchange(&master, &a, &[2, 74]);
        assert_eq!(inodes(first.source), BTreeSet::from([inode]));
        master.stop();
    }

    #[cfg(target_os = "linux")]
    fn rollback() {
        let (a, b) = (socket(), socket());
        let mut master = Master::start(
            true,
            &a,
            Timeouts {
                handoff_ms: 300,
                ..NORMAL
            },
        );
        let mut stream = Client::new();
        stream.exchange(&master, &a, &[1, 119]);
        let original = stream.identity.unwrap();
        let inode = *inodes(original.source).first().unwrap();
        wait("socket accepted by supervisor", || {
            owns(master.child.id(), inode)
        });
        let pending = stream.send(&master, &a, &[2, 201]);
        let pid = *master.active.iter().find(|&&pid| owns(pid, inode)).unwrap() as i32;
        let guard = suspend(pid);
        master.configure_next(8, &b);
        let aborted = master.signal_reload(ReloadResult::RolledBack).unwrap();
        wait("cancelled candidate was reaped", || {
            let status = process::status(&master.pid()).unwrap();
            status.pending_generation.is_none() && status.workers.len() == master.active.len()
        });
        let status = process::status(&master.pid()).unwrap();
        assert_ne!(
            status.managed_udp.unwrap().phase,
            process::UdpPhase::Serving
        );
        assert!(
            status
                .workers
                .iter()
                .all(|w| w.identity.pid != pid || w.state != WorkerState::Active)
        );
        let warnings = fs::read_to_string(master.dir.join("warnings.log")).unwrap();
        assert!(
            warnings.contains("UDP handoff deadline exceeded"),
            "{warnings}"
        );
        assert!(owns(master.child.id(), inode) && owns(pid as u32, inode));
        drop(guard);
        master.wait_original_active();
        stream.reply(&master, &a, &pending);
        stream.exchange(&master, &a, &[3, 21]);

        // Rollback must also leave the next handoff usable. This time carry a
        // V1 private tag through cutover and admit a new request under V2.
        let pending = stream.send(&master, &a, &[4, 59]);
        fs::write(master.dir.join("release"), []).unwrap();
        master.reload(8, &b);
        assert!(master.generation > aborted);
        stream.reply(&master, &a, &pending);
        stream.exchange(&master, &a, &[5, 98]);
        assert_eq!(inodes(original.source), BTreeSet::from([inode]));
        master.stop();
    }

    mod repairs;

    pub(super) fn run() {
        let arg = std::env::args().nth(1);
        if matches!(arg.as_deref(), Some("--master" | "--upgrade")) {
            let mut registry = Registry::new();
            registry.register(Arc::new(Probe::default())).unwrap();
            if arg.as_deref() == Some("--upgrade") {
                process::upgrade(Path::new("maia.toml"), Path::new("aeg-maia.pid"), registry)
                    .unwrap();
            } else {
                process::run(Path::new("maia.toml"), registry).unwrap();
            }
            return;
        }
        // SAFETY: only the standalone test parent adopts orphaned workers.
        #[cfg(target_os = "linux")]
        assert_eq!(
            unsafe { libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) },
            0
        );
        #[cfg(target_os = "linux")]
        cancelled_binary_upgrade();
        binary_upgrade(false);
        binary_upgrade(true);
        repairs::partition(false);
        repairs::partition(true);
        #[cfg(target_os = "linux")]
        repairs::registration_channel();
        exercise(false);
        exercise(true);
        for request in [false, true] {
            two_hops(request, true);
            two_hops(request, false);
        }
        #[cfg(target_os = "linux")]
        {
            frozen_response(false);
            frozen_response(true);
            rollback();
            recover_parked();
            revoke_udp_only(false);
            revoke_udp_only(true);
            parked_expiry();
            idle_expiry();
        }
    }
}
