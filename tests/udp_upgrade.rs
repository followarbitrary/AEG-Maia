//! Standalone so Linux can fork from a single thread and Windows workers
//! can re-enter their master's command line.
#[cfg(not(any(target_os = "linux", windows)))]
fn main() {}

#[cfg(any(target_os = "linux", windows))]
fn main() {
    runtime::run();
}

#[cfg(any(target_os = "linux", windows))]
mod runtime {
    use aeg_maia::{
        config::Config,
        module::{Module, Registry, UdpPolicy, WorkerContext},
        net::{DatagramSocket, ListenerSpec},
        process::{self, Control},
    };
    #[cfg(target_os = "linux")]
    use socket2::{Domain, SockAddr, Socket, Type};
    use std::{
        fs, io,
        net::{SocketAddr, UdpSocket},
        path::{Path, PathBuf},
        process::{Child, Command},
        sync::{Arc, OnceLock},
        thread,
        time::{Duration, Instant},
    };
    #[cfg(target_os = "linux")]
    use std::{
        io::Read,
        os::unix::{fs::MetadataExt, process::CommandExt},
    };

    struct Probe {
        version: String,
        address: SocketAddr,
        secondary: Option<SocketAddr>,
        socket: OnceLock<DatagramSocket>,
    }

    // Exercise the actual declaration, supervisor and worker bootstrap paths.
    // Include the receiving process in each reply, without a peer relay.
    struct GroupProbe {
        address: SocketAddr,
        sockets: OnceLock<Vec<DatagramSocket>>,
    }

    impl Module for GroupProbe {
        fn name(&self) -> &str {
            "probe"
        }

        fn udp_listeners(&self, _: &Config) -> Result<Vec<ListenerSpec>, String> {
            Ok(vec![ListenerSpec {
                name: "echo".into(),
                address: self.address,
            }])
        }

        fn udp_policy(&self, _: &Config, _: &str) -> Result<UdpPolicy, String> {
            #[cfg(target_os = "linux")]
            return Ok(UdpPolicy::PlainGroup(8));
            #[cfg(windows)]
            return Ok(UdpPolicy::SharedConcurrent);
        }

        fn start(&self, ctx: &WorkerContext) -> Result<(), String> {
            let local: Vec<_> = ctx.connector.udp_listeners(self.name(), "echo").collect();
            assert!(local.iter().all(|s| !s.is_receiving()));
            #[cfg(target_os = "linux")]
            assert_eq!(local.len(), 8 / ctx.config.process.workers);
            #[cfg(windows)]
            assert_eq!(local.len(), 1);
            self.sockets.set(local).unwrap();
            Ok(())
        }

        fn tick(&self, ctx: &WorkerContext) -> Result<(), String> {
            for socket in self.sockets.get().unwrap() {
                for _ in 0..8 {
                    match socket.recv_from(&mut [0; 1]) {
                        Ok((_, peer)) => {
                            let reply = format!("{} {}", ctx.generation, std::process::id());
                            socket.send_to(reply.as_bytes(), peer).unwrap();
                        }
                        Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                        Err(e) => return Err(e.to_string()),
                    }
                }
            }
            Ok(())
        }
    }

    impl Module for Probe {
        fn name(&self) -> &str {
            if self.version == "renamed" {
                "other_probe"
            } else {
                "probe"
            }
        }

        fn udp_listeners(&self, _config: &Config) -> Result<Vec<ListenerSpec>, String> {
            let mut bindings = vec![ListenerSpec {
                name: "echo".into(),
                address: self.address,
            }];
            if let Some(address) = self.secondary {
                bindings.push(ListenerSpec {
                    name: "secondary".into(),
                    address,
                });
            }
            Ok(bindings)
        }

        fn start(&self, ctx: &WorkerContext) -> Result<(), String> {
            let socket = ctx
                .connector
                .udp_listener(self.name(), "echo")
                .or_else(|| ctx.connector.udp_listener(self.name(), "secondary"))
                .unwrap();
            assert!(!socket.is_receiving());
            self.socket.set(socket).unwrap();
            if ctx.slot == 0 && matches!(self.version.as_str(), "broken" | "renamed") {
                fs::write("failed-start", "").unwrap();
                return Err("injected startup failure".into());
            }
            Ok(())
        }

        fn tick(&self, ctx: &WorkerContext) -> Result<(), String> {
            // Keep attempting reads during drain to catch missing revocation.
            let socket = self.socket.get().unwrap();
            #[cfg(windows)]
            if self.version == "old"
                && ctx.slot == 1
                && socket.is_receiving()
                && Path::new("hold").exists()
            {
                fs::rename("hold", "held").unwrap();
                wait("resume secondary worker", || {
                    Path::new("resume").exists().then_some(())
                });
                // Process queued release/restore commands before the next read.
                return Ok(());
            }
            if self.version == "old"
                && ctx.slot == 0
                && !socket.is_receiving()
                && Path::new("watch-pause").exists()
            {
                fs::rename("watch-pause", "paused").unwrap();
            }
            match socket.recv_from(&mut [0; 1]) {
                Ok((_, peer)) => {
                    let reply =
                        format!("{} {} {}", self.version, ctx.generation, std::process::id());
                    socket.send_to(reply.as_bytes(), peer).unwrap();
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => (),
                Err(e) => return Err(e.to_string()),
            }
            Ok(())
        }

        fn is_drained(&self) -> bool {
            if self.version != "old"
                || self.socket.get().unwrap().local_addr().unwrap() != self.address
            {
                return true;
            }
            if !self.socket.get().unwrap().is_receiving() && !Path::new("revoked").exists() {
                fs::write("revoked", "").unwrap();
            }
            Path::new("finish").exists()
        }
    }

    // Model a successor which receives the lock but exits before Commit. Read
    // only the v1 header of each SEQPACKET. The kernel discards ancillary FDs.
    #[cfg(target_os = "linux")]
    fn before_commit(pid: &Path, old: u32) -> Socket {
        let file = fs::metadata(pid).unwrap();
        let name = format!("\0maia-upgrade-v1/{old}/{}/{}", file.dev(), file.ino());
        let socket = Socket::new(Domain::UNIX, Type::SEQPACKET, None).unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        socket
            .set_write_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        socket.connect(&SockAddr::unix(name).unwrap()).unwrap();
        let recv = || {
            let mut header = [0; 4];
            assert_eq!((&socket).read(&mut header).unwrap(), 4);
            assert_eq!(&header[..3], b"MU\x01");
            header[3]
        };
        assert_eq!(recv(), 0); // Welcome
        assert_eq!(socket.send(b"MU\x01\x01").unwrap(), 4); // Request
        assert_eq!(recv(), 14); // Shared mapping
        assert_eq!(recv(), 10); // Datagram
        assert_eq!(recv(), 11); // Route
        assert_eq!(recv(), 3); // End
        assert_eq!(socket.send(b"MU\x01\x04").unwrap(), 4); // Activated
        // Leave the lock FD queued, as if the candidate stopped running.
        assert_eq!(
            socket
                .peek(&mut [std::mem::MaybeUninit::uninit(); 4])
                .unwrap(),
            4
        );
        socket
    }

    fn wait<T>(what: &str, mut check: impl FnMut() -> Option<T>) -> T {
        let end = Instant::now() + Duration::from_secs(10);
        loop {
            if let Some(value) = check() {
                return value;
            }
            assert!(Instant::now() < end, "timed out waiting for {what}");
            thread::sleep(Duration::from_millis(10));
        }
    }

    struct Master(Child);

    impl Master {
        fn spawn(
            dir: &Path,
            version: &str,
            address: SocketAddr,
            secondary: Option<SocketAddr>,
        ) -> Self {
            let mut command = Command::new(std::env::current_exe().unwrap());
            if matches!(
                version,
                "broken" | "renamed" | "group-upgrade" | "from-group"
            ) {
                command.stderr(fs::File::create(dir.join("rejection.log")).unwrap());
            }
            #[cfg(target_os = "linux")]
            command.process_group(0);
            command
                .current_dir(dir)
                .args(["--master", version, &address.to_string()]);
            if let Some(extra) = secondary {
                command.arg(extra.to_string());
            }
            Self(command.spawn().unwrap())
        }

        fn exited_successfully(&mut self) -> bool {
            wait("master exit", || self.0.try_wait().unwrap()).success()
        }
    }

    impl Drop for Master {
        fn drop(&mut self) {
            if matches!(self.0.try_wait(), Ok(None)) {
                #[cfg(windows)]
                {
                    // Closing the master's job also terminates its workers.
                    let _ = self.0.kill();
                    let _ = self.0.wait();
                }
                #[cfg(target_os = "linux")]
                {
                    let group = -(self.0.id() as i32);
                    // SAFETY: only kill and reap this master's dedicated process group.
                    unsafe { libc::kill(group, libc::SIGKILL) };
                    let _ = self.0.wait();
                    let end = Instant::now() + Duration::from_secs(2);
                    while Instant::now() < end {
                        match unsafe { libc::waitpid(group, std::ptr::null_mut(), libc::WNOHANG) } {
                            -1 => break,
                            0 => thread::sleep(Duration::from_millis(10)),
                            _ => (),
                        }
                    }
                }
            }
        }
    }

    struct Directory(PathBuf);
    impl Drop for Directory {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn check_plain_group(dir: &Path, address: SocketAddr) {
        let pid = dir.join("aeg-maia.pid");
        let configure = |workers| {
            fs::write(
                dir.join("maia.toml"),
                format!("[process]\nworkers={workers}\n"),
            )
            .unwrap();
        };
        configure(2);
        // Keep ephemeral client ports disjoint from the listener until spawn.
        let reservation = UdpSocket::bind(address).unwrap();
        let clients: Vec<_> = (0..192)
            .map(|_| {
                let client = UdpSocket::bind("127.0.0.1:0").unwrap();
                client.set_nonblocking(true).unwrap();
                client
            })
            .collect();
        drop(reservation);
        let mut master = Master::spawn(dir, "group", address, None);
        wait("plain UDP group master", || {
            assert!(master.0.try_wait().unwrap().is_none());
            process::is_master_running(&pid).then_some(())
        });
        for (generation, workers) in [(1, 2), (2, 1), (3, 2), (4, 4), (5, 8)] {
            if generation > 1 {
                configure(workers);
                process::control(&pid, Control::Reload).unwrap();
            }
            let mut readers = std::collections::BTreeSet::new();
            let mut replies = vec![(None, 0usize); clients.len()];
            let prefix = format!("{generation} ");
            wait("all plain UDP readers", || {
                assert!(master.0.try_wait().unwrap().is_none());
                for client in &clients {
                    client.send_to(b"?", address).unwrap();
                }
                for (i, client) in clients.iter().enumerate() {
                    let mut bytes = [0; 64];
                    while let Ok((n, peer)) = client.recv_from(&mut bytes) {
                        assert_eq!(peer, address);
                        if let Some(pid) = std::str::from_utf8(&bytes[..n])
                            .unwrap()
                            .strip_prefix(&prefix)
                        {
                            let reader = pid.parse::<u32>().unwrap();
                            readers.insert(reader);
                            let (owner, count) = &mut replies[i];
                            let first = *owner.get_or_insert(reader);
                            // The Linux queue remains fixed for this flow.
                            // Windows readers may all receive the same flow.
                            if cfg!(target_os = "linux") {
                                assert_eq!(reader, first);
                            }
                            *count += 1;
                        }
                    }
                }
                (readers.len() == workers && replies.iter().all(|(_, n)| *n >= 2)).then_some(())
            });
            let active = process::status(&pid)
                .unwrap()
                .workers
                .into_iter()
                .filter(|w| {
                    w.identity.generation == generation && w.state == process::WorkerState::Active
                })
                .map(|w| w.identity.pid as u32)
                .collect::<std::collections::BTreeSet<_>>();
            assert_eq!(readers, active);
            if generation == 1 {
                // Repeat immediately to verify that the single Windows pipe
                // delivers the refusal and becomes available for reuse.
                for _ in 0..2 {
                    assert!(!Master::spawn(dir, "from-group", address, None).exited_successfully());
                    let log = fs::read_to_string(dir.join("rejection.log")).unwrap();
                    assert!(log.contains("unexpected UDP listener"), "{log}");
                    assert_eq!(
                        fs::read_to_string(&pid).unwrap().trim(),
                        master.0.id().to_string()
                    );
                }
            }
        }
        configure(2);
        let mut successor = Master::spawn(dir, "group-upgrade", address, None);
        wait("grouped UDP upgrade", || {
            assert!(successor.0.try_wait().unwrap().is_none());
            master
                .0
                .try_wait()
                .unwrap()
                .map(|exit| assert!(exit.success()))
        });
        let mut readers = std::collections::BTreeSet::new();
        wait("successor grouped UDP readers", || {
            let status = process::status(&pid).ok()?;
            assert_eq!(status.master_pid, successor.0.id());
            let active = status
                .workers
                .iter()
                .map(|w| w.identity.pid as u32)
                .collect::<std::collections::BTreeSet<_>>();
            for client in &clients {
                client.send_to(b"?", address).unwrap();
                let mut bytes = [0; 64];
                while let Ok((n, _)) = client.recv_from(&mut bytes) {
                    let reader = std::str::from_utf8(&bytes[..n])
                        .unwrap()
                        .split_once(' ')
                        .unwrap()
                        .1
                        .parse::<u32>()
                        .unwrap();
                    if status
                        .workers
                        .iter()
                        .any(|w| w.identity.pid as u32 == reader)
                    {
                        readers.insert(reader);
                    }
                }
            }
            (readers.len() == 2 && readers == active).then_some(())
        });
        process::control(&pid, Control::Stop).unwrap();
        assert!(successor.exited_successfully());
        UdpSocket::bind(address).unwrap();
    }

    pub fn run() {
        let mut args = std::env::args().skip(1);
        if args.next().as_deref() == Some("--master") {
            let version = args.next().unwrap();
            let initial = matches!(version.as_str(), "old" | "group");
            let mut registry = Registry::new();
            if matches!(version.as_str(), "group" | "group-upgrade") {
                registry
                    .register(Arc::new(GroupProbe {
                        address: args.next().unwrap().parse().unwrap(),
                        sockets: OnceLock::new(),
                    }))
                    .unwrap();
            } else {
                registry
                    .register(Arc::new(Probe {
                        version,
                        address: args.next().unwrap().parse().unwrap(),
                        secondary: args.next().map(|arg| arg.parse().unwrap()),
                        socket: OnceLock::new(),
                    }))
                    .unwrap();
            }
            let config = Path::new("maia.toml");
            let result = if initial {
                process::run(config, registry)
            } else {
                process::upgrade(config, Path::new("aeg-maia.pid"), registry)
            };
            if let Err(error) = result {
                eprintln!("{error}");
                std::process::exit(1);
            }
            return;
        }

        // SAFETY: adopt orphaned workers only in the standalone test parent.
        #[cfg(target_os = "linux")]
        assert_eq!(
            unsafe { libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) },
            0
        );
        let path = std::env::temp_dir().join(format!("maia-udp-upgrade-{}", std::process::id()));
        fs::create_dir(&path).unwrap();
        let dir = Directory(path);
        let pid = dir.0.join("aeg-maia.pid");
        let client = UdpSocket::bind("127.0.0.1:0").unwrap();
        client
            .set_read_timeout(Some(Duration::from_millis(500)))
            .unwrap();
        let reservation = UdpSocket::bind("127.0.0.1:0").unwrap();
        let address = reservation.local_addr().unwrap();
        let secondary = cfg!(windows).then(|| {
            UdpSocket::bind("127.0.0.1:0")
                .unwrap()
                .local_addr()
                .unwrap()
        });
        let workers = if secondary.is_some() { 2 } else { 1 };
        let spawn = |version, primary| Master::spawn(&dir.0, version, primary, secondary);
        fs::write(
            dir.0.join("maia.toml"),
            format!("[process]\nworkers={workers}\ndrain_timeout_ms=0\n"),
        )
        .unwrap();
        drop(reservation);
        let receive = || {
            let mut reply = [0; 64];
            let (n, peer) = client.recv_from(&mut reply).ok()?;
            assert_eq!(peer, address);
            Some(String::from_utf8(reply[..n].to_vec()).unwrap())
        };
        let request = || {
            client.send_to(b"?", address).unwrap();
            receive()
        };
        let mut old = spawn("old", address);
        wait("initial master", || {
            process::is_master_running(&pid).then_some(())
        });
        let first = wait("initial UDP response", request);
        assert!(first.starts_with("old 1 "));
        assert!(!Master::spawn(&dir.0, "group-upgrade", address, None).exited_successfully());
        let rejection = fs::read_to_string(dir.0.join("rejection.log")).unwrap();
        assert!(rejection.contains("unexpected UDP listener"), "{rejection}");
        assert_eq!(request().unwrap(), first);
        client
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        if let Some(secondary) = secondary {
            // One owner acknowledges release. The other stays inside a module
            // callback, so the master must time out and restore both readers.
            fs::write(dir.0.join("hold"), "").unwrap();
            wait("secondary worker held", || {
                dir.0.join("held").exists().then_some(())
            });
            fs::write(dir.0.join("watch-pause"), "").unwrap();
            let mut stalled = spawn("stalled", address);
            wait("primary UDP reads suspended", || {
                assert!(stalled.0.try_wait().unwrap().is_none());
                dir.0.join("paused").exists().then_some(())
            });
            assert_eq!(request().expect("queued packet after rollback"), first);
            assert!(!stalled.exited_successfully());
            fs::write(dir.0.join("resume"), "").unwrap();
            client.send_to(b"?", secondary).unwrap();
            let mut reply = [0; 64];
            let (n, peer) = client.recv_from(&mut reply).unwrap();
            assert_eq!(peer, secondary);
            assert!(reply[..n].starts_with(b"old 1 "));
        }
        #[cfg(target_os = "linux")]
        let stalled = {
            fs::write(dir.0.join("watch-pause"), "").unwrap();
            let interrupted = before_commit(&pid, old.0.id());
            wait("old worker to suspend reads", || {
                dir.0.join("paused").exists().then_some(())
            });
            client.send_to(b"?", address).unwrap();
            drop(interrupted);
            assert_eq!(receive().expect("queued packet after rollback"), first);

            // An unresponsive successor must not hold reads indefinitely, or
            // prolong the PID lock after the actual successor stops.
            let stalled = before_commit(&pid, old.0.id());
            assert_eq!(
                request().expect("queued packet after handoff timeout"),
                first
            );
            stalled
        };
        // A mismatched UDP address or module must fail before worker startup.
        let other = SocketAddr::from(([127, 0, 0, 2], address.port()));
        for (version, addr) in [("broken", other), ("renamed", address)] {
            assert!(!spawn(version, addr).exited_successfully());
            let log = fs::read_to_string(dir.0.join("rejection.log")).unwrap();
            assert!(log.contains("unexpected UDP listener"), "{log}");
            assert!(!dir.0.join("failed-start").exists());
            assert_eq!(request().unwrap(), first);
        }
        assert!(!spawn("broken", address).exited_successfully());
        assert!(dir.0.join("failed-start").exists());
        assert_eq!(request().unwrap(), first);
        assert_eq!(
            fs::read_to_string(&pid).unwrap().trim(),
            old.0.id().to_string()
        );

        let mut new = spawn("new", address);
        wait("old worker to release UDP reads", || {
            assert!(new.0.try_wait().unwrap().is_none());
            dir.0.join("revoked").exists().then_some(())
        });
        // A packet queued between revocation and grant must survive the transfer.
        let next = request().expect("first packet after UDP revocation");
        assert!(next.starts_with("new 1 "), "{next}");
        assert!(old.0.try_wait().unwrap().is_none());
        assert_eq!(
            fs::read_to_string(&pid).unwrap().trim(),
            new.0.id().to_string()
        );
        fs::write(dir.0.join("finish"), "").unwrap();
        assert!(old.exited_successfully());

        assert_eq!(
            process::control(&pid, Control::Reload).unwrap(),
            new.0.id() as i32
        );
        wait("UDP after reload", || {
            request().filter(|r| r.starts_with("new 2 "))
        });
        process::control(&pid, Control::Stop).unwrap();
        assert!(new.exited_successfully());
        assert!(!process::is_master_running(&pid));
        #[cfg(target_os = "linux")]
        drop(stalled);
        UdpSocket::bind(address).unwrap();
        if let Some(secondary) = secondary {
            UdpSocket::bind(secondary).unwrap();
        }
        check_plain_group(&dir.0, address);
    }
}
