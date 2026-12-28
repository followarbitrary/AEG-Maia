//! Standalone so each master can fork workers from a single thread.
#[cfg(not(target_os = "linux"))]
fn main() {}

#[cfg(target_os = "linux")]
fn main() {
    linux::run();
}

#[cfg(target_os = "linux")]
mod linux {
    use aeg_maia::{
        config::Config,
        module::{Module, Registry, WorkerContext},
        net::{DatagramSocket, ListenerSpec},
        process::{self, Control},
    };
    use socket2::{Domain, SockAddr, Socket, Type};
    use std::{
        fs,
        io::{self, Read},
        net::{SocketAddr, UdpSocket},
        os::unix::{fs::MetadataExt, process::CommandExt},
        path::{Path, PathBuf},
        process::{Child, Command},
        sync::{Arc, OnceLock},
        thread,
        time::{Duration, Instant},
    };

    struct Probe {
        version: String,
        address: SocketAddr,
        socket: OnceLock<DatagramSocket>,
    }

    impl Module for Probe {
        fn name(&self) -> &str {
            "probe"
        }

        fn udp_listeners(&self, _: &Config) -> Result<Vec<ListenerSpec>, String> {
            Ok(vec![ListenerSpec {
                name: "echo".into(),
                address: self.address,
            }])
        }

        fn start(&self, ctx: &WorkerContext) -> Result<(), String> {
            let socket = ctx.connector.udp_listener(self.name(), "echo").unwrap();
            assert!(!socket.is_receiving());
            self.socket.set(socket).unwrap();
            if self.version == "broken" {
                fs::write("failed-start", "").unwrap();
                return Err("injected startup failure".into());
            }
            Ok(())
        }

        fn tick(&self, ctx: &WorkerContext) -> Result<(), String> {
            // Keep attempting reads during drain to catch missing revocation.
            let socket = self.socket.get().unwrap();
            if self.version == "old" && !socket.is_receiving() && Path::new("watch-pause").exists()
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
            if self.version != "old" {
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
        fn spawn(dir: &Path, version: &str, address: SocketAddr) -> Self {
            Self(
                Command::new(std::env::current_exe().unwrap())
                    .current_dir(dir)
                    .args(["--master", version, &address.to_string()])
                    .process_group(0)
                    .spawn()
                    .unwrap(),
            )
        }

        fn exited_successfully(&mut self) -> bool {
            wait("master exit", || self.0.try_wait().unwrap()).success()
        }
    }

    impl Drop for Master {
        fn drop(&mut self) {
            if matches!(self.0.try_wait(), Ok(None)) {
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

    struct Directory(PathBuf);
    impl Drop for Directory {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    pub fn run() {
        let mut args = std::env::args().skip(1);
        if args.next().as_deref() == Some("--master") {
            let version = args.next().unwrap();
            let initial = version == "old";
            let mut registry = Registry::new();
            registry
                .register(Arc::new(Probe {
                    version,
                    address: args.next().unwrap().parse().unwrap(),
                    socket: OnceLock::new(),
                }))
                .unwrap();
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
        assert_eq!(
            unsafe { libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) },
            0
        );
        let path = std::env::temp_dir().join(format!("maia-udp-upgrade-{}", std::process::id()));
        fs::create_dir(&path).unwrap();
        let dir = Directory(path);
        let pid = dir.0.join("aeg-maia.pid");
        fs::write(
            dir.0.join("maia.toml"),
            "[process]\nworkers=1\ndrain_timeout_ms=0\n",
        )
        .unwrap();
        let client = UdpSocket::bind("127.0.0.1:0").unwrap();
        client
            .set_read_timeout(Some(Duration::from_millis(500)))
            .unwrap();
        let address = UdpSocket::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap();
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
        let mut old = Master::spawn(&dir.0, "old", address);
        wait("initial master", || {
            process::is_master_running(&pid).then_some(())
        });
        let first = wait("initial UDP response", request);
        assert!(first.starts_with("old 1 "));
        client
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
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
        // A mismatched UDP address must fail before even starting the worker.
        let other = SocketAddr::from(([127, 0, 0, 2], address.port()));
        assert!(!Master::spawn(&dir.0, "broken", other).exited_successfully());
        assert!(!dir.0.join("failed-start").exists());
        assert_eq!(request().unwrap(), first);
        assert!(!Master::spawn(&dir.0, "broken", address).exited_successfully());
        assert!(dir.0.join("failed-start").exists());
        assert_eq!(request().unwrap(), first);
        assert_eq!(
            fs::read_to_string(&pid).unwrap().trim(),
            old.0.id().to_string()
        );

        let mut new = Master::spawn(&dir.0, "new", address);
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
        drop(stalled);
        UdpSocket::bind(address).unwrap();
    }
}
