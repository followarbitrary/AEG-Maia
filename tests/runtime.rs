#![cfg(target_os = "linux")]
//! Real foreground masters, isolated files and process groups; no fork from the test harness.
#[path = "runtime/log_upgrade.rs"]
mod log_upgrade;
#[path = "runtime/upgrade.rs"]
mod upgrade;

use std::collections::BTreeSet;
use std::fs::{self, OpenOptions};
use std::io::{self, BufRead, BufReader, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Barrier, Once};
use std::thread;
use std::time::{Duration, Instant};

#[path = "runtime/affinity.rs"]
mod affinity;
#[path = "runtime/worker_policy.rs"]
mod worker_policy;

const WAIT: Duration = Duration::from_secs(10);
static NEXT_DIRECTORY: AtomicU64 = AtomicU64::new(0);
static SUBREAPER: Once = Once::new();

fn binary() -> PathBuf {
    // The application is assembled independently; core has no business binary.
    std::env::var_os("AEG_MAIA_TEST_BIN")
        .map(PathBuf::from)
        .expect("set AEG_MAIA_TEST_BIN to the absolute path of the default assembled binary")
}

struct TempDirectory(PathBuf);
impl TempDirectory {
    fn new(label: &str) -> Self {
        let root = std::env::temp_dir();
        loop {
            let serial = NEXT_DIRECTORY.fetch_add(1, Ordering::Relaxed);
            let path = root.join(format!("aeg-maia-{label}-{}-{serial}", std::process::id()));
            match fs::create_dir(&path) {
                Ok(()) => return Self(path),
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(error) => panic!("create {}: {error}", path.display()),
            }
        }
    }
}
impl Drop for TempDirectory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// Every child owns an independent process group. On panic we kill the group,
/// wait for the master, and reap adopted descendants (also under container PID 1).
struct ManagedChild {
    child: Child,
    group: i32,
    log: PathBuf,
    stdout: PathBuf,
}
impl ManagedChild {
    fn spawn(directory: &Path, name: &str, args: &[&str]) -> Self {
        Self::spawn_with_limit(directory, name, args, None)
    }
    fn spawn_with_limit(
        directory: &Path,
        name: &str,
        args: &[&str],
        nofile: Option<libc::rlim_t>,
    ) -> Self {
        Self::spawn_configured(directory, name, args, nofile, &[])
    }
    fn spawn_configured(
        directory: &Path,
        name: &str,
        args: &[&str],
        nofile: Option<libc::rlim_t>,
        environment: &[(&str, &Path)],
    ) -> Self {
        SUBREAPER.call_once(|| {
            // SAFETY: prctl changes only this test process's orphan reaping policy.
            assert_eq!(
                unsafe { libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) },
                0
            );
        });
        let log = directory.join(format!("{name}.log"));
        let output = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&log)
            .unwrap();
        let stdout = directory.join(format!("{name}.stdout"));
        let stdout_file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&stdout)
            .unwrap();
        let mut command = Command::new(binary());
        command
            .args(args)
            .current_dir(directory)
            .stdin(Stdio::null())
            .stdout(Stdio::from(stdout_file))
            .stderr(Stdio::from(output))
            .process_group(0);
        for (name, value) in environment {
            command.env(name, value);
        }
        if let Some(nofile) = nofile {
            // SAFETY: the post-fork callback only invokes the async-signal-safe
            // setrlimit syscall wrapper before std immediately execs the binary.
            unsafe {
                command.pre_exec(move || {
                    let limit = libc::rlimit {
                        rlim_cur: nofile,
                        rlim_max: nofile,
                    };
                    if libc::setrlimit(libc::RLIMIT_NOFILE, &limit) != 0 {
                        return Err(io::Error::last_os_error());
                    }
                    Ok(())
                });
            }
        }
        let child = command.spawn().unwrap();
        Self {
            group: child.id() as i32,
            child,
            log,
            stdout,
        }
    }
    fn id(&self) -> i32 {
        self.child.id() as i32
    }
    fn wait(&mut self) -> ExitStatus {
        poll("child exit", || self.child.try_wait().unwrap())
    }
    fn assert_running(&mut self) {
        assert!(
            self.child.try_wait().unwrap().is_none(),
            "master exited early: {}",
            self.logs()
        );
    }
    fn logs(&self) -> String {
        // Keep the legacy combined view for CLI assertions, but preserve the two
        // streams separately so logging tests prove console means stderr only.
        format!(
            "{}{}",
            fs::read_to_string(&self.log).unwrap_or_default(),
            fs::read_to_string(&self.stdout).unwrap_or_default(),
        )
    }
}
impl Drop for ManagedChild {
    fn drop(&mut self) {
        // SAFETY: a negative process id selects only the child's dedicated group.
        unsafe {
            libc::kill(-self.group, libc::SIGKILL);
        }
        let _ = self.child.wait();
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            // SAFETY: status is optional with WNOHANG, and groups are unique per child.
            let reaped = unsafe { libc::waitpid(-self.group, std::ptr::null_mut(), libc::WNOHANG) };
            if reaped < 0 || Instant::now() >= deadline {
                break;
            }
            if reaped == 0 {
                thread::sleep(Duration::from_millis(10));
            }
        }
        if thread::panicking() {
            eprintln!("{}:\n{}", self.log.display(), self.logs());
        }
    }
}

fn poll<T>(description: &str, mut operation: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + WAIT;
    loop {
        if let Some(value) = operation() {
            return value;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {description}"
        );
        thread::sleep(Duration::from_millis(20));
    }
}

fn config(address: SocketAddr, workers: usize) -> String {
    format!(
        r#"[process]
workers = {workers}
listen = ["{address}"]
pid_file = "aeg-maia.pid"
startup_timeout_ms = 3000
drain_timeout_ms = 0
kill_timeout_ms = 1000
max_draining_generations = 2
draining_overflow = "reject"
[process.restart]
max_retries = 5
window_ms = 60000
backoff_ms = 25
max_backoff_ms = 100
[memory]
shared_bytes = 4096
[modules.echo]
max_connections = 128
max_line_bytes = 16384
"#
    )
}

struct Runtime {
    // Field order is intentional: stop descendants before removing their files.
    master: ManagedChild,
    directory: TempDirectory,
    address: SocketAddr,
}
impl Runtime {
    fn start(label: &str, workers: usize) -> Self {
        Self::start_configured(label, workers, |text| text, None)
    }
    fn start_configured(
        label: &str,
        workers: usize,
        configure: impl FnOnce(String) -> String,
        nofile: Option<libc::rlim_t>,
    ) -> Self {
        let mut runtime = Self::spawn_configured(label, workers, configure, nofile);
        runtime.wait_generation(1);
        runtime
    }
    // Custom logging tests must not use the stderr/default-format readiness path.
    fn start_logged(label: &str, workers: usize, configure: impl FnOnce(String) -> String) -> Self {
        let mut runtime = Self::spawn_configured(label, workers, configure, None);
        runtime.wait_response_generation(1);
        runtime
    }
    fn spawn_configured(
        label: &str,
        workers: usize,
        configure: impl FnOnce(String) -> String,
        nofile: Option<libc::rlim_t>,
    ) -> Self {
        let directory = TempDirectory::new(label);
        let reservation = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = reservation.local_addr().unwrap();
        // Numeric nonzero ports are required by configuration validation.
        fs::write(
            directory.0.join("maia.toml"),
            configure(config(address, workers)),
        )
        .unwrap();
        drop(reservation);
        let master = ManagedChild::spawn_with_limit(&directory.0, "master", &["run"], nofile);
        let runtime = Self {
            master,
            directory,
            address,
        };
        let pid = poll("pid file", || {
            fs::read_to_string(runtime.pidfile())
                .ok()?
                .trim()
                .parse::<i32>()
                .ok()
        });
        assert_eq!(pid, runtime.master.id());
        runtime
    }
    fn pidfile(&self) -> PathBuf {
        self.directory.0.join("aeg-maia.pid")
    }
    fn write_config(&self, workers: usize) {
        fs::write(
            self.directory.0.join("maia.toml"),
            config(self.address, workers),
        )
        .unwrap();
    }
    fn command(&self, args: &[&str]) -> (ExitStatus, String) {
        let mut child = ManagedChild::spawn(&self.directory.0, "control", args);
        let status = child.wait();
        (status, child.logs())
    }
    fn signal(&self, command: &str) {
        // A nonexistent -c proves reload/stop do not open the configuration in the CLI.
        let (status, logs) = self.command(&[
            "-s",
            command,
            "-p",
            "aeg-maia.pid",
            "-c",
            "does-not-exist.toml",
        ]);
        assert!(status.success(), "{command}: {logs}");
    }
    fn assert_reload_skipped(&mut self, active: &Reply) {
        const SKIP: &str = "master: reload skipped: configuration unchanged";
        let previous = self.master.logs().matches(SKIP).count();
        self.signal("reload-if-changed");
        poll("unchanged reload acknowledgement", || {
            self.master.assert_running();
            (self.master.logs().matches(SKIP).count() > previous).then_some(())
        });
        assert_eq!(self.wait_generation(active.generation).pid, active.pid);
    }
    fn connect(&self) -> Client {
        Client::connect(self.address).unwrap()
    }
    fn wait_client_generation(&mut self, generation: u64) -> (Client, Reply) {
        poll("active generation", || {
            self.master.assert_running();
            // A worker can answer immediately after Activate, before the master
            // receives its ack. Wait for promotion before issuing another control.
            let active = format!("master: active generation={generation}");
            if !self
                .master
                .logs()
                .lines()
                .filter_map(|line| line.split_once(&active))
                .any(|(_, tail)| {
                    tail.as_bytes()
                        .first()
                        .is_none_or(|byte| !byte.is_ascii_digit())
                })
            {
                return None;
            }
            let mut client = Client::connect(self.address).ok()?;
            let reply = client.request("ping").ok()?;
            (reply.generation == generation).then_some((client, reply))
        })
    }
    fn wait_generation(&mut self, generation: u64) -> Reply {
        self.wait_client_generation(generation).1
    }
    fn wait_response_generation(&mut self, generation: u64) -> (Client, Reply) {
        poll("response generation without console logs", || {
            self.master.assert_running();
            let mut client = Client::connect(self.address).ok()?;
            let reply = client.request("logging readiness").ok()?;
            (reply.generation == generation).then_some((client, reply))
        })
    }
    fn file_logs(&self, name: &str) -> String {
        fs::read_to_string(self.directory.0.join(name)).unwrap_or_default()
    }
    fn wait_file_log(&self, name: &str, text: &str) -> String {
        poll("configured file log event", || {
            let logs = self.file_logs(name);
            logs.contains(text).then_some(logs)
        })
    }
    fn write_text(&self, text: String) {
        fs::write(self.directory.0.join("maia.toml"), text).unwrap();
    }
    fn wait_log(&self, text: &str) {
        poll("master log event", || {
            self.master.logs().contains(text).then_some(())
        });
    }
    fn children(&self) -> Vec<i32> {
        let pid = self.master.id();
        let text = fs::read_to_string(format!("/proc/{pid}/task/{pid}/children")).unwrap();
        text.split_whitespace()
            .map(|pid| pid.parse().unwrap())
            .collect()
    }
    fn wait_children(&self, mut expected: Vec<i32>) {
        expected.sort_unstable();
        poll("exact master child set", || {
            let mut actual = self.children();
            actual.sort_unstable();
            (actual == expected).then_some(())
        });
    }
    fn wait_reaped(&self, pid: i32) -> i32 {
        poll("worker waitpid record", || {
            let logs = self.master.logs();
            logs.lines()
                .find(|line| {
                    line.contains("master: reaped ") && line.contains(&format!(" pid={pid} "))
                })?
                .split_whitespace()
                .find_map(|field| field.strip_prefix("status="))?
                .parse()
                .ok()
        })
    }
    fn wait_spawned(&self, generation: u64) -> i32 {
        poll("candidate worker fork", || {
            let logs = self.master.logs();
            logs.lines()
                .find(|line| line.contains(&format!("master: spawned generation={generation} ")))?
                .split_whitespace()
                .find_map(|field| field.strip_prefix("pid="))?
                .parse()
                .ok()
        })
    }
    fn assert_no_restart(&self, slot: usize) {
        assert!(
            !self
                .master
                .logs()
                .contains(&format!("master: restart scheduled slot={slot} ")),
            "retiring worker must not be restarted: {}",
            self.master.logs()
        );
    }
    fn stop(&mut self) {
        self.signal("stop");
        assert!(self.master.wait().success(), "{}", self.master.logs());
        assert!(!aeg_maia::process::is_master_running(&self.pidfile()));
    }
}

#[derive(Debug)]
struct Reply {
    generation: u64,
    slot: usize,
    pid: i32,
    shared: u64,
    peers: usize,
    module: String,
    listener: String,
    module_shared: u64,
}
struct Client(BufReader<TcpStream>);
impl Client {
    fn connect(address: SocketAddr) -> io::Result<Self> {
        let stream = TcpStream::connect_timeout(&address, Duration::from_millis(200))?;
        stream.set_read_timeout(Some(Duration::from_millis(500)))?;
        stream.set_write_timeout(Some(Duration::from_secs(2)))?;
        Ok(Self(BufReader::new(stream)))
    }
    fn request(&mut self, text: &str) -> io::Result<Reply> {
        self.0.get_mut().write_all(text.as_bytes())?;
        self.0.get_mut().write_all(b"\n")?;
        self.reply(text)
    }
    fn reply(&mut self, request: &str) -> io::Result<Reply> {
        let mut line = String::new();
        if self.0.read_line(&mut line)? == 0 {
            return Err(io::Error::from(io::ErrorKind::UnexpectedEof));
        }
        let (header, actual_request) = line
            .trim_end_matches('\n')
            .split_once(" request=")
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, line.clone()))?;
        assert_eq!(actual_request, request);
        let field = |name: &str| -> io::Result<u64> {
            header
                .split_whitespace()
                .find_map(|value| value.strip_prefix(name))
                .and_then(|value| value.parse().ok())
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, header.to_owned()))
        };
        Ok(Reply {
            generation: field("generation=")?,
            slot: field("slot=")? as usize,
            pid: field("pid=")? as i32,
            shared: field("shared=")?,
            module_shared: field("module_shared=")?,
            peers: field("peers=")? as usize,
            module: header
                .split_whitespace()
                .find_map(|value| value.strip_prefix("module="))
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, header.to_owned()))?
                .to_owned(),
            listener: header
                .split_whitespace()
                .find_map(|value| value.strip_prefix("listener="))
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, header.to_owned()))?
                .to_owned(),
        })
    }
}

#[test]
fn generations_reload_respawn_shared_memory_and_graceful_stop() {
    let mut runtime = Runtime::start("lifecycle", 2);
    let mut first = runtime.connect();
    let original = first.request("initial").unwrap();
    assert_eq!(original.generation, 1);
    assert!(original.slot < 2);
    assert_ne!(original.pid, runtime.master.id());
    assert!(original.shared > 0);

    runtime.write_config(1);
    runtime.signal("reload");
    let second_reply = runtime.wait_generation(2);
    assert!(second_reply.shared > original.shared);
    let still_first = first.request("old connection after reload").unwrap();
    assert_eq!(still_first.generation, 1);
    assert_eq!(still_first.pid, original.pid);
    assert!(still_first.shared > second_reply.shared);
    let (mut second, _) = runtime.wait_client_generation(2);
    assert_eq!(
        second.request("hold second generation").unwrap().generation,
        2
    );

    runtime.signal("reload");
    let third_reply = runtime.wait_generation(3);
    assert!(third_reply.shared > still_first.shared);
    assert_eq!(first.request("first still drains").unwrap().generation, 1);
    assert_eq!(second.request("second still drains").unwrap().generation, 2);
    drop(first);
    drop(second);
    poll("old worker drain and reap", || {
        (!aeg_maia::process::is_alive(original.pid)
            && !aeg_maia::process::is_alive(second_reply.pid))
        .then_some(())
    });

    // Kill the sole active worker, not the master: same generation and slot, new pid.
    // A generation can use a nonzero slot while older generations still drain.
    assert_eq!(unsafe { libc::kill(third_reply.pid, libc::SIGKILL) }, 0);
    let replacement = poll("replacement worker", || {
        runtime.master.assert_running();
        let reply = Client::connect(runtime.address)
            .ok()?
            .request("replacement")
            .ok()?;
        (reply.generation == 3 && reply.slot == third_reply.slot && reply.pid != third_reply.pid)
            .then_some(reply)
    });
    assert!(replacement.shared > third_reply.shared);

    // SIGHUP succeeds even while the master's configuration is invalid.
    fs::write(
        runtime.directory.0.join("maia.toml"),
        "[process\ninvalid TOML",
    )
    .unwrap();
    runtime.signal("reload");
    let until = Instant::now() + Duration::from_millis(400);
    while Instant::now() < until {
        let reply = runtime
            .connect()
            .request("invalid reload retained")
            .unwrap();
        assert_eq!(reply.generation, 3);
        assert_eq!(reply.pid, replacement.pid);
        thread::sleep(Duration::from_millis(20));
    }
    let invalid_module =
        config(runtime.address, 1).replace("max_connections = 128", "max_connections = 0");
    fs::write(runtime.directory.0.join("maia.toml"), invalid_module).unwrap();
    runtime.signal("reload");
    thread::sleep(Duration::from_millis(200));
    assert_eq!(
        runtime
            .connect()
            .request("module validation retained")
            .unwrap()
            .generation,
        3
    );

    // Keep a draining third-generation client alive through stop of generation four.
    let mut draining = runtime.connect();
    assert_eq!(draining.request("hold third").unwrap().generation, 3);
    runtime.write_config(1);
    runtime.signal("reload");
    let fourth = runtime.wait_generation(4);
    assert!(
        fourth.shared > replacement.shared,
        "shared mapping reset on reload"
    );
    let (mut active, _) = runtime.wait_client_generation(4);
    assert_eq!(active.request("hold fourth").unwrap().generation, 4);
    runtime.signal("stop");
    thread::sleep(Duration::from_millis(150));
    runtime.master.assert_running();
    assert_eq!(
        draining
            .request("old generation after SIGQUIT")
            .unwrap()
            .generation,
        3
    );
    assert_eq!(
        active
            .request("current generation after SIGQUIT")
            .unwrap()
            .generation,
        4
    );
    drop(active);
    thread::sleep(Duration::from_millis(100));
    runtime.master.assert_running();
    drop(draining);
    assert!(runtime.master.wait().success(), "{}", runtime.master.logs());
    assert!(
        runtime.pidfile().exists(),
        "pidfile must persist to preserve its lock inode"
    );
    assert!(!aeg_maia::process::is_master_running(&runtime.pidfile()));
}

#[test]
fn shared_counters_survive_continuous_io_rollback_and_repeated_reload() {
    use std::sync::mpsc::{TrySendError, sync_channel};

    // Compare the actual writable shared VMAs (including address and inode).
    // Counting all mappings would also measure the process-private allocator.
    fn mappings(pid: i32) -> Vec<String> {
        fs::read_to_string(format!("/proc/{pid}/maps"))
            .unwrap()
            .lines()
            .filter(|line| line.split_whitespace().nth(1) == Some("rw-s"))
            .map(str::to_owned)
            .collect()
    }

    let mut runtime = Runtime::start("shared-reload", 1);
    let (mut old, first) = runtime.wait_client_generation(1);
    let master = runtime.master.id();
    let original = mappings(master);
    assert!(!original.is_empty());
    assert_eq!(mappings(first.pid), original);
    let fd_count = open_fd_paths(master).len();

    let last = thread::scope(|scope| {
        // The first connection keeps its worker draining across all promotions.
        // Never wait on test code in the writer. Dropping the receiver also
        // terminates the writer during unwinding.
        let (tx, rx) = sync_channel(1);
        let writer = scope.spawn(move || {
            let mut previous = (0, 0);
            loop {
                old.0.get_mut().write_all(b"tick\n").unwrap();
                let reply = old.reply("tick").unwrap();
                assert_eq!(reply.generation, 1);
                assert!(reply.shared > previous.0 && reply.module_shared > previous.1);
                previous = (reply.shared, reply.module_shared);
                if let Err(TrySendError::Disconnected(last)) = tx.try_send(reply) {
                    return last;
                }
            }
        });
        let checkpoint = |after: &Reply| {
            poll("old generation sees both counter updates", || {
                let reply = rx
                    .recv_timeout(WAIT)
                    .expect("old generation stopped writing");
                (reply.shared > after.shared && reply.module_shared > after.module_shared)
                    .then_some(reply)
            })
        };
        let before = checkpoint(&first);

        let config = config(runtime.address, 1);
        runtime.write_text(config.replace("shared_bytes = 4096", "shared_bytes = 8192"));
        runtime.signal("reload");
        runtime.wait_log("reload rejected: shared_bytes is immutable");
        let active = runtime.wait_generation(1);
        assert_eq!(active.pid, first.pid);
        assert!(active.shared > before.shared && active.module_shared > before.module_shared);

        let slow = config.replace("startup_timeout_ms = 3000", "startup_timeout_ms = 250");
        runtime.write_text(slow + "startup_delay_ms = 2000\n");
        runtime.signal("reload");
        let failed = runtime.wait_spawned(2);
        runtime.wait_log("master: rollback generation=2: startup timeout");
        runtime.wait_reaped(failed);
        runtime.wait_children(vec![first.pid]);
        let retained = runtime.wait_generation(1);
        assert_eq!(retained.pid, first.pid);
        assert!(retained.shared > active.shared && retained.module_shared > active.module_shared);
        let mut previous = checkpoint(&retained);

        runtime.write_text(config);
        for generation in 3..=10 {
            runtime.signal("reload");
            let next = runtime.wait_generation(generation);
            assert!(next.shared > previous.shared && next.module_shared > previous.module_shared);
            previous = checkpoint(&next);
            runtime.wait_children(vec![first.pid, next.pid]);
            // Exactly one additional control socket for the draining worker.
            poll("steady-state master descriptor count", || {
                (open_fd_paths(master).len() == fd_count + 1).then_some(())
            });
            assert_eq!(mappings(master), original);
            assert_eq!(mappings(next.pid), original);
        }
        drop(rx);
        writer.join().unwrap()
    });
    runtime.wait_reaped(first.pid);
    let current = runtime.wait_generation(10);
    runtime.wait_children(vec![current.pid]);
    assert!(current.shared > last.shared && current.module_shared > last.module_shared);
    assert_eq!(mappings(master), original);
    assert_eq!(open_fd_paths(master).len(), fd_count);
    runtime.stop();
}

#[test]
fn reload_if_changed_compares_entry_bytes_and_preserves_forced_reload() {
    let mut runtime = Runtime::start("conditional-reload", 1);
    let first = runtime.wait_generation(1);
    runtime.assert_reload_skipped(&first);
    let entry = runtime.directory.0.join("maia.toml");
    let next = runtime.directory.0.join("next.toml");
    fs::copy(&entry, &next).unwrap();
    fs::rename(next, entry).unwrap();
    runtime.assert_reload_skipped(&first);
    runtime.wait_children(vec![first.pid]);

    runtime.write_text(config(runtime.address, 1) + "# same settings, new bytes\n");
    runtime.signal("reload-if-changed");
    let second = runtime.wait_generation(2);
    runtime.wait_reaped(first.pid);
    runtime.assert_reload_skipped(&second);
    runtime.signal("reload");
    let third = runtime.wait_generation(3);
    assert_ne!(third.pid, second.pid);
    runtime.stop();
}

#[test]
fn reload_if_changed_yields_to_stop_or_forced_reload_in_the_same_batch() {
    let mut runtime = Runtime::start("pending-controls", 1);
    let master = runtime.master.id();
    let first = runtime.wait_generation(1);

    // Hold the master until both requests are pending in signalfd.
    send_signal(master, libc::SIGSTOP);
    wait_stopped(master);
    runtime.signal("reload-if-changed");
    runtime.signal("reload");
    send_signal(master, libc::SIGCONT);
    runtime.wait_generation(2);
    runtime.wait_reaped(first.pid);

    // With changed inputs the conditional request alone would fork workers.
    runtime.write_config(2);
    send_signal(master, libc::SIGSTOP);
    wait_stopped(master);
    runtime.signal("reload-if-changed");
    send_signal(master, libc::SIGTERM);
    send_signal(master, libc::SIGCONT);
    assert!(runtime.master.wait().success());
    let logs = runtime.master.logs();
    assert!(!logs.contains("master: spawned generation=3 "), "{logs}");
    assert!(!logs.contains("master: reload rejected:"), "{logs}");
    assert!(!logs.contains("master: reload skipped:"), "{logs}");
}

#[test]
fn reload_if_changed_does_not_log_into_a_relinked_input() {
    let mut runtime = Runtime::start("relinked-include", 1);
    let first = runtime.wait_generation(1);
    let input = runtime.directory.0.join("extra.toml");
    let log = runtime.directory.0.join("active.log");
    let original = "# empty fragment\n";
    fs::write(&input, original).unwrap();
    runtime.write_text(
        config(runtime.address, 1)
            + r#"
[logging]
directory = "."
include = "extra.toml"
[logging.outputs]
info = ["file:active.log", "console"]
warn = ["file:active.log", "console"]
"#,
    );
    runtime.signal("reload");
    let second = runtime.wait_generation(2);
    runtime.wait_reaped(first.pid);

    // The bytes are unchanged, but both the skip and rejection log routes
    // would now append to the very file the master just read.
    fs::remove_file(&input).unwrap();
    fs::hard_link(&log, &input).unwrap();
    for (index, bytes) in [original, "broken = [", "# different\n"]
        .into_iter()
        .enumerate()
    {
        fs::write(&input, bytes).unwrap();
        runtime.signal("reload-if-changed");
        let logs = poll("reload decision", || {
            let logs = runtime.master.logs();
            (logs.matches("master: reload rejected:").count() > index
                || logs.contains("master: reload skipped:"))
            .then_some(logs)
        });
        assert_eq!(fs::read_to_string(&input).unwrap(), bytes);
        assert_eq!(
            logs.matches("logging file must not refer to the configuration file")
                .count(),
            index + 1
        );
        assert_eq!(runtime.wait_generation(2).pid, second.pid);
    }
    fs::remove_file(&input).unwrap();
    fs::write(&input, original).unwrap();
    runtime.assert_reload_skipped(&second);
    runtime.stop();
}

#[test]
fn reload_if_changed_tracks_nested_globs_against_the_active_generation() {
    let mut runtime = Runtime::start("conditional-includes", 1);
    let first = runtime.wait_generation(1);
    let conf = runtime.directory.0.join("conf");
    let outputs = conf.join("outputs");
    fs::create_dir_all(&outputs).unwrap();
    fs::write(
        conf.join("logging.toml"),
        "[outputs]\ninclude = 'outputs/*.toml'\n",
    )
    .unwrap();
    let file = outputs.join("a.toml");
    let original = "info = ['console'] # v1\n";
    fs::write(&file, original).unwrap();
    runtime.write_text(config(runtime.address, 1) + "[logging]\ninclude = 'conf/logging.toml'\n");
    // A forced reload replaces the baseline even when the settings are equivalent.
    runtime.signal("reload");
    let second = runtime.wait_generation(2);
    runtime.wait_reaped(first.pid);
    runtime.assert_reload_skipped(&second);

    fs::write(&file, "info = [").unwrap();
    runtime.signal("reload-if-changed");
    runtime.wait_log("master: reload rejected:");
    assert_eq!(runtime.wait_generation(2).pid, second.pid);
    fs::write(&file, original).unwrap();
    runtime.assert_reload_skipped(&second);

    // Neither a same-length comment edit nor a rename changes the parsed settings.
    fs::write(&file, original.replace("v1", "v2")).unwrap();
    runtime.signal("reload-if-changed");
    let third = runtime.wait_generation(3);
    runtime.wait_reaped(second.pid);
    fs::rename(file, outputs.join("b.toml")).unwrap();
    runtime.signal("reload-if-changed");
    let fourth = runtime.wait_generation(4);
    runtime.wait_reaped(third.pid);
    runtime.assert_reload_skipped(&fourth);
    runtime.stop();
}

#[test]
fn reload_follows_atomic_replacement_of_the_initial_config_symlink() {
    let directory = TempDirectory::new("reload-config-symlink");
    let reservation = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = reservation.local_addr().unwrap();
    let config_directory = directory.0.join("config");
    fs::create_dir(&config_directory).unwrap();
    fs::write(config_directory.join("v1.toml"), config(address, 1)).unwrap();
    fs::write(config_directory.join("v2.toml"), config(address, 2)).unwrap();
    fs::write(
        config_directory.join("invalid.toml"),
        "[process\ninvalid TOML",
    )
    .unwrap();
    fs::write(config_directory.join("v3.toml"), config(address, 1)).unwrap();
    // The entry must already be a symlink at startup: replacing a regular file
    // with one later cannot detect a master that canonicalizes its initial -c.
    std::os::unix::fs::symlink("v1.toml", config_directory.join("current.toml")).unwrap();
    drop(reservation);
    let master = ManagedChild::spawn(
        &directory.0,
        "master",
        &["run", "-c", "config/current.toml"],
    );
    let mut runtime = Runtime {
        master,
        directory,
        address,
    };
    let first = runtime.wait_generation(1);
    runtime.wait_children(vec![first.pid]);
    assert_eq!(
        fs::read_to_string(runtime.pidfile()).unwrap().trim(),
        runtime.master.id().to_string()
    );
    assert!(
        !config_directory.join("aeg-maia.pid").exists(),
        "relative PID paths must still resolve against startup CWD"
    );
    let replace_entry = |target| {
        let next = config_directory.join("next.toml");
        std::os::unix::fs::symlink(target, &next).unwrap();
        fs::rename(next, config_directory.join("current.toml")).unwrap();
    };

    replace_entry("v2.toml");
    runtime.signal("reload");
    let second = runtime.wait_generation(2);
    runtime.wait_reaped(first.pid);
    let second_workers = runtime.children();
    assert_eq!(
        second_workers.len(),
        2,
        "reload must read the new symlink target"
    );
    assert!(second_workers.contains(&second.pid));
    assert!(!second_workers.contains(&first.pid));
    runtime.wait_children(second_workers.clone());

    replace_entry("invalid.toml");
    runtime.signal("reload");
    runtime.wait_log("master: reload rejected:");
    let retained = runtime.wait_generation(2);
    assert!(second_workers.contains(&retained.pid));
    runtime.wait_children(second_workers.clone());
    assert!(
        !runtime
            .master
            .logs()
            .contains("master: starting generation=3")
    );

    replace_entry("v3.toml");
    runtime.signal("reload");
    let third = runtime.wait_generation(3);
    for pid in second_workers {
        runtime.wait_reaped(pid);
    }
    runtime.wait_children(vec![third.pid]);
    runtime.stop();
}

#[test]
fn restart_waits_for_old_master_then_runs_a_new_foreground_master() {
    let mut runtime = Runtime::start("restart", 1);
    let mut old_client = runtime.connect();
    let old = old_client.request("before restart").unwrap();
    let old_master = runtime.master.id();
    let mut restart = ManagedChild::spawn(
        &runtime.directory.0,
        "restart",
        &["-s", "restart", "-p", "aeg-maia.pid", "-c", "maia.toml"],
    );
    thread::sleep(Duration::from_millis(200));
    restart.assert_running();
    runtime.master.assert_running();
    assert_eq!(
        fs::read_to_string(runtime.pidfile()).unwrap().trim(),
        old_master.to_string()
    );
    assert_eq!(
        old_client.request("restart must drain first").unwrap().pid,
        old.pid
    );
    drop(old_client);
    assert!(runtime.master.wait().success());
    let new_master = poll("new foreground master pidfile", || {
        restart.assert_running();
        let pid = fs::read_to_string(runtime.pidfile())
            .ok()?
            .trim()
            .parse::<i32>()
            .ok()?;
        (pid != old_master).then_some(pid)
    });
    assert_eq!(
        new_master,
        restart.id(),
        "restart must stay in its foreground process"
    );
    let reply = poll("new master service", || {
        Client::connect(runtime.address)
            .ok()?
            .request("after restart")
            .ok()
    });
    assert_eq!(reply.generation, 1, "restart must not act as a reload");
    assert_ne!(reply.pid, old.pid);
    runtime.signal("stop");
    assert!(restart.wait().success(), "{}", restart.logs());
    assert!(runtime.pidfile().exists());
    assert!(!aeg_maia::process::is_master_running(&runtime.pidfile()));
}

#[test]
fn binary_upgrade_preserves_listener_and_connections_across_two_handoffs() {
    let mut runtime = Runtime::start("upgrade", 1);
    let local = format!(
        "{:08X}:{:04X}",
        u32::from_ne_bytes([127, 0, 0, 1]),
        runtime.address.port()
    );
    let listener = fs::read_to_string("/proc/net/tcp")
        .unwrap()
        .lines()
        .map(|line| line.split_whitespace().collect::<Vec<_>>())
        .find(|fields| fields[1] == local && fields[3] == "0A")
        .map(|fields| PathBuf::from(format!("socket:[{}]", fields[9])))
        .expect("listening TCP socket inode");
    assert!(open_fd_paths(runtime.master.id()).contains(&listener));

    let mut draining = Vec::new();
    for (name, args) in [
        (
            "second",
            &["-s", "upgrade", "-p", "aeg-maia.pid", "-c", "maia.toml"][..],
        ),
        ("third", &["-s", "upgrade"][..]),
    ] {
        let (held, original) = runtime.wait_client_generation(1);
        // Give the test time to probe the old master while its successor starts.
        runtime.write_text(config(runtime.address, 1) + "startup_delay_ms = 150\n");
        let next = ManagedChild::spawn(&runtime.directory.0, name, args);
        let mut previous = std::mem::replace(&mut runtime.master, next);
        let active = poll("foreground upgrade and continued TCP service", || {
            previous.assert_running();
            runtime.master.assert_running();
            assert!(aeg_maia::process::is_master_running(&runtime.pidfile()));
            let pid: i32 = fs::read_to_string(runtime.pidfile())
                .unwrap()
                .trim()
                .parse()
                .unwrap();
            assert!(pid == previous.id() || pid == runtime.master.id());
            // Do not retry failed connections or requests during the transition.
            let reply = runtime.connect().request("during upgrade").unwrap();
            assert_eq!(reply.generation, 1);
            (pid == runtime.master.id()
                && runtime
                    .master
                    .logs()
                    .contains("master: active generation=1")
                && runtime.children().contains(&reply.pid))
            .then_some(reply)
        });
        assert_ne!(active.pid, original.pid);
        assert_eq!(
            fs::read_to_string(runtime.pidfile()).unwrap(),
            format!("{}\n", runtime.master.id())
        );
        assert!(open_fd_paths(runtime.master.id()).contains(&listener));
        assert_private_worker_control_sockets(&runtime, &[active.pid]);
        poll("previous master released its listener", || {
            (!open_fd_paths(previous.id()).contains(&listener)).then_some(())
        });
        draining.push((previous, held, original.pid));
    }

    runtime.write_config(1);
    runtime.signal("reload");
    runtime.wait_generation(2);
    // An unlimited old drain must not prolong the PID lock of a stopped successor.
    runtime.stop();
    for (mut previous, mut held, pid) in draining {
        previous.assert_running();
        assert_eq!(held.request("still draining").unwrap().pid, pid);
        drop(held);
        assert!(previous.wait().success(), "{}", previous.logs());
    }
}

#[test]
fn binary_upgrade_keeps_serving_on_the_old_workers_until_commit() {
    let mut runtime = Runtime::start("upgrade-pause", 1);
    let original = runtime.wait_generation(1);
    runtime.write_text(config(runtime.address, 1) + "startup_delay_ms = 350\n");
    let mut next = ManagedChild::spawn(&runtime.directory.0, "next", &["-s", "upgrade"]);
    let worker = poll("successor worker", || {
        next.assert_running();
        next.logs()
            .lines()
            .find(|l| l.contains("master: spawned "))?
            .split_whitespace()
            .find_map(|s| s.strip_prefix("pid="))?
            .parse::<i32>()
            .ok()
    });
    // Pause only the old master. Its worker must keep accepting during the
    // handoff, even after the candidate has registered the same listener.
    send_signal(runtime.master.id(), libc::SIGSTOP);
    wait_stopped(runtime.master.id());
    poll("worker initialization", || {
        next.logs().contains("module started").then_some(())
    });
    thread::sleep(Duration::from_millis(80));
    for _ in 0..48 {
        assert_eq!(
            runtime.connect().request("before commit").unwrap().pid,
            original.pid
        );
    }
    // The candidate must keep supervising its children while waiting for
    // the lock. Losing a worker here must cancel the handoff.
    send_signal(worker, libc::SIGKILL);
    poll("candidate reaped failed worker", || {
        next.logs()
            .contains("master: reaped generation=1")
            .then_some(())
    });
    assert!(!next.wait().success(), "{}", next.logs());
    assert!(!next.logs().contains("startup timeout"), "{}", next.logs());
    send_signal(runtime.master.id(), libc::SIGCONT);
    assert_eq!(runtime.wait_generation(1).pid, original.pid);
    runtime.stop();
}

#[test]
fn binary_upgrade_can_be_cancelled_while_waiting_for_an_unresponsive_master() {
    let mut runtime = Runtime::start("upgrade-cancel", 1);
    let original = runtime.wait_generation(1);
    runtime.write_text(
        config(runtime.address, 1)
            .replace("startup_timeout_ms = 3000", "startup_timeout_ms = 60000"),
    );
    send_signal(runtime.master.id(), libc::SIGSTOP);
    wait_stopped(runtime.master.id());
    let mut next = ManagedChild::spawn(&runtime.directory.0, "next", &["-s", "upgrade"]);
    poll("new master waiting for listener transfer", || {
        next.assert_running();
        (unix_socket_inodes(next.id(), "0005").len() == 2).then_some(())
    });
    send_signal(next.id(), libc::SIGTERM);
    assert!(!next.wait().success());
    send_signal(runtime.master.id(), libc::SIGCONT);
    assert_eq!(runtime.wait_generation(1).pid, original.pid);
    runtime.stop();
}

#[test]
fn binary_upgrade_cancelled_during_worker_start_reports_failure() {
    let mut runtime = Runtime::start("upgrade-cancel-start", 1);
    let original = runtime.wait_generation(1);
    runtime.write_text(config(runtime.address, 1) + "startup_delay_ms = 2000\n");
    let mut next = ManagedChild::spawn(&runtime.directory.0, "next", &["-s", "upgrade"]);
    poll("candidate worker startup", || {
        next.assert_running();
        next.logs()
            .contains("master: starting generation=1")
            .then_some(())
    });
    send_signal(next.id(), libc::SIGTERM);
    assert!(!next.wait().success(), "{}", next.logs());
    assert_eq!(runtime.wait_generation(1).pid, original.pid);
    runtime.stop();
}

#[test]
fn binary_upgrade_matches_kernel_ipv6_address_without_rebinding() {
    let directory = TempDirectory::new("upgrade-ipv6");
    let socket = TcpListener::bind("[::1]:0").unwrap();
    let address = socket.local_addr().unwrap();
    // Linux strips a redundant scope ID from loopback in getsockname.
    let scoped = format!("[::1%1]:{}", address.port()).parse().unwrap();
    fs::write(directory.0.join("maia.toml"), config(scoped, 1)).unwrap();
    drop(socket);
    let mut runtime = Runtime {
        master: ManagedChild::spawn(&directory.0, "master", &["run"]),
        directory,
        address,
    };
    runtime.wait_generation(1);
    let next = ManagedChild::spawn(&runtime.directory.0, "next", &["-s", "upgrade"]);
    let mut previous = std::mem::replace(&mut runtime.master, next);
    runtime.wait_generation(1);
    assert!(previous.wait().success());
    runtime.stop();
}

#[test]
fn binary_upgrade_excludes_other_upgrades_and_reload_but_allows_stop() {
    let mut runtime = Runtime::start("upgrade-exclusive", 1);
    let original = runtime.wait_generation(1);
    runtime.write_text(config(runtime.address, 2) + "startup_delay_ms = 2000\n");
    let mut next = ManagedChild::spawn(&runtime.directory.0, "next", &["-s", "upgrade"]);
    poll("successor starting", || {
        next.assert_running();
        next.logs()
            .contains("master: starting generation=1")
            .then_some(())
    });
    let (status, logs) = runtime.command(&["-s", "upgrade"]);
    assert!(!status.success() && logs.contains("busy"), "{logs}");
    runtime.signal("reload");
    runtime.wait_log("reload rejected: binary upgrade in progress");
    assert_eq!(runtime.wait_generation(1).pid, original.pid);
    runtime.stop();
    assert!(!next.wait().success(), "{}", next.logs());
    assert!(!next.logs().contains("active generation="));
}

#[test]
fn failed_binary_upgrades_keep_the_old_pid_lock_worker_and_service() {
    let mut runtime = Runtime::start("upgrade-rejected", 1);
    let (mut held, original) = runtime.wait_client_generation(1);
    let other = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let valid = config(runtime.address, 1);
    let slow = valid.replace("startup_timeout_ms = 3000", "startup_timeout_ms = 100")
        + "startup_delay_ms = 500\n";
    for (name, candidate) in [
        ("invalid", "[invalid".to_owned()),
        ("listener", config(other, 1)),
        ("pid", valid.replace("aeg-maia.pid", "different.pid")),
        ("timeout", slow),
    ] {
        runtime.write_text(candidate);
        let mut next = ManagedChild::spawn(&runtime.directory.0, name, &["-s", "upgrade"]);
        assert!(!next.wait().success(), "{}", next.logs());
        if name == "timeout" {
            assert!(
                next.logs().contains("master: spawned generation=1"),
                "{}",
                next.logs()
            );
        }
        assert!(aeg_maia::process::is_master_running(&runtime.pidfile()));
        assert_eq!(
            fs::read_to_string(runtime.pidfile()).unwrap().trim(),
            runtime.master.id().to_string()
        );
        assert_eq!(held.request("old connection").unwrap().pid, original.pid);
        assert_eq!(runtime.wait_generation(1).pid, original.pid);
    }
    runtime.write_text(valid);
    runtime.signal("reload");
    runtime.wait_generation(2);
    drop(held);
    runtime.stop();
}

#[test]
fn cli_check_and_nonblocking_echo_framing_limits() {
    let mut runtime = Runtime::start("io", 1);
    let (status, output) = runtime.command(&["check"]);
    assert!(status.success(), "{output}");
    assert!(output.lines().any(|line| line == "ok"));
    for command in ["run", "check"] {
        assert!(
            !runtime
                .command(&[command, "-p", "forbidden.pid"])
                .0
                .success()
        );
    }
    assert!(runtime.command(&["--help"]).0.success());
    let mut client = runtime.connect();
    client.0.get_mut().write_all(b"frag").unwrap();
    thread::sleep(Duration::from_millis(30));
    client.0.get_mut().write_all(b"mented\n").unwrap();
    client.reply("fragmented").unwrap();
    let payload = "x".repeat(4096);
    for _ in 0..64 {
        client.0.get_mut().write_all(payload.as_bytes()).unwrap();
        client.0.get_mut().write_all(b"\n").unwrap();
    }
    client.0.get_mut().shutdown(Shutdown::Write).unwrap();
    let mut previous = 0;
    for _ in 0..64 {
        let reply = client.reply(&payload).unwrap();
        assert!(reply.shared > previous);
        previous = reply.shared;
    }
    let mut eof = String::new();
    assert_eq!(client.0.read_line(&mut eof).unwrap(), 0);
    drop(client);
    let mut oversized = runtime.connect();
    // One excessive unfinished line must be dropped, not retained indefinitely.
    let _ = oversized.0.get_mut().write_all(&vec![b'x'; 32 * 1024]);
    let mut line = String::new();
    match oversized.0.read_line(&mut line) {
        Ok(0) => {}
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::ConnectionReset | io::ErrorKind::ConnectionAborted
            ) => {}
        other => panic!("oversized client was not closed: {other:?}"),
    }
    drop(oversized);
    assert_eq!(
        runtime
            .connect()
            .request("healthy after oversized line")
            .unwrap()
            .generation,
        1
    );
    runtime.signal("stop");
    assert!(runtime.master.wait().success());
}

fn send_signal(pid: i32, signal: i32) {
    // SAFETY: pid is a worker of the dedicated, RAII-owned master for this test.
    assert_eq!(
        unsafe { libc::kill(pid, signal) },
        0,
        "signal {signal} to {pid}: {}",
        io::Error::last_os_error()
    );
}

fn wait_stopped(pid: i32) {
    poll("worker SIGSTOP delivery", || {
        let status = fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
        status
            .lines()
            .find(|line| line.starts_with("State:"))?
            .split_whitespace()
            .nth(1)
            .is_some_and(|state| state == "T" || state == "t")
            .then_some(())
    });
}

fn assert_signaled(status: i32, expected: i32) {
    assert!(
        libc::WIFSIGNALED(status),
        "worker did not exit by signal: {status}"
    );
    assert_eq!(libc::WTERMSIG(status), expected);
}

fn wait_peer_count(client: &mut Client, count: usize) -> Reply {
    poll("worker peer directory update", || {
        let reply = client.request("peer directory").ok()?;
        (reply.peers == count).then_some(reply)
    })
}

// Read actual inherited descriptors, not the configuration a process is meant
// to use; this also catches leaked handles when no log was emitted.
fn open_fd_paths(pid: i32) -> Vec<PathBuf> {
    fs::read_dir(format!("/proc/{pid}/fd"))
        .unwrap()
        .filter_map(|entry| fs::read_link(entry.ok()?.path()).ok())
        .collect()
}

fn unix_socket_inodes(pid: i32, socket_type: &str) -> Vec<u64> {
    // /proc/net/unix covers the network namespace, so intersect the requested type
    // entries with this process's actual fd targets. Shared TCP listeners and
    // accepted business connections must not count as peer control descriptors.
    // Keep one entry per FD, including duplicate references to the same inode.
    // Abstract socket names may contain arbitrary bytes (including newlines).
    // Only the fixed ASCII type/inode columns matter, never the pathname.
    let unix = fs::read(format!("/proc/{pid}/net/unix")).unwrap();
    let matching: BTreeSet<u64> = unix
        .split(|byte| *byte == b'\n')
        .skip(1)
        .filter_map(|line| {
            let mut fields = line
                .split(|byte| byte.is_ascii_whitespace())
                .filter(|field| !field.is_empty());
            if fields.nth(4)? != socket_type.as_bytes() {
                return None;
            }
            std::str::from_utf8(fields.nth(1)?).ok()?.parse().ok()
        })
        .collect();
    open_fd_paths(pid)
        .iter()
        .filter_map(|path| {
            path.to_str()?
                .strip_prefix("socket:[")?
                .strip_suffix(']')?
                .parse::<u64>()
                .ok()
        })
        .filter(|inode| matching.contains(inode))
        .collect()
}

fn assert_private_worker_control_sockets(runtime: &Runtime, workers: &[i32]) {
    runtime.wait_children(workers.to_vec());
    let master_sockets = unix_socket_inodes(runtime.master.id(), "0005");
    assert_eq!(
        master_sockets.len(),
        workers.len() + 1,
        "master must own the upgrade listener and one control endpoint per live worker: {master_sockets:?}"
    );
    let master_sockets: BTreeSet<_> = master_sockets.into_iter().collect();
    let master_data = unix_socket_inodes(runtime.master.id(), "0002");
    assert!(
        master_data.is_empty(),
        "master retained data inbox FDs: {master_data:?}"
    );
    let mut worker_sockets = BTreeSet::new();
    let mut worker_inboxes = BTreeSet::new();
    for &pid in workers {
        let inbox = unix_socket_inodes(pid, "0002");
        assert_eq!(
            inbox.len(),
            1,
            "worker {pid} must own exactly one data inbox FD: {inbox:?}"
        );
        assert!(
            worker_inboxes.insert(inbox[0]),
            "worker {pid} inherited another inbox: {inbox:?}"
        );
        let sockets = unix_socket_inodes(pid, "0005");
        assert_eq!(
            sockets.len(),
            1,
            "worker {pid} must own only its own control endpoint: {sockets:?}"
        );
        let sockets: BTreeSet<_> = sockets.into_iter().collect();
        assert!(
            sockets.is_disjoint(&master_sockets),
            "worker {pid} retained a master-end peer control fd: {sockets:?}; master={master_sockets:?}"
        );
        assert!(
            sockets.is_disjoint(&worker_sockets),
            "worker {pid} shares another worker's control endpoint: {sockets:?}"
        );
        worker_sockets.extend(sockets);
    }
}

#[test]
fn startup_timeout_rolls_back_without_quiescing_the_active_generation() {
    let mut runtime = Runtime::start("startup-rollback", 1);
    let (mut old_client, original) = runtime.wait_client_generation(1);
    let mut candidate =
        config(runtime.address, 1).replace("startup_timeout_ms = 3000", "startup_timeout_ms = 100");
    candidate.push_str("startup_delay_ms = 500\n");
    runtime.write_text(candidate);
    runtime.signal("reload");
    let candidate_pid = runtime.wait_spawned(2);
    runtime.wait_log("master: rollback generation=2: startup timeout");
    assert_signaled(runtime.wait_reaped(candidate_pid), libc::SIGKILL);
    runtime.wait_children(vec![original.pid]);
    let still_active = old_client
        .request("active while candidate rolls back")
        .unwrap();
    assert_eq!(still_active.pid, original.pid);
    assert_eq!(still_active.generation, 1);
    assert_eq!(runtime.wait_generation(1).pid, original.pid);
    assert!(
        !runtime
            .master
            .logs()
            .contains("worker: draining generation=1")
    );
    runtime.write_config(1);
    // A rolled-back candidate must not become the comparison baseline.
    runtime.assert_reload_skipped(&original);
    runtime.signal("reload");
    let promoted = runtime.wait_generation(3);
    assert!(promoted.shared > still_active.shared);
    assert_ne!(promoted.pid, original.pid);
    drop(old_client);
    runtime.stop();
}

#[test]
fn draining_generation_limit_rejects_then_allows_reload_after_client_drain() {
    let mut runtime = Runtime::start("drain-reject", 1);
    let (mut oldest, original) = runtime.wait_client_generation(1);
    let limited = config(runtime.address, 1).replace(
        "max_draining_generations = 2",
        "max_draining_generations = 1",
    );
    runtime.write_text(limited);
    runtime.signal("reload");
    let (mut active, second) = runtime.wait_client_generation(2);
    runtime.assert_reload_skipped(&second);
    runtime.signal("reload");
    runtime.wait_log("master: reload rejected: draining generation limit reached");
    assert_eq!(
        oldest
            .request("rejected reload keeps oldest alive")
            .unwrap()
            .pid,
        original.pid
    );
    assert_eq!(
        active
            .request("rejected reload keeps active alive")
            .unwrap()
            .pid,
        second.pid
    );
    assert_eq!(runtime.wait_generation(2).pid, second.pid);
    runtime.wait_children(vec![original.pid, second.pid]);
    assert!(
        !runtime
            .master
            .logs()
            .contains("master: starting generation=3")
    );
    drop(oldest);
    runtime.wait_reaped(original.pid);
    runtime.wait_children(vec![second.pid]);
    runtime.signal("reload");
    runtime.wait_generation(3);
    assert_eq!(
        active
            .request("previous active drains now")
            .unwrap()
            .generation,
        2
    );
    drop(active);
    runtime.stop();
}

#[test]
fn draining_generation_limit_terminates_only_the_oldest_before_promoting() {
    let mut runtime = Runtime::start("drain-terminate-oldest", 1);
    let (mut oldest, original) = runtime.wait_client_generation(1);
    let limited = config(runtime.address, 1)
        .replace(
            "max_draining_generations = 2",
            "max_draining_generations = 1",
        )
        .replace(
            "draining_overflow = \"reject\"",
            "draining_overflow = \"terminate_oldest\"",
        );
    runtime.write_text(limited);
    runtime.signal("reload");
    let (mut second_client, second) = runtime.wait_client_generation(2);
    runtime.assert_reload_skipped(&second);
    assert_eq!(oldest.request("still draining").unwrap().pid, original.pid);
    runtime.signal("reload");
    let (third_client, third) = runtime.wait_client_generation(3);
    assert_signaled(runtime.wait_reaped(original.pid), libc::SIGKILL);
    runtime.wait_children(vec![second.pid, third.pid]);
    assert_eq!(
        second_client
            .request("newest draining generation survives")
            .unwrap()
            .pid,
        second.pid
    );
    runtime.assert_no_restart(original.slot);
    drop(oldest);
    drop(second_client);
    drop(third_client);
    runtime.stop();
}

#[test]
fn drain_deadline_uses_sigterm_and_does_not_restart_retiring_workers() {
    let mut runtime = Runtime::start_configured(
        "drain-term",
        1,
        |text| text.replace("drain_timeout_ms = 0", "drain_timeout_ms = 200"),
        None,
    );
    let (old_client, original) = runtime.wait_client_generation(1);
    // The retiring worker must use its own configuration snapshot, not this new zero deadline.
    runtime.write_config(1);
    runtime.signal("reload");
    let current = runtime.wait_generation(2);
    runtime.wait_log(&format!("master: terminate slot={}", original.slot));
    assert_signaled(runtime.wait_reaped(original.pid), libc::SIGTERM);
    runtime.wait_children(vec![current.pid]);
    runtime.assert_no_restart(original.slot);
    assert_eq!(runtime.wait_generation(2).pid, current.pid);
    drop(old_client);
    runtime.stop();
}

#[test]
fn stopped_draining_worker_requires_kill_timeout_sigkill_escalation() {
    let mut runtime = Runtime::start_configured(
        "drain-kill",
        1,
        |text| {
            text.replace("drain_timeout_ms = 0", "drain_timeout_ms = 100")
                .replace("kill_timeout_ms = 1000", "kill_timeout_ms = 150")
        },
        None,
    );
    let (old_client, original) = runtime.wait_client_generation(1);
    send_signal(original.pid, libc::SIGSTOP);
    wait_stopped(original.pid);
    runtime.write_config(1);
    runtime.signal("reload");
    let current = runtime.wait_generation(2);
    runtime.wait_log(&format!("master: terminate slot={}", original.slot));
    // SIGTERM is pending on a stopped process; only escalation to SIGKILL can reap it.
    assert_signaled(runtime.wait_reaped(original.pid), libc::SIGKILL);
    runtime.wait_children(vec![current.pid]);
    runtime.assert_no_restart(original.slot);
    assert_eq!(runtime.wait_generation(2).pid, current.pid);
    drop(old_client);
    runtime.stop();
}

#[test]
fn repeated_worker_crashes_exhaust_retry_budget_until_reload() {
    let mut runtime = Runtime::start_configured(
        "retry-limit",
        1,
        |text| text.replace("max_retries = 5", "max_retries = 2"),
        None,
    );
    let mut worker = runtime.wait_generation(1);
    let slot = worker.slot;
    for _ in 0..2 {
        let previous = worker.pid;
        send_signal(previous, libc::SIGKILL);
        assert_signaled(runtime.wait_reaped(previous), libc::SIGKILL);
        worker = poll("worker replacement within retry budget", || {
            let reply = Client::connect(runtime.address)
                .ok()?
                .request("retry")
                .ok()?;
            (reply.pid != previous && reply.generation == 1 && reply.slot == slot).then_some(reply)
        });
    }
    send_signal(worker.pid, libc::SIGKILL);
    assert_signaled(runtime.wait_reaped(worker.pid), libc::SIGKILL);
    runtime.wait_log(&format!(
        "master: restart limit exhausted slot={slot} generation=1"
    ));
    runtime.wait_children(vec![]);
    runtime.master.assert_running();
    let logs = runtime.master.logs();
    assert_eq!(logs.matches("master: spawned generation=1 ").count(), 3);
    assert_eq!(
        logs.matches(&format!("master: restart scheduled slot={slot} "))
            .count(),
        2
    );
    runtime.write_config(1);
    runtime.signal("reload");
    assert_eq!(runtime.wait_generation(2).slot, slot);
    runtime.stop();
}

#[test]
fn inherited_and_control_updated_peer_metadata_tracks_respawn_and_generations() {
    let mut runtime = Runtime::start_configured(
        "peer-updates",
        2,
        |text| {
            text.replace("backoff_ms = 25", "backoff_ms = 500")
                .replace("max_backoff_ms = 100", "max_backoff_ms = 500")
        },
        None,
    );
    let (mut observer, observer_info) = runtime.wait_client_generation(1);
    wait_peer_count(&mut observer, 1);
    // Stop one known accepter to deterministically connect to the other worker.
    send_signal(observer_info.pid, libc::SIGSTOP);
    wait_stopped(observer_info.pid);
    let (mut victim, victim_info) = runtime.wait_client_generation(1);
    assert_ne!(victim_info.pid, observer_info.pid);
    send_signal(observer_info.pid, libc::SIGCONT);
    // The earlier fork receives metadata-only AddPeer; the later fork inherits
    // a PeerInfo snapshot. Neither path gives a worker another control endpoint.
    wait_peer_count(&mut victim, 1);
    wait_peer_count(&mut observer, 1);
    assert_private_worker_control_sockets(&runtime, &[observer_info.pid, victim_info.pid]);
    send_signal(victim_info.pid, libc::SIGKILL);
    assert_signaled(runtime.wait_reaped(victim_info.pid), libc::SIGKILL);
    drop(victim);
    wait_peer_count(&mut observer, 0);
    send_signal(observer_info.pid, libc::SIGSTOP);
    wait_stopped(observer_info.pid);
    let (mut replacement, replacement_info) = runtime.wait_client_generation(1);
    assert_ne!(replacement_info.pid, observer_info.pid);
    assert_ne!(replacement_info.pid, victim_info.pid);
    assert_eq!(replacement_info.slot, victim_info.slot);
    send_signal(observer_info.pid, libc::SIGCONT);
    wait_peer_count(&mut observer, 1);
    wait_peer_count(&mut replacement, 1);
    assert_private_worker_control_sockets(&runtime, &[observer_info.pid, replacement_info.pid]);
    runtime.write_config(1);
    runtime.signal("reload");
    let (mut current, current_info) = runtime.wait_client_generation(2);
    wait_peer_count(&mut current, 2);
    wait_peer_count(&mut observer, 2);
    wait_peer_count(&mut replacement, 2);
    assert_private_worker_control_sockets(
        &runtime,
        &[observer_info.pid, replacement_info.pid, current_info.pid],
    );
    drop(observer);
    drop(replacement);
    runtime.wait_children(vec![current_info.pid]);
    wait_peer_count(&mut current, 0);
    assert_private_worker_control_sockets(&runtime, &[current_info.pid]);
    drop(current);
    runtime.stop();
}

#[test]
fn workers_keep_only_their_own_control_socket_not_peer_master_ends() {
    let mut runtime = Runtime::start("peer-control-fds", 4);
    // Active-generation acknowledgement proves every child finished its fork
    // cleanup; inspect all workers, without accept scheduling or fixed sleeps.
    let workers = runtime.children();
    assert_eq!(workers.len(), 4);
    assert_private_worker_control_sockets(&runtime, &workers);
    runtime.stop();
}

#[test]
fn callback_connection_capacity_drops_overflow_without_worker_failure() {
    let mut runtime = Runtime::start_configured(
        "callback-capacity",
        1,
        |text| text.replace("max_connections = 128", "max_connections = 1"),
        None,
    );
    let (mut held, original) = runtime.wait_client_generation(1);
    let mut overflow = runtime.connect();
    let error = overflow
        .request("capacity overflow")
        .expect_err("overflow connection was retained");
    assert!(
        matches!(
            error.kind(),
            io::ErrorKind::UnexpectedEof
                | io::ErrorKind::ConnectionReset
                | io::ErrorKind::ConnectionAborted
                | io::ErrorKind::BrokenPipe
        ),
        "overflow was not promptly dropped: {error}"
    );
    assert_eq!(
        held.request("existing client remains healthy").unwrap().pid,
        original.pid
    );
    runtime.wait_children(vec![original.pid]);
    assert!(!runtime.master.logs().contains("master: restart scheduled"));
    drop(overflow);
    drop(held);
    assert_eq!(runtime.wait_generation(1).pid, original.pid);
    runtime.stop();
}

#[test]
fn demo_declares_listener_metadata_without_direct_socket_operations() {
    // Regression guard for this independent business module. The core
    // owns all listening handles; callbacks receive only AcceptedConnection.
    let demo = include_str!("../modules/echo/src/lib.rs");
    for forbidden in [
        "TcpListener",
        "TcpStream",
        ".accept(",
        "::bind(",
        "::connect(",
        "from_raw_fd",
    ] {
        assert!(
            !demo.contains(forbidden),
            "business module contains {forbidden}"
        );
    }
}

#[test]
fn published_startup_pid_has_control_signals_blocked_and_queues_cli_reload() {
    let directory = TempDirectory::new("startup-pid-signals");
    let reservation = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = reservation.local_addr().unwrap();
    // Ordinary, distinct files make logger preparation nontrivial without
    // FIFOs, injected hooks, or exceeding a typical CI RLIMIT_NOFILE of 1024.
    let files: Vec<_> = (0..128)
        .map(|index| format!("file:startup-{index}.log"))
        .collect();
    let mut info = vec!["console"];
    info.extend(files.iter().map(String::as_str));
    let routes = logging_config("{message}", [&[], &[], &info, &["console"], &["console"]]);
    fs::write(directory.0.join("maia.toml"), config(address, 1) + &routes).unwrap();
    drop(reservation);
    let master = ManagedChild::spawn(&directory.0, "master", &["run"]);
    let mut runtime = Runtime {
        master,
        directory,
        address,
    };
    // Do not use spawn_configured's 20ms PID poll or wait for an active worker:
    // freeze the RAII-owned master as soon as its full PID has been published.
    let deadline = Instant::now() + WAIT;
    loop {
        if let Ok(text) = fs::read_to_string(runtime.pidfile()) {
            // writeln! may publish the digits before its final newline.
            if text.ends_with('\n') {
                assert_eq!(text.trim().parse::<i32>().unwrap(), runtime.master.id());
                send_signal(runtime.master.id(), libc::SIGSTOP);
                break;
            }
        }
        runtime.master.assert_running();
        assert!(
            Instant::now() < deadline,
            "timed out waiting for startup PID publication"
        );
        thread::yield_now();
    }
    // ManagedChild kills the dedicated process group even if an assertion
    // panics while SIGSTOP is in effect, including any already-forked workers.
    wait_stopped(runtime.master.id());
    let status_path = format!("/proc/{}/status", runtime.master.id());
    let signal_mask = |status: &str, name: &str| {
        let hex = status
            .lines()
            .find_map(|line| line.strip_prefix(name))
            .unwrap()
            .trim();
        u64::from_str_radix(hex, 16).unwrap()
    };
    let status = fs::read_to_string(&status_path).unwrap();
    let blocked = signal_mask(&status, "SigBlk:");
    for signal in [
        libc::SIGHUP,
        libc::SIGUSR1,
        libc::SIGQUIT,
        libc::SIGTERM,
        libc::SIGINT,
        libc::SIGCHLD,
    ] {
        assert_ne!(
            blocked & (1_u64 << (signal - 1)),
            0,
            "signal {signal} unblocked after PID publication:\n{status}"
        );
    }
    // The real control CLI must succeed before the stopped master can receive
    // the HUP through signalfd. Inspect the kernel pending mask as a handshake.
    runtime.signal("reload");
    let status = fs::read_to_string(&status_path).unwrap();
    let pending = signal_mask(&status, "SigPnd:") | signal_mask(&status, "ShdPnd:");
    assert_ne!(
        pending & (1_u64 << (libc::SIGHUP - 1)),
        0,
        "CLI reload did not queue SIGHUP:\n{status}"
    );
    send_signal(runtime.master.id(), libc::SIGCONT);
    // A fast machine may already have activated generation 1 before SIGSTOP.
    // Both normal reload and rejection of a still-pending startup are valid;
    // never require catching one particular logger-preparation instruction.
    let generation = poll("queued startup reload handled", || {
        runtime.master.assert_running();
        let logs = runtime.master.logs();
        if logs.contains("master: starting generation=2") {
            Some(2)
        } else if logs.contains("master: reload rejected: stop/start in progress") {
            Some(1)
        } else {
            None
        }
    });
    let active = runtime.wait_generation(generation);
    runtime.wait_children(vec![active.pid]);
    assert!(runtime.directory.0.join("startup-127.log").is_file());
    runtime.stop();
}

#[test]
fn startup_rejects_pid_config_inode_collisions_without_modifying_config() {
    for case in ["same", "dotted", "absolute", "hard", "config-symlink"] {
        let directory = TempDirectory::new(&format!("pid-config-{case}"));
        let config_path = directory.0.join("maia.toml");
        let pid_path = match case {
            "same" | "config-symlink" => "maia.toml".to_owned(),
            "dotted" => "./maia.toml".to_owned(),
            "absolute" => config_path.to_str().unwrap().to_owned(),
            "hard" => "maia.hard".to_owned(),
            _ => unreachable!(),
        };
        let original = format!(
            "[process]\nworkers = 1\nlisten = []\npid_file = {}\n",
            toml::Value::String(pid_path)
        );
        fs::write(&config_path, &original).unwrap();
        if case == "hard" {
            fs::hard_link(&config_path, directory.0.join("maia.hard")).unwrap();
        }
        let entry = if case == "config-symlink" {
            std::os::unix::fs::symlink("maia.toml", directory.0.join("entry.toml")).unwrap();
            "entry.toml"
        } else {
            "maia.toml"
        };
        let mut master = ManagedChild::spawn(&directory.0, "master", &["run", "-c", entry]);
        assert!(!master.wait().success(), "{case}: {}", master.logs());
        assert!(
            master
                .logs()
                .contains("PID file must not refer to the configuration file"),
            "{case}: {}",
            master.logs()
        );
        assert_eq!(
            fs::read_to_string(&config_path).unwrap(),
            original,
            "{case}"
        );
        assert!(!aeg_maia::process::is_master_running(&config_path));
    }
}

#[test]
fn startup_rejects_pid_log_aliases_before_overwriting_existing_log() {
    let directory = TempDirectory::new("pid-log-alias");
    let log = directory.0.join("events.log");
    let original = "existing log contents\n";
    fs::write(&log, original).unwrap();
    fs::hard_link(&log, directory.0.join("aeg-maia.pid")).unwrap();
    fs::write(
        directory.0.join("maia.toml"),
        "[process]\nlisten = []\n[logging]\ndirectory = '.'\n[logging.outputs]\ninfo = ['file:events.log']",
    )
    .unwrap();
    let mut child = ManagedChild::spawn(&directory.0, "master", &["run", "-c", "maia.toml"]);
    assert!(!child.wait().success(), "{}", child.logs());
    assert!(child.logs().contains("must not refer to the PID file"));
    assert_eq!(fs::read_to_string(log).unwrap(), original);
}

#[test]
fn nested_includes_are_protected_from_pid_and_log_writes() {
    for pid in [true, false] {
        let directory = TempDirectory::new("include-collision");
        fs::write(
            directory.0.join("process.toml"),
            "listen = []\n[restart]\ninclude = 'restart.toml'\n",
        )
        .unwrap();
        let source = directory.0.join("restart.toml");
        let original = "max_retries = 1\n";
        fs::write(&source, original).unwrap();
        fs::hard_link(&source, directory.0.join("alias")).unwrap();
        let output = if pid {
            "pid_file = 'alias'"
        } else {
            "[logging]\ndirectory = '.'\n[logging.outputs]\ninfo = ['file:alias']"
        };
        fs::write(
            directory.0.join("maia.toml"),
            format!("[process]\ninclude = 'process.toml'\n{output}"),
        )
        .unwrap();
        let mut child = ManagedChild::spawn(&directory.0, "master", &["run", "-c", "maia.toml"]);
        assert!(!child.wait().success(), "{}", child.logs());
        assert!(
            child
                .logs()
                .contains("must not refer to the configuration file"),
            "{}",
            child.logs()
        );
        assert_eq!(fs::read_to_string(&source).unwrap(), original);
    }
}

#[test]
fn reload_rejects_a_log_alias_of_a_new_nested_include_and_keeps_serving() {
    let mut runtime = Runtime::start("include-reload-collision", 1);
    let (mut held, active) = runtime.wait_client_generation(1);
    let source = runtime.directory.0.join("outputs.toml");
    let log = runtime.directory.0.join("candidate.log");
    let original = "info = ['console', 'file:candidate.log']\n";
    fs::write(&source, original).unwrap();
    fs::hard_link(&source, &log).unwrap();
    fs::write(
        runtime.directory.0.join("logging.toml"),
        "directory = '.'\n[outputs]\ninclude = 'outputs.toml'\n",
    )
    .unwrap();
    runtime.write_text(config(runtime.address, 1) + "[logging]\ninclude = 'logging.toml'\n");
    runtime.signal("reload");
    runtime
        .wait_log("master: reload rejected: logging file must not refer to the configuration file");
    assert_eq!(held.request("still active").unwrap().pid, active.pid);
    assert_eq!(runtime.wait_generation(1).pid, active.pid);
    assert_eq!(fs::read_to_string(&source).unwrap(), original);
    drop(held);

    // Removing just the hard link makes the same candidate usable.
    fs::remove_file(log).unwrap();
    runtime.signal("reload");
    runtime.wait_generation(2);
    runtime.stop();
    assert_eq!(fs::read_to_string(source).unwrap(), original);
}

#[test]
fn check_validates_module_listener_conflicts_without_opening_sockets() {
    let directory = TempDirectory::new("listener-check");
    let primary = TcpListener::bind("127.0.0.1:0").unwrap();
    let secondary = TcpListener::bind("127.0.0.1:0").unwrap();
    let first_address = primary.local_addr().unwrap();
    let second_address = secondary.local_addr().unwrap();
    let path = directory.0.join("maia.toml");
    let valid = format!(
        "{}[modules.echo_secondary]\nlisten = [\"{second_address}\"]\n",
        config(first_address, 2)
    );
    fs::write(&path, &valid).unwrap();
    // Both addresses are occupied. A pure metadata check must still succeed.
    let mut check = ManagedChild::spawn(&directory.0, "valid", &["check"]);
    assert!(check.wait().success(), "{}", check.logs());
    assert!(!directory.0.join("aeg-maia.pid").exists());

    fs::write(
        &path,
        valid.replace(&second_address.to_string(), &first_address.to_string()),
    )
    .unwrap();
    let mut conflict = ManagedChild::spawn(&directory.0, "conflict", &["check"]);
    assert!(
        !conflict.wait().success(),
        "duplicate module listener was accepted"
    );
    assert!(
        conflict.logs().contains(&first_address.to_string()),
        "{}",
        conflict.logs()
    );
    assert!(!directory.0.join("aeg-maia.pid").exists());
}

#[test]
fn two_workers_route_concurrent_modules_and_preserve_old_connections_when_routes_swap() {
    let reservation = TcpListener::bind("127.0.0.1:0").unwrap();
    let secondary_address = reservation.local_addr().unwrap();
    let mut runtime = Runtime::start_configured(
        "module-routes",
        2,
        |mut text| {
            text.push_str(&format!(
                "[modules.echo_secondary]\nlisten = [\"{secondary_address}\"]\n"
            ));
            drop(reservation);
            text
        },
        None,
    );
    let initial_workers = runtime.children();
    assert_eq!(initial_workers.len(), 2);
    let barrier = Arc::new(Barrier::new(33));
    let mut requests = Vec::new();
    for index in 0..32 {
        let address = if index % 2 == 0 {
            runtime.address
        } else {
            secondary_address
        };
        let expected_module = if index % 2 == 0 {
            "echo"
        } else {
            "echo_secondary"
        };
        let barrier = Arc::clone(&barrier);
        requests.push(thread::spawn(move || {
            barrier.wait();
            let mut client = Client::connect(address).unwrap();
            let reply = client.request(&format!("concurrent-{index}")).unwrap();
            assert_eq!(reply.module, expected_module);
            assert_eq!(reply.listener, "tcp-0");
            assert_eq!(reply.generation, 1);
            reply.pid
        }));
    }
    barrier.wait();
    for request in requests {
        assert!(initial_workers.contains(&request.join().unwrap()));
    }
    runtime.wait_children(initial_workers.clone());
    let mut primary_old = runtime.connect();
    let original_primary = primary_old.request("primary before swap").unwrap();
    let mut secondary_old = Client::connect(secondary_address).unwrap();
    let original_secondary = secondary_old.request("secondary before swap").unwrap();
    assert_eq!(original_primary.module, "echo");
    assert_eq!(original_secondary.module, "echo_secondary");
    assert!(original_primary.module_shared > 0);
    assert!(original_secondary.module_shared > 0);

    // Keep the listening addresses and raw sockets, but reverse their business
    // owners in the new generation. process.listen remains just the demo default.
    let mut swapped = config(runtime.address, 2);
    swapped.push_str(&format!(
        "listen = [\"{secondary_address}\"]\n[modules.echo_secondary]\nlisten = [\"{}\"]\n",
        runtime.address
    ));
    runtime.write_text(swapped);
    runtime.signal("reload");
    let promoted = runtime.wait_generation(2);
    assert_eq!(promoted.module, "echo_secondary");
    assert!(
        promoted.module_shared > original_secondary.module_shared,
        "secondary stats reset on reload"
    );
    // Promotion queues Quit to the old workers; allow those control messages
    // to arrive before insisting this second address belongs to generation 2.
    let (secondary_new, swapped_reply) = poll("new generation on second module address", || {
        let mut client = Client::connect(secondary_address).ok()?;
        let reply = client.request("secondary address new owner").ok()?;
        (reply.generation == 2).then_some((client, reply))
    });
    assert_eq!(swapped_reply.module, "echo");
    assert_eq!(swapped_reply.listener, "tcp-0");
    assert_eq!(swapped_reply.generation, 2);
    assert!(
        swapped_reply.module_shared > original_primary.module_shared,
        "primary stats reset on reload"
    );
    assert!(!initial_workers.contains(&swapped_reply.pid));

    for (client, original) in [
        (&mut primary_old, &original_primary),
        (&mut secondary_old, &original_secondary),
    ] {
        let draining = client.request("old route still drains").unwrap();
        assert_eq!(draining.generation, 1);
        assert_eq!(draining.pid, original.pid);
        assert_eq!(draining.module, original.module);
        assert!(draining.shared > original.shared);
    }
    drop(primary_old);
    drop(secondary_old);
    poll("old module routes drained and reaped", || {
        initial_workers
            .iter()
            .all(|pid| !runtime.children().contains(pid))
            .then_some(())
    });
    let mut after_drain = runtime.connect();
    assert_eq!(
        after_drain.request("swapped route remains").unwrap().module,
        "echo_secondary"
    );
    drop(after_drain);
    drop(secondary_new);
    runtime.stop();
}

#[test]
fn removed_listener_closes_before_old_connections_drain_and_stop_still_drains() {
    let mut runtime = Runtime::start("retired-listener", 1);
    let old_address = runtime.address;
    let (mut old_client, original) = runtime.wait_client_generation(1);
    let reservation = TcpListener::bind("127.0.0.1:0").unwrap();
    let new_address = reservation.local_addr().unwrap();
    assert_ne!(old_address, new_address);
    runtime.write_text(config(new_address, 1));
    drop(reservation);
    runtime.signal("reload");
    runtime.address = new_address;
    let (mut current_client, current) = runtime.wait_client_generation(2);
    assert_ne!(current.pid, original.pid);
    runtime.wait_log("master: quiesced generation=1");

    // A retained listening fd would complete this handshake into a backlog
    // which no draining worker accepts: an apparent connection, then a black
    // hole. The old business stream must not keep that listening socket alive.
    poll(
        "removed address rejects new connections while its old stream is alive",
        || {
            runtime.master.assert_running();
            match TcpStream::connect_timeout(&old_address, Duration::from_millis(200)) {
                Err(error) if error.kind() == io::ErrorKind::ConnectionRefused => Some(()),
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
                    ) =>
                {
                    None
                }
                Ok(stream) => {
                    drop(stream);
                    None
                }
                Err(error) => panic!("unexpected retired-listener connect failure: {error}"),
            }
        },
    );
    let draining = old_client
        .request("old stream after its listener was removed")
        .unwrap();
    assert_eq!(draining.generation, 1);
    assert_eq!(draining.pid, original.pid);
    assert_eq!(draining.module, "echo");
    let active = current_client
        .request("new address remains active")
        .unwrap();
    assert_eq!(active.generation, 2);
    assert_eq!(active.pid, current.pid);
    assert_eq!(active.module, "echo");

    runtime.signal("stop");
    runtime.wait_log("master: quiesced generation=2");
    runtime.master.assert_running();
    assert_eq!(
        old_client
            .request("old stream after graceful stop")
            .unwrap()
            .pid,
        original.pid
    );
    assert_eq!(
        current_client
            .request("new stream after graceful stop")
            .unwrap()
            .pid,
        current.pid
    );
    drop(old_client);
    let old_status = runtime.wait_reaped(original.pid);
    assert!(libc::WIFEXITED(old_status));
    assert_eq!(libc::WEXITSTATUS(old_status), 0);
    runtime.wait_children(vec![current.pid]);
    runtime.master.assert_running();
    assert_eq!(
        current_client
            .request("last stream continues draining")
            .unwrap()
            .generation,
        2
    );
    drop(current_client);
    assert!(runtime.master.wait().success(), "{}", runtime.master.logs());
    let logs = runtime.master.logs();
    assert!(!logs.contains("master: channel failure"), "{logs}");
    assert!(!aeg_maia::process::is_master_running(&runtime.pidfile()));
}

#[test]
fn forty_eight_workers_start_under_a_1024_descriptor_limit() {
    let mut runtime = Runtime::start_configured(
        "fd-budget",
        48,
        |text| text.replace("startup_timeout_ms = 3000", "startup_timeout_ms = 15000"),
        Some(1024),
    );
    poll("all forty-eight workers", || {
        (runtime.children().len() == 48).then_some(())
    });
    let (mut client, _) = runtime.wait_client_generation(1);
    wait_peer_count(&mut client, 47);
    let limits = fs::read_to_string(format!("/proc/{}/limits", runtime.master.id())).unwrap();
    let nofile = limits
        .lines()
        .find(|line| line.starts_with("Max open files"))
        .unwrap();
    assert!(
        nofile
            .split_whitespace()
            .skip(3)
            .take(2)
            .all(|value| value == "1024"),
        "{nofile}"
    );
    drop(client);
    runtime.stop();
    let logs = runtime.master.logs();
    assert!(!logs.contains("master: channel failure"), "{logs}");
    assert_eq!(
        logs.lines()
            .filter(|line| line.contains("master: reaped ") && line.contains(" status=0"))
            .count(),
        48,
        "{logs}"
    );
}

// All five routes are exact matches, not a severity threshold. JSON strings and
// string arrays are also TOML-compatible here and keep the test fixtures readable.
fn logging_config(format: &str, outputs: [&[&str]; 5]) -> String {
    // Existing fixtures intentionally keep log files in their private startup CWD.
    logging_config_with_directory(Some("."), format, outputs)
}

fn logging_config_with_directory(
    directory: Option<&str>,
    format: &str,
    outputs: [&[&str]; 5],
) -> String {
    let mut text = "\n[logging]\n".to_owned();
    if let Some(directory) = directory {
        text.push_str(&format!(
            "directory = {}\n",
            serde_json::to_string(directory).unwrap(),
        ));
    }
    text.push_str(&format!(
        "format = {}\n[logging.outputs]\n",
        serde_json::to_string(format).unwrap(),
    ));
    for (level, sinks) in ["trace", "debug", "info", "warn", "error"]
        .into_iter()
        .zip(outputs)
    {
        text.push_str(&format!(
            "{level} = {}\n",
            serde_json::to_string(sinks).unwrap()
        ));
    }
    text
}

// Set only the executed child's OS-temp environment, never the parallel test process.
// Keep the config under a different directory so relative logging.directory is
// proven to resolve against startup CWD, rather than the TOML's parent.
fn logging_runtime_with_os_temp(label: &str, routes: &str, os_temp: &Path) -> Runtime {
    let directory = TempDirectory::new(label);
    let reservation = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = reservation.local_addr().unwrap();
    fs::create_dir(directory.0.join("config")).unwrap();
    fs::write(
        directory.0.join("config/maia.toml"),
        config(address, 1) + routes,
    )
    .unwrap();
    drop(reservation);
    let master = ManagedChild::spawn_configured(
        &directory.0,
        "master",
        &["run", "-c", "config/maia.toml"],
        None,
        &[("TMPDIR", os_temp), ("TMP", os_temp), ("TEMP", os_temp)],
    );
    let mut runtime = Runtime {
        master,
        directory,
        address,
    };
    runtime.wait_response_generation(1);
    runtime
}

#[test]
fn logging_default_directory_uses_child_os_temp_and_creates_nested_parents() {
    let private_temp = TempDirectory::new("logging-default-os-temp");
    let os_temp = private_temp.0.join("system-temp");
    fs::create_dir(&os_temp).unwrap();
    let path = os_temp.join("maia/nested/startup/app.log");
    assert!(!os_temp.join("maia").exists());
    let routes = logging_config_with_directory(
        None,
        "{level}|{role}|{message}",
        [&[], &[], &["file:nested/startup/app.log"], &[], &[]],
    );
    assert!(!routes.contains("directory ="));
    let mut runtime = logging_runtime_with_os_temp("logging-default-directory", &routes, &os_temp);
    // The worker writer and the master can append in either order.
    runtime.wait_file_log(path.to_str().unwrap(), "master: active generation=1");
    runtime.wait_file_log(path.to_str().unwrap(), "INFO|worker|module started");
    assert!(path.parent().unwrap().is_dir());
    assert!(!runtime.directory.0.join("nested").exists());
    assert!(!runtime.directory.0.join("maia").exists());
    assert!(!runtime.directory.0.join("config/nested").exists());
    runtime.stop();
    assert!(
        runtime
            .file_logs(path.to_str().unwrap())
            .contains("module stopped")
    );
    assert!(runtime.master.logs().is_empty());
}

#[test]
fn logging_explicit_directory_overrides_os_temp_and_is_relative_to_startup_cwd() {
    let private_temp = TempDirectory::new("logging-explicit-os-temp");
    let os_temp = private_temp.0.join("system-temp");
    fs::create_dir(&os_temp).unwrap();
    let routes = logging_config_with_directory(
        Some("configured/logs"),
        "{level}|{role}|{message}",
        [&[], &[], &["file:nested/app.log"], &[], &[]],
    );
    let mut runtime = logging_runtime_with_os_temp("logging-explicit-directory", &routes, &os_temp);
    runtime.wait_file_log(
        "configured/logs/nested/app.log",
        "master: active generation=1",
    );
    assert!(runtime.directory.0.join("configured/logs/nested").is_dir());
    assert!(!runtime.directory.0.join("config/configured").exists());
    assert!(!runtime.directory.0.join("nested").exists());
    assert!(!os_temp.join("maia").exists());
    runtime.stop();
    assert!(runtime.master.logs().is_empty());
}

#[test]
fn logging_absolute_file_ignores_directory_and_creates_its_own_parents() {
    let private_temp = TempDirectory::new("logging-absolute-os-temp");
    let os_temp = private_temp.0.join("system-temp");
    fs::create_dir(&os_temp).unwrap();
    let path = private_temp.0.join("absolute/nested/app.log");
    assert!(path.is_absolute());
    assert!(!path.parent().unwrap().exists());
    let sink = format!("file:{}", path.display());
    let routes = logging_config_with_directory(
        Some("unused/logging/directory"),
        "{level}|{role}|{message}",
        [&[], &[], &[sink.as_str()], &[], &[]],
    );
    let mut runtime = logging_runtime_with_os_temp("logging-absolute-file", &routes, &os_temp);
    runtime.wait_file_log(path.to_str().unwrap(), "master: active generation=1");
    assert!(path.parent().unwrap().is_dir());
    assert!(!runtime.directory.0.join("unused").exists());
    assert!(!os_temp.join("maia").exists());
    runtime.stop();
    assert!(runtime.master.logs().is_empty());
}

#[test]
fn logging_console_does_not_create_configured_directory() {
    let routes = logging_config_with_directory(
        Some("unused/console/nested"),
        "{level}|{role}|{message}",
        [&[], &[], &["console"], &["console"], &["console"]],
    );
    let mut runtime = Runtime::start_logged("logging-console-directory", 1, |text| text + &routes);
    runtime.wait_log("master: active generation=1");
    assert!(!runtime.directory.0.join("unused").exists());
    runtime.stop();
    let stderr = fs::read_to_string(&runtime.master.log).unwrap();
    assert!(stderr.contains("INFO|worker|module started"));
    assert!(stderr.contains("INFO|worker|module stopped"));
    assert!(
        fs::read_to_string(&runtime.master.stdout)
            .unwrap()
            .is_empty()
    );
    assert!(!runtime.directory.0.join("unused").exists());
}

#[test]
fn logging_formats_worker_context_and_routes_exact_levels_with_tee() {
    const FORMAT: &str = "{{record}}|{timestamp}|{unix_ms}|{level:<5}|{pid}|{role:^8}|{generation:>3}|{slot:>3}|{target:<16}|{message}";
    let routes = logging_config(
        FORMAT,
        [
            &["null"],
            &["console"],
            &["file:info.log", "file:tee.log"],
            &["file:warn.log"],
            &[],
        ],
    );
    let mut runtime = Runtime::start_logged("logging-routes", 1, |text| {
        text.replace("max_connections = 128", "max_connections = 1") + &routes
    });
    runtime.wait_file_log("info.log", "master: active generation=1");
    let (mut held, reply) = runtime.wait_response_generation(1);
    let info = runtime.wait_file_log("info.log", "module started");
    let fields: Vec<_> = info
        .lines()
        .find_map(|line| {
            let fields: Vec<_> = line.split('|').collect();
            (fields.len() == 10 && fields[8].trim() == "echo" && fields[9] == "module started")
                .then_some(fields)
        })
        .expect("module start must use configured file logger");
    assert_eq!(fields[0], "{record}");
    let timestamp = fields[1];
    assert_eq!(
        timestamp.len(),
        24,
        "UTC timestamp with milliseconds: {timestamp}"
    );
    for (index, expected) in [
        (4, '-'),
        (7, '-'),
        (10, 'T'),
        (13, ':'),
        (16, ':'),
        (19, '.'),
        (23, 'Z'),
    ] {
        assert_eq!(timestamp.as_bytes()[index], expected as u8);
    }
    assert!(timestamp.bytes().enumerate().all(|(index, value)| {
        [4, 7, 10, 13, 16, 19, 23].contains(&index) || value.is_ascii_digit()
    }));
    let unix_ms = fields[2].parse::<u64>().unwrap();
    let now_ms = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    assert!(unix_ms.abs_diff(now_ms) < 60_000);
    assert_eq!(fields[3], "INFO ");
    assert_eq!(
        fields[4].parse::<i32>().unwrap(),
        reply.pid,
        "pid must be evaluated after fork"
    );
    assert_ne!(reply.pid, runtime.master.id());
    assert_eq!(fields[5], " worker ");
    assert_eq!(fields[6], "  1");
    assert_eq!(fields[7], format!("{:>3}", reply.slot));
    assert_eq!(fields[8], format!("{:<16}", "echo"));
    let master_fields: Vec<_> = info
        .lines()
        .find(|line| line.ends_with("master: active generation=1"))
        .unwrap()
        .split('|')
        .collect();
    assert_eq!(
        master_fields[4].parse::<i32>().unwrap(),
        runtime.master.id()
    );
    assert_eq!(master_fields[5].trim(), "master");
    assert_eq!(master_fields[6], "  -");
    assert_eq!(master_fields[7], "  -");

    // A second stream exceeds the module's per-worker cap. Warn must not leak
    // into Info even though it is more severe, and the held stream stays live.
    let rejected = Client::connect(runtime.address)
        .unwrap()
        .request("overflow");
    assert!(rejected.is_err());
    runtime.wait_file_log("warn.log", "connection rejected: capacity reached");
    assert_eq!(
        held.request("capacity did not kill worker").unwrap().pid,
        reply.pid
    );
    drop(held);
    runtime.stop();
    let info = runtime.file_logs("info.log");
    let tee = runtime.file_logs("tee.log");
    let mut info_lines: Vec<_> = info.lines().collect();
    let mut tee_lines: Vec<_> = tee.lines().collect();
    info_lines.sort_unstable();
    tee_lines.sort_unstable();
    assert_eq!(
        info_lines, tee_lines,
        "both Info sinks receive every identical record; cross-process ordering is not promised"
    );
    assert!(
        info.lines()
            .all(|line| line.split('|').nth(3) == Some("INFO "))
    );
    let warn = runtime.file_logs("warn.log");
    assert!(
        warn.lines()
            .all(|line| line.split('|').nth(3) == Some("WARN "))
    );
    assert!(!warn.contains("module started"));
    let console = fs::read_to_string(&runtime.master.log).unwrap();
    assert!(console.contains("connection accepted listener=tcp-0"));
    assert!(
        console
            .lines()
            .all(|line| line.split('|').nth(3) == Some("DEBUG")),
        "{console}"
    );
    assert!(
        fs::read_to_string(&runtime.master.stdout)
            .unwrap()
            .is_empty(),
        "console is stderr, not stdout"
    );
    assert!(!runtime.directory.0.join("dev").exists());
    assert!(!runtime.directory.0.join("null").exists());
}

#[test]
fn logging_appends_and_keeps_multiworker_records_on_complete_lines() {
    const FORMAT: &str = "BEGIN|{level}|{pid}|{role}|{generation}|{slot}|{target}|{message}|END";
    let routes = logging_config(FORMAT, [&[], &[], &["file:workers.log"], &[], &[]]);
    let mut runtime = Runtime::start_logged("logging-append", 4, |text| text + &routes);
    runtime.wait_file_log("workers.log", "master: active generation=1");
    runtime.stop();
    let first = runtime.file_logs("workers.log");
    let starts = |logs: &str| -> Vec<(i32, usize)> {
        logs.lines()
            .filter_map(|line| {
                let fields: Vec<_> = line.split('|').collect();
                (fields.len() == 9 && fields[6] == "echo" && fields[7] == "module started")
                    .then(|| (fields[2].parse().unwrap(), fields[5].parse().unwrap()))
            })
            .collect()
    };
    let first_workers = starts(&first);
    assert_eq!(first_workers.len(), 4);
    let first_pids: std::collections::HashSet<_> =
        first_workers.iter().map(|(pid, _)| *pid).collect();
    let slots: std::collections::HashSet<_> = first_workers.iter().map(|(_, slot)| *slot).collect();
    assert_eq!(first_pids.len(), 4);
    assert_eq!(slots.len(), 4);
    // Reopening the relative file path must preserve the first run verbatim.
    runtime.master = ManagedChild::spawn(&runtime.directory.0, "master-again", &["run"]);
    runtime.wait_response_generation(1);
    poll("all workers in second appended run", || {
        (starts(&runtime.file_logs("workers.log")).len() == 8).then_some(())
    });
    runtime.stop();
    let appended = runtime.file_logs("workers.log");
    assert!(appended.starts_with(&first));
    assert!(appended.len() > first.len());
    assert!(appended.ends_with('\n'));
    for line in appended.lines() {
        let fields: Vec<_> = line.split('|').collect();
        assert_eq!(fields.len(), 9, "interleaved/partial record: {line}");
        assert_eq!(fields[0], "BEGIN");
        assert_eq!(fields[1], "INFO");
        assert!(fields[2].parse::<i32>().unwrap() > 0);
        assert!(["master", "worker"].contains(&fields[3]));
        assert!(!fields[6].is_empty());
        assert_eq!(fields[8], "END");
        assert_eq!(line.matches("BEGIN|").count(), 1);
    }
    assert!(
        runtime.master.logs().is_empty(),
        "file-only logs must not fall back to stderr"
    );
}

fn logging_runtime(label: &str, workers: usize, extra: &str) -> Runtime {
    let file = &["file:app.log"][..];
    let routes = logging_config(
        "{pid}|{role}|{generation}|{message}",
        [&[], file, file, &["console"], &["console"]],
    );
    Runtime::start_logged(label, workers, |text| text + &routes + extra)
}

#[test]
fn logging_reopen_switches_master_and_workers_without_loading_changed_config() {
    let mut runtime = logging_runtime("logging-reopen", 2, "");
    runtime.wait_file_log("app.log", "master: active generation=1");
    let (mut held, before) = runtime.wait_response_generation(1);
    let workers = runtime.children();
    assert_eq!(workers.len(), 2);

    let active = fs::canonicalize(runtime.directory.0.join("app.log")).unwrap();
    let archived = active.with_file_name("app.log.external");
    fs::rename(&active, &archived).unwrap();
    runtime.write_text("this is not valid TOML".into());
    runtime.signal("reopen");
    // Control delivery is asynchronous. Check every process, including the
    // worker that did not serve the held connection, before issuing new work.
    poll("reopened master and worker file descriptors", || {
        workers
            .iter()
            .copied()
            .chain([runtime.master.id()])
            .all(|pid| {
                let files = open_fd_paths(pid);
                files.contains(&active) && !files.contains(&archived)
            })
            .then_some(())
    });
    runtime.wait_file_log("app.log", "master: reopened 1 log file");
    let snapshot = fs::read(&archived).unwrap();
    assert_eq!(held.request("still connected").unwrap().pid, before.pid);
    let next = runtime.connect().request("after reopen").unwrap();
    assert_eq!(next.generation, 1);
    runtime.wait_file_log(
        "app.log",
        &format!("{}|worker|1|connection accepted", next.pid),
    );
    runtime.wait_children(workers.clone());
    drop(held);
    runtime.stop();
    let logs = runtime.file_logs("app.log");
    for pid in workers {
        assert!(
            logs.contains(&format!("{pid}|worker|1|module stopped")),
            "{logs}"
        );
    }
    assert!(logs.contains("master: reaped generation=1"), "{logs}");
    assert_eq!(fs::read(archived).unwrap(), snapshot);
    assert!(!runtime.master.logs().contains("reload rejected"));
}

// Include stale /proc links ending in " (deleted)", temporary gzip files
// and any leaked duplicates of the current descriptor.
fn log_fds(pid: i32) -> Vec<PathBuf> {
    open_fd_paths(pid)
        .into_iter()
        .filter(|p| {
            p.file_name()
                .is_some_and(|n| n.as_encoded_bytes().starts_with(b"app.log"))
        })
        .collect()
}

#[test]
fn logging_reopen_retries_descriptor_exhaustion_without_leaking_files() {
    let mut runtime = logging_runtime("logging-reopen-retry", 2, "");
    runtime.wait_file_log("app.log", "master: active generation=1");
    let (mut held, worker) = runtime.wait_response_generation(1);
    let workers = runtime.children();
    let active = fs::canonicalize(runtime.directory.0.join("app.log")).unwrap();
    let external = active.with_file_name("app.log.external");

    // Limit only an existing worker. Its established connection and append
    // handle still work, but recvmsg cannot install the incoming SCM_RIGHTS.
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: valid writable storage and the PID of our running worker.
    assert_eq!(
        unsafe {
            libc::prlimit(
                worker.pid,
                libc::RLIMIT_NOFILE,
                std::ptr::null(),
                &mut limit,
            )
        },
        0
    );
    let set_limit = |new: libc::rlimit| {
        // SAFETY: only change the soft limit of that worker.
        assert_eq!(
            unsafe { libc::prlimit(worker.pid, libc::RLIMIT_NOFILE, &new, std::ptr::null_mut()) },
            0
        );
    };
    set_limit(libc::rlimit {
        rlim_cur: 0,
        ..limit
    });
    fs::rename(&active, &external).unwrap();
    runtime.signal("reopen");
    runtime.wait_log("could not install log index=0, retrying");
    assert!(open_fd_paths(worker.pid).contains(&external));
    assert_eq!(held.request("still serving").unwrap().pid, worker.pid);
    assert!(!runtime.file_logs("app.log").contains("master: reopened"));
    set_limit(limit);
    runtime.wait_file_log("app.log", "master: reopened 1 log file");

    for round in 0..16 {
        fs::rename(&active, active.with_file_name(format!("app.log.{round}"))).unwrap();
        runtime.signal("reopen");
        runtime.wait_file_log("app.log", "master: reopened 1 log file");
        for pid in workers.iter().copied().chain([runtime.master.id()]) {
            assert_eq!(
                log_fds(pid),
                std::slice::from_ref(&active),
                "pid={pid}, round={round}"
            );
        }
    }
    runtime.wait_children(workers);
    drop(held);
    runtime.stop();
}

#[test]
fn logging_reopen_waits_for_previous_master_drain_but_not_its_reaping() {
    let mut runtime = logging_runtime(
        "logging-reopen-upgrade",
        1,
        "[logging.rotation]\nmax_bytes = 65536\ncompress = true\n",
    );
    let (mut held, worker) = runtime.wait_response_generation(1);
    let next = ManagedChild::spawn(&runtime.directory.0, "next", &["-s", "upgrade"]);
    let mut previous = std::mem::replace(&mut runtime.master, next);
    let active = fs::canonicalize(runtime.directory.0.join("app.log")).unwrap();
    poll("upgrade commit", || {
        runtime.master.assert_running();
        let pid = fs::read_to_string(runtime.pidfile()).ok()?;
        (pid.trim().parse::<i32>().ok()? == runtime.master.id()
            && runtime
                .file_logs("app.log")
                .contains("master: binary upgrade committed"))
        .then_some(())
    });
    let external = active.with_file_name("app.log.external");
    fs::rename(&active, &external).unwrap();
    runtime.signal("reopen");
    poll("successor installs new descriptor", || {
        let children = runtime.children();
        (children.len() == 1 && log_fds(children[0]) == [active.clone()]).then_some(())
    });
    previous.assert_running();
    assert_eq!(held.request("draining").unwrap().pid, worker.pid);
    assert!(log_fds(worker.pid).contains(&external));
    assert!(!runtime.file_logs("app.log").contains("master: reopened"));

    drop(held);
    // Do not call wait() until the new master has observed exit and
    // successfully rotated. The old PID is still occupied in the meantime.
    runtime.wait_file_log("app.log", "master: reopened 1 log file");
    assert!(
        runtime
            .file_logs("app.log.external")
            .contains("module stopped")
    );
    OpenOptions::new()
        .append(true)
        .open(&active)
        .unwrap()
        .write_all(&[b'x'; 65536])
        .unwrap();
    let gzip = poll("rotation with unreaped predecessor", || {
        log_archives(&runtime).find(|p| p.extension().is_some_and(|ext| ext == "gz"))
    });
    assert!(read_gzip(&gzip).contains("master: reopened 1 log file"));
    assert!(previous.wait().success());
    runtime.stop();
}

#[test]
fn logging_reopen_refuses_pid_and_config_aliases_and_preserves_open_files() {
    let mut runtime = logging_runtime("logging-reopen-alias", 1, "");
    runtime.wait_file_log("app.log", "master: active generation=1");
    let worker = runtime.children()[0];
    let path = runtime.directory.0.join("app.log");
    fs::rename(&path, runtime.directory.0.join("prior.log")).unwrap();
    for input in [runtime.pidfile(), runtime.directory.0.join("maia.toml")] {
        let original = fs::read(&input).unwrap();
        fs::hard_link(&input, &path).unwrap();
        let offset = runtime.master.logs().len();
        runtime.signal("reopen");
        poll("reopen rejection", || {
            runtime
                .master
                .logs()
                .get(offset..)?
                .contains("reopen")
                .then_some(())
        });
        let count = || {
            runtime
                .file_logs("prior.log")
                .matches("connection accepted")
                .count()
        };
        let before = count();
        assert_eq!(
            runtime.connect().request("still logging").unwrap().pid,
            worker
        );
        poll("worker still appending to the previous log", || {
            (count() > before).then_some(())
        });
        assert_eq!(fs::read(input).unwrap(), original);
        fs::remove_file(&path).unwrap();
    }
    runtime.stop();
    assert!(
        runtime
            .file_logs("prior.log")
            .contains("master: reaped generation=1")
    );
}

fn log_archives(runtime: &Runtime) -> impl Iterator<Item = PathBuf> {
    fs::read_dir(&runtime.directory.0)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            path.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("app.log.maia-")
        })
}

fn read_gzip(path: &Path) -> String {
    use std::io::Read;
    let mut contents = String::new();
    flate2::read::GzDecoder::new(fs::File::open(path).unwrap())
        .read_to_string(&mut contents)
        .unwrap();
    contents
}

// A sparse file keeps the paced compressor busy for at least eight seconds
// at 64 KiB per 4 ms, without writing or decoding 128 MiB in the test.
fn start_slow_log_compression(runtime: &Runtime) -> (PathBuf, PathBuf) {
    const SIZE: u64 = 128 * 1024 * 1024;
    OpenOptions::new()
        .append(true)
        .open(runtime.directory.0.join("app.log"))
        .unwrap()
        .set_len(SIZE)
        .unwrap();
    poll("large archive being compressed", || {
        let part =
            log_archives(runtime).find(|p| p.extension().is_some_and(|ext| ext == "part"))?;
        let raw = part.with_extension("").with_extension("");
        (raw.metadata().ok()?.len() >= SIZE).then_some((raw, part))
    })
}

// Wait on the inode change and the actual worker descriptors. A full second
// allows plenty of scheduling slack but cannot hide waiting on the large gzip.
fn rotate_log_block(runtime: &Runtime, marker: u8) {
    use std::os::unix::fs::MetadataExt;

    let active = fs::canonicalize(runtime.directory.0.join("app.log")).unwrap();
    let workers = runtime.children();
    let mut current = OpenOptions::new().append(true).open(&active).unwrap();
    let before = current.metadata().unwrap().ino();
    current.write_all(&[marker; 4096]).unwrap();
    let start = Instant::now();
    poll("size rotation and worker file switch", || {
        if active.metadata().ok()?.ino() != before
            && workers
                .iter()
                .all(|&pid| log_fds(pid) == std::slice::from_ref(&active))
        {
            return Some(());
        }
        assert!(
            start.elapsed() < Duration::from_secs(1),
            "rotation blocked for marker {marker}"
        );
        None
    });
}

fn assert_log_block(path: &Path, marker: u8) {
    let bytes = if path.extension().is_some_and(|ext| ext == "gz") {
        read_gzip(path).into_bytes()
    } else {
        fs::read(path).unwrap()
    };
    // The asynchronous worker may also have flushed startup messages.
    let block = [marker; 4096];
    assert!(
        bytes.windows(block.len()).any(|w| w == block),
        "missing marker {marker} in {path:?}"
    );
}

#[test]
fn logging_rotation_keeps_switching_files_while_gzip_is_busy() {
    let mut runtime = logging_runtime(
        "logging-backlog",
        2,
        "[logging.rotation]\nmax_bytes = 4096\ncompress = true\n",
    );
    runtime.wait_file_log("app.log", "master: active generation=1");
    let (raw, part) = start_slow_log_compression(&runtime);
    for marker in b'1'..=b'3' {
        rotate_log_block(&runtime, marker);
        assert!(
            raw.exists() && part.exists(),
            "first gzip must still be in progress"
        );
    }
    // Interrupt the long compression. Every cut must be retained without
    // publishing an incomplete stream or leaving temporary files behind.
    runtime.stop();
    assert!(!part.exists());
    let mut archives: Vec<_> = log_archives(&runtime).collect();
    archives.sort();
    assert_eq!(archives.len(), 4, "{archives:?}");
    assert_eq!(archives[0], raw);
    for (path, marker) in archives[1..].iter().zip(b'1'..=b'3') {
        assert_log_block(path, marker);
    }
}

#[test]
fn logging_rotation_keep_expires_gzip_and_cancels_obsolete_compression() {
    let mut runtime = logging_runtime(
        "logging-keep-backlog",
        1,
        "[logging.rotation]\nmax_bytes = 4096\ncompress = true\nkeep = 2\n",
    );
    runtime.wait_file_log("app.log", "master: active generation=1");
    rotate_log_block(&runtime, b'a');
    let first = poll("initial complete gzip", || {
        log_archives(&runtime).find(|p| p.extension().is_some_and(|ext| ext == "gz"))
    });
    let (raw, part) = start_slow_log_compression(&runtime);

    // The in-progress archive counts as one cut. The previous gzip must
    // expire promptly even though its successor has barely started.
    rotate_log_block(&runtime, b'c');
    let start = Instant::now();
    poll("earlier gzip pruned during compression", || {
        assert!(
            raw.exists() && part.exists(),
            "second cut is still within keep"
        );
        if !first.exists() {
            return Some(());
        }
        assert!(
            start.elapsed() < Duration::from_secs(1),
            "retention blocked by gzip"
        );
        None
    });

    // Now the in-progress cut itself expires. Its output must never reappear.
    rotate_log_block(&runtime, b'd');
    let active = fs::canonicalize(runtime.directory.0.join("app.log")).unwrap();
    let start = Instant::now();
    poll("obsolete compressor and files released", || {
        if raw.exists() || part.exists() {
            assert!(
                start.elapsed() < Duration::from_secs(1),
                "expired gzip not cancelled"
            );
            return None;
        }
        let names: Vec<_> = log_archives(&runtime).collect();
        (names.len() == 2 && log_fds(runtime.master.id()) == std::slice::from_ref(&active))
            .then_some(())
    });
    runtime.stop();
    let mut archives: Vec<_> = log_archives(&runtime).collect();
    archives.sort();
    assert_eq!(archives.len(), 2, "{archives:?}");
    for (path, marker) in archives.iter().zip(b'c'..=b'd') {
        assert_log_block(path, marker);
    }
}

#[test]
fn logging_rotation_keep_preserves_a_live_writer_until_release() {
    use std::os::fd::AsRawFd;

    let mut runtime = logging_runtime(
        "logging-keep-writer",
        1,
        "[logging.rotation]\nmax_bytes = 4096\nkeep = 1\n",
    );
    runtime.wait_file_log("app.log", "master: active generation=1");
    let mut writer = OpenOptions::new()
        .append(true)
        .open(runtime.directory.0.join("app.log"))
        .unwrap();
    // Model a draining writer outside this master's acknowledgement set.
    // SAFETY: the file remains open until the explicit drop below.
    assert_eq!(
        unsafe { libc::flock(writer.as_raw_fd(), libc::LOCK_SH | libc::LOCK_NB) },
        0
    );
    rotate_log_block(&runtime, b'a');
    let pinned = log_archives(&runtime).next().unwrap();
    rotate_log_block(&runtime, b'b');
    let previous = log_archives(&runtime).find(|p| p != &pinned).unwrap();
    rotate_log_block(&runtime, b'c');
    poll("unlocked older cut pruned", || {
        (!previous.exists()).then_some(())
    });
    writer.write_all(b"last record\n").unwrap();
    assert!(fs::read(&pinned).unwrap().ends_with(b"last record\n"));

    drop(writer);
    rotate_log_block(&runtime, b'd');
    poll("released cut pruned", || {
        (log_archives(&runtime).count() == 1 && !pinned.exists()).then_some(())
    });
    runtime.stop();
    assert_log_block(&log_archives(&runtime).next().unwrap(), b'd');
}

#[test]
fn logging_rotation_by_size_compresses_and_retains_complete_archives() {
    let mut runtime = logging_runtime(
        "logging-gzip",
        1,
        "[logging.rotation]\nmax_bytes = 4096\ncompress = true\nkeep = 2\n",
    );
    runtime.wait_file_log("app.log", "master: active generation=1");
    runtime.wait_file_log("app.log", "worker|1|module started");
    let (held, worker) = runtime.wait_response_generation(1);
    let active = fs::canonicalize(runtime.directory.0.join("app.log")).unwrap();
    let mut previous = BTreeSet::new();
    let mut latest = None;
    for index in 0..3 {
        // Cross the limit in one append. The worker's own records immediately
        // preceding the marker must also be present in the finished gzip.
        runtime.wait_file_log("app.log", "worker|1|connection accepted");
        let marker = format!("round {index} {}\n", "x".repeat(4096));
        OpenOptions::new()
            .append(true)
            .open(&active)
            .unwrap()
            .write_all(marker.as_bytes())
            .unwrap();
        let archives = poll("published gzip and retention", || {
            let names: BTreeSet<_> = log_archives(&runtime)
                .filter(|path| path.extension().is_some_and(|ext| ext == "gz"))
                .collect();
            (names.len() == (index + 1).min(2) && names != previous).then_some(names)
        });
        let new = archives.difference(&previous).next().unwrap();
        let contents = read_gzip(new);
        assert!(contents.contains(&marker));
        assert!(contents.contains("worker|1|connection accepted"));
        if index == 0 {
            assert!(contents.contains("master: active generation=1"));
            assert!(contents.contains("worker|1|module started"));
        }
        if let Some(last) = latest.replace(new.clone()) {
            assert!(archives.contains(&last), "must prune the oldest archive");
        }
        previous = archives;
        let reply = runtime.connect().request("after rotation").unwrap();
        assert_eq!((reply.pid, reply.generation), (worker.pid, 1));
    }
    drop(held);
    runtime.stop();
    assert!(
        runtime
            .file_logs("app.log")
            .contains("worker|1|module stopped")
    );
}

fn numbered_http_config(address: SocketAddr, rotation: &str) -> String {
    format!(
        r#"
[logging]
directory = "."
format = "{{pid}}|{{path}}|{{http_status}}|{{message}}"
[logging.outputs]
info = ["file:app.log"]
[logging.rotation]
{rotation}
compress = true
[modules.http]
version = "v1"
listen = ["{address}"]
allowed_hosts = ["logs.test"]
access_log = true
[[modules.http.routes]]
match_type = "prefix"
path = "/seq/"
body = "ok"
"#
    )
}

fn with_numbered_requests(address: SocketAddr, issued: &AtomicU64, run: impl FnOnce()) {
    use std::io::Read;
    use std::sync::mpsc::{RecvTimeoutError, channel};

    thread::scope(|scope| {
        // Closing the channels stops the paced producers, including on panic.
        // Fresh connections distribute numbered requests across both workers.
        let mut clients = Vec::new();
        for _ in 0..4 {
            let (tx, rx) = channel::<()>();
            clients.push(tx);
            scope.spawn(move || {
                while let Err(RecvTimeoutError::Timeout) =
                    rx.recv_timeout(Duration::from_millis(10))
                {
                    let id = issued.fetch_add(1, Ordering::Relaxed);
                    poll("admitted HTTP request", || {
                        let timeout = Some(Duration::from_secs(2));
                        let mut socket =
                            TcpStream::connect_timeout(&address, Duration::from_secs(2)).unwrap();
                        socket.set_read_timeout(timeout).unwrap();
                        socket.set_write_timeout(timeout).unwrap();
                        write!(
                            socket,
                            "GET /seq/{id} HTTP/1.1\r\nHost: logs.test\r\nConnection: close\r\n\r\n"
                        )
                        .unwrap();
                        let mut response = String::new();
                        socket.read_to_string(&mut response).unwrap();
                        // An accept rejected before parsing has no access log.
                        // Retry only that response, with the same sequence ID.
                        if response.starts_with("HTTP/1.1 503 ") {
                            return None;
                        }
                        assert!(
                            response.starts_with("HTTP/1.1 200 ") && response.ends_with("ok"),
                            "{response}"
                        );
                        Some(())
                    });
                }
            });
        }

        run();
    });
}

fn verify_numbered_requests(files: Vec<String>, total: u64) -> BTreeSet<i32> {
    let mut seen = BTreeSet::new();
    let mut writers = BTreeSet::new();
    for logs in files {
        assert!(logs.ends_with('\n') && logs.contains("|/seq/"));
        for line in logs.lines() {
            let Some((pid, request)) = line.split_once("|/seq/") else {
                assert!(!line.contains("HTTP request handled"), "{line}");
                continue;
            };
            let id = request
                .strip_suffix("|200|HTTP request handled")
                .unwrap()
                .parse::<u64>()
                .unwrap();
            assert!(seen.insert(id), "duplicate request {id}");
            writers.insert(pid.parse::<i32>().unwrap());
        }
    }
    assert_eq!(seen.len() as u64, total);
    assert!(seen.into_iter().eq(0..total), "missing request ID");
    writers
}

#[test]
fn logging_rotation_and_reopen_preserve_numbered_requests_and_release_old_files() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let mut runtime = Runtime::start_logged("logging-continuous", 2, |text| {
        drop(listener);
        text + &numbered_http_config(address, "max_bytes = 4096")
    });
    runtime.wait_file_log("app.log", "master: active generation=1");
    let workers = runtime.children();
    assert_eq!(workers.len(), 2);
    let master = runtime.master.id();
    let active = fs::canonicalize(runtime.directory.0.join("app.log")).unwrap();
    let external = active.with_file_name("app.log.external");
    let check_files = || {
        poll("one current log descriptor per process", || {
            workers
                .iter()
                .copied()
                .chain([master])
                .all(|pid| log_fds(pid) == std::slice::from_ref(&active))
                .then_some(())
        });
    };
    check_files();

    let issued = AtomicU64::new(0);
    with_numbered_requests(address, &issued, || {
        for round in 1..=3 {
            poll("gzip and subsequent traffic", || {
                let count = log_archives(&runtime)
                    .filter(|p| p.extension().is_some_and(|ext| ext == "gz"))
                    .count();
                (count >= round && runtime.file_logs("app.log").contains("|/seq/")).then_some(())
            });
            check_files();
            if round == 1 {
                // Hold the supervisor across the external rename so that
                // workers definitely append to the old inode before reopen.
                send_signal(master, libc::SIGSTOP);
                wait_stopped(master);
                fs::rename(&active, &external).unwrap();
                let before = fs::metadata(&external).unwrap().len();
                runtime.signal("reopen");
                poll("in-flight writes after external rename", || {
                    (fs::metadata(&external).unwrap().len() > before).then_some(())
                });
                send_signal(master, libc::SIGCONT);
                runtime.wait_file_log("app.log", "master: reopened 1 log file");
                check_files();
            }
        }
    });
    runtime.wait_children(workers.clone());
    check_files();
    runtime.stop();

    let mut files = vec![
        fs::read_to_string(active).unwrap(),
        fs::read_to_string(external).unwrap(),
    ];
    for archive in log_archives(&runtime) {
        assert_eq!(archive.extension().unwrap(), "gz", "{archive:?}");
        files.push(read_gzip(&archive));
    }
    let writers = verify_numbered_requests(files, issued.into_inner());
    assert_eq!(writers, workers.into_iter().collect());
}

fn daily_log_runtime(contents: &str, age_hours: u64, local_hour: i32) -> Runtime {
    scheduled_log_runtime(contents, age_hours, local_hour, "daily = true")
}

fn scheduled_log_runtime(
    contents: &str,
    age_hours: u64,
    local_hour: i32,
    schedule: &str,
) -> Runtime {
    use std::time::{SystemTime, UNIX_EPOCH};

    let directory = TempDirectory::new("logging-daily");
    let reservation = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = reservation.local_addr().unwrap();
    let routes = logging_config(
        "{pid}|{role}|{generation}|{message}",
        [
            &[],
            &[],
            &["console", "file:app.log"],
            &["console"],
            &["console"],
        ],
    );
    fs::write(
        directory.0.join("maia.toml"),
        config(address, 1) + &routes + "[logging.rotation]\n" + schedule + "\ncompress = true\n",
    )
    .unwrap();
    let mut file = fs::File::create(directory.0.join("app.log")).unwrap();
    file.write_all(contents.as_bytes()).unwrap();
    let now = SystemTime::now();
    file.set_modified(now - Duration::from_secs(age_hours * 3600))
        .unwrap();
    drop(file);

    // Set only this child's POSIX timezone to put its local clock well
    // away from midnight. POSIX offsets are added to local time to get UTC.
    let utc_hour = (now.duration_since(UNIX_EPOCH).unwrap().as_secs() / 3600 % 24) as i32;
    let offset = (utc_hour - local_hour + 12).rem_euclid(24) - 12;
    let tz = format!("UTC{offset}");
    drop(reservation);
    start_log_runtime_in_timezone(directory, address, &tz)
}

fn start_log_runtime_in_timezone(
    directory: TempDirectory,
    address: SocketAddr,
    tz: &str,
) -> Runtime {
    let master = ManagedChild::spawn_configured(
        &directory.0,
        "master",
        &["run"],
        None,
        &[("TZ", Path::new(tz))],
    );
    Runtime {
        master,
        directory,
        address,
    }
}

#[test]
fn logging_rotation_live_daily_at_and_cron_switch_once_while_old_workers_drain() {
    use std::time::{SystemTime, UNIX_EPOCH};

    let directory = TempDirectory::new("logging-live-schedule");
    let echo = TcpListener::bind("127.0.0.1:0").unwrap();
    let http = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = echo.local_addr().unwrap();
    let requests = http.local_addr().unwrap();
    let schedule = "daily_at = '12:00:00'\ncron = '0 12 * * *'";
    fs::write(
        directory.0.join("maia.toml"),
        config(address, 2) + &numbered_http_config(requests, schedule),
    )
    .unwrap();

    // Make noon fall 4–5 seconds from now in this process group only. POSIX
    // offsets include seconds and have the opposite sign to UTC offsets.
    let target = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
        + 5;
    let due = UNIX_EPOCH + Duration::from_secs(target);
    let offset = (target % 86_400) as i64 - 12 * 3600;
    let sign = if offset < 0 { "-" } else { "+" };
    let secs = offset.unsigned_abs();
    let tz = format!(
        "UTC{sign}{:02}:{:02}:{:02}",
        secs / 3600,
        secs / 60 % 60,
        secs % 60
    );
    drop((echo, http));
    let mut runtime = start_log_runtime_in_timezone(directory, address, &tz);
    runtime.wait_file_log("app.log", "master: active generation=1");
    let (mut held, old) = runtime.wait_response_generation(1);
    let initial = runtime.children();
    assert_eq!(initial.len(), 2);
    let issued = AtomicU64::new(0);
    let wait_writers = |workers: &[i32]| {
        poll("numbered requests from both workers", || {
            let logs = runtime.file_logs("app.log");
            workers
                .iter()
                .all(|pid| {
                    let prefix = format!("{pid}|/seq/");
                    logs.lines().any(|line| line.starts_with(&prefix))
                })
                .then_some(())
        });
    };
    with_numbered_requests(requests, &issued, || wait_writers(&initial));

    // Keep one old worker draining across the cut. Pause the HTTP producers
    // only during handover to avoid racing shutdown of the old listeners.
    runtime.signal("reload");
    runtime.wait_file_log("app.log", "master: active generation=2");
    let current = poll("two new workers and one draining worker", || {
        let children = runtime.children();
        let current: Vec<_> = children
            .iter()
            .copied()
            .filter(|pid| !initial.contains(pid))
            .collect();
        (children.len() == 3 && children.contains(&old.pid) && current.len() == 2)
            .then_some(current)
    });
    assert_eq!(held.request("still draining").unwrap().pid, old.pid);
    let active = fs::canonicalize(runtime.directory.0.join("app.log")).unwrap();
    with_numbered_requests(requests, &issued, || {
        wait_writers(&current);
        assert!(
            SystemTime::now() < due,
            "missed the live schedule setup window"
        );
        assert_eq!(log_archives(&runtime).count(), 0);
        poll("live scheduled gzip", || {
            log_archives(&runtime).find(|p| p.extension().is_some_and(|ext| ext == "gz"))
        });
        assert!(SystemTime::now() >= due);
        poll(
            "all processes switched including the draining worker",
            || {
                current
                    .iter()
                    .copied()
                    .chain([old.pid, runtime.master.id()])
                    .all(|pid| log_fds(pid) == std::slice::from_ref(&active))
                    .then_some(())
            },
        );
        wait_writers(&current);
        // Refill for a further calendar check so an empty log cannot hide
        // two independent cuts at the same local time.
        thread::sleep(Duration::from_millis(1200));
    });

    assert_eq!(held.request("after scheduled cut").unwrap().pid, old.pid);
    drop(held);
    runtime.wait_children(current.clone());
    let reply = runtime.connect().request("after reload").unwrap();
    assert_eq!(reply.generation, 2);
    assert!(current.contains(&reply.pid));
    runtime.stop();

    let archives: Vec<_> = log_archives(&runtime).collect();
    assert_eq!(archives.len(), 1, "{archives:?}");
    assert_eq!(archives[0].extension().unwrap(), "gz");
    let before = read_gzip(&archives[0]);
    assert!(before.contains("master: active generation=2"));
    let after = runtime.file_logs("app.log");
    let logged = |logs: &str, pid: i32, event: &str| {
        let prefix = format!("{pid}|");
        logs.lines()
            .any(|line| line.starts_with(&prefix) && line.ends_with(event))
    };
    assert!(logged(&before, old.pid, "|module quiescing"));
    for pid in current.iter().copied().chain([old.pid]) {
        assert!(
            logged(&after, pid, "|module stopped"),
            "missing final log for {pid}"
        );
    }
    let writers = verify_numbered_requests(vec![before, after], issued.into_inner());
    assert_eq!(writers, initial.into_iter().chain(current).collect());
}

#[test]
fn logging_rotation_daily_compresses_a_cold_log_once_across_reopen_and_reload() {
    // Multiple paced 64 KiB batches let us observe the unpublished gzip.
    let historical = "historical event\n".repeat(256 * 1024);
    let mut runtime = daily_log_runtime(&historical, 48, 12);
    let part = poll("daily compression in progress", || {
        runtime.master.assert_running();
        log_archives(&runtime).find(|p| p.extension().is_some_and(|ext| ext == "part"))
    });
    let (mut held, first) = runtime.wait_client_generation(1);
    let gzip = part.with_extension("");
    let raw = gzip.with_extension("");
    poll("finished daily gzip", || {
        (gzip.is_file() && !raw.exists() && !part.exists()).then_some(())
    });
    // The worker and master can append startup messages before the cut.
    assert!(read_gzip(&gzip).starts_with(&historical));
    assert_eq!(held.request("after daily cut").unwrap().pid, first.pid);

    runtime.signal("reopen");
    runtime.wait_file_log("app.log", "master: reopened 1 log file");
    thread::sleep(Duration::from_millis(1200));
    assert_eq!(held.request("after reopen").unwrap().pid, first.pid);
    assert_eq!(log_archives(&runtime).count(), 1);

    runtime.signal("reload");
    let second = runtime.wait_generation(2);
    assert_ne!(second.pid, first.pid);
    drop(held);
    runtime.wait_reaped(first.pid);
    thread::sleep(Duration::from_millis(1200));
    assert_eq!(
        runtime.connect().request("after reload").unwrap().pid,
        second.pid
    );
    runtime.stop();
    assert_eq!(log_archives(&runtime).collect::<Vec<_>>(), [gzip]);
    let active = runtime.file_logs("app.log");
    assert!(active.contains("master: reopened 1 log file"));
    assert!(active.contains("master: active generation=2"));
    assert!(active.contains("worker|2|module stopped"));
}

#[test]
fn logging_rotation_daily_ignores_an_empty_file_from_an_earlier_day() {
    let mut runtime = daily_log_runtime("", 48, 12);
    runtime.wait_generation(1);
    thread::sleep(Duration::from_millis(1200));
    runtime.stop();
    assert_eq!(log_archives(&runtime).count(), 0);
    assert!(
        runtime
            .file_logs("app.log")
            .contains("master: active generation=1")
    );
}

#[test]
fn logging_rotation_daily_uses_the_local_calendar_day() {
    // At 06:xx the prior 12 hours span two dates. At 18:xx they span one.
    let mut morning = daily_log_runtime("yesterday\n", 12, 6);
    morning.wait_generation(1);
    let mut evening = daily_log_runtime("today\n", 12, 18);
    evening.wait_generation(1);
    thread::sleep(Duration::from_millis(1200));
    let gzip = poll("morning log from the previous day", || {
        log_archives(&morning).find(|p| p.extension().is_some_and(|ext| ext == "gz"))
    });
    morning.stop();
    evening.stop();
    assert!(read_gzip(&gzip).starts_with("yesterday\n"));
    assert_eq!(log_archives(&evening).count(), 0);
    assert!(evening.file_logs("app.log").starts_with("today\n"));
}

#[test]
fn logging_rotation_daily_at_and_cron_use_local_times_and_coalesce_overlaps() {
    // 06:xx to 12:xx crosses the scheduled time on the same date.
    // Yesterday 18:xx to today 06:xx crosses only midnight.
    let mut runs = Vec::new();
    for (schedule, crossed) in [
        ("daily_at = '08:17'", true),
        ("daily = true\ndaily_at = '08:17:35'", false),
        ("cron = '17 8 * * *'", true),
        ("cron = '17 8 * * *'", false),
        ("daily_at = '08:17:00'\ncron = '17 8 * * *'", true),
    ] {
        let (age, hour) = if crossed { (6, 12) } else { (12, 6) };
        let mut runtime = scheduled_log_runtime("before schedule\n", age, hour, schedule);
        runtime.wait_generation(1);
        runs.push((schedule, crossed, runtime));
    }

    // Give the independent masters the same observation window. Refill each
    // rotated log so skipping empty files cannot mask a second rotation.
    for (schedule, crossed, runtime) in &runs {
        if *crossed {
            poll(schedule, || {
                log_archives(runtime).find(|p| p.extension().is_some_and(|ext| ext == "gz"))
            });
            OpenOptions::new()
                .append(true)
                .open(runtime.directory.0.join("app.log"))
                .unwrap()
                .write_all(b"after schedule\n")
                .unwrap();
        }
    }
    thread::sleep(Duration::from_millis(1200));
    for (schedule, crossed, mut runtime) in runs {
        runtime.stop();
        let archives: Vec<_> = log_archives(&runtime).collect();
        assert_eq!(
            archives.len(),
            usize::from(crossed),
            "{schedule}: {archives:?}"
        );
        let active = runtime.file_logs("app.log");
        if crossed {
            assert!(
                read_gzip(&archives[0]).starts_with("before schedule\n"),
                "{schedule}"
            );
            assert!(active.contains("after schedule\n"), "{schedule}");
        } else {
            assert!(active.starts_with("before schedule\n"), "{schedule}");
        }
    }
}

#[test]
fn logging_rotation_by_interval_archives_an_idle_file_without_compression() {
    let mut runtime = logging_runtime(
        "logging-interval",
        1,
        "[logging.rotation]\ninterval_secs = 1\n",
    );
    let (mut held, started) = runtime.wait_response_generation(1);
    poll("plain archive after an idle interval", || {
        let archived = log_archives(&runtime).any(|path| {
            fs::read_to_string(path)
                .unwrap_or_default()
                .contains("master: active generation=1")
        });
        (archived && runtime.directory.0.join("app.log").is_file()).then_some(())
    });
    assert_eq!(held.request("same worker").unwrap().pid, started.pid);
    drop(held);
    runtime.stop();
}

#[test]
fn logging_rotation_switches_a_draining_worker_using_a_relative_alias() {
    let mut runtime = logging_runtime("logging-alias-drain", 1, "");
    runtime.wait_file_log("app.log", "master: active generation=1");
    let (mut held, old) = runtime.wait_response_generation(1);
    let path = fs::canonicalize(runtime.directory.0.join("app.log")).unwrap();
    let absolute = format!("file:{}", path.display());
    // Same inode, different path spelling and file index in the new generation.
    let routes = logging_config(
        "{pid}|{role}|{generation}|{message}",
        [
            &[],
            &["file:other.log"],
            &[&absolute],
            &["console"],
            &["console"],
        ],
    );
    runtime.write_text(
        config(runtime.address, 1)
            + &routes
            + "[logging.rotation]\nmax_bytes = 4096\ncompress = true\n",
    );
    runtime.signal("reload");
    runtime.wait_file_log("app.log", "master: active generation=2");
    runtime.wait_file_log("app.log", "worker|1|module quiescing");
    OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(&[b'x'; 4096])
        .unwrap();
    let gzip = poll("gzip while generation 1 drains", || {
        log_archives(&runtime).find(|p| p.extension().is_some_and(|ext| ext == "gz"))
    });
    assert!(read_gzip(&gzip).contains("master: active generation=2"));
    assert_eq!(held.request("still draining").unwrap().pid, old.pid);
    drop(held);
    runtime.wait_file_log("app.log", &format!("{}|worker|1|module stopped", old.pid));
    assert_eq!(
        runtime
            .connect()
            .request("after alias rotation")
            .unwrap()
            .generation,
        2
    );
    runtime.stop();
    assert!(
        runtime
            .file_logs("app.log")
            .contains("worker|2|module stopped")
    );
}

#[test]
fn logging_rotation_waits_for_a_stopped_worker_before_compressing() {
    use std::os::unix::fs::MetadataExt;

    let mut runtime = logging_runtime(
        "logging-wait-ack",
        1,
        "[logging.rotation]\nmax_bytes = 4096\ncompress = true\n",
    );
    runtime.wait_file_log("app.log", "master: active generation=1");
    let (mut held, worker) = runtime.wait_response_generation(1);
    let path = runtime.directory.0.join("app.log");
    let mut old = OpenOptions::new().append(true).open(&path).unwrap();
    let identity = |meta: fs::Metadata| (meta.dev(), meta.ino());
    let original = identity(old.metadata().unwrap());
    // ManagedChild kills and reaps the entire process group on test failure,
    // including workers still stopped before the SIGCONT below.
    send_signal(worker.pid, libc::SIGSTOP);
    wait_stopped(worker.pid);
    old.write_all(&[b'x'; 4096]).unwrap();
    // The stopped worker still holds the original inode after publication.
    let archive = poll("old inode archived and active file replaced", || {
        if identity(fs::metadata(&path).ok()?) == original {
            return None;
        }
        log_archives(&runtime).find(|p| fs::metadata(p).map(identity).ok() == Some(original))
    });
    // The descriptor itself follows the atomic exchange to the archive.
    // A link-then-replace sequence would show "app.log (deleted)" and
    // leave both names linked to the active inode on a mid-cut crash.
    assert_eq!(log_fds(worker.pid), [fs::canonicalize(&archive).unwrap()]);
    // Let another maintenance interval pass while acknowledgement is impossible.
    // A writer finishing an old batch must still reach the final gzip.
    thread::sleep(Duration::from_millis(1200));
    assert!(archive.is_file());
    assert!(!log_archives(&runtime).any(|p| p.extension().is_some_and(|ext| ext == "gz")));
    old.write_all(b"\nlast record before reopen\n").unwrap();
    drop(old);
    send_signal(worker.pid, libc::SIGCONT);
    let gzip = poll("gzip after worker resumes", || {
        log_archives(&runtime).find(|p| p.extension().is_some_and(|ext| ext == "gz"))
    });
    assert!(read_gzip(&gzip).contains("last record before reopen"));
    assert_eq!(held.request("resumed").unwrap().pid, worker.pid);
    drop(held);
    runtime.stop();
}

#[test]
fn logging_http_template_uses_registered_provider_without_creating_outputs_in_check() {
    // The binary now loads the real HTTP module. Its default has no listeners,
    // but its request-scoped variable definitions are available during check.
    const FORMAT: &str = "{timestamp} [{level:<5}] [{target}] {message} {http_host} {request_id} {uri} {request_url}";
    let directory = TempDirectory::new("logging-http-provider-check");
    let reservation = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = reservation.local_addr().unwrap();
    let routes = logging_config_with_directory(
        Some("not-created/logging"),
        FORMAT,
        [&[], &[], &["file:nested/app.log"], &[], &[]],
    );
    fs::write(directory.0.join("maia.toml"), config(address, 1) + &routes).unwrap();
    let mut child = ManagedChild::spawn(&directory.0, "check", &["check", "-c", "maia.toml"]);
    assert!(child.wait().success(), "{}", child.logs());
    assert_eq!(fs::read_to_string(&child.stdout).unwrap(), "ok\n");
    assert!(fs::read_to_string(&child.log).unwrap().is_empty());
    assert!(!directory.0.join("not-created").exists());
    assert!(!directory.0.join("aeg-maia.pid").exists());
}

#[test]
fn logging_registered_listener_is_dynamic_and_missing_runtime_data_renders_dash() {
    const FORMAT: &str = "{level}|{role}|{target}|{message}|listener={listener}";
    let routes = logging_config(
        FORMAT,
        [
            &[],
            &["file:fields.log"],
            &["file:fields.log"],
            &["file:fields.log"],
            &[],
        ],
    );
    let mut runtime = Runtime::start_logged("logging-module-fields", 1, |text| {
        text.replace("max_connections = 128", "max_connections = 1") + &routes
    });
    runtime.wait_file_log("fields.log", "master: active generation=1|listener=-");
    let (mut held, reply) = runtime.wait_response_generation(1);
    assert_eq!(reply.listener, "tcp-0");
    runtime.wait_file_log(
        "fields.log",
        "DEBUG|worker|echo|connection accepted listener=tcp-0|listener=tcp-0",
    );
    assert!(
        Client::connect(runtime.address)
            .unwrap()
            .request("overflow")
            .is_err()
    );
    let logs = runtime.wait_file_log(
        "fields.log",
        "WARN|worker|echo|connection rejected: capacity reached listener=tcp-0|listener=tcp-0",
    );
    assert!(logs.contains("INFO|worker|echo|module started|listener=-"));
    assert!(
        logs.lines()
            .filter(|line| line.starts_with("INFO|"))
            .all(|line| { line.contains("|listener=-") })
    );
    assert_eq!(
        held.request("business payload is not a log record")
            .unwrap()
            .pid,
        reply.pid
    );
    assert!(
        !runtime
            .file_logs("fields.log")
            .contains("business payload is not a log record")
    );
    drop(held);
    runtime.stop();
    assert!(runtime.master.logs().is_empty());
}

#[test]
fn logging_reload_switches_master_and_new_workers_but_retains_old_worker_snapshot() {
    const OLD: &str =
        "OLD|{level}|{pid}|{role}|{generation}|{slot}|{target}|{message}|listener={listener}";
    const NEW: &str =
        "NEW|{level}|{pid}|{role}|{generation}|{slot}|{target}|{message}|listener={listener}";
    let old_routes = logging_config(
        OLD,
        [
            &[],
            &["file:old.log"],
            &["file:old.log"],
            &["file:old.log"],
            &[],
        ],
    );
    let new_routes = logging_config(
        NEW,
        [
            &[],
            &["file:created-on-reload/nested/new.log"],
            &["file:created-on-reload/nested/new.log"],
            &["file:created-on-reload/nested/new.log"],
            &[],
        ],
    );
    let mut runtime = Runtime::start_logged("logging-reload", 1, |text| text + &old_routes);
    runtime.wait_file_log("old.log", "master: active generation=1");
    let (mut old_client, old) = runtime.wait_response_generation(1);
    assert_eq!(old.listener, "tcp-0");
    runtime.wait_file_log(
        "old.log",
        &format!(
            "OLD|DEBUG|{}|worker|1|{}|echo|connection accepted listener=tcp-0|listener=tcp-0",
            old.pid, old.slot
        ),
    );
    runtime.write_text(config(runtime.address, 1) + &new_routes);
    assert!(!runtime.directory.0.join("created-on-reload").exists());
    runtime.signal("reload");
    runtime.wait_file_log(
        "created-on-reload/nested/new.log",
        "master: active generation=2",
    );
    let (mut current_client, current) = runtime.wait_response_generation(2);
    assert_ne!(current.pid, old.pid);
    runtime.wait_file_log(
        "created-on-reload/nested/new.log",
        &format!(
            "NEW|DEBUG|{}|worker|2|{}|echo|connection accepted listener=tcp-0|listener=tcp-0",
            current.pid, current.slot
        ),
    );
    runtime.wait_file_log(
        "old.log",
        &format!(
            "OLD|INFO|{}|worker|1|{}|echo|module quiescing|listener=-",
            old.pid, old.slot
        ),
    );
    runtime.wait_file_log(
        "created-on-reload/nested/new.log",
        &format!(
            "NEW|INFO|{}|worker|2|{}|echo|module started|listener=-",
            current.pid, current.slot
        ),
    );
    let old_path = fs::canonicalize(runtime.directory.0.join("old.log")).unwrap();
    let new_path =
        fs::canonicalize(runtime.directory.0.join("created-on-reload/nested/new.log")).unwrap();
    let current_fds = open_fd_paths(current.pid);
    assert!(current_fds.contains(&new_path));
    assert!(
        !current_fds.contains(&old_path),
        "new worker inherited an obsolete log fd"
    );
    let old_fds = open_fd_paths(old.pid);
    assert!(old_fds.contains(&old_path));
    assert!(!old_fds.contains(&new_path));
    assert_eq!(
        old_client
            .request("old stream keeps its generation")
            .unwrap()
            .pid,
        old.pid
    );
    let active = format!("NEW|INFO|{}|master|", runtime.master.id());
    assert!(
        runtime
            .file_logs("created-on-reload/nested/new.log")
            .lines()
            .any(|line| {
                line.starts_with(&active)
                    && line.contains("|master: active generation=2|listener=-")
            })
    );
    assert!(
        !runtime
            .file_logs("old.log")
            .contains("master: active generation=2")
    );
    // A regular-file parent still rejects preparation without replacing the live logger.
    fs::write(runtime.directory.0.join("blocked"), "not a directory").unwrap();
    let invalid = logging_config(
        "BROKEN|{message}",
        [
            &[],
            &[],
            &["file:blocked/app.log"],
            &["file:blocked/app.log"],
            &[],
        ],
    );
    runtime.write_text(config(runtime.address, 1) + &invalid);
    runtime.signal("reload");
    let rejected = runtime.wait_file_log(
        "created-on-reload/nested/new.log",
        "master: reload rejected:",
    );
    assert!(
        rejected
            .lines()
            .any(|line| line.starts_with("NEW|WARN|") && line.contains("master: reload rejected:"))
    );
    assert_eq!(
        fs::read_to_string(runtime.directory.0.join("blocked")).unwrap(),
        "not a directory"
    );
    assert!(!runtime.directory.0.join("blocked/app.log").exists());
    let (probe, retained) = runtime.wait_response_generation(2);
    assert_eq!(retained.pid, current.pid);
    drop(probe);
    assert_eq!(
        current_client
            .request("failed reload keeps active worker")
            .unwrap()
            .pid,
        current.pid
    );
    assert_eq!(
        old_client
            .request("failed reload keeps old long connection")
            .unwrap()
            .pid,
        old.pid
    );
    assert!(!runtime.file_logs("old.log").contains("BROKEN|"));
    assert!(
        !runtime
            .file_logs("created-on-reload/nested/new.log")
            .contains("BROKEN|")
    );
    drop(old_client);
    runtime.wait_file_log(
        "old.log",
        &format!(
            "OLD|INFO|{}|worker|1|{}|echo|module stopped|listener=-",
            old.pid, old.slot
        ),
    );
    runtime.signal("stop");
    runtime.wait_file_log(
        "created-on-reload/nested/new.log",
        &format!(
            "NEW|INFO|{}|worker|2|{}|echo|module quiescing|listener=-",
            current.pid, current.slot
        ),
    );
    assert_eq!(
        current_client
            .request("new logger while draining")
            .unwrap()
            .generation,
        2
    );
    drop(current_client);
    assert!(runtime.master.wait().success(), "{}", runtime.master.logs());
    runtime.wait_file_log(
        "created-on-reload/nested/new.log",
        &format!(
            "NEW|INFO|{}|worker|2|{}|echo|module stopped|listener=-",
            current.pid, current.slot
        ),
    );
    assert!(
        runtime
            .file_logs("old.log")
            .lines()
            .all(|line| line.starts_with("OLD|"))
    );
    assert!(
        runtime
            .file_logs("created-on-reload/nested/new.log")
            .lines()
            .all(|line| line.starts_with("NEW|"))
    );
    assert!(runtime.master.logs().is_empty());
}

#[test]
fn logging_check_validates_templates_and_sinks_without_creating_outputs() {
    let directory = TempDirectory::new("logging-check");
    let address: SocketAddr = "127.0.0.1:18080".parse().unwrap();
    let path = directory.0.join("maia.toml");
    let os_temp = directory.0.join("system-temp");
    let check = || {
        Command::new(binary())
            .arg("check")
            .current_dir(&directory.0)
            .env("TMPDIR", &os_temp)
            .env("TMP", &os_temp)
            .env("TEMP", &os_temp)
            .output()
            .unwrap()
    };
    for configured_directory in [Some("not-created/logging"), None] {
        let valid = logging_config_with_directory(
            configured_directory,
            "{{ok}} {timestamp} {level:<5} {pid} {role} {generation} {slot} {target} {message} listener={listener}",
            [
                &["null"],
                &["/dev/null"],
                &["console", "file:created.log", "file:missing/child.log"],
                &["dev/null"],
                &[],
            ],
        );
        fs::write(&path, config(address, 1) + &valid).unwrap();
        let output = check();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(
            String::from_utf8_lossy(&output.stdout).trim(),
            "ok",
            "check command output is not a runtime log"
        );
        assert!(output.stderr.is_empty());
        assert!(!directory.0.join("created.log").exists());
        assert!(!directory.0.join("missing").exists());
        assert!(!directory.0.join("not-created").exists());
        assert!(
            !os_temp.exists(),
            "check created the default OS-temp log directory"
        );
        assert!(!directory.0.join("dev").exists());
        assert!(!directory.0.join("aeg-maia.pid").exists());
    }
    for (format, sink) in [
        ("{bad-name}", "console"),
        ("{message", "console"),
        ("{level:05}", "console"),
        ("{message}", "syslog"),
        ("{message}", "file:"),
    ] {
        let invalid = logging_config_with_directory(
            Some("not-created/logging"),
            format,
            [&[], &[], &[sink], &[], &[]],
        );
        fs::write(&path, config(address, 1) + &invalid).unwrap();
        let output = check();
        assert!(
            !output.status.success(),
            "accepted invalid format={format:?} sink={sink:?}"
        );
        assert!(output.stdout.is_empty());
        assert!(
            !output.stderr.is_empty(),
            "bootstrap validation errors remain on stderr"
        );
    }
    assert!(!directory.0.join("created.log").exists());
    assert!(!directory.0.join("missing").exists());
    assert!(!directory.0.join("not-created").exists());
    assert!(!os_temp.exists());
}

#[test]
fn logging_unknown_variable_check_rejects_typos_without_creating_directories() {
    let directory = TempDirectory::new("logging-unknown-variable-check");
    let address: SocketAddr = "127.0.0.1:18080".parse().unwrap();
    let os_temp = directory.0.join("system-temp");
    for unknown in ["listner", "unregistered_variable"] {
        for configured_directory in [Some("not-created/logging"), None] {
            let routes = logging_config_with_directory(
                configured_directory,
                &format!("{{level}} {{message}} {{listener}} {{{unknown}}}"),
                [&[], &[], &["file:nested/app.log"], &[], &[]],
            );
            fs::write(directory.0.join("maia.toml"), config(address, 1) + &routes).unwrap();
            let output = Command::new(binary())
                .arg("check")
                .current_dir(&directory.0)
                .env("TMPDIR", &os_temp)
                .env("TMP", &os_temp)
                .env("TEMP", &os_temp)
                .output()
                .unwrap();
            let error = String::from_utf8_lossy(&output.stderr);
            assert!(
                !output.status.success(),
                "accepted unknown variable {unknown}"
            );
            assert!(output.stdout.is_empty());
            assert!(
                error.to_ascii_lowercase().contains("unknown variable"),
                "{error}"
            );
            assert!(error.contains(unknown), "{error}");
            assert!(!directory.0.join("not-created").exists());
            assert!(!os_temp.exists());
            assert!(!directory.0.join("nested").exists());
            assert!(!directory.0.join("aeg-maia.pid").exists());
        }
    }
}

#[test]
fn logging_unknown_variable_sighup_preserves_active_generation_and_registry() {
    const ACTIVE: &str =
        "ACTIVE|{level}|{role}|{generation}|{target}|{message}|listener={listener}";
    let active_routes = logging_config(
        ACTIVE,
        [
            &[],
            &["file:active.log"],
            &["file:active.log"],
            &["file:active.log"],
            &[],
        ],
    );
    let mut runtime =
        Runtime::start_logged("logging-variable-rollback", 1, |text| text + &active_routes);
    runtime.wait_file_log("active.log", "master: active generation=1|listener=-");
    let (mut held, original) = runtime.wait_response_generation(1);
    let active_path = fs::canonicalize(runtime.directory.0.join("active.log")).unwrap();
    let original_children = runtime.children();
    let invalid = logging_config_with_directory(
        Some("not-created/candidate"),
        "CANDIDATE|{message}|listener={listener}|{listner}",
        [
            &[],
            &[],
            &["file:nested/app.log"],
            &["file:nested/app.log"],
            &[],
        ],
    );
    runtime.write_text(config(runtime.address, 1) + &invalid);
    // CLI sends SIGHUP only, so an asynchronous validation rejection is expected.
    runtime.signal("reload");
    let rejected = runtime.wait_file_log("active.log", "master: reload rejected:");
    let rejection = rejected
        .lines()
        .find(|line| line.contains("master: reload rejected:"))
        .unwrap();
    assert!(rejection.starts_with("ACTIVE|WARN|master|"), "{rejection}");
    assert!(
        rejection.to_ascii_lowercase().contains("unknown variable"),
        "{rejection}"
    );
    assert!(rejection.contains("listner"), "{rejection}");
    assert!(rejection.contains("|listener=-"), "{rejection}");
    assert!(!runtime.directory.0.join("not-created").exists());
    runtime.wait_children(original_children);
    assert!(open_fd_paths(runtime.master.id()).contains(&active_path));
    assert!(open_fd_paths(original.pid).contains(&active_path));
    assert_eq!(
        held.request("held stream after unknown variable rejection")
            .unwrap()
            .pid,
        original.pid
    );
    let (fresh, reply) = runtime.wait_response_generation(1);
    assert_eq!(reply.pid, original.pid);
    assert_eq!(reply.listener, "tcp-0");
    drop(fresh);
    let active = runtime.file_logs("active.log");
    assert!(
        active.contains(
            "ACTIVE|DEBUG|worker|1|echo|connection accepted listener=tcp-0|listener=tcp-0"
        )
    );
    assert!(!active.contains("master: spawned generation=2"));
    assert!(!active.contains("module quiescing"));
    assert!(!active.contains("CANDIDATE|"));
    drop(held);
    runtime.stop();
    assert!(!runtime.directory.0.join("not-created").exists());
    assert!(runtime.master.logs().is_empty());
}

#[test]
fn logging_null_aliases_and_empty_routes_are_silent_during_real_forked_runtime() {
    let routes = logging_config_with_directory(
        Some("unused/null/nested"),
        "{message}",
        [&["null"], &["/dev/null"], &["dev/null"], &[], &[]],
    );
    let mut runtime = Runtime::start_logged("logging-null", 1, |text| text + &routes);
    assert!(!runtime.directory.0.join("unused").exists());
    let (mut client, original) = runtime.wait_response_generation(1);
    assert_eq!(
        client.request("silent but healthy").unwrap().pid,
        original.pid
    );
    drop(client);
    runtime.stop();
    assert!(fs::read_to_string(&runtime.master.log).unwrap().is_empty());
    assert!(
        fs::read_to_string(&runtime.master.stdout)
            .unwrap()
            .is_empty()
    );
    assert!(
        !runtime.directory.0.join("dev").exists(),
        "dev/null is a discard alias, not a relative file path"
    );
    assert!(!runtime.directory.0.join("null").exists());
    assert!(!runtime.directory.0.join("unused").exists());
}

fn logging_spawned_pid(runtime: &Runtime, file: &str, generation: u64) -> i32 {
    let marker = format!("master: spawned generation={generation} ");
    runtime
        .wait_file_log(file, &marker)
        .lines()
        .find(|line| line.contains(&marker))
        .unwrap()
        .split_whitespace()
        .find_map(|field| field.strip_prefix("pid="))
        .unwrap()
        .parse()
        .unwrap()
}

#[test]
fn logging_startup_rollback_drops_open_candidate_and_preserves_active_logger() {
    const OLD: &str = "OLD|{level}|{pid}|{role}|{generation}|{slot}|{target}|{message}";
    const CANDIDATE: &str = "CANDIDATE|{level}|{pid}|{role}|{generation}|{slot}|{target}|{message}";
    let old_routes = logging_config(
        OLD,
        [&[], &[], &["file:active.log"], &["file:active.log"], &[]],
    );
    let candidate_routes = logging_config(
        CANDIDATE,
        [
            &[],
            &[],
            &["file:candidate.log"],
            &["file:candidate.log"],
            &[],
        ],
    );
    let mut runtime =
        Runtime::start_logged("logging-startup-rollback", 1, |text| text + &old_routes);
    runtime.wait_file_log("active.log", "master: active generation=1");
    let (mut held, original) = runtime.wait_response_generation(1);
    let candidate = config(runtime.address, 1)
        .replace("startup_timeout_ms = 3000", "startup_timeout_ms = 600")
        + "startup_delay_ms = 1500\n"
        + &candidate_routes;
    runtime.write_text(candidate);
    runtime.signal("reload");
    let candidate_pid = logging_spawned_pid(&runtime, "active.log", 2);
    let active_path = fs::canonicalize(runtime.directory.0.join("active.log")).unwrap();
    let candidate_path = fs::canonicalize(runtime.directory.0.join("candidate.log")).unwrap();
    let pending_fds = open_fd_paths(runtime.master.id());
    assert!(pending_fds.contains(&active_path));
    assert!(
        pending_fds.contains(&candidate_path),
        "candidate log was opened successfully before startup timed out"
    );
    let rollback = runtime.wait_file_log(
        "active.log",
        "master: rollback generation=2: startup timeout",
    );
    assert!(rollback.lines().any(|line| line.starts_with("OLD|WARN|")
        && line.ends_with("master: rollback generation=2: startup timeout")));
    runtime.wait_children(vec![original.pid]);
    assert!(
        !aeg_maia::process::is_alive(candidate_pid),
        "failed candidate must be killed and reaped"
    );
    poll("candidate logger descriptor released by rollback", || {
        (!open_fd_paths(runtime.master.id()).contains(&candidate_path)).then_some(())
    });
    assert!(open_fd_paths(runtime.master.id()).contains(&active_path));
    let retained = held
        .request("old long connection survives startup rollback")
        .unwrap();
    assert_eq!(retained.pid, original.pid);
    assert_eq!(retained.generation, 1);
    let (probe, fresh) = runtime.wait_response_generation(1);
    assert_eq!(fresh.pid, original.pid);
    drop(probe);
    assert!(!runtime.file_logs("active.log").contains("module quiescing"));
    assert!(!runtime.file_logs("active.log").contains("CANDIDATE|"));
    assert!(
        !runtime
            .file_logs("candidate.log")
            .contains("master: active generation=2")
    );
    drop(held);
    runtime.stop();
    runtime.wait_file_log(
        "active.log",
        &format!(
            "OLD|INFO|{}|worker|1|{}|echo|module stopped",
            original.pid, original.slot
        ),
    );
    assert!(runtime.master.logs().is_empty());
}

#[test]
fn logging_active_respawn_while_candidate_pending_uses_only_active_logger() {
    const OLD: &str = "OLD|{level}|{pid}|{role}|{generation}|{slot}|{target}|{message}";
    const NEXT: &str = "NEXT|{level}|{pid}|{role}|{generation}|{slot}|{target}|{message}";
    let old_routes = logging_config(
        OLD,
        [&[], &[], &["file:active.log"], &["file:active.log"], &[]],
    );
    let next_routes = logging_config(
        NEXT,
        [&[], &[], &["file:next.log"], &["file:next.log"], &[]],
    );
    let mut runtime =
        Runtime::start_logged("logging-pending-respawn", 1, |text| text + &old_routes);
    runtime.wait_file_log("active.log", "master: active generation=1");
    let (old_client, original) = runtime.wait_response_generation(1);
    let candidate = config(runtime.address, 1)
        .replace("startup_timeout_ms = 3000", "startup_timeout_ms = 8000")
        + "startup_delay_ms = 1500\n"
        + &next_routes;
    runtime.write_text(candidate);
    runtime.signal("reload");
    let candidate_pid = logging_spawned_pid(&runtime, "active.log", 2);
    // Keep the candidate deterministically pending while the active worker
    // respawns; a startup delay gives us time to stop it before any activation.
    send_signal(candidate_pid, libc::SIGSTOP);
    wait_stopped(candidate_pid);
    let active_path = fs::canonicalize(runtime.directory.0.join("active.log")).unwrap();
    let next_path = fs::canonicalize(runtime.directory.0.join("next.log")).unwrap();
    assert!(open_fd_paths(runtime.master.id()).contains(&next_path));
    send_signal(original.pid, libc::SIGKILL);
    drop(old_client);
    let (mut replacement_client, replacement) =
        poll("active worker respawn while candidate is stopped", || {
            runtime.master.assert_running();
            let mut client = Client::connect(runtime.address).ok()?;
            let reply = client.request("active respawn under pending reload").ok()?;
            (reply.generation == 1 && reply.slot == original.slot && reply.pid != original.pid)
                .then_some((client, reply))
        });
    runtime.wait_file_log(
        "active.log",
        &format!(
            "OLD|INFO|{}|worker|1|{}|echo|module started",
            replacement.pid, replacement.slot
        ),
    );
    let replacement_fds = open_fd_paths(replacement.pid);
    assert!(replacement_fds.contains(&active_path));
    assert!(
        !replacement_fds.contains(&next_path),
        "active respawn inherited the pending candidate logger"
    );
    assert!(
        !runtime
            .file_logs("next.log")
            .contains(&format!("|{}|worker|", replacement.pid))
    );
    assert!(
        !runtime
            .file_logs("active.log")
            .contains("master: active generation=2")
    );

    send_signal(candidate_pid, libc::SIGCONT);
    let promoted_logs = runtime.wait_file_log("next.log", "master: active generation=2");
    assert!(promoted_logs.lines().any(
        |line| line.starts_with("NEXT|INFO|") && line.ends_with("master: active generation=2")
    ));
    let (current_client, current) = runtime.wait_response_generation(2);
    assert_eq!(current.pid, candidate_pid);
    assert_eq!(
        replacement_client
            .request("respawned old connection still drains")
            .unwrap()
            .pid,
        replacement.pid
    );
    runtime.wait_file_log(
        "active.log",
        &format!(
            "OLD|INFO|{}|worker|1|{}|echo|module quiescing",
            replacement.pid, replacement.slot
        ),
    );
    let master_fds = open_fd_paths(runtime.master.id());
    assert!(master_fds.contains(&next_path));
    assert!(!master_fds.contains(&active_path));
    drop(replacement_client);
    drop(current_client);
    runtime.stop();
    assert!(
        runtime
            .file_logs("active.log")
            .lines()
            .all(|line| line.starts_with("OLD|"))
    );
    assert!(
        runtime
            .file_logs("next.log")
            .lines()
            .all(|line| line.starts_with("NEXT|"))
    );
    assert!(runtime.master.logs().is_empty());
}
