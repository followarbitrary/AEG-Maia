#![cfg(target_os = "linux")]
//! Real foreground masters, isolated files and process groups; no fork from the test harness.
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

const BIN: &str = env!("CARGO_BIN_EXE_aeg-maia");
const WAIT: Duration = Duration::from_secs(10);
static NEXT_DIRECTORY: AtomicU64 = AtomicU64::new(0);
static SUBREAPER: Once = Once::new();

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
        let mut command = Command::new(BIN);
        command
            .args(args)
            .current_dir(directory)
            .stdin(Stdio::null())
            .stdout(Stdio::from(output.try_clone().unwrap()))
            .stderr(Stdio::from(output))
            .process_group(0);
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
        fs::read_to_string(&self.log).unwrap_or_default()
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
        let mut runtime = Self {
            master,
            directory,
            address,
        };
        runtime.wait_generation(1);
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
    fn connect(&self) -> Client {
        Client::connect(self.address).unwrap()
    }
    fn wait_client_generation(&mut self, generation: u64) -> (Client, Reply) {
        poll("active generation", || {
            self.master.assert_running();
            // A worker can answer immediately after Activate, before the master
            // receives its ack. Wait for promotion before issuing another control.
            let active = format!("master: active generation={generation}");
            if !self.master.logs().lines().any(|line| line == active) {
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
                    line.starts_with("master: reaped ") && line.contains(&format!(" pid={pid} "))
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
                .find(|line| {
                    line.starts_with(&format!("master: spawned generation={generation} "))
                })?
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
    let (oldest, original) = runtime.wait_client_generation(1);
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
fn inherited_and_scm_rights_peer_directories_track_respawn_and_generations() {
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
    // The earlier fork receives AddPeer/SCM_RIGHTS; the later fork inherits its peer.
    wait_peer_count(&mut victim, 1);
    wait_peer_count(&mut observer, 1);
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
    runtime.write_config(1);
    runtime.signal("reload");
    let (mut current, current_info) = runtime.wait_client_generation(2);
    wait_peer_count(&mut current, 2);
    wait_peer_count(&mut observer, 2);
    wait_peer_count(&mut replacement, 2);
    drop(observer);
    drop(replacement);
    runtime.wait_children(vec![current_info.pid]);
    wait_peer_count(&mut current, 0);
    drop(current);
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
    // Regression guard for this binary-only business implementation. The core
    // owns all listening handles; callbacks receive only AcceptedConnection.
    let demo = include_str!("../src/main.rs");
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
}
