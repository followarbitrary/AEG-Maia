//! Native Windows supervision, listener sharing and application regressions.
#![cfg(windows)]

#[path = "windows_runtime/limits.rs"]
mod limits;
#[path = "windows_runtime/tls.rs"]
mod tls;
#[path = "windows_runtime/upgrade.rs"]
mod upgrade;
#[path = "common/windows.rs"]
mod windows;

use aeg_maia::process::{is_alive, is_master_running};
use std::{
    fs,
    io::{BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    path::PathBuf,
    process::{Child, Command, Stdio},
    sync::atomic::{AtomicUsize, Ordering},
    time::{Duration, Instant},
};

static NEXT: AtomicUsize = AtomicUsize::new(0);

fn binary() -> PathBuf {
    std::env::var_os("AEG_MAIA_TEST_BIN")
        .expect("set AEG_MAIA_TEST_BIN to the assembled default executable")
        .into()
}
fn address() -> SocketAddr {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
}

fn echo_config(addr: SocketAddr, workers: usize, process_options: &str) -> String {
    format!("[process]\nworkers={workers}\n{process_options}\n[modules.echo]\nlisten=['{addr}']\n")
}

struct Runtime {
    dir: PathBuf,
    child: Option<Child>,
}

impl Runtime {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!(
            "Maia 原生 {}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&dir).unwrap();
        Self { dir, child: None }
    }
    fn command(&self) -> Command {
        let mut c = Command::new(binary());
        c.current_dir(&self.dir).stdin(Stdio::null());
        c
    }
    fn write(&self, config: &str) {
        fs::write(self.dir.join("maia.toml"), config).unwrap();
    }
    fn launch(&self, command: &mut Command) -> Child {
        // The original and upgraded masters write concurrently during drain.
        let log = fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.dir.join("stderr.log"))
            .unwrap();
        command.stderr(log).spawn().unwrap()
    }
    fn start(&mut self, config: &str) {
        self.write(config);
        self.child = Some(self.launch(self.command().arg("run")));
        self.wait_log("master: active generation=1");
    }
    fn logs(&self) -> String {
        fs::read_to_string(self.dir.join("stderr.log")).unwrap_or_default()
    }
    fn wait_for(&self, what: &str, mut condition: impl FnMut() -> bool) {
        let end = Instant::now() + Duration::from_secs(15);
        while !condition() {
            assert!(
                Instant::now() < end,
                "timeout waiting for {what}\n{}",
                self.logs()
            );
            std::thread::sleep(Duration::from_millis(15));
        }
    }
    fn wait_log(&self, text: &str) {
        self.wait_for(text, || self.logs().contains(text));
    }
    fn control(&self, action: &str) {
        let result = self.command().args(["-s", action]).output().unwrap();
        assert!(result.status.success(), "{result:?}\n{}", self.logs());
    }
    fn status(&self, args: &[&str]) -> serde_json::Value {
        let result = self.command().args(args).output().unwrap();
        assert!(result.status.success(), "{result:?}\n{}", self.logs());
        let snapshot: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
        assert_eq!(snapshot["master_pid"], self.child.as_ref().unwrap().id());
        snapshot
    }
    fn reload(&self, config: &str) {
        self.write(config);
        self.control("reload");
    }
    fn wait_exit(&mut self) {
        let child = self.child.take().unwrap();
        self.wait_child_exit(child);
    }
    fn wait_child_exit(&self, child: Child) {
        let status = DrainingMaster(child).status();
        assert!(status.success(), "{status}\n{}", self.logs());
    }
    fn stop(&mut self) {
        self.control("stop");
        self.wait_exit();
    }
}

// Each upgrade can leave another independent master and job draining.
struct DrainingMaster(Child);
impl DrainingMaster {
    fn id(&self) -> u32 {
        self.0.id()
    }
    fn assert_running(&mut self) {
        assert!(
            self.0.try_wait().unwrap().is_none(),
            "master {} exited",
            self.id()
        );
    }
    fn status(mut self) -> std::process::ExitStatus {
        let end = Instant::now() + Duration::from_secs(15);
        loop {
            if let Some(status) = self.0.try_wait().unwrap() {
                return status;
            }
            assert!(Instant::now() < end, "master {} failed to exit", self.id());
            std::thread::sleep(Duration::from_millis(15));
        }
    }
    fn wait(self) {
        assert!(self.status().success());
    }
}
impl Drop for DrainingMaster {
    fn drop(&mut self) {
        windows::cleanup(&mut self.0);
    }
}
impl Drop for Runtime {
    fn drop(&mut self) {
        if let Some(child) = &mut self.child {
            windows::cleanup(child);
        }
        let _ = fs::remove_dir_all(&self.dir);
    }
}

fn connect(addr: SocketAddr) -> TcpStream {
    let socket = TcpStream::connect_timeout(&addr, Duration::from_secs(4)).unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    socket
        .set_write_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    socket
}
fn echo(socket: &mut TcpStream) -> String {
    socket.write_all(b"hello\n").unwrap();
    let mut line = String::new();
    BufReader::new(socket).read_line(&mut line).unwrap();
    assert!(line.ends_with("request=hello\n"), "{line:?}");
    line
}
fn echo_pid(line: &str) -> i32 {
    line.split_whitespace()
        .find_map(|field| field.strip_prefix("pid="))
        .unwrap()
        .parse()
        .unwrap()
}
fn read_head(reader: &mut impl BufRead) -> String {
    let mut head = String::new();
    while !head.ends_with("\r\n\r\n") {
        assert!(reader.read_line(&mut head).unwrap() > 0, "{head}");
        assert!(head.len() <= 16384);
    }
    head
}

fn origin_stream(runtime: &Runtime, origin: &TcpListener) -> BufReader<TcpStream> {
    let mut stream = None;
    origin.set_nonblocking(true).unwrap();
    runtime.wait_for("request at the origin", || match origin.accept() {
        Ok((socket, _)) => {
            stream = Some(socket);
            true
        }
        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => false,
        Err(e) => panic!("accept origin: {e}"),
    });
    let socket = stream.unwrap();
    // Winsock inherits nonblocking mode from the listener.
    socket.set_nonblocking(false).unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    socket
        .set_write_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    BufReader::new(socket)
}

fn fetch(addr: SocketAddr, path: &str) -> String {
    let mut s = connect(addr);
    write!(
        s,
        "GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
    )
    .unwrap();
    let mut response = String::new();
    s.read_to_string(&mut response).unwrap();
    assert!(response.starts_with("HTTP/1.1 200"), "{response:?}");
    response.split_once("\r\n\r\n").unwrap().1.to_string()
}

#[test]
fn windows_status_tracks_worker_drain_and_reload_without_reading_config() {
    use serde_json::{Value, json};

    let mut rt = Runtime::new();
    let addr = address();
    let config = echo_config(addr, 1, "drain_timeout_ms=0");
    rt.start(&config);
    let mut old = connect(addr);
    let old_pid = echo_pid(&echo(&mut old));
    let initial = rt.status(&[
        "status",
        "--json",
        "-p",
        "aeg-maia.pid",
        "-c",
        "missing.toml",
    ]);
    assert_eq!(initial["state"], "running");
    assert_eq!(initial["active_generation"], 1);
    assert_eq!(initial["workers"][0]["pid"], old_pid);
    assert_eq!(initial["workers"][0]["state"], "active");
    assert_eq!(initial.get("last_reload"), Some(&Value::Null));

    rt.reload("invalid = [");
    rt.wait_log("master: reload rejected");
    let rejected = rt.status(&["status", "--json"]);
    assert_eq!(rejected["last_reload"]["result"], "rejected");
    assert_eq!(rejected["active_generation"], 1);
    rt.reload(&config);
    rt.wait_log("master: quiesced generation=1");
    let mut fresh = connect(addr);
    let new_pid = echo_pid(&echo(&mut fresh));
    let overlap = rt.status(&["status", "--json"]);
    assert_eq!(overlap["last_reload"]["result"], "success");
    assert_eq!(overlap["last_reload"]["generation"], 2);
    assert_eq!(overlap["active_generation"], 2);
    assert_eq!(overlap["draining_generations"], json!([1]));
    let workers = overlap["workers"].as_array().unwrap();
    assert_eq!(workers.len(), 2);
    assert!(
        workers
            .iter()
            .any(|w| w["pid"] == old_pid && w["state"] == "draining" && w["quiesced"] == true)
    );
    assert!(
        workers
            .iter()
            .any(|w| w["pid"] == new_pid && w["state"] == "active")
    );
    let output = rt.command().arg("status").output().unwrap();
    assert!(output.status.success(), "{output:?}");
    let table = String::from_utf8(output.stdout).unwrap();
    let rows: Vec<_> = table
        .lines()
        .map(|line| line.split_whitespace().collect::<Vec<_>>().join(" "))
        .collect();
    for expected in ["Active generation 2", "Draining generations 1"] {
        assert!(rows.iter().any(|row| row == expected), "{table}");
    }
    assert!(
        rows.iter()
            .any(|row| row.starts_with("Last reload ") && row.contains("success")),
        "{table}"
    );
    for (pid, state) in [(old_pid, "draining yes"), (new_pid, "active no")] {
        assert!(
            rows.iter()
                .any(|row| row.contains(&format!(" {pid} ")) && row.ends_with(state)),
            "{table}"
        );
    }
    drop(old);
    rt.wait_log("master: reaped generation=1");
    rt.control("stop");
    rt.wait_log("master: quiesced generation=2");
    let stopping = rt.status(&["status", "--json"]);
    assert_eq!(stopping["state"], "stopping");
    assert_eq!(stopping["draining_generations"], json!([2]));
    drop(fresh);
    rt.wait_exit();
    let stopped = rt.command().arg("status").output().unwrap();
    assert!(!stopped.status.success());
    assert!(stopped.stdout.is_empty());
}

#[test]
fn windows_pins_workers_across_reload_without_changing_master_affinity() {
    fn affinity(pid: u32) -> usize {
        use windows_sys::Win32::{
            Foundation::CloseHandle,
            System::Threading::{GetProcessAffinityMask, OpenProcess, PROCESS_QUERY_INFORMATION},
        };
        let (mut process, mut system) = (0, 0);
        // SAFETY: query our running child, with live outputs for both masks.
        // Close the process handle even if the query fails.
        unsafe {
            let handle = OpenProcess(PROCESS_QUERY_INFORMATION, 0, pid);
            assert!(!handle.is_null());
            let result = GetProcessAffinityMask(handle, &mut process, &mut system);
            CloseHandle(handle);
            assert_ne!(result, 0);
        }
        assert_ne!(process & system, 0);
        process & system
    }

    let mut rt = Runtime::new();
    let addr = address();
    let config = echo_config(addr, 1, "worker_cpu_affinity='auto'");
    rt.start(&config);
    let master = rt.child.as_ref().unwrap().id();
    let mask = affinity(master);
    let worker_mask = || affinity(echo_pid(&echo(&mut connect(addr))) as u32);
    assert_eq!(worker_mask(), 1usize << mask.trailing_zeros());

    let last = usize::BITS - 1 - mask.leading_zeros();
    rt.reload(&config.replace("'auto'", &format!("[{last}]")));
    rt.wait_log("master: active generation=2");
    rt.wait_log("master: reaped generation=1");
    assert_eq!(worker_mask(), 1usize << last);
    assert_eq!(affinity(master), mask);
    rt.stop();
}

#[test]
fn windows_reload_if_changed_tracks_nested_inputs_and_preserves_forced_reload() {
    let mut rt = Runtime::new();
    let addr = address();
    let conf = rt.dir.join("conf");
    fs::create_dir(&conf).unwrap();
    fs::write(conf.join("base.toml"), "include='listen.toml'\n").unwrap();
    let leaf = conf.join("listen.toml");
    let original = format!("listen=['{addr}']\n");
    fs::write(&leaf, &original).unwrap();
    rt.start("[process]\nworkers=1\n[modules.echo]\ninclude='conf/base.toml'\n");
    let first = echo_pid(&echo(&mut connect(addr)));
    let assert_skipped = || {
        const SKIP: &str = "master: reload skipped: configuration unchanged";
        let previous = rt.logs().matches(SKIP).count();
        rt.control("reload-if-changed");
        rt.wait_for(SKIP, || rt.logs().matches(SKIP).count() > previous);
        let line = echo(&mut connect(addr));
        assert!(line.contains("generation=1 "), "{line}");
        assert_eq!(echo_pid(&line), first);
    };
    assert_skipped();
    fs::write(&leaf, "listen=[").unwrap();
    rt.control("reload-if-changed");
    rt.wait_log("master: reload rejected:");
    let replacement = conf.join("replacement.toml");
    fs::write(&replacement, original).unwrap();
    fs::rename(replacement, &leaf).unwrap();
    assert_skipped();

    let next = address();
    fs::write(&leaf, format!("listen=['{next}']\n")).unwrap();
    rt.control("reload-if-changed");
    rt.wait_log("master: active generation=2");
    rt.wait_log("master: reaped generation=1");
    assert!(echo(&mut connect(next)).contains("generation=2 "));
    rt.control("reload");
    rt.wait_log("master: active generation=3");
    rt.wait_log("master: reaped generation=2");
    assert!(echo(&mut connect(next)).contains("generation=3 "));
    rt.stop();
}

#[test]
fn windows_rejects_conflicts_rolls_back_and_drains_across_reload() {
    let mut rt = Runtime::new();
    let addr = address();
    let config = echo_config(addr, 2, "drain_timeout_ms=5000");
    rt.start(&config);
    let pid = rt.dir.join("aeg-maia.pid");
    assert!(is_master_running(&pid));
    let published = fs::read(&pid).unwrap();
    assert!(fs::write(&pid, b"1\n").is_err());
    assert_eq!(fs::read(&pid).unwrap(), published);
    assert!(!rt.command().arg("run").output().unwrap().status.success());
    let mut old = connect(addr);
    let line = echo(&mut old);
    assert!(
        line.contains("generation=1") && line.contains("shared=1 "),
        "{line}"
    );
    rt.reload("not = 'valid'");
    rt.wait_log("master: reload rejected");
    assert!(echo(&mut connect(addr)).contains("generation=1"));
    let slow = echo_config(addr, 2, "drain_timeout_ms=5000\nstartup_timeout_ms=300");
    rt.reload(&(slow + "startup_delay_ms=1500\n"));
    rt.wait_log("master: rollback generation=2");
    rt.wait_for("failed candidates reaped", || {
        rt.logs().matches("master: reaped generation=2").count() == 2
    });
    assert!(echo(&mut old).contains("generation=1"));
    rt.reload(&config.replace("workers=2", "workers=1"));
    rt.wait_log("master: active generation=3");
    rt.wait_for("both old workers quiescent", || {
        rt.logs().matches("master: quiesced generation=1").count() == 2
    });
    let fresh = echo(&mut connect(addr));
    assert!(
        fresh.contains("generation=3") && fresh.contains("shared=4 "),
        "{fresh}"
    );
    assert!(echo(&mut old).contains("generation=1"));
    drop(old);
    rt.stop();
    assert!(!is_master_running(&pid));
    assert!(
        !rt.command()
            .args(["-s", "stop"])
            .output()
            .unwrap()
            .status
            .success()
    );
    assert!(!rt.logs().contains("channel failure"), "{}", rt.logs());
}

#[test]
fn windows_stops_launching_workers_at_the_generation_deadline() {
    let mut rt = Runtime::new();
    let addr = address();
    rt.start(&echo_config(addr, 1, ""));
    rt.reload(&echo_config(addr, 12, "startup_timeout_ms=1"));
    rt.wait_log("master: rollback generation=2: startup timeout");
    assert!(rt.logs().matches("master: spawned generation=2").count() < 12);
    assert!(echo(&mut connect(addr)).contains("generation=1"));
    rt.stop();
}

#[test]
fn windows_restart_reenters_worker_and_job_closes_on_master_death() {
    let mut rt = Runtime::new();
    let addr = address();
    rt.start(&echo_config(addr, 1, ""));
    assert!(echo(&mut connect(addr)).contains("shared=1 "));
    let replacement = rt
        .command()
        .args(["-s", "restart"])
        .stderr(fs::File::create(rt.dir.join("new.log")).unwrap())
        .spawn()
        .unwrap();
    let old = rt.child.replace(replacement).unwrap();
    rt.wait_child_exit(old);
    rt.wait_for("restart", || {
        fs::read_to_string(rt.dir.join("new.log"))
            .unwrap_or_default()
            .contains("active generation=1")
    });
    let line = echo(&mut connect(addr));
    assert!(line.contains("shared=1 "), "{line}");
    let worker = echo_pid(&line);
    assert!(is_alive(worker));
    windows::cleanup(rt.child.as_mut().unwrap());
    rt.wait_for("job cleanup", || !is_alive(worker));
}

#[test]
fn windows_console_break_drains_through_the_master() {
    use std::os::windows::process::CommandExt;
    use windows_sys::Win32::System::{
        Console::{CTRL_BREAK_EVENT, GenerateConsoleCtrlEvent, GetConsoleProcessList},
        Threading::CREATE_NEW_PROCESS_GROUP,
    };
    let mut id = 0;
    // SAFETY: the one-element buffer is writable. Detached test runners
    // cannot send console events. Their stop path uses named events.
    if unsafe { GetConsoleProcessList(&mut id, 1) } == 0 {
        eprintln!("no console attached, skipping Ctrl+Break");
        return;
    }
    let mut rt = Runtime::new();
    let addr = address();
    rt.write(&echo_config(addr, 1, ""));
    let child = rt
        .command()
        .arg("run")
        .creation_flags(CREATE_NEW_PROCESS_GROUP)
        .stderr(fs::File::create(rt.dir.join("stderr.log")).unwrap())
        .spawn()
        .unwrap();
    let master = child.id();
    rt.child = Some(child);
    rt.wait_log("master: active generation=1");
    let mut client = connect(addr);
    let worker = echo_pid(&echo(&mut client)) as u32;
    for group in [worker, master] {
        assert!(group > 1);
        // SAFETY: target only these two test-owned process groups.
        assert_ne!(
            unsafe { GenerateConsoleCtrlEvent(CTRL_BREAK_EVENT, group) },
            0
        );
    }
    rt.wait_log("master: quiesced generation=1");
    assert_eq!(echo_pid(&echo(&mut client)) as u32, worker);
    drop(client);
    rt.wait_exit();
    assert!(!rt.logs().contains("restart scheduled"));
}

#[test]
fn windows_check_and_run_reject_ambiguous_config_paths_before_resolution() {
    let rt = Runtime::new();
    let name = format!("missing-maia-{}.toml", std::process::id());
    for path in [format!("C:{name}"), format!(r"\{name}")] {
        for action in ["check", "run"] {
            let out = rt.command().args([action, "-c", &path]).output().unwrap();
            assert!(!out.status.success(), "{action} accepted {path}");
            let error = String::from_utf8_lossy(&out.stderr);
            assert!(
                error.contains("ambiguous Windows configuration path"),
                "{action} {path}: {error}"
            );
        }
    }
}

#[test]
fn windows_pid_alias_does_not_overwrite_the_configuration() {
    let rt = Runtime::new();
    let config = "[process]\nworkers=1\n";
    rt.write(config);
    let path = rt.dir.join("maia.toml");
    fs::hard_link(&path, rt.dir.join("aeg-maia.pid")).unwrap();
    let out = rt.command().arg("run").output().unwrap();
    assert!(!out.status.success());
    assert_eq!(fs::read_to_string(path).unwrap(), config);
}

#[test]
fn windows_logs_reject_aliases_and_follow_the_worker_generation() {
    let mut rt = Runtime::new();
    let config = |log: &str| {
        format!(
            r#"[process]
workers=1
[logging]
directory="."
format="{{message}}"
[logging.outputs]
info=["console", "file:{log}"]
"#
        )
    };
    let pid = rt.dir.join("aeg-maia.pid");
    fs::write(&pid, "prior log").unwrap();
    fs::hard_link(&pid, rt.dir.join("alias.log")).unwrap();
    rt.write(&config("alias.log"));
    let out = rt.command().arg("run").output().unwrap();
    assert!(!out.status.success());
    assert_eq!(fs::read_to_string(&pid).unwrap(), "prior log");
    fs::remove_file(rt.dir.join("alias.log")).unwrap();
    rt.start(&config("first.log"));
    fs::hard_link(rt.dir.join("maia.toml"), rt.dir.join("invalid.log")).unwrap();
    let invalid = config("invalid.log");
    rt.reload(&invalid);
    rt.wait_log("master: reload rejected");
    assert_eq!(
        fs::read_to_string(rt.dir.join("maia.toml")).unwrap(),
        invalid
    );
    rt.reload(&config("second.log"));
    rt.wait_log("master: active generation=2");
    rt.wait_log("master: reaped generation=1");
    rt.stop();
    for (generation, name) in [(1, "first.log"), (2, "second.log")] {
        let contents = fs::read_to_string(rt.dir.join(name)).unwrap();
        assert!(contents.contains("module started"), "{contents}");
        assert!(contents.contains("module stopped"), "{contents}");
        assert!(
            contents.contains(&format!("worker: draining generation={generation} slot=")),
            "{contents}"
        );
        assert_eq!(contents.matches("worker: draining generation=").count(), 1);
    }
}

#[test]
fn windows_reopen_switches_master_and_worker_logs_without_reloading() {
    let mut rt = Runtime::new();
    let addr = address();
    rt.start(&format!(
        r#"[process]
workers=1
[modules.echo]
listen=['{addr}']
[logging]
directory="."
[logging.outputs]
debug=["file:current.log"]
info=["console", "file:current.log"]
"#
    ));
    let current = rt.dir.join("current.log");
    let archive = rt.dir.join("archive.log");
    let worker = echo_pid(&echo(&mut connect(addr)));
    rt.wait_for("worker writing to original log", || {
        fs::read_to_string(&current)
            .unwrap_or_default()
            .contains("connection accepted")
    });
    fs::rename(&current, &archive).unwrap();
    rt.write("invalid = [");
    rt.control("reopen");
    rt.wait_for("master reopening current log", || current.exists());
    rt.wait_for("same worker writing to reopened log", || {
        let line = echo(&mut connect(addr));
        assert_eq!(echo_pid(&line), worker);
        assert!(line.contains("generation=1 "), "{line}");
        fs::read_to_string(&current)
            .unwrap_or_default()
            .contains("connection accepted")
    });
    rt.stop();
    let contents = fs::read_to_string(current).unwrap();
    assert!(
        contents.contains("master: reaped generation=1"),
        "{contents}"
    );
    assert!(contents.contains("module stopped"), "{contents}");
    assert!(
        !fs::read_to_string(archive)
            .unwrap()
            .contains("module stopped")
    );
    assert!(!rt.logs().contains("reload rejected"));
}

#[test]
fn windows_rotation_archives_worker_records_and_keeps_the_same_process() {
    let mut rt = Runtime::new();
    let addr = address();
    rt.start(&format!(
        r#"[process]
workers=1
[modules.echo]
listen=['{addr}']
[logging]
directory="."
[logging.outputs]
debug=["file:current.log"]
info=["console", "file:current.log"]
[logging.rotation]
max_bytes=8192
compress=true
keep=2
"#
    ));
    let current = rt.dir.join("current.log");
    let worker = echo_pid(&echo(&mut connect(addr)));
    rt.wait_for("first worker record", || {
        fs::read_to_string(&current)
            .unwrap_or_default()
            .contains("connection accepted")
    });
    fs::OpenOptions::new()
        .append(true)
        .open(&current)
        .unwrap()
        .write_all(&[b'x'; 8192])
        .unwrap();
    rt.wait_for("completed gzip", || {
        let Some(archive) = fs::read_dir(&rt.dir).unwrap().flatten().find(|entry| {
            let name = entry.file_name();
            let name = name.to_string_lossy();
            name.starts_with("current.log.maia-") && name.ends_with(".gz")
        }) else {
            return false;
        };
        let mut contents = String::new();
        flate2::read::GzDecoder::new(fs::File::open(archive.path()).unwrap())
            .read_to_string(&mut contents)
            .unwrap();
        assert!(contents.contains("connection accepted"));
        true
    });
    assert_eq!(echo_pid(&echo(&mut connect(addr))), worker);
    rt.stop();
    assert!(
        fs::read_to_string(current)
            .unwrap()
            .contains("module stopped")
    );
}

#[test]
fn windows_respawn_keeps_the_open_log_until_reload() {
    let mut rt = Runtime::new();
    let addr = address();
    let config = format!(
        r#"[process]
workers=1
[process.restart]
max_retries=1
[modules.echo]
listen=['{addr}']
[logging]
directory="."
[logging.outputs]
info=["console", "file:current.log"]
error=["console", "file:current.log"]
"#
    );
    rt.start(&config);
    let pid = echo_pid(&echo(&mut connect(addr)));
    let current = rt.dir.join("current.log");
    let archive = rt.dir.join("archive.log");
    fs::rename(&current, &archive).unwrap();
    windows::crash_worker(pid);
    rt.wait_for("replacement started on the original log", || {
        fs::read_to_string(&archive)
            .unwrap_or_default()
            .matches("[echo] module started")
            .count()
            >= 2
    });
    assert!(echo(&mut connect(addr)).contains("generation=1"));
    assert!(!current.exists());
    rt.reload(&config);
    rt.wait_log("master: active generation=2");
    rt.stop();
    assert!(
        fs::read_to_string(current)
            .unwrap()
            .contains("[echo] module started")
    );
    assert!(!rt.logs().contains("restart limit exhausted"));
}

#[test]
fn windows_http_proxy_static_and_live_route_update() {
    let mut rt = Runtime::new();
    let origin = TcpListener::bind("127.0.0.1:0").unwrap();
    let upstream = origin.local_addr().unwrap();
    let addr = address();
    fs::create_dir_all(rt.dir.join("public/files")).unwrap();
    fs::write(rt.dir.join("public/files/index.html"), "served").unwrap();
    let config = format!(
        r#"[process]
workers=2
[modules.http]
listen=["{addr}"]
[[modules.http.routes]]
path="/"
body="first"
[[modules.http.routes]]
path="/files/"
match_type="prefix"
static_root="public"
[[modules.http.routes]]
path="/api"
proxy_pass="{upstream}"
"#
    );
    rt.start(&config);
    assert_eq!(fetch(addr, "/"), "first");
    assert_eq!(fetch(addr, "/files/index.html"), "served");
    let client = std::thread::spawn(move || fetch(addr, "/api"));
    let mut socket = origin_stream(&rt, &origin);
    let request = read_head(&mut socket);
    assert!(request.starts_with("GET /api HTTP/1.1"));
    socket
        .get_mut()
        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 6\r\n\r\norigin")
        .unwrap();
    assert_eq!(client.join().unwrap(), "origin");
    rt.reload(&config.replace("first", "second"));
    rt.wait_log("master: quiesced generation=1");
    rt.wait_for("old HTTP workers", || {
        rt.logs().matches("master: quiesced generation=1").count() == 2
    });
    assert_eq!(fetch(addr, "/"), "second");
    rt.stop();
}
