#![cfg(target_os = "linux")]
//! Real HTTP masters in isolated process groups; never fork the Rust test harness.
use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::{self, BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::sync::Once;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

#[path = "http_runtime/cache.rs"]
mod cache;
#[path = "http_runtime/capacity.rs"]
mod capacity;
#[path = "http_runtime/fastcgi.rs"]
mod fastcgi;
#[path = "http_runtime/h2_client.rs"]
mod h2_client;
#[path = "http_runtime/phases.rs"]
mod phases;
#[path = "http_runtime/proxy_contention.rs"]
mod proxy_contention;
#[path = "http_runtime/proxy_protocol.rs"]
mod proxy_protocol;
#[path = "http_runtime/shared_limits.rs"]
mod shared_limits;
#[path = "http_runtime/shared_upstreams.rs"]
mod shared_upstreams;
#[path = "http_runtime/upstreams.rs"]
mod upstreams;
#[path = "common/websocket.rs"]
mod websocket;
#[path = "http_runtime/websocket_connect.rs"]
mod websocket_connect;
#[path = "http_runtime/websocket_proxy.rs"]
mod websocket_proxy;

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
        loop {
            let serial = NEXT_DIRECTORY.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!(
                "aeg-maia-http-{label}-{}-{serial}",
                std::process::id()
            ));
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

// The group is cleaned on every path, including assertions/timeouts. Subreaping
// also collects orphaned workers when container PID 1 does not reap children.
struct ManagedChild {
    child: Child,
    group: i32,
    stderr: PathBuf,
    stdout: PathBuf,
}
impl ManagedChild {
    fn spawn(directory: &Path, name: &str, args: &[&str]) -> Self {
        SUBREAPER.call_once(|| {
            // SAFETY: this changes only the test process's orphan reaping policy.
            assert_eq!(
                unsafe { libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) },
                0
            );
        });
        let stderr = directory.join(format!("{name}.stderr"));
        let stdout = directory.join(format!("{name}.stdout"));
        let open = |path: &Path| {
            OpenOptions::new()
                .create(true)
                .append(true)
                .open(path)
                .unwrap()
        };
        let child = Command::new(binary())
            .args(args)
            .current_dir(directory)
            .stdin(Stdio::null())
            .stdout(Stdio::from(open(&stdout)))
            .stderr(Stdio::from(open(&stderr)))
            .process_group(0)
            .spawn()
            .unwrap();
        Self {
            group: child.id() as i32,
            child,
            stderr,
            stdout,
        }
    }
    fn logs(&self) -> String {
        format!(
            "{}{}",
            fs::read_to_string(&self.stderr).unwrap_or_default(),
            fs::read_to_string(&self.stdout).unwrap_or_default()
        )
    }
    fn wait(&mut self) -> ExitStatus {
        poll("child exit", || self.child.try_wait().unwrap())
    }
    fn assert_running(&mut self) {
        assert!(
            self.child.try_wait().unwrap().is_none(),
            "master exited: {}",
            self.logs()
        );
    }
    fn signal_worker(&self, pid: i32, signal: i32) {
        assert!(pid > 1 && pid != self.group);
        // SAFETY: only signal a known worker of this test's dedicated child group.
        unsafe {
            assert_eq!(libc::getpgid(pid), self.group);
            assert_eq!(libc::kill(pid, signal), 0);
        }
    }
    fn signal(&self, signal: i32) {
        // SAFETY: the child id identifies our live foreground master.
        assert_eq!(unsafe { libc::kill(self.child.id() as i32, signal) }, 0);
    }
}
impl Drop for ManagedChild {
    fn drop(&mut self) {
        // SAFETY: each child has its own process group; no other test uses it.
        unsafe {
            libc::kill(-self.group, libc::SIGKILL);
        }
        let _ = self.child.wait();
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            // SAFETY: a null status is allowed and WNOHANG bounds each wait.
            let reaped = unsafe { libc::waitpid(-self.group, std::ptr::null_mut(), libc::WNOHANG) };
            if reaped < 0 || Instant::now() >= deadline {
                break;
            }
            if reaped == 0 {
                thread::sleep(Duration::from_millis(10));
            }
        }
        if thread::panicking() {
            eprintln!("child output:\n{}", self.logs());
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

fn configuration(address: SocketAddr, body: &str, hosts: &[&str]) -> String {
    let body = toml::Value::String(body.to_owned()).to_string();
    let hosts = hosts
        .iter()
        .map(|host| format!("\"{host}\""))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        r#"[process]
workers = 1
pid_file = "http.pid"
startup_timeout_ms = 3000
drain_timeout_ms = 0
kill_timeout_ms = 1000
max_draining_generations = 2
draining_overflow = "reject"
[memory]
shared_bytes = 4096
[logging]
directory = "runtime-logs"
format = "LOG|{{generation}}|{{role}}|{{target}}|{{message}}|host={{http_host}}|id={{request_id}}|uri={{uri}}|url={{request_url}}|method={{http_method}}|status={{http_status}}|path={{path}}|END"
[logging.outputs]
trace = ["null"]
debug = ["null"]
info = ["file:events.log"]
warn = ["file:events.log"]
error = ["file:events.log"]
[modules.http]
version = "v1"
listen = ["{address}"]
allowed_hosts = [{hosts}]
max_connections = 128
max_header_bytes = 16384
max_body_bytes = 65536
idle_timeout_ms = 15000
access_log = true
[[modules.http.routes]]
path = "/"
method = "GET"
status = 200
body = {body}
headers = {{ "Content-Type" = "text/plain; charset=utf-8", "X-Route" = "root" }}
[[modules.http.routes]]
path = "/health"
body = "ok\n"
[[modules.http.routes]]
path = "/json"
status = 201
body = '{{"ok":true}}'
headers = {{ "Content-Type" = "application/json", "X-Route" = "json" }}
[[modules.http.routes]]
path = "/submit"
method = "POST"
status = 202
body = "accepted"
"#
    )
}

fn with_matching_routes(mut text: String) -> String {
    // Declare weaker types first, and place longer prefixes on both sides of
    // shorter ones, to make precedence independent of file order.
    // Repeated (type, path) entries deliberately have other groups between them.
    for (match_type, path, method, body) in [
        ("regex", "/priority/.*", "GET", "regex-priority"),
        ("regex", "/health", "POST", "not-default-exact"),
        ("prefix", "/priority/long/", "GET", "long-prefix"),
        ("prefix", "/priority/", "GET", "prefix-priority"),
        ("prefix", "/priority/long/deep/", "GET", "deepest-prefix"),
        ("exact", "/priority/fixed", "GET", "exact-priority"),
        ("prefix", "/priority/long/", "POST", "long-prefix-post"),
        ("prefix", "/priority/", "POST", "short-prefix-post"),
        ("prefix", "/priority/", "DELETE", "short-prefix-delete"),
        ("regex", "/priority/.*", "PUT", "regex-fallback"),
        ("regex", "/ordered/[0-9]+", "GET", "first-regex"),
        ("regex", "/ordered/.*", "DELETE", "later-regex"),
        ("regex", "/ordered/[0-9]+", "POST", "first-regex-post"),
        ("prefix", "/api", "GET", "api-prefix"),
        ("prefix", "/assets/", "GET", "asset-tree"),
        (
            "prefix",
            "/literal/:name/{name}/*",
            "GET",
            "static :name {name}",
        ),
        ("regex", "/reports/[0-9]+", "GET", "numeric-report"),
        ("regex", "/branch/(red|blue)", "GET", "branch-alternative"),
    ] {
        let path = toml::Value::String(path.to_owned());
        let body = toml::Value::String(body.to_owned());
        text.push_str(&format!(
            "\n[[modules.http.routes]]\nmatch_type = \"{match_type}\"\npath = {path}\nmethod = \"{method}\"\nbody = {body}\n"
        ));
    }
    text
}

struct Runtime {
    // Drop the child before removing the configuration/log directory.
    master: ManagedChild,
    directory: TempDirectory,
    address: SocketAddr,
}
impl Drop for Runtime {
    fn drop(&mut self) {
        if thread::panicking() {
            eprintln!("HTTP runtime events:\n{}", self.logs());
        }
    }
}
impl Runtime {
    fn start(label: &str, body: &str, hosts: &[&str]) -> Self {
        Self::start_configured(label, body, hosts, |text| text)
    }
    fn start_configured(
        label: &str,
        body: &str,
        hosts: &[&str],
        configure: impl FnOnce(String) -> String,
    ) -> Self {
        Self::start_in(TempDirectory::new(label), body, hosts, configure)
    }
    fn start_in(
        directory: TempDirectory,
        body: &str,
        hosts: &[&str],
        configure: impl FnOnce(String) -> String,
    ) -> Self {
        let reservation = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = reservation.local_addr().unwrap();
        fs::write(
            directory.0.join("http.toml"),
            configure(configuration(address, body, hosts)),
        )
        .unwrap();
        drop(reservation);
        let master = ManagedChild::spawn(&directory.0, "master", &["run", "-c", "http.toml"]);
        let mut runtime = Self {
            master,
            directory,
            address,
        };
        runtime.wait_generation(1);
        runtime
    }
    fn logs(&self) -> String {
        fs::read_to_string(self.directory.0.join("runtime-logs/events.log")).unwrap_or_default()
    }
    fn wait_log(&mut self, text: &str) -> String {
        poll(text, || {
            self.master.assert_running();
            let logs = self.logs();
            logs.contains(text).then_some(logs)
        })
    }
    fn wait_generation(&mut self, generation: u64) {
        // Match a delimited message, not ends_with: HTTP fields follow it.
        self.wait_log(&format!("|master: active generation={generation}|"));
    }
    fn write_config(&self, text: &str) {
        fs::write(self.directory.0.join("http.toml"), text).unwrap();
    }
    fn successor(&self) -> ManagedChild {
        ManagedChild::spawn(
            &self.directory.0,
            "successor",
            &["-s", "upgrade", "-c", "http.toml", "-p", "http.pid"],
        )
    }
    fn upgrade(&mut self) -> ManagedChild {
        // Both masters append to the same log, and generation numbers can repeat.
        let active = "master: active generation=";
        let logs = self.logs();
        let before = logs.matches(active).count();
        let workers = logs.matches("master: spawned generation=").count();
        let next = self.successor();
        let previous = std::mem::replace(&mut self.master, next);
        self.wait_log(&format!(
            "master: binary upgrade committed pid={}, draining",
            self.master.child.id()
        ));
        poll(
            "successor activation and predecessor listener quiescence",
            || {
                self.master.assert_running();
                let logs = self.logs();
                (logs.matches(active).count() > before
                    && logs.matches("worker: draining generation=").count() == workers)
                    .then_some(())
            },
        );
        previous
    }
    fn connect(&self) -> Client {
        Client::connect(self.address).unwrap()
    }
    fn connect_h2(&self) -> h2_client::H2Client<TcpStream> {
        h2_client::H2Client::new(self.connect().0.into_inner(), false)
    }
    fn exchange(&self, request: &str, head: bool) -> Response {
        let mut client = self.connect();
        client.send(request);
        client.response(head)
    }
    fn stop(&mut self) {
        self.master.signal(libc::SIGQUIT);
        assert!(
            self.master.wait().success(),
            "{}\n{}",
            self.master.logs(),
            self.logs()
        );
    }
}

#[derive(Debug)]
struct Response {
    version: String,
    status: u16,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
    chunk_sizes: Vec<usize>,
}
impl Response {
    fn header(&self, name: &str) -> &str {
        self.headers
            .get(name)
            .unwrap_or_else(|| panic!("missing {name}: {self:?}"))
    }
}
struct Client(BufReader<TcpStream>);
impl Client {
    fn connect(address: SocketAddr) -> io::Result<Self> {
        let stream = TcpStream::connect_timeout(&address, Duration::from_millis(250))?;
        Self::from_stream(stream)
    }
    fn from_stream(stream: TcpStream) -> io::Result<Self> {
        stream.set_read_timeout(Some(Duration::from_secs(2)))?;
        stream.set_write_timeout(Some(Duration::from_secs(2)))?;
        Ok(Self(BufReader::new(stream)))
    }
    fn send(&mut self, text: &str) {
        self.0.get_mut().write_all(text.as_bytes()).unwrap();
    }
    fn headers(&mut self) -> BTreeMap<String, String> {
        let mut line = String::new();
        let mut headers = BTreeMap::new();
        loop {
            line.clear();
            assert!(self.0.read_line(&mut line).unwrap() > 0, "EOF in headers");
            if line == "\r\n" {
                break;
            }
            let (name, value) = line.trim_end_matches("\r\n").split_once(':').unwrap();
            assert!(
                headers
                    .insert(name.to_ascii_lowercase(), value.trim().to_owned())
                    .is_none(),
                "duplicate header: {line:?}"
            );
            assert!(headers.len() < 100);
        }
        headers
    }
    fn read_chunk(&mut self, body: &mut Vec<u8>, limit: usize) -> usize {
        let mut line = String::new();
        assert!(
            self.0.read_line(&mut line).unwrap() > 0,
            "EOF in chunk size"
        );
        assert!(line.ends_with("\r\n"), "invalid chunk size: {line:?}");
        let size = line.trim_end_matches("\r\n").split(';').next().unwrap();
        let size = usize::from_str_radix(size, 16).unwrap();
        if size == 0 {
            loop {
                line.clear();
                assert!(
                    self.0.read_line(&mut line).unwrap() > 0,
                    "EOF in chunk trailers"
                );
                if line == "\r\n" {
                    return 0;
                }
                assert!(line.ends_with("\r\n") && line.contains(':'));
            }
        }
        assert!(size <= limit - body.len(), "body too large");
        let start = body.len();
        body.resize(start + size, 0);
        self.0.read_exact(&mut body[start..]).unwrap();
        let mut ending = [0; 2];
        self.0.read_exact(&mut ending).unwrap();
        assert_eq!(&ending, b"\r\n");
        size
    }
    fn response(&mut self, head: bool) -> Response {
        let mut line = String::new();
        assert!(
            self.0.read_line(&mut line).unwrap() > 0,
            "EOF before HTTP status"
        );
        assert!(line.starts_with("HTTP/1."), "invalid status line: {line:?}");
        let version = line.split_whitespace().next().unwrap().to_owned();
        let status = line.split_whitespace().nth(1).unwrap().parse().unwrap();
        let headers = self.headers();
        let mut body = Vec::new();
        let mut chunk_sizes = Vec::new();
        if !head && !matches!(status, 100..=199 | 204 | 304) {
            if let Some(encoding) = headers.get("transfer-encoding") {
                assert_eq!(encoding, "chunked");
                assert!(!headers.contains_key("content-length"));
                loop {
                    let size = self.read_chunk(&mut body, 1024 * 1024);
                    if size == 0 {
                        break;
                    }
                    chunk_sizes.push(size);
                }
            } else {
                let length: usize = headers
                    .get("content-length")
                    .expect("bounded response length")
                    .parse()
                    .unwrap();
                assert!(length <= 1024 * 1024);
                body.resize(length, 0);
                self.0.read_exact(&mut body).unwrap();
            }
        }
        Response {
            version,
            status,
            headers,
            body,
            chunk_sizes,
        }
    }
    fn assert_closed(&mut self) {
        let mut byte = [0];
        match self.0.read(&mut byte) {
            Ok(0) => {}
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::ConnectionReset | io::ErrorKind::BrokenPipe
                ) => {}
            result => panic!("expected closed connection with no extra response, got {result:?}"),
        }
    }
    fn assert_no_response_yet(&mut self) {
        self.0
            .get_mut()
            .set_read_timeout(Some(Duration::from_millis(100)))
            .unwrap();
        let mut byte = [0];
        let error = self
            .0
            .read(&mut byte)
            .expect_err("incomplete body must not dispatch");
        assert!(
            matches!(
                error.kind(),
                io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
            ),
            "{error}"
        );
        self.0
            .get_mut()
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
    }
}

fn two_workers(text: &str) -> String {
    text.replace("workers = 1", "workers = 2")
        .replace("LOG|{generation}", "LOG|{slot}|{pid}|{generation}")
}

fn wait_for_admission(runtime: &Runtime, description: &str) -> Client {
    poll(description, || {
        let mut client = runtime.connect();
        let stream = client.0.get_ref();
        stream
            .set_read_timeout(Some(Duration::from_millis(100)))
            .unwrap();
        match stream.peek(&mut [0]) {
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                ) =>
            {
                stream
                    .set_read_timeout(Some(Duration::from_secs(2)))
                    .unwrap();
                Some(client)
            }
            _ => {
                assert_eq!(client.response(false).status, 503);
                None
            }
        }
    })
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

fn worker_clients(runtime: &mut Runtime) -> [Client; 2] {
    let (first, id) = local_request(runtime);
    let (slot, pid) = worker_id(runtime, &id);
    // No other connection is arriving. The completed request and its access
    // log are both outside the accept mutex. Resume before testing the group.
    runtime.master.signal_worker(pid, libc::SIGSTOP);
    poll("worker stopped", || {
        let status = fs::read_to_string(format!("/proc/{pid}/status")).unwrap();
        status
            .lines()
            .any(|line| line.starts_with("State:\tT"))
            .then_some(())
    });
    let (second, id) = local_request(runtime);
    runtime.master.signal_worker(pid, libc::SIGCONT);
    let (other_slot, other_pid) = worker_id(runtime, &id);
    assert_ne!(slot, other_slot);
    assert_ne!(pid, other_pid);
    [first, second]
}

fn replace_worker(runtime: &mut Runtime, slot: usize, pid: i32) {
    runtime.master.signal_worker(pid, libc::SIGKILL);
    runtime.wait_log(&format!(" pid={pid} status={}|", libc::SIGKILL));
    let marker = format!("master: spawned generation=1 slot={slot} ");
    poll("same-generation worker replacement", || {
        runtime.master.assert_running();
        let logs = runtime.logs();
        (logs.matches(&marker).count() == 2 && logs.matches("|HTTP module started|").count() == 3)
            .then_some(())
    });
}

#[test]
fn websocket_upgrades_a_reused_connection_and_rejects_invalid_clients() {
    let mut runtime = Runtime::start_configured("ws", "root", &["localhost"], websocket::configure);
    let mut client = runtime.connect();
    client.send("GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n");
    assert_eq!(client.response(false).status, 200);
    websocket::exercise_echo(client.0);
    runtime.wait_log("|status=101|path=/ws|");

    let unsupported = websocket::UPGRADE.replace("Version: 13", "Version: 12");
    let response = runtime.exchange(&unsupported, false);
    assert_eq!(response.status, 426);
    assert_eq!(response.header("sec-websocket-version"), "13");

    let mut invalid = runtime.connect();
    invalid.send(websocket::UPGRADE);
    assert_eq!(invalid.response(false).status, 101);
    invalid.0.get_mut().write_all(&[0x81, 0]).unwrap(); // Unmasked client text.
    let close = websocket::receive(&mut invalid.0, 8);
    assert_eq!(&close[..2], &1002_u16.to_be_bytes());
    invalid.assert_closed();
    runtime.stop();
}

#[test]
fn websocket_upgrade_after_a_warm_static_get_preserves_pipelined_frames() {
    let directory = TempDirectory::new("ws-static");
    let site = directory.0.join("site");
    fs::create_dir(&site).unwrap();
    fs::write(site.join("tiny.txt"), b"small file").unwrap();
    let mut runtime = Runtime::start_in(directory, "root", &["localhost"], |text| {
        websocket::configure(text.replace("access_log = true", "access_log = false"))
            + "\n[[modules.http.routes]]\npath = \"/tiny.txt\"\nstatic_root = \"site\"\n"
    });
    let mut client = runtime.connect();
    let get = "GET /tiny.txt HTTP/1.1\r\nHost: localhost\r\n\r\n";
    client.send(get);
    let cold = client.response(false);
    assert_eq!(cold.status, 200);
    assert_eq!(cold.body, b"small file");

    // The second GET can use inline sendfile. No further client write
    // should be needed to drive the upgrade or the first echo.
    let mut pipeline = format!("{get}{}", websocket::UPGRADE).into_bytes();
    websocket::send(&mut pipeline, 0x81, b"hello");
    client.0.get_mut().write_all(&pipeline).unwrap();
    let warm = client.response(false);
    assert_eq!(warm.status, 200);
    assert_eq!(warm.body, cold.body);
    let upgrade = websocket::switching(&mut client.0);
    assert_ne!(warm.header("x-request-id"), upgrade["x-request-id"]);
    assert_eq!(websocket::receive(&mut client.0, 1), b"hello");

    let close = 1000_u16.to_be_bytes();
    websocket::send(client.0.get_mut(), 0x88, &close);
    assert_eq!(websocket::receive(&mut client.0, 8), close);
    client.assert_closed();
    runtime.stop();
}

#[test]
fn websocket_reload_closes_open_sessions_and_reaps_the_old_worker() {
    let mut runtime = Runtime::start_configured("ws-drain", "old", &["*"], websocket::configure);
    let mut client = runtime.connect();
    client.send(websocket::UPGRADE);
    assert_eq!(client.response(false).status, 101);

    runtime.write_config(&configuration(runtime.address, "new", &["*"]));
    runtime.master.signal(libc::SIGHUP);
    runtime.wait_generation(2);
    let close = websocket::receive(&mut client.0, 8);
    assert_eq!(&close[..2], &1001_u16.to_be_bytes());
    websocket::send(client.0.get_mut(), 0x88, &close);
    client.assert_closed();
    runtime.wait_log("master: reaped generation=1 ");
    runtime.stop();
}

#[test]
fn get_head_query_status_headers_and_utf8_body() {
    let mut runtime = Runtime::start("responses", "hello café\n", &["*"]);
    let root = runtime.exchange(
        "GET /?q=hello HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        false,
    );
    assert_eq!(root.status, 200);
    assert_eq!(root.body, "hello café\n".as_bytes());
    assert_eq!(root.header("content-length"), root.body.len().to_string());
    assert_eq!(root.header("content-type"), "text/plain; charset=utf-8");
    assert_eq!(root.header("x-route"), "root");
    let mut pipeline = runtime.connect();
    pipeline.send("HEAD /?head=yes HTTP/1.1\r\nHost: localhost\r\n\r\nGET /json?x=1 HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    let head = pipeline.response(true);
    assert_eq!(head.status, 200);
    assert!(head.body.is_empty());
    assert_eq!(head.header("content-length"), root.header("content-length"));
    let json = pipeline.response(false);
    assert_eq!(json.status, 201);
    assert_eq!(json.body, br#"{"ok":true}"#);
    assert_eq!(json.header("content-type"), "application/json");
    assert_eq!(json.header("x-route"), "json");
    pipeline.assert_closed();
    drop(pipeline);
    runtime.stop();
}

#[test]
fn reverse_proxy_omits_untrusted_forwarded_host_by_default() {
    let origin = TcpListener::bind("127.0.0.1:0").unwrap();
    origin.set_nonblocking(true).unwrap();
    let mut runtime = Runtime::start_configured("proxy-host", "root", &["*"], |text| {
        text.replace("allowed_hosts = [\"*\"]\n", "")
            + &format!(
                "\n[[modules.http.routes]]\npath = '/api'\nproxy_pass = '{}'\n",
                origin.local_addr().unwrap()
            )
    });
    let mut client = runtime.connect();
    client.send(concat!(
        "GET /api HTTP/1.1\r\nHost: evil.example\r\nConnection: close\r\n",
        "X-Forwarded-Host: forged\r\nX_Forwarded_Host: forged\r\n\r\n",
    ));
    let (mut upstream, headers) = upstream_request(&origin, "GET /api");
    assert!(!headers.contains_key("x-forwarded-host"), "{headers:?}");
    assert!(!headers.contains_key("x_forwarded_host"), "{headers:?}");
    assert_eq!(headers["x-forwarded-proto"], "http");
    upstream.send("HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n");
    assert_eq!(client.response(false).status, 204);
    runtime.stop();
}

#[test]
fn reverse_proxy_preserves_targets_and_keeps_slow_requests_isolated() {
    let (mut runtime, origin) = reverse_proxy_runtime();
    let mut client = runtime.connect();
    client.send(concat!(
        "GET /api/%61?name=a%20b&part=1 HTTP/1.1\r\nHost: edge.test:8080\r\n",
        "Connection: keep-alive, X-Local\r\nX-Local: remove\r\nKeep-Alive: timeout=60\r\n",
        "TE: trailers\r\nX-Public: keep\r\nX-Forwarded-For: 192.0.2.5\r\n",
        "X-Forwarded-Proto: https\r\nX-Forwarded-Host: invalid.test\r\n\r\n",
        "HEAD /api/page HTTP/1.1\r\nHost: edge.test\r\n\r\n",
        "GET /health HTTP/1.1\r\nHost: edge.test\r\nConnection: close\r\n\r\n",
    ));
    let (mut upstream, headers) = upstream_request(&origin, "GET /api/%61?name=a%20b&part=1");
    assert_eq!(headers["x-public"], "keep");
    assert_eq!(headers["x-forwarded-for"], "127.0.0.1");
    assert_eq!(headers["x-forwarded-proto"], "http");
    assert_eq!(headers["x-forwarded-host"], "edge.test:8080");
    for name in ["x-local", "keep-alive", "te"] {
        assert!(!headers.contains_key(name), "{headers:?}");
    }

    // Keep the origin silent while the same worker handles unrelated clients.
    for (request, status) in [
        ("GET /health", 200),
        ("GET /outside", 404),
        ("GET /api/private", 405),
        ("DELETE /api/private", 403),
    ] {
        let response = runtime.exchange(
            &format!("{request} HTTP/1.1\r\nHost: edge.test\r\nConnection: close\r\n\r\n"),
            false,
        );
        assert_eq!(response.status, status, "{request}");
    }
    upstream.send(concat!(
        "HTTP/1.1 201 Created\r\nConnection: close, X-Hop\r\nX-Hop: remove\r\n",
        "X-Origin: keep\r\nContent-Length: 5\r\n\r\nhello",
    ));
    drop(upstream);
    let created = client.response(false);
    assert_eq!(created.status, 201);
    assert_eq!(created.body, b"hello");
    assert_eq!(created.header("x-origin"), "keep");
    assert!(!created.headers.contains_key("x-hop"));
    assert_ne!(
        created.headers.get("connection").map(String::as_str),
        Some("close")
    );

    let (mut upstream, _) = upstream_request(&origin, "HEAD /api/page");
    upstream.send("HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 98765\r\n\r\n");
    drop(upstream);
    let head = client.response(true);
    assert_eq!(head.status, 200);
    assert_eq!(head.header("content-length"), "98765");
    assert_eq!(client.response(false).body, b"ok\n");
    client.assert_closed();
    runtime.stop();
}

fn reverse_proxy_runtime() -> (Runtime, TcpListener) {
    reverse_proxy_runtime_for("127.0.0.1")
}

fn reverse_proxy_runtime_for(host: &str) -> (Runtime, TcpListener) {
    let origin = TcpListener::bind("127.0.0.1:0").unwrap();
    origin.set_nonblocking(true).unwrap();
    let address = format!("{host}:{}", origin.local_addr().unwrap().port());
    let runtime = Runtime::start_configured("reverse-proxy", "root", &["edge.test"], |text| {
        let mut text = text.replace(
            "max_body_bytes = 65536",
            "max_body_bytes = 2097152\nmax_buffer_bytes = 65536",
        );
        for (method, path) in [("GET", "/api/"), ("POST", "/api/"), ("GET", "/files/")] {
            text.push_str(&format!(
                r#"
[[modules.http.routes]]
match_type = "prefix"
path = "{path}"
method = "{method}"
proxy_pass = "{address}"
"#
            ));
        }
        text.push_str(
            r#"
[[modules.http.routes]]
path = "/api/private"
method = "DELETE"
status = 403
"#,
        );
        text
    });
    (runtime, origin)
}

fn accept_upstream(listener: &TcpListener) -> Client {
    let stream = poll("upstream connection", || match listener.accept() {
        Ok((stream, _)) => Some(stream),
        Err(error) if error.kind() == io::ErrorKind::WouldBlock => None,
        Err(error) => panic!("accept upstream: {error}"),
    });
    Client::from_stream(stream).unwrap()
}

fn read_upstream_request(peer: &mut Client, target: &str, host: &str) -> BTreeMap<String, String> {
    let mut line = String::new();
    peer.0.read_line(&mut line).unwrap();
    assert_eq!(line, format!("{target} HTTP/1.1\r\n"));
    let headers = peer.headers();
    assert_eq!(headers["host"], host);
    assert!(
        headers["connection"].eq_ignore_ascii_case("keep-alive"),
        "{headers:?}"
    );
    headers
}

fn upstream_request(listener: &TcpListener, target: &str) -> (Client, BTreeMap<String, String>) {
    let mut peer = accept_upstream(listener);
    let headers = read_upstream_request(
        &mut peer,
        target,
        &listener.local_addr().unwrap().to_string(),
    );
    (peer, headers)
}

#[test]
fn reverse_proxy_reuses_one_origin_socket_across_clients_methods_and_routes() {
    for host in ["127.0.0.1", "localhost"] {
        let (mut runtime, origin) = reverse_proxy_runtime_for(host);
        let authority = format!("{host}:{}", origin.local_addr().unwrap().port());
        let mut accepted = None;
        for (target, extra, reply, expected) in [
            (
                "GET /api/one?q=1",
                "\r\n",
                "Content-Length: 3\r\n\r\none",
                "one",
            ),
            (
                "POST /api/upload",
                "Content-Length: 3\r\n\r\ntwo",
                "Transfer-Encoding: chunked\r\n\r\n3\r\ntwo\r\n0\r\n\r\n",
                "two",
            ),
            ("HEAD /files/page", "\r\n", "Content-Length: 99\r\n\r\n", ""),
            (
                "GET /files/page",
                "\r\n",
                "Content-Length: 4\r\n\r\nlast",
                "last",
            ),
        ] {
            let mut client = runtime.connect();
            client.send(&format!(
                "{target} HTTP/1.1\r\nHost: edge.test\r\nConnection: close\r\n{extra}"
            ));
            // Only accept once. The origin must see all requests on this socket,
            // despite clients closing, changing method or selecting another route.
            let upstream = accepted.get_or_insert_with(|| accept_upstream(&origin));
            let headers = read_upstream_request(upstream, target, &authority);
            if target.starts_with("POST ") {
                assert_eq!(headers["content-length"], "3");
                let mut upload = [0; 3];
                upstream.0.read_exact(&mut upload).unwrap();
                assert_eq!(&upload, b"two");
            }
            upstream.send(&format!("HTTP/1.1 200 OK\r\n{reply}"));
            let response = client.response(target.starts_with("HEAD "));
            assert_eq!(response.status, 200);
            assert_eq!(response.body, expected.as_bytes());
            if target.starts_with("HEAD ") {
                assert_eq!(response.header("content-length"), "99");
            }
            client.assert_closed();
        }
        assert_eq!(
            origin.accept().unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        runtime.stop();
    }
}

#[test]
fn reverse_proxy_separates_virtual_hosts_and_evicts_the_oldest_idle_socket() {
    let origin = TcpListener::bind("127.0.0.1:0").unwrap();
    origin.set_nonblocking(true).unwrap();
    let port = origin.local_addr().unwrap().port();
    let mut runtime = Runtime::start_configured("proxy-hosts", "root", &["*"], |text| {
        let text = text.replace(
            "max_body_bytes = 65536",
            "max_body_bytes = 65536\nproxy_pool_max_idle = 1",
        );
        format!(
            "{text}\n[[modules.http.routes]]\npath = '/numeric'\nproxy_pass = '127.0.0.1:{port}'\n\
            [[modules.http.routes]]\npath = '/name'\nproxy_pass = 'LOCALHOST:{port}'\n"
        )
    });
    let mut previous: Option<Client> = None;
    for (path, host) in [("/numeric", "127.0.0.1"), ("/name", "localhost")] {
        let mut client = runtime.connect();
        client.send(&format!(
            "GET {path} HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n"
        ));
        let mut peer = accept_upstream(&origin);
        read_upstream_request(&mut peer, &format!("GET {path}"), &format!("{host}:{port}"));
        peer.send("HTTP/1.1 204 No Content\r\n\r\n");
        assert_eq!(client.response(false).status, 204);
        if let Some(mut older) = previous.replace(peer) {
            older.assert_closed();
        }
    }
    // The most recent origin remains available until worker shutdown.
    let mut client = runtime.connect();
    client.send("GET /name HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n");
    let mut peer = previous.unwrap();
    read_upstream_request(&mut peer, "GET /name", &format!("localhost:{port}"));
    peer.send("HTTP/1.1 204 No Content\r\n\r\n");
    assert_eq!(client.response(false).status, 204);
    runtime.stop();
    peer.assert_closed();
}

#[test]
fn reverse_proxy_retires_idle_sockets_without_a_followup_request() {
    for (settings, stays_open) in [
        ("proxy_pool_max_idle = 0", false),
        ("proxy_pool_idle_timeout_ms = 500", true),
    ] {
        let origin = TcpListener::bind("127.0.0.1:0").unwrap();
        origin.set_nonblocking(true).unwrap();
        let address = origin.local_addr().unwrap();
        let mut runtime = Runtime::start_configured("proxy-expiry", "root", &["*"], |text| {
            let text = text.replace(
                "max_body_bytes = 65536",
                &format!("max_body_bytes = 65536\n{settings}"),
            );
            format!("{text}\n[[modules.http.routes]]\npath = '/idle'\nproxy_pass = '{address}'\n")
        });
        let mut client = runtime.connect();
        client.send("GET /idle HTTP/1.1\r\nHost: test\r\n\r\n");
        let (mut peer, _) = upstream_request(&origin, "GET /idle");
        peer.send("HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n");
        assert_eq!(client.response(false).status, 200);
        if stays_open {
            peer.assert_no_response_yet();
        }
        peer.assert_closed();
        client.send("GET /health HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n");
        assert_eq!(client.response(false).body, b"ok\n");
        runtime.stop();
    }
}

#[test]
fn reverse_proxy_keeps_busy_origin_sockets_out_of_the_pool() {
    let (mut runtime, origin) = reverse_proxy_runtime();
    let mut first = runtime.connect();
    first.send("GET /api/slow HTTP/1.1\r\nHost: edge.test\r\nConnection: close\r\n\r\n");
    let (mut slow, _) = upstream_request(&origin, "GET /api/slow");
    slow.send("HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nsl");
    assert_eq!(first.response(true).status, 200);
    let mut half = [0; 2];
    first.0.read_exact(&mut half).unwrap();
    assert_eq!(&half, b"sl");

    // While the first body is incomplete a second request to the same origin
    // must use a second TCP connection and be able to finish independently.
    let mut second = runtime.connect();
    second.send("GET /api/fast HTTP/1.1\r\nHost: edge.test\r\nConnection: close\r\n\r\n");
    let (mut fast, _) = upstream_request(&origin, "GET /api/fast");
    fast.send("HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nfast");
    assert_eq!(second.response(false).body, b"fast");
    second.assert_closed();
    slow.send("ow");
    first.0.read_exact(&mut half).unwrap();
    assert_eq!(&half, b"ow");
    first.assert_closed();
    runtime.stop();
}

fn assert_fresh_upstream(runtime: &Runtime, origin: &TcpListener) {
    let mut client = runtime.connect();
    client.send("GET /api/fresh HTTP/1.1\r\nHost: edge.test\r\nConnection: close\r\n\r\n");
    let (mut upstream, _) = upstream_request(origin, "GET /api/fresh");
    upstream.send("HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 5\r\n\r\nfresh");
    assert_eq!(client.response(false).body, b"fresh");
    client.assert_closed();
    upstream.assert_closed();
}

#[test]
fn reverse_proxy_discards_closing_and_dirty_origin_sockets() {
    let (mut runtime, origin) = reverse_proxy_runtime();
    for reply in [
        "Connection: close\r\nContent-Length: 2\r\n\r\nok",
        "Content-Length: 2\r\n\r\nokextra",
        "Transfer-Encoding: chunked\r\n\r\n2\r\nok\r\n0\r\n\r\nextra",
    ] {
        let mut client = runtime.connect();
        client.send("GET /api/first HTTP/1.1\r\nHost: edge.test\r\nConnection: close\r\n\r\n");
        let (mut upstream, _) = upstream_request(&origin, "GET /api/first");
        upstream.send(&format!("HTTP/1.1 200 OK\r\n{reply}"));
        assert_eq!(client.response(false).body, b"ok");
        client.assert_closed();
        assert_fresh_upstream(&runtime, &origin);
        upstream.assert_closed();
    }
    // A clean socket can also become unusable *after* it enters the pool.
    for eof in [true, false] {
        let mut client = runtime.connect();
        client.send("GET /api/idle HTTP/1.1\r\nHost: edge.test\r\nConnection: close\r\n\r\n");
        let (mut upstream, _) = upstream_request(&origin, "GET /api/idle");
        upstream.send("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok");
        assert_eq!(client.response(false).body, b"ok");
        client.assert_closed();
        if eof {
            upstream
                .0
                .get_mut()
                .shutdown(std::net::Shutdown::Write)
                .unwrap();
        } else {
            upstream.send("HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nstale");
        }
        assert_fresh_upstream(&runtime, &origin);
        upstream.assert_closed();
    }
    runtime.stop();
}

#[test]
fn reverse_proxy_streams_both_directions_before_the_message_is_complete() {
    const BLOCK: usize = 64 * 1024;
    const BLOCKS: u8 = 17;
    // The first byte accompanies the head. Both ends must then make progress
    // without the rest of the message. The proxy can choose new chunk boundaries.
    fn relay(sender: &mut Client, receiver: &mut Client, chunked: bool) {
        let mut actual = Vec::with_capacity(BLOCK);
        for n in 0..=BLOCKS {
            if n > 0 {
                if chunked {
                    sender.send(&format!("{BLOCK:x}\r\n"));
                }
                sender.0.get_mut().write_all(&[n; BLOCK]).unwrap();
                if chunked {
                    sender.send("\r\n");
                }
            }
            let length = if n == 0 { 1 } else { BLOCK };
            actual.clear();
            if chunked {
                while actual.len() < length {
                    assert_ne!(receiver.read_chunk(&mut actual, length), 0);
                }
            } else {
                actual.resize(length, 0);
                receiver.0.read_exact(&mut actual).unwrap();
            }
            assert!(actual.iter().all(|&b| b == n), "corrupt block {n}");
        }
        if chunked {
            sender.send("0\r\n\r\n");
            assert_eq!(receiver.read_chunk(&mut Vec::new(), 0), 0);
        }
    }

    let (mut runtime, origin) = reverse_proxy_runtime();
    let length = (BLOCK * usize::from(BLOCKS) + 1).to_string();
    for chunked in [false, true] {
        let (field, value, first) = if chunked {
            ("transfer-encoding", "chunked", "1\r\n\0\r\n")
        } else {
            ("content-length", length.as_str(), "\0")
        };
        let mut client = runtime.connect();
        client.send(&format!(
            "POST /api/upload HTTP/1.1\r\nHost: edge.test\r\nExpect: 100-continue\r\n{field}: {value}\r\n\r\n"
        ));
        assert_eq!(client.response(false).status, 100);
        client.send(first);
        let (mut upstream, headers) = upstream_request(&origin, "POST /api/upload");
        assert!(!headers.contains_key("expect"));
        assert_eq!(headers[field], value);
        assert_eq!(headers.contains_key("content-length"), !chunked);
        assert_eq!(headers.contains_key("transfer-encoding"), chunked);
        relay(&mut client, &mut upstream, chunked);
        client.send("GET /health HTTP/1.1\r\nHost: edge.test\r\nConnection: close\r\n\r\n");
        upstream.send(&format!(
            "HTTP/1.1 200 OK\r\nConnection: close\r\n{field}: {value}\r\n\r\n{first}"
        ));
        // Read only the head so the client can consume each block before the
        // origin writes the next one, even for responses larger than 1 MiB.
        let response = client.response(true);
        assert_eq!(response.status, 200);
        assert_eq!(response.header(field), value);
        assert_eq!(response.headers.contains_key("content-length"), !chunked);
        assert_eq!(response.headers.contains_key("transfer-encoding"), chunked);
        relay(&mut upstream, &mut client, chunked);
        drop(upstream);
        assert_eq!(client.response(false).body, b"ok\n");
        client.assert_closed();
    }
    runtime.stop();
}

#[test]
fn reverse_proxy_http1_duplex_alternates_chunks_and_preserves_repeated_trailers() {
    fn piece(receiver: &mut Client, expected: &[u8]) {
        let mut body = Vec::new();
        while body.len() < expected.len() {
            assert_ne!(receiver.read_chunk(&mut body, expected.len()), 0);
        }
        assert_eq!(body, expected);
    }

    fn trailers(receiver: &mut Client, name: &str) {
        // The ordinary response helper consumes and discards trailer lines.
        let mut lines = String::new();
        for _ in 0..4 {
            assert_ne!(receiver.0.read_line(&mut lines).unwrap(), 0);
        }
        assert_eq!(
            lines.to_ascii_lowercase(),
            format!("0\r\n{name}: first\r\n{name}: second\r\n\r\n")
        );
    }

    let (mut runtime, origin) = reverse_proxy_runtime();
    for malformed in [false, true] {
        let mut client = runtime.connect();
        client.send(concat!(
            "POST /api/chat HTTP/1.1\r\nHost: edge.test\r\nTransfer-Encoding: chunked\r\n",
            "TE: trailers\r\nConnection: TE\r\nTrailer: X-Upload\r\n\r\n3\r\none\r\n",
        ));
        let mut peer = accept_upstream(&origin);
        let mut line = String::new();
        peer.0.read_line(&mut line).unwrap();
        assert_eq!(line, "POST /api/chat HTTP/1.1\r\n");
        let headers = peer.headers();
        assert_eq!(headers["transfer-encoding"], "chunked");
        assert_eq!(headers["te"], "trailers");
        assert!(
            headers["connection"]
                .split(',')
                .any(|token| token.trim().eq_ignore_ascii_case("te"))
        );
        assert!(headers["trailer"].eq_ignore_ascii_case("x-upload"));
        assert!(!headers.contains_key("x-upload"));
        piece(&mut peer, b"one");
        peer.send(concat!(
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n",
            "Trailer: X-Result\r\nConnection: close\r\n\r\n3\r\nack\r\n",
        ));
        let response = client.response(true);
        assert_eq!(response.status, 200);
        assert_eq!(response.header("transfer-encoding"), "chunked");
        assert!(!response.headers.contains_key("x-result"));
        assert!(response.header("trailer").eq_ignore_ascii_case("x-result"));
        piece(&mut client, b"ack");
        if malformed {
            // A committed response can only be aborted. Neither a new status
            // nor a fabricated end-of-message may reach the other endpoint.
            client.send("0\r\nX-Upload: first\r\nContent-Length: 0\r\n\r\n");
            client.assert_closed();
            peer.assert_closed();
            continue;
        }

        // Neither endpoint sends its next fragment before receiving the
        // other's reply. Both messages remain open through the second turn.
        client.send("3\r\ntwo\r\n");
        piece(&mut peer, b"two");
        peer.send("4\r\nnext\r\n");
        piece(&mut client, b"next");
        client.send("0\r\nX-Upload: first\r\nX-Upload: second\r\n\r\n");
        trailers(&mut peer, "x-upload");
        peer.send("0\r\nX-Result: first\r\nX-Result: second\r\n\r\n");
        trailers(&mut client, "x-result");
        client.assert_closed();
    }
    runtime.stop();
}

#[test]
fn reverse_proxy_limits_pending_heads_and_cancels_on_timeout() {
    let origin = TcpListener::bind("127.0.0.1:0").unwrap();
    origin.set_nonblocking(true).unwrap();
    let address = origin.local_addr().unwrap();
    let mut runtime = Runtime::start_configured("proxy-limits", "root", &["*"], |text| {
        format!(
            "{}\n[[modules.http.routes]]\npath = '/slow'\nproxy_pass = '{address}'\n",
            text.replace(
                "idle_timeout_ms = 15000",
                "idle_timeout_ms = 15000\nproxy_response_timeout_ms = 300\nmax_buffer_bytes = 4096"
            )
        )
    });
    for status in [503, 504] {
        let mut client = runtime.connect();
        client.send("GET /slow HTTP/1.1\r\nHost: edge.test\r\n\r\n");
        let (mut upstream, _) = upstream_request(&origin, "GET /slow");
        if status == 503 {
            // The partial header grows between polls, while client reads are paused.
            upstream.send(&format!(
                "HTTP/1.1 200 OK\r\nX-Oversize: {}",
                "a".repeat(5000)
            ));
        } else {
            // The independent head deadline also covers an incomplete response.
            upstream.send("HTTP/1.1 200 OK\r\n");
        }
        let reply = client.response(false);
        assert_eq!(reply.status, status);
        client.assert_closed();
        upstream.assert_closed();
    }
    drop(origin);
    let refused = runtime.exchange(
        "GET /slow HTTP/1.1\r\nHost: edge.test\r\nConnection: close\r\n\r\n",
        false,
    );
    assert_eq!(refused.status, 502);
    runtime.stop();
}

#[test]
fn proxy_response_timeout_allows_long_polling_and_sparse_body_data() {
    for version in ["v1", "v2"] {
        let origin = TcpListener::bind("127.0.0.1:0").unwrap();
        origin.set_nonblocking(true).unwrap();
        let mut runtime = Runtime::start_configured("proxy-sparse", "root", &["*"], |text| {
            text.replace("version = \"v1\"", &format!("version = \"{version}\""))
                .replace(
                    "idle_timeout_ms = 15000",
                    "idle_timeout_ms = 300\nproxy_response_timeout_ms = 1500\nmin_write_grace_ms = 100\nmin_write_bytes_per_sec = 8192",
                )
                + &format!(
                    "\n[[modules.http.routes]]\npath = '/events'\nproxy_pass = '{}'\n",
                    origin.local_addr().unwrap()
                )
        });
        let send = || {
            let (mut upstream, _) = upstream_request(&origin, "GET /events");
            // Both pauses exceed the client idle and rate limits.
            thread::sleep(Duration::from_millis(450));
            upstream.send("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n1\r\na\r\n");
            thread::sleep(Duration::from_millis(450));
            upstream.send("1\r\nb\r\n0\r\n\r\n");
        };
        if version == "v1" {
            let mut client = runtime.connect();
            client.send("GET /events HTTP/1.1\r\nHost: edge.test\r\n\r\n");
            send();
            assert_eq!(client.response(false).body, b"ab");
        } else {
            let mut client = runtime.connect_h2();
            client.request(1, "GET", "edge.test", "/events");
            send();
            assert_eq!(client.body(1), b"ab");
        }
        runtime.stop();
    }
}

#[test]
fn reverse_proxy_reframes_eof_and_never_appends_a_second_status_after_truncation() {
    let (mut runtime, origin) = reverse_proxy_runtime();
    let mut client = runtime.connect();
    client.send("GET /api/legacy HTTP/1.1\r\nHost: edge.test\r\n\r\n");
    let (mut upstream, _) = upstream_request(&origin, "GET /api/legacy");
    upstream.send("HTTP/1.0 200 OK\r\n\r\nlegacy");
    drop(upstream);
    let legacy = client.response(false);
    assert_eq!(legacy.header("transfer-encoding"), "chunked");
    assert_eq!(legacy.body, b"legacy");
    client.send(concat!(
        "GET /api/truncated HTTP/1.1\r\nHost: edge.test\r\n\r\n",
        "GET /health HTTP/1.1\r\nHost: edge.test\r\nConnection: close\r\n\r\n",
    ));
    let (mut upstream, _) = upstream_request(&origin, "GET /api/truncated");
    upstream.send("HTTP/1.1 200 OK\r\nContent-Length: 42\r\n\r\nshort");
    drop(upstream);
    assert_eq!(client.response(true).status, 200);
    let mut bytes = [0; 5];
    client.0.read_exact(&mut bytes).unwrap();
    assert_eq!(&bytes, b"short");
    client.assert_closed();
    assert_fresh_upstream(&runtime, &origin);
    runtime.stop();
}

#[test]
fn reverse_proxy_never_pools_partial_early_responses_or_connection_authentication() {
    let (mut runtime, origin) = reverse_proxy_runtime();
    let mut client = runtime.connect();
    client.send("POST /api/upload HTTP/1.1\r\nHost: edge.test\r\nContent-Length: 2\r\n\r\na");
    let (mut peer, _) = upstream_request(&origin, "POST /api/upload");
    let mut byte = [0];
    peer.0.read_exact(&mut byte).unwrap();
    assert_eq!(byte, [b'a']);
    // Even the start of an early final head makes the upstream unusable.
    peer.send("HTTP/1.1 413 Content Too Large\r\nContent-Length: 0\r\n");
    client.assert_no_response_yet();
    client.send("b");
    peer.0.read_exact(&mut byte).unwrap();
    assert_eq!(byte, [b'b']);
    peer.send("\r\n");
    assert_eq!(client.response(false).status, 413);
    peer.assert_closed();

    // A connection-scoped authentication context must never pass to another user.
    client
        .send("GET /api/auth HTTP/1.1\r\nHost: edge.test\r\nAuthorization: Negotiate test\r\n\r\n");
    let (mut peer, _) = upstream_request(&origin, "GET /api/auth");
    peer.send("HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n");
    assert_eq!(client.response(false).status, 200);
    peer.assert_closed();
    assert_fresh_upstream(&runtime, &origin);
    runtime.stop();
}

#[test]
fn reverse_proxy_relays_early_rejection_and_reports_bad_gateway() {
    let (mut runtime, origin) = reverse_proxy_runtime();
    let mut client = runtime.connect();
    client.send("POST /api/upload HTTP/1.1\r\nHost: edge.test\r\nContent-Length: 8192\r\n\r\nx");
    let (mut upstream, _) = upstream_request(&origin, "POST /api/upload");
    let mut first = [0];
    upstream.0.read_exact(&mut first).unwrap();
    assert_eq!(&first, b"x");
    // The client will never send the rest of the upload.
    upstream.send(
        "HTTP/1.1 413 Content Too Large\r\nContent-Length: 6\r\nConnection: close\r\n\r\ndenied",
    );
    drop(upstream);
    let rejected = client.response(false);
    assert_eq!(rejected.status, 413);
    assert_eq!(rejected.body, b"denied");
    assert_eq!(rejected.header("connection"), "close");
    client.assert_closed();

    for reply in [
        "",
        "HTTP/1.1 200 OK\r\nContent-Length: 1\r\nTransfer-Encoding: chunked\r\n\r\n",
    ] {
        let mut client = runtime.connect();
        client.send("GET /api/bad HTTP/1.1\r\nHost: edge.test\r\nConnection: close\r\n\r\n");
        let (mut upstream, _) = upstream_request(&origin, "GET /api/bad");
        upstream.send(reply);
        drop(upstream);
        assert_eq!(client.response(false).status, 502, "{reply:?}");
        client.assert_closed();
    }
    runtime.stop();
}

#[test]
fn cached_static_files_stream_with_a_small_buffer_budget_and_reset_on_reload() {
    let directory = TempDirectory::new("static-cache");
    let site = directory.0.join("site");
    fs::create_dir(&site).unwrap();
    let file = site.join("data.bin");
    let original = vec![b'a'; 128 * 1024];
    fs::write(&file, &original).unwrap();
    let mut runtime = Runtime::start_in(directory, "root", &["*"], |text| {
        text.replace("access_log = true", "max_buffer_bytes = 32768")
            + r#"
[[modules.http.routes]]
path = "/data.bin"
static_root = "site"
cache = { ttl_secs = 60, max_object_bytes = 131072 }
"#
    });
    let get = "GET /data.bin HTTP/1.1\r\nHost: edge.test\r\nConnection: close\r\n\r\n";
    let cold = runtime.exchange(get, false);
    assert_eq!(cold.status, 200);
    assert_eq!(cold.body, original);
    assert!(!cold.headers.contains_key("age"));
    fs::write(&file, b"updated").unwrap();
    let hit = runtime.exchange(get, false);
    assert_eq!(hit.status, 200);
    assert!(hit.headers.contains_key("age"));
    assert_ne!(cold.header("x-request-id"), hit.header("x-request-id"));
    assert_eq!(hit.body, original);
    runtime.master.signal(libc::SIGHUP);
    runtime.wait_generation(2);
    let fresh = runtime.exchange(get, false);
    assert_eq!(fresh.body, b"updated");
    assert!(!fresh.headers.contains_key("age"));
    runtime.stop();
}

#[test]
fn static_file_ranges_resume_at_the_requested_offset_and_stop_at_the_end() {
    let directory = TempDirectory::new("static-range");
    let site = directory.0.join("site");
    fs::create_dir(&site).unwrap();
    // A non-period-aligned offset and more than one sendfile quantum.
    let data: Vec<_> = (0..350_000).map(|i| (i % 251) as u8).collect();
    fs::write(site.join("data.bin"), &data).unwrap();
    let mut runtime = Runtime::start_in(directory, "root", &["*"], |text| {
        text + "\n[[modules.http.routes]]\npath = \"/data.bin\"\nstatic_root = \"site\"\n"
    });
    let mut client = runtime.connect();
    client.send(concat!(
        "GET /data.bin HTTP/1.1\r\nHost: localhost\r\nRange: bytes=12345-330000\r\n\r\n",
        "GET /data.bin HTTP/1.1\r\nHost: localhost\r\nRange: bytes=350000-\r\n\r\n",
        "GET /data.bin HTTP/1.1\r\nHost: localhost\r\nRange: bytes=-17\r\nConnection: close\r\n\r\n",
    ));
    let partial = client.response(false);
    assert_eq!(partial.status, 206);
    assert_eq!(partial.header("accept-ranges"), "bytes");
    assert_eq!(partial.header("content-range"), "bytes 12345-330000/350000");
    assert_eq!(partial.header("content-length"), "317656");
    assert_eq!(partial.body, data[12345..=330000]);
    let unsatisfied = client.response(false);
    assert_eq!(unsatisfied.status, 416);
    assert_eq!(unsatisfied.header("content-range"), "bytes */350000");
    assert!(unsatisfied.body.is_empty());
    let suffix = client.response(false);
    assert_eq!(suffix.status, 206);
    assert_eq!(suffix.header("content-range"), "bytes 349983-349999/350000");
    assert_eq!(suffix.body, data[349983..]);
    client.assert_closed();
    runtime.stop();
}

#[test]
fn static_file_validators_survive_cache_hits_and_precede_ranges() {
    let directory = TempDirectory::new("static-validators");
    let site = directory.0.join("site");
    fs::create_dir(&site).unwrap();
    fs::write(site.join("data.txt"), "0123456789").unwrap();
    let mut runtime = Runtime::start_in(directory, "root", &["*"], |text| {
        text + r#"
[[modules.http.routes]]
path = "/data.txt"
static_root = "site"
cache = { ttl_secs = 60 }
headers = { X-Source = "internal" }
response_remove_headers = ["x-source"]
response_add_headers = { X-Route = "file" }
"#
    });
    let mut client = runtime.connect();
    let mut request = |method: &str, fields: &str| {
        client.send(&format!(
            "{method} /data.txt HTTP/1.1\r\nHost: localhost\r\n{fields}\r\n"
        ));
        let reply = client.response(method == "HEAD");
        assert!(!reply.headers.contains_key("x-source"));
        assert_eq!(reply.header("x-route"), "file");
        reply
    };
    let full = request("GET", "");
    assert_eq!(full.status, 200);
    assert_eq!(full.body, b"0123456789");
    assert_eq!(full.header("accept-ranges"), "bytes");
    let tag = full.header("etag");
    let modified = full.header("last-modified");
    let hit = request("GET", "");
    assert!(hit.headers.contains_key("age"));
    assert_eq!(hit.header("etag"), tag);
    assert_eq!(hit.header("last-modified"), modified);
    let head = request("HEAD", "Range: bytes=4-\r\n");
    assert_eq!(head.status, 200);
    assert_eq!(head.header("content-length"), "10");
    assert_eq!(head.header("etag"), tag);
    assert_eq!(head.header("last-modified"), modified);

    // Bypass the response cache to warm the Linux small-file fast path.
    for _ in 0..2 {
        let direct = request("GET", "Cache-Control: no-cache\r\n");
        assert_eq!(direct.body, full.body);
        assert_eq!(direct.header("etag"), tag);
        assert_eq!(direct.header("last-modified"), modified);
    }
    let restart = request("GET", "Range: bytes=4-\r\nIf-Range: \"old\"\r\n");
    assert_eq!(restart.status, 200);
    assert!(!restart.headers.contains_key("content-range"));
    assert_eq!(restart.body, full.body);
    for (method, fields) in [
        (
            "GET",
            format!("If-None-Match: {tag}\r\nRange: bytes=4-\r\n"),
        ),
        ("HEAD", format!("If-Modified-Since: {modified}\r\n")),
    ] {
        let unchanged = request(method, &fields);
        assert_eq!(unchanged.status, 304);
        assert_eq!(unchanged.header("etag"), tag);
        assert!(!unchanged.headers.contains_key("content-range"));
        assert!(!unchanged.headers.contains_key("transfer-encoding"));
    }
    let resumed = request(
        "GET",
        &format!(
            "If-None-Match: \"old\"\r\nIf-Modified-Since: {modified}\r\nRange: bytes=4-\r\nIf-Range: {tag}\r\n"
        ),
    );
    assert_eq!(resumed.status, 206);
    assert_eq!(resumed.header("content-range"), "bytes 4-9/10");
    assert_eq!(resumed.header("etag"), tag);
    assert_eq!(resumed.body, b"456789");
    assert_eq!(request("GET", "").body, full.body);
    runtime.stop();
}

#[test]
fn static_files_stream_only_from_the_selected_route_root() {
    let directory = TempDirectory::new("static-files");
    let site = directory.0.join("site");
    let docs = directory.0.join("docs/assets/docs");
    fs::create_dir_all(site.join("assets/docs")).unwrap();
    fs::create_dir_all(&docs).unwrap();
    let data: Vec<_> = (0..256 * 1024 + 23).map(|i| (i % 251) as u8).collect();
    fs::write(site.join("assets/data.bin"), &data).unwrap();
    fs::write(docs.join("readme.txt"), "docs").unwrap();
    fs::create_dir_all(site.join("assets/pub:one")).unwrap();
    fs::write(site.join("assets/pub:one/index.html"), "public index").unwrap();
    for path in [
        "unmatched",
        "assets/docs/readme.txt",
        "assets/docs/missing",
        "assets/private",
        "assets/submit",
    ] {
        fs::write(site.join(path), "must not be served").unwrap();
    }
    std::os::unix::fs::symlink("../../http.toml", site.join("assets/link")).unwrap();
    fs::write(directory.0.join("private"), b"secret").unwrap();
    fs::hard_link(directory.0.join("private"), site.join("assets/hardlink")).unwrap();
    let mut runtime = Runtime::start_in(directory, "root", &["*"], |text| {
        // Even the combined file and output blocks must fit this tight budget.
        let mut text = text.replace(
            "access_log = true",
            "access_log = true\nmax_buffer_bytes = 4096",
        );
        text.push_str(
            r#"
[[modules.http.routes]]
match_type = "prefix"
path = "/assets/"
static_root = "site"
[[modules.http.routes]]
match_type = "prefix"
path = "/assets/docs/"
static_root = "docs"
headers = { "Content-Type" = "text/markdown" }
[[modules.http.routes]]
path = "/assets/private"
status = 403
[[modules.http.routes]]
path = "/assets/submit"
method = "POST"
"#,
        );
        text
    });
    let mut client = runtime.connect();
    client.send(concat!(
        "HEAD /assets/data.bin HTTP/1.1\r\nHost: localhost\r\n\r\n",
        "GET /assets/data.bin?download=1 HTTP/1.1\r\nHost: localhost\r\n\r\n",
        "GET /assets/docs/readme.txt HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
    ));
    let head = client.response(true);
    assert_eq!(head.status, 200);
    assert_eq!(head.header("content-length"), data.len().to_string());
    let get = client.response(false);
    assert_eq!(get.status, 200);
    assert_eq!(get.header("content-length"), head.header("content-length"));
    assert_eq!(get.header("content-type"), "application/octet-stream");
    assert_eq!(get.body, data);
    let doc = client.response(false);
    assert_eq!(doc.status, 200);
    assert_eq!(doc.header("content-type"), "text/markdown");
    assert_eq!(doc.body, b"docs");
    client.assert_closed();
    // Directory indexes and escaped punctuation can name the same public
    // resource. Keep private data outside this root regardless of routing.
    for alias in ["/assets/pub:one/", "/assets/pub%3Aone/index.html"] {
        let response = runtime.exchange(
            &format!("GET {alias} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"),
            false,
        );
        assert_eq!(response.status, 200, "{alias}");
        assert_eq!(response.body, b"public index");
    }
    // A miss or denial is final even when a broader root contains the file.
    for (path, status) in [
        ("/unmatched", 404),
        ("/assets/docs/missing", 404),
        ("/assets/private", 403),
        ("/assets/submit", 405),
        ("/assets/link", 404),
        ("/assets/hardlink", 404),
        ("/assets/%68ardlink", 404),
        ("/assets/%6cink", 404),
    ] {
        let response = runtime.exchange(
            &format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"),
            false,
        );
        assert_eq!(response.status, status, "{path}");
        if status == 405 {
            assert_eq!(response.header("allow"), "POST");
        }
    }
    runtime.stop();
}

#[test]
fn leading_crlf_absolute_form_and_server_options_keep_host_checks() {
    let mut runtime = Runtime::start("targets", "root", &["example.test"]);
    let mut client = runtime.connect();
    client.send(concat!(
        "\r\n\r\nGET http://example.test/health?q=1 HTTP/1.1\r\nHost: other.test\r\n\r\n",
        "\r\nOPTIONS * HTTP/1.1\r\nHost: example.test\r\n\r\n",
        "OPTIONS * HTTP/1.1\r\nHost: other.test\r\n\r\n",
        "GET http://other.test/health HTTP/1.1\r\nHost: example.test\r\nConnection: close\r\n\r\n",
    ));
    assert_eq!(client.response(false).body, b"ok\n");
    let options = client.response(false);
    assert_eq!(options.status, 204);
    let mut allow: Vec<_> = options.header("allow").split(',').map(str::trim).collect();
    allow.sort_unstable();
    assert_eq!(allow, ["GET", "HEAD", "OPTIONS", "POST"]);
    assert_eq!(client.response(false).status, 403);
    assert_eq!(client.response(false).status, 403);
    client.assert_closed();
    runtime.stop();
}

#[test]
fn allowed_hosts_match_case_and_optional_ports_and_reject_unlisted_hosts() {
    let mut runtime = Runtime::start(
        "hosts",
        "welcome",
        &["example.test", "locked.test:8443", "[::1]"],
    );
    for host in [
        "ExAmPlE.TeSt",
        "EXAMPLE.test:12345",
        "LOCKED.TEST:8443",
        "[::1]:8080",
    ] {
        let response = runtime.exchange(
            &format!("GET / HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n"),
            false,
        );
        assert_eq!(response.status, 200, "{host}: {response:?}");
    }
    for host in [
        "other.test",
        "locked.test",
        "locked.test:8444",
        "example.test.evil",
    ] {
        let mut client = runtime.connect();
        client.send(&format!("GET / HTTP/1.1\r\nHost: {host}\r\n\r\n"));
        assert_eq!(client.response(false).status, 403, "{host}");
        // A forbidden bodyless request may keep the connection alive.
        client.send("GET / HTTP/1.1\r\nHost: example.test\r\nConnection: close\r\n\r\n");
        assert_eq!(client.response(false).status, 200, "after forbidden {host}");
        client.assert_closed();
    }
    for (host, path, status) in [
        ("locked.test:8444", "/submit", 403),
        ("locked.test:8443", "/%2e%2e/submit", 400),
    ] {
        for framing in ["Content-Length: 1024", "Transfer-Encoding: chunked"] {
            let mut client = runtime.connect();
            // Withhold the body. The denial must be sent immediately.
            client.send(&format!(
                "POST {path} HTTP/1.1\r\nHost: {host}\r\n{framing}\r\n\r\n"
            ));
            let response = client.response(false);
            assert_eq!(response.status, status, "{host} {path} {framing}");
            assert_eq!(response.header("connection"), "close");
            client.assert_closed();
        }
    }
    runtime.stop();
}

#[test]
fn exact_paths_return_404_and_wrong_methods_return_405_with_allow() {
    let mut runtime = Runtime::start("routing", "root", &["*"]);
    for path in ["/missing", "/health/", "/HEALTH"] {
        let response = runtime.exchange(
            &format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"),
            false,
        );
        assert_eq!(response.status, 404, "{path}");
    }
    let response = runtime.exchange("POST /health?ignored=yes HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\nConnection: close\r\n\r\n", false);
    assert_eq!(response.status, 405);
    let allow = response
        .header("allow")
        .split(',')
        .map(str::trim)
        .collect::<Vec<_>>();
    assert!(allow.contains(&"GET"), "{response:?}");
    assert!(allow.contains(&"HEAD"), "{response:?}");
    runtime.stop();
}

#[test]
fn prefix_and_regex_routes_match_literal_prefixes_full_paths_and_head_without_interpolating_body() {
    let mut runtime =
        Runtime::start_configured("matching-semantics", "root", &["*"], with_matching_routes);
    for (path, body) in [
        ("/api", "api-prefix"),
        ("/api?ignored=/extra", "api-prefix"),
        ("/api/", "api-prefix"),
        ("/api/users/alice", "api-prefix"),
        ("/apix", "api-prefix"),
        ("/assets/", "asset-tree"),
        ("/assets/css/main.css", "asset-tree"),
        ("/literal/:name/{name}/*", "static :name {name}"),
        ("/literal/:name/{name}/*/child", "static :name {name}"),
        ("/reports/42?ignored=yes", "numeric-report"),
        ("/branch/red", "branch-alternative"),
        ("/branch/blue", "branch-alternative"),
    ] {
        let response = runtime.exchange(
            &format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"),
            false,
        );
        assert_eq!(response.status, 200, "GET {path}: {response:?}");
        assert_eq!(response.body, body.as_bytes(), "GET {path}");
        let mut head = runtime.connect();
        head.send(&format!(
            "HEAD {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
        ));
        let response = head.response(true);
        assert_eq!(response.status, 200, "HEAD {path}: {response:?}");
        assert_eq!(response.header("content-length"), body.len().to_string());
        assert!(response.body.is_empty());
        // Check the wire, not only the HEAD-aware response parser.
        head.assert_closed();
    }
    for path in [
        "/ap",
        "/API",
        "/missing?ignored=/api",
        "/assets",
        "/assets-other",
        "/literal/alice/team/file",
        "/literal/:name/{name}/file",
        "/reports/not-a-number",
        "/reports/42suffix",
        "/prefix/reports/42",
        "/reports/42/extra",
        "/prefix/branch/red",
        "/branch/blue/extra",
    ] {
        let response = runtime.exchange(
            &format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"),
            false,
        );
        assert_eq!(response.status, 404, "{path}: {response:?}");
    }
    runtime.stop();
}

#[test]
fn route_type_longest_prefix_and_first_regex_group_are_resolved_before_methods() {
    let mut runtime =
        Runtime::start_configured("matching-precedence", "root", &["*"], with_matching_routes);
    for (method, path, body) in [
        ("GET", "/health", "ok\n"),
        ("GET", "/priority/fixed", "exact-priority"),
        ("GET", "/priority/other", "prefix-priority"),
        ("GET", "/priority/two/segments", "prefix-priority"),
        ("GET", "/priority/long/child?ignored=yes", "long-prefix"),
        ("GET", "/priority/long/deep/child", "deepest-prefix"),
        ("POST", "/priority/long/child", "long-prefix-post"),
        ("POST", "/priority/other", "short-prefix-post"),
        ("DELETE", "/priority/other", "short-prefix-delete"),
        ("GET", "/ordered/42", "first-regex"),
        ("POST", "/ordered/42", "first-regex-post"),
        ("DELETE", "/ordered/word", "later-regex"),
    ] {
        let response = runtime.exchange(
            &format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"),
            false,
        );
        assert_eq!(response.status, 200, "{method} {path}: {response:?}");
        assert_eq!(response.body, body.as_bytes(), "{method} {path}");
    }
    for (method, path, expected_allow) in [
        ("POST", "/health", vec!["GET", "HEAD"]),
        ("POST", "/priority/fixed", vec!["GET", "HEAD"]),
        (
            "DELETE",
            "/priority/long/child",
            vec!["GET", "HEAD", "POST"],
        ),
        ("PUT", "/priority/long/child", vec!["GET", "HEAD", "POST"]),
        ("POST", "/priority/long/deep/child", vec!["GET", "HEAD"]),
        ("DELETE", "/ordered/42", vec!["GET", "HEAD", "POST"]),
    ] {
        let response = runtime.exchange(
            &format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"),
            false,
        );
        assert_eq!(response.status, 405, "{method} {path}: {response:?}");
        let mut allow = response
            .header("allow")
            .split(',')
            .map(str::trim)
            .collect::<Vec<_>>();
        allow.sort_unstable();
        assert_eq!(allow, expected_allow, "{method} {path}: {response:?}");
    }
    runtime.stop();
}

#[test]
fn expect_continue_precedes_streamed_uploads_and_leaves_the_pipeline_intact() {
    let mut runtime = Runtime::start_configured("continue", "root", &["localhost"], |text| {
        text.replace(
            "max_body_bytes = 65536",
            "max_body_bytes = 1048577\nmax_buffer_bytes = 32768",
        )
    });
    for (framing, prefix, suffix) in [
        ("Content-Length: 1048577", "", "!"),
        (
            "Transfer-Encoding: chunked",
            "100000\r\n",
            "\r\n1\r\n!\r\n0\r\n\r\n",
        ),
    ] {
        let mut client = runtime.connect();
        client.send(&format!(
            "POST /submit HTTP/1.1\r\nHost: localhost\r\nExpect: 100-Continue\r\n{framing}\r\n\r\n"
        ));
        // A waiting client sends no body until the server flushes the interim response.
        let interim = client.response(false);
        assert_eq!(interim.status, 100);
        assert!(!interim.headers.contains_key("content-length"));
        assert!(!interim.headers.contains_key("transfer-encoding"));
        client.send(prefix);
        client.send(&"x".repeat(1024 * 1024));
        // No duplicate 100 or premature final response at the old size ceiling.
        client.assert_no_response_yet();
        client.send(&format!(
            "{suffix}GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
        ));
        let accepted = client.response(false);
        assert_eq!(accepted.status, 202);
        assert_eq!(accepted.body, b"accepted");
        assert_eq!(client.response(false).body, b"ok\n");
        client.assert_closed();
    }
    for (host, length, status) in [("other.test", 1, 403), ("localhost", 1048578, 413)] {
        let mut client = runtime.connect();
        client.send(&format!(
            "POST /submit HTTP/1.1\r\nHost: {host}\r\nExpect: 100-continue\r\nContent-Length: {length}\r\n\r\n"
        ));
        assert_eq!(client.response(false).status, status);
        client.assert_closed();
    }
    runtime.stop();
}

#[test]
fn fragmented_headers_and_content_length_body_preserve_pipeline_boundaries() {
    let mut runtime = Runtime::start("fragments", "root", &["*"]);
    let mut client = runtime.connect();
    client.send("POST /sub");
    client.send("mit HTTP/1.1\r\nHost: local");
    client.send("host\r\nContent-Length: 5\r\n\r\nhe");
    client.assert_no_response_yet();
    // An incomplete request must never block the worker from serving another fd.
    let other = runtime.exchange(
        "GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        false,
    );
    assert_eq!(other.status, 200);
    client.send("lloGET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    let first = client.response(false);
    assert_eq!(first.status, 202);
    assert_eq!(first.body, b"accepted");
    let second = client.response(false);
    assert_eq!(second.status, 200);
    assert_eq!(second.body, b"ok\n");
    client.assert_closed();
    drop(client);
    runtime.stop();
}

#[test]
fn fragmented_chunked_body_extensions_and_trailers_preserve_pipeline_boundaries() {
    let mut runtime = Runtime::start("chunked-fragments", "root", &["*"]);
    let mut client = runtime.connect();
    client.send("POST /submit HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: ChUnKeD\r\n\r\n");
    client.send("4;tag=first\r");
    client.assert_no_response_yet();
    client.send("\nWi");
    client.assert_no_response_yet();
    // The partially decoded request must not block other connections.
    assert_eq!(
        runtime
            .exchange(
                "GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
                false,
            )
            .status,
        200
    );
    client.send("ki\r");
    client.send("\n5;tag=second\r\npedia\r\n0;done=yes\r\nX-Checksum: safe");
    // Dispatch must wait for the end of trailers, not merely the zero chunk.
    client.assert_no_response_yet();
    client.send("\r\nX-Note: ignored\r\n\r\nPOST /submit HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\nGET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    for _ in 0..2 {
        let response = client.response(false);
        assert_eq!(response.status, 202);
        assert_eq!(response.body, b"accepted");
    }
    assert_eq!(client.response(false).body, b"ok\n");
    client.assert_closed();
    runtime.stop();
}

#[test]
fn invalid_transfer_encodings_and_chunk_frames_close_without_dispatching_pipeline() {
    let mut runtime = Runtime::start("chunked-reject", "root", &["*"]);
    let cases = [
        (
            "HTTP/1.0",
            "Transfer-Encoding: chunked\r\n",
            "0\r\n\r\n",
            400,
        ),
        (
            "HTTP/1.1",
            "Transfer-Encoding: chunked\r\nContent-Length: 0\r\n",
            "0\r\n\r\n",
            400,
        ),
        (
            "HTTP/1.1",
            "Transfer-Encoding: chunked\r\nTransfer-Encoding: chunked\r\n",
            "0\r\n\r\n",
            400,
        ),
        (
            "HTTP/1.1",
            "Transfer-Encoding: chunked, chunked\r\n",
            "0\r\n\r\n",
            400,
        ),
        (
            "HTTP/1.1",
            "Transfer-Encoding: chunked,\r\n",
            "0\r\n\r\n",
            400,
        ),
        (
            "HTTP/1.1",
            "Transfer-Encoding: ,chunked\r\n",
            "0\r\n\r\n",
            400,
        ),
        ("HTTP/1.1", "Transfer-Encoding: \r\n", "0\r\n\r\n", 400),
        ("HTTP/1.1", "Transfer-Encoding: gzip\r\n", "0\r\n\r\n", 501),
        ("HTTP/1.1", "Transfer-Encoding: chunked\r\n", "xyz\r\n", 400),
        (
            "HTTP/1.1",
            "Transfer-Encoding: chunked\r\n",
            "-1\r\nx\r\n0\r\n\r\n",
            400,
        ),
        (
            "HTTP/1.1",
            "Transfer-Encoding: chunked\r\n",
            "1\r\nxXX0\r\n\r\n",
            400,
        ),
        (
            "HTTP/1.1",
            "Transfer-Encoding: chunked\r\n",
            "0\r\nContent-Length: 0\r\n\r\n",
            400,
        ),
        (
            "HTTP/1.1",
            "Transfer-Encoding: chunked\r\n",
            "0\r\nHost: evil.test\r\n\r\n",
            400,
        ),
    ];
    for (version, headers, body, status) in cases {
        let mut client = runtime.connect();
        client.send(&format!(
            "POST /submit {version}\r\nHost: localhost\r\n{headers}\r\n{body}GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n"
        ));
        let response = client.response(false);
        assert_eq!(
            response.status, status,
            "{version} {headers:?} {body:?}: {response:?}"
        );
        assert_eq!(response.header("connection"), "close");
        client.assert_closed();
    }
    runtime.stop();
}

#[test]
fn chunked_decoded_body_limit_is_cumulative_and_allows_the_exact_boundary() {
    let mut runtime = Runtime::start_configured("chunked-limits", "root", &["*"], |text| {
        text.replace("max_body_bytes = 65536", "max_body_bytes = 4")
    });
    for body in ["5\r\n", "3\r\nabc\r\n2\r\n"] {
        let mut client = runtime.connect();
        // Reject as soon as the size exceeds the limit, without awaiting data.
        client.send(&format!(
            "POST /submit HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\r\n{body}"
        ));
        assert_eq!(client.response(false).status, 413, "{body:?}");
        client.assert_closed();
    }
    let mut exact = runtime.connect();
    exact.send("POST /submit HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\n\r\n2;part=one\r\nab\r\n2\r\ncd\r\n0\r\nX-Checksum: safe\r\n\r\nGET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    assert_eq!(exact.response(false).status, 202);
    assert_eq!(exact.response(false).body, b"ok\n");
    exact.assert_closed();
    runtime.stop();
}

#[test]
fn http_10_and_11_keep_alive_and_explicit_close() {
    let mut runtime = Runtime::start("persistence", "root", &["*"]);
    for version in ["HTTP/1.0", "HTTP/1.1"] {
        let mut client = runtime.connect();
        let keep_alive = if version == "HTTP/1.0" {
            "Connection: keep-alive\r\n"
        } else {
            ""
        };
        client.send(&format!(
            "GET /health {version}\r\nHost: localhost\r\n{keep_alive}\r\n"
        ));
        assert_eq!(client.response(false).status, 200);
        client.send(&format!(
            "GET / {version}\r\nHost: localhost\r\nConnection: close\r\n\r\n"
        ));
        assert_eq!(client.response(false).body, b"root");
        client.assert_closed();
    }
    let mut client = runtime.connect();
    client.send("GET / HTTP/1.0\r\nHost: localhost\r\n\r\n");
    assert_eq!(client.response(false).status, 200);
    client.assert_closed();
    drop(client);
    runtime.stop();
}

#[test]
#[ignore = "loopback benchmark, requires a release build and an idle host"]
fn small_response_pipeline_latency() {
    // Measure whole batches. Delayed ACK timing is host-dependent, so no
    // absolute time threshold belongs in the functional test suite.
    for (policy, option) in [("default", ""), ("off", "tcp_nodelay = false")] {
        let mut runtime = Runtime::start_configured("pipeline-latency", "ok", &["*"], |text| {
            text.replace(
                "access_log = true",
                &format!("access_log = false\n{option}"),
            )
        });
        for depth in [1, 2, 16] {
            let mut client = runtime.connect();
            let batch = "GET / HTTP/1.1\r\nHost: localhost\r\n\r\n".repeat(depth);
            let mut samples = Vec::with_capacity(31);
            for round in 0..41 {
                let start = Instant::now();
                client.send(&batch);
                for _ in 0..depth {
                    let response = client.response(false);
                    assert_eq!(response.status, 200);
                    assert_eq!(response.body, b"ok");
                }
                if round >= 10 {
                    samples.push(start.elapsed());
                }
            }
            samples.sort_unstable();
            let median = samples[samples.len() / 2];
            println!("tcp_nodelay={policy} depth={depth} batch median={median:?}");
        }
        runtime.stop();
    }
}

#[cfg(target_os = "linux")]
#[test]
fn worker_edge_batches_drive_pipelines_and_fin_across_slot_reuse() {
    // A tiny poll batch forces many waits. A larger one may cross the old
    // 64-connection boundary. Each write also exceeds one HTTP/1 turn.
    for batch in [1, 97] {
        let mut runtime = Runtime::start_configured("edge-batch", "ok", &["localhost"], |text| {
            text.replace(
                "workers = 1",
                &format!("workers = 1\nnetwork_event_batch = {batch}"),
            )
            .replace(
                "max_connections = 128",
                "max_connections = 128\nmax_connections_per_ip = 128",
            )
            .replace("access_log = true", "access_log = false")
        });
        let request = "GET / HTTP/1.1\r\nHost: localhost\r\n\r\n";
        let pipeline = request.repeat(9);
        for _ in 0..2 {
            let mut clients: Vec<_> = (0..72).map(|_| runtime.connect()).collect();
            for client in &mut clients {
                client.send(request);
            }
            for client in &mut clients {
                assert_eq!(client.response(false).body, b"ok");
            }
            for client in clients.iter_mut().rev() {
                client.send(&pipeline);
                client
                    .0
                    .get_ref()
                    .shutdown(std::net::Shutdown::Write)
                    .unwrap();
            }
            for mut client in clients {
                for _ in 0..9 {
                    let response = client.response(false);
                    assert_eq!(response.status, 200);
                    assert_eq!(response.body, b"ok");
                }
                client.assert_closed();
            }
        }
        runtime.stop();
    }
}

#[test]
fn chunked_body_fits_the_worker_budget_without_relaxing_capacity_limits() {
    let body = "x".repeat(8192);
    for (budget, status) in [(12 * 1024, 200), (8 * 1024, 503)] {
        let mut runtime = Runtime::start_configured("chunked-budget", &body, &["*"], |text| {
            text.replace(
                "access_log = true",
                &format!(
                    "access_log = false\nchunked_response = true\nmax_buffer_bytes = {budget}"
                ),
            )
        });
        let response = runtime.exchange(
            "GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
            false,
        );
        assert_eq!(response.status, status, "budget={budget}");
        if status == 200 {
            assert_eq!(response.chunk_sizes, [8192]);
            assert_eq!(response.body, body.as_bytes());
        }
        runtime.stop();
    }
}

#[test]
fn chunked_responses_use_bounded_chunks_and_handle_empty_head_and_http_10() {
    let large_body = "café-".repeat(4096) + "tail";
    let mut runtime = Runtime::start_configured("chunked-responses", &large_body, &["*"], |text| {
        let mut text = text.replace(
            "access_log = true",
            "access_log = true\nchunked_response = true",
        );
        text.push_str("\n[[modules.http.routes]]\npath = \"/empty\"\nbody = \"\"\n");
        text
    });
    let mut client = runtime.connect();
    client.send("GET / HTTP/1.1\r\nHost: localhost\r\n\r\nGET /empty HTTP/1.1\r\nHost: localhost\r\n\r\nHEAD / HTTP/1.1\r\nHost: localhost\r\n\r\nGET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    let large = client.response(false);
    assert_eq!(large.status, 200);
    assert_eq!(large.header("transfer-encoding"), "chunked");
    assert!(!large.headers.contains_key("content-length"));
    assert_eq!(large.body, large_body.as_bytes());
    assert_eq!(large.chunk_sizes, vec![8192, 8192, 8192, 4]);
    let empty = client.response(false);
    assert_eq!(empty.status, 200);
    assert_eq!(empty.header("transfer-encoding"), "chunked");
    assert!(!empty.headers.contains_key("content-length"));
    assert!(empty.body.is_empty());
    assert!(empty.chunk_sizes.is_empty());
    let head = client.response(true);
    assert_eq!(head.status, 200);
    assert!(head.body.is_empty());
    if let Some(encoding) = head.headers.get("transfer-encoding") {
        assert_eq!(encoding, "chunked");
        assert!(!head.headers.contains_key("content-length"));
    } else {
        assert_eq!(head.header("content-length"), large_body.len().to_string());
    }
    // Parsing the next status also proves HEAD emitted no terminating chunk.
    assert_eq!(client.response(false).body, b"ok\n");
    client.assert_closed();
    for method in ["GET", "HEAD"] {
        let mut client = runtime.connect();
        client.send(&format!("{method} / HTTP/1.0\r\nHost: localhost\r\n\r\n"));
        let response = client.response(method == "HEAD");
        assert_eq!(response.version, "HTTP/1.0");
        assert_eq!(response.status, 200);
        assert!(!response.headers.contains_key("transfer-encoding"));
        assert_eq!(
            response.header("content-length"),
            large_body.len().to_string()
        );
        if method == "GET" {
            assert_eq!(response.body, large_body.as_bytes());
        } else {
            assert!(response.body.is_empty());
        }
        client.assert_closed();
    }
    // EOF on a standalone HEAD detects leaked body/terminal bytes as well.
    let mut head = runtime.connect();
    head.send("HEAD / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    assert_eq!(head.response(true).status, 200);
    head.assert_closed();
    runtime.stop();
}

#[test]
fn no_body_statuses_suppress_framing_or_use_zero_length_for_205() {
    for chunked in [false, true] {
        let mut runtime = Runtime::start_configured("bodyless-statuses", "root", &["*"], |text| {
            let mut text = text.replace(
                "access_log = true",
                &format!("access_log = true\nchunked_response = {chunked}"),
            );
            for status in [204, 205, 304] {
                text.push_str(&format!(
                    "\n[[modules.http.routes]]\npath = \"/status-{status}\"\nstatus = {status}\nbody = \"\"\n"
                ));
            }
            text
        });
        for version in ["HTTP/1.0", "HTTP/1.1"] {
            let mut client = runtime.connect();
            for status in [204, 205, 304] {
                client.send(&format!("GET /status-{status} {version}\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\n"));
                let response = client.response(false);
                assert_eq!(response.status, status);
                assert!(response.body.is_empty());
                assert!(!response.headers.contains_key("transfer-encoding"));
                if status == 205 {
                    assert_eq!(response.header("content-length"), "0");
                } else {
                    assert!(!response.headers.contains_key("content-length"));
                }
            }
            // No spurious body bytes may remain after any bodyless status.
            client.send(&format!(
                "GET /health {version}\r\nHost: localhost\r\nConnection: close\r\n\r\n"
            ));
            assert_eq!(client.response(false).body, b"ok\n");
            client.assert_closed();
        }
        runtime.stop();
    }
}

#[test]
fn disabling_keep_alive_closes_after_one_response_without_dispatching_pipeline() {
    let mut runtime = Runtime::start_configured("keep-alive-disabled", "root", &["*"], |text| {
        text.replace("access_log = true", "access_log = true\nkeep_alive = false")
    });
    for version in ["HTTP/1.0", "HTTP/1.1"] {
        let mut client = runtime.connect();
        client.send(&format!("GET / {version}\r\nHost: localhost\r\nConnection: keep-alive\r\n\r\nGET /health {version}\r\nHost: localhost\r\n\r\n"));
        let response = client.response(false);
        assert_eq!(response.status, 200);
        assert_eq!(response.body, b"root");
        assert_eq!(response.header("connection"), "close");
        client.assert_closed();
    }
    runtime.stop();
}

#[test]
fn keep_alive_request_limit_marks_the_second_response_close_and_discards_pipeline() {
    let mut runtime = Runtime::start_configured("keep-alive-limit", "root", &["*"], |text| {
        text.replace(
            "access_log = true",
            "access_log = true\nkeep_alive_max_requests = 2",
        )
    });
    let mut client = runtime.connect();
    client.send("GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n");
    let first = client.response(false);
    assert_eq!(first.status, 200);
    // HTTP/1.1 persists by default; an explicit keep-alive field is unnecessary.
    assert_ne!(
        first.headers.get("connection").map(String::as_str),
        Some("close")
    );
    client.send(
        "GET / HTTP/1.1\r\nHost: localhost\r\n\r\nGET /json HTTP/1.1\r\nHost: localhost\r\n\r\n",
    );
    let second = client.response(false);
    assert_eq!(second.status, 200);
    assert_eq!(second.body, b"root");
    assert_eq!(second.header("connection"), "close");
    client.assert_closed();
    // The limit is per connection, not a worker-wide request counter.
    let mut fresh = runtime.connect();
    fresh.send("GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n");
    assert_ne!(
        fresh
            .response(false)
            .headers
            .get("connection")
            .map(String::as_str),
        Some("close")
    );
    drop(fresh);
    runtime.stop();
}

#[test]
fn idle_keep_alive_timeout_uses_explicit_setting_or_idle_timeout_fallback() {
    for explicit in [false, true] {
        let mut runtime = Runtime::start_configured("keep-alive-timeout", "root", &["*"], |text| {
            if explicit {
                // idle_timeout_ms stays at 15 seconds, well above the blocking
                // client read deadline; only the new keep-alive timeout can pass.
                text.replace(
                    "access_log = true",
                    "access_log = true\nkeep_alive_timeout_ms = 100",
                )
            } else {
                text.replace("idle_timeout_ms = 15000", "idle_timeout_ms = 100")
            }
        });
        let mut client = runtime.connect();
        client.send("GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n");
        let response = client.response(false);
        assert_eq!(response.status, 200);
        assert_ne!(
            response.headers.get("connection").map(String::as_str),
            Some("close")
        );
        // Block on the socket rather than sleeping and guessing when it closed.
        client.assert_closed();
        assert_eq!(
            runtime
                .exchange(
                    "GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
                    false,
                )
                .status,
            200
        );
        runtime.stop();
    }
}

#[test]
fn malformed_hosts_and_smuggling_framing_are_rejected_and_connections_close() {
    let mut runtime = Runtime::start("reject-framing", "root", &["*"]);
    let cases = [
        ("GET / HTTP/1.1\r\n\r\n", 400),
        (
            "GET / HTTP/1.1\r\nHost: localhost\r\nHost: evil.test\r\n\r\n",
            400,
        ),
        ("GET / HTTP/1.1\r\nHost: bad host\r\n\r\n", 400),
        ("GET / HTTP/1.1\r\nHost: user@localhost\r\n\r\n", 400),
        ("GET / HTTP/1.1\r\nHost: [::1\r\n\r\n", 400),
        ("GET / HTTP/1.1\r\nHost: localhost:abc\r\n\r\n", 400),
        (
            "POST /submit HTTP/1.1\r\nHost: localhost\r\nContent-Length: 1\r\nContent-Length: 2\r\n\r\nx",
            400,
        ),
        (
            "POST /submit HTTP/1.1\r\nHost: localhost\r\nContent-Length: +1\r\n\r\nx",
            400,
        ),
        (
            "POST /submit HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: chunked\r\nContent-Length: 0\r\n\r\n",
            400,
        ),
        (
            "POST /submit HTTP/1.1\r\nHost: localhost\r\nTransfer-Encoding: gzip\r\n\r\n0\r\n\r\n",
            501,
        ),
        (
            "POST /submit HTTP/1.1\r\nHost: localhost\r\nExpect: unsupported\r\nContent-Length: 1\r\n\r\nx",
            417,
        ),
        ("GET / HTTP/1.1\r\nHost : localhost\r\n\r\n", 400),
        (
            "GET / HTTP/1.1\r\nHost: localhost\r\n folded: yes\r\n\r\n",
            400,
        ),
    ];
    for (request, status) in cases {
        let mut client = runtime.connect();
        // A rejected frame must never dispatch the otherwise-valid next request.
        client.send(&(request.to_owned() + "GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n"));
        let response = client.response(false);
        assert_eq!(
            response.status, status,
            "request={request:?}, response={response:?}"
        );
        client.assert_closed();
    }
    runtime.stop();
}

#[test]
fn head_framing_errors_preserve_protocol_and_never_send_a_body_or_dispatch_pipeline() {
    let mut runtime = Runtime::start_configured("head-errors", "root", &["*"], |text| {
        text.replace("max_header_bytes = 16384", "max_header_bytes = 256")
            .replace("max_body_bytes = 65536", "max_body_bytes = 4")
    });
    let cases = [
        (
            "Expect: unsupported\r\nContent-Length: 1\r\n".to_owned(),
            417,
        ),
        // HTTP/1.1 accepts chunked framing but not this malformed chunk size;
        // HTTP/1.0 rejects Transfer-Encoding itself.
        (
            "Transfer-Encoding: chunked\r\n\r\nnot-hex\r\n".to_owned(),
            400,
        ),
        (
            "Transfer-Encoding: chunked\r\nContent-Length: 0\r\n".to_owned(),
            400,
        ),
        ("Content-Length: 5\r\n".to_owned(), 413),
        (format!("X-Large: {}\r\n", "x".repeat(256)), 431),
        ("Host : invalid\r\n".to_owned(), 400),
    ];
    for version in ["HTTP/1.0", "HTTP/1.1"] {
        for (headers, status) in &cases {
            let mut representation_length = None;
            for method in ["GET", "HEAD"] {
                let mut client = runtime.connect();
                client.send(&format!("{method} / {version}\r\nHost: localhost\r\n{headers}\r\nGET /health HTTP/1.1\r\nHost: localhost\r\n\r\n"));
                let response = client.response(method == "HEAD");
                assert_eq!(response.status, *status, "{method} {headers:?}");
                assert_eq!(response.version, version);
                assert_eq!(response.header("connection"), "close");
                let length: usize = response.header("content-length").parse().unwrap();
                assert!(length > 0);
                if method == "GET" {
                    assert_eq!(response.body.len(), length);
                    representation_length = Some(length);
                } else {
                    assert!(response.body.is_empty());
                    assert_eq!(Some(length), representation_length);
                }
                // Reading until EOF catches both leaked HEAD body bytes and a
                // wrongly dispatched second request, not just framing metadata.
                client.assert_closed();
            }
        }
    }
    for line in [
        "HEADLIKE / HTTP/1.0",
        "head / HTTP/1.0",
        "HEAD  / HTTP/1.0",
        "HEAD / HTTP/1.0 extra",
        "HEAD /bad#fragment HTTP/1.0",
    ] {
        let mut client = runtime.connect();
        client.send(&format!(
            "{line}\r\nHost: localhost\r\nExpect: unsupported\r\n\r\n"
        ));
        let response = client.response(false);
        assert!(
            !response.body.is_empty(),
            "invalid HEAD prefix must not suppress body: {line}"
        );
        client.assert_closed();
    }
    runtime.stop();
}

#[test]
fn slow_body_then_buffered_pipeline_and_half_close_make_progress_across_ticks() {
    let mut runtime = Runtime::start("pipeline-eof", "root", &["*"]);
    let mut client = runtime.connect();
    client.send("POST /submit HTTP/1.1\r\nHost: localhost\r\nContent-Length: 5\r\n\r\nhe");
    client.assert_no_response_yet();
    // More than the four-request tick budget, delivered in one write. There is
    // no later network input to wake up a wrongly parked userspace pipeline.
    client
        .send(&("llo".to_owned() + &"GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n".repeat(12)));
    client
        .0
        .get_mut()
        .shutdown(std::net::Shutdown::Write)
        .unwrap();
    assert_eq!(client.response(false).status, 202);
    for _ in 0..12 {
        assert_eq!(client.response(false).body, b"ok\n");
    }
    client.assert_closed();

    let mut truncated = runtime.connect();
    truncated.send("HEAD / HTTP/1.0\r\nContent-Length: 5\r\n\r\nx");
    truncated.assert_no_response_yet();
    truncated
        .0
        .get_mut()
        .shutdown(std::net::Shutdown::Write)
        .unwrap();
    let response = truncated.response(true);
    assert_eq!(response.version, "HTTP/1.0");
    assert_eq!(response.status, 400);
    assert!(response.header("content-length").parse::<usize>().unwrap() > 0);
    truncated.assert_closed();
    runtime.stop();
}

#[test]
fn access_logs_resolve_real_request_variables_and_missing_lifecycle_data() {
    let mut runtime = Runtime::start("access", "root", &["audit.test"]);
    let mut response_ids = Vec::new();
    for query in ["one", "two"] {
        let response = runtime.exchange(&format!("GET /health?probe={query} HTTP/1.1\r\nHost: audit.test:7777\r\nConnection: close\r\n\r\n"), false);
        assert_eq!(response.status, 200);
        response_ids.push(response.header("x-request-id").to_owned());
    }
    let logs = runtime.wait_log(&response_ids[1]);
    assert!(!logs.contains("probe="), "{logs}");
    let mut ids = Vec::new();
    for response_id in &response_ids {
        let line = logs
            .lines()
            .find(|line| line.contains(response_id))
            .unwrap();
        assert!(line.contains("|host=audit.test:7777|"), "{line}");
        assert!(
            line.contains("|uri=/health|url=http://audit.test:7777/health|"),
            "{line}"
        );
        assert!(
            line.contains("|method=GET|status=200|path=/health|"),
            "{line}"
        );
        let id = line
            .split('|')
            .find_map(|field| field.strip_prefix("id="))
            .unwrap();
        assert_eq!(id.len(), 32, "{line}");
        assert!(
            id.bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)),
            "{line}"
        );
        ids.push(id.to_owned());
    }
    assert_eq!(
        ids, response_ids,
        "logs and response headers must share the ID"
    );
    assert_ne!(ids[0], ids[1], "request ids must not be cached per worker");
    let lifecycle = logs
        .lines()
        .find(|line| line.contains("|master: active generation=1|"))
        .unwrap();
    assert!(
        lifecycle.contains("|host=-|id=-|uri=-|url=-|method=-|status=-|path=-|"),
        "{lifecycle}"
    );

    // Even a legacy template with method/status after the URI should fit a log line.
    let response = runtime.exchange(
        &format!(
            "GET /{}?secret=yes HTTP/1.1\r\nHost: audit.test\r\nConnection: close\r\n\r\n",
            "p".repeat(8192)
        ),
        false,
    );
    assert_eq!(response.status, 404);
    let id = response.header("x-request-id");
    let logs = runtime.wait_log(id);
    let line = logs.lines().find(|line| line.contains(id)).unwrap();
    assert!(line.contains("|method=GET|status=404|") && line.ends_with("|END"));
    for field in ["path=", "uri=", "url="] {
        let value = line
            .split('|')
            .find_map(|part| part.strip_prefix(field))
            .unwrap();
        assert_eq!(value.len(), 1024, "{field}");
    }
    runtime.stop();
}

#[test]
fn access_log_timings_reset_from_proxy_to_static_file_on_keep_alive() {
    fn millis(value: &str) -> u64 {
        let (seconds, fraction) = value.split_once('.').unwrap();
        assert_eq!(fraction.len(), 3, "{value}");
        assert!(
            seconds
                .bytes()
                .chain(fraction.bytes())
                .all(|b| b.is_ascii_digit())
        );
        seconds.parse::<u64>().unwrap() * 1000 + fraction.parse::<u64>().unwrap()
    }

    let origin = TcpListener::bind("127.0.0.1:0").unwrap();
    origin.set_nonblocking(true).unwrap();
    let directory = TempDirectory::new("log-timing");
    fs::create_dir(directory.0.join("site")).unwrap();
    fs::write(directory.0.join("site/local.txt"), "local").unwrap();
    let mut runtime = Runtime::start_in(directory, "root", &["edge.test"], |text| {
        text.replace("|END", "|times={request_time},{upstream_response_time}|END")
            + &format!(
                r#"
[[modules.http.routes]]
path = "/slow"
proxy_pass = "{}"
[[modules.http.routes]]
path = "/local.txt"
static_root = "site"
"#,
                origin.local_addr().unwrap()
            )
    });
    let mut client = runtime.connect();
    client.send("GET /slow HTTP/1.1\r\nHost: edge.test\r\n\r\n");
    let (mut upstream, _) = upstream_request(&origin, "GET /slow");
    thread::sleep(Duration::from_millis(50));
    upstream.send("HTTP/1.1 200 OK\r\nContent-Length: 6\r\nConnection: close\r\n\r\nremote");
    drop(upstream);
    let remote = client.response(false);
    assert_eq!(remote.body, b"remote");
    client.send("GET /local.txt HTTP/1.1\r\nHost: edge.test\r\nConnection: close\r\n\r\n");
    let local = client.response(false);
    assert_eq!(local.body, b"local");

    let logs = runtime.wait_log(local.header("x-request-id"));
    let times = |response: &Response| {
        let line = logs
            .lines()
            .find(|line| line.contains(response.header("x-request-id")))
            .unwrap();
        let (_, times) = line
            .strip_suffix("|END")
            .unwrap()
            .split_once("|times=")
            .unwrap();
        let (request, upstream) = times.split_once(',').unwrap();
        (millis(request), (upstream != "-").then(|| millis(upstream)))
    };
    let (request, upstream) = times(&remote);
    let upstream = upstream.expect("missing upstream_response_time");
    assert!(request >= upstream && upstream >= 45, "{logs}");
    assert_eq!(times(&local).1, None, "{logs}");
    runtime.stop();
}

#[test]
fn access_log_query_opt_in_preserves_path_privacy() {
    let mut runtime = Runtime::start_configured("log-query", "root", &["*"], |text| {
        text.replace(
            "access_log = true",
            "access_log = true\naccess_log_include_query = true",
        )
    });
    let response = runtime.exchange(
        "GET /health?probe=one HTTP/1.1\r\nHost: audit.test\r\nConnection: close\r\n\r\n",
        false,
    );
    assert_eq!(response.status, 200);
    let id = response.header("x-request-id");
    let logs = runtime.wait_log(id);
    let line = logs.lines().find(|line| line.contains(id)).unwrap();
    assert!(line.contains("|uri=/health?probe=one|url=http://audit.test/health?probe=one|"));
    assert!(line.contains("|path=/health|"));
    runtime.stop();
}

#[test]
fn check_validates_tcp_versions_and_rejects_plaintext_v3_without_binding() {
    let directory = TempDirectory::new("check");
    // Keep the port occupied throughout check. Any attempt to bind would fail.
    let reservation = TcpListener::bind("127.0.0.1:0").unwrap();
    let text = configuration(reservation.local_addr().unwrap(), "check", &["*"]);
    for version in ["v1", "v2", "v3"] {
        fs::write(
            directory.0.join("http.toml"),
            text.replace("version = \"v1\"", &format!("version = \"{version}\"")),
        )
        .unwrap();
        let mut check = ManagedChild::spawn(&directory.0, version, &["check", "-c", "http.toml"]);
        if version == "v3" {
            assert!(!check.wait().success(), "plaintext HTTP/3 must be rejected");
            assert!(
                check.logs().contains("requires [modules.http.tls]"),
                "{}",
                check.logs()
            );
        } else {
            assert!(check.wait().success(), "{version}: {}", check.logs());
            assert_eq!(fs::read_to_string(&check.stdout).unwrap(), "ok\n");
        }
        assert!(!directory.0.join("runtime-logs").exists());
        assert!(!directory.0.join("http.pid").exists());
    }
}

fn http2_config(text: String) -> String {
    text.replace("version = \"v1\"", "version = \"v2\"")
}

#[test]
fn mixed_plaintext_selects_protocol_per_connection_and_site_per_request() {
    let mut runtime = Runtime::start_configured("mixed", "", &["*"], |text| {
        let (settings, _) = text.split_once("[[modules.http.routes]]").unwrap();
        settings.replace("version = \"v1\"", "versions = ['v1', 'v2']")
            + r#"
[[modules.http.sites]]
server_names = ["one.test"]
[[modules.http.sites.routes]]
body = "first"
[[modules.http.sites]]
server_names = ["two.test"]
[[modules.http.sites.routes]]
body = "second"
"#
    });
    let mut http1 = runtime.connect();
    let mut http2 = runtime.connect_h2();
    for (id, host, expected) in [(1, "one.test", "first"), (3, "TWO.test:80", "second")] {
        http1.send(&format!("GET / HTTP/1.1\r\nHost: {host}\r\n\r\n"));
        http2.request(id, "GET", host, "/");
        assert_eq!(http1.response(false).body, expected.as_bytes());
        assert_eq!(http2.body(id), expected.as_bytes());
    }
    http1.send("GET / HTTP/1.1\r\nHost: unknown.test\r\n\r\n");
    assert_eq!(http1.response(false).status, 421);
    drop((http1, http2));
    runtime.stop();
}

#[test]
fn http2_plaintext_does_not_dispatch_http1_or_upgrade_requests() {
    let mut runtime = Runtime::start_configured("h2-preface", "root", &["*"], http2_config);
    for extra in [
        "Connection: close\r\n",
        "Connection: Upgrade, HTTP2-Settings\r\nUpgrade: h2c\r\nHTTP2-Settings: AAMAAABk\r\n",
    ] {
        let mut client = runtime.connect();
        client.send(&format!("GET / HTTP/1.1\r\nHost: localhost\r\n{extra}\r\n"));
        // The binary SETTINGS preface may have been sent before the server
        // discovered the protocol mismatch.
        let mut bytes = vec![];
        let result = client.0.take(32_768).read_to_end(&mut bytes);
        if let Err(error) = result {
            assert_eq!(error.kind(), io::ErrorKind::ConnectionReset);
        }
        assert!(bytes.len() < 32_768);
        assert!(!bytes.starts_with(b"HTTP/1."), "{bytes:?}");
    }
    let mut client = runtime.connect_h2();
    client.request(1, "GET", "localhost", "/health");
    assert_eq!(client.body(1), b"ok\n");
    let logs = runtime.wait_log("|status=200|");
    assert!(!logs.contains("|uri=/|"), "{logs}");
    drop(client);
    runtime.stop();
}

#[test]
fn http2_zero_initial_window_allows_headers_and_ping_but_stalls_data_until_credit() {
    let mut runtime = Runtime::start_configured("h2-window", "root", &["*"], http2_config);
    // SETTINGS_INITIAL_WINDOW_SIZE = 0. The connection window still has room.
    let mut client = h2_client::H2Client::with_settings(
        runtime.connect().0.into_inner(),
        false,
        &[0, 4, 0, 0, 0, 0],
    );
    client.request(1, "GET", "localhost", "/health");
    // A complete HEADERS block with indexed :status 200, without END_STREAM.
    assert_eq!(client.expect_frame(1, 4, 1)[0], 0x88);
    // Use a round trip instead of sleeping to prove the worker did not send DATA.
    client.frame(6, 0, 0, b"\0ping!\xff\x80");
    assert_eq!(client.expect_frame(6, 1, 0), b"\0ping!\xff\x80");
    client.frame(8, 0, 1, &3_u32.to_be_bytes());
    assert_eq!(client.read_body(1, true), b"ok\n");
    drop(client);
    runtime.stop();
}

#[test]
fn http2_continuations_reassemble_huffman_and_preserve_the_dynamic_table() {
    let mut runtime =
        Runtime::start_configured("h2-split", "root", &["www.example.com"], http2_config);
    let mut client = runtime.connect_h2();
    // Split inside the indexed Huffman :authority from RFC 7541 C.4.1
    // and again inside the literal :path. END_STREAM belongs to HEADERS.
    client.frame(1, 1, 1, b"\x82\x86\x41\x8c\xf1\xe3\xc2");
    client.frame(9, 0, 1, b"\xe5\xf2\x3a\x6b\xa0\xab\x90\xf4\xff\x04\x07/he");
    client.frame(9, 4, 1, b"alth");
    assert_eq!(client.body(1), b"ok\n");
    // Dynamic index 62 is now the previous :authority.
    client.frame(1, 5, 3, b"\x82\x86\xbe\x84");
    assert_eq!(client.body(3), b"root");
    drop(client);
    runtime.stop();
}

#[test]
fn http2_bad_first_frame_interleaving_and_invalid_hpack_send_connection_errors() {
    let mut runtime = Runtime::start_configured("h2-errors", "root", &["*"], http2_config);
    let mut client = h2_client::H2Client::preface(runtime.connect().0.into_inner(), false);
    client.frame(6, 0, 0, b"badfirst"); // PING instead of SETTINGS
    let mut first = client.read_frame();
    if first.0 == 4 {
        assert_eq!((first.1, first.2), (0, 0));
        first = client.read_frame();
        if first.0 == 8 {
            assert_eq!((first.1, first.2, first.3.len()), (0, 0, 4));
            first = client.read_frame();
        }
    }
    assert_eq!((first.0, first.1, first.2), (7, 0, 0));
    assert_eq!(first.3[4..8], 1_u32.to_be_bytes()); // PROTOCOL_ERROR
    drop(client);

    for (split, kind, flags, id, payload, code) in [
        (true, 6, 0, 0, b"badframe".as_slice(), 1_u32), // interleaved PING
        (true, 9, 4, 3, b"\x84", 1),                    // wrong CONTINUATION stream
        (false, 9, 4, 1, b"\x84", 1),                   // unexpected CONTINUATION
        (false, 1, 5, 1, b"\x80", 9),                   // HPACK index 0: COMPRESSION_ERROR
        (false, 1, 5, 1, b"\x01\x81\x00", 9),           // invalid Huffman padding
        (false, 6, 0, 0, b"short", 6),                  // PING: FRAME_SIZE_ERROR
        (false, 4, 1, 0, &[0; 6], 6),                   // nonempty SETTINGS ACK
        (false, 4, 0, 0, &[0, 4, 128, 0, 0, 0], 3),     // invalid initial window
        (false, 8, 0, 0, &[0; 4], 1),                   // connection window increment of zero
    ] {
        let mut client = runtime.connect_h2();
        if split {
            client.frame(1, 1, 1, b"\x82\x86");
        }
        client.frame(kind, flags, id, payload);
        let goaway = client.expect_frame(7, 0, 0);
        assert_eq!(
            goaway[4..8],
            code.to_be_bytes(),
            "frame {kind}, stream {id}"
        );
    }
    runtime.stop();
}

#[test]
fn http2_header_rate_budget_is_applied_across_a_complete_field_block() {
    let mut runtime = Runtime::start_configured("h2-quota", "root", &["*"], |text| {
        http2_config(text).replace("max_connections = 128", "max_hpack_bytes_per_sec = 10")
    });
    let mut client = runtime.connect_h2();
    client.request(1, "GET", "localhost", "/health");
    let goaway = client.expect_frame(7, 0, 0);
    assert_eq!(goaway[..4], 0_u32.to_be_bytes());
    assert_eq!(goaway[4..8], 11_u32.to_be_bytes()); // ENHANCE_YOUR_CALM
    let mut other = runtime.connect_h2();
    other.frame(1, 5, 1, b"\x82\x86\x84\x01\x01a");
    assert_eq!(other.body(1), b"root");
    drop(other);
    runtime.stop();
}

#[test]
fn http2_invalid_stream_window_increments_reset_only_the_affected_upload() {
    let mut runtime = Runtime::start_configured("h2-rst", "root", &["*"], http2_config);
    let mut client = runtime.connect_h2();
    // Zero is a protocol error. Adding 2^31-1 to a positive window overflows
    // it and must produce a stream-level FLOW_CONTROL_ERROR.
    for (id, increment, code) in [(1, 0_u32, 1_u32), (3, 0x7fff_ffff, 3)] {
        client.request(id, "POST", "localhost", "/submit");
        client.frame(8, 0, id, &increment.to_be_bytes());
        assert_eq!(client.expect_frame(3, 0, id), code.to_be_bytes());
    }
    client.request(5, "GET", "localhost", "/health");
    assert_eq!(client.body(5), b"ok\n");
    drop(client);
    runtime.stop();
}

#[test]
fn http2_refused_stream_keeps_hpack_state_and_releases_capacity_after_upload() {
    let mut runtime = Runtime::start_configured("h2-concurrency", "root", &["*"], |text| {
        http2_config(text).replace("max_connections = 128", "max_concurrent_streams = 1")
    });
    let mut client = h2_client::H2Client::preface(runtime.connect().0.into_inner(), false);
    let settings = client.exchange_settings(&[]);
    assert!(settings.chunks_exact(6).any(|s| s == [0, 3, 0, 0, 0, 1]));
    client.request(1, "POST", "localhost", "/submit");
    // The refused stream inserts :authority into the dynamic table.
    client.frame(1, 5, 3, b"\x82\x86\x41\x09localhost\x84");
    assert_eq!(client.expect_frame(3, 0, 3), 7_u32.to_be_bytes()); // REFUSED_STREAM
    client.frame(0, 1, 1, b"done");
    assert_eq!(client.body(1), b"accepted");
    client.frame(1, 5, 5, b"\x82\x86\xbe\x04\x07/health"); // index 62
    assert_eq!(client.body(5), b"ok\n");
    drop(client);
    runtime.stop();
}

#[test]
fn http2_continue_and_window_updates_allow_an_upload_larger_than_two_windows() {
    let mut runtime = Runtime::start_configured("h2-upload", "root", &["*"], |text| {
        http2_config(text).replace("max_body_bytes = 65536", "max_body_bytes = 1048577")
    });
    let mut client = runtime.connect_h2();
    // Literal fields with indexed names content-length (28) and expect (35).
    client.frame(
        1,
        4,
        1,
        b"\x83\x86\x01\x09localhost\x04\x07/submit\x0f\x0d\x071048577\x0f\x14\x0c100-continue",
    );
    assert_eq!(client.expect_frame(1, 4, 1), b"\x08\x03100");

    // Send only within both advertised windows, stopping until the worker
    // returns credit at the connection (0) and stream (1) levels.
    let mut windows = client.upload_windows;
    assert_eq!(windows, [512 * 1024, 128 * 1024]);
    let mut remaining = 1_048_577;
    let chunk = [b'x'; 16_384];
    while remaining > 0 {
        let n = remaining.min(chunk.len()).min(windows[0]).min(windows[1]);
        if n == 0 {
            let (kind, flags, id, bytes) = client.read_frame();
            assert_eq!((kind, flags, bytes.len()), (8, 0, 4));
            assert!(id <= 1);
            let credit = u32::from_be_bytes(bytes.try_into().unwrap()) & 0x7fff_ffff;
            assert!(credit > 0);
            windows[id as usize] += credit as usize;
            assert!(windows[id as usize] <= client.upload_windows[id as usize]);
            continue;
        }
        remaining -= n;
        client.frame(0, u8::from(remaining == 0), 1, &chunk[..n]);
        windows[0] -= n;
        windows[1] -= n;
    }
    assert_eq!(client.body(1), b"accepted");
    drop(client);
    runtime.stop();
}

#[test]
fn http2_rejects_bad_pseudo_fields_and_trailers_without_losing_later_streams() {
    let mut runtime = Runtime::start_configured("h2-trailers", "root", &["*"], http2_config);
    let mut client = runtime.connect_h2();
    // Two :method fields in the initial block, then :path in a trailer.
    client.frame(1, 5, 1, b"\x82\x83\x86\x01\x09localhost\x84");
    assert_eq!(client.expect_frame(3, 0, 1), 1_u32.to_be_bytes());
    client.request(3, "POST", "localhost", "/submit");
    client.frame(1, 5, 3, b"\x84");
    assert_eq!(client.expect_frame(3, 0, 3), 1_u32.to_be_bytes());

    client.request(5, "POST", "localhost", "/submit");
    client.frame(1, 5, 5, b"\x0f\x0d\x010"); // forbidden content-length trailer
    assert_eq!(client.expect_frame(1, 5, 5)[0], 0x8c); // indexed :status 400
    client.request(7, "POST", "localhost", "/submit");
    client.frame(0, 0, 7, b"body");
    client.frame(1, 5, 7, b"\x00\x08x-digest\x02ok");
    assert_eq!(client.body(7), b"accepted");
    drop(client);
    runtime.stop();
}

#[test]
fn http2_prior_knowledge_multiplexes_requests_and_enforces_limits_per_stream() {
    let mut runtime = Runtime::start_configured("h2", "root", &["site.test"], |text| {
        http2_config(text).replace("max_body_bytes = 65536", "max_body_bytes = 4")
    });
    let mut client = runtime.connect_h2();
    // An unfinished upload must not prevent a later stream from completing.
    client.request(1, "POST", "site.test", "/submit");
    client.frame(0, 0, 1, b"ab");
    client.request(3, "GET", "site.test", "/health?secret=hidden");
    assert_eq!(client.body(3), b"ok\n");
    client.frame(0, 1, 1, b"cd");
    assert_eq!(client.body(1), b"accepted");
    runtime.wait_log("|uri=/submit|url=http://site.test/submit|method=POST|status=202|");
    let logs = runtime.wait_log("|uri=/health|url=http://site.test/health|method=GET|status=200|");
    assert!(!logs.contains("secret=hidden"), "{logs}");

    client.request(5, "GET", "blocked.test", "/health");
    assert_ne!(client.body(5), b"ok\n");
    runtime.wait_log("|status=403|");
    client.request(7, "POST", "site.test", "/submit");
    client.frame(0, 1, 7, b"12345");
    assert_ne!(client.body(7), b"accepted");
    runtime.wait_log("|status=413|");

    // Neither rejection closes the connection or contaminates later streams.
    client.request(9, "HEAD", "site.test", "/");
    assert!(client.body(9).is_empty());
    client.request(11, "GET", "site.test", "/");
    assert_eq!(client.body(11), b"root");
    drop(client);
    runtime.stop();
}

#[test]
fn http2_request_limit_sends_goaway_and_finishes_the_last_upload() {
    let mut runtime = Runtime::start_configured("h2-goaway", "root", &["*"], |text| {
        http2_config(text).replace(
            "access_log = true",
            "access_log = true\nkeep_alive_max_requests = 2",
        )
    });
    let mut transport = runtime.connect();
    {
        let mut client = h2_client::H2Client::new(transport.0.get_mut(), false);
        client.request(1, "GET", "localhost", "/health");
        assert_eq!(client.body(1), b"ok\n");
        client.request(3, "POST", "localhost", "/submit");

        // Allow one round trip between announcing shutdown and sending
        // the definitive last stream ID. Keep the last request open for both.
        for last in [0x7fff_ffff_u32, 3] {
            let payload = client.expect_frame(7, 0, 0);
            assert_eq!(payload[..4], last.to_be_bytes());
            assert_eq!(payload[4..8], [0; 4]); // NO_ERROR
            if last != 3 {
                let ping = client.expect_frame(6, 0, 0);
                assert_eq!(ping.len(), 8);
                client.frame(6, 1, 0, &ping);
            }
        }
        client.frame(0, 1, 3, b"done");
        assert_eq!(client.body(3), b"accepted");
    }
    transport.assert_closed();
    runtime.stop();
}

#[test]
fn http2_upload_timeout_and_client_reset_are_isolated_to_their_streams() {
    let mut runtime = Runtime::start_configured("h2-timeout", "root", &["*"], |text| {
        http2_config(text).replace(
            "idle_timeout_ms = 15000",
            "idle_timeout_ms = 15000\nbody_timeout_ms = 750\nmin_read_bytes_per_sec = 0",
        )
    });
    let mut client = runtime.connect_h2();
    client.request(1, "POST", "localhost", "/submit");
    client.frame(0, 0, 1, b"partial");
    // No further socket activity to wake the worker before the body deadline.
    assert_ne!(client.body(1), b"accepted");
    runtime.wait_log("|uri=/submit|url=http://localhost/submit|method=POST|status=408|");

    // The GET proves both new uploads have reached the worker before reset.
    client.request(3, "POST", "localhost", "/submit");
    client.request(5, "POST", "localhost", "/submit");
    client.request(7, "GET", "localhost", "/health");
    assert_eq!(client.body(7), b"ok\n");
    client.frame(3, 0, 3, &8_u32.to_be_bytes()); // RST_STREAM(CANCEL)
    client.frame(0, 1, 5, b"done");
    assert_eq!(client.body(5), b"accepted");
    client.request(9, "GET", "localhost", "/");
    assert_eq!(client.body(9), b"root");
    drop(client);
    runtime.stop();
}

#[test]
fn http2_trusted_proxy_quota_is_held_only_for_the_inflight_stream() {
    let mut runtime = Runtime::start_configured("h2-limit", "root", &["*"], |text| {
        http2_config(text).replace(
            "max_connections = 128",
            "max_connections_per_ip = 1\ntrusted_proxies = [\"127.0.0.1\"]",
        )
    });
    // Without X-Forwarded-For both streams are charged to the proxy itself.
    let mut client = runtime.connect_h2();
    client.request(1, "POST", "localhost", "/submit");
    client.request(3, "GET", "localhost", "/health");
    assert_ne!(client.body(3), b"ok\n");
    runtime.wait_log("|status=503|");
    client.frame(0, 1, 1, b"done");
    assert_eq!(client.body(1), b"accepted");
    client.request(5, "GET", "localhost", "/health");
    assert_eq!(client.body(5), b"ok\n");
    drop(client);
    runtime.stop();
}

#[test]
fn http2_reset_returns_the_proxy_slot_before_admitting_the_next_stream() {
    let mut runtime = Runtime::start_configured("h2-reset", "root", &["*"], |text| {
        http2_config(text).replace(
            "max_connections = 128",
            "max_connections_per_ip = 1\ntrusted_proxies = ['127.0.0.1']",
        )
    });
    let mut wire = runtime.connect().0.into_inner();
    let mut client = h2_client::H2Client::new(wire.try_clone().unwrap(), false);
    client.request(1, "POST", "localhost", "/submit");
    client.request(3, "GET", "localhost", "/health");
    assert!(client.body(3).is_empty());
    runtime.wait_log("|status=503|");
    // A single write carries RST_STREAM(CANCEL) and the next HEADERS.
    let mut batch = b"\0\0\x04\x03\0\0\0\0\x01\0\0\0\x08".to_vec();
    let block = b"\x82\x86\x01\x09localhost\x04\x07/health";
    batch.extend_from_slice(&[0, 0, block.len() as u8, 1, 5, 0, 0, 0, 5]);
    batch.extend_from_slice(block);
    wire.write_all(&batch).unwrap();
    assert_eq!(client.body(5), b"ok\n");
    drop((client, wire));
    runtime.stop();
}

#[test]
fn http2_proxy_frames_an_upload_for_an_http1_origin_and_keeps_other_streams_live() {
    let origin = TcpListener::bind("127.0.0.1:0").unwrap();
    origin.set_nonblocking(true).unwrap();
    let mut runtime = Runtime::start_configured("h2-proxy", "root", &["edge.test"], |text| {
        http2_config(text)
            + &format!(
                "\n[[modules.http.routes]]\npath = \"/api\"\nmethod = \"POST\"\nproxy_pass = \"{}\"\n",
                origin.local_addr().unwrap()
            )
    });
    let mut client = runtime.connect_h2();
    client.request(1, "POST", "edge.test", "/api?q=one");
    client.frame(0, 1, 1, b"upload");
    let (mut upstream, headers) = upstream_request(&origin, "POST /api?q=one");
    assert_eq!(headers["x-forwarded-host"], "edge.test");
    assert_eq!(headers["transfer-encoding"], "chunked");
    assert!(!headers.contains_key("content-length"));
    let mut body = vec![];
    while upstream.read_chunk(&mut body, 1024) > 0 {}
    assert_eq!(body, b"upload");
    // Split the origin head and wait for separate body reads. The relay
    // must rearm the origin after each incomplete read.
    upstream.send("HTTP/1.1 201 Created\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n");
    client.request(3, "GET", "edge.test", "/health");
    assert_eq!(client.body(3), b"ok\n");
    upstream.send("\r\n");
    assert!(!client.expect_frame(1, 4, 1).is_empty());
    upstream.send("1\r\no\r\n");
    assert_eq!(client.expect_frame(0, 0, 1), b"o");
    upstream.send("5\r\nrigin\r\n0\r\n\r\n");
    drop(upstream);
    assert_eq!(client.read_body(1, true), b"rigin");
    runtime.wait_log("|uri=/api|url=http://edge.test/api|method=POST|status=201|");
    drop(client);
    runtime.stop();
}

#[test]
fn http2_proxy_completes_fixed_uploads_only_after_valid_trailers() {
    let origin = TcpListener::bind("127.0.0.1:0").unwrap();
    origin.set_nonblocking(true).unwrap();
    let mut runtime = Runtime::start_configured("h2-fixed", "root", &["edge.test"], |text| {
        http2_config(text)
            + &format!(
                "\n[[modules.http.routes]]\npath = '/api'\nmethod = 'POST'\nproxy_pass = '{}'\n",
                origin.local_addr().unwrap()
            )
    });
    let mut client = runtime.connect_h2();
    for id in [1, 3, 5] {
        // POST with Content-Length: 3, leaving the upload open for trailers.
        client.frame(
            1,
            4,
            id,
            b"\x83\x86\x01\x09edge.test\x04\x04/api\x0f\x0d\x013",
        );
        client.frame(0, 0, id, b"abc");
        let (mut peer, headers) = upstream_request(&origin, "POST /api");
        assert_eq!(headers["transfer-encoding"], "chunked");
        assert!(!headers.contains_key("content-length"));
        let mut prefix = [0; 8];
        peer.0.read_exact(&mut prefix).unwrap();
        assert_eq!(&prefix, b"3\r\nabc\r\n");
        match id {
            1 => {
                client.frame(1, 5, id, b"\x00\x08x-digest\x02ok");
                let mut last = [0; b"0\r\nx-digest: ok\r\n\r\n".len()];
                peer.0.read_exact(&mut last).unwrap();
                assert_eq!(&last, b"0\r\nx-digest: ok\r\n\r\n");
                peer.send("HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 2\r\n\r\nok");
                assert_eq!(client.body(id), b"ok");
            }
            3 => {
                // A forbidden trailer cancels the relay before completion.
                client.frame(1, 5, id, b"\x0f\x0d\x013");
                assert!(client.body(id).is_empty());
                runtime.wait_log("|method=POST|status=400|");
            }
            _ => {
                // An early origin rejection must not wait for END_STREAM.
                peer.send("HTTP/1.1 413 Too Large\r\nContent-Length: 6\r\n\r\ndenied");
                assert_eq!(client.body(id), b"denied");
            }
        }
        peer.assert_closed();
    }
    client.request(7, "GET", "edge.test", "/health");
    assert_eq!(client.body(7), b"ok\n");
    drop(client);
    runtime.stop();
}

#[test]
fn http2_proxy_idle_timeout_returns_504_without_losing_the_connection() {
    let origin = TcpListener::bind("127.0.0.1:0").unwrap();
    origin.set_nonblocking(true).unwrap();
    let mut runtime = Runtime::start_configured("h2-idle", "root", &["*"], |text| {
        http2_config(text).replace("idle_timeout_ms = 15000", "idle_timeout_ms = 400")
            + &format!(
                "\n[[modules.http.routes]]\npath = '/slow'\nproxy_pass = '{}'\n",
                origin.local_addr().unwrap()
            )
    });
    let mut client = runtime.connect_h2();
    client.request(1, "GET", "localhost", "/slow");
    let (mut upstream, _) = upstream_request(&origin, "GET /slow");
    assert!(client.body(1).is_empty());
    client.request(3, "GET", "localhost", "/health");
    assert_eq!(client.body(3), b"ok\n");
    upstream.assert_closed();
    runtime.wait_log("|uri=/slow|url=http://localhost/slow|method=GET|status=504|");
    drop(client);
    runtime.stop();
}

#[test]
fn http2_streams_static_files_beyond_the_initial_flow_control_window() {
    let directory = TempDirectory::new("h2-files");
    let site = directory.0.join("site");
    fs::create_dir(&site).unwrap();
    let data: Vec<_> = (0..192 * 1024 + 23).map(|i| (i % 251) as u8).collect();
    fs::write(site.join("data.bin"), &data).unwrap();
    let mut runtime = Runtime::start_in(directory, "root", &["*"], |text| {
        http2_config(text)
            + "\n[[modules.http.routes]]\npath = \"/data.bin\"\nstatic_root = \"site\"\n"
    });
    let mut client = runtime.connect_h2();
    client.request(1, "GET", "localhost", "/data.bin");
    assert_eq!(client.body(1), data);
    drop(client);
    runtime.stop();
}

#[test]
fn sighup_switches_routes_and_drains_an_inflight_old_connection() {
    let mut runtime = Runtime::start("reload", "old-generation", &["*"]);
    let mut idle = runtime.connect();
    idle.send("GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n");
    assert_eq!(idle.response(false).status, 200);
    let mut old = runtime.connect();
    old.send("GET / HTTP/1.1\r\nHost: local");
    old.assert_no_response_yet();
    runtime.write_config(&configuration(runtime.address, "new-generation", &["*"]));
    runtime.master.signal(libc::SIGHUP);
    runtime.wait_generation(2);
    let new = runtime.exchange(
        "GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        false,
    );
    assert_eq!(new.body, b"new-generation");
    // The old worker must not wait forever for an idle keep-alive peer.
    idle.assert_closed();
    // But a request already in progress retains its old immutable route snapshot.
    old.send("host\r\n\r\n");
    let response = old.response(false);
    assert_eq!(response.body, b"old-generation");
    assert_eq!(response.header("connection"), "close");
    old.assert_closed();
    let logs = runtime.wait_log("master: reaped generation=1 ");
    assert!(!logs.contains("master: restart scheduled"), "{logs}");
    drop(old);
    drop(idle);
    runtime.stop();
}

#[test]
fn sighup_rebuilds_prefix_and_regex_routes_while_inflight_requests_keep_old_rules() {
    let mut runtime =
        Runtime::start_configured("matching-reload", "root", &["*"], with_matching_routes);
    for (path, status) in [
        ("/reports/42", 200),
        ("/reports/word", 404),
        ("/api", 200),
        ("/apix", 200),
        ("/assets", 404),
        ("/assets/", 200),
        ("/assets/css/main.css", 200),
    ] {
        let response = runtime.exchange(
            &format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"),
            false,
        );
        assert_eq!(
            response.status, status,
            "before reload {path}: {response:?}"
        );
    }
    let mut old = runtime.connect();
    old.send("GET /assets/css/main.css HTTP/1.1\r\nHost: local");
    old.assert_no_response_yet();
    let updated = with_matching_routes(configuration(runtime.address, "root", &["*"]))
        .replace("/reports/[0-9]+", "/reports/[a-z]+")
        .replace("/api", "/api/")
        .replace("/assets/", "/assets/images/");
    runtime.write_config(&updated);
    runtime.master.signal(libc::SIGHUP);
    runtime.wait_generation(2);
    for (path, body) in [
        ("/reports/word", "numeric-report"),
        ("/api/", "api-prefix"),
        ("/api/users/alice", "api-prefix"),
        ("/assets/images/", "asset-tree"),
        ("/assets/images/logo.css", "asset-tree"),
    ] {
        let response = runtime.exchange(
            &format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"),
            false,
        );
        assert_eq!(response.status, 200, "after reload {path}: {response:?}");
        assert_eq!(response.body, body.as_bytes(), "after reload {path}");
    }
    for path in [
        "/reports/42",
        "/api",
        "/apix",
        "/assets",
        "/assets/",
        "/assets/css/main.css",
    ] {
        let response = runtime.exchange(
            &format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"),
            false,
        );
        assert_eq!(response.status, 404, "after reload {path}: {response:?}");
    }
    // This path no longer matches in generation 2, but an in-flight request
    // must finish using the generation 1 immutable prefix table.
    old.send("host\r\n\r\n");
    let response = old.response(false);
    assert_eq!(response.status, 200);
    assert_eq!(response.body, b"asset-tree");
    assert_eq!(response.header("connection"), "close");
    old.assert_closed();
    let logs = runtime.wait_log("master: reaped generation=1 ");
    assert!(!logs.contains("master: restart scheduled"), "{logs}");
    drop(old);
    runtime.stop();
}

#[test]
fn invalid_http_reload_keeps_the_old_generation_and_does_not_open_candidate_logs() {
    let mut runtime = Runtime::start("reload-invalid", "still-active", &["*"]);
    let mut old = runtime.connect();
    old.send("GET / HTTP/1.1\r\nHost: localhost\r\n\r\n");
    assert_eq!(old.response(false).body, b"still-active");
    let invalid = configuration(runtime.address, "not-promoted", &["*"])
        .replace("version = \"v1\"", "version = \"v3\"")
        .replace("runtime-logs", "candidate-must-not-exist/nested");
    runtime.write_config(&invalid);
    runtime.master.signal(libc::SIGHUP);
    let logs = runtime.wait_log("master: reload rejected:");
    assert!(!logs.contains("master: spawned generation=2"), "{logs}");
    assert!(!logs.contains("master: active generation=2"), "{logs}");
    assert!(
        !runtime
            .directory
            .0
            .join("candidate-must-not-exist")
            .exists()
    );
    old.send("GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    assert_eq!(old.response(false).body, b"still-active");
    old.assert_closed();
    let new = runtime.exchange(
        "GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        false,
    );
    assert_eq!(new.body, b"still-active");
    drop(old);
    runtime.stop();
}

#[test]
fn configured_header_and_body_limits_reject_oversized_requests_without_stalling() {
    let mut runtime = Runtime::start_configured("limits", "root", &["*"], |text| {
        text.replace("max_header_bytes = 16384", "max_header_bytes = 256")
            .replace("max_body_bytes = 65536", "max_body_bytes = 4")
    });
    let mut headers = runtime.connect();
    headers.send(&format!(
        "GET / HTTP/1.1\r\nHost: localhost\r\nX-Large: {}\r\n\r\n",
        "x".repeat(300)
    ));
    assert_eq!(headers.response(false).status, 431);
    headers.assert_closed();
    let mut body = runtime.connect();
    // The framing limit is known from the header, so do not send the large body.
    body.send("POST /submit HTTP/1.1\r\nHost: localhost\r\nContent-Length: 5\r\n\r\n");
    assert_eq!(body.response(false).status, 413);
    body.assert_closed();
    let healthy = runtime.exchange(
        "GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        false,
    );
    assert_eq!(healthy.status, 200);
    drop(headers);
    drop(body);
    runtime.stop();
}

#[test]
fn route_selection_uses_canonical_path_and_access_logs_keep_the_original_peer_and_uri() {
    let mut runtime = Runtime::start_configured("canonical", "root", &["*"], |text| {
        let mut text = text.replace(
            "|END\"",
            "|ip={remote_addr}|port={remote_port}|peer={peer_addr}|END\"",
        );
        text.push_str(
            r#"
[[modules.http.routes]]
path = "/admin"
status = 403
[[modules.http.routes]]
match_type = "prefix"
path = "/"
body = "public"
"#,
        );
        text
    });
    let mut client = runtime.connect();
    let addr = client.0.get_ref().local_addr().unwrap();
    for (path, expected) in [
        ("/public", 200),
        ("/admin", 403),
        ("//admin", 403),
        ("/%61dmin?x=//%2f", 403),
        ("/%2e%2e/admin", 400),
        ("/a%2fb", 400),
    ] {
        client.send(&format!(
            "GET {path} HTTP/1.1\r\nHost: test\r\nX-Forwarded-For: 192.0.2.1\r\n\r\n"
        ));
        assert_eq!(client.response(false).status, expected, "{path}");
    }
    client.send("GET / HTTP/1.1\r\nHost: x\r\nHost: y\r\n\r\n");
    let error = client.response(false);
    assert_eq!(error.status, 400);
    let logs = runtime.wait_log(error.header("x-request-id"));
    let peer = format!("|ip=127.0.0.1|port={}|peer={addr}|", addr.port());
    for needle in ["|uri=/%61dmin|", error.header("x-request-id")] {
        assert!(
            logs.lines()
                .any(|line| line.contains(needle) && line.contains(&peer)),
            "{logs}"
        );
    }
    runtime.stop();
}

#[test]
fn request_deadlines_return_408_and_let_the_old_generation_exit_without_a_process_deadline() {
    let mut runtime = Runtime::start_configured("deadlines", "old", &["*"], |text| {
        text.replace(
            "idle_timeout_ms = 15000",
            "idle_timeout_ms = 5000\nheader_timeout_ms = 600\nbody_timeout_ms = 850\nmin_read_bytes_per_sec = 0",
        )
    });
    let mut header = runtime.connect();
    let mut body = runtime.connect();
    let mut chunked = runtime.connect();
    header.send("GET / HTTP/1.1\r\nHost: ");
    body.send("POST /submit HTTP/1.1\r\nHost: test\r\nContent-Length: 30\r\n\r\nx");
    chunked
        .send("POST /submit HTTP/1.1\r\nHost: test\r\nTransfer-Encoding: chunked\r\n\r\n1e\r\nx");
    header.assert_no_response_yet();
    header.send("t");
    body.send("y");
    chunked.send("y");
    runtime.write_config(&configuration(runtime.address, "new", &["*"]));
    runtime.master.signal(libc::SIGHUP);
    runtime.wait_generation(2);
    let new = runtime.exchange(
        "GET / HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n",
        false,
    );
    assert_eq!(new.body, b"new");
    // No further network input. The worker must service all three timers while draining.
    for mut client in [header, body, chunked] {
        let response = client.response(false);
        assert_eq!(response.status, 408);
        assert_eq!(response.header("connection"), "close");
        client.assert_closed();
    }
    let logs = runtime.wait_log("master: reaped generation=1 ");
    assert_eq!(logs.matches("|status=408|").count(), 3, "{logs}");
    runtime.stop();
}

#[test]
fn stalled_response_releases_the_worker_slot_before_idle_timeout() {
    let mut runtime =
        Runtime::start_configured("write-timeout", &"x".repeat(65536), &["*"], |text| {
            text.replace(
                "max_connections = 128",
                "max_connections = 1\nwrite_timeout_ms = 500\nmin_write_bytes_per_sec = 0",
            )
        });
    let mut stalled = runtime.connect();
    socket2::SockRef::from(stalled.0.get_ref())
        .set_recv_buffer_size(4096)
        .unwrap();
    // Queue more response data than the socket buffers can hold. Keep this
    // client open without reading anything, even while probing the same worker.
    stalled.send(&"GET / HTTP/1.1\r\nHost: test\r\n\r\n".repeat(256));
    runtime.wait_log("|uri=/|");
    assert_eq!(runtime.connect().response(false).status, 503);

    // The worker rejects excess connections immediately, before any request.
    // The poll deadline (10 s) is shorter than the configured 15 s idle timeout.
    let mut fresh = wait_for_admission(&runtime, "stalled writer to release the worker slot");
    fresh.send("GET /health HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n");
    assert_eq!(fresh.response(false).status, 200);
    assert!(runtime.logs().matches("|uri=/|").count() < 256);
    runtime.stop();
}

#[test]
fn ip_limit_rejects_without_a_request_and_releases_the_slot_after_timeout() {
    let mut runtime = Runtime::start_configured("ip-limit", "root", &["*"], |text| {
        text.replace(
            "max_connections = 128",
            "max_connections = 8\nmax_connections_per_ip = 1\nmin_read_grace_ms = 800\nmin_read_bytes_per_sec = 1024",
        ) + "\n[timer]\nbackend = \"rbtree\"\n"
    });
    let mut first = runtime.connect();
    first.send("GET /health HTTP/1.1\r\nHost: test\r\n\r\nG");
    assert_eq!(first.response(false).status, 200);
    for _ in 0..8 {
        let mut rejected = runtime.connect();
        let response = rejected.response(false);
        assert_eq!(response.status, 503);
        assert_eq!(response.header("connection"), "close");
        rejected.assert_closed();
    }
    assert_eq!(first.response(false).status, 408);
    first.assert_closed();
    let response = runtime.exchange(
        "GET /health HTTP/1.1\r\nHost: test\r\nConnection: close\r\n\r\n",
        false,
    );
    assert_eq!(response.status, 200);
    let logs = runtime.wait_log("HTTP connection rejected");
    assert_eq!(
        logs.matches("HTTP connection rejected").count(),
        1,
        "{logs}"
    );
    runtime.stop();
}

fn proxy_runtime(label: &str, proxies: &str) -> Runtime {
    Runtime::start_configured(label, "root", &["*"], |text| {
        text.replace(
            "max_connections = 128",
            &format!("max_connections_per_ip = 1\ntrusted_proxies = {proxies}"),
        )
        .replace(
            "|END\"",
            "|remote={remote_addr}|client={client_ip}|peer={peer_addr}|END\"",
        )
    })
}

fn assert_client_log(runtime: &mut Runtime, stream: &Client, response: &Response, ip: &str) {
    let peer = stream.0.get_ref().local_addr().unwrap();
    let expected = format!("|remote={ip}|client={ip}|peer={peer}|");
    let id = response.header("x-request-id");
    let logs = runtime.wait_log(id);
    assert!(
        logs.lines()
            .any(|line| line.contains(id) && line.contains(&expected)),
        "missing {expected} for {id}: {logs}"
    );
}

#[test]
fn trusted_proxy_enforces_forwarded_quota_before_receiving_the_body() {
    let mut runtime = proxy_runtime("proxy-body", r#"["127.0.0.1", "10.0.0.0/8"]"#);
    let mut first = runtime.connect();
    first.send(
        "POST /submit HTTP/1.1\r\nHost: test\r\nContent-Length: 2\r\n\
         X-Forwarded-For: 192.0.2.1, 198.51.100.7\r\nx-forwarded-for: 10.0.0.1\r\n\r\na",
    );
    first.assert_no_response_yet();
    let mut same = runtime.connect();
    same.send(
        "POST /submit HTTP/1.1\r\nHost: test\r\nContent-Length: 2\r\n\
         X-Forwarded-For: 198.51.100.7\r\n\r\n",
    );
    let rejected = same.response(false);
    assert_eq!(rejected.status, 503);
    assert_eq!(rejected.header("connection"), "close");
    assert_client_log(&mut runtime, &same, &rejected, "198.51.100.7");
    same.assert_closed();

    let mut other = runtime.connect();
    other.send("GET / HTTP/1.1\r\nHost: test\r\nX-Forwarded-For: 2001:db8::1\r\n\r\n");
    let get = other.response(false);
    assert_eq!(get.status, 200);
    assert_client_log(&mut runtime, &other, &get, "2001:db8::1");
    first.send("b");
    let post = first.response(false);
    assert_eq!(post.status, 202);
    assert_client_log(&mut runtime, &first, &post, "198.51.100.7");
    runtime.stop();
}

#[test]
fn proxy_pipeline_releases_each_slot_before_the_next_pooled_request() {
    let mut runtime = proxy_runtime("proxy-pipeline", r#"["127.0.0.1"]"#);
    let first = "GET / HTTP/1.1\r\nHost: test\r\nX-Forwarded-For: 192.0.2.1\r\n\r\n";
    let next = "GET / HTTP/1.1\r\nHost: test\r\nX-Forwarded-For: 192.0.2.2\r\n\r\n";
    let mut pool = runtime.connect();
    pool.send(&format!("{first}{next}{next}"));
    for ip in ["192.0.2.1", "192.0.2.2", "192.0.2.2"] {
        let response = pool.response(false);
        assert_eq!(response.status, 200);
        assert_client_log(&mut runtime, &pool, &response, ip);
    }
    let mut other = runtime.connect();
    other.send(first);
    assert_eq!(other.response(false).status, 200);
    other.send(next);
    assert_eq!(other.response(false).status, 200);
    pool.send(next);
    assert_eq!(pool.response(false).status, 200);

    let without_xff = "GET / HTTP/1.1\r\nHost: test\r\n\r\n";
    pool.send(without_xff);
    let fallback = pool.response(false);
    assert_eq!(fallback.status, 200);
    assert_client_log(&mut runtime, &pool, &fallback, "127.0.0.1");
    assert_eq!(runtime.exchange(without_xff, false).status, 200);
    assert_eq!(runtime.exchange(next, false).status, 200);
    runtime.stop();
}

#[test]
fn invalid_forwarding_chain_is_rejected_only_from_a_trusted_peer() {
    let request =
        "GET / HTTP/1.1\r\nHost: test\r\nX-Forwarded-For: 192.0.2.1, invalid, 10.0.0.1\r\n\r\n";
    let mut trusted = proxy_runtime("proxy-invalid", r#"["127.0.0.1", "10.0.0.0/8"]"#);
    let mut bad = trusted.connect();
    bad.send(request);
    assert_eq!(bad.response(false).status, 400);
    bad.assert_closed();
    trusted.stop();

    let mut untrusted = proxy_runtime("proxy-untrusted", r#"["10.0.0.0/8"]"#);
    let mut client = untrusted.connect();
    client.send(request);
    let response = client.response(false);
    assert_eq!(response.status, 200);
    assert_client_log(&mut untrusted, &client, &response, "127.0.0.1");
    let mut blocked = untrusted.connect();
    assert_eq!(blocked.response(false).status, 503);
    blocked.assert_closed();
    untrusted.stop();
}

#[test]
fn shared_nat_can_have_a_larger_quota_without_trusting_it_as_a_proxy() {
    let mut runtime = Runtime::start_configured("nat-limit", "root", &["*"], |text| {
        text.replace(
            "max_connections = 128",
            "max_connections_per_ip = 1\nmax_connections_per_ip_overrides = { \"127.0.0.1\" = 2 }",
        )
        .replace(
            "|END\"",
            "|remote={remote_addr}|client={client_ip}|peer={peer_addr}|END\"",
        )
    });
    let mut first = runtime.connect();
    let mut second = runtime.connect();
    for client in [&mut first, &mut second] {
        client.send("GET / HTTP/1.1\r\nHost: test\r\nX-Forwarded-For: 192.0.2.5\r\n\r\n");
        let response = client.response(false);
        assert_eq!(response.status, 200);
        assert_client_log(&mut runtime, client, &response, "127.0.0.1");
    }
    let mut blocked = runtime.connect();
    assert_eq!(blocked.response(false).status, 503);
    blocked.assert_closed();
    runtime.stop();
}

#[test]
fn proxy_sockets_still_use_the_worker_limit_before_identification() {
    let mut runtime = Runtime::start_configured("proxy-total", "root", &["*"], |text| {
        text.replace(
            "max_connections = 128",
            "max_connections = 2\nmax_connections_per_ip = 1\ntrusted_proxies = [\"127.0.0.1\"]",
        )
    });
    let mut first = runtime.connect();
    let mut second = runtime.connect();
    let mut excess = runtime.connect();
    assert_eq!(excess.response(false).status, 503);
    excess.assert_closed();
    first.send("GET / HTTP/1.1\r\nHost: test\r\nX-Forwarded-For: 192.0.2.1\r\n\r\n");
    second.send("GET / HTTP/1.1\r\nHost: test\r\nX-Forwarded-For: 192.0.2.2\r\n\r\n");
    assert_eq!(first.response(false).status, 200);
    assert_eq!(second.response(false).status, 200);
    runtime.stop();
}

#[test]
fn worker_buffer_budget_is_shared_and_released_by_keep_alive_connections() {
    let mut runtime = Runtime::start_configured("buffer-budget", "root", &["*"], |text| {
        text.replace(
            "max_header_bytes = 16384",
            "max_header_bytes = 65536\nmax_buffer_bytes = 102400",
        )
    });
    let mut first = runtime.connect();
    // Incomplete heads must be retained even when request bodies are streamed.
    let fragment = format!(
        "POST /submit HTTP/1.1\r\nHost: test\r\nX-Pad: {}",
        "x".repeat(57344)
    );
    first.send(&fragment);
    first.assert_no_response_yet();
    let mut second = runtime.connect();
    second.send(&fragment);
    assert_eq!(second.response(false).status, 503);
    second.assert_closed();
    first.send("\r\n\r\n");
    assert_eq!(first.response(false).status, 202);
    let mut third = runtime.connect();
    third.send(&fragment);
    third.send("\r\n\r\n");
    assert_eq!(third.response(false).status, 202);
    first.send("GET /health HTTP/1.1\r\nHost: test\r\n\r\n");
    assert_eq!(first.response(false).status, 200);
    runtime.stop();
}

#[test]
fn plaintext_keep_alive_and_large_upload_make_progress_with_many_parked_connections() {
    let mut runtime = Runtime::start_configured("ready-only", "root", &["*"], |text| {
        text.replace(
            "max_connections = 128",
            "max_connections = 320\nmax_connections_per_ip = 0",
        )
        .replace("max_body_bytes = 65536", "max_body_bytes = 1048576")
    });
    let idle: Vec<_> = (0..256).map(|_| runtime.connect()).collect();
    let mut active = runtime.connect();
    active.send("POST /submit HTTP/1.1\r\nHost: test\r\nContent-Length: 1048576\r\n\r\n");
    active.send(&"x".repeat(1048576));
    assert_eq!(active.response(false).status, 202);
    for _ in 0..8 {
        active.send("GET /health HTTP/1.1\r\nHost: test\r\n\r\n");
        assert_eq!(active.response(false).status, 200);
    }
    // Quiescing must wake more than one batch, even with no peer I/O.
    runtime.stop();
    for mut connection in idle {
        connection.assert_closed();
    }
}
