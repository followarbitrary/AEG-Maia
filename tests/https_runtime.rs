#![cfg(target_os = "linux")]
//! Real TLS + HTTP assembled application; requires openssl, curl, and
//! AEG_MAIA_TLS_TEST_BIN pointing to the binary built from builds/https.toml.
//! Upgrade tests also use AEG_MAIA_TEST_BIN from builds/default.toml.
use std::ffi::OsStr;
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

#[path = "http_runtime/h2_client.rs"]
mod h2_client;
#[path = "https_runtime/inbound_tls.rs"]
mod inbound_tls;
#[path = "common/linux_fds.rs"]
mod linux_fds;
#[path = "https_runtime/multiplexed_proxy.rs"]
mod multiplexed_proxy;
#[path = "https_runtime/performance.rs"]
mod performance;
#[cfg(feature = "quic-client")]
#[path = "https_runtime/quic_workers.rs"]
mod quic_workers;
#[path = "https_runtime/sites.rs"]
mod sites;
#[path = "https_runtime/upgrade.rs"]
mod upgrade;
#[path = "https_runtime/upstream_tls.rs"]
mod upstream_tls;
#[path = "common/websocket.rs"]
mod websocket;
#[path = "https_runtime/websocket_connect.rs"]
mod websocket_connect;

const WAIT: Duration = Duration::from_secs(10);
static SERIAL: AtomicU64 = AtomicU64::new(0);
static SUBREAPER: Once = Once::new();

fn binary() -> PathBuf {
    let path = std::env::var_os("AEG_MAIA_TLS_TEST_BIN")
        .map(PathBuf::from)
        .expect("set AEG_MAIA_TLS_TEST_BIN to the absolute builds/https.toml assembled binary");
    assert!(path.is_absolute(), "AEG_MAIA_TLS_TEST_BIN must be absolute");
    path
}

struct TempDirectory(PathBuf);
impl TempDirectory {
    fn new() -> Self {
        loop {
            let serial = SERIAL.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir()
                .join(format!("aeg-maia-https-{}-{serial}", std::process::id()));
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

// Every application AND external tool has a bounded lifetime, file-backed
// output (no full pipe deadlocks), and its own group for panic-safe cleanup.
struct ManagedChild {
    child: Child,
    group: i32,
    stdout: PathBuf,
    stderr: PathBuf,
}
impl ManagedChild {
    fn spawn(directory: &Path, name: &str, program: impl AsRef<OsStr>, args: &[&str]) -> Self {
        Self::spawn_with_env(directory, name, program, args, &[])
    }

    fn spawn_with_env(
        directory: &Path,
        name: &str,
        program: impl AsRef<OsStr>,
        args: &[&str],
        env: &[(&str, &str)],
    ) -> Self {
        SUBREAPER.call_once(|| {
            // SAFETY: only changes orphan reaping policy for this test process.
            assert_eq!(
                unsafe { libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) },
                0
            );
        });
        let serial = SERIAL.fetch_add(1, Ordering::Relaxed);
        let stdout = directory.join(format!("{name}-{serial}.stdout"));
        let stderr = directory.join(format!("{name}-{serial}.stderr"));
        let open = |path: &Path| {
            OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(path)
                .unwrap()
        };
        let child = Command::new(program.as_ref())
            .envs(env.iter().copied())
            .args(args)
            .current_dir(directory)
            .stdin(Stdio::null())
            .stdout(Stdio::from(open(&stdout)))
            .stderr(Stdio::from(open(&stderr)))
            .process_group(0)
            .spawn()
            .unwrap_or_else(|error| panic!(
                "cannot execute {:?}: {error}; HTTPS runtime tests require openssl, curl, and AEG_MAIA_TLS_TEST_BIN (never silently skipped)",
                program.as_ref()
            ));
        Self {
            group: child.id() as i32,
            child,
            stdout,
            stderr,
        }
    }
    fn stdout(&self) -> String {
        fs::read_to_string(&self.stdout).unwrap_or_default()
    }
    fn logs(&self) -> String {
        format!(
            "{}\n{}",
            self.stdout(),
            fs::read_to_string(&self.stderr).unwrap_or_default()
        )
    }
    fn wait(&mut self) -> ExitStatus {
        let deadline = Instant::now() + WAIT;
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                return status;
            }
            assert!(Instant::now() < deadline, "child timeout: {}", self.logs());
            thread::sleep(Duration::from_millis(20));
        }
    }
    fn signal(&self, signal: i32) {
        // SAFETY: child id belongs to our foreground master.
        assert_eq!(unsafe { libc::kill(self.child.id() as i32, signal) }, 0);
    }
    fn assert_running(&mut self) {
        assert!(
            self.child.try_wait().unwrap().is_none(),
            "master exited: {}",
            self.logs()
        );
    }
}
impl Drop for ManagedChild {
    fn drop(&mut self) {
        // SAFETY: only this child and its descendants occupy this process group.
        unsafe {
            libc::kill(-self.group, libc::SIGKILL);
        }
        let _ = self.child.wait();
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            // SAFETY: null status is permitted; WNOHANG keeps cleanup bounded.
            let result = unsafe { libc::waitpid(-self.group, std::ptr::null_mut(), libc::WNOHANG) };
            if result < 0 || Instant::now() >= deadline {
                break;
            }
            if result == 0 {
                thread::sleep(Duration::from_millis(10));
            }
        }
        if thread::panicking() {
            eprintln!("child output:\n{}", self.logs());
        }
    }
}

fn certificates(directory: &Path) {
    let mut openssl = ManagedChild::spawn(
        directory,
        "certificate",
        "openssl",
        &[
            "req",
            "-x509",
            "-newkey",
            "rsa:2048",
            "-nodes",
            "-sha256",
            "-days",
            "1",
            "-subj",
            "/CN=localhost",
            "-addext",
            "subjectAltName=DNS:localhost",
            "-addext",
            "basicConstraints=critical,CA:FALSE",
            "-keyout",
            "key.pem",
            "-out",
            "cert.pem",
        ],
    );
    assert!(
        openssl.wait().success(),
        "openssl req failed: {}",
        openssl.logs()
    );
    fs::write(directory.join("bad-cert.pem"), "not a PEM certificate\n").unwrap();
}

fn quoted_path(path: &Path) -> String {
    toml::Value::String(path.to_str().unwrap().to_owned()).to_string()
}

fn configuration(directory: &Path, address: SocketAddr, body: &str) -> String {
    let pid = quoted_path(&directory.join("https.pid"));
    let certificate = quoted_path(&directory.join("cert.pem"));
    let key = quoted_path(&directory.join("key.pem"));
    let body = toml::Value::String(body.to_owned());
    format!(
        r#"[process]
workers = 1
pid_file = {pid}
startup_timeout_ms = 3000
drain_timeout_ms = 2000
kill_timeout_ms = 1000
max_draining_generations = 2
[memory]
shared_bytes = 4096
[logging]
directory = "runtime-logs"
format = "LOG|{{generation}}|{{role}}|{{message}}|END|uri={{uri}}|status={{http_status}}|TLS|sni={{tls_server_name}}|alpn={{tls_alpn}}|version={{tls_version}}|cipher={{tls_cipher_suite}}|resumed={{tls_resumed}}|ENDTLS|peer={{peer_addr}}|"
[logging.outputs]
trace = ["null"]
debug = ["null"]
info = ["file:events.log"]
warn = ["file:events.log"]
error = ["file:events.log"]
[modules.http]
version = "v1"
listen = ["{address}"]
idle_timeout_ms = 5000
[modules.http.tls]
certificate = {certificate}
private_key = {key}
handshake_timeout_ms = 500
server_names = ["localhost"]
unknown_sni = "reject"
missing_sni = "reject"
[modules.http.tls.session]
enabled = true
capacity = 256
lifetime_secs = 86400
tls13_tickets = 2
[[modules.http.routes]]
path = "/health"
body = {body}
"#
    )
}

struct Runtime {
    // Field order guarantees all child processes die before temporary files go.
    master: ManagedChild,
    directory: TempDirectory,
    address: SocketAddr,
}
impl Runtime {
    fn start() -> Self {
        Self::start_with_env(&[])
    }

    fn start_with_env(env: &[(&str, &str)]) -> Self {
        let directory = TempDirectory::new();
        certificates(&directory.0);
        let reservation = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = reservation.local_addr().unwrap();
        fs::write(
            directory.0.join("https.toml"),
            configuration(&directory.0, address, "initial\n"),
        )
        .unwrap();
        drop(reservation);
        Self::launch(directory, address, env)
    }

    fn launch(directory: TempDirectory, address: SocketAddr, env: &[(&str, &str)]) -> Self {
        let master = ManagedChild::spawn_with_env(
            &directory.0,
            "master",
            binary(),
            &["run", "-c", "https.toml"],
            env,
        );
        let mut runtime = Self {
            master,
            directory,
            address,
        };
        runtime.wait_log("|master: active generation=1|");
        runtime
    }
    fn events(&self) -> String {
        fs::read_to_string(self.directory.0.join("runtime-logs/events.log")).unwrap_or_default()
    }
    fn wait_log(&mut self, needle: &str) -> String {
        let deadline = Instant::now() + WAIT;
        loop {
            self.master.assert_running();
            let events = self.events();
            if events.contains(needle) {
                return events;
            }
            assert!(
                Instant::now() < deadline,
                "missing {needle}: {events}\n{}",
                self.master.logs()
            );
            thread::sleep(Duration::from_millis(20));
        }
    }
    fn health(&mut self, expected: &str) {
        self.health_with_ca(expected, "cert.pem");
    }
    fn health_with_ca(&mut self, expected: &str, ca: &str) {
        self.master.assert_running();
        // One fresh curl connection. Exclude concurrent probes of other sites
        // and protocols as well as records from earlier requests.
        const ACCESS: &str = "|uri=/health|status=200|TLS|sni=localhost|alpn=http/1.1|";
        let previous = self
            .events()
            .lines()
            .filter(|line| line.contains(ACCESS))
            .count();
        let port = self.address.port();
        let resolve = format!("localhost:{port}:127.0.0.1");
        let url = format!("https://localhost:{port}/health");
        // No -k: both the self-signed CA and SAN hostname MUST validate. Ignore
        // Content-Length to require EOF, not merely a complete body; two seconds
        // is less than HTTP idle_timeout_ms, so Connection: close must work.
        let mut curl = ManagedChild::spawn(
            &self.directory.0,
            "curl",
            "curl",
            &[
                "--disable",
                "--silent",
                "--show-error",
                "--fail",
                "--http1.1",
                "--noproxy",
                "*",
                "--connect-timeout",
                "2",
                "--max-time",
                "2",
                "--cacert",
                ca,
                "--resolve",
                &resolve,
                "--include",
                "--ignore-content-length",
                "--header",
                "Connection: close",
                &url,
            ],
        );
        assert!(
            curl.wait().success(),
            "verified HTTPS request failed: {}\n{}",
            curl.logs(),
            self.events()
        );
        let response = curl.stdout();
        let (headers, body) = response
            .split_once("\r\n\r\n")
            .expect("HTTP response headers");
        assert!(headers.starts_with("HTTP/1.1 200 "), "{response:?}");
        assert!(
            headers
                .lines()
                .any(|line| line.eq_ignore_ascii_case("connection: close")),
            "{headers}"
        );
        assert_eq!(body, expected, "HTTPS response: {response:?}");

        let deadline = Instant::now() + WAIT;
        loop {
            self.master.assert_running();
            let events = self.events();
            if let Some(access) = events
                .lines()
                .filter(|line| line.contains(ACCESS))
                .nth(previous)
            {
                assert!(
                    access.contains("|version=TLSv1.2|") || access.contains("|version=TLSv1.3|"),
                    "missing negotiated TLS version: {access}"
                );
                let cipher = access
                    .split("|cipher=")
                    .nth(1)
                    .unwrap()
                    .split('|')
                    .next()
                    .unwrap();
                assert!(
                    cipher.starts_with("0x")
                        && cipher.len() == 6
                        && cipher[2..].bytes().all(|byte| byte.is_ascii_hexdigit()),
                    "missing negotiated cipher suite: {access}"
                );
                assert!(
                    access.contains("|resumed=false|ENDTLS"),
                    "fresh curl client must not resume a TLS session: {access}"
                );
                break;
            }
            assert!(
                Instant::now() < deadline,
                "missing fresh HTTPS access log: {events}"
            );
            thread::sleep(Duration::from_millis(20));
        }
    }
    fn connect(&self) -> TcpStream {
        Self::connect_to(self.address)
    }
    fn connect_to(address: SocketAddr) -> TcpStream {
        let stream = TcpStream::connect_timeout(&address, Duration::from_secs(1)).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        stream
            .set_write_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        stream
    }
    fn reload(&self, text: &str) {
        fs::write(self.directory.0.join("https.toml"), text).unwrap();
        self.master.signal(libc::SIGHUP);
    }
}
impl Drop for Runtime {
    fn drop(&mut self) {
        if thread::panicking() {
            eprintln!("HTTPS runtime events:\n{}", self.events());
        }
    }
}

fn configured(version: &str, routes: &str, settings: &str) -> Runtime {
    let directory = TempDirectory::new();
    certificates(&directory.0);
    let (address, reservation): (_, std::os::fd::OwnedFd) = if version == "v3" {
        let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        (socket.local_addr().unwrap(), socket.into())
    } else {
        let socket = TcpListener::bind("127.0.0.1:0").unwrap();
        (socket.local_addr().unwrap(), socket.into())
    };
    let body = if version == "v2" { "ok\n" } else { "ok" };
    let config = configuration(&directory.0, address, body)
        .replace("version = \"v1\"", &format!("version = \"{version}\""))
        .replace("handshake_timeout_ms = 500", "handshake_timeout_ms = 5000")
        .replace("[modules.http]", &format!("[modules.http]\n{settings}"))
        + routes;
    fs::write(directory.0.join("https.toml"), config).unwrap();
    drop(reservation);
    Runtime::launch(directory, address, &[])
}

fn stop(server: &mut Runtime) {
    server.master.signal(libc::SIGQUIT);
    assert!(server.master.wait().success());
}

fn assert_closed(stream: &mut TcpStream) {
    let mut byte = [0];
    match stream.read(&mut byte) {
        Ok(0) => {}
        Err(error)
            if matches!(
                error.kind(),
                io::ErrorKind::ConnectionReset | io::ErrorKind::BrokenPipe
            ) => {}
        result => panic!("expected peer closure before read timeout, got {result:?}"),
    }
}

type TlsClient = rustls::StreamOwned<rustls::ClientConnection, TcpStream>;

fn tls_client(runtime: &Runtime) -> TlsClient {
    tls_client_with_alpn(runtime, &[b"http/1.1"])
}

fn tls_client_with_alpn(runtime: &Runtime, alpn: &[&[u8]]) -> TlsClient {
    tls_client_for(runtime, "localhost", "cert.pem", alpn)
}

fn tls_client_for(runtime: &Runtime, host: &'static str, ca: &str, alpn: &[&[u8]]) -> TlsClient {
    let certs = fs::read(runtime.directory.0.join(ca)).unwrap();
    let mut roots = rustls::RootCertStore::empty();
    for cert in aeg_maia::net::tls::parse_certificates(&certs).unwrap() {
        roots.add(cert).unwrap();
    }
    #[allow(deprecated)]
    let provider = rustls::crypto::ring::default_provider();
    let mut config = rustls::ClientConfig::builder_with_provider(provider.into())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.alpn_protocols = alpn.iter().map(|protocol| protocol.to_vec()).collect();
    let client = rustls::ClientConnection::new(config.into(), host.try_into().unwrap()).unwrap();
    rustls::StreamOwned::new(client, runtime.connect())
}

#[test]
fn websocket_echo_over_verified_tls() {
    let mut runtime = Runtime::start();
    runtime.reload(&websocket::configure(configuration(
        &runtime.directory.0,
        runtime.address,
        "ok",
    )));
    runtime.wait_log("|master: active generation=2|");
    runtime.wait_log("master: reaped generation=1 ");
    websocket::exercise_echo(BufReader::new(tls_client(&runtime)));
    runtime.wait_log("|uri=/ws|status=101|TLS|sni=localhost|alpn=http/1.1|");
    runtime.master.signal(libc::SIGQUIT);
    assert!(runtime.master.wait().success());
}

#[test]
fn http2_reload_requires_h2_alpn_before_serving_tls_requests() {
    let mut runtime = Runtime::start();
    runtime.health("initial\n");
    runtime.reload(
        &configuration(&runtime.directory.0, runtime.address, "h2-health\n")
            .replace("version = \"v1\"", "version = \"v2\""),
    );
    runtime.wait_log("|master: active generation=2|");
    runtime.wait_log("master: reaped generation=1 ");

    assert_h2_alpn_required(&runtime);
    check_h2_tls_health(&runtime, "h2-health\n");
    runtime.wait_log("|uri=/health|status=200|TLS|sni=localhost|alpn=h2|");
    stop(&mut runtime);
}

fn assert_h2_alpn_required(runtime: &Runtime) {
    // An HTTP/1-only offer should fail negotiation. A missing offer can
    // complete TLS but must be rejected before any application data is sent.
    for alpn in [&[b"http/1.1".as_slice()][..], &[]] {
        let mut tls = tls_client_with_alpn(runtime, alpn);
        let result = tls
            .write_all(h2_client::PREFACE)
            .and_then(|()| tls.flush())
            .and_then(|()| tls.read(&mut [0]));
        match result {
            Ok(0) => {}
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::InvalidData
                        | io::ErrorKind::UnexpectedEof
                        | io::ErrorKind::ConnectionReset
                        | io::ErrorKind::BrokenPipe
                ) => {}
            result => panic!("expected rejection for ALPN {alpn:?}, got {result:?}"),
        }
    }
}

fn check_h2_tls_health(runtime: &Runtime, expected: &str) {
    let mut tls = tls_client_with_alpn(runtime, &[b"http/1.1", b"h2"]);
    {
        let mut client = h2_client::H2Client::new(&mut tls, true);
        client.request(1, "GET", "localhost", "/health");
        assert_eq!(client.body(1), expected.as_bytes());
    }
    assert_eq!(tls.conn.alpn_protocol(), Some(b"h2".as_slice()));
}

fn read_head(reader: &mut impl BufRead) -> String {
    let mut head = String::new();
    while !head.ends_with("\r\n\r\n") {
        assert!(reader.read_line(&mut head).unwrap() > 0, "EOF in head");
        assert!(head.len() <= 16384);
    }
    head
}

// H3 uploads stream to HTTP/1.1 in chunks to preserve possible trailers.
fn read_chunked_upload_head(reader: &mut impl BufRead) {
    let head = read_head(reader).to_ascii_lowercase();
    assert!(head.starts_with("put /upload http/1.1\r\n"), "{head}");
    assert!(
        head.contains("\r\ntransfer-encoding: chunked\r\n"),
        "{head}"
    );
    assert!(!head.contains("\r\ncontent-length:"), "{head}");
}

fn read_data_chunk_size(reader: &mut impl BufRead, remaining: usize) -> usize {
    let mut line = String::new();
    reader.read_line(&mut line).unwrap();
    let size = usize::from_str_radix(line.strip_suffix("\r\n").unwrap(), 16).unwrap();
    assert!((1..=remaining).contains(&size), "chunk size {size}");
    size
}

// Allow the proxy to split an origin chunk at any byte boundary.
fn read_chunks(reader: &mut impl BufRead, mut remaining: &mut [u8]) {
    while !remaining.is_empty() {
        let size = read_data_chunk_size(reader, remaining.len());
        let (chunk, rest) = remaining.split_at_mut(size);
        reader.read_exact(chunk).unwrap();
        let mut crlf = [0; 2];
        reader.read_exact(&mut crlf).unwrap();
        assert_eq!(&crlf, b"\r\n");
        remaining = rest;
    }
}

fn proxied_tls_pipeline(
    idle_ms: u64,
    successor: &str,
    padding: usize,
) -> (Runtime, TlsClient, TcpStream) {
    let origin = TcpListener::bind("127.0.0.1:0").unwrap();
    origin.set_nonblocking(true).unwrap();
    let mut runtime = Runtime::start();
    let mut config = configuration(&runtime.directory.0, runtime.address, "ok").replace(
        "idle_timeout_ms = 5000",
        &format!("idle_timeout_ms = {idle_ms}"),
    );
    config.push_str(&format!(
        "\n[[modules.http.routes]]\npath = \"/data\"\nproxy_pass = \"{}\"\n",
        origin.local_addr().unwrap()
    ));
    runtime.reload(&config);
    runtime.wait_log("|master: active generation=2|");
    runtime.wait_log("master: reaped generation=1 ");

    let mut tls = tls_client(&runtime);
    let pipeline = format!(
        "GET /data HTTP/1.1\r\nHost: localhost\r\nX-Forwarded-Proto: http\r\n\r\n\
         GET {successor} HTTP/1.1\r\nHost: localhost\r\nX-Pad: {}\r\nConnection: close\r\n\r\n",
        "a".repeat(padding)
    );
    tls.write_all(pipeline.as_bytes()).unwrap();
    tls.flush().unwrap();
    let upstream = accept_origin(&origin);
    let request = read_head(&mut BufReader::new(&upstream)).to_ascii_lowercase();
    assert!(request.starts_with("get /data http/1.1\r\n"));
    assert!(request.contains(&format!("\r\nhost: {}\r\n", origin.local_addr().unwrap())));
    assert!(
        request.contains("\r\nconnection: keep-alive\r\n"),
        "{request}"
    );
    assert_eq!(request.matches("x-forwarded-proto:").count(), 1);
    assert!(request.contains("\r\nx-forwarded-proto: https\r\n"));
    (runtime, tls, upstream)
}

fn accept_origin(origin: &TcpListener) -> TcpStream {
    let deadline = Instant::now() + WAIT;
    let upstream = loop {
        match origin.accept() {
            Ok((stream, _)) => break stream,
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                assert!(
                    Instant::now() < deadline,
                    "timeout accepting origin request"
                );
                thread::sleep(Duration::from_millis(10));
            }
            Err(error) => panic!("accept: {error}"),
        }
    };
    upstream
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    upstream
        .set_write_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    upstream
}

#[test]
fn reverse_proxy_streams_http_origin_to_a_persistent_https_client() {
    let (mut runtime, tls, mut upstream) = proxied_tls_pipeline(5000, "/data?again", 0);
    upstream
        .write_all(b"HTTP/1.1 201 Created\r\nContent-Length: 6\r\n\r\nori")
        .unwrap();
    // Withhold the suffix until the first bytes have crossed the TLS boundary.
    let mut client = BufReader::new(tls);
    assert!(read_head(&mut client).starts_with("HTTP/1.1 201 "));
    let mut prefix = [0; 3];
    client.read_exact(&mut prefix).unwrap();
    assert_eq!(&prefix, b"ori");
    upstream.write_all(b"gin").unwrap();
    // The pipelined HTTPS request closes the client side only. The origin
    // must receive it on this same connection, after the first response.
    let next = read_head(&mut BufReader::new(&upstream)).to_ascii_lowercase();
    assert!(next.starts_with("get /data?again http/1.1\r\n"), "{next}");
    assert!(next.contains("\r\nconnection: keep-alive\r\n"), "{next}");
    upstream
        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
        .unwrap();
    drop(upstream);
    let mut rest = String::new();
    client.read_to_string(&mut rest).unwrap();
    assert!(rest.starts_with("ginHTTP/1.1 200 "), "{rest}");
    assert!(rest.ends_with("\r\n\r\nok"), "{rest}");
    runtime.master.signal(libc::SIGQUIT);
    assert!(runtime.master.wait().success());
}

#[test]
fn reverse_proxy_idle_timeout_is_not_extended_by_unread_tls_pipeline_bytes() {
    // Both requests fit in one TLS record, but the second exceeds the HTTP
    // read buffer. Pending plaintext must not count as new origin activity.
    let (mut runtime, mut tls, mut upstream) = proxied_tls_pipeline(250, "/health", 10 * 1024);
    let mut wire = String::new();
    tls.read_to_string(&mut wire).unwrap();
    assert!(wire.starts_with("HTTP/1.1 504 "), "{wire}");
    assert!(wire.contains("\r\nConnection: close\r\n"), "{wire}");
    assert_eq!(wire.matches("HTTP/1.1 ").count(), 1, "{wire}");
    assert_closed(&mut upstream);
    runtime.master.signal(libc::SIGQUIT);
    assert!(runtime.master.wait().success());
}

#[test]
fn established_tls_incomplete_request_times_out_and_logs_the_transport_peer() {
    let mut runtime = Runtime::start();
    let config = configuration(&runtime.directory.0, runtime.address, "ok")
        .replace(
            "idle_timeout_ms = 5000",
            "idle_timeout_ms = 5000\nheader_timeout_ms = 250\ntrusted_proxies = [\"127.0.0.1\"]",
        )
        .replace(
            "|peer={peer_addr}|",
            "|peer={peer_addr}|client={client_ip}|",
        );
    runtime.reload(&config);
    runtime.wait_log("|master: active generation=2|");
    runtime.wait_log("master: reaped generation=1 ");

    let mut tls = tls_client(&runtime);
    let local = tls.get_ref().local_addr().unwrap();
    tls.write_all(
        b"GET /health HTTP/1.1\r\nHost: localhost\r\nX-Forwarded-For: 192.0.2.7\r\n\r\n\
          HEAD / HTTP/1.1\r\nHost:",
    )
    .unwrap();
    tls.flush().unwrap();
    let mut wire = String::new();
    tls.read_to_string(&mut wire).unwrap();
    assert!(wire.starts_with("HTTP/1.1 200 "), "{wire}");
    let (_, timeout) = wire
        .split_once("\r\n\r\nokHTTP/1.1 408 Request Timeout\r\n")
        .unwrap();
    assert!(timeout.contains("Connection: close\r\n"), "{timeout}");
    assert!(timeout.ends_with("\r\n\r\n"), "HEAD must not send a body");
    let logs = runtime.wait_log("|status=408|");
    let peer = format!("|peer={local}|");
    let records: Vec<_> = logs.lines().filter(|line| line.contains(&peer)).collect();
    assert_eq!(records.len(), 2, "{logs}");
    assert!(records[0].contains("|client=192.0.2.7|"));
    assert!(records[1].contains("|client=127.0.0.1|"));
    assert!(records[1].contains("|status=408|TLS|sni=localhost|alpn=http/1.1|"));
    runtime.master.signal(libc::SIGQUIT);
    assert!(runtime.master.wait().success());
}

#[test]
fn same_generation_respawn_uses_the_original_tls_context_without_pem_files() {
    let mut runtime = Runtime::start();
    runtime.health("initial\n");
    let dir = &runtime.directory.0;
    fs::rename(dir.join("cert.pem"), dir.join("client-ca.pem")).unwrap();
    fs::rename(dir.join("key.pem"), dir.join("key.offline")).unwrap();

    let worker: i32 = runtime
        .events()
        .lines()
        .find(|line| line.contains("master: spawned generation=1 slot=0 "))
        .and_then(|line| line.split_whitespace().find_map(|s| s.strip_prefix("pid=")))
        .expect("initial worker PID")
        .parse()
        .unwrap();
    assert!(worker > 1 && worker != runtime.master.group);
    // SAFETY: target only the one child of our isolated test master.
    unsafe {
        assert_eq!(libc::getpgid(worker), runtime.master.group);
        assert_eq!(libc::kill(worker, libc::SIGKILL), 0);
    }
    runtime.wait_log(&format!(" pid={worker} status={}|", libc::SIGKILL));
    let events = runtime.wait_log(" incarnation=2|");
    assert_eq!(events.matches("master: spawned generation=1 ").count(), 2);
    // A fresh client must verify the original certificate after replacement.
    runtime.health_with_ca("initial\n", "client-ca.pem");
    runtime.master.signal(libc::SIGQUIT);
    assert!(runtime.master.wait().success());
}

#[test]
fn reload_if_changed_leaves_external_tls_files_to_forced_reload() {
    let mut runtime = Runtime::start();
    // A missing key would fail TLS preflight. The live worker still has
    // its original credentials and unchanged TOML must skip that validation.
    fs::remove_file(runtime.directory.0.join("key.pem")).unwrap();
    runtime.master.signal(libc::SIGUSR1);
    runtime.wait_log("master: reload skipped: configuration unchanged");
    runtime.health("initial\n");
    runtime.master.signal(libc::SIGHUP);
    let events = runtime.wait_log("master: reload rejected:");
    assert!(
        events
            .lines()
            .any(|line| line.contains("master: reload rejected:") && line.contains("key.pem")),
        "{events}"
    );
    assert!(!events.contains("master: spawned generation=2"), "{events}");

    // Replace both credentials at the same paths. A fresh verified client
    // trusts the new certificate only after the forced reload succeeds.
    certificates(&runtime.directory.0);
    runtime.master.signal(libc::SIGHUP);
    runtime.wait_log("|master: active generation=2|");
    // The old worker may still accept TCP until it processes Quit.
    runtime.wait_log("master: reaped generation=1 ");
    runtime.health("initial\n");
    runtime.master.signal(libc::SIGQUIT);
    assert!(runtime.master.wait().success());
}

#[test]
fn binary_upgrade_finishes_an_inflight_https_request_on_the_original_binary() {
    let mut runtime = Runtime::start();
    let mut old = tls_client(&runtime);
    old.write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n")
        .unwrap();
    old.flush().unwrap();

    // Only the default binary has the Echo module in its registry.
    let config = configuration(&runtime.directory.0, runtime.address, "upgraded\n")
        + "\n[modules.echo]\nlisten = []\n";
    let next = upgrade_https(&runtime, &config);
    let mut previous = std::mem::replace(&mut runtime.master, next);
    runtime.wait_log("master: quiesced generation=1 slot=0");
    runtime.health("upgraded\n");

    old.write_all(b"\r\n").unwrap();
    old.flush().unwrap();
    let mut response = String::new();
    old.read_to_string(&mut response).unwrap();
    assert!(response.starts_with("HTTP/1.1 200 "), "{response}");
    assert!(response.ends_with("\r\n\r\ninitial\n"), "{response}");
    assert!(previous.wait().success(), "{}", previous.logs());
    stop(&mut runtime);
}

fn upgrade_https(runtime: &Runtime, config: &str) -> ManagedChild {
    let default = std::env::var_os("AEG_MAIA_TEST_BIN")
        .expect("set AEG_MAIA_TEST_BIN to the absolute builds/default.toml assembled binary");
    fs::write(runtime.directory.0.join("next.toml"), config).unwrap();
    ManagedChild::spawn(
        &runtime.directory.0,
        "upgrade",
        default,
        &["-s", "upgrade", "-p", "https.pid", "-c", "next.toml"],
    )
}

#[test]
fn verified_https_close_handshake_timeout_reload_and_graceful_quit() {
    let mut runtime = Runtime::start();
    runtime.health("initial\n");

    let port = runtime.address.port();
    let resolve = format!("unknown.test:{port}:127.0.0.1");
    let unknown_url = format!("https://unknown.test:{port}/health");
    // Only this negative probe skips certificate verification: otherwise the
    // localhost certificate's hostname mismatch could hide a fallback bug.
    // With fallback enabled this request would get a successful HTTP response.
    let mut unknown_sni = ManagedChild::spawn(
        &runtime.directory.0,
        "unknown-sni",
        "curl",
        &[
            "--disable",
            "--silent",
            "--show-error",
            "--fail",
            "--http1.1",
            "--noproxy",
            "*",
            "--connect-timeout",
            "2",
            "--max-time",
            "2",
            "--insecure",
            "--resolve",
            &resolve,
            &unknown_url,
        ],
    );
    assert_eq!(
        unknown_sni.wait().code(),
        Some(35),
        "unknown SNI must fail the TLS handshake, not certificate verification or HTTP: {}",
        unknown_sni.logs()
    );
    assert!(unknown_sni.stdout().is_empty(), "{}", unknown_sni.logs());
    runtime.health("initial\n");

    let connect = format!("localhost:{port}");
    let mut missing_sni = ManagedChild::spawn(
        &runtime.directory.0,
        "missing-sni",
        "openssl",
        &["s_client", "-noservername", "-connect", &connect, "-brief"],
    );
    assert!(
        !missing_sni.wait().success(),
        "missing SNI must fail the TLS handshake: {}",
        missing_sni.logs()
    );
    let missing_logs = missing_sni.logs();
    assert!(
        !missing_logs.contains("CONNECTION ESTABLISHED")
            && !missing_logs.contains("Protocol version:"),
        "missing SNI unexpectedly completed a TLS handshake: {missing_logs}"
    );
    runtime.health("initial\n");

    // Plain HTTP must never be dispatched as a successful HTTP request on TLS.
    let mut plaintext = runtime.connect();
    plaintext
        .write_all(b"GET /health HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        .unwrap();
    let mut received = Vec::new();
    loop {
        let mut buffer = [0; 1024];
        match plaintext.read(&mut buffer) {
            Ok(0) => break,
            Ok(count) => {
                received.extend_from_slice(&buffer[..count]);
                assert!(received.len() < 8192, "unbounded plaintext response");
            }
            Err(error)
                if matches!(
                    error.kind(),
                    io::ErrorKind::ConnectionReset | io::ErrorKind::BrokenPipe
                ) =>
            {
                break;
            }
            Err(error) => panic!("TLS port did not reject plaintext promptly: {error}"),
        }
    }
    assert!(
        !received.windows(9).any(|bytes| bytes == b"HTTP/1.1 "),
        "plaintext HTTP response: {received:?}"
    );
    assert!(
        !received.windows(9).any(|bytes| bytes == b"HTTP/1.0 "),
        "plaintext HTTP response: {received:?}"
    );
    drop(plaintext);

    // A blocking, serial handshake loop would spend at least 8 * 500ms here
    // before accepting curl, exceeding its 2s limit. The async path must serve
    // a verified request while stalled peers independently reach their timeout.
    let mut stalled: Vec<_> = (0..8).map(|_| runtime.connect()).collect();
    runtime.health("initial\n");
    for stream in &mut stalled {
        assert_closed(stream);
    }
    drop(stalled);
    runtime.health("initial\n");

    let updated = configuration(&runtime.directory.0, runtime.address, "reloaded\n");
    runtime.reload(&updated);
    runtime.wait_log("|master: active generation=2|");
    runtime.health("reloaded\n");

    let invalid = configuration(
        &runtime.directory.0,
        runtime.address,
        "must-not-be-promoted\n",
    )
    .replace(
        &quoted_path(&runtime.directory.0.join("cert.pem")),
        &quoted_path(&runtime.directory.0.join("bad-cert.pem")),
    );
    runtime.reload(&invalid);
    let events = runtime.wait_log("master: reload rejected:");
    assert!(!events.contains("master: active generation=3"), "{events}");
    assert!(!events.contains("master: spawned generation=3"), "{events}");
    runtime.health("reloaded\n");

    runtime.master.signal(libc::SIGQUIT);
    assert!(
        runtime.master.wait().success(),
        "{}\n{}",
        runtime.master.logs(),
        runtime.events()
    );
    assert!(
        runtime.directory.0.join("https.pid").exists(),
        "graceful quit must preserve the stable PID lock file"
    );
}

fn http3_client(runtime: &Runtime, path: &str, options: &[&str]) -> ManagedChild {
    http3_client_for(runtime, "localhost", "cert.pem", path, options)
}

fn http3_client_for(
    runtime: &Runtime,
    host: &str,
    ca: &str,
    path: &str,
    options: &[&str],
) -> ManagedChild {
    let port = runtime.address.port();
    let resolve = format!("{host}:{port}:127.0.0.1");
    let url = format!("https://{host}:{port}{path}");
    let mut args = vec![
        "--disable",
        "--silent",
        "--show-error",
        "--http3-only",
        "--noproxy",
        "*",
        "--max-time",
        "6",
        "--cacert",
        ca,
        "--resolve",
        &resolve,
        "--write-out",
        "%{http_version} %{response_code}",
    ];
    args.extend_from_slice(options);
    args.push(&url);
    ManagedChild::spawn(&runtime.directory.0, "http3", "curl", &args)
}

fn reserve_tcp_udp() -> (TcpListener, std::net::UdpSocket) {
    loop {
        let tcp = TcpListener::bind("127.0.0.1:0").unwrap();
        match std::net::UdpSocket::bind(tcp.local_addr().unwrap()) {
            Ok(udp) => break (tcp, udp),
            Err(error) if error.kind() == io::ErrorKind::AddrInUse => continue,
            Err(error) => panic!("{error}"),
        }
    }
}

// The normal HTTPS suite also runs on systems whose curl only supports TCP.
// Exercise a separate client implementation with no HTTP/1 fallback.
#[test]
#[ignore = "requires curl built with HTTP/3"]
fn http3_verified_reload_and_udp_only_listener() {
    let directory = TempDirectory::new();
    certificates(&directory.0);
    let (tcp, reservation) = reserve_tcp_udp();
    // Retain the TCP listener on the same address throughout both generations.
    let address = tcp.local_addr().unwrap();
    // Cross several congestion and stream windows, including a short last batch.
    let file: Vec<u8> = (0..1_048_589).map(|i| (i % 251) as u8).collect();
    fs::create_dir(directory.0.join("public")).unwrap();
    fs::write(directory.0.join("public/file.bin"), &file).unwrap();
    let origin = TcpListener::bind("127.0.0.1:0").unwrap();
    origin.set_nonblocking(true).unwrap();
    let upload_route = format!(
        "\n[[modules.http.routes]]\npath = \"/upload\"\nmethod = \"PUT\"\nproxy_pass = \"{}\"\n",
        origin.local_addr().unwrap()
    );
    let config = |dir: &Path, body| {
        configuration(dir, address, body)
            .replace("version = \"v1\"", "version = \"v3\"")
            .replace("workers = 1", "workers = 2")
            .replace("handshake_timeout_ms = 500", "handshake_timeout_ms = 5000")
            + "\n[[modules.http.routes]]\npath = \"/file.bin\"\nstatic_root = \"public\"\n"
            + &upload_route
    };
    fs::write(
        directory.0.join("https.toml"),
        config(&directory.0, "initial\n"),
    )
    .unwrap();
    drop(reservation);
    let mut runtime = Runtime::launch(directory, address, &[]);
    for (generation, expected) in [(1, "initial"), (2, "reloaded")] {
        if generation == 2 {
            runtime.reload(&config(&runtime.directory.0, "reloaded\n"));
        }
        runtime.wait_log(&format!("|master: active generation={generation}|"));
        let mut curl = http3_client(&runtime, "/health?secret=private", &["--fail"]);
        assert!(curl.wait().success(), "{}", curl.logs());
        assert_eq!(curl.stdout(), format!("{expected}\n3 200"));
        let mut download = http3_client(
            &runtime,
            "/file.bin",
            &["--fail", "--output", "received.bin"],
        );
        assert!(download.wait().success(), "{}", download.logs());
        let received = fs::read(runtime.directory.0.join("received.bin")).unwrap();
        assert_eq!(received.len(), file.len());
        assert!(received == file, "HTTP/3 download changed in transit");
        fs::remove_file(runtime.directory.0.join("received.bin")).unwrap();
    }
    // At 1 KiB/s the upload cannot finish before curl's 6 s deadline.
    // The origin replies after the first byte, while the client has more to send.
    const UPLOAD_SIZE: usize = 32 * 1024;
    fs::write(runtime.directory.0.join("upload.bin"), [9; UPLOAD_SIZE]).unwrap();
    let mut upload = http3_client(
        &runtime,
        "/upload",
        &[
            "--limit-rate",
            "1024",
            "-H",
            "Expect:",
            "--upload-file",
            "upload.bin",
        ],
    );
    let mut upstream = accept_origin(&origin);
    let mut reader = BufReader::new(&upstream);
    read_chunked_upload_head(&mut reader);
    read_data_chunk_size(&mut reader, UPLOAD_SIZE);
    let mut byte = [0];
    reader.read_exact(&mut byte).unwrap();
    assert_eq!(byte, [9]);
    upstream.write_all(b"HTTP/1.1 413 Content Too Large\r\nContent-Length: 5\r\nConnection: close\r\n\r\nearly").unwrap();
    assert!(upload.wait().success(), "{}", upload.logs());
    assert_eq!(upload.stdout(), "early3 413");

    // Reuse the same address and the master's admission region when switching
    // between UDP and TCP, also changing the number of workers in both directions.
    drop(tcp);
    runtime.reload(
        &configuration(&runtime.directory.0, address, "over-tcp\n")
            .replace("version = \"v1\"", "version = \"v2\""),
    );
    runtime.wait_log("|master: active generation=3|");
    {
        let mut tls = tls_client_with_alpn(&runtime, &[b"h2"]);
        let mut client = h2_client::H2Client::new(&mut tls, true);
        client.request(1, "GET", "localhost", "/health");
        assert_eq!(client.body(1), b"over-tcp\n");
        assert_eq!(tls.conn.alpn_protocol(), Some(b"h2".as_slice()));
    }
    runtime.wait_log("|uri=/health|status=200|TLS|sni=localhost|alpn=h2|");
    runtime.reload(&config(&runtime.directory.0, "back-to-udp\n"));
    runtime.wait_log("|master: active generation=4|");
    let mut curl = http3_client(&runtime, "/health?secret=private", &["--fail"]);
    assert!(curl.wait().success(), "{}", curl.logs());
    assert_eq!(curl.stdout(), "back-to-udp\n3 200");

    // Keep UDP live while enabling both TCP protocols on the same port.
    runtime.reload(&sites::mixed_config(&runtime.directory.0, address));
    runtime.wait_log("|master: active generation=5|");
    runtime.health("main");
    sites::check_http2(&mut runtime, "api");
    let mut curl = http3_client_for(&runtime, "api.test", "api.pem", "/health", &["--fail"]);
    assert!(curl.wait().success(), "{}", curl.logs());
    assert_eq!(curl.stdout(), "api3 200");
    runtime.wait_log("|status=200|TLS|sni=api.test|alpn=h3|version=TLSv1.3|");

    // curl sends the URL's SNI with the overridden HTTP/3 :authority.
    // This stream cannot switch from the API certificate to the main site.
    let mut cross_site = http3_client_for(
        &runtime,
        "api.test",
        "api.pem",
        "/health",
        &["--header", "Host: localhost"],
    );
    assert!(cross_site.wait().success(), "{}", cross_site.logs());
    assert_eq!(cross_site.stdout(), "3 421");
    runtime.wait_log("|status=421|TLS|sni=api.test|alpn=h3|");

    runtime.master.signal(libc::SIGQUIT);
    assert!(runtime.master.wait().success());
    let events = runtime.events();
    let records: Vec<_> = events
        .lines()
        .filter(|line| line.contains("|uri=/health|status=200|") && line.contains("|alpn=h3|"))
        .collect();
    assert_eq!(records.len(), 4, "{events}");
    for record in records {
        let host = if record.contains("LOG|5|") {
            "api.test"
        } else {
            "localhost"
        };
        assert!(
            record.contains(&format!("|sni={host}|alpn=h3|version=TLSv1.3|")),
            "{record}"
        );
        assert!(!record.contains("private"));
    }
}

#[test]
fn check_rejects_legacy_tls_configuration_and_invalid_inline_tls() {
    let directory = TempDirectory::new();
    certificates(&directory.0);
    // A valid check must not bind, log, or create its PID file.
    let reservation = TcpListener::bind("127.0.0.1:0").unwrap();
    let valid = configuration(&directory.0, reservation.local_addr().unwrap(), "check\n");
    let certificate = quoted_path(&directory.0.join("cert.pem"));
    let key = quoted_path(&directory.0.join("key.pem"));
    for (name, text, success) in [
        ("valid", valid.clone(), true),
        (
            "legacy-tls-profile",
            valid.replace("[modules.http]", "[modules.http]\ntls_profile = \"local\""),
            false,
        ),
        (
            "legacy-tls-module",
            format!(
                "{valid}\n[modules.tls]\n[modules.tls.profiles.local]\ncertificate = {certificate}\nprivate_key = {key}\nhandshake_timeout_ms = 500\n"
            ),
            false,
        ),
        (
            "missing-certificate-field",
            valid.replace(&format!("certificate = {certificate}\n"), ""),
            false,
        ),
        (
            "missing-key-field",
            valid.replace(&format!("private_key = {key}\n"), ""),
            false,
        ),
        (
            "unknown-inline-tls-field",
            valid.replace(
                "[modules.http.tls]",
                "[modules.http.tls]\nunknown_field = true",
            ),
            false,
        ),
        (
            "missing-certificate",
            valid.replace(&certificate, &quoted_path(&directory.0.join("missing.pem"))),
            false,
        ),
        (
            "invalid-certificate",
            valid.replace(
                &certificate,
                &quoted_path(&directory.0.join("bad-cert.pem")),
            ),
            false,
        ),
        (
            "missing-key",
            valid.replace(&key, &quoted_path(&directory.0.join("missing-key.pem"))),
            false,
        ),
        (
            "unknown-sni-policy",
            valid.replace("unknown_sni = \"reject\"", "unknown_sni = \"ignore\""),
            false,
        ),
        (
            "unknown-missing-sni-policy",
            valid.replace("missing_sni = \"reject\"", "missing_sni = \"ignore\""),
            false,
        ),
        (
            "invalid-dns-name",
            valid.replace(
                "server_names = [\"localhost\"]",
                "server_names = [\"bad_name.test\"]",
            ),
            false,
        ),
        (
            "wildcard-dns-name",
            valid.replace(
                "server_names = [\"localhost\"]",
                "server_names = [\"*.test\"]",
            ),
            false,
        ),
        (
            "ip-instead-of-dns-name",
            valid.replace(
                "server_names = [\"localhost\"]",
                "server_names = [\"127.0.0.1\"]",
            ),
            false,
        ),
        (
            "duplicate-dns-name",
            valid.replace(
                "server_names = [\"localhost\"]",
                "server_names = [\"localhost\", \"LOCALHOST\"]",
            ),
            false,
        ),
        (
            "conflicting-sni-dns-name",
            format!(
                "{valid}\n[[modules.http.tls.sni]]\nserver_names = [\"LOCALHOST\"]\ncertificate = {certificate}\nprivate_key = {key}\n"
            ),
            false,
        ),
        (
            "zero-session-capacity",
            valid.replace("capacity = 256", "capacity = 0"),
            false,
        ),
        (
            "excessive-session-capacity",
            valid.replace("capacity = 256", "capacity = 65537"),
            false,
        ),
        (
            "zero-session-lifetime",
            valid.replace("lifetime_secs = 86400", "lifetime_secs = 0"),
            false,
        ),
        (
            "excessive-session-lifetime",
            valid.replace("lifetime_secs = 86400", "lifetime_secs = 604801"),
            false,
        ),
        (
            "negative-session-tickets",
            valid.replace("tls13_tickets = 2", "tls13_tickets = -1"),
            false,
        ),
        (
            "excessive-session-tickets",
            valid.replace("tls13_tickets = 2", "tls13_tickets = 9"),
            false,
        ),
        (
            "missing-extra-sni-certificate",
            format!(
                "{valid}\n[[modules.http.tls.sni]]\nserver_names = [\"extra.test\"]\ncertificate = {}\nprivate_key = {key}\n",
                quoted_path(&directory.0.join("missing-sni-cert.pem")),
            ),
            false,
        ),
    ] {
        fs::write(directory.0.join("https.toml"), text).unwrap();
        let mut check =
            ManagedChild::spawn(&directory.0, name, binary(), &["check", "-c", "https.toml"]);
        assert_eq!(check.wait().success(), success, "{name}: {}", check.logs());
        if success {
            assert_eq!(check.stdout(), "ok\n");
        }
        assert!(
            !directory.0.join("runtime-logs").exists(),
            "{name} created logs"
        );
        assert!(
            !directory.0.join("https.pid").exists(),
            "{name} created PID file"
        );
    }
}
