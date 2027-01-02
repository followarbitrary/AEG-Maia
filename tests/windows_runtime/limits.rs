//! Real HTTP workers, including overlap during reload and a same-slot restart.
use super::{Runtime, address, connect, read_head, windows};
use aeg_maia::process::Control;
use std::{
    io::{BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpStream},
};

type Client = BufReader<TcpStream>;

fn config(addr: SocketAddr, route: &str, limits: &str) -> String {
    format!(
        r#"
[process]
workers = 1
startup_timeout_ms = 10000
[modules.http]
listen = ["{addr}"]
max_connections_per_ip = 1
min_read_bytes_per_sec = 0
idle_timeout_ms = 60000
body_timeout_ms = 60000
{limits}
[[modules.http.routes]]
method = "POST"
path = "/"
body = "{route}"
[[modules.http.routes]]
path = "/"
body = "{route}"
"#
    )
}

fn upload(addr: SocketAddr, fields: &str) -> Client {
    let mut client = Client::new(connect(addr));
    write!(
        client.get_mut(),
        "POST / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\
         {fields}Expect: 100-continue\r\nContent-Length: 1\r\n\r\n"
    )
    .unwrap();
    response(&mut client, 100, "");
    client
}

fn request(addr: SocketAddr, ip: &str) -> Client {
    let mut client = Client::new(connect(addr));
    write!(
        client.get_mut(),
        "GET / HTTP/1.1\r\nHost: localhost\r\nX-Forwarded-For: {ip}\r\nConnection: close\r\n\r\n"
    )
    .unwrap();
    client
}

fn get(addr: SocketAddr, ip: &str, status: u16) {
    response(
        &mut request(addr, ip),
        status,
        if status == 200 { "new" } else { "" },
    );
}

fn response(client: &mut Client, status: u16, body: &str) {
    let mut line = String::new();
    client.read_line(&mut line).unwrap();
    assert!(
        line.starts_with(&format!("HTTP/1.1 {status} ")),
        "unexpected status {line:?}"
    );
    loop {
        line.clear();
        assert_ne!(
            client.read_line(&mut line).unwrap(),
            0,
            "truncated HTTP headers"
        );
        if line == "\r\n" {
            break;
        }
    }
    if !body.is_empty() {
        let mut data = vec![0; body.len()];
        client.read_exact(&mut data).unwrap();
        assert_eq!(data, body.as_bytes());
    }
}

#[test]
fn overload_returns_503_even_when_the_first_write_lags_accept() {
    let mut runtime = Runtime::new();
    let addr = address();
    runtime.start(&config(addr, "new", "max_connections = 1"));
    let mut held = upload(addr, "");
    let mut delayed = Client::new(connect(addr));
    std::thread::sleep(std::time::Duration::from_millis(3));
    delayed
        .get_mut()
        .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .unwrap();
    response(&mut delayed, 503, "");
    // The bounded grace must also expire if the client never writes.
    let mut silent = Client::new(connect(addr));
    response(&mut silent, 503, "");
    held.get_mut().write_all(b"x").unwrap();
    response(&mut held, 200, "new");
    runtime.stop();
}

#[test]
fn new_generation_respects_a_forwarded_ip_held_by_the_draining_worker() {
    let limits = "max_connections = 4\ntrusted_proxies = ['127.0.0.1']";
    let mut runtime = Runtime::new();
    let addr = address();
    runtime.start(&config(addr, "old", limits));
    let mut old = upload(addr, "X-Forwarded-For: ::ffff:192.0.2.11\r\n");
    runtime.write(&config(addr, "new", limits));
    windows::command(
        &runtime.dir,
        Control::Reload,
        runtime.child.as_ref().unwrap(),
    );
    runtime.wait_log("master: active generation=2");
    runtime.wait_log("master: quiesced generation=1");

    get(addr, "192.0.2.11", 503);
    get(addr, "192.0.2.12", 200);
    old.get_mut().write_all(b"x").unwrap();
    response(&mut old, 200, "old");
    runtime.wait_log("master: reaped generation=1");
    get(addr, "192.0.2.11", 200);
    runtime.stop();
}

#[test]
fn binary_upgrade_preserves_ip_charges_and_recovers_when_the_draining_master_dies() {
    let limits = "max_connections = 4\ntrusted_proxies = ['127.0.0.1']";
    let mut runtime = Runtime::new();
    let addr = address();
    runtime.start(&config(addr, "old", limits));
    let _old = upload(addr, "X-Forwarded-For: 192.0.2.11\r\n");
    runtime.write(&config(addr, "new", limits));
    let mut previous = runtime.upgrade_http("http-only");
    runtime.wait_log("master: quiesced generation=1");
    previous.assert_running();
    get(addr, "192.0.2.11", 503);
    let mut new = upload(addr, "X-Forwarded-For: 192.0.2.12\r\n");

    // Both masters call their sole worker generation 1, slot 0. Closing
    // the old job must release only its lease, even without a reap message.
    previous.0.kill().unwrap();
    assert!(!previous.status().success());
    runtime.wait_for("release of the predecessor's IP charge", || {
        let mut client = request(addr, "192.0.2.11");
        let reply = read_head(&mut client);
        if reply.starts_with("HTTP/1.1 503 ") {
            return false;
        }
        assert!(reply.starts_with("HTTP/1.1 200 "), "{reply}");
        let mut body = [0; 3];
        client.read_exact(&mut body).unwrap();
        assert_eq!(&body, b"new");
        true
    });
    get(addr, "192.0.2.12", 503);
    new.get_mut().write_all(b"x").unwrap();
    response(&mut new, 200, "new");
    runtime.stop();
}

#[test]
fn sole_replacement_reclaims_the_socket_ip_and_buffer_of_a_dead_worker() {
    let mut runtime = Runtime::new();
    let addr = address();
    runtime.start(&config(
        addr,
        "old",
        "max_connections = 1\nmax_buffer_bytes = 102400\nmax_header_bytes = 65536",
    ));
    let pid = runtime
        .logs()
        .split_once("master: spawned generation=1 slot=0 pid=")
        .unwrap()
        .1
        .split_whitespace()
        .next()
        .unwrap()
        .parse::<i32>()
        .unwrap();
    // One request retains a raw and a parsed 30 KiB header. Its replacement
    // will exceed the 100 KiB buffer budget if the dead owner stays charged.
    let fields = format!("X-Pad: {}\r\n", "x".repeat(30 * 1024));
    let _old = upload(addr, &fields);
    response(&mut Client::new(connect(addr)), 503, "");
    windows::crash_worker(pid);
    runtime.wait_log(&format!("master: reaped generation=1 slot=0 pid={pid} "));
    runtime.wait_log("incarnation=2");
    let mut new = upload(addr, &fields);
    new.get_mut().write_all(b"x").unwrap();
    response(&mut new, 200, "old");
    runtime.stop();
}
