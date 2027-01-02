//! Real foreground replacements, with independent binaries and worker jobs.
use super::{
    DrainingMaster, Runtime, address, binary, connect, echo, echo_config, echo_pid, origin_stream,
    read_head, windows,
};
use aeg_maia::process::{Control, is_master_running};
use std::{
    fs,
    io::{BufRead, BufReader, Write},
    net::TcpListener,
    os::windows::{fs::FileExt, io::AsRawHandle},
    process::{Command, Stdio},
    time::{Duration, Instant},
};
use windows_sys::Win32::{
    Foundation::ERROR_LOCK_VIOLATION,
    Storage::FileSystem::{LOCKFILE_FAIL_IMMEDIATELY, LockFileEx},
    System::IO::OVERLAPPED,
};

impl Runtime {
    pub(super) fn upgrade(&mut self, name: &str) -> DrainingMaster {
        self.upgrade_from(name, binary())
    }

    pub(super) fn upgrade_http(&mut self, name: &str) -> DrainingMaster {
        // CI builds both registries. Also allow the documented default-only
        // local Windows test run, staging a separate copy in either case.
        let http = std::env::var_os("AEG_MAIA_TLS_TEST_BIN")
            .map(std::path::PathBuf::from)
            .unwrap_or_else(binary);
        self.upgrade_from(name, http)
    }

    fn upgrade_from(&mut self, name: &str, executable: std::path::PathBuf) -> DrainingMaster {
        // Windows locks a running executable. Stage the replacement separately.
        let path = self.dir.join(format!("{name}.exe"));
        fs::copy(executable, &path).unwrap();
        let next = self.launch(
            Command::new(path)
                .current_dir(&self.dir)
                .stdin(Stdio::null())
                .args(["-s", "upgrade", "-p", "aeg-maia.pid", "-c", "maia.toml"]),
        );
        DrainingMaster(self.child.replace(next).unwrap())
    }
}

// Model a control client paused between reading the old PID and signalling
// it. A shared lock on the publication byte must leave both PID slots usable.
fn stall_publication(rt: &Runtime) -> (fs::File, DrainingMaster) {
    let pid = rt.dir.join("aeg-maia.pid");
    let reader = fs::File::open(&pid).unwrap();
    let mut position = OVERLAPPED::default();
    position.Anonymous.Anonymous.Offset = 4098;
    // SAFETY: the file is synchronous and both arguments live through the call.
    let locked = unsafe {
        LockFileEx(
            reader.as_raw_handle(),
            LOCKFILE_FAIL_IMMEDIATELY,
            0,
            1,
            0,
            &mut position,
        )
    };
    assert_ne!(locked, 0, "{}", std::io::Error::last_os_error());
    let mut candidate = DrainingMaster(rt.launch(rt.command().args(["-s", "upgrade"])));
    rt.wait_for("candidate to acquire the second PID slot", || {
        candidate.assert_running();
        // A mandatory lock rejects even a read beyond EOF. Probing with a
        // lock of our own could race the candidate and cause it to abort.
        match reader.seek_read(&mut [0], 4097) {
            Ok(0) => false,
            Err(e) if e.raw_os_error() == Some(ERROR_LOCK_VIOLATION as i32) => true,
            result => panic!("unexpected PID slot probe: {result:?}"),
        }
    });
    let current: u32 = fs::read_to_string(pid).unwrap().trim().parse().unwrap();
    assert_eq!(current, rt.child.as_ref().unwrap().id());
    (reader, candidate)
}

#[test]
fn binary_upgrade_stop_during_pid_publication_cancels_takeover() {
    let mut rt = Runtime::new();
    let addr = address();
    rt.start(&echo_config(addr, 1, ""));
    let pid = rt.dir.join("aeg-maia.pid");
    let original = fs::read(&pid).unwrap();
    let (reader, candidate) = stall_publication(&rt);
    let old = rt.child.as_ref().unwrap();
    // Force a supervisor turn after activation. A synchronous wait for the
    // publication lock would prevent the master from handling this command.
    windows::command(&rt.dir, Control::Reload, old);
    rt.wait_log("reload rejected: binary upgrade in progress");
    windows::command(&rt.dir, Control::Stop, old);
    drop(reader);
    assert!(!candidate.status().success(), "{}", rt.logs());
    rt.wait_exit();
    assert_eq!(fs::read(&pid).unwrap(), original);
    assert!(!is_master_running(&pid));
    assert!(
        !rt.logs().contains("binary upgrade timed out"),
        "{}",
        rt.logs()
    );
    assert!(
        !rt.logs().contains("binary upgrade committed"),
        "{}",
        rt.logs()
    );
}

#[test]
fn binary_upgrade_pid_publication_timeout_preserves_service_and_allows_retry() {
    let mut rt = Runtime::new();
    let addr = address();
    rt.start(&echo_config(addr, 1, "startup_timeout_ms=30000"));
    let pid = rt.dir.join("aeg-maia.pid");
    let original = fs::read(&pid).unwrap();
    let mut held = connect(addr);
    let worker = echo_pid(&echo(&mut held));
    let started = Instant::now();
    let (reader, candidate) = stall_publication(&rt);
    assert_eq!(echo_pid(&echo(&mut connect(addr))), worker);
    assert!(!candidate.status().success(), "{}", rt.logs());
    assert!(started.elapsed() >= Duration::from_secs(1));
    rt.wait_log("binary upgrade timed out");
    drop(reader);
    rt.wait_log("master: binary upgrade cancelled");
    assert_eq!(fs::read(&pid).unwrap(), original);
    assert!(is_master_running(&pid));
    assert_eq!(echo_pid(&echo(&mut held)), worker);
    assert_eq!(echo_pid(&echo(&mut connect(addr))), worker);

    let previous = rt.upgrade("retry");
    rt.wait_log("master: quiesced generation=1");
    rt.wait_for("retry to accept connections", || {
        echo_pid(&echo(&mut connect(addr))) != worker
    });
    assert_eq!(echo_pid(&echo(&mut held)), worker);
    drop(held);
    previous.wait();
    rt.stop();
}

#[test]
fn binary_upgrade_keeps_tcp_connections_and_pid_lock_across_two_handoffs() {
    let mut rt = Runtime::new();
    let addr = address();
    let pid = rt.dir.join("aeg-maia.pid");
    let config = echo_config(addr, 1, "drain_timeout_ms=0");
    rt.start(&config);
    let counters = |line: &str| {
        ["shared=", "module_shared="].map(|name| {
            line.split_whitespace()
                .find_map(|word| word.strip_prefix(name))
                .unwrap()
                .parse::<u64>()
                .unwrap()
        })
    };
    let mut draining = Vec::new();
    for name in ["second", "third"] {
        let mut held = connect(addr);
        let worker = echo_pid(&echo(&mut held));
        held.write_all(b"hel").unwrap();
        rt.write(&format!("{config}startup_delay_ms=150\n"));
        let mut previous = rt.upgrade(name);
        let next = rt.child.as_ref().unwrap().id();
        rt.wait_for("continued TCP service and PID transfer", || {
            previous.assert_running();
            assert!(is_master_running(&pid));
            let current: u32 = fs::read_to_string(&pid).unwrap().trim().parse().unwrap();
            assert!(current == previous.id() || current == next);
            // Every connection must succeed, including while the new workers start.
            let reply = echo(&mut connect(addr));
            assert!(reply.contains("generation=1 "), "{reply}");
            current == next
                && rt.logs().matches("master: quiesced generation=1").count() > draining.len()
                && echo_pid(&reply) != worker
        });
        // Status follows the published PID even while an older master and
        // its identically numbered generation still serve accepted streams.
        let snapshot = rt.status(&["status", "--json"]);
        assert_eq!(snapshot["active_generation"], 1);
        assert_eq!(snapshot["workers"].as_array().unwrap().len(), 1);
        let fresh = echo(&mut connect(addr));
        assert_eq!(snapshot["workers"][0]["pid"], echo_pid(&fresh));
        assert!(fs::write(&pid, "1\n").is_err());
        assert!(!rt.command().arg("run").output().unwrap().status.success());
        held.write_all(b"lo\n").unwrap();
        let mut reply = String::new();
        BufReader::new(&mut held).read_line(&mut reply).unwrap();
        assert!(reply.ends_with("request=hello\n"), "{reply}");
        assert_eq!(echo_pid(&reply), worker);
        assert_eq!(counters(&reply), counters(&fresh).map(|value| value + 1));
        let after = echo(&mut connect(addr));
        assert_eq!(counters(&after), counters(&reply).map(|value| value + 1));
        draining.push((previous, held, worker));
    }

    rt.write(&config);
    windows::command(&rt.dir, Control::Reload, rt.child.as_ref().unwrap());
    rt.wait_log("master: active generation=2");
    rt.wait_for("reloaded echo", || {
        echo(&mut connect(addr)).contains("generation=2 ")
    });
    rt.stop();
    assert!(!is_master_running(&pid));
    // Draining ancestors must retain neither the PID file nor the new job.
    fs::OpenOptions::new().write(true).open(&pid).unwrap();
    for (mut master, mut held, worker) in draining {
        master.assert_running();
        assert_eq!(echo_pid(&echo(&mut held)), worker);
        drop(held);
        master.wait();
    }
}

#[test]
fn binary_upgrade_keeps_upstream_rotation_and_a_late_failure_from_the_draining_worker() {
    let mut rt = Runtime::new();
    let first = TcpListener::bind("127.0.0.1:0").unwrap();
    let second = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = address();
    rt.start(&format!(
        r#"[process]
workers = 1
[modules.http]
listen = ['{addr}']
[modules.http.upstreams.api]
backends = [{{address='{}', weight=2}}, {{address='{}'}}]
health = {{interval_ms = 30000}}
[[modules.http.routes]]
path = '/api'
proxy_upstream = 'api'
"#,
        first.local_addr().unwrap(),
        second.local_addr().unwrap(),
    ));
    let begin = |rt: &Runtime, origin: &TcpListener| {
        let mut client = BufReader::new(connect(addr));
        client
            .get_mut()
            .write_all(b"GET /api HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .unwrap();
        let mut peer = origin_stream(rt, origin);
        assert!(read_head(&mut peer).starts_with("GET /api HTTP/1.1"));
        (client, peer)
    };
    let hit_second = |rt: &Runtime| {
        let (mut client, mut peer) = begin(rt, &second);
        peer.get_mut()
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            .unwrap();
        assert!(read_head(&mut client).starts_with("HTTP/1.1 200 "));
    };
    let (mut old, mut peer) = begin(&rt, &first);
    let previous = rt.upgrade_http("http-only");
    rt.wait_log("master: quiesced generation=1");
    // A fresh pool would start at the first backend instead.
    hit_second(&rt);
    peer.get_mut()
        .write_all(b"HTTP/1.1 503 Failed\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
        .unwrap();
    assert!(read_head(&mut old).starts_with("HTTP/1.1 503 "));
    previous.wait();

    // A healthy 2:1 pool would send both of these to the first backend.
    hit_second(&rt);
    hit_second(&rt);
    rt.stop();
}

#[test]
fn failed_binary_upgrades_preserve_the_original_pid_and_service() {
    let mut rt = Runtime::new();
    let addr = address();
    let config = echo_config(addr, 1, "");
    rt.start(&config);
    let mut held = connect(addr);
    let worker = echo_pid(&echo(&mut held));
    let pid = rt.dir.join("aeg-maia.pid");
    let original = fs::read(&pid).unwrap();
    let other = rt.dir.join("other.pid");
    fs::write(&other, b"unused\n").unwrap();
    for (candidate, reason) in [
        (
            config.replace(&addr.to_string(), &address().to_string()),
            "unexpected TCP listener",
        ),
        (
            echo_config(addr, 1, "pid_file='other.pid'"),
            "same PID file",
        ),
        (
            format!("{config}\n[memory]\nregion_bytes=2097152\n"),
            "incompatible shared memory layout",
        ),
        (
            echo_config(addr, 1, "startup_timeout_ms=400") + "startup_delay_ms=2000\n",
            "startup timeout",
        ),
    ] {
        rt.write(&candidate);
        let next = DrainingMaster(rt.launch(rt.command().args(["-s", "upgrade"])));
        assert!(!next.status().success(), "{}", rt.logs());
        assert!(rt.logs().contains(reason), "{}", rt.logs());
        assert!(is_master_running(&pid));
        assert_eq!(fs::read(&pid).unwrap(), original);
        assert_eq!(fs::read(&other).unwrap(), b"unused\n");
        assert_eq!(echo_pid(&echo(&mut held)), worker);
        assert_eq!(echo_pid(&echo(&mut connect(addr))), worker);
    }
    drop(held);
    rt.reload(&config);
    rt.wait_log("master: active generation=2");
    rt.stop();
}

#[test]
fn binary_upgrade_excludes_competitors_and_reload_but_allows_stop() {
    let mut rt = Runtime::new();
    let addr = address();
    let config = echo_config(addr, 1, "");
    rt.start(&config);
    let worker = echo_pid(&echo(&mut connect(addr)));
    rt.write(&format!("{config}startup_delay_ms=3000\n"));
    let next = DrainingMaster(rt.launch(rt.command().args(["-s", "upgrade"])));
    rt.wait_for("candidate startup", || {
        rt.logs().matches("master: starting generation=1").count() == 2
    });
    let rival = DrainingMaster(rt.launch(rt.command().args(["-s", "upgrade"])));
    assert!(!rival.status().success(), "{}", rt.logs());
    assert!(
        rt.logs().contains("running master is busy"),
        "{}",
        rt.logs()
    );
    rt.control("reload");
    rt.wait_log("reload rejected: binary upgrade in progress");
    assert_eq!(echo_pid(&echo(&mut connect(addr))), worker);
    rt.stop();
    assert!(!next.status().success(), "{}", rt.logs());
    assert_eq!(rt.logs().matches("master: active generation=").count(), 1);
}
