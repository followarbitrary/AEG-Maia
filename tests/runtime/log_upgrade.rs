use super::*;
use std::os::unix::fs::MetadataExt;
use std::time::{SystemTime, UNIX_EPOCH};

#[test]
fn logging_rotation_upgrade_does_not_replay_the_history_of_a_quiet_log() {
    let console = &["console"][..];
    let routes = logging_config(
        "{message}",
        [console, console, console, console, &["file:app.log"]],
    );
    let directory = TempDirectory::new("log-quiet-upgrade");
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let initial = config(address, 1) + &routes;
    fs::write(directory.0.join("maia.toml"), &initial).unwrap();
    let log = directory.0.join("app.log");
    fs::write(&log, "before activation\n").unwrap();
    fs::File::open(&log)
        .unwrap()
        .set_modified(UNIX_EPOCH + Duration::from_secs(1_000_000_000))
        .unwrap();
    drop(listener);
    let mut runtime = start_log_runtime_in_timezone(directory, address, "UTC0");
    runtime.wait_generation(1);
    let hour = (SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
        / 3600
        + 12)
        % 24;
    runtime.write_text(format!(
        "{initial}\n[logging.rotation]\ndaily_at = '{hour:02}:00'\ncron = '0 {hour} * * *'\n"
    ));
    runtime.signal("reload");
    runtime.wait_generation(2);
    let next = ManagedChild::spawn_configured(
        &runtime.directory.0,
        "successor",
        &["-s", "upgrade"],
        None,
        &[("TZ", Path::new("UTC0"))],
    );
    let mut previous = std::mem::replace(&mut runtime.master, next);
    runtime.wait_generation(1);
    assert!(previous.wait().success());
    // Neither generation has emitted an error. Reconstructing the schedule
    // from the original mtime here would cause an immediate spurious cut.
    thread::sleep(Duration::from_millis(1200));
    runtime.stop();
    assert_eq!(log_archives(&runtime).count(), 0);
    assert_eq!(fs::read_to_string(log).unwrap(), "before activation\n");
}

#[test]
fn logging_rotation_daily_and_cron_preserve_the_oldest_writer_across_two_upgrades() {
    // The three separate stderr files are independent witnesses of every record
    // sent to the shared file, including the last writes during graceful exit.
    let tee = &["console", "file:app.log"][..];
    let routes = logging_config("{pid}|{role}|{message}", [tee; 5]);
    let mut runtime = Runtime::spawn_configured("log-upgrade", 1, |text| text + &routes, None);
    let (mut held, original) = runtime.wait_client_generation(1);
    runtime.wait_file_log(
        "app.log",
        &format!("{}|worker|connection accepted", original.pid),
    );
    let active = fs::canonicalize(runtime.directory.0.join("app.log")).unwrap();
    let inode = active.metadata().unwrap().ino();

    // Make both schedules coincide a few seconds from now, even at a UTC day
    // boundary. POSIX TZ offsets subtract from UTC. A slow startup can still
    // catch up from the existing file's pre-deadline mtime.
    let now = || {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs()
    };
    let due = now() + 4;
    let tz = format!("UTC0:00:{:02}", due % 60);
    let hour = due / 3600 % 24;
    let minute = due / 60 % 60;
    runtime.write_text(format!(
        "{}{routes}
[logging.rotation]
daily_at = '{hour:02}:{minute:02}:00'
cron = '{minute} {hour} * * *'
compress = true
keep = 1
",
        config(runtime.address, 1)
    ));
    let upgrade = |runtime: &mut Runtime, name| {
        let next = ManagedChild::spawn_configured(
            &runtime.directory.0,
            name,
            &["-s", "upgrade"],
            None,
            &[("TZ", Path::new(&tz))],
        );
        let previous = std::mem::replace(&mut runtime.master, next);
        runtime.wait_log("master: active generation=1");
        previous
    };
    let mut first = upgrade(&mut runtime, "second");
    let raw = poll("scheduled cut while the first master drains", || {
        first.assert_running();
        runtime.master.assert_running();
        if active.metadata().ok()?.ino() == inode {
            return None;
        }
        assert!(now() >= due, "rotated before the scheduled second");
        let raw = log_archives(&runtime).find(|p| p.metadata().is_ok_and(|m| m.ino() == inode))?;
        let current = std::slice::from_ref(&active);
        let workers = runtime.children();
        (workers.len() == 1
            && log_fds(workers[0]) == current
            && log_fds(runtime.master.id()) == current
            && first.logs().contains("master: quiesced generation=1"))
        .then_some(raw)
    });
    let second_worker = runtime.wait_generation(1).pid;
    runtime.wait_file_log(
        "app.log",
        &format!("{second_worker}|worker|connection accepted"),
    );
    assert_eq!(held.request("after cut").unwrap().pid, original.pid);
    assert!(log_archives(&runtime).eq([raw.clone()]));

    // B exits before A. C cannot infer that the first archive is idle simply
    // because its immediate predecessor has exited.
    let mut second = upgrade(&mut runtime, "third");
    assert!(second.wait().success(), "{}", second.logs());
    let third_worker = runtime.wait_generation(1).pid;
    runtime.wait_file_log(
        "app.log",
        &format!("{third_worker}|worker|connection accepted"),
    );
    first.assert_running();
    assert_eq!(
        held.request("after both upgrades").unwrap().pid,
        original.pid
    );
    assert!(log_archives(&runtime).eq([raw.clone()]));
    let raw = fs::canonicalize(raw).unwrap();
    for pid in [first.id(), original.pid] {
        assert_eq!(log_fds(pid), std::slice::from_ref(&raw));
    }
    drop(held);
    assert!(first.wait().success(), "{}", first.logs());
    runtime.stop();

    // A later compressor may publish a gzip, or B may exit leaving plain text.
    let archives: Vec<_> = log_archives(&runtime).collect();
    assert_eq!(archives.len(), 1, "{archives:?}");
    let mut records = if archives[0].extension().is_some_and(|ext| ext == "gz") {
        read_gzip(&archives[0])
    } else {
        fs::read_to_string(&archives[0]).unwrap()
    };
    assert!(records.contains(&format!("{}|worker|module stopped", original.pid)));
    assert!(records.contains(&format!(
        "{}|master|master: reaped generation=1",
        first.id()
    )));
    records.push_str(&runtime.file_logs("app.log"));
    let console = [first.logs(), second.logs(), runtime.master.logs()].concat();
    let mut expected: Vec<_> = console.lines().collect();
    let mut actual: Vec<_> = records.lines().collect();
    expected.sort_unstable();
    actual.sort_unstable();
    assert_eq!(actual, expected);
}
