//! Query the running master through the assembled CLI and compare with real workers.
use super::*;
use serde_json::{Value, json};

fn query(runtime: &Runtime, args: &[&str]) -> std::process::Output {
    Command::new(binary())
        .current_dir(&runtime.directory.0)
        .args(args)
        .output()
        .unwrap()
}

fn status(runtime: &Runtime) -> Value {
    let output = query(runtime, &["status", "--json"]);
    assert!(output.status.success(), "{output:?}");
    assert!(output.stderr.is_empty(), "{output:?}");
    let snapshot: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(snapshot["master_pid"], runtime.master.id());
    snapshot
}

fn worker(snapshot: &Value, pid: i32) -> &Value {
    snapshot["workers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|worker| worker["pid"] == pid)
        .unwrap_or_else(|| panic!("missing worker {pid}: {snapshot}"))
}

pub(super) fn sole_active_incarnation(runtime: &Runtime, reply: &Reply) -> u64 {
    poll("single activated worker in master status", || {
        let snapshot = status(runtime);
        assert_eq!(snapshot["active_generation"], reply.generation);
        if snapshot["draining_generations"] != json!([])
            || snapshot["workers"].as_array().unwrap().len() != 1
        {
            return None;
        }
        let active = worker(&snapshot, reply.pid);
        assert_eq!(active["slot"], reply.slot);
        assert_eq!(active["generation"], reply.generation);
        // A replacement can serve before the master reads its activation ack.
        (active["state"] == "active").then(|| active["incarnation"].as_u64().unwrap())
    })
}

#[test]
fn default_table_reports_rejection_when_no_workers_remain() {
    let mut runtime = Runtime::start_configured(
        "status-empty",
        1,
        |text| text.replace("max_retries = 5", "max_retries = 0"),
        None,
    );
    let active = runtime.wait_generation(1);
    send_signal(active.pid, libc::SIGKILL);
    runtime.wait_log("master: restart limit exhausted");
    runtime.write_text("invalid TOML".into());
    runtime.signal("reload");
    runtime.wait_log("master: reload rejected:");
    let output = query(&runtime, &["status", "-p", "aeg-maia.pid"]);
    assert!(output.status.success(), "{output:?}");
    let table = String::from_utf8(output.stdout).unwrap();
    assert!(table.contains("No workers"), "{table}");
    assert!(table.contains("rejected"), "{table}");
    assert!(table.contains("configuration load failed"), "{table}");
    assert!(table.contains("Completed at"), "{table}");
    assert!(!table.contains("invalid TOML"));
    runtime.stop();
}

#[test]
fn status_tracks_workers_through_reload_drain_and_graceful_stop() {
    let mut runtime = Runtime::start("status", 1);
    let (mut held, old) = runtime.wait_client_generation(1);
    let initial = status(&runtime);
    assert_eq!(initial["state"], "running");
    assert_eq!(initial["active_generation"], 1);
    assert_eq!(initial.get("pending_generation"), Some(&Value::Null));
    assert_eq!(initial.get("last_reload"), Some(&Value::Null));
    assert_eq!(initial["draining_generations"], json!([]));
    assert_eq!(initial["workers"].as_array().unwrap().len(), 1);
    let first = worker(&initial, old.pid);
    assert_eq!(first["slot"], old.slot);
    assert_eq!(first["generation"], old.generation);
    assert!(first["incarnation"].is_u64());
    assert_eq!(first["state"], "active");
    assert_eq!(first["quiesced"], false);

    runtime.signal("reload");
    let (current_client, current) = runtime.wait_client_generation(2);
    let draining = poll("old worker acknowledged drain", || {
        let snapshot = status(&runtime);
        (worker(&snapshot, old.pid)["quiesced"] == true).then_some(snapshot)
    });
    assert_eq!(draining["active_generation"], 2);
    assert_eq!(draining["draining_generations"], json!([1]));
    assert_eq!(draining["last_reload"]["command"], "reload");
    assert_eq!(draining["last_reload"]["result"], "success");
    assert_eq!(draining["last_reload"]["generation"], 2);
    assert_eq!(draining["workers"].as_array().unwrap().len(), 2);
    assert_eq!(worker(&draining, current.pid)["state"], "active");
    assert_eq!(worker(&draining, old.pid)["state"], "draining");

    let output = query(&runtime, &["status"]);
    assert!(output.status.success(), "{output:?}");
    assert!(output.stderr.is_empty(), "{output:?}");
    let table = String::from_utf8(output.stdout).unwrap();
    let rows: Vec<_> = table
        .lines()
        .map(|line| line.split_whitespace().collect::<Vec<_>>().join(" "))
        .collect();
    for expected in [
        format!("Master PID {}", runtime.master.id()),
        "Active generation 2".into(),
        "Draining generations 1".into(),
        "SLOT PID GENERATION INCARNATION STATE QUIESCED".into(),
        format!(
            "{} {} 1 {} draining yes",
            old.slot, old.pid, first["incarnation"]
        ),
        format!(
            "{} {} 2 {} active no",
            current.slot,
            current.pid,
            worker(&draining, current.pid)["incarnation"]
        ),
    ] {
        assert!(rows.contains(&expected), "missing {expected:?} in {table}");
    }
    assert!(
        rows.iter()
            .any(|row| row.starts_with("Last reload ") && row.contains("success")),
        "{table}"
    );
    assert_eq!(held.request("still draining").unwrap().pid, old.pid);
    drop(held);
    runtime.wait_reaped(old.pid);
    sole_active_incarnation(&runtime, &current);

    runtime.signal("stop");
    let stopping = poll("graceful stop", || {
        let snapshot = status(&runtime);
        (snapshot["state"] == "stopping").then_some(snapshot)
    });
    assert_eq!(stopping["active_generation"], 2);
    assert_eq!(stopping["draining_generations"], json!([2]));
    assert_eq!(worker(&stopping, current.pid)["state"], "draining");
    drop(current_client);
    assert!(runtime.master.wait().success());
    assert!(runtime.pidfile().exists());
    let stale = query(&runtime, &["status"]);
    assert!(!stale.status.success());
    assert!(stale.stdout.is_empty());
}

#[test]
fn status_distinguishes_skipped_rejected_pending_and_rolled_back_reload() {
    let mut runtime = Runtime::start("status-reload", 1);
    let active = runtime.wait_generation(1);
    runtime.assert_reload_skipped(&active);
    let skipped = status(&runtime);
    assert_eq!(skipped["last_reload"]["command"], "reload-if-changed");
    assert_eq!(skipped["last_reload"]["result"], "skipped");

    runtime.write_text("invalid TOML".into());
    runtime.signal("reload");
    runtime.wait_log("master: reload rejected:");
    let output = query(
        &runtime,
        &[
            "status",
            "--json",
            "-p",
            "aeg-maia.pid",
            "-c",
            "absent.toml",
        ],
    );
    assert!(output.status.success(), "{output:?}");
    let rejected: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(rejected["active_generation"], 1);
    assert_eq!(rejected["last_reload"]["result"], "rejected");
    let missing = query(&runtime, &["status", "-p", "absent.pid"]);
    assert!(!missing.status.success());
    assert!(missing.stdout.is_empty());
    assert!(String::from_utf8_lossy(&missing.stderr).contains("absent.pid"));
    assert!(!runtime.directory.0.join("absent.pid").exists());

    // Hold the candidate in module startup until the test requests its exit.
    runtime.write_text(config(runtime.address, 1) + "startup_delay_ms = 10000\n");
    runtime.signal("reload");
    let candidate = runtime.wait_spawned(2);
    let pending = status(&runtime);
    assert_eq!(pending["active_generation"], 1);
    assert_eq!(pending["pending_generation"], 2);
    assert_eq!(pending["last_reload"], rejected["last_reload"]);
    assert_eq!(worker(&pending, active.pid)["state"], "active");
    assert_eq!(worker(&pending, candidate)["state"], "starting");
    send_signal(candidate, libc::SIGKILL);
    runtime.wait_log("master: rollback generation=2");
    runtime.wait_reaped(candidate);
    let rollback = status(&runtime);
    assert_eq!(rollback["active_generation"], 1);
    assert_eq!(rollback["pending_generation"], Value::Null);
    assert_eq!(rollback["last_reload"]["result"], "rolled_back");
    assert_eq!(rollback["last_reload"]["generation"], 2);
    assert_eq!(rollback["workers"].as_array().unwrap().len(), 1);
    assert_eq!(worker(&rollback, active.pid)["state"], "active");
    runtime.stop();
}

#[test]
fn busy_rejection_does_not_lose_the_reload_cancelled_by_stop() {
    let mut runtime = Runtime::start("status-busy", 1);
    let (held, _) = runtime.wait_client_generation(1);
    runtime.write_text(config(runtime.address, 1) + "startup_delay_ms = 10000\n");
    runtime.signal("reload-if-changed");
    runtime.wait_spawned(2);
    runtime.signal("reload");
    runtime.wait_log("master: reload rejected: stop/start in progress");
    let busy = status(&runtime);
    assert_eq!(busy["reload_in_progress"], "reload-if-changed");
    assert_eq!(busy["last_reload"]["command"], "reload");
    assert_eq!(busy["last_reload"]["result"], "rejected");
    assert_eq!(busy["last_reload"]["sequence"], 1);
    runtime.signal("stop");
    runtime.wait_log("master: rollback generation=2");
    let stopped = status(&runtime);
    assert_eq!(stopped["reload_in_progress"], Value::Null);
    assert_eq!(stopped["last_reload"]["sequence"], 2);
    assert_eq!(stopped["last_reload"]["command"], "reload-if-changed");
    assert_eq!(stopped["last_reload"]["result"], "cancelled");
    assert_eq!(stopped["last_reload"]["generation"], 2);
    drop(held);
    assert!(runtime.master.wait().success());
}
