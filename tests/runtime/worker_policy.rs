//! Verify kernel-visible state in real children. Never mutate the harness's
//! limits or credentials.
use super::*;

fn check_limit(pid: i32, label: &str, expected: u64) {
    let limits = fs::read_to_string(format!("/proc/{pid}/limits")).unwrap();
    let values: Vec<_> = limits
        .lines()
        .find_map(|line| line.strip_prefix(label))
        .unwrap()
        .split_whitespace()
        .take(2)
        .collect();
    assert_eq!(
        values,
        [expected.to_string(), expected.to_string()],
        "{limits}"
    );
}

fn limited(config: String, nofile: u64) -> String {
    format!("{config}\n[process.worker_limits]\nnofile = {nofile}\ncore_bytes = 0\n")
}

#[test]
fn hard_limits_follow_each_generation_and_failed_child_setup_rolls_back() {
    let mut runtime = Runtime::start_configured("limits", 1, |text| limited(text, 96), Some(256));
    let (mut old, first) = runtime.wait_client_generation(1);
    check_limit(first.pid, "Max open files", 96);
    check_limit(first.pid, "Max core file size", 0);
    check_limit(runtime.master.id(), "Max open files", 256);

    // This is a syntactically valid limit, but cannot fit even the required
    // descriptors. No child may serve requests without the configured limit.
    runtime.write_text(limited(config(runtime.address, 1), 1));
    runtime.signal("reload");
    runtime.wait_log("master: rollback generation=2");
    assert!(
        runtime
            .master
            .logs()
            .contains("worker process policy: process.worker_limits.nofile")
    );
    runtime.wait_children(vec![first.pid]);
    assert_eq!(runtime.wait_generation(1).pid, first.pid);

    runtime.write_text(limited(config(runtime.address, 1), 128));
    runtime.signal("reload");
    let next = runtime.wait_generation(3);
    check_limit(next.pid, "Max open files", 128);
    check_limit(first.pid, "Max open files", 96);
    assert_eq!(old.request("still draining").unwrap().pid, first.pid);
    drop(old);
    runtime.wait_children(vec![next.pid]);
    send_signal(next.pid, libc::SIGKILL);
    runtime.wait_reaped(next.pid);
    let replacement = runtime.wait_generation(3);
    assert_ne!(next.pid, replacement.pid);
    check_limit(replacement.pid, "Max open files", 128);
    check_limit(runtime.master.id(), "Max open files", 256);
    runtime.stop();
}

fn verify_dropped(pid: i32) {
    let status = fs::read_to_string(format!("/proc/{pid}/status")).unwrap();
    let field = |key: &str| {
        status
            .lines()
            .find_map(|line| line.strip_prefix(key))
            .unwrap()
            .trim()
    };
    for key in ["Uid:", "Gid:"] {
        assert_eq!(
            field(key).split_whitespace().collect::<Vec<_>>(),
            ["65534"; 4]
        );
    }
    assert!(field("Groups:").is_empty());
    for key in ["CapInh:", "CapPrm:", "CapEff:", "CapAmb:"] {
        assert_eq!(u64::from_str_radix(field(key), 16).unwrap(), 0);
    }
    assert_eq!(field("NoNewPrivs:"), "1");
    check_limit(pid, "Max open files", 128);
    check_limit(pid, "Max processes", 2048);
    check_limit(pid, "Max cpu time", 60);
    check_limit(pid, "Max address space", 1 << 30);
    check_limit(pid, "Max file size", 1 << 26);
    check_limit(pid, "Max core file size", 0);
}

#[test]
#[ignore = "requires Linux root with permission to set groups, uid and gid"]
fn privileged_master_keeps_control_after_credential_drop_and_worker_restart() {
    assert_eq!(unsafe { libc::geteuid() }, 0);
    let policy = |text: String| {
        limited(
            text.replace(
                "[process]",
                r#"[process]
worker_cpu_affinity = "auto"
worker_identity = { uid = 65534, gid = 65534 }"#,
            ),
            128,
        ) + "cpu_seconds = 60\naddress_space_bytes = 1073741824\nfile_size_bytes = 67108864\nnproc = 2048\n"
    };
    let mut runtime = Runtime::start_configured("drop", 1, policy, Some(512));
    let first = runtime.wait_generation(1);
    verify_dropped(first.pid);
    check_limit(runtime.master.id(), "Max open files", 512);
    let status = fs::read_to_string(format!("/proc/{}/status", runtime.master.id())).unwrap();
    assert!(status.contains("Uid:\t0\t0\t0\t0"));
    // Accidentally dropping the stanza on reload must not promote root workers.
    runtime.write_config(1);
    runtime.signal("reload");
    runtime.wait_log("worker_identity is immutable");
    assert_eq!(runtime.wait_generation(1).pid, first.pid);
    send_signal(first.pid, libc::SIGKILL);
    runtime.wait_reaped(first.pid);
    let second = runtime.wait_generation(1);
    verify_dropped(second.pid);

    // Credential changes clear PDEATHSIG. Stop the worker to prevent a
    // control-channel EOF from masquerading as the parent-death signal.
    send_signal(second.pid, libc::SIGSTOP);
    wait_stopped(second.pid);
    send_signal(runtime.master.id(), libc::SIGKILL);
    runtime.master.wait();
    let status = poll("orphaned worker termination", || {
        let mut status = 0;
        let pid = unsafe { libc::waitpid(second.pid, &mut status, libc::WNOHANG) };
        (pid == second.pid).then_some(status)
    });
    assert_signaled(status, libc::SIGKILL);
}
