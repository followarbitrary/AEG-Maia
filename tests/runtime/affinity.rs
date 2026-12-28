//! Verify real processes without changing the test harness's own affinity.
use super::*;

fn allowed(pid: i32) -> Vec<usize> {
    // SAFETY: the kernel writes at most the supplied buffer size. Only inspect
    // bits within the zero-initialized cpu_set_t.
    let mut set: libc::cpu_set_t = unsafe { std::mem::zeroed() };
    let bytes = std::mem::size_of_val(&set);
    assert_eq!(unsafe { libc::sched_getaffinity(pid, bytes, &mut set) }, 0);
    (0..bytes * 8)
        .filter(|&cpu| unsafe { libc::CPU_ISSET(cpu, &set) })
        .collect()
}

fn pinned(pid: i32, cpu: usize) {
    assert_eq!(allowed(pid), [cpu]);
    for task in fs::read_dir(format!("/proc/{pid}/task")).unwrap() {
        let tid = task.unwrap().file_name().to_str().unwrap().parse().unwrap();
        assert_eq!(allowed(tid), [cpu]);
    }
}

fn affinity(text: String, value: &str) -> String {
    text.replace(
        "[process]",
        &format!("[process]\nworker_cpu_affinity = {value}"),
    )
}

#[test]
fn affinity_tracks_generation_order_and_preserves_the_master_mask() {
    let inherited = allowed(0);
    let first = inherited[0];
    let last = *inherited.last().unwrap();
    let mut runtime = Runtime::start_configured(
        "worker-affinity",
        1,
        |text| affinity(text, r#""auto""#),
        None,
    );
    let (old, initial) = runtime.wait_client_generation(1);
    assert_eq!(allowed(runtime.master.id()), inherited);
    pinned(initial.pid, first);

    // Slot zero remains in use. Slots one and two must take assignments zero
    // and one even while the previous generation drains a held connection.
    runtime.write_text(affinity(
        config(runtime.address, 2),
        &format!("[{last}, {first}]"),
    ));
    runtime.signal("reload");
    runtime.wait_generation(2);
    let left = runtime.wait_spawned(2);
    let right = runtime
        .children()
        .into_iter()
        .find(|&pid| pid != initial.pid && pid != left)
        .unwrap();
    pinned(left, last);
    pinned(right, first);
    pinned(initial.pid, first);

    send_signal(left, libc::SIGKILL);
    runtime.wait_reaped(left);
    let replacement = poll("replacement worker affinity", || {
        runtime.master.assert_running();
        let reply = Client::connect(runtime.address)
            .ok()?
            .request("replacement")
            .ok()?;
        (reply.generation == 2 && reply.slot == 1 && reply.pid != left).then_some(reply.pid)
    });
    pinned(replacement, last);

    // A syntactically valid but disallowed CPU must fail before replacing any
    // healthy worker. The independent check command uses the same preflight.
    runtime.write_text(affinity(
        config(runtime.address, 1),
        &format!("[{}]", last + 1),
    ));
    let (status, output) = runtime.command(&["check"]);
    assert!(
        !status.success() && output.contains("worker_cpu_affinity"),
        "{output}"
    );
    runtime.signal("reload");
    runtime.wait_log("outside the allowed CPU mask");
    runtime.wait_generation(2);
    runtime.wait_children(vec![initial.pid, right, replacement]);
    assert_eq!(allowed(runtime.master.id()), inherited);
    drop(old);
    runtime.stop();
}
