//! Standalone executable: a libtest worker thread must never fork the master.
//! Run with `cargo test --test timer_runtime`; the probe opens no business sockets.
//! Backlog fairness checks worker turns, not HTTP latency or an isolated coarse cascade.
#[cfg(windows)]
#[path = "common/windows.rs"]
mod windows;

#[cfg(not(any(target_os = "linux", windows)))]
fn main() {
    println!("timer_runtime: real-process tests require Linux or Windows");
}

#[cfg(any(target_os = "linux", windows))]
fn main() {
    runtime::main();
}

#[cfg(any(target_os = "linux", windows))]
mod runtime {
    use aeg_maia::module::{Module, Registry, WorkerContext};
    use aeg_maia::timer::{TimerBackend, TimerError, TimerId, TimerService};
    use std::fs::{self, OpenOptions};
    use std::io::{self, Write};
    #[cfg(target_os = "linux")]
    use std::os::unix::process::CommandExt;
    use std::path::{Path, PathBuf};
    use std::process::{Child, Command, Stdio};
    use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};
    use std::thread;
    use std::time::{Duration, Instant};

    const WAIT: Duration = Duration::from_secs(12);
    const ONCE_DELAY: Duration = Duration::from_micros(55_123);
    const RESET_DELAY: Duration = Duration::from_micros(85_321);
    const INTERVAL: Duration = Duration::from_millis(20);
    const BACKLOG: usize = 32_768;
    const CALLBACKS_PER_TURN: usize = 64;
    const SUPERVISOR_STARTUP_MS: u64 = 500;
    const SUPERVISOR_DRAIN_MS: u64 = 500;
    const SUPERVISOR_KILL_MS: u64 = 750;
    static SERIAL: AtomicU64 = AtomicU64::new(0);

    #[cfg(windows)]
    static ENTRY_THREAD: std::sync::OnceLock<u32> = std::sync::OnceLock::new();

    fn worker_thread() -> u32 {
        #[cfg(target_os = "linux")]
        {
            // SAFETY: gettid has no arguments or memory-safety preconditions.
            let tid = unsafe { libc::gettid() } as u32;
            assert_eq!(tid, std::process::id(), "expected worker main thread");
            tid
        }
        #[cfg(windows)]
        {
            // Windows assigns distinct PID and TID values. Remember the
            // executable's entry thread before the runtime creates any threads.
            // SAFETY: GetCurrentThreadId has no arguments.
            let tid = unsafe { windows_sys::Win32::System::Threading::GetCurrentThreadId() };
            assert_eq!(
                tid,
                *ENTRY_THREAD.get_or_init(|| tid),
                "expected worker main thread"
            );
            tid
        }
    }

    pub fn main() {
        #[cfg(windows)]
        worker_thread();
        let args: Vec<_> = std::env::args_os().collect();
        if args.get(1).is_some_and(|arg| {
            arg == "--timer-child"
                || arg == "--timer-fail-child"
                || arg == "--timer-budget-child"
                || arg == "--timer-supervisor-child"
                || arg == "--timer-start-block-child"
        }) {
            assert_eq!(args.len(), 3, "child requires CONFIG");
            let mut registry = Registry::new();
            // Construction is inert; every timer and capture is created after fork.
            if args[1] == "--timer-budget-child" {
                registry.register(Arc::new(BudgetProbe::default()))
            } else if args[1] == "--timer-supervisor-child"
                || args[1] == "--timer-start-block-child"
            {
                registry.register(Arc::new(SupervisorProbe {
                    block_start: args[1] == "--timer-start-block-child",
                    ..SupervisorProbe::default()
                }))
            } else {
                registry.register(Arc::new(Probe {
                    fail_start: args[1] == "--timer-fail-child",
                    ..Probe::default()
                }))
            }
            .unwrap();
            if let Err(error) = aeg_maia::run(PathBuf::from(&args[2]), registry) {
                eprintln!("timer child: {error}");
                std::process::exit(1);
            }
            return;
        }
        // SAFETY: only changes this standalone parent's orphan-reaping policy.
        #[cfg(target_os = "linux")]
        assert_eq!(
            unsafe { libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) },
            0
        );
        for backend in [TimerBackend::Wheel, TimerBackend::RbTree] {
            println!("timer_runtime: backend={}", backend_name(backend));
            timer_lifecycle(backend);
            startup_failure(backend);
            budget_fairness(backend);
            supervisor_startup_timeout(backend);
            supervisor_reload_and_kill(backend);
            supervisor_respawn(backend);
            supervisor_stop_during_respawn(backend);
        }
        println!("timer_runtime: both backends passed all worker and Master timer scenarios");
    }

    fn backend_name(backend: TimerBackend) -> &'static str {
        match backend {
            TimerBackend::Wheel => "wheel",
            TimerBackend::RbTree => "rbtree",
        }
    }

    fn audit_backend(ctx: &WorkerContext, audit: &Audit) {
        assert_eq!(
            ctx.timers.backend(),
            ctx.config.timer.backend,
            "worker timer queue must honor the configuration snapshot"
        );
        audit.record(
            "backend",
            u128::from(ctx.timers.backend() == TimerBackend::RbTree),
        );
    }

    struct Audit {
        path: PathBuf,
        release: PathBuf,
        origin: Instant,
        pid: u32,
        stopped: AtomicBool,
    }
    impl Audit {
        fn new(ctx: &WorkerContext, directory: &Path) -> Arc<Self> {
            // Windows can reuse a PID within one test. Each replacement needs
            // a distinct audit stream even when its slot and PID both match.
            let pid = std::process::id();
            Arc::new(Self {
                path: directory.join(format!(
                    "g{}-p{pid}-i{}.events",
                    ctx.generation, ctx.incarnation
                )),
                release: directory.join(format!("release-g{}", ctx.generation)),
                origin: Instant::now(),
                pid,
                stopped: AtomicBool::new(false),
            })
        }
        fn record(&self, kind: &str, value: u128) {
            let tid = worker_thread();
            assert_eq!(std::process::id(), self.pid);
            let line = format!(
                "{kind} {} {tid} {value} {}\n",
                self.origin.elapsed().as_nanos(),
                self.pid
            );
            OpenOptions::new()
                .create(true)
                .append(true)
                .open(&self.path)
                .unwrap()
                .write_all(line.as_bytes())
                .unwrap();
        }
        fn callback(&self, kind: &str, value: u128) {
            assert!(!self.stopped.load(Ordering::Acquire), "callback after stop");
            self.record(kind, value);
        }
    }

    // Capturing a service clone intentionally creates a cycle. Only the core's
    // shutdown after stop can release it; mere process exit does not run Drop.
    struct ShutdownWitness {
        timers: TimerService,
        audit: Arc<Audit>,
    }
    impl ShutdownWitness {
        fn unexpected_callback(&self) {
            panic!(
                "shutdown witness must never fire: {}",
                self.audit.path.display()
            );
        }
    }
    impl Drop for ShutdownWitness {
        fn drop(&mut self) {
            assert!(self.audit.stopped.load(Ordering::Acquire));
            assert_eq!(self.timers.len(), 0);
            assert!(matches!(
                self.timers.schedule_once(Duration::ZERO, |_| {}),
                Err(TimerError::Closed)
            ));
            self.audit.record("shutdown", 0);
        }
    }

    struct State {
        audit: Arc<Audit>,
        heartbeat: TimerId,
        drain_ready: Arc<AtomicBool>,
    }
    #[derive(Default)]
    struct Probe {
        state: Mutex<Option<State>>,
        fail_start: bool,
    }
    impl Module for Probe {
        fn name(&self) -> &str {
            "probe"
        }
        fn start(&self, ctx: &WorkerContext) -> Result<(), String> {
            let directory = std::env::current_dir().unwrap();
            let audit = Audit::new(ctx, &directory);
            audit.record("start", ctx.generation as u128);
            audit_backend(ctx, &audit);

            let once_audit = audit.clone();
            let once_timers = ctx.timers.clone();
            let once_started = Instant::now();
            ctx.timers
                .schedule_once(ONCE_DELAY, move |id| {
                    let elapsed = once_started.elapsed();
                    assert!(elapsed >= ONCE_DELAY, "one-shot fired early");
                    assert!(
                        !once_timers.contains(id),
                        "one-shot must already be removed"
                    );
                    once_audit.callback("once", elapsed.as_nanos());
                    // Reentrant scheduling, like reset/cancel below, would deadlock if
                    // the core dispatched callbacks while holding the timer lock.
                    let nested_audit = once_audit.clone();
                    once_timers
                        .schedule_once(Duration::ZERO, move |_| {
                            nested_audit.callback("nested", 0);
                        })
                        .unwrap();
                })
                .unwrap();

            let interval_audit = audit.clone();
            let interval_timers = ctx.timers.clone();
            let calls = AtomicUsize::new(0);
            let reset_started = Mutex::new(None::<Instant>);
            let interval_started = Instant::now();
            ctx.timers
                .schedule_interval(INTERVAL, move |id| {
                    let call = calls.fetch_add(1, Ordering::Relaxed) + 1;
                    interval_audit.callback("interval", call as u128);
                    assert!(interval_timers.contains(id));
                    match call {
                        1 => {
                            assert!(interval_started.elapsed() >= INTERVAL);
                            *reset_started.lock().unwrap() = Some(Instant::now());
                            assert!(interval_timers.reset(id, RESET_DELAY).unwrap());
                        }
                        2 => {
                            let elapsed = reset_started.lock().unwrap().unwrap().elapsed();
                            assert!(elapsed >= RESET_DELAY, "reset deadline fired early");
                            interval_audit.callback("reset-fired", elapsed.as_nanos());
                            assert!(
                                interval_timers.cancel(id),
                                "periodic callback can cancel itself"
                            );
                            assert!(!interval_timers.contains(id));
                            assert!(!interval_timers.cancel(id));
                        }
                        _ => panic!("self-cancelled periodic timer fired again"),
                    }
                })
                .unwrap();

            let cancelled_audit = audit.clone();
            let cancelled = ctx
                .timers
                .schedule_once(ONCE_DELAY, move |_| {
                    cancelled_audit.callback("unexpected-cancelled", 0);
                })
                .unwrap();
            assert!(ctx.timers.cancel(cancelled));
            assert!(!ctx.timers.contains(cancelled));

            let heartbeat_audit = audit.clone();
            let heartbeat = ctx
                .timers
                .schedule_interval(Duration::from_millis(25), move |_| {
                    heartbeat_audit.callback("heartbeat", 0);
                })
                .unwrap();
            let witness = ShutdownWitness {
                timers: ctx.timers.clone(),
                audit: audit.clone(),
            };
            ctx.timers
                .schedule_once(Duration::from_secs(60), move |_| {
                    witness.unexpected_callback();
                })
                .unwrap();
            *self.state.lock().unwrap() = Some(State {
                audit: audit.clone(),
                heartbeat,
                drain_ready: Arc::new(AtomicBool::new(false)),
            });
            if self.fail_start {
                audit.record("start-error", 0);
                return Err("injected timer startup failure".into());
            }
            Ok(())
        }
        fn quiesce(&self, ctx: &WorkerContext) {
            assert!(!ctx.accepting.load(Ordering::Acquire));
            let state = self.state.lock().unwrap();
            let state = state.as_ref().unwrap();
            state.audit.record("quiesce", 0);
            let audit = state.audit.clone();
            let ready = state.drain_ready.clone();
            let started = Instant::now();
            ctx.timers
                .schedule_once(ONCE_DELAY, move |_| {
                    let elapsed = started.elapsed();
                    assert!(elapsed >= ONCE_DELAY);
                    audit.callback("drain-ready", elapsed.as_nanos());
                    ready.store(true, Ordering::Release);
                })
                .unwrap();
        }
        fn is_drained(&self) -> bool {
            self.state.lock().unwrap().as_ref().is_none_or(|state| {
                state.drain_ready.load(Ordering::Acquire) && state.audit.release.exists()
            })
        }
        fn stop(&self, ctx: &WorkerContext) {
            assert!(!ctx.accepting.load(Ordering::Acquire));
            let state = self.state.lock().unwrap();
            let state = state.as_ref().unwrap();
            assert!(!state.audit.stopped.swap(true, Ordering::AcqRel));
            assert!(ctx.timers.cancel(state.heartbeat));
            assert!(!ctx.timers.contains(state.heartbeat));
            // The service remains open in stop, but shutdown must discard this
            // immediately-due callback before any further dispatch can occur.
            let audit = state.audit.clone();
            ctx.timers
                .schedule_once(Duration::ZERO, move |_| {
                    audit.callback("unexpected-after-stop", 0);
                })
                .unwrap();
            state.audit.record("stop", ctx.timers.len() as u128);
        }
    }

    struct BudgetCounters {
        calls: AtomicUsize,
        dropped: AtomicUsize,
        seen: Box<[AtomicBool]>,
    }
    struct BudgetCapture {
        counters: Arc<BudgetCounters>,
        index: usize,
    }
    impl BudgetCapture {
        fn fire(&self) {
            worker_thread();
            assert!(
                !self.counters.seen[self.index].swap(true, Ordering::Relaxed),
                "duplicate backlog callback"
            );
            self.counters.calls.fetch_add(1, Ordering::Relaxed);
        }
    }
    impl Drop for BudgetCapture {
        fn drop(&mut self) {
            self.counters.dropped.fetch_add(1, Ordering::Relaxed);
        }
    }
    struct BudgetState {
        audit: Arc<Audit>,
        counters: Arc<BudgetCounters>,
        previous: usize,
    }
    #[derive(Default)]
    struct BudgetProbe {
        state: Mutex<Option<BudgetState>>,
    }
    impl Module for BudgetProbe {
        fn name(&self) -> &str {
            "budget-probe"
        }
        fn start(&self, ctx: &WorkerContext) -> Result<(), String> {
            let directory = std::env::current_dir().unwrap();
            let audit = Audit::new(ctx, &directory);
            audit.record("start", ctx.generation as u128);
            audit_backend(ctx, &audit);
            let counters = Arc::new(BudgetCounters {
                calls: AtomicUsize::new(0),
                dropped: AtomicUsize::new(0),
                seen: (0..BACKLOG).map(|_| AtomicBool::new(false)).collect(),
            });
            // This deadline is strictly beyond origin + 1ms. With no dispatch in
            // start, the wheel cursor is still zero: all timers occupy one wheel
            // bucket, NOT READY, even if registration passes their deadline.
            let deadline = Instant::now() + Duration::from_millis(2);
            for index in 0..BACKLOG {
                let capture = BudgetCapture {
                    counters: counters.clone(),
                    index,
                };
                ctx.timers
                    .schedule_at(deadline, move |_| capture.fire())
                    .unwrap();
            }
            // Wait past the rounded deadline so the first real worker dispatch
            // sees maintenance backlog; setup speed cannot turn this into an
            // idle/future-timer test. No module hook drives dispatch itself.
            let eligible = deadline + Duration::from_millis(2);
            if let Some(remaining) = eligible.checked_duration_since(Instant::now()) {
                thread::sleep(remaining);
            }
            assert!(Instant::now() >= eligible);
            assert_eq!(counters.calls.load(Ordering::Relaxed), 0);
            assert_eq!(ctx.timers.len(), BACKLOG);
            audit.record("budget-setup", BACKLOG as u128);
            *self.state.lock().unwrap() = Some(BudgetState {
                audit,
                counters,
                previous: 0,
            });
            Ok(())
        }
        fn tick(&self, ctx: &WorkerContext) -> Result<(), String> {
            let mut state = self.state.lock().unwrap();
            let state = state.as_mut().unwrap();
            if state.previous == BACKLOG {
                return Ok(());
            }
            let calls = state.counters.calls.load(Ordering::Relaxed);
            assert!(calls >= state.previous && calls <= BACKLOG);
            assert!(
                calls - state.previous <= CALLBACKS_PER_TURN,
                "core exceeded its per-turn callback budget"
            );
            assert_eq!(state.counters.dropped.load(Ordering::Relaxed), calls);
            assert_eq!(ctx.timers.len(), BACKLOG - calls);
            state.audit.record("budget-tick", calls as u128);
            if calls < BACKLOG {
                assert_eq!(
                    ctx.timers.next_timeout(Duration::from_millis(10)),
                    Duration::ZERO,
                    "due maintenance/callback backlog must not sleep"
                );
            } else {
                assert!(
                    state
                        .counters
                        .seen
                        .iter()
                        .all(|seen| seen.load(Ordering::Relaxed)),
                    "missing backlog callback"
                );
                state.audit.record("budget-dropped", calls as u128);
                state.audit.record("budget-complete", calls as u128);
            }
            state.previous = calls;
            Ok(())
        }
        fn stop(&self, ctx: &WorkerContext) {
            let state = self.state.lock().unwrap();
            let state = state.as_ref().unwrap();
            assert!(!ctx.accepting.load(Ordering::Acquire));
            assert_eq!(state.previous, BACKLOG);
            assert_eq!(state.counters.calls.load(Ordering::Relaxed), BACKLOG);
            assert_eq!(state.counters.dropped.load(Ordering::Relaxed), BACKLOG);
            assert!(ctx.timers.is_empty());
            assert!(!state.audit.stopped.swap(true, Ordering::AcqRel));
            state.audit.record("stop", 0);
        }
    }

    // File gates keep this probe independent of timer dispatch and supervisor IPC.
    // In particular, start may block with an already-due business callback.
    #[derive(Default)]
    struct SupervisorProbe {
        state: Mutex<Option<Arc<Audit>>>,
        block_start: bool,
    }
    impl Module for SupervisorProbe {
        fn name(&self) -> &str {
            "supervisor-probe"
        }
        fn start(&self, ctx: &WorkerContext) -> Result<(), String> {
            let directory = std::env::current_dir().unwrap();
            let audit = Audit::new(ctx, &directory);
            audit.record("start", ctx.generation as u128);
            audit_backend(ctx, &audit);
            audit.record("slot", ctx.slot as u128);
            let once = audit.clone();
            ctx.timers
                .schedule_once(Duration::ZERO, move |_| once.callback("business-once", 0))
                .unwrap();
            let heartbeat = audit.clone();
            ctx.timers
                .schedule_interval(Duration::from_millis(20), move |_| {
                    heartbeat.callback("heartbeat", 0);
                })
                .unwrap();
            *self.state.lock().unwrap() = Some(audit.clone());
            let hold = directory.join(format!("hold-start-slot{}", ctx.slot));
            // Windows has no process-group SIGSTOP. Claim a one-use gate before
            // publishing "start-blocked", so the next incarnation starts freely.
            #[cfg(windows)]
            let hold = {
                let claimed = directory.join(format!("held-{}", ctx.incarnation));
                if hold.exists() {
                    fs::rename(hold, &claimed).unwrap();
                }
                claimed
            };
            if self.block_start || hold.exists() {
                audit.record("start-blocked", 0);
                while (self.block_start && !directory.join("release-start").exists())
                    || hold.exists()
                {
                    thread::sleep(Duration::from_millis(5));
                }
                audit.record("start-released", 0);
            }
            Ok(())
        }
        fn quiesce(&self, ctx: &WorkerContext) {
            assert!(!ctx.accepting.load(Ordering::Acquire));
            self.state
                .lock()
                .unwrap()
                .as_ref()
                .unwrap()
                .record("quiesce", 0);
        }
        fn is_drained(&self) -> bool {
            self.state
                .lock()
                .unwrap()
                .as_ref()
                .is_none_or(|audit| audit.release.exists())
        }
        fn stop(&self, ctx: &WorkerContext) {
            assert!(!ctx.accepting.load(Ordering::Acquire));
            let state = self.state.lock().unwrap();
            let audit = state.as_ref().unwrap();
            assert!(!audit.stopped.swap(true, Ordering::AcqRel));
            audit.record("stop", 0);
        }
    }

    struct TempDirectory(PathBuf);
    impl TempDirectory {
        fn new() -> Self {
            loop {
                let serial = SERIAL.fetch_add(1, Ordering::Relaxed);
                let path = std::env::temp_dir()
                    .join(format!("aeg-timer-runtime-{}-{serial}", std::process::id()));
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

    // Same standalone-exec/process-group/subreaper cleanup pattern as peer_runtime.
    struct ManagedChild {
        child: Child,
        #[cfg(target_os = "linux")]
        group: i32,
        log: PathBuf,
    }
    impl ManagedChild {
        fn spawn(directory: &Path, mode: &str) -> Self {
            let log = directory.join("master.log");
            let output = OpenOptions::new()
                .create(true)
                .append(true)
                .open(&log)
                .unwrap();
            let mut command = Command::new(std::env::current_exe().unwrap());
            command
                .arg(mode)
                .arg(directory.join("maia.toml"))
                .current_dir(directory)
                .stdin(Stdio::null())
                .stdout(Stdio::from(output.try_clone().unwrap()))
                .stderr(Stdio::from(output));
            #[cfg(target_os = "linux")]
            command.process_group(0);
            let child = command.spawn().unwrap();
            Self {
                #[cfg(target_os = "linux")]
                group: child.id() as i32,
                child,
                log,
            }
        }
        fn logs(&self) -> String {
            fs::read_to_string(&self.log).unwrap_or_default()
        }
        fn assert_running(&mut self) {
            assert!(
                self.child.try_wait().unwrap().is_none(),
                "master exited: {}",
                self.logs()
            );
        }
        fn wait_success(&mut self) {
            let status = poll("graceful master exit", || self.child.try_wait().unwrap());
            assert!(status.success(), "master failed: {status}: {}", self.logs());
        }
    }
    #[cfg(target_os = "linux")]
    impl Drop for ManagedChild {
        fn drop(&mut self) {
            // SAFETY: only this child's dedicated process group is signalled.
            unsafe {
                libc::kill(-self.group, libc::SIGCONT);
                libc::kill(-self.group, libc::SIGKILL);
            }
            let _ = self.child.wait();
            let deadline = Instant::now() + Duration::from_secs(2);
            loop {
                // SAFETY: reap only adopted members of that dedicated group.
                let pid =
                    unsafe { libc::waitpid(-self.group, std::ptr::null_mut(), libc::WNOHANG) };
                if pid < 0 || Instant::now() >= deadline {
                    break;
                }
                if pid == 0 {
                    thread::sleep(Duration::from_millis(10));
                }
            }
            if thread::panicking() {
                eprintln!("timer runtime child log:\n{}", self.logs());
            }
        }
    }

    #[cfg(windows)]
    impl Drop for ManagedChild {
        fn drop(&mut self) {
            crate::windows::cleanup(&mut self.child);
            if thread::panicking() {
                eprintln!("timer runtime child log:\n{}", self.logs());
            }
        }
    }

    #[cfg(target_os = "linux")]
    fn signal(pid: i32, signal: i32) {
        // SAFETY: PID belongs to this runtime's dedicated process group.
        assert_eq!(
            unsafe { libc::kill(pid, signal) },
            0,
            "signal: {}",
            io::Error::last_os_error()
        );
    }

    #[cfg(target_os = "linux")]
    fn crash_worker(pid: i32) {
        signal(pid, libc::SIGKILL);
    }
    #[cfg(windows)]
    use crate::windows::crash_worker;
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
            thread::sleep(Duration::from_millis(10));
        }
    }

    #[derive(Debug)]
    struct Event {
        kind: String,
        elapsed: u128,
        tid: u32,
        value: u128,
        pid: u32,
    }
    fn events(path: &Path) -> Vec<Event> {
        let text = fs::read_to_string(path).unwrap_or_default();
        // The parent may read concurrently with the worker appending a record.
        let complete = text.rsplit_once('\n').map_or("", |(complete, _)| complete);
        complete
            .lines()
            .map(|line| {
                let words: Vec<_> = line.split_whitespace().collect();
                assert_eq!(words.len(), 5, "malformed probe record: {line}");
                Event {
                    kind: words[0].into(),
                    elapsed: words[1].parse().unwrap(),
                    tid: words[2].parse().unwrap(),
                    value: words[3].parse().unwrap(),
                    pid: words[4].parse().unwrap(),
                }
            })
            .collect()
    }
    fn count(path: &Path, kind: &str) -> usize {
        events(path)
            .iter()
            .filter(|event| event.kind == kind)
            .count()
    }

    #[derive(Clone, Copy)]
    struct Settings {
        backend: TimerBackend,
        workers: usize,
        startup_ms: u64,
        drain_ms: u64,
        kill_ms: u64,
        retries: u32,
        backoff_ms: u64,
    }
    impl Settings {
        fn regular(backend: TimerBackend) -> Self {
            Self {
                backend,
                workers: 1,
                startup_ms: 5_000,
                drain_ms: 0,
                kill_ms: 1_000,
                retries: 0,
                backoff_ms: 80,
            }
        }
        fn supervisor(backend: TimerBackend) -> Self {
            Self {
                startup_ms: SUPERVISOR_STARTUP_MS,
                drain_ms: SUPERVISOR_DRAIN_MS,
                kill_ms: SUPERVISOR_KILL_MS,
                ..Self::regular(backend)
            }
        }
        fn write(self, directory: &Path) {
            fs::write(
                directory.join("maia.toml"),
                [
                    "[process]".into(),
                    format!("workers = {}", self.workers),
                    "pid_file = \"aeg-maia.pid\"".into(),
                    format!("startup_timeout_ms = {}", self.startup_ms),
                    format!("drain_timeout_ms = {}", self.drain_ms),
                    format!("kill_timeout_ms = {}", self.kill_ms),
                    "max_draining_generations = 2".into(),
                    "[process.restart]".into(),
                    format!("max_retries = {}", self.retries),
                    format!("backoff_ms = {}", self.backoff_ms),
                    format!("max_backoff_ms = {}", self.backoff_ms),
                    "[memory]".into(),
                    "shared_bytes = 4096".into(),
                    "[timer]".into(),
                    format!("backend = \"{}\"", backend_name(self.backend)),
                ]
                .join("\n"),
            )
            .unwrap();
        }
    }

    struct Runtime {
        // Cleanup order matters: stop/reap processes before removing their files.
        master: ManagedChild,
        directory: TempDirectory,
        settings: Settings,
    }
    impl Runtime {
        fn stop(&self) {
            #[cfg(target_os = "linux")]
            signal(self.master.group, libc::SIGQUIT);
            #[cfg(windows)]
            crate::windows::command(
                &self.directory.0,
                aeg_maia::process::Control::Stop,
                &self.master.child,
            );
        }
        fn reload(&self) {
            #[cfg(target_os = "linux")]
            signal(self.master.group, libc::SIGHUP);
            #[cfg(windows)]
            crate::windows::command(
                &self.directory.0,
                aeg_maia::process::Control::Reload,
                &self.master.child,
            );
        }
        fn start(backend: TimerBackend) -> Self {
            let mut runtime = Self::spawn(backend, false);
            runtime.wait_active(1);
            runtime
        }
        fn spawn(backend: TimerBackend, fail_start: bool) -> Self {
            Self::spawn_mode(
                backend,
                if fail_start {
                    "--timer-fail-child"
                } else {
                    "--timer-child"
                },
            )
        }
        fn spawn_mode(backend: TimerBackend, mode: &str) -> Self {
            Self::spawn_settings(mode, Settings::regular(backend))
        }
        fn spawn_settings(mode: &str, settings: Settings) -> Self {
            let directory = TempDirectory::new();
            settings.write(&directory.0);
            let master = ManagedChild::spawn(&directory.0, mode);
            Self {
                master,
                directory,
                settings,
            }
        }
        fn wait_active(&mut self, generation: u64) {
            let marker = format!("master: active generation={generation}");
            poll("all worker Activated acknowledgements", || {
                self.master.assert_running();
                self.master
                    .logs()
                    .lines()
                    .any(|line| line.contains(&marker))
                    .then_some(())
            });
        }
        fn worker_file(&mut self, generation: u64) -> PathBuf {
            let path = poll("worker timer output", || {
                self.master.assert_running();
                let paths = self.worker_files(generation);
                assert!(paths.len() <= 1, "unexpected worker respawn: {paths:?}");
                paths.into_iter().find(|path| count(path, "backend") == 1)
            });
            assert_backend(&path, self.settings.backend);
            path
        }
        fn worker_files(&self, generation: u64) -> Vec<PathBuf> {
            let prefix = format!("g{generation}-p");
            fs::read_dir(&self.directory.0)
                .unwrap()
                .map(|entry| entry.unwrap().path())
                .filter(|path| {
                    path.file_name()
                        .unwrap()
                        .to_string_lossy()
                        .starts_with(&prefix)
                        && path
                            .extension()
                            .is_some_and(|extension| extension == "events")
                })
                .collect()
        }
        fn wait_heartbeat_after(&mut self, path: &Path, elapsed: Duration) {
            let previous = count(path, "heartbeat");
            poll("fresh worker heartbeat past supervision deadline", || {
                self.master.assert_running();
                assert_live(worker_pid(path));
                let records = events(path);
                (records
                    .iter()
                    .filter(|event| event.kind == "heartbeat")
                    .count()
                    > previous
                    && records.iter().any(|event| {
                        event.kind == "heartbeat" && event.elapsed >= elapsed.as_nanos()
                    }))
                .then_some(())
            });
        }
        fn wait_count(&mut self, path: &Path, kind: &str, minimum: usize) {
            poll(kind, || {
                self.master.assert_running();
                (count(path, kind) >= minimum).then_some(())
            });
        }
        fn release(&self, generation: u64) {
            fs::write(
                self.directory.0.join(format!("release-g{generation}")),
                b"drain\n",
            )
            .unwrap();
        }
    }

    fn assert_backend(path: &Path, backend: TimerBackend) {
        let records = events(path);
        let records: Vec<_> = records
            .iter()
            .filter(|event| event.kind == "backend")
            .collect();
        assert_eq!(
            records.len(),
            1,
            "missing backend audit in {}",
            path.display()
        );
        assert_eq!(
            records[0].value,
            u128::from(backend == TimerBackend::RbTree)
        );
    }

    fn assert_complete(path: &Path, generation: u64) {
        let records = events(path);
        for kind in [
            "start",
            "once",
            "nested",
            "reset-fired",
            "quiesce",
            "drain-ready",
            "stop",
            "shutdown",
        ] {
            assert_eq!(count(path, kind), 1, "{kind}: {records:?}");
        }
        assert_eq!(count(path, "interval"), 2, "{records:?}");
        assert!(count(path, "heartbeat") >= 2);
        assert!(
            records
                .iter()
                .all(|event| !event.kind.starts_with("unexpected"))
        );
        let start = records.iter().find(|event| event.kind == "start").unwrap();
        assert_eq!(start.value, generation as u128);
        assert!(records.iter().all(|event| event.tid == start.tid));
        assert!(
            records
                .windows(2)
                .all(|pair| pair[0].elapsed <= pair[1].elapsed)
        );
        for kind in ["once", "drain-ready"] {
            assert!(
                records
                    .iter()
                    .find(|event| event.kind == kind)
                    .unwrap()
                    .value
                    >= ONCE_DELAY.as_nanos()
            );
        }
        assert!(
            records
                .iter()
                .find(|event| event.kind == "reset-fired")
                .unwrap()
                .value
                >= RESET_DELAY.as_nanos()
        );
        let quiesce = records
            .iter()
            .position(|event| event.kind == "quiesce")
            .unwrap();
        let ready = records
            .iter()
            .position(|event| event.kind == "drain-ready")
            .unwrap();
        let stop = records
            .iter()
            .position(|event| event.kind == "stop")
            .unwrap();
        assert!(quiesce < ready && ready < stop);
        assert_eq!(records[stop + 1].kind, "shutdown");
        assert_eq!(
            records.len(),
            stop + 2,
            "no callback after stop: {records:?}"
        );
    }

    fn budget_fairness(backend: TimerBackend) {
        let mut runtime = Runtime::spawn_mode(backend, "--timer-budget-child");
        runtime.wait_active(1);
        let path = runtime.worker_file(1);
        runtime.wait_count(&path, "budget-complete", 1);
        runtime.stop();
        runtime.master.wait_success();

        let records = events(&path);
        for kind in [
            "start",
            "budget-setup",
            "budget-dropped",
            "budget-complete",
            "stop",
        ] {
            assert_eq!(count(&path, kind), 1, "{kind}: {records:?}");
        }
        let mut previous = 0;
        let mut pending_ticks = 0;
        let mut progress_ticks = 0;
        for tick in records.iter().filter(|event| event.kind == "budget-tick") {
            assert!(tick.value >= previous);
            assert!(tick.value - previous <= CALLBACKS_PER_TURN as u128);
            progress_ticks += usize::from(tick.value > previous);
            pending_ticks += usize::from(tick.value < BACKLOG as u128);
            previous = tick.value;
        }
        assert_eq!(previous, BACKLOG as u128);
        assert!(progress_ticks >= BACKLOG.div_ceil(CALLBACKS_PER_TURN));
        assert!(pending_ticks >= BACKLOG.div_ceil(CALLBACKS_PER_TURN) - 1);
        for kind in ["budget-setup", "budget-dropped", "budget-complete"] {
            assert_eq!(
                records
                    .iter()
                    .find(|event| event.kind == kind)
                    .unwrap()
                    .value,
                BACKLOG as u128
            );
        }
        assert!(records.iter().all(|event| event.tid == records[0].tid));
        assert_eq!(records.last().unwrap().kind, "stop");
        // Public observations establish business turns during initially non-READY
        // maintenance and callback backlog, not the exact per-turn node count or
        // fairness throughout an isolated coarse-bucket descent. No timing ceiling.
        println!(
            "timer_runtime: {BACKLOG} initially non-READY timers, {pending_ticks} backlog ticks, {progress_ticks} callback-progress ticks; <=64 callbacks/turn, exact callbacks/capture drops"
        );
    }

    fn startup_failure(backend: TimerBackend) {
        let mut runtime = Runtime::spawn(backend, true);
        let status = poll("startup-failure master exit", || {
            runtime.master.child.try_wait().unwrap()
        });
        assert_eq!(status.code(), Some(1), "{}", runtime.master.logs());
        assert!(
            runtime
                .master
                .logs()
                .contains("initial worker generation failed")
        );
        let paths: Vec<_> = fs::read_dir(&runtime.directory.0)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| {
                path.extension()
                    .is_some_and(|extension| extension == "events")
            })
            .collect();
        assert_eq!(paths.len(), 1, "startup must create exactly one worker");
        assert_backend(&paths[0], backend);
        let records = events(&paths[0]);
        let kinds: Vec<_> = records.iter().map(|event| event.kind.as_str()).collect();
        assert_eq!(
            kinds,
            ["start", "backend", "start-error", "stop", "shutdown"],
            "no startup-failure callback: {records:?}"
        );
        println!(
            "timer_runtime: start failure runs stop then shutdown, drops captures without callbacks"
        );
    }

    fn worker_pid(path: &Path) -> i32 {
        events(path)
            .iter()
            .find(|event| event.kind == "start")
            .unwrap()
            .pid as i32
    }

    #[cfg(target_os = "linux")]
    fn process_status(pid: i32) -> Option<String> {
        match fs::read_to_string(format!("/proc/{pid}/status")) {
            Ok(status) => Some(status),
            // The worker can be reaped between opening and reading procfs.
            Err(error)
                if error.kind() == io::ErrorKind::NotFound
                    || error.raw_os_error() == Some(libc::ESRCH) =>
            {
                None
            }
            Err(error) => panic!("read worker {pid} status: {error}"),
        }
    }

    #[cfg(target_os = "linux")]
    fn is_stopped(status: &str) -> bool {
        status.lines().any(|line| {
            line.strip_prefix("State:")
                .is_some_and(|state| state.trim_start().starts_with('T'))
        })
    }

    #[cfg(target_os = "linux")]
    fn assert_live(pid: i32) {
        let status = process_status(pid).unwrap_or_else(|| panic!("worker {pid} disappeared"));
        assert!(
            !status.lines().any(|line| {
                line.strip_prefix("State:")
                    .is_some_and(|state| state.trim_start().starts_with('Z'))
            }),
            "worker {pid} is a zombie: {status}"
        );
        // SAFETY: signal zero only queries existence/permission for this worker.
        assert_eq!(unsafe { libc::kill(pid, 0) }, 0);
    }

    #[cfg(target_os = "linux")]
    fn wait_reaped(pid: i32) {
        // A zombie retains /proc and answers kill(0); require actual Master reap.
        poll("worker exit and reap, not merely a zombie", || {
            if process_status(pid).is_some() {
                return None;
            }
            // SAFETY: signal zero cannot affect a process.
            assert_eq!(unsafe { libc::kill(pid, 0) }, -1);
            assert_eq!(io::Error::last_os_error().raw_os_error(), Some(libc::ESRCH));
            Some(())
        });
    }

    #[cfg(windows)]
    fn assert_live(pid: i32) {
        assert!(aeg_maia::process::is_alive(pid), "worker {pid} disappeared");
    }

    #[cfg(windows)]
    fn wait_reaped(pid: i32) {
        poll("worker process exit", || {
            (!aeg_maia::process::is_alive(pid)).then_some(())
        });
    }

    fn supervisor_startup_timeout(backend: TimerBackend) {
        let mut runtime =
            Runtime::spawn_settings("--timer-start-block-child", Settings::supervisor(backend));
        let status = poll("Master timeout of blocked initial start", || {
            runtime.master.child.try_wait().unwrap()
        });
        assert_eq!(status.code(), Some(1), "{}", runtime.master.logs());
        let paths = runtime.worker_files(1);
        assert_eq!(
            paths.len(),
            1,
            "startup timeout must not respawn: {paths:?}"
        );
        let path = &paths[0];
        assert_backend(path, backend);
        assert_eq!(count(path, "start-blocked"), 1);
        for kind in ["business-once", "heartbeat", "start-released", "stop"] {
            assert_eq!(
                count(path, kind),
                0,
                "blocked start dispatched {kind}: {:?}",
                events(path)
            );
        }
        assert!(!runtime.directory.0.join("release-start").exists());
        wait_reaped(worker_pid(path));
        assert!(
            runtime
                .master
                .logs()
                .contains("initial worker generation failed")
        );
        println!(
            "timer_runtime: Master startup timeout reaped blocked worker; due business callback never dispatched"
        );
    }

    fn supervisor_reload_and_kill(backend: TimerBackend) {
        let mut runtime =
            Runtime::spawn_settings("--timer-supervisor-child", Settings::supervisor(backend));
        runtime.wait_active(1);
        let old = runtime.worker_file(1);
        runtime.wait_count(&old, "heartbeat", 2);
        let old_pid = worker_pid(&old);

        let other = if backend == TimerBackend::Wheel {
            TimerBackend::RbTree
        } else {
            TimerBackend::Wheel
        };
        Settings {
            backend: other,
            ..runtime.settings
        }
        .write(&runtime.directory.0);
        const REJECTED: &str =
            "master: reload rejected: timer.backend is immutable until master restart";
        let previous_rejections = runtime.master.logs().matches(REJECTED).count();
        runtime.reload();
        poll("backend-changing reload rejection", || {
            runtime.master.assert_running();
            (runtime.master.logs().matches(REJECTED).count() > previous_rejections).then_some(())
        });
        let old_beats = count(&old, "heartbeat");
        runtime.wait_count(&old, "heartbeat", old_beats + 3);
        assert_live(old_pid);
        assert_eq!(
            count(&old, "quiesce"),
            0,
            "rejected reload drained the active worker"
        );
        assert!(
            runtime.worker_files(2).is_empty(),
            "rejected reload forked a candidate"
        );

        runtime.settings.write(&runtime.directory.0);
        runtime.reload();
        runtime.wait_active(2);
        let new = runtime.worker_file(2);
        runtime.wait_count(&old, "quiesce", 1);
        assert_eq!(
            count(&old, "stop"),
            0,
            "unreleased old generation did not refuse drain"
        );
        // Stop only the old worker after the drain handshake. TERM must queue in
        // the kernel, then the Master must use hard KILL without our resuming it.
        let new_beats = count(&new, "heartbeat");
        #[cfg(target_os = "linux")]
        {
            signal(old_pid, libc::SIGSTOP);
            poll("old worker SIGSTOP delivery", || {
                runtime.master.assert_running();
                let status = process_status(old_pid).expect("old worker exited before SIGSTOP");
                is_stopped(&status).then_some(())
            });
            poll("Master TERM queued after drain deadline", || {
                runtime.master.assert_running();
                let status = process_status(old_pid)
                    .expect("old worker killed before observable TERM stage");
                assert!(
                    is_stopped(&status),
                    "old worker unexpectedly resumed: {status}"
                );
                let mask = |name: &str| {
                    status
                        .lines()
                        .find_map(|line| line.strip_prefix(name))
                        .map(|value| u64::from_str_radix(value.trim(), 16).unwrap())
                        .unwrap()
                };
                ((mask("SigPnd:") | mask("ShdPnd:")) & (1_u64 << (libc::SIGTERM - 1)) != 0)
                    .then_some(())
            });
        }
        runtime.wait_count(&new, "heartbeat", new_beats + 2);
        #[cfg(target_os = "linux")]
        let old_snapshot = fs::read(&old).unwrap();
        wait_reaped(old_pid);
        assert_eq!(
            count(&old, "stop"),
            0,
            "stopped worker ran graceful stop rather than hard KILL"
        );
        #[cfg(target_os = "linux")]
        assert_eq!(fs::read(&old).unwrap(), old_snapshot);
        // Windows forcibly terminates the unreleased worker at the drain deadline.
        #[cfg(windows)]
        assert!(runtime.master.logs().contains("master: terminate slot="));
        runtime.wait_heartbeat_after(
            &new,
            Duration::from_millis(SUPERVISOR_STARTUP_MS + SUPERVISOR_DRAIN_MS + SUPERVISOR_KILL_MS),
        );
        assert_live(worker_pid(&new));
        assert_eq!(count(&new, "quiesce"), 0);
        runtime.release(2);
        runtime.stop();
        runtime.master.wait_success();
        assert_eq!(count(&new, "stop"), 1);
        wait_reaped(worker_pid(&new));
        println!(
            "timer_runtime: backend-changing reload rejected with live heartbeats; same-backend reload reaped an undrained worker, new generation survived"
        );
    }

    fn replacement_workers(
        runtime: &mut Runtime,
        retired: &[PathBuf],
        marker: &str,
    ) -> Vec<PathBuf> {
        let mut paths = poll("one replacement incarnation per worker slot", || {
            runtime.master.assert_running();
            let paths: Vec<_> = runtime
                .worker_files(1)
                .into_iter()
                .filter(|path| {
                    !retired.contains(path) && count(path, marker) >= 1 && count(path, "slot") == 1
                })
                .collect();
            assert!(
                paths.len() <= runtime.settings.workers,
                "extra incarnations: {paths:?}"
            );
            (paths.len() == runtime.settings.workers).then_some(paths)
        });
        paths.sort_by_key(|path| {
            events(path)
                .iter()
                .find(|event| event.kind == "slot")
                .unwrap()
                .value
        });
        for (slot, path) in paths.iter().enumerate() {
            assert_eq!(
                events(path)
                    .iter()
                    .find(|event| event.kind == "slot")
                    .unwrap()
                    .value,
                slot as u128
            );
            assert_backend(path, runtime.settings.backend);
            assert_live(worker_pid(path));
        }
        paths
    }

    fn supervisor_stop_during_respawn(backend: TimerBackend) {
        let mut runtime = Runtime::spawn_settings(
            "--timer-supervisor-child",
            Settings {
                startup_ms: 1_000,
                retries: 2,
                drain_ms: 0,
                ..Settings::regular(backend)
            },
        );
        runtime.wait_active(1);
        let initial = runtime.worker_file(1);
        fs::write(runtime.directory.0.join("hold-start-slot0"), b"hold").unwrap();
        crash_worker(worker_pid(&initial));
        let blocked = replacement_workers(&mut runtime, &[initial], "start-blocked");
        runtime.stop();
        runtime.master.wait_success();
        wait_reaped(worker_pid(&blocked[0]));
        assert_eq!(count(&blocked[0], "heartbeat"), 0);
        assert_eq!(runtime.worker_files(1).len(), 2);
        println!(
            "timer_runtime: stop retained the blocked replacement's startup deadline with unlimited drain"
        );
    }

    fn supervisor_respawn(backend: TimerBackend) {
        const WORKERS: usize = 4;
        let mut runtime = Runtime::spawn_settings(
            "--timer-supervisor-child",
            Settings {
                workers: WORKERS,
                retries: 8,
                ..Settings::supervisor(backend)
            },
        );
        runtime.wait_active(1);
        let mut retired = Vec::new();
        let mut active = replacement_workers(&mut runtime, &retired, "heartbeat");
        for slot in 0..WORKERS {
            fs::write(
                runtime.directory.0.join(format!("hold-start-slot{slot}")),
                b"hold\n",
            )
            .unwrap();
        }
        let backoff_started = Instant::now();
        for path in &active {
            crash_worker(worker_pid(path));
        }
        retired.append(&mut active);
        let mut blocked = replacement_workers(&mut runtime, &retired, "start-blocked");
        assert!(backoff_started.elapsed() >= Duration::from_millis(runtime.settings.backoff_ms));
        for path in &retired {
            wait_reaped(worker_pid(path));
        }
        for path in &blocked {
            assert_eq!(count(path, "heartbeat"), 0);
            assert_eq!(count(path, "business-once"), 0);
        }
        // Keep the Master stopped only across this exact gate transition: it
        // cannot fork another replacement until every hold file is removed.
        #[cfg(target_os = "linux")]
        signal(runtime.master.group, libc::SIGSTOP);
        #[cfg(target_os = "linux")]
        poll(
            "Master stopped for deterministic respawn gate transition",
            || is_stopped(&process_status(runtime.master.group).unwrap()).then_some(()),
        );
        for path in &blocked {
            crash_worker(worker_pid(path));
        }
        #[cfg(target_os = "linux")]
        for slot in 0..WORKERS {
            fs::remove_file(runtime.directory.0.join(format!("hold-start-slot{slot}"))).unwrap();
        }
        retired.append(&mut blocked);
        #[cfg(target_os = "linux")]
        signal(runtime.master.group, libc::SIGCONT);
        active = replacement_workers(&mut runtime, &retired, "heartbeat");
        for path in &retired {
            wait_reaped(worker_pid(path));
        }
        // A complete startup window after the NEW start also crosses every old
        // incarnation's canceled startup deadline, without a blind long sleep.
        for path in &active {
            runtime.wait_heartbeat_after(path, Duration::from_millis(SUPERVISOR_STARTUP_MS + 150));
        }
        for path in &active {
            crash_worker(worker_pid(path));
        }
        retired.append(&mut active);
        active = replacement_workers(&mut runtime, &retired, "heartbeat");
        for path in &retired {
            wait_reaped(worker_pid(path));
        }
        for path in &active {
            runtime.wait_heartbeat_after(path, Duration::from_millis(SUPERVISOR_STARTUP_MS + 150));
        }
        assert_eq!(
            runtime.worker_files(1).len(),
            WORKERS * 4,
            "unexpected timeout or extra respawn"
        );
        runtime.release(1);
        runtime.stop();
        runtime.master.wait_success();
        for path in &active {
            assert_eq!(count(path, "stop"), 1);
            wait_reaped(worker_pid(path));
        }
        println!(
            "timer_runtime: {WORKERS} slots x 3 crash/backoff replacements, including killed blocked starts; new incarnations survive stale startup deadlines and are reaped"
        );
    }

    fn timer_lifecycle(backend: TimerBackend) {
        let mut runtime = Runtime::start(backend);
        let old = runtime.worker_file(1);
        runtime.wait_count(&old, "reset-fired", 1);
        runtime.wait_count(&old, "nested", 1);
        println!(
            "timer_runtime: start once, nested schedule, periodic reset/self-cancel on main thread"
        );

        runtime.reload();
        runtime.wait_active(2);
        let new = runtime.worker_file(2);
        runtime.wait_count(&old, "drain-ready", 1);
        runtime.wait_count(&new, "reset-fired", 1);
        runtime.wait_count(&new, "nested", 1);
        assert_eq!(
            count(&old, "stop"),
            0,
            "old worker must remain draining behind gate"
        );
        let old_beats = count(&old, "heartbeat");
        let new_beats = count(&new, "heartbeat");
        runtime.wait_count(&old, "heartbeat", old_beats + 2);
        runtime.wait_count(&new, "heartbeat", new_beats + 2);
        assert_eq!(count(&new, "quiesce"), 0);
        assert_ne!(events(&old)[0].tid, events(&new)[0].tid);
        println!(
            "timer_runtime: old QUIT drain timer and both generations' independent heartbeats"
        );

        runtime.release(1);
        runtime.wait_count(&old, "shutdown", 1);
        let old_snapshot = fs::read(&old).unwrap();
        let new_beats = count(&new, "heartbeat");
        // Advance the live generation rather than relying on an unbounded sleep.
        runtime.wait_count(&new, "heartbeat", new_beats + 3);
        assert_eq!(
            fs::read(&old).unwrap(),
            old_snapshot,
            "old service ran after stop"
        );
        assert_complete(&old, 1);
        println!(
            "timer_runtime: old stop cancels interval; core shutdown releases captures, new timers continue"
        );

        runtime.stop();
        runtime.wait_count(&new, "drain-ready", 1);
        assert_eq!(count(&new, "stop"), 0);
        runtime.release(2);
        runtime.master.wait_success();
        assert_complete(&new, 2);
        assert_eq!(fs::read(&old).unwrap(), old_snapshot);
        println!(
            "timer_runtime: graceful QUIT waits for timer-assisted drain, no callbacks after stop"
        );
    }
}
