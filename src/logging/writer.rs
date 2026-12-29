//! One producer queue and writer per worker, created after fork. Only
//! rendered, bounded records cross threads through this queue.

use super::{Level, Logger};
use std::{
    io,
    sync::{
        Condvar, Mutex, Weak,
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc::{SyncSender, TrySendError},
    },
    time::{Duration, Instant},
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Route {
    Level(Level),
    #[cfg(any(target_os = "linux", windows, test))]
    Emergency,
}

type Record = (Route, String);

#[derive(Debug)]
pub(super) struct Queue {
    // Producers hold transient strong references while submitting. They must
    // not let other producers extend the channel lifetime during shutdown.
    sender: Weak<SyncSender<Record>>,
    closed: AtomicBool,
    dropped: AtomicU64,
    failed: AtomicU64,
    wait: Option<CapacityWait>,
}

// The optional slow path is used only when try_send reports Full. A timed
// out sink must not charge every subsequent record a fresh timeout while
// the writer makes no progress.
#[derive(Debug, Default)]
struct WaitState {
    producers: usize,
    timed_out: bool,
}

#[derive(Debug)]
struct CapacityWait {
    timeout: Duration,
    interested: AtomicBool,
    state: Mutex<WaitState>,
    ready: Condvar,
}

impl CapacityWait {
    #[cfg(any(target_os = "linux", windows, test))]
    fn new(ms: u64) -> Option<Self> {
        (ms != 0).then(|| Self {
            timeout: Duration::from_millis(ms),
            interested: AtomicBool::new(false),
            state: Mutex::default(),
            ready: Condvar::new(),
        })
    }

    fn retry(
        &self,
        sender: &SyncSender<Record>,
        mut record: Record,
        closed: &AtomicBool,
    ) -> Result<(), TrySendError<Record>> {
        let deadline = Instant::now() + self.timeout;
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.producers += 1;
        self.interested.store(true, Ordering::Release);
        let result = loop {
            if closed.load(Ordering::Acquire) {
                break Err(TrySendError::Disconnected(record));
            }
            // Recheck after registering, including on timeout: the writer
            // may have dequeued a batch just before registration.
            match sender.try_send(record) {
                Err(TrySendError::Full(item)) => record = item,
                other => break other,
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() || state.timed_out {
                state.timed_out = true;
                break Err(TrySendError::Full(record));
            }
            state = self
                .ready
                .wait_timeout(state, remaining)
                .unwrap_or_else(|e| e.into_inner())
                .0;
        };
        state.producers -= 1;
        // Leave the flag set after timeout so progress clears the latch.
        self.interested
            .store(state.producers != 0 || state.timed_out, Ordering::Release);
        result
    }

    #[cfg(any(target_os = "linux", windows, test))]
    fn notify(&self) {
        if self.interested.load(Ordering::Acquire) {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            state.timed_out = false;
            self.interested
                .store(state.producers != 0, Ordering::Release);
            self.ready.notify_all();
        }
    }
}

impl Queue {
    pub(super) fn submit(&self, route: Route, record: String) -> io::Result<()> {
        if self.closed.load(Ordering::Acquire) {
            return Err(io::ErrorKind::BrokenPipe.into());
        }
        let Some(sender) = self.sender.upgrade() else {
            return Err(io::ErrorKind::BrokenPipe.into());
        };
        let result = match sender.try_send((route, record)) {
            Err(TrySendError::Full(record)) if matches!(route, Route::Level(_)) => {
                match &self.wait {
                    Some(wait) => wait.retry(&sender, record, &self.closed),
                    None => Err(TrySendError::Full(record)),
                }
            }
            other => other,
        };
        match result {
            Ok(()) => Ok(()),
            Err(TrySendError::Full(_)) => {
                self.dropped.fetch_add(1, Ordering::Relaxed);
                Err(io::ErrorKind::WouldBlock.into())
            }
            Err(TrySendError::Disconnected(_)) => Err(io::ErrorKind::BrokenPipe.into()),
        }
    }
}

impl Logger {
    /// Records dropped because the worker queue was full, across all clones.
    pub fn dropped_records(&self) -> u64 {
        self.queue
            .as_ref()
            .map_or(0, |q| q.dropped.load(Ordering::Relaxed))
    }

    /// Worker batches where at least one sink failed. Standalone loggers
    /// return write errors directly and always report zero here.
    pub fn failed_batches(&self) -> u64 {
        self.queue
            .as_ref()
            .map_or(0, |q| q.failed.load(Ordering::Relaxed))
    }
}

#[cfg(any(target_os = "linux", windows, test))]
mod runtime {
    use super::*;
    use crate::logging::{MAX_RECORD_BYTES, Sink, console_write, write_record};
    use std::{
        sync::{
            Arc,
            mpsc::{Receiver, RecvTimeoutError, sync_channel},
        },
        thread::{self, JoinHandle},
        time::Duration,
    };

    const FILE_BATCH_RECORDS: usize = 1024;
    const CONSOLE_BATCH_RECORDS: usize = 64;
    const FILE_BATCH_BYTES: usize = 64 * 1024;
    const DRAIN_TIMEOUT: Duration = Duration::from_secs(1);

    pub(crate) struct WorkerWriter {
        sender: Option<Arc<SyncSender<Record>>>,
        queue: Arc<Queue>,
        done: Receiver<()>,
        thread: Option<JoinHandle<()>>,
    }

    impl WorkerWriter {
        fn close(&mut self) {
            self.queue.closed.store(true, Ordering::Release);
            if let Some(wait) = &self.queue.wait {
                wait.notify();
            }
            drop(self.sender.take());
        }
    }

    impl Drop for WorkerWriter {
        fn drop(&mut self) {
            self.close();
            // Drain and join before the worker exits. A wedged console or
            // disk must not keep a retiring worker alive.
            if !matches!(
                self.done.recv_timeout(DRAIN_TIMEOUT),
                Err(RecvTimeoutError::Timeout)
            ) {
                let _ = self.thread.take().unwrap().join();
            }
        }
    }

    impl Logger {
        pub(crate) fn with_worker_writer(mut self) -> io::Result<(Self, Option<WorkerWriter>)> {
            if self.inner.routes.iter().all(Vec::is_empty) {
                return Ok((self, None));
            }
            let (sender, receiver) = sync_channel(self.inner.worker_queue_records);
            let sender = Arc::new(sender);
            let queue = Arc::new(Queue {
                sender: Arc::downgrade(&sender),
                closed: AtomicBool::new(false),
                dropped: AtomicU64::new(0),
                failed: AtomicU64::new(0),
                wait: CapacityWait::new(self.inner.worker_queue_wait_ms),
            });
            self.queue = Some(queue.clone());
            let guard_queue = queue.clone();
            let inner = self.inner.clone();
            let (finished, done) = sync_channel(1);
            let thread = thread::Builder::new()
                .name("maia-log".into())
                .spawn(move || {
                    drain(receiver, &inner.routes, |route, bytes| {
                        // The batch has already left the queue. Wake blocked
                        // submitters before potentially slow disk I/O.
                        if let Some(wait) = &queue.wait {
                            wait.notify();
                        }
                        let result = match route {
                            Route::Level(level) => inner.write(level, bytes),
                            Route::Emergency => write_record(bytes, console_write),
                        };
                        if let Err(error) = result {
                            // Report the first failure from the writer, never via
                            // another queue entry or on the event loop.
                            if queue.failed.fetch_add(1, Ordering::Relaxed) == 0
                                && route != Route::Emergency
                            {
                                let warning = format!(
                                    "maia logging emergency: worker {}: {error}\n",
                                    std::process::id()
                                );
                                let _ = write_record(warning.as_bytes(), console_write);
                            }
                        }
                    });
                    // A blocked stderr must not stall producers or live file
                    // writes. Report only after admission closes and we drain.
                    report_overflow(queue.dropped.load(Ordering::Relaxed), console_write);
                    let _ = finished.send(());
                })?;
            Ok((
                self,
                Some(WorkerWriter {
                    sender: Some(sender),
                    queue: guard_queue,
                    done,
                    thread: Some(thread),
                }),
            ))
        }
    }

    fn report_overflow(dropped: u64, write: impl FnMut(&[u8]) -> io::Result<usize>) {
        if dropped != 0 {
            let warning = format!(
                "maia logging warning: worker {} dropped {dropped} (log queue full)\n",
                std::process::id()
            );
            let _ = write_record(warning.as_bytes(), write);
        }
    }

    #[test]
    fn full_queue_waits_for_dequeue_and_recovers_after_a_timeout() {
        let (sender, receiver) = sync_channel(1);
        let closed = AtomicBool::new(false);
        let route = Route::Level(Level::Info);
        sender.send((route, "first".into())).unwrap();
        let wait = CapacityWait::new(5).unwrap();
        assert!(matches!(
            wait.retry(&sender, (route, "full".into()), &closed),
            Err(TrySendError::Full(_))
        ));
        assert!(wait.state.lock().unwrap().timed_out);
        assert_eq!(receiver.recv().unwrap().1, "first");
        wait.notify();
        assert!(!wait.state.lock().unwrap().timed_out);

        let wait = CapacityWait::new(1000).unwrap();
        sender.send((route, "second".into())).unwrap();
        thread::scope(|scope| {
            let writer = scope.spawn(|| {
                let start = Instant::now();
                while !wait.interested.load(Ordering::Acquire) {
                    assert!(start.elapsed() < Duration::from_secs(2));
                    thread::yield_now();
                }
                wait.notify();
            });
            // A spurious wake alone must not consume a record or permit
            // admission to a still-full queue. Closing wakes all waiters.
            let producer = scope.spawn(|| wait.retry(&sender, (route, "third".into()), &closed));
            writer.join().unwrap();
            assert_eq!(receiver.recv().unwrap().1, "second");
            wait.notify();
            producer.join().unwrap().unwrap();
        });
        assert_eq!(receiver.recv().unwrap().1, "third");
        assert!(!wait.interested.load(Ordering::Acquire));
    }

    #[test]
    fn retained_producer_cannot_keep_admission_open_while_draining() {
        let (logger, writer) = Logger::default().with_worker_writer().unwrap();
        let mut writer = writer.unwrap();
        // Model a producer preempted after upgrading the weak sender. Closing
        // must reject other clones before that producer resumes.
        let in_flight = logger.queue.as_ref().unwrap().sender.upgrade().unwrap();
        writer.close();
        assert_eq!(
            logger.clone().info("test", "late").unwrap_err().kind(),
            io::ErrorKind::BrokenPipe
        );
        drop(in_flight);
    }

    // Only regular files may exceed Linux PIPE_BUF. A mixed route writes
    // the same bytes to every sink and must keep the console limit.
    fn drain(
        receiver: Receiver<Record>,
        routes: &[Vec<Sink>; 5],
        mut write: impl FnMut(Route, &[u8]),
    ) {
        let files_only = routes.each_ref().map(|sinks| {
            !sinks.is_empty() && sinks.iter().all(|sink| matches!(sink, Sink::File(_)))
        });
        let mut bytes = Vec::with_capacity(MAX_RECORD_BYTES);
        let mut pending = None;
        while let Some((route, first)) = pending.take().or_else(|| receiver.recv().ok()) {
            let (max_bytes, max_records) = match route {
                Route::Level(level) if files_only[level.index()] => {
                    (FILE_BATCH_BYTES, FILE_BATCH_RECORDS)
                }
                _ => (MAX_RECORD_BYTES, CONSOLE_BATCH_RECORDS),
            };
            // Borrow a lone record directly. Never wait for a second one.
            bytes.clear();
            let mut batch = first.as_bytes();
            for (next, record) in receiver.try_iter().take(max_records - 1) {
                if route != next || batch.len() + record.len() > max_bytes {
                    pending = Some((next, record));
                    break;
                }
                if bytes.is_empty() {
                    bytes.extend_from_slice(first.as_bytes());
                }
                bytes.extend_from_slice(record.as_bytes());
                batch = &bytes;
                if batch.len() == max_bytes {
                    break;
                }
            }
            write(route, batch);
        }
    }

    #[test]
    fn batching_preserves_order_and_never_splits_or_oversizes_records() {
        let (sender, receiver) = sync_channel(8);
        let huge = format!("{}\n", "x".repeat(MAX_RECORD_BYTES - 1));
        for record in [
            (Level::Info, "one\n".into()),
            (Level::Info, "two\n".into()),
            (Level::Warn, "three\n".into()),
            (Level::Info, huge.clone()),
            (Level::Info, "four\n".into()),
        ] {
            sender.send((Route::Level(record.0), record.1)).unwrap();
        }
        drop(sender);
        let mut writes = Vec::new();
        drain(receiver, &Logger::default().inner.routes, |route, bytes| {
            let Route::Level(level) = route else {
                panic!("unexpected emergency record")
            };
            writes.push((level, String::from_utf8(bytes.to_vec()).unwrap()));
        });
        assert_eq!(
            writes,
            [
                (Level::Info, "one\ntwo\n".into()),
                (Level::Warn, "three\n".into()),
                (Level::Info, huge),
                (Level::Info, "four\n".into()),
            ]
        );
    }

    #[test]
    fn file_backlog_batches_by_level_without_enlarging_console_or_emergency_writes() {
        let mut routes: [Vec<Sink>; 5] = Default::default();
        routes[Level::Info.index()] = vec![Sink::File(0)];
        routes[Level::Debug.index()] = vec![Sink::File(0), Sink::File(1)];
        routes[Level::Warn.index()] = vec![Sink::File(0), Sink::Console];
        routes[Level::Error.index()] = vec![Sink::Console];

        let info = Route::Level(Level::Info);
        let debug = Route::Level(Level::Debug);
        let mixed = Route::Level(Level::Warn);
        let console = Route::Level(Level::Error);
        let (sender, receiver) = sync_channel(FILE_BATCH_RECORDS);
        let mut expected = String::new();
        for (route, count, size) in [
            (info, 257, 256),
            (debug, 2, 4096),
            (mixed, 2, 4096),
            (console, 2, 4096),
            (Route::Emergency, 2, 4096),
            (info, 17, 4095),
            (console, 65, 8),
        ] {
            for i in 0..count {
                let line = format!("{i:0width$}\n", width = size - 1);
                expected.push_str(&line);
                sender.try_send((route, line)).unwrap();
            }
        }
        drop(sender);
        let mut actual = Vec::new();
        let mut writes = Vec::new();
        drain(receiver, &routes, |route, bytes| {
            actual.extend_from_slice(bytes);
            writes.push((route, bytes.len()));
        });
        assert_eq!(actual, expected.as_bytes());
        assert_eq!(
            writes,
            [
                (info, 65536),
                (info, 256),
                (debug, 8192),
                (mixed, 4096),
                (mixed, 4096),
                (console, 4096),
                (console, 4096),
                (Route::Emergency, 4096),
                (Route::Emergency, 4096),
                (info, 16 * 4095),
                (info, 4095),
                (console, 64 * 8),
                (console, 8),
            ]
        );
    }

    #[test]
    fn overflow_summary_is_silent_for_zero_and_reports_the_total_once() {
        let mut warnings = Vec::new();
        for total in [0, 1234] {
            report_overflow(total, |bytes| {
                warnings.push(String::from_utf8(bytes.to_vec()).unwrap());
                Ok(bytes.len())
            });
        }
        assert_eq!(warnings.len(), 1);
        assert!(warnings[0].contains("dropped 1234"));
        assert!(warnings[0].contains("queue full"));
    }

    #[test]
    fn failed_provider_queues_emergency_and_never_falls_back_on_overflow() {
        use crate::{logging::LogConfig, variables::RegistryBuilder};
        let mut vars = RegistryBuilder::new();
        vars.register("broken", |_| Err("render failed".into()))
            .unwrap();
        let mut logger = Logger::open_with_variables(
            &LogConfig {
                format: "{broken}".into(),
                ..LogConfig::default()
            },
            vars.build(),
        )
        .unwrap();
        let (sender, receiver) = sync_channel(1);
        let sender = Arc::new(sender);
        logger.queue = Some(Arc::new(Queue {
            sender: Arc::downgrade(&sender),
            closed: AtomicBool::new(false),
            dropped: AtomicU64::new(0),
            failed: AtomicU64::new(0),
            wait: None,
        }));
        logger.report(Level::Error, "worker", "first");
        logger.report(Level::Error, "worker", "second");
        let (route, record) = receiver.try_recv().unwrap();
        assert_eq!(route, Route::Emergency);
        assert!(record.contains("render failed"));
        assert_eq!(logger.dropped_records(), 1);
    }
}
