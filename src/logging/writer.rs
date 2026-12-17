//! One worker-local producer queue and writer. No thread, channel or lock is
//! constructed by the master. Only rendered, bounded records cross threads.

use super::{Level, Logger};
use std::{
    io,
    sync::{
        Weak,
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc::{SyncSender, TrySendError},
    },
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
}

impl Queue {
    pub(super) fn submit(&self, route: Route, record: String) -> io::Result<()> {
        if self.closed.load(Ordering::Acquire) {
            return Err(io::ErrorKind::BrokenPipe.into());
        }
        let Some(sender) = self.sender.upgrade() else {
            return Err(io::ErrorKind::BrokenPipe.into());
        };
        match sender.try_send((route, record)) {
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
    use crate::logging::{MAX_RECORD_BYTES, console_write, write_record};
    use std::{
        sync::{
            Arc,
            mpsc::{Receiver, RecvTimeoutError, sync_channel},
        },
        thread::{self, JoinHandle},
        time::Duration,
    };

    const QUEUE_RECORDS: usize = 1024;
    const BATCH_RECORDS: usize = 64;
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
            let (sender, receiver) = sync_channel(QUEUE_RECORDS);
            let sender = Arc::new(sender);
            let queue = Arc::new(Queue {
                sender: Arc::downgrade(&sender),
                closed: AtomicBool::new(false),
                dropped: AtomicU64::new(0),
                failed: AtomicU64::new(0),
            });
            self.queue = Some(queue.clone());
            let guard_queue = queue.clone();
            let inner = self.inner.clone();
            let (finished, done) = sync_channel(1);
            let thread = thread::Builder::new()
                .name("maia-log".into())
                .spawn(move || {
                    drain(receiver, |route, bytes| {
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

    // Coalesce consecutive records with identical routing, preserving FIFO.
    // Keep each write within Linux PIPE_BUF and never wait to fill a batch.
    fn drain(receiver: Receiver<Record>, mut write: impl FnMut(Route, &[u8])) {
        let mut bytes = Vec::with_capacity(MAX_RECORD_BYTES);
        while let Ok((mut route, first)) = receiver.recv() {
            bytes.clear();
            bytes.extend_from_slice(first.as_bytes());
            for (next, record) in receiver.try_iter().take(BATCH_RECORDS - 1) {
                if route != next || bytes.len() + record.len() > MAX_RECORD_BYTES {
                    write(route, &bytes);
                    route = next;
                    bytes.clear();
                }
                bytes.extend_from_slice(record.as_bytes());
            }
            write(route, &bytes);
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
        drain(receiver, |route, bytes| {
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
        }));
        logger.report(Level::Error, "worker", "first");
        logger.report(Level::Error, "worker", "second");
        let (route, record) = receiver.try_recv().unwrap();
        assert_eq!(route, Route::Emergency);
        assert!(record.contains("render failed"));
        assert_eq!(logger.dropped_records(), 1);
    }
}
