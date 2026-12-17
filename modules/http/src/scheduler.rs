//! Worker-private HTTP scheduling. Network notifications, timers and budget
//! continuations all enqueue the same non-reused connection ID.
use crate::{AccessLog, CONNECTIONS_PER_TICK, Handler, HttpConfig, request_id, v1};
use aeg_maia::timer::{TimerError, TimerId, TimerService};
use std::collections::{HashMap, VecDeque};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};
use std::task::Wake;
use std::time::Instant;

type Ready = Arc<Mutex<VecDeque<u64>>>;

struct Signal {
    id: u64,
    queued: AtomicBool,
    ready: Ready,
}

impl Wake for Signal {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        if !self.queued.swap(true, Ordering::AcqRel) {
            self.ready
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .push_back(self.id);
        }
    }
}

struct Entry {
    connection: v1::Connection,
    signal: Arc<Signal>,
    timer: Option<TimerId>,
}

impl Entry {
    fn arm(&mut self, timers: &TimerService, deadline: Option<Instant>) -> Result<(), TimerError> {
        let Some(deadline) = deadline else {
            self.cancel(timers);
            return Ok(());
        };
        if let Some(id) = self.timer {
            if timers.reset_at(id, deadline)? {
                return Ok(());
            }
        }
        // A one-shot timer that fired before this turn must be replaced.
        let signal = self.signal.clone();
        self.timer = Some(timers.schedule_at(deadline, move |_| signal.wake_by_ref())?);
        Ok(())
    }

    fn cancel(&mut self, timers: &TimerService) {
        if let Some(id) = self.timer.take() {
            timers.cancel(id);
        }
    }
}

pub(super) struct Scheduler {
    timers: TimerService,
    ready: Ready,
    entries: HashMap<u64, Entry>,
    next_id: u64,
}

impl Scheduler {
    pub(super) fn new(timers: TimerService) -> Self {
        Self {
            timers,
            ready: Ready::default(),
            entries: HashMap::new(),
            next_id: 0,
        }
    }

    pub(super) fn insert(
        &mut self,
        mut connection: v1::Connection,
        config: &HttpConfig,
    ) -> Result<(), String> {
        self.next_id = self
            .next_id
            .checked_add(1)
            .ok_or("HTTP connection ID exhausted")?;
        let signal = Arc::new(Signal {
            id: self.next_id,
            queued: AtomicBool::new(false),
            ready: self.ready.clone(),
        });
        connection.watch_io(signal.clone().into());
        let deadline = connection.deadline(config);
        let mut entry = Entry {
            connection,
            signal,
            timer: None,
        };
        entry
            .arm(&self.timers, deadline)
            .map_err(|e| e.to_string())?;
        self.entries.insert(self.next_id, entry);
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.entries.len()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub(super) fn has_pending_work(&self) -> bool {
        !self
            .ready
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_empty()
    }

    pub(super) fn wake_all(&self) {
        // Only a lifecycle transition needs to visit idle keep-alives.
        for entry in self.entries.values() {
            entry.signal.wake_by_ref();
        }
    }

    pub(super) fn tick(
        &mut self,
        config: &HttpConfig,
        handler: &dyn Handler,
        draining: bool,
    ) -> Result<Vec<AccessLog>, String> {
        // Snapshot the queue length so a hot stream cannot consume a second
        // budget until the worker has checked control and network events.
        let mut batch = [0; CONNECTIONS_PER_TICK];
        let count = {
            let mut ready = self.ready.lock().unwrap_or_else(|p| p.into_inner());
            let count = ready.len().min(batch.len());
            for (slot, id) in batch.iter_mut().zip(ready.drain(..count)) {
                *slot = id;
            }
            count
        };
        let mut logs = Vec::new();
        for &id in &batch[..count] {
            let Some(entry) = self.entries.get_mut(&id) else {
                continue;
            };
            entry.signal.queued.store(false, Ordering::Release);
            let v1::TickResult {
                alive,
                logs: outcomes,
            } = entry
                .connection
                .tick(config, handler, draining, &mut request_id::generate);
            logs.extend(outcomes);
            if !alive {
                entry.cancel(&self.timers);
                self.entries.remove(&id);
                continue;
            }
            entry
                .arm(&self.timers, entry.connection.deadline(config))
                .map_err(|e| e.to_string())?;
            if entry.connection.yielded() {
                entry.signal.wake_by_ref();
            }
        }
        Ok(logs)
    }
}

impl Drop for Scheduler {
    fn drop(&mut self) {
        for entry in self.entries.values_mut() {
            entry.cancel(&self.timers);
        }
    }
}
