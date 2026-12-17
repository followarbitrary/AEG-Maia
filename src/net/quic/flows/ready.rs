//! Worker-local QUIC stream readiness. Only callbacks from outside the
//! transport need a synchronized inbox. A cancelled stream cannot be requeued.
use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, Weak};
use std::task::{Wake, Waker};
use std::time::Instant;

#[derive(Default)]
struct Inbox {
    live: BTreeSet<u64>,
    notified: BTreeSet<u64>,
}

struct Signal {
    id: u64,
    worker: Waker,
    inbox: Weak<Mutex<Inbox>>,
}

impl Wake for Signal {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let Some(inbox) = self.inbox.upgrade() else {
            return;
        };
        let mut inbox = inbox.lock().unwrap_or_else(|p| p.into_inner());
        if inbox.live.contains(&self.id) && inbox.notified.insert(self.id) {
            drop(inbox);
            self.worker.wake_by_ref();
        }
    }
}

#[derive(Default)]
pub(super) struct Ready {
    inbox: Arc<Mutex<Inbox>>,
    pub(super) pending: BTreeSet<u64>,
    pub(super) deadlines: BTreeSet<(Instant, u64)>,
    // Data or FIN waiting for credit, or an unblocked application writer.
    pub(super) writers: BTreeSet<u64>,
}

impl Ready {
    pub(super) fn register(&mut self, id: u64, worker: &Waker) -> Waker {
        self.inbox
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .live
            .insert(id);
        Waker::from(Arc::new(Signal {
            id,
            worker: worker.clone(),
            inbox: Arc::downgrade(&self.inbox),
        }))
    }

    pub(super) fn remove(&mut self, id: u64, deadline: Option<Instant>) {
        self.pending.remove(&id);
        self.writers.remove(&id);
        if let Some(at) = deadline {
            self.deadlines.remove(&(at, id));
        }
        let mut inbox = self.inbox.lock().unwrap_or_else(|p| p.into_inner());
        inbox.live.remove(&id);
        inbox.notified.remove(&id);
    }

    pub(super) fn take(&mut self, now: Instant) -> BTreeSet<u64> {
        let notified = {
            let mut inbox = self.inbox.lock().unwrap_or_else(|p| p.into_inner());
            std::mem::take(&mut inbox.notified)
        };
        let mut ready = std::mem::take(&mut self.pending);
        ready.extend(notified);
        while let Some(&(at, id)) = self.deadlines.first() {
            if at > now {
                break;
            }
            self.deadlines.pop_first();
            ready.insert(id);
        }
        ready
    }
}
