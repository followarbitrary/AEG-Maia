//! Worker-owned stream index. Only asynchronous exchanges need a cross-thread
//! notification. A window update makes the oldest eligible sender runnable
//! without enqueuing or polling all the other blocked senders.
use super::stream::Stream;
use super::{HttpConfig, Turn};
use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex, Weak};
use std::task::{Wake, Waker};
use std::time::{Duration, Instant};

type Ticket = (u64, u32);

#[derive(Default)]
struct Inbox {
    // Stream IDs are monotonic, but notification priority is FIFO: a
    // repeatedly ready low ID must not overtake a previously queued wake.
    live: HashMap<u32, Option<u64>>,
    notified: BTreeSet<Ticket>,
    serial: u64,
}

struct Signal {
    id: u32,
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
        let mut inbox = inbox.lock().unwrap_or_else(|e| e.into_inner());
        let serial = inbox.serial;
        let Some(ticket) = inbox.live.get_mut(&self.id) else {
            return;
        };
        if ticket.is_some() {
            return;
        }
        *ticket = Some(serial);
        inbox.serial += 1;
        inbox.notified.insert((serial, self.id));
        drop(inbox);
        self.worker.wake_by_ref();
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Queue {
    Ready,
    Sender,
    Upload,
}

struct Slot {
    stream: Stream,
    timeout: Instant,
    rate: Option<Instant>,
    wake: Option<Instant>,
    ticket: Option<(u64, Queue)>,
    waker: Option<Waker>,
}

#[derive(Default)]
pub(super) struct Streams {
    entries: HashMap<u32, Slot>,
    next_ticket: u64,
    ready: BTreeSet<Ticket>,
    // Same ticket order as ready, but requires connection-level credit.
    senders: BTreeSet<Ticket>,
    // Run only these tickets when the response queue reaches its high-water
    // mark. Keep FIFO order across all three queues when the socket drains.
    uploads: BTreeSet<Ticket>,
    timeouts: BTreeSet<(Instant, u32)>,
    // Rate deadlines use time with positive connection receive credit.
    // Shift this clock once per stall instead of walking all active streams.
    rates: BTreeSet<(Instant, u32)>,
    paused_at: Option<Instant>,
    paused_for: Duration,
    timers: BTreeSet<(Instant, u32)>,
    inbox: Option<Arc<Mutex<Inbox>>>,
}

impl Streams {
    pub(super) fn len(&self) -> usize {
        self.entries.len()
    }
    pub(super) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub(super) fn has_senders(&self) -> bool {
        !self.senders.is_empty()
    }

    pub(super) fn pause_rates(&mut self, now: Instant) {
        self.paused_at.get_or_insert(now);
    }

    pub(super) fn rates_paused(&self) -> bool {
        self.paused_at.is_some()
    }

    pub(super) fn resume_rates(&mut self, now: Instant) {
        if let Some(start) = self.paused_at.take() {
            self.paused_for += now.saturating_duration_since(start);
        }
    }

    pub(super) fn rate_now(&self, now: Instant) -> Instant {
        self.paused_at.unwrap_or(now) - self.paused_for
    }

    fn first_timeout(&self) -> Option<(Instant, u32)> {
        let rate = self.rates.first().and_then(|&(at, id)| {
            let wall = at.checked_add(self.paused_for)?;
            // A stall cannot postpone a rate deadline already due.
            self.paused_at
                .is_none_or(|start| wall <= start)
                .then_some((wall, id))
        });
        self.timeouts.first().copied().into_iter().chain(rate).min()
    }

    pub(super) fn get_mut(&mut self, id: u32) -> Option<&mut Stream> {
        self.entries.get_mut(&id).map(|slot| &mut slot.stream)
    }
    pub(super) fn open_uploads(&self) -> Vec<u32> {
        self.entries
            .values()
            .filter(|slot| !slot.stream.ended)
            .map(|slot| slot.stream.id)
            .collect()
    }

    pub(super) fn insert(&mut self, stream: Stream, config: &HttpConfig) {
        let id = stream.id;
        let timeout = stream.timeout_deadline(config);
        self.timeouts.insert((timeout, id));
        let rate = stream.rate_deadline(config);
        if let Some(at) = rate {
            self.rates.insert((at, id));
        }
        self.entries.insert(
            id,
            Slot {
                stream,
                timeout,
                rate,
                wake: None,
                ticket: None,
                waker: None,
            },
        );
        self.schedule(id);
    }

    fn queue(&mut self, kind: Queue) -> &mut BTreeSet<Ticket> {
        match kind {
            Queue::Ready => &mut self.ready,
            Queue::Sender => &mut self.senders,
            Queue::Upload => &mut self.uploads,
        }
    }

    pub(super) fn remove(&mut self, id: u32) -> Option<Stream> {
        let slot = self.entries.remove(&id)?;
        if let Some((ticket, kind)) = slot.ticket {
            self.queue(kind).remove(&(ticket, id));
        }
        self.timeouts.remove(&(slot.timeout, id));
        if let Some(at) = slot.rate {
            self.rates.remove(&(at, id));
        }
        if let Some(wake) = slot.wake {
            self.timers.remove(&(wake, id));
        }
        if slot.waker.is_some() {
            let mut inbox = self
                .inbox
                .as_ref()
                .unwrap()
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if let Some(Some(serial)) = inbox.live.remove(&id) {
                inbox.notified.remove(&(serial, id));
            }
        }
        // Do not retain a peak multiplexing allocation across keep-alive.
        // Shrink geometrically to avoid rehashing on every completion.
        if self.entries.capacity() > 64 && self.entries.len() * 4 < self.entries.capacity() {
            self.entries.shrink_to((self.entries.len() * 2).max(8));
        }
        if self.entries.is_empty() {
            self.inbox = None;
        }
        Some(slot.stream)
    }

    pub(super) fn refresh(&mut self, id: u32, config: &HttpConfig) {
        let slot = self.entries.get_mut(&id).unwrap();
        let timeout = slot.stream.timeout_deadline(config);
        if timeout != slot.timeout {
            self.timeouts.remove(&(slot.timeout, id));
            self.timeouts.insert((timeout, id));
            slot.timeout = timeout;
        }
        let rate = slot.stream.rate_deadline(config);
        if slot.rate != rate {
            if let Some(old) = slot.rate {
                self.rates.remove(&(old, id));
            }
            if let Some(at) = rate {
                self.rates.insert((at, id));
            }
            slot.rate = rate;
        }
        let deadline = slot.stream.deadline(config);
        let wake = (deadline < timeout).then_some(deadline);
        if slot.wake != wake {
            if let Some(old) = slot.wake {
                self.timers.remove(&(old, id));
            }
            if let Some(at) = wake {
                self.timers.insert((at, id));
            }
            slot.wake = wake;
        }
    }

    pub(super) fn deadline(&self, blocked: bool) -> Option<Instant> {
        let hard = self.first_timeout().map(|x| x.0);
        if blocked {
            return hard;
        }
        hard.into_iter()
            .chain(self.timers.first().map(|x| x.0))
            .min()
    }

    pub(super) fn has_websockets(&self) -> bool {
        self.entries.values().any(|slot| slot.stream.is_websocket())
    }

    pub(super) fn drain_websockets(&mut self) {
        let mut ids = Vec::new();
        for slot in self.entries.values_mut() {
            if slot.stream.is_websocket() {
                slot.stream.draining = true;
                ids.push(slot.stream.id);
            }
        }
        for id in ids {
            self.notify(id);
        }
    }

    /// A duplex stream waiting for send credit can still consume incoming DATA,
    /// flush its upstream socket or process a worker shutdown notification.
    pub(super) fn notify(&mut self, id: u32) {
        self.enqueue(id, true);
    }

    pub(super) fn schedule(&mut self, id: u32) {
        self.enqueue(id, false);
    }

    fn enqueue(&mut self, id: u32, notified: bool) {
        let Some(slot) = self.entries.get_mut(&id) else {
            return;
        };
        let resumed = notified && slot.stream.resume_upload();
        if slot.ticket.is_some() && !resumed {
            return;
        }
        let kind = if slot.stream.upload_runnable() {
            Queue::Upload
        } else if slot.stream.wants_window() {
            if slot.stream.window <= 0 {
                return;
            }
            Queue::Sender
        } else {
            Queue::Ready
        };
        let ticket = if let Some((ticket, previous)) = slot.ticket {
            if previous == kind {
                return;
            }
            slot.ticket = Some((ticket, kind));
            self.queue(previous).remove(&(ticket, id));
            ticket
        } else {
            let ticket = self.next_ticket;
            self.next_ticket += 1;
            slot.ticket = Some((ticket, kind));
            ticket
        };
        self.queue(kind).insert((ticket, id));
    }

    pub(super) fn update_windows(&mut self, delta: i64, peak: i64) -> Result<(), u32> {
        let mut resumed = Vec::new();
        for slot in self.entries.values_mut() {
            let stream = &mut slot.stream;
            if stream.window + peak > super::frame::MAX_WINDOW as i64 {
                return Err(super::frame::FLOW_CONTROL_ERROR);
            }
            let old = stream.window;
            stream.window += delta;
            if old <= 0 && stream.window > 0 && stream.wants_window() {
                resumed.push(stream.id);
            }
        }
        for id in resumed {
            self.schedule(id);
        }
        Ok(())
    }

    /// Transfer a bounded batch of asynchronous notifications to the run
    /// queues. A cloned waker from a cancelled exchange cannot recreate it.
    pub(super) fn begin_turn(&mut self, now: Instant, budget: usize) -> u64 {
        if let Some(inbox) = self.inbox.clone() {
            let mut inbox = inbox.lock().unwrap_or_else(|e| e.into_inner());
            for _ in 0..budget {
                let Some((_, id)) = inbox.notified.pop_first() else {
                    break;
                };
                *inbox.live.get_mut(&id).unwrap() = None;
                self.notify(id);
            }
        }
        for _ in 0..budget {
            let Some(&(at, id)) = self.timers.first() else {
                break;
            };
            if at > now {
                break;
            }
            self.timers.pop_first();
            self.entries.get_mut(&id).unwrap().wake = None;
            self.notify(id);
        }
        self.next_ticket
    }

    fn first(&self, window: i64) -> Option<Ticket> {
        let mut first = self
            .ready
            .first()
            .into_iter()
            .chain(self.uploads.first())
            .copied()
            .min();
        if window > 0 {
            if let Some(&sender) = self.senders.first() {
                first = Some(first.map_or(sender, |other| other.min(sender)));
            }
        }
        first
    }

    pub(super) fn has_work(&self, window: i64) -> bool {
        self.first(window).is_some() || self.notified()
    }

    pub(super) fn has_upload_work(&self) -> bool {
        !self.uploads.is_empty() || self.notified()
    }

    fn notified(&self) -> bool {
        self.inbox.as_ref().is_some_and(|q| {
            !q.lock()
                .unwrap_or_else(|e| e.into_inner())
                .notified
                .is_empty()
        })
    }

    /// Hard deadlines remain active under backpressure. Select at most
    /// one turn per ready stream, even when it immediately yields again.
    pub(super) fn next(
        &mut self,
        now: Instant,
        window: i64,
        cutoff: u64,
        queued: usize,
    ) -> Option<u32> {
        let id = if let Some((_, id)) = self.first_timeout().filter(|x| x.0 <= now) {
            id
        } else {
            let (ticket, id) = if queued >= super::IO_BUDGET {
                return None;
            } else if queued >= super::OUTPUT_HIGH_WATER {
                *self.uploads.first()?
            } else {
                self.first(window)?
            };
            if ticket >= cutoff {
                return None;
            }
            id
        };
        let slot = self.entries.get_mut(&id).unwrap();
        if let Some((ticket, kind)) = slot.ticket.take() {
            self.queue(kind).remove(&(ticket, id));
        }
        Some(id)
    }

    pub(super) fn poll<'a>(
        &'a mut self,
        id: u32,
        turn: &Turn<'_>,
    ) -> (&'a mut Stream, Option<&'a Waker>) {
        let slot = self.entries.get_mut(&id).unwrap();
        if slot.waker.is_none() && slot.stream.needs_waker() {
            let inbox = self.inbox.get_or_insert_with(Default::default);
            inbox
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .live
                .insert(id, None);
            slot.waker = Some(Waker::from(Arc::new(Signal {
                id,
                worker: turn.waker.clone(),
                inbox: Arc::downgrade(inbox),
            })));
        }
        (&mut slot.stream, slot.waker.as_ref())
    }
}
