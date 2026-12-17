//! Worker-local HTTP health probes. The worker ticks at least every 10 ms.
//! Only a bounded set of in-flight probes is visited on each turn.
use super::balance::{Claim, ProbeLease, shared::Access};
use super::{Decoder, Dial, ExchangeContext, ExchangePoll, Group, Relay};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::Wake;
use std::time::{Duration, Instant};

const MAX_ACTIVE: usize = 32;

#[derive(Default)]
pub(crate) struct Checks {
    registered: BTreeSet<usize>,
    due: BTreeMap<(Instant, usize), Job>,
    active: Vec<Probe>,
}

struct Job {
    id: usize,
    group: Arc<Group>,
    index: usize,
}

#[derive(Default)]
struct Ready(AtomicBool);

impl Wake for Ready {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Release);
    }
}

struct Probe {
    job: Job,
    lease: ProbeLease,
    relay: Relay,
    deadline: Instant,
    poll_at: Instant,
    ready: Arc<Ready>,
}

impl Probe {
    fn new(job: Job, lease: ProbeLease, now: Instant) -> Self {
        let origin = job.group.nodes[job.index].clone();
        let policy = &job.group.policy;
        let path = policy.path.as_deref().expect("active health policy");
        let deadline = now + Duration::from_millis(policy.timeout_ms);
        // An isolated request checks the live listener, DNS, certificate and
        // application without disturbing real request credits or idle sockets.
        let output = format!(
            "GET {path} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n",
            origin.key.authority
        )
        .into_bytes();
        let relay = Relay {
            origin,
            selected: None,
            body_timeout: None,
            pending: None,
            tried: 0,
            setup_deadline: deadline,
            dial: Dial::new(now, deadline, 1),
            socket: None,
            started: false,
            decoder: Decoder::new(false),
            output,
            sent: 0,
            remaining: Some(0),
            defer_end: false,
            poolable: false,
            ended: false,
            host_offset: 0,
            head_len: 0,
        };
        Self {
            job,
            lease,
            relay,
            deadline,
            poll_at: now,
            ready: Arc::default(),
        }
    }

    fn poll(&mut self, worker: &ExchangeContext, now: Instant) -> std::task::Poll<Option<bool>> {
        use std::task::Poll::{Pending, Ready};
        if now >= self.deadline {
            return Ready(Some(false));
        }
        if !self.ready.0.swap(false, Ordering::AcqRel) && now < self.poll_at {
            return Pending;
        }
        let waker = self.ready.clone().into();
        // A valid final 2xx header is sufficient. Never buffer a probe body.
        match self.relay.poll_once(worker, &waker, true) {
            Ok(ExchangePoll::Ready { response, .. }) => {
                return Ready(Some((200..300).contains(&response.status)));
            }
            Ok(ExchangePoll::Wait(wake)) => self.poll_at = wake.unwrap_or(self.deadline),
            Ok(ExchangePoll::Yield) => self.poll_at = now,
            // Admission pressure in our resolver says nothing about the node.
            Err(503) => return Ready(None),
            Ok(ExchangePoll::Receive) | Err(_) => return Ready(Some(false)),
        }
        Pending
    }
}

impl Checks {
    pub(super) fn register(&mut self, group: &Arc<Group>) {
        // Handler clones share one schedule. Jobs retain the Arc for the
        // entire registration, so the address is unique until clear().
        if !self.registered.insert(Arc::as_ptr(group) as usize) {
            return;
        }
        let now = Instant::now();
        for index in 0..group.nodes.len() {
            let id = self.active.len() + self.due.len();
            self.due.insert(
                (now, id),
                Job {
                    id,
                    group: group.clone(),
                    index,
                },
            );
        }
    }

    pub(crate) fn clear(&mut self) {
        self.registered.clear();
        self.due.clear();
        self.active.clear();
    }

    fn tick(&mut self, worker: &ExchangeContext, now: Instant) {
        // A non-owner need only revisit the published deadline. Bound the
        // number of claims per turn even when all probes belong to peers.
        let mut budget = MAX_ACTIVE;
        while budget > 0
            && self.active.len() < MAX_ACTIVE
            && self
                .due
                .first_key_value()
                .is_some_and(|((at, _), _)| *at <= now)
        {
            let (_, job) = self.due.pop_first().expect("due probe");
            budget -= 1;
            let delay = match job.group.claim(job.index, now) {
                Ok(Claim::Acquired(lease)) => {
                    self.active.push(Probe::new(job, lease, now));
                    continue;
                }
                Ok(Claim::Later(delay)) => delay.min(job.group.policy.interval()),
                Err(Access::Busy) => Duration::from_millis(2),
                Err(Access::Failed) => job.group.policy.interval(),
            };
            self.due.insert((now + delay, job.id), job);
        }
        for index in (0..self.active.len()).rev() {
            if let std::task::Poll::Ready(result) = self.active[index].poll(worker, now) {
                let probe = self.active.swap_remove(index);
                let job = probe.job;
                job.group.finish_probe(job.index, probe.lease, result, now);
                self.due
                    .insert((now + job.group.policy.interval(), job.id), job);
            }
        }
    }
}

impl ExchangeContext {
    pub(crate) fn poll_health_checks(&self) {
        self.checks
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .tick(self, Instant::now());
    }
}
