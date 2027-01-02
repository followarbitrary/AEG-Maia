//! One bounded LRU per route. Ready entries and unfinished response copies
//! share both limits. Cache pressure never blocks an ordinary response.

#[cfg(test)]
mod benchmark;
#[cfg(target_os = "linux")]
mod snapshot;
use super::{
    Cache, Key, Target, disk,
    flight::Leader,
    freshness,
    hot::{Lease, Publication},
    shared::Epochs,
};
use crate::types::{
    MAX_HEADERS, MAX_RESPONSE_HEADER_BYTES, current_http_date, forbidden_response_header, is_token,
    valid_h2_h3_field,
};
use crate::{Header, Reply, Response, StreamResponse};
use aeg_maia::timer::{TimerId, TimerService};
use lru_slab::LruSlab;
#[cfg(target_os = "linux")]
pub(crate) use snapshot::SnapshotReader;
use std::collections::{BTreeMap, BTreeSet};
use std::io::Cursor;
use std::num::NonZeroU64;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering::Relaxed},
};
use std::time::{Duration, Instant, SystemTime};

const MAX_VARIANTS: usize = 32;
const MAX_EVICTIONS: usize = 32;

// Keep streamed bodies on the reader path: charging an entire file against
// each connection can turn a successful streaming miss into a 503 on hit.
pub(super) enum Body {
    Buffered(Arc<[u8]>),
    Streamed(Box<[u8]>),
    Shared(Arc<[u8]>),
    #[cfg(target_os = "linux")]
    Snapshot(snapshot::Snapshot),
}

impl Body {
    fn bytes(&self) -> &[u8] {
        match self {
            Self::Buffered(bytes) | Self::Shared(bytes) => bytes,
            Self::Streamed(bytes) => bytes,
            #[cfg(target_os = "linux")]
            Self::Snapshot(_) => unreachable!(),
        }
    }
}

struct Entry {
    headers: Vec<Header>,
    body: Body,
    budget: Arc<AtomicUsize>,
    received: Instant,
    expires: Instant,
    error_until: Instant,
    refresh_until: Instant,
    generation: u64,
    age: Duration,
    charge: usize,
}

// A reader can outlive eviction. Hold the charge until the last reader
// drops. Buffered hits already pay for their own retained transport bytes.
impl Drop for Entry {
    fn drop(&mut self) {
        self.budget.fetch_sub(self.charge, Relaxed);
    }
}

pub struct StoredBody(Arc<Entry>);

// Only the HTTP/1 encoder returns these fields, after copying them to the
// wire. Use the parser's size limits and scrubbing rules, but a separate
// slot so a cache hit cannot take the spare request head.
thread_local! {
    static HIT_HEADERS: std::cell::Cell<Vec<Header>> = const { std::cell::Cell::new(Vec::new()) };
}

pub(crate) fn recycle_hit_headers(mut headers: Vec<Header>) {
    if headers.capacity() <= 4 && headers.last().is_some_and(|h| h.name == "Age") {
        // A resumed stream starts with an exact-size head. Grow it only
        // after encoding, when we know it can return to this worker's slot.
        headers.reserve_exact(4 - headers.len());
        HIT_HEADERS.set(crate::v1::parser::recycled_fields(headers));
    }
}

impl AsRef<[u8]> for StoredBody {
    fn as_ref(&self) -> &[u8] {
        self.0.body.bytes()
    }
}

impl Entry {
    fn deadline(&self) -> Instant {
        self.error_until.max(self.refresh_until)
    }

    fn reply(self: Arc<Self>, now: Instant, payload: Option<&mut Option<StoredBody>>) -> Reply {
        let age = self
            .age
            .saturating_add(now.saturating_duration_since(self.received))
            .as_secs();
        // A follower or disk read resumes through the generic lookup. Let it
        // consume an idle, scrubbed head too. Only a buffered HTTP/1 hit
        // should create a new four-slot head when no spare is available.
        let spare = (self.headers.len() < 4)
            .then(|| HIT_HEADERS.take())
            .filter(|fields| {
                !fields.is_empty() || (payload.is_some() && matches!(self.body, Body::Buffered(_)))
            });
        let headers = if let Some(spare) = spare {
            let mut fields = crate::v1::parser::HeadFields::new(spare);
            for field in &self.headers {
                fields.push(&field.name, &field.value);
            }
            fields.push("Age", crate::response::Decimal::new(age).as_str());
            fields.finish()
        } else {
            let mut headers = Vec::with_capacity(self.headers.len() + 1);
            headers.extend_from_slice(&self.headers);
            headers.push(Header {
                name: "Age".into(),
                value: age.to_string(),
            });
            headers
        };
        match &self.body {
            Body::Buffered(bytes) => Response {
                status: 200,
                headers,
                body: bytes.clone(),
            }
            .into(),
            #[cfg(target_os = "linux")]
            Body::Snapshot(data) => {
                let length = data.len as u64;
                let reader = SnapshotReader::new(self);
                if payload.is_some() {
                    Reply::Pending(Box::new(snapshot::Hit {
                        reader: Some(reader),
                        headers,
                        length,
                    }))
                } else {
                    StreamResponse::new(200, headers, Some(length), reader).into()
                }
            }
            Body::Streamed(_) | Body::Shared(_) => {
                let length = Some(self.body.bytes().len() as u64);
                let body = StoredBody(self);
                if let Some(out) = payload.filter(|_| length != Some(0)) {
                    *out = Some(body);
                    StreamResponse::new(200, headers, length, std::io::empty()).into()
                } else {
                    StreamResponse::new(200, headers, length, Cursor::new(body)).into()
                }
            }
        }
    }
}

// All indexes share the same key allocation. A reservation uses the Arc's
// identity too, so a delayed reader cannot cancel a new fill of the same URI.
struct Fill {
    // The timer can end a flight even when its reader is parked. Return
    // leaders to callers so wakers always run after releasing the state lock.
    leader: Option<Leader>,
    write_shared: bool,
    stored: SystemTime,
    deadline: Instant,
    #[cfg(target_os = "linux")]
    snapshot: Option<snapshot::Snapshot>,
    headers: Vec<Header>,
    bytes: Vec<u8>,
    length: Option<usize>,
    received: Instant,
    expires: Instant,
    error_until: Instant,
    refresh_until: Instant,
    generation: u64,
    age: Duration,
    charge: usize,
}

struct Ready {
    // Stable until removal. The sequence still ranks variants of one target.
    slot: u32,
    order: u64,
    entry: Arc<Entry>,
    checked_at: Option<NonZeroU64>,
}

#[derive(Default)]
pub(super) struct State {
    ready: BTreeMap<Arc<Key>, Ready>,
    lru: LruSlab<Arc<Key>>,
    pending: BTreeMap<Arc<Key>, Fill>,
    // A stale entry and its replacement may coexist, even at equal deadlines.
    deadlines: BTreeSet<(Instant, Arc<Key>, bool)>,
    epochs: Option<Arc<Epochs>>,
    endpoints: Arc<[u64]>,
    timers: Option<TimerService>,
    alarm: Option<(Instant, TimerId)>,
    bytes: Arc<AtomicUsize>,
    sequence: u64,
    generations: [u64; 32],
}

impl State {
    pub(super) fn with_endpoints(mut self, endpoints: Arc<[u64]>) -> Self {
        self.endpoints = endpoints;
        self
    }

    fn remove(&mut self, key: &Key) {
        if let Some((key, Ready { slot, entry, .. })) = self.ready.remove_entry(key) {
            self.lru.remove(slot);
            // Release a drained route's high-water allocation. Keep the
            // initial slots for small caches replacing their only key.
            if self.lru.is_empty() && self.lru.capacity() > 4 {
                self.lru = LruSlab::new();
            }
            self.deadlines.remove(&(entry.deadline(), key, false));
        }
    }

    fn cancel(&mut self, key: &Key) -> Option<Leader> {
        let (key, fill) = self.pending.remove_entry(key)?;
        self.deadlines.remove(&(fill.deadline, key, true));
        self.bytes.fetch_sub(fill.charge, Relaxed);
        fill.leader
    }

    fn owns(&self, key: &Arc<Key>) -> bool {
        self.pending
            .get_key_value(key)
            .is_some_and(|(owner, _)| Arc::ptr_eq(key, owner))
    }

    // Bound the work in a timer callback or request even if many entries
    // shared an expiry. Lookups independently reject stale representations.
    fn expire(&mut self, now: Instant, finished: &mut Vec<Leader>) {
        for _ in 0..MAX_EVICTIONS {
            let Some((deadline, key, pending)) = self.deadlines.first() else {
                break;
            };
            if *deadline > now {
                break;
            }
            let key = **key;
            if *pending {
                finished.extend(self.cancel(&key));
            } else {
                self.remove(&key);
            }
        }
    }

    // Plan first. Removing a pinned entry would lose a hit without freeing
    // its charge. No index changes until the entire admission can succeed.
    fn victims(
        &self,
        options: &crate::CacheConfig,
        charge: usize,
        replacing: &Key,
    ) -> Option<impl Iterator<Item = Arc<Key>> + use<>> {
        let available = options.max_bytes.checked_sub(charge)?;
        let mut used = self.bytes.load(Relaxed);
        let slots = self.ready.len() + self.pending.len();
        let mut victims = Vec::new();
        if used <= available && slots < options.max_entries {
            return Some(victims.into_iter().chain(None));
        }
        // A completed refresh replaces its own stale slot first. Readers
        // can still pin the old allocation after its slot is reclaimed.
        let old = self.ready.get_key_value(replacing).map(|(key, _)| key);
        // The slab iterates newest first. Plan evictions from its tail.
        let others = self
            .lru
            .iter()
            .rev()
            .map(|(_, key)| key)
            .filter(|key| key.as_ref() != replacing);
        for key in old.into_iter().chain(others).take(MAX_EVICTIONS) {
            let entry = &self.ready[key].entry;
            if Arc::strong_count(entry) == 1 {
                used = used.saturating_sub(entry.charge);
            } else if key.as_ref() != replacing {
                continue;
            }
            // This candidate frees one more slot. Keep the last key outside
            // the Vec so a single replacement needs no heap allocation.
            if used <= available && slots - victims.len() <= options.max_entries {
                return Some(victims.into_iter().chain(Some(key.clone())));
            }
            victims.push(key.clone());
        }
        None
    }

    fn variants(&self, target: Target) -> impl Iterator<Item = (Key, u64)> + '_ {
        self.ready
            .range::<Key, _>(Key(target, [0; 32])..=Key(target, [255; 32]))
            .map(|(key, ready)| (**key, ready.order))
    }

    fn trim_variants(&mut self, target: Target) {
        let mut variants = self.variants(target);
        let mut oldest = None;
        for _ in 0..MAX_VARIANTS {
            let Some((key, order)) = variants.next() else {
                return;
            };
            if oldest.is_none_or(|(_, previous)| order < previous) {
                oldest = Some((key, order));
            }
        }
        drop(variants);
        if let Some((key, _)) = oldest {
            self.remove(&key);
        }
    }

    fn generation(&self, target: Target) -> u64 {
        self.epochs.as_ref().map_or_else(
            || self.generations[usize::from(target[0]) % self.generations.len()],
            |epochs| epochs.generation(&target, &self.endpoints),
        )
    }

    fn lookup_generation(&mut self, key: &Key, now: Instant) -> (u64, Option<&mut Ready>) {
        let mut ready = self.ready.get_mut(key);
        let Some(epochs) = &self.epochs else {
            return (
                self.generations[usize::from(key.0[0]) % self.generations.len()],
                ready,
            );
        };
        // Check a single counter directly. For multiple counters, read
        // the notification BEFORE scanning. A concurrent write
        // then either participates in this scan or forces the next one.
        // Misses and expired entries must use the current full generation
        // for refill, even if only a colliding target changed a counter.
        if let Some(hit) = ready
            .as_deref_mut()
            .filter(|hit| self.endpoints.len() > 1 && now < hit.entry.expires)
        {
            let revision = epochs.revision(&key.0);
            if revision.is_some() && revision == hit.checked_at {
                return (hit.entry.generation, ready);
            }
            hit.checked_at = revision;
        }
        (epochs.generation(&key.0, &self.endpoints), ready)
    }

    fn next(&mut self) -> u64 {
        self.sequence = self.sequence.wrapping_add(1);
        self.sequence
    }
}

impl Drop for State {
    fn drop(&mut self) {
        if let (Some(timers), Some((_, id))) = (&self.timers, self.alarm) {
            timers.cancel(id);
        }
    }
}

pub(super) struct Miss {
    pub(super) cache: Arc<Cache>,
    pub(super) key: Key,
    pub(super) generation: u64,
    pub(super) stale: bool,
    pub(super) leader: Option<Leader>,
    started: Instant,
}

pub(super) enum Lookup {
    Hit(Reply),
    Miss(Miss),
    Bypass,
}

impl Cache {
    pub(crate) fn start(self: &Arc<Self>, worker: &crate::ExchangeContext) {
        if let Some(disk) = &self.disk {
            disk.start(worker);
        }
        if self.disk.is_none() || self.options.coalesce {
            if let Some(hot) = &worker.cache_hot {
                let _ = self.hot.set(hot.clone());
            }
        }
        if self.disk.is_some() || self.hot.get().is_some() {
            self.scope.get_or_init(|| self.namespace(worker));
        }
        let _ = self.refreshes.set(Arc::downgrade(&worker.cache_refreshes));
        let mut state = self.lock();
        state.epochs.clone_from(&worker.cache_epochs);
        state.timers.get_or_insert_with(|| worker.timers.clone());
        self.arm(&mut state);
    }

    // At most one timer per route. An earlier alarm after an eviction is
    // harmless. Only an earlier insertion needs to move the existing alarm.
    fn arm(self: &Arc<Self>, state: &mut State) {
        let Some(timers) = &state.timers else {
            return;
        };
        let Some(&(deadline, _, _)) = state.deadlines.first() else {
            return;
        };
        if let Some((when, id)) = state.alarm {
            if when <= deadline {
                return;
            }
            if timers.reset_at(id, deadline).unwrap_or(false) {
                state.alarm = Some((deadline, id));
                return;
            }
        }
        let cache = Arc::downgrade(self);
        state.alarm = timers
            .schedule_at(deadline, move |id| {
                let Some(cache) = cache.upgrade() else {
                    return;
                };
                let mut finished = Vec::new();
                let mut state = cache.lock();
                if !state.alarm.is_some_and(|(_, active)| active == id) {
                    return;
                }
                state.alarm = None;
                state.expire(Instant::now(), &mut finished);
                cache.arm(&mut state);
            })
            .ok()
            .map(|id| (deadline, id));
    }

    pub(super) fn lookup_http1(
        self: &Arc<Self>,
        key: Key,
        now: Instant,
        payload: &mut Option<StoredBody>,
    ) -> Lookup {
        self.find(key, now, Some(payload))
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub(super) fn lookup(self: &Arc<Self>, key: Key, now: Instant) -> Lookup {
        self.find(key, now, None)
    }

    fn find(
        self: &Arc<Self>,
        key: Key,
        now: Instant,
        payload: Option<&mut Option<StoredBody>>,
    ) -> Lookup {
        let mut finished = Vec::new();
        let mut state = self.lock();
        state.expire(now, &mut finished);
        let latest = state.sequence;
        let (generation, ready) = state.lookup_generation(&key, now);
        let mut stale = false;
        if let Some(Ready {
            slot,
            order: tick,
            entry,
            ..
        }) = ready
        {
            if entry.generation != generation || now >= entry.deadline() {
                state.remove(&key);
            } else if now < entry.expires {
                let hit = entry.clone();
                // Promote in place without removing and reinserting a tree
                // node under the cache lock. Repeated hits need no writes.
                if *tick != latest {
                    let order = latest.wrapping_add(1);
                    *tick = order;
                    let slot = *slot;
                    state.sequence = order;
                    state.lru.get_mut(slot);
                }
                drop(state);
                return Lookup::Hit(hit.reply(now, payload));
            } else {
                stale = true;
            }
        }
        if let Some(fill) = state.pending.get(&key) {
            if now >= fill.deadline || fill.generation != generation {
                finished.extend(state.cancel(&key));
            } else if !self.options.coalesce && !stale {
                return Lookup::Bypass;
            }
        }
        Lookup::Miss(Miss {
            cache: self.clone(),
            key,
            generation,
            started: now,
            stale,
            leader: None,
        })
    }

    pub(super) fn invalidate(&self, target: Target) {
        let mut finished = Vec::new();
        Self::invalidate_locked(&mut self.lock(), target, &mut finished, None);
    }

    fn invalidate_locked(
        state: &mut State,
        target: Target,
        finished: &mut Vec<Leader>,
        lease: Option<&Lease>,
    ) {
        if let Some(epochs) = &state.epochs {
            // A late 404 must not revoke a successor's fresh response.
            // Fence only the epoch update, never local eviction or wakeups.
            let advance = || epochs.invalidate(&target, &state.endpoints);
            if let Some(lease) = lease {
                if !lease.if_current(advance) {
                    return;
                }
            } else {
                advance();
            }
        } else {
            let index = usize::from(target[0]) % state.generations.len();
            state.generations[index] = state.generations[index].wrapping_add(1);
        }
        let variants: Vec<_> = state
            .variants(target)
            .map(|(key, _)| key)
            .chain(
                state
                    .pending
                    .range::<Key, _>(Key(target, [0; 32])..=Key(target, [255; 32]))
                    .map(|(k, _)| **k),
            )
            .collect();
        for key in variants {
            state.remove(&key);
            finished.extend(state.cancel(&key));
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Storage {
    Buffered,
    Inline,
    Stream,
    #[cfg(any(target_os = "linux", target_os = "macos", windows))]
    Native,
}

impl Miss {
    pub(super) fn current(&self) -> bool {
        self.generation == self.cache.lock().generation(self.key.0)
    }

    // Re-read both the epoch and the clock at the point where stale data
    // would be served. The origin may have spent seconds waiting for I/O.
    pub(super) fn stale_reply(&self, refresh: bool) -> Option<Reply> {
        self.stale_entry(refresh)
            .map(|entry| entry.reply(Instant::now(), None))
    }

    pub(super) fn stale_stream(&self) -> Option<StreamResponse> {
        let entry = self.stale_entry(false)?;
        let response = match entry.clone().reply(Instant::now(), None) {
            Reply::Stream(stream) => stream,
            Reply::Buffered(response) => StreamResponse::new(
                200,
                response.headers,
                Some(response.body.len() as u64),
                Cursor::new(StoredBody(entry)),
            ),
            Reply::Pending(_) => unreachable!(),
        };
        Some(response)
    }

    fn stale_entry(&self, refresh: bool) -> Option<Arc<Entry>> {
        if !self.stale {
            return None;
        }
        let state = self.cache.lock();
        let entry = &state.ready.get(&self.key)?.entry;
        let now = Instant::now();
        let until = if refresh {
            entry.refresh_until
        } else {
            entry.error_until
        };
        if now >= until
            || now < entry.expires
            || self.generation != entry.generation
            || self.generation != state.generation(self.key.0)
        {
            return None;
        }
        Some(entry.clone())
    }

    pub(super) fn stale_enabled(&self) -> bool {
        let options = &self.cache.options;
        options.stale_if_error_secs != 0 || options.stale_while_revalidate_secs != 0
    }

    pub(super) fn check_head(&self, headers: &[Header]) {
        if freshness::evaluate(
            headers,
            &self.cache.options,
            self.started.elapsed(),
            SystemTime::now(),
            None,
        )
        .is_none()
        {
            self.withdraw();
        }
    }

    // A definitive withdrawal (for example 404 or private) is different
    // from a failed refresh. Retire the old disk ID as well as local bytes.
    pub(super) fn withdraw(&self) {
        // A cold worker can learn that another worker's stale copy or a
        // skipped disk record must no longer be served.
        if !self.stale_enabled() {
            return;
        }
        let mut finished = Vec::new();
        let mut state = self.cache.lock();
        if self.generation == state.generation(self.key.0)
            && state
                .ready
                .get(&self.key)
                .is_none_or(|ready| ready.entry.expires <= self.started)
        {
            let lease = self
                .leader
                .as_ref()
                .and_then(|leader| leader.shared.as_ref());
            Cache::invalidate_locked(&mut state, self.key.0, &mut finished, lease);
        }
    }

    pub(super) fn restore(&mut self, record: disk::Record) {
        // An asynchronous disk lookup can return after another worker
        // took over this flight and replaced the old file.
        if self
            .leader
            .as_ref()
            .and_then(|leader| leader.shared.as_ref())
            .is_some_and(|lease| !lease.current())
        {
            return;
        }
        if let Some(slot) = self.admit(
            &record.headers,
            Some(record.body.len() as u64),
            Storage::Buffered,
            Some(&record),
        ) {
            slot.publish(Body::Shared(record.body));
        }
    }

    pub(super) fn reserve_inline(mut self, fields: &[Header], length: u64) -> Option<Reservation> {
        self.admit(fields, Some(length), Storage::Inline, None)
    }

    pub(super) fn reserve(mut self, fields: &[Header], length: Option<u64>) -> Option<Reservation> {
        self.admit(fields, length, Storage::Buffered, None)
    }

    pub(super) fn reserve_stream(
        mut self,
        fields: &[Header],
        length: Option<u64>,
    ) -> Option<Reservation> {
        self.admit(fields, length, Storage::Stream, None)
    }

    #[cfg(any(target_os = "linux", target_os = "macos", windows))]
    pub(super) fn reserve_file(
        mut self,
        fields: &[Header],
        length: Option<u64>,
    ) -> Option<Reservation> {
        self.admit(fields, length, Storage::Native, None)
    }

    fn admit(
        &mut self,
        fields: &[Header],
        length: Option<u64>,
        storage: Storage,
        disk: Option<&disk::Record>,
    ) -> Option<Reservation> {
        let options = &self.cache.options;
        if storage != Storage::Inline
            && disk.is_none()
            && options.coalesce
            && self.cache.hot.get().is_some()
            && self
                .leader
                .as_ref()
                .is_none_or(|leader| leader.shared.is_none())
        {
            // A timeout or a full directory permits an independent fetch.
            // Without a lease it cannot supersede another worker's result.
            return None;
        }
        let capacity = usize::try_from(length.unwrap_or(0)).ok()?;
        let max_fields = MAX_HEADERS - 6 + usize::from(disk.is_some());
        let max_bytes = MAX_RESPONSE_HEADER_BYTES - 544 + 48 * usize::from(disk.is_some());
        if capacity > options.max_object_bytes || fields.len() > max_fields {
            self.withdraw();
            return None;
        }
        // Leave room for the additional Age field and framing on every wire
        // version, even if the original response barely fit on one of them.
        let mut bytes = 0usize;
        for field in fields {
            bytes = bytes.checked_add(field.name.len() + field.value.len() + 4)?;
            if bytes > max_bytes
                || !is_token(&field.name)
                || forbidden_response_header(&field.name)
                || !valid_h2_h3_field(&field.name, &field.value)
            {
                self.withdraw();
                return None;
            }
        }
        // A hit adds Age. Check the outgoing size without modifying the
        // original fields that control freshness and storage.
        if let Some(rules) = &self.cache.response_headers {
            let (count, size) = rules.output_size(fields.iter().map(|h| (&h.name, &h.value)));
            if count > max_fields || size > max_bytes {
                self.withdraw();
                return None;
            }
        }
        let now = Instant::now();
        let wall = SystemTime::now();
        let stored = disk.map_or(wall, |r| r.stored);
        let received = now.checked_sub(wall.duration_since(stored).ok()?)?;
        let Some(policy) = freshness::evaluate(
            fields,
            options,
            received.saturating_duration_since(self.started),
            stored,
            disk.map(|r| r.age),
        ) else {
            if disk.is_none() {
                self.withdraw();
            }
            return None;
        };
        let age = policy.age;
        let lifetime = disk.map_or(policy.remaining, |r| r.lifetime.min(policy.remaining));
        let expires = received.checked_add(lifetime)?;
        let mut error_until = expires.checked_add(policy.on_error)?;
        let mut refresh_until = expires.checked_add(policy.refresh)?;
        let deadline = if let Some(record) = disk {
            let limit = received.checked_add(record.retention)?;
            error_until = error_until.min(limit);
            refresh_until = refresh_until.min(limit);
            error_until.max(refresh_until)
        } else {
            expires
        };
        if now >= deadline {
            return None;
        }
        let mut headers = Vec::with_capacity(fields.len() + 1);
        headers.extend(
            fields
                .iter()
                .filter(|h| {
                    !h.name.eq_ignore_ascii_case("age")
                        && !h.name.eq_ignore_ascii_case("x-request-id")
                })
                .cloned(),
        );
        if !headers.iter().any(|h| h.name.eq_ignore_ascii_case("date")) {
            headers.push(Header {
                name: "Date".into(),
                value: current_http_date().to_string(),
            });
        }
        // The key allocation, Arc control blocks, Entry/Fill, key index,
        // LRU slots, deadline set (including sparse nodes), and allocator
        // rounding all matter for small objects. The estimate is deliberately
        // conservative; max_bytes is a cache budget, not a process RSS limit.
        const ENTRY_COST: usize = 640;
        const STRING_OVERHEAD: usize = 16;
        let metadata = ENTRY_COST
            + headers.capacity() * size_of::<Header>()
            + headers
                .iter()
                .map(|h| h.name.capacity() + h.value.capacity() + 2 * STRING_OVERHEAD)
                .sum::<usize>();
        // The configured inline allocation belongs to the route with or
        // without caching. Still enforce max_object_bytes on the body.
        let charge = metadata.checked_add(if storage == Storage::Inline {
            0
        } else {
            capacity
        })?;
        let mut finished = Vec::new();
        let mut state = self.cache.lock();
        state.expire(now, &mut finished);
        if self.generation != state.generation(self.key.0)
            || state
                .ready
                .get(&self.key)
                .is_some_and(|ready| ready.entry.expires > now)
            || state.pending.contains_key(&self.key)
            || state
                .pending
                .range::<Key, _>(Key(self.key.0, [0; 32])..=Key(self.key.0, [255; 32]))
                .nth(MAX_VARIANTS - 1)
                .is_some()
        {
            return None;
        }
        let mut bytes = Vec::new();
        #[cfg(target_os = "linux")]
        let mut snapshot = None;
        if !matches!(storage, Storage::Buffered | Storage::Inline) {
            // A stream can still abort or exceed its limit. Stage it only in
            // free bytes. At the slot limit at most one replacement can be in
            // progress, with both generations charged until completion.
            if state.bytes.load(Relaxed) > options.max_bytes.checked_sub(charge)?
                || state.pending.len() >= options.max_entries
                || state.ready.len() + state.pending.len() > options.max_entries
            {
                return None;
            }
            #[cfg(target_os = "linux")]
            if storage == Storage::Native
                && capacity >= snapshot::MIN_SIZE
                && self.cache.disk.is_none()
                && !self.cache.hot.get().is_some_and(|hot| hot.fits(capacity))
            {
                snapshot = Some(snapshot::Snapshot::new()?);
            }
            #[cfg(target_os = "linux")]
            let allocate = snapshot.is_none();
            #[cfg(not(target_os = "linux"))]
            let allocate = true;
            if allocate {
                bytes.try_reserve_exact(capacity).ok()?;
            }
        } else {
            // Buffered bodies have already arrived in full.
            for victim in state.victims(options, charge, &self.key)? {
                state.remove(&victim);
            }
        }
        let key = Arc::new(self.key);
        state.pending.insert(
            key.clone(),
            Fill {
                leader: if disk.is_some() {
                    None
                } else {
                    self.leader.take()
                },
                write_shared: disk.is_none()
                    && storage != Storage::Inline
                    && (self.cache.disk.is_some() || self.cache.hot.get().is_some()),
                stored,
                generation: self.generation,
                deadline,
                error_until,
                refresh_until,
                #[cfg(target_os = "linux")]
                snapshot,
                headers,
                bytes,
                length: length.map(|_| capacity),
                received,
                expires,
                age,
                charge,
            },
        );
        state.deadlines.insert((deadline, key.clone(), true));
        state.bytes.fetch_add(charge, Relaxed);
        self.cache.arm(&mut state);
        drop(state);
        Some(Reservation {
            cache: self.cache.clone(),
            key,
            active: true,
        })
    }
}

// Keep captured storage in State so a timer or write can release the actual
// allocation even when the transport is parked and never polls this reader.
pub(super) struct Reservation {
    cache: Arc<Cache>,
    key: Arc<Key>,
    active: bool,
}

impl Reservation {
    pub(super) fn publish(mut self, body: Body) {
        let _finished;
        let mut state = self.cache.lock();
        if state.owns(&self.key) {
            if Instant::now() < state.pending[&self.key].deadline {
                _finished = state.publish(&self.key, Some(body), &self.cache);
            } else {
                _finished = state.cancel(&self.key);
            }
        }
        self.active = false;
    }

    // Returns whether to keep observing the reader. No read-ahead. Unknown
    // lengths grow geometrically up to available space, never per-object max
    // on the first byte, and never evict additional entries on a failed read.
    pub(super) fn append(&mut self, bytes: &[u8], eof: bool) -> bool {
        let _finished;
        let mut state = self.cache.lock();
        let Some((owner, fill)) = state.pending.get_key_value(&self.key) else {
            self.active = false;
            return false;
        };
        if !Arc::ptr_eq(owner, &self.key) {
            self.active = false;
            return false;
        }
        #[cfg(target_os = "linux")]
        if fill.snapshot.is_some() {
            let fill = state.pending.get_mut(&self.key).unwrap();
            let data = fill.snapshot.as_mut().unwrap();
            let length = fill.length.unwrap();
            if !eof
                && Instant::now() < fill.expires
                && bytes.len() <= length - data.len
                && data.append(bytes).is_ok()
            {
                if data.len < length {
                    return true;
                }
                if data.seal() {
                    let snapshot = fill.snapshot.take().unwrap();
                    _finished =
                        state.publish(&self.key, Some(Body::Snapshot(snapshot)), &self.cache);
                    self.active = false;
                    return false;
                }
            }
            _finished = state.cancel(&self.key);
            self.active = false;
            return false;
        }
        let options = &self.cache.options;
        let used = state.bytes.load(Relaxed);
        let free = options.max_bytes.saturating_sub(used);
        let end = fill.bytes.len().saturating_add(bytes.len());
        let limit = fill.length.unwrap_or(options.max_object_bytes);
        let valid = Instant::now() < fill.expires
            && end <= limit
            && !(eof && fill.length.is_some_and(|n| n != end));
        if valid {
            let fill = state.pending.get_mut(&self.key).unwrap();
            let cap = fill.bytes.capacity();
            let target = end
                .max(cap.saturating_mul(2))
                .min(limit)
                .min(cap.saturating_add(free));
            if end <= cap
                || (target >= end
                    && fill
                        .bytes
                        .try_reserve_exact(target - fill.bytes.len())
                        .is_ok())
            {
                let growth = fill.bytes.capacity() - cap;
                fill.charge += growth;
                fill.bytes.extend_from_slice(bytes);
                let complete = eof || fill.length == Some(end);
                if growth > 0 {
                    state.bytes.fetch_add(growth, Relaxed);
                }
                if !complete {
                    return true;
                }
                _finished = state.publish(&self.key, None, &self.cache);
                self.active = false;
                return false;
            }
        }
        _finished = state.cancel(&self.key);
        self.active = false;
        false
    }
}

impl State {
    fn publish(&mut self, key: &Arc<Key>, body: Option<Body>, cache: &Cache) -> Option<Leader> {
        // Capture the notification before validating the fill. Reading it
        // afterwards could incorrectly acknowledge a concurrent write.
        let checked_at = self
            .epochs
            .as_ref()
            .filter(|_| self.endpoints.len() > 1)
            .and_then(|epochs| epochs.revision(&key.0));
        if self.pending[key].generation != self.generation(key.0) {
            return self.cancel(key);
        }
        let mut fill = self.pending.remove(key).unwrap();
        self.deadlines.remove(&(fill.deadline, key.clone(), true));
        let unused = fill.bytes.capacity() - fill.bytes.len();
        let body = body.unwrap_or_else(|| {
            if cache.disk.is_some()
                || cache
                    .hot
                    .get()
                    .is_some_and(|hot| hot.fits(fill.bytes.len()))
            {
                Body::Shared(fill.bytes.into())
            } else {
                Body::Streamed(fill.bytes.into_boxed_slice())
            }
        });
        if unused > 0 {
            self.bytes.fetch_sub(unused, Relaxed);
        }
        let entry = Arc::new(Entry {
            headers: fill.headers,
            body,
            received: fill.received,
            expires: fill.expires,
            generation: fill.generation,
            refresh_until: fill.refresh_until,
            error_until: fill.error_until,
            age: fill.age,
            budget: self.bytes.clone(),
            charge: fill.charge - unused,
        });
        if fill.write_shared {
            let lease = fill.leader.as_mut().and_then(|leader| leader.shared.take());
            if let (Some(id), Body::Shared(bytes) | Body::Buffered(bytes)) =
                (cache.shared_id(**key, fill.generation), &entry.body)
            {
                let record = disk::Record {
                    headers: entry.headers.clone(),
                    body: bytes.clone(),
                    stored: fill.stored,
                    age: entry.age,
                    lifetime: entry.expires - entry.received,
                    retention: entry.deadline() - entry.received,
                };
                let mut unconfirmed = false;
                if let Some(hot) = cache.hot.get() {
                    match hot.publish(id, lease.as_ref(), &record, entry.expires) {
                        Publication::Superseded => return fill.leader,
                        Publication::Busy => unconfirmed = lease.is_some(),
                        Publication::Current => {}
                    }
                }
                if let Some(disk) = &cache.disk {
                    disk.write_with_lease(id, record, lease);
                } else if let (true, Some(timers), Some(lease)) = (unconfirmed, &self.timers, lease)
                {
                    // Another worker may be copying a large response. Keep
                    // this entry charged and retry once outside the read turn
                    // before releasing a potentially still-useful flight.
                    let hot = cache.hot.get().unwrap().clone();
                    let entry = entry.clone();
                    let _ = timers.schedule_once(Duration::from_millis(1), move |_| {
                        hot.publish(id, Some(&lease), &record, entry.expires);
                    });
                }
                if unconfirmed {
                    return fill.leader;
                }
            } else if lease.is_some_and(|lease| !lease.current()) {
                return fill.leader;
            }
        }
        // Do not install a superseded response locally, even on the worker
        // that served its original client. Keep any existing victim intact.
        self.remove(key);
        self.trim_variants(key.0);
        let order = self.next();
        if self.ready.len() >= cache.options.max_entries {
            let key = **self.lru.peek(self.lru.lru().unwrap());
            self.remove(&key);
        }
        self.deadlines
            .insert((entry.deadline(), key.clone(), false));
        // The slab normally starts at four slots. A small disk front cache
        // can keep replacing the same one or two entries indefinitely.
        if self.lru.capacity() == 0 && cache.options.max_entries < 4 {
            self.lru = LruSlab::with_capacity(cache.options.max_entries as u32);
        }
        let slot = self.lru.insert(key.clone());
        self.ready.insert(
            key.clone(),
            Ready {
                slot,
                order,
                entry,
                checked_at,
            },
        );
        fill.leader
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        if self.active {
            let _finished;
            let mut state = self.cache.lock();
            if state.owns(&self.key) {
                _finished = state.cancel(&self.key);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::CacheConfig;

    fn key(n: u8) -> Key {
        Key([n; 32], [0; 32])
    }

    fn miss(store: &Arc<Cache>, key: Key) -> Miss {
        let Lookup::Miss(miss) = store.lookup(key, Instant::now()) else {
            panic!("expected a fresh miss")
        };
        miss
    }

    fn put(store: &Arc<Cache>, key: Key) {
        miss(store, key)
            .reserve(&[], Some(1))
            .unwrap()
            .publish(Body::Buffered(Arc::from([1])));
    }

    #[cfg(any(target_os = "linux", windows))]
    #[test]
    fn writes_on_either_side_of_publication_revoke_the_first_hit() {
        let memory = crate::cache::shared::tests::mapping();
        let writer = Epochs::attach(&memory).unwrap();
        let store = Cache::new(&Default::default());
        {
            let mut state = store.lock();
            state.epochs = Some(Epochs::attach(&memory).unwrap());
            state.endpoints = Arc::from([0, 1 << 32]);
        }
        let k = key(0);
        let filling = miss(&store, k).reserve(&[], Some(1)).unwrap();
        writer.invalidate(&k.0, &[1 << 32]);
        filling.publish(Body::Buffered(Arc::from([1])));
        assert!(store.lock().ready.is_empty());

        put(&store, k);
        writer.invalidate(&k.0, &[1 << 32]);
        miss(&store, k);
        put(&store, k);
        assert!(matches!(store.lookup(k, Instant::now()), Lookup::Hit(_)));
    }

    #[cfg(any(target_os = "linux", windows))]
    #[test]
    fn an_endpoint_collision_cannot_block_refilling_an_expired_entry() {
        let epochs = Epochs::attach(&crate::cache::shared::tests::mapping()).unwrap();
        let store = Cache::new(&CacheConfig {
            stale_if_error_secs: 60,
            ..Default::default()
        });
        {
            let mut state = store.lock();
            state.epochs = Some(epochs.clone());
            state.endpoints = Arc::from([0, 1 << 32, 2 << 32]);
        }
        put(&store, key(0));
        assert!(matches!(
            store.lookup(key(0), Instant::now()),
            Lookup::Hit(_)
        ));
        let expires = store.lock().ready[&key(0)].entry.expires;
        // The targets share endpoint counter 1. Their notifications
        // occupy separate slots (62 and 63).
        let mut other = [0; 32];
        other[0] = 1;
        epochs.invalidate(&other, &[0]);
        let Lookup::Miss(miss) = store.lookup(key(0), expires) else {
            panic!("expected an expired entry");
        };
        assert!(!miss.stale);
        assert!(miss.reserve(&[], Some(1)).is_some());
    }

    #[test]
    fn restored_stale_windows_expire_independently_and_a_write_revokes_fallback() {
        let store = Cache::new(&CacheConfig {
            ttl_secs: 2,
            stale_while_revalidate_secs: 5,
            stale_if_error_secs: 20,
            ..Default::default()
        });
        let restore = |k, elapsed| {
            miss(&store, k).restore(disk::Record {
                headers: vec![],
                body: Arc::from([1]),
                stored: SystemTime::now() - Duration::from_secs(elapsed),
                lifetime: Duration::from_secs(2),
                retention: Duration::from_secs(22),
                age: Duration::ZERO,
            });
            miss(&store, k)
        };
        let early = restore(key(1), 3);
        assert!(early.stale_reply(true).is_some());
        assert!(early.stale_reply(false).is_some());
        let later = restore(key(2), 10);
        assert!(later.stale_reply(true).is_none());
        assert!(later.stale_reply(false).is_some());
        store.invalidate(key(2).0);
        assert!(later.stale_stream().is_none());
        assert!(later.stale_reply(false).is_none());
        let expired = restore(key(3), 23);
        assert!(!expired.stale);
        assert!(expired.stale_reply(false).is_none());
    }

    #[test]
    fn refreshing_a_full_cache_preserves_unrelated_fresh_entries() {
        let store = Cache::new(&CacheConfig {
            max_entries: 2,
            stale_if_error_secs: 30,
            ..Default::default()
        });
        put(&store, key(1));
        miss(&store, key(2)).restore(disk::Record {
            headers: vec![],
            body: Arc::from([1]),
            stored: SystemTime::now() - Duration::from_secs(3),
            lifetime: Duration::from_secs(2),
            retention: Duration::from_secs(32),
            age: Duration::ZERO,
        });
        assert!(miss(&store, key(2)).stale);
        put(&store, key(2));
        assert!(matches!(
            store.lookup(key(1), Instant::now()),
            Lookup::Hit(_)
        ));
    }

    #[test]
    fn buffered_http1_hits_use_recyclable_fields_and_the_current_age() {
        let store = Cache::new(&CacheConfig {
            ttl_secs: 120,
            ..Default::default()
        });
        put(&store, key(1));
        let received = store.lock().ready[&key(1)].entry.received;
        let response = |secs| {
            let now = received + Duration::from_secs(secs);
            let Lookup::Hit(Reply::Buffered(response)) = store.lookup_http1(key(1), now, &mut None)
            else {
                panic!("expected a buffered cache hit");
            };
            response
        };
        let other = Cache::new(&Default::default());
        let extra = Header {
            name: "X-Site".into(),
            value: "other".into(),
        };
        miss(&other, key(1))
            .reserve(&[extra], Some(1))
            .unwrap()
            .publish(Body::Buffered(Arc::from([2])));
        let Lookup::Hit(Reply::Buffered(other)) =
            other.lookup_http1(key(1), Instant::now(), &mut None)
        else {
            panic!("expected a buffered cache hit");
        };
        assert_eq!(other.headers[0].name, "X-Site");
        let allocation = other.headers.as_ptr();
        recycle_hit_headers(other.headers);

        let first = response(1);
        assert_eq!(first.headers.as_ptr(), allocation);
        assert_eq!(first.headers.len(), 2);
        assert_eq!(first.headers[0].name, "Date");
        assert_eq!(first.headers[1].name, "Age");
        assert_eq!(first.headers[1].value, "1");
        let date = first.headers[0].value.clone();
        recycle_hit_headers(first.headers);
        let second = response(12);
        assert_eq!(second.headers.as_ptr(), allocation);
        assert_eq!(second.headers[0].value, date);
        assert_eq!(second.headers[1].value, "12");
    }

    #[test]
    fn cold_stream_hit_recycles_small_fields_with_a_fresh_age() {
        drop(HIT_HEADERS.take());
        let store = Cache::new(&CacheConfig::default());
        miss(&store, key(1))
            .reserve(&[], Some(1))
            .unwrap()
            .publish(Body::Shared(Arc::from([1])));
        let received = store.lock().ready[&key(1)].entry.received;
        let hit = |secs| {
            let Lookup::Hit(Reply::Stream(reply)) =
                store.lookup(key(1), received + Duration::from_secs(secs))
            else {
                panic!("expected a stream hit")
            };
            reply.headers
        };
        let first = hit(1);
        assert_eq!(first.capacity(), 2);
        recycle_hit_headers(first);
        let spare = HIT_HEADERS.take();
        assert_eq!(spare.capacity(), 4);
        assert!(
            spare
                .iter()
                .all(|h| h.name.is_empty() && h.value.is_empty())
        );
        let allocation = spare.as_ptr();
        HIT_HEADERS.set(spare);
        let next = hit(2);
        assert_eq!(next.as_ptr(), allocation);
        assert_eq!(next[1].name, "Age");
        assert_eq!(next[1].value, "2");
    }

    #[test]
    fn secondary_lookups_reuse_only_scrubbed_storage_across_routes() {
        let source = Cache::new(&CacheConfig::default());
        let target = Cache::new(&CacheConfig::default());
        let k = key(1);
        let private = Header {
            name: "X-Site".into(),
            value: "source".into(),
        };
        miss(&source, k)
            .reserve(&[private], Some(1))
            .unwrap()
            .publish(Body::Buffered(Arc::from([1])));
        miss(&target, k)
            .reserve(&[], Some(1))
            .unwrap()
            .publish(Body::Shared(Arc::from([2])));
        let Lookup::Hit(Reply::Buffered(first)) = source.lookup_http1(k, Instant::now(), &mut None)
        else {
            panic!("expected a buffered hit");
        };
        let allocation = first.headers.as_ptr();
        assert_eq!(first.headers[0].value, "source");
        recycle_hit_headers(first.headers);

        let received = target.lock().ready[&k].entry.received;
        let Lookup::Hit(Reply::Stream(second)) =
            target.lookup(k, received + Duration::from_secs(2))
        else {
            panic!("expected a restored hit");
        };
        assert_eq!(second.headers.as_ptr(), allocation);
        assert_eq!(second.headers.len(), 2);
        assert_eq!(second.headers[0].name, "Date");
        assert_eq!(second.headers[1].name, "Age");
        assert_eq!(second.headers[1].value, "2");
    }

    #[test]
    fn repeated_hits_keep_the_most_recent_slot_without_reordering() {
        let store = Cache::new(&CacheConfig {
            max_entries: 2,
            ..Default::default()
        });
        put(&store, key(1));
        put(&store, key(2));
        let hit = |n| {
            assert!(matches!(
                store.lookup(key(n), Instant::now()),
                Lookup::Hit(_)
            ))
        };
        let order = store.lock().sequence;
        hit(2);
        hit(2);
        assert_eq!(store.lock().sequence, order);
        hit(1);
        hit(1);
        assert_eq!(store.lock().sequence, order + 1);
        put(&store, key(3));
        miss(&store, key(2));
        hit(1);
        hit(3);
        assert_eq!(store.lock().lru.len(), 2);
    }

    #[test]
    fn tiny_route_indexes_stay_within_the_configured_entry_limit() {
        for limit in 1..4 {
            let store = Cache::new(&CacheConfig {
                max_entries: limit,
                ..Default::default()
            });
            for n in 0..16 {
                put(&store, key(n));
                let state = store.lock();
                assert_eq!(state.lru.capacity() as usize, limit);
                assert!(state.ready.contains_key(&key(n)));
            }
        }
    }

    #[test]
    fn rotating_hits_keep_stable_slots_and_evict_in_exact_recency_order() {
        let store = Cache::new(&CacheConfig {
            max_entries: 128,
            ..Default::default()
        });
        for n in 0..128 {
            put(&store, key(n));
        }
        let (slots, capacity) = {
            let state = store.lock();
            let slots: Vec<_> = (0..128).map(|n| state.ready[&key(n)].slot).collect();
            (slots, state.lru.capacity())
        };
        // Visit every slot, including the middle of the list, in a different
        // order than insertion. Leave one half untouched on the last pass.
        let order = |i: usize| (i * 43 % 128) as u8;
        for i in 0..(128 * 3 + 64) {
            let n = order(i);
            assert!(matches!(
                store.lookup(key(n), Instant::now()),
                Lookup::Hit(_)
            ));
            assert_eq!(store.lock().ready[&key(n)].slot, slots[n as usize]);
        }
        for i in 0..128 {
            put(&store, key(128 + i as u8));
            let state = store.lock();
            assert!(!state.ready.contains_key(&key(order(i + 64))));
            assert_eq!(state.ready.len(), 128);
            assert_eq!(state.lru.len(), 128);
            assert_eq!(state.lru.capacity(), capacity);
        }
    }

    #[test]
    fn lru_and_ttl_are_independent_and_hits_never_extend_freshness() {
        let store = Cache::new(&CacheConfig {
            max_entries: 2,
            ..Default::default()
        });
        put(&store, key(1));
        put(&store, key(2));
        let until = store.lock().ready[&key(1)].entry.expires;
        assert!(matches!(
            store.lookup(key(1), until - Duration::from_millis(1)),
            Lookup::Hit(_)
        ));
        put(&store, key(3));
        miss(&store, key(2));
        assert!(matches!(store.lookup(key(1), until), Lookup::Miss(_)));
        assert_eq!(store.lock().lru.len(), 1);
    }

    #[test]
    fn readers_and_unfinished_copies_hold_their_budget_through_eviction() {
        let store = Cache::new(&CacheConfig {
            max_entries: 2,
            max_bytes: 1800,
            max_object_bytes: 640,
            ..Default::default()
        });
        let pending = miss(&store, key(1)).reserve(&[], None).unwrap();
        assert!(matches!(
            store.lookup(key(1), Instant::now()),
            Lookup::Bypass
        ));
        assert!(miss(&store, key(2)).reserve(&[], Some(641)).is_none());
        assert!(miss(&store, key(2)).reserve(&[], Some(640)).is_none());
        drop(pending);
        assert_eq!(store.lock().bytes.load(Relaxed), 0);

        miss(&store, key(1))
            .reserve(&[], Some(640))
            .unwrap()
            .publish(Body::Streamed(vec![1; 640].into_boxed_slice()));
        let Lookup::Hit(Reply::Stream(reader)) = store.lookup(key(1), Instant::now()) else {
            panic!()
        };
        assert!(miss(&store, key(2)).reserve(&[], Some(640)).is_none());
        assert_eq!(store.lock().ready.len(), 1);
        store.invalidate(key(1).0);
        assert!(store.lock().bytes.load(Relaxed) > 0);
        drop(reader);
        assert_eq!(store.lock().bytes.load(Relaxed), 0);
        assert!(miss(&store, key(2)).reserve(&[], Some(640)).is_some());
    }

    #[test]
    fn variant_limit_respects_promotions_and_slots_can_be_rebuilt_after_invalidation() {
        let store = Cache::new(&CacheConfig::default());
        let variant = |n| Key(key(1).0, [n; 32]);
        for n in 0..MAX_VARIANTS as u8 {
            put(&store, variant(n));
        }
        assert!(matches!(
            store.lookup(variant(0), Instant::now()),
            Lookup::Hit(_)
        ));
        put(&store, variant(MAX_VARIANTS as u8));
        miss(&store, variant(1));
        assert_eq!(store.lock().ready.len(), MAX_VARIANTS);
        store.invalidate(key(1).0);
        assert_eq!(store.lock().lru.capacity(), 0);
        put(&store, variant(0));
        assert!(matches!(
            store.lookup(variant(0), Instant::now()),
            Lookup::Hit(_)
        ));
    }

    #[test]
    fn write_invalidates_every_variant_and_both_stages_of_a_fill() {
        let store = Cache::new(&CacheConfig::default());
        let target = key(1).0;
        for n in 0..=MAX_VARIANTS {
            put(&store, Key(target, [n as u8; 32]));
        }
        assert_eq!(store.lock().ready.len(), MAX_VARIANTS);
        miss(&store, key(1));
        let before_headers = miss(&store, Key(target, [201; 32]));
        let before_end = miss(&store, Key(target, [202; 32]))
            .reserve(&[], Some(1))
            .unwrap();
        store.invalidate(target);
        assert!(before_headers.reserve(&[], Some(1)).is_none());
        before_end.publish(Body::Buffered(Arc::from([1])));
        let state = store.lock();
        assert!(state.ready.is_empty() && state.pending.is_empty() && state.lru.is_empty());
        assert_eq!(state.bytes.load(Relaxed), 0);
    }

    #[test]
    fn eviction_plan_includes_the_final_victim_and_skips_pinned_entries() {
        let store = Cache::new(&CacheConfig::default());
        for n in 1..=3 {
            put(&store, key(n));
        }
        let state = store.lock();
        let pinned = state.ready[&key(1)].entry.clone();
        let options = CacheConfig {
            max_bytes: state.bytes.load(Relaxed),
            ..Default::default()
        };
        let charge = state.ready[&key(2)].entry.charge;
        let plan = |bytes| {
            state
                .victims(&options, bytes, &key(4))
                .map(|keys| keys.map(|key| key.0[0]).collect::<Vec<_>>())
        };
        assert_eq!(plan(charge), Some(vec![2]));
        assert_eq!(plan(charge + 1), Some(vec![2, 3]));
        assert_eq!(plan(options.max_bytes), None);
        drop(pinned);
        assert_eq!(plan(options.max_bytes), Some(vec![1, 2, 3]));
    }

    #[test]
    fn failed_admission_is_non_destructive() {
        let store = Cache::new(&CacheConfig {
            max_entries: 128,
            max_bytes: 65536,
            max_object_bytes: 65536,
            ..Default::default()
        });
        for n in 0..64 {
            put(&store, key(n));
        }
        assert!(miss(&store, key(100)).reserve(&[], Some(64512)).is_none());
        assert_eq!(store.lock().ready.len(), 64);
    }

    #[test]
    fn tiny_chunked_fills_do_not_claim_the_entire_budget() {
        let store = Cache::new(&CacheConfig {
            max_bytes: 65536,
            max_object_bytes: 65536,
            ..Default::default()
        });
        put(&store, key(1));
        let slot = miss(&store, key(2)).reserve(&[], None).unwrap();
        assert!(store.lock().bytes.load(Relaxed) < 4096);
        drop(slot);
        assert_eq!(store.lock().ready.len(), 1);
    }

    #[test]
    fn metadata_includes_indexes_and_allocations() {
        let store = Cache::new(&CacheConfig::default());
        put(&store, key(1));
        assert!(store.lock().bytes.load(Relaxed) >= 512);
    }

    #[test]
    fn invalidation_releases_inflight_copies_even_without_a_read() {
        let store = Cache::new(&CacheConfig {
            max_entries: 1,
            ..Default::default()
        });
        let slot = miss(&store, key(1)).reserve(&[], Some(65536)).unwrap();
        store.invalidate(key(1).0);
        assert_eq!(store.lock().bytes.load(Relaxed), 0);
        put(&store, key(1));
        drop(slot);
        assert_eq!(store.lock().ready.len(), 1);
    }

    #[test]
    fn expired_pending_cannot_block_another_key() {
        let store = Cache::new(&CacheConfig {
            max_entries: 1,
            ttl_secs: 1,
            ..Default::default()
        });
        let slot = miss(&store, key(1)).reserve(&[], Some(65536)).unwrap();
        assert!(matches!(
            store.lookup(key(2), Instant::now() + Duration::from_secs(2)),
            Lookup::Miss(_)
        ));
        assert_eq!(store.lock().bytes.load(Relaxed), 0);
        put(&store, key(2));
        drop(slot);
    }

    #[test]
    fn failed_stream_replacement_keeps_the_previous_value_until_commit() {
        let store = Cache::new(&CacheConfig {
            max_entries: 1,
            max_object_bytes: 128,
            ..Default::default()
        });
        put(&store, key(1));
        let mut fill = miss(&store, key(2)).reserve_stream(&[], None).unwrap();
        assert!(fill.append(&[2; 64], false));
        assert!(matches!(
            store.lookup(key(1), Instant::now()),
            Lookup::Hit(_)
        ));
        assert!(!fill.append(&[2; 65], false));
        assert!(matches!(
            store.lookup(key(1), Instant::now()),
            Lookup::Hit(_)
        ));
        let mut fill = miss(&store, key(2)).reserve_stream(&[], Some(64)).unwrap();
        assert!(fill.append(&[2; 32], false));
        drop(fill);
        assert!(matches!(
            store.lookup(key(1), Instant::now()),
            Lookup::Hit(_)
        ));
        let mut fill = miss(&store, key(2)).reserve_stream(&[], None).unwrap();
        assert!(fill.append(&[2; 64], false));
        assert!(!fill.append(&[], true));
        assert!(matches!(
            store.lookup(key(2), Instant::now()),
            Lookup::Hit(_)
        ));
        assert_eq!(store.lock().ready.len(), 1);
    }

    #[test]
    fn failed_stream_growth_cannot_spend_or_evict_a_full_cache() {
        let store = Cache::new(&CacheConfig {
            max_bytes: 4096,
            max_object_bytes: 4096,
            ..Default::default()
        });
        for n in 0..5 {
            put(&store, key(n));
        }
        if let Some(mut slot) = miss(&store, key(9)).reserve_stream(&[], None) {
            assert!(!slot.append(&[0; 4096], false));
        }
        assert_eq!(store.lock().ready.len(), 5);
        assert!(store.lock().pending.is_empty());
    }

    #[test]
    fn delayed_reader_cannot_touch_a_new_fill_for_the_same_key() {
        let store = Cache::new(&CacheConfig::default());
        let mut old = miss(&store, key(1)).reserve_stream(&[], Some(1)).unwrap();
        store.invalidate(key(1).0);
        let mut new = miss(&store, key(1)).reserve_stream(&[], Some(1)).unwrap();
        assert!(!old.append(b"a", false));
        assert!(!new.append(b"b", false));
        assert_eq!(store.lock().ready[&key(1)].entry.body.bytes(), b"b");
    }

    #[test]
    fn a_full_cache_does_not_preemptively_evict_for_a_future_stream() {
        let store = Cache::new(&CacheConfig {
            max_entries: 2,
            max_bytes: 1600,
            max_object_bytes: 128,
            ..Default::default()
        });
        for n in 1..=2 {
            let mut slot = miss(&store, key(n)).reserve_stream(&[], Some(1)).unwrap();
            assert!(!slot.append(&[n], false));
        }
        assert_eq!(store.lock().ready.len(), 2);
    }

    #[test]
    fn stream_commit_evicts_the_oldest_at_completion() {
        let store = Cache::new(&CacheConfig {
            max_entries: 2,
            ..Default::default()
        });
        put(&store, key(1));
        put(&store, key(2));
        let mut next = miss(&store, key(3)).reserve_stream(&[], Some(1)).unwrap();
        assert!(matches!(
            store.lookup(key(1), Instant::now()),
            Lookup::Hit(_)
        ));
        assert!(!next.append(&[3], false));
        miss(&store, key(2));
        assert_eq!(store.lock().ready.len(), 2);
    }

    #[test]
    fn one_worker_timer_reclaims_idle_entries_and_parked_readers() {
        let timers = TimerService::new();
        let worker = crate::ExchangeContext::new(
            aeg_maia::net::Connector::new(),
            timers.clone(),
            &crate::HttpConfig::default(),
        );
        let store = Cache::new(&CacheConfig {
            ttl_secs: 1,
            ..Default::default()
        });
        store.start(&worker);
        let mut slot = miss(&store, key(1))
            .reserve_stream(&[], Some(65536))
            .unwrap();
        assert!(slot.append(&[1; 128], false));
        put(&store, key(2));
        assert_eq!(timers.len(), 1);
        let until = store.lock().deadlines.last().unwrap().0;
        // No lookup, upstream activity or driver poll may be needed to
        // release either allocation. Allow for the timer wheel's rounding.
        std::thread::sleep(
            until.saturating_duration_since(Instant::now()) + Duration::from_millis(3),
        );
        for _ in 0..8 {
            if timers.is_empty() {
                break;
            }
            timers.dispatch(1);
        }
        assert!(timers.is_empty());
        assert_eq!(store.lock().bytes.load(Relaxed), 0);
        assert!(store.lock().pending.is_empty());
        assert!(store.lock().ready.is_empty());
        assert!(!slot.append(&[2; 128], false));
    }

    #[test]
    fn streamed_growth_charges_capacity_then_returns_unused_bytes() {
        let store = Cache::new(&CacheConfig {
            max_object_bytes: 4096,
            max_bytes: 8192,
            ..Default::default()
        });
        let mut slot = miss(&store, key(1)).reserve_stream(&[], None).unwrap();
        let metadata = store.lock().bytes.load(Relaxed);
        assert!(slot.append(&[1; 1024], false));
        assert!(slot.append(&[2], false));
        assert_eq!(store.lock().bytes.load(Relaxed), metadata + 2048);
        assert!(!slot.append(&[], true));
        assert_eq!(store.lock().bytes.load(Relaxed), metadata + 1025);
        let mut pinned = None;
        assert!(matches!(
            store.lookup_http1(key(1), Instant::now(), &mut pinned),
            Lookup::Hit(_)
        ));
        store.invalidate(key(1).0);
        assert_eq!(store.lock().bytes.load(Relaxed), metadata + 1025);
        drop(pinned);
        assert_eq!(store.lock().bytes.load(Relaxed), 0);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn immutable_snapshot_is_charged_until_last_native_reader_drops() {
        use std::os::unix::fs::FileExt;
        let size = 256 * 1024;
        let store = Cache::new(&CacheConfig {
            max_object_bytes: size,
            ..Default::default()
        });
        let mut slot = miss(&store, key(1))
            .reserve_file(&[], Some(size as u64))
            .unwrap();
        assert!(!slot.append(&vec![b'x'; size], false));
        let entry = store.lock().ready[&key(1)].entry.clone();
        let mut a = SnapshotReader::new(entry.clone());
        let mut b = SnapshotReader::new(entry);
        assert!(a.file().write_at(b"y", 0).is_err());
        a.set_offset((size - 1) as u64);
        let mut bytes = [0; 2];
        assert_eq!(std::io::Read::read(&mut a, &mut bytes).unwrap(), 1);
        assert_eq!(std::io::Read::read(&mut b, &mut bytes).unwrap(), 2);
        assert_eq!(bytes, *b"xx");
        store.invalidate(key(1).0);
        drop(a);
        assert!(store.lock().bytes.load(Relaxed) >= size);
        drop(b);
        assert_eq!(store.lock().bytes.load(Relaxed), 0);
    }
}
