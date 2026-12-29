//! One bounded LRU per route. Ready entries and unfinished response copies
//! share both limits. Cache pressure never blocks an ordinary response.

#[cfg(target_os = "linux")]
mod snapshot;
use super::{Cache, Key, Target, disk, flight::Leader, freshness, shared::Epochs};
use crate::types::{
    MAX_HEADERS, MAX_RESPONSE_HEADER_BYTES, current_http_date, forbidden_response_header, is_token,
    valid_h2_h3_field,
};
use crate::{Header, Reply, Response, StreamResponse};
use aeg_maia::timer::{TimerId, TimerService};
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
        let mut headers = Vec::with_capacity(self.headers.len() + 1);
        headers.extend_from_slice(&self.headers);
        let age = self
            .age
            .saturating_add(now.saturating_duration_since(self.received));
        headers.push(Header {
            name: "Age".into(),
            value: age.as_secs().to_string(),
        });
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
    write_disk: bool,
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
    order: u64,
    entry: Arc<Entry>,
    checked_at: Option<NonZeroU64>,
}

#[derive(Default)]
pub(super) struct State {
    ready: BTreeMap<Arc<Key>, Ready>,
    lru: BTreeMap<u64, Arc<Key>>,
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
        if let Some((key, Ready { order, entry, .. })) = self.ready.remove_entry(key) {
            self.lru.remove(&order);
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
    ) -> Option<Vec<Arc<Key>>> {
        let available = options.max_bytes.checked_sub(charge)?;
        let mut used = self.bytes.load(Relaxed);
        let slots = self.ready.len() + self.pending.len();
        let mut victims = Vec::new();
        if used <= available && slots < options.max_entries {
            return Some(victims);
        }
        // A completed refresh replaces its own stale slot first. Readers
        // can still pin the old allocation after its slot is reclaimed.
        let old = self.ready.get_key_value(replacing).map(|(key, _)| key);
        let others = self.lru.values().filter(|key| key.as_ref() != replacing);
        for key in old.into_iter().chain(others).take(MAX_EVICTIONS) {
            let entry = &self.ready[key].entry;
            if Arc::strong_count(entry) == 1 {
                used = used.saturating_sub(entry.charge);
            } else if key.as_ref() != replacing {
                continue;
            }
            victims.push(key.clone());
            if used <= available && slots - victims.len() < options.max_entries {
                return Some(victims);
            }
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
        // One or two endpoints are cheap to check directly. For larger
        // groups, read the notification BEFORE scanning. A concurrent write
        // then either participates in this scan or forces the next one.
        // Misses and expired entries must use the current full generation
        // for refill, even if only a colliding target changed a counter.
        if let Some(hit) = ready
            .as_deref_mut()
            .filter(|hit| self.endpoints.len() > 2 && now < hit.entry.expires)
        {
            let revision = NonZeroU64::new(epochs.revision(&key.0).wrapping_add(1));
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
            self.disk_scope.get_or_init(|| self.namespace(worker));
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
        let order = state.next();
        let (generation, ready) = state.lookup_generation(&key, now);
        let mut stale = false;
        if let Some(Ready {
            order: tick, entry, ..
        }) = ready
        {
            if entry.generation != generation || now >= entry.deadline() {
                state.remove(&key);
            } else if now < entry.expires {
                let previous = std::mem::replace(tick, order);
                let hit = entry.clone();
                let shared_key = state.lru.remove(&previous).unwrap();
                state.lru.insert(order, shared_key);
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
        Self::invalidate_locked(&mut self.lock(), target, &mut finished);
    }

    fn invalidate_locked(state: &mut State, target: Target, finished: &mut Vec<Leader>) {
        if let Some(epochs) = &state.epochs {
            epochs.invalidate(&target, &state.endpoints);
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
            Cache::invalidate_locked(&mut state, self.key.0, &mut finished);
        }
    }

    pub(super) fn restore(&mut self, record: disk::Record) {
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
        let capacity = usize::try_from(length.unwrap_or(0)).ok()?;
        if capacity > options.max_object_bytes
            || fields.len() > MAX_HEADERS - 6 + usize::from(disk.is_some())
        {
            self.withdraw();
            return None;
        }
        // Leave room for the additional Age field and framing on every wire
        // version, even if the original response barely fit on one of them.
        let mut bytes = 0usize;
        for field in fields {
            bytes = bytes.checked_add(field.name.len() + field.value.len() + 4)?;
            if bytes > MAX_RESPONSE_HEADER_BYTES - 544 + 48 * usize::from(disk.is_some())
                || !is_token(&field.name)
                || forbidden_response_header(&field.name)
                || !valid_h2_h3_field(&field.name, &field.value)
            {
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
        // The key allocation, Arc control blocks, Entry/Fill, two ordered
        // indexes plus the deadline set (including sparse nodes), and allocator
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
                write_disk: disk.is_none()
                    && storage != Storage::Inline
                    && self.cache.disk.is_some(),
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
        if self.pending[key].generation != self.generation(key.0) {
            return self.cancel(key);
        }
        let fill = self.pending.remove(key).unwrap();
        self.deadlines.remove(&(fill.deadline, key.clone(), true));
        self.remove(key);
        self.trim_variants(key.0);
        let order = self.next();
        let unused = fill.bytes.capacity() - fill.bytes.len();
        let body = body.unwrap_or_else(|| {
            if cache.disk.is_some() {
                Body::Shared(fill.bytes.into())
            } else {
                Body::Streamed(fill.bytes.into_boxed_slice())
            }
        });
        if unused > 0 {
            self.bytes.fetch_sub(unused, Relaxed);
        }
        // Commit a slot replacement only once the body is complete.
        if self.ready.len() >= cache.options.max_entries {
            let key = **self.lru.values().next().unwrap();
            self.remove(&key);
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
        if fill.write_disk {
            if let (Some(disk), Some(id), Body::Shared(bytes) | Body::Buffered(bytes)) = (
                &cache.disk,
                cache.disk_id(**key, fill.generation),
                &entry.body,
            ) {
                disk.write(
                    id,
                    disk::Record {
                        headers: entry.headers.clone(),
                        body: bytes.clone(),
                        stored: fill.stored,
                        age: entry.age,
                        lifetime: entry.expires - entry.received,
                        retention: entry.deadline() - entry.received,
                    },
                );
            }
        }
        self.deadlines
            .insert((entry.deadline(), key.clone(), false));
        self.lru.insert(order, key.clone());
        self.ready.insert(
            key.clone(),
            Ready {
                order,
                entry,
                checked_at: None,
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
