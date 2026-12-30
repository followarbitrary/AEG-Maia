//! Worker-local QUIC v1 server over core-owned UDP listeners.
//!
//! [Server] authenticates datagrams, manages connections and schedules
//! reliable streams. [Application] defines the protocol carried by them.
//! Supply a TLS 1.3 server configuration with the intended ALPN identifiers.
//! The worker calls [Server::tick] and forwards readiness and drain signals.
mod application;
mod cid;
#[cfg(feature = "quic-client")]
mod client;
#[cfg(feature = "quic-client")]
pub use client::{Client, MAX_CLIENT_BIDI_STREAMS};
mod connection;
mod early;
mod flows;
mod handshake;
mod packet;
mod params;
mod reassembly;
mod recovery;
mod relay;
pub(super) use relay::Relay;
#[cfg(target_os = "linux")]
pub(crate) use relay::inbox_alive;
#[cfg(any(target_os = "linux", windows))]
pub(crate) use relay::{Handoff, LocalInbox, RELAY_MODULE, Target, UpgradeTarget};
#[cfg(test)]
mod wire_tests;

pub use application::{Action, Application, Budget, Context, Input, Output};
pub use flows::WRITE_QUANTUM;
pub use packet::{put, varint};

use super::datagram::{RECEIVE_BATCH, Received};
use super::{Connector, DatagramSocket};
use crate::memory::ConnectionTableReclaim;
use crate::timer::{TimerId, TimerService};
use connection::Connection;
use packet::Level;
use std::collections::{HashMap, VecDeque};
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};
use std::task::{Wake, Waker};
use std::time::Instant;

// Keep 8 random bytes per connection in addition to the listener label.
type Cid = [u8; 16];
type Ready = Arc<Mutex<VecDeque<Cid>>>;
const BATCH: usize = 64;
// Give a lone busy connection an ACK and a chance to consume input
// before a full receive batch. Shared listeners still amortize dispatch.
const FEEDBACK_BATCH: usize = 8;
// Keep shared kernel intake in step with the worker's per-turn peer limit.
const SHARED_BATCH: usize = 16;
// Peer messages can each contain a batch. Bound the per-queue inbox and
// service it in one turn while leaving half the normal budget for UDP.
const SHARED_INBOX: usize = BATCH / 2;
#[cfg(windows)]
pub(crate) const SHARED_MESSAGES: usize = SHARED_INBOX / SHARED_BATCH;
const MAX_PAYLOAD: usize = 1472;
type Datagram = Received<{ MAX_PAYLOAD + 1 }>;
// Leave space for upload bursts while driving application work between
// receive batches. The kernel applies its own per-socket cap.
// Winsock receives one datagram per call. Leave enough space for concurrent
// clients consuming their initial upload credit while a worker drains a batch.
#[cfg(windows)]
const RECEIVE_BUFFER: usize = 8 << 20;
#[cfg(not(windows))]
const RECEIVE_BUFFER: usize = 2 << 20;

fn retry_datagram(error: &io::Error) -> bool {
    #[cfg(windows)]
    {
        use windows_sys::Win32::Networking::WinSock::{WSAENETRESET, WSAENOBUFS};
        // Winsock can report a prior datagram's ICMP failure on a later
        // operation. That or temporary buffer pressure must not kill a worker.
        if matches!(error.raw_os_error(), Some(WSAENETRESET | WSAENOBUFS)) {
            return true;
        }
    }
    error.kind() == io::ErrorKind::WouldBlock || super::socket_interrupted(error)
}

/// Default bidirectional stream limit for inbound and outbound connections.
pub const DEFAULT_CONCURRENT_BIDI_STREAMS: usize = 128;
/// Largest supported bidirectional stream limit per connection.
pub const MAX_CONCURRENT_BIDI_STREAMS: usize = 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct Route {
    socket: usize,
    peer: SocketAddr,
    local: Option<IpAddr>,
}

/// Limits for a set of listeners driven by the same worker. Timeouts are
/// expressed in milliseconds. A zero stream count allows unlimited reuse.
#[derive(Clone, Copy, Debug)]
pub struct Config {
    pub max_connections: usize,
    pub handshake_timeout_ms: u64,
    pub idle_timeout_ms: u64,
    pub keep_alive_timeout_ms: u64,
    pub drain_timeout_ms: u64,
    pub max_bidi_total: usize,
}

struct Service<A> {
    config: Config,
    app: A,
    tls: Arc<rustls::ServerConfig>,
}

struct Signal {
    id: Cid,
    ready: Ready,
    queued: AtomicBool,
}

impl Wake for Signal {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }
    fn wake_by_ref(self: &Arc<Self>) {
        if !self.queued.swap(true, Ordering::AcqRel) {
            self.ready.lock().unwrap().push_back(self.id);
        }
    }
}

struct Entry<A: Application> {
    conn: Connection<A>,
    signal: Arc<Signal>,
    timer: Option<TimerId>,
}

impl<A: Application> Entry<A> {
    fn arm(&mut self, timers: &TimerService, at: Instant) -> Result<(), crate::timer::TimerError> {
        if let Some(timer) = self.timer {
            if timers.reset_at(timer, at)? {
                return Ok(());
            }
        }
        let signal = self.signal.clone();
        self.timer = Some(timers.schedule_at(at, move |_| signal.wake_by_ref())?);
        Ok(())
    }
}

/// A worker's UDP dispatch table, connection state and deadline queue.
pub struct Server<A: Application> {
    service: Service<A>,
    sockets: Vec<DatagramSocket>,
    datagrams: Vec<Datagram>,
    pending_queues: Vec<usize>,
    #[cfg(target_os = "linux")]
    batched: Vec<bool>,
    forward_datagrams: bool,
    attached_relays: Vec<usize>,
    relays_drained: bool,
    cursor: usize,
    timers: TimerService,
    ready: Ready,
    ready_ids: Vec<Cid>,
    send_scratch: connection::SendScratch,
    connections: HashMap<Cid, Entry<A>>,
    // Additional advertised IDs point to the stable scheduler key.
    aliases: HashMap<Cid, Cid>,
    reclaim: ConnectionTableReclaim,
    // Client-chosen Initial CIDs are meaningful only on their original path.
    initial: HashMap<(Route, Vec<u8>), Cid>,
    draining: bool,
    more: bool,
    capacity_rejections: u64,
}

impl Connector {
    /// Use the prepared QUIC identity and handshake deadline for this worker.
    pub fn quic_server_with_context<A: Application>(
        &self,
        module: &str,
        mut config: Config,
        tls: &super::tls::QuicTlsContext,
        app: A,
        timers: TimerService,
    ) -> Server<A> {
        config.handshake_timeout_ms = tls.handshake_timeout_ms();
        self.quic_server(module, config, tls.server_config().clone(), app, timers)
    }

    /// Drive all UDP listeners assigned to this module and worker as one
    /// QUIC endpoint. Modules with mixed UDP protocols can instead select
    /// all queues of each QUIC listener with [Connector::udp_listeners] and
    /// use [Server::new].
    pub fn quic_server<A: Application>(
        &self,
        module: &str,
        config: Config,
        tls: Arc<rustls::ServerConfig>,
        app: A,
        timers: TimerService,
    ) -> Server<A> {
        let sockets = self
            .udp
            .iter()
            .filter(|(binding, _)| binding.module == module)
            .map(|(_, socket)| socket.clone())
            .collect();
        Server::new(config, tls, app, sockets, timers)
    }
}

impl<A: Application> Server<A> {
    /// Attach listeners assigned to this worker. A worker with no sockets
    /// stays inert and can participate in lifecycle callbacks normally.
    /// On activation, request a 2 MiB UDP receive buffer per listener
    /// (8 MiB on Windows, 32 MiB for shared Winsock queues).
    /// Larger queues are kept. This kernel queue is
    /// independent of the per-connection application buffer budget.
    pub fn new(
        config: Config,
        tls: Arc<rustls::ServerConfig>,
        app: A,
        sockets: Vec<DatagramSocket>,
        timers: TimerService,
    ) -> Self {
        // Handoff plans are fixed before module startup. Dedicated queues
        // may receive migrated traffic even in the initial generation. Keep
        // their normal adaptive budget until sharing or a handoff is needed.
        let mut forward_datagrams = false;
        let mut attached_relays = Vec::new();
        for (index, socket) in sockets.iter().enumerate() {
            if let Some(relay) = socket.relay() {
                relay.attach();
                attached_relays.push(index);
                forward_datagrams |= relay.has_routes();
            }
        }
        Self {
            service: Service { config, tls, app },
            datagrams: Vec::new(),
            pending_queues: (0..sockets.len()).collect(),
            #[cfg(target_os = "linux")]
            batched: vec![false; sockets.len()],
            sockets,
            forward_datagrams,
            attached_relays,
            relays_drained: false,
            cursor: 0,
            timers,
            ready: Ready::default(),
            ready_ids: Vec::new(),
            send_scratch: connection::SendScratch::default(),
            connections: HashMap::new(),
            aliases: HashMap::new(),
            reclaim: ConnectionTableReclaim::default(),
            initial: HashMap::new(),
            draining: false,
            more: false,
            capacity_rejections: 0,
        }
    }

    #[cfg(test)]
    fn receive(
        &mut self,
        admit: &mut impl FnMut(SocketAddr) -> Option<A::Budget>,
        route: Route,
        data: &[u8],
        now: Instant,
    ) {
        self.receive_in_place(admit, route, &mut data.to_vec(), now)
    }

    fn receive_in_place(
        &mut self,
        admit: &mut impl FnMut(SocketAddr) -> Option<A::Budget>,
        route: Route,
        mut data: &mut [u8],
        now: Instant,
    ) {
        let datagram_size = data.len();
        let mut destination = None;
        let mut credit = datagram_size;
        while let Some((header, protected, next)) = packet::split_packet(data, size_of::<Cid>()) {
            // A coalesced datagram belongs to one connection. Count the
            // complete UDP payload once, after authenticating a packet.
            if *destination.get_or_insert(header.dcid) != header.dcid {
                return;
            }
            data = next;
            let initial = header.level == Level::Initial;
            if initial && (datagram_size < 1200 || !header.token.is_empty()) {
                return;
            }
            let existing = match self.connections.get_mut(header.dcid) {
                None if header.level == Level::Application && !header.zero_rtt() => self
                    .aliases
                    .get(header.dcid)
                    .and_then(|cid| self.connections.get_mut(cid)),
                None if initial || header.zero_rtt() => self
                    .initial
                    .get(&(route, header.dcid.to_vec()))
                    .and_then(|cid| self.connections.get_mut(cid)),
                entry => entry,
            };
            let config = &self.service.config;
            let mut route = route;
            let (entry, decoded) = if let Some(entry) = existing {
                let active = entry.conn.route;
                if active != route {
                    // Early keys are scoped to the handshake path. The next
                    // packet can independently authenticate a 1-RTT probe.
                    if header.zero_rtt() {
                        continue;
                    }
                    if header.level != Level::Application || active.local != route.local {
                        return;
                    }
                    // A changed source tuple can hash to a different SO_REUSEPORT
                    // queue. Keep sending on the original listener, never another
                    // service or destination address.
                    if active.socket != route.socket {
                        let relay = |i: usize| self.sockets.get(i)?.relay();
                        if !relay(active.socket)
                            .zip(relay(route.socket))
                            .is_some_and(|(a, b)| a.same_listener(b))
                        {
                            return;
                        }
                        route.socket = active.socket;
                    }
                }
                if now >= entry.conn.deadline(config) {
                    entry.signal.wake_by_ref();
                    return;
                }
                if header.zero_rtt() {
                    if entry
                        .conn
                        .receive_early(&header, protected, &mut credit, &self.service, now)
                    {
                        entry.signal.wake_by_ref();
                    }
                    continue;
                }
                let Some(decoded) = entry.conn.open(&header, protected) else {
                    continue;
                };
                (entry, decoded)
            } else {
                // A coalesced Initial can follow 0-RTT. Skip just this
                // packet until keys are available (RFC 9000 §12.2).
                if header.zero_rtt() {
                    continue;
                }
                if !initial || self.draining || header.dcid.len() < 8 {
                    return;
                }
                if self.connections.len() >= config.max_connections {
                    self.capacity_rejections = self.capacity_rejections.saturating_add(1);
                    return;
                }
                let keys = packet::initial(header.dcid);
                let Some(decoded) = packet::open_in_place(&header, protected, &keys.remote, 0)
                else {
                    return;
                };
                let Some(lease) = admit(route.peer) else {
                    self.capacity_rejections = self.capacity_rejections.saturating_add(1);
                    return;
                };
                let mut id = Cid::default();
                if self
                    .service
                    .tls
                    .crypto_provider()
                    .secure_random
                    .fill(&mut id)
                    .is_err()
                {
                    return;
                }
                if let Some(relay) = self
                    .sockets
                    .get(route.socket)
                    .and_then(DatagramSocket::relay)
                {
                    id[8..].copy_from_slice(&relay.label());
                }
                if self.connections.contains_key(&id) || self.aliases.contains_key(&id) {
                    return;
                }
                let Ok(conn) = Connection::new(self, route, id, &header, keys, lease, now) else {
                    return;
                };
                let signal = Arc::new(Signal {
                    id,
                    ready: self.ready.clone(),
                    queued: AtomicBool::new(false),
                });
                self.initial.insert((route, conn.original.clone()), id);
                self.aliases.insert(id, id);
                (
                    self.connections.entry(id).or_insert(Entry {
                        conn,
                        signal,
                        timer: None,
                    }),
                    decoded,
                )
            };
            entry.conn.receive_on(
                route,
                &header,
                decoded,
                std::mem::take(&mut credit),
                &self.service,
                now,
            );
            entry.conn.sync_ids(&mut self.aliases, &self.service);
            entry.signal.wake_by_ref();
        }
    }

    fn receive_datagrams(
        &mut self,
        slots: &mut [Datagram],
        admit: &mut impl FnMut(SocketAddr) -> Option<A::Budget>,
    ) -> io::Result<()> {
        let mut budget = FEEDBACK_BATCH;
        let mut first = true;
        let mut shared_budget = SHARED_BATCH;
        // A busy Winsock reader can feed a second batch without another
        // worker poll. Stay within one follower's inbox, preserve rotation
        // for multiple listeners and leave time for local connection work.
        #[cfg(windows)]
        if self.more && self.sockets.len() == 1 && !self.draining && self.ready_ids.len() < BATCH {
            shared_budget = SHARED_INBOX;
        }
        let mut saturated = false;
        let mut batch = relay::Batch::default();
        // Count only our own queues, including those that didn't fit in
        // the previous receive turn. Leave the single-socket fast path alone.
        #[cfg(target_os = "linux")]
        let (receive_budget, per_queue) = if self.sockets.len() > 1 {
            let ready = self.sockets.iter().filter(|s| s.readable()).count();
            // Let busy private queues collect more requests per connection
            // when the last turn exhausted a slice or its receive budget.
            // Check the previous ready list before tick reuses it. Don't
            // increase intake if the connection scheduler also hit its cap.
            let busy = ready > 1
                && self.more
                && (2..BATCH).contains(&self.ready_ids.len())
                && !self.draining
                && !self.forward_datagrams;
            let total = if busy { 2 * BATCH } else { BATCH };
            (total, total.div_ceil(ready.max(1)).max(FEEDBACK_BATCH))
        } else {
            (BATCH, BATCH)
        };
        #[cfg(not(target_os = "linux"))]
        let receive_budget = BATCH;
        let start = self.cursor;
        for offset in 0..self.sockets.len() {
            let index = (start + offset) % self.sockets.len();
            // Keep visiting later inboxes when shared input is exhausted,
            // but resume kernel reads at the next queue on the next tick.
            if shared_budget != 0 {
                self.cursor = (index + 1) % self.sockets.len();
            }
            // A worker can own several queues. Only prepare recvmmsg
            // descriptors up front for a queue that was busy last turn.
            #[cfg(target_os = "linux")]
            let mut burst = std::mem::take(&mut self.batched[index]);
            #[cfg(not(target_os = "linux"))]
            let mut burst = false;
            let socket = &self.sockets[index];
            let revoked = self.draining && !socket.is_receiving();
            let relay = socket.relay();
            let shared = !revoked && relay.is_some_and(Relay::shared);
            let forward = !revoked
                && relay.is_some_and(|r| {
                    r.has_siblings() || (self.forward_datagrams && r.has_routes())
                });
            let pending = relay.is_some_and(Relay::pending);
            #[cfg(windows)]
            let read_udp = !shared || self.draining || relay.unwrap().reads_shared_queue();
            #[cfg(not(windows))]
            let read_udp = true;
            // A reserved group can put several hot queues on one worker.
            // Share a turn between them, but keep the full budget for a
            // lone reader. Peer inboxes are independent of UDP readiness.
            #[cfg(target_os = "linux")]
            let mut slice = if !shared && !revoked && self.sockets.len() > 1 {
                if !socket.take_readable() && !pending {
                    continue;
                }
                per_queue
            } else {
                BATCH
            };
            #[cfg(not(target_os = "linux"))]
            let mut slice = BATCH;
            let mut inbox = if revoked {
                relay::FORWARD_BATCH
            } else if shared || pending {
                SHARED_INBOX
            } else {
                0
            };
            while budget != 0 && slice != 0 {
                // Drain the bounded peer inbox before reading more shared UDP.
                // Released generations keep their independent inbox budget.
                let mut limit = slots.len().min(budget).min(slice);
                let forwarded = if inbox != 0 {
                    limit = limit.min(inbox);
                    self.sockets[index]
                        .relay()
                        .map_or(0, |r| r.receive(&mut slots[..limit]))
                } else {
                    0
                };
                let from_inbox = forwarded != 0;
                let received = if from_inbox {
                    inbox = if forwarded < limit {
                        0
                    } else {
                        inbox - forwarded
                    };
                    Ok(forwarded)
                } else if revoked || !read_udp || (shared && shared_budget == 0) {
                    break;
                } else {
                    inbox = 0;
                    if !burst {
                        limit = 1;
                    }
                    if shared {
                        limit = limit.min(shared_budget);
                    }
                    self.sockets[index].recv_batch(&mut slots[..limit])
                };
                match received {
                    Ok(count) => {
                        // The ownership lock is released before invoking any
                        // application code. Oversized datagrams still cost a slot.
                        budget -= count;
                        slice -= count;
                        saturated |= slice == 0;
                        if shared && !from_inbox {
                            shared_budget -= count;
                        }
                        burst = count == limit;
                        #[cfg(target_os = "linux")]
                        if !from_inbox && count > 1 {
                            self.batched[index] = true;
                        }
                        for slot in &mut slots[..count] {
                            if slot.len >= slot.bytes.len() {
                                continue;
                            }
                            // Use the source of this batch even if ownership changed
                            // after recv_batch. Never route an inbox packet twice.
                            if forward
                                && !from_inbox
                                && self.sockets[index]
                                    .relay()
                                    .is_some_and(|r| r.forward(slot, &mut batch))
                            {
                                continue;
                            }
                            let data = &mut slot.bytes[..slot.len];
                            if let Some(reply) = packet::negotiate(data) {
                                if !self.draining {
                                    let _ = self.sockets[index]
                                        .send_from_to(&reply, slot.local, slot.peer);
                                }
                                continue;
                            }
                            self.receive_in_place(
                                admit,
                                Route {
                                    socket: index,
                                    peer: slot.peer,
                                    local: slot.local,
                                },
                                data,
                                Instant::now(),
                            );
                        }
                        // A short nonblocking recvmmsg already probed for
                        // another packet. Level-triggered epoll covers new
                        // arrivals. A one-packet fallback proves nothing.
                        #[cfg(target_os = "linux")]
                        if !from_inbox && count < limit && self.sockets[index].can_batch() {
                            break;
                        }
                    }
                    Err(e)
                        if retry_datagram(&e)
                            || matches!(
                                e.kind(),
                                io::ErrorKind::ConnectionRefused | io::ErrorKind::ConnectionReset
                            ) =>
                    {
                        break;
                    }
                    // Winsock discards the remainder of an oversized datagram
                    // and reports WSAEMSGSIZE instead of a truncated success.
                    #[cfg(windows)]
                    Err(e)
                        if e.raw_os_error()
                            == Some(windows_sys::Win32::Networking::WinSock::WSAEMSGSIZE) =>
                    {
                        budget -= 1;
                        if shared {
                            shared_budget -= 1;
                        }
                    }
                    Err(e) => return Err(e),
                }
                // An oversized packet also consumes a slot. End the first
                // batch even when its last read returned WSAEMSGSIZE.
                #[cfg(windows)]
                if shared && !from_inbox && shared_budget == SHARED_BATCH {
                    batch.flush(self.sockets[index].relay().unwrap());
                }
                if first && budget == 0 {
                    first = false;
                    if shared || from_inbox || self.ready.lock().unwrap().len() != 1 {
                        budget = receive_budget - FEEDBACK_BATCH;
                    }
                }
            }
            if forward {
                batch.flush(self.sockets[index].relay().unwrap());
            }
            // A released queue can still hold a larger same-generation
            // batch. Its remaining packets cannot trigger UDP readiness.
            if revoked && pending {
                saturated |= self.sockets[index].relay().is_some_and(Relay::pending);
            }
            if budget == 0 {
                break;
            }
        }
        self.more = saturated || budget == 0 || shared_budget == 0;
        Ok(())
    }

    /// Process a bounded batch. Only a new authenticated Initial can
    /// request admission. Returning None silently drops that attempt.
    pub fn tick(
        &mut self,
        mut admit: impl FnMut(SocketAddr) -> Option<A::Budget>,
    ) -> Result<Vec<A::Event>, String> {
        // Tune each newly granted queue once. A stalled handoff on another
        // queue must not delay this one or change the active generation's socket.
        if !self.pending_queues.is_empty() {
            self.pending_queues.retain(|&index| {
                let socket = &self.sockets[index];
                if !socket.is_receiving() {
                    return true;
                }
                // A shared Windows queue absorbs the initial upload credit
                // of all workers while its reader also runs local streams.
                let mut target = RECEIVE_BUFFER;
                if cfg!(windows) && socket.relay().is_some_and(Relay::shared) {
                    target = 32 << 20;
                }
                let _ = socket.grow_receive_buffer(target);
                false
            });
        }
        // Borrow the same payload allocation for every listener and turn.
        let mut slots = std::mem::take(&mut self.datagrams);
        if slots.is_empty() && !self.sockets.is_empty() {
            slots.resize_with(RECEIVE_BATCH, Datagram::default);
        }
        let received = self.receive_datagrams(&mut slots, &mut admit);
        self.datagrams = slots;
        received.map_err(|e| format!("QUIC UDP receive: {e}"))?;
        // Primary and Initial indices hold one entry per connection. Their keys and
        // queued signals stay valid when large inline connections move.
        if let Some(target) = self.reclaim.target(
            self.connections.len(),
            self.connections.capacity().max(self.initial.capacity()),
        ) {
            self.connections.shrink_to(target);
            self.aliases.shrink_to(target.saturating_mul(3));
            self.initial.shrink_to(target);
            self.ready.lock().unwrap().shrink_to(target);
        }
        {
            let mut ready = self.ready.lock().unwrap();
            let n = ready.len().min(BATCH);
            self.ready_ids.clear();
            self.ready_ids.extend(ready.drain(..n));
        }
        let mut events = Vec::new();
        for &id in &self.ready_ids {
            let Some(entry) = self.connections.get_mut(&id) else {
                continue;
            };
            entry.signal.queued.store(false, Ordering::Release);
            let waker = Waker::from(entry.signal.clone());
            let now = Instant::now();
            let next = entry.conn.drive_with_scratch(
                &self.service,
                |route, packet| {
                    self.sockets[route.socket].send_from_to(packet, route.local, route.peer)
                },
                now,
                &waker,
                &mut events,
                &mut self.send_scratch,
            );
            if let Some(at) = next.filter(|at| *at > now) {
                entry
                    .arm(&self.timers, at)
                    .map_err(|e| format!("QUIC timer: {e}"))?;
                continue;
            }
            if let Some(timer) = entry.timer.take() {
                self.timers.cancel(timer);
            }
            if next.is_some() {
                waker.wake();
            } else {
                let entry = self.connections.remove(&id).unwrap();
                entry.conn.ids.remove(&mut self.aliases);
                self.initial
                    .remove(&(entry.conn.initial_route, entry.conn.original));
            }
        }
        if self.draining && self.connections.is_empty() && !self.relays_drained {
            for &index in &self.attached_relays {
                self.sockets[index]
                    .relay()
                    .expect("installed relay")
                    .finish_drain();
            }
            self.relays_drained = true;
        }
        Ok(events)
    }

    pub fn has_pending_work(&self) -> bool {
        self.more || !self.ready.lock().unwrap().is_empty()
    }

    /// Drain the number of Initial attempts dropped at the local cap or by
    /// admission. The local cap is checked before packet decryption. Retries
    /// count as new attempts, not as distinct clients.
    pub fn take_capacity_rejections(&mut self) -> u64 {
        std::mem::take(&mut self.capacity_rejections)
    }

    pub fn quiesce(&mut self) {
        self.draining = true;
        let now = Instant::now();
        for entry in self.connections.values_mut() {
            #[cfg(windows)]
            let handoff = self
                .sockets
                .get(entry.conn.route.socket)
                .is_some_and(DatagramSocket::binary_handoff);
            #[cfg(not(windows))]
            let handoff = false;
            entry.conn.drain(now, &self.service.config, handoff);
            entry.signal.wake_by_ref();
        }
    }

    /// Live connections on this worker, including pending handshakes.
    /// Multiplexed streams do not consume additional connection slots.
    pub fn connection_count(&self) -> usize {
        self.connections.len()
    }

    pub fn is_drained(&self) -> bool {
        self.connections.is_empty()
            && !self.sockets.iter().any(|socket| {
                socket.is_receiving() && socket.relay().is_some_and(Relay::serves_previous)
            })
    }
}

impl<A: Application> Drop for Server<A> {
    fn drop(&mut self) {
        for &index in &self.attached_relays {
            self.sockets[index]
                .relay()
                .expect("installed relay")
                .detach(self.relays_drained);
        }
        for entry in self.connections.values() {
            if let Some(timer) = entry.timer {
                self.timers.cancel(timer);
            }
        }
    }
}
