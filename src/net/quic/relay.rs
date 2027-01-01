//! Initial flights follow the network path. Once a server CID is in use,
//! its label identifies the owner even if the path or receive queue changes.
//! Across generations, new readers relay 1-RTT datagrams to the original worker.
//! On Windows, a binary successor can also relay its final handshake flight.
use super::{Cid, Datagram, MAX_PAYLOAD, SHARED_BATCH};
#[cfg(windows)]
use crate::platform::windows::{
    Channel,
    relay::{Outbox, Sender},
};
#[cfg(target_os = "linux")]
use crate::{
    memory::SharedMemory,
    platform::{Channel, Channel as Sender, Poller},
};
use crate::{
    module::{PeerDirectory, PeerInfo},
    peer::{MAX_PEER_PAYLOAD, PeerTransport},
};
#[cfg(any(target_os = "linux", windows))]
use std::io;
use std::{
    collections::VecDeque,
    net::{IpAddr, SocketAddr},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

/// Business module names cannot contain "::". This stays on the direct
/// authenticated worker channel, independent of the supervisor control queue.
pub(crate) const RELAY_MODULE: &str = "core::quic";

#[cfg(windows)]
pub(super) const FORWARD_BATCH: usize = super::BATCH;
#[cfg(not(windows))]
pub(super) const FORWARD_BATCH: usize = super::SHARED_BATCH;

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub(crate) struct Target {
    pub label: u64,
    pub generation: u64,
    pub slot: usize,
    pub index: usize,
    // Local traffic still uses the peer transport. Only the QUIC inbox
    // closes when a worker finishes QUIC but keeps unrelated TCP streams.
    #[cfg(any(target_os = "linux", windows))]
    #[serde(skip)]
    pub inbox: Option<Arc<LocalInbox>>,
}

#[cfg(any(test, target_os = "linux", windows))]
#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub(crate) struct Handoff {
    /// Plain UDP occupies its original control index but has no CID routes.
    pub quic: bool,
    pub label: u64,
    /// Empty for a dedicated queue. Otherwise the same ordered list,
    /// including self, is installed in each reader of this queue.
    pub shared: Vec<Target>,
    pub previous: Vec<Target>,
    #[cfg(target_os = "linux")]
    #[serde(skip)]
    pub group: Option<Arc<Routes>>,
    // Inherited by fork, or imported separately from the Windows snapshot.
    #[cfg(any(target_os = "linux", windows))]
    #[serde(skip)]
    pub external: Vec<UpgradeTarget>,
}

#[cfg(any(target_os = "linux", windows))]
#[derive(Clone, Debug)]
pub(crate) struct UpgradeTarget {
    pub label: u64,
    pub index: usize,
    pub tx: Arc<Sender>,
}

#[cfg(any(target_os = "linux", windows))]
impl UpgradeTarget {
    pub fn is_alive(&self) -> bool {
        inbox_alive(&self.tx)
    }
}

#[cfg(any(target_os = "linux", windows))]
pub(crate) fn inbox_alive(sender: &Sender) -> bool {
    #[cfg(windows)]
    return sender.is_alive();
    #[cfg(target_os = "linux")]
    {
        use std::os::fd::AsRawFd;
        let mut fd = libc::pollfd {
            fd: sender.as_raw_fd(),
            events: 0,
            revents: 0,
        };
        // The original worker owns the only receive endpoint. HUP is
        // reported even when further upgrades have duplicated this sender.
        // SAFETY: fd is valid for the duration of the nonblocking poll.
        let result = unsafe { libc::poll(&mut fd, 1, 0) };
        result <= 0 || fd.revents & (libc::POLLHUP | libc::POLLERR | libc::POLLNVAL) == 0
    }
}

// One observer per local worker, shared by all matching listeners. A
// closed inbox is final for this incarnation, even if its slot is reused.
#[cfg(any(target_os = "linux", windows))]
#[derive(Debug)]
pub(crate) struct LocalInbox {
    incarnation: u64,
    sender: Mutex<Option<Arc<Sender>>>,
}

#[cfg(any(target_os = "linux", windows))]
impl LocalInbox {
    pub fn new(incarnation: u64, sender: Arc<Sender>) -> Arc<Self> {
        Arc::new(Self {
            incarnation,
            sender: Mutex::new(Some(sender)),
        })
    }

    #[cfg(windows)]
    pub fn snapshot(&self) -> (u64, Arc<Sender>) {
        // The master snapshots a fresh plan before any worker-side pruning.
        (
            self.incarnation,
            self.sender.lock().unwrap().as_ref().unwrap().clone(),
        )
    }

    fn is_alive(&self) -> bool {
        let mut sender = self.sender.lock().unwrap();
        if sender.as_deref().is_some_and(inbox_alive) {
            return true;
        }
        *sender = None;
        false
    }
}

// A previous executable may still be draining. Its dedicated inbox uses a
// JSON address header and a newline followed by a single raw datagram.
// Only peers of the same master may share the binary batch format below.
#[cfg(any(target_os = "linux", windows))]
struct UpgradeDatagram(Vec<u8>);

#[cfg(any(target_os = "linux", windows))]
impl crate::ipc::Packet for UpgradeDatagram {
    fn encode(&self) -> io::Result<Vec<u8>> {
        Ok(self.0.clone())
    }

    fn decode(bytes: &[u8]) -> io::Result<Self> {
        if bytes.len() > 160 + MAX_PAYLOAD {
            return Err(io::ErrorKind::InvalidData.into());
        }
        Ok(Self(bytes.to_vec()))
    }

    fn descriptor_count(&self) -> usize {
        0
    }
}

// Private payload of the authenticated peer message. All readers belong to
// the same master and executable. Avoid formatting/parsing socket addresses,
// and preserve IPv6 flowinfo and scope ID through the handoff. Big endian:
// index:u16, two family tags, port:u16, flowinfo:u32, scope:u32, two IPs.
const HEADER: usize = 14 + 16 + 16;

fn write_ip(dst: &mut [u8], ip: IpAddr) -> u8 {
    match ip {
        IpAddr::V4(ip) => {
            dst[..4].copy_from_slice(&ip.octets());
            4
        }
        IpAddr::V6(ip) => {
            dst.copy_from_slice(&ip.octets());
            6
        }
    }
}

fn encode_header(index: usize, datagram: &Datagram) -> Option<[u8; HEADER]> {
    if !(1..=MAX_PAYLOAD).contains(&datagram.len) {
        return None;
    }
    let index = u16::try_from(index).ok()?;
    let mut out = [0; HEADER];
    out[..2].copy_from_slice(&index.to_be_bytes());
    out[2] = write_ip(&mut out[14..30], datagram.peer.ip());
    out[3] = datagram
        .local
        .map_or(0, |ip| write_ip(&mut out[30..HEADER], ip));
    out[4..6].copy_from_slice(&datagram.peer.port().to_be_bytes());
    if let SocketAddr::V6(addr) = datagram.peer {
        out[6..10].copy_from_slice(&addr.flowinfo().to_be_bytes());
        out[10..14].copy_from_slice(&addr.scope_id().to_be_bytes());
    }
    Some(out)
}

struct PeerBatch {
    peer: PeerInfo,
    bytes: Vec<u8>,
    count: usize,
}

impl PeerBatch {
    fn new(peer: PeerInfo, size: usize) -> Self {
        Self {
            peer,
            bytes: Vec::with_capacity(size.max(512)),
            count: 0,
        }
    }
}

// All readers in the same generation batch their messages. Collect at
// most SHARED_BATCH packets at a time and send before leaving that
// socket. On Windows only the bounded outbox can retain blocked batches.
// Two workers need only the inline destination. No packet storage survives
// a flush, even if the next socket happens to use the same peer.
#[derive(Default)]
pub(super) struct Batch {
    first: Option<PeerBatch>,
    others: Vec<PeerBatch>,
}

impl Batch {
    fn push(&mut self, peer: PeerInfo, header: &[u8; HEADER], data: &[u8], relay: &Relay) {
        let len = HEADER + data.len();
        let size = len + 2;
        let batch = if self.first.as_ref().is_none_or(|b| b.peer == peer) {
            self.first.get_or_insert_with(|| PeerBatch::new(peer, size))
        } else {
            let index = self
                .others
                .iter()
                .position(|b| b.peer == peer)
                .unwrap_or_else(|| {
                    self.others.push(PeerBatch::new(peer, size));
                    self.others.len() - 1
                });
            &mut self.others[index]
        };
        if batch.count == SHARED_BATCH || batch.bytes.len() + size > MAX_PEER_PAYLOAD {
            relay.send_batch(&batch.peer, &mut batch.bytes);
            batch.count = 0;
        }
        batch.count += 1;
        batch.bytes.reserve(size);
        batch.bytes.extend_from_slice(&(len as u16).to_be_bytes());
        batch.bytes.extend_from_slice(header);
        batch.bytes.extend_from_slice(data);
    }

    pub(super) fn flush(&mut self, relay: &Relay) {
        for mut batch in self.first.take().into_iter().chain(self.others.drain(..)) {
            relay.send_batch(&batch.peer, &mut batch.bytes);
        }
    }
}

struct Forwarded {
    peer: SocketAddr,
    local: Option<IpAddr>,
    payload: Vec<u8>,
    offset: usize,
}

#[cfg(any(test, target_os = "linux", windows))]
#[derive(Clone, Copy, PartialEq, Eq)]
enum Source {
    Shared,
    Previous,
    #[cfg(any(target_os = "linux", windows))]
    Upgrade,
}

#[cfg(any(test, target_os = "linux", windows))]
impl Forwarded {
    #[cfg(any(target_os = "linux", windows))]
    fn upgrade(payload: Vec<u8>) -> Option<(usize, Self)> {
        let split = payload.iter().take(160).position(|&v| v == b'\n')?;
        let offset = split + 1;
        if !(1..=MAX_PAYLOAD).contains(&(payload.len() - offset)) {
            return None;
        }
        let (index, peer, local) = serde_json::from_slice(&payload[..split]).ok()?;
        Some((
            index,
            Self {
                peer,
                local,
                payload,
                offset,
            },
        ))
    }

    fn decode(payload: Vec<u8>) -> Option<(usize, Self)> {
        Self::decode_at(payload, 0)
    }

    fn decode_at(bytes: Vec<u8>, start: usize) -> Option<(usize, Self)> {
        let payload = bytes.get(start..)?;
        if !(HEADER + 1..=HEADER + MAX_PAYLOAD).contains(&payload.len()) {
            return None;
        }
        let ip = |family, offset: usize| match family {
            4 => Some(IpAddr::from(
                <[u8; 4]>::try_from(&payload[offset..offset + 4]).ok()?,
            )),
            6 => Some(IpAddr::from(
                <[u8; 16]>::try_from(&payload[offset..offset + 16]).ok()?,
            )),
            _ => None,
        };
        let index = usize::from(u16::from_be_bytes(payload[..2].try_into().ok()?));
        let port = u16::from_be_bytes(payload[4..6].try_into().ok()?);
        let peer = match ip(payload[2], 14)? {
            IpAddr::V4(addr) => SocketAddr::new(IpAddr::V4(addr), port),
            IpAddr::V6(addr) => SocketAddr::V6(std::net::SocketAddrV6::new(
                addr,
                port,
                u32::from_be_bytes(payload[6..10].try_into().ok()?),
                u32::from_be_bytes(payload[10..14].try_into().ok()?),
            )),
        };
        let local = match payload[3] {
            0 => None,
            family => Some(ip(family, 30)?),
        };
        Some((
            index,
            Self {
                peer,
                local,
                payload: bytes,
                offset: start + HEADER,
            },
        ))
    }
}

#[derive(Default)]
struct Inbox {
    users: usize,
    drained: usize,
    packets: VecDeque<Forwarded>,
}

// All local queues for one address/module share the same bounded table.
// The ordered readers used for a *new* connection remain queue-specific.
#[derive(Debug)]
pub(crate) struct Routes {
    local: Vec<u64>,
    pub current: Vec<Target>,
    pub previous: Vec<Target>,
    // A retained SO_REUSEPORT queue can be the return path for a sibling
    // even after the last local connection has gone away.
    #[cfg(target_os = "linux")]
    activity: Option<(Arc<SharedMemory>, usize)>,
    #[cfg(any(target_os = "linux", windows))]
    external: Mutex<Vec<UpgradeTarget>>,
    #[cfg(any(target_os = "linux", windows))]
    has_external: AtomicBool,
}

#[cfg(any(test, target_os = "linux", windows))]
impl Routes {
    fn new(
        mut local: Vec<u64>,
        mut current: Vec<Target>,
        mut previous: Vec<Target>,
        #[cfg(any(target_os = "linux", windows))] mut external: Vec<UpgradeTarget>,
        #[cfg(target_os = "linux")] activity: Option<(Arc<SharedMemory>, usize)>,
    ) -> Arc<Self> {
        local.sort_unstable();
        current.sort_unstable_by_key(|t| t.label);
        previous.sort_unstable_by_key(|t| t.label);
        #[cfg(any(target_os = "linux", windows))]
        external.sort_unstable_by_key(|t| t.label);
        Arc::new(Self {
            local,
            current,
            previous,
            #[cfg(target_os = "linux")]
            activity,
            #[cfg(any(target_os = "linux", windows))]
            has_external: AtomicBool::new(!external.is_empty()),
            #[cfg(any(target_os = "linux", windows))]
            external: Mutex::new(external),
        })
    }
}

#[cfg(target_os = "linux")]
impl Handoff {
    pub fn share_routes(
        plans: &mut [Self],
        current: Vec<Target>,
        previous: Vec<Target>,
        external: Vec<UpgradeTarget>,
        activity: Option<(Arc<SharedMemory>, usize)>,
    ) {
        let local = plans.iter().map(|plan| plan.label).collect();
        let group = Routes::new(local, current, previous, external, activity);
        for plan in plans {
            plan.group = Some(group.clone());
        }
    }
}

pub(in crate::net) struct Relay {
    label: u64,
    shared: Vec<Target>,
    routes: Arc<Routes>,
    #[cfg(windows)]
    outbox: Arc<Outbox>,
    peers: Arc<dyn PeerDirectory>,
    transport: Arc<dyn PeerTransport>,
    inbox: Mutex<Inbox>,
    pending: AtomicBool,
}

impl std::fmt::Debug for Relay {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Relay")
            .field("label", &self.label)
            .field("shared", &self.shared)
            .field("routes", &self.routes)
            .finish_non_exhaustive()
    }
}

#[cfg(windows)]
fn handshake_cid(packet: &[u8]) -> Option<&Cid> {
    if packet.first()? & 0x80 == 0 {
        return None;
    }
    super::packet::handoff_cid(packet, size_of::<Cid>())?
        .try_into()
        .ok()
}

fn short_cid(packet: &[u8]) -> Option<&Cid> {
    // Short header with a complete local CID and header protection sample.
    if packet.len() < 1 + size_of::<Cid>() + 20 || packet[0] & 0xc0 != 0x40 {
        return None;
    }
    packet[1..1 + size_of::<Cid>()].try_into().ok()
}

fn label(cid: &Cid) -> u64 {
    u64::from_be_bytes(cid[8..].try_into().unwrap())
}

impl Relay {
    fn send_batch(&self, peer: &PeerInfo, buf: &mut Vec<u8>) {
        #[cfg(windows)]
        self.outbox
            .shared(&self.transport, peer, std::mem::take(buf));
        #[cfg(not(windows))]
        {
            let _ = self.transport.try_send(peer, RELAY_MODULE, buf);
            buf.clear();
        }
    }

    #[cfg(any(test, target_os = "linux", windows))]
    fn new(
        mut plan: Handoff,
        peers: Arc<dyn PeerDirectory>,
        transport: Arc<dyn PeerTransport>,
        #[cfg(windows)] outbox: Arc<Outbox>,
    ) -> Self {
        // Never reorder shared: every reader hashes into that exact order.
        plan.shared.shrink_to_fit();
        let standalone = || {
            Routes::new(
                vec![],
                plan.shared.clone(),
                plan.previous,
                #[cfg(any(target_os = "linux", windows))]
                plan.external,
                #[cfg(target_os = "linux")]
                None,
            )
        };
        #[cfg(target_os = "linux")]
        let routes = plan.group.unwrap_or_else(standalone);
        #[cfg(not(target_os = "linux"))]
        let routes = standalone();
        Self {
            label: plan.label,
            shared: plan.shared,
            routes,
            #[cfg(windows)]
            outbox,
            peers,
            transport,
            inbox: Mutex::default(),
            pending: AtomicBool::new(false),
        }
    }

    pub(super) fn attach(&self) {
        self.inbox.lock().unwrap().users += 1;
        #[cfg(target_os = "linux")]
        self.change_activity(1);
    }

    // Count endpoint attachments only until they drain. Forwarding on
    // behalf of another queue must never itself keep the group alive.
    #[cfg(target_os = "linux")]
    fn change_activity(&self, delta: u64) {
        if let Some((activity, slot)) = &self.routes.activity {
            let before = activity.fetch_add(*slot, delta).expect("worker index");
            debug_assert!(delta == 1 || before > 0);
        }
    }

    // Each server reports its own drain once. Do not close a shared handle
    // while a second server still uses it, or count a dropped server twice.
    pub(super) fn finish_drain(&self) {
        let mut inbox = self.inbox.lock().unwrap();
        inbox.drained += 1;
        debug_assert!(inbox.drained <= inbox.users);
        #[cfg(target_os = "linux")]
        self.change_activity(u64::MAX);
    }

    pub(super) fn detach(&self, drained: bool) {
        let mut inbox = self.inbox.lock().unwrap();
        inbox.drained -= usize::from(drained);
        inbox.users -= 1;
        #[cfg(target_os = "linux")]
        if !drained {
            self.change_activity(u64::MAX);
        }
        if inbox.users == 0 {
            // The connector can outlive the server or attach a replacement.
            inbox.packets = VecDeque::new();
            self.pending.store(false, Ordering::Release);
        }
    }

    #[cfg(any(test, target_os = "linux", windows))]
    pub(in crate::net) fn in_use(&self) -> bool {
        self.inbox.lock().unwrap().users != 0
    }

    pub(super) fn label(&self) -> [u8; 8] {
        self.label.to_be_bytes()
    }

    // Retained readers relay ACKs on removal or final graceful Quit. Same-
    // generation readers wait only for local endpoints, never one another's
    // forwarding work. Cross-generation edges always point to older workers.
    pub(in crate::net) fn serves_previous(&self) -> bool {
        #[cfg(target_os = "linux")]
        if let Some((activity, _)) = &self.routes.activity {
            if (0..activity.len()).any(|i| activity.load(i).expect("worker index") != 0) {
                return true;
            }
        }
        #[cfg(any(target_os = "linux", windows))]
        if self.routes.has_external.load(Ordering::Relaxed)
            && self
                .routes
                .external
                .lock()
                .unwrap()
                .iter()
                .any(UpgradeTarget::is_alive)
        {
            return true;
        }
        self.routes.previous.iter().any(|target| {
            let Some(peer) = self.peers.peer(target.slot) else {
                return false;
            };
            if peer.generation != target.generation {
                return false;
            }
            // A replacement can have acquired connections after the plan
            // was built. Never apply a stale observer to the replacement.
            #[cfg(any(target_os = "linux", windows))]
            if let Some(inbox) = &target.inbox {
                return inbox.incarnation != peer.incarnation || inbox.is_alive();
            }
            true
        })
    }

    pub(super) fn has_routes(&self) -> bool {
        #[cfg(any(target_os = "linux", windows))]
        if self.routes.has_external.load(Ordering::Relaxed) {
            return true;
        }
        self.shared() || !self.routes.previous.is_empty()
    }

    pub(super) fn has_siblings(&self) -> bool {
        !self.routes.current.is_empty()
    }

    pub(super) fn same_listener(&self, other: &Relay) -> bool {
        Arc::ptr_eq(&self.routes, &other.routes)
    }

    pub(super) fn pending(&self) -> bool {
        self.pending.load(Ordering::Acquire)
    }

    pub(super) fn shared(&self) -> bool {
        !self.shared.is_empty()
    }

    // Winsock gives all readers the same queue. Keep a single ordered
    // ingress path to each owner, including the pipes to older binaries.
    // The first surviving slot reads while the others service their inbox.
    #[cfg(windows)]
    pub(in crate::net) fn reads_shared_queue(&self) -> bool {
        !self
            .shared
            .iter()
            .take_while(|target| target.label != self.label)
            .any(|target| {
                self.peers
                    .peer(target.slot)
                    .is_some_and(|peer| peer.generation == target.generation)
            })
    }

    // Initial, 0-RTT and handshake packets stay on their original path.
    fn owner(&self, peer: SocketAddr, local: Option<IpAddr>) -> Option<&Target> {
        use std::hash::{DefaultHasher, Hash, Hasher};
        let salt = self.shared.first()?.label;
        let mut hash = DefaultHasher::new();
        (salt, peer, local).hash(&mut hash);
        Some(&self.shared[hash.finish() as usize % self.shared.len()])
    }

    pub(super) fn forward(&self, datagram: &Datagram, batch: &mut Batch) -> bool {
        let data = &datagram.bytes[..datagram.len];
        // Established connections in a draining worker take precedence.
        // Never trust a packet-supplied slot or listener index.
        let id = short_cid(data);
        let short = id.map(label);
        if short == Some(self.label)
            || short.is_some_and(|id| self.routes.local.binary_search(&id).is_ok())
        {
            return false;
        }
        #[cfg(any(target_os = "linux", windows))]
        if self.routes.has_external.load(Ordering::Relaxed) {
            #[cfg(windows)]
            let id = id.or_else(|| handshake_cid(data));
            if let Some(id) = id {
                let route = label(id);
                let targets = self.routes.external.lock().unwrap();
                if let Ok(index) = targets.binary_search_by_key(&route, |p| p.label) {
                    let target = &targets[index];
                    if let Ok(mut bytes) =
                        serde_json::to_vec(&(target.index, datagram.peer, datagram.local))
                    {
                        bytes.push(b'\n');
                        bytes.extend_from_slice(data);
                        #[cfg(windows)]
                        self.outbox
                            .forward(&target.tx, u128::from_be_bytes(*id), bytes);
                        #[cfg(target_os = "linux")]
                        let _ = target.tx.send(&UpgradeDatagram(bytes), None);
                    }
                    return true;
                }
            }
        }
        // A new client's Initial may itself carry a 16-byte destination.
        // Without an external match, route long headers by path as usual.
        let (target, batchable) = if let Some(route) = short {
            if let Ok(index) = self
                .routes
                .previous
                .binary_search_by_key(&route, |t| t.label)
            {
                (&self.routes.previous[index], false)
            } else if let Ok(index) = self
                .routes
                .current
                .binary_search_by_key(&route, |t| t.label)
            {
                (&self.routes.current[index], true)
            } else {
                // No live connection can carry an unassigned listener label.
                return true;
            }
        } else {
            // Stateless version negotiation stays local. Neither malformed
            // short packets nor non-v1 long packets consume a peer inbox slot.
            if data.len() < 5 || data[0] & 0xc0 != 0xc0 || data[1..5] != 1u32.to_be_bytes() {
                return false;
            }
            let Some(owner) = self.owner(datagram.peer, datagram.local) else {
                return false;
            };
            if owner.label == self.label {
                return false;
            }
            (owner, true)
        };
        if let Some(peer) = self
            .peers
            .peer(target.slot)
            .filter(|p| p.generation == target.generation)
        {
            if let Some(header) = encode_header(target.index, datagram) {
                // A full or stale inbox is ordinary datagram loss. Never
                // stall the current generation or retry in a busy loop.
                if batchable {
                    batch.push(peer, &header, data, self);
                } else {
                    let mut frame = [0; HEADER + MAX_PAYLOAD];
                    let bytes = &mut frame[..HEADER + data.len()];
                    bytes[..HEADER].copy_from_slice(&header);
                    bytes[HEADER..].copy_from_slice(data);
                    let _ = self.transport.try_send(&peer, RELAY_MODULE, bytes);
                }
            }
        }
        true
    }

    #[cfg(any(test, target_os = "linux", windows))]
    fn deliver(&self, packet: Forwarded, source: Source, receiving: bool) {
        let bytes = &packet.payload[packet.offset..];
        let id = short_cid(bytes);
        // Linux grants ownership queue by queue. A migrated packet may
        // cross a queue boundary whose handoff has already completed while
        // this queue still belongs to the old worker, or vice versa.
        let cross_queue = !self.routes.local.is_empty() && id.is_some();
        if source == Source::Shared {
            let assigned = id.map(label).or_else(|| {
                self.owner(packet.peer, packet.local)
                    .map(|owner| owner.label)
            });
            if (!receiving && !cross_queue) || assigned != Some(self.label) {
                return;
            }
        } else {
            #[cfg(windows)]
            let id = match source {
                Source::Upgrade => id.or_else(|| handshake_cid(bytes)),
                _ => id,
            };
            if (receiving && !(cross_queue && source == Source::Previous))
                || id.map(label) != Some(self.label)
            {
                return;
            }
        }
        // The worker drains at most 16 peer messages each turn. Synchronize
        // the attachment check with detach so a dropped server holds no data.
        let mut inbox = self.inbox.lock().unwrap();
        let capacity = match source {
            Source::Shared => super::SHARED_INBOX,
            Source::Previous => SHARED_BATCH,
            #[cfg(any(target_os = "linux", windows))]
            Source::Upgrade => FORWARD_BATCH,
        };
        if inbox.users != 0 && inbox.packets.len() < capacity {
            inbox.packets.push_back(packet);
            self.pending.store(true, Ordering::Release);
        }
    }

    pub(super) fn receive(&self, slots: &mut [Datagram]) -> usize {
        let mut inbox = self.inbox.lock().unwrap();
        let count = slots.len().min(inbox.packets.len());
        for (slot, forwarded) in slots.iter_mut().zip(inbox.packets.drain(..count)) {
            let data = &forwarded.payload[forwarded.offset..];
            slot.bytes[..data.len()].copy_from_slice(data);
            slot.len = data.len();
            slot.peer = forwarded.peer;
            slot.local = forwarded.local;
        }
        self.pending
            .store(!inbox.packets.is_empty(), Ordering::Release);
        count
    }
}

#[cfg(any(test, target_os = "linux", windows))]
impl super::Connector {
    pub(crate) fn install_quic_handoff(
        &self,
        plans: Vec<Handoff>,
        peers: Arc<dyn PeerDirectory>,
        transport: Arc<dyn PeerTransport>,
        #[cfg(windows)] outbox: &Arc<Outbox>,
    ) {
        for ((_, socket), plan) in self.udp.iter().zip(plans) {
            if !plan.quic {
                continue;
            }
            socket.install_relay(Relay::new(
                plan,
                peers.clone(),
                transport.clone(),
                #[cfg(windows)]
                outbox.clone(),
            ));
        }
    }

    pub(crate) fn deliver_quic(&self, payload: Vec<u8>, same_generation: bool) {
        if !same_generation {
            return self.route_quic(payload, Source::Previous);
        }
        // The outer peer transport verifies sender, destination and size.
        // The count bound also limits the work for malformed length fields.
        let mut bytes = payload.as_slice();
        for index in 0..SHARED_BATCH {
            let Some((length, rest)) = bytes.split_first_chunk::<2>() else {
                return;
            };
            let len = usize::from(u16::from_be_bytes(*length));
            if !(HEADER + 1..=HEADER + MAX_PAYLOAD).contains(&len) || len > rest.len() {
                return;
            }
            // The peer transport already owns this allocation. Only reuse
            // a single bounded frame, never pin a multi-packet peer message
            // in an inbox for the lifetime of one small datagram.
            if index == 0 && len == rest.len() && payload.capacity() <= 2 + HEADER + MAX_PAYLOAD {
                if let Some((index, packet)) = Forwarded::decode_at(payload, 2) {
                    self.deliver_packet(index, packet, Source::Shared);
                }
                return;
            }
            self.route_quic(rest[..len].to_vec(), Source::Shared);
            bytes = &rest[len..];
        }
    }

    fn route_quic(&self, payload: Vec<u8>, source: Source) {
        let Some((index, packet)) = Forwarded::decode(payload) else {
            return;
        };
        self.deliver_packet(index, packet, source);
    }

    fn deliver_packet(&self, index: usize, packet: Forwarded, source: Source) {
        let Some((_, socket)) = self.udp.get(index) else {
            return;
        };
        if let Some(relay) = socket.relay() {
            let receiving = socket.is_receiving();
            // A peer may have read the packet just before our revocation.
            // Keep only packets for this worker's existing connections.
            #[cfg(windows)]
            let source = if source == Source::Shared && !receiving && socket.binary_handoff() {
                if short_cid(&packet.payload[packet.offset..]).is_none()
                    && relay
                        .owner(packet.peer, packet.local)
                        .is_none_or(|owner| owner.label != relay.label)
                {
                    return;
                }
                Source::Upgrade
            } else {
                source
            };
            relay.deliver(packet, source, receiving);
        }
    }
}

#[cfg(any(target_os = "linux", windows))]
impl super::Connector {
    // The master's copy cannot release this worker's references. The set
    // of inherited inboxes can only shrink, even across later upgrades.
    pub(crate) fn prune_upgrade_routes(&self, draining: bool) -> bool {
        // Once the last grant has arrived, a draining worker can only lose
        // queues. It still needs its own inbox for local connections, but
        // only readers forward to ancestors. Check all listeners because
        // they can share the same LocalInbox.
        let finished = draining
            && !self.udp.iter().any(|(_, socket)| {
                socket.is_receiving() && socket.relay().is_some_and(Relay::in_use)
            });
        let mut remaining = false;
        let mut last = None;
        for relay in self.udp.iter().filter_map(|(_, socket)| socket.relay()) {
            // Consecutive SO_REUSEPORT queues share the same senders.
            if last.is_some_and(|prior| relay.same_listener(prior)) {
                continue;
            }
            last = Some(relay);
            for inbox in relay
                .routes
                .previous
                .iter()
                .filter_map(|target| target.inbox.as_ref())
            {
                if finished {
                    inbox.sender.lock().unwrap().take();
                } else {
                    remaining |= inbox.is_alive();
                }
            }
            if relay.routes.has_external.load(Ordering::Relaxed) {
                let mut targets = relay.routes.external.lock().unwrap();
                targets.retain(|target| !finished && target.is_alive());
                if targets.is_empty() {
                    relay.routes.has_external.store(false, Ordering::Relaxed);
                } else {
                    remaining = true;
                }
            }
        }
        remaining
    }

    // The inbox serves our own connections. A removed listener may still
    // need to read and forward to earlier workers after our inbox can close.
    // Return true when neither duty requires another cleanup pass.
    pub(crate) fn finish_quic_handoff(
        &self,
        #[cfg(target_os = "linux")] poller: &Poller,
        inbox: &mut Option<Channel>,
    ) -> io::Result<bool> {
        let mut local = false;
        let mut forwarding = false;
        for (_, socket) in self.udp.iter() {
            let Some(relay) = socket.relay() else {
                continue;
            };
            {
                let attached = relay.inbox.lock().unwrap();
                if attached.users == 0 {
                    continue;
                }
                if attached.drained < attached.users {
                    local = true;
                    continue;
                }
            }
            if socket.is_receiving() && relay.serves_previous() {
                forwarding = true;
            } else {
                socket.close_drained_quic(
                    #[cfg(target_os = "linux")]
                    poller,
                )?;
            }
        }
        if !local {
            *inbox = None;
        }
        Ok(!local && !forwarding)
    }

    // Return false on EOF or a broken channel so the worker drops its inbox.
    // Never let forwarded packets starve the worker's other work.
    pub(crate) fn drain_upgrade_inbox(&self, inbox: &Channel) -> bool {
        for _ in 0..FORWARD_BATCH {
            match inbox.recv::<UpgradeDatagram>() {
                Ok(Some(packet)) => {
                    if let Some((index, datagram)) = Forwarded::upgrade(packet.message.0) {
                        self.deliver_packet(index, datagram, Source::Upgrade);
                    }
                }
                Ok(None) => break,
                Err(e) if e.kind() == io::ErrorKind::InvalidData => continue,
                Err(_) => return false,
            }
        }
        true
    }
}

#[cfg(test)]
mod tests;

#[cfg(all(test, any(target_os = "linux", windows)))]
mod upgrade_tests {
    use super::*;
    use crate::{module::PeerInfo, net::ListenerBinding};
    use std::net::UdpSocket;

    #[cfg(target_os = "linux")]
    pub(super) fn pair() -> (Sender, Channel) {
        Channel::pair().unwrap()
    }

    #[cfg(windows)]
    pub(super) fn pair() -> (Sender, Channel) {
        let pid = std::process::id();
        let (token, pipe) = Sender::listen().unwrap();
        let rx = Channel::connect(&token, pid).unwrap();
        let old = Sender::new(pipe, pid, vec![]);
        old.verify().unwrap();
        // As on a second upgrade, don't rely on the first duplicate or the
        // creating master's handle staying open.
        let next = Sender::duplicate_from(pid, old.handle()).unwrap();
        let tx = Sender::duplicate_from(pid, next.handle()).unwrap();
        (tx, rx)
    }

    struct LocalPeers;
    impl PeerDirectory for LocalPeers {
        fn peers(&self) -> Vec<PeerInfo> {
            vec![]
        }
    }
    impl PeerTransport for LocalPeers {
        fn try_send(&self, _: &PeerInfo, _: &str, _: &[u8]) -> io::Result<()> {
            panic!("a cross-master route must use its original dedicated inbox")
        }
    }

    fn connector(label: u64, external: Vec<UpgradeTarget>) -> super::super::Connector {
        planned_connector(
            Handoff {
                quic: true,
                #[cfg(target_os = "linux")]
                group: None,
                label,
                shared: vec![],
                previous: vec![],
                external,
            },
            Arc::new(LocalPeers),
        )
    }

    fn planned_connector(plan: Handoff, peers: Arc<dyn PeerDirectory>) -> super::super::Connector {
        let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
        let binding = ListenerBinding {
            module: "probe".into(),
            name: "test".into(),
            address: socket.local_addr().unwrap(),
        };
        let connector = super::super::Connector::new().with_udp_listeners(vec![(binding, socket)]);
        connector.install_quic_handoff(
            vec![plan],
            peers,
            Arc::new(LocalPeers),
            #[cfg(windows)]
            &Arc::default(),
        );
        connector
    }

    struct Directory(Mutex<PeerInfo>);
    impl PeerDirectory for Directory {
        fn peers(&self) -> Vec<PeerInfo> {
            vec![self.0.lock().unwrap().clone()]
        }
    }

    #[test]
    fn plain_udp_control_entry_never_creates_a_quic_relay() {
        let worker = planned_connector(
            Handoff {
                quic: false,
                #[cfg(target_os = "linux")]
                group: None,
                label: 7,
                shared: vec![],
                previous: vec![],
                external: vec![],
            },
            Arc::new(LocalPeers),
        );
        assert!(worker.udp[0].1.relay().is_none());
    }

    #[test]
    fn only_a_shared_windows_listener_advertises_reduced_request_credit() {
        use super::super::{flows, wire_tests};
        for shared in [false, true] {
            let worker = planned_connector(
                Handoff {
                    quic: true,
                    #[cfg(target_os = "linux")]
                    group: None,
                    label: 7,
                    shared: if shared {
                        (0..2)
                            .map(|slot| Target {
                                label: 7 + slot as u64,
                                generation: 1,
                                slot,
                                index: 0,
                                inbox: None,
                            })
                            .collect()
                    } else {
                        vec![]
                    },
                    previous: vec![],
                    external: vec![],
                },
                Arc::new(LocalPeers),
            );
            let expected = if cfg!(windows) && shared {
                flows::SHARED_WINDOW
            } else {
                flows::WINDOW
            };
            wire_tests::assert_listener_window(worker.udp[0].1.clone(), expected);
        }
    }

    #[cfg(windows)]
    #[test]
    fn unread_udp_wakes_the_follower_until_it_takes_over() {
        let peers = Arc::new(Directory(Mutex::new(PeerInfo {
            slot: 0,
            pid: 123,
            generation: 1,
            incarnation: 1,
        })));
        let worker = planned_connector(
            Handoff {
                quic: true,
                #[cfg(target_os = "linux")]
                group: None,
                label: 8,
                shared: (0..2)
                    .map(|slot| Target {
                        label: 7 + slot as u64,
                        generation: 1,
                        slot,
                        index: 0,
                        inbox: None,
                    })
                    .collect(),
                previous: vec![],
                external: vec![],
            },
            peers.clone(),
        );
        worker.set_windows_udp_ownership(true).unwrap();
        let socket = &worker.udp[0].1;
        let client = UdpSocket::bind("127.0.0.1:0").unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let wait = |timeout| {
            worker
                .wait_windows_into([(9, &listener)].into_iter(), timeout, &mut Vec::new())
                .unwrap()
        };
        assert!(!wait(0));
        client.send_to(b"x", socket.local_addr().unwrap()).unwrap();
        assert!(wait(1000));
        // A stalled reader leaves the same packet continuously readable.
        assert!(wait(0));
        // A reused slot from another generation no longer reads for us.
        peers.0.lock().unwrap().generation = 2;
        assert!(!wait(0));
        assert_eq!(socket.recv_from(&mut [0]).unwrap().0, 1);
    }

    #[test]
    fn closed_local_inbox_releases_its_sender_without_masking_a_replacement() {
        let peers = Arc::new(Directory(Mutex::new(PeerInfo {
            slot: 0,
            pid: 123,
            generation: 1,
            incarnation: 9,
        })));
        let (tx, rx) = pair();
        let tx = Arc::new(tx);
        let observer = Arc::downgrade(&tx);
        let worker = planned_connector(
            Handoff {
                quic: true,
                #[cfg(target_os = "linux")]
                group: None,
                label: 8,
                shared: vec![],
                previous: vec![Target {
                    label: 7,
                    generation: 1,
                    slot: 0,
                    index: 0,
                    inbox: Some(LocalInbox::new(9, tx)),
                }],
                external: vec![],
            },
            peers.clone(),
        );
        let relay = worker.udp[0].1.relay().unwrap();
        assert!(relay.serves_previous() && worker.prune_upgrade_routes(false));
        drop(rx);
        assert!(!worker.prune_upgrade_routes(false));
        assert!(observer.upgrade().is_none());
        assert!(!relay.serves_previous());
        peers.0.lock().unwrap().incarnation = 10;
        assert!(relay.serves_previous());
        peers.0.lock().unwrap().generation = 2;
        assert!(!relay.serves_previous());
    }

    #[test]
    fn upgrade_routes_short_packets_to_the_matching_live_inbox() {
        let (tx, rx) = pair();
        let old = connector(7, vec![]);
        let next = connector(
            8,
            vec![UpgradeTarget {
                label: 7,
                index: 0,
                tx: Arc::new(tx),
            }],
        );
        let sender = next.udp[0].1.relay().unwrap();
        let receiver = old.udp[0].1.relay().unwrap();
        receiver.attach();
        assert!(sender.has_routes() && sender.serves_previous());
        let mut packet = Datagram {
            len: 48,
            local: Some("127.0.0.1".parse().unwrap()),
            peer: "127.0.0.2:49999".parse().unwrap(),
            ..Default::default()
        };
        packet.bytes[9..17].copy_from_slice(&7_u64.to_be_bytes());
        packet.bytes[0] = 0xe0;
        assert!(!sender.forward(&packet, &mut Batch::default()));
        packet.bytes[0] = 0x40;
        assert!(sender.forward(&packet, &mut Batch::default()));
        // The old master's inbox reads the original textual header. Keep
        // it independent of the private binary format used between peers.
        let legacy = rx.recv::<UpgradeDatagram>().unwrap().unwrap().message.0;
        let header = b"[0,\"127.0.0.2:49999\",\"127.0.0.1\"]\n";
        assert_eq!(
            legacy,
            [header.as_slice(), &packet.bytes[..packet.len]].concat()
        );
        assert!(sender.forward(&packet, &mut Batch::default()));
        assert!(old.drain_upgrade_inbox(&rx));
        let mut delivered = Datagram::default();
        assert_eq!(receiver.receive(std::slice::from_mut(&mut delivered)), 1);
        assert_eq!(delivered.local, packet.local);
        assert_eq!(delivered.peer, packet.peer);
        assert_eq!(
            &delivered.bytes[..delivered.len],
            &packet.bytes[..packet.len]
        );
        assert_eq!(receiver.receive(std::slice::from_mut(&mut delivered)), 0);
        drop(rx);
        assert!(!sender.serves_previous());
    }

    #[cfg(windows)]
    #[test]
    fn blocked_upgrade_rotates_full_cids_and_keeps_each_flight_in_order() {
        use super::super::packet::{self, Level};

        let (tx, rx) = pair();
        // Leave less room than even the smallest packet in this test.
        let filler = UpgradeDatagram(vec![9; 64]);
        loop {
            match tx.send(&filler, None) {
                Ok(()) => continue,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(e) => panic!("relay send: {e}"),
            }
        }
        let old = connector(u64::MAX, vec![]);
        let next = connector(
            8,
            vec![UpgradeTarget {
                label: u64::MAX,
                index: 0,
                tx: Arc::new(tx),
            }],
        );
        let sender = next.udp[0].1.relay().unwrap();
        let receiver = old.udp[0].1.relay().unwrap();
        receiver.attach();

        // All share a route label. The largest CID also tests cursor wrap.
        let mut packets = Vec::new();
        for prefix in [0, u64::MAX, 1] {
            let mut cid = [0xff; 16];
            cid[..8].copy_from_slice(&prefix.to_be_bytes());
            let keys = packet::initial(&cid);
            for level in [Level::Handshake, Level::Application] {
                let bytes =
                    packet::seal(level, &cid, b"client", 0, &[1; 64], &keys.remote).unwrap();
                let mut slot = Datagram {
                    len: bytes.len(),
                    ..Default::default()
                };
                slot.bytes[..slot.len].copy_from_slice(&bytes);
                assert!(sender.forward(&slot, &mut Batch::default()));
                packets.push(bytes);
            }
        }
        assert!(sender.outbox.flush());
        while let Some(packet) = rx.recv::<UpgradeDatagram>().unwrap() {
            assert_eq!(packet.message.0, filler.0);
        }
        assert!(!sender.outbox.flush());
        assert!(old.drain_upgrade_inbox(&rx));
        let mut slot = Datagram::default();
        for index in [0, 4, 2, 1, 5, 3] {
            assert_eq!(receiver.receive(std::slice::from_mut(&mut slot)), 1);
            assert_eq!(&slot.bytes[..slot.len], packets[index]);
        }
        assert_eq!(receiver.receive(std::slice::from_mut(&mut slot)), 0);
    }

    #[cfg(windows)]
    #[test]
    fn binary_handoff_routes_complete_flights_and_preserves_unmatched_initials() {
        use super::super::packet::{self, Level};

        let (tx, rx) = pair();
        let old = connector(7, vec![]);
        let next = connector(
            8,
            vec![UpgradeTarget {
                label: 7,
                index: 0,
                tx: Arc::new(tx),
            }],
        );
        let sender = next.udp[0].1.relay().unwrap();
        let receiver = old.udp[0].1.relay().unwrap();
        receiver.attach();
        let mut cid = Cid::default();
        cid[8..].copy_from_slice(&7_u64.to_be_bytes());
        let keys = packet::initial(&cid);
        let seal =
            |level, id: &[u8]| packet::seal(level, id, b"client", 0, &[1], &keys.remote).unwrap();
        let forward = |bytes: &[u8]| {
            let mut slot = Datagram {
                len: bytes.len(),
                ..Default::default()
            };
            slot.bytes[..bytes.len()].copy_from_slice(bytes);
            sender.forward(&slot, &mut Batch::default())
        };
        let mut flight = seal(Level::Initial, &cid);
        let handshake = seal(Level::Handshake, &cid);
        flight.extend(&handshake);
        flight.extend(seal(Level::Application, &cid));
        for bytes in [&handshake, &flight] {
            assert!(forward(bytes));
            assert!(old.drain_upgrade_inbox(&rx));
            let mut slot = Datagram::default();
            assert_eq!(receiver.receive(std::slice::from_mut(&mut slot)), 1);
            assert_eq!(&slot.bytes[..slot.len], bytes);
        }

        let other = [9; 16];
        assert!(!forward(&seal(Level::Initial, &other)));
        assert!(!forward(&seal(Level::Initial, b"original")));
        assert!(!forward(&handshake[..handshake.len() - 1]));
        let mut mixed = handshake.clone();
        mixed.extend(seal(Level::Application, &other));
        assert!(!forward(&mixed));
        let mut unknown_version = handshake;
        unknown_version[4] = 2;
        assert!(!forward(&unknown_version));
        assert!(rx.recv::<UpgradeDatagram>().unwrap().is_none());
    }

    #[test]
    fn drained_reader_keeps_forwarding_on_removed_address_without_its_inbox() {
        let (tx, rx) = pair();
        let worker = connector(
            8,
            vec![UpgradeTarget {
                label: 7,
                index: 0,
                tx: Arc::new(tx),
            }],
        );
        #[cfg(target_os = "linux")]
        let poller = {
            let poller = Poller::new().unwrap();
            worker.register_udp(&poller, 42).unwrap();
            worker.set_udp_ownership(true, &poller, 42).unwrap();
            poller
        };
        #[cfg(windows)]
        worker.set_windows_udp_ownership(true).unwrap();
        let socket = &worker.udp[0].1;
        let relay = socket.relay().unwrap();
        relay.attach();
        relay.attach();
        relay.finish_drain();
        let (_sender, receiver) = pair();
        let mut inbox = Some(receiver);
        let finish = |inbox: &mut Option<Channel>| {
            worker
                .finish_quic_handoff(
                    #[cfg(target_os = "linux")]
                    &poller,
                    inbox,
                )
                .unwrap()
        };
        assert!(!finish(&mut inbox));
        assert!(inbox.is_some());
        relay.detach(true);
        assert!(!finish(&mut inbox));
        assert!(inbox.is_some());
        relay.finish_drain();
        assert!(!finish(&mut inbox));
        assert!(inbox.is_none());
        assert!(socket.is_receiving());
        assert!(worker.prune_upgrade_routes(true));
        let mut packet = Datagram {
            len: 48,
            ..Default::default()
        };
        packet.bytes[0] = 0x40;
        packet.bytes[9..17].copy_from_slice(&7_u64.to_be_bytes());
        assert!(relay.forward(&packet, &mut Batch::default()));
        assert!(rx.recv::<UpgradeDatagram>().unwrap().is_some());

        drop(rx);
        assert!(finish(&mut inbox));
        assert!(!socket.is_receiving());
        assert_eq!(
            socket.local_addr().unwrap_err().kind(),
            io::ErrorKind::NotConnected
        );
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn revoked_reader_drops_inherited_senders_while_its_own_quic_drains() {
        let (local, _local_rx) = pair();
        let (external, _external_rx) = pair();
        let local = Arc::new(local);
        let external = Arc::new(external);
        let local_fd = Arc::downgrade(&local);
        let external_fd = Arc::downgrade(&external);
        let worker = planned_connector(
            Handoff {
                quic: true,
                group: None,
                label: 9,
                shared: vec![],
                previous: vec![Target {
                    label: 8,
                    generation: 1,
                    slot: 0,
                    index: 0,
                    inbox: Some(LocalInbox::new(1, local)),
                }],
                external: vec![UpgradeTarget {
                    label: 7,
                    index: 0,
                    tx: external,
                }],
            },
            Arc::new(LocalPeers),
        );
        let poller = Poller::new().unwrap();
        worker.register_udp(&poller, 42).unwrap();
        let relay = worker.udp[0].1.relay().unwrap();
        relay.attach();
        let (_sender, receiver) = pair();
        let mut inbox = Some(receiver);
        // Before the final grant a reader can still acquire the queue.
        assert!(worker.prune_upgrade_routes(false));
        worker.set_udp_ownership(true, &poller, 42).unwrap();
        assert!(worker.prune_upgrade_routes(true));
        assert!(local_fd.upgrade().is_some() && external_fd.upgrade().is_some());
        // A successor now forwards to both generations directly. This
        // worker still needs its own inbox and UDP socket for replies.
        worker.set_udp_ownership(false, &poller, 42).unwrap();
        assert!(!worker.finish_quic_handoff(&poller, &mut inbox).unwrap());
        assert!(!worker.prune_upgrade_routes(true));
        assert!(local_fd.upgrade().is_none());
        assert!(external_fd.upgrade().is_none());
        assert!(inbox.is_some());
        assert!(worker.udp[0].1.local_addr().is_ok());
        relay.finish_drain();
        assert!(worker.finish_quic_handoff(&poller, &mut inbox).unwrap());
        assert!(inbox.is_none());
    }

    #[test]
    fn worker_prunes_dead_relay_fds_without_losing_live_routes() {
        let (first, first_rx) = pair();
        let (second, second_rx) = pair();
        let first = Arc::new(first);
        let second = Arc::new(second);
        let first_fd = Arc::downgrade(&first);
        let second_fd = Arc::downgrade(&second);
        let worker = connector(
            3,
            vec![
                UpgradeTarget {
                    label: 1,
                    index: 0,
                    tx: first,
                },
                UpgradeTarget {
                    label: 2,
                    index: 0,
                    tx: second,
                },
            ],
        );
        let relay = worker.udp[0].1.relay().unwrap();
        drop(first_rx);
        assert!(worker.prune_upgrade_routes(false));
        assert!(first_fd.upgrade().is_none());
        assert!(second_fd.upgrade().is_some());
        assert!(relay.has_routes() && relay.serves_previous());
        drop(second_rx);
        assert!(!worker.prune_upgrade_routes(false));
        assert!(second_fd.upgrade().is_none());
        assert!(!relay.has_routes() && !relay.serves_previous());
    }

    #[test]
    fn upgrade_inbox_is_bounded_and_reports_eof_after_its_last_batch() {
        let (tx, rx) = pair();
        for _ in 0..=FORWARD_BATCH {
            tx.send(&UpgradeDatagram(vec![1]), None).unwrap();
        }
        drop(tx);
        let old = connector(7, vec![]);
        assert!(old.drain_upgrade_inbox(&rx));
        assert!(!old.drain_upgrade_inbox(&rx));
    }

    #[cfg(windows)]
    #[test]
    fn full_upgrade_pipe_retains_whole_datagrams_and_resumes_after_drain() {
        let (tx, rx) = pair();
        let packet = UpgradeDatagram(vec![9; 1472]);
        let mut queued = 0;
        loop {
            match tx.send(&packet, None) {
                Ok(()) => queued += 1,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(e) => panic!("relay send: {e}"),
            }
            assert!(queued < 1024);
        }
        assert!(queued > 0 && tx.is_alive());
        for _ in 0..queued {
            assert_eq!(
                rx.recv::<UpgradeDatagram>().unwrap().unwrap().message.0,
                packet.0
            );
        }
        assert!(rx.recv::<UpgradeDatagram>().unwrap().is_none());
        tx.send(&packet, None).unwrap();
        assert_eq!(
            rx.recv::<UpgradeDatagram>().unwrap().unwrap().message.0,
            packet.0
        );
    }
}
