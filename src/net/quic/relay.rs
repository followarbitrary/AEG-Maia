//! Dedicated queues go straight to the local QUIC server. Readers sharing a
//! queue agree on one owner for each fixed network path. Across generations,
//! the new readers relay 1-RTT datagrams back to the original connection.
#[cfg(any(test, target_os = "linux", windows))]
use super::SHARED_BATCH;
use super::{Cid, Datagram, MAX_PAYLOAD};
use crate::{
    module::{PeerDirectory, PeerInfo},
    peer::{MAX_PEER_PAYLOAD, PeerTransport},
};
use std::{
    collections::VecDeque,
    net::{IpAddr, SocketAddr},
    sync::{Arc, Mutex},
};

/// Business module names cannot contain "::". This stays on the direct
/// authenticated worker channel, independent of the supervisor control queue.
pub(crate) const RELAY_MODULE: &str = "core::quic";

#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub(crate) struct Target {
    pub label: u64,
    pub generation: u64,
    pub slot: usize,
    pub index: usize,
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub(crate) struct Handoff {
    pub label: u64,
    /// Empty for a dedicated queue. Otherwise the same ordered list,
    /// including self, is installed in each reader of this queue.
    pub shared: Vec<Target>,
    pub previous: Vec<Target>,
}

// Private payload of the authenticated peer message. All readers belong to
// the same master and executable. Avoid formatting/parsing socket addresses,
// and preserve IPv6 flowinfo and scope ID through the handoff. Big endian:
// index:u16, two family tags, port:u16, flowinfo:u32, scope:u32, two IPs.
const HEADER: usize = 14 + 16 + 16;
type Frame = [u8; HEADER + MAX_PAYLOAD];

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

fn encode<'a>(index: usize, datagram: &Datagram, out: &'a mut Frame) -> Option<&'a [u8]> {
    if !(1..=MAX_PAYLOAD).contains(&datagram.len) {
        return None;
    }
    let index = u16::try_from(index).ok()?;
    let out = out.get_mut(..HEADER + datagram.len)?;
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
    out[HEADER..].copy_from_slice(&datagram.bytes[..datagram.len]);
    Some(out)
}

// Only readers of the same shared queue batch their messages. Collect at
// most SHARED_BATCH packets during one turn and send before leaving that
// socket. Never retain traffic between ticks or across a receiver change.
#[derive(Default)]
pub(super) struct Batch(Vec<(PeerInfo, Vec<u8>)>);

impl Batch {
    fn push(&mut self, peer: PeerInfo, packet: &[u8], transport: &dyn PeerTransport) {
        let size = packet.len() + 2;
        let buf = if let Some((_, buf)) = self.0.iter_mut().find(|(p, _)| *p == peer) {
            if buf.len() + size > MAX_PEER_PAYLOAD {
                let _ = transport.try_send(&peer, RELAY_MODULE, buf);
                buf.clear();
            }
            buf
        } else {
            self.0.push((peer, Vec::with_capacity(size.max(512))));
            &mut self.0.last_mut().unwrap().1
        };
        buf.extend_from_slice(&(packet.len() as u16).to_be_bytes());
        buf.extend_from_slice(packet);
    }

    pub(super) fn flush(&mut self, relay: &Relay) {
        for (peer, buf) in self.0.drain(..) {
            let _ = relay.transport.try_send(&peer, RELAY_MODULE, &buf);
        }
    }
}

struct Forwarded {
    peer: SocketAddr,
    local: Option<IpAddr>,
    payload: Vec<u8>,
}

#[cfg(any(test, target_os = "linux", windows))]
impl Forwarded {
    fn decode(payload: Vec<u8>) -> Option<(usize, Self)> {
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
                payload,
            },
        ))
    }
}

#[derive(Default)]
struct Inbox {
    users: usize,
    packets: VecDeque<Forwarded>,
}

pub(in crate::net) struct Relay {
    plan: Handoff,
    peers: Arc<dyn PeerDirectory>,
    transport: Arc<dyn PeerTransport>,
    inbox: Mutex<Inbox>,
}

impl std::fmt::Debug for Relay {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Relay")
            .field("plan", &self.plan)
            .finish_non_exhaustive()
    }
}

fn label(packet: &[u8]) -> Option<u64> {
    // Short header with a complete local CID and header protection sample.
    // Never dispatch Initial attempts, Handshake packets or truncated inputs.
    if packet.len() < 1 + size_of::<Cid>() + 20 || packet[0] & 0xc0 != 0x40 {
        return None;
    }
    Some(u64::from_be_bytes(packet[9..17].try_into().ok()?))
}

impl Relay {
    #[cfg(any(test, target_os = "linux", windows))]
    fn new(
        mut plan: Handoff,
        peers: Arc<dyn PeerDirectory>,
        transport: Arc<dyn PeerTransport>,
    ) -> Self {
        // Never reorder shared: every reader hashes into that exact order.
        plan.previous.sort_unstable_by_key(|target| target.label);
        plan.previous.shrink_to_fit();
        plan.shared.shrink_to_fit();
        Self {
            plan,
            peers,
            transport,
            inbox: Mutex::default(),
        }
    }

    pub(super) fn attach(&self) {
        self.inbox.lock().unwrap().users += 1;
    }

    pub(super) fn detach(&self) {
        let mut inbox = self.inbox.lock().unwrap();
        inbox.users -= 1;
        if inbox.users == 0 {
            // The connector can outlive the server or attach a replacement.
            inbox.packets = VecDeque::new();
        }
    }

    #[cfg(any(test, target_os = "linux", windows))]
    pub(in crate::net) fn in_use(&self) -> bool {
        self.inbox.lock().unwrap().users != 0
    }

    pub(super) fn label(&self) -> [u8; 8] {
        self.plan.label.to_be_bytes()
    }

    // A final graceful Quit keeps the last UDP owner alive to relay ACKs.
    // All edges point to strictly earlier generations, never to a successor.
    pub(in crate::net) fn serves_previous(&self) -> bool {
        self.plan.previous.iter().any(|target| {
            self.peers
                .peer(target.slot)
                .is_some_and(|peer| peer.generation == target.generation)
        })
    }

    pub(super) fn has_routes(&self) -> bool {
        self.shared() || !self.plan.previous.is_empty()
    }

    pub(super) fn shared(&self) -> bool {
        !self.plan.shared.is_empty()
    }

    // The path is fixed for the lifetime of a Maia QUIC connection. This
    // covers the first Initial, retransmits, coalesced long headers and all
    // later packets even as the DCID changes during the handshake.
    fn owner(&self, peer: SocketAddr, local: Option<IpAddr>) -> Option<&Target> {
        use std::hash::{DefaultHasher, Hash, Hasher};
        let salt = self.plan.shared.first()?.label;
        let mut hash = DefaultHasher::new();
        (salt, peer, local).hash(&mut hash);
        Some(&self.plan.shared[hash.finish() as usize % self.plan.shared.len()])
    }

    pub(super) fn forward(&self, datagram: &Datagram, batch: &mut Batch) -> bool {
        let data = &datagram.bytes[..datagram.len];
        // Established connections in a draining worker take precedence.
        // Never trust a packet-supplied slot or listener index.
        let (target, batchable) = if let Some(route) = label(data) {
            if route == self.plan.label {
                return false;
            }
            if let Ok(index) = self.plan.previous.binary_search_by_key(&route, |t| t.label) {
                (&self.plan.previous[index], false)
            } else if let Some(owner) = self
                .owner(datagram.peer, datagram.local)
                .filter(|t| t.label == route)
            {
                (owner, true)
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
            if owner.label == self.plan.label {
                return false;
            }
            (owner, true)
        };
        if let Some(peer) = self
            .peers
            .peer(target.slot)
            .filter(|p| p.generation == target.generation)
        {
            let mut frame = [0; HEADER + MAX_PAYLOAD];
            if let Some(bytes) = encode(target.index, datagram, &mut frame) {
                // A full or stale inbox is ordinary datagram loss. Never
                // stall the current generation or retry in a busy loop.
                if batchable {
                    batch.push(peer, bytes, self.transport.as_ref());
                } else {
                    let _ = self.transport.try_send(&peer, RELAY_MODULE, bytes);
                }
            }
        }
        true
    }

    #[cfg(any(test, target_os = "linux", windows))]
    fn deliver(&self, packet: Forwarded, same_generation: bool, receiving: bool) {
        if same_generation {
            if !receiving
                || self
                    .owner(packet.peer, packet.local)
                    .is_none_or(|owner| owner.label != self.plan.label)
            {
                return;
            }
        } else if receiving || label(&packet.payload[HEADER..]) != Some(self.plan.label) {
            return;
        }
        // The worker drains at most 16 peer messages each turn. Synchronize
        // the attachment check with detach so a dropped server holds no data.
        let mut inbox = self.inbox.lock().unwrap();
        let capacity = if same_generation {
            super::SHARED_INBOX
        } else {
            SHARED_BATCH
        };
        if inbox.users != 0 && inbox.packets.len() < capacity {
            inbox.packets.push_back(packet);
        }
    }

    pub(super) fn receive(&self, slots: &mut [Datagram]) -> usize {
        let mut inbox = self.inbox.lock().unwrap();
        let count = slots.len().min(inbox.packets.len());
        for (slot, forwarded) in slots.iter_mut().zip(inbox.packets.drain(..count)) {
            let data = &forwarded.payload[HEADER..];
            slot.bytes[..data.len()].copy_from_slice(data);
            slot.len = data.len();
            slot.peer = forwarded.peer;
            slot.local = forwarded.local;
        }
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
    ) {
        for ((_, socket), plan) in self.udp.iter().zip(plans) {
            socket.install_relay(Relay::new(plan, peers.clone(), transport.clone()));
        }
    }

    pub(crate) fn deliver_quic(&self, payload: Vec<u8>, same_generation: bool) {
        if !same_generation {
            return self.route_quic(payload, false);
        }
        // The outer peer transport verifies sender, destination and size.
        // The count bound also limits the work for malformed length fields.
        let mut bytes = payload.as_slice();
        for _ in 0..SHARED_BATCH {
            let Some((length, rest)) = bytes.split_first_chunk::<2>() else {
                return;
            };
            let len = usize::from(u16::from_be_bytes(*length));
            if !(HEADER + 1..=HEADER + MAX_PAYLOAD).contains(&len) || len > rest.len() {
                return;
            }
            self.route_quic(rest[..len].to_vec(), true);
            bytes = &rest[len..];
        }
    }

    fn route_quic(&self, payload: Vec<u8>, same_generation: bool) {
        let Some((index, packet)) = Forwarded::decode(payload) else {
            return;
        };
        let Some((_, socket)) = self.udp.get(index) else {
            return;
        };
        if let Some(relay) = socket.relay() {
            relay.deliver(packet, same_generation, socket.is_receiving());
        }
    }
}

#[cfg(test)]
mod tests;
