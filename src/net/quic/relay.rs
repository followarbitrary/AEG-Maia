//! Dedicated queues go straight to the local QUIC server. Readers sharing a
//! queue agree on one owner for each fixed network path. Across generations,
//! the new readers relay 1-RTT datagrams back to the original connection.
use super::{Cid, Datagram};
use crate::{module::PeerDirectory, peer::PeerTransport};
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

struct Forwarded {
    peer: SocketAddr,
    local: Option<IpAddr>,
    payload: Vec<u8>,
    offset: usize,
}

pub(in crate::net) struct Relay {
    plan: Handoff,
    peers: Arc<dyn PeerDirectory>,
    transport: Arc<dyn PeerTransport>,
    inbox: Mutex<VecDeque<Forwarded>>,
    attached: std::sync::atomic::AtomicBool,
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
    pub(super) fn attach(&self) {
        self.attached
            .store(true, std::sync::atomic::Ordering::Relaxed)
    }

    #[cfg(any(target_os = "linux", windows))]
    pub(in crate::net) fn in_use(&self) -> bool {
        self.attached.load(std::sync::atomic::Ordering::Relaxed)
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

    pub(super) fn forward(&self, datagram: &Datagram) -> bool {
        let data = &datagram.bytes[..datagram.len];
        // Established connections in a draining worker take precedence.
        // Never trust a packet-supplied slot or listener index.
        let previous = if self.plan.previous.is_empty() {
            None
        } else if let Some(route) = label(data) {
            if route == self.plan.label {
                return false;
            }
            self.plan.previous.iter().find(|p| p.label == route)
        } else {
            None
        };
        if let Some(target) = previous.or_else(|| self.owner(datagram.peer, datagram.local)) {
            if target.label == self.plan.label {
                return false;
            }
            if let Some(peer) = self
                .peers
                .peer(target.slot)
                .filter(|p| p.generation == target.generation)
            {
                // Only a small address header is serialized. Preserve the
                // authenticated packet unchanged, including the original DCID.
                if let Ok(mut bytes) =
                    serde_json::to_vec(&(target.index, datagram.peer, datagram.local))
                {
                    bytes.push(b'\n');
                    bytes.extend_from_slice(data);
                    // A full or stale inbox is ordinary datagram loss. Never
                    // stall the current generation or retry in a busy loop.
                    let _ = self.transport.try_send(&peer, RELAY_MODULE, &bytes);
                }
            }
            return true;
        }
        false
    }

    pub(super) fn receive(&self, slot: &mut Datagram) -> bool {
        let Some(forwarded) = self.inbox.lock().unwrap().pop_front() else {
            return false;
        };
        let data = &forwarded.payload[forwarded.offset..];
        slot.bytes[..data.len()].copy_from_slice(data);
        slot.len = data.len();
        slot.peer = forwarded.peer;
        slot.local = forwarded.local;
        true
    }
}

#[cfg(any(target_os = "linux", windows))]
impl super::Connector {
    pub(crate) fn install_quic_handoff(
        &self,
        plans: Vec<Handoff>,
        peers: Arc<dyn PeerDirectory>,
        transport: Arc<dyn PeerTransport>,
    ) {
        for ((_, socket), plan) in self.udp.iter().zip(plans) {
            socket.install_relay(Relay {
                plan,
                peers: peers.clone(),
                transport: transport.clone(),
                inbox: Mutex::default(),
                attached: Default::default(),
            });
        }
    }

    pub(crate) fn deliver_quic(&self, payload: Vec<u8>, same_generation: bool) {
        let Some(split) = payload.iter().take(160).position(|&v| v == b'\n') else {
            return;
        };
        let Ok((index, peer, local)) =
            serde_json::from_slice::<(usize, SocketAddr, Option<IpAddr>)>(&payload[..split])
        else {
            return;
        };
        let Some((_, socket)) = self.udp.get(index) else {
            return;
        };
        let Some(relay) = socket.relay() else { return };
        let offset = split + 1;
        let data = &payload[offset..];
        if data.len() > 1472 || !relay.in_use() {
            return;
        }
        if same_generation {
            if !socket.is_receiving()
                || relay
                    .owner(peer, local)
                    .is_none_or(|owner| owner.label != relay.plan.label)
            {
                return;
            }
        } else if socket.is_receiving() || label(data) != Some(relay.plan.label) {
            return;
        }
        // The worker drains at most 16 peer messages each turn. Preserve one
        // batch per socket until QUIC can authenticate and process it in tick.
        let mut inbox = relay.inbox.lock().unwrap();
        if inbox.len() < 16 {
            inbox.push_back(Forwarded {
                peer,
                local,
                payload,
                offset,
            });
        }
    }
}
