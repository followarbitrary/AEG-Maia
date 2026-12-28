//! A listener always has one kernel reader. During a generation overlap its
//! new owner forwards 1-RTT datagrams for older connections to their original
//! worker. Only that worker has the connection, keys and stream state.
use super::{Cid, Datagram};
#[cfg(target_os = "linux")]
use crate::platform::{Channel, Poller};
use crate::{module::PeerDirectory, peer::PeerTransport};
use std::{
    collections::VecDeque,
    io,
    net::{IpAddr, SocketAddr},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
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

#[cfg(any(target_os = "linux", windows))]
#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub(crate) struct Handoff {
    pub label: u64,
    pub previous: Vec<Target>,
    // Only the master transfers descriptors. Linux workers inherit these
    // routes directly, without merging two independent peer directories.
    #[cfg(target_os = "linux")]
    #[serde(skip)]
    pub external: Vec<UpgradeTarget>,
}

#[cfg(target_os = "linux")]
#[derive(Clone, Debug)]
pub(crate) struct UpgradeTarget {
    pub label: u64,
    pub index: usize,
    pub tx: Arc<Channel>,
}

#[cfg(target_os = "linux")]
impl UpgradeTarget {
    pub fn is_alive(&self) -> bool {
        use std::os::fd::AsRawFd;
        let mut fd = libc::pollfd {
            fd: self.tx.as_raw_fd(),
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

// One dedicated sequenced packet carries exactly the same address header
// and original datagram as a local RELAY_MODULE payload, without peer IDs.
#[cfg(target_os = "linux")]
struct UpgradeDatagram(Vec<u8>);

#[cfg(target_os = "linux")]
impl crate::ipc::Packet for UpgradeDatagram {
    fn encode(&self) -> io::Result<Vec<u8>> {
        Ok(self.0.clone())
    }

    fn decode(bytes: &[u8]) -> io::Result<Self> {
        if bytes.len() > 160 + 1472 {
            return Err(io::ErrorKind::InvalidData.into());
        }
        Ok(Self(bytes.to_vec()))
    }

    fn descriptor_count(&self) -> usize {
        0
    }
}

struct Forwarded {
    peer: SocketAddr,
    local: Option<IpAddr>,
    payload: Vec<u8>,
    offset: usize,
}

pub(in crate::net) struct Relay {
    label: u64,
    previous: Vec<Target>,
    #[cfg(target_os = "linux")]
    external: Mutex<Vec<UpgradeTarget>>,
    #[cfg(target_os = "linux")]
    has_external: AtomicBool,
    peers: Arc<dyn PeerDirectory>,
    transport: Arc<dyn PeerTransport>,
    inbox: Mutex<VecDeque<Forwarded>>,
    attached: AtomicBool,
    #[cfg(target_os = "linux")]
    drained: AtomicBool,
}

impl std::fmt::Debug for Relay {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Relay")
            .field("label", &self.label)
            .field("previous", &self.previous)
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
        self.attached.store(true, Ordering::Relaxed)
    }

    #[cfg(any(target_os = "linux", windows))]
    pub(in crate::net) fn in_use(&self) -> bool {
        self.attached.load(Ordering::Relaxed)
    }

    #[cfg(target_os = "linux")]
    pub(super) fn finish_drain(&self) {
        self.drained.store(true, Ordering::Relaxed);
    }

    pub(super) fn label(&self) -> [u8; 8] {
        self.label.to_be_bytes()
    }

    // A final graceful Quit keeps the last UDP owner alive to relay ACKs.
    // All edges point to strictly earlier generations, never to a successor.
    pub(in crate::net) fn serves_previous(&self) -> bool {
        #[cfg(target_os = "linux")]
        if self.has_external.load(Ordering::Relaxed)
            && self
                .external
                .lock()
                .unwrap()
                .iter()
                .any(UpgradeTarget::is_alive)
        {
            return true;
        }
        self.previous.iter().any(|target| {
            self.peers
                .peer(target.slot)
                .is_some_and(|peer| peer.generation == target.generation)
        })
    }

    pub(super) fn has_routes(&self) -> bool {
        #[cfg(target_os = "linux")]
        if self.has_external.load(Ordering::Relaxed) {
            return true;
        }
        !self.previous.is_empty()
    }

    pub(super) fn forward(&self, datagram: &Datagram) -> bool {
        if !self.has_routes() {
            return false;
        }
        let data = &datagram.bytes[..datagram.len];
        let Some(route) = label(data) else {
            return false;
        };
        if route == self.label {
            return false;
        }
        // The public CID is only a hint. All destinations and listener indices
        // come from the master. A full or stale inbox is ordinary datagram loss.
        let payload = |index: usize| {
            let mut bytes = serde_json::to_vec(&(index, datagram.peer, datagram.local)).ok()?;
            bytes.push(b'\n');
            bytes.extend_from_slice(data);
            Some(bytes)
        };
        #[cfg(target_os = "linux")]
        if self.has_external.load(Ordering::Relaxed) {
            let targets = self.external.lock().unwrap();
            if let Some(target) = targets.iter().find(|p| p.label == route) {
                if let Some(bytes) = payload(target.index) {
                    let _ = target.tx.send(&UpgradeDatagram(bytes), None);
                }
                return true;
            }
        }
        if let Some(target) = self.previous.iter().find(|p| p.label == route) {
            if let Some(peer) = self
                .peers
                .peer(target.slot)
                .filter(|p| p.generation == target.generation)
            {
                if let Some(bytes) = payload(target.index) {
                    let _ = self.transport.try_send(&peer, RELAY_MODULE, &bytes);
                }
            }
        }
        true
    }

    pub(super) fn receive(&self, slot: &mut Datagram) -> io::Result<usize> {
        let forwarded = self
            .inbox
            .lock()
            .unwrap()
            .pop_front()
            .ok_or(io::ErrorKind::WouldBlock)?;
        let data = &forwarded.payload[forwarded.offset..];
        slot.bytes[..data.len()].copy_from_slice(data);
        slot.len = data.len();
        slot.peer = forwarded.peer;
        slot.local = forwarded.local;
        Ok(1)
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
                label: plan.label,
                previous: plan.previous,
                #[cfg(target_os = "linux")]
                has_external: AtomicBool::new(!plan.external.is_empty()),
                #[cfg(target_os = "linux")]
                external: Mutex::new(plan.external),
                peers: peers.clone(),
                transport: transport.clone(),
                inbox: Mutex::default(),
                attached: Default::default(),
                #[cfg(target_os = "linux")]
                drained: Default::default(),
            });
        }
    }

    // The master's copy cannot release this fork's references. Once a worker
    // has no external routes it never gains more, even across later upgrades.
    #[cfg(target_os = "linux")]
    pub(crate) fn prune_upgrade_routes(&self) -> bool {
        let mut remaining = false;
        for relay in self.udp.iter().filter_map(|(_, socket)| socket.relay()) {
            if relay.has_external.load(Ordering::Relaxed) {
                let mut targets = relay.external.lock().unwrap();
                targets.retain(UpgradeTarget::is_alive);
                if targets.is_empty() {
                    relay.has_external.store(false, Ordering::Relaxed);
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
    #[cfg(target_os = "linux")]
    pub(crate) fn finish_quic_handoff(
        &self,
        poller: &Poller,
        inbox: &mut Option<Channel>,
    ) -> io::Result<bool> {
        let mut local = false;
        let mut forwarding = false;
        for (_, socket) in self.udp.iter() {
            if let Some(relay) = socket.relay().filter(|r| r.in_use()) {
                if !relay.drained.load(Ordering::Relaxed) {
                    local = true;
                } else if socket.is_receiving() && relay.serves_previous() {
                    forwarding = true;
                } else {
                    socket.close_drained_quic(poller)?;
                }
            }
        }
        if !local {
            *inbox = None;
        }
        Ok(!local && !forwarding)
    }

    // Return false on EOF or a broken channel so the worker drops its epoll
    // watch. Never let forwarded packets starve the worker's other work.
    #[cfg(target_os = "linux")]
    pub(crate) fn drain_upgrade_inbox(&self, inbox: &Channel) -> bool {
        for _ in 0..16 {
            match inbox.recv::<UpgradeDatagram>() {
                Ok(Some(packet)) => self.deliver_quic(packet.message.0),
                Ok(None) => break,
                Err(e) if e.kind() == io::ErrorKind::InvalidData => continue,
                Err(_) => return false,
            }
        }
        true
    }

    pub(crate) fn deliver_quic(&self, payload: Vec<u8>) {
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
        if socket.is_receiving() || data.len() > 1472 || label(data) != Some(relay.label) {
            return;
        }
        // Preserve one bounded batch per socket until QUIC can authenticate
        // and process it in tick. Both relay paths share this limit.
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

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use crate::{module::PeerInfo, net::ListenerBinding, platform::Channel};
    use std::net::UdpSocket;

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
        let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
        let binding = ListenerBinding {
            module: "probe".into(),
            name: "test".into(),
            address: socket.local_addr().unwrap(),
        };
        let connector = super::super::Connector::new().with_udp_listeners(vec![(binding, socket)]);
        connector.install_quic_handoff(
            vec![Handoff {
                label,
                previous: vec![],
                external,
            }],
            Arc::new(LocalPeers),
            Arc::new(LocalPeers),
        );
        connector
    }

    #[test]
    fn upgrade_routes_only_short_packets_to_the_matching_live_inbox() {
        let (tx, rx) = Channel::pair().unwrap();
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
        assert!(sender.has_routes() && sender.serves_previous());
        let mut packet = Datagram {
            len: 48,
            local: Some("127.0.0.1".parse().unwrap()),
            peer: "127.0.0.2:49999".parse().unwrap(),
            ..Default::default()
        };
        packet.bytes[9..17].copy_from_slice(&7_u64.to_be_bytes());
        packet.bytes[0] = 0xe0;
        assert!(!sender.forward(&packet));
        packet.bytes[0] = 0x40;
        assert!(sender.forward(&packet));
        assert!(old.drain_upgrade_inbox(&rx));
        let mut delivered = Datagram::default();
        assert_eq!(receiver.receive(&mut delivered).unwrap(), 1);
        assert_eq!(delivered.local, packet.local);
        assert_eq!(delivered.peer, packet.peer);
        assert_eq!(
            &delivered.bytes[..delivered.len],
            &packet.bytes[..packet.len]
        );
        assert_eq!(
            receiver.receive(&mut delivered).unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        drop(rx);
        assert!(!sender.serves_previous());
    }

    #[test]
    fn drained_reader_keeps_forwarding_on_removed_address_without_its_inbox() {
        let (tx, rx) = Channel::pair().unwrap();
        let worker = connector(
            8,
            vec![UpgradeTarget {
                label: 7,
                index: 0,
                tx: Arc::new(tx),
            }],
        );
        let poller = Poller::new().unwrap();
        worker.register_udp(&poller, 42).unwrap();
        worker.set_udp_ownership(true, &poller, 42).unwrap();
        let socket = &worker.udp[0].1;
        let relay = socket.relay().unwrap();
        relay.attach();
        relay.finish_drain();
        let (_sender, receiver) = Channel::pair().unwrap();
        let mut inbox = Some(receiver);
        assert!(!worker.finish_quic_handoff(&poller, &mut inbox).unwrap());
        assert!(inbox.is_none());
        assert!(socket.is_receiving());
        let mut packet = Datagram {
            len: 48,
            ..Default::default()
        };
        packet.bytes[0] = 0x40;
        packet.bytes[9..17].copy_from_slice(&7_u64.to_be_bytes());
        assert!(relay.forward(&packet));
        assert!(rx.recv::<UpgradeDatagram>().unwrap().is_some());

        drop(rx);
        assert!(worker.finish_quic_handoff(&poller, &mut inbox).unwrap());
        assert!(!socket.is_receiving());
        assert_eq!(
            socket.local_addr().unwrap_err().kind(),
            io::ErrorKind::NotConnected
        );
    }

    #[test]
    fn worker_prunes_dead_relay_fds_without_losing_live_routes() {
        let (first, first_rx) = Channel::pair().unwrap();
        let (second, second_rx) = Channel::pair().unwrap();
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
        assert!(worker.prune_upgrade_routes());
        assert!(first_fd.upgrade().is_none());
        assert!(second_fd.upgrade().is_some());
        assert!(relay.has_routes() && relay.serves_previous());
        drop(second_rx);
        assert!(!worker.prune_upgrade_routes());
        assert!(second_fd.upgrade().is_none());
        assert!(!relay.has_routes() && !relay.serves_previous());
    }

    #[test]
    fn upgrade_inbox_is_bounded_and_reports_eof_after_its_last_batch() {
        let (tx, rx) = Channel::pair().unwrap();
        for _ in 0..17 {
            tx.send(&UpgradeDatagram(vec![1]), None).unwrap();
        }
        drop(tx);
        let old = connector(7, vec![]);
        assert!(old.drain_upgrade_inbox(&rx));
        assert!(!old.drain_upgrade_inbox(&rx));
    }
}
