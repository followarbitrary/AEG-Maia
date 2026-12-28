//! A listener always has one kernel reader. During a generation overlap its
//! new owner forwards 1-RTT datagrams for older connections to their original
//! worker. Only that worker has the connection, keys and stream state.
use super::{Cid, Datagram};
#[cfg(windows)]
use crate::platform::windows::{Channel, relay::Sender};
#[cfg(target_os = "linux")]
use crate::platform::{Channel, Channel as Sender, Poller};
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
    // Local traffic still uses the peer transport. Only the QUIC inbox
    // closes when a worker finishes QUIC but keeps unrelated TCP streams.
    #[cfg(any(target_os = "linux", windows))]
    #[serde(skip)]
    pub inbox: Option<Arc<LocalInbox>>,
}

#[cfg(any(target_os = "linux", windows))]
#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub(crate) struct Handoff {
    pub label: u64,
    pub previous: Vec<Target>,
    // Inherited by fork, or imported separately from the Windows snapshot.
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
fn inbox_alive(sender: &Sender) -> bool {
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

// One dedicated message carries exactly the same address header
// and original datagram as a local RELAY_MODULE payload, without peer IDs.
#[cfg(any(target_os = "linux", windows))]
struct UpgradeDatagram(Vec<u8>);

#[cfg(any(target_os = "linux", windows))]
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
    #[cfg(any(target_os = "linux", windows))]
    external: Mutex<Vec<UpgradeTarget>>,
    #[cfg(any(target_os = "linux", windows))]
    has_external: AtomicBool,
    peers: Arc<dyn PeerDirectory>,
    transport: Arc<dyn PeerTransport>,
    inbox: Mutex<VecDeque<Forwarded>>,
    attached: AtomicBool,
    #[cfg(any(target_os = "linux", windows))]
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

    #[cfg(any(target_os = "linux", windows))]
    pub(super) fn finish_drain(&self) {
        self.drained.store(true, Ordering::Relaxed);
    }

    pub(super) fn label(&self) -> [u8; 8] {
        self.label.to_be_bytes()
    }

    // A final graceful Quit keeps the last UDP owner alive to relay ACKs.
    // All edges point to strictly earlier generations, never to a successor.
    pub(in crate::net) fn serves_previous(&self) -> bool {
        #[cfg(any(target_os = "linux", windows))]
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
        #[cfg(any(target_os = "linux", windows))]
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
                has_external: AtomicBool::new(!plan.external.is_empty()),
                external: Mutex::new(plan.external),
                peers: peers.clone(),
                transport: transport.clone(),
                inbox: Mutex::default(),
                attached: Default::default(),
                drained: Default::default(),
            });
        }
    }

    // The master's copy cannot release this worker's references. The set
    // of inherited inboxes can only shrink, even across later upgrades.
    pub(crate) fn prune_upgrade_routes(&self) -> bool {
        let mut remaining = false;
        for relay in self.udp.iter().filter_map(|(_, socket)| socket.relay()) {
            for inbox in relay
                .previous
                .iter()
                .filter_map(|target| target.inbox.as_ref())
            {
                remaining |= inbox.is_alive();
            }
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
    pub(crate) fn finish_quic_handoff(
        &self,
        #[cfg(target_os = "linux")] poller: &Poller,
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
                    socket.close_drained_quic(
                        #[cfg(target_os = "linux")]
                        poller,
                    )?;
                }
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

#[cfg(all(test, any(target_os = "linux", windows)))]
mod tests {
    use super::*;
    use crate::{module::PeerInfo, net::ListenerBinding};
    use std::net::UdpSocket;

    #[cfg(target_os = "linux")]
    fn pair() -> (Sender, Channel) {
        Channel::pair().unwrap()
    }

    #[cfg(windows)]
    fn pair() -> (Sender, Channel) {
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
                label,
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
        connector.install_quic_handoff(vec![plan], peers, Arc::new(LocalPeers));
        connector
    }

    #[test]
    fn closed_local_inbox_releases_its_sender_without_masking_a_replacement() {
        struct Directory(Mutex<PeerInfo>);
        impl PeerDirectory for Directory {
            fn peers(&self) -> Vec<PeerInfo> {
                vec![self.0.lock().unwrap().clone()]
            }
        }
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
                label: 8,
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
        assert!(relay.serves_previous() && worker.prune_upgrade_routes());
        drop(rx);
        assert!(!worker.prune_upgrade_routes());
        assert!(observer.upgrade().is_none());
        assert!(!relay.serves_previous());
        peers.0.lock().unwrap().incarnation = 10;
        assert!(relay.serves_previous());
        peers.0.lock().unwrap().generation = 2;
        assert!(!relay.serves_previous());
    }

    #[test]
    fn upgrade_routes_only_short_packets_to_the_matching_live_inbox() {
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
        assert!(finish(&mut inbox));
        assert!(!socket.is_receiving());
        assert_eq!(
            socket.local_addr().unwrap_err().kind(),
            io::ErrorKind::NotConnected
        );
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
        let (tx, rx) = pair();
        for _ in 0..17 {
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
