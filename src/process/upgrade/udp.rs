//! Each UDP queue has a single receiving generation even across masters. A Route carries only the
//! right to deliver QUIC datagrams to an older worker, never its control pipe.
use super::{Broker, Frame, Master, Offer, Resource, Result, Source, Stage, UdpAssignment};
#[cfg(target_os = "linux")]
use crate::platform::Channel;
#[cfg(windows)]
use crate::platform::windows::relay::Sender;
use crate::{
    ipc::{ControlMessage as Wire, EncodedControl},
    net::quic::UpgradeTarget,
};
#[cfg(target_os = "linux")]
use socket2::{Domain, Socket, Type};
use std::{
    collections::BTreeMap,
    io,
    net::{SocketAddr, UdpSocket},
    sync::Arc,
    time::{Duration, Instant},
};
#[cfg(target_os = "linux")]
use std::{
    fs::File,
    os::{fd::OwnedFd, unix::fs::MetadataExt},
};

// Bound both per-packet lookup and the number of received rights. If many
// ancestors still drain, fail the upgrade instead of silently cutting one off.
const MAX_ROUTES: usize = 256;

#[derive(Default)]
pub struct Routes(BTreeMap<(SocketAddr, usize), (String, Vec<UpgradeTarget>)>);

impl Routes {
    pub(super) fn start(&mut self, socket: (SocketAddr, usize), module: String) {
        self.0.insert(socket, (module, vec![]));
    }

    pub(super) fn add(
        &mut self,
        socket: (SocketAddr, usize),
        label: u64,
        index: u32,
        #[cfg(target_os = "linux")] tx: Socket,
        #[cfg(target_os = "linux")] senders: &mut BTreeMap<(u64, u64), Arc<Channel>>,
        #[cfg(windows)] tx: (u32, Vec<u8>),
        #[cfg(windows)] senders: &mut BTreeMap<usize, Arc<Sender>>,
    ) -> Result<()> {
        let (_, targets) = self.0.get_mut(&socket).ok_or("missing UDP listener")?;
        if targets.len() >= MAX_ROUTES || targets.iter().any(|t| t.label == label) {
            return Err("invalid or duplicate QUIC upgrade route".into());
        }
        #[cfg(target_os = "linux")]
        let tx = {
            if tx.domain()? != Domain::UNIX
                || tx.r#type()? != Type::SEQPACKET
                || !tx.nonblocking()?
                || tx.peer_addr().is_err()
            {
                return Err("invalid or duplicate QUIC upgrade route".into());
            }
            // SCM_RIGHTS duplicates the same sender for every listener served
            // by this old worker. Keep just one fd per live kernel socket.
            let file = File::from(OwnedFd::from(tx));
            let meta = file.metadata()?;
            senders
                .entry((meta.dev(), meta.ino()))
                .or_insert_with(|| Arc::new(Channel::from_owned(file.into())))
        };
        #[cfg(windows)]
        let tx = {
            let (pid, bytes) = tx;
            let handle =
                usize::from_le_bytes(bytes.try_into().map_err(|_| "invalid QUIC relay handle")?);
            Sender::import(senders, pid, handle)?
        };
        targets.push(UpgradeTarget {
            label,
            index: index as usize,
            tx: tx.clone(),
        });
        Ok(())
    }

    pub(super) fn complete(&self) -> bool {
        self.0.values().all(|(_, targets)| !targets.is_empty())
    }

    pub fn prune(&mut self) {
        self.0.retain(|_, (_, targets)| {
            targets.retain(UpgradeTarget::is_alive);
            !targets.is_empty()
        });
    }

    pub fn for_binding(&self, binding: &UdpAssignment) -> Vec<UpgradeTarget> {
        self.0
            .get(&binding.socket())
            .filter(|(module, _)| module == &binding.binding.module)
            .map(|(_, targets)| targets.iter().filter(|t| t.is_alive()).cloned().collect())
            .unwrap_or_default()
    }

    // Upgrade snapshots stay per queue. The live CID lookup spans all
    // queues of the same listener so a second upgrade preserves ownership
    // without multiplying the number of exported descriptors.
    #[cfg(target_os = "linux")]
    pub fn for_listener(&self, binding: &UdpAssignment) -> Vec<UpgradeTarget> {
        let address = binding.binding.address;
        self.0
            .range((address, 0)..=(address, usize::MAX))
            .filter(|(_, (module, _))| module == &binding.binding.module)
            .flat_map(|(_, (_, targets))| targets)
            .filter(|t| t.is_alive())
            .cloned()
            .collect()
    }
}

// The first queue carries the complete immutable plan. Even a single
// physical queue must distinguish concurrent readers from a legacy listener.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Plain {
    pub binding: crate::net::ListenerBinding,
    pub queue: usize,
    pub queues: usize,
    pub bank: Option<usize>,
    pub plan: Option<crate::net::udp::ManagedUdp>,
}

enum Descriptor {
    Plain(SocketAddr, usize, crate::net::ListenerBinding),
    Listener(SocketAddr, usize, String),
    Relay(UpgradeTarget),
}

#[derive(Default)]
pub(super) struct Snapshot {
    descriptors: Vec<Descriptor>,
    // Pin identity, not just the slot. An active worker could die during
    // startup and its replacement would have a different relay endpoint.
    owners: Vec<(usize, u64)>,
    // Includes workers without any non-managed queues. They participate in
    // the custody barrier, but never receive UdpRelease on the main pipe.
    managed: Vec<(usize, u64)>,
}

impl Snapshot {
    pub(super) fn capture(master: &Master) -> Result<Self> {
        let mut owners = Vec::new();
        let mut managed = Vec::new();
        if master.broker.enabled() {
            for &slot in &master.bindings.slots {
                let child = master
                    .children
                    .get(&slot)
                    .ok_or("missing managed UDP owner")?;
                if Some(child.info.generation) != master.active
                    || !child.activated
                    || !child.accepts_control()
                    || child.retiring.is_some()
                {
                    return Err("managed UDP ownership change in progress".into());
                }
                managed.push((slot, child.info.incarnation));
            }
        }
        let mut routes = BTreeMap::new();
        let mut plain = BTreeMap::new();
        for (&slot, sockets) in &master.bindings.udp {
            let child = master.children.get(&slot).ok_or("missing UDP owner")?;
            if Some(child.info.generation) != master.active
                || !child.activated
                || child.udp_granted.len() != sockets.len()
                || child.udp_release.is_some()
                || child.retiring.is_some()
                || !child.accepts_control()
            {
                return Err("UDP ownership change in progress".into());
            }
            // Reject an unencodable release before touching a live worker.
            EncodedControl::message(&Wire::UdpRelease((0..sockets.len()).collect()))?;
            owners.push((slot, child.info.incarnation));
            for b in sockets {
                if master.bindings.plain_groups.contains(&b.binding.address) {
                    plain.insert(b.socket(), b.binding.clone());
                    continue;
                }
                // Multiple readers of one socket inherit a single descriptor
                // and the complete set of routes for that queue.
                routes
                    .entry(b.socket())
                    .or_insert_with(|| (&b.binding.module, master.upgrade.routes.for_binding(b)));
            }
        }

        // Include same-master reloads still draining, as well as the current
        // receivers. The next master can send directly to every ancestor.
        for c in master
            .children
            .values()
            .filter(|c| !c.udp_granted.is_empty() && c.accepts_control() && !c.relay_finished())
        {
            let tx = c.upgrade_tx.as_ref().ok_or("missing UDP relay")?;
            for &index in &c.udp_granted {
                let b = &c.bindings.udp[&c.info.slot][index];
                let Some((module, targets)) = routes.get_mut(&b.socket()) else {
                    continue;
                };
                if *module != &b.binding.module {
                    continue;
                }
                let target = UpgradeTarget {
                    label: c.bindings.label(c.info.slot, b),
                    index,
                    tx: tx.clone(),
                };
                if c.retiring.is_none() || target.is_alive() {
                    targets.push(target);
                }
            }
        }
        for b in master.bindings.managed_udp.values().flatten() {
            plain.insert(b.socket(), b.binding.clone());
        }
        let mut descriptors = vec![];
        for ((addr, queue), (module, targets)) in routes {
            if targets.len() > MAX_ROUTES {
                return Err("too many draining QUIC routes for binary upgrade".into());
            }
            descriptors.push(Descriptor::Listener(addr, queue, module.clone()));
            descriptors.extend(targets.into_iter().map(Descriptor::Relay));
        }
        for ((addr, queue), binding) in plain {
            descriptors.push(Descriptor::Plain(addr, queue, binding));
        }
        Ok(Self {
            descriptors,
            owners,
            managed,
        })
    }

    pub(super) fn descriptor<'a>(
        &'a self,
        master: &'a Master,
        index: usize,
    ) -> Option<(Frame, Resource<'a>)> {
        Some(match self.descriptors.get(index)? {
            Descriptor::Plain(addr, queue, binding) => {
                let group = &master.udp_listeners[addr];
                let managed = master.bindings.managed.get(addr);
                let header = Plain {
                    binding: binding.clone(),
                    queue: *queue,
                    queues: group.len(),
                    bank: managed.map(|_| master.broker.bank(master.active.unwrap())),
                    plan: managed.filter(|_| *queue == 0).cloned(),
                };
                (
                    Frame::Plain(Box::new(header)),
                    Resource::Udp(&group[*queue]),
                )
            }
            Descriptor::Listener(addr, queue, module) => {
                let group = &master.udp_listeners[addr];
                (
                    Frame::Datagram {
                        module: module.clone(),
                        queue: *queue,
                        queues: group.len(),
                    },
                    Resource::Udp(&group[*queue]),
                )
            }
            Descriptor::Relay(t) => (
                Frame::Route {
                    label: t.label,
                    index: t.index as u32,
                },
                Resource::Relay(t),
            ),
        })
    }

    pub(super) fn check(&self, master: &Master) -> Result<bool> {
        let mut released = true;
        for &(slot, incarnation) in self.owners.iter().chain(&self.managed) {
            let c = master.children.get(&slot).ok_or("UDP owner exited")?;
            if c.info.incarnation != incarnation || !c.accepts_control() || c.retiring.is_some() {
                return Err("UDP owner changed during binary upgrade".into());
            }
            released &= c.udp_release.is_none();
        }
        Ok(released)
    }

    pub(super) fn release(&self, master: &mut Master) {
        for &(slot, _) in &self.owners {
            let indices: Vec<_> = (0..master.bindings.udp[&slot].len()).collect();
            // Keep udp_granted set: the supervisor must not grant again on
            // another event or on final Quit after the successor commits.
            master.children.get_mut(&slot).unwrap().udp_release = Some(indices.clone());
            master.queue(slot, Wire::UdpRelease(indices));
        }
    }

    pub(super) fn restore(&self, master: &mut Master) {
        for &(slot, incarnation) in &self.owners {
            if master
                .children
                .get(&slot)
                .is_some_and(|c| c.info.incarnation == incarnation)
            {
                // FIFO also restores a release still in flight. Keep its ACK
                // pending so it can't satisfy a subsequent upgrade's barrier.
                master.queue(slot, Wire::UdpOwnership(true));
            }
        }
    }
}

pub(super) fn import_session(
    #[cfg(target_os = "linux")] fd: Option<OwnedFd>,
    #[cfg(windows)] fd: Option<Vec<u8>>,
) -> Result<UdpSocket> {
    #[cfg(target_os = "linux")]
    let socket = Socket::from(fd.ok_or("missing UDP upgrade socket")?);
    #[cfg(windows)]
    let socket = super::windows::import_listener(fd, false)?;
    #[cfg(target_os = "linux")]
    if !socket.nonblocking()? {
        return Err("blocking UDP upgrade socket".into());
    }
    if socket.r#type()? != socket2::Type::DGRAM
        || socket.protocol()? != Some(socket2::Protocol::UDP)
    {
        return Err("invalid UDP upgrade socket".into());
    }
    Ok(socket.into())
}

impl Offer {
    pub(super) fn release_udp(&mut self, master: &mut Master) -> Result<bool> {
        // The managed barrier separately enforces handoff_timeout_ms.
        if !master.bindings.udp.is_empty() {
            self.deadline = self.deadline.min(Instant::now() + Duration::from_secs(1));
        }
        self.stage = Stage::Releasing;
        self.udp.release(master);
        self.progress(master)
    }

    pub(super) fn send_sessions(&mut self, master: &mut Master) -> Result<bool> {
        for _ in 0..128 {
            let Some((change, socket)) = master.broker.export_next()? else {
                if matches!(self.stage, Stage::Snapshot) {
                    match self.channel.send(&Frame::End, None) {
                        Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(false),
                        result => result?,
                    }
                    self.stage = Stage::Activated;
                    return Ok(false);
                }
                return self.release_udp(master);
            };
            let frame = Frame::Managed(Box::new(change));
            #[cfg(target_os = "linux")]
            let sent = self.channel.send(
                &frame,
                socket.as_deref().map(std::os::fd::AsRawFd::as_raw_fd),
            );
            #[cfg(windows)]
            let sent = self.channel.send_resource(
                frame,
                socket.as_deref().map(Resource::Udp).as_ref(),
                self.pid as u32,
            );
            match sent {
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(false),
                Err(e) => return Err(e.into()),
                Ok(()) => master.broker.export_sent(),
            }
        }
        Ok(false)
    }
}

impl Source {
    pub(in crate::process::master) fn receive_changes(
        &mut self,
        broker: &mut Broker,
        workers: usize,
    ) -> Result<bool> {
        if !broker.enabled() || broker.changes_applied() {
            return Ok(true);
        }
        if !self.requested_lock {
            // Every reader has installed its initial snapshot, including
            // descriptors passed over the Windows custody channels.
            if !broker.loaded() {
                return Ok(false);
            }
            self.channel.send(&Frame::ManagedActivated(workers), None)?;
            self.requested_lock = true;
        }
        for _ in 0..128 {
            #[cfg(target_os = "linux")]
            let Some(packet) = self.channel.recv::<Frame>()? else {
                return Ok(false);
            };
            #[cfg(windows)]
            let Some(packet) = self.channel.recv::<super::windows::Transfer>()? else {
                return Ok(false);
            };
            #[cfg(windows)]
            let packet = packet.message;
            let Frame::Managed(change) = packet.message else {
                return Err("missing managed UDP upgrade seal".into());
            };
            let socket = if packet.fd.is_some() {
                Some(import_session(packet.fd)?)
            } else {
                None
            };
            broker.apply_change(*change, socket)?;
            if broker.changes_applied() {
                return Ok(true);
            }
        }
        Ok(false)
    }
}
