//! Each UDP queue has a single receiving generation even across masters. A Route carries only the
//! right to deliver QUIC datagrams to an older worker, never its control pipe.
use super::{Frame, Master, Resource, Result, UdpAssignment};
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
use std::{collections::BTreeMap, net::SocketAddr, sync::Arc};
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

enum Descriptor {
    Listener(SocketAddr, usize, String),
    Relay(UpgradeTarget),
}

pub(super) struct Snapshot {
    descriptors: Vec<Descriptor>,
    // Pin identity, not just the slot. An active worker could die during
    // startup and its replacement would have a different relay endpoint.
    owners: Vec<(usize, u64)>,
}

impl Snapshot {
    pub(super) fn capture(master: &Master) -> Result<Self> {
        let mut owners = Vec::new();
        let mut routes = BTreeMap::new();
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
        let mut descriptors = vec![];
        for ((addr, queue), (module, targets)) in routes {
            if targets.len() > MAX_ROUTES {
                return Err("too many draining QUIC routes for binary upgrade".into());
            }
            descriptors.push(Descriptor::Listener(addr, queue, module.clone()));
            descriptors.extend(targets.into_iter().map(Descriptor::Relay));
        }
        Ok(Self {
            descriptors,
            owners,
        })
    }

    pub(super) fn descriptor<'a>(
        &'a self,
        master: &'a Master,
        index: usize,
    ) -> Option<(Frame, Resource<'a>)> {
        Some(match self.descriptors.get(index)? {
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
        for &(slot, incarnation) in &self.owners {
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
