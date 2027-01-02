//! Dedicated, ordered socket custody channel. Neither business packets nor
//! application state travel through the supervisor.
use super::udp_channel::UdpChannel;
use crate::memory::{Region, SharedMemory};
use crate::net::{
    ListenerBinding,
    udp::{ManagedUdp, name},
};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, VecDeque},
    io,
    net::{SocketAddr, UdpSocket},
    sync::{
        Arc,
        atomic::Ordering::{AcqRel, Acquire, Relaxed, Release},
    },
    time::{Duration, Instant},
};

mod broker;
#[cfg(target_os = "linux")]
mod close;
mod codec;
mod endpoints;
mod journal;
mod ready;
mod runtime;
mod store;
pub(super) use broker::{Broker, Change};
pub(super) use runtime::Runtime;
use store::{Store, now_ms};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct Layout {
    pub reader: usize,
    pub workers: usize,
    pub bank: usize,
    pub sockets: Vec<(ListenerBinding, usize)>,
}

pub(super) struct Start {
    pub layout: Layout,
    pub sockets: Vec<UdpSocket>,
    pub channel: UdpChannel,
    #[cfg(target_os = "linux")]
    pub inherited: Vec<Record>,
}

type Key = (SocketAddr, u64);

#[derive(Clone, Copy, Debug, Serialize, Deserialize, Eq, PartialEq)]
pub(super) struct Meta {
    pub key: Key,
    slot: usize,
    partition: usize,
    client: SocketAddr,
    local: SocketAddr,
    source: SocketAddr,
    backend: SocketAddr,
}
pub(super) struct Record {
    meta: Meta,
    socket: Arc<UdpSocket>,
}
impl Record {
    fn checked(meta: Meta, socket: Option<UdpSocket>) -> io::Result<Self> {
        let socket = socket.ok_or_else(|| invalid("missing UDP socket"))?;
        if socket.peer_addr()? != meta.backend || socket.local_addr()? != meta.source {
            return Err(invalid("mismatched UDP transport"));
        }
        Ok(Self {
            meta,
            socket: Arc::new(socket),
        })
    }
}

// Lossless compression of the per-listener assignment. An authority
// covers precisely first + i*stride, 0 <= i < count. On Windows a
// receiver may have a public socket but no owner partitions of its own.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct Partitions {
    addr: SocketAddr,
    first: usize,
    stride: usize,
    count: usize,
}
#[derive(Clone, Copy, Serialize, Deserialize, Debug, Eq, PartialEq)]
struct Partition {
    addr: SocketAddr,
    q: usize,
    access: u64,
    attempt: u64,
}
#[derive(Clone, Copy, Serialize, Deserialize, Debug, Eq, PartialEq)]
enum RepairStep {
    Request,
    Stop,
    Stopped(usize),
    Cancelled,
    Seal(usize),
    Prepared,
    Grant,
    Covered,
}
#[derive(Serialize, Deserialize, Debug, Eq, PartialEq)]
enum Msg {
    Partition(Partition, RepairStep),
    Lease(store::LeaseMsg),
    Progress {
        epoch: u64,
        through: u64,
    },
    Query(u64),
    Reconciled {
        epoch: u64,
        issued: u64,
    },
    Register(Meta),
    Accepted(Key),
    Resolve(Meta),
    Resolved(Key),
    Release(Key),
    Install(Meta),
    Remove(Key),
    // Ordered barriers. Transaction is the candidate generation number.
    Snapshot,
    Loaded,
    Pause(u64),
    Paused(u64),
    Freeze(u64),
    Frozen(u64),
    Seal,
    Prepared,
    Permit {
        access: u64,
        run: Partitions,
    },
    Grant,
    Reading {
        access: u64,
        attempt: u64,
    },
    Covered {
        access: u64,
        attempt: u64,
        run: Partitions,
    },
    Ready,
    Serve,
    Serving,
    Resume(u64),
    ConfirmLive(u64),
    Resumed(u64),
    Unsettled(u64),
    CheckRole(u64),
    Detached,
}
fn invalid(reason: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, reason)
}
const BATCH: usize = 128;
#[cfg(target_os = "linux")]
pub(super) const CUSTODY_TOKEN: u64 = u64::MAX - 2;
pub(super) type Outgoing = (Vec<u8>, Option<Arc<UdpSocket>>);
struct Link {
    channel: UdpChannel,
    out: VecDeque<Outgoing>,
    sent: u64,
    book: journal::Book,
    broken: bool,
}
impl Link {
    fn new(channel: UdpChannel) -> Self {
        Self {
            channel,
            out: VecDeque::new(),
            sent: 0,
            book: Default::default(),
            broken: false,
        }
    }
    fn queue(&mut self, msg: Msg, socket: Option<&Arc<UdpSocket>>) {
        self.out.push_back((codec::encode(&msg), socket.cloned()))
    }
    fn control(&mut self, msg: Msg) {
        self.queue(msg, None)
    }
    fn flush(&mut self) -> io::Result<()> {
        if let Some(msg) = self.book.receipt() {
            self.control(msg);
        }
        let mut left = BATCH;
        while left != 0 && !self.out.is_empty() {
            match self.channel.send_prefix(&self.out, left) {
                Ok(n) => {
                    self.out.drain(..n);
                    self.sent += n as u64;
                    left -= n;
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(e) => {
                    self.broken = journal::transport_error(&e);
                    return Err(e);
                }
            }
        }
        Ok(())
    }
    fn recv(&mut self) -> io::Result<Option<(Msg, Option<UdpSocket>)>> {
        let Some((data, socket)) = self
            .channel
            .recv()
            .inspect_err(|e| self.broken = journal::transport_error(e))?
        else {
            return Ok(None);
        };
        let msg = self.book.accept(&data)?;
        if socket.is_some() != matches!(msg, Msg::Register(_) | Msg::Install(_)) {
            return Err(invalid("unexpected UDP handle count"));
        }
        Ok(Some((msg, socket)))
    }
}
