//! One bounded message pipe per UDP worker. The worker owns the only client
//! handle. New masters and workers duplicate the server end, never a control
//! channel or the receiver's peer directory.
use super::{Channel, Namespace, duplicate_handle, owned};
#[cfg(test)]
use crate::ipc::Packet;
use crate::{module::PeerInfo, net::quic::RELAY_MODULE, peer::PeerTransport};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque, btree_map::Entry},
    io,
    os::windows::io::AsRawHandle,
    ptr::null_mut,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use windows_sys::Win32::System::{
    Pipes::{
        GetNamedPipeHandleStateW, GetNamedPipeInfo, PIPE_NOWAIT, PIPE_SERVER_END, PIPE_TYPE_MESSAGE,
    },
    Threading::{OpenProcess, PROCESS_DUP_HANDLE},
};

struct Pipe {
    channel: Channel,
    // Prevent a source handle from being recycled between snapshot encoding
    // and the child's DuplicateHandle, even if its original reader exits.
    startup: Option<(u32, Vec<Arc<Sender>>)>,
}

pub(crate) struct Sender(Mutex<Pipe>);

impl std::fmt::Debug for Sender {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Sender").finish_non_exhaustive()
    }
}

impl Sender {
    pub fn listen() -> io::Result<(String, Channel)> {
        let token = format!("quic-v1-{}", Namespace::new()?.0);
        let channel = Channel::listen_sized(&token, 64 * 1024, 0)?;
        Ok((token, channel))
    }

    pub fn new(channel: Channel, pid: u32, pinned: Vec<Arc<Self>>) -> Self {
        Self(Mutex::new(Pipe {
            channel,
            startup: Some((pid, pinned)),
        }))
    }

    /// The child connects and imports every external sender before Ready.
    pub fn verify(&self) -> io::Result<()> {
        let mut pipe = self.0.lock().unwrap();
        if let Some((pid, _)) = &pipe.startup {
            if !pipe.channel.verify_client(*pid)? {
                return Err(io::ErrorKind::NotConnected.into());
            }
            pipe.startup = None;
        }
        Ok(())
    }

    pub fn handle(&self) -> usize {
        let pipe = self.0.lock().unwrap();
        assert!(pipe.channel.verified.get());
        pipe.channel.pipe.as_raw_handle() as usize
    }

    // A worker can serve multiple listener indices through the same pipe.
    // The cache only spans one transfer from a single authenticated master.
    pub fn import(
        senders: &mut BTreeMap<usize, Arc<Self>>,
        pid: u32,
        handle: usize,
    ) -> io::Result<&mut Arc<Self>> {
        Ok(match senders.entry(handle) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => entry.insert(Arc::new(Self::duplicate_from(pid, handle)?)),
        })
    }

    pub fn duplicate_from(master_pid: u32, handle: usize) -> io::Result<Self> {
        // SAFETY: only import from the authenticated pipe server. The source
        // stays pinned through bootstrap. The new handle is non-inheritable.
        let master = unsafe { owned(OpenProcess(PROCESS_DUP_HANDLE, 0, master_pid)) }?;
        let pipe = duplicate_handle(&master, handle)?;
        let raw = pipe.as_raw_handle();
        let mut flags = 0;
        let mut mode = 0;
        // SAFETY: owned handle and initialized output words for both queries.
        unsafe {
            if GetNamedPipeInfo(raw, &mut flags, null_mut(), null_mut(), null_mut()) == 0
                || GetNamedPipeHandleStateW(
                    raw,
                    &mut mode,
                    null_mut(),
                    null_mut(),
                    null_mut(),
                    null_mut(),
                    0,
                ) == 0
            {
                return Err(io::Error::last_os_error());
            }
        }
        if flags & (PIPE_SERVER_END | PIPE_TYPE_MESSAGE) != PIPE_SERVER_END | PIPE_TYPE_MESSAGE
            || mode & PIPE_NOWAIT == 0
        {
            return Err(io::ErrorKind::InvalidData.into());
        }
        Ok(Self(Mutex::new(Pipe {
            channel: Channel {
                pipe,
                child: None,
                verified: true.into(),
                bootstrap: Default::default(),
            },
            startup: None,
        })))
    }

    pub fn is_alive(&self) -> bool {
        // The client never writes. Closing it breaks every sender.
        self.0.lock().unwrap().channel.is_idle()
    }

    #[cfg(test)]
    pub fn send<T: Packet>(&self, message: &T, descriptor: Option<()>) -> io::Result<()> {
        self.0.lock().unwrap().channel.send(message, descriptor)
    }

    // The caller owns the encoded datagram. Retain it only on backpressure.
    fn blocked(&self, bytes: &[u8]) -> bool {
        self.0
            .lock()
            .unwrap()
            .channel
            .write(bytes)
            .is_err_and(|e| e.kind() == io::ErrorKind::WouldBlock)
    }
}

// Same-generation batches and individual upgrade datagrams share at most
// 25.5 MiB of payload per worker. Round each entry up to a full datagram.
// A single reader now forwards the burst previously split between readers.
const MAX_PENDING: usize = 16384;
const PACKET_BYTES: usize = 160 + 1472;
const STALL: Duration = Duration::from_millis(100);
// Older binaries can read only 16 messages per coarse Winsock timeout.
// Budget one 16 ms turn per batch for a full queue, but only while the
// reader continues making progress. A stalled reader still gets 100 ms.
const MAX_AGE: Duration = Duration::from_millis(MAX_PENDING.div_ceil(16) as u64 * 16);

enum Route {
    Upgrade(Arc<Sender>),
    Shared(Arc<dyn PeerTransport>, PeerInfo),
}

impl Route {
    fn matches(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Upgrade(a), Self::Upgrade(b)) => Arc::ptr_eq(a, b),
            (Self::Shared(_, a), Self::Shared(_, b)) => a == b,
            _ => false,
        }
    }

    fn blocked(&self, bytes: &[u8]) -> bool {
        match self {
            Self::Upgrade(tx) => tx.blocked(bytes),
            Self::Shared(tx, peer) => tx
                .try_send(peer, RELAY_MODULE, bytes)
                .is_err_and(|e| e.kind() == io::ErrorKind::WouldBlock),
        }
    }
}

type Queued = (Instant, Box<[u8]>);

// One slow reader may be forwarding the uploads of hundreds of clients.
// Keep the original FIFO for same-generation peer messages. For a blocked
// upgrade pipe, rotate through the CIDs already validated by the relay.
enum Packets {
    Shared(VecDeque<Queued>),
    Upgrade {
        flows: BTreeMap<u128, VecDeque<Queued>>,
        // One entry per live CID. Advancing the round-robin cursor must
        // never hide stale work behind a fresh packet on a blocked pipe.
        oldest: BTreeSet<(Instant, u128)>,
        next: u128,
    },
}

impl Packets {
    fn new(tx: &Route) -> Self {
        match tx {
            Route::Shared(..) => Self::Shared(VecDeque::new()),
            Route::Upgrade(..) => Self::Upgrade {
                flows: BTreeMap::new(),
                oldest: BTreeSet::new(),
                next: 0,
            },
        }
    }

    fn push(&mut self, id: u128, packet: Queued) {
        match self {
            Self::Shared(queue) => queue.push_back(packet),
            Self::Upgrade { flows, oldest, .. } => {
                let queue = flows.entry(id).or_default();
                if queue.is_empty() {
                    oldest.insert((packet.0, id));
                }
                queue.push_back(packet);
            }
        }
    }

    fn front(&self, now: Instant, ttl: Duration) -> Option<(u128, &Queued)> {
        match self {
            Self::Shared(queue) => Some((0, queue.front()?)),
            Self::Upgrade {
                flows,
                oldest,
                next,
            } => {
                let &(at, id) = oldest.first()?;
                if now.duration_since(at) >= ttl {
                    return Some((id, &flows[&id][0]));
                }
                let (&id, queue) = flows
                    .range(*next..)
                    .next()
                    .or_else(|| flows.first_key_value())?;
                Some((id, &queue[0]))
            }
        }
    }

    fn pop(&mut self, id: u128, expired: bool) {
        match self {
            Self::Shared(queue) => {
                queue.pop_front();
            }
            Self::Upgrade {
                flows,
                oldest,
                next,
            } => {
                let queue = flows.get_mut(&id).unwrap();
                oldest.remove(&(queue.pop_front().unwrap().0, id));
                if let Some((at, _)) = queue.front() {
                    oldest.insert((*at, id));
                    // A sequence of bursts on different live connections
                    // must not retain each connection's peak capacity.
                    if queue.capacity() > 32 && queue.len() <= queue.capacity() / 4 {
                        queue.shrink_to(2 * queue.len());
                    }
                } else {
                    flows.remove(&id);
                }
                if !expired {
                    *next = id.wrapping_add(1);
                }
            }
        }
    }

    fn is_empty(&self) -> bool {
        match self {
            Self::Shared(queue) => queue.is_empty(),
            Self::Upgrade { flows, .. } => flows.is_empty(),
        }
    }
}

struct Destination {
    tx: Route,
    progress: Instant,
    packets: Packets,
}

#[derive(Default)]
struct Backlog {
    blocked: VecDeque<Destination>,
    count: usize,
}

#[derive(Default)]
pub(crate) struct Outbox {
    pending: AtomicBool,
    queues: Mutex<Backlog>,
}

impl Outbox {
    pub fn forward(&self, tx: &Arc<Sender>, id: u128, bytes: Vec<u8>) {
        self.enqueue(Route::Upgrade(tx.clone()), id, bytes);
    }

    pub fn shared(&self, tx: &Arc<dyn PeerTransport>, peer: &PeerInfo, bytes: Vec<u8>) {
        self.enqueue(Route::Shared(tx.clone(), peer.clone()), 0, bytes);
    }

    fn enqueue(&self, tx: Route, id: u128, bytes: Vec<u8>) {
        let cost = bytes.len().div_ceil(PACKET_BYTES).max(1);
        let mut queues = self.queues.lock().unwrap();
        let Backlog { blocked, count } = &mut *queues;
        let dest = if let Some(dest) = blocked.iter_mut().find(|d| d.tx.matches(&tx)) {
            dest
        } else {
            if !tx.blocked(&bytes) || *count + cost > MAX_PENDING {
                return;
            }
            blocked.push_back(Destination {
                packets: Packets::new(&tx),
                tx,
                progress: Instant::now(),
            });
            blocked.back_mut().unwrap()
        };
        if *count + cost <= MAX_PENDING {
            dest.packets
                .push(id, (Instant::now(), bytes.into_boxed_slice()));
            *count += cost;
            self.pending.store(true, Ordering::Release);
        }
    }

    // Return whether a short follow-up turn is needed, even if there are
    // no further UDP reads. Always leave time for timers and control work.
    pub fn flush(&self) -> bool {
        if !self.pending.load(Ordering::Acquire) {
            return false;
        }
        let mut queues = self.queues.lock().unwrap();
        let Backlog { blocked, count } = &mut *queues;
        let mut budget = 128;
        let now = Instant::now();
        for _ in 0..blocked.len() {
            let mut dest = blocked.pop_front().unwrap();
            let ttl = if matches!(dest.tx, Route::Upgrade(_))
                && now.duration_since(dest.progress) < STALL
            {
                MAX_AGE
            } else {
                STALL
            };
            while let Some((id, (at, bytes))) = dest.packets.front(now, ttl) {
                budget -= 1;
                let expired = now.duration_since(*at) >= ttl;
                if !expired {
                    if dest.tx.blocked(bytes) {
                        break;
                    }
                    dest.progress = now;
                }
                *count -= bytes.len().div_ceil(PACKET_BYTES).max(1);
                dest.packets.pop(id, expired);
                if budget == 0 {
                    break;
                }
            }
            if !dest.packets.is_empty() {
                blocked.push_back(dest);
            }
            if budget == 0 {
                break;
            }
        }
        let pending = *count != 0;
        self.pending.store(pending, Ordering::Release);
        pending
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn full_pipe() -> (Arc<Sender>, Channel) {
        let (name, channel) = Sender::listen().unwrap();
        let rx = Channel::connect(&name, std::process::id()).unwrap();
        let tx = Arc::new(Sender::new(channel, std::process::id(), vec![]));
        tx.verify().unwrap();
        loop {
            match tx.0.lock().unwrap().channel.write(&[0; 1472]) {
                Ok(()) => (),
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(e) => panic!("fill relay: {e}"),
            }
        }
        (tx, rx)
    }

    fn age_only_packet(dest: &mut Destination, by: Duration) {
        let Packets::Upgrade { flows, oldest, .. } = &mut dest.packets else {
            panic!("expected an upgrade queue")
        };
        assert_eq!(flows.len(), 1);
        let (&id, queue) = flows.iter_mut().next().unwrap();
        assert_eq!(queue.len(), 1);
        oldest.clear();
        queue[0].0 -= by;
        oldest.insert((queue[0].0, id));
    }

    #[test]
    fn upgrade_expires_stale_cids_before_retrying_a_fresh_blocked_head() {
        let pending = Outbox::default();
        let (tx, rx) = full_pipe();
        pending.forward(&tx, 9, vec![1; 1472]);
        {
            let mut queues = pending.queues.lock().unwrap();
            age_only_packet(&mut queues.blocked[0], MAX_AGE);
        }
        pending.forward(&tx, 9, vec![3; 1472]);
        pending.forward(&tx, 2, vec![2; 1472]);
        assert!(pending.flush());
        assert_eq!(pending.queues.lock().unwrap().count, 2);
        while rx.read(|_| Ok(())).unwrap().is_some() {}
        assert!(!pending.flush());
        for sequence in [2, 3] {
            assert_eq!(rx.read(|b| Ok(b[1471])).unwrap(), Some(sequence));
        }
        assert!(rx.read(|_| Ok(())).unwrap().is_none());
    }

    #[test]
    fn handoff_backpressure_preserves_order_and_independent_readers() {
        let pending = Outbox::default();
        let (slow, _blocked) = full_pipe();
        let (ready, rx) = full_pipe();
        pending.forward(&slow, 0, vec![3; 1472]);
        pending.forward(&ready, 0, vec![1; 1472]);
        pending.forward(&ready, 0, vec![2; 1472]);
        assert_eq!(pending.queues.lock().unwrap().count, 3);
        while rx
            .read(|bytes| {
                assert_eq!(bytes, &[0; 1472]);
                Ok(())
            })
            .unwrap()
            .is_some()
        {}
        assert!(pending.flush());
        for sequence in [1, 2] {
            assert_eq!(
                rx.read(|bytes| Ok(bytes.to_vec())).unwrap().unwrap(),
                vec![sequence; 1472]
            );
        }
        assert_eq!(pending.queues.lock().unwrap().count, 1);
        age_only_packet(&mut pending.queues.lock().unwrap().blocked[0], MAX_AGE);
        assert!(!pending.flush());
        assert!(pending.queues.lock().unwrap().blocked.is_empty());
        assert_eq!(Arc::strong_count(&slow), 1);
    }

    #[test]
    fn handoff_backlog_is_bounded_and_releases_dead_senders() {
        let pending = Outbox::default();
        let (tx, rx) = full_pipe();
        pending.forward(&tx, 0, vec![1; 1472]);
        for _ in 0..MAX_PENDING {
            pending.forward(&tx, 0, vec![1]);
        }
        assert_eq!(pending.queues.lock().unwrap().count, MAX_PENDING);
        drop(rx);
        drop(tx);
        assert!(pending.flush());
        // A bounded turn must also service the supervisor during cleanup.
        assert_eq!(pending.queues.lock().unwrap().count, MAX_PENDING - 128);
        for _ in 0..MAX_PENDING / 128 {
            pending.flush();
        }
        assert!(!pending.flush());
        assert!(pending.queues.lock().unwrap().blocked.is_empty());
    }

    #[test]
    fn slow_upgrade_reader_keeps_its_backlog_only_while_making_progress() {
        let pending = Outbox::default();
        let (tx, rx) = full_pipe();
        pending.forward(&tx, 0, vec![1; 1472]);
        {
            let mut queues = pending.queues.lock().unwrap();
            let dest = &mut queues.blocked[0];
            // A full backlog can take longer than ten seconds to drain.
            age_only_packet(dest, Duration::from_secs(12));
        }
        while rx.read(|_| Ok(())).unwrap().is_some() {}
        assert!(!pending.flush());
        assert_eq!(
            rx.read(|bytes| Ok(bytes.to_vec())).unwrap().unwrap(),
            vec![1; 1472]
        );

        let (blocked, _reader) = full_pipe();
        pending.forward(&blocked, 0, vec![2; 1472]);
        {
            let mut queues = pending.queues.lock().unwrap();
            let dest = &mut queues.blocked[0];
            age_only_packet(dest, STALL);
            dest.progress -= STALL;
        }
        assert!(!pending.flush());
    }

    #[test]
    fn shared_batches_charge_for_size_and_retry_in_order_per_incarnation() {
        #[derive(Default)]
        struct Peer {
            blocked: AtomicBool,
            sent: Mutex<Vec<(u64, u8)>>,
        }
        impl PeerTransport for Peer {
            fn try_send(&self, peer: &PeerInfo, module: &str, bytes: &[u8]) -> io::Result<()> {
                assert_eq!(module, RELAY_MODULE);
                if peer.incarnation == 1 && self.blocked.load(Ordering::Relaxed) {
                    return Err(io::ErrorKind::WouldBlock.into());
                }
                self.sent.lock().unwrap().push((peer.incarnation, bytes[0]));
                Ok(())
            }
        }
        let pending = Outbox::default();
        let peer = Arc::new(Peer::default());
        let transport: Arc<dyn PeerTransport> = peer.clone();
        let mut to = PeerInfo {
            slot: 1,
            generation: 2,
            pid: 3,
            incarnation: 1,
        };
        peer.blocked.store(true, Ordering::Relaxed);
        pending.shared(&transport, &to, vec![1; PACKET_BYTES + 1]);
        assert!(pending.flush());
        peer.blocked.store(false, Ordering::Relaxed);
        pending.shared(&transport, &to, vec![2]);
        assert_eq!(pending.queues.lock().unwrap().count, 3);
        to.incarnation += 1;
        pending.shared(&transport, &to, vec![3]);
        assert!(!pending.flush());
        assert_eq!(pending.queues.lock().unwrap().count, 0);
        assert_eq!(*peer.sent.lock().unwrap(), [(2, 3), (1, 1), (1, 2)]);
    }

    #[test]
    fn relay_requires_the_expected_worker_and_pins_sources_through_ready() {
        let pid = std::process::id();
        let (token, pipe) = Sender::listen().unwrap();
        let _rx = Channel::connect(&token, pid).unwrap();
        let wrong = Sender::new(pipe, pid.wrapping_add(1), vec![]);
        assert_eq!(
            wrong.verify().unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
        assert!(!wrong.is_alive());

        let (token, pipe) = Sender::listen().unwrap();
        let old_rx = Channel::connect(&token, pid).unwrap();
        let old = Arc::new(Sender::new(pipe, pid, vec![]));
        old.verify().unwrap();
        let pinned = Arc::downgrade(&old);
        let handle = old.handle();
        let (token, pipe) = Sender::listen().unwrap();
        let current = Sender::new(pipe, pid, vec![old]);
        let current_rx = Channel::connect(&token, pid).unwrap();
        // The old worker can finish while another worker starts. Its endpoint
        // must still be safe to import, and prunable immediately afterwards.
        drop(old_rx);
        assert!(pinned.upgrade().is_some());
        let mut senders = BTreeMap::new();
        let copy = Sender::import(&mut senders, pid, handle).unwrap().clone();
        assert!(Arc::ptr_eq(
            &copy,
            Sender::import(&mut senders, pid, handle).unwrap()
        ));
        current.verify().unwrap();
        assert!(pinned.upgrade().is_none());
        assert!(!copy.is_alive());
        assert!(current.is_alive());
        drop(current_rx);
        assert!(!current.is_alive());
    }
}
