//! Worker-private mailbox. One ordinary message pipe instance accepts one frame
//! at a time. A writer never waits for an instance or for a reader. Its handle
//! closes immediately after the one atomic write. Buffered data and the kernel
//! client PID remain available until the reader disconnects that instance.

use super::*;
use crate::module::PeerDirectory;
use crate::platform::windows::{owned, wide};
use std::collections::{BTreeMap, BTreeSet};
use std::os::windows::io::{AsRawHandle, OwnedHandle};
use std::ptr::{null, null_mut};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use windows_sys::Win32::{
    Foundation::{
        ERROR_BROKEN_PIPE, ERROR_MORE_DATA, ERROR_NO_DATA, ERROR_PIPE_BUSY, ERROR_PIPE_CONNECTED,
        ERROR_PIPE_LISTENING, ERROR_PIPE_NOT_CONNECTED,
    },
    Storage::FileSystem::{
        CreateFileW, FILE_FLAG_FIRST_PIPE_INSTANCE, FILE_READ_ATTRIBUTES, FILE_WRITE_ATTRIBUTES,
        FILE_WRITE_DATA, OPEN_EXISTING, PIPE_ACCESS_INBOUND, ReadFile, SECURITY_SQOS_PRESENT,
        WriteFile,
    },
    System::Pipes::{
        ConnectNamedPipe, CreateNamedPipeW, DisconnectNamedPipe, GetNamedPipeClientProcessId,
        GetNamedPipeServerProcessId, PIPE_NOWAIT, PIPE_READMODE_MESSAGE,
        PIPE_REJECT_REMOTE_CLIENTS, PIPE_TYPE_MESSAGE, SetNamedPipeHandleState,
    },
};

const CAPACITY: usize = 8;
const CLIENT_TIMEOUT: Duration = Duration::from_secs(1);
const QUIC_PIPE_BYTES: u32 = 512 * 1024;

fn quic_address(namespace: &str, peer: &PeerInfo) -> Vec<u16> {
    wide(&format!(
        r"\\.\pipe\aeg-maia-quic-v1-{namespace}-{}-{}",
        peer.slot, peer.incarnation
    ))
}

fn address(namespace: &str, peer: &PeerInfo) -> Vec<u16> {
    wide(&format!(
        r"\\.\pipe\aeg-maia-peer-v1-{namespace}-{}-{}",
        peer.slot, peer.incarnation
    ))
}

struct Slot {
    pipe: OwnedHandle,
    persistent: bool,
    established: bool,
    // A client pausing between open and write must not occupy a slot forever.
    waiting_since: Option<Instant>,
}

impl Slot {
    fn new(name: &[u16], first: bool, persistent: bool) -> io::Result<Self> {
        let flags = PIPE_ACCESS_INBOUND
            | if first {
                FILE_FLAG_FIRST_PIPE_INSTANCE
            } else {
                0
            };
        // SAFETY: name is NUL terminated. Default security attributes make the
        // server handle noninheritable. A new instance starts out listening.
        let pipe = unsafe {
            owned(CreateNamedPipeW(
                name.as_ptr(),
                flags,
                PIPE_TYPE_MESSAGE
                    | PIPE_READMODE_MESSAGE
                    | PIPE_NOWAIT
                    | PIPE_REJECT_REMOTE_CLIENTS,
                if persistent { 1 } else { CAPACITY as u32 },
                0,
                if persistent {
                    QUIC_PIPE_BYTES
                } else {
                    MAX_FRAME_BYTES as u32
                },
                0,
                null(),
            ))
        }?;
        Ok(Self {
            pipe,
            persistent,
            established: false,
            waiting_since: None,
        })
    }

    fn recycle(&mut self) -> io::Result<()> {
        let pipe = self.pipe.as_raw_handle();
        self.waiting_since = None;
        self.established = false;
        // SAFETY: exclusive access to this live nonblocking server pipe.
        if unsafe { DisconnectNamedPipe(pipe) } == 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: PIPE_NOWAIT and no FILE_FLAG_OVERLAPPED. An empty listener
        // reports ERROR_PIPE_LISTENING until a new writer connects.
        if unsafe { ConnectNamedPipe(pipe, null_mut()) } == 0 {
            let error = io::Error::last_os_error();
            match error.raw_os_error().map(|code| code as u32) {
                Some(ERROR_PIPE_LISTENING | ERROR_PIPE_CONNECTED) => {}
                _ => return Err(error),
            }
        }
        Ok(())
    }

    fn receive(&mut self, bytes: &mut [u8; MAX_FRAME_BYTES]) -> io::Result<Option<(i32, usize)>> {
        let pipe = self.pipe.as_raw_handle();
        let mut size = 0;
        // SAFETY: bytes and size are writable, and no pointer survives this
        // synchronous, nonblocking message-mode read.
        if unsafe {
            ReadFile(
                pipe,
                bytes.as_mut_ptr(),
                bytes.len() as u32,
                &mut size,
                null_mut(),
            )
        } == 0
        {
            let error = io::Error::last_os_error();
            match error.raw_os_error().map(|code| code as u32) {
                Some(ERROR_PIPE_LISTENING) => {}
                Some(ERROR_NO_DATA) if self.established => {}
                Some(ERROR_NO_DATA) => {
                    let since = self.waiting_since.get_or_insert_with(Instant::now);
                    if since.elapsed() >= CLIENT_TIMEOUT {
                        self.recycle()?;
                    }
                }
                Some(ERROR_BROKEN_PIPE) => self.recycle()?,
                Some(ERROR_MORE_DATA) => {
                    self.recycle()?;
                    return Err(invalid_data("oversized peer message"));
                }
                _ => return Err(error),
            }
            return Ok(None);
        }
        let mut pid = 0;
        // SAFETY: the server end remains connected to the writer of this
        // message until recycle, including when the writer has already closed.
        let identified = unsafe { GetNamedPipeClientProcessId(pipe, &mut pid) } != 0;
        if self.persistent && identified && pid != 0 {
            self.waiting_since = None;
        } else {
            self.recycle()?;
        }
        if !identified || pid == 0 {
            return Err(invalid_data("missing kernel peer credentials"));
        }
        Ok(Some((pid as i32, size as usize)))
    }
}

struct Inbox {
    slots: Vec<Slot>,
    next: usize,
}

// One ordered lane from the shared UDP reader. Opening a fresh instance
// for each batch would allow the receiver to observe batches out of order.
// Regular peer traffic keeps its independent slots and one-write semantics.
struct QuicInbox {
    reader: Mutex<Slot>,
    writers: Mutex<BTreeMap<usize, (PeerInfo, OwnedHandle)>>,
}

pub(crate) struct PeerSocket {
    namespace: String,
    own: PeerInfo,
    peers: Arc<dyn PeerDirectory>,
    modules: BTreeSet<String>,
    inbox: Mutex<Inbox>,
    quic: Option<QuicInbox>,
}

impl PeerSocket {
    pub(crate) fn bind(
        namespace: &str,
        own: PeerInfo,
        peers: Arc<dyn PeerDirectory>,
        modules: Vec<String>,
    ) -> io::Result<Self> {
        if namespace.is_empty() || !namespace.bytes().all(|b| b.is_ascii_alphanumeric()) {
            return Err(invalid_input("invalid peer namespace"));
        }
        let name = address(namespace, &own);
        let slots = (0..CAPACITY)
            .map(|i| Slot::new(&name, i == 0, false))
            .collect::<io::Result<Vec<_>>>()?;
        Ok(Self {
            namespace: namespace.to_owned(),
            own,
            peers,
            modules: modules.into_iter().collect(),
            inbox: Mutex::new(Inbox { slots, next: 0 }),
            quic: None,
        })
    }

    pub(crate) fn enable_shared_quic(&mut self) -> io::Result<()> {
        self.quic = Some(QuicInbox {
            reader: Mutex::new(Slot::new(
                &quic_address(&self.namespace, &self.own),
                true,
                true,
            )?),
            writers: Mutex::default(),
        });
        Ok(())
    }

    pub(crate) fn quic_peer_changed(&self, slot: usize) {
        if let Some(quic) = &self.quic {
            let mut writers = quic.writers.lock().unwrap();
            if slot < self.own.slot {
                // A returning earlier reader must be able to connect.
                writers.clear();
            } else {
                writers.remove(&slot);
            }
        }
    }

    pub(crate) fn quic_receiver(&self) -> impl FnMut() -> io::Result<Option<Vec<u8>>> + '_ {
        let mut bytes = [0; MAX_FRAME_BYTES];
        move || {
            let Some(quic) = &self.quic else {
                return Ok(None);
            };
            let mut reader = quic.reader.lock().unwrap();
            let Some((pid, size)) = reader.receive(&mut bytes)? else {
                return Ok(None);
            };
            let message = incoming(
                &self.own,
                self.peers.as_ref(),
                &self.modules,
                pid,
                &bytes[..size],
            );
            if let Ok((module, packet)) = message {
                if module == crate::net::quic::RELAY_MODULE
                    && packet.sender.generation == self.own.generation
                {
                    reader.established = true;
                    return Ok(Some(packet.payload));
                }
            }
            reader.recycle()?;
            Err(invalid_data("invalid shared QUIC sender or message"))
        }
    }

    // The worker is the only reader. Keep one initialized frame for its
    // entire loop, outside the inbox lock and any sender's shared state.
    pub(crate) fn receiver(
        &self,
    ) -> impl FnMut() -> io::Result<Option<(String, PeerMessage)>> + '_ {
        let mut bytes = [0u8; MAX_FRAME_BYTES];
        move || self.recv_into(&mut bytes)
    }

    fn recv_into(
        &self,
        bytes: &mut [u8; MAX_FRAME_BYTES],
    ) -> io::Result<Option<(String, PeerMessage)>> {
        let mut inbox = self.inbox.lock().unwrap_or_else(|p| p.into_inner());
        for _ in 0..CAPACITY {
            let index = inbox.next;
            inbox.next = (index + 1) % CAPACITY;
            if let Some((pid, size)) = inbox.slots[index].receive(bytes)? {
                drop(inbox);
                // Never expose the tail left by an earlier, longer message.
                return incoming(
                    &self.own,
                    self.peers.as_ref(),
                    &self.modules,
                    pid,
                    &bytes[..size],
                )
                .map(Some);
            }
        }
        Ok(None)
    }

    fn connect(&self, target: &PeerInfo) -> io::Result<OwnedHandle> {
        let name = address(&self.namespace, target);
        self.connect_pipe(target, &name)
    }

    fn connect_pipe(&self, target: &PeerInfo, name: &[u16]) -> io::Result<OwnedHandle> {
        // SAFETY: local, NUL-terminated pipe name. No WaitNamedPipe call and
        // SECURITY_SQOS_PRESENT with SECURITY_ANONYMOUS prevents impersonation.
        let handle = unsafe {
            owned(CreateFileW(
                name.as_ptr(),
                FILE_WRITE_DATA | FILE_WRITE_ATTRIBUTES | FILE_READ_ATTRIBUTES,
                0,
                null(),
                OPEN_EXISTING,
                SECURITY_SQOS_PRESENT,
                null_mut(),
            ))
        }
        .map_err(|error| {
            if error.raw_os_error() == Some(ERROR_PIPE_BUSY as i32) {
                io::ErrorKind::WouldBlock.into()
            } else {
                error
            }
        })?;
        let pipe = handle.as_raw_handle();
        let mut pid = 0;
        // SAFETY: live client handle, initialized output. Verify the destination
        // before exposing any application bytes, even if its pipe was replaced.
        if unsafe { GetNamedPipeServerProcessId(pipe, &mut pid) } == 0 || pid as i32 != target.pid {
            return Err(io::Error::new(io::ErrorKind::NotFound, "stale peer inbox"));
        }
        // SAFETY: same live pipe, no changes to the connection's timeouts.
        if unsafe { SetNamedPipeHandleState(pipe, &PIPE_NOWAIT, null(), null()) } == 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(handle)
    }

    fn send_frame(&self, target: &PeerInfo, bytes: &[u8]) -> io::Result<()> {
        let handle = self.connect(target)?;
        Self::write_frame(&handle, bytes)
    }

    fn send_quic(&self, quic: &QuicInbox, target: &PeerInfo, bytes: &[u8]) -> io::Result<()> {
        let mut writers = quic.writers.lock().unwrap();
        if let Some((peer, handle)) = writers.get(&target.slot) {
            if peer == target {
                match Self::write_frame(handle, bytes) {
                    Ok(()) => return Ok(()),
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Err(e),
                    Err(e) => {
                        writers.remove(&target.slot);
                        // Reconnect only after a definite disconnect. Never
                        // repeat an ambiguous partial write or bypass a full FIFO.
                        if !matches!(
                            e.raw_os_error().map(|n| n as u32),
                            Some(ERROR_BROKEN_PIPE | ERROR_PIPE_NOT_CONNECTED | ERROR_NO_DATA)
                        ) {
                            return Err(e);
                        }
                    }
                }
            } else {
                writers.remove(&target.slot);
            }
        }
        // All Windows workers in this generation share each QUIC queue in
        // slot order. After a lower slot returns, outbox retries from the
        // former reader must not reclaim the only persistent writer.
        if self
            .peers
            .peers()
            .iter()
            .any(|p| p.generation == self.own.generation && p.slot < self.own.slot)
        {
            return self.send_frame(target, bytes);
        }
        let handle = match self.connect_pipe(target, &quic_address(&self.namespace, target)) {
            Ok(handle) => handle,
            // More than one reader can be active during a restart or final
            // drain. Keep the regular authenticated mailbox available then.
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                return self.send_frame(target, bytes);
            }
            Err(e) => return Err(e),
        };
        Self::write_frame(&handle, bytes)?;
        writers.insert(target.slot, (target.clone(), handle));
        Ok(())
    }

    fn write_frame(handle: &OwnedHandle, bytes: &[u8]) -> io::Result<()> {
        let mut written = 0;
        // SAFETY: bytes contains one complete bounded frame. No asynchronous
        // operation can retain this buffer beyond WriteFile.
        if unsafe {
            WriteFile(
                handle.as_raw_handle(),
                bytes.as_ptr(),
                bytes.len() as u32,
                &mut written,
                null_mut(),
            )
        } == 0
        {
            return Err(io::Error::last_os_error());
        }
        if written == 0 {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        if written as usize != bytes.len() {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "partial peer send",
            ));
        }
        Ok(())
    }
}

impl PeerTransport for PeerSocket {
    fn try_send(&self, target: &PeerInfo, module: &str, payload: &[u8]) -> io::Result<()> {
        let bytes = outgoing(
            &self.own,
            self.peers.as_ref(),
            &self.modules,
            target,
            module,
            payload,
        )?;
        if let Some(quic) = &self.quic {
            if module == crate::net::quic::RELAY_MODULE && target.generation == self.own.generation
            {
                return self.send_quic(quic, target, &bytes);
            }
        }
        self.send_frame(target, &bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Directory(Mutex<Vec<PeerInfo>>);

    impl PeerDirectory for Directory {
        fn peers(&self) -> Vec<PeerInfo> {
            self.0.lock().unwrap().clone()
        }
    }

    fn pair() -> (PeerSocket, PeerSocket, Arc<Directory>, Arc<Directory>) {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let namespace = format!(
            "test{}n{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        let peer = |slot| PeerInfo {
            slot,
            pid: std::process::id() as i32,
            generation: 1,
            incarnation: 10 + slot as u64,
        };
        let bind = |slot, target| {
            let dir = Arc::new(Directory(Mutex::new(vec![peer(target)])));
            let socket =
                PeerSocket::bind(&namespace, peer(slot), dir.clone(), vec!["echo".into()]).unwrap();
            (socket, dir)
        };
        let (a, da) = bind(1, 2);
        let (b, db) = bind(2, 1);
        (a, b, da, db)
    }

    #[test]
    fn shared_quic_batches_are_ordered_bounded_and_independent_of_business_messages() {
        use crate::net::quic::RELAY_MODULE;
        let (mut a, mut b, _, db) = pair();
        for socket in [&mut a, &mut b] {
            socket.modules.insert(RELAY_MODULE.into());
            socket.enable_shared_quic().unwrap();
        }
        let mut receive = b.quic_receiver();
        let mut regular = b.receiver();
        let send = |data: &[u8]| a.try_send(&b.own, RELAY_MODULE, data);
        let mut accepted = 0;
        loop {
            let batch = vec![accepted; MAX_PEER_PAYLOAD];
            match send(&batch) {
                Ok(()) => accepted += 1,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(e) => panic!("shared write: {e}"),
            }
            assert!(accepted < 128);
        }
        assert!(usize::from(accepted) > CAPACITY);
        a.try_send(&b.own, "echo", b"ok").unwrap();
        assert_eq!(regular().unwrap().unwrap().1.payload, b"ok");
        assert!(regular().unwrap().is_none());
        for seq in 0..accepted {
            assert_eq!(receive().unwrap().unwrap(), vec![seq; MAX_PEER_PAYLOAD]);
        }
        assert!(receive().unwrap().is_none());
        let reader = &b.quic.as_ref().unwrap().reader;
        assert!(reader.lock().unwrap().waiting_since.is_none());

        // An authenticated connection still checks every sender incarnation.
        db.0.lock().unwrap()[0].incarnation += 1;
        send(b"stale").unwrap();
        assert_eq!(receive().unwrap_err().kind(), io::ErrorKind::InvalidData);
        db.0.lock().unwrap()[0] = a.own.clone();
        send(b"reconnected").unwrap();
        assert_eq!(receive().unwrap().unwrap(), b"reconnected");
        a.quic_peer_changed(b.own.slot);
        assert!(receive().unwrap().is_none());
        send(b"new writer").unwrap();
        assert_eq!(receive().unwrap().unwrap(), b"new writer");
    }

    #[test]
    fn shared_quic_backlog_leaves_the_pipe_for_the_returning_reader() {
        use crate::net::quic::RELAY_MODULE;
        use crate::platform::windows::relay::Outbox;

        let (mut standby, mut owner, standby_peers, owner_peers) = pair();
        let mut first = PeerSocket::bind(
            &standby.namespace,
            PeerInfo {
                slot: 0,
                incarnation: 20,
                ..standby.own.clone()
            },
            Arc::new(Directory(Mutex::new(vec![owner.own.clone()]))),
            vec![],
        )
        .unwrap();
        for socket in [&mut first, &mut standby, &mut owner] {
            socket.modules.insert(RELAY_MODULE.into());
            socket.enable_shared_quic().unwrap();
        }
        let standby = Arc::new(standby);
        let tx: Arc<dyn PeerTransport> = standby.clone();
        let outbox = Outbox::default();
        let mut receive = owner.quic_receiver();
        let payload = vec![1; MAX_PEER_PAYLOAD];
        let mut accepted = 0;
        loop {
            match standby.try_send(&owner.own, RELAY_MODULE, &payload) {
                Ok(()) => accepted += 1,
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(e) => panic!("shared write: {e}"),
            }
            assert!(accepted < 128);
        }
        outbox.shared(&tx, &owner.own, vec![2; MAX_PEER_PAYLOAD]);
        assert!(outbox.flush());

        // The first slot is ready but has not sent anything yet. The old
        // reader closes its writer and the owner recycles the dedicated pipe.
        for peers in [standby_peers, owner_peers] {
            peers.0.lock().unwrap().push(first.own.clone());
        }
        standby.quic_peer_changed(first.own.slot);
        for _ in 0..accepted {
            assert_eq!(receive().unwrap().unwrap(), payload);
        }
        assert!(receive().unwrap().is_none());
        assert!(!outbox.flush());
        first.try_send(&owner.own, RELAY_MODULE, b"new").unwrap();
        assert_eq!(receive().unwrap().unwrap(), b"new");
        assert_eq!(
            owner.receiver()().unwrap().unwrap().1.payload,
            vec![2; MAX_PEER_PAYLOAD]
        );
    }

    #[test]
    fn shared_quic_can_change_readers_while_the_old_pipe_is_busy() {
        use crate::net::quic::RELAY_MODULE;
        let (mut a, mut b, _, _) = pair();
        for socket in [&mut a, &mut b] {
            socket.modules.insert(RELAY_MODULE.into());
            socket.enable_shared_quic().unwrap();
        }
        let mut receive = b.quic_receiver();
        let pending = a
            .connect_pipe(&b.own, &quic_address(&a.namespace, &b.own))
            .unwrap();
        a.try_send(&b.own, RELAY_MODULE, b"handoff").unwrap();
        assert_eq!(b.receiver()().unwrap().unwrap().1.payload, b"handoff");
        assert!(receive().unwrap().is_none());
        let reader = &b.quic.as_ref().unwrap().reader;
        *reader.lock().unwrap().waiting_since.as_mut().unwrap() -= CLIENT_TIMEOUT;
        assert!(receive().unwrap().is_none());
        drop(pending);
        a.try_send(&b.own, RELAY_MODULE, b"ready").unwrap();
        assert_eq!(receive().unwrap().unwrap(), b"ready");
    }

    #[test]
    fn nonblocking_mailbox_is_bounded_atomic_and_reusable() {
        let (a, b, _, _) = pair();
        let mut receive = b.receiver();
        assert!(receive().unwrap().is_none());
        for _ in 0..3 {
            for id in 0..CAPACITY {
                a.try_send(&b.own, "echo", &vec![id as u8; MAX_PEER_PAYLOAD])
                    .unwrap();
            }
            assert_eq!(
                a.try_send(&b.own, "echo", b"extra").unwrap_err().kind(),
                io::ErrorKind::WouldBlock
            );
            let mut seen = BTreeSet::new();
            for _ in 0..CAPACITY {
                let (module, msg) = receive().unwrap().unwrap();
                assert_eq!(module, "echo");
                assert_eq!(msg.sender, a.own);
                assert_eq!(msg.payload, vec![msg.payload[0]; MAX_PEER_PAYLOAD]);
                seen.insert(msg.payload[0] as usize);
            }
            assert_eq!(seen, (0..CAPACITY).collect());
            assert!(receive().unwrap().is_none());
        }
        b.try_send(&a.own, "echo", b"reply").unwrap();
        let mut receive_reply = a.receiver();
        assert_eq!(receive_reply().unwrap().unwrap().1.payload, b"reply");
    }

    #[test]
    fn reused_frame_parses_only_the_latest_read() {
        let (a, b, _, _) = pair();
        let mut receive = b.receiver();
        let large = vec![0x5a; MAX_PEER_PAYLOAD];
        a.try_send(&b.own, "echo", &large).unwrap();
        let (_, first) = receive().unwrap().unwrap();
        assert!(receive().unwrap().is_none());
        // The tail of the old frame must never satisfy a truncated message.
        let bytes = codec::encode(&a.own, &b.own, "echo", &large).unwrap();
        a.send_frame(&b.own, &bytes[..HEADER_BYTES]).unwrap();
        assert_eq!(receive().unwrap_err().kind(), io::ErrorKind::InvalidData);
        a.try_send(&b.own, "echo", b"short").unwrap();
        assert_eq!(receive().unwrap().unwrap().1.payload, b"short");
        assert_eq!(first.payload, large);
    }

    #[test]
    fn disconnected_or_stalled_clients_cannot_permanently_exhaust_the_inbox() {
        let (a, b, _, _) = pair();
        let mut receive = b.receiver();
        let clients: Vec<_> = (0..CAPACITY).map(|_| a.connect(&b.own).unwrap()).collect();
        assert!(receive().unwrap().is_none());
        assert_eq!(
            a.connect(&b.own).unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        // Age the stalled connections without sleeping on the test thread.
        for slot in &mut b.inbox.lock().unwrap().slots {
            *slot.waiting_since.as_mut().unwrap() -= CLIENT_TIMEOUT;
        }
        assert!(receive().unwrap().is_none());
        for _ in 0..CAPACITY {
            drop(a.connect(&b.own).unwrap());
        }
        assert!(receive().unwrap().is_none());
        drop(clients);
        for _ in 0..CAPACITY {
            a.try_send(&b.own, "echo", b"ok").unwrap();
        }
        for _ in 0..CAPACITY {
            assert_eq!(receive().unwrap().unwrap().1.payload, b"ok");
        }
    }

    #[test]
    fn concurrent_senders_can_retry_full_inbox_without_losing_or_splitting_frames() {
        const WRITERS: usize = CAPACITY * 2;
        const COUNT: usize = 32;
        let (a, b, _, _) = pair();
        let mut receive = b.receiver();
        let start = std::sync::Barrier::new(WRITERS + 1);
        let deadline = Instant::now() + Duration::from_secs(10);
        std::thread::scope(|scope| {
            for writer in 0..WRITERS {
                let (a, b, start) = (&a, &b, &start);
                scope.spawn(move || {
                    let mut payload = vec![writer as u8; MAX_PEER_PAYLOAD];
                    start.wait();
                    for id in 0..COUNT {
                        payload[0] = id as u8;
                        loop {
                            match a.try_send(&b.own, "echo", &payload) {
                                Ok(()) => break,
                                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                                    assert!(Instant::now() < deadline, "inbox stayed full");
                                    std::thread::yield_now();
                                }
                                Err(e) => panic!("unexpected send error: {e}"),
                            }
                        }
                    }
                });
            }
            start.wait();
            let mut seen = BTreeSet::new();
            while seen.len() < WRITERS * COUNT {
                assert!(Instant::now() < deadline, "received {} frames", seen.len());
                let Some((_, msg)) = receive().unwrap() else {
                    std::thread::yield_now();
                    continue;
                };
                let payload = msg.payload;
                assert_eq!(payload.len(), MAX_PEER_PAYLOAD);
                assert!(payload[1..].iter().all(|&byte| byte == payload[1]));
                assert!(seen.insert((payload[0], payload[1])), "duplicate frame");
            }
        });
        assert!(receive().unwrap().is_none());
    }

    #[test]
    fn peer_mailbox_retains_kernel_identity_after_client_process_exit() {
        const PARENT: &str = "AEG_MAIA_TEST_PEER_PIPE_PARENT";
        let peer = |pid: u32| PeerInfo {
            slot: pid as usize,
            pid: pid as i32,
            generation: 1,
            incarnation: 1,
        };
        let own = peer(std::process::id());
        let payload = vec![0x5a; MAX_PEER_PAYLOAD];
        let name = |pid| format!("closedclient{pid}");
        if let Some(parent) = std::env::var_os(PARENT) {
            let pid = parent.to_str().unwrap().parse().unwrap();
            let target = peer(pid);
            let directory = Arc::new(Directory(Mutex::new(vec![target.clone()])));
            let socket = PeerSocket::bind(&name(pid), own, directory, vec!["echo".into()]).unwrap();
            socket.try_send(&target, "echo", &payload).unwrap();
            return;
        }
        let directory = Arc::new(Directory(Mutex::new(Vec::new())));
        let socket = PeerSocket::bind(
            &name(std::process::id()),
            own,
            directory.clone(),
            vec!["echo".into()],
        )
        .unwrap();
        // No supervisor in this test. Let the client process exit before the
        // receiver reads; its authenticated identity is still in the directory.
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .arg("peer_mailbox_retains_kernel_identity_after_client_process_exit")
            .env(PARENT, std::process::id().to_string())
            .spawn()
            .unwrap();
        let sender = peer(child.id());
        directory.0.lock().unwrap().push(sender.clone());
        assert!(child.wait().unwrap().success());
        let mut receive = socket.receiver();
        let (module, message) = receive().unwrap().unwrap();
        assert_eq!(module, "echo");
        assert_eq!(message.sender, sender);
        assert_eq!(message.payload, payload);
    }

    #[test]
    fn pipe_ownership_and_wrapper_validate_destination_before_sending() {
        let (a, b, da, _) = pair();
        let mut receive = b.receiver();
        assert!(PeerSocket::bind(&a.namespace, a.own.clone(), da.clone(), vec![]).is_err());
        assert_eq!(
            a.try_send(&a.own, "echo", b"").unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(
            a.try_send(&b.own, "unknown", b"").unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(
            a.try_send(&b.own, "echo", &vec![0; MAX_PEER_PAYLOAD + 1])
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidInput
        );
        let mut stale = b.own.clone();
        stale.pid += 1;
        // The directory itself might be stale, but the pipe server's PID is authoritative.
        *da.0.lock().unwrap() = vec![stale.clone()];
        assert_eq!(
            a.try_send(&stale, "echo", b"").unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        assert_eq!(
            a.try_send(&b.own, "echo", b"").unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        assert!(receive().unwrap().is_none());
    }

    #[test]
    fn forged_sender_stale_peer_and_bad_frames_are_consumed() {
        let (a, b, _, db) = pair();
        let mut receive = b.receiver();
        let mut forged = a.own.clone();
        forged.pid += 1;
        *db.0.lock().unwrap() = vec![forged.clone()];
        let mut wrong = b.own.clone();
        wrong.incarnation += 1;
        for bytes in [
            codec::encode(&forged, &b.own, "echo", &[]).unwrap(),
            codec::encode(&a.own, &b.own, "echo", &[]).unwrap(),
            vec![0; 3],
        ] {
            a.send_frame(&b.own, &bytes).unwrap();
            assert_eq!(receive().unwrap_err().kind(), io::ErrorKind::InvalidData);
        }
        *db.0.lock().unwrap() = vec![a.own.clone()];
        for bytes in [
            codec::encode(&a.own, &wrong, "echo", &[]).unwrap(),
            codec::encode(&a.own, &b.own, "unknown", &[]).unwrap(),
        ] {
            a.send_frame(&b.own, &bytes).unwrap();
            assert_eq!(receive().unwrap_err().kind(), io::ErrorKind::InvalidData);
        }
        a.try_send(&b.own, "echo", b"").unwrap();
        assert_eq!(receive().unwrap().unwrap().1.sender, a.own);
    }
}
