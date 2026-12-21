//! Worker-private mailbox. One local message pipe instance accepts one frame
//! at a time. A writer never waits for an instance or for a reader. Its handle
//! closes immediately after the one atomic write. Buffered data and the kernel
//! client PID remain available until the reader disconnects that instance.

use super::*;
use crate::module::PeerDirectory;
use crate::platform::windows::{owned, wide};
use std::collections::BTreeSet;
use std::os::windows::io::{AsRawHandle, OwnedHandle};
use std::ptr::{null, null_mut};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use windows_sys::Win32::{
    Foundation::{
        ERROR_BROKEN_PIPE, ERROR_MORE_DATA, ERROR_NO_DATA, ERROR_PIPE_BUSY, ERROR_PIPE_CONNECTED,
        ERROR_PIPE_LISTENING,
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

fn address(namespace: &str, peer: &PeerInfo) -> Vec<u16> {
    wide(&format!(
        r"\\.\pipe\aeg-maia-peer-v1-{namespace}-{}-{}",
        peer.slot, peer.incarnation
    ))
}

struct Slot {
    pipe: OwnedHandle,
    // A client pausing between open and write must not occupy a slot forever.
    waiting_since: Option<Instant>,
}

impl Slot {
    fn new(name: &[u16], first: bool) -> io::Result<Self> {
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
                CAPACITY as u32,
                0,
                MAX_FRAME_BYTES as u32,
                0,
                null(),
            ))
        }?;
        Ok(Self {
            pipe,
            waiting_since: None,
        })
    }

    fn recycle(&mut self) -> io::Result<()> {
        let pipe = self.pipe.as_raw_handle();
        self.waiting_since = None;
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
        self.recycle()?;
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

pub(crate) struct PeerSocket {
    namespace: String,
    own: PeerInfo,
    peers: Arc<dyn PeerDirectory>,
    modules: BTreeSet<String>,
    inbox: Mutex<Inbox>,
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
            .map(|i| Slot::new(&name, i == 0))
            .collect::<io::Result<Vec<_>>>()?;
        Ok(Self {
            namespace: namespace.to_owned(),
            own,
            peers,
            modules: modules.into_iter().collect(),
            inbox: Mutex::new(Inbox { slots, next: 0 }),
        })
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
