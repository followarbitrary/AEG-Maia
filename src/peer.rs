//! Direct, bounded worker-to-worker datagrams, separate from supervisor control.
//!
//! Sending is atomic and nonblocking, with no userspace queue. Success means only
//! that the destination kernel inbox accepted the datagram, not that a module has
//! processed it. Directory snapshots and worker lifetimes can change immediately
//! afterwards; applications that need delivery confirmation must implement ACKs.
//! Metadata updates can race datagrams: a receiver rejects senders not yet present
//! in its directory. This is not reliable RPC; timeouts and retries are application policy.
//! Modules are trusted Rust code: this is not an isolation boundary against code
//! that can issue arbitrary syscalls or access process memory.

use crate::module::PeerInfo;
use std::io;

/// Maximum application payload in one peer datagram (16 KiB).
pub const MAX_PEER_PAYLOAD: usize = 16 * 1024;
const MAX_MODULE_BYTES: usize = 256;

/// A message authenticated against the current peer directory and kernel sender.
#[derive(Debug, Clone)]
pub struct PeerMessage {
    pub sender: PeerInfo,
    pub payload: Vec<u8>,
}

/// Worker-private direct data plane. Never uses the supervisor control channel.
pub trait PeerTransport: Send + Sync {
    /// Send once without an implicit queue. Retry `WouldBlock` explicitly.
    ///
    /// `target` must exactly match a current directory identity (`NotFound` for
    /// unknown/stale peers). Sending to oneself, an unknown/overlong module, or
    /// an oversized payload returns `InvalidInput`. Success is not a business ACK.
    fn try_send(&self, target: &PeerInfo, module: &str, payload: &[u8]) -> io::Result<()>;
}

// Version 1 wire layout, independent of native structs/endianness:
// magic[4], version:u16, reserved:u16, sender:(slot:u64,pid:i32,generation:u64,
// incarnation:u64), destination:(same), module_len:u16, payload_len:u32,
// module UTF-8 bytes, payload bytes. All integers are little-endian.
const MAGIC: &[u8; 4] = b"AEPD";
const VERSION: u16 = 1;
const HEADER_BYTES: usize = 70;
const MAX_FRAME_BYTES: usize = HEADER_BYTES + MAX_MODULE_BYTES + MAX_PEER_PAYLOAD;

fn invalid_data(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

fn invalid_input(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

#[cfg_attr(not(any(target_os = "linux", windows, test)), allow(dead_code))]
mod codec {
    use super::*;

    pub(super) struct Frame<'a> {
        pub sender: PeerInfo,
        pub destination: PeerInfo,
        pub module: &'a str,
        pub payload: &'a [u8],
    }

    fn put_identity(bytes: &mut Vec<u8>, peer: &PeerInfo) -> io::Result<()> {
        let slot = u64::try_from(peer.slot)
            .map_err(|_| invalid_input("peer slot does not fit wire representation"))?;
        bytes.extend_from_slice(&slot.to_le_bytes());
        bytes.extend_from_slice(&peer.pid.to_le_bytes());
        bytes.extend_from_slice(&peer.generation.to_le_bytes());
        bytes.extend_from_slice(&peer.incarnation.to_le_bytes());
        Ok(())
    }

    pub(super) fn encode(
        sender: &PeerInfo,
        destination: &PeerInfo,
        module: &str,
        payload: &[u8],
    ) -> io::Result<Vec<u8>> {
        if module.is_empty() || module.len() > MAX_MODULE_BYTES {
            return Err(invalid_input(
                "peer module must contain 1..=256 UTF-8 bytes",
            ));
        }
        if payload.len() > MAX_PEER_PAYLOAD {
            return Err(invalid_input("peer payload exceeds 16 KiB"));
        }
        let mut bytes = Vec::with_capacity(HEADER_BYTES + module.len() + payload.len());
        bytes.extend_from_slice(MAGIC);
        bytes.extend_from_slice(&VERSION.to_le_bytes());
        bytes.extend_from_slice(&0u16.to_le_bytes());
        put_identity(&mut bytes, sender)?;
        put_identity(&mut bytes, destination)?;
        bytes.extend_from_slice(&(module.len() as u16).to_le_bytes());
        bytes.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        bytes.extend_from_slice(module.as_bytes());
        bytes.extend_from_slice(payload);
        Ok(bytes)
    }

    struct Reader<'a> {
        bytes: &'a [u8],
        offset: usize,
    }

    impl<'a> Reader<'a> {
        fn take<const N: usize>(&mut self) -> io::Result<[u8; N]> {
            let end = self
                .offset
                .checked_add(N)
                .ok_or_else(|| invalid_data("peer frame offset overflow"))?;
            let bytes = self
                .bytes
                .get(self.offset..end)
                .ok_or_else(|| invalid_data("truncated peer frame"))?;
            self.offset = end;
            bytes
                .try_into()
                .map_err(|_| invalid_data("invalid peer field size"))
        }

        fn identity(&mut self) -> io::Result<PeerInfo> {
            Ok(PeerInfo {
                slot: usize::try_from(u64::from_le_bytes(self.take()?))
                    .map_err(|_| invalid_data("peer slot is not representable"))?,
                pid: i32::from_le_bytes(self.take()?),
                generation: u64::from_le_bytes(self.take()?),
                incarnation: u64::from_le_bytes(self.take()?),
            })
        }
    }

    pub(super) fn decode(bytes: &[u8]) -> io::Result<Frame<'_>> {
        if !(HEADER_BYTES..=MAX_FRAME_BYTES).contains(&bytes.len()) {
            return Err(invalid_data("peer frame size out of bounds"));
        }
        let mut reader = Reader { bytes, offset: 0 };
        if &reader.take::<4>()? != MAGIC {
            return Err(invalid_data("invalid peer frame magic"));
        }
        if u16::from_le_bytes(reader.take()?) != VERSION {
            return Err(invalid_data("unsupported peer frame version"));
        }
        if u16::from_le_bytes(reader.take()?) != 0 {
            return Err(invalid_data("unsupported peer frame reserved bits"));
        }
        let sender = reader.identity()?;
        let destination = reader.identity()?;
        let module_len = usize::from(u16::from_le_bytes(reader.take()?));
        let payload_len = u32::from_le_bytes(reader.take()?) as usize;
        if module_len == 0 || module_len > MAX_MODULE_BYTES || payload_len > MAX_PEER_PAYLOAD {
            return Err(invalid_data("peer module or payload length exceeds limits"));
        }
        if HEADER_BYTES + module_len + payload_len != bytes.len() {
            return Err(invalid_data("peer frame length mismatch"));
        }
        let module_end = HEADER_BYTES + module_len;
        let module = std::str::from_utf8(&bytes[HEADER_BYTES..module_end])
            .map_err(|_| invalid_data("peer module is not UTF-8"))?;
        Ok(Frame {
            sender,
            destination,
            module,
            payload: &bytes[module_end..],
        })
    }
}

/// Both transports check the complete directory snapshot and the kernel PID.
/// A slot can be reused even within a generation.
#[cfg(any(target_os = "linux", windows))]
fn outgoing(
    own: &PeerInfo,
    peers: &dyn crate::module::PeerDirectory,
    modules: &std::collections::BTreeSet<String>,
    target: &PeerInfo,
    module: &str,
    payload: &[u8],
) -> io::Result<Vec<u8>> {
    if target == own {
        return Err(invalid_input("cannot send a peer message to self"));
    }
    if module.is_empty() || module.len() > MAX_MODULE_BYTES || !modules.contains(module) {
        return Err(invalid_input("unknown or invalid peer module"));
    }
    if payload.len() > MAX_PEER_PAYLOAD {
        return Err(invalid_input("peer payload exceeds 16 KiB"));
    }
    if peers.peer(target.slot).as_ref() != Some(target) {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            "unknown or stale peer identity",
        ));
    }
    codec::encode(own, target, module, payload)
}

#[cfg(any(target_os = "linux", windows))]
fn incoming(
    own: &PeerInfo,
    peers: &dyn crate::module::PeerDirectory,
    modules: &std::collections::BTreeSet<String>,
    pid: i32,
    bytes: &[u8],
) -> io::Result<(String, PeerMessage)> {
    let frame = codec::decode(bytes)?;
    if &frame.destination != own {
        return Err(invalid_data("peer destination identity mismatch"));
    }
    if frame.sender.pid != pid
        || &frame.sender == own
        || peers.peer(frame.sender.slot).as_ref() != Some(&frame.sender)
    {
        return Err(invalid_data(
            "unauthenticated or stale peer sender identity",
        ));
    }
    if !modules.contains(frame.module) {
        return Err(invalid_data("unknown peer module"));
    }
    Ok((
        frame.module.to_owned(),
        PeerMessage {
            sender: frame.sender,
            payload: frame.payload.to_vec(),
        },
    ))
}

#[cfg(windows)]
pub(crate) mod windows;

/// Linux abstract AF_UNIX inbox implementation; one descriptor per worker.
#[cfg(target_os = "linux")]
pub(crate) mod linux {
    use super::*;
    use crate::module::PeerDirectory;
    use std::collections::BTreeSet;
    use std::mem::{self, size_of};
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
    use std::sync::Arc;

    /// Per-master random namespace. Inherited across fork, never PID-derived.
    pub(crate) struct PeerNamespace {
        bytes: [u8; 16],
    }

    /// Master-bound inbox; the parent drops its copy immediately after fork.
    pub(crate) struct PeerInbox {
        fd: OwnedFd,
        namespace: [u8; 16],
    }

    /// Worker-private receive socket and direct-send capability.
    pub(crate) struct PeerSocket {
        fd: OwnedFd,
        namespace: [u8; 16],
        own: PeerInfo,
        peers: Arc<dyn PeerDirectory>,
        modules: BTreeSet<String>,
    }

    impl PeerNamespace {
        pub(crate) fn new() -> io::Result<Self> {
            let mut bytes = [0u8; 16];
            let mut filled = 0;
            while filled < bytes.len() {
                // SAFETY: the remainder is writable for the supplied length.
                let count = unsafe {
                    libc::getrandom(bytes[filled..].as_mut_ptr().cast(), bytes.len() - filled, 0)
                };
                if count < 0 {
                    let error = io::Error::last_os_error();
                    if error.kind() == io::ErrorKind::Interrupted {
                        continue;
                    }
                    return Err(error);
                }
                if count == 0 {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "getrandom returned zero",
                    ));
                }
                filled += count as usize;
            }
            Ok(Self { bytes })
        }

        pub(crate) fn bind(&self, slot: usize, incarnation: u64) -> io::Result<PeerInbox> {
            // SAFETY: socket has no pointer arguments. Both flags apply atomically.
            let raw = unsafe {
                libc::socket(
                    libc::AF_UNIX,
                    libc::SOCK_DGRAM | libc::SOCK_NONBLOCK | libc::SOCK_CLOEXEC,
                    0,
                )
            };
            if raw < 0 {
                return Err(io::Error::last_os_error());
            }
            // SAFETY: raw is a newly owned descriptor, immediately placed under RAII.
            let fd = unsafe { OwnedFd::from_raw_fd(raw) };
            let enabled: libc::c_int = 1;
            // SAFETY: enabled is an initialized integer with the supplied size.
            if unsafe {
                libc::setsockopt(
                    fd.as_raw_fd(),
                    libc::SOL_SOCKET,
                    libc::SO_PASSCRED,
                    (&enabled as *const libc::c_int).cast(),
                    size_of::<libc::c_int>() as libc::socklen_t,
                )
            } < 0
            {
                return Err(io::Error::last_os_error());
            }
            let (address, length) = address(&self.bytes, slot, incarnation)?;
            // SAFETY: address is initialized and length covers exactly its abstract name.
            if unsafe {
                libc::bind(
                    fd.as_raw_fd(),
                    (&address as *const libc::sockaddr_un).cast(),
                    length,
                )
            } < 0
            {
                return Err(io::Error::last_os_error());
            }
            Ok(PeerInbox {
                fd,
                namespace: self.bytes,
            })
        }
    }

    fn address(
        namespace: &[u8; 16],
        slot: usize,
        incarnation: u64,
    ) -> io::Result<(libc::sockaddr_un, libc::socklen_t)> {
        let slot =
            u64::try_from(slot).map_err(|_| invalid_input("peer slot is not representable"))?;
        // SAFETY: all-zero bytes are valid for sockaddr_un before its fields are set.
        let mut address: libc::sockaddr_un = unsafe { mem::zeroed() };
        address.sun_family = libc::AF_UNIX as libc::sa_family_t;
        let prefix = b"maia-peer-v1/";
        let mut name = Vec::with_capacity(prefix.len() + 32);
        name.extend_from_slice(prefix);
        name.extend_from_slice(namespace);
        name.extend_from_slice(&slot.to_le_bytes());
        name.extend_from_slice(&incarnation.to_le_bytes());
        // Leading NUL selects the abstract namespace; embedded NUL bytes are part
        // of the address because bind/sendto use the exact length, not strlen.
        for (out, byte) in address.sun_path[1..].iter_mut().zip(&name) {
            *out = *byte as libc::c_char;
        }
        let length = mem::offset_of!(libc::sockaddr_un, sun_path) + 1 + name.len();
        Ok((address, length as libc::socklen_t))
    }

    impl PeerInbox {
        pub(crate) fn into_transport(
            self,
            own: PeerInfo,
            peers: Arc<dyn PeerDirectory>,
            modules: BTreeSet<String>,
        ) -> PeerSocket {
            PeerSocket {
                fd: self.fd,
                namespace: self.namespace,
                own,
                peers,
                modules,
            }
        }
    }

    impl AsRawFd for PeerSocket {
        fn as_raw_fd(&self) -> RawFd {
            self.fd.as_raw_fd()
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
            let (address, length) = address(&self.namespace, target.slot, target.incarnation)?;
            // SAFETY: bytes and address are initialized and valid for their exact lengths.
            let count = unsafe {
                libc::sendto(
                    self.as_raw_fd(),
                    bytes.as_ptr().cast(),
                    bytes.len(),
                    libc::MSG_DONTWAIT | libc::MSG_NOSIGNAL,
                    (&address as *const libc::sockaddr_un).cast(),
                    length,
                )
            };
            if count < 0 {
                return Err(io::Error::last_os_error());
            }
            if count as usize != bytes.len() {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "partial peer datagram send",
                ));
            }
            Ok(())
        }
    }

    impl PeerSocket {
        // Only the worker loop reads this socket. Reuse the frame and
        // aligned ancillary storage, lazily so dedicated QUIC queues and
        // workers with no peer traffic never allocate either buffer.
        pub(crate) fn receiver(
            &self,
        ) -> impl FnMut() -> io::Result<Option<(String, PeerMessage)>> + '_ {
            let mut buffers = None;
            move || {
                // At least 2048 control bytes on 32-bit Linux, enough for
                // SCM_MAX_FD rights, credentials and alignment overhead.
                let (bytes, control) =
                    buffers.get_or_insert_with(|| (vec![0; MAX_FRAME_BYTES], vec![0; 512]));
                self.recv_into(bytes, control)
            }
        }

        #[cfg(test)]
        fn recv(&self) -> io::Result<Option<(String, PeerMessage)>> {
            self.receiver()()
        }

        // msghdr length fields are usize on glibc but u32 on musl.
        #[allow(clippy::unnecessary_cast)]
        fn recv_into(
            &self,
            bytes: &mut [u8],
            control: &mut [usize],
        ) -> io::Result<Option<(String, PeerMessage)>> {
            let mut vector = libc::iovec {
                iov_base: bytes.as_mut_ptr().cast(),
                iov_len: bytes.len(),
            };
            // SAFETY: zero initialization gives msghdr empty optional address fields.
            let mut message: libc::msghdr = unsafe { mem::zeroed() };
            message.msg_iov = &mut vector;
            message.msg_iovlen = 1;
            message.msg_control = control.as_mut_ptr().cast();
            message.msg_controllen = mem::size_of_val(control) as _;
            // SAFETY: msghdr references writable, aligned buffers for their stated sizes.
            let count = unsafe {
                libc::recvmsg(
                    self.as_raw_fd(),
                    &mut message,
                    libc::MSG_DONTWAIT | libc::MSG_CMSG_CLOEXEC,
                )
            };
            if count < 0 {
                let error = io::Error::last_os_error();
                if error.kind() == io::ErrorKind::WouldBlock {
                    return Ok(None);
                }
                return Err(error);
            }
            // Always inspect and close ancillary FDs BEFORE rejecting anything,
            // including truncated data/control, invalid frames, and bad identities.
            let ancillary = parse_ancillary(control, message.msg_controllen as usize);
            if message.msg_flags & (libc::MSG_TRUNC | libc::MSG_CTRUNC) != 0 {
                return Err(invalid_data("truncated peer datagram or ancillary data"));
            }
            let pid = ancillary?;
            let length =
                usize::try_from(count).map_err(|_| invalid_data("invalid peer datagram length"))?;
            let bytes = bytes
                .get(..length)
                .ok_or_else(|| invalid_data("oversized peer datagram"))?;
            incoming(&self.own, self.peers.as_ref(), &self.modules, pid, bytes).map(Some)
        }
    }

    /// Parse every delivered cmsg, closing ALL SCM_RIGHTS even when invalid.
    /// The kernel closes rights omitted by MSG_CTRUNC; delivered rights belong to us.
    #[allow(clippy::unnecessary_cast)] // cmsghdr::cmsg_len differs across Linux libc ABIs.
    fn parse_ancillary(control: &[usize], returned_len: usize) -> io::Result<libc::pid_t> {
        let capacity = mem::size_of_val(control);
        let length = returned_len.min(capacity);
        let base = control.as_ptr().cast::<u8>();
        let mut offset = 0usize;
        let mut pid = None;
        let mut bad = returned_len > capacity;
        // CMSG_LEN(0) includes the ABI-specific aligned header, not payload.
        let header_bytes = unsafe { libc::CMSG_LEN(0) as usize };
        while length.saturating_sub(offset) >= size_of::<libc::cmsghdr>() {
            // SAFETY: the header fits within the initialized control buffer.
            let header = unsafe { base.add(offset).cast::<libc::cmsghdr>().read_unaligned() };
            let cmsg_len = header.cmsg_len as usize;
            if cmsg_len < header_bytes || cmsg_len > length - offset {
                bad = true;
                break;
            }
            let data_length = cmsg_len - header_bytes;
            // SAFETY: cmsg_len validation covers the data pointer and entire payload.
            let data = unsafe { base.add(offset + header_bytes) };
            if header.cmsg_level == libc::SOL_SOCKET && header.cmsg_type == libc::SCM_RIGHTS {
                bad = true; // Rights are NEVER permitted on this data plane.
                for index in 0..data_length / size_of::<RawFd>() {
                    // SAFETY: each complete descriptor fits in the cmsg data.
                    let fd = unsafe {
                        data.add(index * size_of::<RawFd>())
                            .cast::<RawFd>()
                            .read_unaligned()
                    };
                    if fd >= 0 {
                        // SAFETY: recvmsg installed this descriptor in our process.
                        // Close immediately; later parsing/validation cannot leak it.
                        unsafe {
                            libc::close(fd);
                        }
                    }
                }
            } else if header.cmsg_level == libc::SOL_SOCKET
                && header.cmsg_type == libc::SCM_CREDENTIALS
            {
                if data_length != size_of::<libc::ucred>() || pid.is_some() {
                    bad = true;
                } else {
                    // SAFETY: the exact ucred payload length was checked above.
                    let credentials = unsafe { data.cast::<libc::ucred>().read_unaligned() };
                    if credentials.pid <= 0 {
                        bad = true;
                    }
                    pid = Some(credentials.pid);
                }
            } else {
                bad = true;
            }
            let alignment = size_of::<usize>();
            let aligned = (cmsg_len + alignment - 1) & !(alignment - 1);
            if aligned > length - offset {
                // A final cmsg may omit trailing alignment padding.
                offset += cmsg_len;
                break;
            }
            offset += aligned;
        }
        if offset < length {
            bad = true;
        }
        if bad {
            return Err(invalid_data("unexpected or invalid peer ancillary data"));
        }
        pid.ok_or_else(|| invalid_data("missing kernel peer credentials"))
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use std::io::Read;
        use std::os::unix::net::UnixStream;
        use std::sync::Mutex;

        struct Directory(Mutex<Vec<PeerInfo>>);
        impl PeerDirectory for Directory {
            fn peers(&self) -> Vec<PeerInfo> {
                self.0.lock().unwrap().clone()
            }
        }

        fn identity(slot: usize) -> PeerInfo {
            PeerInfo {
                slot,
                pid: std::process::id() as i32,
                generation: 7,
                incarnation: 10 + slot as u64,
            }
        }

        fn pair() -> (PeerSocket, PeerSocket, Arc<Directory>, Arc<Directory>) {
            let namespace = PeerNamespace::new().unwrap();
            let first = identity(1);
            let second = identity(2);
            let first_directory = Arc::new(Directory(Mutex::new(vec![second.clone()])));
            let second_directory = Arc::new(Directory(Mutex::new(vec![first.clone()])));
            let modules = BTreeSet::from(["echo".to_string()]);
            let first_socket = namespace
                .bind(first.slot, first.incarnation)
                .unwrap()
                .into_transport(first, first_directory.clone(), modules.clone());
            let second_socket = namespace
                .bind(second.slot, second.incarnation)
                .unwrap()
                .into_transport(second, second_directory.clone(), modules);
            (
                first_socket,
                second_socket,
                first_directory,
                second_directory,
            )
        }

        // Raw injector deliberately bypasses try_send validation. Its credentials
        // still come from the kernel; no test can forge SCM_CREDENTIALS this way.
        #[allow(clippy::unnecessary_cast)] // Match glibc and musl ancillary length fields.
        fn inject(sender: &PeerSocket, target: &PeerInfo, bytes: &[u8], rights: &[RawFd]) {
            let (mut destination, destination_len) =
                address(&sender.namespace, target.slot, target.incarnation).unwrap();
            let mut vector = libc::iovec {
                iov_base: bytes.as_ptr().cast_mut().cast(),
                iov_len: bytes.len(),
            };
            let mut message: libc::msghdr = unsafe { mem::zeroed() };
            message.msg_name = (&mut destination as *mut libc::sockaddr_un).cast();
            message.msg_namelen = destination_len;
            message.msg_iov = &mut vector;
            message.msg_iovlen = 1;
            let rights_bytes = mem::size_of_val(rights);
            let space = unsafe { libc::CMSG_SPACE(rights_bytes as u32) as usize };
            let mut control = vec![0usize; space.div_ceil(size_of::<usize>())];
            if !rights.is_empty() {
                message.msg_control = control.as_mut_ptr().cast();
                message.msg_controllen = space as _;
                unsafe {
                    let header = libc::CMSG_FIRSTHDR(&message);
                    (*header).cmsg_level = libc::SOL_SOCKET;
                    (*header).cmsg_type = libc::SCM_RIGHTS;
                    (*header).cmsg_len = libc::CMSG_LEN(rights_bytes as u32) as _;
                    std::ptr::copy_nonoverlapping(
                        rights.as_ptr().cast::<u8>(),
                        libc::CMSG_DATA(header),
                        rights_bytes,
                    );
                }
            }
            let count = unsafe {
                libc::sendmsg(
                    sender.as_raw_fd(),
                    &message,
                    libc::MSG_DONTWAIT | libc::MSG_NOSIGNAL,
                )
            };
            assert_eq!(
                count,
                bytes.len() as isize,
                "{}",
                io::Error::last_os_error()
            );
        }

        fn assert_invalid(result: io::Result<Option<(String, PeerMessage)>>) {
            assert_eq!(result.unwrap_err().kind(), io::ErrorKind::InvalidData);
        }

        #[test]
        fn linux_real_inboxes_are_bidirectional_nonblocking_and_cloexec() {
            fn assert_send_sync<T: Send + Sync>() {}
            assert_send_sync::<PeerSocket>();
            let (first, second, _, _) = pair();
            for socket in [&first, &second] {
                assert!(socket.recv().unwrap().is_none());
                let status = unsafe { libc::fcntl(socket.as_raw_fd(), libc::F_GETFL) };
                let descriptors = unsafe { libc::fcntl(socket.as_raw_fd(), libc::F_GETFD) };
                assert_ne!(status & libc::O_NONBLOCK, 0);
                assert_ne!(descriptors & libc::FD_CLOEXEC, 0);
            }
            let payload = vec![0xa5; MAX_PEER_PAYLOAD];
            first.try_send(&second.own, "echo", &payload).unwrap();
            let (module, message) = second.recv().unwrap().unwrap();
            assert_eq!(module, "echo");
            assert_eq!(message.sender, first.own);
            assert_eq!(message.payload, payload);
            second.try_send(&first.own, "echo", b"reply").unwrap();
            let (_, message) = first.recv().unwrap().unwrap();
            assert_eq!(message.sender, second.own);
            assert_eq!(message.payload, b"reply");
            assert!(first.recv().unwrap().is_none());
            assert!(second.recv().unwrap().is_none());
        }

        #[test]
        fn linux_receiver_only_reads_current_frame_and_control_lengths() {
            let (first, second, _, _) = pair();
            let mut recv = second.receiver();
            let large = vec![0x55; MAX_PEER_PAYLOAD];
            first.try_send(&second.own, "echo", &large).unwrap();
            assert_eq!(recv().unwrap().unwrap().1.payload, large);
            // A truncated header must not pick up the preceding payload.
            inject(&first, &second.own, MAGIC, &[]);
            assert_invalid(recv());
            for payload in [&b"short"[..], &[]] {
                first.try_send(&second.own, "echo", payload).unwrap();
                assert_eq!(recv().unwrap().unwrap().1.payload, payload);
                assert!(recv().unwrap().is_none());
            }
        }

        #[test]
        fn linux_namespaces_isolate_masters_and_addresses_use_incarnations() {
            let one = PeerNamespace::new().unwrap();
            let two = PeerNamespace::new().unwrap();
            assert_ne!(one.bytes, two.bytes);
            let _one = one.bind(1, 2).unwrap();
            let _two = two.bind(1, 2).unwrap();
            assert!(one.bind(1, 2).is_err());
            let _next = one.bind(1, 3).unwrap();
            let (a, len) = address(&one.bytes, 1, 2).unwrap();
            let (b, other_len) = address(&one.bytes, 1, 3).unwrap();
            assert_eq!(len, other_len);
            assert_eq!(a.sun_path[0], 0);
            assert_ne!(a.sun_path, b.sun_path);
        }

        #[test]
        fn linux_send_rejects_stale_full_identity_self_modules_and_oversize() {
            let (first, second, directory, _) = pair();
            assert_eq!(
                first.try_send(&first.own, "echo", &[]).unwrap_err().kind(),
                io::ErrorKind::InvalidInput
            );
            for field in 0..4 {
                let mut stale = second.own.clone();
                match field {
                    0 => stale.slot += 1,
                    1 => stale.pid += 1,
                    2 => stale.generation += 1,
                    _ => stale.incarnation += 1,
                }
                assert_eq!(
                    first.try_send(&stale, "echo", &[]).unwrap_err().kind(),
                    io::ErrorKind::NotFound
                );
            }
            for module in ["".to_string(), "unknown".to_string(), "é".repeat(129)] {
                assert_eq!(
                    first
                        .try_send(&second.own, &module, &[])
                        .unwrap_err()
                        .kind(),
                    io::ErrorKind::InvalidInput
                );
            }
            assert_eq!(
                first
                    .try_send(&second.own, "echo", &vec![0; MAX_PEER_PAYLOAD + 1])
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::InvalidInput
            );
            assert!(second.recv().unwrap().is_none());
            directory.0.lock().unwrap().clear();
            assert_eq!(
                first.try_send(&second.own, "echo", &[]).unwrap_err().kind(),
                io::ErrorKind::NotFound
            );
        }

        #[test]
        fn linux_receive_checks_kernel_pid_and_complete_sender_and_destination() {
            let (first, second, _, second_directory) = pair();
            // Even a directory entry matching a forged frame PID cannot override
            // the actual SCM_CREDENTIALS pid supplied by the kernel.
            let mut forged = first.own.clone();
            forged.pid += 1;
            *second_directory.0.lock().unwrap() = vec![forged.clone()];
            inject(
                &first,
                &second.own,
                &codec::encode(&forged, &second.own, "echo", &[]).unwrap(),
                &[],
            );
            assert_invalid(second.recv());
            *second_directory.0.lock().unwrap() = vec![first.own.clone()];
            for field in 0..4 {
                let mut wrong = first.own.clone();
                match field {
                    0 => wrong.slot += 10,
                    1 => wrong.pid += 1,
                    2 => wrong.generation += 1,
                    _ => wrong.incarnation += 1,
                }
                inject(
                    &first,
                    &second.own,
                    &codec::encode(&wrong, &second.own, "echo", &[]).unwrap(),
                    &[],
                );
                assert_invalid(second.recv());
                let mut wrong = second.own.clone();
                match field {
                    0 => wrong.slot += 10,
                    1 => wrong.pid += 1,
                    2 => wrong.generation += 1,
                    _ => wrong.incarnation += 1,
                }
                inject(
                    &first,
                    &second.own,
                    &codec::encode(&first.own, &wrong, "echo", &[]).unwrap(),
                    &[],
                );
                assert_invalid(second.recv());
            }
            inject(
                &first,
                &second.own,
                &codec::encode(&first.own, &second.own, "unknown", &[]).unwrap(),
                &[],
            );
            assert_invalid(second.recv());
            inject(&first, &second.own, b"bad frame", &[]);
            assert_invalid(second.recv());
            first.try_send(&second.own, "echo", b"still alive").unwrap();
            assert_eq!(second.recv().unwrap().unwrap().1.payload, b"still alive");
        }

        #[test]
        fn linux_backpressure_is_explicit_atomic_and_has_no_hidden_queue() {
            let (first, second, _, _) = pair();
            let buffer: libc::c_int = 65536;
            assert_eq!(
                unsafe {
                    libc::setsockopt(
                        first.as_raw_fd(),
                        libc::SOL_SOCKET,
                        libc::SO_SNDBUF,
                        (&buffer as *const libc::c_int).cast(),
                        size_of::<libc::c_int>() as libc::socklen_t,
                    )
                },
                0
            );
            let payload = vec![0x5a; 1024];
            let mut sent = 0;
            loop {
                match first.try_send(&second.own, "echo", &payload) {
                    Ok(()) => sent += 1,
                    Err(error) => {
                        assert_eq!(error.kind(), io::ErrorKind::WouldBlock, "{error}");
                        break;
                    }
                }
                assert!(sent < 4096, "nonblocking inbox never applied backpressure");
            }
            assert!(sent > 0);
            for _ in 0..sent {
                assert_eq!(second.recv().unwrap().unwrap().1.payload, payload);
            }
            assert!(second.recv().unwrap().is_none());
            first.try_send(&second.own, "echo", b"retry").unwrap();
            assert_eq!(second.recv().unwrap().unwrap().1.payload, b"retry");
            assert!(second.recv().unwrap().is_none());
        }

        #[test]
        fn linux_unexpected_rights_are_all_closed_even_on_data_or_control_truncation() {
            const ISOLATED: &str = "AEG_MAIA_PEER_RIGHTS_TEST";
            if std::env::var(ISOLATED).as_deref() != Ok("1") {
                // Immediate EOF is meaningful only when no unrelated libtest
                // thread can fork and briefly inherit the writer. Create all
                // fixture sockets after exec, in a single-test subprocess.
                let status = std::process::Command::new(std::env::current_exe().unwrap())
                    .args([
                        "--exact",
                        "peer::linux::tests::linux_unexpected_rights_are_all_closed_even_on_data_or_control_truncation",
                        "--test-threads=1",
                    ])
                    .env(ISOLATED, "1")
                    .status()
                    .unwrap();
                assert!(status.success(), "isolated rights test failed: {status}");
                return;
            }
            let (first, second, _, _) = pair();
            for mode in 0..3 {
                let (mut reader, writer) = UnixStream::pair().unwrap();
                reader.set_nonblocking(true).unwrap();
                // EOF on reader proves every duplicate of writer was closed,
                // without relying on process-wide FD counts in parallel tests.
                let rights = vec![writer.as_raw_fd(); 253];
                let bytes = match mode {
                    0 => b"invalid frame with many rights".to_vec(),
                    1 => vec![0; MAX_FRAME_BYTES + 1],
                    _ => codec::encode(
                        &first.own,
                        &second.own,
                        "echo",
                        b"valid frame but invalid rights",
                    )
                    .unwrap(),
                };
                inject(&first, &second.own, &bytes, &rights);
                drop(writer);
                let mut byte = [0u8];
                assert_eq!(
                    reader.read(&mut byte).unwrap_err().kind(),
                    io::ErrorKind::WouldBlock
                );
                if mode == 2 {
                    // Too small for all rights: delivered FDs must be closed by
                    // our parser, and truncated FDs must be closed by the kernel.
                    let mut tiny_control = [0usize; 16];
                    assert_invalid(second.recv_into(&mut [0; MAX_FRAME_BYTES], &mut tiny_control));
                } else {
                    assert_invalid(second.recv());
                }
                assert_eq!(
                    reader.read(&mut byte).unwrap(),
                    0,
                    "leaked SCM_RIGHTS in mode {mode}"
                );
                assert!(second.recv().unwrap().is_none());
            }
            first
                .try_send(&second.own, "echo", b"after bad ancillary")
                .unwrap();
            assert_eq!(
                second.recv().unwrap().unwrap().1.payload,
                b"after bad ancillary"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn peer(slot: usize) -> PeerInfo {
        PeerInfo {
            slot,
            pid: 0x0102_0304,
            generation: 0x0102_0304_0506_0708,
            incarnation: 9,
        }
    }

    #[test]
    fn portable_codec_round_trip_and_explicit_little_endian_layout() {
        let sender = peer(0x0102_0304);
        let target = peer(5);
        let bytes = codec::encode(&sender, &target, "业务", &[0, 255, 1]).unwrap();
        assert_eq!(&bytes[..8], b"AEPD\x01\0\0\0");
        assert_eq!(&bytes[8..16], &[4, 3, 2, 1, 0, 0, 0, 0]);
        assert_eq!(&bytes[16..20], &[4, 3, 2, 1]);
        assert_eq!(&bytes[20..28], &[8, 7, 6, 5, 4, 3, 2, 1]);
        assert_eq!(&bytes[64..70], &[6, 0, 3, 0, 0, 0]);
        let frame = codec::decode(&bytes).unwrap();
        assert_eq!(frame.sender, sender);
        assert_eq!(frame.destination, target);
        assert_eq!(frame.module, "业务");
        assert_eq!(frame.payload, [0, 255, 1]);
    }

    #[test]
    fn portable_codec_enforces_byte_limits_and_accepts_empty_payload() {
        let sender = peer(1);
        let target = peer(2);
        let module = "é".repeat(128);
        let payload = vec![42; MAX_PEER_PAYLOAD];
        let bytes = codec::encode(&sender, &target, &module, &payload).unwrap();
        assert_eq!(bytes.len(), MAX_FRAME_BYTES);
        assert_eq!(codec::decode(&bytes).unwrap().payload, payload);
        for bad_module in [String::new(), "é".repeat(129)] {
            assert_eq!(
                codec::encode(&sender, &target, &bad_module, &[])
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::InvalidInput
            );
        }
        assert_eq!(
            codec::encode(&sender, &target, "m", &vec![0; MAX_PEER_PAYLOAD + 1])
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidInput
        );
        assert!(
            codec::decode(&codec::encode(&sender, &target, "m", &[]).unwrap())
                .unwrap()
                .payload
                .is_empty()
        );
    }

    #[test]
    fn portable_codec_rejects_bad_header_lengths_utf8_and_trailing_data() {
        let good = codec::encode(&peer(1), &peer(2), "m", b"payload").unwrap();
        let invalid = |bytes: &[u8]| {
            assert!(
                matches!(codec::decode(bytes), Err(error) if error.kind() == io::ErrorKind::InvalidData)
            );
        };
        for end in 0..good.len() {
            invalid(&good[..end]);
        }
        for (offset, value) in [
            (0, 0),
            (4, 2),
            (6, 1),
            (64, 0),
            (65, 2),
            (66, 0),
            (69, 255),
            (70, 255),
        ] {
            let mut bad = good.clone();
            bad[offset] = value;
            invalid(&bad);
        }
        let mut bad = good;
        bad.push(0);
        invalid(&bad);
        invalid(&vec![0; MAX_FRAME_BYTES + 1]);
    }

    #[test]
    fn public_peer_contract_is_send_and_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<PeerMessage>();
        fn accepts_transport(_: &dyn PeerTransport) {}
        let _ = accepts_transport;
    }
}
