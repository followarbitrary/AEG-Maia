//! One dedicated, ordered metadata stream per worker. Only a registration or
//! install needs a socket. Operation IDs and acknowledgments belong to the
//! registry. This sequence protects the transport, including one-use Winsock
//! records, independently in each direction of a connection.

use super::udp::Outgoing;
use crate::ipc::{MAX_FRAME_SIZE, Packet};
#[cfg(target_os = "linux")]
use crate::platform::Channel;
#[cfg(windows)]
use crate::platform::windows::{Channel, duplicate, import};
use socket2::{Protocol, SockRef, Type};
#[cfg(target_os = "linux")]
use std::os::fd::{AsRawFd, RawFd};
#[cfg(windows)]
use std::os::windows::io::{AsRawSocket, RawSocket};
use std::{borrow::Cow, collections::VecDeque, io, net::UdpSocket};

const GROUP: usize = 16;

const MAGIC: [u8; 4] = *b"MUDP";
const VERSION: u16 = 1;
const HEADER: usize = 20;
#[cfg(target_os = "linux")]
const SOCKET_BYTES: usize = 0;
#[cfg(windows)]
const SOCKET_BYTES: usize = size_of::<windows_sys::Win32::Networking::WinSock::WSAPROTOCOL_INFOW>();

struct Frame<'a> {
    sequence: u64,
    socket: bool,
    metadata: Cow<'a, [u8]>,
    #[cfg(windows)]
    record: Vec<u8>,
}

fn valid_length(len: usize, socket: bool) -> bool {
    len != 0 && len <= MAX_FRAME_SIZE - HEADER - usize::from(socket) * SOCKET_BYTES
}

impl Frame<'_> {
    fn append(&self, bytes: &mut Vec<u8>) -> io::Result<()> {
        let len = self.metadata.len();
        if !valid_length(len, self.socket) {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let extra = usize::from(self.socket) * SOCKET_BYTES;
        #[cfg(windows)]
        if self.record.len() != extra {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        bytes.reserve(HEADER + len + extra);
        bytes.extend_from_slice(&MAGIC);
        bytes.extend_from_slice(&VERSION.to_le_bytes());
        bytes.extend_from_slice(&u16::from(self.socket).to_le_bytes());
        bytes.extend_from_slice(&(len as u32).to_le_bytes());
        bytes.extend_from_slice(&self.sequence.to_le_bytes());
        bytes.extend_from_slice(&self.metadata);
        #[cfg(windows)]
        bytes.extend_from_slice(&self.record);
        Ok(())
    }
}

impl Packet for Frame<'_> {
    fn encode(&self) -> io::Result<Vec<u8>> {
        let mut bytes = Vec::new();
        self.append(&mut bytes)?;
        Ok(bytes)
    }
    fn decode(bytes: &[u8]) -> io::Result<Self> {
        if !(HEADER..=MAX_FRAME_SIZE).contains(&bytes.len())
            || bytes[..4] != MAGIC
            || bytes[4..6] != VERSION.to_le_bytes()
        {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let socket = match u16::from_le_bytes(bytes[6..8].try_into().unwrap()) {
            0 => false,
            1 => true,
            _ => return Err(io::ErrorKind::InvalidData.into()),
        };
        let len = u32::from_le_bytes(bytes[8..12].try_into().unwrap()) as usize;
        if !valid_length(len, socket)
            || bytes.len() != HEADER + len + usize::from(socket) * SOCKET_BYTES
        {
            return Err(io::ErrorKind::InvalidData.into());
        }
        Ok(Self {
            sequence: u64::from_le_bytes(bytes[12..20].try_into().unwrap()),
            socket,
            metadata: Cow::Owned(bytes[HEADER..HEADER + len].to_vec()),
            #[cfg(windows)]
            record: bytes[HEADER + len..].to_vec(),
        })
    }

    fn descriptor_count(&self) -> usize {
        usize::from(cfg!(target_os = "linux") && self.socket)
    }
}

// Each element has a complete ordered frame. The entire transport packet
// is validated (including the last element) before exposing its first FD.
struct Group(Vec<Frame<'static>>);
impl Packet for Group {
    fn encode(&self) -> io::Result<Vec<u8>> {
        let mut bytes = Vec::new();
        for f in &self.0 {
            f.append(&mut bytes)?;
        }
        Ok(bytes)
    }
    fn decode(mut bytes: &[u8]) -> io::Result<Self> {
        if bytes.is_empty() || bytes.len() > MAX_FRAME_SIZE {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let mut frames = Vec::new();
        while !bytes.is_empty() {
            if bytes.len() < HEADER || frames.len() >= GROUP {
                return Err(io::ErrorKind::InvalidData.into());
            }
            let len = u32::from_le_bytes(bytes[8..12].try_into().unwrap()) as usize;
            let socket = bytes[6] != 0;
            if !valid_length(len, socket) {
                return Err(io::ErrorKind::InvalidData.into());
            }
            let size = HEADER + len + usize::from(socket) * SOCKET_BYTES;
            let (frame, rest) = bytes
                .split_at_checked(size)
                .ok_or(io::ErrorKind::InvalidData)?;
            frames.push(Frame::decode(frame)?);
            bytes = rest;
        }
        Ok(Self(frames))
    }
    fn descriptor_count(&self) -> usize {
        self.0.iter().map(Packet::descriptor_count).sum()
    }
}

#[cfg(windows)]
struct Pending {
    bytes: Vec<u8>,
    // Keep the exact duplicated prefix across WouldBlock, even if more
    // operations were appended while waiting for space in the pipe.
    sources: Vec<Option<RawSocket>>,
}

type Received = (Vec<u8>, Option<UdpSocket>);

pub(super) struct UdpChannel {
    channel: Channel,
    sent: u64,
    received: u64,
    incoming: VecDeque<Received>,
    scratch: Vec<u8>,
    #[cfg(windows)]
    remote_pid: u32,
    #[cfg(windows)]
    verified: bool,
    #[cfg(windows)]
    pending: Option<Pending>,
}

impl UdpChannel {
    pub(super) fn new(channel: Channel, remote_pid: u32) -> Self {
        #[cfg(target_os = "linux")]
        let _ = remote_pid;
        Self {
            channel,
            sent: 0,
            received: 0,
            incoming: VecDeque::new(),
            scratch: Vec::new(),
            #[cfg(windows)]
            remote_pid,
            #[cfg(windows)]
            verified: false,
            #[cfg(windows)]
            pending: None,
        }
    }

    #[cfg(windows)]
    fn connected(&mut self) -> io::Result<bool> {
        if !self.verified {
            self.verified = self.channel.verify_registry_peer(self.remote_pid)?;
        }
        Ok(self.verified)
    }

    #[cfg(test)]
    fn send(&mut self, bytes: &[u8], socket: Option<&UdpSocket>) -> io::Result<()> {
        self.send_group(std::iter::once((bytes, socket)))
            .map(|_| ())
    }

    pub(super) fn send_prefix(
        &mut self,
        queue: &VecDeque<Outgoing>,
        limit: usize,
    ) -> io::Result<usize> {
        self.send_group(
            queue
                .iter()
                .take(limit.min(GROUP))
                .map(|(bytes, socket)| (bytes.as_slice(), socket.as_deref())),
        )
    }

    fn send_group<'a>(
        &mut self,
        entries: impl Iterator<Item = (&'a [u8], Option<&'a UdpSocket>)> + Clone,
    ) -> io::Result<usize> {
        #[cfg(windows)]
        {
            if !self.connected()? {
                return Err(io::ErrorKind::WouldBlock.into());
            }
            if let Some(p) = &self.pending {
                let mut rest = p.bytes.as_slice();
                let mut current = entries.clone();
                for &source in &p.sources {
                    let (meta, socket) = current.next().ok_or(io::ErrorKind::InvalidInput)?;
                    let len = u32::from_le_bytes(rest[8..12].try_into().unwrap()) as usize;
                    if source != socket.map(AsRawSocket::as_raw_socket)
                        || meta != &rest[HEADER..HEADER + len]
                    {
                        return Err(io::ErrorKind::InvalidInput.into());
                    }
                    rest = &rest[HEADER + len + usize::from(source.is_some()) * SOCKET_BYTES..];
                }
                self.channel.send_registry(&p.bytes)?;
                let n = p.sources.len();
                self.scratch = self.pending.take().unwrap().bytes;
                self.sent += n as u64;
                return Ok(n);
            }
        }
        let bytes = &mut self.scratch;
        bytes.clear();
        let mut n = 0;
        #[cfg(target_os = "linux")]
        let mut fds = [0; GROUP];
        #[cfg(target_os = "linux")]
        let mut nfds = 0;
        #[cfg(windows)]
        let mut sources = Vec::new();
        for (meta, socket) in entries.take(GROUP) {
            if !valid_length(meta.len(), socket.is_some()) {
                return Err(io::ErrorKind::InvalidInput.into());
            }
            if bytes.len() + HEADER + meta.len() + usize::from(socket.is_some()) * SOCKET_BYTES
                > MAX_FRAME_SIZE
            {
                break;
            }
            n += 1;
            let frame = Frame {
                sequence: self
                    .sent
                    .checked_add(n as u64)
                    .ok_or(io::ErrorKind::InvalidData)?,
                socket: socket.is_some(),
                metadata: Cow::Borrowed(meta),
                #[cfg(windows)]
                record: socket
                    .map(|s| duplicate(s, self.remote_pid))
                    .transpose()?
                    .unwrap_or_default(),
            };
            frame.append(bytes)?;
            #[cfg(target_os = "linux")]
            if let Some(s) = socket {
                fds[nfds] = s.as_raw_fd();
                nfds += 1;
            }
            #[cfg(windows)]
            sources.push(socket.map(AsRawSocket::as_raw_socket));
        }
        if n == 0 {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        #[cfg(target_os = "linux")]
        self.channel.send_registry(bytes, &fds[..nfds])?;
        #[cfg(windows)]
        {
            self.pending = Some(Pending {
                bytes: std::mem::take(bytes),
                sources,
            });
            self.channel
                .send_registry(&self.pending.as_ref().unwrap().bytes)?;
            self.scratch = self.pending.take().unwrap().bytes;
        }
        self.sent += n as u64;
        Ok(n)
    }

    pub(super) fn buffered(&self) -> bool {
        !self.incoming.is_empty()
    }

    /// Adopt all descriptors before decode. Sequence and size checks precede
    /// WSASocket. A failed import releases the entire unexposed group.
    pub(super) fn recv(&mut self) -> io::Result<Option<Received>> {
        if !self.incoming.is_empty() {
            return Ok(self.incoming.pop_front());
        }
        #[cfg(windows)]
        if !self.connected()? {
            return Ok(None);
        }
        #[cfg(target_os = "linux")]
        let Some((group, fds)) = self.channel.recv_registry::<Group>()? else {
            return Ok(None);
        };
        #[cfg(target_os = "linux")]
        let mut fds = fds.into_iter();
        #[cfg(windows)]
        let Some(group) = self.channel.recv::<Group>()?.map(|p| p.message) else {
            return Ok(None);
        };
        let mut through = self.received;
        for frame in &group.0 {
            through = through.checked_add(1).ok_or(io::ErrorKind::InvalidData)?;
            if through != frame.sequence {
                return Err(io::ErrorKind::InvalidData.into());
            }
        }
        for frame in group.0 {
            #[cfg(target_os = "linux")]
            let socket = frame
                .socket
                .then(|| UdpSocket::from(fds.next().expect("checked descriptor count")));
            #[cfg(windows)]
            let socket = match frame
                .socket
                .then(|| import(&frame.record).map(UdpSocket::from))
                .transpose()
            {
                Ok(socket) => socket,
                Err(e) => {
                    self.incoming.clear();
                    return Err(e);
                }
            };
            if let Some(s) = &socket {
                if let Err(e) = Self::check(s) {
                    self.incoming.clear();
                    return Err(e);
                }
            }
            self.incoming
                .push_back((frame.metadata.into_owned(), socket));
        }
        self.received = through;
        Ok(self.incoming.pop_front())
    }
    fn check(socket: &UdpSocket) -> io::Result<()> {
        let borrowed = SockRef::from(socket);
        if borrowed.r#type()? != Type::DGRAM
            || borrowed.protocol()? != Some(Protocol::UDP)
            || socket.peer_addr().is_err()
        {
            return Err(io::ErrorKind::InvalidData.into());
        }
        #[cfg(target_os = "linux")]
        if !borrowed.nonblocking()? {
            return Err(io::ErrorKind::InvalidData.into());
        }
        Ok(())
    }
}

#[cfg(target_os = "linux")]
impl AsRawFd for UdpChannel {
    fn as_raw_fd(&self) -> RawFd {
        self.channel.as_raw_fd()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(windows)]
    use crate::platform::windows::Namespace;

    fn pair() -> (UdpChannel, UdpChannel) {
        let pid = std::process::id();
        #[cfg(target_os = "linux")]
        let (a, b) = Channel::pair().unwrap();
        #[cfg(windows)]
        let (a, b) = {
            let token = Namespace::new().unwrap().0;
            let a = Channel::listen(&token).unwrap();
            (a, Channel::connect(&token, pid).unwrap())
        };
        (UdpChannel::new(a, pid), UdpChannel::new(b, pid))
    }

    fn upstream() -> UdpSocket {
        let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
        socket.connect("127.0.0.1:12345").unwrap();
        socket.set_nonblocking(true).unwrap();
        socket
    }

    #[test]
    fn transfers_connected_socket_and_returns_metadata_only_ack() {
        let (mut a, mut b) = pair();
        let socket = upstream();
        let local = socket.local_addr().unwrap();
        let peer = socket.peer_addr().unwrap();
        assert!(b.recv().unwrap().is_none());
        a.send(b"register", Some(&socket)).unwrap();
        let (msg, imported) = b.recv().unwrap().unwrap();
        assert_eq!(msg, b"register");
        let imported = imported.unwrap();
        drop(socket);
        assert_eq!(imported.local_addr().unwrap(), local);
        assert_eq!(imported.peer_addr().unwrap(), peer);
        #[cfg(target_os = "linux")]
        {
            // SAFETY: F_GETFD queries the owned descriptor without extra arguments.
            let flags = unsafe { libc::fcntl(imported.as_raw_fd(), libc::F_GETFD) };
            assert!(flags >= 0 && flags & libc::FD_CLOEXEC != 0);
        }
        b.send(b"ack", None).unwrap();
        let (msg, attachment) = a.recv().unwrap().unwrap();
        assert_eq!(msg, b"ack");
        assert!(attachment.is_none());
        drop(b);
        assert_eq!(a.recv().unwrap_err().kind(), io::ErrorKind::UnexpectedEof);
    }

    #[test]
    fn validates_envelope_and_rejects_replayed_sequence() {
        let (mut a, mut b) = pair();
        let packet = Frame {
            sequence: 1,
            socket: false,
            metadata: Cow::Borrowed(b"query"),
            #[cfg(windows)]
            record: Vec::new(),
        };
        let bytes = packet.encode().unwrap();
        for size in 0..bytes.len() {
            assert!(Frame::decode(&bytes[..size]).is_err());
        }
        for (offset, value) in [(0, 0), (4, 2), (6, 2), (8, 0), (11, 255)] {
            let mut bad = bytes.clone();
            bad[offset] = value;
            assert!(Frame::decode(&bad).is_err());
        }
        let mut bad = bytes;
        bad.push(0);
        assert!(Frame::decode(&bad).is_err());
        assert!(a.send(&[], None).is_err());
        assert!(a.send(&vec![0; MAX_FRAME_SIZE - HEADER + 1], None).is_err());
        a.send(b"query", None).unwrap();
        assert!(b.recv().unwrap().is_some());
        a.channel.send(&packet, None).unwrap();
        assert_eq!(b.recv().unwrap_err().kind(), io::ErrorKind::InvalidData);
    }

    #[test]
    fn mixed_group_checks_all_sequences_before_exposing_any_fd() {
        let (mut a, mut b) = pair();
        let socket = upstream();
        let items: [(&[u8], Option<&UdpSocket>); 3] =
            [(b"a", Some(&socket)), (b"b", None), (b"c", Some(&socket))];
        assert_eq!(a.send_group(items.into_iter()).unwrap(), 3);
        assert!(b.recv().unwrap().unwrap().1.is_some());
        assert!(b.buffered());
        assert!(b.recv().unwrap().unwrap().1.is_none());
        assert!(b.recv().unwrap().unwrap().1.is_some());
        assert!(!b.buffered());
        let frame = |sequence| Frame {
            sequence,
            socket: false,
            metadata: Cow::Borrowed(b"probe"),
            #[cfg(windows)]
            record: Vec::new(),
        };
        let invalid = Group(vec![frame(4), frame(6)]);
        a.channel.send(&invalid, None).unwrap();
        assert_eq!(b.recv().unwrap_err().kind(), io::ErrorKind::InvalidData);
        assert!(!b.buffered());
        let mut packet = invalid.encode().unwrap();
        packet.pop();
        assert!(Group::decode(&packet).is_err());
        let too_many = Group((0..=GROUP).map(|n| frame(n as u64)).collect())
            .encode()
            .unwrap();
        assert!(Group::decode(&too_many).is_err());
    }

    #[test]
    fn backpressure_retries_a_single_socket_transfer() {
        let (mut a, mut b) = pair();
        let socket = upstream();
        let full = vec![1; MAX_FRAME_SIZE - HEADER];
        let message = vec![2; MAX_FRAME_SIZE - HEADER - SOCKET_BYTES];
        // Fill the pipe or seqpacket queue. The next full-size message cannot fit.
        a.send(&full, None).unwrap();
        #[cfg(target_os = "linux")]
        while let Ok(()) = a.send(&full, None) {}
        for _ in 0..3 {
            assert_eq!(
                a.send(&message, Some(&socket)).unwrap_err().kind(),
                io::ErrorKind::WouldBlock
            );
        }
        #[cfg(windows)]
        {
            let saved = a.pending.as_ref().unwrap().bytes.clone();
            assert_eq!(
                a.send(b"changed", Some(&socket)).unwrap_err().kind(),
                io::ErrorKind::InvalidInput
            );
            assert_eq!(a.pending.as_ref().unwrap().bytes, saved);
        }
        while let Some((metadata, handle)) = b.recv().unwrap() {
            assert_eq!(metadata, full);
            assert!(handle.is_none());
        }
        a.send(&message, Some(&socket)).unwrap();
        let (metadata, handle) = b.recv().unwrap().unwrap();
        assert_eq!(metadata, message);
        assert_eq!(
            handle.unwrap().local_addr().unwrap(),
            socket.local_addr().unwrap()
        );
        assert!(b.recv().unwrap().is_none());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn lifecycle_frames_cannot_inject_fds_into_registry() {
        use crate::ipc::ControlMessage;
        use std::{io::Read, os::unix::net::UnixStream};
        let (mut a, mut b) = pair();
        let (tx, mut rx) = UnixStream::pair().unwrap();
        rx.set_nonblocking(true).unwrap();
        a.channel
            .send(&ControlMessage::ReopenLog(0), Some(tx.as_raw_fd()))
            .unwrap();
        drop(tx);
        assert_eq!(b.recv().unwrap_err().kind(), io::ErrorKind::InvalidData);
        assert_eq!(rx.read(&mut [0]).unwrap(), 0, "leaked an unexpected FD");
        a.send(b"registry", None).unwrap();
        assert_eq!(b.recv().unwrap().unwrap().0, b"registry");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn rejects_unconnected_or_blocking_udp_and_closes_wrong_descriptor() {
        use std::{io::Read, os::unix::net::UnixStream};
        let (mut a, mut b) = pair();
        let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
        socket.set_nonblocking(true).unwrap();
        a.send(b"unconnected", Some(&socket)).unwrap();
        assert_eq!(b.recv().unwrap_err().kind(), io::ErrorKind::InvalidData);
        socket.connect("127.0.0.1:12345").unwrap();
        socket.set_nonblocking(false).unwrap();
        a.send(b"blocking", Some(&socket)).unwrap();
        assert_eq!(b.recv().unwrap_err().kind(), io::ErrorKind::InvalidData);
        let (tx, mut rx) = UnixStream::pair().unwrap();
        rx.set_nonblocking(true).unwrap();
        let bad = Frame {
            sequence: 3,
            socket: true,
            metadata: Cow::Borrowed(b"wrong type"),
        };
        a.channel.send(&bad, Some(tx.as_raw_fd())).unwrap();
        drop(tx);
        assert_eq!(b.recv().unwrap_err().kind(), io::ErrorKind::InvalidData);
        assert_eq!(rx.read(&mut [0]).unwrap(), 0, "leaked an installed FD");
    }

    #[cfg(windows)]
    #[test]
    fn verifies_pid_on_both_ends_before_duplication() {
        let pid = std::process::id();
        let token = Namespace::new().unwrap().0;
        let mut server = UdpChannel::new(Channel::listen(&token).unwrap(), pid + 1);
        let socket = upstream();
        assert!(server.recv().unwrap().is_none());
        assert_eq!(
            server.send(b"id", Some(&socket)).unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        assert!(server.pending.is_none());
        let mut client = UdpChannel::new(Channel::connect(&token, pid).unwrap(), pid + 1);
        for channel in [&mut server, &mut client] {
            assert_eq!(
                channel.send(b"id", Some(&socket)).unwrap_err().kind(),
                io::ErrorKind::PermissionDenied
            );
            assert!(channel.pending.is_none());
        }
    }
}
