//! Datagram capabilities. The master retains each address's UDP queues.
//! Workers receive only the queues assigned to their generation and slot.

use super::Connector;
use std::io;
use std::net::{IpAddr, SocketAddr, UdpSocket};
#[cfg(target_os = "linux")]
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

/// Nonblocking handle to a module's UDP listener on one worker. All clones
/// share receive ownership. No socket extraction, rebinding or DNS lookup.
#[derive(Debug, Clone)]
pub struct DatagramSocket(Arc<Datagram>);

// Reuse the payload storage across calls. A full slot may be truncated, so
// QUIC supplies one extra byte and ignores packets that fill the slot.
#[cfg(target_os = "linux")]
pub(super) const RECEIVE_BATCH: usize = 16;
#[cfg(not(target_os = "linux"))]
pub(super) const RECEIVE_BATCH: usize = 1;

pub(super) struct Received<const N: usize> {
    pub bytes: [u8; N],
    pub len: usize,
    pub peer: SocketAddr,
    pub local: Option<IpAddr>,
    #[cfg(target_os = "linux")]
    pub info: super::packet_info::AddressBuffers,
}

impl<const N: usize> Default for Received<N> {
    fn default() -> Self {
        Self {
            bytes: [0; N],
            len: 0,
            peer: ([0; 4], 0).into(),
            local: None,
            #[cfg(target_os = "linux")]
            info: Default::default(),
        }
    }
}

#[derive(Debug)]
struct Receiver {
    enabled: bool,
    #[cfg(windows)]
    binary_handoff: bool,
    // Retire the worker's socket after a binary handoff, even when unrelated
    // TCP connections outlive QUIC. Windows pins each active WSAPoll snapshot.
    #[cfg(not(windows))]
    socket: Option<UdpSocket>,
    #[cfg(windows)]
    socket: Option<Arc<UdpSocket>>,
}

#[derive(Debug)]
struct Datagram {
    #[cfg(target_os = "linux")]
    single_receive: AtomicBool,
    // A scheduling hint only. Ownership is always checked under the receiver lock.
    #[cfg(target_os = "linux")]
    readable: AtomicBool,
    #[cfg(windows)]
    packet_reader: super::packet_info::PacketReader,
    local_ip: IpAddr,
    // Serialize revocation with recv_from, even on module-created threads.
    // The old worker acknowledges handoff only after the final receive returns.
    receiver: Mutex<Receiver>,
    relay: std::sync::OnceLock<super::quic::Relay>,
}

impl DatagramSocket {
    pub(super) fn relay(&self) -> Option<&super::quic::Relay> {
        self.0.relay.get()
    }

    #[cfg(any(test, target_os = "linux", windows))]
    pub(super) fn install_relay(&self, relay: super::quic::Relay) {
        self.0.relay.set(relay).expect("single worker bootstrap");
    }

    #[cfg(any(test, target_os = "linux", windows))]
    fn set_receiving(
        &self,
        enabled: bool,
        #[cfg(windows)] binary_handoff: bool,
        #[cfg(target_os = "linux")] poller: &crate::platform::Poller,
        #[cfg(target_os = "linux")] token: u64,
    ) -> io::Result<()> {
        let mut receiver = self
            .0
            .receiver
            .lock()
            .map_err(|_| io::Error::other("UDP receiver poisoned"))?;
        #[cfg(windows)]
        {
            receiver.binary_handoff = binary_handoff;
        }
        if receiver.enabled != enabled {
            #[cfg(target_os = "linux")]
            {
                use std::os::fd::AsRawFd;
                poller.set_readable(self.socket(&receiver)?.as_raw_fd(), token, enabled)?;
                // Level-triggered epoll will publish any backlog on grant.
                // Never carry a previous owner's readiness into this epoch.
                self.0.readable.store(false, Ordering::Relaxed);
            }
            receiver.enabled = enabled;
        }
        Ok(())
    }

    #[cfg(windows)]
    pub(super) fn binary_handoff(&self) -> bool {
        self.0
            .receiver
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .binary_handoff
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.with_socket(UdpSocket::local_addr)
    }

    fn socket<'a>(&self, receiver: &'a Receiver) -> io::Result<&'a UdpSocket> {
        Ok(receiver
            .socket
            .as_ref()
            .ok_or(io::ErrorKind::NotConnected)?)
    }

    // Writes do not require read ownership, including during drain.
    // Serialize them with closing the last worker-local socket.
    fn with_socket<T>(&self, f: impl FnOnce(&UdpSocket) -> io::Result<T>) -> io::Result<T> {
        let receiver = self.0.receiver.lock().unwrap_or_else(|e| e.into_inner());
        f(self.socket(&receiver)?)
    }

    #[cfg(any(target_os = "linux", windows))]
    pub(super) fn close_drained_quic(
        &self,
        #[cfg(target_os = "linux")] poller: &crate::platform::Poller,
    ) -> io::Result<()> {
        let mut receiver = self.0.receiver.lock().unwrap_or_else(|e| e.into_inner());
        #[cfg(target_os = "linux")]
        if let Some(socket) = &receiver.socket {
            use std::os::fd::AsRawFd;
            // A removed address may still have EPOLLIN enabled. Closing a
            // duplicate alone leaves the watch alive while the master owns
            // the same open file description.
            poller.delete(socket.as_raw_fd())?;
        }
        receiver.enabled = false;
        receiver.socket.take();
        Ok(())
    }

    /// False before the generation owns its listeners and during handoff.
    /// A normal graceful shutdown retains ownership to drain existing flows.
    pub fn is_receiving(&self) -> bool {
        self.0
            .receiver
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .enabled
    }

    /// Called once by the owning QUIC endpoint. A reload can share this
    /// socket with the preceding generation until the receive handoff.
    pub(super) fn grow_receive_buffer(&self, requested: usize) -> io::Result<()> {
        let receiver = self.require_ownership()?;
        Self::grow_queue(self.socket(&receiver)?, requested)
    }

    fn grow_queue(udp: &UdpSocket, requested: usize) -> io::Result<()> {
        let socket = socket2::SockRef::from(udp);
        let current = socket.recv_buffer_size()?;
        if current >= requested {
            return Ok(());
        }
        #[cfg(target_os = "linux")]
        {
            // Linux silently clamps SO_RCVBUF and reports twice the
            // accepted request. An inherited socket may exceed today's
            // cap, so check the effective size on an unbound socket first.
            use socket2::{Domain, Protocol, Socket, Type};
            let probe = Socket::new(
                Domain::for_address(udp.local_addr()?),
                Type::DGRAM,
                Some(Protocol::UDP),
            )?;
            probe.set_recv_buffer_size(requested)?;
            if probe.recv_buffer_size()? <= current {
                return Ok(());
            }
        }
        socket.set_recv_buffer_size(requested)
    }

    /// Returns WouldBlock when idle or not the current receiving generation.
    pub fn recv_from(&self, buffer: &mut [u8]) -> io::Result<(usize, SocketAddr)> {
        let receiver = self.require_ownership()?;
        self.socket(&receiver)?.recv_from(buffer)
    }

    /// Include the local destination address for replies on wildcard listeners.
    /// The optional address is absent if the kernel omitted packet information.
    pub fn recv_from_local(
        &self,
        buffer: &mut [u8],
    ) -> io::Result<(usize, SocketAddr, Option<IpAddr>)> {
        let receiver = self.require_ownership()?;
        let socket = self.socket(&receiver)?;
        #[cfg(windows)]
        if self.0.local_ip.is_unspecified() {
            return self.0.packet_reader.receive(socket, buffer);
        }
        #[cfg(target_os = "linux")]
        if self.0.local_ip.is_unspecified() {
            return super::packet_info::receive(socket, buffer);
        }
        let (len, peer) = socket.recv_from(buffer)?;
        Ok((
            len,
            peer,
            (!self.0.local_ip.is_unspecified()).then_some(self.0.local_ip),
        ))
    }

    #[cfg(target_os = "linux")]
    pub(super) fn readable(&self) -> bool {
        self.0.readable.load(Ordering::Relaxed)
    }

    #[cfg(target_os = "linux")]
    pub(super) fn take_readable(&self) -> bool {
        // Avoid a write to each idle queue on every unrelated wakeup.
        self.readable() && self.0.readable.swap(false, Ordering::Relaxed)
    }

    #[cfg(target_os = "linux")]
    pub(super) fn can_batch(&self) -> bool {
        !self.0.single_receive.load(Ordering::Relaxed)
    }

    pub(super) fn recv_batch<const N: usize>(
        &self,
        slots: &mut [Received<N>],
    ) -> io::Result<usize> {
        #[cfg(target_os = "linux")]
        if slots.len() > 1 && self.can_batch() {
            let receiver = self.require_ownership()?;
            match super::packet_info::receive_many(self.socket(&receiver)?, self.0.local_ip, slots)
            {
                // Some kernels or syscall filters only allow ordinary reads.
                Err(e) if matches!(e.raw_os_error(), Some(libc::ENOSYS | libc::EPERM)) => {
                    self.0.single_receive.store(true, Ordering::Relaxed);
                }
                result => return result,
            }
        }
        let slot = slots.first_mut().ok_or(io::ErrorKind::InvalidInput)?;
        (slot.len, slot.peer, slot.local) = self.recv_from_local(&mut slot.bytes)?;
        Ok(1)
    }

    fn require_ownership(&self) -> io::Result<std::sync::MutexGuard<'_, Receiver>> {
        let receiver = self.0.receiver.lock().unwrap_or_else(|p| p.into_inner());
        if !receiver.enabled {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        Ok(receiver)
    }

    /// Replies, including final shutdown packets, can be sent after handoff.
    pub fn send_to(&self, buffer: &[u8], address: SocketAddr) -> io::Result<usize> {
        self.with_socket(|socket| socket.send_to(buffer, address))
    }

    /// On a wildcard listener, reply from the destination IP returned by
    /// [`Self::recv_from_local`]. None lets the kernel select the source.
    pub fn send_from_to(
        &self,
        buffer: &[u8],
        source: Option<IpAddr>,
        peer: SocketAddr,
    ) -> io::Result<usize> {
        let Some(ip) = source.filter(|ip| *ip != self.0.local_ip) else {
            return self.send_to(buffer, peer);
        };
        if !self.0.local_ip.is_unspecified()
            || ip.is_ipv4() != peer.is_ipv4()
            || ip.is_ipv4() != self.0.local_ip.is_ipv4()
        {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        #[cfg(windows)]
        return self.with_socket(|socket| self.0.packet_reader.send(socket, buffer, ip, peer));
        #[cfg(target_os = "linux")]
        return self.with_socket(|socket| super::packet_info::send(socket, buffer, ip, peer));
        #[cfg(not(any(target_os = "linux", windows)))]
        Err(io::ErrorKind::Unsupported.into())
    }
}

impl Connector {
    /// Look up a plain UDP listener by module and local name. Returns None
    /// for listeners assigned to another worker and for core-managed sockets.
    /// This returns only the first local queue. For a plain group, use
    /// [Self::udp_listeners] to include every receive queue.
    pub fn udp_listener(&self, module: &str, name: &str) -> Option<DatagramSocket> {
        self.udp_listeners(module, name).next()
    }

    /// All receive queues assigned to this worker for one declared UDP
    /// listener. A shrink can place several plain or QUIC queues on the same
    /// worker. Poll each in bounded turns, in particular after a reload.
    pub fn udp_listeners(&self, module: &str, name: &str) -> impl Iterator<Item = DatagramSocket> {
        self.udp
            .iter()
            .filter(move |(binding, _)| binding.module == module && binding.name == name)
            .map(|(_, socket)| socket.clone())
    }

    #[cfg(any(test, target_os = "linux", windows))]
    pub(crate) fn with_udp_listeners(
        mut self,
        sockets: Vec<(super::ListenerBinding, UdpSocket)>,
    ) -> Self {
        self.udp = sockets
            .into_iter()
            .map(|(binding, socket)| {
                let local_ip = binding.address.ip();
                (
                    binding,
                    DatagramSocket(Arc::new(Datagram {
                        #[cfg(target_os = "linux")]
                        single_receive: AtomicBool::new(false),
                        #[cfg(target_os = "linux")]
                        readable: AtomicBool::new(false),
                        #[cfg(windows)]
                        packet_reader: Default::default(),
                        local_ip,
                        receiver: Mutex::new(Receiver {
                            enabled: false,
                            #[cfg(windows)]
                            binary_handoff: false,
                            #[cfg(not(windows))]
                            socket: Some(socket),
                            #[cfg(windows)]
                            socket: Some(Arc::new(socket)),
                        }),
                        relay: Default::default(),
                    })),
                )
            })
            .collect();
        self
    }

    // Revoke selected reads before acknowledging handoff. Non-QUIC modules
    // keep their original revoke-on-reload behavior on removed addresses.
    #[cfg(any(target_os = "linux", windows))]
    pub(crate) fn release_udp(
        &self,
        indices: &[usize],
        #[cfg(target_os = "linux")] poller: &crate::platform::Poller,
        #[cfg(target_os = "linux")] token: u64,
    ) -> io::Result<()> {
        if indices.last().is_some_and(|i| *i >= self.udp.len()) {
            return Err(io::ErrorKind::InvalidData.into());
        }
        // An upgrade revokes every index with an acknowledgement.
        // A complete local reload uses UdpOwnership(false) instead.
        #[cfg(windows)]
        let handoff = indices.len() == self.udp.len();
        for (index, (_, socket)) in self.udp.iter().enumerate() {
            if socket.relay().is_some_and(|relay| relay.in_use())
                && indices.binary_search(&index).is_err()
            {
                continue;
            }
            socket.set_receiving(
                false,
                #[cfg(windows)]
                handoff,
                #[cfg(target_os = "linux")]
                poller,
                #[cfg(target_os = "linux")]
                {
                    token + index as u64
                },
            )?;
        }
        Ok(())
    }

    // Grants are additive. During a graceful stop racing with reload,
    // only restart reads needed for forwarding to older QUIC connections.
    #[cfg(any(test, target_os = "linux", windows))]
    pub(crate) fn grant_udp(
        &self,
        indices: Option<&[usize]>,
        relay_only: bool,
        #[cfg(target_os = "linux")] poller: &crate::platform::Poller,
        #[cfg(target_os = "linux")] token: u64,
    ) -> io::Result<()> {
        if indices
            .and_then(|set| set.last())
            .is_some_and(|i| *i >= self.udp.len())
        {
            return Err(io::ErrorKind::InvalidData.into());
        }
        for (index, (_, socket)) in self.udp.iter().enumerate() {
            if indices.is_some_and(|set| set.binary_search(&index).is_err()) {
                continue;
            }
            if !relay_only
                || socket
                    .relay()
                    .is_some_and(|relay| relay.in_use() && relay.serves_previous())
            {
                socket.set_receiving(
                    true,
                    #[cfg(windows)]
                    false,
                    #[cfg(target_os = "linux")]
                    poller,
                    #[cfg(target_os = "linux")]
                    {
                        token + index as u64
                    },
                )?;
            }
        }
        Ok(())
    }

    // The socket queue is shared. Grow it at activation, before even a
    // previous binary with a small receive buffer pauses its last reader.
    #[cfg(windows)]
    pub(crate) fn prepare_windows_udp(&self) {
        for (_, handle) in self.udp.iter() {
            let _ = handle.with_socket(|udp| DatagramSocket::grow_queue(udp, 2 << 20));
        }
    }

    #[cfg(windows)]
    pub(crate) fn set_windows_udp_ownership(&self, enabled: bool) -> io::Result<()> {
        for (_, handle) in self.udp.iter() {
            handle.set_receiving(enabled, false)?;
        }
        Ok(())
    }

    #[cfg(windows)]
    pub(super) fn windows_udp_receivers(&self) -> impl Iterator<Item = (Arc<UdpSocket>, bool)> {
        self.udp.iter().filter_map(|(_, handle)| {
            let receiver = handle.0.receiver.lock().unwrap_or_else(|e| e.into_inner());
            if !receiver.enabled {
                return None;
            }
            let socket = receiver.socket.clone()?;
            drop(receiver);
            let follower = handle.relay().is_some_and(|r| !r.reads_shared_queue());
            Some((socket, follower))
        })
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn register_udp(
        &self,
        poller: &crate::platform::Poller,
        token: u64,
    ) -> io::Result<()> {
        use std::os::fd::AsRawFd;
        for (index, (_, handle)) in self.udp.iter().enumerate() {
            handle.with_socket(|socket| {
                poller.add_inactive(socket.as_raw_fd(), token + index as u64)
            })?;
        }
        Ok(())
    }

    // Epoll and QUIC can each stop at a different batch boundary. Preserve
    // events for queues we haven't visited yet, even across partial waits.
    #[cfg(target_os = "linux")]
    pub(crate) fn udp_readiness(&self, base: u64, tokens: &[u64]) {
        if self.udp.is_empty() {
            return;
        }
        for &token in tokens {
            if let Some(index) = token
                .checked_sub(base)
                .and_then(|n| usize::try_from(n).ok())
            {
                if let Some((_, socket)) = self.udp.get(index) {
                    socket.0.readable.store(true, Ordering::Relaxed);
                }
            }
        }
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn set_udp_ownership(
        &self,
        enabled: bool,
        poller: &crate::platform::Poller,
        token: u64,
    ) -> io::Result<()> {
        for (index, (_, handle)) in self.udp.iter().enumerate() {
            handle.set_receiving(enabled, poller, token + index as u64)?;
        }
        Ok(())
    }
}

#[cfg(all(test, any(target_os = "linux", windows)))]
mod tests {
    use super::*;
    use crate::net::ListenerBinding;
    #[cfg(target_os = "linux")]
    use crate::platform::Poller;

    #[cfg(windows)]
    #[test]
    fn activation_grows_shared_udp_queue_before_handoff_without_reading_or_shrinking() {
        for size in [8192, 4 << 20] {
            let original = crate::net::bind_udp_listener("127.0.0.1:0".parse().unwrap()).unwrap();
            socket2::SockRef::from(&original)
                .set_recv_buffer_size(size)
                .unwrap();
            let binding = ListenerBinding {
                module: "echo".into(),
                name: "listener".into(),
                address: original.local_addr().unwrap(),
            };
            let connector =
                Connector::new().with_udp_listeners(vec![(binding, original.try_clone().unwrap())]);
            let handle = connector.udp_listener("echo", "listener").unwrap();
            connector.prepare_windows_udp();
            assert!(!handle.is_receiving());
            // Existing Winsock handles can cache the original option. Read
            // the value inherited by a fresh duplicate, as the next worker will.
            let next = original.try_clone().unwrap();
            assert_eq!(
                socket2::SockRef::from(&next).recv_buffer_size().unwrap(),
                size.max(2 << 20)
            );
        }
    }

    #[cfg(windows)]
    #[test]
    fn binary_handoff_is_cleared_on_rollback_and_not_set_on_local_reload() {
        let socket = crate::net::bind_udp_listener("127.0.0.1:0".parse().unwrap()).unwrap();
        let binding = ListenerBinding {
            module: "echo".into(),
            name: "listener".into(),
            address: socket.local_addr().unwrap(),
        };
        let connector = Connector::new().with_udp_listeners(vec![(binding, socket)]);
        let handle = connector.udp_listener("echo", "listener").unwrap();
        connector.set_windows_udp_ownership(true).unwrap();
        connector.release_udp(&[0]).unwrap();
        assert!(handle.binary_handoff() && !handle.is_receiving());
        connector.set_windows_udp_ownership(true).unwrap();
        assert!(!handle.binary_handoff() && handle.is_receiving());
        connector.set_windows_udp_ownership(false).unwrap();
        assert!(!handle.binary_handoff() && !handle.is_receiving());
    }

    #[test]
    fn wildcard_udp_replies_use_the_incoming_destination_ip() {
        for (wildcard, source, destination) in [
            ("0.0.0.0:0", "127.0.0.1:0", "127.0.0.2"),
            #[cfg(windows)]
            ("0.0.0.0:0", "127.0.0.1:0", "127.0.0.1"),
            ("[::]:0", "[::1]:0", "::1"),
        ] {
            let client = match UdpSocket::bind(source) {
                Ok(client) => client,
                Err(e)
                    if source.starts_with('[')
                        && (e.kind() == io::ErrorKind::AddrNotAvailable
                            || e.kind() == io::ErrorKind::Unsupported
                            || e.raw_os_error() == Some(address_family_unsupported())) =>
                {
                    continue;
                }
                Err(e) => panic!("bind {source}: {e}"),
            };
            client
                .set_read_timeout(Some(std::time::Duration::from_secs(2)))
                .unwrap();
            let socket = crate::net::bind_udp_listener(wildcard.parse().unwrap()).unwrap();
            let address = socket.local_addr().unwrap();
            let binding = ListenerBinding {
                module: "demo".into(),
                name: "one".into(),
                address,
            };
            let connector = Connector::new().with_udp_listeners(vec![(binding, socket)]);
            let handle = connector.udp_listener("demo", "one").unwrap();
            #[cfg(target_os = "linux")]
            let mut poller = {
                let poller = Poller::new().unwrap();
                connector.register_udp(&poller, 42).unwrap();
                connector.set_udp_ownership(true, &poller, 42).unwrap();
                poller
            };
            #[cfg(windows)]
            connector.set_windows_udp_ownership(true).unwrap();
            let destination = SocketAddr::new(destination.parse().unwrap(), address.port());
            client.send_to(b"ping", destination).unwrap();
            #[cfg(target_os = "linux")]
            assert_eq!(poller.wait(1000).unwrap(), [42]);
            #[cfg(windows)]
            connector.wait_windows(&[], 1000).unwrap();
            let mut buffer = [0; 8];
            let (len, peer, local) = handle.recv_from_local(&mut buffer).unwrap();
            assert_eq!(&buffer[..len], b"ping");
            assert_eq!(peer, client.local_addr().unwrap());
            assert_eq!(local, Some(destination.ip()));
            assert_eq!(handle.send_from_to(b"pong", local, peer).unwrap(), 4);
            assert_eq!(client.recv_from(&mut buffer).unwrap(), (4, destination));
            assert_eq!(&buffer[..4], b"pong");

            #[cfg(target_os = "linux")]
            {
                let mut batch = [Received::<8>::default(), Received::default()];
                for force_single in [false, true] {
                    if force_single {
                        handle.0.single_receive.store(true, Ordering::Relaxed);
                    }
                    client.send_to(b"one", destination).unwrap();
                    client.send_to(b"two", destination).unwrap();
                    let count = handle.recv_batch(&mut batch).unwrap();
                    if !handle.can_batch() {
                        assert_eq!(count, 1);
                        assert_eq!(handle.recv_batch(&mut batch[1..]).unwrap(), 1);
                    } else {
                        assert_eq!(count, 2);
                    }
                    for (slot, data) in batch.iter().zip([b"one", b"two"]) {
                        assert_eq!(&slot.bytes[..slot.len], data);
                        assert_eq!(slot.local, Some(destination.ip()));
                        assert_eq!(slot.peer, peer);
                    }
                }
            }
        }
    }

    fn address_family_unsupported() -> i32 {
        #[cfg(target_os = "linux")]
        return libc::EAFNOSUPPORT;
        #[cfg(windows)]
        return windows_sys::Win32::Networking::WinSock::WSAEAFNOSUPPORT;
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn udp_watch_registration_fails_before_reads_are_granted() {
        use std::os::fd::AsRawFd;
        let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
        socket.set_nonblocking(true).unwrap();
        let binding = ListenerBinding {
            module: "demo".into(),
            name: "one".into(),
            address: socket.local_addr().unwrap(),
        };
        let poller = Poller::new().unwrap();
        // Force EPOLL_CTL_ADD to fail without changing process-wide limits.
        poller.add(socket.as_raw_fd(), 1).unwrap();
        let connector = Connector::new().with_udp_listeners(vec![(binding, socket)]);
        let handle = connector.udp_listener("demo", "one").unwrap();
        let error = connector.register_udp(&poller, 42).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::AlreadyExists);
        assert!(!handle.is_receiving());
    }

    #[test]
    fn only_the_assigned_owner_can_read_and_wake_the_worker() {
        let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
        socket.set_nonblocking(true).unwrap();
        let address = socket.local_addr().unwrap();
        let binding = ListenerBinding {
            module: "demo".into(),
            name: "one".into(),
            address,
        };
        let connector = Connector::new().with_udp_listeners(vec![(binding, socket)]);
        assert!(connector.udp_listener("other", "one").is_none());
        assert!(connector.udp_listener("demo", "other").is_none());
        let handle = connector.clone().udp_listener("demo", "one").unwrap();
        assert_eq!(handle.local_addr().unwrap(), address);
        let client = UdpSocket::bind("127.0.0.1:0").unwrap();
        let peer = client.local_addr().unwrap();
        #[cfg(target_os = "linux")]
        let mut poller = {
            let poller = Poller::new().unwrap();
            connector.register_udp(&poller, 42).unwrap();
            poller
        };
        let mut buffer = [0; 8];
        for _ in 0..2 {
            client.send_to(b"ping", address).unwrap();
            assert!(!handle.is_receiving());
            assert_eq!(
                handle.recv_from(&mut buffer).unwrap_err().kind(),
                io::ErrorKind::WouldBlock
            );
            #[cfg(target_os = "linux")]
            {
                assert!(poller.wait(0).unwrap().is_empty());
                connector.set_udp_ownership(true, &poller, 42).unwrap();
                assert_eq!(poller.wait(1000).unwrap(), [42]);
            }
            #[cfg(windows)]
            {
                assert_eq!(connector.windows_udp_receivers().count(), 0);
                connector.set_windows_udp_ownership(true).unwrap();
                assert_eq!(connector.windows_udp_receivers().count(), 1);
                connector.wait_windows(&[], 1000).unwrap();
            }
            assert!(handle.is_receiving());
            assert_eq!(handle.recv_from(&mut buffer).unwrap(), (4, peer));
            assert_eq!(&buffer[..4], b"ping");
            assert_eq!(
                handle.recv_from(&mut buffer).unwrap_err().kind(),
                io::ErrorKind::WouldBlock
            );
            #[cfg(target_os = "linux")]
            connector.set_udp_ownership(false, &poller, 42).unwrap();
            #[cfg(windows)]
            connector.set_windows_udp_ownership(false).unwrap();
            assert_eq!(handle.send_to(b"close", peer).unwrap(), 5);
        }
    }
}
