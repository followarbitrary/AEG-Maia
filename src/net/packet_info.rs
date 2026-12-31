//! Linux UDP batching and destination/source selection for wildcard sockets.
//! Concrete binds need no ancillary data, including on batched receives.

use super::datagram::{RECEIVE_BATCH, Received};
use socket2::{Domain, Protocol, SockAddr, SockAddrStorage, Socket, Type};
use std::io;
use std::net::{IpAddr, SocketAddr, UdpSocket};
use std::os::fd::AsRawFd;
use std::ptr;

pub(crate) fn bind_udp_listener(address: SocketAddr) -> io::Result<UdpSocket> {
    bind_socket(address, false)
}

/// Bind the first member exclusively. A second Maia master must not
/// accidentally join an existing group, even when it has the same UID.
/// A listener's group is never resized while any generation holds it.
pub(crate) fn bind_udp_group(address: SocketAddr, queues: usize) -> io::Result<Vec<UdpSocket>> {
    let first = bind_udp_listener(address)?;
    if queues == 1 {
        return Ok(vec![first]);
    }
    reuse_port(first.as_raw_fd())?;
    let address = first.local_addr()?;
    let mut group = vec![first];
    for _ in 1..queues {
        group.push(bind_socket(address, true)?);
    }
    Ok(group)
}

fn reuse_port(fd: std::os::fd::RawFd) -> io::Result<()> {
    let on: libc::c_int = 1;
    // SAFETY: the caller holds this socket and 'on' lives through setsockopt.
    if unsafe {
        libc::setsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_REUSEPORT,
            ptr::from_ref(&on).cast(),
            size_of_val(&on) as _,
        )
    } < 0
    {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

fn bind_socket(address: SocketAddr, join: bool) -> io::Result<UdpSocket> {
    let socket = Socket::new(
        Domain::for_address(address),
        Type::DGRAM,
        Some(Protocol::UDP),
    )?;
    if join {
        reuse_port(socket.as_raw_fd())?;
    }
    if address.is_ipv6() {
        socket.set_only_v6(true)?;
    }
    if address.ip().is_unspecified() {
        let (level, option) = if address.is_ipv4() {
            (libc::IPPROTO_IP, libc::IP_PKTINFO)
        } else {
            (libc::IPPROTO_IPV6, libc::IPV6_RECVPKTINFO)
        };
        let on: libc::c_int = 1;
        // SAFETY: socket is live, with a correctly sized integer option.
        if unsafe {
            libc::setsockopt(
                socket.as_raw_fd(),
                level,
                option,
                ptr::from_ref(&on).cast(),
                size_of_val(&on) as _,
            )
        } < 0
        {
            return Err(io::Error::last_os_error());
        }
    }
    socket.set_nonblocking(true)?;
    socket.bind(&address.into())?;
    Ok(socket.into())
}

// Only packet information is enabled. IPv6 needs the larger control buffer;
// usize provides the alignment required by cmsghdr on Linux.
const V4: u32 = size_of::<libc::in_pktinfo>() as u32;
const V6: u32 = size_of::<libc::in6_pktinfo>() as u32;
// SAFETY: both packet-information sizes fit in the CMSG length type.
const WORDS: usize = (unsafe { libc::CMSG_SPACE(V6) } as usize).div_ceil(size_of::<usize>());

// Address storage is reused with each payload. Only the per-call iovecs
// and message headers contain pointers, so a batch can move between reads.
pub(super) struct AddressBuffers {
    peer: Option<SockAddrStorage>,
    control: [usize; WORDS],
}

impl Default for AddressBuffers {
    fn default() -> Self {
        Self {
            peer: Some(SockAddrStorage::zeroed()),
            control: [0; WORDS],
        }
    }
}

pub(crate) fn receive(
    socket: &UdpSocket,
    buffer: &mut [u8],
) -> io::Result<(usize, SocketAddr, Option<IpAddr>)> {
    let (len, peer, destination) = receive_info(socket, buffer)?;
    Ok((len, peer, destination.map(|(ip, _)| ip)))
}

pub(crate) fn receive_local(
    socket: &UdpSocket,
    buffer: &mut [u8],
    bound: SocketAddr,
) -> io::Result<(usize, SocketAddr, SocketAddr)> {
    if !bound.ip().is_unspecified() {
        let (len, peer) = socket.recv_from(buffer)?;
        return Ok((len, peer, bound));
    }
    let (len, peer, destination) = receive_info(socket, buffer)?;
    let (ip, scope) = destination.ok_or(io::ErrorKind::InvalidData)?;
    let mut local = SocketAddr::new(ip, bound.port());
    if let SocketAddr::V6(v6) = &mut local {
        v6.set_scope_id(scope);
    }
    Ok((len, peer, local))
}

type ReceivedInfo = (usize, SocketAddr, Option<(IpAddr, u32)>);

fn receive_info(socket: &UdpSocket, buffer: &mut [u8]) -> io::Result<ReceivedInfo> {
    let mut iov = libc::iovec {
        iov_base: buffer.as_mut_ptr().cast(),
        iov_len: buffer.len(),
    };
    let mut control = [0usize; WORDS];
    let mut peer = SockAddrStorage::zeroed();
    // SAFETY: zero is valid for msghdr; all socket output storage is writable
    // and remains live through recvmsg. Only inspect on success.
    let mut message: libc::msghdr = unsafe { std::mem::zeroed() };
    message.msg_name = ptr::from_mut(&mut peer).cast();
    message.msg_namelen = peer.size_of();
    message.msg_iov = ptr::from_mut(&mut iov);
    message.msg_iovlen = 1;
    message.msg_control = control.as_mut_ptr().cast();
    message.msg_controllen = size_of_val(&control) as _;
    let len = unsafe { libc::recvmsg(socket.as_raw_fd(), &mut message, libc::MSG_DONTWAIT) };
    if len < 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: recvmsg filled the peer address and length on an IP socket.
    let peer = unsafe { SockAddr::new(peer, message.msg_namelen) }
        .as_socket()
        .ok_or(io::ErrorKind::InvalidData)?;
    // SAFETY: The aligned control buffer populated by recvmsg is still live.
    Ok((len as usize, peer, unsafe { destination(&message) }))
}

/// One nonblocking receive. All pointers are local to this call, and
/// wildcard sockets have a separate packet-info buffer for each datagram.
pub(super) fn receive_many<const N: usize>(
    socket: &UdpSocket,
    local: IpAddr,
    slots: &mut [Received<N>],
) -> io::Result<usize> {
    let count = slots.len().min(RECEIVE_BATCH);
    let wildcard = local.is_unspecified();
    // SAFETY: Zeroed Linux mmsghdr and iovec fields are integers and null
    // pointers. Each used entry is wired to independent storage below.
    let mut messages: [libc::mmsghdr; RECEIVE_BATCH] = unsafe { std::mem::zeroed() };
    let mut iov: [libc::iovec; RECEIVE_BATCH] = unsafe { std::mem::zeroed() };
    for i in 0..count {
        let slot = &mut slots[i];
        iov[i].iov_base = slot.bytes.as_mut_ptr().cast();
        iov[i].iov_len = N;
        let msg = &mut messages[i].msg_hdr;
        let peer = slot.info.peer.as_mut().unwrap();
        msg.msg_namelen = peer.size_of();
        msg.msg_name = ptr::from_mut(peer).cast();
        msg.msg_iov = ptr::from_mut(&mut iov[i]);
        msg.msg_iovlen = 1;
        if wildcard {
            msg.msg_controllen = size_of_val(&slot.info.control) as _;
            msg.msg_control = slot.info.control.as_mut_ptr().cast();
        }
    }
    // SAFETY: The initialized prefix contains count entries and all pointed-to
    // storage remains valid until recvmmsg returns. No timeout is requested.
    let n = unsafe {
        libc::recvmmsg(
            socket.as_raw_fd(),
            messages.as_mut_ptr(),
            count as _,
            libc::MSG_DONTWAIT as _,
            ptr::null_mut(),
        )
    };
    if n < 0 {
        return Err(io::Error::last_os_error());
    }
    if n == 0 {
        return Err(io::ErrorKind::WouldBlock.into());
    }
    for i in 0..n as usize {
        let msg = &messages[i].msg_hdr;
        let destination = if wildcard {
            // SAFETY: The aligned ancillary storage is live for this call.
            unsafe { destination(msg) }.map(|(ip, _)| ip)
        } else {
            Some(local)
        };
        let slot = &mut slots[i];
        // SAFETY: This successful UDP receive filled the address and length.
        // SockAddr consumes the storage, so return it before propagating errors.
        let peer = unsafe { SockAddr::new(slot.info.peer.take().unwrap(), msg.msg_namelen) };
        let address = peer.as_socket();
        slot.info.peer = Some(peer.as_storage());
        slot.peer = address.ok_or(io::ErrorKind::InvalidData)?;
        slot.local = destination;
        slot.len = if msg.msg_flags & libc::MSG_TRUNC != 0 {
            N
        } else {
            messages[i].msg_len as usize
        };
    }
    Ok(n as usize)
}

// SAFETY: The caller must supply a live, aligned control buffer populated
// by the kernel. Validate the tag and length before reading packet info.
#[allow(clippy::unnecessary_cast)] // cmsg_len is u32 on musl and usize on glibc.
unsafe fn destination(message: &libc::msghdr) -> Option<(IpAddr, u32)> {
    unsafe {
        let cmsg = libc::CMSG_FIRSTHDR(message);
        if cmsg.is_null() || message.msg_flags & libc::MSG_CTRUNC != 0 {
            None
        } else {
            match ((*cmsg).cmsg_level, (*cmsg).cmsg_type) {
                (libc::IPPROTO_IP, libc::IP_PKTINFO)
                    if (*cmsg).cmsg_len as usize == libc::CMSG_LEN(V4) as usize =>
                {
                    let info =
                        ptr::read_unaligned(libc::CMSG_DATA(cmsg).cast::<libc::in_pktinfo>());
                    Some((IpAddr::from(info.ipi_addr.s_addr.to_ne_bytes()), 0))
                }
                (libc::IPPROTO_IPV6, libc::IPV6_PKTINFO)
                    if (*cmsg).cmsg_len as usize == libc::CMSG_LEN(V6) as usize =>
                {
                    let info =
                        ptr::read_unaligned(libc::CMSG_DATA(cmsg).cast::<libc::in6_pktinfo>());
                    let ip = std::net::Ipv6Addr::from(info.ipi6_addr.s6_addr);
                    let scope = if ip.is_unicast_link_local() {
                        info.ipi6_ifindex
                    } else {
                        0
                    };
                    Some((ip.into(), scope))
                }
                _ => None,
            }
        }
    }
}

pub(crate) fn send(
    socket: &UdpSocket,
    buffer: &[u8],
    source: IpAddr,
    peer: SocketAddr,
) -> io::Result<usize> {
    send_local(socket, buffer, SocketAddr::new(source, 0), peer)
}

pub(crate) fn send_local(
    socket: &UdpSocket,
    buffer: &[u8],
    source: SocketAddr,
    peer: SocketAddr,
) -> io::Result<usize> {
    let mut iov = libc::iovec {
        iov_base: buffer.as_ptr().cast_mut().cast(),
        iov_len: buffer.len(),
    };
    let mut control = [0usize; WORDS];
    let peer = SockAddr::from(peer);
    // SAFETY: zero is valid for msghdr; sendmsg only reads the input buffers.
    let mut message: libc::msghdr = unsafe { std::mem::zeroed() };
    message.msg_name = peer.as_ptr().cast_mut().cast();
    message.msg_namelen = peer.len();
    message.msg_iov = ptr::from_mut(&mut iov);
    message.msg_iovlen = 1;
    message.msg_control = control.as_mut_ptr().cast();
    // SAFETY: control is aligned and holds at least CMSG_SPACE(size). The
    // IPv6 interface index is zero unless the caller supplied a scope.
    let sent = unsafe {
        let size = if source.is_ipv4() { V4 } else { V6 };
        message.msg_controllen = libc::CMSG_SPACE(size) as _;
        let cmsg = libc::CMSG_FIRSTHDR(&message);
        (*cmsg).cmsg_len = libc::CMSG_LEN(size) as _;
        match source {
            SocketAddr::V4(addr) => {
                (*cmsg).cmsg_level = libc::IPPROTO_IP;
                (*cmsg).cmsg_type = libc::IP_PKTINFO;
                let info = libc::CMSG_DATA(cmsg).cast::<libc::in_pktinfo>();
                (*info).ipi_spec_dst.s_addr = u32::from_ne_bytes(addr.ip().octets());
            }
            SocketAddr::V6(addr) => {
                (*cmsg).cmsg_level = libc::IPPROTO_IPV6;
                (*cmsg).cmsg_type = libc::IPV6_PKTINFO;
                let info = libc::CMSG_DATA(cmsg).cast::<libc::in6_pktinfo>();
                (*info).ipi6_addr.s6_addr = addr.ip().octets();
                (*info).ipi6_ifindex = addr.scope_id();
            }
        }
        libc::sendmsg(
            socket.as_raw_fd(),
            &message,
            libc::MSG_DONTWAIT | libc::MSG_NOSIGNAL,
        )
    };
    if sent < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(sent as usize)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wildcard_ipv6_keeps_the_interface_for_link_local_only() {
        let mut control = [0usize; WORDS];
        // SAFETY: a single aligned IPV6_PKTINFO control, valid for the loop.
        unsafe {
            let mut msg: libc::msghdr = std::mem::zeroed();
            msg.msg_control = control.as_mut_ptr().cast();
            msg.msg_controllen = libc::CMSG_SPACE(V6) as _;
            let header = libc::CMSG_FIRSTHDR(&msg);
            (*header).cmsg_level = libc::IPPROTO_IPV6;
            (*header).cmsg_type = libc::IPV6_PKTINFO;
            (*header).cmsg_len = libc::CMSG_LEN(V6) as _;
            let info = libc::CMSG_DATA(header).cast::<libc::in6_pktinfo>();
            (*info).ipi6_ifindex = 12;
            for (ip, scope) in [("fe80::1", 12), ("2001:db8::1", 0), ("::1", 0)] {
                let ip = ip.parse::<std::net::Ipv6Addr>().unwrap();
                (*info).ipi6_addr.s6_addr = ip.octets();
                assert_eq!(destination(&msg), Some((ip.into(), scope)));
            }
        }
    }

    #[test]
    fn quic_group_spreads_paths_and_rejects_a_second_master() {
        let group = bind_udp_group("0.0.0.0:0".parse().unwrap(), 2).unwrap();
        let address = group[0].local_addr().unwrap();
        assert_eq!(group[1].local_addr().unwrap(), address);
        assert_eq!(
            bind_udp_group(address, 2).unwrap_err().kind(),
            io::ErrorKind::AddrInUse
        );
        assert_eq!(
            bind_udp_listener(address).unwrap_err().kind(),
            io::ErrorKind::AddrInUse
        );
        let local = IpAddr::from([127, 0, 0, 2]);
        let destination = SocketAddr::new(local, address.port());
        let mut seen = [false; 2];
        for _ in 0..64 {
            let client = UdpSocket::bind("127.0.0.1:0").unwrap();
            client.send_to(b"one", destination).unwrap();
            client.send_to(b"two", destination).unwrap();
            let mut buffer = [0; 8];
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
            let mut owner = None;
            for payload in [b"one", b"two"] {
                let (index, (n, peer, ip)) = loop {
                    let packet =
                        group.iter().enumerate().find_map(|(index, socket)| {
                            match receive(socket, &mut buffer) {
                                Ok(packet) => Some((index, packet)),
                                Err(e) if e.kind() == io::ErrorKind::WouldBlock => None,
                                Err(e) => panic!("receive: {e}"),
                            }
                        });
                    if let Some(packet) = packet {
                        break packet;
                    }
                    assert!(std::time::Instant::now() < deadline);
                    std::thread::yield_now();
                };
                assert_eq!(&buffer[..n], payload);
                assert_eq!(peer, client.local_addr().unwrap());
                assert_eq!(ip, Some(local));
                assert_eq!(*owner.get_or_insert(index), index);
                seen[index] = true;
            }
            if seen == [true; 2] {
                return;
            }
        }
        panic!("only one reuseport member saw traffic");
    }
}
