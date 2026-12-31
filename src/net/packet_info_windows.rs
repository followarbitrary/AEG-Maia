//! Winsock destination and source addresses for wildcard UDP listeners.
//! WSARecvMsg is an extension of a particular provider. Resolve it on the
//! worker's own copy of the socket and retain it only for that socket.

use socket2::{Domain, Protocol, SockAddr, SockAddrStorage, Socket, Type};
use std::io;
use std::net::{IpAddr, SocketAddr, UdpSocket};
use std::os::windows::io::AsRawSocket;
use std::ptr;
use std::sync::OnceLock;
use windows_sys::Win32::Networking::WinSock::{
    CMSGHDR, IN_PKTINFO, IN6_PKTINFO, IP_PKTINFO, IPPROTO_IP, IPPROTO_IPV6, IPV6_PKTINFO,
    LPFN_WSARECVMSG, MSG_CTRUNC, MSG_TRUNC, SIO_GET_EXTENSION_FUNCTION_POINTER, WSABUF,
    WSAEMSGSIZE, WSAGetLastError, WSAID_WSARECVMSG, WSAIoctl, WSAMSG, WSASendMsg, setsockopt,
};

fn check(result: i32) -> io::Result<()> {
    if result == 0 {
        Ok(())
    } else {
        // SAFETY: get the calling thread's last Winsock error immediately.
        Err(io::Error::from_raw_os_error(unsafe { WSAGetLastError() }))
    }
}

pub(crate) fn bind_udp_listener(address: SocketAddr) -> io::Result<UdpSocket> {
    let socket = Socket::new(
        Domain::for_address(address),
        Type::DGRAM,
        Some(Protocol::UDP),
    )?;
    let enable = |level, option| {
        let on = 1u32;
        // SAFETY: all options used below take DWORDs on a live IP socket.
        check(unsafe {
            setsockopt(
                socket.as_raw_socket() as _,
                level,
                option,
                ptr::from_ref(&on).cast(),
                size_of_val(&on) as _,
            )
        })
    };
    crate::platform::windows::exclusive(&socket)?;
    if address.is_ipv6() {
        socket.set_only_v6(true)?;
    }
    if address.ip().is_unspecified() {
        if address.is_ipv4() {
            enable(IPPROTO_IP, IP_PKTINFO)?;
        } else {
            enable(IPPROTO_IPV6, IPV6_PKTINFO)?;
        }
    }
    socket.set_nonblocking(true)?;
    socket.bind(&address.into())?;
    Ok(socket.into())
}

// WSA_CMSG_LEN adds the naturally aligned header to the payload. WSA_CMSG_SPACE
// additionally rounds the payload up to the header alignment. Both IP structs
// start with the address in network order followed by the interface index.
const HEADER: usize = size_of::<CMSGHDR>();
const V4: usize = size_of::<IN_PKTINFO>();
const V6: usize = size_of::<IN6_PKTINFO>();
const fn padded(len: usize) -> usize {
    len.div_ceil(align_of::<CMSGHDR>()) * align_of::<CMSGHDR>()
}

#[derive(Default)]
#[repr(C)]
struct Control {
    header: CMSGHDR,
    data: [u8; padded(V6)],
}

impl Control {
    fn buffer(&mut self, payload: usize) -> WSABUF {
        WSABUF {
            buf: ptr::from_mut(self).cast(),
            len: (HEADER + padded(payload)) as _,
        }
    }
    fn destination(&self, msg: &WSAMSG) -> Option<IpAddr> {
        if msg.dwFlags & MSG_CTRUNC != 0 || (msg.Control.len as usize) < self.header.cmsg_len {
            return None;
        }
        match (
            self.header.cmsg_level,
            self.header.cmsg_type,
            self.header.cmsg_len,
        ) {
            (IPPROTO_IP, IP_PKTINFO, len) if len == HEADER + V4 => {
                Some(IpAddr::from(<[u8; 4]>::try_from(&self.data[..4]).ok()?))
            }
            (IPPROTO_IPV6, IPV6_PKTINFO, len) if len == HEADER + V6 => {
                Some(IpAddr::from(<[u8; 16]>::try_from(&self.data[..16]).ok()?))
            }
            _ => None,
        }
    }

    fn local(&self, msg: &WSAMSG, bound: SocketAddr) -> io::Result<(SocketAddr, u32)> {
        if !bound.ip().is_unspecified() {
            let interface = match bound {
                SocketAddr::V6(addr) => addr.scope_id(),
                _ => 0,
            };
            return Ok((bound, interface));
        }
        let ip = self
            .destination(msg)
            .filter(|ip| !ip.is_unspecified() && ip.is_ipv6() == bound.is_ipv6())
            .ok_or(io::ErrorKind::InvalidData)?;
        let mut local = SocketAddr::new(ip, bound.port());
        // Keep the receive interface in the descriptor, but do not split
        // ordinary global-destination sessions by the inbound interface.
        let offset = if ip.is_ipv4() { 4 } else { 16 };
        let interface = u32::from_ne_bytes(self.data[offset..offset + 4].try_into().unwrap());
        if let SocketAddr::V6(addr) = &mut local {
            if addr.ip().is_unicast_link_local() {
                if interface == 0 {
                    return Err(io::ErrorKind::InvalidData.into());
                }
                addr.set_scope_id(interface);
            }
        }
        Ok((local, interface))
    }
}

#[derive(Debug, Default)]
pub(crate) struct PacketReader {
    recv: OnceLock<LPFN_WSARECVMSG>,
}

impl PacketReader {
    pub(crate) fn receive(
        &self,
        socket: &UdpSocket,
        buffer: &mut [u8],
    ) -> io::Result<(usize, SocketAddr, Option<IpAddr>)> {
        self.recv_msg(socket, buffer, |control, msg| Ok(control.destination(msg)))
    }

    pub(crate) fn receive_local(
        &self,
        socket: &UdpSocket,
        buffer: &mut [u8],
        bound: SocketAddr,
    ) -> io::Result<(usize, SocketAddr, SocketAddr, u32)> {
        let (n, peer, (local, interface)) =
            self.recv_msg(socket, buffer, |control, msg| control.local(msg, bound))?;
        Ok((n, peer, local, interface))
    }

    fn recv_msg<T>(
        &self,
        socket: &UdpSocket,
        buffer: &mut [u8],
        local: impl FnOnce(&Control, &WSAMSG) -> io::Result<T>,
    ) -> io::Result<(usize, SocketAddr, T)> {
        let fd = socket.as_raw_socket() as _;
        let recv = if let Some(&Some(recv)) = self.recv.get() {
            recv
        } else {
            let mut extension: LPFN_WSARECVMSG = None;
            let mut bytes = 0;
            // SAFETY: request the documented function pointer for this
            // provider. Both the GUID and output slot outlive the call.
            check(unsafe {
                WSAIoctl(
                    fd,
                    SIO_GET_EXTENSION_FUNCTION_POINTER,
                    ptr::from_ref(&WSAID_WSARECVMSG).cast(),
                    size_of_val(&WSAID_WSARECVMSG) as _,
                    ptr::from_mut(&mut extension).cast(),
                    size_of_val(&extension) as _,
                    &mut bytes,
                    ptr::null_mut(),
                    None,
                )
            })?;
            if bytes as usize != size_of_val(&extension) {
                // WSARecvMsg has not run. This is a provider lookup
                // failure, not a consumed datagram with bad metadata.
                return Err(io::ErrorKind::Unsupported.into());
            }
            let recv = extension.ok_or(io::ErrorKind::Unsupported)?;
            // Cache only a successful lookup. A transient Winsock error must
            // not permanently disable reception on this wildcard listener.
            let _ = self.recv.set(extension);
            recv
        };
        let mut peer = SockAddrStorage::zeroed();
        let mut control = Control::default();
        let mut data = WSABUF {
            buf: buffer.as_mut_ptr(),
            len: buffer
                .len()
                .try_into()
                .map_err(|_| io::ErrorKind::InvalidInput)?,
        };
        let mut msg = WSAMSG {
            name: ptr::from_mut(&mut peer).cast(),
            namelen: peer.size_of(),
            lpBuffers: &mut data,
            dwBufferCount: 1,
            Control: control.buffer(V6),
            dwFlags: 0,
        };
        let mut count = 0;
        // SAFETY: all writable buffers stay alive for the synchronous receive.
        check(unsafe { recv(fd, &mut msg, &mut count, ptr::null_mut(), None) })?;
        if msg.dwFlags & MSG_TRUNC != 0 {
            return Err(io::Error::from_raw_os_error(WSAEMSGSIZE));
        }
        if !(1..=peer.size_of()).contains(&msg.namelen) {
            return Err(io::ErrorKind::InvalidData.into());
        }
        // SAFETY: the provider wrote the peer address into the storage above.
        let peer = unsafe { SockAddr::new(peer, msg.namelen) }
            .as_socket()
            .ok_or(io::ErrorKind::InvalidData)?;
        let local = local(&control, &msg)?;
        Ok((count as usize, peer, local))
    }

    pub(crate) fn send(
        &self,
        socket: &UdpSocket,
        buffer: &[u8],
        source: IpAddr,
        peer: SocketAddr,
    ) -> io::Result<usize> {
        self.send_local(socket, buffer, SocketAddr::new(source, 0), peer)
    }

    pub(crate) fn send_local(
        &self,
        socket: &UdpSocket,
        buffer: &[u8],
        source: SocketAddr,
        peer: SocketAddr,
    ) -> io::Result<usize> {
        let mut control = Control::default();
        let (level, kind, size) = match source {
            SocketAddr::V4(addr) => {
                control.data[..4].copy_from_slice(&addr.ip().octets());
                (IPPROTO_IP, IP_PKTINFO, V4)
            }
            SocketAddr::V6(addr) => {
                control.data[..16].copy_from_slice(&addr.ip().octets());
                let interface = match peer {
                    SocketAddr::V6(peer) if addr.scope_id() == 0 => peer.scope_id(),
                    _ => addr.scope_id(),
                };
                control.data[16..20].copy_from_slice(&interface.to_ne_bytes());
                (IPPROTO_IPV6, IPV6_PKTINFO, V6)
            }
        };
        control.header = CMSGHDR {
            cmsg_len: HEADER + size,
            cmsg_level: level,
            cmsg_type: kind,
        };
        let destination = SockAddr::from(peer);
        let mut data = WSABUF {
            buf: buffer.as_ptr().cast_mut(),
            len: buffer
                .len()
                .try_into()
                .map_err(|_| io::ErrorKind::InvalidInput)?,
        };
        let msg = WSAMSG {
            name: destination.as_ptr().cast_mut().cast(),
            namelen: destination.len(),
            lpBuffers: &mut data,
            dwBufferCount: 1,
            Control: control.buffer(size),
            dwFlags: 0,
        };
        let send = || {
            let mut count = 0;
            // SAFETY: WSASendMsg reads the borrowed input without retaining it.
            check(unsafe {
                WSASendMsg(
                    socket.as_raw_socket() as _,
                    &msg,
                    0,
                    &mut count,
                    ptr::null_mut(),
                    None,
                )
            })?;
            Ok::<_, io::Error>(count as usize)
        };
        let error = match send() {
            Ok(n) => return Ok(n),
            Err(error) => error,
        };
        // Windows accepts packets for the entire 127/8 range, but may
        // reject an unassigned alias in IP_PKTINFO until a route with that
        // source exists. A UDP connect resolves the route without sending a
        // packet. Retry once on the original socket to preserve its port.
        use windows_sys::Win32::Networking::WinSock::{WSAEADDRNOTAVAIL, WSAEINVAL};
        let source = source.ip();
        if source.is_ipv4()
            && source.is_loopback()
            && peer.ip().is_loopback()
            && matches!(error.raw_os_error(), Some(WSAEADDRNOTAVAIL | WSAEINVAL))
        {
            let route = UdpSocket::bind(SocketAddr::new(source, 0))?;
            route.connect(peer)?;
            return send();
        }
        Err(error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recvmsg_preserves_scope_only_for_link_local_destinations() {
        let bound: SocketAddr = "[::]:9000".parse().unwrap();
        let mut control = Control::default();
        let mut msg = WSAMSG {
            Control: control.buffer(V6),
            ..WSAMSG::default()
        };
        control.header = CMSGHDR {
            cmsg_len: HEADER + V6,
            cmsg_level: IPPROTO_IPV6,
            cmsg_type: IPV6_PKTINFO,
        };
        assert!(control.local(&msg, bound).is_err());
        let addr: std::net::Ipv6Addr = "fe80::1".parse().unwrap();
        control.data[..16].copy_from_slice(&addr.octets());
        assert!(control.local(&msg, bound).is_err());
        control.data[16..20].copy_from_slice(&13u32.to_ne_bytes());
        assert_eq!(
            control.local(&msg, bound).unwrap(),
            ("[fe80::1%13]:9000".parse().unwrap(), 13)
        );
        control.data[..16].copy_from_slice(&std::net::Ipv6Addr::LOCALHOST.octets());
        assert_eq!(
            control.local(&msg, bound).unwrap(),
            ("[::1]:9000".parse().unwrap(), 13)
        );
        msg.dwFlags |= MSG_CTRUNC;
        assert!(control.local(&msg, bound).is_err());
        msg.dwFlags = 0;
        control.header = CMSGHDR {
            cmsg_len: HEADER + V4,
            cmsg_level: IPPROTO_IP,
            cmsg_type: IP_PKTINFO,
        };
        control.data[..4].copy_from_slice(&std::net::Ipv4Addr::LOCALHOST.octets());
        control.data[4..8].copy_from_slice(&42u32.to_ne_bytes());
        assert_eq!(
            control
                .local(&msg, "0.0.0.0:9000".parse().unwrap())
                .unwrap(),
            ("127.0.0.1:9000".parse().unwrap(), 42)
        );
    }
}
