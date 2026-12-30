//! PROXY protocol v1 and v2 for TCP, before TLS or application data.
//!
//! This module does not authenticate the sender. Restrict access to the
//! listener at the network boundary, require a header on every connection,
//! and apply application policy after decoding. Set an absolute deadline.
//! See the [wire specification](https://github.com/haproxy/haproxy/blob/master/doc/proxy-protocol.txt).

use super::{Connection, ConnectionOrigin, Transport, socket_interrupted};
use std::borrow::Cow;
use std::io::{self, ErrorKind, Read, Write};
use std::net::SocketAddr;

mod codec;
pub use codec::{decode, encode};

/// Maximum text line size, including CRLF.
pub const MAX_V1_BYTES: usize = 107;
/// Local limit on the complete binary header, including the 16-byte prefix.
pub const MAX_V2_BYTES: usize = 4096;
const IO_BUDGET: usize = 16;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Version {
    V1,
    V2,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ProxyEndpoints {
    pub source: SocketAddr,
    pub destination: SocketAddr,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Command {
    /// Includes v1 UNKNOWN and v2 UNSPEC, whose endpoints are absent.
    Proxy,
    /// v2 LOCAL. The entire block after the fixed prefix was ignored.
    Local,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProxyInfo {
    pub version: Version,
    pub command: Command,
    pub endpoints: Option<ProxyEndpoints>,
    tlvs: Vec<u8>,
}

impl ProxyInfo {
    /// Validated v2 TLV framing in wire order. Values are opaque sender
    /// assertions, never evidence of a locally authenticated TLS session.
    pub fn tlvs(&self) -> impl Iterator<Item = (u8, &[u8])> {
        let mut remaining = self.tlvs.as_slice();
        std::iter::from_fn(move || {
            let kind = *remaining.first()?;
            let len = u16::from_be_bytes([remaining[1], remaining[2]]) as usize;
            let (value, tail) = remaining[3..].split_at(len);
            remaining = tail;
            Some((kind, value))
        })
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Progress<T> {
    Ready(T),
    /// The socket would block. Wait for the installed I/O watch or timeout.
    Pending,
    /// Poll again on the next module turn without waiting for another edge.
    Yield,
}

/// One header on an accepted connection. A long v2 header allocates at most
/// [MAX_V2_BYTES] after the fixed prefix is checked. Short headers fit inline.
#[derive(Debug)]
pub struct Receiver {
    small: [u8; MAX_V1_BYTES],
    large: Vec<u8>,
    used: usize,
    finished: bool,
}

impl Default for Receiver {
    fn default() -> Self {
        Self::new()
    }
}

impl Receiver {
    pub fn new() -> Self {
        Self {
            small: [0; MAX_V1_BYTES],
            large: Vec::new(),
            used: 0,
            finished: false,
        }
    }

    /// Register and install a watch first. After success, continue reading
    /// immediately or upgrade to TLS in place. Drop the connection on error.
    pub fn poll(&mut self, connection: &mut Connection) -> io::Result<Progress<ProxyInfo>> {
        if self.finished {
            return Err(ErrorKind::InvalidInput.into());
        }
        validate_socket(connection, ConnectionOrigin::Accepted)?;
        connection.set_interest(true, false);
        let progress = self.receive(connection);
        // Never interpret an already rejected prefix as a validated length
        // if the caller inadvertently polls this receiver a second time.
        self.finished = !matches!(progress, Ok(Progress::Pending | Progress::Yield));
        progress
    }

    fn receive(&mut self, connection: &mut Connection) -> io::Result<Progress<ProxyInfo>> {
        for _ in 0..IO_BUDGET {
            match self.read_some(connection) {
                Ok(0) => return Err(ErrorKind::UnexpectedEof.into()),
                Ok(count) => self.used += count,
                Err(e) if e.kind() == ErrorKind::WouldBlock => return Ok(Progress::Pending),
                Err(e) if socket_interrupted(&e) => continue,
                Err(e) => return Err(e),
            }
            if self.large.is_empty() {
                if let Some(len) = codec::length(&self.small[..self.used])? {
                    if len == self.used {
                        return codec::parse(Cow::Borrowed(&self.small[..len]))
                            .map(Progress::Ready);
                    }
                    if len > MAX_V1_BYTES {
                        self.large = vec![0; len];
                        self.large[..self.used].copy_from_slice(&self.small[..self.used]);
                    }
                }
            } else if self.used == self.large.len() {
                return codec::parse(Cow::Owned(std::mem::take(&mut self.large)))
                    .map(Progress::Ready);
            }
        }
        Ok(Progress::Yield)
    }

    fn read_some(&mut self, connection: &mut Connection) -> io::Result<usize> {
        if !self.large.is_empty() {
            return connection.read(&mut self.large[self.used..]);
        }
        let end = if self.used == 0 || self.small[0] == b'P' {
            self.used + peek_limit(connection, MAX_V1_BYTES - self.used, self.used == 0)?
        } else if self.used < codec::PREFIX {
            codec::PREFIX
        } else {
            // The fixed v2 prefix was already validated, including the size.
            codec::PREFIX + usize::from(u16::from_be_bytes([self.small[14], self.small[15]]))
        };
        if end == self.used {
            return Ok(0);
        }
        connection.read(&mut self.small[self.used..end])
    }
}

// A peek is only used to bound the next read. Consume partial lines too:
// leaving one in the kernel can stall an edge-triggered reader or spin a
// level-triggered one. No data after the header is taken out of the socket.
fn peek_limit(connection: &Connection, limit: usize, first: bool) -> io::Result<usize> {
    let mut buf = [std::mem::MaybeUninit::<u8>::uninit(); MAX_V1_BYTES];
    let state = connection.lock();
    let socket = state.socket().ok_or(ErrorKind::NotConnected)?;
    let n = socket.peek(&mut buf[..limit])?;
    // SAFETY: for this TCP socket peek initialized exactly the first n bytes.
    let bytes = unsafe { std::slice::from_raw_parts(buf.as_ptr().cast::<u8>(), n) };
    if first && bytes.first() == Some(&b'\r') {
        Ok(codec::PREFIX)
    } else {
        Ok(bytes.iter().position(|&b| b == b'\n').map_or(n, |i| i + 1))
    }
}

/// A single header, written on a newly connected TCP socket before TLS or
/// application data. Never reuse the socket for another client's identity.
#[derive(Debug)]
pub struct Sender {
    wire: [u8; MAX_V1_BYTES],
    len: u8,
    sent: u8,
}

impl Sender {
    /// Absent endpoints produce UNKNOWN in v1 and PROXY UNSPEC in v2.
    pub fn new(version: Version, endpoints: Option<ProxyEndpoints>) -> io::Result<Self> {
        let mut wire = [0; MAX_V1_BYTES];
        let len = codec::encode_into(&mut wire, version, endpoints)?;
        Ok(Self {
            wire,
            len: len as u8,
            sent: 0,
        })
    }

    /// A v2 LOCAL command for a connection originated by this process.
    pub fn local() -> Self {
        let mut wire = [0; MAX_V1_BYTES];
        wire[..codec::PREFIX].copy_from_slice(&codec::local());
        Self {
            wire,
            len: codec::PREFIX as u8,
            sent: 0,
        }
    }

    /// Install a watch first. Write readiness is armed only while blocked.
    pub fn poll(&mut self, connection: &mut Connection) -> io::Result<Progress<()>> {
        validate_socket(connection, ConnectionOrigin::Connected)?;
        let progress = self.send(connection)?;
        if progress == Progress::Pending {
            connection.set_interest_once(false, true);
        } else {
            connection.set_interest(true, false);
        }
        Ok(progress)
    }

    fn send(&mut self, writer: &mut impl Write) -> io::Result<Progress<()>> {
        if self.sent == self.len {
            return Err(ErrorKind::InvalidInput.into());
        }
        for _ in 0..IO_BUDGET {
            match writer.write(&self.wire[usize::from(self.sent)..usize::from(self.len)]) {
                Ok(0) => return Err(ErrorKind::WriteZero.into()),
                Ok(n) => {
                    self.sent += n as u8;
                    if self.sent == self.len {
                        return Ok(Progress::Ready(()));
                    }
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => return Ok(Progress::Pending),
                Err(e) if socket_interrupted(&e) => continue,
                Err(e) => return Err(e),
            }
        }
        Ok(Progress::Yield)
    }
}

fn validate_socket(connection: &Connection, origin: ConnectionOrigin) -> io::Result<()> {
    let state = connection.lock();
    state.check_failure()?;
    if connection.origin() != origin
        || !matches!(&state.transport, Some(Transport::Plain(socket)) if socket.tcp)
    {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "expected a plaintext TCP connection in the correct direction",
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
