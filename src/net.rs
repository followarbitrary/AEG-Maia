//! Declarative listeners and worker-private, nonblocking TCP capabilities.
//!
//! The master owns cross-worker listener setup, not all network descriptors.
//! Workers accept passive connections and initiate active connections through
//! [`Connector`]. Modules only request/poll connections and use bounded I/O.

mod connector;

pub use connector::{ConnectOptions, ConnectRequest, Connecting, Connector, RemoteEndpoint};

use serde::{Deserialize, Serialize};
use std::io::{self, IoSlice, IoSliceMut, Read, Write};
use std::net::{SocketAddr, TcpStream};

/// A listener requested by a module, with a name local to that module.
///
/// Names must be nonempty, must not contain `::`, and must be unique within the
/// module. Addresses are numeric (no hostname resolution); port zero is rejected
/// by the registry. Unspecified IP addresses such as `0.0.0.0` are permitted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListenerSpec {
    pub name: String,
    pub address: SocketAddr,
}

/// A validated listener requirement routed to one module and one local name.
///
/// A socket address can have only one binding, even within the same module.
/// Within an IP family, a wildcard binding also conflicts with any concrete IP
/// on that port. IPv4/IPv6 listeners are independent (the core uses IPV6_V6ONLY).
/// Shared-port routing and implicit round-robin dispatch are not supported.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ListenerBinding {
    pub module: String,
    pub name: String,
    pub address: SocketAddr,
}

/// How the worker core established a business connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectionOrigin {
    Accepted,
    Connected,
}

/// An owned, nonblocking TCP connection established by the worker core.
///
/// Modules cannot construct, clone, or extract the underlying socket through this
/// API. Use `Read` and `Write` for bounded I/O and retain the connection in private
/// worker state when an operation returns `WouldBlock`. Dropping it closes it.
#[derive(Debug)]
pub struct Connection {
    stream: TcpStream,
    origin: ConnectionOrigin,
}

/// A passive connection accepted from a declared listener (legacy API name).
pub type AcceptedConnection = Connection;
/// An active connection established by a worker-private [`Connector`].
pub type ConnectedConnection = Connection;

impl Connection {
    /// The core must already have made the accepted stream nonblocking.
    #[cfg(any(target_os = "linux", test))]
    pub(crate) fn new(stream: TcpStream) -> Self {
        Self {
            stream,
            origin: ConnectionOrigin::Accepted,
        }
    }

    // Only the connector core can turn an outbound socket into a capability.
    fn connected(stream: TcpStream) -> Self {
        Self {
            stream,
            origin: ConnectionOrigin::Connected,
        }
    }

    pub fn origin(&self) -> ConnectionOrigin {
        self.origin
    }

    pub fn peer_addr(&self) -> io::Result<SocketAddr> {
        self.stream.peer_addr()
    }

    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.stream.local_addr()
    }
}

impl Read for Connection {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.stream.read(buf)
    }

    fn read_vectored(&mut self, bufs: &mut [IoSliceMut<'_>]) -> io::Result<usize> {
        self.stream.read_vectored(bufs)
    }
}

impl Write for Connection {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.stream.write(buf)
    }

    fn write_vectored(&mut self, bufs: &[IoSlice<'_>]) -> io::Result<usize> {
        self.stream.write_vectored(bufs)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.stream.flush()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;
    use std::time::Duration;

    #[test]
    fn listener_contracts_round_trip_and_require_numeric_addresses() {
        let spec = ListenerSpec {
            name: "http".into(),
            address: "127.0.0.1:8080".parse().unwrap(),
        };
        let encoded = serde_json::to_string(&spec).unwrap();
        assert_eq!(
            serde_json::from_str::<ListenerSpec>(&encoded).unwrap(),
            spec
        );
        let binding = ListenerBinding {
            module: "web".into(),
            name: spec.name,
            address: spec.address,
        };
        let encoded = serde_json::to_string(&binding).unwrap();
        assert_eq!(
            serde_json::from_str::<ListenerBinding>(&encoded).unwrap(),
            binding
        );
        assert!(
            serde_json::from_str::<ListenerSpec>(r#"{"name":"http","address":"localhost:8080"}"#)
                .is_err()
        );
    }

    #[test]
    fn accepted_connection_preserves_addresses_and_nonblocking_io() {
        // Only the test core creates sockets; modules see the wrapper alone.
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let mut client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let (stream, peer) = listener.accept().unwrap();
        stream.set_nonblocking(true).unwrap();
        let mut connection = AcceptedConnection::new(stream);
        assert_eq!(connection.origin(), ConnectionOrigin::Accepted);
        assert_eq!(connection.peer_addr().unwrap(), peer);
        assert_eq!(
            connection.peer_addr().unwrap(),
            client.local_addr().unwrap()
        );
        assert_eq!(
            connection.local_addr().unwrap(),
            client.peer_addr().unwrap()
        );
        let mut byte = [0; 1];
        assert_eq!(
            connection.read(&mut byte).unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        connection.write_all(b"hello").unwrap();
        connection.flush().unwrap();
        let mut message = [0; 5];
        client.read_exact(&mut message).unwrap();
        assert_eq!(&message, b"hello");

        client.write_all(b"world").unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        let mut received = Vec::new();
        while received.len() < 5 {
            match connection.read(&mut message) {
                Ok(0) => panic!("connection closed before the request arrived"),
                Ok(count) => received.extend_from_slice(&message[..count]),
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    assert!(std::time::Instant::now() < deadline, "request timed out");
                    std::thread::yield_now();
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => panic!("request read failed: {error}"),
            }
        }
        assert_eq!(received, b"world");
    }
}
