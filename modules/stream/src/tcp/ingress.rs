//! Consume exactly one trusted PROXY header, then authenticate TLS or inspect
//! the first ClientHello. Only pass-through retains bytes for the upload pipe.
use super::{Chunk, Route, Setup};
use crate::{shared::IpLease, transport::Transport};
use aeg_maia::{
    memory::BufferPool,
    net::{
        Connection,
        proxy_protocol::{Progress, ProxyEndpoints, Receiver},
        tls::{
            hello::{ClientHello, ClientHelloCapture, MAX_CAPTURE_BYTES},
            normalize_server_name,
        },
    },
};
use std::{
    io::{self, ErrorKind, Read},
    net::IpAddr,
};

pub(super) struct Ingress {
    pub ip: IpAddr,
    pub name: Option<String>,
    pub endpoints: Option<Box<ProxyEndpoints>>,
    receiver: Option<Box<Receiver>>,
    hello: Option<Box<Preread>>,
}

impl Ingress {
    pub fn new(client: &Connection, transport: &Transport) -> io::Result<Self> {
        let source = client.peer_addr()?;
        let ip = source.ip().to_canonical();
        let mut receiver = None;
        let mut endpoints = None;
        if !transport.trusted.is_empty() {
            if !transport.trusted.contains(&ip) {
                return Err(ErrorKind::PermissionDenied.into());
            }
            receiver = Some(Box::default());
        } else if transport.send.is_some() {
            endpoints = Some(Box::new(ProxyEndpoints {
                source,
                destination: client.local_addr()?,
            }));
        }
        Ok(Self {
            ip,
            name: None,
            endpoints,
            receiver,
            hello: None,
        })
    }

    pub fn poll(
        &mut self,
        client: &mut Connection,
        route: &Route,
        lease: &mut Option<IpLease>,
        buffers: &BufferPool,
        upload: &mut Option<Chunk>,
    ) -> io::Result<Setup> {
        if let Some(receiver) = &mut self.receiver {
            match receiver.poll(client)? {
                Progress::Pending => return Ok(Setup::Pending),
                Progress::Yield => return Ok(Setup::Yield),
                Progress::Ready(info) => {
                    self.receiver = None;
                    // UNKNOWN / LOCAL fall back to the actual peer for quota
                    // and hashing, and remain unspecified on a forwarded header.
                    if let Some(endpoints) = info.endpoints {
                        self.ip = endpoints.source.ip().to_canonical();
                        if route.transport.send.is_some() {
                            self.endpoints = Some(Box::new(endpoints));
                        }
                    }
                }
            }
        }
        let transport = &route.transport;
        if lease.is_none() {
            // Contention leaves the decoded address and stream position
            // intact. No TLS allocation or preread takes place until admitted.
            *lease = match route.pools.try_admit(self.ip) {
                Ok(Some(admitted)) => Some(admitted),
                Ok(None) => return Ok(Setup::Closed),
                Err(()) => return Ok(Setup::Busy),
            };
            if let Some(server) = &transport.server {
                client.start_tls_context(server)?;
            } else if transport.inspect_sni {
                client.set_interest(true, false);
                self.hello = Some(Box::default());
            }
        }
        if let Some(hello) = &mut self.hello {
            self.name = match hello.poll(client, buffers)? {
                Progress::Ready(name) => name,
                Progress::Pending => return Ok(Setup::Pending),
                Progress::Yield => return Ok(Setup::Yield),
            };
            *upload = hello.wire.take();
        } else if transport.server.is_some() {
            if !client.tls_ready()? {
                return Ok(Setup::Pending);
            }
            if transport.inspect_sni {
                let hello = client.client_hello().ok_or(ErrorKind::InvalidData)?;
                self.name = server_name(&hello)?;
            }
        }
        Ok(Setup::Ready)
    }
}

// A single exact DNS name is unambiguous. Core's capture deliberately also
// accepts duplicate extensions for fingerprinting; those cannot select a route.
fn server_name(hello: &ClientHello) -> io::Result<Option<String>> {
    let mut extensions = hello.iter_extensions().filter(|(id, _)| *id == 0);
    let Some((_, bytes)) = extensions.next() else {
        return Ok(None);
    };
    let host = hello.server_name()?.ok_or(ErrorKind::InvalidData)?;
    // uint16 list length + host_name type + uint16 name length.
    if extensions.next().is_some() || bytes.len() != host.len() + 5 {
        return Err(ErrorKind::InvalidData.into());
    }
    let host = std::str::from_utf8(host).map_err(|_| ErrorKind::InvalidData)?;
    normalize_server_name(host)
        .map(Some)
        .map_err(|_| ErrorKind::InvalidData.into())
}

#[derive(Default)]
struct Preread {
    capture: ClientHelloCapture,
    wire: Option<Chunk>,
}

impl Preread {
    fn poll(
        &mut self,
        client: &mut impl Read,
        buffers: &BufferPool,
    ) -> io::Result<Progress<Option<String>>> {
        let wire = self.wire.get_or_insert_with(|| Chunk {
            buffer: buffers.acquire(4096),
            start: 0,
            end: 0,
        });
        for _ in 0..16 {
            if wire.end == wire.buffer.len() {
                if wire.end == MAX_CAPTURE_BYTES {
                    return Err(ErrorKind::InvalidData.into());
                }
                let mut next = buffers.acquire((wire.end * 2).min(MAX_CAPTURE_BYTES));
                next[..wire.end].copy_from_slice(&wire.buffer);
                wire.buffer = next;
            }
            let end = (wire.end + 4096).min(wire.buffer.len());
            match client.read(&mut wire.buffer[wire.end..end]) {
                Ok(0) => return Err(ErrorKind::UnexpectedEof.into()),
                Ok(n) => {
                    self.capture.feed(&wire.buffer[wire.end..wire.end + n])?;
                    wire.end += n;
                    if let Some(hello) = self.capture.client_hello() {
                        return server_name(hello).map(Progress::Ready);
                    }
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => return Ok(Progress::Pending),
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            }
        }
        Ok(Progress::Yield)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn vector(bytes: &[u8]) -> Vec<u8> {
        let mut out = u16::try_from(bytes.len()).unwrap().to_be_bytes().to_vec();
        out.extend_from_slice(bytes);
        out
    }

    fn wire(groups: &[&[&str]], padding: usize) -> Vec<u8> {
        let mut extensions = Vec::new();
        for group in groups {
            let mut list = Vec::new();
            for name in *group {
                list.push(0);
                list.extend(vector(name.as_bytes()));
            }
            extensions.extend([0, 0]);
            extensions.extend(vector(&vector(&list)));
        }
        extensions.extend([0, 21]);
        extensions.extend(vector(&vec![0; padding]));
        let mut body = vec![3, 3];
        body.extend([0; 32]);
        body.extend([0, 0, 2, 0x13, 1, 1, 0]);
        body.extend(vector(&extensions));
        let mut handshake = vec![1, 0];
        handshake.extend(vector(&body));
        let mut wire = Vec::new();
        for fragment in handshake.chunks(711) {
            wire.extend([22, 3, 1]);
            wire.extend(vector(fragment));
        }
        wire
    }

    struct Fragment<'a>(&'a [u8]);
    impl Read for Fragment<'_> {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            if self.0.is_empty() {
                return Err(ErrorKind::WouldBlock.into());
            }
            self.0.read(buf)
        }
    }

    #[test]
    fn fragmented_multirecord_hello_retains_the_exact_wire_and_coalesced_data() {
        let pool = BufferPool::new(0, Duration::ZERO);
        let mut wire = wire(&[&["ApI.Example.Org"]], 8192);
        wire.extend(b"extra records");
        let mut state = Preread::default();
        for chunk in wire[..100].chunks(3) {
            assert_eq!(
                state.poll(&mut Fragment(chunk), &pool).unwrap(),
                Progress::Pending
            );
        }
        let mut rest = &wire[100..];
        assert_eq!(
            state.poll(&mut rest, &pool).unwrap(),
            Progress::Ready(Some("api.example.org".into()))
        );
        assert!(rest.is_empty());
        let preserved = state.wire.unwrap();
        assert_eq!(&preserved.buffer[..preserved.end], &wire);
    }

    #[test]
    fn missing_sni_may_fall_back_but_malformed_or_ambiguous_names_must_close() {
        let pool = BufferPool::new(0, Duration::ZERO);
        assert_eq!(
            Preread::default()
                .poll(&mut wire(&[], 0).as_slice(), &pool)
                .unwrap(),
            Progress::Ready(None)
        );
        for input in [
            wire(&[&["one.test"], &["two.test"]], 0),
            wire(&[&["one.test", "two.test"]], 0),
            wire(&[&["invalid_name"]], 0),
            wire(&[&["127.0.0.1"]], 0),
            b"not TLS".to_vec(),
            vec![22, 3, 1, 0, 4, 1, 255, 255, 255],
        ] {
            assert_eq!(
                Preread::default()
                    .poll(&mut input.as_slice(), &pool)
                    .unwrap_err()
                    .kind(),
                ErrorKind::InvalidData
            );
        }
    }
}
