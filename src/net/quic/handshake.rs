//! TLS 1.3 over independent QUIC CRYPTO flows (RFC 9001 §4).
use super::{
    early::Early,
    packet::{KeyPhase, Level, put},
    params::{self, Peer},
    reassembly::Recv,
};
use crate::net::{
    TlsHandshakeInfo,
    tls::{
        hello::ClientHello,
        rustls::{self, quic},
    },
};
use std::sync::Arc;

const INTERNAL_ERROR: u64 = 1;
const TRANSPORT_PARAMETER_ERROR: u64 = 8;
const PROTOCOL_VIOLATION: u64 = 10;
const CRYPTO_BUFFER_EXCEEDED: u64 = 13;
const MAX_CRYPTO: u64 = 128 * 1024;
// 1-byte frame type, at most 4 bytes of offset and 2 bytes of length.
const CHUNK: usize = 1030 - 7;

fn alert(description: rustls::AlertDescription) -> u64 {
    0x100 + u64::from(u8::from(description))
}

// The caller's TLS configuration chooses the application protocol. QUIC
// requires an explicit selection, even if both endpoints omitted ALPN.
fn require_alpn(protocol: Option<&[u8]>) -> Result<(), u64> {
    if protocol.is_none_or(<[u8]>::is_empty) {
        return Err(alert(rustls::AlertDescription::NoApplicationProtocol));
    }
    Ok(())
}

fn space(level: Level) -> quic::Space {
    match level {
        Level::Initial => quic::Space::Initial,
        Level::Handshake => quic::Space::Handshake,
        Level::Application => quic::Space::ApplicationData,
    }
}

pub(super) struct Handshake {
    tls: quic::ServerConnection,
    reading: Level,
    writing: Level,
    input: [Recv; 3],
    sent: [u64; 3],
    pub(super) client_cid: Vec<u8>,
    client_chain_bytes: usize,
    hello: Option<Arc<ClientHello>>,
    #[cfg(not(windows))]
    hello_bytes: usize,
    unconfirmed: Option<Peer>,
    pub(super) keys: [Option<quic::Keys>; 3],
    pub(super) phase: Option<KeyPhase>,
    pub(super) early: Option<Box<Early>>,
    pub(super) info: Option<Arc<TlsHandshakeInfo>>,
    pub(super) peer: Peer,
}

impl Handshake {
    pub(super) fn new(
        config: Arc<rustls::ServerConfig>,
        client_cid: &[u8],
        transport_parameters: Vec<u8>,
        initial: quic::Keys,
    ) -> Result<Self, u64> {
        let tls = quic::ServerConnection::new(config, quic::Version::V1, transport_parameters)
            .map_err(|_| INTERNAL_ERROR)?;
        Ok(Self {
            tls,
            reading: Level::Initial,
            writing: Level::Initial,
            input: Default::default(),
            sent: [0; 3],
            client_cid: client_cid.to_vec(),
            client_chain_bytes: 0,
            hello: None,
            #[cfg(not(windows))]
            hello_bytes: 0,
            unconfirmed: None,
            keys: [Some(initial), None, None],
            phase: None,
            early: None,
            info: None,
            peer: Peer::default(),
        })
    }

    pub(super) fn buffered_bytes(&self) -> usize {
        // Confirmation moves the capture into the shared snapshot. Include
        // its optional owned extensions even if first accessed by a later stream.
        #[cfg(windows)]
        let hello_bytes = self
            .hello
            .as_deref()
            .or_else(|| self.info.as_ref()?.client_hello.as_deref())
            .map_or(0, ClientHello::retained_bytes);
        #[cfg(not(windows))]
        let hello_bytes = self.hello_bytes;
        self.client_cid.capacity()
            + self.early.as_deref().map_or(0, Early::buffered)
            + hello_bytes
            + self.client_chain_bytes
            + self.tls.quic_transport_parameters().map_or(0, <[u8]>::len)
            + self.input.iter().map(Recv::buffered_bytes).sum::<usize>()
    }

    pub(super) fn crypto(
        &mut self,
        level: Level,
        offset: u64,
        bytes: &[u8],
    ) -> Result<Vec<(Level, Vec<u8>)>, u64> {
        let end = offset
            .checked_add(bytes.len() as u64)
            .filter(|&end| end <= MAX_CRYPTO)
            .ok_or(CRYPTO_BUFFER_EXCEEDED)?;
        let input = &mut self.input[level as usize];
        if level < self.reading && end > input.consumed() {
            return Err(PROTOCOL_VIOLATION);
        }
        input.insert(offset, bytes, false)?;
        let mut output = Vec::new();
        loop {
            // Buffer complete TLS handshake messages at their own encryption
            // level. A later level cannot complete a partial earlier message.
            let current = self.reading;
            let input = &mut self.input[current as usize];
            let data = input.available();
            if data.len() < 4 {
                return Ok(output);
            }
            let len = 4 + u32::from_be_bytes([0, data[1], data[2], data[3]]) as usize;
            if input.consumed() + len as u64 > MAX_CRYPTO {
                return Err(CRYPTO_BUFFER_EXCEEDED);
            }
            let Some(message) = data.get(..len) else {
                return Ok(output);
            };
            if current == Level::Initial && input.consumed() == 0 {
                // Metadata capture is optional. TLS remains authoritative.
                if let Ok(hello) = ClientHello::from_handshake(message.to_vec()) {
                    #[cfg(not(windows))]
                    {
                        // The eager representation has a fixed buffer charge.
                        self.hello_bytes = hello.retained_bytes();
                    }
                    self.hello = Some(Arc::new(hello));
                }
            }
            self.tls
                .read_hs_in_space(message, space(current))
                .map_err(|_| self.tls.alert().map_or(INTERNAL_ERROR, alert))?;
            // Rustls retains the verified peer chain after consuming CRYPTO
            // input. Charge it once, including chains restored on resumption.
            if self.client_chain_bytes == 0 {
                if let Some(chain) = self.tls.peer_certificates() {
                    self.client_chain_bytes = std::mem::size_of_val(chain)
                        + chain.iter().map(|cert| cert.len()).sum::<usize>();
                }
            }
            input.consume(len);
            self.write_flight(&mut output)?;
            if self.info.is_none() && !self.tls.is_handshaking() {
                self.confirm()?;
            }
            let input = &self.input[current as usize];
            if self.reading != current && input.high() > input.consumed() {
                return Err(PROTOCOL_VIOLATION);
            }
        }
    }

    fn write_flight(&mut self, output: &mut Vec<(Level, Vec<u8>)>) -> Result<(), u64> {
        loop {
            // A key change applies only to subsequent writes. In particular,
            // ServerHello is sent with Initial keys and Finished with Handshake.
            let mut data = Vec::new();
            let next = self.tls.write_hs(&mut data);
            let offset = &mut self.sent[self.writing as usize];
            if *offset + data.len() as u64 > MAX_CRYPTO {
                return Err(CRYPTO_BUFFER_EXCEEDED);
            }
            for chunk in data.chunks(CHUNK) {
                let mut frame = Vec::with_capacity(chunk.len() + 7);
                frame.push(6);
                put(*offset, &mut frame);
                put(chunk.len() as u64, &mut frame);
                frame.extend_from_slice(chunk);
                output.push((self.writing, frame));
                *offset += chunk.len() as u64;
            }
            match next {
                None => return Ok(()),
                Some(quic::KeyChange::Handshake { keys }) => {
                    require_alpn(self.tls.alpn_protocol())?;
                    let params = self
                        .tls
                        .quic_transport_parameters()
                        .ok_or(TRANSPORT_PARAMETER_ERROR)?;
                    self.unconfirmed = Some(
                        params::client(params, &self.client_cid)
                            .ok_or(TRANSPORT_PARAMETER_ERROR)?,
                    );
                    // rustls only supplies keys for accepted stateful resumption.
                    self.early = self.tls.zero_rtt_keys().map(Early::new);
                    self.keys[Level::Handshake as usize] = Some(keys);
                    self.writing = Level::Handshake;
                    self.reading = Level::Handshake;
                }
                Some(quic::KeyChange::OneRtt { keys, next }) => {
                    self.keys[Level::Application as usize] = Some(keys);
                    self.phase = Some(KeyPhase::new(next));
                    self.writing = Level::Application;
                }
            }
        }
    }

    fn confirm(&mut self) -> Result<(), u64> {
        // Rustls already produced application write keys with the server
        // flight. Only the verified client Finished authenticates its inputs.
        self.peer = self.unconfirmed.take().ok_or(TRANSPORT_PARAMETER_ERROR)?;
        self.info = Some(Arc::new(TlsHandshakeInfo {
            negotiated_alpn: self.tls.alpn_protocol().map(<[u8]>::to_vec),
            server_name: self.tls.server_name().map(str::to_owned),
            client_hello: self.hello.take(),
            client_cert_sha256: crate::net::tls::leaf_sha256(self.tls.peer_certificates()),
            protocol_version: self.tls.protocol_version().map(u16::from),
            cipher_suite: self
                .tls
                .negotiated_cipher_suite()
                .map(|s| u16::from(s.suite())),
            resumed: self.tls.handshake_kind() == Some(rustls::HandshakeKind::Resumed),
        }));
        self.reading = Level::Application;
        Ok(())
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::super::DEFAULT_CONCURRENT_BIDI_STREAMS;
    use super::super::flows::WINDOW;
    use super::super::packet::{self, varint};
    use super::*;
    use rustls::pki_types::PrivatePkcs8KeyDer;

    pub(in crate::net::quic) const ALPN: &[u8] = b"maia-quic/1";
    const CLIENT: &[u8] = b"client";
    const SERVER: &[u8] = b"server-1";
    const ORIGINAL: &[u8] = b"original";
    const PARAMETERS: &[u8] = b"\x0f\x06client\x09\x01\x03";

    #[allow(deprecated)]
    pub(in crate::net::quic) fn configs(
        alpn: &[u8],
    ) -> (Arc<rustls::ServerConfig>, Arc<rustls::ClientConfig>) {
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let certificate = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
        let mut roots = rustls::RootCertStore::empty();
        roots.add(certificate.cert.der().clone()).unwrap();
        let mut config = rustls::ServerConfig::builder_with_provider(provider.clone())
            .with_protocol_versions(&[&rustls::version::TLS13])
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(
                vec![certificate.cert.der().clone()],
                PrivatePkcs8KeyDer::from(certificate.key_pair.serialize_der()).into(),
            )
            .unwrap();
        config.alpn_protocols = vec![ALPN.to_vec()];
        let server = Arc::new(config);
        let mut config = rustls::ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS13])
            .unwrap()
            .with_root_certificates(roots)
            .with_no_client_auth();
        if !alpn.is_empty() {
            config.alpn_protocols = vec![alpn.to_vec()];
        }
        (server, Arc::new(config))
    }

    pub(in crate::net::quic) fn endpoints(
        alpn: &[u8],
        params: &[u8],
    ) -> (Arc<rustls::ServerConfig>, quic::ClientConnection) {
        let (server, config) = configs(alpn);
        let client = quic::ClientConnection::new(
            config,
            quic::Version::V1,
            "localhost".try_into().unwrap(),
            params.to_vec(),
        )
        .unwrap();
        (server, client)
    }

    fn server(config: Arc<rustls::ServerConfig>) -> Handshake {
        Handshake::new(
            config,
            CLIENT,
            params::server(
                ORIGINAL,
                SERVER,
                5000,
                DEFAULT_CONCURRENT_BIDI_STREAMS,
                WINDOW,
            ),
            packet::initial(ORIGINAL),
        )
        .unwrap()
    }

    fn pair(alpn: &[u8], params: &[u8]) -> (Handshake, quic::ClientConnection) {
        let (config, client) = endpoints(alpn, params);
        (server(config), client)
    }

    fn flight(frames: Vec<(Level, Vec<u8>)>) -> [Vec<u8>; 3] {
        let mut data: [Vec<u8>; 3] = Default::default();
        for (level, frame) in frames {
            assert!(frame.len() <= 1030);
            let mut input = frame.as_slice();
            assert_eq!(varint(&mut input), Some(6));
            let offset = varint(&mut input).unwrap();
            let len = varint(&mut input).unwrap();
            assert_eq!(offset, data[level as usize].len() as u64);
            assert_eq!(len, input.len() as u64);
            data[level as usize].extend_from_slice(input);
        }
        data
    }

    pub(in crate::net::quic) fn confirmed_pair() -> (KeyPhase, quic::Keys, KeyPhase, quic::Keys) {
        let (mut server, mut client) = pair(ALPN, PARAMETERS);
        let mut hello = Vec::new();
        assert!(client.write_hs(&mut hello).is_none());
        let tail = &hello[3..];
        assert!(server.crypto(Level::Initial, 3, tail).unwrap().is_empty());
        assert!(server.buffered_bytes() >= tail.len());
        let [initial, handshake, app] =
            flight(server.crypto(Level::Initial, 0, &hello[..3]).unwrap());
        assert!(server.crypto(Level::Initial, 0, &hello).unwrap().is_empty());
        assert!(server.info.is_none());
        assert_eq!(server.peer, Peer::default());
        assert!(app.is_empty());
        client
            .read_hs_in_space(&initial, quic::Space::Initial)
            .unwrap();
        let mut finished = Vec::new();
        assert!(matches!(
            client.write_hs(&mut finished),
            Some(quic::KeyChange::Handshake { .. })
        ));
        assert!(finished.is_empty());
        client
            .read_hs_in_space(&handshake, quic::Space::Handshake)
            .unwrap();
        let Some(quic::KeyChange::OneRtt { keys, next }) = client.write_hs(&mut finished) else {
            panic!("missing application keys");
        };
        assert!(!finished.is_empty());
        let [initial, handshake, tickets] =
            flight(server.crypto(Level::Handshake, 0, &finished).unwrap());
        assert!(initial.is_empty() && handshake.is_empty());
        client
            .read_hs_in_space(&tickets, quic::Space::ApplicationData)
            .unwrap();
        assert!(!client.is_handshaking());
        assert_eq!(
            client.quic_transport_parameters().unwrap(),
            params::server(
                ORIGINAL,
                SERVER,
                5000,
                DEFAULT_CONCURRENT_BIDI_STREAMS,
                WINDOW
            )
        );
        let info = server.info.as_ref().unwrap();
        assert_eq!(info.server_name.as_deref(), Some("localhost"));
        assert_eq!(info.negotiated_alpn.as_deref(), Some(ALPN));
        assert_eq!(client.alpn_protocol(), Some(ALPN));
        assert_eq!(info.protocol_version, Some(0x0304));
        assert_eq!(
            info.cipher_suite,
            client
                .negotiated_cipher_suite()
                .map(|s| u16::from(s.suite()))
        );
        let captured = info.client_hello.as_ref().unwrap();
        assert_eq!(captured.raw_handshake, hello);
        let compact = server.buffered_bytes();
        assert!(captured.iter_extensions().next().is_some());
        assert_eq!(server.buffered_bytes(), compact);
        #[cfg(windows)]
        {
            let owned = &captured.extensions;
            assert_eq!(
                server.buffered_bytes() - compact,
                owned.capacity() * size_of::<crate::net::tls::hello::Extension>()
                    + owned.iter().map(|ext| ext.data.capacity()).sum::<usize>()
            );
        }
        assert!(!info.resumed);
        assert_eq!(server.peer.uni_streams, 3);

        (
            server.phase.take().unwrap(),
            server.keys[Level::Application as usize].take().unwrap(),
            KeyPhase::new(next),
            keys,
        )
    }

    #[test]
    fn custom_alpn_fragmented_hello_finished_and_authenticated_key_update() {
        // A forged update cannot rotate the receive keys. A verified update
        // rotates both directions, and late packets cannot roll them back.
        let (mut server_phase, mut server_keys, mut client_phase, mut keys) = confirmed_pair();
        let server_keys = &mut server_keys;
        let first = client_phase.seal(SERVER, 0, &[1], &mut keys, None).unwrap();
        let header = packet::parse(&first, SERVER.len()).unwrap();
        assert_eq!(
            server_phase.open(&header, server_keys, 0),
            Some((0, vec![1]))
        );
        client_phase.advance(&mut keys);
        let second = client_phase.seal(SERVER, 1, &[1], &mut keys, None).unwrap();
        let mut invalid = second.clone();
        *invalid.last_mut().unwrap() ^= 1;
        let bad = packet::parse(&invalid, SERVER.len()).unwrap();
        assert!(server_phase.open(&bad, server_keys, 1).is_none());
        assert!(server_phase.open(&header, server_keys, 1).is_some());
        let updated = packet::parse(&second, SERVER.len()).unwrap();
        assert_eq!(
            server_phase.open(&updated, server_keys, 1),
            Some((1, vec![1]))
        );
        assert!(server_phase.open(&header, server_keys, 2).is_none());
        let response = server_phase
            .seal(CLIENT, 0, &[1], server_keys, None)
            .unwrap();
        let reply = packet::parse(&response, CLIENT.len()).unwrap();
        assert_eq!(client_phase.open(&reply, &mut keys, 0), Some((0, vec![1])));
    }

    #[test]
    fn reverse_order_fragments_emit_exactly_one_complete_server_flight() {
        let (mut server, mut client) = pair(ALPN, PARAMETERS);
        let mut hello = Vec::new();
        client.write_hs(&mut hello);
        let mut remaining = hello.len();
        for fragment in hello.rchunks(7) {
            remaining -= fragment.len();
            let frames = server
                .crypto(Level::Initial, remaining as u64, fragment)
                .unwrap();
            if remaining != 0 {
                assert!(frames.is_empty());
            } else {
                let [initial, handshake, app] = flight(frames);
                assert!(!initial.is_empty() && !handshake.is_empty() && app.is_empty());
            }
        }
        assert_eq!(server.hello.unwrap().raw_handshake, hello);
        assert_eq!(server.input[0].consumed(), hello.len() as u64);
        assert_eq!(server.input[0].buffered_bytes(), 0);
    }

    #[test]
    fn alpn_identifiers_are_nonempty_opaque_bytes() {
        let missing = Err(alert(rustls::AlertDescription::NoApplicationProtocol));
        assert_eq!(require_alpn(None), missing);
        assert_eq!(require_alpn(Some(b"")), missing);
        let protocol = b"\xff\x00custom";
        let (mut config, mut client) = endpoints(protocol, PARAMETERS);
        Arc::get_mut(&mut config)
            .unwrap()
            .alpn_protocols
            .push(protocol.to_vec());
        let mut server = server(config);
        let mut hello = Vec::new();
        client.write_hs(&mut hello);
        server.crypto(Level::Initial, 0, &hello).unwrap();
        assert_eq!(server.tls.alpn_protocol(), Some(&protocol[..]));
    }

    #[test]
    fn missing_alpn_on_both_endpoints_fails_before_installing_handshake_keys() {
        let (mut config, mut client) = endpoints(b"", PARAMETERS);
        Arc::get_mut(&mut config).unwrap().alpn_protocols.clear();
        let mut server = server(config);
        let mut hello = Vec::new();
        client.write_hs(&mut hello);
        assert_eq!(
            server.crypto(Level::Initial, 0, &hello).unwrap_err(),
            alert(rustls::AlertDescription::NoApplicationProtocol)
        );
        assert!(server.keys[Level::Handshake as usize].is_none());
        assert!(server.info.is_none());
    }

    #[test]
    fn rejects_wrong_alpn_and_mismatched_connection_identity() {
        let no_protocol = alert(rustls::AlertDescription::NoApplicationProtocol);
        for (alpn, params, code) in [
            (&b"other/1"[..], PARAMETERS, no_protocol),
            (b"", PARAMETERS, no_protocol),
            (ALPN, &b"\x0f\x03bad"[..], TRANSPORT_PARAMETER_ERROR),
        ] {
            let (mut server, mut client) = pair(alpn, params);
            let mut hello = Vec::new();
            client.write_hs(&mut hello);
            assert_eq!(server.crypto(Level::Initial, 0, &hello).unwrap_err(), code);
            assert!(server.info.is_none());
        }
    }

    #[test]
    fn bounds_crypto_and_rejects_unconsumed_bytes_at_level_changes() {
        let (mut server, mut client) = pair(ALPN, PARAMETERS);
        let mut hello = Vec::new();
        client.write_hs(&mut hello);
        let before = server.buffered_bytes();
        for offset in [MAX_CRYPTO, u64::MAX] {
            assert_eq!(
                server.crypto(Level::Initial, offset, &[1]).unwrap_err(),
                CRYPTO_BUFFER_EXCEEDED
            );
        }
        assert_eq!(server.buffered_bytes(), before);
        assert!(
            server
                .crypto(Level::Initial, 4096, &[1])
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            server.crypto(Level::Initial, 0, &hello).unwrap_err(),
            PROTOCOL_VIOLATION
        );
    }
}
