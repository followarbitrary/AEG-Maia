//! QUIC v1 packet boundaries, number spaces and protection (RFC 9000 §§16–17,
//! RFC 9001 §§5–6). TLS supplies all key derivation, AEAD and header masks.
//! This server does not accept Retry or version-negotiation packets.

use crate::net::tls::rustls::{
    Side,
    quic::{DirectionalKeys, Keys, PacketKey, PacketKeySet, Secrets, Version},
};

const LIMIT: u64 = 1 << 62;
const MAX_CID: usize = 20;
const MAX_PACKET: usize = 65_527;
const MIN_INITIAL: usize = 1200;
// Long header, version, both length-prefixed CIDs, two maximum-width
// varints (token and packet lengths), and a four-byte packet number.
const HEADER_WITHOUT_TOKEN: usize = 1 + 4 + 2 * (1 + MAX_CID) + 8 + 8 + 4;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) enum Level {
    Initial,
    Handshake,
    Application,
}

#[allow(deprecated)]
pub(super) fn initial(dcid: &[u8]) -> Keys {
    use crate::net::tls::rustls::crypto::ring::cipher_suite::TLS13_AES_128_GCM_SHA256;
    TLS13_AES_128_GCM_SHA256
        .tls13()
        .and_then(|suite| suite.quic_suite())
        .expect("ring supports the mandatory QUIC v1 Initial cipher")
        .keys(dcid, Side::Server, Version::V1)
}

/// Accept all four widths, including a non-minimal encoding. Truncation
/// leaves the input unchanged. Frame types must check minimality separately.
pub fn varint(input: &mut &[u8]) -> Option<u64> {
    let (&first, rest) = input.split_first()?;
    let width = 1usize << (first >> 6);
    let (tail, remaining) = rest.split_at_checked(width - 1)?;
    let mut value = u64::from(first & 63);
    for &byte in tail {
        value = (value << 8) | u64::from(byte);
    }
    *input = remaining;
    Some(value)
}

/// Emit the shortest representation of a QUIC unsigned 62-bit value.
///
/// # Panics
///
/// Panics if `n` exceeds the 62-bit range.
pub fn put(n: u64, out: &mut Vec<u8>) {
    match n {
        0..=63 => out.push(n as u8),
        64..=16_383 => out.extend_from_slice(&(0x4000 | n as u16).to_be_bytes()),
        16_384..=1_073_741_823 => out.extend_from_slice(&(0x8000_0000 | n as u32).to_be_bytes()),
        _ => {
            assert!(n < LIMIT, "QUIC integer out of range");
            out.extend_from_slice(&(n | (3 << 62)).to_be_bytes());
        }
    }
}

/// Routing information only. None of these fields is authenticated until open.
#[derive(Debug)]
pub(super) struct Header<'a> {
    pub(super) level: Level,
    pub(super) dcid: &'a [u8],
    pub(super) scid: &'a [u8],
    pub(super) token: &'a [u8],
    prefix: &'a [u8],
    #[cfg(test)]
    pub(super) len: usize,
    #[cfg(test)]
    protected: &'a [u8],
}

impl Header<'_> {
    // 0-RTT and 1-RTT use different keys and header forms but share
    // the Application packet number space (RFC 9000 §12.3).
    pub(super) fn zero_rtt(&self) -> bool {
        self.prefix[0] & 0xf0 == 0xd0
    }
}

// Keep only offsets while parsing, so the caller can split one datagram
// into disjoint routing, protected, and subsequent-packet slices.
struct Layout {
    level: Level,
    dcid: std::ops::Range<usize>,
    scid: std::ops::Range<usize>,
    token: std::ops::Range<usize>,
    pn_offset: usize,
    len: usize,
}

impl Layout {
    fn header(self, bytes: &[u8]) -> Header<'_> {
        Header {
            level: self.level,
            dcid: &bytes[self.dcid],
            scid: &bytes[self.scid],
            token: &bytes[self.token],
            prefix: &bytes[..self.pn_offset],
            #[cfg(test)]
            len: self.len,
            #[cfg(test)]
            protected: &bytes[self.pn_offset..],
        }
    }
}

fn take<'a>(input: &mut &'a [u8], len: usize) -> Option<&'a [u8]> {
    let (value, rest) = input.split_at_checked(len)?;
    *input = rest;
    Some(value)
}

fn cid<'a>(input: &mut &'a [u8]) -> Option<&'a [u8]> {
    let len = usize::from(take(input, 1)?[0]);
    if len > MAX_CID {
        return None;
    }
    take(input, len)
}

/// Stateless reply for an unknown version. Inspect only invariant fields
/// and never respond to a short packet or another negotiation (version 0).
pub(super) fn negotiate(bytes: &[u8]) -> Option<Vec<u8>> {
    if bytes.len() < MIN_INITIAL || bytes[0] & 0x80 == 0 {
        return None;
    }
    let mut input = &bytes[1..];
    let version = u32::from_be_bytes(take(&mut input, 4)?.try_into().ok()?);
    if matches!(version, 0 | 1) {
        return None;
    }
    let dcid = cid(&mut input)?;
    let scid = cid(&mut input)?;
    let mut reply = Vec::with_capacity(11 + dcid.len() + scid.len());
    reply.extend([0xc0, 0, 0, 0, 0, scid.len() as u8]);
    reply.extend(scid);
    reply.push(dcid.len() as u8);
    reply.extend(dcid);
    reply.extend(1u32.to_be_bytes());
    Some(reply)
}

/// Parse just the first packet in a datagram. Only long headers have a
/// length, so a short-header packet necessarily consumes the remainder.
fn layout(bytes: &[u8], local_cid_len: usize) -> Option<Layout> {
    let span = |field: &[u8], rest: &[u8]| {
        let end = bytes.len() - rest.len();
        end - field.len()..end
    };
    let (&first, mut rest) = bytes.split_first()?;
    if first & 0x40 == 0 {
        return None;
    }
    let (level, dcid, scid, token, len) = if first & 0x80 == 0 {
        if local_cid_len > MAX_CID {
            return None;
        }
        let dcid = span(take(&mut rest, local_cid_len)?, rest);
        (Level::Application, dcid, 0..0, 0..0, bytes.len())
    } else {
        let level = match (first >> 4) & 3 {
            0 => Level::Initial,
            1 => Level::Application,
            2 => Level::Handshake,
            _ => return None,
        };
        rest = rest.strip_prefix(&[0, 0, 0, 1])?;
        let dcid = span(cid(&mut rest)?, rest);
        let scid = span(cid(&mut rest)?, rest);
        let token = if level == Level::Initial {
            let size = usize::try_from(varint(&mut rest)?).ok()?;
            span(take(&mut rest, size)?, rest)
        } else {
            0..0
        };
        let size = usize::try_from(varint(&mut rest)?).ok()?;
        if size > rest.len() {
            return None;
        }
        (level, dcid, scid, token, bytes.len() - rest.len() + size)
    };
    let pn_offset = bytes.len() - rest.len();
    // Every supported cipher samples 16 bytes starting four bytes after
    // the packet number offset. Never sample into a coalesced next packet.
    if len > MAX_PACKET || len - pn_offset < 20 {
        return None;
    }
    Some(Layout {
        level,
        dcid,
        scid,
        token,
        len,
        pn_offset,
    })
}

// A client's last handshake flight can coalesce an Initial ACK, Finished
// and the first 1-RTT stream. Route the whole flight only if every packet
// has the same complete server CID. The original worker authenticates it.
#[cfg(windows)]
pub(super) fn handoff_cid(mut bytes: &[u8], local_cid_len: usize) -> Option<&[u8]> {
    let datagram_size = bytes.len();
    let mut destination = None;
    while !bytes.is_empty() {
        let packet = layout(bytes, local_cid_len)?;
        let dcid = &bytes[packet.dcid];
        if dcid.len() != local_cid_len
            || *destination.get_or_insert(dcid) != dcid
            || (packet.level == Level::Initial
                && (datagram_size < MIN_INITIAL || !packet.token.is_empty()))
        {
            return None;
        }
        bytes = &bytes[packet.len..];
    }
    destination
}

pub(super) fn split_packet(
    bytes: &mut [u8],
    local_cid_len: usize,
) -> Option<(Header<'_>, &mut [u8], &mut [u8])> {
    let layout = layout(bytes, local_cid_len)?;
    let (packet, next) = bytes.split_at_mut(layout.len);
    let (prefix, protected) = packet.split_at_mut(layout.pn_offset);
    Some((layout.header(prefix), protected, next))
}

// Fixtures may replay the same wire image under different keys.
#[cfg(test)]
pub(super) fn parse(bytes: &[u8], local_cid_len: usize) -> Option<Header<'_>> {
    let layout = layout(bytes, local_cid_len)?;
    let packet = &bytes[..layout.len];
    Some(layout.header(packet))
}

// Reconstruct the closest in-range packet number using the next expected
// number for this space. Ties go to the larger number (RFC 9000 Appendix A.3).
fn expand(expected: u64, encoded: &[u8]) -> Option<u64> {
    if expected >= LIMIT || !(1..=4).contains(&encoded.len()) {
        return None;
    }
    let window = 1u64 << (8 * encoded.len());
    let low = encoded.iter().fold(0u64, |n, &b| (n << 8) | u64::from(b));
    let number = expected - expected % window + low;
    Some(
        if number + window / 2 <= expected && number < LIMIT - window {
            number + window
        } else if number > expected + window / 2 && number >= window {
            number - window
        } else {
            number
        },
    )
}

#[cfg(test)]
pub(super) fn open(
    header: &Header<'_>,
    keys: &DirectionalKeys,
    expected: u64,
) -> Option<(u64, Vec<u8>)> {
    let mut buf = header.protected.to_vec();
    let (number, frames) = open_in_place(header, &mut buf, keys, expected)?;
    Some((number, frames.to_vec()))
}

pub(super) fn open_in_place<'a>(
    header: &Header<'_>,
    protected: &'a mut [u8],
    keys: &DirectionalKeys,
    expected: u64,
) -> Option<(u64, &'a [u8])> {
    open_checked_in_place(header, protected, keys, expected)
        .ok()
        .flatten()
}

// Only an authenticated packet can signal a transport error. Failed
// authentication must remain indistinguishable from an unrecognized packet.
pub(super) fn open_checked_in_place<'a>(
    header: &Header<'_>,
    protected: &'a mut [u8],
    keys: &DirectionalKeys,
    expected: u64,
) -> Result<Option<(u64, &'a [u8])>, u64> {
    match decrypt(header, protected, keys, expected, false, None) {
        None => Ok(None),
        Some(Decrypted::Packet(number, frames, _)) => Ok(Some((number, frames))),
        Some(Decrypted::Violation) => Err(10), // PROTOCOL_VIOLATION
    }
}

enum Decrypted<'a> {
    Packet(u64, &'a [u8], bool),
    Violation,
}

fn decrypt<'a>(
    header: &Header<'_>,
    protected: &'a mut [u8],
    keys: &DirectionalKeys,
    expected: u64,
    phase: bool,
    next: Option<&dyn PacketKey>,
) -> Option<Decrypted<'a>> {
    let offset = header.prefix.len();
    let sample = protected.get(4..)?.get(..keys.header.sample_len())?;
    // Only unmask a header copy. Up to three bytes of the four-byte
    // packet number window may actually belong to the protected payload.
    let mut inline = [0; HEADER_WITHOUT_TOKEN];
    let mut extended;
    let aad = if let Some(buf) = inline.get_mut(..offset + 4) {
        buf
    } else {
        // Only an Initial with a token can exceed the inline space. The
        // parser has already bounded the entire packet by MAX_PACKET.
        extended = vec![0; offset + 4];
        extended.as_mut_slice()
    };
    let (prefix, rest) = aad.split_at_mut(offset);
    prefix.copy_from_slice(header.prefix);
    rest.copy_from_slice(&protected[..4]);
    keys.header
        .decrypt_in_place(sample, &mut prefix[0], rest)
        .ok()?;
    let first = prefix[0];
    let width = usize::from(first & 3) + 1;
    let number = expand(expected, &rest[..width])?;
    let short = first & 0x80 == 0;
    let changed = short && (first & 4 != 0) != phase;
    let key = if changed { next? } else { keys.packet.as_ref() };
    let start = offset + width;
    let body = key
        .decrypt_in_place(number, &aad[..start], &mut protected[width..])
        .ok()?;
    // RFC 9000 §§12.4, 17.2 and 17.3.1.
    if body.is_empty() || first & (if short { 0x18 } else { 0x0c }) != 0 {
        return Some(Decrypted::Violation);
    }
    Some(Decrypted::Packet(number, body, changed))
}

#[cfg(test)]
pub(super) fn seal(
    level: Level,
    dcid: &[u8],
    scid: &[u8],
    number: u64,
    frames: &[u8],
    keys: &DirectionalKeys,
) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    seal_into(level, dcid, scid, number, (&[], frames), keys, &mut out)?;
    Some(out)
}

pub(super) fn seal_into(
    level: Level,
    dcid: &[u8],
    scid: &[u8],
    number: u64,
    frames: (&[u8], &[u8]),
    keys: &DirectionalKeys,
    out: &mut Vec<u8>,
) -> Option<()> {
    if number >= keys.packet.confidentiality_limit() {
        return None;
    }
    encrypt(level, (dcid, scid), number, frames, keys, false, out)
}

fn encrypt(
    level: Level,
    (dcid, scid): (&[u8], &[u8]),
    number: u64,
    (prefix, frames): (&[u8], &[u8]),
    keys: &DirectionalKeys,
    phase: bool,
    out: &mut Vec<u8>,
) -> Option<()> {
    let len = prefix.len().checked_add(frames.len())?;
    if number >= LIMIT
        || dcid.len() > MAX_CID
        || scid.len() > MAX_CID
        || len == 0
        || len > MAX_PACKET
    {
        return None;
    }
    // Fixed-width truncated packet numbers avoid dependence on ACK state and
    // guarantee a full protection sample even for a single-byte PING.
    let tag_len = keys.packet.tag_len();
    let mut size = 4 + len + tag_len;
    out.clear();
    out.reserve((size + 52).max(if level == Level::Initial {
        MIN_INITIAL
    } else {
        0
    }));
    if level == Level::Application {
        out.push(0x43 | (u8::from(phase) << 2));
        out.extend_from_slice(dcid);
    } else {
        out.push(if level == Level::Initial { 0xc3 } else { 0xe3 });
        out.extend_from_slice(&1u32.to_be_bytes());
        out.push(dcid.len() as u8);
        out.extend_from_slice(dcid);
        out.push(scid.len() as u8);
        out.extend_from_slice(scid);
        if level == Level::Initial {
            out.push(0); // no token from a server
            // Standalone server Initials leave room for a two-byte Length.
            // PADDING is authenticated and covered by that field.
            size = size.max(MIN_INITIAL - out.len() - 2);
        }
        put(size as u64, out);
    }
    let offset = out.len();
    if offset + size > MAX_PACKET {
        return None;
    }
    out.extend_from_slice(&(number as u32).to_be_bytes());
    if !prefix.is_empty() {
        out.extend_from_slice(prefix);
    }
    out.extend_from_slice(frames);
    out.resize(offset + size - tag_len, 0);
    let (aad, body) = out.split_at_mut(offset + 4);
    let tag = keys.packet.encrypt_in_place(number, aad, body).ok()?;
    out.extend_from_slice(tag.as_ref());
    let (prefix, encrypted) = out.split_at_mut(offset + 4);
    let (fixed, pn) = prefix.split_at_mut(offset);
    keys.header
        .encrypt_in_place(
            encrypted.get(..keys.header.sample_len())?,
            &mut fixed[0],
            pn,
        )
        .ok()?;
    Some(())
}

/// 1-RTT key updates. Keep the next keys ready so unauthenticated
/// packets never trigger a key derivation. Header keys remain unchanged.
pub(super) struct KeyPhase {
    phase: bool,
    secrets: Secrets,
    next: PacketKeySet,
    sent: u64,
    first_sent: Option<u64>,
    // Until the peer confirms our local update the opposite bit still
    // denotes the previous keys. No further update is permitted meanwhile.
    previous: Option<Box<dyn PacketKey>>,
    failed: u64,
}

impl KeyPhase {
    pub(super) fn new(mut secrets: Secrets) -> Self {
        let next = secrets.next_packet_keys();
        Self {
            phase: false,
            secrets,
            next,
            sent: 0,
            first_sent: None,
            previous: None,
            failed: 0,
        }
    }

    #[cfg(test)]
    pub(super) fn open(
        &mut self,
        header: &Header<'_>,
        keys: &mut Keys,
        expected: u64,
    ) -> Option<(u64, Vec<u8>)> {
        let mut buf = header.protected.to_vec();
        let (number, frames) = self.open_in_place(header, &mut buf, keys, expected)?;
        Some((number, frames.to_vec()))
    }

    pub(super) fn open_in_place<'a>(
        &mut self,
        header: &Header<'_>,
        protected: &'a mut [u8],
        keys: &mut Keys,
        expected: u64,
    ) -> Option<(u64, &'a [u8])> {
        if header.level != Level::Application
            || header.zero_rtt()
            || self.failed >= keys.remote.packet.integrity_limit()
        {
            return None;
        }
        let Some(Decrypted::Packet(number, frames, changed)) = decrypt(
            header,
            protected,
            &keys.remote,
            expected,
            self.phase,
            Some(
                self.previous
                    .as_deref()
                    .unwrap_or(self.next.remote.as_ref()),
            ),
        ) else {
            self.failed += 1;
            return None;
        };
        if self.previous.is_some() {
            // Keep receiving in-flight packets protected before our update.
            // The first authenticated new-phase packet confirms the change.
            if !changed {
                if number < expected {
                    return None;
                }
                self.previous = None;
            }
        } else if changed {
            // No rollback to late packets from an earlier phase. Switch both
            // directions together before the caller acknowledges this packet.
            if number < expected {
                return None;
            }
            self.advance(keys);
        }
        Some((number, frames))
    }

    /// Install both directions together. A locally initiated update requires
    /// handshake confirmation and an ACK from the current phase (RFC 9001 §6.1).
    pub(super) fn advance(&mut self, keys: &mut Keys) -> Box<dyn PacketKey> {
        let update = std::mem::replace(&mut self.next, self.secrets.next_packet_keys());
        keys.local.packet = update.local;
        self.phase = !self.phase;
        self.sent = 0;
        self.first_sent = None;
        std::mem::replace(&mut keys.remote.packet, update.remote)
    }

    #[cfg(test)]
    pub(super) fn seal(
        &mut self,
        dcid: &[u8],
        number: u64,
        frames: &[u8],
        keys: &mut Keys,
        acknowledged: Option<u64>,
    ) -> Option<Vec<u8>> {
        let mut out = Vec::new();
        self.seal_into(dcid, number, (&[], frames), keys, acknowledged, &mut out)?;
        Some(out)
    }

    pub(super) fn seal_into(
        &mut self,
        dcid: &[u8],
        number: u64,
        frames: (&[u8], &[u8]),
        keys: &mut Keys,
        acknowledged: Option<u64>,
        out: &mut Vec<u8>,
    ) -> Option<()> {
        if self.failed >= keys.local.packet.integrity_limit() {
            return None;
        }
        // Only confirmed 1-RTT connections reach this path. Start early,
        // leaving a margin for pending ACKs. Never exceed the hard limit
        // even when no current-phase packet has been acknowledged.
        let limit = keys.local.packet.confidentiality_limit();
        if self.sent >= limit.saturating_sub(1024)
            && self.previous.is_none()
            && self
                .first_sent
                .zip(acknowledged)
                .is_some_and(|(first, ack)| ack >= first)
        {
            self.previous = Some(self.advance(keys));
        }
        if self.sent >= limit {
            return None;
        }
        encrypt(
            Level::Application,
            (dcid, &[]),
            number,
            frames,
            &keys.local,
            self.phase,
            out,
        )?;
        self.first_sent.get_or_insert(number);
        self.sent += 1;
        Some(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn packet_seals_ack_and_data_from_separate_slices() {
        let (mut server, mut keys, mut client, mut peer) =
            super::super::handshake::tests::confirmed_pair();
        let ack = &[2, 0, 0, 0, 0][..];
        let data = &[0x0f, 0, 0, 2, b'o', b'k'][..];
        let mut out = Vec::new();
        for (number, parts) in [(0, (ack, data)), (1, (ack, &[][..])), (2, (&[][..], data))] {
            server
                .seal_into(b"id", number, parts, &mut keys, None, &mut out)
                .unwrap();
            let header = parse(&out, 2).unwrap();
            assert_eq!(
                client.open(&header, &mut peer, number),
                Some((number, [parts.0, parts.1].concat()))
            );
        }
        assert!(
            server
                .seal_into(b"id", 3, (&[], &[]), &mut keys, None, &mut out)
                .is_none()
        );
        assert!(
            server
                .seal_into(
                    b"id",
                    4,
                    (ack, &vec![1; MAX_PACKET]),
                    &mut keys,
                    None,
                    &mut out
                )
                .is_none()
        );
        assert_eq!(server.sent, 3);
    }

    #[test]
    fn send_buffer_reuses_initial_storage_across_keys_and_shorter_packets() {
        let mut out = Vec::new();
        let keys = initial(b"original");
        seal_into(
            Level::Initial,
            b"client",
            b"server",
            0,
            (&[], &[1]),
            &keys.local,
            &mut out,
        )
        .unwrap();
        assert_eq!(out.len(), MIN_INITIAL);
        let storage = (out.as_ptr(), out.capacity());
        for id in [b"first".as_slice(), b"second".as_slice()] {
            let (mut server, mut keys, mut client, mut peer) =
                super::super::handshake::tests::confirmed_pair();
            for (number, frames) in [(0, [0x55; 1024].as_slice()), (1, &[1][..])] {
                server
                    .seal_into(id, number, (&[], frames), &mut keys, None, &mut out)
                    .unwrap();
                assert_eq!((out.as_ptr(), out.capacity()), storage);
                let header = parse(&out, id.len()).unwrap();
                assert_eq!(header.dcid, id);
                assert_eq!(
                    client.open(&header, &mut peer, number),
                    Some((number, frames.to_vec()))
                );
            }
        }
    }

    #[test]
    fn local_update_needs_a_current_phase_ack_and_preserves_in_flight_packets() {
        let (mut server, mut keys, mut client, mut peer) =
            super::super::handshake::tests::confirmed_pair();
        let limit = keys.local.packet.confidentiality_limit();
        server.sent = limit - 1;
        let old = client.seal(b"id", 0, &[1], &mut peer, None).unwrap();
        server.seal(b"id", 4, &[1], &mut keys, None).unwrap();
        assert!(!server.phase);
        assert!(server.seal(b"id", 5, &[1], &mut keys, Some(3)).is_none());
        // Once packet 4 was acknowledged, the next send needs fresh keys.
        let new = server
            .seal(b"id", 5, &[1], &mut keys, Some(4))
            .expect("advance before exhausting the send key");
        let header = parse(&new, 2).unwrap();
        assert_eq!(client.open(&header, &mut peer, 5), Some((5, vec![1])));
        assert!(client.phase);
        assert_eq!(server.sent, 1);
        assert_eq!(
            server.open(&parse(&old, 2).unwrap(), &mut keys, 0),
            Some((0, vec![1]))
        );
        assert!(server.phase);
        let reply = client.seal(b"id", 1, &[1], &mut peer, None).unwrap();
        assert!(
            server
                .open(&parse(&reply, 2).unwrap(), &mut keys, 1)
                .is_some()
        );
        assert!(server.previous.is_none());
        server.sent = limit - 1;
        server.seal(b"id", 6, &[1], &mut keys, Some(4)).unwrap();
        assert!(
            server.phase,
            "acknowledging an earlier phase must not authorize a second update"
        );
        server.seal(b"id", 7, &[1], &mut keys, Some(5)).unwrap();
        assert!(!server.phase);
    }

    #[test]
    fn lost_first_update_does_not_roll_back_or_discard_the_pending_receive_key() {
        let (mut server, mut keys, mut client, mut peer) =
            super::super::handshake::tests::confirmed_pair();
        let limit = keys.local.packet.confidentiality_limit();
        server.seal(b"id", 10, &[1], &mut keys, None).unwrap();
        server.sent = limit - 1024;
        let _lost = server.seal(b"id", 11, &[1], &mut keys, Some(10)).unwrap();
        assert!(server.phase);
        let old = client.seal(b"id", 2, &[1], &mut peer, None).unwrap();
        assert!(
            server
                .open(&parse(&old, 2).unwrap(), &mut keys, 0)
                .is_some()
        );
        let resent = server.seal(b"id", 12, &[1], &mut keys, Some(10)).unwrap();
        assert!(
            client
                .open(&parse(&resent, 2).unwrap(), &mut peer, 11)
                .is_some()
        );
        // A new phase cannot begin below an already authenticated old-phase
        // number, nor can a corrupt packet confirm our update.
        let mut bad = client.seal(b"id", 1, &[1], &mut peer, None).unwrap();
        assert!(
            server
                .open(&parse(&bad, 2).unwrap(), &mut keys, 3)
                .is_none()
        );
        *bad.last_mut().unwrap() ^= 1;
        assert!(
            server
                .open(&parse(&bad, 2).unwrap(), &mut keys, 3)
                .is_none()
        );
        assert!(server.previous.is_some());
        assert_eq!(server.sent, 2);
        let next = client.seal(b"id", 3, &[1], &mut peer, None).unwrap();
        assert!(
            server
                .open(&parse(&next, 2).unwrap(), &mut keys, 3)
                .is_some()
        );
        assert!(server.previous.is_none());
    }

    #[test]
    fn version_negotiation_swaps_ids_and_advertises_only_v1() {
        let mut probe = b"\xd0\x6b\x33\x43\xcf\x08original\x06client".to_vec();
        probe.resize(1200, 0);
        assert_eq!(
            negotiate(&probe).unwrap(),
            b"\xc0\0\0\0\0\x06client\x08original\0\0\0\x01"
        );
        assert!(negotiate(&probe[..1199]).is_none());
        probe[0] = 0x40;
        assert!(negotiate(&probe).is_none());
        probe[0] = 0xc0;
        probe[5] = 21;
        assert!(negotiate(&probe).is_none());
        probe[5] = 8;
        for version in [0u32, 1] {
            probe[1..5].copy_from_slice(&version.to_be_bytes());
            assert!(negotiate(&probe).is_none());
        }
    }

    #[test]
    fn varints_use_minimal_width_and_do_not_advance_on_truncation() {
        for (n, width) in [
            (0, 1),
            (63, 1),
            (64, 2),
            (16383, 2),
            (16384, 4),
            ((1 << 30) - 1, 4),
            (1 << 30, 8),
            (LIMIT - 1, 8),
        ] {
            let mut encoded = Vec::new();
            put(n, &mut encoded);
            assert_eq!(encoded.len(), width);
            for end in 0..width {
                let mut truncated = &encoded[..end];
                assert_eq!(varint(&mut truncated), None);
                assert_eq!(truncated, &encoded[..end]);
            }
            encoded.push(5);
            let mut remaining = encoded.as_slice();
            assert_eq!(varint(&mut remaining), Some(n));
            assert_eq!(remaining, &[5]);
        }
        assert_eq!(varint(&mut &[0x40, 1][..]), Some(1));
        assert_eq!(varint(&mut &[0x7b, 0xbd][..]), Some(15293));
    }

    #[test]
    fn number_recovery_wraps_and_preserves_the_62_bit_range() {
        assert_eq!(expand(0xa82f30eb, &[0x9b, 0x32]), Some(0xa82f9b32));
        assert_eq!(expand(0, &[255]), Some(255));
        assert_eq!(expand(128, &[0]), Some(256));
        assert_eq!(expand(256, &[255]), Some(255));
        assert_eq!(expand(256, &[128]), Some(384));
        assert_eq!(expand(1 << 32, &[0, 0, 0, 1]), Some((1 << 32) + 1));
        assert_eq!(expand(LIMIT - 1, &[0]), Some(LIMIT - 256));
        assert_eq!(expand(LIMIT, &[1]), None);
    }

    #[test]
    fn rfc_9001_appendix_a3_server_initial() {
        // Public QUIC v1 test vector. The server chose a two-byte packet
        // number and zero-length destination CID. The original client DCID
        // still determines both directions of Initial protection.
        let encoded = concat!(
            "cf000000010008f067a5502a4262b5004075c0d95a482cd0991cd25b0aac406a",
            "5816b6394100f37a1c69797554780bb38cc5a99f5ede4cf73c3ec2493a1839b3",
            "dbcba3f6ea46c5b7684df3548e7ddeb9c3bf9c73cc3f3bded74b562bfb19fb84",
            "022f8ef4cdd93795d77d06edbb7aaf2f58891850abbdca3d20398c276456cbc4",
            "2158407dd074ee"
        );
        let wire: Vec<_> = (0..encoded.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&encoded[i..i + 2], 16).unwrap())
            .collect();
        let keys = initial(&0x8394_c8f0_3e51_5708u64.to_be_bytes());
        let header = parse(&wire, 8).unwrap();
        assert!(header.dcid.is_empty());
        assert_eq!(header.scid, 0xf067_a550_2a42_62b5u64.to_be_bytes());
        assert!(header.token.is_empty());
        let (number, payload) = open(&header, &keys.local, 0).unwrap();
        assert_eq!(number, 1);
        assert_eq!(payload.len(), 99);
        assert_eq!(&payload[..9], &[2, 0, 0, 0, 0, 6, 0, 0x40, 90]);
        assert!(open(&header, &keys.remote, 0).is_none());
        for len in 0..wire.len() {
            assert!(parse(&wire[..len], 8).is_none());
        }
    }

    #[test]
    fn opening_preserves_payload_at_every_packet_number_width() {
        let dcid = [5; MAX_CID];
        let keys = initial(&dcid).remote;
        let plain = [1, 1, 1, 0];
        // Unlike the server's fixed-width encoder, a peer can put the first
        // three ciphertext bytes inside the four-byte unmasking window.
        for width in 1..=4 {
            for long in [false, true] {
                let number = 0x1234_5670 + width as u64 + 8 * u64::from(long);
                let mut wire = Vec::new();
                if long {
                    wire.extend([0xc0 | (width - 1) as u8, 0, 0, 0, 1, dcid.len() as u8]);
                    wire.extend(dcid);
                    wire.push(0); // empty source CID
                    put(96, &mut wire);
                    wire.extend([7; 96]); // token exceeds inline header space
                    put(
                        (width + plain.len() + keys.packet.tag_len()) as u64,
                        &mut wire,
                    );
                } else {
                    wire.push(0x40 | (width - 1) as u8);
                    wire.extend(dcid);
                }
                let offset = wire.len();
                wire.extend_from_slice(&number.to_be_bytes()[8 - width..]);
                let mut body = plain.to_vec();
                let tag = keys
                    .packet
                    .encrypt_in_place(number, &wire, &mut body)
                    .unwrap();
                body.extend_from_slice(tag.as_ref());
                let sample = &body[4 - width..][..keys.header.sample_len()];
                let (prefix, pn) = wire.split_at_mut(offset);
                keys.header
                    .encrypt_in_place(sample, &mut prefix[0], pn)
                    .unwrap();
                wire.extend(body);
                let decode = |bytes: &[u8]| open(&parse(bytes, dcid.len())?, &keys, number);
                assert_eq!(decode(&wire), Some((number, plain.to_vec())));
                for end in 0..wire.len() {
                    assert!(
                        decode(&wire[..end]).is_none(),
                        "width={width}, long={long}, end={end}"
                    );
                }

                // The plaintext must alias this datagram at the actual
                // packet-number width, including widths below four.
                let body_start = wire[offset + width..].as_ptr();
                let (header, protected, rest) = split_packet(&mut wire, dcid.len()).unwrap();
                assert!(rest.is_empty());
                let (pn, frames) = open_in_place(&header, protected, &keys, number).unwrap();
                assert_eq!(pn, number);
                assert_eq!(frames.as_ptr(), body_start);
                assert_eq!(frames, plain);
            }
        }
    }

    #[test]
    fn coalesced_packets_are_authenticated_independently_and_padding_is_protected() {
        let dcid = b"testdcid";
        let scid = b"testscid";
        let levels = [Level::Initial, Level::Handshake, Level::Application];
        let keys = initial(dcid);
        let mut datagram = Vec::new();
        for level in levels {
            let packet = seal(level, dcid, scid, level as u64, &[1], &keys.remote).unwrap();
            if level == Level::Initial {
                assert_eq!(packet.len(), MIN_INITIAL);
            }
            datagram.extend_from_slice(&packet);
        }
        // Success and failure both leave the following packet untouched.
        for (direction, accepted) in [(&keys.remote, true), (&keys.local, false)] {
            let mut wire = datagram.clone();
            let (header, protected, next) = split_packet(&mut wire, dcid.len()).unwrap();
            let result = open_in_place(&header, protected, direction, 0);
            assert_eq!(result.is_some(), accepted);
            assert_eq!(next, &datagram[MIN_INITIAL..]);
        }

        let mut remaining = datagram.as_slice();
        for level in levels {
            let header = parse(remaining, dcid.len()).unwrap();
            assert_eq!(header.level, level);
            assert_eq!(header.dcid, dcid);
            let (pn, frames) = open(&header, &keys.remote, 0).unwrap();
            assert_eq!(pn, level as u64);
            assert_eq!(frames[0], 1);
            assert!(frames[1..].iter().all(|&b| b == 0));
            let mut corrupt = remaining[..header.len].to_vec();
            *corrupt.last_mut().unwrap() ^= 1;
            assert!(open(&parse(&corrupt, dcid.len()).unwrap(), &keys.remote, 0).is_none());
            remaining = &remaining[header.len..];
        }
        assert!(remaining.is_empty());
    }

    #[test]
    fn malformed_headers_cannot_borrow_samples_from_following_packets() {
        let mut raw = vec![0xc0, 0, 0, 0, 1, 0, 0, 1, 7, 20];
        raw.extend([0; 60]);
        let header = parse(&raw, 8).unwrap();
        assert_eq!(header.token, &[7]);
        assert_eq!(header.len, 30);
        for (index, bad) in [
            (0, 0x80),
            (0, 0xd0),
            (0, 0xf0),
            (4, 2),
            (5, 21),
            (6, 21),
            (7, 63),
            (9, 19),
            (9, 63),
        ] {
            let mut packet = raw.clone();
            packet[index] = bad;
            assert!(parse(&packet, 8).is_none(), "{index}, {bad}");
        }
        assert!(parse(&[0x40; 40], 21).is_none());
        assert!(parse(&[0x40; 20], 0).is_none());
    }
}
