//! QUIC v1 transport parameters exchanged in TLS extension 0x39 (RFC 9000 §18).
use super::flows::{CONNECTION_WINDOW, WINDOW};
use super::packet::{put, varint};
use std::collections::BTreeSet;

fn bytes(out: &mut Vec<u8>, id: u64, value: &[u8]) {
    put(id, out);
    put(value.len() as u64, out);
    out.extend_from_slice(value);
}

fn integer(out: &mut Vec<u8>, id: u64, value: u64) {
    put(id, out);
    // A single varint occupies at most eight bytes, so its length always
    // fits in one byte.
    let index = out.len();
    out.push(0);
    put(value, out);
    out[index] = (out.len() - index - 1) as u8;
}

pub(super) fn server(
    odcid: &[u8],
    scid: &[u8],
    idle_ms: u64,
    bidi_streams: usize,
    bidi_window: u64,
) -> Vec<u8> {
    let mut out = Vec::with_capacity(96);
    bytes(&mut out, 0, odcid);
    integer(&mut out, 1, idle_ms);
    integer(&mut out, 3, 1472); // max_udp_payload_size
    integer(&mut out, 4, CONNECTION_WINDOW); // initial_max_data
    integer(&mut out, 6, bidi_window); // initial_max_stream_data_bidi_remote
    integer(&mut out, 7, WINDOW); // initial_max_stream_data_uni
    integer(&mut out, 8, bidi_streams as u64); // initial_max_streams_bidi
    integer(&mut out, 9, 8); // initial_max_streams_uni
    integer(&mut out, 11, 25); // max_ack_delay in milliseconds
    integer(&mut out, 14, super::cid::PEER_LIMIT as u64); // active_connection_id_limit
    bytes(&mut out, 15, scid);
    out
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Peer {
    pub(super) max_data: u64,
    pub(super) bidi_data: u64,
    pub(super) uni_data: u64,
    pub(super) uni_streams: u64,
    pub(super) idle_ms: u64,
    pub(super) ack_delay_exponent: u8,
    pub(super) max_ack_delay: u64,
}

impl Default for Peer {
    fn default() -> Self {
        Self {
            max_data: 0,
            bidi_data: 0,
            uni_data: 0,
            uni_streams: 0,
            idle_ms: 0,
            ack_delay_exponent: 3,
            max_ack_delay: 25,
        }
    }
}

fn parameter<'a>(input: &mut &'a [u8]) -> Option<(u64, &'a [u8])> {
    let id = varint(input)?;
    let len = usize::try_from(varint(input)?).ok()?;
    let (value, rest) = input.split_at_checked(len)?;
    *input = rest;
    Some((id, value))
}

fn number(mut value: &[u8]) -> Option<u64> {
    let n = varint(&mut value)?;
    value.is_empty().then_some(n)
}

pub(super) fn client(mut params: &[u8], scid: &[u8]) -> Option<Peer> {
    if scid.len() > 20 || params.len() > usize::from(u16::MAX) {
        return None;
    }
    let mut peer = Peer::default();
    let mut seen = BTreeSet::new();
    while !params.is_empty() {
        let (id, value) = parameter(&mut params)?;
        if !seen.insert(id) {
            return None;
        }
        match id {
            0 | 2 | 13 | 16 => return None, // server-only
            1 => peer.idle_ms = number(value)?,
            3 if !(1200..=65_527).contains(&number(value)?) => return None,
            4 => peer.max_data = number(value)?,
            // The server writes on client-initiated bidirectional streams.
            // Validate the opposite direction's limit as well.
            5 => peer.bidi_data = number(value)?,
            6 => {
                number(value)?;
            }
            7 => peer.uni_data = number(value)?,
            8 | 9 => {
                let count = number(value)?;
                if count > 1 << 60 {
                    return None;
                }
                if id == 9 {
                    peer.uni_streams = count;
                }
            }
            10 => {
                peer.ack_delay_exponent = u8::try_from(number(value)?).ok().filter(|&v| v <= 20)?;
            }
            11 => peer.max_ack_delay = number(value).filter(|&v| v < 1 << 14)?,
            12 if !value.is_empty() => return None,
            14 if number(value)? < 2 => return None,
            15 if value != scid => return None,
            _ => {} // Unknown parameters, including GREASE, are opaque.
        }
    }
    seen.contains(&15).then_some(peer)
}

#[cfg(test)]
mod tests {
    use super::super::DEFAULT_CONCURRENT_BIDI_STREAMS;
    use super::*;
    use std::collections::BTreeMap;

    #[test]
    fn server_advertises_the_receive_limits_and_both_connection_ids() {
        check_server_parameters(65_536);
        check_server_parameters(super::super::flows::SHARED_WINDOW);
    }

    fn check_server_parameters(bidi_window: u64) {
        let encoded = server(
            b"original",
            b"server",
            10_000,
            DEFAULT_CONCURRENT_BIDI_STREAMS,
            bidi_window,
        );
        let mut remaining = encoded.as_slice();
        let mut values = BTreeMap::new();
        while !remaining.is_empty() {
            let (id, value) = parameter(&mut remaining).unwrap();
            assert!(values.insert(id, value).is_none());
        }
        assert_eq!(values.remove(&0).unwrap(), b"original");
        assert_eq!(values.remove(&15).unwrap(), b"server");
        assert!(!values.contains_key(&12), "active migration is supported");
        for (id, value) in [
            (1, 10_000),
            (3, 1472),
            (4, 524_288),
            (6, bidi_window),
            (7, 65_536),
            (8, 128),
            (9, 8),
            (11, 25),
            (14, 4),
        ] {
            assert_eq!(number(values.remove(&id).unwrap()), Some(value));
        }
        assert!(values.is_empty());
    }

    #[test]
    fn client_requires_matching_scid_and_applies_directional_stream_limits() {
        assert_eq!(client(&[15, 0], &[]), Some(Peer::default()));
        assert_eq!(client(&[], &[]), None);
        assert_eq!(client(&[15, 0], b"client"), None);
        let mut params = Vec::new();
        for (id, value) in [
            (1, 8192),
            (3, 1200),
            (4, 65536),
            (5, 100),
            (6, 234),
            (7, 32768),
            (8, 1 << 60),
            (9, 3),
            (10, 20),
            (11, 16383),
            (14, 2),
        ] {
            integer(&mut params, id, value);
        }
        bytes(&mut params, 12, &[]);
        bytes(&mut params, 27, &[255]); // unknown value need not be a valid varint
        bytes(&mut params, 15, b"client");
        for n in 0..params.len() {
            assert!(client(&params[..n], b"client").is_none());
        }
        assert_eq!(
            client(&params, b"client"),
            Some(Peer {
                idle_ms: 8192,
                max_data: 65536,
                bidi_data: 100,
                uni_data: 32768,
                uni_streams: 3,
                ack_delay_exponent: 20,
                max_ack_delay: 16383,
            })
        );
        bytes(&mut params, 27, &[]);
        assert!(client(&params, b"client").is_none());
    }

    #[test]
    fn invalid_ranges_framing_duplicates_and_server_parameters_fail_closed() {
        for (id, value) in [
            (3, 1199),
            (3, 65_528),
            (8, (1 << 60) + 1),
            (9, (1 << 60) + 1),
            (10, 21),
            (10, 256),
            (11, 16384),
            (14, 1),
        ] {
            let mut params = vec![15, 0];
            integer(&mut params, id, value);
            assert!(client(&params, &[]).is_none(), "id={id}");
        }
        for suffix in [
            &[0, 0][..],
            &[2, 0],
            &[13, 0],
            &[16, 0],
            &[12, 1, 0],
            &[5, 2, 1, 0],
            &[6, 1, 64],
            &[15, 0],
            &[0x40, 15, 0],
            &[27, 63],
        ] {
            let mut params = vec![15, 0];
            params.extend_from_slice(suffix);
            assert!(client(&params, &[]).is_none(), "{suffix:?}");
        }
    }
}
