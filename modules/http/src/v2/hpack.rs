//! HPACK for one HTTP/2 connection. Only the request decoder maintains a
//! dynamic table. Return ordered octets so the message layer can reject
//! duplicates, malformed names and misplaced pseudo-fields itself.

use crate::Header;
use crate::types::MAX_HEADERS;
use std::borrow::Cow;
use std::collections::VecDeque;

const TABLE_LIMIT: usize = 4096;
const OVERHEAD: usize = 32;
const MAX_PSEUDO: usize = 4;
// Up to 4 KiB of octets, plus at most 128 table slots including spare
// capacity (two boxed slices per slot on a 64-bit target).
pub(super) const DECODER_RESERVE: usize = 2 * TABLE_LIMIT;
type Fields = Vec<(Vec<u8>, Vec<u8>)>;

// RFC 7541, Appendix A. Wire indices start at one.
const STATIC: [(&[u8], &[u8]); 61] = [
    (b":authority", b""),
    (b":method", b"GET"),
    (b":method", b"POST"),
    (b":path", b"/"),
    (b":path", b"/index.html"),
    (b":scheme", b"http"),
    (b":scheme", b"https"),
    (b":status", b"200"),
    (b":status", b"204"),
    (b":status", b"206"),
    (b":status", b"304"),
    (b":status", b"400"),
    (b":status", b"404"),
    (b":status", b"500"),
    (b"accept-charset", b""),
    (b"accept-encoding", b"gzip, deflate"),
    (b"accept-language", b""),
    (b"accept-ranges", b""),
    (b"accept", b""),
    (b"access-control-allow-origin", b""),
    (b"age", b""),
    (b"allow", b""),
    (b"authorization", b""),
    (b"cache-control", b""),
    (b"content-disposition", b""),
    (b"content-encoding", b""),
    (b"content-language", b""),
    (b"content-length", b""),
    (b"content-location", b""),
    (b"content-range", b""),
    (b"content-type", b""),
    (b"cookie", b""),
    (b"date", b""),
    (b"etag", b""),
    (b"expect", b""),
    (b"expires", b""),
    (b"from", b""),
    (b"host", b""),
    (b"if-match", b""),
    (b"if-modified-since", b""),
    (b"if-none-match", b""),
    (b"if-range", b""),
    (b"if-unmodified-since", b""),
    (b"last-modified", b""),
    (b"link", b""),
    (b"location", b""),
    (b"max-forwards", b""),
    (b"proxy-authenticate", b""),
    (b"proxy-authorization", b""),
    (b"range", b""),
    (b"referer", b""),
    (b"refresh", b""),
    (b"retry-after", b""),
    (b"server", b""),
    (b"set-cookie", b""),
    (b"strict-transport-security", b""),
    (b"transfer-encoding", b""),
    (b"user-agent", b""),
    (b"vary", b""),
    (b"via", b""),
    (b"www-authenticate", b""),
];

fn huffman(bytes: &[u8], limit: usize) -> Result<Option<Vec<u8>>, ()> {
    use crate::huffman::{Error, Overflow, decode};
    match decode(bytes, limit, Overflow::Validate) {
        Ok(value) => Ok(Some(value)),
        Err(Error::TooLarge) => Ok(None),
        Err(Error::Invalid) => Err(()),
    }
}

fn octet(input: &mut &[u8]) -> Result<u8, ()> {
    let (&byte, rest) = input.split_first().ok_or(())?;
    *input = rest;
    Ok(byte)
}

// All indices, lengths and size updates here fit in 32 bits. Bound the
// continuation count as well, including strings of redundant zero groups.
fn integer(input: &mut &[u8], prefix: u8) -> Result<usize, ()> {
    let mask = (1 << prefix) - 1;
    let mut value = u32::from(octet(input)? & mask);
    if value < u32::from(mask) {
        return Ok(value as usize);
    }
    for shift in (0..32).step_by(7) {
        let byte = octet(input)?;
        let part = u32::from(byte & 127);
        if part > u32::MAX >> shift {
            return Err(());
        }
        value = value.checked_add(part << shift).ok_or(())?;
        if byte < 128 {
            return Ok(value as usize);
        }
    }
    Err(())
}

fn literal<'a>(input: &mut &'a [u8], limit: usize) -> Result<Option<Cow<'a, [u8]>>, ()> {
    let compressed = input.first().ok_or(())? & 128 != 0;
    let length = integer(input, 7)?;
    let (data, rest) = input.split_at_checked(length).ok_or(())?;
    *input = rest;
    if compressed {
        Ok(huffman(data, limit)?.map(Cow::Owned))
    } else {
        Ok((length <= limit).then_some(Cow::Borrowed(data)))
    }
}

struct Entry {
    name: Box<[u8]>,
    value: Box<[u8]>,
}

pub(super) struct Decoder {
    table: VecDeque<Entry>,
    size: usize,
    capacity: usize,
}

impl Default for Decoder {
    fn default() -> Self {
        Self {
            table: VecDeque::new(),
            size: 0,
            capacity: TABLE_LIMIT,
        }
    }
}

impl Decoder {
    fn lookup(&self, index: usize) -> Result<(&[u8], &[u8]), ()> {
        let offset = index.checked_sub(1).ok_or(())?;
        if let Some(pair) = STATIC.get(offset) {
            return Ok(*pair);
        }
        let entry = self.table.get(offset - STATIC.len()).ok_or(())?;
        Ok((&entry.name, &entry.value))
    }

    fn evict_to(&mut self, limit: usize) {
        while self.size > limit {
            let old = self.table.pop_back().expect("positive table size");
            self.size -= OVERHEAD + old.name.len() + old.value.len();
        }
    }

    // At most two initial updates: the smallest intervening capacity,
    // followed by the final one. Updates after the first field are invalid.
    fn resize(&mut self, block: &mut &[u8]) -> Result<(), ()> {
        for i in 0..2 {
            if block.first().is_none_or(|b| b & 0xe0 != 0x20) {
                break;
            }
            let size = integer(block, 5)?;
            if size > TABLE_LIMIT || (i != 0 && size < self.capacity) {
                return Err(());
            }
            self.capacity = size;
            self.evict_to(size);
        }
        Ok(())
    }

    /// None means the decoded list exceeded the HTTP limit. Continue
    /// processing all representations so later streams can use the table.
    /// A decoding error instead terminates the connection.
    pub(super) fn decode(&mut self, mut block: &[u8], limit: usize) -> Result<Option<Fields>, ()> {
        self.resize(&mut block)?;
        let mut fields = Vec::new();
        let mut pseudo = 0;
        let mut left = Some(limit);
        while let Some(&tag) = block.first() {
            let insert = tag & 0xc0 == 0x40;
            let (name, value) = if tag & 0x80 != 0 {
                let (n, v) = self.lookup(integer(&mut block, 7)?)?;
                if left.is_none() {
                    continue;
                }
                (Cow::Borrowed(n), Cow::Borrowed(v))
            } else {
                if tag & 0xe0 == 0x20 {
                    return Err(());
                }
                // A literal without indexing and a never-indexed literal have
                // the same wire layout. Neither mutates the decoder table.
                let index = integer(&mut block, if insert { 6 } else { 4 })?;
                let table = if insert { self.capacity } else { 0 };
                let cap = left.unwrap_or(0).max(table).saturating_sub(OVERHEAD);
                let name = if index == 0 {
                    literal(&mut block, cap)?
                } else {
                    Some(Cow::Borrowed(self.lookup(index)?.0))
                };
                let available = name.as_ref().map_or(0, |n| cap.saturating_sub(n.len()));
                let value = literal(&mut block, available)?;
                let (Some(n), Some(v)) = (name, value) else {
                    // Too large both for the list and for insertion. RFC 7541
                    // section 4.4 still requires emptying the dynamic table.
                    if insert {
                        self.evict_to(0);
                    }
                    left = None;
                    continue;
                };
                (n, v)
            };

            let cost = OVERHEAD + name.len() + value.len();
            left = left.and_then(|n| n.checked_sub(cost));
            if left.is_some() {
                if name.starts_with(b":") {
                    pseudo += 1;
                } else if fields.len() - pseudo == MAX_HEADERS {
                    left = None;
                }
            }
            if left.is_some() {
                // Keep the first offending pseudo-field for the message
                // layer's stream PROTOCOL_ERROR, then validate HPACK only.
                if pseudo > MAX_PSEUDO {
                    left = None;
                }
                if !insert {
                    fields.push((name.into_owned(), value.into_owned()));
                    continue;
                }
                fields.push((name.to_vec(), value.to_vec()));
            }
            if !insert {
                continue;
            }
            if cost <= self.capacity {
                // The indexed name can point into the very entry evicted.
                let entry = Entry {
                    name: name.into_owned().into_boxed_slice(),
                    value: value.into_owned().into_boxed_slice(),
                };
                self.evict_to(self.capacity - cost);
                self.table.push_front(entry);
                self.size += cost;
            } else {
                self.evict_to(0);
            }
        }
        Ok((left.is_some() || pseudo > MAX_PSEUDO).then_some(fields))
    }
}

fn put_integer(out: &mut Vec<u8>, value: usize, prefix: u8) {
    let mask = (1usize << prefix) - 1;
    out.push(value.min(mask) as u8);
    if value >= mask {
        let mut rest = value - mask;
        while rest >= 128 {
            out.push((rest as u8 & 127) | 128);
            rest >>= 7;
        }
        out.push(rest as u8);
    }
}

fn put_value(out: &mut Vec<u8>, value: &[u8]) {
    put_integer(out, value.len(), 7);
    out.extend_from_slice(value);
}

/// Responses use the static table and literal fields without indexing.
/// Connections can send independently prepared responses in any order.
pub(super) fn encode(status: u16, headers: &[Header]) -> Vec<u8> {
    let mut out = Vec::new();
    let status = status.to_string();
    if let Some(i) = STATIC
        .iter()
        .position(|&(n, v)| n == b":status" && v == status.as_bytes())
    {
        out.push(0x80 | (i + 1) as u8);
    } else {
        out.push(8); // Literal with indexed name :status.
        put_value(&mut out, status.as_bytes());
    }
    for header in headers {
        let name = header.name.as_bytes();
        let first = out.len();
        if let Some(i) = STATIC
            .iter()
            .position(|&(n, _)| n.eq_ignore_ascii_case(name))
        {
            put_integer(&mut out, i + 1, 4);
        } else {
            out.push(0);
            put_integer(&mut out, name.len(), 7);
            out.extend(name.iter().map(u8::to_ascii_lowercase));
        }
        if crate::fields::sensitive(name) {
            // RFC 7541 §6.2.3 uses the same four-bit prefix as an ordinary
            // literal but requires intermediaries to preserve this property.
            out[first] |= 0x10;
        }
        put_value(&mut out, header.value.as_bytes());
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pair(name: &str, value: &str) -> (Vec<u8>, Vec<u8>) {
        (name.as_bytes().to_vec(), value.as_bytes().to_vec())
    }

    #[test]
    fn rfc_7541_c4_huffman_requests_share_the_decoder_table() {
        let mut d = Decoder::default();
        let first = b"\x82\x86\x84\x41\x8c\xf1\xe3\xc2\xe5\xf2\x3a\x6b\xa0\xab\x90\xf4\xff";
        let second = b"\x82\x86\x84\xbe\x58\x86\xa8\xeb\x10\x64\x9c\xbf";
        let third = b"\x82\x87\x85\xbf\x40\x88\x25\xa8\x49\xe9\x5b\xa9\x7d\x7f\x89\x25\xa8\x49\xe9\x5b\xb8\xe8\xb4\xbf";
        let mut want = vec![
            pair(":method", "GET"),
            pair(":scheme", "http"),
            pair(":path", "/"),
            pair(":authority", "www.example.com"),
        ];
        assert_eq!(d.decode(first, 1024).unwrap().unwrap(), want);
        want.push(pair("cache-control", "no-cache"));
        assert_eq!(d.decode(second, 1024).unwrap().unwrap(), want);
        want[1] = pair(":scheme", "https");
        want[2] = pair(":path", "/index.html");
        want[4] = pair("custom-key", "custom-value");
        assert_eq!(d.decode(third, 1024).unwrap().unwrap(), want);
    }

    #[test]
    fn over_limit_still_validates_and_synchronizes_dynamic_entries() {
        let mut d = Decoder::default();
        assert_eq!(
            d.decode(&[0x82], 42),
            Ok(Some(vec![pair(":method", "GET")]))
        );
        assert_eq!(d.decode(b"\x82\x40\x01x\x01a\x7e\x01b", 41), Ok(None));
        assert_eq!(
            d.decode(&[0xbe, 0xbf, 0xbe], 102),
            Ok(Some(vec![pair("x", "b"), pair("x", "a"), pair("x", "b")]))
        );
        // Even discarded literal bytes must have valid Huffman padding.
        assert_eq!(d.decode(b"\x82\x01\x81\x00", 1), Err(()));
    }

    #[test]
    fn regular_fields_and_pseudo_fields_have_separate_count_limits() {
        let mut d = Decoder::default();
        let mut block = b"\x82\x86\x84\x01\x01a".to_vec();
        block.resize(block.len() + MAX_HEADERS, 0x90);
        assert_eq!(
            d.decode(&block, 65536).unwrap().unwrap().len(),
            MAX_HEADERS + 4
        );
        block.push(0x90);
        block.extend_from_slice(b"\x40\x01x\x01y");
        assert!(matches!(d.decode(&block, 65536), Ok(None)));
        assert_eq!(d.decode(&[0xbe], 34), Ok(Some(vec![pair("x", "y")])));
        block.extend_from_slice(b"\x01\x81\x00");
        assert_eq!(d.decode(&block, 65536), Err(()));
    }

    #[test]
    fn fifth_pseudo_field_preserves_the_stream_error_and_stops_retention() {
        let mut d = Decoder::default();
        let mut block = b"\x82\x86\x84\x01\x01a".to_vec();
        block.resize(1024, 0x84);
        block.extend_from_slice(b"\x40\x01x\x01y");
        let fields = d.decode(&block, 65536).unwrap().unwrap();
        assert_eq!(fields.len(), 5);
        assert_eq!(fields[4], pair(":path", "/"));
        assert_eq!(
            super::super::message::request(fields, false, &crate::HttpConfig::default()),
            Err(super::super::message::PROTOCOL_ERROR)
        );
        assert_eq!(d.decode(&[0xbe], 34), Ok(Some(vec![pair("x", "y")])));
        block.push(0x80);
        assert_eq!(d.decode(&block, 65536), Err(()));
    }

    #[test]
    fn table_resize_evicts_oldest_and_can_use_an_evicted_name() {
        let mut d = Decoder::default();
        // Limit to 34 bytes, holding a single one-byte name/value pair.
        let block = b"\x3f\x03\x40\x01x\x01a\x7e\x01b\xbe";
        assert_eq!(
            d.decode(block, 1024),
            Ok(Some(vec![pair("x", "a"), pair("x", "b"), pair("x", "b")]))
        );
        // Oversize insertions are still delivered, but empty the table.
        assert_eq!(
            d.decode(b"\x7e\x02cc", 1024),
            Ok(Some(vec![pair("x", "cc")]))
        );
        assert_eq!(d.decode(&[0xbe], 1024), Err(()));
    }

    #[test]
    fn full_table_keeps_the_newest_entries_across_multibyte_indices() {
        let mut d = Decoder::default();
        let mut block = Vec::new();
        // 120 entries of 34 bytes fit in the default table.
        for value in 0..=120 {
            block.extend_from_slice(&[0x40, 1, b'x', 1, value]);
        }
        assert_eq!(d.decode(&block, 0), Ok(None));
        assert_eq!(
            d.decode(&[0xbe, 0xff, 54], 68),
            Ok(Some(vec![(vec![b'x'], vec![120]), (vec![b'x'], vec![1])]))
        );
        // Even when neither retained nor emitted, an oversized indexed
        // literal clears the prior table.
        let mut excess = vec![0x7e, 0x7f, 0x81, 0x1f];
        excess.resize(excess.len() + 4096, b'v');
        assert_eq!(d.decode(&excess, 12), Ok(None));
        assert_eq!(d.decode(&[0xbe], 1024), Err(()));
    }

    #[test]
    fn every_integer_prefix_round_trips_at_the_continuation_boundaries() {
        for prefix in [4, 5, 6, 7] {
            let max = (1usize << prefix) - 1;
            for value in [0, max - 1, max, max + 127, max + 128, u32::MAX as usize] {
                let mut bytes = Vec::new();
                put_integer(&mut bytes, value, prefix);
                let mut input = bytes.as_slice();
                assert_eq!(integer(&mut input, prefix), Ok(value));
                assert!(input.is_empty());
            }
        }
        for mut bytes in [
            &[0x7f, 0xff, 0xff, 0xff, 0xff, 0x0f][..],
            &[0x7f, 0x80, 0x80, 0x80, 0x80, 0x80, 0x00],
        ] {
            assert_eq!(integer(&mut bytes, 7), Err(()));
        }
    }

    #[test]
    fn two_initial_size_updates_are_allowed_with_the_smallest_first() {
        let mut d = Decoder::default();
        let reset = b"\x20\x3f\xe1\x1f\x40\x01x\x01y";
        assert_eq!(d.decode(reset, 0), Ok(None));
        assert_eq!(d.decode(&[0xbe], 34), Ok(Some(vec![pair("x", "y")])));
        assert_eq!(d.decode(&[0x20], 0), Ok(Some(Vec::new())));
        assert_eq!(d.decode(&[0xbe], 34), Err(()));
    }

    #[test]
    fn invalid_references_lengths_integers_padding_and_updates_are_compression_errors() {
        let invalid: &[&[u8]] = &[
            &[0x80],
            &[0xbe],
            &[0x7f, 0, 0],
            &[0xff],
            &[0x40],
            &[0, 2, b'x'],
            &[1, 2, b'x'],
            &[1, 0x7f],
            &[0x3f, 0xff, 0xff, 0xff, 0xff, 0x10],
            &[1, 0x81, 0xff],
            &[1, 0x81, 0x00],
            &[1, 0x84, 0xff, 0xff, 0xff, 0xff],
            &[0x82, 0x20],
            &[0x21, 0x20],
            &[0x20, 0x21, 0x22],
            &[0x3f, 0xe2, 0x1f],
        ];
        for block in invalid {
            assert_eq!(
                Decoder::default().decode(block, 1024),
                Err(()),
                "{block:x?}"
            );
        }
    }

    #[test]
    fn never_indexed_literals_and_opaque_values_preserve_input_order() {
        let mut d = Decoder::default();
        let block = b"\x10\x01x\x01\xff\x00\x01x\x01a\x01\x81\x1f";
        assert_eq!(
            d.decode(block, 1024),
            Ok(Some(vec![
                (vec![b'x'], vec![255]),
                pair("x", "a"),
                pair(":authority", "a"),
            ]))
        );
        assert_eq!(d.decode(&[0xbe], 1024), Err(()));
    }

    #[test]
    fn never_index_credentials_on_subsequent_hops() {
        for name in [
            "Set-Cookie",
            "cookie",
            "authorization",
            "proxy-authorization",
        ] {
            let header = Header {
                name: name.into(),
                value: "opaque".into(),
            };
            let block = encode(200, &[header]);
            assert_eq!(block[1] & 0xf0, 0x10);
            assert_eq!(
                Decoder::default().decode(&block, 1024).unwrap().unwrap()[1],
                pair(&name.to_ascii_lowercase(), "opaque")
            );
        }
    }

    #[test]
    fn responses_have_static_status_and_names_but_no_dynamic_dependencies() {
        assert_eq!(encode(200, &[]), [0x88]);
        let value = "a".repeat(300);
        let fields = [
            Header {
                name: "Content-Type".into(),
                value: "text/plain".into(),
            },
            Header {
                name: "X-Id".into(),
                value: value.clone(),
            },
            Header {
                name: "X-Id".into(),
                value: "two".into(),
            },
        ];
        let encoded = encode(201, &fields);
        assert!(encoded.starts_with(b"\x08\x03201\x0f\x10\x0atext/plain\x00\x04x-id\x7f\xad\x01"));
        let mut d = Decoder::default();
        assert_eq!(
            d.decode(&encoded, 1024),
            Ok(Some(vec![
                pair(":status", "201"),
                pair("content-type", "text/plain"),
                pair("x-id", &value),
                pair("x-id", "two"),
            ]))
        );
        assert_eq!(d.decode(&[0xbe], 1024), Err(()));
    }
}
