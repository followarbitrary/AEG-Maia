//! HPACK for one HTTP/2 connection. Requests and responses use independent
//! tables. Return ordered octets so the message layer can reject duplicates,
//! malformed names and misplaced pseudo-fields itself.

use super::Fields;
use crate::Header;
use crate::fields::field_name;
use crate::types::MAX_HEADERS;
use std::borrow::Cow;
use std::collections::VecDeque;

const TABLE_LIMIT: usize = 4096;
const OVERHEAD: usize = 32;
// Extended CONNECT adds :protocol to the four usual request pseudo-fields.
const MAX_PSEUDO: usize = 5;
pub(super) const TABLES_RESERVE: usize = 2 * TABLE_LIMIT;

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

#[derive(Default)]
pub(super) struct Context {
    pub(super) decoder: Decoder,
    pub(super) encoder: Encoder,
}

impl Context {
    // The 32 bytes of HPACK overhead cover both boxed slices per live
    // entry. Spare deque slots can take us beyond the two 4 KiB tables.
    pub(super) fn extra_capacity(&self) -> usize {
        (self.decoder.table.retained() + self.encoder.table.retained())
            .saturating_sub(TABLES_RESERVE)
    }

    pub(super) fn compact(&mut self) {
        self.decoder.table.entries.shrink_to_fit();
        self.encoder.table.entries.shrink_to_fit();
    }
}

struct Table {
    entries: VecDeque<Entry>,
    size: usize,
    capacity: usize,
}

impl Default for Table {
    fn default() -> Self {
        Self {
            entries: VecDeque::new(),
            size: 0,
            capacity: TABLE_LIMIT,
        }
    }
}

impl Table {
    fn retained(&self) -> usize {
        self.size - OVERHEAD * self.entries.len() + size_of::<Entry>() * self.entries.capacity()
    }

    fn resize(&mut self, capacity: usize) {
        self.capacity = capacity;
        self.evict_to(capacity);
    }

    fn insert(&mut self, entry: Entry) {
        let cost = OVERHEAD + entry.name.len() + entry.value.len();
        self.evict_to(self.capacity - cost);
        self.entries.push_front(entry);
        self.size += cost;
    }

    fn evict_to(&mut self, limit: usize) {
        while self.size > limit {
            self.evict_oldest();
        }
    }

    fn evict_oldest(&mut self) -> Entry {
        let old = self.entries.pop_back().expect("positive table size");
        self.size -= OVERHEAD + old.name.len() + old.value.len();
        old
    }

    // The source can be evicted by this very insertion. Move its name
    // instead of repeatedly copying it, even on discarded header lists.
    fn name_for_insert(&mut self, source: usize, cost: usize) -> Box<[u8]> {
        while self.size > self.capacity - cost {
            let old = self.evict_oldest();
            if self.entries.len() == source {
                // insert() will finish evicting any remaining entries.
                return old.name;
            }
        }
        self.entries[source].name.clone()
    }
}

#[derive(Default)]
pub(super) struct Decoder {
    table: Table,
}

impl Decoder {
    pub(super) fn buffered_bytes(&self) -> usize {
        self.table.retained()
    }

    fn lookup(&self, index: usize) -> Result<(&[u8], &[u8]), ()> {
        let offset = index.checked_sub(1).ok_or(())?;
        if let Some(pair) = STATIC.get(offset) {
            return Ok(*pair);
        }
        let entry = self.table.entries.get(offset - STATIC.len()).ok_or(())?;
        Ok((&entry.name, &entry.value))
    }

    // At most two initial updates: the smallest intervening capacity,
    // followed by the final one. Updates after the first field are invalid.
    fn resize(&mut self, block: &mut &[u8]) -> Result<(), ()> {
        for i in 0..2 {
            if block.first().is_none_or(|b| b & 0xe0 != 0x20) {
                break;
            }
            let size = integer(block, 5)?;
            if size > TABLE_LIMIT || (i != 0 && size < self.table.capacity) {
                return Err(());
            }
            self.table.resize(size);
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
        let mut pseudo_limit = MAX_PSEUDO - 1;
        let mut left = Some(limit);
        while let Some(&tag) = block.first() {
            let insert = tag & 0xc0 == 0x40;
            let mut name_index = 0;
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
                name_index = integer(&mut block, if insert { 6 } else { 4 })?;
                let table = if insert { self.table.capacity } else { 0 };
                let cap = left.unwrap_or(0).max(table).saturating_sub(OVERHEAD);
                let name = if name_index == 0 {
                    literal(&mut block, cap)?
                } else {
                    Some(Cow::Borrowed(self.lookup(name_index)?.0))
                };
                let available = name.as_ref().map_or(0, |n| cap.saturating_sub(n.len()));
                let value = literal(&mut block, available)?;
                let (Some(n), Some(v)) = (name, value) else {
                    // Too large both for the list and for insertion. RFC 7541
                    // section 4.4 still requires emptying the dynamic table.
                    if insert {
                        self.table.evict_to(0);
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
                    if name.as_ref() == b":protocol" {
                        pseudo_limit = MAX_PSEUDO;
                    }
                } else if fields.len() - pseudo == MAX_HEADERS {
                    left = None;
                }
            }
            // Keep the first offending pseudo-field for the message
            // layer's stream PROTOCOL_ERROR, then validate HPACK only.
            let emit = left.is_some();
            if pseudo > pseudo_limit {
                left = None;
            }
            if !insert || cost > self.table.capacity {
                if emit {
                    fields.push((field_name(name), value.into_owned()));
                }
                if insert {
                    self.table.evict_to(0);
                }
                continue;
            }
            if emit {
                fields.push((field_name(Cow::Borrowed(&name)), value.to_vec()));
            }
            let value = value.into_owned().into_boxed_slice();
            let name = if name_index > STATIC.len() {
                self.table
                    .name_for_insert(name_index - STATIC.len() - 1, cost)
            } else {
                name.into_owned().into_boxed_slice()
            };
            self.table.insert(Entry { name, value });
        }
        Ok((left.is_some() || pseudo > pseudo_limit).then_some(fields))
    }
}

fn put_integer(out: &mut Vec<u8>, value: usize, prefix: u8, tag: u8) {
    let mask = (1usize << prefix) - 1;
    out.push(tag | value.min(mask) as u8);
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
    put_integer(out, value.len(), 7, 0);
    out.extend_from_slice(value);
}

#[derive(Default)]
pub(super) struct Encoder {
    table: Table,
    smallest: Option<usize>,
}

impl Encoder {
    /// Keep outgoing CONNECT blocks independent so a queued request can
    /// be cancelled without invalidating later HPACK references. A zero
    /// dynamic table honors every peer table-size setting.
    pub(super) fn request(fields: &[(&[u8], &[u8])]) -> Vec<u8> {
        let mut encoder = Self::default();
        encoder.table.resize(0);
        let mut out = vec![0x20];
        for (name, value) in fields {
            encoder.field(&mut out, name, value);
        }
        out
    }

    // Acknowledge each SETTINGS change in order. RFC 7541 §4.2 requires
    // at most two updates before the next block, even across worker turns.
    pub(super) fn set_capacity(&mut self, maximum: u32) {
        let capacity = TABLE_LIMIT.min(maximum as usize);
        if capacity != self.table.capacity {
            self.table.resize(capacity);
            self.smallest = Some(self.smallest.unwrap_or(capacity).min(capacity));
        }
    }

    pub(super) fn encode(&mut self, status: u16, headers: &[Header]) -> Vec<u8> {
        let mut out = Vec::new();
        self.encode_fields(
            &mut out,
            status,
            headers.iter().map(|h| (h.name.as_str(), h.value.as_str())),
        );
        out
    }

    pub(super) fn encode_fields<'a>(
        &mut self,
        out: &mut Vec<u8>,
        status: u16,
        headers: impl Iterator<Item = (&'a str, &'a str)>,
    ) {
        self.begin_block(out);
        let digits = crate::response::Decimal::new(u64::from(status));
        let status = digits.as_str();
        if let Some(i) = STATIC
            .iter()
            .position(|&(n, v)| n == b":status" && v == status.as_bytes())
        {
            out.push(0x80 | (i + 1) as u8);
        } else {
            out.push(8); // Literal with indexed name :status.
            put_value(out, status.as_bytes());
        }
        for (name, value) in headers {
            self.field(out, name.as_bytes(), value.as_bytes());
        }
    }

    pub(super) fn encode_trailers(&mut self, out: &mut Vec<u8>, trailers: &[Header]) {
        self.begin_block(out);
        for h in trailers {
            self.field(out, h.name.as_bytes(), h.value.as_bytes());
        }
    }

    // A trailer section may be the first block after a SETTINGS update.
    fn begin_block(&mut self, out: &mut Vec<u8>) {
        if let Some(smallest) = self.smallest.take() {
            put_integer(out, smallest, 5, 0x20);
            if smallest != self.table.capacity {
                put_integer(out, self.table.capacity, 5, 0x20);
            }
        }
    }

    fn field(&mut self, out: &mut Vec<u8>, name: &[u8], value: &[u8]) {
        // The response builder normally supplies lowercase names.
        let lowercase;
        let name = if name.iter().any(u8::is_ascii_uppercase) {
            lowercase = name.to_ascii_lowercase();
            lowercase.as_slice()
        } else {
            name
        };
        let sensitive = crate::fields::sensitive(name);
        let insert = !sensitive
            && OVERHEAD + name.len() + value.len() <= self.table.capacity
            && crate::fields::indexable(name);
        if insert {
            if let Some(i) = self
                .table
                .entries
                .iter()
                .position(|entry| entry.name.as_ref() == name && entry.value.as_ref() == value)
            {
                put_integer(out, STATIC.len() + i + 1, 7, 0x80);
                return;
            }
        }
        // Every final response carries this literal, absent from RFC 7541 Appendix A.
        let index = if name == b"x-request-id" {
            None
        } else {
            STATIC.iter().position(|&(n, _)| n == name)
        };
        if let Some(i) = index.filter(|&i| !sensitive && STATIC[i].1 == value) {
            out.push(0x80 | (i + 1) as u8);
            return;
        }
        if insert {
            self.table.insert(Entry {
                name: name.into(),
                value: value.into(),
            });
        }
        // RFC 7541 §6.2.3. The never-indexed bit instructs intermediaries
        // to preserve this property even when forwarding the field.
        let (prefix, tag) = if insert {
            (6, 0x40)
        } else if sensitive {
            (4, 0x10)
        } else {
            (4, 0)
        };
        put_integer(out, index.map_or(0, |i| i + 1), prefix, tag);
        if index.is_none() {
            put_value(out, name);
        }
        put_value(out, value);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pair(name: &str, value: &str) -> crate::fields::Field {
        (name.as_bytes().to_vec().into(), value.as_bytes().to_vec())
    }

    #[test]
    fn pseudo_names_are_static_even_after_evicting_their_source() {
        let mut decoder = Decoder::default();
        // Index :authority and x. The next request references both entries.
        decoder.decode(b"\x41\x01a\x40\x01x\x01v", 1024).unwrap();
        let fields = decoder
            .decode(b"\x82\x87\x84\xbf\xbe", 1024)
            .unwrap()
            .unwrap();
        decoder.decode(&[0x20], 1024).unwrap();
        assert!(
            fields[..4]
                .iter()
                .all(|(name, _)| matches!(name, Cow::Borrowed(_)))
        );
        assert!(matches!(fields[4].0, Cow::Owned(_)));
        let (req, _) =
            crate::v2::message::request(fields, true, &Default::default(), false).unwrap();
        assert_eq!(req.host(), Some("a"));
        assert_eq!(req.header("x"), Some("v"));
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
            super::super::message::request(fields, false, &crate::HttpConfig::default(), false),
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
    fn indexed_insertion_reuses_the_evicted_name_for_kept_and_discarded_lists() {
        for limit in [0, 1024] {
            let mut d = Decoder::default();
            // Three 34-byte entries. The new field references the middle
            // entry, but making room for it will evict all three.
            d.table.resize(102);
            let initial = b"\x40\x01a\x011\x40\x01b\x012\x40\x01c\x013";
            assert_eq!(d.decode(initial, 0), Ok(None));
            let allocation = d.table.entries[1].name.as_ptr();
            let mut block = b"\x7f\x00".to_vec();
            put_value(&mut block, &[b'x'; 36]);
            let result = d.decode(&block, limit).unwrap();
            assert_eq!(d.table.entries[0].name.as_ptr(), allocation);
            assert_eq!(d.table.entries.len(), 1);
            assert_eq!(d.table.size, 69);
            let expected = vec![pair("b", &"x".repeat(36))];
            assert_eq!(result.as_ref(), (limit != 0).then_some(&expected));
            assert_eq!(d.decode(&[0xbe], 69), Ok(Some(expected)));
        }
    }

    #[test]
    fn oversized_huffman_literals_still_reach_the_list_and_clear_the_table() {
        let mut d = Decoder::default();
        d.table.resize(34);
        assert_eq!(d.decode(b"\x40\x01x\x01a", 0), Ok(None));
        let block = b"\x7e\x8c\xf1\xe3\xc2\xe5\xf2\x3a\x6b\xa0\xab\x90\xf4\xff";
        assert_eq!(
            d.decode(block, 1024),
            Ok(Some(vec![pair("x", "www.example.com")]))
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
            Ok(Some(vec![(b"x".into(), vec![120]), (b"x".into(), vec![1])]))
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
                put_integer(&mut bytes, value, prefix, 0);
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
                (b"x".into(), vec![255]),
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
            let mut encoder = Encoder::default();
            for _ in 0..2 {
                let block = encoder.encode(200, std::slice::from_ref(&header));
                assert_eq!(block[1] & 0xf0, 0x10);
                assert_eq!(
                    Decoder::default().decode(&block, 1024).unwrap().unwrap()[1],
                    pair(&name.to_ascii_lowercase(), "opaque")
                );
            }
        }
    }

    #[test]
    fn responses_index_reusable_fields_but_leave_application_values_literal() {
        let mut encoder = Encoder::default();
        assert_eq!(encoder.encode(200, &[]), [0x88]);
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
        let encoded = encoder.encode(201, &fields);
        assert!(encoded.starts_with(b"\x08\x03201\x5f\x0atext/plain\x00\x04x-id\x7f\xad\x01"));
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
        let next = encoder.encode(200, &fields);
        assert!(next.starts_with(b"\x88\xbe\x00\x04x-id"));
        assert_eq!(
            d.decode(&next, 1024).unwrap().unwrap()[1],
            pair("content-type", "text/plain")
        );
        assert_eq!(d.decode(&[0xbf], 1024), Err(()));
    }

    #[test]
    fn responses_reuse_multibyte_indices_and_evict_in_wire_order() {
        let mut encoder = Encoder::default();
        let mut decoder = Decoder::default();
        let mut exchange = |encoder: &mut Encoder, value: &str| {
            let header = Header {
                name: "server".into(),
                value: value.into(),
            };
            let block = encoder.encode(200, &[header]);
            assert_eq!(
                decoder.decode(&block, 1024).unwrap().unwrap()[1],
                pair("server", value)
            );
            block
        };
        for i in 0..66 {
            exchange(&mut encoder, &format!("v{i:02}"));
        }
        assert_eq!(exchange(&mut encoder, "v00"), b"\x88\xff\x00");
        // Only the newest (32 + 6 + 3) byte field survives. A larger
        // literal must not displace that field when it cannot fit itself.
        encoder.set_capacity(41);
        assert_eq!(exchange(&mut encoder, "v65"), b"\x3f\x0a\x88\xbe");
        exchange(&mut encoder, "oversize");
        assert_eq!(exchange(&mut encoder, "v65"), b"\x88\xbe");
        assert_eq!(exchange(&mut encoder, "v00"), b"\x88\x76\x03v00");
        assert_eq!(exchange(&mut encoder, "v00"), b"\x88\xbe");
    }
}
