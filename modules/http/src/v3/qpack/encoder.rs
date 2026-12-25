//! RFC 9204 response encoder and decoder-stream feedback.

use super::{Error, MAX_CAPACITY, STATIC, prefixed, put_integer};
use crate::fields::{indexable, sensitive};
use std::collections::VecDeque;

// A peer might never acknowledge sections, even after their QUIC streams
// close. At the limit, respond without references until feedback arrives.
const MAX_PENDING: usize = 128;

type Entry = (Box<[u8]>, Box<[u8]>);

// Narrow the search for generated fields using RFC 9204 Appendix A.
// Application fields and names in disjoint ranges still use the full table.
fn candidates(name: &[u8]) -> std::ops::Range<usize> {
    match name {
        b"content-length" => 4..5,
        b"date" => 6..7,
        b"content-type" => 44..55,
        b"x-request-id" => 0..0,
        _ => 0..STATIC.len(),
    }
}

fn integer_len(bits: u8, value: usize) -> usize {
    let mask = (1 << bits) - 1;
    if value < mask {
        return 1;
    }
    let mut rest = value - mask;
    let mut bytes = 2;
    while rest >= 128 {
        rest >>= 7;
        bytes += 1;
    }
    bytes
}

struct Section {
    id: u64,
    // FIFO eviction stops at the oldest reference. Tracking this and the
    // largest reference suffices, independent of the number of fields.
    oldest: u64,
    required: u64,
}

#[derive(Default)]
pub(in crate::v3) struct Encoder {
    capacity: usize,
    full_range: u64,
    blocked_limit: u64,
    credit: Option<usize>,
    table: VecDeque<Entry>,
    size: usize,
    inserted: u64,
    known: u64,
    pending: Vec<Section>,
}

impl Encoder {
    /// Set the encoder-stream byte allowance for the next field section.
    pub(in crate::v3) fn set_credit(&mut self, credit: usize) {
        self.credit = Some(credit);
    }

    /// Called once, on receipt of the peer's SETTINGS.
    pub(in crate::v3) fn configure(&mut self, max_capacity: u64, blocked_streams: u64) {
        self.capacity = max_capacity.min(MAX_CAPACITY as u64) as usize;
        // The modulus uses the advertised maximum, even if we use less.
        self.full_range = 2 * (max_capacity / 32);
        self.blocked_limit = blocked_streams;
    }

    pub(in crate::v3) fn buffered_bytes(&self) -> usize {
        self.table.capacity() * size_of::<Entry>()
            + (self.size - 32 * self.table.len())
            + self.pending.capacity() * size_of::<Section>()
    }

    /// Drop the last unsent field section when admission fails. Insertions
    /// remain valid on the independent, ordered encoder stream.
    pub(in crate::v3) fn discard_last(&mut self, id: u64) {
        if self.pending.last().is_some_and(|section| section.id == id) {
            self.pending.pop();
        }
    }

    /// Consume one complete decoder instruction without advancing on a
    /// partial integer. Cancellation doesn't acknowledge any insertions.
    pub(in crate::v3) fn instruction(&mut self, input: &[u8]) -> Result<Option<usize>, Error> {
        let Some(&tag) = input.first() else {
            return Ok(None);
        };
        let Some((n, used)) = prefixed(input, if tag & 0x80 != 0 { 7 } else { 6 })? else {
            return Ok(None);
        };
        match tag {
            0x80..=0xff => {
                let i = self
                    .pending
                    .iter()
                    .position(|s| s.id == n)
                    .ok_or(Error::Invalid)?;
                self.known = self.known.max(self.pending.remove(i).required);
            }
            0x40..=0x7f => self.pending.retain(|s| s.id != n),
            _ if n == 0 || n > self.inserted - self.known => return Err(Error::Invalid),
            _ => self.known += n,
        }
        Ok(Some(used))
    }

    /// Find or insert a field, returning its absolute index. Check that all
    /// victims are evictable before changing either copy of the table.
    fn entry(
        &mut self,
        name: &[u8],
        value: &[u8],
        static_name: Option<u64>,
        protected: u64,
        instructions: &mut Vec<u8>,
        credit: &mut usize,
    ) -> Option<u64> {
        let size = 32 + name.len() + value.len();
        if size > self.capacity {
            return None;
        }
        if let Some(i) = self
            .table
            .iter()
            .rev()
            .position(|(n, v)| n.as_ref() == name && v.as_ref() == value)
        {
            return Some(self.inserted - 1 - i as u64);
        }
        // RFC 9204 §2.1.3. Don't make the peer wait for a partially sent
        // instruction to decode this section and release flow-control credit.
        let capacity_bytes = if self.inserted == 0 {
            integer_len(5, self.capacity)
        } else {
            0
        };
        let name_bytes = match static_name {
            Some(i) => integer_len(6, i as usize),
            None => integer_len(5, name.len()) + name.len(),
        };
        let cost = capacity_bytes + name_bytes + integer_len(7, value.len()) + value.len();
        if cost > *credit {
            return None;
        }
        let mut total = self.size + size;
        let first = self.inserted - self.table.len() as u64;
        let mut evict = 0;
        while total > self.capacity {
            if first + evict as u64 >= protected {
                return None;
            }
            let (n, v) = &self.table[evict];
            total -= 32 + n.len() + v.len();
            evict += 1;
        }
        *credit -= cost;
        if self.inserted == 0 {
            put_integer(instructions, 0x20, 5, self.capacity as u64);
        }
        if let Some(index) = static_name {
            put_integer(instructions, 0xc0, 6, index);
        } else {
            put_integer(instructions, 0x40, 5, name.len() as u64);
            instructions.extend_from_slice(name);
        }
        put_integer(instructions, 0, 7, value.len() as u64);
        instructions.extend_from_slice(value);
        self.table.drain(..evict);
        self.table.push_back((name.into(), value.into()));
        self.size = total;
        self.inserted += 1;
        Some(self.inserted - 1)
    }

    pub(in crate::v3) fn encode(
        &mut self,
        id: u64,
        fields: &[(&[u8], &[u8])],
        instructions: &mut Vec<u8>,
    ) -> Vec<u8> {
        let mut credit = self.credit.take().unwrap_or(usize::MAX);
        let base = self.inserted;
        let mut section = Section {
            id,
            oldest: base,
            required: 0,
        };
        let dynamic = self.capacity != 0 && self.pending.len() < MAX_PENDING;
        let mut protected = self.known;
        let mut blocked = 0;
        for s in &self.pending {
            protected = protected.min(s.oldest);
            blocked += u64::from(s.required > self.known);
        }
        // Most sections have two single-byte prefix integers. Reserve them
        // up front so only extended prefixes need to move the field lines.
        // Final responses include a literal 32-byte request ID. Leave room
        // for the other generated fields and the HTTP/3 frame prefix too.
        let initial = if matches!(fields.last(), Some((b"x-request-id", _))) {
            128
        } else {
            8
        };
        let mut out = Vec::with_capacity((fields.len() + 2).max(initial));
        out.extend_from_slice(&[0, 0]);
        'field: for &(name, value) in fields {
            let secret = sensitive(name);
            let mut static_name = None;
            for index in candidates(name) {
                let (key, data) = STATIC[index];
                if key != name {
                    continue;
                }
                if !secret && data == value {
                    put_integer(&mut out, 0xc0, 6, index as u64);
                    continue 'field;
                }
                static_name.get_or_insert(index as u64);
            }
            if dynamic && !secret && indexable(name) {
                let index = self.entry(
                    name,
                    value,
                    static_name,
                    protected.min(section.oldest),
                    instructions,
                    &mut credit,
                );
                if let Some(index) =
                    index.filter(|&i| i < self.known || blocked < self.blocked_limit)
                {
                    section.oldest = section.oldest.min(index);
                    section.required = section.required.max(index + 1);
                    if index < base {
                        put_integer(&mut out, 0x80, 6, base - 1 - index);
                    } else {
                        put_integer(&mut out, 0x10, 4, index - base);
                    }
                    continue;
                }
            }
            if let Some(index) = static_name {
                put_integer(&mut out, if secret { 0x70 } else { 0x50 }, 4, index);
            } else {
                put_integer(
                    &mut out,
                    if secret { 0x30 } else { 0x20 },
                    3,
                    name.len() as u64,
                );
                out.extend_from_slice(name);
            }
            put_integer(&mut out, 0, 7, value.len() as u64);
            out.extend_from_slice(value);
        }

        let required = section.required;
        if required != 0 {
            let encoded = required % self.full_range + 1;
            let (sign, delta) = if base >= required {
                (0, base - required)
            } else {
                (0x80, required - base - 1)
            };
            if encoded < 255 && delta < 127 {
                out[0] = encoded as u8;
                out[1] = sign | delta as u8;
            } else {
                // Stage the prefix at the end. Its last two bytes fit in the
                // reserved slots, then rotate the rest to the front.
                let start = out.len();
                put_integer(&mut out, 0, 8, encoded);
                put_integer(&mut out, sign, 7, delta);
                let end = out.len() - 2;
                out.copy_within(end.., 0);
                out.truncate(end);
                out.rotate_right(end - start);
            }
            self.pending.push(section);
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn candidate_ranges_keep_every_static_match() {
        for (index, &(name, _)) in STATIC.iter().enumerate() {
            assert!(candidates(name).contains(&index));
        }
    }

    const A: (&[u8], &[u8]) = (b"server", b"a");
    const B: (&[u8], &[u8]) = (b"server", b"b");
    const C: (&[u8], &[u8]) = (b"server", b"c");

    #[test]
    fn insertion_requires_credit_for_complete_instructions_and_reuses_old_entries() {
        let mut encoder = Encoder::default();
        encoder.configure(128, 4);
        let mut wire = vec![2];
        // Set Capacity costs two bytes and each Insert costs four.
        encoder.set_credit(5);
        assert_eq!(&encoder.encode(0, &[A], &mut wire)[..2], &[0, 0]);
        assert_eq!(wire, [2]);
        encoder.set_credit(9);
        assert_eq!(
            &encoder.encode(4, &[A, B], &mut wire)[..3],
            &[2, 0x80, 0x10]
        );
        assert_eq!(wire, [2, 0x3f, 97, 0xff, 29, 1, b'a']);
        encoder.set_credit(0);
        assert_eq!(&encoder.encode(8, &[A, B], &mut wire)[..3], &[2, 0, 0x80]);
        assert_eq!(wire.len(), 7);
        encoder.set_credit(4);
        assert_eq!(encoder.encode(12, &[B], &mut wire), [3, 0x80, 0x10]);
        assert_eq!(&wire[7..], &[0xff, 29, 1, b'b']);
        // A credit limit applies to one encode call only.
        assert_eq!(encoder.encode(16, &[C], &mut wire), [4, 0x80, 0x10]);
    }

    #[test]
    fn credit_includes_literal_name_and_multibyte_length_prefix() {
        let mut encoder = Encoder::default();
        encoder.configure(4096, 1);
        let mut wire = Vec::new();
        let fields: &[(&[u8], &[u8])] = &[(b"content-language", &[b'x'; 255])];
        // Capacity(4096) uses 3, a 16-byte name uses 17 and length 255 uses 3.
        let cost = 3 + 17 + 3 + 255;
        encoder.set_credit(cost - 1);
        assert_eq!(&encoder.encode(0, fields, &mut wire)[..2], &[0, 0]);
        assert!(wire.is_empty());
        encoder.set_credit(cost);
        assert_eq!(encoder.encode(4, fields, &mut wire), [2, 0x80, 0x10]);
        assert_eq!(wire.len(), cost);
    }

    #[test]
    fn no_blocking_until_inserts_are_known() {
        let mut encoder = Encoder::default();
        let mut wire = Vec::new();
        let literal = encoder.encode(0, &[A], &mut wire);
        assert!(wire.is_empty());
        encoder.configure(64, 0);
        assert_eq!(encoder.encode(4, &[A], &mut wire), literal);
        // Set Capacity(64), Insert with static name server (index 92).
        assert_eq!(wire, [0x3f, 33, 0xff, 29, 1, b'a']);
        assert!(encoder.buffered_bytes() >= 39);
        wire.clear();
        assert_eq!(encoder.encode(8, &[A], &mut wire), literal);
        assert_eq!(encoder.instruction(&[0x88]), Err(Error::Invalid));
        assert_eq!(encoder.instruction(&[1]), Ok(Some(1)));
        assert_eq!(encoder.encode(12, &[A], &mut wire), [2, 0, 0x80]);
        assert!(wire.is_empty());
    }

    #[test]
    fn section_ack_advances_known_and_releases_the_blocked_slot() {
        let mut encoder = Encoder::default();
        encoder.configure(128, 1);
        let mut wire = Vec::new();
        assert_eq!(
            encoder.encode(128, &[A, B], &mut wire),
            [3, 0x81, 0x10, 0x11]
        );
        wire.clear();
        assert_eq!(&encoder.encode(132, &[A, B], &mut wire)[..2], &[0, 0]);
        assert_eq!(encoder.instruction(&[0xff]), Ok(None));
        assert_eq!(encoder.instruction(&[0xff, 1, 3]), Ok(Some(2)));
        assert_eq!(encoder.instruction(&[1]), Err(Error::Invalid));
        assert_eq!(encoder.encode(136, &[A], &mut wire), [2, 1, 0x81]);
        assert!(wire.is_empty());
        assert_eq!(
            encoder.encode(140, &[A, C], &mut wire),
            [4, 0x80, 0x81, 0x10]
        );
    }

    #[test]
    fn cannot_evict_pending_or_current_references_or_unknown_inserts() {
        let mut encoder = Encoder::default();
        encoder.configure(78, 2);
        let mut wire = Vec::new();
        encoder.encode(0, &[A, B], &mut wire);
        wire.clear();
        assert_eq!(encoder.instruction(&[2]), Ok(Some(1)));
        assert_eq!(&encoder.encode(4, &[C], &mut wire)[..2], &[0, 0]);
        assert!(wire.is_empty());
        assert_eq!(encoder.instruction(&[0x80]), Ok(Some(1)));
        assert_eq!(&encoder.encode(8, &[A, C], &mut wire)[..3], &[2, 1, 0x81]);
        assert!(wire.is_empty());
        // A section abandoned locally before queuing doesn't pin A.
        encoder.discard_last(8);
        assert_eq!(encoder.instruction(&[0x88]), Err(Error::Invalid));
        assert_eq!(encoder.encode(12, &[C], &mut wire), [4, 0x80, 0x10]);
        assert_eq!(wire, [0xff, 29, 1, b'c']);
        // Cancellation releases references but never advances Known Received.
        assert_eq!(encoder.instruction(&[0x4c]), Ok(Some(1)));
        assert_eq!(encoder.instruction(&[0x8c]), Err(Error::Invalid));
        assert_eq!(encoder.encode(16, &[A], &mut wire), [1, 0x80, 0x10]);
        wire.clear();
        assert_eq!(&encoder.encode(20, &[B], &mut wire)[..2], &[0, 0]);
        assert!(wire.is_empty());
        assert_eq!(encoder.instruction(&[1]), Ok(Some(1)));
        assert_eq!(encoder.encode(24, &[B], &mut wire), [2, 0x80, 0x10]);
    }

    #[test]
    fn required_insert_count_wraps_at_peer_capacity_even_when_locally_capped() {
        let mut encoder = Encoder::default();
        encoder.configure(8192, 1);
        let mut wire = Vec::new();
        for n in 1..=514_u64 {
            wire.clear();
            let value = n.to_string();
            let block = encoder.encode(0, &[(b"server", value.as_bytes())], &mut wire);
            if n == 1 {
                assert_eq!(&wire[..3], &[0x3f, 0xe1, 0x1f]); // local cap 4096
            }
            let (encoded, used) = super::super::prefixed(&block, 8).unwrap().unwrap();
            assert_eq!(encoded, n % 512 + 1);
            assert_eq!(&block[used..], &[0x80, 0x10]);
            assert_eq!(encoder.instruction(&[0x80]), Ok(Some(1)));
        }
    }

    #[test]
    fn extended_prefix_preserves_static_and_literal_fields() {
        let mut encoder = Encoder::default();
        encoder.configure(4096, 1);
        let mut wire = Vec::new();
        for n in 1..=255 {
            let value = n.to_string();
            let fields: &[(&[u8], &[u8])] = &[
                (b":status", b"200"),
                (b"server", value.as_bytes()),
                (b"x", b"abc"),
            ];
            let block = encoder.encode(0, fields, &mut wire);
            let prefix: &[u8] = match n {
                253 => &[254, 0x80],
                254 => &[255, 0, 0x80],
                255 => &[255, 1, 0x80],
                _ => &[],
            };
            if !prefix.is_empty() {
                assert_eq!(
                    block.strip_prefix(prefix),
                    Some(&b"\xd9\x10\x21x\x03abc"[..])
                );
            }
            assert_eq!(encoder.instruction(&[0x80]), Ok(Some(1)));
        }
    }

    #[test]
    fn static_hits_secrets_and_oversized_values_stay_out_of_the_table() {
        let fields: &[(&[u8], &[u8])] = &[
            (b":status", b"200"),
            (b"set-cookie", b"secret"),
            (b"authorization", b""),
            (b"x-request-id", b"unique"),
            (b"content-type", b"application/json"),
            (b"server", &[0; 27]),
        ];
        let mut encoder = Encoder::default();
        let mut wire = Vec::new();
        let expected = encoder.encode(0, fields, &mut wire);
        encoder.configure(64, 1);
        assert_eq!(encoder.encode(4, fields, &mut wire), expected);
        assert_eq!(expected[3], 0x7e);
        assert!(wire.is_empty());
        assert_eq!(
            encoder.encode(8, &[(b"content-language", b"en")], &mut wire),
            [2, 0x80, 0x10]
        );
        assert_eq!(&wire[2..], b"\x50content-language\x02en");
    }

    #[test]
    fn decoder_feedback_rejects_invalid_counts_and_unknown_ack() {
        let mut encoder = Encoder::default();
        assert_eq!(encoder.instruction(&[]), Ok(None));
        assert_eq!(encoder.instruction(&[0x80]), Err(Error::Invalid));
        assert_eq!(encoder.instruction(&[0]), Err(Error::Invalid));
        assert_eq!(encoder.instruction(&[1]), Err(Error::Invalid));
        assert_eq!(encoder.instruction(&[0x7f]), Ok(None));
        assert_eq!(encoder.instruction(&[0x7f, 1]), Ok(Some(2)));
        assert_eq!(encoder.instruction(&[0xff; 10]), Err(Error::Invalid));
    }

    #[test]
    fn pending_references_are_bounded_even_without_feedback() {
        let mut encoder = Encoder::default();
        encoder.configure(4096, 1000);
        let mut wire = Vec::new();
        for n in 0..128 {
            assert_eq!(encoder.encode(n * 4, &[A], &mut wire)[0], 2);
        }
        let retained = encoder.buffered_bytes();
        for n in 128..256 {
            assert_eq!(encoder.encode(n * 4, &[A], &mut wire)[0], 0);
            assert_eq!(encoder.buffered_bytes(), retained);
        }
        assert_eq!(encoder.instruction(&[0x40]), Ok(Some(1)));
        assert_eq!(encoder.encode(1024, &[A], &mut wire)[0], 2);
    }
}
