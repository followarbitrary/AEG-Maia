//! The peer's encoder stream and the request field sections share one table.

use super::{Error, Fields, MAX_CAPACITY, MAX_INTEGER, STATIC, prefixed};
use crate::fields::field_name;
use crate::huffman;
use std::borrow::Cow;
use std::collections::VecDeque;

const OVERHEAD: usize = 32;
const MAX_ENTRIES: u64 = (MAX_CAPACITY / OVERHEAD) as u64;
const FULL_RANGE: u64 = MAX_ENTRIES * 2;

fn integer(input: &mut &[u8], bits: u8) -> Result<u64, Error> {
    let (value, used) = prefixed(input, bits)?.ok_or(Error::Invalid)?;
    *input = &input[used..];
    Ok(value)
}

fn field_bytes<'a>(bytes: &'a [u8], left: &mut usize) -> Result<Cow<'a, [u8]>, Error> {
    *left = left.checked_sub(bytes.len()).ok_or(Error::TooLarge)?;
    Ok(Cow::Borrowed(bytes))
}

struct Literal<'a> {
    compressed: bool,
    data: &'a [u8],
}

impl<'a> Literal<'a> {
    /// Bound an incomplete instruction as soon as its length arrives. Even
    /// the longest Huffman symbol uses only 30 bits, with up to 7 pad bits.
    /// Defer copying and Huffman decoding until both strings have arrived.
    fn parse(input: &mut &'a [u8], bits: u8, limit: usize) -> Result<Option<Self>, Error> {
        let Some((len, used)) = prefixed(input, bits)? else {
            return Ok(None);
        };
        let compressed = input[0] & (1 << bits) != 0;
        let len = usize::try_from(len).map_err(|_| Error::Invalid)?;
        if len > limit && (!compressed || len > limit.saturating_mul(30).div_ceil(8)) {
            return Err(Error::Invalid);
        }
        let Some((data, rest)) = input[used..].split_at_checked(len) else {
            return Ok(None);
        };
        *input = rest;
        Ok(Some(Self { compressed, data }))
    }

    fn decode(self, left: &mut usize) -> Result<Cow<'a, [u8]>, Error> {
        if !self.compressed {
            return field_bytes(self.data, left);
        }
        let decoded =
            huffman::decode(self.data, *left, huffman::Overflow::Stop).map_err(|e| match e {
                huffman::Error::Invalid => Error::Invalid,
                huffman::Error::TooLarge => Error::TooLarge,
            })?;
        *left -= decoded.len();
        Ok(Cow::Owned(decoded))
    }
}

fn literal<'a>(input: &mut &'a [u8], bits: u8, left: &mut usize) -> Result<Cow<'a, [u8]>, Error> {
    Literal::parse(input, bits, usize::MAX)?
        .ok_or(Error::Invalid)?
        .decode(left)
}

struct Entry {
    name: Box<[u8]>,
    value: Box<[u8]>,
}

#[derive(Default)]
pub(in crate::v3) struct Decoder {
    // Newest first, so encoder-stream relative indices are direct offsets.
    entries: VecDeque<Entry>,
    size: usize,
    capacity: usize,
    inserts: u64,
}

impl Decoder {
    pub(in crate::v3) fn buffered_bytes(&self) -> usize {
        self.entries.capacity() * size_of::<Entry>() + self.size - self.entries.len() * OVERHEAD
    }

    pub(in crate::v3) fn insert_count(&self) -> u64 {
        self.inserts
    }

    fn lookup(&self, fixed: bool, index: u64) -> Result<(&[u8], &[u8]), Error> {
        let index = usize::try_from(index).map_err(|_| Error::Invalid)?;
        if fixed {
            return STATIC.get(index).copied().ok_or(Error::Invalid);
        }
        let entry = self.entries.get(index).ok_or(Error::Invalid)?;
        Ok((&entry.name, &entry.value))
    }

    fn evict_to(&mut self, limit: usize, source: Option<usize>) -> Option<Entry> {
        let mut reused = None;
        while self.size > limit {
            let old = self.entries.pop_back().expect("positive table size");
            self.size -= OVERHEAD + old.name.len() + old.value.len();
            if source == Some(self.entries.len()) {
                reused = Some(old);
            }
        }
        reused
    }

    fn push(&mut self, entry: Entry) {
        self.size += OVERHEAD + entry.name.len() + entry.value.len();
        debug_assert!(self.size <= self.capacity);
        self.entries.push_front(entry);
        self.inserts += 1;
    }

    // A Duplicate or Insert With Name Reference can evict its own source.
    // Move its storage in that case, copying only if both entries survive.
    fn insert_reference(&mut self, index: usize, value: Option<Box<[u8]>>, left: usize) {
        let entry = match self.evict_to(left, Some(index)) {
            Some(old) => Entry {
                name: old.name,
                value: value.unwrap_or(old.value),
            },
            None => {
                let old = &self.entries[index];
                Entry {
                    name: old.name.clone(),
                    value: value.unwrap_or_else(|| old.value.clone()),
                }
            }
        };
        self.push(entry);
    }

    /// Apply one complete instruction. The caller retains the input on None.
    pub(in crate::v3) fn instruction(&mut self, input: &[u8]) -> Result<Option<usize>, Error> {
        let Some(&tag) = input.first() else {
            return Ok(None);
        };
        if (0x20..0x40).contains(&tag) {
            let Some((capacity, used)) = prefixed(input, 5)? else {
                return Ok(None);
            };
            if capacity > MAX_CAPACITY as u64 {
                return Err(Error::Invalid);
            }
            self.capacity = capacity as usize;
            self.evict_to(self.capacity, None);
            return Ok(Some(used));
        }
        if self.inserts == MAX_INTEGER {
            return Err(Error::Invalid);
        }
        let mut rest = input;
        let mut left = self.capacity.checked_sub(OVERHEAD).ok_or(Error::Invalid)?;
        if tag < 0x20 || (0x80..0xc0).contains(&tag) {
            let duplicate = tag < 0x20;
            let Some((index, used)) = prefixed(input, if duplicate { 5 } else { 6 })? else {
                return Ok(None);
            };
            let index = usize::try_from(index).map_err(|_| Error::Invalid)?;
            let source = self.entries.get(index).ok_or(Error::Invalid)?;
            rest = &input[used..];
            // The source already fits the current table. Only a replacement
            // value needs to be decoded against the remaining budget.
            left -= source.name.len();
            let value = if duplicate {
                left -= source.value.len();
                None
            } else {
                let Some(value) = Literal::parse(&mut rest, 7, left)? else {
                    return Ok(None);
                };
                let value = value.decode(&mut left).map_err(|_| Error::Invalid)?;
                Some(value.into_owned().into_boxed_slice())
            };
            self.insert_reference(index, value, left);
            return Ok(Some(input.len() - rest.len()));
        }
        let name = if tag & 0x80 != 0 {
            let Some((index, used)) = prefixed(input, 6)? else {
                return Ok(None);
            };
            rest = &input[used..];
            Literal {
                compressed: false,
                data: self.lookup(true, index)?.0,
            }
        } else {
            let Some(name) = Literal::parse(&mut rest, 5, left)? else {
                return Ok(None);
            };
            name
        };
        let minimum = if name.compressed {
            (name.data.len() * 8).saturating_sub(7).div_ceil(30)
        } else {
            name.data.len()
        };
        let Some(value) = Literal::parse(
            &mut rest,
            7,
            left.checked_sub(minimum).ok_or(Error::Invalid)?,
        )?
        else {
            return Ok(None);
        };
        let name = name
            .decode(&mut left)
            .map_err(|_| Error::Invalid)?
            .into_owned();
        let value = value.decode(&mut left).map_err(|_| Error::Invalid)?;
        self.evict_to(left, None);
        self.push(Entry {
            name: name.into_boxed_slice(),
            value: value.into_owned().into_boxed_slice(),
        });
        Ok(Some(input.len() - rest.len()))
    }

    /// Unwrap the Required Insert Count once on receipt (RFC 9204 §4.5.1.1).
    /// Its modulus uses the advertised maximum, even after a capacity change.
    pub(in crate::v3) fn required(&self, mut block: &[u8]) -> Result<u64, Error> {
        let encoded = integer(&mut block, 8)?;
        let required = if encoded == 0 {
            0
        } else {
            if encoded > FULL_RANGE {
                return Err(Error::Invalid);
            }
            let max = self.inserts + MAX_ENTRIES;
            let mut count = max - max % FULL_RANGE + encoded - 1;
            if count > max {
                count = count.checked_sub(FULL_RANGE).ok_or(Error::Invalid)?;
            }
            if count == 0 || count > MAX_INTEGER {
                return Err(Error::Invalid);
            }
            count
        };
        base(&mut block, required)?;
        Ok(required)
    }

    /// Decode one unblocked section without recomputing its wrapping count.
    /// Preserve raw octets and field order for HTTP validation.
    pub(in crate::v3) fn decode(
        &self,
        mut block: &[u8],
        required: u64,
        max_bytes: usize,
    ) -> Result<Fields, Error> {
        let encoded = if required == 0 {
            0
        } else {
            required % FULL_RANGE + 1
        };
        if required > self.inserts || integer(&mut block, 8)? != encoded {
            return Err(Error::Invalid);
        }
        let base = base(&mut block, required)?;
        let mut largest = 0;
        // A short request usually has four pseudo-fields plus a few
        // regular fields. Every field costs at least one wire byte and
        // OVERHEAD decoded bytes. Never size the list from a large section.
        let slots = 8.min(block.len()).min(max_bytes / OVERHEAD);
        let mut fields = Vec::with_capacity(slots);
        let mut left = max_bytes;
        while let Some(&tag) = block.first() {
            // Extended CONNECT adds :protocol to the four ordinary pseudo-fields.
            // HTTP validation still counts regular fields independently.
            if fields.len() >= crate::types::MAX_HEADERS + 5 {
                return Err(Error::TooLarge);
            }
            left = left.checked_sub(OVERHEAD).ok_or(Error::TooLarge)?;
            if tag & 0xe0 == 0x20 {
                fields.push((
                    field_name(literal(&mut block, 3, &mut left)?),
                    literal(&mut block, 7, &mut left)?.into_owned(),
                ));
                continue;
            }
            // Indexed entries and literal name references use the same
            // three address spaces, but have different integer prefixes.
            let (bits, indexed, fixed, post_base) = match tag {
                0x80.. => (6, true, tag & 0x40 != 0, false),
                0x40.. => (4, false, tag & 0x10 != 0, false),
                0x10.. => (4, true, false, true),
                _ => (3, false, false, true),
            };
            let index = integer(&mut block, bits)?;
            let (name, value) = if fixed {
                self.lookup(true, index)?
            } else {
                let absolute = if post_base {
                    base.checked_add(index)
                } else {
                    base.checked_sub(index + 1)
                }
                .ok_or(Error::Invalid)?;
                if absolute >= required {
                    return Err(Error::Invalid);
                }
                largest = largest.max(absolute + 1);
                self.lookup(false, self.inserts - absolute - 1)?
            };
            let name = field_name(field_bytes(name, &mut left)?);
            let value = if indexed {
                field_bytes(value, &mut left)?
            } else {
                literal(&mut block, 7, &mut left)?
            };
            fields.push((name, value.into_owned()));
        }
        if largest != required {
            return Err(Error::Invalid);
        }
        Ok(fields)
    }
}

fn base(input: &mut &[u8], required: u64) -> Result<u64, Error> {
    let negative = input.first().ok_or(Error::Invalid)? & 0x80 != 0;
    let delta = integer(input, 7)?;
    if negative {
        required.checked_sub(delta + 1).ok_or(Error::Invalid)
    } else {
        Ok(required + delta)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::v3::qpack::put_integer;

    fn feed(decoder: &mut Decoder, bytes: &[u8]) {
        let before = decoder.insert_count();
        for length in 0..bytes.len() {
            assert_eq!(decoder.instruction(&bytes[..length]), Ok(None));
            assert_eq!(decoder.insert_count(), before);
        }
        let mut joined = bytes.to_vec();
        joined.push(0x20);
        assert_eq!(decoder.instruction(&joined), Ok(Some(bytes.len())));
    }

    fn section(decoder: &Decoder, bytes: &[u8]) -> Result<Fields, Error> {
        decoder.decode(bytes, decoder.required(bytes)?, 1024)
    }

    #[test]
    fn short_indexed_section_never_needs_more_slots_than_encoded_fields() {
        // A static index occupies at least one byte. The prefix contributes
        // no fields and should not increase the initial list reservation.
        let block = b"\0\0\xd1\xd7\xc1\xdf\xc4";
        let fields = section(&Decoder::default(), block).unwrap();
        assert_eq!(fields.len(), 5);
        assert!(fields.capacity() <= block.len() - 2);
    }

    #[test]
    fn pseudo_names_are_static_even_after_evicting_their_source() {
        let mut decoder = Decoder::default();
        feed(&mut decoder, &[0x3f, 0x61]); // 128
        feed(&mut decoder, b"\xc0\x01a");
        feed(&mut decoder, b"\x41x\x01v");
        // Static method and scheme, literal :path, dynamic :authority and x.
        let fields = section(&decoder, b"\x03\0\xd1\xd7\x25:path\x01/\x81\x80").unwrap();
        feed(&mut decoder, &[0x20]);
        assert!(
            fields[..4]
                .iter()
                .all(|(name, _)| matches!(name, Cow::Borrowed(_)))
        );
        assert!(matches!(fields[4].0, Cow::Owned(_)));
        let (req, _) = crate::v3::headers::request(fields, &Default::default(), false).unwrap();
        assert_eq!(req.host(), Some("a"));
        assert_eq!(req.header("x"), Some("v"));
    }

    #[test]
    fn rfc_9204_appendix_b_dynamic_table() {
        let mut decoder = Decoder::default();
        let head = [3, 0x81, 0x10, 0x11];
        assert_eq!(decoder.required(&head), Ok(2));
        feed(&mut decoder, &[0x3f, 0xbd, 1]); // 220
        feed(&mut decoder, b"\xc0\x0fwww.example.com");
        feed(&mut decoder, b"\xc1\x0c/sample/path");
        let authority = (b":authority".into(), b"www.example.com".to_vec());
        assert_eq!(
            section(&decoder, &head).unwrap(),
            [
                authority.clone(),
                (b":path".into(), b"/sample/path".to_vec())
            ]
        );
        feed(&mut decoder, b"\x4acustom-key\x0ccustom-value");
        feed(&mut decoder, &[2]); // Duplicate the oldest.
        assert_eq!(
            section(&decoder, &[5, 0, 0x80, 0xc1, 0x81]).unwrap(),
            [
                authority,
                (b":path".into(), b"/".to_vec()),
                (b"custom-key".into(), b"custom-value".to_vec())
            ]
        );
        feed(&mut decoder, b"\x81\x0dcustom-value2");
        assert_eq!(decoder.insert_count(), 5);
        assert_eq!(section(&decoder, &head), Err(Error::Invalid)); // eviction
        assert_eq!(
            section(&decoder, &[6, 0, 0x80]).unwrap(),
            [(b"custom-key".into(), b"custom-value2".to_vec())]
        );
    }

    #[test]
    fn dynamic_names_and_huffman_literals_charge_decoded_sizes() {
        let mut decoder = Decoder::default();
        feed(&mut decoder, &[0x3f, 23]); // 54 = 32 + 10 + 12
        feed(
            &mut decoder,
            b"\x68\x25\xa8\x49\xe9\x5b\xa9\x7d\x7f\x89\x25\xa8\x49\xe9\x5b\xb8\xe8\xb4\xbf",
        );
        let field = (b"custom-key".into(), b"custom-value".to_vec());
        let block = [2, 0, 0x80];
        assert_eq!(decoder.decode(&block, 1, 54).unwrap(), [field]);
        assert_eq!(decoder.decode(&block, 1, 53), Err(Error::TooLarge));
        for bytes in [
            [2, 0, 0x40, 1, b'y'],
            [2, 1, 0x61, 1, b'y'],
            [2, 0x80, 0, 1, b'y'],
            [2, 0x80, 8, 1, b'y'],
        ] {
            assert_eq!(
                decoder.decode(&bytes, 1, 43).unwrap(),
                [(b"custom-key".into(), b"y".to_vec())]
            );
            assert_eq!(decoder.decode(&bytes, 1, 42), Err(Error::TooLarge));
        }
        // Referencing the entry evicted by the same instruction is valid.
        feed(&mut decoder, b"\x80\x01y");
        feed(&mut decoder, &[0]);
        assert_eq!(
            section(&decoder, &[4, 0, 0x80]).unwrap(),
            [(b"custom-key".into(), b"y".to_vec())]
        );
        feed(&mut decoder, &[0x20]); // Shrinking retains the absolute count.
        assert_eq!(decoder.insert_count(), 3);
        assert_eq!(section(&decoder, &[4, 0, 0x80]), Err(Error::Invalid));
    }

    #[test]
    fn duplicate_reuses_both_allocations_when_it_evicts_the_source() {
        let mut decoder = Decoder::default();
        feed(&mut decoder, &[0x3f, 3]); // one entry
        feed(&mut decoder, b"\x41x\x01v");
        let name = decoder.entries[0].name.as_ptr();
        let value = decoder.entries[0].value.as_ptr();
        let buffered = decoder.buffered_bytes();
        feed(&mut decoder, &[0]);
        assert_eq!(decoder.insert_count(), 2);
        assert_eq!(decoder.entries.len(), 1);
        assert_eq!(decoder.entries[0].name.as_ptr(), name);
        assert_eq!(decoder.entries[0].value.as_ptr(), value);
        assert_eq!(decoder.buffered_bytes(), buffered);
        assert_eq!(section(&decoder, &[2, 0, 0x80]), Err(Error::Invalid));
    }

    #[test]
    fn dynamic_name_reuses_storage_during_multiple_evictions() {
        let mut decoder = Decoder::default();
        feed(&mut decoder, &[0x3f, 71]); // 102 = three 34-byte entries
        for field in [b"\x41x\x011", b"\x41y\x012", b"\x41z\x013"] {
            feed(&mut decoder, field);
        }
        let name = decoder.entries[1].name.as_ptr();
        let buffered = decoder.buffered_bytes();
        // Replace y's value with 35 bytes. Both x and y must leave the table.
        let mut insert = vec![0x81, 35];
        insert.extend([b'a'; 35]);
        feed(&mut decoder, &insert);
        assert_eq!(decoder.insert_count(), 4);
        assert_eq!(decoder.entries.len(), 2);
        assert_eq!(decoder.entries[0].name.as_ptr(), name);
        assert_eq!(decoder.size, 102);
        assert_eq!(decoder.buffered_bytes(), buffered + 32);
        assert_eq!(
            section(&decoder, &[5, 0, 0x80, 0x81]).unwrap(),
            [(b"y".into(), vec![b'a'; 35]), (b"z".into(), b"3".to_vec())]
        );
    }

    #[test]
    fn failed_replacement_preserves_the_source_and_remaining_capacity() {
        let mut decoder = Decoder::default();
        feed(&mut decoder, &[0x3f, 37]); // 68 = two 34-byte entries
        feed(&mut decoder, b"\x41x\x01a");
        for bad in [&b"\x80\x81\xff"[..], b"\x80\x24", b"\x81\x01b"] {
            assert_eq!(decoder.instruction(bad), Err(Error::Invalid));
            assert_eq!(decoder.insert_count(), 1);
            assert_eq!(decoder.size, 34);
        }
        feed(&mut decoder, b"\x80\x01b");
        assert_eq!(
            section(&decoder, &[3, 0, 0x80, 0x81]).unwrap(),
            [(b"x".into(), b"b".to_vec()), (b"x".into(), b"a".to_vec())]
        );
    }

    #[test]
    fn rejects_oversized_or_malformed_instructions_before_insertion() {
        let mut decoder = Decoder::default();
        assert_eq!(decoder.instruction(&[0x40]), Err(Error::Invalid));
        let mut capacity = Vec::new();
        put_integer(
            &mut capacity,
            0x20,
            5,
            super::super::MAX_CAPACITY as u64 + 1,
        );
        assert_eq!(decoder.instruction(&capacity), Err(Error::Invalid));
        feed(&mut decoder, &[0x3f, 3]); // 34 = 32 + 1 + 1
        for bad in [
            &[0][..],
            &[0x80],
            &[0xff, 36],
            &[0x43],
            &[0x69],
            b"\x41x\x02",
            b"\x41x\x81\xff",
            b"\x61\xff\x00",
            b"\x41x\x82\x18\xff",
        ] {
            assert_eq!(decoder.instruction(bad), Err(Error::Invalid), "{bad:x?}");
        }
        assert_eq!(decoder.insert_count(), 0);
        feed(&mut decoder, b"\x41x\x01v");
        assert!(decoder.buffered_bytes() >= 2);
    }

    #[test]
    fn validates_required_count_and_base_across_wraps() {
        let mut decoder = Decoder::default();
        for bad in [&[1, 0][..], &[130, 0], &[255, 2, 0], &[2, 0x81]] {
            assert_eq!(decoder.required(bad), Err(Error::Invalid));
        }
        feed(&mut decoder, &[0x3f, 37]); // 68, two entries
        feed(&mut decoder, b"\x41x\x01v");
        for i in 2..=520 {
            let mut block = Vec::new();
            put_integer(&mut block, 0, 8, i % 256 + 1);
            block.extend([0, 0x80]);
            assert_eq!(decoder.required(&block), Ok(i));
            feed(&mut decoder, &[0]);
            assert_eq!(
                section(&decoder, &block).unwrap(),
                [(b"x".into(), b"v".to_vec())]
            );
            assert_eq!(
                section(&decoder, &[&block[..block.len() - 1], &[0x81]].concat()),
                Err(Error::Invalid)
            );
        }
        for bad in [
            &[0, 0, 0x80][..],
            &[9, 0, 0x10],       // outside Required Insert Count
            &[9, 0, 0x82, 0x80], // evicted
            &[9, 0, 0xd1],       // no dynamic references
            &[9, 0x80, 0x80],    // largest reference too small
        ] {
            assert_eq!(section(&decoder, bad), Err(Error::Invalid), "{bad:x?}");
        }
    }
}
