//! RFC 9204 field sections. Both directions use a dynamic table capacity
//! of zero, so no request can block on another stream's insertions.

use crate::huffman;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Error {
    Invalid,
    TooLarge,
}

pub(super) type Fields = Vec<(Vec<u8>, Vec<u8>)>;

const MAX_INTEGER: u64 = (1 << 62) - 1;

/// Read one prefixed integer, preserving incomplete input for a later call.
/// The byte count includes the first byte with its instruction bits.
pub(super) fn prefixed(input: &[u8], bits: u8) -> Result<Option<(u64, usize)>, Error> {
    if !(1..=8).contains(&bits) {
        return Err(Error::Invalid);
    }
    let Some((&first, rest)) = input.split_first() else {
        return Ok(None);
    };
    let mask = u8::MAX >> (8 - bits);
    let mut number = u64::from(first & mask);
    if number < u64::from(mask) {
        return Ok(Some((number, 1)));
    }
    // At most nine base-128 groups after the prefix. The final shift is 56,
    // leaving room in u64 for both the last group and the prefix.
    for (index, &byte) in rest.iter().enumerate() {
        number += u64::from(byte & 0x7f) << (7 * index);
        if number > MAX_INTEGER {
            return Err(Error::Invalid);
        }
        if byte & 0x80 == 0 {
            return Ok(Some((number, index + 2)));
        }
        if index == 8 {
            return Err(Error::Invalid);
        }
    }
    Ok(None)
}

fn take_integer(input: &mut &[u8], bits: u8) -> Result<u64, Error> {
    let (value, used) = prefixed(input, bits)?.ok_or(Error::Invalid)?;
    *input = &input[used..];
    Ok(value)
}

fn reference(input: &mut &[u8], bits: u8) -> Result<(&'static [u8], &'static [u8]), Error> {
    let index = usize::try_from(take_integer(input, bits)?).map_err(|_| Error::Invalid)?;
    STATIC.get(index).copied().ok_or(Error::Invalid)
}

fn copy_field(bytes: &[u8], left: &mut usize) -> Result<Vec<u8>, Error> {
    *left = left.checked_sub(bytes.len()).ok_or(Error::TooLarge)?;
    Ok(bytes.to_vec())
}

// The Huffman flag immediately precedes the length prefix. Encoded length
// bounds the input slice; only the decoded bytes count against the budget.
fn literal(input: &mut &[u8], bits: u8, left: &mut usize) -> Result<Vec<u8>, Error> {
    let compressed = input.first().ok_or(Error::Invalid)? & (1 << bits) != 0;
    let len = usize::try_from(take_integer(input, bits)?).map_err(|_| Error::Invalid)?;
    let (data, rest) = input.split_at_checked(len).ok_or(Error::Invalid)?;
    *input = rest;
    if !compressed {
        return copy_field(data, left);
    }
    let decoded = huffman::decode(data, *left, huffman::Overflow::Stop).map_err(|e| match e {
        huffman::Error::Invalid => Error::Invalid,
        huffman::Error::TooLarge => Error::TooLarge,
    })?;
    *left -= decoded.len();
    Ok(decoded)
}

/// Decode one complete HEADERS payload. Preserve order, repetition and raw
/// octets so HTTP validation can reject malformed pseudo-fields separately.
pub(super) fn decode(mut block: &[u8], max_bytes: usize) -> Result<Fields, Error> {
    // A nonzero Required Insert Count cannot be satisfied. Sign=1 would
    // make Base negative. A nonnegative Base is legal even with no inserts.
    if take_integer(&mut block, 8)? != 0 || block.first().ok_or(Error::Invalid)? & 0x80 != 0 {
        return Err(Error::Invalid);
    }
    take_integer(&mut block, 7)?;
    let mut fields = Vec::new();
    let mut left = max_bytes;
    while let Some(&tag) = block.first() {
        // At most four pseudo-fields in addition to the regular fields.
        if fields.len() >= crate::types::MAX_HEADERS + 4 {
            return Err(Error::TooLarge);
        }
        left = left.checked_sub(32).ok_or(Error::TooLarge)?;
        let field = match tag {
            0xc0..=0xff => {
                let (name, value) = reference(&mut block, 6)?;
                (copy_field(name, &mut left)?, copy_field(value, &mut left)?)
            }
            // Static name reference, either value of the never-index bit.
            0x50..=0x5f | 0x70..=0x7f => {
                let (name, _) = reference(&mut block, 4)?;
                (
                    copy_field(name, &mut left)?,
                    literal(&mut block, 7, &mut left)?,
                )
            }
            0x20..=0x3f => (
                literal(&mut block, 3, &mut left)?,
                literal(&mut block, 7, &mut left)?,
            ),
            // Dynamic relative and post-Base references, including name-only.
            _ => return Err(Error::Invalid),
        };
        fields.push(field);
    }
    Ok(fields)
}

fn put_integer(out: &mut Vec<u8>, tag: u8, bits: u8, mut value: u64) {
    let mask = u8::MAX >> (8 - bits);
    if value < u64::from(mask) {
        out.push(tag | value as u8);
        return;
    }
    out.push(tag | mask);
    value -= u64::from(mask);
    while value >= 128 {
        out.push(0x80 | (value & 0x7f) as u8);
        value >>= 7;
    }
    out.push(value as u8);
}

/// Emit static references where possible and plain literals otherwise.
/// Mark credentials and cookies as never-indexed on subsequent hops.
pub(super) fn encode(fields: &[(&[u8], &[u8])]) -> Vec<u8> {
    let mut out = vec![0, 0]; // Required Insert Count and Delta Base
    'field: for &(name, value) in fields {
        let sensitive = crate::fields::sensitive(name);
        let mut name_index = None;
        for (index, &(key, data)) in STATIC.iter().enumerate() {
            if key != name {
                continue;
            }
            if !sensitive && data == value {
                put_integer(&mut out, 0xc0, 6, index as u64);
                continue 'field;
            }
            name_index.get_or_insert(index);
        }
        if let Some(index) = name_index {
            put_integer(
                &mut out,
                if sensitive { 0x70 } else { 0x50 },
                4,
                index as u64,
            );
        } else {
            put_integer(
                &mut out,
                if sensitive { 0x30 } else { 0x20 },
                3,
                name.len() as u64,
            );
            out.extend_from_slice(name);
        }
        put_integer(&mut out, 0, 7, value.len() as u64);
        out.extend_from_slice(value);
    }
    out
}

// Protocol constants from RFC 9204, Appendix A. Indices start at zero.
const STATIC: [(&[u8], &[u8]); 99] = [
    (b":authority", b""),                                    // 0
    (b":path", b"/"),                                        // 1
    (b"age", b"0"),                                          // 2
    (b"content-disposition", b""),                           // 3
    (b"content-length", b"0"),                               // 4
    (b"cookie", b""),                                        // 5
    (b"date", b""),                                          // 6
    (b"etag", b""),                                          // 7
    (b"if-modified-since", b""),                             // 8
    (b"if-none-match", b""),                                 // 9
    (b"last-modified", b""),                                 // 10
    (b"link", b""),                                          // 11
    (b"location", b""),                                      // 12
    (b"referer", b""),                                       // 13
    (b"set-cookie", b""),                                    // 14
    (b":method", b"CONNECT"),                                // 15
    (b":method", b"DELETE"),                                 // 16
    (b":method", b"GET"),                                    // 17
    (b":method", b"HEAD"),                                   // 18
    (b":method", b"OPTIONS"),                                // 19
    (b":method", b"POST"),                                   // 20
    (b":method", b"PUT"),                                    // 21
    (b":scheme", b"http"),                                   // 22
    (b":scheme", b"https"),                                  // 23
    (b":status", b"103"),                                    // 24
    (b":status", b"200"),                                    // 25
    (b":status", b"304"),                                    // 26
    (b":status", b"404"),                                    // 27
    (b":status", b"503"),                                    // 28
    (b"accept", b"*/*"),                                     // 29
    (b"accept", b"application/dns-message"),                 // 30
    (b"accept-encoding", b"gzip, deflate, br"),              // 31
    (b"accept-ranges", b"bytes"),                            // 32
    (b"access-control-allow-headers", b"cache-control"),     // 33
    (b"access-control-allow-headers", b"content-type"),      // 34
    (b"access-control-allow-origin", b"*"),                  // 35
    (b"cache-control", b"max-age=0"),                        // 36
    (b"cache-control", b"max-age=2592000"),                  // 37
    (b"cache-control", b"max-age=604800"),                   // 38
    (b"cache-control", b"no-cache"),                         // 39
    (b"cache-control", b"no-store"),                         // 40
    (b"cache-control", b"public, max-age=31536000"),         // 41
    (b"content-encoding", b"br"),                            // 42
    (b"content-encoding", b"gzip"),                          // 43
    (b"content-type", b"application/dns-message"),           // 44
    (b"content-type", b"application/javascript"),            // 45
    (b"content-type", b"application/json"),                  // 46
    (b"content-type", b"application/x-www-form-urlencoded"), // 47
    (b"content-type", b"image/gif"),                         // 48
    (b"content-type", b"image/jpeg"),                        // 49
    (b"content-type", b"image/png"),                         // 50
    (b"content-type", b"text/css"),                          // 51
    (b"content-type", b"text/html; charset=utf-8"),          // 52
    (b"content-type", b"text/plain"),                        // 53
    (b"content-type", b"text/plain;charset=utf-8"),          // 54
    (b"range", b"bytes=0-"),                                 // 55
    (b"strict-transport-security", b"max-age=31536000"),     // 56
    (
        b"strict-transport-security",
        b"max-age=31536000; includesubdomains",
    ), // 57
    (
        b"strict-transport-security",
        b"max-age=31536000; includesubdomains; preload",
    ), // 58
    (b"vary", b"accept-encoding"),                           // 59
    (b"vary", b"origin"),                                    // 60
    (b"x-content-type-options", b"nosniff"),                 // 61
    (b"x-xss-protection", b"1; mode=block"),                 // 62
    (b":status", b"100"),                                    // 63
    (b":status", b"204"),                                    // 64
    (b":status", b"206"),                                    // 65
    (b":status", b"302"),                                    // 66
    (b":status", b"400"),                                    // 67
    (b":status", b"403"),                                    // 68
    (b":status", b"421"),                                    // 69
    (b":status", b"425"),                                    // 70
    (b":status", b"500"),                                    // 71
    (b"accept-language", b""),                               // 72
    (b"access-control-allow-credentials", b"FALSE"),         // 73
    (b"access-control-allow-credentials", b"TRUE"),          // 74
    (b"access-control-allow-headers", b"*"),                 // 75
    (b"access-control-allow-methods", b"get"),               // 76
    (b"access-control-allow-methods", b"get, post, options"), // 77
    (b"access-control-allow-methods", b"options"),           // 78
    (b"access-control-expose-headers", b"content-length"),   // 79
    (b"access-control-request-headers", b"content-type"),    // 80
    (b"access-control-request-method", b"get"),              // 81
    (b"access-control-request-method", b"post"),             // 82
    (b"alt-svc", b"clear"),                                  // 83
    (b"authorization", b""),                                 // 84
    (
        b"content-security-policy",
        b"script-src 'none'; object-src 'none'; base-uri 'none'",
    ), // 85
    (b"early-data", b"1"),                                   // 86
    (b"expect-ct", b""),                                     // 87
    (b"forwarded", b""),                                     // 88
    (b"if-range", b""),                                      // 89
    (b"origin", b""),                                        // 90
    (b"purpose", b"prefetch"),                               // 91
    (b"server", b""),                                        // 92
    (b"timing-allow-origin", b"*"),                          // 93
    (b"upgrade-insecure-requests", b"1"),                    // 94
    (b"user-agent", b""),                                    // 95
    (b"x-forwarded-for", b""),                               // 96
    (b"x-frame-options", b"deny"),                           // 97
    (b"x-frame-options", b"sameorigin"),                     // 98
];

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefixed_integers_are_incremental_and_bounded() {
        // RFC 7541 Appendix C.1.2 with the three high instruction bits set.
        let wire = [0xff, 0x9a, 0x0a, 0x33];
        assert_eq!(prefixed(&wire[..2], 5), Ok(None));
        assert_eq!(prefixed(&wire, 5), Ok(Some((1337, 3))));
        assert_eq!(prefixed(&[0x20], 5), Ok(Some((0, 1))));
        for bits in 1..=8 {
            let mask = u64::from(u8::MAX >> (8 - bits));
            for number in [
                0,
                mask - 1,
                mask,
                mask + 127,
                mask + 128,
                65536,
                MAX_INTEGER,
            ] {
                let mut input = Vec::new();
                put_integer(&mut input, 0, bits, number);
                for split in 0..input.len() {
                    assert_eq!(prefixed(&input[..split], bits), Ok(None));
                }
                assert_eq!(prefixed(&input, bits), Ok(Some((number, input.len()))));
            }
            let mut input = Vec::new();
            put_integer(&mut input, 0, bits, MAX_INTEGER + 1);
            assert_eq!(prefixed(&input, bits), Err(Error::Invalid));
        }
        assert_eq!(prefixed(&[0xff; 10], 8), Err(Error::Invalid));
        assert_eq!(prefixed(&[0], 0), Err(Error::Invalid));
        assert_eq!(prefixed(&[0], 9), Err(Error::Invalid));
    }

    #[test]
    fn static_name_reference_matches_rfc_9204_appendix_b() {
        let bytes = b"\0\0\x51\x0b/index.html";
        let fields = [(b":path".to_vec(), b"/index.html".to_vec())];
        assert_eq!(encode(&[(b":path", b"/index.html")]), bytes);
        assert_eq!(decode(bytes, 48).unwrap(), fields);
        assert_eq!(decode(bytes, 47), Err(Error::TooLarge));
        for truncated in 3..bytes.len() {
            assert_eq!(decode(&bytes[..truncated], 48), Err(Error::Invalid));
        }
    }

    #[test]
    fn bounds_the_number_of_materialized_fields() {
        let fields = vec![(&b"x"[..], &b"a"[..]); crate::types::MAX_HEADERS + 5];
        assert_eq!(decode(&encode(&fields), 65536), Err(Error::TooLarge));
    }

    #[test]
    fn every_static_row_supports_indexed_and_name_only_references() {
        for (index, &(name, value)) in STATIC.iter().enumerate() {
            let mut field = vec![0, 0];
            put_integer(&mut field, 0xc0, 6, index as u64);
            assert_eq!(
                decode(&field, name.len() + value.len() + 32).unwrap(),
                [(name.to_vec(), value.to_vec())]
            );
            let mut literal = vec![0, 0];
            put_integer(&mut literal, 0x70, 4, index as u64);
            literal.extend_from_slice(b"\x01X");
            assert_eq!(
                decode(&literal, name.len() + 33).unwrap(),
                [(name.to_vec(), b"X".to_vec())]
            );
        }
        assert_eq!(
            encode(&[(b":status", b"200"), (b"content-length", b"0")]),
            [0, 0, 0xd9, 0xc4]
        );
        assert_eq!(
            encode(&[(b"x-frame-options", b"sameorigin")]),
            [0, 0, 0xff, 35]
        );
    }

    #[test]
    fn zero_capacity_rejects_all_dynamic_references_and_negative_base() {
        for bytes in [
            &[][..],
            &[0],
            &[1, 0],
            &[0, 0x80],
            &[0, 0x7f],
            &[0, 0, 0x80],
            &[0, 0, 0x40, 0],
            &[0, 0, 0x60, 0],
            &[0, 0, 0x10],
            &[0, 0, 0x08, 0],
            &[0, 0, 0xff, 36],
            &[0, 0, 0x5f, 84, 0],
            &[0, 0, 0x21],
            &[0, 0, 0x21, b'x'],
            &[0, 0, 0x5f],
        ] {
            assert_eq!(decode(bytes, 256), Err(Error::Invalid), "{bytes:x?}");
        }
        // RFC 9204 section 4.5.1.2 allows a positive Base without references.
        assert_eq!(decode(&[0, 0x7f, 1], 0), Ok(Vec::new()));
    }

    #[test]
    fn compressed_literals_charge_decoded_name_value_and_per_field_overhead() {
        let section = [
            0, 0, 0xd1, // :method GET
            0x3f, 1, 0x25, 0xa8, 0x49, 0xe9, 0x5b, 0xa9, 0x7d, 0x7f, // custom-key
            0x89, 0x25, 0xa8, 0x49, 0xe9, 0x5b, 0xb8, 0xe8, 0xb4, 0xbf, // custom-value
        ];
        let budget = 32 + 7 + 3 + 32 + 10 + 12;
        let fields = decode(&section, budget).unwrap();
        assert_eq!(fields[0], (b":method".to_vec(), b"GET".to_vec()));
        assert_eq!(
            fields[1],
            (b"custom-key".to_vec(), b"custom-value".to_vec())
        );
        for limit in 0..budget {
            assert_eq!(decode(&section, limit), Err(Error::TooLarge));
        }
        assert_eq!(decode(&[0, 0, 0x50, 0x81, 0xff], 512), Err(Error::Invalid));
    }

    #[test]
    fn ordered_repeated_sensitive_and_long_literal_fields_roundtrip() {
        let value = vec![0x80; 4096];
        let fields: &[(&[u8], &[u8])] = &[
            (b"set-cookie", b"session=opaque"),
            (b"set-cookie", b"lang=en"),
            (b"x-long-custom-name", &value),
            (b"x-empty", b""),
        ];
        let encoded = encode(fields);
        assert_eq!(encoded[2], 0x7e);
        let decoded = decode(&encoded, 8192).unwrap();
        assert_eq!(decoded.len(), fields.len());
        for ((name, value), &expected) in decoded.iter().zip(fields) {
            assert_eq!((name.as_slice(), value.as_slice()), expected);
        }
    }
}
