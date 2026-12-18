//! Decode HPACK and QPACK string literals using the canonical code in RFC 7541, Appendix B.

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Error {
    Invalid,
    TooLarge,
}

#[derive(Clone, Copy)]
pub(crate) enum Overflow {
    // Dynamic HPACK state requires checking the rest of the string even
    // when we can no longer retain it. QPACK inserts are decoded separately.
    Validate,
    Stop,
}

// Bit lengths in symbol order (0..=255, then EOS). Among codes of the same
// length the RFC assigns consecutive integers in increasing symbol order.
const LENGTHS: [u8; 257] = [
    13, 23, 28, 28, 28, 28, 28, 28, 28, 24, 30, 28, 28, 30, 28, 28, 28, 28, 28, 28, 28, 28, 30, 28,
    28, 28, 28, 28, 28, 28, 28, 28, 6, 10, 10, 12, 13, 6, 8, 11, 10, 10, 8, 11, 8, 6, 6, 6, 5, 5,
    5, 6, 6, 6, 6, 6, 6, 6, 7, 8, 15, 6, 12, 10, 13, 6, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7,
    7, 7, 7, 7, 7, 7, 7, 7, 8, 7, 8, 13, 19, 13, 14, 6, 15, 5, 6, 5, 6, 5, 6, 6, 6, 5, 7, 7, 6, 6,
    6, 5, 6, 7, 6, 5, 5, 6, 7, 7, 7, 7, 7, 15, 11, 14, 13, 28, 20, 22, 20, 20, 22, 22, 22, 23, 22,
    23, 23, 23, 23, 23, 24, 23, 24, 24, 22, 23, 24, 23, 23, 23, 23, 21, 22, 23, 22, 23, 23, 24, 22,
    21, 20, 22, 22, 23, 23, 21, 23, 22, 22, 24, 21, 22, 23, 23, 21, 21, 22, 21, 23, 22, 23, 23, 20,
    22, 22, 22, 23, 22, 22, 23, 26, 26, 20, 19, 22, 23, 22, 25, 26, 26, 26, 27, 27, 26, 24, 25, 19,
    21, 26, 27, 27, 26, 27, 24, 21, 21, 26, 26, 28, 27, 27, 27, 20, 24, 20, 21, 22, 21, 21, 23, 22,
    22, 25, 25, 24, 24, 26, 23, 26, 27, 26, 26, 27, 27, 27, 27, 27, 28, 27, 27, 27, 27, 27, 26, 30,
];

// The full binary tree has 256 branches. Edges below 256 lead to another
// branch; all other edges identify a symbol plus 256. Build once at compile
// time, without allocating or initializing per-worker state.
static TREE: [[u16; 2]; 256] = {
    let mut tree = [[0; 2]; 256];
    let mut next = 1;
    let mut code = 0u32;
    let mut width = 1;
    while width <= 30 {
        code <<= 1;
        let mut symbol = 0;
        while symbol < LENGTHS.len() {
            if LENGTHS[symbol] == width {
                let mut branch = 0;
                let mut bits = width;
                while bits > 1 {
                    bits -= 1;
                    let edge = &mut tree[branch][((code >> bits) & 1) as usize];
                    if *edge == 0 {
                        *edge = next;
                        next += 1;
                    }
                    branch = *edge as usize;
                }
                let leaf = &mut tree[branch][(code & 1) as usize];
                assert!(*leaf == 0);
                *leaf = 256 + symbol as u16;
                code += 1;
            }
            symbol += 1;
        }
        width += 1;
    }
    assert!(next == 256 && code == 1 << 30);
    tree
};

// Each code consumes at least five bits, so four bits can finish at most
// one symbol. The next-state lookup is independent of symbol emission.
// All connections share these 12 KiB of compile-time tables.
#[derive(Clone, Copy)]
struct Transitions {
    next: [u8; 256],
    symbols: [u16; 256],
}

static STEPS: [Transitions; 16] = {
    let mut steps = [Transitions {
        next: [0; 256],
        symbols: [0; 256],
    }; 16];
    let mut branch = 0;
    while branch < 256 {
        let mut nibble = 0;
        while nibble < 16 {
            let mut state = branch;
            let mut symbol = 0;
            let mut bits = 4;
            while bits != 0 {
                bits -= 1;
                let edge = TREE[state][(nibble >> bits) & 1];
                if edge < 256 {
                    state = edge as usize;
                } else {
                    assert!(symbol == 0);
                    symbol = edge;
                    state = 0;
                }
            }
            steps[nibble].next[branch] = state as u8;
            steps[nibble].symbols[branch] = symbol;
            nibble += 1;
        }
        branch += 1;
    }
    steps
};

// Valid final states are the root and the first seven all-ones EOS prefixes.
static VALID_END: [bool; 256] = {
    let mut valid = [false; 256];
    valid[0] = true;
    let mut state = 0;
    let mut bits = 0;
    while bits < 7 {
        state = TREE[state][1] as usize;
        valid[state] = true;
        bits += 1;
    }
    valid
};

// The ten shortest codes are 00000 through 01001, in symbol order.
// Eight of them leave the decoder back at the root on a byte boundary.
fn short_group(&[a, b, c, d, e]: &[u8; 5]) -> Option<[u8; 8]> {
    let bits = u64::from_be_bytes([0, 0, 0, a, b, c, d, e]);
    let mut decoded = [0; 8];
    for (i, byte) in decoded.iter_mut().enumerate() {
        let code = (bits >> (35 - 5 * i)) & 31;
        *byte = *b"012aceiost".get(code as usize)?;
    }
    Some(decoded)
}

pub(crate) fn decode(mut input: &[u8], limit: usize, policy: Overflow) -> Result<Vec<u8>, Error> {
    let mut output = Vec::with_capacity(limit.min(input.len().saturating_mul(8) / 5));
    let mut overflow = false;
    // Decode only whole groups at the start of the literal. On a miss,
    // leave the entire group for the state machine, including its padding.
    while let Some((group, rest)) = input.split_first_chunk::<5>() {
        let Some(decoded) = short_group(group) else {
            break;
        };
        if limit - output.len() >= decoded.len() {
            output.extend_from_slice(&decoded);
        } else if matches!(policy, Overflow::Stop) {
            return Err(Error::TooLarge);
        } else {
            overflow = true;
        }
        input = rest;
    }
    let mut state = 0;
    for &byte in input {
        for nibble in [byte >> 4, byte & 15] {
            let step = &STEPS[usize::from(nibble)];
            let symbol = step.symbols[state];
            state = usize::from(step.next[state]);
            match symbol {
                0 => {}
                512 => return Err(Error::Invalid), // EOS is never a data symbol.
                symbol if output.len() < limit => output.push((symbol - 256) as u8),
                _ if matches!(policy, Overflow::Stop) => return Err(Error::TooLarge),
                _ => overflow = true,
            }
        }
    }
    if !VALID_END[state] {
        Err(Error::Invalid)
    } else if overflow {
        Err(Error::TooLarge)
    } else {
        Ok(output)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Bit-at-a-time reference for the four-bit decoder.
    fn bitwise(input: &[u8], limit: usize, policy: Overflow) -> Result<Vec<u8>, Error> {
        let mut output = Vec::new();
        let mut overflow = false;
        let mut branch = 0usize;
        let mut trailing = 0;
        for &byte in input {
            for shift in (0..8).rev() {
                let edge = TREE[branch][usize::from((byte >> shift) & 1)];
                match edge {
                    0..=255 => {
                        branch = usize::from(edge);
                        trailing += 1;
                    }
                    256..=511 => {
                        if output.len() < limit {
                            output.push((edge - 256) as u8);
                        } else if matches!(policy, Overflow::Stop) {
                            return Err(Error::TooLarge);
                        } else {
                            overflow = true;
                        }
                        branch = 0;
                        trailing = 0;
                    }
                    _ => return Err(Error::Invalid), // EOS is never a data symbol.
                }
            }
        }
        // The only legal padding is a prefix of the all-ones EOS, at most
        // seven bits. It must fit entirely within the final octet.
        if trailing > 7 {
            return Err(Error::Invalid);
        }
        let mask = (1u8 << trailing) - 1;
        if input.last().is_some_and(|byte| byte & mask != mask) {
            return Err(Error::Invalid);
        }
        if overflow {
            Err(Error::TooLarge)
        } else {
            Ok(output)
        }
    }

    #[test]
    fn matches_bitwise_decoder_including_limits_and_malformed_tails() {
        let check = |bytes: &[u8]| {
            for policy in [Overflow::Stop, Overflow::Validate] {
                for limit in [0, 1, usize::MAX] {
                    assert_eq!(
                        super::decode(bytes, limit, policy),
                        bitwise(bytes, limit, policy),
                        "{bytes:02x?}, limit {limit}"
                    );
                }
            }
        };
        for word in 0..=u16::MAX {
            check(&word.to_be_bytes());
        }
        // Reach the deeper branches and the EOS leaf at different offsets.
        for first in 0..=255 {
            check(&[first, 0xff, 0xff, 0xff, 0xff, 0x07]);
            check(&[0xff, 0xff, 0xff, first, 0x7f]);
        }
    }

    fn decode(input: &[u8], limit: usize) -> Result<Vec<u8>, Error> {
        super::decode(input, limit, Overflow::Stop)
    }

    #[test]
    fn shortest_codes_preserve_limits_and_transitions_to_longer_codes() {
        // Two blocks of eight five-bit codes, covering the entire alphabet.
        let dense = [0x00, 0x44, 0x32, 0x14, 0xc7, 0x42, 0x40, 0x11, 0x0c, 0x85];
        assert_eq!(decode(&dense, 16).unwrap(), b"012aceiost012ace");
        assert_eq!(decode(&[0; 1000], 1600).unwrap(), [b'0'; 1600]);

        let check = |input: &[u8]| {
            for policy in [Overflow::Stop, Overflow::Validate] {
                for limit in [0, 7, 8, 9, 15, 16, 17, 23, 24, 25, usize::MAX] {
                    assert_eq!(
                        super::decode(input, limit, policy),
                        bitwise(input, limit, policy),
                        "{input:02x?}, limit {limit}"
                    );
                }
            }
        };
        for tail in [&[0x07][..], &[0x06], &[0xff; 4], &[0; 5], &dense] {
            check(&[&dense[..], tail].concat());
        }
        // The first longer code can start anywhere in a candidate group.
        for position in 0..8 {
            for prefix in 0..32u64 {
                let bits = (prefix << (35 - position * 5)).to_be_bytes();
                check(&[&dense[..], &bits[3..], &[0xff, 0x07]].concat());
            }
        }
    }

    #[test]
    fn dynamic_decoder_validates_padding_even_after_overflow() {
        assert_eq!(
            super::decode(&[6], 0, Overflow::Validate),
            Err(Error::Invalid)
        );
        assert_eq!(
            super::decode(&[7], 0, Overflow::Validate),
            Err(Error::TooLarge)
        );
        assert_eq!(super::decode(&[6], 0, Overflow::Stop), Err(Error::TooLarge));
    }

    #[test]
    fn rfc_7541_appendix_c_literals() {
        let cases: &[(&[u8], &[u8])] = &[
            (
                &[
                    0xf1, 0xe3, 0xc2, 0xe5, 0xf2, 0x3a, 0x6b, 0xa0, 0xab, 0x90, 0xf4, 0xff,
                ],
                b"www.example.com",
            ),
            (&[0xa8, 0xeb, 0x10, 0x64, 0x9c, 0xbf], b"no-cache"),
            (
                &[0x25, 0xa8, 0x49, 0xe9, 0x5b, 0xa9, 0x7d, 0x7f],
                b"custom-key",
            ),
            (
                &[0x25, 0xa8, 0x49, 0xe9, 0x5b, 0xb8, 0xe8, 0xb4, 0xbf],
                b"custom-value",
            ),
        ];
        for &(wire, plain) in cases {
            assert_eq!(decode(wire, plain.len()).unwrap(), plain);
            assert_eq!(decode(wire, plain.len() - 1), Err(Error::TooLarge));
        }
    }

    #[test]
    fn checks_padding_and_eos_at_arbitrary_bit_offsets() {
        assert_eq!(decode(&[], 0), Ok(Vec::new()));
        assert_eq!(decode(&[0x07], 1), Ok(vec![b'0']));
        assert_eq!(decode(&[0x00; 5], 8), Ok(vec![b'0'; 8]));
        assert_eq!(decode(&[0xff, 0xc7], 1), Ok(vec![0]));
        assert_eq!(decode(&[0xff, 0xff, 0xfb, 0xbf], 1), Ok(vec![255]));
        for invalid in [
            &[0x06][..],
            &[0xff],
            &[0x07, 0xff],
            &[0xff; 4],
            &[0x07, 0xff, 0xff, 0xff, 0xff],
        ] {
            assert_eq!(decode(invalid, 16), Err(Error::Invalid));
        }
    }
}
