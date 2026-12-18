//! Byte-only HTTP syntax checks with runtime-selected, bounds-checked SIMD.
//! Empty slices are valid here; callers enforce nonempty tokens where required.

#[path = "byteclass/search.rs"]
mod search;

/// Find a parser delimiter through the same architecture-dispatched backend.
#[inline]
pub(crate) fn find(bytes: &[u8], needle: u8) -> Option<usize> {
    search::find(bytes, needle)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Class {
    Token,
    LowerToken,
    HeaderValue,
    Uri,
}

/// Classify without architecture-specific instructions or dispatch overhead.
/// Header values are checked as bytes, not validated as UTF-8.
#[inline]
pub(crate) fn scalar(bytes: &[u8], class: Class) -> bool {
    match class {
        Class::LowerToken => bytes.iter().all(|&byte| allowed(byte, Class::LowerToken)),
        Class::Token => bytes.iter().all(|&byte| allowed(byte, Class::Token)),
        Class::HeaderValue => bytes.iter().all(|&byte| allowed(byte, Class::HeaderValue)),
        Class::Uri => bytes.iter().all(|&byte| allowed(byte, Class::Uri)),
    }
}

#[inline]
const fn allowed(byte: u8, class: Class) -> bool {
    match class {
        Class::LowerToken => !byte.is_ascii_uppercase() && allowed(byte, Class::Token),
        Class::Token => {
            byte.is_ascii_alphanumeric()
                || matches!(
                    byte,
                    b'!' | b'#'
                        | b'$'
                        | b'%'
                        | b'&'
                        | b'\''
                        | b'*'
                        | b'+'
                        | b'-'
                        | b'.'
                        | b'^'
                        | b'_'
                        | b'`'
                        | b'|'
                        | b'~'
                )
        }
        Class::HeaderValue => byte == b'\t' || !byte.is_ascii_control(),
        Class::Uri => byte > b' ' && byte < 0x7f && byte != b'#',
    }
}

/// Select SIMD only for inputs large enough to amortize feature dispatch.
#[inline]
pub(crate) fn all(bytes: &[u8], class: Class) -> bool {
    if bytes.len() < 8 {
        return scalar(bytes, class);
    }
    #[cfg(target_arch = "x86_64")]
    if std::is_x86_feature_detected!("ssse3") {
        // SAFETY: runtime detection establishes SSSE3; the backend bounds-checks
        // every complete vector load, including the overlapping final vector.
        return unsafe { ssse3(bytes, class) };
    }
    #[cfg(target_arch = "aarch64")]
    if std::arch::is_aarch64_feature_detected!("neon") {
        // SAFETY: runtime detection establishes NEON; the backend bounds-checks
        // every complete vector load, including the overlapping final vector.
        return unsafe { neon(bytes, class) };
    }
    scalar(bytes, class)
}

/// Available long-input backend (short inputs deliberately still use scalar).
#[allow(dead_code)] // Diagnostic entry point for the standalone benchmark.
pub(crate) fn backend_name() -> &'static str {
    #[cfg(target_arch = "x86_64")]
    if std::is_x86_feature_detected!("ssse3") {
        return "ssse3";
    }
    #[cfg(target_arch = "aarch64")]
    if std::arch::is_aarch64_feature_detected!("neon") {
        return "neon";
    }
    "scalar"
}

// A byte is allowed exactly when low[byte & 15] & high[byte >> 4] != 0.
// Token/URI assign one bit to each ASCII high nibble and zero to non-ASCII.
// HeaderValue groups high nibbles with identical low-nibble acceptance:
// 0: TAB only; 1: none; 2..6: all; 7: all except DEL; 8..15: all.
#[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
struct Tables {
    low: [u8; 16],
    high: [u8; 16],
}

#[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
const fn make_tables(class: Class) -> Tables {
    let mut high = [0; 16];
    let mut nibble = 0;
    while nibble < 16 {
        high[nibble] = match class {
            Class::HeaderValue => match nibble {
                0 => 1,
                1 => 0,
                2..=6 => 2,
                7 => 4,
                _ => 8,
            },
            _ => {
                if nibble < 8 {
                    1 << nibble
                } else {
                    0
                }
            }
        };
        nibble += 1;
    }
    let mut low = [0; 16];
    let mut byte = 0;
    while byte < 256 {
        if allowed(byte as u8, class) {
            low[byte & 15] |= high[byte >> 4];
        }
        byte += 1;
    }
    Tables { low, high }
}

#[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
fn tables(class: Class) -> &'static Tables {
    const LOWER_TOKEN: Tables = make_tables(Class::LowerToken);
    const TOKEN: Tables = make_tables(Class::Token);
    const HEADER_VALUE: Tables = make_tables(Class::HeaderValue);
    const URI: Tables = make_tables(Class::Uri);
    match class {
        Class::LowerToken => &LOWER_TOKEN,
        Class::Token => &TOKEN,
        Class::HeaderValue => &HEADER_VALUE,
        Class::Uri => &URI,
    }
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "ssse3")]
unsafe fn ssse3(bytes: &[u8], class: Class) -> bool {
    use std::arch::x86_64::*;

    if bytes.len() < 8 {
        return scalar(bytes, class);
    }
    let table = tables(class);
    let mut offset = 0;
    // SAFETY: the caller ensures SSSE3 support. Rust 1.85 requires an
    // explicit unsafe block for the vector operations as well as the loads.
    // Both lookup tables contain exactly 16 bytes and allow unaligned loads.
    unsafe {
        let low = _mm_loadu_si128(table.low.as_ptr().cast());
        let high = _mm_loadu_si128(table.high.as_ptr().cast());
        let mask = _mm_set1_epi8(15);
        let zero = _mm_setzero_si128();
        let valid = |input| {
            let low_index = _mm_and_si128(input, mask);
            // The mask removes adjacent-byte bits introduced by the 16-bit shift.
            let high_index = _mm_and_si128(_mm_srli_epi16::<4>(input), mask);
            let bits = _mm_and_si128(
                _mm_shuffle_epi8(low, low_index),
                _mm_shuffle_epi8(high, high_index),
            );
            _mm_movemask_epi8(_mm_cmpeq_epi8(bits, zero)) == 0
        };
        let Some(last) = bytes.len().checked_sub(16) else {
            // For 8..=15 bytes, the first and last eight bytes together
            // cover the slice. Rechecking overlapping lanes is harmless.
            return valid(_mm_unpacklo_epi64(
                _mm_loadl_epi64(bytes.as_ptr().cast()),
                _mm_loadl_epi64(bytes.as_ptr().add(bytes.len() - 8).cast()),
            ));
        };
        // Full loads start at or before len - 16, including the final
        // overlapping vector when the length is not a multiple of 16.
        let block = |offset| _mm_loadu_si128(bytes.as_ptr().add(offset).cast());
        while offset < last {
            if !valid(block(offset)) {
                return false;
            }
            offset += 16;
        }
        valid(block(last))
    }
}

#[cfg(target_arch = "aarch64")]
#[target_feature(enable = "neon")]
unsafe fn neon(bytes: &[u8], class: Class) -> bool {
    use std::arch::aarch64::*;

    if bytes.len() < 8 {
        return scalar(bytes, class);
    }
    let table = tables(class);
    let mut offset = 0;
    // SAFETY: the caller ensures NEON support. Rust 1.85 requires an
    // explicit unsafe block for the vector operations as well as the loads.
    // Both lookup tables contain exactly 16 bytes and allow unaligned loads.
    unsafe {
        // Only bytes 0..31 (except TAB) and DEL are invalid in a field
        // value. TBX replaces the DEL mask for indices below 32, leaving
        // higher bytes, including obs-text, classified by the comparison.
        if class == Class::HeaderValue && bytes.len() >= 16 {
            let reject = vdupq_n_u8(0xff);
            let controls = uint8x16x2_t(vsetq_lane_u8::<9>(0, reject), reject);
            let invalid = |offset| {
                let input = vld1q_u8(bytes.as_ptr().add(offset));
                vqtbx2q_u8(vceqq_u8(input, vdupq_n_u8(127)), controls, input)
            };
            // Check two complete vectors with one horizontal reduction.
            while bytes.len() - offset >= 32 {
                if vmaxvq_u8(vorrq_u8(invalid(offset), invalid(offset + 16))) != 0 {
                    return false;
                }
                offset += 32;
            }
            if offset == bytes.len() {
                return true;
            }
            // Overlap the last full vector when fewer than 16 bytes remain.
            let last = bytes.len() - 16;
            if offset < last && vmaxvq_u8(invalid(offset)) != 0 {
                return false;
            }
            return vmaxvq_u8(invalid(last)) == 0;
        }
        let low = vld1q_u8(table.low.as_ptr());
        let high = vld1q_u8(table.high.as_ptr());
        let mask = vdupq_n_u8(15);
        let valid = |input| {
            let bits = vandq_u8(
                vqtbl1q_u8(low, vandq_u8(input, mask)),
                vqtbl1q_u8(high, vshrq_n_u8::<4>(input)),
            );
            vminvq_u8(bits) != 0
        };
        let Some(last) = bytes.len().checked_sub(16) else {
            // For 8..=15 bytes, the first and last eight bytes together
            // cover the slice. Rechecking overlapping lanes is harmless.
            return valid(vcombine_u8(
                vld1_u8(bytes.as_ptr()),
                vld1_u8(bytes.as_ptr().add(bytes.len() - 8)),
            ));
        };
        // Full loads start at or before len - 16, including the final
        // overlapping vector when the length is not a multiple of 16.
        let block = |offset| vld1q_u8(bytes.as_ptr().add(offset));
        while offset < last {
            if !valid(block(offset)) {
                return false;
            }
            offset += 16;
        }
        valid(block(last))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const CLASSES: [Class; 4] = [
        Class::Token,
        Class::LowerToken,
        Class::HeaderValue,
        Class::Uri,
    ];

    // Independent specification, so tests also check scalar and LUT generation.
    fn expected_byte(byte: u8, class: Class) -> bool {
        match class {
            Class::Token => {
                b"!#$%&'*+-.^_`|~0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"
                    .contains(&byte)
            }
            Class::LowerToken => {
                b"!#$%&'*+-.^_`|~0123456789abcdefghijklmnopqrstuvwxyz".contains(&byte)
            }
            Class::HeaderValue => byte == 9 || (byte >= 32 && byte != 127),
            Class::Uri => (33..=126).contains(&byte) && byte != 35,
        }
    }

    fn check(bytes: &[u8], class: Class, expected: bool) {
        assert_eq!(
            scalar(bytes, class),
            expected,
            "scalar {class:?}: {bytes:?}"
        );
        assert_eq!(all(bytes, class), expected, "dispatch {class:?}: {bytes:?}");
        #[cfg(target_arch = "x86_64")]
        if std::is_x86_feature_detected!("ssse3") {
            // SAFETY: feature detection establishes the native backend precondition.
            let actual = unsafe { ssse3(bytes, class) };
            assert_eq!(actual, expected, "SSSE3 {class:?}: {bytes:?}");
        }
        #[cfg(target_arch = "aarch64")]
        if std::arch::is_aarch64_feature_detected!("neon") {
            // SAFETY: feature detection establishes the native backend precondition.
            let actual = unsafe { neon(bytes, class) };
            assert_eq!(actual, expected, "NEON {class:?}: {bytes:?}");
        }
    }

    #[test]
    fn exhaustive_single_bytes_and_homogeneous_vectors() {
        for class in CLASSES {
            check(&[], class, true);
            for byte in 0..=255u8 {
                let expected = expected_byte(byte, class);
                check(&[byte], class, expected);
                check(&[byte; 80], class, expected);
                #[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
                {
                    let table = tables(class);
                    assert_eq!(
                        table.low[(byte & 15) as usize] & table.high[(byte >> 4) as usize] != 0,
                        expected,
                        "LUT {class:?}: {byte}",
                    );
                }
            }
        }
    }

    #[test]
    fn every_byte_in_each_vector_lane_at_every_prefix_alignment() {
        for class in CLASSES {
            for prefix in 0..32 {
                // Invalid sentinels outside the slice must never affect a result.
                let mut storage = [0u8; 111];
                storage[prefix..prefix + 48].fill(b'a');
                for lane in 0..16 {
                    let position = prefix + 16 + lane;
                    for byte in 0..=255u8 {
                        storage[position] = byte;
                        check(
                            &storage[prefix..prefix + 48],
                            class,
                            expected_byte(byte, class),
                        );
                    }
                    storage[position] = b'a';
                }
            }
        }
    }

    #[test]
    fn short_vector_covers_every_byte_and_ignores_outside_sentinels() {
        for class in CLASSES {
            for len in 8..16 {
                let mut bytes = [0; 17];
                bytes[1..=len].fill(b'a');
                for position in 1..=len {
                    for byte in 0..=255 {
                        bytes[position] = byte;
                        check(&bytes[1..=len], class, expected_byte(byte, class));
                    }
                    bytes[position] = b'a';
                }
            }
        }
    }

    #[test]
    fn lengths_zero_through_eighty_and_vector_tail_boundaries() {
        const PROBES: [u8; 15] = [
            0, 9, 10, 13, 31, 32, 35, 65, 90, 95, 126, 127, 128, 159, 255,
        ];
        for class in CLASSES {
            for prefix in 0..32 {
                for len in 0..=80 {
                    let mut storage = [0u8; 143];
                    storage[prefix..prefix + len].fill(b'a');
                    check(&storage[prefix..prefix + len], class, true);
                    for position in [
                        0,
                        14,
                        15,
                        16,
                        17,
                        30,
                        31,
                        32,
                        33,
                        47,
                        48,
                        63,
                        64,
                        79,
                        len.saturating_sub(1),
                    ] {
                        if position >= len {
                            continue;
                        }
                        for byte in PROBES {
                            storage[prefix + position] = byte;
                            check(
                                &storage[prefix..prefix + len],
                                class,
                                expected_byte(byte, class),
                            );
                        }
                        storage[prefix + position] = b'a';
                    }
                }
            }
        }
    }

    #[test]
    fn header_values_check_both_halves_of_each_pair_and_the_tail() {
        for len in [31, 32, 33, 47, 48, 63, 64, 65, 95, 96, 97, 127, 128, 129] {
            let mut bytes = [0; 131];
            let input = &mut bytes[1..=len];
            for (i, byte) in input.iter_mut().enumerate() {
                *byte = [b' ', b'\t', 0x80, b'~', 0xff, b'a'][i % 6];
            }
            for i in 0..len {
                let old = input[i];
                for byte in [0, 8, 9, 10, 13, 31, 32, 126, 127, 128, 255] {
                    input[i] = byte;
                    check(
                        input,
                        Class::HeaderValue,
                        expected_byte(byte, Class::HeaderValue),
                    );
                }
                input[i] = old;
            }
        }
    }

    #[test]
    fn representative_ascii_utf8_and_non_utf8() {
        let samples: &[&[u8]] = &[
            b"",
            b"GET",
            b"!#$%&'*+-.^_`|~0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz",
            b"/path/to/resource?query=value&other=%20",
            b"fragment#not-a-request-target",
            b"header value with spaces\tand a tab",
            b"line\r\nbreak",
            b"embedded\0nul",
            "café / 中文 / 🚀".as_bytes(),
            &[0x80, 0x9f, 0xc0, 0xff],
            &[0x7f],
        ];
        for class in CLASSES {
            for &sample in samples {
                check(
                    sample,
                    class,
                    sample.iter().all(|&byte| expected_byte(byte, class)),
                );
                let repeated = sample.repeat(4);
                check(
                    &repeated,
                    class,
                    repeated.iter().all(|&byte| expected_byte(byte, class)),
                );
            }
        }
    }

    #[test]
    fn backend_name_matches_runtime_detection() {
        #[cfg(target_arch = "x86_64")]
        if std::is_x86_feature_detected!("ssse3") {
            assert_eq!(backend_name(), "ssse3");
            return;
        }
        #[cfg(target_arch = "aarch64")]
        if std::arch::is_aarch64_feature_detected!("neon") {
            assert_eq!(backend_name(), "neon");
            return;
        }
        assert_eq!(backend_name(), "scalar");
    }
}
