//! Bounds-checked first-byte search for parser delimiters.

/// Return the first occurrence of `needle`, without inspecting bytes outside `bytes`.
#[inline]
pub(crate) fn find(bytes: &[u8], needle: u8) -> Option<usize> {
    // Short inputs cannot fill a vector, so avoid SIMD setup and feature dispatch.
    if bytes.len() < 16 {
        return scalar(bytes, needle);
    }
    #[cfg(target_arch = "x86_64")]
    {
        if bytes.len() >= 64 && std::is_x86_feature_detected!("avx2") {
            // SAFETY: runtime detection establishes AVX2 support. The helper
            // bounds-checks each full vector and delegates only its unscanned tail.
            return unsafe { avx2(bytes, needle) };
        }
        // SAFETY: SSE2 is part of the x86_64 baseline. The helper only loads
        // complete vectors within the slice and scans the remaining tail scalarly.
        unsafe { sse2(bytes, needle) }
    }
    #[cfg(target_arch = "aarch64")]
    {
        if std::arch::is_aarch64_feature_detected!("neon") {
            // SAFETY: runtime detection establishes NEON support. The helper
            // bounds-checks every vector load and scans only the remaining tail.
            return unsafe { neon(bytes, needle) };
        }
        scalar(bytes, needle)
    }
    #[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
    scalar(bytes, needle)
}

#[inline]
fn scalar(bytes: &[u8], needle: u8) -> Option<usize> {
    bytes.iter().position(|&byte| byte == needle)
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "sse2")]
unsafe fn sse2(bytes: &[u8], needle: u8) -> Option<usize> {
    use std::arch::x86_64::*;

    let mut offset = 0;
    // SAFETY: the caller ensures SSE2 support. Rust 1.85 requires an
    // explicit unsafe block for the vector operations as well as the loads.
    unsafe {
        let wanted = _mm_set1_epi8(needle as i8);
        while bytes.len() - offset >= 16 {
            // Offset starts at zero and advances only by complete vectors.
            // The loop proves [offset, offset + 16) is in this initialized slice;
            // loadu permits unaligned pointers and reads exactly these 16 bytes.
            let input = _mm_loadu_si128(bytes.as_ptr().add(offset).cast());
            let matches = _mm_movemask_epi8(_mm_cmpeq_epi8(input, wanted)) as u32;
            if matches != 0 {
                // movemask bit zero represents the first byte, independently of
                // alignment; trailing_zeros therefore selects the first match.
                return Some(offset + matches.trailing_zeros() as usize);
            }
            offset += 16;
        }
    }
    scalar(&bytes[offset..], needle).map(|lane| offset + lane)
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn avx2(bytes: &[u8], needle: u8) -> Option<usize> {
    use std::arch::x86_64::*;

    let mut offset = 0;
    // SAFETY: the caller ensures AVX2 support. Rust 1.85 requires an
    // explicit unsafe block for the vector operations as well as the loads.
    unsafe {
        let wanted = _mm256_set1_epi8(needle as i8);
        while bytes.len() - offset >= 32 {
            // Offset starts at zero and advances only by complete vectors.
            // The loop proves [offset, offset + 32) is in this initialized slice;
            // loadu permits unaligned pointers and reads exactly these 32 bytes.
            let input = _mm256_loadu_si256(bytes.as_ptr().add(offset).cast());
            let matches = _mm256_movemask_epi8(_mm256_cmpeq_epi8(input, wanted)) as u32;
            if matches != 0 {
                // Lane zero maps to bit zero; include bit 31 as unsigned so that
                // a match in the last lane also gives its exact first position.
                return Some(offset + matches.trailing_zeros() as usize);
            }
            offset += 32;
        }
    }
    // SAFETY: SSE2 is guaranteed on x86_64. offset <= bytes.len(), and only
    // the unscanned suffix is passed; the helper bounds-checks its own loads.
    unsafe { sse2(&bytes[offset..], needle) }.map(|lane| offset + lane)
}

#[cfg(target_arch = "aarch64")]
#[target_feature(enable = "neon")]
unsafe fn neon(bytes: &[u8], needle: u8) -> Option<usize> {
    use std::arch::aarch64::*;

    const INDICES: [u8; 16] = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15];
    let mut offset = 0;
    // SAFETY: the caller ensures NEON support. Rust 1.85 requires an
    // explicit unsafe block for the vector operations as well as the loads.
    // INDICES contains 16 initialized bytes and vld1q_u8 allows unaligned loads.
    unsafe {
        let indices = vld1q_u8(INDICES.as_ptr());
        let absent = vdupq_n_u8(255);
        let wanted = vdupq_n_u8(needle);
        while bytes.len() - offset >= 16 {
            // Offset starts at zero and advances only by complete vectors.
            // The loop proves [offset, offset + 16) is in this initialized slice;
            // vld1q_u8 permits unaligned pointers and reads exactly these 16 bytes.
            let input = vld1q_u8(bytes.as_ptr().add(offset));
            let matches = vceqq_u8(input, wanted);
            if vmaxvq_u8(matches) != 0 {
                // Matching lanes retain their byte indices; all others become 255.
                // The minimum is the first matching lane, without re-scanning it.
                let lane = vminvq_u8(vbslq_u8(matches, indices, absent));
                return Some(offset + usize::from(lane));
            }
            offset += 16;
        }
    }
    scalar(&bytes[offset..], needle).map(|lane| offset + lane)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn check(bytes: &[u8], needle: u8, expected: Option<usize>) {
        assert_eq!(
            scalar(bytes, needle),
            expected,
            "scalar needle={needle} bytes={bytes:?}"
        );
        assert_eq!(
            find(bytes, needle),
            expected,
            "dispatch needle={needle} bytes={bytes:?}"
        );
        #[cfg(target_arch = "x86_64")]
        {
            // SAFETY: SSE2 is part of the x86_64 baseline, including test hosts.
            assert_eq!(
                unsafe { sse2(bytes, needle) },
                expected,
                "SSE2 needle={needle} bytes={bytes:?}"
            );
            if std::is_x86_feature_detected!("avx2") {
                // SAFETY: runtime feature detection establishes AVX2 support.
                assert_eq!(
                    unsafe { avx2(bytes, needle) },
                    expected,
                    "AVX2 needle={needle} bytes={bytes:?}"
                );
            }
        }
        #[cfg(target_arch = "aarch64")]
        if std::arch::is_aarch64_feature_detected!("neon") {
            // SAFETY: runtime feature detection establishes NEON support.
            assert_eq!(
                unsafe { neon(bytes, needle) },
                expected,
                "NEON needle={needle} bytes={bytes:?}"
            );
        }
    }

    #[test]
    fn every_needle_and_length_zero_through_eighty_with_outside_sentinels() {
        for needle in 0..=255u8 {
            for prefix in [1, 2, 8, 16, 17, 32] {
                for len in 0..=80 {
                    // The immediately adjacent bytes on both sides match. A
                    // load or scalar scan outside this subslice must not count.
                    let mut storage = [needle; 114];
                    storage[prefix..prefix + len].fill(needle.wrapping_add(1));
                    check(&storage[prefix..prefix + len], needle, None);
                    for position in 0..len {
                        storage[prefix + position] = needle;
                        check(&storage[prefix..prefix + len], needle, Some(position));
                        storage[prefix + position] = needle.wrapping_add(1);
                    }
                }
            }
        }
    }

    #[test]
    fn every_needle_in_every_vector_lane_and_alignment() {
        for needle in 0..=255u8 {
            for prefix in 0..32 {
                let mut storage = [needle.wrapping_add(1); 112];
                for block in 0..5 {
                    for lane in 0..16 {
                        let position = block * 16 + lane;
                        storage[prefix + position] = needle;
                        check(&storage[prefix..prefix + 80], needle, Some(position));
                        storage[prefix + position] = needle.wrapping_add(1);
                    }
                }
            }
        }
    }

    #[test]
    fn returns_first_match_with_multiple_matching_lanes_blocks_and_tail() {
        for needle in 0..=255u8 {
            for prefix in 0..32 {
                let mut storage = [needle.wrapping_add(1); 112];
                for position in (0..80).rev() {
                    // Keep all later matches to test both intra-vector and
                    // inter-vector priority, including a partial final vector.
                    storage[prefix + position] = needle;
                    check(&storage[prefix..prefix + 80], needle, Some(position));
                    if position < 79 {
                        check(&storage[prefix..prefix + 79], needle, Some(position));
                    }
                }
            }
        }
    }

    #[test]
    fn deterministic_random_differential() {
        // Fixed xorshift seed keeps failures reproducible without dependencies.
        let mut state = 0x61c8_8646_80b5_83ebu64;
        let mut next = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        let mut storage = [0u8; 1088];
        for iteration in 0..8192 {
            let len = next() as usize % 1025;
            let prefix = next() as usize % 32;
            for byte in &mut storage {
                *byte = next() as u8;
            }
            let needle = next() as u8;
            if iteration % 4 == 0 {
                // Include deliberately absent needles and late injected hits.
                for byte in &mut storage[prefix..prefix + len] {
                    if *byte == needle {
                        *byte = needle.wrapping_add(1);
                    }
                }
                if iteration % 8 == 0 && len != 0 {
                    let position = next() as usize % len;
                    storage[prefix + position] = needle;
                }
            }
            let bytes = &storage[prefix..prefix + len];
            let expected = bytes
                .iter()
                .enumerate()
                .find_map(|(index, &byte)| (byte == needle).then_some(index));
            check(bytes, needle, expected);
        }
    }
}
