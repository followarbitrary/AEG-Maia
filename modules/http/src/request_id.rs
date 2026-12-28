//! Per-request IDs from bounded HTTP header samples, time and fresh OS randomness.
use crate::wire::SpareStrings;
use ring::digest::{self, SHA256};
use ring::rand::{SecureRandom, SystemRandom};
use std::time::{SystemTime, UNIX_EPOCH};

/// Length of the hex-encoded, 128-bit request ID.
pub(crate) const ID_BYTES: usize = 32;
// Only the empty hex output buffer is reusable. Random material and the
// digest are generated independently for every request.
thread_local! {
    static SPARE: SpareStrings = const { SpareStrings::new() };
}

pub(crate) fn recycle(mut id: String) {
    if id.capacity() == ID_BYTES {
        id.clear();
        SPARE.with(|spares| spares.put(id));
    }
}

const HEADER_SCAN_LIMIT: usize = 1024;
const HEADER_SAMPLE_BYTES: usize = 256;

#[cfg(test)]
thread_local! {
    pub(crate) static BOUNDARY_SEARCHES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Use only after the HTTP/1 parser has isolated the complete wire head.
/// Two or more leading empty lines used to terminate the sample immediately.
pub(crate) fn parsed_head(input: &[u8]) -> &[u8] {
    if input.starts_with(b"\r\n\r\n") {
        &input[..4]
    } else {
        &input[..input.len().min(HEADER_SCAN_LIMIT)]
    }
}

/// For errors before a valid head is available, inspect at most 1 KiB
/// and stop at the end of the protocol headers.
pub(crate) fn header_data(input: &[u8]) -> &[u8] {
    #[cfg(test)]
    BOUNDARY_SEARCHES.set(BOUNDARY_SEARCHES.get() + 1);
    let prefix = &input[..input.len().min(HEADER_SCAN_LIMIT)];
    let end = prefix
        .windows(4)
        .position(|bytes| bytes == b"\r\n\r\n")
        .map_or(prefix.len(), |position| position + 4);
    &prefix[..end]
}

/// Hash a random window (up to 256 bytes) from the first 1 KiB of the request line/
/// headers together with a timestamp and a fresh 256-bit OS-random value. Bodies
/// must be excluded by the caller (parsed_head or header_data for HTTP/1,
/// the decoded path or URI for multiplexed requests). No counter or
/// inherited userspace RNG state is used. Identical requests at the same instant
/// still get independent random inputs on every worker and deployment.
///
/// The digest is truncated to 128 bits: collisions are negligibly likely, not
/// impossible. This opaque correlation ID is not an authentication credential.
/// Random-source failure returns None; the transport must close without dispatch.
pub(crate) fn generate(request_data: &[u8]) -> Option<String> {
    generate_with(request_data, crate::clock::wall_time(), |random| {
        SystemRandom::new().fill(random).is_ok()
    })
}

// A busy HTTP/1 turn can need many IDs. Draw independent 32-byte slices in
// one SystemRandom fill, never keeping leftovers across scheduler turns or workers.
// Give sparse turns one value at a time. Some wakes only drive responses.
pub(crate) fn for_turn(count: usize) -> impl FnMut(&[u8]) -> Option<String> {
    let mut ids = tick_generator(count, |bytes| SystemRandom::new().fill(bytes).is_ok());
    move |data| ids(data, crate::clock::wall_time())
}

fn tick_generator(
    count: usize,
    mut fill: impl FnMut(&mut [u8]) -> bool,
) -> impl FnMut(&[u8], SystemTime) -> Option<String> {
    // A full turn typically serves both requests and responses. Bound the
    // read even on longer turns and refill only when another ID is needed.
    let mut pool = [[0_u8; 32]; 16];
    let batch = (count / 2).clamp(1, pool.len());
    let mut next = batch;
    move |data, now| {
        generate_with(data, now, |random| {
            if next == batch {
                if !fill(pool[..batch].as_flattened_mut()) {
                    return false;
                }
                next = 0;
            }
            *random = pool[next];
            next += 1;
            true
        })
    }
}

fn generate_with(
    request_data: &[u8],
    now: SystemTime,
    fill_random: impl FnOnce(&mut [u8; 32]) -> bool,
) -> Option<String> {
    let mut random = [0; 32];
    if !fill_random(&mut random) {
        return None;
    }
    // Encode the sign too, so clocks before the epoch remain valid and distinct.
    // Clock rollback/coarse resolution is safe: uniqueness relies on fresh entropy.
    let (before_epoch, timestamp) = match now.duration_since(UNIX_EPOCH) {
        Ok(duration) => (0, duration),
        Err(error) => (1, error.duration()),
    };
    let headers = &request_data[..request_data.len().min(HEADER_SCAN_LIMIT)];
    let sample_len = headers.len().min(HEADER_SAMPLE_BYTES);
    let selector = u32::from_be_bytes([random[0], random[1], random[2], random[3]]);
    let start = selector as usize % (headers.len() - sample_len + 1);
    let sample = &headers[start..start + sample_len];
    // Feed the fixed-width v2 prefix in one update. Preserve each byte,
    // including the timestamp sign and the big-endian sample length.
    let mut prefix = [0u8; 80];
    prefix[..23].copy_from_slice(b"maia-http-request-id-v2");
    prefix[23] = before_epoch;
    prefix[24..40].copy_from_slice(&timestamp.as_nanos().to_be_bytes());
    prefix[40..72].copy_from_slice(&random);
    prefix[72..].copy_from_slice(&(sample.len() as u64).to_be_bytes());
    let mut hash = digest::Context::new(&SHA256);
    hash.update(&prefix);
    hash.update(sample);
    let hash = hash.finish();
    let mut id = SPARE.with(SpareStrings::take);
    id.reserve_exact(ID_BYTES);
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut encoded = [0u8; ID_BYTES];
    for (pair, &byte) in encoded.chunks_exact_mut(2).zip(hash.as_ref()) {
        pair[0] = HEX[(byte >> 4) as usize];
        pair[1] = HEX[(byte & 0x0f) as usize];
    }
    id.push_str(std::str::from_utf8(&encoded).expect("ASCII hex digits"));
    Some(id)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;
    use std::time::Duration;

    const REQUEST: &[u8] =
        b"POST /submit?q=one HTTP/1.1\r\nHost: example.test\r\nContent-Length: 3\r\n\r\na\0b";

    fn fixed_id(data: &[u8], now: SystemTime, random: u8) -> String {
        generate_with(header_data(data), now, |bytes| {
            bytes.fill(random);
            true
        })
        .unwrap()
    }

    #[test]
    fn burst_of_completions_keeps_only_empty_id_buffers() {
        let take = || SPARE.with(SpareStrings::take);
        while take().capacity() != 0 {}
        let ids: Vec<_> = (0..3).map(|_| "f".repeat(ID_BYTES)).collect();
        let addresses: Vec<_> = ids.iter().map(|id| id.as_ptr()).collect();
        for id in ids {
            recycle(id);
        }
        recycle(String::with_capacity(ID_BYTES + 1));
        let spares = [take(), take(), take()];
        for (id, &address) in spares.iter().zip(addresses.iter().rev()) {
            assert!(id.is_empty());
            assert_eq!(id.capacity(), ID_BYTES);
            assert_eq!(id.as_ptr(), address);
        }
        assert_eq!(take().capacity(), 0);
    }

    #[test]
    fn tick_ids_consume_distinct_os_bytes_and_discard_failed_refills() {
        let mut calls = 0;
        let mut ids = tick_generator(32, |dest| {
            calls += 1;
            assert_eq!(dest.len(), 512);
            for (index, chunk) in dest.chunks_exact_mut(32).enumerate() {
                chunk.fill((calls * 16 + index) as u8);
            }
            calls != 2
        });
        for byte in 16..32 {
            assert_eq!(
                ids(header_data(REQUEST), UNIX_EPOCH).unwrap(),
                fixed_id(REQUEST, UNIX_EPOCH, byte)
            );
        }
        assert!(ids(header_data(REQUEST), UNIX_EPOCH).is_none());
        assert_eq!(
            ids(header_data(REQUEST), UNIX_EPOCH).unwrap(),
            fixed_id(REQUEST, UNIX_EPOCH, 48)
        );
    }

    #[test]
    fn sparse_ticks_do_not_overfetch_or_share_random_values_across_turns() {
        let mut requests = Vec::new();
        for count in [1, 2, 8, 16, 32, 64] {
            let mut ids = tick_generator(count, |dest| {
                requests.push(dest.len());
                dest.fill(21);
                true
            });
            assert_eq!(
                ids(header_data(REQUEST), UNIX_EPOCH).unwrap(),
                fixed_id(REQUEST, UNIX_EPOCH, 21)
            );
        }
        assert_eq!(requests, [32, 32, 128, 256, 512, 512]);
    }

    #[test]
    fn identical_requests_at_same_timestamp_use_fresh_randomness() {
        let mut seen = HashSet::new();
        for _ in 0..10_000 {
            let id = generate_with(header_data(REQUEST), UNIX_EPOCH, |bytes| {
                SystemRandom::new().fill(bytes).is_ok()
            })
            .unwrap();
            assert_eq!(id.len(), 32);
            assert!(
                id.bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
            );
            assert!(seen.insert(id));
        }
    }

    #[test]
    fn request_timestamp_and_randomness_each_affect_id() {
        let now = UNIX_EPOCH + Duration::new(1234, 5678);
        let baseline = fixed_id(REQUEST, now, 0xab);
        // This short request's entire protocol/header section fits the sample.
        for position in 0..header_data(REQUEST).len() {
            let mut changed = REQUEST.to_vec();
            changed[position] ^= 1;
            assert_ne!(fixed_id(&changed, now, 0xab), baseline);
        }
        assert_ne!(
            // Windows SystemTime has 100 ns granularity; use a portable delta.
            fixed_id(REQUEST, now + Duration::from_micros(1), 0xab),
            baseline
        );
        assert_ne!(fixed_id(REQUEST, now, 0xcd), baseline);
        assert_ne!(
            fixed_id(REQUEST, UNIX_EPOCH - Duration::new(1234, 5678), 0xab),
            baseline
        );
    }

    #[test]
    fn digest_encoding_matches_the_defined_input_layout() {
        let mut input = b"maia-http-request-id-v2".to_vec();
        input.push(0);
        input.extend_from_slice(&1000u128.to_be_bytes());
        input.extend_from_slice(&[0xab; 32]);
        input.extend_from_slice(&(header_data(REQUEST).len() as u64).to_be_bytes());
        input.extend_from_slice(header_data(REQUEST));
        let expected = digest::digest(&SHA256, &input).as_ref()[..16]
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        assert_eq!(
            fixed_id(REQUEST, UNIX_EPOCH + Duration::from_micros(1), 0xab),
            expected
        );
    }

    #[test]
    fn compact_encoding_matches_incremental_v2_for_all_sample_lengths_and_clock_signs() {
        let data = [b'x'; HEADER_SAMPLE_BYTES];
        for size in 0..=data.len() {
            let sample = &data[..size];
            let random = [size as u8; 32];
            let delta = Duration::new(17, 456_700);
            for (sign, now) in [(0, UNIX_EPOCH + delta), (1, UNIX_EPOCH - delta)] {
                let mut hash = digest::Context::new(&SHA256);
                hash.update(b"maia-http-request-id-v2");
                hash.update(&[sign]);
                hash.update(&delta.as_nanos().to_be_bytes());
                hash.update(&random);
                hash.update(&(size as u64).to_be_bytes());
                hash.update(sample);
                let expected: String = hash.finish().as_ref()[..16]
                    .iter()
                    .map(|byte| format!("{byte:02x}"))
                    .collect();
                let id = generate_with(sample, now, |bytes| {
                    *bytes = random;
                    true
                })
                .unwrap();
                assert_eq!(id, expected);
                recycle(id);
            }
        }
    }

    #[test]
    fn entropy_failure_never_falls_back_to_timestamp_or_request_only() {
        assert!(
            generate_with(header_data(REQUEST), UNIX_EPOCH, |bytes| {
                bytes[..8].fill(0xab); // Even a partially filled buffer must be rejected.
                false
            })
            .is_none()
        );
    }

    #[test]
    fn concurrent_generators_share_no_seed_or_sequence() {
        let workers = (0..8)
            .map(|_| {
                std::thread::spawn(|| {
                    (0..1000)
                        .map(|_| generate(header_data(REQUEST)).unwrap())
                        .collect::<Vec<_>>()
                })
            })
            .collect::<Vec<_>>();
        let mut seen = HashSet::new();
        for worker in workers {
            for id in worker.join().unwrap() {
                assert!(seen.insert(id));
            }
        }
    }

    #[test]
    fn bodies_and_pipeline_successors_never_participate() {
        let headers = b"POST / HTTP/1.1\r\nHost: example.test\r\nContent-Length: 10000000\r\n\r\n";
        let expected = fixed_id(headers, UNIX_EPOCH, 0xab);
        let mut input = headers.to_vec();
        input.extend(vec![0xff; 10_000_000]);
        input.extend_from_slice(b"GET /next HTTP/1.1\r\nHost: other.test\r\n\r\n");
        assert_eq!(header_data(&input), headers);
        assert_eq!(fixed_id(&input, UNIX_EPOCH, 0xab), expected);
    }

    #[test]
    fn header_boundary_at_scan_limit_never_includes_body() {
        for delimiter_start in 1018..1026 {
            let mut wire = vec![b'a'; delimiter_start];
            wire.extend_from_slice(b"\r\n\r\nprivate-body");
            let expected_end = (delimiter_start + 4).min(HEADER_SCAN_LIMIT);
            assert_eq!(header_data(&wire), &wire[..expected_end]);
        }
    }

    #[test]
    fn long_or_malformed_headers_are_bounded_and_randomly_sampled() {
        let input = (0..4096)
            .map(|index| (index % 251) as u8)
            .collect::<Vec<_>>();
        assert_eq!(header_data(&input).len(), HEADER_SCAN_LIMIT);
        let id = fixed_id(&input, UNIX_EPOCH, 0); // selector zero: first 256 bytes
        let mut outside_sample = input.clone();
        outside_sample[HEADER_SAMPLE_BYTES] ^= 1;
        assert_eq!(fixed_id(&outside_sample, UNIX_EPOCH, 0), id);
        let mut inside_sample = input.clone();
        inside_sample[HEADER_SAMPLE_BYTES - 1] ^= 1;
        assert_ne!(fixed_id(&inside_sample, UNIX_EPOCH, 0), id);
        let mut beyond_limit = input.clone();
        beyond_limit[HEADER_SCAN_LIMIT..].fill(0xff);
        assert_eq!(
            fixed_id(&beyond_limit, UNIX_EPOCH, 0xab),
            fixed_id(&input, UNIX_EPOCH, 0xab)
        );
        // Same entropy except the sample selector (start=1), verified independently.
        let sampled = generate_with(&input, UNIX_EPOCH, |bytes| {
            bytes[3] = 1;
            true
        })
        .unwrap();
        let mut shifted_input = b"maia-http-request-id-v2".to_vec();
        shifted_input.push(0);
        shifted_input.extend_from_slice(&0u128.to_be_bytes());
        let mut random = [0; 32];
        random[3] = 1;
        shifted_input.extend_from_slice(&random);
        shifted_input.extend_from_slice(&(HEADER_SAMPLE_BYTES as u64).to_be_bytes());
        shifted_input.extend_from_slice(&input[1..1 + HEADER_SAMPLE_BYTES]);
        let expected = digest::digest(&SHA256, &shifted_input).as_ref()[..16]
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        assert_eq!(sampled, expected);
        assert!(generate(b"").is_some());
    }
}
