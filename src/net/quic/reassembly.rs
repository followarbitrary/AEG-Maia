//! QUIC receive offsets and final-size checks (RFC 9000 §§2.2, 4.5, 19.8).
//! The connection enforces byte credit before calling into this buffer.

use std::collections::VecDeque;

const MAX_GAPS: usize = 256;
const MAX_OFFSET: u64 = (1 << 62) - 1;
const INTERNAL_ERROR: u64 = 1;
const FINAL_SIZE_ERROR: u64 = 6;
const FRAME_ENCODING_ERROR: u64 = 7;
const PROTOCOL_VIOLATION: u64 = 10;

/// Sorted, separated runs. Never allocate the holes between received bytes.
/// A deque supports both ordinary appends and reverse-order packet delivery.
struct Run {
    start: u64,
    bytes: VecDeque<u8>,
}

impl Run {
    fn end(&self) -> u64 {
        self.start + self.bytes.len() as u64
    }

    fn prepend(&mut self, prefix: &[u8]) {
        self.bytes.reserve(prefix.len());
        for &byte in prefix.iter().rev() {
            self.bytes.push_front(byte);
        }
        self.start -= prefix.len() as u64;
    }
}

/// Read the contiguous prefix of a QUIC receive stream. The transport
/// validates offsets and reassembles out-of-order bytes before delivery.
#[derive(Default)]
pub(super) struct Recv {
    high: u64,
    consumed: u64,
    final_size: Option<u64>,
    reset: bool,
    runs: Vec<Run>,
    // Sum of run byte capacities. The runs vector's own capacity is O(1).
    byte_capacity: usize,
}

impl Recv {
    pub(super) fn high(&self) -> u64 {
        self.high
    }

    pub(super) fn consumed(&self) -> u64 {
        self.consumed
    }

    pub(super) fn buffered_bytes(&self) -> usize {
        self.runs.capacity() * size_of::<Run>() + self.byte_capacity
    }

    /// Under buffer pressure reclaim slack from gap merges and consumed
    /// prefixes. Only the readable run can have a partially consumed deque.
    pub(super) fn compact(&mut self) {
        if self.runs.len() <= self.runs.capacity() / 2 {
            self.runs.shrink_to_fit();
        }
        let Some(first) = self.runs.first_mut() else {
            return;
        };
        let capacity = first.bytes.capacity();
        // After growth the deque can have a non-power-of-two capacity
        // inherited from the first fragment. Leave room for further
        // appends so small packets cannot force repeated exact resizes.
        let target = first.bytes.len().next_power_of_two();
        if first.start == self.consumed && target < capacity {
            first.bytes.shrink_to(target);
            first.bytes.make_contiguous();
            self.byte_capacity -= capacity - first.bytes.capacity();
        }
    }

    /// Whether FIN or RESET_STREAM has supplied the final stream size.
    pub(super) fn has_final_size(&self) -> bool {
        self.final_size.is_some()
    }

    /// After STOP_SENDING the application no longer needs the bytes, but
    /// previously unseen offsets still count towards connection flow control.
    pub(super) fn discard(&mut self) -> u64 {
        self.runs = Vec::new();
        self.byte_capacity = 0;
        self.high - std::mem::replace(&mut self.consumed, self.high)
    }

    /// True after FIN once all preceding bytes have been consumed.
    pub(super) fn finished(&self) -> bool {
        !self.reset && self.final_size == Some(self.consumed)
    }

    /// Contiguous unread bytes up to the next gap or the end of received data.
    /// FIN is visible to the application only once every preceding
    /// byte has arrived. A reset carries a final size but is not EOF.
    pub(super) fn input(&self) -> super::Input<'_> {
        let bytes = self.available();
        super::Input {
            bytes,
            known_size: self.has_final_size(),
            fin: !self.reset && self.final_size == Some(self.consumed + bytes.len() as u64),
        }
    }

    pub(super) fn available(&self) -> &[u8] {
        match self.runs.first() {
            Some(run) if run.start == self.consumed => run.bytes.as_slices().0,
            _ => &[],
        }
    }

    /// Release the first `n` bytes of [`Self::available`].
    ///
    /// # Panics
    ///
    /// Panics if `n` exceeds the number of available bytes.
    pub(super) fn consume(&mut self, n: usize) {
        if n == 0 {
            return;
        }
        assert!(n <= self.available().len());
        let first = &mut self.runs[0];
        first.bytes.drain(..n);
        self.consumed += n as u64;
        first.start = self.consumed;
        if first.bytes.is_empty() {
            self.byte_capacity -= self.runs.remove(0).bytes.capacity();
            if self.runs.is_empty() {
                self.runs = Vec::new();
            }
        }
    }

    /// Return the increase in connection-level credit used, including gaps.
    pub(super) fn insert(&mut self, offset: u64, data: &[u8], fin: bool) -> Result<u64, u64> {
        let end = offset
            .checked_add(data.len() as u64)
            .filter(|&n| n <= MAX_OFFSET)
            .ok_or(FRAME_ENCODING_ERROR)?;
        if (fin && end < self.high) || self.final_size.is_some_and(|size| end > size) {
            return Err(FINAL_SIZE_ERROR);
        }

        // Previously consumed octets need no storage or second delivery.
        if end > self.consumed && !data.is_empty() {
            let start = offset.max(self.consumed);
            self.merge(start, end, &data[(start - offset) as usize..])?;
        }
        if fin {
            self.final_size = Some(end);
        }
        let delta = end.saturating_sub(self.high);
        self.high = self.high.max(end);
        Ok(delta)
    }

    /// Account for the full stream size, even if some ranges never arrived.
    /// After reset no late data is delivered and no FIN is synthesized.
    pub(super) fn reset(&mut self, final_size: u64) -> Result<u64, u64> {
        let delta = self.insert(final_size, &[], true)?;
        self.discard();
        self.reset = true;
        Ok(delta)
    }

    fn merge(&mut self, start: u64, end: u64, data: &[u8]) -> Result<(), u64> {
        // Most streams only ever hold one run. Do not pay Vec's initial
        // growth factor for each fragment consumed before the next arrives.
        if self.runs.is_empty() {
            let bytes = VecDeque::from(data.to_vec());
            self.byte_capacity = bytes.capacity();
            self.runs = vec![Run { start, bytes }];
            return Ok(());
        }
        // Include immediately adjacent runs so a gap disappears as soon as
        // the final missing byte arrives. Check every overlap before mutation.
        let lo = self.runs.partition_point(|run| run.end() < start);
        let hi = self.runs.partition_point(|run| run.start <= end);
        let mut replaced = 0;
        for run in &self.runs[lo..hi] {
            let from = start.max(run.start);
            let n = (end.min(run.end()) - from) as usize;
            let old = (from - run.start) as usize;
            let new = (from - start) as usize;
            if !run.bytes.range(old..old + n).eq(&data[new..new + n]) {
                return Err(PROTOCOL_VIOLATION);
            }
            replaced += run.bytes.capacity();
        }
        if lo == hi {
            let ready = usize::from(!self.available().is_empty());
            if start != self.consumed && self.runs.len() - ready >= MAX_GAPS {
                return Err(INTERNAL_ERROR);
            }
            self.runs.insert(
                lo,
                Run {
                    start,
                    bytes: data.to_vec().into(),
                },
            );
        } else if hi == lo + 1 {
            let run = &mut self.runs[lo];
            let before = run.start.saturating_sub(start) as usize;
            let after = end.saturating_sub(run.end()) as usize;
            run.prepend(&data[..before]);
            run.bytes.extend(&data[data.len() - after..]);
        } else {
            // The new range joins several runs. Leave the larger outside
            // fragment in place so repeated small bridges don't recopy it.
            let (first, rest) = self.runs[lo..hi].split_first_mut().unwrap();
            let last = rest.last_mut().unwrap();
            let prefix = start.saturating_sub(first.start) as usize;
            let suffix = last.end().saturating_sub(end) as usize;
            let tail = last.bytes.len() - suffix;
            if prefix >= suffix {
                first.bytes.truncate(prefix);
                first.bytes.extend(data);
                first.bytes.extend(last.bytes.range(tail..));
            } else {
                last.bytes.drain(..tail);
                last.start = end;
                last.prepend(data);
                last.prepend(&first.bytes.make_contiguous()[..prefix]);
                first.bytes = std::mem::take(&mut last.bytes);
            }
            first.start = first.start.min(start);
            self.runs.drain(lo + 1..hi);
        }
        // Applications can parse the entire available prefix in one slice.
        if lo == 0 && self.runs[0].start == self.consumed {
            let bytes = &mut self.runs[0].bytes;
            // Avoid repeatedly rotating a full buffer if the reader consumes
            // a byte and the writer immediately fills that slot again.
            if !bytes.as_slices().1.is_empty() && bytes.len() > bytes.capacity() / 2 {
                bytes.reserve(bytes.capacity() - bytes.len() + 1);
            }
            bytes.make_contiguous();
        }
        // Every successful merge replaces lo..hi with exactly one run,
        // including insertions (an empty range) and capacity growth above.
        self.byte_capacity = self.byte_capacity - replaced + self.runs[lo].bytes.capacity();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn check_capacity(rx: &Recv) {
        let bytes: usize = rx.runs.iter().map(|run| run.bytes.capacity()).sum();
        assert_eq!(
            rx.buffered_bytes(),
            bytes + rx.runs.capacity() * size_of::<Run>()
        );
    }

    #[test]
    fn in_order_fragments_charge_one_run_and_stay_contiguous_after_partial_reads() {
        let mut rx = Recv::default();
        rx.insert(0, b"abcd", false).unwrap();
        assert_eq!(rx.buffered_bytes(), size_of::<Run>() + 4);
        rx.consume(2);
        rx.insert(4, b"ef", false).unwrap();
        assert_eq!(rx.available(), b"cdef");
        assert_eq!(rx.runs.capacity(), 1);
        check_capacity(&rx);
        rx.consume(4);
        assert_eq!(rx.buffered_bytes(), 0);

        rx.insert(8, b"ij", true).unwrap();
        assert_eq!(rx.buffered_bytes(), size_of::<Run>() + 2);
        assert!(rx.available().is_empty());
        rx.insert(6, b"gh", false).unwrap();
        assert_eq!(rx.available(), b"ghij");
        check_capacity(&rx);
        rx.consume(4);
        assert!(rx.finished());
        assert_eq!(rx.buffered_bytes(), 0);
    }

    #[test]
    fn retained_capacity_tracks_merges_consumption_discard_and_reset() {
        let mut rx = Recv::default();
        for (offset, data) in [(0, &b"abcd"[..]), (6, b"gh"), (10, b"klmnop"), (20, b"uv")] {
            rx.insert(offset, data, false).unwrap();
            check_capacity(&rx);
        }
        // A conflicting overlap after a matching run must leave charges intact.
        assert_eq!(rx.insert(3, b"defX", false), Err(PROTOCOL_VIOLATION));
        check_capacity(&rx);
        rx.insert(2, b"cdefghijk", false).unwrap();
        assert_eq!(rx.available(), b"abcdefghijklmnop");
        check_capacity(&rx);
        let allocated = rx.buffered_bytes();
        rx.consume(3);
        assert_eq!(rx.buffered_bytes(), allocated);
        rx.consume(13);
        assert!(rx.buffered_bytes() < allocated);
        check_capacity(&rx);
        assert_eq!(rx.discard(), 6);
        assert!(!rx.has_final_size());
        assert_eq!(rx.buffered_bytes(), 0);
        rx.insert(22, b"wxyz", false).unwrap();
        check_capacity(&rx);
        assert_eq!(rx.reset(25), Err(FINAL_SIZE_ERROR));
        check_capacity(&rx);
        assert_eq!(rx.reset(29), Ok(3));
        assert!(rx.has_final_size());
        assert_eq!(rx.buffered_bytes(), 0);
    }

    #[test]
    fn compaction_preserves_a_contiguous_prefix_and_pending_fin() {
        let input: Vec<u8> = (0..=255).cycle().take(8192).collect();
        let mut rx = Recv::default();
        rx.insert(0, &input, false).unwrap();
        rx.insert(8194, b"end", true).unwrap();
        let initial = rx.byte_capacity;
        rx.consume(2048);
        rx.compact();
        assert_eq!(rx.byte_capacity, initial);
        rx.consume(2048);
        rx.compact();
        assert!(rx.byte_capacity < initial);
        assert_eq!(rx.available(), &input[4096..]);
        check_capacity(&rx);
        let compacted = rx.buffered_bytes();
        rx.compact();
        assert_eq!(rx.buffered_bytes(), compacted);
        rx.insert(8192, b"--", false).unwrap();
        check_capacity(&rx);
        assert_eq!(rx.available(), [&input[4096..], b"--end"].concat());
        rx.consume(4101);
        rx.compact();
        assert!(rx.finished());
        assert_eq!(rx.buffered_bytes(), 0);
    }

    #[test]
    fn out_of_order_fin_duplicates_and_consumed_prefixes() {
        let mut rx = Recv::default();
        assert_eq!(rx.insert(5, b"fgh", true), Ok(8));
        assert_eq!(rx.insert(5, b"fgh", true), Ok(0));
        assert!(!rx.finished());
        assert!(rx.available().is_empty());
        assert_eq!(rx.insert(0, b"abc", false), Ok(0));
        assert_eq!(rx.available(), b"abc");
        rx.consume(2);
        assert_eq!(rx.insert(1, b"bcdef", false), Ok(0));
        assert_eq!(rx.available(), b"cdefgh");
        assert_eq!(rx.consumed(), 2);
        assert!(!rx.finished());
        rx.consume(6);
        assert!(rx.finished());
        assert_eq!(rx.insert(0, b"abcdefgh", true), Ok(0));
        assert!(rx.available().is_empty());
        assert_eq!(rx.buffered_bytes(), 0);
    }

    #[test]
    fn rejects_inconsistent_overlap_before_changing_data_or_final_size() {
        let mut rx = Recv::default();
        rx.insert(0, b"abc", false).unwrap();
        rx.insert(5, b"fgh", false).unwrap();
        assert_eq!(rx.insert(2, b"cdeXYZZ", true), Err(PROTOCOL_VIOLATION));
        assert_eq!(rx.high(), 8);
        assert_eq!(rx.available(), b"abc");
        assert_eq!(rx.insert(3, b"de", true), Err(FINAL_SIZE_ERROR));
        assert_eq!(rx.insert(3, b"de", false), Ok(0));
        assert_eq!(rx.available(), b"abcdefgh");
        assert_eq!(rx.insert(8, b"", true), Ok(0));
        assert_eq!(rx.insert(9, b"", true), Err(FINAL_SIZE_ERROR));
        assert_eq!(rx.insert(7, b"hi", false), Err(FINAL_SIZE_ERROR));
        assert_eq!(rx.reset(7), Err(FINAL_SIZE_ERROR));
        assert_eq!(rx.reset(9), Err(FINAL_SIZE_ERROR));
        rx.consume(8);
        assert!(rx.finished());
    }

    #[test]
    fn reset_discards_all_ranges_and_charges_missing_bytes_once() {
        let mut rx = Recv::default();
        rx.insert(0, b"a", false).unwrap();
        rx.insert(3, b"d", false).unwrap();
        assert_eq!(rx.reset(3), Err(FINAL_SIZE_ERROR));
        assert_eq!(rx.reset(9), Ok(5));
        assert_eq!(rx.consumed(), 9);
        assert_eq!(rx.high(), 9);
        assert_eq!(rx.buffered_bytes(), 0);
        assert_eq!(rx.insert(5, b"fghi", true), Ok(0));
        assert!(rx.available().is_empty());
        assert!(!rx.finished());
        assert_eq!(rx.reset(9), Ok(0));
        assert_eq!(rx.reset(10), Err(FINAL_SIZE_ERROR));
    }

    #[test]
    fn huge_offsets_allocate_only_received_bytes() {
        let mut rx = Recv::default();
        assert_eq!(
            rx.insert(MAX_OFFSET, b"x", false),
            Err(FRAME_ENCODING_ERROR)
        );
        assert_eq!(rx.insert(u64::MAX, b"x", true), Err(FRAME_ENCODING_ERROR));
        assert_eq!(rx.insert(MAX_OFFSET - 1, b"x", true), Ok(MAX_OFFSET));
        assert!(rx.buffered_bytes() < 1024);
        assert!(rx.available().is_empty());
        let mut empty = Recv::default();
        assert_eq!(empty.insert(0, b"", true), Ok(0));
        assert!(empty.finished());
    }

    #[test]
    fn gap_limit_still_allows_retransmissions_and_filling_holes() {
        let mut rx = Recv::default();
        for i in 0..MAX_GAPS {
            rx.insert((2 * i + 1) as u64, &[1], false).unwrap();
        }
        let high = rx.high();
        assert_eq!(rx.insert(high + 1, &[1], false), Err(INTERNAL_ERROR));
        assert_eq!(rx.high(), high);
        assert_eq!(rx.insert(1, &[1], false), Ok(0));
        for i in (0..MAX_GAPS).rev() {
            rx.insert((2 * i) as u64, &[1], false).unwrap();
        }
        assert_eq!(rx.available(), &[1; 2 * MAX_GAPS]);
        assert_eq!(rx.insert(high + 1, &[1], false), Ok(2));
    }

    #[test]
    fn fragmented_overlapping_deliveries_match_per_byte_model() {
        let input: Vec<u8> = (0..=255).collect();
        let mut seed = 41u32;
        let mut sample = |n| {
            seed = seed.wrapping_mul(1664525).wrapping_add(1013904223);
            (seed >> 12) as usize % n
        };
        for _ in 0..32 {
            let mut rx = Recv::default();
            let mut present = [false; 256];
            let mut read = 0;
            let mut high = 0;
            for _ in 0..256 {
                let pos = sample(256);
                let end = (pos + sample(24)).min(256);
                assert_eq!(
                    rx.insert(pos as u64, &input[pos..end], end == 256),
                    Ok(end.saturating_sub(high) as u64)
                );
                high = high.max(end);
                check_capacity(&rx);
                present[pos..end].fill(true);
                let n = present[read..].iter().take_while(|&&b| b).count();
                assert_eq!(rx.available(), &input[read..read + n]);
                let consumed = sample(n + 1);
                rx.consume(consumed);
                check_capacity(&rx);
                read += consumed;
                assert_eq!(rx.consumed(), read as u64);
                assert_eq!(rx.finished(), read == 256);
            }
            rx.insert(0, &input, true).unwrap();
            assert_eq!(rx.available(), &input[read..]);
            rx.consume(256 - read);
            assert!(rx.finished());
        }
    }
}
