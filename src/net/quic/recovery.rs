//! QUIC packet number spaces, ACK ranges, loss recovery and congestion window.
use super::packet::{Level, put, varint};
use std::collections::{BTreeMap, VecDeque};
use std::time::{Duration, Instant};

const MSS: usize = 1200;
const MAX_HISTORY: usize = 512;
const MAX_ACK_RANGES: usize = 32;
const BASE_WINDOW_CAP: usize = 256 * 1024;
const MAX_WINDOW: usize = 2 * 1024 * 1024;
// Stop ordinary sends independently of cwnd when frames are tiny. A PTO
// probe may cross this threshold and remains tracked until ACK or loss.
const MAX_IN_FLIGHT_PACKETS: usize = 4096;

struct AckRange {
    low: u64,
    high: u64,
}

/// Ascending disjoint, non-adjacent ranges. Retain at most MAX_HISTORY
/// distinct packets, independently of how many ranges fit in an ACK.
#[derive(Default)]
struct History {
    ranges: VecDeque<AckRange>,
    packets: usize,
    floor: u64,
}

impl History {
    fn insert(&mut self, number: u64) -> bool {
        if number < self.floor {
            return false;
        }
        // In-order reception only touches the end of the deque.
        if self.ranges.back().is_none_or(|r| number > r.high) {
            if let Some(last) = self.ranges.back_mut().filter(|r| r.high + 1 == number) {
                last.high = number;
            } else {
                self.ranges.push_back(AckRange {
                    low: number,
                    high: number,
                });
            }
        } else {
            let right = self.ranges.partition_point(|r| r.high < number);
            if self.ranges[right].low <= number {
                return false;
            }
            let joins_left = right > 0 && self.ranges[right - 1].high + 1 == number;
            let joins_right = number + 1 == self.ranges[right].low;
            match (joins_left, joins_right) {
                (true, true) => {
                    let removed = self.ranges.remove(right).unwrap();
                    self.ranges[right - 1].high = removed.high;
                }
                (true, false) => self.ranges[right - 1].high = number,
                (false, true) => self.ranges[right].low = number,
                (false, false) => self.ranges.insert(
                    right,
                    AckRange {
                        low: number,
                        high: number,
                    },
                ),
            }
        }
        if self.packets == MAX_HISTORY {
            // Evict exactly one packet even if it belongs to a long run.
            // Never accept an evicted packet again, including across gaps.
            let oldest = self.ranges.front_mut().unwrap();
            oldest.low += 1;
            self.floor = oldest.low;
            if oldest.low > oldest.high {
                self.ranges.pop_front();
            }
        } else {
            self.packets += 1;
        }
        true
    }
}

// A protected packet can contain frames from several distinct streams.
// Keep their encoded lengths separate for stream credit and cancellation.
#[derive(Clone, Copy)]
enum Delivery {
    Control,
    One(u64),
    // Both writes of a short response share one complete STREAM frame.
    Reply(u64),
    // Consecutive client bidirectional stream IDs are four apart. Empty
    // entries represent an unused slot or a stream cancelled after packing.
    Run { first: u64, lengths: [u16; 4] },
    Pair { first: u64, second: u64, split: u16 },
}

pub(super) struct Frame {
    pub(super) data: Vec<u8>,
    delivery: Delivery,
}

impl From<Vec<u8>> for Frame {
    fn from(data: Vec<u8>) -> Self {
        Self {
            data,
            delivery: Delivery::Control,
        }
    }
}

impl Frame {
    pub(super) fn stream(id: u64, data: Vec<u8>) -> Self {
        Self {
            data,
            delivery: Delivery::One(id),
        }
    }

    pub(super) fn single(&self) -> Option<u64> {
        match self.delivery {
            Delivery::One(id) | Delivery::Reply(id) => Some(id),
            _ => None,
        }
    }

    fn carries(&self, id: u64) -> bool {
        match self.delivery {
            Delivery::Control => false,
            Delivery::Run { first, lengths } => lengths
                .iter()
                .enumerate()
                .any(|(i, &n)| n != 0 && first + 4 * i as u64 == id),
            Delivery::One(stream) | Delivery::Reply(stream) => id == stream,
            Delivery::Pair { first, second, .. } => first == id || second == id,
        }
    }

    // Remove just the cancelled stream. Keep a surviving frame eligible
    // for ACK, loss and PTO under the original packet number.
    fn cancel(&mut self, id: u64, bytes: &mut usize) -> bool {
        if !self.carries(id) {
            return false;
        }
        *bytes -= self.data.capacity();
        self.delivery = match self.delivery {
            Delivery::Run { first, mut lengths } => {
                let index = ((id - first) / 4) as usize;
                let start = usize::from(lengths[..index].iter().sum::<u16>());
                self.data.drain(start..start + usize::from(lengths[index]));
                lengths[index] = 0;
                // Holes preserve the original stream IDs. A lone survivor
                // no longer qualifies as a multi-stream companion packet.
                let mut live = lengths.iter().enumerate().filter(|&(_, &n)| n != 0);
                match (live.next(), live.next()) {
                    (Some((i, _)), None) => Delivery::One(first + 4 * i as u64),
                    _ => Delivery::Run { first, lengths },
                }
            }
            Delivery::Pair {
                first,
                second,
                split,
            } => {
                if first == id {
                    self.data.drain(..usize::from(split));
                    Delivery::One(second)
                } else {
                    self.data.truncate(usize::from(split));
                    Delivery::One(first)
                }
            }
            Delivery::One(_) | Delivery::Reply(_) | Delivery::Control => return true,
        };
        self.data.shrink_to_fit();
        *bytes += self.data.capacity();
        false
    }

    fn complete(self, report: &mut impl FnMut(u64, usize)) {
        match self.delivery {
            Delivery::Control => {}
            Delivery::Run { first, lengths } => {
                for (i, n) in lengths.into_iter().enumerate() {
                    if n != 0 {
                        report(first + 4 * i as u64, usize::from(n));
                    }
                }
            }
            Delivery::One(id) | Delivery::Reply(id) => report(id, self.data.len()),
            Delivery::Pair {
                first,
                second,
                split,
            } => {
                report(first, usize::from(split));
                report(second, self.data.len() - usize::from(split));
            }
        }
    }
}

/// Only expose immutable access to queued frames. The retained capacity
/// changes at the same time as ownership of their data buffers.
#[derive(Default)]
pub(super) struct Queue {
    frames: VecDeque<Frame>,
    bytes: usize,
    // Loss and PTO move already-accounted packets to the front. Keep this
    // prefix separate from commands generated while processing fresh input.
    recovered: usize,
}

impl std::ops::Deref for Queue {
    type Target = VecDeque<Frame>;

    fn deref(&self) -> &Self::Target {
        &self.frames
    }
}

impl Queue {
    pub(super) fn pending_len(&self) -> usize {
        self.frames.len() - self.recovered
    }

    pub(super) fn push_back(&mut self, frame: Frame) {
        self.bytes += frame.data.capacity();
        self.frames.push_back(frame);
    }

    fn push_front(&mut self, frame: Frame) {
        self.bytes += frame.data.capacity();
        self.recovered += 1;
        self.frames.push_front(frame);
    }

    pub(super) fn pop_front(&mut self) -> Option<Frame> {
        let frame = self.frames.pop_front()?;
        self.recovered = self.recovered.saturating_sub(1);
        self.bytes -= frame.data.capacity();
        Some(frame)
    }

    fn combine_replies(
        &mut self,
        first: u64,
        second: u64,
        lengths: [u16; 4],
        size: usize,
        frames: usize,
    ) {
        // A blocked send leaves the combined frame at the front of the queue.
        let mut packet = self.pop_front().unwrap();
        packet.data.reserve_exact(size - packet.data.len());
        for _ in 1..frames {
            packet
                .data
                .extend_from_slice(&self.pop_front().unwrap().data);
        }
        packet.delivery = if lengths[2] != 0 {
            Delivery::Run { first, lengths }
        } else {
            Delivery::Pair {
                first,
                second,
                split: lengths[0],
            }
        };
        self.bytes += packet.data.capacity();
        self.frames.push_front(packet);
    }

    pub(super) fn mark_reply(&mut self, id: u64) {
        let frame = self
            .frames
            .back_mut()
            .expect("just queued a complete reply");
        debug_assert_eq!(frame.single(), Some(id));
        debug_assert_eq!(frame.data.first(), Some(&0x0f));
        frame.delivery = Delivery::Reply(id);
    }

    pub(super) fn complete_reply(&self, index: usize) -> Option<u64> {
        match self.frames.get(index)?.delivery {
            Delivery::Reply(id) => Some(id),
            _ => None,
        }
    }

    // Only match the two length-delimited STREAM frames emitted by
    // SendBuffer for a complete reply, never the suffix of a bulk transfer.
    fn reply_at(&self, index: usize) -> Option<u64> {
        let (head, fin) = (self.frames.get(index)?, self.frames.get(index + 1)?);
        let id = head.single()?;
        if id % 4 != 0
            || fin.single() != Some(id)
            || head.data.first() != Some(&0x0e)
            || fin.data.first() != Some(&0x0f)
        {
            return None;
        }
        let mut fields = &head.data[1..];
        (varint(&mut fields)? == id && varint(&mut fields)? == 0).then_some(id)
    }

    // Both frames belong to one stream. Keep one ACK and one
    // retransmission record for their combined encoded length.
    fn finish_reply(&mut self) {
        let fin = self.frames.remove(1).unwrap();
        let head = &mut self.frames[0].data;
        self.bytes -= fin.data.capacity() + head.capacity();
        head.reserve_exact(fin.data.len());
        head.extend_from_slice(&fin.data);
        self.bytes += head.capacity();
    }

    fn cancel(&mut self, id: u64) {
        let mut remaining = self.recovered;
        self.frames.retain_mut(|f| {
            let recovered = remaining != 0;
            remaining = remaining.saturating_sub(1);
            if f.cancel(id, &mut self.bytes) {
                self.recovered -= usize::from(recovered);
                return false;
            }
            true
        });
    }
}

struct Sent {
    at: Instant,
    size: usize,
    payload: Payload,
}

// Only the newest transmission owns the frame. Earlier packets still count
// toward bytes in flight and can acknowledge the frame through its successor.
#[derive(Default)]
enum Payload {
    Frame(Frame),
    CopiedTo(u64),
    #[default]
    Empty,
}

impl Payload {
    fn bytes(&self) -> usize {
        match self {
            Self::Frame(frame) => frame.data.capacity(),
            _ => 0,
        }
    }
}

enum GeneratedProbe {
    // The front of the send queue temporarily owns this packet's frame.
    Retransmit(u64),
    Ping,
}

#[derive(Default)]
pub(super) struct Space {
    pub(super) next: u64,
    pub(super) expected: u64,
    seen: History,
    pub(super) ack: bool,
    pub(super) queue: Queue,
    sent: BTreeMap<u64, Sent>,
    sent_bytes: usize,
    largest_ack: Option<u64>,
    // Only transmitted, tracked packets can authorize a key change.
    // A packet number may have been skipped after a blocked UDP send.
    pub(super) acknowledged: Option<u64>,
    probes: u32,
    // Allow just the next queued packet past cwnd, even across a blocked send.
    pub(super) probe_pending: bool,
    generated_probe: Option<GeneratedProbe>,
}

impl Space {
    #[cfg(test)]
    fn pack_replies(&mut self, limit: usize, path: &Path) {
        self.pack_replies_with(limit, path, true, None, |_| false);
    }

    // A trailing credit packet can replace the second STREAM packet only
    // if this complete run fits beside the ACK in the first datagram.
    pub(super) fn can_trail_credit(&self, limit: usize, path: &Path) -> bool {
        let q = &self.queue;
        q.len() == 4
            && self.ack
            && !self.probe_pending
            && q.recovered == 0
            // If a prior run is still in flight it can already provide feedback.
            && self.sent.is_empty()
            && path.in_flight + 2 * MSS <= path.window()
            && q.complete_reply(0).is_some_and(|first| {
                (1..4).all(|i| q.complete_reply(i) == Some(first + 4 * i as u64))
            })
            && q.iter().map(|f| f.data.len()).sum::<usize>() <= limit
    }

    // A lone response packet can delay ACK feedback. Preserve two packets
    // for isolated small requests. If this packet number space owes an
    // ACK, a completed upload can also finish in one datagram. The ACK
    // need not be for this stream. Both frames share one recovery record.
    pub(super) fn pack_replies_with(
        &mut self,
        limit: usize,
        path: &Path,
        allow_lead: bool,
        fresh_ack: Option<u64>,
        completed_upload: impl FnOnce(u64) -> bool,
    ) {
        let q = &mut self.queue;
        if q.len() < 2
            || q.recovered != 0
            || self.probe_pending
            || self.sent.len() + 2 > MAX_IN_FLIGHT_PACKETS
            || path.in_flight + 2 * MSS > path.window()
        {
            return;
        }
        if q.complete_reply(0).is_some() {
            let (Some(first), Some(second)) = (q.complete_reply(0), q.complete_reply(1)) else {
                return;
            };
            // Let the peer start processing one reply while the next
            // three are being packed. Only split a complete, adjacent
            // flight when the remaining packet fits. A missing packet
            // number or a cancelled lead cannot provide feedback.
            let tail = q.len() <= 4
                && self.sent.last_key_value().is_some_and(|(&pn, packet)| {
                    let Payload::Frame(frame) = &packet.payload else {
                        return false;
                    };
                    pn + 1 == self.next
                        && match frame.delivery {
                            Delivery::Run { .. } => true,
                            Delivery::Reply(id) => q.len() == 3 && id + 4 == first,
                            // A separate MAX_STREAMS_BIDI already supplied a
                            // second ACK-eliciting packet. Keep it independently
                            // recoverable and require all remaining replies to fit.
                            Delivery::Control => {
                                fresh_ack == Some(pn)
                                    && !self.ack
                                    && frame.data.first() == Some(&0x12)
                                    && (1..q.len())
                                        .all(|i| q.complete_reply(i) == Some(first + 4 * i as u64))
                                    && q.iter().map(|f| f.data.len()).sum::<usize>() <= limit
                            }
                            Delivery::One(_) | Delivery::Pair { .. } => false,
                        }
                });
            // Packing the tail rechecks the two-packet grants after
            // sending the lead. Otherwise keep three replies in front.
            if !tail
                && q.len() == 4
                && allow_lead
                && self.sent.len() + 3 <= MAX_IN_FLIGHT_PACKETS
                && path.in_flight + 3 * MSS <= path.window()
                && second == first + 4
                && q.complete_reply(2) == Some(first + 8)
                && q.complete_reply(3) == Some(first + 12)
                && q[1].data.len() + q[2].data.len() + q[3].data.len() <= limit
            {
                return;
            }
            if q.len() == 2 && !tail {
                return;
            }
            let mut size = q[0].data.len() + q[1].data.len();
            if first == second || size > limit {
                return;
            }
            let mut lengths = [q[0].data.len() as u16, q[1].data.len() as u16, 0, 0];
            let mut count = 2;
            // Keep one more packet for feedback on a longer flight. A
            // nonconsecutive pair still has independent delivery records.
            if second == first + 4 {
                while count < lengths.len() && count + usize::from(!tail) < q.len() {
                    let extra = q[count].data.len();
                    if size + extra > limit
                        || q.complete_reply(count) != Some(first + 4 * count as u64)
                    {
                        break;
                    }
                    lengths[count] = extra as u16;
                    size += extra;
                    count += 1;
                }
            }
            q.combine_replies(first, second, lengths, size, count);
            return;
        }
        let Some(first) = q.reply_at(0) else {
            return;
        };
        let split = q[0].data.len() + q[1].data.len();
        if split > limit {
            return;
        }
        if q.len() == 2 {
            if self.sent.last_key_value().is_some_and(|(_, packet)| {
                matches!(&packet.payload, Payload::Frame(frame)
                    if matches!(frame.delivery, Delivery::Pair { .. } | Delivery::Run { .. })
                    || frame.single().is_some_and(|id| id != first && id % 4 == 0))
            }) || (self.ack && completed_upload(first))
            {
                q.finish_reply();
            }
            return;
        }
        let Some(second) = q.reply_at(2).filter(|&id| id != first) else {
            return;
        };
        let mut size = split + q[2].data.len() + q[3].data.len();
        if q.len() == 4 {
            // The last two replies can share a packet when the immediately
            // preceding packet still carries at least two other streams. An
            // ACK-only or blocked send leaves a gap in the tracked numbers.
            let companion = self.sent.last_key_value().is_some_and(|(&pn, packet)| {
                pn + 1 == self.next
                    && matches!(&packet.payload, Payload::Frame(frame)
                        if matches!(frame.delivery, Delivery::Pair { .. } | Delivery::Run { .. })
                            && !frame.carries(first) && !frame.carries(second))
            });
            if size > limit || !companion {
                q.finish_reply();
                return;
            }
        } else if size > limit || !q.reply_at(4).is_some_and(|id| id != first && id != second) {
            return;
        }

        // A busy flight can carry up to four adjacent replies per packet.
        // Reserve four trailing frames for feedback unless the preceding
        // packet is itself an unacknowledged run. Never wait to fill a packet.
        let mut count = 2;
        let mut lengths = [split as u16, (size - split) as u16, 0, 0];
        if q.len() >= 6 && second == first + 4 {
            let tail = q.len() <= 8
                && self.sent.last_key_value().is_some_and(|(&pn, packet)| {
                    pn + 1 == self.next
                        && matches!(&packet.payload, Payload::Frame(frame)
                        if matches!(frame.delivery, Delivery::Run { .. }))
                });
            let available = if tail { q.len() } else { q.len() - 4 };
            while count < lengths.len() && 2 * count + 2 <= available {
                let index = 2 * count;
                if q.reply_at(index) != Some(first + 4 * count as u64) {
                    break;
                }
                let extra = q[index].data.len() + q[index + 1].data.len();
                if size + extra > limit {
                    break;
                }
                size += extra;
                lengths[count] = extra as u16;
                count += 1;
            }
        }
        q.combine_replies(first, second, lengths, size, 2 * count);
    }

    // A FIN followed directly by another stream's first write can also
    // share a packet without changing the order or growing its buffer.
    pub(super) fn pack_streams(&mut self, limit: usize) {
        let queue = &mut self.queue;
        if queue.len() < 2 || queue.recovered != 0 || self.probe_pending {
            return;
        }
        let (head, next) = (&queue[0], &queue[1]);
        // These are the length-delimited STREAM types emitted by SendBuffer.
        if head.data.first() != Some(&0x0f)
            || next.data.first() != Some(&0x0e)
            || head.data.len() + next.data.len() > limit
            || head.data.len() > next.data.capacity() - next.data.len()
        {
            return;
        }
        let (Some(first), Some(second)) = (head.single(), next.single()) else {
            return;
        };
        if first == second || first % 4 != 0 || second % 4 != 0 {
            return;
        }
        // Reuse the second allocation. The first one can be released now
        // even if the socket would block and the packet needs another turn.
        let Ok(split) = u16::try_from(head.data.len()) else {
            return;
        };
        let fin = queue.pop_front().unwrap();
        let front = &mut queue.frames[0];
        front.data.extend_from_slice(&fin.data);
        front.data.rotate_right(fin.data.len());
        front.delivery = Delivery::Pair {
            first,
            second,
            split,
        };
    }

    pub(super) fn writable(&self, path: &Path) -> bool {
        self.sent.len() < MAX_IN_FLIGHT_PACKETS && path.writable()
    }

    // Consult the replay floor without ACKing data awaiting IP admission.
    pub(super) fn seen(&self, pn: u64) -> bool {
        pn < self.seen.floor
            || self
                .seen
                .ranges
                .iter()
                .rev()
                .any(|r| (r.low..=r.high).contains(&pn))
    }

    // A new IP starts with fresh congestion and RTT estimates. Move each
    // undelivered frame once; keep PN, ACK history and key-phase state.
    pub(super) fn migrate(&mut self, path: &mut Path) {
        self.cancel_probe();
        for (_, sent) in std::mem::take(&mut self.sent).into_iter().rev() {
            if let Payload::Frame(frame) = sent.payload {
                self.queue.push_front(frame);
            }
        }
        self.sent_bytes = 0;
        self.probes = 0;
        *path = Path {
            ack_exp: path.ack_exp,
            ack_max: path.ack_max,
            ..Default::default()
        };
    }

    pub(super) fn fresh(&mut self, number: u64) -> bool {
        if !self.seen.insert(number) {
            self.ack = true;
            return false;
        }
        self.expected = self.expected.max(number + 1);
        true
    }

    #[cfg(test)]
    fn acknowledgment(&self) -> Vec<u8> {
        let mut out = Vec::new();
        self.write_ack(&mut out);
        out
    }

    /// Append directly to the caller's packet buffer without materializing
    /// packet numbers or a temporary list of ranges.
    pub(super) fn write_ack(&self, out: &mut Vec<u8>) {
        let mut ranges = self.seen.ranges.iter().rev().take(MAX_ACK_RANGES);
        let Some(first) = ranges.next() else {
            return;
        };
        // The largest number and each gap fit in eight bytes. Range lengths
        // are bounded by MAX_HISTORY and need at most two bytes.
        out.reserve(13 + ranges.len() * 10);
        out.push(2);
        put(first.high, out);
        put(0, out);
        put(ranges.len() as u64, out);
        put(first.high - first.low, out);
        let mut low = first.low;
        for range in ranges {
            put(low - range.high - 2, out);
            put(range.high - range.low, out);
            low = range.low;
        }
    }

    pub(super) fn track(
        &mut self,
        pn: u64,
        frame: Frame,
        size: usize,
        now: Instant,
        path: &mut Path,
    ) {
        if std::mem::take(&mut self.probe_pending) {
            self.probes = self.probes.saturating_add(1);
        }
        let payload = match self.generated_probe.take() {
            Some(GeneratedProbe::Retransmit(original)) => {
                // The original stays ACK-eligible. Its loss no longer needs
                // to enqueue the data now in this packet.
                let sent = self.sent.get_mut(&original).unwrap();
                debug_assert!(matches!(sent.payload, Payload::Empty));
                sent.payload = Payload::CopiedTo(pn);
                Payload::Frame(frame)
            }
            Some(GeneratedProbe::Ping) => Payload::Empty,
            None => Payload::Frame(frame),
        };
        path.in_flight += size;
        self.sent_bytes += payload.bytes();
        self.sent.insert(
            pn,
            Sent {
                at: now,
                size,
                payload,
            },
        );
    }

    pub(super) fn cancel(&mut self, id: u64) {
        if self.probe_pending && self.queue.front().is_some_and(|f| f.carries(id)) {
            self.cancel_probe();
        }
        self.queue.cancel(id);
        for sent in self.sent.values_mut() {
            if let Payload::Frame(frame) = &mut sent.payload {
                if frame.cancel(id, &mut self.sent_bytes) {
                    sent.payload = Payload::Empty;
                }
            }
        }
    }

    pub(super) fn discard(&mut self, path: &mut Path) {
        for sent in self.sent.values() {
            path.in_flight -= sent.size;
        }
        *self = Self::default();
    }

    pub(super) fn buffered(&self) -> usize {
        self.queue.bytes + self.sent_bytes
    }

    /// Report stream ID and encoded STREAM frame length once per delivery.
    /// Packet sizes determine congestion credit, capacities determine memory.
    pub(super) fn on_ack(
        &mut self,
        input: &mut &[u8],
        ecn: bool,
        path: &mut Path,
        now: Instant,
        level: Level,
        mut complete: impl FnMut(u64, usize),
    ) -> Option<()> {
        let largest = varint(input)?;
        if largest >= self.next {
            return None;
        }
        let delay = varint(input)?;
        let count = varint(input)?;
        if count > input.len() as u64 / 2 {
            return None;
        }
        let mut high = largest;
        let mut prefix = false;
        let mut ids = Vec::new();
        for i in 0..=count {
            if i > 0 {
                high = high.checked_sub(varint(input)? + 2)?;
            }
            let low = high.checked_sub(varint(input)?)?;
            // A cumulative ACK can drain the front of the map directly.
            // Defer all removals and deliveries until the entire ACK,
            // including any ECN counts, has been validated.
            if count == 0
                && self
                    .sent
                    .first_key_value()
                    .is_some_and(|(&n, _)| (low..=high).contains(&n))
            {
                prefix = true;
            } else {
                // Only tracked packets may drive allocation, not range lengths.
                ids.extend(self.sent.range(low..=high).map(|(&n, _)| n));
            }
            high = low;
        }
        if ecn {
            for _ in 0..3 {
                varint(input)?;
            }
        }
        if prefix || !ids.is_empty() {
            self.cancel_probe();
            self.probes = 0;
        }
        let mut ids = ids.into_iter();
        loop {
            let (n, sent) = if prefix {
                let Some(first) = self.sent.first_entry().filter(|e| *e.key() <= largest) else {
                    break;
                };
                first.remove_entry()
            } else {
                let Some(n) = ids.next() else { break };
                (n, self.sent.remove(&n)?)
            };
            self.acknowledged = Some(self.acknowledged.unwrap_or(0).max(n));
            if n == largest {
                let delay = if level == Level::Application {
                    delay
                } else {
                    0
                };
                path.sample(now.saturating_duration_since(sent.at), delay);
            }
            path.ack(&sent);
            if let Some(frame) = self.delivered(sent.payload) {
                frame.complete(&mut complete);
            }
            if prefix && n == largest {
                break;
            }
        }
        self.largest_ack = Some(self.largest_ack.unwrap_or(0).max(largest));
        self.recover(path, now);
        Some(())
    }

    fn delivered(&mut self, mut payload: Payload) -> Option<Frame> {
        loop {
            match payload {
                Payload::Frame(frame) => {
                    self.sent_bytes -= frame.data.capacity();
                    return Some(frame);
                }
                Payload::Empty => return None,
                Payload::CopiedTo(n) => {
                    payload = std::mem::take(&mut self.sent.get_mut(&n)?.payload);
                }
            }
        }
    }

    pub(super) fn deadline(&self, path: &Path) -> Option<Instant> {
        let (&n, first) = self.sent.first_key_value()?;
        if self.largest_ack.is_some_and(|largest| n < largest) {
            Some(first.at + path.loss_delay())
        } else if self.probe_pending {
            None
        } else {
            // PTO runs from the most recent ack-eliciting send (RFC 9002 §6.2.1).
            let last = self.sent.last_key_value()?.1;
            Some(last.at + path.pto() * (1 << self.probes.min(16)))
        }
    }

    pub(super) fn recover(&mut self, path: &mut Path, now: Instant) {
        let mut retransmit = Vec::new();
        while let Some((&pn, sent)) = self.sent.first_key_value() {
            let Some(largest) = self.largest_ack.filter(|&n| n > pn) else {
                break;
            };
            if largest - pn < 3 && sent.at + path.loss_delay() > now {
                break;
            }
            self.cancel_probe();
            let (_, lost) = self.sent.pop_first().unwrap();
            path.in_flight -= lost.size;
            path.loss(lost.at, now);
            if let Payload::Frame(frame) = lost.payload {
                self.sent_bytes -= frame.data.capacity();
                retransmit.push(frame);
            }
        }
        for frame in retransmit.into_iter().rev() {
            self.queue.push_front(frame);
        }

        // PTO alone is not evidence of loss. Prefer fresh data, then a copy
        // of an outstanding frame, then PING (RFC 9002 §§6.2.4, 7.5).
        if self.deadline(path).is_none_or(|at| at > now) {
            return;
        }
        self.probe_pending = true;
        if self.queue.is_empty() {
            // Move the bytes for a probe, including while UDP is blocked.
            // An ACK, loss or cancellation first gives them back to the
            // original packet. A successful send instead links it to the
            // new packet in track().
            let mut candidate = None;
            for (&pn, sent) in &mut self.sent {
                if matches!(sent.payload, Payload::Frame(_)) {
                    let Payload::Frame(frame) = std::mem::take(&mut sent.payload) else {
                        unreachable!()
                    };
                    self.sent_bytes -= frame.data.capacity();
                    candidate = Some((GeneratedProbe::Retransmit(pn), frame));
                    break;
                }
            }
            let (probe, frame) =
                candidate.unwrap_or_else(|| (GeneratedProbe::Ping, vec![1].into()));
            self.generated_probe = Some(probe);
            self.queue.push_front(frame);
        }
    }

    fn cancel_probe(&mut self) {
        self.probe_pending = false;
        if let Some(probe) = self.generated_probe.take() {
            let frame = self
                .queue
                .pop_front()
                .expect("generated probe at queue front");
            if let GeneratedProbe::Retransmit(pn) = probe {
                let sent = self.sent.get_mut(&pn).expect("live probe origin");
                debug_assert!(matches!(sent.payload, Payload::Empty));
                self.sent_bytes += frame.data.capacity();
                sent.payload = Payload::Frame(frame);
            }
        }
    }
}

pub(super) struct Path {
    in_flight: usize,
    window: usize,
    threshold: usize,
    growth_remainder: usize,
    recovery: Option<Instant>,
    smoothed: Duration,
    latest: Duration,
    variance: Duration,
    minimum: Option<Duration>,
    pub(super) ack_exp: u8,
    pub(super) ack_max: Duration,
}

impl Default for Path {
    fn default() -> Self {
        Self {
            in_flight: 0,
            window: 10 * MSS,
            threshold: usize::MAX,
            growth_remainder: 0,
            recovery: None,
            smoothed: Duration::from_millis(333),
            latest: Duration::ZERO,
            variance: Duration::from_micros(166_500),
            minimum: None,
            ack_exp: 3,
            // The peer's max_ack_delay applies only after handshake confirmation.
            ack_max: Duration::ZERO,
        }
    }
}

impl Path {
    pub(super) fn measured_rtt(&self) -> Duration {
        self.minimum.map_or(Duration::ZERO, |_| self.smoothed)
    }

    pub(super) fn window(&self) -> usize {
        self.window
    }

    pub(super) fn writable(&self) -> bool {
        self.in_flight + MSS <= self.window()
    }

    fn sample(&mut self, measured: Duration, delay: u64) {
        self.latest = measured;
        let Some(minimum) = self.minimum else {
            self.minimum = Some(measured);
            self.smoothed = measured;
            self.variance = measured / 2;
            return;
        };
        self.minimum = Some(minimum.min(measured));
        let delay =
            Duration::from_micros(delay.saturating_mul(1 << self.ack_exp)).min(self.ack_max);
        let adjusted = if measured >= minimum + delay {
            measured - delay
        } else {
            measured
        };
        self.smoothed = (7 * self.smoothed + adjusted) / 8;
        self.variance = (3 * self.variance + self.smoothed.abs_diff(adjusted)) / 4;
    }

    fn ack(&mut self, packet: &Sent) {
        let busy = self.in_flight >= self.window / 2;
        self.in_flight -= packet.size;
        if self.recovery.is_some_and(|start| packet.at <= start) {
            return;
        }
        // Keep the old ceiling for short links and application-limited
        // senders. Only ACKs for a busy path can raise it towards a bounded
        // bandwidth-delay product (32 KiB/ms). This never grants cwnd by
        // itself and never shrinks an existing cwnd on a shorter RTT sample.
        let cap = if busy && self.window + packet.size > BASE_WINDOW_CAP {
            let ms = self.measured_rtt().as_millis().min(64) as usize;
            (ms * 32 * 1024).clamp(BASE_WINDOW_CAP, MAX_WINDOW)
        } else {
            BASE_WINDOW_CAP
        };
        if self.window >= cap {
            return;
        }
        let increase = if self.window < self.threshold {
            packet.size
        } else {
            // Large windows can earn less than one byte per ACK.
            let credit = self.growth_remainder + MSS * packet.size;
            self.growth_remainder = credit % self.window;
            credit / self.window
        };
        self.window = (self.window + increase).min(cap);
    }

    fn loss(&mut self, at: Instant, now: Instant) {
        if self.recovery.is_none_or(|start| at > start) {
            self.window = (self.window / 2).max(2 * MSS);
            self.growth_remainder = 0;
            self.threshold = self.window;
            self.recovery = Some(now);
        }
    }

    fn loss_delay(&self) -> Duration {
        (self.smoothed.max(self.latest) * 9 / 8).max(Duration::from_millis(1))
    }

    pub(super) fn pto(&self) -> Duration {
        self.smoothed + (self.variance * 4).max(Duration::from_millis(1)) + self.ack_max
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    fn ms(value: u64) -> Duration {
        Duration::from_millis(value)
    }

    #[test]
    fn long_rtt_sustained_sends_grow_beyond_the_old_cap_and_still_back_off() {
        let now = Instant::now();
        let mut path = Path::default();
        path.sample(ms(80), 0);
        let mut packet = Sent {
            at: now,
            size: 1024,
            payload: Payload::Empty,
        };
        for _ in 0..4096 {
            path.in_flight = path.window();
            path.ack(&packet);
        }
        assert_eq!(path.window(), 2 << 20);
        path.loss(now, now);
        assert_eq!(path.window(), 1 << 20);
        packet.at += ms(5);
        packet.size = 400;
        for _ in 0..3000 {
            path.in_flight = path.window();
            path.ack(&packet);
        }
        assert!((1 << 20..(1 << 20) + 2 * MSS).contains(&path.window()));
        assert!(
            path.window() > 1 << 20,
            "congestion avoidance must preserve fractional growth"
        );
    }

    #[test]
    fn fifty_ms_ack_rounds_raise_the_busy_path_ceiling_to_1600_kib() {
        let mut space = Space::default();
        let mut path = Path::default();
        let mut at = Instant::now();
        for _ in 0..24 {
            let start = space.next;
            while space.writable(&path) {
                let pn = space.next;
                space.next += 1;
                space.track(pn, frame(0), MSS, at, &mut path);
            }
            let end = space.next - 1;
            let mut body = Vec::new();
            for n in [end, 0, 0, end - start] {
                put(n, &mut body);
            }
            at += ms(50);
            ack(&mut space, &mut path, at, &body);
            assert_eq!(path.in_flight, 0);
            assert!(path.window() <= 1600 * 1024);
        }
        assert_eq!(path.measured_rtt(), ms(50));
        assert_eq!(path.window(), 1600 * 1024);
    }

    #[test]
    fn idle_and_short_rtt_paths_do_not_expand_beyond_the_base_cap() {
        for (rtt, busy) in [(1, true), (100, false)] {
            let mut path = Path::default();
            path.sample(ms(rtt), 0);
            let packet = Sent {
                at: Instant::now(),
                size: 1024,
                payload: Payload::Empty,
            };
            for _ in 0..4096 {
                path.in_flight = if busy { path.window() } else { packet.size };
                path.ack(&packet);
            }
            assert_eq!(path.window(), 256 << 10);
        }
    }

    #[test]
    fn packet_limit_stalls_ordinary_sends_but_allows_probe_and_ack_recovery() {
        let now = Instant::now();
        let mut path = Path {
            window: MAX_WINDOW,
            ..Default::default()
        };
        let mut space = Space::default();
        for _ in 0..MAX_IN_FLIGHT_PACKETS {
            assert!(space.writable(&path));
            let pn = space.next;
            space.next += 1;
            space.track(pn, frame(pn * 4), 48, now, &mut path);
        }
        assert!(!space.writable(&path));
        let at = space.deadline(&path).unwrap();
        space.recover(&mut path, at);
        assert!(space.probe_pending);
        send(&mut space, &mut path, at);
        assert!(!space.writable(&path));
        // Acknowledge both the original and the probe. Each frame must
        // complete once and all in-flight bytes must be released.
        let mut fields = Vec::new();
        for value in [space.next - 1, 0, 0, space.next - 1] {
            put(value, &mut fields);
        }
        let delivered = ack(&mut space, &mut path, at + ms(5), &fields);
        assert_eq!(delivered.len(), MAX_IN_FLIGHT_PACKETS);
        assert_eq!(path.in_flight, 0);
        assert_eq!(space.buffered(), 0);
        assert!(space.writable(&path));
    }

    #[test]
    fn recovered_frames_do_not_consume_the_new_command_limit() {
        let now = Instant::now();
        let (mut space, mut path) = flight(1500, now);
        space.queue.push_back(frame(999_999));
        let mut fields = vec![];
        for n in [1499, 0, 0, 0] {
            put(n, &mut fields);
        }
        ack(&mut space, &mut path, now + ms(20), &fields);
        assert!(space.queue.len() > 1024);
        assert_eq!(space.queue.pending_len(), 1);
        space.cancel(4);
        assert_eq!(space.queue.pending_len(), 1);
        while space.queue.len() > 1 {
            space.queue.pop_front().unwrap();
        }
        assert_eq!(space.queue.pending_len(), 1);
        space.cancel(999_999);
        assert_eq!(space.queue.pending_len(), 0);
        assert_accounting(&space);
    }

    fn frame(id: u64) -> Frame {
        Frame::stream(id, vec![0x0f, id as u8, 0, 0])
    }

    fn two_replies() -> (Space, Path) {
        let mut space = Space::default();
        for id in [0, 4] {
            let mut head = frame(id);
            head.data = Vec::with_capacity(25);
            head.data.extend_from_slice(&[0x0e, id as u8, 0, 1, 42]);
            space.queue.push_back(head);
            let mut tail = frame(id);
            tail.data[2] = 1;
            space.queue.push_back(tail);
        }
        (space, Path::default())
    }

    #[test]
    fn pack_streams_shares_a_packet_across_replies_but_not_within_a_reply() {
        let now = Instant::now();
        let (mut space, mut path) = two_replies();
        space.pack_streams(64);
        assert_eq!(space.queue.len(), 4);
        send(&mut space, &mut path, now);
        space.pack_streams(8);
        assert_eq!(space.queue.len(), 3);
        let reserved = space.buffered();
        space.pack_streams(9);
        assert_eq!(space.queue.len(), 2);
        assert_eq!(space.queue[0].data, [15, 0, 1, 0, 14, 4, 0, 1, 42]);
        assert!(space.buffered() <= reserved);
        send(&mut space, &mut path, now);
        send(&mut space, &mut path, now);
        assert_eq!(
            ack(&mut space, &mut path, now, &[1, 0, 0, 0]),
            [(0, 4), (4, 5)]
        );
        assert_eq!(path.in_flight, 2 * MSS);
        assert_eq!(
            ack(&mut space, &mut path, now, &[2, 0, 0, 2]),
            [(0, 5), (4, 4)]
        );
        assert_eq!(space.buffered(), 0);
    }

    #[test]
    fn upload_reply_can_share_a_packet_with_its_ack_without_a_companion() {
        let (mut space, mut path) = two_replies();
        space.queue.pop_front();
        space.queue.pop_front();
        let before = space.buffered();
        space.pack_replies_with(9, &path, true, None, |_| true);
        assert_eq!(space.queue.len(), 2, "no pending ACK");
        space.ack = true;
        space.pack_replies_with(9, &path, true, None, |_| false);
        assert_eq!(space.queue.len(), 2, "isolated short request");
        space.pack_replies_with(8, &path, true, None, |_| true);
        assert_eq!(space.queue.len(), 2, "insufficient room after ACK");
        space.pack_replies_with(9, &path, true, None, |id| id == 4);
        assert_eq!(space.queue.len(), 1);
        assert!(space.buffered() <= before);
        assert_accounting(&space);
        let now = Instant::now();
        send(&mut space, &mut path, now);
        assert_eq!(ack(&mut space, &mut path, now, &[0, 0, 0, 0]), [(4, 9)]);
        assert_eq!(space.buffered(), 0);
    }

    fn four_complete_replies() -> Space {
        let mut space = Space::default();
        for id in [0, 4, 8, 12] {
            space.queue.push_back(frame(id));
            space.queue.mark_reply(id);
        }
        space
    }

    #[test]
    fn stream_credit_feedback_requires_a_fresh_ack_packet_and_a_complete_run() {
        let now = Instant::now();
        for case in 0..9 {
            let mut space = Space::default();
            let mut path = Path::default();
            let kind = if case == 0 { 0x13 } else { 0x12 };
            space.queue.push_back(vec![kind, 1].into());
            send(&mut space, &mut path, now);
            space.queue = four_complete_replies().queue;
            let mut ack = Some(0);
            let mut limit = 16;
            match case {
                0 => {} // MAX_STREAMS_UNI is unrelated.
                1 => ack = None,
                2 => space.next += 1,
                3 => space.ack = true,
                4 => limit -= 1,
                5 => space.queue.frames[3].delivery = Delivery::One(12),
                6 => space.queue.frames[3].delivery = Delivery::Reply(16),
                7 => path.in_flight = path.window() - 2 * MSS + 1,
                _ => space.probe_pending = true,
            }
            space.pack_replies_with(limit, &path, false, ack, |_| false);
            assert_eq!(
                space.queue.len(),
                if case < 7 { 2 } else { 4 },
                "case {case}"
            );
            assert_accounting(&space);
        }
    }

    #[test]
    fn complete_replies_keep_three_in_front_without_spare_send_credit() {
        let now = Instant::now();
        for (budget, slots, bytes, lead) in [
            (2, MAX_IN_FLIGHT_PACKETS, 3 * MSS, false),
            (3, 2, 3 * MSS, false),
            (3, MAX_IN_FLIGHT_PACKETS, 2 * MSS, false),
            (3, MAX_IN_FLIGHT_PACKETS, 3 * MSS - 1, false),
            (3, 3, 3 * MSS, true),
        ] {
            let mut space = four_complete_replies();
            let mut path = Path::default();
            path.in_flight = path.window() - bytes;
            for _ in slots..MAX_IN_FLIGHT_PACKETS {
                space.sent.insert(
                    space.next,
                    Sent {
                        at: now,
                        size: 0,
                        payload: Payload::Empty,
                    },
                );
                space.next += 1;
            }
            space.pack_replies_with(12, &path, budget >= 3, None, |_| false);
            if lead {
                assert_eq!(space.queue.len(), 4);
                assert_eq!(space.queue.complete_reply(0), Some(0));
                send(&mut space, &mut path, now);
                space.pack_replies_with(12, &path, false, None, |_| false);
                assert_eq!(space.queue.len(), 1);
                assert_eq!(space.queue[0].data.len(), 12);
            } else {
                assert_eq!(
                    space.queue.len(),
                    2,
                    "budget={budget}, slots={slots}, bytes={bytes}"
                );
                assert_eq!(space.queue[0].data.len(), 12);
                assert_eq!(space.queue.complete_reply(1), Some(12));
                send(&mut space, &mut path, now);
            }
            assert!(space.writable(&path));
            send(&mut space, &mut path, now);
            assert!(space.queue.is_empty());
        }
    }

    #[test]
    fn complete_reply_tail_needs_an_adjacent_live_lead() {
        let now = Instant::now();
        for case in 0..4 {
            let mut space = four_complete_replies();
            let mut path = Path::default();
            space.pack_replies(12, &path);
            send(&mut space, &mut path, now);
            match case {
                0 => space.next += 1, // A blocked send consumed the intervening packet number.
                1 => space.cancel(0),
                2 => assert_eq!(ack(&mut space, &mut path, now, &[0, 0, 0, 0]), [(0, 4)]),
                _ => {} // The new ACK leaves insufficient room for the third reply.
            }
            space.pack_replies(if case == 3 { 11 } else { 12 }, &path);
            assert_eq!(space.queue.len(), 2, "case {case}");
            assert_eq!(space.queue[0].data.len(), 8);
            assert_eq!(space.queue.complete_reply(1), Some(12));
            assert_accounting(&space);
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn complete_replies_preserve_feedback_and_survive_cancellation() {
        let now = Instant::now();
        let mut space = four_complete_replies();
        let mut path = Path::default();
        space.probe_pending = true;
        space.pack_replies(64, &path);
        assert_eq!(space.queue.len(), 4);
        space.probe_pending = false;
        space.queue.frames[0].delivery = Delivery::One(0);
        space.pack_replies(64, &path);
        assert_eq!(space.queue.len(), 4, "a partial response is not a reply");
        space.queue.frames[0].delivery = Delivery::Reply(0);
        space.pack_replies(64, &path);
        assert_eq!(space.queue.len(), 4);
        assert_eq!(space.queue[0].single(), Some(0));
        send(&mut space, &mut path, now);
        space.pack_replies(64, &path);
        assert_eq!(space.queue.len(), 1);
        assert_eq!(space.queue[0].data.len(), 12);
        send(&mut space, &mut path, now);
        space.cancel(8);
        assert_accounting(&space);
        assert_eq!(
            ack(&mut space, &mut path, now, &[1, 0, 0, 0]),
            [(4, 4), (12, 4)]
        );
        assert_eq!(ack(&mut space, &mut path, now, &[0, 0, 0, 0]), [(0, 4)]);
        assert_eq!(space.buffered(), 0);
    }

    #[test]
    fn two_waiting_replies_can_finish_in_separate_packets() {
        let (mut space, mut path) = two_replies();
        let now = Instant::now();
        let before = space.buffered();
        space.pack_replies(8, &path);
        assert_eq!(space.queue.len(), 4);
        space.pack_replies(9, &path);
        assert_eq!(space.queue.pending_len(), 3);
        assert_eq!(space.queue[0].data, [14, 0, 0, 1, 42, 15, 0, 1, 0]);
        assert!(space.buffered() <= before);
        send(&mut space, &mut path, now);
        space.pack_replies(9, &path);
        assert_eq!(space.queue.pending_len(), 1);
        assert_eq!(space.queue[0].data, [14, 4, 0, 1, 42, 15, 4, 1, 0]);
        send(&mut space, &mut path, now);
        assert_eq!(ack(&mut space, &mut path, now, &[1, 0, 0, 0]), [(4, 9)]);
        assert_eq!(ack(&mut space, &mut path, now, &[0, 0, 0, 0]), [(0, 9)]);
        assert_eq!(space.buffered(), 0);
        assert_eq!(path.in_flight, 0);
    }

    #[test]
    fn last_two_replies_only_share_a_packet_after_an_independent_pair() {
        let now = Instant::now();
        for case in 0..9 {
            let (mut space, mut path) = two_replies();
            let previous = match case {
                0 => vec![1].into(),
                1 => frame(3),
                2 => frame(8),
                _ => {
                    let first = if case == 3 { 4 } else { 8 };
                    Frame {
                        data: vec![15, first, 0, 0, 15, 12, 0, 0],
                        delivery: Delivery::Pair {
                            first: first.into(),
                            second: 12,
                            split: 4,
                        },
                    }
                }
            };
            space.track(0, previous, MSS, now, &mut path);
            space.next = 1;
            let mut limit = 18;
            match case {
                4 => space.next += 1, // A skipped or ACK-only packet.
                5 => {
                    ack(&mut space, &mut path, now, &[0, 0, 0, 0]);
                }
                6 => limit -= 1,       // The ACK leaves room for just one response.
                7 => space.cancel(12), // Only one stream remains in the previous packet.
                _ => {}
            }
            let before = space.buffered();
            space.pack_replies(limit, &path);
            assert!(space.buffered() <= before);
            assert_accounting(&space);
            if case != 8 {
                assert_eq!(space.queue.len(), 3, "case {case}");
                continue;
            }
            assert_eq!(space.queue.len(), 1);
            send(&mut space, &mut path, now);
            space.cancel(0);
            assert_accounting(&space);
            assert_eq!(
                ack(&mut space, &mut path, now, &[1, 0, 0, 1]),
                [(8, 4), (12, 4), (4, 9)]
            );
            assert_eq!(space.buffered(), 0);
            assert_eq!(path.in_flight, 0);
        }
    }

    #[test]
    fn isolated_reply_keeps_two_packets_without_other_response_in_flight() {
        let now = Instant::now();
        for case in 0..8 {
            let (mut space, mut path) = two_replies();
            space.cancel(0);
            match case {
                0 => {}
                1 => space.track(0, vec![1].into(), MSS, now, &mut path),
                2 => space.track(0, frame(3), MSS, now, &mut path),
                3 => {
                    space.track(0, frame(0), MSS, now, &mut path);
                    space.next = 1;
                    assert_eq!(ack(&mut space, &mut path, now, &[0, 0, 0, 0]), [(0, 4)]);
                }
                4..=6 => {
                    space.track(0, frame(0), MSS, now, &mut path);
                    match case {
                        4 => space.probe_pending = true,
                        5 => space.queue.frames[0].data[2] = 1,
                        _ => space.queue.frames[1].delivery = Delivery::Control,
                    }
                }
                7 => space.track(0, frame(4), MSS, now, &mut path),
                _ => unreachable!(),
            }
            space.pack_replies(64, &path);
            assert_eq!(space.queue.len(), 2, "case {case}");
            assert_accounting(&space);
        }
    }

    #[test]
    fn short_reply_in_one_packet_retransmits_or_cancels_as_a_unit() {
        let now = Instant::now();
        for cancel in [false, true] {
            let (mut space, mut path) = two_replies();
            space.pack_replies(64, &path);
            send(&mut space, &mut path, now);
            space.pack_replies(64, &path);
            send(&mut space, &mut path, now);
            assert!(space.queue.is_empty());
            for id in [8, 12] {
                space.queue.push_back(frame(id));
                send(&mut space, &mut path, now);
            }
            assert_eq!(ack(&mut space, &mut path, now, &[3, 0, 0, 0]), [(12, 4)]);
            assert_eq!(space.queue[0].data, [14, 0, 0, 1, 42, 15, 0, 1, 0]);
            assert_eq!(space.queue.pending_len(), 0);
            if cancel {
                space.cancel(0);
                assert!(space.queue.is_empty());
                assert_eq!(
                    ack(&mut space, &mut path, now, &[3, 0, 0, 3]),
                    [(4, 9), (8, 4)]
                );
            } else {
                send(&mut space, &mut path, now);
                assert_eq!(
                    ack(&mut space, &mut path, now, &[4, 0, 0, 4]),
                    [(4, 9), (8, 4), (0, 9)]
                );
            }
            assert_eq!(space.buffered(), 0);
            assert_eq!(path.in_flight, 0);
        }
    }

    #[test]
    fn final_reply_can_grow_its_head_after_a_two_stream_packet() {
        let (mut space, mut path) = two_replies();
        let now = Instant::now();
        let id = 16_384;
        for (kind, offset) in [(14, 0), (15, 1)] {
            let mut data = vec![kind];
            put(id, &mut data);
            data.extend_from_slice(&[offset, 1, 42]);
            data.shrink_to_fit();
            space.queue.push_back(Frame::stream(id, data));
        }
        space.pack_replies(18, &path);
        send(&mut space, &mut path, now);
        let before = space.buffered();
        space.pack_replies(15, &path);
        assert_eq!(space.queue.pending_len(), 2);
        space.pack_replies(16, &path);
        assert_eq!(space.queue.pending_len(), 1);
        assert!(space.buffered() <= before);
        assert_accounting(&space);
        send(&mut space, &mut path, now);
        assert_eq!(
            ack(&mut space, &mut path, now, &[1, 0, 0, 1]),
            [(0, 9), (4, 9), (id, 16)]
        );
        assert_eq!(path.in_flight, 0);
        assert_eq!(space.buffered(), 0);
    }

    fn three_replies() -> (Space, Path) {
        let (mut space, path) = two_replies();
        space
            .queue
            .push_back(Frame::stream(8, vec![14, 8, 0, 1, 42]));
        space.queue.push_back(Frame::stream(8, vec![15, 8, 1, 0]));
        (space, path)
    }

    fn busy_replies() -> (Space, Path) {
        let (mut space, path) = three_replies();
        for id in [12u8, 16, 20, 24, 28] {
            space
                .queue
                .push_back(Frame::stream(id.into(), vec![14, id, 0, 1, id]));
            space
                .queue
                .push_back(Frame::stream(id.into(), vec![15, id, 1, 0]));
        }
        (space, path)
    }

    #[test]
    fn busy_short_reply_runs_respect_packet_space_and_stream_order() {
        for (limit, streams) in [(17, 0), (18, 2), (26, 2), (27, 3), (35, 3), (36, 4)] {
            let (mut space, path) = busy_replies();
            let reserved = space.buffered();
            space.pack_replies(limit, &path);
            assert_eq!(
                space.queue.len(),
                if streams == 0 { 16 } else { 17 - 2 * streams }
            );
            assert!(space.buffered() <= reserved);
            assert_accounting(&space);
        }
        let (mut space, path) = busy_replies();
        space.queue.frames.swap(4, 6);
        space.queue.frames.swap(5, 7);
        space.pack_replies(64, &path);
        assert_eq!(space.queue[0].data.len(), 18);
        assert_eq!(space.queue[1].single(), Some(12));
        assert_accounting(&space);
    }

    #[test]
    fn busy_short_reply_runs_need_an_adjacent_live_run_to_pack_the_tail() {
        let now = Instant::now();
        for case in 0..5 {
            let (mut space, mut path) = busy_replies();
            space.pack_replies(36, &path);
            send(&mut space, &mut path, now);
            match case {
                0 => space.next += 1,
                1 => {
                    assert_eq!(ack(&mut space, &mut path, now, &[0, 0, 0, 0]).len(), 4);
                }
                2 => {
                    for id in [0, 4, 12] {
                        space.cancel(id);
                    }
                }
                3 => space.probe_pending = true,
                _ => {}
            }
            space.pack_replies(36, &path);
            let expected = match case {
                3 => 5, // A probe must leave the original frames alone.
                4 => 36,
                _ => 18,
            };
            assert_eq!(space.queue[0].data.len(), expected, "case {case}");
            assert_accounting(&space);
        }
    }

    #[test]
    fn busy_short_reply_runs_keep_offsets_across_multiple_cancellations() {
        let mut space = Space::default();
        let mut path = Path::default();
        let mut original = Vec::new();
        for id in [60, 64, 68, 72, 76, 80] {
            let mut head = vec![14];
            put(id, &mut head);
            head.extend_from_slice(&[0, 1, id as u8]);
            let mut fin = vec![15];
            put(id, &mut fin);
            fin.extend_from_slice(&[1, 0]);
            original.push([head.as_slice(), fin.as_slice()].concat());
            space.queue.push_back(Frame::stream(id, head));
            space.queue.push_back(Frame::stream(id, fin));
        }
        space.pack_replies(64, &path);
        space.cancel(64);
        assert_eq!(
            space.queue[0].data,
            [original[0].as_slice(), &original[2], &original[3]].concat()
        );
        space.cancel(60);
        space.cancel(72);
        assert_accounting(&space);
        assert_eq!(space.queue[0].single(), Some(68));
        assert_eq!(space.queue[0].data, original[2]);
        let now = Instant::now();
        send(&mut space, &mut path, now);
        assert_eq!(
            ack(&mut space, &mut path, now, &[0, 0, 0, 0]),
            [(68, original[2].len())]
        );
        space.cancel(76);
        space.cancel(80);
        assert_eq!(space.buffered(), 0);
    }

    #[test]
    fn busy_short_reply_runs_report_each_stream_once_across_probe_copies() {
        let now = Instant::now();
        for original in [false, true] {
            let (mut space, mut path) = busy_replies();
            space.pack_replies(36, &path);
            for other in [16, 20, 24, 28] {
                space.cancel(other);
            }
            send(&mut space, &mut path, now);
            let due = space.deadline(&path).unwrap();
            space.recover(&mut path, due);
            assert!(space.probe_pending);
            send(&mut space, &mut path, due);
            space.cancel(4);
            let first = u8::from(!original);
            assert_eq!(
                ack(&mut space, &mut path, due, &[first, 0, 0, 0]),
                [(0, 9), (8, 9), (12, 9)]
            );
            assert!(ack(&mut space, &mut path, due, &[1 - first, 0, 0, 0]).is_empty());
            assert_eq!(space.buffered(), 0);
            assert_eq!(path.in_flight, 0);
        }
    }

    #[test]
    fn busy_short_reply_runs_cancel_independently_before_send_after_loss_and_at_pto() {
        let now = Instant::now();
        for phase in 0..3 {
            for id in [0, 4, 8, 12] {
                let (mut space, mut path) = busy_replies();
                space.pack_replies(36, &path);
                assert_eq!(space.queue[0].data.len(), 36);
                for tail in [16, 20, 24, 28] {
                    space.cancel(tail);
                }
                if phase != 0 {
                    send(&mut space, &mut path, now);
                    if phase == 1 {
                        for other in [32, 36, 40] {
                            space.queue.push_back(frame(other));
                            send(&mut space, &mut path, now);
                        }
                        assert_eq!(ack(&mut space, &mut path, now, &[3, 0, 0, 0]), [(40, 4)]);
                        assert_eq!(space.queue.pending_len(), 0);
                    } else {
                        let due = space.deadline(&path).unwrap();
                        space.recover(&mut path, due);
                        assert!(space.probe_pending);
                    }
                }
                space.cancel(id);
                space.cancel(id);
                assert_accounting(&space);
                if phase != 2 {
                    assert_eq!(space.queue[0].data.len(), 27);
                    assert!(!space.queue[0].carries(id));
                    send(&mut space, &mut path, now);
                }
                let last = if phase == 1 { 4 } else { 0 };
                let mut done = ack(&mut space, &mut path, now, &[last, 0, 0, last]);
                done.sort_unstable();
                let mut expected: Vec<_> = [0, 4, 8, 12]
                    .into_iter()
                    .filter(|&stream| stream != id)
                    .map(|stream| (stream, 9))
                    .collect();
                if phase == 1 {
                    expected.extend([(32, 4), (36, 4)]);
                }
                assert_eq!(done, expected);
                assert_eq!(space.buffered(), 0);
                assert_eq!(path.in_flight, 0);
            }
        }
    }

    #[test]
    fn queued_replies_require_a_following_reply_and_room_for_the_ack() {
        let (mut space, mut path) = three_replies();
        let before = space.buffered();
        space.pack_replies(17, &path);
        assert_eq!(space.queue.len(), 6);
        space.pack_replies(18, &path);
        assert_eq!(space.queue.pending_len(), 3);
        assert_eq!(
            space.queue[0].data,
            [14, 0, 0, 1, 42, 15, 0, 1, 0, 14, 4, 0, 1, 42, 15, 4, 1, 0]
        );
        assert!(space.buffered() <= before);
        assert_accounting(&space);
        let now = Instant::now();
        for _ in 0..3 {
            send(&mut space, &mut path, now);
        }
        assert_eq!(
            ack(&mut space, &mut path, now, &[2, 0, 0, 1]),
            [(8, 5), (8, 4)]
        );
        assert_eq!(path.in_flight, MSS);
        assert_eq!(
            ack(&mut space, &mut path, now, &[2, 0, 0, 2]),
            [(0, 9), (4, 9)]
        );
        assert_eq!(path.in_flight, 0);
        assert_eq!(space.buffered(), 0);
    }

    #[test]
    fn queued_replies_cancel_either_stream_before_send_or_after_loss() {
        let now = Instant::now();
        for cancel in [0, 4] {
            for lost in [false, true] {
                let (mut space, mut path) = three_replies();
                space.pack_replies(64, &path);
                assert_eq!(space.queue.len(), 3);
                if lost {
                    space.queue.push_back(frame(12));
                    for _ in 0..4 {
                        send(&mut space, &mut path, now);
                    }
                    assert_eq!(ack(&mut space, &mut path, now, &[3, 0, 0, 0]), [(12, 4)]);
                    assert_eq!(space.queue.pending_len(), 0);
                }
                space.cancel(cancel);
                space.cancel(cancel);
                assert_accounting(&space);
                let live = 4 - cancel;
                assert_eq!(
                    space.queue[0].data,
                    [14, live as u8, 0, 1, 42, 15, live as u8, 1, 0]
                );
                while !space.queue.is_empty() {
                    send(&mut space, &mut path, now);
                }
                let largest = if lost { 4 } else { 2 };
                let mut done = ack(&mut space, &mut path, now, &[largest, 0, 0, largest]);
                done.sort_unstable();
                assert_eq!(done, [(live, 9), (8, 4), (8, 5)]);
                assert_eq!(space.buffered(), 0);
                assert_eq!(path.in_flight, 0);
            }
        }
    }

    #[test]
    fn queued_replies_cancel_either_stream_during_a_probe() {
        let now = Instant::now();
        for cancel in [0, 4] {
            let (mut space, mut path) = three_replies();
            space.pack_replies(64, &path);
            space.cancel(8);
            assert_eq!(space.queue.len(), 1);
            send(&mut space, &mut path, now);
            let due = space.deadline(&path).unwrap();
            space.recover(&mut path, due);
            assert!(space.probe_pending);
            space.cancel(cancel);
            assert!(!space.probe_pending);
            assert_accounting(&space);
            assert_eq!(
                ack(&mut space, &mut path, due, &[0, 0, 0, 0]),
                [(4 - cancel, 9)]
            );
            assert_eq!(path.in_flight, 0);
            assert_eq!(space.buffered(), 0);
        }
    }

    #[test]
    fn queued_replies_skip_controls_recovery_duplicates_and_non_initial_offsets() {
        for case in 0..9 {
            let (mut space, _) = three_replies();
            match case {
                0 => space.probe_pending = true,
                1 => {
                    let head = space.queue.pop_front().unwrap();
                    space.queue.push_front(head);
                }
                2 => space.queue.frames[2].delivery = Delivery::Control,
                3 => space.queue.frames[3].delivery = Delivery::One(8),
                4 => space.queue.frames[2].data[2] = 1,
                5 | 6 => {
                    let other = if case == 5 { 0 } else { 3 };
                    for i in [2, 3] {
                        space.queue.frames[i].data[1] = other;
                        space.queue.frames[i].delivery = Delivery::One(other as u64);
                    }
                }
                7 => space.queue.frames[4].delivery = Delivery::Control,
                8 => space.queue.frames[5].data[0] = 14,
                _ => unreachable!(),
            }
            let before = space.buffered();
            space.pack_replies(64, &Path::default());
            assert_eq!(space.queue.len(), 6, "case {case}");
            assert_eq!(space.buffered(), before);
            assert_accounting(&space);
        }
    }

    #[test]
    fn queued_replies_require_two_in_flight_slots_and_congestion_credit() {
        let (mut space, mut path) = three_replies();
        path.in_flight = path.window() - 2 * MSS + 1;
        assert!(space.writable(&path));
        space.pack_replies(64, &path);
        assert_eq!(space.queue.len(), 6);
        path.in_flight -= 1;
        let now = Instant::now();
        for n in 0..MAX_IN_FLIGHT_PACKETS - 1 {
            space.sent.insert(
                n as u64,
                Sent {
                    at: now,
                    size: 0,
                    payload: Payload::Empty,
                },
            );
        }
        assert!(space.writable(&path));
        space.pack_replies(64, &path);
        assert_eq!(space.queue.len(), 6);
        space.sent.pop_first();
        space.pack_replies(64, &path);
        assert_eq!(space.queue.pending_len(), 3);
        assert_accounting(&space);
    }

    fn adjacent_streams() -> (Space, Path) {
        let (mut space, path) = two_replies();
        space.queue.pop_front().unwrap();
        (space, path)
    }

    #[test]
    fn pack_streams_requires_existing_space_and_distinct_fresh_bidi_streams() {
        let (mut space, _) = adjacent_streams();
        let mut tight = space.queue.frames[1].data.clone();
        tight.shrink_to_fit();
        space.queue.bytes -= space.queue[1].data.capacity() - tight.capacity();
        space.queue.frames[1].data = tight;
        space.pack_streams(64);
        assert_eq!(space.queue.len(), 3);
        assert_accounting(&space);

        let (mut space, _) = adjacent_streams();
        space.probe_pending = true;
        space.pack_streams(64);
        assert_eq!(space.queue.len(), 3);
        space.probe_pending = false;
        let first = space.queue.pop_front().unwrap();
        space.queue.push_front(first);
        space.pack_streams(64);
        assert_eq!(space.queue.len(), 3);
        assert_eq!(space.queue.pending_len(), 2);
        for id in [0, 3] {
            let (mut space, _) = adjacent_streams();
            space.queue.frames[1].delivery = Delivery::One(id);
            space.pack_streams(64);
            assert_eq!(space.queue.len(), 3);
        }
    }

    #[test]
    fn pack_streams_cancel_before_send_in_flight_or_during_probe() {
        let now = Instant::now();
        for stage in 0..4 {
            for (id, live, wire) in [(0, 4, &[14, 4, 0, 1, 42][..]), (4, 0, &[15, 0, 1, 0][..])] {
                let (mut space, mut path) = adjacent_streams();
                let addr = space.queue[1].data.as_ptr();
                space.pack_streams(9);
                assert_eq!(space.queue[0].data.as_ptr(), addr);
                let packet = space.queue.pop_front().unwrap();
                space.queue.pop_front().unwrap();
                space.queue.push_back(packet);
                if stage == 0 {
                    // UDP would block before the first transmission.
                    space.cancel(id);
                    assert_eq!(space.queue[0].data, wire);
                }
                send(&mut space, &mut path, now);
                let due = space.deadline(&path).unwrap();
                if stage >= 2 {
                    space.recover(&mut path, due);
                    assert!(space.probe_pending);
                    if stage == 3 {
                        send(&mut space, &mut path, due);
                    }
                }
                let flight = path.in_flight;
                space.cancel(id);
                space.cancel(id);
                assert_eq!(path.in_flight, flight);
                assert!(space.queue.is_empty());
                assert!(!space.probe_pending);
                assert_accounting(&space);
                assert_eq!(
                    ack(&mut space, &mut path, due, &[0, 0, 0, 0]),
                    [(live, wire.len())]
                );
                if stage == 3 {
                    assert!(ack(&mut space, &mut path, due, &[1, 0, 0, 1]).is_empty());
                }
                assert_eq!(path.in_flight, 0);
                assert_eq!(space.buffered(), 0);
            }
        }
    }

    #[test]
    fn pack_streams_loss_requeues_both_and_can_still_cancel_one() {
        let now = Instant::now();
        let (mut space, mut path) = adjacent_streams();
        space.pack_streams(9);
        send(&mut space, &mut path, now);
        send(&mut space, &mut path, now);
        for id in [8, 12] {
            space.queue.push_back(frame(id));
            send(&mut space, &mut path, now);
        }
        assert_eq!(ack(&mut space, &mut path, now, &[3, 0, 0, 0]), [(12, 4)]);
        assert_eq!(space.queue[0].data, [15, 0, 1, 0, 14, 4, 0, 1, 42]);
        space.cancel(0);
        assert_eq!(space.queue.pending_len(), 0);
        assert_eq!(space.queue[0].data, [14, 4, 0, 1, 42]);
        send(&mut space, &mut path, now);
        assert_eq!(
            ack(&mut space, &mut path, now, &[4, 0, 0, 4]),
            [(4, 4), (8, 4), (4, 5)]
        );
        assert_eq!(space.buffered(), 0);
    }

    fn assert_accounting(space: &Space) {
        let queued = space.queue.iter().map(|f| f.data.capacity()).sum::<usize>();
        let sent = space
            .sent
            .values()
            .map(|s| match &s.payload {
                Payload::Frame(frame) => frame.data.capacity(),
                _ => 0,
            })
            .sum::<usize>();
        assert_eq!(space.queue.bytes, queued);
        assert_eq!(space.sent_bytes, sent);
        assert_eq!(space.buffered(), queued + sent);
    }

    fn send(space: &mut Space, path: &mut Path, now: Instant) {
        assert_accounting(space);
        let frame = space.queue.pop_front().unwrap();
        assert_accounting(space);
        let pn = space.next;
        space.next += 1;
        space.track(pn, frame, MSS, now, path);
        assert_accounting(space);
    }

    fn flight(count: u64, now: Instant) -> (Space, Path) {
        let (mut space, mut path) = (Space::default(), Path::default());
        for n in 0..count {
            space.queue.push_back(frame(4 * n));
            send(&mut space, &mut path, now);
        }
        (space, path)
    }

    fn ack_frame(
        space: &mut Space,
        path: &mut Path,
        now: Instant,
        input: &mut &[u8],
        ecn: bool,
    ) -> Option<Vec<(u64, usize)>> {
        let mut streams = Vec::new();
        let result = space.on_ack(input, ecn, path, now, Level::Application, |id, bytes| {
            streams.push((id, bytes));
        });
        assert_accounting(space);
        if result.is_none() {
            assert!(streams.is_empty(), "invalid ACK delivered a stream");
        }
        result.map(|()| streams)
    }

    fn ack(space: &mut Space, path: &mut Path, now: Instant, body: &[u8]) -> Vec<(u64, usize)> {
        let mut input = body;
        let streams = ack_frame(space, path, now, &mut input, false).unwrap();
        assert!(input.is_empty());
        streams
    }

    #[test]
    fn a_skipped_packet_number_cannot_confirm_a_key_phase() {
        let now = Instant::now();
        let (mut space, mut path) = flight(1, now);
        space.next += 1; // local UDP send returned WouldBlock
        assert!(ack(&mut space, &mut path, now, &[1, 0, 0, 0]).is_empty());
        assert_eq!(space.acknowledged, None);
        assert_eq!(ack(&mut space, &mut path, now, &[1, 0, 0, 1]).len(), 1);
        assert_eq!(space.acknowledged, Some(0));
        space.queue.push_back(frame(4));
        send(&mut space, &mut path, now);
        assert_eq!(ack(&mut space, &mut path, now, &[2, 0, 0, 0]).len(), 1);
        assert_eq!(space.acknowledged, Some(2));
    }

    #[test]
    fn continuous_history_trims_the_oldest_packet_in_place() {
        let mut space = Space::default();
        let end = 8 * MAX_HISTORY as u64;
        for pn in 0..end {
            assert!(space.fresh(pn));
        }
        let floor = end - MAX_HISTORY as u64;
        assert_eq!(space.seen.ranges.len(), 1);
        assert_eq!(space.seen.ranges[0].low, floor);
        assert_eq!(space.seen.ranges[0].high, end - 1);
        assert!(!space.fresh(floor - 1));
        assert!(!space.fresh(floor));
        assert!(!space.fresh(end - 1));
        let mut packet = Vec::with_capacity(1110);
        packet.push(1);
        let allocation = packet.as_ptr();
        for _ in 0..32 {
            packet.truncate(1);
            space.write_ack(&mut packet);
            assert_eq!(packet.as_ptr(), allocation);
            assert_eq!(packet[0..2], [1, 2]);
            let mut fields = &packet[2..];
            for value in [end - 1, 0, 0, MAX_HISTORY as u64 - 1] {
                assert_eq!(varint(&mut fields), Some(value));
            }
            assert!(fields.is_empty());
        }
    }

    #[test]
    fn reordered_ranges_match_a_bounded_packet_set_across_evictions() {
        let mut space = Space::default();
        let mut reference = BTreeSet::new();
        let mut floor = 0;
        let mut wire = Vec::with_capacity(1110);
        for batch in 0..256u64 {
            // Alternate gaps with runs that bridge both neighbouring ranges.
            // Repeat a packet, and revisit older gaps after the window shifts.
            let base = (1 << 60) + batch * 12;
            for pn in [
                base + 7,
                base + 2,
                base + 4,
                base + 3,
                base + 6,
                base + 5,
                base + 2,
                base,
                base - 9,
                base - 900,
            ] {
                let accepted = pn >= floor && reference.insert(pn);
                if reference.len() > MAX_HISTORY {
                    floor = reference.pop_first().unwrap() + 1;
                }
                assert_eq!(space.fresh(pn), accepted);
                assert_eq!(space.seen.floor, floor);
                assert_eq!(space.seen.packets, reference.len());
                assert_eq!(space.expected, reference.last().unwrap() + 1);
            }
            let mut numbers = reference.iter().rev().copied();
            wire.clear();
            space.write_ack(&mut wire);
            let mut input = &wire[..];
            assert_eq!(varint(&mut input), Some(2));
            let mut high = varint(&mut input).unwrap();
            assert_eq!(varint(&mut input), Some(0));
            let count = varint(&mut input).unwrap();
            assert!(count < MAX_ACK_RANGES as u64);
            for i in 0..=count {
                if i != 0 {
                    high -= varint(&mut input).unwrap() + 2;
                }
                let low = high - varint(&mut input).unwrap();
                for pn in (low..=high).rev() {
                    assert_eq!(numbers.next(), Some(pn));
                }
                high = low;
            }
            assert!(input.is_empty());
            assert!(count + 1 == MAX_ACK_RANGES as u64 || numbers.next().is_none());
        }
    }

    #[test]
    fn blocked_probe_reuses_the_original_allocation_and_delivers_once() {
        let (mut space, mut path) = (Space::default(), Path::default());
        let mut original = frame(12);
        original.data.reserve_exact(512);
        let capacity = original.data.capacity();
        let allocation = original.data.as_ptr();
        let length = original.data.len();
        assert!(capacity > length);
        space.queue.push_back(original);
        send(&mut space, &mut path, Instant::now());
        assert_eq!(space.buffered(), capacity);

        let due = space.deadline(&path).unwrap();
        space.recover(&mut path, due);
        assert_accounting(&space);
        assert_eq!(space.buffered(), capacity);
        assert_eq!(space.queue[0].data.as_ptr(), allocation);
        send(&mut space, &mut path, due);
        assert_eq!(space.buffered(), capacity);
        assert_eq!(
            ack(&mut space, &mut path, due, &[0, 0, 0, 0]),
            [(12, length)]
        );
        assert_eq!(space.buffered(), 0);
        assert!(ack(&mut space, &mut path, due, &[1, 0, 0, 0]).is_empty());
    }

    #[test]
    fn unrelated_ack_restores_an_unsent_probe_to_its_original_packet() {
        let (mut space, mut path) = flight(2, Instant::now());
        let due = space.deadline(&path).unwrap();
        space.recover(&mut path, due);
        let bytes = space.queue[0].data.as_ptr();
        assert_eq!(ack(&mut space, &mut path, due, &[1, 0, 0, 0]), [(4, 4)]);
        assert!(!space.probe_pending);
        assert_eq!(space.buffered(), 4);
        let Payload::Frame(original) = &space.sent[&0].payload else {
            panic!("pending frame was lost on cancellation");
        };
        assert_eq!(original.data.as_ptr(), bytes);
        assert_eq!(ack(&mut space, &mut path, due, &[0, 0, 0, 0]), [(0, 4)]);
        assert_eq!(space.buffered(), 0);
    }

    #[test]
    fn cancelling_queued_and_in_flight_frames_preserves_other_streams() {
        let now = Instant::now();
        let (mut space, mut path) = flight(3, now);
        for id in [0, 4, 0] {
            let mut next = frame(id);
            next.data.reserve(100);
            space.queue.push_back(next);
        }
        assert_accounting(&space);
        space.cancel(0);
        assert_accounting(&space);
        assert_eq!(space.queue.len(), 1);
        assert_eq!(space.queue[0].single(), Some(4));
        assert_eq!(path.in_flight, 3 * MSS);
        space.discard(&mut path);
        assert_eq!(space.buffered(), 0);
        assert_accounting(&space);
    }

    #[test]
    fn receive_history_merges_ranges_and_retains_a_replay_floor() {
        let mut space = Space::default();
        assert!(space.acknowledgment().is_empty());
        for pn in [7, 5, 10, 8, 6, 1] {
            assert!(space.fresh(pn));
        }
        assert_eq!(space.expected, 11);
        // 10, 5..=8, 1. Each encoded gap omits one missing packet.
        assert_eq!(space.acknowledgment(), [2, 10, 0, 2, 0, 0, 3, 2, 0]);
        assert!(!space.fresh(7));
        assert!(space.ack);

        for pn in 0..MAX_HISTORY as u64 {
            assert!(space.fresh(100 + 2 * pn));
        }
        assert_eq!(space.seen.packets, MAX_HISTORY);
        space.ack = false;
        assert!(!space.fresh(1));
        assert!(space.ack);
        let encoded = space.acknowledgment();
        let mut body = &encoded[1..];
        assert_eq!(varint(&mut body), Some(space.expected - 1));
        assert_eq!(varint(&mut body), Some(0));
        assert_eq!(varint(&mut body), Some(31));
        assert_eq!(body, [0; 63]); // first range and 31 gap/range pairs
    }

    #[test]
    fn cumulative_ack_ecn_skips_holes_and_preserves_the_unacknowledged_tail() {
        let now = Instant::now();
        let (mut space, mut path) = flight(2, now);
        space.next += 1; // A blocked UDP send skipped packet 2.
        for id in [12, 16, 20] {
            space.queue.push_back(frame(id));
            send(&mut space, &mut path, now);
        }
        space.cancel(12);
        assert_eq!(
            ack(&mut space, &mut path, now + ms(5), &[0, 0, 0, 0]),
            [(0, 4)]
        );

        // Packets 0..=4 include a duplicate, a gap and a cancelled frame.
        // A PING follows the last ECN counter.
        let mut input = &[4, 0, 0, 4, 0, 0, 0x40, 64, 1][..];
        let ids = ack_frame(&mut space, &mut path, now + ms(10), &mut input, true).unwrap();
        assert_eq!(ids, [(4, 4), (16, 4)]);
        assert_eq!(input, [1]);
        assert_eq!(space.acknowledged, Some(4));
        assert_eq!(path.latest, ms(10));
        assert_eq!(path.window, 14 * MSS);
        assert_eq!(path.in_flight, MSS);
        assert_eq!(space.buffered(), 4);
        assert_eq!(
            ack(&mut space, &mut path, now + ms(11), &[5, 0, 0, 5]),
            [(20, 4)]
        );
        assert_eq!(path.in_flight, 0);
    }

    #[test]
    fn cumulative_ack_ending_in_a_gap_does_not_sample_rtt_or_consume_the_next_packet() {
        let now = Instant::now();
        let (mut space, mut path) = flight(2, now);
        let latest = path.latest;
        space.next += 1;
        space.queue.push_back(frame(12));
        send(&mut space, &mut path, now);
        assert_eq!(
            ack(&mut space, &mut path, now + ms(10), &[2, 0, 0, 2]),
            [(0, 4), (4, 4)]
        );
        assert_eq!(space.acknowledged, Some(1));
        assert_eq!(space.largest_ack, Some(2));
        assert_eq!(path.latest, latest);
        assert_eq!(path.in_flight, MSS);
        assert!(space.sent.contains_key(&3));
    }

    #[test]
    fn only_a_valid_new_prefix_ack_can_cancel_a_blocked_probe() {
        let now = Instant::now();
        let (mut space, mut path) = flight(2, now);
        assert_eq!(
            ack(&mut space, &mut path, now + ms(10), &[0, 0, 0, 0]),
            [(0, 4)]
        );
        let due = space.deadline(&path).unwrap();
        space.recover(&mut path, due);
        assert!(space.probe_pending);
        let allocation = space.queue[0].data.as_ptr();

        let mut input = &[1, 0, 0, 1, 0, 0, 0x40][..]; // truncated CE
        assert_eq!(
            ack_frame(&mut space, &mut path, due, &mut input, true),
            None
        );
        assert!(ack(&mut space, &mut path, due, &[0, 0, 0, 0]).is_empty());
        assert!(space.probe_pending);
        assert_eq!(space.queue[0].data.as_ptr(), allocation);
        assert_eq!(space.acknowledged, Some(0));
        assert_eq!(space.largest_ack, Some(0));
        assert_eq!(path.latest, ms(10));
        assert_eq!(path.in_flight, MSS);
        assert_eq!(ack(&mut space, &mut path, due, &[1, 0, 0, 1]), [(4, 4)]);
        assert!(!space.probe_pending);
        assert_eq!(space.buffered(), 0);
    }

    #[test]
    fn ack_ecn_ranges_are_idempotent_and_stop_at_the_next_frame() {
        let now = Instant::now();
        let (mut space, mut path) = flight(4, now);
        // ACK packet 3 and packets 0..=1, then three ECN counts and PING.
        let mut input = &[3, 0, 1, 0, 0, 1, 2, 3, 0, 1][..];
        let at = now + ms(80);
        let ids = ack_frame(&mut space, &mut path, at, &mut input, true).unwrap();
        assert_eq!(ids, [(12, 4), (0, 4), (4, 4)]);
        assert_eq!(input, [1]);
        assert_eq!(path.in_flight, MSS);
        assert_eq!(path.window, 13 * MSS);
        assert!(ack(&mut space, &mut path, at + ms(1), &[3, 0, 1, 0, 0, 1]).is_empty());
        assert_eq!(path.window, 13 * MSS);
        assert_eq!(path.latest, ms(80));
        assert_eq!(
            ack(&mut space, &mut path, at + ms(2), &[2, 0, 0, 0]),
            [(8, 4)]
        );
        assert_eq!(path.in_flight, 0);
        assert_eq!(space.deadline(&path), None);
    }

    #[test]
    fn malformed_ack_cannot_partially_apply_a_valid_first_range() {
        let now = Instant::now();
        let (mut space, mut path) = flight(4, now);
        for (mut input, ecn) in [
            (&[4, 0, 0, 0][..], false),      // unsent packet
            (&[3, 0, 0, 4], false),          // first range underflows
            (&[3, 0, 1, 0, 2, 0], false),    // gap underflows
            (&[3, 0, 1, 0, 0, 2], false),    // second range underflows
            (&[3, 0, 1, 0, 0, 0x40], false), // truncated range
            (&[3, 0, 0, 0, 0, 0], true),     // missing CE count
        ] {
            assert_eq!(ack_frame(&mut space, &mut path, now, &mut input, ecn), None);
            assert_eq!(space.largest_ack, None);
            assert_eq!(space.sent.len(), 4);
            assert_eq!(path.in_flight, 4 * MSS);
            assert_eq!(path.minimum, None);
        }
    }

    #[test]
    fn ack_spanning_the_packet_number_space_only_visits_in_flight_packets() {
        let now = Instant::now();
        let (mut space, mut path) = flight(1, now);
        let largest = (1 << 62) - 1;
        space.next = largest;
        space.queue.push_back(frame(4));
        send(&mut space, &mut path, now);
        let mut body = Vec::new();
        for n in [largest, 0, 0, largest] {
            put(n, &mut body);
        }
        assert_eq!(
            ack(&mut space, &mut path, now + ms(10), &body),
            [(0, 4), (4, 4)]
        );
        assert_eq!(path.in_flight, 0);
    }

    #[test]
    fn rtt_caps_reported_ack_delay_and_respects_the_observed_minimum() {
        let mut path = Path::default();
        assert_eq!(path.pto(), ms(999));
        path.sample(ms(80), 0);
        path.ack_max = ms(24);
        // A peer can report a delay larger than the RTT. The capped delay
        // gives a 112 ms adjusted sample and an updated 84 ms smoothed RTT.
        path.sample(ms(136), (1 << 62) - 1);
        assert_eq!(path.smoothed, ms(84));
        assert_eq!(path.variance, ms(37));
        assert_eq!(path.pto(), ms(256));
        // Subtracting even the capped delay would undercut the minimum.
        path.sample(ms(84), 3000);
        assert_eq!(path.smoothed, ms(84));
        assert_eq!(path.minimum, Some(ms(80)));
    }

    #[test]
    fn packet_threshold_requeues_in_order_and_cuts_window_once_per_epoch() {
        let now = Instant::now();
        let (mut space, mut path) = flight(5, now);
        assert_eq!(
            ack(&mut space, &mut path, now + ms(40), &[4, 0, 0, 0]),
            [(16, 4)]
        );
        assert_eq!(
            space.queue.iter().map(|f| f.single()).collect::<Vec<_>>(),
            [Some(0), Some(4)]
        );
        assert_eq!(path.in_flight, 2 * MSS);
        assert_eq!(path.window, 11 * MSS / 2);
        assert_eq!(path.threshold, path.window);
        assert_eq!(
            ack(&mut space, &mut path, now + ms(41), &[3, 0, 0, 0]),
            [(12, 4)]
        );
        assert_eq!(path.window, 11 * MSS / 2);
        space.recover(&mut path, now + ms(47));
        assert_eq!(path.in_flight, 0);
        assert_eq!(space.queue.len(), 3);
        assert_eq!(path.window, 11 * MSS / 2);
    }

    #[test]
    fn time_threshold_requires_a_higher_ack_and_retransmits_once() {
        let now = Instant::now();
        let (mut space, mut path) = flight(2, now);
        assert_eq!(
            ack(&mut space, &mut path, now + ms(80), &[1, 0, 0, 0]),
            [(4, 4)]
        );
        assert_eq!(space.deadline(&path), Some(now + ms(90)));
        space.recover(&mut path, now + ms(89));
        assert!(space.queue.is_empty());
        space.recover(&mut path, now + ms(90));
        space.recover(&mut path, now + ms(91));
        assert_eq!(space.queue.len(), 1);
        assert_eq!(space.queue[0].single(), Some(0));
        assert!(!space.probe_pending);
        assert_eq!(path.in_flight, 0);
        send(&mut space, &mut path, now + ms(92));
        assert_eq!(
            ack(&mut space, &mut path, now + ms(120), &[2, 0, 0, 0]),
            [(0, 4)]
        );
        assert_eq!(space.buffered(), 0);
    }

    #[test]
    fn pto_probes_beyond_cwnd_from_last_send_without_declaring_loss() {
        let now = Instant::now();
        let (mut space, mut path) = flight(9, now);
        space.queue.push_back(frame(36));
        let last = now + ms(50);
        send(&mut space, &mut path, last);
        assert!(!path.writable());
        let due = last + path.pto();
        assert_eq!(space.deadline(&path), Some(due));
        space.recover(&mut path, due - ms(50));
        assert!(!space.probe_pending);
        space.recover(&mut path, due);
        space.recover(&mut path, due + ms(1)); // blocked UDP send
        assert!(space.probe_pending);
        assert_eq!(space.deadline(&path), None);
        assert_eq!(space.queue.len(), 1);
        assert_eq!(space.queue[0].single(), Some(0));
        assert_eq!(path.in_flight, 10 * MSS);
        let sent = due + ms(2);
        send(&mut space, &mut path, sent);
        assert!(!space.probe_pending);
        assert_eq!(path.in_flight, 11 * MSS);
        assert_eq!(path.window, 10 * MSS);
        assert_eq!(path.recovery, None);
        assert_eq!(space.deadline(&path), Some(sent + path.pto() * 2));
        assert_eq!(
            ack(&mut space, &mut path, sent + ms(1), &[0, 0, 0, 0]),
            [(0, 4)]
        );
        assert_eq!(space.probes, 0);
        assert_eq!(path.in_flight, 10 * MSS);
        assert_eq!(space.deadline(&path), Some(sent + path.pto()));
    }

    #[test]
    fn ip_migration_requeues_outstanding_data_once_and_resets_only_path_state() {
        let now = Instant::now();
        let (mut space, mut path) = flight(3, now);
        path.ack_exp = 6;
        path.ack_max = ms(37);
        assert_eq!(
            ack(&mut space, &mut path, now + ms(20), &[0, 0, 0, 0]),
            [(0, 4)]
        );
        path.loss(now, now + ms(20));
        assert_eq!(path.measured_rtt(), ms(20));
        assert_ne!(path.window(), Path::default().window());
        assert!(space.fresh(7) && space.fresh(5));
        let history = space.acknowledgment();

        // PN 3 copies PN 1. The next probe borrows PN 2's payload but
        // UDP blocks after protection, so PN 4 must stay unused.
        let due = space.deadline(&path).unwrap();
        space.recover(&mut path, due);
        send(&mut space, &mut path, due);
        let blocked = space.deadline(&path).unwrap();
        space.recover(&mut path, blocked);
        space.next += 1;
        assert_eq!(space.probes, 1);
        assert!(matches!(
            space.generated_probe,
            Some(GeneratedProbe::Retransmit(2))
        ));
        space.queue.push_back(frame(12));
        let bytes = space.buffered();

        space.migrate(&mut path);
        assert_accounting(&space);
        assert_eq!(space.buffered(), bytes);
        assert!(space.sent.is_empty());
        assert_eq!(space.queue.len(), 3);
        assert_eq!(space.queue.pending_len(), 1);
        assert_eq!(space.queue.back().unwrap().single(), Some(12));
        assert!(!space.probe_pending && space.generated_probe.is_none());
        assert_eq!(space.probes, 0);
        assert_eq!(space.deadline(&path), None);
        assert_eq!((space.next, space.expected), (5, 8));
        assert_eq!(space.acknowledged, Some(0));
        assert_eq!(space.acknowledgment(), history);
        assert!(!space.fresh(5));
        let initial = Path::default();
        assert_eq!((path.ack_exp, path.ack_max), (6, ms(37)));
        assert_eq!(path.in_flight, 0);
        assert_eq!(path.window(), initial.window());
        assert_eq!(path.threshold, initial.threshold);
        assert_eq!(path.recovery, None);
        assert_eq!(path.measured_rtt(), Duration::ZERO);
        assert_eq!(path.pto(), initial.pto() + ms(37));

        for _ in 0..3 {
            send(&mut space, &mut path, blocked);
        }
        // A late ACK from the old address cannot deliver the new flight
        // or feed its congestion controller and RTT estimator.
        assert!(ack(&mut space, &mut path, blocked + ms(1), &[3, 0, 0, 2]).is_empty());
        assert_eq!(path.in_flight, 3 * MSS);
        assert_eq!(path.window(), initial.window());
        assert_eq!(path.measured_rtt(), Duration::ZERO);
        let mut delivered = ack(&mut space, &mut path, blocked + ms(8), &[7, 0, 0, 2]);
        delivered.sort_unstable();
        assert_eq!(delivered, [(4, 4), (8, 4), (12, 4)]);
        assert_eq!(path.measured_rtt(), ms(8));
        assert_eq!(path.in_flight, 0);
        assert_eq!(space.buffered(), 0);
    }

    #[test]
    fn repeated_probes_complete_a_stream_once_in_either_ack_order() {
        for original_first in [true, false] {
            let (mut space, mut path) = flight(1, Instant::now());
            let bytes = space.buffered();
            for _ in 0..2 {
                let due = space.deadline(&path).unwrap();
                space.recover(&mut path, due);
                send(&mut space, &mut path, due);
                assert_eq!(space.buffered(), bytes);
            }
            let now = space.sent[&2].at + ms(1);
            if original_first {
                assert_eq!(ack(&mut space, &mut path, now, &[0, 0, 0, 0]), [(0, 4)]);
                assert!(ack(&mut space, &mut path, now, &[2, 0, 0, 1]).is_empty());
            } else {
                assert_eq!(ack(&mut space, &mut path, now, &[2, 0, 0, 0]), [(0, 4)]);
                assert!(ack(&mut space, &mut path, now, &[1, 0, 0, 1]).is_empty());
            }
            assert_eq!(path.in_flight, 0);
            assert_eq!(space.buffered(), 0);
            assert!(space.queue.is_empty());
        }
    }

    #[test]
    fn ack_cancels_only_generated_probes_and_preserves_new_data() {
        for has_data in [true, false] {
            let (mut space, mut path) = flight(1, Instant::now());
            let due = space.deadline(&path).unwrap();
            if has_data {
                space.queue.push_back(frame(4));
            }
            space.recover(&mut path, due);
            assert!(space.probe_pending);
            assert_eq!(space.queue.len(), 1);
            assert_eq!(space.queue[0].single(), Some(if has_data { 4 } else { 0 }));
            assert_eq!(ack(&mut space, &mut path, due, &[0, 0, 0, 0]), [(0, 4)]);
            assert!(!space.probe_pending);
            assert_eq!(space.queue.len(), usize::from(has_data));
        }
    }

    #[test]
    fn cancellation_releases_data_but_retains_flight_accounting_and_ping_probe() {
        let (mut space, mut path) = flight(1, Instant::now());
        let due = space.deadline(&path).unwrap();
        space.recover(&mut path, due);
        space.queue.push_back(frame(0));
        space.queue.push_back(frame(4));
        space.cancel(0);
        assert!(!space.probe_pending);
        assert_eq!(space.queue.len(), 1);
        assert_eq!(space.queue[0].single(), Some(4));
        space.cancel(4);
        assert_eq!(space.buffered(), 0);
        assert_eq!(path.in_flight, MSS);
        space.recover(&mut path, due);
        assert_eq!(space.queue[0].data, [1]);
        send(&mut space, &mut path, due);
        assert!(ack(&mut space, &mut path, due + ms(1), &[1, 0, 0, 0]).is_empty());
        assert_eq!(path.in_flight, 0);
        assert!(space.queue.is_empty());
    }

    #[test]
    fn cancelled_stream_never_completes_via_an_old_or_copied_packet() {
        let (mut space, mut path) = flight(1, Instant::now());
        let due = space.deadline(&path).unwrap();
        space.recover(&mut path, due);
        send(&mut space, &mut path, due);
        space.cancel(0);
        assert_eq!(path.in_flight, 2 * MSS);
        assert_eq!(space.buffered(), 0);
        assert!(ack(&mut space, &mut path, due, &[0, 0, 0, 0]).is_empty());
        assert!(ack(&mut space, &mut path, due, &[1, 0, 0, 0]).is_empty());
        assert_eq!(path.in_flight, 0);
    }

    #[test]
    fn discarding_keys_clears_only_the_corresponding_space() {
        let now = Instant::now();
        let (mut initial, mut path) = flight(2, now);
        let mut handshake = Space::default();
        handshake.queue.push_back(vec![6, 0, 0].into());
        send(&mut handshake, &mut path, now);
        assert!(initial.fresh(9));
        let due = initial.deadline(&path).unwrap();
        initial.recover(&mut path, due);
        assert!(initial.probe_pending);
        initial.discard(&mut path);
        initial.discard(&mut path);
        assert_eq!(initial.deadline(&path), None);
        assert_eq!(initial.buffered(), 0);
        assert_eq!((initial.next, initial.expected), (0, 0));
        assert!(!initial.probe_pending);
        assert!(initial.acknowledgment().is_empty());
        assert_eq!(path.in_flight, MSS);
        assert_eq!(path.window, 10 * MSS);
        assert_eq!(handshake.deadline(&path), Some(due));
    }
}
