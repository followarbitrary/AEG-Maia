//! RFC 9000 §§5.1 and 9.5. The original server CID remains an internal
//! connection key even when the peer has retired it on the wire.
use super::Cid;
use super::packet::{put, varint};
use super::recovery::Queue;
use rustls::crypto::SecureRandom;
use std::collections::HashMap;

const INTERNAL: u64 = 1;
const ENCODING: u64 = 7;
const LIMIT: u64 = 9;
const PROTOCOL: u64 = 10;
pub(super) const PEER_LIMIT: usize = 4;

// Two live IDs (including the initial SCID) fit even a peer's default
// active_connection_id_limit. A batch released after validation can
// contain independent retirements for both slots.
pub(super) struct Local {
    primary: Cid,
    labelled: bool,
    issued: [(u64, Cid); 2],
    next: u64,
    announced: u64,
    replace: [bool; 2],
}

impl Local {
    pub(super) fn new(primary: Cid, labelled: bool) -> Self {
        Self {
            primary,
            labelled,
            issued: [(0, primary); 2],
            next: 1,
            announced: 0,
            replace: [false, true],
        }
    }

    pub(super) fn accepts(&self, dcid: &[u8]) -> bool {
        self.issued
            .iter()
            .enumerate()
            .any(|(i, (seq, id))| !self.replace[i] && *seq <= self.announced && id == dcid)
    }

    // First transmissions are queued in ascending order. A blocked UDP
    // send cannot make a new ID eligible for use or retirement (§19.16).
    pub(super) fn sent(&mut self, frame: &[u8]) {
        if let Some(mut fields) = frame.strip_prefix(&[0x18]) {
            let seq = varint(&mut fields).expect("locally encoded NEW_CONNECTION_ID");
            self.announced = self.announced.max(seq);
        }
    }

    pub(super) fn retire(&mut self, seq: u64, dcid: &[u8]) -> Result<(), u64> {
        if seq > self.announced {
            return Err(PROTOCOL);
        }
        if let Some(index) = self.issued.iter().position(|(n, _)| *n == seq) {
            if self.issued[index].1 == dcid {
                return Err(PROTOCOL);
            }
            self.replace[index] = true;
        }
        Ok(())
    }

    pub(super) fn sync(
        &mut self,
        aliases: &mut HashMap<Cid, Cid>,
        random: &dyn SecureRandom,
        queue: &mut Queue,
    ) -> Result<(), u64> {
        for index in 0..self.issued.len() {
            if !self.replace[index] {
                continue;
            }
            let mut bytes = [0; 32];
            random.fill(&mut bytes).map_err(|_| INTERNAL)?;
            // Only the worker routing label can be shared across paths.
            // An endpoint without a relay must have a fresh suffix too.
            let mut id: Cid = bytes[..16].try_into().unwrap();
            if self.labelled {
                id[8..].copy_from_slice(&self.primary[8..]);
            }
            if id == self.primary || aliases.contains_key(&id) || self.next >= 1 << 62 {
                return Err(INTERNAL);
            }
            let old = self.issued[index].1;
            if old != self.primary {
                aliases.remove(&old);
            }
            aliases.insert(id, self.primary);
            self.issued[index] = (self.next, id);
            self.replace[index] = false;

            let mut frame = Vec::with_capacity(43);
            frame.push(0x18);
            put(self.next, &mut frame);
            frame.extend([0, id.len() as u8]); // Retire Prior To, Length
            frame.extend(id);
            frame.extend_from_slice(&bytes[16..]);
            queue.push_back(frame.into());
            self.next += 1;
        }
        Ok(())
    }

    pub(super) fn remove(&self, aliases: &mut HashMap<Cid, Cid>) {
        // Keep the primary reserved until teardown, including after its
        // retirement on the wire. Server::connections still uses that key.
        aliases.remove(&self.primary);
        for (_, id) in &self.issued {
            if *id != self.primary {
                aliases.remove(id);
            }
        }
    }
}

struct Identity {
    seq: u64,
    id: Vec<u8>,
    token: Option<[u8; 16]>,
}

pub(super) struct Peer {
    // The old path can temporarily lack a usable destination if the peer
    // retires its CID during validation. Never use a candidate's ID there.
    live: Vec<Identity>,
    has_active: bool,
    probing: bool,
    reserved: Option<u64>,
    retired: Retired,
}

// A later sequence may be consumed before a lower one is even received.
// Keep disjoint retired runs so those holes remain available for reordering.
#[derive(Default)]
struct Retired {
    runs: Vec<(u64, u64)>,
    retire_prior_to: u64,
}

impl Retired {
    fn contains(&self, seq: u64) -> bool {
        self.runs.iter().any(|&(lo, hi)| (lo..=hi).contains(&seq))
    }

    fn retire(&mut self, seq: u64, queue: &mut Queue) {
        let mut run = (seq, seq);
        self.runs.retain(|&(lo, hi)| {
            if hi + 1 == seq {
                run.0 = lo;
            } else if seq + 1 == lo {
                run.1 = hi;
            } else {
                return true;
            }
            false
        });
        self.runs.push(run);
        // Each gap above Retire Prior To represents at least one ID the
        // peer must still count against our limit. Bound sparse input too.
        if self.runs.len() > PEER_LIMIT + 1 {
            let oldest = self
                .runs
                .iter()
                .enumerate()
                .min_by_key(|(_, r)| r.0)
                .unwrap()
                .0;
            self.retire_prior_to = self
                .retire_prior_to
                .max(self.runs.swap_remove(oldest).1 + 1);
        }
        let mut frame = vec![0x19];
        put(seq, &mut frame);
        queue.push_back(frame.into());
    }
}

impl Peer {
    pub(super) fn new(scid: &[u8]) -> Self {
        Self {
            live: vec![Identity {
                seq: 0,
                id: scid.to_vec(),
                token: None,
            }],
            has_active: true,
            probing: false,
            reserved: None,
            retired: Retired::default(),
        }
    }

    pub(super) fn active(&self) -> Option<&[u8]> {
        self.has_active.then(|| self.live[0].id.as_slice())
    }

    pub(super) fn reserve_probe(&mut self) {
        self.probing = true;
    }

    pub(super) fn can_probe(&self) -> bool {
        self.probe().is_some()
    }

    pub(super) fn probe(&self) -> Option<&[u8]> {
        // Zero-length peer IDs cannot be replaced (RFC 9000 §5.1.1).
        if self.active() == Some(&[]) {
            return Some(&[]);
        }
        Some(&self.live.get(usize::from(self.has_active))?.id)
    }

    pub(super) fn probe_sent(&mut self) {
        // A blocked or failed UDP send has not consumed a connection ID.
        self.probing = true;
        self.reserved = self.live.get(usize::from(self.has_active)).map(|id| id.seq);
    }

    pub(super) fn finish_probe(&mut self, success: bool, queue: &mut Queue) {
        if !std::mem::take(&mut self.probing) {
            return;
        }
        let reserved = self.reserved.take();
        let spare = usize::from(self.has_active);
        // The validating packet can itself retire the reserved CID. Use
        // its replacement on success, leave an unused replacement on failure.
        if self.live.get(spare).is_some_and(|id| {
            if success {
                self.has_active
            } else {
                Some(id.seq) == reserved
            }
        }) {
            let old = self.live.remove(if success { 0 } else { spare });
            self.retired.retire(old.seq, queue);
        }
        self.has_active = !self.live.is_empty();
    }

    pub(super) fn receive(&mut self, input: &mut &[u8], queue: &mut Queue) -> Result<(), u64> {
        let seq = varint(input).ok_or(ENCODING)?;
        let prior = varint(input).ok_or(ENCODING)?;
        let (&length, rest) = input.split_first().ok_or(ENCODING)?;
        if !(1..=20).contains(&length) || prior > seq {
            return Err(ENCODING);
        }
        let (id, rest) = rest.split_at_checked(length.into()).ok_or(ENCODING)?;
        let (token, rest) = rest.split_first_chunk::<16>().ok_or(ENCODING)?;
        *input = rest;
        if self.active() == Some(&[]) {
            return Err(PROTOCOL);
        }
        let mut known = false;
        for entry in &mut self.live {
            if entry.seq == seq {
                if entry.id != id || entry.token.is_some_and(|t| t != *token) {
                    return Err(PROTOCOL);
                }
                entry.token = Some(*token);
                known = true;
            } else if entry.id == id {
                return Err(PROTOCOL);
            }
        }
        // Apply Retire Prior To before enforcing the negotiated limit.
        self.has_active &= self.live.first().is_some_and(|id| id.seq >= prior);
        self.live.retain(|entry| {
            if entry.seq < prior {
                self.retired.retire(entry.seq, queue);
                return false;
            }
            true
        });
        self.retired.retire_prior_to = self.retired.retire_prior_to.max(prior);
        if !known && !self.retired.contains(seq) {
            if seq < self.retired.retire_prior_to {
                self.retired.retire(seq, queue);
            } else {
                if self.live.len() >= PEER_LIMIT {
                    return Err(LIMIT);
                }
                self.live.push(Identity {
                    seq,
                    id: id.to_vec(),
                    token: Some(*token),
                });
            }
        }

        // The active destination may have been retired while our
        // challenge was in flight. Preserve a still-valid reservation.
        if !self.has_active {
            if self.probing && self.live.len() > 1 {
                self.live.swap(0, 1);
            }
            self.has_active = self.live.len() > usize::from(self.probing);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read_id(queue: &mut Queue, seq: u8) -> Cid {
        let frame = queue.pop_front().unwrap().data;
        assert_eq!(&frame[..4], &[0x18, seq, 0, 16]);
        assert_eq!(frame.len(), 36);
        frame[4..20].try_into().unwrap()
    }

    #[test]
    fn unlabelled_ids_use_fresh_suffixes_without_overwriting_other_routes() {
        #[derive(Debug)]
        struct Fixed;
        impl SecureRandom for Fixed {
            fn fill(&self, bytes: &mut [u8]) -> Result<(), rustls::crypto::GetRandomFailed> {
                bytes.fill(42);
                Ok(())
            }
        }
        let mut local = Local::new([1; 16], false);
        let mut aliases = HashMap::from([([42; 16], [2; 16])]);
        let mut queue = Queue::default();
        assert_eq!(local.sync(&mut aliases, &Fixed, &mut queue), Err(INTERNAL));
        assert_eq!(aliases.remove(&[42; 16]), Some([2; 16]));
        assert!(queue.is_empty());
        local.sync(&mut aliases, &Fixed, &mut queue).unwrap();
        assert_eq!(read_id(&mut queue, 1), [42; 16]);
    }

    #[test]
    fn a_queued_server_id_cannot_be_retired_or_used_before_the_first_send() {
        let primary = [12; 16];
        let mut local = Local::new(primary, false);
        let mut aliases = HashMap::from([(primary, primary)]);
        #[allow(deprecated)]
        let random = rustls::crypto::ring::default_provider().secure_random;
        let mut queue = Queue::default();
        local.sync(&mut aliases, random, &mut queue).unwrap();
        let first = queue.front().unwrap().data.clone();
        let one = read_id(&mut queue, 1);
        assert_eq!(local.retire(1, &primary), Err(PROTOCOL));
        assert!(!local.accepts(&one));
        local.sent(&first);
        assert!(local.accepts(&one));
        local.retire(1, &primary).unwrap();
        local.sync(&mut aliases, random, &mut queue).unwrap();
        local.sent(&queue.front().unwrap().data);
        let two = read_id(&mut queue, 2);
        local.sent(&first); // late retransmission from recovery
        assert!(!local.accepts(&one));
        assert!(local.accepts(&two));
        local.retire(2, &primary).unwrap();
    }

    #[test]
    fn issue_route_retire_and_replace_even_after_primary_retirement() {
        let primary = [12; 16];
        let mut local = Local::new(primary, true);
        let mut aliases = HashMap::from([(primary, primary)]);
        #[allow(deprecated)]
        let random = rustls::crypto::ring::default_provider().secure_random;
        let mut queue = Queue::default();
        assert!(local.accepts(&primary));
        assert!(!local.accepts(&[0; 16]));
        local.sync(&mut aliases, random, &mut queue).unwrap();
        local.sync(&mut aliases, random, &mut queue).unwrap();
        local.sent(&queue.front().unwrap().data);
        let one = read_id(&mut queue, 1);
        assert_eq!(one[8..], primary[8..]);
        assert_eq!(aliases[&one], primary);
        assert!(local.accepts(&one));
        assert!(queue.is_empty());
        assert_eq!(local.retire(2, &primary), Err(10));
        assert_eq!(local.retire(1, &one), Err(10));
        local.retire(0, &one).unwrap();
        local.sync(&mut aliases, random, &mut queue).unwrap();
        local.sent(&queue.front().unwrap().data);
        let two = read_id(&mut queue, 2);
        assert_eq!(aliases.len(), 3);
        assert_eq!(aliases[&two], primary);
        assert!(!local.accepts(&primary));
        local.retire(0, &one).unwrap();
        local.retire(1, &two).unwrap();
        local.sync(&mut aliases, random, &mut queue).unwrap();
        local.sent(&queue.front().unwrap().data);
        let three = read_id(&mut queue, 3);
        assert!(!aliases.contains_key(&one));
        assert_eq!(aliases[&three], primary);
        assert!(local.accepts(&two) && local.accepts(&three));
        local.remove(&mut aliases);
        assert!(aliases.is_empty());
    }

    fn supply(peer: &mut Peer, queue: &mut Queue, seq: u8, retire: u8, id: u8) -> Result<(), u64> {
        let mut frame = vec![seq, retire, 1, id];
        frame.extend([id; 16]);
        frame.push(1); // PING must remain available to the caller
        let mut input = frame.as_slice();
        let result = peer.receive(&mut input, queue);
        if result.is_ok() {
            assert_eq!(input, &[1]);
        }
        result
    }

    #[test]
    fn an_unused_lower_sequence_can_replace_the_active_id_after_a_failed_probe() {
        let mut peer = Peer::new(&[0]);
        let mut queue = Queue::default();
        supply(&mut peer, &mut queue, 2, 0, 2).unwrap();
        assert_eq!(peer.probe(), Some(&[2][..]));
        peer.probe_sent();
        peer.finish_probe(false, &mut queue);
        assert_eq!(queue.pop_front().unwrap().data, [0x19, 2]);
        // The earlier update was delayed. It retires the initial ID and
        // supplies a perfectly usable destination for the original path.
        supply(&mut peer, &mut queue, 1, 1, 1).unwrap();
        assert_eq!(peer.active(), Some(&[1][..]));
        assert_eq!(queue.pop_front().unwrap().data, [0x19, 0]);
        supply(&mut peer, &mut queue, 2, 0, 2).unwrap();
        assert_eq!(peer.probe(), None);
        assert!(queue.is_empty());
    }

    #[test]
    fn delayed_ids_below_the_floor_fill_holes_once_without_unbounded_history() {
        let mut peer = Peer::new(&[0]);
        let mut queue = Queue::default();
        for seq in (2..=60).step_by(2) {
            supply(&mut peer, &mut queue, seq, seq, seq).unwrap();
            assert!(peer.retired.runs.len() <= PEER_LIMIT + 1);
        }
        let pending = queue.len();
        for seq in [59, 59, 58, 59, 57, 57] {
            supply(&mut peer, &mut queue, seq, 0, seq).unwrap();
        }
        assert_eq!(queue.len(), pending + 2);
        assert_eq!(queue[pending].data, [0x19, 59]);
        assert_eq!(queue[pending + 1].data, [0x19, 57]);
        assert_eq!(peer.active(), Some(&[60][..]));
        assert_eq!(peer.probe(), None);
    }

    #[test]
    fn sole_reserved_id_can_complete_validation_after_retiring_the_primary() {
        let mut peer = Peer::new(&[0]);
        let mut queue = Queue::default();
        supply(&mut peer, &mut queue, 1, 0, 1).unwrap();
        assert_eq!(peer.probe(), Some(&[1][..]));
        peer.probe_sent();
        supply(&mut peer, &mut queue, 1, 1, 1).unwrap();
        assert_eq!(peer.active(), None);
        assert!(peer.can_probe());
        assert_eq!(peer.probe(), Some(&[1][..]));
        peer.finish_probe(true, &mut queue);
        assert_eq!(peer.active(), Some(&[1][..]));
        assert_eq!(queue.pop_front().unwrap().data, [0x19, 0]);
        assert!(queue.is_empty());
    }

    #[test]
    fn failed_validation_only_retires_an_id_that_was_sent_on_the_candidate() {
        for sent in [false, true] {
            let mut peer = Peer::new(&[0]);
            let mut queue = Queue::default();
            peer.reserve_probe();
            supply(&mut peer, &mut queue, 1, 1, 1).unwrap();
            assert_eq!(queue.pop_front().unwrap().data, [0x19, 0]);
            assert_eq!(peer.active(), None);
            assert_eq!(peer.probe(), Some(&[1][..]));
            if sent {
                peer.probe_sent();
            }
            peer.finish_probe(false, &mut queue);
            if sent {
                assert_eq!(peer.active(), None);
                assert_eq!(queue.pop_front().unwrap().data, [0x19, 1]);
                supply(&mut peer, &mut queue, 1, 1, 1).unwrap();
                assert_eq!(peer.active(), None);
                supply(&mut peer, &mut queue, 2, 0, 2).unwrap();
                assert_eq!(peer.active(), Some(&[2][..]));
            } else {
                assert_eq!(peer.active(), Some(&[1][..]));
            }
            assert_eq!(peer.probe(), None);
            assert!(queue.is_empty());
        }
    }

    #[test]
    fn probe_retries_keep_one_spare_and_retire_only_the_abandoned_path() {
        let mut peer = Peer::new(&[7]);
        let mut queue = Queue::default();
        assert!(!peer.can_probe());
        assert_eq!(peer.probe(), None);
        assert_eq!(peer.active(), Some(&[7][..]));
        supply(&mut peer, &mut queue, 1, 0, 8).unwrap();
        supply(&mut peer, &mut queue, 2, 0, 9).unwrap();
        assert!(peer.can_probe());
        assert_eq!(peer.probe(), Some(&[8][..]));
        peer.probe_sent();
        assert_eq!(peer.probe(), Some(&[8][..]));
        assert_eq!(peer.active(), Some(&[7][..]));
        peer.finish_probe(false, &mut queue);
        assert_eq!(queue.pop_front().unwrap().data, [0x19, 1]);
        supply(&mut peer, &mut queue, 1, 0, 8).unwrap(); // never reuse a retired ID
        assert_eq!(peer.probe(), Some(&[9][..]));
        peer.probe_sent();
        peer.finish_probe(true, &mut queue);
        assert_eq!(queue.pop_front().unwrap().data, [0x19, 0]);
        assert_eq!(peer.active(), Some(&[9][..]));
        assert_eq!(peer.probe(), None);
    }

    #[test]
    fn retirement_precedes_limit_and_handles_reordering_during_a_probe() {
        let mut peer = Peer::new(&[0]);
        let mut queue = Queue::default();
        for seq in 1..4 {
            supply(&mut peer, &mut queue, seq, 0, seq).unwrap();
        }
        supply(&mut peer, &mut queue, 2, 0, 2).unwrap();
        assert_eq!(peer.probe(), Some(&[1][..]));
        peer.probe_sent();
        supply(&mut peer, &mut queue, 4, 1, 4).unwrap();
        assert_eq!(queue.pop_front().unwrap().data, [0x19, 0]);
        assert_eq!(peer.probe(), Some(&[1][..]));
        assert_eq!(peer.active(), Some(&[2][..]));
        supply(&mut peer, &mut queue, 6, 6, 6).unwrap();
        assert_eq!(queue.len(), 4);
        assert_eq!(peer.active(), None);
        assert_eq!(peer.probe(), Some(&[6][..]));
        supply(&mut peer, &mut queue, 5, 0, 5).unwrap();
        assert_eq!(queue.back().unwrap().data, [0x19, 5]);
        peer.finish_probe(true, &mut queue);
        assert_eq!(peer.active(), Some(&[6][..]));
        assert_eq!(peer.probe(), None);
    }

    #[test]
    fn retiring_a_probe_in_the_validation_packet_still_rotates_the_active_id() {
        let mut peer = Peer::new(&[0]);
        let mut queue = Queue::default();
        supply(&mut peer, &mut queue, 2, 0, 2).unwrap();
        supply(&mut peer, &mut queue, 1, 0, 1).unwrap();
        assert_eq!(peer.probe(), Some(&[2][..]));
        peer.probe_sent();
        peer.finish_probe(true, &mut queue);
        assert_eq!(peer.probe(), Some(&[1][..]));
        peer.probe_sent();
        supply(&mut peer, &mut queue, 3, 2, 3).unwrap();
        peer.finish_probe(true, &mut queue);
        assert_eq!(peer.active(), Some(&[3][..]));
        assert_eq!(queue.back().unwrap().data, [0x19, 2]);
    }

    #[test]
    fn reject_malformed_inconsistent_and_excess_peer_ids() {
        let mut queue = Queue::default();
        let mut empty = Peer::new(&[]);
        assert_eq!(empty.probe(), Some(&[][..]));
        assert_eq!(supply(&mut empty, &mut queue, 1, 0, 1), Err(10));
        let mut peer = Peer::new(&[0]);
        for mut bytes in [&[1, 0, 0][..], &[1, 0, 21], &[1, 0, 1, 1], &[]] {
            assert_eq!(peer.receive(&mut bytes, &mut queue), Err(7));
        }
        assert_eq!(supply(&mut peer, &mut queue, 1, 2, 1), Err(7));
        for seq in 1..4 {
            supply(&mut peer, &mut queue, seq, 0, seq).unwrap();
        }
        assert_eq!(supply(&mut peer, &mut queue, 1, 0, 4), Err(10));
        assert_eq!(supply(&mut peer, &mut queue, 4, 0, 2), Err(10));
        assert_eq!(supply(&mut peer, &mut queue, 4, 0, 4), Err(9));
    }
}
