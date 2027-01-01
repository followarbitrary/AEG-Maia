//! Client-initiated path validation (RFC 9000 §§8.2, 9). Only an
//! authenticated 1-RTT packet can create a candidate. Retain at most one
//! alternate path, without allocating probe state on ordinary connections.
use super::*;
use crate::net::quic::retry_datagram;

mod inspect;
const MAX_DEFERRED: usize = 8;
const MAX_RESPONSES: usize = 8;
const ATTEMPTS: usize = 3;
const MIN_DATAGRAM: usize = 1200;
type Token = [u8; 8];

pub(super) fn probing(kind: u8) -> bool {
    matches!(kind, 0 | 0x18 | 0x1a | 0x1b)
}

struct Deferred {
    pn: u64,
    dcid: Cid,
    ack_eliciting: bool,
    bytes: Box<[u8]>,
}

enum ProbeSend {
    Sent(Token, usize),
    Blocked,
    Failed,
}

struct Validation {
    // Earlier tokens remain valid across a lost or reordered response.
    challenges: [(Token, bool); ATTEMPTS],
    sent: usize,
    validated: bool,
    mtu: bool,
    retry: Instant,
    expires: Instant,
}

impl Validation {
    fn new(now: Instant, interval: Duration) -> Self {
        Self {
            challenges: Default::default(),
            sent: 0,
            validated: false,
            mtu: false,
            retry: now,
            expires: now + interval * ATTEMPTS as u32,
        }
    }

    fn accept(&mut self, token: &[u8], now: Instant) {
        if now < self.expires {
            for (data, padded) in &self.challenges[..self.sent] {
                if data == token {
                    self.validated = true;
                    self.mtu |= padded;
                }
            }
        }
    }

    fn due(&self, now: Instant) -> bool {
        !self.validated && self.sent < ATTEMPTS && now >= self.retry
    }

    fn record(&mut self, token: Token, size: usize, retry: Instant) {
        self.challenges[self.sent] = (token, size >= MIN_DATAGRAM);
        self.sent += 1;
        self.retry = retry;
    }

    fn deadline(&self, now: Instant) -> Instant {
        if !self.validated && self.sent < ATTEMPTS && now < self.retry {
            self.retry.min(self.expires)
        } else {
            self.expires
        }
    }
}

struct Candidate {
    route: Route,
    rotate: bool,
    credit: usize,
    validation: Validation,
    responses: Vec<Token>,
    latest: Option<(u64, Cid)>,
    deferred: Vec<Deferred>,
}

// A path can be promoted during the same receive batch as a challenge
// on the previous path. Its reply must still use the original destination.
struct Previous {
    route: Route,
    peer: Vec<u8>,
    challenge: bool,
    responses: Vec<Token>,
}

pub(super) struct Migration {
    dcid: Cid,
    latest: Option<u64>,
    candidate: Option<Box<Candidate>>,
    previous: Option<Box<Previous>>,
    responses: Vec<Token>,
    mtu: Option<Box<Validation>>,
}

impl Migration {
    pub(super) fn new(dcid: Cid) -> Self {
        Self {
            dcid,
            latest: None,
            candidate: None,
            previous: None,
            responses: vec![],
            mtu: None,
        }
    }

    pub(super) fn buffered(&self) -> usize {
        self.candidate.as_ref().map_or(0, |c| {
            size_of::<Candidate>()
                + c.deferred.capacity() * size_of::<Deferred>()
                + c.deferred.iter().map(|p| p.bytes.len()).sum::<usize>()
                + c.responses.capacity() * size_of::<Token>()
        }) + self.responses.capacity() * size_of::<Token>()
            + self.previous.as_ref().map_or(0, |p| {
                size_of::<Previous>()
                    + p.peer.capacity()
                    + p.responses.capacity() * size_of::<Token>()
            })
            + self.mtu.as_ref().map_or(0, |_| size_of::<Validation>())
    }

    pub(super) fn pending(&self) -> bool {
        self.candidate.is_some()
            || !self.responses.is_empty()
            || self.previous.is_some()
            || self.mtu.is_some()
    }

    pub(super) fn switching(&self) -> bool {
        self.candidate.as_ref().is_some_and(|c| c.latest.is_some())
    }

    pub(super) fn respond(&mut self, token: &[u8]) {
        if self.responses.len() < MAX_RESPONSES {
            self.responses.push(token.try_into().unwrap());
        }
    }

    pub(super) fn validate(&mut self, token: &[u8], now: Instant) {
        // A response can return on any path. Validate the address to
        // which the challenge was actually sent (RFC 9000 §8.2.3).
        if let Some(c) = &mut self.candidate {
            c.validation.accept(token, now);
        }
        if let Some(check) = &mut self.mtu {
            check.accept(token, now);
        }
    }
}

impl<A: Application> Connection<A> {
    pub(in crate::net::quic) fn receive_on(
        &mut self,
        route: Route,
        header: &Header<'_>,
        packet: (u64, &[u8]),
        credit: usize,
        service: &Service<A>,
        now: Instant,
    ) {
        let dcid = if header.level == Level::Application {
            // Short header parsing already enforced the fixed CID length.
            header.dcid.try_into().unwrap()
        } else {
            self.local
        };
        self.expire_paths(now);
        if route == self.route {
            self.receive(header.level, dcid, packet, credit, service, now);
        } else if !self.gone && self.closing.is_none() {
            if let Err(code) = self.probe_packet(route, dcid, packet, credit, now) {
                self.closing = Some(code.into());
            }
            self.check_budget();
        }
        if self.migration.candidate.as_ref().is_some_and(|c| {
            c.latest.is_some() && c.validation.validated && (!c.rotate || self.peer.can_probe())
        }) && self.closing.is_none()
            && !self.gone
        {
            self.promote(service, now);
        }
    }

    pub(super) fn active_packet(&mut self, pn: u64, dcid: Cid) {
        if self.migration.latest.is_some_and(|n| n >= pn) {
            return;
        }
        self.migration.latest = Some(pn);
        self.migration.dcid = dcid;
        if self
            .migration
            .candidate
            .as_ref()
            .and_then(|c| c.latest)
            .is_some_and(|(n, _)| pn > n)
        {
            self.abandon();
        }
    }

    fn interval(&self) -> Duration {
        self.path.pto().max(Path::default().pto())
    }

    fn expire_paths(&mut self, now: Instant) {
        if self
            .migration
            .candidate
            .as_ref()
            .is_some_and(|c| now >= c.validation.expires)
        {
            self.abandon();
        }
        if self
            .migration
            .mtu
            .as_ref()
            .is_some_and(|v| v.validated || now >= v.expires)
        {
            self.migration.mtu = None;
        }
    }

    fn abandon(&mut self) {
        if let Some(c) = self.migration.candidate.take() {
            self.remember_attempt(&c);
        }
        self.peer.finish_probe(false, &mut self.spaces[2].queue);
    }

    fn remember_attempt(&mut self, c: &Candidate) {
        // A timeout or admission refusal does not make an older packet
        // the highest-numbered non-probing packet (RFC 9000 §9.3).
        self.migration.latest = self.migration.latest.max(c.latest.map(|(pn, _)| pn));
        if self
            .migration
            .previous
            .as_ref()
            .is_some_and(|p| p.route == self.route)
        {
            self.migration.previous = None;
        }
    }

    fn probe_packet(
        &mut self,
        route: Route,
        dcid: Cid,
        (pn, payload): (u64, &[u8]),
        credit: usize,
        now: Instant,
    ) -> Result<(), u64> {
        let current = self.migration.candidate.as_deref();
        if self.spaces[2].seen(pn) || current.is_some_and(|c| c.deferred.iter().any(|p| p.pn == pn))
        {
            return Ok(());
        }
        let info = inspect::packet(payload, &mut self.migration, now)?;
        if info.close {
            self.gone = true;
            return Ok(());
        }
        let current = self.migration.candidate.as_deref();
        // A reordered packet is not a request to move back, but a
        // PATH_CHALLENGE coalesced with its data still needs a response.
        let wants_move = info.non_probing && self.migration.latest.is_none_or(|n| pn > n);
        if info.non_probing && !wants_move && info.challenges.is_empty() {
            return Ok(());
        }
        if current.is_none_or(|c| c.route != route) {
            if !info.non_probing && info.challenges.is_empty() {
                // An unsolicited or late response never starts another probe.
                let space = &mut self.spaces[2];
                if space.fresh(pn) {
                    info.apply_ids(&mut self.peer, space, payload)?;
                    space.ack |= info.ack_eliciting;
                }
                return Ok(());
            }
            if current.is_some_and(|c| !wants_move || c.latest.is_some_and(|(n, _)| pn <= n)) {
                return Ok(());
            }
            if current.is_some() {
                self.abandon();
            }
            self.migration.candidate = Some(Box::new(Candidate {
                route,
                rotate: dcid != self.migration.dcid,
                credit: 0,
                validation: Validation::new(now, self.interval()),
                responses: vec![],
                latest: None,
                deferred: vec![],
            }));
            if dcid != self.migration.dcid {
                self.peer.reserve_probe();
            }
        }
        let c = self.migration.candidate.as_mut().unwrap();
        let space = &mut self.spaces[2];
        if info.non_probing {
            if wants_move && c.latest.is_none() {
                // Elicit a fresh packet on the previously active path as well.
                self.migration.previous = self.peer.active().map(|id| {
                    Box::new(Previous {
                        route: self.route,
                        peer: id.to_vec(),
                        challenge: true,
                        responses: vec![],
                    })
                });
            }
            let newest = wants_move && c.latest.is_none_or(|(n, _)| pn > n);
            if newest {
                c.latest = Some((pn, dcid));
            }
            // Keep servicing path controls even after filling the buffer.
            // Discarded data stays outside ACK history for retransmission.
            // Only newly advancing packets can earn credit at this point.
            if c.deferred.len() < MAX_DEFERRED {
                c.deferred.push(Deferred {
                    pn,
                    dcid,
                    ack_eliciting: info.ack_eliciting,
                    bytes: info.deferred(payload),
                });
            } else if !newest {
                return Ok(());
            }
        } else if space.fresh(pn) {
            space.ack |= info.ack_eliciting;
        }
        info.apply_ids(&mut self.peer, space, payload)?;
        // Authenticated activity restarts the idle timer even while the
        // HTTP request must wait for path validation (RFC 9000 §10.1).
        self.activity = now;
        self.sent_since_receive = false;
        c.credit = c.credit.saturating_add(credit.saturating_mul(3));
        c.responses.extend(
            info.challenges
                .into_iter()
                .take(MAX_RESPONSES - c.responses.len()),
        );
        Ok(())
    }

    fn promote(&mut self, service: &Service<A>, now: Instant) {
        let mut c = self.migration.candidate.take().unwrap();
        if !service.app.migrate(&mut self.lease, c.route.peer) {
            self.remember_attempt(&c);
            self.peer.finish_probe(false, &mut self.spaces[2].queue);
            return;
        }
        if self.migration.previous.is_some() || !self.migration.responses.is_empty() {
            // A NEW_CONNECTION_ID in the validation flight may have
            // retired the old destination before its challenge was sent.
            let challenge = self.migration.previous.is_some();
            self.migration.previous = self.peer.active().map(|id| {
                Box::new(Previous {
                    route: self.route,
                    peer: id.to_vec(),
                    challenge,
                    responses: std::mem::take(&mut self.migration.responses),
                })
            });
        }
        self.peer.finish_probe(true, &mut self.spaces[2].queue);
        if self.route.peer.ip() != c.route.peer.ip() {
            self.spaces[2].migrate(&mut self.path);
        }
        self.route = c.route;
        // Reordered 0-RTT belongs only to the original handshake path.
        self.handshake.early = None;
        self.migration.responses = c.responses;
        // An unpadded challenge proves reachability only. Repeat at 1200
        // bytes once the address is no longer amplification-limited.
        self.migration.mtu =
            (!c.validation.mtu).then(|| Box::new(Validation::new(now, self.interval())));
        for packet in c.deferred.drain(..) {
            // Immediate PATH_* and NEW_CONNECTION_ID frames were replaced
            // by padding in the deferred copy. Preserve their ACK semantics.
            self.spaces[2].ack |= packet.ack_eliciting;
            self.receive(
                Level::Application,
                packet.dcid,
                (packet.pn, &packet.bytes),
                0,
                service,
                now,
            );
        }
        let (pn, dcid) = c.latest.unwrap();
        self.active_packet(pn, dcid);
        self.check_budget();
    }

    // Probes have a path-specific destination and timeout. Never put them
    // in the reliable frame queue, which can outlive that destination.
    pub(super) fn drive_paths(
        &mut self,
        service: &Service<A>,
        send: &mut impl FnMut(Route, &[u8]) -> io::Result<usize>,
        now: Instant,
        next: &mut Instant,
        scratch: &mut SendScratch,
    ) -> Option<()> {
        self.expire_paths(now);
        let retry = now + self.interval();
        let random = service.tls.crypto_provider().secure_random;
        let mut transmit = |route: Route,
                            peer: &[u8],
                            challenge: bool,
                            responses: &mut Vec<Token>,
                            credit: usize| {
            let space = &mut self.spaces[2];
            let keys = self.handshake.keys[2].as_mut()?;
            let overhead = 1 + peer.len() + 4 + keys.local.packet.tag_len();
            let frames = &mut scratch.prefix;
            frames.clear();
            let mut token = [0; 8];
            if challenge {
                random.fill(&mut token).ok()?;
                frames.push(0x1a);
                frames.extend(token);
            }
            if credit < overhead + frames.len() + usize::from(!responses.is_empty()) * 9 {
                return Some(ProbeSend::Blocked);
            }
            let count = responses.len().min((credit - overhead - frames.len()) / 9);
            for data in &responses[..count] {
                frames.push(0x1b);
                frames.extend(data);
            }
            if credit >= MIN_DATAGRAM {
                frames.resize(MIN_DATAGRAM - overhead, 0);
            }
            let pn = space.next;
            space.next += 1;
            self.handshake.phase.as_mut()?.seal_into(
                peer,
                pn,
                (&[], frames),
                keys,
                space.acknowledged,
                &mut scratch.datagram,
            )?;
            match send(route, &scratch.datagram) {
                Ok(n) if n == scratch.datagram.len() => {
                    responses.drain(..count);
                    Some(ProbeSend::Sent(token, n))
                }
                Err(e) if retry_datagram(&e) => {
                    *next = (*next).min(now + Duration::from_millis(1));
                    Some(ProbeSend::Blocked)
                }
                // A failed UDP path never invalidates the connection.
                _ => {
                    responses.clear();
                    Some(ProbeSend::Failed)
                }
            }
        };
        // Never retry a blocked probe with a CID retired by the peer
        // or by our own promotion of a different path.
        if let Some(mut old) = self
            .migration
            .previous
            .take()
            .filter(|old| self.peer.active() == Some(old.peer.as_slice()))
        {
            if let ProbeSend::Blocked = transmit(
                old.route,
                &old.peer,
                old.challenge,
                &mut old.responses,
                usize::MAX,
            )? {
                self.migration.previous = Some(old);
            }
        }
        let check = self.migration.mtu.as_ref().is_some_and(|v| v.due(now));
        if let Some(peer) = self
            .peer
            .active()
            .filter(|_| check || !self.migration.responses.is_empty())
        {
            let result = transmit(
                self.route,
                peer,
                check,
                &mut self.migration.responses,
                usize::MAX,
            )?;
            if let (Some(v), ProbeSend::Sent(token, n)) =
                (self.migration.mtu.as_mut().filter(|_| check), result)
            {
                v.record(token, n, retry);
            }
        }
        if let Some(c) = &mut self.migration.candidate {
            let challenge = c.validation.due(now);
            let peer = if c.rotate {
                self.peer.probe()
            } else {
                self.peer.active()
            };
            if let Some(peer) = peer.filter(|_| challenge || !c.responses.is_empty()) {
                if let ProbeSend::Sent(token, n) =
                    transmit(c.route, peer, challenge, &mut c.responses, c.credit)?
                {
                    if c.rotate {
                        self.peer.probe_sent();
                    }
                    c.credit -= n;
                    if challenge {
                        c.validation.record(token, n, retry);
                    }
                }
            }
        }
        if let Some(v) = &self.migration.mtu {
            *next = (*next).min(v.deadline(now));
        }
        if let Some(c) = &self.migration.candidate {
            *next = (*next).min(c.validation.deadline(now));
        }
        Some(())
    }
}
