//! Server-side QUIC v1 state. Authentication precedes ACK processing, stream
//! dispatch, receive credit and all address/accounting changes.
use super::flows::{Flows, PathLimits};
use super::handshake::Handshake;
use super::packet::{self, Header, Level, put, varint};
use super::params;
use super::recovery::{Path, Space};
use super::{Application, Budget, Cid, Config, Context, Route, Service};
use rustls::quic::Keys;
use std::io;
use std::task::Waker;
use std::time::{Duration, Instant};

const LEVELS: [Level; 3] = [Level::Initial, Level::Handshake, Level::Application];
const ENCODING: u64 = 7;
const PROTOCOL: u64 = 10;
const MAX_QUEUED: usize = 1024;
const FIRST_REQUEST_GRACE: Duration = Duration::from_millis(200);
pub(super) const FRAME_LIMIT: usize = 1110;

fn number(input: &mut &[u8]) -> Result<u64, u64> {
    varint(input).ok_or(ENCODING)
}

fn take<'a>(input: &mut &'a [u8], len: u64) -> Result<&'a [u8], u64> {
    let (part, rest) = input
        .split_at_checked(usize::try_from(len).map_err(|_| ENCODING)?)
        .ok_or(ENCODING)?;
    *input = rest;
    Ok(part)
}

/// The peer must be able to distinguish a transport violation from an
/// application close even when the two spaces use the same numeric code.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Close {
    Transport(u64),
    Application(u64),
}

impl From<u64> for Close {
    fn from(code: u64) -> Self {
        Self::Transport(code)
    }
}

// Only one send is in progress per server. The synchronous UDP callback
// borrows the protected packet, while recovery retains its own frames.
#[derive(Default)]
pub(super) struct SendScratch {
    prefix: Vec<u8>,
    datagram: Vec<u8>,
}

pub(super) struct Connection<A: Application> {
    pub route: Route,
    pub original: Vec<u8>,
    local: Cid,
    peer: Vec<u8>,
    peer_sequence: u64,
    lease: A::Budget,
    handshake: Handshake,
    spaces: [Space; 3],
    path: Path,
    flows: Flows<A>,
    started: Instant,
    activity: Instant,
    sent_since_receive: bool,
    received: usize,
    sent: usize,
    validated: bool,
    closing: Option<Close>,
    gone: bool,
    drain_end: Option<Instant>,
    worker_draining: bool,
    retire_after: Option<Instant>,
}

impl<A: Application> Connection<A> {
    pub fn new(
        server: &super::Server<A>,
        route: Route,
        local: Cid,
        header: &Header<'_>,
        keys: Keys,
        lease: A::Budget,
        now: Instant,
    ) -> Result<Self, u64> {
        let service = &server.service;
        let config = &service.config;
        let idle = config.idle_timeout_ms.max(config.keep_alive_timeout_ms);
        // Advertise and enforce the same window for the connection's lifetime.
        let bidi_streams = service.app.max_concurrent_bidi_streams();
        if !(1..=super::MAX_CONCURRENT_BIDI_STREAMS).contains(&bidi_streams) {
            return Err(1); // INTERNAL_ERROR
        }
        let use_small_window = cfg!(windows)
            && A::INCREMENTAL_BIDI_INPUT
            && server
                .sockets
                .get(route.socket)
                .and_then(super::DatagramSocket::relay)
                .is_some_and(super::Relay::shared);
        let flows = Flows::new(bidi_streams, use_small_window);
        let handshake = Handshake::new(
            service.tls.clone(),
            header.scid,
            params::server(
                header.dcid,
                &local,
                idle,
                bidi_streams,
                flows.initial_bidi_window(),
            ),
            keys,
        )?;
        Ok(Self {
            route,
            local,
            original: header.dcid.to_vec(),
            peer: header.scid.to_vec(),
            peer_sequence: 0,
            lease,
            handshake,
            spaces: Default::default(),
            path: Default::default(),
            flows,
            started: now,
            activity: now,
            sent_since_receive: false,
            received: 0,
            sent: 0,
            validated: false,
            closing: None,
            gone: false,
            drain_end: None,
            worker_draining: false,
            retire_after: None,
        })
    }

    // Timer delivery can lag a receive batch. Use the very same absolute
    // deadlines before decrypting a packet and when the timer is dispatched.
    pub fn deadline(&self, config: &Config) -> Instant {
        let mut idle = if self.flows.idle() {
            config.keep_alive_timeout_ms
        } else {
            config.idle_timeout_ms
        };
        if self.handshake.peer.idle_ms != 0 {
            idle = idle.min(self.handshake.peer.idle_ms);
        }
        // QUIC transport idle must leave room for loss recovery (RFC 9000
        // §10.1). Application and TLS deadlines remain independent.
        let mut next = self.activity + Duration::from_millis(idle).max(3 * self.path.pto());
        if self.handshake.info.is_none() {
            next = next.min(self.started + Duration::from_millis(config.handshake_timeout_ms));
            if let Some(until) = self.flows.first_request_until {
                next = next.min(until);
            }
        }
        next
    }

    pub fn open<'a>(
        &mut self,
        header: &Header<'_>,
        protected: &'a mut [u8],
    ) -> Option<(u64, &'a [u8])> {
        let level = header.level;
        if level != Level::Application && header.scid != self.peer {
            return None;
        }
        if level == Level::Application && self.handshake.info.is_none() {
            return None;
        }
        let keys = self.handshake.keys[level as usize].as_mut()?;
        let expected = self.spaces[level as usize].expected;
        if level == Level::Application {
            self.handshake
                .phase
                .as_mut()?
                .open_in_place(header, protected, keys, expected)
        } else {
            packet::open_in_place(header, protected, &keys.remote, expected)
        }
    }

    pub fn receive(
        &mut self,
        level: Level,
        pn: u64,
        payload: &[u8],
        credit: usize,
        service: &Service<A>,
        now: Instant,
    ) {
        if self.closing.is_some() || self.gone {
            return;
        }
        self.received = self.received.saturating_add(credit);
        if !self.spaces[level as usize].fresh(pn) {
            return;
        }
        self.activity = now;
        self.sent_since_receive = false;
        if level == Level::Handshake && !self.validated {
            self.validated = true;
            self.lease.validated();
            self.discard(Level::Initial);
        }
        if let Err(code) = self.frames(level, payload, service, now) {
            self.closing = Some(code);
        }
        if self.handshake.info.is_some() && self.handshake.keys[1].is_some() {
            self.discard(Level::Handshake);
            let peer = &self.handshake.peer;
            self.path.ack_exp = peer.ack_delay_exponent;
            self.path.ack_max = Duration::from_millis(peer.max_ack_delay);
            self.spaces[2].queue.push_back(vec![0x1e].into()); // HANDSHAKE_DONE
            self.flows.start(peer, &service.app);
        }
        self.check_budget();
    }

    fn discard(&mut self, level: Level) {
        self.handshake.keys[level as usize] = None;
        self.spaces[level as usize].discard(&mut self.path);
    }

    fn check_budget(&mut self) {
        // A failed poll may have lent a stream's buffers to the application.
        // Don't compact partial accounting or mask the original close code.
        if self.closing.is_some() || self.gone {
            return;
        }
        let bytes = self.handshake.buffered_bytes()
            + self.spaces.iter().map(Space::buffered).sum::<usize>();
        if !self.flows.retain(&mut self.lease, bytes) {
            self.closing = Some(Close::Transport(1));
        }
    }

    fn frames(
        &mut self,
        level: Level,
        mut input: &[u8],
        service: &Service<A>,
        now: Instant,
    ) -> Result<(), Close> {
        while !input.is_empty() {
            let space = &mut self.spaces[level as usize];
            // All supported frame types are one-byte integers. A QUIC frame
            // type, unlike its payload integers, must use its shortest encoding.
            let kind = input[0];
            input = &input[1..];
            if !matches!(kind, 0 | 2 | 3 | 0x1c | 0x1d) {
                space.ack = true;
            }
            if level != Level::Application && !matches!(kind, 0..=3 | 6 | 0x1c) {
                return Err(Close::Transport(PROTOCOL));
            }
            if space.queue.pending_len() >= MAX_QUEUED {
                return Err(Close::Transport(1));
            }
            match kind {
                0 | 1 => {} // PADDING, PING
                2 | 3 => {
                    let complete = |id, bytes| {
                        self.flows.acknowledge(id, bytes);
                        // Recovery reports a delivery once, even across PTO
                        // copies. Only response progress can renew an active
                        // drain, never control traffic or an expired deadline.
                        if self.flows.draining
                            && id & 3 == 0
                            && bytes != 0
                            && self.drain_end.is_some_and(|end| now < end)
                        {
                            self.drain_end =
                                Some(now + Duration::from_millis(service.config.drain_timeout_ms));
                        }
                    };
                    space
                        .on_ack(&mut input, kind == 3, &mut self.path, now, level, complete)
                        .ok_or(ENCODING)?;
                }
                4 | 5 => {
                    let id = number(&mut input)?;
                    let _error = number(&mut input)?;
                    service
                        .app
                        .on_reset(&mut self.flows.session, now)
                        .map_err(Close::Application)?;
                    if id % 4 != 3 {
                        self.flows.open(
                            id,
                            &self.handshake.peer,
                            &self.lease,
                            service,
                            now,
                            space,
                        )?;
                    }
                    let size = if kind == 4 {
                        Some(number(&mut input)?)
                    } else {
                        None
                    };
                    self.flows.cancel(space, id, size)?;
                }
                6 => {
                    let offset = number(&mut input)?;
                    let length = number(&mut input)?;
                    let data = take(&mut input, length)?;
                    let frames = self.handshake.crypto(level, offset, data)?;
                    for (target, data) in frames {
                        self.spaces[target as usize].queue.push_back(data.into());
                    }
                }
                8..=15 => {
                    let id = number(&mut input)?;
                    let offset = if kind & 4 != 0 {
                        number(&mut input)?
                    } else {
                        0
                    };
                    let length = if kind & 2 != 0 {
                        number(&mut input)?
                    } else {
                        input.len() as u64
                    };
                    let bytes = take(&mut input, length)?;
                    self.flows
                        .open(id, &self.handshake.peer, &self.lease, service, now, space)?;
                    self.flows.receive(id, offset, bytes, kind & 1 != 0)?;
                }
                0x10 => {
                    self.handshake.peer.max_data =
                        self.handshake.peer.max_data.max(number(&mut input)?);
                }
                0x11 => {
                    let id = number(&mut input)?;
                    let max = number(&mut input)?;
                    if id % 4 == 0 {
                        self.flows.open(
                            id,
                            &self.handshake.peer,
                            &self.lease,
                            service,
                            now,
                            space,
                        )?;
                    }
                    self.flows.credit(id, max)?;
                }
                0x12 | 0x13 | 0x16 | 0x17 => {
                    let limit = number(&mut input)?;
                    if limit > 1 << 60 {
                        return Err(Close::Transport(ENCODING));
                    }
                    if kind == 0x13 {
                        self.handshake.peer.uni_streams =
                            self.handshake.peer.uni_streams.max(limit);
                    }
                }
                0x14 => {
                    number(&mut input)?;
                }
                0x15 => {
                    number(&mut input)?;
                    number(&mut input)?;
                }
                0x18 => {
                    let seq = number(&mut input)?;
                    let retire = number(&mut input)?;
                    let length = take(&mut input, 1)?[0];
                    if !(1..=20).contains(&length) || retire > seq || self.peer.is_empty() {
                        return Err(Close::Transport(ENCODING));
                    }
                    let cid = take(&mut input, length.into())?;
                    take(&mut input, 16)?;
                    // Migration is disabled. Retain the active peer CID until
                    // the peer explicitly retires it.
                    if retire > self.peer_sequence {
                        let mut frame = vec![0x19];
                        put(self.peer_sequence, &mut frame);
                        space.queue.push_back(frame.into());
                        self.peer_sequence = seq;
                        self.peer = cid.to_vec();
                    }
                }
                0x19 => return Err(Close::Transport(PROTOCOL)), // We issue only the current CID.
                0x1a => {
                    let mut frame = vec![0x1b];
                    frame.extend(take(&mut input, 8)?);
                    space.queue.push_back(frame.into());
                }
                0x1b => {
                    take(&mut input, 8)?;
                }
                0x1c | 0x1d => {
                    self.gone = true;
                    return Ok(());
                }
                7 | 0x1e => return Err(Close::Transport(PROTOCOL)),
                _ => return Err(Close::Transport(ENCODING)),
            }
        }
        Ok(())
    }

    pub fn drain(&mut self, now: Instant, config: &Config, handoff: bool) {
        if self.worker_draining {
            return;
        }
        self.worker_draining = true;
        let end = now + Duration::from_millis(config.drain_timeout_ms);
        self.drain_end = Some(end);
        // The client can have completed its handshake and sent a request
        // before we receive its Finished. Only a committed binary handoff
        // with a forwarding successor can deliver that final flight.
        if handoff
            && self
                .flows
                .wait_for_first(end.min(now + FIRST_REQUEST_GRACE))
        {
            return;
        }
        if self.handshake.info.is_none() {
            self.closing.get_or_insert(Close::Application(A::NO_ERROR));
        } else {
            self.flows.shutdown();
        }
    }

    #[cfg(test)]
    pub fn drive(
        &mut self,
        service: &Service<A>,
        send: impl FnMut(&[u8]) -> io::Result<usize>,
        now: Instant,
        waker: &Waker,
        events: &mut Vec<A::Event>,
    ) -> Option<Instant> {
        self.drive_with_scratch(
            service,
            send,
            now,
            waker,
            events,
            &mut SendScratch::default(),
        )
    }

    pub(super) fn drive_with_scratch(
        &mut self,
        service: &Service<A>,
        mut send: impl FnMut(&[u8]) -> io::Result<usize>,
        now: Instant,
        waker: &Waker,
        events: &mut Vec<A::Event>,
        scratch: &mut SendScratch,
    ) -> Option<Instant> {
        if self.gone {
            return None;
        }
        let config = &service.config;
        if now >= self.deadline(config) {
            return None;
        }
        // The first successful send can restart idle in this turn. Recompute
        // its actual deadline after sending, preserving earlier app deadlines.
        let mut next = now
            + Duration::from_millis(config.idle_timeout_ms.max(config.keep_alive_timeout_ms))
                .max(3 * self.path.pto());
        if let Some(until) = self.flows.first_request_until {
            if now >= until {
                self.flows.shutdown();
            } else {
                next = next.min(until);
            }
        }
        if self.closing.is_none() {
            if let Some(info) = &self.handshake.info {
                let mut ctx = Context::new(&service.app, info, events, now, waker, next);
                if let Err(code) = self.flows.tick(
                    &mut self.spaces[2],
                    &self.handshake.peer,
                    &mut ctx,
                    &mut self.lease,
                    self.handshake.buffered_bytes(),
                    PathLimits {
                        send: self.path.window(),
                        rtt: self.path.measured_rtt(),
                    },
                ) {
                    self.closing = Some(code);
                }
                next = ctx.next.unwrap_or(next);
                if self.flows.draining && self.closing.is_none() {
                    let end = *self.drain_end.get_or_insert_with(|| {
                        now + Duration::from_millis(config.drain_timeout_ms)
                    });
                    let drained = self.flows.drained();
                    if drained && self.worker_draining && self.flows.idle() {
                        // GOAWAY and all response FINs have been acknowledged.
                        // A transport ACK does not mean the application has read
                        // the data. An immediate CONNECTION_CLOSE can discard it.
                        // Service straggling packets for one bounded PTO, then
                        // retire silently. Peer close or timeout still wins.
                        let retire = *self.retire_after.get_or_insert_with(|| {
                            let delay = self
                                .path
                                .pto()
                                .clamp(Duration::from_millis(10), Duration::from_millis(250));
                            end.min(now + delay)
                        });
                        if now >= retire {
                            return None;
                        }
                        next = next.min(retire);
                    } else if drained || now >= end {
                        self.closing = Some(Close::Application(A::NO_ERROR));
                    } else {
                        next = next.min(end);
                    }
                }
            }
            self.check_budget();
        }
        if let Some(reason) = self.closing.take() {
            self.close(send, reason, scratch);
            return None;
        }
        // Interleave busy connections without waiting for more input.
        // An exhausted send budget requeues this connection below.
        let mut budget = 16;
        // Several complete responses can arrive in a single input turn.
        // Check the head of the queue once per burst. Keep the packet
        // budget for bulk transfers, including their last few frames.
        let mut burst = super::flows::WRITE_QUANTUM;
        let SendScratch {
            prefix: ack,
            datagram,
        } = scratch;
        for level in LEVELS {
            let i = level as usize;
            if self.handshake.keys[i].is_none() || (i == 2 && self.handshake.info.is_none()) {
                continue;
            }
            self.spaces[i].recover(&mut self.path, now);
            while budget > 0 {
                let space = &mut self.spaces[i];
                let with_frame =
                    !space.queue.is_empty() && (space.probe_pending || space.writable(&self.path));
                if !space.ack && !with_frame {
                    break;
                }
                ack.clear();
                if space.ack {
                    space.write_ack(ack);
                }
                let with_frame = with_frame && ack.len() + space.queue[0].data.len() <= FRAME_LIMIT;
                if with_frame && level == Level::Application {
                    let limit = FRAME_LIMIT - ack.len();
                    if budget >= 2 && self.validated && space.queue[0].data.first() == Some(&0x0e) {
                        space.pack_replies(limit, &self.path);
                    } else {
                        space.pack_streams(limit);
                    }
                }
                let pn = space.next;
                self.protect(level, ack, with_frame, datagram)?;
                if !self.validated && self.sent + datagram.len() > self.received.saturating_mul(3) {
                    break;
                }
                if let Err(e) = send(datagram) {
                    if super::retry_datagram(&e) {
                        next = next.min(now + Duration::from_millis(1));
                        break;
                    }
                    return None;
                }
                self.sent += datagram.len();
                budget -= 1;
                let space = &mut self.spaces[i];
                space.ack = false;
                if with_frame {
                    if !self.sent_since_receive {
                        self.sent_since_receive = true;
                        self.activity = now;
                    }
                    let frame = space.queue.pop_front()?;
                    space.track(pn, frame, datagram.len(), now, &mut self.path);
                }
                if level == Level::Application && burst != 0 {
                    burst = burst.saturating_sub(datagram.len());
                    if burst == 0 && self.flows.short_reply_pending(space) {
                        budget = 0;
                    }
                }
            }
            if let Some(deadline) = self.spaces[i].deadline(&self.path) {
                next = next.min(deadline);
            }
        }
        if budget == 0 {
            waker.wake_by_ref();
        }
        Some(next.min(self.deadline(config)))
    }

    fn protect(
        &mut self,
        level: Level,
        prefix: &mut Vec<u8>,
        with_frame: bool,
        out: &mut Vec<u8>,
    ) -> Option<()> {
        let space = &mut self.spaces[level as usize];
        let number = space.next;
        // Never reuse an AEAD nonce, including after a failed UDP send.
        space.next += 1;
        // A data-only packet can encrypt straight from its retained frame.
        // Only piggybacked ACKs need a contiguous scratch buffer.
        let data = if with_frame && prefix.is_empty() {
            space.queue[0].data.as_slice()
        } else {
            if with_frame {
                prefix.extend_from_slice(&space.queue[0].data);
            }
            prefix.as_slice()
        };
        let keys = self.handshake.keys[level as usize].as_mut()?;
        if level == Level::Application {
            self.handshake.phase.as_mut()?.seal_into(
                &self.peer,
                number,
                data,
                keys,
                space.acknowledged,
                out,
            )
        } else {
            packet::seal_into(
                level,
                &self.peer,
                &self.local,
                number,
                data,
                &keys.local,
                out,
            )
        }
    }

    fn close(
        &mut self,
        mut send: impl FnMut(&[u8]) -> io::Result<usize>,
        reason: Close,
        scratch: &mut SendScratch,
    ) {
        let level = if self.handshake.info.is_some() {
            Level::Application
        } else if self.handshake.keys[1].is_some() {
            Level::Handshake
        } else {
            Level::Initial
        };
        let SendScratch {
            prefix: frame,
            datagram: packet,
        } = scratch;
        frame.clear();
        match reason {
            Close::Application(code) if level == Level::Application => {
                frame.push(0x1d);
                put(code, frame);
            }
            reason => {
                frame.push(0x1c);
                put(
                    match reason {
                        Close::Transport(code) => code,
                        Close::Application(_) => 12,
                    },
                    frame,
                );
                frame.push(0);
            }
        }
        frame.push(0);
        if self.protect(level, frame, false, packet).is_some()
            && (self.validated || self.sent + packet.len() <= self.received.saturating_mul(3))
        {
            let _ = send(packet);
        }
    }
}
