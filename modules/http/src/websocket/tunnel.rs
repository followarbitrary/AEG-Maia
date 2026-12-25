//! Each half of the tunnel can make progress while the other is blocked.
//! Inspect the wire incrementally, retaining only a short write or handshake
//! read-ahead. A successful TLS write still needs a reactor-driven flush.
use crate::scheduler::WriteProgress;
use crate::wire::ClientIo;
const READ_CHUNK: usize = 8192;
use crate::HttpConfig;
use crate::reverse_proxy::Peer;
use crate::websocket::inspect::Inspector;
use ring::rand::{SecureRandom, SystemRandom};
use std::io::{self, Read};
use std::time::{Duration, Instant};

pub(crate) struct Budget {
    bytes: usize,
    attempts: usize,
    limit: usize,
}

impl Budget {
    pub(crate) fn new(bytes: usize, attempts: usize, limit: usize) -> Self {
        Self {
            bytes,
            attempts,
            limit,
        }
    }

    pub(crate) fn exhausted(&self) -> bool {
        self.bytes == 0 || self.attempts == 0
    }
}

struct Pipe {
    inspector: Inspector,
    data: Vec<u8>,
    pos: usize,
    started: Option<Instant>,
    tls_start: Option<u64>,
    sent: u64,
}

impl Pipe {
    fn new(masked: bool, data: Vec<u8>) -> Self {
        Self {
            inspector: Inspector::new(masked),
            data,
            pos: 0,
            started: None,
            tls_start: None,
            sent: 0,
        }
    }

    fn pending(&self) -> bool {
        !self.data.is_empty()
    }

    fn check(&mut self, cfg: &HttpConfig, now: Instant) -> Result<(), u16> {
        if self.pending() && self.started.is_none() {
            match self.inspector.inspect(&self.data, cfg, now) {
                Ok(n) => self.data.truncate(n),
                Err(code) => {
                    self.data.clear();
                    return Err(code);
                }
            }
            self.started = Some(now);
        }
        Ok(())
    }

    fn read(
        &mut self,
        src: &mut impl Read,
        budget: &mut Budget,
        spare: usize,
        buf: &mut [u8; READ_CHUNK],
    ) -> io::Result<usize> {
        let len = READ_CHUNK.min(budget.bytes).min(spare);
        budget.attempts -= 1;
        let n = src.read(&mut buf[..len])?;
        budget.bytes -= n;
        if self.data.capacity() > spare {
            self.data = Vec::new();
        }
        self.data.reserve_exact(n);
        self.data.extend_from_slice(&buf[..n]);
        Ok(n)
    }

    fn write(
        &mut self,
        dst: &mut impl ClientIo,
        budget: &mut Budget,
        now: Instant,
    ) -> io::Result<()> {
        budget.attempts -= 1;
        if self.pos < self.data.len() {
            if self.pos == 0 && self.tls_start.is_none() {
                self.tls_start = dst.ciphertext_sent();
            }
            let end = self.data.len().min(self.pos + budget.bytes);
            let count = dst.write(&self.data[self.pos..end])?;
            if count == 0 {
                return Err(io::ErrorKind::WriteZero.into());
            }
            self.pos += count;
            budget.bytes -= count;
            if self.tls_start.is_none() {
                self.sent = self.pos as u64;
            }
        } else {
            dst.flush()?;
            self.data.clear();
            self.pos = 0;
            if let Some(started) = self.started.take() {
                self.inspector
                    .resume(now.saturating_duration_since(started));
            }
            self.tls_start = None;
            self.sent = 0;
        }
        Ok(())
    }

    fn park(&mut self, dst: &impl ClientIo, last_activity: &mut Instant, now: Instant) {
        if !self.pending() {
            self.data = Vec::new();
        } else if let Some(start) = self.tls_start {
            let sent = dst.ciphertext_sent().unwrap_or(start).wrapping_sub(start);
            if self.sent != sent {
                *last_activity = now;
                self.sent = sent;
            }
        }
    }

    fn write_deadline(&self, cfg: &HttpConfig) -> Option<Instant> {
        WriteProgress::default().deadline(cfg, self.started?, self.sent, None)
    }

    // Only synthesize a Close at a complete frame boundary. Client-to-origin
    // controls, like all client frames, need a fresh unpredictable mask.
    fn close(&mut self, code: u16, masked: bool, now: Instant) {
        if self.inspector.closed() || !self.inspector.at_boundary() {
            return;
        }
        self.data.reserve_exact(if masked { 8 } else { 4 });
        let payload = code.to_be_bytes();
        if masked {
            let mut mask = [0; 4];
            if SystemRandom::new().fill(&mut mask).is_err() {
                return;
            }
            self.data.extend_from_slice(&[0x88, 0x82]);
            self.data.extend_from_slice(&mask);
            self.data
                .extend_from_slice(&[mask[0] ^ payload[0], mask[1] ^ payload[1]]);
        } else {
            self.data.extend_from_slice(&[0x88, 2]);
            self.data.extend_from_slice(&payload);
        }
        self.started.get_or_insert(now);
    }
}

pub(crate) struct Tunnel {
    peer: Box<Peer>,
    up: Pipe,
    down: Pipe,
    last_activity: Instant,
    close_deadline: Option<Instant>,
    stopping: bool,
    notifying: bool,
    read_client: bool,
}

impl Tunnel {
    pub(crate) fn new(
        peer: Box<Peer>,
        client_tail: Vec<u8>,
        server_tail: Vec<u8>,
        now: Instant,
    ) -> Box<Self> {
        Box::new(Self {
            peer,
            up: Pipe::new(true, client_tail),
            down: Pipe::new(false, server_tail),
            last_activity: now,
            close_deadline: None,
            stopping: false,
            notifying: false,
            read_client: true,
        })
    }

    pub(crate) fn buffered_bytes(&self) -> usize {
        self.up
            .data
            .capacity()
            .saturating_add(self.down.data.capacity())
            .saturating_add(self.peer.buffered_bytes())
    }

    pub(crate) fn interest(&self) -> (bool, bool) {
        (self.read_client, self.down.pending())
    }

    fn read_deadline(&self, cfg: &HttpConfig) -> Instant {
        let idle = self.last_activity + Duration::from_millis(cfg.idle_timeout_ms);
        if self.stopping {
            return self.close_deadline.unwrap_or(idle);
        }
        [
            self.up.inspector.deadline(cfg, self.up.pending()),
            self.down.inspector.deadline(cfg, self.down.pending()),
        ]
        .into_iter()
        .flatten()
        .fold(idle, Instant::min)
    }

    pub(crate) fn deadline(&self, cfg: &HttpConfig) -> Instant {
        [
            self.up.write_deadline(cfg),
            self.down.write_deadline(cfg),
            self.close_deadline,
            self.peer.deadline(),
        ]
        .into_iter()
        .flatten()
        .fold(self.read_deadline(cfg), Instant::min)
    }

    fn bound_close(&mut self, cfg: &HttpConfig, now: Instant) {
        self.close_deadline
            .get_or_insert(now + Duration::from_millis(cfg.idle_timeout_ms.min(5000)));
    }

    fn stop(&mut self, cfg: &HttpConfig, now: Instant, code: Option<u16>) {
        self.bound_close(cfg, now);
        self.stopping = true;
        if let Some(code) = code {
            self.up.close(code, true, now);
            self.down.close(code, false, now);
        }
    }

    fn finish(&mut self) -> bool {
        let conn = self.peer.as_mut();
        let first = !std::mem::replace(&mut self.notifying, true);
        matches!(conn.shutdown(first), Err(e) if matches!(e.kind(), io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted))
    }

    pub(crate) fn drive(
        &mut self,
        client: &mut impl ClientIo,
        cfg: &HttpConfig,
        now: Instant,
        draining: bool,
        budget: &mut Budget,
    ) -> bool {
        let origin = self.peer.as_mut();
        if origin.drive().is_err() {
            return false;
        }
        self.up.park(origin, &mut self.last_activity, now);
        self.down.park(client, &mut self.last_activity, now);
        if self.close_deadline.is_some_and(|end| now >= end)
            || [self.up.write_deadline(cfg), self.down.write_deadline(cfg)]
                .into_iter()
                .flatten()
                .any(|end| now >= end)
        {
            return false;
        }

        // Inspect *both* buffered tails before reading or writing either side.
        let up = self.up.check(cfg, now);
        let down = self.down.check(cfg, now);
        if let Err(code) = up.and(down) {
            self.stop(cfg, now, Some(code));
        } else if !self.stopping && (draining || now >= self.read_deadline(cfg)) {
            self.stop(cfg, now, Some(1001));
        }

        let mut buf = [0; READ_CHUNK];
        loop {
            if self.up.inspector.closed() || self.down.inspector.closed() {
                self.bound_close(cfg, now);
                self.stopping |= self.up.inspector.closed() && self.down.inspector.closed();
            }
            if self.stopping && !self.up.pending() && !self.down.pending() {
                self.read_client = false;
                return self.finish();
            }
            let mut progress = false;
            for to_origin in [true, false] {
                if budget.exhausted() {
                    break;
                }
                let (pipe, other) = if to_origin {
                    (&mut self.up, &self.down)
                } else {
                    (&mut self.down, &self.up)
                };
                let origin = self.peer.as_mut();
                let result = if pipe.pending() {
                    if to_origin {
                        pipe.write(origin, budget, now)
                    } else {
                        pipe.write(client, budget, now)
                    }
                } else {
                    if self.stopping || pipe.inspector.closed() {
                        continue;
                    }
                    let spare = room(budget.limit, other);
                    if spare == 0 {
                        continue;
                    }
                    let read = if to_origin {
                        pipe.read(client, budget, spare, &mut buf)
                    } else {
                        pipe.read(origin, budget, spare, &mut buf)
                    };
                    match read {
                        Ok(0) => {
                            self.stop(cfg, now, None);
                            progress = true;
                            continue;
                        }
                        Ok(_) => {
                            if let Err(code) = pipe.check(cfg, now) {
                                self.stop(cfg, now, Some(code));
                            }
                            Ok(())
                        }
                        Err(err) => Err(err),
                    }
                };
                match result {
                    Ok(()) => {
                        self.last_activity = now;
                        progress = true;
                    }
                    Err(err) if err.kind() == io::ErrorKind::Interrupted => progress = true,
                    Err(err) if err.kind() == io::ErrorKind::WouldBlock => {}
                    Err(_) => return false,
                }
            }
            if !progress || budget.exhausted() {
                break;
            }
        }

        let origin = self.peer.as_mut();
        self.up.park(origin, &mut self.last_activity, now);
        self.down.park(client, &mut self.last_activity, now);
        self.read_client = !self.stopping
            && !self.up.pending()
            && !self.up.inspector.closed()
            && room(budget.limit, &self.down) > 0;
        let read_origin = !self.stopping
            && !self.down.pending()
            && !self.down.inspector.closed()
            && room(budget.limit, &self.up) > 0;
        origin.set_interest(read_origin, self.up.pending());
        self.read_client
            || read_origin
            || self.up.pending()
            || self.down.pending()
            || budget.exhausted()
    }
}

// Reserve some room for independent reverse traffic even on a tight lease.
fn room(limit: usize, other: &Pipe) -> usize {
    let used = if other.pending() {
        other.data.capacity()
    } else {
        0
    };
    limit.saturating_sub(used).min(limit.div_ceil(2))
}
