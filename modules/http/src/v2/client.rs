//! A pooled HTTP/2 origin connection. One shared reader maintains HPACK and
//! connection credit, including while an individual stream is backpressured.
//! The worker owns TCP/TLS readiness and the proxy owns the physical lease.

mod session;
#[cfg(test)]
mod tests;

use super::frame::*;
use super::{FRAME_BUDGET, Fields, IO_BUDGET, Input, hpack};
use crate::exchange::trailer_bytes;
use crate::reverse_proxy::multiplexed::{
    Multiplexer, RequestFields, request_section_size, response_trailers, validate_fields,
};
use crate::types::MAX_RESPONSE_HEADER_BYTES;
use aeg_maia::net::ConnectedConnection;
use session::{Session, WriteWait};
use std::io::{self, ErrorKind, Read, Write};
use std::task::Waker;

const INVALID: ErrorKind = ErrorKind::InvalidData;
const BLOCKED: ErrorKind = ErrorKind::WouldBlock;

pub(crate) struct Client {
    connection: ConnectedConnection,
    plain: bool,
    waker: Waker,
    input: Input,
    session: Session,
    failure: Option<ErrorKind>,
}

impl Client {
    pub(crate) fn new(mut connection: ConnectedConnection, waker: &Waker) -> io::Result<Self> {
        connection.watch_io(waker.clone());
        Ok(Self {
            plain: !connection.is_tls(),
            connection,
            waker: waker.clone(),
            input: Input::default(),
            session: Session::new(),
            failure: None,
        })
    }

    fn arm(&mut self) {
        // WINDOW_UPDATE, RST_STREAM and GOAWAY may arrive even with all
        // application readers paused, or no active streams at all.
        self.connection.set_interest_once(
            self.session.can_read() && self.failure.is_none(),
            !self.session.output.is_empty() && self.failure.is_none(),
        );
    }

    fn pump(&mut self) -> io::Result<()> {
        if let Some(kind) = self.failure {
            return Err(kind.into());
        }
        let result = self.service();
        if let Err(error) = &result {
            self.failure = Some(error.kind());
            self.waker.wake_by_ref();
        }
        self.arm();
        self.session.notify();
        result
    }

    // Observe completion of one batch before admitting another to TLS.
    // Otherwise a busy writer can keep the global ciphertext queue nonempty
    // forever and starve a different stream's flush or END_STREAM.
    fn flush_batch(&mut self) -> io::Result<bool> {
        if self.session.needs_flush() {
            match self.connection.flush() {
                Ok(()) => self.session.flushed(),
                Err(e) if e.kind() == BLOCKED => return Ok(false),
                Err(e) => return Err(e),
            }
        }
        Ok(true)
    }

    fn service(&mut self) -> io::Result<()> {
        let mut budget = IO_BUDGET;
        let mut calls = FRAME_BUDGET;
        let mut blocked = !self.flush_batch()?;
        while calls != 0 && budget != 0 {
            calls -= 1;
            // A buffered GOAWAY or reduced stream limit can invalidate a
            // queued HEADERS before its first byte commits the request.
            if !self.input.is_empty() && (self.session.can_read() || self.session.output.starting())
            {
                if let Some(frame) = parse(&self.input).map_err(|_| INVALID)? {
                    let len = 9 + frame.payload.len();
                    self.session.frame(&frame)?;
                    self.input.consume(len);
                    continue;
                }
            }
            if !blocked {
                if let Some(bytes) = self.session.output.front() {
                    match self.connection.write(&bytes[..budget.min(bytes.len())]) {
                        Ok(0) => return Err(ErrorKind::WriteZero.into()),
                        Ok(n) => {
                            self.session.sent(n);
                            budget -= n;
                            continue;
                        }
                        Err(e) if e.kind() == BLOCKED => blocked = true,
                        Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                        Err(e) => return Err(e),
                    }
                }
            }
            if !self.session.can_read() {
                break;
            }
            match self.input.read(&mut self.connection, budget) {
                Ok(0) => {
                    self.session.eof();
                    break;
                }
                Ok(n) => budget -= n,
                Err(e) if e.kind() == BLOCKED => break,
                Err(e) if e.kind() == ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            }
        }
        if calls == 0 || budget == 0 {
            self.waker.wake_by_ref();
        }
        self.flush_batch()?;
        Ok(())
    }
}

impl Multiplexer for Client {
    fn open(&mut self, request: RequestFields<'_>, waker: &Waker) -> io::Result<Option<u64>> {
        if !self.reusable() {
            return Ok(None);
        }
        let id = self.session.open(request, waker)?;
        self.arm();
        Ok(id.map(u64::from))
    }

    fn reusable(&self) -> bool {
        self.failure.is_none() && self.session.reusable()
    }

    fn release(&mut self, id: u64) {
        self.session.release(id as u32);
        // Cancellation may need RST_STREAM and connection credit even if
        // this was the last user. TLS has no plaintext write interest.
        if self.failure.is_none() && !self.session.output.is_empty() {
            self.waker.wake_by_ref();
        }
        self.session.notify();
        self.arm();
    }

    fn poll_head(&mut self, id: u64, end_request: bool) -> io::Result<Option<Fields>> {
        let stream = self.session.get(id as u32)?;
        stream.read_wait = false;
        if end_request && !stream.remote_end {
            self.session.end(id as u32);
        }
        self.pump()?;
        self.session.take_head(id as u32)
    }

    fn read(&mut self, id: u64, out: &mut [u8]) -> io::Result<usize> {
        if out.is_empty() {
            return Ok(0);
        }
        let id = id as u32;
        let stream = self.session.get(id)?;
        stream.read_wait = false;
        if stream.data.is_empty() && !stream.remote_end {
            self.pump()?;
        }
        let n = self.session.read(id, out)?;
        if self.session.consumed(id, n) {
            // The bytes have already been delivered. A terminal socket
            // error is sticky and will surface on the next operation.
            let _ = self.pump();
        }
        Ok(n)
    }

    fn write(&mut self, id: u64, bytes: &[u8]) -> io::Result<usize> {
        if bytes.is_empty() {
            return Ok(0);
        }
        let id = id as u32;
        if let Some(kind) = self.failure {
            return Err(kind.into());
        }
        if !self.session.writable(id)? {
            self.pump()?;
        } else if self.plain && self.input.is_empty() && self.session.output.is_empty() {
            // Nothing buffered can precede this frame. TCP accepts a borrowed
            // payload synchronously; TLS must keep the flush barrier below.
            match self.session.write_plain(id, bytes, &mut self.connection) {
                Ok(n) => {
                    if !self.session.output.is_empty() {
                        self.arm();
                    }
                    return Ok(n);
                }
                Err(error) if matches!(error.kind(), BLOCKED | ErrorKind::Interrupted) => {}
                Err(error) => {
                    self.failure = Some(error.kind());
                    self.waker.wake_by_ref();
                    self.arm();
                    return Err(error);
                }
            }
        }
        let n = self.session.write(id, bytes)?;
        self.pump()?;
        Ok(n)
    }

    fn flush(&mut self, id: u64) -> io::Result<()> {
        self.pump()?;
        let stream = self.session.get(id as u32)?;
        if stream.pending {
            stream.write_wait = WriteWait::Flush;
            return Err(BLOCKED.into());
        }
        stream.write_wait = WriteWait::None;
        Ok(())
    }

    fn drive(&mut self) -> io::Result<()> {
        self.session.expire(std::time::Instant::now());
        self.pump()
    }

    fn deadline(&self) -> Option<std::time::Instant> {
        self.session.deadline()
    }

    fn interest(&mut self, id: u64, read: bool, write: bool) {
        self.session.interest(id as u32, read, write);
        self.arm();
    }

    fn shutdown(&mut self, id: u64) -> io::Result<()> {
        self.session.expire(std::time::Instant::now());
        let id = id as u32;
        if !self.session.get(id)?.local_end {
            self.flush(u64::from(id))?;
            if self.session.get(id)?.early_response() {
                return Err(BLOCKED.into());
            }
            self.session.end(id);
        }
        // Only a WebSocket closing handshake waits for a peer END_STREAM.
        self.flush(u64::from(id))?;
        self.session.finish(id, std::time::Instant::now())
    }

    fn buffered_bytes(&self) -> usize {
        size_of::<Self>() + self.input.capacity() + self.session.buffered_bytes()
    }

    fn started(&self, id: u64) -> bool {
        self.session.started(id as u32)
    }

    fn trailers_possible(&self, id: u64) -> bool {
        self.session.trailers_possible(id as u32)
    }

    fn has_trailers(&self, id: u64) -> bool {
        self.session.has_trailers(id as u32)
    }

    fn take_trailers(&mut self, id: u64) -> Vec<crate::Header> {
        self.session.take_trailers(id as u32)
    }

    fn send_trailers(&mut self, id: u64, fields: RequestFields<'_>) -> io::Result<()> {
        self.flush(id)?;
        if !self.session.get(id as u32)?.local_end {
            self.session.send_trailers(id as u32, fields)?;
        }
        self.flush(id)
    }
}
