//! An ordinary upstream exchange owns one stream. Request and response
//! bodies are transferred incrementally under the downstream worker's budget.
use super::{ExchangePoll, Opening, Permit, Relay, Stream, StreamResponse, gateway_error};
use crate::reverse_proxy::{Selection, local_pressure};
use std::io::{self, ErrorKind, Read};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

impl Opening {
    // poll_head runs before each write, including while DATA is blocked by
    // stream or connection credit. Never wait for upload completion to read
    // a final reply. A pending write owns at most one decoded input batch.
    pub(super) fn upload(&mut self, relay: &mut Relay) -> Result<ExchangePoll, u16> {
        let io = self.stream.as_ref().unwrap();
        let blocked = |error: io::Error| match error.kind() {
            ErrorKind::WouldBlock => {
                io.interest(true, true);
                Ok(ExchangePoll::Wait(io.deadline()))
            }
            ErrorKind::Interrupted => Ok(ExchangePoll::Yield),
            _ => Err(gateway_error(error)),
        };
        if relay.sent < relay.output.len() {
            match io.write(&relay.output[relay.sent..]) {
                Ok(0) => return Err(502),
                Ok(n) => relay.sent += n,
                Err(e) => return blocked(e),
            }
            if relay.sent < relay.output.len() {
                return Ok(ExchangePoll::Yield);
            }
            relay.output.clear();
            relay.sent = 0;
        }
        // The next poll can now queue END_STREAM / FIN before taking the
        // response, including one that arrived during the final write.
        if relay.ended {
            relay.output = Vec::new();
            Ok(ExchangePoll::Yield)
        } else {
            if let Err(e) = io.flush() {
                return blocked(e);
            }
            io.interest(true, false);
            io.maintain_quic()?;
            Ok(ExchangePoll::Receive)
        }
    }

    pub(super) fn http_response(&mut self, relay: &mut Relay) -> Result<ExchangePoll, u16> {
        let reply = self.reply.as_ref().unwrap();
        let io = self.stream.as_ref().unwrap();
        let body =
            crate::response::send_body(reply.status, reply.length, relay.decoder.head_request);
        // Downstream encoders never pull a body for these responses. Require
        // a clean EOF here, before sending the head or committing a cache hit.
        // Active health probes deliberately inspect only the final head.
        if !body && relay.selected.is_some() {
            io.drive().map_err(gateway_error)?;
            match io.read(&mut [0]) {
                Ok(0) => {}
                Ok(_) => return Err(502),
                Err(e) if e.kind() == ErrorKind::WouldBlock => {
                    io.interest(true, false);
                    return Ok(ExchangePoll::Wait(io.deadline()));
                }
                Err(e) if e.kind() == ErrorKind::Interrupted => return Ok(ExchangePoll::Yield),
                Err(e) => return Err(gateway_error(e)),
            }
        }
        if let Some(veto) = &self.cache_veto {
            if reply.trailers || io.has_trailers() {
                veto.store(true, Ordering::Relaxed);
            }
        }
        let reply = self.reply.take().unwrap();
        if !body || relay.selected.is_none() {
            if let Some(attempt) = relay.selected.take() {
                attempt.report(reply.status < 500, Instant::now());
            }
            self.stream = None;
            return Ok(ExchangePoll::Ready {
                buffered_bytes: 0,
                response: StreamResponse::new(
                    reply.status,
                    reply.headers,
                    reply.length,
                    io::empty(),
                ),
            });
        }
        io.maintain_quic()?;
        let mut selected = relay.selected.take().unwrap();
        if reply.status >= 500 {
            selected.record(false, Instant::now());
        } else if selected.managed() {
            relay.body_timeout = Some(Arc::default());
        }
        Ok(ExchangePoll::Ready {
            buffered_bytes: io.buffered_bytes(),
            response: StreamResponse::new(
                reply.status,
                reply.headers,
                reply.length,
                Body {
                    stream: self.stream.take().unwrap(),
                    remaining: reply.length,
                    last: None,
                    complete: false,
                    failed: None,
                    selected,
                    timeout: relay.body_timeout.clone(),
                    cache_veto: self.cache_veto.take(),
                    _worker: relay.worker_slot.take(),
                    _group: relay.group_slot.take(),
                },
            ),
        })
    }
}

struct Body {
    stream: Stream,
    remaining: Option<u64>,
    last: Option<u8>,
    complete: bool,
    failed: Option<ErrorKind>,
    selected: Selection,
    timeout: Option<Arc<AtomicBool>>,
    cache_veto: Option<Arc<AtomicBool>>,
    _worker: Option<Permit>,
    _group: Option<Permit>,
}

impl Body {
    fn finish(&mut self) -> io::Result<()> {
        if self.stream.read(&mut [0])? != 0 {
            return Err(ErrorKind::InvalidData.into());
        }
        self.eof();
        Ok(())
    }

    fn eof(&mut self) {
        self.complete = true;
        if let Some(veto) = &self.cache_veto {
            if self.stream.has_trailers() {
                veto.store(true, Ordering::Relaxed);
            }
        }
    }

    fn pull(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if let Some(last) = self.last {
            self.finish()?;
            out[0] = last;
            return Ok(1);
        }
        let limit = self
            .remaining
            .map_or(out.len(), |n| n.min(out.len() as u64) as usize);
        let n = self.stream.read(&mut out[..limit])?;
        let Some(remaining) = &mut self.remaining else {
            if n == 0 {
                self.eof();
            }
            return Ok(n);
        };
        if n == 0 {
            return Err(ErrorKind::UnexpectedEof.into());
        }
        *remaining -= n as u64;
        // A fixed-length reader gets no final EOF poll. Hold back the last
        // byte until END_STREAM/FIN confirms length and validated trailers.
        if *remaining == 0 {
            if let Err(e) = self.finish() {
                if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::Interrupted) {
                    self.last = Some(out[n - 1]);
                    if n > 1 {
                        return Ok(n - 1);
                    }
                }
                return Err(e);
            }
        }
        Ok(n)
    }
}

impl Read for Body {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if self.complete || out.is_empty() {
            return Ok(0);
        }
        if let Some(kind) = self.failed {
            return Err(kind.into());
        }
        let result = self.pull(out);
        if let Err(e) = &result {
            match e.kind() {
                ErrorKind::WouldBlock => self.stream.interest(true, false),
                ErrorKind::Interrupted => {}
                _ => {
                    self.failed = Some(e.kind());
                    if !local_pressure(e) {
                        self.selected.record(false, Instant::now());
                    }
                }
            }
        }
        result
    }
}

impl Drop for Body {
    fn drop(&mut self) {
        if self.complete {
            self.selected.record(true, Instant::now());
        } else if self
            .timeout
            .as_ref()
            .is_some_and(|flag| flag.load(Ordering::Acquire))
        {
            self.selected.record(false, Instant::now());
        }
    }
}
