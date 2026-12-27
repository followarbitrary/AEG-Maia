//! An ordinary upstream exchange owns one stream. Request and response
//! bodies are transferred incrementally under the downstream worker's budget.
use super::{ExchangePoll, Opening, Permit, Relay, Stream, StreamResponse, gateway_error};
use crate::reverse_proxy::{Destination, Selection, Upload, local_pressure};
use std::io::{self, ErrorKind, Read};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

impl Opening {
    pub(super) fn upload_drained(&self, relay: &Relay) -> bool {
        relay.upload.ended
            && relay.upload.output.is_empty()
            && relay.upload.trailers.is_empty()
            && !self.flushing
    }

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
        if let Err(e) = relay.upload.write(|bytes| io.write(bytes)) {
            return blocked(e);
        }
        // A successful write can leave part of the last DATA frame in
        // QUIC. Keep a writer until it drains, even if a response arrives
        // while downstream flow control prevents any response reads.
        self.flushing = true;
        let result = if relay.upload.ended && !relay.upload.trailers.is_empty() {
            relay.upload.send_trailers(io)
        } else {
            io.flush()
        };
        if let Err(e) = result {
            return blocked(e);
        }
        self.flushing = false;
        if relay.upload.ended {
            relay.upload.output = Vec::new();
            // The next poll can now send an empty END_STREAM/FIN if
            // the terminal HEADERS did not already close this half.
            Ok(ExchangePoll::Yield)
        } else {
            io.interest(true, false);
            io.maintain_quic()?;
            Ok(ExchangePoll::Receive)
        }
    }

    pub(super) fn http_response(&mut self, relay: &mut Relay) -> Result<ExchangePoll, u16> {
        let upload_drained = self.upload_drained(relay);
        let reply = self.reply.as_mut().unwrap();
        // A gRPC trailers-only response is one terminal HEADERS section.
        // Verify EOF before committing it, never append an empty DATA frame.
        let trailers_only = reply.headers.iter().any(|h| h.name == "grpc-status")
            && reply
                .headers
                .iter()
                .any(|h| h.name == "content-type" && crate::types::grpc_type(&h.value));
        if trailers_only {
            if reply.length.is_some_and(|n| n != 0) {
                return Err(502);
            }
            reply.length = Some(0);
        }
        let io = self.stream.as_ref().unwrap();
        let duplex = reply.status < 300
            && !trailers_only
            && !relay.decoder.head_request
            && crate::response::allows_body(reply.status)
            && !upload_drained;
        // With a concurrent upload, the peer can wait for the next request
        // message before sending its trailing HEADERS. Expose all DATA now,
        // count the declared length here and end downstream only at EOF.
        let length = if duplex { None } else { reply.length };
        let body = crate::response::send_body(reply.status, length, relay.decoder.head_request);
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
            if reply.trailers.is_some() || io.has_trailers() {
                veto.store(true, Ordering::Relaxed);
            }
        }
        let reply = self.reply.take().unwrap();
        if !body || relay.selected.is_none() {
            if let Some(attempt) = relay.selected.take() {
                attempt.report(reply.status < 500, Instant::now());
            }
            let mut length = reply.length;
            if relay.forward_trailers
                && io.has_trailers()
                && !relay.decoder.head_request
                && crate::response::allows_body(reply.status)
            {
                let fields = io.take_trailers();
                if !fields.is_empty() {
                    let mut slot = crate::ResponseTrailers::default();
                    slot.declare(reply.trailers.unwrap_or_default());
                    slot.set(fields);
                    relay.trailers = Some(slot);
                    length = None;
                }
            }
            self.stream = None;
            return Ok(ExchangePoll::Ready {
                buffered_bytes: 0,
                response: StreamResponse::new(reply.status, reply.headers, length, io::empty()),
            });
        }
        io.maintain_quic()?;
        let mut selected = relay.selected.take().unwrap();
        if reply.status >= 500 {
            selected.record(false, Instant::now());
        } else if selected.managed() {
            relay.body_timeout = Some(Arc::default());
        }
        let stream = self.stream.take().unwrap();
        let (buffered_bytes, trailers_possible) = stream.response_info();
        let stream = if duplex {
            let stream = Arc::new(stream);
            relay.continuation = Some(Box::new(Upload {
                body: std::mem::take(&mut relay.upload),
                destination: Destination::Multiplexed(stream.clone()),
            }));
            ResponseStream::Duplex(stream)
        } else {
            ResponseStream::Exclusive(stream)
        };
        // A short response often arrives in the same read as its head.
        // Only omit the slot when the protocol has already ruled out trailers.
        let trailers = (relay.forward_trailers && (trailers_possible || reply.trailers.is_some()))
            .then(crate::ResponseTrailers::default);
        relay.trailers = trailers.clone();
        if let (Some(slot), Some(names)) = (&mut relay.trailers, reply.trailers) {
            slot.declare(names);
        }
        Ok(ExchangePoll::Ready {
            buffered_bytes,
            response: StreamResponse::new(
                reply.status,
                reply.headers,
                length,
                Body {
                    stream,
                    trailers,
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

// Stream already holds a reference to its connection. Share ownership of the
// stream itself only when the upload outlives the response head.
enum ResponseStream {
    Exclusive(Stream),
    Duplex(Arc<Stream>),
}

impl std::ops::Deref for ResponseStream {
    type Target = Stream;

    fn deref(&self) -> &Stream {
        match self {
            Self::Exclusive(io) => io,
            Self::Duplex(io) => io,
        }
    }
}

struct Body {
    stream: ResponseStream,
    trailers: Option<crate::ResponseTrailers>,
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
        if (self.trailers.is_some() || self.cache_veto.is_some()) && self.stream.has_trailers() {
            if let Some(veto) = &self.cache_veto {
                veto.store(true, Ordering::Relaxed);
            }
            if let Some(slot) = self.trailers.take() {
                slot.set(self.stream.take_trailers());
            }
        }
    }

    fn pull(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if let Some(last) = self.last {
            self.finish()?;
            out[0] = last;
            return Ok(1);
        }
        if self.remaining == Some(0) {
            self.finish()?;
            return Ok(0);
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
        if *remaining == 0 && matches!(self.stream, ResponseStream::Exclusive(_)) {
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
                // Read already armed the reader. Never clear a concurrent writer.
                ErrorKind::WouldBlock | ErrorKind::Interrupted => {}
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
            self.selected.complete(true, Instant::now());
        } else if self
            .timeout
            .as_ref()
            .is_some_and(|flag| flag.load(Ordering::Acquire))
        {
            self.selected.complete(false, Instant::now());
        }
    }
}
