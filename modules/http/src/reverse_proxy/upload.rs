//! Keep exactly one decoded batch across the response-head handoff. The
//! transport schedules this writer independently of downstream response credit.
use super::{
    Exchange, ExchangeContext, ExchangePoll, UpstreamBody, gateway_error, multiplexed, request,
};
use crate::Header;
use std::io::{self, Read, Write};
use std::sync::{Arc, Mutex};
use std::task::Waker;

#[derive(Default)]
pub(super) struct RequestBody {
    pub(super) output: Vec<u8>,
    pub(super) sent: usize,
    pub(super) remaining: Option<usize>,
    pub(super) chunked: bool,
    pub(super) ended: bool,
    pub(super) trailers: Vec<Header>,
}

impl RequestBody {
    pub(super) fn buffered_bytes(&self) -> usize {
        self.output.capacity() + crate::exchange::trailer_bytes(&self.trailers)
    }

    pub(super) fn chunk(&mut self, bytes: &[u8]) -> Result<(), u16> {
        if bytes.is_empty() || self.ended || !self.trailers.is_empty() {
            return Err(400);
        }
        if let Some(n) = &mut self.remaining {
            *n = n.checked_sub(bytes.len()).ok_or(400u16)?;
        }
        if self.chunked {
            // Charge a drained batch for its payload and both CRLFs. Adding
            // the second CRLF separately could double an entire DATA batch.
            // Amortize growth for many tiny chunks received in one read.
            let framed = bytes.len() + bytes.len().ilog(16) as usize + 5;
            if self.output.is_empty() || framed >= self.output.capacity() {
                self.output.reserve_exact(framed);
            } else {
                self.output.reserve(framed);
            }
            write!(self.output, "{:x}\r\n", bytes.len()).expect("write to Vec");
            self.output.extend_from_slice(bytes);
            self.output.extend_from_slice(b"\r\n");
        } else {
            #[cfg(any(windows, target_os = "linux"))]
            if bytes.len() > 8192 && self.output.is_empty() {
                #[cfg(windows)]
                if bytes.len() == crate::v1::SOCKET_CHUNK && self.output.capacity() < bytes.len() {
                    let batch = super::UPLOAD_BATCH.take();
                    if batch.capacity() != 0 {
                        self.output = batch;
                    }
                }
                self.output.reserve_exact(bytes.len());
            }
            self.output.extend_from_slice(bytes);
        }
        Ok(())
    }

    pub(super) fn trailers(&mut self, mut fields: Vec<Header>) -> Result<(), u16> {
        if self.ended || !self.trailers.is_empty() {
            return Err(400);
        }
        request::filter_trailers(&mut fields)?;
        self.trailers = fields;
        Ok(())
    }

    pub(super) fn finish(&mut self) -> Result<(), u16> {
        if self.ended {
            return Ok(());
        }
        if self.remaining.is_some_and(|n| n != 0) {
            return Err(400);
        }
        if self.chunked {
            let fields: usize = self
                .trailers
                .iter()
                .map(|h| h.name.len() + h.value.len() + 4)
                .sum();
            self.output.reserve_exact(b"0\r\n\r\n".len() + fields);
            self.output.extend_from_slice(b"0\r\n");
            for Header { name, value } in std::mem::take(&mut self.trailers) {
                write!(self.output, "{name}: {value}\r\n").expect("write to Vec");
            }
            self.output.extend_from_slice(b"\r\n");
        }
        self.ended = true;
        Ok(())
    }

    pub(super) fn send_trailers(&mut self, io: &multiplexed::Stream) -> io::Result<()> {
        let fields: Vec<_> = self
            .trailers
            .iter()
            .map(|h| (h.name.as_bytes(), h.value.as_bytes()))
            .collect();
        io.send_trailers(&fields)?;
        self.trailers = Vec::new();
        Ok(())
    }

    pub(super) fn write(
        &mut self,
        write: impl FnOnce(&[u8]) -> io::Result<usize>,
    ) -> io::Result<()> {
        if self.sent < self.output.len() {
            let n = write(&self.output[self.sent..])?;
            if n == 0 {
                return Err(io::ErrorKind::WriteZero.into());
            }
            self.sent += n;
            if self.sent < self.output.len() {
                return Err(io::ErrorKind::Interrupted.into());
            }
            self.output.clear();
            self.sent = 0;
        }
        Ok(())
    }
}

pub(super) enum Destination {
    Http1(Arc<Mutex<UpstreamBody>>),
    Multiplexed(Arc<multiplexed::Stream>),
}

pub(super) struct Reader<T>(pub(super) Arc<Mutex<T>>);

impl<T: Read> Read for Reader<T> {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).read(out)
    }
}

pub(super) struct Upload {
    body: RequestBody,
    destination: Destination,
    response_timeout_ms: Option<u64>,
}

impl Upload {
    // After a successful early response the final upload flush can still
    // block. Keep the same route timeout when ownership leaves the relay.
    pub(super) fn take(relay: &mut super::Relay, destination: Destination) -> Box<Self> {
        Box::new(Self {
            body: std::mem::take(&mut relay.upload),
            destination,
            response_timeout_ms: relay.proxy_response_timeout_ms(),
        })
    }
}

impl Exchange for Upload {
    fn chunk(&mut self, bytes: &[u8]) -> Result<(), u16> {
        self.body.chunk(bytes)
    }

    fn trailers(&mut self, fields: Vec<Header>) -> Result<(), u16> {
        self.body.trailers(fields)
    }

    fn buffered_bytes(&self) -> usize {
        self.body.buffered_bytes()
    }

    fn large_http2_uploads(&self) -> bool {
        matches!(&self.destination, Destination::Multiplexed(stream) if stream.is_http2())
    }

    fn uses_proxy_timeouts(&self) -> bool {
        true
    }

    fn proxy_response_timeout_ms(&self) -> Option<u64> {
        self.response_timeout_ms
    }

    fn poll(
        &mut self,
        _: &ExchangeContext,
        _: &Waker,
        complete: bool,
    ) -> Result<ExchangePoll, u16> {
        if complete {
            self.body.finish()?;
        }
        let (result, deadline) = match &self.destination {
            Destination::Http1(shared) => {
                let mut reader = shared.lock().unwrap_or_else(|e| e.into_inner());
                let reading = reader.read_blocked;
                let socket = &mut reader.socket.as_mut().expect("duplex upstream").connection;
                let result = self
                    .body
                    .write(|bytes| socket.write(bytes))
                    .and_then(|_| socket.flush());
                let blocked = matches!(&result, Err(e) if e.kind() == io::ErrorKind::WouldBlock);
                if blocked {
                    socket.set_interest_once(reading, true);
                }
                reader.write_blocked = blocked;
                (result, None)
            }
            Destination::Multiplexed(stream) => {
                let result = self.body.write(|bytes| stream.write(bytes)).and_then(|_| {
                    if !complete {
                        stream.flush()
                    } else if self.body.trailers.is_empty() {
                        stream.shutdown()
                    } else {
                        self.body.send_trailers(stream)
                    }
                });
                // The stream independently arms blocked reads and writes.
                // Rearming both here could spin on backpressured response DATA.
                let deadline = match &result {
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => stream.deadline(),
                    _ => None,
                };
                (result, deadline)
            }
        };
        match result {
            Ok(()) => Ok(ExchangePoll::Receive),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => Ok(ExchangePoll::Yield),
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => Ok(ExchangePoll::Wait(deadline)),
            Err(e) => Err(gateway_error(e)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn chunked_upload_fits_one_full_batch_plus_framing() {
        let mut body = RequestBody {
            remaining: Some(8192),
            chunked: true,
            output: Vec::with_capacity(256),
            ..Default::default()
        };
        body.chunk(&[b'x'; 8192]).unwrap();
        assert_eq!(body.output.len(), 8192 + b"2000\r\n\r\n".len());
        assert_eq!(body.buffered_bytes(), body.output.len());
        body.finish().unwrap();
        assert!(body.output.ends_with(b"\r\n0\r\n\r\n"));
        assert_eq!(body.buffered_bytes(), body.output.len());
    }

    #[test]
    fn chunked_upload_reserves_the_final_section_once() {
        let mut body = RequestBody {
            chunked: true,
            output: Vec::with_capacity(1024),
            ..Default::default()
        };
        body.trailers(vec![Header {
            name: "X-Check".into(),
            value: "x".repeat(1100),
        }])
        .unwrap();
        body.finish().unwrap();
        assert!(body.output.starts_with(b"0\r\nx-check: "));
        assert!(body.output.ends_with(b"\r\n\r\n"));
        assert_eq!(body.buffered_bytes(), body.output.len());
    }
}
