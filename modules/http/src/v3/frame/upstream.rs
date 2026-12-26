//! HTTP/3 framing for ordinary and extended CONNECT streams. Reuse the
//! server's frame, control and QPACK parsers with the client stream roles.
use super::*;
use crate::reverse_proxy::multiplexed::{response_trailers, validate_fields};
use crate::types::MAX_RESPONSE_HEADER_BYTES;
use std::io::{self, ErrorKind};
use std::sync::LazyLock;

#[cfg(test)]
mod tests;

const INVALID: ErrorKind = ErrorKind::InvalidData;
pub(in crate::v3) static LIMITS: LazyLock<HttpConfig> = LazyLock::new(HttpConfig::default);

/// Independent field sections need no dynamic table. With capacity zero
/// both local QPACK streams can be omitted (RFC 9204 §4.2).
pub(in crate::v3) fn preface() -> Vec<u8> {
    settings_with_capacity(MAX_RESPONSE_HEADER_BYTES, 0, 0, false)
}

impl Control {
    pub(in crate::v3) fn upstream() -> Self {
        Self {
            upstream: true,
            ..Self::default()
        }
    }

    pub(in crate::v3) fn accepting(&self) -> bool {
        self.goaway.is_none()
    }

    pub(in crate::v3) fn ready(&self, size: u64, extended: bool) -> io::Result<bool> {
        if !self.settings {
            return Ok(false);
        }
        if (extended && !self.connect_enabled) || size > self.max_field_section_size {
            return Err(INVALID.into());
        }
        Ok(true)
    }
}

#[derive(Default)]
pub(in crate::v3) struct Response {
    pub(in crate::v3) extended: bool,
    frames: Frames,
    phase: Phase,
    interim: u8,
    trailers: Vec<crate::Header>,
    // Retain at most one read past HEADERS or the caller's DATA allowance.
    input: Vec<u8>,
    offset: usize,
    end: usize,
    eof: bool,
}

#[derive(Debug)]
pub(in crate::v3) enum Reply {
    Head(qpack::Fields),
    Data(usize),
}

impl Response {
    pub(in crate::v3) fn new(extended: bool) -> Self {
        Self {
            extended,
            ..Self::default()
        }
    }

    pub(in crate::v3) fn buffered_bytes(&self) -> usize {
        self.input.capacity()
            + self.frames.block.capacity()
            + crate::exchange::trailer_bytes(&self.trailers)
    }

    pub(in crate::v3) fn established(&self) -> bool {
        self.phase == Phase::WebSocket
    }

    pub(in crate::v3) fn awaiting_head(&self) -> bool {
        self.phase == Phase::Head
    }

    pub(in crate::v3) fn can_send_data(&self) -> bool {
        !self.extended || self.established()
    }

    pub(in crate::v3) fn take_trailers(&mut self) -> Vec<crate::Header> {
        std::mem::take(&mut self.trailers)
    }

    pub(in crate::v3) fn has_trailers(&self) -> bool {
        self.phase == Phase::Trailers
    }

    fn section(&mut self, fields: qpack::Fields) -> io::Result<Option<qpack::Fields>> {
        if self.phase == Phase::Body {
            self.trailers = response_trailers(fields)?;
            self.phase = Phase::Trailers;
            return Ok(None);
        }
        let Some(((name, value), rest)) = fields.split_first() else {
            return Err(INVALID.into());
        };
        if name.as_ref() != b":status" || value.len() != 3 || !value.iter().all(u8::is_ascii_digit)
        {
            return Err(INVALID.into());
        }
        match value[0] {
            b'1' if value != b"101" && self.interim < 8 => {
                validate_fields(rest, false)?;
                self.interim += 1;
                return Ok(None);
            }
            b'2' if self.extended => self.phase = Phase::WebSocket,
            b'2'..=b'5' => self.phase = Phase::Body,
            _ => return Err(INVALID.into()),
        }
        // The proxy validates all final response fields.
        Ok(Some(fields))
    }

    fn refill(&mut self, read: &mut impl FnMut(&mut [u8]) -> io::Result<usize>) -> io::Result<()> {
        if self.offset == self.end && !self.eof {
            self.input.resize(DATA_BATCH, 0);
            let count = read(&mut self.input)?;
            self.offset = 0;
            self.end = count;
            self.eof = count == 0;
        }
        Ok(())
    }

    pub(in crate::v3) fn receive(
        &mut self,
        control: &mut Control,
        mut read: impl FnMut(&mut [u8]) -> io::Result<usize>,
        out: &mut [u8],
        waker: &Waker,
    ) -> io::Result<Reply> {
        let now = Instant::now();
        // Empty frames, ignored extensions and fragmented reads all consume
        // a turn. Re-schedule only if this budget stopped a progressing read.
        for _ in 0..32 {
            self.refill(&mut read)?;
            if self.eof {
                if self.phase == Phase::Head || self.frames.used != 0 || self.frames.kind.is_some()
                {
                    return Err(ErrorKind::UnexpectedEof.into());
                }
                return Ok(Reply::Data(0));
            }
            let mut input = &self.input[self.offset..self.end];
            let new = self.frames.remaining == 0;
            let Some((kind, left)) = self.frames.header(&mut input) else {
                self.offset = self.end;
                continue;
            };
            if new {
                control
                    .limits
                    .frame(now, &LIMITS, kind, left)
                    .map_err(|_| INVALID)?;
            }
            match kind {
                HEADERS if matches!(self.phase, Phase::Head | Phase::Body) => {
                    if left > (MAX_RESPONSE_HEADER_BYTES * 4 + 16) as u64 {
                        return Err(INVALID.into());
                    }
                    control
                        .limits
                        .compressed(now, &LIMITS, input.len().min(left as usize))
                        .map_err(|_| INVALID)?;
                    let block = self.frames.collect(&mut input);
                    self.offset = self.end - input.len();
                    let Some(block) = block else { continue };
                    let fields = control
                        .decoder
                        .decode(&block, 0, MAX_RESPONSE_HEADER_BYTES)
                        .map_err(|_| INVALID)?;
                    let Some(head) = self.section(fields)? else {
                        continue;
                    };
                    if self.established() {
                        // FIN on the successful response HEADERS cannot open a
                        // tunnel. A coalesced first DATA frame stays buffered.
                        match self.refill(&mut read) {
                            Err(e) if e.kind() == ErrorKind::WouldBlock => {}
                            result => result?,
                        }
                        if self.eof {
                            return Err(ErrorKind::UnexpectedEof.into());
                        }
                    }
                    return Ok(Reply::Head(head));
                }
                DATA if matches!(self.phase, Phase::Body | Phase::WebSocket) => {
                    let part = self.frames.take(&mut input, out.len());
                    self.offset = self.end - input.len();
                    if !part.is_empty() {
                        out[..part.len()].copy_from_slice(part);
                        return Ok(Reply::Data(part.len()));
                    }
                }
                // No push was permitted. DATA before a final head, trailers on
                // a tunnel and HTTP/2 reserved frame types are also invalid.
                0..=9 | MAX_PUSH_ID => return Err(INVALID.into()),
                _ => {
                    self.frames.take(&mut input, usize::MAX);
                    self.offset = self.end - input.len();
                }
            }
        }
        waker.wake_by_ref();
        Err(ErrorKind::WouldBlock.into())
    }
}
