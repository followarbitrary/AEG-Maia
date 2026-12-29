//! RFC 9114 stream roles and frame sequencing. Inputs are contiguous QUIC
//! stream fragments. Neither DATA nor unknown frame payloads are retained.

use super::{headers, qpack};
use crate::rate::Bucket;
use crate::{HttpConfig, Request};
use aeg_maia::net::quic::{put, varint};
use std::borrow::Cow;
use std::collections::{BTreeSet, VecDeque};
use std::task::Waker;
use std::time::Instant;

pub(super) mod upstream;

const STREAM_CREATION_ERROR: u64 = 0x103;
pub(super) const CLOSED_CRITICAL_STREAM: u64 = 0x104;
const FRAME_UNEXPECTED: u64 = 0x105;
const FRAME_ERROR: u64 = 0x106;
const EXCESSIVE_LOAD: u64 = 0x107;
const ID_ERROR: u64 = 0x108;
const SETTINGS_ERROR: u64 = 0x109;
const MISSING_SETTINGS: u64 = 0x10a;
const QPACK_DECOMPRESSION_FAILED: u64 = 0x200;
const QPACK_ENCODER_STREAM_ERROR: u64 = 0x201;
const QPACK_DECODER_STREAM_ERROR: u64 = 0x202;

const DATA: u64 = 0;
const HEADERS: u64 = 1;
const CANCEL_PUSH: u64 = 3;
const SETTINGS: u64 = 4;
const PUSH_PROMISE: u64 = 5;
const GOAWAY: u64 = 7;
const MAX_PUSH_ID: u64 = 13;
// RFC 9220 §3 setting identifier.
const ENABLE_CONNECT_PROTOCOL: u64 = 8;

const MAX_SETTINGS_BYTES: u64 = 4096;
pub(super) const DATA_BATCH: usize = 8192;

fn frame(kind: u64, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(payload.len() + 9);
    put(kind, &mut out);
    put(payload.len() as u64, &mut out);
    out.extend_from_slice(payload);
    out
}

/// Initial control stream bytes, including the unidirectional stream type.
pub(super) fn settings(max_header_bytes: usize, blocked_streams: u8, websocket: bool) -> Vec<u8> {
    settings_with_capacity(
        max_header_bytes,
        qpack::MAX_CAPACITY,
        blocked_streams,
        websocket,
    )
}

fn settings_with_capacity(
    max_header_bytes: usize,
    capacity: usize,
    blocked_streams: u8,
    websocket: bool,
) -> Vec<u8> {
    let mut payload = vec![1];
    put(capacity as u64, &mut payload);
    payload.extend([7, blocked_streams, 6]);
    put(max_header_bytes as u64, &mut payload);
    if websocket {
        put(ENABLE_CONNECT_PROTOCOL, &mut payload);
        put(1, &mut payload);
    }
    let mut out = vec![0];
    out.extend(frame(SETTINGS, &payload));
    out
}

pub(super) fn goaway(stream_id: u64) -> Vec<u8> {
    let mut payload = Vec::new();
    put(stream_id, &mut payload);
    frame(GOAWAY, &payload)
}

pub(super) fn data_size(len: usize) -> usize {
    len + 2 + usize::from(len >= 64)
}

/// Write a bounded body read directly into the stream buffer.
/// Its length always fits in a one- or two-byte QUIC integer.
pub(super) fn append_data(out: &mut VecDeque<u8>, bytes: &[u8]) {
    let len = bytes.len();
    assert!(len <= DATA_BATCH);
    out.reserve_exact(data_size(len));
    out.push_back(DATA as u8);
    if len < 64 {
        out.push_back(len as u8);
    } else {
        out.extend((0x4000 | len as u16).to_be_bytes());
    }
    out.extend(bytes);
}

#[cfg(test)]
pub(super) fn data(bytes: &[u8]) -> Vec<u8> {
    frame(DATA, bytes)
}

pub(super) fn headers(fields: &[(&[u8], &[u8])]) -> Vec<u8> {
    frame(HEADERS, &qpack::encode(fields))
}

// Keep the QPACK allocation. Append the frame prefix in the spare tail,
// then rotate just the prefix around the ring, regardless of section size.
fn header_block(mut section: Vec<u8>) -> VecDeque<u8> {
    let len = section.len();
    section.reserve_exact(5);
    section.push(HEADERS as u8);
    put(len as u64, &mut section);
    let mut out = VecDeque::from(section);
    out.rotate_right(out.len() - len);
    out
}

pub(super) fn continue_response() -> VecDeque<u8> {
    header_block(qpack::encode(&[(b":status", b"100")]))
}

#[derive(Default)]
struct Frames {
    // At most one partially received QUIC integer (stream type, frame type
    // or length). Non-minimal encodings are valid at the HTTP/3 layer.
    partial: [u8; 8],
    used: usize,
    kind: Option<u64>,
    remaining: u64,
    // Bounded HEADERS, control fields or a partial QPACK instruction.
    block: Vec<u8>,
}

impl Frames {
    fn number(&mut self, input: &mut &[u8]) -> Option<u64> {
        if self.used == 0 {
            if let Some(n) = varint(input) {
                return Some(n);
            }
        }
        while let Some((&byte, rest)) = input.split_first() {
            *input = rest;
            self.partial[self.used] = byte;
            self.used += 1;
            if let Some(n) = varint(&mut &self.partial[..self.used]) {
                self.used = 0;
                return Some(n);
            }
        }
        None
    }

    /// Return the current frame's type and remaining payload length. After a
    /// split header the caller sees None only when all input was consumed.
    fn header(&mut self, input: &mut &[u8]) -> Option<(u64, u64)> {
        if self.kind.is_none() {
            self.kind = self.number(input);
        }
        let kind = self.kind?;
        if self.remaining == 0 {
            self.remaining = self.number(input)?;
        }
        Some((kind, self.remaining))
    }

    fn take<'a>(&mut self, input: &mut &'a [u8], limit: usize) -> &'a [u8] {
        let len = self.remaining.min(input.len().min(limit) as u64) as usize;
        let (fragment, rest) = input.split_at(len);
        *input = rest;
        self.remaining -= len as u64;
        if self.remaining == 0 {
            self.kind = None;
        }
        fragment
    }

    fn collect<'a>(&mut self, input: &mut &'a [u8]) -> Option<Cow<'a, [u8]>> {
        let fragment = self.take(input, usize::MAX);
        if self.remaining == 0 && self.block.is_empty() {
            return Some(Cow::Borrowed(fragment));
        }
        self.block.extend_from_slice(fragment);
        (self.remaining == 0).then(|| Cow::Owned(std::mem::take(&mut self.block)))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Error {
    Connection(u64),
    Http(u16),
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Event<'a> {
    Head(Request, Option<u64>),
    Data(&'a [u8]),
    Trailers(Vec<crate::Header>),
}

#[derive(Default, PartialEq, Eq)]
enum Phase {
    #[default]
    Head,
    Body,
    WebSocket,
    Trailers,
}

#[derive(Default)]
pub(super) struct RequestStream {
    pub(super) id: u64,
    // Retain the original unwrapped count with this stream's HEADERS bytes.
    // Recomputing it on wakeup could select a different wrap.
    blocked: Option<u64>,
    frames: Frames,
    phase: Phase,
    length: Option<u64>,
    received: u64,
}

impl RequestStream {
    pub(super) fn new(id: u64) -> Self {
        Self {
            id,
            ..Self::default()
        }
    }

    pub(super) fn blocked(&self) -> bool {
        self.blocked.is_some()
    }

    pub(super) fn content_length(&self) -> Option<u64> {
        self.length
    }

    pub(super) fn buffered_bytes(&self) -> usize {
        self.frames.block.capacity()
    }

    /// The caller leaves this suffix in QUIC. Keep the current DATA frame
    /// open, even when the offered slice included its last byte. A retry
    /// resumes the payload without metering the frame a second time.
    pub(super) fn defer_data(&mut self, bytes: usize) {
        debug_assert!(self.phase == Phase::WebSocket);
        if bytes != 0 {
            self.frames.kind = Some(DATA);
            self.frames.remaining += bytes as u64;
        }
    }

    /// Supply the previously returned head to check a possible trailer
    /// section. Stop after each application event so uploads can back off.
    /// DATA borrows the input until the caller consumes its receive buffer.
    #[cfg(test)]
    fn next<'a>(
        &mut self,
        input: &mut &'a [u8],
        config: &HttpConfig,
        request: Option<&Request>,
    ) -> Result<Option<Event<'a>>, Error> {
        self.next_at(
            input,
            config,
            request,
            &mut Control::default(),
            Instant::now(),
            Waker::noop(),
        )
    }

    pub(super) fn next_at<'a>(
        &mut self,
        input: &mut &'a [u8],
        config: &HttpConfig,
        request: Option<&Request>,
        control: &mut Control,
        now: Instant,
        waker: &Waker,
    ) -> Result<Option<Event<'a>>, Error> {
        use Error::{Connection, Http};
        if let Some(required) = self.blocked {
            if required > control.decoder.insert_count() {
                return Ok(None);
            }
            self.blocked = None;
            let block = std::mem::take(&mut self.frames.block);
            return self
                .section(&block, required, config, request, control)
                .map(Some);
        }
        let limits = &mut control.limits;
        // An empty DATA or ignored extension still consumes a scheduling slot.
        for _ in 0..32 {
            let new = self.frames.remaining == 0;
            let Some((kind, left)) = self.frames.header(input) else {
                break;
            };
            if new {
                limits.frame(now, config, kind, left).map_err(Connection)?;
            }
            match kind {
                // A tunnel has no cumulative HTTP entity limit. The WebSocket
                // decoder applies max_body_bytes to each reassembled message.
                DATA if self.phase == Phase::WebSocket => {
                    let part = self.frames.take(input, DATA_BATCH);
                    if !part.is_empty() {
                        return Ok(Some(Event::Data(part)));
                    }
                }
                HEADERS if self.phase == Phase::WebSocket => return Err(Http(400)),
                DATA if self.phase == Phase::Body => {
                    let total = self.received.checked_add(left).ok_or(Http(413))?;
                    if total > config.max_body_bytes as u64 {
                        return Err(Http(413));
                    }
                    if self.length.is_some_and(|n| total > n) {
                        return Err(Http(400));
                    }
                    let part = self.frames.take(input, DATA_BATCH);
                    if !part.is_empty() {
                        self.received += part.len() as u64;
                        return Ok(Some(Event::Data(part)));
                    }
                }
                HEADERS if self.phase != Phase::Trailers => {
                    // Huffman codes use at most 30 bits per decoded byte.
                    // Reject oversized encodings before retaining the block.
                    let limit = (config.max_header_bytes as u64)
                        .saturating_mul(4)
                        .saturating_add(16);
                    if left > limit {
                        return Err(Http(431));
                    }
                    // Charge actual fragments once, even when the header is
                    // split or the complete payload has not arrived yet.
                    limits
                        .compressed(now, config, input.len().min(left as usize))
                        .map_err(Connection)?;
                    let Some(block) = self.frames.collect(input) else {
                        return Ok(None);
                    };
                    let required = control
                        .decoder
                        .required(&block)
                        .map_err(|_| Connection(QPACK_DECOMPRESSION_FAILED))?;
                    if required > control.decoder.insert_count() {
                        let limit = usize::from(config.http3_qpack_blocked_streams);
                        if control.blocked.len() >= limit {
                            return Err(Connection(QPACK_DECOMPRESSION_FAILED));
                        }
                        control.blocked.push(Waiter {
                            id: self.id,
                            required,
                            waker: waker.clone(),
                        });
                        self.blocked = Some(required);
                        self.frames.block = block.into_owned();
                        return Ok(None);
                    }
                    return self
                        .section(&block, required, config, request, control)
                        .map(Some);
                }
                // Also reject reserved HTTP/2 frame types 2, 6, 8 and 9.
                0..=9 | MAX_PUSH_ID => return Err(Connection(FRAME_UNEXPECTED)),
                _ => {
                    self.frames.take(input, usize::MAX);
                }
            }
            if input.is_empty() {
                break;
            }
        }
        Ok(None)
    }

    fn section(
        &mut self,
        block: &[u8],
        required: u64,
        config: &HttpConfig,
        request: Option<&Request>,
        control: &mut Control,
    ) -> Result<Event<'static>, Error> {
        use Error::{Connection, Http};
        let fields = control
            .decoder
            .decode(block, required, config.max_header_bytes)
            .map_err(|e| match e {
                qpack::Error::Invalid => Connection(QPACK_DECOMPRESSION_FAILED),
                qpack::Error::TooLarge => Http(431),
            })?;
        // Acknowledge decompression independently of HTTP validation.
        if required != 0 {
            qpack::put_integer(&mut control.feedback, 0x80, 7, self.id);
        }
        if self.phase == Phase::Head {
            let (head, length) =
                headers::request(fields, config, control.advertised_connect).map_err(Http)?;
            self.phase = if head.method == "CONNECT" {
                Phase::WebSocket
            } else {
                Phase::Body
            };
            self.length = length;
            Ok(Event::Head(head, length))
        } else {
            let trailers = headers::trailers(fields, request.ok_or(Http(400))?).map_err(Http)?;
            self.phase = Phase::Trailers;
            Ok(Event::Trailers(trailers))
        }
    }

    /// Only a clean FIN triggers the length checks. A QUIC reset drops this
    /// parser and any upload sink without completing the message.
    pub(super) fn finish(&self) -> Result<(), Error> {
        if self.frames.kind.is_some() || self.frames.used != 0 {
            return Err(Error::Connection(FRAME_ERROR));
        }
        if self.phase == Phase::Head || self.length.is_some_and(|n| n != self.received) {
            return Err(Error::Http(400));
        }
        Ok(())
    }
}

// One burst per connection, independent of UDP batch size or stream churn.
#[derive(Default)]
pub(super) struct Limits {
    pub(super) streams: Bucket,
    pub(super) resets: Bucket,
    frames: Bucket,
    control: Bucket,
    qpack: Bucket,
}

impl Limits {
    fn frame(&mut self, now: Instant, c: &HttpConfig, kind: u64, len: u64) -> Result<(), u64> {
        self.frames
            .charge(now, c.max_frames_per_sec, 1, EXCESSIVE_LOAD)?;
        if kind != HEADERS && (kind != DATA || len == 0) {
            self.control
                .charge(now, c.max_control_frames_per_sec, 1, EXCESSIVE_LOAD)?;
        }
        Ok(())
    }

    fn compressed(&mut self, now: Instant, c: &HttpConfig, len: usize) -> Result<(), u64> {
        self.qpack.charge(
            now,
            c.max_qpack_bytes_per_sec,
            u32::try_from(len).map_err(|_| EXCESSIVE_LOAD)?,
            EXCESSIVE_LOAD,
        )
    }
}

struct Waiter {
    id: u64,
    required: u64,
    waker: Waker,
}

/// One compression context per connection. Only the blocked stream owns
/// the encoded section and charges it to its own admission lease.
pub(crate) struct Control {
    pub(super) limits: Limits,
    decoder: qpack::Decoder,
    pub(super) encoder: qpack::Encoder,
    pub(super) instructions: Vec<u8>,
    pub(super) feedback: Vec<u8>,
    blocked: Vec<Waiter>,
    critical: [bool; 4],
    settings: bool,
    // The local setting controls request decoding, independently of the peer's.
    pub(super) advertised_connect: bool,
    // Only the upstream client consumes the peer's extended CONNECT setting.
    upstream: bool,
    connect_enabled: bool,
    max_push_id: Option<u64>,
    pub(super) goaway: Option<u64>,
    pub(super) shutdown: bool,
    pub(super) max_field_section_size: u64,
}

impl Default for Control {
    fn default() -> Self {
        Self {
            limits: Limits::default(),
            decoder: Default::default(),
            encoder: Default::default(),
            instructions: Vec::new(),
            feedback: Vec::new(),
            blocked: Vec::new(),
            critical: [false; 4],
            settings: false,
            advertised_connect: false,
            upstream: false,
            connect_enabled: false,
            max_push_id: None,
            goaway: None,
            shutdown: false,
            max_field_section_size: u64::MAX,
        }
    }
}

impl Control {
    pub(super) fn buffered_bytes(&self) -> usize {
        self.encoder.buffered_bytes()
            + self.decoder.buffered_bytes()
            + self.instructions.capacity()
            + self.feedback.capacity()
            + self.blocked.capacity() * size_of::<Waiter>()
    }

    pub(super) fn cancel(&mut self, id: u64) {
        self.blocked.retain(|entry| entry.id != id);
        qpack::put_integer(&mut self.feedback, 0x40, 6, id);
    }

    pub(super) fn queued_bytes(&self) -> usize {
        use aeg_maia::net::quic::Output;
        let mut bytes = self.buffered_bytes();
        for out in [&self.instructions, &self.feedback] {
            bytes += Output::queued_capacity(out.len()).saturating_sub(out.capacity());
        }
        bytes
    }

    pub(super) fn response_headers(
        &mut self,
        id: u64,
        fields: &[(&[u8], &[u8])],
        available: usize,
    ) -> VecDeque<u8> {
        // Near the worker limit avoid allocating optional compression state:
        // two table capacities for entries and deque slots, one for pending
        // references, and up to two for the growing instruction buffer.
        if available < 5 * qpack::MAX_CAPACITY {
            return header_block(qpack::encode(fields));
        }
        header_block(self.encoder.encode(id, fields, &mut self.instructions))
    }

    fn instructions(
        &mut self,
        encoder: bool,
        mut bytes: &[u8],
        config: &HttpConfig,
        now: Instant,
    ) -> Result<usize, u64> {
        let original = bytes.len();
        let before = self.decoder.insert_count();
        while !bytes.is_empty() {
            // With zero advertised QPACK capacity the only legal encoder
            // instruction is Set Dynamic Table Capacity(0), a single byte.
            if self.upstream && encoder && bytes[0] != 0x20 {
                return Err(QPACK_ENCODER_STREAM_ERROR);
            }
            let used = if encoder {
                self.decoder
                    .instruction(bytes)
                    .map_err(|_| QPACK_ENCODER_STREAM_ERROR)?
            } else {
                self.encoder
                    .instruction(bytes)
                    .map_err(|_| QPACK_DECODER_STREAM_ERROR)?
            };
            let Some(used) = used else { break };
            self.limits.control.charge(
                now,
                config.max_control_frames_per_sec,
                1,
                EXCESSIVE_LOAD,
            )?;
            bytes = &bytes[used..];
        }
        let received = self.decoder.insert_count();
        if received != before {
            // Report each insertion exactly once, before a subsequent section
            // acknowledgment can also advance the peer's Known Received Count.
            qpack::put_integer(&mut self.feedback, 0, 6, received - before);
            self.blocked.retain(|entry| {
                if entry.required > received {
                    return true;
                }
                entry.waker.wake_by_ref();
                false
            });
        }
        Ok(original - bytes.len())
    }

    fn apply(
        &mut self,
        kind: u64,
        mut payload: &[u8],
        config: &HttpConfig,
        now: Instant,
    ) -> Result<(), u64> {
        if kind == SETTINGS {
            let mut seen = BTreeSet::new();
            let (mut capacity, mut blocked) = (0, 0);
            while !payload.is_empty() {
                // The frame already paid for one entry (or empty SETTINGS).
                if !seen.is_empty() {
                    self.limits.control.charge(
                        now,
                        config.max_control_frames_per_sec,
                        1,
                        EXCESSIVE_LOAD,
                    )?;
                }
                let id = varint(&mut payload).ok_or(FRAME_ERROR)?;
                let value = varint(&mut payload).ok_or(FRAME_ERROR)?;
                if !seen.insert(id) || matches!(id, 0 | 2..=5) {
                    return Err(SETTINGS_ERROR);
                }
                match id {
                    1 => capacity = value,
                    6 => self.max_field_section_size = value,
                    7 => blocked = value,
                    ENABLE_CONNECT_PROTOCOL if value > 1 => return Err(SETTINGS_ERROR),
                    ENABLE_CONNECT_PROTOCOL => self.connect_enabled = value == 1,
                    _ => {}
                }
            }
            self.encoder.configure(capacity, blocked);
            self.settings = true;
            return Ok(());
        }
        let id = varint(&mut payload).ok_or(FRAME_ERROR)?;
        if !payload.is_empty() {
            return Err(FRAME_ERROR);
        }
        match kind {
            GOAWAY if self.upstream && id % 4 != 0 => return Err(ID_ERROR),
            MAX_PUSH_ID if self.upstream => return Err(FRAME_UNEXPECTED),
            GOAWAY if self.goaway.is_none_or(|previous| id <= previous) => self.goaway = Some(id),
            MAX_PUSH_ID if self.max_push_id.is_none_or(|previous| id >= previous) => {
                self.max_push_id = Some(id);
            }
            // No PUSH_PROMISE was ever made, so no push ID can be cancelled.
            _ => return Err(ID_ERROR),
        }
        Ok(())
    }
}

#[derive(Default)]
pub(crate) struct UniStream {
    kind: Option<u64>,
    frames: Frames,
}

impl UniStream {
    pub(super) fn buffered_bytes(&self) -> usize {
        self.frames.block.capacity()
    }

    pub(super) fn critical(&self) -> bool {
        matches!(self.kind, Some(0 | 2 | 3))
    }

    #[cfg(test)]
    fn feed(&mut self, input: &[u8], fin: bool, control: &mut Control) -> Result<(), u64> {
        self.feed_at(input, fin, control, &HttpConfig::default(), Instant::now())
    }

    // A reset before the next poll still needs the type (RFC 9114 §6.2).
    // In that case, leave the stream payload untouched.
    pub(super) fn read_type(
        &mut self,
        input: &mut &[u8],
        control: &mut Control,
    ) -> Result<(), u64> {
        if self.kind.is_none() {
            let Some(kind) = self.frames.number(input) else {
                // A stream may close before even its type has arrived.
                return Ok(());
            };
            self.kind = Some(kind);
            if kind == 1
                || (self.critical()
                    && std::mem::replace(&mut control.critical[kind as usize], true))
            {
                return Err(STREAM_CREATION_ERROR);
            }
        }
        Ok(())
    }

    pub(super) fn feed_at(
        &mut self,
        mut input: &[u8],
        fin: bool,
        control: &mut Control,
        config: &HttpConfig,
        now: Instant,
    ) -> Result<(), u64> {
        self.read_type(&mut input, control)?;
        match self.kind {
            Some(0) => self.control(input, control, config, now)?,
            Some(kind @ (2 | 3)) => {
                control.limits.compressed(now, config, input.len())?;
                // Most instructions are contiguous. Only retain an incomplete
                // suffix, bounded by the parser's integer and literal limits.
                let partial = &mut self.frames.block;
                if partial.is_empty() {
                    let used = control.instructions(kind == 2, input, config, now)?;
                    partial.extend_from_slice(&input[used..]);
                } else {
                    partial.extend_from_slice(input);
                    let used = control.instructions(kind == 2, partial, config, now)?;
                    if used != 0 {
                        *partial = partial[used..].to_vec();
                    }
                }
            }
            _ => return Ok(()), // Unknown stream types are discarded.
        }
        if fin {
            return Err(CLOSED_CRITICAL_STREAM);
        }
        Ok(())
    }

    fn control(
        &mut self,
        mut input: &[u8],
        control: &mut Control,
        config: &HttpConfig,
        now: Instant,
    ) -> Result<(), u64> {
        while !input.is_empty() {
            let new = self.frames.remaining == 0;
            let Some((kind, left)) = self.frames.header(&mut input) else {
                break;
            };
            if new {
                control.limits.frame(now, config, kind, left)?;
            }
            if !control.settings && kind != SETTINGS {
                return Err(MISSING_SETTINGS);
            }
            match kind {
                SETTINGS if control.settings => return Err(FRAME_UNEXPECTED),
                SETTINGS if left > MAX_SETTINGS_BYTES => return Err(EXCESSIVE_LOAD),
                CANCEL_PUSH | GOAWAY | MAX_PUSH_ID if left > 8 => return Err(FRAME_ERROR),
                SETTINGS | CANCEL_PUSH | GOAWAY | MAX_PUSH_ID => {
                    if let Some(payload) = self.frames.collect(&mut input) {
                        control.apply(kind, &payload, config, now)?;
                    }
                }
                DATA | HEADERS | PUSH_PROMISE | 2 | 6 | 8 | 9 => return Err(FRAME_UNEXPECTED),
                _ => {
                    self.frames.take(&mut input, usize::MAX);
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use Error::{Connection, Http};

    fn head(length: Option<&[u8]>) -> Vec<u8> {
        let mut fields: Vec<(&[u8], &[u8])> = vec![
            (b":method", b"POST"),
            (b":scheme", b"https"),
            (b":authority", b"example.test"),
            (b":path", b"/upload"),
        ];
        if let Some(value) = length {
            fields.push((b"content-length", value));
        }
        headers(&fields)
    }

    fn parse(bytes: &[u8], fragment: usize) -> Result<(Request, Vec<u8>, bool), Error> {
        let config = HttpConfig::default();
        let mut stream = RequestStream::default();
        let mut request = None;
        let mut body = Vec::new();
        let mut trailers = false;
        for mut input in bytes.chunks(fragment) {
            while let Some(event) = stream.next(&mut input, &config, request.as_ref())? {
                match event {
                    Event::Head(head, _) => request = Some(head),
                    Event::Data(data) => {
                        assert!((1..=DATA_BATCH).contains(&data.len()));
                        body.extend_from_slice(data);
                    }
                    Event::Trailers(_) => trailers = true,
                }
            }
            assert!(input.is_empty());
        }
        stream.finish()?;
        assert_eq!(stream.buffered_bytes(), 0);
        Ok((request.unwrap(), body, trailers))
    }

    #[test]
    fn only_fragmented_field_sections_allocate_an_assembly_buffer() {
        let mut frames = Frames::default();
        let mut input = &b"\x01\x03abc\x01\x03d"[..];
        assert_eq!(frames.header(&mut input), Some((HEADERS, 3)));
        assert!(matches!(
            frames.collect(&mut input),
            Some(Cow::Borrowed(b"abc"))
        ));
        assert_eq!(frames.header(&mut input), Some((HEADERS, 3)));
        assert!(frames.collect(&mut input).is_none());
        assert_eq!(frames.block, b"d");
        let mut tail = &b"ef"[..];
        assert!(matches!(frames.collect(&mut tail), Some(Cow::Owned(bytes)) if bytes == b"def"));
        assert_eq!(frames.block.capacity(), 0);
    }

    #[test]
    fn split_headers_data_trailers_and_extensions_in_every_position() {
        let extension = frame(1 << 31, &[0; 87]);
        let bytes = [
            extension.clone(),
            head(Some(b"67")),
            extension.clone(),
            data(b"abc"),
            data(&[]),
            data(&[1; 64]),
            extension.clone(),
            headers(&[(b"digest", b"ok")]),
            extension,
        ]
        .concat();
        for size in 1..=bytes.len() {
            let (req, body, trailers) = parse(&bytes, size).unwrap();
            assert_eq!(req.uri, "/upload");
            assert_eq!(body, [b"abc".as_slice(), &[1; 64]].concat());
            assert!(trailers);
        }
    }

    #[test]
    fn data_writes_reuse_reserved_space_and_match_the_general_encoder() {
        let mut out = VecDeque::with_capacity(DATA_BATCH + 4);
        let capacity = out.capacity();
        for len in [0, 1, 63, 64, DATA_BATCH - 3, DATA_BATCH] {
            let bytes = vec![42; len];
            out.push_back(7);
            append_data(&mut out, &bytes);
            assert_eq!(out.capacity(), capacity);
            assert_eq!(out.pop_front(), Some(7));
            assert_eq!(out, data(&bytes));
            out.clear();
        }
    }

    #[test]
    fn data_is_delivered_before_frame_end_and_in_bounded_batches() {
        let mut stream = RequestStream::default();
        let config = HttpConfig::default();
        let bytes = [head(None), data(&[42; 30_000])].concat();
        let mut input = &bytes[..bytes.len() - 1];
        let Some(Event::Head(req, None)) = stream.next(&mut input, &config, None).unwrap() else {
            panic!("expected head");
        };
        let payload = &bytes[bytes.len() - 30_000..];
        let mut received = 0;
        while let Some(Event::Data(part)) = stream.next(&mut input, &config, Some(&req)).unwrap() {
            assert!(part.len() <= DATA_BATCH);
            assert_eq!(part.as_ptr(), payload[received..].as_ptr());
            received += part.len();
        }
        assert_eq!(received, 29_999);
        assert_eq!(stream.buffered_bytes(), 0);
        assert_eq!(stream.finish(), Err(Connection(FRAME_ERROR)));
        assert_eq!(
            stream.next(&mut &[42][..], &config, Some(&req)),
            Ok(Some(Event::Data(&[42])))
        );
        stream.finish().unwrap();
    }

    #[test]
    fn truncated_frames_invalid_compression_and_excess_data_are_distinguished() {
        assert_eq!(parse(&[], 1), Err(Http(400)));
        for suffix in [&[0x40][..], &[0], &[0, 1], &[0x21, 2, 0], &[1, 2, 0]] {
            assert_eq!(
                parse(&[&head(None)[..], suffix].concat(), 1),
                Err(Connection(FRAME_ERROR))
            );
        }
        assert_eq!(
            parse(&frame(HEADERS, &[1, 0]), 1),
            Err(Connection(QPACK_DECOMPRESSION_FAILED))
        );
        assert_eq!(parse(&head(Some(b"1")), 1), Err(Http(400)));
        assert_eq!(
            parse(&[head(Some(b"3")), data(b"ab"), data(b"cd")].concat(), 1),
            Err(Http(400))
        );
        let mut oversized = vec![HEADERS as u8];
        put(1 << 40, &mut oversized);
        assert_eq!(parse(&oversized, 1), Err(Http(431)));
        assert_eq!(parse(&[head(None), oversized].concat(), 1), Err(Http(431)));
        let mut prefix = head(None);
        prefix.push(DATA as u8);
        put(1 << 40, &mut prefix);
        assert_eq!(parse(&prefix, 1), Err(Http(413)));
        let large = headers(&[(b"x", &[b'x'; 16384])]);
        assert_eq!(parse(&large, 128), Err(Http(431)));
    }

    #[test]
    fn unexpected_frames_and_forbidden_trailers_are_rejected() {
        for kind in [
            DATA,
            2,
            CANCEL_PUSH,
            SETTINGS,
            PUSH_PROMISE,
            6,
            GOAWAY,
            8,
            9,
            MAX_PUSH_ID,
        ] {
            assert_eq!(
                parse(&frame(kind, &[]), 1),
                Err(Connection(FRAME_UNEXPECTED))
            );
        }
        for extra in [headers(&[]), data(&[])] {
            let bytes = [head(None), headers(&[]), extra].concat();
            assert_eq!(parse(&bytes, 1), Err(Connection(FRAME_UNEXPECTED)));
        }
        let bytes = [head(None), headers(&[(b"host", b"replaced.test")])].concat();
        assert_eq!(parse(&bytes, 1), Err(Http(400)));
    }

    #[test]
    fn settings_and_control_are_incremental_and_apply_monotone_limits() {
        assert_eq!(
            settings(128, 16, false),
            [0, 4, 8, 1, 0x50, 0, 7, 16, 6, 0x40, 0x80]
        );
        let bytes = [
            settings(65536, 0, false),
            frame(0x21, &[0; 8192]),
            frame(MAX_PUSH_ID, &[0]),
            frame(MAX_PUSH_ID, &[3]),
            goaway(128),
            goaway(4),
        ]
        .concat();
        let mut control = Control::default();
        let mut stream = UniStream::default();
        for fragment in bytes.chunks(1) {
            stream.feed(fragment, false, &mut control).unwrap();
            assert!(stream.buffered_bytes() <= 16);
        }
        assert_eq!(control.max_field_section_size, 65536);
        assert_eq!(control.goaway, Some(4));
        assert_eq!(control.max_push_id, Some(3));
        assert_eq!(stream.feed(&goaway(5), false, &mut control), Err(ID_ERROR));
    }

    #[test]
    fn control_stream_rejects_invalid_settings_frames_and_unsolicited_pushes() {
        let parse = |bytes: &[u8]| UniStream::default().feed(bytes, false, &mut Control::default());
        assert_eq!(parse(&[0, 0x21, 0]), Err(MISSING_SETTINGS));
        assert_eq!(parse(&[0, 4, 0, 4, 0]), Err(FRAME_UNEXPECTED));
        assert_eq!(parse(&[0, 4, 1, 6]), Err(FRAME_ERROR));
        assert_eq!(parse(&[0, 4, 4, 6, 1, 6, 2]), Err(SETTINGS_ERROR));
        assert_eq!(parse(&[0, 4, 2, 0x21, 0]), Ok(()));
        assert_eq!(parse(&[0, 4, 2, 8, 1]), Ok(()));
        assert_eq!(parse(&[0, 4, 2, 8, 2]), Err(SETTINGS_ERROR));
        assert_eq!(parse(&[0, 4, 0x50, 1]), Err(EXCESSIVE_LOAD));
        for id in [0, 2, 3, 4, 5] {
            assert_eq!(parse(&[0, 4, 2, id, 1]), Err(SETTINGS_ERROR));
        }
        for kind in [0, 1, 2, 5, 6, 8, 9] {
            assert_eq!(parse(&[0, 4, 0, kind, 0]), Err(FRAME_UNEXPECTED));
        }
        assert_eq!(parse(&[0, 4, 0, 7, 2, 0, 0]), Err(FRAME_ERROR));
        assert_eq!(parse(&[0, 4, 0, 3, 1, 0]), Err(ID_ERROR));
        assert_eq!(parse(&[0, 4, 0, 13, 1, 1, 13, 1, 0]), Err(ID_ERROR));
    }

    #[test]
    fn critical_stream_roles_are_unique_and_cannot_end() {
        let mut control = Control::default();
        for kind in [0, 2, 3] {
            let mut stream = UniStream::default();
            stream.feed(&[0x40], false, &mut control).unwrap();
            assert!(!stream.critical());
            stream.feed(&[kind], false, &mut control).unwrap();
            assert!(stream.critical());
            assert_eq!(
                stream.feed(&[], true, &mut control),
                Err(CLOSED_CRITICAL_STREAM)
            );
            assert_eq!(
                UniStream::default().feed(&[kind], false, &mut control),
                Err(STREAM_CREATION_ERROR)
            );
        }
        assert_eq!(
            UniStream::default().feed(&[1], false, &mut control),
            Err(STREAM_CREATION_ERROR)
        );
        for bytes in [&[0xc0][..], &[0x21, 1, 2, 3], &[0x40, 0x21, 0]] {
            UniStream::default()
                .feed(bytes, true, &mut control)
                .unwrap();
        }
    }

    #[test]
    fn invalid_encoder_and_decoder_instructions_have_distinct_errors() {
        let mut control = Control::default();
        let mut encoder = UniStream::default();
        encoder.feed(&[2, 0x20, 0x20], false, &mut control).unwrap();
        assert_eq!(
            encoder.feed(&[0x21, 0x00], false, &mut control),
            Err(QPACK_ENCODER_STREAM_ERROR)
        );
        let mut decoder = UniStream::default();
        decoder.feed(&[3, 0x40, 0x7f], false, &mut control).unwrap();
        decoder.feed(&[0x80, 1], false, &mut control).unwrap();
        assert_eq!(
            decoder.feed(&[0x80], false, &mut control),
            Err(QPACK_DECODER_STREAM_ERROR)
        );
    }

    #[test]
    fn wrapping_a_section_reuses_its_allocation_at_each_length_boundary() {
        for len in [3, 63, 64, 16383, 16384] {
            let mut section = Vec::with_capacity(len + 32);
            section.extend((0..len).map(|i| i as u8));
            let expected = frame(HEADERS, &section);
            let allocation = section.as_ptr();
            let block = header_block(section);
            assert_eq!(block, expected);
            let (first, second) = block.as_slices();
            assert!(first.as_ptr() == allocation || second.as_ptr() == allocation);
        }
    }

    #[test]
    fn continue_is_an_interim_headers_frame() {
        let bytes = Vec::from(continue_response());
        let mut input = &bytes[..];
        assert_eq!(varint(&mut input), Some(HEADERS));
        assert_eq!(varint(&mut input), Some(input.len() as u64));
        assert_eq!(
            qpack::decode(input, 42).unwrap(),
            [(b":status".into(), b"100".to_vec())]
        );
    }
}
