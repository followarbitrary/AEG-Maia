//! RFC 6455 §§5–8 server framing without negotiated extensions.

use super::Message;
use std::mem;

const FIN: u8 = 0x80;
const MASK: u8 = 0x80;
const CONTINUATION: u8 = 0;
pub(crate) const TEXT: u8 = 1;
pub(crate) const BINARY: u8 = 2;
pub(crate) const CLOSE: u8 = 8;
pub(crate) const PING: u8 = 9;
pub(crate) const PONG: u8 = 10;

const PROTOCOL_ERROR: u16 = 1002;
pub(super) const INVALID_UTF8: u16 = 1007;
const TOO_LARGE: u16 = 1009;
const INTERNAL_ERROR: u16 = 1011;

/// Each completed wire frame yields one event, even an empty fragment.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Event {
    Message(Message),
    Ping(Vec<u8>),
    Pong(Vec<u8>),
    Close(Vec<u8>),
    Fragment,
}

/// Common header and fragmentation state for native and proxied sessions.
/// Payload bytes remain borrowed and are never modified.
#[derive(Default)]
pub(super) struct FrameReader {
    header: [u8; 14],
    filled: usize,
    remaining: usize,
    offset: usize,
    // The message type survives empty fragments and interleaved controls.
    kind: Option<u8>,
    pub(super) message_bytes: usize,
}

/// A slice of one frame. A split header yields its first chunk once complete,
/// even if the first payload byte has yet to arrive.
pub(super) struct Chunk<'a> {
    /// Continuations inherit the message opcode.
    pub(super) op: u8,
    pub(super) fin: bool,
    pub(super) first: bool,
    pub(super) last: bool,
    pub(super) offset: usize,
    pub(super) payload: &'a [u8],
    mask: [u8; 4],
}

impl Chunk<'_> {
    pub(super) fn decoded(&self) -> impl ExactSizeIterator<Item = u8> + '_ {
        self.payload
            .iter()
            .enumerate()
            .map(|(i, b)| b ^ self.mask[(self.offset + i) & 3])
    }
}

impl FrameReader {
    pub(super) fn at_boundary(&self) -> bool {
        self.filled == 0
    }

    pub(super) fn in_progress(&self) -> bool {
        !self.at_boundary() || self.kind.is_some()
    }

    fn fill(&mut self, input: &mut &[u8], end: usize) -> bool {
        if self.filled < end {
            let n = input.len().min(end - self.filled);
            self.header[self.filled..self.filled + n].copy_from_slice(&input[..n]);
            self.filled += n;
            *input = &input[n..];
        }
        self.filled >= end
    }

    fn begin(&mut self, input: &mut &[u8], masked: bool, limit: usize) -> Result<bool, u16> {
        if !self.fill(input, 2) {
            return Ok(false);
        }
        let first = self.header[0];
        let op = first & 0x0f;
        let tag = self.header[1] & 0x7f;
        if first & 0x70 != 0 || (self.header[1] & MASK != 0) != masked {
            return Err(PROTOCOL_ERROR);
        }
        let valid = match op {
            CONTINUATION => self.kind.is_some(),
            TEXT | BINARY => self.kind.is_none(),
            CLOSE | PING | PONG => first & FIN != 0 && tag <= 125 && !(op == CLOSE && tag == 1),
            _ => false,
        };
        if !valid {
            return Err(PROTOCOL_ERROR);
        }
        let prefix = match tag {
            126 => 4,
            127 => 10,
            _ => 2,
        };
        if !self.fill(input, prefix) {
            return Ok(false);
        }
        let length = match tag {
            126 => u16::from_be_bytes([self.header[2], self.header[3]]) as u64,
            127 => u64::from_be_bytes(self.header[2..10].try_into().expect("eight length bytes")),
            _ => tag as u64,
        };
        if (tag == 126 && length < 126)
            || (tag == 127 && !(65536..=i64::MAX as u64).contains(&length))
        {
            return Err(PROTOCOL_ERROR);
        }
        if op < CLOSE && length > limit.saturating_sub(self.message_bytes) as u64 {
            return Err(TOO_LARGE);
        }
        if !self.fill(input, prefix + if masked { 4 } else { 0 }) {
            return Ok(false);
        }
        if matches!(op, TEXT | BINARY) {
            self.kind = Some(op);
        }
        self.remaining = length as usize;
        self.offset = 0;
        Ok(true)
    }

    pub(super) fn read<'a>(
        &mut self,
        input: &mut &'a [u8],
        masked: bool,
        limit: usize,
    ) -> Result<Option<Chunk<'a>>, u16> {
        let first = self.remaining == 0;
        if first && !self.begin(input, masked, limit)? {
            return Ok(None);
        }
        let mut mask = [0; 4];
        if masked {
            mask.copy_from_slice(&self.header[self.filled - 4..self.filled]);
        }
        let op = self.header[0] & 0x0f;
        let n = input.len().min(self.remaining);
        let (payload, rest) = input.split_at(n);
        let chunk = Chunk {
            op: if op == CONTINUATION {
                self.kind.expect("validated continuation")
            } else {
                op
            },
            fin: self.header[0] & FIN != 0,
            first,
            last: n == self.remaining,
            offset: self.offset,
            payload,
            mask,
        };
        *input = rest;
        self.offset += n;
        self.remaining -= n;
        if op < CLOSE {
            // The full length was checked against the cumulative limit in begin().
            self.message_bytes += n;
            if chunk.fin && chunk.last {
                self.kind = None;
                self.message_bytes = 0;
            }
        }
        if chunk.last {
            self.filled = 0;
        }
        Ok(Some(chunk))
    }
}

pub(super) fn validate_close(payload: &[u8]) -> Result<(), u16> {
    match payload {
        [] => Ok(()),
        [a, b, reason @ ..] if valid_close_code(u16::from_be_bytes([*a, *b])) => {
            std::str::from_utf8(reason)
                .map(|_| ())
                .map_err(|_| INVALID_UTF8)
        }
        _ => Err(PROTOCOL_ERROR),
    }
}

/// A UTF-8 scalar may span reads or frames. Accept incomplete suffixes only.
pub(super) fn utf8_prefix(bytes: &[u8]) -> Result<usize, u16> {
    match std::str::from_utf8(bytes) {
        Ok(_) => Ok(bytes.len()),
        Err(e) if e.error_len().is_none() => Ok(e.valid_up_to()),
        Err(_) => Err(INVALID_UTF8),
    }
}

#[derive(Default)]
pub(crate) struct Decoder {
    reader: FrameReader,
    message: Vec<u8>,
    valid_prefix: usize,
    control: Vec<u8>,
}

impl Decoder {
    pub(crate) fn buffered_bytes(&self) -> usize {
        self.message.capacity() + self.control.capacity()
    }

    pub(crate) fn message_bytes(&self) -> usize {
        self.reader.message_bytes
    }

    pub(crate) fn trim_spare(&mut self) {
        self.message.shrink_to_fit();
        self.control.shrink_to_fit();
    }

    pub(crate) fn in_progress(&self) -> bool {
        self.reader.in_progress()
    }

    /// Consume up to one frame, advancing the slice even on partial input.
    /// An error is terminal and gives the close code to send the peer.
    pub(crate) fn read(
        &mut self,
        input: &mut &[u8],
        max_message_bytes: usize,
    ) -> Result<Option<Event>, u16> {
        let Some(chunk) = self.reader.read(input, true, max_message_bytes)? else {
            return Ok(None);
        };
        let (buf, limit) = if chunk.op >= CLOSE {
            (&mut self.control, 125)
        } else {
            (&mut self.message, max_message_bytes)
        };
        // Grow geometrically with received bytes only, even for a large
        // announced frame. Each frame restarts its own masking key at zero.
        let len = buf
            .len()
            .checked_add(chunk.payload.len())
            .ok_or(TOO_LARGE)?;
        if len > limit {
            return Err(TOO_LARGE);
        }
        if len > buf.capacity() {
            let target = buf.capacity().saturating_mul(2).max(len).min(limit);
            buf.try_reserve_exact(target - buf.len())
                .map_err(|_| INTERNAL_ERROR)?;
        }
        buf.extend(chunk.decoded());
        if chunk.op == TEXT && (!chunk.fin || !chunk.last) {
            self.valid_prefix += utf8_prefix(&buf[self.valid_prefix..])?;
        }
        if !chunk.last {
            return Ok(None);
        }
        let event = match chunk.op {
            PING => Event::Ping(mem::take(buf)),
            PONG => Event::Pong(mem::take(buf)),
            CLOSE => {
                validate_close(buf)?;
                Event::Close(mem::take(buf))
            }
            _ if !chunk.fin => Event::Fragment,
            _ => {
                self.valid_prefix = 0;
                let data = mem::take(buf);
                Event::Message(if chunk.op == TEXT {
                    Message::Text(String::from_utf8(data).map_err(|_| INVALID_UTF8)?)
                } else {
                    Message::Binary(data)
                })
            }
        };
        Ok(Some(event))
    }
}

/// Assigned wire codes and application/private ranges. 1005, 1006 and
/// 1015 are local status indicators and cannot appear in a Close payload.
pub(crate) fn valid_close_code(code: u16) -> bool {
    matches!(code, 1000..=1003 | 1007..=1014 | 3000..=4999)
}

/// Encode a single unmasked server frame. The caller provides a validated
/// message or control payload.
pub(crate) fn encode(opcode: u8, bytes: &[u8]) -> Vec<u8> {
    let mut out = header(opcode, bytes.len(), bytes.len());
    out.extend_from_slice(bytes);
    out
}

/// A zero reserve leaves the payload in its original allocation for vectored I/O.
pub(crate) fn header(opcode: u8, len: usize, reserve: usize) -> Vec<u8> {
    debug_assert!(matches!(opcode, TEXT | BINARY | CLOSE | PING | PONG));
    debug_assert!(opcode < CLOSE || len <= 125);
    let header = match len {
        0..=125 => 2,
        126..=65535 => 4,
        _ => 10,
    };
    let mut out = Vec::with_capacity(header + reserve);
    out.push(FIN | opcode);
    match header {
        2 => out.push(len as u8),
        4 => {
            out.push(126);
            out.extend_from_slice(&(len as u16).to_be_bytes());
        }
        _ => {
            out.push(127);
            out.extend_from_slice(&(len as u64).to_be_bytes());
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    // Short masked client frame with a nonzero mask for each byte position.
    fn frame(first: u8, payload: &[u8]) -> Vec<u8> {
        assert!(payload.len() <= 125);
        let mask = [31, 15, 94, 42];
        let mut wire = vec![first, MASK | payload.len() as u8];
        wire.extend_from_slice(&mask);
        wire.extend(payload.iter().zip(mask.iter().cycle()).map(|(b, k)| b ^ k));
        wire
    }

    fn read(d: &mut Decoder, wire: &[u8]) -> Result<Option<Event>, u16> {
        d.read(&mut &wire[..], 65536)
    }

    #[test]
    fn rfc_hello_at_every_split() {
        let hello = b"\x81\x85\x37\xfa\x21\x3d\x7f\x9f\x4d\x51\x58";
        for split in 0..hello.len() {
            let mut d = Decoder::default();
            let (mut a, mut b) = hello.split_at(split);
            assert_eq!(d.read(&mut a, 5), Ok(None));
            assert!(a.is_empty());
            assert_eq!(d.in_progress(), split != 0);
            assert_eq!(
                d.read(&mut b, 5),
                Ok(Some(Event::Message(Message::Text("Hello".into()))))
            );
            assert!(b.is_empty());
            assert!(!d.in_progress());
            assert_eq!(d.buffered_bytes(), 0);
        }
        assert_eq!(encode(TEXT, b"Hello"), b"\x81\x05Hello");
    }

    #[test]
    fn fragments_and_controls_each_yield_once_and_restart_their_mask() {
        let wire = [
            frame(TEXT, b"A\xf0\x9f"),
            frame(FIN | PING, b"hi"),
            frame(CONTINUATION, b""),
            frame(FIN | PONG, b"\xff"),
            frame(FIN | CONTINUATION, b"\x98\x80"),
            frame(FIN | BINARY, b"\x80"),
        ]
        .concat();
        let mut input = &wire[..];
        let mut d = Decoder::default();
        for event in [
            Event::Fragment,
            Event::Ping(b"hi".to_vec()),
            Event::Fragment,
            Event::Pong(vec![255]),
        ] {
            assert_eq!(d.read(&mut input, 5), Ok(Some(event)));
            assert!(d.in_progress());
            assert_eq!(d.buffered_bytes(), 3);
        }
        assert_eq!(
            d.read(&mut input, 5),
            Ok(Some(Event::Message(Message::Text("A😀".into()))))
        );
        assert!(!d.in_progress());
        assert_eq!(
            d.read(&mut input, 5),
            Ok(Some(Event::Message(Message::Binary(vec![128]))))
        );
        assert!(input.is_empty());
    }

    #[test]
    fn lengths_at_each_boundary_and_split_mask_keys() {
        for (len, prefix) in [
            (0, &[0x82, 0][..]),
            (125, &[0x82, 125]),
            (126, &[0x82, 126, 0, 126]),
            (65535, &[0x82, 126, 255, 255]),
            (65536, &[0x82, 127, 0, 0, 0, 0, 0, 1, 0, 0]),
        ] {
            let payload = (0..len).map(|x| x as u8).collect::<Vec<_>>();
            let out = encode(BINARY, &payload);
            assert_eq!(&out[..prefix.len()], prefix);
            assert_eq!(&out[prefix.len()..], payload);
            let mask = [1, 7, 3, 9];
            let mut wire = prefix.to_vec();
            wire[1] |= MASK;
            wire.extend_from_slice(&mask);
            wire.extend(payload.iter().zip(mask.iter().cycle()).map(|(b, k)| b ^ k));
            let mut d = Decoder::default();
            for mut byte in wire[..prefix.len() + 3].chunks(1) {
                assert_eq!(d.read(&mut byte, len), Ok(None));
                assert!(byte.is_empty());
                assert_eq!(d.buffered_bytes(), 0);
            }
            let mut chunks = wire[prefix.len() + 3..].chunks(509).peekable();
            while let Some(mut chunk) = chunks.next() {
                let event = d.read(&mut chunk, len).unwrap();
                assert!(chunk.is_empty());
                assert!(d.buffered_bytes() <= len);
                if chunks.peek().is_some() {
                    assert_eq!(event, None);
                } else {
                    assert_eq!(
                        event,
                        Some(Event::Message(Message::Binary(payload.clone())))
                    );
                }
            }
        }
    }

    #[test]
    fn limits_apply_to_the_complete_message_before_waiting_for_payload() {
        let mut d = Decoder::default();
        let large = b"\x82\xff\x00\x00\x00\x00\x40\x00\x00\x00\x00\x00\x00\x00";
        assert_eq!(read(&mut Decoder::default(), large), Err(1009));
        assert_eq!(d.read(&mut &large[..], 1 << 30), Ok(None));
        assert_eq!(d.buffered_bytes(), 0);
        assert_eq!(d.read(&mut &b"x"[..], 1 << 30), Ok(None));
        assert_eq!(d.buffered_bytes(), 1);

        let mut d = Decoder::default();
        assert_eq!(
            d.read(&mut &frame(BINARY, b"abc")[..], 3),
            Ok(Some(Event::Fragment))
        );
        assert_eq!(
            d.read(&mut &frame(FIN | PING, &[0; 125])[..], 3),
            Ok(Some(Event::Ping(vec![0; 125])))
        );
        assert_eq!(d.read(&mut &b"\x80\x81"[..], 3), Err(1009));
    }

    #[test]
    fn rejects_bad_wire_headers_before_mask_or_payload() {
        for header in [
            &b"\x81\x00"[..], // unmasked
            b"\xc1\x80",
            b"\xa1\x80",
            b"\x91\x80", // RSV bits
            b"\x83\x80",
            b"\x8b\x80", // reserved opcodes
            b"\x80\x80", // continuation without an open message
            b"\x08\x80",
            b"\x09\x80",
            b"\x0a\x80", // fragmented controls
            b"\x88\x81",
            b"\x89\xfe",
            b"\x8a\xff",
            b"\x82\xfe\x00\x7d", // nonminimal lengths
            b"\x82\xff\x00\x00\x00\x00\x00\x00\xff\xff",
            b"\x82\xff\x80\x00\x00\x00\x00\x00\x00\x00",
        ] {
            assert_eq!(
                read(&mut Decoder::default(), header),
                Err(1002),
                "{header:?}"
            );
        }
        for op in [TEXT, BINARY] {
            let mut d = Decoder::default();
            assert_eq!(read(&mut d, &frame(BINARY, b"")), Ok(Some(Event::Fragment)));
            assert!(d.in_progress());
            assert_eq!(read(&mut d, &frame(FIN | op, b"")), Err(1002));
        }
    }

    #[test]
    fn invalid_utf8_fails_as_soon_as_known() {
        let mut d = Decoder::default();
        assert_eq!(
            read(&mut d, &frame(TEXT, b"\xe2")),
            Ok(Some(Event::Fragment))
        );
        assert_eq!(read(&mut d, &frame(CONTINUATION, b"x")), Err(1007));
        let partial = frame(FIN | TEXT, b"\xffy");
        assert_eq!(read(&mut Decoder::default(), &partial[..7]), Err(1007));
        assert_eq!(
            read(&mut Decoder::default(), &frame(FIN | TEXT, b"\xf0\x9f")),
            Err(1007)
        );
    }

    #[test]
    fn close_code_and_utf8_reason() {
        let close = |data: &[u8]| read(&mut Decoder::default(), &frame(FIN | CLOSE, data));
        assert_eq!(close(b""), Ok(Some(Event::Close(vec![]))));
        assert_eq!(close(b"\x03\xe8\xff"), Err(1007));
        assert_eq!(
            close(b"\x03\xe8bye"),
            Ok(Some(Event::Close(b"\x03\xe8bye".to_vec())))
        );
        for code in [999u16, 1004, 1005, 1006, 1015, 1016, 2999, 5000, 65535] {
            assert_eq!(close(&code.to_be_bytes()), Err(1002));
        }
        for code in [1000u16, 1003, 1007, 1010, 1014, 3000, 4000, 4999] {
            let data = code.to_be_bytes();
            assert_eq!(close(&data), Ok(Some(Event::Close(data.to_vec()))));
        }
    }
}
