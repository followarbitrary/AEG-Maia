//! HTTP/2 frame envelope and wire primitives (RFC 9113 sections 4 and 6).
//! Keep payloads borrowed until a complete, length-checked frame is present.

pub(crate) const PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
pub(super) const MAX_FRAME: usize = 16_384;
pub(super) const MAX_WINDOW: u32 = 0x7fff_ffff;
pub(super) const INITIAL_WINDOW: u32 = 65_535;

pub(super) const DATA: u8 = 0;
pub(super) const HEADERS: u8 = 1;
pub(super) const PRIORITY: u8 = 2;
pub(super) const RST_STREAM: u8 = 3;
pub(super) const SETTINGS: u8 = 4;
pub(super) const PUSH_PROMISE: u8 = 5;
pub(super) const PING: u8 = 6;
pub(super) const GOAWAY: u8 = 7;
pub(super) const WINDOW_UPDATE: u8 = 8;
pub(super) const CONTINUATION: u8 = 9;
pub(super) const END_STREAM: u8 = 1;
pub(super) const ACK: u8 = 1;
pub(super) const END_HEADERS: u8 = 4;
const PADDED: u8 = 8;
const PRIORITIZED: u8 = 32;

pub(super) const NO_ERROR: u32 = 0;
pub(super) const PROTOCOL_ERROR: u32 = 1;
pub(super) const INTERNAL_ERROR: u32 = 2;
pub(super) const FLOW_CONTROL_ERROR: u32 = 3;
pub(super) const SETTINGS_TIMEOUT: u32 = 4;
pub(super) const STREAM_CLOSED: u32 = 5;
pub(super) const FRAME_SIZE_ERROR: u32 = 6;
pub(super) const REFUSED_STREAM: u32 = 7;
pub(super) const CANCEL: u32 = 8;
pub(super) const COMPRESSION_ERROR: u32 = 9;
pub(super) const ENHANCE_YOUR_CALM: u32 = 11;

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Frame<'a> {
    pub kind: u8,
    pub flags: u8,
    pub id: u32,
    pub payload: &'a [u8],
}

pub(super) fn number(input: &[u8]) -> u32 {
    u32::from_be_bytes(input[..4].try_into().expect("checked frame length"))
}

pub(super) fn parse(input: &[u8]) -> Result<Option<Frame<'_>>, u32> {
    if input.len() < 9 {
        return Ok(None);
    }
    let len = (number(input) >> 8) as usize;
    if len > MAX_FRAME {
        return Err(FRAME_SIZE_ERROR);
    }
    let kind = input[3];
    let flags = input[4];
    let id = number(&input[5..]) & MAX_WINDOW;
    match kind {
        DATA | HEADERS | PRIORITY | RST_STREAM | CONTINUATION if id == 0 => {
            return Err(PROTOCOL_ERROR);
        }
        SETTINGS | PING | GOAWAY if id != 0 => return Err(PROTOCOL_ERROR),
        RST_STREAM | WINDOW_UPDATE if len != 4 => return Err(FRAME_SIZE_ERROR),
        SETTINGS if len % 6 != 0 || (flags & ACK != 0 && len != 0) => return Err(FRAME_SIZE_ERROR),
        PING if len != 8 => return Err(FRAME_SIZE_ERROR),
        GOAWAY if len < 8 => return Err(FRAME_SIZE_ERROR),
        PUSH_PROMISE => return Err(PROTOCOL_ERROR),
        _ => {}
    }
    Ok(input.get(9..9 + len).map(|payload| Frame {
        kind,
        flags,
        id,
        payload,
    }))
}

/// Application bytes already received in an incomplete DATA frame. The
/// frame header, Pad Length field and trailing padding earn no upload credit.
pub(super) fn partial_data(input: &[u8]) -> Option<(u32, usize)> {
    if input.len() < 9 || input[3] != DATA {
        return None;
    }
    let payload = &input[9..];
    let bytes = if input[4] & PADDED == 0 {
        payload.len()
    } else {
        let len = (number(input) >> 8) as usize;
        (payload.len().checked_sub(1)?).min(len.saturating_sub(1 + usize::from(payload[0])))
    };
    Some((number(&input[5..]) & MAX_WINDOW, bytes))
}

impl<'a> Frame<'a> {
    /// Remove optional frame metadata. Self-dependency is a stream error,
    /// but the field block still needs to update the HPACK decoder.
    pub(super) fn fragment(&self) -> Result<(&'a [u8], bool), u32> {
        let mut data = self.payload;
        if self.flags & PADDED != 0 {
            let (&padding, rest) = data.split_first().ok_or(PROTOCOL_ERROR)?;
            data = &rest[..rest
                .len()
                .checked_sub(padding as usize)
                .ok_or(PROTOCOL_ERROR)?];
        }
        if self.kind == HEADERS && self.flags & PRIORITIZED != 0 {
            let rest = data.get(5..).ok_or(FRAME_SIZE_ERROR)?;
            return Ok((rest, number(data) & MAX_WINDOW == self.id));
        }
        Ok((data, false))
    }
}

pub(super) fn push(out: &mut Vec<u8>, kind: u8, flags: u8, id: u32, data: &[u8]) {
    debug_assert!(data.len() <= MAX_FRAME && id <= MAX_WINDOW);
    out.extend_from_slice(&(data.len() as u32).to_be_bytes()[1..]);
    out.extend_from_slice(&[kind, flags]);
    out.extend_from_slice(&id.to_be_bytes());
    out.extend_from_slice(data);
}

/// Append the common single-frame response directly to the connection queue.
/// Oversized HPACK sections still use the same CONTINUATION framing below.
pub(super) fn response_headers(
    out: &mut Vec<u8>,
    id: u32,
    end: bool,
    encode: impl FnOnce(&mut Vec<u8>),
) {
    let start = out.len();
    let flags = END_HEADERS | if end { END_STREAM } else { 0 };
    push(out, HEADERS, flags, id, &[]);
    encode(out);
    let len = out.len() - start - 9;
    if len <= MAX_FRAME {
        out[start..start + 3].copy_from_slice(&(len as u32).to_be_bytes()[1..]);
    } else {
        let block = out.split_off(start + 9);
        out.truncate(start);
        headers(out, id, end, &block);
    }
}

pub(super) fn headers(out: &mut Vec<u8>, id: u32, end: bool, block: &[u8]) {
    let mut kind = HEADERS;
    let mut flags = if end { END_STREAM } else { 0 };
    let mut chunks = block.chunks(MAX_FRAME).peekable();
    while let Some(data) = chunks.next() {
        if chunks.peek().is_none() {
            flags |= END_HEADERS;
        }
        push(out, kind, flags, id, data);
        kind = CONTINUATION;
        flags = 0;
    }
}

pub(super) fn reset(out: &mut Vec<u8>, id: u32, reason: u32) {
    push(out, RST_STREAM, 0, id, &reason.to_be_bytes());
}

pub(super) fn goaway(out: &mut Vec<u8>, last: u32, reason: u32) {
    let mut data = [0; 8];
    data[..4].copy_from_slice(&last.to_be_bytes());
    data[4..].copy_from_slice(&reason.to_be_bytes());
    push(out, GOAWAY, 0, 0, &data);
}

pub(super) fn credit(out: &mut Vec<u8>, id: u32, bytes: usize) {
    if bytes != 0 {
        push(out, WINDOW_UPDATE, 0, id, &(bytes as u32).to_be_bytes());
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn waits_for_every_payload_byte_and_masks_the_reserved_bit() {
        let mut wire = Vec::new();
        push(&mut wire, DATA, END_STREAM, 1, b"hello");
        wire[5] |= 128;
        for n in 0..wire.len() {
            assert_eq!(parse(&wire[..n]), Ok(None));
        }
        assert_eq!(
            parse(&wire),
            Ok(Some(Frame {
                kind: DATA,
                flags: END_STREAM,
                id: 1,
                payload: b"hello"
            }))
        );
        assert_eq!(parse(&[0, 64, 1, 0, 0, 0, 0, 0, 1]), Err(FRAME_SIZE_ERROR));
    }

    #[test]
    fn padding_and_priority_are_not_part_of_the_field_block() {
        let mut frame = Frame {
            kind: HEADERS,
            flags: PADDED | PRIORITIZED,
            id: 3,
            payload: b"\x02\x80\0\0\x01\x10x\0\0",
        };
        assert_eq!(frame.fragment(), Ok((b"x".as_slice(), false)));
        frame.payload = b"\x02\0\0\0\x03\x10x\0\0";
        assert_eq!(frame.fragment(), Ok((b"x".as_slice(), true)));
        frame.payload = b"\x07\0";
        assert_eq!(frame.fragment(), Err(PROTOCOL_ERROR));
        frame.payload = b"\0\0\0";
        assert_eq!(frame.fragment(), Err(FRAME_SIZE_ERROR));
    }

    #[test]
    fn in_place_response_matches_framing_after_queued_bytes() {
        for len in [1, 127, MAX_FRAME, MAX_FRAME + 1, 2 * MAX_FRAME + 5] {
            for end in [false, true] {
                let block: Vec<_> = (0..len).map(|n| n as u8).collect();
                let mut expected = b"queued".to_vec();
                let mut wire = expected.clone();
                headers(&mut expected, 9, end, &block);
                response_headers(&mut wire, 9, end, |out| out.extend_from_slice(&block));
                assert_eq!(wire, expected);
            }
        }
    }

    #[test]
    fn response_splits_before_exceeding_the_default_peer_frame_size() {
        let mut wire = vec![];
        headers(&mut wire, 9, true, &vec![1; MAX_FRAME + 1]);
        let first = parse(&wire).unwrap().unwrap();
        assert_eq!(
            (first.kind, first.flags, first.payload.len()),
            (HEADERS, END_STREAM, MAX_FRAME)
        );
        let second = parse(&wire[MAX_FRAME + 9..]).unwrap().unwrap();
        assert_eq!(
            (second.kind, second.flags, second.id, second.payload.len()),
            (CONTINUATION, END_HEADERS, 9, 1)
        );
    }
}
