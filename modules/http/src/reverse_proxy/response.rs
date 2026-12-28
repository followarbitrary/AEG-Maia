//! Decode one upstream exchange. The downstream encoder owns all framing.

use super::request::hop_by_hop;
use crate::types::{is_token, valid_header_value};
use crate::v1::parser::{HeadFields, parse_parameters};
use crate::websocket::handshake;
use crate::{Header, Http1BodyHint, HttpContext};
use std::io::{self, ErrorKind, Read};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

const BLOCK: usize = 8192;
// Reuse the space needed for the fixed-length counter.
const INLINE: usize = size_of::<u64>();
const INITIAL_CHUNK_BUFFER: usize = 1024;
const MAX_HEAD: usize = 16 * 1024;
const MAX_FIELDS: usize = 64;
const READ_BUDGET: usize = 8;
const CHUNKS_PER_READ: usize = 64;

thread_local! {
    // The downstream HTTP/1 encoder has consumed these fields. Same strict
    // limits as the request parser: four scrubbed slots per worker thread.
    static SPARE_FIELDS: std::cell::Cell<Vec<Header>> =
        const { std::cell::Cell::new(Vec::new()) };

    // Only the proxy's core sockets read into this buffer. The decoder
    // consumes the initialized prefix before returning to the caller.
    static UPSTREAM_READ: std::cell::RefCell<[u8; BLOCK]> =
        const { std::cell::RefCell::new([0; BLOCK]) };
}

pub(super) fn take_fields() -> HeadFields {
    HeadFields::new(SPARE_FIELDS.take())
}

pub(crate) fn recycle_fields(fields: Vec<Header>) {
    SPARE_FIELDS.set(crate::v1::parser::recycled_fields(fields));
}

#[derive(Debug)]
pub(super) struct Head {
    pub(super) status: u16,
    pub(super) headers: Vec<Header>,
    pub(super) length: Option<u64>,
    pub(super) declaration: String,
    // The cache sees only the forwarded fields and decoded payload.
    cache_veto: bool,
    nominated: Vec<String>,
}

#[derive(Clone, Copy)]
enum Phase {
    Head,
    Upgraded,
    Fixed(u64),
    Inline {
        body: [u8; INLINE],
        pos: u8,
        len: u8,
    },
    UntilClose,
    Size,
    Chunk(u64),
    ChunkEnd,
    Trailers,
    Done,
    Failed,
}

pub(super) struct Decoder {
    pub(super) head_request: bool,
    persistent: bool,
    phase: Phase,
    interim: usize,
    metadata: usize,
    trailers: usize,
    capture: Option<crate::ResponseTrailers>,
    nominated: Vec<String>,
    wire: Vec<u8>,
    growth: Option<Arc<AtomicUsize>>,
    cache_veto: Option<Arc<AtomicBool>>,
    start: usize,
    scanned: usize,
}

fn invalid() -> io::Error {
    io::Error::new(ErrorKind::InvalidData, "invalid upstream HTTP response")
}

impl Decoder {
    pub(super) fn new(head: bool) -> Self {
        Self {
            head_request: head,
            persistent: true,
            phase: Phase::Head,
            interim: 0,
            metadata: 0,
            trailers: 0,
            capture: None,
            nominated: Vec::new(),
            wire: Vec::new(),
            growth: None,
            cache_veto: None,
            start: 0,
            scanned: 0,
        }
    }

    pub(super) fn capture_trailers(&mut self) -> Option<crate::ResponseTrailers> {
        if !matches!(self.phase, Phase::Size) {
            return None;
        }
        self.capture = Some(crate::ResponseTrailers::default());
        self.capture.clone()
    }

    pub(super) fn prepare_cache(&mut self, veto: Arc<AtomicBool>) {
        self.cache_veto = Some(veto);
    }

    fn veto_cache(&mut self) {
        if let Some(veto) = self.cache_veto.take() {
            veto.store(true, Ordering::Relaxed);
        }
    }

    pub(super) fn buffered_bytes(&self) -> usize {
        match self.phase {
            Phase::Inline { .. } => INLINE,
            _ => self.wire.capacity() + self.nominated_bytes(),
        }
    }

    fn nominated_bytes(&self) -> usize {
        self.nominated.capacity() * size_of::<String>()
            + self.nominated.iter().map(String::capacity).sum::<usize>()
    }

    #[cfg(test)]
    pub(super) fn buffer_for_test(&mut self, bytes: &[u8]) {
        self.wire.extend_from_slice(bytes);
    }

    pub(super) fn has_partial_head(&self) -> bool {
        matches!(self.phase, Phase::Head) && self.start < self.wire.len()
    }

    pub(super) fn complete(&self) -> bool {
        matches!(self.phase, Phase::Done)
    }

    /// The pool must separately check for unread bytes or EOF on the socket.
    pub(super) fn reusable(&self) -> bool {
        self.persistent && self.complete() && self.start == self.wire.len()
    }

    fn record_failure(&mut self, error: &io::Error) {
        if !matches!(error.kind(), ErrorKind::Interrupted | ErrorKind::WouldBlock) {
            self.veto_cache();
            self.phase = Phase::Failed;
        }
    }

    pub(super) fn read_head(&mut self, input: &mut impl Read) -> io::Result<Option<Head>> {
        self.poll_head(input, None)
            .inspect_err(|error| self.record_failure(error))
    }

    /// Only an explicit WebSocket exchange may hand off an upstream socket.
    /// Refusals stay on the same body decoder as ordinary HTTP responses.
    pub(super) fn read_websocket_head(
        &mut self,
        input: &mut impl Read,
        ctx: &HttpContext,
    ) -> io::Result<Option<Head>> {
        self.poll_head(input, Some(ctx))
            .inspect_err(|error| self.record_failure(error))
    }

    /// Preserve the first frames delivered in the same read as a valid 101.
    pub(super) fn take_websocket_tail(&mut self) -> Vec<u8> {
        if !matches!(self.phase, Phase::Upgraded) {
            return Vec::new();
        }
        self.compact();
        std::mem::take(&mut self.wire)
    }

    fn poll_head(
        &mut self,
        input: &mut impl Read,
        websocket: Option<&HttpContext>,
    ) -> io::Result<Option<Head>> {
        if !matches!(self.phase, Phase::Head) {
            return Err(invalid());
        }
        let mut budget = READ_BUDGET;
        loop {
            let next = UPSTREAM_READ
                .with_borrow_mut(|buf| self.next_head(input, &mut budget, buf, websocket));
            let (mut head, phase, persistent) = match next {
                Err(e) if e.kind() == ErrorKind::WouldBlock => return Ok(None),
                result => result?,
            };
            // A final response cannot undo a close announced on a 1xx.
            self.persistent &= persistent;
            if matches!(phase, Phase::Upgraded) {
                if !self.persistent {
                    return Err(invalid());
                }
                self.persistent = false;
            } else if head.status < 200 {
                self.interim += 1;
                if self.interim > 8 {
                    return Err(invalid());
                }
                continue;
            }
            if head.cache_veto {
                self.veto_cache();
            }
            self.nominated = std::mem::take(&mut head.nominated);
            self.phase = phase;
            if self.start == self.wire.len() {
                self.release_wire();
            } else if matches!(phase, Phase::Size) && self.wire.capacity() > BLOCK {
                self.compact();
                self.wire.shrink_to(BLOCK);
            } else if !matches!(phase, Phase::Size)
                && self.start != 0
                && (self.wire.capacity() > BLOCK
                    || self.wire.capacity() > 2 * (self.wire.len() - self.start))
            {
                // Avoid retaining a fragmented head for a small prefetch.
                // Copy the suffix once instead of compacting then reallocating.
                self.wire = self.wire[self.start..].to_vec();
                self.start = 0;
            }
            return Ok(Some(head));
        }
    }

    fn next_head(
        &mut self,
        input: &mut impl Read,
        budget: &mut usize,
        scratch: &mut [u8; BLOCK],
        websocket: Option<&HttpContext>,
    ) -> io::Result<(Head, Phase, bool)> {
        if self.wire.is_empty() {
            // Parse the first read in place. Only bytes after the head survive
            // this turn, unless the head itself was fragmented.
            let n = read(input, scratch, budget)?;
            if n == 0 {
                return Err(ErrorKind::UnexpectedEof.into());
            }
            let bytes = &scratch[..n];
            if let Some(end) = scan_frame(bytes, &mut self.scanned, MAX_HEAD, true)? {
                let (head, phase, persistent, keep) = prefetched_head(
                    &bytes[..end - 4],
                    &bytes[end..],
                    self.head_request,
                    websocket,
                )?;
                if keep != 0 {
                    if matches!(phase, Phase::Size) {
                        self.wire.reserve_exact(keep.max(INITIAL_CHUNK_BUFFER));
                    } else if matches!(phase, Phase::Fixed(len) if len == keep as u64) {
                        self.wire = crate::wire::take(&crate::wire::PREFETCH, keep);
                    }
                    self.wire.extend_from_slice(&bytes[end..end + keep]);
                }
                return Ok((head, phase, persistent));
            }
            self.wire.extend_from_slice(bytes);
        }
        loop {
            if let Some(frame) = self.buffered_frame(MAX_HEAD, true)? {
                let (head, phase, persistent, keep) = prefetched_head(
                    &self.wire[frame],
                    &self.wire[self.start..],
                    self.head_request,
                    websocket,
                )?;
                self.wire.truncate(self.start + keep);
                return Ok((head, phase, persistent));
            }
            self.fill(input, budget, scratch, MAX_HEAD)?;
        }
    }

    pub(super) fn body_buffered(&self) -> bool {
        match self.phase {
            Phase::Done | Phase::Inline { .. } => true,
            Phase::Fixed(n) => n <= (self.wire.len() - self.start) as u64,
            _ => false,
        }
    }

    /// Only HTTP/1 can renegotiate the retained charge while reading. Preserve
    /// bytes received with the head and bound every later read by that charge.
    pub(super) fn prepare_reader(&mut self, http1: bool) -> Option<Http1BodyHint> {
        if matches!(self.phase, Phase::Inline { .. } | Phase::Fixed(_)) {
            return (http1 && self.body_buffered()).then_some(Http1BodyHint::Complete);
        }
        if !matches!(self.phase, Phase::Size) {
            return None;
        }
        let initial = if http1 { INITIAL_CHUNK_BUFFER } else { BLOCK };
        if self.wire.capacity() > initial {
            self.compact();
            self.wire.shrink_to(initial);
        } else {
            self.wire.reserve_exact(initial - self.wire.len());
        }
        if http1 && self.wire.capacity() < BLOCK {
            self.growth = Some(Arc::new(AtomicUsize::new(self.buffered_bytes())));
        }
        self.growth.clone().map(Http1BodyHint::Grow)
    }

    /// Hand large fixed-body prefixes to the HTTP/1 writer. The reader
    /// still owns any missing bytes. Keep shorter bodies for coalescing.
    pub(super) fn take_large_body(&mut self) -> Option<Vec<u8>> {
        let Phase::Fixed(length) = self.phase else {
            return None;
        };
        let available = (self.wire.len() - self.start) as u64;
        if available <= crate::v1::response::MAX_COALESCED_BODY {
            return None;
        }
        let remaining = length.checked_sub(available)?;
        if self.start != 0 {
            self.compact();
        }
        self.phase = if remaining == 0 {
            Phase::Done
        } else {
            Phase::Fixed(remaining)
        };
        Some(std::mem::take(&mut self.wire))
    }

    /// Partial fixed and close-delimited prefixes are released after their
    /// last byte is read. Notify the driver even if the origin then stalls.
    #[cfg(windows)]
    pub(super) fn track_prefix(&mut self) -> Option<Http1BodyHint> {
        if self.start == self.wire.len()
            || !matches!(self.phase, Phase::Fixed(_) | Phase::UntilClose)
        {
            return None;
        }
        let charge = Arc::new(AtomicUsize::new(self.wire.capacity()));
        self.growth = Some(charge.clone());
        Some(Http1BodyHint::Grow(charge))
    }

    pub(super) fn read_body(&mut self, input: &mut impl Read, out: &mut [u8]) -> io::Result<usize> {
        if out.is_empty() {
            return Ok(0);
        }
        let limit = out.len().min(BLOCK);
        let mut filled = 0;
        for _ in 0..CHUNKS_PER_READ {
            // Once payload is available, only join chunks already in wire.
            // A sparse stream must not wait for another read or buffer grant.
            match self.poll_segment(input, &mut out[filled..limit], filled != 0) {
                Ok(n) => filled += n,
                Err(error) => {
                    self.record_failure(&error);
                    if filled == 0 {
                        return Err(error);
                    }
                    // Read must deliver the valid prefix first. Malformed
                    // framing leaves Phase::Failed for the next call.
                    break;
                }
            }
            if filled == limit
                || self.start == self.wire.len()
                || !matches!(self.phase, Phase::ChunkEnd)
            {
                break;
            }
        }
        Ok(filled)
    }

    fn poll_segment(
        &mut self,
        input: &mut impl Read,
        out: &mut [u8],
        buffered_only: bool,
    ) -> io::Result<usize> {
        let mut budget = if buffered_only { 0 } else { READ_BUDGET };
        loop {
            match self.phase {
                Phase::Head | Phase::Upgraded | Phase::Failed => return Err(invalid()),
                Phase::Done => return Ok(0),
                Phase::Inline {
                    ref body,
                    ref mut pos,
                    len,
                } => {
                    let remaining = &body[*pos as usize..len as usize];
                    let n = out.len().min(remaining.len());
                    out[..n].copy_from_slice(&remaining[..n]);
                    *pos += n as u8;
                    if *pos == len {
                        self.phase = Phase::Done;
                    }
                    return Ok(n);
                }
                Phase::Fixed(_) | Phase::UntilClose | Phase::Chunk(_) => {
                    let limit = match self.phase {
                        Phase::Fixed(n) | Phase::Chunk(n) => n.min(out.len() as u64) as usize,
                        _ => out.len(),
                    };
                    let n = if self.start < self.wire.len() {
                        let n = limit.min(self.wire.len() - self.start);
                        out[..n].copy_from_slice(&self.wire[self.start..self.start + n]);
                        self.start += n;
                        if self.start == self.wire.len() && !matches!(self.phase, Phase::Chunk(_)) {
                            // Remaining fixed/close-delimited data reads directly
                            // into out. Only chunked framing reuses wire.
                            self.release_wire();
                        }
                        n
                    } else {
                        read(input, &mut out[..limit], &mut budget)?
                    };
                    let count = n as u64;
                    self.phase = match self.phase {
                        Phase::UntilClose if n == 0 => Phase::Done,
                        Phase::UntilClose => Phase::UntilClose,
                        _ if n == 0 => return Err(ErrorKind::UnexpectedEof.into()),
                        Phase::Fixed(left) if left == count => Phase::Done,
                        Phase::Fixed(left) => Phase::Fixed(left - count),
                        Phase::Chunk(left) if left == count => Phase::ChunkEnd,
                        Phase::Chunk(left) => Phase::Chunk(left - count),
                        _ => unreachable!(),
                    };
                    return Ok(n);
                }
                Phase::Size => {
                    let line = self.line(input, &mut budget, BLOCK)?;
                    let digits = line.iter().take_while(|b| b.is_ascii_hexdigit()).count();
                    let size =
                        u64::from_str_radix(text(&line[..digits])?, 16).map_err(|_| invalid())?;
                    let mut end = digits;
                    parse_parameters(line, &mut end, false).map_err(|_| invalid())?;
                    if end != line.len() {
                        return Err(invalid());
                    }
                    // Charge extensions and redundant zeroes, not ordinary
                    // framing. Many well-formed chunks may make up a large file.
                    let significant = size.max(1).ilog(16) as usize + 1;
                    let extra = line.len() - significant;
                    self.charge_metadata(extra)?;
                    self.phase = if size == 0 {
                        Phase::Trailers
                    } else {
                        Phase::Chunk(size)
                    };
                }
                Phase::ChunkEnd => {
                    self.line(input, &mut budget, 2)?;
                    self.phase = Phase::Size;
                }
                // Validate trailers and publish EOF on the next reader call.
                Phase::Trailers if buffered_only => return Err(ErrorKind::Interrupted.into()),
                Phase::Trailers => {
                    let line = self.line(input, &mut budget, BLOCK)?;
                    if line.is_empty() {
                        if self.start != self.wire.len() {
                            self.veto_cache();
                        }
                        self.phase = Phase::Done;
                        return Ok(0);
                    }
                    let (name, value) = field(text(line)?)?;
                    if forbidden_trailer(name) {
                        return Err(invalid());
                    }
                    let bytes = line.len() + 2;
                    let field = (!name.eq_ignore_ascii_case("x-request-id")
                        && !crate::types::forbidden_trailer(name))
                    .then(|| Header {
                        name: name.to_ascii_lowercase(),
                        value: value.to_owned(),
                    });
                    self.veto_cache();
                    self.trailers += 1;
                    self.charge_metadata(bytes)?;
                    if let (Some(capture), Some(field)) = (&self.capture, field) {
                        if !self.nominated.contains(&field.name) {
                            capture.push(field);
                        }
                    }
                }
            }
        }
    }

    fn charge_metadata(&mut self, bytes: usize) -> io::Result<()> {
        self.metadata += bytes;
        if self.metadata > MAX_HEAD || self.trailers > MAX_FIELDS {
            return Err(invalid());
        }
        Ok(())
    }

    fn compact(&mut self) {
        self.wire.drain(..self.start);
        self.start = 0;
    }

    fn release_wire(&mut self) {
        let wire = std::mem::take(&mut self.wire);
        if matches!(self.phase, Phase::Fixed(_)) {
            crate::wire::release(&crate::wire::PREFETCH, wire);
        }
        self.start = 0;
        #[cfg(windows)]
        if let Some(charge) = self.growth.take() {
            charge.store(Http1BodyHint::PREFIX_RELEASED, Ordering::Relaxed);
        }
    }

    fn line(
        &mut self,
        input: &mut impl Read,
        budget: &mut usize,
        limit: usize,
    ) -> io::Result<&[u8]> {
        loop {
            if let Some(frame) = self.buffered_frame(limit, false)? {
                return Ok(&self.wire[frame]);
            }
            UPSTREAM_READ.with_borrow_mut(|buf| self.fill(input, budget, buf, BLOCK))?;
        }
    }

    /// A complete header section, or one CRLF-terminated chunk metadata line.
    fn buffered_frame(
        &mut self,
        limit: usize,
        head: bool,
    ) -> io::Result<Option<std::ops::Range<usize>>> {
        let begin = self.start;
        let Some(n) = scan_frame(&self.wire[begin..], &mut self.scanned, limit, head)? else {
            return Ok(None);
        };
        self.start += n;
        let end = self.start - if head { 4 } else { 2 };
        Ok(Some(begin..end))
    }

    fn fill(
        &mut self,
        input: &mut impl Read,
        budget: &mut usize,
        scratch: &mut [u8; BLOCK],
        limit: usize,
    ) -> io::Result<()> {
        if *budget == 0 {
            return Err(ErrorKind::Interrupted.into());
        }
        let used = self.wire.len() - self.start;
        let mut available = limit - used;
        if let Some(request) = &self.growth {
            let capacity = self.wire.capacity();
            if used == capacity {
                let granted = request.load(Ordering::Relaxed) - self.nominated_bytes();
                if granted == capacity {
                    // Yield before allocating. A retry means the HTTP/1
                    // driver has reserved the new high-water mark.
                    request.store(
                        (capacity * 2).min(BLOCK) + self.nominated_bytes(),
                        Ordering::Relaxed,
                    );
                    return Err(ErrorKind::Interrupted.into());
                }
                self.wire.reserve_exact(granted - used);
            }
            available = available.min(self.wire.capacity() - used);
        }
        let n = read(input, &mut scratch[..available.min(BLOCK)], budget)?;
        if n == 0 {
            return Err(ErrorKind::UnexpectedEof.into());
        }
        if self.wire.len() + n > self.wire.capacity() {
            self.compact();
        }
        let needed = self.wire.len() + n;
        if self.wire.capacity() < needed {
            self.wire
                .reserve_exact(needed.next_power_of_two() - self.wire.len());
        }
        self.wire.extend_from_slice(&scratch[..n]);
        Ok(())
    }
}

/// Save the scan cursor across fragmented reads and retain coalesced bytes.
fn scan_frame(
    bytes: &[u8],
    scanned: &mut usize,
    limit: usize,
    head: bool,
) -> io::Result<Option<usize>> {
    let mut pos = *scanned;
    let stop = bytes.len().min(limit);
    while pos < stop {
        // Skip runs of ordinary field bytes in one search. A split CR must
        // stay in the next scan, and a bare LF anywhere remains invalid.
        let Some(offset) = memchr::memchr2(b'\r', b'\n', &bytes[pos..stop]) else {
            pos = stop;
            break;
        };
        pos += offset;
        if bytes[pos] != b'\r' {
            return Err(invalid());
        }
        if pos + 1 == stop {
            break;
        }
        if bytes[pos + 1] != b'\n' {
            return Err(invalid());
        }
        pos += 2;
        if !head || bytes[..pos].ends_with(b"\r\n\r\n") {
            *scanned = 0;
            return Ok(Some(pos));
        }
    }
    *scanned = pos;
    if bytes.len() >= limit {
        return Err(invalid());
    }
    Ok(None)
}

fn read(input: &mut impl Read, out: &mut [u8], budget: &mut usize) -> io::Result<usize> {
    if *budget == 0 {
        // A continuation is needed even if no new readiness arrives.
        return Err(ErrorKind::Interrupted.into());
    }
    *budget -= 1;
    input.read(out)
}

fn text(bytes: &[u8]) -> io::Result<&str> {
    std::str::from_utf8(bytes).map_err(|_| invalid())
}

fn field(line: &str) -> io::Result<(&str, &str)> {
    let colon = crate::byteclass::find(line.as_bytes(), b':').ok_or_else(invalid)?;
    let (name, value) = (&line[..colon], &line[colon + 1..]);
    if !is_token(name) || !valid_header_value(value) {
        return Err(invalid());
    }
    Ok((name, value.trim_matches([' ', '\t'])))
}

// The exact name and colon establish a valid token. Decimal parsing also
// validates the field value, with only HTTP optional whitespace at the edges.
fn content_length(value: &str) -> io::Result<u64> {
    let digits = value.trim_matches([' ', '\t']);
    // Unsigned integer parsing accepts a leading '+' but HTTP does not.
    if digits.starts_with('+') {
        return Err(invalid());
    }
    digits.parse().map_err(|_| invalid())
}

// Only advertise validated names that can actually cross the next hop.
// The declaration is optional and never substitutes for validating the tail.
pub(super) fn declare(names: &mut String, name: &str) {
    if name.eq_ignore_ascii_case("x-request-id") || crate::types::forbidden_trailer(name) {
        return;
    }
    if !names.is_empty() {
        names.push_str(", ");
    }
    names.push_str(name);
}

fn forbidden_trailer(name: &str) -> bool {
    hop_by_hop(name)
        || name.eq_ignore_ascii_case("content-length")
        || name.eq_ignore_ascii_case("host")
}

/// Return how much of the read-ahead must remain in wire. Extra bytes after a
/// final fixed or bodyless response permanently disqualify the socket for reuse.
fn prefetched_head(
    bytes: &[u8],
    tail: &[u8],
    head_request: bool,
    websocket: Option<&HttpContext>,
) -> io::Result<(Head, Phase, bool, usize)> {
    let (mut head, mut phase, mut persistent) = parse_head(bytes, head_request, websocket)?;
    let mut keep = tail.len();
    match phase {
        Phase::Done if head.status >= 200 => {
            persistent &= tail.is_empty();
            head.cache_veto |= !tail.is_empty();
            keep = 0;
        }
        Phase::Fixed(length) if length <= tail.len() as u64 => {
            persistent &= length == tail.len() as u64;
            head.cache_veto |= length != tail.len() as u64;
            keep = length as usize;
            if keep <= INLINE {
                let mut body = [0; INLINE];
                body[..keep].copy_from_slice(&tail[..keep]);
                phase = Phase::Inline {
                    body,
                    pos: 0,
                    len: keep as u8,
                };
                keep = 0;
            }
        }
        // An interim response's tail may contain the next head.
        _ => {}
    }
    Ok((head, phase, persistent, keep))
}

// The head remains borrowed until filtering is complete. Common options
// never allocate. Keep other nominations sorted for bounded lookup without
// creating a lowercase copy of every response header.
#[derive(Default)]
struct ConnectionOptions<'a> {
    close: bool,
    keep_alive: bool,
    upgrade: bool,
    names: Vec<&'a str>,
}

impl<'a> ConnectionOptions<'a> {
    fn len(&self) -> usize {
        self.names.len() + self.close as usize + self.keep_alive as usize + self.upgrade as usize
    }

    fn find(&self, token: &str) -> Result<usize, usize> {
        self.names.binary_search_by(|name| {
            name.bytes()
                .map(|b| b.to_ascii_lowercase())
                .cmp(token.bytes().map(|b| b.to_ascii_lowercase()))
        })
    }

    fn insert(&mut self, token: &'a str) {
        if token.eq_ignore_ascii_case("close") {
            self.close = true;
        } else if token.eq_ignore_ascii_case("keep-alive") {
            self.keep_alive = true;
        } else if token.eq_ignore_ascii_case("upgrade") {
            self.upgrade = true;
        } else if let Err(i) = self.find(token) {
            self.names.insert(i, token);
        }
    }

    fn drops(&self, name: &str) -> bool {
        // Keep-Alive and Upgrade are always stripped by hop_by_hop().
        (self.close && name.eq_ignore_ascii_case("close")) || self.find(name).is_ok()
    }
}

fn parse_head(
    bytes: &[u8],
    head_request: bool,
    websocket: Option<&HttpContext>,
) -> io::Result<(Head, Phase, bool)> {
    // scan_frame has already rejected bare CR and LF.
    let mut lines = text(bytes)?.lines();
    // Both supported versions have a fixed-width status prefix. Check
    // both spaces and all three ASCII digits before slicing the reason.
    let line = lines.next().ok_or_else(invalid)?;
    let (version, rest) = line.split_at_checked(8).ok_or_else(invalid)?;
    let [
        b' ',
        hundreds @ b'1'..=b'5',
        tens @ b'0'..=b'9',
        ones @ b'0'..=b'9',
        b' ',
        ..,
    ] = *rest.as_bytes()
    else {
        return Err(invalid());
    };
    let status =
        u16::from(hundreds - b'0') * 100 + u16::from(tens - b'0') * 10 + u16::from(ones - b'0');
    let switching = status == 101;
    if !matches!(version, "HTTP/1.0" | "HTTP/1.1")
        || (switching && (websocket.is_none() || version != "HTTP/1.1"))
        || !valid_header_value(&rest[5..])
    {
        return Err(invalid());
    }
    let mut has_upgrade = false;
    let mut headers = take_fields();
    let mut nominated = ConnectionOptions::default();
    let mut length = None;
    let mut chunked = false;
    let mut cache_veto = false;
    let mut trailer_lines = Vec::new();
    for (index, line) in lines.enumerate() {
        if index >= MAX_FIELDS {
            return Err(invalid());
        }
        const LENGTH: &str = "content-length:";
        if let Some((_, value)) = line
            .split_at_checked(LENGTH.len())
            .filter(|(prefix, _)| prefix.eq_ignore_ascii_case(LENGTH))
        {
            if length.is_some() {
                return Err(invalid());
            }
            length = Some(content_length(value)?);
            continue;
        }
        let (name, value) = field(line)?;
        if name.eq_ignore_ascii_case("transfer-encoding") {
            if version != "HTTP/1.1" || chunked || !value.eq_ignore_ascii_case("chunked") {
                return Err(invalid());
            }
            chunked = true;
        } else if name.eq_ignore_ascii_case("connection")
            || name.eq_ignore_ascii_case("proxy-connection")
        {
            let allow_upgrade = websocket.is_some()
                && matches!(status, 101 | 426)
                && name.eq_ignore_ascii_case("connection");
            for token in value.split(',').map(|s| s.trim_matches([' ', '\t'])) {
                if !is_token(token)
                    || nominated.len() >= MAX_FIELDS
                    || (!allow_upgrade && token.eq_ignore_ascii_case("upgrade"))
                    || (switching && handshake::websocket_field(token))
                    || token.eq_ignore_ascii_case("content-length")
                    || token.eq_ignore_ascii_case("transfer-encoding")
                {
                    return Err(invalid());
                }
                nominated.insert(token);
            }
        } else if switching && name.eq_ignore_ascii_case("upgrade") {
            if has_upgrade || !value.eq_ignore_ascii_case("websocket") {
                return Err(invalid());
            }
            has_upgrade = true;
        } else if name.eq_ignore_ascii_case("trailer") {
            if switching {
                return Err(invalid());
            }
            cache_veto = true;
            trailer_lines.push(value);
        } else if !hop_by_hop(name) && !name.eq_ignore_ascii_case("x-request-id") {
            headers.push(name, value);
        }
    }
    let mut headers = headers.finish();
    if (chunked && length.is_some())
        || ((status < 200 || status == 204) && (chunked || length.is_some()))
        || (status == 205 && (chunked || length.is_some_and(|n| n != 0)))
    {
        return Err(invalid());
    }
    if nominated.close || !nominated.names.is_empty() {
        // A Connection option can hide a directive such as Cache-Control.
        let before = headers.len();
        headers.retain(|h| !nominated.drops(&h.name));
        cache_veto |= headers.len() != before;
    }
    if switching {
        if !has_upgrade || !nominated.upgrade || nominated.close {
            return Err(invalid());
        }
        verify_websocket(websocket.ok_or_else(invalid)?, &mut headers)?;
        cache_veto = true;
    }
    // Reserve the same five transport fields and bytes as configured routes.
    let bytes: usize = headers
        .iter()
        .map(|h| h.name.len() + h.value.len() + 4)
        .sum();
    if headers.len() > MAX_FIELDS - 5 || bytes > MAX_HEAD - 512 {
        return Err(invalid());
    }
    // A 205 has no content but, unlike 204 and 304, still needs an explicit
    // zero length for persistence on non-HEAD requests.
    let persistent = version == "HTTP/1.1"
        && !nominated.close
        && (head_request
            || status < 200
            || matches!(status, 204 | 304)
            || length.is_some()
            || chunked);
    let phase = if switching {
        length = Some(0);
        Phase::Upgraded
    } else if status < 200 || matches!(status, 204 | 205 | 304) {
        length = Some(0);
        Phase::Done
    } else if head_request || length == Some(0) {
        Phase::Done
    } else if let Some(n) = length {
        Phase::Fixed(n)
    } else if chunked {
        Phase::Size
    } else {
        Phase::UntilClose
    };
    let mut declaration = String::new();
    // Connection options can appear after the declaration.
    let announce = chunked && !nominated.drops("trailer");
    for name in trailer_lines
        .iter()
        .flat_map(|line| line.split(','))
        .map(|s| s.trim_matches([' ', '\t']))
    {
        if !is_token(name) || forbidden_trailer(name) {
            return Err(invalid());
        }
        if announce && !nominated.drops(name) {
            declare(&mut declaration, name);
        }
    }
    Ok((
        Head {
            declaration,
            status,
            headers,
            length,
            cache_veto: cache_veto || matches!(phase, Phase::UntilClose),
            nominated: if chunked {
                nominated
                    .names
                    .into_iter()
                    .map(str::to_ascii_lowercase)
                    .chain(nominated.close.then(|| "close".to_owned()))
                    .collect()
            } else {
                Vec::new()
            },
        },
        phase,
        persistent,
    ))
}

// The key is relayed unchanged. Verify the upstream's proof before regenerating
// it downstream. Only an offered subprotocol may survive as an extra field.
fn verify_websocket(ctx: &HttpContext, headers: &mut Vec<Header>) -> io::Result<()> {
    let mut accept = None;
    let mut selected = false;
    for (index, Header { name, value }) in headers.iter().enumerate() {
        if name.eq_ignore_ascii_case("sec-websocket-accept") {
            if accept.replace(index).is_some() || !handshake::valid_accept(ctx, value) {
                return Err(invalid());
            }
        } else if name.eq_ignore_ascii_case("sec-websocket-protocol") {
            if selected || !handshake::valid_protocol(ctx, value) {
                return Err(invalid());
            }
            selected = true;
        } else if handshake::websocket_field(name) {
            // No extension offers were sent upstream.
            return Err(invalid());
        }
    }
    headers.remove(accept.ok_or_else(invalid)?);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::websocket::handshake::tests::{handshake, header};
    use std::io::{ErrorKind, Read};

    #[test]
    fn short_fixed_responses_reuse_an_exact_drained_buffer() {
        let mut previous = None;
        for fill in *b"xy" {
            let mut wire = b"HTTP/1.1 200 OK\r\nContent-Length: 1024\r\n\r\n".to_vec();
            wire.extend_from_slice(&[fill; 1024]);
            let mut decoder = Decoder::new(false);
            decoder.read_head(&mut wire.as_slice()).unwrap().unwrap();
            assert_eq!(decoder.buffered_bytes(), 1024);
            if let Some(ptr) = previous {
                assert_eq!(decoder.wire.as_ptr(), ptr);
            }
            let mut body = [0; 1024];
            assert_eq!(
                decoder.read_body(&mut io::empty(), &mut body).unwrap(),
                1024
            );
            assert_eq!(body, [fill; 1024]);
            assert!(decoder.reusable());
            assert_eq!(decoder.buffered_bytes(), 0);
            let spare = crate::wire::PREFETCH.with(|slots| slots[0].take());
            assert_eq!(spare.capacity(), 1024);
            assert!(spare.is_empty());
            previous = Some(spare.as_ptr());
            crate::wire::PREFETCH.with(|slots| slots[0].set(spare));
        }
    }

    #[test]
    fn frame_scanner_checks_split_crlf_before_binary_body_and_limit() {
        for len in [0, 1, 15, 16, 31, 32, 63, 64, 127, 1024] {
            let mut bytes = vec![b'x'; len];
            bytes.extend_from_slice(b"\r\n\r\n\n\x00");
            let end = len + 4;
            for split in len..end {
                let mut cursor = 0;
                assert_eq!(
                    scan_frame(&bytes[..split], &mut cursor, end, true).unwrap(),
                    None
                );
                assert_eq!(
                    scan_frame(&bytes, &mut cursor, end, true).unwrap(),
                    Some(end)
                );
            }
            assert!(scan_frame(&bytes, &mut 0, end - 1, true).is_err());
            bytes[len + 1] = b'x';
            assert!(scan_frame(&bytes, &mut 0, end, true).is_err());
            bytes[len] = b'\n';
            assert!(scan_frame(&bytes, &mut 0, end, true).is_err());
        }
    }

    #[test]
    fn short_proxy_fields_are_reused_without_carrying_over_old_response_data() {
        let first = parse_head(
            b"HTTP/1.1 200 OK\r\nX-A: old\r\nSet-Cookie: private\r\nDate: previous",
            false,
            None,
        )
        .unwrap()
        .0
        .headers;
        let fields = first.as_ptr();
        let name = first[0].name.as_ptr();
        let value = first[0].value.as_ptr();
        recycle_fields(first);
        SPARE_FIELDS.with(|slot| {
            let fields = slot.take();
            assert!(
                fields
                    .iter()
                    .all(|h| h.name.is_empty() && h.value.is_empty())
            );
            slot.set(fields);
        });
        let second = parse_head(b"HTTP/1.1 200 OK\r\nX-B: new\r\nX-Long: ok", false, None)
            .unwrap()
            .0
            .headers;
        assert_eq!(second.as_ptr(), fields);
        assert_eq!(second[0].name.as_ptr(), name);
        assert_eq!(second[0].value.as_ptr(), value);
        assert_eq!(second.len(), 2);
        assert_eq!(second[0].name, "X-B");
        assert_eq!(second[0].value, "new");
        assert_eq!(second[1].value.capacity(), 2);
        assert_eq!(second[1].value, "ok");
        let nested = parse_head(b"HTTP/1.1 200 OK\r\nX-C: new", false, None)
            .unwrap()
            .0
            .headers;
        assert_ne!(second.as_ptr(), nested.as_ptr());
        recycle_fields(second);
        let empty = parse_head(b"HTTP/1.1 204 No Content", false, None)
            .unwrap()
            .0
            .headers;
        assert_eq!(empty.capacity(), 0);
    }

    #[test]
    fn borrowed_connection_tokens_keep_cross_line_filtering_and_distinct_limit() {
        let head = b"HTTP/1.1 200 OK\r\nX-A: A\r\nConnection: Keep-Alive, x-a, X-b\r\nProxy-Connection: X-A, close\r\nX-B: B\r\nClose: yes\r\nOther: still here\r\nContent-Length: 0";
        let (head, _, persistent) = parse_head(head, false, None).unwrap();
        assert!(!persistent);
        assert!(head.cache_veto);
        assert_eq!(head.headers.len(), 1);
        assert_eq!(head.headers[0].name, "Other");
        let mut opts = String::from("HTTP/1.1 204 OK\r\nConnection: keep-alive, KEEP-ALIVE, close");
        for i in 2..MAX_FIELDS {
            opts.push_str(&format!(", X-{i}"));
        }
        assert!(parse_head(opts.as_bytes(), false, None).is_ok());
        opts.push_str(", one-too-many");
        assert!(parse_head(opts.as_bytes(), false, None).is_err());
    }

    // Enforce the same nonblocking contract as a reactor socket. A ready turn
    // may contain many bytes, a single byte or no data at all.
    struct Fragments<'a> {
        wire: &'a [u8],
        quantum: usize,
        blocked: bool,
    }

    impl Read for Fragments<'_> {
        fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
            self.blocked = !self.blocked;
            if self.blocked {
                Err(ErrorKind::WouldBlock.into())
            } else {
                let n = self.quantum.min(out.len());
                self.wire.read(&mut out[..n])
            }
        }
    }

    fn decode(wire: &[u8], quantum: usize, head: bool) -> io::Result<(Head, Vec<u8>)> {
        let mut input = Fragments {
            wire,
            quantum,
            blocked: false,
        };
        let mut decoder = Decoder::new(head);
        let head = loop {
            match decoder.read_head(&mut input) {
                Ok(Some(head)) => break head,
                Ok(None) => assert!(input.blocked),
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        };
        let mut body = Vec::new();
        let mut out = [0; 3];
        loop {
            assert!(decoder.buffered_bytes() <= 8192);
            match decoder.read_body(&mut input, &mut out) {
                Ok(0) => return Ok((head, body)),
                Ok(n) => body.extend_from_slice(&out[..n]),
                Err(e) if e.kind() == ErrorKind::WouldBlock => assert!(input.blocked),
                Err(e) if e.kind() == ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
    }

    #[test]
    fn websocket_switch_preserves_prefetch_and_safe_end_to_end_fields() {
        let mut ctx = handshake();
        ctx.request
            .headers
            .push(header("Sec-WebSocket-Protocol", "chat, v2"));
        let head = concat!(
            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: WebSocket\r\n",
            "Connection: keep-alive, UpGrAdE, x-private\r\n",
            "X-Private: dropped\r\nX-Request-Id: dropped\r\n",
            "Set-Cookie: a=1\r\nSec-WebSocket-Protocol: v2\r\n",
            "Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\nSet-Cookie: b=2\r\n\r\n",
        );
        let tail = b"\x82\x04\x00\xff\r\n";
        assert!(decode(head.as_bytes(), head.len(), false).is_err());
        for interim in ["", "HTTP/1.1 103 Early Hints\r\nLink: ignored\r\n\r\n"] {
            let wire = [interim.as_bytes(), head.as_bytes(), tail].concat();
            for quantum in [1, 7, wire.len()] {
                let mut input = Fragments {
                    wire: &wire,
                    quantum,
                    blocked: false,
                };
                let mut decoder = Decoder::new(false);
                let result = loop {
                    if let Some(head) = decoder.read_websocket_head(&mut input, &ctx).unwrap() {
                        break head;
                    }
                };
                assert_eq!(result.status, 101);
                assert_eq!(result.length, Some(0));
                assert_eq!(
                    result.headers,
                    [
                        header("Set-Cookie", "a=1"),
                        header("Sec-WebSocket-Protocol", "v2"),
                        header("Set-Cookie", "b=2"),
                    ]
                );
                let downstream =
                    String::from_utf8(handshake::proxy_response(&ctx, &result.headers).unwrap())
                        .unwrap();
                assert_eq!(downstream.matches("Set-Cookie: ").count(), 2);
                assert!(downstream.contains("X-Request-Id: request-42\r\n"));
                assert!(
                    downstream.contains("Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n")
                );
                assert!(!decoder.reusable());
                let mut bytes = decoder.take_websocket_tail();
                bytes.extend_from_slice(input.wire);
                assert_eq!(bytes, tail);
                assert_eq!(decoder.buffered_bytes(), 0);
                assert!(decoder.take_websocket_tail().is_empty());
                assert!(!decoder.reusable());
            }
        }
    }

    #[test]
    fn websocket_rejects_unverified_or_ambiguous_switches() {
        let mut ctx = handshake();
        ctx.request
            .headers
            .push(header("Sec-WebSocket-Protocol", "v2"));
        let head = concat!(
            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n",
            "Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n",
        );
        let reject = |message: &str| {
            let mut decoder = Decoder::new(false);
            let bytes = format!("{message}\r\nextra");
            let error = decoder
                .read_websocket_head(&mut bytes.as_bytes(), &ctx)
                .unwrap_err();
            assert_eq!(error.kind(), ErrorKind::InvalidData, "{message:?}");
            assert!(!decoder.reusable());
            assert!(decoder.take_websocket_tail().is_empty());
        };
        for (from, to) in [
            ("HTTP/1.1", "HTTP/1.0"),
            ("Upgrade: websocket", "Upgrade: h2c"),
            ("Upgrade: websocket", "X: ignored"),
            ("Connection:", "Proxy-Connection:"),
            ("Connection: Upgrade", "Connection: keep-alive"),
            ("Sec-WebSocket-Accept", "X"),
            ("s3pPL", "S3pPL"),
        ] {
            reject(&head.replace(from, to));
        }
        for extra in [
            "Upgrade: websocket",
            "Connection: close",
            "Connection: Sec-WebSocket-Accept",
            "Connection: Sec-WebSocket-Protocol",
            "Content-Length: 0",
            "Transfer-Encoding: chunked",
            "Trailer: ignored",
            "Sec-WebSocket-Protocol: V2",
            "Sec-WebSocket-Protocol: v2, v1",
            "Sec-WebSocket-Protocol: v2\r\nSec-WebSocket-Protocol: v2",
            "Sec-WebSocket-Extensions: permessage-deflate",
            "Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=",
        ] {
            reject(&format!("{head}{extra}\r\n"));
        }
        reject(&format!(
            "HTTP/1.1 103 Hints\r\nConnection: close\r\n\r\n{head}"
        ));
    }

    #[test]
    fn websocket_refusal_retains_ordinary_http_body_decoder() {
        let ctx = handshake();
        for (status, reply) in [
            (
                426,
                "426 Upgrade Required\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\nContent-Length: 3\r\n\r\nno!",
            ),
            (
                403,
                "403 Forbidden\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nno!\r\n0\r\n\r\n",
            ),
        ] {
            let wire = format!("HTTP/1.1 {reply}");
            let mut input = wire.as_bytes();
            let mut decoder = Decoder::new(false);
            let head = decoder
                .read_websocket_head(&mut input, &ctx)
                .unwrap()
                .unwrap();
            assert_eq!(head.status, status);
            if status == 426 {
                assert_eq!(head.headers, [header("Sec-WebSocket-Version", "13")]);
                assert!(decode(wire.as_bytes(), wire.len(), false).is_err());
            }
            assert!(decoder.take_websocket_tail().is_empty());
            let mut out = [0; 4];
            assert_eq!(decoder.read_body(&mut input, &mut out).unwrap(), 3);
            assert_eq!(&out[..3], b"no!");
            assert_eq!(decoder.read_body(&mut input, &mut out).unwrap(), 0);
        }
    }

    #[test]
    fn cache_veto_covers_removed_fields_and_unreliable_boundaries() {
        for (fields, vetoed) in [
            ("Connection: close\r\nContent-Length: 1\r\n\r\nx", false),
            ("Connection: unused\r\nContent-Length: 1\r\n\r\nx", false),
            (
                "Connection: cache-control\r\nCache-Control: private\r\nContent-Length: 1\r\n\r\nx",
                true,
            ),
            (
                "Trailer: Vary\r\nTransfer-Encoding: chunked\r\n\r\n1\r\nx\r\n0\r\n\r\n",
                true,
            ),
            ("Content-Length: 1\r\n\r\nxextra", true),
            ("\r\nx", true),
        ] {
            let wire = format!("HTTP/1.1 200 OK\r\n{fields}");
            let mut input = wire.as_bytes();
            let veto = Arc::new(AtomicBool::new(false));
            let mut decoder = Decoder::new(false);
            decoder.prepare_cache(veto.clone());
            let head = decoder.read_head(&mut input).unwrap().unwrap();
            assert!(head.headers.is_empty());
            assert_eq!(veto.load(Ordering::Relaxed), vetoed, "{fields:?}");
            let mut out = [0; 8];
            assert_eq!(decoder.read_body(&mut input, &mut out).unwrap(), 1);
            assert_eq!(out[0], b'x');
            assert_eq!(decoder.read_body(&mut input, &mut out).unwrap(), 0);
            assert_eq!(veto.load(Ordering::Relaxed), vetoed);
        }
    }

    #[test]
    fn undeclared_trailers_and_excess_bytes_veto_cache_before_eof() {
        for (tail, vetoed) in [
            ("\r\n", false),
            ("Set-Cookie: secret\r\n\r\n", true),
            ("\r\nextra", true),
        ] {
            let mut input = &b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n"[..];
            let mut decoder = Decoder::new(false);
            let veto = Arc::new(AtomicBool::new(false));
            decoder.prepare_cache(veto.clone());
            decoder.read_head(&mut input).unwrap().unwrap();
            assert!(!veto.load(Ordering::Relaxed));
            assert_eq!(
                decoder.read_body(&mut tail.as_bytes(), &mut [0]).unwrap(),
                0
            );
            assert!(decoder.complete());
            assert_eq!(veto.load(Ordering::Relaxed), vetoed);
        }
    }

    #[test]
    fn reuse_requires_all_fixed_bytes_or_the_final_chunk_and_trailers() {
        let mut fixed = Decoder::new(false);
        assert!(!fixed.reusable());
        let mut wire = &b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nab"[..];
        fixed.read_head(&mut wire).unwrap().unwrap();
        assert!(!fixed.reusable());
        let mut out = [0; 8];
        assert_eq!(fixed.read_body(&mut wire, &mut out).unwrap(), 2);
        assert!(!fixed.reusable());
        assert_eq!(fixed.read_body(&mut &b"c"[..], &mut out).unwrap(), 1);
        assert!(fixed.reusable());

        let mut chunks = Decoder::new(false);
        let mut input = Fragments {
            wire: b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n1\r\nx\r\n0\r\nX-Check: yes\r\n\r\n",
            quantum: 1,
            blocked: false,
        };
        while chunks.read_head(&mut input).unwrap().is_none() {
            assert!(!chunks.reusable());
        }
        loop {
            assert!(!chunks.reusable());
            match chunks.read_body(&mut input, &mut out) {
                Ok(0) => break,
                Ok(1) => assert_eq!(out[0], b'x'),
                Err(e) if e.kind() == ErrorKind::WouldBlock => {}
                result => panic!("{result:?}"),
            }
        }
        assert!(input.wire.is_empty());
        assert!(chunks.reusable());
    }

    fn reusable_after(wire: &str, head: bool) -> bool {
        let mut decoder = Decoder::new(head);
        let mut input = wire.as_bytes();
        decoder.read_head(&mut input).unwrap().unwrap();
        while decoder.read_body(&mut input, &mut [0; 4]).unwrap() != 0 {}
        decoder.reusable()
    }

    #[test]
    fn reuse_rejects_coalesced_excess_including_bodyless_responses() {
        for (head, message) in [
            (true, "HTTP/1.1 200 OK\r\nContent-Length: 123\r\n\r\n"),
            (true, "HTTP/1.1 200 OK\r\n\r\n"),
            (false, "HTTP/1.1 204 No Content\r\n\r\n"),
            (
                false,
                "HTTP/1.1 304 Not Modified\r\nContent-Length: 99\r\n\r\n",
            ),
            (
                false,
                "HTTP/1.1 205 Reset Content\r\nContent-Length: 0\r\n\r\n",
            ),
            (false, "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"),
            (false, "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok"),
            (
                false,
                "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
            ),
        ] {
            assert!(reusable_after(message, head), "{message:?}");
            assert!(!reusable_after(&format!("{message}x"), head), "{message:?}");
        }
    }

    #[test]
    fn reuse_honors_connection_options_version_and_delimitation_across_interims() {
        for (expected, wire) in [
            (
                true,
                "HTTP/1.1 103 Early Hints\r\n\r\nHTTP/1.1 204 No Content\r\nConnection: keep-alive\r\n\r\n",
            ),
            (
                false,
                "HTTP/1.1 100 Continue\r\nConnection: close\r\n\r\nHTTP/1.1 204 OK\r\n\r\n",
            ),
            (
                false,
                "HTTP/1.1 204 OK\r\nConnection: keep-alive\r\nConnection: foo, ClOsE\r\n\r\n",
            ),
            (false, "HTTP/1.1 204 OK\r\nProxy-Connection: Close\r\n\r\n"),
            (
                false,
                "HTTP/1.0 200 OK\r\nConnection: keep-alive\r\nContent-Length: 1\r\n\r\nx",
            ),
            (
                false,
                "HTTP/1.1 200 OK\r\nConnection: keep-alive\r\n\r\nuntil eof",
            ),
            (false, "HTTP/1.1 205 Reset Content\r\n\r\n"),
        ] {
            assert_eq!(reusable_after(wire, false), expected, "{wire:?}");
        }
    }

    #[test]
    fn reuse_is_permanently_disabled_after_errors() {
        let mut decoder = Decoder::new(false);
        let mut input = &b"HTTP/1.1 200 OK\r\nBad\r\n\r\nHTTP/1.1 204 OK\r\n\r\n"[..];
        assert!(decoder.read_head(&mut input).is_err());
        let _ = decoder.read_head(&mut input);
        assert!(!decoder.reusable());
        for wire in [
            "HTTP/1.1 200 OK\r\nContent-Length: 1\r\n\r\n",
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n",
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n0\r\nBad\r\n\r\n",
        ] {
            let mut decoder = Decoder::new(false);
            let mut input = wire.as_bytes();
            decoder.read_head(&mut input).unwrap().unwrap();
            assert!(decoder.read_body(&mut input, &mut [0; 1]).is_err());
            let _ = decoder.read_body(&mut &b"\r\n"[..], &mut [0; 1]);
            assert!(!decoder.reusable(), "{wire:?}");
        }
    }

    #[test]
    fn only_connection_options_filter_otherwise_end_to_end_fields() {
        for option in ["", "\r\nConnection: x-TaG", "\r\nProxy-Connection: X-Tag"] {
            let message =
                format!("HTTP/1.1 200 OK\r\nX-Tag: first\r\nX-Keep: value\r\nx-tag: last{option}");
            let (head, _, _) = parse_head(message.as_bytes(), false, None).unwrap();
            let names: Vec<_> = head.headers.iter().map(|h| h.name.as_str()).collect();
            if option.is_empty() {
                assert_eq!(names, ["X-Tag", "X-Keep", "x-tag"]);
            } else {
                assert_eq!(names, ["X-Keep"]);
            }
        }
    }

    #[test]
    fn skips_interim_responses_and_rebuilds_end_to_end_fields() {
        let wire =
            b"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 103 Early Hints\r\nLink: ignored\r\n\r\n\
                     HTTP/1.1 201 Created\r\nX-Private: first\r\nSet-Cookie: a=1\r\n\
                     Connection: close, x-PRIvate\r\nx-request-id: dropped\r\n\
                     Keep-Alive: timeout=1\r\nProxy-Authenticate: Basic\r\nTE: trailers\r\n\
                     Content-Length: 5\r\nSet-Cookie: b=2\r\n\r\nab\0\xffz";
        for quantum in [1, 7, wire.len()] {
            let (head, body) = decode(wire, quantum, false).unwrap();
            assert_eq!(head.status, 201);
            assert_eq!(head.length, Some(5));
            assert_eq!(body, b"ab\0\xffz");
            let fields: Vec<_> = head
                .headers
                .iter()
                .map(|h| (h.name.as_str(), h.value.as_str()))
                .collect();
            assert_eq!(fields, [("Set-Cookie", "a=1"), ("Set-Cookie", "b=2")]);
        }
    }

    #[test]
    fn fragmented_chunked_response_keeps_trailers_out_of_initial_headers() {
        let wire = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: Chunked\r\nTrailer: X-Check\r\n\r\n\
                     4;key=\"x;\\\"y\"\r\nWiki\r\n5\r\npedia\r\n0;done\r\nX-Check: yes\r\n\r\n";
        for quantum in 1..=wire.len() {
            let (head, body) = decode(wire, quantum, false).unwrap();
            assert_eq!(head.length, None);
            assert!(head.headers.is_empty());
            assert_eq!(body, b"Wikipedia");
        }
    }

    #[test]
    fn buffered_chunks_do_not_read_ahead_for_missing_metadata_or_payload() {
        for http1 in [false, true] {
            for split in 0..=b"2;flag\r\nde".len() {
                let mut decoder = Decoder::new(false);
                let prefix =
                    b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n1\r\na\r\n2\r\nbc\r\n";
                let tail = b"2;flag\r\nde\r\n0\r\nX-Test: done\r\n\r\n";
                let message = [&prefix[..], &tail[..split]].concat();
                decoder.read_head(&mut &message[..]).unwrap().unwrap();
                decoder.prepare_reader(http1);
                let charge = decoder.buffered_bytes();
                let mut input = &tail[split..];
                let mut out = [0; 8];
                let n = decoder.read_body(&mut input, &mut out).unwrap();
                assert_eq!(input, &tail[split..], "split {split}");
                assert_eq!(n, 3 + split.saturating_sub(b"2;flag\r\n".len()));
                assert!(!decoder.reusable());
                let mut body = out[..n].to_vec();
                loop {
                    let n = decoder.read_body(&mut input, &mut out).unwrap();
                    if n == 0 {
                        break;
                    }
                    body.extend_from_slice(&out[..n]);
                }
                assert_eq!(body, b"abcde");
                assert_eq!(decoder.buffered_bytes(), charge);
                assert!(decoder.reusable());
            }
        }
    }

    #[test]
    fn buffered_chunks_respect_output_and_work_limits_before_eof() {
        let message = format!(
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n{}4\r\ntail\r\n0\r\n\r\n",
            "1\r\nx\r\n".repeat(CHUNKS_PER_READ + 1)
        );
        let mut input = message.as_bytes();
        let mut decoder = Decoder::new(false);
        decoder.read_head(&mut input).unwrap().unwrap();
        let mut out = [0; BLOCK];
        assert_eq!(
            decoder.read_body(&mut input, &mut out).unwrap(),
            CHUNKS_PER_READ
        );
        assert_eq!(&out[..CHUNKS_PER_READ], &[b'x'; CHUNKS_PER_READ]);
        assert_eq!(decoder.read_body(&mut input, &mut out[..3]).unwrap(), 3);
        assert_eq!(&out[..3], b"xta");
        assert_eq!(decoder.read_body(&mut input, &mut out).unwrap(), 2);
        assert_eq!(&out[..2], b"il");
        assert!(!decoder.reusable());
        assert_eq!(decoder.read_body(&mut input, &mut out).unwrap(), 0);
        assert!(decoder.reusable());
    }

    #[test]
    fn buffered_chunks_deliver_valid_bytes_before_framing_errors() {
        for suffix in ["\n", "\r\nbad!\r\n", "\r\n0\r\nContent-Length: 2\r\n\r\n"] {
            let message = format!(
                "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n1\r\na\r\n1\r\nb{suffix}"
            );
            let mut decoder = Decoder::new(false);
            let mut input = message.as_bytes();
            decoder.read_head(&mut input).unwrap().unwrap();
            let mut out = [0; 8];
            assert_eq!(decoder.read_body(&mut input, &mut out).unwrap(), 2);
            assert_eq!(&out[..2], b"ab");
            assert!(!decoder.reusable());
            assert_eq!(
                decoder.read_body(&mut input, &mut out).unwrap_err().kind(),
                ErrorKind::InvalidData
            );
            assert!(!decoder.reusable());
        }
    }

    #[test]
    fn continuous_short_reads_yield_without_waiting_for_new_readiness() {
        struct Ready<'a>(&'a [u8]);
        impl Read for Ready<'_> {
            fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
                self.0.read(&mut out[..1])
            }
        }
        let mut input = Ready(
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n1;a=123456789\r\nx\r\n0\r\n\r\n",
        );
        let mut decoder = Decoder::new(false);
        let mut yields = 0;
        loop {
            match decoder.read_head(&mut input) {
                Ok(Some(_)) => break,
                Err(e) if e.kind() == ErrorKind::Interrupted => yields += 1,
                result => panic!("{result:?}"),
            }
        }
        assert!(yields > 0);
        let mut out = [0];
        assert_eq!(
            decoder.read_body(&mut input, &mut out).unwrap_err().kind(),
            ErrorKind::Interrupted
        );
        assert_eq!(decoder.read_body(&mut input, &mut out).unwrap(), 1);
        assert_eq!(out, [b'x']);
        assert_eq!(decoder.read_body(&mut input, &mut out).unwrap(), 0);
    }

    #[test]
    fn many_normal_chunks_do_not_exhaust_the_extension_budget() {
        let wire = format!(
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nX-Fill: {}\r\n\r\n{}0\r\n\r\n",
            "x".repeat(12000),
            "10\r\n0123456789abcdef\r\n".repeat(17000)
        );
        let (_, body) = decode(wire.as_bytes(), 4096, false).unwrap();
        assert_eq!(body, b"0123456789abcdef".repeat(17000));
    }

    #[test]
    fn short_fixed_bodies_share_the_decoder_state_without_a_wire_allocation() {
        assert!(size_of::<Phase>() <= size_of::<Option<u64>>());
        for length in 1..=size_of::<u64>() {
            let mut decoder = Decoder::new(false);
            let body = &b"\0\xff\r\n\r\nxy"[..length];
            let mut wire =
                format!("HTTP/1.1 200 OK\r\nContent-Length: {length}\r\n\r\n").into_bytes();
            wire.extend_from_slice(body);
            let mut input = wire.as_slice();
            let head = decoder.read_head(&mut input).unwrap().unwrap();
            assert_eq!(head.length, Some(length as u64));
            assert_eq!(decoder.wire.capacity(), 0);
            assert_eq!(decoder.buffered_bytes(), size_of::<u64>());
            assert!(matches!(
                decoder.prepare_reader(true),
                Some(Http1BodyHint::Complete)
            ));
            assert!(decoder.prepare_reader(false).is_none());
            assert_eq!(decoder.read_body(&mut input, &mut []).unwrap(), 0);
            for byte in body {
                assert!(!decoder.reusable() && !decoder.complete());
                let mut out = [0];
                assert_eq!(decoder.read_body(&mut input, &mut out).unwrap(), 1);
                assert_eq!(out[0], *byte);
            }
            assert!(decoder.reusable());
            assert_eq!(decoder.read_body(&mut input, &mut [0]).unwrap(), 0);
        }
    }

    #[test]
    fn only_fixed_complete_replies_can_skip_a_separate_body_turn() {
        for (http1, head, body, ready) in [
            (true, false, "ok", true),
            (true, false, "o", false),
            (false, false, "ok", false),
            (true, true, "ok", false),
        ] {
            let mut decoder = Decoder::new(head);
            let wire = format!("HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{body}");
            decoder.read_head(&mut wire.as_bytes()).unwrap().unwrap();
            assert_eq!(
                matches!(decoder.prepare_reader(http1), Some(Http1BodyHint::Complete)),
                ready
            );
        }
    }

    #[test]
    fn large_body_handoff_preserves_allocation_and_checks_the_exact_boundary() {
        for (length, received, take, reuse) in [
            (4096, 4096, false, false),
            (4097, 4096, false, false),
            (4097, 4097, true, true),
            (4097, 4098, true, false),
        ] {
            let mut decoder = Decoder::new(false);
            let wire = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {length}\r\n\r\n{}",
                "z".repeat(received)
            );
            decoder.read_head(&mut wire.as_bytes()).unwrap().unwrap();
            let original = decoder.wire.as_ptr();
            let body = decoder.take_large_body();
            assert_eq!(body.is_some(), take);
            assert_eq!(decoder.reusable(), reuse);
            if let Some(body) = body {
                assert_eq!(body.as_ptr(), original);
                assert_eq!(body, vec![b'z'; length]);
                assert!(decoder.complete());
                assert_eq!(decoder.buffered_bytes(), 0);
                assert!(decoder.take_large_body().is_none());
            } else {
                assert!(!decoder.complete());
                assert_eq!(decoder.wire.as_ptr(), original);
                assert_eq!(decoder.wire.len(), received);
            }
        }
    }

    #[test]
    fn partial_handoff_keeps_the_remaining_length_and_requires_the_last_byte_for_reuse() {
        for received in [4097, 8150] {
            let mut decoder = Decoder::new(false);
            let wire = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: 65536\r\n\r\n{}",
                "z".repeat(received)
            );
            let head = decoder.read_head(&mut wire.as_bytes()).unwrap().unwrap();
            assert_eq!(head.length, Some(65536));
            assert!(decoder.prepare_reader(true).is_none());
            let original = decoder.wire.as_ptr();
            let body = decoder.take_large_body().unwrap();
            assert_eq!(body.as_ptr(), original);
            assert_eq!(body.len(), received);
            assert_eq!(decoder.buffered_bytes(), 0);
            assert!(decoder.take_large_body().is_none());
            assert!(!decoder.reusable());
            let remaining = 65536 - received;
            let mut tail = &vec![b'x'; remaining - 1][..];
            let mut out = [0; BLOCK];
            while !tail.is_empty() {
                let n = decoder.read_body(&mut tail, &mut out).unwrap();
                assert!(n > 0 && out[..n].iter().all(|b| *b == b'x'));
            }
            assert!(!decoder.reusable());
            let mut last = &b"!"[..];
            assert_eq!(decoder.read_body(&mut last, &mut out).unwrap(), 1);
            assert_eq!(out[0], b'!');
            assert!(decoder.reusable());
        }
    }

    #[test]
    fn fixed_and_close_delimited_bodies_release_consumed_prefetch() {
        for framing in ["Content-Length: 12\r\n", ""] {
            let mut decoder = Decoder::new(false);
            let wire = format!("HTTP/1.1 200 OK\r\n{framing}\r\nabcdefghi");
            let mut tail = &b"jkl"[..];
            decoder.read_head(&mut wire.as_bytes()).unwrap().unwrap();
            assert!(decoder.prepare_reader(true).is_none());
            #[cfg(windows)]
            let Some(Http1BodyHint::Grow(charge)) = decoder.track_prefix() else {
                panic!("partial prefetch must report its release");
            };
            let mut out = [0; 12];
            assert_eq!(decoder.read_body(&mut tail, &mut out[..4]).unwrap(), 4);
            assert!(decoder.buffered_bytes() >= 9);
            #[cfg(windows)]
            assert_eq!(charge.load(Ordering::Relaxed), decoder.buffered_bytes());
            assert_eq!(decoder.read_body(&mut tail, &mut out[4..]).unwrap(), 5);
            assert_eq!(decoder.buffered_bytes(), 0);
            #[cfg(windows)]
            assert_eq!(
                charge.load(Ordering::Relaxed),
                Http1BodyHint::PREFIX_RELEASED
            );
            assert_eq!(tail, b"jkl");
            assert_eq!(decoder.read_body(&mut tail, &mut out[9..]).unwrap(), 3);
            assert_eq!(&out, b"abcdefghijkl");
            assert_eq!(decoder.read_body(&mut tail, &mut out).unwrap(), 0);
            assert_eq!(decoder.reusable(), !framing.is_empty());
        }
    }

    #[test]
    fn fragmented_heads_and_interims_keep_only_the_fixed_body() {
        for interim in ["", "HTTP/1.1 103 Early Hints\r\n\r\n"] {
            for suffix in ["", "unsolicited"] {
                for body in ["ok", "123456789abcdef"] {
                    let mut decoder = Decoder::new(false);
                    let wire = format!(
                        "{interim}HTTP/1.1 200 OK\r\nX-Fill: {}\r\nContent-Length: {}\r\n\r\n{body}{suffix}",
                        "v".repeat(7000),
                        body.len()
                    );
                    let mut input = Fragments {
                        wire: wire.as_bytes(),
                        quantum: 4100,
                        blocked: true,
                    };
                    assert!(decoder.read_head(&mut input).unwrap().is_none());
                    assert_eq!(decoder.read_head(&mut input).unwrap().unwrap().status, 200);
                    assert!(matches!(
                        decoder.prepare_reader(true),
                        Some(Http1BodyHint::Complete)
                    ));
                    assert!(decoder.buffered_bytes() <= body.len().max(INLINE));
                    let mut out = [0; 32];
                    let n = decoder.read_body(&mut input, &mut out).unwrap();
                    assert_eq!(&out[..n], body.as_bytes());
                    assert_eq!(decoder.buffered_bytes(), 0);
                    assert_eq!(decoder.reusable(), suffix.is_empty());
                }
            }
        }
    }

    #[test]
    fn http1_chunked_reader_releases_a_large_consumed_head() {
        let mut decoder = Decoder::new(false);
        let wire = format!(
            "HTTP/1.1 200 OK\r\nX-Test: {}\r\nTransfer-Encoding: chunked\r\n\r\n1\r\nx\r\n0\r\n\r\n",
            "a".repeat(5000)
        );
        let mut input = wire.as_bytes();
        decoder.read_head(&mut input).unwrap().unwrap();
        assert!(decoder.prepare_reader(true).is_some());
        assert_eq!(decoder.buffered_bytes(), INITIAL_CHUNK_BUFFER);
        let mut out = [0];
        assert_eq!(decoder.read_body(&mut input, &mut out).unwrap(), 1);
        assert_eq!(out, [b'x']);
        assert_eq!(decoder.read_body(&mut input, &mut out).unwrap(), 0);
        assert!(decoder.reusable());
    }

    #[test]
    fn http1_fragmented_metadata_requests_a_charge_before_growing() {
        let mut decoder = Decoder::new(false);
        let mut head = &b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n"[..];
        decoder.read_head(&mut head).unwrap().unwrap();
        let Http1BodyHint::Grow(growth) = decoder.prepare_reader(true).unwrap() else {
            panic!("expected a growable chunk buffer")
        };
        let mut charged = decoder.buffered_bytes();
        assert!(charged <= 1024);
        let wire = format!(
            "1;foo={}\r\nx\r\n0\r\nX-Test: tail\r\n\r\n",
            "a".repeat(7000)
        );
        let mut input = Fragments {
            wire: wire.as_bytes(),
            quantum: 300,
            blocked: false,
        };
        let mut body = vec![];
        let mut out = [0];
        for _ in 0..128 {
            let read = decoder.read_body(&mut input, &mut out);
            assert!(decoder.buffered_bytes() <= charged);
            match read {
                Ok(0) => break,
                Ok(1) => body.push(out[0]),
                Err(e) if e.kind() == ErrorKind::Interrupted => {
                    let requested = growth.load(Ordering::Relaxed);
                    assert!(requested > charged && requested <= BLOCK);
                    charged = requested;
                }
                Err(e) if e.kind() == ErrorKind::WouldBlock => {}
                other => panic!("{other:?}"),
            }
        }
        assert!(decoder.reusable());
        assert_eq!(charged, BLOCK);
        assert_eq!(body, b"x");
    }

    #[test]
    fn body_never_grows_the_buffer_charged_at_handoff() {
        let mut decoder = Decoder::new(false);
        let mut head = &b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n"[..];
        decoder.read_head(&mut head).unwrap().unwrap();
        assert!(decoder.prepare_reader(false).is_none());
        let charged = decoder.buffered_bytes();
        let wire = format!("1;foo={}\r\nx\r\n0\r\n\r\n", "a".repeat(7000));
        let mut input = wire.as_bytes();
        let mut out = [0];
        assert_eq!(decoder.read_body(&mut input, &mut out).unwrap(), 1);
        assert_eq!(decoder.buffered_bytes(), charged);

        let mut decoder = Decoder::new(false);
        let mut head = &b"HTTP/1.1 200 OK\r\nContent-Length: 90000\r\n\r\n"[..];
        decoder.read_head(&mut head).unwrap().unwrap();
        assert_eq!(decoder.buffered_bytes(), 0);
    }

    #[test]
    fn bodyless_and_close_delimited_responses_use_distinct_eof_rules() {
        for (wire, length, head) in [
            (
                "HTTP/1.1 200 OK\r\nContent-Length: 9000000000\r\n\r\n",
                Some(9000000000),
                true,
            ),
            (
                "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n",
                None,
                true,
            ),
            ("HTTP/1.1 204 No Content\r\n\r\n", Some(0), false),
            (
                "HTTP/1.1 205 Reset Content\r\nContent-Length: 0\r\n\r\n",
                Some(0),
                false,
            ),
            (
                "HTTP/1.1 304 Not Modified\r\nContent-Length: 1024\r\n\r\n",
                Some(0),
                false,
            ),
        ] {
            let (head, body) = decode(wire.as_bytes(), 1, head).unwrap();
            assert_eq!(head.length, length);
            assert!(body.is_empty());
        }
        let (head, body) = decode(b"HTTP/1.0 200 OK\r\n\r\nclose", 1, false).unwrap();
        assert_eq!(head.length, None);
        assert_eq!(body, b"close");
    }

    #[test]
    fn content_length_matches_generic_field_and_unsigned_decimal_checks() {
        let check = |value: &str| {
            let line = format!("cOnTeNt-LeNgTh:{value}");
            let expected = field(&line)
                .ok()
                .map(|(_, value)| value)
                .filter(|value| value.bytes().all(|b| b.is_ascii_digit()))
                .and_then(|value| value.parse::<u64>().ok())
                .ok_or(ErrorKind::InvalidData);
            let wire = format!("HTTP/1.1 200 OK\r\n{line}\r\n\r\n");
            let actual = Decoder::new(false)
                .read_head(&mut wire.as_bytes())
                .map(|head| head.unwrap().length.unwrap())
                .map_err(|error| error.kind());
            assert_eq!(actual, expected, "{value:?}");
        };
        for value in [
            "",
            " \t ",
            "0",
            " \t0002\t ",
            "18446744073709551615",
            "18446744073709551616",
            " \t+1",
            " 1, 1",
            " ２",
            "1\u{a0}",
        ] {
            check(value);
        }
        check(&format!("{}{}", "0".repeat(1000), u64::MAX));
        for byte in 0..=127u8 {
            let ch = char::from(byte);
            check(&format!("{ch}1"));
            check(&format!("1{ch}2"));
            check(&format!("1{ch}"));
        }
    }

    #[test]
    fn content_length_requires_the_exact_name_and_colon_across_fragments() {
        let wire = b"HTTP/1.1 200 OK\r\nContent-Length-X: a\r\nCONTENT-LENGTH:\t02 \r\n\r\nok";
        for quantum in [1, wire.len()] {
            let (head, body) = decode(wire, quantum, false).unwrap();
            assert_eq!(head.headers, [header("Content-Length-X", "a")]);
            assert_eq!(head.length, Some(2));
            assert_eq!(body, b"ok");
        }
    }

    #[test]
    fn rejects_ambiguous_or_unsupported_heads_and_truncated_messages() {
        for wire in [
            "HTTP/1.1 100 Continue\r\n\r\n",
            "HTTP/1.1 101 Switching Protocols\r\nConnection: upgrade\r\n\r\n",
            "HTTP/2 200 OK\r\n\r\n",
            "HTTP/1.1 200\r\n\r\n",
            "HTTP/1.1 2000 OK\r\n\r\n",
            "HTTP/1.1  200 OK\r\n\r\n",
            "HTTP/1.1 099 invalid\r\n\r\n",
            "HTTP/1.é 200 OK\r\n\r\n",
            "HTTP/1.1 20é OK\r\n\r\n",
            "HTTP/1.1 600 bad\r\n\r\n",
            "HTTP/1.1 2xx bad\r\n\r\n",
            "HTTP/1.1 200 OK\r\n Bad: folding\r\n\r\n",
            "HTTP/1.1 200 OK\r\nBad: value\nOther: x\r\n\r\n",
            "HTTP/1.1 200 OK\r\nConnection: x, ,y\r\n\r\n",
            "HTTP/1.1 200 OK\r\nConnection: Content-Length\r\nContent-Length: 1\r\n\r\nx",
            "HTTP/1.1 200 OK\r\nConnection: transfer-encoding\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
            "HTTP/1.1 200 OK\r\nContent-Length: 1\r\nContent-Length: 1\r\n\r\nx",
            "HTTP/1.1 200 OK\r\nContent-Length : 1\r\n\r\nx",
            "HTTP/1.1 200 OK\r\nContent-Length: 1\r\nCONTENT-LENGTH:\t1\r\n\r\nx",
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\ncontent-length:0\r\n\r\n0\r\n\r\n",
            "HTTP/1.1 200 OK\r\nContent-Length: +1\r\n\r\nx",
            "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
            "HTTP/1.0 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
            "HTTP/1.1 200 OK\r\nTransfer-Encoding: gzip, chunked\r\n\r\n0\r\n\r\n",
            "HTTP/1.1 204 No Content\r\nContent-Length: 1\r\n\r\nx",
            "HTTP/1.1 205 Reset Content\r\nContent-Length: 1\r\n\r\nx",
            "HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nab",
            "HTTP/1.1 200 OK\r\nContent-Length: 1",
        ] {
            for quantum in [1, wire.len()] {
                assert!(decode(wire.as_bytes(), quantum, false).is_err(), "{wire:?}");
            }
        }
        for body in [
            "",
            "-1\r\nx\r\n0\r\n\r\n",
            "1;=x\r\nx\r\n0\r\n\r\n",
            "10000000000000000\r\n",
            "1\r\n",
            "1\r\nx",
            "1\r\nx\n0\r\n\r\n",
            "0\r\n",
            "0\r\nX\r\n\r\n",
            "0\r\nContent-Length: 8\r\n\r\n",
        ] {
            let wire = format!("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n{body}");
            assert!(decode(wire.as_bytes(), 1, false).is_err(), "{body:?}");
        }
    }

    #[test]
    fn limits_metadata_and_reserves_downstream_framing_space() {
        for wire in [
            format!(
                "{}HTTP/1.1 204 OK\r\n\r\n",
                "HTTP/1.1 100 OK\r\n\r\n".repeat(20)
            ),
            format!("HTTP/1.1 200 OK\r\n{}\r\n", "X: y\r\n".repeat(60)),
            format!("HTTP/1.1 200 OK\r\nX: {}\r\n\r\n", "x".repeat(16384)),
            format!(
                "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n0;{}\r\n\r\n",
                "x".repeat(8192)
            ),
            format!(
                "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n{}0\r\n\r\n",
                "1;a=b\r\nx\r\n".repeat(5000)
            ),
            format!(
                "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n{}\r\n",
                "X: y\r\n".repeat(65)
            ),
        ] {
            assert!(decode(wire.as_bytes(), 4096, false).is_err());
        }
    }
}

#[test]
fn only_end_to_end_response_trailers_survive_connection_filtering() {
    let mut input = &b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: Foo\r\n\r\n0\r\nFoo: local\r\nX-Request-Id: replacement\r\nSet-Cookie: secret\r\nX-End: ok\r\n\r\n"[..];
    let mut decoder = Decoder::new(false);
    decoder.read_head(&mut input).unwrap().unwrap();
    let slot = decoder.capture_trailers().unwrap();
    assert_eq!(decoder.read_body(&mut input, &mut [0]).unwrap(), 0);
    assert_eq!(
        slot.take(),
        vec![Header {
            name: "x-end".into(),
            value: "ok".into()
        }]
    );
}
