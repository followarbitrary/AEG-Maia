//! Bounded, incremental HTTP/1 framing; no routing or socket I/O.

use crate::types::{
    BodyMode, Header, HttpContext, MAX_BUFFERED_BODY_BYTES, MAX_HEADERS, Request, Version,
    forbidden_trailer, is_token, parse_authority_ref, valid_header_value,
};
use crate::wire::SpareStrings;
use memchr::{memchr2_iter, memmem};
use std::cell::Cell;
use std::collections::BTreeSet;
use std::task::Poll;

// One short URI and one initial header allocation per thread. The parser
// takes ownership before doing any work, including invoking user callbacks.
thread_local! {
    static SPARE_METHOD: SpareStrings = const { SpareStrings::new() };
    static SPARE_HEAD: Cell<(String, Vec<Header>)> = const { Cell::new((String::new(), Vec::new())) };
}

#[cfg(test)]
pub(super) fn take_spare_head() -> (String, Vec<Header>) {
    SPARE_HEAD.take()
}

fn scrub(text: &mut String) {
    let mut bytes = std::mem::take(text).into_bytes();
    if bytes.capacity() <= 128 {
        bytes.clear();
        bytes.resize(bytes.capacity(), 0);
        bytes.clear();
        *text = String::from_utf8(bytes).expect("empty string");
    }
}

/// Release only data the driver no longer needs for framing or access logs.
pub(super) fn recycle_head(request: &mut Request) {
    let mut uri = std::mem::take(&mut request.uri);
    scrub(&mut uri);
    let headers = recycled_fields(std::mem::take(&mut request.headers));
    SPARE_HEAD.set((uri, headers));
}

pub(crate) fn recycled_fields(mut headers: Vec<Header>) -> Vec<Header> {
    // Vec's first push allocates four Header slots. Never pass a larger
    // capacity to a later small request or retain a large head off-budget.
    if headers.capacity() == 4 {
        for field in &mut headers {
            scrub(&mut field.name);
            scrub(&mut field.value);
        }
    } else {
        headers = Vec::new();
    }
    headers
}

// Unlike headers, the method is used through final response framing.
pub(super) fn recycle_method(mut method: String) {
    scrub(&mut method);
    SPARE_METHOD.with(|spares| spares.put(method));
}

#[test]
fn recycled_methods_across_a_batch_keep_exact_charges() {
    let take = || SPARE_METHOD.with(SpareStrings::take);
    while take().capacity() != 0 {}
    recycle_method("DELETE".to_owned());
    recycle_method("GET".to_owned());
    let slot = take();
    assert!(slot.is_empty());
    let ptr = slot.as_ptr();
    let method = fill_text(slot, "PUT");
    assert_eq!(method.as_ptr(), ptr);
    assert_eq!(method, "PUT");
    let longer = take();
    assert!(longer.is_empty());
    assert_eq!(longer.capacity(), 6);
    let shorter = fill_text(longer, "GET");
    assert_eq!(shorter.capacity(), 3);
    assert_eq!(shorter, "GET");
}

// When a short value changes length, keep its already scrubbed buffer for
// the next matching length. Take first so even colliding lengths can alternate.
// The common equal-length path never touches the four extra slots (128 B total).
fn fill_value(mut spare: String, value: &str) -> String {
    let old = spare.capacity();
    let len = value.len();
    if old != len && (1..=32).contains(&old) && (1..=32).contains(&len) {
        debug_assert!(spare.is_empty());
        thread_local! {
            static VALUES: [Cell<String>; 4] = const { [const { Cell::new(String::new()) }; 4] };
        }
        spare = VALUES.with(|slots| {
            let candidate = slots[len % slots.len()].take();
            slots[old % slots.len()].set(spare);
            candidate
        });
    }
    fill_text(spare, value)
}

fn fill_text(mut spare: String, value: &str) -> String {
    // Use exactly the capacity this request would have been charged.
    if spare.capacity() != value.len() {
        return value.to_owned();
    }
    debug_assert!(spare.is_empty());
    spare.push_str(value);
    spare
}

/// Refill only scrubbed slots of the same size. Never expose spare fields
/// past the end of this head, even when the new head has no fields at all.
pub(crate) struct HeadFields {
    headers: Vec<Header>,
    used: usize,
}

impl HeadFields {
    pub(crate) fn new(headers: Vec<Header>) -> Self {
        Self { headers, used: 0 }
    }

    pub(crate) fn push(&mut self, name: &str, value: &str) {
        if let Some(field) = self.headers.get_mut(self.used) {
            field.name = fill_text(std::mem::take(&mut field.name), name);
            field.value = fill_value(std::mem::take(&mut field.value), value);
        } else {
            self.headers.push(Header {
                name: name.to_owned(),
                value: value.to_owned(),
            });
        }
        self.used += 1;
    }

    pub(crate) fn finish(mut self) -> Vec<Header> {
        if self.used == 0 {
            return Vec::new();
        }
        self.headers.truncate(self.used);
        self.headers
    }
}

/// Lines from a UTF-8 head whose CRLF framing has already been validated.
/// Structural byte searches share the architecture backend with validation.
struct HeadLines<'a>(Option<&'a str>);

impl<'a> Iterator for HeadLines<'a> {
    type Item = &'a str;

    fn next(&mut self) -> Option<Self::Item> {
        let rest = self.0.take()?;
        if let Some(end) = crate::byteclass::find(rest.as_bytes(), b'\r') {
            // A CR in this bounded, validated head always has an LF successor.
            debug_assert_eq!(rest.as_bytes().get(end + 1), Some(&b'\n'));
            self.0 = Some(&rest[end + 2..]);
            Some(&rest[..end])
        } else {
            Some(rest)
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct ParseLimits {
    pub max_header_bytes: usize,
    pub max_body_bytes: usize,
}

#[derive(Debug)]
pub struct ParsedRequest {
    pub request: Request,
    /// Bytes belonging to exactly this request; any pipeline remains untouched.
    pub consumed: usize,
    pub keep_alive: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParseError {
    pub status: u16,
    /// Static text only: failures must never reflect untrusted input.
    pub message: &'static str,
}

fn error(status: u16, message: &'static str) -> ParseError {
    ParseError { status, message }
}

/// Response framing metadata, not a validated request or access-log record.
/// Only an exact, supported request line can establish this context.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ResponseFraming {
    pub version: Version,
    pub head: bool,
}

impl Default for ResponseFraming {
    fn default() -> Self {
        Self {
            version: Version::Http11,
            head: false,
        }
    }
}

/// The driver keeps the context while the parser consumes HTTP/1 framing.
#[derive(Debug)]
pub(super) struct Incoming {
    pub ctx: HttpContext,
    pub websocket: bool,
    pub consumed: usize,
    pub keep_alive: bool,
}

pub(super) struct ParsedHead {
    parsed: Incoming,
    head_length: usize,
    chunks: Option<ChunkDecoder>,
    // Computed once, only when a head survives a receive operation.
    header_capacity: Option<usize>,
}

impl ParsedHead {
    pub(super) fn context_mut(&mut self) -> &mut HttpContext {
        &mut self.parsed.ctx
    }

    /// Before consuming any body bytes, only chunked framing has unknown length.
    pub(super) fn body_length(&self) -> Option<usize> {
        self.chunks
            .is_none()
            .then_some(self.parsed.consumed - self.head_length)
    }
}

/// Includes worst-case one-byte chunks, bounded extra metadata, and termination.
pub(super) fn max_request_bytes(limits: ParseLimits) -> usize {
    limits
        .max_header_bytes
        .saturating_mul(2)
        .saturating_add(limits.max_body_bytes.saturating_mul(6))
        .saturating_add(128)
}

/// Count decoded entity bytes independently of retained storage. The chunk
/// size limit and read-rate checks must survive receive-buffer compaction.
#[derive(Default)]
struct Receiver {
    mode: BodyMode,
    decoded: usize,
}

impl Receiver {
    fn push(&mut self, body: &mut Vec<u8>, bytes: &[u8], limit: usize) -> Result<(), ParseError> {
        // HTTP/1 charges only after compacting the wire buffer.
        self.mode
            .deliver(body, bytes, limit, || limit)
            .map_err(|status| error(status, "Upload rejected"))?;
        self.decoded += bytes.len();
        Ok(())
    }
}

/// Only the parser compacts the receive buffer. The driver appends new bytes
/// until a request completes, then calls reset after consuming it.
#[derive(Default)]
pub(super) struct RequestParser {
    last_input_length: usize,
    head_scanned: usize,
    request_line_start: usize,
    request_line_done: bool,
    head: Option<ParsedHead>,
    head_pending: bool,
    receiver: Receiver,
    framing: Option<ResponseFraming>,
    #[cfg(test)]
    pub parse_passes: usize,
    #[cfg(test)]
    pub head_passes: usize,
    #[cfg(test)]
    pub head_decodes: usize,
    #[cfg(test)]
    pub head_scan_bytes: usize,
}

impl RequestParser {
    pub fn reset(&mut self) {
        self.last_input_length = 0;
        self.head_scanned = 0;
        self.request_line_start = 0;
        self.request_line_done = false;
        self.head = None;
        self.head_pending = false;
        self.receiver = Receiver::default();
        self.framing = None;
    }

    pub(super) fn take_body_mode(&mut self) -> BodyMode {
        std::mem::take(&mut self.receiver.mode)
    }

    pub(super) fn exchange(&mut self) -> Option<&mut (dyn crate::types::Exchange + 'static)> {
        match &mut self.receiver.mode {
            BodyMode::Exchange(exchange) => Some(exchange.as_mut()),
            _ => None,
        }
    }

    pub(super) fn continue_upload(
        &mut self,
        upload: Box<dyn crate::types::Exchange>,
    ) -> Option<HttpContext> {
        let head = self.head.as_mut()?;
        let ctx = head.parsed.ctx.take_for_duplex_log();
        // Keep the existing charge for declaration and connection name storage.
        self.receiver.mode = BodyMode::Exchange(upload);
        Some(ctx)
    }

    pub(super) fn take_incomplete_request(&mut self) -> Option<HttpContext> {
        self.head.take().map(|head| head.parsed.ctx)
    }

    pub fn response_framing(&self) -> ResponseFraming {
        self.framing.unwrap_or_default()
    }

    pub(super) fn head_length(&self) -> Option<usize> {
        self.head.as_ref().map(|head| head.head_length)
    }

    pub(super) fn head_pending(&self) -> bool {
        self.head_pending
    }

    pub(super) fn pending_upload(&self) -> bool {
        self.head_pending
            && self
                .head
                .as_ref()
                .is_some_and(|head| head.body_length() != Some(0))
    }

    /// Limit geometric growth to this request when its final size is known.
    pub(super) fn expected_length(&self) -> Option<usize> {
        let head = self.head.as_ref()?;
        head.chunks.is_none().then_some(head.parsed.consumed)
    }

    /// Count entity data only. Chunk sizes, extensions and trailers do not
    /// contribute to meeting the minimum transfer rate.
    pub(super) fn body_bytes(&self, input_len: usize) -> usize {
        self.head.as_ref().map_or(0, |head| {
            if self.head_pending
                || head.chunks.is_some()
                || !matches!(self.receiver.mode, BodyMode::Buffer)
            {
                self.receiver.decoded
            } else {
                input_len.saturating_sub(head.head_length)
            }
        })
    }

    pub(super) fn retained_bytes(&self) -> usize {
        crate::upload::retained_bytes(
            self.head
                .as_ref()
                .and_then(|h| h.header_capacity)
                .unwrap_or(0),
            self.head.as_ref().map(|h| &h.parsed.ctx),
            self.receiver.mode.exchange_bytes().saturating_add(
                self.head
                    .as_ref()
                    .and_then(|h| h.chunks.as_ref())
                    .map_or(0, |c| crate::types::trailer_bytes(&c.trailers)),
            ),
        )
    }

    pub(super) fn trim_body_capacity(&mut self, excess: usize) {
        if let Some(head) = &mut self.head {
            // Split spare space between decoded data and the next wire
            // fragment. Trimming to len would reallocate on every byte.
            let body = &mut head.parsed.ctx.request.body;
            let spare = body
                .capacity()
                .saturating_sub(excess)
                .saturating_sub(body.len());
            body.shrink_to(body.len() + spare / 2);
        }
    }

    // After validating Content-Length, bypass the receive Vec for further
    // discarded bytes. Leave any bytes from the next request to the parser.
    pub(super) fn discard_remaining(&self) -> usize {
        if !matches!(self.receiver.mode, BodyMode::Discard) {
            return 0;
        }
        self.head
            .as_ref()
            .and_then(ParsedHead::body_length)
            .unwrap_or(0)
    }

    #[cfg(not(any(windows, target_os = "linux")))]
    pub(super) fn discard_prefix(&mut self, count: usize) -> usize {
        let skip = count.min(self.discard_remaining());
        if skip == 0 {
            return 0;
        }
        let head = self.head.as_mut().expect("fixed discard body");
        head.parsed.consumed -= skip;
        self.receiver.decoded += skip;
        if head.parsed.consumed == head.head_length {
            // Completion can leave input.len() unchanged.
            self.last_input_length = 0;
        }
        skip
    }

    #[cfg(any(windows, target_os = "linux"))]
    pub(super) fn large_upload_remaining(&self) -> usize {
        let BodyMode::Exchange(exchange) = &self.receiver.mode else {
            return 0;
        };
        if !exchange.large_http1_uploads() {
            return 0;
        }
        self.head
            .as_ref()
            .and_then(ParsedHead::body_length)
            .unwrap_or(0)
    }

    #[cfg(any(windows, target_os = "linux"))]
    // A fixed-length exchange has already consumed the previous batch and
    // explicitly returned Receive. Hand it just the body, leaving any pipeline
    // to the normal parser. Chunked data still needs framing validation.
    pub(super) fn deliver_prefix(&mut self, bytes: &[u8]) -> Result<usize, u16> {
        if !(matches!(self.receiver.mode, BodyMode::Discard)
            || matches!(self.receiver.mode, BodyMode::Exchange(_)))
        {
            return Ok(0);
        }
        let Some(head) = self.head.as_mut() else {
            return Ok(0);
        };
        let skip = bytes.len().min(head.body_length().unwrap_or(0));
        if skip == 0 {
            return Ok(0);
        }
        if let BodyMode::Exchange(exchange) = &mut self.receiver.mode {
            exchange.chunk(&bytes[..skip])?;
        }
        head.parsed.consumed -= skip;
        self.receiver.decoded += skip;
        if head.parsed.consumed == head.head_length {
            // Completion can leave input.len() unchanged.
            self.last_input_length = 0;
        }
        Ok(skip)
    }

    #[cfg(test)]
    pub(super) fn parse_buffered(
        &mut self,
        input: &mut Vec<u8>,
        limits: ParseLimits,
        on_head: impl FnOnce(&mut ParsedHead, &[u8]) -> Result<BodyMode, ParseError>,
    ) -> Result<Option<Incoming>, ParseError> {
        self.parse_at(input, &mut 0, limits, |head, raw| {
            on_head(head, raw.unwrap()).map(Poll::Ready)
        })
    }

    /// The transport owns a mutable receive buffer. After incremental decoding,
    /// discard consumed chunk frames, keeping the original head for sampling
    /// and any unfinished line for the next read. The body moves directly to
    /// the handler on completion. The public slice parser retains wire offsets.
    /// Only the first head callback receives raw bytes. After Pending, retry
    /// the callback on wake even when the input has not changed.
    pub(super) fn parse_at(
        &mut self,
        input: &mut Vec<u8>,
        start: &mut usize,
        limits: ParseLimits,
        on_head: impl FnOnce(&mut ParsedHead, Option<&[u8]>) -> Result<Poll<BodyMode>, ParseError>,
    ) -> Result<Option<Incoming>, ParseError> {
        let result =
            self.parse_with_head(&input[*start..], limits, MAX_BUFFERED_BODY_BYTES, on_head)?;
        // Complete pipeline entries only advance a cursor. Compact a partial
        // request once, just before the driver needs space for another read.
        if result.is_none() && *start != 0 {
            input.drain(..*start);
            *start = 0;
        }
        if let Some(head) = self.head.as_mut() {
            head.header_capacity.get_or_insert_with(|| {
                let mut bytes = head.parsed.ctx.head_bytes();
                if let Some(chunks) = &head.chunks {
                    for name in chunks.declared.iter().chain(&chunks.connection_names) {
                        bytes = bytes.saturating_add(size_of::<String>() + name.capacity());
                    }
                }
                bytes
            });
            if self.head_pending {
                // Neither the body nor any pipelined suffix has been consumed.
                return Ok(None);
            }
            if let Some(chunks) = &mut head.chunks {
                let keep_from = match chunks.phase {
                    ChunkPhase::Size | ChunkPhase::Trailers => chunks.line_start,
                    _ => chunks.cursor,
                };
                if keep_from > head.head_length {
                    input.drain(head.head_length..keep_from);
                    chunks.cursor -= keep_from - head.head_length;
                    chunks.line_start = head.head_length;
                    self.last_input_length = input.len();
                }
            } else if !matches!(self.receiver.mode, BodyMode::Buffer) {
                // All bytes after the head belong to the incomplete fixed body.
                head.parsed.consumed -= input.len() - head.head_length;
                input.truncate(head.head_length);
                // A large prefix can arrive together with the head. Future
                // fixed upload batches bypass input, so shed its excess once.
                if cfg!(any(windows, target_os = "linux"))
                    && matches!(self.receiver.mode, BodyMode::Exchange(_))
                    && input.capacity() > input.len().saturating_add(1024)
                {
                    input.shrink_to_fit();
                }
                self.last_input_length = input.len();
            }
        }
        Ok(result)
    }

    pub fn parse(
        &mut self,
        input: &[u8],
        limits: ParseLimits,
    ) -> Result<Option<ParsedRequest>, ParseError> {
        // Standalone parsing does not allocate a request ID or run handlers.
        let parsed = self.parse_with_head(input, limits, limits.max_body_bytes, |head, _| {
            // Standalone HTTP parsing cannot take ownership of the upgraded stream.
            if head.parsed.websocket {
                return Err(error(501, "Protocol upgrade is not supported"));
            }
            Ok(Poll::Ready(BodyMode::Buffer))
        })?;
        Ok(parsed.map(|incoming| ParsedRequest {
            request: incoming.ctx.request,
            consumed: incoming.consumed,
            keep_alive: incoming.keep_alive,
        }))
    }

    fn parse_with_head(
        &mut self,
        input: &[u8],
        mut limits: ParseLimits,
        buffered_limit: usize,
        on_head: impl FnOnce(&mut ParsedHead, Option<&[u8]>) -> Result<Poll<BodyMode>, ParseError>,
    ) -> Result<Option<Incoming>, ParseError> {
        if input.len() == self.last_input_length && !self.head_pending {
            return Ok(None);
        }
        self.last_input_length = input.len();
        #[cfg(test)]
        {
            self.parse_passes += 1;
        }
        let mut raw = None;
        if self.head.is_none() {
            #[cfg(test)]
            {
                self.head_passes += 1;
            }
            let previous = self.head_scanned;
            let decoded = self.decode_head(input, limits);
            if !self.request_line_done && !matches!(decoded, Ok(Some(_))) {
                // Even an incomplete or rejected head may require a HEAD or
                // HTTP/1.0 error response. Keep the original framing error.
                let bound = input.len().min(limits.max_header_bytes.saturating_add(1));
                self.remember_request_line(&input[..bound], previous);
            }
            let Some(head) = decoded? else {
                return Ok(None);
            };
            self.framing = Some(ResponseFraming {
                version: head.parsed.ctx.version,
                head: head.parsed.ctx.method == "HEAD",
            });
            // A rejection must retain the same ID seen by the validation callback.
            raw = Some(&input[..head.head_length]);
            self.head = Some(head);
        }
        let Some(head) = self.head.as_mut() else {
            return Ok(None);
        };
        if raw.is_some() || self.head_pending {
            // A pending callback may change how much request state it owns.
            head.header_capacity = None;
            match on_head(head, raw)? {
                Poll::Pending => {
                    self.head_pending = true;
                    return Ok(None);
                }
                Poll::Ready(mode) => {
                    self.head_pending = false;
                    self.receiver.mode = mode;
                }
            }
        }
        if matches!(self.receiver.mode, BodyMode::Buffer) {
            limits.max_body_bytes = limits.max_body_bytes.min(buffered_limit);
            if head.parsed.consumed - head.head_length > limits.max_body_bytes {
                return Err(error(413, "Buffered request body too large"));
            }
        }
        if let Some(chunks) = head.chunks.as_mut() {
            if !chunks.decode(
                input,
                &mut self.receiver,
                &mut head.parsed.ctx.request.body,
                limits,
            )? {
                return Ok(None);
            }
            head.parsed.consumed = chunks.cursor;
            return Ok(Some(
                self.head.take().expect("complete chunked request").parsed,
            ));
        }
        let complete = input.len() >= head.parsed.consumed;
        let end = input.len().min(head.parsed.consumed);
        if end > head.head_length && (complete || !matches!(self.receiver.mode, BodyMode::Buffer)) {
            self.receiver.push(
                &mut head.parsed.ctx.request.body,
                &input[head.head_length..end],
                limits.max_body_bytes,
            )?;
        }
        if !complete {
            return Ok(None);
        }
        let head = self.head.take().expect("complete parsed head");
        Ok(Some(head.parsed))
    }

    fn remember_request_line(&mut self, prefix: &[u8], previous: usize) {
        let start = previous.saturating_sub(1).max(self.request_line_start);
        #[cfg(test)]
        {
            self.head_scan_bytes += prefix.len() - start;
        }
        if let Some(end) = memmem::find(&prefix[start..], b"\r\n") {
            self.request_line_done = true;
            // Cache error-response metadata only. Request-line errors must
            // still wait for the full head's framing and UTF-8 validation.
            self.framing = std::str::from_utf8(&prefix[self.request_line_start..start + end])
                .ok()
                .and_then(|line| parse_request_line(line).ok())
                .map(|(method, _, version)| ResponseFraming {
                    version,
                    head: method == "HEAD",
                });
        }
    }

    /// Search only appended bytes, retaining delimiter overlap across reads.
    /// memchr uses runtime-selected SIMD where supported, with a portable fallback;
    /// no target-cpu flags, unaligned loads or unsafe code are needed here.
    fn decode_head(
        &mut self,
        input: &[u8],
        limits: ParseLimits,
    ) -> Result<Option<ParsedHead>, ParseError> {
        let prefix = &input[..input.len().min(limits.max_header_bytes.saturating_add(1))];
        // The private driver appends input with fixed limits until reset().
        debug_assert!(self.head_scanned <= prefix.len());
        if !self.request_line_done {
            // Ignore leading CRLF only for delimiter searches. They still count
            // toward the header budget and every wire offset (RFC 9112 §2.2).
            while prefix[self.request_line_start..].starts_with(b"\r\n") {
                self.request_line_start += 2;
                #[cfg(test)]
                {
                    self.head_scan_bytes += 2;
                }
            }
        }
        let start = self
            .head_scanned
            .saturating_sub(3)
            .max(self.request_line_start);
        #[cfg(test)]
        {
            self.head_scan_bytes += prefix.len() - start;
        }
        // Amortize the searcher's SIMD setup across complete request heads.
        // Tiny reads keep memmem's short-haystack path.
        static END: std::sync::LazyLock<memmem::Finder<'static>> =
            std::sync::LazyLock::new(|| memmem::Finder::new(b"\r\n\r\n"));
        let rest = &prefix[start..];
        let head_end = if rest.len() < 64 {
            memmem::find(rest, b"\r\n\r\n")
        } else {
            END.find(rest)
        }
        .map(|offset| start + offset + 4);
        // Preserve 431 precedence when a complete delimiter crosses the limit.
        if head_end.is_some_and(|end| end > limits.max_header_bytes) {
            return Err(error(431, "Request headers too large"));
        }
        let end = head_end.unwrap_or(prefix.len());
        let start = self.head_scanned.saturating_sub(1);
        #[cfg(test)]
        {
            self.head_scan_bytes += end - start;
        }
        // Revisit a trailing CR to check its newly arrived successor. Use the
        // whole bounded head for neighbour checks, never body/pipeline bytes.
        validate_line_endings(&prefix[..end], start)?;
        self.head_scanned = end;
        if head_end.is_none() && input.len() > limits.max_header_bytes {
            return Err(error(431, "Request headers too large"));
        }
        let Some(end) = head_end else {
            return Ok(None);
        };
        #[cfg(test)]
        {
            self.head_decodes += 1;
        }
        parse_head(&input[..end], self.request_line_start, limits).map(Some)
    }
}

/// Parse one origin-form, HTTP(S) absolute-form, or OPTIONS * request.
/// Incomplete input is not an error.
/// Unsupported framing fails at the complete head, without waiting for a body.
pub fn parse_request(
    input: &[u8],
    limits: ParseLimits,
) -> Result<Option<ParsedRequest>, ParseError> {
    RequestParser::default().parse(input, limits)
}

/// Decode an already delimited, CRLF-validated head exactly once.
fn parse_head(
    head: &[u8],
    request_line_start: usize,
    limits: ParseLimits,
) -> Result<ParsedHead, ParseError> {
    let text = std::str::from_utf8(&head[request_line_start..head.len() - 4])
        .map_err(|_| error(400, "Invalid request headers"))?;
    let mut lines = HeadLines(Some(text));
    let request_line = lines.next().unwrap_or_default();
    let (method, target, version) = parse_request_line(request_line)?;
    let (uri, spare) = SPARE_HEAD.take();
    let mut headers = HeadFields::new(spare);
    let mut host = false;
    let mut content_length = None;
    let mut transfer_encoding = None;
    let mut trailer_names = BTreeSet::new();
    let mut connection_names = BTreeSet::new();
    let mut unsupported_expect = false;
    let mut upgrade = false;
    let mut websocket = false;
    let mut connection_close = false;
    let mut connection_keep_alive = false;
    for line in lines {
        if headers.used == MAX_HEADERS {
            return Err(error(431, "Too many request headers"));
        }
        if line.starts_with([' ', '\t']) {
            return Err(error(400, "Obsolete header folding is not supported"));
        }
        let colon = crate::byteclass::find(line.as_bytes(), b':')
            .ok_or_else(|| error(400, "Invalid header"))?;
        let (name, value) = (&line[..colon], &line[colon + 1..]);
        if !is_token(name) {
            return Err(error(400, "Invalid header name"));
        }
        let mut value = value.trim_matches([' ', '\t']);
        if !valid_header_value(value) {
            return Err(error(400, "Invalid header value"));
        }
        if name.eq_ignore_ascii_case("host") {
            if host || parse_authority_ref(value).is_err() {
                return Err(error(400, "Invalid Host header"));
            }
            host = true;
            // Validate the wire Host but route and log the target authority
            // for absolute-form requests (RFC 9112 §3.2.2).
            value = target.authority.unwrap_or(value);
        } else if name.eq_ignore_ascii_case("content-length") {
            if content_length.is_some()
                || value.is_empty()
                || !value.bytes().all(|b| b.is_ascii_digit())
            {
                return Err(error(400, "Invalid Content-Length"));
            }
            let length = value
                .parse::<usize>()
                .map_err(|_| error(400, "Invalid Content-Length"))?;
            content_length = Some(length);
        } else if name.eq_ignore_ascii_case("transfer-encoding") {
            if transfer_encoding.replace(value).is_some() {
                return Err(error(400, "Duplicate Transfer-Encoding"));
            }
        } else if name.eq_ignore_ascii_case("trailer") {
            for token in value.split(",").map(|v| v.trim_matches([' ', '\t'])) {
                if !is_token(token) || forbidden_trailer(token) {
                    return Err(error(400, "Invalid Trailer declaration"));
                }
                trailer_names.insert(token.to_ascii_lowercase());
            }
        } else if name.eq_ignore_ascii_case("expect") {
            unsupported_expect |= !value.eq_ignore_ascii_case("100-continue");
        } else if name.eq_ignore_ascii_case("upgrade") {
            upgrade = true;
            websocket |= value.eq_ignore_ascii_case("websocket");
        } else if name.eq_ignore_ascii_case("connection") {
            for token in value.split(',').map(|v| v.trim_matches([' ', '\t'])) {
                if !is_token(token) {
                    return Err(error(400, "Invalid Connection header"));
                }
                connection_close |= token.eq_ignore_ascii_case("close");
                connection_keep_alive |= token.eq_ignore_ascii_case("keep-alive");
                upgrade |= token.eq_ignore_ascii_case("upgrade");
                connection_names.insert(token.to_ascii_lowercase());
            }
        }
        headers.push(name, value);
    }
    let mut headers = headers.finish();
    if !host {
        if version == Version::Http11 {
            return Err(error(400, "Host header required"));
        }
        if let Some(authority) = target.authority {
            if headers.len() == MAX_HEADERS {
                return Err(error(431, "Too many request headers"));
            }
            headers.push(Header {
                name: "Host".into(),
                value: authority.to_owned(),
            });
        }
    }
    if transfer_encoding.is_some() && content_length.is_some() {
        return Err(error(400, "Ambiguous request framing"));
    }
    if let Some(value) = transfer_encoding {
        if version != Version::Http11 {
            return Err(error(400, "Transfer-Encoding requires HTTP/1.1"));
        }
        validate_transfer_encoding(value)?;
    }
    if !trailer_names.is_disjoint(&connection_names)
        || (!trailer_names.is_empty() && transfer_encoding.is_none())
    {
        return Err(error(400, "Invalid Trailer declaration"));
    }
    if unsupported_expect {
        return Err(error(417, "Unsupported expectation"));
    }
    if upgrade && !websocket {
        return Err(error(501, "Protocol upgrade is not supported"));
    }
    // Never enter the upload handler or send 100 Continue on an upgrade.
    if websocket && (transfer_encoding.is_some() || content_length.unwrap_or(0) != 0) {
        return Err(error(400, "WebSocket upgrade must not carry a body"));
    }
    let body_length = content_length.unwrap_or(0);
    if body_length > limits.max_body_bytes {
        return Err(error(413, "Request body too large"));
    }
    let consumed = head
        .len()
        .checked_add(body_length)
        .ok_or_else(|| error(413, "Request body too large"))?;
    let keep_alive = !connection_close && (version == Version::Http11 || connection_keep_alive);
    Ok(ParsedHead {
        parsed: Incoming {
            websocket,
            ctx: HttpContext::new(
                Request {
                    peer_addr: None,
                    tcp: None,
                    client_ip: None,
                    tls: None,
                    method: fill_text(SPARE_METHOD.with(SpareStrings::take), method),
                    uri: target.into_uri(uri),
                    version,
                    headers,
                    body: Vec::new(),
                },
                String::new(),
            ),
            consumed,
            keep_alive,
        },
        head_length: head.len(),
        header_capacity: None,
        chunks: transfer_encoding.map(|_| ChunkDecoder {
            cursor: head.len(),
            line_start: head.len(),
            phase: ChunkPhase::Size,
            metadata: 0,
            trailer_count: 0,
            trailers: Vec::new(),
            size_value: 0,
            size_digits: 0,
            size_done: false,
            declared: trailer_names.into_iter().collect(),
            connection_names: connection_names.into_iter().collect(),
        }),
    })
}

#[derive(Clone, Copy)]
enum ChunkPhase {
    Size,
    Data(usize),
    DataCr,
    DataLf,
    Trailers,
    Complete,
}

struct ChunkDecoder {
    cursor: usize,
    line_start: usize,
    phase: ChunkPhase,
    metadata: usize,
    trailer_count: usize,
    trailers: Vec<Header>,
    size_value: usize,
    size_digits: usize,
    size_done: bool,
    // Sorted, deduplicated, with no per-node tree allocations retained.
    declared: Box<[String]>,
    connection_names: Box<[String]>,
}

impl ChunkDecoder {
    // Only new bytes are inspected. Unfinished lines survive buffer compaction.
    fn line(
        &mut self,
        input: &[u8],
        limits: ParseLimits,
        trailer: bool,
        remaining: usize,
    ) -> Result<Option<std::ops::Range<usize>>, ParseError> {
        let budget = limits.max_header_bytes.saturating_add(120);
        let line_limit = budget.min(8192);
        while let Some(&byte) = input.get(self.cursor) {
            let previous_cr = self.cursor > self.line_start && input[self.cursor - 1] == b'\r';
            if (byte == b'\n' && !previous_cr) || (previous_cr && byte != b'\n') {
                return Err(error(400, "Chunk lines require CRLF"));
            }
            let mut redundant_zero = false;
            if !trailer && !self.size_done {
                if let Some(digit) = (byte as char).to_digit(16) {
                    redundant_zero = self.size_digits != 0 && self.size_value == 0;
                    self.size_value = self
                        .size_value
                        .checked_mul(16)
                        .and_then(|n| n.checked_add(digit as usize))
                        .ok_or_else(|| error(413, "Request body too large"))?;
                    if self.size_value > remaining {
                        return Err(error(413, "Request body too large"));
                    }
                    self.size_digits += 1;
                } else {
                    if self.size_digits == 0 {
                        return Err(error(400, "Invalid chunk size"));
                    }
                    self.size_done = true;
                }
            }
            // Minimal hex sizes and frame delimiters fit the worst-case
            // one-byte-chunk allowance. Only padding, extensions and trailers
            // consume the shared metadata budget, regardless of upload size.
            if trailer || redundant_zero || (self.size_done && !matches!(byte, b'\r' | b'\n')) {
                self.metadata = self.metadata.saturating_add(1);
                if self.metadata > budget {
                    return Err(error(431, "Chunk metadata too large"));
                }
            }
            self.cursor += 1;
            if self.cursor - self.line_start > line_limit {
                return Err(error(431, "Chunk line too large"));
            }
            if byte == b'\n' {
                let range = self.line_start..self.cursor - 2;
                self.line_start = self.cursor;
                return Ok(Some(range));
            }
        }
        Ok(None)
    }

    fn decode(
        &mut self,
        input: &[u8],
        receiver: &mut Receiver,
        body: &mut Vec<u8>,
        limits: ParseLimits,
    ) -> Result<bool, ParseError> {
        loop {
            match self.phase {
                ChunkPhase::Size => {
                    let Some(range) = self.line(
                        input,
                        limits,
                        false,
                        limits.max_body_bytes.saturating_sub(receiver.decoded),
                    )?
                    else {
                        return Ok(false);
                    };
                    let line = &input[range];
                    let mut end = self.size_digits;
                    let size = self.size_value;
                    parse_parameters(line, &mut end, false)?;
                    if end != line.len() {
                        return Err(error(400, "Invalid chunk extension"));
                    }
                    self.phase = if size == 0 {
                        ChunkPhase::Trailers
                    } else {
                        ChunkPhase::Data(size)
                    };
                }
                ChunkPhase::Data(remaining) => {
                    let count = remaining.min(input.len().saturating_sub(self.cursor));
                    if count == 0 {
                        return Ok(false);
                    }
                    receiver.push(
                        body,
                        &input[self.cursor..self.cursor + count],
                        limits.max_body_bytes,
                    )?;
                    self.cursor += count;
                    self.phase = if count == remaining {
                        ChunkPhase::DataCr
                    } else {
                        ChunkPhase::Data(remaining - count)
                    };
                }
                ChunkPhase::DataCr | ChunkPhase::DataLf => {
                    let Some(&byte) = input.get(self.cursor) else {
                        return Ok(false);
                    };
                    let cr = matches!(self.phase, ChunkPhase::DataCr);
                    if byte != if cr { b'\r' } else { b'\n' } {
                        return Err(error(400, "Chunk data requires CRLF"));
                    }
                    self.cursor += 1;
                    self.phase = if cr {
                        ChunkPhase::DataLf
                    } else {
                        ChunkPhase::Size
                    };
                    self.line_start = self.cursor;
                    if !cr {
                        self.size_value = 0;
                        self.size_digits = 0;
                        self.size_done = false;
                    }
                }
                ChunkPhase::Trailers => {
                    let Some(range) = self.line(input, limits, true, 0)? else {
                        return Ok(false);
                    };
                    if range.is_empty() {
                        if let BodyMode::Exchange(exchange) = &mut receiver.mode {
                            if !self.trailers.is_empty() {
                                exchange
                                    .trailers(std::mem::take(&mut self.trailers))
                                    .map_err(|status| error(status, "Trailers rejected"))?;
                            }
                        }
                        self.phase = ChunkPhase::Complete;
                        continue;
                    }
                    self.trailer_count += 1;
                    if self.trailer_count > MAX_HEADERS {
                        return Err(error(431, "Too many trailers"));
                    }
                    let line = std::str::from_utf8(&input[range])
                        .map_err(|_| error(400, "Invalid trailer"))?;
                    let (name, value) = line
                        .split_once(':')
                        .ok_or_else(|| error(400, "Invalid trailer"))?;
                    let name_lower = name.to_ascii_lowercase();
                    if !is_token(name)
                        || !valid_header_value(value.trim_matches([' ', '\t']))
                        || forbidden_trailer(name)
                        || self.connection_names.binary_search(&name_lower).is_ok()
                        || (!self.declared.is_empty()
                            && self.declared.binary_search(&name_lower).is_err())
                    {
                        return Err(error(400, "Forbidden or invalid trailer"));
                    }
                    if matches!(receiver.mode, BodyMode::Exchange(_)) {
                        self.trailers.push(Header {
                            name: name_lower,
                            value: value.trim_matches([' ', '\t']).to_owned(),
                        });
                    }
                }
                ChunkPhase::Complete => return Ok(true),
            }
        }
    }
}

fn token_byte(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&byte)
}

fn skip_ows(bytes: &[u8], pos: &mut usize) {
    while bytes.get(*pos).is_some_and(|b| matches!(b, b' ' | b'\t')) {
        *pos += 1;
    }
}

fn token_end(bytes: &[u8], pos: &mut usize) -> Result<(), ParseError> {
    let start = *pos;
    while bytes.get(*pos).is_some_and(|b| token_byte(*b)) {
        *pos += 1;
    }
    if *pos == start {
        return Err(error(400, "Invalid framing token"));
    }
    Ok(())
}

// Chunk extensions allow a bare name; transfer parameters require a value.
pub(crate) fn parse_parameters(
    bytes: &[u8],
    pos: &mut usize,
    require_value: bool,
) -> Result<(), ParseError> {
    loop {
        skip_ows(bytes, pos);
        if bytes.get(*pos) != Some(&b';') {
            return Ok(());
        }
        *pos += 1;
        skip_ows(bytes, pos);
        token_end(bytes, pos)?;
        skip_ows(bytes, pos);
        if bytes.get(*pos) != Some(&b'=') {
            if require_value {
                return Err(error(400, "Invalid transfer parameter"));
            }
            continue;
        }
        *pos += 1;
        skip_ows(bytes, pos);
        if bytes.get(*pos) != Some(&b'"') {
            token_end(bytes, pos)?;
            continue;
        }
        *pos += 1;
        loop {
            let byte = *bytes
                .get(*pos)
                .ok_or_else(|| error(400, "Unterminated quoted extension"))?;
            *pos += 1;
            match byte {
                b'"' => break,
                b'\\' => {
                    let escaped = *bytes
                        .get(*pos)
                        .ok_or_else(|| error(400, "Invalid quoted extension"))?;
                    if !(escaped == b'\t' || escaped == b' ' || escaped >= 0x21 && escaped != 0x7f)
                    {
                        return Err(error(400, "Invalid quoted extension"));
                    }
                    *pos += 1;
                }
                b'\t' | b' ' | 0x21 | 0x23..=0x5b | 0x5d..=0x7e | 0x80..=0xff => {}
                _ => return Err(error(400, "Invalid quoted extension")),
            }
        }
    }
}

fn validate_transfer_encoding(value: &str) -> Result<(), ParseError> {
    let bytes = value.as_bytes();
    let mut pos = 0;
    let mut chunked = false;
    let mut unsupported = false;
    loop {
        skip_ows(bytes, &mut pos);
        let start = pos;
        token_end(bytes, &mut pos)?;
        let coding_chunked = bytes[start..pos].eq_ignore_ascii_case(b"chunked");
        let token_finish = pos;
        parse_parameters(bytes, &mut pos, true)?;
        if coding_chunked && bytes[token_finish..pos].contains(&b';') {
            return Err(error(400, "Chunked coding cannot have parameters"));
        }
        if chunked {
            return Err(error(400, "Chunked coding must occur once and last"));
        }
        chunked = coding_chunked;
        unsupported |= !coding_chunked;
        if pos == bytes.len() {
            break;
        }
        if bytes[pos] != b',' {
            return Err(error(400, "Invalid Transfer-Encoding list"));
        }
        pos += 1;
    }
    if unsupported {
        return Err(error(501, "Transfer coding is not supported"));
    }
    Ok(())
}

fn parse_request_line(line: &str) -> Result<(&str, RequestTarget<'_>, Version), ParseError> {
    let method_end = crate::byteclass::find(line.as_bytes(), b' ')
        .ok_or_else(|| error(400, "Invalid request line"))?;
    let rest = &line[method_end + 1..];
    let uri_end = crate::byteclass::find(rest.as_bytes(), b' ')
        .ok_or_else(|| error(400, "Invalid request line"))?;
    let (method, uri, version) = (&line[..method_end], &rest[..uri_end], &rest[uri_end + 1..]);
    if crate::byteclass::find(version.as_bytes(), b' ').is_some() || !is_token(method) {
        return Err(error(400, "Invalid request line"));
    }
    if method.len() > crate::types::MAX_METHOD_BYTES {
        return Err(error(501, "Method too long"));
    }
    let target =
        RequestTarget::parse(method, uri).ok_or_else(|| error(400, "Invalid request line"))?;
    let version = match version {
        "HTTP/1.0" => Version::Http10,
        "HTTP/1.1" => Version::Http11,
        other if other.starts_with("HTTP/") => {
            return Err(error(505, "HTTP version not supported"));
        }
        _ => return Err(error(400, "Invalid request line")),
    };
    Ok((method, target, version))
}

#[derive(Debug, PartialEq, Eq)]
struct RequestTarget<'a> {
    authority: Option<&'a str>,
    path_query: &'a str,
}

impl<'a> RequestTarget<'a> {
    fn parse(method: &str, uri: &'a str) -> Option<Self> {
        if !crate::byteclass::all(uri.as_bytes(), crate::byteclass::Class::Uri) {
            return None;
        }
        if uri.starts_with('/') || (method == "OPTIONS" && uri == "*") {
            return Some(Self {
                authority: None,
                path_query: uri,
            });
        }
        let (scheme, rest) = uri.split_once("://")?;
        if !scheme.eq_ignore_ascii_case("http") && !scheme.eq_ignore_ascii_case("https") {
            return None;
        }
        let (authority, path_query) = rest.split_at(rest.find(['/', '?']).unwrap_or(rest.len()));
        parse_authority_ref(authority).ok()?;
        Some(Self {
            authority: Some(authority),
            path_query,
        })
    }

    fn into_uri(self, spare: String) -> String {
        // An HTTP(S) URI with an empty path denotes the root resource.
        if self.path_query.is_empty() || self.path_query.starts_with('?') {
            format!("/{}", self.path_query)
        } else {
            fill_text(spare, self.path_query)
        }
    }
}

fn validate_line_endings(bytes: &[u8], start: usize) -> Result<(), ParseError> {
    for offset in memchr2_iter(b'\r', b'\n', &bytes[start..]) {
        let index = start + offset;
        let byte = bytes[index];
        if (byte == b'\n' && (index == 0 || bytes[index - 1] != b'\r'))
            || (byte == b'\r' && bytes.get(index + 1).is_some_and(|b| *b != b'\n'))
        {
            return Err(error(400, "Request lines require CRLF"));
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "parser/scan_tests.rs"]
mod scan_tests;
#[cfg(test)]
#[path = "parser/structural_tests.rs"]
mod structural_tests;

#[cfg(test)]
mod tests {
    #[test]
    fn limits_extension_method_length() {
        assert!(parse_request_line(&format!("{} / HTTP/1.1", "M".repeat(32))).is_ok());
        assert_eq!(
            parse_request_line(&format!("{} / HTTP/1.1", "M".repeat(33)))
                .unwrap_err()
                .status,
            501
        );
    }

    use super::*;

    const LIMITS: ParseLimits = ParseLimits {
        max_header_bytes: 16 * 1024,
        max_body_bytes: 64 * 1024,
    };

    fn parsed(input: &[u8]) -> ParsedRequest {
        parse_request(input, LIMITS)
            .expect("valid request")
            .expect("complete request")
    }

    fn status(input: &[u8], limits: ParseLimits) -> u16 {
        match parse_request(input, limits) {
            Err(e) => e.status,
            Ok(_) => panic!("expected rejection"),
        }
    }

    fn request_with(headers: &str) -> Vec<u8> {
        format!("POST /path?key=value HTTP/1.1\r\nHost: example.com\r\n{headers}\r\n").into_bytes()
    }

    #[test]
    fn small_head_reuse_is_exclusive_and_replaces_all_fields() {
        let mut first =
            parsed(b"GET /first HTTP/1.1\r\nHost: old.test\r\nCookie: secret\r\n\r\n").request;
        let uri = first.uri.as_ptr();
        let headers = first.headers.as_ptr();
        let name = first.headers[0].name.as_ptr();
        let value = first.headers[0].value.as_ptr();
        recycle_head(&mut first);
        assert!(first.headers.is_empty() && first.uri.is_empty());
        let wire = b"GET /other HTTP/1.1\r\nhOsT: new.test\r\n\r\n";
        let next = parsed(wire).request;
        assert_eq!(next.uri.as_ptr(), uri);
        assert_eq!(next.headers.as_ptr(), headers);
        assert_eq!(next.headers[0].name.as_ptr(), name);
        assert_eq!(next.headers[0].value.as_ptr(), value);
        assert_eq!(next.uri, "/other");
        assert_eq!(next.headers.len(), 1);
        assert_eq!(next.headers[0].name, "hOsT");
        assert_eq!(next.host(), Some("new.test"));
        let concurrent = parsed(wire).request;
        assert_ne!(next.headers.as_ptr(), concurrent.headers.as_ptr());
        assert_ne!(next.uri.as_ptr(), concurrent.uri.as_ptr());
    }

    #[test]
    fn short_field_values_reuse_their_exact_capacity_across_length_changes() {
        let mut head = parsed(&request_with("Cookie: abcdefghi\r\n")).request;
        let old = head.headers[1].value.as_ptr();
        recycle_head(&mut head);
        let mut second = parsed(&request_with("X: 1234567890\r\n")).request;
        let ten = second.headers[1].value.as_ptr();
        let mut third = parsed(&request_with("X: 12345678901\r\n")).request;
        recycle_head(&mut third);
        let current = parsed(&request_with("X: 123456789\r\n")).request;
        assert_eq!(current.headers[1].value.as_ptr(), old);
        assert_eq!(current.headers[1].value, "123456789");
        assert_eq!(current.headers[1].value.capacity(), 9);
        assert_eq!(second.headers[1].value, "1234567890");
        recycle_head(&mut second);
        let mut long = parsed(&request_with("X: 12345678901234\r\n")).request;
        assert_eq!(long.headers[1].value.capacity(), 14);
        recycle_head(&mut long);
        let other = parsed(&request_with("X: 0987654321\r\n")).request;
        assert_eq!(other.headers[1].value.as_ptr(), ten);
        assert_eq!(other.headers[1].value, "0987654321");
        assert_eq!(current.headers[1].value, "123456789");
    }

    #[test]
    fn field_value_slot_collisions_never_change_buffer_charges() {
        // Several of these lengths share a slot. Cover empty, boundary,
        // oversized and multi-byte inputs on both sides of the exchange.
        for from in [0, 1, 5, 9, 28, 32, 33, 128, 129] {
            for to in [0, 1, 5, 9, 28, 32, 33, 128, 129] {
                let mut spare = "a".repeat(from);
                scrub(&mut spare);
                let mut value = "é".repeat(to / 2);
                if to % 2 != 0 {
                    value.push('x');
                }
                let field = fill_value(spare, &value);
                assert_eq!(field, value);
                assert_eq!(field.capacity(), to);
            }
        }
    }

    #[test]
    fn small_head_reuse_preserves_charges_and_framing() {
        let mut first = parsed(&request_with("Cookie: private\r\n")).request;
        recycle_head(&mut first);
        let mut next = parsed(b"GET / HTTP/1.1\r\nHost: a\r\n\r\n").request;
        assert_eq!(next.uri.capacity(), 1);
        assert_eq!(next.headers[0].value.capacity(), 1);
        recycle_head(&mut next);
        let bare = parsed(b"GET / HTTP/1.0\r\n\r\n").request;
        assert_eq!(bare.headers.capacity(), 0);
        let mut first = parsed(&request_with("")).request;
        recycle_head(&mut first);
        assert_eq!(status(b"GET / HTTP/1.1\r\n\r\n", LIMITS), 400);
    }

    #[test]
    fn small_head_reuse_bounds_storage_and_allows_nested_parsing() {
        let secret = "x".repeat(129);
        let wire = format!("GET /{secret} HTTP/1.1\r\nHost: old.test\r\nCookie: {secret}\r\n\r\n");
        let mut first = parsed(wire.as_bytes()).request;
        recycle_head(&mut first);
        let (uri, fields) = SPARE_HEAD.take();
        assert_eq!(uri.capacity(), 0);
        assert_eq!(fields[1].value.capacity(), 0);
        assert!(
            fields
                .iter()
                .all(|h| h.name.is_empty() && h.value.is_empty())
        );
        let mut many = parsed(&request_with(&"X: x\r\n".repeat(4))).request;
        recycle_head(&mut many);
        assert_eq!(SPARE_HEAD.take().1.capacity(), 0);

        let mut outer = request_with("");
        let mut initial = parsed(&outer).request;
        recycle_head(&mut initial);
        let incoming = RequestParser::default()
            .parse_buffered(&mut outer, LIMITS, |head, _| {
                let mut inner = parsed(b"GET /inner HTTP/1.1\r\nHost: nested.test\r\n\r\n").request;
                assert_ne!(head.context_mut().headers.as_ptr(), inner.headers.as_ptr());
                recycle_head(&mut inner);
                Ok(BodyMode::Buffer)
            })
            .unwrap()
            .unwrap();
        assert_eq!(incoming.ctx.host(), Some("example.com"));
        assert_eq!(incoming.ctx.uri, "/path?key=value");
    }

    #[test]
    fn paused_head_preserves_the_complete_body_and_pipeline_across_wakes() {
        for (framing, body) in [
            ("Content-Length: 3", "abc"),
            ("Transfer-Encoding: chunked", "3\r\nabc\r\n0\r\n\r\n"),
        ] {
            let mut parser = RequestParser::default();
            let head = request_with(&format!("{framing}\r\n"));
            let suffix = b"GET /next HTTP/1.0\r\n\r\n";
            let wire = [&head[..], body.as_bytes(), suffix].concat();
            let mut input = [b"done".as_slice(), &wire].concat();
            let mut start = 4;
            for first in [true, false] {
                let pending = parser
                    .parse_at(&mut input, &mut start, LIMITS, |head_ctx, raw| {
                        assert_eq!(raw, first.then_some(head.as_slice()));
                        assert!(head_ctx.context_mut().body.is_empty());
                        Ok(Poll::Pending)
                    })
                    .unwrap();
                assert!(pending.is_none());
                assert!(parser.head_pending());
                assert_eq!(parser.body_bytes(input.len()), 0);
                assert!(parser.retained_bytes() > 0);
                assert_eq!(&input[start..], &wire);
            }
            let complete = parser
                .parse_at(&mut input, &mut start, LIMITS, |_, raw| {
                    assert!(raw.is_none());
                    Ok(Poll::Ready(BodyMode::Buffer))
                })
                .unwrap()
                .unwrap();
            assert!(!parser.head_pending());
            assert_eq!(parser.head_passes, 1);
            assert_eq!(&complete.ctx.body, b"abc");
            assert_eq!(&input[start + complete.consumed..], suffix);
        }
    }

    #[test]
    fn incremental_parser_retains_head_and_skips_unchanged_input() {
        let mut parser = RequestParser::default();
        let mut input = request_with("Content-Length: 4\r\n");
        assert!(parser.parse(&input, LIMITS).unwrap().is_none());
        let headers = parser.head.as_ref().unwrap().parsed.ctx.headers.as_ptr();
        for byte in b"abc" {
            for _ in 0..10 {
                assert!(parser.parse(&input, LIMITS).unwrap().is_none());
            }
            input.push(*byte);
            assert!(parser.parse(&input, LIMITS).unwrap().is_none());
            assert_eq!(
                parser.head.as_ref().unwrap().parsed.ctx.headers.as_ptr(),
                headers
            );
        }
        assert_eq!(parser.parse_passes, 4);
        assert_eq!(parser.head_passes, 1);
        input.extend_from_slice(b"dHEAD /next HTTP/1.0\r\n\r\n");
        let first = parser.parse(&input, LIMITS).unwrap().unwrap();
        assert_eq!(first.request.body, b"abcd");
        input.drain(..first.consumed);
        parser.reset();
        let second = parser.parse(&input, LIMITS).unwrap().unwrap();
        assert_eq!(second.request.method, "HEAD");
        assert_eq!(second.request.version, Version::Http10);
        assert_eq!(parser.head_passes, 2);
    }

    #[test]
    fn error_context_requires_an_exact_valid_supported_request_line() {
        for line in [
            "HEAD  / HTTP/1.0",
            "HEAD / HTTP/1.0 extra",
            "HEAD /bad#fragment HTTP/1.0",
            "HEAD / HTTP/2.0",
            "HEAD / NOPE",
            "HEAD\t/ HTTP/1.0",
        ] {
            let mut parser = RequestParser::default();
            let wire = format!("{line}\r\nBroken\r\n\r\n");
            assert!(parser.parse(wire.as_bytes(), LIMITS).is_err());
            assert_eq!(parser.framing, None, "{line:?}");
        }
        for (method, head) in [
            ("HEAD", true),
            ("HEADLIKE", false),
            ("head", false),
            ("GET", false),
        ] {
            for version in [Version::Http10, Version::Http11] {
                let protocol = if version == Version::Http10 {
                    "1.0"
                } else {
                    "1.1"
                };
                let wire = format!("{method} / HTTP/{protocol}\r\nBroken\r\n\r\n");
                let mut parser = RequestParser::default();
                assert!(parser.parse(wire.as_bytes(), LIMITS).is_err());
                assert_eq!(parser.framing, Some(ResponseFraming { version, head }));
            }
        }
    }

    #[test]
    fn head_context_survives_header_count_and_encoding_errors() {
        for (wire, status) in [
            (
                format!("HEAD / HTTP/1.0\r\n{}\r\n", "X: v\r\n".repeat(65)).into_bytes(),
                431,
            ),
            (b"HEAD / HTTP/1.0\r\nX: \xff\r\n\r\n".to_vec(), 400),
        ] {
            let mut parser = RequestParser::default();
            assert_eq!(parser.parse(&wire, LIMITS).unwrap_err().status, status);
            assert_eq!(
                parser.response_framing(),
                ResponseFraming {
                    version: Version::Http10,
                    head: true
                }
            );
        }
    }

    #[test]
    fn empty_and_partial_heads_are_incomplete() {
        for input in [
            b"".as_slice(),
            b"G",
            b"GET / HTTP/1.1\r",
            b"GET / HTTP/1.1\r\nHost: example",
        ] {
            assert!(parse_request(input, LIMITS).unwrap().is_none());
        }
    }

    #[test]
    fn every_prefix_waits_for_complete_binary_body() {
        let mut wire = request_with("Content-Length: 7\r\n");
        wire.extend_from_slice(b"a\n\r\0\xffbc");
        for end in 0..wire.len() {
            assert!(
                parse_request(&wire[..end], LIMITS).unwrap().is_none(),
                "prefix {end}"
            );
        }
        let result = parsed(&wire);
        assert_eq!(result.request.body, b"a\n\r\0\xffbc");
        assert_eq!(result.consumed, wire.len());
    }

    #[test]
    fn every_transport_split_and_chunk_size_preserves_framing() {
        let mut wire = request_with("Content-Length: 4\r\n");
        wire.extend_from_slice(b"data");
        for chunk_size in 1..=wire.len() {
            let mut buffer = Vec::new();
            for chunk in wire.chunks(chunk_size) {
                buffer.extend_from_slice(chunk);
                let result = parse_request(&buffer, LIMITS).unwrap();
                if buffer.len() == wire.len() {
                    assert_eq!(result.unwrap().request.body, b"data");
                } else {
                    assert!(result.is_none());
                }
            }
        }
    }

    #[test]
    fn body_then_pipeline_consumes_only_first_request() {
        let mut first = request_with("Content-Length: 4\r\n");
        first.extend_from_slice(b"data");
        let mut wire = first.clone();
        wire.extend_from_slice(b"GET /next HTTP/1.1\r\nHost: example.com\r\n\r\n");
        let result = parsed(&wire);
        assert_eq!(result.consumed, first.len());
        assert_eq!(result.request.body, b"data");
        assert_eq!(parsed(&wire[result.consumed..]).request.uri, "/next");
    }

    #[test]
    fn body_and_pipeline_are_not_counted_as_head() {
        let mut wire = request_with("Content-Length: 128\r\n");
        let head_length = wire.len();
        wire.extend_from_slice(&[b'!'; 128]);
        wire.extend_from_slice(b"junk\nnot a valid next head");
        let result = parse_request(
            &wire,
            ParseLimits {
                max_header_bytes: head_length,
                ..LIMITS
            },
        )
        .unwrap()
        .unwrap();
        assert_eq!(result.consumed, head_length + 128);
    }

    #[test]
    fn duplicate_content_length_is_rejected_even_when_equal() {
        for headers in [
            "Content-Length: 0\r\nContent-Length: 0\r\n",
            "Content-Length: 1\r\ncOnTeNt-LeNgTh: 9\r\n",
        ] {
            assert_eq!(status(&request_with(headers), LIMITS), 400);
        }
    }

    #[test]
    fn content_length_requires_single_unsigned_decimal() {
        for value in [
            "",
            "+1",
            "-1",
            "1, 1",
            "1 0",
            "0x10",
            "1\t0",
            "999999999999999999999999999999999999999",
        ] {
            assert_eq!(
                status(
                    &request_with(&format!("Content-Length: {value}\r\n")),
                    LIMITS
                ),
                400
            );
        }
        let result = parsed(&request_with("Content-Length: 000\r\n"));
        assert!(result.request.body.is_empty());
    }

    #[test]
    fn transfer_encoding_content_length_smuggling_is_always_bad_request() {
        for headers in [
            "Transfer-Encoding: chunked\r\nContent-Length: 999\r\n",
            "Content-Length: 999\r\nTransfer-Encoding: identity\r\n",
        ] {
            assert_eq!(status(&request_with(headers), LIMITS), 400);
        }
    }

    fn chunked_wire(body: &[u8]) -> Vec<u8> {
        let mut wire = request_with("Transfer-Encoding: ChUnKeD\r\n");
        wire.extend_from_slice(body);
        wire
    }

    #[test]
    fn unsupported_transfer_encoding_fails_without_body() {
        for value in [
            "identity",
            "gzip",
            "gzip, chunked",
            "gzip;level=\"a,b\", chunked",
        ] {
            assert_eq!(
                status(
                    &request_with(&format!("Transfer-Encoding: {value}\r\n")),
                    LIMITS
                ),
                501
            );
        }
    }

    #[test]
    fn invalid_transfer_lists_and_http10_are_bad_request() {
        for value in [
            "",
            ",",
            ",chunked",
            "chunked,",
            "gzip,,chunked",
            "chunked, gzip",
            "chunked, chunked",
            "ChUnKeD, chunked",
            "chunked;p=x",
            "gzip;p, chunked",
            "gzip;p=\"unterminated, chunked",
            "chun ked",
        ] {
            assert_eq!(
                status(
                    &request_with(&format!("Transfer-Encoding: {value}\r\n")),
                    LIMITS
                ),
                400,
                "{value}"
            );
        }
        assert_eq!(
            status(
                &request_with("Transfer-Encoding: chunked\r\ntransfer-encoding: chunked\r\n"),
                LIMITS
            ),
            400
        );
        for value in ["chunked", "gzip"] {
            let wire = format!("POST / HTTP/1.0\r\nTransfer-Encoding: {value}\r\n\r\n");
            assert_eq!(status(wire.as_bytes(), LIMITS), 400);
        }
        for value in ["", "gzip", "chunked, gzip", "chunked"] {
            assert_eq!(
                status(
                    &request_with(&format!(
                        "Transfer-Encoding: {value}\r\nContent-Length: 999999\r\n"
                    )),
                    LIMITS
                ),
                400
            );
        }
    }

    #[test]
    fn chunked_every_prefix_split_and_byte_preserves_binary_and_pipeline() {
        let wire = chunked_wire(b"3;flag;name=token;quoted=\"a,b;\\\"c\"\r\na\0\xff\r\n2\r\nbc\r\n0;done=yes\r\nX-Checksum: fine\r\n\r\n");
        let expected = b"a\0\xffbc";
        for split in 0..wire.len() {
            let mut parser = RequestParser::default();
            assert!(
                parser.parse(&wire[..split], LIMITS).unwrap().is_none(),
                "prefix {split}"
            );
            let result = parser.parse(&wire, LIMITS).unwrap().unwrap();
            assert_eq!(result.request.body, expected);
            assert_eq!(result.consumed, wire.len());
            assert!(
                !result
                    .request
                    .headers
                    .iter()
                    .any(|h| h.name.eq_ignore_ascii_case("x-checksum"))
            );
        }
        let mut parser = RequestParser::default();
        for end in 1..wire.len() {
            assert!(
                parser.parse(&wire[..end], LIMITS).unwrap().is_none(),
                "byte {end}"
            );
        }
        let mut pipeline = wire.clone();
        pipeline.extend_from_slice(b"GET /next HTTP/1.1\r\nHost: example.com\r\n\r\n");
        let result = parser.parse(&pipeline, LIMITS).unwrap().unwrap();
        assert_eq!(result.request.body, expected);
        assert_eq!(result.consumed, wire.len());
        assert_eq!(parsed(&pipeline[result.consumed..]).request.uri, "/next");
    }

    #[test]
    fn buffered_chunks_compact_across_fragment_sizes_and_preserve_pipeline() {
        let header = chunked_wire(b"");
        let wire = chunked_wire(b"3;flag\r\na\0\xff\r\n2\r\nbc\r\n0;done=yes\r\nX-Sum: ok\r\n\r\n");
        let next = b"GET /next HTTP/1.1\r\nHost: test\r\n\r\n";
        for step in 1..=wire.len() {
            let mut parser = RequestParser::default();
            let mut input = Vec::new();
            let mut chunks = wire.chunks(step).peekable();
            while let Some(chunk) = chunks.next() {
                input.extend_from_slice(chunk);
                if chunks.peek().is_none() {
                    input.extend_from_slice(next);
                    break;
                }
                assert!(
                    parser
                        .parse_buffered(&mut input, LIMITS, |_, _| Ok(BodyMode::Buffer))
                        .unwrap()
                        .is_none()
                );
                let passes = parser.parse_passes;
                assert!(
                    parser
                        .parse_buffered(&mut input, LIMITS, |_, _| Ok(BodyMode::Buffer))
                        .unwrap()
                        .is_none()
                );
                assert_eq!(parser.parse_passes, passes);
                if let Some(length) = parser.head_length() {
                    assert_eq!(length, header.len());
                    assert_eq!(parser.expected_length(), None);
                    assert!(parser.retained_bytes() > 0);
                    assert!(parser.retained_bytes() >= parser.body_bytes(input.len()));
                }
            }
            let result = parser
                .parse_buffered(&mut input, LIMITS, |_, _| Ok(BodyMode::Buffer))
                .unwrap()
                .unwrap();
            assert_eq!(result.ctx.body, b"a\0\xffbc");
            assert!(input.starts_with(&header));
            assert_eq!(&input[result.consumed..], next);
            assert_eq!(parser.retained_bytes(), 0);
        }
    }

    #[test]
    fn fragmented_upload_growth_stops_at_the_configured_body_limit() {
        let mut input = chunked_wire(b"6\r\n123456\r\n5\r\n789ab\r\n0\r\n\r\n");
        let limits = ParseLimits {
            max_body_bytes: 11,
            ..LIMITS
        };
        let mut parser = RequestParser::default();
        let parsed = parser
            .parse_buffered(&mut input, limits, |_, _| Ok(BodyMode::Buffer))
            .unwrap()
            .unwrap();
        assert_eq!(parsed.ctx.body, b"123456789ab");
        assert!(parsed.ctx.body.capacity() <= limits.max_body_bytes);
    }

    #[test]
    fn standalone_parser_uses_the_callers_limit_above_the_service_buffer_cap() {
        let size = crate::types::MAX_BUFFERED_BODY_BYTES + 1;
        let mut input = request_with(&format!("Content-Length: {size}\r\n"));
        input.resize(input.len() + size, b'x');
        let limits = ParseLimits {
            max_body_bytes: size,
            ..LIMITS
        };
        let parsed = parse_request(&input, limits).unwrap().unwrap();
        assert_eq!(parsed.request.body.len(), size);
    }

    #[test]
    fn fragmented_tiny_chunks_do_not_accumulate_metadata_or_count_it_as_progress() {
        let mut input = chunked_wire(b"");
        let header = input.len();
        let mut parser = RequestParser::default();
        for count in 1..=1024 {
            input.extend_from_slice(b"1;flag\r\nx\r\n");
            assert!(
                parser
                    .parse_buffered(&mut input, LIMITS, |_, _| Ok(BodyMode::Buffer))
                    .unwrap()
                    .is_none()
            );
            assert_eq!(parser.body_bytes(input.len()), count);
            assert_eq!(input.len(), header);
        }
        input.extend_from_slice(b"0\r\n\r\n");
        let result = parser
            .parse_buffered(&mut input, LIMITS, |_, _| Ok(BodyMode::Buffer))
            .unwrap()
            .unwrap();
        assert_eq!(result.ctx.body, vec![b'x'; 1024]);
        assert_eq!(result.consumed, input.len());
    }

    #[test]
    fn compacted_chunks_still_enforce_cumulative_body_and_metadata_limits() {
        for (max_body_bytes, expected) in [(2, 413), (1024, 431)] {
            let limits = ParseLimits {
                max_header_bytes: 128,
                max_body_bytes,
            };
            let mut parser = RequestParser::default();
            let mut input = chunked_wire(b"");
            let head_len = input.len();
            // Each frame consumes one entity byte and eight metadata bytes.
            let valid_frames = if expected == 413 { 2 } else { (128 + 120) / 8 };
            for _ in 0..valid_frames {
                input.extend_from_slice(b"1;abcdefg\r\nx\r\n");
                assert!(
                    parser
                        .parse_buffered(&mut input, limits, |_, _| Ok(BodyMode::Buffer))
                        .unwrap()
                        .is_none()
                );
                assert_eq!(input.len(), head_len);
            }
            input.extend_from_slice(b"1;abcdefg\r\nx\r\n");
            let err = parser
                .parse_buffered(&mut input, limits, |_, _| Ok(BodyMode::Buffer))
                .unwrap_err();
            assert_eq!(err.status, expected);
        }
    }

    #[test]
    fn chunked_retains_head_and_skips_unchanged_line_and_data() {
        let mut input = request_with("Transfer-Encoding: chunked\r\n");
        let mut parser = RequestParser::default();
        assert!(parser.parse(&input, LIMITS).unwrap().is_none());
        let headers = parser.head.as_ref().unwrap().parsed.ctx.headers.as_ptr();
        for byte in b"3;long=\"extension\"\r\nab" {
            input.push(*byte);
            assert!(parser.parse(&input, LIMITS).unwrap().is_none());
            let cursor = parser
                .head
                .as_ref()
                .unwrap()
                .chunks
                .as_ref()
                .unwrap()
                .cursor;
            assert_eq!(cursor, input.len());
            assert_eq!(
                parser.head.as_ref().unwrap().parsed.ctx.headers.as_ptr(),
                headers
            );
            let passes = parser.parse_passes;
            for _ in 0..10 {
                assert!(parser.parse(&input, LIMITS).unwrap().is_none());
            }
            assert_eq!(parser.parse_passes, passes);
            assert_eq!(parser.head_passes, 1);
        }
        assert_eq!(parser.head.as_ref().unwrap().parsed.ctx.body, b"ab");
        input.extend_from_slice(b"c\r\n0\r\n\r\n");
        assert_eq!(
            parser.parse(&input, LIMITS).unwrap().unwrap().request.body,
            b"abc"
        );
    }

    #[test]
    fn malformed_chunks_extensions_and_crlf_are_bad_request() {
        for body in [
            b"+1\r\n".as_slice(),
            b"-1\r\n",
            b" 1\r\n",
            b"0x1\r\n",
            b"\r\n",
            b"1;=bad\r\n",
            b"1;name=\r\n",
            b"1;name=\"unterminated\r\n",
            b"1;name=\"bad\x7f\"\r\n",
            b"1;name=\"bad\\\x01\"\r\n",
            b"1\n",
            b"1\rX",
            b"1\r\nx\n",
            b"1\r\nx\rX",
            b"0\r\nX: v\n",
            b"0\r\n folded: value\r\n\r\n",
            b"0\r\nX : value\r\n\r\n",
            b"0\r\nX: bad\0\r\n\r\n",
        ] {
            assert_eq!(status(&chunked_wire(body), LIMITS), 400, "{body:?}");
        }
    }

    #[test]
    fn huge_sizes_fail_early_and_decoded_total_is_bounded() {
        for body in [
            b"100000000000000000000000000000000".as_slice(),
            b"11",
            b"2\r\nab\r\n2",
        ] {
            assert_eq!(
                status(
                    &chunked_wire(body),
                    ParseLimits {
                        max_body_bytes: 3,
                        ..LIMITS
                    }
                ),
                413
            );
        }
        assert_eq!(
            parsed(&chunked_wire(b"A\r\n0123456789\r\n0\r\n\r\n"))
                .request
                .body,
            b"0123456789"
        );
        let wire = chunked_wire(b"2\r\nab\r\n1\r\nc\r\n0\r\n\r\n");
        assert_eq!(
            parse_request(
                &wire,
                ParseLimits {
                    max_body_bytes: 3,
                    ..LIMITS
                }
            )
            .unwrap()
            .unwrap()
            .request
            .body,
            b"abc"
        );
        assert!(parsed(&chunked_wire(b"0\r\n\r\n")).request.body.is_empty());
    }

    #[test]
    fn chunk_metadata_lines_counts_and_aggregate_are_bounded() {
        for body in [
            format!("1;x={}", "x".repeat(8192)),
            format!("0\r\nX: {}", "x".repeat(8192)),
            format!("0\r\n{}\r\n", "X: v\r\n".repeat(65)),
        ] {
            assert_eq!(status(&chunked_wire(body.as_bytes()), LIMITS), 431);
        }
        let limits = ParseLimits {
            max_header_bytes: 256,
            max_body_bytes: 1000,
        };
        let body = format!("{}0\r\n\r\n", "1;x=12345678\r\nx\r\n".repeat(100));
        assert_eq!(status(&chunked_wire(body.as_bytes()), limits), 431);
    }

    #[test]
    fn trailer_names_declarations_and_connection_fields_are_validated() {
        for name in [
            "Host",
            "Content-Length",
            "Transfer-Encoding",
            "Connection",
            "Trailer",
            "Authorization",
            "Cookie",
            "Set-Cookie",
            "Content-Encoding",
            "Proxy-Authorization",
            "Keep-Alive",
            "Expect",
            "Upgrade",
            "TE",
            "X-Forwarded-For",
        ] {
            assert_eq!(
                status(
                    &chunked_wire(format!("0\r\n{name}: bad\r\n\r\n").as_bytes()),
                    LIMITS
                ),
                400,
                "{name}"
            );
            assert_eq!(
                status(
                    &request_with(&format!(
                        "Transfer-Encoding: chunked\r\nTrailer: {name}\r\n"
                    )),
                    LIMITS
                ),
                400
            );
        }
        for extra in [
            "Trailer: X-Test,\r\n",
            "Trailer: bad name\r\n",
            "Trailer: X-Hop\r\nConnection: X-Hop\r\n",
        ] {
            assert_eq!(
                status(
                    &request_with(&format!("Transfer-Encoding: chunked\r\n{extra}")),
                    LIMITS
                ),
                400
            );
        }
        for (extra, body, result) in [
            ("Trailer: X-Checksum\r\n", "0\r\nX-Checksum: yes\r\n\r\n", 0),
            ("Trailer: X-Checksum\r\n", "0\r\nX-Other: no\r\n\r\n", 400),
            ("Connection: X-Hop\r\n", "0\r\nX-Hop: no\r\n\r\n", 400),
        ] {
            let mut wire = request_with(&format!("Transfer-Encoding: chunked\r\n{extra}"));
            wire.extend_from_slice(body.as_bytes());
            if result == 0 {
                assert!(parsed(&wire).request.body.is_empty());
            } else {
                assert_eq!(status(&wire, LIMITS), result);
            }
        }
    }

    #[test]
    fn repeated_declared_and_connection_tokens_are_deduplicated() {
        let extra = format!(
            "Transfer-Encoding: chunked\r\nTrailer: {}a\r\nConnection: {}b\r\n",
            "a,".repeat(3000),
            "b,".repeat(3000)
        );
        let mut wire = request_with(&extra);
        let mut parser = RequestParser::default();
        assert!(parser.parse(&wire, LIMITS).unwrap().is_none());
        let chunks = parser.head.as_ref().unwrap().chunks.as_ref().unwrap();
        assert_eq!(chunks.declared.len(), 1);
        assert_eq!(chunks.connection_names.len(), 1);
        wire.extend_from_slice(b"0\r\na: safe\r\n\r\n");
        assert!(
            parser
                .parse(&wire, LIMITS)
                .unwrap()
                .unwrap()
                .request
                .body
                .is_empty()
        );
    }

    #[test]
    fn chunk_errors_preserve_head_context() {
        for body in [
            b"z\r\n".as_slice(),
            b"ffffffffff",
            b"0\r\nHost: bad\r\n\r\n",
        ] {
            let mut wire =
                b"HEAD / HTTP/1.1\r\nHost: example.com\r\nTransfer-Encoding: chunked\r\n\r\n"
                    .to_vec();
            wire.extend_from_slice(body);
            let mut parser = RequestParser::default();
            assert!(parser.parse(&wire, LIMITS).is_err());
            assert_eq!(
                parser.response_framing(),
                ResponseFraming {
                    version: Version::Http11,
                    head: true
                }
            );
        }
    }

    #[test]
    fn wire_budget_covers_maximum_one_byte_chunks_extensions_and_trailers() {
        for count in [0, 1, 32, 1024] {
            let mut wire = request_with(&format!(
                "Transfer-Encoding: chunked\r\nX-Pad: {}\r\n",
                "p".repeat(200)
            ));
            let limits = ParseLimits {
                max_header_bytes: wire.len(),
                max_body_bytes: count,
            };
            for i in 0..count {
                wire.extend_from_slice(if i == 0 {
                    b"1;ext=token\r\nx\r\n"
                } else {
                    b"1\r\nx\r\n"
                });
            }
            wire.extend_from_slice(b"000;done=\"yes\"\r\nX-Checksum: yes\r\n\r\n");
            assert!(wire.len() <= max_request_bytes(limits));
            let result = parse_request(&wire, limits).unwrap().unwrap();
            assert_eq!(result.request.body, vec![b'x'; count]);
            assert_eq!(result.consumed, wire.len());
        }
        assert_eq!(
            max_request_bytes(ParseLimits {
                max_header_bytes: usize::MAX,
                max_body_bytes: usize::MAX
            }),
            usize::MAX
        );
    }

    #[test]
    fn supported_expect_accepts_the_body_but_unknown_values_fail_early() {
        let mut valid = request_with("Expect: 100-CoNtInUe\r\nContent-Length: 3\r\n");
        assert!(parse_request(&valid, LIMITS).unwrap().is_none());
        valid.extend_from_slice(b"abc");
        assert_eq!(parsed(&valid).request.body, b"abc");
        for value in [
            "other",
            "",
            "100-continue, other",
            "other\r\nExpect: 100-continue",
        ] {
            let wire = request_with(&format!("Expect: {value}\r\nContent-Length: 64000\r\n"));
            assert_eq!(status(&wire, LIMITS), 417);
        }
    }

    #[test]
    fn upgrade_is_rejected_even_without_upgrade_token() {
        for header in [
            "Upgrade: h2c\r\n",
            "Connection: Upgrade\r\n",
            "Connection: keep-alive, UpGrAdE\r\nUpgrade: websocket\r\n",
        ] {
            assert_eq!(status(&request_with(header), LIMITS), 501);
        }
    }

    #[test]
    fn host_required_only_in_http11() {
        assert_eq!(status(b"GET / HTTP/1.1\r\n\r\n", LIMITS), 400);
        let result = parsed(b"GET / HTTP/1.0\r\n\r\n");
        assert_eq!(result.request.version, Version::Http10);
        assert!(!result.keep_alive);
    }

    #[test]
    fn duplicate_and_polluted_hosts_are_rejected() {
        for host in [
            "example.com\r\nHOST: example.com",
            "example.com, other.test",
            "a b",
            "user@example.com",
            "/path",
            "example.com:bad",
            "",
        ] {
            let wire = format!("GET / HTTP/1.1\r\nHost: {host}\r\n\r\n");
            assert_eq!(status(wire.as_bytes(), LIMITS), 400);
        }
        assert_eq!(
            status(b"GET / HTTP/1.0\r\nHost: bad host\r\n\r\n", LIMITS),
            400
        );
    }

    #[test]
    fn valid_ipv6_host_and_ows_are_supported() {
        let result =
            parsed(b"GET / HTTP/1.1\r\nHost:\t[::1]:8080 \t\r\nX-Test: \tvalue \t\r\n\r\n");
        assert_eq!(result.request.headers[1].value, "value");
    }

    #[test]
    fn obsolete_folding_and_space_before_colon_are_rejected() {
        for header in [
            " folded: value\r\n",
            "\tfolded\r\n",
            "Name : value\r\n",
            "MissingColon\r\n",
            ": value\r\n",
        ] {
            assert_eq!(status(&request_with(header), LIMITS), 400);
        }
    }

    #[test]
    fn bare_lf_and_stray_cr_are_rejected_even_before_complete_head() {
        for wire in [
            b"GET / HTTP/1.1\nHost: a\n\n".as_slice(),
            b"GET / HTTP/1.1\rX",
            b"GET / HTTP/1.1\r\nHost: a\n",
            b"\n",
        ] {
            assert_eq!(status(wire, LIMITS), 400);
        }
    }

    #[test]
    fn controls_and_invalid_utf8_are_rejected_in_head_only() {
        for header in [
            "X-Test: a\0b\r\n",
            "X-Test: a\u{7f}b\r\n",
            "X-Test: a\u{b}b\r\n",
        ] {
            assert_eq!(status(&request_with(header), LIMITS), 400);
        }
        assert_eq!(
            status(b"GET / HTTP/1.1\r\nHost: a\r\nX: \xff\r\n\r\n", LIMITS),
            400
        );
    }

    #[test]
    fn head_byte_limit_applies_to_complete_and_incomplete_input() {
        let wire = request_with("");
        assert_eq!(
            status(
                &wire,
                ParseLimits {
                    max_header_bytes: wire.len() - 1,
                    ..LIMITS
                }
            ),
            431
        );
        assert!(
            parse_request(
                &wire,
                ParseLimits {
                    max_header_bytes: wire.len(),
                    ..LIMITS
                }
            )
            .unwrap()
            .is_some()
        );
        assert_eq!(
            status(
                b"GET / HTTP/1.1\r\nLong: aaaaaaaaaaaaa",
                ParseLimits {
                    max_header_bytes: 20,
                    ..LIMITS
                }
            ),
            431
        );
        assert_eq!(
            status(
                b"G",
                ParseLimits {
                    max_header_bytes: 0,
                    ..LIMITS
                }
            ),
            431
        );
    }

    #[test]
    fn header_count_is_limited_to_64() {
        let accepted = request_with(&"X: v\r\n".repeat(63));
        assert_eq!(parsed(&accepted).request.headers.len(), 64);
        assert_eq!(status(&request_with(&"X: v\r\n".repeat(64)), LIMITS), 431);
    }

    #[test]
    fn body_limit_is_checked_before_body_arrives() {
        let wire = request_with("Content-Length: 11\r\n");
        assert_eq!(
            status(
                &wire,
                ParseLimits {
                    max_body_bytes: 10,
                    ..LIMITS
                }
            ),
            413
        );
        assert!(
            parse_request(
                &wire,
                ParseLimits {
                    max_body_bytes: 11,
                    ..LIMITS
                }
            )
            .unwrap()
            .is_none()
        );
    }

    #[test]
    fn unsupported_versions_are_505() {
        for version in ["HTTP/0.9", "HTTP/2.0", "HTTP/3", "HTTP/1.2"] {
            let wire = format!("GET / {version}\r\nHost: a\r\n\r\n");
            assert_eq!(status(wire.as_bytes(), LIMITS), 505);
        }
    }

    #[test]
    fn request_line_has_exactly_three_parts_and_token_method() {
        for line in [
            "GET  / HTTP/1.1",
            "GET / HTTP/1.1 extra",
            "GET /",
            "GET / NOPE",
            "G(ET / HTTP/1.1",
            "GET\t/ HTTP/1.1",
        ] {
            let wire = format!("{line}\r\nHost: a\r\n\r\n");
            assert_eq!(status(wire.as_bytes(), LIMITS), 400);
        }
        assert_eq!(
            parsed(b"custom-METHOD / HTTP/1.1\r\nHost: a\r\n\r\n")
                .request
                .method,
            "custom-METHOD"
        );
    }

    #[test]
    fn absolute_form_uses_target_authority_and_keeps_path_and_query() {
        for (target, host, uri) in [
            (
                "http://Example.COM:80/a%20b?q=1",
                "Example.COM:80",
                "/a%20b?q=1",
            ),
            ("HTTPS://[::1]:8443?query=1", "[::1]:8443", "/?query=1"),
            ("http://a", "a", "/"),
            ("https://a//b?x=http://c", "a", "//b?x=http://c"),
        ] {
            let wire = format!("GET {target} HTTP/1.1\r\nhOsT: other.test\r\n\r\n");
            let result = parsed(wire.as_bytes());
            assert_eq!(result.consumed, wire.len());
            assert_eq!(result.request.uri, uri);
            assert_eq!(result.request.headers.len(), 1);
            assert_eq!(result.request.host(), Some(host));
        }
        let request = parsed(b"GET http://a/ HTTP/1.0\r\n\r\n").request;
        assert_eq!(request.host(), Some("a"));
    }

    #[test]
    fn absolute_form_requires_one_valid_host_header_in_http11() {
        for headers in ["", "Host: bad host\r\n", "Host: a\r\nHost: b\r\n"] {
            let wire = format!("GET http://a/ HTTP/1.1\r\n{headers}\r\n");
            assert_eq!(status(wire.as_bytes(), LIMITS), 400);
        }
    }

    #[test]
    fn only_options_allows_the_asterisk_target() {
        let request = parsed(b"OPTIONS * HTTP/1.1\r\nHost: a\r\n\r\n").request;
        assert_eq!(request.method, "OPTIONS");
        assert_eq!(request.path(), "*");
        for line in ["OPTIONS *?", "options *", "GET *", "POST *"] {
            let wire = format!("{line} HTTP/1.1\r\nHost: a\r\n\r\n");
            assert_eq!(status(wire.as_bytes(), LIMITS), 400);
        }
    }

    #[test]
    fn request_target_requires_valid_ascii_form_without_fragment() {
        for uri in [
            "ftp://a/path",
            "http:///path",
            "http://a/path#fragment",
            "https://user@host/path",
            "https://host:0/",
            "http://[::1",
            "http://a\\b/path",
            "https://a/雪",
            "a:443",
            "*",
            "/bad#fragment",
            "/雪",
            "/bad\tvalue",
            "/bad\u{7f}",
        ] {
            let wire = format!("GET {uri} HTTP/1.1\r\nHost: a\r\n\r\n");
            assert_eq!(status(wire.as_bytes(), LIMITS), 400);
        }
        assert_eq!(
            parsed(b"GET /a%20b?q=1 HTTP/1.1\r\nHost: a\r\n\r\n")
                .request
                .uri,
            "/a%20b?q=1"
        );
    }

    #[test]
    fn keep_alive_respects_version_and_close_precedence() {
        for (version, connection, expected) in [
            ("1.1", "", true),
            ("1.0", "", false),
            ("1.0", "Connection: KeEp-AlIvE\r\n", true),
            ("1.1", "Connection: close\r\n", false),
            ("1.0", "Connection: keep-alive, close\r\n", false),
            (
                "1.1",
                "Connection: close\r\nConnection: keep-alive\r\n",
                false,
            ),
        ] {
            let wire = format!("GET / HTTP/{version}\r\nHost: a\r\n{connection}\r\n");
            assert_eq!(parsed(wire.as_bytes()).keep_alive, expected);
        }
    }

    #[test]
    fn connection_options_must_be_nonempty_tokens() {
        for value in ["", ",close", "close,", "keep alive", "a,,b", "a/b"] {
            assert_eq!(
                status(&request_with(&format!("Connection: {value}\r\n")), LIMITS),
                400
            );
        }
    }

    #[test]
    fn parse_errors_never_reflect_input() {
        let secret = "secret-customer-token";
        let wire = format!("GET / HTTP/1.1\r\nHost: {secret} evil\r\n\r\n");
        match parse_request(wire.as_bytes(), LIMITS) {
            Err(e) => assert!(!e.message.contains(secret)),
            Ok(_) => panic!("expected error"),
        }
    }
}
