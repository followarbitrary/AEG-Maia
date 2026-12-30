//! Final response rules shared by the wire encoders.

mod rules;
pub(crate) use rules::HeaderRules;

use crate::exchange::Source;
use crate::handlers::Multiplexed;
use crate::types::{
    MAX_HEADERS, MAX_RESPONSE_BODY_BYTES, MAX_RESPONSE_HEADER_BYTES, current_http_date,
    forbidden_response_header, is_token,
};
use crate::{Exchange, Header, Reply, StreamResponse};
use std::io::Read;
use std::sync::Arc;

/// Enough for the full unsigned Content-Length range. Also used for :status.
pub(crate) struct Decimal {
    digits: [u8; 20],
    start: usize,
}

impl Decimal {
    pub(crate) fn new(mut value: u64) -> Self {
        let mut digits = [0; 20];
        let mut start = digits.len();
        loop {
            start -= 1;
            digits[start] = b'0' + (value % 10) as u8;
            value /= 10;
            if value == 0 {
                return Self { digits, start };
            }
        }
    }

    pub(crate) fn as_str(&self) -> &str {
        std::str::from_utf8(&self.digits[self.start..]).expect("decimal digits")
    }
}

pub(crate) fn error_status(status: u16) -> u16 {
    match status {
        400..=599 => status,
        _ => 500,
    }
}

pub(crate) fn invalid_response(asynchronous: bool) -> u16 {
    if asynchronous { 502 } else { 500 }
}

pub(crate) fn buffered_length(len: usize) -> Result<u64, &'static str> {
    if len > MAX_RESPONSE_BODY_BYTES {
        return Err("response body exceeds 64 KiB");
    }
    Ok(len as u64)
}

/// The frame encoders can borrow a range directly from a known body.
/// A reader still uses bounded pulls, including zero-window probes.
pub(crate) enum Body {
    Bytes(Arc<[u8]>),
    Reader(Box<dyn Read + Send>),
}

pub(crate) struct Outbound {
    pub status: u16,
    pub headers: Vec<Header>,
    pub length: Option<u64>,
    pub body: Body,
}

impl From<StreamResponse> for Outbound {
    fn from(r: StreamResponse) -> Self {
        Self {
            status: r.status,
            headers: r.headers,
            length: r.length,
            body: Body::Reader(r.reader),
        }
    }
}

pub(crate) enum StreamReply {
    Ready(Outbound, Source),
    Pending(Box<dyn Exchange>),
}

impl TryFrom<Multiplexed> for StreamReply {
    type Error = u16;

    fn try_from(reply: Multiplexed) -> Result<Self, u16> {
        let (r, shared) = match reply {
            Multiplexed::Inline(r) => (r, true),
            Multiplexed::Ordinary(Reply::Buffered(r)) => (r, false),
            Multiplexed::Ordinary(Reply::Stream(response)) => {
                return Ok(Self::Ready(response.into(), Source::default()));
            }
            Multiplexed::Ordinary(Reply::Pending(exchange)) => return Ok(Self::Pending(exchange)),
        };
        let length = buffered_length(r.body.len()).map_err(|_| 500u16)?;
        let source = Source {
            // Only the route itself guarantees the allocation already exists.
            buffered: if shared { 0 } else { r.body.len() },
            ..Source::default()
        };
        Ok(Self::Ready(
            Outbound {
                status: r.status,
                headers: r.headers,
                length: Some(length),
                body: Body::Bytes(r.body),
            },
            source,
        ))
    }
}

/// Borrow the selected route and request ID only until the head is encoded.
#[derive(Clone, Copy)]
pub(crate) struct Metadata<'a> {
    pub id: &'a str,
    rules: Option<&'a HeaderRules>,
}

impl<'a> From<&'a crate::HttpContext> for Metadata<'a> {
    fn from(ctx: &'a crate::HttpContext) -> Self {
        Self {
            id: &ctx.request_id,
            rules: ctx.response_headers.get().map(Arc::as_ref),
        }
    }
}

impl<'a> From<&'a str> for Metadata<'a> {
    fn from(id: &'a str) -> Self {
        Self { id, rules: None }
    }
}

impl Metadata<'_> {
    pub(crate) fn prepare(self, headers: &mut Vec<Header>) -> Result<(), &'static str> {
        // Check the raw count before dropping caller-supplied IDs or any
        // other fields. Final counts include the transport's generated fields.
        if headers.len() > MAX_HEADERS {
            return Err("too many response headers");
        }
        headers.retain(|h| !h.name.eq_ignore_ascii_case("x-request-id"));
        if let Some(rules) = self.rules {
            rules.apply(headers);
        }
        Ok(())
    }
}

pub(crate) fn allows_body(status: u16) -> bool {
    !matches!(status, 204 | 205 | 304)
}

pub(crate) fn send_body(status: u16, length: Option<u64>, head: bool) -> bool {
    !head && allows_body(status) && length != Some(0)
}

pub(crate) fn add_header_size(
    bytes: usize,
    name: &str,
    value: &str,
) -> Result<usize, &'static str> {
    let bytes = bytes
        .saturating_add(name.len())
        .saturating_add(value.len())
        .saturating_add(4);
    if bytes > MAX_RESPONSE_HEADER_BYTES {
        return Err("response headers exceed limits");
    }
    Ok(bytes)
}

/// Validate application fields in place. Keep generated values separate so
/// HTTP/1 can borrow field names and write them directly to its wire buffer.
pub(crate) struct Head {
    pub(crate) bytes: usize,
    pub(crate) date: Option<std::rc::Rc<str>>,
    pub(crate) content_type: Option<&'static str>,
    pub(crate) length: Option<u64>,
}

impl Head {
    pub(crate) fn new(
        status: u16,
        length: Option<u64>,
        headers: &[Header],
        metadata: Option<Metadata<'_>>,
        mut bytes: usize,
        valid_value: impl Fn(&str, &str) -> bool,
    ) -> Result<Self, &'static str> {
        if !(200..=599).contains(&status) {
            return Err("response status must be a final status between 200 and 599");
        }
        let length = match status {
            204 | 304 => None,
            205 if length.is_some_and(|n| n != 0) => {
                return Err("205 responses must have an empty body");
            }
            205 => Some(0),
            _ => length,
        };
        if headers.len() > MAX_HEADERS {
            return Err("too many response headers");
        }
        let rules = metadata.and_then(|m| m.rules);
        let mut content_type = rules.is_some_and(|r| r.omit_content_type);
        let mut date = rules.is_some_and(|r| r.omit_date);
        for Header { name, value } in headers {
            bytes = add_header_size(bytes, name, value)?;
            if !is_token(name) || !valid_value(name, value) {
                return Err("invalid response header");
            }
            if forbidden_response_header(name) {
                return Err("response framing headers are managed by the transport");
            }
            content_type |= name.eq_ignore_ascii_case("content-type");
            date |= name.eq_ignore_ascii_case("date");
        }
        if metadata.is_some_and(|Metadata { id, .. }| {
            id.len() > MAX_RESPONSE_HEADER_BYTES || !valid_value("x-request-id", id)
        }) {
            return Err("invalid response header");
        }
        Ok(Self {
            bytes,
            date: (!date).then(current_http_date),
            content_type: (!content_type).then_some("text/plain; charset=utf-8"),
            length,
        })
    }
}
