//! Route-level response coding, before the cache and protocol framing.
//! Static files select their representation on the file pool, before ranges.
mod dynamic;
mod encoder;
#[cfg(test)]
mod tests;

use crate::{CompressionConfig, Header, HttpContext, Response, StreamResponse};
pub(crate) use dynamic::bind;
use std::io;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Coding {
    Brotli,
    Gzip,
}

impl Coding {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::Brotli => "br",
            Self::Gzip => "gzip",
        }
    }

    pub(crate) fn dynamic(self, config: CompressionConfig) -> bool {
        match self {
            Self::Brotli => config.brotli,
            Self::Gzip => config.gzip,
        }
    }
}

// RFC 9110 §§12.4.2, 12.5.3. Store thousandths, never parse floats or
// retain request strings while waiting for the file pool or an upstream.
fn quality(param: &str) -> Option<u16> {
    let (name, value) = param.trim().split_once('=')?;
    if !name.trim().eq_ignore_ascii_case("q") {
        return None;
    }
    let value = value.trim();
    let (integer, digits) = value.split_once('.').unwrap_or((value, ""));
    if digits.len() > 3 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    match integer {
        "0" => Some(
            digits
                .bytes()
                .zip([100, 10, 1])
                .map(|(b, place)| u16::from(b - b'0') * place)
                .sum(),
        ),
        "1" if digits.bytes().all(|b| b == b'0') => Some(1000),
        _ => None,
    }
}

#[derive(Debug, Default, Clone, Copy)]
pub(crate) struct Preferences {
    br: u16,
    gzip: u16,
    exclude_identity: bool,
}

impl Preferences {
    pub(crate) fn capture(ctx: &HttpContext) -> Self {
        let (mut br, mut gzip, mut identity, mut wildcard) = (None, None, None, None);
        for field in &ctx.headers {
            if !field.name.eq_ignore_ascii_case("accept-encoding") {
                continue;
            }
            for item in field.value.split(',') {
                let (name, weight) = item.split_once(';').map_or((item, 1000), |(name, param)| {
                    (name, quality(param).unwrap_or(0))
                });
                let name = name.trim();
                let slot = if name.eq_ignore_ascii_case("br") {
                    &mut br
                } else if name.eq_ignore_ascii_case("gzip") || name.eq_ignore_ascii_case("x-gzip") {
                    &mut gzip
                } else if name.eq_ignore_ascii_case("identity") {
                    &mut identity
                } else if name == "*" {
                    &mut wildcard
                } else {
                    continue;
                };
                // Repeated fields form a single list. Never lose a veto.
                *slot = Some(weight.min(slot.unwrap_or(1000)));
            }
        }
        let exclude_identity = identity.or(wildcard) == Some(0);
        let mut result = Self {
            exclude_identity,
            ..Self::default()
        };
        if !no_transform(&ctx.headers) {
            let accepted = |q: Option<u16>| {
                q.or(wildcard)
                    .filter(|&w| w >= identity.unwrap_or(0))
                    .unwrap_or(0)
            };
            result.br = accepted(br);
            result.gzip = accepted(gzip);
        }
        result
    }

    pub(crate) fn codings(self) -> impl Iterator<Item = Coding> {
        let mut ranked = [(self.br, Coding::Brotli), (self.gzip, Coding::Gzip)];
        if self.gzip > self.br {
            ranked.swap(0, 1);
        }
        ranked
            .into_iter()
            .filter_map(|(q, coding)| (q > 0).then_some(coding))
    }

    pub(crate) fn identity(self) -> bool {
        !self.exclude_identity
    }
}

fn no_transform(headers: &[Header]) -> bool {
    headers.iter().any(|h| {
        h.name.eq_ignore_ascii_case("cache-control")
            && h.value
                .split(',')
                .any(|part| part.trim().eq_ignore_ascii_case("no-transform"))
    })
}

pub(crate) fn may_encode(headers: &[Header]) -> bool {
    !headers.iter().any(|h| {
        h.name.eq_ignore_ascii_case("content-encoding")
            || h.name.eq_ignore_ascii_case("content-range")
    }) && !no_transform(headers)
}

pub(crate) fn transformable(
    headers: &[Header],
    mime: &str,
    length: Option<u64>,
    min_length: usize,
) -> bool {
    if length.is_some_and(|n| n == 0 || n < min_length as u64) || !may_encode(headers) {
        return false;
    }
    let mime = headers
        .iter()
        .find(|h| h.name.eq_ignore_ascii_case("content-type"))
        .map_or(mime, |h| h.value.as_str());
    let mime = mime.split(';').next().unwrap().trim();
    let Some((kind, subtype)) = mime.split_once('/') else {
        return false;
    };
    // gRPC negotiates compression per message, including the +json subtype.
    if crate::types::grpc_type(mime) {
        return false;
    }
    if kind.eq_ignore_ascii_case("text") {
        return !subtype.eq_ignore_ascii_case("event-stream");
    }
    let suffix = subtype.rsplit('+').next().unwrap();
    suffix.eq_ignore_ascii_case("json")
        || suffix.eq_ignore_ascii_case("xml")
        || [
            "application/javascript",
            "application/x-javascript",
            "application/wasm",
            "application/x-ndjson",
        ]
        .iter()
        .any(|value| value.eq_ignore_ascii_case(mime))
}

pub(crate) fn vary(headers: &mut Vec<Header>) {
    const FIELD: &str = "Accept-Encoding";
    let mut first = None;
    for h in headers
        .iter_mut()
        .filter(|h| h.name.eq_ignore_ascii_case("vary"))
    {
        if h.value
            .split(',')
            .any(|v| v.trim() == "*" || v.trim().eq_ignore_ascii_case(FIELD))
        {
            return;
        }
        first.get_or_insert(&mut h.value);
    }
    if let Some(value) = first {
        if !value.is_empty() {
            value.push_str(", ");
        }
        value.push_str(FIELD);
    } else {
        headers.push(Header {
            name: "Vary".into(),
            value: FIELD.into(),
        });
    }
}

pub(crate) fn not_acceptable() -> Response {
    let mut response = Response::empty(406);
    vary(&mut response.headers);
    response
}

pub(crate) fn strip_digests(headers: &mut Vec<Header>) {
    headers.retain(|h| {
        !["content-md5", "digest", "content-digest", "repr-digest"]
            .iter()
            .any(|name| h.name.eq_ignore_ascii_case(name))
    });
}

pub(crate) fn weaken(headers: &mut Vec<Header>) {
    strip_digests(headers);
    headers.retain_mut(|h| {
        if h.name.eq_ignore_ascii_case("etag") && h.value.starts_with('"') {
            h.value.insert_str(0, "W/");
        }
        !h.name.eq_ignore_ascii_case("accept-ranges")
    });
}

fn encoded_headers(headers: &mut Vec<Header>, coding: Coding) {
    weaken(headers);
    headers.push(Header {
        name: "Content-Encoding".into(),
        value: coding.name().into(),
    });
}

/// Return the extra retained buffer charge for the transport. The
/// original length remains authoritative for reads, never for framing.
pub(crate) fn encode_stream(
    response: &mut StreamResponse,
    coding: Coding,
    head: bool,
    asynchronous: bool,
) -> usize {
    encoded_headers(&mut response.headers, coding);
    let length = response.length.take();
    if head || !crate::response::allows_body(response.status) {
        return 0;
    }
    let source = std::mem::replace(&mut response.reader, Box::new(io::empty()));
    response.reader = Box::new(encoder::Reader::new(coding, source, length, asynchronous));
    // Include the retained codec workspace and the encoded output block.
    // The Brotli fast path processes fragments of at most 8 KiB.
    match coding {
        Coding::Gzip => 384 * 1024,
        Coding::Brotli => 128 * 1024,
    }
}
