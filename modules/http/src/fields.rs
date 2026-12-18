//! HTTP/2 and HTTP/3 semantics after decompression. A malformed field
//! section is mapped to the protocol-specific failure by its caller.

use crate::byteclass::{Class, all};
use crate::types::{
    MAX_HEADERS, MAX_METHOD_BYTES, MAX_RESPONSE_HEADER_BYTES, current_http_date,
    forbidden_response_header, forbidden_trailer, is_token, parse_authority_ref, valid_h2_h3_field,
};
use crate::{Header, HttpConfig, Request, Version};

pub(crate) type Field = (Vec<u8>, Vec<u8>);

#[derive(Clone, Copy)]
pub(crate) enum Protocol {
    H2 { tls: bool },
    H3,
}

#[derive(Debug)]
pub(crate) enum Error {
    Malformed,
    Status(u16),
}

impl From<u16> for Error {
    fn from(status: u16) -> Self {
        Self::Status(status)
    }
}

pub(crate) fn sensitive(name: &[u8]) -> bool {
    [
        b"cookie".as_slice(),
        b"set-cookie",
        b"authorization",
        b"proxy-authorization",
    ]
    .iter()
    .any(|n| n.eq_ignore_ascii_case(name))
}

#[derive(Default)]
struct Pseudo {
    method: Option<String>,
    scheme: Option<String>,
    authority: Option<String>,
    path: Option<String>,
}

impl Pseudo {
    fn insert(&mut self, name: &str, value: String) -> Result<(), Error> {
        let slot = match name {
            ":method" => &mut self.method,
            ":scheme" => &mut self.scheme,
            ":authority" => &mut self.authority,
            ":path" => &mut self.path,
            _ => return Err(Error::Malformed),
        };
        if slot.is_some() || value.is_empty() {
            return Err(Error::Malformed);
        }
        *slot = Some(value);
        Ok(())
    }
}

fn decode_field(
    (name, value): Field,
    remaining: &mut usize,
    trailer: bool,
) -> Result<Header, Error> {
    *remaining = remaining
        .checked_sub(32 + name.len() + value.len())
        .ok_or(431u16)?;
    let name = String::from_utf8(name).map_err(|_| Error::Malformed)?;
    let special = name.starts_with(':');
    if !special && (name.is_empty() || !all(name.as_bytes(), Class::LowerToken)) {
        return Err(Error::Malformed);
    }
    let value = String::from_utf8(value).map_err(|_| {
        if special {
            Error::Malformed
        } else {
            Error::Status(400)
        }
    })?;
    if !valid_h2_h3_field(&name, &value) {
        return Err(Error::Malformed);
    }
    match name.as_str() {
        "connection" | "keep-alive" | "proxy-connection" | "transfer-encoding" | "upgrade" => {
            return Err(Error::Malformed);
        }
        "te" if trailer || !value.eq_ignore_ascii_case("trailers") => return Err(Error::Malformed),
        _ if trailer && special => return Err(Error::Malformed),
        _ => {}
    }
    Ok(Header { name, value })
}

// Count the decoded fields *before* merging cookies or replacing Host.
// HPACK's per-field overhead is 32 bytes (RFC 9113 §6.5.2).
fn decode_fields(
    fields: Vec<Field>,
    max_bytes: usize,
    pseudo: &mut Pseudo,
) -> Result<Vec<Header>, Error> {
    let mut remaining = max_bytes;
    let mut count = 0;
    let mut headers: Vec<Header> = Vec::with_capacity(fields.len().min(MAX_HEADERS));
    let mut cookie: Option<usize> = None;
    let mut seen_host = false;
    for field in fields {
        let Header { name, value } = decode_field(field, &mut remaining, false)?;
        if name.starts_with(':') {
            if count != 0 {
                return Err(Error::Malformed);
            }
            pseudo.insert(&name, value)?;
            continue;
        }
        count += 1;
        if count > MAX_HEADERS {
            return Err(Error::Status(431));
        }
        match name.as_str() {
            "host" => seen_host = true,
            "cookie" => {
                // Reassemble split cookies in wire order before dispatch.
                if let Some(index) = cookie {
                    headers[index].value.push_str("; ");
                    headers[index].value.push_str(&value);
                    continue;
                }
                cookie = Some(headers.len());
            }
            _ => {}
        }
        headers.push(Header { name, value });
    }
    if !seen_host && count == MAX_HEADERS && pseudo.authority.is_some() {
        return Err(Error::Status(431));
    }
    Ok(headers)
}

fn trailer_names(value: &str) -> impl Iterator<Item = &str> {
    value.split(',').map(|v| v.trim_matches([' ', '\t']))
}

pub(crate) fn request(
    fields: Vec<Field>,
    protocol: Protocol,
    config: &HttpConfig,
) -> Result<(Request, Option<usize>), Error> {
    let tls = !matches!(protocol, Protocol::H2 { tls: false });
    let h3 = matches!(protocol, Protocol::H3);
    let mut pseudo = Pseudo::default();
    let mut headers = decode_fields(fields, config.max_header_bytes, &mut pseudo)?;
    let method = pseudo.method.ok_or(Error::Malformed)?;
    if !is_token(&method) {
        return Err(Error::Malformed);
    }
    let authority = pseudo
        .authority
        .as_deref()
        .map(parse_authority_ref)
        .transpose()
        .map_err(|_| Error::Malformed)?;
    if method == "CONNECT" && !h3 {
        if pseudo.scheme.is_some()
            || pseudo.path.is_some()
            || authority.and_then(|a| a.port).is_none()
        {
            return Err(Error::Malformed);
        }
        return Err(Error::Status(501));
    }
    if h3 && (method == "CONNECT" || method.len() > MAX_METHOD_BYTES) {
        return Err(Error::Status(501));
    }
    let scheme = pseudo.scheme.ok_or(Error::Malformed)?;
    let uri = pseudo.path.ok_or(Error::Malformed)?;
    if !scheme.as_bytes()[0].is_ascii_alphabetic()
        || !scheme
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.'))
        || !(uri.starts_with('/') || (method == "OPTIONS" && uri == "*"))
        || !all(uri.as_bytes(), Class::Uri)
    {
        return Err(Error::Malformed);
    }
    if (h3 && scheme != "https") || !scheme.eq_ignore_ascii_case(if tls { "https" } else { "http" })
    {
        return Err(Error::Status(400));
    }
    if !h3 && (method.eq_ignore_ascii_case("CONNECT") || method.len() > MAX_METHOD_BYTES) {
        return Err(Error::Status(501));
    }
    let mut host = None;
    let mut length = None;
    for Header { name, value } in &mut headers {
        match name.as_str() {
            "host" => {
                if host.is_some() {
                    return Err(Error::Status(400));
                }
                if h3 && pseudo.authority.as_ref().is_some_and(|a| a != value) {
                    return Err(Error::Status(400));
                }
                let parsed = parse_authority_ref(value).map_err(|_| 400u16)?;
                if let Some(authority) = &authority {
                    let default = if tls { 443 } else { 80 };
                    if parsed.host != authority.host
                        || parsed.port.unwrap_or(default) != authority.port.unwrap_or(default)
                    {
                        return Err(Error::Status(400));
                    }
                }
                host = Some(value);
            }
            "content-length" => {
                if length.is_some() || !value.bytes().all(|b| b.is_ascii_digit()) {
                    return Err(Error::Status(400));
                }
                length = Some(value.parse::<usize>().map_err(|_| 400u16)?);
            }
            "expect" if !value.eq_ignore_ascii_case("100-continue") => {
                return Err(Error::Status(417));
            }
            "trailer"
                if trailer_names(value).any(|n| {
                    !is_token(n) || forbidden_trailer(n) || n.eq_ignore_ascii_case("http2-settings")
                }) =>
            {
                return Err(Error::Status(400));
            }
            _ => {}
        }
    }
    // Host alone is valid for a translated request. If both fields were
    // present, always route, log and forward the actual :authority.
    match (pseudo.authority, host) {
        (Some(authority), Some(value)) => *value = authority,
        (Some(authority), None) => headers.push(Header {
            name: "host".into(),
            value: authority,
        }),
        (None, None) => return Err(Error::Status(400)),
        (None, Some(_)) => {}
    }
    if length.is_some_and(|len| len > config.max_body_bytes) {
        return Err(Error::Status(413));
    }
    Ok((
        Request {
            peer_addr: None,
            client_ip: None,
            tls: None,
            method,
            uri,
            version: if h3 { Version::Http3 } else { Version::Http2 },
            headers,
            body: Vec::new(),
        },
        length,
    ))
}

/// Trailers are validated before finishing the upload and never change the
/// headers used for admission, routing or proxying.
pub(crate) fn trailers(
    fields: Vec<Field>,
    request: &Request,
    max_bytes: usize,
) -> Result<(), Error> {
    if fields.len() > MAX_HEADERS {
        return Err(Error::Status(431));
    }
    let mut remaining = max_bytes;
    let declared = request.header("trailer").is_some();
    let small = fields.len() <= 4;
    let declarations = || {
        request
            .headers
            .iter()
            .filter(|h| h.name == "trailer")
            .flat_map(|h| trailer_names(&h.value))
    };
    // Discard values immediately and avoid a second allocation entirely
    // for short or undeclared lists.
    let mut actual = Vec::with_capacity(if declared && !small { fields.len() } else { 0 });
    for field in fields {
        let Header { name, .. } = decode_field(field, &mut remaining, true)?;
        if forbidden_trailer(&name) {
            return Err(Error::Status(400));
        }
        if declared {
            if !small {
                actual.push(name);
            } else if !declarations().any(|n| name.eq_ignore_ascii_case(n)) {
                return Err(Error::Status(400));
            }
        }
    }
    if actual.is_empty() {
        return Ok(());
    }
    // Only actual fields are bounded by MAX_HEADERS. Scan the potentially
    // much longer list of declarations once, without allocating per token.
    actual.sort_unstable();
    actual.dedup();
    let mut matched = [false; MAX_HEADERS];
    let mut remaining = actual.len();
    for name in declarations() {
        if let Ok(index) =
            actual.binary_search_by(|h| h.bytes().cmp(name.bytes().map(|b| b.to_ascii_lowercase())))
        {
            if matched[index] {
                continue;
            }
            matched[index] = true;
            remaining -= 1;
            if remaining == 0 {
                return Ok(());
            }
        }
    }
    Err(Error::Status(400))
}

/// Generate ordinary fields before either encoder adds :status. Consume
/// application storage so the response reader need not retain a second copy.
pub(crate) fn response(
    status: u16,
    mut headers: Vec<Header>,
    length: Option<u64>,
    head_only: bool,
    request_id: &str,
) -> Result<(Vec<Header>, bool), u16> {
    if !(200..=599).contains(&status)
        || (status == 205 && length.is_some_and(|n| n != 0))
        || headers.len() > MAX_HEADERS
    {
        return Err(500);
    }
    headers.retain(|h| !h.name.eq_ignore_ascii_case("x-request-id"));
    let mut date = false;
    let mut content_type = false;
    for Header { name, value } in &mut headers {
        name.make_ascii_lowercase();
        if !is_token(name) || !valid_h2_h3_field(name, value) || forbidden_response_header(name) {
            return Err(500);
        }
        date |= name == "date";
        content_type |= name == "content-type";
    }
    if !valid_h2_h3_field("x-request-id", request_id) {
        return Err(500);
    }
    headers.reserve(2 + usize::from(!date) + usize::from(!content_type));
    let mut append = |name: &str, value: String| {
        headers.push(Header {
            name: name.into(),
            value,
        })
    };
    if !date {
        append("date", current_http_date());
    }
    if !content_type {
        append("content-type", "text/plain; charset=utf-8".into());
    }
    match (status, length) {
        (204 | 304, _) => {}
        (205, _) => append("content-length", "0".into()),
        (_, Some(n)) => append("content-length", n.to_string()),
        _ => {}
    }
    append("x-request-id", request_id.into());
    let bytes = ":status: 000\r\n".len()
        + headers
            .iter()
            .map(|h| h.name.len() + h.value.len() + 4)
            .sum::<usize>();
    if headers.len() > MAX_HEADERS || bytes > MAX_RESPONSE_HEADER_BYTES {
        return Err(500);
    }
    let send = !head_only && !matches!(status, 204 | 205 | 304) && length != Some(0);
    Ok((headers, send))
}

// Both encoders see lower-case response fields. Avoid retaining credentials,
// per-request IDs and arbitrary application-specific values across streams.
pub(crate) fn indexable(name: &[u8]) -> bool {
    matches!(
        name,
        b"content-type"
            | b"content-length"
            | b"content-encoding"
            | b"cache-control"
            | b"date"
            | b"server"
            | b"vary"
            | b"accept-ranges"
            | b"content-language"
            | b"strict-transport-security"
    )
}

#[test]
fn only_reusable_response_fields_enter_compression_tables() {
    for name in ["content-type", "content-length", "date", "cache-control"] {
        assert!(indexable(name.as_bytes()));
    }
    for name in [
        "authorization",
        "proxy-authorization",
        "cookie",
        "set-cookie",
        "x-request-id",
        "x-api-key",
        "location",
    ] {
        assert!(!indexable(name.as_bytes()));
    }
}
