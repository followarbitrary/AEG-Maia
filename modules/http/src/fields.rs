//! HTTP/2 and HTTP/3 semantics after decompression. A malformed field
//! section is mapped to the protocol-specific failure by its caller.

use crate::byteclass::{Class, all};
use crate::response::{Head, Metadata, add_header_size, send_body};
use crate::types::{
    MAX_HEADERS, MAX_METHOD_BYTES, forbidden_trailer, is_token, parse_authority_ref,
    valid_h2_h3_field,
};
use crate::{Header, HttpConfig, Request, Version};
use std::borrow::Cow;

pub(crate) type Field = (Cow<'static, [u8]>, Vec<u8>);

/// Pseudo-field names are consumed during validation. Borrow only constants
/// so the decoded list survives eviction from either compression table.
pub(crate) fn field_name(name: Cow<'_, [u8]>) -> Cow<'static, [u8]> {
    match name.as_ref() {
        b":method" => Cow::Borrowed(b":method"),
        b":scheme" => Cow::Borrowed(b":scheme"),
        b":authority" => Cow::Borrowed(b":authority"),
        b":path" => Cow::Borrowed(b":path"),
        b":protocol" => Cow::Borrowed(b":protocol"),
        _ => Cow::Owned(name.into_owned()),
    }
}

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
    protocol: Option<String>,
}

impl Pseudo {
    fn insert(&mut self, name: &str, value: String) -> Result<(), Error> {
        let slot = match name {
            ":method" => &mut self.method,
            ":scheme" => &mut self.scheme,
            ":authority" => &mut self.authority,
            ":path" => &mut self.path,
            ":protocol" => &mut self.protocol,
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
) -> Result<(Cow<'static, str>, String), Error> {
    *remaining = remaining
        .checked_sub(32 + name.len() + value.len())
        .ok_or(431u16)?;
    let name = match name {
        Cow::Borrowed(n) => Cow::Borrowed(std::str::from_utf8(n).map_err(|_| Error::Malformed)?),
        Cow::Owned(n) => Cow::Owned(String::from_utf8(n).map_err(|_| Error::Malformed)?),
    };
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
    match name.as_ref() {
        "connection" | "keep-alive" | "proxy-connection" | "transfer-encoding" | "upgrade" => {
            return Err(Error::Malformed);
        }
        "te" if trailer || !value.eq_ignore_ascii_case("trailers") => return Err(Error::Malformed),
        _ if trailer && special => return Err(Error::Malformed),
        _ => {}
    }
    Ok((name, value))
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
        let (name, value) = decode_field(field, &mut remaining, false)?;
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
        match name.as_ref() {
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
        headers.push(Header {
            name: name.into_owned(),
            value,
        });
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
    advertised_connect: bool,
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
    // Ordinary CONNECT never reaches a route. Only an advertised WebSocket
    // extended CONNECT can enter the multiplexed WebSocket stream driver.
    let extended = if let Some(name) = pseudo.protocol {
        if !advertised_connect || method != "CONNECT" || !is_token(&name) || authority.is_none() {
            return Err(Error::Malformed);
        }
        if name != "websocket" {
            return Err(Error::Status(501));
        }
        true
    } else {
        false
    };
    if !extended && method == "CONNECT" && !h3 {
        if pseudo.scheme.is_some()
            || pseudo.path.is_some()
            || authority.and_then(|a| a.port).is_none()
        {
            return Err(Error::Malformed);
        }
        return Err(Error::Status(501));
    }
    if h3 && ((!extended && method == "CONNECT") || method.len() > MAX_METHOD_BYTES) {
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
    if !h3
        && ((!extended && method.eq_ignore_ascii_case("CONNECT"))
            || method.len() > MAX_METHOD_BYTES)
    {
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
            tcp: None,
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
) -> Result<Vec<Header>, Error> {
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
    let mut headers = Vec::with_capacity(fields.len());
    for field in fields {
        let (name, value) = decode_field(field, &mut remaining, true)?;
        if forbidden_trailer(&name)
            || (declared && small && !declarations().any(|n| name.eq_ignore_ascii_case(n)))
        {
            return Err(Error::Status(400));
        }
        headers.push(Header {
            name: name.into_owned(),
            value,
        });
    }
    if !declared || small {
        return Ok(headers);
    }
    // Sort references only. Repeated values must keep their wire order.
    let mut actual: Vec<_> = headers.iter().map(|h| h.name.as_str()).collect();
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
                return Ok(headers);
            }
        }
    }
    Err(Error::Status(400))
}

/// Application fields keep their storage. Generated names and the request
/// ID live only until the encoder has emitted the field section.
pub(crate) struct ResponseFields<'a> {
    application: Vec<Header>,
    date: Option<std::rc::Rc<str>>,
    content_type: Option<&'static str>,
    length: Option<crate::response::Decimal>,
    id: &'a str,
}

impl ResponseFields<'_> {
    /// RFC 9204 Appendix A, entry 54. Only the generated default can be
    /// respelled. Explicit application and forwarded values stay untouched.
    pub(crate) fn prefer_qpack_static_type(&mut self) {
        if self.content_type == Some("text/plain; charset=utf-8") {
            self.content_type = Some("text/plain;charset=utf-8");
        }
    }

    fn generated(&self) -> impl Iterator<Item = (&str, &str)> {
        [
            self.date.as_deref().map(|value| ("date", value)),
            self.content_type.map(|value| ("content-type", value)),
            self.length
                .as_ref()
                .map(|value| ("content-length", value.as_str())),
            Some(("x-request-id", self.id)),
        ]
        .into_iter()
        .flatten()
    }

    pub(crate) fn len(&self) -> usize {
        self.application.len() + self.generated().count()
    }

    pub(crate) fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.application
            .iter()
            .map(|h| (h.name.as_str(), h.value.as_str()))
            .chain(self.generated())
    }
}

/// A successful extended CONNECT has DATA, but no HTTP representation.
/// In particular it cannot inherit a default Content-Type or Content-Length.
pub(crate) enum ResponseMode {
    Http {
        length: Option<u64>,
        head_only: bool,
        declaration: Option<Box<str>>,
    },
    WebSocket,
}

pub(crate) fn response(
    status: u16,
    mut headers: Vec<Header>,
    mode: ResponseMode,
    metadata: Metadata<'_>,
) -> Result<(ResponseFields<'_>, bool), u16> {
    let websocket = matches!(mode, ResponseMode::WebSocket);
    let (length, head_only, declaration) = match mode {
        ResponseMode::Http {
            length,
            head_only,
            declaration,
        } => (length, head_only, declaration),
        ResponseMode::WebSocket => (None, false, None),
    };
    metadata.prepare(&mut headers).map_err(|_| 500u16)?;
    let fields = Head::new(
        status,
        length,
        &headers,
        Some(metadata),
        ":status: 000\r\n".len(),
        valid_h2_h3_field,
    )
    .map_err(|_| 500u16)?;
    for h in &mut headers {
        h.name.make_ascii_lowercase();
    }
    let mut output = ResponseFields {
        application: headers,
        date: fields.date,
        content_type: if websocket { None } else { fields.content_type },
        length: fields.length.map(crate::response::Decimal::new),
        id: metadata.id,
    };
    let mut bytes = fields.bytes;
    for (i, (name, value)) in output.generated().enumerate() {
        if output.application.len() + i >= MAX_HEADERS {
            return Err(500);
        }
        bytes = add_header_size(bytes, name, value).map_err(|_| 500u16)?;
    }
    let body = send_body(status, length, head_only);
    // A sanitized proxy declaration is optional. Do not reject an otherwise
    // valid message when the generated fields exhaust the head budget.
    if let Some(names) = declaration.filter(|names| {
        body && output.len() < MAX_HEADERS && add_header_size(bytes, "trailer", names).is_ok()
    }) {
        output.application.push(Header {
            name: "trailer".into(),
            value: names.into_string(),
        });
    }
    Ok((output, body))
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
