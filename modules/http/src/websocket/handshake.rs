//! WebSocket opening handshakes after HTTP head and authority validation.

use crate::response::add_header_size;
use crate::types::{
    MAX_HEADERS, current_http_date, forbidden_response_header, is_token, parse_authority_ref,
    valid_header_value,
};
use crate::{Header, HttpContext, Version};
use ring::digest::{Context, SHA1_FOR_LEGACY_USE_ONLY};
use std::collections::BTreeSet;

fn values<'a>(ctx: &'a HttpContext, name: &'static str) -> impl Iterator<Item = &'a str> {
    ctx.headers
        .iter()
        .filter(move |h| h.name.eq_ignore_ascii_case(name))
        .map(|h| h.value.as_str())
}

fn single<'a>(ctx: &'a HttpContext, name: &'static str) -> Result<Option<&'a str>, u16> {
    let mut fields = values(ctx, name);
    let first = fields.next();
    if fields.next().is_some() {
        return Err(400);
    }
    Ok(first)
}

fn list<'a>(ctx: &'a HttpContext, name: &'static str) -> impl Iterator<Item = &'a str> {
    values(ctx, name)
        .flat_map(|value| value.split(','))
        .map(|item| item.trim_matches([' ', '\t']))
}

/// The base64 of 16 bytes ends in a sextet with four zero pad bits and "==".
/// The accept digest uses the original text, so no decoding is necessary.
fn valid_key(key: &str) -> bool {
    let bytes = key.as_bytes();
    bytes.len() == 24
        && bytes[..21]
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'/'))
        && matches!(bytes[21], b'A' | b'Q' | b'g' | b'w')
        && &bytes[22..] == b"=="
}

// Even extensions we decline must have valid syntax. A quoted parameter must
// unescape to a token, so neither commas nor semicolons can be quoted data.
fn valid_extension(offer: &str) -> bool {
    let mut parts = offer.split(';').map(|part| part.trim_matches([' ', '\t']));
    is_token(parts.next().unwrap_or_default())
        && parts.all(|param| {
            let Some((name, value)) = param.split_once('=') else {
                return is_token(param);
            };
            if !is_token(name.trim_end_matches([' ', '\t'])) {
                return false;
            }
            let value = value.trim_start_matches([' ', '\t']);
            let Some(quoted) = value.strip_prefix('"').and_then(|s| s.strip_suffix('"')) else {
                return is_token(value);
            };
            let mut bytes = quoted.bytes();
            while let Some(byte) = bytes.next() {
                let unescaped = if byte == b'\\' {
                    bytes.next()
                } else {
                    Some(byte)
                };
                if !unescaped
                    .is_some_and(|b| crate::byteclass::scalar(&[b], crate::byteclass::Class::Token))
                {
                    return false;
                }
            }
            !quoted.is_empty()
        })
}

pub(crate) fn check_origin(ctx: &HttpContext) -> Result<(), u16> {
    // Non-browser clients can omit Origin. Never derive the scheme from
    // untrusted forwarding headers or equate an opaque origin with a host.
    let Some(origin) = ctx.header("origin") else {
        return Ok(());
    };
    let (scheme, authority) = origin.split_once("://").ok_or(403u16)?;
    let (expected, port) = if ctx.tls.is_some() {
        ("https", 443)
    } else {
        ("http", 80)
    };
    let origin = parse_authority_ref(authority).map_err(|_| 403u16)?;
    let host = parse_authority_ref(ctx.host().ok_or(400u16)?).map_err(|_| 400u16)?;
    if !scheme.eq_ignore_ascii_case(expected)
        || origin.host != host.host
        || origin.port.unwrap_or(port) != host.port.unwrap_or(port)
    {
        return Err(403);
    }
    Ok(())
}

/// Extended CONNECT replaces the HTTP/1.1 nonce and upgrade fields.
/// Request body metadata cannot delimit the bidirectional DATA stream.
pub(super) fn validate_extended(ctx: &HttpContext) -> Result<(), u16> {
    if !ctx.version.is_multiplexed()
        || ctx.method != "CONNECT"
        || !ctx.body.is_empty()
        || single(ctx, "host")?.is_none_or(str::is_empty)
        || [
            "connection",
            "upgrade",
            "sec-websocket-key",
            "sec-websocket-accept",
            "content-length",
            "transfer-encoding",
            "trailer",
            "expect",
        ]
        .iter()
        .any(|name| ctx.header(name).is_some())
    {
        return Err(400);
    }
    validate_offers(ctx)?;
    check_origin(ctx)
}

/// Validate before invoking an application. Origin policy belongs to the route.
pub(crate) fn validate(ctx: &HttpContext) -> Result<&str, u16> {
    if ctx.version != Version::Http11
        || ctx.method != "GET"
        || !ctx.body.is_empty()
        || single(ctx, "host")?.is_none_or(str::is_empty)
        || !single(ctx, "upgrade")?.is_some_and(|value| value.eq_ignore_ascii_case("websocket"))
        || single(ctx, "content-length")?
            .is_some_and(|v| v.is_empty() || !v.bytes().all(|b| b == b'0'))
        || ["transfer-encoding", "trailer", "expect"]
            .iter()
            .any(|name| ctx.header(name).is_some())
    {
        return Err(400);
    }
    let mut upgrade = false;
    for option in list(ctx, "connection") {
        if !is_token(option) || option.eq_ignore_ascii_case("close") {
            return Err(400);
        }
        upgrade |= option.eq_ignore_ascii_case("upgrade");
    }
    let key = single(ctx, "sec-websocket-key")?.ok_or(400u16)?;
    if !upgrade || !valid_key(key) {
        return Err(400);
    }
    validate_offers(ctx)?;
    Ok(key)
}

fn validate_offers(ctx: &HttpContext) -> Result<(), u16> {
    if single(ctx, "origin")?
        .is_some_and(|v| v.is_empty() || !v.bytes().all(|b| b.is_ascii_graphic() && b != b','))
    {
        return Err(400);
    }
    let mut offered = BTreeSet::new();
    for protocol in list(ctx, "sec-websocket-protocol") {
        if !is_token(protocol) || !offered.insert(protocol) {
            return Err(400);
        }
    }
    if !list(ctx, "sec-websocket-extensions").all(valid_extension) {
        return Err(400);
    }
    let version = single(ctx, "sec-websocket-version")?.ok_or(400u16)?;
    if version != "13" {
        if (version.len() > 1 && version.starts_with('0'))
            || !version.bytes().all(|b| b.is_ascii_digit())
            || version.parse::<u8>().is_err()
        {
            return Err(400);
        }
        return Err(426);
    }
    Ok(())
}

/// RFC 6455 §4.2.2 requires SHA-1 for this fixed challenge response.
fn accept(key: &str) -> [u8; 28] {
    let mut sha = Context::new(&SHA1_FOR_LEGACY_USE_ONLY);
    sha.update(key.as_bytes());
    sha.update(b"258EAFA5-E914-47DA-95CA-C5AB0DC85B11");
    base64(sha.finish().as_ref())
}

// Both fixed-size wire fields use standard padded Base64.
fn base64<const LEN: usize>(input: &[u8]) -> [u8; LEN] {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    debug_assert_eq!(LEN, input.len().div_ceil(3) * 4);
    let mut encoded = [b'='; LEN];
    for (chunk, block) in input.chunks(3).zip(encoded.chunks_exact_mut(4)) {
        let mut triple = [0; 4];
        triple[1..=chunk.len()].copy_from_slice(chunk);
        let bits = u32::from_be_bytes(triple);
        for (byte, shift) in block[..chunk.len() + 1].iter_mut().zip([18, 12, 6, 0]) {
            *byte = ALPHABET[((bits >> shift) & 63) as usize];
        }
    }
    encoded
}

/// Generate an independent challenge per stream. The proxy encoder creates
/// the Connection and Upgrade headers and removes unnegotiated extensions.
pub(crate) fn upstream_request(ctx: &HttpContext) -> Result<Box<HttpContext>, u16> {
    use ring::rand::{SecureRandom, SystemRandom};
    let mut nonce = [0; 16];
    SystemRandom::new().fill(&mut nonce).map_err(|_| 503u16)?;
    let mut request = ctx.request.clone();
    request.method = "GET".into();
    request.version = Version::Http11;
    request.headers.push(Header {
        name: "Sec-WebSocket-Key".into(),
        value: String::from_utf8(base64::<24>(&nonce).into()).expect("ASCII Base64"),
    });
    Ok(Box::new(HttpContext::new(request, ctx.request_id.clone())))
}

pub(crate) fn websocket_field(name: &str) -> bool {
    const PREFIX: &str = "sec-websocket-";
    name.get(..PREFIX.len())
        .is_some_and(|s| s.eq_ignore_ascii_case(PREFIX))
}

pub(crate) fn valid_accept(ctx: &HttpContext, value: &str) -> bool {
    ctx.header("sec-websocket-key")
        .is_some_and(|key| accept(key) == value.as_bytes())
}

pub(crate) fn valid_protocol(ctx: &HttpContext, protocol: &str) -> bool {
    is_token(protocol) && list(ctx, "sec-websocket-protocol").any(|offer| offer == protocol)
}

/// Build the entire switching response before sending any bytes. The ordinary
/// HTTP response encoder only permits final statuses and adds body framing.
pub(crate) fn response(
    ctx: &HttpContext,
    key: &str,
    protocol: Option<&str>,
) -> Result<Vec<u8>, u16> {
    encode(ctx, Some(key), protocol, Vec::new()).map_err(|_| 500)
}

pub(crate) fn upgrade_required(ctx: &HttpContext) -> Result<Vec<u8>, u16> {
    encode(ctx, None, None, Vec::new()).map_err(|_| 500)
}

/// Rebuild transport fields after verifying the upstream challenge response.
/// Preserve end-to-end fields, including separate Set-Cookie headers.
pub(crate) fn proxy_response(ctx: &HttpContext, headers: Vec<Header>) -> Result<Vec<u8>, u16> {
    let key = ctx
        .header("sec-websocket-key")
        .filter(|k| valid_key(k))
        .ok_or(502u16)?;
    encode(ctx, Some(key), None, headers).map_err(|_| 502)
}

fn encode(
    ctx: &HttpContext,
    key: Option<&str>,
    protocol: Option<&str>,
    mut headers: Vec<Header>,
) -> Result<Vec<u8>, &'static str> {
    if !valid_header_value(&ctx.request_id) || headers.len() > MAX_HEADERS {
        return Err("invalid response head");
    }
    let mut selected = protocol;
    let mut has_date = false;
    if let Some(rules) = ctx.response_headers.get() {
        rules.apply(&mut headers);
        has_date = rules.omit_date;
    }
    for Header { name, value } in &headers {
        if !is_token(name)
            || !valid_header_value(value)
            || forbidden_response_header(name)
            || name.eq_ignore_ascii_case("x-request-id")
        {
            return Err("invalid forwarded field");
        }
        if websocket_field(name) {
            if !name.eq_ignore_ascii_case("sec-websocket-protocol")
                || selected.replace(value).is_some()
            {
                return Err("invalid WebSocket response field");
            }
        } else if name.eq_ignore_ascii_case("date") {
            if has_date {
                return Err("duplicate date");
            }
            has_date = true;
        }
    }
    if selected.is_some_and(|p| !valid_protocol(ctx, p)) {
        return Err("invalid subprotocol");
    }
    let accept = key.map(accept);
    let (prefix, connection, challenge) = match &accept {
        Some(value) => (
            "HTTP/1.1 101 Switching Protocols\r\n",
            "Upgrade",
            (
                "Sec-WebSocket-Accept",
                std::str::from_utf8(value).expect("ASCII Base64"),
            ),
        ),
        None => (
            "HTTP/1.1 426 Upgrade Required\r\n",
            "Upgrade, close",
            ("Sec-WebSocket-Version", "13"),
        ),
    };
    let date = (!has_date).then(current_http_date);
    let fields = [
        Some(("Upgrade", "websocket")),
        Some(("Connection", connection)),
        Some(challenge),
        key.is_none().then_some(("Content-Length", "0")),
        Some(("X-Request-Id", ctx.request_id.as_str())),
        date.as_deref().map(|value| ("Date", value)),
        protocol.map(|p| ("Sec-WebSocket-Protocol", p)),
    ];
    let fields = fields
        .into_iter()
        .flatten()
        .chain(headers.iter().map(|h| (h.name.as_str(), h.value.as_str())));
    let mut size = prefix.len() + b"\r\n".len();
    for (index, (name, value)) in fields.clone().enumerate() {
        if index >= MAX_HEADERS {
            return Err("too many response headers");
        }
        size = add_header_size(size, name, value)?;
    }
    let mut output = crate::wire::take(&crate::wire::RESPONSE, size);
    output.extend_from_slice(prefix.as_bytes());
    for (name, value) in fields {
        output.extend_from_slice(name.as_bytes());
        output.extend_from_slice(b": ");
        output.extend_from_slice(value.as_bytes());
        output.extend_from_slice(b"\r\n");
    }
    output.extend_from_slice(b"\r\n");
    debug_assert_eq!(output.len(), size);
    Ok(output)
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::{Header, Request};

    const KEY: &str = "dGhlIHNhbXBsZSBub25jZQ==";

    pub(crate) fn header(name: &str, value: &str) -> Header {
        Header {
            name: name.into(),
            value: value.into(),
        }
    }

    pub(crate) fn handshake() -> HttpContext {
        HttpContext::new(
            Request {
                peer_addr: None,
                tcp: None,
                client_ip: None,
                tls: None,
                method: "GET".into(),
                uri: "/chat".into(),
                version: Version::Http11,
                headers: vec![
                    header("Host", "example.test"),
                    header("Upgrade", "WebSocket"),
                    header("Connection", "keep-alive,\tUPGRADE"),
                    header("Sec-WebSocket-Key", KEY),
                    header("Sec-WebSocket-Version", "13"),
                ],
                body: vec![],
            },
            "request-42".into(),
        )
    }

    #[test]
    fn rfc_example_uses_key_text_and_declines_extensions() {
        let mut ctx = handshake();
        ctx.request.headers.extend([
            header("Content-Length", "0"),
            header("Origin", "https://example.test"),
            header(
                "Sec-WebSocket-Extensions",
                "permessage-deflate; client_max_window_bits",
            ),
            header(
                "Sec-WebSocket-Extensions",
                r#"foo; mode = "a\b", bar; baz=2"#,
            ),
        ]);
        let key = validate(&ctx).unwrap();
        assert_eq!(key, KEY);
        let wire = String::from_utf8(response(&ctx, key, None).unwrap()).unwrap();
        let (head, tail) = wire.split_once("\r\nDate: ").unwrap();
        assert_eq!(
            head,
            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\nX-Request-Id: request-42"
        );
        httpdate::parse_http_date(tail.strip_suffix("\r\n\r\n").unwrap()).unwrap();
    }

    #[test]
    fn proxy_response_guards_generated_fields_and_header_limits() {
        let mut ctx = handshake();
        ctx.request
            .headers
            .push(header("Sec-WebSocket-Protocol", "chat, v2"));
        let protocol = header("Sec-WebSocket-Protocol", "chat");
        let date = header("Date", "Sat, 08 Mar 2025 12:34:56 GMT");
        for fields in [
            vec![header("Connection", "close")],
            vec![header("Upgrade", "other")],
            vec![header("X-Request-Id", "upstream")],
            vec![header("Set-Cookie", "x\r\nY: z")],
            vec![header("Sec-WebSocket-Extensions", "foo")],
            vec![header("Sec-WebSocket-Accept", "wrong")],
            vec![header("Sec-WebSocket-Protocol", "other")],
            vec![protocol.clone(), protocol.clone()],
            vec![date.clone(), date.clone()],
            vec![header("Foo", "bar"); MAX_HEADERS - 4],
            vec![header(
                "Foo",
                &"x".repeat(crate::types::MAX_RESPONSE_HEADER_BYTES),
            )],
        ] {
            assert_eq!(proxy_response(&ctx, fields), Err(502));
        }
        let wire = proxy_response(&ctx, vec![date, protocol]).unwrap();
        let wire = String::from_utf8(wire).unwrap();
        assert_eq!(wire.matches("Date: ").count(), 1);
        assert!(wire.contains("Date: Sat, 08 Mar 2025 12:34:56 GMT\r\n"));
        assert!(wire.contains("Sec-WebSocket-Protocol: chat\r\n"));
    }

    #[test]
    fn protocol_selection_is_case_sensitive_and_checks_all_offers() {
        let mut ctx = handshake();
        ctx.request.headers.extend([
            header("Connection", "keep-alive"),
            header("Sec-WebSocket-Protocol", "chat, \tother"),
            header("sec-websocket-protocol", "Chat, v2"),
        ]);
        let key = validate(&ctx).unwrap();
        for protocol in ["chat", "Chat", "v2"] {
            let wire = response(&ctx, key, Some(protocol)).unwrap();
            assert!(
                wire.ends_with(format!("Sec-WebSocket-Protocol: {protocol}\r\n\r\n").as_bytes())
            );
        }
        for protocol in ["CHAT", "v3", "", "chat\r\nX: y"] {
            assert_eq!(response(&ctx, key, Some(protocol)), Err(500));
        }
        ctx.request
            .headers
            .push(header("Sec-WebSocket-Protocol", "other"));
        assert_eq!(validate(&ctx), Err(400));
    }

    #[test]
    fn required_headers_and_bodyless_get() {
        for field in handshake().headers.iter() {
            let mut ctx = handshake();
            ctx.request.headers.retain(|h| h.name != field.name);
            assert_eq!(validate(&ctx), Err(400), "missing {}", field.name);
            if field.name != "Connection" {
                let mut ctx = handshake();
                ctx.request
                    .headers
                    .push(header(&field.name.to_ascii_lowercase(), &field.value));
                assert_eq!(validate(&ctx), Err(400), "duplicate {}", field.name);
            }
        }
        let mut ctx = handshake();
        ctx.request.version = Version::Http10;
        assert_eq!(validate(&ctx), Err(400));
        ctx.request.version = Version::Http11;
        ctx.request.method = "POST".into();
        assert_eq!(validate(&ctx), Err(400));
        ctx.request.method = "GET".into();
        ctx.request.body.push(1);
        assert_eq!(validate(&ctx), Err(400));
    }

    #[test]
    fn malformed_handshakes_do_not_switch_protocols() {
        for (name, value) in [
            ("Upgrade", "h2c"),
            ("Upgrade", "websocket, h2c"),
            ("Connection", "keep-alive"),
            ("Connection", "Upgrade, close"),
            ("Content-Length", "1"),
            ("Transfer-Encoding", "chunked"),
            ("Expect", "100-continue"),
            ("Origin", "https://a.test,https://b.test"),
            ("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ"),
            ("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZR=="),
            ("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQAA"),
            ("Sec-WebSocket-Key", "-GhlIHNhbXBsZSBub25jZQ=="),
            ("Sec-WebSocket-Version", "013"),
            ("Sec-WebSocket-Version", "13, 8"),
            ("Sec-WebSocket-Version", "256"),
            ("Sec-WebSocket-Protocol", "a, ,b"),
            ("Sec-WebSocket-Protocol", "a,a"),
            ("Sec-WebSocket-Protocol", "two words"),
            ("Sec-WebSocket-Extensions", "permessage-deflate;"),
            ("Sec-WebSocket-Extensions", "ext; p="),
            ("Sec-WebSocket-Extensions", r#"ext; p="foo bar""#),
            ("Sec-WebSocket-Extensions", r#"ext; p="foo\""#),
        ] {
            let mut ctx = handshake();
            ctx.request.headers.retain(|h| h.name != name);
            ctx.request.headers.push(header(name, value));
            assert_eq!(validate(&ctx), Err(400), "{name}: {value}");
        }
        let mut ctx = handshake();
        ctx.request
            .headers
            .extend([header("origin", "null"), header("Origin", "null")]);
        assert_eq!(validate(&ctx), Err(400));
    }

    #[test]
    fn unsupported_version_and_invalid_response_are_distinct_errors() {
        let mut ctx = handshake();
        ctx.request.headers.last_mut().unwrap().value = "8".into();
        assert_eq!(validate(&ctx), Err(426));
        ctx.request_id = "bad\r\nX: id".into();
        assert_eq!(response(&ctx, KEY, None), Err(500));
        ctx.request_id = "x".repeat(crate::types::MAX_RESPONSE_HEADER_BYTES);
        assert_eq!(response(&ctx, KEY, None), Err(500));
    }
}
