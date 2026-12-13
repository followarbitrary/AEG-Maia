//! Bounded, incremental HTTP/1 framing; no routing or socket I/O.

use crate::types::{Header, Request, Version, is_token, parse_authority, valid_header_value};

const MAX_HEADERS: usize = 64;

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
pub(super) struct RequestContext {
    pub version: Version,
    pub head: bool,
}

impl Default for RequestContext {
    fn default() -> Self {
        Self {
            version: Version::Http11,
            head: false,
        }
    }
}

struct ParsedHead {
    parsed: ParsedRequest,
    head_length: usize,
}

/// The driver only appends input until a request completes, then calls reset
/// after consuming it. This makes unchanged lengths a reliable no-work signal.
#[derive(Default)]
pub(super) struct RequestParser {
    last_input_length: usize,
    head: Option<ParsedHead>,
    context: Option<RequestContext>,
    #[cfg(test)]
    pub parse_passes: usize,
    #[cfg(test)]
    pub head_passes: usize,
}

impl RequestParser {
    pub fn reset(&mut self) {
        self.last_input_length = 0;
        self.head = None;
        self.context = None;
    }

    pub fn context(&self) -> RequestContext {
        self.context.unwrap_or_default()
    }

    pub fn parse(
        &mut self,
        input: &[u8],
        limits: ParseLimits,
    ) -> Result<Option<ParsedRequest>, ParseError> {
        if input.len() == self.last_input_length {
            return Ok(None);
        }
        self.last_input_length = input.len();
        #[cfg(test)]
        {
            self.parse_passes += 1;
        }
        if self.head.is_none() {
            #[cfg(test)]
            {
                self.head_passes += 1;
            }
            // Restrict inspection to the bounded head prefix. Invalid UTF-8 or
            // malformed fields after a valid line do not erase HEAD semantics.
            let prefix = &input[..input.len().min(limits.max_header_bytes.saturating_add(1))];
            self.context = prefix
                .windows(2)
                .position(|w| w == b"\r\n")
                .and_then(|end| std::str::from_utf8(&prefix[..end]).ok())
                .and_then(|line| parse_request_line(line).ok())
                .map(|(method, _, version)| RequestContext {
                    version,
                    head: method == "HEAD",
                });
            self.head = parse_head(input, limits)?;
        }
        let Some(head) = self.head.as_ref() else {
            return Ok(None);
        };
        if input.len() < head.parsed.consumed {
            return Ok(None);
        }
        let mut head = self.head.take().expect("complete parsed head");
        head.parsed.request.body = input[head.head_length..head.parsed.consumed].to_vec();
        Ok(Some(head.parsed))
    }
}

/// Parse one origin-form request. Incomplete input is not an error.
/// Unsupported framing fails at the complete head, without waiting for a body.
pub fn parse_request(
    input: &[u8],
    limits: ParseLimits,
) -> Result<Option<ParsedRequest>, ParseError> {
    RequestParser::default().parse(input, limits)
}

fn parse_head(input: &[u8], limits: ParseLimits) -> Result<Option<ParsedHead>, ParseError> {
    // Search only a bounded head prefix; never validate body/pipeline as headers.
    let prefix = &input[..input.len().min(limits.max_header_bytes.saturating_add(1))];
    let head_end = prefix
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .map(|i| i + 4);
    let head = match head_end {
        Some(end) if end <= limits.max_header_bytes => &input[..end],
        Some(_) => return Err(error(431, "Request headers too large")),
        None => {
            validate_line_endings(prefix)?;
            if input.len() > limits.max_header_bytes {
                return Err(error(431, "Request headers too large"));
            }
            return Ok(None);
        }
    };
    validate_line_endings(head)?;
    let text = std::str::from_utf8(&head[..head.len() - 4])
        .map_err(|_| error(400, "Invalid request headers"))?;
    let mut lines = text.split("\r\n");
    let request_line = lines.next().unwrap_or_default();
    let (method, uri, version) = parse_request_line(request_line)?;
    let mut headers = Vec::new();
    let mut host = false;
    let mut content_length = None;
    let mut transfer_encoding = false;
    let mut expect = false;
    let mut upgrade = false;
    let mut connection_close = false;
    let mut connection_keep_alive = false;
    for line in lines {
        if headers.len() == MAX_HEADERS {
            return Err(error(431, "Too many request headers"));
        }
        if line.starts_with([' ', '\t']) {
            return Err(error(400, "Obsolete header folding is not supported"));
        }
        let (name, value) = line
            .split_once(':')
            .ok_or_else(|| error(400, "Invalid header"))?;
        if !is_token(name) {
            return Err(error(400, "Invalid header name"));
        }
        let value = value.trim_matches([' ', '\t']);
        if !valid_header_value(value) {
            return Err(error(400, "Invalid header value"));
        }
        if name.eq_ignore_ascii_case("host") {
            if host || parse_authority(value).is_err() {
                return Err(error(400, "Invalid Host header"));
            }
            host = true;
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
            transfer_encoding = true;
        } else if name.eq_ignore_ascii_case("expect") {
            expect = true;
        } else if name.eq_ignore_ascii_case("upgrade") {
            upgrade = true;
        } else if name.eq_ignore_ascii_case("connection") {
            for token in value.split(',').map(|v| v.trim_matches([' ', '\t'])) {
                if !is_token(token) {
                    return Err(error(400, "Invalid Connection header"));
                }
                connection_close |= token.eq_ignore_ascii_case("close");
                connection_keep_alive |= token.eq_ignore_ascii_case("keep-alive");
                upgrade |= token.eq_ignore_ascii_case("upgrade");
            }
        }
        headers.push(Header {
            name: name.to_owned(),
            value: value.to_owned(),
        });
    }
    if version == Version::Http11 && !host {
        return Err(error(400, "Host header required"));
    }
    if transfer_encoding && content_length.is_some() {
        return Err(error(400, "Ambiguous request framing"));
    }
    if transfer_encoding {
        return Err(error(501, "Transfer-Encoding is not supported"));
    }
    if expect {
        return Err(error(417, "Expect is not supported"));
    }
    if upgrade {
        return Err(error(501, "Protocol upgrade is not supported"));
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
    Ok(Some(ParsedHead {
        parsed: ParsedRequest {
            request: Request {
                method: method.to_owned(),
                uri: uri.to_owned(),
                version,
                headers,
                body: Vec::new(),
            },
            consumed,
            keep_alive,
        },
        head_length: head.len(),
    }))
}

fn parse_request_line(line: &str) -> Result<(&str, &str, Version), ParseError> {
    let mut parts = line.split(' ');
    let method = parts.next().unwrap_or_default();
    let uri = parts.next().unwrap_or_default();
    let version = parts.next().unwrap_or_default();
    if parts.next().is_some() || !is_token(method) || !valid_uri(uri) {
        return Err(error(400, "Invalid request line"));
    }
    let version = match version {
        "HTTP/1.0" => Version::Http10,
        "HTTP/1.1" => Version::Http11,
        other if other.starts_with("HTTP/") => {
            return Err(error(505, "HTTP version not supported"));
        }
        _ => return Err(error(400, "Invalid request line")),
    };
    Ok((method, uri, version))
}

fn valid_uri(uri: &str) -> bool {
    uri.starts_with('/') && uri.bytes().all(|b| b > b' ' && b < 0x7f && b != b'#')
}

fn validate_line_endings(bytes: &[u8]) -> Result<(), ParseError> {
    for (index, &byte) in bytes.iter().enumerate() {
        if (byte == b'\n' && (index == 0 || bytes[index - 1] != b'\r'))
            || (byte == b'\r' && bytes.get(index + 1).is_some_and(|b| *b != b'\n'))
        {
            return Err(error(400, "Request lines require CRLF"));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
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
    fn incremental_parser_retains_head_and_skips_unchanged_input() {
        let mut parser = RequestParser::default();
        let mut input = request_with("Content-Length: 4\r\n");
        assert!(parser.parse(&input, LIMITS).unwrap().is_none());
        let headers = parser
            .head
            .as_ref()
            .unwrap()
            .parsed
            .request
            .headers
            .as_ptr();
        for byte in b"abc" {
            for _ in 0..10 {
                assert!(parser.parse(&input, LIMITS).unwrap().is_none());
            }
            input.push(*byte);
            assert!(parser.parse(&input, LIMITS).unwrap().is_none());
            assert_eq!(
                parser
                    .head
                    .as_ref()
                    .unwrap()
                    .parsed
                    .request
                    .headers
                    .as_ptr(),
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
            assert_eq!(parser.context, None, "{line:?}");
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
                assert_eq!(parser.context, Some(RequestContext { version, head }));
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
                parser.context(),
                RequestContext {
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

    #[test]
    fn unsupported_transfer_encoding_fails_without_body() {
        for value in ["chunked", "identity", "gzip, chunked", ""] {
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
    fn any_expect_fails_before_waiting_for_body() {
        for value in ["100-continue", "other", ""] {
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
    fn request_target_requires_ascii_origin_form_without_fragment() {
        for uri in [
            "http://a/path",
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
