//! HTTP/1 response encoding with authoritative framing and bounded output.

use std::io::Write;

use crate::response::{Decimal, Head, add_header_size, allows_body, buffered_length};
use crate::types::{Header, MAX_HEADERS, Response, Version, valid_header_value};

const RESPONSE_CHUNK_BYTES: usize = 8 * 1024;
pub(crate) const MAX_COALESCED_BODY: u64 = 4096;

/// Encode a final response. Caller headers cannot override transport framing.
/// HEAD preserves the representation's byte length without emitting its body.
pub fn encode_response(
    response: &Response,
    version: Version,
    head: bool,
    close: bool,
) -> Result<Vec<u8>, String> {
    encode_response_with_framing(response, version, head, close, false)
}

/// Encode a static response into one bounded wire buffer, optionally chunked.
/// Chunked framing is used only for HTTP/1.1 and never for 204, 205 or 304.
/// HEAD may advertise chunked framing, but emits neither chunks nor a terminator.
/// This chunks an existing body; it is not an asynchronous streaming interface.
pub fn encode_response_with_framing(
    response: &Response,
    version: Version,
    head: bool,
    close: bool,
    chunked: bool,
) -> Result<Vec<u8>, String> {
    encode(
        response.status,
        &response.headers,
        Body::Buffered {
            bytes: &response.body,
            chunked,
        },
        version,
        head,
        close,
        None,
    )
}

pub(super) enum Body<'a> {
    Buffered {
        bytes: &'a [u8],
        chunked: bool,
    },
    /// The driver sends the retained immutable body alongside this head.
    Shared {
        length: usize,
    },
    Stream {
        declaration: Option<&'a str>,
        length: Option<u64>,
        complete: bool,
    },
}

pub(super) fn encode(
    status: u16,
    headers: &[Header],
    body: Body<'_>,
    version: Version,
    head: bool,
    close: bool,
    metadata: Option<crate::response::Metadata<'_>>,
) -> Result<Vec<u8>, String> {
    let mut declaration = None;
    let (length, chunked, buffered, reserve) = match body {
        Body::Buffered { bytes, chunked } => {
            (Some(buffered_length(bytes.len())?), chunked, Some(bytes), 0)
        }
        Body::Shared { length } => (Some(buffered_length(length)?), false, None, 0),
        Body::Stream {
            length,
            complete,
            declaration: names,
        } => {
            declaration = names;
            // Leave room for a single read into the end of the wire buffer.
            let reserve = match length {
                Some(n @ 1..=MAX_COALESCED_BODY) if complete => n as usize,
                _ => 0,
            };
            (length, length.is_none(), None, reserve)
        }
    };
    let protocol = match version {
        Version::Http10 => "HTTP/1.0",
        Version::Http11 => "HTTP/1.1",
        Version::Http2 => return Err("cannot encode HTTP/2 as HTTP/1".into()),
        Version::Http3 => return Err("HTTP/3 requires a QUIC stream".into()),
    };
    let reason = reason(status);
    // The validated status has exactly three digits. Include the final empty line.
    let fields = Head::new(
        status,
        length,
        headers,
        metadata,
        protocol.len() + " 000 \r\n\r\n".len() + reason.len(),
        |_, value| valid_header_value(value),
    )?;
    let mut header_bytes = fields.bytes;
    let no_body = !allows_body(status);
    let chunked = chunked && version == Version::Http11 && !no_body;
    let close = close || (version == Version::Http10 && length.is_none() && !head && !no_body);
    let length = fields.length.filter(|_| !chunked).map(Decimal::new);
    let generated = [
        metadata.map(|m| ("X-Request-Id", m.id)),
        fields.date.as_deref().map(|value| ("Date", value)),
        fields.content_type.map(|value| ("Content-Type", value)),
        chunked.then_some(("Transfer-Encoding", "chunked")),
        length
            .as_ref()
            .map(|value| ("Content-Length", value.as_str())),
        if close {
            Some(("Connection", "close"))
        } else {
            (version == Version::Http10).then_some(("Connection", "keep-alive"))
        },
    ];
    for (index, (name, value)) in generated.iter().flatten().enumerate() {
        if headers.len() + index >= MAX_HEADERS {
            return Err("response headers exceed limits".into());
        }
        header_bytes = add_header_size(header_bytes, name, value)?;
    }

    // Add the optional declaration only after required fields fit.
    let declaration = declaration
        .filter(|_| {
            chunked && !head && headers.len() + generated.iter().flatten().count() < MAX_HEADERS
        })
        .and_then(|names| {
            header_bytes = add_header_size(header_bytes, "Trailer", names).ok()?;
            Some(("Trailer", names))
        });

    // Retained capacity is charged to the worker. Size the wire buffer before
    // writing so the last CRLF or terminal chunk cannot double the allocation.
    let buffered = buffered.filter(|_| !head && !no_body);
    let body_bytes = match buffered {
        None => 0,
        Some(body) if chunked => {
            let mut bytes = body.len() + b"0\r\n\r\n".len();
            for chunk in body.chunks(RESPONSE_CHUNK_BYTES) {
                // Nonempty chunk: hexadecimal size plus two CRLF pairs.
                bytes += chunk.len().ilog(16) as usize + 1 + 4;
            }
            bytes
        }
        Some(body) => body.len(),
    };
    let reserve = if head || no_body { 0 } else { reserve };
    let mut output = crate::wire::take(&crate::wire::RESPONSE, header_bytes + body_bytes + reserve);
    output.extend_from_slice(protocol.as_bytes());
    output.push(b' ');
    let code = Decimal::new(status.into());
    output.extend_from_slice(code.as_str().as_bytes());
    output.push(b' ');
    output.extend_from_slice(reason.as_bytes());
    output.extend_from_slice(b"\r\n");
    for Header { name, value } in headers {
        append_header(&mut output, name, value);
    }
    for (name, value) in generated.into_iter().flatten().chain(declaration) {
        append_header(&mut output, name, value);
    }
    output.extend_from_slice(b"\r\n");
    if let Some(body) = buffered {
        if chunked {
            for chunk in body.chunks(RESPONSE_CHUNK_BYTES) {
                write!(output, "{:x}\r\n", chunk.len()).expect("write to Vec");
                output.extend_from_slice(chunk);
                output.extend_from_slice(b"\r\n");
            }
            output.extend_from_slice(b"0\r\n\r\n");
        } else {
            output.extend_from_slice(body);
        }
    }
    debug_assert_eq!(output.len(), header_bytes + body_bytes);
    Ok(output)
}

fn append_header(output: &mut Vec<u8>, name: &str, value: &str) {
    output.extend_from_slice(name.as_bytes());
    output.extend_from_slice(b": ");
    output.extend_from_slice(value.as_bytes());
    output.extend_from_slice(b"\r\n");
}

fn reason(status: u16) -> &'static str {
    match status {
        200 => "OK",
        201 => "Created",
        202 => "Accepted",
        203 => "Non-Authoritative Information",
        204 => "No Content",
        205 => "Reset Content",
        206 => "Partial Content",
        207 => "Multi-Status",
        208 => "Already Reported",
        226 => "IM Used",
        300 => "Multiple Choices",
        301 => "Moved Permanently",
        302 => "Found",
        303 => "See Other",
        304 => "Not Modified",
        305 => "Use Proxy",
        307 => "Temporary Redirect",
        308 => "Permanent Redirect",
        400 => "Bad Request",
        401 => "Unauthorized",
        402 => "Payment Required",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        406 => "Not Acceptable",
        407 => "Proxy Authentication Required",
        408 => "Request Timeout",
        409 => "Conflict",
        410 => "Gone",
        411 => "Length Required",
        412 => "Precondition Failed",
        413 => "Content Too Large",
        414 => "URI Too Long",
        415 => "Unsupported Media Type",
        416 => "Range Not Satisfiable",
        417 => "Expectation Failed",
        418 => "I'm a Teapot",
        421 => "Misdirected Request",
        422 => "Unprocessable Content",
        423 => "Locked",
        424 => "Failed Dependency",
        425 => "Too Early",
        426 => "Upgrade Required",
        428 => "Precondition Required",
        429 => "Too Many Requests",
        431 => "Request Header Fields Too Large",
        451 => "Unavailable For Legal Reasons",
        500 => "Internal Server Error",
        501 => "Not Implemented",
        502 => "Bad Gateway",
        503 => "Service Unavailable",
        504 => "Gateway Timeout",
        505 => "HTTP Version Not Supported",
        506 => "Variant Also Negotiates",
        507 => "Insufficient Storage",
        508 => "Loop Detected",
        510 => "Not Extended",
        511 => "Network Authentication Required",
        _ => "Unknown Status",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{
        MAX_RESPONSE_BODY_BYTES, MAX_RESPONSE_HEADER_BYTES as MAX_HEADER_BYTES, http_date,
    };

    fn response(status: u16, body: &[u8]) -> Response {
        Response {
            status,
            headers: Vec::new(),
            body: body.into(),
        }
    }

    fn wire(response: &Response, head: bool) -> String {
        String::from_utf8(encode_response(response, Version::Http11, head, false).unwrap()).unwrap()
    }

    fn header(name: &str, value: &str) -> Header {
        Header {
            name: name.into(),
            value: value.into(),
        }
    }

    fn split_wire(output: &[u8]) -> (&[u8], &[u8]) {
        let end = output.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
        output.split_at(end)
    }

    fn encode_stream_head(
        status: u16,
        headers: &[Header],
        length: Option<u64>,
        version: Version,
        head: bool,
        close: bool,
    ) -> Result<Vec<u8>, String> {
        encode(
            status,
            headers,
            Body::Stream {
                declaration: None,
                length,
                complete: false,
            },
            version,
            head,
            close,
            None,
        )
    }

    #[test]
    fn only_a_complete_short_stream_reserves_space_after_the_head() {
        for (status, head, complete, length, extra) in [
            (200, false, true, Some(2), 2),
            (200, false, true, Some(1024), 1024),
            (200, false, true, Some(2048), 2048),
            (200, false, true, Some(2049), 2049),
            (200, false, true, Some(4096), 4096),
            (200, false, true, Some(4097), 0),
            (200, false, false, Some(4096), 0),
            (200, false, false, Some(2048), 0),
            (200, false, false, Some(2), 0),
            (200, false, true, None, 0),
            (200, true, true, Some(2), 0),
            (204, false, true, Some(2), 0),
            (205, false, true, Some(0), 0),
            (304, false, true, Some(2), 0),
        ] {
            let wire = encode(
                status,
                &[],
                Body::Stream {
                    length,
                    complete,
                    declaration: None,
                },
                Version::Http11,
                head,
                false,
                Some("transport".into()),
            )
            .unwrap();
            assert_eq!(wire.capacity(), wire.len() + extra);
            assert!(wire.ends_with(b"\r\n\r\n"));
        }
    }

    #[test]
    fn shared_bodies_preserve_the_buffered_limit_and_only_allocate_a_head() {
        for version in [Version::Http10, Version::Http11] {
            let shared = |length| {
                encode(
                    200,
                    &[],
                    Body::Shared { length },
                    version,
                    false,
                    false,
                    Some("transport".into()),
                )
            };
            let wire = shared(MAX_RESPONSE_BODY_BYTES).unwrap();
            assert_eq!(wire.len(), wire.capacity());
            assert!(wire.ends_with(b"\r\n\r\n"));
            let text = std::str::from_utf8(&wire).unwrap();
            assert!(text.contains("Content-Length: 65536\r\n"));
            assert!(!text.contains("Transfer-Encoding"));
            assert!(shared(MAX_RESPONSE_BODY_BYTES + 1).is_err());
        }
    }

    #[test]
    fn borrowed_request_id_shares_the_header_count_and_byte_limits() {
        let encode_head = |headers: &[Header], id: &str| {
            encode(
                200,
                headers,
                Body::Stream {
                    declaration: None,
                    length: Some(2),
                    complete: true,
                },
                Version::Http11,
                false,
                false,
                Some(id.into()),
            )
        };
        assert!(encode_head(&[], "id\r\nX-Forged: 1").is_err());
        // The encoder also emits Date, Content-Type and Content-Length.
        let mut fields = vec![header("X", "v"); MAX_HEADERS - 4];
        assert!(encode_head(&fields, "id").is_ok());
        fields.push(header("X", "v"));
        assert!(encode_head(&fields, "id").is_err());

        let fixed = encode_head(&[], "").unwrap().len();
        let mut id = "x".repeat(MAX_HEADER_BYTES - fixed);
        let wire = encode_head(&[], &id).unwrap();
        assert_eq!(wire.len(), MAX_HEADER_BYTES);
        assert_eq!(wire.capacity(), MAX_HEADER_BYTES + 2);
        id.push('x');
        assert!(encode_head(&[], &id).is_err());
    }

    #[test]
    fn http2_and_http3_cannot_be_serialized_as_http1() {
        for version in [Version::Http2, Version::Http3] {
            assert!(encode_response(&response(200, b"ok"), version, false, false).is_err());
            assert!(encode_stream_head(200, &[], None, version, false, false).is_err());
        }
    }

    #[test]
    fn stream_head_declares_large_lengths_without_allocating_the_body() {
        for version in [Version::Http10, Version::Http11] {
            for head in [false, true] {
                let output =
                    encode_stream_head(200, &[], Some(u64::MAX), version, head, false).unwrap();
                assert_eq!(output.capacity(), output.len());
                let (headers, body) = split_wire(&output);
                let headers = std::str::from_utf8(headers).unwrap();
                assert!(headers.contains("Content-Length: 18446744073709551615\r\n"));
                assert!(!headers.contains("Transfer-Encoding"));
                assert!(body.is_empty());
            }
        }
    }

    #[test]
    fn stream_head_frames_unknown_lengths_by_version() {
        for head in [false, true] {
            for version in [Version::Http10, Version::Http11] {
                let output = encode_stream_head(200, &[], None, version, head, false).unwrap();
                let (headers, body) = split_wire(&output);
                let headers = std::str::from_utf8(headers).unwrap();
                assert!(body.is_empty());
                assert!(!headers.contains("Content-Length"));
                assert_eq!(
                    headers.contains("Transfer-Encoding: chunked\r\n"),
                    version == Version::Http11
                );
                assert_eq!(
                    headers.contains("Connection: close\r\n"),
                    version == Version::Http10 && !head
                );
                assert_eq!(
                    headers.contains("Connection: keep-alive\r\n"),
                    version == Version::Http10 && head
                );
            }
        }
    }

    #[test]
    fn stream_head_suppresses_bodyless_framing_and_checks_user_fields() {
        for version in [Version::Http10, Version::Http11] {
            for status in [204, 205, 304] {
                let output = encode_stream_head(status, &[], None, version, false, false).unwrap();
                let headers = std::str::from_utf8(&output).unwrap();
                assert!(!headers.contains("Transfer-Encoding"));
                assert!(!headers.contains("Connection: close"));
                assert_eq!(headers.contains("Content-Length"), status == 205);
                assert_eq!(headers.contains("Content-Length: 0\r\n"), status == 205);
            }
            assert!(encode_stream_head(205, &[], Some(1), version, true, false).is_err());
            assert!(encode_stream_head(100, &[], None, version, false, false).is_err());
            for field in [
                header("Content-Length", "1"),
                header("Transfer-Encoding", "chunked"),
                header("X", "value\r\nBad: 1"),
                header("X", &"x".repeat(MAX_HEADER_BYTES)),
            ] {
                assert!(encode_stream_head(200, &[field], None, version, false, false).is_err());
            }
        }
    }

    #[test]
    fn chunked_static_body_has_authoritative_framing_and_terminal_chunk() {
        for body in [b"".as_slice(), b"hello", b"\0\xff\r\n"] {
            let output = encode_response_with_framing(
                &response(200, body),
                Version::Http11,
                false,
                false,
                true,
            )
            .unwrap();
            let (headers, encoded) = split_wire(&output);
            let headers = std::str::from_utf8(headers).unwrap();
            assert_eq!(headers.matches("Transfer-Encoding: chunked\r\n").count(), 1);
            assert!(!headers.contains("Content-Length"));
            let mut expected = Vec::new();
            if !body.is_empty() {
                expected.extend_from_slice(format!("{:x}\r\n", body.len()).as_bytes());
                expected.extend_from_slice(body);
                expected.extend_from_slice(b"\r\n");
            }
            expected.extend_from_slice(b"0\r\n\r\n");
            assert_eq!(encoded, expected);
        }
    }

    #[test]
    fn wire_capacity_matches_encoded_size_for_both_framings() {
        for size in [
            0,
            1,
            15,
            16,
            255,
            256,
            4095,
            4096,
            RESPONSE_CHUNK_BYTES - 1,
            RESPONSE_CHUNK_BYTES,
            RESPONSE_CHUNK_BYTES + 1,
            MAX_RESPONSE_BODY_BYTES,
        ] {
            let response = response(200, &vec![0; size]);
            for chunked in [true, false] {
                for head in [false, true] {
                    let wire = encode_response_with_framing(
                        &response,
                        Version::Http11,
                        head,
                        false,
                        chunked,
                    )
                    .unwrap();
                    assert_eq!(wire.capacity(), wire.len(), "{size} {chunked} {head}");
                }
            }
        }
    }

    #[test]
    fn chunked_static_body_splits_at_eight_kibibytes_and_preserves_bytes() {
        for size in [
            RESPONSE_CHUNK_BYTES,
            RESPONSE_CHUNK_BYTES * 2 + 3,
            MAX_RESPONSE_BODY_BYTES,
        ] {
            let body: Vec<u8> = (0..size).map(|index| (index % 256) as u8).collect();
            let output = encode_response_with_framing(
                &response(200, &body),
                Version::Http11,
                false,
                false,
                true,
            )
            .unwrap();
            let (_, mut encoded) = split_wire(&output);
            for chunk in body.chunks(RESPONSE_CHUNK_BYTES) {
                let prefix = format!("{:x}\r\n", chunk.len());
                assert!(encoded.starts_with(prefix.as_bytes()));
                encoded = &encoded[prefix.len()..];
                assert_eq!(&encoded[..chunk.len()], chunk);
                assert_eq!(&encoded[chunk.len()..chunk.len() + 2], b"\r\n");
                encoded = &encoded[chunk.len() + 2..];
            }
            assert_eq!(encoded, b"0\r\n\r\n");
        }
        let too_large = response(200, &vec![0; MAX_RESPONSE_BODY_BYTES + 1]);
        for head in [false, true] {
            assert!(
                encode_response_with_framing(&too_large, Version::Http11, head, false, true)
                    .is_err()
            );
        }
    }

    #[test]
    fn chunked_head_advertises_framing_without_any_chunks_even_for_empty_body() {
        for body in [b"".as_slice(), b"representation"] {
            let output = encode_response_with_framing(
                &response(200, body),
                Version::Http11,
                true,
                true,
                true,
            )
            .unwrap();
            let (headers, encoded) = split_wire(&output);
            let headers = std::str::from_utf8(headers).unwrap();
            assert!(headers.contains("Transfer-Encoding: chunked\r\n"));
            assert!(headers.contains("Connection: close\r\n"));
            assert!(!headers.contains("Content-Length"));
            assert!(encoded.is_empty());
        }
    }

    #[test]
    fn chunked_http10_falls_back_to_length_and_wrapper_keeps_length_framing() {
        let mut r = response(200, b"hello");
        r.headers
            .push(header("Date", "Sun, 06 Nov 1994 08:49:37 GMT"));
        for version in [Version::Http10, Version::Http11] {
            for head in [false, true] {
                for close in [false, true] {
                    let legacy = encode_response(&r, version, head, close).unwrap();
                    assert_eq!(
                        legacy,
                        encode_response_with_framing(&r, version, head, close, false).unwrap()
                    );
                    if version == Version::Http10 {
                        assert_eq!(
                            legacy,
                            encode_response_with_framing(&r, version, head, close, true).unwrap()
                        );
                    }
                    let (headers, body) = split_wire(&legacy);
                    let headers = std::str::from_utf8(headers).unwrap();
                    assert!(headers.contains("Content-Length: 5\r\n"));
                    assert!(!headers.contains("Transfer-Encoding"));
                    assert_eq!(body, if head { b"".as_slice() } else { b"hello" });
                }
            }
        }
    }

    #[test]
    fn chunked_suppressed_statuses_never_send_transfer_encoding_or_chunks() {
        for status in [204, 205, 304] {
            for version in [Version::Http10, Version::Http11] {
                for head in [false, true] {
                    // 204/304 retain the existing suppression of a supplied body.
                    let body = if status == 205 {
                        b"".as_slice()
                    } else {
                        b"ignored"
                    };
                    let output = encode_response_with_framing(
                        &response(status, body),
                        version,
                        head,
                        false,
                        true,
                    )
                    .unwrap();
                    let (headers, encoded) = split_wire(&output);
                    let headers = std::str::from_utf8(headers).unwrap();
                    assert!(!headers.contains("Transfer-Encoding"));
                    assert_eq!(headers.contains("Content-Length: 0\r\n"), status == 205);
                    assert_eq!(headers.contains("Content-Length"), status == 205);
                    assert!(encoded.is_empty());
                    assert!(
                        encode_response_with_framing(
                            &response(205, b"invalid"),
                            version,
                            head,
                            false,
                            true,
                        )
                        .is_err()
                    );
                }
            }
        }
        for status in [0, 100, 199, 600, u16::MAX] {
            assert!(
                encode_response_with_framing(
                    &response(status, b""),
                    Version::Http11,
                    false,
                    false,
                    true
                )
                .is_err()
            );
        }
    }

    #[test]
    fn chunked_framing_rejects_all_caller_framing_headers_even_on_head_and_bodyless_statuses() {
        for name in [
            "Content-Length",
            "cOnTeNt-LeNgTh",
            "Transfer-Encoding",
            "tRaNsFeR-EnCoDiNg",
            "Connection",
            "Upgrade",
            "Keep-Alive",
            "Proxy-Connection",
            "Trailer",
            "TE",
        ] {
            for status in [200, 204, 205, 304] {
                for head in [false, true] {
                    let mut r = response(status, b"");
                    r.headers.push(header(name, "chunked"));
                    assert!(
                        encode_response_with_framing(&r, Version::Http11, head, false, true)
                            .is_err(),
                        "{name}, {status}, {head}"
                    );
                }
            }
        }
        let mut r = response(200, b"");
        r.headers = vec![
            header("Content-Length", "0"),
            header("Transfer-Encoding", "chunked"),
        ];
        assert!(encode_response_with_framing(&r, Version::Http11, false, false, true).is_err());
    }

    #[test]
    fn chunked_generated_headers_share_exact_count_and_byte_budgets() {
        let mut r = response(200, b"");
        r.headers = (0..61).map(|_| header("X", "v")).collect();
        assert!(encode_response_with_framing(&r, Version::Http11, false, false, true).is_ok());
        assert!(encode_response_with_framing(&r, Version::Http11, false, true, true).is_err());
        r.headers.push(header("X", "v"));
        assert!(encode_response_with_framing(&r, Version::Http11, false, false, true).is_err());
        r.headers = (0..65).map(|_| header("X", "v")).collect();
        assert!(encode_response_with_framing(&r, Version::Http11, false, false, true).is_err());
        r.headers.clear();
        let output = encode_response_with_framing(&r, Version::Http11, false, false, true).unwrap();
        let baseline = split_wire(&output).0.len();
        r.headers
            .push(header("X", &"v".repeat(MAX_HEADER_BYTES - baseline - 5)));
        let output = encode_response_with_framing(&r, Version::Http11, false, false, true).unwrap();
        assert_eq!(split_wire(&output).0.len(), MAX_HEADER_BYTES);
        assert_eq!(split_wire(&output).1, b"0\r\n\r\n");
        r.headers[0].value.push('v');
        assert!(encode_response_with_framing(&r, Version::Http11, false, false, true).is_err());
        r.headers.clear();
        r.body = vec![0; MAX_RESPONSE_BODY_BYTES].into();
        let output = encode_response_with_framing(&r, Version::Http11, false, false, true).unwrap();
        assert!(output.len() > MAX_HEADER_BYTES);
    }

    #[test]
    fn standard_response_has_framing_and_default_content_type() {
        let output = wire(&response(200, b"hello"), false);
        assert!(output.starts_with("HTTP/1.1 200 OK\r\n"));
        assert!(output.contains("Content-Length: 5\r\n"));
        assert!(output.contains("Content-Type: text/plain; charset=utf-8\r\n"));
        assert!(output.contains("Date: "));
        assert!(output.ends_with("\r\n\r\nhello"));
    }

    #[test]
    fn utf8_content_length_counts_bytes_not_characters() {
        let output = wire(&response(200, "雪🙂".as_bytes()), false);
        assert!(output.contains("Content-Length: 7\r\n"));
        assert!(output.ends_with("\r\n\r\n雪🙂"));
    }

    #[test]
    fn head_has_representation_length_and_no_body() {
        let output = wire(&response(200, "雪🙂".as_bytes()), true);
        assert!(output.contains("Content-Length: 7\r\n"));
        assert!(output.ends_with("\r\n\r\n"));
        assert!(!output.contains("雪"));
    }

    #[test]
    fn no_content_and_not_modified_never_have_body_or_content_length() {
        for status in [204, 304] {
            for head in [false, true] {
                let output = wire(&response(status, b"suppressed representation"), head);
                assert!(!output.contains("Content-Length"));
                assert!(!output.contains("suppressed"));
                assert!(output.ends_with("\r\n\r\n"));
            }
        }
    }

    #[test]
    fn reset_content_requires_empty_body_and_encodes_zero_length() {
        let output = wire(&response(205, b""), false);
        assert!(output.contains("Content-Length: 0\r\n"));
        for head in [false, true] {
            assert!(
                encode_response(&response(205, b"invalid"), Version::Http11, head, false).is_err()
            );
        }
    }

    #[test]
    fn only_final_valid_status_codes_are_accepted() {
        for status in [0, 99, 100, 101, 199, 600, u16::MAX] {
            assert!(encode_response(&response(status, b""), Version::Http11, false, true).is_err());
        }
        for status in 200..=599 {
            for version in [Version::Http10, Version::Http11] {
                let output = encode_response(&response(status, b""), version, false, true).unwrap();
                let protocol = if version == Version::Http10 {
                    "HTTP/1.0"
                } else {
                    "HTTP/1.1"
                };
                let line = format!("{protocol} {status} {}\r\n", reason(status));
                assert!(output.starts_with(line.as_bytes()));
            }
        }
        assert!(
            wire(&response(431, b""), false)
                .starts_with("HTTP/1.1 431 Request Header Fields Too Large\r\n")
        );
    }

    #[test]
    fn response_name_and_value_injection_are_rejected() {
        for (name, value) in [
            ("X-Bad\r\nInjected", "v"),
            ("X Good", "v"),
            ("", "v"),
            ("X", "safe\r\nInjected: yes"),
            ("X", "bad\n"),
            ("X", "bad\0"),
            ("X", "bad\u{7f}"),
        ] {
            let mut value_response = response(200, b"");
            value_response.headers.push(header(name, value));
            assert!(encode_response(&value_response, Version::Http11, false, false).is_err());
        }
    }

    #[test]
    fn caller_cannot_supply_framing_or_hop_by_hop_fields() {
        for name in [
            "Content-Length",
            "cOnTeNt-LeNgTh",
            "Transfer-Encoding",
            "Connection",
            "Upgrade",
            "Keep-Alive",
            "Proxy-Connection",
            "Trailer",
            "TE",
        ] {
            let mut r = response(200, b"");
            r.headers.push(header(name, "0"));
            assert!(
                encode_response(&r, Version::Http11, false, false).is_err(),
                "{name}"
            );
        }
    }

    #[test]
    fn runtime_request_id_and_custom_content_type_are_preserved() {
        let mut r = response(200, b"{}");
        r.headers = vec![
            header("X-Request-Id", "worker-42"),
            header("content-type", "application/json"),
        ];
        let output = wire(&r, false);
        assert!(output.contains("X-Request-Id: worker-42\r\n"));
        assert!(output.contains("content-type: application/json\r\n"));
        assert!(!output.contains("text/plain"));
    }

    #[test]
    fn date_override_is_not_duplicated_and_empty_values_are_safe() {
        let mut r = response(200, b"");
        r.headers = vec![
            header("dAtE", "Sun, 06 Nov 1994 08:49:37 GMT"),
            header("X-Empty", ""),
        ];
        let output = wire(&r, false);
        assert_eq!(output.to_ascii_lowercase().matches("date:").count(), 1);
        assert!(output.contains("X-Empty: \r\n"));
    }

    #[test]
    fn connection_policy_matches_version_and_close_flag() {
        let r = response(200, b"");
        for version in [Version::Http10, Version::Http11] {
            let output =
                String::from_utf8(encode_response(&r, version, false, true).unwrap()).unwrap();
            assert!(output.contains("Connection: close\r\n"));
        }
        let output =
            String::from_utf8(encode_response(&r, Version::Http10, false, false).unwrap()).unwrap();
        assert!(output.starts_with("HTTP/1.0 "));
        assert!(output.contains("Connection: keep-alive\r\n"));
        assert!(!wire(&r, false).contains("Connection:"));
    }

    #[test]
    fn body_limit_is_exact_and_applies_to_head_too() {
        let mut r = response(200, &vec![b'x'; MAX_RESPONSE_BODY_BYTES]);
        assert!(encode_response(&r, Version::Http11, false, false).is_ok());
        r.body = vec![b'x'; MAX_RESPONSE_BODY_BYTES + 1].into();
        for head in [false, true] {
            assert!(encode_response(&r, Version::Http11, head, false).is_err());
        }
    }

    #[test]
    fn header_count_includes_generated_framing_fields() {
        let mut r = response(200, b"");
        r.headers = (0..61).map(|_| header("X", "v")).collect();
        assert!(encode_response(&r, Version::Http11, false, false).is_ok());
        r.headers.push(header("X", "v"));
        assert!(encode_response(&r, Version::Http11, false, false).is_err());
        r.headers = (0..65).map(|_| header("X", "v")).collect();
        assert!(encode_response(&r, Version::Http11, false, false).is_err());
    }

    #[test]
    fn header_byte_limit_is_exact_and_does_not_count_body() {
        let mut r = response(200, b"");
        let baseline = encode_response(&r, Version::Http11, false, false)
            .unwrap()
            .len();
        r.headers
            .push(header("X", &"v".repeat(MAX_HEADER_BYTES - baseline - 5)));
        assert_eq!(
            encode_response(&r, Version::Http11, false, false)
                .unwrap()
                .len(),
            MAX_HEADER_BYTES
        );
        r.headers[0].value.push('v');
        assert!(encode_response(&r, Version::Http11, false, false).is_err());
        r.headers.clear();
        r.body = vec![b'x'; MAX_RESPONSE_BODY_BYTES].into();
        assert!(
            encode_response(&r, Version::Http11, false, false)
                .unwrap()
                .len()
                > MAX_HEADER_BYTES
        );
    }

    #[test]
    fn binary_response_body_is_preserved_verbatim() {
        let body = b"\0\xff\r\n";
        let output = encode_response(&response(200, body), Version::Http11, false, false).unwrap();
        assert!(output.ends_with(body));
        assert!(output.windows(19).any(|w| w == b"Content-Length: 4\r\n"));
    }

    #[test]
    fn date_conversion_handles_epoch_leap_day_and_imf_example() {
        assert_eq!(http_date(0), "Thu, 01 Jan 1970 00:00:00 GMT");
        assert_eq!(http_date(784_111_777), "Sun, 06 Nov 1994 08:49:37 GMT");
        assert_eq!(http_date(951_782_400), "Tue, 29 Feb 2000 00:00:00 GMT");
        assert_eq!(http_date(253_402_300_799), "Fri, 31 Dec 9999 23:59:59 GMT");
        assert_eq!(http_date(u64::MAX), "Fri, 31 Dec 9999 23:59:59 GMT");
    }
}
