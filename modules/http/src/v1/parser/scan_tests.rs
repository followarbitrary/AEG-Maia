//! Regression coverage for bounded, append-only header scanning.

use super::*;

#[test]
fn complete_head_uses_decoded_request_line_for_error_context() {
    for wire in [
        b"HEAD / HTTP/1.0\r\n\r\n".as_slice(),
        b"HEAD https://a/path HTTP/1.1\r\nHost: a\r\n\r\n",
    ] {
        let mut parser = RequestParser::default();
        let parsed = parser.parse(wire, LIMITS).unwrap().unwrap();
        assert_eq!(
            parser.response_framing(),
            ResponseFraming {
                version: parsed.request.version,
                head: true,
            }
        );
        // Delimiter search and CRLF validation suffice. Only incomplete
        // or malformed heads need a separate request-line search.
        assert_eq!(parser.head_scan_bytes, 2 * wire.len());
    }
}

#[test]
fn byte_at_a_time_header_scan_work_is_linear() {
    for limit in [128, 16_384, 65_536] {
        let limits = ParseLimits {
            max_header_bytes: limit,
            ..LIMITS
        };
        let wire = padded_head(limit);
        let mut parser = RequestParser::default();
        for end in 1..wire.len() {
            assert!(parser.parse(&wire[..end], limits).unwrap().is_none());
            assert_eq!(parser.head_decodes, 0);
            let scanned = parser.head_scan_bytes;
            for _ in 0..3 {
                assert!(parser.parse(&wire[..end], limits).unwrap().is_none());
            }
            assert_eq!(parser.head_scan_bytes, scanned, "unchanged prefix {end}");
        }
        assert_same(
            &parser.parse(&wire, limits).unwrap().unwrap(),
            &complete(&wire, limits),
        );
        assert_eq!(parser.head_decodes, 1);
        assert!(
            parser.head_scan_bytes <= 10 * wire.len() + 128,
            "{} bytes scanned for {} input bytes",
            parser.head_scan_bytes,
            wire.len(),
        );
    }
}

const LIMITS: ParseLimits = ParseLimits {
    max_header_bytes: 16 * 1024,
    max_body_bytes: 64 * 1024,
};

fn complete(input: &[u8], limits: ParseLimits) -> ParsedRequest {
    parse_request(input, limits)
        .expect("valid request")
        .expect("complete request")
}

fn assert_same(actual: &ParsedRequest, expected: &ParsedRequest) {
    assert_eq!(actual.request, expected.request);
    assert_eq!(actual.consumed, expected.consumed);
    assert_eq!(actual.keep_alive, expected.keep_alive);
}

fn padded_head(length: usize) -> Vec<u8> {
    let mut wire = b"GET /scan HTTP/1.1\r\nHost: example.com\r\nX-Pad: ".to_vec();
    assert!(length >= wire.len() + 4);
    wire.resize(length - 4, b'x');
    wire.extend_from_slice(b"\r\n\r\n");
    assert_eq!(wire.len(), length);
    wire
}

#[test]
fn every_head_prefix_split_matches_stateless_result() {
    for wire in [
        b"\r\nGET / HTTP/1.1\r\nHost: a\r\n\r\n".as_slice(),
        b"\r\n\r\nHEAD https://a/path HTTP/1.0\r\n\r\n",
        b"GET /a?q=1 HTTP/1.1\r\nHost: example.com\r\nX-One: first\r\nX-Two:\tsecond \t\r\n\r\n"
            .as_slice(),
        b"HEAD / HTTP/1.0\r\nConnection: keep-alive\r\n\r\n",
        "GET / HTTP/1.1\r\nHost: a\r\nX-Unicode: 雪\r\n\r\n".as_bytes(),
    ] {
        let expected = complete(wire, LIMITS);
        for split in 0..wire.len() {
            let mut parser = RequestParser::default();
            assert!(parser.parse(&wire[..split], LIMITS).unwrap().is_none());
            assert_same(&parser.parse(wire, LIMITS).unwrap().unwrap(), &expected);
        }
        let mut parser = RequestParser::default();
        for end in 0..wire.len() {
            assert!(parser.parse(&wire[..end], LIMITS).unwrap().is_none());
        }
        assert_same(&parser.parse(wire, LIMITS).unwrap().unwrap(), &expected);
    }
}

#[test]
fn leading_empty_lines_count_towards_header_limit_and_wire_offsets() {
    let mut wire = b"\r\n".repeat(2048);
    wire.extend_from_slice(b"HEAD / HTTP/1.0\r\nContent-Length: 1\r\n\r\n");
    let limits = ParseLimits {
        max_header_bytes: wire.len(),
        ..LIMITS
    };
    let mut parser = RequestParser::default();
    for end in 1..=wire.len() {
        assert!(parser.parse(&wire[..end], limits).unwrap().is_none());
    }
    assert!(parser.head_scan_bytes <= 10 * wire.len() + 128);
    assert_eq!(parser.head_length(), Some(wire.len()));
    assert_eq!(
        parser.response_framing(),
        ResponseFraming {
            version: Version::Http10,
            head: true
        }
    );
    wire.extend_from_slice(b"xGET /next HTTP/1.1\r\nHost: b\r\n\r\n");
    let first = parser.parse(&wire, limits).unwrap().unwrap();
    assert_eq!(first.request.body, b"x");
    assert_eq!(first.consumed, limits.max_header_bytes + 1);
    parser.reset();
    let second = parser
        .parse(&wire[first.consumed..], limits)
        .unwrap()
        .unwrap();
    assert_eq!(second.request.path(), "/next");

    let overflow = ParseLimits {
        max_header_bytes: limits.max_header_bytes - 1,
        ..limits
    };
    assert_eq!(parse_request(&wire, overflow).unwrap_err().status, 431);
    assert_eq!(
        parse_request(&b"\r\n".repeat(4096), limits)
            .unwrap_err()
            .status,
        431
    );
}

#[test]
fn all_header_terminator_fragmentations_are_recognized() {
    let wire = b"GET / HTTP/1.1\r\nHost: a\r\n\r\n";
    let expected = complete(wire, LIMITS);
    let start = wire.len() - 4;
    // Every partition of CR LF CR LF, not just a single two-buffer split.
    for mask in 0..8 {
        let mut parser = RequestParser::default();
        assert!(parser.parse(&wire[..start], LIMITS).unwrap().is_none());
        for offset in 1..4 {
            if mask & (1 << (offset - 1)) != 0 {
                assert!(
                    parser
                        .parse(&wire[..start + offset], LIMITS)
                        .unwrap()
                        .is_none()
                );
            }
        }
        assert_same(&parser.parse(wire, LIMITS).unwrap().unwrap(), &expected);
    }
}

#[test]
fn crlf_and_terminators_across_simd_boundaries() {
    for boundary in [16, 32, 64, 128, 256] {
        for delta in 0..4 {
            let length = boundary * 4 + delta;
            let wire = padded_head(length);
            let expected = complete(&wire, LIMITS);
            for split in length - 5..length {
                let mut parser = RequestParser::default();
                assert!(parser.parse(&wire[..split], LIMITS).unwrap().is_none());
                assert_same(&parser.parse(&wire, LIMITS).unwrap().unwrap(), &expected);
            }
            let mut parser = RequestParser::default();
            for end in (boundary - 1..length).step_by(boundary) {
                assert!(parser.parse(&wire[..end], LIMITS).unwrap().is_none());
            }
            assert_same(&parser.parse(&wire, LIMITS).unwrap().unwrap(), &expected);
        }
    }
}

#[test]
fn exact_header_limits_and_one_byte_overflow() {
    for limit in [128, 16_384, 65_536] {
        let limits = ParseLimits {
            max_header_bytes: limit,
            ..LIMITS
        };
        let wire = padded_head(limit);
        let expected = complete(&wire, limits);
        assert_eq!(expected.consumed, limit);
        let mut parser = RequestParser::default();
        for end in (1..limit).step_by(127) {
            assert!(parser.parse(&wire[..end], limits).unwrap().is_none());
        }
        assert_same(&parser.parse(&wire, limits).unwrap().unwrap(), &expected);
        for split in limit - 4..limit {
            let mut parser = RequestParser::default();
            assert!(parser.parse(&wire[..split], limits).unwrap().is_none());
            assert_same(&parser.parse(&wire, limits).unwrap().unwrap(), &expected);
        }
        let overflow = padded_head(limit + 1);
        assert_eq!(parse_request(&overflow, limits).unwrap_err().status, 431);
        let mut parser = RequestParser::default();
        assert!(parser.parse(&overflow[..limit], limits).unwrap().is_none());
        assert_eq!(parser.parse(&overflow, limits).unwrap_err().status, 431);
        let mut unfinished = padded_head(limit);
        unfinished.truncate(limit - 4);
        unfinished.resize(limit, b'x');
        let mut parser = RequestParser::default();
        assert!(parser.parse(&unfinished, limits).unwrap().is_none());
        unfinished.push(b'x');
        assert_eq!(parser.parse(&unfinished, limits).unwrap_err().status, 431);
        assert_eq!(parse_request(&unfinished, limits).unwrap_err().status, 431);
    }
}

#[test]
fn request_line_crlf_at_simd_boundaries_preserves_context() {
    for cr_index in [15, 16, 17, 31, 32, 33, 63, 64, 65, 127, 128, 129] {
        // HEAD / HTTP/1.0 is 15 bytes before its CR.
        let line = format!("HEAD /{} HTTP/1.0\r\n", "x".repeat(cr_index - 15));
        let mut wire = line.as_bytes().to_vec();
        wire.extend_from_slice(b"Connection: keep-alive\r\n\r\n");
        let expected = complete(&wire, LIMITS);
        for split in cr_index - 1..=cr_index + 2 {
            let mut parser = RequestParser::default();
            assert!(parser.parse(&wire[..split], LIMITS).unwrap().is_none());
            assert_eq!(parser.response_framing().head, split == cr_index + 2);
            assert_same(&parser.parse(&wire, LIMITS).unwrap().unwrap(), &expected);
            assert_eq!(
                parser.response_framing(),
                ResponseFraming {
                    version: Version::Http10,
                    head: true
                }
            );
        }
    }
}

#[test]
fn bounded_scan_retains_header_overflow_error_precedence() {
    let limits = ParseLimits {
        max_header_bytes: 128,
        ..LIMITS
    };
    for (length, expected_status) in [(129, 431), (130, 400), (256, 400)] {
        let mut wire = padded_head(length);
        // Old framing checks the visible terminator budget before validating the head.
        wire[0] = b'\n';
        assert_eq!(
            parse_request(&wire, limits).unwrap_err().status,
            expected_status
        );
    }
}

#[test]
fn incomplete_unsupported_version_waits_and_complete_invalid_utf8_wins() {
    let wire = b"HEAD / HTTP/2.0\r\nHost: a\r\nX: \xff\r\n\r\n";
    let mut parser = RequestParser::default();
    for end in 1..wire.len() {
        assert!(parser.parse(&wire[..end], LIMITS).unwrap().is_none());
    }
    let error = parser.parse(wire, LIMITS).unwrap_err();
    assert_eq!(error.status, 400);
    assert_eq!(error.message, "Invalid request headers");
    assert_eq!(parser.response_framing(), ResponseFraming::default());
    assert_eq!(parse_request(wire, LIMITS).unwrap_err(), error);

    let valid_headers = b"HEAD / HTTP/2.0\r\nHost: a\r\n\r\n";
    let mut parser = RequestParser::default();
    for end in 1..valid_headers.len() {
        assert!(
            parser
                .parse(&valid_headers[..end], LIMITS)
                .unwrap()
                .is_none()
        );
    }
    assert_eq!(parser.parse(valid_headers, LIMITS).unwrap_err().status, 505);
    assert_eq!(parser.response_framing(), ResponseFraming::default());
}

#[test]
fn tiny_header_limits_are_bounded_without_panicking() {
    for limit in 0..=3 {
        let limits = ParseLimits {
            max_header_bytes: limit,
            ..LIMITS
        };
        let input = b"GET / HTTP/1.1\r\nHost: a\r\n\r\n";
        let mut parser = RequestParser::default();
        for end in 0..=limit {
            assert!(parser.parse(&input[..end], limits).unwrap().is_none());
        }
        assert_eq!(
            parser
                .parse(&input[..limit + 1], limits)
                .unwrap_err()
                .status,
            431
        );
        assert_eq!(parse_request(input, limits).unwrap_err().status, 431);
    }
}

#[test]
fn complete_head_is_the_only_input_to_semantic_parsing() {
    let wire = "POST / HTTP/1.1\r\nHost: a\r\nX: 雪\r\nContent-Length: 2\r\n\r\n".as_bytes();
    let mut parser = RequestParser::default();
    for end in 0..wire.len() {
        assert!(parser.parse(&wire[..end], LIMITS).unwrap().is_none());
        assert_eq!(parser.head_decodes, 0, "incomplete prefix {end}");
        let passes = parser.parse_passes;
        assert!(parser.parse(&wire[..end], LIMITS).unwrap().is_none());
        assert_eq!(parser.parse_passes, passes);
    }
    assert!(parser.parse(wire, LIMITS).unwrap().is_none());
    assert_eq!(parser.head_decodes, 1);
    let mut input = wire.to_vec();
    input.push(b'\n');
    assert!(parser.parse(&input, LIMITS).unwrap().is_none());
    assert_eq!(parser.head_decodes, 1);
    input.push(b'\r');
    assert_eq!(
        parser.parse(&input, LIMITS).unwrap().unwrap().request.body,
        b"\n\r"
    );
    assert_eq!(parser.head_decodes, 1);
}

#[test]
fn malformed_crlf_across_fragments_is_rejected_immediately() {
    for prefix in [
        b"GET / HTTP/1.1".as_slice(),
        b"GET / HTTP/1.1\r\nHost: a",
        b"GET / HTTP/1.1\r\nHost: a\r\nX: value",
    ] {
        for suffix in [b"\n".as_slice(), b"\rX", b"\r\r", b"\r\n\n", b"\r\n\rX"] {
            let mut wire = prefix.to_vec();
            wire.extend_from_slice(suffix);
            let expected = parse_request(&wire, LIMITS).unwrap_err();
            assert_eq!(expected.status, 400);
            for split in 0..wire.len() {
                let mut parser = RequestParser::default();
                if parser.parse(&wire[..split], LIMITS).is_err() {
                    continue;
                }
                assert_eq!(
                    parser.parse(&wire, LIMITS).unwrap_err(),
                    expected,
                    "split {split}: {wire:?}"
                );
            }
        }
    }
}

#[test]
fn malformed_endings_at_vector_boundaries_cannot_escape_validation() {
    for position in [63, 64, 65, 127, 128, 129, 255, 256, 257] {
        for bad in [b"\n".as_slice(), b"\rX", b"\r\r"] {
            let mut wire = b"GET / HTTP/1.1\r\nHost: a\r\nX: ".to_vec();
            wire.resize(position, b'x');
            let mut parser = RequestParser::default();
            assert!(parser.parse(&wire, LIMITS).unwrap().is_none());
            wire.push(bad[0]);
            if bad.len() == 2 {
                assert!(parser.parse(&wire, LIMITS).unwrap().is_none());
                wire.push(bad[1]);
            }
            assert_eq!(parser.parse(&wire, LIMITS).unwrap_err().status, 400);
        }
    }
}

#[test]
fn head_error_context_survives_split_request_line_and_bad_headers() {
    for (tail, status) in [
        (b"X: bad\n".as_slice(), 400),
        (b"X: bad\rX", 400),
        (b"X: \xff\r\n\r\n", 400),
        (b"Broken\r\n\r\n", 400),
    ] {
        for protocol in ["1.0", "1.1"] {
            let mut wire = format!("HEAD / HTTP/{protocol}\r\n").into_bytes();
            let line_end = wire.len();
            wire.extend_from_slice(tail);
            for split in 0..line_end {
                let mut parser = RequestParser::default();
                assert!(parser.parse(&wire[..split], LIMITS).unwrap().is_none());
                assert_eq!(parser.parse(&wire, LIMITS).unwrap_err().status, status);
                assert_eq!(
                    parser.response_framing(),
                    ResponseFraming {
                        version: if protocol == "1.0" {
                            Version::Http10
                        } else {
                            Version::Http11
                        },
                        head: true,
                    }
                );
            }
        }
    }
    let mut wire = b"HEAD / HTTP/1.0\r\nX: ".to_vec();
    wire.resize(129, b'x');
    let limits = ParseLimits {
        max_header_bytes: 128,
        ..LIMITS
    };
    let mut parser = RequestParser::default();
    assert!(parser.parse(&wire[..128], limits).unwrap().is_none());
    assert_eq!(parser.parse(&wire, limits).unwrap_err().status, 431);
    assert_eq!(
        parser.response_framing(),
        ResponseFraming {
            version: Version::Http10,
            head: true
        }
    );
}

#[test]
fn invalid_or_unfinished_head_lines_never_set_head_context() {
    for line in [
        b"HEAD  / HTTP/1.0".as_slice(),
        b"HEAD / HTTP/1.0 extra",
        b"HEAD /bad#fragment HTTP/1.0",
        b"HEAD / HTTP/2.0",
        b"HEAD / HTTP/1.0\rX",
    ] {
        let mut wire = line.to_vec();
        wire.extend_from_slice(b"\r\nBroken\r\n\r\n");
        for split in 0..line.len() {
            let mut parser = RequestParser::default();
            let _ = parser.parse(&wire[..split], LIMITS);
            assert_eq!(parser.response_framing(), ResponseFraming::default());
            assert!(parser.parse(&wire, LIMITS).is_err());
            assert_eq!(parser.response_framing(), ResponseFraming::default());
        }
    }
}

#[test]
fn fixed_body_and_pipeline_are_not_scanned_as_header_bytes() {
    let body = b"\n\rX\0\xff\r\n\r\n";
    let mut wire = format!(
        "POST /fixed HTTP/1.1\r\nHost: a\r\nContent-Length: {}\r\n\r\n",
        body.len()
    )
    .into_bytes();
    let head_length = wire.len();
    wire.extend_from_slice(body);
    let request_length = wire.len();
    // Malformed pipeline data belongs to the next request, never the first head.
    wire.extend_from_slice(b"\n\rX\xff");
    wire.resize(4096, b'x');
    let limits = ParseLimits {
        max_header_bytes: head_length,
        ..LIMITS
    };
    let expected = complete(&wire, limits);
    assert_eq!(expected.request.body, body);
    assert_eq!(expected.consumed, request_length);
    for split in 0..request_length {
        let mut parser = RequestParser::default();
        assert!(parser.parse(&wire[..split], limits).unwrap().is_none());
        assert_same(&parser.parse(&wire, limits).unwrap().unwrap(), &expected);
    }
    let head = padded_head(128);
    let mut no_body = head.clone();
    no_body.extend_from_slice(b"\n\rX\xff");
    no_body.resize(4096, b'x');
    let limits = ParseLimits {
        max_header_bytes: 128,
        ..LIMITS
    };
    assert_same(&complete(&no_body, limits), &complete(&head, limits));
}

#[test]
fn chunked_binary_body_and_trailers_preserve_incremental_framing() {
    let head =
        b"POST /chunks HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked\r\nTrailer: X-Sum\r\n\r\n";
    let body = b"\n\rX\0\xff\r\n\r\n";
    let mut wire = head.to_vec();
    wire.extend_from_slice(format!("{:x};flag\r\n", body.len()).as_bytes());
    wire.extend_from_slice(body);
    wire.extend_from_slice(b"\r\n0\r\nX-Sum: ok\r\n\r\n");
    let request_length = wire.len();
    wire.extend_from_slice(b"\n\rX\xff");
    let limits = ParseLimits {
        max_header_bytes: head.len(),
        ..LIMITS
    };
    let expected = complete(&wire, limits);
    assert_eq!(expected.request.body, body);
    assert_eq!(expected.consumed, request_length);
    assert!(expected.request.header("x-sum").is_none());
    for split in 0..request_length {
        let mut parser = RequestParser::default();
        assert!(parser.parse(&wire[..split], limits).unwrap().is_none());
        assert_same(&parser.parse(&wire, limits).unwrap().unwrap(), &expected);
    }
    let mut parser = RequestParser::default();
    for end in 1..request_length {
        assert!(parser.parse(&wire[..end], limits).unwrap().is_none());
    }
    assert_same(&parser.parse(&wire, limits).unwrap().unwrap(), &expected);
}

#[test]
fn reset_clears_scan_offsets_length_and_response_context_for_pipeline() {
    let first = b"HEAD / HTTP/1.0\r\nContent-Length: 1\r\n\r\nx";
    let second = b"GET /next HTTP/1.1\r\nHost: a\r\n\r\n";
    let third = b"HEAD /third HTTP/1.0\r\n\r\n";
    let mut pipeline = first.to_vec();
    pipeline.extend_from_slice(second);
    pipeline.extend_from_slice(third);
    let mut parser = RequestParser::default();
    for end in 1..first.len() {
        assert!(parser.parse(&pipeline[..end], LIMITS).unwrap().is_none());
    }
    let result = parser.parse(&pipeline, LIMITS).unwrap().unwrap();
    assert_same(&result, &complete(first, LIMITS));
    assert!(parser.response_framing().head);
    parser.reset();
    assert_eq!(parser.response_framing(), ResponseFraming::default());
    let remaining = &pipeline[result.consumed..];
    let result = parser.parse(remaining, LIMITS).unwrap().unwrap();
    assert_same(&result, &complete(second, LIMITS));
    parser.reset();
    assert_eq!(parser.response_framing(), ResponseFraming::default());
    let result = parser
        .parse(&remaining[result.consumed..], LIMITS)
        .unwrap()
        .unwrap();
    assert_same(&result, &complete(third, LIMITS));
    parser.reset();
    // An identical-length new input must not be mistaken for an unchanged buffer.
    assert_same(
        &parser.parse(third, LIMITS).unwrap().unwrap(),
        &complete(third, LIMITS),
    );
}

#[test]
fn reset_after_incomplete_head_discards_pending_cr() {
    let mut parser = RequestParser::default();
    assert!(
        parser
            .parse(b"HEAD / HTTP/1.0\r", LIMITS)
            .unwrap()
            .is_none()
    );
    parser.reset();
    assert_eq!(parser.response_framing(), ResponseFraming::default());
    let wire = b"GET / HTTP/1.1\r\nHost: a\r\n\r\n";
    for end in 1..wire.len() {
        assert!(parser.parse(&wire[..end], LIMITS).unwrap().is_none());
    }
    assert_same(
        &parser.parse(wire, LIMITS).unwrap().unwrap(),
        &complete(wire, LIMITS),
    );
}
