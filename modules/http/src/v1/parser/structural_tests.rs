use super::*;

const LIMITS: ParseLimits = ParseLimits {
    max_header_bytes: 64 * 1024,
    max_body_bytes: 1024,
};

#[test]
fn structural_splits_match_str_across_vector_boundaries() {
    for size in [
        0, 1, 15, 16, 17, 31, 32, 33, 63, 64, 65, 127, 128, 1024, 8192,
    ] {
        let name = format!("X-{}", "a".repeat(size));
        let uri = format!("/{}?a=b", "p".repeat(size));
        let value = "text:雪:with:colons";
        let text = format!("GET {uri} HTTP/1.1\r\nHost: a\r\n{name}: {value}");
        assert_eq!(
            HeadLines(Some(&text)).collect::<Vec<_>>(),
            text.split("\r\n").collect::<Vec<_>>()
        );
        let wire = format!("{text}\r\n\r\n");
        let parsed = parse_request(wire.as_bytes(), LIMITS).unwrap().unwrap();
        assert_eq!(parsed.request.uri, uri);
        assert_eq!(parsed.request.headers[1].name, name);
        assert_eq!(parsed.request.headers[1].value, value);
        assert_eq!(parsed.consumed, wire.len());
    }
}

#[test]
fn missing_colon_and_folding_remain_errors_with_long_lines() {
    for size in [15, 16, 31, 32, 64, 128, 1024] {
        for line in [
            "x".repeat(size),
            format!(" {}: value", "x".repeat(size)),
            format!("{} : value", "x".repeat(size)),
        ] {
            let wire = format!("GET / HTTP/1.1\r\nHost: a\r\n{line}\r\n\r\n");
            assert_eq!(
                parse_request(wire.as_bytes(), LIMITS).unwrap_err().status,
                400
            );
        }
    }
}

fn reference_request_line(line: &str) -> Result<(&str, RequestTarget<'_>, Version), ParseError> {
    let mut parts = line.split(' ');
    let method = parts.next().unwrap_or_default();
    let uri = parts.next().unwrap_or_default();
    let version = parts.next().unwrap_or_default();
    if parts.next().is_some()
        || !is_token(method)
        || !(uri.starts_with('/') && uri.bytes().all(|b| b > b' ' && b < 0x7f && b != b'#'))
    {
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
    Ok((
        method,
        RequestTarget {
            authority: None,
            path_query: uri,
        },
        version,
    ))
}

#[test]
fn request_line_tokenizer_preserves_exact_errors() {
    for method in ["GET", "HEAD", "", "bad method", "é"] {
        for uri in ["/", "", "/a b", "/bad#fragment", "/雪"] {
            for version in [
                "HTTP/1.0",
                "HTTP/1.1",
                "HTTP/2.0",
                "HTTP/",
                "",
                " HTTP/1.1",
                "HTTP/1.1 ",
            ] {
                let line = format!("{method} {uri} {version}");
                assert_eq!(
                    parse_request_line(&line),
                    reference_request_line(&line),
                    "{line:?}"
                );
            }
        }
    }
    for size in [15, 16, 31, 32, 63, 64, 127, 128, 1024, 8192] {
        let line = format!("GET /{} HTTP/1.1", "a".repeat(size));
        assert_eq!(parse_request_line(&line), reference_request_line(&line));
        for position in 0..line.len() {
            let mut changed = line.as_bytes().to_vec();
            changed[position] = b' ';
            let changed = std::str::from_utf8(&changed).unwrap();
            assert_eq!(parse_request_line(changed), reference_request_line(changed));
        }
    }
}
