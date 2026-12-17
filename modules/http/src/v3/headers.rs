//! HTTP/3 field semantics (RFC 9114 §§4.1–4.3). Validate ordered field
//! sections before exposing a normalized request to routing and proxying.

use super::{frame, qpack::Fields};
use crate::byteclass::{Class, all};
use crate::types::{is_token, parse_authority, valid_header_value};
use crate::v1::{parser, response::current_http_date};
use crate::{Header, HttpConfig, Request, Version};

const MAX_HEADERS: usize = 64;
const MAX_RESPONSE_HEADER_BYTES: usize = 16 * 1024;

fn connection_specific(name: &str) -> bool {
    matches!(
        name,
        "connection"
            | "proxy-connection"
            | "keep-alive"
            | "transfer-encoding"
            | "upgrade"
            | "http2-settings"
    )
}

fn trailer_names(text: &str) -> impl Iterator<Item = &str> {
    text.split(',').map(|name| name.trim_matches([' ', '\t']))
}

fn forbidden_trailer(name: &str) -> bool {
    parser::forbidden_trailer(name) || name.eq_ignore_ascii_case("http2-settings")
}

fn field(name: Vec<u8>, value: Vec<u8>) -> Result<Header, u16> {
    let name = String::from_utf8(name).map_err(|_| 400u16)?;
    let value = String::from_utf8(value).map_err(|_| 400u16)?;
    if (!name.starts_with(':') && !is_token(&name))
        || name.bytes().any(|b| b.is_ascii_uppercase())
        || !valid_header_value(&value)
        || value.starts_with([' ', '\t'])
        || value.ends_with([' ', '\t'])
    {
        return Err(400);
    }
    Ok(Header { name, value })
}

/// QPACK has already charged decompressed bytes including all pseudo-fields.
/// Count regular fields before joining cookies or synthesizing the Host field.
pub(super) fn request(fields: Fields, config: &HttpConfig) -> Result<(Request, Option<u64>), u16> {
    let mut method = None;
    let mut scheme = None;
    let mut path = None;
    let mut authority = None;
    let mut host = None;
    let mut length = None;
    let mut regular = 0;
    let mut cookie: Option<usize> = None;
    let mut headers: Vec<Header> = Vec::with_capacity(fields.len().min(MAX_HEADERS));

    for (name, value) in fields {
        let Header { name, value } = field(name, value)?;
        if name.starts_with(':') {
            let target = match name.as_str() {
                ":method" => &mut method,
                ":scheme" => &mut scheme,
                ":path" => &mut path,
                ":authority" => &mut authority,
                _ => return Err(400),
            };
            if regular != 0 || target.replace(value).is_some() {
                return Err(400);
            }
            continue;
        }
        regular += 1;
        if regular > MAX_HEADERS {
            return Err(431);
        }
        match name.as_str() {
            "host" => {
                if host.replace(value).is_some() {
                    return Err(400);
                }
                continue;
            }
            "content-length" => {
                if length.is_some() || !value.bytes().all(|b| b.is_ascii_digit()) {
                    return Err(400);
                }
                let n = value.parse::<u64>().map_err(|_| 400u16)?;
                if n > config.max_body_bytes as u64 {
                    return Err(413);
                }
                length = Some(n);
            }
            "expect" if !value.eq_ignore_ascii_case("100-continue") => return Err(417),
            "te" if !value.eq_ignore_ascii_case("trailers") => return Err(400),
            "trailer"
                if trailer_names(&value).any(|name| !is_token(name) || forbidden_trailer(name)) =>
            {
                return Err(400);
            }
            "cookie" => {
                if let Some(index) = cookie {
                    headers[index].value.push_str("; ");
                    headers[index].value.push_str(&value);
                    continue;
                }
                cookie = Some(headers.len());
            }
            _ if connection_specific(&name) => return Err(400),
            _ => {}
        }
        headers.push(Header { name, value });
    }
    let method = method.ok_or(400u16)?;
    if !is_token(&method) {
        return Err(400);
    }
    if method == "CONNECT" {
        return Err(501);
    }
    let uri = path.ok_or(400u16)?;
    if scheme.as_deref() != Some("https")
        || !(uri.starts_with('/') || (uri == "*" && method == "OPTIONS"))
        || !all(uri.as_bytes(), Class::Uri)
    {
        return Err(400);
    }
    if host.is_none() && regular == MAX_HEADERS {
        return Err(431);
    }
    if host.is_some() && authority.is_some() && host != authority {
        return Err(400);
    }
    let value = authority.or(host).ok_or(400u16)?;
    parse_authority(&value).map_err(|_| 400u16)?;
    headers.push(Header {
        name: "host".into(),
        value,
    });
    let request = Request {
        peer_addr: None,
        client_ip: None,
        tls: None,
        method,
        uri,
        version: Version::Http3,
        headers,
        body: Vec::new(),
    };
    Ok((request, length))
}

/// Trailers are discarded. They cannot replace the fields used for admission
/// and routing or introduce pseudo-fields after the request head.
pub(super) fn trailers(fields: Fields, request: &Request) -> Result<(), u16> {
    if fields.len() > MAX_HEADERS {
        return Err(431);
    }
    let declared = request.header("trailer").is_some();
    for (name, value) in fields {
        let Header { name, .. } = field(name, value)?;
        if name.starts_with(':') || forbidden_trailer(&name) {
            return Err(400);
        }
        if declared
            && !request
                .headers
                .iter()
                .filter(|field| field.name == "trailer")
                .flat_map(|field| trailer_names(&field.value))
                .any(|declared| name.eq_ignore_ascii_case(declared))
        {
            return Err(400);
        }
    }
    Ok(())
}

/// Return a HEADERS frame and whether DATA should follow. QUIC FIN delimits
/// an unknown-length representation, including a streamed response.
pub(super) fn response(
    status: u16,
    mut headers: Vec<Header>,
    length: Option<u64>,
    head_only: bool,
    request_id: &str,
    max_field_section_size: u64,
) -> Result<(Vec<u8>, bool), String> {
    if !(200..=599).contains(&status) || (status == 205 && length.is_some_and(|n| n != 0)) {
        return Err("invalid final HTTP/3 response status or length".into());
    }
    if headers.len() > MAX_HEADERS {
        return Err("too many response headers".into());
    }
    headers.retain(|h| !h.name.eq_ignore_ascii_case("x-request-id"));
    for Header { name, value } in &mut headers {
        name.make_ascii_lowercase();
        if !is_token(name)
            || !valid_header_value(value)
            || connection_specific(name)
            || matches!(name.as_str(), "content-length" | "te" | "trailer")
        {
            return Err("invalid HTTP/3 response header".into());
        }
    }
    if !headers.iter().any(|h| h.name == "date") {
        headers.push(Header {
            name: "date".into(),
            value: current_http_date(),
        });
    }
    if !headers.iter().any(|h| h.name == "content-type") {
        headers.push(Header {
            name: "content-type".into(),
            value: "text/plain; charset=utf-8".into(),
        });
    }
    let length = match status {
        204 | 304 => None,
        205 => Some(0),
        _ => length,
    };
    if let Some(n) = length {
        headers.push(Header {
            name: "content-length".into(),
            value: n.to_string(),
        });
    }
    headers.push(Header {
        name: "x-request-id".into(),
        value: request_id.into(),
    });

    // Preserve the configured serialized-header limit and separately enforce
    // the peer's advertised decompressed QPACK budget, including :status.
    let bytes: usize = headers
        .iter()
        .map(|h| h.name.len() + h.value.len() + 4)
        .sum();
    if headers.len() > MAX_HEADERS || bytes > MAX_RESPONSE_HEADER_BYTES {
        return Err("response headers exceed limits".into());
    }
    let status_text = status.to_string();
    let mut fields: Vec<(&[u8], &[u8])> = Vec::with_capacity(headers.len() + 1);
    fields.push((b":status", status_text.as_bytes()));
    for Header { name, value } in &headers {
        fields.push((name.as_bytes(), value.trim_matches([' ', '\t']).as_bytes()));
    }
    let size: usize = fields.iter().map(|(k, v)| 32 + k.len() + v.len()).sum();
    if size as u64 > max_field_section_size {
        return Err("HTTP/3 response exceeds peer field section limit".into());
    }
    let send_body = !head_only && !matches!(status, 204 | 205 | 304) && length != Some(0);
    Ok((frame::headers(&fields), send_body))
}

#[cfg(test)]
mod tests {
    use super::super::qpack;
    use super::*;
    use aeg_maia::net::quic::varint;

    fn fields(values: &[(&str, &str)]) -> Fields {
        values
            .iter()
            .map(|(k, v)| (k.as_bytes().to_vec(), v.as_bytes().to_vec()))
            .collect()
    }

    fn head() -> Fields {
        fields(&[
            (":method", "POST"),
            (":scheme", "https"),
            (":path", "/%61pi?q=test"),
            (":authority", "Example.test:8443"),
        ])
    }

    fn parse(fields: Fields) -> Result<(Request, Option<u64>), u16> {
        request(fields, &HttpConfig::default())
    }

    #[test]
    fn authority_and_split_cookies_reach_the_application_once() {
        let mut input = head();
        input.extend(fields(&[
            ("host", "Example.test:8443"),
            ("content-length", "003"),
            ("cookie", "a=1"),
            ("cookie", "b=2"),
            ("te", "Trailers"),
            ("expect", "100-continue"),
        ]));
        let (req, length) = parse(input).unwrap();
        assert_eq!(req.host(), Some("Example.test:8443"));
        assert_eq!(req.uri, "/%61pi?q=test");
        assert_eq!(req.method, "POST");
        assert_eq!(req.version, Version::Http3);
        assert_eq!(req.header("cookie"), Some("a=1; b=2"));
        assert_eq!(req.header("expect"), Some("100-continue"));
        assert_eq!(req.headers.len(), 5);
        assert_eq!(length, Some(3));
        let mut input = head();
        input[3].0 = b"host".to_vec();
        let (req, length) = parse(input).unwrap();
        assert_eq!(req.host(), Some("Example.test:8443"));
        assert_eq!(length, None);
    }

    #[test]
    fn checks_pseudo_field_syntax_order_uniqueness_and_presence() {
        for index in 0..4 {
            let mut missing = head();
            missing.remove(index);
            assert_eq!(parse(missing), Err(400));
            let mut duplicate = head();
            duplicate.push(duplicate[index].clone());
            assert_eq!(parse(duplicate), Err(400));
        }
        let mut late = head();
        late.splice(2..2, fields(&[("x", "y")]));
        assert_eq!(parse(late), Err(400));
        for (index, value) in [
            (0, "Bad Method"),
            (1, "http"),
            (2, "*"),
            (2, ""),
            (2, "/#fragment"),
            (2, "https://a/"),
            (3, ""),
            (3, "a:0"),
            (3, "user@a"),
        ] {
            let mut invalid = head();
            invalid[index].1 = value.as_bytes().to_vec();
            assert_eq!(parse(invalid), Err(400), "{value}");
        }
        let mut options = head();
        options[0].1 = b"OPTIONS".to_vec();
        options[2].1 = b"*".to_vec();
        assert_eq!(parse(options).unwrap().0.uri, "*");
        let mut connect = head();
        connect[0].1 = b"CONNECT".to_vec();
        assert_eq!(parse(connect), Err(501));
    }

    #[test]
    fn rejects_invalid_fields_conflicting_identity_framing_and_expectations() {
        for (name, value, status) in [
            (":status", "200", 400),
            (":protocol", "websocket", 400),
            ("Host", "a", 400),
            ("", "x", 400),
            ("x bad", "x", 400),
            ("host", "a", 400),
            ("content-length", "", 400),
            ("content-length", "+1", 400),
            ("content-length", "2,2", 400),
            ("content-length", "18446744073709551616", 400),
            ("content-length", "65537", 413),
            ("connection", "close", 400),
            ("transfer-encoding", "chunked", 400),
            ("upgrade", "other", 400),
            ("keep-alive", "timeout=1", 400),
            ("proxy-connection", "keep-alive", 400),
            ("te", "chunked", 400),
            ("trailer", "Digest, Authorization", 400),
            ("expect", "something-else", 417),
            ("x", " value", 400),
            ("x", "value\t", 400),
            ("x", "a\nb", 400),
        ] {
            let mut input = head();
            input.extend(fields(&[(name, value)]));
            assert_eq!(parse(input), Err(status), "{name}: {value}");
        }
        for pair in [("host", "Example.test:8443"), ("content-length", "1")] {
            let mut input = head();
            input.extend(fields(&[pair, pair]));
            assert_eq!(parse(input), Err(400));
        }
        let mut input = head();
        input.push((b"x".to_vec(), vec![0xff]));
        assert_eq!(parse(input), Err(400));
        let mut input = head();
        input.extend(fields(&[("cookie", "a=b"); MAX_HEADERS]));
        assert_eq!(parse(input), Err(431));
    }

    #[test]
    fn trailer_policy_applies_even_without_a_declaration() {
        let mut input = head();
        input.extend(fields(&[("trailer", "Other, Digest")]));
        let (declared, _) = parse(input).unwrap();
        let (plain, _) = parse(head()).unwrap();
        assert_eq!(trailers(fields(&[("digest", "ok")]), &declared), Ok(()));
        assert_eq!(trailers(fields(&[("extra", "ok")]), &declared), Err(400));
        assert_eq!(trailers(fields(&[("extra", "ok")]), &plain), Ok(()));
        for name in [
            ":method",
            "x-forwarded-for",
            "authorization",
            "host",
            "content-length",
            "te",
        ] {
            assert_eq!(trailers(fields(&[(name, "ok")]), &plain), Err(400));
        }
        assert_eq!(
            trailers(fields(&[("extra", "ok"); MAX_HEADERS + 1]), &plain),
            Err(431)
        );
    }

    fn custom(name: &str, value: &str) -> Header {
        Header {
            name: name.into(),
            value: value.into(),
        }
    }

    fn decode(mut bytes: &[u8]) -> Vec<Header> {
        assert_eq!(varint(&mut bytes), Some(1));
        let len = varint(&mut bytes).unwrap();
        assert_eq!(len, bytes.len() as u64);
        qpack::decode(bytes, 65536)
            .unwrap()
            .into_iter()
            .map(|(name, value)| field(name, value).unwrap())
            .collect()
    }

    #[test]
    fn response_preserves_repeated_end_to_end_headers_and_owns_request_id() {
        let (head, send_body) = response(
            200,
            vec![
                custom("Set-Cookie", "a=1"),
                custom("set-cookie", "b=2"),
                custom("X-ReQuest-Id", "forged"),
                custom("Content-Type", "application/json"),
            ],
            None,
            false,
            "generated",
            u64::MAX,
        )
        .unwrap();
        assert!(send_body);
        let fields = decode(&head);
        assert_eq!(fields[0], custom(":status", "200"));
        assert_eq!(fields.iter().filter(|h| h.name == "set-cookie").count(), 2);
        assert!(fields.contains(&custom("x-request-id", "generated")));
        assert!(fields.contains(&custom("content-type", "application/json")));
        assert!(fields.iter().any(|h| h.name == "date"));
        assert!(!fields.iter().any(|h| h.value == "forged"
            || matches!(
                h.name.as_str(),
                "connection" | "transfer-encoding" | "content-length"
            )));
    }

    #[test]
    fn response_suppresses_body_for_head_and_statuses_without_content() {
        for (status, length, head_only, expected) in [
            (200, Some(3), true, Some("3")),
            (200, None, true, None),
            (200, Some(0), false, Some("0")),
            (204, Some(42), false, None),
            (205, None, false, Some("0")),
            (304, Some(42), false, None),
        ] {
            let (head, send_body) =
                response(status, vec![], length, head_only, "id", u64::MAX).unwrap();
            assert!(!send_body);
            assert_eq!(
                decode(&head)
                    .iter()
                    .find(|h| h.name == "content-length")
                    .map(|h| h.value.as_str()),
                expected
            );
        }
        for status in [100, 205, 600] {
            assert!(response(status, vec![], Some(42), false, "id", u64::MAX).is_err());
        }
    }

    #[test]
    fn response_rejects_framing_injection_and_oversized_fields() {
        for name in [
            "Connection",
            "TRANSFER-ENCODING",
            "Content-Length",
            "Trailer",
            "TE",
            ":status",
            "bad name",
        ] {
            assert!(response(200, vec![custom(name, "v")], None, false, "id", u64::MAX).is_err());
        }
        for value in [
            "foo\r\nInjected: yep",
            &"x".repeat(MAX_RESPONSE_HEADER_BYTES),
        ] {
            assert!(response(200, vec![custom("x", value)], None, false, "id", u64::MAX).is_err());
        }
        assert!(
            response(
                200,
                vec![custom("x", "v"); MAX_HEADERS],
                None,
                false,
                "id",
                u64::MAX
            )
            .is_err()
        );
        assert!(response(200, vec![], None, false, "id", 41).is_err());
    }
}
