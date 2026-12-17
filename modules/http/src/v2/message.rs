//! Interpret an ordered list of fields decoded by HPACK. All HTTP/2 syntax
//! checks run before handing the message to a handler or an HTTP/1 origin.

use crate::byteclass::{Class, all};
use crate::config::MAX_METHOD_BYTES;
use crate::types::{
    MAX_HEADERS, MAX_RESPONSE_HEADER_BYTES, current_http_date, forbidden_response_header,
    forbidden_trailer, is_token, parse_authority, valid_http2_field,
};
use crate::{Header, HttpConfig, Request, Version};

type Field = (Vec<u8>, Vec<u8>);

/// Internal sentinel for a malformed message. Reset only this stream with
/// PROTOCOL_ERROR, never send this value as an HTTP status.
pub(super) const PROTOCOL_ERROR: u16 = 0;

#[derive(Default)]
struct Pseudo {
    method: Option<String>,
    scheme: Option<String>,
    authority: Option<String>,
    path: Option<String>,
}

impl Pseudo {
    fn insert(&mut self, name: &str, value: String) -> Result<(), u16> {
        let slot = match name {
            ":method" => &mut self.method,
            ":scheme" => &mut self.scheme,
            ":authority" => &mut self.authority,
            ":path" => &mut self.path,
            _ => return Err(PROTOCOL_ERROR),
        };
        if slot.is_some() || value.is_empty() {
            return Err(PROTOCOL_ERROR);
        }
        *slot = Some(value);
        Ok(())
    }
}

// Count the decoded fields *before* merging cookies or replacing Host.
// HPACK's per-field overhead is 32 bytes (RFC 9113 §6.5.2).
fn decode_fields(
    fields: Vec<Field>,
    max_bytes: usize,
    mut pseudo: Option<&mut Pseudo>,
) -> Result<Vec<Header>, u16> {
    let mut remaining = max_bytes;
    let mut count = 0;
    let mut headers: Vec<Header> = Vec::with_capacity(fields.len().min(MAX_HEADERS));
    let mut cookie: Option<usize> = None;
    let mut seen_host = false;
    for (name, value) in fields {
        remaining = remaining
            .checked_sub(32 + name.len() + value.len())
            .ok_or(431u16)?;
        let name = String::from_utf8(name).map_err(|_| PROTOCOL_ERROR)?;
        let special = name.starts_with(':');
        if !special && (!is_token(&name) || name.bytes().any(|b| b.is_ascii_uppercase())) {
            return Err(PROTOCOL_ERROR);
        }
        let value =
            String::from_utf8(value).map_err(|_| if special { PROTOCOL_ERROR } else { 400 })?;
        if !valid_http2_field(&name, &value) {
            return Err(PROTOCOL_ERROR);
        }
        if special {
            if count != 0 {
                return Err(PROTOCOL_ERROR);
            }
            pseudo
                .as_deref_mut()
                .ok_or(PROTOCOL_ERROR)?
                .insert(&name, value)?;
            continue;
        }
        count += 1;
        if count > MAX_HEADERS {
            return Err(431);
        }
        match name.as_str() {
            "connection" | "keep-alive" | "proxy-connection" | "transfer-encoding" | "upgrade" => {
                return Err(PROTOCOL_ERROR);
            }
            "te" if pseudo.is_none() || !value.eq_ignore_ascii_case("trailers") => {
                return Err(PROTOCOL_ERROR);
            }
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
    if !seen_host && count == MAX_HEADERS && pseudo.is_some_and(|p| p.authority.is_some()) {
        return Err(431);
    }
    Ok(headers)
}

fn trailer_names(value: &str) -> impl Iterator<Item = &str> {
    value.split(',').map(|v| v.trim_matches([' ', '\t']))
}

pub(super) fn request(
    fields: Vec<Field>,
    tls: bool,
    config: &HttpConfig,
) -> Result<(Request, Option<usize>), u16> {
    let mut pseudo = Pseudo::default();
    let mut headers = decode_fields(fields, config.max_header_bytes, Some(&mut pseudo))?;
    let method = pseudo.method.ok_or(PROTOCOL_ERROR)?;
    if !is_token(&method) {
        return Err(PROTOCOL_ERROR);
    }
    let authority = pseudo
        .authority
        .as_deref()
        .map(parse_authority)
        .transpose()
        .map_err(|_| PROTOCOL_ERROR)?;
    if method == "CONNECT" {
        if pseudo.scheme.is_some()
            || pseudo.path.is_some()
            || authority.and_then(|a| a.port).is_none()
        {
            return Err(PROTOCOL_ERROR);
        }
        return Err(501);
    }
    let scheme = pseudo.scheme.ok_or(PROTOCOL_ERROR)?;
    let uri = pseudo.path.ok_or(PROTOCOL_ERROR)?;
    if !scheme.as_bytes()[0].is_ascii_alphabetic()
        || !scheme
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'-' | b'.'))
        || !(uri.starts_with('/') || (method == "OPTIONS" && uri == "*"))
        || !all(uri.as_bytes(), Class::Uri)
    {
        return Err(PROTOCOL_ERROR);
    }
    if !scheme.eq_ignore_ascii_case(if tls { "https" } else { "http" }) {
        return Err(400);
    }
    if method.eq_ignore_ascii_case("CONNECT") || method.len() > MAX_METHOD_BYTES {
        return Err(501);
    }
    let mut host = None;
    let mut length = None;
    for Header { name, value } in &mut headers {
        match name.as_str() {
            "host" => {
                if host.is_some() {
                    return Err(400);
                }
                let parsed = parse_authority(value).map_err(|_| 400u16)?;
                if let Some(authority) = &authority {
                    let default = if tls { 443 } else { 80 };
                    if parsed.host != authority.host
                        || parsed.port.unwrap_or(default) != authority.port.unwrap_or(default)
                    {
                        return Err(400);
                    }
                }
                host = Some(value);
            }
            "content-length" => {
                if length.is_some() || !value.bytes().all(|b| b.is_ascii_digit()) {
                    return Err(400);
                }
                length = Some(value.parse::<usize>().map_err(|_| 400u16)?);
            }
            "expect" if !value.eq_ignore_ascii_case("100-continue") => return Err(417),
            "trailer" if trailer_names(value).any(|n| !is_token(n) || forbidden_trailer(n)) => {
                return Err(400);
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
        (None, None) => return Err(400),
        (None, Some(_)) => {}
    }
    if length.is_some_and(|len| len > config.max_body_bytes) {
        return Err(413);
    }
    Ok((
        Request {
            peer_addr: None,
            client_ip: None,
            tls: None,
            method,
            uri,
            version: Version::Http2,
            headers,
            body: Vec::new(),
        },
        length,
    ))
}

/// Trailers are validated before finishing the upload and never change the
/// headers used for admission, routing or proxying.
pub(super) fn trailers(
    fields: Vec<Field>,
    request: &Request,
    config: &HttpConfig,
) -> Result<(), u16> {
    let mut actual = decode_fields(fields, config.max_header_bytes, None)?;
    if actual.iter().any(|h| forbidden_trailer(&h.name)) {
        return Err(400);
    }
    if actual.is_empty() || request.header("trailer").is_none() {
        return Ok(());
    }
    // Only actual fields are bounded by MAX_HEADERS. Scan the potentially
    // much longer list of declarations once, without allocating per token.
    actual.sort_unstable_by(|a, b| a.name.cmp(&b.name));
    actual.dedup_by(|a, b| a.name == b.name);
    let mut matched = [false; MAX_HEADERS];
    let mut remaining = actual.len();
    for name in request
        .headers
        .iter()
        .filter(|h| h.name == "trailer")
        .flat_map(|h| trailer_names(&h.value))
    {
        if let Ok(index) = actual.binary_search_by(|h| {
            h.name
                .bytes()
                .cmp(name.bytes().map(|b| b.to_ascii_lowercase()))
        }) {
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
    Err(400)
}

/// The HPACK encoder emits :status first. Return only ordinary fields.
pub(super) fn response(
    status: u16,
    headers: &[Header],
    length: Option<u64>,
    request_id: &str,
) -> Result<Vec<Header>, u16> {
    if !(200..=599).contains(&status)
        || (status == 205 && length.is_some_and(|n| n != 0))
        || headers.len() > MAX_HEADERS
    {
        return Err(500);
    }
    let mut fields = Vec::with_capacity((headers.len() + 4).min(MAX_HEADERS));
    // Match the shared 16 KiB limit for responses, including generated fields.
    let mut bytes = ":status: 000\r\n".len();
    let mut append = |name: &str, value: &str| -> Result<(), u16> {
        bytes = bytes
            .saturating_add(name.len())
            .saturating_add(value.len())
            .saturating_add(4);
        if bytes > MAX_RESPONSE_HEADER_BYTES
            || fields.len() >= MAX_HEADERS
            || !is_token(name)
            || !valid_http2_field(name, value)
        {
            return Err(500);
        }
        fields.push(Header {
            name: name.to_ascii_lowercase(),
            value: value.to_owned(),
        });
        Ok(())
    };
    let mut date = false;
    let mut content_type = false;
    for Header { name, value } in headers {
        if name.eq_ignore_ascii_case("x-request-id") {
            continue;
        }
        if forbidden_response_header(name) {
            return Err(500);
        }
        append(name, value)?;
        date |= name.eq_ignore_ascii_case("date");
        content_type |= name.eq_ignore_ascii_case("content-type");
    }
    append("x-request-id", request_id)?;
    if !date {
        append("date", &current_http_date())?;
    }
    if !content_type {
        append("content-type", "text/plain; charset=utf-8")?;
    }
    match (status, length) {
        (204 | 304, _) => {}
        (205, _) => append("content-length", "0")?,
        (_, Some(len)) => append("content-length", &len.to_string())?,
        (_, None) => {}
    }
    Ok(fields)
}

#[cfg(test)]
mod tests {
    use super::*;

    const HEAD: [(&str, &str); 4] = [
        (":method", "POST"),
        (":scheme", "https"),
        (":authority", "Example.test:8443"),
        (":path", "/a%20b?q=1"),
    ];

    fn raw(fields: &[(&str, &str)]) -> Vec<Field> {
        fields
            .iter()
            .map(|&(k, v)| (k.as_bytes().to_vec(), v.as_bytes().to_vec()))
            .collect()
    }

    fn decode(fields: &[(&str, &str)]) -> Result<(Request, Option<usize>), u16> {
        request(
            raw(&HEAD).into_iter().chain(raw(fields)).collect(),
            true,
            &HttpConfig::default(),
        )
    }

    #[test]
    fn preserves_target_and_combines_cookies_for_handlers_and_http1_origins() {
        let (req, len) = decode(&[
            ("host", "example.TEST:8443"),
            ("cookie", "a=1"),
            ("content-length", "003"),
            ("cookie", "b=2"),
            ("te", "trailers"),
            ("expect", "100-continue"),
        ])
        .unwrap();
        assert_eq!(req.version, Version::Http2);
        assert_eq!(req.method, "POST");
        assert_eq!(req.uri, "/a%20b?q=1");
        assert_eq!(req.host(), Some("Example.test:8443"));
        assert_eq!(len, Some(3));
        assert_eq!(req.header("cookie"), Some("a=1; b=2"));
        assert_eq!(req.header("expect"), Some("100-continue"));
        assert_eq!(req.headers.len(), 5);
        assert!(req.body.is_empty());
    }

    #[test]
    fn rejects_unknown_repeated_misplaced_and_missing_pseudo_fields() {
        let config = HttpConfig::default();
        for (index, pair) in HEAD.iter().enumerate() {
            assert_eq!(decode(&[*pair]), Err(PROTOCOL_ERROR));
            if pair.0 != ":authority" {
                let mut fields = raw(&HEAD);
                fields.remove(index);
                assert_eq!(request(fields, true, &config), Err(PROTOCOL_ERROR));
            }
        }
        for name in [":status", ":protocol", ":Method", ":", ":unknown"] {
            assert_eq!(decode(&[(name, "x")]), Err(PROTOCOL_ERROR));
        }
        let mut misplaced = raw(&HEAD);
        misplaced.insert(2, (b"cookie".to_vec(), b"a=b".to_vec()));
        assert_eq!(request(misplaced, true, &config), Err(PROTOCOL_ERROR));
        for (index, value) in [
            (0, "G ET"),
            (0, ""),
            (1, "1bad"),
            (2, "alice@a"),
            (3, ""),
            (3, "relative"),
            (3, "/#fragment"),
            (3, "*"),
        ] {
            let mut malformed = raw(&HEAD);
            malformed[index].1 = value.as_bytes().to_vec();
            assert_eq!(
                request(malformed, true, &config),
                Err(PROTOCOL_ERROR),
                "{index} {value}"
            );
        }
    }

    #[test]
    fn requires_consistent_authority_and_transport_but_accepts_host_only() {
        let config = HttpConfig::default();
        let mut head = raw(&[(":path", "*"), (":method", "OPTIONS"), (":scheme", "http")]);
        assert_eq!(request(head.clone(), false, &config), Err(400));
        head.extend(raw(&[("host", "[::1]:8080")]));
        assert_eq!(request(head.clone(), true, &config), Err(400));
        let (req, len) = request(head, false, &config).unwrap();
        assert_eq!(req.host(), Some("[::1]:8080"));
        assert_eq!(req.uri, "*");
        assert_eq!(len, None);

        let mut fields = raw(&HEAD);
        fields[2].1 = b"example.test".to_vec();
        fields.extend(raw(&[("host", "EXAMPLE.test:443")]));
        let (req, _) = request(fields, true, &config).unwrap();
        assert_eq!(req.host(), Some("example.test"));
    }

    #[test]
    fn distinguishes_unsupported_connect_from_malformed_requests() {
        let config = HttpConfig::default();
        let mut fields = raw(&[(":method", "CONNECT"), (":authority", "a:80")]);
        assert_eq!(request(fields.clone(), false, &config), Err(501));
        fields.push((b":path".to_vec(), b"/".to_vec()));
        assert_eq!(request(fields, false, &config), Err(PROTOCOL_ERROR));
        let mut fields = raw(&HEAD);
        fields[0].1 = vec![b'A'; 33];
        assert_eq!(request(fields, true, &config), Err(501));
    }

    #[test]
    fn malformed_regular_fields_are_stream_errors() {
        for (name, value) in [
            ("", "x"),
            ("Bad", "x"),
            ("bad name", "x"),
            ("bad:name", "x"),
            ("connection", "close"),
            ("transfer-encoding", "chunked"),
            ("proxy-connection", "close"),
            ("upgrade", "h2c"),
            ("keep-alive", "x"),
            ("te", "gzip"),
            ("http2-settings", "AAAA"),
            ("x-bad", " leading"),
            ("x-bad", "trailing\t"),
            ("x-bad", "a\r\nb"),
            ("x-bad", "a\0b"),
        ] {
            assert_eq!(
                decode(&[(name, value)]),
                Err(PROTOCOL_ERROR),
                "{name} {value}"
            );
        }
        let mut fields = raw(&HEAD);
        fields.push((vec![0xff], vec![]));
        assert_eq!(
            request(fields, true, &HttpConfig::default()),
            Err(PROTOCOL_ERROR)
        );
    }

    #[test]
    fn rejects_conflicts_and_unsupported_fields_before_dispatch() {
        for (name, value) in [
            ("host", "bad.test:8443"),
            ("host", "example.test"),
            ("content-length", "+1"),
            ("content-length", "1, 1"),
            ("content-length", ""),
            ("trailer", "X-Foo, Host"),
        ] {
            assert_eq!(decode(&[(name, value)]), Err(400), "{name} {value}");
        }
        for pair in [("host", "example.test:8443"), ("content-length", "1")] {
            assert_eq!(decode(&[pair, pair]), Err(400));
        }
        assert_eq!(decode(&[("expect", "unsupported")]), Err(417));
        assert_eq!(decode(&[("content-length", "65537")]), Err(413));
        let mut fields = raw(&HEAD);
        fields.push((b"x-test".to_vec(), vec![0xff]));
        assert_eq!(request(fields, true, &HttpConfig::default()), Err(400));
    }

    #[test]
    fn header_limits_apply_before_combining_and_include_authority() {
        assert_eq!(decode(&[("cookie", "a=b"); 64]), Err(431));
        assert!(decode(&[("cookie", "a=b"); 63]).is_ok());
        assert_eq!(decode(&[("x-a", &"a".repeat(16384))]), Err(431));
        let mut config = HttpConfig {
            max_header_bytes: HEAD.iter().map(|(n, v)| n.len() + v.len() + 32).sum(),
            ..HttpConfig::default()
        };
        assert!(request(raw(&HEAD), true, &config).is_ok());
        config.max_header_bytes -= 1;
        assert_eq!(request(raw(&HEAD), true, &config), Err(431));
    }

    #[test]
    fn trailers_never_override_the_request_head() {
        let config = HttpConfig::default();
        let (req, _) = decode(&[("trailer", "X-Digest, x-finish")]).unwrap();
        for (field, expected) in [
            ("x-digest", Ok(())),
            ("x-other", Err(400)),
            ("content-length", Err(400)),
            (":status", Err(PROTOCOL_ERROR)),
            ("X-Digest", Err(PROTOCOL_ERROR)),
            ("connection", Err(PROTOCOL_ERROR)),
        ] {
            assert_eq!(trailers(raw(&[(field, "1")]), &req, &config), expected);
        }
        let (req, _) = decode(&[]).unwrap();
        assert_eq!(
            trailers(raw(&[("x-forwarded-for", "127.0.0.1")]), &req, &config),
            Err(400)
        );
    }

    #[test]
    fn trailer_declarations_combine_across_fields_and_ignore_case_and_duplicates() {
        let config = HttpConfig::default();
        let declarations = (0..MAX_HEADERS)
            .map(|i| format!("X-{i}"))
            .collect::<Vec<_>>();
        let (request, _) = decode(&[
            ("trailer", &declarations[..32].join(", ")),
            ("trailer", "x-0, X-0"),
            ("trailer", &declarations[32..].join(",\t")),
        ])
        .unwrap();
        let mut all = declarations
            .iter()
            .rev()
            .map(|name| (name.to_ascii_lowercase().into_bytes(), vec![b'1']))
            .collect::<Vec<_>>();
        assert_eq!(trailers(all.clone(), &request, &config), Ok(()));
        all[0].0 = b"x-0".to_vec();
        assert_eq!(trailers(all.clone(), &request, &config), Ok(()));
        all[0].0 = b"x-missing".to_vec();
        assert_eq!(trailers(all, &request, &config), Err(400));
        assert_eq!(trailers(vec![], &request, &config), Ok(()));
    }

    fn field(name: &str, value: &str) -> Header {
        Header {
            name: name.into(),
            value: value.into(),
        }
    }

    #[test]
    fn response_preserves_repeated_fields_and_controls_framing() {
        let headers = [
            field("X-Request-Id", "spoof"),
            field("Set-Cookie", "a=b"),
            field("set-cookie", "c=d"),
        ];
        let fields = response(201, &headers, Some(7), "rid").unwrap();
        assert!(
            fields
                .iter()
                .all(|h| h.name == h.name.to_ascii_lowercase() && !h.name.starts_with(':'))
        );
        assert_eq!(
            &fields[..2],
            &[field("set-cookie", "a=b"), field("set-cookie", "c=d")]
        );
        assert_eq!(fields.len(), 6);
        assert!(fields.contains(&field("x-request-id", "rid")));
        assert!(fields.contains(&field("content-length", "7")));
        assert!(fields.contains(&field("content-type", "text/plain; charset=utf-8")));
        assert!(
            fields
                .iter()
                .any(|h| h.name == "date" && h.value.ends_with(" GMT"))
        );
        for (status, len) in [(204, Some(5)), (304, Some(5)), (200, None)] {
            let fields = response(status, &[], len, "rid").unwrap();
            assert!(fields.iter().all(|h| !matches!(
                h.name.as_str(),
                "content-length" | "transfer-encoding" | "connection"
            )));
        }
        assert!(
            response(205, &[], None, "rid")
                .unwrap()
                .contains(&field("content-length", "0"))
        );
    }

    #[test]
    fn cannot_write_invalid_or_oversized_response_headers() {
        for (status, len) in [(100, None), (600, None), (205, Some(1))] {
            assert_eq!(response(status, &[], len, "rid").unwrap_err(), 500);
        }
        for name in [
            "content-length",
            "transfer-encoding",
            "TE",
            "Connection",
            "invalid name",
            ":status",
        ] {
            assert_eq!(
                response(200, &[field(name, "1")], None, "rid").unwrap_err(),
                500
            );
        }
        for value in ["x\r\nX: y", " trailing ", &"x".repeat(16384)] {
            assert_eq!(
                response(200, &[field("test", value)], None, "rid").unwrap_err(),
                500
            );
        }
        assert_eq!(
            response(200, &vec![field("test", "1"); 62], None, "rid").unwrap_err(),
            500
        );
    }
}
