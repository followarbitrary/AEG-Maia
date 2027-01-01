//! Map decoded QPACK fields to HTTP/3 messages and enforce the peer limit.
use super::qpack::Fields;
use crate::fields::{self, Protocol};
use crate::{Header, HttpConfig, Request};

fn failure(error: fields::Error) -> u16 {
    match error {
        fields::Error::Malformed => 400,
        fields::Error::Status(status) => status,
    }
}

pub(super) fn request(
    fields: Fields,
    config: &HttpConfig,
    advertised_connect: bool,
) -> Result<(Request, Option<u64>), u16> {
    let (request, len) =
        fields::request(fields, Protocol::H3, config, advertised_connect).map_err(failure)?;
    Ok((request, len.map(|v| v as u64)))
}

pub(super) fn trailers(fields: Fields, request: &Request) -> Result<Vec<Header>, u16> {
    // QPACK already enforces the decompressed limit for this section.
    fields::trailers(fields, request, usize::MAX).map_err(failure)
}

#[derive(Debug)]
pub(super) enum ResponseError {
    Invalid,
    PeerLimit,
}

impl ResponseError {
    pub(super) fn status(self, asynchronous: bool) -> u16 {
        match self {
            Self::Invalid => crate::response::invalid_response(asynchronous),
            Self::PeerLimit => 500,
        }
    }
}

pub(super) fn section_size(fields: &[(&[u8], &[u8])]) -> u64 {
    fields
        .iter()
        .map(|(k, v)| (32 + k.len() + v.len()) as u64)
        .sum()
}

/// Return a HEADERS frame and whether DATA should follow. QUIC FIN delimits
/// an unknown-length representation, including a streamed response.
pub(super) fn response<T>(
    status: u16,
    headers: Vec<Header>,
    mode: fields::ResponseMode,
    metadata: crate::response::Metadata<'_>,
    max_field_section_size: u64,
    encode: impl FnOnce(&[(&[u8], &[u8])]) -> T,
) -> Result<(T, bool), ResponseError> {
    let (mut headers, send_body) =
        fields::response(status, headers, mode, metadata).map_err(|_| ResponseError::Invalid)?;
    headers.prefer_qpack_static_type();
    let status_text = crate::response::Decimal::new(u64::from(status));
    let status = (b":status".as_slice(), status_text.as_str().as_bytes());
    // Keep the common short field list on the stack. Allocate a spill
    // buffer only for responses with many application fields.
    let mut inline = [status; 8];
    let mut extra;
    let count = 1 + headers.len();
    let fields = if count <= inline.len() {
        &mut inline[..count]
    } else {
        extra = vec![status; count];
        &mut extra[..]
    };
    for (slot, (name, value)) in fields[1..].iter_mut().zip(headers.iter()) {
        *slot = (name.as_bytes(), value.as_bytes());
    }
    let size = section_size(fields);
    let fields = if size > max_field_section_size {
        // Only the transport can generate Trailer. Omit this advisory
        // declaration before rejecting a response at the peer's limit.
        let index = fields
            .iter()
            .position(|(k, _)| *k == b"trailer")
            .ok_or(ResponseError::PeerLimit)?;
        if size - section_size(&fields[index..=index]) > max_field_section_size {
            return Err(ResponseError::PeerLimit);
        }
        fields.copy_within(index + 1.., index);
        &fields[..count - 1]
    } else {
        &fields[..]
    };
    Ok((encode(fields), send_body))
}

#[cfg(test)]
mod tests {
    use super::super::qpack;
    use super::*;
    use crate::{
        Version,
        types::{MAX_HEADERS, MAX_RESPONSE_HEADER_BYTES},
    };
    use aeg_maia::net::quic::varint;

    fn fields(values: &[(&str, &str)]) -> Fields {
        values
            .iter()
            .map(|(k, v)| (k.as_bytes().to_vec().into(), v.as_bytes().to_vec()))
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
        request(fields, &HttpConfig::default(), false)
    }

    #[test]
    fn limits_extension_method_length() {
        let mut fields = head();
        fields
            .iter_mut()
            .find(|f| f.0.as_ref() == b":method")
            .unwrap()
            .1 = vec![b'M'; 33];
        assert_eq!(parse(fields), Err(501));
    }

    #[test]
    fn strict_authority_matching_and_large_trailer_declarations() {
        let mut fields = head();
        fields.extend(self::fields(&[("host", "example.test:8443")]));
        assert_eq!(parse(fields), Err(400));
        let names = (0..256).map(|n| format!("x-{n}")).collect::<Vec<_>>();
        let mut input = head();
        input.extend(self::fields(&[("trailer", &names.join(", "))]));
        let (request, _) = parse(input).unwrap();
        let mut actual: Fields = names
            .iter()
            .step_by(4)
            .map(|n| (n.as_bytes().to_vec().into(), vec![]))
            .collect();
        assert_eq!(trailers(actual.clone(), &request).unwrap().len(), 64);
        actual[62].0 = b"x-missing".into();
        assert_eq!(trailers(actual, &request), Err(400));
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
        input[3].0 = b"host".into();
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
        input.push((b"x".into(), vec![0xff]));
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
        assert_eq!(
            trailers(fields(&[("digest", "ok")]), &declared).unwrap()[0].value,
            "ok"
        );
        assert_eq!(trailers(fields(&[("extra", "ok")]), &declared), Err(400));
        assert_eq!(
            trailers(fields(&[("extra", "ok")]), &plain).unwrap()[0].name,
            "extra"
        );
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

    fn response(
        status: u16,
        headers: Vec<Header>,
        length: Option<u64>,
        head_only: bool,
        request_id: &str,
        max_field_section_size: u64,
    ) -> Result<(Vec<u8>, bool), ResponseError> {
        super::response(
            status,
            headers,
            fields::ResponseMode::Http {
                length,
                head_only,
                declaration: None,
            },
            request_id.into(),
            max_field_section_size,
            super::super::frame::headers,
        )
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
            .map(|(name, value)| Header {
                name: String::from_utf8(name.into_owned()).unwrap(),
                value: String::from_utf8(value).unwrap(),
            })
            .collect()
    }

    #[test]
    fn large_field_list_preserves_order_and_borrows_generated_id() {
        let id = String::from("request-identifier");
        for n in [3, 4, 16] {
            let headers = (0..n).map(|i| custom("X-Value", &i.to_string())).collect();
            let (encoded, send) = super::response(
                200,
                headers,
                fields::ResponseMode::Http {
                    declaration: None,
                    length: Some(u64::MAX),
                    head_only: false,
                },
                id.as_str().into(),
                u64::MAX,
                |fields| {
                    assert_eq!(fields.len(), n + 5);
                    assert_eq!(fields[0], (b":status".as_slice(), b"200".as_slice()));
                    for (i, (k, v)) in fields[1..=n].iter().enumerate() {
                        assert_eq!(*k, b"x-value");
                        assert_eq!(*v, i.to_string().as_bytes());
                    }
                    assert_eq!(fields[n + 1].0, b"date");
                    assert_eq!(fields[n + 2].0, b"content-type");
                    assert_eq!(fields[n + 3].0, b"content-length");
                    assert_eq!(fields[n + 3].1, u64::MAX.to_string().as_bytes());
                    assert_eq!(fields[n + 4].0, b"x-request-id");
                    assert!(std::ptr::eq(fields[n + 4].1, id.as_bytes()));
                    super::super::frame::headers(fields)
                },
            )
            .unwrap();
            assert!(send);
            assert_eq!(decode(&encoded).len(), n + 5);
        }
    }

    #[test]
    fn only_generated_content_type_uses_the_exact_qpack_static_value() {
        let literal = "text/plain; charset=utf-8";
        let compact = "text/plain;charset=utf-8";
        for (headers, expected) in [
            (vec![], compact),
            (vec![custom("Content-Type", literal)], literal),
        ] {
            let (head, _) = response(200, headers, Some(2), false, "id", u64::MAX).unwrap();
            let fields = decode(&head);
            let values: Vec<_> = fields
                .iter()
                .filter(|h| h.name == "content-type")
                .map(|h| h.value.as_str())
                .collect();
            assert_eq!(values, [expected]);
        }
        assert_eq!(
            qpack::encode(&[(b"content-type", compact.as_bytes())]),
            [0, 0, 0xf6]
        );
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
        // Even for an asynchronous response the peer's field limit is local
        // to this HTTP/3 connection and must not be blamed on the upstream.
        let limit = response(200, vec![], None, false, "id", 41).unwrap_err();
        assert_eq!(limit.status(true), 500);
    }

    #[test]
    fn peer_limit_can_omit_an_optional_trailer_announcement() {
        let encode = |limit| {
            super::response(
                200,
                vec![],
                fields::ResponseMode::Http {
                    length: None,
                    head_only: false,
                    declaration: Some("x-result".into()),
                },
                "request".into(),
                limit,
                |fields| {
                    (
                        section_size(fields),
                        fields.iter().any(|(k, _)| *k == b"trailer"),
                    )
                },
            )
        };
        let ((size, declared), body) = encode(u64::MAX).unwrap();
        assert!(declared && body);
        let mandatory = size - (32 + "trailer".len() + "x-result".len()) as u64;
        assert_eq!(encode(mandatory).unwrap(), ((mandatory, false), true));
        assert!(matches!(
            encode(mandatory - 1),
            Err(ResponseError::PeerLimit)
        ));
    }
}
