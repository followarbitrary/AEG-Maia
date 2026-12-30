//! Map HPACK field errors to HTTP/2 stream errors or HTTP statuses.
use crate::fields::{self, Field, Protocol};
use crate::{HttpConfig, Request};

/// Internal sentinel for RST_STREAM(PROTOCOL_ERROR), never an HTTP status.
pub(super) const PROTOCOL_ERROR: u16 = 0;

fn failure(error: fields::Error) -> u16 {
    match error {
        fields::Error::Malformed => PROTOCOL_ERROR,
        fields::Error::Status(status) => status,
    }
}

pub(super) fn request(
    fields: Vec<Field>,
    tls: bool,
    config: &HttpConfig,
    advertised_connect: bool,
) -> Result<(Request, Option<usize>), u16> {
    fields::request(fields, Protocol::H2 { tls }, config, advertised_connect).map_err(failure)
}

pub(super) fn trailers(
    fields: Vec<Field>,
    request: &Request,
    config: &HttpConfig,
) -> Result<Vec<crate::Header>, u16> {
    fields::trailers(fields, request, config.max_header_bytes).map_err(failure)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Header, Version, types::MAX_HEADERS};

    fn request(
        fields: Vec<Field>,
        tls: bool,
        config: &HttpConfig,
    ) -> Result<(Request, Option<usize>), u16> {
        super::request(fields, tls, config, false)
    }

    fn response(
        status: u16,
        headers: &[Header],
        length: Option<u64>,
        id: &str,
    ) -> Result<Vec<Header>, u16> {
        fields::response(
            status,
            headers.to_vec(),
            fields::ResponseMode::Http {
                declaration: None,
                length,
                head_only: false,
            },
            id.into(),
        )
        .map(|(fields, _)| {
            fields
                .iter()
                .map(|(name, value)| Header {
                    name: name.into(),
                    value: value.into(),
                })
                .collect()
        })
    }

    const HEAD: [(&str, &str); 4] = [
        (":method", "POST"),
        (":scheme", "https"),
        (":authority", "Example.test:8443"),
        (":path", "/a%20b?q=1"),
    ];

    fn raw(fields: &[(&str, &str)]) -> Vec<Field> {
        fields
            .iter()
            .map(|&(k, v)| (k.as_bytes().to_vec().into(), v.as_bytes().to_vec()))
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
    fn forbids_upgrade_metadata_in_trailer_declarations() {
        assert_eq!(decode(&[("trailer", "HTTP2-Settings")]), Err(400));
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
        misplaced.insert(2, (b"cookie".into(), b"a=b".to_vec()));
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
        fields.push((b":path".into(), b"/".to_vec()));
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
        fields.push((vec![0xff].into(), vec![]));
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
        fields.push((b"x-test".into(), vec![0xff]));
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
            assert_eq!(
                trailers(raw(&[(field, "1")]), &req, &config).map(|_| ()),
                expected
            );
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
            .map(|name| (name.to_ascii_lowercase().into_bytes().into(), vec![b'1']))
            .collect::<Vec<_>>();
        assert_eq!(
            trailers(all.clone(), &request, &config).unwrap().len(),
            MAX_HEADERS
        );
        all[0].0 = b"x-0".into();
        assert_eq!(
            trailers(all.clone(), &request, &config).unwrap().len(),
            MAX_HEADERS
        );
        all[0].0 = b"x-missing".into();
        assert_eq!(trailers(all, &request, &config), Err(400));
        assert_eq!(trailers(vec![], &request, &config), Ok(vec![]));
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
