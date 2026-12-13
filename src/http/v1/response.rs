//! HTTP/1 response encoding with authoritative framing and bounded output.

use std::time::{SystemTime, UNIX_EPOCH};

use crate::http::types::{
    Header, MAX_RESPONSE_BODY_BYTES, Response, Version, is_token, valid_header_value,
};

const MAX_HEADER_BYTES: usize = 16 * 1024;
const MAX_HEADERS: usize = 64;

/// Encode a final response. Caller headers cannot override transport framing.
/// HEAD preserves the representation's byte length without emitting its body.
pub fn encode_response(
    response: &Response,
    version: Version,
    head: bool,
    close: bool,
) -> Result<Vec<u8>, String> {
    if !(200..=599).contains(&response.status) {
        return Err("response status must be a final status between 200 and 599".into());
    }
    if response.body.len() > MAX_RESPONSE_BODY_BYTES {
        return Err("response body exceeds 64 KiB".into());
    }
    if response.status == 205 && !response.body.is_empty() {
        return Err("205 responses must have an empty body".into());
    }
    if response.headers.len() > MAX_HEADERS {
        return Err("too many response headers".into());
    }
    let protocol = match version {
        Version::Http10 => "HTTP/1.0",
        Version::Http11 => "HTTP/1.1",
    };
    let mut output = format!(
        "{protocol} {} {}\r\n",
        response.status,
        reason(response.status)
    )
    .into_bytes();
    let mut count = 0;
    let mut content_type = false;
    let mut date = false;
    for Header { name, value } in &response.headers {
        if !is_token(name) || !valid_header_value(value) {
            return Err("invalid response header".into());
        }
        if [
            "content-length",
            "transfer-encoding",
            "connection",
            "upgrade",
            "keep-alive",
            "proxy-connection",
            "trailer",
            "te",
        ]
        .iter()
        .any(|forbidden| name.eq_ignore_ascii_case(forbidden))
        {
            return Err("response framing headers are managed by HTTP/1".into());
        }
        content_type |= name.eq_ignore_ascii_case("content-type");
        date |= name.eq_ignore_ascii_case("date");
        append_header(&mut output, &mut count, name, value)?;
    }
    if !date {
        let seconds = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        append_header(&mut output, &mut count, "Date", &http_date(seconds))?;
    }
    if !content_type {
        append_header(
            &mut output,
            &mut count,
            "Content-Type",
            "text/plain; charset=utf-8",
        )?;
    }
    let no_body = response.status == 204 || response.status == 304;
    if !no_body {
        append_header(
            &mut output,
            &mut count,
            "Content-Length",
            &response.body.len().to_string(),
        )?;
    }
    if close {
        append_header(&mut output, &mut count, "Connection", "close")?;
    } else if version == Version::Http10 {
        append_header(&mut output, &mut count, "Connection", "keep-alive")?;
    }
    if output.len() + 2 > MAX_HEADER_BYTES {
        return Err("response headers exceed 16 KiB".into());
    }
    output.extend_from_slice(b"\r\n");
    if !head && !no_body {
        output.extend_from_slice(&response.body);
    }
    Ok(output)
}

fn append_header(
    output: &mut Vec<u8>,
    count: &mut usize,
    name: &str,
    value: &str,
) -> Result<(), String> {
    // Include the final empty line and count generated fields against limits.
    let length = name
        .len()
        .checked_add(value.len())
        .and_then(|n| n.checked_add(4))
        .and_then(|n| n.checked_add(output.len()))
        .and_then(|n| n.checked_add(2));
    if *count >= MAX_HEADERS || length.is_none_or(|n| n > MAX_HEADER_BYTES) {
        return Err("response headers exceed limits".into());
    }
    output.extend_from_slice(name.as_bytes());
    output.extend_from_slice(b": ");
    output.extend_from_slice(value.as_bytes());
    output.extend_from_slice(b"\r\n");
    *count += 1;
    Ok(())
}

// Gregorian civil date conversion: no libc/local timezone, locks, or I/O.
fn http_date(seconds: u64) -> String {
    let seconds = seconds.min(253_402_300_799); // Last second of year 9999.
    let days = (seconds / 86_400) as i64;
    let z = days + 719_468;
    let era = z / 146_097;
    let day_of_era = z - era * 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let mut year = year_of_era + era * 400;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_prime = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_prime + 2) / 5 + 1;
    let month = month_prime + if month_prime < 10 { 3 } else { -9 };
    year += i64::from(month <= 2);
    let weekdays = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
    let months = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    let hour = (seconds % 86_400) / 3600;
    let minute = (seconds % 3600) / 60;
    let second = seconds % 60;
    format!(
        "{}, {day:02} {} {year:04} {hour:02}:{minute:02}:{second:02} GMT",
        weekdays[((days + 4) % 7) as usize],
        months[(month - 1) as usize]
    )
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

    fn response(status: u16, body: &[u8]) -> Response {
        Response {
            status,
            headers: Vec::new(),
            body: body.to_vec(),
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
        for status in [200, 299, 400, 599] {
            assert!(encode_response(&response(status, b""), Version::Http11, false, true).is_ok());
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
        r.body.push(b'x');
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
        r.body = vec![b'x'; MAX_RESPONSE_BODY_BYTES];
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
