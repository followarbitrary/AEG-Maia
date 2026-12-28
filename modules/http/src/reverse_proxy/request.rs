//! Encode HTTP/1.1 heads or HTTP/2 and HTTP/3 fields after common validation.

use crate::byteclass::{Class, all};
use crate::types::{
    AuthorityRef, Header, MAX_HEADERS, Request, Version, is_token, parse_authority_ref,
    valid_header_value,
};
use std::io::Write;
use std::net::IpAddr;

pub(super) const MAX_HEAD_BYTES: usize = 64 * 1024;

/// Direction-independent hop fields. Each direction also drops all fields
/// nominated by its own Connection options.
pub(super) fn hop_by_hop(name: &str) -> bool {
    [
        "connection",
        "proxy-connection",
        "keep-alive",
        "proxy-authentication-info",
        "proxy-authenticate",
        "proxy-authorization",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
        "http2-settings",
    ]
    .iter()
    .any(|field| name.eq_ignore_ascii_case(field))
}

fn replaced(name: &str, websocket: bool) -> bool {
    // Some upstream servers map hyphens and underscores to the same variable.
    let alias;
    let name = if name.contains('_') {
        alias = name.replace('_', "-");
        if websocket && crate::websocket::handshake::websocket_field(&alias) {
            return true;
        }
        &alias
    } else {
        name
    };
    hop_by_hop(name)
        || (websocket
            && (name.eq_ignore_ascii_case("sec-websocket-extensions")
                || name.eq_ignore_ascii_case("sec-websocket-accept")))
        || name
            .get(..12)
            .is_some_and(|s| s.eq_ignore_ascii_case("x-forwarded-"))
        || [
            "host",
            "content-length",
            "expect",
            "proxy",
            "forwarded",
            "x-forwarded",
            "x-real-ip",
            "x-request-id",
            "x-client-ip",
            "client-ip",
            "true-client-ip",
            "cf-connecting-ip",
            "x-original-url",
            "x-rewrite-url",
        ]
        .iter()
        .any(|field| name.eq_ignore_ascii_case(field))
}

fn grpc(request: &Request) -> bool {
    request.method == "POST"
        && request
            .header("content-type")
            .is_some_and(crate::types::grpc_type)
}

pub(super) fn filter_trailers(fields: &mut Vec<Header>) -> Result<(), u16> {
    if fields.len() > MAX_HEADERS {
        return Err(431);
    }
    let mut remaining = MAX_HEAD_BYTES;
    for Header { name, value } in &mut *fields {
        remaining = remaining
            .checked_sub(32 + name.len() + value.len())
            .ok_or(431u16)?;
        if !is_token(name)
            || crate::types::forbidden_trailer(name)
            || !crate::types::valid_h2_h3_field(name, value)
        {
            return Err(400);
        }
        name.make_ascii_lowercase();
    }
    fields.retain(|h| !replaced(&h.name, false));
    Ok(())
}

fn connection_options(
    value: &str,
    headers: &[Header],
    omit: &mut [bool; MAX_HEADERS],
    websocket: bool,
) -> Result<bool, u16> {
    let mut te = false;
    for option in value.split(',').map(|v| v.trim_matches([' ', '\t'])) {
        if !is_token(option)
            || option.eq_ignore_ascii_case("host")
            || option.eq_ignore_ascii_case("content-length")
            || option.eq_ignore_ascii_case("transfer-encoding")
            || (websocket
                && (option.eq_ignore_ascii_case("close")
                    || option.eq_ignore_ascii_case("origin")
                    || crate::websocket::handshake::websocket_field(option)))
        {
            return Err(400);
        }
        if !websocket && option.eq_ignore_ascii_case("upgrade") {
            return Err(501);
        }
        te |= option.eq_ignore_ascii_case("te");
        // Keep one bit of state per input header, even for long option lists.
        for (field, drop) in headers.iter().zip(omit.iter_mut()) {
            *drop |= field.name.eq_ignore_ascii_case(option);
        }
    }
    Ok(te)
}

// Carry the exact validated length into the relay, even for a request
// supplied by a custom handler. The input length and
// the upstream transfer coding are independent when bridging H2/H3.
pub(super) struct EncodedHead {
    pub(super) bytes: Vec<u8>,
    pub(super) remaining: Option<usize>,
    pub(super) chunked: bool,
    pub(super) host_offset: usize,
}

pub(super) struct PreparedHead<'a> {
    request: &'a Request,
    bytes: usize,
    host: Option<(&'a str, AuthorityRef<'a>)>,
    length: Option<usize>,
    chunked: bool,
    streaming: bool,
    websocket: bool,
    te_trailers: bool,
    connection_te: bool,
    pub(super) private: bool,
    omit: [bool; MAX_HEADERS],
}

// Reject invalid forwarding directives before consuming a shared turn.
pub(super) fn prepare(request: &Request, streaming: bool) -> Result<PreparedHead<'_>, u16> {
    prepare_head(request, streaming, false)
}

/// The HTTP/1 driver validated the handshake. Keep its original challenge
/// and offers, rebuilding hop-by-hop fields for a fresh upstream connection.
pub(super) fn prepare_websocket(request: &Request) -> Result<PreparedHead<'_>, u16> {
    if request.version != Version::Http11 || request.method != "GET" || !request.body.is_empty() {
        return Err(400);
    }
    prepare_head(request, false, true)
}

pub(super) fn prepare_extended(request: &Request) -> Result<PreparedHead<'_>, u16> {
    if request.version == Version::Http11 {
        return prepare_websocket(request);
    }
    if !request.version.is_multiplexed() || request.method != "CONNECT" || !request.body.is_empty()
    {
        return Err(400);
    }
    prepare_head(request, false, true)
}

fn prepare_head(
    request: &Request,
    streaming: bool,
    websocket: bool,
) -> Result<PreparedHead<'_>, u16> {
    if request.headers.len() > MAX_HEADERS {
        return Err(431);
    }
    let mut bytes = request.method.len().saturating_add(request.uri.len());
    for header in &request.headers {
        bytes = bytes
            .saturating_add(header.name.len())
            .saturating_add(header.value.len());
    }
    if bytes > MAX_HEAD_BYTES {
        return Err(431);
    }
    if !websocket && request.method.eq_ignore_ascii_case("CONNECT") {
        return Err(501);
    }
    if !is_token(&request.method)
        || !(request.uri.starts_with('/') || (request.method == "OPTIONS" && request.uri == "*"))
        || !all(request.uri.as_bytes(), Class::Uri)
    {
        return Err(400);
    }

    let mut omit = [false; MAX_HEADERS];
    let mut host = None;
    let mut length = None;
    let mut chunked = false;
    let mut te_trailers = false;
    let mut connection_te = false;
    let mut private = false;
    for (header, Header { name, value }) in request.headers.iter().enumerate() {
        // Exact matches are already valid field names. Validate values even
        // for custom requests and omit both fields from every wire encoder.
        if name.eq_ignore_ascii_case("host") {
            if host.is_some() {
                return Err(400);
            }
            omit[header] = true;
            host = Some((
                value.as_str(),
                parse_authority_ref(value).map_err(|_| 400u16)?,
            ));
            continue;
        }
        if !valid_header_value(value) {
            return Err(400);
        }
        if name.eq_ignore_ascii_case("x-forwarded-for") {
            omit[header] = true;
            continue;
        }
        if !is_token(name) {
            return Err(400);
        }
        if name.eq_ignore_ascii_case("connection") {
            connection_te |= connection_options(value, &request.headers, &mut omit, websocket)?;
        } else if !websocket && name.eq_ignore_ascii_case("upgrade") {
            return Err(501);
        } else if name.eq_ignore_ascii_case("content-length") {
            if length.is_some() || !value.bytes().all(|b| b.is_ascii_digit()) {
                return Err(400);
            }
            length = Some(value.parse::<usize>().map_err(|_| 400u16)?);
        } else if name.eq_ignore_ascii_case("transfer-encoding") {
            if chunked
                || request.version != Version::Http11
                || !value.eq_ignore_ascii_case("chunked")
            {
                return Err(400);
            }
            chunked = true;
        } else if name.eq_ignore_ascii_case("te") {
            te_trailers |= value
                .split(',')
                .any(|v| v.trim_matches([' ', '\t']).eq_ignore_ascii_case("trailers"));
        } else if name.eq_ignore_ascii_case("authorization") {
            // Connection-bound authentication must never cross clients in the pool.
            private |= value.split_ascii_whitespace().next().is_some_and(|scheme| {
                scheme.eq_ignore_ascii_case("NTLM") || scheme.eq_ignore_ascii_case("Negotiate")
            });
        }
    }
    if (request.version != Version::Http10 && host.is_none()) || (chunked && length.is_some()) {
        return Err(400);
    }
    if websocket && (chunked || length.is_some_and(|n| n != 0)) {
        return Err(400);
    }

    // HTTP/2 END_STREAM and HTTP/3 FIN delimit uploads even without a
    // declared length. An HTTP/1.1 origin needs explicit framing instead.
    if request.version.is_multiplexed() && length.is_none() {
        if streaming {
            chunked = true;
        } else if !request.body.is_empty() {
            length = Some(request.body.len());
        }
    }

    Ok(PreparedHead {
        request,
        bytes,
        host,
        length,
        chunked,
        streaming,
        websocket,
        te_trailers,
        connection_te,
        private,
        omit,
    })
}

// Append a canonical address to the already reserved HTTP/1 wire buffer.
// Never copy a client-supplied spelling or retain it for a later request.
fn append_forwarded_for(output: &mut Vec<u8>, ip: IpAddr) {
    output.extend_from_slice(b"X-Forwarded-For: ");
    match ip {
        IpAddr::V4(ip) => {
            for (i, n) in ip.octets().into_iter().enumerate() {
                if i != 0 {
                    output.push(b'.');
                }
                if n >= 100 {
                    output.push(b'0' + n / 100);
                }
                if n >= 10 {
                    output.push(b'0' + n / 10 % 10);
                }
                output.push(b'0' + n % 10);
            }
        }
        IpAddr::V6(ip) => write!(output, "{ip}").expect("write to Vec"),
    }
    output.extend_from_slice(b"\r\n");
}

impl PreparedHead<'_> {
    /// CGI maps hyphens to underscores. Skip ambiguous names and apply the
    /// same connection nominations and forwarding policy as the HTTP proxy.
    pub(super) fn cgi_headers(&self) -> impl Iterator<Item = &Header> {
        self.request
            .headers
            .iter()
            .zip(self.omit)
            .filter_map(|(h, skip)| {
                (!skip
                    && h.name
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'-')
                    && !replaced(&h.name, false))
                .then_some(h)
            })
    }

    pub(super) fn authority(&self) -> Option<(&str, &AuthorityRef<'_>)> {
        self.host.as_ref().map(|(raw, parsed)| (*raw, parsed))
    }

    pub(super) fn accepts_trailers(&self) -> bool {
        !self.websocket
            && (self.request.version.is_multiplexed()
                || (self.request.version == Version::Http11 && self.te_trailers))
    }

    pub(super) fn remaining(&self) -> Option<usize> {
        (!self.chunked).then_some(self.length.unwrap_or(0))
    }

    // Regenerate declarations after applying the same policy as actual
    // trailing fields. Some origin APIs expose only predeclared names.
    fn declaration(&self) -> Result<Option<String>, u16> {
        if !self.streaming || self.websocket {
            return Ok(None);
        }
        let mut names = String::new();
        for (h, skip) in self.request.headers.iter().zip(self.omit) {
            if skip || !h.name.eq_ignore_ascii_case("trailer") {
                continue;
            }
            for name in h.value.split(',').map(|s| s.trim_matches([' ', '\t'])) {
                if !is_token(name) || crate::types::forbidden_trailer(name) {
                    return Err(400);
                }
                if !replaced(name, false) {
                    if !names.is_empty() {
                        names.push_str(", ");
                    }
                    names.push_str(name);
                }
            }
        }
        Ok((!names.is_empty()).then_some(names))
    }

    /// Supply :authority when the backend is known, including on failover.
    /// Neither HTTP/1 upgrade fields nor a client challenge cross this hop.
    pub(super) fn fields(
        self,
        secure: bool,
        forwarded_hosts: Option<&crate::router::HostIndex>,
    ) -> Result<Vec<crate::fields::Field>, u16> {
        let request = self.request;
        let scheme = if secure { "https" } else { "http" };
        let mut fields: Vec<crate::fields::Field> = Vec::with_capacity(request.headers.len() + 6);
        if self.websocket {
            fields.push((b":method".into(), b"CONNECT".to_vec()));
            fields.push((b":protocol".into(), b"websocket".to_vec()));
        } else {
            fields.push((b":method".into(), request.method.as_bytes().to_vec()));
        }
        fields.push((b":scheme".into(), scheme.as_bytes().to_vec()));
        fields.push((b":path".into(), request.uri.as_bytes().to_vec()));
        if !self.websocket && (self.te_trailers || grpc(request)) {
            fields.push((b"te".into(), b"trailers".to_vec()));
        }
        if let Some(declared) = self.declaration()? {
            fields.push((b"trailer".into(), declared.into_bytes()));
        }
        if let Some(length) = self.length.filter(|_| !self.websocket) {
            fields.push((b"content-length".into(), length.to_string().into_bytes()));
        }
        if let Some(ip) = request.client_ip {
            fields.push((b"x-forwarded-for".into(), ip.to_string().into_bytes()));
        }
        let proto = if request.tls.is_some() {
            "https"
        } else {
            "http"
        };
        fields.push((b"x-forwarded-proto".into(), proto.as_bytes().to_vec()));
        if let Some((host, _)) = self
            .host
            .filter(|(_, parsed)| forwarded_hosts.is_some_and(|hosts| hosts.matches(parsed)))
        {
            fields.push((b"x-forwarded-host".into(), host.as_bytes().to_vec()));
        }
        for (Header { name, value }, skip) in request.headers.iter().zip(self.omit) {
            if skip
                || replaced(name, self.websocket)
                || (self.websocket && name.eq_ignore_ascii_case("sec-websocket-key"))
            {
                continue;
            }
            if !crate::types::valid_h2_h3_field(name, value) {
                return Err(400);
            }
            fields.push((
                name.to_ascii_lowercase().into_bytes().into(),
                value.as_bytes().to_vec(),
            ));
        }
        Ok(fields)
    }

    pub(super) fn encode(
        self,
        authority: &str,
        forwarded_hosts: Option<&crate::router::HostIndex>,
    ) -> Result<EncodedHead, u16> {
        let remaining = self.remaining();
        let declaration = self.declaration()?;
        let Self {
            request,
            bytes,
            host,
            length,
            chunked,
            streaming,
            websocket,
            te_trailers,
            connection_te,
            omit,
            ..
        } = self;
        let chunked = chunked || (streaming && request.version.is_multiplexed());
        // Reserve space for generated headers, the request line and separators.
        // Only normalized origin-form (or OPTIONS *) goes on the upstream wire.
        let mut output = crate::wire::take(
            &crate::wire::REQUEST,
            bytes + 256 + request.headers.len() * 4,
        );
        output.extend_from_slice(request.method.as_bytes());
        output.push(b' ');
        output.extend_from_slice(request.uri.as_bytes());
        output.extend_from_slice(b" HTTP/1.1\r\nHost: ");
        let host_offset = output.len();
        output.extend_from_slice(authority.as_bytes());
        if websocket {
            output.extend_from_slice(b"\r\nConnection: Upgrade\r\nUpgrade: websocket\r\n");
        } else {
            if te_trailers && (request.version.is_multiplexed() || connection_te) {
                output.extend_from_slice(b"\r\nConnection: keep-alive, TE\r\nTE: trailers\r\n");
            } else {
                output.extend_from_slice(b"\r\nConnection: keep-alive\r\n");
            }
            // Even a length-delimited H2/H3 upload can end in an
            // undeclared field section. Preserve its length check locally.
            if chunked {
                output.extend_from_slice(b"Transfer-Encoding: chunked\r\n");
                if let Some(names) = declaration {
                    write!(output, "Trailer: {names}\r\n").expect("write to Vec");
                }
            } else if let Some(length) = length {
                write!(output, "Content-Length: {length}\r\n").expect("write to Vec");
            }
        }
        if let Some(ip) = request.client_ip {
            append_forwarded_for(&mut output, ip);
        }
        output.extend_from_slice(if request.tls.is_some() {
            b"X-Forwarded-Proto: https\r\n"
        } else {
            b"X-Forwarded-Proto: http\r\n"
        });
        if let Some((host, _)) =
            host.filter(|(_, parsed)| forwarded_hosts.is_some_and(|hosts| hosts.matches(parsed)))
        {
            write!(output, "X-Forwarded-Host: {host}\r\n").expect("write to Vec");
        }
        for (Header { name, value }, skip) in request.headers.iter().zip(omit) {
            if !skip && !replaced(name, websocket) {
                output.extend_from_slice(name.as_bytes());
                output.extend_from_slice(b": ");
                output.extend_from_slice(value.as_bytes());
                output.extend_from_slice(b"\r\n");
            }
        }
        output.extend_from_slice(b"\r\n");
        if output.len() > MAX_HEAD_BYTES {
            return Err(431);
        }
        Ok(EncodedHead {
            bytes: output,
            remaining,
            chunked,
            host_offset,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{hop_by_hop, prepare, prepare_websocket};
    use crate::v1::parser::{ParseLimits, parse_request};
    use crate::websocket::handshake::tests::{handshake, header};
    use crate::{Header, Request, Version};
    use aeg_maia::net::TlsHandshakeInfo;
    use std::sync::Arc;

    fn parsed(wire: &str) -> Request {
        parse_request(
            wire.as_bytes(),
            ParseLimits {
                max_header_bytes: 65536,
                max_body_bytes: 1024,
            },
        )
        .unwrap()
        .unwrap()
        .request
    }

    fn head(request: &Request) -> Result<String, u16> {
        let address = "[2001:db8::a]:8080";
        let hosts = crate::router::forwarded_hosts(&crate::HttpConfig {
            allowed_hosts: vec!["public.test:80".into()],
            ..Default::default()
        });
        prepare(request, false)?
            .encode(address, Some(&hosts))
            .map(|head| String::from_utf8(head.bytes).unwrap())
    }

    #[test]
    fn forwarded_for_uses_only_the_current_effective_ip() {
        let mut request = parsed(concat!(
            "GET / HTTP/1.1\r\nhOsT: a\r\nX-fOrWaRdEd-FoR: forged\r\n",
            "X-Forwarded-For: second\r\nX_Forwarded_For: alias\r\n\r\n"
        ));
        for ip in (0..=255u8)
            .map(|n| std::net::IpAddr::from([n, 255 - n, n, 255 - n]))
            .chain(["::1", "::ffff:192.0.2.1"].map(|s| s.parse().unwrap()))
        {
            request.client_ip = Some(ip);
            let wire = head(&request).unwrap();
            assert!(wire.contains(&format!("\r\nX-Forwarded-For: {ip}\r\n")));
            assert_eq!(
                wire.to_ascii_lowercase()
                    .matches("x-forwarded-for:")
                    .count(),
                1
            );
            assert!(!wire.contains("alias"));
        }
        // The same prepared head can target an HTTP/2 or HTTP/3 origin.
        request.client_ip = Some("192.0.2.8".parse().unwrap());
        let fields = prepare(&request, false)
            .unwrap()
            .fields(false, None)
            .unwrap();
        let forwarded: Vec<_> = fields
            .iter()
            .filter(|(name, _)| name.as_ref() == b"x-forwarded-for")
            .map(|(_, value)| value.as_slice())
            .collect();
        assert_eq!(forwarded, [b"192.0.2.8"]);
        assert!(!fields.iter().any(|(_, value)| value == b"alias"));
        request.client_ip = None;
        assert!(
            !head(&request)
                .unwrap()
                .to_ascii_lowercase()
                .contains("forwarded-for")
        );
        request.headers[1].value = "bad\r\nfield: injected".into();
        assert_eq!(head(&request), Err(400));
        request.headers[1].value = "a".repeat(super::MAX_HEAD_BYTES);
        assert_eq!(head(&request), Err(431));
        let mut invalid_host = parsed("GET / HTTP/1.1\r\nHost: a\r\n\r\n");
        invalid_host.headers[0].value = "a\r\nfield: injected".into();
        assert_eq!(head(&invalid_host), Err(400));
    }

    #[test]
    fn rebuilds_authority_framing_and_forwarding_preserving_end_to_end_fields() {
        let mut request = parsed(concat!(
            "POST http://Public.test:80/%61pi?foo=%23 HTTP/1.1\r\nHost: ignored\r\n",
            "Cookie: a=1\r\nContent-Length: 003\r\nExpect: 100-continue\r\n",
            "Connection: x-first, KEEP-Alive\r\nX-First: internal\r\n",
            "X-Second: internal\r\nconnection: X-SECOND\r\nCookie: b=2\r\n",
            "Proxy-Connection: keep-alive\r\nKeep-Alive: timeout=5\r\nTE: trailers\r\n",
            "Proxy-Authorization: stripped\r\nAuthorization: Bearer ok\r\n",
            "Forwarded: for=forged\r\nX-Forwarded-For: forged\r\nx-Forwarded-Port: 1\r\n",
            "X-Forwarded-Host: forged\r\nX-Forwarded-Proto: forged\r\n",
            "X-Real-IP: forged\r\nx-reQuest-Id: forged\r\n\r\nabc",
        ));
        request.client_ip = Some("2001:db8::1".parse().unwrap());
        request.tls = Some(Arc::new(TlsHandshakeInfo {
            client_cert_sha256: None,
            server_name: None,
            negotiated_alpn: None,
            protocol_version: Some(0x0304),
            cipher_suite: None,
            resumed: false,
            client_hello: None,
        }));
        let encoded = head(&request).unwrap();
        assert!(encoded.starts_with("POST /%61pi?foo=%23 HTTP/1.1\r\n"));
        assert!(encoded.ends_with("\r\n\r\n"));
        let upstream = parsed(&(encoded + "abc"));
        assert_eq!(upstream.body, b"abc");
        assert_eq!(upstream.headers.len(), 9);
        assert_eq!(upstream.host(), Some("[2001:db8::a]:8080"));
        assert_eq!(upstream.header("connection"), Some("keep-alive"));
        assert_eq!(upstream.header("content-length"), Some("3"));
        assert_eq!(upstream.header("x-forwarded-for"), Some("2001:db8::1"));
        assert_eq!(upstream.header("x-forwarded-host"), Some("Public.test:80"));
        assert_eq!(upstream.header("x-forwarded-proto"), Some("https"));
        assert_eq!(upstream.header("authorization"), Some("Bearer ok"));
        assert_eq!(
            upstream
                .headers
                .iter()
                .filter(|h| h.name == "Cookie")
                .map(|h| h.value.as_str())
                .collect::<Vec<_>>(),
            ["a=1", "b=2"]
        );
    }

    #[test]
    fn websocket_preserves_client_challenge_and_rebuilds_forwarding_once() {
        let mut request = handshake().request;
        request.uri = "/room?x=%23".into();
        request.client_ip = Some("192.0.2.1".parse().unwrap());
        request.headers.extend([
            header("Content-Length", "0"),
            header("Origin", "https://example.test"),
            header("Sec-WebSocket-Protocol", "chat, other"),
            header("Sec-WebSocket-Protocol", "v2"),
            header("Sec-WebSocket-Extensions", "permessage-deflate"),
            header("Sec_WebSocket_Key", "bad"),
            header("Sec-WebSocket-Accept", "bad"),
            header("Cookie", "session=value"),
            header("Authorization", "Bearer token"),
            header("Connection", "x-private"),
            header("X-Private", "bad"),
            header("X-Forwarded-For", "bad"),
            header("X-Request-Id", "bad"),
        ]);
        let hosts = crate::router::forwarded_hosts(&crate::HttpConfig {
            allowed_hosts: vec!["example.test".into()],
            ..Default::default()
        });
        let encoded = prepare_websocket(&request)
            .unwrap()
            .encode("ws.local:80", Some(&hosts))
            .unwrap();
        assert_eq!(encoded.remaining, Some(0));
        assert!(encoded.bytes[encoded.host_offset..].starts_with(b"ws.local:80\r\n"));
        assert_eq!(
            String::from_utf8(encoded.bytes).unwrap(),
            concat!(
                "GET /room?x=%23 HTTP/1.1\r\nHost: ws.local:80\r\n",
                "Connection: Upgrade\r\nUpgrade: websocket\r\n",
                "X-Forwarded-For: 192.0.2.1\r\nX-Forwarded-Proto: http\r\nX-Forwarded-Host: example.test\r\n",
                "Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n",
                "Origin: https://example.test\r\nSec-WebSocket-Protocol: chat, other\r\n",
                "Sec-WebSocket-Protocol: v2\r\nCookie: session=value\r\nAuthorization: Bearer token\r\n\r\n",
            )
        );
        assert!(matches!(prepare(&request, false), Err(501)));
    }

    #[test]
    fn websocket_cannot_suppress_handshake_fields_or_forward_a_body() {
        for name in [
            "Host",
            "Origin",
            "Sec-WebSocket-Key",
            "sec-WebSocket-protocol",
            "Sec-WebSocket-Version",
            "close",
        ] {
            let mut request = handshake().request;
            request.headers.push(header("Connection", name));
            assert!(matches!(prepare_websocket(&request), Err(400)), "{name}");
        }
        for field in [
            header("Content-Length", "1"),
            header("Transfer-Encoding", "chunked"),
        ] {
            let mut request = handshake().request;
            request.headers.push(field);
            assert!(matches!(prepare_websocket(&request), Err(400)));
        }
    }

    #[test]
    fn buffered_chunked_body_does_not_advertise_discarded_trailers() {
        let request = parsed(concat!(
            "PUT /upload HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: CHUNKED\r\n",
            "Trailer: Checksum\r\n\r\n1\r\na\r\n0\r\nChecksum: 1\r\n\r\n",
        ));
        let encoded = head(&request).unwrap();
        let upstream = parsed(&(encoded + "1\r\na\r\n0\r\n\r\n"));
        assert_eq!(upstream.header("transfer-encoding"), Some("chunked"));
        assert!(upstream.header("trailer").is_none());
        assert!(upstream.header("x-forwarded-for").is_none());
        assert_eq!(upstream.header("x-forwarded-proto"), Some("http"));
        assert_eq!(upstream.body, b"a");
    }

    #[test]
    fn http2_and_http3_streams_use_chunked_for_possible_trailers() {
        let encode = |request: &Request, streaming| {
            prepare(request, streaming)
                .unwrap()
                .encode("example.test", None)
                .unwrap()
        };
        for version in [Version::Http2, Version::Http3] {
            let mut request = parsed("GET / HTTP/1.1\r\nHost: a\r\n\r\n");
            request.version = version;
            let empty = encode(&request, false);
            assert_eq!(empty.remaining, Some(0));
            let empty = parsed(&String::from_utf8(empty.bytes).unwrap());
            assert!(empty.header("transfer-encoding").is_none());
            assert!(empty.header("content-length").is_none());

            request.method = "POST".into();
            let upload = encode(&request, true);
            assert_eq!(upload.remaining, None);
            let upstream =
                parsed(&(String::from_utf8(upload.bytes).unwrap() + "1\r\na\r\n0\r\n\r\n"));
            assert_eq!(upstream.header("transfer-encoding"), Some("chunked"));
            assert_eq!(upstream.body, b"a");

            request.body = b"abc".to_vec();
            let buffered = encode(&request, false);
            assert_eq!(buffered.remaining, Some(3));
            let upstream = parsed(&(String::from_utf8(buffered.bytes).unwrap() + "abc"));
            assert_eq!(upstream.header("content-length"), Some("3"));
            assert_eq!(upstream.body, request.body);

            request.body.clear();
            request.headers.push(Header {
                name: "content-length".into(),
                value: "42".into(),
            });
            let known = encode(&request, true);
            assert_eq!(known.remaining, Some(42));
            let known = String::from_utf8(known.bytes).unwrap();
            assert!(!known.contains("Content-Length:"));
            assert!(known.contains("Transfer-Encoding: chunked\r\n"));

            request.headers.pop();
            request.headers.push(Header {
                name: "transfer-encoding".into(),
                value: "chunked".into(),
            });
            assert_eq!(head(&request), Err(400));
            request.headers.clear();
            assert_eq!(head(&request), Err(400));
        }
    }

    #[test]
    fn hostless_http10_upgrades_to_http11_without_inventing_forwarded_host() {
        let request = parsed("GET / HTTP/1.0\r\n\r\n");
        let encoded = head(&request).unwrap();
        assert!(encoded.starts_with("GET / HTTP/1.1\r\n"));
        assert!(parsed(&encoded).header("x-forwarded-host").is_none());
        assert!(
            head(&parsed("OPTIONS * HTTP/1.1\r\nHost: a\r\n\r\n"))
                .unwrap()
                .starts_with("OPTIONS * HTTP/1.1\r\n")
        );
    }

    #[test]
    fn rejects_tunneling_and_unsafe_or_ambiguous_headers() {
        let plain = parsed("POST / HTTP/1.1\r\nHost: a\r\nContent-Length: 0\r\n\r\n");
        for (name, value, status) in [
            ("Connection", "keep-alive, Content-LENGTH", 400),
            ("Connection", "transfer-encoding", 400),
            ("Connection", "Host", 400),
            ("Connection", "bad token", 400),
            ("Connection", "Upgrade", 501),
            ("Upgrade", "websocket", 501),
            ("Host", "second", 400),
            ("Content-Length", "1", 400),
            ("Transfer-Encoding", "chunked", 400),
            ("Bad Name", "data", 400),
            ("User-Agent", "a\r\nX: injected", 400),
        ] {
            let mut request = plain.clone();
            request.headers.push(Header {
                name: name.into(),
                value: value.into(),
            });
            assert_eq!(head(&request), Err(status), "{name}: {value}");
        }
        let mut request = plain.clone();
        request.method = "CONNECT".into();
        assert_eq!(head(&request), Err(501));
        request.method = "GET / HTTP/1.0\r\n".into();
        assert_eq!(head(&request), Err(400));
        for path in ["*", "http://other/foo", "/x HTTP/1.0\r\n", "/#fragment"] {
            let mut request = plain.clone();
            request.uri = path.into();
            assert_eq!(head(&request), Err(400));
        }
        let mut request = plain;
        request.headers.push(Header {
            name: "X".into(),
            value: "a".repeat(65536),
        });
        assert_eq!(head(&request), Err(431));
    }

    #[test]
    fn standard_hop_fields_are_shared_with_the_response_decoder() {
        for name in [
            "CONNECTION",
            "Proxy-Connection",
            "Keep-AlivE",
            "Proxy-Authentication-Info",
            "Proxy-Authenticate",
            "Proxy-Authorization",
            "TE",
            "Trailer",
            "Transfer-Encoding",
            "Upgrade",
            "HTTP2-Settings",
        ] {
            assert!(hop_by_hop(name), "{name}");
        }
        for name in [
            "Content-Type",
            "Content-Length",
            "Authorization",
            "Set-Cookie",
        ] {
            assert!(!hop_by_hop(name), "{name}");
        }
    }
}

#[test]
fn grpc_proxy_regenerates_te_without_forwarding_other_transfer_codings() {
    let mut request = Request {
        method: "POST".into(),
        uri: "/test.Chat/Talk".into(),
        version: Version::Http2,
        peer_addr: None,
        client_ip: None,
        tls: None,
        body: Vec::new(),
        headers: [
            ("host", "downstream"),
            ("content-type", "application/grpc+proto"),
            ("grpc-timeout", "123m"),
            ("te", "Trailers"),
            ("te", "trailers"),
        ]
        .into_iter()
        .map(|(name, value)| Header {
            name: name.into(),
            value: value.into(),
        })
        .collect(),
    };
    let fields = prepare(&request, true)
        .unwrap()
        .fields(false, None)
        .unwrap();
    let values = |name: &[u8]| {
        fields
            .iter()
            .filter(|(key, _)| key.as_ref() == name)
            .map(|(_, value)| value.as_slice())
            .collect::<Vec<_>>()
    };
    assert_eq!(values(b"te"), [b"trailers"]);
    assert_eq!(values(b"grpc-timeout"), [b"123m"]);
    assert_eq!(values(b":path"), [b"/test.Chat/Talk"]);
    assert!(values(b"connection").is_empty());

    request.headers.retain(|h| h.name != "te");
    let fields = prepare(&request, true)
        .unwrap()
        .fields(false, None)
        .unwrap();
    assert!(fields.contains(&(b"te".into(), b"trailers".to_vec())));
}
