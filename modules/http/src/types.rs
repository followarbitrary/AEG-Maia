//! Transport-independent HTTP messages and strict authority validation.

use aeg_maia::net::TlsHandshakeInfo;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;

pub const MAX_RESPONSE_BODY_BYTES: usize = 64 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Version {
    Http10,
    Http11,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Header {
    pub name: String,
    pub value: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Request {
    /// TCP peer supplied by the transport, absent for standalone parsed messages.
    pub peer_addr: Option<SocketAddr>,
    /// Effective client used for admission, including trusted proxy resolution.
    pub client_ip: Option<IpAddr>,
    /// Immutable, connection-scoped handshake snapshot; absent on plaintext HTTP.
    pub tls: Option<Arc<TlsHandshakeInfo>>,
    pub method: String,
    pub uri: String,
    pub version: Version,
    pub headers: Vec<Header>,
    pub body: Vec<u8>,
}

impl Request {
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|header| header.name.eq_ignore_ascii_case(name))
            .map(|header| header.value.as_str())
    }

    pub fn host(&self) -> Option<&str> {
        self.header("host")
    }

    /// The origin-form path, preserving its encoding but excluding the query.
    pub fn path(&self) -> &str {
        self.uri
            .split_once('?')
            .map_or(self.uri.as_str(), |(path, _)| path)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Response {
    pub status: u16,
    pub headers: Vec<Header>,
    /// Immutable representation shared by static routes. HEAD uses only its length.
    pub body: Arc<[u8]>,
}

pub trait Handler: Send + Sync {
    fn handle(&self, request: &Request) -> Response;
}

/// RFC HTTP token: nonempty ASCII tchar sequence.
pub fn is_token(value: &str) -> bool {
    !value.is_empty() && crate::byteclass::all(value.as_bytes(), crate::byteclass::Class::Token)
}

/// Empty and UTF-8 values are permitted, as is horizontal tab (HTTP field OWS).
pub fn valid_header_value(value: &str) -> bool {
    crate::byteclass::all(value.as_bytes(), crate::byteclass::Class::HeaderValue)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Authority {
    /// Lowercase DNS name (without a trailing dot), or canonical unbracketed IP.
    pub host: String,
    pub port: Option<u16>,
}

/// Parse an ASCII Host authority without DNS resolution or any other I/O.
/// IPv6 literals must be bracketed, and explicitly supplied ports are nonzero.
pub fn parse_authority(value: &str) -> Result<Authority, String> {
    if value.is_empty()
        || !value.is_ascii()
        || value
            .bytes()
            .any(|byte| byte.is_ascii_whitespace() || byte.is_ascii_control())
        || value
            .bytes()
            .any(|byte| matches!(byte, b'/' | b'\\' | b'@' | b',' | b'?' | b'#'))
    {
        return Err("invalid HTTP authority".into());
    }
    fn port(value: &str) -> Result<u16, String> {
        if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err("authority port must be a nonzero decimal u16".into());
        }
        value
            .parse::<u16>()
            .ok()
            .filter(|port| *port != 0)
            .ok_or_else(|| "authority port must be between 1 and 65535".into())
    }
    if let Some(literal) = value.strip_prefix('[') {
        let (host, suffix) = literal
            .split_once(']')
            .ok_or_else(|| "IPv6 authority is missing closing bracket".to_string())?;
        let host = host
            .parse::<Ipv6Addr>()
            .map_err(|_| "invalid IPv6 authority".to_string())?
            .to_string();
        let port = if suffix.is_empty() {
            None
        } else {
            Some(port(suffix.strip_prefix(':').ok_or_else(|| {
                "invalid IPv6 authority suffix".to_string()
            })?)?)
        };
        return Ok(Authority { host, port });
    }
    let (host, port) = match value.split_once(':') {
        Some((host, suffix)) => (host, Some(port(suffix)?)),
        None => (value, None),
    };
    let host = host.strip_suffix('.').unwrap_or(host);
    if host.is_empty() || host.len() > 253 {
        return Err("authority host must contain 1 to 253 ASCII characters".into());
    }
    if let Ok(ip) = host.parse::<Ipv4Addr>() {
        return Ok(Authority {
            host: ip.to_string(),
            port,
        });
    }
    // Do not interpret malformed dotted numeric IP literals as DNS names.
    if host.contains('.')
        && host
            .bytes()
            .all(|byte| byte.is_ascii_digit() || byte == b'.')
    {
        return Err("invalid IPv4 authority".into());
    }
    for label in host.split('.') {
        if label.is_empty()
            || label.len() > 63
            || label.starts_with('-')
            || label.ends_with('-')
            || !label
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
        {
            return Err("invalid DNS authority label".into());
        }
    }
    Ok(Authority {
        host: host.to_ascii_lowercase(),
        port,
    })
}

/// Request facts captured by the transport, not inferred or fabricated by logging.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccessLog {
    /// Original socket address, including for failures before HTTP headers validate.
    pub peer_addr: Option<SocketAddr>,
    /// Effective IP for this request, falling back to the TCP peer before a valid head.
    pub client_ip: Option<IpAddr>,
    pub tls: Option<Arc<TlsHandshakeInfo>>,
    pub http_host: Option<String>,
    pub request_id: String,
    pub uri: Option<String>,
    pub request_url: Option<String>,
    pub method: Option<String>,
    pub status: u16,
}

// A single typed access record needs no per-request Scope map allocation.
impl aeg_maia::variables::Context for AccessLog {
    fn data(&self, id: std::any::TypeId) -> Option<&dyn std::any::Any> {
        (id == std::any::TypeId::of::<Self>()).then_some(self)
    }
}

impl AccessLog {
    /// A complete snapshot for callers borrowing a request. The worker can
    /// instead move selected fields out of a completed request.
    pub fn from_request(request: &Request, request_id: String, status: u16) -> Self {
        let http_host = request.host().map(str::to_owned);
        let request_url = http_host
            .as_ref()
            .map(|host| request_url(request.tls.is_some(), host, &request.uri));
        Self {
            peer_addr: request.peer_addr,
            client_ip: request.client_ip,
            tls: request.tls.clone(),
            http_host,
            request_id,
            uri: Some(request.uri.clone()),
            request_url,
            method: Some(request.method.clone()),
            status,
        }
    }
}

fn request_url(tls: bool, host: &str, uri: &str) -> String {
    let prefix = if tls { "https://" } else { "http://" };
    let mut url = String::with_capacity(prefix.len() + host.len() + uri.len());
    url.push_str(prefix);
    url.push_str(host);
    url.push_str(uri);
    url
}

/// Plan string capture once per worker. Addresses, request ID and the shared
/// TLS handle already belong to the request and need no additional allocation.
#[derive(Clone, Copy, Default)]
pub(crate) struct AccessFields {
    host: bool,
    method: bool,
    uri: bool,
    url: bool,
}

impl AccessFields {
    pub(crate) const ALL: Self = Self {
        host: true,
        method: true,
        uri: true,
        url: true,
    };

    pub(crate) fn for_logger(logger: &aeg_maia::logging::Logger) -> Self {
        let mut fields = Self::default();
        for name in logger.module_fields() {
            match name {
                "http_host" => fields.host = true,
                "http_method" => fields.method = true,
                "uri" => fields.uri = true,
                "request_url" => fields.url = true,
                // Third-party getters may inspect arbitrary AccessLog fields.
                _ if !crate::VARIABLES.contains(&name) => return Self::ALL,
                _ => {}
            }
        }
        fields
    }

    pub(crate) fn capture(self, request: Request, request_id: String, status: u16) -> AccessLog {
        let host = if self.host || self.url {
            request
                .headers
                .into_iter()
                .find(|header| header.name.eq_ignore_ascii_case("host"))
                .map(|header| header.value)
        } else {
            None
        };
        let request_url = host
            .as_ref()
            .filter(|_| self.url)
            .map(|host| request_url(request.tls.is_some(), host, &request.uri));
        AccessLog {
            peer_addr: request.peer_addr,
            client_ip: request.client_ip,
            tls: request.tls,
            http_host: host.filter(|_| self.host),
            request_id,
            uri: self.uri.then_some(request.uri),
            request_url,
            method: self.method.then_some(request.method),
            status,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(host: Option<&str>) -> Request {
        Request {
            peer_addr: None,
            client_ip: None,
            tls: None,
            method: "GET".into(),
            uri: "/a%20b?key=value?more".into(),
            version: Version::Http11,
            headers: host
                .into_iter()
                .map(|value| Header {
                    name: "hOsT".into(),
                    value: value.into(),
                })
                .collect(),
            body: Vec::new(),
        }
    }

    #[test]
    fn token_grammar_is_ascii_and_nonempty() {
        for value in ["GET", "X-Custom_123", "!#$%&'*+-.^_`|~"] {
            assert!(is_token(value), "{value:?}");
        }
        for value in [
            "", "a b", "a:b", "a/b", "a(b)", "中文", "x\r\n", "\0", "\u{7f}",
        ] {
            assert!(!is_token(value), "{value:?}");
        }
    }

    #[test]
    fn header_values_allow_utf8_empty_and_tab_but_no_other_controls() {
        for value in ["", " a b ", "text/plain; charset=utf-8", "中文", "a\tb"] {
            assert!(valid_header_value(value), "{value:?}");
        }
        for byte in 0..=127u8 {
            let value = char::from(byte).to_string();
            assert_eq!(
                valid_header_value(&value),
                byte == b'\t' || !byte.is_ascii_control(),
                "byte {byte}"
            );
        }
    }

    #[test]
    fn authority_normalizes_domains_ipv4_ipv6_and_ports() {
        for (raw, host, port) in [
            ("EXAMPLE.Com.", "example.com", None),
            ("Example.COM:8080", "example.com", Some(8080)),
            ("localhost", "localhost", None),
            ("a-b.example:65535", "a-b.example", Some(65535)),
            ("127.0.0.1:80", "127.0.0.1", Some(80)),
            ("127.0.0.1", "127.0.0.1", None),
            ("[2001:0DB8:0:0:0:0:0:1]:443", "2001:db8::1", Some(443)),
            ("[::1]", "::1", None),
            ("[::ffff:192.0.2.1]:1", "::ffff:192.0.2.1", Some(1)),
        ] {
            assert_eq!(
                parse_authority(raw).unwrap(),
                Authority {
                    host: host.into(),
                    port
                },
                "{raw}"
            );
        }
        let long_valid = format!(
            "{}.{}.{}.{}",
            "a".repeat(63),
            "b".repeat(63),
            "c".repeat(63),
            "d".repeat(61)
        );
        assert_eq!(long_valid.len(), 253);
        assert!(parse_authority(&long_valid).is_ok());
        assert!(parse_authority(&format!("{long_valid}x")).is_err());
        assert!(parse_authority(&"a".repeat(64)).is_err());
    }

    #[test]
    fn authority_rejects_ambiguous_or_malformed_hosts() {
        for raw in [
            "",
            " ",
            "example.com ",
            "example.com\t",
            "a\0b",
            "a\u{7f}b",
            "例子.test",
            "user@example.com",
            "example.com/path",
            "example.com\\path",
            "a,b",
            "example.com?x",
            "example.com#x",
            "*.example.com",
            "*",
            "-a.test",
            "a-.test",
            "a..test",
            ".a",
            "a..",
            ".",
            "_srv.example",
            "a:",
            "a:0",
            "a:65536",
            "a:-1",
            "a:+80",
            "a:80:90",
            "a:http",
            "256.0.0.1",
            "127.00.0.1",
            "127.1",
            "::1",
            "2001:db8::1",
            "[::1",
            "[::1]x",
            "[::1]:",
            "[::1]:0",
            "[127.0.0.1]",
            "[fe80::1%eth0]",
            "[::1]]",
            "[]",
        ] {
            assert!(parse_authority(raw).is_err(), "accepted {raw:?}");
        }
    }

    #[test]
    fn request_helpers_preserve_encoding_and_query_in_uri() {
        let request = request(Some("Example.COM:8080"));
        assert_eq!(request.host(), Some("Example.COM:8080"));
        assert_eq!(request.header("HOST"), request.host());
        assert_eq!(request.header("unknown"), None);
        assert_eq!(request.path(), "/a%20b");
        assert_eq!(request.uri, "/a%20b?key=value?more");
    }

    #[test]
    fn captured_fields_move_request_storage_and_support_external_getters() {
        use aeg_maia::{
            logging::{LogConfig, Logger},
            variables::RegistryBuilder,
        };
        let mut variables = RegistryBuilder::new();
        variables
            .register("custom_url", |ctx| {
                Ok(ctx
                    .get::<AccessLog>()
                    .and_then(|access| access.request_url.as_deref())
                    .map(std::borrow::Cow::Borrowed))
            })
            .unwrap();
        let logger = Logger::open_with_variables(
            &LogConfig {
                format: "{custom_url}".into(),
                ..LogConfig::default()
            },
            variables.build(),
        )
        .unwrap();
        let request = request(Some("Example.COM:8080"));
        let (uri, host, method) = (
            request.uri.as_ptr(),
            request.host().unwrap().as_ptr(),
            request.method.as_ptr(),
        );
        let access = AccessFields::for_logger(&logger).capture(request, "id".into(), 200);
        assert_eq!(access.uri.as_ref().unwrap().as_ptr(), uri);
        assert_eq!(access.http_host.as_ref().unwrap().as_ptr(), host);
        assert_eq!(access.method.as_ref().unwrap().as_ptr(), method);
        assert_eq!(
            logger
                .variables()
                .resolve("custom_url", &access)
                .unwrap()
                .as_deref(),
            Some("http://Example.COM:8080/a%20b?key=value?more")
        );
    }

    #[test]
    fn access_log_keeps_raw_host_query_and_request_identity() {
        let log = AccessLog::from_request(
            &request(Some("Example.COM:8080")),
            "worker-1-request-3".into(),
            201,
        );
        assert_eq!(log.http_host.as_deref(), Some("Example.COM:8080"));
        assert_eq!(log.request_id, "worker-1-request-3");
        assert_eq!(log.uri.as_deref(), Some("/a%20b?key=value?more"));
        assert_eq!(
            log.request_url.as_deref(),
            Some("http://Example.COM:8080/a%20b?key=value?more")
        );
        assert_eq!(log.method.as_deref(), Some("GET"));
        assert_eq!(log.status, 201);
        let no_host = AccessLog::from_request(&request(None), "next".into(), 400);
        assert_eq!(no_host.http_host, None);
        assert_eq!(no_host.request_url, None);
        assert!(no_host.uri.is_some());
        assert_eq!(no_host.method.as_deref(), Some("GET"));
    }
}
