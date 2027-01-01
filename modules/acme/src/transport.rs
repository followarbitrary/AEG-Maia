//! ACME uses Maia's worker reactor and generation-scoped trust policy.
//! The maintenance task owns the HTTP codec, never a raw socket.
use aeg_maia::net::{
    ConnectOptions, ConnectRequest, Connection, Connector, RemoteEndpoint, Resolver,
    tls::{ClientTlsDeclaration, ClientTlsPolicy, ClientTlsProtocol, TlsContextManager, rustls},
};
use bytes::Bytes;
use http::{HeaderMap, Method, Request, Uri, header};
use http_body_util::{BodyExt, Limited};
use hyper::{body::Body, client::conn::http1};
use hyper_util::rt::TokioIo;
use instant_acme::{BodyWrapper, BytesResponse, Error, HttpClient};
use std::{
    future::poll_fn,
    io::{self, Read, Write},
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicI64, Ordering},
    },
    task::{Context, Poll},
    time::{Duration, UNIX_EPOCH},
};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::time::timeout;

const ALPN: &[u8] = b"http/1.1";
const MAX_BODY: usize = 1024 * 1024;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
type Failure = Box<dyn std::error::Error + Send + Sync>;

pub(crate) fn declaration(ca_file: Option<String>) -> ClientTlsDeclaration {
    ClientTlsDeclaration {
        location: "acme".into(),
        policy: ClientTlsPolicy {
            ca_file,
            ..Default::default()
        },
        protocols: vec![ClientTlsProtocol::Tcp(ALPN.into())],
    }
}

pub(crate) fn client(
    connector: Connector,
    tls: &TlsContextManager,
    ca_file: Option<String>,
) -> Result<Client, String> {
    let policy = declaration(ca_file).policy;
    // Only the policy and ALPN select the template. The directory may refer to
    // multiple hosts, so bind each request's verified identity separately.
    let template = tls.client_tcp(&policy, "localhost", ALPN)?;
    Ok(Client {
        connector,
        resolver: Arc::new(Resolver::new()),
        config: template.client_config().clone(),
        retry_at: Arc::default(),
        policy,
    })
}

#[derive(Clone)]
pub(crate) struct Client {
    connector: Connector,
    resolver: Arc<Resolver>,
    config: Arc<rustls::ClientConfig>,
    // One issuer sends requests sequentially. instant-acme drops response
    // headers from errors, so keep the latest deadline for durable backoff.
    retry_at: Arc<AtomicI64>,
    policy: ClientTlsPolicy,
}

impl HttpClient for Client {
    fn request(
        &self,
        req: Request<BodyWrapper<Bytes>>,
    ) -> Pin<Box<dyn Future<Output = Result<BytesResponse, Error>> + Send>> {
        let client = self.clone();
        Box::pin(async move {
            timeout(REQUEST_TIMEOUT, client.exchange(req))
                .await
                .map_err(|_| Error::Timeout(None))?
                .map_err(Error::Other)
        })
    }
}

pub(crate) fn validate_directory(url: &str) -> Result<(), String> {
    if url.len() > 4096 || url.contains('#') {
        return Err("ACME directory must be at most 4096 bytes without a fragment".into());
    }
    let uri = url
        .parse::<Uri>()
        .map_err(|_| "invalid ACME directory URL")?;
    let (host, _) = endpoint(&uri).map_err(|e| e.to_string())?;
    ClientTlsPolicy::default().identity(host).map(|_| ())
}

fn endpoint(uri: &Uri) -> Result<(&str, u16), Failure> {
    if uri.scheme_str() != Some("https") {
        return Err("ACME requires HTTPS".into());
    }
    let authority = uri.authority().ok_or("missing ACME authority")?;
    let host = authority.host();
    if !authority.as_str().starts_with(host) || authority.as_str().contains('@') {
        return Err("invalid ACME authority".into());
    }
    let port = if host.len() == authority.as_str().len() {
        443
    } else {
        authority
            .port_u16()
            .filter(|p| *p != 0)
            .ok_or("invalid ACME port")?
    };
    let host = host
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(host);
    Ok((host, port))
}

// Protect instant-acme's unchecked SystemTime/Instant addition. Treat a
// delay beyond a month as untrusted, while still backing off for a month.
fn retry_after(headers: &mut HeaderMap, now: i64) -> Option<i64> {
    const LIMIT: i64 = 30 * 86400;
    let value = headers.get(header::RETRY_AFTER)?.to_str().ok()?.trim();
    let delay = if let Ok(seconds) = value.parse::<u64>() {
        seconds.min(LIMIT as u64) as i64
    } else {
        let date = httpdate::parse_http_date(value)
            .ok()?
            .duration_since(UNIX_EPOCH)
            .ok()?;
        (date.as_secs() as i64).saturating_sub(now).clamp(0, LIMIT)
    };
    headers.insert(header::RETRY_AFTER, (delay as u64).into());
    Some(now.saturating_add(delay))
}

impl Client {
    pub fn reset_retry(&self) {
        self.retry_at.store(0, Ordering::Relaxed);
    }

    pub fn retry_at(&self) -> i64 {
        self.retry_at.load(Ordering::Relaxed)
    }

    async fn exchange(
        &self,
        mut req: Request<BodyWrapper<Bytes>>,
    ) -> Result<BytesResponse, Failure> {
        self.reset_retry();
        let get = req.method() == Method::GET;
        if req
            .body()
            .size_hint()
            .upper()
            .is_none_or(|n| n > MAX_BODY as u64)
        {
            return Err("ACME request body exceeds 1 MiB".into());
        }
        let (host, port) = endpoint(req.uri())?;
        let identity = self.policy.identity(host)?;
        let mut socket = self.connect(host, port).await?;
        socket.start_tls_client(self.config.clone(), identity, CONNECT_TIMEOUT)?;
        poll_fn(|cx| {
            socket.watch_io(cx.waker().clone());
            if socket.tls_ready()? {
                Poll::Ready(Ok::<(), io::Error>(()))
            } else {
                Poll::Pending
            }
        })
        .await?;

        // Preserve the signed JWS URL in the payload. Direct HTTP/1 requests
        // use the original path and query in origin form and a separate Host.
        let authority = req.uri().authority().unwrap().as_str().parse()?;
        req.headers_mut().insert(header::HOST, authority);
        req.headers_mut().insert(
            header::CONNECTION,
            header::HeaderValue::from_static("close"),
        );
        *req.uri_mut() = req
            .uri()
            .path_and_query()
            .map_or("/", |p| p.as_str())
            .parse()?;
        let (mut sender, conn) = http1::handshake(TokioIo::new(Stream(socket))).await?;
        // Dropping the set on timeout or cancellation also aborts the driver.
        let mut driver = tokio::task::JoinSet::new();
        driver.spawn(conn);
        let response = sender.send_request(req).await?;
        let (mut parts, body) = response.into_parts();
        if let Some(at) = retry_after(&mut parts.headers, crate::now())
            && (!get || !parts.status.is_success())
        {
            // A successful ARI GET only controls the next ARI query.
            self.retry_at.store(at, Ordering::Relaxed);
        }
        if parts.status.is_redirection() {
            return Err("ACME redirect rejected".into());
        }
        if get && !parts.status.is_success() {
            return Err(format!("ACME GET failed: {}", parts.status).into());
        }
        let body = Limited::new(body, MAX_BODY).collect().await?.to_bytes();
        if get {
            // instant-acme builds its HEAD request with expect(). Validate
            // the server-supplied nonce endpoint before that can panic.
            #[derive(serde::Deserialize)]
            struct Directory {
                #[serde(rename = "newNonce")]
                nonce: Option<String>,
            }
            if let Some(url) = serde_json::from_slice::<Directory>(&body)?.nonce {
                validate_directory(&url)?;
            }
        }
        Ok(BytesResponse {
            parts,
            body: Box::new(body),
        })
    }

    async fn connect(&self, host: &str, port: u16) -> io::Result<Connection> {
        let mut watch = None;
        let addresses = poll_fn(|cx| {
            match self.resolver.lookup_watched(
                host,
                port,
                &self.connector,
                cx.waker(),
                &mut watch,
            )? {
                Some(peers) => Poll::Ready(Ok::<_, io::Error>(peers)),
                None => Poll::Pending,
            }
        })
        .await?;
        let mut last = io::ErrorKind::AddrNotAvailable.into();
        for &endpoint in addresses.iter() {
            match timeout(CONNECT_TIMEOUT, self.dial(endpoint)).await {
                Ok(Ok(socket)) => return Ok(socket),
                Ok(Err(error)) => last = error,
                Err(_) => last = io::ErrorKind::TimedOut.into(),
            }
        }
        Err(last)
    }

    async fn dial(&self, endpoint: RemoteEndpoint) -> io::Result<Connection> {
        let mut attempt = self.connector.connect(ConnectRequest::new(
            endpoint,
            ConnectOptions::new(CONNECT_TIMEOUT)?,
        ))?;
        poll_fn(|cx| {
            if let Some(socket) = attempt.poll()? {
                return Poll::Ready(Ok(socket));
            }
            attempt.watch_io(cx.waker().clone())?;
            Poll::Pending
        })
        .await
    }
}

// Hyper polls both directions in the same driver task. Arm its waker before
// each operation to avoid losing a notification from the worker thread.
struct Stream(Connection);

fn nonblocking<T>(result: io::Result<T>) -> Poll<io::Result<T>> {
    match result {
        Err(e) if e.kind() == io::ErrorKind::WouldBlock => Poll::Pending,
        other => Poll::Ready(other),
    }
}

impl AsyncRead for Stream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        self.0.watch_io(cx.waker().clone());
        let n = std::task::ready!(nonblocking(self.0.read(buf.initialize_unfilled())))?;
        buf.advance(n);
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for Stream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.0.watch_io(cx.waker().clone());
        nonblocking(self.0.write(buf))
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.0.watch_io(cx.waker().clone());
        nonblocking(self.0.flush())
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.0.send_close_notify();
        self.poll_flush(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_acme_url_requires_https_and_an_unambiguous_authority() {
        for url in [
            "http://localhost/directory",
            "/directory",
            "https://user@example.org/",
            "https://example.org:0/",
            "https://example.org:65536/",
            "https://example.org:x/",
            "https://-bad.example.org/",
            "https://example.org/path#fragment",
        ] {
            assert!(validate_directory(url).is_err(), "{url}");
        }
        validate_directory("https://localhost:14000/dir").unwrap();
        validate_directory("https://[::1]:14000/dir").unwrap();
        assert_eq!(
            endpoint(&"https://example.org/path".parse().unwrap()).unwrap(),
            ("example.org", 443)
        );
        assert_eq!(
            endpoint(&"https://[::1]:14000/dir".parse().unwrap()).unwrap(),
            ("::1", 14000)
        );
        assert!(declaration(None).policy.verify);
    }

    #[test]
    fn http_retry_after_accepts_dates_and_delay_seconds() {
        let mut headers = HeaderMap::new();
        let now = 1_700_000_000;
        headers.insert(header::RETRY_AFTER, "600".parse().unwrap());
        assert_eq!(retry_after(&mut headers, now), Some(now + 600));
        let date = httpdate::fmt_http_date(UNIX_EPOCH + Duration::from_secs((now + 7200) as u64));
        headers.insert(header::RETRY_AFTER, date.parse().unwrap());
        assert_eq!(retry_after(&mut headers, now), Some(now + 7200));
        headers.insert(header::RETRY_AFTER, "bogus".parse().unwrap());
        assert_eq!(retry_after(&mut headers, now), None);
        headers.insert(header::RETRY_AFTER, u64::MAX.into());
        assert_eq!(retry_after(&mut headers, i64::MAX - 1), Some(i64::MAX));
    }

    #[tokio::test]
    async fn https_uses_worker_io_and_bounds_responses() {
        use std::{
            fs,
            io::{BufRead, BufReader},
            net::TcpListener,
        };
        let dir = tempfile::tempdir().unwrap();
        let cert = dir.path().join("ca.pem");
        let key = dir.path().join("key.pem");
        let identity = rcgen::generate_simple_self_signed(vec!["127.0.0.1".into()]).unwrap();
        fs::write(&cert, identity.cert.pem()).unwrap();
        fs::write(&key, identity.signing_key.serialize_pem()).unwrap();
        let server_config =
            aeg_maia::net::tls::load_server_config(cert.to_str().unwrap(), key.to_str().unwrap())
                .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            for response in [
                "HTTP/1.1 200 OK\r\nReplay-Nonce: nonce\r\nContent-Length: 2\r\n\r\n{}".into(),
                "HTTP/1.1 200 OK\r\nRetry-After: 18446744073709551615\r\nContent-Length: 2\r\n\r\n{}".into(),
                "HTTP/1.1 200 OK\r\nContent-Length: 22\r\n\r\n{\"newNonce\":\"bad url\"}".into(),
                "HTTP/1.1 429 Too Many Requests\r\nRetry-After: 7200\r\nContent-Length: 2\r\n\r\n{}".into(),
                "HTTP/1.1 302 Found\r\nLocation: http://localhost/\r\nContent-Length: 0\r\n\r\n"
                    .into(),
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{}",
                    MAX_BODY + 1,
                    "x".repeat(MAX_BODY + 1)
                ),
            ] {
                let (socket, _) = listener.accept().unwrap();
                socket.set_read_timeout(Some(CONNECT_TIMEOUT)).unwrap();
                socket.set_write_timeout(Some(CONNECT_TIMEOUT)).unwrap();
                let tls = rustls::ServerConnection::new(server_config.clone()).unwrap();
                let mut io = rustls::StreamOwned::new(tls, socket);
                let mut lines = BufReader::new(&mut io).lines().map(Result::unwrap);
                assert_eq!(lines.next().unwrap(), "GET /dir?a=b HTTP/1.1");
                let headers = lines
                    .take_while(|line| !line.is_empty())
                    .collect::<Vec<_>>();
                assert!(
                    headers
                        .iter()
                        .any(|h| h.eq_ignore_ascii_case(&format!("host: {addr}")))
                );
                io.write_all(response.as_bytes()).unwrap();
                io.flush().unwrap();
            }
        });
        let connector = Connector::new();
        let acme = client(
            connector.clone(),
            &TlsContextManager::default(),
            Some(cert.to_str().unwrap().into()),
        )
        .unwrap();
        let reactor = tokio::spawn(async move {
            loop {
                connector.dispatch_network_events().unwrap();
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        });
        let get = || {
            acme.request(
                Request::get(format!("https://{addr}/dir?a=b"))
                    .body(BodyWrapper::default())
                    .unwrap(),
            )
        };
        let mut response = get().await.unwrap();
        assert_eq!(response.parts.headers["Replay-Nonce"], "nonce");
        assert_eq!(response.body.into_bytes().await.unwrap(), "{}");
        let unsafe_delay = get().await.unwrap();
        assert_eq!(unsafe_delay.parts.headers[header::RETRY_AFTER], "2592000");
        assert_eq!(acme.retry_at(), 0);
        assert!(
            get().await.is_err(),
            "invalid nonce endpoint handed to ACME library"
        );
        let start = crate::now();
        assert!(get().await.is_err());
        assert!(acme.retry_at() >= start + 7200);
        let redirect = get().await.err().unwrap();
        assert_eq!(acme.retry_at(), 0);
        assert!(redirect.to_string().contains("redirect"), "{redirect}");
        let overflow = get().await.err().unwrap();
        assert!(
            matches!(&overflow, Error::Other(e) if e.is::<http_body_util::LengthLimitError>()),
            "{overflow}"
        );
        server.join().unwrap();
        reactor.abort();
    }
}
