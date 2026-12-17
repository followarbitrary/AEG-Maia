//! Worker-local HTTP/1.1 forwarding. Select a configured healthy origin before
//! checking its connection pool. Each socket serves one exchange at a time.

mod balance;
mod dial;
mod health;
mod pool;
mod request;
mod response;
mod tls;

pub(crate) use balance::shared::{SharedWorker, regions};
use balance::{
    Group, Selection,
    shared::{self, Access},
};
pub use balance::{ProxyBackend, ProxyHealthConfig};
use dial::Dial;
pub(crate) use health::Checks;
pub use tls::ProxyTlsConfig;

use crate::{
    BodyMode, Exchange, ExchangeContext, ExchangePoll, Handler, Reply, Request, Response,
    StreamResponse,
};
use aeg_maia::net::{ConnectOptions, RemoteEndpoint};
pub(crate) use pool::Pool;
use pool::Socket;
use response::Decoder;
use std::io::{self, Read, Write};
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::task::Waker;
use std::time::{Duration, Instant};

#[derive(Debug, Clone)]
enum Target {
    Fixed(Arc<[RemoteEndpoint]>),
    Name { host: Arc<str>, port: u16 },
}

// The HTTP virtual host, verified server identity and trust roots all have
// to match, even when two routes resolve to the same socket address.
#[derive(Debug, PartialEq, Eq)]
struct PoolKey {
    authority: String,
    tls: Option<tls::TlsKey>,
}

struct Upstream {
    host: String,
    port: u16,
    peer: Option<RemoteEndpoint>,
    tls: Option<ProxyTlsConfig>,
}

impl Upstream {
    fn parse(value: &str, options: Option<&ProxyTlsConfig>) -> Result<Self, String> {
        let (authority, default_port, tls) = match value.split_once("://") {
            Some((scheme, rest)) if scheme.eq_ignore_ascii_case("https") => {
                (rest, Some(443), Some(options.cloned().unwrap_or_default()))
            }
            Some((scheme, rest)) if scheme.eq_ignore_ascii_case("http") => {
                if options.is_some() {
                    return Err("proxy_tls conflicts with http://".into());
                }
                (rest, Some(80), None)
            }
            Some(_) => return Err("expected an http or https upstream".into()),
            None => (value, None, options.cloned()),
        };
        let parsed = crate::types::parse_authority(authority)?;
        let port = parsed
            .port
            .or(default_port)
            .ok_or("missing upstream port")?;
        let mut host = parsed.host;
        let peer = if let Ok(ip) = host.parse::<IpAddr>() {
            Some(RemoteEndpoint::new(SocketAddr::new(ip, port)).map_err(|e| e.to_string())?)
        } else {
            if host.bytes().all(|b| b.is_ascii_digit()) {
                return Err("invalid numeric hostname".into());
            }
            // Preserve explicitly absolute DNS names for the system resolver.
            if authority
                .split(':')
                .next()
                .is_some_and(|h| h.ends_with('.'))
            {
                host.push('.');
            }
            None
        };
        Ok(Self {
            host,
            port,
            peer,
            tls,
        })
    }

    fn authority(&self) -> String {
        match self.peer {
            Some(peer) => peer.address().to_string(),
            None => format!("{}:{}", self.host, self.port),
        }
    }

    fn build(self, weight: u16) -> Result<Origin, String> {
        let authority = self.authority();
        let tls = self.tls.map(|policy| policy.load(&self.host)).transpose()?;
        let target = match self.peer {
            Some(peer) => Target::Fixed(Arc::from([peer])),
            None => Target::Name {
                host: self.host.into(),
                port: self.port,
            },
        };
        Ok(Origin {
            key: Arc::new(PoolKey {
                authority,
                tls: tls.as_ref().map(|client| client.key.clone()),
            }),
            target,
            tls: tls.map(Arc::new),
            weight,
        })
    }
}

#[derive(Debug, Clone)]
struct Origin {
    key: Arc<PoolKey>,
    target: Target,
    tls: Option<Arc<tls::ClientTls>>,
    weight: u16,
}

/// One worker's HTTP/1.1 upstreams. Clones share scheduling and health.
/// TLS roots are loaded at construction. DNS and I/O run on the worker.
/// Only a restrictive worker Host policy bound by `on_worker_start` enables
/// forwarding matching authorities in X-Forwarded-Host.
#[derive(Debug, Clone)]
pub struct ReverseProxyHandler {
    group: Arc<Group>,
    region: Option<shared::Key>,
    forwarded_hosts: OnceLock<Arc<[crate::types::Authority]>>,
}

fn route_nodes(route: &crate::RouteConfig) -> Result<std::borrow::Cow<'_, [ProxyBackend]>, String> {
    use std::borrow::Cow;
    match (&route.proxy_pass, &route.proxy_backends) {
        (Some(address), None) => Ok(Cow::Owned(vec![ProxyBackend::new(address)])),
        (None, Some(nodes)) => Ok(Cow::Borrowed(nodes)),
        _ => Err("configure exactly one of proxy_pass and proxy_backends".into()),
    }
}

fn parse_nodes(
    backends: &[ProxyBackend],
    options: Option<&ProxyTlsConfig>,
    health: Option<&ProxyHealthConfig>,
) -> Result<Vec<Upstream>, String> {
    if !(1..=balance::MAX_NODES).contains(&backends.len()) {
        return Err("proxy_backends requires 1 to 64 nodes".into());
    }
    if let Some(policy) = health {
        policy.validate()?;
    }
    if let Some(options) = options {
        options.validate_structure()?;
    }
    let mut unique = std::collections::BTreeSet::new();
    let mut secure = None;
    let mut nodes = Vec::with_capacity(backends.len());
    for (index, backend) in backends.iter().enumerate() {
        let validate = || -> Result<Upstream, String> {
            if backend.weight == 0 {
                return Err("weight must be positive".into());
            }
            let upstream = Upstream::parse(&backend.address, backend.tls.as_ref().or(options))?;
            if let Some(tls) = &upstream.tls {
                tls.identity(&upstream.host)?;
            }
            Ok(upstream)
        };
        let node = validate().map_err(|e| format!("proxy backend [{index}]: {e}"))?;
        // A failed HTTPS handshake must never cause a plaintext fallback.
        if *secure.get_or_insert(node.tls.is_some()) != node.tls.is_some() {
            return Err("proxy_backends cannot mix HTTP and HTTPS".into());
        }
        if !unique.insert(node.authority()) {
            return Err(format!("duplicate proxy backend [{}]", node.authority()));
        }
        nodes.push(node);
    }
    Ok(nodes)
}

impl ReverseProxyHandler {
    /// Connect to a plaintext HTTP endpoint.
    pub fn new(upstream: RemoteEndpoint) -> Self {
        let origin = Origin {
            key: Arc::new(PoolKey {
                authority: upstream.address().to_string(),
                tls: None,
            }),
            target: Target::Fixed(Arc::from([upstream])),
            weight: 1,
            tls: None,
        };
        Self {
            region: None,
            forwarded_hosts: OnceLock::new(),
            group: Group::new(vec![origin], None),
        }
    }

    /// Accept `host:port`, `http://host[:port]` or `https://host[:port]`.
    pub fn from_authority(value: &str) -> Result<Self, String> {
        Self::from_upstream(value, None)
    }

    /// HTTPS uses system trust roots by default. Supplying a policy also
    /// enables TLS for a bare host:port, including IP literals.
    pub fn from_upstream(value: &str, options: Option<&ProxyTlsConfig>) -> Result<Self, String> {
        Self::from_backends(&[ProxyBackend::new(value)], options, None)
    }

    pub(crate) fn validate_group(group: &crate::UpstreamConfig) -> Result<(), String> {
        parse_nodes(&group.backends, group.tls.as_ref(), group.health.as_ref())?;
        Ok(())
    }

    pub(crate) fn validate_route(route: &crate::RouteConfig) -> Result<(), String> {
        parse_nodes(
            &route_nodes(route)?,
            route.proxy_tls.as_ref(),
            route.proxy_health.as_ref(),
        )?;
        Ok(())
    }

    pub(crate) fn from_named(name: &str, config: &crate::UpstreamConfig) -> Result<Self, String> {
        let mut proxy = Self::from_backends(
            &config.backends,
            config.tls.as_ref(),
            config.health.as_ref(),
        )?;
        proxy.region = Some(shared::named(name, config));
        Ok(proxy)
    }

    pub(crate) fn from_route(route: &crate::RouteConfig) -> Result<Self, String> {
        let mut proxy = Self::from_backends(
            &route_nodes(route)?,
            route.proxy_tls.as_ref(),
            route.proxy_health.as_ref(),
        )?;
        proxy.region = Some(shared::inline(route));
        Ok(proxy)
    }

    /// Select healthy origins by smooth weighted round-robin. A per-node
    /// TLS policy replaces the route policy. A health path enables active GETs.
    pub fn from_backends(
        backends: &[ProxyBackend],
        options: Option<&ProxyTlsConfig>,
        health: Option<&ProxyHealthConfig>,
    ) -> Result<Self, String> {
        let nodes = parse_nodes(backends, options, health)?
            .into_iter()
            .zip(backends)
            .enumerate()
            .map(|(index, (node, backend))| {
                node.build(backend.weight)
                    .map_err(|e| format!("proxy backend [{index}]: {e}"))
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self {
            region: None,
            forwarded_hosts: OnceLock::new(),
            group: Group::new(nodes, health),
        })
    }

    fn start(&self, request: &Request, streaming: bool) -> Result<Box<Relay>, u16> {
        let now = Instant::now();
        let prepared = request::prepare(request, streaming)?;
        let (selected, pending) = match self.group.try_select(0, now) {
            Ok(Some(selected)) => (Some(selected), None),
            Ok(None) | Err(Access::Failed) => return Err(503),
            // No request bytes can leave until the initial selection succeeds.
            Err(Access::Busy) => (None, Some((self.group.clone(), 503))),
        };
        let index = selected.as_ref().map_or(0, |s| s.index);
        let origin = self.group.nodes[index].clone();
        let hosts = self.forwarded_hosts.get().map_or(&[][..], Arc::as_ref);
        let head = prepared.encode(&origin.key.authority, hosts)?;
        // Connection-bound authentication must not pass an identity to the
        // next client or inherit an existing upstream authentication context.
        let private = request.headers.iter().any(|header| {
            header.name.eq_ignore_ascii_case("authorization")
                && header
                    .value
                    .split_ascii_whitespace()
                    .next()
                    .is_some_and(|scheme| {
                        scheme.eq_ignore_ascii_case("NTLM")
                            || scheme.eq_ignore_ascii_case("Negotiate")
                    })
        });
        let setup_deadline =
            now + ConnectOptions::default().timeout() + self.group.handshake_budget;
        let dial = Dial::new(
            now,
            setup_deadline,
            selected.as_ref().map_or(1, |s| s.eligible),
        );
        Ok(Box::new(Relay {
            origin,
            dial,
            tried: if selected.is_some() { 1u64 << index } else { 0 },
            selected,
            body_timeout: None,
            pending,
            setup_deadline,
            socket: None,
            started: false,
            decoder: Decoder::new(request.method == "HEAD"),
            host_offset: head.host_offset,
            head_len: head.bytes.len(),
            output: head.bytes,
            sent: 0,
            remaining: head.remaining,
            defer_end: streaming && request.version.is_multiplexed(),
            poolable: !private,
            ended: false,
        }))
    }
}

impl Handler for ReverseProxyHandler {
    fn on_worker_start(&self, worker: &ExchangeContext) -> Result<(), String> {
        let hosts = self
            .forwarded_hosts
            .get_or_init(|| worker.forwarded_hosts.clone());
        if hosts != &worker.forwarded_hosts {
            return Err("cannot share a reverse proxy across different Host policies".into());
        }
        if let (Some(shared), Some(name)) = (&worker.shared, &self.region) {
            self.group.bind(shared, name)?;
        }
        if self.group.policy.path.is_some() {
            worker
                .checks
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .register(&self.group);
        }
        Ok(())
    }

    fn begin_body(&self, request: &Request) -> Result<BodyMode, u16> {
        Ok(BodyMode::Exchange(self.start(request, true)?))
    }

    fn respond(&self, request: &Request) -> Reply {
        // Usually bodyless. A wrapping handler may also delegate here after
        // buffering a complete body. Never emit framing for bytes we lack.
        let pending = self.start(request, false).and_then(|mut exchange| {
            if exchange.remaining.is_some_and(|n| n != request.body.len()) {
                return Err(400);
            }
            if !request.body.is_empty() {
                exchange.chunk(&request.body)?;
            }
            Ok(exchange)
        });
        match pending {
            Ok(exchange) => Reply::Pending(exchange),
            Err(status) => Response {
                status,
                headers: vec![],
                body: Default::default(),
            }
            .into(),
        }
    }
}

struct Relay {
    origin: Origin,
    selected: Option<Selection>,
    body_timeout: Option<Arc<AtomicBool>>,
    pending: Option<(Arc<Group>, u16)>,
    tried: u64,
    setup_deadline: Instant,
    host_offset: usize,
    head_len: usize,
    dial: Dial,
    socket: Option<Socket>,
    started: bool,
    decoder: Decoder,
    // Only one receive batch is accepted before the next attempted flush.
    output: Vec<u8>,
    sent: usize,
    remaining: Option<usize>,
    defer_end: bool,
    poolable: bool,
    ended: bool,
}

fn local_pressure(error: &io::Error) -> bool {
    if error.kind() == io::ErrorKind::OutOfMemory {
        return true;
    }
    #[cfg(unix)]
    return matches!(
        error.raw_os_error(),
        Some(
            libc::EMFILE
                | libc::ENFILE
                | libc::ENOBUFS
                | libc::ENOMEM
                | libc::EAGAIN
                | libc::ENOSPC
                // A TCP connect with no local bind can exhaust ephemeral ports.
                | libc::EADDRNOTAVAIL
        )
    );
    #[cfg(windows)]
    return matches!(error.raw_os_error(), Some(10024 | 10049 | 10055)); // WSAEMFILE, WSAEADDRNOTAVAIL, WSAENOBUFS
    #[cfg(not(any(unix, windows)))]
    false
}

fn gateway_error(error: io::Error) -> u16 {
    if local_pressure(&error) {
        503
    } else if error.kind() == io::ErrorKind::TimedOut {
        504
    } else {
        502
    }
}

impl Exchange for Relay {
    fn uses_proxy_timeouts(&self) -> bool {
        true
    }

    fn buffered_bytes(&self) -> usize {
        self.output.capacity() + self.decoder.buffered_bytes()
    }

    fn chunk(&mut self, bytes: &[u8]) -> Result<(), u16> {
        if bytes.is_empty() || self.ended {
            return Err(400);
        }
        if let Some(n) = &mut self.remaining {
            *n = n.checked_sub(bytes.len()).ok_or(400u16)?;
            self.output.extend_from_slice(bytes);
        } else {
            write!(self.output, "{:x}\r\n", bytes.len()).expect("write to Vec");
            self.output.extend_from_slice(bytes);
            self.output.extend_from_slice(b"\r\n");
        }
        Ok(())
    }

    fn poll(
        &mut self,
        worker: &ExchangeContext,
        waker: &Waker,
        complete: bool,
    ) -> Result<ExchangePoll, u16> {
        match self.poll_once(worker, waker, complete) {
            Err(status @ 502..=504) => self.on_failure(status),
            result => result,
        }
    }

    fn upstream_timeout(&mut self) {
        if let Some(selected) = self.selected.take() {
            selected.report(false, Instant::now());
        }
    }

    fn take_body_timeout(&mut self) -> Option<Arc<AtomicBool>> {
        self.body_timeout.take()
    }
}

impl Relay {
    fn on_failure(&mut self, status: u16) -> Result<ExchangePoll, u16> {
        let Some(selected) = self.selected.take() else {
            return Err(status);
        };
        let now = Instant::now();
        let group = selected.group.clone();
        // Retrying another origin consumes the same scarce local resources.
        // Drop also returns a half-open trial without a health verdict.
        if status == 503 {
            return Err(status);
        }
        selected.report(false, now);
        // Even one accepted byte (including a queued TLS write) commits the
        // request. Never replay an upload or an operation with side effects.
        if self.started || now >= self.setup_deadline {
            return Err(status);
        }
        self.socket = None;
        self.pending = Some((group, status));
        Ok(ExchangePoll::Yield)
    }

    fn select_pending(
        &mut self,
        group: Arc<Group>,
        status: u16,
    ) -> Result<Option<ExchangePoll>, u16> {
        let now = Instant::now();
        if now >= self.setup_deadline {
            return Err(504);
        }
        let next = match group.try_select(self.tried, now) {
            Ok(Some(selected)) => selected,
            Ok(None) => return Err(status),
            Err(Access::Failed) => return Err(503),
            Err(Access::Busy) => {
                self.pending = Some((group, status));
                return Ok(Some(ExchangePoll::Wait(Some(
                    now + Duration::from_millis(1),
                ))));
            }
        };
        let origin = group.nodes[next.index].clone();
        // The encoder recorded the exact span of the synthetic Host. Retain
        // all other header and body bytes, including buffered chunk framing.
        let old_len = self.origin.key.authority.len();
        self.head_len = self.head_len - old_len + origin.key.authority.len();
        if self.head_len > request::MAX_HEAD_BYTES {
            return Err(431);
        }
        self.output.splice(
            self.host_offset..self.host_offset + old_len,
            origin.key.authority.bytes(),
        );
        self.socket = None;
        self.origin = origin;
        self.tried |= 1u64 << next.index;
        self.dial = Dial::new(now, self.setup_deadline, next.eligible);
        self.selected = Some(next);
        Ok(None)
    }

    fn poll_once(
        &mut self,
        worker: &ExchangeContext,
        waker: &Waker,
        complete: bool,
    ) -> Result<ExchangePoll, u16> {
        if complete && !self.ended {
            match self.remaining {
                Some(0) => {}
                Some(_) => return Err(400),
                None => self.output.extend_from_slice(b"0\r\n\r\n"),
            }
            self.ended = true;
        }
        if let Some((group, status)) = self.pending.take() {
            if let Some(wait) = self.select_pending(group, status)? {
                return Ok(wait);
            }
        }
        if self.socket.is_none() {
            self.socket = self.dial.poll(&self.origin, self.poolable, worker, waker)?;
            if self.socket.is_none() {
                // DNS publication and TCP readiness wake the exchange. The
                // timer bounds the current attempt, including address fallback.
                return Ok(ExchangePoll::Wait(Some(self.dial.wake_at)));
            }
        }
        let socket = &mut self.socket.as_mut().expect("connected").connection;
        // Never enqueue request bytes before the reactor has authenticated
        // the peer. Handshake progress and deadlines use the same I/O waker.
        if !self.started
            && self.origin.tls.is_some()
            && !socket.tls_ready().map_err(gateway_error)?
        {
            return Ok(ExchangePoll::Wait(None));
        }
        let sent_all = complete
            && self.output.is_empty()
            && (self.origin.tls.is_none() || !socket.wants_write());
        // Read early rejections even when the upload is blocked, but never
        // accept a response before sending any part of the current request.
        let head = if self.started {
            let result = self.decoder.read_head(socket);
            // An early final head may arrive in several fragments. Remember
            // its first bytes even if the last CRLF follows a full upload.
            if !sent_all && self.decoder.has_partial_head() {
                self.poolable = false;
            }
            match result {
                Ok(head) => head,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => return Ok(ExchangePoll::Yield),
                Err(e) => return Err(gateway_error(e)),
            }
        } else {
            None
        };
        if let Some(head) = head {
            socket.set_interest(false, false);
            let mut selected = self.selected.take();
            if head.status >= 500 {
                if let Some(attempt) = selected.take() {
                    attempt.report(false, Instant::now());
                }
            }
            self.body_timeout = (selected.as_ref().is_some_and(Selection::managed)
                && !self.decoder.complete())
            .then(Arc::default);
            let body = UpstreamBody {
                selected,
                timeout: self.body_timeout.clone(),
                socket: self.socket.take(),
                return_to: (self.poolable && sent_all)
                    .then(|| (worker.upstreams.clone(), self.origin.key.clone())),
                decoder: std::mem::replace(&mut self.decoder, Decoder::new(false)),
            };
            return Ok(ExchangePoll::Ready {
                buffered_bytes: body.decoder.buffered_bytes(),
                response: StreamResponse::new(head.status, head.headers, head.length, body),
            });
        }
        // HTTP/2 and HTTP/3 can deliver trailers after the declared length.
        // Until the stream ends and they validate, withhold the byte that
        // completes the HTTP/1 request (the final header LF for an empty body).
        // Chunked requests already defer the terminating chunk until complete.
        let hold = self.defer_end && !self.ended && self.remaining == Some(0);
        let end = self.output.len() - usize::from(hold);
        if self.sent < end {
            match socket.write(&self.output[self.sent..end]) {
                Ok(n) if n > 0 => {
                    self.started = true;
                    self.sent += n;
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => return Ok(ExchangePoll::Yield),
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    socket.set_interest_once(true, true);
                    return Ok(ExchangePoll::Wait(None));
                }
                Err(e) if local_pressure(&e) => return Err(503),
                // The peer can close between the pool probe and our write.
                // Reconnect once only if the kernel accepted zero bytes.
                _ if self.dial.reused && !self.started => {
                    self.dial.reused = false;
                    self.socket = None;
                    return Ok(ExchangePoll::Yield);
                }
                Ok(_) => return Err(502),
                Err(e) => return Err(gateway_error(e)),
            }
            if self.sent < end {
                socket.set_interest_once(true, true);
                return Ok(ExchangePoll::Wait(None));
            }
            if !hold {
                self.output.clear();
                self.sent = 0;
            }
        }
        // A successful TLS write only queues plaintext. Drain ciphertext
        // before pulling another batch from the downstream request body.
        if self.origin.tls.is_some() {
            match socket.flush() {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    return Ok(ExchangePoll::Wait(None));
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => return Ok(ExchangePoll::Yield),
                Err(e) => return Err(gateway_error(e)),
            }
        }
        // A slow downstream may temporarily prevent the worker from polling
        // this exchange. Rearm on each wait, including fragmented heads.
        socket.set_interest_once(true, false);
        if complete {
            self.output = Vec::new();
            Ok(ExchangePoll::Wait(None))
        } else {
            Ok(ExchangePoll::Receive)
        }
    }
}

struct UpstreamBody {
    selected: Option<Selection>,
    timeout: Option<Arc<AtomicBool>>,
    socket: Option<Socket>,
    return_to: Option<(Arc<Pool>, Arc<PoolKey>)>,
    decoder: Decoder,
}

impl Read for UpstreamBody {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        let socket = &mut self.socket.as_mut().expect("active response").connection;
        let result = self.decoder.read_body(socket, out);
        if let Err(error) = &result {
            if !matches!(
                error.kind(),
                io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
            ) && !local_pressure(error)
            {
                if let Some(attempt) = self.selected.take() {
                    attempt.report(false, Instant::now());
                }
            }
        }
        // One wake suffices even if client flow control delays the next read.
        socket.set_interest_once(
            matches!(&result, Err(e) if e.kind() == io::ErrorKind::WouldBlock),
            false,
        );
        result
    }
}

impl Drop for UpstreamBody {
    fn drop(&mut self) {
        // The transport may drop without a final read for HEAD, zero length
        // and the last fixed-length block. Cancellation never implies EOF.
        if let Some(attempt) = self.selected.take() {
            if self.decoder.complete() {
                attempt.report(true, Instant::now());
            } else if self
                .timeout
                .as_ref()
                .is_some_and(|flag| flag.load(Ordering::Acquire))
            {
                attempt.report(false, Instant::now());
            }
        }
        if self.decoder.reusable() {
            if let (Some(socket), Some((pool, key))) = (self.socket.take(), self.return_to.take()) {
                pool.put(key, socket);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Version;
    use crate::v1::parser::{ParseLimits, parse_request};
    use std::net::TcpListener;

    #[test]
    fn local_pressure_does_not_retry_or_mark_a_backend_down() {
        let request = parse_request(
            b"GET / HTTP/1.1\r\nHost: edge.test\r\n\r\n",
            ParseLimits {
                max_header_bytes: 1024,
                max_body_bytes: 0,
            },
        )
        .unwrap()
        .unwrap()
        .request;
        let handler = ReverseProxyHandler::from_backends(
            &[
                ProxyBackend::new("127.0.0.1:80"),
                ProxyBackend::new("127.0.0.1:81"),
            ],
            None,
            None,
        )
        .unwrap();
        let mut exchange = handler.start(&request, false).unwrap();
        assert!(matches!(exchange.on_failure(503), Err(503)));
        assert!(exchange.pending.is_none());
        assert_eq!(
            handler
                .start(&request, false)
                .unwrap()
                .selected
                .unwrap()
                .eligible,
            2
        );
        assert_eq!(gateway_error(io::ErrorKind::OutOfMemory.into()), 503);
        #[cfg(unix)]
        for code in [
            libc::EMFILE,
            libc::ENFILE,
            libc::ENOBUFS,
            libc::ENOMEM,
            libc::EADDRNOTAVAIL,
            libc::ENOSPC,
        ] {
            assert_eq!(gateway_error(io::Error::from_raw_os_error(code)), 503);
        }
        #[cfg(windows)]
        assert_eq!(gateway_error(io::Error::from_raw_os_error(10049)), 503);
        assert_eq!(gateway_error(io::ErrorKind::AddrNotAvailable.into()), 502);
        assert_eq!(gateway_error(io::ErrorKind::ConnectionRefused.into()), 502);
        assert_eq!(gateway_error(io::ErrorKind::TimedOut.into()), 504);
    }

    #[test]
    fn cold_dns_wakes_the_relay_without_a_repeating_timer() {
        struct Notify(std::sync::mpsc::Sender<()>);
        impl std::task::Wake for Notify {
            fn wake(self: Arc<Self>) {
                let _ = self.0.send(());
            }
        }
        let (tx, rx) = std::sync::mpsc::channel();
        let waker = Waker::from(Arc::new(Notify(tx)));
        let worker = ExchangeContext::new(
            aeg_maia::net::Connector::new(),
            aeg_maia::timer::TimerService::new(),
            &crate::HttpConfig::default(),
        );
        let handler = ReverseProxyHandler::from_authority("localhost:80").unwrap();
        let request = parse_request(
            b"GET / HTTP/1.1\r\nHost: edge.test\r\n\r\n",
            ParseLimits {
                max_header_bytes: 1024,
                max_body_bytes: 0,
            },
        )
        .unwrap()
        .unwrap()
        .request;
        let mut exchange = handler.start(&request, false).unwrap();
        let ExchangePoll::Wait(Some(wake)) = exchange.poll(&worker, &waker, true).unwrap() else {
            panic!("expected a pending lookup");
        };
        assert_eq!(wake, exchange.dial.deadline);
        rx.recv_timeout(Duration::from_secs(3)).unwrap();
        assert!(worker.resolver.lookup("localhost", 80).unwrap().is_some());
    }

    #[test]
    fn forwarded_host_requires_a_restrictive_worker_policy_and_a_matching_authority() {
        let request = parse_request(
            b"POST / HTTP/1.1\r\nHost: Public.test:8080\r\nX-Forwarded-Host: forged\r\nx_forwarded_host: forged\r\n\r\n",
            ParseLimits {
                max_header_bytes: 1024,
                max_body_bytes: 0,
            },
        )
        .unwrap()
        .unwrap()
        .request;
        // A custom handler can delegate a different request to the proxy,
        // so recheck the actual authority even after the router's admission.
        for (hosts, expected) in [
            (None, false),
            (Some(vec!["*"]), false),
            (Some(vec!["public.test", "*"]), false),
            (Some(vec!["other.test"]), false),
            (Some(vec!["public.test:8081"]), false),
            (Some(vec!["public.test"]), true),
            (Some(vec!["PUBLIC.test:8080"]), true),
        ] {
            let handler = ReverseProxyHandler::from_authority("origin.test:80").unwrap();
            if let Some(hosts) = hosts {
                let worker = ExchangeContext::new(
                    aeg_maia::net::Connector::new(),
                    aeg_maia::timer::TimerService::new(),
                    &crate::HttpConfig {
                        allowed_hosts: hosts.into_iter().map(String::from).collect(),
                        ..Default::default()
                    },
                );
                handler.on_worker_start(&worker).unwrap();
            }
            for streaming in [false, true] {
                let relay = handler.start(&request, streaming).unwrap();
                let wire = std::str::from_utf8(&relay.output).unwrap();
                assert!(wire.contains("\r\nHost: origin.test:80\r\n"));
                assert!(!wire.contains("forged"));
                assert_eq!(wire.contains("Public.test:8080"), expected, "{wire}");
            }
        }
    }

    #[test]
    fn scheme_defaults_and_verification_identity_determine_reuse() {
        let default = Upstream::parse("HTTPS://Origin.Test", None).unwrap();
        assert!(default.tls.unwrap().verify);
        // This key comparison should also run in images without a root store.
        let policy = ProxyTlsConfig {
            verify: false,
            ..Default::default()
        };
        let https =
            ReverseProxyHandler::from_upstream("HTTPS://Origin.Test", Some(&policy)).unwrap();
        assert_eq!(https.group.nodes[0].key.authority, "origin.test:443");
        assert!(https.group.nodes[0].key.tls.is_some());
        let explicit =
            ReverseProxyHandler::from_upstream("origin.test:443", Some(&policy)).unwrap();
        assert_eq!(explicit.group.nodes[0].key, https.group.nodes[0].key);
        let plain = ReverseProxyHandler::from_authority("origin.test:443").unwrap();
        assert_ne!(plain.group.nodes[0].key, https.group.nodes[0].key);
        assert!(plain.group.nodes[0].tls.is_none());
        let http = ReverseProxyHandler::from_authority("http://[::1]").unwrap();
        assert_eq!(http.group.nodes[0].key.authority, "[::1]:80");
        assert!(http.group.nodes[0].key.tls.is_none());
        let absolute =
            ReverseProxyHandler::from_upstream("https://origin.test.", Some(&policy)).unwrap();
        assert_eq!(absolute.group.nodes[0].key.authority, "origin.test.:443");
        assert_eq!(
            absolute.group.nodes[0].key.tls,
            https.group.nodes[0].key.tls
        );
    }

    #[test]
    fn http2_and_http3_uploads_without_length_can_be_streamed_or_delegated_after_buffering() {
        let handler = ReverseProxyHandler::from_authority("localhost:80").unwrap();
        let mut request = parse_request(
            b"POST / HTTP/1.1\r\nHost: a\r\n\r\n",
            ParseLimits {
                max_header_bytes: 1024,
                max_body_bytes: 3,
            },
        )
        .unwrap()
        .unwrap()
        .request;
        for version in [Version::Http2, Version::Http3] {
            request.version = version;
            request.body.clear();
            let BodyMode::Exchange(mut relay) = handler.begin_body(&request).unwrap() else {
                panic!("missing relay")
            };
            relay.chunk(b"abc").unwrap();
            request.body = b"abc".to_vec();
            assert!(matches!(handler.respond(&request), Reply::Pending(_)));
        }
    }

    #[test]
    fn fixed_length_http2_and_http3_relays_defer_only_the_last_byte_until_validation() {
        let origin = TcpListener::bind("127.0.0.1:0").unwrap();
        origin.set_nonblocking(true).unwrap();
        let handler =
            ReverseProxyHandler::new(RemoteEndpoint::new(origin.local_addr().unwrap()).unwrap());
        let worker = ExchangeContext::new(
            aeg_maia::net::Connector::new(),
            aeg_maia::timer::TimerService::new(),
            &crate::HttpConfig::default(),
        );
        let drive = |relay: &mut dyn Exchange, complete| {
            let deadline = Instant::now() + Duration::from_secs(2);
            loop {
                assert!(Instant::now() < deadline);
                match relay.poll(&worker, Waker::noop(), complete).unwrap() {
                    ExchangePoll::Receive if !complete => break,
                    ExchangePoll::Wait(None) if complete => break,
                    ExchangePoll::Wait(_) => std::thread::sleep(Duration::from_millis(1)),
                    ExchangePoll::Yield => continue,
                    _ => panic!("unexpected relay state"),
                }
            }
        };
        for body in ["", "a", "abc"] {
            let wire = format!(
                "POST / HTTP/1.1\r\nHost: a\r\nContent-Length: {}\r\n\r\n{body}",
                body.len()
            );
            let mut request = parse_request(
                wire.as_bytes(),
                ParseLimits {
                    max_header_bytes: 1024,
                    max_body_bytes: 3,
                },
            )
            .unwrap()
            .unwrap()
            .request;
            request.body.clear();
            let send = |request: &Request, complete| {
                let BodyMode::Exchange(mut relay) = handler.begin_body(request).unwrap() else {
                    panic!("missing relay")
                };
                drive(&mut *relay, false);
                for byte in body.as_bytes().chunks(1) {
                    relay.chunk(byte).unwrap();
                    drive(&mut *relay, false);
                }
                // Repeat the poll while waiting for a possible trailer block.
                drive(&mut *relay, false);
                if complete {
                    drive(&mut *relay, true);
                }
                drop(relay);
                let (mut peer, _) = origin.accept().unwrap();
                peer.set_nonblocking(false).unwrap();
                peer.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
                let mut received = String::new();
                peer.read_to_string(&mut received).unwrap();
                received
            };
            let full = send(&request, false);
            assert!(full.contains(&format!("Content-Length: {}\r\n", body.len())));
            assert!(full.ends_with(&format!("\r\n\r\n{body}")));
            for version in [Version::Http2, Version::Http3] {
                request.version = version;
                assert_eq!(send(&request, false), &full[..full.len() - 1]);
                assert_eq!(send(&request, true), full);
            }
        }
    }

    #[test]
    fn custom_uploads_cannot_exceed_or_shorten_the_forwarded_length() {
        let handler = ReverseProxyHandler::from_authority("localhost:80").unwrap();
        let req = parse_request(
            b"POST / HTTP/1.1\r\nHost: a\r\nContent-Length: 3\r\n\r\nabc",
            ParseLimits {
                max_header_bytes: 1024,
                max_body_bytes: 3,
            },
        )
        .unwrap()
        .unwrap()
        .request;
        let BodyMode::Exchange(mut long) = handler.begin_body(&req).unwrap() else {
            panic!()
        };
        assert_eq!(long.chunk(b"abcd"), Err(400));
        let BodyMode::Exchange(mut short) = handler.begin_body(&req).unwrap() else {
            panic!()
        };
        short.chunk(b"a").unwrap();
        let worker = ExchangeContext::new(
            aeg_maia::net::Connector::new(),
            aeg_maia::timer::TimerService::new(),
            &crate::HttpConfig::default(),
        );
        assert!(matches!(short.poll(&worker, Waker::noop(), true), Err(400)));
    }

    #[test]
    fn respond_can_be_delegated_a_previously_buffered_upload() {
        // A wrapper can choose the proxy after its own buffered body checks.
        let origin = TcpListener::bind("127.0.0.1:0").unwrap();
        origin.set_nonblocking(true).unwrap();
        let handler =
            ReverseProxyHandler::new(RemoteEndpoint::new(origin.local_addr().unwrap()).unwrap());
        for (field, data, expected) in [
            ("Content-Length: 3", "abc", "abc"),
            (
                "Transfer-Encoding: chunked",
                "3\r\nabc\r\n0\r\n\r\n",
                "3\r\nabc\r\n0\r\n\r\n",
            ),
        ] {
            let wire = format!("POST / HTTP/1.1\r\nHost: example.org\r\n{field}\r\n\r\n{data}");
            let request = parse_request(
                wire.as_bytes(),
                ParseLimits {
                    max_header_bytes: 4096,
                    max_body_bytes: 1024,
                },
            )
            .unwrap()
            .unwrap()
            .request;
            let Reply::Pending(mut exchange) = handler.respond(&request) else {
                panic!()
            };
            let worker = ExchangeContext::new(
                aeg_maia::net::Connector::new(),
                aeg_maia::timer::TimerService::new(),
                &crate::HttpConfig::default(),
            );
            let deadline = Instant::now() + Duration::from_secs(2);
            loop {
                assert!(Instant::now() < deadline);
                match exchange.poll(&worker, Waker::noop(), true).unwrap() {
                    ExchangePoll::Wait(None) => break,
                    ExchangePoll::Wait(Some(_)) => std::thread::sleep(Duration::from_millis(1)),
                    ExchangePoll::Yield => continue,
                    _ => panic!("expected response wait"),
                }
            }
            let (mut peer, _) = origin.accept().unwrap();
            peer.set_nonblocking(false).unwrap();
            peer.set_read_timeout(Some(Duration::from_secs(1))).unwrap();
            drop(exchange);
            let mut received = String::new();
            peer.read_to_string(&mut received).unwrap();
            assert_eq!(received.split_once("\r\n\r\n").unwrap().1, expected);
        }
    }
}
