//! Transport-independent HTTP messages and strict authority validation.

use aeg_maia::net::TlsHandshakeInfo;
use std::borrow::Cow;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicUsize};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant, UNIX_EPOCH};

/// Size limit for inline, buffered responses. StreamResponse uses bounded reads.
pub const MAX_RESPONSE_BODY_BYTES: usize = 64 * 1024;
/// BodyMode::Buffer retains at most this many decoded upload bytes.
pub const MAX_BUFFERED_BODY_BYTES: usize = 1024 * 1024;
/// Maximum method length accepted by all HTTP versions and the router.
pub const MAX_METHOD_BYTES: usize = 32;
/// Maximum fields in a request, response or trailer section.
pub const MAX_HEADERS: usize = 64;
pub(crate) const MAX_RESPONSE_HEADER_BYTES: usize = 16 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Version {
    Http10,
    Http11,
    Http2,
    Http3,
}

impl Version {
    pub(crate) fn is_multiplexed(self) -> bool {
        matches!(self, Self::Http2 | Self::Http3)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Header {
    pub name: String,
    pub value: String,
}

/// A plain fixed-address listener shares one snapshot across connections.
/// Only PROXY-aware TCP connections have a connection-specific identity.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TcpMetadata {
    pub local_addr: Option<SocketAddr>,
    pub proxy_transport: Option<Arc<crate::ProxyTransport>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Request {
    /// Effective connection peer after the optional PROXY header, before XFF.
    pub peer_addr: Option<SocketAddr>,
    /// Shared TCP metadata. Absent on standalone requests and QUIC.
    pub tcp: Option<Arc<TcpMetadata>>,
    /// Effective client used for admission, including trusted proxy resolution.
    pub client_ip: Option<IpAddr>,
    /// Immutable, connection-scoped handshake snapshot; absent on plaintext HTTP.
    pub tls: Option<Arc<TlsHandshakeInfo>>,
    pub method: String,
    /// Encoded path and query (also for absolute targets), or `*` for OPTIONS.
    pub uri: String,
    pub version: Version,
    pub headers: Vec<Header>,
    /// Populated only in buffered mode after the complete message validates.
    pub body: Vec<u8>,
}

pub(crate) fn trailer_bytes(fields: &Vec<Header>) -> usize {
    fields.capacity() * size_of::<Header>()
        + fields
            .iter()
            .map(|h| h.name.capacity() + h.value.capacity())
            .sum::<usize>()
}

pub(crate) fn grpc_type(value: &str) -> bool {
    value
        .split(['+', ';'])
        .next()
        .is_some_and(|ty| ty.trim().eq_ignore_ascii_case("application/grpc"))
}

impl Request {
    /// The TCP destination after applying the optional PROXY header.
    pub fn local_addr(&self) -> Option<SocketAddr> {
        self.tcp.as_ref()?.local_addr
    }

    /// Connection identity, independent of any per-request XFF decision.
    pub fn proxy_transport(&self) -> Option<&Arc<crate::ProxyTransport>> {
        self.tcp.as_ref()?.proxy_transport.as_ref()
    }

    /// The actual socket peer, even when a PROXY sender supplied other endpoints.
    pub fn transport_peer_addr(&self) -> Option<SocketAddr> {
        self.proxy_transport()
            .and_then(|p| p.socket_endpoints)
            .map(|p| p.source)
            .or(self.peer_addr)
    }

    /// The actual TCP destination before a PROXY header was applied.
    pub fn transport_local_addr(&self) -> Option<SocketAddr> {
        self.proxy_transport()
            .and_then(|p| p.socket_endpoints)
            .map(|p| p.destination)
            .or_else(|| self.local_addr())
    }

    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|header| header.name.eq_ignore_ascii_case(name))
            .map(|header| header.value.as_str())
    }

    /// Effective Host, taken from the target authority for absolute-form requests.
    pub fn host(&self) -> Option<&str> {
        self.header("host")
    }

    /// The encoded path without the query, or `*` for server-wide OPTIONS.
    pub fn path(&self) -> &str {
        uri_path(&self.uri)
    }
}

fn uri_path(uri: &str) -> &str {
    uri.split_once('?').map_or(uri, |(path, _)| path)
}

/// One HTTP request, from the first handler callback through the final response.
/// Each pipelined request or multiplexed stream owns a separate context.
/// Read request fields directly (e.g. `ctx.method`) or borrow `&ctx.request`.
pub struct HttpContext {
    pub request: Request,
    /// Server-generated ID used for the response and access log. The incoming
    /// X-Request-Id header, if supplied, is just a client-provided header.
    pub request_id: String,
    // Retain the selected route across a fragmented upload without re-routing.
    pub(crate) upload_handler: Option<Arc<dyn Handler>>,
    pub(crate) phases: Option<Box<crate::phase::RequestState>>,
    access_timer: Option<AccessTimer>,
    // The router checks SNI before pinning an upload handler, while public
    // transport fields still follow the validate_head callback contract.
    pub(crate) pending_tls: Option<Arc<TlsHandshakeInfo>>,
    // A custom module handler may delegate to an unbound Router. Only that
    // path needs to pass the accepting listener through the callback.
    pub(crate) routing_listener: OnceLock<Arc<str>>,
    pub(crate) response_headers: OnceLock<Arc<crate::response::HeaderRules>>,
}

impl std::fmt::Debug for HttpContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpContext")
            .field("request_id", &self.request_id)
            .field("version", &self.version)
            .finish_non_exhaustive()
    }
}

impl std::ops::Deref for HttpContext {
    type Target = Request;

    fn deref(&self) -> &Request {
        &self.request
    }
}

impl HttpContext {
    /// Wrap a parsed request for direct dispatch to a router or handler.
    pub fn new(request: Request, request_id: String) -> Self {
        Self {
            request,
            request_id,
            upload_handler: None,
            phases: None,
            access_timer: None,
            pending_tls: None,
            routing_listener: OnceLock::new(),
            response_headers: OnceLock::new(),
        }
    }

    /// Commit phases and logging once at the response head. A concurrent
    /// upload still needs its original Trailer declarations for validation.
    pub(crate) fn take_for_duplex_log(&mut self) -> Self {
        let remaining = Request {
            version: self.version,
            headers: self
                .headers
                .iter()
                .filter(|h| h.name.eq_ignore_ascii_case("trailer"))
                .cloned()
                .collect(),
            peer_addr: None,
            tcp: None,
            client_ip: None,
            tls: None,
            method: String::new(),
            uri: String::new(),
            body: Vec::new(),
        };
        std::mem::replace(self, Self::new(remaining, String::new()))
    }

    pub(crate) fn routing_sni(&self) -> Option<&str> {
        self.tls
            .as_ref()
            .or(self.pending_tls.as_ref())?
            .server_name
            .as_deref()
    }

    /// Only the buffered body can grow after the head has been admitted.
    pub(crate) fn head_bytes(&self) -> usize {
        let bytes = self.method.capacity()
            + self.uri.capacity()
            + self.request_id.capacity()
            + self.headers.capacity() * size_of::<Header>()
            + self
                .headers
                .iter()
                .map(|h| h.name.capacity() + h.value.capacity())
                .sum::<usize>();
        bytes.saturating_add(self.phases.as_ref().map_or(0, |state| state.bytes()))
    }

    pub(crate) fn prepare_upload(&mut self, handler: &dyn Handler) -> Result<(), u16> {
        self.upload_handler = handler.prepare_upload(self)?;
        Ok(())
    }

    pub(crate) fn clear_upload(&mut self) {
        self.upload_handler = None;
    }

    pub(crate) fn has_phase_reply(&self) -> bool {
        self.phases
            .as_ref()
            .is_some_and(|state| state.reply.is_some())
    }

    pub(crate) fn take_phase_reply(&mut self) -> Option<Reply> {
        self.phases
            .as_mut()?
            .reply
            .take()
            .map(|reply| reply.into_inner().unwrap())
    }

    pub(crate) fn begin_body(
        &mut self,
        handler: &dyn Handler,
        length: Option<usize>,
    ) -> Result<BodyMode, u16> {
        if self.has_phase_reply() {
            return Ok(BodyMode::Discard);
        }
        let mode = self
            .upload_handler
            .as_deref()
            .unwrap_or(handler)
            .begin_body(self)?;
        if length.is_some_and(|n| n > mode.body_limit()) {
            return Err(413);
        }
        // Sinks and exchanges own the rest of the upload.
        if matches!(mode, BodyMode::Stream(_) | BodyMode::Exchange(_)) {
            self.clear_upload();
        }
        Ok(mode)
    }

    pub(crate) fn finish_multiplexed(
        &mut self,
        handler: &dyn Handler,
        mode: BodyMode,
    ) -> crate::handlers::Multiplexed {
        if let Some(reply) = self.finish_upload(mode) {
            return crate::handlers::Multiplexed::Ordinary(reply);
        }
        self.upload_handler
            .take()
            .as_deref()
            .unwrap_or(handler)
            .respond_multiplexed(self)
    }

    pub(crate) fn finish_http1(
        &mut self,
        handler: &dyn Handler,
        mode: BodyMode,
        payload: &mut Option<crate::cache::StoredBody>,
    ) -> Reply {
        if let Some(reply) = self.finish_upload(mode) {
            return reply;
        }
        self.upload_handler
            .take()
            .as_deref()
            .unwrap_or(handler)
            .respond_http1(self, payload)
    }

    fn finish_upload(&mut self, mode: BodyMode) -> Option<Reply> {
        if let Some(reply) = self.take_phase_reply() {
            return Some(reply);
        }
        match mode {
            BodyMode::Stream(sink) => Some(sink.finish(self)),
            BodyMode::Exchange(exchange) => Some(Reply::Pending(exchange)),
            BodyMode::Buffer | BodyMode::Discard => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Response {
    pub status: u16,
    pub headers: Vec<Header>,
    /// Immutable representation shared by static routes. HEAD uses only its length.
    pub body: Arc<[u8]>,
}

impl Response {
    /// An empty response with no application headers.
    pub fn empty(status: u16) -> Self {
        Self {
            status,
            headers: Vec::new(),
            body: Default::default(),
        }
    }
}

/// The worker pulls at most 8 KiB per read. Short synchronous replies and
/// [already buffered HTTP/1 bodies](Http1BodyHint::Complete) can share the
/// header write. Subsequent reads wait for the preceding block to drain.
/// Sources must return promptly. EOF completes an unknown-length stream. A read
/// error (including WouldBlock) or early EOF on a fixed-length body aborts it.
/// Only a reader returned through [`ExchangePoll::Ready`] may wait for readiness.
pub struct StreamResponse {
    pub status: u16,
    pub headers: Vec<Header>,
    /// None selects connection-delimited HTTP/1.0, chunked HTTP/1.1,
    /// HTTP/2 END_STREAM or HTTP/3 stream FIN.
    pub length: Option<u64>,
    pub reader: Box<dyn std::io::Read + Send>,
}

impl StreamResponse {
    pub fn new(
        status: u16,
        headers: Vec<Header>,
        length: Option<u64>,
        reader: impl std::io::Read + Send + 'static,
    ) -> Self {
        Self {
            status,
            headers,
            length,
            reader: Box::new(reader),
        }
    }
}

/// A final handler result. The transport generates framing and request IDs.
pub enum Reply {
    Buffered(Response),
    Stream(StreamResponse),
    /// A bodyless or completed request whose handler still needs worker I/O.
    Pending(Box<dyn Exchange>),
}

impl From<Response> for Reply {
    fn from(response: Response) -> Self {
        Self::Buffered(response)
    }
}

impl From<StreamResponse> for Reply {
    fn from(response: StreamResponse) -> Self {
        Self::Stream(response)
    }
}

/// Select how the current request consumes its framed body.
#[derive(Default)]
pub enum BodyMode {
    /// Pass a complete body to respond, limited to 1 MiB and max_body_bytes.
    #[default]
    Buffer,
    /// Validate framing and count bytes, then call respond with an empty body.
    Discard,
    /// Deliver decoded entity bytes incrementally, up to max_body_bytes.
    Stream(Box<dyn BodySink>),
    /// A nonblocking consumer which can suspend client reads between batches.
    Exchange(Box<dyn Exchange>),
}

/// Per-request work driven on the owning worker. The parser delivers at most
/// one receive batch between polls. Returning Wait applies backpressure to the
/// client without blocking the worker. Drop cancels the operation.
pub trait Exchange: Send {
    /// Receive a nonempty, decoded upload fragment.
    fn chunk(&mut self, bytes: &[u8]) -> Result<(), u16>;

    /// Validated trailing fields, separate from the original head. Called
    /// after the last chunk and before polling with complete = true.
    fn trailers(&mut self, _fields: Vec<Header>) -> Result<(), u16> {
        Ok(())
    }

    /// After Ready, transfer the remaining upload to the transport. Its
    /// final Receive acknowledges a drained, complete upload. It must never
    /// return a second response. Dropping either side cancels pending I/O.
    #[doc(hidden)]
    fn take_upload(&mut self) -> Option<Box<dyn Exchange>> {
        None
    }

    /// Forward this together with the response reader through wrappers.
    #[doc(hidden)]
    fn take_response_trailers(&mut self) -> Option<crate::ResponseTrailers> {
        None
    }

    // Only opt in when a drained exchange can consume larger decoded
    // batches. Existing handlers retain the normal 8 KiB receive limit.
    #[cfg(any(windows, target_os = "linux"))]
    #[doc(hidden)]
    fn large_http1_uploads(&self) -> bool {
        false
    }

    // After Receive, allow one full HTTP/2 DATA frame when the
    // transport has enough buffer credit. Other sinks retain 8 KiB.
    #[doc(hidden)]
    fn large_http2_uploads(&self) -> bool {
        false
    }

    /// Progress once. `complete` becomes true after the last validated byte
    /// (including any trailers). An early reply normally stops the upload.
    /// A proxy can hand off its write side to continue while the reader runs.
    fn poll(
        &mut self,
        worker: &crate::ExchangeContext,
        waker: &std::task::Waker,
        complete: bool,
    ) -> Result<ExchangePoll, u16>;

    /// Use the upstream response timeout after upload completion and while
    /// waiting for body data. Such waits do not measure client write speed.
    fn uses_proxy_timeouts(&self) -> bool {
        false
    }

    /// Override the worker's response timeout when `uses_proxy_timeouts` is
    /// enabled. Wrappers must forward both methods to the same exchange.
    fn proxy_response_timeout_ms(&self) -> Option<u64> {
        None
    }

    /// A bounded cache lookup can defer starting the final head timeout.
    /// Once origin work starts, keep this time fixed across all polls.
    #[doc(hidden)]
    fn response_wait_start(&self, completed: Instant) -> Instant {
        completed
    }

    /// A proxy exchange that never returns its socket to the HTTP idle
    /// pool can keep the client's one-shot watch even under pool pressure.
    #[doc(hidden)]
    fn independent_of_http_pool(&self) -> bool {
        false
    }

    /// The transport timed out while waiting for this exchange. This is
    /// distinct from a client disconnect or an admission limit.
    fn upstream_timeout(&mut self) {}

    /// After upstream_timeout, optionally supply a complete cached response
    /// while the transport is still waiting for a final head. The reader
    /// must be synchronous and its storage must already be accounted for.
    #[doc(hidden)]
    fn take_timeout_response(&mut self) -> Option<StreamResponse> {
        None
    }

    /// Immediately after accepting [`ExchangePoll::Ready`], the transport takes
    /// this optional flag once. Share an initially false flag with the response
    /// reader. Before dropping the reader, the transport sets it to true with
    /// Release ordering only if a response deadline expired while waiting for
    /// that reader. Client write stalls, cancellation and shutdown leave it false.
    fn take_body_timeout(&mut self) -> Option<Arc<AtomicBool>> {
        None
    }

    /// Like [`Exchange::poll`], with an optional hint for the HTTP/1 reader
    /// returned by [`ExchangePoll::Ready`]. Forward this call and its hint
    /// together. Wrappers forwarding only `poll` keep a fixed buffer charge.
    fn poll_http1(
        &mut self,
        worker: &crate::ExchangeContext,
        waker: &std::task::Waker,
        complete: bool,
        _hint: &mut Option<Http1BodyHint>,
    ) -> Result<ExchangePoll, u16> {
        self.poll(worker, waker, complete)
    }

    // The Windows TLS driver can own a proxy prefix, but must keep file
    // transfers on the reader path and feed every byte through the TLS stream.
    #[cfg(windows)]
    #[doc(hidden)]
    fn poll_tls_http1(
        &mut self,
        worker: &crate::ExchangeContext,
        waker: &std::task::Waker,
        hint: &mut Option<Http1BodyHint>,
        _body: &mut Option<Vec<u8>>,
    ) -> Result<ExchangePoll, u16> {
        self.poll_http1(worker, waker, true, hint)
    }

    // The connection already holds a small, reusable buffer charge. An
    // optional file read can use it even if the global free-space hint is
    // temporarily unavailable. The driver still checks actual retention.
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[doc(hidden)]
    fn http1_static_credit(&mut self) {}

    // Only the native plaintext transport opts in. Cache fills and
    // wrappers keep their reader unless they explicitly support this path.
    #[cfg(target_os = "linux")]
    #[doc(hidden)]
    fn allow_small_sendfile(&mut self) {}

    // On Ready, the plaintext driver can take a pinned file or a fixed
    // response prefix. The reader supplies the remainder. Wrappers
    // implementing only poll_http1 retain their complete reader.
    #[cfg(any(target_os = "linux", target_os = "macos", windows))]
    #[doc(hidden)]
    fn poll_plain_http1(
        &mut self,
        worker: &crate::ExchangeContext,
        waker: &std::task::Waker,
        hint: &mut Option<Http1BodyHint>,
        _file: &mut Option<Box<crate::static_files::Transfer>>,
        _body: &mut Option<Vec<u8>>,
    ) -> Result<ExchangePoll, u16> {
        self.poll_http1(worker, waker, true, hint)
    }

    // Allow a pending source to keep small bodies on the reader path and
    // veto storage when decoding reveals information not in the final headers.
    #[doc(hidden)]
    fn prepare_cache(&mut self, _veto: Arc<AtomicBool>) {}

    /// Heap buffer capacity to charge against the shared HTTP buffer budget.
    fn buffered_bytes(&self) -> usize;
}

/// Optional HTTP/1 scheduling and accounting for an asynchronous reader.
pub enum Http1BodyHint {
    /// The complete fixed-length body is already buffered. The transport
    /// may read it in one call before sending the head. A short read fails.
    Complete,
    /// Before growing, store the new total retained capacity in this cell
    /// and return Interrupted. The next read grants the requested capacity.
    /// If the reservation fails the transport drops the reader instead.
    Grow(Arc<AtomicUsize>),
}

#[cfg(windows)]
impl Http1BodyHint {
    // A Vec<u8> cannot have this capacity. Reserve this internal signal for
    // the proxy reader on a successful read. A custom reader may initialize
    // Grow to zero, return some data, and request capacity on a later read.
    pub(crate) const PREFIX_RELEASED: usize = usize::MAX;
}

pub enum ExchangePoll {
    /// All queued upload data has drained. Read another client batch.
    Receive,
    /// Registered for a network wake, or for a timer at the given instant.
    Wait(Option<std::time::Instant>),
    /// Made progress but exhausted this turn's work budget.
    Yield,
    /// A final response. Its nonblocking reader must arm the supplied waker
    /// before returning WouldBlock. Report retained input buffer capacity.
    Ready {
        response: StreamResponse,
        buffered_bytes: usize,
    },
}

/// Per-upload state. Callbacks execute synchronously on the worker and must be
/// bounded. A rejected, malformed or interrupted upload drops the sink without
/// calling finish. Defer committing side effects until finish.
pub trait BodySink: Send {
    /// Accept one nonempty slice, or reject with a 4xx/5xx status and close.
    fn chunk(&mut self, bytes: &[u8]) -> Result<(), u16>;

    /// Called once after successful framing, including trailer validation.
    /// The request contains headers and transport metadata with an empty body.
    fn finish(self: Box<Self>, ctx: &HttpContext) -> Reply;
}

pub trait Handler: Send + Sync {
    /// Bind a router returned by a module factory to its accepting listener.
    /// Ordinary handlers can be shared as-is.
    #[doc(hidden)]
    fn bind_listener(&self, _key: Option<&str>) -> Result<Option<Arc<dyn Handler>>, String> {
        Ok(None)
    }

    /// Whether this listener publishes a WebSocket route.
    #[doc(hidden)]
    fn websocket_enabled(&self, config: &crate::HttpConfig) -> bool {
        config.has_websocket_routes()
    }

    // The outer worker dispatcher enforces policy before module callbacks.
    #[doc(hidden)]
    fn check_target(&self, _ctx: &HttpContext) -> Result<(), u16> {
        Ok(())
    }
    #[doc(hidden)]
    fn select_target(&self, _ctx: &HttpContext) -> Result<Option<Arc<dyn Handler>>, u16> {
        Ok(None)
    }

    // The worker can retain the validated site until the Routing phase.
    // Custom dispatchers retain the separate check_target/select_target calls.
    #[doc(hidden)]
    fn phase_target(
        &self,
        ctx: &HttpContext,
    ) -> Result<Option<crate::router::PhaseTarget<'_>>, u16> {
        self.check_target(ctx)?;
        Ok(None)
    }

    // Only built-in handlers may opt into representation-specific cache keys.
    #[doc(hidden)]
    fn cache_kind(&self) -> crate::handlers::CacheKind {
        crate::handlers::CacheKind::Ordinary
    }

    // A handshake can produce a final rejection (e.g. 426) before the
    // websocket callback. Dispatchers pin the response rules at this point.
    #[doc(hidden)]
    fn validate_websocket_head(&self, ctx: &HttpContext) -> Result<(), u16> {
        self.validate_head(ctx)
    }

    /// Accept an HTTP/1.1 WebSocket Upgrade or an HTTP/2 or HTTP/3 extended
    /// CONNECT, or reject it with a 4xx or 5xx response. The GET route handles
    /// both, with the original GET or CONNECT method visible in the context.
    /// Check application permissions here before constructing session state.
    fn websocket(&self, _ctx: &HttpContext) -> Result<crate::websocket::Upgrade, Response> {
        Err(Response::empty(501))
    }

    /// Register worker-local background work before the listener starts serving.
    /// Composite handlers should forward this to their children.
    fn on_worker_start(&self, _worker: &crate::ExchangeContext) -> Result<(), String> {
        Ok(())
    }

    /// Validate an upload and optionally pin its handler until the
    /// message is complete. The default preserves the current handler and
    /// callback order. A dispatcher may return its already validated child.
    fn prepare_upload(&self, ctx: &HttpContext) -> Result<Option<Arc<dyn Handler>>, u16> {
        self.validate_head(ctx)?;
        Ok(None)
    }

    /// Check a syntactically valid request before receiving a framed body.
    /// The request ID is available here. The body and transport metadata are
    /// populated later. Keep this check side-effect free.
    fn validate_head(&self, _ctx: &HttpContext) -> Result<(), u16> {
        Ok(())
    }

    /// Called after admission and validation, before any 100 Continue. Peer,
    /// effective client and TLS metadata are available. Err rejects the upload.
    fn begin_body(&self, _ctx: &HttpContext) -> Result<BodyMode, u16> {
        Ok(BodyMode::Buffer)
    }

    // A streamed cache hit can lend its entire body to the HTTP/1 driver.
    // Forward payload and reply together, keeping the cache charge pinned.
    #[doc(hidden)]
    fn respond_http1(
        &self,
        ctx: &HttpContext,
        _payload: &mut Option<crate::cache::StoredBody>,
    ) -> Reply {
        self.respond(ctx)
    }

    // Preserve the public respond contract for custom handlers. Built-in
    // dispatchers can forward an immutable route body without a boxed reader.
    #[doc(hidden)]
    fn respond_multiplexed(&self, ctx: &HttpContext) -> crate::handlers::Multiplexed {
        crate::handlers::Multiplexed::Ordinary(self.respond(ctx))
    }

    /// Override for a streamed response. A streaming upload uses BodySink::finish
    /// instead. Existing bounded handlers can implement handle alone.
    fn respond(&self, ctx: &HttpContext) -> Reply {
        self.handle(ctx).into()
    }

    fn handle(&self, _ctx: &HttpContext) -> Response {
        Response {
            status: 404,
            headers: Vec::new(),
            body: Default::default(),
        }
    }
}

/// RFC HTTP token: nonempty ASCII tchar sequence.
pub fn is_token(value: &str) -> bool {
    !value.is_empty() && crate::byteclass::all(value.as_bytes(), crate::byteclass::Class::Token)
}

/// Empty and UTF-8 values are permitted, as is horizontal tab (HTTP field OWS).
pub fn valid_header_value(value: &str) -> bool {
    crate::byteclass::all(value.as_bytes(), crate::byteclass::Class::HeaderValue)
}

// HTTP2-Settings is specific to HTTP/1 upgrades. HTTP/2 and HTTP/3 fields cannot
// include leading or trailing whitespace (RFC 9113 §8.2.1).
pub(crate) fn valid_h2_h3_field(name: &str, value: &str) -> bool {
    !name.eq_ignore_ascii_case("http2-settings")
        && !value.starts_with([' ', '\t'])
        && !value.ends_with([' ', '\t'])
        && valid_header_value(value)
}

/// Exclude routing, framing, authentication and content metadata from trailers.
pub fn forbidden_trailer(name: &str) -> bool {
    ["content-", "proxy-", "x-forwarded-"].iter().any(|prefix| {
        name.get(..prefix.len())
            .is_some_and(|s| s.eq_ignore_ascii_case(prefix))
    }) || [
        "host",
        "connection",
        "transfer-encoding",
        "trailer",
        "te",
        "upgrade",
        "keep-alive",
        "expect",
        "authorization",
        "www-authenticate",
        "authentication-info",
        "cookie",
        "set-cookie",
        "cache-control",
        "range",
        "if-range",
        "max-forwards",
        "forwarded",
        "origin",
        "referer",
        "if-match",
        "if-none-match",
        "if-modified-since",
        "if-unmodified-since",
    ]
    .iter()
    .any(|field| name.eq_ignore_ascii_case(field))
}

pub(crate) fn forbidden_response_header(name: &str) -> bool {
    [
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
}

// Generated fields only live on the encoding thread. Share the formatted
// value across replies without allocating or borrowing the cache while writing.
#[derive(Default)]
struct DateCache {
    second: u64,
    value: Rc<str>,
}

impl DateCache {
    fn at(&mut self, second: u64) -> Rc<str> {
        // HTTP dates have one-second resolution. Also refresh on clock rollback.
        if self.value.is_empty() || self.second != second {
            self.value = http_date(second).into();
            self.second = second;
        }
        self.value.clone()
    }
}

pub(crate) fn current_http_date() -> Rc<str> {
    let seconds = crate::clock::wall_time()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    thread_local! {
        static DATE: std::cell::RefCell<DateCache> = std::cell::RefCell::default();
    }
    DATE.with_borrow_mut(|cache| cache.at(seconds))
}

// Gregorian civil date conversion: no libc/local timezone, locks, or I/O.
pub(crate) fn http_date(seconds: u64) -> String {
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Authority {
    /// Lowercase DNS name (without a trailing dot), or canonical unbracketed IP.
    pub host: String,
    pub port: Option<u16>,
}

/// Parse an ASCII Host authority without DNS resolution or any other I/O.
/// IPv6 literals must be bracketed, and explicitly supplied ports are nonzero.
pub fn parse_authority(value: &str) -> Result<Authority, String> {
    let parsed = parse_authority_ref(value)?;
    Ok(Authority {
        host: parsed.host.into_owned(),
        port: parsed.port,
    })
}

/// Keep the original header storage for transient policy and forwarding checks.
pub(crate) struct AuthorityRef<'a> {
    pub host: Cow<'a, str>,
    pub port: Option<u16>,
}

pub(crate) fn parse_authority_ref(value: &str) -> Result<AuthorityRef<'_>, String> {
    if is_normalized_dns_name(value) {
        return Ok(AuthorityRef {
            host: Cow::Borrowed(value),
            port: None,
        });
    }
    parse_general_authority(value)
}

// A bare lowercase name is checked at parsing, routing and forwarding. Validate
// it in one pass. Requiring a letter leaves all numeric literals to the IP parser.
fn is_normalized_dns_name(value: &str) -> bool {
    if value.len() > 253 {
        return false;
    }
    let bytes = value.as_bytes();
    let valid_end = |label: &[u8]| (1..=63).contains(&label.len()) && !label.ends_with(b"-");
    let mut start = 0;
    let mut has_letter = false;
    for (i, &byte) in bytes.iter().enumerate() {
        match byte {
            b'a'..=b'z' => has_letter = true,
            b'0'..=b'9' => {}
            b'-' if i > start => {}
            b'.' if valid_end(&bytes[start..i]) => start = i + 1,
            _ => return false,
        }
    }
    has_letter && valid_end(&bytes[start..])
}

fn parse_general_authority(value: &str) -> Result<AuthorityRef<'_>, String> {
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
        return Ok(AuthorityRef {
            host: Cow::Owned(host),
            port,
        });
    }
    let (host, port) = match value.split_once(':') {
        Some((host, suffix)) => (host, Some(port(suffix)?)),
        None => (value, None),
    };
    let host = host.strip_suffix('.').unwrap_or(host);
    if host.is_empty() || host.len() > 253 {
        return Err("authority host must contain 1 to 253 ASCII characters".into());
    }
    // Do not interpret malformed dotted numeric IP literals as DNS names.
    if host.contains('.')
        && host
            .bytes()
            .all(|byte| byte.is_ascii_digit() || byte == b'.')
    {
        // Ipv4Addr accepts only canonical decimal octets. The original
        // spelling is already normalized once a trailing dot is removed.
        if host.parse::<Ipv4Addr>().is_err() {
            return Err("invalid IPv4 authority".into());
        }
        return Ok(AuthorityRef {
            host: Cow::Borrowed(host),
            port,
        });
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
    Ok(AuthorityRef {
        host: if host.bytes().any(|byte| byte.is_ascii_uppercase()) {
            Cow::Owned(host.to_ascii_lowercase())
        } else {
            Cow::Borrowed(host)
        },
        port,
    })
}

/// Request facts captured by the transport, not inferred or fabricated by logging.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccessLog {
    /// Effective peer, including for failures before HTTP headers validate.
    pub peer_addr: Option<SocketAddr>,
    /// Effective TCP destination. Absent on standalone requests and QUIC.
    pub local_addr: Option<SocketAddr>,
    /// Effective IP for this request, falling back to the peer before a valid head.
    pub client_ip: Option<IpAddr>,
    pub tls: Option<Arc<TlsHandshakeInfo>>,
    pub http_host: Option<String>,
    pub request_id: String,
    /// First request data through final response head commitment.
    pub request_time: Option<Duration>,
    /// Proxy dispatch through that same commitment, including retries.
    pub upstream_response_time: Option<Duration>,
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
    /// Derive the path from the same bounded target, even when query logging is enabled.
    pub fn path(&self) -> Option<&str> {
        self.uri.as_deref().map(uri_path)
    }

    /// Snapshot a borrowed request using the default log policy. The worker
    /// can instead move selected fields out of a completed request.
    pub fn from_request(request: &Request, request_id: String, status: u16) -> Self {
        let http_host = request
            .host()
            .map(|v| bounded_field(v.to_owned(), MAX_LOG_HOST_BYTES));
        let uri = log_target(&request.uri, false);
        let request_url = http_host
            .as_ref()
            .map(|host| request_url(request.tls.is_some(), host, uri));
        Self {
            peer_addr: request.peer_addr,
            local_addr: request.tcp.as_ref().and_then(|t| t.local_addr),
            client_ip: request.client_ip,
            tls: request.tls.clone(),
            http_host,
            request_id,
            request_time: None,
            upstream_response_time: None,
            uri: Some(uri.to_owned()),
            request_url,
            method: Some(bounded_field(request.method.clone(), MAX_METHOD_BYTES)),
            status,
        }
    }
}

// Keep room for other fields within the logger's 4096-byte line limit.
const MAX_LOG_URI_BYTES: usize = 1024;
const MAX_LOG_HOST_BYTES: usize = 512;

fn bounded_field(mut value: String, limit: usize) -> String {
    if value.len() > limit {
        value.truncate(log_prefix(&value, limit - 3).len());
        value.push_str("...");
        value.shrink_to_fit();
    }
    value
}

fn log_prefix(value: &str, limit: usize) -> &str {
    let mut end = value.len().min(limit);
    while !value.is_char_boundary(end) {
        end -= 1;
    }
    &value[..end]
}

fn log_target(uri: &str, include_query: bool) -> &str {
    let target = log_prefix(uri, MAX_LOG_URI_BYTES);
    if include_query {
        target
    } else {
        uri_path(target)
    }
}

fn request_url(tls: bool, host: &str, uri: &str) -> String {
    let uri = if uri == "*" { "" } else { uri };
    let prefix = if tls { "https://" } else { "http://" };
    let len = prefix.len() + host.len() + uri.len();
    let mut url = String::with_capacity(len.min(MAX_LOG_URI_BYTES));
    for part in [prefix, host, uri] {
        let remaining = MAX_LOG_URI_BYTES - url.len();
        url.push_str(log_prefix(part, remaining));
        if part.len() >= remaining {
            break;
        }
    }
    url
}

/// Plan string and timing capture once per worker. Addresses, request ID and the shared
/// TLS handle already belong to the request and need no additional allocation.
#[derive(Clone, Copy, Default)]
pub(crate) struct AccessFields {
    host: bool,
    method: bool,
    path: bool,
    uri: bool,
    url: bool,
    pub(crate) request_time: bool,
    upstream_response_time: bool,
}

/// Handlers receive a shared context. Record the first accepted upstream
/// exchange once, even when retries or middleware wrap its polling.
#[derive(Clone)]
struct AccessTimer {
    started: Instant,
    upstream: Option<OnceLock<UpstreamStart>>,
}

#[derive(Clone)]
enum UpstreamStart {
    Direct(Instant),
    Deferred(Arc<OnceLock<Instant>>),
}

impl HttpContext {
    // Only a deferred foreground lookup needs to share the start time with
    // the transport. Background refreshes keep their independent context.
    pub(crate) fn share_upstream_timer(&self, deferred: &mut Self) {
        if let Some(upstream) = self.access_timer.as_ref().and_then(|t| t.upstream.as_ref()) {
            upstream.get_or_init(|| UpstreamStart::Deferred(Arc::default()));
            deferred.access_timer = self.access_timer.clone();
        }
    }

    pub(crate) fn start_upstream(&self) {
        if let Some(upstream) = self.access_timer.as_ref().and_then(|t| t.upstream.as_ref()) {
            if let UpstreamStart::Deferred(start) =
                upstream.get_or_init(|| UpstreamStart::Direct(Instant::now()))
            {
                start.get_or_init(Instant::now);
            }
        }
    }
}

impl AccessFields {
    pub(crate) fn start(self, ctx: &mut HttpContext, config: &crate::HttpConfig, started: Instant) {
        if config.access_log && (self.request_time || self.upstream_response_time) {
            ctx.access_timer = Some(AccessTimer {
                started,
                upstream: self.upstream_response_time.then(OnceLock::new),
            });
        }
    }

    pub(crate) fn elapsed(self, ctx: &HttpContext) -> (Option<Duration>, Option<Duration>) {
        let Some(timer) = &ctx.access_timer else {
            return (None, None);
        };
        let upstream = match timer.upstream.as_ref().and_then(OnceLock::get) {
            Some(UpstreamStart::Direct(start)) => Some(start),
            Some(UpstreamStart::Deferred(start)) => start.get(),
            None => None,
        };
        if !self.request_time && upstream.is_none() {
            return (None, None);
        }
        let now = Instant::now();
        (
            self.request_time
                .then(|| now.saturating_duration_since(timer.started)),
            upstream.map(|&start| now.saturating_duration_since(start)),
        )
    }

    pub(crate) const ALL: Self = Self {
        host: true,
        method: true,
        path: true,
        uri: true,
        url: true,
        request_time: true,
        upstream_response_time: true,
    };

    pub(crate) fn for_logger(logger: &aeg_maia::logging::Logger) -> Self {
        let mut fields = Self::default();
        for name in logger.module_fields() {
            match name {
                "http_host" => fields.host = true,
                "http_method" => fields.method = true,
                "path" => fields.path = true,
                "uri" => fields.uri = true,
                "request_url" => fields.url = true,
                "request_time" => fields.request_time = true,
                "upstream_response_time" => fields.upstream_response_time = true,
                // Third-party getters may inspect arbitrary AccessLog fields.
                _ if !crate::VARIABLES.contains(&name) => return Self::ALL,
                _ => {}
            }
        }
        fields
    }

    /// No further handler callbacks can observe this completed request.
    /// Keep the method for HEAD framing and the facts the log still needs.
    pub(crate) fn retain_for_response(self, ctx: &mut HttpContext, config: &crate::HttpConfig) {
        let request = &mut ctx.request;
        request.body = Vec::new();
        if config.access_log && (self.host || self.url) {
            request
                .headers
                .retain(|h| h.name.eq_ignore_ascii_case("host"));
            request.headers.shrink_to_fit();
        } else {
            request.headers = Vec::new();
        }
        if !config.access_log || !(self.path || self.uri || self.url) {
            request.uri = String::new();
        } else {
            let query = config.access_log_include_query && (self.uri || self.url);
            request.uri.truncate(log_target(&request.uri, query).len());
            if request.uri.capacity() > MAX_LOG_URI_BYTES {
                request.uri.shrink_to_fit();
            }
        }
    }

    pub(crate) fn capture(self, ctx: HttpContext, status: u16, include_query: bool) -> AccessLog {
        let HttpContext {
            request,
            request_id,
            ..
        } = ctx;
        let host = if self.host || self.url {
            request
                .headers
                .into_iter()
                .find(|header| header.name.eq_ignore_ascii_case("host"))
                .map(|header| bounded_field(header.value, MAX_LOG_HOST_BYTES))
        } else {
            None
        };
        // Apply the policy before constructing any URL or exposing log data
        // to third-party getters. The handler has already seen the original URI.
        let mut uri = request.uri;
        if self.path || self.uri || self.url {
            let include_query = include_query && (self.uri || self.url);
            uri.truncate(log_target(&uri, include_query).len());
            if uri.capacity() > MAX_LOG_URI_BYTES && (self.path || self.uri) {
                uri.shrink_to_fit();
            }
        }
        let request_url = host
            .as_ref()
            .filter(|_| self.url)
            .map(|host| request_url(request.tls.is_some(), host, &uri));
        AccessLog {
            peer_addr: request.peer_addr,
            local_addr: request.tcp.as_ref().and_then(|t| t.local_addr),
            client_ip: request.client_ip,
            tls: request.tls,
            http_host: host.filter(|_| self.host),
            request_id,
            request_time: None,
            upstream_response_time: None,
            uri: (self.path || self.uri).then_some(uri),
            request_url,
            method: self
                .method
                .then(|| bounded_field(request.method, MAX_METHOD_BYTES)),
            status,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn date_cache_reuses_one_second_and_tracks_clock_changes() {
        let mut cache = DateCache::default();
        for second in [0, 86_399, 86_400, 86_399, u64::MAX, 0] {
            let first = cache.at(second);
            let next = cache.at(second);
            assert!(Rc::ptr_eq(&first, &next));
            // An encoder can still hold the previous value across a refresh.
            cache.at(second.wrapping_add(1));
            assert_eq!(&*first, http_date(second));
        }
    }

    fn request(host: Option<&str>) -> Request {
        Request {
            peer_addr: None,
            tcp: None,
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
    fn normalized_dns_fast_path_matches_general_authority_parser() {
        fn check(raw: &str) {
            let fields = |parsed: AuthorityRef<'_>| {
                let borrowed = matches!(parsed.host, Cow::Borrowed(_));
                (parsed.host.into_owned(), parsed.port, borrowed)
            };
            assert_eq!(
                parse_authority_ref(raw).map(fields),
                parse_general_authority(raw).map(fields),
                "{raw:?}"
            );
        }

        for raw in ["localhost", "edge-1.example", "123.a--b.9"] {
            assert!(is_normalized_dns_name(raw));
            check(raw);
        }
        for raw in [
            "",
            "a.",
            "A",
            "a:80",
            "127.0.0.1",
            "127.1",
            "[::1]",
            "例.test",
        ] {
            assert!(!is_normalized_dns_name(raw));
            check(raw);
        }
        for byte in 0..=127u8 {
            for (left, right) in [("", "a"), ("a", "b"), ("a", ""), ("a.", "b"), ("a", ".b")] {
                check(&format!("{left}{}{right}", char::from(byte)));
            }
        }
        for len in [63, 64] {
            let label = "a".repeat(len);
            check(&format!("{label}.b"));
            check(&format!("b.{label}"));
        }
        let prefix = format!("{}.", "a".repeat(63)).repeat(3);
        for len in [61, 62] {
            check(&format!("{prefix}{}", "b".repeat(len)));
        }
    }

    #[test]
    fn authority_checks_borrow_normalized_names_and_ipv4_literals() {
        for (raw, expected, port) in [
            ("localhost", "localhost", None),
            ("edge-1.example.:443", "edge-1.example", Some(443)),
            ("127.0.0.1:9843", "127.0.0.1", Some(9843)),
            ("192.0.2.1.:80", "192.0.2.1", Some(80)),
        ] {
            let parsed = parse_authority_ref(raw).unwrap();
            assert!(matches!(parsed.host, std::borrow::Cow::Borrowed(_)));
            assert_eq!(parsed.host, expected);
            assert_eq!(parsed.port, port);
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
    fn logs_bound_method_and_host_before_rendering() {
        let mut req = request(Some(&"a".repeat(5000)));
        req.method = "M".repeat(5000);
        for record in [
            AccessLog::from_request(&req, "id".into(), 200),
            AccessFields::ALL.capture(HttpContext::new(req, "id".into()), 200, false),
        ] {
            let host = record.http_host.unwrap();
            let method = record.method.unwrap();
            assert!(host.len() <= 512 && host.ends_with("..."));
            assert!(method.len() <= 32 && method.ends_with("..."));
        }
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
        let ctx = HttpContext::new(request, "id".into());
        let id = ctx.request_id.as_ptr();
        let access = AccessFields::for_logger(&logger).capture(ctx, 200, false);
        assert_eq!(access.request_id.as_ptr(), id);
        assert_eq!(access.uri.as_ref().unwrap().as_ptr(), uri);
        assert_eq!(access.http_host.as_ref().unwrap().as_ptr(), host);
        assert_eq!(access.method.as_ref().unwrap().as_ptr(), method);
        assert_eq!(
            logger
                .variables()
                .resolve("custom_url", &access)
                .unwrap()
                .as_deref(),
            Some("http://Example.COM:8080/a%20b")
        );
        assert_eq!(access.uri.as_deref(), Some("/a%20b"));
    }

    #[test]
    fn access_log_omits_query_but_keeps_raw_host_path_and_request_identity() {
        let log = AccessLog::from_request(
            &request(Some("Example.COM:8080")),
            "worker-1-request-3".into(),
            201,
        );
        assert_eq!(log.http_host.as_deref(), Some("Example.COM:8080"));
        assert_eq!(log.request_id, "worker-1-request-3");
        assert_eq!(log.uri.as_deref(), Some("/a%20b"));
        assert_eq!(
            log.request_url.as_deref(),
            Some("http://Example.COM:8080/a%20b")
        );
        assert_eq!(log.method.as_deref(), Some("GET"));
        assert_eq!(log.status, 201);
        let no_host = AccessLog::from_request(&request(None), "next".into(), 400);
        assert_eq!(no_host.http_host, None);
        assert_eq!(no_host.request_url, None);
        assert!(no_host.uri.is_some());
        assert_eq!(no_host.method.as_deref(), Some("GET"));
    }

    #[test]
    fn access_log_bounds_uri_and_url_independently_at_utf8_boundaries() {
        let mut request = request(Some("test"));
        request.uri = format!("/{}?secret=yes", "猫".repeat(400));
        let log = AccessLog::from_request(&request, "id".into(), 200);
        assert_eq!(log.uri.unwrap(), format!("/{}", "猫".repeat(341)));
        assert_eq!(
            log.request_url.unwrap(),
            format!("http://test/{}", "猫".repeat(337))
        );
    }
}
