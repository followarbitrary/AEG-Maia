//! Apply the route policy to final handler replies, including early upstream
//! responses during upload. A shared backend can serve routes with different
//! settings, so the policy belongs outside the backend and inside its cache.
use super::{
    Coding, Preferences, encode_stream, encoded_headers, encoder, not_acceptable, transformable,
    vary,
};
use crate::handlers::{CacheKind, Multiplexed};
use crate::types::MAX_RESPONSE_BODY_BYTES;
use crate::{
    BodyMode, BodySink, CompressionConfig, Exchange, ExchangeContext, ExchangePoll, Handler,
    Header, HttpContext, Reply, Response, StreamResponse,
};
use std::io;
use std::sync::{Arc, OnceLock, atomic::AtomicBool};
use std::task::Waker;

pub(crate) fn bind(inner: Arc<dyn Handler>, config: CompressionConfig) -> Arc<dyn Handler> {
    let inline = match inner.cache_kind() {
        // Only the file handler can select a variant before preconditions.
        CacheKind::Static | CacheKind::NegotiatedFile => return inner,
        CacheKind::Ordinary => None,
        CacheKind::Inline => Some(Variants::default()),
    };
    Arc::new(Compressed {
        inner,
        config,
        inline,
    })
}

// Only immutable, route-owned bytes may outlive a request here. Share
// each coding across all connections without creating per-URI entries.
#[derive(Default)]
struct Variants {
    gzip: OnceLock<Option<Arc<[u8]>>>,
    br: OnceLock<Option<Arc<[u8]>>>,
}

struct Compressed {
    inner: Arc<dyn Handler>,
    config: CompressionConfig,
    inline: Option<Variants>,
}

impl Handler for Compressed {
    fn cache_kind(&self) -> CacheKind {
        self.inner.cache_kind()
    }

    fn respond_multiplexed(&self, ctx: &HttpContext) -> Multiplexed {
        if self.inline.is_some() {
            Multiplexed::Inline(self.handle(ctx))
        } else {
            Multiplexed::Ordinary(self.respond(ctx))
        }
    }

    fn validate_head(&self, ctx: &HttpContext) -> Result<(), u16> {
        self.inner.validate_head(ctx)
    }

    fn prepare_upload(&self, ctx: &HttpContext) -> Result<Option<Arc<dyn Handler>>, u16> {
        Ok(self
            .inner
            .prepare_upload(ctx)?
            .map(|child| bind(child, self.config)))
    }

    fn begin_body(&self, ctx: &HttpContext) -> Result<BodyMode, u16> {
        Ok(match self.inner.begin_body(ctx)? {
            BodyMode::Exchange(source) => BodyMode::Exchange(Box::new(Pending {
                action: Action::Pass,
                source,
                plan: Plan::new(ctx, self.config),
            })),
            BodyMode::Stream(sink) => BodyMode::Stream(Box::new(Sink(sink, self.config))),
            mode => mode,
        })
    }

    fn handle(&self, ctx: &HttpContext) -> Response {
        Plan::new(ctx, self.config).buffered(self.inner.handle(ctx), self.inline.as_ref())
    }

    fn respond(&self, ctx: &HttpContext) -> Reply {
        // The built-in inline handler exposes the same Arc through handle
        // without converting it to an uncharged multiplexed reader.
        if self.inline.is_some() {
            return self.handle(ctx).into();
        }
        Plan::new(ctx, self.config).reply(self.inner.respond(ctx))
    }
}

struct Sink(Box<dyn BodySink>, CompressionConfig);

impl BodySink for Sink {
    fn chunk(&mut self, bytes: &[u8]) -> Result<(), u16> {
        self.0.chunk(bytes)
    }

    fn finish(self: Box<Self>, ctx: &HttpContext) -> Reply {
        Plan::new(ctx, self.1).reply(self.0.finish(ctx))
    }
}

struct Plan {
    prefs: Preferences,
    config: CompressionConfig,
    head: bool,
    range: bool,
}

impl Plan {
    fn new(ctx: &HttpContext, config: CompressionConfig) -> Self {
        Self {
            prefs: Preferences::capture(ctx),
            config,
            head: ctx.method == "HEAD",
            range: ctx.header("range").is_some(),
        }
    }

    fn select(
        &self,
        status: u16,
        headers: &mut Vec<Header>,
        length: Option<u64>,
    ) -> Result<Option<Coding>, ()> {
        if status != 304 && (!crate::response::allows_body(status) || length == Some(0)) {
            return Ok(None);
        }
        if status == 206
            || headers
                .iter()
                .any(|h| h.name.eq_ignore_ascii_case("content-range"))
        {
            return Ok(None);
        }
        let preencoded = headers
            .iter()
            .any(|h| h.name.eq_ignore_ascii_case("content-encoding"));
        // Custom handlers and upstreams can use the full uncompressed
        // field budget. Leave those responses valid on every transport.
        let (fields, bytes) = crate::config::response_limits(true);
        if headers.len() > fields
            || headers
                .iter()
                .map(|h| h.name.len() + h.value.len() + 4)
                .sum::<usize>()
                > bytes
        {
            return (preencoded || status == 304 || self.prefs.identity())
                .then_some(None)
                .ok_or(());
        }
        vary(headers);
        if preencoded {
            return Ok(None);
        }
        let coding = self.prefs.codings().find(|c| c.dynamic(self.config));
        if status == 304 {
            // A 304 can omit both the original type and length. Never
            // promote a cached dynamic variant to a strong identity tag.
            if coding.is_some() && super::may_encode(headers) {
                super::weaken(headers);
            }
            return Ok(None);
        }
        if coding.is_some()
            && !self.range
            && transformable(headers, "text/plain", length, self.config.min_length)
        {
            return Ok(coding);
        }
        self.prefs.identity().then_some(None).ok_or(())
    }

    fn buffered(&self, mut response: Response, shared: Option<&Variants>) -> Response {
        if response.body.len() > MAX_RESPONSE_BODY_BYTES {
            // Let the transport reject oversized handler replies as usual.
            return response;
        }
        let length = Some(response.body.len() as u64);
        let coding = match self.select(response.status, &mut response.headers, length) {
            Ok(Some(coding)) => coding,
            Ok(None) => return response,
            Err(()) => return not_acceptable(),
        };
        let encode = || {
            encoder::buffered(coding, &response.body)
                .ok()
                .filter(|body| body.len() <= MAX_RESPONSE_BODY_BYTES)
                .map(Arc::<[u8]>::from)
        };
        let bytes = match shared {
            Some(variants) => match coding {
                Coding::Brotli => &variants.br,
                Coding::Gzip => &variants.gzip,
            }
            .get_or_init(encode)
            .clone(),
            None => encode(),
        };
        let Some(bytes) = bytes else {
            return if self.prefs.identity() {
                response
            } else {
                not_acceptable()
            };
        };
        encoded_headers(&mut response.headers, coding);
        response.body = bytes;
        response
    }

    fn stream(
        &self,
        response: &mut StreamResponse,
        buffered_bytes: &mut usize,
        asynchronous: bool,
    ) -> Action {
        match self.select(response.status, &mut response.headers, response.length) {
            Ok(Some(coding)) => {
                *buffered_bytes = buffered_bytes.saturating_add(encode_stream(
                    response,
                    coding,
                    self.head,
                    asynchronous,
                ));
                Action::Encode
            }
            Ok(None) => Action::Pass,
            Err(()) => {
                let error = not_acceptable();
                *response = StreamResponse::new(error.status, error.headers, Some(0), io::empty());
                *buffered_bytes = 0;
                Action::Reject
            }
        }
    }

    fn reply(self, reply: Reply) -> Reply {
        match reply {
            Reply::Buffered(response) => self.buffered(response, None).into(),
            Reply::Stream(mut response) => {
                let mut buffered_bytes = 0;
                self.stream(&mut response, &mut buffered_bytes, false);
                if buffered_bytes == 0 {
                    return response.into();
                }
                Reply::Pending(Box::new(Ready {
                    response: Some(response),
                    buffered_bytes,
                }))
            }
            Reply::Pending(source) => Reply::Pending(Box::new(Pending {
                source,
                plan: self,
                action: Action::Pass,
            })),
        }
    }
}

// A synchronous reader normally has no retained transport charge. Report
// codec storage through the same admission path used by file and proxy I/O.
struct Ready {
    response: Option<StreamResponse>,
    buffered_bytes: usize,
}

impl Exchange for Ready {
    fn chunk(&mut self, _: &[u8]) -> Result<(), u16> {
        Err(500)
    }

    fn buffered_bytes(&self) -> usize {
        self.buffered_bytes
    }

    fn poll(&mut self, _: &ExchangeContext, _: &Waker, _: bool) -> Result<ExchangePoll, u16> {
        Ok(ExchangePoll::Ready {
            response: self.response.take().ok_or(500u16)?,
            buffered_bytes: std::mem::take(&mut self.buffered_bytes),
        })
    }
}

enum Action {
    Pass,
    Encode,
    Reject,
}

struct Pending {
    action: Action,
    source: Box<dyn Exchange>,
    plan: Plan,
}

impl Exchange for Pending {
    fn trailers(&mut self, fields: Vec<crate::Header>) -> Result<(), u16> {
        self.source.trailers(fields)
    }

    fn take_upload(&mut self) -> Option<Box<dyn Exchange>> {
        if matches!(self.action, Action::Reject) {
            return None;
        }
        self.source.take_upload()
    }

    fn take_response_trailers(&mut self) -> Option<crate::ResponseTrailers> {
        let mut trailers = self.source.take_response_trailers()?;
        match self.action {
            Action::Reject => return None,
            Action::Encode => trailers.transformed = true,
            Action::Pass => {}
        }
        Some(trailers)
    }

    fn chunk(&mut self, bytes: &[u8]) -> Result<(), u16> {
        self.source.chunk(bytes)
    }

    fn buffered_bytes(&self) -> usize {
        self.source.buffered_bytes()
    }

    #[cfg(any(windows, target_os = "linux"))]
    fn large_http1_uploads(&self) -> bool {
        self.source.large_http1_uploads()
    }

    fn uses_proxy_timeouts(&self) -> bool {
        self.source.uses_proxy_timeouts()
    }

    fn proxy_response_timeout_ms(&self) -> Option<u64> {
        self.source.proxy_response_timeout_ms()
    }

    fn independent_of_http_pool(&self) -> bool {
        self.source.independent_of_http_pool()
    }

    fn upstream_timeout(&mut self) {
        self.source.upstream_timeout();
    }

    fn take_body_timeout(&mut self) -> Option<Arc<AtomicBool>> {
        self.source.take_body_timeout()
    }

    fn prepare_cache(&mut self, veto: Arc<AtomicBool>) {
        self.source.prepare_cache(veto);
    }

    fn poll(
        &mut self,
        worker: &ExchangeContext,
        waker: &Waker,
        complete: bool,
    ) -> Result<ExchangePoll, u16> {
        // Ask for the entire reader and a fixed charge. Native HTTP/1
        // prefixes, growth hints and Complete describe the unencoded body.
        let mut poll = self.source.poll(worker, waker, complete)?;
        if let ExchangePoll::Ready {
            response,
            buffered_bytes,
        } = &mut poll
        {
            self.action = self.plan.stream(response, buffered_bytes, true);
        }
        Ok(poll)
    }
}
