//! Optional worker-local response caching, after host and route selection.
//! Only enable on public routes. The handler may be skipped entirely on a hit.

mod freshness;
mod store;
mod stream;
#[cfg(test)]
mod tests;

use crate::handlers::{CacheKind, Multiplexed, inline_reply};
use crate::{
    BodyMode, BodySink, CacheConfig, ExchangeContext, Handler, HttpContext, Reply, Request,
    Response,
};
use ring::digest::{Context, SHA256};
use std::sync::{Arc, Mutex};
use std::time::Instant;
#[cfg(target_os = "linux")]
pub(crate) use store::SnapshotReader;
pub use store::StoredBody;
use store::{Lookup, Miss, State};

type Target = [u8; 32];

#[derive(Clone, Copy, Eq, PartialEq, Ord, PartialOrd)]
struct Key(Target, [u8; 32]);

// Keep keys fixed-size even for large header sets and long queries. Include
// field boundaries and distinguish absent, empty and repeated values.
fn field(hash: &mut Context, value: &str) {
    hash.update(&value.len().to_be_bytes());
    hash.update(value.as_bytes());
}

fn target(req: &Request) -> Target {
    let mut hash = Context::new(&SHA256);
    hash.update(&[u8::from(req.tls.is_some())]);
    field(
        &mut hash,
        &req.host().unwrap_or_default().to_ascii_lowercase(),
    );
    field(&mut hash, &req.uri);
    hash.finish().as_ref().try_into().unwrap()
}

fn key(req: &Request, kind: CacheKind) -> Option<Key> {
    if !req.body.is_empty() || req.headers.len() > crate::types::MAX_HEADERS {
        return None;
    }
    // A built-in static handler without Vary serves identical bytes and
    // headers across browser profiles. Still apply every request bypass.
    let mut variant = None;
    let mut has_host = false;
    let mut has_length = false;
    for h in &req.headers {
        if !crate::types::valid_header_value(&h.value) {
            return None;
        }
        if h.name.eq_ignore_ascii_case("host") && !has_host {
            has_host = true;
        } else if h.name.eq_ignore_ascii_case("content-length") && !has_length && h.value == "0" {
            has_length = true;
        } else if h.name.eq_ignore_ascii_case("connection")
            && (h.value.eq_ignore_ascii_case("keep-alive") || h.value.eq_ignore_ascii_case("close"))
        {
            // Any other Connection option could change what reaches the origin.
        } else {
            // Bypass credentials, cookies, ranges, conditionals, cache
            // directives, upload framing and unrecognized application headers.
            let index = [
                "accept",
                "accept-encoding",
                "accept-language",
                "origin",
                "user-agent",
                "referer",
                "sec-fetch-dest",
                "sec-fetch-mode",
                "sec-fetch-site",
                "sec-fetch-user",
                "sec-ch-ua",
                "sec-ch-ua-mobile",
                "sec-ch-ua-platform",
                "upgrade-insecure-requests",
                "priority",
            ]
            .iter()
            .position(|name| name.eq_ignore_ascii_case(&h.name))?;
            if kind != CacheKind::Static {
                let hash = variant.get_or_insert_with(|| Context::new(&SHA256));
                hash.update(&[index as u8]);
                field(hash, &h.value);
            }
        }
    }
    has_host.then(|| {
        let digest = variant.map_or([0; 32], |hash| hash.finish().as_ref().try_into().unwrap());
        Key(target(req), digest)
    })
}

pub(crate) struct Cache {
    options: CacheConfig,
    state: Mutex<State>,
}

impl Cache {
    pub(crate) fn new(options: &CacheConfig) -> Arc<Self> {
        Arc::new(Self {
            options: options.clone(),
            state: Mutex::default(),
        })
    }

    pub(crate) fn bind(self: &Arc<Self>, inner: Arc<dyn Handler>) -> Arc<dyn Handler> {
        Arc::new(Cached {
            kind: inner.cache_kind(),
            inner,
            cache: self.clone(),
        })
    }
}

struct Cached {
    kind: CacheKind,
    inner: Arc<dyn Handler>,
    cache: Arc<Cache>,
}

impl Cached {
    fn dispatch(
        &self,
        ctx: &HttpContext,
        payload: Option<&mut Option<StoredBody>>,
        run: impl FnOnce() -> Reply,
    ) -> Reply {
        if !matches!(ctx.method.as_str(), "GET" | "HEAD") {
            return self.write(ctx).observe(run());
        }
        let Some(key) = key(ctx, self.kind) else {
            return run();
        };
        let now = Instant::now();
        let lookup = match payload {
            Some(body) if ctx.method == "GET" => self.cache.lookup_http1(key, now, body),
            _ => self.cache.lookup(key, now),
        };
        match lookup {
            Lookup::Hit(reply) => reply,
            Lookup::Miss(miss) if ctx.method == "GET" => {
                let reply = run();
                if self.kind == CacheKind::Inline {
                    if let Reply::Buffered(response) = &reply {
                        if response.status == 200 {
                            if let Some(slot) =
                                miss.reserve_inline(&response.headers, response.body.len() as u64)
                            {
                                slot.publish(store::Body::Buffered(response.body.clone()));
                            }
                        }
                    }
                    reply
                } else {
                    Action::Fill(miss).observe(reply)
                }
            }
            _ => run(),
        }
    }

    fn write(&self, ctx: &HttpContext) -> Action {
        Action::Invalidate(self.cache.clone(), target(ctx))
    }
}

impl Handler for Cached {
    fn websocket(&self, ctx: &HttpContext) -> Result<crate::websocket::Upgrade, Response> {
        self.inner.websocket(ctx)
    }

    fn on_worker_start(&self, worker: &ExchangeContext) -> Result<(), String> {
        self.cache.start(worker);
        self.inner.on_worker_start(worker)
    }

    fn validate_head(&self, ctx: &HttpContext) -> Result<(), u16> {
        self.inner.validate_head(ctx)
    }

    fn prepare_upload(&self, ctx: &HttpContext) -> Result<Option<Arc<dyn Handler>>, u16> {
        let child = self.inner.prepare_upload(ctx)?;
        if matches!(ctx.method.as_str(), "GET" | "HEAD") {
            // Discard mode loses the fact that an upload took place. Pin the
            // unwrapped child now, before HTTP/2 or HTTP/3 can discard DATA.
            return Ok(Some(child.unwrap_or_else(|| self.inner.clone())));
        }
        Ok(child.map(|handler| self.cache.bind(handler)))
    }

    fn begin_body(&self, ctx: &HttpContext) -> Result<BodyMode, u16> {
        let mode = self.inner.begin_body(ctx)?;
        if matches!(ctx.method.as_str(), "GET" | "HEAD") {
            return Ok(mode);
        }
        Ok(match mode {
            BodyMode::Exchange(exchange) => BodyMode::Exchange(self.write(ctx).pending(exchange)),
            BodyMode::Stream(sink) => BodyMode::Stream(Box::new(WriteSink(sink, self.write(ctx)))),
            mode => mode,
        })
    }

    fn respond_http1(&self, ctx: &HttpContext, payload: &mut Option<StoredBody>) -> Reply {
        self.dispatch(ctx, Some(payload), || self.inner.respond(ctx))
    }

    fn respond_multiplexed(&self, ctx: &HttpContext) -> Multiplexed {
        if self.kind == CacheKind::Inline {
            // The route owns the immutable body even after cache eviction.
            // Keep both the cached copy and transport on the same Arc.
            Multiplexed::Inline(self.handle(ctx))
        } else {
            Multiplexed::Ordinary(self.respond(ctx))
        }
    }

    fn respond(&self, ctx: &HttpContext) -> Reply {
        if self.kind == CacheKind::Inline {
            return inline_reply(ctx, self.handle(ctx));
        }
        self.dispatch(ctx, None, || self.inner.respond(ctx))
    }

    fn handle(&self, ctx: &HttpContext) -> Response {
        let Reply::Buffered(response) = self.dispatch(ctx, None, || self.inner.handle(ctx).into())
        else {
            // Compatibility calls cannot return an existing stream.
            return self.inner.handle(ctx);
        };
        response
    }
}

struct WriteSink(Box<dyn BodySink>, Action);

impl BodySink for WriteSink {
    fn chunk(&mut self, bytes: &[u8]) -> Result<(), u16> {
        self.0.chunk(bytes)
    }

    fn finish(self: Box<Self>, ctx: &HttpContext) -> Reply {
        self.1.observe(self.0.finish(ctx))
    }
}

enum Action {
    Fill(Miss),
    Invalidate(Arc<Cache>, Target),
}

impl Action {
    fn on_status(self, status: u16) -> Option<Miss> {
        match self {
            Self::Fill(miss) if status == 200 => Some(miss),
            Self::Invalidate(cache, target) if (200..400).contains(&status) => {
                cache.invalidate(target);
                None
            }
            _ => None,
        }
    }

    fn observe(self, reply: Reply) -> Reply {
        match reply {
            Reply::Buffered(response) => {
                if response.body.len() > crate::types::MAX_RESPONSE_BODY_BYTES {
                    return response.into();
                }
                if let Some(reservation) = self.on_status(response.status).and_then(|miss| {
                    miss.reserve(&response.headers, Some(response.body.len() as u64))
                }) {
                    reservation.publish(store::Body::Buffered(response.body.clone()));
                }
                response.into()
            }
            Reply::Stream(mut response) => {
                self.capture(&mut response, &[], None);
                response.into()
            }
            Reply::Pending(exchange) => Reply::Pending(self.pending(exchange)),
        }
    }
}
