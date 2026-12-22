//! Bind a validated route to its content handler at worker startup.

use crate::{
    BodyMode, Handler, Header, HttpContext, Reply, Response, ReverseProxyHandler, RouteConfig,
    StaticFileHandler, StreamResponse,
};
use std::io::Cursor;
use std::sync::Arc;

// Opaque to external handlers. Only a built-in route can identify its body
// as an allocation that outlives all streams and is shared by this worker.
pub enum Multiplexed {
    Ordinary(Reply),
    Inline(Response),
}

// Only handlers that own the representation can opt in. Configuration alone
// cannot identify a handler supplied by Router::with_handler_factory.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum CacheKind {
    Ordinary,
    Static,
    Inline,
}

struct InlineHandler(Response);

impl Handler for InlineHandler {
    fn cache_kind(&self) -> CacheKind {
        CacheKind::Inline
    }

    fn begin_body(&self, _ctx: &HttpContext) -> Result<BodyMode, u16> {
        Ok(BodyMode::Discard)
    }

    fn handle(&self, _ctx: &HttpContext) -> Response {
        // Share the immutable body but let the transport amend its own headers.
        self.0.clone()
    }

    fn respond_multiplexed(&self, _ctx: &HttpContext) -> Multiplexed {
        Multiplexed::Inline(self.0.clone())
    }

    fn respond(&self, ctx: &HttpContext) -> Reply {
        inline_reply(ctx, self.handle(ctx))
    }
}

// Direct calls to Handler::respond cannot pass an Inline hint to the
// transport. Expose a reader without copying the route's allocation.
pub(crate) fn inline_reply(ctx: &HttpContext, response: Response) -> Reply {
    if !ctx.version.is_multiplexed() {
        return response.into();
    }
    StreamResponse::new(
        response.status,
        response.headers,
        Some(response.body.len() as u64),
        Cursor::new(response.body),
    )
    .into()
}

impl RouteConfig {
    /// Construct the built-in handler for a validated route. Call this in the
    /// worker, since a handler may own resources such as an open directory.
    /// For named upstreams and site-local proxies, use
    /// [`crate::HttpConfig::route_handlers`] with the original route reference
    /// so the handler binds the correct worker and shared state.
    pub fn build_handler(&self) -> Result<Arc<dyn Handler>, String> {
        self.build_in_site(None)
    }

    fn build_in_site(&self, site: Option<&crate::SiteConfig>) -> Result<Arc<dyn Handler>, String> {
        if self.proxy_upstream.is_some() {
            return Err("named upstreams require HttpConfig::route_handlers().build(route)".into());
        }
        if self.proxy_pass.is_some() || self.proxy_backends.is_some() {
            return Ok(Arc::new(ReverseProxyHandler::from_route(self, site)?));
        }
        if self.websocket {
            return Ok(Arc::new(crate::websocket::Echo));
        }
        let headers = self
            .headers
            .iter()
            .map(|(name, value)| Header {
                name: name.clone(),
                value: value.clone(),
            })
            .collect();
        if let Some(root) = &self.static_root {
            let mut handler = StaticFileHandler::open(root)?.with_headers(headers);
            if self.match_type == crate::MatchType::Exact {
                handler = handler.with_exact_path(&self.path);
            }
            return Ok(Arc::new(handler));
        }
        Ok(Arc::new(InlineHandler(Response {
            status: self.status,
            headers,
            body: self.body.as_bytes().into(),
        })))
    }
}

/// Bind configured handlers once per worker. Reuse this factory when combining
/// custom routes with named upstreams in Router::with_handler_factory.
pub struct RouteHandlers<'a> {
    config: &'a crate::HttpConfig,
    named: std::collections::BTreeMap<String, Arc<ReverseProxyHandler>>,
}

impl crate::HttpConfig {
    pub fn route_handlers(&self) -> RouteHandlers<'_> {
        RouteHandlers {
            config: self,
            named: Default::default(),
        }
    }
}

impl RouteHandlers<'_> {
    /// Pass the original borrowed route so that site-local groups and
    /// per-route health state are scoped to their owning site.
    pub fn build(&mut self, route: &RouteConfig) -> Result<Arc<dyn Handler>, String> {
        let site = self.config.site_for_route(route);
        let Some(name) = &route.proxy_upstream else {
            return route.build_in_site(site);
        };
        let (key, config) = self
            .config
            .resolve_upstream(site, name)
            .ok_or_else(|| format!("unknown HTTP upstream group {name:?}"))?;
        let handler = if let Some(handler) = self.named.get(&key) {
            handler.clone()
        } else {
            let proxy = ReverseProxyHandler::from_named(&key, config)
                .map_err(|e| format!("HTTP upstreams[{name:?}]: {e}"))?;
            let handler = Arc::new(proxy);
            self.named.insert(key, handler.clone());
            handler
        };
        // Opt in per route, even if an ordinary HTTP route shares the same
        // scheduling, health and concurrency state.
        if route.websocket {
            let version = route
                .websocket_upstream_version
                .unwrap_or(crate::WebSocketUpstream::V1);
            return Ok(Arc::new(
                handler.as_ref().clone().with_websocket_upstream(version)?,
            ));
        }
        Ok(handler)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::HttpConfig;

    #[test]
    fn references_share_a_handler_but_separate_groups_do_not() {
        let value = toml::from_str(
            r#"
            [upstreams.a]
            backends = [{address="localhost:8080"}, {address="localhost:8081"}]
            [upstreams.b]
            backends = [{address="localhost:8080"}, {address="localhost:8081"}]
            [[routes]]
            proxy_upstream = "a"
            [[routes]]
            method = "POST"
            proxy_upstream = "a"
            [[routes]]
            path = "/other"
            proxy_upstream = "b"
        "#,
        )
        .unwrap();
        let config = HttpConfig::parse(Some(&value)).unwrap();
        let mut handlers = config.route_handlers();
        let a = handlers.build(&config.routes[0]).unwrap();
        let second = handlers.build(&config.routes[1]).unwrap();
        let b = handlers.build(&config.routes[2]).unwrap();
        assert!(Arc::ptr_eq(&a, &second));
        assert!(!Arc::ptr_eq(&a, &b));
        assert!(config.routes[0].build_handler().is_err());
    }
}
