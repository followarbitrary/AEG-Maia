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

struct InlineHandler(Response);

impl Handler for InlineHandler {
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
        if !ctx.version.is_multiplexed() {
            return self.handle(ctx).into();
        }
        // The configured body lives for the lifetime of the route. Only a
        // stream's read buffer needs to be reserved per HTTP/2 or HTTP/3 request.
        StreamResponse::new(
            self.0.status,
            self.0.headers.clone(),
            Some(self.0.body.len() as u64),
            Cursor::new(self.0.body.clone()),
        )
        .into()
    }
}

impl RouteConfig {
    /// Construct the built-in handler for a validated route. Call this in the
    /// worker, since a handler may own resources such as an open directory.
    /// A custom [`crate::Router::with_handler_factory`] can delegate here for
    /// any routes that should keep their configured behavior.
    pub fn build_handler(&self) -> Result<Arc<dyn Handler>, String> {
        if self.proxy_upstream.is_some() {
            return Err("named upstreams require HttpConfig::route_handlers().build(route)".into());
        }
        if self.proxy_pass.is_some() || self.proxy_backends.is_some() {
            return Ok(Arc::new(ReverseProxyHandler::from_route(self)?));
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
            return Ok(Arc::new(
                StaticFileHandler::open(root)?.with_headers(headers),
            ));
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
    named: std::collections::BTreeMap<String, Arc<dyn Handler>>,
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
    pub fn build(&mut self, route: &RouteConfig) -> Result<Arc<dyn Handler>, String> {
        let Some(name) = &route.proxy_upstream else {
            return route.build_handler();
        };
        if let Some(handler) = self.named.get(name) {
            return Ok(handler.clone());
        }
        let config = self
            .config
            .upstreams
            .get(name)
            .ok_or_else(|| format!("unknown HTTP upstream group {name:?}"))?;
        let proxy = ReverseProxyHandler::from_named(name, config)
            .map_err(|e| format!("HTTP upstreams[{name:?}]: {e}"))?;
        let handler: Arc<dyn Handler> = Arc::new(proxy);
        self.named.insert(name.clone(), handler.clone());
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
