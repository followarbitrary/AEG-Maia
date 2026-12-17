//! Bind a validated route to its content handler at worker startup.

use crate::{
    BodyMode, Handler, Header, Reply, Request, Response, ReverseProxyHandler, RouteConfig,
    StaticFileHandler, StreamResponse, Version,
};
use std::sync::Arc;

struct InlineHandler(Response);

impl Handler for InlineHandler {
    fn begin_body(&self, _request: &Request) -> Result<BodyMode, u16> {
        Ok(BodyMode::Discard)
    }

    fn handle(&self, _request: &Request) -> Response {
        // Share the immutable body but let the transport amend its own headers.
        self.0.clone()
    }

    fn respond(&self, request: &Request) -> Reply {
        let response = self.handle(request);
        if request.version != Version::Http3 {
            return response.into();
        }
        // The route owns these bytes for the worker's lifetime. Only the
        // chunks pulled by each request belong to the transport budget.
        StreamResponse::new(
            response.status,
            response.headers,
            Some(response.body.len() as u64),
            std::io::Cursor::new(response.body),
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
