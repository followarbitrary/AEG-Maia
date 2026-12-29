//! Bind a validated route to its content handler at worker startup.

use crate::{
    BodyMode, Handler, Header, HttpContext, Reply, Response, ReverseProxyHandler, RouteConfig,
    StaticFileHandler, StreamResponse, config::ProxyTable,
};
use aeg_maia::net::tls::TlsContextManager;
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
    NegotiatedFile,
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
    /// For named upstreams and listener- or site-local proxies, use
    /// [`crate::HttpConfig::route_handlers`] with the original route reference
    /// so the handler binds the correct worker and shared state.
    pub fn build_handler(&self) -> Result<Arc<dyn Handler>, String> {
        self.build_in_scope(None, &TlsContextManager::default())
    }

    fn build_in_scope(
        &self,
        scope: Option<crate::config::ProxyScope>,
        tls: &TlsContextManager,
    ) -> Result<Arc<dyn Handler>, String> {
        if let Some(address) = &self.fastcgi_pass {
            return Ok(Arc::new(crate::FastCgiHandler::new(
                address,
                self.fastcgi_script.as_deref(),
            )?));
        }
        if self.proxy_upstream.is_some() {
            return Err("named upstreams require HttpConfig::route_handlers().build(route)".into());
        }
        if self.proxy_pass.is_some() || self.proxy_backends.is_some() {
            return Ok(Arc::new(ReverseProxyHandler::from_route(self, scope, tls)?));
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
            let mut handler = StaticFileHandler::open(root)?
                .with_headers(headers)
                .with_compression(self.compression);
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

enum Contexts<'a> {
    Worker(&'a TlsContextManager),
    Standalone(Box<TlsContextManager>),
}

// Each nonempty table borrows a disjoint slice of the immutable config.
// Index those ranges once, even for factories that build in arbitrary order.
struct ProxyIndex<'a> {
    default: ProxyTable<'a>,
    // None allows detached legacy routes. An empty local table still makes
    // the scope of a detached route ambiguous, so keep Some([]) distinct.
    local: Option<Vec<ProxyTable<'a>>>,
}

impl<'a> ProxyIndex<'a> {
    fn new(config: &'a crate::HttpConfig) -> Self {
        let mut tables = config.proxy_tables().peekable();
        let default = tables.next().expect("module routing table");
        let local = tables.peek().is_some().then(|| {
            let mut entries: Vec<_> = tables.filter(|t| !t.routes.is_empty()).collect();
            entries.sort_unstable_by_key(|t| t.routes.as_ptr());
            entries
        });
        Self { default, local }
    }

    fn find(&self, route: &RouteConfig) -> Option<&ProxyTable<'a>> {
        let Some(local) = &self.local else {
            return Some(&self.default);
        };
        if route.belongs_to(self.default.routes) {
            return Some(&self.default);
        }
        let end = local.partition_point(|t| t.routes.as_ptr() <= std::ptr::from_ref(route));
        local[..end].last().filter(|t| route.belongs_to(t.routes))
    }
}

/// Bind configured handlers once per worker. Reuse this factory when combining
/// custom routes with named upstreams in Router::with_handler_factory.
pub struct RouteHandlers<'a> {
    config: &'a crate::HttpConfig,
    tls: Contexts<'a>,
    proxies: Option<ProxyIndex<'a>>,
    referenced:
        std::collections::BTreeMap<String, (&'a crate::UpstreamConfig, crate::ProxyHttpVersion)>,
    named: std::collections::BTreeMap<String, Arc<ReverseProxyHandler>>,
}

impl crate::HttpConfig {
    /// Standalone factory with its own client TLS contexts.
    pub fn route_handlers(&self) -> RouteHandlers<'_> {
        RouteHandlers {
            config: self,
            tls: Contexts::Standalone(Box::default()),
            proxies: None,
            referenced: self.referenced_upstreams(),
            named: Default::default(),
        }
    }

    /// Bind proxy routes using the prepared policies from `WorkerContext::tls`.
    pub fn route_handlers_with_tls<'a>(&'a self, tls: &'a TlsContextManager) -> RouteHandlers<'a> {
        RouteHandlers {
            config: self,
            tls: Contexts::Worker(tls),
            proxies: None,
            referenced: self.referenced_upstreams(),
            named: Default::default(),
        }
    }
}

impl RouteHandlers<'_> {
    /// Pass the original borrowed route so local groups and per-route health
    /// state are scoped to the owning listener and site. Detached proxy
    /// routes are ambiguous when more than one routing table exists.
    pub fn build(&mut self, route: &RouteConfig) -> Result<Arc<dyn Handler>, String> {
        let tls: &TlsContextManager = match &self.tls {
            Contexts::Worker(contexts) => contexts,
            Contexts::Standalone(contexts) => contexts,
        };
        if route.proxy_upstream.is_none()
            && route.proxy_pass.is_none()
            && route.proxy_backends.is_none()
        {
            return route.build_in_scope(None, tls);
        }
        let table = self
            .proxies
            .get_or_insert_with(|| ProxyIndex::new(self.config))
            .find(route)
            .ok_or("cannot determine proxy scope: pass the original route reference from the same HttpConfig to RouteHandlers::build")?;
        let Some(name) = &route.proxy_upstream else {
            let scope = table.scope();
            if table.site.is_some() && scope.is_none() {
                return Err("invalid proxy site".into());
            }
            return route.build_in_scope(scope, tls);
        };
        let upstream = self
            .config
            .resolve_upstream(table, name)
            .ok_or_else(|| format!("unknown HTTP upstream group {name:?}"))?;
        let handler = if let Some(handler) = self.named.get(&upstream.key) {
            handler.clone()
        } else {
            let version = self.referenced.get(&upstream.key).map_or_else(
                || route.proxy_http_version.unwrap_or_default(),
                |&(_, version)| version,
            );
            let proxy = ReverseProxyHandler::from_named(
                &upstream.key,
                upstream.group,
                upstream.scope,
                version,
                tls,
            )
            .map_err(|e| format!("HTTP upstreams[{name:?}]: {e}"))?;
            let handler = Arc::new(proxy);
            self.named.insert(upstream.key, handler.clone());
            handler
        };
        // Opt in per route, even if an ordinary HTTP route shares the same
        // scheduling, health and concurrency state.
        if route.websocket
            || route.proxy_http_version.is_some()
            || route.has_proxy_overrides()
            || (upstream.group.balance == crate::ProxyBalance::Sticky
                && route
                    .compression
                    .is_some_and(crate::CompressionConfig::enabled))
        {
            return Ok(Arc::new(
                handler.as_ref().clone().with_route_options(route)?,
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
    fn detached_proxies_cannot_resolve_as_global_routes_in_a_site_config() {
        let value = toml::from_str(
            r#"
            [upstreams.api]
            backends = [{address = "localhost:8080"}]
            [[routes]]
            proxy_upstream = "api"
            [[sites]]
            server_names = ["site.test"]
            [sites.upstreams.api]
            backends = [{address = "localhost:8081"}]
            [[sites.routes]]
            proxy_upstream = "api"
            [[sites.routes]]
            path = "/inline"
            proxy_pass = "localhost:8081"
            proxy_health = {path = "/health"}
            [[sites.routes]]
            path = "/group"
            proxy_backends = [{address = "localhost:8081"}, {address = "localhost:8082"}]
            "#,
        )
        .unwrap();
        let mut config = HttpConfig::parse(Some(&value)).unwrap();
        let mut handlers = config.route_handlers();
        let global = handlers.build(&config.routes[0]).unwrap();
        let local = handlers.build(&config.sites[0].routes[0]).unwrap();
        assert!(!Arc::ptr_eq(&global, &local));
        for route in &config.sites[0].routes {
            assert!(handlers.build(route).is_ok());
            let detached = route.clone();
            let error = handlers.build(&detached).err().expect("lost site identity");
            assert!(error.contains("original route"), "{error}");
        }
        let foreign = config.clone();
        assert!(handlers.build(&foreign.sites[0].routes[0]).is_err());
        assert!(handlers.build(&RouteConfig::default()).is_ok());
        // The legacy factory can still bind an independently constructed route.
        config.sites.clear();
        let mut handlers = config.route_handlers();
        let detached = config.routes[0].clone();
        assert!(handlers.build(&detached).is_ok());
    }

    #[test]
    fn proxy_binding_scans_listener_tables_once_and_only_on_demand() {
        use crate::config::PROXY_TABLE_SCANS;
        let value = toml::from_str(
            r#"
            [upstreams.api]
            backends = [{address = "localhost:8081"}]
            [[listeners]]
            address = "127.0.0.1:8080"
            routes = [{body = "local"}, {path = "/one", proxy_upstream = "api"}]
            [[listeners]]
            address = "127.0.0.1:8082"
            routes = []
            [[listeners]]
            address = "127.0.0.1:8083"
            routes = [{proxy_upstream = "api"}, {path = "/two", proxy_upstream = "api"}]
            "#,
        )
        .unwrap();
        let config = HttpConfig::parse(Some(&value)).unwrap();
        let mut handlers = config.route_handlers();
        let first = config.listeners[0].routes.as_ref().unwrap();
        let last = config.listeners[2].routes.as_ref().unwrap();
        PROXY_TABLE_SCANS.set(0);
        handlers.build(&first[0]).unwrap();
        assert_eq!(PROXY_TABLE_SCANS.get(), 0);
        let shared = handlers.build(&last[1]).unwrap();
        for route in [&first[1], &last[0], &last[1]] {
            assert!(Arc::ptr_eq(&shared, &handlers.build(route).unwrap()));
            assert!(handlers.build(&route.clone()).is_err());
        }
        assert_eq!(PROXY_TABLE_SCANS.get(), 1);
    }

    #[test]
    fn empty_local_tables_still_make_detached_proxies_ambiguous() {
        let value = toml::from_str(
            r#"
            listen = ["127.0.0.1:8080", {address = "127.0.0.1:8081"}]
            routes = [{proxy_pass = "localhost:9000"}]
            [[listeners]]
            address = "127.0.0.1:8082"
            routes = []
            "#,
        )
        .unwrap();
        let mut config = HttpConfig::parse(Some(&value)).unwrap();
        let detached = config.routes[0].clone();
        assert!(config.route_handlers().build(&detached).is_err());
        config.listeners.last_mut().unwrap().routes = None;
        assert!(config.route_handlers().build(&detached).is_ok());
    }

    #[test]
    fn independent_listeners_share_only_global_upstreams() {
        let listener = r#"
            [[listeners]]
            address = "127.0.0.1:8000"
            [[listeners.routes]]
            proxy_upstream = "api"
            [[listeners.sites]]
            server_names = ["edge.test"]
            [listeners.sites.upstreams.api]
            backends = [{address = "localhost:8081"}]
            [[listeners.sites.routes]]
            proxy_upstream = "api"
            [[listeners.sites.routes]]
            path = "/other"
            proxy_upstream = "api"
            [[listeners.sites.routes]]
            path = "/fallback"
            proxy_upstream = "shared"
        "#;
        let text = format!(
            r#"
            [upstreams.api]
            backends = [{{address = "localhost:8080"}}]
            [upstreams.shared]
            backends = [{{address = "localhost:8082"}}]
            {listener}{}
            "#,
            listener.replace(":8000", ":8001")
        );
        let config = HttpConfig::parse(Some(&text.parse().unwrap())).unwrap();
        assert_eq!(config.referenced_upstreams().len(), 4);
        let mut handlers = config.route_handlers();
        let mut bind = |index: usize| {
            let listener = &config.listeners[index];
            let direct = &listener.routes.as_ref().unwrap()[0];
            let site = &listener.sites.as_ref().unwrap()[0].routes;
            let global = handlers.build(direct).unwrap();
            let local = handlers.build(&site[0]).unwrap();
            assert!(Arc::ptr_eq(&local, &handlers.build(&site[1]).unwrap()));
            assert!(!Arc::ptr_eq(&global, &local));
            assert!(handlers.build(&direct.clone()).is_err());
            (global, local, handlers.build(&site[2]).unwrap())
        };
        let (global, local, fallback) = bind(0);
        let (other_global, other_local, other_fallback) = bind(1);
        assert!(Arc::ptr_eq(&global, &other_global));
        assert!(Arc::ptr_eq(&fallback, &other_fallback));
        assert!(!Arc::ptr_eq(&local, &other_local));
    }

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
