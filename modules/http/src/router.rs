//! Select a handler by host policy, normalized path and method.

mod sites;
mod virtual_host;
use virtual_host::VirtualHost;

/// Compatibility name for standalone dispatch and custom module factories.
/// Each selected virtual host owns the router for its paths and methods.
pub use VirtualHostMatcher as Router;

pub(crate) use sites::SiteIndex;

use super::config::{HttpConfig, MatchType, RouteConfig, RoutingScope};
use super::matcher;
use super::types::{
    Authority, AuthorityRef, BodyMode, Handler, Header, HttpContext, Reply, Response, Version,
    parse_authority, parse_authority_ref,
};
use aeg_maia::net::tls::TlsContextManager;
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound::{Included, Unbounded};
use std::sync::Arc;

#[derive(Clone)]
struct Route {
    handler: Arc<dyn Handler>,
    response_headers: Option<Arc<crate::response::HeaderRules>>,
}

type Handlers = BTreeMap<String, Route>;

// Unmatched requests still consume and validate their framed body. Keep the
// immutable replies in the route table, including Allow for each method group.
struct Fallback(Response);

impl Fallback {
    fn reply(status: u16, allow: Option<String>) -> Arc<dyn Handler> {
        let mut response = Response::empty(status);
        if let Some(value) = allow {
            response.headers.push(Header {
                name: "Allow".into(),
                value,
            });
        }
        Arc::new(Self(response))
    }
}

impl Handler for Fallback {
    fn begin_body(&self, _: &HttpContext) -> Result<BodyMode, u16> {
        Ok(BodyMode::Discard)
    }

    fn handle(&self, _: &HttpContext) -> Response {
        self.0.clone()
    }
}

#[derive(Clone)]
struct Methods {
    handlers: Handlers,
    not_allowed: Arc<dyn Handler>,
}

impl Methods {
    fn new(handlers: Handlers) -> Self {
        let mut allow: BTreeSet<&str> = handlers.keys().map(String::as_str).collect();
        if handlers.contains_key("GET") {
            allow.insert("HEAD");
        }
        let allow = allow.into_iter().collect::<Vec<_>>().join(", ");
        Self {
            handlers,
            not_allowed: Fallback::reply(405, Some(allow)),
        }
    }
}

fn prepare_child(
    child: &Arc<dyn Handler>,
    ctx: &HttpContext,
) -> Result<Option<Arc<dyn Handler>>, u16> {
    Ok(Some(
        child.prepare_upload(ctx)?.unwrap_or_else(|| child.clone()),
    ))
}

#[cfg(test)]
thread_local! {
    pub(crate) static POLICY_CHECKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[derive(Clone, Default)]
struct PrefixIndex {
    boundaries: BTreeMap<String, Option<usize>>,
    groups: Vec<Methods>,
}

impl PrefixIndex {
    fn new(prefixes: BTreeMap<String, Handlers>) -> Self {
        let mut index = Self::default();
        // Prefixes form nested or disjoint intervals in lexical order. Visit
        // parents first, restoring their group at each child's exclusive end.
        // For example, /ab matches every path in [/ab, /ac).
        for (prefix, methods) in prefixes {
            let parent = index.lookup(&prefix);
            let mut end = prefix.clone();
            // Validated nonempty printable ASCII, so the successor always fits.
            let last = end.pop().expect("nonempty route prefix");
            end.push(char::from(last as u8 + 1));
            index.boundaries.insert(prefix, Some(index.groups.len()));
            index.boundaries.insert(end, parent);
            index.groups.push(Methods::new(methods));
        }
        index
    }

    fn lookup(&self, path: &str) -> Option<usize> {
        self.boundaries
            .range::<str, _>((Unbounded, Included(path)))
            .next_back()
            .and_then(|(_, group)| *group)
    }
}

#[derive(Debug, Clone)]
struct RequestPolicy {
    any_host: bool,
    allowed_hosts: HostIndex,
}

/// Canonical authorities shared by the worker's router and upstream encoders.
/// A host without a port covers all of its port-specific entries.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct HostIndex(Arc<[Authority]>);

impl HostIndex {
    pub(crate) fn matches(&self, host: &AuthorityRef<'_>) -> bool {
        if self.0.len() <= 16 {
            return self.0.iter().any(|allowed| {
                allowed.host == host.host && (allowed.port.is_none() || allowed.port == host.port)
            });
        }
        self.0
            .binary_search_by(|allowed| {
                allowed.host.as_str().cmp(&host.host).then_with(|| {
                    // A portless entry is the only entry for its name.
                    if allowed.port.is_none() {
                        std::cmp::Ordering::Equal
                    } else {
                        allowed.port.cmp(&host.port)
                    }
                })
            })
            .is_ok()
    }
}

// Fail closed for unvalidated configurations from standalone callers.
pub(crate) fn forwarded_hosts(config: &HttpConfig) -> HostIndex {
    RequestPolicy::new(config)
        .map(|policy| policy.allowed_hosts)
        .unwrap_or_default()
}

pub(super) fn worker_handler(
    config: &HttpConfig,
    custom: Option<Arc<dyn Handler>>,
    tls: &TlsContextManager,
) -> Result<(VirtualHostMatcher, HostIndex), String> {
    let matcher = if let Some(custom) = custom {
        VirtualHostMatcher::with_custom(config, custom)?
    } else {
        let mut handlers = config.route_handlers_with_tls(tls);
        VirtualHostMatcher::with_handler_factory(config, |route| handlers.build(route))?
    };
    let hosts = matcher.policy.allowed_hosts.clone();
    Ok((matcher, hosts))
}

impl RequestPolicy {
    fn new(config: &HttpConfig) -> Result<Self, String> {
        let any_host = config.allowed_hosts.iter().any(|host| host == "*");
        let mut hosts = config
            .allowed_hosts
            .iter()
            .filter(|host| host.as_str() != "*")
            .map(|host| parse_authority(host))
            .collect::<Result<Vec<_>, _>>()?;
        // A wildcard authorizes routing, but cannot vouch for a forwarded
        // Host, even if the list also contains explicit entries.
        let allowed_hosts = if any_host {
            HostIndex::default()
        } else {
            hosts.sort_unstable_by(|a, b| (&a.host, a.port).cmp(&(&b.host, b.port)));
            hosts.dedup_by(|next, prev| {
                next.host == prev.host && (prev.port.is_none() || next.port == prev.port)
            });
            HostIndex(hosts.into())
        };
        Ok(Self {
            any_host,
            allowed_hosts,
        })
    }
}

impl HttpConfig {
    /// Check that each authority can pass host and site selection on at least
    /// one cleartext listener. A bare host allows any port, including one
    /// added by a reverse proxy. Does not check routes or network reachability.
    pub fn validate_cleartext_hosts(&self, version: &str, hosts: &[String]) -> Result<(), String> {
        let policy = RequestPolicy::new(self)?;
        let mut pending = hosts
            .iter()
            .map(|name| parse_authority_ref(name))
            .collect::<Result<Vec<_>, _>>()?;
        let mut default_checked = false;
        for group in self.listener_groups() {
            if group.addresses.is_empty() || group.tls.is_some() || !group.supports(version) {
                continue;
            }
            if group.routing.listener.is_none() && std::mem::replace(&mut default_checked, true) {
                continue;
            }
            let sites = SiteIndex::new(group.routing)?;
            pending.retain(|host| {
                if policy.any_host || policy.allowed_hosts.matches(host) {
                    return !sites.accepts_host(&host.host, host.port);
                }
                // A port-specific allowlist and site must agree on the port.
                host.port.is_some()
                    || !policy.allowed_hosts.0.iter().any(|allowed| {
                        allowed.host == host.host && sites.accepts_host(&host.host, allowed.port)
                    })
            });
            if pending.is_empty() {
                return Ok(());
            }
        }
        if let Some(host) = pending.first() {
            return Err(format!(
                "no cleartext HTTP {version} listener accepts {:?}, check listen, allowed_hosts and sites",
                host.host
            ));
        }
        Ok(())
    }
}

impl VirtualHostMatcher {
    fn checked_site(&self, request: &HttpContext) -> Result<(&Dispatch, usize), u16> {
        let host = match request.host() {
            Some(raw_host) => {
                let host = parse_authority_ref(raw_host).map_err(|_| 400u16)?;
                if !self.policy.any_host && !self.policy.allowed_hosts.matches(&host) {
                    return Err(403);
                }
                Some(host)
            }
            None if request.version != Version::Http10 => return Err(400),
            None if !self.policy.any_host => return Err(403),
            None => None,
        };
        // A router behind a user-supplied wrapper cannot bind at startup.
        // Already-bound matchers have no worker table and skip this lookup.
        let routing = if let Some(worker) = &self.worker {
            match request.routing_listener.get() {
                Some(key) => worker.listeners.get(key.as_ref()).ok_or(421u16)?,
                None => &self.routing,
            }
        } else {
            &self.routing
        };
        let site = match &routing.sites {
            Some(sites) => sites.select(host.as_ref(), request.routing_sni())?,
            None => 0,
        };
        Ok((&routing.dispatch, site))
    }

    fn checked_target<'a>(
        &self,
        request: &'a HttpContext,
    ) -> Result<(&Dispatch, usize, Cow<'a, str>), u16> {
        #[cfg(test)]
        POLICY_CHECKS.set(POLICY_CHECKS.get() + 1);
        let (dispatch, site) = self.checked_site(request)?;
        let path = if request.method == "OPTIONS" && request.uri == "*" {
            Cow::Borrowed("*")
        } else {
            matcher::normalize_path(request.path()).ok_or(400u16)?
        };
        Ok((dispatch, site, path))
    }
}

// Only the path can change before Routing. Retain a reference to the
// checked site's table and take ownership only of decoded paths.
#[doc(hidden)]
pub struct PhaseTarget<'a> {
    pub(crate) normalized: Option<String>,
    routes: PhaseRoutes<'a>,
}

#[derive(Clone, Copy)]
enum PhaseRoutes<'a> {
    Table(&'a virtual_host::Router),
    Custom(&'a Arc<dyn Handler>),
}

impl<'a> PhaseRoutes<'a> {
    fn lookup(self, ctx: &HttpContext, path: &str) -> Selection<'a> {
        match self {
            Self::Table(router) => router.lookup(ctx, path),
            Self::Custom(h) => Selection::Handler(h, None),
        }
    }
}

impl PhaseTarget<'_> {
    pub(crate) fn select(&self, ctx: &HttpContext, path: &str) -> Arc<dyn Handler> {
        match self.routes.lookup(ctx, path).bind(ctx) {
            Selection::Handler(h, _) | Selection::Fallback(h) => h.clone(),
        }
    }
}

fn decoded_path(path: Cow<'_, str>) -> Option<String> {
    match path {
        Cow::Owned(path) => Some(path),
        Cow::Borrowed(_) => None,
    }
}

enum Selection<'a> {
    Handler(
        &'a Arc<dyn Handler>,
        Option<&'a Arc<crate::response::HeaderRules>>,
    ),
    Fallback(&'a Arc<dyn Handler>),
}

impl Selection<'_> {
    // Only dispatch pins the route for an asynchronous response. A caller
    // can validate a candidate and still dispatch through a different router.
    fn bind(self, ctx: &HttpContext) -> Self {
        if let Self::Handler(_, Some(rules)) = self {
            ctx.response_headers.get_or_init(|| rules.clone());
        }
        self
    }
}

/// Match authorities against the accepting listener's virtual hosts.
/// A standalone matcher uses the legacy module routes. Binding a listener
/// selects its compiled tables once, before any connections are accepted.
#[derive(Clone)]
pub struct VirtualHostMatcher {
    policy: RequestPolicy,
    routing: CompiledRoutes,
    // Only the unbound worker factory needs the other listeners and hooks.
    worker: Option<Arc<WorkerRoutes>>,
}

#[derive(Default)]
struct WorkerRoutes {
    listeners: BTreeMap<String, CompiledRoutes>,
    startup: Vec<Arc<dyn Handler>>,
}

#[derive(Clone)]
struct CompiledRoutes {
    sites: Option<Arc<SiteIndex>>,
    websocket: bool,
    dispatch: Dispatch,
}

#[derive(Clone)]
enum Dispatch {
    Hosts(Arc<[VirtualHost]>),
    // A module-level handler replaces configured paths but still passes
    // through the accepting listener's host and SNI checks.
    Custom(Arc<dyn Handler>, Option<Arc<str>>),
}

impl Dispatch {
    fn routes(&self, site: usize, ctx: &HttpContext) -> Result<PhaseRoutes<'_>, u16> {
        match self {
            Self::Hosts(hosts) => Ok(PhaseRoutes::Table(&hosts[site].router)),
            Self::Custom(handler, key) => {
                if let Some(key) = key {
                    if ctx.routing_listener.get_or_init(|| key.clone()) != key {
                        return Err(421);
                    }
                }
                Ok(PhaseRoutes::Custom(handler))
            }
        }
    }
}

impl std::fmt::Debug for VirtualHostMatcher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VirtualHostMatcher")
            .field("policy", &self.policy)
            .finish_non_exhaustive()
    }
}

impl VirtualHostMatcher {
    fn compile(
        config: &HttpConfig,
        mut build: impl FnMut(
            RoutingScope<'_>,
            Option<&str>,
            &mut Vec<Arc<dyn Handler>>,
        ) -> Result<Dispatch, String>,
    ) -> Result<Self, String> {
        let policy = RequestPolicy::new(config)?;
        let mut worker = WorkerRoutes::default();
        let mut compile = |scope: RoutingScope<'_>, key: Option<&str>| {
            let sites = if scope.sites.is_empty() {
                None
            } else {
                Some(Arc::new(SiteIndex::new(scope)?))
            };
            let websocket = scope
                .routes
                .iter()
                .chain(scope.sites.iter().flat_map(|s| &s.routes))
                .any(|route| route.websocket);
            let dispatch = build(scope, key, &mut worker.startup)?;
            Ok::<_, String>(CompiledRoutes {
                sites,
                websocket,
                dispatch,
            })
        };
        let routing = compile(config.default_routing(), None)?;
        for scope in config.routing_scopes().skip(1) {
            let key = scope.key().expect("explicit listener scope");
            let local = compile(scope, Some(&key))?;
            worker.listeners.insert(key, local);
        }
        Ok(Self {
            policy,
            routing,
            worker: Some(Arc::new(worker)),
        })
    }

    pub(crate) fn with_custom(
        config: &HttpConfig,
        inner: Arc<dyn Handler>,
    ) -> Result<Self, String> {
        Self::compile(config, |_, key, startup| {
            if key.is_none() {
                startup.push(inner.clone());
            }
            Ok(match inner.bind_listener(key)? {
                Some(bound) => Dispatch::Custom(bound, None),
                None => Dispatch::Custom(inner.clone(), key.map(Arc::from)),
            })
        })
    }

    pub(crate) fn for_listener(&self, key: Option<&str>) -> Result<Self, String> {
        let routing = match key {
            None => &self.routing,
            Some(key) => self
                .worker
                .as_ref()
                .and_then(|worker| worker.listeners.get(key))
                .ok_or_else(|| format!("router has no routes for HTTP listener {key}"))?,
        };
        Ok(Self {
            policy: self.policy.clone(),
            routing: routing.clone(),
            worker: None,
        })
    }

    /// Compile each configured virtual host once. Standalone calls use the
    /// implicit listener. HttpModule binds the matcher to each listener's
    /// published sites, including when returned from a custom factory.
    pub fn new(config: &HttpConfig) -> Result<Self, String> {
        let mut handlers = config.route_handlers();
        Self::with_handler_factory(config, |route| handlers.build(route))
    }

    /// Validate all tables, then call the factory once per route, starting
    /// with the module defaults and then each independent listener in order.
    pub fn with_handler_factory(
        config: &HttpConfig,
        mut build: impl FnMut(&RouteConfig) -> Result<Arc<dyn Handler>, String>,
    ) -> Result<Self, String> {
        config.validate()?;
        let mut seen = BTreeSet::new();
        Self::compile(config, |scope, key, startup| {
            let mut bind = |route: &RouteConfig| {
                let handler = build(route)?;
                // Deduplicate across sites before decorating individual routes
                // with their own caches. Shared backends only start once.
                if seen.insert(Arc::as_ptr(&handler).cast::<()>()) {
                    startup.push(handler.clone());
                }
                Ok(handler)
            };
            let prefix = scope.prefix();
            let cache_scope = crate::cache::shared::Scope::new(config, scope, key);
            let mut hosts = Vec::with_capacity(scope.sites.len() + 1);
            hosts.push(
                VirtualHost::new(0, &cache_scope, scope.routes, &mut bind)
                    .map_err(|e| format!("HTTP {prefix}{e}"))?,
            );
            for (i, site) in scope.sites.iter().enumerate() {
                hosts.push(
                    VirtualHost::new(i + 1, &cache_scope, &site.routes, &mut bind)
                        .map_err(|e| format!("HTTP {prefix}sites[{i}].{e}"))?,
                );
            }
            Ok(Dispatch::Hosts(hosts.into()))
        })
    }

    fn lookup(&self, request: &HttpContext) -> Result<Selection<'_>, u16> {
        Ok(self.probe(request)?.bind(request))
    }

    fn probe(&self, request: &HttpContext) -> Result<Selection<'_>, u16> {
        let (dispatch, site, path) = self.checked_target(request)?;
        Ok(dispatch.routes(site, request)?.lookup(request, &path))
    }

    /// Return the selected handler, or the router's own HTTP reply when no
    /// handler applies. A handler's response is always final.
    pub fn select(&self, ctx: &HttpContext) -> Result<&dyn Handler, Response> {
        match self.lookup(ctx).map_err(Response::empty)? {
            Selection::Handler(handler, _) => Ok(handler.as_ref()),
            Selection::Fallback(handler) => Err(handler.handle(ctx)),
        }
    }
}

impl Handler for VirtualHostMatcher {
    fn bind_listener(&self, key: Option<&str>) -> Result<Option<Arc<dyn Handler>>, String> {
        Ok(Some(Arc::new(self.for_listener(key)?)))
    }

    fn websocket_enabled(&self, _config: &HttpConfig) -> bool {
        self.routing.websocket
    }

    fn phase_target(&self, ctx: &HttpContext) -> Result<Option<PhaseTarget<'_>>, u16> {
        let (dispatch, site, path) = self.checked_target(ctx)?;
        Ok(Some(PhaseTarget {
            normalized: decoded_path(path),
            routes: dispatch.routes(site, ctx)?,
        }))
    }

    fn validate_websocket_head(&self, ctx: &HttpContext) -> Result<(), u16> {
        if let Selection::Handler(handler, _) = self.lookup(ctx)? {
            handler.validate_websocket_head(ctx)?;
        }
        Ok(())
    }

    fn websocket(&self, ctx: &HttpContext) -> Result<crate::websocket::Upgrade, Response> {
        self.select(ctx)?.websocket(ctx)
    }

    fn check_target(&self, ctx: &HttpContext) -> Result<(), u16> {
        self.checked_target(ctx).map(|_| ())
    }

    fn select_target(&self, ctx: &HttpContext) -> Result<Option<Arc<dyn Handler>>, u16> {
        match self.lookup(ctx)? {
            Selection::Handler(h, _) | Selection::Fallback(h) => Ok(Some(h.clone())),
        }
    }

    fn on_worker_start(&self, worker: &crate::ExchangeContext) -> Result<(), String> {
        let Some(compiled) = &self.worker else {
            return Ok(());
        };
        for routing in std::iter::once(&self.routing).chain(compiled.listeners.values()) {
            if let Dispatch::Hosts(hosts) = &routing.dispatch {
                for host in hosts.iter() {
                    for cache in &host.caches {
                        cache.start(worker);
                    }
                }
            }
        }
        for handler in &compiled.startup {
            handler.on_worker_start(worker)?;
        }
        Ok(())
    }

    fn prepare_upload(&self, ctx: &HttpContext) -> Result<Option<Arc<dyn Handler>>, u16> {
        match self.lookup(ctx)? {
            Selection::Handler(handler, _) => prepare_child(handler, ctx),
            Selection::Fallback(handler) => Ok(Some(handler.clone())),
        }
    }

    fn validate_head(&self, ctx: &HttpContext) -> Result<(), u16> {
        if let Selection::Handler(handler, _) = self.probe(ctx)? {
            handler.validate_head(ctx)?;
        }
        Ok(())
    }

    fn begin_body(&self, ctx: &HttpContext) -> Result<BodyMode, u16> {
        match self.lookup(ctx)? {
            Selection::Handler(handler, _) => handler.begin_body(ctx),
            _ => Ok(BodyMode::Discard),
        }
    }

    /// Compatibility entry point for bounded handlers. Use `respond` to
    /// support both buffered and streaming handlers.
    fn handle(&self, ctx: &HttpContext) -> Response {
        match self.select(ctx) {
            Ok(handler) => handler.handle(ctx),
            Err(response) => response,
        }
    }

    fn respond_http1(
        &self,
        ctx: &HttpContext,
        payload: &mut Option<crate::cache::StoredBody>,
    ) -> Reply {
        match self.select(ctx) {
            Ok(handler) => handler.respond_http1(ctx, payload),
            Err(response) => response.into(),
        }
    }

    fn respond_multiplexed(&self, ctx: &HttpContext) -> crate::handlers::Multiplexed {
        match self.select(ctx) {
            Ok(handler) => handler.respond_multiplexed(ctx),
            Err(response) => crate::handlers::Multiplexed::Ordinary(response.into()),
        }
    }

    fn respond(&self, ctx: &HttpContext) -> Reply {
        match self.select(ctx) {
            Ok(handler) => handler.respond(ctx),
            Err(response) => response.into(),
        }
    }
}

#[cfg(test)]
mod tests {
    mod sites;
    use super::*;
    use crate::Request;

    #[test]
    fn cleartext_preflight_respects_listener_scopes_and_effective_authority() {
        let table = toml::from_str(
            r#"
            allowed_hosts = ["one.test", "two.test:80", "three.test:80"]
            listen = [
                { address = "127.0.0.1:8080", sites = [{ server_names = ["one.test:8080"] }] },
                { address = "127.0.0.1:8081", sites = [{ server_names = ["TWO.test:80", "three.test:443"] }] },
            ]
            "#,
        )
        .unwrap();
        let mut config = HttpConfig::parse(Some(&table)).unwrap();
        let both = ["ONE.test".to_string(), "two.test".to_string()];
        config.validate_cleartext_hosts("v1", &both).unwrap();
        for host in ["one.test:80", "two.test:8080", "three.test", "unknown.test"] {
            assert!(
                config
                    .validate_cleartext_hosts("v1", &[host.into()])
                    .is_err()
            );
        }
        assert!(config.validate_cleartext_hosts("v2", &both).is_err());
        config.allowed_hosts = vec!["*".into()];
        config
            .validate_cleartext_hosts("v1", &["three.test".into()])
            .unwrap();
        assert!(
            config
                .validate_cleartext_hosts("v1", &["unknown.test".into()])
                .is_err()
        );
        assert!(
            HttpConfig::default()
                .validate_cleartext_hosts("v1", &both)
                .is_err()
        );
    }

    fn root_routes(matcher: &VirtualHostMatcher) -> &virtual_host::Router {
        let Dispatch::Hosts(hosts) = &matcher.routing.dispatch else {
            unreachable!()
        };
        &hosts[0].router
    }

    fn request(method: &str, uri: &str, host: Option<&str>) -> HttpContext {
        let request = Request {
            peer_addr: None,
            tcp: None,
            client_ip: None,
            tls: None,
            method: method.into(),
            uri: uri.into(),
            version: Version::Http11,
            headers: host
                .into_iter()
                .map(|value| Header {
                    name: "Host".into(),
                    value: value.into(),
                })
                .collect(),
            body: Vec::new(),
        };
        HttpContext::new(request, "router-test".into())
    }

    fn config(hosts: &[&str]) -> HttpConfig {
        HttpConfig {
            allowed_hosts: hosts.iter().map(|host| (*host).into()).collect(),
            routes: vec![RouteConfig {
                path: "/hello".into(),
                body: "你好 ${not_a_template}".into(),
                headers: [
                    ("Content-Type".into(), "text/plain; charset=utf-8".into()),
                    ("X-Test".into(), "static".into()),
                ]
                .into(),
                ..RouteConfig::default()
            }],
            ..HttpConfig::default()
        }
    }

    #[test]
    fn validation_probe_does_not_select_another_routes_response_headers() {
        let mut cfg = config(&["example.com"]);
        cfg.routes[0].response_set_headers = [("X-Route".into(), "probe".into())].into();
        let probe = Router::new(&cfg).unwrap();
        cfg.routes[0].response_set_headers = [("X-Route".into(), "selected".into())].into();
        let selected = Router::new(&cfg).unwrap();
        let ctx = request("GET", "/hello", Some("example.com"));
        probe.validate_head(&ctx).unwrap();
        let mut response = selected.handle(&ctx);
        crate::response::Metadata::from(&ctx)
            .prepare(&mut response.headers)
            .unwrap();
        assert_eq!(response.headers.last().unwrap().value, "selected");
    }

    #[test]
    fn guarded_router_forwards_the_original_context_to_the_selected_handler() {
        struct App(Arc<HttpContext>);
        impl Handler for App {
            fn validate_head(&self, ctx: &HttpContext) -> Result<(), u16> {
                assert!(std::ptr::eq(ctx, self.0.as_ref()));
                Ok(())
            }

            fn handle(&self, ctx: &HttpContext) -> Response {
                assert!(std::ptr::eq(ctx, self.0.as_ref()));
                Response {
                    status: 200,
                    headers: vec![],
                    body: ctx.request_id.as_bytes().into(),
                }
            }
        }

        let cfg = config(&["allowed"]);
        let ctx = Arc::new(request("GET", "/hello", Some("allowed")));
        let router =
            Router::with_handler_factory(&cfg, |_| Ok(Arc::new(App(ctx.clone())))).unwrap();
        let guarded = VirtualHostMatcher::with_custom(&cfg, Arc::new(router)).unwrap();
        let selected = guarded.prepare_upload(&ctx).unwrap().unwrap();
        for reply in [guarded.respond(&ctx), selected.respond(&ctx)] {
            let Reply::Buffered(reply) = reply else {
                panic!("expected an inline response");
            };
            assert_eq!(&*reply.body, ctx.request_id.as_bytes());
        }
    }

    #[test]
    fn selected_handler_owns_every_phase_and_its_result_is_final() {
        struct App;
        impl Handler for App {
            fn validate_head(&self, ctx: &HttpContext) -> Result<(), u16> {
                if ctx.header("reject").is_some() {
                    Err(409)
                } else {
                    Ok(())
                }
            }

            fn begin_body(&self, _: &HttpContext) -> Result<BodyMode, u16> {
                Ok(BodyMode::Buffer)
            }

            fn respond(&self, ctx: &HttpContext) -> Reply {
                Response {
                    status: 404,
                    headers: vec![],
                    body: ctx.body.clone().into(),
                }
                .into()
            }
        }

        let mut cfg = config(&["allowed"]);
        cfg.routes
            .push(route(MatchType::Prefix, "/", "GET", "other"));
        let mut built = 0;
        let router = Router::with_handler_factory(&cfg, |route| {
            built += 1;
            if route.path == "/hello" {
                Ok(Arc::new(App))
            } else {
                route.build_handler()
            }
        })
        .unwrap();
        assert_eq!(built, 2);
        let mut ctx = request("GET", "/hello?query", Some("allowed"));
        ctx.request.headers.push(Header {
            name: "reject".into(),
            value: "1".into(),
        });
        assert_eq!(router.validate_head(&ctx), Err(409));
        ctx.request.headers.pop();
        assert!(matches!(router.begin_body(&ctx), Ok(BodyMode::Buffer)));
        ctx.request.body = b"from handler".to_vec();
        let Reply::Buffered(reply) = router.respond(&ctx) else {
            panic!()
        };
        assert_eq!(reply.status, 404);
        assert_eq!(&*reply.body, b"from handler");
        ctx.request.method = "HEAD".into();
        let Reply::Buffered(reply) = router.respond(&ctx) else {
            panic!()
        };
        assert_eq!(&*reply.body, b"from handler");
        ctx.request.method = "POST".into();
        let Reply::Buffered(reply) = router.respond(&ctx) else {
            panic!()
        };
        assert_eq!(reply.status, 405);
        let denied = request("GET", "/hello", Some("denied"));
        assert_eq!(router.validate_head(&denied), Err(403));
        assert!(matches!(router.begin_body(&denied), Err(403)));
        assert_eq!(
            &*router
                .handle(&request("GET", "/other", Some("allowed")))
                .body,
            b"other"
        );
    }

    #[test]
    fn exact_path_ignores_query_and_serves_literal_body() {
        let router = Router::new(&config(&["*"])).unwrap();
        let response = router.handle(&request("GET", "/hello?x=1", Some("example.com")));
        assert_eq!(response.status, 200);
        assert_eq!(response.body.as_ref(), "你好 ${not_a_template}".as_bytes());
        assert_eq!(
            response.headers,
            [
                Header {
                    name: "Content-Type".into(),
                    value: "text/plain; charset=utf-8".into()
                },
                Header {
                    name: "X-Test".into(),
                    value: "static".into()
                }
            ]
        );
        for path in ["/hell", "/hello/", "/Hello", "/unknown"] {
            assert_eq!(
                router
                    .handle(&request("GET", path, Some("example.com")))
                    .status,
                404,
                "{path}"
            );
        }
    }

    fn route(kind: MatchType, path: &str, method: &str, body: &str) -> RouteConfig {
        RouteConfig {
            match_type: kind,
            path: path.into(),
            method: method.into(),
            body: body.into(),
            ..RouteConfig::default()
        }
    }

    #[test]
    fn prefixes_are_literal_case_sensitive_and_ignore_query() {
        let config = HttpConfig {
            routes: vec![
                route(MatchType::Prefix, "/api", "GET", "api"),
                route(MatchType::Prefix, "/assets/", "GET", "asset"),
                route(MatchType::Prefix, "/literal/:id/{name}/*", "GET", "literal"),
                route(MatchType::Regex, "/orders/[0-9]+", "GET", "order"),
                route(MatchType::Regex, "/a|/b", "GET", "alternative"),
            ],
            ..HttpConfig::default()
        };
        let router = Router::new(&config).unwrap();
        for (path, body) in [
            ("/api", "api"),
            ("/api?x=1", "api"),
            ("/api/42/more", "api"),
            ("/apix", "api"),
            ("/%61pi", "api"),
            ("/assets/", "asset"),
            ("/assets/css/app.css?x=1", "asset"),
            ("/literal/:id/{name}/*", "literal"),
            ("/literal/:id/{name}/*/more", "literal"),
            ("/orders/123?x=abc", "order"),
            ("//orders//%3123?x=abc", "order"),
            ("/a", "alternative"),
            ("/b", "alternative"),
        ] {
            let response = router.handle(&request("GET", path, Some("a")));
            assert_eq!(response.status, 200, "{path}");
            assert_eq!(response.body.as_ref(), body.as_bytes(), "{path}");
        }
        for path in [
            "/ap",
            "/API",
            "/other?x=/api",
            "/assets",
            "/literal/42/alice/file",
            "/orders/abc",
            "/orders/1/",
            "/prefix/orders/1",
            "/aa",
            "/bb",
        ] {
            assert_eq!(
                router.handle(&request("GET", path, Some("a"))).status,
                404,
                "{path}"
            );
        }
    }

    #[test]
    fn normalized_paths_cannot_bypass_specific_routes_or_method_checks() {
        let config = HttpConfig {
            routes: vec![
                route(MatchType::Prefix, "/", "GET", "public"),
                RouteConfig {
                    status: 403,
                    ..route(MatchType::Exact, "/admin", "GET", "forbidden")
                },
                route(MatchType::Prefix, "/private/", "POST", "restricted"),
                route(MatchType::Exact, "/%E9%9B%AA%20file", "GET", "encoded"),
            ],
            ..HttpConfig::default()
        };
        let router = Router::new(&config).unwrap();
        for path in ["/admin", "//admin", "/%61dmin", "///ad%6Din?x=/../%2f"] {
            let request = request("GET", path, Some("a"));
            assert_eq!(router.handle(&request).status, 403, "{path}");
            assert_eq!(request.uri, path);
        }
        let restricted = router.handle(&request("GET", "//%70rivate//doc", Some("a")));
        assert_eq!(restricted.status, 405);
        assert_eq!(restricted.headers[0].value, "POST");
        assert_eq!(
            router
                .handle(&request("GET", "/%e9%9b%aa%20file", Some("a")))
                .body
                .as_ref(),
            b"encoded"
        );
        for path in [
            "/%",
            "/%0",
            "/%fg",
            "/%00",
            "/%0a",
            "/%7F",
            "/%3F",
            "/%23",
            "/%2Fadmin",
            "/a%5cb",
            "/a\\b",
            "/%2561dmin",
            "/../admin",
            "/./admin",
            "/%2e/admin",
            "/a/.%2E/admin",
            "/%2E%2e",
            "/admin/.",
            "/admin/..",
        ] {
            assert_eq!(
                router.handle(&request("GET", path, Some("a"))).status,
                400,
                "{path}"
            );
        }
    }

    #[test]
    fn exact_then_longest_prefix_then_regex_precedes_method_selection() {
        let config = HttpConfig {
            routes: vec![
                route(MatchType::Regex, "/.*", "GET", "regex"),
                route(MatchType::Prefix, "/", "DELETE", "root"),
                route(MatchType::Prefix, "/users/admin", "POST", "admin"),
                route(MatchType::Prefix, "/users/", "GET", "users"),
                route(MatchType::Exact, "/users/me", "POST", "exact"),
                route(MatchType::Prefix, "/users/", "POST", "users post"),
                route(MatchType::Prefix, "/users/", "HEAD", "explicit head"),
            ],
            ..HttpConfig::default()
        };
        let router = Router::new(&config).unwrap();
        for (method, path, body) in [
            ("POST", "/users/me", "exact"),
            ("GET", "/users/42", "users"),
            ("POST", "/users/42", "users post"),
            ("HEAD", "/users/42", "explicit head"),
            ("POST", "/users/admin/settings", "admin"),
            ("DELETE", "/other", "root"),
        ] {
            let response = router.handle(&request(method, path, Some("a")));
            assert_eq!(response.status, 200);
            assert_eq!(response.body.as_ref(), body.as_bytes());
        }
        for (method, path, allow) in [
            ("GET", "/users/me", "POST"),
            ("GET", "/users/admin/settings", "POST"),
            ("DELETE", "/users/42", "GET, HEAD, POST"),
            ("GET", "/other", "DELETE"),
        ] {
            let response = router.handle(&request(method, path, Some("a")));
            assert_eq!(
                response.status, 405,
                "{method} {path} must not fall through"
            );
            assert_eq!(response.headers[0].value, allow);
        }
        let mut restricted = config;
        restricted.allowed_hosts = vec!["allowed".into()];
        let router = Router::new(&restricted).unwrap();
        assert_eq!(
            router
                .handle(&request("GET", "/users/42", Some("other")))
                .status,
            403
        );
    }

    #[test]
    fn longest_prefix_wins_independent_of_configuration_order() {
        let mut config = HttpConfig {
            routes: vec![
                route(MatchType::Prefix, "/a", "GET", "short"),
                route(MatchType::Prefix, "/abc", "GET", "long"),
                route(MatchType::Prefix, "/ab", "GET", "medium"),
            ],
            ..HttpConfig::default()
        };
        for _ in 0..2 {
            let router = Router::new(&config).unwrap();
            for (path, body) in [("/a", "short"), ("/ab", "medium"), ("/abcd", "long")] {
                assert_eq!(
                    router
                        .handle(&request("GET", path, Some("a")))
                        .body
                        .as_ref(),
                    body.as_bytes()
                );
                assert_eq!(
                    router
                        .handle(&request("HEAD", path, Some("a")))
                        .body
                        .as_ref(),
                    body.as_bytes()
                );
            }
            config.routes.reverse();
        }
    }

    #[test]
    fn prefix_boundaries_restore_parents_and_handle_adjacent_groups() {
        let prefixes = ["/a", "/ab", "/abc", "/abd", "/abz", "/ac", "/a~", "/c"];
        let config = HttpConfig {
            routes: prefixes
                .iter()
                .rev()
                .map(|prefix| route(MatchType::Prefix, prefix, "GET", prefix))
                .collect(),
            ..HttpConfig::default()
        };
        let router = Router::new(&config).unwrap();
        for base in ["/", "/a", "/ab", "/abc", "/c"] {
            for suffix in ['/', 'a', 'b', 'c', 'd', 'e', 'z', '{', '~'] {
                let path = format!("{base}{suffix}");
                let expected = prefixes
                    .iter()
                    .copied()
                    .filter(|prefix| path.starts_with(prefix))
                    .max_by_key(|prefix| prefix.len());
                let actual = root_routes(&router).methods_for_path(&path).map(|methods| {
                    methods.handlers["GET"]
                        .handler
                        .handle(&request("GET", &path, Some("host")))
                        .body
                });
                assert_eq!(actual.as_deref(), expected.map(str::as_bytes), "{path}");
            }
        }
    }

    #[test]
    fn combined_regexes_keep_full_path_anchors_and_first_matching_method_group() {
        let mut config = HttpConfig {
            routes: vec![
                route(MatchType::Regex, "/items/[0-9]+|/item", "POST", "first"),
                route(MatchType::Regex, "/items/.*", "GET", "later"),
                route(MatchType::Regex, "/items/[0-9]+|/item", "HEAD", "explicit"),
            ],
            ..HttpConfig::default()
        };
        for index in 0..10 {
            config.routes.push(route(
                MatchType::Regex,
                &format!("/path/{index}"),
                "GET",
                "other",
            ));
        }
        let router = Router::new(&config).unwrap();
        assert!(matches!(
            root_routes(&router).regexes,
            matcher::RegexGroups::Set(_)
        ));
        for (method, path, status, body) in [
            ("GET", "/items/42", 405, ""),
            ("HEAD", "/items/42", 200, "explicit"),
            ("POST", "/item", 200, "first"),
            ("GET", "/items/42suffix", 200, "later"),
            ("GET", "/itemx", 404, ""),
            ("GET", "/path/9", 200, "other"),
        ] {
            let response = router.handle(&request(method, path, Some("a")));
            assert_eq!(response.status, status, "{method} {path}");
            assert_eq!(response.body.as_ref(), body.as_bytes());
        }
    }

    #[test]
    fn matching_modes_share_literal_path_and_regex_groups_keep_first_order() {
        let config = HttpConfig {
            routes: vec![
                route(MatchType::Regex, "/users/", "GET", "regex"),
                route(MatchType::Prefix, "/users/", "GET", "prefix"),
                route(MatchType::Exact, "/users/", "GET", "exact"),
                route(MatchType::Regex, "/z/[0-9]+", "POST", "first"),
                route(MatchType::Regex, "/z/.*", "GET", "later"),
                route(MatchType::Regex, "/z/[0-9]+", "HEAD", "regex head"),
            ],
            ..HttpConfig::default()
        };
        let router = Router::new(&config).unwrap();
        for (method, path, body) in [
            ("GET", "/users/", "exact"),
            ("GET", "/users/a", "prefix"),
            ("POST", "/z/123", "first"),
            ("HEAD", "/z/123", "regex head"),
            ("GET", "/z/abc", "later"),
        ] {
            let response = router.handle(&request(method, path, Some("a")));
            assert_eq!(response.status, 200);
            assert_eq!(response.body.as_ref(), body.as_bytes());
        }
        let response = router.handle(&request("GET", "/z/123", Some("a")));
        assert_eq!(response.status, 405);
        assert_eq!(response.headers[0].value, "HEAD, POST");
        assert_eq!(
            router.handle(&request("GET", "/missing", Some("a"))).status,
            404
        );
    }

    #[test]
    fn domain_allowlist_matches_case_trailing_dot_ipv6_and_optional_port() {
        let router = Router::new(&config(&[
            "EXAMPLE.com.",
            "api.example:8080",
            "[2001:db8::1]:8080",
            "127.0.0.1",
        ]))
        .unwrap();
        for host in [
            "example.COM",
            "example.com.:9876",
            "API.EXAMPLE:8080",
            "[2001:0DB8:0:0:0:0:0:1]:8080",
            "127.0.0.1:4321",
        ] {
            assert_eq!(
                router.handle(&request("GET", "/hello", Some(host))).status,
                200,
                "{host}"
            );
        }
        for host in [
            "evil.example",
            "api.example",
            "api.example:80",
            "[2001:db8::1]",
            "[2001:db8::1]:80",
            "127.0.0.2",
        ] {
            assert_eq!(
                router.handle(&request("GET", "/hello", Some(host))).status,
                403,
                "{host}"
            );
        }
    }

    #[test]
    fn large_host_index_collapses_aliases_and_preserves_port_restrictions() {
        let mut cfg = config(&[
            "example.com:443",
            "EXAMPLE.COM.",
            "example.com:80",
            "api.test:8080",
            "API.test.:8080",
            "api.test:8081",
            "[2001:db8::1]:80",
        ]);
        cfg.allowed_hosts
            .extend((0..512).rev().map(|i| format!("h{i}.test")));
        let router = Router::new(&cfg).unwrap();
        assert_eq!(router.policy.allowed_hosts.0.len(), 512 + 4);
        let forwarded = forwarded_hosts(&cfg);
        for (host, expected) in [
            ("example.com:99", 200),
            ("EXAMPLE.COM.", 200),
            ("api.test", 403),
            ("Api.test.:8080", 200),
            ("api.test:8081", 200),
            ("api.test:8082", 403),
            ("[2001:0DB8:0:0:0:0:0:1]:80", 200),
            ("[2001:db8::1]", 403),
            ("H511.test.:81", 200),
            ("h0.test", 200),
            ("h512.test", 403),
        ] {
            let ctx = request("GET", "/hello", Some(host));
            assert_eq!(router.handle(&ctx).status, expected, "{host}");
            assert_eq!(
                forwarded.matches(&parse_authority_ref(host).unwrap()),
                expected == 200,
                "{host}"
            );
        }
    }

    #[test]
    fn worker_wildcard_never_vouches_for_forwarded_hosts_even_in_a_large_list() {
        let mut cfg = config(&["*"]);
        cfg.allowed_hosts
            .extend((0..64).map(|i| format!("h{i}.test")));
        for custom in [None, Some(Fallback::reply(200, None))] {
            let (handler, forwarded) =
                worker_handler(&cfg, custom, &TlsContextManager::default()).unwrap();
            for host in ["h63.test", "unknown.test"] {
                let ctx = request("GET", "/hello", Some(host));
                assert_eq!(handler.validate_head(&ctx), Ok(()));
                assert!(!forwarded.matches(&parse_authority_ref(host).unwrap()));
            }
        }
        cfg.allowed_hosts[0] = "invalid host".into();
        assert!(worker_handler(&cfg, None, &TlsContextManager::default()).is_err());
        assert!(!forwarded_hosts(&cfg).matches(&parse_authority_ref("h63.test").unwrap()));
    }

    #[test]
    fn malformed_host_is_bad_request_even_with_wildcard() {
        for hosts in [vec!["*"], vec!["example.com"], vec![]] {
            let router = Router::new(&config(&hosts)).unwrap();
            for host in ["example.com,evil.com", "a:0", "::1", "a/b", "a b"] {
                assert_eq!(
                    router.handle(&request("GET", "/hello", Some(host))).status,
                    400,
                    "{host}"
                );
            }
        }
    }

    #[test]
    fn only_http10_allows_an_absent_host_with_an_explicit_wildcard() {
        for (hosts, expected) in [(vec!["*"], 200), (vec!["example.com"], 403), (vec![], 403)] {
            let router = Router::new(&config(&hosts)).unwrap();
            let mut ctx = request("GET", "/hello", None);
            for version in [Version::Http11, Version::Http2, Version::Http3] {
                ctx.request.version = version;
                assert_eq!(router.handle(&ctx).status, 400);
            }
            ctx.request.version = Version::Http10;
            assert_eq!(router.handle(&ctx).status, expected);
        }
    }

    #[test]
    fn server_options_obeys_host_policy_and_returns_supported_methods() {
        let router = Router::new(&config(&["example.test"])).unwrap();
        let options = router.handle(&request("OPTIONS", "*", Some("example.test")));
        assert_eq!(options.status, 204);
        assert_eq!(options.headers[0].name, "Allow");
        assert_eq!(options.headers[0].value, "GET, HEAD, OPTIONS");
        assert_eq!(
            router
                .handle(&request("OPTIONS", "*", Some("other.test")))
                .status,
            403
        );
    }

    #[test]
    fn static_get_and_head_share_the_compiled_representation() {
        let mut config = config(&["*"]);
        config.routes[0].body = "x".repeat(64 * 1024);
        let router = Router::new(&config).unwrap();
        let get = router.handle(&request("GET", "/hello", Some("a")));
        let again = router.handle(&request("GET", "/hello", Some("a")));
        let head = router.handle(&request("HEAD", "/hello", Some("a")));
        assert_eq!(get.body.len(), 64 * 1024);
        assert_eq!(get.body.as_ptr(), again.body.as_ptr());
        assert_eq!(get.body.as_ptr(), head.body.as_ptr());

        let wire =
            crate::v1::response::encode_response(&head, Version::Http11, true, false).unwrap();
        let wire = std::str::from_utf8(&wire).unwrap();
        assert!(wire.contains("Content-Length: 65536\r\n"));
        assert!(wire.ends_with("\r\n\r\n"));
    }

    #[test]
    fn head_falls_back_to_get_but_explicit_head_takes_priority() {
        let mut config = config(&["*"]);
        let router = Router::new(&config).unwrap();
        let get = router.handle(&request("GET", "/hello", Some("a")));
        let head = router.handle(&request("HEAD", "/hello?x", Some("a")));
        assert_eq!(get, head, "encoder must suppress the HEAD wire body");
        config.routes.push(RouteConfig {
            path: "/hello".into(),
            method: "HEAD".into(),
            status: 202,
            body: "explicit".into(),
            ..RouteConfig::default()
        });
        let router = Router::new(&config).unwrap();
        let head = router.handle(&request("HEAD", "/hello", Some("a")));
        assert_eq!(head.status, 202);
        assert_eq!(head.body.as_ref(), b"explicit");
    }

    #[test]
    fn method_mismatch_has_deterministic_allow_including_implicit_head() {
        let mut config = config(&["*"]);
        config.routes.push(RouteConfig {
            path: "/hello".into(),
            method: "POST".into(),
            ..RouteConfig::default()
        });
        let router = Router::new(&config).unwrap();
        let response = router.handle(&request("PUT", "/hello?query", Some("a")));
        assert_eq!(response.status, 405);
        assert_eq!(
            response.headers,
            [Header {
                name: "Allow".into(),
                value: "GET, HEAD, POST".into()
            }]
        );
        assert!(response.body.is_empty());
        assert_eq!(
            router.handle(&request("PUT", "/missing", Some("a"))).status,
            404
        );
        config.routes.remove(0);
        let router = Router::new(&config).unwrap();
        let response = router.handle(&request("HEAD", "/hello", Some("a")));
        assert_eq!(response.status, 405);
        assert_eq!(response.headers[0].value, "POST");
    }

    #[test]
    fn every_static_status_is_preserved_and_router_revalidates_manual_config() {
        let mut config = config(&["*"]);
        for status in 200..=599 {
            config.routes[0].status = status;
            config.routes[0].body.clear();
            let router = Router::new(&config).unwrap();
            assert_eq!(
                router.handle(&request("GET", "/hello", Some("a"))).status,
                status
            );
        }
        config.routes[0].status = 199;
        assert!(Router::new(&config).is_err());
    }

    #[test]
    fn largest_legal_custom_headers_leave_room_for_runtime_and_encoder_headers() {
        use crate::v1::response::encode_response;

        let mut config = config(&["*"]);
        let route = &mut config.routes[0];
        route.headers = (0..59)
            .map(|index| (format!("X-{index}"), String::new()))
            .collect();
        let serialized_bytes: usize = route
            .headers
            .iter()
            .map(|(name, value)| name.len() + value.len() + 4)
            .sum();
        route
            .headers
            .get_mut("X-0")
            .unwrap()
            .push_str(&"x".repeat(16 * 1024 - 512 - serialized_bytes));
        route.body = "x".repeat(64 * 1024);
        let router = Router::new(&config).unwrap();
        let mut response = router.handle(&request("GET", "/hello", Some("a")));
        assert_eq!(response.status, 200);
        assert_eq!(response.headers.len(), 59);
        response.headers.push(Header {
            name: "X-Request-Id".into(),
            value: "r".repeat(128),
        });
        for version in [Version::Http10, Version::Http11] {
            for close in [false, true] {
                let wire = encode_response(&response, version, false, close).unwrap();
                assert!(wire.starts_with(if version == Version::Http10 {
                    b"HTTP/1.0 200"
                } else {
                    b"HTTP/1.1 200"
                }));
                assert!(wire.ends_with(&response.body));
            }
        }
    }

    #[test]
    fn largest_legal_method_set_encodes_405_with_bounded_allow() {
        use crate::v1::response::encode_response;

        let mut config = config(&["*"]);
        config.routes = (0..31)
            .map(|index| RouteConfig {
                path: "/hello".into(),
                method: format!("M{index:031}"),
                ..RouteConfig::default()
            })
            .collect();
        config.routes.push(RouteConfig {
            path: "/hello".into(),
            ..RouteConfig::default()
        });
        let router = Router::new(&config).unwrap();
        let mut response = router.handle(&request("DELETE", "/hello", Some("a")));
        assert_eq!(response.status, 405);
        let allow = &response.headers[0].value;
        assert_eq!(allow.split(", ").count(), 33, "GET adds implicit HEAD");
        assert!(allow.len() < 8 * 1024);
        response.headers.push(Header {
            name: "X-Request-Id".into(),
            value: "r".repeat(128),
        });
        assert!(
            encode_response(&response, Version::Http11, false, true)
                .unwrap()
                .starts_with(b"HTTP/1.1 405 ")
        );
        config.routes.push(RouteConfig {
            path: "/hello".into(),
            method: "POST".into(),
            ..RouteConfig::default()
        });
        assert!(
            Router::new(&config).is_err(),
            "33 explicit methods must fail before serving"
        );
    }
}
