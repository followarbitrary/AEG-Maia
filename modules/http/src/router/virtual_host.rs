//! Compile one host independently. No path lookup can fall through to a
//! different host or select a listener.
use super::{
    Fallback, Handler, Handlers, HttpContext, MatchType, Methods, PrefixIndex, Route, RouteConfig,
    Selection, matcher,
};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

pub(super) struct VirtualHost {
    pub(super) router: Router,
    pub(super) caches: Vec<Arc<crate::cache::Cache>>,
}

pub(super) struct Router {
    server_options: Arc<dyn Handler>,
    not_found: Arc<dyn Handler>,
    routes: BTreeMap<String, Methods>,
    prefixes: PrefixIndex,
    pub(super) regexes: matcher::RegexGroups,
    regex_methods: Vec<Methods>,
}

impl VirtualHost {
    pub(super) fn new(
        site: usize,
        cache_scope: &crate::cache::shared::Scope,
        configured: &[RouteConfig],
        build: &mut impl FnMut(&RouteConfig) -> Result<Arc<dyn Handler>, String>,
    ) -> Result<Self, String> {
        let mut allow = BTreeSet::from(["OPTIONS"]);
        let mut routes: BTreeMap<String, Handlers> = BTreeMap::new();
        let mut prefixes: BTreeMap<String, Handlers> = BTreeMap::new();
        let mut patterns = Vec::new();
        let mut regex_methods = Vec::new();
        let mut indices = BTreeMap::new();
        // Each GET shares invalidation with writes to the same path group,
        // independently of route order and of any shared upstream handler.
        let mut caches = BTreeMap::new();
        let mut rules = Vec::with_capacity(configured.len());
        for (index, route) in configured.iter().enumerate() {
            let headers = crate::response::HeaderRules::compile(route)?.map(Arc::new);
            if let Some(options) = &route.cache {
                caches.insert(
                    (route.match_type, route.path.as_str()),
                    crate::cache::Cache::for_route(
                        options,
                        site,
                        index,
                        cache_scope,
                        headers.clone(),
                    ),
                );
            }
            rules.push(headers);
        }
        // During reload, an in-flight write can finish on a worker whose
        // configuration has no cache for this target. A single write-only
        // wrapper per table still publishes the master-wide epoch change.
        let mut writes = None;
        for (index, (route, response_headers)) in configured.iter().zip(rules).enumerate() {
            allow.insert(&route.method);
            let methods = match route.match_type {
                MatchType::Exact => routes.entry(route.path.clone()).or_default(),
                MatchType::Prefix => prefixes.entry(route.path.clone()).or_default(),
                MatchType::Regex => {
                    let index = indices.entry(route.path.as_str()).or_insert_with(|| {
                        let index = patterns.len();
                        patterns.push(route.path.as_str());
                        regex_methods.push(Handlers::new());
                        index
                    });
                    &mut regex_methods[*index]
                }
            };
            let handler = build(route).map_err(|error| format!("routes[{index}]: {error}"))?;
            // Static files negotiate before evaluating preconditions. Cache
            // encoded GET variants, but invalidate on the original write
            // status even when negotiation later produces a 406.
            let compress = |handler| match route.compression {
                Some(config) if config.gzip || config.brotli => {
                    crate::compression::bind(handler, config)
                }
                _ => handler,
            };
            let handler = match caches.get(&(route.match_type, route.path.as_str())) {
                Some(cache) if route.method == "GET" => {
                    if let Some(purge) = cache.purge_handler() {
                        methods.insert(
                            "PURGE".into(),
                            Route {
                                handler: purge,
                                response_headers: None,
                            },
                        );
                        allow.insert("PURGE");
                    }
                    cache.bind(compress(handler))
                }
                _ if matches!(route.method.as_str(), "GET" | "HEAD" | "OPTIONS" | "TRACE") => {
                    compress(handler)
                }
                cache => {
                    let cache = cache.unwrap_or_else(|| {
                        writes.get_or_insert_with(|| {
                            crate::cache::Cache::for_route(
                                &Default::default(),
                                site,
                                index,
                                cache_scope,
                                None,
                            )
                        })
                    });
                    compress(cache.bind(handler))
                }
            };
            methods.insert(
                route.method.clone(),
                Route {
                    handler,
                    response_headers,
                },
            );
        }
        if allow.contains("GET") {
            allow.insert("HEAD");
        }
        let allow = allow.into_iter().collect::<Vec<_>>().join(", ");
        Ok(Self {
            caches: caches.into_values().chain(writes).collect(),
            router: Router {
                // Allow is optional on OPTIONS. Omit an oversized union instead
                // of emitting an invalid head or advertising a partial list.
                server_options: Fallback::reply(204, (allow.len() <= 8 * 1024).then_some(allow)),
                not_found: Fallback::reply(404, None),
                routes: routes
                    .into_iter()
                    .map(|(path, methods)| (path, Methods::new(methods)))
                    .collect(),
                prefixes: PrefixIndex::new(prefixes),
                regexes: matcher::RegexGroups::new(&patterns)?,
                regex_methods: regex_methods.into_iter().map(Methods::new).collect(),
            },
        })
    }
}

impl Router {
    pub(super) fn lookup(&self, request: &HttpContext, path: &str) -> Selection<'_> {
        if path == "*" {
            return Selection::Fallback(&self.server_options);
        }
        let Some(methods) = self.methods_for_path(path) else {
            return Selection::Fallback(&self.not_found);
        };
        // Extended CONNECT addresses the same WebSocket endpoint as an
        // HTTP/1.1 GET Upgrade. Keep CONNECT visible to callbacks and logs.
        let method = if request.version.is_multiplexed() && request.method == "CONNECT" {
            "GET"
        } else {
            request.method.as_str()
        };
        let handler = methods.handlers.get(method).or_else(|| {
            if request.method == "HEAD" {
                methods.handlers.get("GET")
            } else {
                None
            }
        });
        match handler {
            Some(route) => Selection::Handler(&route.handler, route.response_headers.as_ref()),
            None => Selection::Fallback(&methods.not_allowed),
        }
    }

    // Select the path group before the method. A more general route must not
    // bypass a more specific route's method restrictions. Prefixes use longest
    // literal match; only regex groups retain first-appearance config order.
    pub(super) fn methods_for_path(&self, path: &str) -> Option<&Methods> {
        self.routes
            .get(path)
            .or_else(|| {
                self.prefixes
                    .lookup(path)
                    .map(|index| &self.prefixes.groups[index])
            })
            .or_else(|| {
                self.regexes
                    .first_match(path)
                    .map(|index| &self.regex_methods[index])
            })
    }
}
