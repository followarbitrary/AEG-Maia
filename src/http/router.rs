//! In-memory exact-path static routing, with no filesystem or template execution.

use super::config::{HttpConfig, RouteConfig};
use super::types::{Authority, Handler, Header, Request, Response, Version, parse_authority};
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone)]
pub struct Router {
    any_host: bool,
    allowed_hosts: Vec<Authority>,
    routes: BTreeMap<String, BTreeMap<String, RouteConfig>>,
}

impl Router {
    pub fn new(config: &HttpConfig) -> Result<Self, String> {
        config.validate()?;
        let any_host = config.allowed_hosts.iter().any(|host| host == "*");
        let allowed_hosts = config
            .allowed_hosts
            .iter()
            .filter(|host| host.as_str() != "*")
            .map(|host| parse_authority(host))
            .collect::<Result<_, _>>()?;
        let mut routes: BTreeMap<String, BTreeMap<String, RouteConfig>> = BTreeMap::new();
        for route in &config.routes {
            routes
                .entry(route.path.clone())
                .or_default()
                .insert(route.method.clone(), route.clone());
        }
        Ok(Self {
            any_host,
            allowed_hosts,
            routes,
        })
    }

    fn empty(status: u16) -> Response {
        Response {
            status,
            headers: Vec::new(),
            body: Vec::new(),
        }
    }
}

impl Handler for Router {
    fn handle(&self, request: &Request) -> Response {
        match request.host() {
            Some(raw_host) => {
                let host = match parse_authority(raw_host) {
                    Ok(host) => host,
                    Err(_) => return Self::empty(400),
                };
                if !self.any_host
                    && !self.allowed_hosts.iter().any(|allowed| {
                        allowed.host == host.host
                            && (allowed.port.is_none() || allowed.port == host.port)
                    })
                {
                    return Self::empty(403);
                }
            }
            None if request.version == Version::Http11 => return Self::empty(400),
            None if !self.any_host => return Self::empty(403),
            None => {}
        }
        let Some(methods) = self.routes.get(request.path()) else {
            return Self::empty(404);
        };
        let route = methods.get(&request.method).or_else(|| {
            if request.method == "HEAD" {
                methods.get("GET")
            } else {
                None
            }
        });
        let Some(route) = route else {
            let mut allow: BTreeSet<&str> = methods.keys().map(String::as_str).collect();
            if methods.contains_key("GET") {
                allow.insert("HEAD");
            }
            return Response {
                status: 405,
                headers: vec![Header {
                    name: "Allow".into(),
                    value: allow.into_iter().collect::<Vec<_>>().join(", "),
                }],
                body: Vec::new(),
            };
        };
        // Preserve the representation for HEAD; the encoder suppresses wire body
        // bytes while deriving the same Content-Length that GET would carry.
        Response {
            status: route.status,
            headers: route
                .headers
                .iter()
                .map(|(name, value)| Header {
                    name: name.clone(),
                    value: value.clone(),
                })
                .collect(),
            body: route.body.as_bytes().to_vec(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(method: &str, uri: &str, host: Option<&str>) -> Request {
        Request {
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
        }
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
    fn exact_path_ignores_query_but_does_not_decode_or_evaluate() {
        let router = Router::new(&config(&["*"])).unwrap();
        let response = router.handle(&request("GET", "/hello?x=1", Some("example.com")));
        assert_eq!(response.status, 200);
        assert_eq!(response.body, "你好 ${not_a_template}".as_bytes());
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
        for path in ["/hell", "/hello/", "/Hello", "/%68ello", "/unknown"] {
            assert_eq!(
                router
                    .handle(&request("GET", path, Some("example.com")))
                    .status,
                404,
                "{path}"
            );
        }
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
    fn hostless_http10_requires_explicit_wildcard_and_http11_requires_host() {
        for (hosts, expected) in [(vec!["*"], 200), (vec!["example.com"], 403), (vec![], 403)] {
            let router = Router::new(&config(&hosts)).unwrap();
            let mut request = request("GET", "/hello", None);
            assert_eq!(router.handle(&request).status, 400);
            request.version = Version::Http10;
            assert_eq!(router.handle(&request).status, expected);
        }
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
        assert_eq!(head.body, b"explicit");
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
        use crate::http::v1::response::encode_response;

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
        use crate::http::v1::response::encode_response;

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
