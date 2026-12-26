//! HTTP protocol selection for upstream TLS. Core owns the client credentials,
//! session stores and the transport-specific rustls configurations.

use super::{ProxyBackend, Upstream};
pub use aeg_maia::net::tls::ClientTlsPolicy as ProxyTlsConfig;
use aeg_maia::net::tls::{
    ClientTlsDeclaration, ClientTlsProtocol, QuicClientTlsContext, TcpClientTlsContext,
    TlsContextManager,
};
use std::collections::BTreeSet;
use std::time::Duration;

const HTTP1: &[u8] = b"http/1.1";
const HTTP2: &[u8] = b"h2";
const HTTP3: &[u8] = b"h3";

fn declaration(location: String, policy: ProxyTlsConfig, bound: bool) -> ClientTlsDeclaration {
    use ClientTlsProtocol::{Quic, Tcp};
    // Always validate explicit files, even for unused or fully overridden
    // policies. Only bound policies need contexts and platform trust roots.
    let protocols = if bound {
        vec![
            Tcp(HTTP1.to_vec()),
            Tcp(HTTP2.to_vec()),
            Quic(HTTP3.to_vec()),
        ]
    } else {
        Vec::new()
    };
    ClientTlsDeclaration {
        location,
        policy,
        protocols,
    }
}

fn declare_nodes(
    declarations: &mut Vec<ClientTlsDeclaration>,
    bound: bool,
    parent: Option<&ProxyTlsConfig>,
    parent_location: String,
    nodes: &[ProxyBackend],
    node_prefix: String,
) -> Result<(), String> {
    if let Some(policy) = parent {
        let inherited = bound && nodes.iter().any(|node| node.tls.is_none());
        declarations.push(declaration(parent_location, policy.clone(), inherited));
    }
    for (index, node) in nodes.iter().enumerate() {
        if let Some(policy) = &node.tls {
            declarations.push(declaration(
                format!("{node_prefix}[{index}].tls"),
                policy.clone(),
                bound,
            ));
        } else if bound && parent.is_none() {
            if let Some(policy) = Upstream::parse(&node.address, None)?.tls {
                declarations.push(declaration(
                    format!("{node_prefix}[{index}].address"),
                    policy,
                    true,
                ));
            }
        }
    }
    Ok(())
}

pub(crate) fn declarations(
    config: &crate::HttpConfig,
) -> Result<Vec<ClientTlsDeclaration>, String> {
    // Resolve site overrides and fallback exactly as RouteHandlers does.
    let mut used = BTreeSet::new();
    for route in config.all_routes() {
        if let Some(name) = &route.proxy_upstream {
            let upstream = config
                .resolve_upstream(config.site_for_route(route), name)
                .ok_or_else(|| format!("unknown HTTP upstream group {name:?}"))?;
            used.insert(upstream.key);
        }
    }

    let mut declarations = Vec::new();
    let scopes = std::iter::once((None, String::new())).chain(
        config
            .sites
            .iter()
            .enumerate()
            .map(|(index, site)| (Some(site), format!("sites[{index}]."))),
    );
    for (site, prefix) in scopes {
        let (groups, routes) = match site {
            Some(site) => (&site.upstreams, &site.routes),
            None => (&config.upstreams, &config.routes),
        };
        for (name, group) in groups {
            let upstream = config
                .resolve_upstream(site, name)
                .ok_or_else(|| format!("unknown HTTP upstream group {name:?}"))?;
            declare_nodes(
                &mut declarations,
                used.contains(&upstream.key),
                group.tls.as_ref(),
                format!("{prefix}upstreams[{name:?}].tls"),
                &group.backends,
                format!("{prefix}upstreams[{name:?}].backends"),
            )?;
        }
        for (index, route) in routes.iter().enumerate() {
            if let Some(nodes) = &route.proxy_backends {
                declare_nodes(
                    &mut declarations,
                    true,
                    route.proxy_tls.as_ref(),
                    format!("{prefix}routes[{index}].proxy_tls"),
                    nodes,
                    format!("{prefix}routes[{index}].proxy_backends"),
                )?;
            } else if let Some(address) = &route.proxy_pass {
                if let Some(policy) = Upstream::parse(address, route.proxy_tls.as_ref())?.tls {
                    let field = if route.proxy_tls.is_some() {
                        "proxy_tls"
                    } else {
                        "proxy_pass"
                    };
                    declarations.push(declaration(
                        format!("{prefix}routes[{index}].{field}"),
                        policy,
                        true,
                    ));
                }
            }
        }
    }
    Ok(declarations)
}

#[derive(Debug)]
pub(super) struct ClientTls {
    pub(super) http1: TcpClientTlsContext,
    pub(super) http2: TcpClientTlsContext,
    pub(super) http3: QuicClientTlsContext,
    pub(super) timeout: Duration,
}

impl ClientTls {
    // A named group may serve regular HTTP, probes and WebSockets of any
    // version. Resolve handles once so dialing never needs a file or cache lookup.
    pub(super) fn prepare(
        tls: &TlsContextManager,
        policy: &ProxyTlsConfig,
        host: &str,
    ) -> Result<Self, String> {
        Ok(Self {
            http1: tls.client_tcp(policy, host, HTTP1)?,
            http2: tls.client_tcp(policy, host, HTTP2)?,
            http3: tls.client_quic(policy, host, HTTP3)?,
            timeout: Duration::from_millis(policy.handshake_timeout_ms),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn upstream_contexts_offer_only_the_selected_http_protocol() {
        let manager = TlsContextManager::default();
        let policy = ProxyTlsConfig {
            verify: false,
            handshake_timeout_ms: 3456,
            ..Default::default()
        };
        let first = ClientTls::prepare(&manager, &policy, "origin.test").unwrap();
        let second = ClientTls::prepare(&manager, &policy, "origin.test").unwrap();
        assert_eq!(first.timeout, Duration::from_millis(3456));
        assert_eq!(
            first.http1.client_config().alpn_protocols,
            [b"http/1.1".to_vec()]
        );
        assert_eq!(first.http2.client_config().alpn_protocols, [b"h2".to_vec()]);
        assert_eq!(first.http3.client_config().alpn_protocols, [b"h3".to_vec()]);
        assert!(Arc::ptr_eq(
            first.http1.client_config(),
            second.http1.client_config()
        ));
        assert!(Arc::ptr_eq(
            first.http2.client_config(),
            second.http2.client_config()
        ));
        assert!(Arc::ptr_eq(
            first.http3.client_config(),
            second.http3.client_config()
        ));
    }
}
