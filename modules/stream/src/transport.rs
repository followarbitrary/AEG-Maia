//! Listener transport policy. Core prepares certificates and trust roots before
//! activation. Workers only bind the resulting generation-local handles.
use crate::{
    balance::Selection,
    config::{Target, TcpRoute},
};
use aeg_maia::net::{
    Connection,
    proxy_protocol::Version,
    tls::{
        ClientAuth, ClientTlsDeclaration, ClientTlsKey, ClientTlsProtocol, SniCertificateConfig,
        SniPolicy, TcpClientTlsContext, TcpTlsContext, TlsContextManager, TlsContextSpec,
    },
};
use serde::Deserialize;
use std::{
    collections::{HashMap, HashSet},
    io,
    net::IpAddr,
    time::Duration,
};

#[derive(Clone, Copy, Debug, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum SendProxy {
    #[default]
    Off,
    V1,
    V2,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ServerTls {
    certificate: String,
    private_key: String,
    handshake_timeout_ms: Option<u64>,
    #[serde(default)]
    client_auth: ClientAuth,
    client_ca_file: Option<String>,
    #[serde(default)]
    server_names: Vec<String>,
    #[serde(default)]
    sni: Vec<SniCertificateConfig>,
    #[serde(default)]
    unknown_sni: SniPolicy,
    #[serde(default)]
    missing_sni: SniPolicy,
}

impl ServerTls {
    fn spec(&self, name: &str) -> TlsContextSpec {
        let mut spec = TlsContextSpec {
            name: name.to_owned(),
            certificate: self.certificate.clone(),
            private_key: self.private_key.clone(),
            client_auth: self.client_auth,
            client_ca_file: self.client_ca_file.clone(),
            server_names: self.server_names.clone(),
            sni: self.sni.clone(),
            unknown_sni: self.unknown_sni,
            missing_sni: self.missing_sni,
            tcp_alpn: Some(Vec::new()),
            ..Default::default()
        };
        if let Some(timeout) = self.handshake_timeout_ms {
            spec.handshake_timeout_ms = timeout;
        }
        spec
    }
}

pub(crate) fn inbound(routes: &[TcpRoute]) -> Vec<TlsContextSpec> {
    routes
        .iter()
        .filter_map(|r| r.tls.as_ref().map(|s| s.spec(&r.name)))
        .collect()
}

pub(crate) fn outbound(routes: &[TcpRoute]) -> Vec<ClientTlsDeclaration> {
    routes
        .iter()
        .filter_map(|r| {
            Some(ClientTlsDeclaration {
                location: format!("stream.tcp[{:?}].upstream_tls", r.name),
                policy: r.upstream_tls.clone()?,
                protocols: vec![ClientTlsProtocol::TcpNoAlpn],
            })
        })
        .collect()
}

pub(crate) fn validate(route: &TcpRoute) -> Result<(), String> {
    let name = &route.name;
    if route.proxy_protocol == route.trusted_proxies.is_empty() {
        return Err(format!(
            "{name}: proxy_protocol and a nonempty trusted_proxies list must be configured together"
        ));
    }
    let mut seen = HashSet::new();
    for &ip in &route.trusted_proxies {
        if ip.is_unspecified()
            || ip.is_multicast()
            || ip.to_canonical() != ip
            || matches!(ip, IpAddr::V4(ip) if ip.is_broadcast())
            || !seen.insert(ip)
        {
            return Err(format!(
                "{name}: invalid or duplicate trusted_proxies address {ip}"
            ));
        }
    }
    if let Some(server) = &route.tls {
        server
            .spec(name)
            .validate_structure()
            .map_err(|error| format!("{name}: {error}"))?;
    }
    if let Some(client) = &route.upstream_tls {
        if !client.verify {
            return Err(format!(
                "{name}: upstream_tls must verify server certificates"
            ));
        }
        client
            .validate_structure()
            .map_err(|e| format!("{name}: upstream_tls.{e}"))?;
    }
    Ok(())
}

pub(crate) struct Transport {
    pub trusted: HashSet<IpAddr>,
    pub send: Option<Version>,
    pub server: Option<TcpTlsContext>,
    pub inspect_sni: bool,
    pub upstream: Option<UpstreamTls>,
}

impl Transport {
    pub fn new(route: &TcpRoute, manager: &TlsContextManager) -> Result<Self, String> {
        let server = route
            .tls
            .as_ref()
            .map(|_| manager.tcp("stream", &route.name).cloned())
            .transpose()?;
        let upstream = if let Some(policy) = &route.upstream_tls {
            let mut identities = HashMap::new();
            for backend in route
                .backends
                .iter()
                .chain(route.sni_routes.values().flatten())
            {
                // Verify an original DNS identity even when the chosen peer
                // is one of several IPs resolved for that backend.
                let host = match backend.host() {
                    Some(host) => host.to_owned(),
                    None => backend.address().expect("numeric backend").ip().to_string(),
                };
                let context = manager.client_tcp_without_alpn(policy, &host)?;
                identities.insert(backend.target.clone(), context);
            }
            Some(UpstreamTls {
                identities,
                timeout: Duration::from_millis(policy.handshake_timeout_ms),
            })
        } else {
            None
        };
        Ok(Self {
            trusted: route.trusted_proxies.iter().copied().collect(),
            send: match route.send_proxy_protocol {
                SendProxy::Off => None,
                SendProxy::V1 => Some(Version::V1),
                SendProxy::V2 => Some(Version::V2),
            },
            inspect_sni: !route.sni_routes.is_empty(),
            server,
            upstream,
        })
    }
}

pub(crate) struct UpstreamTls {
    identities: HashMap<Target, TcpClientTlsContext>,
    timeout: Duration,
}

impl UpstreamTls {
    pub fn key(&self, target: &Target) -> &ClientTlsKey {
        self.identities[target].key()
    }

    pub fn start(
        &self,
        connection: &mut Connection,
        backend: &Selection,
        budget: Duration,
    ) -> io::Result<()> {
        let identity = self
            .identities
            .get(backend.target())
            .ok_or(io::ErrorKind::InvalidInput)?;
        connection.start_tls_client_context(identity, self.timeout.min(budget))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn route(options: &str) -> Result<TcpRoute, String> {
        let route = toml::from_str(&format!(
            "name='edge'\nlisten='127.0.0.1:9001'\nbackends=['up.test:443']\n{options}"
        ))
        .map_err(|e| e.to_string())?;
        validate(&route)?;
        Ok(route)
    }

    #[test]
    fn proxy_assertions_require_an_explicit_trusted_peer() {
        for bad in [
            "proxy_protocol=true",
            "trusted_proxies=['127.0.0.1']",
            "proxy_protocol=true\ntrusted_proxies=['0.0.0.0']",
            "proxy_protocol=true\ntrusted_proxies=['::ffff:127.0.0.1']",
            "proxy_protocol=true\ntrusted_proxies=['::1','::1']",
            "send_proxy_protocol='v3'",
        ] {
            assert!(route(bad).is_err(), "{bad}");
        }
        route("proxy_protocol=true\ntrusted_proxies=['::1','127.0.0.1']\nsend_proxy_protocol='v2'")
            .unwrap();
        route("send_proxy_protocol='v1'").unwrap();
    }

    #[test]
    fn declares_both_tls_policies_and_validates_identity_before_worker_start() {
        let route =
            self::route("tls={certificate='leaf',private_key='key'}\nupstream_tls={ca_file='ca'}")
                .unwrap();
        let routes = [route];
        let server = inbound(&routes).pop().unwrap();
        assert_eq!(server.name, "edge");
        assert_eq!(server.tcp_alpn, Some(Vec::new()));
        let client = outbound(&routes).pop().unwrap();
        assert!(client.policy.verify);
        assert_eq!(client.protocols, [ClientTlsProtocol::TcpNoAlpn]);
        for bad in [
            "tls={certificate='a',private_key='b',client_auth='required'}",
            "tls={certificate='a',private_key='b',handshake_timeout_ms=0}",
            "upstream_tls={verify=false}",
            "upstream_tls={client_cert='only'}",
            "upstream_tls={server_name='*.example.org'}",
        ] {
            assert!(self::route(bad).is_err(), "{bad}");
        }
    }
}
