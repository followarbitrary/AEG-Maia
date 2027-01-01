//! Map the effective request authority to one immutable routing table.
//! Index zero is this listener’s default host. Named authorities follow in order.

use crate::config::RoutingScope;
use crate::types::{AuthorityRef, parse_authority, parse_authority_ref};
use std::collections::BTreeMap;

#[derive(Debug)]
pub(crate) struct SiteIndex {
    hosts: BTreeMap<String, usize>,
    ports: BTreeMap<u16, BTreeMap<String, usize>>,
    fallback: Option<usize>,
}

impl SiteIndex {
    pub(crate) fn new(config: RoutingScope<'_>) -> Result<Self, String> {
        let prefix = config.prefix();
        let mut index = Self {
            hosts: BTreeMap::new(),
            ports: BTreeMap::new(),
            fallback: (config.sites.is_empty() || !config.routes.is_empty()).then_some(0),
        };
        for (i, site) in config.sites.iter().enumerate() {
            if site.server_names.is_empty() {
                return Err(format!(
                    "HTTP {prefix}sites[{i}].server_names must not be empty"
                ));
            }
            for name in &site.server_names {
                let previous = if name == "*" {
                    if !config.routes.is_empty() {
                        return Err(format!(
                            "HTTP {prefix}sites[{i}].server_names wildcard conflicts with top-level routes"
                        ));
                    }
                    index.fallback.replace(i + 1)
                } else {
                    let host = parse_authority(name).map_err(|error| {
                        format!("HTTP {prefix}sites[{i}].server_names contains invalid authority {name:?}: {error}")
                    })?;
                    let names = match host.port {
                        Some(port) => index.ports.entry(port).or_default(),
                        None => &mut index.hosts,
                    };
                    names.insert(host.host, i + 1)
                };
                if previous.is_some() {
                    return Err(format!(
                        "HTTP {prefix}sites[{i}].server_names contains duplicate authority {name:?}"
                    ));
                }
            }
        }
        Ok(index)
    }

    fn lookup(&self, name: &str, port: Option<u16>) -> Option<usize> {
        port.and_then(|port| self.ports.get(&port))
            .and_then(|hosts| hosts.get(name))
            .or_else(|| self.hosts.get(name))
            .copied()
            .or(self.fallback)
    }

    // During preflight an unconstrained name may be sent with an explicit
    // port. At request time lookup() still requires the actual authority.
    pub(super) fn accepts_host(&self, name: &str, port: Option<u16>) -> bool {
        self.lookup(name, port).is_some()
            || (port.is_none() && self.ports.values().any(|hosts| hosts.contains_key(name)))
    }

    pub(super) fn select(
        &self,
        host: Option<&AuthorityRef<'_>>,
        sni: Option<&str>,
    ) -> Result<usize, u16> {
        if self.hosts.is_empty() && self.ports.is_empty() {
            return self.fallback.ok_or(421);
        }
        let port = host.and_then(|host| host.port);
        let selected = match host {
            Some(host) => self.lookup(&host.host, port),
            None => self.fallback,
        }
        .ok_or(421u16)?;
        // SNI is connection-scoped but each stream has its own authority.
        // Compare site identities (including aliases) at the requested port.
        if let Some(sni) = sni {
            if host.is_some_and(|host| host.host == sni) {
                return Ok(selected);
            }
            let sni = parse_authority_ref(sni).map_err(|_| 421u16)?;
            if sni.port.is_some() || self.lookup(&sni.host, port) != Some(selected) {
                return Err(421);
            }
        }
        Ok(selected)
    }
}
