//! Compute a deterministic preference before taking the scheduler lock.
//! Retries reuse it and apply the current eligibility mask under that lock.
use super::{MAX_NODES, Origin};
use crate::response::HeaderRules;
use crate::{Header, ProxyBalance, Request};
use ring::digest::{self, SHA256};
use std::net::IpAddr;
use std::sync::Arc;

#[derive(Debug)]
pub(in crate::reverse_proxy) struct Affinity {
    key: Key,
    nodes: Box<[Node]>,
}

#[derive(Debug)]
enum Key {
    None,
    Uri,
    Path,
    Header(Box<str>),
    Cookie(Box<str>),
    Ip,
    Sticky(Box<str>),
}

#[derive(Debug)]
struct Node {
    id: u128,
    weight: f64,
}

#[derive(Debug, Default)]
pub(in crate::reverse_proxy) enum Preference {
    #[default]
    None,
    Ranked(Box<[u8]>),
    Sticky {
        index: Option<u8>,
        secure: bool,
        reserve_compression: bool,
        response_headers: Option<Arc<HeaderRules>>,
    },
}

impl Preference {
    // A named group can serve several routes. Only a sticky selection
    // needs to retain the client's header budget until the origin replies.
    pub(in crate::reverse_proxy) fn reserve_response_headers(&mut self, ctx: &crate::HttpContext) {
        if let Self::Sticky {
            response_headers, ..
        } = self
        {
            *response_headers = ctx.response_headers.get().cloned();
        }
    }

    pub(in crate::reverse_proxy) fn buffered_bytes(&self) -> usize {
        match self {
            Self::Ranked(order) => order.len(),
            _ => 0,
        }
    }

    pub(in crate::reverse_proxy) fn pick(&self, eligible: u64) -> Option<usize> {
        let available = |i: &u8| eligible & (1u64 << *i) != 0;
        match self {
            Self::None => None,
            Self::Ranked(order) => order.iter().copied().find(available),
            Self::Sticky { index, .. } => index.filter(available),
        }
        .map(usize::from)
    }
}

impl Affinity {
    pub(in crate::reverse_proxy) fn new(
        balance: ProxyBalance,
        hash_key: Option<&str>,
        sticky_cookie: Option<&str>,
        nodes: &[Arc<Origin>],
    ) -> Self {
        let key = match balance {
            ProxyBalance::RoundRobin | ProxyBalance::LeastConn => {
                return Self {
                    key: Key::None,
                    nodes: Box::default(),
                };
            }
            ProxyBalance::ConsistentHash => {
                match hash_key.unwrap_or(ProxyBalance::DEFAULT_HASH_KEY) {
                    "uri" => Key::Uri,
                    "path" => Key::Path,
                    key => match key.split_once(':') {
                        Some(("header", name)) => Key::Header(name.into()),
                        Some(("cookie", name)) => Key::Cookie(name.into()),
                        _ => unreachable!("validated hash key"),
                    },
                }
            }
            ProxyBalance::IpHash => Key::Ip,
            ProxyBalance::Sticky => Key::Sticky(
                sticky_cookie
                    .unwrap_or(ProxyBalance::DEFAULT_STICKY_COOKIE)
                    .into(),
            ),
        };
        // The canonical authority survives reordering, DNS changes and reloads.
        // Cookie tokens are routing hints only, never authentication credentials.
        let nodes = nodes
            .iter()
            .map(|node| {
                let hash = digest::digest(&SHA256, node.key.authority.as_bytes());
                Node {
                    id: u128::from_be_bytes(hash.as_ref()[..16].try_into().unwrap()),
                    weight: f64::from(node.weight),
                }
            })
            .collect();
        Self { key, nodes }
    }

    pub(in crate::reverse_proxy) fn prepare(
        &self,
        request: &Request,
        reserve_compression: bool,
    ) -> Preference {
        let value = match &self.key {
            Key::None => return Preference::None,
            Key::Uri => Some(request.uri.as_str()),
            Key::Path => Some(request.path()),
            Key::Header(name) => request.header(name),
            Key::Cookie(name) => cookie_value(request, name),
            Key::Ip => {
                let ip = request
                    .client_ip
                    .or_else(|| request.peer_addr.map(|addr| addr.ip()));
                return match ip.map(|ip| ip.to_canonical()) {
                    Some(IpAddr::V4(ip)) => self.rank(&ip.octets()),
                    Some(IpAddr::V6(ip)) => self.rank(&ip.octets()),
                    None => Preference::None,
                };
            }
            Key::Sticky(name) => {
                let index = cookie_value(request, name)
                    .filter(|s| s.len() == 32 && s.bytes().all(|b| b.is_ascii_hexdigit()))
                    .and_then(|s| u128::from_str_radix(s, 16).ok())
                    .and_then(|id| self.nodes.iter().position(|node| node.id == id));
                return Preference::Sticky {
                    index: index.map(|i| i as u8),
                    secure: request.tls.is_some(),
                    reserve_compression,
                    response_headers: None,
                };
            }
        };
        value
            .filter(|s| !s.is_empty())
            .map_or(Preference::None, |s| self.rank(s.as_bytes()))
    }

    fn rank(&self, key: &[u8]) -> Preference {
        // Weighted rendezvous hashing. Each node gets an independent
        // exponential score with rate equal to its weight. Lowest wins.
        // Adding or removing a node cannot reorder the remaining scores.
        let mut prefix = digest::Context::new(&SHA256);
        prefix.update(key);
        let mut scores = [(0.0, 0u8); MAX_NODES];
        let scores = &mut scores[..self.nodes.len()];
        for (index, (slot, node)) in scores.iter_mut().zip(&self.nodes).enumerate() {
            let mut hash = prefix.clone();
            hash.update(&node.id.to_be_bytes());
            let bits = u64::from_be_bytes(hash.finish().as_ref()[..8].try_into().unwrap());
            // Midpoints of 2^52 bins keep both 0 and 1 out of the sample.
            let u = ((bits >> 12) as f64 + 0.5) / (1u64 << 52) as f64;
            *slot = (-u.ln() / node.weight, index as u8);
        }
        let id = |index: u8| self.nodes[index as usize].id;
        scores.sort_unstable_by(|a, b| a.0.total_cmp(&b.0).then_with(|| id(a.1).cmp(&id(b.1))));
        Preference::Ranked(scores.iter().map(|&(_, i)| i).collect())
    }

    pub(in crate::reverse_proxy) fn apply_cookie(
        &self,
        pref: &Preference,
        index: usize,
        status: u16,
        headers: &mut Vec<Header>,
    ) {
        let (
            Key::Sticky(name),
            Preference::Sticky {
                reserve_compression,
                response_headers,
                ..
            },
        ) = (&self.key, pref)
        else {
            return;
        };
        // Reserve this name even on errors and when the client is already
        // bound. Application cookies retain their original order and values.
        headers.retain(|field| {
            !field.name.eq_ignore_ascii_case("set-cookie")
                || field
                    .value
                    .split_once('=')
                    .is_none_or(|(key, _)| key.trim() != name.as_ref())
        });
        // A route may still negotiate compression after the proxy returns.
        // Reserve both generated fields together. A cookie alone would let
        // shared caches replay a client's binding (RFC 9111 section 7.3).
        let (fields, _) = crate::config::response_limits(*reserve_compression);
        if status >= 500 || headers.len() + 2 > fields {
            return;
        }
        if let Some(cookie) = self.cookie(pref, index) {
            let control = Header {
                name: "cache-control".into(),
                value: "private, no-store".into(),
            };
            let original = headers.len();
            headers.extend([control, cookie]);
            if !HeaderRules::fits(response_headers.as_deref(), headers, *reserve_compression) {
                headers.truncate(original);
            }
        }
    }

    fn cookie(&self, pref: &Preference, index: usize) -> Option<Header> {
        let (
            Key::Sticky(name),
            Preference::Sticky {
                index: previous,
                secure,
                ..
            },
        ) = (&self.key, pref)
        else {
            return None;
        };
        if *previous == Some(index as u8) {
            return None;
        }
        let id = self.nodes[index].id;
        let secure = if *secure { "; Secure" } else { "" };
        Some(Header {
            name: "set-cookie".into(),
            value: format!("{name}={id:032x}; Path=/; HttpOnly; SameSite=Lax{secure}"),
        })
    }
}

fn cookie_value<'a>(request: &'a Request, name: &str) -> Option<&'a str> {
    request
        .headers
        .iter()
        .filter(|h| h.name.eq_ignore_ascii_case("cookie"))
        .flat_map(|h| h.value.split(';'))
        .filter_map(|pair| pair.trim().split_once('='))
        .find_map(|(key, value)| (key == name).then_some(value))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::reverse_proxy::tests::test_request;
    use crate::{ProxyBackend, ReverseProxyHandler};

    fn origins(weights: &[u16]) -> Vec<Arc<Origin>> {
        let backends: Vec<_> = weights
            .iter()
            .enumerate()
            .map(|(index, weight)| ProxyBackend {
                weight: *weight,
                ..ProxyBackend::new(format!("localhost:{}", 8080 + index))
            })
            .collect();
        ReverseProxyHandler::from_backends(&backends, None, None)
            .unwrap()
            .group
            .nodes
            .clone()
    }

    #[test]
    fn rendezvous_preserves_remaining_choices_across_order_and_membership_changes() {
        let mut nodes = origins(&[3, 1, 1]);
        let two = Affinity::new(ProxyBalance::ConsistentHash, None, None, &nodes[..2]);
        let three = Affinity::new(ProxyBalance::ConsistentHash, Some("uri"), None, &nodes);
        nodes.reverse();
        let reversed = Affinity::new(ProxyBalance::ConsistentHash, None, None, &nodes);
        let mut request = test_request();
        let mut heavy = 0;
        let mut moved = 0;
        for i in 0..4096 {
            request.uri = format!("/item?id={i}");
            let old = two.prepare(&request, false).pick(3).unwrap();
            let pref = three.prepare(&request, false);
            let new = pref.pick(7).unwrap();
            assert_eq!(pref.pick(3), Some(old));
            assert_eq!(reversed.prepare(&request, false).pick(7), Some(2 - new));
            assert_eq!(pref.pick(0), None);
            if old != new {
                assert_eq!(new, 2);
                moved += 1;
            }
            heavy += usize::from(old == 0);
        }
        assert!((2850..3300).contains(&heavy), "3:1 split: {heavy}");
        assert!((650..1000).contains(&moved), "new node share: {moved}");
    }

    #[test]
    fn configured_keys_use_path_header_or_exact_cookie_name_across_multiple_fields() {
        let nodes = origins(&[1, 1, 1, 1]);
        let affinity = |key| Affinity::new(ProxyBalance::ConsistentHash, Some(key), None, &nodes);
        let header = affinity("header:X-Tenant");
        let cookie = affinity("cookie:session");
        let path = affinity("path");
        let mut request = test_request();
        assert_eq!(header.prepare(&request, false).pick(15), None);
        request.headers.push(Header {
            name: "Cookie".into(),
            value: "Session=ignored; session2=ignored".into(),
        });
        assert_eq!(cookie.prepare(&request, false).pick(15), None);
        request.headers.push(Header {
            name: "cookie".into(),
            value: "other=x; session=/ten=ant; last=y".into(),
        });
        request.headers.push(Header {
            name: "x-tenant".into(),
            value: "/ten=ant".into(),
        });
        request.uri = "/ten=ant?ignored".into();
        let expected = affinity("uri");
        let mut plain = test_request();
        plain.uri = "/ten=ant".into();
        for mask in 1..16 {
            let pick = expected.prepare(&plain, false).pick(mask).unwrap();
            for source in [&header, &cookie, &path] {
                assert_eq!(source.prepare(&request, false).pick(mask), Some(pick));
            }
        }
    }

    #[test]
    fn ip_hash_prefers_effective_ip_and_ignores_ports_and_spoofed_forwarding_headers() {
        let nodes = origins(&[3, 1]);
        let ip = Affinity::new(ProxyBalance::IpHash, None, None, &nodes);
        let mut peer = test_request();
        peer.headers.push(Header {
            name: "x-forwarded-for".into(),
            value: "203.0.113.10".into(),
        });
        assert_eq!(ip.prepare(&peer, false).pick(3), None);
        let mut client = test_request();
        client.peer_addr = Some("[2001:db8::1]:1234".parse().unwrap());
        let mut heavy = 0;
        for i in 1..=254 {
            peer.peer_addr = Some(format!("192.0.2.{i}:{i}").parse().unwrap());
            client.client_ip = Some(format!("::ffff:192.0.2.{i}").parse().unwrap());
            let choice = ip.prepare(&client, false).pick(3).unwrap();
            assert_eq!(ip.prepare(&peer, false).pick(3), Some(choice));
            heavy += usize::from(choice == 0);
        }
        assert!((160..220).contains(&heavy), "3:1 split: {heavy}");
    }

    #[test]
    fn sticky_preserves_the_transport_header_budget() {
        let nodes = origins(&[1, 1]);
        let sticky = Affinity::new(ProxyBalance::Sticky, None, None, &nodes);
        for compress in [false, true] {
            let pref = sticky.prepare(&test_request(), compress);
            let (limit, bytes) = crate::config::response_limits(compress);
            let mut pair = Vec::new();
            sticky.apply_cookie(&pref, 1, 200, &mut pair);
            assert_eq!(pair.len(), 2);
            let extra: usize = pair.iter().map(|h| h.name.len() + h.value.len() + 4).sum();
            let exact = bytes - extra - 5; // "x: " and CRLF
            for (count, len, fits) in [
                (limit - 2, 1, true),
                (limit - 1, 1, false),
                (1, exact, true),
                (1, exact + 1, false),
            ] {
                let mut headers = vec![
                    Header {
                        name: "x".into(),
                        value: "v".repeat(len)
                    };
                    count
                ];
                sticky.apply_cookie(&pref, 1, 200, &mut headers);
                assert_eq!(&headers[count..], if fits { &pair[..] } else { &[] });
            }
        }
    }

    #[test]
    fn sticky_reserves_only_its_cookie_and_never_binds_to_a_5xx_backend() {
        let nodes = origins(&[1, 1]);
        let sticky = Affinity::new(ProxyBalance::Sticky, None, Some("route"), &nodes);
        let pref = sticky.prepare(&test_request(), false);
        let field = |name: &str, value: &str| Header {
            name: name.into(),
            value: value.into(),
        };
        let keep = vec![
            field("Set-Cookie", "Route=case-sensitive"),
            field("set-cookie", "route_app=other; Path=/"),
            field("Set-Cookie", "app=route=value; HttpOnly"),
            field("x-debug", "route=unchanged"),
        ];
        let mut upstream = keep.clone();
        upstream.push(field("Set-Cookie", "route=old; Path=/"));
        upstream.push(field("SET-COOKIE", " route =duplicate; Secure"));
        let mut failed = upstream.clone();
        sticky.apply_cookie(&pref, 0, 500, &mut failed);
        assert_eq!(failed, keep);
        let mut success = upstream.clone();
        sticky.apply_cookie(&pref, 1, 302, &mut success);
        assert_eq!(success.pop(), sticky.cookie(&pref, 1));
        assert_eq!(
            success.pop(),
            Some(field("cache-control", "private, no-store"))
        );
        assert_eq!(success, keep);
        let plain = Affinity::new(ProxyBalance::RoundRobin, None, None, &nodes);
        let mut pass = upstream.clone();
        plain.apply_cookie(&Preference::None, 1, 200, &mut pass);
        assert_eq!(pass, upstream);
    }

    #[test]
    fn sticky_issues_on_first_contact_and_rebinds_only_when_the_backend_changes() {
        let mut nodes = origins(&[1, 1]);
        let sticky = Affinity::new(ProxyBalance::Sticky, None, None, &nodes);
        let mut request = test_request();
        let missing = sticky.prepare(&request, false);
        assert_eq!(missing.pick(3), None);
        let issued = sticky.cookie(&missing, 0).unwrap();
        assert_eq!(issued.name, "set-cookie");
        assert!(issued.value.starts_with("MAIA_ROUTE="));
        assert!(!issued.value.contains("localhost"));
        assert!(issued.value.ends_with("; Path=/; HttpOnly; SameSite=Lax"));
        let pair = issued.value.split_once(';').unwrap().0;
        request.headers.push(Header {
            name: "Cookie".into(),
            value: format!("app=1; {pair}"),
        });
        let pref = sticky.prepare(&request, false);
        assert_eq!(pref.pick(3), Some(0));
        assert_eq!(pref.pick(2), None);
        assert!(sticky.cookie(&pref, 0).is_none());
        assert_ne!(sticky.cookie(&pref, 1).unwrap(), issued);

        nodes.reverse();
        let reloaded = Affinity::new(ProxyBalance::Sticky, None, None, &nodes);
        assert_eq!(reloaded.prepare(&request, false).pick(3), Some(1));
        let custom = Affinity::new(ProxyBalance::Sticky, None, Some("route"), &nodes);
        request.tls = Some(Arc::new(aeg_maia::net::TlsHandshakeInfo {
            client_cert_sha256: None,
            server_name: None,
            negotiated_alpn: None,
            protocol_version: Some(0x0304),
            cipher_suite: None,
            resumed: false,
            client_hello: None,
        }));
        request.headers.last_mut().unwrap().value = "route=unknown".into();
        let unknown = custom.prepare(&request, false);
        assert_eq!(unknown.pick(3), None);
        let refreshed = custom.cookie(&unknown, 1).unwrap();
        assert!(refreshed.value.starts_with("route="));
        assert!(refreshed.value.ends_with("; Secure"));
    }
}
