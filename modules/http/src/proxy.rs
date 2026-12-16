//! Explicit TCP peer trust and right-to-left X-Forwarded-For resolution.

use crate::{Header, HttpConfig};
use serde::Deserialize;
use std::net::IpAddr;
use std::str::FromStr;

const MAX_FORWARDED_HOPS: usize = 32;

/// A numeric IP or aligned CIDR, parsed once when the configuration is loaded.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(try_from = "String")]
pub struct TrustedProxy {
    network: IpAddr,
    prefix: u8,
}

impl TryFrom<String> for TrustedProxy {
    type Error = &'static str;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        value.parse()
    }
}

impl FromStr for TrustedProxy {
    type Err = &'static str;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let (address, prefix) = match value.split_once('/') {
            Some((address, length)) => {
                if !length.bytes().all(|b| b.is_ascii_digit()) || length.starts_with('0') {
                    return Err("trusted_proxies requires a positive CIDR prefix");
                }
                let length = length
                    .parse::<u8>()
                    .map_err(|_| "invalid trusted_proxies prefix")?;
                (address, Some(length))
            }
            None => (value, None),
        };
        let ip = address
            .parse::<IpAddr>()
            .map_err(|_| "trusted_proxies requires an IP or CIDR")?;
        let network = ip.to_canonical();
        let mut prefix = prefix.unwrap_or(if ip.is_ipv4() { 32 } else { 128 });
        if ip != network {
            // ::ffff:192.0.2.0/120 is exactly 192.0.2.0/24. A /96 mapping
            // would grant trust to all IPv4 addresses.
            if prefix <= 96 {
                return Err("trusted_proxies mapped IPv6 prefixes must exceed 96");
            }
            prefix -= 96;
        }
        let host_bits_clear = match network {
            IpAddr::V4(v4) => {
                prefix <= 32 && v4.to_bits().trailing_zeros() >= u32::from(32 - prefix)
            }
            IpAddr::V6(v6) => {
                prefix <= 128 && v6.to_bits().trailing_zeros() >= u32::from(128 - prefix)
            }
        };
        if !host_bits_clear {
            return Err("trusted_proxies CIDR prefix out of range or network has host bits set");
        }
        Ok(Self { network, prefix })
    }
}

impl TrustedProxy {
    fn contains(self, ip: IpAddr) -> bool {
        let common_bits = match (self.network, ip) {
            (IpAddr::V4(a), IpAddr::V4(b)) => (a.to_bits() ^ b.to_bits()).leading_zeros(),
            (IpAddr::V6(a), IpAddr::V6(b)) => (a.to_bits() ^ b.to_bits()).leading_zeros(),
            _ => return false,
        };
        common_bits >= u32::from(self.prefix)
    }
}

impl HttpConfig {
    pub(crate) fn is_trusted_proxy(&self, ip: IpAddr) -> bool {
        let ip = ip.to_canonical();
        self.trusted_proxies.iter().any(|net| net.contains(ip))
    }

    /// Call only for a trusted transport peer, once the request head is valid.
    /// Repeated fields have the same order as a single comma-separated list.
    /// Anything left of the first untrusted hop is controlled by that hop.
    pub(crate) fn forwarded_client_ip(
        &self,
        headers: &[Header],
    ) -> Result<Option<IpAddr>, &'static str> {
        let chain = headers
            .iter()
            .rev()
            .filter(|header| header.name.eq_ignore_ascii_case("x-forwarded-for"))
            .flat_map(|header| header.value.rsplit(','));
        let mut client = None;
        for (index, raw) in chain.enumerate() {
            if index >= MAX_FORWARDED_HOPS {
                return Err("too many X-Forwarded-For hops");
            }
            let ip = raw
                .trim_matches([' ', '\t'])
                .parse::<IpAddr>()
                .map_err(|_| "invalid X-Forwarded-For address")?
                .to_canonical();
            client = Some(ip);
            if !self.is_trusted_proxy(ip) {
                break;
            }
        }
        Ok(client)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> HttpConfig {
        let proxies =
            r#"trusted_proxies = ["192.0.2.8", "198.51.100.0/24", "2001:db8::/48", "::1"]"#;
        HttpConfig::parse(Some(&proxies.parse::<toml::Value>().unwrap())).unwrap()
    }

    fn xff(value: &str) -> Header {
        Header {
            name: "X-Forwarded-For".into(),
            value: value.into(),
        }
    }

    #[test]
    fn trusted_proxies_use_ip_and_cidr_boundaries_and_canonicalize_mapped_addresses() {
        let mut config = config();
        for (addr, trusted) in [
            ("192.0.2.7", false),
            ("192.0.2.8", true),
            ("::ffff:192.0.2.8", true),
            ("198.51.100.0", true),
            ("198.51.100.255", true),
            ("::ffff:198.51.100.128", true),
            ("198.51.101.1", false),
            ("::1", true),
            ("::2", false),
            ("2001:db8:0:ffff::1", true),
            ("2001:db8:1::", false),
        ] {
            let ip = addr.parse().unwrap();
            assert_eq!(config.is_trusted_proxy(ip), trusted, "{addr}");
            assert!(!HttpConfig::default().is_trusted_proxy(ip));
        }
        config.trusted_proxies = vec!["::ffff:192.0.2.0/120".parse().unwrap()];
        assert!(config.is_trusted_proxy("192.0.2.42".parse().unwrap()));
        assert!(!config.is_trusted_proxy("192.0.3.42".parse().unwrap()));
        assert!(!config.is_trusted_proxy("::c000:22a".parse().unwrap()));
    }

    #[test]
    fn invalid_networks_and_trust_everyone_are_configuration_errors() {
        for addr in [
            "",
            "localhost",
            "*",
            "127.0.0.1:8080",
            "0.0.0.0/0",
            "::/0",
            "::ffff:0:0/96",
            "::ffff:0:0/95",
            "192.0.2.0/33",
            "::/129",
            "192.0.2.1/24",
            "2001:db8::1/48",
            "192.0.2.0/24/32",
            "192.0.2.0/",
            "192.0.2.0/+24",
            "192.0.2.0/024",
        ] {
            let raw = format!("trusted_proxies = [{addr:?}]");
            let error = HttpConfig::parse(Some(&raw.parse::<toml::Value>().unwrap())).unwrap_err();
            assert!(error.contains("trusted_proxies"), "{addr}: {error}");
        }
        let mut config = HttpConfig {
            trusted_proxies: vec!["192.0.2.8".parse().unwrap(); 256],
            ..HttpConfig::default()
        };
        config.validate().unwrap();
        config.trusted_proxies.push("::1".parse().unwrap());
        assert!(config.validate().is_err());
    }

    #[test]
    fn repeated_forwarding_headers_stop_at_the_first_untrusted_hop_from_the_right() {
        let config = config();
        let other = Header {
            name: "X-Real-IP".into(),
            value: "203.0.113.1".into(),
        };
        assert_eq!(
            config.forwarded_client_ip(std::slice::from_ref(&other)),
            Ok(None)
        );
        let headers = [
            xff("invalid, 192.0.2.7, ::ffff:203.0.113.23\t, 198.51.100.91"),
            other,
            Header {
                name: "x-FORWARDED-for".into(),
                value: "2001:db8::2, 192.0.2.8".into(),
            },
        ];
        assert_eq!(
            config.forwarded_client_ip(&headers),
            Ok(Some("203.0.113.23".parse().unwrap()))
        );
        for (raw, expected) in [
            ("192.0.2.7, 2001:db8:1::1, 192.0.2.8", "2001:db8:1::1"),
            ("198.51.100.1, ::1", "198.51.100.1"),
            ("::1", "::1"),
        ] {
            assert_eq!(
                config.forwarded_client_ip(&[xff(raw)]),
                Ok(Some(expected.parse().unwrap()))
            );
        }
    }

    #[test]
    fn invalid_forwarding_hops_fail_instead_of_skipping_to_a_claimed_client() {
        let config = config();
        for value in [
            "",
            "\t ",
            "unknown",
            "203.0.113.8,",
            "203.0.113.8,, ::1",
            "::1%scope",
            "[2001:db8::8]:80",
            "203.0.113.8:80",
            "\u{a0}192.0.2.8",
            "name.example",
        ] {
            assert!(
                config
                    .forwarded_client_ip(&[xff("203.0.113.5"), xff(value)])
                    .is_err(),
                "{value}"
            );
        }
        let mut chain = vec![xff("::1"); MAX_FORWARDED_HOPS];
        assert_eq!(
            config.forwarded_client_ip(&chain),
            Ok(Some("::1".parse().unwrap()))
        );
        chain.push(xff("::1"));
        assert!(config.forwarded_client_ip(&chain).is_err());
    }
}
