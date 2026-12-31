//! Keep the common IPv4 row inline. The two connected endpoints always
//! have one family, independent of the listener family. Wide rows own
//! exactly one allocation, including any IPv6 scope IDs and flow labels.
use super::*;
use std::net::{SocketAddrV4, SocketAddrV6};

type Pair<T> = (T, T);
type V4 = Pair<SocketAddrV4>;
type V6 = Pair<SocketAddrV6>;

pub(super) enum Endpoints {
    V4(V4, V4),
    V4ToV6(V4, Box<V6>),
    V6ToV4(Box<V6>, V4),
    V6(Box<(V6, V6)>),
}
impl Endpoints {
    pub(super) fn new(m: &Meta) -> io::Result<Self> {
        use SocketAddr::{V4, V6};
        match (m.client, m.local, m.source, m.backend) {
            (V4(c), V4(l), V4(s), V4(b)) => Ok(Self::V4((c, l), (s, b))),
            (V4(c), V4(l), V6(s), V6(b)) => Ok(Self::V4ToV6((c, l), Box::new((s, b)))),
            (V6(c), V6(l), V4(s), V4(b)) => Ok(Self::V6ToV4(Box::new((c, l)), (s, b))),
            (V6(c), V6(l), V6(s), V6(b)) => Ok(Self::V6(Box::new(((c, l), (s, b))))),
            _ => Err(invalid("inconsistent UDP address pair")),
        }
    }
    pub(super) fn client(&self) -> Pair<SocketAddr> {
        match self {
            Self::V4(p, _) | Self::V4ToV6(p, _) => (p.0.into(), p.1.into()),
            Self::V6ToV4(p, _) => (p.0.into(), p.1.into()),
            Self::V6(p) => {
                let (c, l) = p.0;
                (c.into(), l.into())
            }
        }
    }
    pub(super) fn upstream(&self) -> Pair<SocketAddr> {
        match self {
            Self::V4(_, p) | Self::V6ToV4(_, p) => (p.0.into(), p.1.into()),
            Self::V4ToV6(_, p) => (p.0.into(), p.1.into()),
            Self::V6(p) => {
                let (s, b) = p.1;
                (s.into(), b.into())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::Ipv6Addr;
    #[test]
    fn compact_address_pairs_keep_family_scope_flowinfo_and_ports() {
        let v4 = (
            "127.0.0.2:8081".parse().unwrap(),
            "127.0.0.1:1024".parse().unwrap(),
        );
        let v6 = (
            SocketAddr::V6(SocketAddrV6::new("fe80::1".parse().unwrap(), 120, 41, 9)),
            SocketAddr::V6(SocketAddrV6::new(Ipv6Addr::LOCALHOST, 121, 55, 8)),
        );
        for (client, local) in [v4, v6] {
            for (source, backend) in [(v4.1, v4.0), (v6.1, v6.0)] {
                let m = Meta {
                    key: (local, 77),
                    client,
                    local,
                    source,
                    backend,
                    slot: 8,
                    partition: 4,
                };
                let endpoints = Endpoints::new(&m).unwrap();
                assert_eq!(endpoints.client(), (client, local));
                assert_eq!(endpoints.upstream(), (source, backend));
            }
        }
        assert!(size_of::<Endpoints>() <= 32);
    }
}
