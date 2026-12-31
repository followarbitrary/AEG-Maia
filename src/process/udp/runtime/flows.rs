//! Keep the common v4 lookup out of the much wider scoped-v6 table.
//! Both halves of the tuple include their port. A wildcard listener must
//! distinguish two requests to different local IPs from the same client.
use super::*;
use std::{
    collections::hash_map::Entry,
    net::{SocketAddrV4, SocketAddrV6},
};

type Pair<T> = (T, T);

#[derive(Default)]
pub(super) struct Flows {
    v4: HashMap<Pair<SocketAddrV4>, u64>,
    v6: HashMap<Pair<SocketAddrV6>, u64>,
}

impl Flows {
    #[cfg(target_os = "linux")]
    pub fn reserve(&mut self, addr: SocketAddr, n: usize) -> io::Result<()> {
        if addr.is_ipv4() {
            self.v4.try_reserve(n)
        } else {
            self.v6.try_reserve(n)
        }
        .map_err(io::Error::other)
    }
    pub fn get(&self, peer: SocketAddr, local: SocketAddr) -> Option<u64> {
        match (peer, local) {
            (SocketAddr::V4(p), SocketAddr::V4(l)) => self.v4.get(&(p, l)).copied(),
            (SocketAddr::V6(p), SocketAddr::V6(l)) => self.v6.get(&(p, l)).copied(),
            _ => None,
        }
    }
    pub fn insert(&mut self, peer: SocketAddr, local: SocketAddr, id: u64) -> io::Result<()> {
        fn add<T: std::hash::Hash + Eq>(
            map: &mut HashMap<Pair<T>, u64>,
            pair: Pair<T>,
            id: u64,
        ) -> io::Result<()> {
            let Entry::Vacant(entry) = map.entry(pair) else {
                return Err(invalid("duplicate UDP flow"));
            };
            entry.insert(id);
            Ok(())
        }
        match (peer, local) {
            (SocketAddr::V4(p), SocketAddr::V4(l)) => add(&mut self.v4, (p, l), id),
            (SocketAddr::V6(p), SocketAddr::V6(l)) => add(&mut self.v6, (p, l), id),
            _ => Err(invalid("UDP address family mismatch")),
        }
    }
    pub fn remove(&mut self, peer: SocketAddr, local: SocketAddr) {
        match (peer, local) {
            (SocketAddr::V4(p), SocketAddr::V4(l)) => self.v4.remove(&(p, l)),
            (SocketAddr::V6(p), SocketAddr::V6(l)) => self.v6.remove(&(p, l)),
            _ => None,
        };
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn preserve_destination_and_scope_without_wide_ipv4_buckets() {
        assert!(size_of::<Pair<SocketAddrV4>>() <= 12);
        let mut index = Flows::default();
        for (p, a, b) in [
            ("127.0.0.1:1", "127.0.0.2:2", "127.0.0.3:2"),
            ("[fe80::1%1]:5", "[fe80::2%1]:6", "[fe80::2%2]:6"),
        ] {
            let (p, a, b) = (p.parse().unwrap(), a.parse().unwrap(), b.parse().unwrap());
            index.insert(p, a, 1).unwrap();
            index.insert(p, b, 2).unwrap();
            assert!(index.insert(p, a, 3).is_err());
            assert_eq!(index.get(p, a), Some(1));
            index.remove(p, a);
            assert_eq!(index.get(p, a), None);
            assert_eq!(index.get(p, b), Some(2));
        }
    }
}
