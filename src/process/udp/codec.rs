//! Custody payloads inside the ordered channel. Hot frames carry a binary
//! version, opcode, key, then (for metadata) two u64 indices and four
//! addresses. Integers are little endian, IPs use network-order octets.
//! Barrier messages retain their JSON representation.
use super::{Key, Meta, Msg, invalid};
use std::{
    io,
    net::{SocketAddr, SocketAddrV6},
};

const VERSION: u8 = 0x81;
const REGISTER: u8 = 1;
const INSTALL: u8 = 2;
const RESOLVE: u8 = 3;
const ACCEPTED: u8 = 4;
const RELEASE: u8 = 5;
const REMOVE: u8 = 6;
const RESOLVED: u8 = 7;

fn fields(msg: &Msg) -> Option<(u8, &Key, Option<&Meta>)> {
    Some(match msg {
        Msg::Register(m) => (REGISTER, &m.key, Some(m)),
        Msg::Install(m) => (INSTALL, &m.key, Some(m)),
        Msg::Resolve(m) => (RESOLVE, &m.key, Some(m)),
        Msg::Accepted(k) => (ACCEPTED, k, None),
        Msg::Release(k) => (RELEASE, k, None),
        Msg::Remove(k) => (REMOVE, k, None),
        Msg::Resolved(k) => (RESOLVED, k, None),
        _ => return None,
    })
}

fn size(addr: &SocketAddr) -> usize {
    if addr.is_ipv4() { 7 } else { 27 }
}

fn put(out: &mut Vec<u8>, addr: &SocketAddr) {
    match addr {
        SocketAddr::V4(a) => {
            out.push(4);
            out.extend_from_slice(&a.ip().octets());
            out.extend_from_slice(&a.port().to_le_bytes());
        }
        SocketAddr::V6(a) => {
            out.push(6);
            out.extend_from_slice(&a.ip().octets());
            out.extend_from_slice(&a.port().to_le_bytes());
            out.extend_from_slice(&a.flowinfo().to_le_bytes());
            out.extend_from_slice(&a.scope_id().to_le_bytes());
        }
    }
}

pub(super) fn encode(msg: &Msg) -> Vec<u8> {
    prefixed(msg, &[])
}
pub(super) fn prefixed(msg: &Msg, prefix: &[u8]) -> Vec<u8> {
    let Some((tag, key, meta)) = fields(msg) else {
        return serde_json::to_vec(msg).expect("UDP control");
    };
    let extra = meta.map_or(0, |m| {
        16 + size(&m.client) + size(&m.local) + size(&m.source) + size(&m.backend)
    });
    let mut out = Vec::with_capacity(prefix.len() + 10 + size(&key.0) + extra);
    out.extend_from_slice(prefix);
    out.extend_from_slice(&[VERSION, tag]);
    put(&mut out, &key.0);
    out.extend_from_slice(&key.1.to_le_bytes());
    if let Some(m) = meta {
        out.extend_from_slice(&(m.slot as u64).to_le_bytes());
        out.extend_from_slice(&(m.partition as u64).to_le_bytes());
        for addr in [&m.client, &m.local, &m.source, &m.backend] {
            put(&mut out, addr);
        }
    }
    out
}

fn take<const N: usize>(input: &mut &[u8]) -> io::Result<[u8; N]> {
    let (bytes, rest) = input
        .split_first_chunk()
        .ok_or_else(|| invalid("short UDP payload"))?;
    *input = rest;
    Ok(*bytes)
}

fn address(input: &mut &[u8]) -> io::Result<SocketAddr> {
    match take(input)? {
        [4] => Ok((take::<4>(input)?, u16::from_le_bytes(take(input)?)).into()),
        [6] => Ok(SocketAddrV6::new(
            take::<16>(input)?.into(),
            u16::from_le_bytes(take(input)?),
            u32::from_le_bytes(take(input)?),
            u32::from_le_bytes(take(input)?),
        )
        .into()),
        _ => Err(invalid("unknown UDP address family")),
    }
}

fn index(input: &mut &[u8]) -> io::Result<usize> {
    usize::try_from(u64::from_le_bytes(take(input)?)).map_err(|_| invalid("UDP index out of range"))
}

pub(super) fn decode(mut input: &[u8]) -> io::Result<Msg> {
    if matches!(input.first(), Some(b'"' | b'{')) {
        let msg = serde_json::from_slice(input).map_err(|_| invalid("malformed UDP control"))?;
        if fields(&msg).is_some() {
            return Err(invalid("UDP metadata must use binary encoding"));
        }
        return Ok(msg);
    }
    let [VERSION, tag] = take(&mut input)? else {
        return Err(invalid("unsupported UDP payload version"));
    };
    let key = (address(&mut input)?, u64::from_le_bytes(take(&mut input)?));
    let msg = match tag {
        ACCEPTED => Msg::Accepted(key),
        RELEASE => Msg::Release(key),
        REMOVE => Msg::Remove(key),
        RESOLVED => Msg::Resolved(key),
        REGISTER | INSTALL | RESOLVE => {
            let meta = Meta {
                key,
                slot: index(&mut input)?,
                partition: index(&mut input)?,
                client: address(&mut input)?,
                local: address(&mut input)?,
                source: address(&mut input)?,
                backend: address(&mut input)?,
            };
            match tag {
                REGISTER => Msg::Register(meta),
                INSTALL => Msg::Install(meta),
                _ => Msg::Resolve(meta),
            }
        }
        _ => return Err(invalid("unknown UDP metadata tag")),
    };
    if !input.is_empty() {
        return Err(invalid("trailing UDP metadata bytes"));
    }
    Ok(msg)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::Ipv6Addr;

    fn sample(v6: bool) -> Meta {
        let address = |n: u16| -> SocketAddr {
            if v6 {
                SocketAddrV6::new(
                    Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, n),
                    n,
                    0x12340 + u32::from(n),
                    25 + u32::from(n),
                )
                .into()
            } else {
                ([127, 0, 0, n as u8], n).into()
            }
        };
        Meta {
            key: (address(1), u64::MAX),
            slot: usize::MAX,
            partition: 29,
            client: address(2),
            local: address(3),
            source: address(4),
            backend: address(5),
        }
    }

    fn reject(bytes: &[u8]) {
        assert_eq!(
            decode(bytes).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
    }

    #[test]
    fn metadata_is_lossless_compact_and_strictly_framed() {
        let v4 = sample(false);
        let v6 = sample(true);
        let mixed = Meta {
            source: v6.source,
            backend: v6.backend,
            ..v4
        };
        for m in [v4, v6, mixed] {
            for msg in [
                Msg::Register(m),
                Msg::Install(m),
                Msg::Resolve(m),
                Msg::Accepted(m.key),
                Msg::Release(m.key),
                Msg::Remove(m.key),
                Msg::Resolved(m.key),
            ] {
                let mut wire = encode(&msg);
                let legacy = serde_json::to_vec(&msg).unwrap();
                assert!(wire.len() < legacy.len());
                assert_eq!(decode(&wire).unwrap(), msg);
                reject(&legacy);
                for end in 0..wire.len() {
                    reject(&wire[..end]);
                }
                wire.push(0);
                reject(&wire);
            }
        }
    }

    #[test]
    fn key_has_stable_wire_format_and_invalid_tags_fail_closed() {
        let msg = Msg::Accepted((([127, 0, 0, 1], 0x1234).into(), 1));
        let wire = encode(&msg);
        assert_eq!(
            wire,
            [0x81, 4, 4, 127, 0, 0, 1, 0x34, 0x12, 1, 0, 0, 0, 0, 0, 0, 0]
        );
        for (offset, invalid) in [(0, 0x82), (1, 0), (1, 8), (2, 5)] {
            let mut bytes = wire.clone();
            bytes[offset] = invalid;
            reject(&bytes);
        }
    }

    #[test]
    fn keeps_barrier_json_and_rejects_malformed_controls() {
        for msg in [Msg::Loaded, Msg::Pause(u64::MAX), Msg::Detached] {
            let bytes = encode(&msg);
            assert_eq!(bytes, serde_json::to_vec(&msg).unwrap());
            assert_eq!(decode(&bytes).unwrap(), msg);
        }
        reject(br#""Unknown""#);
        reject(br#""Loaded"{}"#);
        reject(br#"{"Pause":-1}"#);
    }
}
