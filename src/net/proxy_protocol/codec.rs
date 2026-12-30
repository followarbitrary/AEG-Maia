use super::{Command, MAX_V1_BYTES, MAX_V2_BYTES, ProxyEndpoints, ProxyInfo, Version};
use std::borrow::Cow;
use std::fmt;
use std::io::{self, ErrorKind, Write};
use std::net::{IpAddr, SocketAddr};

const SIGNATURE: &[u8; 12] = b"\r\n\r\n\0\r\nQUIT\n";
pub(super) const PREFIX: usize = 16;
const LOCAL: u8 = 0x20;
const PROXY: u8 = 0x21;

fn invalid() -> io::Error {
    ErrorKind::InvalidData.into()
}

// TCP6 uses hexadecimal groups even for IPv4-mapped addresses. The
// standard IPv6 formatter uses a dotted decimal suffix for those addresses.
struct V1Address(IpAddr);

impl fmt::Display for V1Address {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let IpAddr::V6(ip) = self.0 {
            if let [0, 0, 0, 0, 0, 0xffff, high, low] = ip.segments() {
                return write!(f, "::ffff:{high:x}:{low:x}");
            }
        }
        self.0.fmt(f)
    }
}

/// Encode a TCP PROXY header without copying or forwarding any TLVs. Source and
/// destination must have the same address family. Absent endpoints produce
/// UNKNOWN in v1 and PROXY UNSPEC in v2.
pub fn encode(version: Version, endpoints: Option<ProxyEndpoints>) -> io::Result<Vec<u8>> {
    let mut wire = [0; MAX_V1_BYTES];
    let len = encode_into(&mut wire, version, endpoints)?;
    Ok(wire[..len].to_vec())
}

// The largest outbound v2 header is TCP6 without TLVs (16 + 36 bytes).
pub(super) fn encode_into(
    storage: &mut [u8; MAX_V1_BYTES],
    version: Version,
    endpoints: Option<ProxyEndpoints>,
) -> io::Result<usize> {
    let mut wire = &mut storage[..];
    let Some(ProxyEndpoints {
        source,
        destination,
    }) = endpoints
    else {
        match version {
            Version::V1 => wire.write_all(b"PROXY UNKNOWN\r\n")?,
            Version::V2 => wire.write_all(&prefix(PROXY, 0, 0))?,
        }
        return Ok(MAX_V1_BYTES - wire.len());
    };
    if source.is_ipv4() != destination.is_ipv4() {
        return Err(io::Error::new(
            ErrorKind::InvalidInput,
            "PROXY endpoint address families differ",
        ));
    }
    if version == Version::V1 {
        write!(
            wire,
            "PROXY {} {} {} {} {}\r\n",
            if source.is_ipv4() { "TCP4" } else { "TCP6" },
            V1Address(source.ip()),
            V1Address(destination.ip()),
            source.port(),
            destination.port()
        )?;
        return Ok(MAX_V1_BYTES - wire.len());
    }
    let header = if source.is_ipv4() {
        prefix(PROXY, 0x11, 12)
    } else {
        prefix(PROXY, 0x21, 36)
    };
    wire.write_all(&header)?;
    for ip in [source.ip(), destination.ip()] {
        match ip {
            IpAddr::V4(ip) => wire.write_all(&ip.octets())?,
            IpAddr::V6(ip) => wire.write_all(&ip.octets())?,
        }
    }
    wire.write_all(&source.port().to_be_bytes())?;
    wire.write_all(&destination.port().to_be_bytes())?;
    Ok(MAX_V1_BYTES - wire.len())
}

fn prefix(command: u8, family: u8, len: u16) -> [u8; PREFIX] {
    let mut wire = [0; PREFIX];
    wire[..12].copy_from_slice(SIGNATURE);
    wire[12] = command;
    wire[13] = family;
    wire[14..].copy_from_slice(&len.to_be_bytes());
    wire
}

pub(super) fn local() -> [u8; PREFIX] {
    prefix(LOCAL, 0, 0)
}

/// Decode a single header at the beginning of a buffer. Returns the number of
/// bytes consumed alongside the metadata. An incomplete header returns
/// `Ok(None)`; malformed or over-limit headers return `InvalidData`.
pub fn decode(input: &[u8]) -> io::Result<Option<(ProxyInfo, usize)>> {
    match length(input)? {
        Some(len) if input.len() >= len => Ok(Some((parse(Cow::Borrowed(&input[..len]))?, len))),
        _ => Ok(None),
    }
}

// For v1 the length is known at CRLF. For v2 we can reject a bad length
// before allocating a variable-size buffer or waiting for its contents.
pub(super) fn length(input: &[u8]) -> io::Result<Option<usize>> {
    if input.first() != Some(&b'\r') {
        let line = &input[..input.len().min(MAX_V1_BYTES)];
        if !line.starts_with(b"PROXY ") && !b"PROXY ".starts_with(line) {
            return Err(invalid());
        }
        if let Some(end) = line.iter().position(|&b| b == b'\n') {
            if end == 0 || line[end - 1] != b'\r' || line[..end - 1].contains(&b'\r') {
                return Err(invalid());
            }
            return Ok(Some(end + 1));
        }
        if line.len() == MAX_V1_BYTES || line.strip_suffix(b"\r").unwrap_or(line).contains(&b'\r') {
            return Err(invalid());
        }
        return Ok(None);
    }
    if !input.starts_with(SIGNATURE) && !SIGNATURE.starts_with(input) {
        return Err(invalid());
    }
    if input
        .get(12)
        .is_some_and(|&command| !matches!(command, LOCAL | PROXY))
    {
        return Err(invalid());
    }
    if input.len() < PREFIX {
        return Ok(None);
    }
    let len = PREFIX + usize::from(u16::from_be_bytes([input[14], input[15]]));
    if len > MAX_V2_BYTES || (input[12] == PROXY && len < PREFIX + address_len(input[13])?) {
        return Err(invalid());
    }
    Ok(Some(len))
}

fn address_len(family: u8) -> io::Result<usize> {
    match family {
        0 => Ok(0),
        0x11 | 0x12 => Ok(12),
        0x21 | 0x22 => Ok(36),
        0x31 | 0x32 => Ok(216),
        _ => Err(invalid()),
    }
}

fn port(s: &str) -> io::Result<u16> {
    if (s.len() > 1 && s.starts_with('0')) || !s.as_bytes().iter().all(u8::is_ascii_digit) {
        return Err(invalid());
    }
    s.parse().map_err(|_| invalid())
}

fn text(line: &[u8]) -> io::Result<Option<ProxyEndpoints>> {
    // UNKNOWN has no address fields. Ignore an opaque suffix after the
    // separator, once length() has checked the line boundary.
    if line == b"PROXY UNKNOWN" || line.starts_with(b"PROXY UNKNOWN ") {
        return Ok(None);
    }
    if !line.iter().all(|&c| matches!(c, 0x20..=0x7e)) {
        return Err(invalid());
    }
    let line = std::str::from_utf8(line).map_err(|_| invalid())?;
    let mut fields = line.split(' ');
    let mut next = || fields.next().ok_or_else(invalid);
    if next()? != "PROXY" {
        return Err(invalid());
    }
    let ipv4 = match next()? {
        "TCP4" => true,
        "TCP6" => false,
        _ => return Err(invalid()),
    };
    let src: IpAddr = next()?.parse().map_err(|_| invalid())?;
    let dst: IpAddr = next()?.parse().map_err(|_| invalid())?;
    let source = SocketAddr::new(src, port(next()?)?);
    let destination = SocketAddr::new(dst, port(next()?)?);
    if fields.next().is_some() || src.is_ipv4() != ipv4 || dst.is_ipv4() != ipv4 {
        return Err(invalid());
    }
    Ok(Some(ProxyEndpoints {
        source,
        destination,
    }))
}

// Called only with a complete header after length() checked the command,
// family, and required address size. Move long buffers into the result.
pub(super) fn parse(wire: Cow<'_, [u8]>) -> io::Result<ProxyInfo> {
    if wire[0] == b'P' {
        return Ok(ProxyInfo {
            version: Version::V1,
            command: Command::Proxy,
            endpoints: text(&wire[..wire.len() - 2])?,
            tlvs: Vec::new(),
        });
    }
    if wire[12] == LOCAL {
        return Ok(ProxyInfo {
            version: Version::V2,
            command: Command::Local,
            endpoints: None,
            tlvs: Vec::new(),
        });
    }
    let family = wire[13];
    let start = PREFIX + address_len(family)?;
    let addresses = &wire[PREFIX..start];
    let endpoints = match family {
        0x11 | 0x21 => {
            let split = (addresses.len() - 4) / 2;
            let (src, rest) = addresses.split_at(split);
            let (dst, ports) = rest.split_at(split);
            let ip = |bytes: &[u8]| -> io::Result<IpAddr> {
                Ok(if family == 0x11 {
                    <[u8; 4]>::try_from(bytes).map_err(|_| invalid())?.into()
                } else {
                    <[u8; 16]>::try_from(bytes).map_err(|_| invalid())?.into()
                })
            };
            Some(ProxyEndpoints {
                source: SocketAddr::new(ip(src)?, u16::from_be_bytes([ports[0], ports[1]])),
                destination: SocketAddr::new(ip(dst)?, u16::from_be_bytes([ports[2], ports[3]])),
            })
        }
        // Treat valid but unsupported UDP and UNIX address blocks as UNSPEC.
        _ => None,
    };
    validate_tlvs(&wire, start)?;
    let tlvs = match wire {
        Cow::Borrowed(wire) => wire[start..].to_vec(),
        Cow::Owned(mut wire) => {
            wire.drain(..start);
            wire
        }
    };
    Ok(ProxyInfo {
        version: Version::V2,
        command: Command::Proxy,
        endpoints,
        tlvs,
    })
}

fn take_tlv<'a>(block: &mut &'a [u8]) -> io::Result<(u8, &'a [u8])> {
    let [kind, hi, lo, rest @ ..] = *block else {
        return Err(invalid());
    };
    let len = usize::from(u16::from_be_bytes([*hi, *lo]));
    let (value, tail) = rest.split_at_checked(len).ok_or_else(invalid)?;
    *block = tail;
    Ok((*kind, value))
}

fn validate_tlvs(wire: &[u8], start: usize) -> io::Result<()> {
    let mut block = &wire[start..];
    let mut crc = None;
    while !block.is_empty() {
        let (kind, value) = take_tlv(&mut block)?;
        match kind {
            0x03 => {
                if value.len() != 4 || crc.is_some() {
                    return Err(invalid());
                }
                crc = Some((wire.len() - block.len() - 4, value));
            }
            0x05 if value.len() > 128 => return Err(invalid()),
            0x20 => {
                // SSL has a client byte and a four-byte verification result.
                // Only one level of sub-TLV framing is defined.
                let mut sub = value.get(5..).ok_or_else(invalid)?;
                while !sub.is_empty() {
                    take_tlv(&mut sub)?;
                }
            }
            _ => {}
        }
    }
    if let Some((offset, expected)) = crc {
        let bytes = wire[..offset]
            .iter()
            .copied()
            .chain([0; 4])
            .chain(wire[offset + 4..].iter().copied());
        if crc32c(bytes).to_be_bytes() != expected {
            return Err(invalid());
        }
    }
    Ok(())
}

// Reflected Castagnoli polynomial. Only computed for an explicit CRC TLV.
fn crc32c(bytes: impl Iterator<Item = u8>) -> u32 {
    let mut crc = u32::MAX;
    for byte in bytes {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            crc = (crc >> 1) ^ (0x82f6_3b78 & 0u32.wrapping_sub(crc & 1));
        }
    }
    !crc
}
