//! Bounded capture of the first, unencrypted TLS ClientHello.
//!
//! This is wire input for later JA3 / JA4 client fingerprinting, not a
//! negotiated TLS summary or a complete JA4-family implementation. Order and
//! GREASE values are deliberately preserved; no fingerprint hashes are made.

use std::io;
#[cfg(windows)]
use std::ops::{Deref, DerefMut, Range};
use std::sync::Arc;
#[cfg(windows)]
use std::sync::OnceLock;

/// Maximum input consumed before the first ClientHello completes, including
/// TLS record headers. Bytes following that hello are never buffered or counted.
pub const MAX_CAPTURE_BYTES: usize = 128 * 1024;
const MAX_PLAINTEXT_RECORD_BYTES: usize = 16 * 1024;

/// One extension, in its original position and with its untouched wire payload.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Extension {
    pub id: u16,
    pub data: Vec<u8>,
}

/// The first ClientHello, preserving the wire order (including GREASE).
///
/// Use [Self::from_handshake] to construct a capture. [Self::iter_extensions]
/// and [Self::extension] borrow payloads without extra allocation. On Windows
/// they refer directly to the wire image until `hello.extensions` materializes
/// the owned list via `Deref`. Other platforms keep the original public fields.
#[derive(Clone, Debug)]
#[cfg_attr(not(windows), derive(Eq, PartialEq))]
pub struct ClientHello {
    /// Handshake type, uint24 length, and body; excludes TLS record headers.
    pub raw_handshake: Vec<u8>,
    pub legacy_version: u16,
    pub cipher_suites: Vec<u16>,
    #[cfg(not(windows))]
    pub extensions: Vec<Extension>,
    pub compression_methods: Vec<u8>,
    #[cfg(windows)]
    encoded: Range<usize>,
    #[cfg(windows)]
    owned: OnceLock<OwnedExtensions>,
}

fn extension_bytes(extensions: &Vec<Extension>) -> usize {
    extensions.capacity() * size_of::<Extension>()
        + extensions
            .iter()
            .map(|ext| ext.data.capacity())
            .sum::<usize>()
}

/// Compatibility view for callers requiring an owned extension list.
#[cfg(windows)]
#[derive(Clone, Debug)]
pub struct OwnedExtensions {
    pub extensions: Vec<Extension>,
    heap_bytes: usize,
}

#[cfg(windows)]
impl Deref for ClientHello {
    type Target = OwnedExtensions;

    fn deref(&self) -> &Self::Target {
        self.owned.get_or_init(|| {
            let extensions: Vec<_> = self
                .wire_extensions()
                .map(|(id, data)| Extension {
                    id,
                    data: data.to_vec(),
                })
                .collect();
            // Immutable runtime snapshots can be read by concurrent streams.
            // Keep the optional charge constant-time for the QUIC packet path.
            let heap_bytes = extension_bytes(&extensions);
            OwnedExtensions {
                extensions,
                heap_bytes,
            }
        })
    }
}

#[cfg(windows)]
impl DerefMut for ClientHello {
    fn deref_mut(&mut self) -> &mut Self::Target {
        let _ = <Self as Deref>::deref(self);
        self.owned.get_mut().expect("initialized extension list")
    }
}

#[cfg(windows)]
impl PartialEq for ClientHello {
    fn eq(&self, other: &Self) -> bool {
        self.raw_handshake == other.raw_handshake
            && self.legacy_version == other.legacy_version
            && self.cipher_suites == other.cipher_suites
            && self.compression_methods == other.compression_methods
            && self.iter_extensions().eq(other.iter_extensions())
    }
}

#[cfg(windows)]
impl Eq for ClientHello {}

impl ClientHello {
    /// Parse one complete, record-free TLS handshake message, as carried in
    /// QUIC CRYPTO frames. The returned metadata preserves the wire bytes.
    pub fn from_handshake(raw: Vec<u8>) -> io::Result<Self> {
        if !(4..=MAX_CAPTURE_BYTES).contains(&raw.len()) || raw[0] != 1 {
            return Err(invalid("expected a bounded ClientHello handshake"));
        }
        let len = u32::from_be_bytes([0, raw[1], raw[2], raw[3]]) as usize;
        if len != raw.len() - 4 {
            return Err(invalid("ClientHello handshake length mismatch"));
        }
        parse_client_hello(raw)
    }

    pub(in crate::net) fn retained_bytes(&self) -> usize {
        #[cfg(windows)]
        let extra = self.owned.get().map_or(0, |owned| owned.heap_bytes);
        #[cfg(not(windows))]
        let extra = extension_bytes(&self.extensions);
        self.raw_handshake.capacity()
            + self.cipher_suites.capacity() * size_of::<u16>()
            + self.compression_methods.capacity()
            + extra
    }

    #[cfg(windows)]
    fn wire_extensions(&self) -> impl Iterator<Item = (u16, &[u8])> {
        // Captures were validated at construction. A caller with an owned
        // ClientHello can still edit or truncate its public wire image.
        let mut cursor = Cursor::new(
            self.raw_handshake
                .get(self.encoded.clone())
                .unwrap_or_default(),
        );
        std::iter::from_fn(move || cursor.extension().ok().flatten()).fuse()
    }

    /// Visit all extensions, including unknown and duplicate IDs, in wire order.
    /// Reading the iterator never creates an owned extension list.
    pub fn iter_extensions(&self) -> impl Iterator<Item = (u16, &[u8])> {
        #[cfg(windows)]
        {
            let mut wire = self.wire_extensions();
            let mut owned = self.owned.get().map(|list| list.extensions.iter());
            std::iter::from_fn(move || match &mut owned {
                Some(list) => list.next().map(|ext| (ext.id, ext.data.as_slice())),
                None => wire.next(),
            })
        }
        #[cfg(not(windows))]
        self.extensions
            .iter()
            .map(|ext| (ext.id, ext.data.as_slice()))
    }

    /// The first extension with this ID, without changing wire order or GREASE.
    pub fn extension(&self, id: u16) -> Option<&[u8]> {
        self.iter_extensions()
            .find_map(|(kind, data)| (kind == id).then_some(data))
    }

    pub fn supported_groups(&self) -> io::Result<Option<Vec<u16>>> {
        self.extension(10).map(u16_list).transpose()
    }

    pub fn signature_algorithms(&self) -> io::Result<Option<Vec<u16>>> {
        self.extension(13).map(u16_list).transpose()
    }

    pub fn ec_point_formats(&self) -> io::Result<Option<&[u8]>> {
        self.extension(11).map(u8_list).transpose()
    }

    pub fn supported_versions(&self) -> io::Result<Option<Vec<u16>>> {
        self.extension(43)
            .map(|data| decode_u16s(u8_list(data)?))
            .transpose()
    }

    /// Raw protocol names in offered order (not a negotiated ALPN value).
    pub fn alpn(&self) -> io::Result<Option<Vec<&[u8]>>> {
        self.extension(16).map(alpn_names).transpose()
    }

    /// Raw first host_name bytes; absence is distinct from malformed encoding.
    /// No UTF-8 conversion, DNS normalization, or hostname validation is applied.
    pub fn server_name(&self) -> io::Result<Option<&[u8]>> {
        match self.extension(0) {
            Some(data) => host_name(data),
            None => Ok(None),
        }
    }
}

/// Incremental collector accepting only handshake records before ClientHello.
///
/// Both TLS record headers and handshake headers may straddle arbitrary calls.
/// At most 128 KiB of input is consumed/retained before completion. Incomplete
/// input is not an error until a boundary or the budget proves it invalid; the
/// caller remains responsible for detecting EOF/timeouts. On error the capture
/// is permanently failed. On success it freezes and ignores all later bytes,
/// including bytes after the hello in the same record or feed call. In particular,
/// a second ClientHello after a TLS 1.3 HelloRetryRequest is not captured.
#[derive(Debug, Default)]
pub struct ClientHelloCapture {
    record_header: [u8; 5],
    record_header_len: usize,
    record_remaining: usize,
    consumed: usize,
    handshake: Vec<u8>,
    handshake_len: Option<usize>,
    hello: Option<Arc<ClientHello>>,
    failed: bool,
}

impl ClientHelloCapture {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn client_hello(&self) -> Option<&ClientHello> {
        self.hello.as_deref()
    }

    pub(super) fn shared_client_hello(&self) -> Option<Arc<ClientHello>> {
        self.hello.clone()
    }

    pub fn feed(&mut self, input: &[u8]) -> io::Result<()> {
        if self.failed {
            return Err(invalid("ClientHello capture previously failed"));
        }
        if self.hello.is_some() {
            return Ok(());
        }
        let result = self.feed_inner(input);
        if result.is_err() {
            self.failed = true;
        }
        result
    }

    fn feed_inner(&mut self, mut input: &[u8]) -> io::Result<()> {
        while !input.is_empty() {
            if self.record_header_len < 5 {
                let count = (5 - self.record_header_len).min(input.len());
                self.consume(count)?;
                self.record_header[self.record_header_len..self.record_header_len + count]
                    .copy_from_slice(&input[..count]);
                self.record_header_len += count;
                input = &input[count..];
                if self.record_header_len < 5 {
                    self.ensure_budget()?;
                    continue;
                }
                if self.record_header[0] != 22 {
                    return Err(invalid("expected a TLS handshake record"));
                }
                if self.record_header[1] != 3 || self.record_header[2] > 3 {
                    return Err(invalid("invalid TLS plaintext record version"));
                }
                self.record_remaining = usize::from(u16::from_be_bytes([
                    self.record_header[3],
                    self.record_header[4],
                ]));
                if self.record_remaining == 0 || self.record_remaining > MAX_PLAINTEXT_RECORD_BYTES
                {
                    return Err(invalid("invalid TLS plaintext record length"));
                }
            }

            // Only consume the current handshake header/body, never bytes after it.
            let target = self.handshake_len.unwrap_or(4);
            let count = (target - self.handshake.len())
                .min(self.record_remaining)
                .min(input.len());
            self.consume(count)?;
            self.handshake.extend_from_slice(&input[..count]);
            self.record_remaining -= count;
            input = &input[count..];

            if self.handshake.first().is_some_and(|kind| *kind != 1) {
                return Err(invalid("first TLS handshake is not ClientHello"));
            }
            if self.handshake_len.is_none() && self.handshake.len() == 4 {
                let body_len = (usize::from(self.handshake[1]) << 16)
                    | (usize::from(self.handshake[2]) << 8)
                    | usize::from(self.handshake[3]);
                let total = body_len + 4;
                // Every complete hello needs at least one five-byte record header.
                if total > MAX_CAPTURE_BYTES - 5 {
                    return Err(invalid("ClientHello exceeds capture limit"));
                }
                // Reserve the bounded final size once, rather than allowing Vec
                // growth to round a near-limit capture to a larger allocation.
                self.handshake.reserve_exact(total - self.handshake.len());
                self.handshake_len = Some(total);
            }
            if self.handshake_len == Some(self.handshake.len()) {
                let hello = parse_client_hello(std::mem::take(&mut self.handshake))?;
                self.hello = Some(Arc::new(hello));
                return Ok(());
            }
            if self.record_remaining == 0 {
                self.record_header_len = 0;
            }
            self.ensure_budget()?;
        }
        Ok(())
    }

    fn consume(&mut self, count: usize) -> io::Result<()> {
        if count > MAX_CAPTURE_BYTES - self.consumed {
            return Err(invalid("ClientHello input exceeds capture limit"));
        }
        self.consumed += count;
        Ok(())
    }

    fn ensure_budget(&self) -> io::Result<()> {
        if self.consumed == MAX_CAPTURE_BYTES {
            Err(invalid("incomplete ClientHello exhausted capture limit"))
        } else {
            Ok(())
        }
    }
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

/// A checked cursor: all nested lengths must fit, and finish forbids leftovers.
struct Cursor<'a> {
    bytes: &'a [u8],
}

impl<'a> Cursor<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes }
    }

    fn take(&mut self, length: usize) -> io::Result<&'a [u8]> {
        if length > self.bytes.len() {
            return Err(invalid("truncated ClientHello field"));
        }
        let (value, rest) = self.bytes.split_at(length);
        self.bytes = rest;
        Ok(value)
    }

    fn u8(&mut self) -> io::Result<u8> {
        Ok(self.take(1)?[0])
    }

    fn u16(&mut self) -> io::Result<u16> {
        let value = self.take(2)?;
        Ok(u16::from_be_bytes([value[0], value[1]]))
    }

    fn vector8(&mut self) -> io::Result<&'a [u8]> {
        let length = usize::from(self.u8()?);
        self.take(length)
    }

    fn vector16(&mut self) -> io::Result<&'a [u8]> {
        let length = usize::from(self.u16()?);
        self.take(length)
    }

    fn extension(&mut self) -> io::Result<Option<(u16, &'a [u8])>> {
        if self.bytes.is_empty() {
            return Ok(None);
        }
        Ok(Some((self.u16()?, self.vector16()?)))
    }

    fn finish(self) -> io::Result<()> {
        if self.bytes.is_empty() {
            Ok(())
        } else {
            Err(invalid("trailing bytes in ClientHello field"))
        }
    }
}

fn parse_client_hello(raw_handshake: Vec<u8>) -> io::Result<ClientHello> {
    let mut body = Cursor::new(&raw_handshake[4..]);
    let legacy_version = body.u16()?;
    body.take(32)?; // random
    if body.vector8()?.len() > 32 {
        return Err(invalid("ClientHello session ID exceeds 32 bytes"));
    }
    let cipher_suites = decode_u16s(body.vector16()?)?;
    let compression_methods = body.vector8()?.to_vec();
    if compression_methods.is_empty() {
        return Err(invalid("empty ClientHello compression methods"));
    }
    #[cfg(not(windows))]
    let mut extensions = Vec::new();
    #[cfg(windows)]
    let mut encoded = raw_handshake.len()..raw_handshake.len();
    // Pre-extension TLS ClientHellos may end after compression_methods.
    if !body.bytes.is_empty() {
        let mut payload = Cursor::new(body.vector16()?);
        body.finish()?;
        #[cfg(windows)]
        {
            encoded.start -= payload.bytes.len();
        }
        while let Some((id, data)) = payload.extension()? {
            validate_extension(id, data)?;
            #[cfg(not(windows))]
            extensions.push(Extension {
                id,
                data: data.to_vec(),
            });
        }
    }
    Ok(ClientHello {
        #[cfg(windows)]
        encoded,
        #[cfg(windows)]
        owned: OnceLock::new(),
        #[cfg(not(windows))]
        extensions,
        raw_handshake,
        legacy_version,
        cipher_suites,
        compression_methods,
    })
}

fn validate_extension(id: u16, data: &[u8]) -> io::Result<()> {
    match id {
        0 => {
            host_name(data)?;
        }
        10 | 13 => {
            check_u16s(u16_payload(data)?)?;
        }
        11 => {
            u8_list(data)?;
        }
        16 => {
            visit_alpn(data, |_| {})?;
        }
        43 => {
            check_u16s(u8_list(data)?)?;
        }
        _ => {} // Unknown and GREASE payloads remain opaque.
    }
    Ok(())
}

fn check_u16s(data: &[u8]) -> io::Result<()> {
    if data.is_empty() || data.len() % 2 != 0 {
        return Err(invalid("empty or odd-length TLS uint16 list"));
    }
    Ok(())
}

fn decode_u16s(data: &[u8]) -> io::Result<Vec<u16>> {
    check_u16s(data)?;
    Ok(data
        .chunks_exact(2)
        .map(|v| u16::from_be_bytes([v[0], v[1]]))
        .collect())
}

fn u16_payload(data: &[u8]) -> io::Result<&[u8]> {
    let mut cursor = Cursor::new(data);
    let values = cursor.vector16()?;
    cursor.finish()?;
    Ok(values)
}

fn u16_list(data: &[u8]) -> io::Result<Vec<u16>> {
    decode_u16s(u16_payload(data)?)
}

fn u8_list(data: &[u8]) -> io::Result<&[u8]> {
    let mut cursor = Cursor::new(data);
    let values = cursor.vector8()?;
    if values.is_empty() {
        return Err(invalid("empty TLS uint8 list"));
    }
    cursor.finish()?;
    Ok(values)
}

fn alpn_names(data: &[u8]) -> io::Result<Vec<&[u8]>> {
    let mut names = Vec::new();
    visit_alpn(data, |name| names.push(name))?;
    Ok(names)
}

fn visit_alpn<'a>(data: &'a [u8], mut visit: impl FnMut(&'a [u8])) -> io::Result<()> {
    let mut list = Cursor::new(u16_payload(data)?);
    if list.bytes.is_empty() {
        return Err(invalid("empty ALPN protocol list"));
    }
    while !list.bytes.is_empty() {
        let name = list.vector8()?;
        if name.is_empty() {
            return Err(invalid("empty ALPN protocol name"));
        }
        visit(name);
    }
    Ok(())
}

fn host_name(data: &[u8]) -> io::Result<Option<&[u8]>> {
    let mut cursor = Cursor::new(data);
    let mut list = Cursor::new(cursor.vector16()?);
    cursor.finish()?;
    if list.bytes.is_empty() {
        return Err(invalid("empty SNI name list"));
    }
    let mut host = None;
    while !list.bytes.is_empty() {
        let kind = list.u8()?;
        let name = list.vector16()?;
        if name.is_empty() {
            return Err(invalid("empty SNI name"));
        }
        if kind == 0 && host.is_none() {
            host = Some(name);
        }
    }
    Ok(host)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn vector16(bytes: &[u8]) -> Vec<u8> {
        let mut out = (u16::try_from(bytes.len()).unwrap()).to_be_bytes().to_vec();
        out.extend_from_slice(bytes);
        out
    }

    fn handshake(body: &[u8]) -> Vec<u8> {
        let length = u32::try_from(body.len()).unwrap().to_be_bytes();
        let mut out = vec![1, length[1], length[2], length[3]];
        out.extend_from_slice(body);
        out
    }

    fn base_body() -> Vec<u8> {
        let mut body = vec![3, 3];
        body.extend_from_slice(&[7; 32]);
        body.push(0); // session ID
        body.extend_from_slice(&[0, 6, 0x2a, 0x2a, 0x13, 2, 0x13, 1]);
        body.extend_from_slice(&[2, 1, 0]); // compression methods in wire order
        body
    }

    fn hello_with_extensions(extensions: &[(u16, Vec<u8>)]) -> Vec<u8> {
        let mut encoded = Vec::new();
        for (id, data) in extensions {
            encoded.extend_from_slice(&id.to_be_bytes());
            encoded.extend(vector16(data));
        }
        let mut body = base_body();
        body.extend(vector16(&encoded));
        handshake(&body)
    }

    fn example_hello() -> Vec<u8> {
        let mut sni = vec![0];
        sni.extend(vector16(b"example.test"));
        hello_with_extensions(&[
            (0x1a1a, vec![0xa5]),
            (43, vec![6, 0x3a, 0x3a, 3, 4, 3, 3]),
            (10, vec![0, 6, 0x4a, 0x4a, 0, 29, 0, 23]),
            (0, vector16(&sni)),
            (13, vec![0, 4, 8, 4, 4, 3]),
            (16, vector16(b"h2http/1.1")),
            (11, vec![2, 1, 0]),
            (0x1a1a, vec![0xff, 0]), // duplicates are wire data too
        ])
    }

    fn record(payload: &[u8]) -> Vec<u8> {
        let mut out = vec![22, 3, 1];
        out.extend_from_slice(&u16::try_from(payload.len()).unwrap().to_be_bytes());
        out.extend_from_slice(payload);
        out
    }

    fn records(payload: &[u8], size: usize) -> Vec<u8> {
        payload.chunks(size).flat_map(record).collect()
    }

    fn capture(wire: &[u8]) -> ClientHello {
        let mut capture = ClientHelloCapture::new();
        capture.feed(wire).unwrap();
        capture.client_hello().unwrap().clone()
    }

    #[test]
    fn record_free_client_hello_requires_one_complete_handshake() {
        let bytes = example_hello();
        let expected = capture(&records(&bytes, 7));
        assert_eq!(
            ClientHello::from_handshake(bytes.clone()).unwrap(),
            expected
        );
        for end in 0..bytes.len() {
            assert!(ClientHello::from_handshake(bytes[..end].to_vec()).is_err());
        }
        let mut wrong = bytes.clone();
        wrong[0] = 2;
        assert!(ClientHello::from_handshake(wrong).is_err());
        assert!(ClientHello::from_handshake([bytes.as_slice(), &bytes].concat()).is_err());
        assert!(ClientHello::from_handshake(handshake(&vec![0; MAX_CAPTURE_BYTES])).is_err());
    }

    fn assert_invalid(wire: &[u8]) {
        let mut capture = ClientHelloCapture::new();
        assert_eq!(
            capture.feed(wire).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        assert!(capture.client_hello().is_none());
        assert_eq!(
            capture.feed(&record(&example_hello())).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        assert_eq!(
            capture.feed(&[]).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
    }

    #[test]
    fn preserves_wire_order_grease_unknowns_and_duplicates() {
        let raw = example_hello();
        let hello = capture(&record(&raw));
        assert_eq!(hello.raw_handshake, raw);
        assert_eq!(hello.legacy_version, 0x0303);
        assert_eq!(hello.cipher_suites, [0x2a2a, 0x1302, 0x1301]);
        assert_eq!(hello.compression_methods, [1, 0]);
        assert_eq!(
            hello
                .extensions
                .iter()
                .map(|ext| ext.id)
                .collect::<Vec<_>>(),
            [0x1a1a, 43, 10, 0, 13, 16, 11, 0x1a1a]
        );
        assert_eq!(hello.extensions[7].data, [0xff, 0]);
        assert_eq!(hello.extension(0x1a1a), Some(&[0xa5][..]));
        assert_eq!(hello.extension(1234), None);
        assert_eq!(
            hello.supported_versions().unwrap(),
            Some(vec![0x3a3a, 0x0304, 0x0303])
        );
        assert_eq!(
            hello.supported_groups().unwrap(),
            Some(vec![0x4a4a, 29, 23])
        );
        assert_eq!(
            hello.signature_algorithms().unwrap(),
            Some(vec![0x0804, 0x0403])
        );
        assert_eq!(hello.ec_point_formats().unwrap(), Some(&[1, 0][..]));
        assert_eq!(
            hello.alpn().unwrap(),
            Some(vec![&b"h2"[..], &b"http/1.1"[..]])
        );
        assert_eq!(hello.server_name().unwrap(), Some(&b"example.test"[..]));
    }

    #[cfg(windows)]
    #[test]
    fn extension_queries_borrow_the_single_wire_image_and_legacy_fields_expand_once() {
        let hello = capture(&record(&example_hello()));
        let original = hello.clone();
        let raw = hello.raw_handshake.as_ptr_range();
        for (_, payload) in hello.iter_extensions() {
            assert!(raw.contains(&payload.as_ptr()));
        }
        assert!(raw.contains(&hello.extension(13).unwrap().as_ptr()));
        assert_eq!(hello.server_name().unwrap(), Some(&b"example.test"[..]));
        assert_eq!(hello.supported_groups().unwrap().unwrap().len(), 3);
        assert_eq!(hello.alpn().unwrap().unwrap().len(), 2);
        assert!(hello.owned.get().is_none());
        let initial = hello.retained_bytes();
        let legacy = &hello.extensions;
        assert_eq!(legacy.len(), 8);
        assert!(std::ptr::eq(legacy, &hello.extensions));
        assert_eq!(hello, original);
        assert!(original.owned.get().is_none());
        assert_eq!(
            hello.retained_bytes(),
            initial
                + legacy.capacity() * size_of::<Extension>()
                + legacy.iter().map(|ext| ext.data.capacity()).sum::<usize>()
        );
        let mut modified = hello.clone();
        modified.extensions[0].data.push(1);
        assert_ne!(modified, original);
        assert_eq!(modified.extension(0x1a1a), Some(&[0xa5, 1][..]));
    }

    #[cfg(windows)]
    #[test]
    fn lazy_extension_read_checks_edited_or_truncated_wire_images() {
        let mut hello = ClientHello::from_handshake(example_hello()).unwrap();
        let mut truncated = hello.clone();
        truncated.raw_handshake.clear();
        assert!(truncated.extension(0).is_none());
        assert!(truncated.extensions.is_empty());
        let start = hello.encoded.start;
        hello.raw_handshake[start + 2..start + 4].fill(0xff);
        assert!(hello.iter_extensions().next().is_none());
        assert!(hello.extensions.is_empty());
    }

    #[cfg(not(windows))]
    #[test]
    fn public_client_hello_fields_still_support_literals_and_moves() {
        let hello = ClientHello {
            raw_handshake: Vec::new(),
            legacy_version: 0x0303,
            cipher_suites: vec![0x1301],
            extensions: vec![Extension {
                id: 42,
                data: vec![1, 2],
            }],
            compression_methods: vec![0],
        };
        assert_eq!(hello.iter_extensions().next(), Some((42, &[1, 2][..])));
        let extensions = hello.extensions;
        assert_eq!(extensions[0].data, [1, 2]);
    }

    #[test]
    fn every_feed_split_and_chunk_size() {
        let raw = example_hello();
        let wire = record(&raw);
        let expected = capture(&wire);
        for split in 0..=wire.len() {
            let mut capture = ClientHelloCapture::default();
            capture.feed(&wire[..split]).unwrap();
            if split < wire.len() {
                assert!(capture.client_hello().is_none());
            }
            capture.feed(&[]).unwrap();
            capture.feed(&wire[split..]).unwrap();
            assert_eq!(capture.client_hello(), Some(&expected), "split {split}");
        }
        for size in 1..=wire.len() {
            let mut capture = ClientHelloCapture::new();
            for chunk in wire.chunks(size) {
                capture.feed(chunk).unwrap();
            }
            assert_eq!(capture.client_hello(), Some(&expected), "chunk size {size}");
        }
    }

    #[test]
    fn every_record_split_including_handshake_header() {
        let raw = example_hello();
        let expected = capture(&record(&raw));
        for split in 1..raw.len() {
            let mut wire = record(&raw[..split]);
            wire.extend(record(&raw[split..]));
            let mut capture = ClientHelloCapture::new();
            for byte in &wire {
                capture.feed(std::slice::from_ref(byte)).unwrap();
            }
            assert_eq!(
                capture.client_hello(),
                Some(&expected),
                "record split {split}"
            );
        }
        assert_eq!(capture(&records(&raw, 1)), expected);
    }

    #[test]
    fn freezes_at_first_hello_even_inside_unfinished_record() {
        let raw = example_hello();
        let mut payload = raw.clone();
        payload.extend_from_slice(&[0xff; 100]);
        let wire = record(&payload);
        let mut capture = ClientHelloCapture::new();
        capture.feed(&wire[..5 + raw.len()]).unwrap();
        let first = capture.client_hello().unwrap().clone();
        assert_eq!(first.raw_handshake, raw);
        capture.feed(&[0xff; MAX_CAPTURE_BYTES + 1]).unwrap();
        assert_eq!(capture.client_hello(), Some(&first));
        let mut huge_feed = record(&payload);
        huge_feed.extend(vec![0xff; MAX_CAPTURE_BYTES * 2]);
        assert_eq!(super::tests::capture(&huge_feed), first);
    }

    #[test]
    fn legacy_hello_without_extensions_and_absent_fields() {
        let hello = capture(&record(&handshake(&base_body())));
        assert!(hello.extensions.is_empty());
        assert_eq!(hello.supported_groups().unwrap(), None);
        assert_eq!(hello.signature_algorithms().unwrap(), None);
        assert_eq!(hello.ec_point_formats().unwrap(), None);
        assert_eq!(hello.supported_versions().unwrap(), None);
        assert_eq!(hello.alpn().unwrap(), None);
        assert_eq!(hello.server_name().unwrap(), None);
        assert!(
            capture(&record(&hello_with_extensions(&[])))
                .extensions
                .is_empty()
        );
    }

    #[test]
    fn rejects_non_handshake_empty_oversize_and_bad_version_records() {
        for kind in [0, 20, 21, 23, 255] {
            let mut wire = record(&example_hello());
            wire[0] = kind;
            assert_invalid(&wire);
        }
        assert_invalid(&[22, 3, 3, 0, 0]);
        assert_invalid(&[22, 3, 3, 0x40, 1]);
        assert_invalid(&[22, 4, 0, 0, 1, 1]);
        assert_invalid(&[22, 3, 4, 0, 1, 1]);
        let mut wire = record(&[1, 0]);
        wire.extend_from_slice(&[20, 3, 3, 0, 1, 1]);
        assert_invalid(&wire);
    }

    #[test]
    fn rejects_wrong_handshake_type_oversize_header_and_short_bodies() {
        assert_invalid(&record(&[2, 0, 0, 0]));
        assert_invalid(&record(&[1, 0xff, 0xff, 0xff]));
        let body = base_body();
        for length in 0..body.len() {
            assert_invalid(&record(&handshake(&body[..length])));
        }
        let mut body = base_body();
        body[34] = 33; // session ID bound, even if enough body follows
        body.extend_from_slice(&[0; 40]);
        assert_invalid(&record(&handshake(&body)));
        let mut body = base_body();
        body[36] = 5; // odd cipher vector
        assert_invalid(&record(&handshake(&body)));
        let mut body = base_body();
        body[36] = 0; // empty cipher vector
        assert_invalid(&record(&handshake(&body)));
        let mut body = base_body();
        body.truncate(43);
        body.push(0); // empty compression vector
        assert_invalid(&record(&handshake(&body)));
    }

    #[test]
    fn rejects_all_nested_length_mismatches_and_trailing_bytes() {
        let base = base_body();
        for suffix in [
            vec![0],
            vec![0, 1],
            vec![0, 0, 0],
            vec![0, 3, 0, 1, 0],
            vec![0, 4, 0, 1, 0, 1],
            vec![0, 5, 0, 1, 0, 0, 9],
        ] {
            let mut body = base.clone();
            body.extend(suffix);
            assert_invalid(&record(&handshake(&body)));
        }
        for (id, invalid_values) in [
            (
                10,
                vec![
                    vec![],
                    vec![0, 0],
                    vec![0, 1, 0],
                    vec![0, 2, 0],
                    vec![0, 2, 0, 29, 9],
                ],
            ),
            (13, vec![vec![0, 0], vec![0, 3, 0, 1, 0]]),
            (11, vec![vec![], vec![0], vec![2, 0], vec![1, 0, 0]]),
            (43, vec![vec![0], vec![1, 3], vec![2, 3], vec![2, 3, 4, 0]]),
            (
                16,
                vec![
                    vec![0, 0],
                    vec![0, 1, 0],
                    vec![0, 2, 2, 65],
                    vec![0, 2, 1, 65, 0],
                ],
            ),
            (
                0,
                vec![
                    vec![0, 0],
                    vec![0, 3, 0, 0, 0],
                    vec![0, 4, 0, 0, 2, 65],
                    vec![0, 4, 0, 0, 1, 65, 0],
                ],
            ),
        ] {
            for data in invalid_values {
                assert_invalid(&record(&hello_with_extensions(&[(id, data)])));
            }
        }
    }

    fn sized_hello(length: usize) -> Vec<u8> {
        let mut body = vec![3, 3];
        body.extend_from_slice(&[0; 32]);
        body.push(0);
        body.extend(vector16(&vec![0x13; 65534]));
        body.extend_from_slice(&[1, 0]);
        let payload_len = length - (body.len() + 4 + 2 + 4);
        let mut extension = vec![0xfa, 0xfa];
        extension.extend(vector16(&vec![0; payload_len]));
        body.extend(vector16(&extension));
        let raw = handshake(&body);
        assert_eq!(raw.len(), length);
        raw
    }

    #[test]
    fn exact_input_limit_succeeds_and_one_byte_over_fails() {
        // Eight full/partial records: raw hello + 8 * 5 == input budget.
        let raw = sized_hello(MAX_CAPTURE_BYTES - 40);
        let wire = records(&raw, MAX_PLAINTEXT_RECORD_BYTES);
        assert_eq!(wire.len(), MAX_CAPTURE_BYTES);
        assert_eq!(capture(&wire).raw_handshake, raw);
        let oversized = records(
            &sized_hello(MAX_CAPTURE_BYTES - 39),
            MAX_PLAINTEXT_RECORD_BYTES,
        );
        assert_eq!(oversized.len(), MAX_CAPTURE_BYTES + 1);
        assert_invalid(&oversized);
        let mut capture = ClientHelloCapture::new();
        for byte in &oversized[..MAX_CAPTURE_BYTES - 1] {
            capture.feed(std::slice::from_ref(byte)).unwrap();
        }
        assert_eq!(
            capture
                .feed(&oversized[MAX_CAPTURE_BYTES - 1..])
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidData
        );
        assert!(capture.consumed <= MAX_CAPTURE_BYTES);
        assert!(capture.handshake.len() <= MAX_CAPTURE_BYTES);
        assert!(capture.handshake.capacity() <= MAX_CAPTURE_BYTES);
    }

    #[test]
    fn record_fragmentation_overhead_counts_against_budget() {
        let raw = sized_hello(MAX_CAPTURE_BYTES - 40);
        let wire = records(&raw, 1);
        let mut capture = ClientHelloCapture::new();
        assert_eq!(
            capture.feed(&wire).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
        assert!(capture.client_hello().is_none());
        assert!(capture.consumed <= MAX_CAPTURE_BYTES);
        assert!(capture.handshake.len() < MAX_CAPTURE_BYTES / 5);
    }

    #[test]
    fn convenience_accessors_validate_publicly_constructed_metadata() {
        let mut hello = capture(&record(&example_hello()));
        for extension in &mut hello.extensions {
            extension.data.clear();
        }
        assert!(hello.supported_groups().is_err());
        assert!(hello.signature_algorithms().is_err());
        assert!(hello.ec_point_formats().is_err());
        assert!(hello.supported_versions().is_err());
        assert!(hello.alpn().is_err());
        assert!(hello.server_name().is_err());
    }

    #[test]
    fn sni_bytes_are_not_utf8_normalized_and_unknown_name_types_are_preserved() {
        let encoded = vector16(&[1, 0, 1, 0xff, 0, 0, 2, 0xfe, 0xff]);
        let hello = capture(&record(&hello_with_extensions(&[(0, encoded.clone())])));
        assert_eq!(hello.server_name().unwrap(), Some(&[0xfe, 0xff][..]));
        assert_eq!(hello.extension(0), Some(encoded.as_slice()));
        let hello = capture(&record(&hello_with_extensions(&[(
            0,
            vector16(&[1, 0, 1, 65]),
        )])));
        assert_eq!(hello.server_name().unwrap(), None);
    }
}
