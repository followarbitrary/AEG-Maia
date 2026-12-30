//! FastCGI v1 Responder. One request per connection, no FCGI_KEEP_CONN.
use super::super::request::{MAX_HEAD_BYTES, PreparedHead};
use crate::{HttpContext, Version};
use std::collections::BTreeMap;
use std::io::Write;

const BEGIN_REQUEST: u8 = 1;
const PARAMS: u8 = 4;
const STDIN: u8 = 5;
const INITIAL_CAPACITY: usize = 1024;

fn header(wire: &mut Vec<u8>, kind: u8, length: u16) {
    let [hi, lo] = length.to_be_bytes();
    wire.extend_from_slice(&[1, kind, 0, 1, hi, lo, 0, 0]);
}

// One additional batch per worker. Only exchange allocations of equal
// capacity: a larger one would change admission under a tight byte limit.
thread_local! {
    static UPLOAD: std::cell::Cell<Vec<u8>> = const { std::cell::Cell::new(Vec::new()) };
}
const BATCH: std::ops::RangeInclusive<usize> = crate::wire::MAX_SPARE + 1..=16 * 1024;

pub(super) fn release(mut wire: Vec<u8>) {
    if BATCH.contains(&wire.capacity()) {
        wire.clear();
        UPLOAD.set(wire);
    } else {
        crate::wire::release(&crate::wire::REQUEST, wire);
    }
}

pub(super) fn stdin(wire: &mut Vec<u8>, data: &[u8]) {
    // Include the empty terminator. A second header alone must not double
    // the memory charged for a large buffered or streamed batch.
    let extra = data.len() + 8 * (data.len().div_ceil(u16::MAX as usize) + 1);
    if wire.is_empty() || extra >= wire.capacity() {
        let capacity = wire.len() + extra;
        if capacity > wire.capacity() && BATCH.contains(&capacity) {
            let mut spare = UPLOAD.take();
            if spare.capacity() == capacity {
                spare.extend_from_slice(wire);
                crate::wire::release(&crate::wire::REQUEST, std::mem::replace(wire, spare));
            }
        }
        wire.reserve_exact(extra);
    } else {
        wire.reserve(extra);
    }
    for part in data.chunks(u16::MAX as usize) {
        header(wire, STDIN, part.len() as u16);
        wire.extend_from_slice(part);
    }
}

pub(super) fn finish(wire: &mut Vec<u8>) {
    header(wire, STDIN, 0);
}

fn length(wire: &mut Vec<u8>, n: usize) {
    if n < 128 {
        wire.push(n as u8);
    } else {
        wire.extend_from_slice(&(n as u32 | 0x8000_0000).to_be_bytes());
    }
}

// Some responders decode each PARAMS record separately. Keep each pair
// intact even when the complete environment crosses a record boundary.
struct Params {
    wire: Vec<u8>,
    start: usize,
}

// The two fixed sections surround the request-specific URI fields.
// Only the per-request copy receives the final PARAMS record length.
pub(super) struct Template {
    fixed: Params,
    script_start: usize,
    filename: Option<Box<str>>,
}

impl Template {
    pub(super) fn new(script: Option<&str>) -> Result<Self, String> {
        let mut wire = Vec::new();
        header(&mut wire, BEGIN_REQUEST, 8);
        wire.extend_from_slice(&[0, 1, 0, 0, 0, 0, 0, 0]);
        header(&mut wire, PARAMS, 0);
        let mut fixed = Params {
            start: wire.len(),
            wire,
        };
        let invalid = |_| "invalid FastCGI script parameters";
        fixed.put("GATEWAY_INTERFACE", "CGI/1.1").map_err(invalid)?;
        fixed.put("SERVER_SOFTWARE", "AEG-Maia").map_err(invalid)?;
        let script_start = fixed.wire.len();
        if let Some(filename) = script {
            fixed.put_script(filename).map_err(invalid)?;
        }
        Ok(Self {
            fixed,
            script_start,
            filename: script.map(Into::into),
        })
    }

    fn begin(&self) -> Params {
        let mut wire = crate::wire::take(&crate::wire::REQUEST, INITIAL_CAPACITY);
        wire.extend_from_slice(&self.fixed.wire[..self.script_start]);
        Params {
            wire,
            start: self.fixed.start,
        }
    }

    fn append_script(&self, params: &mut Params, path: &str) -> Result<(), u16> {
        let Some(filename) = &self.filename else {
            return params.put("SCRIPT_NAME", path);
        };
        let encoded = &self.fixed.wire[self.script_start..];
        // Only batch fields that fit in the original allocation and record.
        // Otherwise keep the normal per-field growth and record boundaries:
        // the HTTP buffer budget charges capacity rather than encoded length.
        if params.wire.len() + encoded.len() <= INITIAL_CAPACITY {
            params.wire.extend_from_slice(encoded);
            Ok(())
        } else {
            params.put_script(filename)
        }
    }
}

impl Params {
    fn put_script(&mut self, filename: &str) -> Result<(), u16> {
        // Use the configured front controller, never a client-provided filename.
        let split = filename.rfind(['/', '\\']).expect("absolute script");
        self.put("SCRIPT_FILENAME", filename)?;
        self.put("SCRIPT_NAME", format!("/{}", &filename[split + 1..]))?;
        let root = if filename.starts_with('/') { 1 } else { 3 };
        self.put("DOCUMENT_ROOT", &filename[..split.max(root)])?;
        self.put("REDIRECT_STATUS", "200")
    }

    fn seal(&mut self) {
        let size = (self.wire.len() - self.start) as u16;
        self.wire[self.start - 4..self.start - 2].copy_from_slice(&size.to_be_bytes());
    }

    // IP addresses, ports and lengths all fit in 45 ASCII bytes.
    fn number_or_ip(&mut self, name: &str, value: impl std::fmt::Display) -> Result<(), u16> {
        let mut bytes = [0u8; 45];
        let mut out = bytes.as_mut_slice();
        write!(out, "{value}").map_err(|_| 431u16)?;
        let n = 45 - out.len();
        self.put(name, &bytes[..n])
    }

    fn put(&mut self, name: &str, value: impl AsRef<[u8]>) -> Result<(), u16> {
        let value = value.as_ref();
        let size = name.len() + value.len() + 8;
        if size > u16::MAX as usize || self.wire.len() + size > 3 * MAX_HEAD_BYTES {
            return Err(431);
        }
        if value.contains(&0) {
            return Err(400);
        }
        if self.wire.len() - self.start + size > u16::MAX as usize {
            self.seal();
            header(&mut self.wire, PARAMS, 0);
            self.start = self.wire.len();
        }
        length(&mut self.wire, name.len());
        length(&mut self.wire, value.len());
        self.wire.extend_from_slice(name.as_bytes());
        self.wire.extend_from_slice(value);
        Ok(())
    }
}

pub(super) fn encode(
    ctx: &HttpContext,
    prepared: &PreparedHead<'_>,
    template: &Template,
    size: usize,
) -> Result<Vec<u8>, u16> {
    let mut params = template.begin();
    params.put(
        "SERVER_PROTOCOL",
        match ctx.version {
            Version::Http10 => "HTTP/1.0",
            Version::Http11 => "HTTP/1.1",
            Version::Http2 => "HTTP/2.0",
            Version::Http3 => "HTTP/3.0",
        },
    )?;
    params.put("REQUEST_METHOD", &ctx.method)?;
    params.put("REQUEST_URI", &ctx.uri)?;
    params.put(
        "QUERY_STRING",
        ctx.uri.split_once('?').map_or("", |(_, q)| q),
    )?;
    params.put("DOCUMENT_URI", ctx.path())?;
    template.append_script(&mut params, ctx.path())?;
    let secure = ctx.tls.is_some();
    params.put("REQUEST_SCHEME", if secure { "https" } else { "http" })?;
    if secure {
        params.put("HTTPS", "on")?;
    }
    let host = prepared.authority();
    if let Some((raw, _)) = host {
        params.put("HTTP_HOST", raw)?;
    }
    params.put(
        "SERVER_NAME",
        host.map_or("localhost", |(_, h)| h.host.as_ref()),
    )?;
    // Host identifies the virtual server. A PROXY destination independently
    // identifies its original transport port, including after TLS offload.
    let original = ctx
        .proxy_transport()
        .filter(|p| p.version.is_some())
        .and_then(|p| p.endpoints);
    let port = original
        .map(|p| p.destination.port())
        .or_else(|| host.and_then(|(_, h)| h.port))
        .unwrap_or(if secure { 443 } else { 80 });
    if let Some(local) = ctx.local_addr() {
        params.number_or_ip("SERVER_ADDR", local.ip())?;
    }
    params.number_or_ip("SERVER_PORT", port)?;
    if let Some(ip) = ctx
        .client_ip
        .or_else(|| ctx.peer_addr.map(|addr| addr.ip()))
    {
        params.number_or_ip("REMOTE_ADDR", ip)?;
    }
    if let Some(addr) = ctx.peer_addr {
        params.number_or_ip("REMOTE_PORT", addr.port())?;
    }
    params.number_or_ip("CONTENT_LENGTH", size)?;
    params.put("HTTP_X_REQUEST_ID", &ctx.request_id)?;
    let mut fields = BTreeMap::<String, String>::new();
    for field in prepared.cgi_headers() {
        let name = if field.name.eq_ignore_ascii_case("content-type") {
            if fields.contains_key("CONTENT_TYPE") {
                return Err(400);
            }
            "CONTENT_TYPE".into()
        } else {
            format!("HTTP_{}", field.name.to_ascii_uppercase().replace('-', "_"))
        };
        let separator = if name == "HTTP_COOKIE" { "; " } else { ", " };
        fields
            .entry(name)
            .and_modify(|v| {
                v.push_str(separator);
                v.push_str(&field.value);
            })
            .or_insert_with(|| field.value.clone());
    }
    for (name, value) in fields {
        params.put(&name, &value)?;
    }
    params.seal();
    header(&mut params.wire, PARAMS, 0);
    Ok(params.wire)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn long_scripts_and_uris_do_not_double_the_charged_capacity() {
        // Prepending the script to the URI would put the second example
        // just past 8 KiB, triggering a 16 KiB allocation for an 8371 B wire.
        for (dir, uri, budget) in [(1700, 0, 4096), (1989, 1999, 9 * 1024)] {
            let mut request = crate::reverse_proxy::tests::test_request();
            request.uri = format!("/{}", "a".repeat(uri));
            let ctx = HttpContext::new(request, "fresh".into());
            let path = format!("/{}/index.php", "a".repeat(dir));
            let template = Template::new(Some(&path)).unwrap();
            let prepared = super::super::prepare(&ctx, false).unwrap();
            let mut wire = encode(&ctx, &prepared, &template, 0).unwrap();
            finish(&mut wire);
            assert!(wire.len() > 2 * (dir + uri));
            assert!(wire.capacity() <= budget);
        }
    }

    #[test]
    fn matching_upload_reuses_only_the_exact_charged_capacity() {
        let mut first = Vec::with_capacity(1024);
        first.extend_from_slice(b"first");
        stdin(&mut first, &[42; 4096]);
        let ptr = first.as_ptr();
        let cap = first.capacity();
        release(first);

        let mut next = Vec::with_capacity(1024);
        next.extend_from_slice(b"other");
        stdin(&mut next, &[73; 4096]);
        assert_eq!(next.as_ptr(), ptr);
        assert_eq!(next.capacity(), cap);
        assert_eq!(&next[..5], b"other");
        assert_eq!(&next[13..], &[73; 4096]);
        release(next);

        let mut short = Vec::with_capacity(1024);
        stdin(&mut short, &[42; 3072]);
        assert_eq!(short.capacity(), 3072 + 16);
    }

    #[test]
    fn short_requests_reuse_the_wire_without_replaying_the_previous_environment() {
        let request = crate::reverse_proxy::tests::test_request();
        let mut ctx = HttpContext::new(request, "previous-request".into());
        let template = Template::new(Some("/srv/index.php")).unwrap();
        let first = encode(
            &ctx,
            &super::super::prepare(&ctx, false).unwrap(),
            &template,
            0,
        )
        .unwrap();
        let address = first.as_ptr();
        crate::wire::release(&crate::wire::REQUEST, first);
        ctx.request_id = "fresh".into();
        let second = encode(
            &ctx,
            &super::super::prepare(&ctx, false).unwrap(),
            &template,
            0,
        )
        .unwrap();
        assert_eq!(second.as_ptr(), address);
        let text = String::from_utf8_lossy(&second);
        assert!(!text.contains("previous-request"));
        assert!(text.contains("HTTP_X_REQUEST_IDfresh"));
    }
}
