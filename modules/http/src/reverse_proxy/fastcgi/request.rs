//! FastCGI v1 Responder. One request per connection, no FCGI_KEEP_CONN.
use super::super::request::{MAX_HEAD_BYTES, PreparedHead};
use crate::{HttpContext, Version};
use std::collections::BTreeMap;

const BEGIN_REQUEST: u8 = 1;
const PARAMS: u8 = 4;
const STDIN: u8 = 5;

fn header(wire: &mut Vec<u8>, kind: u8, length: u16) {
    let [hi, lo] = length.to_be_bytes();
    wire.extend_from_slice(&[1, kind, 0, 1, hi, lo, 0, 0]);
}

pub(super) fn stdin(wire: &mut Vec<u8>, data: &[u8]) {
    // Include the empty terminator. A second header alone must not double
    // the memory charged for a large buffered or streamed batch.
    let extra = data.len() + 8 * (data.len().div_ceil(u16::MAX as usize) + 1);
    if wire.is_empty() || extra >= wire.capacity() {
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

impl Params {
    fn new() -> Self {
        let mut wire = Vec::with_capacity(1024);
        header(&mut wire, BEGIN_REQUEST, 8);
        wire.extend_from_slice(&[0, 1, 0, 0, 0, 0, 0, 0]);
        header(&mut wire, PARAMS, 0);
        Self {
            start: wire.len(),
            wire,
        }
    }

    fn seal(&mut self) {
        let size = (self.wire.len() - self.start) as u16;
        self.wire[self.start - 4..self.start - 2].copy_from_slice(&size.to_be_bytes());
    }

    fn put(&mut self, name: &str, value: &str) -> Result<(), u16> {
        let size = name.len() + value.len() + 8;
        if size > u16::MAX as usize || self.wire.len() + size > 3 * MAX_HEAD_BYTES {
            return Err(431);
        }
        if value.as_bytes().contains(&0) {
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
        self.wire.extend_from_slice(value.as_bytes());
        Ok(())
    }
}

pub(super) fn encode(
    ctx: &HttpContext,
    prepared: &PreparedHead<'_>,
    script: Option<&str>,
    size: usize,
) -> Result<Vec<u8>, u16> {
    let mut params = Params::new();
    params.put("GATEWAY_INTERFACE", "CGI/1.1")?;
    params.put("SERVER_SOFTWARE", "AEG-Maia")?;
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
    if let Some(filename) = script {
        // Use the configured front controller, never a client-provided filename.
        let split = filename.rfind(['/', '\\']).expect("absolute script");
        params.put("SCRIPT_FILENAME", filename)?;
        params.put("SCRIPT_NAME", &format!("/{}", &filename[split + 1..]))?;
        let root = if filename.starts_with('/') { 1 } else { 3 };
        params.put("DOCUMENT_ROOT", &filename[..split.max(root)])?;
        params.put("REDIRECT_STATUS", "200")?;
    } else {
        params.put("SCRIPT_NAME", ctx.path())?;
    }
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
    let port = host
        .and_then(|(_, h)| h.port)
        .unwrap_or(if secure { 443 } else { 80 });
    params.put("SERVER_PORT", &port.to_string())?;
    if let Some(ip) = ctx
        .client_ip
        .or_else(|| ctx.peer_addr.map(|addr| addr.ip()))
    {
        params.put("REMOTE_ADDR", &ip.to_string())?;
    }
    if let Some(addr) = ctx.peer_addr {
        params.put("REMOTE_PORT", &addr.port().to_string())?;
    }
    params.put("CONTENT_LENGTH", &size.to_string())?;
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
