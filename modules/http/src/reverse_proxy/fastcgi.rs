//! A FastCGI exchange uses the worker's normal resolver, connector, socket
//! permits and response deadlines. It never borrows an HTTP pool entry.
mod request;
mod response;
#[cfg(test)]
mod tests;

use super::{
    Dial, Origin, Permit, RequestBody, Socket, Upstream, WorkerLimit, gateway_error,
    request::{PreparedHead, prepare},
};
use crate::{
    BodyMode, Exchange, ExchangeContext, ExchangePoll, Handler, HttpContext, Reply, Response,
    StreamResponse,
};
use aeg_maia::net::{ConnectOptions, Connection};
use std::io::{self, Read, Write};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::task::Waker;
use std::time::Instant;

/// FastCGI Responder for one application address. Each request has its own
/// upstream connection. PHP-FPM needs an absolute script filename on its host.
pub struct FastCgiHandler {
    origin: Arc<Origin>,
    template: request::Template,
    worker_limit: OnceLock<Arc<WorkerLimit>>,
}

impl FastCgiHandler {
    /// Accept a network host and port or a filesystem Unix socket. Neither
    /// the endpoint nor the optional application script is opened here.
    pub fn new(address: &str, script: Option<&str>) -> Result<Self, String> {
        if !address.starts_with("unix:") && address.contains("://") {
            return Err("fastcgi_pass requires host:port or unix:/absolute/path".into());
        }
        let upstream = Upstream::parse(address, None).map_err(|e| format!("fastcgi_pass: {e}"))?;
        if let Some(path) = script {
            // The responder can be on another OS. Accept POSIX and drive-rooted
            // filenames independent of the platform hosting Maia.
            let drive = matches!(path.as_bytes(), [letter, b':', b'/' | b'\\', ..] if letter.is_ascii_alphabetic());
            if !(drive || path.starts_with('/'))
                || path.len() > 4096
                || path.chars().any(char::is_control)
                || matches!(path.rsplit(['/', '\\']).next(), Some("" | "." | ".."))
            {
                return Err("fastcgi_script requires an absolute application filename".into());
            }
        }
        let origin = upstream.build(
            1,
            crate::config::default_group_limit(),
            None,
            &Default::default(),
        )?;
        Ok(Self {
            origin: Arc::new(origin),
            template: request::Template::new(script)?,
            worker_limit: OnceLock::new(),
        })
    }

    fn start(
        &self,
        ctx: &HttpContext,
        prepared: PreparedHead<'_>,
        size: usize,
    ) -> Result<Box<Responder>, u16> {
        let slot = self
            .worker_limit
            .get()
            .map(|limit| limit.acquire())
            .transpose()?;
        let output = request::encode(ctx, &prepared, &self.template, size)?;
        ctx.start_upstream();
        let now = Instant::now();
        Ok(Box::new(Responder {
            origin: self.origin.clone(),
            dial: Dial::new(now, now + ConnectOptions::default().timeout(), 1),
            socket: None,
            slot,
            started: false,
            cache_veto: None,
            continuation: None,
            upload: RequestBody {
                output,
                remaining: Some(size),
                ..Default::default()
            },
            decoder: response::Decoder::new(ctx.method == "HEAD"),
        }))
    }
}

impl Handler for FastCgiHandler {
    fn on_worker_start(&self, worker: &ExchangeContext) -> Result<(), String> {
        let limit = self.worker_limit.get_or_init(|| worker.proxy_limit.clone());
        if !Arc::ptr_eq(limit, &worker.proxy_limit) {
            return Err("cannot share a FastCGI handler across workers".into());
        }
        Ok(())
    }

    fn begin_body(&self, ctx: &HttpContext) -> Result<BodyMode, u16> {
        let prepared = prepare(ctx, true)?;
        // CGI needs CONTENT_LENGTH before STDIN. Use the existing bounded
        // buffer for chunked bodies and H2/H3 uploads of unknown length.
        match prepared.remaining() {
            Some(n) => self.start(ctx, prepared, n).map(|r| BodyMode::Exchange(r)),
            None => Ok(BodyMode::Buffer),
        }
    }

    fn respond(&self, ctx: &HttpContext) -> Reply {
        let result = prepare(ctx, false).and_then(|prepared| {
            if prepared.remaining().is_some_and(|n| n != ctx.body.len()) {
                return Err(400);
            }
            let mut exchange = self.start(ctx, prepared, ctx.body.len())?;
            if !ctx.body.is_empty() {
                exchange.chunk(&ctx.body)?;
            }
            Ok(exchange)
        });
        match result {
            Ok(exchange) => Reply::Pending(exchange),
            Err(status) => Response::empty(status).into(),
        }
    }
}

struct Responder {
    origin: Arc<Origin>,
    dial: Dial,
    socket: Option<Socket>,
    slot: Option<Permit>,
    started: bool,
    cache_veto: Option<Arc<AtomicBool>>,
    continuation: Option<Box<dyn Exchange>>,
    upload: RequestBody,
    decoder: response::Decoder,
}

impl Responder {
    fn ready(&mut self, head: response::Head, complete: bool) -> ExchangePoll {
        if head.cache_veto {
            if let Some(veto) = self.cache_veto.take() {
                veto.store(true, Ordering::Relaxed);
            }
        }
        let body = Body {
            socket: self.socket.take().unwrap(),
            _slot: self.slot.take().unwrap(),
            decoder: std::mem::take(&mut self.decoder),
            read_blocked: false,
            write_blocked: false,
        };
        let buffered_bytes = body.decoder.buffered_bytes();
        // Even after flushing an error response an application may drain
        // STDIN before it sends the rest of STDOUT and END_REQUEST.
        let response = if !body.decoder.body_buffered()
            && (!complete || !self.upload.output.is_empty())
            && crate::response::send_body(head.status, head.length, body.decoder.head_request)
        {
            let shared = Arc::new(Mutex::new(body));
            self.continuation = Some(Box::new(Continuation {
                body: shared.clone(),
                upload: std::mem::take(&mut self.upload),
                closed: false,
            }));
            StreamResponse::new(
                head.status,
                head.headers,
                head.length,
                super::upload::Reader(shared),
            )
        } else {
            StreamResponse::new(head.status, head.headers, head.length, body)
        };
        ExchangePoll::Ready {
            buffered_bytes,
            response,
        }
    }
}

impl Exchange for Responder {
    fn independent_of_http_pool(&self) -> bool {
        true
    }

    fn prepare_cache(&mut self, veto: Arc<AtomicBool>) {
        self.cache_veto = Some(veto);
    }

    fn uses_proxy_timeouts(&self) -> bool {
        true
    }

    fn buffered_bytes(&self) -> usize {
        self.upload.buffered_bytes() + self.decoder.buffered_bytes()
    }

    fn chunk(&mut self, bytes: &[u8]) -> Result<(), u16> {
        self.upload.stdin_chunk(bytes)
    }

    fn take_upload(&mut self) -> Option<Box<dyn Exchange>> {
        self.continuation.take()
    }

    fn poll(
        &mut self,
        worker: &ExchangeContext,
        waker: &Waker,
        complete: bool,
    ) -> Result<ExchangePoll, u16> {
        self.poll_request(worker, waker, complete, None)
    }

    fn poll_http1(
        &mut self,
        worker: &ExchangeContext,
        waker: &Waker,
        complete: bool,
        hint: &mut Option<crate::Http1BodyHint>,
    ) -> Result<ExchangePoll, u16> {
        self.poll_request(worker, waker, complete, Some(hint))
    }
}

impl Responder {
    fn poll_request(
        &mut self,
        worker: &ExchangeContext,
        waker: &Waker,
        complete: bool,
        http1: Option<&mut Option<crate::Http1BodyHint>>,
    ) -> Result<ExchangePoll, u16> {
        if complete {
            self.upload.finish_stdin()?;
        }
        if self.slot.is_none() {
            self.slot = Some(worker.proxy_limit.acquire()?);
        }
        let acquiring = self.socket.is_none();
        if acquiring {
            self.socket = self
                .dial
                .poll(&self.origin, None, false, false, worker, waker)?;
        }
        let Some(socket) = &mut self.socket else {
            return Ok(ExchangePoll::Wait(Some(self.dial.wake_at)));
        };
        let io = &mut socket.connection;
        // Read as well as write during uploads. A responder can reject a
        // request early or emit diagnostics before consuming all of STDIN.
        if self.started {
            match self.decoder.read_head(io) {
                Ok(Some(head)) => {
                    io.set_interest(false, false);
                    if let Some(hint) = http1 {
                        // Only a validated END_REQUEST guarantees a single
                        // read can supply the entire declared HTTP body.
                        *hint = self
                            .decoder
                            .body_buffered()
                            .then_some(crate::Http1BodyHint::Complete);
                    }
                    return Ok(self.ready(head, complete));
                }
                Ok(None) => {}
                Err(e) if e.kind() == io::ErrorKind::Interrupted => return Ok(ExchangePoll::Yield),
                Err(e) => return Err(gateway_error(e)),
            }
        }
        if !self.upload.output.is_empty() {
            let result = self.upload.write_stdin(io);
            self.started |= self.upload.sent != 0 || self.upload.output.is_empty();
            match result {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::Interrupted => return Ok(ExchangePoll::Yield),
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    io.set_interest_once(true, true);
                    return Ok(ExchangePoll::Wait(None));
                }
                Err(e) => return Err(gateway_error(e)),
            }
        }
        // After a complete HTTP/1 upload, each read edge drives the head
        // parser. Keep Dial's read watch until handoff. Other waits can be
        // paused by flow control and must remain one-shot.
        if complete && http1.is_some() {
            if !acquiring {
                io.set_interest(true, false);
            }
        } else {
            io.set_interest_once(true, false);
        }
        if complete {
            request::release(std::mem::take(&mut self.upload.output));
            Ok(ExchangePoll::Wait(None))
        } else {
            Ok(ExchangePoll::Receive)
        }
    }
}

struct Body {
    socket: Socket,
    _slot: Permit,
    decoder: response::Decoder,
    read_blocked: bool,
    write_blocked: bool,
}

impl Body {
    fn arm(&mut self) {
        self.socket
            .connection
            .set_interest_once(self.read_blocked, self.write_blocked);
    }
}

impl Read for Body {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        let io = &mut self.socket.connection;
        let result = self.decoder.read_body(io, out);
        self.read_blocked = matches!(&result, Err(e) if e.kind() == io::ErrorKind::WouldBlock);
        self.arm();
        result
    }
}

impl RequestBody {
    fn stdin_chunk(&mut self, bytes: &[u8]) -> Result<(), u16> {
        if self.ended || bytes.is_empty() {
            return Err(400);
        }
        let left = self.remaining.as_mut().expect("declared CGI length");
        *left = left.checked_sub(bytes.len()).ok_or(400u16)?;
        request::stdin(&mut self.output, bytes);
        Ok(())
    }

    fn write_stdin(&mut self, socket: &mut Connection) -> io::Result<()> {
        // A buffered request may span many records. Limit one worker turn.
        self.write(|bytes| socket.write(&bytes[..bytes.len().min(32 * 1024)]))
    }

    fn finish_stdin(&mut self) -> Result<(), u16> {
        if !self.ended {
            self.finish()?;
            request::finish(&mut self.output);
        }
        Ok(())
    }
}

// Both halves use the same downstream waker. Rearm the union of blocked
// directions so a stalled client read cannot strand a pending write.
struct Continuation {
    body: Arc<Mutex<Body>>,
    upload: RequestBody,
    closed: bool,
}

impl Exchange for Continuation {
    fn uses_proxy_timeouts(&self) -> bool {
        true
    }

    fn buffered_bytes(&self) -> usize {
        self.upload.buffered_bytes()
    }

    fn chunk(&mut self, bytes: &[u8]) -> Result<(), u16> {
        self.upload.stdin_chunk(bytes)
    }

    fn poll(
        &mut self,
        _: &ExchangeContext,
        _: &Waker,
        complete: bool,
    ) -> Result<ExchangePoll, u16> {
        if self.closed {
            return Ok(ExchangePoll::Wait(None));
        }
        if complete {
            self.upload.finish_stdin()?;
        }
        let mut body = self.body.lock().unwrap_or_else(|e| e.into_inner());
        let result = self.upload.write_stdin(&mut body.socket.connection);
        body.write_blocked = matches!(&result, Err(e) if e.kind() == io::ErrorKind::WouldBlock);
        body.arm();
        match result {
            Ok(()) => Ok(ExchangePoll::Receive),
            Err(e) if e.kind() == io::ErrorKind::Interrupted => Ok(ExchangePoll::Yield),
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => Ok(ExchangePoll::Wait(None)),
            // The app can finish and close while the transport is still
            // polling the upload. Stop accepting input and let the reader
            // drain and validate END_REQUEST, or report a truncated response.
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::BrokenPipe
                        | io::ErrorKind::ConnectionReset
                        | io::ErrorKind::ConnectionAborted
                        | io::ErrorKind::NotConnected
                ) =>
            {
                self.closed = true;
                self.upload.output = Vec::new();
                Ok(ExchangePoll::Wait(None))
            }
            Err(e) => Err(gateway_error(e)),
        }
    }
}
