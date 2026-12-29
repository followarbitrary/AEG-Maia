//! Capture only the bytes that the transport actually pulls. Never read ahead,
//! wait for a cache fill or replace the upstream's readiness and timeout policy.

use super::{Action, store::Reservation};
use crate::{Exchange, ExchangeContext, ExchangePoll, Http1BodyHint, StreamResponse};
use std::io::{self, Read};
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::task::Waker;

struct Pending {
    source: Box<dyn Exchange>,
    action: Option<Action>,
    veto: Option<Arc<AtomicBool>>,
    upload: Option<Box<dyn Exchange>>,
    replaced: bool,
}

impl Action {
    pub(super) fn pending(self, mut source: Box<dyn Exchange>) -> Box<dyn Exchange> {
        let veto = if let Self::Fill(_) = &self {
            let veto = Arc::new(AtomicBool::new(false));
            source.prepare_cache(veto.clone());
            Some(veto)
        } else {
            None
        };
        Box::new(Pending {
            source,
            action: Some(self),
            veto,
            upload: None,
            replaced: false,
        })
    }

    pub(super) fn capture(
        self,
        response: &mut StreamResponse,
        prefix: &[u8],
        veto: Option<Arc<AtomicBool>>,
    ) {
        let Some(miss) = self.on_status(response.status, &response.headers) else {
            return;
        };
        if veto
            .as_ref()
            .is_some_and(|flag| flag.load(Ordering::Relaxed))
        {
            miss.withdraw();
            return;
        }
        if response
            .length
            .is_some_and(|length| prefix.len() as u64 > length)
        {
            return;
        }
        let Some(slot) = miss.reserve_stream(&response.headers, response.length) else {
            return;
        };
        Capture::attach(slot, response, prefix, veto);
    }
}

impl Pending {
    fn replace_error(&mut self, status: u16) -> Option<ExchangePoll> {
        let reply = self.action.as_ref()?.fallback(status)?;
        self.replaced = true;
        self.action = None;
        Some(super::ready(reply))
    }

    fn checked(&mut self, poll: Result<ExchangePoll, u16>) -> Result<ExchangePoll, u16> {
        let status = match &poll {
            Err(status) => *status,
            Ok(ExchangePoll::Ready { response, .. }) => response.status,
            _ => return poll,
        };
        if let Some(replacement) = self.replace_error(status) {
            return Ok(replacement);
        }
        // A terminal Err(404/410/...) is just as definitive as a Ready
        // response. No response head will reach observe in this case.
        if poll.is_err() {
            if let Some(action) = self.action.take() {
                action.on_status(status, &[]);
            }
        }
        poll
    }

    fn observe(&mut self, mut poll: ExchangePoll, prefix: &[u8]) -> ExchangePoll {
        if let ExchangePoll::Ready { response, .. } = &mut poll {
            if self.replaced {
                return poll;
            }
            self.upload = self.source.take_upload();
            if let Some(action) = self.action.take() {
                // A successful duplex head can precede the write itself.
                // Invalidate immediately as usual, then again when the
                // response closes to cover concurrent GETs and pending fills.
                if let Action::Invalidate(cache, target) = &action {
                    if self.upload.is_some() && (200..300).contains(&response.status) {
                        response.reader = Box::new(DuplexWrite {
                            reader: std::mem::replace(&mut response.reader, Box::new(io::empty())),
                            cache: cache.clone(),
                            target: *target,
                        });
                    }
                }
                action.capture(response, prefix, self.veto.take());
            }
        }
        poll
    }
}

struct DuplexWrite {
    reader: Box<dyn Read + Send>,
    cache: Arc<super::Cache>,
    target: super::Target,
}

impl Read for DuplexWrite {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        self.reader.read(out)
    }
}

impl Drop for DuplexWrite {
    fn drop(&mut self) {
        self.cache.invalidate(self.target);
    }
}

impl Exchange for Pending {
    fn trailers(&mut self, fields: Vec<crate::Header>) -> Result<(), u16> {
        self.source.trailers(fields)
    }

    fn take_upload(&mut self) -> Option<Box<dyn Exchange>> {
        self.upload.take()
    }

    fn take_response_trailers(&mut self) -> Option<crate::ResponseTrailers> {
        if self.replaced {
            return None;
        }
        self.source.take_response_trailers()
    }

    fn chunk(&mut self, bytes: &[u8]) -> Result<(), u16> {
        self.source.chunk(bytes)
    }

    fn buffered_bytes(&self) -> usize {
        self.source.buffered_bytes()
    }

    #[cfg(any(windows, target_os = "linux"))]
    fn large_http1_uploads(&self) -> bool {
        self.source.large_http1_uploads()
    }

    fn large_http2_uploads(&self) -> bool {
        self.source.large_http2_uploads()
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn http1_static_credit(&mut self) {
        self.source.http1_static_credit();
    }

    fn uses_proxy_timeouts(&self) -> bool {
        self.source.uses_proxy_timeouts()
    }

    fn proxy_response_timeout_ms(&self) -> Option<u64> {
        self.source.proxy_response_timeout_ms()
    }

    fn independent_of_http_pool(&self) -> bool {
        self.source.independent_of_http_pool()
    }

    fn upstream_timeout(&mut self) {
        self.source.upstream_timeout()
    }

    fn take_timeout_response(&mut self) -> Option<StreamResponse> {
        match self.action.as_ref()? {
            Action::Fill(miss) | Action::Head(miss) => {
                let response = miss.stale_stream()?;
                miss.notify_stale();
                Some(response)
            }
            Action::Invalidate(..) => None,
        }
    }

    fn take_body_timeout(&mut self) -> Option<Arc<AtomicBool>> {
        if self.replaced {
            return None;
        }
        self.source.take_body_timeout()
    }

    fn poll(
        &mut self,
        worker: &ExchangeContext,
        waker: &Waker,
        complete: bool,
    ) -> Result<ExchangePoll, u16> {
        let poll = self.source.poll(worker, waker, complete);
        let poll = self.checked(poll)?;
        Ok(self.observe(poll, &[]))
    }

    fn poll_http1(
        &mut self,
        worker: &ExchangeContext,
        waker: &Waker,
        complete: bool,
        hint: &mut Option<Http1BodyHint>,
    ) -> Result<ExchangePoll, u16> {
        let poll = self.source.poll_http1(worker, waker, complete, hint);
        let poll = self.checked(poll)?;
        if self.replaced {
            *hint = None;
        }
        Ok(self.observe(poll, &[]))
    }

    #[cfg(windows)]
    fn poll_tls_http1(
        &mut self,
        worker: &ExchangeContext,
        waker: &Waker,
        hint: &mut Option<Http1BodyHint>,
        body: &mut Option<Vec<u8>>,
    ) -> Result<ExchangePoll, u16> {
        let poll = self.source.poll_tls_http1(worker, waker, hint, body);
        let poll = self.checked(poll)?;
        if self.replaced {
            *hint = None;
            *body = None;
        }
        Ok(self.observe(poll, body.as_deref().unwrap_or_default()))
    }

    #[cfg(any(target_os = "linux", target_os = "macos", windows))]
    fn poll_plain_http1(
        &mut self,
        worker: &ExchangeContext,
        waker: &Waker,
        hint: &mut Option<Http1BodyHint>,
        file: &mut Option<Box<crate::static_files::Transfer>>,
        body: &mut Option<Vec<u8>>,
    ) -> Result<ExchangePoll, u16> {
        let poll = self
            .source
            .poll_plain_http1(worker, waker, hint, file, body);
        let mut poll = self.checked(poll)?;
        if self.replaced {
            *hint = None;
            *file = None;
            *body = None;
        }
        if file.is_some() {
            // Keep the native path until both admission and allocation have
            // succeeded. A rejected file must not pay for a copying reader.
            if let ExchangePoll::Ready {
                response,
                buffered_bytes,
            } = &mut poll
            {
                if let Some(slot) = self
                    .action
                    .take()
                    .and_then(|action| action.on_status(response.status, &response.headers))
                    .and_then(|miss| miss.reserve_file(&response.headers, response.length))
                {
                    (response.reader, *buffered_bytes) =
                        file.take().unwrap().into_cache_reader(worker);
                    Capture::attach(slot, response, &[], None);
                }
            }
            return Ok(poll);
        }
        Ok(self.observe(poll, body.as_deref().unwrap_or_default()))
    }
}

struct Capture {
    reader: Box<dyn Read + Send>,
    fill: Option<Reservation>,
    veto: Option<Arc<AtomicBool>>,
}

impl Capture {
    fn attach(
        mut slot: Reservation,
        response: &mut StreamResponse,
        prefix: &[u8],
        veto: Option<Arc<AtomicBool>>,
    ) {
        if (!prefix.is_empty() || response.length == Some(0)) && !slot.append(prefix, false) {
            return;
        }
        response.reader = Box::new(Self {
            reader: std::mem::replace(&mut response.reader, Box::new(io::empty())),
            fill: Some(slot),
            veto,
        });
    }
}

impl Read for Capture {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        let result = self.reader.read(out);
        let Some(slot) = &mut self.fill else {
            return result;
        };
        let keep = !self
            .veto
            .as_ref()
            .is_some_and(|flag| flag.load(Ordering::Relaxed))
            && match &result {
                Ok(_) if out.is_empty() => true,
                Ok(n) if *n <= out.len() => slot.append(&out[..*n], *n == 0),
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                    ) =>
                {
                    true
                }
                _ => false,
            };
        if !keep {
            self.fill = None;
        }
        result
    }
}
