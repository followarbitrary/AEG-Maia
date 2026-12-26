//! Interpret a handler poll once. Each protocol owns its wakeups, flow
//! control, and the clock used to measure upload progress.
use crate::scheduler::WriteProgress;
use crate::{Exchange, ExchangePoll, Header, StreamResponse};
use std::sync::{Arc, atomic::AtomicBool};
use std::time::{Duration, Instant};

/// The reader and the transport run on one worker. A fragmented section
/// can survive a WouldBlock. Publish its charge without locking on every
/// body read and let the encoder consume fields only at a validated EOF.
#[derive(Default)]
struct TrailerBuffer {
    fields: std::sync::Mutex<Vec<Header>>,
    bytes: std::sync::atomic::AtomicUsize,
}

#[derive(Clone, Default)]
pub struct ResponseTrailers {
    buffer: Arc<TrailerBuffer>,
    // Stored on the transport half only, until the initial head is encoded.
    declaration: Option<Box<str>>,
    pub(crate) transformed: bool,
}

impl ResponseTrailers {
    pub(crate) fn declare(&mut self, names: String) {
        if !names.is_empty() {
            self.declaration = Some(names.into_boxed_str());
        }
    }

    pub(crate) fn take_declaration(&mut self) -> Option<Box<str>> {
        // A representation change can invalidate some of the advertised fields.
        self.declaration.take().filter(|_| !self.transformed)
    }

    pub(crate) fn set(&self, fields: Vec<Header>) {
        self.buffer
            .bytes
            .store(trailer_bytes(&fields), std::sync::atomic::Ordering::Relaxed);
        *self.buffer.fields.lock().unwrap_or_else(|e| e.into_inner()) = fields;
    }

    pub(crate) fn push(&self, field: Header) {
        let mut fields = self.buffer.fields.lock().unwrap_or_else(|e| e.into_inner());
        fields.push(field);
        self.buffer
            .bytes
            .store(trailer_bytes(&fields), std::sync::atomic::Ordering::Relaxed);
    }

    pub(crate) fn buffered_bytes(&self) -> usize {
        self.buffer.bytes.load(std::sync::atomic::Ordering::Relaxed)
    }

    pub(crate) fn take(&self) -> Vec<Header> {
        let mut fields =
            std::mem::take(&mut *self.buffer.fields.lock().unwrap_or_else(|e| e.into_inner()));
        self.buffer
            .bytes
            .store(0, std::sync::atomic::Ordering::Relaxed);
        if self.transformed {
            crate::compression::weaken(&mut fields);
        }
        fields
    }
}

pub(crate) use crate::types::trailer_bytes;

#[derive(Default)]
pub(crate) struct Source {
    pub(crate) upload: Option<Box<dyn Exchange>>,
    pub(crate) trailers: Option<ResponseTrailers>,
    pub(crate) asynchronous: bool,
    pub(crate) progress: WriteProgress,
    pub(crate) buffered: usize,
    pub(crate) timeout: Option<Arc<AtomicBool>>,
}

impl Source {
    pub(crate) fn take_trailers(&mut self) -> Vec<Header> {
        self.trailers
            .take()
            .map_or_else(Vec::new, |slot| slot.take())
    }
}

/// Preserve the start of one uninterrupted pause even when the reason
/// changes. A cooperative yield alone cannot establish upstream failure.
#[derive(Clone, Copy)]
pub(crate) struct Pause {
    since: Instant,
    pub(crate) yielded: bool,
}

pub(crate) enum Progress {
    Wait(Option<Instant>),
    Yield,
    /// Time to exclude from the upload rate clock, if reads had paused.
    Receive(Option<Duration>),
    Ready(StreamResponse, Source),
}

impl ExchangePoll {
    pub(crate) fn advance(
        self,
        exchange: &mut dyn Exchange,
        complete: bool,
        paused: &mut Option<Pause>,
        now: Instant,
    ) -> Result<Progress, u16> {
        match self {
            Self::Wait(_) | Self::Yield => {
                *paused = Some(Pause {
                    since: paused.map_or(now, |pause| pause.since),
                    yielded: matches!(self, Self::Yield),
                });
                Ok(if let Self::Wait(at) = self {
                    Progress::Wait(at)
                } else {
                    Progress::Yield
                })
            }
            Self::Receive if complete => Err(500),
            Self::Receive => Ok(Progress::Receive(
                paused
                    .take()
                    .map(|pause| now.saturating_duration_since(pause.since)),
            )),
            Self::Ready {
                response,
                buffered_bytes,
            } => Ok(Progress::Ready(
                response,
                Source {
                    upload: exchange.take_upload(),
                    trailers: exchange.take_response_trailers(),
                    asynchronous: true,
                    progress: WriteProgress::for_exchange(exchange),
                    buffered: buffered_bytes,
                    timeout: exchange.take_body_timeout(),
                },
            )),
        }
    }
}
