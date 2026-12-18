//! Interpret a handler poll once. Each protocol owns its wakeups, flow
//! control, and the clock used to measure upload progress.
use crate::scheduler::WriteProgress;
use crate::{Exchange, ExchangePoll, StreamResponse};
use std::sync::{Arc, atomic::AtomicBool};
use std::time::{Duration, Instant};

#[derive(Default)]
pub(crate) struct Source {
    pub(crate) asynchronous: bool,
    pub(crate) progress: WriteProgress,
    pub(crate) buffered: usize,
    pub(crate) timeout: Option<Arc<AtomicBool>>,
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
                    asynchronous: true,
                    progress: WriteProgress::for_exchange(exchange),
                    buffered: buffered_bytes,
                    timeout: exchange.take_body_timeout(),
                },
            )),
        }
    }
}
