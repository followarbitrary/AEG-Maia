//! Request deadlines use wall time. Each transport supplies its own rate
//! clock so flow control and a paused upload do not penalize the client.
use crate::exchange::Pause;
use crate::scheduler::rate_deadline;
use crate::{BodyMode, Exchange, HttpConfig, StreamResponse};
use std::time::{Duration, Instant};

impl HttpConfig {
    pub(crate) fn read_rate_deadline(&self, start: Instant, bytes: u64) -> Option<Instant> {
        rate_deadline(
            start,
            bytes,
            self.min_read_bytes_per_sec,
            self.min_read_grace_ms,
        )
    }

    pub(crate) fn body_deadline(&self, started: Instant) -> Instant {
        started + Duration::from_millis(self.body_timeout_ms)
    }
}

/// The response reader can outlive its exchange. Carry the same timeout
/// policy from the wait for the final head into each body read.
#[derive(Clone, Copy, Default)]
pub(crate) enum ResponseWait {
    #[default]
    Idle,
    Proxy,
    Route(u64),
}

impl ResponseWait {
    pub(crate) fn head_deadline(
        exchange: &dyn Exchange,
        config: &HttpConfig,
        completed: Instant,
    ) -> Option<Instant> {
        exchange
            .response_wait_start(completed)
            .checked_add(Self::for_exchange(exchange).duration(config))
    }

    pub(crate) fn for_exchange(exchange: &dyn Exchange) -> Self {
        if exchange.uses_proxy_timeouts() {
            exchange
                .proxy_response_timeout_ms()
                .map_or(Self::Proxy, Self::Route)
        } else {
            Self::Idle
        }
    }

    pub(crate) fn duration(self, config: &HttpConfig) -> Duration {
        Duration::from_millis(match self {
            Self::Idle => config.idle_timeout_ms,
            Self::Proxy => config.effective_proxy_response_timeout_ms(),
            Self::Route(ms) => ms,
        })
    }
}

impl BodyMode {
    pub(crate) fn request_deadline(
        &self,
        config: &HttpConfig,
        started: Instant,
        last_progress: Instant,
        complete: bool,
    ) -> Instant {
        let idle = last_progress + ResponseWait::Idle.duration(config);
        if complete {
            match self {
                Self::Exchange(e) => {
                    ResponseWait::head_deadline(e.as_ref(), config, last_progress).unwrap_or(idle)
                }
                _ => idle,
            }
        } else {
            idle.min(config.body_deadline(started))
        }
    }

    /// A late timer may also observe an expired absolute upload budget.
    /// That budget includes client reads, so do not blame the upstream.
    pub(crate) fn request_timeout(
        &mut self,
        body_deadline: Instant,
        now: Instant,
        complete: bool,
        paused: Option<Pause>,
        write_blocked: bool,
        committed: bool,
    ) -> Result<StreamResponse, u16> {
        if !complete && (paused.is_none() || now >= body_deadline) {
            return Err(408);
        }
        let Self::Exchange(exchange) = self else {
            return Err(504);
        };
        if write_blocked {
            return Err(504);
        }
        let status = exchange_timeout(Some(exchange.as_mut()), paused);
        if complete && !committed {
            return take_response(exchange.as_mut(), paused).ok_or(status);
        }
        Err(status)
    }
}

pub(crate) fn exchange_timeout(
    exchange: Option<&mut (dyn Exchange + 'static)>,
    paused: Option<Pause>,
) -> u16 {
    if let Some(exchange) = exchange.filter(|_| !paused.is_some_and(|p| p.yielded)) {
        exchange.upstream_timeout();
    }
    504
}

// A cache hit here replaces only a missing final head. Never inherit
// the failed exchange's upload, transport hints, timeout flag or trailers.
pub(crate) fn take_response(
    exchange: &mut dyn Exchange,
    paused: Option<Pause>,
) -> Option<StreamResponse> {
    paused.filter(|pause| !pause.yielded)?;
    exchange.take_timeout_response()
}
