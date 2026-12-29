//! Request deadlines use wall time. Each transport supplies its own rate
//! clock so flow control and a paused upload do not penalize the client.
use crate::exchange::Pause;
use crate::scheduler::rate_deadline;
use crate::{BodyMode, Exchange, HttpConfig};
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
        let wait = match self {
            Self::Exchange(e) if complete => ResponseWait::for_exchange(e.as_ref()),
            _ => ResponseWait::Idle,
        };
        let idle = last_progress + wait.duration(config);
        if complete {
            idle
        } else {
            idle.min(config.body_deadline(started))
        }
    }

    /// A late timer may also observe an expired absolute upload budget.
    /// That budget includes client reads, so do not blame the upstream.
    pub(crate) fn request_timeout(
        &mut self,
        config: &HttpConfig,
        started: Instant,
        now: Instant,
        complete: bool,
        paused: Option<Pause>,
        write_blocked: bool,
    ) -> u16 {
        if !complete && (paused.is_none() || now >= config.body_deadline(started)) {
            return 408;
        }
        let exchange = match self {
            Self::Exchange(exchange) if !write_blocked => Some(exchange.as_mut()),
            _ => None,
        };
        exchange_timeout(exchange, paused)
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
