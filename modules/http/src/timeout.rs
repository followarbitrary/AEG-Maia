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

    /// Applies before the response head and during a wait for the next
    /// response fragment. Only an enqueued response has a write deadline.
    pub(crate) fn response_wait(&self, proxy: bool) -> Duration {
        Duration::from_millis(if proxy {
            self.effective_proxy_response_timeout_ms()
        } else {
            self.idle_timeout_ms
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
        let proxy = complete && matches!(self, Self::Exchange(e) if e.uses_proxy_timeouts());
        let idle = last_progress + config.response_wait(proxy);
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
