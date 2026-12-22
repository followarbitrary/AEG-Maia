//! Per-connection, one-second burst accounting for WebSocket, HTTP/2 and HTTP/3.
use std::time::{Duration, Instant};

#[derive(Default)]
pub(crate) struct Bucket {
    updated: Option<Instant>,
    debt: u64,
}

impl Bucket {
    // Keep fractional credit in billionths of a token. A full bucket's
    // debt plus even a u32::MAX charge fits in u64 without rounding.
    pub(crate) fn charge<E>(
        &mut self,
        now: Instant,
        rate: u32,
        cost: u32,
        excess: E,
    ) -> Result<(), E> {
        const SCALE: u64 = 1_000_000_000;
        let rate = u64::from(rate);
        let last = self.updated.get_or_insert(now);
        if now > *last {
            let elapsed = (now - *last).min(Duration::from_secs(1)).as_nanos() as u64;
            self.debt = self.debt.saturating_sub(elapsed * rate);
            *last = now;
        }
        let debt = self.debt + u64::from(cost) * SCALE;
        if debt > rate * SCALE {
            return Err(excess);
        }
        self.debt = debt;
        Ok(())
    }
}
