//! Per-direction token bucket. Work in billionths of a byte so frequent
//! partial writes do not round away a low limit's fractional refill.
use std::time::{Duration, Instant};

const UNIT: u128 = 1_000_000_000;

pub(super) struct Rate {
    bytes_per_second: u64,
    last: Option<Instant>,
    credit: u128,
}

impl Rate {
    pub fn new(bytes_per_second: u64) -> Option<Box<Self>> {
        (bytes_per_second != 0).then(|| {
            Box::new(Self {
                bytes_per_second,
                last: None,
                credit: 0,
            })
        })
    }

    pub fn available(&mut self, now: Instant, requested: usize) -> Result<usize, Instant> {
        let rate = self.bytes_per_second;
        // Allow at most 100 ms of accumulated credit, bounded by one pump.
        let burst = rate.div_ceil(10).min(super::BYTES_PER_DIRECTION as u64);
        let cap = u128::from(burst) * UNIT;
        let batch = u128::from(rate.div_ceil(100).min(burst)) * UNIT;
        if let Some(last) = self.last {
            let elapsed = now.saturating_duration_since(last).as_nanos().min(UNIT);
            self.credit = (self.credit + elapsed * u128::from(rate)).min(cap);
        } else {
            self.credit = batch;
        }
        self.last = Some(now);
        let available = (self.credit / UNIT) as usize;
        if available != 0 {
            return Ok(available.min(requested));
        }
        // Resume in batches instead of scheduling a timer for every byte.
        let goal = batch.min(requested as u128 * UNIT);
        let nanos = (goal - self.credit).div_ceil(u128::from(rate));
        Err(now + Duration::from_nanos(nanos as u64))
    }

    pub fn consume(&mut self, written: usize) {
        self.credit -= written as u128 * UNIT;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slow_limit_preserves_fractional_credit_and_caps_idle_burst() {
        let mut rate = Rate::new(3).unwrap();
        let start = Instant::now();
        assert_eq!(rate.available(start, 100), Ok(1));
        rate.consume(1);
        for ms in 1..=333 {
            assert_eq!(
                rate.available(start + Duration::from_millis(ms), 100),
                Err(start + Duration::from_nanos(333_333_334))
            );
        }
        assert_eq!(
            rate.available(start + Duration::from_millis(334), 100),
            Ok(1)
        );
        assert_eq!(rate.available(start + Duration::from_secs(60), 100), Ok(1));
    }

    #[test]
    fn batch_deadline_and_actual_short_writes_are_accounted_independently() {
        let mut rate = Rate::new(1000).unwrap();
        let now = Instant::now();
        assert_eq!(rate.available(now, 999), Ok(10));
        rate.consume(3);
        assert_eq!(rate.available(now, 999), Ok(7));
        rate.consume(7);
        assert_eq!(
            rate.available(now, 999),
            Err(now + Duration::from_millis(10))
        );
        assert_eq!(rate.available(now, 1), Err(now + Duration::from_millis(1)));
        assert_eq!(rate.available(now + Duration::from_secs(1), 999), Ok(100));
        assert_eq!(Rate::new(u64::MAX).unwrap().available(now, 999), Ok(999));
        assert!(Rate::new(0).is_none());
    }
}
