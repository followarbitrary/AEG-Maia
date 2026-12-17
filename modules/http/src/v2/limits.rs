//! Per-connection HTTP/2 work limits. Scheduling a new turn does not reset
//! a budget, and even a long idle period permits only a one-second burst.

use super::frame::*;
use crate::HttpConfig;
use std::time::{Duration, Instant};

#[derive(Default)]
pub(super) struct Limits {
    frames: Bucket,
    control: Bucket,
    streams: Bucket,
    resets: Bucket,
    hpack: Bucket,
}

#[derive(Default)]
struct Bucket {
    updated: Option<Instant>,
    debt: u64,
}

impl Bucket {
    // Keep fractional credit in billionths of a token. A full bucket's
    // debt plus even a u32::MAX charge fits in u64 without rounding.
    fn charge(&mut self, now: Instant, rate: u32, cost: u32) -> Result<(), u32> {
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
            return Err(ENHANCE_YOUR_CALM);
        }
        self.debt = debt;
        Ok(())
    }
}

impl Limits {
    pub(super) fn check(
        &mut self,
        frame: &Frame<'_>,
        now: Instant,
        config: &HttpConfig,
    ) -> Result<(), u32> {
        self.frames.charge(now, config.max_frames_per_sec, 1)?;
        let weight = match frame.kind {
            // Ordinary transfers and substantial flow-control credits use
            // only the total frame rate, keeping large downloads practical.
            DATA if !frame.fragment()?.0.is_empty() => return Ok(()),
            WINDOW_UPDATE if number(frame.payload) & MAX_WINDOW >= 4096 => return Ok(()),
            RST_STREAM => return self.resets.charge(now, config.max_resets_per_sec, 1),
            HEADERS => {
                self.streams.charge(now, config.max_streams_per_sec, 1)?;
                let (bytes, _) = frame.fragment()?;
                return self
                    .hpack
                    .charge(now, config.max_hpack_bytes_per_sec, bytes.len() as u32);
            }
            CONTINUATION => {
                self.hpack.charge(
                    now,
                    config.max_hpack_bytes_per_sec,
                    frame.payload.len() as u32,
                )?;
                1
            }
            SETTINGS => (frame.payload.len() as u32 / 6).max(1),
            _ => 1,
        };
        self.control
            .charge(now, config.max_control_frames_per_sec, weight)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(kind: u8, payload: &[u8]) -> Frame<'_> {
        Frame {
            kind,
            payload,
            flags: 0,
            id: 1,
        }
    }

    #[test]
    fn fractional_refills_survive_multiple_turns_and_idle_credit_is_capped() {
        let now = Instant::now();
        let mut bucket = Bucket::default();
        assert_eq!(bucket.charge(now, 3, 3), Ok(()));
        let step = Duration::from_nanos(333_333_334);
        assert_eq!(bucket.charge(now + step, 3, 1), Ok(()));
        assert_eq!(bucket.charge(now + step * 2, 3, 1), Ok(()));
        assert_eq!(bucket.charge(now + Duration::from_secs(1), 3, 1), Ok(()));
        assert_eq!(
            bucket.charge(now + Duration::from_secs(1), 3, 1),
            Err(ENHANCE_YOUR_CALM)
        );
        let later = now + Duration::from_secs(86_400);
        assert_eq!(bucket.charge(later, 3, 3), Ok(()));
        assert_eq!(bucket.charge(later, 3, 1), Err(ENHANCE_YOUR_CALM));
    }

    #[test]
    fn full_range_rates_do_not_wrap_or_gain_credit_from_earlier_times() {
        let now = Instant::now();
        let later = now + Duration::from_secs(1);
        let mut bucket = Bucket::default();
        assert_eq!(bucket.charge(later, u32::MAX, u32::MAX), Ok(()));
        assert_eq!(
            bucket.charge(now, u32::MAX, u32::MAX),
            Err(ENHANCE_YOUR_CALM)
        );
        assert_eq!(bucket.charge(later, u32::MAX, 1), Err(ENHANCE_YOUR_CALM));
        assert_eq!(
            bucket.charge(later + Duration::from_secs(10), u32::MAX, u32::MAX),
            Ok(())
        );
    }

    #[test]
    fn every_frame_uses_the_global_budget_including_data_and_large_window_updates() {
        let now = Instant::now();
        let config = HttpConfig {
            max_frames_per_sec: 2,
            ..HttpConfig::default()
        };
        for f in [
            frame(DATA, b"x"),
            frame(DATA, &[0; MAX_FRAME]),
            frame(WINDOW_UPDATE, &MAX_WINDOW.to_be_bytes()),
            frame(HEADERS, b"x"),
            frame(0xfe, &[]),
        ] {
            let mut limits = Limits::default();
            assert_eq!(limits.check(&f, now, &config), Ok(()));
            assert_eq!(limits.check(&f, now, &config), Ok(()));
            assert_eq!(limits.check(&f, now, &config), Err(ENHANCE_YOUR_CALM));
            assert_eq!(
                limits.check(&f, now + Duration::from_millis(500), &config),
                Ok(())
            );
        }
    }

    #[test]
    fn each_settings_entry_and_empty_control_frame_costs_one() {
        let now = Instant::now();
        let config = HttpConfig {
            max_control_frames_per_sec: 3,
            ..HttpConfig::default()
        };
        for last in [
            frame(SETTINGS, &[]),
            frame(PING, &[0; 8]),
            frame(PRIORITY, &[0; 5]),
            frame(0xff, b"unknown"),
            frame(DATA, &[]),
            Frame {
                flags: 8,
                ..frame(DATA, b"\x02\0\0")
            },
            frame(CONTINUATION, &[]),
            frame(WINDOW_UPDATE, &4095u32.to_be_bytes()),
        ] {
            let mut limits = Limits::default();
            assert_eq!(
                limits.check(&frame(SETTINGS, &[0; 12]), now, &config),
                Ok(())
            );
            assert_eq!(limits.check(&last, now, &config), Ok(()));
            assert_eq!(
                limits.check(&last, now, &config),
                Err(ENHANCE_YOUR_CALM),
                "{last:?}"
            );
        }
    }

    #[test]
    fn headers_and_resets_have_independent_budgets_but_not_per_stream() {
        let now = Instant::now();
        let config = HttpConfig {
            max_streams_per_sec: 1,
            max_resets_per_sec: 1,
            max_control_frames_per_sec: 1,
            ..HttpConfig::default()
        };
        let mut limits = Limits::default();
        assert_eq!(limits.check(&frame(SETTINGS, &[]), now, &config), Ok(()));
        for _ in 0..4 {
            assert_eq!(limits.check(&frame(DATA, b"x"), now, &config), Ok(()));
            assert_eq!(
                limits.check(&frame(WINDOW_UPDATE, &4096u32.to_be_bytes()), now, &config),
                Ok(())
            );
        }
        for mut f in [frame(HEADERS, &[]), frame(RST_STREAM, &[0; 4])] {
            assert_eq!(limits.check(&f, now, &config), Ok(()));
            f.id = 3;
            assert_eq!(limits.check(&f, now, &config), Err(ENHANCE_YOUR_CALM));
        }
    }

    #[test]
    fn compressed_byte_budget_spans_fragments_excluding_metadata() {
        let now = Instant::now();
        let config = HttpConfig {
            max_hpack_bytes_per_sec: 3,
            ..HttpConfig::default()
        };
        let mut limits = Limits::default();
        let head = Frame {
            flags: 8 | 32,
            ..frame(HEADERS, b"\x01\0\0\0\0\0ab\0")
        };
        assert_eq!(limits.check(&head, now, &config), Ok(()));
        assert_eq!(
            limits.check(&frame(CONTINUATION, b"c"), now, &config),
            Ok(())
        );
        assert_eq!(
            limits.check(&frame(CONTINUATION, b"d"), now, &config),
            Err(ENHANCE_YOUR_CALM)
        );
    }
}
