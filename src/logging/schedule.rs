//! Local calendar triggers for file rotation. No work on the request path.
mod cron;

use super::LogRotation;
use cron::Cron;

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct Schedule {
    daily: Option<u32>,
    cron: Option<Cron>,
}

impl Schedule {
    pub(crate) fn compile(policy: &LogRotation) -> Result<Option<Self>, String> {
        let daily = match &policy.daily_at {
            Some(value) => Some(parse_time(value).ok_or(
                "logging.rotation.daily_at must be HH:MM or HH:MM:SS (00:00:00 to 23:59:59)",
            )?),
            None => policy.daily.then_some(0),
        };
        let cron = policy
            .cron
            .as_deref()
            .map(Cron::parse)
            .transpose()
            .map_err(|e| format!("logging.rotation.cron: {e}"))?;
        if let Some(rule) = cron {
            // Every valid month/day, including February 29, falls on every
            // weekday in a Gregorian cycle. Exclude impossible schedules
            // here so that the next-date search always has a solution.
            let possible = (1..=12).any(|m| {
                (1..=month_length(2000, m)).any(|d| (0..7).any(|w| rule.matches_date(m, d, w)))
            });
            if !possible {
                return Err("logging.rotation.cron matches no calendar date".into());
            }
        }
        Ok((daily.is_some() || cron.is_some()).then_some(Self { daily, cron }))
    }
}

fn parse_time(text: &str) -> Option<u32> {
    fn pair(a: u8, b: u8, limit: u8) -> Option<u32> {
        if !a.is_ascii_digit() || !b.is_ascii_digit() {
            return None;
        }
        let n = (a - b'0') * 10 + (b - b'0');
        (n < limit).then_some(u32::from(n))
    }
    let [h1, h2, b':', m1, m2, tail @ ..] = text.as_bytes() else {
        return None;
    };
    let seconds = match tail {
        [] => 0,
        [b':', s1, s2] => pair(*s1, *s2, 60)?,
        _ => return None,
    };
    Some(pair(*h1, *h2, 24)? * 3600 + pair(*m1, *m2, 60)? * 60 + seconds)
}

fn month_length(year: i32, month: u8) -> u8 {
    match month {
        2 if year % 4 == 0 && (year % 100 != 0 || year % 400 == 0) => 29,
        2 => 28,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

// Compare civil time directly. A forward jump past a deadline triggers
// one cut and a repeated local hour does not repeat an accepted deadline.
#[cfg(any(target_os = "linux", windows, test))]
#[derive(
    Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize,
)]
pub(crate) struct LocalTime {
    year: i32,
    month: u8,
    day: u8,
    weekday: u8,
    second: u32,
}

#[cfg(any(target_os = "linux", windows, test))]
impl LocalTime {
    #[cfg(any(target_os = "linux", windows))]
    pub(crate) fn is_valid(self) -> bool {
        (1..=12).contains(&self.month)
            && (1..=month_length(self.year, self.month)).contains(&self.day)
            && self.weekday < 7
            && self.second < 86_400
    }

    pub(crate) fn new(year: i32, month: u8, day: u8, weekday: u8, second: u32) -> Self {
        Self {
            year,
            month,
            day,
            weekday,
            second,
        }
    }

    #[cfg(any(target_os = "linux", windows))]
    pub(crate) fn from_unix(seconds: u64) -> std::io::Result<Self> {
        use std::io;
        let time = seconds.try_into().map_err(io::Error::other)?;
        let mut parts = std::mem::MaybeUninit::<libc::tm>::uninit();
        // SAFETY: the input and writable output live through the call.
        #[cfg(target_os = "linux")]
        let ok = !unsafe { libc::localtime_r(&time, parts.as_mut_ptr()) }.is_null();
        #[cfg(windows)]
        let ok = unsafe { libc::localtime_s(parts.as_mut_ptr(), &time) } == 0;
        if !ok {
            return Err(io::Error::other("cannot determine local log rotation time"));
        }
        // SAFETY: both APIs initialize the caller-owned tm on success.
        let parts = unsafe { parts.assume_init() };
        Ok(Self::new(
            parts.tm_year + 1900,
            (parts.tm_mon + 1) as u8,
            parts.tm_mday as u8,
            parts.tm_wday as u8,
            (parts.tm_hour * 3600 + parts.tm_min * 60 + parts.tm_sec) as u32,
        ))
    }

    fn advance_day(&mut self) {
        self.weekday = (self.weekday + 1) % 7;
        self.day += 1;
        if self.day > month_length(self.year, self.month) {
            self.day = 1;
            self.month += 1;
            if self.month > 12 {
                self.year += 1;
                self.month = 1;
            }
        }
    }
}

#[cfg(any(target_os = "linux", windows, test))]
impl Schedule {
    /// First occurrence strictly after the given local second. Advance by
    /// dates and select hours/minutes with bitsets. Never replay an outage.
    pub(crate) fn next_after(self, mut time: LocalTime) -> LocalTime {
        let mut start = time.second + 1;
        loop {
            let daily = self.daily.filter(|&s| s >= start);
            let cron = self
                .cron
                .filter(|rule| rule.matches_date(time.month, time.day, time.weekday))
                .and_then(|rule| rule.time_at_or_after(start));
            if let Some(second) = daily.into_iter().chain(cron).min() {
                return LocalTime { second, ..time };
            }
            time.advance_day();
            start = 0;
        }
    }
}

#[cfg(any(target_os = "linux", windows, test))]
impl Cron {
    fn time_at_or_after(self, start: u32) -> Option<u32> {
        let minute = start.div_ceil(60);
        let hour = minute / 60;
        if self.hours & (1 << hour) != 0 {
            let minutes = self.minutes & (u64::MAX << (minute % 60));
            if minutes != 0 {
                return Some(hour * 3600 + minutes.trailing_zeros() * 60);
            }
        }
        let later = self.hours & (u32::MAX << (hour + 1));
        (later != 0).then(|| later.trailing_zeros() * 3600 + self.minutes.trailing_zeros() * 60)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn plan(daily_at: Option<&str>, cron: Option<&str>) -> Schedule {
        let policy = LogRotation {
            daily_at: daily_at.map(str::to_owned),
            cron: cron.map(str::to_owned),
            ..Default::default()
        };
        Schedule::compile(&policy).unwrap().unwrap()
    }

    #[test]
    fn daily_time_is_strict_and_can_replace_midnight() {
        let mut policy = LogRotation {
            daily: true,
            ..Default::default()
        };
        let now = LocalTime::new(2026, 12, 31, 4, 86_399);
        let midnight = LocalTime::new(2027, 1, 1, 5, 0);
        assert_eq!(
            Schedule::compile(&policy).unwrap().unwrap().next_after(now),
            midnight
        );
        policy.daily_at = Some("02:03:04".into());
        let schedule = Schedule::compile(&policy).unwrap().unwrap();
        let at = LocalTime::new(2027, 1, 1, 5, 7384);
        assert_eq!(schedule.next_after(now), at);
        assert_eq!(schedule.next_after(midnight), at);
        assert_eq!(schedule.next_after(at), LocalTime::new(2027, 1, 2, 6, 7384));
        for bad in [
            "1:00",
            "00:3",
            "1:2:3",
            "00:00:00Z",
            "+1:00",
            "24:00",
            "12:60",
            "12:00:60",
            "12:00 ",
            "１２:００",
        ] {
            policy.daily_at = Some(bad.into());
            assert!(Schedule::compile(&policy).is_err(), "{bad}");
        }
    }

    #[test]
    fn cron_and_daily_share_the_earliest_deadline_and_skip_overlaps() {
        let schedule = plan(Some("08:30"), Some("*/15 8-9 * * MON-FRI"));
        let friday = |s| LocalTime::new(2027, 1, 1, 5, s);
        assert_eq!(schedule.next_after(friday(0)), friday(8 * 3600));
        assert_eq!(
            schedule.next_after(friday(8 * 3600 + 1799)),
            friday(8 * 3600 + 1800)
        );
        assert_eq!(
            schedule.next_after(friday(8 * 3600 + 1800)),
            friday(8 * 3600 + 2700)
        );
        assert_eq!(
            schedule.next_after(friday(10 * 3600)),
            LocalTime::new(2027, 1, 2, 6, 8 * 3600 + 1800)
        );
        let hourly = plan(None, Some("0 * * * *"));
        assert_eq!(hourly.next_after(friday(3580)), friday(3600));
        assert_eq!(hourly.next_after(friday(3600)), friday(7200));
        assert_eq!(
            hourly.next_after(friday(86399)),
            LocalTime::new(2027, 1, 2, 6, 0)
        );
    }

    #[test]
    fn cron_crosses_months_and_non_leap_centuries() {
        let leap_day = plan(None, Some("0 0 29 FEB *"));
        assert_eq!(
            leap_day.next_after(LocalTime::new(2096, 2, 29, 3, 0)),
            LocalTime::new(2104, 2, 29, 5, 0)
        );
        let friday = LocalTime::new(2027, 1, 1, 5, 0);
        let weekday = plan(None, Some("30 9 * JAN MON-FRI"));
        assert_eq!(
            weekday.next_after(LocalTime {
                second: 35_000,
                ..friday
            }),
            LocalTime::new(2027, 1, 4, 1, 34200)
        );
        let mondays = plan(None, Some("0 0 31 FEB MON"));
        assert_eq!(mondays.next_after(friday), LocalTime::new(2027, 2, 1, 1, 0));
    }
}
