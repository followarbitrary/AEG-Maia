//! Compute freshness and independently bounded permissions for stale reuse.

use crate::Header;
use std::time::{Duration, SystemTime};

fn seconds(value: &str) -> Option<Duration> {
    if !value.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    Some(Duration::from_secs(value.parse().ok()?))
}

fn set_once<T>(field: &mut Option<T>, value: T) -> Option<()> {
    field.replace(value).is_none().then_some(())
}

#[derive(Default)]
struct Control {
    shared: Option<Duration>,
    general: Option<Duration>,
    on_error: Option<Duration>,
    refresh: Option<Duration>,
    revalidate: bool,
}

impl Control {
    fn parse(&mut self, value: &str) -> Option<()> {
        // Accept only known directives with simple arguments. A quoted
        // extension containing commas must never inject a freshness value.
        for directive in value.split(',').map(|part| part.trim_matches([' ', '\t'])) {
            if let Some((name, arg)) = directive.split_once('=') {
                let age = seconds(if let Some(rest) = arg.strip_prefix('"') {
                    rest.strip_suffix('"')?
                } else {
                    arg
                })?;
                if name.eq_ignore_ascii_case("s-maxage") {
                    set_once(&mut self.shared, age)?;
                } else if name.eq_ignore_ascii_case("max-age") {
                    set_once(&mut self.general, age)?;
                } else if name.eq_ignore_ascii_case("stale-while-revalidate") {
                    set_once(&mut self.refresh, age)?;
                } else if name.eq_ignore_ascii_case("stale-if-error") {
                    set_once(&mut self.on_error, age)?;
                } else {
                    return None;
                }
            } else if directive.eq_ignore_ascii_case("must-revalidate")
                || directive.eq_ignore_ascii_case("proxy-revalidate")
            {
                self.revalidate = true;
            } else if !["public", "immutable", "no-transform"]
                .iter()
                .any(|name| directive.eq_ignore_ascii_case(name))
            {
                // Includes private, no-cache and no-store.
                return None;
            }
        }
        Some(())
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Freshness {
    pub age: Duration,
    pub remaining: Duration,
    pub on_error: Duration,
    pub refresh: Duration,
}

/// Initial Age and time left to serve, measured at receipt of the response head.
pub(super) fn evaluate(
    headers: &[Header],
    options: &crate::CacheConfig,
    delay: Duration,
    wall: SystemTime,
    stored_age: Option<Duration>,
) -> Option<Freshness> {
    let ttl = Duration::from_secs(options.ttl_secs);
    let mut control = Control::default();
    let (mut age, mut date, mut expires) = (None, None, None);
    for Header { name, value } in headers {
        let value = value.trim_matches([' ', '\t']);
        if name.eq_ignore_ascii_case("cache-control") {
            control.parse(value)?;
        } else if name.eq_ignore_ascii_case("age") {
            set_once(&mut age, seconds(value)?)?;
        } else if name.eq_ignore_ascii_case("date") {
            set_once(&mut date, httpdate::parse_http_date(value).ok()?)?;
        } else if name.eq_ignore_ascii_case("expires") {
            set_once(&mut expires, value)?;
        } else if name.eq_ignore_ascii_case("vary") {
            for field in value.split(',').map(|part| part.trim_matches([' ', '\t'])) {
                if !["accept", "accept-encoding", "accept-language"]
                    .iter()
                    .any(|key| field.eq_ignore_ascii_case(key))
                {
                    return None;
                }
            }
        } else if [
            "pragma",
            "set-cookie",
            "set-cookie2",
            "content-range",
            "www-authenticate",
            "authentication-info",
            "proxy-authenticate",
            "proxy-authentication-info",
        ]
        .iter()
        .any(|field| name.eq_ignore_ascii_case(field))
        {
            return None;
        }
    }

    // RFC 9111 §§4.2.1, 4.2.3. After this point, only monotonic time matters.
    let date = date.unwrap_or(wall);
    let apparent = wall.duration_since(date).unwrap_or_default();
    // Restoring the generated Date must not subtract a second time
    // the fractional second lost by formatting HTTP dates.
    let initial = stored_age.unwrap_or(apparent.max(age.unwrap_or_default().checked_add(delay)?));
    let lifetime = if let Some(limit) = control.shared.or(control.general) {
        limit
    } else if let Some(expires) = expires {
        httpdate::parse_http_date(expires)
            .ok()?
            .duration_since(date)
            .ok()?
    } else {
        ttl
    };
    let remaining = lifetime.checked_sub(initial)?.min(ttl);
    // s-maxage includes proxy-revalidate semantics. Explicit stale windows
    // can narrow local policy but never activate stale reuse on their own.
    let window = |seconds, limit: Option<Duration>| {
        if control.revalidate || control.shared.is_some() {
            Duration::ZERO
        } else {
            Duration::from_secs(seconds).min(limit.unwrap_or(Duration::MAX))
        }
    };
    (!remaining.is_zero()).then_some(Freshness {
        age: initial,
        remaining,
        on_error: window(options.stale_if_error_secs, control.on_error),
        refresh: window(options.stale_while_revalidate_secs, control.refresh),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn check(fields: &[(&str, &str)]) -> Option<(Duration, Duration)> {
        let headers = fields
            .iter()
            .map(|&(name, value)| Header {
                name: name.into(),
                value: value.into(),
            })
            .collect::<Vec<_>>();
        evaluate(
            &headers,
            &crate::CacheConfig::default(),
            Duration::from_secs(2),
            SystemTime::UNIX_EPOCH + Duration::from_secs(10),
            None,
        )
        .map(|f| (f.age, f.remaining))
    }

    #[test]
    fn stale_reuse_respects_revalidation_and_origin_limits() {
        let options = crate::CacheConfig {
            stale_if_error_secs: 15,
            stale_while_revalidate_secs: 30,
            ..Default::default()
        };
        let evaluate_control = |value: &str| {
            evaluate(
                &[Header {
                    name: "Cache-Control".into(),
                    value: value.into(),
                }],
                &options,
                Duration::ZERO,
                SystemTime::now(),
                None,
            )
            .unwrap()
        };
        for value in ["s-maxage=120", "must-revalidate", "proxy-revalidate"] {
            let policy = evaluate_control(value);
            assert!(policy.on_error.is_zero() && policy.refresh.is_zero());
        }
        let policy = evaluate_control("stale-if-error=5, stale-while-revalidate=60");
        assert_eq!(
            (policy.on_error.as_secs(), policy.refresh.as_secs()),
            (5, 30)
        );
    }

    #[test]
    fn shared_freshness_accounts_for_age_delay_and_local_limit() {
        let fields = [
            ("Cache-Control", "public, max-age=1"),
            ("cache-control", "S-MAXAGE=\"20\", must-revalidate"),
            ("Expires", "Thu, 01 Jan 1970 00:00:00 GMT"),
            ("Age", "3"),
            ("Vary", "Accept, Accept-Encoding"),
            ("vary", "accept-language"),
        ];
        assert_eq!(
            check(&fields),
            Some((Duration::from_secs(5), Duration::from_secs(15)))
        );
        assert_eq!(
            check(&[("Cache-Control", "max-age=3600")]).unwrap().1,
            Duration::from_secs(60)
        );
        let date = ("Date", "Thu, 01 Jan 1970 00:00:00 GMT");
        let expires = ("Expires", "Thu, 01 Jan 1970 00:00:12 GMT");
        assert_eq!(
            check(&[date, expires]),
            Some((Duration::from_secs(10), Duration::from_secs(2)))
        );
        assert_eq!(check(&[date, ("Cache-Control", "max-age=10")]), None);
    }

    #[test]
    fn sensitive_ambiguous_and_stale_responses_are_not_stored() {
        for field in [
            ("Set-Cookie", "a=b"),
            ("Content-Range", "bytes 0-1/2"),
            ("Authentication-Info", "secret"),
            ("Pragma", "no-cache"),
            ("Vary", "*"),
            ("Vary", "accept, X-Other"),
            ("Age", "+5"),
            ("Expires", "0"),
            ("Cache-Control", "Private=\"X-User\""),
            ("Cache-Control", "public, No-Store"),
            ("Cache-Control", "no-cache"),
            ("Cache-Control", "s-maxage=0"),
            ("Cache-Control", "max-age=4, max-age=60"),
            ("Cache-Control", "ext=\"x, s-maxage=100, y\""),
        ] {
            assert_eq!(check(&[field]), None, "{field:?}");
        }
        assert_eq!(check(&[("Age", "0"), ("age", "1")]), None);
    }
}
