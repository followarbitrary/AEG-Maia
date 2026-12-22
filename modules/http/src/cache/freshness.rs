//! Shared responses must be fresh on every hit. There is no stale fallback.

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
                } else if !name.eq_ignore_ascii_case("stale-while-revalidate")
                    && !name.eq_ignore_ascii_case("stale-if-error")
                {
                    return None;
                }
            } else if ![
                "public",
                "immutable",
                "no-transform",
                "must-revalidate",
                "proxy-revalidate",
            ]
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

/// Initial Age and time left to serve, measured at receipt of the response head.
pub(super) fn evaluate(
    headers: &[Header],
    ttl: Duration,
    delay: Duration,
    wall: SystemTime,
) -> Option<(Duration, Duration)> {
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
    let initial = apparent.max(age.unwrap_or_default().checked_add(delay)?);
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
    (!remaining.is_zero()).then_some((initial, remaining))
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
            Duration::from_secs(60),
            Duration::from_secs(2),
            SystemTime::UNIX_EPOCH + Duration::from_secs(10),
        )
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
