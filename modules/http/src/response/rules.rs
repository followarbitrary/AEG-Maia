//! Route-local edits to the outgoing head. Cache admission and storage, range
//! selection and compression must all see the original representation.

use crate::config::response_limits;
use crate::types::{MAX_HEADERS, forbidden_response_header, is_token, valid_h2_h3_field};
use crate::{CompressionConfig, Header, ProxyBalance, RouteConfig};
use std::collections::BTreeSet;

#[derive(Debug)]
pub(crate) struct HeaderRules {
    suppress: Vec<String>,
    append: Vec<Header>,
    pub(super) omit_content_type: bool,
    pub(crate) omit_date: bool,
}

impl HeaderRules {
    pub(crate) fn compile(route: &RouteConfig) -> Result<Option<Self>, String> {
        let set = &route.response_set_headers;
        let add = &route.response_add_headers;
        let remove = &route.response_remove_headers;
        let count = set.len() + add.len() + remove.len();
        if count == 0 {
            return Ok(None);
        }
        if count > MAX_HEADERS {
            return Err(format!(
                "at most {MAX_HEADERS} response header rules are allowed"
            ));
        }
        let compress = route.compression.is_some_and(CompressionConfig::enabled);
        let (mut max_fields, max_bytes) = response_limits(compress);
        let mut names = BTreeSet::new();
        let mut suppress = Vec::with_capacity(set.len() + remove.len());
        let mut append = Vec::with_capacity(set.len() + add.len());
        for (name, value, replace) in set
            .iter()
            .map(|(k, v)| (k, Some(v), true))
            .chain(add.iter().map(|(k, v)| (k, Some(v), false)))
            .chain(remove.iter().map(|k| (k, None, true)))
        {
            let lower = name.to_ascii_lowercase();
            if !is_token(name)
                || name.len() > max_bytes
                || forbidden_response_header(name)
                || matches!(
                    lower.as_str(),
                    "x-request-id"
                        | "http2-settings"
                        | "proxy-authenticate"
                        | "proxy-authentication-info"
                        | "proxy-authorization"
                )
                || crate::websocket::handshake::websocket_field(name)
                || (route.static_root.is_some()
                    && matches!(
                        lower.as_str(),
                        "accept-ranges" | "content-range" | "etag" | "last-modified"
                    ))
                || (compress
                    && match lower.as_str() {
                        "content-encoding" => true,
                        "vary" => replace,
                        "etag" | "accept-ranges" | "content-md5" | "digest" | "content-digest"
                        | "repr-digest" => value.is_some(),
                        _ => false,
                    })
            {
                return Err(format!("invalid or reserved response header {name:?}"));
            }
            if !replace && matches!(lower.as_str(), "date" | "age" | "content-type") {
                return Err(format!(
                    "use response_set_headers for single-valued response header {name:?}"
                ));
            }
            if !names.insert(lower) {
                return Err(format!("duplicate response header rule for {name:?}"));
            }
            if let Some(value) = value {
                if !valid_h2_h3_field(name, value) || value.bytes().any(|b| b.is_ascii_control()) {
                    return Err(format!("invalid value for response header {name:?}"));
                }
                append.push(Header {
                    name: name.clone(),
                    value: value.clone(),
                });
            }
            if replace {
                suppress.push(name.clone());
            }
        }
        let rules = Self {
            suppress,
            append,
            omit_content_type: remove
                .iter()
                .any(|n| n.eq_ignore_ascii_case("content-type")),
            omit_date: remove.iter().any(|n| n.eq_ignore_ascii_case("date")),
        };

        // Count only surviving configured fields. A set may replace a field
        // on a route already at its limit, whereas an add costs another slot.
        let (fields, bytes) = rules.output_size(route.headers.iter());
        // HTTP/1.1 needs six slots for a 426 or a 101 with a subprotocol,
        // unless a rule already supplies or suppresses Date.
        if route.websocket && !names.contains("date") {
            max_fields -= 1;
        }
        if fields > max_fields || bytes > max_bytes {
            return Err(format!(
                "configured response headers must not exceed {max_fields} fields or {max_bytes} serialized bytes"
            ));
        }
        if route.static_root.is_some() {
            // The default MIME and nosniff fields may be replaced, but
            // appending another value still needs a separate slot.
            let overrides = ["content-type", "x-content-type-options"]
                .iter()
                .filter(|name| {
                    set.keys()
                        .chain(route.headers.keys())
                        .any(|n| n.eq_ignore_ascii_case(name))
                })
                .count();
            // A 416 omits the configured file fields and nosniff. Instead
            // it needs four range/validator fields, no-store and possibly Vary.
            let error_limit = response_limits(false).0 - 5 - usize::from(compress)
                + usize::from(names.contains("date"))
                + usize::from(names.contains("content-type"))
                + usize::from(rules.suppresses("cache-control"));
            if fields > max_fields - 5 + overrides || rules.append.len() > error_limit {
                return Err("configured response headers exceed static_root field budget".into());
            }
        }
        Ok(Some(rules))
    }

    fn suppresses(&self, name: &str) -> bool {
        self.suppress.iter().any(|n| n.eq_ignore_ascii_case(name))
    }

    // Optional transformations must fit both before and after route edits.
    pub(crate) fn fits(rules: Option<&Self>, headers: &[Header], compress: bool) -> bool {
        let (fields, bytes) = response_limits(compress);
        if headers.len() > fields
            || headers
                .iter()
                .map(|h| h.name.len() + h.value.len() + 4)
                .sum::<usize>()
                > bytes
        {
            return false;
        }
        rules.is_none_or(|rules| {
            let (count, size) = rules.output_size(headers.iter().map(|h| (&h.name, &h.value)));
            count <= fields && size <= bytes
        })
    }

    pub(crate) fn output_size<'a>(
        &'a self,
        fields: impl Iterator<Item = (&'a String, &'a String)>,
    ) -> (usize, usize) {
        fields
            .filter(|(n, _)| !self.suppresses(n))
            .chain(self.append.iter().map(|h| (&h.name, &h.value)))
            .fold((0, 0), |(count, bytes), (name, value)| {
                (count + 1, bytes + name.len() + value.len() + 4)
            })
    }

    pub(crate) fn apply(&self, headers: &mut Vec<Header>) {
        if !self.suppress.is_empty() {
            headers.retain(|h| !self.suppresses(&h.name));
        }
        headers.extend_from_slice(&self.append);
    }
}

impl RouteConfig {
    // A sticky binding and its private, no-store directive must travel
    // together. Other application cookies can still be appended.
    pub(crate) fn validate_sticky_response_headers(
        &self,
        cookie: Option<&str>,
    ) -> Result<(), String> {
        let cookie = cookie.unwrap_or(ProxyBalance::DEFAULT_STICKY_COOKIE);
        if self
            .response_set_headers
            .keys()
            .chain(&self.response_remove_headers)
            .any(|name| {
                name.eq_ignore_ascii_case("set-cookie")
                    || name.eq_ignore_ascii_case("cache-control")
            })
            || self.response_add_headers.iter().any(|(name, value)| {
                name.eq_ignore_ascii_case("set-cookie")
                    && value
                        .split_once('=')
                        .is_some_and(|(key, _)| key.trim() == cookie)
            })
        {
            return Err(format!(
                "response header rule conflicts with sticky cookie {cookie:?} or its Cache-Control"
            ));
        }
        Ok(())
    }
}
