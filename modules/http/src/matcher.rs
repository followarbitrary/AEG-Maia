//! Bounded route-expression validation and compilation.

use super::config::MatchType;
use regex::{Regex, RegexBuilder, RegexSet, RegexSetBuilder};
use std::borrow::Cow;

const MAX_PATH_BYTES: usize = 4096;
const REGEX_SIZE_LIMIT: usize = 256 * 1024;
const REGEX_SET_SIZE_LIMIT: usize = 1024 * 1024;

/// Canonicalize only the path used for route selection. The handler keeps the
/// original request target and access logging applies its own query policy.
pub(super) fn normalize_path(path: &str) -> Option<Cow<'_, str>> {
    if !path.starts_with('/')
        || path
            .bytes()
            .any(|byte| !byte.is_ascii_graphic() || matches!(byte, b'?' | b'#' | b'\\'))
    {
        return None;
    }
    let normalized = if path.contains('%') || path.contains("//") {
        let mut output = String::with_capacity(path.len());
        let mut bytes = path.bytes();
        while let Some(byte) = bytes.next() {
            match byte {
                b'/' if output.ends_with('/') => continue,
                b'%' => {
                    let high = char::from(bytes.next()?);
                    let low = char::from(bytes.next()?);
                    let decoded = (high.to_digit(16)? * 16 + low.to_digit(16)?) as u8;
                    match decoded {
                        // Reject ambiguous delimiters and nested percent escapes.
                        0..=31 | 127 | b'/' | b'\\' | b'?' | b'#' | b'%' => return None,
                        b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                            output.push(char::from(decoded));
                        }
                        _ => {
                            output.push('%');
                            output.push(high.to_ascii_uppercase());
                            output.push(low.to_ascii_uppercase());
                        }
                    }
                }
                _ => output.push(char::from(byte)),
            }
        }
        Cow::Owned(output)
    } else {
        Cow::Borrowed(path)
    };
    // Check after decoding so mixed literal and escaped dots cannot traverse.
    if normalized.contains('.')
        && normalized
            .split('/')
            .any(|segment| matches!(segment, "." | ".."))
    {
        return None;
    }
    Some(normalized)
}

/// Validate every route mode, returning a full-path matcher only for regex routes.
pub(crate) fn compile(match_type: MatchType, path: &str) -> Result<Option<Regex>, String> {
    compile_inner(match_type, path)
        .map_err(|error| format!("{match_type:?} route path {path:?}: {error}"))
}

fn compile_inner(match_type: MatchType, path: &str) -> Result<Option<Regex>, String> {
    if path.len() > MAX_PATH_BYTES {
        return Err(format!("must not exceed {MAX_PATH_BYTES} bytes"));
    }
    if match_type == MatchType::Regex {
        if path.is_empty()
            || !path.is_ascii()
            || path
                .bytes()
                .any(|byte| byte.is_ascii_whitespace() || byte.is_ascii_control())
        {
            return Err("regex must be nonempty ASCII without whitespace or controls".into());
        }
    } else if normalize_path(path).as_deref() != Some(path) {
        // Reject aliases at config validation so distinct route groups cannot
        // silently collapse onto the same key or become unreachable.
        return Err("expected a canonical ASCII origin path starting with /, without query, fragment, spaces, controls, duplicate slashes or dot segments".into());
    }
    if match_type != MatchType::Regex {
        return Ok(None);
    }
    // Validate independently so unmatched groups cannot consume the
    // wrapper and move an alternation outside the full-path anchors.
    build_regex(path)?;
    build_regex(&anchored(path)).map(Some)
}

fn anchored(expression: &str) -> String {
    format!(r"\A(?:{expression})\z")
}

fn build_regex(expression: &str) -> Result<Regex, String> {
    RegexBuilder::new(expression)
        .size_limit(REGEX_SIZE_LIMIT)
        .dfa_size_limit(REGEX_SIZE_LIMIT)
        .nest_limit(64)
        .build()
        .map_err(|error| format!("invalid or oversized regex: {error}"))
}

#[derive(Debug, Clone)]
pub(super) enum RegexGroups {
    Individual(Vec<Regex>),
    Set(RegexSet),
}

impl RegexGroups {
    /// Expressions have already passed individual route validation. Small lists
    /// avoid the allocation of a match set. A combined size-limit failure must
    /// never invalidate a configuration that fits the per-route limits.
    pub(super) fn new(patterns: &[&str]) -> Result<Self, String> {
        if patterns.len() >= 8 {
            let set = RegexSetBuilder::new(patterns.iter().map(|pattern| anchored(pattern)))
                .size_limit(REGEX_SET_SIZE_LIMIT)
                .dfa_size_limit(REGEX_SET_SIZE_LIMIT)
                .nest_limit(64)
                .build();
            if let Ok(set) = set {
                return Ok(Self::Set(set));
            }
        }
        patterns
            .iter()
            .map(|pattern| build_regex(&anchored(pattern)))
            .collect::<Result<_, _>>()
            .map(Self::Individual)
    }

    pub(super) fn first_match(&self, path: &str) -> Option<usize> {
        match self {
            Self::Individual(groups) => groups.iter().position(|pattern| pattern.is_match(path)),
            // SetMatches iterates in ascending pattern index (configuration order).
            Self::Set(set) => set.matches(path).iter().next(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn check(mode: MatchType, expression: &str, yes: &[&str], no: &[&str]) {
        let matcher = compile(mode, expression).unwrap().unwrap();
        for path in yes {
            assert!(
                matcher.is_match(path),
                "{expression:?} should match {path:?}"
            );
        }
        for path in no {
            assert!(
                !matcher.is_match(path),
                "{expression:?} should not match {path:?}"
            );
        }
    }

    #[test]
    fn exact_and_prefix_paths_keep_special_characters_literal() {
        for mode in [MatchType::Exact, MatchType::Prefix] {
            for path in [
                "/",
                "/:id/{id}/*/**",
                "/a.+(b)[c]$^|/",
                "/a%20b",
                "/:",
                "/{}",
                "/{id",
                "/id}",
                "/x{id}",
                "/foo*",
                "/**/a",
            ] {
                assert!(
                    compile(mode, path).unwrap().is_none(),
                    "{mode:?}: {path:?} must not compile a regex"
                );
            }
        }
    }

    #[test]
    fn literal_routes_require_a_canonical_path() {
        for mode in [MatchType::Exact, MatchType::Prefix] {
            for path in [
                "/a//b", "/%61", "/%2e", "/a/../b", "/a\\b", "/%2F", "/%ff", "/%",
            ] {
                assert!(compile(mode, path).is_err(), "{mode:?}: {path:?}");
            }
        }
        assert!(matches!(
            normalize_path("/plain/file.txt"),
            Some(Cow::Borrowed(_))
        ));
        for (raw, canonical) in [
            ("///", "/"),
            ("//%41pi//v%31///", "/Api/v1/"),
            ("/%2D%2e%5f%7E", "/-._~"),
            ("/.well-known/...", "/.well-known/..."),
            ("/%e9%9b%aa%20%3a", "/%E9%9B%AA%20%3A"),
        ] {
            assert_eq!(normalize_path(raw).as_deref(), Some(canonical));
            assert_eq!(normalize_path(canonical).as_deref(), Some(canonical));
            assert!(compile(MatchType::Exact, canonical).is_ok());
        }
    }

    #[test]
    fn regex_is_anchored_but_allows_question_and_hash_syntax() {
        check(
            MatchType::Regex,
            "/a|/b",
            &["/a", "/b"],
            &["/ab", "x/a", "/b/", "/a\n"],
        );
        check(
            MatchType::Regex,
            "/ab?(?:c|d)#?",
            &["/ac", "/abd#"],
            &["/ab", "x/ac", "/ac/x"],
        );
        check(
            MatchType::Regex,
            "(?m)^/a$",
            &["/a"],
            &["/a\n", "x\n/a", "/a\nx"],
        );
        for path in [
            "", "[", "(?=x)", r"/(a)\1", "/a b", "/a\n", "/é", "/a\u{7f}",
        ] {
            assert!(
                compile(MatchType::Regex, path).is_err(),
                "accepted {path:?}"
            );
        }
    }

    #[test]
    fn regex_cannot_escape_the_full_path_wrapper() {
        for path in ["/a)|(?:/b", "/a)|(?i:/b", "(?x)/a#"] {
            assert!(
                compile(MatchType::Regex, path).is_err(),
                "accepted {path:?}"
            );
        }
        check(
            MatchType::Regex,
            "/a|(?:/b)",
            &["/a", "/b"],
            &["/ax", "x/b", "x/a", "/bx"],
        );
    }

    #[test]
    fn common_unicode_regex_syntax_remains_available() {
        check(MatchType::Regex, r"/\d+", &["/123", "/٣"], &["/abc", "/1x"]);
        check(
            MatchType::Regex,
            "(?i)/hello",
            &["/hello", "/HELLO"],
            &["/hellos"],
        );
    }

    #[test]
    fn every_mode_checks_size_and_appropriate_path_syntax() {
        let max_path = format!("/{}", "a".repeat(MAX_PATH_BYTES - 1));
        for mode in [MatchType::Exact, MatchType::Prefix, MatchType::Regex] {
            assert!(compile(mode, &max_path).is_ok(), "{mode:?}");
            assert!(
                compile(mode, &(max_path.clone() + "a"))
                    .unwrap_err()
                    .contains("4096")
            );
        }
        for mode in [MatchType::Exact, MatchType::Prefix] {
            for path in [
                "",
                "relative",
                "http://a/",
                "/a?b",
                "/a#b",
                "/a b",
                "/a\t",
                "/a\u{7f}",
                "/é",
            ] {
                assert!(compile(mode, path).is_err(), "{mode:?}: {path:?}");
            }
        }
    }

    #[test]
    fn regex_resource_limits_reject_large_expansions_and_deep_nesting() {
        for path in [
            "a{1000000}".to_owned(),
            format!("{}a{}", "(".repeat(65), ")".repeat(65)),
        ] {
            assert!(
                compile(MatchType::Regex, &path).is_err(),
                "accepted {path:?}"
            );
        }
    }

    #[test]
    fn aggregate_regex_limit_falls_back_to_valid_individual_patterns() {
        let patterns = (0..40)
            .map(|i| format!("/{i}/a{{2000}}"))
            .collect::<Vec<_>>();
        let paths = patterns.iter().map(String::as_str).collect::<Vec<_>>();
        let groups = RegexGroups::new(&paths).unwrap();
        assert!(matches!(groups, RegexGroups::Individual(_)));
        assert_eq!(
            groups.first_match(&format!("/9/{}", "a".repeat(2000))),
            Some(9)
        );
    }
}
