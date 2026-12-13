//! Bounded route-expression validation and compilation.

use super::config::MatchType;
use regex::{Regex, RegexBuilder};

const MAX_PATH_BYTES: usize = 4096;
const REGEX_SIZE_LIMIT: usize = 256 * 1024;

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
    } else if !path.starts_with('/')
        || !path.is_ascii()
        || path
            .bytes()
            .any(|byte| byte.is_ascii_control() || byte == b' ' || byte == b'?' || byte == b'#')
    {
        return Err("path must be an ASCII origin path starting with / without query, fragment, spaces or controls".into());
    }
    let expression = match match_type {
        MatchType::Exact | MatchType::Prefix => return Ok(None),
        MatchType::Regex => {
            // Validate independently so unmatched groups cannot consume the
            // wrapper and move an alternation outside the full-path anchors.
            build_regex(path)?;
            path.to_owned()
        }
    };
    build_regex(&format!(r"\A(?:{expression})\z")).map(Some)
}

fn build_regex(expression: &str) -> Result<Regex, String> {
    RegexBuilder::new(expression)
        .size_limit(REGEX_SIZE_LIMIT)
        .dfa_size_limit(REGEX_SIZE_LIMIT)
        .nest_limit(64)
        .build()
        .map_err(|error| format!("invalid or oversized regex: {error}"))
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
                "/a//b",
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
}
