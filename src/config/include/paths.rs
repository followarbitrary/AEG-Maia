//! Resolve input directories before discovery. Do not follow the final
//! symlink: nested paths are relative to the directory containing that link.

use super::MAX_INCLUDES;
use std::path::{Component, Path, PathBuf};

pub(super) fn resolve(dir: &Path, name: &str, remaining: usize) -> Result<Vec<PathBuf>, String> {
    let input = Path::new(name);
    let pattern = crate::config::input_file_name(input, "include")?
        .to_str()
        .expect("path came from TOML");
    let parent = input.parent().expect("input has a file name");
    for component in parent.components() {
        if let Component::Normal(part) = component {
            if part.to_str().is_some_and(|s| s.contains(['*', '?'])) {
                return Err(format!(
                    "include wildcards are allowed only in the file name: {name:?}"
                ));
            }
        }
    }

    // The caller already resolved dir. Anchor subdirectories as well, so
    // rotating a directory symlink cannot mix glob results or their children.
    let directory = if parent.as_os_str().is_empty() {
        dir.to_owned()
    } else {
        dir.join(parent)
            .canonicalize()
            .map_err(|e| format!("resolve include {name:?}: {e}"))?
    };
    if !pattern.contains(['*', '?']) {
        return Ok(vec![directory.join(pattern)]);
    }
    let error = |e| format!("read include pattern {name:?}: {e}");
    let mut files = Vec::new();
    for entry in std::fs::read_dir(directory).map_err(error)? {
        let entry = entry.map_err(error)?;
        let filename = entry.file_name();
        // The lossy spelling is only used for matching. Never open a
        // replacement path or accept an incomplete set of matching files.
        if !matches_name(pattern, &filename.to_string_lossy()) {
            continue;
        }
        if filename.to_str().is_none() {
            return Err(format!(
                "include pattern {name:?} matched a non-UTF-8 file name: {filename:?}"
            ));
        }
        if files.len() == remaining {
            return Err(format!("more than {MAX_INCLUDES} included files"));
        }
        files.push(entry.path());
    }
    if files.is_empty() {
        return Err(format!("include pattern {name:?} has no matches"));
    }
    files.sort_unstable();
    Ok(files)
}

// Only the file name is a pattern. Advance the last '*' by one Unicode
// character on a mismatch; no recursive backtracking or directory walks.
fn matches_name(mut pattern: &str, mut name: &str) -> bool {
    let mut star = None;
    while let Some(c) = name.chars().next() {
        match pattern.chars().next() {
            Some('*') => {
                pattern = &pattern[1..];
                star = Some((pattern, name));
            }
            Some(p) if p == '?' || p == c => {
                pattern = &pattern[p.len_utf8()..];
                name = &name[c.len_utf8()..];
            }
            _ => {
                let Some((rest, start)) = star else {
                    return false;
                };
                name = &start[start.chars().next().unwrap().len_utf8()..];
                pattern = rest;
                star = Some((rest, name));
            }
        }
    }
    pattern.trim_start_matches('*').is_empty()
}
