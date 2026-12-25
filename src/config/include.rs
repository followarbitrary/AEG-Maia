//! Load one candidate configuration. The root of each input is relative to
//! the table containing its include, even inside an array element.

mod paths;
#[cfg(test)]
mod tests;

use super::{ConfigSource, LoadedConfig};
use ring::digest;
use std::io::Read;
use std::path::Path;
use toml_edit::{Array, DocumentMut, ImDocument, InlineTable, Item, Table, TableLike, Value};

const MAX_BYTES: u64 = 8 * 1024 * 1024;
const MAX_INCLUDES: usize = 1024;
const MAX_INCLUDE_DEPTH: usize = 32;
const MAX_DEPTH: usize = 64;

pub(super) fn load(path: &Path, sources: &mut Vec<ConfigSource>) -> Result<LoadedConfig, String> {
    // Resolve the release directory once. If the entry itself is a symlink,
    // relative references still use the directory containing the link.
    let entry = super::input_file_name(path, "configuration")?;
    let directory = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."))
        .canonicalize()
        .map_err(|e| format!("read configuration {}: {e}", path.display()))?;
    let mut loader = Loader {
        sources,
        active: Vec::new(),
        remaining: MAX_BYTES,
        fingerprint: digest::Context::new(&digest::SHA256),
    };
    let entry = directory.join(entry);
    let doc = loader.enter(&entry)?;
    // Preserve serde's line/column diagnostics and avoid rebuilding trees
    // for standalone files. A deep document still goes through depth checks.
    let config = if needs_expansion(doc.as_table(), 0) {
        let mut root = InlineTable::new();
        loader
            .table(doc.as_table(), &mut root, &directory, 0)
            .map_err(|e| format!("configuration {}: {e}", entry.display()))?;
        toml_edit::de::from_document(DocumentMut::from(root.into_table()))
    } else {
        toml_edit::de::from_document(doc)
    }
    .map_err(|e| format!("parse configuration {}: {e}", path.display()))?;
    Ok(LoadedConfig {
        config,
        directory,
        fingerprint: loader
            .fingerprint
            .finish()
            .as_ref()
            .try_into()
            .expect("SHA-256 length"),
    })
}

fn needs_expansion(table: &dyn TableLike, depth: usize) -> bool {
    fn nested(value: &Value, depth: usize) -> bool {
        match value {
            Value::Array(array) => depth > MAX_DEPTH || array.iter().any(|v| nested(v, depth + 1)),
            Value::InlineTable(table) => needs_expansion(table, depth),
            _ => false,
        }
    }
    depth > MAX_DEPTH
        || table.iter().any(|(key, item)| {
            key == "include"
                || match item {
                    Item::Value(value) => nested(value, depth + 1),
                    Item::Table(table) => needs_expansion(table, depth + 1),
                    Item::ArrayOfTables(items) => {
                        items.iter().any(|t| needs_expansion(t, depth + 2))
                    }
                    Item::None => false,
                }
        })
}

struct Loader<'a> {
    // Keep every identity for PID/log checks. Only the active chain is a
    // cycle: two distinct sites may deliberately share a route fragment.
    sources: &'a mut Vec<ConfigSource>,
    active: Vec<ConfigSource>,
    remaining: u64,
    fingerprint: digest::Context,
}

impl Loader<'_> {
    fn enter(&mut self, path: &Path) -> Result<ImDocument<String>, String> {
        // The entry file counts towards bytes, but not the include limits.
        if self.active.len() > MAX_INCLUDE_DEPTH {
            return Err(format!(
                "include depth exceeds {MAX_INCLUDE_DEPTH} at {}",
                path.display()
            ));
        }
        if self.sources.len() > MAX_INCLUDES {
            return Err(format!("more than {MAX_INCLUDES} included files"));
        }
        let read_error = |e| format!("read configuration {}: {e}", path.display());
        let (file, source) = ConfigSource::open(path).map_err(read_error)?;
        self.sources.push(source);
        if self.active.contains(&source) {
            return Err(format!("include cycle at {}", path.display()));
        }
        let mut text = String::new();
        let bytes = file
            .take(self.remaining + 1)
            .read_to_string(&mut text)
            .map_err(read_error)?;
        self.remaining = self
            .remaining
            .checked_sub(bytes as u64)
            .ok_or_else(|| format!("configuration exceeds 8 MiB at {}", path.display()))?;
        // Hash the bytes actually parsed, with explicit file boundaries. A
        // same-content replacement or touch must not trigger a new generation.
        self.fingerprint.update(&bytes.to_le_bytes());
        self.fingerprint.update(text.as_bytes());
        let doc = ImDocument::parse(text)
            .map_err(|e| format!("parse configuration {}: {e}", path.display()))?;
        self.active.push(source);
        Ok(doc)
    }

    fn include(
        &mut self,
        value: &Value,
        target: &mut InlineTable,
        dir: &Path,
        depth: usize,
    ) -> Result<(), String> {
        // Validate the entire list first, so an earlier missing file cannot
        // hide an invalid entry or cause needless I/O for an oversized list.
        let mut expand = |name: &str| {
            let paths = paths::resolve(dir, name, MAX_INCLUDES + 1 - self.sources.len())?;
            // Parent text already records the pattern. Include each expansion's
            // count and ordered names, independent of the physical release dir.
            self.fingerprint.update(&paths.len().to_le_bytes());
            for path in paths {
                let file = path
                    .file_name()
                    .expect("resolved file name")
                    .as_encoded_bytes();
                self.fingerprint.update(&file.len().to_le_bytes());
                self.fingerprint.update(file);
                let doc = self.enter(&path)?;
                let parent = path.parent().expect("resolved file has an absolute parent");
                self.table(doc.as_table(), target, parent, depth)
                    .map_err(|e| format!("configuration {}: {e}", path.display()))?;
                self.active.pop();
            }
            Ok(())
        };
        match value {
            Value::Array(list) if list.len() > MAX_INCLUDES => {
                Err(format!("more than {MAX_INCLUDES} included files"))
            }
            Value::Array(list) if !list.is_empty() => {
                let names = list
                    .iter()
                    .enumerate()
                    .map(|(index, item)| {
                        item.as_str()
                            .filter(|s| !s.trim().is_empty())
                            .ok_or_else(|| format!("include[{index}] requires a nonempty path"))
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                names.into_iter().try_for_each(expand)
            }
            Value::String(name) if !name.value().trim().is_empty() => expand(name.value()),
            _ => Err("include requires a nonempty path or an array of paths".into()),
        }
    }

    fn table(
        &mut self,
        input: &dyn TableLike,
        target: &mut InlineTable,
        dir: &Path,
        depth: usize,
    ) -> Result<(), String> {
        let mut entries = Vec::new();
        collect(input, &mut Vec::new(), depth, &mut entries)?;
        entries.sort_unstable_by_key(|entry| entry.offset);
        for entry in entries {
            let mut table = &mut *target;
            for &name in &entry.parents {
                table = subtable(table, name)?;
            }
            let level = depth + entry.parents.len();
            let key = entry.key;
            match entry.field {
                Field::Value(value) if key == "include" => {
                    self.include(value, table, dir, level)?
                }
                Field::EnsureTable => {
                    subtable(table, key)?;
                }
                Field::Element(element) => {
                    let items = array(table, key)?;
                    let mut item = InlineTable::new();
                    self.table(element, &mut item, dir, level + 2)?;
                    items.push_formatted(item.into());
                }
                Field::Value(Value::Array(values)) => {
                    self.append(values, array(table, key)?, dir, level + 1)?;
                }
                Field::Value(value) => {
                    if table.contains_key(key) {
                        return Err(conflict(key));
                    }
                    table.insert(key, value.clone());
                }
            }
        }
        Ok(())
    }

    fn append(
        &mut self,
        input: &Array,
        target: &mut Array,
        dir: &Path,
        depth: usize,
    ) -> Result<(), String> {
        check_depth(depth)?;
        for value in input.iter() {
            let expanded = match value {
                Value::InlineTable(table) => {
                    let mut item = InlineTable::new();
                    self.table(table, &mut item, dir, depth + 1)?;
                    item.into()
                }
                Value::Array(inner) => {
                    let mut items = Array::new();
                    self.append(inner, &mut items, dir, depth + 1)?;
                    items.into()
                }
                _ => value.clone(),
            };
            target.push_formatted(expanded);
        }
        Ok(())
    }
}

// TOML groups dotted keys by table and all [[items]] by array, even when
// an include occurs between two members. Replay assignments and individual
// array elements by their original byte offsets. Each element owns its own
// scope and is expanded separately, never merged into a neighbouring item.
struct Entry<'a> {
    offset: usize,
    parents: Vec<&'a str>,
    key: &'a str,
    field: Field<'a>,
}

enum Field<'a> {
    EnsureTable,
    Value(&'a Value),
    Element(&'a Table),
}

fn collect<'a>(
    table: &'a dyn TableLike,
    parents: &mut Vec<&'a str>,
    depth: usize,
    out: &mut Vec<Entry<'a>>,
) -> Result<(), String> {
    check_depth(depth)?;
    for (key, item) in table.iter() {
        let mut push = |span: Option<std::ops::Range<usize>>, field| {
            out.push(Entry {
                offset: span
                    .ok_or_else(|| format!("missing position for {key:?}"))?
                    .start,
                parents: parents.clone(),
                key,
                field,
            });
            Ok::<_, String>(())
        };
        if key == "include" {
            let value = item
                .as_value()
                .filter(|v| v.is_str() || v.is_array())
                .ok_or("include requires a path or an array of paths")?;
            push(item.span(), Field::Value(value))?;
        } else if let Some(sub) = item.as_table_like() {
            // A header can precede its first field by several other tables.
            // Record its position too. Implicit parents (e.g. dotted keys)
            // have no span and are created when their first child is applied.
            if item.span().is_some() {
                push(item.span(), Field::EnsureTable)?;
            }
            parents.push(key);
            collect(sub, parents, depth + 1, out)?;
            parents.pop();
        } else if let Item::ArrayOfTables(array) = item {
            for element in array.iter() {
                push(element.span(), Field::Element(element))?;
            }
        } else if let Item::Value(value) = item {
            push(item.span(), Field::Value(value))?;
        }
    }
    Ok(())
}

fn check_depth(depth: usize) -> Result<(), String> {
    if depth > MAX_DEPTH {
        return Err(format!("configuration depth exceeds {MAX_DEPTH}"));
    }
    Ok(())
}

fn conflict(key: &str) -> String {
    format!("configuration conflict at {key:?}: duplicate value or incompatible types")
}

fn subtable<'a>(table: &'a mut InlineTable, key: &str) -> Result<&'a mut InlineTable, String> {
    table
        .get_or_insert(key, InlineTable::new())
        .as_inline_table_mut()
        .ok_or_else(|| conflict(key))
}

fn array<'a>(table: &'a mut InlineTable, key: &str) -> Result<&'a mut Array, String> {
    table
        .get_or_insert(key, Array::new())
        .as_array_mut()
        .ok_or_else(|| conflict(key))
}
