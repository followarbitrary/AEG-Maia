//! Select the representation and byte interval before reading any file data.
use super::{Header, HttpContext};
use crate::compression::Coding;
use std::fmt::Write as _;
use std::ops::Range;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

#[derive(Clone, Copy, Default)]
pub(super) struct FileInfo {
    pub length: u64,
    pub modified: u64,
    // Compare siblings at filesystem precision. Last-Modified is rounded
    // to seconds and clamped to the response date.
    pub mtime: (i64, i64),
    pub tag: u128,
}

impl FileInfo {
    // Use the same handle query as the length and link checks. Include the
    // file identity and subsecond timestamps so an atomic replacement that
    // preserves size and Last-Modified still changes the opaque validator.
    pub(super) fn new(length: u64, seconds: i64, nanos: i64, identity: &[u64]) -> Self {
        let mut hash = ring::digest::Context::new(&ring::digest::SHA256);
        hash.update(&length.to_be_bytes());
        hash.update(&seconds.to_be_bytes());
        for word in identity {
            hash.update(&word.to_be_bytes());
        }
        let tag = u128::from_be_bytes(hash.finish().as_ref()[..16].try_into().unwrap());
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        Self {
            length,
            modified: (seconds.max(0) as u64).min(now),
            mtime: (seconds, nanos),
            tag,
        }
    }

    fn write_tag(&self, output: &mut String) {
        write!(output, "\"{:032x}\"", self.tag).unwrap();
    }

    pub(super) fn write_validators(&self, tag: &mut String, modified: &mut String) {
        self.write_tag(tag);
        let time = UNIX_EPOCH + Duration::from_secs(self.modified);
        write!(modified, "{}", httpdate::HttpDate::from(time)).unwrap();
    }

    #[cfg(unix)]
    pub(super) fn from_meta(meta: &std::fs::Metadata) -> Self {
        use std::os::unix::fs::MetadataExt;
        Self::new(
            meta.len(),
            meta.mtime(),
            meta.mtime_nsec(),
            &[
                meta.dev(),
                meta.ino(),
                meta.mtime_nsec() as u64,
                meta.ctime() as u64,
                meta.ctime_nsec() as u64,
            ],
        )
    }
}

#[derive(Clone, Copy)]
pub(super) enum Encoding {
    Identity,
    Precompressed(Coding),
    Dynamic(Coding),
}

impl Encoding {
    // A dynamic coding shares a weak validator with its source. Use the
    // same opaque tag for comparisons and response fields.
    pub(super) fn tag_buffer(self) -> String {
        if matches!(self, Self::Dynamic(_)) {
            let mut tag = String::with_capacity(36);
            tag.push_str("W/");
            tag
        } else {
            String::with_capacity(34)
        }
    }
}

pub(super) struct Selection {
    pub status: u16,
    pub bytes: Range<u64>,
    pub info: FileInfo,
    pub mime: &'static str,
    pub encoding: Encoding,
}

impl Selection {
    pub fn full(info: FileInfo, mime: &'static str) -> Self {
        Self {
            status: 200,
            bytes: 0..info.length,
            info,
            mime,
            encoding: Encoding::Identity,
        }
    }

    pub fn length(&self) -> u64 {
        self.bytes.end - self.bytes.start
    }

    pub fn content_range(&self) -> Option<String> {
        let total = self.info.length;
        match self.status {
            206 => Some(format!(
                "bytes {}-{}/{total}",
                self.bytes.start,
                self.bytes.end - 1
            )),
            416 => Some(format!("bytes */{total}")),
            _ => None,
        }
    }
}

// Only retain fields used after lookup. Ordinary GETs allocate nothing here.
#[derive(Default)]
pub(super) struct Conditions(Vec<Header>);

impl Conditions {
    pub fn capture(ctx: &HttpContext) -> Self {
        Self(
            ctx.headers
                .iter()
                .filter(|h| {
                    let name = &h.name;
                    name.eq_ignore_ascii_case("if-match")
                        || name.eq_ignore_ascii_case("if-none-match")
                        || name.eq_ignore_ascii_case("if-modified-since")
                        || name.eq_ignore_ascii_case("if-unmodified-since")
                        || (ctx.method == "GET"
                            && (name.eq_ignore_ascii_case("range")
                                || name.eq_ignore_ascii_case("if-range")))
                })
                .cloned()
                .collect(),
        )
    }

    pub fn buffered_bytes(&self) -> usize {
        self.0.capacity() * size_of::<Header>()
            + self
                .0
                .iter()
                .map(|h| h.name.capacity() + h.value.capacity())
                .sum::<usize>()
    }

    fn values<'a>(&'a self, name: &'static str) -> impl Iterator<Item = &'a str> {
        self.0
            .iter()
            .filter(move |h| h.name.eq_ignore_ascii_case(name))
            .map(|h| h.value.trim_matches([' ', '\t']))
    }

    fn single(&self, name: &'static str) -> Result<Option<&str>, ()> {
        let mut values = self.values(name);
        let first = values.next();
        if values.next().is_some() {
            Err(())
        } else {
            Ok(first)
        }
    }

    fn date(&self, name: &'static str) -> Option<u64> {
        parse_date(self.single(name).ok()??)
    }

    fn tags(&self, name: &'static str, tag: &str, weak: bool) -> Option<bool> {
        let mut values = self.values(name).peekable();
        values.peek()?;
        Some(values.any(|value| tag_matches(value, tag, weak)))
    }

    pub fn has_range(&self) -> bool {
        self.values("range").next().is_some()
    }

    pub fn select(&self, info: FileInfo, mime: &'static str, encoding: Encoding) -> Selection {
        let mut selected = Selection::full(info, mime);
        selected.encoding = encoding;
        if self.0.is_empty() {
            return selected;
        }
        let mut tag = encoding.tag_buffer();
        info.write_tag(&mut tag);
        // RFC 9110 §13.2.2: entity tags take precedence over dates, and all
        // preconditions take precedence over If-Range and Range.
        if !self.tags("if-match", &tag, false).unwrap_or_else(|| {
            self.date("if-unmodified-since")
                .is_none_or(|date| info.modified <= date)
        }) {
            selected.status = 412;
            selected.bytes = 0..0;
        } else if self.tags("if-none-match", &tag, true).unwrap_or_else(|| {
            self.date("if-modified-since")
                .is_some_and(|date| info.modified <= date)
        }) {
            selected.status = 304;
            selected.bytes = 0..0;
        } else if let Ok(Some(range)) = self.single("range") {
            let resume = match self.single("if-range") {
                Ok(None) => true,
                // A replacement can preserve mtime, even to the nanosecond.
                // Last-Modified is not a strong validator for resuming a file.
                Ok(Some(value)) => value == tag,
                Err(()) => false,
            };
            if resume {
                if let Some(bytes) = byte_range(range, info.length) {
                    selected.status = if bytes.is_empty() { 416 } else { 206 };
                    selected.bytes = bytes;
                }
            }
        }
        selected
    }
}

fn parse_date(value: &str) -> Option<u64> {
    httpdate::parse_http_date(value)
        .ok()?
        .duration_since(UNIX_EPOCH)
        .ok()
        .map(|d| d.as_secs())
}

// A comma inside an opaque tag is data, not a separator.
fn tag_matches(mut value: &str, tag: &str, weak: bool) -> bool {
    if value == "*" {
        return true;
    }
    let tag = if weak {
        tag.strip_prefix("W/").unwrap_or(tag)
    } else {
        tag
    };
    let mut matched = false;
    while !value.is_empty() {
        value = value.trim_start_matches([' ', '\t', ',']);
        if value.is_empty() {
            break;
        }
        let strong = !value.starts_with("W/");
        let quoted = value.strip_prefix("W/").unwrap_or(value);
        let Some(end) = quoted.strip_prefix('"').and_then(|s| s.find('"')) else {
            return false;
        };
        let (candidate, rest) = quoted.split_at(end + 2);
        matched |= (strong || weak) && candidate == tag;
        value = rest.trim_start_matches([' ', '\t']);
        if !value.is_empty() && !value.starts_with(',') {
            return false;
        }
    }
    matched
}

// None means ignore a malformed, unsupported or multipart Range. An empty
// interval means a well-formed request cannot select any bytes (416).
fn byte_range(value: &str, length: u64) -> Option<Range<u64>> {
    let (unit, spec) = value.split_once('=')?;
    if !unit.eq_ignore_ascii_case("bytes") {
        return None;
    }
    let (first, last) = spec.split_once('-')?;
    if first.is_empty() {
        let suffix = decimal(last)?;
        return Some(length.saturating_sub(suffix)..length);
    }
    let start = decimal(first)?;
    let end = if last.is_empty() {
        length
    } else {
        let last = decimal(last)?;
        if last < start {
            return None;
        }
        last.saturating_add(1).min(length)
    };
    Some(start.min(length)..end)
}

// Decimal positions are unbounded on the wire. A number larger than u64
// is beyond any file offset, but all remaining characters must still be digits.
fn decimal(value: &str) -> Option<u64> {
    if value.is_empty() {
        return None;
    }
    value.bytes().try_fold(0u64, |n, b| {
        b.is_ascii_digit()
            .then(|| n.saturating_mul(10).saturating_add(u64::from(b - b'0')))
    })
}
