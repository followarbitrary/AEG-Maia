//! Synchronous, process-private logging for a single-threaded, directly-forked master.
//!
//! Configuration and opened files are immutable and shared only by `Arc`; there are
//! no logger threads, global logger, or Rust locks. Each record (including its final
//! LF) is at most 4096 UTF-8 bytes. Literal controls (including tabs and newlines)
//! are forbidden in templates; dynamic controls and backslashes are escaped. Width
//! counts Unicode scalar values, not terminal columns, and is a minimum, not a cap.
//! Files use append/create, never create parent directories, and must be regular
//! files. Linux opens nonblocking so even a symlink to a FIFO cannot block `open`.
//! One write per sink, with EINTR-only retries, minimizes local O_APPEND record
//! interleaving; no cross-file ordering or fsync durability is promised.

use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
#[cfg(target_os = "linux")]
use std::fmt::Write as _;
use std::fs::{File, OpenOptions};
use std::io::{self, Write};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

#[cfg(target_os = "linux")]
use std::os::fd::{AsRawFd, RawFd};

const MAX_RECORD_BYTES: usize = 4096;
const MAX_TEXT_BYTES: usize = MAX_RECORD_BYTES - 1;
const DEFAULT_FORMAT: &str = "{timestamp} [{level:<5}] [{target}] {message}";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Level {
    Trace,
    Debug,
    Info,
    Warn,
    Error,
}

impl Level {
    fn index(self) -> usize {
        match self {
            Self::Trace => 0,
            Self::Debug => 1,
            Self::Info => 2,
            Self::Warn => 3,
            Self::Error => 4,
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Trace => "TRACE",
            Self::Debug => "DEBUG",
            Self::Info => "INFO",
            Self::Warn => "WARN",
            Self::Error => "ERROR",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LogConfig {
    pub format: String,
    pub outputs: LogOutputs,
}

impl Default for LogConfig {
    fn default() -> Self {
        Self {
            format: DEFAULT_FORMAT.into(),
            outputs: LogOutputs::default(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LogOutputs {
    pub trace: Vec<String>,
    pub debug: Vec<String>,
    pub info: Vec<String>,
    pub warn: Vec<String>,
    pub error: Vec<String>,
}

impl Default for LogOutputs {
    fn default() -> Self {
        Self {
            trace: vec!["null".into()],
            debug: vec!["null".into()],
            info: vec!["console".into()],
            warn: vec!["console".into()],
            error: vec!["console".into()],
        }
    }
}

impl LogOutputs {
    fn levels(&self) -> [&[String]; 5] {
        [
            &self.trace,
            &self.debug,
            &self.info,
            &self.warn,
            &self.error,
        ]
    }
}

impl LogConfig {
    /// Purely static validation: no file lookup, creation, or opening occurs here.
    /// Null aliases are equivalent; a null sink cannot be mixed with any other
    /// output. Duplicate output strings (including equivalent null aliases) fail.
    pub fn validate(&self) -> Result<(), String> {
        parse_template(&self.format)?;
        for (index, outputs) in self.outputs.levels().iter().enumerate() {
            let mut seen = BTreeSet::new();
            for output in *outputs {
                let sink = Output::parse(output)?;
                let key = match sink {
                    Output::Null => "null",
                    _ => output.as_str(),
                };
                if !seen.insert(key) {
                    return Err(format!("duplicate log output {output:?} for level {index}"));
                }
                if matches!(sink, Output::Null) && outputs.len() != 1 {
                    return Err("null log output cannot be mixed with other outputs".into());
                }
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
enum Output<'a> {
    Console,
    Null,
    File(&'a str),
}

impl<'a> Output<'a> {
    fn parse(value: &'a str) -> Result<Self, String> {
        if value.contains('\0') {
            return Err("log output contains NUL".into());
        }
        match value {
            "console" => Ok(Self::Console),
            "null" | "/dev/null" | "dev/null" => Ok(Self::Null),
            _ => match value.strip_prefix("file:") {
                Some("") => Err("log file path cannot be empty".into()),
                Some(path) => Ok(Self::File(path)),
                None => Err(format!("invalid log output {value:?}")),
            },
        }
    }
}

#[derive(Debug, Clone, Copy)]
enum Field {
    Timestamp,
    UnixMs,
    Level,
    Pid,
    Role,
    Generation,
    Slot,
    Target,
    Message,
}

impl Field {
    fn parse(value: &str) -> Result<Self, String> {
        match value {
            "timestamp" => Ok(Self::Timestamp),
            "unix_ms" => Ok(Self::UnixMs),
            "level" => Ok(Self::Level),
            "pid" => Ok(Self::Pid),
            "role" => Ok(Self::Role),
            "generation" => Ok(Self::Generation),
            "slot" => Ok(Self::Slot),
            "target" => Ok(Self::Target),
            "message" => Ok(Self::Message),
            _ => Err(format!("unknown log format field {value:?}")),
        }
    }
}

#[derive(Debug, Clone, Copy)]
enum Alignment {
    Left,
    Right,
    Center,
}

#[derive(Debug)]
enum Part {
    Literal(String),
    Field(Field, Option<(Alignment, usize)>),
}

fn is_control(ch: char) -> bool {
    ch.is_control() || matches!(ch, '\u{2028}' | '\u{2029}')
}

fn parse_template(template: &str) -> Result<Vec<Part>, String> {
    if template.len() > MAX_RECORD_BYTES {
        return Err("log format exceeds 4096 bytes".into());
    }
    if template.chars().any(is_control) {
        return Err("log format cannot contain literal controls, tabs, or newlines".into());
    }
    let mut parts = Vec::new();
    let mut literal = String::new();
    let mut chars = template.chars().peekable();
    while let Some(ch) = chars.next() {
        match ch {
            '{' if chars.peek() == Some(&'{') => {
                chars.next();
                literal.push('{');
            }
            '}' if chars.peek() == Some(&'}') => {
                chars.next();
                literal.push('}');
            }
            '{' => {
                if !literal.is_empty() {
                    parts.push(Part::Literal(std::mem::take(&mut literal)));
                }
                let mut spec = String::new();
                loop {
                    match chars.next() {
                        Some('}') => break,
                        Some('{') => return Err("nested brace in log format field".into()),
                        Some(ch) => spec.push(ch),
                        None => return Err("unclosed log format field".into()),
                    }
                }
                let (name, alignment) = match spec.split_once(':') {
                    None => (spec.as_str(), None),
                    Some((name, width)) => {
                        let mut chars = width.chars();
                        let alignment = match chars.next() {
                            Some('<') => Alignment::Left,
                            Some('>') => Alignment::Right,
                            Some('^') => Alignment::Center,
                            _ => return Err("log alignment must be :<N, :>N, or :^N".into()),
                        };
                        let digits = chars.as_str();
                        if digits.is_empty() || !digits.bytes().all(|ch| ch.is_ascii_digit()) {
                            return Err("log field width must be an integer from 1 to 128".into());
                        }
                        let width = digits
                            .parse::<usize>()
                            .ok()
                            .filter(|n| (1..=128).contains(n))
                            .ok_or("log field width must be from 1 to 128")?;
                        (name, Some((alignment, width)))
                    }
                };
                parts.push(Part::Field(Field::parse(name)?, alignment));
            }
            '}' => return Err("unmatched closing brace in log format".into()),
            ch => literal.push(ch),
        }
    }
    if !literal.is_empty() {
        parts.push(Part::Literal(literal));
    }
    Ok(parts)
}

#[derive(Debug)]
enum Sink {
    Console,
    File(Arc<File>),
}

impl Sink {
    fn write(&self, record: &[u8]) -> io::Result<()> {
        match self {
            Self::Console => write_record(record, console_write),
            Self::File(file) => write_record(record, |bytes| (&**file).write(bytes)),
        }
    }
}

#[derive(Debug)]
struct Inner {
    parts: Vec<Part>,
    routes: [Vec<Sink>; 5],
}

#[derive(Debug)]
struct Context {
    role: String,
    generation: Option<u64>,
    slot: Option<usize>,
}

/// Cloneable, immutable logging handle. `open` calls have independent descriptors;
/// clones and contexts share the same descriptors, without introducing locks.
#[derive(Debug, Clone)]
pub struct Logger {
    inner: Arc<Inner>,
    context: Arc<Context>,
}

impl Default for Logger {
    fn default() -> Self {
        // The built-in configuration opens no files and is statically valid.
        Self::open(&LogConfig::default()).expect("valid built-in log configuration")
    }
}

impl Logger {
    pub fn open(config: &LogConfig) -> io::Result<Self> {
        config.validate().map_err(invalid_input)?;
        let parts = parse_template(&config.format).map_err(invalid_input)?;
        let mut files = BTreeMap::<String, Arc<File>>::new();
        let mut routes: [Vec<Sink>; 5] = std::array::from_fn(|_| Vec::new());
        for (index, outputs) in config.outputs.levels().iter().enumerate() {
            for output in *outputs {
                match Output::parse(output).map_err(invalid_input)? {
                    Output::Console => routes[index].push(Sink::Console),
                    Output::Null => {}
                    Output::File(path) => {
                        let file = if let Some(file) = files.get(path) {
                            Arc::clone(file)
                        } else {
                            let mut options = OpenOptions::new();
                            options.append(true).create(true);
                            #[cfg(unix)]
                            {
                                use std::os::unix::fs::OpenOptionsExt;
                                options.custom_flags(libc::O_NONBLOCK | libc::O_CLOEXEC);
                            }
                            let file = options.open(path)?;
                            if !file.metadata()?.is_file() {
                                return Err(invalid_input(format!(
                                    "log output is not a regular file: {path}"
                                )));
                            }
                            let file = Arc::new(file);
                            files.insert(path.into(), Arc::clone(&file));
                            file
                        };
                        routes[index].push(Sink::File(file));
                    }
                }
            }
        }
        Ok(Self {
            inner: Arc::new(Inner { parts, routes }),
            context: Arc::new(Context {
                role: "unknown".into(),
                generation: None,
                slot: None,
            }),
        })
    }

    pub fn with_context(&self, role: &str, generation: Option<u64>, slot: Option<usize>) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
            context: Arc::new(Context {
                role: escape_display(role).unwrap_or_default(),
                generation,
                slot,
            }),
        }
    }

    /// Exact-level routing only: empty arrays and null aliases are disabled.
    pub fn enabled(&self, level: Level) -> bool {
        !self.inner.routes[level.index()].is_empty()
    }

    pub fn log(&self, level: Level, target: &str, message: impl fmt::Display) -> io::Result<()> {
        let sinks = &self.inner.routes[level.index()];
        if sinks.is_empty() {
            return Ok(());
        }
        // In particular, never cache the master pid in an inherited logger.
        let record = self.render(
            level,
            target,
            message,
            unix_millis(SystemTime::now()),
            std::process::id(),
        )?;
        let mut first_error = None;
        for sink in sinks {
            if let Err(error) = sink.write(record.as_bytes()) {
                if first_error.is_none() {
                    first_error = Some(error);
                }
            }
        }
        match first_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    pub fn trace(&self, target: &str, message: impl fmt::Display) -> io::Result<()> {
        self.log(Level::Trace, target, message)
    }

    pub fn debug(&self, target: &str, message: impl fmt::Display) -> io::Result<()> {
        self.log(Level::Debug, target, message)
    }

    pub fn info(&self, target: &str, message: impl fmt::Display) -> io::Result<()> {
        self.log(Level::Info, target, message)
    }

    pub fn warn(&self, target: &str, message: impl fmt::Display) -> io::Result<()> {
        self.log(Level::Warn, target, message)
    }

    pub fn error(&self, target: &str, message: impl fmt::Display) -> io::Result<()> {
        self.log(Level::Error, target, message)
    }

    /// Core-only best effort: a failed sink must not take down a worker. The
    /// emergency goes straight to stderr once, never recursively through a logger.
    #[cfg(target_os = "linux")]
    pub(crate) fn report(&self, level: Level, target: &str, message: impl fmt::Display) {
        if let Err(error) = self.log(level, target, message) {
            let mut emergency = BoundedText::new();
            let _ = write!(
                &mut emergency,
                "maia logging emergency: {} [{}] ",
                level.name(),
                std::process::id()
            );
            if let Ok(text) = escape_display(format_args!("{target}: {error}")) {
                emergency.push(&text);
            }
            emergency.text.push('\n');
            let _ = write_record(emergency.text.as_bytes(), console_write);
        }
    }

    /// Unique owned descriptors, for child-side closure of other generations
    /// after direct fork. Callers must never close descriptors retained by this
    /// child's active logger, or reuse an inherited logger after closing its fds.
    #[cfg(target_os = "linux")]
    pub(crate) fn file_fds(&self) -> Vec<RawFd> {
        self.inner
            .routes
            .iter()
            .flatten()
            .filter_map(|sink| match sink {
                Sink::File(file) => Some(file.as_raw_fd()),
                Sink::Console => None,
            })
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect()
    }

    fn render(
        &self,
        level: Level,
        target: &str,
        message: impl fmt::Display,
        unix_ms: i128,
        pid: u32,
    ) -> io::Result<String> {
        let message = escape_display(message)?;
        let target = escape_display(target)?;
        let timestamp = utc_timestamp(unix_ms);
        let unix_ms = unix_ms.to_string();
        let pid = pid.to_string();
        let generation = self
            .context
            .generation
            .map(|v| v.to_string())
            .unwrap_or_else(|| "-".into());
        let slot = self
            .context
            .slot
            .map(|v| v.to_string())
            .unwrap_or_else(|| "-".into());
        let mut record = BoundedText::new();
        for part in &self.inner.parts {
            match part {
                Part::Literal(text) => record.push(text),
                Part::Field(field, alignment) => {
                    let text = match field {
                        Field::Timestamp => &timestamp,
                        Field::UnixMs => &unix_ms,
                        Field::Level => level.name(),
                        Field::Pid => &pid,
                        Field::Role => &self.context.role,
                        Field::Generation => &generation,
                        Field::Slot => &slot,
                        Field::Target => &target,
                        Field::Message => &message,
                    };
                    let padding = alignment
                        .map(|(_, n)| n.saturating_sub(text.chars().count()))
                        .unwrap_or(0);
                    let left = match alignment {
                        Some((Alignment::Right, _)) => padding,
                        Some((Alignment::Center, _)) => padding / 2,
                        _ => 0,
                    };
                    for _ in 0..left {
                        record.push(" ");
                    }
                    record.push(text);
                    for _ in left..padding {
                        record.push(" ");
                    }
                }
            }
        }
        record.text.push('\n');
        Ok(record.text)
    }
}

fn invalid_input(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message.into())
}

/// A short write is an error, not permission to append another fragment. Only
/// EINTR (which wrote no bytes) permits retrying the entire original record.
fn write_record(
    record: &[u8],
    mut write: impl FnMut(&[u8]) -> io::Result<usize>,
) -> io::Result<()> {
    loop {
        match write(record) {
            Ok(size) if size == record.len() => return Ok(()),
            Ok(_) => {
                return Err(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "short log record write",
                ));
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        }
    }
}

#[cfg(unix)]
fn console_write(bytes: &[u8]) -> io::Result<usize> {
    // No std::io::Stderr lock is acquired across or after fork.
    // SAFETY: bytes is valid for its length; fd 2 is only borrowed.
    let size = unsafe { libc::write(libc::STDERR_FILENO, bytes.as_ptr().cast(), bytes.len()) };
    if size < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(size as usize)
    }
}

#[cfg(not(unix))]
fn console_write(bytes: &[u8]) -> io::Result<usize> {
    // The direct-fork runtime is Unix-only. Use the platform stderr elsewhere.
    io::stderr().write(bytes)
}

/// Bounded UTF-8 storage, also used as a formatting destination to avoid an
/// unbounded temporary allocation for an arbitrary Display implementation.
struct BoundedText {
    text: String,
    full: bool,
}

impl BoundedText {
    fn new() -> Self {
        Self {
            text: String::new(),
            full: false,
        }
    }

    fn push(&mut self, text: &str) {
        if self.full {
            return;
        }
        let remaining = MAX_TEXT_BYTES - self.text.len();
        if text.len() <= remaining {
            self.text.push_str(text);
        } else {
            let mut boundary = remaining;
            while !text.is_char_boundary(boundary) {
                boundary -= 1;
            }
            self.text.push_str(&text[..boundary]);
            self.full = true;
        }
    }
}

impl fmt::Write for BoundedText {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        self.push(text);
        if self.full { Err(fmt::Error) } else { Ok(()) }
    }
}

struct EscapedText(BoundedText);

impl fmt::Write for EscapedText {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        for ch in text.chars() {
            match ch {
                '\n' => self.0.push("\\n"),
                '\r' => self.0.push("\\r"),
                '\t' => self.0.push("\\t"),
                '\0' => self.0.push("\\0"),
                '\\' => self.0.push("\\\\"),
                ch if is_control(ch) => {
                    let _ = write!(&mut self.0, "\\u{{{:x}}}", ch as u32);
                }
                ch => self.0.push(ch.encode_utf8(&mut [0; 4])),
            }
            if self.0.full {
                return Err(fmt::Error);
            }
        }
        Ok(())
    }
}

fn escape_display(value: impl fmt::Display) -> io::Result<String> {
    let mut escaped = EscapedText(BoundedText::new());
    if fmt::write(&mut escaped, format_args!("{value}")).is_err() && !escaped.0.full {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "log message Display failed",
        ));
    }
    Ok(escaped.0.text)
}

fn unix_millis(time: SystemTime) -> i128 {
    match time.duration_since(UNIX_EPOCH) {
        Ok(duration) => duration.as_millis() as i128,
        Err(error) => {
            let duration = error.duration();
            -(duration.as_millis() as i128) - i128::from(duration.subsec_nanos() % 1_000_000 != 0)
        }
    }
}

/// Pure proleptic-Gregorian UTC conversion, using 400-year eras (no timezone or
/// locale state, chrono, libc localtime, or lock). Euclidean division handles
/// timestamps before the Unix epoch as well as leap days and year boundaries.
fn utc_timestamp(unix_ms: i128) -> String {
    let days = unix_ms.div_euclid(86_400_000);
    let daytime = unix_ms.rem_euclid(86_400_000);
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let day_of_era = z - era * 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let mut year = year_of_era + era * 400;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let month_prime = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * month_prime + 2) / 5 + 1;
    let month = month_prime + if month_prime < 10 { 3 } else { -9 };
    year += i128::from(month <= 2);
    let hour = daytime / 3_600_000;
    let minute = daytime / 60_000 % 60;
    let second = daytime / 1000 % 60;
    let millis = daytime % 1000;
    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{millis:03}Z")
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicUsize, Ordering};

    const LEVELS: [Level; 5] = [
        Level::Trace,
        Level::Debug,
        Level::Info,
        Level::Warn,
        Level::Error,
    ];
    static NEXT_DIR: AtomicUsize = AtomicUsize::new(0);

    struct TestDir(PathBuf);
    impl TestDir {
        fn new() -> Self {
            let path = std::env::temp_dir().join(format!(
                "maia-logging-{}-{}-{}",
                std::process::id(),
                unix_millis(SystemTime::now()),
                NEXT_DIR.fetch_add(1, Ordering::Relaxed)
            ));
            std::fs::create_dir(&path).unwrap();
            Self(path)
        }
        fn path(&self, name: &str) -> PathBuf {
            self.0.join(name)
        }
    }
    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn file_output(path: &Path) -> String {
        format!("file:{}", path.display())
    }
    fn config(format: &str, outputs: [Vec<String>; 5]) -> LogConfig {
        let [trace, debug, info, warn, error] = outputs;
        LogConfig {
            format: format.into(),
            outputs: LogOutputs {
                trace,
                debug,
                info,
                warn,
                error,
            },
        }
    }
    fn silent_config(format: &str) -> LogConfig {
        config(format, std::array::from_fn(|_| vec![]))
    }
    fn file_config(format: &str, path: &Path) -> LogConfig {
        config(format, std::array::from_fn(|_| vec![file_output(path)]))
    }
    fn render(format: &str, message: impl fmt::Display) -> String {
        Logger::open(&silent_config(format))
            .unwrap()
            .with_context("worker", Some(7), Some(2))
            .render(Level::Info, "业务", message, 0, 123)
            .unwrap()
    }

    #[test]
    fn serde_defaults_and_strict_fields() {
        let cfg: LogConfig = toml::from_str("").unwrap();
        cfg.validate().unwrap();
        assert_eq!(cfg.format, DEFAULT_FORMAT);
        assert_eq!(cfg.outputs.trace, ["null"]);
        assert_eq!(cfg.outputs.debug, ["null"]);
        assert_eq!(cfg.outputs.info, ["console"]);
        assert_eq!(cfg.outputs.warn, ["console"]);
        assert_eq!(cfg.outputs.error, ["console"]);
        let partial: LogConfig = toml::from_str("[outputs]\ninfo = []\n").unwrap();
        assert!(partial.outputs.info.is_empty());
        assert_eq!(partial.outputs.error, ["console"]);
        for value in [
            "typo = true",
            "[outputs]\nwarning = []",
            "[outputs]\ninfo = 'console'",
        ] {
            assert!(toml::from_str::<LogConfig>(value).is_err(), "{value}");
        }
        let logger = Logger::default();
        assert!(!logger.enabled(Level::Trace));
        assert!(!logger.enabled(Level::Debug));
        for level in [Level::Info, Level::Warn, Level::Error] {
            assert!(logger.enabled(level));
            assert!(matches!(
                logger.inner.routes[level.index()].as_slice(),
                [Sink::Console]
            ));
        }
        let json = serde_json::to_string(&cfg).unwrap();
        assert_eq!(
            serde_json::from_str::<LogConfig>(&json).unwrap().format,
            cfg.format
        );
        assert!(!format!("{logger:?}").is_empty());
    }

    #[test]
    fn rejects_invalid_outputs_and_duplicate_or_mixed_null() {
        let invalid = [
            vec![""],
            vec!["stderr"],
            vec!["CONSOLE"],
            vec!["file:"],
            vec!["file:a\0b"],
            vec!["console\0"],
            vec!["console", "console"],
            vec!["file:a", "file:a"],
            vec!["null", "console"],
            vec!["/dev/null", "dev/null"],
            vec!["file:a", "null"],
        ];
        for outputs in invalid {
            let mut cfg = silent_config("{message}");
            cfg.outputs.info = outputs.iter().map(|v| (*v).into()).collect();
            assert!(cfg.validate().is_err(), "{outputs:?}");
            assert_eq!(
                Logger::open(&cfg).unwrap_err().kind(),
                io::ErrorKind::InvalidInput
            );
        }
    }

    struct PanicsOnDisplay;
    impl fmt::Display for PanicsOnDisplay {
        fn fmt(&self, _: &mut fmt::Formatter<'_>) -> fmt::Result {
            panic!("disabled Display evaluated")
        }
    }

    #[test]
    fn null_aliases_and_empty_routes_do_not_format_or_fallback() {
        for output in [
            vec![],
            vec!["null".into()],
            vec!["/dev/null".into()],
            vec!["dev/null".into()],
        ] {
            let cfg = config("{message}", std::array::from_fn(|_| output.clone()));
            let logger = Logger::open(&cfg).unwrap();
            for level in LEVELS {
                assert!(!logger.enabled(level));
                logger.log(level, "target", PanicsOnDisplay).unwrap();
                #[cfg(target_os = "linux")]
                logger.report(level, "target", PanicsOnDisplay);
            }
            logger.trace("target", PanicsOnDisplay).unwrap();
            logger.debug("target", PanicsOnDisplay).unwrap();
            logger.info("target", PanicsOnDisplay).unwrap();
            logger.warn("target", PanicsOnDisplay).unwrap();
            logger.error("target", PanicsOnDisplay).unwrap();
            #[cfg(target_os = "linux")]
            assert!(logger.file_fds().is_empty());
        }
    }

    #[test]
    fn every_level_routes_exactly_without_inheritance() {
        let dir = TestDir::new();
        let paths: [PathBuf; 5] = std::array::from_fn(|index| dir.path(&format!("{index}.log")));
        let logger = Logger::open(&config(
            "{level}|{message}",
            std::array::from_fn(|i| vec![file_output(&paths[i])]),
        ))
        .unwrap();
        logger.trace("x", "one").unwrap();
        logger.debug("x", "one").unwrap();
        logger.info("x", "one").unwrap();
        logger.warn("x", "one").unwrap();
        logger.error("x", "one").unwrap();
        for (i, level) in LEVELS.iter().enumerate() {
            assert_eq!(
                std::fs::read_to_string(&paths[i]).unwrap(),
                format!("{}|one\n", level.name())
            );
        }
    }

    #[test]
    fn tee_and_append_and_relative_cwd_path() {
        let dir = TestDir::new();
        let a = dir.path("a.log");
        let b = dir.path("b.log");
        std::fs::write(&a, "existing\n").unwrap();
        let mut cfg = silent_config("{message}");
        cfg.outputs.info = vec![file_output(&a), file_output(&b)];
        let logger = Logger::open(&cfg).unwrap();
        logger.info("x", "first").unwrap();
        logger.info("x", "second").unwrap();
        assert_eq!(
            std::fs::read_to_string(&a).unwrap(),
            "existing\nfirst\nsecond\n"
        );
        assert_eq!(std::fs::read_to_string(&b).unwrap(), "first\nsecond\n");
        drop(logger);
        let name = format!(
            "maia-relative-log-{}-{}.log",
            std::process::id(),
            NEXT_DIR.fetch_add(1, Ordering::Relaxed)
        );
        let relative = Path::new(&name);
        let relative_logger = Logger::open(&file_config("{message}", relative)).unwrap();
        relative_logger.info("x", "cwd").unwrap();
        drop(relative_logger);
        assert_eq!(std::fs::read_to_string(relative).unwrap(), "cwd\n");
        std::fs::remove_file(relative).unwrap();
    }

    #[test]
    fn validation_and_failed_static_open_do_not_touch_filesystem() {
        let dir = TestDir::new();
        let path = dir.path("new.log");
        let mut cfg = file_config("{message}", &path);
        cfg.validate().unwrap();
        assert!(!path.exists());
        cfg.outputs.error = vec!["invalid".into()];
        assert!(Logger::open(&cfg).is_err());
        assert!(
            !path.exists(),
            "all validation must happen before any file opens"
        );
        let missing = dir.path("missing").join("output.log");
        let cfg = file_config("{message}", &missing);
        cfg.validate().unwrap();
        assert!(Logger::open(&cfg).is_err());
        assert!(!missing.parent().unwrap().exists());
        let cfg = file_config("{message}", &dir.0);
        cfg.validate().unwrap();
        assert!(Logger::open(&cfg).is_err());
    }

    #[test]
    fn template_static_validation_rejects_malformed_and_controls() {
        for format in [
            "{",
            "}",
            "{}",
            "{unknown}",
            "{message",
            "{message{}}",
            "{message:5}",
            "{level:}",
            "{level:<}",
            "{level:<0}",
            "{level:>129}",
            "{level:^999999999999999999999999}",
            "{level:>+5}",
            "{level:> 5}",
            "{level:>５}",
            "{level:.5}",
            "a\nb",
            "a\rb",
            "a\tb",
            "a\0b",
            "a\u{1b}b",
            "a\u{2028}b",
        ] {
            assert!(silent_config(format).validate().is_err(), "{format:?}");
        }
        assert!(silent_config(&"é".repeat(2049)).validate().is_err());
        assert!(silent_config(&"a".repeat(4097)).validate().is_err());
        for format in [
            "",
            "{{}}",
            "{{{message}}}",
            "{message:<1}",
            "{level:>128}",
            "{message:^128}",
        ] {
            silent_config(format).validate().unwrap();
        }
        silent_config(&"a".repeat(4096)).validate().unwrap();
    }

    #[test]
    fn renders_all_fields_braces_alignment_and_context() {
        assert_eq!(
            render(
                "{{{timestamp}}}|{unix_ms}|{level}|{pid}|{role}|{generation}|{slot}|{target}|{message}",
                "你好"
            ),
            "{1970-01-01T00:00:00.000Z}|0|INFO|123|worker|7|2|业务|你好\n"
        );
        assert_eq!(
            render("[{message:<5}][{message:>5}][{message:^5}]", "猫咪"),
            "[猫咪   ][   猫咪][ 猫咪  ]\n"
        );
        assert_eq!(render("[{message:<1}]", "lengthy"), "[lengthy]\n");
        let logger = Logger::default();
        assert_eq!(
            logger.render(Level::Warn, "core", "hello", 0, 5).unwrap(),
            "1970-01-01T00:00:00.000Z [WARN ] [core] hello\n"
        );
        let default_context = Logger::open(&silent_config("{role}|{generation}|{slot}")).unwrap();
        assert_eq!(
            default_context.render(Level::Info, "x", "", 0, 1).unwrap(),
            "unknown|-|-\n"
        );
        let changed =
            default_context.with_context("worker\nrole", Some(u64::MAX), Some(usize::MAX));
        assert_eq!(
            changed.render(Level::Info, "x", "", 0, 1).unwrap(),
            format!("worker\\nrole|{}|{}\n", u64::MAX, usize::MAX)
        );
        assert_eq!(default_context.context.role, "unknown");
    }

    #[test]
    fn escapes_dynamic_controls_and_bounds_unicode_records() {
        assert_eq!(
            render("{message}", "a\nb\rc\td\0e\u{1b}f\\g\u{85}\u{2029}"),
            "a\\nb\\rc\\td\\0e\\u{1b}f\\\\g\\u{85}\\u{2029}\n"
        );
        let logger = Logger::open(&silent_config("{target}")).unwrap();
        assert_eq!(
            logger.render(Level::Info, "x\ny", "", 0, 1).unwrap(),
            "x\\ny\n"
        );
        for message in [
            "x".repeat(100_000),
            "你".repeat(100_000),
            "🐈".repeat(100_000),
            "\n".repeat(100_000),
        ] {
            let record = render("prefix|{message}|suffix", &message);
            assert!(record.len() <= MAX_RECORD_BYTES);
            assert!(record.ends_with('\n'));
            assert_eq!(record.bytes().filter(|ch| *ch == b'\n').count(), 1);
            assert!(std::str::from_utf8(record.as_bytes()).is_ok());
        }
        assert_eq!(render(&"a".repeat(4096), "x").len(), 4096);
    }

    #[test]
    fn display_is_streamed_and_stops_at_record_bound() {
        struct Many<'a>(&'a std::cell::Cell<usize>);
        impl fmt::Display for Many<'_> {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                for _ in 0..1_000_000 {
                    self.0.set(self.0.get() + 1);
                    f.write_str("hello")?;
                }
                Ok(())
            }
        }
        let calls = std::cell::Cell::new(0);
        let record = render("{message}", Many(&calls));
        assert_eq!(record.len(), MAX_RECORD_BYTES);
        assert!(calls.get() < 1000);
        struct Broken;
        impl fmt::Display for Broken {
            fn fmt(&self, _: &mut fmt::Formatter<'_>) -> fmt::Result {
                Err(fmt::Error)
            }
        }
        assert_eq!(
            escape_display(Broken).unwrap_err().kind(),
            io::ErrorKind::InvalidData
        );
    }

    #[test]
    fn utc_epoch_leaps_centuries_and_year_boundaries() {
        for (millis, expected) in [
            (0, "1970-01-01T00:00:00.000Z"),
            (-1, "1969-12-31T23:59:59.999Z"),
            (999, "1970-01-01T00:00:00.999Z"),
            (1_000, "1970-01-01T00:00:01.000Z"),
            (86_400_000, "1970-01-02T00:00:00.000Z"),
            (951_782_400_123, "2000-02-29T00:00:00.123Z"),
            (951_868_800_000, "2000-03-01T00:00:00.000Z"),
            (1_709_251_199_999, "2024-02-29T23:59:59.999Z"),
            (1_709_251_200_000, "2024-03-01T00:00:00.000Z"),
            (1_735_689_599_999, "2024-12-31T23:59:59.999Z"),
            (1_735_689_600_000, "2025-01-01T00:00:00.000Z"),
            (-2_203_891_200_000, "1900-03-01T00:00:00.000Z"),
            (4_107_542_400_000, "2100-03-01T00:00:00.000Z"),
        ] {
            assert_eq!(utc_timestamp(millis), expected, "{millis}");
        }
        assert_eq!(
            unix_millis(UNIX_EPOCH - std::time::Duration::from_micros(1)),
            -1
        );
        assert_eq!(
            unix_millis(UNIX_EPOCH - std::time::Duration::from_millis(1)),
            -1
        );
    }

    #[test]
    fn retries_interrupted_but_never_stitches_short_writes() {
        let mut calls = 0;
        write_record(b"abc\n", |record| {
            calls += 1;
            assert_eq!(record, b"abc\n");
            if calls == 1 {
                Err(io::ErrorKind::Interrupted.into())
            } else {
                Ok(record.len())
            }
        })
        .unwrap();
        assert_eq!(calls, 2);
        let mut calls = 0;
        let error = write_record(b"abc\n", |_| {
            calls += 1;
            Ok(2)
        })
        .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::WriteZero);
        assert_eq!(calls, 1);
        assert_eq!(
            write_record(b"x", |_| Err(io::ErrorKind::BrokenPipe.into()))
                .unwrap_err()
                .kind(),
            io::ErrorKind::BrokenPipe
        );
    }

    #[test]
    fn failed_sink_still_attempts_later_sinks_and_returns_first_error() {
        let dir = TestDir::new();
        let bad_path = dir.path("read-only.log");
        std::fs::write(&bad_path, "untouched\n").unwrap();
        let good_path = dir.path("good.log");
        let mut routes: [Vec<Sink>; 5] = std::array::from_fn(|_| vec![]);
        let bad_file = Arc::new(File::open(&bad_path).unwrap());
        routes[Level::Info.index()] = vec![
            Sink::File(Arc::clone(&bad_file)),
            Sink::File(Arc::new(
                OpenOptions::new()
                    .append(true)
                    .create(true)
                    .open(&good_path)
                    .unwrap(),
            )),
            Sink::File(bad_file),
        ];
        let logger = Logger {
            inner: Arc::new(Inner {
                parts: parse_template("{message}").unwrap(),
                routes,
            }),
            context: Arc::clone(&Logger::default().context),
        };
        let error = logger.info("x", "delivered").unwrap_err();
        assert!(error.raw_os_error().is_some());
        assert_eq!(std::fs::read_to_string(&good_path).unwrap(), "delivered\n");
        assert_eq!(std::fs::read_to_string(&bad_path).unwrap(), "untouched\n");
        // report consumes the same failure but must not panic or propagate it.
        #[cfg(target_os = "linux")]
        {
            logger.report(Level::Info, "unit-test", "best effort");
            assert_eq!(
                std::fs::read_to_string(&good_path).unwrap(),
                "delivered\nbest effort\n"
            );
        }
    }

    #[test]
    fn clones_concurrently_append_whole_records() {
        let dir = TestDir::new();
        let path = dir.path("concurrent.log");
        let logger = Logger::open(&file_config("{slot}|{message}", &path)).unwrap();
        let mut threads = Vec::new();
        for slot in 0..8 {
            let logger = logger.clone().with_context("worker", Some(9), Some(slot));
            threads.push(std::thread::spawn(move || {
                for record in 0..100 {
                    logger
                        .info("x", format_args!("{record}:{}", "猫".repeat(100)))
                        .unwrap();
                }
            }));
        }
        for thread in threads {
            thread.join().unwrap();
        }
        let text = std::fs::read_to_string(&path).unwrap();
        let lines: BTreeSet<_> = text.lines().collect();
        assert_eq!(text.lines().count(), 800);
        assert_eq!(lines.len(), 800);
        for slot in 0..8 {
            for record in 0..100 {
                assert!(lines.contains(format!("{slot}|{record}:{}", "猫".repeat(100)).as_str()));
            }
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn descriptors_shared_within_open_but_independent_between_opens() {
        let dir = TestDir::new();
        let path = dir.path("shared.log");
        let cfg = file_config("{message}", &path);
        let a = Logger::open(&cfg).unwrap();
        let b = Logger::open(&cfg).unwrap();
        assert_eq!(a.file_fds().len(), 1);
        assert_eq!(
            a.file_fds(),
            a.clone()
                .with_context("worker", Some(1), Some(0))
                .file_fds()
        );
        assert_ne!(a.file_fds(), b.file_fds());
        let fd = a.file_fds()[0];
        // SAFETY: this test only queries flags of its owned live descriptor.
        assert_ne!(
            unsafe { libc::fcntl(fd, libc::F_GETFD) } & libc::FD_CLOEXEC,
            0
        );
        assert_ne!(
            unsafe { libc::fcntl(fd, libc::F_GETFL) } & libc::O_APPEND,
            0
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn rejects_fifo_without_blocking_and_accepts_regular_symlink() {
        use std::os::unix::{ffi::OsStrExt, fs::symlink};
        let dir = TestDir::new();
        let fifo = dir.path("fifo");
        let c_path = std::ffi::CString::new(fifo.as_os_str().as_bytes()).unwrap();
        // SAFETY: c_path is a valid NUL-terminated filesystem path.
        assert_eq!(unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) }, 0);
        let start = std::time::Instant::now();
        assert!(Logger::open(&file_config("{message}", &fifo)).is_err());
        assert!(start.elapsed() < std::time::Duration::from_secs(1));
        let fifo_link = dir.path("fifo-link");
        symlink(&fifo, &fifo_link).unwrap();
        assert!(Logger::open(&file_config("{message}", &fifo_link)).is_err());
        // With a reader, nonblocking O_WRONLY succeeds: metadata must still reject.
        use std::os::unix::fs::OpenOptionsExt;
        let _reader = OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(&fifo)
            .unwrap();
        assert!(Logger::open(&file_config("{message}", &fifo)).is_err());
        let target = dir.path("target.log");
        std::fs::write(&target, "old\n").unwrap();
        let link = dir.path("regular-link");
        symlink(&target, &link).unwrap();
        let logger = Logger::open(&file_config("{message}", &link)).unwrap();
        logger.info("x", "new").unwrap();
        assert_eq!(std::fs::read_to_string(&target).unwrap(), "old\nnew\n");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn fork_uses_child_pid_and_explicit_child_context() {
        // Re-exec first: never fork from the shared, concurrently running suite.
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "logging::tests::fork_child_entry",
                "--nocapture",
                "--test-threads=1",
            ])
            .env("MAIA_LOGGING_FORK_CHILD_TEST", "1")
            .status()
            .unwrap();
        assert!(status.success());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn fork_child_entry() {
        if std::env::var_os("MAIA_LOGGING_FORK_CHILD_TEST").is_none() {
            return;
        }
        let dir = TestDir::new();
        let path = dir.path("fork.log");
        let logger = Logger::open(&file_config(
            "{pid}|{role}|{generation}|{slot}|{message}",
            &path,
        ))
        .unwrap()
        .with_context("master", None, None);
        logger.info("x", "parent-before").unwrap();
        let parent = std::process::id();
        // SAFETY: isolated subprocess; no background logger thread/lock exists.
        let child = unsafe { libc::fork() };
        assert!(child >= 0);
        if child == 0 {
            let result = logger
                .with_context("worker", Some(3), Some(4))
                .info("x", "child");
            // SAFETY: do not run inherited test-harness or temp-dir destructors.
            unsafe { libc::_exit(if result.is_ok() { 0 } else { 1 }) };
        }
        let mut status = 0;
        // SAFETY: child is our live child pid and status is writable storage.
        assert_eq!(unsafe { libc::waitpid(child, &mut status, 0) }, child);
        assert!(libc::WIFEXITED(status));
        assert_eq!(libc::WEXITSTATUS(status), 0);
        logger.info("x", "parent-after").unwrap();
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            format!(
                "{parent}|master|-|-|parent-before\n{child}|worker|3|4|child\n{parent}|master|-|-|parent-after\n"
            )
        );
    }
}
