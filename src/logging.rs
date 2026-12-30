//! Process-private logging for the master and its workers.
//!
//! Master and standalone loggers write synchronously. Only workers start a bounded
//! writer at startup. Each record (including its final
//! LF) is at most 4096 UTF-8 bytes. Literal controls (including tabs and newlines)
//! are forbidden in templates; dynamic controls and backslashes are escaped. Width
//! counts Unicode scalar values, not terminal columns, and is a minimum, not a cap.
//! File sinks resolve relative paths under the configured directory (by default,
//! the system temporary directory plus `maia`) and recursively create parents.
//! Files use append/create and must be regular. Linux opens nonblocking so even
//! a symlink to a FIFO cannot block `open`.
//! One write per sink and batch, with EINTR-only retries, minimizes local O_APPEND record
//! interleaving; no cross-file ordering or fsync durability is promised.
//!
//! Logging is a mandatory core facility, not a registered business module. Templates
//! consume an immutable variable plan: core record metadata is registered first, then
//! business modules register callbacks; logging has no knowledge of business data.
//! Missing registered values render as `-`; empty values remain empty. Bound fields
//! and per-record contexts supply raw values, escaped exactly once at the output edge.

use crate::config::Config;
use crate::variables;
use serde::{Deserialize, Serialize};
use std::any::{Any, TypeId};
use std::borrow::Cow;
use std::cell::OnceCell;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::fmt::Write as _;
use std::fs::{File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

#[cfg(target_os = "linux")]
use std::os::fd::{AsRawFd, RawFd};

#[cfg(any(target_os = "linux", windows, test))]
pub(crate) mod archive;
pub(crate) mod schedule;
mod writer;

const MAX_RECORD_BYTES: usize = 4096;
const MAX_TEXT_BYTES: usize = MAX_RECORD_BYTES - 1;
const MAX_CUSTOM_FIELDS: usize = 64;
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
    /// Base for relative file sinks; a relative directory is itself relative to CWD.
    pub directory: PathBuf,
    pub format: String,
    pub outputs: LogOutputs,
    /// Per-worker capacity, in rendered records.
    pub worker_queue_records: usize,
    /// Maximum time to wait for a full worker queue. Zero keeps submission nonblocking.
    pub worker_queue_wait_ms: u64,
    pub rotation: LogRotation,
}

/// The running master rotates a file when any enabled trigger fires.
/// All triggers default to off. An absent keep limit retains all archives.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct LogRotation {
    pub max_bytes: Option<u64>,
    pub interval_secs: Option<u64>,
    /// Rotate at local midnight unless daily_at specifies another time.
    pub daily: bool,
    /// Local HH:MM or HH:MM:SS. Specifying a time enables daily rotation.
    pub daily_at: Option<String>,
    /// Five fields in local time: minute, hour, day of month, month, weekday.
    pub cron: Option<String>,
    pub keep: Option<u32>,
    pub compress: bool,
}

impl LogRotation {
    pub fn enabled(&self) -> bool {
        self.daily
            || self.daily_at.is_some()
            || self.cron.is_some()
            || self.max_bytes.is_some()
            || self.interval_secs.is_some()
    }

    fn validate(&self) -> Result<(), String> {
        schedule::Schedule::compile(self)?;
        if self.max_bytes == Some(0) || self.interval_secs == Some(0) || self.keep == Some(0) {
            return Err("logging.rotation limits must be positive".into());
        }
        if !self.enabled() && (self.keep.is_some() || self.compress) {
            return Err(
                "logging.rotation needs max_bytes, interval_secs, daily = true, daily_at or cron"
                    .into(),
            );
        }
        Ok(())
    }
}

impl Default for LogConfig {
    fn default() -> Self {
        Self {
            directory: std::env::temp_dir().join("maia"),
            format: DEFAULT_FORMAT.into(),
            outputs: LogOutputs::default(),
            worker_queue_records: 1024,
            worker_queue_wait_ms: 0,
            rotation: LogRotation::default(),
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

/// Mandatory core logging facility, automatically included in every variable plan.
/// This is not a business `Module` and must not be registered in a module registry.
/// Planning is inert; only `prepare` opens sinks, on the existing master resource path.
#[derive(Debug, Default)]
pub struct LoggingModule;

const BUILTIN_NAMES: [&str; 9] = [
    "timestamp",
    "unix_ms",
    "level",
    "pid",
    "role",
    "generation",
    "slot",
    "target",
    "message",
];

impl LoggingModule {
    pub fn builtin_variables() -> variables::Registry {
        builtin_variables()
    }

    pub fn prepare(config: &LogConfig, vars: variables::Registry) -> io::Result<Logger> {
        Logger::open_with_variables(config, vars)
    }

    pub(crate) fn validate(config: Option<&toml::Value>) -> Result<(), String> {
        if config.is_some() {
            return Err(
                "logging configuration belongs in top-level [logging], not [modules.logging]"
                    .into(),
            );
        }
        Ok(())
    }

    pub(crate) fn register_variables(
        builder: &mut variables::RegistryBuilder,
    ) -> Result<(), String> {
        register_builtins(builder)
    }

    pub(crate) fn validate_variables(
        config: &Config,
        vars: &variables::Registry,
    ) -> Result<(), String> {
        config.logging.validate_registered(vars)
    }
}

fn register_builtins(builder: &mut variables::RegistryBuilder) -> Result<(), String> {
    for name in BUILTIN_NAMES {
        builder.register_readonly(name, move |ctx| ctx.value(name))?;
    }
    Ok(())
}

/// Built-in-only registry for standalone loggers. Business variables must be
/// explicitly registered before calling [`Logger::open_with_variables`].
pub fn builtin_variables() -> variables::Registry {
    let mut builder = variables::RegistryBuilder::new();
    register_builtins(&mut builder).expect("unique, valid built-in variable names");
    builder.build()
}

impl LogConfig {
    /// Purely check syntax, sinks, and every template name against a completed
    /// registry. Never resolves callbacks or touches the filesystem.
    pub fn validate_registered(&self, vars: &variables::Registry) -> Result<(), String> {
        self.validate()?;
        for part in parse_template(&self.format)? {
            if let Part::Field(name, _) = part {
                if !vars.contains(&name) {
                    return Err(format!("unknown variable {name:?} in log format or fields"));
                }
            }
        }
        Ok(())
    }

    /// Resolve the raw path after `file:` without filesystem access. Absolute
    /// file paths take precedence over `directory`; no canonicalization occurs.
    pub fn resolve_file_path(&self, path: impl AsRef<Path>) -> PathBuf {
        let path = path.as_ref();
        if path.is_absolute() {
            path.to_path_buf()
        } else {
            self.directory.join(path)
        }
    }

    /// File indices follow the first appearance of each resolved path.
    #[cfg(any(target_os = "linux", windows, test))]
    pub(crate) fn file_paths(&self) -> Vec<PathBuf> {
        let mut seen = BTreeSet::new();
        self.outputs
            .levels()
            .into_iter()
            .flatten()
            .filter_map(|value| value.strip_prefix("file:"))
            .map(|path| self.resolve_file_path(path))
            .filter(|path| seen.insert(path.clone()))
            .collect()
    }

    /// Purely static validation: no file lookup, creation, or opening occurs here.
    /// Null aliases are equivalent; a null sink cannot be mixed with any other
    /// output. Duplicate output strings (including equivalent null aliases) fail.
    pub fn validate(&self) -> Result<(), String> {
        self.rotation.validate()?;
        if self.worker_queue_wait_ms > 1000 {
            return Err("logging.worker_queue_wait_ms must be in 0..=1000".into());
        }
        if !(1..=65536).contains(&self.worker_queue_records) {
            return Err("logging.worker_queue_records must be in 1..=65536".into());
        }
        if self.directory.as_os_str().is_empty() {
            return Err("log directory cannot be empty".into());
        }
        if self.directory.as_os_str().as_encoded_bytes().contains(&0) {
            return Err("log directory contains NUL".into());
        }
        #[cfg(windows)]
        crate::platform::windows::validate_file_path(&self.directory, "log directory")?;
        parse_template(&self.format)?;
        for (index, outputs) in self.outputs.levels().iter().enumerate() {
            let mut seen = BTreeSet::new();
            for output in *outputs {
                let sink = Output::parse(output)?;
                #[cfg(windows)]
                if let Output::File(path) = sink {
                    crate::platform::windows::validate_file_path(Path::new(path), "log")?;
                }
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

fn validate_field_name(name: &str) -> Result<(), String> {
    variables::validate_name(name)
}

fn validate_custom_fields(vars: &variables::Registry, fields: &[(&str, &str)]) -> io::Result<()> {
    // Check the cap first, before inspecting any key or value.
    if fields.len() > MAX_CUSTOM_FIELDS {
        return Err(invalid_input("at most 64 custom log fields are allowed"));
    }
    let mut seen = BTreeSet::new();
    for &(name, _) in fields {
        validate_field_name(name).map_err(invalid_input)?;
        if !vars.contains(name) {
            return Err(invalid_input(format!(
                "unknown variable {name:?} in log format or fields"
            )));
        }
        if vars.is_readonly(name) {
            return Err(invalid_input(format!(
                "custom log field cannot override read-only variable {name:?}"
            )));
        }
        if !seen.insert(name) {
            return Err(invalid_input(format!(
                "duplicate custom log field {name:?}"
            )));
        }
    }
    Ok(())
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
    Field(String, FieldFormat),
}

#[derive(Debug)]
struct FieldFormat {
    alignment: Option<(Alignment, usize)>,
    cache_slot: Option<usize>,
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
                validate_field_name(name)?;
                parts.push(Part::Field(
                    name.into(),
                    FieldFormat {
                        alignment,
                        cache_slot: None,
                    },
                ));
            }
            '}' => return Err("unmatched closing brace in log format".into()),
            ch => literal.push(ch),
        }
    }
    if !literal.is_empty() {
        parts.push(Part::Literal(literal));
    }
    // Compile a dense slot only for names reused within a record.
    let mut first = BTreeMap::<&str, &mut Option<usize>>::new();
    let mut slots = 0;
    for part in &mut parts {
        if let Part::Field(name, field) = part {
            if let Some(previous) = first.get_mut(name.as_str()) {
                field.cache_slot = Some(*previous.get_or_insert_with(|| {
                    slots += 1;
                    slots - 1
                }));
            } else {
                first.insert(name, &mut field.cache_slot);
            }
        }
    }
    Ok(parts)
}

#[derive(Debug)]
enum Sink {
    Console,
    File(usize),
}

#[derive(Debug)]
struct Inner {
    #[cfg(any(target_os = "linux", windows, test))]
    worker_queue_records: usize,
    #[cfg(any(target_os = "linux", windows, test))]
    worker_queue_wait_ms: u64,
    variables: variables::Registry,
    parts: Vec<Part>,
    routes: [Vec<Sink>; 5],
    // First-use order is shared with worker bootstrap and live replacements.
    // Only the writer takes a read lock, once per file and batch. Producers
    // never acquire it. A successful swap proves no write to the old file remains.
    files: Vec<RwLock<Arc<File>>>,
}

impl Inner {
    fn write(&self, level: Level, bytes: &[u8]) -> io::Result<()> {
        let mut first_error = None;
        for sink in &self.routes[level.index()] {
            let result = match sink {
                Sink::Console => write_record(bytes, console_write),
                Sink::File(index) => {
                    let file = self.files[*index].read().unwrap_or_else(|e| e.into_inner());
                    write_record(bytes, |bytes| (&**file).write(bytes))
                }
            };
            if let Err(error) = result {
                first_error.get_or_insert(error);
            }
        }
        first_error.map_or(Ok(()), Err)
    }
}

#[derive(Debug)]
struct Context {
    role: String,
    generation: Option<u64>,
    slot: Option<usize>,
}

/// Cloneable, immutable logging handle. `open` calls have independent descriptors;
/// clones and contexts share the same descriptors and worker queue, if present.
/// Bound custom fields are immutable, process-private `Arc`/`BTreeMap` data.
#[derive(Debug, Clone)]
pub struct Logger {
    inner: Arc<Inner>,
    queue: Option<Arc<writer::Queue>>,
    context: Arc<Context>,
    // Raw values are bounded to 4095 UTF-8 bytes and shared unchanged on merge.
    fields: Arc<BTreeMap<String, Arc<str>>>,
}

impl Default for Logger {
    fn default() -> Self {
        // The built-in configuration opens no files and is statically valid.
        Self::open(&LogConfig::default()).expect("valid built-in log configuration")
    }
}

impl Logger {
    pub fn open(config: &LogConfig) -> io::Result<Self> {
        Self::open_with_variables(config, builtin_variables())
    }

    /// Prepare immutable routes and a per-generation variable snapshot. All
    /// template names are checked before any mkdir or file open is attempted.
    pub fn open_with_variables(config: &LogConfig, vars: variables::Registry) -> io::Result<Self> {
        Self::open_with_files(config, vars, Self::open_file)
    }

    pub(crate) fn open_file(path: &Path) -> io::Result<File> {
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
            let mut builder = std::fs::DirBuilder::new();
            builder.recursive(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::DirBuilderExt;
                builder.mode(0o700);
            }
            builder.create(parent).map_err(|error| {
                io::Error::new(
                    error.kind(),
                    format!("create log directory {parent:?}: {error}"),
                )
            })?;
        }
        let mut options = OpenOptions::new();
        options.append(true).create(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.custom_flags(libc::O_NONBLOCK | libc::O_CLOEXEC);
        }
        let file = options.open(path).map_err(|error| {
            io::Error::new(error.kind(), format!("open log file {path:?}: {error}"))
        })?;
        if !file.metadata()?.is_file() {
            return Err(invalid_input(format!(
                "log output is not a regular file: {}",
                path.display()
            )));
        }
        Ok(file)
    }

    /// Resolve one file per distinct path, in first-use order. A Windows
    /// worker duplicates the generation's open files without touching paths.
    pub(crate) fn open_with_files(
        config: &LogConfig,
        vars: variables::Registry,
        mut open: impl FnMut(&Path) -> io::Result<File>,
    ) -> io::Result<Self> {
        config.validate_registered(&vars).map_err(invalid_input)?;
        let parts = parse_template(&config.format).map_err(invalid_input)?;
        let mut indices = BTreeMap::new();
        let mut files = Vec::new();
        let mut routes: [Vec<Sink>; 5] = std::array::from_fn(|_| Vec::new());
        for (index, outputs) in config.outputs.levels().iter().enumerate() {
            for output in *outputs {
                match Output::parse(output).map_err(invalid_input)? {
                    Output::Console => routes[index].push(Sink::Console),
                    Output::Null => {}
                    Output::File(path) => {
                        let path = config.resolve_file_path(path);
                        let file = if let Some(&index) = indices.get(&path) {
                            index
                        } else {
                            let file = open(&path)?;
                            if !file.metadata()?.is_file() {
                                return Err(invalid_input(format!(
                                    "log output is not a regular file: {}",
                                    path.display()
                                )));
                            }
                            let index = files.len();
                            indices.insert(path, index);
                            files.push(RwLock::new(Arc::new(file)));
                            index
                        };
                        routes[index].push(Sink::File(file));
                    }
                }
            }
        }
        Ok(Self {
            queue: None,
            inner: Arc::new(Inner {
                #[cfg(any(target_os = "linux", windows, test))]
                worker_queue_records: config.worker_queue_records,
                #[cfg(any(target_os = "linux", windows, test))]
                worker_queue_wait_ms: config.worker_queue_wait_ms,
                variables: vars,
                parts,
                routes,
                files,
            }),
            context: Arc::new(Context {
                role: "unknown".into(),
                generation: None,
                slot: None,
            }),
            fields: Arc::new(BTreeMap::new()),
        })
    }

    pub fn variables(&self) -> &variables::Registry {
        &self.inner.variables
    }

    /// Non-core names referenced by this parsed template, in use order.
    /// Module providers can plan request capture once, without parsing the
    /// format again or confusing escaped braces with variable references.
    pub fn module_fields(&self) -> impl Iterator<Item = &str> {
        self.inner.parts.iter().filter_map(|part| match part {
            Part::Field(name, _) if !BUILTIN_NAMES.contains(&name.as_str()) => Some(name.as_str()),
            _ => None,
        })
    }

    /// Replace process context while preserving bound fields and the variable snapshot.
    pub fn with_context(&self, role: &str, generation: Option<u64>, slot: Option<usize>) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
            queue: self.queue.clone(),
            context: Arc::new(Context {
                role: bounded_raw(role),
                generation,
                slot,
            }),
            fields: Arc::clone(&self.fields),
        }
    }

    /// Bind registered, non-read-only fields on a new logger. Invalid, duplicate,
    /// unknown, or read-only names fail even if all routes are disabled. Both the
    /// input and merged map are capped at 64 names. Values are copied as bounded
    /// raw UTF-8 (4095 bytes); only rendering escapes them, never inheritance.
    pub fn with_fields(&self, fields: &[(&str, &str)]) -> io::Result<Self> {
        validate_custom_fields(self.variables(), fields)?;
        let added = fields
            .iter()
            .filter(|(name, _)| !self.fields.contains_key(*name))
            .count();
        if self.fields.len() + added > MAX_CUSTOM_FIELDS {
            return Err(invalid_input(
                "at most 64 bound custom log fields are allowed",
            ));
        }
        if fields.is_empty() {
            return Ok(self.clone());
        }
        let mut merged = (*self.fields).clone();
        for &(name, value) in fields {
            merged.insert(name.into(), Arc::from(bounded_raw(value)));
        }
        Ok(Self {
            inner: Arc::clone(&self.inner),
            queue: self.queue.clone(),
            context: Arc::clone(&self.context),
            fields: Arc::new(merged),
        })
    }

    /// Exact-level routing only: empty arrays and null aliases are disabled.
    pub fn enabled(&self, level: Level) -> bool {
        !self.inner.routes[level.index()].is_empty()
    }

    /// Log without per-record custom fields; bound fields still apply.
    pub fn log(&self, level: Level, target: &str, message: impl fmt::Display) -> io::Result<()> {
        self.log_with_fields(level, target, message, &[])
    }

    /// Log with borrowed, record-local custom fields overriding bound values.
    ///
    /// The slice length (at most 64) is checked before keys. All keys follow the
    /// name, registration, read-only reservation, and duplicate rules of [`Self::with_fields`],
    /// returning [`io::ErrorKind::InvalidInput`] even for unreferenced keys.
    /// Only values referenced by the template are escaped/allocated, each in
    /// at most 4095 UTF-8 bytes. No values or references are retained after this
    /// call; overrides cannot affect the next record, this logger, or its parent.
    /// The record is truncated on a UTF-8 boundary to at most 4096 bytes including
    /// LF; rendering stops once full. Disabled/null routes return before key
    /// validation, time lookup, or evaluating `message`'s [`fmt::Display`].
    pub fn log_with_fields(
        &self,
        level: Level,
        target: &str,
        message: impl fmt::Display,
        fields: &[(&str, &str)],
    ) -> io::Result<()> {
        if !self.enabled(level) {
            return Ok(());
        }
        validate_custom_fields(self.variables(), fields)?;
        self.log_with_context(level, target, message, &FieldContext(fields))
    }

    /// Resolve referenced variables lazily, once per name per record. A provider
    /// failure rejects this record without changing routes or future records.
    /// Disabled routes never query the context or format the message.
    /// In workers success means the rendered record was queued. A full queue
    /// drops the new record and returns `WouldBlock` after the optional
    /// capacity wait (zero by default). A stopped writer returns
    /// `BrokenPipe`. Standalone and master loggers return sink errors directly.
    pub fn log_with_context(
        &self,
        level: Level,
        target: &str,
        message: impl fmt::Display,
        context: &dyn variables::Context,
    ) -> io::Result<()> {
        let sinks = &self.inner.routes[level.index()];
        if sinks.is_empty() {
            return Ok(());
        }
        let context = RecordContext {
            logger: self,
            level,
            target,
            message: &message,
            user: context,
            unix_ms: OnceCell::new(),
            pid: OnceCell::new(),
            message_text: OnceCell::new(),
        };
        let record = self.render_context(&context)?;
        match &self.queue {
            Some(queue) => queue.submit(writer::Route::Level(level), record),
            None => self.inner.write(level, record.as_bytes()),
        }
    }

    pub fn trace_with_context(
        &self,
        target: &str,
        message: impl fmt::Display,
        context: &dyn variables::Context,
    ) -> io::Result<()> {
        self.log_with_context(Level::Trace, target, message, context)
    }

    pub fn trace(&self, target: &str, message: impl fmt::Display) -> io::Result<()> {
        self.trace_with_fields(target, message, &[])
    }

    /// Log at trace level with record-local fields; see [`Self::log_with_fields`].
    pub fn trace_with_fields(
        &self,
        target: &str,
        message: impl fmt::Display,
        fields: &[(&str, &str)],
    ) -> io::Result<()> {
        self.log_with_fields(Level::Trace, target, message, fields)
    }

    pub fn debug_with_context(
        &self,
        target: &str,
        message: impl fmt::Display,
        context: &dyn variables::Context,
    ) -> io::Result<()> {
        self.log_with_context(Level::Debug, target, message, context)
    }

    pub fn debug(&self, target: &str, message: impl fmt::Display) -> io::Result<()> {
        self.debug_with_fields(target, message, &[])
    }

    /// Log at debug level with record-local fields; see [`Self::log_with_fields`].
    pub fn debug_with_fields(
        &self,
        target: &str,
        message: impl fmt::Display,
        fields: &[(&str, &str)],
    ) -> io::Result<()> {
        self.log_with_fields(Level::Debug, target, message, fields)
    }

    pub fn info_with_context(
        &self,
        target: &str,
        message: impl fmt::Display,
        context: &dyn variables::Context,
    ) -> io::Result<()> {
        self.log_with_context(Level::Info, target, message, context)
    }

    pub fn info(&self, target: &str, message: impl fmt::Display) -> io::Result<()> {
        self.info_with_fields(target, message, &[])
    }

    /// Log at info level with record-local fields; see [`Self::log_with_fields`].
    pub fn info_with_fields(
        &self,
        target: &str,
        message: impl fmt::Display,
        fields: &[(&str, &str)],
    ) -> io::Result<()> {
        self.log_with_fields(Level::Info, target, message, fields)
    }

    pub fn warn_with_context(
        &self,
        target: &str,
        message: impl fmt::Display,
        context: &dyn variables::Context,
    ) -> io::Result<()> {
        self.log_with_context(Level::Warn, target, message, context)
    }

    pub fn warn(&self, target: &str, message: impl fmt::Display) -> io::Result<()> {
        self.warn_with_fields(target, message, &[])
    }

    /// Log at warn level with record-local fields; see [`Self::log_with_fields`].
    pub fn warn_with_fields(
        &self,
        target: &str,
        message: impl fmt::Display,
        fields: &[(&str, &str)],
    ) -> io::Result<()> {
        self.log_with_fields(Level::Warn, target, message, fields)
    }

    pub fn error_with_context(
        &self,
        target: &str,
        message: impl fmt::Display,
        context: &dyn variables::Context,
    ) -> io::Result<()> {
        self.log_with_context(Level::Error, target, message, context)
    }

    pub fn error(&self, target: &str, message: impl fmt::Display) -> io::Result<()> {
        self.error_with_fields(target, message, &[])
    }

    /// Log at error level with record-local fields; see [`Self::log_with_fields`].
    pub fn error_with_fields(
        &self,
        target: &str,
        message: impl fmt::Display,
        fields: &[(&str, &str)],
    ) -> io::Result<()> {
        self.log_with_fields(Level::Error, target, message, fields)
    }

    /// Core-only best effort. Emergency diagnostics bypass the failing template
    /// and use the same worker writer, or synchronous stderr in the master.
    #[cfg(any(target_os = "linux", windows, test))]
    pub(crate) fn report(&self, level: Level, target: &str, message: impl fmt::Display) {
        if let Err(error) = self.log(level, target, message) {
            // Never turn worker overload into a blocking emergency write.
            if self.queue.is_some()
                && matches!(
                    error.kind(),
                    io::ErrorKind::WouldBlock | io::ErrorKind::BrokenPipe
                )
            {
                return;
            }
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
            if let Some(queue) = &self.queue {
                let _ = queue.submit(writer::Route::Emergency, emergency.text);
            } else {
                let _ = write_record(emergency.text.as_bytes(), console_write);
            }
        }
    }

    #[cfg(any(target_os = "linux", windows, test))]
    pub(crate) fn files(&self) -> impl Iterator<Item = Arc<File>> + '_ {
        self.inner
            .files
            .iter()
            .map(|file| file.read().unwrap_or_else(|e| e.into_inner()).clone())
    }

    /// Don't block the worker event loop on a slow disk. Retry after a
    /// concurrent write finishes and only then acknowledge the replacement.
    #[cfg(any(target_os = "linux", windows, test))]
    pub(crate) fn try_replace_file(&self, index: usize, file: &Arc<File>) -> io::Result<bool> {
        let slot = self
            .inner
            .files
            .get(index)
            .ok_or_else(|| invalid_input("invalid log file index"))?;
        let mut current = match slot.try_write() {
            Ok(guard) => guard,
            Err(std::sync::TryLockError::WouldBlock) => return Ok(false),
            Err(std::sync::TryLockError::Poisoned(e)) => e.into_inner(),
        };
        *current = file.clone();
        Ok(true)
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn file_fds(&self) -> Vec<RawFd> {
        self.files().map(|file| file.as_raw_fd()).collect()
    }

    #[cfg(test)]
    fn render(
        &self,
        level: Level,
        target: &str,
        message: impl fmt::Display,
        unix_ms: i128,
        pid: u32,
        fields: &[(&str, &str)],
    ) -> io::Result<String> {
        validate_custom_fields(self.variables(), fields)?;
        self.render_context(&RecordContext {
            logger: self,
            level,
            target,
            message: &message,
            user: &FieldContext(fields),
            unix_ms: OnceCell::from(unix_ms),
            pid: OnceCell::from(pid),
            message_text: OnceCell::new(),
        })
    }

    fn render_context(&self, context: &RecordContext<'_>) -> io::Result<String> {
        let mut values = Vec::<Option<Cow<'_, str>>>::new();
        let capacity = match self.inner.parts.as_slice() {
            [Part::Literal(text)] => text.len() + 1,
            _ => 128,
        };
        let mut record = BoundedText {
            text: String::with_capacity(capacity),
            full: false,
        };
        for part in &self.inner.parts {
            if record.full || record.text.len() == MAX_TEXT_BYTES {
                break;
            }
            match part {
                Part::Literal(text) => record.push(text),
                Part::Field(name, field) => {
                    let resolve = || {
                        self.variables()
                            .resolve(name, context)
                            .map(|v| v.unwrap_or(Cow::Borrowed("-")))
                            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))
                    };
                    let Some(slot) = field.cache_slot else {
                        let value = resolve()?;
                        if field.alignment.is_none() {
                            // Formatting a str can fail only at the record bound.
                            let _ = EscapedText(&mut record).write_str(&value);
                        } else {
                            record.aligned(&escaped_value(value)?, field.alignment);
                        }
                        continue;
                    };
                    if slot >= values.len() {
                        values.resize_with(slot + 1, || None);
                    }
                    let text = match &mut values[slot] {
                        Some(value) => value,
                        empty => empty.insert(escaped_value(resolve()?)?),
                    };
                    record.aligned(text, field.alignment);
                }
            }
        }
        record.text.push('\n');
        Ok(record.text)
    }
}

/// Borrowed KV compatibility adapter; registry validation happens before use.
struct FieldContext<'a>(&'a [(&'a str, &'a str)]);

impl variables::Context for FieldContext<'_> {
    fn value(&self, name: &str) -> Result<Option<Cow<'_, str>>, String> {
        Ok(self
            .0
            .iter()
            .find(|(key, _)| *key == name)
            .map(|(_, value)| Cow::Borrowed(*value)))
    }
}

/// Real record metadata always wins over user values, including when a read-only
/// callback delegates back into Context::value. Business typed data is opaque.
struct RecordContext<'a> {
    logger: &'a Logger,
    level: Level,
    target: &'a str,
    message: &'a dyn fmt::Display,
    user: &'a dyn variables::Context,
    unix_ms: OnceCell<i128>,
    pid: OnceCell<u32>,
    message_text: OnceCell<Result<String, String>>,
}

impl RecordContext<'_> {
    fn unix_ms(&self) -> i128 {
        *self.unix_ms.get_or_init(|| unix_millis(SystemTime::now()))
    }
}

impl variables::Context for RecordContext<'_> {
    fn value(&self, name: &str) -> Result<Option<Cow<'_, str>>, String> {
        let value = match name {
            "timestamp" => Cow::Owned(utc_timestamp(self.unix_ms())),
            "unix_ms" => Cow::Owned(self.unix_ms().to_string()),
            "level" => Cow::Borrowed(self.level.name()),
            // Never cache a master pid in the inherited logger.
            "pid" => Cow::Owned(self.pid.get_or_init(std::process::id).to_string()),
            "role" => Cow::Borrowed(self.logger.context.role.as_str()),
            "generation" => Cow::Owned(
                self.logger
                    .context
                    .generation
                    .map(|v| v.to_string())
                    .unwrap_or_else(|| "-".into()),
            ),
            "slot" => Cow::Owned(
                self.logger
                    .context
                    .slot
                    .map(|v| v.to_string())
                    .unwrap_or_else(|| "-".into()),
            ),
            "target" => Cow::Borrowed(self.target),
            "message" => match self.message_text.get_or_init(|| raw_display(self.message)) {
                Ok(text) => Cow::Borrowed(text.as_str()),
                Err(error) => return Err(error.clone()),
            },
            _ => {
                if let Some(value) = self.user.value(name)? {
                    return Ok(Some(value));
                }
                return Ok(self
                    .logger
                    .fields
                    .get(name)
                    .map(|value| Cow::Borrowed(&**value)));
            }
        };
        Ok(Some(value))
    }

    fn data(&self, id: TypeId) -> Option<&dyn Any> {
        self.user.data(id)
    }
}

fn bounded_raw(value: &str) -> String {
    let mut text = BoundedText::new();
    text.push(value);
    text.text
}

fn raw_display(value: &dyn fmt::Display) -> Result<String, String> {
    let mut text = BoundedText::new();
    if fmt::write(&mut text, format_args!("{value}")).is_err()
        && !text.full
        && text.text.len() != MAX_TEXT_BYTES
    {
        return Err("log message Display failed".into());
    }
    Ok(text.text)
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

    fn aligned(&mut self, text: &str, alignment: Option<(Alignment, usize)>) {
        let padding = alignment
            .map(|(_, n)| n.saturating_sub(text.chars().count()))
            .unwrap_or(0);
        let left = match alignment {
            Some((Alignment::Right, _)) => padding,
            Some((Alignment::Center, _)) => padding / 2,
            _ => 0,
        };
        for _ in 0..left {
            self.push(" ");
        }
        self.push(text);
        for _ in left..padding {
            self.push(" ");
        }
    }
}

impl fmt::Write for BoundedText {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        self.push(text);
        if self.full || self.text.len() == MAX_TEXT_BYTES {
            Err(fmt::Error)
        } else {
            Ok(())
        }
    }
}

fn unescaped(text: &str) -> bool {
    text.len() <= MAX_TEXT_BYTES && !text.chars().any(|ch| ch == '\\' || is_control(ch))
}

fn escaped_value(value: Cow<'_, str>) -> io::Result<Cow<'_, str>> {
    if unescaped(&value) {
        Ok(value)
    } else {
        escape_display(value).map(Cow::Owned)
    }
}

struct EscapedText<'a>(&'a mut BoundedText);

impl fmt::Write for EscapedText<'_> {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        if unescaped(text) {
            self.0.push(text);
            return if self.0.full { Err(fmt::Error) } else { Ok(()) };
        }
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
    let mut escaped = BoundedText::new();
    if fmt::write(&mut EscapedText(&mut escaped), format_args!("{value}")).is_err() && !escaped.full
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "log message Display failed",
        ));
    }
    Ok(escaped.text)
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
pub(crate) fn utc_timestamp(unix_ms: i128) -> String {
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
    let mut timestamp = String::with_capacity(24);
    write!(
        timestamp,
        "{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{millis:03}Z"
    )
    .expect("writing to String cannot fail");
    timestamp
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::module::Module;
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
            Self::new_in(&std::env::temp_dir())
        }
        fn new_in(parent: &Path) -> Self {
            let path = parent.join(format!(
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
            ..LogConfig::default()
        }
    }
    fn silent_config(format: &str) -> LogConfig {
        config(format, std::array::from_fn(|_| vec![]))
    }
    fn file_config(format: &str, path: &Path) -> LogConfig {
        config(format, std::array::from_fn(|_| vec![file_output(path)]))
    }
    // A fixed test fixture declares variables explicitly, never inferred from a
    // template. The callbacks exercise the same registry path as business modules.
    fn custom_builder() -> variables::RegistryBuilder {
        let mut builder = variables::RegistryBuilder::new();
        register_builtins(&mut builder).unwrap();
        for name in [
            "http_host",
            "HTTP_HOST",
            "request_id",
            "Request_id",
            "uri",
            "request_url",
            "empty",
            "missing",
            "other",
            "a",
            "b",
            "c",
            "unused",
            "used",
            "extra",
            "_",
            "_0",
            "AZaz09_",
            "Level",
        ] {
            builder.register(name, move |ctx| ctx.value(name)).unwrap();
        }
        let max_name = "A".repeat(64);
        builder.register_value(&max_name).unwrap();
        for prefix in ["f", "r", "unused"] {
            for number in 0..65 {
                builder
                    .register_value(&format!("{prefix}{number}"))
                    .unwrap();
            }
        }
        builder
    }

    fn open_custom(config: &LogConfig) -> io::Result<Logger> {
        Logger::open_with_variables(config, custom_builder().build())
    }

    fn render(format: &str, message: impl fmt::Display) -> String {
        Logger::open(&silent_config(format))
            .unwrap()
            .with_context("worker", Some(7), Some(2))
            .render(Level::Info, "业务", message, 0, 123, &[])
            .unwrap()
    }

    #[test]
    fn dynamic_typed_request_data_is_evaluated_at_each_record() {
        use std::cell::Cell;
        // Business types and names exist only in tests, never in the consumer.
        struct Request {
            host: String,
            id: Cell<usize>,
            uri: String,
        }
        let mut builder = variables::RegistryBuilder::new();
        register_builtins(&mut builder).unwrap();
        builder
            .register("http_host", |ctx| {
                Ok(ctx.get::<Request>().map(|r| Cow::Borrowed(r.host.as_str())))
            })
            .unwrap();
        builder
            .register("request_id", |ctx| {
                Ok(ctx
                    .get::<Request>()
                    .map(|r| Cow::Owned(format!("req-{}", r.id.get()))))
            })
            .unwrap();
        builder
            .register("uri", |ctx| {
                Ok(ctx.get::<Request>().map(|r| Cow::Borrowed(r.uri.as_str())))
            })
            .unwrap();
        builder
            .register("request_url", |ctx| {
                Ok(ctx
                    .get::<Request>()
                    .map(|r| Cow::Owned(format!("https://{}{}", r.host, r.uri))))
            })
            .unwrap();
        let dir = TestDir::new();
        let path = dir.path("dynamic.log");
        let logger = LoggingModule::prepare(
            &file_config("{http_host}|{request_id}|{uri}|{request_url}", &path),
            builder.build(),
        )
        .unwrap();
        let request = Request {
            host: "example.test".into(),
            id: Cell::new(1),
            uri: "/hello\n猫\\x".into(),
        };
        let scope = variables::Scope::new().with_data(&request);
        logger
            .info_with_context("web", PanicsOnDisplay, &scope)
            .unwrap();
        request.id.set(2);
        logger
            .info_with_context("web", PanicsOnDisplay, &scope)
            .unwrap();
        logger
            .info_with_context("web", PanicsOnDisplay, &variables::Scope::new())
            .unwrap();
        assert_eq!(
            std::fs::read_to_string(path).unwrap(),
            "example.test|req-1|/hello\\n猫\\\\x|https://example.test/hello\\n猫\\\\x\n\
             example.test|req-2|/hello\\n猫\\\\x|https://example.test/hello\\n猫\\\\x\n-|-|-|-\n"
        );
    }

    #[test]
    fn disabled_unreferenced_and_full_records_never_call_getters() {
        let calls = Arc::new(AtomicUsize::new(0));
        let mut builder = variables::RegistryBuilder::new();
        register_builtins(&mut builder).unwrap();
        let counter = Arc::clone(&calls);
        builder
            .register("expensive", move |_| {
                counter.fetch_add(1, Ordering::Relaxed);
                panic!("unneeded getter must never run");
            })
            .unwrap();
        let vars = builder.build();
        let dir = TestDir::new();
        let path = dir.path("lazy.log");
        let scope = variables::Scope::new();
        for output in [vec![], vec!["null".into()], vec!["/dev/null".into()]] {
            let logger = Logger::open_with_variables(
                &config(
                    "{expensive}{message}",
                    std::array::from_fn(|_| output.clone()),
                ),
                vars.clone(),
            )
            .unwrap();
            for level in LEVELS {
                logger
                    .log_with_context(level, "unused", PanicsOnDisplay, &scope)
                    .unwrap();
            }
        }
        let logger =
            Logger::open_with_variables(&file_config("literal", &path), vars.clone()).unwrap();
        logger
            .info_with_context("unused", PanicsOnDisplay, &scope)
            .unwrap();
        for prefix in [
            "x".repeat(MAX_TEXT_BYTES),
            "x".repeat(MAX_TEXT_BYTES - 3) + "猫",
        ] {
            let logger = Logger::open_with_variables(
                &file_config(&format!("{prefix}{{expensive}}{{message}}"), &path),
                vars.clone(),
            );
            // The configured template has a separate 4096-byte syntax cap.
            assert!(logger.is_err());
            let full = Logger::open_with_variables(
                &file_config("{target}{expensive}{message}", &path),
                vars.clone(),
            )
            .unwrap();
            full.info_with_context(&prefix, PanicsOnDisplay, &scope)
                .unwrap();
        }
        assert_eq!(calls.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn only_repeated_fields_use_cache_slots_even_when_reordered() {
        let format = "{message}|{target}|{target:>4}|{level}|{message:<5}";
        let parts = parse_template(format).unwrap();
        let slots: Vec<_> = parts
            .iter()
            .filter_map(|p| match p {
                Part::Field(_, field) => Some(field.cache_slot),
                Part::Literal(_) => None,
            })
            .collect();
        assert_eq!(slots[0], slots[4]);
        assert_eq!(slots[1], slots[2]);
        assert_ne!(slots[0], slots[1]);
        assert_eq!(slots[3], None);
        assert_eq!(render(format, "x\n猫"), "x\\n猫|业务|  业务|INFO|x\\n猫 \n");
    }

    #[test]
    fn duplicate_placeholders_resolve_once_per_record_across_all_sinks() {
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&calls);
        let mut builder = variables::RegistryBuilder::new();
        builder
            .register("counter", move |_| {
                Ok(Some(Cow::Owned(
                    (counter.fetch_add(1, Ordering::Relaxed) + 1).to_string(),
                )))
            })
            .unwrap();
        let dir = TestDir::new();
        let a = dir.path("a.log");
        let b = dir.path("b.log");
        let logger = Logger::open_with_variables(
            &config(
                "{counter}|{counter:>3}|{counter}",
                std::array::from_fn(|_| vec![file_output(&a), file_output(&b)]),
            ),
            builder.build(),
        )
        .unwrap();
        let scope = variables::Scope::new();
        logger
            .info_with_context("x", PanicsOnDisplay, &scope)
            .unwrap();
        logger
            .info_with_context("x", PanicsOnDisplay, &scope)
            .unwrap();
        assert_eq!(calls.load(Ordering::Relaxed), 2);
        for path in [a, b] {
            assert_eq!(std::fs::read_to_string(path).unwrap(), "1|  1|1\n2|  2|2\n");
        }
    }

    #[test]
    fn core_logging_uses_business_providers_without_opening_sinks_or_evaluating_getters() {
        struct Provider;
        impl Module for Provider {
            fn name(&self) -> &str {
                "provider"
            }
            fn register_variables(
                &self,
                _: &Config,
                builder: &mut variables::RegistryBuilder,
            ) -> Result<(), String> {
                builder.register("business_value", |_| {
                    panic!("validation must not call a getter")
                })
            }
        }
        let dir = TestDir::new();
        let config = Config {
            logging: file_config(
                "{business_value}|{level}",
                &dir.path("absent/nested/test.log"),
            ),
            ..Config::default()
        };
        let mut modules = crate::module::Registry::new();
        modules.register(Arc::new(Provider)).unwrap();
        let vars = modules.validate_with_variables(&config).unwrap();
        assert!(vars.contains("business_value"));
        for name in BUILTIN_NAMES {
            assert!(vars.contains(name));
            assert!(vars.is_readonly(name));
        }
        assert!(!dir.path("absent").exists());
        assert!(LoggingModule::validate(None).is_ok());
        assert!(
            LoggingModule::validate(Some(&toml::Value::Table(Default::default())))
                .unwrap_err()
                .contains("top-level [logging]")
        );
        let vars = LoggingModule::builtin_variables();
        for name in BUILTIN_NAMES {
            assert!(vars.is_readonly(name));
        }
        assert!(!vars.contains("business_value"));
        assert!(Logger::default().variables().contains("message"));
    }

    #[test]
    fn unknown_variables_are_rejected_before_any_filesystem_effects() {
        let dir = TestDir::new();
        let parent = dir.path("must-not-exist");
        let existing = dir.path("existing.log");
        std::fs::write(&existing, "unchanged\n").unwrap();
        let mut cfg = config(
            "{not_registered}",
            std::array::from_fn(|_| vec![file_output(&existing), "file:new/nested.log".into()]),
        );
        cfg.directory = parent.clone();
        cfg.validate().unwrap(); // Syntax does not require a registry.
        assert!(
            cfg.validate_registered(&builtin_variables())
                .unwrap_err()
                .contains("not_registered")
        );
        let error = Logger::open(&cfg).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert!(error.to_string().contains("unknown variable"));
        assert!(!parent.exists());
        assert_eq!(std::fs::read_to_string(&existing).unwrap(), "unchanged\n");
        // Even disabled formats are checked against the explicit schema.
        assert!(Logger::open(&silent_config("{not_registered}")).is_err());
        let logger = Logger::open(&silent_config("{message}")).unwrap();
        assert_eq!(
            logger
                .with_fields(&[("not_registered", "x")])
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidInput
        );
        let mut builder = variables::RegistryBuilder::new();
        builder.register_value("not_registered").unwrap();
        let prepared =
            Logger::open_with_variables(&silent_config("{not_registered}"), builder.build())
                .unwrap();
        assert_eq!(
            prepared
                .render(Level::Info, "x", PanicsOnDisplay, 0, 1, &[])
                .unwrap(),
            "-\n"
        );
        assert!(!parent.exists());
    }

    #[test]
    fn readonly_callbacks_use_real_metadata_and_ordinary_context_overrides_bindings() {
        let dir = TestDir::new();
        let path = dir.path("readonly.log");
        let mut builder = variables::RegistryBuilder::new();
        register_builtins(&mut builder).unwrap();
        builder
            .register("ordinary", |_| Ok(Some(Cow::Borrowed("provider"))))
            .unwrap();
        builder
            .register_readonly("audit_target", |ctx| ctx.value("target"))
            .unwrap();
        let logger = Logger::open_with_variables(
            &file_config("{level}|{pid}|{role}|{generation}|{slot}|{target}|{message}|{audit_target}|{ordinary}", &path),
            builder.build(),
        ).unwrap().with_context("worker", Some(8), Some(3));
        let logger = logger.with_fields(&[("ordinary", "bound\\raw")]).unwrap();
        let cloned = logger.clone().with_context("worker", Some(8), Some(3));
        assert!(std::ptr::eq(logger.variables(), cloned.variables()));
        let scope = variables::Scope::new()
            .with_value("level", "SPOOF")
            .with_value("pid", "SPOOF")
            .with_value("role", "SPOOF")
            .with_value("generation", "SPOOF")
            .with_value("slot", "SPOOF")
            .with_value("target", "SPOOF")
            .with_value("message", "SPOOF")
            .with_value("audit_target", "SPOOF")
            .with_value("ordinary", "context\nraw");
        logger
            .info_with_context("real-target", "real\nmessage", &scope)
            .unwrap();
        logger
            .info_with_context("real-target", "real\nmessage", &variables::Scope::new())
            .unwrap();
        assert_eq!(
            std::fs::read_to_string(path).unwrap(),
            format!(
                "INFO|{pid}|worker|8|3|real-target|real\\nmessage|real-target|context\\nraw\n\
             INFO|{pid}|worker|8|3|real-target|real\\nmessage|real-target|bound\\\\raw\n",
                pid = std::process::id()
            )
        );
        assert_eq!(
            logger
                .with_fields(&[("audit_target", "spoof")])
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidInput
        );
        assert_eq!(
            logger
                .info_with_fields("x", PanicsOnDisplay, &[("audit_target", "spoof")])
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidInput
        );
        // The renderer must consult the supplied registry even for built-in names.
        let mut alternate = variables::RegistryBuilder::new();
        alternate
            .register_readonly("message", |_| Ok(Some(Cow::Borrowed("registry callback"))))
            .unwrap();
        let alternate =
            Logger::open_with_variables(&silent_config("{message}"), alternate.build()).unwrap();
        assert_eq!(
            alternate
                .render(Level::Info, "x", PanicsOnDisplay, 0, 1, &[])
                .unwrap(),
            "registry callback\n"
        );
    }

    #[test]
    fn provider_failure_rejects_only_that_record_and_preserves_other_sinks() {
        use std::cell::Cell;
        struct State(Cell<usize>);
        let mut builder = variables::RegistryBuilder::new();
        builder
            .register("result", |ctx| {
                match ctx.get::<State>().map(|s| s.0.get()) {
                    Some(0) => Err("provider unavailable".into()),
                    Some(1) => panic!("provider panic"),
                    Some(_) => Ok(Some(Cow::Borrowed("recovered"))),
                    None => Ok(None),
                }
            })
            .unwrap();
        let dir = TestDir::new();
        let a = dir.path("first.log");
        let b = dir.path("second.log");
        let logger = Logger::open_with_variables(
            &config(
                "{result}",
                std::array::from_fn(|_| vec![file_output(&a), file_output(&b)]),
            ),
            builder.build(),
        )
        .unwrap();
        let state = State(Cell::new(0));
        let scope = variables::Scope::new().with_data(&state);
        for state_value in [0, 1] {
            state.0.set(state_value);
            let error = logger
                .info_with_context("x", PanicsOnDisplay, &scope)
                .unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::InvalidData);
            for path in [&a, &b] {
                assert_eq!(std::fs::read_to_string(path).unwrap(), "");
            }
        }
        state.0.set(2);
        logger
            .info_with_context("x", PanicsOnDisplay, &scope)
            .unwrap();
        logger
            .info_with_context("x", PanicsOnDisplay, &variables::Scope::new())
            .unwrap();
        for path in [a, b] {
            assert_eq!(std::fs::read_to_string(path).unwrap(), "recovered\n-\n");
        }
    }

    #[test]
    fn context_level_helpers_keep_exact_routes_and_message_is_bounded_raw() {
        let dir = TestDir::new();
        let paths: [PathBuf; 5] = std::array::from_fn(|i| dir.path(&format!("{i}.log")));
        let logger = Logger::open_with_variables(
            &config(
                "{level}|{value}|{message}",
                std::array::from_fn(|i| vec![file_output(&paths[i])]),
            ),
            {
                let mut b = variables::RegistryBuilder::new();
                register_builtins(&mut b).unwrap();
                b.register_value("value").unwrap();
                b.build()
            },
        )
        .unwrap();
        let scope = variables::Scope::new().with_value("value", "raw\\value");
        logger.trace_with_context("x", "line\n", &scope).unwrap();
        logger.debug_with_context("x", "line\n", &scope).unwrap();
        logger.info_with_context("x", "line\n", &scope).unwrap();
        logger.warn_with_context("x", "line\n", &scope).unwrap();
        logger.error_with_context("x", "line\n", &scope).unwrap();
        for (level, path) in LEVELS.into_iter().zip(paths) {
            assert_eq!(
                std::fs::read_to_string(path).unwrap(),
                format!("{}|raw\\\\value|line\\n\n", level.name())
            );
        }
        struct Exact<'a>(&'a std::cell::Cell<usize>);
        impl fmt::Display for Exact<'_> {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                self.0.set(self.0.get() + 1);
                f.write_str(&"x".repeat(MAX_TEXT_BYTES))?;
                panic!("must stop at exactly 4095 raw bytes");
            }
        }
        let calls = std::cell::Cell::new(0);
        assert_eq!(
            render("{message}{message}", Exact(&calls)).len(),
            MAX_RECORD_BYTES
        );
        assert_eq!(calls.get(), 1);
        assert_eq!(render("{message}", "one\\two\n"), "one\\\\two\\n\n");
    }

    #[test]
    fn serde_defaults_and_strict_fields() {
        let cfg: LogConfig = toml::from_str("").unwrap();
        cfg.validate().unwrap();
        assert_eq!(cfg.format, DEFAULT_FORMAT);
        assert_eq!(cfg.directory, std::env::temp_dir().join("maia"));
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
        let json_value: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(json_value["directory"], cfg.directory.to_str().unwrap());
        let decoded: LogConfig = serde_json::from_str(&json).unwrap();
        assert_eq!(decoded.format, cfg.format);
        assert_eq!(decoded.directory, cfg.directory);
        let snapshot = toml::to_string(&cfg).unwrap();
        let toml_value: toml::Value = toml::from_str(&snapshot).unwrap();
        assert_eq!(toml_value["directory"].as_str(), cfg.directory.to_str());
        let decoded: LogConfig = toml::from_str(&snapshot).unwrap();
        assert_eq!(decoded.directory, cfg.directory);
        let explicit: LogConfig = toml::from_str("directory = 'custom/logs'").unwrap();
        assert_eq!(explicit.directory, Path::new("custom/logs"));
        assert!(!format!("{logger:?}").is_empty());
    }

    #[test]
    fn default_file_sink_uses_system_temp_maia() {
        let unique = TestDir::new();
        let relative = Path::new(unique.0.file_name().unwrap()).join("default.log");
        let cfg = file_config("{message}", &relative);
        let path = cfg.resolve_file_path(&relative);
        assert_eq!(path, std::env::temp_dir().join("maia").join(&relative));
        let _cleanup = TestDir(path.parent().unwrap().to_path_buf());
        assert!(!path.parent().unwrap().exists());
        let logger = Logger::open(&cfg).unwrap();
        logger.info("x", "temporary").unwrap();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "temporary\n");
    }

    #[test]
    fn directory_validation_is_static_and_rejects_empty_or_nul() {
        for directory in [PathBuf::new(), PathBuf::from("bad\0directory")] {
            let cfg = LogConfig {
                directory,
                ..LogConfig::default()
            };
            assert!(cfg.validate().is_err());
            assert_eq!(
                Logger::open(&cfg).unwrap_err().kind(),
                io::ErrorKind::InvalidInput
            );
        }
        let dir = TestDir::new();
        let file = dir.path("regular-file");
        std::fs::write(&file, "existing").unwrap();
        for directory in [dir.path("absent/nested"), file] {
            let cfg = LogConfig {
                directory,
                ..LogConfig::default()
            };
            cfg.validate().unwrap();
        }
        assert!(!dir.path("absent").exists());
    }

    #[cfg(windows)]
    #[test]
    fn validates_windows_log_paths_before_creating_directories() {
        let dir = TestDir::new();
        let mut cfg = file_config("{message}", Path::new("nested/log.txt"));
        for path in [
            r"C:relative",
            r"\rooted",
            "/rooted",
            "log.txt:stream",
            "log.txt::$DATA",
            r"\\?\pipe\log",
            r"\\server\pipe\log",
            "logs/con.log",
            "COM2.txt",
            "Lpt²",
            "CONOUT$",
        ] {
            cfg.directory = PathBuf::from(path);
            assert!(cfg.validate().is_err(), "{path}");
            let mut invalid = file_config("{message}", Path::new(path));
            invalid.directory = dir.path("absent");
            assert!(invalid.validate().is_err(), "{path}");
            assert!(!invalid.directory.exists());
        }
        for path in [
            r"C:\logs\app",
            r"\\?\C:\logs\app",
            r"\\server\logs\app",
            r"\\?\UNC\server\logs\app",
            r"\\?\Volume{01234567-89ab-cdef-0123-456789abcdef}\app",
            "logs/console.log",
            "com10.txt",
            "logs/app",
        ] {
            file_config("{message}", Path::new(path))
                .validate()
                .unwrap();
        }
    }

    #[cfg(unix)]
    #[test]
    fn non_utf8_directory_checks_nul_without_lossy_conversion() {
        use std::os::unix::ffi::OsStringExt;
        for (bytes, valid) in [(vec![b'd', 0xff], true), (vec![b'd', 0xff, 0], false)] {
            let cfg = LogConfig {
                directory: std::ffi::OsString::from_vec(bytes).into(),
                ..LogConfig::default()
            };
            assert_eq!(cfg.validate().is_ok(), valid);
            // Serialization deliberately cannot snapshot a non-UTF-8 path.
            assert!(serde_json::to_string(&cfg).is_err());
        }
    }

    #[test]
    fn explicit_directory_and_absolute_file_take_precedence() {
        let dir = TestDir::new();
        let mut cfg = file_config("{message}", Path::new("nested/output.log"));
        cfg.directory = dir.path("explicit");
        let relative_path = dir.path("explicit/nested/output.log");
        assert_eq!(cfg.resolve_file_path("nested/output.log"), relative_path);
        let logger = Logger::open(&cfg).unwrap();
        logger.info("x", "explicit").unwrap();
        assert_eq!(
            std::fs::read_to_string(&relative_path).unwrap(),
            "explicit\n"
        );
        let absolute_path = dir.path("absolute/nested/output.log");
        cfg.outputs = file_config("{message}", &absolute_path).outputs;
        cfg.directory = dir.path("unused/directory");
        assert_eq!(cfg.resolve_file_path(&absolute_path), absolute_path);
        let logger = Logger::open(&cfg).unwrap();
        logger.info("x", "absolute").unwrap();
        assert_eq!(
            std::fs::read_to_string(&absolute_path).unwrap(),
            "absolute\n"
        );
        assert!(!cfg.directory.exists());
        assert!(!dir.path("unused").exists());
    }

    #[test]
    fn console_and_null_sinks_do_not_create_directories() {
        let dir = TestDir::new();
        let mut cfg = LogConfig {
            directory: dir.path("absent/nested"),
            ..LogConfig::default()
        };
        cfg.validate().unwrap();
        Logger::open(&cfg).unwrap();
        assert!(!dir.path("absent").exists());
        for output in [
            vec![],
            vec!["null".into()],
            vec!["/dev/null".into()],
            vec!["dev/null".into()],
        ] {
            cfg.outputs = config("{message}", std::array::from_fn(|_| output.clone())).outputs;
            Logger::open(&cfg).unwrap();
            assert!(!dir.path("absent").exists());
        }
        // A console/null-only configuration need not even have a usable directory.
        let file = dir.path("regular-file");
        std::fs::write(&file, "unchanged").unwrap();
        cfg.directory = file.clone();
        Logger::open(&cfg).unwrap();
        cfg.outputs = LogOutputs::default();
        Logger::open(&cfg).unwrap();
        assert_eq!(std::fs::read_to_string(&file).unwrap(), "unchanged");
    }

    #[test]
    fn recursive_creation_concurrent_opens_and_reopen_append() {
        let dir = TestDir::new();
        let path = dir.path("missing/nested/output.log");
        let cfg = file_config("{message}", &path);
        assert!(!path.parent().unwrap().exists());
        let start = Arc::new(std::sync::Barrier::new(8));
        let threads: Vec<_> = (0..8)
            .map(|slot| {
                let cfg = cfg.clone();
                let start = Arc::clone(&start);
                std::thread::spawn(move || {
                    start.wait();
                    let logger = Logger::open(&cfg).unwrap();
                    logger.info("x", format_args!("thread-{slot}")).unwrap();
                })
            })
            .collect();
        for thread in threads {
            thread.join().unwrap();
        }
        let before = std::fs::read_to_string(&path).unwrap();
        let lines: BTreeSet<_> = before.lines().collect();
        assert_eq!(before.lines().count(), 8);
        for slot in 0..8 {
            assert!(lines.contains(format!("thread-{slot}").as_str()));
        }
        let reopened = Logger::open(&cfg).unwrap();
        reopened.info("x", "reopened").unwrap();
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            format!("{before}reopened\n")
        );
    }

    #[test]
    fn regular_file_parent_is_error_without_fallback() {
        let dir = TestDir::new();
        let parent = dir.path("regular-file");
        std::fs::write(&parent, "untouched").unwrap();
        let mut cfg = file_config("{message}", Path::new("nested/output.log"));
        cfg.directory = parent.clone();
        cfg.validate().unwrap();
        assert!(Logger::open(&cfg).is_err());
        let absolute = parent.join("absolute.log");
        cfg.outputs = file_config("{message}", &absolute).outputs;
        cfg.validate().unwrap();
        assert!(Logger::open(&cfg).is_err());
        assert_eq!(std::fs::read_to_string(&parent).unwrap(), "untouched");
        assert_eq!(std::fs::read_dir(&dir.0).unwrap().count(), 1);
    }

    #[cfg(unix)]
    #[test]
    fn new_parent_directories_are_private_without_chmod_of_existing() {
        use std::os::unix::fs::PermissionsExt;
        let dir = TestDir::new();
        let existing = dir.path("existing");
        std::fs::create_dir(&existing).unwrap();
        std::fs::set_permissions(&existing, std::fs::Permissions::from_mode(0o750)).unwrap();
        let before = std::fs::metadata(&existing).unwrap().permissions().mode();
        let path = existing.join("new/nested/output.log");
        let logger = Logger::open(&file_config("{message}", &path)).unwrap();
        logger.info("x", "private").unwrap();
        for parent in [existing.join("new"), existing.join("new/nested")] {
            assert_eq!(
                std::fs::metadata(parent).unwrap().permissions().mode() & 0o077,
                0
            );
        }
        assert_eq!(
            std::fs::metadata(&existing).unwrap().permissions().mode(),
            before
        );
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
    fn tee_and_append_and_relative_directory_from_cwd() {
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
        let relative_dir = TestDir::new_in(Path::new("."));
        let mut cfg = file_config("{message}", Path::new("nested/relative.log"));
        cfg.directory = relative_dir.path("configured");
        assert!(cfg.directory.is_relative());
        let resolved = cfg.resolve_file_path("nested/relative.log");
        assert_eq!(
            resolved,
            relative_dir.path("configured/nested/relative.log")
        );
        let relative_logger = Logger::open(&cfg).unwrap();
        relative_logger.info("x", "cwd").unwrap();
        drop(relative_logger);
        assert_eq!(std::fs::read_to_string(resolved).unwrap(), "cwd\n");
    }

    #[test]
    fn validation_and_failed_static_open_do_not_touch_filesystem() {
        let dir = TestDir::new();
        let directory = dir.path("missing/nested");
        let path = directory.join("new.log");
        let mut cfg = file_config("{message}", Path::new("new.log"));
        cfg.directory = directory.clone();
        cfg.validate().unwrap();
        assert!(!directory.exists());
        assert!(!path.exists());
        cfg.outputs.error = vec!["invalid".into()];
        assert!(Logger::open(&cfg).is_err());
        assert!(
            !path.exists(),
            "all validation must happen before any file opens"
        );
        assert!(!directory.exists());
        cfg.outputs.error.clear();
        cfg.format = "{invalid-name}".into();
        assert!(Logger::open(&cfg).is_err());
        assert!(!directory.exists());
        assert!(!path.exists());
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
            "{invalid-name}",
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
            logger
                .render(Level::Warn, "core", "hello", 0, 5, &[])
                .unwrap(),
            "1970-01-01T00:00:00.000Z [WARN ] [core] hello\n"
        );
        let default_context = Logger::open(&silent_config("{role}|{generation}|{slot}")).unwrap();
        assert_eq!(
            default_context
                .render(Level::Info, "x", "", 0, 1, &[])
                .unwrap(),
            "unknown|-|-\n"
        );
        let changed =
            default_context.with_context("worker\nrole", Some(u64::MAX), Some(usize::MAX));
        assert_eq!(
            changed.render(Level::Info, "x", "", 0, 1, &[]).unwrap(),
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
            logger.render(Level::Info, "x\ny", "", 0, 1, &[]).unwrap(),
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
    fn direct_http_format_and_custom_fields_alongside_all_builtins() {
        let fields = [
            ("http_host", "example.test"),
            ("request_id", "req-42"),
            ("uri", "/hello?q=猫"),
            ("request_url", "https://example.test/hello?q=猫"),
        ];
        let exact = "{http_host} {request_id} {uri} {request_url}";
        let dir = TestDir::new();
        let path = dir.path("http.log");
        let logger = open_custom(&file_config(exact, &path)).unwrap();
        logger
            .info_with_fields("http", "accepted", &fields)
            .unwrap();
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            "example.test req-42 /hello?q=猫 https://example.test/hello?q=猫\n"
        );
        let logger = open_custom(&silent_config(&format!(
            "{{timestamp}}|{{unix_ms}}|{{level}}|{{pid}}|{{role}}|{{generation}}|{{slot}}|{{target}}|{{message}}|{exact}"
        )))
        .unwrap()
        .with_context("worker", Some(7), Some(2));
        assert_eq!(
            logger
                .render(Level::Info, "http", "accepted", 0, 123, &fields)
                .unwrap(),
            "1970-01-01T00:00:00.000Z|0|INFO|123|worker|7|2|http|accepted|example.test req-42 /hello?q=猫 https://example.test/hello?q=猫\n"
        );
        assert!(
            matches!(&parse_template("{request_id}").unwrap()[0], Part::Field(name, _) if name == "request_id")
        );
        // Custom fields belong in the format, not in an additional config table.
        assert!(toml::from_str::<LogConfig>("[fields]\nrequest_id = 'value'").is_err());
    }

    #[test]
    fn custom_missing_empty_repeated_alignment_and_brace_escaping() {
        let logger = open_custom(&silent_config(
            "{{{request_id}}}|[{empty}]|[{missing}]|[{request_id:<5}]|[{request_id:>5}]|[{request_id:^5}]|[{missing:^4}]|[{empty:>2}]|{Request_id}",
        ))
        .unwrap();
        let fields = [("request_id", "猫咪"), ("empty", "")];
        let expected = "{猫咪}|[]|[-]|[猫咪   ]|[   猫咪]|[ 猫咪  ]|[ -  ]|[  ]|-\n";
        assert_eq!(
            logger.render(Level::Info, "x", "", 0, 1, &fields).unwrap(),
            expected
        );
        let bound = logger.with_fields(&fields).unwrap();
        assert_eq!(
            bound.render(Level::Info, "x", "", 0, 1, &[]).unwrap(),
            expected
        );
        assert_eq!(
            bound
                .render(Level::Info, "x", "", 0, 1, &[("request_id", "")])
                .unwrap(),
            "{}|[]|[-]|[     ]|[     ]|[     ]|[ -  ]|[  ]|-\n"
        );
    }

    #[test]
    fn custom_values_escape_once_across_binding_merge_clone_and_context() {
        let logger = open_custom(&silent_config("{request_id}|{other}|{role}")).unwrap();
        let raw = "a\nb\rc\td\0e\u{1b}f\\g\u{85}\u{2028}\u{2029}";
        let escaped = "a\\nb\\rc\\td\\0e\\u{1b}f\\\\g\\u{85}\\u{2028}\\u{2029}";
        let bound = logger.with_fields(&[("request_id", raw)]).unwrap();
        let cloned = bound.clone();
        assert!(Arc::ptr_eq(&bound.fields, &cloned.fields));
        let context = cloned.with_context("worker", Some(3), Some(4));
        assert!(Arc::ptr_eq(&bound.fields, &context.fields));
        let merged = context.with_fields(&[("other", "extra\\value")]).unwrap();
        assert!(Arc::ptr_eq(
            &bound.fields["request_id"],
            &merged.fields["request_id"]
        ));
        assert_eq!(
            merged.render(Level::Info, "x", "", 0, 1, &[]).unwrap(),
            format!("{escaped}|extra\\\\value|worker\n")
        );
        assert_eq!(
            merged
                .render(Level::Info, "x", "", 0, 1, &[("request_id", raw)])
                .unwrap(),
            format!("{escaped}|extra\\\\value|worker\n")
        );
        assert_eq!(
            bound.render(Level::Info, "x", "", 0, 1, &[]).unwrap(),
            format!("{escaped}|-|unknown\n")
        );
    }

    #[test]
    fn bound_fields_merge_override_and_record_isolation_with_context() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<Logger>();
        let dir = TestDir::new();
        let path = dir.path("bindings.log");
        let root = open_custom(&file_config("{role}|{a}|{b}|{c}", &path)).unwrap();
        let parent = root.with_fields(&[("a", "parent"), ("b", "keep")]).unwrap();
        let child = parent.with_fields(&[("a", "child"), ("c", "new")]).unwrap();
        let child = child.with_context("worker", Some(1), Some(2));
        child
            .info_with_fields("x", "", &[("a", "record"), ("b", "")])
            .unwrap();
        child.info("x", "").unwrap();
        parent.info("x", "").unwrap();
        root.info("x", "").unwrap();
        let moved_clone = child.clone();
        std::thread::spawn(move || moved_clone.info("x", "").unwrap())
            .join()
            .unwrap();
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            "worker|record||new\nworker|child|keep|new\nunknown|parent|keep|-\nunknown|-|-|-\nworker|child|keep|new\n"
        );
        assert!(Arc::ptr_eq(
            &child.fields,
            &child.with_fields(&[]).unwrap().fields
        ));
        assert!(Arc::ptr_eq(&child.inner, &parent.inner));
    }

    #[test]
    fn borrowed_and_shared_values_never_leak_into_following_records() {
        let dir = TestDir::new();
        let path = dir.path("borrowed.log");
        let root = open_custom(&file_config("{request_id}|{uri}|{request_url}", &path)).unwrap();
        let mut owned = String::from("bound-before");
        let bound = root.with_fields(&[("request_id", &owned)]).unwrap();
        owned.clear();
        owned.push_str("bound-after");
        {
            let shared: Arc<str> = Arc::from("shared\\id");
            let uri = String::from("/borrowed\nuri");
            bound
                .info_with_fields("http", "", &[("request_id", &shared), ("uri", &uri)])
                .unwrap();
            assert_eq!(Arc::strong_count(&shared), 1);
        }
        bound.info("http", "").unwrap();
        root.info("core", "").unwrap();
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            "shared\\\\id|/borrowed\\nuri|-\nbound-before|-|-\n-|-|-\n"
        );
    }

    #[test]
    fn reserved_custom_keys_rejected_before_display_even_when_unused() {
        let dir = TestDir::new();
        let path = dir.path("reserved.log");
        let active = open_custom(&file_config("{message}", &path)).unwrap();
        let disabled = open_custom(&silent_config("{message}")).unwrap();
        for name in [
            "timestamp",
            "unix_ms",
            "level",
            "pid",
            "role",
            "generation",
            "slot",
            "target",
            "message",
        ] {
            let fields = [(name, "forbidden")];
            assert_eq!(
                active.with_fields(&fields).unwrap_err().kind(),
                io::ErrorKind::InvalidInput
            );
            assert_eq!(
                disabled.with_fields(&fields).unwrap_err().kind(),
                io::ErrorKind::InvalidInput
            );
            assert_eq!(
                active
                    .log_with_fields(Level::Info, "x", PanicsOnDisplay, &fields)
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::InvalidInput
            );
        }
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "");
    }

    #[test]
    fn custom_name_grammar_length_and_case_sensitivity() {
        let dir = TestDir::new();
        let path = dir.path("names.log");
        let active = open_custom(&file_config("{message}", &path)).unwrap();
        let long = "x".repeat(65);
        let huge = "x".repeat(1_000_000);
        for name in [
            "", "0name", "hy-phen", "a.b", "a b", " x", "x ", "x:y", "x{y", "é", "中文",
            "a\u{301}", "a\n", "a\0", &long, &huge,
        ] {
            let fields = [(name, "unused")];
            let error = active.with_fields(&fields).unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
            assert!(
                error.to_string().len() < 256,
                "error must not copy a huge name"
            );
            let error = active
                .info_with_fields("x", PanicsOnDisplay, &fields)
                .unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
            assert!(error.to_string().len() < 256);
            assert!(validate_field_name(name).is_err());
            assert!(silent_config(&format!("{{{name}}}")).validate().is_err());
        }
        let max_name = "A".repeat(64);
        for name in [
            "_",
            "_0",
            "AZaz09_",
            "Level",
            "HTTP_HOST",
            "http_host",
            &max_name,
        ] {
            active.with_fields(&[(name, "valid")]).unwrap();
            active
                .info_with_fields("x", "ok", &[(name, "valid")])
                .unwrap();
            silent_config(&format!("{{{name}}}")).validate().unwrap();
        }
        let logger = open_custom(&silent_config("{http_host}|{HTTP_HOST}|{Level}|{level}"))
            .unwrap()
            .with_fields(&[
                ("http_host", "lower"),
                ("HTTP_HOST", "upper"),
                ("Level", "custom"),
            ])
            .unwrap();
        assert_eq!(
            logger.render(Level::Info, "x", "", 0, 1, &[]).unwrap(),
            "lower|upper|custom|INFO\n"
        );
    }

    #[test]
    fn duplicate_custom_keys_rejected_without_changing_bound_values() {
        let dir = TestDir::new();
        let path = dir.path("duplicates.log");
        let parent = open_custom(&file_config("{request_id}", &path))
            .unwrap()
            .with_fields(&[("request_id", "parent")])
            .unwrap();
        for fields in [
            [("request_id", "a"), ("request_id", "b")],
            [("unused", ""), ("unused", "")],
        ] {
            assert_eq!(
                parent.with_fields(&fields).unwrap_err().kind(),
                io::ErrorKind::InvalidInput
            );
            assert_eq!(
                parent
                    .info_with_fields("x", PanicsOnDisplay, &fields)
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::InvalidInput
            );
        }
        let child = parent.with_fields(&[("request_id", "child")]).unwrap();
        child.info("x", "").unwrap();
        parent.info("x", "").unwrap();
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "child\nparent\n");
    }

    #[test]
    fn field_caps_are_checked_first_and_binding_merge_has_own_limit() {
        let dir = TestDir::new();
        let path = dir.path("caps.log");
        let logger = open_custom(&file_config("{f0}|{f63}|{r0}|{r63}", &path)).unwrap();
        let keys: Vec<_> = (0..65).map(|n| format!("f{n}")).collect();
        let fields: Vec<_> = keys.iter().map(|key| (key.as_str(), "bound")).collect();
        let bound = logger.with_fields(&fields[..64]).unwrap();
        assert_eq!(bound.fields.len(), 64);
        let replaced = bound.with_fields(&fields[..64]).unwrap();
        assert_eq!(replaced.fields.len(), 64);
        for fields in [&fields[..], &[("message", "invalid"); 65][..]] {
            for error in [
                logger.with_fields(fields).unwrap_err(),
                logger
                    .info_with_fields("x", PanicsOnDisplay, fields)
                    .unwrap_err(),
            ] {
                assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
                assert_eq!(
                    error.to_string(),
                    "at most 64 custom log fields are allowed"
                );
            }
        }
        for fields in [
            &[("extra", "x")][..],
            &[("f0", "override"), ("extra", "x")][..],
        ] {
            assert_eq!(
                bound.with_fields(fields).unwrap_err().kind(),
                io::ErrorKind::InvalidInput
            );
        }
        let child = bound.with_fields(&[("f0", "override")]).unwrap();
        let request_keys: Vec<_> = (0..64).map(|n| format!("r{n}")).collect();
        let record: Vec<_> = request_keys
            .iter()
            .map(|key| (key.as_str(), "record"))
            .collect();
        // The per-record cap is independent from the bound-map cap.
        child.info_with_fields("x", "", &record).unwrap();
        bound.info_with_fields("x", "", &fields[..64]).unwrap();
        bound.info("x", "").unwrap();
        assert_eq!(
            std::fs::read_to_string(&path).unwrap(),
            "override|bound|record|record\nbound|bound|-|-\nbound|bound|-|-\n"
        );
    }

    #[test]
    fn level_helpers_with_fields_keep_exact_routing_and_legacy_core_log() {
        let dir = TestDir::new();
        let paths: [PathBuf; 5] = std::array::from_fn(|index| dir.path(&format!("{index}.log")));
        let core = open_custom(&config(
            "{level}|{request_id}|{message}",
            std::array::from_fn(|index| vec![file_output(&paths[index])]),
        ))
        .unwrap();
        let module = core.with_fields(&[("request_id", "bound")]).unwrap();
        let fields = [("request_id", "record")];
        module.trace_with_fields("http", "new", &fields).unwrap();
        module.debug_with_fields("http", "new", &fields).unwrap();
        module.info_with_fields("http", "new", &fields).unwrap();
        module.warn_with_fields("http", "new", &fields).unwrap();
        module.error_with_fields("http", "new", &fields).unwrap();
        module.trace("http", "legacy").unwrap();
        module.debug("http", "legacy").unwrap();
        module.info("http", "legacy").unwrap();
        module.warn("http", "legacy").unwrap();
        module.error("http", "legacy").unwrap();
        for (index, level) in LEVELS.iter().enumerate() {
            core.log(*level, "core", "core").unwrap();
            let name = level.name();
            assert_eq!(
                std::fs::read_to_string(&paths[index]).unwrap(),
                format!("{name}|record|new\n{name}|bound|legacy\n{name}|-|core\n")
            );
        }
    }

    #[test]
    fn disabled_custom_field_logging_skips_display_and_field_validation() {
        for output in [
            vec![],
            vec!["null".into()],
            vec!["/dev/null".into()],
            vec!["dev/null".into()],
        ] {
            let logger = open_custom(&config(
                "{message}|{request_id}",
                std::array::from_fn(|_| output.clone()),
            ))
            .unwrap();
            let invalid = [("message", "reserved"); 65];
            for fields in [
                &invalid[..],
                &[("bad-key", "x")][..],
                &[("same", "1"), ("same", "2")][..],
            ] {
                for level in LEVELS {
                    logger
                        .log_with_fields(level, "x", PanicsOnDisplay, fields)
                        .unwrap();
                }
                logger
                    .trace_with_fields("x", PanicsOnDisplay, fields)
                    .unwrap();
                logger
                    .debug_with_fields("x", PanicsOnDisplay, fields)
                    .unwrap();
                logger
                    .info_with_fields("x", PanicsOnDisplay, fields)
                    .unwrap();
                logger
                    .warn_with_fields("x", PanicsOnDisplay, fields)
                    .unwrap();
                logger
                    .error_with_fields("x", PanicsOnDisplay, fields)
                    .unwrap();
                assert_eq!(
                    logger.with_fields(fields).unwrap_err().kind(),
                    io::ErrorKind::InvalidInput
                );
            }
        }
    }

    #[test]
    fn huge_custom_utf8_values_and_bound_storage_remain_bounded() {
        let logger =
            open_custom(&silent_config("prefix|{request_id}|{request_id}|suffix")).unwrap();
        for value in [
            "x".repeat(100_000),
            "你".repeat(100_000),
            "🐈".repeat(100_000),
            "\n\\".repeat(100_000),
        ] {
            let fields = [("request_id", value.as_str())];
            let bound = logger.with_fields(&fields).unwrap();
            assert!(bound.fields["request_id"].len() <= MAX_TEXT_BYTES);
            assert!(std::str::from_utf8(bound.fields["request_id"].as_bytes()).is_ok());
            let from_bound = bound.render(Level::Info, "x", "", 0, 1, &[]).unwrap();
            let from_record = logger.render(Level::Info, "x", "", 0, 1, &fields).unwrap();
            assert_eq!(from_bound, from_record);
            assert!(from_record.len() <= MAX_RECORD_BYTES);
            assert!(from_record.len() > MAX_RECORD_BYTES - 4);
            assert!(from_record.ends_with('\n'));
            assert_eq!(from_record.bytes().filter(|ch| *ch == b'\n').count(), 1);
            assert!(std::str::from_utf8(from_record.as_bytes()).is_ok());
        }
    }

    #[test]
    fn full_record_stops_later_fields_and_unreferenced_values_are_not_rendered() {
        let logger = open_custom(&silent_config("{uri}{message}{request_url}")).unwrap();
        let huge = "🐈".repeat(100_000);
        // Exact capacity, as well as overflow, stops before evaluating Display.
        for value in [
            "x".repeat(MAX_TEXT_BYTES),
            "x".repeat(MAX_TEXT_BYTES + 1),
            format!("{}猫", "x".repeat(MAX_TEXT_BYTES - 3)),
        ] {
            let record = logger
                .render(
                    Level::Info,
                    "x",
                    PanicsOnDisplay,
                    0,
                    1,
                    &[("uri", &value), ("request_url", &huge)],
                )
                .unwrap();
            assert_eq!(record.len(), MAX_RECORD_BYTES);
            assert!(record.ends_with('\n'));
            let bound = logger.with_fields(&[("uri", &value)]).unwrap();
            assert_eq!(
                bound
                    .render(Level::Info, "x", PanicsOnDisplay, 0, 1, &[])
                    .unwrap(),
                record
            );
        }
        let short = open_custom(&silent_config("{used}")).unwrap();
        let keys: Vec<_> = (0..63).map(|n| format!("unused{n}")).collect();
        let mut fields: Vec<_> = keys
            .iter()
            .map(|key| (key.as_str(), huge.as_str()))
            .collect();
        fields.push(("used", "ok"));
        assert_eq!(
            short
                .render(Level::Info, "x", PanicsOnDisplay, 0, 1, &fields)
                .unwrap(),
            "ok\n"
        );
        assert_eq!(
            short.render(Level::Info, "x", "", 0, 1, &[]).unwrap(),
            "-\n"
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
    fn replacing_a_shared_file_waits_for_writes_and_updates_all_clones() {
        let dir = TestDir::new();
        let path = dir.path("old.log");
        let config = file_config("{message}", &path);
        assert_eq!(config.file_paths(), std::slice::from_ref(&path));
        let logger = Logger::open(&config).unwrap();
        let clone = logger.clone();
        let next = dir.path("new.log");
        let file = Arc::new(Logger::open_file(&next).unwrap());
        assert_eq!(logger.files().count(), 1);
        let writing = logger.inner.files[0].read().unwrap();
        assert!(!logger.try_replace_file(0, &file).unwrap());
        drop(writing);
        logger.warn("x", "old").unwrap();
        assert!(logger.try_replace_file(0, &file).unwrap());
        assert!(logger.try_replace_file(1, &file).is_err());
        clone.info("x", "new").unwrap();
        logger.error("x", "also new").unwrap();
        assert_eq!(std::fs::read_to_string(path).unwrap(), "old\n");
        assert_eq!(std::fs::read_to_string(next).unwrap(), "new\nalso new\n");
    }

    #[test]
    fn failed_sink_still_attempts_later_sinks_and_returns_first_error() {
        let dir = TestDir::new();
        let bad_path = dir.path("read-only.log");
        std::fs::write(&bad_path, "untouched\n").unwrap();
        let good_path = dir.path("good.log");
        let mut routes: [Vec<Sink>; 5] = std::array::from_fn(|_| vec![]);
        let bad = File::open(&bad_path).unwrap();
        let good = OpenOptions::new()
            .append(true)
            .create(true)
            .open(&good_path)
            .unwrap();
        routes[Level::Info.index()] = vec![Sink::File(0), Sink::File(1), Sink::File(0)];
        let logger = Logger {
            queue: None,
            inner: Arc::new(Inner {
                worker_queue_records: LogConfig::default().worker_queue_records,
                worker_queue_wait_ms: 0,
                variables: builtin_variables(),
                parts: parse_template("{message}").unwrap(),
                routes,
                files: vec![RwLock::new(Arc::new(bad)), RwLock::new(Arc::new(good))],
            }),
            context: Arc::clone(&Logger::default().context),
            fields: Arc::new(BTreeMap::new()),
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
    #[cfg(unix)]
    fn worker_does_not_block_on_slow_output_and_rejects_excess_records() {
        assert_eq!(LogConfig::default().worker_queue_records, 1024);
        for capacity in [1024, 4096] {
            check_blocked_worker_queue(capacity);
        }
    }

    #[cfg(unix)]
    fn check_blocked_worker_queue(capacity: usize) {
        use std::io::Read;
        use std::os::{fd::OwnedFd, unix::net::UnixStream};
        use std::time::Duration;

        let (mut sink, mut peer) = UnixStream::pair().unwrap();
        sink.set_nonblocking(true).unwrap();
        let mut filled = 0;
        loop {
            match sink.write(&[0; MAX_RECORD_BYTES]) {
                Ok(n) => filled += n,
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                other => panic!("failed to fill socket: {other:?}"),
            }
        }
        sink.set_nonblocking(false).unwrap();
        sink.set_write_timeout(Some(Duration::from_secs(2)))
            .unwrap();
        peer.set_read_timeout(Some(Duration::from_secs(3))).unwrap();
        let mut logger = Logger::open(&LogConfig {
            worker_queue_records: capacity,
            format: "{message}".into(),
            ..LogConfig::default()
        })
        .unwrap()
        .with_context("worker", Some(1), Some(0));
        let inner = Arc::get_mut(&mut logger.inner).unwrap();
        inner
            .files
            .push(RwLock::new(Arc::new(File::from(OwnedFd::from(sink)))));
        inner.routes[Level::Info.index()] = vec![Sink::File(0)];
        let (logger, writer) = logger.with_worker_writer().unwrap();
        let mut sent = 0;
        // A blocked writer can hold one file batch of up to 1024 short
        // records in addition to those still in the queue.
        for _ in 0..=capacity + 1024 {
            match logger.info("test", "queued") {
                Ok(()) => sent += 1,
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => break,
                other => panic!("unexpected queue result: {other:?}"),
            }
        }
        assert!((capacity..=capacity + 1024).contains(&sent));
        assert_eq!(logger.dropped_records(), 1);
        peer.read_exact(&mut vec![0; filled]).unwrap();
        let expected = "queued\n".repeat(sent);
        let mut bytes = vec![0; expected.len()];
        peer.read_exact(&mut bytes).unwrap();
        assert_eq!(bytes, expected.as_bytes());
        drop(writer);
        assert_eq!(logger.failed_batches(), 0);
    }

    #[test]
    fn worker_drain_includes_clones_and_preserves_independent_master_logger() {
        let dir = TestDir::new();
        let path = dir.path("drain.log");
        let master = Logger::open(&file_config("{role} {message}", &path)).unwrap();
        let (worker, writer) = master.clone().with_worker_writer().unwrap();
        let child = worker.with_context("worker", Some(2), Some(1));
        for i in 0..500 {
            child.info("test", i).unwrap();
        }
        drop(writer);
        assert_eq!(
            worker.info("test", "late").unwrap_err().kind(),
            io::ErrorKind::BrokenPipe
        );
        master.info("test", "after").unwrap();
        let mut expected: String = (0..500).map(|i| format!("worker {i}\n")).collect();
        expected.push_str("unknown after\n");
        assert_eq!(std::fs::read_to_string(path).unwrap(), expected);
        let silent = Logger::open(&silent_config("{message}")).unwrap();
        let (_, writer) = silent.with_worker_writer().unwrap();
        assert!(writer.is_none());
    }

    #[test]
    fn clones_concurrently_append_whole_records() {
        let dir = TestDir::new();
        let path = dir.path("missing/nested/concurrent.log");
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

    #[cfg(windows)]
    #[test]
    fn worker_uses_unique_files_in_first_use_order_without_reopening_paths() {
        let dir = TestDir::new();
        let mut cfg = silent_config("{message}");
        cfg.directory = dir.0.clone();
        cfg.outputs.trace = vec!["file:z.log".into()];
        cfg.outputs.info = vec!["file:a.log".into(), "file:z.log".into()];
        cfg.outputs.error = vec!["file:m.log".into(), "file:a.log".into()];
        let master = Logger::open(&cfg).unwrap();

        // Supply independent handles in exactly the order sent by the master.
        // A worker must never recreate a missing directory or open new files.
        cfg.directory = dir.path("absent");
        let mut files = master.files();
        let mut requested = Vec::new();
        let worker = Logger::open_with_files(&cfg, builtin_variables(), |path| {
            requested.push(path.to_owned());
            files.next().expect("missing master log handle").try_clone()
        })
        .unwrap();
        assert_eq!(
            requested,
            ["z.log", "a.log", "m.log"].map(|name| cfg.directory.join(name))
        );
        assert!(files.next().is_none());
        drop(files);
        drop(master);
        assert_eq!(worker.files().count(), 3);
        worker.trace("test", "trace").unwrap();
        worker.info("test", "info").unwrap();
        worker.error("test", "error").unwrap();
        assert!(!cfg.directory.exists());
        for (name, expected) in [
            ("z.log", "trace\ninfo\n"),
            ("a.log", "info\nerror\n"),
            ("m.log", "error\n"),
        ] {
            assert_eq!(std::fs::read_to_string(dir.path(name)).unwrap(), expected);
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn descriptors_shared_within_open_but_independent_between_opens() {
        let dir = TestDir::new();
        let path = dir.path("shared.log");
        let mut cfg = file_config("{message}", &path);
        cfg.directory = dir.0.clone();
        cfg.outputs.info = vec!["file:shared.log".into()];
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
