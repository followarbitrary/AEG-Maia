//! Serve files under an open directory without following links.

mod conditions;
#[cfg(target_os = "linux")]
mod hot;
mod pool;
#[cfg(windows)]
mod windows;
#[cfg(windows)]
use windows::open_at;

use crate::compression::{self, Coding, Preferences};
use crate::types::{
    BodyMode, Exchange, ExchangePoll, Handler, Header, HttpContext, Reply, Response, StreamResponse,
};
use crate::{CompressionConfig, ExchangeContext};
use conditions::{Conditions, Encoding, FileInfo, Selection};
use pool::{Pending, Pool, Slot};
use std::fs::File;
use std::io::{self, Read, Seek, SeekFrom};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::task::Waker;

#[cfg(any(unix, windows))]
use std::ffi::{CStr, CString};
#[cfg(unix)]
use {
    std::ffi::OsStr,
    std::os::fd::{AsRawFd, FromRawFd},
    std::os::unix::{
        ffi::OsStrExt,
        fs::{MetadataExt, OpenOptionsExt},
    },
};

/// Stream regular files for GET and HEAD using the complete normalized path.
/// GET supports a single byte range. Validators are derived from the pinned
/// file's metadata, so publish updates by atomically replacing the file.
/// A trailing slash selects index.html. No directory listings, dot-prefixed
/// components, symlinks or multiply linked files are served. Use a dedicated
/// public directory that untrusted users cannot modify. Lookup and reads run
/// in a bounded file pool shared by all static roots on the worker.
#[derive(Debug, Clone)]
pub struct StaticFileHandler {
    #[cfg(any(unix, windows))]
    root: Arc<File>,
    #[cfg(target_os = "linux")]
    pub(crate) local_sendfile: bool,
    headers: Arc<[Header]>,
    compression: Option<CompressionConfig>,
    exact_path: Option<Arc<str>>,
}

// One spare set per worker thread. The wire encoder has copied the fields
// before they return here. Never share storage with a live response.
#[cfg(any(target_os = "linux", test))]
thread_local! {
    static DEFAULT_FIELDS: std::cell::Cell<Vec<Header>> = const { std::cell::Cell::new(Vec::new()) };
}

#[cfg(any(target_os = "linux", test))]
pub(crate) fn recycle_fields(mut fields: Vec<Header>) {
    let [kind, options, ranges, tag, modified] = fields.as_slice() else {
        return;
    };
    if fields.capacity() == 5
        && kind.name == "Content-Type"
        && options.name == "X-Content-Type-Options"
        && options.value == "nosniff"
        && ranges.name == "Accept-Ranges"
        && ranges.value == "bytes"
        && tag.name == "ETag"
        && modified.name == "Last-Modified"
        && fields
            .iter()
            .all(|h| h.name.capacity() <= 64 && h.value.capacity() <= 64)
    {
        fields[0].value.clear();
        fields[3].value.clear();
        fields[4].value.clear();
        DEFAULT_FIELDS.set(fields);
    }
}

impl Handler for StaticFileHandler {
    fn cache_kind(&self) -> crate::handlers::CacheKind {
        // Negotiated files must participate in Accept-Encoding cache keys
        // even on an identity response or a missing sidecar.
        if self.compression.is_some()
            || self
                .headers
                .iter()
                .any(|field| field.name.eq_ignore_ascii_case("vary"))
        {
            crate::handlers::CacheKind::NegotiatedFile
        } else {
            crate::handlers::CacheKind::Static
        }
    }

    fn on_worker_start(&self, worker: &ExchangeContext) -> Result<(), String> {
        file_pool(worker).map(|_| ())
    }

    fn begin_body(&self, _ctx: &HttpContext) -> Result<BodyMode, u16> {
        Ok(BodyMode::Discard)
    }

    fn respond(&self, ctx: &HttpContext) -> Reply {
        if !matches!(ctx.method.as_str(), "GET" | "HEAD") {
            return Response {
                status: 405,
                headers: vec![Header {
                    name: "Allow".into(),
                    value: "GET, HEAD".into(),
                }],
                body: Default::default(),
            }
            .into();
        }
        let mut handler = self.clone();
        match handler.take_path(ctx.path()) {
            Some(path) => {
                let conditions = Conditions::capture(ctx);
                Reply::Pending(Box::new(Open {
                    preferences: self
                        .compression
                        .map(|_| Preferences::capture(ctx))
                        .unwrap_or_default(),
                    condition_bytes: conditions.buffered_bytes(),
                    conditions,
                    handler,
                    path,
                    head: ctx.method == "HEAD",
                    waiting: None,
                    pending: None,
                    prefetch: 0,
                    credited: false,
                    #[cfg(target_os = "linux")]
                    direct: false,
                }))
            }
            None => Response {
                status: 400,
                headers: vec![],
                body: Default::default(),
            }
            .into(),
        }
    }
}

impl StaticFileHandler {
    /// Pin a directory for the lifetime of the handler. Requires Unix openat.
    #[cfg(unix)]
    pub fn open(root: &Path) -> Result<Self, String> {
        let file = File::options()
            .read(true)
            .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW | libc::O_NONBLOCK)
            // A trailing slash would otherwise cause a final link to be followed.
            .open(root.components().as_path())
            .map_err(|error| format!("HTTP static_root {}: {error}", root.display()))?;
        Ok(Self {
            #[cfg(target_os = "linux")]
            local_sendfile: hot::supported(&file),
            root: Arc::new(file),
            headers: Arc::default(),
            compression: None,
            exact_path: None,
        })
    }

    /// Pin a directory and resolve every request relative to its handle.
    #[cfg(windows)]
    pub fn open(root: &Path) -> Result<Self, String> {
        let file = windows::open_root(root)
            .map_err(|error| format!("HTTP static_root {}: {error}", root.display()))?;
        Ok(Self {
            root: Arc::new(file),
            headers: Arc::default(),
            compression: None,
            exact_path: None,
        })
    }

    #[cfg(not(any(unix, windows)))]
    pub fn open(_root: &Path) -> Result<Self, String> {
        Err("HTTP static_root requires Unix or Windows".into())
    }

    pub(crate) fn with_headers(mut self, headers: Vec<Header>) -> Self {
        self.headers = headers.into();
        self
    }

    pub(crate) fn with_compression(mut self, config: Option<CompressionConfig>) -> Self {
        self.compression = config.filter(|c| {
            c.enabled()
                && !self
                    .headers
                    .iter()
                    .any(|h| h.name.eq_ignore_ascii_case("content-encoding"))
        });
        self
    }

    pub(crate) fn with_exact_path(mut self, path: &str) -> Self {
        self.exact_path = Some(path.into());
        self
    }

    // Move the configured path from the per-request clone. A custom router
    // can delegate a different target, so normalize and compare every time.
    fn take_path(&mut self, path: &str) -> Option<Arc<str>> {
        let normalized = crate::matcher::normalize_path(path)?;
        Some(match self.exact_path.take() {
            Some(shared) if *shared == *normalized => shared,
            _ => normalized.into(),
        })
    }

    fn headers(&self, selected: &Selection) -> Vec<Header> {
        #[cfg(any(target_os = "linux", test))]
        if self.compression.is_none() && self.headers.is_empty() && selected.status == 200 {
            let mut fields = DEFAULT_FIELDS.take();
            if let [kind, _, _, tag, modified] = fields.as_mut_slice() {
                kind.value.push_str(selected.mime);
                selected
                    .info
                    .write_validators(&mut tag.value, &mut modified.value);
                return fields;
            }
        }
        let content_range = selected.content_range();
        let mut headers = if matches!(selected.status, 412 | 416) {
            // Do not attach a file's encoding or cache lifetime to an
            // empty error specific to this client's preconditions.
            let mut fields = Vec::with_capacity(5);
            fields.push(Header {
                name: "Cache-Control".into(),
                value: "no-store".into(),
            });
            fields
        } else {
            let mut fields = Vec::with_capacity(
                self.headers.len()
                    + 5
                    + usize::from(content_range.is_some())
                    + 2 * usize::from(self.compression.is_some()),
            );
            fields.extend_from_slice(&self.headers);
            if let Encoding::Precompressed(coding) = selected.encoding {
                compression::strip_digests(&mut fields);
                fields.push(Header {
                    name: "Content-Encoding".into(),
                    value: coding.name().into(),
                });
            }
            for (name, value) in [
                ("Content-Type", selected.mime),
                ("X-Content-Type-Options", "nosniff"),
            ] {
                if !self
                    .headers
                    .iter()
                    .any(|h| h.name.eq_ignore_ascii_case(name))
                {
                    fields.push(Header {
                        name: name.into(),
                        value: value.into(),
                    });
                }
            }
            fields
        };
        if self.compression.is_some() {
            compression::vary(&mut headers);
        }
        let mut tag = selected.encoding.tag_buffer();
        let mut modified = String::with_capacity(29);
        selected.info.write_validators(&mut tag, &mut modified);
        headers.extend([
            Header {
                name: "Accept-Ranges".into(),
                value: "bytes".into(),
            },
            Header {
                name: "ETag".into(),
                value: tag,
            },
            Header {
                name: "Last-Modified".into(),
                value: modified,
            },
        ]);
        if let Some(value) = content_range {
            headers.push(Header {
                name: "Content-Range".into(),
                value,
            });
        }
        headers
    }

    #[cfg(not(any(unix, windows)))]
    fn lookup(&self, _path: &str) -> Option<Original> {
        None
    }

    #[cfg(any(unix, windows))]
    fn lookup(&self, path: &str) -> Option<Original> {
        let mut parts = path.strip_prefix('/')?.split('/');
        let leaf = parts.next_back()?;
        let leaf = component(if leaf.is_empty() { "index.html" } else { leaf })?;
        let mut directory = None::<File>;
        for part in parts {
            let parent = directory.as_ref().unwrap_or(&self.root);
            directory = Some(open_at(parent, &component(part)?, true)?.0);
        }
        let (file, info) = open_at(directory.as_ref().unwrap_or(&self.root), &leaf, false)?;
        Some(Original {
            file,
            info,
            mime: content_type(&leaf),
            directory,
            leaf,
        })
    }
}

const BLOCK: usize = 8192;
const LARGE_BLOCK: usize = 64 * 1024;
#[cfg(target_os = "linux")]
type Opened = (File, FileInfo, &'static str);

// Resolve the original first. A sibling is only eligible in the very
// same pinned directory, with the same regular-file and link checks.
struct Original {
    file: File,
    info: FileInfo,
    mime: &'static str,
    #[cfg(any(unix, windows))]
    directory: Option<File>,
    #[cfg(any(unix, windows))]
    leaf: CString,
}

impl Original {
    #[cfg(any(unix, windows))]
    fn sidecar(&self, root: &File, coding: Coding) -> Option<(File, FileInfo)> {
        let suffix = match coding {
            Coding::Brotli => b".br",
            Coding::Gzip => b".gz",
        };
        let name = CString::new([self.leaf.as_bytes(), suffix].concat()).ok()?;
        let parent = self.directory.as_ref().unwrap_or(root);
        let (file, info) = open_at(parent, &name, false)?;
        (info.length > 0 && info.mtime >= self.info.mtime).then_some((file, info))
    }

    fn select(
        self,
        handler: &StaticFileHandler,
        conditions: &Conditions,
        preferences: Preferences,
    ) -> Option<(File, Selection)> {
        let select = |info, encoding| conditions.select(info, self.mime, encoding);
        if let Some(config) = handler.compression {
            for coding in preferences.codings() {
                #[cfg(any(unix, windows))]
                if config.precompressed && compression::may_encode(&handler.headers) {
                    if let Some((file, info)) = self.sidecar(&handler.root, coding) {
                        return Some((file, select(info, Encoding::Precompressed(coding))));
                    }
                }
                if coding.dynamic(config)
                    && !conditions.has_range()
                    && compression::transformable(
                        &handler.headers,
                        self.mime,
                        Some(self.info.length),
                        config.min_length,
                    )
                {
                    return Some((self.file, select(self.info, Encoding::Dynamic(coding))));
                }
            }
            if !preferences.identity() {
                return None;
            }
        }
        Some((self.file, select(self.info, Encoding::Identity)))
    }
}

// Keep room for both sets of headers within the 2 KiB static lease.
const PREFETCH: usize = 1024;
enum Lookup {
    Missing,
    NotAcceptable,
    Stream(File, Selection),
    Complete(Vec<u8>, Selection),
}

impl StaticFileHandler {
    fn open_body(
        &self,
        path: &str,
        conditions: Conditions,
        preferences: Preferences,
        prefetch: usize,
        #[cfg(target_os = "linux")] candidate: Option<hot::Candidate>,
    ) -> Result<Lookup, u16> {
        let Some(original) = self.lookup(path) else {
            return Ok(Lookup::Missing);
        };
        let Some((mut file, selected)) = original.select(self, &conditions, preferences) else {
            return Ok(Lookup::NotAcceptable);
        };
        let length = selected.length();
        // Seek only on the pool. The descriptor must also be positioned for
        // fallback if a native sender is unavailable before the first send.
        if length > 0 && selected.bytes.start != 0 {
            file.seek(SeekFrom::Start(selected.bytes.start))
                .map_err(|_| 500u16)?;
        }
        if length == 0
            || length > prefetch as u64
            || matches!(selected.encoding, Encoding::Dynamic(_))
        {
            return Ok(Lookup::Stream(file, selected));
        }
        // Read the same validated descriptor before waking the worker.
        // A short file fails before the response head can be committed.
        let mut bytes = vec![0; length as usize];
        file.read_exact(&mut bytes).map_err(|_| 500u16)?;
        #[cfg(target_os = "linux")]
        if let Some(candidate) = candidate {
            candidate.record(&file, bytes.len());
        }
        Ok(Lookup::Complete(bytes, selected))
    }
}

pub(super) struct Files {
    pool: OnceLock<Result<Pool, String>>,
    #[cfg(target_os = "linux")]
    recent: OnceLock<Arc<hot::Recent>>,
    block_size: usize,
    prefetch: bool,
    large_blocks: Arc<AtomicUsize>,
    pub(super) budget: Option<crate::admission::BufferHint>,
}

impl Files {
    pub(super) fn new(config: &crate::HttpConfig, workers: usize) -> Self {
        Self {
            pool: OnceLock::new(),
            #[cfg(target_os = "linux")]
            recent: OnceLock::new(),
            budget: None,
            prefetch: crate::admission::can_reuse_http1(config),
            // Leave at least half of even a small budget for transport I/O.
            block_size: (config.max_buffer_bytes / 2).clamp(1, BLOCK),
            // At most one eighth of the generation's buffer budget can be in
            // large blocks. The transport still charges every block normally.
            large_blocks: Arc::new(AtomicUsize::new(
                config.max_buffer_bytes / 8 / workers.max(1) / LARGE_BLOCK,
            )),
        }
    }

    fn read_block(&self, length: u64) -> (usize, Option<LargeBlock>) {
        if length >= LARGE_BLOCK as u64
            && self
                .large_blocks
                .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_sub(1))
                .is_ok()
        {
            let credit = LargeBlock(self.large_blocks.clone());
            // Leave another block of headroom for transport buffers. A busy
            // admission table also falls back without consuming the credit.
            if self
                .budget
                .as_ref()
                .is_none_or(|budget| budget.free_bytes() >= 2 * LARGE_BLOCK)
            {
                return (LARGE_BLOCK, Some(credit));
            }
        }
        (length.min(self.block_size as u64) as usize, None)
    }
}

// Keep the credit with the block through cancellation of an in-flight read.
struct LargeBlock(Arc<AtomicUsize>);

impl Drop for LargeBlock {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

fn file_pool(worker: &ExchangeContext) -> Result<&Pool, String> {
    worker
        .files
        .pool
        .get_or_init(|| Pool::start(worker).map_err(|e| format!("HTTP static file pool: {e}")))
        .as_ref()
        .map_err(Clone::clone)
}

struct Open {
    handler: StaticFileHandler,
    path: Arc<str>,
    head: bool,
    conditions: Conditions,
    preferences: Preferences,
    condition_bytes: usize,
    waiting: Option<pool::Waiting>,
    pending: Option<Pending<Result<Lookup, u16>>>,
    prefetch: usize,
    credited: bool,
    #[cfg(target_os = "linux")]
    direct: bool,
}

impl Exchange for Open {
    fn chunk(&mut self, _: &[u8]) -> Result<(), u16> {
        Err(500) // Static handlers discard the request body before respond.
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn http1_static_credit(&mut self) {
        self.credited = true;
    }

    #[cfg(target_os = "linux")]
    fn allow_small_sendfile(&mut self) {
        self.direct = true;
    }

    fn buffered_bytes(&self) -> usize {
        self.path
            .len()
            .saturating_add(self.prefetch)
            .saturating_add(self.condition_bytes)
    }

    fn poll(
        &mut self,
        worker: &ExchangeContext,
        waker: &Waker,
        _: bool,
    ) -> Result<ExchangePoll, u16> {
        self.open(worker, waker, None, None)
    }

    #[cfg(any(target_os = "linux", target_os = "macos", windows))]
    fn poll_plain_http1(
        &mut self,
        worker: &ExchangeContext,
        waker: &Waker,
        _: &mut Option<crate::Http1BodyHint>,
        file: &mut Option<Box<Transfer>>,
        body: &mut Option<Vec<u8>>,
    ) -> Result<ExchangePoll, u16> {
        self.open(worker, waker, Some(file), Some(body))
    }
}

#[cfg(any(target_os = "linux", target_os = "macos"))]
mod sendfile;
#[cfg(any(target_os = "linux", target_os = "macos"))]
pub use sendfile::Transfer;
#[cfg(windows)]
pub struct Transfer(FileReader);
#[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
type Transfer = ();

#[cfg(target_os = "linux")]
pub(crate) fn cached_transfer(
    worker: &ExchangeContext,
    waker: &Waker,
    reader: crate::cache::SnapshotReader,
    length: u64,
) -> Result<Box<Transfer>, crate::cache::SnapshotReader> {
    // Cache hits can always fall back to their ordinary reader if the file
    // pool is busy. They should not turn an existing response into a 503.
    let Some(slot) = file_pool(worker).ok().and_then(|pool| pool.reserve().ok()) else {
        return Err(reader);
    };
    Ok(Box::new(Transfer::new(
        slot,
        sendfile::Source::Snapshot(reader),
        0..length,
        waker.clone(),
    )))
}

impl Open {
    fn open(
        &mut self,
        worker: &ExchangeContext,
        waker: &Waker,
        _transfer: Option<&mut Option<Box<Transfer>>>,
        body: Option<&mut Option<Vec<u8>>>,
    ) -> Result<ExchangePoll, u16> {
        #[cfg(target_os = "linux")]
        let candidate = || {
            // Only complete, unconditional reads can create or refresh a
            // hot hint. condition_bytes stays charged after submission.
            (self.direct
                && self.handler.local_sendfile
                && self.handler.compression.is_none()
                && !self.head
                && self.condition_bytes == 0
                && worker.files.prefetch)
                .then(|| {
                    hot::Candidate::new(
                        worker.files.recent.get_or_init(Arc::default),
                        &self.handler.root,
                        &self.path,
                    )
                })
        };
        let Some(task) = &self.pending else {
            let pool = file_pool(worker).map_err(|_| 503u16)?;
            let Some(slot) = pool.reserve_or_wait(&mut self.waiting, waker)? else {
                return Ok(ExchangePoll::Wait(None));
            };
            #[cfg(target_os = "linux")]
            let warm = candidate();
            #[cfg(target_os = "linux")]
            if let (Some(hint), Some(out)) = (warm.as_ref(), _transfer) {
                if let Some(((file, info, mime), observation)) =
                    hint.lookup(&self.handler.root, &self.path)
                {
                    let length = info.length;
                    *out = Some(Box::new(Transfer::small(
                        slot,
                        file,
                        length,
                        waker.clone(),
                        observation,
                    )));
                    return Ok(ExchangePoll::Ready {
                        response: StreamResponse::new(
                            200,
                            self.handler.headers(&Selection::full(info, mime)),
                            Some(length),
                            io::empty(),
                        ),
                        buffered_bytes: 0,
                    });
                }
            }
            let handler = self.handler.clone();
            let path = self.path.clone();
            // Charge the worst case only while the job can hold a body.
            // Waiters and other protocols keep their original accounting.
            let prefetch = if cfg!(any(target_os = "linux", target_os = "macos"))
                && worker.files.prefetch
                && body.is_some()
                && !self.head
                // A connection admitted under memory pressure may have
                // received no extra credit. Keep lookup cheap in that case.
                && (self.credited || worker.files.budget.as_ref().is_none_or(|budget| budget.free_bytes() >= 2 * PREFETCH))
            {
                PREFETCH
            } else {
                0
            };
            self.prefetch = prefetch;
            let conditions = std::mem::take(&mut self.conditions);
            let preferences = self.preferences;
            self.pending = Some(
                slot.submit(waker, move || {
                    handler.open_body(
                        &path,
                        conditions,
                        preferences,
                        prefetch,
                        #[cfg(target_os = "linux")]
                        warm,
                    )
                })
                .map_err(|_| 503u16)?,
            );
            return Ok(ExchangePoll::Wait(None));
        };
        let Some((slot, opened)) = task.take(waker) else {
            return Ok(ExchangePoll::Wait(None));
        };
        self.prefetch = 0;
        let (file, selected) = match opened? {
            Lookup::NotAcceptable => {
                let error = compression::not_acceptable();
                return Ok(ExchangePoll::Ready {
                    response: StreamResponse::new(
                        error.status,
                        error.headers,
                        Some(0),
                        io::empty(),
                    ),
                    buffered_bytes: 0,
                });
            }
            Lookup::Missing => {
                return Ok(ExchangePoll::Ready {
                    response: StreamResponse::new(404, vec![], Some(0), io::empty()),
                    buffered_bytes: 0,
                });
            }
            Lookup::Stream(file, selected) => (file, selected),
            Lookup::Complete(bytes, selected) => {
                let headers = self.handler.headers(&selected);
                let length = Some(bytes.len() as u64);
                if let Some(body) = body {
                    // The HTTP/1 payload owns and charges this allocation and
                    // can write it alongside the head, even after short writes.
                    *body = Some(bytes);
                    return Ok(ExchangePoll::Ready {
                        response: StreamResponse::new(
                            selected.status,
                            headers,
                            length,
                            io::empty(),
                        ),
                        buffered_bytes: 0,
                    });
                }
                return Ok(ExchangePoll::Ready {
                    buffered_bytes: bytes.capacity(),
                    response: StreamResponse::new(
                        selected.status,
                        headers,
                        length,
                        io::Cursor::new(bytes),
                    ),
                });
            }
        };
        let headers = self.handler.headers(&selected);
        let length = selected.length();
        let status = selected.status;
        let dynamic = match selected.encoding {
            Encoding::Dynamic(coding) if matches!(status, 200 | 304) => Some(coding),
            _ => None,
        };
        let ready = |mut response, mut buffered_bytes| {
            if let Some(coding) = dynamic {
                buffered_bytes +=
                    compression::encode_stream(&mut response, coding, self.head, true);
            }
            Ok(ExchangePoll::Ready {
                response,
                buffered_bytes,
            })
        };
        if self.head || length == 0 {
            return ready(
                StreamResponse::new(status, headers, Some(length), io::empty()),
                0,
            );
        }
        // Keep the file-pool reader under the encoder. A prefetched
        // prefix or native transfer would bypass compression.
        let _transfer = _transfer.filter(|_| dynamic.is_none());
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        if let Some(transfer) = _transfer.filter(|_| length >= LARGE_BLOCK as u64) {
            *transfer = Some(Box::new(Transfer::new(
                slot,
                sendfile::Source::File(file),
                selected.bytes,
                waker.clone(),
            )));
            // Cache admission or an unsupported native send can turn this
            // transfer into a reader without opening the file again.
            return Ok(ExchangePoll::Ready {
                response: StreamResponse::new(status, headers, Some(length), io::empty()),
                buffered_bytes: 0,
            });
        }
        let (block_size, credit) = worker.files.read_block(length);
        let reader = FileReader::new(slot, file, length, waker.clone(), block_size, credit);
        #[cfg(target_os = "linux")]
        let reader = if length <= block_size as u64 {
            let mut reader = reader;
            reader.ready.as_mut().unwrap().1.candidate = candidate();
            reader
        } else {
            reader
        };
        #[cfg(windows)]
        if let Some(transfer) = _transfer {
            // The HTTP/1 driver writes straight from this charged pool block.
            // Keep the normal reader for TLS and the multiplexed transports.
            *transfer = Some(Box::new(Transfer(reader)));
            return Ok(ExchangePoll::Ready {
                response: StreamResponse::new(status, headers, Some(length), io::empty()),
                buffered_bytes: block_size,
            });
        }
        ready(
            StreamResponse::new(status, headers, Some(length), reader),
            block_size,
        )
    }
}

struct Block {
    file: File,
    bytes: Vec<u8>,
    _credit: Option<LargeBlock>,
    #[cfg(target_os = "linux")]
    candidate: Option<hot::Candidate>,
}

struct FileReader {
    ready: Option<(Slot, Block)>,
    pending: Option<Pending<io::Result<Block>>>,
    remaining: u64,
    block_size: usize,
    offset: usize,
    waker: Waker,
}

impl FileReader {
    fn new(
        slot: Slot,
        file: File,
        remaining: u64,
        waker: Waker,
        block_size: usize,
        credit: Option<LargeBlock>,
    ) -> Self {
        let block = Block {
            file,
            bytes: Vec::new(),
            _credit: credit,
            #[cfg(target_os = "linux")]
            candidate: None,
        };
        Self {
            ready: Some((slot, block)),
            pending: None,
            remaining,
            block_size,
            offset: 0,
            waker,
        }
    }

    // A short socket write and a small flow-control window both keep the
    // unread suffix pinned. Only submit another read once the block drains.
    fn poll_block(&mut self) -> io::Result<Option<&[u8]>> {
        if let Some(task) = &self.pending {
            let Some((slot, block)) = task.take(&self.waker) else {
                return Ok(None);
            };
            self.pending = None;
            self.ready = Some((slot, block?));
            self.offset = 0;
        }
        let (_, block) = self.ready.as_ref().ok_or(io::ErrorKind::BrokenPipe)?;
        if self.offset == block.bytes.len() {
            let (slot, mut block) = self.ready.take().unwrap();
            let size = self.remaining.min(self.block_size as u64) as usize;
            self.pending = Some(slot.submit(&self.waker, move || {
                // Allocate once, after the transport has charged the block.
                // A file that shrinks must not complete the advertised length.
                if block.bytes.is_empty() {
                    block.bytes = vec![0; size];
                }
                block.bytes.truncate(size);
                block
                    .file
                    .read_exact(&mut block.bytes)
                    .map_err(io::Error::other)?;
                #[cfg(target_os = "linux")]
                if let Some(candidate) = block.candidate.take() {
                    candidate.record(&block.file, block.bytes.len());
                }
                Ok(block)
            })?);
            return Ok(None);
        }
        let (_, block) = self.ready.as_ref().unwrap();
        Ok(Some(&block.bytes[self.offset..]))
    }

    fn advance(&mut self, count: usize) {
        self.offset += count;
        self.remaining -= count as u64;
    }
}

impl Read for FileReader {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        if self.remaining == 0 || out.is_empty() {
            return Ok(0);
        }
        let bytes = self.poll_block()?.ok_or(io::ErrorKind::WouldBlock)?;
        let count = bytes.len().min(out.len());
        out[..count].copy_from_slice(&bytes[..count]);
        self.advance(count);
        Ok(count)
    }
}

#[cfg(windows)]
impl Transfer {
    pub(crate) fn into_cache_reader(self, _: &ExchangeContext) -> (Box<dyn Read + Send>, usize) {
        let block_size = self.0.block_size;
        (Box::new(self.0), block_size)
    }

    pub(crate) fn remaining(&self) -> u64 {
        self.0.remaining
    }

    // Without writing to the socket, submit a read only if the previous
    // block drained. An unsent suffix stays pinned for the next turn.
    pub(crate) fn poll_ready(&mut self) -> io::Result<bool> {
        Ok(self.0.poll_block()?.is_some())
    }

    // None parks on a file-pool wake. WouldBlock arms socket writability.
    // The worker never gives the socket to a pool thread, even on cancellation.
    pub(crate) fn poll(
        &mut self,
        stream: &mut impl io::Write,
        budget: usize,
    ) -> io::Result<Option<usize>> {
        debug_assert!(budget > 0 && self.remaining() > 0);
        let Some(bytes) = self.0.poll_block()? else {
            return Ok(None);
        };
        let limit = bytes.len().min(budget);
        let n = stream.write(&bytes[..limit])?;
        if n == 0 || n > limit {
            return Err(io::ErrorKind::WriteZero.into());
        }
        self.0.advance(n);
        Ok(Some(n))
    }
}

#[cfg(unix)]
fn open_flags(directory_only: bool) -> libc::c_int {
    // A FIFO must never stall the file pool before we can check its file type.
    let mut flags =
        libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_NONBLOCK | libc::O_NOCTTY;
    if directory_only {
        flags |= libc::O_DIRECTORY;
    }
    flags
}

#[cfg(unix)]
fn open_at(directory: &File, name: &CStr, directory_only: bool) -> Option<(File, FileInfo)> {
    let flags = open_flags(directory_only);
    // SAFETY: directory is live, name is NUL-terminated, no create mode is needed.
    let fd = unsafe { libc::openat(directory.as_raw_fd(), name.as_ptr(), flags) };
    if fd < 0 {
        return None;
    }
    // SAFETY: successful openat transfers sole ownership of a new descriptor.
    let file = unsafe { File::from_raw_fd(fd) };
    if directory_only {
        return Some((file, FileInfo::default()));
    }
    let meta = file.metadata().ok()?;
    (meta.is_file() && meta.nlink() == 1).then(|| (file, FileInfo::from_meta(&meta)))
}

// The route matcher leaves spaces and non-ASCII bytes escaped. Decode them
// once and check the actual bytes passed to the platform's child lookup.
#[cfg(any(unix, windows))]
fn component(part: &str) -> Option<CString> {
    let mut name = Vec::with_capacity(part.len() + 1);
    decode_component(part, |byte| name.push(byte))?;
    CString::new(name).ok()
}

#[cfg(any(unix, windows))]
fn decode_component(part: &str, mut put: impl FnMut(u8)) -> Option<()> {
    let mut input = part.bytes();
    let mut first = true;
    while let Some(byte) = input.next() {
        let byte = if byte == b'%' {
            let hi = char::from(input.next()?).to_digit(16)?;
            let lo = char::from(input.next()?).to_digit(16)?;
            (hi * 16 + lo) as u8
        } else {
            byte
        };
        if (first && byte == b'.')
            || byte.is_ascii_control()
            || matches!(byte, b'/' | b'\\' | b'%' | b'?' | b'#')
        {
            return None;
        }
        put(byte);
        first = false;
    }
    (!first).then_some(())
}

#[cfg(any(unix, windows))]
fn content_type(name: &CStr) -> &'static str {
    #[cfg(unix)]
    let extension = Path::new(OsStr::from_bytes(name.to_bytes()))
        .extension()
        .and_then(OsStr::to_str)
        .unwrap_or_default();
    #[cfg(windows)]
    let extension = Path::new(name.to_str().unwrap_or_default())
        .extension()
        .and_then(std::ffi::OsStr::to_str)
        .unwrap_or_default();
    match extension.to_ascii_lowercase().as_str() {
        "htm" | "html" => "text/html; charset=utf-8",
        "txt" => "text/plain; charset=utf-8",
        "css" => "text/css; charset=utf-8",
        "js" | "mjs" => "text/javascript; charset=utf-8",
        "json" => "application/json",
        "wasm" => "application/wasm",
        "pdf" => "application/pdf",
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "gif" => "image/gif",
        "svg" => "image/svg+xml",
        "ico" => "image/x-icon",
        "webp" => "image/webp",
        "woff" => "font/woff",
        "woff2" => "font/woff2",
        "mp4" => "video/mp4",
        "mp3" => "audio/mpeg",
        _ => "application/octet-stream",
    }
}

#[cfg(all(test, any(unix, windows)))]
pub(crate) mod tests {
    mod compression;
    mod ranges;

    use super::StaticFileHandler;
    use crate::types::{
        BodyMode, ExchangePoll, Handler, Header, HttpContext, Reply, Request, StreamResponse,
        Version,
    };
    #[cfg(unix)]
    use std::ffi::CString;
    use std::fs;
    use std::io::{self, Read};
    #[cfg(unix)]
    use std::os::unix::{ffi::OsStrExt, fs::symlink};
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, mpsc};
    use std::task::{Wake, Waker};
    use std::time::Duration;

    pub(crate) struct Fixture(PathBuf);

    impl Fixture {
        pub(crate) fn new() -> Self {
            static NEXT: AtomicUsize = AtomicUsize::new(0);
            let path = std::env::temp_dir().join(format!(
                "maia-http-static-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed)
            ));
            fs::create_dir(&path).unwrap();
            fs::create_dir(path.join("public")).unwrap();
            Self(path)
        }

        pub(crate) fn root(&self) -> PathBuf {
            self.0.join("public")
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn request(method: &str, uri: &str) -> HttpContext {
        let request = Request {
            peer_addr: None,
            tcp: None,
            client_ip: None,
            tls: None,
            method: method.into(),
            uri: uri.into(),
            version: Version::Http11,
            headers: vec![Header {
                name: "Host".into(),
                value: "localhost".into(),
            }],
            body: vec![],
        };
        HttpContext::new(request, "static-test".into())
    }

    fn field<'a>(response: &'a StreamResponse, name: &str) -> Option<&'a str> {
        let mut fields = response
            .headers
            .iter()
            .filter(|h| h.name.eq_ignore_ascii_case(name));
        let value = fields.next()?.value.as_str();
        assert!(fields.next().is_none(), "duplicate {name}");
        Some(value)
    }

    pub(crate) struct Signal(pub(crate) mpsc::Sender<()>);
    impl Wake for Signal {
        fn wake(self: Arc<Self>) {
            let _ = self.0.send(());
        }
    }

    struct Worker {
        ctx: crate::ExchangeContext,
        signal: Waker,
        ready: mpsc::Receiver<()>,
    }

    impl Worker {
        fn new() -> Self {
            Self::with_budget(crate::HttpConfig::default().max_buffer_bytes)
        }

        fn with_budget(max_buffer_bytes: usize) -> Self {
            let (tx, ready) = mpsc::channel();
            Self {
                ctx: crate::ExchangeContext::new(
                    aeg_maia::net::Connector::new(),
                    aeg_maia::timer::TimerService::new(),
                    &crate::HttpConfig {
                        max_buffer_bytes,
                        ..Default::default()
                    },
                ),
                signal: Arc::new(Signal(tx)).into(),
                ready,
            }
        }

        fn wait(&self) {
            self.ready.recv_timeout(Duration::from_secs(3)).unwrap();
        }

        // Hold every file thread until the caller returns, without relying on
        // disk speed or sleeping to infer which thread did a lookup or read.
        fn while_stalled(&self, run: impl FnOnce()) {
            let pool = super::file_pool(&self.ctx).unwrap();
            let mut held = vec![];
            for _ in 0..super::pool::THREADS {
                let (started, ready) = mpsc::channel();
                let (release, stop) = mpsc::channel::<()>();
                let task = pool
                    .reserve()
                    .unwrap()
                    .submit(Waker::noop(), move || {
                        started.send(std::thread::current().id()).unwrap();
                        let _ = stop.recv();
                    })
                    .unwrap();
                held.push((release, task));
                let thread = ready.recv_timeout(Duration::from_secs(3)).unwrap();
                assert_ne!(thread, std::thread::current().id());
            }
            run();
        }

        fn body(&self, response: &mut StreamResponse) -> Vec<u8> {
            self.body_with_waits(response).0
        }

        fn body_with_waits(&self, response: &mut StreamResponse) -> (Vec<u8>, usize) {
            let mut body = Vec::new();
            let mut block = [0; 1024];
            let mut waits = 0;
            loop {
                match response.reader.read(&mut block) {
                    Ok(0) => return (body, waits),
                    Ok(n) => body.extend_from_slice(&block[..n]),
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                        waits += 1;
                        self.wait();
                    }
                    Err(e) => panic!("{e}"),
                }
            }
        }

        fn serve(&self, handler: &dyn Handler, ctx: &HttpContext) -> (StreamResponse, usize) {
            handler.on_worker_start(&self.ctx).unwrap();
            let Reply::Pending(mut open) = handler.respond(ctx) else {
                panic!("file lookup must be deferred to the worker's file pool");
            };
            assert!(open.buffered_bytes() > 0);
            assert!(matches!(
                open.poll(&self.ctx, &self.signal, true).unwrap(),
                ExchangePoll::Wait(None)
            ));
            self.wait();
            let ExchangePoll::Ready {
                response,
                buffered_bytes,
            } = open.poll(&self.ctx, &self.signal, true).unwrap()
            else {
                panic!("file lookup did not complete after wake");
            };
            (response, buffered_bytes)
        }
    }

    #[test]
    fn cancellation_releases_queued_payloads_even_when_the_pool_is_stalled() {
        let worker = Worker::new();
        let pool = super::file_pool(&worker.ctx).unwrap();
        worker.while_stalled(|| {
            let payload = Arc::new(vec![0u8; super::BLOCK]);
            let weak = Arc::downgrade(&payload);
            let task = pool
                .reserve()
                .unwrap()
                .submit(&worker.signal, move || drop(payload))
                .unwrap();
            drop(task);
            assert!(weak.upgrade().is_none());
        });
    }

    #[cfg(windows)]
    #[test]
    fn windows_socket_borrows_one_pool_allocation_across_refills_and_cancellation() {
        struct Probe(usize);
        impl io::Write for Probe {
            fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
                self.0 = bytes.as_ptr() as usize;
                Ok(bytes.len())
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }

        let dir = Fixture::new();
        fs::write(dir.root().join("large"), vec![1; 3 * super::LARGE_BLOCK]).unwrap();
        let handler = StaticFileHandler::open(&dir.root()).unwrap();
        let worker = Worker::with_budget(512 * 1024);
        let Reply::Pending(mut open) = handler.respond(&request("GET", "/large")) else {
            panic!("expected a file lookup");
        };
        let mut transfer = None;
        let mut poll = || {
            open.poll_plain_http1(
                &worker.ctx,
                &worker.signal,
                &mut None,
                &mut transfer,
                &mut None,
            )
            .unwrap()
        };
        assert!(matches!(poll(), ExchangePoll::Wait(None)));
        worker.wait();
        assert!(matches!(
            poll(),
            ExchangePoll::Ready {
                buffered_bytes: super::LARGE_BLOCK,
                ..
            }
        ));
        let mut transfer = transfer.unwrap();
        let mut writer = Probe(0);
        let mut allocation = None;
        for _ in 0..2 {
            assert_eq!(transfer.poll(&mut writer, 17).unwrap(), None);
            worker.wait();
            assert_eq!(transfer.poll(&mut writer, 17).unwrap(), Some(17));
            let (_, block) = transfer.0.ready.as_ref().unwrap();
            assert_eq!(writer.0, block.bytes.as_ptr() as usize);
            let start = *allocation.get_or_insert(writer.0);
            assert_eq!(writer.0, start);
            assert_eq!(
                transfer.poll(&mut writer, usize::MAX).unwrap(),
                Some(super::LARGE_BLOCK - 17)
            );
            assert_eq!(writer.0, start + 17);
        }
        worker.while_stalled(|| {
            assert_eq!(transfer.poll(&mut writer, 17).unwrap(), None);
            let credits = &worker.ctx.files.large_blocks;
            assert_eq!(credits.load(Ordering::Relaxed), 0);
            drop(transfer);
            assert_eq!(credits.load(Ordering::Relaxed), 1);
        });
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn tiny_plain_file_finishes_with_one_job_and_owns_the_original_bytes() {
        let dir = Fixture::new();
        let data = vec![0x7e; 1024];
        let name = dir.root().join("tiny");
        fs::write(&name, &data).unwrap();
        let worker = Worker::new();
        let handler = StaticFileHandler::open(&dir.root()).unwrap();
        let Reply::Pending(mut open) = handler.respond(&request("GET", "/tiny")) else {
            panic!("missing lookup")
        };
        let mut body = None;
        let mut file = None;
        let poll = open
            .poll_plain_http1(&worker.ctx, &worker.signal, &mut None, &mut file, &mut body)
            .unwrap();
        assert!(matches!(poll, ExchangePoll::Wait(None)));
        assert_eq!(open.buffered_bytes(), "/tiny".len() + 1024);
        worker.wait();
        fs::write(&name, b"changed").unwrap();
        let poll = open
            .poll_plain_http1(&worker.ctx, &worker.signal, &mut None, &mut file, &mut body)
            .unwrap();
        let ExchangePoll::Ready {
            mut response,
            buffered_bytes,
        } = poll
        else {
            panic!("unexpected second job");
        };
        assert_eq!(body.as_deref(), Some(data.as_slice()));
        assert_eq!(response.length, Some(1024));
        assert_eq!(buffered_bytes, 0);
        assert!(file.is_none());
        assert_eq!(response.reader.read(&mut [0; 1]).unwrap(), 0);
        assert!(worker.ready.try_recv().is_err());
    }

    #[test]
    fn stalled_file_threads_defer_both_lookup_and_read_without_blocking_the_worker() {
        let dir = Fixture::new();
        let handler = StaticFileHandler::open(&dir.root()).unwrap();
        let worker = Worker::new();
        let Reply::Pending(mut open) = handler.respond(&request("GET", "/file")) else {
            panic!("expected a pending lookup");
        };
        let path = dir.root().join("file");
        worker.while_stalled(|| {
            assert!(matches!(
                open.poll(&worker.ctx, &worker.signal, true).unwrap(),
                ExchangePoll::Wait(None)
            ));
            fs::write(&path, b"old").unwrap();
        });
        worker.wait();
        let ExchangePoll::Ready { mut response, .. } =
            open.poll(&worker.ctx, &worker.signal, true).unwrap()
        else {
            panic!("expected successful lookup");
        };
        assert_eq!(response.status, 200);
        worker.while_stalled(|| {
            assert_eq!(
                response.reader.read(&mut [0; 3]).unwrap_err().kind(),
                io::ErrorKind::WouldBlock
            );
            fs::write(&path, b"new").unwrap();
        });
        worker.wait();
        assert_eq!(worker.body(&mut response), b"new");
    }

    #[test]
    fn full_pool_queues_lookups_before_headers_and_recovers_on_drop() {
        let dir = Fixture::new();
        fs::write(dir.root().join("file"), b"abc").unwrap();
        let handler = StaticFileHandler::open(&dir.root()).unwrap();
        let worker = Worker::new();
        let request = request("GET", "/file");
        let mut responses = Vec::new();
        for _ in 0..super::pool::CAPACITY {
            responses.push(worker.serve(&handler, &request).0);
        }
        let mut waiters = Vec::new();
        for _ in 0..(512 - super::pool::CAPACITY) {
            let Reply::Pending(mut queued) = handler.respond(&request) else {
                panic!("expected a pending lookup");
            };
            assert!(matches!(
                queued.poll(&worker.ctx, &worker.signal, true),
                Ok(ExchangePoll::Wait(None))
            ));
            waiters.push(queued);
        }
        let Reply::Pending(mut denied) = handler.respond(&request) else {
            panic!("expected a pending lookup");
        };
        assert!(matches!(
            denied.poll(&worker.ctx, &worker.signal, true),
            Err(503)
        ));
        let mut reader = responses.pop().unwrap().reader;
        let mut bytes = [0; 3];
        assert_eq!(
            reader.read(&mut bytes).unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        worker.wait();
        reader.read_exact(&mut bytes).unwrap();
        assert_eq!(&bytes, b"abc");
        drop(reader);
        worker.wait();
        let mut first = waiters.remove(0);
        assert!(matches!(
            first.poll(&worker.ctx, &worker.signal, true).unwrap(),
            ExchangePoll::Wait(None)
        ));
        worker.wait();
        let ExchangePoll::Ready { response, .. } =
            first.poll(&worker.ctx, &worker.signal, true).unwrap()
        else {
            panic!("expected the first waiting lookup to complete");
        };
        assert_eq!(response.status, 200);
        drop(waiters);
        drop(response);
        assert_eq!(worker.serve(&handler, &request).0.status, 200);
    }

    #[test]
    fn cancelling_a_granted_lookup_passes_its_slot_to_the_next_live_waiter() {
        let dir = Fixture::new();
        fs::write(dir.root().join("file"), b"abc").unwrap();
        let handler = StaticFileHandler::open(&dir.root()).unwrap();
        let worker = Worker::new();
        let pool = super::file_pool(&worker.ctx).unwrap();
        let mut slots: Vec<_> = (0..super::pool::CAPACITY)
            .map(|_| pool.reserve().unwrap())
            .collect();
        let (tx, rx) = mpsc::channel();
        let signal = Waker::from(Arc::new(Signal(tx)));
        let queue = || {
            let Reply::Pending(mut open) = handler.respond(&request("GET", "/file")) else {
                panic!("expected a pending lookup");
            };
            assert!(matches!(
                open.poll(&worker.ctx, &worker.signal, true),
                Ok(ExchangePoll::Wait(None))
            ));
            open
        };
        let mut first = queue();
        let cancelled = queue();
        let mut last = queue();
        assert!(matches!(
            first.poll(&worker.ctx, &signal, true),
            Ok(ExchangePoll::Wait(None))
        ));
        drop(cancelled);
        drop(slots.pop());
        rx.recv_timeout(Duration::from_secs(3)).unwrap();
        assert!(worker.ready.try_recv().is_err());
        assert!(pool.reserve().is_err());
        drop(first);
        worker.wait();
        assert!(pool.reserve().is_err());
        assert!(matches!(
            last.poll(&worker.ctx, &worker.signal, true),
            Ok(ExchangePoll::Wait(None))
        ));
        worker.wait();
        assert!(matches!(
            last.poll(&worker.ctx, &worker.signal, true),
            Ok(ExchangePoll::Ready { .. })
        ));
        assert!(pool.reserve().is_ok());
        assert!(worker.ready.try_recv().is_err());
    }

    #[test]
    fn waiting_lookup_cannot_claim_capacity_from_another_worker() {
        let worker = Worker::new();
        let other = Worker::new();
        let pool = super::file_pool(&worker.ctx).unwrap();
        let other_pool = super::file_pool(&other.ctx).unwrap();
        let mut slots: Vec<_> = (0..super::pool::CAPACITY)
            .map(|_| pool.reserve().unwrap())
            .collect();
        let _other_slots: Vec<_> = (0..super::pool::CAPACITY)
            .map(|_| other_pool.reserve().unwrap())
            .collect();
        let mut waiting = None;
        assert!(
            pool.reserve_or_wait(&mut waiting, &worker.signal)
                .unwrap()
                .is_none()
        );
        drop(slots.pop());
        worker.wait();
        let result = other_pool.reserve_or_wait(&mut waiting, &other.signal);
        assert!(matches!(result, Ok(None)));
        assert!(pool.reserve().is_ok());
    }

    #[test]
    fn cancelled_in_flight_job_wakes_a_waiter_when_the_file_thread_finishes() {
        let worker = Worker::new();
        let pool = super::file_pool(&worker.ctx).unwrap();
        let _held: Vec<_> = (1..super::pool::CAPACITY)
            .map(|_| pool.reserve().unwrap())
            .collect();
        let (started, ready) = mpsc::channel();
        let (release, stop) = mpsc::channel::<()>();
        let pending = pool
            .reserve()
            .unwrap()
            .submit(Waker::noop(), move || {
                started.send(()).unwrap();
                let _ = stop.recv();
            })
            .unwrap();
        ready.recv_timeout(Duration::from_secs(3)).unwrap();
        let mut waiting = None;
        assert!(matches!(
            pool.reserve_or_wait(&mut waiting, &worker.signal),
            Ok(None)
        ));
        drop(pending);
        assert!(worker.ready.try_recv().is_err());
        release.send(()).unwrap();
        worker.wait();
        assert!(matches!(
            pool.reserve_or_wait(&mut waiting, &worker.signal),
            Ok(Some(_))
        ));
        assert!(waiting.is_none());
    }

    #[test]
    fn large_file_block_credit_returns_on_drop_and_never_blocks_a_small_read() {
        let dir = Fixture::new();
        fs::write(dir.root().join("large"), vec![1; 1024 * 1024]).unwrap();
        fs::write(dir.root().join("small"), b"small").unwrap();
        let handler = StaticFileHandler::open(&dir.root()).unwrap();
        // One eighth of this budget can cover one 64 KiB read.
        let worker = Worker::with_budget(512 * 1024);
        let get = request("GET", "/large");
        let (first, charge) = worker.serve(&handler, &get);
        assert_eq!(charge, 64 * 1024);
        let (second, charge) = worker.serve(&handler, &get);
        assert_eq!(charge, 8192);
        let (mut small, charge) = worker.serve(&handler, &request("GET", "/small"));
        assert_eq!(charge, 5);
        assert_eq!(worker.body(&mut small), b"small");
        drop(first);
        let (head, charge) = worker.serve(&handler, &request("HEAD", "/large"));
        assert_eq!(head.length, Some(1024 * 1024));
        assert_eq!(charge, 0);
        assert_eq!(worker.serve(&handler, &get).1, 64 * 1024);
        drop(second);
    }

    #[test]
    fn large_block_allowance_is_split_across_workers() {
        let cfg = crate::HttpConfig {
            max_buffer_bytes: 1024 * 1024,
            ..Default::default()
        };
        let files = super::Files::new(&cfg, 2);
        assert_eq!(files.read_block(65535).0, 8192);
        let (size, credit) = files.read_block(65536);
        assert_eq!(size, 65536);
        assert_eq!(files.read_block(65536).0, 8192);
        drop(credit);
        assert_eq!(files.read_block(65536).0, 65536);
        assert_eq!(super::Files::new(&cfg, 3).read_block(65536).0, 8192);
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn optional_prefetch_does_not_displace_a_small_response_when_nearly_full() {
        let dir = Fixture::new();
        fs::write(dir.root().join("a"), b"a").unwrap();
        let handler = StaticFileHandler::open(&dir.root()).unwrap();
        let config = crate::HttpConfig::default();
        let mut worker = Worker::new();
        let admission = crate::admission::Admission::new(config.max_buffer_bytes);
        worker.ctx.files.budget = Some(admission.buffer_hint());
        let mut other = admission
            .acquire("192.0.2.1:1".parse().unwrap(), &config)
            .unwrap();
        assert!(other.retain(config.max_buffer_bytes - 768));
        let Reply::Pending(mut open) = handler.respond(&request("GET", "/a")) else {
            panic!()
        };
        let mut body = None;
        let poll = open
            .poll_plain_http1(&worker.ctx, &worker.signal, &mut None, &mut None, &mut body)
            .unwrap();
        assert!(matches!(poll, ExchangePoll::Wait(None)));
        assert_eq!(open.buffered_bytes(), "/a".len());
        worker.wait();
        let ExchangePoll::Ready {
            mut response,
            buffered_bytes,
        } = open
            .poll_plain_http1(&worker.ctx, &worker.signal, &mut None, &mut None, &mut body)
            .unwrap()
        else {
            panic!()
        };
        assert!(body.is_none());
        assert_eq!(buffered_bytes, 1);
        assert_eq!(worker.body_with_waits(&mut response).0, b"a");
    }

    #[test]
    fn static_low_shared_budget_reduces_file_reads_until_other_leases_release_bytes() {
        let dir = Fixture::new();
        let bytes = vec![7; 128 * 1024];
        fs::write(dir.root().join("file"), &bytes).unwrap();
        let handler = StaticFileHandler::open(&dir.root()).unwrap();
        let config = crate::HttpConfig {
            max_buffer_bytes: 512 * 1024,
            ..Default::default()
        };
        let mut worker = Worker::with_budget(config.max_buffer_bytes);
        let admission = crate::admission::Admission::new(config.max_buffer_bytes);
        worker.ctx.files.budget = Some(admission.buffer_hint());
        let mut other = admission
            .acquire("192.0.2.1:1".parse().unwrap(), &config)
            .unwrap();
        assert!(other.retain(480 * 1024));
        let get = request("GET", "/file");
        let (mut response, charge) = worker.serve(&handler, &get);
        assert_eq!(charge, 8192);
        assert_eq!(worker.body_with_waits(&mut response), (bytes, 16));
        drop(other);
        assert_eq!(worker.serve(&handler, &get).1, 64 * 1024);
    }

    #[test]
    fn static_low_budget_keeps_the_transport_reserve() {
        let dir = Fixture::new();
        fs::write(dir.root().join("file"), vec![1; 1024 * 1024]).unwrap();
        let handler = StaticFileHandler::open(&dir.root()).unwrap();
        for (budget, expected) in [(8192, 4096), (32 * 1024, 8192), (256 * 1024, 8192)] {
            let worker = Worker::with_budget(budget);
            assert_eq!(worker.serve(&handler, &request("GET", "/file")).1, expected);
        }
    }

    #[test]
    fn lookup_and_each_file_block_wake_the_worker_and_bound_buffering() {
        let dir = Fixture::new();
        let bytes: Vec<_> = (0..131_091).map(|i| (i % 251) as u8).collect();
        fs::write(dir.root().join("file"), &bytes).unwrap();
        let handler = StaticFileHandler::open(&dir.root()).unwrap();
        let worker = Worker::new();
        let (mut response, charge) = worker.serve(&handler, &request("GET", "/file"));
        assert_eq!(response.status, 200);
        assert_eq!(charge, 64 * 1024);
        let (received, waits) = worker.body_with_waits(&mut response);
        assert_eq!(waits, 3);
        assert_eq!(received, bytes);
        let (head, charge) = worker.serve(&handler, &request("HEAD", "/file"));
        assert_eq!(head.length, Some(bytes.len() as u64));
        assert_eq!(charge, 0);
    }

    fn cached_router(
        dir: &Fixture,
        cache: crate::CacheConfig,
        header: Option<(&str, &str)>,
    ) -> crate::Router {
        let mut route = crate::RouteConfig {
            path: "/file.txt".into(),
            static_root: Some(dir.root()),
            cache: Some(cache),
            ..Default::default()
        };
        if let Some((name, value)) = header {
            route.headers.insert(name.into(), value.into());
        }
        crate::Router::new(&crate::HttpConfig {
            routes: vec![route],
            ..Default::default()
        })
        .unwrap()
    }

    #[cfg(any(target_os = "linux", target_os = "macos", windows))]
    #[test]
    fn cached_static_plain_http1_only_replaces_native_transfer_after_admission() {
        let dir = Fixture::new();
        let bytes = vec![b'a'; super::LARGE_BLOCK];
        fs::write(dir.root().join("file.txt"), &bytes).unwrap();
        let get = request("GET", "/file.txt");
        for (header, max_bytes, admitted) in [
            (
                Some(("Cache-Control", "no-store")),
                2 * super::LARGE_BLOCK,
                false,
            ),
            // The file fits by itself, but its metadata cannot fit too.
            (None, super::LARGE_BLOCK, false),
            (None, 2 * super::LARGE_BLOCK, true),
        ] {
            for (max_buffer, block) in [(8192, 4096), (512 * 1024, super::LARGE_BLOCK)] {
                let worker = Worker::with_budget(max_buffer);
                let router = cached_router(
                    &dir,
                    crate::CacheConfig {
                        max_bytes,
                        ..Default::default()
                    },
                    header,
                );
                let Reply::Pending(mut open) = router.respond(&get) else {
                    panic!("expected a file lookup");
                };
                let mut transfer = None;
                let mut poll = || {
                    open.poll_plain_http1(
                        &worker.ctx,
                        &worker.signal,
                        &mut None,
                        &mut transfer,
                        &mut None,
                    )
                    .unwrap()
                };
                assert!(matches!(poll(), ExchangePoll::Wait(None)));
                worker.wait();
                let ExchangePoll::Ready {
                    mut response,
                    buffered_bytes,
                } = poll()
                else {
                    panic!("expected a completed lookup");
                };
                assert_eq!(response.length, Some(bytes.len() as u64));
                assert_eq!(
                    transfer.is_none(),
                    admitted,
                    "{header:?} budget={max_bytes}"
                );
                if admitted {
                    assert_eq!(buffered_bytes, block);
                    assert_eq!(worker.body(&mut response), bytes);
                    assert!(matches!(router.respond(&get), Reply::Stream(_)));
                } else {
                    assert_eq!(buffered_bytes, if cfg!(windows) { block } else { 0 });
                    assert!(matches!(router.respond(&get), Reply::Pending(_)));
                }
            }
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn cached_large_plain_file_uses_a_snapshot_for_native_hits() {
        let dir = Fixture::new();
        let bytes = vec![b'a'; 256 * 1024];
        let file = dir.root().join("file.txt");
        fs::write(&file, &bytes).unwrap();
        let worker = Worker::new();
        let router = cached_router(
            &dir,
            crate::CacheConfig {
                max_object_bytes: bytes.len(),
                ..Default::default()
            },
            None,
        );
        let get = request("GET", "/file.txt");
        for hit in [false, true] {
            let mut payload = None;
            let Reply::Pending(mut open) = router.respond_http1(&get, &mut payload) else {
                panic!("large hit lost native file transfer")
            };
            let mut transfer = None;
            let mut response = loop {
                match open
                    .poll_plain_http1(
                        &worker.ctx,
                        &worker.signal,
                        &mut None,
                        &mut transfer,
                        &mut None,
                    )
                    .unwrap()
                {
                    ExchangePoll::Ready { response, .. } => break response,
                    ExchangePoll::Wait(None) => worker.wait(),
                    _ => panic!("unexpected file state"),
                }
            };
            assert_eq!(
                response
                    .headers
                    .iter()
                    .any(|h| h.name.eq_ignore_ascii_case("Age")),
                hit
            );
            if hit {
                response.reader = transfer.unwrap().fallback(4096);
            } else {
                assert!(transfer.is_none());
            }
            assert_eq!(worker.body(&mut response), bytes);
            fs::write(&file, b"new").unwrap();
        }
    }

    #[test]
    fn cached_static_ignores_incidental_headers_but_respects_vary_and_bypass() {
        let dir = Fixture::new();
        fs::write(dir.root().join("file.txt"), b"content").unwrap();
        let worker = Worker::new();
        let warm = |header| {
            let router = cached_router(&dir, Default::default(), header);
            let (mut first, _) = worker.serve(&router, &request("GET", "/file.txt"));
            assert_eq!(worker.body(&mut first), b"content");
            router
        };
        let router = warm(None);
        for i in 0..33 {
            let mut get = request("GET", "/file.txt");
            get.request.headers.extend([
                Header {
                    name: "Referer".into(),
                    value: format!("https://example.test/{i}"),
                },
                Header {
                    name: "User-Agent".into(),
                    value: format!("client/{i}"),
                },
            ]);
            assert!(matches!(router.respond(&get), Reply::Stream(_)));
        }
        let mut get = request("GET", "/file.txt");
        get.request.headers.push(Header {
            name: "Cookie".into(),
            value: "session=1".into(),
        });
        assert!(matches!(router.respond(&get), Reply::Pending(_)));

        let negotiated = warm(Some(("vArY", "Accept-Encoding")));
        let mut gzip = request("GET", "/file.txt");
        gzip.request.headers.push(Header {
            name: "Accept-Encoding".into(),
            value: "gzip".into(),
        });
        assert!(matches!(negotiated.respond(&gzip), Reply::Pending(_)));
    }

    #[test]
    fn cached_static_get_and_implicit_head_skip_the_file_pool() {
        let dir = Fixture::new();
        let router = cached_router(&dir, Default::default(), None);
        let worker = Worker::new();
        let mut get = request("GET", "/file.txt");
        assert_eq!(worker.serve(&router, &get).0.status, 404);

        // A missing file must not hide a later successful lookup. Populate
        // the cache across two asynchronous reads of the same file.
        let path = dir.root().join("file.txt");
        let original = vec![b'a'; super::BLOCK + 1];
        fs::write(&path, &original).unwrap();
        let (mut first, _) = worker.serve(&router, &get);
        assert_eq!(first.status, 200);
        assert_eq!(worker.body(&mut first), original);
        drop(first);

        fs::write(&path, b"updated").unwrap();
        worker.while_stalled(|| {
            for method in ["GET", "HEAD"] {
                let Reply::Stream(mut hit) = router.respond(&request(method, "/file.txt")) else {
                    panic!("expected a cache hit for {method}");
                };
                assert_eq!(hit.status, 200);
                // HEAD uses the same representation to compute Content-Length.
                assert_eq!(hit.length, Some(original.len() as u64));
                assert_eq!(worker.body(&mut hit), original);
                assert!(hit.headers.iter().any(|h| {
                    h.name.eq_ignore_ascii_case("age") && h.value.parse::<u64>().is_ok()
                }));
            }
        });

        get.request.headers.push(Header {
            name: "Cache-Control".into(),
            value: "no-cache".into(),
        });
        let (mut fresh, _) = worker.serve(&router, &get);
        assert_eq!(worker.body(&mut fresh), b"updated");
    }

    #[test]
    fn handler_accepts_get_and_head_with_full_normalized_path() {
        let dir = Fixture::new();
        fs::create_dir(dir.root().join("assets")).unwrap();
        fs::write(dir.root().join("assets/page.txt"), b"correct").unwrap();
        fs::write(dir.root().join("page.txt"), b"wrong").unwrap();
        let handler: Box<dyn Handler> = Box::new(StaticFileHandler::open(&dir.root()).unwrap());
        let worker = Worker::new();
        for method in ["GET", "HEAD"] {
            let request = request(method, "//%61ssets//page.txt?download=yes");
            assert!(matches!(
                handler.begin_body(&request),
                Ok(BodyMode::Discard)
            ));
            let (response, _) = worker.serve(&*handler, &request);
            assert_eq!(response.status, 200);
            assert_eq!(response.length, Some(7));
        }
        let Reply::Buffered(denied) = handler.respond(&request("PUT", "/assets/page.txt")) else {
            panic!("unsupported method must be rejected");
        };
        assert_eq!(denied.status, 405);
        assert_eq!(
            denied.headers,
            [Header {
                name: "Allow".into(),
                value: "GET, HEAD".into()
            }]
        );
        let Reply::Buffered(invalid) = handler.respond(&request("GET", "/%2E%2E/escape")) else {
            panic!("invalid path must be rejected");
        };
        assert_eq!(invalid.status, 400);
    }

    #[test]
    fn exact_static_path_reuses_only_the_matching_normalized_target() {
        let dir = Fixture::new();
        let handler = StaticFileHandler::open(&dir.root())
            .unwrap()
            .with_exact_path("/a");
        let path = handler.clone().take_path("/%61").unwrap();
        assert!(Arc::ptr_eq(&path, handler.exact_path.as_ref().unwrap()));
        assert_eq!(
            &*handler.clone().take_path("/different").unwrap(),
            "/different"
        );
        assert!(handler.clone().take_path("/%2e%2e/a").is_none());
    }

    #[test]
    fn recycled_static_fields_are_exclusive_and_refresh_the_mime() {
        let dir = Fixture::new();
        let handler = StaticFileHandler::open(&dir.root()).unwrap();
        let headers = |mime, tag| {
            handler.headers(&super::Selection::full(
                super::FileInfo {
                    tag,
                    modified: tag as u64,
                    ..Default::default()
                },
                mime,
            ))
        };
        let first = headers("image/png", 1);
        let ptr = first.as_ptr();
        let value = first[0].value.as_ptr();
        super::recycle_fields(first);
        let reused = headers("image/gif", 2);
        assert_eq!(reused.as_ptr(), ptr);
        assert_eq!(reused[0].value.as_ptr(), value);
        assert_eq!(reused[0].value, "image/gif");
        assert_eq!(reused[3].value, format!("\"{:032x}\"", 2));
        assert_eq!(reused[4].value, "Thu, 01 Jan 1970 00:00:02 GMT");
        let concurrent = headers("application/json", 3);
        assert_ne!(concurrent.as_ptr(), ptr);
        assert_eq!(reused[0].value, "image/gif");
        super::recycle_fields(reused);
        let mut custom = headers("text/plain", 4);
        assert_eq!(custom[0].value, "text/plain");
        custom[1].value = "custom".into();
        super::recycle_fields(custom);
        assert!(super::DEFAULT_FIELDS.take().is_empty());
        assert_eq!(headers("image/png", 1)[1].value, "nosniff");
    }

    #[test]
    fn handler_uses_custom_headers_on_success_without_duplicate_defaults() {
        let dir = Fixture::new();
        fs::write(dir.root().join("page.txt"), b"hello").unwrap();
        let headers = vec![
            Header {
                name: "cOnTenT-type".into(),
                value: "text/markdown".into(),
            },
            Header {
                name: "x-content-TYPE-options".into(),
                value: "custom".into(),
            },
            Header {
                name: "Cache-Control".into(),
                value: "public".into(),
            },
        ];
        let handler = StaticFileHandler::open(&dir.root())
            .unwrap()
            .with_headers(headers.clone());
        let worker = Worker::new();
        let (response, _) = worker.serve(&handler, &request("GET", "/page.txt"));
        assert_eq!(response.status, 200);
        assert!(response.headers.starts_with(&headers));
        assert_eq!(response.headers.len(), headers.len() + 3);
        let (missing, _) = worker.serve(&handler, &request("GET", "/missing"));
        assert_eq!(missing.status, 404);
        assert!(missing.headers.is_empty());
    }

    #[test]
    fn serves_open_files_under_the_original_directory_with_length_and_type() {
        let dir = Fixture::new();
        let site = StaticFileHandler::open(&dir.root()).unwrap();
        fs::create_dir(dir.root().join("images")).unwrap();
        fs::write(dir.root().join("index.html"), "hello").unwrap();
        let bytes = vec![0xff; 128 * 1024];
        fs::write(dir.root().join("images/雪 1.PNG"), &bytes).unwrap();
        fs::write(dir.root().join("data"), b"\x00\xfe").unwrap();
        fs::rename(dir.root(), dir.0.join("old")).unwrap();
        fs::create_dir(dir.root()).unwrap();
        let worker = Worker::new();
        for (path, mime, expected) in [
            ("/", "text/html; charset=utf-8", b"hello".as_slice()),
            ("/images/%E9%9B%AA%201.PNG", "image/png", bytes.as_slice()),
            ("/data", "application/octet-stream", b"\x00\xfe".as_slice()),
        ] {
            let (mut response, _) = worker.serve(&site, &request("GET", path));
            assert_eq!(response.status, 200, "{path}");
            assert_eq!(response.length, Some(expected.len() as u64));
            assert!(
                response
                    .headers
                    .iter()
                    .any(|h| h.name.eq_ignore_ascii_case("content-type") && h.value == mime)
            );
            assert_eq!(worker.body(&mut response), expected);
        }
    }

    #[cfg(unix)]
    #[test]
    fn refuses_missing_non_directory_and_symlink_roots() {
        let dir = Fixture::new();
        let path = dir.0.join("other");
        assert!(StaticFileHandler::open(&path).is_err());
        fs::write(&path, "x").unwrap();
        assert!(StaticFileHandler::open(&path).is_err());
        fs::remove_file(&path).unwrap();
        symlink(dir.root(), &path).unwrap();
        assert!(StaticFileHandler::open(&path).is_err());
        assert!(StaticFileHandler::open(&path.join("")).is_err());
    }

    #[cfg(windows)]
    #[test]
    fn windows_checks_long_normalized_paths_and_multibyte_components() {
        let dir = Fixture::new();
        let site = StaticFileHandler::open(&dir.root()).unwrap();
        // The last name exceeds the inline UTF-8 threshold but fits in an
        // NTFS component. The normalized path exceeds 512 UTF-16 units.
        let part = "a".repeat(160);
        let name = format!("{}🌲.txt", "雪".repeat(90));
        let path = format!("{part}/{part}/{part}/{name}");
        let file = dir.root().join(&path);
        fs::create_dir_all(file.parent().unwrap()).unwrap();
        fs::write(&file, b"long path").unwrap();
        let original = site.lookup(&format!("/{path}")).unwrap();
        assert_eq!(original.info.length, 9);
        assert_eq!(original.mime, "text/plain; charset=utf-8");
    }

    #[cfg(windows)]
    #[test]
    fn hidden_windows_files_and_directories_are_not_public() {
        use std::os::windows::ffi::OsStrExt;
        use windows_sys::Win32::Storage::FileSystem::{FILE_ATTRIBUTE_HIDDEN, SetFileAttributesW};

        let dir = Fixture::new();
        let site = StaticFileHandler::open(&dir.root()).unwrap();
        let file = dir.root().join("secret.txt");
        let folder = dir.root().join("hidden");
        fs::write(&file, "private").unwrap();
        fs::create_dir(&folder).unwrap();
        fs::write(folder.join("index.html"), "private").unwrap();
        for path in [file, folder] {
            let mut name: Vec<u16> = path.as_os_str().encode_wide().collect();
            name.push(0);
            // SAFETY: name is a live, NUL-terminated path inside the fixture.
            assert_ne!(
                unsafe { SetFileAttributesW(name.as_ptr(), FILE_ATTRIBUTE_HIDDEN) },
                0
            );
        }
        assert!(site.lookup("/secret.txt").is_none());
        assert!(site.lookup("/hidden/").is_none());
    }

    #[cfg(windows)]
    #[test]
    fn windows_short_names_do_not_alias_dotfiles() {
        use std::os::windows::ffi::OsStrExt;
        use windows_sys::Win32::Storage::FileSystem::GetShortPathNameW;

        let dir = Fixture::new();
        let site = StaticFileHandler::open(&dir.root()).unwrap();
        let file = dir.root().join(".private-document.txt");
        fs::write(&file, b"private").unwrap();
        let mut name: Vec<u16> = file.as_os_str().encode_wide().collect();
        name.push(0);
        let mut short = vec![0; 32768];
        // SAFETY: name is NUL-terminated, short has space for the specified length.
        let n = unsafe { GetShortPathNameW(name.as_ptr(), short.as_mut_ptr(), short.len() as _) }
            as usize;
        assert!(n > 0 && n < short.len());
        // On volumes without short names Windows returns the long name.
        let path = String::from_utf16(&short[..n]).unwrap();
        let alias = path.rsplit('\\').next().unwrap();
        assert!(site.lookup(&format!("/{alias}")).is_none(), "{alias}");
    }

    #[cfg(windows)]
    #[test]
    fn windows_rejects_aliases_streams_links_and_non_directory_roots() {
        let dir = Fixture::new();
        let root = dir.root();
        let site = StaticFileHandler::open(&root).unwrap();
        fs::write(dir.0.join("secret"), b"private").unwrap();
        fs::hard_link(dir.0.join("secret"), root.join("link")).unwrap();
        fs::write(root.join(".env"), b"private").unwrap();
        fs::write(root.join("test.txt"), b"public").unwrap();
        assert!(StaticFileHandler::open(&root.join("missing")).is_err());
        assert!(StaticFileHandler::open(&root.join("test.txt")).is_err());
        assert!(site.lookup("/test.txt").is_some());
        for path in [
            "/link",
            "/.env",
            "/%2Eenv",
            "/../secret",
            "/%2E%2E/secret",
            "/test.txt.",
            "/test.txt%20",
            "/test.txt::$DATA",
            "/test.txt%3A%3A$DATA",
            "/C:%5Csecret",
            "/test.txt%00",
            "/CON",
            "/%ff",
        ] {
            assert!(site.lookup(path).is_none(), "{path}");
        }
        // Creating symlinks requires Developer Mode or an elevated account.
        let path = root.join("outside");
        match std::os::windows::fs::symlink_dir(&dir.0, &path) {
            Ok(()) => {
                assert!(StaticFileHandler::open(&path).is_err());
                assert!(StaticFileHandler::open(&path.join("")).is_err());
                assert!(site.lookup("/outside/secret").is_none());
            }
            Err(e) if e.raw_os_error() == Some(1314) => {}
            Err(e) => panic!("create test symlink: {e}"),
        }
    }

    #[cfg(unix)]
    #[test]
    fn refuses_dot_paths_links_special_files_and_directory_listings() {
        let dir = Fixture::new();
        let root = dir.root();
        let site = StaticFileHandler::open(&root).unwrap();
        fs::write(dir.0.join("secret"), b"private").unwrap();
        fs::write(root.join(".env"), b"hidden").unwrap();
        fs::create_dir(root.join("docs")).unwrap();
        fs::write(root.join("docs/index.html"), b"hello").unwrap();
        symlink("../secret", root.join("link")).unwrap();
        fs::hard_link(dir.0.join("secret"), root.join("hardlink")).unwrap();
        symlink("..", root.join("outside")).unwrap();
        symlink("docs/index.html", root.join("index.html")).unwrap();
        let fifo = CString::new(root.join("fifo").as_os_str().as_bytes()).unwrap();
        // SAFETY: fifo is a valid NUL-terminated path in our test directory.
        assert_eq!(unsafe { libc::mkfifo(fifo.as_ptr(), 0o600) }, 0);
        assert!(site.lookup("/docs/").is_some());
        for path in [
            "/",
            "/docs",
            "/missing",
            "/link",
            "/hardlink",
            "/outside/secret",
            "/.env",
            "/%2Eenv",
            "/../secret",
            "/%2E%2E/secret",
            "/..%2Fsecret",
            "//",
            "/fifo",
            "/docs%00",
        ] {
            assert!(site.lookup(path).is_none(), "{path}");
        }
    }
}
