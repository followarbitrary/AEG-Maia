//! Serve files under an open directory without following links.

use crate::types::{BodyMode, Handler, Header, Reply, Request, Response, StreamResponse};
use std::fs::File;
use std::io::Read;
use std::path::Path;

#[cfg(unix)]
use {
    std::ffi::{CStr, CString, OsStr},
    std::os::fd::{AsRawFd, FromRawFd},
    std::os::unix::{ffi::OsStrExt, fs::OpenOptionsExt},
    std::sync::Arc,
};

/// Stream regular files for GET and HEAD using the complete normalized path.
/// A trailing slash selects index.html. No directory listings, dot-prefixed
/// components or symlinks are served. Use a dedicated public directory on
/// local storage since file lookup and reads execute on the worker.
#[derive(Debug, Clone)]
pub struct StaticFileHandler {
    #[cfg(unix)]
    root: Arc<File>,
    headers: Vec<Header>,
}

impl Handler for StaticFileHandler {
    fn begin_body(&self, _request: &Request) -> Result<BodyMode, u16> {
        Ok(BodyMode::Discard)
    }

    fn respond(&self, request: &Request) -> Reply {
        if !matches!(request.method.as_str(), "GET" | "HEAD") {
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
        match crate::matcher::normalize_path(request.path()) {
            Some(path) => self.serve(&path).into(),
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
            root: Arc::new(file),
            headers: vec![],
        })
    }

    /// Static file service requires Unix openat.
    #[cfg(not(unix))]
    pub fn open(_root: &Path) -> Result<Self, String> {
        Err("HTTP static_root requires Unix openat support".into())
    }

    pub(crate) fn with_headers(mut self, headers: Vec<Header>) -> Self {
        self.headers = headers;
        self
    }

    fn serve(&self, normalized_path: &str) -> StreamResponse {
        let Some((file, length, mime)) = self.lookup(normalized_path) else {
            return StreamResponse::new(404, vec![], Some(0), std::io::empty());
        };
        let mut headers = Vec::with_capacity(self.headers.len() + 2);
        headers.extend_from_slice(&self.headers);
        for (name, value) in [
            ("Content-Type", mime),
            ("X-Content-Type-Options", "nosniff"),
        ] {
            if !headers
                .iter()
                .any(|header| header.name.eq_ignore_ascii_case(name))
            {
                headers.push(Header {
                    name: name.into(),
                    value: value.into(),
                });
            }
        }
        StreamResponse::new(200, headers, Some(length), file.take(length))
    }

    #[cfg(not(unix))]
    fn lookup(&self, _path: &str) -> Option<(File, u64, &'static str)> {
        None
    }

    #[cfg(unix)]
    fn lookup(&self, path: &str) -> Option<(File, u64, &'static str)> {
        let mut parts = path.strip_prefix('/')?.split('/');
        let leaf = parts.next_back()?;
        let leaf = component(if leaf.is_empty() { "index.html" } else { leaf })?;
        let mut directory = None::<File>;
        for part in parts {
            let parent = directory.as_ref().unwrap_or(&self.root);
            directory = Some(open_at(parent, &component(part)?, true)?);
        }
        let file = open_at(directory.as_ref().unwrap_or(&self.root), &leaf, false)?;
        let meta = file.metadata().ok()?;
        if !meta.is_file() {
            return None;
        }
        Some((file, meta.len(), content_type(&leaf)))
    }
}

#[cfg(unix)]
fn open_at(directory: &File, name: &CStr, directory_only: bool) -> Option<File> {
    // A FIFO must never stall the worker before we can check its file type.
    let mut flags =
        libc::O_RDONLY | libc::O_NOFOLLOW | libc::O_CLOEXEC | libc::O_NONBLOCK | libc::O_NOCTTY;
    if directory_only {
        flags |= libc::O_DIRECTORY;
    }
    // SAFETY: directory is live, name is NUL-terminated, no create mode is needed.
    let fd = unsafe { libc::openat(directory.as_raw_fd(), name.as_ptr(), flags) };
    // SAFETY: successful openat transfers sole ownership of a new descriptor.
    (fd >= 0).then(|| unsafe { File::from_raw_fd(fd) })
}

// The route matcher leaves spaces and non-ASCII bytes escaped. Decode them
// once and check the actual bytes that will be passed to openat.
#[cfg(unix)]
fn component(part: &str) -> Option<CString> {
    let mut input = part.bytes();
    let mut name = Vec::with_capacity(part.len() + 1);
    while let Some(byte) = input.next() {
        let byte = if byte == b'%' {
            let hi = char::from(input.next()?).to_digit(16)?;
            let lo = char::from(input.next()?).to_digit(16)?;
            (hi * 16 + lo) as u8
        } else {
            byte
        };
        if byte.is_ascii_control() || matches!(byte, b'/' | b'\\' | b'%' | b'?' | b'#') {
            return None;
        }
        name.push(byte);
    }
    if name.is_empty() || name.starts_with(b".") {
        return None;
    }
    CString::new(name).ok()
}

#[cfg(unix)]
fn content_type(name: &CStr) -> &'static str {
    let extension = Path::new(OsStr::from_bytes(name.to_bytes()))
        .extension()
        .and_then(OsStr::to_str)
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

#[cfg(all(test, unix))]
mod tests {
    use super::StaticFileHandler;
    use crate::types::{BodyMode, Handler, Header, Reply, Request, Version};
    use std::ffi::CString;
    use std::fs;
    use std::io::Read;
    use std::os::unix::{ffi::OsStrExt, fs::symlink};
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Fixture(PathBuf);

    impl Fixture {
        fn new() -> Self {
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

        fn root(&self) -> PathBuf {
            self.0.join("public")
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    fn request(method: &str, uri: &str) -> Request {
        Request {
            peer_addr: None,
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
        }
    }

    #[test]
    fn handler_accepts_get_and_head_with_full_normalized_path() {
        let dir = Fixture::new();
        fs::create_dir(dir.root().join("assets")).unwrap();
        fs::write(dir.root().join("assets/page.txt"), b"correct").unwrap();
        fs::write(dir.root().join("page.txt"), b"wrong").unwrap();
        let handler: Box<dyn Handler> = Box::new(StaticFileHandler::open(&dir.root()).unwrap());
        for method in ["GET", "HEAD"] {
            let request = request(method, "//%61ssets//page.txt?download=yes");
            assert!(matches!(
                handler.begin_body(&request),
                Ok(BodyMode::Discard)
            ));
            let Reply::Stream(response) = handler.respond(&request) else {
                panic!("file lookup should return a stream");
            };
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
        let Reply::Stream(response) = handler.respond(&request("GET", "/page.txt")) else {
            panic!("expected file");
        };
        assert_eq!(response.status, 200);
        assert_eq!(response.headers, headers);
        let Reply::Stream(missing) = handler.respond(&request("GET", "/missing")) else {
            panic!("expected 404");
        };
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
        for (path, mime, expected) in [
            ("/", "text/html; charset=utf-8", b"hello".as_slice()),
            ("/images/%E9%9B%AA%201.PNG", "image/png", bytes.as_slice()),
            ("/data", "application/octet-stream", b"\x00\xfe".as_slice()),
        ] {
            let mut response = site.serve(path);
            assert_eq!(response.status, 200, "{path}");
            assert_eq!(response.length, Some(expected.len() as u64));
            assert!(
                response
                    .headers
                    .iter()
                    .any(|h| h.name.eq_ignore_ascii_case("content-type") && h.value == mime)
            );
            let mut body = Vec::new();
            response.reader.read_to_end(&mut body).unwrap();
            assert_eq!(body, expected);
        }
    }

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
        symlink("..", root.join("outside")).unwrap();
        symlink("docs/index.html", root.join("index.html")).unwrap();
        let fifo = CString::new(root.join("fifo").as_os_str().as_bytes()).unwrap();
        // SAFETY: fifo is a valid NUL-terminated path in our test directory.
        assert_eq!(unsafe { libc::mkfifo(fifo.as_ptr(), 0o600) }, 0);
        assert_eq!(site.serve("/docs/").status, 200);
        for path in [
            "/",
            "/docs",
            "/missing",
            "/link",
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
            assert_eq!(site.serve(path).status, 404, "{path}");
        }
    }
}
