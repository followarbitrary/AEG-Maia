//! Anonymous files for large native HTTP/1 hits. Only this private builder
//! writes the bytes. No shared file cursor, original path or second body copy.
use super::Entry;
use crate::{Exchange, ExchangeContext, ExchangePoll, Header, Http1BodyHint, StreamResponse};
use std::fs::File;
use std::io::{self, Read};
use std::os::fd::{AsRawFd, FromRawFd};
use std::os::unix::fs::FileExt;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering::Relaxed},
};
use std::task::Waker;

static OPEN: AtomicUsize = AtomicUsize::new(0);
pub(super) const MIN_SIZE: usize = 128 * 1024;

pub(in crate::cache) struct Snapshot {
    file: File,
    pub(super) len: usize,
}

impl Snapshot {
    pub(super) fn new() -> Option<Self> {
        // Bound extra descriptors across all routes, even with many workers'
        // worth of configured bytes in a single process.
        let mut limit = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        // SAFETY: getrlimit writes only the supplied initialized structure.
        if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut limit) } != 0 {
            return None;
        }
        let cap = (limit.rlim_cur / 16).min(128) as usize;
        OPEN.fetch_update(Relaxed, Relaxed, |n| (n < cap).then_some(n + 1))
            .ok()?;
        // SAFETY: static nul-terminated name. A successful call returns a
        // fresh descriptor whose only owner is the File constructed below.
        let fd = unsafe {
            libc::memfd_create(
                c"maia-http-cache".as_ptr(),
                libc::MFD_CLOEXEC | libc::MFD_ALLOW_SEALING,
            )
        };
        if fd < 0 {
            OPEN.fetch_sub(1, Relaxed);
            return None;
        }
        // SAFETY: ownership transferred exactly once from memfd_create.
        Some(Self {
            file: unsafe { File::from_raw_fd(fd) },
            len: 0,
        })
    }

    pub(super) fn append(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.file.write_all_at(bytes, self.len as u64)?;
        self.len += bytes.len();
        Ok(())
    }

    pub(super) fn seal(&self) -> bool {
        let flags =
            libc::F_SEAL_SHRINK | libc::F_SEAL_GROW | libc::F_SEAL_WRITE | libc::F_SEAL_SEAL;
        // SAFETY: descriptor is live and F_ADD_SEALS takes an integer.
        unsafe { libc::fcntl(self.file.as_raw_fd(), libc::F_ADD_SEALS, flags) == 0 }
    }
}

impl Drop for Snapshot {
    fn drop(&mut self) {
        OPEN.fetch_sub(1, Relaxed);
    }
}

pub(crate) struct SnapshotReader {
    entry: Arc<Entry>,
    offset: u64,
}

impl SnapshotReader {
    pub(super) fn new(entry: Arc<Entry>) -> Self {
        Self { entry, offset: 0 }
    }
    pub(crate) fn file(&self) -> &File {
        let super::Body::Snapshot(data) = &self.entry.body else {
            unreachable!()
        };
        &data.file
    }
    pub(crate) fn set_offset(&mut self, offset: u64) {
        self.offset = offset;
    }
}

impl Read for SnapshotReader {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        let n = self.file().read_at(out, self.offset)?;
        self.offset += n as u64;
        Ok(n)
    }
}

pub(super) struct Hit {
    pub(super) reader: Option<SnapshotReader>,
    pub(super) headers: Vec<Header>,
    pub(super) length: u64,
}

impl Hit {
    fn ready(&mut self, reader: impl Read + Send + 'static) -> ExchangePoll {
        ExchangePoll::Ready {
            response: StreamResponse::new(
                200,
                std::mem::take(&mut self.headers),
                Some(self.length),
                reader,
            ),
            buffered_bytes: 0,
        }
    }
}

impl Exchange for Hit {
    fn chunk(&mut self, _: &[u8]) -> Result<(), u16> {
        Err(500)
    }
    fn buffered_bytes(&self) -> usize {
        0
    }
    fn poll(&mut self, _: &ExchangeContext, _: &Waker, _: bool) -> Result<ExchangePoll, u16> {
        let reader = self.reader.take().ok_or(500u16)?;
        Ok(self.ready(reader))
    }

    fn poll_plain_http1(
        &mut self,
        worker: &ExchangeContext,
        waker: &Waker,
        _: &mut Option<Http1BodyHint>,
        file: &mut Option<Box<crate::static_files::Transfer>>,
        _: &mut Option<Vec<u8>>,
    ) -> Result<ExchangePoll, u16> {
        let reader = self.reader.take().ok_or(500u16)?;
        match crate::static_files::cached_transfer(worker, waker, reader, self.length) {
            Ok(transfer) => {
                *file = Some(transfer);
                Ok(self.ready(io::empty()))
            }
            Err(reader) => Ok(self.ready(reader)),
        }
    }
}
