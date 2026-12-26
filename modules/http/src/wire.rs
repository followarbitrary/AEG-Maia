//! HTTP byte streams and small, exactly sized HTTP/1 wire buffers.
use aeg_maia::net::Connection as CoreConnection;
use std::cell::Cell;
#[cfg(any(target_os = "linux", target_os = "macos"))]
use std::io;
use std::io::{Read, Write};
use std::thread::LocalKey;

/// A raw HTTP/1 connection or an individual WebSocket DATA stream.
pub(crate) trait ClientIo: Read + Write {
    #[cfg(target_os = "linux")]
    const SMALL_SENDFILE: bool = false;

    #[cfg(target_os = "linux")]
    fn write_before_file(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.write(buf)
    }

    #[cfg(target_os = "linux")]
    fn send_file_at(&mut self, file: &std::fs::File, offset: u64, len: usize) -> io::Result<usize> {
        self.file_sender()?.send_at(file, offset, len)
    }

    fn can_park_read(&self) -> bool {
        !cfg!(target_os = "linux")
    }

    fn ciphertext_sent(&self) -> Option<u64> {
        None
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn file_sender(&mut self) -> io::Result<aeg_maia::net::FileSender> {
        Err(io::ErrorKind::Unsupported.into())
    }
}

impl ClientIo for CoreConnection {
    #[cfg(target_os = "linux")]
    const SMALL_SENDFILE: bool = true;

    #[cfg(target_os = "linux")]
    fn write_before_file(&mut self, buf: &[u8]) -> io::Result<usize> {
        CoreConnection::write_before_file(self, buf)
    }

    #[cfg(target_os = "linux")]
    fn send_file_at(&mut self, file: &std::fs::File, offset: u64, len: usize) -> io::Result<usize> {
        CoreConnection::send_file_at(self, file, offset, len)
    }

    #[cfg(target_os = "linux")]
    fn can_park_read(&self) -> bool {
        CoreConnection::can_park_read(self)
    }

    fn ciphertext_sent(&self) -> Option<u64> {
        self.is_tls().then(|| self.tls_write_progress())
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn file_sender(&mut self) -> io::Result<aeg_maia::net::FileSender> {
        CoreConnection::file_sender(self)
    }
}

#[cfg(test)]
impl ClientIo for std::net::TcpStream {}

type Slot = LocalKey<Cell<Vec<u8>>>;
thread_local! {
    pub(crate) static REQUEST: Cell<Vec<u8>> = const { Cell::new(Vec::new()) };
    pub(crate) static PREFETCH: Cell<Vec<u8>> = const { Cell::new(Vec::new()) };
    pub(crate) static RESPONSE: Cell<Vec<u8>> = const { Cell::new(Vec::new()) };
}

// Leave room for the encoded head alongside a small fixed reply.
// Each worker retains at most one empty buffer of each kind.
const MAX_SPARE: usize = 2048;

pub(crate) fn take(slot: &'static Slot, capacity: usize) -> Vec<u8> {
    // The driver charges capacity. Reusing a larger allocation would
    // change whether a subsequent exchange fits its buffer limit.
    if capacity <= MAX_SPARE {
        let bytes = slot.take();
        if bytes.capacity() == capacity {
            return bytes;
        }
    }
    Vec::with_capacity(capacity)
}

pub(crate) fn release(slot: &'static Slot, mut bytes: Vec<u8>) {
    if (1..=MAX_SPARE).contains(&bytes.capacity()) {
        bytes.clear();
        slot.set(bytes);
    }
}

#[test]
fn reuse_clears_bytes_preserves_capacity_and_never_shares_an_active_buffer() {
    let mut request = take(&REQUEST, 320);
    request.extend_from_slice(b"Authorization: private");
    let previous = request.as_ptr();
    release(&REQUEST, request);
    let cached = REQUEST.take();
    assert!(cached.is_empty());
    assert_eq!(cached.capacity(), 320);
    REQUEST.set(cached);
    let active = take(&REQUEST, 320);
    assert_eq!(active.as_ptr(), previous);
    assert!(active.is_empty());
    let other = take(&REQUEST, 320);
    assert_ne!(other.as_ptr(), previous);
    release(&RESPONSE, other);
    assert_eq!(RESPONSE.take().capacity(), 320);
    release(&REQUEST, active);
    assert_eq!(take(&REQUEST, 150).capacity(), 150);
    release(&REQUEST, vec![0; MAX_SPARE + 1]);
    assert_eq!(REQUEST.take().capacity(), 0);
}

#[test]
fn short_responses_reuse_the_wire_buffer_including_room_for_the_head() {
    let capacity = 1024 + 200;
    release(&RESPONSE, vec![1; capacity]);
    assert_eq!(RESPONSE.take().capacity(), capacity);
    release(&RESPONSE, vec![1; 8193]);
    assert_eq!(RESPONSE.take().capacity(), 0);
}
