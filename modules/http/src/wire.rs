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

// Proxied requests can finish a whole batch before the worker parses its
// next batch. Keep only small, empty buffers. Each pop transfers ownership
// before any parser or handler runs, including during reentrant dispatch.
pub(crate) struct SpareStrings {
    first: Cell<String>,
    // Keep the single-exchange path independent of the overflow storage.
    batch: std::cell::RefCell<Vec<String>>,
}

impl SpareStrings {
    pub(crate) const fn new() -> Self {
        Self {
            first: Cell::new(String::new()),
            batch: std::cell::RefCell::new(Vec::new()),
        }
    }

    #[inline]
    pub(crate) fn take(&self) -> String {
        let first = self.first.take();
        if first.capacity() != 0 {
            return first;
        }
        self.batch.borrow_mut().pop().unwrap_or_default()
    }

    #[inline]
    pub(crate) fn put(&self, text: String) {
        if !text.is_empty() || !(1..=32).contains(&text.capacity()) {
            return;
        }
        let previous = self.first.replace(text);
        if previous.capacity() != 0 {
            const EXTRA: usize = 15;
            let mut batch = self.batch.borrow_mut();
            if batch.capacity() == 0 {
                batch.reserve_exact(EXTRA);
            }
            if batch.len() < EXTRA {
                batch.push(previous);
            }
        }
    }
}

#[test]
fn spare_strings_bound_retained_memory_and_never_return_live_text() {
    let pool = SpareStrings::new();
    pool.put("private".into());
    pool.put(String::with_capacity(33));
    assert_eq!(pool.take().capacity(), 0);
    pool.put(String::with_capacity(3));
    assert_eq!(pool.take().capacity(), 3);
    assert_eq!(pool.batch.borrow().capacity(), 0);
    for size in 1..=32 {
        pool.put(String::with_capacity(size));
    }
    assert_eq!(pool.take().capacity(), 32);
    for size in (1..=15).rev() {
        let spare = pool.take();
        assert!(spare.is_empty());
        assert_eq!(spare.capacity(), size);
    }
    assert_eq!(pool.take().capacity(), 0);
}

type Slots<const N: usize> = LocalKey<[Cell<Vec<u8>>; N]>;
thread_local! {
    // Consecutive lengths (e.g. forwarded addresses) should not displace
    // one another. Index directly, without rounding up the driver's charge.
    pub(crate) static REQUEST: [Cell<Vec<u8>>; 4] =
        const { [const { Cell::new(Vec::new()) }; 4] };
    pub(crate) static PREFETCH: [Cell<Vec<u8>>; 1] = const { [Cell::new(Vec::new())] };
    pub(crate) static RESPONSE: [Cell<Vec<u8>>; 1] = const { [Cell::new(Vec::new())] };
}

// Leave room for the encoded head alongside a small fixed reply.
// Retain at most six empty wire buffers per thread.
pub(crate) const MAX_SPARE: usize = 2048;

pub(crate) fn take<const N: usize>(slots: &'static Slots<N>, capacity: usize) -> Vec<u8> {
    // The driver charges capacity. Reusing a larger allocation would
    // change whether a subsequent exchange fits its buffer limit.
    if capacity <= MAX_SPARE {
        let bytes = slots.with(|s| s[capacity % N].take());
        if bytes.capacity() == capacity {
            return bytes;
        }
    }
    Vec::with_capacity(capacity)
}

pub(crate) fn release<const N: usize>(slots: &'static Slots<N>, mut bytes: Vec<u8>) {
    let capacity = bytes.capacity();
    if (1..=MAX_SPARE).contains(&capacity) {
        bytes.clear();
        slots.with(|s| s[capacity % N].set(bytes));
    }
}

#[test]
fn adjacent_request_capacities_reuse_distinct_empty_buffers() {
    let sizes = [320, 321, 322, 323];
    let buffers = sizes.map(|size| vec![1; size]);
    let addresses = buffers.each_ref().map(|bytes| bytes.as_ptr());
    for bytes in buffers {
        release(&REQUEST, bytes);
    }
    let active = sizes.map(|size| take(&REQUEST, size));
    for (i, bytes) in active.iter().enumerate() {
        assert!(bytes.is_empty());
        assert_eq!(bytes.capacity(), sizes[i]);
        assert_eq!(bytes.as_ptr(), addresses[i]);
    }
}

#[test]
fn request_slot_collisions_never_change_capacity_or_evict_a_neighbor() {
    let neighbor = vec![1; 321];
    let address = neighbor.as_ptr();
    release(&REQUEST, neighbor);
    for (stored, wanted) in [(320, 324), (324, 320)] {
        release(&REQUEST, vec![1; stored]);
        let bytes = take(&REQUEST, wanted);
        assert!(bytes.is_empty());
        assert_eq!(bytes.capacity(), wanted);
    }
    let bytes = take(&REQUEST, 321);
    assert!(bytes.is_empty());
    assert_eq!(bytes.as_ptr(), address);
}

#[test]
fn reuse_clears_bytes_preserves_capacity_and_never_shares_an_active_buffer() {
    let mut request = take(&REQUEST, 320);
    request.extend_from_slice(b"Authorization: private");
    let previous = request.as_ptr();
    release(&REQUEST, request);
    let cached = REQUEST.with(|slots| slots[0].take());
    assert!(cached.is_empty());
    assert_eq!(cached.capacity(), 320);
    REQUEST.with(|slots| slots[0].set(cached));
    let active = take(&REQUEST, 320);
    assert_eq!(active.as_ptr(), previous);
    assert!(active.is_empty());
    let other = take(&REQUEST, 320);
    assert_ne!(other.as_ptr(), previous);
    release(&RESPONSE, other);
    assert_eq!(RESPONSE.with(|slots| slots[0].take()).capacity(), 320);
    release(&REQUEST, active);
    assert_eq!(take(&REQUEST, 150).capacity(), 150);
    let oversized = MAX_SPARE + 1;
    REQUEST.with(|slots| slots[oversized % slots.len()].set(Vec::new()));
    release(&REQUEST, vec![0; oversized]);
    assert_eq!(
        REQUEST
            .with(|slots| slots[oversized % slots.len()].take())
            .capacity(),
        0
    );
}

#[test]
fn short_responses_reuse_the_wire_buffer_including_room_for_the_head() {
    let capacity = 1024 + 200;
    release(&RESPONSE, vec![1; capacity]);
    assert_eq!(RESPONSE.with(|slots| slots[0].take()).capacity(), capacity);
    release(&RESPONSE, vec![1; 8193]);
    assert_eq!(RESPONSE.with(|slots| slots[0].take()).capacity(), 0);
}
