//! Small, exactly sized HTTP/1 wire buffers. One spare per direction.
use std::cell::Cell;
use std::thread::LocalKey;

type Slot = LocalKey<Cell<Vec<u8>>>;
thread_local! {
    pub(crate) static REQUEST: Cell<Vec<u8>> = const { Cell::new(Vec::new()) };
    pub(crate) static RESPONSE: Cell<Vec<u8>> = const { Cell::new(Vec::new()) };
}

const MAX_SPARE: usize = 1024;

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
