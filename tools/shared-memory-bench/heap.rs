//! Diagnostic server copies only. Include warm-up and all worker threads.
//! Count calls, not live bytes. Realloc is classified by its new size.
use std::alloc::{GlobalAlloc, Layout, System};
use std::io::Write;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};

static ENABLED: AtomicBool = AtomicBool::new(false);
const OVERFLOW: usize = 4097;
static OPS: [[AtomicU64; OVERFLOW + 1]; 4] =
    [const { [const { AtomicU64::new(0) }; OVERFLOW + 1] }; 4];

fn record(kind: usize, size: usize) {
    if ENABLED.load(Relaxed) {
        OPS[kind][size.min(OVERFLOW)].fetch_add(1, Relaxed);
    }
}

struct Probe;
#[global_allocator]
static ALLOCATOR: Probe = Probe;

// SAFETY: the hook only touches static atomic counters. Every operation
// forwards its original arguments and returns the System result unchanged.
unsafe impl GlobalAlloc for Probe {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        record(0, layout.size());
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        record(1, layout.size());
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        record(2, size);
        unsafe { System.realloc(ptr, layout, size) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        record(3, layout.size());
        unsafe { System.dealloc(ptr, layout) }
    }
}

pub fn start() {
    ENABLED.store(true, Relaxed);
}

pub fn stop() {
    ENABLED.store(false, Relaxed);
    let name = format!("allocs-{}", std::process::id());
    let temporary = format!(".{name}.tmp");
    let mut out = std::fs::File::create_new(&temporary).unwrap();
    for size in 0..=OVERFLOW {
        let counts = OPS.each_ref().map(|row| row[size].load(Relaxed));
        if counts != [0; 4] {
            let [alloc, zeroed, realloc, dealloc] = counts;
            writeln!(out, "{size},{alloc},{zeroed},{realloc},{dealloc}").unwrap();
        }
    }
    drop(out);
    std::fs::rename(temporary, name).unwrap();
}
