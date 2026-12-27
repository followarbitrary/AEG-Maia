// Linux loopback diagnostics only. Installed in disposable copies by timing.py.
// A port identifies one non-pipelined HTTP/1 connection in one fresh run.
// Each connection's vector index is its request sequence number.
use std::cell::RefCell;
use std::io::{BufWriter, Write};

pub fn now() -> u64 {
    let mut t = std::mem::MaybeUninit::<libc::timespec>::uninit();
    // SAFETY: t is writable, aligned storage for the clock result.
    assert_eq!(
        unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, t.as_mut_ptr()) },
        0
    );
    // SAFETY: the successful clock_gettime initialized the entire result.
    let t = unsafe { t.assume_init() };
    t.tv_sec as u64 * 1_000_000_000 + t.tv_nsec as u64
}

// Touch the allocation during warm-up, before recording the first sample.
pub fn storage<const N: usize>(count: usize) -> Vec<[u64; N]> {
    let mut rows = vec![[1; N]; count];
    std::hint::black_box(&rows);
    rows.clear();
    rows
}

// run.py starts server and client in one temporary working directory.
// Copy its unique name under a persistent root before the runner removes it.
pub fn dump<const N: usize>(name: &str, streams: &[(u16, Vec<[u64; N]>)]) {
    let root = std::path::PathBuf::from(std::env::var_os("MAIA_TIMING_DIR").unwrap());
    assert!(root.is_absolute());
    let dir = root.join(std::env::current_dir().unwrap().file_name().unwrap());
    std::fs::create_dir_all(&dir).unwrap();
    let mut file = BufWriter::new(std::fs::File::create_new(dir.join(name)).unwrap());
    for (port, rows) in streams {
        file.write_all(&port.to_le_bytes()).unwrap();
        file.write_all(&u32::try_from(rows.len()).unwrap().to_le_bytes())
            .unwrap();
        for row in rows {
            for stamp in row {
                file.write_all(&stamp.to_le_bytes()).unwrap();
            }
        }
    }
    file.flush().unwrap();
}

#[derive(Default)]
struct Trace {
    index: Vec<u8>,
    current: usize,
    streams: Vec<(u16, Vec<[u64; 4]>)>,
}
thread_local! {
    static TRACE: RefCell<Trace> = RefCell::default();
}

// Every H1 drive, including an upstream readiness wake, selects its own
// connection. The bench uses synchronous worker-local HTTP/1 exclusively.
pub fn select(port: u16) {
    TRACE.with_borrow_mut(|t| {
        if t.index.is_empty() {
            t.index.resize(65536, u8::MAX);
        }
        let entry = &mut t.index[port as usize];
        if *entry == u8::MAX {
            let n = std::env::var("MAIA_BENCH_REQUESTS")
                .map(|s| s.parse::<usize>().unwrap())
                .unwrap_or(2048);
            *entry = u8::try_from(t.streams.len()).unwrap();
            // Reserve on the first drive, during this connection's warm-up.
            t.streams.push((port, storage(n + 1)));
        }
        t.current = *entry as usize;
    });
}

pub fn mark(stage: usize) {
    let stamp = now();
    TRACE.with_borrow_mut(|t| {
        let rows = &mut t.streams[t.current].1;
        if stage == 0 {
            rows.push([stamp, 0, 0, 0]);
        } else {
            let row = rows.last_mut().unwrap();
            assert_eq!(row[stage], 0, "duplicate milestone");
            row[stage] = stamp;
        }
    });
}

pub fn stop() {
    TRACE.with_borrow(|t| dump(&format!("worker-{}", std::process::id()), &t.streams));
}
