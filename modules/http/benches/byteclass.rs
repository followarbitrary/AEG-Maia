//! Compare scalar and runtime-dispatched production byte classifiers.
#[path = "../src/byteclass.rs"]
#[allow(dead_code)]
mod byteclass;

use byteclass::Class;
use std::hint::black_box;
use std::time::{Duration, Instant};

fn measure(bytes: &[u8], class: Class, simd: bool) -> f64 {
    let start = Instant::now();
    let mut count = 0u64;
    loop {
        for _ in 0..1000 {
            let ok = if simd {
                byteclass::all(black_box(bytes), black_box(class))
            } else {
                byteclass::scalar(black_box(bytes), black_box(class))
            };
            assert!(black_box(ok));
        }
        count += 1000;
        if start.elapsed() >= Duration::from_millis(100) {
            return start.elapsed().as_secs_f64() * 1e9 / count as f64;
        }
    }
}

fn main() {
    println!("byte classification backend: {}", byteclass::backend_name());
    println!("valid bytes, unaligned slice; ns/call (includes dispatch)");
    println!(
        "{:18} {:>8} {:>14} {:>14} {:>10}",
        "class", "bytes", "scalar ns", "native ns", "speedup"
    );
    for (name, class) in [
        ("token", Class::Token),
        ("v2/v3 field name", Class::LowerToken),
        ("header value", Class::HeaderValue),
        ("URI", Class::Uri),
    ] {
        for len in [8, 15, 16, 31, 32, 64, 1024, 16384] {
            let input = vec![b'a'; len + 1];
            let bytes = &input[1..];
            let scalar = measure(bytes, class, false);
            let native = measure(bytes, class, true);
            println!(
                "{name:18} {len:8} {scalar:14.2} {native:14.2} {:10.2}",
                scalar / native
            );
        }
    }
}
