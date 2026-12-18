//! Measure whole HTTP/2 and HTTP/3 literal decodes, including the output allocation.
#[path = "../src/huffman.rs"]
#[allow(dead_code)]
mod huffman;

use huffman::{Overflow, decode};
use std::hint::black_box;
use std::time::{Duration, Instant};

fn measure(name: &str, input: &[u8], expected: &[u8], policy: Overflow) {
    let run = || decode(black_box(input), 16384, policy).unwrap();
    assert_eq!(run(), expected);
    for _ in 0..512 {
        black_box(run());
    }
    let start = Instant::now();
    let mut count = 0u64;
    while start.elapsed() < Duration::from_millis(150) {
        for _ in 0..128 {
            black_box(run());
        }
        count += 128;
    }
    let ns = start.elapsed().as_secs_f64() * 1e9 / count as f64;
    println!("{name:24} {:>6} bytes {ns:10.2} ns/decode", input.len());
}

fn main() {
    let short = b"\xf1\xe3\xc2\xe5\xf2\x3a\x6b\xa0\xab\x90\xf4\xff";
    measure(
        "RFC 7541 authority",
        short,
        b"www.example.com",
        Overflow::Validate,
    );
    measure(
        "zero run, HPACK",
        &[0; 1000],
        &[b'0'; 1600],
        Overflow::Validate,
    );
    measure("zero run, QPACK", &[0; 1000], &[b'0'; 1600], Overflow::Stop);
    measure(
        "mixed five-bit codes",
        &b"\x00\x44\x32\x14\xc7\x42\x40\x11\x0c\x85".repeat(100),
        &b"012aceiost012ace".repeat(100),
        Overflow::Validate,
    );
}
