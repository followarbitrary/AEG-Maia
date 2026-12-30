//! HTTP/1 request parser microbenchmark without a benchmark-framework dependency.
//! Run from the repository root with:
//! `cargo bench --manifest-path modules/http/Cargo.toml --bench parser`.
//! Incremental cases include appending into a preallocated receive buffer.

use maia_module_http::{
    ExchangeContext, HttpConfig, ProxyTransport, ResponseTrailers, VARIABLES, router, websocket,
};

// The standalone parser compiles types.rs but never constructs a transport.
// Keep the response-only types opaque here, as they are outside the library.
#[allow(dead_code)]
mod phase {
    pub struct RequestState {
        pub reply: Option<std::sync::Mutex<super::types::Reply>>,
    }
    impl RequestState {
        pub fn bytes(&self) -> usize {
            unreachable!("the standalone parser never starts request processing")
        }
    }
}

#[allow(dead_code)]
mod cache {
    pub enum StoredBody {}
}

#[allow(dead_code)]
mod response {
    pub enum HeaderRules {}
}

#[allow(dead_code)]
mod handlers {
    pub enum CacheKind {
        Ordinary,
    }
    pub enum Multiplexed {
        Ordinary(super::types::Reply),
    }
}

#[cfg(any(target_os = "linux", target_os = "macos", windows))]
mod static_files {
    pub enum Transfer {}
}

#[path = "../src/clock.rs"]
#[allow(dead_code)]
mod clock;

// Compile the same private authority checks used by the request parser.
#[path = "../src/types.rs"]
#[allow(dead_code)]
mod types;

#[path = "../src/upload.rs"]
#[allow(dead_code)]
mod upload;

#[path = "../src/byteclass.rs"]
#[allow(dead_code)]
mod byteclass;

// Use the same bounded method buffer pool as the HTTP/1 driver.
#[path = "../src/wire.rs"]
#[allow(dead_code)]
mod wire;

#[path = "../src/v1/parser.rs"]
#[allow(dead_code)]
mod parser;

use parser::{ParseLimits, RequestParser};
use std::hint::black_box;
use std::time::{Duration, Instant};

const LIMITS: ParseLimits = ParseLimits {
    max_header_bytes: 64 * 1024,
    max_body_bytes: 0,
};

fn padded_get(header_bytes: usize) -> Vec<u8> {
    let mut request = b"GET /bench HTTP/1.1\r\nHost: localhost\r\nX-Padding: ".to_vec();
    let ending = b"\r\n\r\n";
    assert!(header_bytes >= request.len() + ending.len());
    request.resize(header_bytes - ending.len(), b'a');
    request.extend_from_slice(ending);
    request
}

fn measure(name: &str, request: &[u8], iterations: usize, chunk_bytes: Option<usize>) {
    let started = Instant::now();
    let mut total_iterations = 0;
    loop {
        for _ in 0..iterations {
            // Each request gets fresh state, including in the incremental cases.
            let mut parser = RequestParser::default();
            let parsed = if let Some(chunk_bytes) = chunk_bytes {
                let mut received = Vec::with_capacity(request.len());
                let mut completed = None;
                for chunk in request.chunks(chunk_bytes) {
                    received.extend_from_slice(black_box(chunk));
                    let result = parser
                        .parse(black_box(received.as_slice()), black_box(LIMITS))
                        .expect("valid incremental benchmark request");
                    if let Some(parsed) = result {
                        assert_eq!(received.len(), request.len(), "premature completion");
                        assert!(completed.replace(parsed).is_none());
                    }
                }
                completed.expect("incremental request must complete")
            } else {
                parser
                    .parse(black_box(request), black_box(LIMITS))
                    .expect("valid complete benchmark request")
                    .expect("complete request must parse")
            };
            assert_eq!(parsed.consumed, request.len());
            black_box(parsed);
        }
        total_iterations += iterations;
        // Fast cases also get a useful timing window; slow baseline cases keep
        // their small batch size instead of running thousands of quadratic parses.
        if started.elapsed() >= Duration::from_millis(100) {
            break;
        }
    }
    let iterations = total_iterations;
    let elapsed = started.elapsed().as_secs_f64();
    let ns_per_request = elapsed * 1_000_000_000.0 / iterations as f64;
    let requests_per_second = iterations as f64 / elapsed;
    // Count each original wire byte once, not every cumulative parse input.
    let mib_per_second = request.len() as f64 * requests_per_second / (1024.0 * 1024.0);
    println!(
        "{name:<25} {iterations:>8} {bytes:>9} {ns_per_request:>14.1} {requests_per_second:>14.1} {mib_per_second:>12.2}",
        bytes = request.len(),
    );
}

fn main() {
    println!("HTTP/1 RequestParser benchmark (fresh parser per request)");
    println!("Raw header bytes include request line and final CRLF; all requests have no body.");
    println!(
        "Incremental timings include buffer allocation and append, without stateless reparsing."
    );
    println!(
        "{:<25} {:>8} {:>9} {:>14} {:>14} {:>12}",
        "case", "requests", "header B", "ns/request", "requests/s", "MiB/s",
    );

    let short_get = b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n";
    measure("short GET / full", short_get, 20_000, None);
    for uri_bytes in [1024, 8192] {
        let request = format!(
            "GET /{} HTTP/1.1\r\nHost: localhost\r\n\r\n",
            "a".repeat(uri_bytes - 1)
        );
        measure(
            &format!("URI {uri_bytes} B / full"),
            request.as_bytes(),
            1_000,
            None,
        );
    }
    let mut many_headers = b"GET / HTTP/1.1\r\nHost: localhost\r\n".to_vec();
    for index in 0..60 {
        many_headers.extend_from_slice(
            format!(
                "X-Long-Header-Name-For-Simd-{index:02}: {}\r\n",
                "a".repeat(64)
            )
            .as_bytes(),
        );
    }
    many_headers.extend_from_slice(b"\r\n");
    measure("60 headers / full", &many_headers, 1_000, None);

    for kib in [16, 64] {
        let request = padded_get(kib * 1024);
        measure(&format!("{kib} KiB / full"), &request, 1_000, None);
        for (chunk_bytes, iterations) in [(1, 3), (64, 20), (1024, 100)] {
            measure(
                &format!("{kib} KiB / chunk {chunk_bytes}"),
                &request,
                iterations,
                Some(chunk_bytes),
            );
        }
    }
}
