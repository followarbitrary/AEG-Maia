//! Run explicitly in release mode. Never make elapsed time a test assertion.
use super::*;
use crate::cache::{CacheKind, key, tests::request};
use std::hint::black_box;

fn measure(mut hit: impl FnMut(usize)) -> f64 {
    const SAMPLES: usize = 250_000;
    for i in 0..5_000 {
        hit(i);
    }
    let start = Instant::now();
    for i in 0..SAMPLES {
        hit(i);
    }
    start.elapsed().as_nanos() as f64 / SAMPLES as f64
}

#[test]
#[ignore = "cache hit timings, run in release mode on an idle host"]
fn precomputed_cache_hits() {
    let requests: Vec<_> = (0..128)
        .map(|i| request("GET", &format!("/bench/{i}"), "Host: localhost"))
        .collect();
    let keys: Vec<_> = requests
        .iter()
        .map(|r| key(r, CacheKind::Inline).unwrap())
        .collect();
    #[cfg(any(target_os = "linux", windows))]
    let scopes: &[&[u64]] = &[&[1 << 32], &[0, 1 << 32, 2 << 32]];
    #[cfg(not(any(target_os = "linux", windows)))]
    let scopes: &[&[u64]] = &[&[]];
    for &endpoints in scopes {
        for shared_body in [false, true] {
            let store = Cache::new(&crate::CacheConfig::default());
            #[cfg(any(target_os = "linux", windows))]
            {
                let mut state = store.lock();
                state.epochs =
                    Some(Epochs::attach(&crate::cache::shared::tests::mapping()).unwrap());
                state.endpoints = endpoints.into();
            }
            let now = Instant::now();
            for &k in &keys {
                let Lookup::Miss(miss) = store.lookup(k, now) else {
                    panic!("expected miss")
                };
                let bytes = Arc::from(*b"ok");
                miss.reserve(&[], Some(2)).unwrap().publish(if shared_body {
                    Body::Shared(bytes)
                } else {
                    Body::Buffered(bytes)
                });
            }
            // Avoid allocating labels inside the measurement. Consume a hit
            // directly, as a resumed follower or disk read does.
            let lookup = |i| {
                let Lookup::Hit(reply) = store.lookup(black_box(keys[i]), black_box(now)) else {
                    panic!("expected hit");
                };
                black_box(&reply);
            };
            let hot = measure(|_| lookup(0));
            let rotating = measure(|i| lookup(i % keys.len()));
            let batch = measure(|i| lookup(i / 8 % keys.len()));
            println!(
                "endpoints={} shared_body={shared_body} hot={hot:.1} rotating={rotating:.1} batch8={batch:.1} ns/hit",
                endpoints.len()
            );
            if !shared_body {
                let http1 = |i: usize| {
                    let req = black_box(&requests[i % requests.len()]);
                    let k = key(req, CacheKind::Inline).unwrap();
                    let Lookup::Hit(Reply::Buffered(response)) =
                        store.lookup_http1(k, black_box(now), &mut None)
                    else {
                        panic!("expected buffered hit")
                    };
                    black_box(&response);
                    recycle_hit_headers(response.headers);
                };
                let direct = measure(http1);
                let pair = measure(|i| {
                    http1(i * 2);
                    lookup((i * 2 + 1) % keys.len());
                });
                println!(
                    "HTTP/1 with key generation and recycling={direct:.1} ns/hit, HTTP/1 then generic={pair:.1} ns/pair"
                );
            }
        }
    }
}
