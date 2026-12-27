// Append only to a disposable copy of reverse_proxy/request.rs. Both builds
// use this exact test, with no admission instrumentation or socket I/O.
#[test]
#[ignore]
fn proxy_request_head_benchmark() {
    use crate::v1::parser::{ParseLimits, parse_request};
    use std::hint::black_box;
    use std::time::Instant;

    const N: usize = 500_000;
    for (case, extra) in [
        ("hot", "X-Forwarded-For: 192.0.2.1\r\n"),
        ("uniform", "X-Forwarded-For: 192.0.2.1\r\n"),
        ("interleaved", "X-Forwarded-For: 192.0.2.1\r\n"),
        ("direct", ""),
        (
            "mixed",
            "Connection: x-hide\r\nX-Hide: secret\r\nUser-Agent: test\r\nAccept: */*\r\nCookie: a=b\r\n",
        ),
    ] {
        let wire = format!("GET /bench HTTP/1.1\r\nHost: edge.test\r\n{extra}\r\n");
        let template = parse_request(
            wire.as_bytes(),
            ParseLimits {
                max_header_bytes: 4096,
                max_body_bytes: 0,
            },
        )
        .unwrap()
        .unwrap()
        .request;
        let mut requests = Vec::new();
        for i in 0..=255 {
            let mut r = template.clone();
            let last = if matches!(case, "uniform" | "interleaved") {
                i
            } else {
                1
            };
            let ip = std::net::IpAddr::from([192, 0, 2, last]);
            r.client_ip = Some(ip);
            if matches!(case, "uniform" | "interleaved") {
                r.headers[1].value = ip.to_string();
            }
            let head = prepare(&r, false)
                .unwrap()
                .encode("127.0.0.1:8080", None)
                .unwrap();
            let text = std::str::from_utf8(&head.bytes).unwrap();
            assert!(text.contains(&format!("X-Forwarded-For: {ip}\r\n")));
            assert!(!text.contains("secret"));
            requests.push(r);
        }
        let encode = |i: usize| {
            // Sixteen keep-alive connections. Visit each once per round,
            // using the same per-connection address offsets as bench.rs.
            let i = if case == "interleaved" {
                i / 16 + ((i * 7) % 16) * 3
            } else {
                i
            };
            let request = black_box(&requests[i % requests.len()]);
            let head = prepare(request, false)
                .unwrap()
                .encode("127.0.0.1:8080", None)
                .unwrap();
            black_box(&head);
            crate::wire::release(&crate::wire::REQUEST, head.bytes);
        };
        (0..4096).for_each(encode);
        let start = Instant::now();
        (0..N).for_each(encode);
        println!("head,{case},{N},{}", start.elapsed().as_nanos());
    }
}
