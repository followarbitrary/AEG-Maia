use super::*;
use crate::admission::Admission;
use std::net::SocketAddr;

fn ms(value: u64) -> Duration {
    Duration::from_millis(value)
}

#[test]
fn a_trickle_cannot_extend_absolute_deadlines_even_during_drain() {
    let now = Instant::now();
    let config = HttpConfig {
        idle_timeout_ms: 50,
        header_timeout_ms: 100,
        body_timeout_ms: 160,
        min_read_bytes_per_sec: 0,
        ..HttpConfig::default()
    };
    for (head, suffix, deadline) in [
        ("GET / HTTP/1.1\r\nHost: ", "name", 100),
        (
            "POST / HTTP/1.1\r\nHost: x",
            "\r\nContent-Length: 9\r\n\r\na",
            160,
        ),
        (
            "POST / HTTP/1.1\r\nHost: x",
            "\r\nTransfer-Encoding: chunked\r\n\r\n9\r\na",
            160,
        ),
    ] {
        let mut state = State::new(now);
        let handler = TestHandler::new();
        let mut io = ScriptedIo::new(head.as_bytes());
        let start = now + ms(25);
        assert!(tick(&mut state, &mut io, &config, &handler, false, start).alive);
        io.input.extend(suffix.as_bytes());
        for t in (30..deadline).step_by(30) {
            io.input.push_back(b'z');
            assert!(
                tick(
                    &mut state,
                    &mut io,
                    &config,
                    &handler,
                    t >= 60,
                    start + ms(t)
                )
                .alive
            );
        }
        assert_eq!(state.deadline(&config), Some(start + ms(deadline)));
        io.write_allowance = 0;
        let result = tick(
            &mut state,
            &mut io,
            &config,
            &handler,
            true,
            start + ms(deadline),
        );
        assert!(result.alive);
        assert_eq!(result.logs[0].status, 408);
        assert!(state.input.is_empty());
        io.write_allowance = usize::MAX;
        let result = tick(
            &mut state,
            &mut io,
            &config,
            &handler,
            true,
            start + ms(deadline + 1),
        );
        assert!(!result.alive && result.logs.is_empty());
        assert_eq!(handler.count(), 0);
        assert!(text(&io).starts_with("HTTP/1.1 408 Request Timeout\r\n"));
    }
}

#[test]
fn shorter_body_deadline_applies_even_if_the_last_header_read_contains_the_entire_body() {
    let now = Instant::now();
    let config = HttpConfig {
        header_timeout_ms: 200,
        body_timeout_ms: 100,
        ..HttpConfig::default()
    };
    for (tail, status) in [
        ("Content-Length: 1\r\n\r\nx", 408),
        ("Transfer-Encoding: chunked\r\n\r\n1\r\nx\r\n0\r\n\r\n", 408),
        ("Content-Length: 0\r\n\r\n", 200),
    ] {
        let handler = TestHandler::new();
        let mut io = ScriptedIo::new(b"POST / HTTP/1.1\r\nHost: x\r\n");
        let mut state = State::new(now);
        assert!(tick(&mut state, &mut io, &config, &handler, false, now).alive);
        io.input.extend(tail.as_bytes());
        let result = tick(&mut state, &mut io, &config, &handler, false, now + ms(150));
        assert_eq!(result.logs[0].status, status, "{tail}");
        assert_eq!(handler.count(), usize::from(status == 200));
    }
}

#[test]
fn pipeline_preserves_first_byte_timestamp_but_completed_requests_do_not_expire_while_waiting() {
    let now = Instant::now();
    let config = HttpConfig {
        header_timeout_ms: 100,
        ..HttpConfig::default()
    };
    for (trailing, expected) in [(b"GE".to_vec(), 408), (request("/second"), 200)] {
        let mut state = State::new(now);
        let mut io = ScriptedIo::new(&[request("/first"), trailing].concat());
        let handler = TestHandler::new();
        io.write_allowance = 1;
        assert!(tick(&mut state, &mut io, &config, &handler, false, now).alive);
        assert_eq!(handler.count(), 1);
        io.write_allowance = usize::MAX;
        let second = tick(&mut state, &mut io, &config, &handler, false, now + ms(110));
        assert_eq!(second.logs[0].status, expected);
        assert!(text(&io).contains(&format!("/firstHTTP/1.1 {expected} ")));
    }
}

#[test]
fn rate_checks_only_credit_the_current_phase_and_exclude_chunk_framing() {
    let now = Instant::now();
    let config = HttpConfig {
        min_read_grace_ms: 100,
        min_read_bytes_per_sec: 100,
        ..HttpConfig::default()
    };
    let handler = TestHandler::new();
    for wire in [
        "GE",
        "POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 99\r\n\r\nx",
        "POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n1;long=extension\r\nx\r\n",
    ] {
        let mut io = ScriptedIo::new(wire.as_bytes());
        let mut state = State::new(now);
        assert!(tick(&mut state, &mut io, &config, &handler, false, now).alive);
        assert_eq!(state.deadline(&config), Some(now + ms(100)));
        let result = tick(&mut state, &mut io, &config, &handler, false, now + ms(100));
        assert_eq!(result.logs[0].status, 408);
        assert!(!result.alive);
    }
    let mut state = State::new(now);
    let mut io = ScriptedIo::new(b"GET /hello");
    assert!(tick(&mut state, &mut io, &config, &handler, false, now).alive);
    // Exactly 10 bytes in 100ms meets the limit.
    assert_eq!(state.deadline(&config), Some(now + ms(101)));
    io.input.extend(b" HTTP/1.1\r\nHost: x\r\n\r\n");
    let result = tick(&mut state, &mut io, &config, &handler, false, now + ms(100));
    assert_eq!(result.logs[0].status, 200);
}

#[test]
fn drain_deadline_bounds_progress_on_a_blocked_response() {
    let now = Instant::now();
    let config = HttpConfig {
        idle_timeout_ms: 100,
        header_timeout_ms: 100,
        body_timeout_ms: 150,
        ..HttpConfig::default()
    };
    let mut state = State::new(now);
    let mut io = ScriptedIo::new(&request("/"));
    let handler = TestHandler::new();
    for elapsed in [0, 75, 140] {
        io.write_allowance = 1;
        assert!(
            tick(
                &mut state,
                &mut io,
                &config,
                &handler,
                true,
                now + ms(elapsed)
            )
            .alive
        );
    }
    assert_eq!(state.deadline(&config), Some(now + ms(150)));
    io.write_allowance = usize::MAX;
    assert!(!tick(&mut state, &mut io, &config, &handler, true, now + ms(150)).alive);
    assert_eq!(io.output.len(), 3);
}

#[test]
fn http_budget_charges_only_the_encoded_static_response_and_retained_input() {
    let now = Instant::now();
    let peer: SocketAddr = "192.0.2.10:9876".parse().unwrap();
    for chunked_response in [true, false] {
        for (limit_kib, expected) in [(12, 200), (8, 503)] {
            let config = HttpConfig {
                max_buffer_bytes: limit_kib * 1024,
                chunked_response,
                routes: vec![crate::RouteConfig {
                    body: "x".repeat(8192),
                    ..Default::default()
                }],
                ..HttpConfig::default()
            };
            let router = crate::Router::new(&config).unwrap();
            let admission = Admission::new(config.max_buffer_bytes);
            let mut state = State::new(now);
            state.lease = admission.acquire(peer, &config);
            let mut io = ScriptedIo::new(&request("/"));
            io.write_allowance = 0;
            let result = state.tick(
                &mut io,
                &config,
                &router,
                false,
                &mut |_| Some("transport-id".into()),
                now,
            );
            assert!(result.alive);
            assert_eq!(
                result.logs[0].status, expected,
                "{chunked_response} {limit_kib}"
            );
            assert!(
                state
                    .output
                    .starts_with(format!("HTTP/1.1 {expected} ").as_bytes())
            );
            let remaining = admission.acquire(peer, &config).unwrap().buffer_limit();
            assert_eq!(remaining + state.retained_bytes(), config.max_buffer_bytes);
        }
    }
}

#[test]
fn http_budget_accounts_for_decoded_chunks_and_returns_credit_after_the_exchange() {
    let now = Instant::now();
    let config = HttpConfig {
        max_buffer_bytes: 64 * 1024,
        ..HttpConfig::default()
    };
    let admission = Admission::new(config.max_buffer_bytes);
    let peer: SocketAddr = "192.0.2.10:9876".parse().unwrap();
    let mut first = State::new(now);
    first.lease = admission.acquire(peer, &config);
    let mut second = State::new(now);
    second.lease = admission.acquire(peer, &config);
    let handler = TestHandler::new();
    let mut data =
        b"POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\n6000\r\n".to_vec();
    data.extend(vec![b'x'; 24576]);
    let mut io = ScriptedIo::new(&data);
    assert!(tick(&mut first, &mut io, &config, &handler, false, now).alive);
    assert!(first.parser.retained_bytes() >= 24576);
    let remaining = second.lease.as_ref().unwrap().buffer_limit();
    assert_eq!(remaining + first.retained_bytes(), config.max_buffer_bytes);
    let mut over = ScriptedIo::new(&vec![b'G'; remaining + 1]);
    let large_headers = HttpConfig {
        max_header_bytes: 65536,
        ..config.clone()
    };
    let mut result = tick(&mut second, &mut over, &large_headers, &handler, false, now);
    while result.alive {
        assert!(second.yielded);
        result = tick(&mut second, &mut over, &large_headers, &handler, false, now);
    }
    assert_eq!(result.logs[0].status, 503);
    assert_eq!(result.logs[0].peer_addr, Some(peer));
    assert_eq!(handler.count(), 0);
    io.input.extend(b"\r\n0\r\n\r\n");
    let result = tick(&mut first, &mut io, &config, &handler, false, now);
    assert_eq!(result.logs[0].status, 200);
    assert_eq!(result.logs[0].peer_addr, Some(peer));
    assert!(first.retained_bytes() <= READ_CHUNK);
    assert!(second.lease.as_ref().unwrap().buffer_limit() >= config.max_buffer_bytes - READ_CHUNK);
}

#[test]
fn chunked_upload_releases_unused_body_capacity_before_rejecting_it() {
    let now = Instant::now();
    let config = HttpConfig {
        max_buffer_bytes: 4096,
        ..HttpConfig::default()
    };
    let mut state = State::new(now);
    let handler = TestHandler::new();
    let mut io =
        ScriptedIo::new(b"POST / HTTP/1.1\r\nHost: x\r\nTransfer-Encoding: chunked\r\n\r\nc00\r\n");
    // The second read doubles the body allocation to 4096. Leave room
    // for subsequent one-byte fragments without repeated growth and trimming.
    let mut retained = 0;
    for count in [2048, 1022, 1, 1] {
        io.input.extend(std::iter::repeat_n(b'x', count));
        let waiting = tick(&mut state, &mut io, &config, &handler, false, now);
        assert!(waiting.alive && waiting.logs.is_empty());
        assert!(state.retained_bytes() <= config.max_buffer_bytes);
        if count == 1 {
            assert_eq!(state.request_storage(), retained);
        }
        retained = state.request_storage();
    }
    assert_eq!(state.parser.body_bytes(state.input.len()), 3072);
    io.input.extend(b"\r\n0\r\n\r\n");
    let done = tick(&mut state, &mut io, &config, &handler, false, now);
    assert_eq!(done.logs[0].status, 200);
    assert_eq!(handler.count(), 1);
}

#[test]
fn fixed_body_growth_stops_at_content_length_and_releases_oversized_buffers() {
    let now = Instant::now();
    let mut state = State::new(now);
    let config = HttpConfig::default();
    let mut handler = TestHandler::new();
    handler.body_size = Some(1);
    let mut wire = b"POST / HTTP/1.1\r\nHost: x\r\nContent-Length: 65536\r\n\r\n".to_vec();
    wire.extend(vec![b'x'; 65535]);
    let mut io = ScriptedIo::new(&wire);
    for _ in 0..3 {
        assert!(tick(&mut state, &mut io, &config, &handler, false, now).alive);
    }
    assert_eq!(state.input.len(), wire.len());
    assert!(state.input.capacity() <= wire.len() + 1);
    io.input.push_back(b'x');
    assert!(tick(&mut state, &mut io, &config, &handler, false, now).alive);
    assert_eq!(handler.count(), 1);
    assert_eq!(state.retained_bytes(), 0);
}

#[test]
fn busy_proxy_admission_has_bounded_timer_retries_even_on_spurious_wakes() {
    // The worker can have spent time processing earlier events in the batch.
    let now = Instant::now() - ms(10);
    let cfg = HttpConfig {
        max_connections_per_ip: 0,
        trusted_proxies: vec!["127.0.0.1".parse().unwrap()],
        ..HttpConfig::default()
    };
    let admission = Admission::new(cfg.max_buffer_bytes);
    let mut state = State::new(now);
    state.lease = admission.acquire("127.0.0.1:80".parse().unwrap(), &cfg);
    let app = TestHandler::new();
    let input = b"GET /bench HTTP/1.1\r\nHost: edge.test\r\nX-Key: k0001\r\nX-Forwarded-For: 10.0.1.1\r\nCookie: MAIA_ROUTE=zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz\r\n\r\n";
    let mut io = ScriptedIo::new(input);
    let drive = |state: &mut State, io: &mut ScriptedIo, at| {
        state.tick(
            io,
            &cfg,
            &app,
            false,
            &mut |_| Some("a".repeat(crate::request_id::ID_BYTES)),
            at,
        )
    };
    assert!(drive(&mut state, &mut io, now).alive);
    assert_eq!(app.count(), 1);
    io.output.clear();
    io.input.extend(input);
    admission.set_fixture_busy(true);
    let mut at = now;
    for _ in 0..4 {
        let earliest = at.max(Instant::now()) + ms(1);
        let pending = drive(&mut state, &mut io, at);
        assert!(pending.alive && pending.logs.is_empty() && io.output.is_empty());
        let retry = state.deadline(&cfg).unwrap();
        assert!(retry >= earliest, "retry timer already expired on return");
        for early in [at, retry - Duration::from_nanos(1)] {
            let pending = drive(&mut state, &mut io, early);
            assert!(pending.alive && pending.logs.is_empty() && io.output.is_empty());
            assert_eq!(state.deadline(&cfg), Some(retry));
        }
        at = retry;
    }
    let failed = drive(&mut state, &mut io, at);
    assert!(!failed.alive);
    assert_eq!(app.count(), 1);
    assert_eq!(failed.logs[0].status, 503);
    assert_eq!(failed.logs[0].client_ip, Some("10.0.1.1".parse().unwrap()));
    assert!(text(&io).starts_with("HTTP/1.1 503 "));
    admission.set_fixture_busy(false);
    let counts = admission.flush(Arc::default()).unwrap().unwrap();
    assert_eq!((counts.h1_deferred, counts.busy, counts.buffer), (4, 1, 0));
}

#[test]
fn busy_proxy_admission_refuses_a_head_exceeding_prepaid_credit() {
    let now = Instant::now();
    let cfg = HttpConfig {
        max_connections: 4,
        max_buffer_bytes: 4 * 32 * 1024,
        trusted_proxies: vec!["127.0.0.1".parse().unwrap()],
        ..HttpConfig::default()
    };
    let admission = Admission::new(cfg.max_buffer_bytes);
    let mut state = State::new(now);
    state.lease = admission.acquire("127.0.0.1:80".parse().unwrap(), &cfg);
    assert!(state.lease.as_ref().unwrap().covers(512));
    let app = TestHandler::new();
    let input = format!(
        "GET / HTTP/1.1\r\nHost: edge.test\r\nX-Forwarded-For: 2001:db8::1\r\nX-Data: {}\r\n\r\n",
        "x".repeat(512)
    );
    let mut io = ScriptedIo::new(input.as_bytes());
    admission.set_fixture_busy(true);
    let failed = state.tick(
        &mut io,
        &cfg,
        &app,
        false,
        &mut |_| Some("a".repeat(crate::request_id::ID_BYTES)),
        now,
    );
    assert!(!failed.alive && !state.waiting && state.input.is_empty());
    assert_eq!(failed.logs[0].status, 503);
    assert_eq!(
        failed.logs[0].client_ip,
        Some("2001:db8::1".parse().unwrap())
    );
    assert_eq!(app.count(), 0);
}

#[test]
fn busy_proxy_admission_never_parks_uncharged_input_or_extends_upload_deadlines() {
    let now = Instant::now();
    for budget in [4096, 128 * 1024] {
        let cfg = HttpConfig {
            max_connections: 4,
            max_buffer_bytes: budget,
            trusted_proxies: vec!["10.0.0.1".parse().unwrap()],
            body_timeout_ms: 1,
            ..HttpConfig::default()
        };
        let admission = Admission::new(budget);
        let mut state = State::new(now);
        state.lease = admission.acquire("10.0.0.1:80".parse().unwrap(), &cfg);
        let app = TestHandler::new();
        let mut io = ScriptedIo::new(
            b"POST / HTTP/1.1\r\nHost: test\r\nX-Forwarded-For: 192.0.2.1\r\nContent-Length: 1\r\n\r\na",
        );
        admission.set_fixture_busy(true);
        let first = tick(&mut state, &mut io, &cfg, &app, false, now);
        admission.set_fixture_busy(false);
        let (done, status) = if budget == 4096 {
            (first, 503)
        } else {
            assert!(first.alive && first.logs.is_empty());
            (
                tick(&mut state, &mut io, &cfg, &app, false, now + ms(1)),
                408,
            )
        };
        assert!(!done.alive && state.input.is_empty());
        assert_eq!(done.logs[0].status, status);
        assert_eq!(done.logs[0].client_ip, Some("192.0.2.1".parse().unwrap()));
        assert_eq!(app.count(), 0);
    }
}

#[test]
fn proxy_quota_is_held_until_flush_and_reusable_across_pooled_connections() {
    let now = Instant::now();
    let config = HttpConfig {
        max_connections_per_ip: 1,
        trusted_proxies: vec!["10.0.0.2".parse().unwrap()],
        access_log: false,
        ..HttpConfig::default()
    };
    let admission = Admission::new(config.max_buffer_bytes);
    let client: SocketAddr = "192.0.2.1:1234".parse().unwrap();
    let mut first = State::new(now);
    first.lease = Some(
        admission
            .acquire("10.0.0.2:80".parse().unwrap(), &config)
            .unwrap(),
    );
    let mut second = State::new(now);
    second.lease = Some(
        admission
            .acquire("10.0.0.2:81".parse().unwrap(), &config)
            .unwrap(),
    );
    let handler = TestHandler::new();
    let request = b"GET / HTTP/1.1\r\nHost: test\r\nX-Forwarded-For: 192.0.2.1\r\n\r\n";
    let mut io = ScriptedIo::new(request);
    io.write_allowance = 1;
    assert!(tick(&mut first, &mut io, &config, &handler, false, now).alive);
    assert!(admission.acquire(client, &config).is_none());
    io.write_allowance = usize::MAX;
    io.block_flush = true;
    assert!(tick(&mut first, &mut io, &config, &handler, false, now).alive);
    assert_eq!(io.flush_calls, 1);
    assert!(admission.acquire(client, &config).is_none());
    io.block_flush = false;
    assert!(tick(&mut first, &mut io, &config, &handler, false, now).alive);
    for state in [&mut second, &mut first] {
        let mut io = ScriptedIo::new(request);
        assert!(tick(state, &mut io, &config, &handler, false, now).alive);
        assert!(text(&io).starts_with("HTTP/1.1 200 "));
    }

    let mut direct = State::new(now);
    direct.lease = Some(admission.acquire(client, &config).unwrap());
    // Dropping an idle proxy must not return this client's slot a second time.
    drop(second);
    let mut io = ScriptedIo::new(request);
    assert!(tick(&mut direct, &mut io, &config, &handler, false, now).alive);
    assert!(admission.acquire(client, &config).is_none());
    let mut io = ScriptedIo::new(request);
    assert!(!tick(&mut first, &mut io, &config, &handler, false, now).alive);
    assert!(text(&io).starts_with("HTTP/1.1 503 "));
    assert!(admission.acquire(client, &config).is_none());
    drop(direct);
    assert!(admission.acquire(client, &config).is_some());
}

#[test]
fn proxy_limits_apply_at_validated_headers_and_share_counts_with_direct_peers() {
    let now = Instant::now();
    let config = HttpConfig {
        max_connections_per_ip: 1,
        trusted_proxies: vec!["10.0.0.0/24".parse().unwrap()],
        ..HttpConfig::default()
    };
    let admission = Admission::new(config.max_buffer_bytes);
    let peer = "10.0.0.2:8080".parse().unwrap();
    let client: SocketAddr = "192.0.2.1:9001".parse().unwrap();
    let mut first = State::new(now);
    first.lease = Some(admission.acquire(peer, &config).unwrap());
    let mut second = State::new(now);
    second.lease = Some(admission.acquire(peer, &config).unwrap());
    let handler = TestHandler::new();
    let mut partial = ScriptedIo::new(
        b"POST / HTTP/1.1\r\nHost: test\r\nX-Forwarded-For: 192.0.2.1\r\nTransfer-Encoding: chunked\r\n",
    );
    assert!(tick(&mut first, &mut partial, &config, &handler, false, now).alive);
    assert!(admission.acquire(client, &config).is_some());
    partial.input.extend(b"\r\n4\r\na");
    assert!(tick(&mut first, &mut partial, &config, &handler, false, now).alive);
    assert!(admission.acquire(client, &config).is_none());
    let mut blocked = ScriptedIo::new(
        b"HEAD / HTTP/1.1\r\nHost: test\r\nX-Forwarded-For: ::ffff:192.0.2.1\r\nContent-Length: 1\r\n\r\n",
    );
    let rejected = tick(&mut second, &mut blocked, &config, &handler, false, now);
    assert!(!rejected.alive);
    assert_eq!(rejected.logs[0].status, 503);
    assert_eq!(rejected.logs[0].client_ip, Some(client.ip()));
    assert_eq!(rejected.logs[0].peer_addr, Some(peer));
    assert!(text(&blocked).ends_with("\r\n\r\n"));
    drop(second);
    assert!(admission.acquire(client, &config).is_none());
    let timeout = tick(
        &mut first,
        &mut partial,
        &config,
        &handler,
        false,
        now + ms(3000),
    );
    assert!(!timeout.alive);
    assert_eq!(timeout.logs[0].status, 408);
    assert_eq!(timeout.logs[0].client_ip, Some(client.ip()));
    assert_eq!(handler.count(), 0);
    assert!(admission.acquire(client, &config).is_some());
}

#[test]
fn failed_pipeline_switch_logs_the_requested_client_without_leaking_the_old_one() {
    let now = Instant::now();
    let config = HttpConfig {
        max_connections_per_ip: 1,
        trusted_proxies: vec!["10.0.0.2".parse().unwrap()],
        ..HttpConfig::default()
    };
    let admission = Admission::new(config.max_buffer_bytes);
    let peer: SocketAddr = "10.0.0.2:88".parse().unwrap();
    let client: SocketAddr = "192.0.2.1:9010".parse().unwrap();
    let busy: SocketAddr = "192.0.2.2:9020".parse().unwrap();
    let _direct = admission.acquire(busy, &config).unwrap();
    for (header, status, expected) in [
        ("X-Forwarded-For: 192.0.2.2", 503, busy.ip()),
        ("X-Forwarded-For: invalid", 400, peer.ip()),
        ("Host: duplicate", 400, peer.ip()),
    ] {
        let mut state = State::new(now);
        state.lease = Some(admission.acquire(peer, &config).unwrap());
        let handler = TestHandler::new();
        let mut io = ScriptedIo::new(
            format!(
                "GET / HTTP/1.1\r\nHost: test\r\nX-Forwarded-For: 192.0.2.1\r\n\r\n\
             GET / HTTP/1.1\r\nHost: test\r\n{header}\r\n\r\n"
            )
            .as_bytes(),
        );
        let result = tick(&mut state, &mut io, &config, &handler, false, now);
        assert!(!result.alive);
        assert_eq!(handler.count(), 1);
        assert_eq!(result.logs[0].client_ip, Some(client.ip()));
        assert_eq!(result.logs[1].status, status);
        assert_eq!(result.logs[1].client_ip, Some(expected));
        assert_eq!(result.logs[1].peer_addr, Some(peer));
        assert!(admission.acquire(client, &config).is_some());
        assert!(admission.acquire(busy, &config).is_none());
    }
}
