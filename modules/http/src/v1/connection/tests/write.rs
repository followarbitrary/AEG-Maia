use super::*;

fn ms(value: u64) -> Duration {
    Duration::from_millis(value)
}

#[test]
fn response_trickle_does_not_extend_the_absolute_write_deadline() {
    let now = Instant::now();
    let config = HttpConfig::default();
    let mut handler = TestHandler::new();
    let mut state = State::new(now);
    let mut io = ScriptedIo::new(&[request("/"), request("/next")].concat());
    // A large response sustains the minimum rate all the way to the deadline.
    handler.body_size = Some(8192);
    for elapsed in [0, 10000, 20000, 29999] {
        io.write_allowance = 1500;
        assert!(
            tick(
                &mut state,
                &mut io,
                &config,
                &handler,
                false,
                now + ms(elapsed)
            )
            .alive
        );
    }
    assert_eq!(state.deadline(&config), Some(now + ms(30000)));
    io.write_allowance = usize::MAX;
    let result = tick(
        &mut state,
        &mut io,
        &config,
        &handler,
        false,
        now + ms(30000),
    );
    assert!(!result.alive && result.logs.is_empty());
    assert_eq!(io.output.len(), 6000);
    assert_eq!(handler.count(), 1);
}

#[test]
fn minimum_write_rate_expires_stalled_responses_including_errors() {
    let now = Instant::now();
    let config = HttpConfig::default();
    let handler = TestHandler::new();
    for wire in [request("/"), b"GET / HTTP/1.1\r\nBroken\r\n\r\n".to_vec()] {
        let mut state = State::new(now);
        let mut io = ScriptedIo::new(&wire);
        io.write_allowance = 0;
        assert!(tick(&mut state, &mut io, &config, &handler, false, now).alive);
        assert_eq!(state.deadline(&config), Some(now + ms(2000)));
        io.write_allowance = 1;
        assert!(
            tick(
                &mut state,
                &mut io,
                &config,
                &handler,
                false,
                now + ms(1999)
            )
            .alive
        );
        io.write_allowance = usize::MAX;
        let result = tick(
            &mut state,
            &mut io,
            &config,
            &handler,
            false,
            now + ms(2000),
        );
        assert!(!result.alive && result.logs.is_empty());
        assert_eq!(io.output.len(), 1);
    }
}

#[test]
fn each_pipeline_response_has_a_fresh_rate_window() {
    let now = Instant::now();
    let config = HttpConfig {
        min_write_grace_ms: 100,
        min_write_bytes_per_sec: 100,
        ..HttpConfig::default()
    };
    let handler = TestHandler::new();
    let mut state = State::new(now);
    let mut io = ScriptedIo::new(&[request("/first"), request("/next")].concat());
    io.write_allowance = 10;
    assert!(tick(&mut state, &mut io, &config, &handler, false, now).alive);
    // Ten bytes in 100 ms still meets the minimum. Complete only the first response.
    assert_eq!(state.deadline(&config), Some(now + ms(101)));
    io.write_allowance = state.output.len() - state.written;
    assert!(tick(&mut state, &mut io, &config, &handler, false, now + ms(100)).alive);
    assert_eq!(handler.count(), 2);
    assert_eq!(state.deadline(&config), Some(now + ms(200)));
    io.write_allowance = usize::MAX;
    assert!(tick(&mut state, &mut io, &config, &handler, false, now + ms(199)).alive);
    assert_eq!(
        state.deadline(&config),
        Some(now + ms(199 + config.idle_timeout_ms))
    );
}

#[test]
fn disabling_rate_checks_keeps_the_absolute_deadline_through_flush() {
    let now = Instant::now();
    let config = HttpConfig {
        write_timeout_ms: 3000,
        min_write_bytes_per_sec: 0,
        ..HttpConfig::default()
    };
    let handler = TestHandler::new();
    let mut state = State::new(now);
    let mut io = ScriptedIo::new(&request("/"));
    io.block_flush = true;
    assert!(tick(&mut state, &mut io, &config, &handler, false, now).alive);
    assert_eq!(state.deadline(&config), Some(now + ms(3000)));
    assert!(tick(&mut state, &mut io, &config, &handler, true, now + ms(2999)).alive);
    assert_eq!(state.deadline(&config), Some(now + ms(3000)));
    io.block_flush = false;
    assert!(!tick(&mut state, &mut io, &config, &handler, true, now + ms(3000)).alive);
    assert_eq!(io.flush_calls, 2);
}

#[test]
fn pending_tls_flush_gets_no_rate_credit_for_plaintext_queued() {
    let now = Instant::now();
    let config = HttpConfig::default();
    let mut handler = TestHandler::new();
    handler.body_size = Some(8192);
    let mut state = State::new(now);
    state.tls = Some(Arc::new(TlsHandshakeInfo {
        client_cert_sha256: None,
        server_name: None,
        negotiated_alpn: None,
        protocol_version: None,
        cipher_suite: None,
        resumed: false,
        client_hello: None,
    }));
    let mut io = ScriptedIo::new(&[request("/"), request("/next")].concat());
    io.block_flush = true;
    assert!(tick(&mut state, &mut io, &config, &handler, false, now).alive);
    assert_eq!(state.written, state.output.len() + 8192);
    assert_eq!(io.output.len(), state.written);
    assert_eq!(state.deadline(&config), Some(now + ms(2000)));
    io.block_flush = false;
    assert!(
        !tick(
            &mut state,
            &mut io,
            &config,
            &handler,
            false,
            now + ms(2000)
        )
        .alive
    );
    assert_eq!(handler.count(), 1);
    assert_eq!(io.flush_calls, 1);
}
