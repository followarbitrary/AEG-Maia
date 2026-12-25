// Use registered nonblocking sockets so a missed wake or a lost first read
// shows up here, even when a request arrives in the same packet as a preface.
use super::*;
use crate::{Admission, ExchangeContext, scheduler};

struct Mixed {
    config: HttpConfig,
    connector: Connector,
    scheduler: Scheduler,
    id: u64,
    timers: TimerService,
    handler: TestHandler,
    admission: Admission,
    peer: TcpStream,
}

impl Mixed {
    fn new(tls: Option<(Arc<rustls::ServerConfig>, Duration)>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let (mut stream, peer) = core_pair(&listener);
        peer.set_nodelay(true).unwrap();
        peer.set_nonblocking(true).unwrap();
        let connector = Connector::new();
        let timers = TimerService::new();
        let config = HttpConfig {
            versions: Some(vec!["v1".into(), "v2".into()]),
            tls: tls.as_ref().map(|_| crate::HttpTlsConfig::default()),
            max_connections: 1,
            ..HttpConfig::default()
        };
        let mut scheduler = Scheduler::new(timers.clone());
        let admission = Admission::new(config.max_buffer_bytes);
        let lease = admission
            .acquire(stream.peer_addr().unwrap(), &config)
            .unwrap();
        let exchanges = Arc::new(ExchangeContext::new(
            connector.clone(),
            timers.clone(),
            &config,
        ));
        let mut accepted = Instant::now();
        if let Some((server, timeout)) = tls {
            stream.start_tls_server(server, timeout).unwrap();
            // Simulate a handshake lasting longer than HTTP's idle timeout.
            accepted -= Duration::from_millis(config.idle_timeout_ms + 1);
        }
        connector.register_connection(&stream).unwrap();
        let id = scheduler
            .insert(
                scheduler::Connection::negotiate(
                    stream,
                    accepted,
                    lease,
                    exchanges,
                    AccessFields::ALL,
                ),
                &config,
            )
            .unwrap();
        Self {
            config,
            connector,
            scheduler,
            id,
            timers,
            handler: TestHandler::new(),
            admission,
            peer,
        }
    }

    fn drive(&mut self) -> Vec<AccessLog> {
        let end = Instant::now() + Duration::from_secs(5);
        while !self.scheduler.has_pending_work() {
            assert!(!self.scheduler.is_empty(), "connection dropped");
            self.connector.dispatch_network_events().unwrap();
            assert!(Instant::now() < end, "missing wake");
        }
        self.scheduler
            .tick(&self.config, &self.handler, false)
            .unwrap()
    }

    fn fragment(&mut self, bytes: &[u8]) {
        self.peer.write_all(bytes).unwrap();
        assert!(self.drive().is_empty());
        assert_eq!(self.timers.len(), 1);
        assert!(!self.scheduler.has_pending_work());
        assert!(
            matches!(self.peer.peek(&mut [0]), Err(e) if e.kind() == io::ErrorKind::WouldBlock)
        );
    }
}

#[test]
fn direct_network_batch_selects_http1_once_and_continues_the_pipeline() {
    let mut io = Mixed::new(None);
    io.peer
        .write_all(&request("/pipe").repeat(REQUEST_BUDGET + 1))
        .unwrap();
    let end = Instant::now() + Duration::from_secs(5);
    while !io.scheduler.has_pending_work() {
        io.connector.dispatch_network_events().unwrap();
        assert!(Instant::now() < end, "missing read edge");
    }
    // Coalesce the queued wake and both direct reports for the same socket.
    let logs = io
        .scheduler
        .network_ready(&[io.id, io.id], &io.config, &io.handler, false)
        .unwrap();
    assert_eq!(logs.len(), REQUEST_BUDGET);
    assert!(io.scheduler.has_pending_work());
    assert_eq!(
        io.scheduler
            .tick(&io.config, &io.handler, false)
            .unwrap()
            .len(),
        1
    );
    assert_eq!(io.handler.count(), REQUEST_BUDGET + 1);
    assert!(!io.scheduler.has_pending_work());
    assert_eq!(io.timers.len(), 1);
}

#[cfg(target_os = "linux")]
#[test]
fn partial_preface_and_fin_release_the_lease_without_a_timer_wake() {
    let mut io = Mixed::new(None);
    io.peer.write_all(b"PRI ").unwrap();
    io.peer.shutdown(std::net::Shutdown::Write).unwrap();
    let end = Instant::now() + Duration::from_secs(2);
    // FIN may share the prefix's EPOLLET notification or arrive separately.
    // Never dispatch timers or manufacture another read notification here.
    while !io.scheduler.is_empty() {
        io.connector.dispatch_network_events().unwrap();
        if io.scheduler.has_pending_work() {
            assert!(
                io.scheduler
                    .tick(&io.config, &io.handler, false)
                    .unwrap()
                    .is_empty()
            );
        }
        assert!(Instant::now() < end, "partial preface parked after FIN");
        std::thread::yield_now();
    }
    assert!(io.timers.is_empty());
    assert_eq!(io.handler.count(), 0);
    assert!(
        io.admission
            .acquire(io.peer.local_addr().unwrap(), &io.config)
            .is_some()
    );
}

#[test]
fn fragmented_prior_knowledge_and_coalesced_first_stream() {
    use crate::v2::PREFACE;
    for split in [0, 1, 14, 23] {
        let mut io = Mixed::new(None);
        for byte in &PREFACE[..split] {
            io.fragment(&[*byte]);
        }
        let mut rest = PREFACE[split..].to_vec();
        rest.extend_from_slice(b"\0\0\0\x04\0\0\0\0\0"); // SETTINGS
        // HEADERS on stream 1 for GET http://a/
        rest.extend_from_slice(b"\0\0\x06\x01\x05\0\0\0\x01\x82\x86\x84\x01\x01a");
        io.peer.write_all(&rest).unwrap();
        let log = loop {
            if let Some(log) = io.drive().pop() {
                break log;
            }
        };
        assert_eq!(log.status, 200);
        assert_eq!(log.path(), Some("/"));
        assert_eq!(io.handler.count(), 1);
        assert_eq!(io.scheduler.len(), 1);
    }
}

#[test]
fn mismatched_preface_replays_all_http1_bytes_and_pipeline() {
    let mut io = Mixed::new(None);
    io.fragment(b"P");
    io.fragment(b"RI ");
    let mut rest = b"/one HTTP/1.1\r\nHost: example.test\r\n\r\n".to_vec();
    rest.extend_from_slice(&request("/two"));
    io.peer.write_all(&rest).unwrap();
    let mut logs = io.drive();
    while logs.len() < 2 {
        logs.extend(io.drive());
    }
    assert_eq!(logs[0].method.as_deref(), Some("PRI"));
    assert_eq!(logs[0].path(), Some("/one"));
    assert_eq!(logs[1].path(), Some("/two"));
    assert_eq!(io.handler.count(), 2);
    assert_eq!(io.timers.len(), 1);
}

#[test]
fn partial_preface_cannot_outlive_deadline_or_drain() {
    for cause in ["drain", "idle", "header", "rate"] {
        let mut io = Mixed::new(None);
        let draining = cause == "drain";
        match cause {
            "header" => io.config.header_timeout_ms = 1,
            "rate" => {
                io.config.min_read_bytes_per_sec = 8192;
                io.config.min_read_grace_ms = 1;
            }
            _ => {}
        }
        io.fragment(b"PRI ");
        let peer = io.peer.local_addr().unwrap();
        assert!(io.admission.acquire(peer, &io.config).is_none());
        if !draining {
            std::thread::sleep(Duration::from_millis(5));
        }
        match cause {
            "drain" => io.scheduler.wake_all(),
            "idle" => {
                // Apply a shorter idle limit to an already parked socket.
                // The initial read need not arrive within one millisecond.
                io.config.idle_timeout_ms = 1;
                io.scheduler.wake_all();
            }
            _ => {
                // One dispatch has a 1 ms time budget and can yield before
                // invoking the callback when the worker is descheduled.
                let deadline = Instant::now() + Duration::from_secs(1);
                while io.timers.dispatch(4) == 0 {
                    assert!(Instant::now() < deadline, "missing {cause} timeout");
                    std::thread::yield_now();
                }
            }
        }
        assert!(
            io.scheduler
                .tick(&io.config, &io.handler, draining)
                .unwrap()
                .is_empty()
        );
        assert!(io.scheduler.is_empty() && io.timers.is_empty(), "{cause}");
        assert!(io.admission.acquire(peer, &io.config).is_some());
        assert_eq!(io.handler.count(), 0);
    }
}

#[test]
fn fragmented_tls_hello_selects_one_codec_and_starts_a_fresh_http_timer() {
    let (mut server, client) = tls_configs();
    Arc::make_mut(&mut server)
        .alpn_protocols
        .insert(0, b"h2".to_vec());
    for expected in [None, Some(b"http/1.1".as_slice()), Some(b"h2".as_slice())] {
        let mut config = client.clone();
        Arc::make_mut(&mut config).alpn_protocols = match expected {
            None => vec![],
            Some(b"h2") => vec![b"http/1.1".to_vec(), b"h2".to_vec()],
            _ => vec![b"http/1.1".to_vec()],
        };
        let mut tls =
            rustls::ClientConnection::new(config, "localhost".try_into().unwrap()).unwrap();
        let mut io = Mixed::new(Some((server.clone(), Duration::from_secs(5))));
        let mut hello = Vec::new();
        tls.write_tls(&mut hello).unwrap();
        io.peer.write_all(&hello[..1]).unwrap();
        assert!(io.drive().is_empty());
        assert!(io.timers.is_empty());
        assert_eq!(io.scheduler.len(), 1);
        io.peer.write_all(&hello[1..]).unwrap();
        if expected == Some(b"h2") {
            tls.writer().write_all(crate::v2::PREFACE).unwrap();
            tls.writer().write_all(b"\0\0\0\x04\0\0\0\0\0").unwrap();
            tls.writer()
                .write_all(b"\0\0\x06\x01\x05\0\0\0\x01\x82\x87\x84\x01\x01a")
                .unwrap();
        } else {
            tls.writer().write_all(&request("/")).unwrap();
        }
        let end = Instant::now() + Duration::from_secs(5);
        let log = loop {
            if let Err(e) = tls.complete_io(&mut io.peer) {
                assert_eq!(e.kind(), io::ErrorKind::WouldBlock, "{e}");
            }
            io.connector.dispatch_network_events().unwrap();
            let mut logs = io.scheduler.tick(&io.config, &io.handler, false).unwrap();
            assert_eq!(io.scheduler.len(), 1);
            if let Some(log) = logs.pop() {
                break log;
            }
            assert!(
                Instant::now() < end,
                "stalled handshake or application data"
            );
        };
        assert_eq!(log.status, 200);
        assert_eq!(tls.alpn_protocol(), expected);
        assert_eq!(log.tls.unwrap().negotiated_alpn.as_deref(), expected);
        assert_eq!(io.handler.count(), 1);
        assert_eq!(io.timers.len(), 1);
    }
}

#[test]
fn handshake_expiry_or_drain_releases_the_pending_lease_without_http() {
    let (server, _) = tls_configs();
    for drain in [true, false] {
        let timeout = if drain {
            Duration::from_secs(5)
        } else {
            Duration::from_nanos(1)
        };
        let mut io = Mixed::new(Some((server.clone(), timeout)));
        if drain {
            io.scheduler.wake_all();
        } else {
            io.connector.service_connections().unwrap();
        }
        assert!(
            io.scheduler
                .tick(&io.config, &io.handler, drain)
                .unwrap()
                .is_empty()
        );
        assert!(io.scheduler.is_empty() && io.timers.is_empty());
        assert_eq!(io.handler.count(), 0);
        assert!(
            io.admission
                .acquire(io.peer.local_addr().unwrap(), &io.config)
                .is_some()
        );
    }
}

// Pause immediately after choosing HTTP/1 so the first turn's I/O allowance
// and lease can be checked before the application consumes any request bytes.
fn select_http1(config: &HttpConfig) -> (Connection, Admission) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let (stream, mut peer) = core_pair(&listener);
    peer.set_nodelay(true).unwrap();
    let connector = Connector::new();
    connector.register_connection(&stream).unwrap();
    let admission = Admission::new(config.max_buffer_bytes);
    let lease = admission
        .acquire(stream.peer_addr().unwrap(), config)
        .unwrap();
    let exchanges = ExchangeContext::new(connector.clone(), TimerService::new(), config);
    let mut state = scheduler::Connection::negotiate(
        stream,
        Instant::now(),
        lease,
        Arc::new(exchanges),
        AccessFields::ALL,
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    for byte in b"PO" {
        let scheduler::Connection::Negotiating(Some(mut pending)) = state else {
            panic!("selected a codec before the disambiguating byte");
        };
        pending.socket.watch_io(Waker::noop().clone());
        peer.write_all(&[*byte]).unwrap();
        while connector.dispatch_network_events().unwrap() == 0 {
            assert!(Instant::now() < deadline);
        }
        state = pending
            .poll(config, Waker::noop().clone(), Instant::now())
            .unwrap();
    }
    let scheduler::Connection::Http1(connection) = state else {
        panic!("PO must select HTTP/1");
    };
    (connection, admission)
}

#[test]
fn replayed_prefix_is_charged_to_the_io_budget_only_once() {
    let config = HttpConfig {
        versions: Some(vec!["v1".into(), "v2".into()]),
        ..Default::default()
    };
    let (conn, _) = select_http1(&config);
    assert_eq!(conn.state.input, b"PO");
    assert_eq!(conn.state.prefetched, 1);
}

#[test]
fn negotiated_http1_reuses_only_existing_small_charges_with_headroom() {
    for (max_connections, held) in [(8, 286), (9, 40)] {
        let config = HttpConfig {
            versions: Some(vec!["v1".into(), "v2".into()]),
            max_buffer_bytes: 256 * 1024,
            max_connections,
            ..Default::default()
        };
        let (mut conn, admission) = select_http1(&config);
        let lease = conn.state.lease.as_mut().unwrap();
        assert!(lease.retain(286));
        assert!(lease.retain(40));
        assert_eq!(
            admission.buffer_hint().free_bytes(),
            config.max_buffer_bytes - held
        );
        assert!(lease.retain(0));
        assert_eq!(
            admission.buffer_hint().free_bytes(),
            config.max_buffer_bytes
        );
    }
}

#[test]
fn fragmented_preface_keeps_the_scheduler_waker_for_buffered_streams() {
    let mut io = Mixed::new(None);
    io.fragment(b"PRI ");
    let mut rest = crate::v2::PREFACE[4..].to_vec();
    rest.extend_from_slice(b"\0\0\0\x04\0\0\0\0\0");
    for id in (1..=33u8).step_by(2) {
        rest.extend_from_slice(b"\0\0\x06\x01\x05\0\0\0");
        rest.push(id);
        rest.extend_from_slice(b"\x82\x86\x84\x01\x01a");
    }
    io.peer.write_all(&rest).unwrap();
    let mut logs = io.drive();
    assert!(logs.len() < 17);
    // No further network dispatch. The initial batch crosses the stream
    // budget twice, so the codec must keep waking the same scheduler ID.
    for _ in 0..8 {
        if logs.len() == 17 {
            break;
        }
        assert!(io.scheduler.has_pending_work());
        logs.extend(io.scheduler.tick(&io.config, &io.handler, false).unwrap());
    }
    assert_eq!(logs.len(), 17);
    assert!(logs.iter().all(|log| log.status == 200));
    assert_eq!(io.handler.count(), 17);
    assert_eq!(io.timers.len(), 1);
}
