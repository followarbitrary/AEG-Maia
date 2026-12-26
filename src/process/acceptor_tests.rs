use super::*;
use crate::{
    config::Config,
    event::EventBus,
    logging::Logger,
    memory::BufferPool,
    module::{Module, PeerDirectory, PeerInfo},
    net::Connector,
};
use std::{
    net::TcpStream,
    sync::{Arc, Mutex, atomic::AtomicBool},
    time::Duration,
};
struct NoPeers;
impl PeerDirectory for NoPeers {
    fn peers(&self) -> Vec<PeerInfo> {
        Vec::new()
    }
}
impl crate::peer::PeerTransport for NoPeers {
    fn try_send(&self, _target: &PeerInfo, _module: &str, _payload: &[u8]) -> io::Result<()> {
        Err(io::Error::new(io::ErrorKind::NotFound, "no test peers"))
    }
}
struct Handler {
    name: &'static str,
    calls: Arc<Mutex<Vec<(String, String)>>>,
    reject: bool,
}
impl Module for Handler {
    fn name(&self) -> &str {
        self.name
    }
    fn prefer_single_accept(&self, ctx: &WorkerContext) -> bool {
        // The hint must run before acquiring the interprocess mutex.
        self.name == "first" && ctx.shared.try_accept_lock().unwrap().is_some()
    }
    fn on_connection(
        &self,
        listener: &str,
        connection: AcceptedConnection,
        ctx: &WorkerContext,
    ) -> std::result::Result<(), String> {
        assert!(connection.local_addr().unwrap().port() > 0);
        // Core must release the interprocess Accept Mutex before user code runs.
        let guard = ctx
            .shared
            .try_accept_lock()
            .unwrap()
            .expect("callback executed under Accept Mutex");
        drop(guard);
        self.calls
            .lock()
            .unwrap()
            .push((self.name.into(), listener.into()));
        if self.reject {
            Err("application rejected this connection".into())
        } else {
            Ok(())
        }
    }
}
#[test]
fn listener_routes_release_accept_lock_and_ignore_stale_events_after_quit() {
    let calls = Arc::new(Mutex::new(Vec::new()));
    let mut registry = Registry::new();
    registry
        .register(Arc::new(Handler {
            name: "first",
            calls: calls.clone(),
            reject: false,
        }))
        .unwrap();
    registry
        .register(Arc::new(Handler {
            name: "second",
            calls: calls.clone(),
            reject: true,
        }))
        .unwrap();
    // These are simulated master-created sockets, never created by a business callback.
    let first = TcpListener::bind("127.0.0.1:0").unwrap();
    let second = TcpListener::bind("127.0.0.1:0").unwrap();
    let first_address = first.local_addr().unwrap();
    let second_address = second.local_addr().unwrap();
    let mut acceptor = Acceptor::new(
        vec![
            (
                ListenerBinding {
                    module: "first".into(),
                    name: "one".into(),
                    address: first_address,
                },
                first,
            ),
            (
                ListenerBinding {
                    module: "second".into(),
                    name: "two".into(),
                    address: second_address,
                },
                second,
            ),
        ],
        &registry,
    )
    .unwrap();
    let shared = Arc::new(SharedMemory::create(4096).unwrap());
    let logger = Logger::default();
    let mut config = Config::default();
    config.process.workers = 2;
    let ctx = WorkerContext {
        slot: 0,
        generation: 1,
        incarnation: 1,
        config: Arc::new(config),
        variables: logger.variables().clone(),
        tls: Default::default(),
        logger,
        events: Arc::new(EventBus::new()),
        timers: crate::timer::TimerService::new(),
        pool: BufferPool::new(4096, Duration::from_secs(1)),
        shared: shared.clone(),
        connector: Connector::new(),
        accepting: AtomicBool::new(true),
        peers: Arc::new(NoPeers),
        peer_transport: Arc::new(NoPeers),
    };
    let mut poller = Poller::new().unwrap();
    acceptor.activate(&poller).unwrap();
    let _first_client = TcpStream::connect(first_address).unwrap();
    let _second_client = TcpStream::connect(second_address).unwrap();
    let held = shared.try_accept_lock().unwrap().unwrap();
    let pending = poller.wait(1000).unwrap();
    acceptor
        .dispatch(&pending, &shared, &registry, &ctx, &poller)
        .unwrap();
    assert!(
        calls.lock().unwrap().is_empty(),
        "busy Accept Mutex must defer, not block or accept"
    );
    drop(held);
    for _ in 0..10 {
        let tokens = poller.wait(100).unwrap();
        acceptor
            .dispatch(&tokens, &shared, &registry, &ctx, &poller)
            .unwrap();
        if calls.lock().unwrap().len() == 2 {
            break;
        }
    }
    let mut observed = calls.lock().unwrap().clone();
    observed.sort();
    assert_eq!(
        observed,
        vec![
            ("first".into(), "one".into()),
            ("second".into(), "two".into())
        ]
    );
    // Both listeners have enough consecutive full turns for a batch of two.
    // Only the first module asks to limit that batch to one.
    for listener in &mut acceptor.listeners {
        listener.burst = AcceptBurst {
            ready: true,
            full_turns: 4,
            deferrals: 0,
        };
    }
    let _more = [
        TcpStream::connect(first_address).unwrap(),
        TcpStream::connect(first_address).unwrap(),
        TcpStream::connect(second_address).unwrap(),
        TcpStream::connect(second_address).unwrap(),
    ];
    acceptor
        .dispatch(&[1, 2], &shared, &registry, &ctx, &poller)
        .unwrap();
    {
        let calls = calls.lock().unwrap();
        assert_eq!(calls.len(), 5);
        assert_eq!(calls.iter().filter(|(name, _)| name == "first").count(), 2);
    }
    acceptor
        .dispatch(&[1], &shared, &registry, &ctx, &poller)
        .unwrap();
    assert_eq!(calls.lock().unwrap().len(), 6);
    // An always-deferring module still gets a turn on the real level-
    // triggered listener. No new client is needed to rearm readiness.
    struct Deferred(Arc<AtomicBool>);
    impl Module for Deferred {
        fn name(&self) -> &str {
            "first"
        }
        fn accept_budget(&self, _: &WorkerContext, _: usize) -> usize {
            0
        }
        fn on_connection(
            &self,
            _: &str,
            _: AcceptedConnection,
            _: &WorkerContext,
        ) -> std::result::Result<(), String> {
            self.0.store(true, std::sync::atomic::Ordering::Relaxed);
            Ok(())
        }
    }
    let received = Arc::new(AtomicBool::new(false));
    let mut deferred = Registry::new();
    deferred
        .register(Arc::new(Deferred(received.clone())))
        .unwrap();
    let _waiting = TcpStream::connect(first_address).unwrap();
    for turn in 1..=4 {
        let events = poller.wait(1000).unwrap();
        assert_eq!(events, [1]);
        acceptor
            .dispatch(&events, &shared, &deferred, &ctx, &poller)
            .unwrap();
        assert_eq!(
            received.load(std::sync::atomic::Ordering::Relaxed),
            turn == 4
        );
    }

    // Repeated activation during resource backoff must not leave a stale retry
    // that would later EPOLL_CTL_ADD an already-registered descriptor.
    let listener = &mut acceptor.listeners[0];
    poller
        .delete(listener.socket.as_ref().unwrap().as_raw_fd())
        .unwrap();
    listener.registered = false;
    listener.retry_after = Some(std::time::Instant::now());
    acceptor.activate(&poller).unwrap();
    assert!(acceptor.listeners[0].retry_after.is_none());
    acceptor
        .dispatch(&[], &shared, &registry, &ctx, &poller)
        .unwrap();
    let _queued = TcpStream::connect(first_address).unwrap();
    let stale = poller.wait(1000).unwrap();
    assert!(!stale.is_empty());
    acceptor.quiesce(&poller).unwrap();
    assert!(
        acceptor
            .listeners
            .iter()
            .all(|listener| listener.socket.is_none())
    );
    acceptor
        .dispatch(&stale, &shared, &registry, &ctx, &poller)
        .unwrap();
    assert_eq!(calls.lock().unwrap().len(), 6);
    assert!(poller.wait(0).unwrap().is_empty());
}
