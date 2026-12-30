//! These handlers select a proxy outside every configured routing table.
#![cfg(all(any(target_os = "linux", windows), target_has_atomic = "64"))]

use super::*;
use aeg_maia::event::EventBus;
use aeg_maia::logging::Logger;
use aeg_maia::memory::{BufferPool, SharedMemory};
use aeg_maia::module::{PeerDirectory, PeerInfo};
use aeg_maia::net::{ConnectOptions, ConnectRequest, RemoteEndpoint};
use aeg_maia::peer::PeerTransport;
use std::io;
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::AtomicBool;
use std::time::Duration;

struct NoPeers;

impl PeerDirectory for NoPeers {
    fn peers(&self) -> Vec<PeerInfo> {
        Vec::new()
    }
}

impl PeerTransport for NoPeers {
    fn try_send(&self, _: &PeerInfo, _: &str, _: &[u8]) -> io::Result<()> {
        unreachable!("single worker")
    }
}

fn worker(
    module: &Arc<HttpModule>,
    address: SocketAddr,
    receive: bool,
    connector: Connector,
    phases: &str,
) -> WorkerContext {
    let mut config = Config::default();
    config.process.workers = 1;
    config.memory.region_bytes = 4 * 1024 * 1024;
    let http = format!(
        "listen = [{{address = '{address}', proxy_protocol = {receive}}}]\n\
         allowed_hosts = ['*']\n\
         proxy_pool_idle_timeout_ms = 30000\n\
         phase_modules = [{phases}]\n\
         routes = [{{path = '/', body = 'overridden'}}]"
    );
    config.modules.insert("http".into(), http.parse().unwrap());
    let mut registry = Registry::new();
    registry.register(module.clone()).unwrap();
    let zones = registry.zone_plan(&config).unwrap();
    let bytes = SharedMemory::minimum_zone_bytes(&zones).unwrap();
    let logger = Logger::default();
    WorkerContext {
        slot: 0,
        generation: 1,
        incarnation: 1,
        config: Arc::new(config),
        variables: logger.variables().clone(),
        logger,
        events: Arc::new(EventBus::new()),
        timers: TimerService::new(),
        connector,
        tls: Default::default(),
        pool: BufferPool::new(4096, Duration::from_secs(1)),
        shared: Arc::new(SharedMemory::create_with_zones(bytes, &zones).unwrap()),
        accepting: AtomicBool::new(true),
        peers: Arc::new(NoPeers),
        peer_transport: Arc::new(NoPeers),
    }
}

#[track_caller]
fn until_ready<T>(mut step: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + Duration::from_secs(4);
    loop {
        if let Some(value) = step() {
            return value;
        }
        assert!(Instant::now() < deadline, "worker I/O stalled");
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn read_head(socket: &mut TcpStream, tick: &impl Fn()) -> String {
    let mut head = Vec::new();
    until_ready(|| {
        tick();
        let mut buf = [0; 1024];
        match socket.read(&mut buf) {
            Ok(0) => panic!("EOF before a complete head"),
            Ok(n) => head.extend_from_slice(&buf[..n]),
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => return None,
            Err(e) => panic!("{e}"),
        }
        head.ends_with(b"\r\n\r\n").then_some(())
    });
    String::from_utf8(head).unwrap()
}

fn exercise_direct_proxy(phases: &str, build: impl FnOnce(RouteConfig) -> HttpModule) {
    let origin = TcpListener::bind("127.0.0.1:0").unwrap();
    origin.set_nonblocking(true).unwrap();
    let route = RouteConfig {
        proxy_pass: Some(origin.local_addr().unwrap().to_string()),
        send_proxy_protocol: Some(SendProxyProtocol::V1),
        ..Default::default()
    };
    let module = Arc::new(build(route));

    // As in the HTTP/1 readiness tests, let Core own one end of a real
    // loopback pair and use the standard library end as the downstream.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = RemoteEndpoint::new(listener.local_addr().unwrap()).unwrap();
    let connector = Connector::new();
    let mut pending = connector
        .connect(ConnectRequest::new(endpoint, ConnectOptions::default()))
        .unwrap();
    let (mut client, destination) = listener.accept().unwrap();
    client.set_nonblocking(true).unwrap();
    let connection = until_ready(|| pending.poll().unwrap());
    let ctx = worker(&module, destination, false, connector, phases);
    module.start(&ctx).unwrap();
    module.on_connection("http-0", connection, &ctx).unwrap();
    let tick = || {
        ctx.connector.dispatch_network_events().unwrap();
        ctx.timers.dispatch(64);
        module.tick(&ctx).unwrap();
    };

    let expected = format!(
        "PROXY TCP4 127.0.0.1 127.0.0.1 {} {}\r\n",
        client.local_addr().unwrap().port(),
        destination.port()
    );
    let request = b"GET / HTTP/1.1\r\nHost: example.test\r\n\r\n";
    client.write_all(request).unwrap();
    let mut backend = until_ready(|| {
        tick();
        match origin.accept() {
            Ok((peer, _)) => Some(peer),
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => None,
            Err(e) => panic!("{e}"),
        }
    });
    backend.set_nonblocking(true).unwrap();
    for prefix in [expected.as_str(), ""] {
        if prefix.is_empty() {
            client.write_all(request).unwrap();
        }
        let head = read_head(&mut backend, &tick);
        assert!(
            head.starts_with(&format!("{prefix}GET / HTTP/1.1\r\n")),
            "{head:?}"
        );
        backend
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
            .unwrap();
        let response = read_head(&mut client, &tick);
        assert!(response.starts_with("HTTP/1.1 200 "), "{response:?}");
    }

    // The backend was idle and reusable. Closing the downstream must
    // retire it without an explicit cleanup call or an idle timeout.
    assert_eq!(
        backend.read(&mut [0; 1]).unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
    drop(client);
    until_ready(|| {
        tick();
        match backend.read(&mut [0; 1]) {
            Ok(0) => Some(()),
            Ok(_) => panic!("unexpected extra upstream bytes"),
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => None,
            Err(e) => panic!("{e}"),
        }
    });
    module.stop(&ctx);
}

#[test]
fn factory_proxy_forwards_direct_tcp_addresses_and_retires_idle_connections() {
    exercise_direct_proxy("", |route| {
        HttpModule::with_handler_factory(move |_, _| route.build_handler())
    });
}

struct ProxyModule(Phase, RouteConfig);

impl HttpSubmodule for ProxyModule {
    fn name(&self) -> &'static str {
        "external"
    }

    fn register(&self, _: &toml::Table, phases: &mut PhaseRegistry) -> Result<(), String> {
        phases.register(self.0, 0, Arc::new(Delegate(self.1.build_handler()?)))
    }
}

struct Delegate(Arc<dyn Handler>);

impl PhaseHandler for Delegate {
    fn on_worker_start(&self, _: &WorkerContext, http: &ExchangeContext) -> Result<(), String> {
        self.0.on_worker_start(http)
    }

    fn handle(&self, phase: Phase, ctx: &HttpContext) -> PhaseAction {
        match phase {
            Phase::PreContent | Phase::Content => PhaseAction::Respond(self.0.respond(ctx)),
            _ => PhaseAction::Next,
        }
    }
}

#[test]
fn content_phases_forward_direct_tcp_addresses_and_retire_idle_connections() {
    for phase in [Phase::PreContent, Phase::Content] {
        exercise_direct_proxy("{ name = 'relay', kind = 'external' }", |route| {
            HttpModule::new().with_submodule(ProxyModule(phase, route))
        });
    }
}

#[test]
fn inactive_content_and_non_content_phases_keep_the_default_listener_policy() {
    for (phase, configured) in [
        (Phase::Content, ""),
        (Phase::PreContent, "{ name = 'deny' }"),
        (Phase::Access, "{ name = 'external' }"),
        (Phase::Log, "{ name = 'external' }, { name = 'deny' }"),
    ] {
        let module =
            Arc::new(HttpModule::new().with_submodule(ProxyModule(phase, RouteConfig::default())));
        let ctx = worker(
            &module,
            "127.0.0.1:8080".parse().unwrap(),
            false,
            Connector::new(),
            configured,
        );
        module.start(&ctx).unwrap();
        assert!(
            !module.state.lock().unwrap().as_ref().unwrap().tcp["http-0"].send_proxy,
            "{phase:?} {configured}"
        );
        module.stop(&ctx);
    }
}

#[test]
fn custom_handler_with_inbound_proxy_protocol_tracks_outbound_connections() {
    let route = RouteConfig {
        proxy_pass: Some("127.0.0.1:9000".into()),
        send_proxy_protocol: Some(SendProxyProtocol::Auto),
        ..Default::default()
    };
    let module = Arc::new(HttpModule::with_handler(route.build_handler().unwrap()));
    let ctx = worker(
        &module,
        "127.0.0.1:8080".parse().unwrap(),
        true,
        Connector::new(),
        "",
    );
    module.start(&ctx).unwrap();
    {
        let state = module.state.lock().unwrap();
        let listener = &state.as_ref().unwrap().tcp["http-0"];
        assert!(listener.proxy_protocol);
        // After a successful header this flag ties pooled upstream sockets
        // to the downstream lease, even without a configured proxy route.
        assert!(listener.send_proxy);
    }
    module.stop(&ctx);
}
