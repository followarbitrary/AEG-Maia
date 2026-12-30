//! Worker-local HTTP health probes. The worker ticks at least every 10 ms.
//! Only a bounded set of in-flight probes is visited on each turn.
use super::balance::{Claim, ProbeLease, shared::Access};
use super::multiplexed::Opening;
use super::{Decoder, Dial, ExchangeContext, ExchangePoll, Group, Relay};
use crate::ProxyHttpVersion;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::Wake;
use std::time::{Duration, Instant};

const MAX_ACTIVE: usize = 32;

#[derive(Default)]
pub(crate) struct Checks {
    registered: HashMap<usize, ProxyHttpVersion>,
    due: BTreeMap<(Instant, usize), Job>,
    active: Vec<Probe>,
}

struct Job {
    id: usize,
    group: Arc<Group>,
    index: usize,
}

#[derive(Default)]
struct Ready(AtomicBool);

impl Wake for Ready {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Release);
    }
}

struct Probe {
    job: Job,
    lease: ProbeLease,
    relay: Relay,
    deadline: Instant,
    poll_at: Instant,
    ready: Arc<Ready>,
}

impl Probe {
    fn new(job: Job, lease: ProbeLease, version: ProxyHttpVersion, now: Instant) -> Self {
        let origin = job.group.nodes[job.index]
            .clone()
            .with_proxy(super::ProtocolHeader::probe(job.group.send_proxy_protocol));
        let policy = &job.group.policy;
        let path = policy.path.as_deref().expect("active health policy");
        let deadline = now + Duration::from_millis(policy.timeout_ms);
        // Probe the live listener without charging request slots or reusing
        // an idle connection. Fresh sockets share the worker's FD budget.
        let (output, opening) = if version == ProxyHttpVersion::V1 {
            let head = format!(
                "GET {path} HTTP/1.1\r\nHost: {}\r\nConnection: close\r\n\r\n",
                origin.authority()
            );
            (head.into_bytes(), None)
        } else {
            let scheme = if origin.tls.is_some() {
                "https"
            } else {
                "http"
            };
            let fields = vec![
                (b":method".into(), b"GET".to_vec()),
                (b":scheme".into(), scheme.as_bytes().to_vec()),
                (b":path".into(), path.as_bytes().to_vec()),
            ];
            (Vec::new(), Some(Opening::new(version, fields)))
        };
        let relay = Relay {
            origin,
            overrides: None,
            selected: None,
            worker_slot: None,
            group_slot: None,
            body_timeout: None,
            pending: None,
            preference: Default::default(),
            tried: 0,
            setup_deadline: deadline,
            dial: Dial::new(now, deadline, 1),
            socket: None,
            opening,
            started: false,
            decoder: Decoder::new(false),
            upload: super::RequestBody {
                output,
                remaining: Some(0),
                ..Default::default()
            },
            continuation: None,
            trailers: None,
            forward_trailers: false,
            poolable: false,

            host_offset: 0,
            head_len: 0,
        };
        Self {
            job,
            lease,
            relay,
            deadline,
            poll_at: now,
            ready: Arc::default(),
        }
    }

    fn poll(&mut self, worker: &ExchangeContext, now: Instant) -> std::task::Poll<Option<bool>> {
        use std::task::Poll::{Pending, Ready};
        if now >= self.deadline {
            return Ready(Some(false));
        }
        if !self.ready.0.swap(false, Ordering::AcqRel) && now < self.poll_at {
            return Pending;
        }
        let waker = self.ready.clone().into();
        let result = self.relay.poll_once(worker, &waker, true, None);
        self.observe(result, now)
    }

    fn observe(
        &mut self,
        result: Result<ExchangePoll, u16>,
        now: Instant,
    ) -> std::task::Poll<Option<bool>> {
        use std::task::Poll::{Pending, Ready};
        // A valid final 2xx header is sufficient. Never buffer a probe body.
        match result {
            Ok(ExchangePoll::Ready { response, .. }) => {
                return Ready(Some((200..300).contains(&response.status)));
            }
            Ok(ExchangePoll::Wait(wake)) => self.poll_at = wake.unwrap_or(self.deadline),
            Ok(ExchangePoll::Yield) => self.poll_at = now,
            // Local resource pressure says nothing about the node.
            Err(503) => return Ready(None),
            Ok(ExchangePoll::Receive) | Err(_) => return Ready(Some(false)),
        }
        Pending
    }
}

impl Checks {
    pub(super) fn register(&mut self, group: &Arc<Group>, version: ProxyHttpVersion) {
        // Handler clones share one schedule. Jobs retain the Arc for the
        // entire registration, so the address is unique until clear().
        let key = Arc::as_ptr(group) as usize;
        if let Some(current) = self.registered.get_mut(&key) {
            // Probe the highest ordinary HTTP version used by the group,
            // regardless of route order or WebSocket configuration.
            *current = (*current).max(version);
            return;
        }
        self.registered.insert(key, version);
        let now = Instant::now();
        for index in 0..group.nodes.len() {
            let id = self.active.len() + self.due.len();
            self.due.insert(
                (now, id),
                Job {
                    id,
                    group: group.clone(),
                    index,
                },
            );
        }
    }

    pub(crate) fn clear(&mut self) {
        self.registered.clear();
        self.due.clear();
        self.active.clear();
    }

    fn tick(&mut self, worker: &ExchangeContext, now: Instant) {
        // A non-owner need only revisit the published deadline. Bound the
        // number of claims per turn even when all probes belong to peers.
        let mut budget = MAX_ACTIVE;
        while budget > 0
            && self.active.len() < MAX_ACTIVE
            && self
                .due
                .first_key_value()
                .is_some_and(|((at, _), _)| *at <= now)
        {
            let (_, job) = self.due.pop_first().expect("due probe");
            budget -= 1;
            let delay = match job.group.claim(job.index, now) {
                Ok(Claim::Acquired(lease)) => {
                    let version = self.registered[&(Arc::as_ptr(&job.group) as usize)];
                    self.active.push(Probe::new(job, lease, version, now));
                    continue;
                }
                Ok(Claim::Later(delay)) => delay.min(job.group.policy.interval()),
                Err(Access::Busy) => Duration::from_millis(2),
                Err(Access::Failed | Access::Full) => job.group.policy.interval(),
            };
            self.due.insert((now + delay, job.id), job);
        }
        for index in (0..self.active.len()).rev() {
            if let std::task::Poll::Ready(result) = self.active[index].poll(worker, now) {
                let probe = self.active.swap_remove(index);
                let job = probe.job;
                job.group.finish_probe(job.index, probe.lease, result, now);
                self.due
                    .insert((now + job.group.policy.interval(), job.id), job);
            }
        }
    }
}

impl ExchangeContext {
    pub(crate) fn poll_health_checks(&self) {
        let mut checks = self.checks.lock().unwrap_or_else(|p| p.into_inner());
        if !checks.due.is_empty() || !checks.active.is_empty() {
            checks.tick(self, Instant::now());
        }
    }
}

#[test]
fn one_schedule_per_group_uses_highest_ordinary_version_in_any_order() {
    use super::{ProxyBackend, ProxyHealthConfig, ProxyTlsConfig, ReverseProxyHandler};
    use crate::{
        Handler,
        ProxyHttpVersion::{V1, V2, V3},
    };
    let worker = ExchangeContext::new(
        aeg_maia::net::Connector::new(),
        aeg_maia::timer::TimerService::new(),
        &crate::HttpConfig::default(),
    );
    let handler = ReverseProxyHandler::from_backends(
        &[
            ProxyBackend::new("localhost:443"),
            ProxyBackend::new("localhost:8443"),
        ],
        Some(&ProxyTlsConfig {
            verify: false,
            ..Default::default()
        }),
        Some(&ProxyHealthConfig {
            path: Some("/health".into()),
            ..Default::default()
        }),
    )
    .unwrap()
    .with_websocket_upstream(V3)
    .unwrap();
    for (versions, expected) in [
        ([V1, V1, V1], V1),
        ([V2, V1, V2], V2),
        ([V1, V2, V3], V3),
        ([V3, V2, V1], V3),
    ] {
        for version in versions {
            handler
                .clone()
                .with_http_version(version)
                .unwrap()
                .on_worker_start(&worker)
                .unwrap();
        }
        let mut checks = worker.checks.lock().unwrap();
        assert!(checks.registered.values().copied().eq([expected]));
        assert_eq!(checks.due.len(), handler.group.nodes.len());
        checks.clear();
    }
}

#[test]
fn unpublished_defaults_do_not_start_probes_or_change_the_live_protocol() {
    use crate::{Handler, HttpConfig, ProxyHttpVersion::V1};
    let value = toml::from_str(
        r#"
        [upstreams.api]
        backends = [{address = "127.0.0.1:8082"}]
        health = {path = "/ready"}
        [[routes]]
        proxy_upstream = "api"
        proxy_http_version = "v2"
        [[sites]]
        server_names = ["inactive.test"]
        [[sites.routes]]
        proxy_pass = "127.0.0.1:8083"
        proxy_health = {path = "/health"}
        [[listeners]]
        address = "127.0.0.1:8080"
        routes = [{proxy_upstream = "api"}]
        "#,
    )
    .unwrap();
    let config = HttpConfig::parse_for_runtime(Some(&value)).unwrap();
    let worker = ExchangeContext::new(
        aeg_maia::net::Connector::new(),
        aeg_maia::timer::TimerService::new(),
        &config,
    );
    let (handler, _) = crate::router::worker_handler(&config, None, &Default::default()).unwrap();
    handler.on_worker_start(&worker).unwrap();
    let checks = worker.checks.lock().unwrap();
    assert_eq!(checks.due.len(), 1);
    assert!(checks.registered.values().copied().eq([V1]));
    assert_eq!(config.referenced_upstreams()["api"].1, V1);
}

#[test]
fn active_check_uses_http2_for_a_group_shared_with_http1_routes() {
    use super::{ProxyBackend, ProxyHealthConfig, ReverseProxyHandler};
    use crate::Handler;
    use std::io::{Read, Write};
    use std::net::TcpListener;

    let worker = ExchangeContext::new(
        aeg_maia::net::Connector::new(),
        aeg_maia::timer::TimerService::new(),
        &crate::HttpConfig::default(),
    );
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let handler = ReverseProxyHandler::from_backends(
        &[ProxyBackend::new(
            listener.local_addr().unwrap().to_string(),
        )],
        None,
        Some(&ProxyHealthConfig {
            path: Some("/ready".into()),
            ..Default::default()
        }),
    )
    .unwrap();
    for version in [
        ProxyHttpVersion::V1,
        ProxyHttpVersion::V2,
        ProxyHttpVersion::V1,
    ] {
        handler
            .clone()
            .with_http_version(version)
            .unwrap()
            .on_worker_start(&worker)
            .unwrap();
    }
    assert_eq!(worker.checks.lock().unwrap().due.len(), 1);
    let deadline = Instant::now() + Duration::from_secs(3);
    let drive = || {
        assert!(Instant::now() < deadline, "health check stalled");
        worker.connector.dispatch_network_events().unwrap();
        worker.poll_health_checks();
        std::thread::yield_now();
    };
    drive();
    listener.set_nonblocking(true).unwrap();
    let mut peer = loop {
        match listener.accept() {
            Ok((peer, _)) => break peer,
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => drive(),
            Err(e) => panic!("{e}"),
        }
    };
    peer.set_nonblocking(true).unwrap();
    let mut wire = vec![];
    peer.write_all(&[0, 0, 0, 4, 0, 0, 0, 0, 0]).unwrap(); // SETTINGS
    let mut offset = crate::v2::PREFACE.len();
    'request: loop {
        drive();
        let mut bytes = [0; 1024];
        match peer.read(&mut bytes) {
            Ok(0) => panic!("probe connection closed"),
            Ok(n) => wire.extend_from_slice(&bytes[..n]),
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => continue,
            Err(e) => panic!("{e}"),
        }
        assert!(wire.starts_with(crate::v2::PREFACE) || crate::v2::PREFACE.starts_with(&wire));
        while wire.len() >= offset + 9 {
            let frame = &wire[offset..];
            let size = u32::from_be_bytes([0, frame[0], frame[1], frame[2]]) as usize;
            if frame.len() < 9 + size {
                break;
            }
            if frame[3] == 1 {
                // The complete GET can end on its initial HEADERS.
                assert_eq!(&frame[4..9], &[5, 0, 0, 0, 1]);
                break 'request;
            }
            assert_eq!(frame[3], 4);
            offset += 9 + size;
        }
    }
    // :status 200 without END_STREAM. Health uses the final headers alone.
    peer.write_all(&[0, 0, 1, 1, 4, 0, 0, 0, 1, 0x88]).unwrap();
    while !worker.checks.lock().unwrap().active.is_empty() {
        drive();
    }
    assert!(
        handler
            .group
            .try_select(0, Instant::now())
            .unwrap()
            .is_some()
    );
    assert_eq!(worker.checks.lock().unwrap().due.len(), 1);
}

#[test]
fn active_checks_ignore_local_pressure_but_count_upstream_503() {
    use super::{
        ProxyBackend, ProxyHealthConfig, ReverseProxyHandler, StreamResponse, gateway_error,
    };
    use std::task::Poll::Ready;
    let group = ReverseProxyHandler::from_backends(
        &[ProxyBackend::new("127.0.0.1:80")],
        None,
        Some(&ProxyHealthConfig {
            path: Some("/health".into()),
            ..Default::default()
        }),
    )
    .unwrap()
    .group;
    let now = Instant::now();
    let local = Err(gateway_error(std::io::ErrorKind::OutOfMemory.into()));
    let upstream = Ok(ExchangePoll::Ready {
        response: StreamResponse::new(503, Vec::new(), Some(0), std::io::empty()),
        buffered_bytes: 0,
    });
    for (at, result, healthy) in [
        (now, local, true),
        (now + group.policy.interval(), upstream, false),
    ] {
        let Claim::Acquired(lease) = group.claim(0, at).unwrap() else {
            panic!("probe was due");
        };
        let job = Job {
            id: 0,
            group: group.clone(),
            index: 0,
        };
        let mut probe = Probe::new(job, lease, ProxyHttpVersion::V1, at);
        let Ready(verdict) = probe.observe(result, at) else {
            panic!("probe must have finished");
        };
        group.finish_probe(0, lease, verdict, at);
        assert_eq!(group.try_select(0, at).unwrap().is_some(), healthy);
    }
}
