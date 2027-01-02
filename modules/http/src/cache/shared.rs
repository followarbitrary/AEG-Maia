//! Write barriers shared across worker generations and compatible binary upgrades.

use crate::{HttpConfig, config::RoutingScope};
use aeg_maia::memory::{LayoutKind, Region, RegionSpec, SharedMemory, ZoneSpec};
use std::net::SocketAddr;
use std::num::NonZeroU64;
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

pub(crate) const NAME: &str = "cache_epochs";
const SCHEMA: u64 = u64::from_le_bytes(*b"CACHEEP2");

pub(crate) fn region(bytes: usize) -> RegionSpec {
    // 1/32 of the region budget, independently of route and worker count.
    RegionSpec {
        name: NAME.into(),
        bytes: (bytes / 256).clamp(1, 65_536) * size_of::<u64>(),
    }
}

pub(crate) fn zone(spec: RegionSpec) -> ZoneSpec {
    ZoneSpec::atomic(spec.name, spec.bytes).schema(1, SCHEMA)
}

/// Shared responses are local to a routing table. Write barriers must also
/// reach workers whose table previously served any of the same endpoints.
pub(crate) struct Scope<'a> {
    config: &'a HttpConfig,
    routing: RoutingScope<'a>,
    identity: super::Target,
    pub(super) endpoints: Arc<[u64]>,
}

impl<'a> Scope<'a> {
    pub(crate) fn new(
        config: &'a HttpConfig,
        routing: RoutingScope<'a>,
        key: Option<&str>,
    ) -> Self {
        let mut endpoints = Vec::new();
        let mut policies = Vec::<super::Target>::new();
        let mut add = |address: &str,
                       tcp: bool,
                       udp: bool,
                       tls: Option<&crate::HttpTlsConfig>,
                       proxy: bool| {
            let address = address.parse::<SocketAddr>().expect("validated listener");
            // One inherited table may serve both schemes. A later switch
            // from cleartext to TLS must not link two unrelated TLS ports.
            let scheme = if tls.is_some() { "https" } else { "http" };
            for (transport, enabled) in [("tcp", tcp), ("udp", udp)] {
                if enabled {
                    let endpoint = format!("{scheme}/{transport}/{address}");
                    let digest = ring::digest::digest(&ring::digest::SHA256, endpoint.as_bytes());
                    endpoints.push(u64::from_le_bytes(digest.as_ref()[..8].try_into().unwrap()));
                    // Policy changes isolate content but must not break
                    // invalidation from writes still running on old workers.
                    let policy = format!("{endpoint} {proxy} {tls:?}");
                    let digest = ring::digest::digest(&ring::digest::SHA256, policy.as_bytes());
                    policies.push(digest.as_ref().try_into().unwrap());
                }
            }
        };
        if let Some(listener) = routing.listener {
            add(
                &listener.address,
                routing.supports("v1") || routing.supports("v2"),
                routing.supports("v3"),
                listener.effective_tls(config),
                listener.proxy_protocol || routing.sites.iter().any(|site| site.proxy_protocol),
            );
        } else {
            for group in config
                .listener_groups()
                .filter(|g| g.routing.listener.is_none())
            {
                for address in group.addresses {
                    add(
                        address,
                        group.tcp_mode().is_some(),
                        group.supports("v3"),
                        group.tls,
                        group.proxy_protocol(),
                    );
                }
            }
            // Preserve the legacy module-wide counter across complete address
            // changes and for standalone routers with no configured listener.
            endpoints.push(0);
        }
        // Keep the endpoint set in the key. Dropping an endpoint could
        // otherwise roll a sum of write counters back to an older value.
        policies.sort_unstable();
        let mut hash = ring::digest::Context::new(&ring::digest::SHA256);
        super::field(&mut hash, key.unwrap_or_default());
        // Relative static roots, disk paths and credentials resolve under
        // the launching process's cwd, which can change across an exec.
        if let Ok(path) = std::env::current_dir() {
            let bytes = path.as_os_str().as_encoded_bytes();
            hash.update(&bytes.len().to_be_bytes());
            hash.update(bytes);
        } else {
            // Without a stable directory identity keep this scope private.
            use ring::rand::{SecureRandom, SystemRandom};
            let mut nonce = [0; 16];
            SystemRandom::new()
                .fill(&mut nonce)
                .expect("cache scope nonce");
            hash.update(&nonce);
        }
        super::field(
            &mut hash,
            &format!(
                "{:?} {:?} {:?}",
                config.allowed_hosts, config.trusted_proxies, config.phase_modules
            ),
        );
        for policy in &policies {
            hash.update(policy);
        }
        Self {
            config,
            routing,
            identity: hash.finish().as_ref().try_into().unwrap(),
            endpoints: endpoints.into(),
        }
    }

    // Hash parsed settings once at startup. A route can move within its
    // table without losing its entries. Local upstream names shadow globals.
    pub(super) fn route(&self, site: usize, index: usize) -> super::Target {
        let site = site.checked_sub(1).map(|i| &self.routing.sites[i]);
        let route = site.map_or(self.routing.routes, |s| &s.routes).get(index);
        let upstream = route
            .and_then(|r| r.proxy_upstream.as_ref())
            .and_then(|name| {
                site.and_then(|s| s.upstreams.get(name))
                    .or_else(|| self.config.upstreams.get(name))
            });
        let mut hash = ring::digest::Context::new(&ring::digest::SHA256);
        hash.update(&self.identity);
        super::field(
            &mut hash,
            &format!(
                "{:?}",
                site.map(|s| (&s.server_names, s.proxy_protocol, &s.tls))
            ),
        );
        super::field(&mut hash, &format!("{route:?}"));
        super::field(&mut hash, &format!("{upstream:?}"));
        hash.finish().as_ref().try_into().unwrap()
    }
}

pub(crate) struct Epochs {
    counters: Region,
    slots: u64,
    nonce: [u8; 16],
}

#[cfg(test)]
thread_local! {
    static VERSION_CHECKS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

impl Epochs {
    pub(crate) fn attach(memory: &Arc<SharedMemory>) -> Result<Arc<Self>, String> {
        let error = |e| format!("HTTP cache epochs: {e}");
        let counters = memory.region("http::cache_epochs").map_err(error)?;
        let spec = counters.spec();
        if spec.kind != LayoutKind::Atomic
            || spec.shards != 1
            || spec.version != 1
            || spec.compatibility != SCHEMA
        {
            return Err("invalid HTTP cache epoch layout".into());
        }
        // Both zones are always present. Their independent seeds are populated
        // once before activation, including for mappings reopened on Windows.
        let admission = memory.region("http::admission").map_err(error)?;
        let mut nonce = [0; 16];
        nonce[..8].copy_from_slice(&counters.header().map_err(error)?.seed.to_le_bytes());
        nonce[8..].copy_from_slice(&admission.header().map_err(error)?.seed.to_le_bytes());
        let slots = (spec.bytes / size_of::<u64>()) as u64;
        Ok(Arc::new(Self {
            counters,
            slots,
            nonce,
        }))
    }

    pub(crate) fn nonce(&self) -> [u8; 16] {
        self.nonce
    }

    fn counter(&self, hash: u64) -> &AtomicU64 {
        let slot = if self.slots.is_power_of_two() {
            hash & (self.slots - 1)
        } else {
            hash % self.slots
        };
        let offset = slot as usize * size_of::<u64>();
        self.counters
            .atomic(0, offset)
            .expect("checked atomic zone")
    }

    // A target-wide change notification, never the authority for eviction.
    // Complementing the hash reduces overlap with the module-wide counter.
    fn notification(&self, target: &[u8; 32]) -> &AtomicU64 {
        self.counter(!u64::from_le_bytes(target[..8].try_into().unwrap()))
    }

    pub(super) fn revision(&self, target: &[u8; 32]) -> Option<NonZeroU64> {
        // Reserve None for unchecked entries. At u64::MAX use a full scan.
        NonZeroU64::new(
            self.notification(target)
                .load(Ordering::Acquire)
                .wrapping_add(1),
        )
    }

    fn counters<'a>(
        &'a self,
        target: &[u8; 32],
        endpoints: &'a [u64],
    ) -> impl Iterator<Item = &'a AtomicU64> {
        // Use target-dependent mixing so endpoints with the same low bits
        // do not collide for every URI in a power-of-two zone.
        let hash = u64::from_le_bytes(target[..8].try_into().unwrap());
        let multiplier = u64::from_le_bytes(target[8..16].try_into().unwrap()) | 1;
        endpoints
            .iter()
            .map(move |salt| self.counter(hash ^ salt.wrapping_mul(multiplier).rotate_right(32)))
    }

    pub(super) fn generation(&self, target: &[u8; 32], endpoints: &[u64]) -> u64 {
        #[cfg(test)]
        VERSION_CHECKS.set(VERSION_CHECKS.get() + 1);
        // Counters only increase. Summing catches changes on either side
        // of a split or merge, including a write to a shared bucket.
        self.counters(target, endpoints).fold(0u64, |sum, counter| {
            sum.wrapping_add(counter.load(Ordering::Acquire))
        })
    }

    pub(super) fn invalidate(&self, target: &[u8; 32], endpoints: &[u64]) {
        for counter in self.counters(target, endpoints) {
            counter.fetch_add(1, Ordering::AcqRel);
        }
        // Publish only after every affected endpoint has been updated.
        // Another generation may serve this endpoint in a larger group.
        self.notification(target).fetch_add(1, Ordering::Release);
    }
}

#[cfg(all(test, any(target_os = "linux", windows)))]
pub(super) mod tests {
    use super::*;
    use crate::{ExchangeContext, Handler, Router};
    use aeg_maia::{config::Config, module::Registry};

    pub(in crate::cache) fn mapping() -> Arc<SharedMemory> {
        let mut registry = Registry::new();
        crate::register(&mut registry).unwrap();
        let mut config = Config::default();
        config.memory.region_bytes = 16 * 1024;
        let zones = registry.zone_plan(&config).unwrap();
        let bytes = SharedMemory::minimum_zone_bytes(&zones).unwrap();
        assert!(
            bytes - SharedMemory::minimum_zone_bytes(&[]).unwrap() <= config.memory.region_bytes
        );
        Arc::new(SharedMemory::create_with_zones(bytes, &zones).unwrap())
    }

    #[test]
    fn epochs_survive_worker_replacement_and_only_collisions_discard_other_targets() {
        let memory = mapping();
        let reader = Epochs::attach(&memory).unwrap();
        let writer = Epochs::attach(&memory).unwrap();
        let mut alias = [0; 32];
        alias[0] = 64; // 16 KiB / 256 bytes per counter.
        writer.invalidate(&[0; 32], &[0]);
        assert_eq!(reader.generation(&[0; 32], &[0]), 1);
        assert_eq!(reader.generation(&alias, &[0]), 1);
        assert_eq!(reader.generation(&[1; 32], &[0]), 0);
        drop(writer);
        let replacement = Epochs::attach(&memory).unwrap();
        assert_eq!(reader.nonce(), replacement.nonce());
        assert_eq!(replacement.generation(&[0; 32], &[0]), 1);
        replacement.invalidate(&alias, &[0]);
        assert_eq!(reader.generation(&[0; 32], &[0]), 2);
        let separate = Epochs::attach(&mapping()).unwrap();
        assert_ne!(reader.nonce(), separate.nonce());
        assert_eq!(separate.generation(&[0; 32], &[0]), 0);
    }

    fn generation(memory: &Arc<SharedMemory>, text: &str) -> (Router, ExchangeContext) {
        let config: HttpConfig = toml::from_str(text).unwrap();
        let router = Router::new(&config).unwrap();
        let mut worker = ExchangeContext::new(
            aeg_maia::net::Connector::new(),
            aeg_maia::timer::TimerService::new(),
            &config,
        );
        worker.cache_epochs = Some(Epochs::attach(memory).unwrap());
        router.on_worker_start(&worker).unwrap();
        (router, worker)
    }

    fn check_reload(
        old: (&str, Option<&str>),
        new: (&str, Option<&str>),
        tls: bool,
        invalidate: bool,
    ) -> usize {
        let memory = mapping();
        // An old write-only worker completes its POST after the new worker
        // has already cached the response for the same authority and URI.
        let (writer, _previous) = generation(
            &memory,
            &format!("{}\nroutes = [{{method='POST',status=204}}]", old.0),
        );
        let (reader, _current) = generation(
            &memory,
            &format!("{}\nroutes = [{{cache={{}},body='file'}}]", new.0),
        );
        let writer = writer.for_listener(old.1).unwrap();
        let reader = reader.for_listener(new.1).unwrap();
        let request = |method| {
            let mut ctx = super::super::tests::request(method, "/", "Host: a");
            if tls {
                ctx.request.tls = Some(Arc::new(aeg_maia::net::TlsHandshakeInfo {
                    server_name: Some("a".into()),
                    client_cert_sha256: None,
                    negotiated_alpn: None,
                    protocol_version: None,
                    cipher_suite: None,
                    resumed: false,
                    client_hello: None,
                }));
            }
            ctx
        };
        let hit = || {
            let response = reader.handle(&request("GET"));
            assert_eq!(response.body.as_ref(), b"file");
            response
                .headers
                .iter()
                .any(|h| h.name.eq_ignore_ascii_case("age"))
        };
        assert!(!hit());
        VERSION_CHECKS.set(0);
        assert!(hit());
        assert!(hit());
        let steady_checks = VERSION_CHECKS.get();
        assert_eq!(writer.handle(&request("POST")).status, 204);
        assert_eq!(hit(), !invalidate, "{old:?} -> {new:?}");
        steady_checks
    }

    #[test]
    fn writes_from_an_uncached_generation_revoke_cached_gets() {
        check_reload(("", None), ("", None), false, true);
        // The module-wide cache identity historically survives a complete
        // change of listen addresses, even without an overlapping socket.
        check_reload(
            ("listen = ['127.0.0.1:8080']", None),
            ("listen = ['127.0.0.1:8081']", None),
            false,
            true,
        );
    }

    #[test]
    fn listener_epochs_survive_default_route_migrations_without_crossing_ports() {
        let shared = ("listen = ['127.0.0.1:8080','127.0.0.1:8081']", None);
        let partial = (
            "listen = ['127.0.0.1:8080', {address='127.0.0.1:8081', routes=[]}]",
            None,
        );
        let local = (
            "[[listeners]]\naddress = '127.0.0.1:8081'",
            Some("tcp/127.0.0.1:8081"),
        );
        let other = (
            "[[listeners]]\naddress = '127.0.0.1:8082'",
            Some("tcp/127.0.0.1:8082"),
        );
        check_reload(shared, local, false, true);
        check_reload(local, shared, false, true);
        check_reload(partial, local, false, false);
        check_reload(local, partial, false, false);
        check_reload(shared, other, false, false);
        check_reload(local, other, false, false);
    }

    #[test]
    fn shared_hits_skip_endpoint_scans_from_publication_until_a_write() {
        let single = ("listen = ['127.0.0.1:8081']", None);
        let shared = (
            "listen = ['127.0.0.1:8080','127.0.0.1:8081','127.0.0.1:8083']",
            None,
        );
        let local = (
            "[[listeners]]\naddress = '127.0.0.1:8081'",
            Some("tcp/127.0.0.1:8081"),
        );
        let other = (
            "[[listeners]]\naddress = '127.0.0.1:8082'",
            Some("tcp/127.0.0.1:8082"),
        );
        assert_eq!(check_reload(single, single, false, true), 0);
        assert_eq!(check_reload(shared, shared, false, true), 0);
        assert_eq!(check_reload(local, shared, false, true), 0);
        assert_eq!(check_reload(other, shared, false, false), 0);
    }

    #[test]
    fn listener_epochs_follow_both_transports_on_split_and_merge() {
        let prefix = "tls = {certificate='cert', private_key='key'}\n[[listeners]]\naddress='127.0.0.1:8443'";
        let tcp = (prefix, Some("tcp/127.0.0.1:8443"));
        let quic = format!("{prefix}\nversions = ['v3']");
        let udp = (quic.as_str(), Some("udp/127.0.0.1:8443"));
        let both = format!("{prefix}\nversions = ['v1','v3']");
        let mixed = (both.as_str(), tcp.1);
        for split in [tcp, udp] {
            check_reload(split, mixed, true, true);
            check_reload(mixed, split, true, true);
        }
        check_reload(tcp, udp, true, false);
        check_reload(udp, tcp, true, false);
    }

    #[test]
    fn listener_epochs_only_overlap_when_the_endpoint_serves_the_same_scheme() {
        let shared = (
            r#"
                tls = {certificate="cert", private_key="key"}
                listen = [{address="127.0.0.1:8080"}, {address="127.0.0.1:8443", tls=true}]
            "#,
            None,
        );
        let local = (
            "tls = {certificate='cert', private_key='key'}\n[[listeners]]\naddress='127.0.0.1:8080'",
            Some("tcp/127.0.0.1:8080"),
        );
        check_reload(shared, local, true, false);
        check_reload(local, shared, true, false);
    }

    #[test]
    fn disk_namespaces_isolate_matching_route_indices_on_distinct_listeners() {
        use crate::cache::Cache;
        let config: HttpConfig = toml::from_str(
            r#"
                listen = ["127.0.0.1:8080"]
                tls = {certificate="cert", private_key="key"}
                [[listeners]]
                address = "127.0.0.1:8443"
                routes = [{cache={}}]
                [[listeners]]
                address = "127.0.0.1:8443"
                versions = ["v3"]
                routes = [{cache={}}]
            "#,
        )
        .unwrap();
        config.validate().unwrap();
        let (_, worker) = generation(&mapping(), "");
        let namespaces = || {
            config
                .routing_scopes()
                .map(|routing| {
                    let scope = Scope::new(&config, routing, routing.key().as_deref());
                    Cache::for_route(&Default::default(), 0, 0, &scope, None).namespace(&worker)
                })
                .collect::<std::collections::BTreeSet<_>>()
        };
        let before = namespaces();
        assert_eq!(before.len(), 3);
        assert_eq!(namespaces(), before);
    }

    #[test]
    fn cold_workers_can_revoke_stale_gets_on_not_found_or_private_head() {
        use super::super::{Cache, CacheKind, Lookup, disk, key, tests::request};
        use crate::{
            CacheConfig, ExchangeContext, Handler, Header, HttpConfig, HttpContext, Response,
        };
        use std::time::{Duration, Instant, SystemTime};

        struct Origin;
        impl Handler for Origin {
            fn handle(&self, ctx: &HttpContext) -> Response {
                if ctx.method == "GET" {
                    return Response::empty(404);
                }
                let mut reply = Response::empty(200);
                reply.headers.push(Header {
                    name: "Cache-Control".into(),
                    value: "private, no-store".into(),
                });
                reply
            }
        }

        let memory = mapping();
        let worker = || {
            let mut ctx = ExchangeContext::new(
                aeg_maia::net::Connector::new(),
                aeg_maia::timer::TimerService::new(),
                &HttpConfig::default(),
            );
            ctx.cache_epochs = Some(Epochs::attach(&memory).unwrap());
            let cache = Cache::new(&CacheConfig {
                stale_if_error_secs: 30,
                ..Default::default()
            });
            cache.start(&ctx);
            (cache, ctx)
        };
        let (warm, _first) = worker();
        let (cold, _second) = worker();
        let handler = cold.bind(Arc::new(Origin));
        for method in ["GET", "HEAD"] {
            let req = request(method, "/", "Host: example");
            let key = key(&req, CacheKind::Ordinary).unwrap();
            let stale = || {
                let Lookup::Miss(miss) = warm.lookup(key, Instant::now()) else {
                    panic!("unexpected hit")
                };
                miss
            };
            stale().restore(disk::Record {
                headers: vec![],
                body: Arc::from([1]),
                stored: SystemTime::now() - Duration::from_secs(3),
                lifetime: Duration::from_secs(2),
                retention: Duration::from_secs(32),
                age: Duration::ZERO,
            });
            let pending = stale();
            assert!(pending.stale_reply(false).is_some());
            drop(handler.respond(&req));
            assert!(pending.stale_reply(false).is_none(), "{method}");
            assert!(!stale().stale);
        }
    }

    #[test]
    fn epoch_offsets_preserve_modulo_for_all_zone_sizes() {
        for slots in [1, 3, 16, 31, 64] {
            let spec =
                ZoneSpec::atomic("http::cache_epochs", slots * size_of::<u64>()).schema(1, SCHEMA);
            let zones = [ZoneSpec::raw("http::admission", 8), spec];
            let memory = Arc::new(SharedMemory::create_with_zones(4096, &zones).unwrap());
            let epochs = Epochs::attach(&memory).unwrap();
            for hash in [0, 1, slots as u64, u64::MAX - 1, u64::MAX] {
                let offset = (hash % slots as u64) as usize * size_of::<u64>();
                let expected = epochs.counters.atomic(0, offset).unwrap();
                assert!(std::ptr::eq(epochs.counter(hash), expected));
            }
        }
    }

    #[test]
    fn epochs_reject_a_raw_or_incompatible_mapping() {
        for zone in [
            ZoneSpec::raw("http::cache_epochs", 8),
            ZoneSpec::atomic("http::cache_epochs", 8),
            ZoneSpec::atomic("http::cache_epochs", 8).schema(1, u64::from_le_bytes(*b"CACHEEP1")),
        ] {
            let zones = [ZoneSpec::raw("http::admission", 8), zone];
            let memory = Arc::new(SharedMemory::create_with_zones(4096, &zones).unwrap());
            assert!(Epochs::attach(&memory).is_err());
        }
    }
}
