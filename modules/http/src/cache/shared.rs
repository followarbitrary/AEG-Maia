//! Master-wide write barriers shared across worker generations.

use aeg_maia::memory::{LayoutKind, Region, RegionSpec, SharedMemory, ZoneSpec};
use std::sync::{
    Arc,
    atomic::{AtomicU64, Ordering},
};

pub(crate) const NAME: &str = "cache_epochs";
const SCHEMA: u64 = u64::from_le_bytes(*b"CACHEEP1");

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

pub(crate) struct Epochs {
    counters: Region,
    nonce: [u8; 16],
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
        Ok(Arc::new(Self { counters, nonce }))
    }

    pub(crate) fn nonce(&self) -> [u8; 16] {
        self.nonce
    }

    fn counter(&self, target: &[u8; 32]) -> &AtomicU64 {
        // The target is already a digest. Collisions only force extra misses.
        let hash = u64::from_le_bytes(target[..8].try_into().unwrap());
        let words = self.counters.spec().bytes / size_of::<u64>();
        let offset = (hash % words as u64) as usize * size_of::<u64>();
        self.counters
            .atomic(0, offset)
            .expect("checked atomic zone")
    }

    pub(crate) fn generation(&self, target: &[u8; 32]) -> u64 {
        self.counter(target).load(Ordering::Acquire)
    }

    pub(crate) fn invalidate(&self, target: &[u8; 32]) {
        self.counter(target).fetch_add(1, Ordering::AcqRel);
    }
}

#[cfg(all(test, any(target_os = "linux", windows)))]
mod tests {
    use super::*;
    use aeg_maia::{config::Config, module::Registry};

    fn mapping() -> Arc<SharedMemory> {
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
        writer.invalidate(&[0; 32]);
        assert_eq!(reader.generation(&[0; 32]), 1);
        assert_eq!(reader.generation(&alias), 1);
        assert_eq!(reader.generation(&[1; 32]), 0);
        drop(writer);
        let replacement = Epochs::attach(&memory).unwrap();
        assert_eq!(reader.nonce(), replacement.nonce());
        assert_eq!(replacement.generation(&[0; 32]), 1);
        replacement.invalidate(&alias);
        assert_eq!(reader.generation(&[0; 32]), 2);
        let separate = Epochs::attach(&mapping()).unwrap();
        assert_ne!(reader.nonce(), separate.nonce());
        assert_eq!(separate.generation(&[0; 32]), 0);
    }

    #[test]
    fn writes_from_an_uncached_generation_revoke_cached_gets() {
        use crate::{ExchangeContext, Handler, HttpConfig, Router};
        let memory = mapping();
        let build = |text: &str| {
            let config: HttpConfig = toml::from_str(text).unwrap();
            let router = Router::new(&config).unwrap();
            let mut worker = ExchangeContext::new(
                aeg_maia::net::Connector::new(),
                aeg_maia::timer::TimerService::new(),
                &config,
            );
            worker.cache_epochs = Some(Epochs::attach(&memory).unwrap());
            router.on_worker_start(&worker).unwrap();
            (router, worker)
        };
        let (old, _previous) = build("[[routes]]\nmethod='POST'\nstatus=204");
        let (reader, _current) = build("[[routes]]\ncache={}\nbody='file'");
        let request = |method| super::super::tests::request(method, "/", "Host: a");
        let hit = || {
            reader
                .handle(&request("GET"))
                .headers
                .iter()
                .any(|h| h.name.eq_ignore_ascii_case("age"))
        };
        assert!(!hit());
        assert!(hit());
        assert_eq!(old.handle(&request("POST")).status, 204);
        assert!(!hit());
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
    fn epochs_reject_a_raw_or_incompatible_mapping() {
        for zone in [
            ZoneSpec::raw("http::cache_epochs", 8),
            ZoneSpec::atomic("http::cache_epochs", 8),
        ] {
            let zones = [ZoneSpec::raw("http::admission", 8), zone];
            let memory = Arc::new(SharedMemory::create_with_zones(4096, &zones).unwrap());
            assert!(Epochs::attach(&memory).is_err());
        }
    }
}
