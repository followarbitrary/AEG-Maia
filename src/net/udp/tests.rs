use super::*;

#[test]
fn udp_counter_stops_at_the_limit_without_wrapping() {
    use std::sync::atomic::{AtomicU64, Ordering::SeqCst};

    let value = AtomicU64::new(u64::MAX - 1);
    assert_eq!(
        fetch_increment_below(&value, u64::MAX, SeqCst, SeqCst),
        Some(u64::MAX - 1)
    );
    assert_eq!(
        fetch_increment_below(&value, u64::MAX, SeqCst, SeqCst),
        None
    );
    assert_eq!(fetch_increment_below(&value, 8, SeqCst, SeqCst), None);
    assert_eq!(value.load(SeqCst), u64::MAX);
}

#[test]
fn udp_counter_issues_each_slot_once_under_contention() {
    use std::sync::atomic::{AtomicU64, Ordering::*};

    let value = AtomicU64::new(0);
    let mut slots = std::thread::scope(|scope| {
        let threads: Vec<_> = (0..4)
            .map(|_| {
                scope.spawn(|| {
                    std::iter::from_fn(|| fetch_increment_below(&value, 1024, Release, Relaxed))
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        threads
            .into_iter()
            .flat_map(|t| t.join().unwrap())
            .collect::<Vec<_>>()
    });
    slots.sort_unstable();
    assert!(slots.into_iter().eq(0..1024));
    assert_eq!(value.load(Acquire), 1024);
}

#[test]
fn mapped_listener_aliases_the_ipv4_source_pool() {
    let p = ManagedUdp::default();
    assert!(p.conflicts("[::ffff:127.0.0.1]:10000".parse().unwrap()));
    assert!(p.conflicts("[::ffff:0.0.0.0]:10000".parse().unwrap()));
}

#[test]
fn source_pool_requires_bindable_unicast_addresses() {
    for addr in ["255.255.255.255", "fe80::1"] {
        let plan = ManagedUdp {
            source_ips: vec![addr.parse().unwrap()],
            ..Default::default()
        };
        assert!(plan.validate(&Config::default()).is_err(), "{addr}");
    }
}

#[cfg(windows)]
#[test]
fn invalid_windows_geometry_is_rejected_during_policy_validation() {
    let p = ManagedUdp {
        owner_partitions: 16,
        ..Default::default()
    };
    assert!(p.validate(&Config::default()).is_err());
}

#[test]
fn validate_geometry_and_request_contract() {
    let mut p = ManagedUdp::default();
    let config = crate::config::Config::default();
    assert!(p.validate(&config).is_ok());
    assert!(p.conflicts("0.0.0.0:20000".parse().unwrap()));
    assert!(!p.conflicts("127.0.0.1:9000".parse().unwrap()));
    p.granularity = Granularity::Request;
    assert!(p.validate(&config).is_err());
    p.schema = 12;
    p.extension_bytes = 256;
    assert!(p.validate(&config).is_ok());
    p.max_sessions = usize::MAX;
    assert!(p.validate(&config).is_err());
    assert!(p.state_bytes().is_none());
}

#[test]
fn mapping_budgets_include_exact_bitmap_tails_and_only_request_images() {
    let mut p = ManagedUdp {
        source_port_last: 10064,
        max_sessions: 65,
        ..Default::default()
    };
    let fixed = 16 + 65 + 3 * 2 + if cfg!(windows) { 1025 } else { 0 };
    assert_eq!(p.state_bytes(), Some(8 * (fixed + 65 * 4)));
    p.extension_bytes = 9;
    assert_eq!(p.state_bytes(), Some(8 * (fixed + 65 * 9)));
    let before = p.state_zone("test").unwrap();
    p.extension_bytes = 10;
    let after = p.state_zone("test").unwrap();
    assert_eq!(before.bytes, after.bytes);
    assert_ne!(before, after);
    p.source_port_first = 10065;
    assert!(p.state_bytes().is_none());
}

#[test]
fn preflight_rejects_a_missing_or_incompatible_request_handler() {
    use crate::{module::Module, net::ListenerSpec};
    use std::sync::Arc;
    struct Probe(Option<u64>, usize);
    impl Handler for Probe {
        fn upstream(&mut self, _: SocketAddr, _: SocketAddr) -> Option<SocketAddr> {
            None
        }
        fn max_operations(&self) -> usize {
            self.1
        }
        fn request_schema(&self) -> Option<u64> {
            self.0
        }
    }
    impl Module for Probe {
        fn name(&self) -> &str {
            "test"
        }
        fn udp_listeners(&self, _: &Config) -> Result<Vec<ListenerSpec>, String> {
            Ok(vec![ListenerSpec {
                name: "service".into(),
                address: "127.0.0.1:9134".parse().unwrap(),
            }])
        }
        fn udp_policy(&self, _: &Config, _: &str) -> Result<UdpPolicy, String> {
            Ok(UdpPolicy::Managed(ManagedUdp {
                schema: 7,
                granularity: Granularity::Request,
                extension_bytes: 27,
                ..Default::default()
            }))
        }
        fn udp_handler(&self, _: &Config, _: &str) -> Result<Box<dyn Handler>, String> {
            Ok(Box::new(Probe(self.0, self.1)))
        }
    }
    for schema in [None, Some(6), Some(7)] {
        let mut r = Registry::new();
        r.register(Arc::new(Probe(schema, 0))).unwrap();
        assert_eq!(r.zone_plan(&Config::default()).is_ok(), schema == Some(7));
    }
    let plan = ManagedUdp::default();
    let config = Config::default();
    assert!(plan.handler(&Probe(None, 1), &config, "service").is_err());
    let plan = ManagedUdp {
        schema: 7,
        granularity: Granularity::Request,
        extension_bytes: 27,
        ..plan
    };
    for n in [0, 1, plan.max_pending, plan.max_pending + 1] {
        assert_eq!(
            plan.handler(&Probe(Some(7), n), &config, "service").is_ok(),
            n <= plan.max_pending
        );
    }
}

#[test]
fn handoff_quota_is_per_pool_and_partition_with_checked_arithmetic() {
    let config = Config::default();
    let mut plan = ManagedUdp {
        source_ips: vec!["127.0.0.1".parse().unwrap(), "::1".parse().unwrap()],
        max_sessions: 65,
        source_port_last: 10063,
        owner_partitions: 1,
        receive_queues: 1,
        lease_tail_burst_per_partition: 32,
        lease_min_per_pool: Some(32),
        max_unused_leases_per_worker: 64,
        ..Default::default()
    };
    assert!(plan.validate(&config).is_ok());
    plan.lease_min_per_pool = Some(33);
    assert!(plan.validate(&config).is_err());
    plan.lease_min_per_pool = Some(32);
    plan.max_unused_leases_per_worker = 63;
    assert!(plan.validate(&config).is_err());
    plan.lease_tail_burst_per_partition = usize::MAX;
    assert!(plan.validate(&config).is_err());
    plan.lease_tail_burst_per_partition = 0;
    plan.lease_min_per_pool = Some(usize::MAX);
    assert!(plan.validate(&config).is_err());
}

#[test]
fn automatic_candidate_floor_preserves_full_endpoint_rosters() {
    let mut plan = ManagedUdp {
        source_port_last: 10063,
        max_sessions: 64,
        ..Default::default()
    };
    assert_eq!(plan.candidate_floor(), 0);
    plan.max_sessions = 56;
    assert_eq!(plan.candidate_floor(), 1);
}

#[test]
fn listener_lease_totals_count_each_generation_separately() {
    let mut totals = LeaseTotals::default();
    let mut p = ManagedUdp {
        max_unused_leases_per_worker: 8,
        lease_tail_burst_per_partition: 2,
        lease_min_per_pool: Some(0),
        ..Default::default()
    };
    totals.include(&p, 2).unwrap();
    p.lease_min_per_pool = Some(2);
    p.lease_tail_burst_per_partition = 0;
    totals.include(&p, 2).unwrap();
    assert!(totals.include(&p, 2).is_err());
}
