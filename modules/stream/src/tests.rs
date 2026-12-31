use super::*;
use crate::config::{Backend, Balance};
use aeg_maia::net::{RemoteEndpoint, udp::ManagedUdp};
use std::{collections::HashSet, net::SocketAddr};

fn registry() -> Registry {
    let mut registry = Registry::new();
    register(&mut registry).unwrap();
    registry
}

fn validate(text: &str) -> Result<(), String> {
    let config: Config = toml::from_str(text).unwrap();
    registry().validate(&config)
}

#[test]
fn no_implicit_listeners_or_shared_regions() {
    let registry = registry();
    let config = Config::default();
    registry.validate(&config).unwrap();
    assert!(registry.listener_plan(&config).unwrap().is_empty());
    assert!(registry.udp_listener_plan(&config).unwrap().is_empty());
    assert!(registry.zone_plan(&config).unwrap().is_empty());
}

#[test]
fn example_declares_independent_tcp_and_managed_udp_on_the_same_port() {
    let registry = registry();
    let config: Config = toml::from_str(include_str!("../../../examples/stream.toml")).unwrap();
    registry.validate(&config).unwrap();
    let tcp = registry.listener_plan(&config).unwrap();
    let udp = registry.udp_listener_plan(&config).unwrap();
    assert_eq!(tcp.len(), 1);
    assert_eq!(udp.len(), 1);
    assert_eq!(tcp[0].address, udp[0].address);
    let module = &registry.modules()[0];
    let UdpPolicy::Managed(plan) = module.udp_policy(&config, "udp-proxy").unwrap() else {
        panic!("stream UDP must use Core custody");
    };
    assert_eq!(plan.source_port_last, 19999);
    assert!(module.udp_handler(&config, "unknown").is_err());
    let mut handler = module.udp_handler(&config, "udp-proxy").unwrap();
    assert_eq!(
        handler.upstream("127.0.0.1:1234".parse().unwrap(), udp[0].address),
        Some("127.0.0.1:9003".parse().unwrap())
    );
}

#[test]
fn strict_tcp_limits_endpoints_and_protocol_fields() {
    let route = "[[modules.stream.tcp]]\nname='a'\nlisten='127.0.0.1:80'\n";
    for invalid in [
        "[]",
        "['0.0.0.0:1']",
        "['127.0.0.1:0']",
        "['localhost:1']",
        "['127.0.0.1:80']",
        "['224.0.0.1:1']",
        "['127.0.0.1:1','127.0.0.1:1']",
        "[{address='127.0.0.1:1', weight=0}]",
        "[{address='127.0.0.1:1', typo=true}]",
    ] {
        assert!(
            validate(&format!("{route}backends={invalid}")).is_err(),
            "{invalid}"
        );
    }
    let base = format!("{route}backends=['[::1]:81']\n");
    validate(&base).unwrap();
    for invalid in [
        "max_connections=0",
        "buffer_bytes=0",
        "buffer_bytes=65537",
        "idle_timeout_ms=0",
        "connect_timeout_ms=86400001",
        "balance='typo'",
        "session={}",
        "lisetn='127.0.0.1:1'",
    ] {
        assert!(validate(&format!("{base}{invalid}")).is_err(), "{invalid}");
    }
    let too_many = (1..=65)
        .map(|i| format!("'127.0.0.1:{i}'"))
        .collect::<Vec<_>>()
        .join(",");
    assert!(validate(&format!("{route}backends=[{too_many}]")).is_err());
    assert!(validate(&format!("{base}{base}")).is_err());
}

#[test]
fn udp_rejects_incompatible_sessions_and_overlapping_source_pools() {
    let route = "[[modules.stream.udp]]\nname='a'\nlisten='127.0.0.1:80'\n";
    for invalid in [
        "backends=['127.0.0.1:81']\nbalance='least_conn'",
        "backends=['127.0.0.1:81']\nsession={granularity='request',extension_bytes=8,schema=1}",
        "backends=['127.0.0.1:81']\nsession={max_sessions=0}",
        "backends=['127.0.0.1:81']\nsession={idle_timeout_ms=0}",
        "backends=['127.0.0.1:81']\nsession={idle_ms=5000}",
        "backends=['[::1]:81']",
        "backends=['192.0.2.1:81']",
        "backends=['127.0.0.1:10000']",
    ] {
        assert!(validate(&format!("{route}{invalid}")).is_err(), "{invalid}");
    }
    let other =
        "[[modules.stream.udp]]\nname='b'\nlisten='127.0.0.1:82'\nbackends=['127.0.0.1:83']";
    let text = format!(
        "{route}backends=['127.0.0.1:35000']\n{other}\nsession={{source_port_first=30000,source_port_last=39999}}"
    );
    assert!(validate(&text).unwrap_err().contains("source pool of b"));
    validate(&text.replace("35000", "81")).unwrap();
}

#[test]
fn new_backends_keep_the_same_managed_layout_and_use_smooth_weights() {
    let route = |backends: &str| -> Config {
        toml::from_str(&format!(
            "[[modules.stream.udp]]\nname='u'\nlisten='[::]:80'\nbackends=[{backends}]\nsession={{source_ips=['::1']}}"
        )).unwrap()
    };
    let old = route("'[::1]:81'");
    let new = route("{address='[::1]:82',weight=2}, '[::1]:83'");
    let module = Stream::default();
    let plan = |config: &Config| -> ManagedUdp {
        let UdpPolicy::Managed(plan) = module.udp_policy(config, "u").unwrap() else {
            unreachable!()
        };
        plan
    };
    assert!(plan(&old).compatible(&plan(&new)));
    let mut handler = module.udp_handler(&new, "u").unwrap();
    let local: SocketAddr = "[::1]:80".parse().unwrap();
    for (i, port) in [82, 83, 82, 82, 83, 82].into_iter().enumerate() {
        let client = SocketAddr::new(local.ip(), 1000 + i as u16);
        assert_eq!(handler.upstream(client, local).unwrap().port(), port);
    }
}

fn pool(weights: &[u16]) -> Pool {
    let backends = weights
        .iter()
        .enumerate()
        .map(|(i, &weight)| Backend {
            endpoint: RemoteEndpoint::new(([127, 0, 0, 1], i as u16 + 1).into()).unwrap(),
            weight,
        })
        .collect();
    Pool::new(backends, Balance::LeastConn)
}

#[test]
fn least_conn_counts_reservations_by_weight_and_releases_the_failed_attempt() {
    let mut group = pool(&[2, 1]);
    let mut first = group.select();
    let second = group.select();
    assert_eq!(first.endpoint().address().port(), 1);
    assert_eq!(second.endpoint().address().port(), 2);
    // One each. The first node has twice the capacity.
    assert_eq!(group.select().endpoint().address().port(), 1);
    assert!(first.retry(&mut group));
    assert_eq!(first.endpoint(), second.endpoint());
    assert!(!first.retry(&mut group));
    let a = group.select();
    let b = group.select();
    drop((first, second));
    let c = group.select();
    assert_eq!(a.endpoint(), b.endpoint());
    assert_ne!(a.endpoint(), c.endpoint());
}

#[test]
fn retries_cover_every_backend_once_including_bit_63() {
    let mut group = pool(&[u16::MAX; 64]);
    let mut seen = HashSet::new();
    let mut pick = group.select();
    loop {
        assert!(seen.insert(pick.endpoint()));
        if !pick.retry(&mut group) {
            break;
        }
    }
    assert_eq!(seen.len(), 64);
}
