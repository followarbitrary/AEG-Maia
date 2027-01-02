use super::*;
use crate::config::Balance;
use aeg_maia::net::udp::ManagedUdp;
use std::{collections::HashSet, net::SocketAddr};

fn registry() -> Registry {
    let mut registry = Registry::new();
    register(&mut registry).unwrap();
    registry
}

fn udp_handler(config: &Config, name: &str) -> Box<dyn Handler> {
    let stream = Stream::default();
    let mut handler = stream.udp_handler(config, name).unwrap();
    // Core creates the handler before worker startup binds the shared pools.
    assert_eq!(
        handler.upstream(
            "127.0.0.1:1234".parse().unwrap(),
            "127.0.0.1:9000".parse().unwrap()
        ),
        None
    );
    let settings = Settings::load(config).unwrap();
    let builder = Builder::new(Shared::fixture(), &settings);
    for route in settings.udp {
        let pool = builder.udp(&route).unwrap();
        stream.udp.lock().unwrap().insert(route.name, pool);
    }
    handler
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
    let mut handler = udp_handler(&config, "udp-proxy");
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
        "['bad host:1']",
        "['localhost:0']",
        "['localhost:+1']",
        "['localhost:65536']",
        "['localhost:1','LocalHost:1']",
        "['https://example.org:80']",
        "['127.0.0.999:1234']",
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
    for port in ["30000", "35000", "39999"] {
        assert!(
            validate(&text.replace("35000", port))
                .unwrap_err()
                .contains("source pool of b")
        );
    }
    validate(&text.replace("35000", "40000")).unwrap();
    validate(&text.replace("127.0.0.1:35000", "127.0.0.2:35000")).unwrap();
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
    let mut handler = udp_handler(&new, "u");
    let local: SocketAddr = "[::1]:80".parse().unwrap();
    for (i, port) in [82, 83, 82, 82, 83, 82].into_iter().enumerate() {
        let client = SocketAddr::new(local.ip(), 1000 + i as u16);
        assert_eq!(handler.upstream(client, local).unwrap().port(), port);
    }
}

fn pool(weights: &[u16]) -> crate::balance::Pools {
    let entries = weights
        .iter()
        .enumerate()
        .map(|(i, weight)| format!("{{address='127.0.0.1:{}',weight={weight}}}", i + 1))
        .collect::<Vec<_>>()
        .join(",");
    let mut route: crate::config::TcpRoute = toml::from_str(&format!(
        "name='test'\nlisten='127.0.0.1:8080'\nbackends=[{entries}]"
    ))
    .unwrap();
    route.balance = Balance::LeastConn;
    Builder::new(Shared::fixture(), &Settings::default())
        .tcp(&route, None)
        .unwrap()
}

#[test]
fn least_conn_counts_reservations_by_weight_and_releases_the_failed_attempt() {
    let group = pool(&[2, 1]);
    let pick = || {
        group
            .try_select([127, 0, 0, 1].into(), None)
            .unwrap()
            .unwrap()
    };
    let mut first = pick();
    let second = pick();
    assert_eq!(first.endpoint().address().port(), 1);
    assert_eq!(second.endpoint().address().port(), 2);
    // One each. The first node has twice the capacity.
    assert_eq!(pick().endpoint().address().port(), 1);
    assert!(first.try_retry().unwrap());
    assert_eq!(first.endpoint(), second.endpoint());
    assert!(!first.try_retry().unwrap());
    let a = pick();
    let b = pick();
    drop((first, second));
    let c = pick();
    assert_eq!(a.endpoint(), b.endpoint());
    assert_ne!(a.endpoint(), c.endpoint());
}

#[test]
fn retries_cover_every_backend_once_including_bit_63() {
    let group = pool(&[u16::MAX; 64]);
    let mut seen = HashSet::new();
    let mut pick = group
        .try_select([127, 0, 0, 1].into(), None)
        .unwrap()
        .unwrap();
    loop {
        assert!(seen.insert(pick.endpoint()));
        if !pick.try_retry().unwrap() {
            break;
        }
    }
    assert_eq!(seen.len(), 64);
}

#[test]
fn reject_forwarding_cycles_but_allow_chains_and_independent_transports() {
    let tcp = r#"
        [[modules.stream.tcp]]
        name = "a"
        listen = "127.0.0.1:71"
        backends = ["127.0.0.1:79", "127.0.0.1:72"]
        [[modules.stream.tcp]]
        name = "b"
        listen = "0.0.0.0:72"
        backends = ["[::1]:73"]
        [[modules.stream.tcp]]
        name = "c"
        listen = "[::]:73"
        backends = ["127.0.0.1:71"]
    "#;
    assert!(validate(tcp).unwrap_err().contains("cycle"));
    let chain = tcp.replace(
        "backends = [\"127.0.0.1:71\"]",
        "backends = [\"127.0.0.1:74\"]",
    );
    validate(&chain).unwrap();
    let udp = r#"
        [[modules.stream.udp]]
        name = "a"
        listen = "127.0.0.1:74"
        backends = ["127.0.0.1:71"]
        [[modules.stream.udp]]
        name = "b"
        listen = "127.0.0.1:71"
        backends = ["127.0.0.1:74"]
        session = { source_port_first = 30000, source_port_last = 39999 }
    "#;
    assert!(validate(udp).unwrap_err().contains("cycle"));
    let (udp_first, _) = udp.rsplit_once("[[modules.stream.udp]]").unwrap();
    validate(&format!("{chain}{udp_first}")).unwrap();
}

#[test]
fn wildcard_recognizes_explicit_local_addresses_but_allows_same_port_remote() {
    let tcp = r#"
        [[modules.stream.tcp]]
        name = "a"
        listen = "0.0.0.0:71"
        backends = ["192.0.2.1:71"]
    "#;
    validate(tcp).unwrap();
    for local in [
        "[[modules.stream.tcp]]\nname='b'\nlisten='192.0.2.1:72'\nbackends=['192.0.2.2:73']",
        "[[modules.stream.udp]]\nname='b'\nlisten='127.0.0.1:72'\nbackends=['192.0.2.2:73']\nsession={source_ips=['192.0.2.1']}",
    ] {
        assert!(validate(&format!("{tcp}{local}")).is_err(), "{local}");
    }
}

#[test]
fn reject_ambiguous_ips_and_scope_on_listeners_and_backends() {
    for address in [
        "[::1%7]:71",
        "[fe80::1]:71",
        "[::ffff:127.0.0.1]:71",
        "255.255.255.255:71",
        "[ff02::1]:71",
    ] {
        let listen = format!(
            "[[modules.stream.udp]]\nname='a'\nlisten='{address}'\nbackends=['127.0.0.1:72']"
        );
        assert!(validate(&listen).is_err(), "{address}");
        let backend = format!(
            "[[modules.stream.tcp]]\nname='a'\nlisten='127.0.0.1:72'\nbackends=['{address}']"
        );
        assert!(validate(&backend).is_err(), "{address}");
    }
    validate(
        "[[modules.stream.tcp]]\nname='a'\nlisten='[fe80::1%2]:71'\nbackends=['[fe80::1%3]:71']",
    )
    .unwrap();
}

#[test]
fn tcp_total_connect_budget_is_configurable_and_bounded() {
    let route =
        "[[modules.stream.tcp]]\nname='a'\nlisten='127.0.0.1:80'\nbackends=['127.0.0.1:81']\n";
    validate(&format!("{route}connect_budget_ms=2000")).unwrap();
    for invalid in [0, 86_400_001] {
        assert!(validate(&format!("{route}connect_budget_ms={invalid}")).is_err());
    }
}

#[test]
fn wildcard_udp_never_forwards_to_the_actual_destination() {
    let config: Config = toml::from_str(
        r#"
        [[modules.stream.udp]]
        name = "u"
        listen = "0.0.0.0:9000"
        backends = ["192.0.2.1:9000"]
        session = { source_ips = ["192.0.2.2"] }
    "#,
    )
    .unwrap();
    let mut handler = udp_handler(&config, "u");
    let client = "192.0.2.3:50000".parse().unwrap();
    let backend = "192.0.2.1:9000".parse().unwrap();
    assert_eq!(handler.upstream(client, backend), None);
    assert_eq!(
        handler.upstream(client, "192.0.2.2:9000".parse().unwrap()),
        Some(backend)
    );
}

#[test]
fn default_connect_budget_tracks_the_attempt_timeout_up_to_one_day() {
    for (timeout, expected) in [(5_000, 10_000), (1, 2), (86_400_000, 86_400_000)] {
        let route: crate::config::TcpRoute = toml::from_str(&format!(
            "name='a'\nlisten='127.0.0.1:80'\nbackends=['127.0.0.1:81']\nconnect_timeout_ms={timeout}"
        )).unwrap();
        assert_eq!(route.options().connect_budget_ms, expected);
    }
}

#[test]
fn validate_new_settings_without_resolving_names_or_loading_certificates() {
    let base =
        "name='a'\nlisten='127.0.0.1:80'\nbackends=[{address='backend.invalid.:81',weight=3}]\n";
    let tcp = format!("[[modules.stream.tcp]]\n{base}");
    let udp = format!("[[modules.stream.udp]]\n{base}");
    for route in [&tcp, &udp] {
        for mode in ["ip_hash", "consistent_hash"] {
            validate(&format!(
                "{route}balance='{mode}'\nupload_rate=1000\ndownload_rate=99"
            ))
            .unwrap();
        }
        for option in [
            "health={typo=1}",
            "health={fail_timeout_ms=0}",
            "health={timeout_ms=0}",
            "health={interval_ms=86400001}",
            "health={rise=0}",
            "health={fall=0}",
            "upload_rate=-1",
            "download_rate=-1",
        ] {
            assert!(
                validate(&format!("{route}{option}")).is_err(),
                "{route}{option}"
            );
        }
    }
    for invalid in [
        "health={interval_ms=1000}",
        "health={send='hello',expect='hello'}",
        "health={interval_ms=500,send='ping'}",
        "sni_routes={}",
        "proxy_protocol=true",
        "max_connections_per_ip=2",
        "upstream_tls={}",
    ] {
        assert!(validate(&format!("{udp}{invalid}")).is_err(), "{invalid}");
    }
    for invalid in [
        "health={send='ping'}",
        "sni_routes={'*.test'=['localhost:81']}",
        "sni_routes={'a.test'=['127.0.0.1:80']}",
        "sni_routes={'a.test'=[]}",
        "sni_routes={'a.test'=['localhost:81'],'A.TEST'=['localhost:82']}",
        "sni_routes={'127.0.0.1'=['localhost:81']}",
    ] {
        assert!(validate(&format!("{tcp}{invalid}")).is_err(), "{invalid}");
    }
    let cycle = format!(
        "{tcp}sni_routes={{'a.test'=['127.0.0.1:82']}}\n[[modules.stream.tcp]]\nname='b'\nlisten='127.0.0.1:82'\nbackends=['127.0.0.1:80']"
    );
    assert!(validate(&cycle).unwrap_err().contains("cycle"));
}

#[test]
fn udp_peer_errors_eject_only_new_flows_and_replies_reset_failure_counts() {
    let config: Config = toml::from_str(
        r#"
        [[modules.stream.udp]]
        name='u'
        listen='127.0.0.1:80'
        backends=['127.0.0.1:81']
        health={max_fails=2}
        upload_rate=1
    "#,
    )
    .unwrap();
    let mut handler = udp_handler(&config, "u");
    let client = "127.0.0.1:5000".parse().unwrap();
    let local = "127.0.0.1:80".parse().unwrap();
    let flow = aeg_maia::net::udp::Flow {
        id: 1,
        generation: 1,
        client,
        local,
        backend: handler.upstream(client, local).unwrap(),
        source: "127.0.0.1:10000".parse().unwrap(),
        partition: 0,
    };
    handler.on_backend_error(&flow);
    assert_eq!(handler.on_upstream(&flow, &mut [], &mut [1], 1), Some(1));
    handler.on_backend_error(&flow);
    assert_eq!(handler.upstream(client, local), Some(flow.backend));
    handler.on_backend_error(&flow);
    assert!(handler.upstream(client, local).is_none());
    assert_eq!(
        handler.on_client(&flow, &mut [], &mut [1; 64], 64),
        Some(64)
    );
    assert_eq!(handler.on_client(&flow, &mut [], &mut [1; 64], 64), None);
    handler.on_remove(flow.id);
    assert_eq!(
        handler.on_client(&flow, &mut [], &mut [1; 64], 64),
        Some(64)
    );
}
