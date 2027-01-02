use super::*;

fn groups(body: &str) -> Pools {
    let value: toml::Value = format!("[[tcp]]\nname='a'\nlisten='127.0.0.1:80'\n{body}")
        .parse()
        .unwrap();
    let settings = Settings::parse(Some(&value)).unwrap();
    Builder::new(Shared::fixture(), &settings)
        .tcp(&settings.tcp[0], None)
        .unwrap()
}

fn port(pools: &Pools, ip: IpAddr, sni: Option<&str>) -> u16 {
    pools
        .try_select(ip, sni)
        .unwrap()
        .unwrap()
        .endpoint()
        .address()
        .port()
}

#[test]
fn weighted_rendezvous_only_remaps_keys_owned_by_changed_nodes() {
    let pool = |members: &str| groups(&format!("balance='consistent_hash'\nbackends=[{members}]"));
    let orig = pool("'127.0.0.1:1', {address='127.0.0.1:2',weight=2}");
    let new = pool("'127.0.0.1:3', {address='127.0.0.1:2',weight=2}, '127.0.0.1:1'");
    let mut histogram = [0usize; 4];
    for i in 1..=1024 {
        let ip = IpAddr::V6(Ipv6Addr::from(i as u128));
        let before = port(&orig, ip, None);
        let after = port(&new, ip, None);
        histogram[after as usize] += 1;
        assert!(after == before || after == 3);
    }
    assert!(histogram[1] > 160 && histogram[3] > 160);
    assert!(histogram[2] > 410 && histogram[2] < 610);
}

#[test]
fn both_hash_modes_skip_ejected_peers_and_retry_each_at_most_once() {
    for mode in ["ip_hash", "consistent_hash"] {
        let pools = groups(&format!(
            "balance='{mode}'\nbackends=['127.0.0.1:1','127.0.0.1:2']"
        ));
        let ip = [192, 0, 2, 1].into();
        let mut primary = pools.try_select(ip, None).unwrap().unwrap();
        let first = primary.endpoint();
        assert_eq!(
            port(&pools, "::ffff:192.0.2.1".parse().unwrap(), None),
            first.address().port()
        );
        primary.failure();
        assert!(primary.try_retry().unwrap());
        assert_ne!(primary.endpoint(), first);
        assert_eq!(port(&pools, ip, None), primary.endpoint().address().port());
        assert!(!primary.try_retry().unwrap());
        primary.failure();
        assert!(pools.try_select(ip, None).unwrap().is_none());
    }
}

#[test]
fn sni_exact_precedes_single_label_wildcard_and_groups_keep_independent_health() {
    let pools = groups(
        r#"
        backends = ["127.0.0.1:1"]
        sni_routes = { "*.Example.Org" = ["127.0.0.1:2"], "A.example.org" = ["127.0.0.1:3"], "B.example.org" = ["127.0.0.1:3"] }
    "#,
    );
    let ip = [127, 0, 0, 1].into();
    assert_eq!(port(&pools, ip, Some("a.EXAMPLE.ORG")), 3);
    assert_eq!(port(&pools, ip, Some("c.example.org")), 2);
    for name in [None, Some("example.org"), Some("a.b.example.org")] {
        assert_eq!(port(&pools, ip, name), 1);
    }
    pools
        .try_select(ip, Some("a.example.org"))
        .unwrap()
        .unwrap()
        .failure();
    assert!(
        pools
            .try_select(ip, Some("a.example.org"))
            .unwrap()
            .is_none()
    );
    assert_eq!(port(&pools, ip, Some("b.example.org")), 3);
}

#[test]
fn resolved_peers_repeat_local_listener_source_pool_and_family_checks() {
    let settings = Settings::parse(Some(
        &r#"
        [[tcp]]
        name='a'
        listen='0.0.0.0:80'
        backends=['localhost:80']
        [[udp]]
        name='b'
        listen='192.0.2.1:53'
        backends=['localhost:8080']
    "#
        .parse()
        .unwrap(),
    ))
    .unwrap();
    let net = Network::new(&settings);
    let families = Families::new(&settings.udp[0].session.source_ips);
    let tcp = |addr: &str| net.allows(addr.parse().unwrap(), None);
    let udp = |addr: &str| net.allows(addr.parse().unwrap(), Some(&families));
    assert!(!tcp("127.0.0.1:80"));
    assert!(!tcp("192.0.2.1:80"));
    assert!(tcp("192.0.2.2:80"));
    assert!(tcp("192.0.2.1:53"));
    assert!(!tcp("[::ffff:127.0.0.1]:90"));
    assert!(!udp("127.0.0.1:10000"));
    assert!(!udp("192.0.2.2:8080"));
    assert!(!udp("[::1]:8080"));
    assert!(udp("127.0.0.1:8080"));
}

#[test]
fn connect_budget_counts_only_candidates_still_in_rotation() {
    let pools = groups("backends=['127.0.0.1:1','127.0.0.1:2','127.0.0.1:3']");
    let ip = [192, 0, 2, 1].into();
    let pick = || pools.try_select(ip, None).unwrap().unwrap();
    let first = pick();
    assert_eq!(first.alternatives(), 2);
    first.failure();
    let mut second = pick();
    assert_eq!(second.alternatives(), 1);
    second.failure();
    assert!(second.try_retry().unwrap());
    assert_eq!(second.alternatives(), 0);
    assert_eq!(pick().alternatives(), 0);
}

#[test]
fn resolver_queue_pressure_fails_over_without_ejecting_a_healthy_name() {
    let pools = groups("backends=['localhost:81','127.0.0.1:82']");
    let pick = || {
        pools
            .try_select([192, 0, 2, 1].into(), None)
            .unwrap()
            .unwrap()
    };
    let mut first = pick();
    assert_eq!(first.host(), Some("localhost"));
    let error = first
        .resolved(Err(io::ErrorKind::WouldBlock.into()))
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::HostUnreachable);
    first.failure();
    assert!(first.try_retry().unwrap());
    assert_eq!(first.endpoint().address().port(), 82);
    let mut next = pick();
    if next.host().is_none() {
        next = pick();
    }
    assert_eq!(next.host(), Some("localhost"));
    next.resolved(Err(io::ErrorKind::NotFound.into()))
        .unwrap_err();
    next.failure();
    assert_eq!(pick().alternatives(), 0);
}
