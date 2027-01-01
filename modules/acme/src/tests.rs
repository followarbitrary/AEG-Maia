use super::*;
use std::fs;

fn section(dir: &Path) -> toml::Value {
    toml::toml!(
        directory = "https://ca.test/directory"
        state_dir = (dir.to_str().unwrap())
        email = "ops@example.org"
        accept_terms = true
        [[certificates]]
        name = "site"
        domains = ["WWW.example.org", "example.org"]
    )
    .into()
}

#[test]
fn preflight_is_offline_and_strict() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path().join("private");
    let mut raw = section(&dir);
    assert!(config::expand(&mut raw).unwrap().is_empty());
    let cfg = Settings::parse(&raw).unwrap();
    assert_eq!(
        cfg.certificates[0].domains,
        ["example.org", "www.example.org"]
    );
    assert_eq!(
        cfg.identities()[0].server_names,
        cfg.certificates[0].domains
    );
    assert_eq!(cfg.identities()[0].name, "site");
    assert!(!dir.exists());
    for (key, value) in [
        ("directory", "http://ca.test/directory".into()),
        ("email", "not-an-email".into()),
        ("state_dir", "".into()),
        ("accept_terms", false.into()),
        ("certificate_slots", 0.into()),
        ("certificate_slots", 129.into()),
        ("debug", true.into()),
        ("certificates", toml::Value::Array(vec![])),
    ] {
        let mut bad = raw.clone();
        bad.as_table_mut().unwrap().insert(key.into(), value);
        assert!(config::expand(&mut bad).is_err(), "{key}");
    }
    for domain in [
        "example.org",
        "*.example.org",
        "127.0.0.1",
        "../bad",
        "example.org:80",
        "",
    ] {
        let mut bad = raw.clone();
        bad["certificates"][0]["domains"][0] = domain.into();
        assert!(config::expand(&mut bad).is_err(), "{domain:?}");
    }
    let mut bad = raw.clone();
    bad["certificates"][0]
        .as_table_mut()
        .unwrap()
        .insert("version".into(), "1".repeat(64).into());
    assert!(config::expand(&mut bad).is_err());
    let duplicate = raw["certificates"][0].clone();
    raw["certificates"].as_array_mut().unwrap().push(duplicate);
    assert!(config::expand(&mut raw).is_err());
    assert!(!dir.exists());
}

#[test]
fn storage_is_exclusive_and_scoped_by_directory_and_names() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("private");
    let lock = store::acquire(&path).unwrap().unwrap();
    assert!(store::acquire(&path).unwrap().is_none());
    drop(lock);
    let _next = store::acquire(&path).unwrap().unwrap();
    let mut cfg = Settings::parse(&section(&path)).unwrap();
    let account = store::account(&cfg);
    let order = store::record(&cfg, &cfg.certificates[0]);
    cfg.certificates[0].domains.pop();
    assert_ne!(store::record(&cfg, &cfg.certificates[0]), order);
    assert_eq!(store::account(&cfg), account);
    cfg.directory.push_str("-production");
    assert_ne!(store::account(&cfg), account);
    let pointer = store::record(&cfg, &cfg.certificates[0]).with_extension("current");
    for invalid in [
        "../evil".to_owned(),
        "a".repeat(65),
        "0".repeat(63),
        "X".repeat(64),
    ] {
        store::atomic(&pointer, invalid.as_bytes()).unwrap();
        assert!(store::current(&cfg, &cfg.certificates[0], &mut vec![]).is_err());
    }
}

#[cfg(unix)]
#[test]
fn insecure_or_linked_state_fails_preflight() {
    use std::os::unix::fs::{PermissionsExt, symlink};
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("state");
    fs::create_dir(&path).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).unwrap();
    assert!(config::expand(&mut section(&path)).is_err());
    assert!(store::acquire(&path).is_err());
    fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
    let link = temp.path().join("link");
    symlink(&path, &link).unwrap();
    assert!(config::expand(&mut section(&link)).is_err());
}

#[test]
fn only_valid_complete_pairs_replace_the_current_version() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path().join("private");
    let _lock = store::acquire(&dir).unwrap().unwrap();
    let mut raw = section(&dir);
    let cfg = Settings::parse(&raw).unwrap();
    let cert = &cfg.certificates[0];
    let make = || rcgen::generate_simple_self_signed(cert.domains.clone()).unwrap();
    let a = make();
    let publish = |chain: &str, key: &str, at: i64| store::publish(&cfg, cert, chain, key, at);
    let version = || store::current(&cfg, cert, &mut vec![]).unwrap().unwrap();
    publish(&a.cert.pem(), &a.signing_key.serialize_pem(), now()).unwrap();
    let first = version();
    assert_eq!(config::expand(&mut raw).unwrap().len(), 3);
    let (chain, key) = store::paths(&cfg, &first);
    let b = make();
    let wrong = rcgen::generate_simple_self_signed(vec!["other.org".into()]).unwrap();
    let next_key = b.signing_key.serialize_pem();
    assert!(publish(&b.cert.pem(), "bad key", now()).is_err());
    assert!(publish(&b.cert.pem(), &a.signing_key.serialize_pem(), now()).is_err());
    assert!(publish(&wrong.cert.pem(), &wrong.signing_key.serialize_pem(), now()).is_err());
    assert!(
        publish(
            &format!("{}{}", b.cert.pem(), wrong.cert.pem()),
            &next_key,
            now()
        )
        .is_err()
    );
    assert!(publish(&b.cert.pem(), &next_key, 0).is_err());
    assert!(publish(&b.cert.pem(), &next_key, i64::MAX).is_err());
    assert!(publish("bad pem", &next_key, now()).is_err());
    assert_eq!(version(), first);
    publish(&b.cert.pem(), &next_key, now()).unwrap();
    assert_ne!(version(), first);
    // Readers opening the previous version can finish without mixing keys.
    assert_eq!(fs::read_to_string(chain).unwrap(), a.cert.pem());
    assert_eq!(
        fs::read_to_string(key).unwrap(),
        a.signing_key.serialize_pem()
    );
    assert!(!raw.to_string().contains("PRIVATE KEY"));
    fs::write(store::paths(&cfg, &version()).0, b"broken").unwrap();
    assert!(config::expand(&mut section(&dir)).is_err());
}

#[test]
fn renewal_scales_with_actual_lifetime() {
    let renew = |days: i64| {
        store::Lifetime {
            start: 11,
            end: 11 + days * 86400,
        }
        .renew_at()
    };
    assert_eq!(renew(90), 11 + 60 * 86400);
    assert_eq!(renew(45), 11 + 30 * 86400);
    assert_eq!(renew(6), 11 + 3 * 86400);
}

#[cfg(any(target_os = "linux", windows))]
#[test]
fn challenge_lifetime_and_generation_are_independent() {
    let mut registry = Registry::new();
    register(&mut registry).unwrap();
    let mut config = Config::default();
    config
        .modules
        .insert("acme".into(), section(Path::new("state")));
    let plan = registry.zone_plan(&config).unwrap();
    let shared = Arc::new(SharedMemory::create_with_zones(1024 * 1024, &plan).unwrap());
    let module = &registry.modules()[0];
    let control = shared.region("acme::control").unwrap();
    module.on_generation_committed(1, &shared);
    assert_eq!(control.atomic(0, 0).unwrap().load(Ordering::Acquire), 1);

    let token = "x".repeat(256);
    let auth = format!("{token}.{}", "t".repeat(43));
    let mut proofs = challenge::Proofs::new(&shared).unwrap();
    assert!(proofs.publish("example.org", "invalid").is_err());
    for i in 0..config::MAX_DOMAINS {
        proofs.publish(&format!("{i}.example.org"), &auth).unwrap();
    }
    let get = || challenge::resolve(&shared, "99.example.org", &token).unwrap();
    assert_eq!(get(), Some(auth.clone()));
    assert_eq!(
        challenge::resolve(&shared, "99.EXAMPLE.ORG", &token).unwrap(),
        Some(auth.clone())
    );
    assert_eq!(
        challenge::resolve(&shared, "other.example.org", &token).unwrap(),
        None
    );
    assert_eq!(
        challenge::resolve(&shared, "99.example.org", &token.to_uppercase()).unwrap(),
        None
    );
    std::thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| {
                for _ in 0..100 {
                    assert_eq!(get().as_deref(), Some(auth.as_str()));
                }
            });
        }
    });
    shared
        .region("acme::http_01")
        .unwrap()
        .atomic(0, 8)
        .unwrap()
        .store(1, Ordering::Release);
    assert_eq!(get(), None);

    drop(proofs);
    assert_eq!(get(), None);

    module.on_generation_committed(2, &shared);
    assert_eq!(control.atomic(0, 0).unwrap().load(Ordering::Acquire), 2);
}

#[test]
fn expired_intermediate_triggers_reissue_even_with_a_valid_leaf() {
    use rcgen::{BasicConstraints, CertificateParams, CertifiedIssuer, IsCa, KeyPair};
    use time::{Duration, OffsetDateTime};
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path().join("private");
    let _lock = store::acquire(&dir).unwrap().unwrap();
    let cfg = Settings::parse(&section(&dir)).unwrap();
    let cert = &cfg.certificates[0];
    let mut ca = CertificateParams::default();
    ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca.not_after = OffsetDateTime::now_utc() - Duration::days(1);
    let deadline = ca.not_after.unix_timestamp();
    let ca = CertifiedIssuer::self_signed(ca, KeyPair::generate().unwrap()).unwrap();
    let key = KeyPair::generate().unwrap();
    let leaf = CertificateParams::new(cert.domains.clone())
        .unwrap()
        .signed_by(&key, &ca)
        .unwrap();
    let pem = format!("{}{}", leaf.pem(), ca.pem());
    let id = store::hash(pem.as_bytes());
    let (chain, _) = store::paths(&cfg, &id);
    store::atomic(&chain, pem.as_bytes()).unwrap();
    let pair = store::restore(&cfg, cert, &id).unwrap();
    assert_eq!(pair.life.end, deadline);
    assert!(pair.key.is_empty());
    assert!(store::publish(&cfg, cert, &pem, &key.serialize_pem(), now()).is_err());
}
