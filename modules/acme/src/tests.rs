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
    assert_eq!(registry.modules().len(), 1);
    assert_eq!(registry.modules()[0].name(), "acme");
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
    let mut proofs = challenge::Proofs::new(&shared, 1).unwrap();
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

#[cfg(any(target_os = "linux", windows))]
fn mapped_state() -> Arc<SharedMemory> {
    let mut registry = Registry::new();
    register(&mut registry).unwrap();
    let mut config = Config::default();
    config
        .modules
        .insert("acme".into(), section(Path::new("private")));
    let plan = registry.zone_plan(&config).unwrap();
    Arc::new(SharedMemory::create_with_zones(1024 * 1024, &plan).unwrap())
}

#[cfg(target_os = "linux")]
#[test]
fn replacing_the_lock_file_cannot_create_a_second_writer() {
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("private");
    let shared = mapped_state();
    let acquire = || store::acquire_issuer(&shared, &state);
    let first = acquire().unwrap().unwrap();
    fs::remove_file(state.join("issuer.lock")).unwrap();
    assert!(
        acquire().unwrap().is_none(),
        "second writer can corrupt shared slots"
    );
    drop(first);
    assert!(acquire().unwrap().is_some());
}

#[cfg(any(target_os = "linux", windows))]
#[test]
fn committed_generation_invalidates_a_previous_owners_live_challenge() {
    let shared = mapped_state();
    let module = Acme::default();
    module.on_generation_committed(1, &shared);
    let token = "z".repeat(30);
    let auth = format!("{token}.{}", "a".repeat(43));
    let mut previous = challenge::Proofs::new(&shared, 1).unwrap();
    previous.publish("example.org", &auth).unwrap();
    let resolve = || http_01(&shared, "example.org", &token).unwrap();
    assert_eq!(resolve().as_deref(), Some(auth.as_str()));
    module.on_generation_committed(2, &shared);
    assert_eq!(
        resolve(),
        None,
        "previous generation still answers challenges"
    );
    assert!(previous.publish("example.org", &auth).is_err());
}

#[cfg(unix)]
#[test]
fn state_inputs_must_not_follow_symbolic_links() {
    use std::os::unix::fs::symlink;
    let dir = tempfile::tempdir().unwrap();
    let target = dir.path().join("other");
    fs::write(&target, b"do not read").unwrap();
    let alias = dir.path().join("account.json");
    symlink(&target, &alias).unwrap();
    assert!(store::read(&alias, 128).is_err());
}

#[test]
fn interrupted_publication_can_be_replayed_without_overwriting_a_key() {
    let dir = tempfile::tempdir().unwrap();
    let state = dir.path().join("private");
    let _lock = store::acquire(&state).unwrap().unwrap();
    let cfg = Settings::parse(&section(&state)).unwrap();
    let cert = &cfg.certificates[0];
    let pair = rcgen::generate_simple_self_signed(cert.domains.clone()).unwrap();
    let pem = pair.cert.pem();
    let id = store::hash(pem.as_bytes());
    let (chain, key) = store::paths(&cfg, &id);
    store::atomic(&chain, pem.as_bytes()).unwrap();
    let private = pair.signing_key.serialize_pem();
    store::publish(&cfg, cert, &pem, &private, now()).unwrap();
    assert_eq!(store::current(&cfg, cert, &mut vec![]).unwrap(), Some(id));
    assert_eq!(fs::read_to_string(&key).unwrap(), private);
    store::publish(&cfg, cert, &pem, &private, now()).unwrap();
    store::atomic(&key, b"other data").unwrap();
    assert!(store::publish(&cfg, cert, &pem, &private, now()).is_err());
    assert_eq!(fs::read(&key).unwrap(), b"other data");
}

#[cfg(any(target_os = "linux", windows))]
#[test]
fn recycling_proofs_never_pairs_a_token_with_another_orders_thumbprint() {
    let shared = mapped_state();
    Acme::default().on_generation_committed(1, &shared);
    let auths = ["a", "b"].map(|ch| format!("{}.{}", ch.repeat(32), ch.repeat(43)));
    let start = std::sync::Barrier::new(5);
    std::thread::scope(|scope| {
        for _ in 0..4 {
            scope.spawn(|| {
                start.wait();
                for auth in auths.iter().cycle().take(4096) {
                    if let Some(actual) = http_01(&shared, "example.org", &auth[..32]).unwrap() {
                        assert_eq!(actual, *auth);
                    }
                }
            });
        }
        start.wait();
        for auth in auths.iter().cycle().take(2048) {
            let mut active = challenge::Proofs::new(&shared, 1).unwrap();
            active.publish("example.org", auth).unwrap();
            assert_eq!(
                http_01(&shared, "example.org", &auth[..32])
                    .unwrap()
                    .as_ref(),
                Some(auth)
            );
        }
    });
}

#[test]
fn no_activation_if_key_usage_forbids_the_required_signature() {
    use rcgen::{
        BasicConstraints, CertificateParams, CertifiedIssuer, IsCa, KeyPair, KeyUsagePurpose,
    };
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("state");
    let _lock = store::acquire(&dir).unwrap().unwrap();
    let cfg = Settings::parse(&section(&dir)).unwrap();
    let cert = &cfg.certificates[0];
    for bad_leaf in [true, false] {
        let mut issuer = CertificateParams::default();
        issuer.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let mut leaf = CertificateParams::new(cert.domains.clone()).unwrap();
        if bad_leaf {
            leaf.key_usages = vec![KeyUsagePurpose::KeyEncipherment];
        } else {
            issuer.key_usages = vec![KeyUsagePurpose::DigitalSignature];
        }
        let issuer = CertifiedIssuer::self_signed(issuer, KeyPair::generate().unwrap()).unwrap();
        let key = KeyPair::generate().unwrap();
        let leaf = leaf.signed_by(&key, &issuer).unwrap();
        let chain = format!("{}{}", leaf.pem(), issuer.pem());
        assert!(store::publish(&cfg, cert, &chain, &key.serialize_pem(), now()).is_err());
        assert!(
            store::current(&cfg, cert, &mut Vec::new())
                .unwrap()
                .is_none()
        );
    }
}

#[test]
fn misplaced_account_is_rejected_during_offline_preflight() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("state");
    let _lock = store::acquire(&dir).unwrap().unwrap();
    let cfg = Settings::parse(&section(&dir)).unwrap();
    let data = br#"{"directory":"https://other.test/dir","id":"https://other.test/account/1","key_pkcs8":"YWJj"}"#;
    store::atomic(&store::account(&cfg), data).unwrap();
    assert!(config::expand(&mut section(&dir)).is_err());
}
