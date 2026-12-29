//! HTTP configuration as seen by the master and workers after core expands TOML.

use crate::HttpConfig;
use aeg_maia::module::Registry;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

struct Directory(PathBuf);
impl Directory {
    fn new() -> Self {
        static SERIAL: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "maia-sites-{}-{}",
            std::process::id(),
            SERIAL.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }
}
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn registry() -> Registry {
    let mut registry = Registry::new();
    crate::register(&mut registry).unwrap();
    registry
}

#[test]
fn check_freezes_nested_http_sites_and_routes_in_declaration_order() {
    let temp = Directory::new();
    let main = temp.0.join("main.toml");
    let sites = temp.0.join("sites");
    fs::create_dir(&sites).unwrap();
    fs::write(&main, "[modules.http]\ninclude = 'http.toml'").unwrap();
    fs::write(
        temp.0.join("http.toml"),
        r#"
        versions = ["v1", "v2"]
        [[sites]]
        server_names = ["first.test"]
        [[sites]]
        include = "sites/api.toml"
        [[sites]]
        server_names = ["last.test"]
        "#,
    )
    .unwrap();
    fs::write(
        sites.join("api.toml"),
        "server_names = ['api.test']\ninclude = 'routes.toml'",
    )
    .unwrap();
    let routes = sites.join("routes.toml");
    fs::write(&routes, "[[routes]]\npath = '/health'\nbody = 'ok'").unwrap();

    let registry = registry();
    let snapshot = aeg_maia::check(&main, &registry).unwrap();
    fs::remove_file(routes).unwrap();
    // Worker validation and planning must not reopen a config dependency.
    registry.validate(&snapshot).unwrap();
    let config = HttpConfig::parse(snapshot.modules.get("http")).unwrap();
    assert_eq!(config.enabled_versions(), ["v1", "v2"]);
    assert_eq!(config.sites.len(), 3);
    assert_eq!(config.sites[0].server_names, ["first.test"]);
    assert_eq!(config.sites[1].server_names, ["api.test"]);
    assert_eq!(config.sites[1].routes[0].path, "/health");
    assert_eq!(config.sites[1].routes[0].body, "ok");
    assert_eq!(config.sites[2].server_names, ["last.test"]);
    let error = aeg_maia::check(&main, &registry).unwrap_err();
    assert!(error.contains("routes.toml"), "{error}");
}

#[test]
fn check_rejects_the_combined_sites_when_the_worker_snapshot_would_overflow() {
    let temp = Directory::new();
    let main = temp.0.join("main.toml");
    let mut config = String::new();
    for i in 0..5 {
        config.push_str(&format!("[[modules.http.sites]]\ninclude = '{i}.toml'\n"));
        let site = format!(
            "server_names = ['{i}.test']\n[[routes]]\nbody = '{}'",
            "x".repeat(60 * 1024)
        );
        fs::write(temp.0.join(format!("{i}.toml")), site).unwrap();
    }
    fs::write(&main, config).unwrap();
    let error = aeg_maia::check(&main, &registry()).unwrap_err();
    assert!(
        error.contains("snapshot") && error.contains("size limit"),
        "{error}"
    );
}

#[test]
fn included_sites_use_the_same_http_validation_as_inline_sites() {
    let temp = Directory::new();
    let main = temp.0.join("main.toml");
    let registry = registry();
    fs::write(
        &main,
        r#"
        [[modules.http.sites]]
        server_names = ["same.test"]
        [[modules.http.sites]]
        include = "site.toml"
        "#,
    )
    .unwrap();
    for (site, expected) in [
        ("server_names = ['SAME.test.']", "duplicate authority"),
        (
            "server_names = ['other.test']\nlisten = []",
            "unknown field `listen`",
        ),
    ] {
        fs::write(temp.0.join("site.toml"), site).unwrap();
        let error = aeg_maia::check(&main, &registry).unwrap_err();
        assert!(error.contains(expected), "{error}");
    }
}

#[test]
fn check_rejects_legacy_site_files() {
    let temp = Directory::new();
    let main = temp.0.join("main.toml");
    fs::write(&main, "[modules.http]\nsite_files = ['site.toml']").unwrap();
    fs::write(temp.0.join("site.toml"), "server_names = ['api.test']").unwrap();
    let error = aeg_maia::check(&main, &registry()).unwrap_err();
    assert!(error.contains("unknown field `site_files`"), "{error}");
}

#[test]
fn split_listener_files_share_fragments_but_freeze_independent_routes() {
    let temp = Directory::new();
    let main = temp.0.join("maia.toml");
    let listeners = temp.0.join("listeners");
    let sites = temp.0.join("sites");
    let routes = temp.0.join("routes");
    for dir in [&listeners, &sites, &routes] {
        fs::create_dir(dir).unwrap();
    }
    fs::write(
        &main,
        r#"
        [process]
        listen = []
        [[modules.http.listeners]]
        address = "127.0.0.1:8010"
        include = "listeners/one.toml"
        [[modules.http.listeners]]
        address = "127.0.0.1:8011"
        include = "listeners/two.toml"
    "#,
    )
    .unwrap();
    fs::write(
        listeners.join("one.toml"),
        r#"
        [[routes]]
        include = "../routes/health.toml"
        body = "first"
    "#,
    )
    .unwrap();
    fs::write(
        listeners.join("two.toml"),
        r#"
        [[sites]]
        include = "../sites/example.toml"
    "#,
    )
    .unwrap();
    fs::write(
        sites.join("example.toml"),
        r#"
        server_names = ["example.test"]
        [[routes]]
        include = "../routes/health.toml"
        body = "second"
    "#,
    )
    .unwrap();
    let fragment = routes.join("health.toml");
    fs::write(&fragment, "path='/health'\nheaders={X='shared'}").unwrap();

    let registry = registry();
    let snapshot = aeg_maia::check(&main, &registry).unwrap();
    fs::remove_file(&fragment).unwrap();
    registry.validate(&snapshot).unwrap();
    let config = HttpConfig::parse(snapshot.modules.get("http")).unwrap();
    assert_eq!(config.all_routes().count(), 2);
    let first = &config.listeners[0].routes.as_ref().unwrap()[0];
    let site = &config.listeners[1].sites.as_ref().unwrap()[0];
    let second = &site.routes[0];
    assert_eq!((&*first.body, &*second.body), ("first", "second"));
    assert_eq!(first.path, "/health");
    assert_eq!(first.path, second.path);
    assert_eq!(first.headers, second.headers);
    assert!(config.site_for_route(first).is_none());
    assert!(std::ptr::eq(config.site_for_route(second).unwrap(), site));
    let error = aeg_maia::check(&main, &registry).unwrap_err();
    assert!(error.contains("health.toml"), "{error}");
}
