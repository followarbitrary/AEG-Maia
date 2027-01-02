//! Portable checks against the default application produced by maia-build.
use aeg_maia::config::Config;
use std::path::PathBuf;
use std::process::{Command, Output};
use std::sync::atomic::{AtomicU64, Ordering};

static SERIAL: AtomicU64 = AtomicU64::new(0);

fn invoke(args: &[&str]) -> Output {
    let binary = std::env::var_os("AEG_MAIA_TEST_BIN")
        .expect("set AEG_MAIA_TEST_BIN to the absolute path of the default assembled binary");
    Command::new(binary).args(args).output().unwrap()
}

fn examples() -> PathBuf {
    std::env::var_os("AEG_MAIA_TEST_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(env!("CARGO_MANIFEST_DIR")))
        .join("examples")
}

struct Scratch(PathBuf);
impl Scratch {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "maia-assembled-cli-{}-{}",
            std::process::id(),
            SERIAL.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&path).unwrap();
        Self(path)
    }
    fn unified_example(&self, options: &[&str]) -> Config {
        let source = examples();
        let mut text = std::fs::read_to_string(source.join("maia.toml")).unwrap();
        let mut http = std::fs::read_to_string(source.join("listeners/http.toml")).unwrap();
        for &name in options {
            let file = match name {
                "COMPRESSION" => &mut http,
                _ => &mut text,
            };
            *file = enable_optional(file, name);
        }
        // Preserve relative includes while editing only the temporary configuration.
        std::fs::create_dir_all(self.0.join("listeners")).unwrap();
        std::fs::write(self.0.join("listeners/http.toml"), http).unwrap();
        let https = "listeners/https.toml";
        std::fs::copy(source.join(https), self.0.join(https)).unwrap();
        let entry = self.0.join("maia.toml");
        std::fs::write(&entry, text).unwrap();
        Config::load(entry).unwrap()
    }
    fn check(&self, config: &Config) -> Output {
        let path = self.0.join("config.toml");
        std::fs::write(&path, toml::to_string(config).unwrap()).unwrap();
        invoke(&["check", "-c", path.to_str().unwrap()])
    }
}
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn assembled_cli_preserves_help_and_example_checks() {
    let help = invoke(&["--help"]);
    assert!(help.status.success());
    let usage = String::from_utf8_lossy(&help.stdout);
    assert!(usage.contains("USAGE:"));
    assert!(usage.contains("aeg-maia status"));
    assert!(usage.contains("--json"));
    assert!(usage.contains("reload-if-changed"));
    assert!(usage.contains("reopen"));
    assert!(usage.contains("Compatible upgrades retain shared memory"));
    let path = examples().join("maia.toml");
    let result = invoke(&["check", "-c", path.to_str().unwrap()]);
    assert!(result.status.success(), "{result:?}");
    assert_eq!(String::from_utf8_lossy(&result.stdout).trim(), "ok");
}

#[test]
fn check_accepts_module_listeners_only() {
    let scratch = Scratch::new();
    let path = scratch.0.join("maia.toml");
    let check = |text: &str| {
        std::fs::write(&path, text).unwrap();
        invoke(&["check", "-c", path.to_str().unwrap()])
    };
    let result = check("[process]\nlisten = []\n");
    assert!(!result.status.success(), "{result:?}");
    assert!(String::from_utf8_lossy(&result.stderr).contains("listen"));

    // Configuring Echo limits alone must leave the former default port free for HTTP.
    let result = check(
        "[modules.echo]\nmax_connections = 10\n[modules.http]\nlisten = ['127.0.0.1:8080']\n",
    );
    assert!(result.status.success(), "{result:?}");
}

#[test]
fn controls_ignore_invalid_configuration_and_target_the_pid_file() {
    let scratch = Scratch::new();
    let config = scratch.0.join("invalid.toml");
    std::fs::write(&config, "invalid").unwrap();
    let pid = scratch.0.join("unlocked.pid");
    std::fs::write(&pid, "0\n").unwrap();
    assert!(!invoke(&["-s", "status"]).status.success());
    for command in [
        &["status"][..],
        &["status", "--json"],
        &["-s", "reload"],
        &["-s", "reload-if-changed"],
        &["-s", "reopen"],
    ] {
        let mut args = command.to_vec();
        args.extend(["-p", pid.to_str().unwrap(), "-c", config.to_str().unwrap()]);
        let result = invoke(&args);
        let error = String::from_utf8_lossy(&result.stderr);
        let expected = if cfg!(any(target_os = "linux", windows)) {
            "pid file is not locked by a running master"
        } else {
            "Unsupported"
        };
        assert!(
            !result.status.success() && error.contains(expected),
            "{command:?}: {error}"
        );
    }
}

#[cfg(any(target_os = "linux", windows))]
#[test]
fn check_and_run_reject_directory_suffixes_before_normalizing_the_path() {
    let scratch = Scratch::new();
    // Even an incorrectly normalized path must not start a real server.
    let entry = scratch.0.join("invalid.toml");
    std::fs::write(&entry, "invalid").unwrap();
    let path = entry.join(".");
    for action in ["check", "run"] {
        let result = invoke(&[action, "-c", path.to_str().unwrap()]);
        let error = String::from_utf8_lossy(&result.stderr);
        assert!(
            !result.status.success() && error.contains("invalid configuration file name"),
            "{action}: {error}"
        );
    }
}

fn enable_optional(text: &str, name: &str) -> String {
    let begin = format!("# BEGIN OPTIONAL {name}");
    let end = format!("# END OPTIONAL {name}");
    let (before, rest) = text.split_once(&begin).expect("optional block begins");
    let (block, after) = rest.split_once(&end).expect("optional block ends");
    let enabled = block
        .lines()
        .map(|line| line.strip_prefix("# ").unwrap_or(line))
        .collect::<Vec<_>>()
        .join("\n");
    format!("{before}{begin}{enabled}\n{end}{after}")
}

#[test]
fn unified_example_proxy_protocol_connects_two_tcp_listeners() {
    let scratch = Scratch::new();
    let config = scratch.unified_example(&["PROXY PROTOCOL"]);
    let listeners = config.modules["http"]["listeners"].as_array().unwrap();
    assert_eq!(listeners.len(), 3);
    assert_eq!(listeners[0]["proxy_protocol"].as_bool(), Some(false));
    assert_eq!(listeners[1]["proxy_protocol"].as_bool(), Some(true));
    let route = &listeners[1]["routes"][0];
    assert_eq!(route["send_proxy_protocol"].as_str(), Some("auto"));
    assert_eq!(route["proxy_pass"], listeners[2]["address"]);
    let site = &listeners[2]["sites"][0];
    assert_eq!(site["proxy_protocol"].as_bool(), Some(true));
    assert_eq!(route["proxy_host"], site["server_names"][0]);
    assert_eq!(route["path"], site["routes"][0]["path"]);
    let result = scratch.check(&config);
    assert!(result.status.success(), "{result:?}");
}

#[test]
fn unified_example_optional_echo_tables_validate() {
    let scratch = Scratch::new();
    let config = scratch.unified_example(&["ECHO"]);
    assert!(config.modules.contains_key("echo"));
    assert!(config.modules.contains_key("echo_secondary"));
    let result = scratch.check(&config);
    assert!(result.status.success(), "{:?}", result);
}

#[test]
fn unified_example_optional_compression_applies_only_to_the_home_page() {
    let scratch = Scratch::new();
    let config = scratch.unified_example(&["COMPRESSION"]);
    let routes = config.modules["http"]["listeners"][0]["routes"]
        .as_array()
        .unwrap();
    let home = routes
        .iter()
        .find(|r| r["path"].as_str() == Some("/"))
        .unwrap();
    assert_eq!(home["static_root"].as_str(), Some("html"));
    assert_eq!(home["compression"]["gzip"].as_bool(), Some(true));
    assert_eq!(home["compression"]["brotli"].as_bool(), Some(true));
    assert_eq!(
        routes
            .iter()
            .filter(|r| r.get("compression").is_some())
            .count(),
        1
    );
    let result = scratch.check(&config);
    assert!(result.status.success(), "{result:?}");
}

#[test]
fn unified_example_appends_optional_routes_to_the_http_include() {
    let scratch = Scratch::new();
    let config = scratch.unified_example(&["PROXY", "UPSTREAM", "BALANCED"]);
    let http = &config.modules["http"];
    assert!(http.get("routes").is_none());
    let routes = http["listeners"][0]["routes"].as_array().unwrap();
    for path in ["/health", "/api/", "/shared/", "/balanced/"] {
        assert!(
            routes.iter().any(|r| r["path"].as_str() == Some(path)),
            "{path}"
        );
    }
    let result = scratch.check(&config);
    assert!(result.status.success(), "{result:?}");
}

fn check_listener_routes(config: &Config) {
    fn body<'a>(owner: &'a toml::Value, path: &str) -> Option<&'a str> {
        let routes = owner["routes"].as_array().unwrap();
        let route = routes
            .iter()
            .find(|route| route["path"].as_str() == Some(path))?;
        route["body"].as_str()
    }

    let listeners = config.modules["http"]["listeners"].as_array().unwrap();
    assert_eq!(listeners.len(), 2);
    let http = &listeners[0];
    assert_eq!(http["address"].as_str(), Some("127.0.0.1:8080"));
    assert_eq!(http["tls"].as_bool(), Some(false));
    assert_eq!(http["routes"].as_array().unwrap().len(), 7);
    assert_eq!(body(http, "/health"), Some("ok\n"));
    assert_eq!(body(http, "/admin"), None);

    let https = &listeners[1];
    assert_eq!(https["address"].as_str(), Some("127.0.0.1:8443"));
    assert_eq!(https["tls"].as_bool(), Some(true));
    assert_eq!(
        https["versions"],
        toml::Value::try_from(["v1", "v2", "v3"]).unwrap()
    );
    let site = &https["sites"][0];
    assert_eq!(site["server_names"][0].as_str(), Some("localhost"));
    assert!(https.get("routes").is_none());
    assert!(
        site["routes"]
            .as_array()
            .unwrap()
            .iter()
            .all(|route| route.get("static_root").is_none())
    );
    assert_eq!(body(site, "/health"), Some("admin\n"));
    assert_eq!(body(site, "/admin"), Some("TLS only\n"));
}

#[test]
fn unified_example_optional_tls_session_and_sni_validate_with_real_pem() {
    let scratch = Scratch::new();
    let mut config = scratch.unified_example(&["TLS"]);
    check_listener_routes(&config);
    let mut with_sni = scratch.unified_example(&["TLS", "SNI"]);
    // Legacy listeners share both top-level routes and virtual hosts.
    let mut shared: Config = toml::from_str(
        r#"
        [modules.http]
        listen = [
            { address = "127.0.0.1:8080" },
            { address = "127.0.0.1:8443", versions = ["v1", "v2", "v3"], tls = true }
        ]
        routes = [{ path = "/health", body = "ok" }]
        sites = [{ server_names = ["api.example.test"], routes = [{ path = "/health", body = "api" }] }]

        [modules.http.tls]
        certificate = "certs/localhost.pem"
        private_key = "certs/localhost-key.pem"
        "#,
    )
    .unwrap();
    let cert =
        rcgen::generate_simple_self_signed(vec!["localhost".into(), "api.example.test".into()])
            .unwrap();
    let certificate = scratch.0.join("certificate.pem");
    let private_key = scratch.0.join("private-key.pem");
    std::fs::write(&certificate, cert.cert.pem()).unwrap();
    std::fs::write(&private_key, cert.key_pair.serialize_pem()).unwrap();
    let http = with_sni.modules.get_mut("http").unwrap();
    http["tls"]["sni"][0]["certificate"] = certificate.to_str().unwrap().into();
    http["tls"]["sni"][0]["private_key"] = private_key.to_str().unwrap().into();

    for example in [&mut config, &mut with_sni, &mut shared] {
        let tls = &mut example.modules.get_mut("http").unwrap()["tls"];
        tls["certificate"] = certificate.to_str().unwrap().into();
        tls["private_key"] = private_key.to_str().unwrap().into();
        let result = scratch.check(example);
        assert!(result.status.success(), "{result:?}");
    }

    std::fs::remove_file(private_key).unwrap();
    for example in [&config, &with_sni, &shared] {
        assert!(!scratch.check(example).status.success());
    }
}

#[test]
fn core_logging_and_both_module_groups_share_the_variable_snapshot() {
    let scratch = Scratch::new();
    let mut config = Config::default();
    config.logging.format = "{message} {listener} {http_host} {request_id}".into();
    config.logging.directory = scratch.0.join("must-not-be-created");
    config.logging.outputs.info = vec!["file:check.log".into()];
    let result = scratch.check(&config);
    assert!(result.status.success(), "{:?}", result);
    assert!(
        !config.logging.directory.exists(),
        "check created runtime resources"
    );
}

#[test]
fn unknown_modules_and_variables_are_not_silently_ignored() {
    let scratch = Scratch::new();
    let mut config = Config::default();
    config.modules.insert(
        "not_assembled".into(),
        toml::Value::Table(Default::default()),
    );
    let result = scratch.check(&config);
    assert!(!result.status.success());
    assert!(String::from_utf8_lossy(&result.stderr).contains("unknown module"));
    config.modules.clear();
    config.logging.format = "{not_registered}".into();
    let result = scratch.check(&config);
    assert!(!result.status.success());
    assert!(String::from_utf8_lossy(&result.stderr).contains("unknown variable"));
}

#[test]
fn logging_is_core_configuration_not_a_selectable_business_module() {
    let scratch = Scratch::new();
    let mut config = Config::default();
    config
        .modules
        .insert("logging".into(), toml::Value::Table(Default::default()));
    let result = scratch.check(&config);
    assert!(!result.status.success());
    assert!(String::from_utf8_lossy(&result.stderr).contains("logging"));
}
