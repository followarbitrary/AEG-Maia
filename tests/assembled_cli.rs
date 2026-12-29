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
    assert!(usage.contains("reload-if-changed"));
    assert!(usage.contains("reopen"));
    let root = std::env::var_os("AEG_MAIA_TEST_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(env!("CARGO_MANIFEST_DIR")));
    for example in ["examples/maia.toml", "examples/http-sites.toml"] {
        let path = root.join(example);
        let result = invoke(&["check", "-c", path.to_str().unwrap()]);
        assert!(result.status.success(), "{example}: {result:?}");
        assert_eq!(String::from_utf8_lossy(&result.stdout).trim(), "ok");
    }
}

#[test]
fn reload_and_reopen_ignore_invalid_configuration_and_target_the_pid_file() {
    let scratch = Scratch::new();
    let config = scratch.0.join("invalid.toml");
    std::fs::write(&config, "invalid").unwrap();
    let pid = scratch.0.join("unlocked.pid");
    std::fs::write(&pid, "0\n").unwrap();
    for command in ["reload", "reload-if-changed", "reopen"] {
        let result = invoke(&[
            "-s",
            command,
            "-p",
            pid.to_str().unwrap(),
            "-c",
            config.to_str().unwrap(),
        ]);
        let error = String::from_utf8_lossy(&result.stderr);
        let expected = if cfg!(any(target_os = "linux", windows)) {
            "pid file is not locked by a running master"
        } else {
            "Unsupported"
        };
        assert!(
            !result.status.success() && error.contains(expected),
            "{command}: {error}"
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
fn unified_example_optional_echo_tables_validate() {
    let scratch = Scratch::new();
    let text = enable_optional(include_str!("../examples/maia.toml"), "ECHO");
    let config: Config = toml::from_str(&text).unwrap();
    assert!(config.modules.contains_key("echo"));
    assert!(config.modules.contains_key("echo_secondary"));
    let result = scratch.check(&config);
    assert!(result.status.success(), "{:?}", result);
}

#[test]
fn unified_example_optional_tls_session_and_sni_validate_with_real_pem() {
    let scratch = Scratch::new();
    let text = enable_optional(include_str!("../examples/maia.toml"), "TLS");
    let text = enable_optional(&text, "SNI");
    let mut config: Config = toml::from_str(&text).unwrap();
    let cert =
        rcgen::generate_simple_self_signed(vec!["localhost".into(), "api.example.test".into()])
            .unwrap();
    let certificate = scratch.0.join("certificate.pem");
    let private_key = scratch.0.join("private-key.pem");
    std::fs::write(&certificate, cert.cert.pem()).unwrap();
    std::fs::write(&private_key, cert.key_pair.serialize_pem()).unwrap();
    let http = config.modules.get_mut("http").unwrap();
    http["listen"][0]
        .as_table_mut()
        .unwrap()
        .insert("tls".into(), true.into());
    let tls = &mut http["tls"];
    tls["certificate"] = toml::Value::String(certificate.to_str().unwrap().into());
    tls["private_key"] = toml::Value::String(private_key.to_str().unwrap().into());
    tls["sni"][0]["certificate"] = toml::Value::String(certificate.to_str().unwrap().into());
    tls["sni"][0]["private_key"] = toml::Value::String(private_key.to_str().unwrap().into());
    let result = scratch.check(&config);
    assert!(result.status.success(), "{:?}", result);

    let mut mixed: Config =
        toml::from_str(include_str!("../examples/http-listeners.toml")).unwrap();
    let tls = &mut mixed.modules.get_mut("http").unwrap()["tls"];
    tls["certificate"] = toml::Value::String(certificate.to_str().unwrap().into());
    tls["private_key"] = toml::Value::String(private_key.to_str().unwrap().into());
    let result = scratch.check(&mixed);
    assert!(result.status.success(), "{:?}", result);

    std::fs::remove_file(private_key).unwrap();
    assert!(!scratch.check(&config).status.success());
    assert!(!scratch.check(&mixed).status.success());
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
