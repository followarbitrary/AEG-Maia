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
    assert!(String::from_utf8_lossy(&help.stdout).contains("USAGE:"));
    for example in ["maia.toml", "http.toml"] {
        let root = std::env::var_os("AEG_MAIA_TEST_ROOT")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from(env!("CARGO_MANIFEST_DIR")));
        let path = root.join("examples").join(example);
        let result = invoke(&["check", "-c", path.to_str().unwrap()]);
        assert!(result.status.success(), "{:?}", result);
        assert_eq!(String::from_utf8_lossy(&result.stdout).trim(), "ok");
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
