mod common;

use common::{Fixture, metadata, put};
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

fn invoke(fixture: &Fixture, action: &str, output: &Path, flags: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_maia-build"))
        .args(fixture.args(action, output, &[&fixture.second, &fixture.first]))
        .args(flags)
        .current_dir(&fixture.root)
        .output()
        .expect("run real maia-build CLI")
}

fn text(output: &Output) -> String {
    format!(
        "stdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

fn succeeded(output: &Output) {
    assert!(output.status.success(), "{}", text(output));
}

fn no_artifact(output: &Output) {
    assert!(
        !String::from_utf8_lossy(&output.stdout)
            .lines()
            .any(|line| line.starts_with("artifact:")),
        "{}",
        text(output)
    );
}

fn artifact(output: &Output) -> PathBuf {
    succeeded(output);
    let stdout = String::from_utf8_lossy(&output.stdout);
    let paths = stdout
        .lines()
        .filter_map(|line| line.strip_prefix("artifact: "))
        .collect::<Vec<_>>();
    assert_eq!(
        paths.len(),
        1,
        "exactly one actual artifact: {}",
        text(output)
    );
    let artifact = PathBuf::from(paths[0]);
    assert!(
        artifact.is_absolute() && artifact.is_file(),
        "reported artifact must exist: {}",
        artifact.display()
    );
    artifact
}

fn run_names(artifact: &Path) {
    let output = Command::new(artifact)
        .output()
        .expect("execute reported Cargo binary");
    succeeded(&output);
    assert_eq!(
        String::from_utf8(output.stdout).unwrap().trim(),
        "logging,second,first"
    );
}

#[test]
fn real_offline_cargo_resolves_module_helpers_preserves_order_and_enforces_registration() {
    let fixture = Fixture::new();
    let source_before = fixture.source_snapshot();
    let generated = invoke(&fixture, "generate", &fixture.output, &["--offline"]);
    succeeded(&generated);
    no_artifact(&generated);
    let lock = fixture.output.join("Cargo.lock");
    assert!(
        !lock.exists(),
        "generate must not invoke Cargo or manufacture a lockfile"
    );

    // A fresh output cannot satisfy --locked; failures must not advertise an artifact.
    let locked_fresh = invoke(
        &fixture,
        "build",
        &fixture.output,
        &["--offline", "--locked"],
    );
    assert!(!locked_fresh.status.success(), "{}", text(&locked_fresh));
    assert!(
        text(&locked_fresh).contains("lock"),
        "{}",
        text(&locked_fresh)
    );
    no_artifact(&locked_fresh);
    assert!(!lock.exists());

    let built = invoke(&fixture, "build", &fixture.output, &["--offline"]);
    let debug_artifact = artifact(&built);
    run_names(&debug_artifact);
    let lock_before = fs::read(&lock).unwrap();
    let lock_text = String::from_utf8_lossy(&lock_before);
    assert!(lock_text.contains("first-helper") && lock_text.contains("second-helper"));

    let manifest: toml::Value =
        toml::from_str(&fs::read_to_string(fixture.output.join("Cargo.toml")).unwrap()).unwrap();
    let dependencies = manifest["dependencies"].as_table().unwrap();
    assert_eq!(
        dependencies.len(),
        3,
        "helpers must remain transitive module-only dependencies"
    );
    assert_eq!(
        dependencies["module_0"]["package"].as_str(),
        Some("external-second")
    );
    assert_eq!(
        dependencies["module_1"]["package"].as_str(),
        Some("external-first")
    );
    let core: toml::Value =
        toml::from_str(&fs::read_to_string(fixture.core.join("Cargo.toml")).unwrap()).unwrap();
    assert!(
        core.get("dependencies").is_none(),
        "stub core does not absorb business dependencies"
    );

    let checked = invoke(
        &fixture,
        "check",
        &fixture.output,
        &["--offline", "--locked"],
    );
    succeeded(&checked);
    no_artifact(&checked);
    assert_eq!(fs::read(&lock).unwrap(), lock_before);
    let locked_built = invoke(
        &fixture,
        "build",
        &fixture.output,
        &["--offline", "--locked"],
    );
    let locked_artifact = artifact(&locked_built);
    assert_eq!(locked_artifact, debug_artifact);
    run_names(&locked_artifact);
    assert_eq!(fs::read(&lock).unwrap(), lock_before);

    let released = invoke(
        &fixture,
        "build",
        &fixture.output,
        &["--offline", "--locked", "--release"],
    );
    let release_artifact = artifact(&released);
    assert_ne!(release_artifact, debug_artifact);
    run_names(&release_artifact);
    assert_eq!(fs::read(&lock).unwrap(), lock_before);
    assert_eq!(
        fixture.source_snapshot(),
        source_before,
        "Cargo/generation must not edit source manifests, metadata, or helper files"
    );

    // Metadata is valid input but lies about the real function behavior. Compilation
    // succeeds; the generated runtime contract must fail rather than silently accept it.
    put(
        fixture.first.join("module.toml"),
        &metadata("first", "register", &["not-actually-registered"]),
    );
    let mismatch_output = fixture.root.join("mismatch app");
    let mismatched = invoke(&fixture, "build", &mismatch_output, &["--offline"]);
    let mismatched_binary = artifact(&mismatched);
    let run = Command::new(mismatched_binary).output().unwrap();
    assert!(!run.status.success(), "{}", text(&run));
    let error = String::from_utf8_lossy(&run.stderr);
    assert!(error.contains("registration mismatch"), "{error}");
    assert!(
        error.contains("first") && error.contains("not-actually-registered"),
        "{error}"
    );
    assert!(
        error.contains("logging") && error.contains("second"),
        "{error}"
    );
}
