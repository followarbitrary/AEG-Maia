use super::cargo_messages;
use serde_json::json;
use std::io::Cursor;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

static SERIAL: AtomicU64 = AtomicU64::new(0);
struct Fixture(PathBuf);
impl Fixture {
    fn new() -> Self {
        let root = std::env::temp_dir().join(format!(
            "maia-cargo-output-{}-{}",
            std::process::id(),
            SERIAL.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&root).unwrap();
        std::fs::write(root.join("Cargo.toml"), "").unwrap();
        std::fs::write(root.join("dependency.toml"), "").unwrap();
        Self(root)
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn actual_executable_comes_from_application_artifact_not_host_guessing() {
    let fixture = Fixture::new();
    let manifest = fixture.0.join("Cargo.toml");
    let actual = fixture.0.join("target/implicit-target/debug/aeg-maia");
    let event = json!({
        "reason": "compiler-artifact", "manifest_path": manifest,
        "target": { "name": "aeg-maia", "kind": ["bin"] },
        "executable": actual,
    });
    let mut dependency = event.clone();
    dependency["manifest_path"] = json!(fixture.0.join("dependency.toml"));
    dependency["executable"] = json!("wrong-dependency");
    let mut library = event.clone();
    library["target"]["kind"] = json!(["lib"]);
    let mut other_bin = event.clone();
    other_bin["target"]["name"] = json!("other-bin");
    let mut check = event.clone();
    check["executable"] = json!(null);
    let mut no_manifest = event.clone();
    no_manifest.as_object_mut().unwrap().remove("manifest_path");
    let lines = [
        dependency,
        library,
        other_bin,
        check,
        no_manifest,
        event.clone(),
        event,
    ]
    .iter()
    .map(ToString::to_string)
    .collect::<Vec<_>>()
    .join(&char::from(10).to_string());
    let mut output = Vec::new();
    let mut diagnostics = Vec::new();
    let artifacts =
        cargo_messages(Cursor::new(lines), &mut output, &mut diagnostics, &manifest).unwrap();
    assert_eq!(artifacts, [actual]);
    assert!(output.is_empty());
    assert!(diagnostics.is_empty());
}

#[test]
fn raw_stdout_and_rendered_diagnostics_are_not_swallowed() {
    let fixture = Fixture::new();
    let manifest = fixture.0.join("Cargo.toml");
    let rendered = format!("a useful error{}", char::from(10));
    let diagnostic = json!({"reason":"compiler-message", "message":{"rendered":rendered}});
    let unknown = json!({"reason":"future-cargo-event", "data":1});
    let mut input = b"raw stdout".to_vec();
    input.extend_from_slice(&[10, 255, 10]);
    input.extend_from_slice(unknown.to_string().as_bytes());
    input.push(10);
    let expected = input.clone();
    input.extend_from_slice(diagnostic.to_string().as_bytes());
    input.push(10);
    input.extend_from_slice(
        json!({"reason":"build-finished","success":false})
            .to_string()
            .as_bytes(),
    );
    let mut output = Vec::new();
    let mut diagnostics = Vec::new();
    assert!(
        cargo_messages(Cursor::new(input), &mut output, &mut diagnostics, &manifest)
            .unwrap()
            .is_empty()
    );
    assert_eq!(output, expected);
    assert_eq!(diagnostics, rendered.as_bytes());
}

#[test]
fn output_failure_is_reported_instead_of_claiming_success() {
    struct Broken;
    impl std::io::Write for Broken {
        fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
            Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "closed output",
            ))
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let fixture = Fixture::new();
    let error = cargo_messages(
        Cursor::new(b"raw output"),
        &mut Broken,
        &mut Vec::new(),
        &fixture.0.join("Cargo.toml"),
    )
    .unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::BrokenPipe);
}
