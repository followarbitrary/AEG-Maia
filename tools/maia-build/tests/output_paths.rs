mod common;

use common::{Fixture, put};
use maia_build::{Options, generate, resolve};
use std::fs;
use std::path::{Path, PathBuf};

fn managed_output(fixture: &Fixture) -> Options {
    let mut options = fixture.options(&[&fixture.first]);
    drop(generate(&options, &resolve(&options).unwrap()).unwrap());
    put(
        fixture.output.join("Cargo.lock"),
        "preserve existing Cargo.lock",
    );
    let manifest = fixture.output.join("Cargo.toml");
    let original = fs::read_to_string(&manifest).unwrap();
    put(
        manifest,
        &format!("{original}\n# preserve on preflight failure\n"),
    );
    // Same selection is normally updateable, so inventory would change without
    // preflight. The extra manifest comment likewise makes an early write visible.
    options.release = true;
    options
}

struct Snapshot(Vec<(PathBuf, Vec<u8>)>);

impl Snapshot {
    fn new(fixture: &Fixture) -> Self {
        Self(
            ["assembly.toml", "Cargo.toml", "Cargo.lock", "src/main.rs"]
                .into_iter()
                .map(|relative| {
                    let path = fixture.output.join(relative);
                    let bytes = fs::read(&path).unwrap();
                    (path, bytes)
                })
                .collect(),
        )
    }

    fn preserve(&mut self, fixture: &Fixture, relative: &str) -> PathBuf {
        let source = fixture.output.join(relative);
        let saved = fixture.root.join("preserved output").join(relative);
        // Both rename endpoints are fixed absolute fixture-owned paths. Never move
        // a link or recurse through one while setting up or cleaning up these tests.
        assert!(source.is_absolute() && source.starts_with(&fixture.output));
        assert!(saved.is_absolute() && saved.starts_with(&fixture.root));
        assert!(
            !fs::symlink_metadata(&source)
                .unwrap()
                .file_type()
                .is_symlink()
        );
        fs::create_dir_all(saved.parent().unwrap()).unwrap();
        fs::rename(&source, &saved).unwrap();
        for (path, _) in &mut self.0 {
            if let Ok(suffix) = path.strip_prefix(&source) {
                *path = if suffix.as_os_str().is_empty() {
                    saved.clone()
                } else {
                    saved.join(suffix)
                };
            }
        }
        saved
    }

    fn assert_unchanged(&self, fixture: &Fixture) {
        for (path, bytes) in &self.0 {
            assert_eq!(
                fs::read(path).unwrap(),
                *bytes,
                "changed {}",
                path.display()
            );
        }
        assert!(!fixture.output.join(".maia-build.lock").exists());
    }
}

fn rejected(fixture: &Fixture, options: &Options, before: &Snapshot) {
    let result = generate(options, &resolve(options).unwrap());
    let error = match result {
        Ok(_) => panic!("unsafe generated output should be rejected"),
        Err(error) => error,
    };
    assert!(error.contains("generated output path"), "{error}");
    before.assert_unchanged(fixture);
}

#[test]
fn generated_src_file_is_rejected_before_inventory_or_manifest_changes() {
    let fixture = Fixture::new();
    let options = managed_output(&fixture);
    let mut before = Snapshot::new(&fixture);
    before.preserve(&fixture, "src");
    let source = fixture.output.join("src");
    put(&source, "src is user data, not a directory");
    rejected(&fixture, &options, &before);
    assert_eq!(
        fs::read_to_string(source).unwrap(),
        "src is user data, not a directory"
    );
}

#[test]
fn generated_file_directories_are_rejected_before_changing_output() {
    for relative in ["assembly.toml", "Cargo.toml", "src/main.rs"] {
        let fixture = Fixture::new();
        let options = managed_output(&fixture);
        let mut before = Snapshot::new(&fixture);
        before.preserve(&fixture, relative);
        let destination = fixture.output.join(relative);
        fs::create_dir(&destination).unwrap();
        rejected(&fixture, &options, &before);
        assert!(destination.is_dir());
        assert_eq!(fs::read_dir(destination).unwrap().count(), 0);
    }
}

#[cfg(any(unix, windows))]
struct DirectoryLink(PathBuf);

#[cfg(any(unix, windows))]
impl DirectoryLink {
    fn new(link: &Path, target: &Path) -> Self {
        assert!(link.is_absolute() && target.is_absolute());
        assert!(fs::symlink_metadata(link).is_err(), "link must not exist");
        let guard = Self(link.to_owned());
        #[cfg(unix)]
        std::os::unix::fs::symlink(target, link).unwrap();
        #[cfg(windows)]
        {
            use std::os::windows::fs::MetadataExt;
            // A real junction needs no symlink privilege or host-wide setting.
            // Do not skip failures: Windows must actually exercise this case.
            let output = std::process::Command::new("cmd.exe")
                .args(["/d", "/c", "mklink", "/J"])
                .arg(link)
                .arg(target)
                .output()
                .expect("create Windows junction");
            assert!(
                output.status.success(),
                "mklink /J failed: {:?} {:?}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            assert_ne!(
                fs::symlink_metadata(link).unwrap().file_attributes() & 0x400,
                0
            );
        }
        guard
    }
}

#[cfg(any(unix, windows))]
impl Drop for DirectoryLink {
    fn drop(&mut self) {
        // Remove only the link entry before Fixture recursively cleans its own root.
        // In particular, never remove_dir_all a junction or its target here.
        #[cfg(windows)]
        let _ = fs::remove_dir(&self.0);
        #[cfg(unix)]
        let _ = fs::remove_file(&self.0);
    }
}

#[cfg(any(unix, windows))]
#[test]
fn generated_src_directory_links_are_rejected_without_touching_targets_or_output() {
    // Includes an outside target, an inside target, and a dangling directory link.
    // Windows runs all three with real junctions; Unix uses directory symlinks.
    for case in ["outside", "inside", "dangling"] {
        let fixture = Fixture::new();
        let options = managed_output(&fixture);
        let mut before = Snapshot::new(&fixture);
        before.preserve(&fixture, "src");
        let target = if case == "inside" {
            fixture.output.join("another directory")
        } else {
            fixture.root.join("outside output")
        };
        let sentinel = target.join("main.rs");
        if case != "dangling" {
            put(&sentinel, "outside main.rs must not be overwritten");
        }
        let _link = DirectoryLink::new(&fixture.output.join("src"), &target);
        rejected(&fixture, &options, &before);
        if case == "dangling" {
            assert!(!target.exists(), "must not create a dangling link target");
        } else {
            assert_eq!(
                fs::read_to_string(sentinel).unwrap(),
                "outside main.rs must not be overwritten"
            );
        }
    }
}

#[cfg(unix)]
#[test]
fn generated_file_symlinks_are_rejected_even_when_dangling_or_content_matches() {
    for relative in ["assembly.toml", "Cargo.toml", "src/main.rs"] {
        for dangling in [false, true] {
            let fixture = Fixture::new();
            let options = managed_output(&fixture);
            let mut before = Snapshot::new(&fixture);
            let saved = before.preserve(&fixture, relative);
            let target = fixture.root.join("outside file");
            let original = fs::read(saved).unwrap();
            if !dangling {
                fs::write(&target, &original).unwrap();
            }
            let link = fixture.output.join(relative);
            // DirectoryLink's Unix cleanup removes the entry, not its target, and
            // Unix uses the same symlink API for both file and directory links.
            let _link = DirectoryLink::new(&link, &target);
            rejected(&fixture, &options, &before);
            if dangling {
                assert!(!target.exists());
            } else {
                assert_eq!(fs::read(target).unwrap(), original);
            }
        }
    }
}

#[cfg(any(unix, windows))]
#[test]
fn explicitly_selected_output_root_link_remains_supported() {
    let fixture = Fixture::new();
    let mut options = managed_output(&fixture);
    let alias = fixture.root.join("output root alias");
    let _link = DirectoryLink::new(&alias, &fixture.output);
    options.output_dir = Some(alias);
    let generated = generate(&options, &resolve(&options).unwrap()).unwrap();
    assert_eq!(generated.directory, fixture.output.canonicalize().unwrap());
    let inventory = fs::read_to_string(generated.directory.join("assembly.toml")).unwrap();
    assert!(inventory.contains("profile = \"release\""));
    assert_eq!(
        fs::read_to_string(generated.directory.join("Cargo.lock")).unwrap(),
        "preserve existing Cargo.lock"
    );
}
