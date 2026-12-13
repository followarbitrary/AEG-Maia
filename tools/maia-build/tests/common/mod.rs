#![allow(dead_code)]

use maia_build::{Options, parse_arguments};
use std::collections::BTreeMap;
use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT: AtomicU64 = AtomicU64::new(0);

pub struct Fixture {
    pub root: PathBuf,
    pub core: PathBuf,
    pub first: PathBuf,
    pub second: PathBuf,
    pub output: PathBuf,
}

impl Fixture {
    pub fn new() -> Self {
        let root = std::env::temp_dir().join(format!(
            "maia build regression {} {} {}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
            NEXT.fetch_add(1, Ordering::Relaxed),
        ));
        fs::create_dir(&root).unwrap();
        let fixture = Self {
            core: root.join("stub core"),
            first: root.join("external modules/first module"),
            second: root.join("external modules/second module"),
            output: root.join("generated app"),
            root,
        };
        put(
            fixture.core.join("Cargo.toml"),
            r#"[package]
name = "aeg-maia"
version = "0.1.0"
edition = "2024"
[workspace]
"#,
        );
        // Fixture-only core-owned prefix sentinel: the real Registry may start empty.
        // Keeping logging here proves generated registration preserves prior entries;
        // it does not claim that the production Registry registers Logging itself.
        put(
            fixture.core.join("src/lib.rs"),
            r#"
pub mod module {
    pub trait Module { fn name(&self) -> &str; }
    struct Logging;
    impl Module for Logging { fn name(&self) -> &str { "logging" } }
    pub struct Registry { modules: Vec<Box<dyn Module>> }
    impl Registry {
        pub fn new() -> Self { Self { modules: vec![Box::new(Logging)] } }
        pub fn modules(&self) -> &[Box<dyn Module>] { &self.modules }
        pub fn register(&mut self, module: Box<dyn Module>) -> Result<(), String> {
            self.modules.push(module); Ok(())
        }
    }
}
pub mod cli {
    pub fn main(factory: fn() -> Result<crate::module::Registry, String>) -> std::process::ExitCode {
        match factory() {
            Ok(registry) => {
                println!("{}", registry.modules().iter().map(|m| m.name()).collect::<Vec<_>>().join(","));
                std::process::ExitCode::SUCCESS
            }
            Err(error) => { eprintln!("{error}"); std::process::ExitCode::FAILURE }
        }
    }
}
"#,
        );
        fixture.add_module(&fixture.first, "first");
        fixture.add_module(&fixture.second, "second");
        fixture
    }

    fn add_module(&self, directory: &Path, name: &str) {
        let helper = directory.with_file_name(format!("{name} helper"));
        put(
            helper.join("Cargo.toml"),
            &format!(
                r#"[package]
name = "{name}-helper"
version = "0.1.0"
edition = "2024"
"#
            ),
        );
        put(
            helper.join("src/lib.rs"),
            &format!(r#"pub fn instance_name() -> &'static str {{ "{name}" }}"#),
        );
        put(
            directory.join("Cargo.toml"),
            &format!(
                r#"[package]
name = "external-{name}"
version = "0.1.0"
edition = "2024"
[dependencies]
aeg-maia = {{ path = "../../stub core" }}
{name}-helper = {{ path = "../{name} helper" }}
"#
            ),
        );
        put(
            directory.join("src/lib.rs"),
            &format!(
                r#"
use aeg_maia::module::{{Module, Registry}};
struct Instance;
impl Module for Instance {{ fn name(&self) -> &str {{ {name}_helper::instance_name() }} }}
pub fn register(registry: &mut Registry) -> Result<(), String> {{ registry.register(Box::new(Instance)) }}
"#
            ),
        );
        put(
            directory.join("module.toml"),
            &metadata(name, "register", &[name]),
        );
    }

    pub fn args(&self, action: &str, output: &Path, modules: &[&Path]) -> Vec<OsString> {
        let mut args = vec![
            action.into(),
            "--core".into(),
            self.core.as_os_str().to_owned(),
            "--output-dir".into(),
            output.as_os_str().to_owned(),
        ];
        for module in modules {
            args.push("--module".into());
            args.push(module.as_os_str().to_owned());
        }
        args
    }

    pub fn options(&self, modules: &[&Path]) -> Options {
        parse_arguments(self.args("generate", &self.output, modules)).unwrap()
    }

    pub fn plan_options(&self, text: &str) -> Options {
        let plan = self.root.join("plans/assembly.toml");
        put(&plan, text);
        parse_arguments(vec![
            "generate".into(),
            "--core".into(),
            self.core.as_os_str().to_owned(),
            "--plan".into(),
            plan.into_os_string(),
            "--output-dir".into(),
            self.output.as_os_str().to_owned(),
        ])
        .unwrap()
    }

    pub fn source_snapshot(&self) -> BTreeMap<PathBuf, Vec<u8>> {
        fn visit(path: &Path, result: &mut BTreeMap<PathBuf, Vec<u8>>) {
            for entry in fs::read_dir(path).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    visit(&path, result);
                } else {
                    result.insert(path.clone(), fs::read(path).unwrap());
                }
            }
        }
        let mut result = BTreeMap::new();
        visit(&self.core, &mut result);
        visit(&self.root.join("external modules"), &mut result);
        result
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        // Cleanup must not obscure an original assertion failure.
        let _ = fs::remove_dir_all(&self.root);
    }
}

pub fn put(path: impl AsRef<Path>, text: &str) {
    let path = path.as_ref();
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, text).unwrap();
}

pub fn metadata(id: &str, entry: &str, instances: &[&str]) -> String {
    format!(
        r#"schema_version = 1
id = {id:?}
[registration]
entry = {entry:?}
instances = {instances:?}
"#
    )
}
