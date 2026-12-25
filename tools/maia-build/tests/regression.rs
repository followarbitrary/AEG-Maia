mod common;

use common::{Fixture, metadata, put};
use maia_build::{Action, generate, parse_arguments, resolve};
use std::ffi::OsString;
use std::fs;
use std::path::Path;

fn parse(args: &[&str]) -> Result<maia_build::Options, String> {
    parse_arguments(args.iter().map(OsString::from))
}

fn rejects<T>(result: Result<T, String>, expected: &str) {
    match result {
        Ok(_) => panic!("expected rejection containing {expected:?}"),
        Err(error) => assert!(
            error.contains(expected),
            "expected {expected:?}, got {error:?}"
        ),
    }
}

#[test]
fn selection_is_explicit_and_arguments_keep_order_and_spaces() {
    for action in ["build", "check", "generate"] {
        rejects(parse(&[action]), "missing selection");
        rejects(parse(&[action, "--core", "some core"]), "missing selection");
    }
    assert_eq!(parse(&["--help"]).unwrap().action, Action::Help);
    let options = parse(&[
        "build",
        "--module",
        "second module/module.toml",
        "--module",
        "first module",
        "--release",
        "--locked",
        "--offline",
        "--target",
        "x86_64-unknown-linux-gnu",
    ])
    .unwrap();
    assert_eq!(options.action, Action::Build);
    assert_eq!(
        options.modules,
        [
            Path::new("second module/module.toml"),
            Path::new("first module")
        ]
    );
    assert!(options.release && options.locked && options.offline);
    assert_eq!(options.target.as_deref(), Some("x86_64-unknown-linux-gnu"));
    let fixture = Fixture::new();
    let mut options = fixture.options(&[&fixture.first]);
    options.modules.clear();
    rejects(resolve(&options), "missing selection");
}

#[test]
fn mixed_duplicate_unknown_and_incomplete_flags_are_rejected() {
    rejects(
        parse(&["generate", "--plan", "plan", "--module", "module"]),
        "mutually exclusive",
    );
    for flag in ["--plan", "--core", "--output-dir", "--target"] {
        rejects(
            parse(&["generate", "--module", "module", flag, "one", flag, "two"]),
            "only be specified once",
        );
    }
    for flag in ["--release", "--locked", "--offline"] {
        rejects(
            parse(&["generate", "--module", "module", flag, flag]),
            "only be specified once",
        );
    }
    for flag in ["--plan", "--module", "--core", "--output-dir", "--target"] {
        rejects(parse(&["generate", flag]), "requires a value");
        rejects(parse(&["generate", flag, ""]), "nonempty value");
        rejects(parse(&["generate", flag, "--offline"]), "nonempty value");
    }
    rejects(
        parse(&["generate", "--module", "module", "--wat"]),
        "unknown argument",
    );
    rejects(
        parse(&[
            "generate",
            "--module",
            "module",
            "--target",
            "../target.json",
        ]),
        "target triple",
    );
    rejects(parse(&["scan"]), "unknown command");
}

#[test]
fn resolution_preserves_order_and_adjacent_cargo_package_names() {
    let fixture = Fixture::new();
    let options = fixture.options(&[&fixture.second.join("module.toml"), &fixture.first]);
    let assembly = resolve(&options).unwrap();
    assert_eq!(
        assembly
            .modules
            .iter()
            .map(|m| m.id.as_str())
            .collect::<Vec<_>>(),
        ["second", "first"]
    );
    assert_eq!(assembly.modules[0].package, "external-second");
    assert_eq!(assembly.modules[1].package, "external-first");
    assert_eq!(assembly.modules[0].alias, "module_0");
    assert_eq!(assembly.modules[1].alias, "module_1");
    assert_eq!(
        Path::new(&assembly.modules[0].manifest),
        fixture.second.join("module.toml").canonicalize().unwrap()
    );
    assert_eq!(
        assembly.modules.len(),
        2,
        "no scanning or helper auto-registration"
    );
}

#[test]
fn plans_resolve_relative_paths_and_explicit_empty_list_selects_core_only() {
    let fixture = Fixture::new();
    let options = fixture.plan_options(r#"schema_version = 1
name = "ordered"
modules = [{ manifest = "../external modules/second module/module.toml" }, { manifest = "../external modules/first module" }]
"#);
    let assembly = resolve(&options).unwrap();
    assert_eq!(assembly.name, "ordered");
    assert_eq!(
        assembly
            .modules
            .iter()
            .map(|m| m.id.as_str())
            .collect::<Vec<_>>(),
        ["second", "first"]
    );
    assert!(Path::new(assembly.plan.as_ref().unwrap()).is_absolute());
    let options = fixture.plan_options(
        r#"schema_version = 1
name = "core_only"
modules = []
"#,
    );
    let assembly = resolve(&options).unwrap();
    assert!(assembly.modules.is_empty());
    let generated = generate(&options, &assembly).unwrap();
    let manifest: toml::Value =
        toml::from_str(&fs::read_to_string(generated.directory.join("Cargo.toml")).unwrap())
            .unwrap();
    assert_eq!(manifest["dependencies"].as_table().unwrap().len(), 1);
    assert!(manifest["dependencies"].get("aeg_maia").is_some());
    let main = fs::read_to_string(generated.directory.join("src/main.rs")).unwrap();
    assert!(main.contains("Registry::new()"));
    assert!(!main.contains("module_0"));
}

#[test]
fn duplicate_paths_ids_and_instances_are_rejected() {
    let fixture = Fixture::new();
    rejects(
        resolve(&fixture.options(&[&fixture.first, &fixture.first.join("module.toml")])),
        "duplicate module path",
    );
    rejects(
        resolve(&fixture.options(&[&fixture.first, &fixture.first.join("../first module")])),
        "duplicate module path",
    );
    put(
        fixture.second.join("module.toml"),
        &metadata("first", "register", &["second"]),
    );
    rejects(
        resolve(&fixture.options(&[&fixture.first, &fixture.second])),
        "duplicate module id",
    );
    put(
        fixture.second.join("module.toml"),
        &metadata("second", "register", &["first"]),
    );
    rejects(
        resolve(&fixture.options(&[&fixture.first, &fixture.second])),
        "duplicate instance",
    );
    put(
        fixture.first.join("module.toml"),
        &metadata("first", "register", &["same", "same"]),
    );
    rejects(
        resolve(&fixture.options(&[&fixture.first])),
        "duplicate instance",
    );
}

#[test]
fn include_is_reserved_as_an_exact_instance_name_only() {
    let fixture = Fixture::new();
    let manifest = fixture.first.join("module.toml");
    let options = fixture.options(&[&fixture.first]);
    put(
        &manifest,
        &metadata("include", "register", &["Include", "include_extra"]),
    );
    assert_eq!(resolve(&options).unwrap().modules[0].id, "include");
    put(
        &manifest,
        &metadata("first", "register", &["first", "include"]),
    );
    rejects(resolve(&options), "reserved instance \"include\"");
}

#[test]
fn logging_is_reserved_and_unsafe_identity_or_entry_is_rejected() {
    let fixture = Fixture::new();
    for id in ["logging", "", " leading", "namespace::id"] {
        put(
            fixture.first.join("module.toml"),
            &metadata(id, "register", &["first"]),
        );
        rejects(
            resolve(&fixture.options(&[&fixture.first])),
            if id == "logging" {
                "reserved module id"
            } else {
                "invalid module id"
            },
        );
    }
    for instance in ["logging", "", "trailing ", "namespace::instance"] {
        put(
            fixture.first.join("module.toml"),
            &metadata("first", "register", &[instance]),
        );
        rejects(
            resolve(&fixture.options(&[&fixture.first])),
            if instance == "logging" {
                "reserved instance"
            } else {
                "invalid instance"
            },
        );
    }
    for entry in [
        "",
        "_",
        "fn",
        "gen",
        "self",
        "foo::register",
        "register()",
        "x; panic!()",
        "1register",
        "注册",
    ] {
        put(
            fixture.first.join("module.toml"),
            &metadata("first", entry, &["first"]),
        );
        rejects(
            resolve(&fixture.options(&[&fixture.first])),
            "invalid registration entry",
        );
    }
    put(
        fixture.core.join("module.toml"),
        &metadata("core", "register", &["core"]),
    );
    rejects(
        resolve(&fixture.options(&[&fixture.core])),
        "core cannot be selected",
    );
}

#[test]
fn unknown_fields_and_unsupported_schemas_are_rejected() {
    let fixture = Fixture::new();
    let valid = metadata("first", "register", &["first"]);
    for text in [
        format!("unexpected = true\n{valid}"),
        format!("{valid}unexpected = true"),
    ] {
        put(fixture.first.join("module.toml"), &text);
        rejects(
            resolve(&fixture.options(&[&fixture.first])),
            "unknown field",
        );
    }
    put(
        fixture.first.join("module.toml"),
        &valid.replace("schema_version = 1", "schema_version = 2"),
    );
    rejects(
        resolve(&fixture.options(&[&fixture.first])),
        "unsupported schema_version",
    );
    for text in [
        r#"schema_version = 1
name = "test"
modules = []
unknown = true
"#,
        r#"schema_version = 1
name = "test"
modules = [{ manifest = "anything", unknown = true }]
"#,
    ] {
        rejects(resolve(&fixture.plan_options(text)), "unknown field");
    }
    rejects(
        resolve(&fixture.plan_options(
            r#"schema_version = 2
name = "test"
modules = []
"#,
        )),
        "unsupported schema_version",
    );
    rejects(
        resolve(&fixture.plan_options(
            r#"schema_version = 1
name = "test"
"#,
        )),
        "missing field",
    );
    for name in [
        "",
        "../escape",
        "1starts_with_number",
        "with space",
        &"a".repeat(65),
    ] {
        rejects(
            resolve(&fixture.plan_options(&format!(
                r#"schema_version = 1
name = {name:?}
modules = []
"#
            ))),
            "invalid plan name",
        );
    }
}

#[test]
fn output_lock_and_selection_ownership_prevent_overwrites() {
    let fixture = Fixture::new();
    let snapshot = fixture.source_snapshot();
    let options = fixture.options(&[&fixture.second, &fixture.first]);
    let assembly = resolve(&options).unwrap();
    let generated = generate(&options, &assembly).unwrap();
    assert!(generated.directory.join(".maia-build.lock").is_file());
    rejects(generate(&options, &assembly), "cannot acquire output lock");
    drop(generated);
    assert!(!fixture.output.join(".maia-build.lock").exists());
    drop(generate(&options, &assembly).unwrap());
    let reversed = fixture.options(&[&fixture.first, &fixture.second]);
    rejects(
        generate(&reversed, &resolve(&reversed).unwrap()),
        "different assembly",
    );
    let fewer = fixture.options(&[&fixture.first]);
    rejects(
        generate(&fewer, &resolve(&fewer).unwrap()),
        "different assembly",
    );
    assert!(!fixture.output.join(".maia-build.lock").exists());
    assert_eq!(fixture.source_snapshot(), snapshot);
}

#[test]
fn same_selection_preserves_lockfile_across_profiles_and_targets_and_never_edits_sources() {
    let fixture = Fixture::new();
    let snapshot = fixture.source_snapshot();
    let mut options = fixture.options(&[&fixture.second, &fixture.first]);
    drop(generate(&options, &resolve(&options).unwrap()).unwrap());
    let lock = fixture.output.join("Cargo.lock");
    let lock_contents = b"# lock content must survive generation";
    fs::write(&lock, lock_contents).unwrap();
    for (release, target) in [
        (false, None),
        (true, None),
        (true, Some("x86_64-unknown-linux-gnu")),
        (false, None),
    ] {
        options.release = release;
        options.target = target.map(str::to_owned);
        let assembly = resolve(&options).unwrap();
        let generated = generate(&options, &assembly).unwrap();
        assert_eq!(fs::read(&lock).unwrap(), lock_contents);
        let inventory: toml::Value =
            toml::from_str(&fs::read_to_string(generated.directory.join("assembly.toml")).unwrap())
                .unwrap();
        assert_eq!(
            inventory["profile"].as_str(),
            Some(if release { "release" } else { "debug" })
        );
        assert_eq!(
            inventory.get("target").and_then(toml::Value::as_str),
            target
        );
        drop(generated);
    }
    let manifest: toml::Value =
        toml::from_str(&fs::read_to_string(fixture.output.join("Cargo.toml")).unwrap()).unwrap();
    let dependencies = manifest["dependencies"].as_table().unwrap();
    assert_eq!(
        dependencies.len(),
        3,
        "helpers belong only to module dependencies"
    );
    assert_eq!(
        dependencies["module_0"]["package"].as_str(),
        Some("external-second")
    );
    assert_eq!(
        dependencies["module_1"]["package"].as_str(),
        Some("external-first")
    );
    let main = fs::read_to_string(fixture.output.join("src/main.rs")).unwrap();
    assert!(main.find("module_0::register").unwrap() < main.find("module_1::register").unwrap());
    assert!(main.contains("let before:") && main.contains("registration mismatch"));
    assert_eq!(fixture.source_snapshot(), snapshot);
}

#[test]
fn unmanaged_output_and_wrong_core_package_are_rejected() {
    let fixture = Fixture::new();
    put(fixture.output.join("user-data.txt"), "do not overwrite");
    let options = fixture.options(&[&fixture.first]);
    rejects(
        generate(&options, &resolve(&options).unwrap()),
        "unmanaged nonempty output",
    );
    assert_eq!(
        fs::read_to_string(fixture.output.join("user-data.txt")).unwrap(),
        "do not overwrite"
    );
    put(
        fixture.core.join("Cargo.toml"),
        r#"[package]
name = "not-core"
version = "0.1.0"
"#,
    );
    rejects(resolve(&options), "package.name = aeg-maia");
}
