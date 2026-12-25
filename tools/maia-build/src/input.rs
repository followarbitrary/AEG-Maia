use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};

pub const HELP: &str =
    "maia-build <build|check|generate> (--plan PATH | --module DIR_OR_MODULE_TOML...)
    [--core PATH] [--output-dir PATH] [--release] [--locked] [--offline] [--target TRIPLE]

Selection is mandatory and ordered. Only an explicit plan with modules = [] selects core-only.
generate validates and writes the project; check/build additionally invoke cargo check/build.
Cargo keeps caller working directory and inherits stdin/stderr; stdout is forwarded with artifact messages parsed.
Only successful build reports Cargo-confirmed artifact paths. Generate preserves Cargo.lock.";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    Build,
    Check,
    Generate,
    Help,
}

#[derive(Debug)]
pub struct Options {
    pub action: Action,
    pub plan: Option<PathBuf>,
    pub modules: Vec<PathBuf>,
    pub core: Option<PathBuf>,
    pub output_dir: Option<PathBuf>,
    pub release: bool,
    pub locked: bool,
    pub offline: bool,
    pub target: Option<String>,
}

/// Paths stay OS strings, so spaces never require shell interpolation.
pub fn parse_arguments(args: impl IntoIterator<Item = OsString>) -> Result<Options, String> {
    let mut args = args.into_iter();
    let action = match args.next().as_deref().and_then(|s| s.to_str()) {
        Some("build") => Action::Build,
        Some("check") => Action::Check,
        Some("generate") => Action::Generate,
        Some("--help" | "-h") => Action::Help,
        Some(value) => {
            return Err(format!(
                "unknown command {value:?}; expected build, check, or generate"
            ));
        }
        None => return Err("missing command; use --help for usage".into()),
    };
    let mut options = Options {
        action,
        plan: None,
        modules: Vec::new(),
        core: None,
        output_dir: None,
        release: false,
        locked: false,
        offline: false,
        target: None,
    };
    while let Some(arg) = args.next() {
        let flag = arg.to_str().ok_or("option names must be UTF-8")?;
        match flag {
            "--plan" | "--module" | "--core" | "--output-dir" | "--target" => {
                let value = args
                    .next()
                    .ok_or_else(|| format!("{flag} requires a value"))?;
                if value.is_empty() || value.to_str().is_some_and(|s| s.starts_with("--")) {
                    return Err(format!("{flag} requires a nonempty value"));
                }
                match flag {
                    "--plan" => set_once(&mut options.plan, PathBuf::from(value), flag)?,
                    "--module" => options.modules.push(PathBuf::from(value)),
                    "--core" => set_once(&mut options.core, PathBuf::from(value), flag)?,
                    "--output-dir" => {
                        set_once(&mut options.output_dir, PathBuf::from(value), flag)?
                    }
                    "--target" => {
                        let target = value.into_string().map_err(|_| "--target must be UTF-8")?;
                        if !target
                            .bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
                        {
                            return Err(
                                "--target must be a target triple, not a path or expression".into(),
                            );
                        }
                        set_once(&mut options.target, target, flag)?;
                    }
                    _ => unreachable!(),
                }
            }
            "--release" => set_flag(&mut options.release, flag)?,
            "--locked" => set_flag(&mut options.locked, flag)?,
            "--offline" => set_flag(&mut options.offline, flag)?,
            "--help" | "-h" => options.action = Action::Help,
            _ => return Err(format!("unknown argument {arg:?}")),
        }
    }
    if options.action != Action::Help {
        if options.plan.is_some() && !options.modules.is_empty() {
            return Err("--plan and --module are mutually exclusive".into());
        }
        if options.plan.is_none() && options.modules.is_empty() {
            return Err("missing selection: use --plan or --module (core-only requires a plan with modules = [])".into());
        }
    }
    Ok(options)
}

fn set_once<T>(slot: &mut Option<T>, value: T, flag: &str) -> Result<(), String> {
    if slot.is_some() {
        return Err(format!("{flag} may only be specified once"));
    }
    *slot = Some(value);
    Ok(())
}
fn set_flag(slot: &mut bool, flag: &str) -> Result<(), String> {
    if *slot {
        return Err(format!("{flag} may only be specified once"));
    }
    *slot = true;
    Ok(())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Plan {
    schema_version: u32,
    name: String,
    modules: Vec<PlanModule>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PlanModule {
    manifest: PathBuf,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ModuleManifest {
    schema_version: u32,
    id: String,
    registration: Registration,
}
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Registration {
    pub entry: String,
    pub instances: Vec<String>,
}

/// Ordered canonical source inventory; also the generated output ownership identity.
#[derive(Debug, Serialize)]
pub struct Assembly {
    pub schema_version: u32,
    pub name: String,
    pub core: String,
    pub plan: Option<String>,
    pub profile: String,
    pub target: Option<String>,
    pub modules: Vec<ModuleSource>,
}
#[derive(Debug, Serialize)]
pub struct ModuleSource {
    pub id: String,
    pub manifest: String,
    pub cargo_manifest: String,
    pub package: String,
    pub alias: String,
    pub registration: Registration,
}

pub(crate) fn canonical(path: &Path, description: &str) -> Result<PathBuf, String> {
    path.canonicalize()
        .map_err(|e| format!("cannot read {description} {}: {e}", path.display()))
}
pub(crate) fn path_string(path: &Path) -> Result<String, String> {
    path.to_str()
        .map(str::to_owned)
        .ok_or_else(|| format!("path is not UTF-8: {}", path.display()))
}
fn parse_toml<T: serde::de::DeserializeOwned>(path: &Path) -> Result<T, String> {
    let text =
        fs::read_to_string(path).map_err(|e| format!("cannot read {}: {e}", path.display()))?;
    toml::from_str(&text).map_err(|e| format!("invalid {}: {e}", path.display()))
}
fn schema(version: u32, path: &Path) -> Result<(), String> {
    if version != 1 {
        return Err(format!(
            "unsupported schema_version {version} in {} (expected 1)",
            path.display()
        ));
    }
    Ok(())
}
fn valid_plan_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && name.as_bytes()[0].is_ascii_alphabetic()
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}
fn valid_entry(entry: &str) -> bool {
    const KEYWORDS: &[&str] = &[
        "as", "async", "await", "break", "const", "continue", "crate", "dyn", "else", "enum",
        "extern", "false", "fn", "for", "if", "impl", "in", "let", "loop", "match", "mod", "move",
        "mut", "pub", "ref", "return", "self", "Self", "static", "struct", "super", "trait",
        "true", "type", "unsafe", "use", "where", "while", "abstract", "become", "box", "do",
        "final", "gen", "macro", "override", "priv", "try", "typeof", "unsized", "virtual",
        "yield", "union",
    ];
    entry != "_"
        && !entry.is_empty()
        && !KEYWORDS.contains(&entry)
        && (entry.as_bytes()[0].is_ascii_alphabetic() || entry.as_bytes()[0] == b'_')
        && entry
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_')
}
fn validate_identity(name: &str, kind: &str) -> Result<(), String> {
    if name.is_empty()
        || name.trim() != name
        || name.contains("::")
        || name.chars().any(char::is_control)
    {
        return Err(format!(
            "invalid {kind} {name:?}: must be nonempty, trimmed, without :: or control characters"
        ));
    }
    if name == "logging" {
        return Err(format!(
            "reserved {kind} {name:?}: Logging is built into the core"
        ));
    }
    Ok(())
}

/// Adjacent Cargo.toml is authoritative for package name and transitive dependencies.
fn package_name(path: &Path) -> Result<String, String> {
    let cargo: toml::Value = parse_toml(path)?;
    cargo.get("package").and_then(|p| p.get("name")).and_then(toml::Value::as_str)
        .filter(|s| !s.is_empty()).map(str::to_owned).ok_or_else(|| format!(
            "{}: package.name must be a nonempty literal string; workspace inheritance is unsupported for package.name", path.display()))
}

/// Resolve only explicit selections. Never scan, sort, or add module dependencies.
pub fn resolve(options: &Options) -> Result<Assembly, String> {
    if options.plan.is_some() && !options.modules.is_empty() {
        return Err("--plan and --module are mutually exclusive".into());
    }
    let default_core = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let core = canonical(
        options.core.as_deref().unwrap_or(&default_core),
        "core directory",
    )?;
    if package_name(&core.join("Cargo.toml"))? != "aeg-maia" {
        return Err(format!(
            "core {} must have package.name = aeg-maia",
            core.display()
        ));
    }
    let (name, plan_path, selections) = if let Some(path) = &options.plan {
        let path = canonical(path, "plan")?;
        let plan: Plan = parse_toml(&path)?;
        schema(plan.schema_version, &path)?;
        if !valid_plan_name(&plan.name) {
            return Err(
                "invalid plan name: expected 1-64 ASCII letters/digits/_/-, starting with a letter"
                    .into(),
            );
        }
        let parent = path.parent().ok_or("plan has no parent directory")?;
        let selections = plan
            .modules
            .into_iter()
            .map(|m| parent.join(m.manifest))
            .collect::<Vec<_>>();
        (plan.name, Some(path_string(&path)?), selections)
    } else {
        if options.modules.is_empty() {
            return Err("missing selection: use --plan or --module".into());
        }
        ("server".into(), None, options.modules.clone())
    };
    let mut paths = HashSet::new();
    let mut ids = HashSet::new();
    let mut instances = HashSet::new();
    let mut modules = Vec::new();
    for selection in selections {
        let selected = canonical(&selection, "module selection")?;
        let manifest = if selected.is_dir() {
            selected.join("module.toml")
        } else {
            selected
        };
        let manifest = canonical(&manifest, "module manifest")?;
        if manifest.file_name().and_then(|s| s.to_str()) != Some("module.toml") {
            return Err(format!(
                "module selection must name a directory or module.toml: {}",
                manifest.display()
            ));
        }
        let directory = manifest.parent().ok_or("module manifest has no parent")?;
        if directory == core {
            return Err("the core cannot be selected as a business module".into());
        }
        if !paths.insert(directory.to_owned()) {
            return Err(format!("duplicate module path {}", directory.display()));
        }
        let module: ModuleManifest = parse_toml(&manifest)?;
        schema(module.schema_version, &manifest)?;
        validate_identity(&module.id, "module id")?;
        if !ids.insert(module.id.clone()) {
            return Err(format!("duplicate module id {:?}", module.id));
        }
        if !valid_entry(&module.registration.entry) {
            return Err(format!(
                "invalid registration entry {:?} in {}: expected a single non-keyword ASCII function identifier",
                module.registration.entry,
                manifest.display()
            ));
        }
        for instance in &module.registration.instances {
            validate_identity(instance, "instance")?;
            if instance == "include" {
                return Err(format!(
                    "reserved instance {instance:?}: include is a runtime configuration directive"
                ));
            }
            if !instances.insert(instance.clone()) {
                return Err(format!("duplicate instance {instance:?}"));
            }
        }
        let cargo_manifest = canonical(&directory.join("Cargo.toml"), "module Cargo.toml")?;
        modules.push(ModuleSource {
            id: module.id,
            manifest: path_string(&manifest)?,
            package: package_name(&cargo_manifest)?,
            cargo_manifest: path_string(&cargo_manifest)?,
            alias: format!("module_{}", modules.len()),
            registration: module.registration,
        });
    }
    Ok(Assembly {
        schema_version: 1,
        name,
        core: path_string(&core)?,
        plan: plan_path,
        profile: if options.release { "release" } else { "debug" }.into(),
        target: options.target.clone(),
        modules,
    })
}
