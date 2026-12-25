use crate::config::{Config, ConfigFingerprint};
use crate::module::Registry;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

struct Files(PathBuf);

impl Files {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "maia-include-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn write(&self, file: &str, text: &str) -> PathBuf {
        let path = self.0.join(file);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, text).unwrap();
        path
    }

    fn load(&self, main: &str) -> Result<Config, String> {
        Config::load(self.write("main.toml", main))
    }

    fn fingerprint(&self, entry: &str) -> ConfigFingerprint {
        Config::load_with_sources(&self.0.join(entry), &mut Vec::new())
            .unwrap()
            .fingerprint
    }
}

impl Drop for Files {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn fingerprint_tracks_file_boundaries_and_glob_membership_not_metadata() {
    let files = Files::new();
    files.write("main.toml", "include = 'parts/*.toml'\n");
    let a = files.write("parts/a.toml", "# one\n");
    let b = files.write("parts/b.toml", "# two\n");
    let fingerprint = || files.fingerprint("main.toml");
    let original = fingerprint();

    // Same concatenated text, different file boundaries.
    files.write("parts/a.toml", "# one\n# two\n");
    files.write("parts/b.toml", "");
    assert_ne!(fingerprint(), original);
    fs::remove_file(&a).unwrap();
    files.write("parts/a.toml", "# one\n");
    files.write("parts/b.toml", "# two\n");
    assert_eq!(fingerprint(), original);

    files.write("parts/ignored.txt", "unrelated");
    assert_eq!(fingerprint(), original);
    fs::rename(&b, files.0.join("parts/c.toml")).unwrap();
    assert_ne!(fingerprint(), original);
}

#[test]
fn fingerprint_distinguishes_identical_glob_names_in_different_directories() {
    let files = Files::new();
    files.write("main.toml", "include = ['a/*.toml', 'b/*.toml']");
    files.write("a/1.toml", "");
    let middle = files.write("a/2.toml", "");
    files.write("b/3.toml", "");
    let fingerprint = || files.fingerprint("main.toml");
    let original = fingerprint();
    // The flattened sequence of names and bytes stays the same.
    fs::rename(middle, files.0.join("b/2.toml")).unwrap();
    assert_ne!(fingerprint(), original);
}

#[cfg(unix)]
#[test]
fn fingerprint_follows_release_symlinks_without_counting_the_physical_directory() {
    use std::os::unix::fs::symlink;
    let files = Files::new();
    for name in ["v1", "v2"] {
        files.write(&format!("{name}/main.toml"), "include = 'parts/*.toml'");
        files.write(&format!("{name}/parts/options.toml"), "# same\n");
    }
    symlink("v1", files.0.join("current")).unwrap();
    let fingerprint = || files.fingerprint("current/main.toml");
    let original = fingerprint();
    symlink("v2", files.0.join("next")).unwrap();
    fs::rename(files.0.join("next"), files.0.join("current")).unwrap();
    assert_eq!(fingerprint(), original);
    files.write("v2/parts/options.toml", "# edit\n");
    assert_ne!(fingerprint(), original);
}

#[test]
fn root_and_nested_tables_expand_before_defaults_and_validation() {
    let files = Files::new();
    files.write(
        "conf/base.toml",
        "[process]\nworkers = 3\n[process.restart]\ninclude = 'sub/restart.toml'",
    );
    files.write("conf/sub/restart.toml", "max_retries = 9");
    let main = files.write(
        "main.toml",
        "include = 'conf/base.toml'\n[process]\nlisten = ['[0:0:0:0:0:0:0:1]:8000']\n\
         [process.restart]\nbackoff_ms = 20",
    );
    let (config, _, sources) = crate::check_with_sources(&main, &Registry::new()).unwrap();
    assert_eq!(sources.len(), 3);
    assert_eq!(config.process.workers, 3);
    assert_eq!(config.process.listen, ["[::1]:8000"]);
    assert_eq!(config.process.restart.max_retries, 9);
    assert_eq!(config.process.restart.backoff_ms, 20);
    files.write("conf/base.toml", "[process]\nworkers = 0");
    assert!(Config::load(&main).unwrap_err().contains("process.workers"));
    files.write("conf/base.toml", "[process]\nworker = 1");
    assert!(Config::load(&main).unwrap_err().contains("unknown field"));
}

#[test]
fn arrays_and_dotted_keys_keep_include_positions() {
    let files = Files::new();
    files.write(
        "middle.toml",
        "[[routes]]\nname = 'middle'\n[options]\nfirst = [2]\nlast = [2]",
    );
    let config = files
        .load(
            r#"
        [[modules.web.routes]]
        name = "before"
        [modules.web]
        options.first = [1]
        include = "middle.toml"
        options.last = [3]
        [[modules.web.routes]]
        name = "after"
    "#,
        )
        .unwrap();
    let web = &config.modules["web"];
    let names: Vec<_> = web["routes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|route| route["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["before", "middle", "after"]);
    assert_eq!(web["options"]["first"], toml::Value::from(vec![1, 2]));
    assert_eq!(web["options"]["last"], toml::Value::from(vec![2, 3]));
    assert!(web.get("include").is_none());
}

#[test]
fn inline_tables_and_table_array_elements_each_have_their_own_scope() {
    let files = Files::new();
    let shared = files.write("shared.toml", "data = [2]\nwhen = 2001-01-02");
    let config = files
        .load(&format!(
            r#"
        [modules.demo]
        direct = {{ include = '{}', data = [3] }}
        nested = [[{{ data = [1], include = "shared.toml" }}]]
        [[modules.demo.items]]
        include = "shared.toml"
        [[modules.demo.items]]
        label = 'include = "not-a-file"'
    "#,
            shared.display()
        ))
        .unwrap();
    let module = &config.modules["demo"];
    assert_eq!(module["direct"]["data"], toml::Value::from(vec![2, 3]));
    assert_eq!(
        module["nested"][0][0]["data"],
        toml::Value::from(vec![1, 2])
    );
    assert!(module["items"][0]["when"].is_datetime());
    assert!(module["items"][1].get("data").is_none());
}

#[test]
fn list_and_glob_order_are_stable_and_reuse_is_not_a_cycle() {
    let files = Files::new();
    files.write("parts/b2.toml", "list = [3]");
    files.write("parts/a1.toml", "list = [2]");
    files.write("parts/a1.txt", "not toml");
    files.write("parts/a11.toml", "list = [99]");
    files.write("edge.toml", "list = [1]");
    let config = files
        .load("[modules.web]\ninclude = ['edge.toml','parts/??.toml','edge.toml']")
        .unwrap();
    assert_eq!(
        config.modules["web"]["list"],
        toml::Value::from(vec![1, 2, 3, 1])
    );
    let config = files
        .load("[modules.web]\ninclude = 'parts/*.toml'")
        .unwrap();
    assert_eq!(
        config.modules["web"]["list"],
        toml::Value::from(vec![2, 99, 3])
    );
    let error = files.load("include = 'parts/*.missing'").unwrap_err();
    assert!(
        error.contains("*.missing") && error.contains("no matches"),
        "{error}"
    );
}

#[test]
fn duplicate_scalars_and_type_changes_are_rejected_in_both_orders() {
    let files = Files::new();
    files.write("part.toml", "limit = 1");
    for value in ["1", "2", "[]", "{}", "{ child = 2 }"] {
        for text in [
            format!("limit = {value}\ninclude = 'part.toml'"),
            format!("include = 'part.toml'\nlimit = {value}"),
        ] {
            let error = files.load(&format!("[modules.web]\n{text}")).unwrap_err();
            assert!(
                error.contains("limit") && error.contains("conflict"),
                "{error}"
            );
        }
    }
}

#[test]
fn invalid_directives_and_bad_nested_inputs_report_the_source() {
    let files = Files::new();
    files.write("good.toml", "");
    for value in [
        "1",
        "[]",
        "['good.toml', false]",
        "''",
        "[' ']",
        "{ path = 'a' }",
    ] {
        let error = files
            .load(&format!("[modules.demo]\ninclude = {value}"))
            .unwrap_err();
        assert!(
            error.contains("include") && error.contains("main.toml"),
            "{error}"
        );
    }
    files.write("a.toml", "include = 'bad.toml'");
    for bad in [None, Some("value = ["), Some("include = 'main.toml'")] {
        if let Some(text) = bad {
            files.write("bad.toml", text);
        }
        let error = files.load("include = 'a.toml'").unwrap_err();
        for name in ["main.toml", "a.toml", "bad.toml"] {
            assert!(error.contains(name), "{error}");
        }
        if bad.is_some_and(|text| text.contains("include")) {
            assert!(error.contains("cycle"), "{error}");
        }
    }
}

#[test]
fn cycles_use_the_open_file_identity() {
    let files = Files::new();
    let main = files.write("main.toml", "include = 'alias.toml'");
    fs::hard_link(&main, files.0.join("alias.toml")).unwrap();
    let error = Config::load(main).unwrap_err();
    assert!(
        error.contains("cycle") && error.contains("alias.toml"),
        "{error}"
    );
}

#[test]
fn repeated_files_are_charged_against_both_budgets() {
    let files = Files::new();
    files.write("empty.toml", "");
    let load = |n| files.load(&format!("include = {:?}", vec!["empty.toml"; n]));
    load(1024).unwrap();
    assert!(load(1025).unwrap_err().contains("1024"));
    files.write("empty.toml", &format!("#{}", "x".repeat(4 * 1024 * 1024)));
    let error = load(2).unwrap_err();
    assert!(error.contains("8 MiB"), "{error}");
}

#[test]
fn file_nesting_limit_is_independent_of_expanded_table_depth() {
    let files = Files::new();
    for i in 1..32 {
        files.write(&format!("{i}.toml"), &format!("include = '{}.toml'", i + 1));
    }
    files.write("32.toml", "[process]\nworkers = 4");
    let main = "include = '1.toml'";
    assert_eq!(files.load(main).unwrap().process.workers, 4);
    files.write("32.toml", "include = '33.toml'");
    files.write("33.toml", "");
    assert!(files.load(main).unwrap_err().contains("32"));
    let deep = format!("[{}child]\ninclude = '2.toml'", "a.".repeat(33));
    files.write("1.toml", &deep);
    files.write("2.toml", &format!("{}v = 1", "b.".repeat(34)));
    let error = files
        .load("[modules.demo]\ninclude = '1.toml'")
        .unwrap_err();
    assert!(error.contains("depth"), "{error}");
}

#[cfg(unix)]
#[test]
fn core_and_module_expansion_use_the_same_release_until_reload() {
    use super::ConfigSource;
    use crate::module::Module;
    use std::io::Read;
    use std::os::unix::fs::symlink;
    use std::path::Path;
    use std::sync::Arc;

    struct Switch(PathBuf);
    impl Module for Switch {
        fn name(&self) -> &str {
            "demo"
        }

        fn expand_config(
            &self,
            config: &mut toml::Value,
            directory: &Path,
        ) -> Result<Vec<ConfigSource>, String> {
            // Switch the release exactly between core expansion and the
            // custom module's read. Neither should follow the new link yet.
            assert!(config.get("include").is_none());
            symlink("second", self.0.join("next")).unwrap();
            fs::rename(self.0.join("next"), self.0.join("current")).unwrap();
            let (mut file, source) = ConfigSource::open(&directory.join("name")).unwrap();
            let mut name = String::new();
            file.read_to_string(&mut name).unwrap();
            assert_eq!(config["release"].as_str(), Some(name.as_str()));
            Ok(vec![source])
        }
    }
    let files = Files::new();
    let target = files.write(
        "outside.toml",
        "[modules.demo]\ninclude = 'sub/config.toml'",
    );
    for release in ["first", "second"] {
        files.write(&format!("{release}/name"), release);
        files.write(
            &format!("{release}/sub/config.toml"),
            &format!("release = '{release}'"),
        );
        symlink(&target, files.0.join(release).join("main.toml")).unwrap();
    }
    symlink("first", files.0.join("current")).unwrap();
    let mut registry = Registry::new();
    registry
        .register(Arc::new(Switch(files.0.clone())))
        .unwrap();
    for expected in ["first", "second"] {
        let (config, _, sources) =
            crate::check_with_sources(&files.0.join("current/main.toml"), &registry).unwrap();
        assert_eq!(config.modules["demo"]["release"].as_str(), Some(expected));
        assert_eq!(sources.len(), 3);
    }
}

#[test]
fn reserved_key_cannot_name_an_implicit_or_explicit_table() {
    let files = Files::new();
    for invalid in [
        "options = { include.path = 'bad.toml' }",
        "include.path = 'bad.toml'",
        "[modules.demo.include]",
        "[[modules.demo.include]]",
    ] {
        let error = files
            .load(&format!("[modules.demo]\n{invalid}"))
            .unwrap_err();
        assert!(error.contains("include"), "{error}");
    }
}

#[test]
fn single_file_diagnostics_keep_the_original_position() {
    let files = Files::new();
    let error = files
        .load("# include in a comment\n[process]\nworkers = 'wrong'")
        .unwrap_err();
    assert!(
        error.contains("line 3") && error.contains("workers"),
        "{error}"
    );
}

#[test]
fn glob_patterns_are_only_allowed_in_the_final_filename() {
    let files = Files::new();
    files.write("parts/a.toml", "[process]\nworkers = 4");
    for pattern in ["parts/*.toml/", "parts/*.toml/.", "p*rts/a.toml"] {
        let error = files.load(&format!("include = '{pattern}'")).unwrap_err();
        assert!(error.contains("file name"), "{error}");
    }
}

#[test]
fn single_file_and_merged_configs_share_the_nesting_limit() {
    let files = Files::new();
    let error = files
        .load(&format!("[modules.demo]\n{}x = 1", "a.".repeat(63)))
        .unwrap_err();
    assert!(error.contains("depth"), "{error}");
}

#[cfg(windows)]
#[test]
fn ambiguous_entry_and_include_paths_are_rejected_before_resolution() {
    let files = Files::new();
    for path in [r"C:conf\main.toml", r"\conf\main.toml"] {
        let error = Config::load(path).unwrap_err();
        assert!(error.contains("ambiguous"), "{error}");
        let error = files.load(&format!("include = '{path}'")).unwrap_err();
        assert!(error.contains("ambiguous"), "{error}");
    }
}

#[test]
fn expansion_preserves_explicit_table_headers_before_later_children() {
    let files = Files::new();
    files.write("empty.toml", "");
    // The toml Value visitor uses the first map key to identify a datetime.
    // Delaying "options" until its first child would turn this entire
    // table into a datetime and lose the nested options.
    let text = r#"
        [modules.demo.options]
        [modules.demo]
        '$__toml_private_datetime' = '2010-11-10'
        [modules.demo.options.nested]
        value = 1
    "#;
    let standalone = files.load(text).unwrap();
    assert!(standalone.modules["demo"].is_table());
    let merged = files
        .load(&format!("include = 'empty.toml'\n{text}"))
        .unwrap();
    assert_eq!(merged.modules, standalone.modules);
}

#[test]
fn entry_and_child_both_require_a_final_filename() {
    let files = Files::new();
    files.write("part.toml", "process.workers = 1");
    for name in ["part.toml/", "part.toml/."] {
        let error = Config::load(files.0.join(name)).unwrap_err();
        assert!(error.contains("file name"), "{error}");
        let error = files.load(&format!("include = '{name}'")).unwrap_err();
        assert!(error.contains("file name"), "{error}");
    }
}

#[test]
fn wildcard_matching_counts_unicode_characters_and_respects_case() {
    let files = Files::new();
    for (name, n) in [
        ("甲.toml", 2),
        ("乙.toml", 1),
        ("丙.TOML", 3),
        ("无关.toml", 4),
    ] {
        files.write(&format!("parts/{name}"), &format!("ids = [{n}]"));
    }
    let config = files
        .load("[modules.demo]\ninclude = 'parts/?.toml'")
        .unwrap();
    assert_eq!(config.modules["demo"]["ids"], toml::Value::from(vec![1, 2]));
}

#[cfg(target_os = "linux")]
#[test]
fn glob_never_silently_omits_matching_non_utf8_names() {
    use std::os::unix::ffi::OsStrExt;
    let files = Files::new();
    files.write("parts/a.toml", "process.workers = 1");
    let glob = "include = 'parts/*.toml'";
    fs::write(
        files
            .0
            .join(std::ffi::OsStr::from_bytes(b"parts/other-\xff.txt")),
        "",
    )
    .unwrap();
    files.load(glob).unwrap();
    fs::write(
        files
            .0
            .join(std::ffi::OsStr::from_bytes(b"parts/more-\xff.toml")),
        "",
    )
    .unwrap();
    let error = files.load(glob).unwrap_err();
    assert!(
        error.contains("*.toml") && error.contains("UTF-8"),
        "{error}"
    );
}

#[cfg(unix)]
#[test]
fn a_nested_release_directory_stays_fixed_between_discovery_and_reading() {
    use std::os::unix::fs::symlink;
    let files = Files::new();
    for release in ["first", "second"] {
        files.write(&format!("{release}/main.toml"), "include = 'nested.toml'");
        files.write(
            &format!("{release}/nested.toml"),
            &format!("name = '{release}'"),
        );
    }
    let link = files.0.join("current");
    symlink("first", &link).unwrap();
    let direct = super::paths::resolve(&files.0, "current/main.toml", 2).unwrap();
    let matched = super::paths::resolve(&files.0, "current/*.toml", 2).unwrap();
    symlink("second", files.0.join("next")).unwrap();
    fs::rename(files.0.join("next"), &link).unwrap();
    for entry in direct.iter().chain(&matched) {
        let sibling = entry.parent().unwrap().join("nested.toml");
        assert_eq!(fs::read_to_string(sibling).unwrap(), "name = 'first'");
    }
    let next = files
        .load("[modules.demo]\ninclude = 'current/main.toml'")
        .unwrap();
    assert_eq!(next.modules["demo"]["name"].as_str(), Some("second"));
}

#[test]
fn invalid_list_identifies_the_bad_item_before_opening_other_files() {
    let files = Files::new();
    for bad in ["false", "''", "['nested']"] {
        let error = files
            .load(&format!("include = ['absent.toml', {bad}]"))
            .unwrap_err();
        assert!(error.contains("include[1]"), "{error}");
    }
}
