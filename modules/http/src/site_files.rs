//! Resolve site files once, before listener planning and the worker snapshot.
//! Each file contains exactly one site. Nested includes are not part of its schema.

use crate::config::MAX_SITES;
use aeg_maia::config::ConfigSource;
use std::io::Read;
use std::path::Path;
use toml::Value;

const MAX_SITE_FILE_BYTES: u64 = 8 * 1024 * 1024;

pub(super) fn expand(value: &mut Value, directory: &Path) -> Result<Vec<ConfigSource>, String> {
    let Some(http) = value.as_table_mut() else {
        return Ok(Vec::new());
    };
    let Some(files) = http.remove("site_files") else {
        return Ok(Vec::new());
    };
    let files = files
        .as_array()
        .ok_or("HTTP site_files must be an array of paths")?;
    let sites = http
        .entry("sites")
        .or_insert_with(|| Value::Array(Vec::new()))
        .as_array_mut()
        .ok_or("HTTP sites must be an array of tables")?;
    if sites.len() + files.len() > MAX_SITES {
        return Err(format!(
            "HTTP sites and site_files must not exceed {MAX_SITES} sites"
        ));
    }
    let mut inputs = Vec::with_capacity(files.len());
    let mut remaining = MAX_SITE_FILE_BYTES;
    for (index, file) in files.iter().enumerate() {
        let name = file
            .as_str()
            .filter(|s| !s.trim().is_empty())
            .ok_or_else(|| format!("HTTP site_files[{index}] must be a nonempty path"))?;
        let path = directory.join(name);
        let read_error = |e| format!("read HTTP site {}: {e}", path.display());
        let (file, source) = ConfigSource::open(&path).map_err(read_error)?;
        let mut text = String::new();
        let bytes = file
            .take(remaining + 1)
            .read_to_string(&mut text)
            .map_err(read_error)?;
        remaining = remaining
            .checked_sub(bytes as u64)
            .ok_or("HTTP site_files exceed the combined 8 MiB limit")?;
        let table = toml::from_str::<toml::Table>(&text)
            .map_err(|e| format!("parse HTTP site {}: {e}", path.display()))?;
        sites.push(Value::Table(table));
        inputs.push(source);
    }
    Ok(inputs)
}

#[cfg(test)]
mod tests {
    use crate::{HttpConfig, HttpModule};
    use aeg_maia::module::{Module, Registry};
    use std::fs;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Directory(PathBuf);
    impl Directory {
        fn new() -> Self {
            static SERIAL: AtomicUsize = AtomicUsize::new(0);
            let path = std::env::temp_dir().join(format!(
                "maia-sites-{}-{}",
                std::process::id(),
                SERIAL.fetch_add(1, Ordering::Relaxed)
            ));
            fs::create_dir(&path).unwrap();
            Self(path)
        }
    }
    impl Drop for Directory {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[cfg(unix)]
    #[test]
    fn switching_the_entry_directory_cannot_mix_two_releases() {
        use std::os::unix::fs::symlink;

        // Simulate an atomic release change exactly between reading the main
        // TOML and expanding HTTP. No sleeps or racing threads are needed.
        struct Switch(PathBuf);
        impl Module for Switch {
            fn name(&self) -> &str {
                "switch"
            }
            fn expand_config(
                &self,
                _: &mut toml::Value,
                _: &std::path::Path,
            ) -> Result<Vec<super::ConfigSource>, String> {
                let root = &self.0;
                symlink("second", root.join("next")).unwrap();
                fs::rename(root.join("next"), root.join("current")).unwrap();
                Ok(Vec::new())
            }
        }
        let temp = Directory::new();
        let main = temp.0.join("current/main.toml");
        for (workers, release) in [(1, "first"), (2, "second")] {
            let dir = temp.0.join(release);
            fs::create_dir(&dir).unwrap();
            let text = format!(
                "[process]\nworkers = {workers}\n[modules.switch]\n[modules.http]\nsite_files = ['site.toml']"
            );
            // Site paths are relative to the entry directory even when
            // main.toml itself is a symlink pointing outside that directory.
            let target = temp.0.join(format!("{release}.toml"));
            fs::write(&target, text).unwrap();
            symlink(target, dir.join("main.toml")).unwrap();
            fs::write(
                dir.join("site.toml"),
                format!("server_names = ['{release}.test']"),
            )
            .unwrap();
        }
        symlink("first", temp.0.join("current")).unwrap();
        let mut registry = Registry::new();
        registry
            .register(std::sync::Arc::new(Switch(temp.0.clone())))
            .unwrap();
        crate::register(&mut registry).unwrap();
        for (workers, host) in [(1, "first.test"), (2, "second.test")] {
            let snapshot = aeg_maia::check(&main, &registry).unwrap();
            assert_eq!(snapshot.process.workers, workers);
            let http = HttpConfig::parse(snapshot.modules.get("http")).unwrap();
            assert_eq!(http.sites[0].server_names, [host]);
        }
    }

    #[test]
    fn check_freezes_site_files_relative_to_the_main_file() {
        let temp = Directory::new();
        let main = temp.0.join("main.toml");
        let mut registry = Registry::new();
        crate::register(&mut registry).unwrap();
        fs::write(
            &main,
            r#"
            [modules.http]
            versions = ["v1", "v2"]
            site_files = ["other.toml"]
            [[modules.http.sites]]
            server_names = ["inline.test"]
        "#,
        )
        .unwrap();
        let site = temp.0.join("other.toml");
        fs::write(
            &site,
            "server_names = ['file.test']\n[[routes]]\nbody = 'first'",
        )
        .unwrap();
        let snapshot = aeg_maia::check(&main, &registry).unwrap();
        let http = &snapshot.modules["http"];
        assert!(http.get("site_files").is_none());
        fs::remove_file(site).unwrap();
        // Worker validation and planning must not reopen a config dependency.
        registry.validate(&snapshot).unwrap();
        let config = HttpConfig::parse(Some(http)).unwrap();
        assert_eq!(config.sites[0].server_names, ["inline.test"]);
        assert_eq!(config.sites[1].routes[0].body, "first");
        assert!(
            aeg_maia::check(&main, &registry)
                .unwrap_err()
                .contains("other.toml")
        );
    }

    #[test]
    fn check_rejects_the_combined_sites_when_the_worker_snapshot_would_overflow() {
        let temp = Directory::new();
        let main = temp.0.join("main.toml");
        let mut registry = Registry::new();
        crate::register(&mut registry).unwrap();
        let files: Vec<_> = (0..5).map(|i| format!("{i}.toml")).collect();
        fs::write(&main, format!("[modules.http]\nsite_files = {files:?}")).unwrap();
        for file in files {
            let site = format!(
                "server_names = ['{file}']\n[[routes]]\nbody = '{}'",
                "x".repeat(60 * 1024)
            );
            fs::write(temp.0.join(file), site).unwrap();
        }
        let error = aeg_maia::check(&main, &registry).unwrap_err();
        assert!(
            error.contains("snapshot") && error.contains("size limit"),
            "{error}"
        );
    }

    #[test]
    fn site_files_reject_invalid_shapes_duplicates_and_recursive_includes() {
        let temp = Directory::new();
        let module = HttpModule::new();
        for bad in [
            "site_files = 1",
            "site_files = [1]",
            "site_files = ['']",
            "site_files = []\nsites = {}",
        ] {
            assert!(
                module
                    .expand_config(&mut bad.parse().unwrap(), &temp.0)
                    .is_err(),
                "{bad}"
            );
        }
        for bad in [
            "site_files = ['site.toml']\nserver_names = ['other.test']",
            "server_names = ['SAME.test.']",
            "server_names = ['other.test']\nlisten = []",
        ] {
            fs::write(temp.0.join("site.toml"), bad).unwrap();
            let mut value = "site_files = ['site.toml']\n[[sites]]\nserver_names = ['same.test']"
                .parse()
                .unwrap();
            module.expand_config(&mut value, &temp.0).unwrap();
            assert!(module.validate(Some(&value)).is_err(), "{bad}");
        }
    }
}
