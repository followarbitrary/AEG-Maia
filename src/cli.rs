//! Reusable command-line frontend for applications supplying business modules.
//! The factory runs for check, run, or the new master in restart or upgrade.
//! Help, status, both reload commands, reopen, and stop skip registry and configuration setup.
#[cfg(any(target_os = "linux", windows))]
mod status;

use crate::module::Registry;
use std::env;
use std::ffi::OsString;
use std::path::PathBuf;

const HELP: &str = "aeg-maia - foreground modular worker runtime

USAGE:
  aeg-maia run [-c PATH]
  aeg-maia check [-c PATH]
  aeg-maia status [-p PIDFILE] [--json]
  aeg-maia -s reload|reload-if-changed|reopen|stop|restart [-c PATH] [-p PIDFILE]
  aeg-maia -s upgrade [-c PATH] [-p PIDFILE]  (TCP and UDP/QUIC)
  aeg-maia --help

OPTIONS:
  -c PATH      Configuration file (default: maia.toml)
  -p PIDFILE   Control target, relative to the current directory
               (default: aeg-maia.pid); not accepted by run or check
  --json       Output status as JSON (default: master and worker tables)
  -h, --help   Show this help

CONTROL (Linux and Windows):
  reload             Reload even if the TOML files are unchanged (e.g. new TLS keys)
  reload-if-changed  Reload only if TOML contents or include matches changed
  reopen             Reopen log files without reloading or replacing workers
  stop               Gracefully drain every generation
  restart            Stop, wait for exit, then run in this foreground process.
                     -p selects the old master.
  upgrade            Run this binary as the new foreground master.
                     Keep the PID file, TCP/UDP addresses and UDP module names.
                     Old workers drain accepted connections and QUIC streams.
                     Compatible upgrades retain shared memory and managed UDP
                     sessions. Keep memory budgets and UDP plans unchanged.
                     Legacy masters cannot transfer shared state.

Both reload commands and reopen are asynchronous. Reopen uses the current log paths.
Run, check, restart and upgrade use -c. For upgrade, -p must point to the
configured process.pid_file. Relative PID paths use the current
directory. Run and control require Linux or Windows.
";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Action {
    Help,
    Run,
    Check,
    Status,
    Reload,
    ReloadIfChanged,
    Reopen,
    Stop,
    Restart,
    Upgrade,
}

#[derive(Debug)]
struct Arguments {
    action: Action,
    config: PathBuf,
    pid_file: PathBuf,
    json: bool,
}

fn parse_arguments(args: impl IntoIterator<Item = OsString>) -> Result<Arguments, String> {
    let args: Vec<_> = args.into_iter().collect();
    if args.is_empty() || args.iter().any(|arg| arg == "--help" || arg == "-h") {
        return Ok(Arguments {
            action: Action::Help,
            config: "maia.toml".into(),
            pid_file: "aeg-maia.pid".into(),
            json: false,
        });
    }
    let mut action = None;
    let mut config = None;
    let mut pid_file = None;
    let mut json = false;
    let mut args = args.into_iter();
    while let Some(arg) = args.next() {
        match arg.to_str() {
            Some("run") => set_action(&mut action, Action::Run)?,
            Some("check") => set_action(&mut action, Action::Check)?,
            Some("status") => set_action(&mut action, Action::Status)?,
            Some("--json") => {
                if json {
                    return Err("--json may only be supplied once".into());
                }
                json = true;
            }
            Some("-s") => {
                let command = match args.next().as_deref().and_then(|arg| arg.to_str()) {
                    Some("reload") => Action::Reload,
                    Some("reload-if-changed") => Action::ReloadIfChanged,
                    Some("reopen") => Action::Reopen,
                    Some("stop") => Action::Stop,
                    Some("restart") => Action::Restart,
                    Some("upgrade") => Action::Upgrade,
                    _ => {
                        return Err(
                            "-s requires reload, reload-if-changed, reopen, stop, restart, or upgrade"
                                .into(),
                        );
                    }
                };
                set_action(&mut action, command)?;
            }
            Some("-c") => {
                if config.is_some() {
                    return Err("-c may only be supplied once".into());
                }
                config = Some(PathBuf::from(args.next().ok_or("-c requires a path")?));
            }
            Some("-p") => {
                if pid_file.is_some() {
                    return Err("-p may only be supplied once".into());
                }
                pid_file = Some(PathBuf::from(args.next().ok_or("-p requires a path")?));
            }
            _ => return Err(format!("unknown argument: {}", arg.to_string_lossy())),
        }
    }
    let action = action.ok_or(
        "expected run, check, status, or -s reload|reload-if-changed|reopen|stop|restart|upgrade",
    )?;
    if json && action != Action::Status {
        return Err("--json is only supported by status".into());
    }
    if pid_file.is_some() && matches!(action, Action::Run | Action::Check) {
        return Err(
            "-p is only supported for control commands; set process.pid_file for run".into(),
        );
    }
    Ok(Arguments {
        action,
        config: config.unwrap_or_else(|| "maia.toml".into()),
        pid_file: pid_file.unwrap_or_else(|| "aeg-maia.pid".into()),
        json,
    })
}

fn set_action(action: &mut Option<Action>, value: Action) -> Result<(), String> {
    if action.replace(value).is_some() {
        Err("specify exactly one command".into())
    } else {
        Ok(())
    }
}

fn execute(args: Arguments, make_registry: fn() -> Result<Registry, String>) -> Result<(), String> {
    match args.action {
        Action::Help => {
            print!("{HELP}");
            Ok(())
        }
        Action::Check => {
            crate::check(&args.config, &make_registry()?)?;
            println!("ok");
            Ok(())
        }
        Action::Run => {
            #[cfg(any(target_os = "linux", windows))]
            {
                crate::run(&args.config, make_registry()?)
            }
            #[cfg(not(any(target_os = "linux", windows)))]
            {
                Err("Unsupported: run requires Linux or Windows".into())
            }
        }
        Action::Upgrade => {
            #[cfg(any(target_os = "linux", windows))]
            {
                crate::process::upgrade(&args.config, &args.pid_file, make_registry()?)
            }
            #[cfg(not(any(target_os = "linux", windows)))]
            {
                Err("Unsupported: binary upgrade requires Linux or Windows".into())
            }
        }
        Action::Status
        | Action::Reload
        | Action::ReloadIfChanged
        | Action::Reopen
        | Action::Stop
        | Action::Restart => control(args, make_registry),
    }
}

#[cfg(any(target_os = "linux", windows))]
fn control(args: Arguments, make_registry: fn() -> Result<Registry, String>) -> Result<(), String> {
    use crate::process::{self, Control};
    let command = match args.action {
        Action::Status => {
            let snapshot = process::status(&args.pid_file)?;
            return status::print(&snapshot, args.json).map_err(|e| e.to_string());
        }
        Action::Reload => Control::Reload,
        Action::ReloadIfChanged => Control::ReloadIfChanged,
        Action::Reopen => Control::Reopen,
        Action::Stop | Action::Restart => Control::Stop,
        _ => unreachable!("expected a control command"),
    };
    // A restart launches a foreground master. Its workers re-enter the
    // same command line and must never send Stop to that new master.
    #[cfg(windows)]
    if args.action == Action::Restart && process::is_worker() {
        return crate::run(&args.config, make_registry()?);
    }
    // Both reload modes leave configuration reads and validation to the master.
    process::control(&args.pid_file, command)?;
    if args.action == Action::Restart {
        // The persistent pidfile is unlocked only after every old worker exits.
        // A zombie PID can still look alive, and unlinking would create an inode
        // race with a concurrent master; the held file lock is the authority.
        while process::is_master_running(&args.pid_file) {
            std::thread::sleep(std::time::Duration::from_millis(25));
        }
        crate::run(&args.config, make_registry()?)?;
    }
    Ok(())
}

#[cfg(not(any(target_os = "linux", windows)))]
fn control(args: Arguments, make_registry: fn() -> Result<Registry, String>) -> Result<(), String> {
    let _ = (args.pid_file, args.json, make_registry);
    Err("Unsupported: control commands require Linux or Windows".into())
}

/// Run the shared CLI with an inert, fork-safe business-module registry factory.
/// Help, status, stop, reopen, and both reload commands skip the registry factory.
pub fn main(make_registry: fn() -> Result<Registry, String>) -> std::process::ExitCode {
    match parse_arguments(env::args_os().skip(1)).and_then(|args| execute(args, make_registry)) {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("aeg-maia: {error}");
            std::process::ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn parse(args: &[&str]) -> Result<Arguments, String> {
        parse_arguments(args.iter().map(OsString::from))
    }
    #[test]
    fn command_line_defaults_and_restrictions() {
        let args = parse(&["run"]).unwrap();
        assert_eq!(args.action, Action::Run);
        assert_eq!(args.config, PathBuf::from("maia.toml"));
        assert_eq!(
            parse(&["-s", "reload"]).unwrap().pid_file,
            PathBuf::from("aeg-maia.pid")
        );
        assert_eq!(
            parse(&["-s", "restart", "-c", "other.toml", "-p", "old.pid"])
                .unwrap()
                .action,
            Action::Restart
        );
        for args in [
            &["run", "-p", "x"][..],
            &["check", "-p", "x"],
            &["run", "check"],
            &["-s", "unknown"],
            &["-c"],
            &["run", "--wat"],
        ] {
            assert!(parse(args).is_err(), "{args:?}");
        }
        assert_eq!(parse(&["--help"]).unwrap().action, Action::Help);
    }

    #[test]
    fn upgrade_runs_the_new_binary_with_both_paths() {
        let args = parse(&["-s", "upgrade", "-c", "new.toml", "-p", "old.pid"]).unwrap();
        assert_eq!(args.config, PathBuf::from("new.toml"));
        assert_eq!(args.pid_file, PathBuf::from("old.pid"));
        assert!(HELP.contains("-s upgrade"));
        assert!(parse(&["-s", "upgrade", "-s", "stop"]).is_err());
        let result = execute(args, || Err("new binary modules".to_string())).unwrap_err();
        if cfg!(any(target_os = "linux", windows)) {
            assert_eq!(result, "new binary modules");
        } else {
            assert!(result.contains("Unsupported"), "{result}");
        }
    }

    #[test]
    fn conditional_reload_is_a_distinct_control_command() {
        let args = parse(&[
            "-s",
            "reload-if-changed",
            "-p",
            "other.pid",
            "-c",
            "unused.toml",
        ])
        .unwrap();
        assert_eq!(args.action, Action::ReloadIfChanged);
        assert_eq!(args.pid_file, PathBuf::from("other.pid"));
        assert!(parse(&["-s", "reload", "-s", "reload-if-changed"]).is_err());
        for invalid in [&["-s"][..], &["-s", "maybe-reload"], &["-p", "other.pid"]] {
            let error = parse(invalid).unwrap_err();
            assert!(error.contains("reload-if-changed"), "{error}");
        }
    }

    #[test]
    fn status_queries_only_the_pid_target() {
        assert_eq!(
            parse(&["status"]).unwrap().pid_file,
            PathBuf::from("aeg-maia.pid")
        );
        let args = parse(&["status", "-p", "other.pid", "-c", "missing.toml"]).unwrap();
        assert_eq!(args.action, Action::Status);
        assert_eq!(args.pid_file, PathBuf::from("other.pid"));
        let invalid = parse(&["status", "-p", ""]).unwrap();
        execute(invalid, || panic!("status must not construct a registry")).unwrap_err();
        assert!(parse(&["-s", "status"]).is_err());
        assert!(HELP.contains("aeg-maia status"));
        assert!(!HELP.contains("-s status"));
        assert!(parse(&["status", "-s", "stop"]).is_err());
    }

    #[test]
    fn json_is_an_optional_status_flag_only() {
        assert!(!parse(&["status"]).unwrap().json);
        for args in [
            &["status", "--json"][..],
            &["status", "-p", "other.pid", "--json"],
            &["--json", "status", "-p", "other.pid"],
        ] {
            let parsed = parse(args).unwrap();
            assert_eq!(parsed.action, Action::Status);
            assert!(parsed.json);
        }
        for args in [
            &["--json"][..],
            &["status", "--json", "--json"],
            &["check", "--json"],
            &["run", "--json"],
            &["-s", "stop", "--json"],
            &["-s", "status", "--json"],
        ] {
            assert!(parse(args).is_err(), "{args:?}");
        }
        assert!(HELP.contains("--json"));
    }

    #[test]
    fn reopen_targets_the_pid_file_without_loading_modules() {
        let args = parse(&["-s", "reopen", "-p", "other.pid", "-c", "unused.toml"]).unwrap();
        assert_eq!(args.action, Action::Reopen);
        assert_eq!(args.pid_file, PathBuf::from("other.pid"));
        assert!(parse(&["-s", "reopen", "-s", "reload"]).is_err());
        assert!(HELP.contains("reopen"));
        assert!(parse(&["-s", "unknown"]).unwrap_err().contains("reopen"));
        let invalid_target = parse(&["-s", "reopen", "-p", ""]).unwrap();
        execute(invalid_target, || {
            panic!("reopen must not construct a registry")
        })
        .unwrap_err();
    }

    #[test]
    fn help_does_not_construct_a_registry() {
        fn forbidden_factory() -> Result<Registry, String> {
            panic!("help must not construct a registry");
        }
        for args in [&[][..], &["--help"][..], &["-h"][..]] {
            execute(parse(args).unwrap(), forbidden_factory).unwrap();
        }
    }

    #[test]
    fn check_propagates_registry_factory_errors_before_reading_configuration() {
        fn failing_factory() -> Result<Registry, String> {
            Err("business registry failed".into())
        }
        assert_eq!(
            execute(parse(&["check"]).unwrap(), failing_factory).unwrap_err(),
            "business registry failed",
        );
    }

    #[cfg(not(any(target_os = "linux", windows)))]
    #[test]
    fn unsupported_commands_do_not_construct_a_registry() {
        fn forbidden_factory() -> Result<Registry, String> {
            panic!("unsupported commands must not construct a registry");
        }
        for args in [
            &["run"][..],
            &["status"][..],
            &["-s", "reload"][..],
            &["-s", "reload-if-changed"][..],
            &["-s", "stop"][..],
            &["-s", "restart"][..],
        ] {
            assert!(
                execute(parse(args).unwrap(), forbidden_factory)
                    .unwrap_err()
                    .contains("Unsupported")
            );
        }
    }
}
