//! Explicit, ordered application assembly, without linking core or business crates.
mod generate;
mod input;
pub use generate::{Generated, generate};
pub use input::{Action, Assembly, ModuleSource, Options, Registration, parse_arguments, resolve};
use std::ffi::OsString;
use std::io::{self, BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode, Stdio};

#[cfg(test)]
mod cargo_output_tests;

/// Consume Cargo messages, preserving ordinary stdout and rendered diagnostics.
/// Only the selected application manifest can report an application executable.
fn cargo_messages(
    mut reader: impl BufRead,
    output: &mut impl Write,
    diagnostics: &mut impl Write,
    manifest: &Path,
) -> io::Result<Vec<PathBuf>> {
    let expected_manifest = manifest.canonicalize()?;
    let mut artifacts = Vec::new();
    let mut line = Vec::new();
    loop {
        line.clear();
        if reader.read_until(b'\n', &mut line)? == 0 {
            break;
        }
        let message = serde_json::from_slice::<serde_json::Value>(&line).ok();
        match message
            .as_ref()
            .and_then(|m| m.get("reason"))
            .and_then(|r| r.as_str())
        {
            Some("compiler-artifact") => {
                let message = message.as_ref().unwrap();
                let target = &message["target"];
                let application = target["name"].as_str() == Some("aeg-maia")
                    && target["kind"]
                        .as_array()
                        .is_some_and(|kinds| kinds.iter().any(|kind| kind.as_str() == Some("bin")))
                    && message["manifest_path"]
                        .as_str()
                        .and_then(|p| Path::new(p).canonicalize().ok())
                        .as_ref()
                        == Some(&expected_manifest);
                if application {
                    if let Some(executable) = message["executable"].as_str() {
                        let path = PathBuf::from(executable);
                        if !artifacts.contains(&path) {
                            artifacts.push(path);
                        }
                    }
                }
            }
            Some("compiler-message") => {
                if let Some(rendered) = message
                    .as_ref()
                    .and_then(|m| m["message"]["rendered"].as_str())
                {
                    diagnostics.write_all(rendered.as_bytes())?;
                } else {
                    output.write_all(&line)?;
                }
            }
            Some("build-finished" | "build-script-executed") => {}
            _ => output.write_all(&line)?,
        }
    }
    output.flush()?;
    diagnostics.flush()?;
    Ok(artifacts)
}

fn failure_code(status: std::process::ExitStatus) -> ExitCode {
    ExitCode::from(
        status
            .code()
            .and_then(|n| u8::try_from(n).ok())
            .filter(|n| *n != 0)
            .unwrap_or(1),
    )
}

pub fn run(args: impl IntoIterator<Item = OsString>) -> Result<ExitCode, String> {
    let options = parse_arguments(args)?;
    if options.action == Action::Help {
        println!("{}", input::HELP);
        return Ok(ExitCode::SUCCESS);
    }
    let assembly = resolve(&options)?;
    let generated = generate(&options, &assembly)?;
    println!("project: {}", generated.directory.display());
    if options.action == Action::Generate {
        return Ok(ExitCode::SUCCESS);
    }
    let manifest = generated.directory.join("Cargo.toml");
    let cargo = std::env::var_os("CARGO").unwrap_or_else(|| OsString::from("cargo"));
    let mut command = Command::new(cargo);
    command
        .arg(if options.action == Action::Check {
            "check"
        } else {
            "build"
        })
        .arg("--manifest-path")
        .arg(&manifest)
        .arg("--target-dir")
        .arg(generated.directory.join("target"))
        .arg("--bin")
        .arg("aeg-maia")
        .arg("--message-format=json-render-diagnostics")
        .stdin(Stdio::inherit())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit());
    if options.release {
        command.arg("--release");
    }
    if options.locked {
        command.arg("--locked");
    }
    if options.offline {
        command.arg("--offline");
    }
    if let Some(target) = &options.target {
        command.arg("--target").arg(target);
    }
    let mut child = command
        .spawn()
        .map_err(|e| format!("cannot execute cargo: {e}"))?;
    // Always reap Cargo before releasing Generated's lock, including I/O failures.
    // Dropping the reader on an error closes its pipe instead of leaving Cargo blocked.
    let messages = {
        let reader = BufReader::new(child.stdout.take().expect("piped Cargo stdout"));
        cargo_messages(
            reader,
            &mut io::stdout().lock(),
            &mut io::stderr().lock(),
            &manifest,
        )
    };
    let status = child
        .wait()
        .map_err(|e| format!("cannot wait for cargo: {e}"))?;
    if !status.success() {
        eprintln!("maia-build: cargo exited with {status}");
        return Ok(failure_code(status));
    }
    let artifacts = messages.map_err(|e| format!("cannot read/forward Cargo output: {e}"))?;
    if options.action == Action::Build {
        if artifacts.is_empty() {
            return Err("Cargo succeeded but reported no aeg-maia application executable".into());
        }
        for artifact in artifacts {
            if !artifact.is_file() {
                return Err(format!(
                    "Cargo reported missing executable {}",
                    artifact.display()
                ));
            }
            println!("artifact: {}", artifact.display());
        }
    }
    Ok(ExitCode::SUCCESS)
}
