use std::process::ExitCode;

fn main() -> ExitCode {
    match maia_build::run(std::env::args_os().skip(1)) {
        Ok(code) => code,
        Err(error) => {
            eprintln!("maia-build: {error}");
            ExitCode::FAILURE
        }
    }
}
