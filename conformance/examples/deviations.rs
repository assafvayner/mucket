//! Writes `DEVIATIONS.md` from the operation table, `conformance/cases.toml` and
//! `conformance/design-deviations.toml`.
//!
//!   cargo run -p conformance --example deviations              regenerate the file
//!   (equivalently: REGEN_DEVIATIONS=1 cargo test -p conformance --test coverage deviations_md_is_current)
//!   cargo run -p conformance --example deviations -- --check   exit 1 when it is stale

use std::process::ExitCode;

use conformance::deviations::{current, path};

const STALE: &str = "DEVIATIONS.md is stale: run cargo run -p conformance --example deviations";
const USAGE: &str = "usage: cargo run -p conformance --example deviations [-- --check]";

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let path = path();
    match args.as_slice() {
        [] => match std::fs::write(&path, current()) {
            Ok(()) => {
                println!("wrote DEVIATIONS.md");
                ExitCode::SUCCESS
            }
            Err(e) => {
                eprintln!("{}: {e}", path.display());
                ExitCode::FAILURE
            }
        },
        [flag] if flag == "--check" => match std::fs::read_to_string(&path) {
            Ok(text) if text == current() => ExitCode::SUCCESS,
            _ => {
                eprintln!("{STALE}");
                ExitCode::FAILURE
            }
        },
        _ => {
            eprintln!("{USAGE}");
            ExitCode::from(2)
        }
    }
}
