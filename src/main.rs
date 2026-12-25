//! pointsman: a CloudEvents router. Nothing is routed yet; see the README for the plan.

use std::process::ExitCode;

fn main() -> ExitCode {
    match std::env::args().nth(1).as_deref() {
        Some("--version" | "-V") => {
            println!("pointsman {}", env!("CARGO_PKG_VERSION"));
            ExitCode::SUCCESS
        }
        _ => {
            eprintln!("pointsman does not route events yet; see the README");
            ExitCode::FAILURE
        }
    }
}
