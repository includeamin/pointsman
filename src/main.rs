//! pointsman: a CloudEvents router. It can check a config; it does not route yet.

use std::process::ExitCode;

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    match args[..] {
        ["--version" | "-V"] => {
            println!("pointsman {}", env!("CARGO_PKG_VERSION"));
            ExitCode::SUCCESS
        }
        ["check", path] => check(path),
        _ => {
            eprintln!("usage: pointsman check <config.yaml> | pointsman --version");
            ExitCode::from(2)
        }
    }
}

fn check(path: &str) -> ExitCode {
    let loaded = std::fs::read_to_string(path)
        .map_err(|error| error.to_string())
        .and_then(|text| {
            pointsman::config::load(&text, &|name| std::env::var(name).ok())
                .map_err(|errors| errors.to_string())
        });
    match loaded {
        Ok(config) => {
            let count =
                |n: usize, what: &str| format!("{n} {what}{}", if n == 1 { "" } else { "s" });
            println!(
                "ok: {}, {}",
                count(config.destinations.len(), "destination"),
                count(config.routes.len(), "route")
            );
            ExitCode::SUCCESS
        }
        Err(problems) => {
            eprintln!("{path}:\n{problems}");
            ExitCode::FAILURE
        }
    }
}
