//! pointsman: a CloudEvents router. It accepts events, stores them and delivers them.

use std::process::ExitCode;
use std::sync::Arc;

use pointsman::config::Config;
use pointsman::delivery;
use pointsman::live::Live;
use pointsman::log::{Log, Options};
use pointsman::server::Server;

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    match args[..] {
        ["--version" | "-V"] => {
            println!("pointsman {}", env!("CARGO_PKG_VERSION"));
            ExitCode::SUCCESS
        }
        ["check", path] => check(path),
        ["run", path] => run(path, false),
        ["run", "--drop-removed", path] => run(path, true),
        _ => {
            eprintln!("usage: pointsman run [--drop-removed] <config.yaml> | pointsman check <config.yaml> | pointsman --version");
            ExitCode::from(2)
        }
    }
}

fn load(path: &str) -> Result<Config, String> {
    let text = std::fs::read_to_string(path).map_err(|error| format!("{path}: {error}"))?;
    pointsman::config::load(&text, &|name| std::env::var(name).ok())
        .map_err(|problems| format!("{path}:\n{problems}"))
}

fn check(path: &str) -> ExitCode {
    match load(path) {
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
            eprintln!("{problems}");
            ExitCode::FAILURE
        }
    }
}

fn run(path: &str, drop_removed: bool) -> ExitCode {
    match serve(path, drop_removed) {
        Ok(()) => ExitCode::SUCCESS,
        Err(problem) => {
            eprintln!("{problem}");
            ExitCode::FAILURE
        }
    }
}

fn serve(path: &str, drop_removed: bool) -> Result<(), String> {
    let config = load(path)?;
    let log = Log::open(Options::new(&config.storage)).map_err(|error| error.to_string())?;
    let runtime = tokio::runtime::Runtime::new().map_err(|error| error.to_string())?;
    runtime.block_on(async {
        let config = Arc::new(Live::new(config));
        let log = Arc::new(log);
        // Bound first, so that nothing is delivered if the address is taken.
        let server = Server::bind(config.clone(), log.clone())
            .await
            .map_err(|error| format!("cannot listen: {error}"))?;
        delivery::start(config, log, drop_removed).map_err(|error| error.to_string())?;
        let address = server.local_addr().map_err(|error| error.to_string())?;
        eprintln!("listening on {address}");
        server.run().await;
        Ok(())
    })
}
