//! pointsman: a CloudEvents router. It accepts events, stores them and delivers them.

use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use tokio::signal::unix::{signal, SignalKind};

use pointsman::config::Config;
use pointsman::delivery::{self, Delivery};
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

/// How often a watched config file is looked at. A change is applied once it reads the same
/// twice, so that a file is not loaded half written.
const WATCH_EVERY: Duration = Duration::from_secs(1);

fn read(path: &str) -> Result<String, String> {
    std::fs::read_to_string(path).map_err(|error| format!("{path}: {error}"))
}

fn parse(path: &str, text: &str) -> Result<Config, String> {
    pointsman::config::load(text, &|name| std::env::var(name).ok())
        .map_err(|problems| format!("{path}:\n{problems}"))
}

fn load(path: &str) -> Result<Config, String> {
    parse(path, &read(path)?)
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
    let text = read(path)?;
    let config = parse(path, &text)?;
    let log = Log::open(Options::new(&config.storage)).map_err(|error| error.to_string())?;
    let runtime = tokio::runtime::Runtime::new().map_err(|error| error.to_string())?;
    runtime.block_on(async {
        let config = Arc::new(Live::new(config));
        let log = Arc::new(log);
        // Bound first, so that nothing is delivered if the address is taken.
        let server = Server::bind(config.clone(), log.clone())
            .await
            .map_err(|error| format!("cannot listen: {error}"))?;
        let delivery = delivery::start(config.clone(), log, drop_removed)
            .map_err(|error| error.to_string())?;
        // Installed before saying we are listening; until then a hang-up ends the process.
        let hang_up = signal(SignalKind::hangup()).map_err(|error| error.to_string())?;
        let address = server.local_addr().map_err(|error| error.to_string())?;
        eprintln!("listening on {address}");
        tokio::spawn(server.run());
        reload_when_asked(path, text, &config, delivery, hang_up).await;
        Ok(())
    })
}

/// Reloads on `SIGHUP`, and when the file changes if `server.watch_config` is set. Never returns.
async fn reload_when_asked(
    path: &str,
    mut applied: String,
    config: &Live<Config>,
    mut delivery: Delivery,
    mut hang_up: tokio::signal::unix::Signal,
) {
    let mut tick = tokio::time::interval(WATCH_EVERY);
    let mut changed: Option<String> = None;
    loop {
        let text = tokio::select! {
            Some(()) = hang_up.recv() => read(path),
            _ = tick.tick() => {
                if !config.get().server.watch_config {
                    continue;
                }
                // A file that is missing for a moment is being replaced.
                let Ok(text) = read(path) else { continue };
                if text == applied {
                    changed = None;
                    continue;
                }
                if changed.as_ref() != Some(&text) {
                    changed = Some(text);
                    continue;
                }
                Ok(text)
            }
        };
        changed = None;
        let outcome = match text {
            Ok(text) => {
                // Remembered even if refused, so that the refusal is reported once.
                applied = text;
                match parse(path, &applied) {
                    Ok(new) => delivery.reload(new).await,
                    Err(problem) => Err(problem),
                }
            }
            Err(problem) => Err(problem),
        };
        match outcome {
            Ok(()) => eprintln!("reloaded the config"),
            Err(problem) => eprintln!("reload refused, keeping the old config:\n{problem}"),
        }
    }
}
