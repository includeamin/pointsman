//! Loading and validating the config file.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

use serde::Deserialize;

use crate::route::{Pattern, Route};

#[derive(Debug, Clone)]
pub struct Config {
    pub server: Server,
    pub storage: Storage,
    pub destinations: BTreeMap<String, Destination>,
    pub routes: Vec<Route>,
}

#[derive(Debug, Clone)]
pub struct Server {
    pub listen: std::net::SocketAddr,
    pub max_event_size: u64,
    pub bearer_token: Option<String>,
    pub watch_config: bool,
}

#[derive(Debug, Clone)]
pub struct Storage {
    pub path: PathBuf,
    pub max_disk: u64,
    pub durability: Durability,
    pub group_commit_wait: Duration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Durability {
    Fsync,
    Interval,
}

#[derive(Debug, Clone)]
pub struct Destination {
    pub url: http::Uri,
    pub concurrency: u32,
    pub timeout: Duration,
    pub retry: Retry,
    pub on_failure: OnFailure,
    /// The most bytes its dead letters may take. The oldest are discarded to stay under it.
    pub dead_letter_max_size: Option<u64>,
    pub headers: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Retry {
    pub max_attempts: u32,
    pub backoff: Duration,
    pub max_backoff: Duration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OnFailure {
    DeadLetter,
    Drop,
}

/// Everything wrong with a config, one message per problem.
#[derive(Debug)]
pub struct Errors(pub Vec<String>);

impl std::fmt::Display for Errors {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0.join("\n"))
    }
}

impl std::error::Error for Errors {}

// The file as written. Values stay strings here so that `${...}` can stand in for them.

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct File {
    #[serde(default)]
    server: ServerFile,
    #[serde(default)]
    storage: StorageFile,
    #[serde(default)]
    defaults: Overrides,
    destinations: BTreeMap<String, DestinationFile>,
    routes: Vec<RouteFile>,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct ServerFile {
    listen: Option<String>,
    max_event_size: Option<String>,
    auth: Option<AuthFile>,
    #[serde(default)]
    watch_config: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AuthFile {
    bearer_token: String,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct StorageFile {
    path: Option<String>,
    max_disk: Option<String>,
    durability: Option<Durability>,
    group_commit_wait: Option<String>,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct Overrides {
    concurrency: Option<u32>,
    timeout: Option<String>,
    #[serde(default)]
    retry: RetryFile,
    on_failure: Option<OnFailure>,
    dead_letter_max_size: Option<String>,
}

// `Overrides` again plus `url` and `headers`: serde cannot combine `flatten` with
// `deny_unknown_fields`.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DestinationFile {
    url: String,
    concurrency: Option<u32>,
    timeout: Option<String>,
    #[serde(default)]
    retry: RetryFile,
    on_failure: Option<OnFailure>,
    dead_letter_max_size: Option<String>,
    #[serde(default)]
    headers: BTreeMap<String, String>,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct RetryFile {
    max_attempts: Option<u32>,
    backoff: Option<String>,
    max_backoff: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RouteFile {
    #[serde(rename = "match")]
    matches: BTreeMap<String, String>,
    to: Vec<String>,
    #[serde(default)]
    fallback: bool,
}

/// Parses and validates `text`, resolving `${NAME}` with `env`.
///
/// A syntax error or unknown key is reported alone; problems with values are all
/// reported together.
pub fn load(text: &str, env: &dyn Fn(&str) -> Option<String>) -> Result<Config, Errors> {
    // Snippets would quote the file, which may hold secrets.
    let options = serde_saphyr::options! { with_snippet: false };
    let file: File = serde_saphyr::from_str_with_options(text, options)
        .map_err(|e| Errors(vec![e.to_string()]))?;
    let mut check = Check {
        env,
        errors: Vec::new(),
        smallest_limit: 0,
    };

    let server = check.server(file.server);
    let storage = check.storage(file.storage);

    let builtin = Settings {
        concurrency: 32,
        timeout: Duration::from_secs(5),
        retry: Retry {
            max_attempts: 25,
            backoff: Duration::from_millis(500),
            max_backoff: Duration::from_secs(300),
        },
        on_failure: OnFailure::DeadLetter,
        dead_letter_max_size: None,
    };
    // Each of the two files of dead letters is half the limit and must hold at least two.
    check.smallest_limit = server
        .as_ref()
        .map_or(0, |server| server.max_event_size.saturating_mul(4));
    let defaults = check.settings("defaults", file.defaults, builtin);

    if file.destinations.is_empty() {
        check.fail("destinations", "at least one destination is needed");
    }
    // A destination that fails to load is still a known name to the routes.
    let names: Vec<String> = file.destinations.keys().cloned().collect();
    // Some filesystems ignore case, so these would share a file.
    let mut folded = std::collections::BTreeSet::new();
    for name in &names {
        if !folded.insert(name.to_ascii_lowercase()) {
            check.fail(
                &format!("destinations.{name}"),
                "differs from another name only in case",
            );
        }
    }
    let destinations: BTreeMap<_, _> = file
        .destinations
        .into_iter()
        .filter_map(|(name, raw)| {
            let destination = check.destination(&name, raw, defaults)?;
            Some((name, destination))
        })
        .collect();

    let routes = file
        .routes
        .into_iter()
        .enumerate()
        .map(|(index, raw)| check.route(index, raw))
        .collect::<Vec<_>>();
    for (index, route) in routes.iter().enumerate() {
        for name in &route.to {
            if !names.contains(name) {
                check.fail(
                    &format!("routes[{index}].to"),
                    &format!("no destination `{name}`"),
                );
            }
        }
    }

    match (server, storage) {
        (Some(server), Some(storage)) if check.errors.is_empty() => Ok(Config {
            server,
            storage,
            destinations,
            routes,
        }),
        _ => Err(Errors(check.errors)),
    }
}

#[derive(Clone, Copy)]
struct Settings {
    concurrency: u32,
    timeout: Duration,
    retry: Retry,
    on_failure: OnFailure,
    dead_letter_max_size: Option<u64>,
}

struct Check<'a> {
    env: &'a dyn Fn(&str) -> Option<String>,
    errors: Vec<String>,
    /// The least `dead_letter_max_size` that can be set.
    smallest_limit: u64,
}

impl Check<'_> {
    fn fail(&mut self, field: &str, problem: &str) {
        self.errors.push(format!("{field}: {problem}"));
    }

    /// `value` with every `${...}` replaced. Replacements are not expanded again.
    fn text(&mut self, field: &str, value: &str) -> Option<String> {
        match interpolate(value, self.env) {
            Ok(text) => Some(text),
            Err(problem) => {
                self.fail(field, &problem);
                None
            }
        }
    }

    /// Reads an optional value with `parse`, giving `default` when it is absent.
    fn value<T>(
        &mut self,
        field: &str,
        value: Option<String>,
        default: T,
        parse: impl Fn(&str) -> Result<T, String>,
    ) -> T {
        let Some(text) = value.and_then(|value| self.text(field, &value)) else {
            return default;
        };
        parse(&text).unwrap_or_else(|problem| {
            self.fail(field, &problem);
            default
        })
    }

    fn server(&mut self, raw: ServerFile) -> Option<Server> {
        let listen = self.value(
            "server.listen",
            raw.listen,
            std::net::SocketAddr::from(([0, 0, 0, 0], 8080)),
            |text| {
                text.parse()
                    .map_err(|_| format!("`{text}` is not an address and port"))
            },
        );
        let max_event_size =
            self.value("server.max_event_size", raw.max_event_size, 64 * 1024, size);
        let bearer_token = match raw.auth {
            Some(auth) => {
                let token = self.text("server.auth.bearer_token", &auth.bearer_token)?;
                if token.is_empty() {
                    self.fail("server.auth.bearer_token", "must not be empty");
                }
                Some(token)
            }
            None => None,
        };
        Some(Server {
            listen,
            max_event_size,
            bearer_token,
            watch_config: raw.watch_config,
        })
    }

    fn storage(&mut self, raw: StorageFile) -> Option<Storage> {
        let path = self.value(
            "storage.path",
            raw.path,
            "/var/lib/pointsman".into(),
            |text| Ok(PathBuf::from(text)),
        );
        Some(Storage {
            path,
            max_disk: self.value("storage.max_disk", raw.max_disk, 2 << 30, size),
            durability: raw.durability.unwrap_or(Durability::Fsync),
            group_commit_wait: self.value(
                "storage.group_commit_wait",
                raw.group_commit_wait,
                Duration::from_millis(2),
                duration,
            ),
        })
    }

    fn settings(&mut self, at: &str, raw: Overrides, base: Settings) -> Settings {
        let concurrency = raw.concurrency.unwrap_or(base.concurrency);
        if concurrency == 0 {
            self.fail(&format!("{at}.concurrency"), "must be at least 1");
        }
        let field = format!("{at}.timeout");
        let timeout = self.value(&field, raw.timeout, base.timeout, duration);
        if timeout.is_zero() {
            self.fail(&field, "must be longer than zero");
        }
        let max_attempts = raw.retry.max_attempts.unwrap_or(base.retry.max_attempts);
        if max_attempts == 0 {
            self.fail(&format!("{at}.retry.max_attempts"), "must be at least 1");
        }
        let backoff = self.value(
            &format!("{at}.retry.backoff"),
            raw.retry.backoff,
            base.retry.backoff,
            duration,
        );
        let field = format!("{at}.retry.max_backoff");
        let max_backoff = self.value(
            &field,
            raw.retry.max_backoff,
            base.retry.max_backoff,
            duration,
        );
        if backoff > max_backoff {
            self.fail(&field, "must not be shorter than backoff");
        }
        let field = format!("{at}.dead_letter_max_size");
        // Inherited values were checked where they were written.
        let dead_letter_max_size = match raw.dead_letter_max_size {
            None => base.dead_letter_max_size,
            Some(value) => {
                let limit = self.value(&field, Some(value), u64::MAX, size);
                if limit < self.smallest_limit {
                    let problem = "must be at least four times server.max_event_size";
                    self.fail(&field, problem);
                }
                Some(limit)
            }
        };
        Settings {
            dead_letter_max_size,
            concurrency,
            timeout,
            retry: Retry {
                max_attempts,
                backoff,
                max_backoff,
            },
            on_failure: raw.on_failure.unwrap_or(base.on_failure),
        }
    }

    fn destination(
        &mut self,
        name: &str,
        raw: DestinationFile,
        defaults: Settings,
    ) -> Option<Destination> {
        let at = format!("destinations.{name}");
        // Names become file names on disk.
        if name.is_empty()
            || !name
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || "_-".contains(c))
        {
            self.fail(&at, "a name may hold only letters, digits, `_` and `-`");
        }
        let overrides = Overrides {
            concurrency: raw.concurrency,
            timeout: raw.timeout,
            retry: raw.retry,
            on_failure: raw.on_failure,
            dead_letter_max_size: raw.dead_letter_max_size,
        };
        let settings = self.settings(&at, overrides, defaults);
        let mut headers = BTreeMap::new();
        for (header, value) in raw.headers {
            let field = format!("{at}.headers.{header}");
            let framing = ["content-length", "transfer-encoding", "host", "connection"];
            if framing.iter().any(|name| header.eq_ignore_ascii_case(name)) {
                self.fail(&field, "this header is set by pointsman");
            }
            if header.is_empty()
                || !header
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || "!#$%&'*+-.^_`|~".contains(c))
            {
                self.fail(&field, "is not a valid header name");
            }
            let Some(value) = self.text(&field, &value) else {
                continue;
            };
            // The value may be a secret, so it is not repeated in the message.
            if value.chars().any(|c| c.is_control() && c != '\t') {
                self.fail(&field, "the value holds a control character");
            }
            headers.insert(header, value);
        }
        let field = format!("{at}.url");
        let text = self.text(&field, &raw.url)?;
        let url: http::Uri = match text.parse() {
            Ok(url) => url,
            Err(problem) => {
                self.fail(&field, &format!("not a URL: {problem}"));
                return None;
            }
        };
        if url
            .authority()
            .is_some_and(|authority| authority.as_str().contains('@'))
        {
            self.fail(
                &field,
                "must not hold a user name or password; set an authorization header in `headers`",
            );
            return None;
        }
        match url.scheme_str() {
            Some("http" | "https") if url.host().is_some_and(|host| !host.is_empty()) => {}
            Some("http" | "https") | None => {
                self.fail(
                    &field,
                    "needs a scheme and a host, such as http://host/path",
                );
                return None;
            }
            Some(other) => {
                self.fail(&field, &format!("`{other}` is not http or https"));
                return None;
            }
        }
        Some(Destination {
            url,
            concurrency: settings.concurrency,
            timeout: settings.timeout,
            retry: settings.retry,
            on_failure: settings.on_failure,
            dead_letter_max_size: settings.dead_letter_max_size,
            headers,
        })
    }

    fn route(&mut self, index: usize, raw: RouteFile) -> Route {
        if raw.to.is_empty() {
            self.fail(&format!("routes[{index}].to"), "names no destination");
        }
        let mut matches = Vec::new();
        for (name, pattern) in raw.matches {
            let field = format!("routes[{index}].match.{name}");
            let valid = !name.is_empty()
                && name
                    .chars()
                    .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit());
            if !valid || name == "data" {
                self.fail(&field, "is not a CloudEvents attribute name");
            }
            if let Some(pattern) = self.text(&field, &pattern) {
                matches.push((name, Pattern::new(pattern)));
            }
        }
        Route {
            matches,
            to: raw.to,
            fallback: raw.fallback,
        }
    }
}

fn interpolate(value: &str, env: &dyn Fn(&str) -> Option<String>) -> Result<String, String> {
    let mut out = String::new();
    let mut rest = value;
    while let Some(start) = rest.find("${") {
        out.push_str(&rest[..start]);
        let (name, after) = rest[start + 2..]
            .split_once('}')
            .ok_or("`${` is never closed")?;
        match name.strip_prefix("file:") {
            Some(path) => {
                let contents = std::fs::read_to_string(path)
                    .map_err(|problem| format!("cannot read `{path}`: {problem}"))?;
                out.push_str(contents.trim_end_matches(['\r', '\n']));
            }
            None => out.push_str(&env(name).ok_or_else(|| format!("`{name}` is not set"))?),
        }
        rest = after;
    }
    out.push_str(rest);
    Ok(out)
}

/// A number followed by `ms`, `s`, `m` or `h`.
fn duration(text: &str) -> Result<Duration, String> {
    with_unit(
        text,
        &[("ms", 1), ("s", 1000), ("m", 60_000), ("h", 3_600_000)],
    )
    .map(Duration::from_millis)
    .ok_or_else(|| format!("`{text}` is not a duration such as 500ms, 5s or 5m"))
}

/// A positive number followed by `B`, `KiB`, `MiB` or `GiB`.
fn size(text: &str) -> Result<u64, String> {
    with_unit(
        text,
        &[
            ("B", 1),
            ("KiB", 1 << 10),
            ("MiB", 1 << 20),
            ("GiB", 1 << 30),
        ],
    )
    .filter(|bytes| *bytes > 0)
    .ok_or_else(|| format!("`{text}` is not a size such as 64KiB or 2GiB"))
}

fn with_unit(text: &str, units: &[(&str, u64)]) -> Option<u64> {
    let digits = text.find(|c: char| !c.is_ascii_digit())?;
    let (number, unit) = text.split_at(digits);
    let (_, scale) = units.iter().find(|(name, _)| *name == unit)?;
    number.parse::<u64>().ok()?.checked_mul(*scale)
}
