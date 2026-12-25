use std::time::Duration;

use pointsman::config::{load, Config, Durability, Errors, OnFailure};

const MINIMAL: &str = "
destinations:
  billing: { url: 'http://billing:8000/events' }
routes:
  - match: { type: 'order.*' }
    to: [billing]
";

fn env(name: &str) -> Option<String> {
    (name == "TOKEN").then(|| "s3cret".to_string())
}

fn ok(text: &str) -> Config {
    load(text, &env).unwrap_or_else(|errors| panic!("{errors}"))
}

fn errors(text: &str) -> String {
    match load(text, &env) {
        Ok(_) => panic!("accepted:\n{text}"),
        Err(errors @ Errors(_)) => errors.to_string(),
    }
}

#[test]
fn a_minimal_config_gets_the_documented_defaults() {
    let config = ok(MINIMAL);
    assert_eq!(config.server.listen.to_string(), "0.0.0.0:8080");
    assert_eq!(config.server.max_event_size, 64 * 1024);
    assert_eq!(config.server.bearer_token, None);
    assert!(!config.server.watch_config);
    assert_eq!(config.storage.path.to_str(), Some("/var/lib/pointsman"));
    assert_eq!(config.storage.max_disk, 2 << 30);
    assert_eq!(config.storage.durability, Durability::Fsync);
    assert_eq!(config.storage.group_commit_wait, Duration::from_millis(2));
    let billing = &config.destinations["billing"];
    assert_eq!(billing.concurrency, 32);
    assert_eq!(billing.timeout, Duration::from_secs(5));
    assert_eq!(billing.retry.max_attempts, 25);
    assert_eq!(billing.retry.backoff, Duration::from_millis(500));
    assert_eq!(billing.retry.max_backoff, Duration::from_secs(300));
    assert_eq!(billing.on_failure, OnFailure::DeadLetter);
}

#[test]
fn the_default_retries_ride_out_an_outage_of_about_an_hour() {
    let retry = ok(MINIMAL).destinations["billing"].retry;
    let longest: Duration = (0..retry.max_attempts - 1)
        .map(|n| (retry.backoff * (1 << n.min(20))).min(retry.max_backoff))
        .sum();
    // Each wait is jittered between half and all of its length.
    let average = longest * 3 / 4;
    let minutes = average.as_secs() / 60;
    assert!((55..=65).contains(&minutes), "{minutes} minutes");
}

#[test]
fn a_destination_overrides_the_defaults_field_by_field() {
    let config = ok("
defaults: { concurrency: 8, timeout: 1s, retry: { max_attempts: 3, backoff: 10ms } }
destinations:
  a: { url: 'http://a' }
  b: { url: 'https://b', concurrency: 2, retry: { max_attempts: 7 }, on_failure: drop }
routes: [{ match: {}, to: [a, b] }]
");
    let (a, b) = (&config.destinations["a"], &config.destinations["b"]);
    assert_eq!((a.concurrency, a.retry.max_attempts), (8, 3));
    assert_eq!((b.concurrency, b.retry.max_attempts), (2, 7));
    assert_eq!(b.timeout, Duration::from_secs(1));
    assert_eq!(b.retry.backoff, Duration::from_millis(10));
    assert_eq!(b.on_failure, OnFailure::Drop);
}

#[test]
fn values_come_from_the_environment_and_from_files() {
    let file = std::env::temp_dir().join(format!("pointsman-token-{}", std::process::id()));
    std::fs::write(&file, "from-file\n").unwrap();
    let config = ok(&format!(
        "{MINIMAL}  - match: {{}}\n    to: [billing]\nserver: {{ auth: {{ bearer_token: '${{TOKEN}}' }} }}\n"
    ));
    assert_eq!(config.server.bearer_token.as_deref(), Some("s3cret"));
    let config = ok(&format!(
        "
destinations:
  a: {{ url: 'http://a', headers: {{ Authorization: 'Bearer ${{file:{}}}' }} }}
routes: [{{ match: {{}}, to: [a] }}]
",
        file.display()
    ));
    assert_eq!(
        config.destinations["a"].headers["Authorization"],
        "Bearer from-file"
    );
}

#[test]
fn unset_variables_and_unreadable_files_are_errors() {
    for value in ["${NOPE}", "${file:/no/such/file}", "${unclosed"] {
        let text = format!("{MINIMAL}server: {{ auth: {{ bearer_token: '{value}' }} }}\n");
        assert!(errors(&text).contains("bearer_token"), "{value}");
    }
}

#[test]
fn unknown_keys_and_duplicate_names_are_rejected() {
    assert!(errors(&format!("{MINIMAL}sever: {{}}\n")).contains("sever"));
    assert!(errors(&MINIMAL.replace("url:", "concurency: 1, url:")).contains("concurency"));
    let twice = MINIMAL.replace("routes:", "  billing: { url: 'http://other' }\nroutes:");
    assert!(errors(&twice).contains("billing"));
}

#[test]
fn every_problem_is_reported_at_once() {
    let message = errors(
        "
destinations:
  'bad name': { url: 'ftp://x' }
  b: { url: 'not a url', concurrency: 0, timeout: soon }
routes:
  - match: { Type: x }
    to: [missing]
  - match: {}
    to: []
",
    );
    for expected in [
        "bad name",
        "ftp",
        "b.url",
        "b.concurrency",
        "b.timeout",
        "Type",
        "missing",
        "routes[1].to",
    ] {
        assert!(message.contains(expected), "{expected} not in:\n{message}");
    }
}

#[test]
fn other_invalid_values_are_rejected() {
    for (extra, expected) in [
        ("server: { listen: 'nowhere' }", "server.listen"),
        ("server: { max_event_size: 0KiB }", "max_event_size"),
        ("server: { auth: { bearer_token: '' } }", "bearer_token"),
        ("storage: { max_disk: 5parsecs }", "max_disk"),
        ("storage: { durability: maybe }", "maybe"),
        ("defaults: { retry: { max_attempts: 0 } }", "max_attempts"),
        (
            "defaults: { retry: { backoff: 1h, max_backoff: 1s } }",
            "max_backoff",
        ),
    ] {
        let message = errors(&format!("{MINIMAL}{extra}\n"));
        assert!(message.contains(expected), "{extra}: {message}");
    }
    assert!(errors("destinations: {}\nroutes: []\n").contains("destination"));
}

#[test]
fn headers_timeouts_and_match_names_are_validated() {
    for (text, expected) in [
        (
            MINIMAL.replace("url:", "headers: { 'bad header': x }, url:"),
            "bad header",
        ),
        (
            MINIMAL.replace("url:", "headers: { a: \"x\\ny\" }, url:"),
            "headers.a",
        ),
        (
            MINIMAL.replace("url:", "timeout: 0s, url:"),
            "billing.timeout",
        ),
        (MINIMAL.replace("type:", "data:"), "data"),
        (
            format!("{MINIMAL}storage: {{ max_disk: 99999999999999999GiB }}\n"),
            "max_disk",
        ),
    ] {
        let message = errors(&text);
        assert!(message.contains(expected), "{expected}: {message}");
    }
}

// Draining a destination before removing it means keeping it without any route.
#[test]
fn a_destination_without_routes_is_allowed() {
    let config = ok("destinations: { a: { url: 'http://a' } }\nroutes: []\n");
    assert!(config.routes.is_empty());
}

#[test]
fn the_example_in_the_repository_is_valid() {
    let text = include_str!("../pointsman.example.yaml");
    load(text, &|_| Some("x".into())).unwrap_or_else(|errors| panic!("{errors}"));
}

#[test]
fn a_broken_destination_does_not_hide_an_unknown_one() {
    let message =
        errors("destinations: { ab: { url: 'ftp://x' } }\nroutes: [{ match: {}, to: [a, ab] }]\n");
    assert!(message.contains("no destination `a`"), "{message}");
    assert!(!message.contains("no destination `ab`"), "{message}");
}

// Error messages end up in CI logs, and the file may hold secrets.
#[test]
fn errors_do_not_quote_the_file() {
    for text in [
        "server: { auth: { bearer_token: literal-secret } }\ndestinations: [\n",
        "server: { auth: { bearer_token: literal-secret } }\ndestinatons: {}\n",
        "server: { auth: { bearer_token: literal-secret } }\ndestinations: {}\nroutes: 1\n",
    ] {
        let message = errors(text);
        assert!(!message.contains("literal-secret"), "{message}");
        assert!(message.contains("line "), "{message}");
    }
}

#[test]
fn a_url_needs_a_scheme_and_a_host() {
    for url in ["billing:8000", "/events", "billing", "http:///events"] {
        let text = MINIMAL.replace("http://billing:8000/events", url);
        assert!(errors(&text).contains("destinations.billing.url"), "{url}");
    }
}

#[test]
fn credentials_in_a_url_are_refused_and_not_echoed() {
    let text = MINIMAL.replace("http://billing:8000", "http://admin:hunter2@billing:8000");
    let problems = errors(&text);
    assert!(problems.contains("destinations.billing.url"), "{problems}");
    assert!(problems.contains("headers"), "{problems}");
    assert!(!problems.contains("hunter2"), "{problems}");
}

#[test]
fn destination_names_must_differ_by_more_than_case() {
    // Each destination gets a file named after it, and some filesystems ignore case.
    let text = MINIMAL.replace(
        "destinations:\n",
        "destinations:\n  Billing: { url: \"http://other/\" }\n",
    );
    let problems = errors(&text);
    assert!(problems.contains("only in case"), "{problems}");
}

#[test]
fn headers_that_frame_the_request_cannot_be_set() {
    for header in ["Content-Length", "transfer-encoding", "host"] {
        let url = "url: 'http://billing:8000/events'";
        let text = MINIMAL.replace(url, &format!("{url}, headers: {{ {header}: '1' }}"));
        let problems = errors(&text);
        assert!(
            problems.contains("set by pointsman"),
            "{header}: {problems}"
        );
    }
}

#[test]
fn dead_letters_have_no_size_limit_unless_one_is_set() {
    assert_eq!(
        ok(MINIMAL).destinations["billing"].dead_letter_max_size,
        None
    );
    let config = ok("
defaults: { dead_letter_max_size: 1MiB }
destinations:
  a: { url: 'http://a' }
  b: { url: 'http://b', dead_letter_max_size: 2MiB }
routes: [{ match: {}, to: [a, b] }]
");
    assert_eq!(config.destinations["a"].dead_letter_max_size, Some(1 << 20));
    assert_eq!(config.destinations["b"].dead_letter_max_size, Some(2 << 20));
}

#[test]
fn a_dead_letter_limit_must_hold_a_few_of_the_largest_events() {
    let yaml = |limit: &str| {
        format!(
            "server: {{ max_event_size: 10KiB }}\ndestinations:\n  \
             a: {{ url: 'http://a', dead_letter_max_size: {limit} }}\nroutes: []\n"
        )
    };
    assert_eq!(
        ok(&yaml("40KiB")).destinations["a"].dead_letter_max_size,
        Some(40 << 10)
    );
    let problems = load(&yaml("39KiB"), &|_| None).unwrap_err().to_string();
    assert!(
        problems.contains("destinations.a.dead_letter_max_size")
            && problems.contains("max_event_size"),
        "{problems}"
    );
}
