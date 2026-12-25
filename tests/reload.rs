//! Changing the configuration while running.

mod common;
use common::*;

use std::path::Path;

use pointsman::config::load;
use pointsman::log::AppendError;
use pointsman::record::Record;
use tempfile::TempDir;

const DOWN: &str = "http://127.0.0.1:1/in";

/// Like `yaml`, with a route to each of `routed`.
fn config(dir: &Path, destinations: &[(&str, &str, String)], routed: &[&str]) -> String {
    let routes: Vec<String> = routed
        .iter()
        .map(|name| format!("{{ match: {{}}, to: [{name}] }}"))
        .collect();
    yaml(dir, "1MiB", destinations)
        .replace("routes: []", &format!("routes: [{}]", routes.join(", ")))
}

fn begin(yaml: &str) -> Gateway {
    try_start(yaml, false).unwrap()
}

impl Gateway {
    fn reload(&mut self, yaml: &str) -> Result<(), String> {
        let new = load(yaml, &|_| None).unwrap();
        self.runtime.block_on(self.delivery.reload(new))
    }
}

#[test]
fn a_changed_url_applies_to_events_still_waiting() {
    let receiver = Receiver::ok();
    let dir = TempDir::new().unwrap();
    let mut gateway = begin(&config(dir.path(), &[("a", FAST, DOWN.into())], &["a"]));
    gateway.send(&["a"], "x");
    settle();
    gateway
        .reload(&config(dir.path(), &[("a", FAST, receiver.url())], &["a"]))
        .unwrap();
    eventually("delivered", || receiver.requests().len() == 1);
}

#[test]
fn a_new_destination_is_started_and_gets_only_new_events() {
    let (a, b) = (Receiver::ok(), Receiver::ok());
    let dir = TempDir::new().unwrap();
    let mut gateway = begin(&config(dir.path(), &[("a", "", a.url())], &["a"]));
    gateway.send(&["a"], "before");
    // Named by a record from before it existed, which it must not be given.
    gateway.send(&["b"], "stale");
    settle();
    let both = [("a", "", a.url()), ("b", "", b.url())];
    gateway
        .reload(&config(dir.path(), &both, &["a", "b"]))
        .unwrap();
    gateway.send(&["a", "b"], "after");
    eventually("delivered", || !b.requests().is_empty());
    settle();
    assert_eq!(b.bodies(), ["after"]);
}

#[test]
fn a_destination_that_routes_still_name_cannot_be_removed() {
    let (a, b) = (Receiver::ok(), Receiver::ok());
    let dir = TempDir::new().unwrap();
    let both = [("a", "", a.url()), ("b", "", b.url())];
    let mut gateway = begin(&config(dir.path(), &both, &["a", "b"]));
    let problem = gateway
        .reload(&config(dir.path(), &both[..1], &["a"]))
        .unwrap_err();
    assert!(
        problem.contains("`b`") && problem.contains("routes"),
        "{problem}"
    );
}

#[test]
fn a_destination_with_waiting_events_cannot_be_removed() {
    let other = Receiver::ok();
    let dir = TempDir::new().unwrap();
    let both = [("a", "", other.url()), ("gone", FAST, DOWN.into())];
    let mut gateway = begin(&config(dir.path(), &both, &["a"]));
    gateway.send(&["gone"], "waiting");
    settle();
    let without = config(dir.path(), &both[..1], &["a"]);
    let problem = gateway.reload(&without).unwrap_err();
    assert!(
        problem.contains("`gone`") && problem.contains("waiting"),
        "{problem}"
    );
    // The old config stays in force, so the event is still delivered once the address works.
    let back = Receiver::ok();
    let fixed = [("a", "", other.url()), ("gone", FAST, back.url())];
    gateway.reload(&config(dir.path(), &fixed, &["a"])).unwrap();
    eventually("delivered", || back.requests().len() == 1);
    settle();
    gateway.reload(&without).unwrap();
}

#[test]
fn a_removed_destination_can_be_added_again() {
    let (a, b) = (Receiver::ok(), Receiver::ok());
    let dir = TempDir::new().unwrap();
    let both = [("a", "", a.url()), ("b", "", b.url())];
    let mut gateway = begin(&config(dir.path(), &both, &["a"]));
    gateway.send(&["b"], "first");
    eventually("delivered", || b.requests().len() == 1);
    settle();
    gateway
        .reload(&config(dir.path(), &both[..1], &["a"]))
        .unwrap();
    gateway.reload(&config(dir.path(), &both, &["a"])).unwrap();
    gateway.send(&["b"], "second");
    eventually("delivered", || b.requests().len() == 2);
    settle();
    // Two tasks left running for one destination would deliver it twice.
    assert_eq!(b.bodies(), ["first", "second"]);
}

#[test]
fn removing_and_adding_a_destination_does_not_count_its_files_twice() {
    let receiver = Receiver::new(|_, _| status(400));
    let dir = TempDir::new().unwrap();
    let both = [("a", "", receiver.url()), ("b", "", receiver.url())];
    let small = |yaml: String| yaml.replace("max_disk: 1MiB", "max_disk: 8KiB");
    let with_b = small(config(dir.path(), &both, &["a"]));
    let without_b = small(config(dir.path(), &both[..1], &["a"]));
    let mut gateway = begin(&with_b);
    for n in 0..3 {
        gateway.send(&["b"], &format!("{n}{}", "x".repeat(300)));
    }
    eventually("dead-lettered", || dead(dir.path(), "b").len() == 3);
    settle();
    for _ in 0..10 {
        gateway.reload(&without_b).unwrap();
        gateway.reload(&with_b).unwrap();
    }
    gateway.send(&["a"], "still room");
}

#[test]
fn settings_that_need_a_restart_are_refused() {
    let dir = TempDir::new().unwrap();
    let elsewhere = TempDir::new().unwrap();
    let start = config(dir.path(), &[("a", "", DOWN.into())], &["a"]);
    let mut gateway = begin(&start);
    let storage = format!("path: '{}'", dir.path().display());
    let changes = [
        (
            "storage.path",
            start.replace(&storage, &format!("path: '{}'", elsewhere.path().display())),
        ),
        (
            "storage.durability",
            start.replace("max_disk: 1MiB", "max_disk: 1MiB, durability: interval"),
        ),
        (
            "storage.group_commit_wait",
            start.replace("max_disk: 1MiB", "max_disk: 1MiB, group_commit_wait: 9ms"),
        ),
        (
            "server.listen",
            format!("server: {{ listen: '127.0.0.1:1' }}\n{start}"),
        ),
    ];
    for (field, changed) in changes {
        let problem = gateway.reload(&changed).unwrap_err();
        assert!(problem.contains(field), "{field}: {problem}");
    }
    gateway.reload(&start).unwrap();
}

#[test]
fn a_new_disk_limit_applies_at_once() {
    let dir = TempDir::new().unwrap();
    let start = config(dir.path(), &[("a", "", DOWN.into())], &["a"]);
    let small = start.replace("max_disk: 1MiB", "max_disk: 2KiB");
    let mut gateway = begin(&small);
    let record = Record {
        to: vec!["a".into()],
        mode: pointsman::binding::Mode::Binary,
        attributes: Default::default(),
        body: vec![b'x'; 3000],
        trace: Default::default(),
    }
    .encode();
    let store = |gateway: &Gateway| gateway.log.append(record.clone()).unwrap().wait();
    assert_eq!(store(&gateway), Err(AppendError::Full));
    gateway.reload(&start).unwrap();
    store(&gateway).unwrap();
    gateway.reload(&small).unwrap();
    assert_eq!(store(&gateway), Err(AppendError::Full));
}
