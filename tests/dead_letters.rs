//! Keeping dead letters within `dead_letter_max_size`.

mod common;
use common::*;

use std::path::Path;

use pointsman::config::load;
use tempfile::TempDir;

/// Half of this goes to each of the two files.
const LIMIT: u64 = 4096;
const SENT: usize = 60;

fn config(dir: &Path, url: &str, settings: &str) -> String {
    let server = "server: { max_event_size: 1KiB }\n";
    server.to_string() + &yaml(dir, "1MiB", &[("a", settings, url.to_string())])
}

fn ids_in(dir: &Path, file: &str) -> Vec<usize> {
    let text = std::fs::read_to_string(dir.join("dead").join(file)).unwrap_or_default();
    text.lines()
        .map(|line| {
            let letter: serde_json::Value = serde_json::from_str(line).unwrap();
            letter["attributes"]["id"]
                .as_str()
                .unwrap()
                .parse()
                .unwrap()
        })
        .collect()
}

/// The ids kept, oldest first.
fn kept(dir: &Path) -> Vec<usize> {
    [ids_in(dir, "a.old.jsonl"), ids_in(dir, "a.jsonl")].concat()
}

fn size(path: &Path) -> u64 {
    std::fs::metadata(path).map_or(0, |file| file.len())
}

fn letter_bytes(dir: &Path) -> u64 {
    size(&dir.join("dead/a.jsonl")) + size(&dir.join("dead/a.old.jsonl"))
}

/// Every file that counts against the disk limit.
fn files_bytes(dir: &Path) -> u64 {
    ["log", "dead", "retry"]
        .iter()
        .flat_map(|sub| std::fs::read_dir(dir.join(sub)).unwrap())
        .map(|file| file.unwrap().metadata().unwrap().len())
        .sum()
}

/// Sends events one at a time, each dead-lettered before the next, so that ids stay in order.
fn reject(gateway: &Gateway, dir: &Path, ids: std::ops::Range<usize>) {
    for id in ids {
        gateway.send(&["a"], &id.to_string());
        eventually("dead-lettered", || kept(dir).last() == Some(&id));
    }
}

fn discarded(gateway: &Gateway) -> usize {
    let text = gateway.log.metrics().render(Vec::new());
    let name = "pointsman_dead_letters_discarded_total{destination=\"a\"} ";
    let line = text.lines().find_map(|line| line.strip_prefix(name));
    line.map_or(0, |value| value.parse().unwrap())
}

#[test]
fn the_oldest_letters_are_discarded_to_stay_under_the_limit() {
    let receiver = Receiver::new(|_, _| status(400));
    let dir = TempDir::new().unwrap();
    let limited = format!("dead_letter_max_size: {LIMIT}B");
    let gateway = try_start(&config(dir.path(), &receiver.url(), &limited), false).unwrap();
    reject(&gateway, dir.path(), 0..SENT);
    assert!(
        letter_bytes(dir.path()) <= LIMIT,
        "{}",
        letter_bytes(dir.path())
    );
    // What is left is the newest, with no gaps.
    let kept = kept(dir.path());
    assert_eq!(kept, (SENT - kept.len()..SENT).collect::<Vec<_>>());
    assert!(!ids_in(dir.path(), "a.old.jsonl").is_empty());
    eventually("counted", || discarded(&gateway) == SENT - kept.len());
}

#[test]
fn many_letters_at_once_stay_under_the_limit() {
    let receiver = Receiver::new(|_, _| status(400));
    let dir = TempDir::new().unwrap();
    let limited = format!("dead_letter_max_size: {LIMIT}B");
    let gateway = try_start(&config(dir.path(), &receiver.url(), &limited), false).unwrap();
    for id in 0..SENT {
        gateway.send(&["a"], &id.to_string());
    }
    eventually("all accounted for", || {
        discarded(&gateway) + kept(dir.path()).len() == SENT
    });
    assert!(
        letter_bytes(dir.path()) <= LIMIT,
        "{}",
        letter_bytes(dir.path())
    );
}

#[test]
fn both_files_count_against_the_disk_limit_after_a_restart() {
    let receiver = Receiver::new(|_, _| status(400));
    let dir = TempDir::new().unwrap();
    let limited = format!("dead_letter_max_size: {LIMIT}B");
    let yaml = config(dir.path(), &receiver.url(), &limited);
    let gateway = try_start(&yaml, false).unwrap();
    reject(&gateway, dir.path(), 0..SENT);
    settle();
    gateway.stop();
    let gateway = try_start(&yaml, false).unwrap();
    settle();
    assert_eq!(gateway.log.used_bytes(), files_bytes(dir.path()));
    reject(&gateway, dir.path(), SENT..2 * SENT);
    settle();
    assert_eq!(gateway.log.used_bytes(), files_bytes(dir.path()));
    assert!(letter_bytes(dir.path()) <= LIMIT);
}

#[test]
fn a_limit_set_by_a_reload_applies_from_the_next_letter() {
    let receiver = Receiver::new(|_, _| status(400));
    let dir = TempDir::new().unwrap();
    let mut gateway = try_start(&config(dir.path(), &receiver.url(), ""), false).unwrap();
    reject(&gateway, dir.path(), 0..SENT);
    assert!(letter_bytes(dir.path()) > LIMIT);
    let limited = format!("dead_letter_max_size: {LIMIT}B");
    let new = load(&config(dir.path(), &receiver.url(), &limited), &|_| None).unwrap();
    gateway
        .runtime
        .block_on(gateway.delivery.reload(new))
        .unwrap();
    // Two turns of the files: the oversized one is put aside, then overwritten.
    reject(&gateway, dir.path(), SENT..2 * SENT);
    assert!(
        letter_bytes(dir.path()) <= LIMIT,
        "{}",
        letter_bytes(dir.path())
    );
}
