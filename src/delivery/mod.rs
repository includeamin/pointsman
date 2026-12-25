//! Delivering stored events to their destinations.
//!
//! Each destination has a task that reads the log from its cursor. An event leaves that path
//! once it is delivered, dead-lettered, dropped or saved in the destination's retry journal.

mod dead;
pub mod journal;
mod send;
mod worker;

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use crate::config::Config;
use crate::live::Live;
use crate::log::{sync_dir, Log};
use dead::DeadLetters;
use journal::Journal;
use worker::{decode, Store, Worker};

/// How often log segments every destination has passed are deleted.
const PRUNE_EVERY: Duration = Duration::from_millis(200);
const REMOVED: &str = "the destination was removed from the config";

/// Starts one task for each destination. Must be called within a Tokio runtime.
///
/// Fails, changing nothing, if a destination that still has events is missing from the config,
/// unless `drop_removed` says to dead-letter them.
pub fn start(config: Arc<Live<Config>>, log: Arc<Log>, drop_removed: bool) -> io::Result<()> {
    let current = config.get();
    let files = Files::new(log.dir())?;
    check_removed(&current, &log, &files, drop_removed)?;

    let needs_tls = current
        .destinations
        .values()
        .any(|d| d.url.scheme_str() == Some("https"));
    let client = send::client(needs_tls)?;
    let mut workers = Vec::new();
    for name in current.destinations.keys() {
        let store = files.store(name)?;
        workers.push(Worker::new(
            name.clone(),
            config.clone(),
            log.clone(),
            client.clone(),
            store,
        ));
    }
    // Dead letters of destinations no longer configured still take up space.
    for name in names_in(&files.dead, ".jsonl")? {
        if !current.destinations.contains_key(&name) {
            log.count_other_files(0, DeadLetters::open(files.letters(&name))?.bytes());
        }
    }
    for worker in workers {
        tokio::spawn(worker.run());
    }
    tokio::spawn(prune(config, log));
    Ok(())
}

async fn prune(config: Arc<Live<Config>>, log: Arc<Log>) {
    loop {
        tokio::time::sleep(PRUNE_EVERY).await;
        let current = config.get();
        let cursors = current.destinations.keys();
        let keep = cursors.map(|name| log.cursor(name).unwrap_or(0)).min();
        let (pruning, keep) = (log.clone(), keep.unwrap_or(0));
        let pruned = tokio::task::spawn_blocking(move || pruning.prune(keep)).await;
        if let Ok(Err(problem)) = pruned {
            eprintln!("warning: cannot delete old segments: {problem}");
        }
    }
}

struct Files {
    retry: std::path::PathBuf,
    dead: std::path::PathBuf,
}

impl Files {
    fn new(dir: &Path) -> io::Result<Self> {
        let files = Self {
            retry: dir.join("retry"),
            dead: dir.join("dead"),
        };
        fs::create_dir_all(&files.retry)?;
        fs::create_dir_all(&files.dead)?;
        sync_dir(dir)?;
        Ok(files)
    }

    fn journal(&self, name: &str) -> std::path::PathBuf {
        self.retry.join(format!("{name}.journal"))
    }

    fn letters(&self, name: &str) -> std::path::PathBuf {
        self.dead.join(format!("{name}.jsonl"))
    }

    fn store(&self, name: &str) -> io::Result<Store> {
        Ok(Store {
            journal: Journal::open(&self.journal(name))?,
            dead: DeadLetters::open(self.letters(name))?,
        })
    }
}

/// The names of the files in `dir` that end in `suffix`, without it.
fn names_in(dir: &Path, suffix: &str) -> io::Result<Vec<String>> {
    let mut names = Vec::new();
    for entry in fs::read_dir(dir)? {
        let name = entry?.file_name();
        if let Some(name) = name.to_str().and_then(|n| n.strip_suffix(suffix)) {
            names.push(name.to_string());
        }
    }
    Ok(names)
}

/// Deals with events that wait for a destination the config no longer has.
fn check_removed(config: &Config, log: &Log, files: &Files, drop: bool) -> io::Result<()> {
    let known = |name: &str| config.destinations.contains_key(name);
    let mut waiting: BTreeMap<String, usize> = BTreeMap::new();

    let mut journals = BTreeSet::new();
    for name in names_in(&files.retry, ".journal")? {
        if !known(&name) {
            let count = Journal::open(&files.journal(&name))?.len();
            if count > 0 {
                *waiting.entry(name.clone()).or_default() += count;
            }
            journals.insert(name);
        }
    }
    // A record names its destinations, whether or not they ever ran.
    let mut letters: BTreeMap<String, DeadLetters> = BTreeMap::new();
    let mut reader = log.reader(0);
    while let Some((offset, bytes)) = reader.next_record()? {
        let record = decode(&bytes)?;
        for name in &record.to {
            if known(name) || offset < log.cursor(name).unwrap_or(0) {
                continue;
            }
            *waiting.entry(name.clone()).or_default() += 1;
            if drop {
                if !letters.contains_key(name) {
                    let opened = DeadLetters::open(files.letters(name))?;
                    letters.insert(name.clone(), opened);
                }
                let dead = letters.get_mut(name).expect("just inserted");
                dead.add(&record, 0, REMOVED);
                // Written as they come, to keep memory flat however many there are.
                dead.commit()?;
            }
        }
    }

    if !drop && !waiting.is_empty() {
        let list: Vec<String> = waiting
            .iter()
            .map(|(name, count)| format!("`{name}` ({count} waiting)"))
            .collect();
        return Err(io::Error::other(format!(
            "destinations missing from the config still have events: {}. Restore them, or start \
             with --drop-removed to dead-letter the events",
            list.join(", ")
        )));
    }
    for name in &journals {
        let mut store = files.store(name)?;
        while let Some(due) = store.journal.take_due(u64::MAX)? {
            store.dead.add(&decode(&due.record)?, due.attempts, REMOVED);
            store.journal.done(due.id);
        }
        store.dead.commit()?;
        fs::remove_file(files.journal(name))?;
        sync_dir(&files.retry)?;
    }
    // So that they do not count as waiting again.
    for name in letters.keys() {
        log.save_cursor(name, log.next_offset())?;
    }
    Ok(())
}
