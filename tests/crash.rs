//! Kills a process that is appending, then checks nothing it acknowledged is gone.

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

use pointsman::config::{Durability, Storage};
use pointsman::log::{Log, Options};

const DIR: &str = "POINTSMAN_CRASH_DIR";

fn open(dir: &Path) -> Log {
    let mut options = Options::new(&Storage {
        path: dir.to_path_buf(),
        max_disk: 1 << 30,
        durability: Durability::Fsync,
        group_commit_wait: Duration::from_millis(1),
    });
    // Small segments, so that some kills land while a new one is being started.
    options.segment_size = 4096;
    Log::open(options).expect("open after a kill")
}

/// Not a test of its own: the process that gets killed.
#[test]
#[ignore = "run by `nothing_acknowledged_is_lost_when_killed`"]
fn writer() {
    let dir = std::env::var(DIR).expect("started by the crash test");
    let log = Arc::new(open(Path::new(&dir)));
    let run = std::process::id();
    let threads: Vec<_> = (0..8)
        .map(|thread| {
            let log = log.clone();
            std::thread::spawn(move || {
                // Until killed.
                for n in 0..usize::MAX {
                    let record = format!("{run}-{thread}-{n}-{}", "x".repeat(n % 300));
                    let offset = log.append(record.clone().into_bytes()).unwrap();
                    let offset = offset.wait().unwrap();
                    writeln!(std::io::stdout().lock(), "ACK {offset} {record}").unwrap();
                }
            })
        })
        .collect();
    for thread in threads {
        thread.join().unwrap();
    }
}

#[test]
fn nothing_acknowledged_is_lost_when_killed() {
    let dir = tempfile::TempDir::new().unwrap();
    let mut acknowledged = HashMap::new();
    for round in 0..10 {
        let mut child = Command::new(std::env::current_exe().unwrap())
            .args(["writer", "--exact", "--ignored", "--nocapture"])
            .env(DIR, dir.path())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        let wanted = 20 + round * 37;
        let mut seen = 0;
        while seen < wanted {
            let line = lines.next().expect("the writer stopped").unwrap();
            if let Some(ack) = line.split_once("ACK ") {
                let (offset, record) = ack.1.split_once(' ').unwrap();
                acknowledged.insert(offset.parse::<u64>().unwrap(), record.to_string());
                seen += 1;
            }
        }
        child.kill().unwrap();
        child.wait().unwrap();

        let log = open(dir.path());
        let mut reader = log.reader(0);
        let mut found = HashMap::new();
        while let Some((offset, record)) = reader.next_record().unwrap() {
            found.insert(offset, String::from_utf8(record).unwrap());
        }
        assert_eq!(found.len() as u64, log.next_offset(), "round {round}");
        for (offset, record) in &acknowledged {
            assert_eq!(found.get(offset), Some(record), "round {round}");
        }
    }
}
