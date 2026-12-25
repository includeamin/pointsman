//! Append throughput and latency of the log: `cargo bench --bench log`.
//!
//! Writers are threads that each wait for their record before sending the next, so the numbers
//! depend on how many there are.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use pointsman::config::{Durability, Storage};
use pointsman::log::{Log, Options};

const RECORD: usize = 1024;
const RUN: Duration = Duration::from_secs(3);

fn main() {
    println!("durability  writers   events/s    p50 ms    p99 ms  events/sync");
    for durability in [Durability::Fsync, Durability::Interval] {
        for writers in [1, 32, 256, 1024] {
            run(durability, writers);
        }
    }
}

fn run(durability: Durability, writers: usize) {
    let dir = tempfile::TempDir::new().expect("temporary directory");
    let mut options = Options::new(&Storage {
        path: dir.path().to_path_buf(),
        max_disk: 4 << 30,
        durability,
        group_commit_wait: Duration::from_millis(2),
    });
    let syncs = Arc::new(AtomicUsize::new(0));
    let counted = syncs.clone();
    options.sync = Arc::new(move |file| {
        counted.fetch_add(1, Ordering::Relaxed);
        file.sync_data()
    });
    let log = Log::open(options).expect("open");

    let start = Instant::now();
    let mut latencies = std::thread::scope(|scope| {
        let threads: Vec<_> = (0..writers)
            .map(|_| {
                scope.spawn(|| {
                    let mut latencies = Vec::new();
                    while start.elapsed() < RUN {
                        let sent = Instant::now();
                        let pending = log.append(vec![7; RECORD]).expect("accepted");
                        let offset = pending.wait().expect("stored");
                        latencies.push(sent.elapsed());
                        // Stands in for delivery, so the disk does not fill up.
                        if offset % 100_000 == 99_999 {
                            log.prune(offset).expect("prune");
                        }
                    }
                    latencies
                })
            })
            .collect();
        threads
            .into_iter()
            .flat_map(|thread| thread.join().expect("writer"))
            .collect::<Vec<_>>()
    });
    let elapsed = start.elapsed().as_secs_f64();

    latencies.sort_unstable();
    let at = |percent: usize| latencies[(latencies.len() - 1) * percent / 100].as_secs_f64() * 1e3;
    println!(
        "{:<10}  {writers:>7}  {:>9.0}  {:>8.2}  {:>8.2}  {:>11.1}",
        format!("{durability:?}").to_lowercase(),
        latencies.len() as f64 / elapsed,
        at(50),
        at(99),
        latencies.len() as f64 / syncs.load(Ordering::Relaxed).max(1) as f64,
    );
}
