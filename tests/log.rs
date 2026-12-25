use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use pointsman::config::{Durability, Storage};
use pointsman::log::{AppendError, Log, Options};
use tempfile::TempDir;

/// Bytes a record takes on disk beyond its payload.
const HEADER: u64 = 12;
/// Bytes at the start of every segment.
const SEGMENT_HEADER: u64 = 16;

fn options(dir: &Path) -> Options {
    Options::new(&Storage {
        path: dir.to_path_buf(),
        max_disk: 64 << 20,
        durability: Durability::Fsync,
        group_commit_wait: Duration::from_millis(1),
    })
}

fn open(dir: &Path) -> Log {
    Log::open(options(dir)).expect("open")
}

fn put(log: &Log, record: &[u8]) -> u64 {
    log.append(record.to_vec())
        .expect("accepted")
        .wait()
        .expect("committed")
}

fn all(log: &Log) -> Vec<(u64, Vec<u8>)> {
    let mut reader = log.reader(0);
    let mut records = Vec::new();
    while let Some(record) = reader.next_record().expect("read") {
        records.push(record);
    }
    records
}

fn segments(dir: &Path) -> Vec<PathBuf> {
    let mut paths: Vec<PathBuf> = fs::read_dir(dir.join("log"))
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect();
    paths.sort();
    paths
}

/// Writes `records` into a fresh log and closes it.
fn written(records: &[&[u8]]) -> TempDir {
    let dir = TempDir::new().unwrap();
    let log = open(dir.path());
    for record in records {
        put(&log, record);
    }
    dir
}

fn flip(path: &Path, at: usize) {
    let mut bytes = fs::read(path).unwrap();
    bytes[at] ^= 0xff;
    fs::write(path, bytes).unwrap();
}

fn refused(dir: &Path) -> String {
    Log::open(options(dir))
        .err()
        .expect("should not open")
        .to_string()
}

#[test]
fn records_are_read_back_in_order_with_their_offsets() {
    let dir = TempDir::new().unwrap();
    let log = open(dir.path());
    assert_eq!(put(&log, b"one"), 0);
    assert_eq!(put(&log, b""), 1);
    assert_eq!(put(&log, b"three"), 2);
    assert_eq!(log.next_offset(), 3);
    assert_eq!(
        all(&log),
        vec![(0, b"one".to_vec()), (1, vec![]), (2, b"three".to_vec())]
    );
    assert_eq!(log.reader(2).next_record().unwrap().unwrap().0, 2);
}

#[test]
fn a_reader_sees_records_appended_after_it_caught_up() {
    let dir = TempDir::new().unwrap();
    let log = open(dir.path());
    let mut reader = log.reader(0);
    assert!(reader.next_record().unwrap().is_none());
    put(&log, b"later");
    assert_eq!(reader.next_record().unwrap().unwrap().1, b"later");
}

#[test]
fn records_survive_reopening_and_offsets_continue() {
    let dir = written(&[b"a", b"b"]);
    let log = open(dir.path());
    assert_eq!(put(&log, b"c"), 2);
    assert_eq!(all(&log).len(), 3);
}

#[test]
fn a_full_segment_starts_a_new_one() {
    let dir = TempDir::new().unwrap();
    let mut small = options(dir.path());
    small.segment_size = 64;
    let log = Log::open(small.clone()).unwrap();
    for _ in 0..10 {
        put(&log, &[7; 20]);
    }
    assert!(segments(dir.path()).len() > 1);
    drop(log);
    let log = Log::open(small).unwrap();
    assert_eq!(all(&log).len(), 10);
    assert_eq!(put(&log, b"x"), 10);
}

#[test]
fn a_tail_torn_at_any_byte_is_cut_off() {
    let full = written(&[b"first", b"second"]);
    let bytes = fs::read(&segments(full.path())[0]).unwrap();
    let first = (SEGMENT_HEADER + HEADER + 5) as usize;
    for length in first + 1..bytes.len() {
        let dir = written(&[]);
        fs::write(&segments(dir.path())[0], &bytes[..length]).unwrap();
        let log = open(dir.path());
        assert_eq!(all(&log), vec![(0, b"first".to_vec())], "{length} bytes");
        assert_eq!(put(&log, b"next"), 1, "{length} bytes");
        assert_eq!(all(&log).len(), 2, "{length} bytes");
    }
}

#[test]
fn a_zero_filled_tail_is_cut_off() {
    let dir = written(&[b"first"]);
    let path = &segments(dir.path())[0];
    let mut bytes = fs::read(path).unwrap();
    bytes.extend([0; 4096]);
    fs::write(path, bytes).unwrap();
    assert_eq!(all(&open(dir.path())).len(), 1);
}

#[test]
fn a_damaged_last_record_is_cut_off() {
    let dir = written(&[b"first", b"second"]);
    let path = &segments(dir.path())[0];
    let length = fs::metadata(path).unwrap().len() as usize;
    flip(path, length - 1);
    assert_eq!(all(&open(dir.path())), vec![(0, b"first".to_vec())]);
}

#[test]
fn damage_before_the_last_record_stops_startup() {
    // A byte of the first record's length, header checksum, payload checksum and payload.
    for at in [0, 4, 8, HEADER as usize] {
        let dir = written(&[b"first", b"second"]);
        let path = segments(dir.path())[0].clone();
        let before = fs::metadata(&path).unwrap().len();
        flip(&path, SEGMENT_HEADER as usize + at);
        let problem = refused(dir.path());
        assert!(problem.contains("corrupt"), "byte {at}: {problem}");
        assert_eq!(fs::metadata(&path).unwrap().len(), before, "byte {at}");
    }
}

#[test]
fn a_torn_record_in_an_older_segment_stops_startup() {
    let dir = TempDir::new().unwrap();
    let mut small = options(dir.path());
    small.segment_size = 32;
    let log = Log::open(small).unwrap();
    for _ in 0..3 {
        put(&log, &[1; 30]);
    }
    drop(log);
    let oldest = &segments(dir.path())[0];
    let bytes = fs::read(oldest).unwrap();
    fs::write(oldest, &bytes[..bytes.len() - 1]).unwrap();
    assert!(refused(dir.path()).contains("corrupt"));
}

#[test]
fn a_missing_segment_stops_startup() {
    let dir = TempDir::new().unwrap();
    let mut small = options(dir.path());
    small.segment_size = 32;
    let log = Log::open(small).unwrap();
    for _ in 0..3 {
        put(&log, &[1; 30]);
    }
    drop(log);
    fs::remove_file(&segments(dir.path())[1]).unwrap();
    assert!(refused(dir.path()).contains("missing"));
}

#[test]
fn only_one_process_can_have_the_log_open() {
    let dir = TempDir::new().unwrap();
    let _log = open(dir.path());
    assert!(refused(dir.path()).contains("in use"));
}

#[test]
fn appends_that_arrive_together_share_a_sync() {
    let dir = TempDir::new().unwrap();
    let syncs = Arc::new(AtomicUsize::new(0));
    let counted = syncs.clone();
    let mut opts = options(dir.path());
    opts.group_commit_wait = Duration::from_millis(50);
    opts.sync = Arc::new(move |file| {
        counted.fetch_add(1, Ordering::SeqCst);
        file.sync_data()
    });
    let log = Log::open(opts).unwrap();
    let before = syncs.load(Ordering::SeqCst);
    let pending: Vec<_> = (0..100).map(|_| log.append(vec![1]).unwrap()).collect();
    for one in pending {
        one.wait().unwrap();
    }
    let used = syncs.load(Ordering::SeqCst) - before;
    assert!((1..10).contains(&used), "{used} syncs");
}

#[test]
fn nothing_is_acknowledged_when_the_sync_fails() {
    let dir = TempDir::new().unwrap();
    let fatal = Arc::new(Mutex::new(String::new()));
    let reported = fatal.clone();
    let fail = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let failing = fail.clone();
    let mut opts = options(dir.path());
    opts.sync = Arc::new(move |file| {
        if failing.load(Ordering::SeqCst) {
            Err(std::io::Error::other("disk on fire"))
        } else {
            file.sync_data()
        }
    });
    opts.on_fatal = Arc::new(move |problem| *reported.lock().unwrap() = problem.to_string());
    let log = Log::open(opts).unwrap();
    fail.store(true, Ordering::SeqCst);
    let outcome = log.append(b"lost".to_vec()).unwrap().wait();
    assert_eq!(outcome, Err(AppendError::Stopped));
    assert_eq!(log.next_offset(), 0);
    // It stays stopped even if the disk seems to recover.
    fail.store(false, Ordering::SeqCst);
    let again = log.append(b"more".to_vec()).and_then(|p| p.wait());
    assert_eq!(again, Err(AppendError::Stopped));
    // Checked last: the writer answers again only after it has reported the failure.
    assert!(fatal.lock().unwrap().contains("disk on fire"));
}

#[test]
fn appends_are_refused_while_the_queue_is_full() {
    let dir = TempDir::new().unwrap();
    let gate = Arc::new(Mutex::new(()));
    let held = gate.clone();
    let mut opts = options(dir.path());
    opts.queue = 1;
    opts.group_commit_wait = Duration::ZERO;
    opts.sync = Arc::new(move |file| {
        let _open = held.lock().unwrap();
        file.sync_data()
    });
    let log = Log::open(opts).unwrap();
    let closed = gate.lock().unwrap();
    let mut accepted = Vec::new();
    let refusal = (0..10).find_map(|_| match log.append(vec![1]) {
        Ok(pending) => {
            accepted.push(pending);
            std::thread::sleep(Duration::from_millis(10));
            None
        }
        Err(problem) => Some(problem),
    });
    assert_eq!(refusal, Some(AppendError::Busy));
    drop(closed);
    for one in accepted {
        one.wait().unwrap();
    }
}

#[test]
fn the_disk_limit_refuses_appends_until_space_is_freed() {
    let dir = TempDir::new().unwrap();
    let mut opts = options(dir.path());
    opts.max_disk = 250;
    opts.segment_size = 50;
    let log = Log::open(opts.clone()).unwrap();
    let mut stored = 0;
    loop {
        match log.append(vec![1; 30]).unwrap().wait() {
            Ok(_) => stored += 1,
            Err(problem) => {
                assert_eq!(problem, AppendError::Full);
                break;
            }
        }
        assert!(stored < 10);
    }
    assert_eq!(stored, 4);
    drop(log);
    // What is already on disk counts after a restart.
    let log = Log::open(opts).unwrap();
    assert_eq!(
        log.append(vec![1; 30]).unwrap().wait(),
        Err(AppendError::Full)
    );
    log.prune(2).unwrap();
    assert_eq!(put(&log, &[1; 30]), 4);
}

#[test]
fn prune_deletes_only_segments_nobody_still_needs() {
    let dir = TempDir::new().unwrap();
    let mut small = options(dir.path());
    small.segment_size = 50;
    let log = Log::open(small.clone()).unwrap();
    for n in 0..4u8 {
        put(&log, &[n; 30]);
    }
    assert_eq!(segments(dir.path()).len(), 4);
    assert_eq!(log.prune(2).unwrap(), 2);
    assert_eq!(all(&log).first().unwrap().0, 2);
    // The segment being written is kept even when everything in it is done.
    assert_eq!(log.prune(100).unwrap(), 1);
    assert_eq!(segments(dir.path()).len(), 1);
    drop(log);
    assert_eq!(put(&Log::open(small).unwrap(), b"x"), 4);
}

#[test]
fn cursors_survive_reopening() {
    let dir = written(&[b"a", b"b", b"c"]);
    let log = open(dir.path());
    assert_eq!(log.cursor("billing"), None);
    log.save_cursor("billing", 2).unwrap();
    log.save_cursor("audit", 1).unwrap();
    log.save_cursor("billing", 3).unwrap();
    drop(log);
    let log = open(dir.path());
    assert_eq!(log.cursor("billing"), Some(3));
    assert_eq!(log.cursor("audit"), Some(1));
}

#[test]
fn a_cursor_past_the_end_of_the_log_is_pulled_back() {
    let dir = written(&[b"a", b"b"]);
    open(dir.path()).save_cursor("billing", 2).unwrap();
    // A power failure with `durability: interval` can lose the newest records.
    let path = &segments(dir.path())[0];
    let bytes = fs::read(path).unwrap();
    fs::write(path, &bytes[..bytes.len() - 1]).unwrap();
    let log = open(dir.path());
    assert_eq!(log.cursor("billing"), Some(1));
    drop(log);
    assert_eq!(open(dir.path()).cursor("billing"), Some(1));
}

#[test]
fn a_damaged_cursor_stops_startup() {
    let dir = written(&[b"a"]);
    open(dir.path()).save_cursor("billing", 1).unwrap();
    fs::write(dir.path().join("cursors/billing"), "not a cursor").unwrap();
    assert!(refused(dir.path()).contains("billing"));
}

#[test]
fn interval_durability_syncs_in_the_background() {
    let dir = TempDir::new().unwrap();
    let syncs = Arc::new(AtomicUsize::new(0));
    let counted = syncs.clone();
    let mut opts = options(dir.path());
    opts.durability = Durability::Interval;
    opts.sync = Arc::new(move |file| {
        counted.fetch_add(1, Ordering::SeqCst);
        file.sync_data()
    });
    let log = Log::open(opts).unwrap();
    let before = syncs.load(Ordering::SeqCst);
    for _ in 0..50 {
        put(&log, b"x");
    }
    assert!(syncs.load(Ordering::SeqCst) - before < 25);
    std::thread::sleep(Duration::from_millis(500));
    assert!(syncs.load(Ordering::SeqCst) > before);
}

/// Appends records that are written together, with no sync between them.
fn put_together(log: &Log, records: &[&[u8]]) {
    let pending: Vec<_> = records
        .iter()
        .map(|record| log.append(record.to_vec()).expect("accepted"))
        .collect();
    for one in pending {
        one.wait().expect("committed");
    }
}

/// Options under which records appended back to back share one batch.
fn batching(dir: &Path) -> Options {
    let mut opts = options(dir);
    opts.group_commit_wait = Duration::from_millis(200);
    opts
}

/// Where the record after `before` starts in the first segment.
fn position(before: &[&[u8]]) -> usize {
    let records: u64 = before.iter().map(|r| HEADER + r.len() as u64).sum();
    (SEGMENT_HEADER + records) as usize
}

#[test]
fn damage_in_the_last_batch_is_cut_off_with_what_follows_it() {
    // Power loss can keep later parts of an unsynced write and lose earlier ones.
    for damaged in [0, HEADER as usize] {
        let dir = TempDir::new().unwrap();
        let log = Log::open(batching(dir.path())).unwrap();
        put(&log, b"synced");
        put_together(&log, &[b"one", b"two", b"three"]);
        drop(log);
        flip(
            &segments(dir.path())[0],
            position(&[b"synced", b"one"]) + damaged,
        );
        let log = open(dir.path());
        assert_eq!(
            all(&log),
            vec![(0, b"synced".to_vec()), (1, b"one".to_vec())]
        );
        assert_eq!(put(&log, b"next"), 2);
        assert_eq!(all(&log).len(), 3);
    }
}

#[test]
fn damage_in_a_batch_that_a_later_write_followed_stops_startup() {
    let dir = TempDir::new().unwrap();
    let log = Log::open(batching(dir.path())).unwrap();
    put_together(&log, &[b"one", b"two"]);
    put_together(&log, &[b"three", b"four"]);
    drop(log);
    flip(&segments(dir.path())[0], position(&[]) + HEADER as usize);
    assert!(refused(dir.path()).contains("corrupt"));
}

#[test]
fn a_write_after_reopening_shows_that_earlier_records_were_synced() {
    let dir = written(&[b"old"]);
    put(&open(dir.path()), b"new");
    flip(&segments(dir.path())[0], position(&[]) + HEADER as usize);
    assert!(refused(dir.path()).contains("corrupt"));
}

#[test]
fn with_interval_durability_unsynced_batches_count_as_one() {
    let dir = TempDir::new().unwrap();
    let mut opts = options(dir.path());
    opts.durability = Durability::Interval;
    let log = Log::open(opts).unwrap();
    for record in [b"one", b"two", b"six"] {
        put(&log, record);
    }
    drop(log);
    flip(&segments(dir.path())[0], position(&[b"one"]));
    assert_eq!(all(&open(dir.path())), vec![(0, b"one".to_vec())]);
}

#[test]
fn a_record_inside_a_payload_is_not_taken_for_a_later_write() {
    // Payloads come from outside, and could hold the bytes of a record.
    let other = written(&[b"forged"]);
    let bytes = fs::read(&segments(other.path())[0]).unwrap();
    let forged = &bytes[SEGMENT_HEADER as usize..];

    let dir = TempDir::new().unwrap();
    let log = Log::open(batching(dir.path())).unwrap();
    put_together(&log, &[b"one", forged]);
    drop(log);
    flip(&segments(dir.path())[0], position(&[]) + HEADER as usize);
    assert_eq!(all(&open(dir.path())), vec![]);
}

#[test]
fn a_segment_whose_creation_was_interrupted_is_started_again() {
    let header = {
        let dir = written(&[]);
        fs::read(&segments(dir.path())[0]).unwrap()
    };
    assert_eq!(header.len() as u64, SEGMENT_HEADER);
    let zeros = vec![0; header.len()];
    for left in [&header[..0], &header[..7], &zeros[..]] {
        let dir = written(&[]);
        fs::write(&segments(dir.path())[0], left).unwrap();
        let log = open(dir.path());
        assert_eq!(put(&log, b"a"), 0);
        drop(log);
        assert_eq!(all(&open(dir.path())).len(), 1);
    }
}

#[test]
fn a_damaged_segment_header_stops_startup() {
    let dir = written(&[b"a"]);
    flip(&segments(dir.path())[0], 9);
    assert!(refused(dir.path()).contains("corrupt"));
}
