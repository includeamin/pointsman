//! The append-only event log.
//!
//! One writer thread appends records to segment files and syncs them, so that records arriving
//! together share a sync. A record is acknowledged, and visible to readers, only after that.

mod cursors;
pub(crate) mod segment;
mod writer;

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{sync_channel, SyncSender, TrySendError};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread::JoinHandle;
use std::time::Duration;

use tokio::sync::{oneshot, watch};

use crate::config::{Durability, Storage};
use crate::metrics::Metrics;

pub use segment::Reader;

pub type SyncFn = Arc<dyn Fn(&File) -> io::Result<()> + Send + Sync>;
pub type FatalFn = Arc<dyn Fn(&str) + Send + Sync>;

const SEGMENT_SIZE: u64 = 64 << 20;
const QUEUE: usize = 4096;

#[derive(Clone)]
pub struct Options {
    pub dir: PathBuf,
    pub segment_size: u64,
    pub max_disk: u64,
    pub durability: Durability,
    pub group_commit_wait: Duration,
    /// Appends that may wait to be written before new ones are refused.
    pub queue: usize,
    /// How a segment is made durable.
    pub sync: SyncFn,
    /// Called when a write or sync fails. The default ends the process.
    pub on_fatal: FatalFn,
}

impl Options {
    pub fn new(storage: &Storage) -> Self {
        Self {
            dir: storage.path.clone(),
            // Space is freed a whole segment at a time, so a small disk limit needs small ones.
            segment_size: SEGMENT_SIZE.min(storage.max_disk / 4).max(1),
            max_disk: storage.max_disk,
            durability: storage.durability,
            group_commit_wait: storage.group_commit_wait,
            queue: QUEUE,
            sync: Arc::new(File::sync_data),
            on_fatal: Arc::new(|problem| {
                eprintln!("fatal: {problem}");
                std::process::exit(1);
            }),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AppendError {
    /// Too many appends are waiting.
    Busy,
    /// The disk limit is reached.
    Full,
    /// A write or sync failed; nothing more will be stored.
    Stopped,
}

impl std::fmt::Display for AppendError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Busy => "too many appends are waiting",
            Self::Full => "the disk limit is reached",
            Self::Stopped => "the log has stopped",
        })
    }
}

impl std::error::Error for AppendError {}

/// An append that has been accepted but may not be stored yet.
#[derive(Debug)]
pub struct Pending(oneshot::Receiver<Result<u64, AppendError>>);

impl Pending {
    /// Waits until the record is stored, and returns its offset.
    pub async fn stored(self) -> Result<u64, AppendError> {
        self.0.await.unwrap_or(Err(AppendError::Stopped))
    }

    /// Blocks until the record is stored, and returns its offset.
    pub fn wait(self) -> Result<u64, AppendError> {
        self.0.blocking_recv().unwrap_or(Err(AppendError::Stopped))
    }
}

/// What the writer, readers and pruning all need.
struct Shared {
    log_dir: PathBuf,
    /// Oldest first; the last one is being written.
    segments: Mutex<Vec<segment::Segment>>,
    /// The offset after the last stored record.
    next: AtomicU64,
    /// Tells readers there is more.
    committed: watch::Sender<u64>,
    /// Bytes of other files that count against the disk limit.
    other_bytes: AtomicU64,
    max_disk: AtomicU64,
}

impl Shared {
    fn segments(&self) -> MutexGuard<'_, Vec<segment::Segment>> {
        self.segments.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

pub struct Log {
    dir: PathBuf,
    shared: Arc<Shared>,
    requests: Option<SyncSender<writer::Request>>,
    writer: Option<JoinHandle<()>>,
    cursor_dir: PathBuf,
    cursors: Mutex<BTreeMap<String, u64>>,
    /// Kept here because everything that counts something already holds the log.
    metrics: Metrics,
    // Released last, after the writer has finished.
    _lock: File,
}

impl Log {
    /// Opens the log, cutting off a record torn by a crash. Any other damage is an error.
    pub fn open(options: Options) -> io::Result<Log> {
        let log_dir = options.dir.join("log");
        let cursor_dir = options.dir.join("cursors");
        let new = !options.dir.exists();
        fs::create_dir_all(&log_dir)?;
        fs::create_dir_all(&cursor_dir)?;

        let lock = File::create(options.dir.join("lock"))?;
        lock.try_lock().map_err(|problem| {
            io::Error::other(format!("{} is in use: {problem}", options.dir.display()))
        })?;

        let (segments, active, next) = segment::recover(&log_dir, &options.sync)?;
        sync_dir(&options.dir)?;
        let parent = options.dir.parent().filter(|_| new);
        if let Some(parent) = parent.filter(|parent| !parent.as_os_str().is_empty()) {
            sync_dir(parent)?;
        }
        let cursors = cursors::load(&cursor_dir, next)?;

        let shared = Arc::new(Shared {
            log_dir,
            segments: Mutex::new(segments),
            next: AtomicU64::new(next),
            committed: watch::Sender::new(next),
            other_bytes: AtomicU64::new(0),
            max_disk: AtomicU64::new(options.max_disk),
        });
        let (requests, incoming) = sync_channel(options.queue);
        let writer = writer::Writer::new(shared.clone(), active, options.clone());
        let writer = std::thread::Builder::new()
            .name("log-writer".into())
            .spawn(move || writer.run(incoming))?;

        Ok(Log {
            dir: options.dir,
            shared,
            requests: Some(requests),
            writer: Some(writer),
            cursor_dir,
            cursors: Mutex::new(cursors),
            metrics: Metrics::default(),
            _lock: lock,
        })
    }

    /// Queues a record to be stored. Never blocks.
    pub fn append(&self, record: Vec<u8>) -> Result<Pending, AppendError> {
        let (done, pending) = oneshot::channel();
        let requests = self.requests.as_ref().ok_or(AppendError::Stopped)?;
        let record = Some(record);
        match requests.try_send(writer::Request { record, done }) {
            Ok(()) => Ok(Pending(pending)),
            Err(TrySendError::Full(_)) => Err(AppendError::Busy),
            Err(TrySendError::Disconnected(_)) => Err(AppendError::Stopped),
        }
    }

    /// Waits until every record queued before this call is stored. Blocks.
    pub fn flush(&self) -> Result<(), AppendError> {
        let (done, pending) = oneshot::channel();
        let requests = self.requests.as_ref().ok_or(AppendError::Stopped)?;
        requests
            .send(writer::Request { record: None, done })
            .map_err(|_| AppendError::Stopped)?;
        Pending(pending).wait().map(drop)
    }

    pub fn metrics(&self) -> &Metrics {
        &self.metrics
    }

    /// Bytes counted against the disk limit.
    pub fn used_bytes(&self) -> u64 {
        let segments: u64 = self.shared.segments().iter().map(|s| s.bytes).sum();
        segments + self.shared.other_bytes.load(Ordering::Relaxed)
    }

    pub fn max_disk(&self) -> u64 {
        self.shared.max_disk.load(Ordering::Relaxed)
    }

    /// Changes the disk limit.
    pub fn set_max_disk(&self, bytes: u64) {
        self.shared.max_disk.store(bytes, Ordering::Relaxed);
    }

    /// The offset the next committed record will get.
    pub fn next_offset(&self) -> u64 {
        self.shared.next.load(Ordering::Acquire)
    }

    /// The directory the log was opened in.
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Changes whenever records are stored.
    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.shared.committed.subscribe()
    }

    /// Records that other files counted against the disk limit went from `before` to `now`
    /// bytes.
    pub fn count_other_files(&self, before: u64, now: u64) {
        // Added first, so that the total never dips below zero.
        self.shared.other_bytes.fetch_add(now, Ordering::Relaxed);
        self.shared.other_bytes.fetch_sub(before, Ordering::Relaxed);
    }

    pub fn reader(&self, from: u64) -> Reader {
        Reader::new(self.shared.clone(), from)
    }

    /// The saved position of a destination: the first offset it has not finished.
    pub fn cursor(&self, destination: &str) -> Option<u64> {
        self.cursors().get(destination).copied()
    }

    pub fn save_cursor(&self, destination: &str, offset: u64) -> io::Result<()> {
        let mut cursors = self.cursors();
        cursors::save(&self.cursor_dir, destination, offset)?;
        cursors.insert(destination.to_string(), offset);
        Ok(())
    }

    /// Deletes segments that hold only records before `keep_from`.
    pub fn prune(&self, keep_from: u64) -> io::Result<usize> {
        let mut segments = self.shared.segments();
        let mut deleted = 0;
        while segments.len() > 1 && segments[1].base <= keep_from {
            fs::remove_file(segment::path(&self.shared.log_dir, segments[0].base))?;
            // Synced one at a time, so a power failure cannot leave a gap.
            sync_dir(&self.shared.log_dir)?;
            segments.remove(0);
            deleted += 1;
        }
        Ok(deleted)
    }

    fn cursors(&self) -> MutexGuard<'_, BTreeMap<String, u64>> {
        self.cursors.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Drop for Log {
    fn drop(&mut self) {
        self.requests = None;
        if let Some(writer) = self.writer.take() {
            let _ = writer.join();
        }
    }
}

/// Makes a file's creation, renaming or removal durable.
pub(crate) fn sync_dir(dir: &Path) -> io::Result<()> {
    File::open(dir)?.sync_all()
}
