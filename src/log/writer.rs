//! The single thread that appends to the log.

use std::fs::File;
use std::io::{self, Write};
use std::sync::atomic::Ordering;
use std::sync::mpsc::{Receiver, RecvTimeoutError};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::oneshot;

use super::segment::{self, HEADER, MAX_RECORD, SEGMENT_HEADER};
use super::{AppendError, Options, Shared};
use crate::config::Durability;

/// How often `durability: interval` syncs.
const SYNC_INTERVAL: Duration = Duration::from_millis(100);
const BATCH_RECORDS: usize = 1024;
const BATCH_BYTES: usize = 4 << 20;

type Done = oneshot::Sender<Result<u64, AppendError>>;

pub(super) struct Request {
    /// `None` only asks to hear when everything queued before it is stored.
    pub record: Option<Vec<u8>>,
    pub done: Done,
}

pub(super) struct Writer {
    shared: Arc<Shared>,
    file: File,
    options: Options,
    /// When the oldest write not yet synced was made.
    unsynced_since: Option<Instant>,
}

impl Writer {
    pub(super) fn new(shared: Arc<Shared>, file: File, options: Options) -> Self {
        Self {
            shared,
            file,
            options,
            unsynced_since: None,
        }
    }

    pub(super) fn run(mut self, incoming: Receiver<Request>) {
        if let Err(problem) = self.serve(&incoming) {
            (self.options.on_fatal)(&format!("writing the log failed: {problem}"));
            // After a failed sync the kernel may have dropped the data, so never retry.
            // Dropping each request tells its sender that the log has stopped.
            incoming.iter().for_each(drop);
        }
    }

    fn serve(&mut self, incoming: &Receiver<Request>) -> io::Result<()> {
        loop {
            let first = match self.unsynced_since {
                None => incoming.recv().map_err(|_| RecvTimeoutError::Disconnected),
                Some(since) => incoming.recv_timeout(SYNC_INTERVAL.saturating_sub(since.elapsed())),
            };
            match first {
                Ok(first) => {
                    let batch = self.gather(first, incoming);
                    self.commit(batch)?;
                }
                Err(RecvTimeoutError::Timeout) => {}
                Err(RecvTimeoutError::Disconnected) => break,
            }
            if self
                .unsynced_since
                .is_some_and(|since| since.elapsed() >= SYNC_INTERVAL)
            {
                self.sync()?;
            }
        }
        if self.unsynced_since.is_some() {
            self.sync()?;
        }
        Ok(())
    }

    /// Collects the requests that will share a sync.
    fn gather(&self, first: Request, incoming: &Receiver<Request>) -> Vec<Request> {
        let wait = match self.options.durability {
            Durability::Fsync => self.options.group_commit_wait,
            Durability::Interval => Duration::ZERO,
        };
        let deadline = Instant::now() + wait;
        let size = |request: &Request| request.record.as_ref().map_or(0, Vec::len);
        let mut bytes = size(&first);
        let mut batch = vec![first];
        while batch.len() < BATCH_RECORDS && bytes < BATCH_BYTES {
            let left = deadline.saturating_duration_since(Instant::now());
            // A zero timeout still takes what is already waiting.
            let Ok(request) = incoming.recv_timeout(left) else {
                break;
            };
            bytes += size(&request);
            batch.push(request);
        }
        batch
    }

    /// Writes a batch, syncs it, and only then acknowledges it.
    fn commit(&mut self, batch: Vec<Request>) -> io::Result<()> {
        let (mut used, mut active) = {
            let segments = self.shared.segments();
            let other = self.shared.other_bytes.load(Ordering::Relaxed);
            let used: u64 = segments.iter().map(|segment| segment.bytes).sum::<u64>() + other;
            (used, *segments.last().expect("there is always a segment"))
        };
        let mut next = self.shared.next.load(Ordering::Acquire);
        let mut buffer = Vec::new();
        let mut accepted: Vec<(Done, u64)> = Vec::with_capacity(batch.len());

        let max_disk = self.shared.max_disk.load(Ordering::Relaxed);
        let mut flushes = Vec::new();

        for Request { record, done } in batch {
            let Some(record) = record else {
                flushes.push(done);
                continue;
            };
            let size = HEADER + record.len() as u64;
            let filled = active.bytes + buffer.len() as u64;
            let rotate = filled > SEGMENT_HEADER && filled + size > self.options.segment_size;
            let needed = size + if rotate { SEGMENT_HEADER } else { 0 };
            let length = u32::try_from(record.len())
                .ok()
                .filter(|&length| length <= MAX_RECORD);
            let Some(length) = length.filter(|_| used + needed <= max_disk) else {
                let _ = done.send(Err(AppendError::Full));
                continue;
            };
            if rotate {
                self.write(&mut buffer)?;
                self.sync()?;
                (self.file, active) = segment::create(&self.shared.log_dir, next)?;
                self.shared.segments().push(active);
            }
            // Marks the first record written since the last sync.
            let after_sync = self.unsynced_since.is_none() && buffer.is_empty();
            segment::encode(&record, length, after_sync, active.salt, &mut buffer);
            used += needed;
            accepted.push((done, next));
            next += 1;
        }

        if !accepted.is_empty() {
            self.write(&mut buffer)?;
            if self.options.durability == Durability::Fsync {
                self.sync()?;
            }
            self.shared.next.store(next, Ordering::Release);
            self.shared.committed.send_replace(next);
            for (done, offset) in accepted {
                let _ = done.send(Ok(offset));
            }
        }
        for done in flushes {
            let _ = done.send(Ok(next));
        }
        Ok(())
    }

    fn write(&mut self, buffer: &mut Vec<u8>) -> io::Result<()> {
        if buffer.is_empty() {
            return Ok(());
        }
        self.file.write_all(buffer)?;
        self.unsynced_since.get_or_insert_with(Instant::now);
        if let Some(active) = self.shared.segments().last_mut() {
            active.bytes += buffer.len() as u64;
        }
        buffer.clear();
        Ok(())
    }

    fn sync(&mut self) -> io::Result<()> {
        (self.options.sync)(&self.file)?;
        self.unsynced_since = None;
        Ok(())
    }
}
