//! The events of one destination that are waiting to be tried again.
//!
//! The journal is a file in the log's record format. Each record adds an event, reschedules one
//! or finishes one. Only the schedule is kept in memory; events are read back when due.

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use crate::log::segment::{self, HEADER, SEGMENT_HEADER};
use crate::log::sync_dir;

/// Smaller files are not worth rewriting.
const COMPACT_ABOVE: u64 = 1 << 20;

const PUT: u8 = 1;
const UPDATE: u8 = 2;
const DONE: u8 = 3;
/// The kind, the id, the attempts and the due time.
const PREFIX: usize = 1 + 8 + 4 + 8;

pub struct Journal {
    path: PathBuf,
    file: File,
    salt: u32,
    bytes: u64,
    next_id: u64,
    waiting: BTreeMap<u64, Entry>,
    /// The due time and id of every event not handed out.
    queue: BTreeSet<(u64, u64)>,
    staged: Vec<Change>,
}

#[derive(Clone, Copy)]
struct Entry {
    attempts: u32,
    due: u64,
    /// Where the record holding the event starts, and the event's length.
    position: u64,
    length: u64,
}

enum Change {
    Put {
        record: Vec<u8>,
        attempts: u32,
        due: u64,
    },
    Update {
        id: u64,
        attempts: u32,
        due: u64,
    },
    Done {
        id: u64,
    },
}

/// An event taken for another attempt.
#[derive(Debug, PartialEq, Eq)]
pub struct Due {
    pub id: u64,
    /// How many times it has been tried.
    pub attempts: u32,
    pub record: Vec<u8>,
}

fn payload(kind: u8, id: u64, attempts: u32, due: u64, record: &[u8]) -> Vec<u8> {
    let mut payload = Vec::with_capacity(PREFIX + record.len());
    payload.push(kind);
    payload.extend(id.to_le_bytes());
    payload.extend(attempts.to_le_bytes());
    payload.extend(due.to_le_bytes());
    payload.extend(record);
    payload
}

/// Appends `payload` as a record. Every record marked `after_sync` shows that what is before
/// it reached the disk.
fn frame(payload: &[u8], after_sync: bool, salt: u32, into: &mut Vec<u8>) {
    let length = u32::try_from(payload.len()).expect("events are far below 4 GiB");
    segment::encode(payload, length, after_sync, salt, into);
}

impl Journal {
    pub fn open(path: &Path) -> io::Result<Self> {
        if !path.exists() {
            segment::create_file(path)?;
        }
        let mut waiting = BTreeMap::new();
        let mut next_id = 0;
        let mut unknown = false;
        let found = segment::recover_file(path, true, &mut |position, payload| {
            let Some((prefix, record)) = payload.split_at_checked(PREFIX) else {
                unknown = true;
                return;
            };
            let id = u64::from_le_bytes(prefix[1..9].try_into().expect("eight bytes"));
            let attempts = u32::from_le_bytes(prefix[9..13].try_into().expect("four bytes"));
            let due = u64::from_le_bytes(prefix[13..].try_into().expect("eight bytes"));
            next_id = next_id.max(id + 1);
            match prefix[0] {
                PUT => {
                    let entry = Entry {
                        attempts,
                        due,
                        position,
                        length: record.len() as u64,
                    };
                    waiting.insert(id, entry);
                }
                UPDATE => {
                    if let Some(entry) = waiting.get_mut(&id) {
                        (entry.attempts, entry.due) = (attempts, due);
                    }
                }
                DONE => {
                    waiting.remove(&id);
                }
                _ => unknown = true,
            }
        })?;
        if unknown {
            let problem = format!("{} holds a record of an unknown kind", path.display());
            return Err(io::Error::new(io::ErrorKind::InvalidData, problem));
        }
        let file = open_for_appending(path)?;
        file.sync_data()?;
        let queue = waiting.iter().map(|(&id, e)| (e.due, id)).collect();
        Ok(Self {
            path: path.to_path_buf(),
            file,
            salt: found.salt,
            bytes: found.bytes,
            next_id,
            waiting,
            queue,
            staged: Vec::new(),
        })
    }

    /// Adds an event. Like `update` and `done`, it takes effect at the next `commit`.
    pub fn put(&mut self, record: &[u8], attempts: u32, due: u64) {
        self.staged.push(Change::Put {
            record: record.to_vec(),
            attempts,
            due,
        });
    }

    pub fn update(&mut self, id: u64, attempts: u32, due: u64) {
        self.staged.push(Change::Update { id, attempts, due });
    }

    pub fn done(&mut self, id: u64) {
        self.staged.push(Change::Done { id });
    }

    /// Writes the changes and makes them durable.
    pub fn commit(&mut self) -> io::Result<()> {
        if self.staged.is_empty() {
            return Ok(());
        }
        let mut buffer = Vec::new();
        for change in std::mem::take(&mut self.staged) {
            let position = self.bytes + buffer.len() as u64;
            let first = buffer.is_empty();
            match change {
                Change::Put {
                    record,
                    attempts,
                    due,
                } => {
                    let id = self.next_id;
                    self.next_id += 1;
                    let payload = payload(PUT, id, attempts, due, &record);
                    frame(&payload, first, self.salt, &mut buffer);
                    let entry = Entry {
                        attempts,
                        due,
                        position,
                        length: record.len() as u64,
                    };
                    self.waiting.insert(id, entry);
                    self.queue.insert((due, id));
                }
                Change::Update { id, attempts, due } => {
                    let payload = payload(UPDATE, id, attempts, due, &[]);
                    frame(&payload, first, self.salt, &mut buffer);
                    if let Some(entry) = self.waiting.get_mut(&id) {
                        self.queue.remove(&(entry.due, id));
                        (entry.attempts, entry.due) = (attempts, due);
                        self.queue.insert((due, id));
                    }
                }
                Change::Done { id } => {
                    frame(&payload(DONE, id, 0, 0, &[]), first, self.salt, &mut buffer);
                    if let Some(entry) = self.waiting.remove(&id) {
                        self.queue.remove(&(entry.due, id));
                    }
                }
            }
        }
        self.file.write_all(&buffer)?;
        self.file.sync_data()?;
        self.bytes += buffer.len() as u64;
        self.compact_if_mostly_finished()
    }

    /// An event whose time has come. It is not handed out again until updated.
    pub fn take_due(&mut self, now: u64) -> io::Result<Option<Due>> {
        let Some(&(due, id)) = self.queue.first() else {
            return Ok(None);
        };
        if due > now {
            return Ok(None);
        }
        let entry = self.waiting[&id];
        let mut record = segment::read_record(&self.file, entry.position, self.salt)?;
        record.drain(..PREFIX);
        self.queue.remove(&(due, id));
        Ok(Some(Due {
            id,
            attempts: entry.attempts,
            record,
        }))
    }

    pub fn next_due(&self) -> Option<u64> {
        self.queue.first().map(|&(due, _)| due)
    }

    pub fn len(&self) -> usize {
        self.waiting.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The size of the file.
    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    /// Replaces the file with one that holds only the waiting events.
    fn compact_if_mostly_finished(&mut self) -> io::Result<()> {
        let live: u64 = self
            .waiting
            .values()
            .map(|entry| HEADER + PREFIX as u64 + entry.length)
            .sum();
        if self.bytes <= COMPACT_ABOVE || self.bytes <= 2 * (SEGMENT_HEADER + live) {
            return Ok(());
        }
        let temporary = self.path.with_extension("tmp");
        match fs::remove_file(&temporary) {
            Err(problem) if problem.kind() != io::ErrorKind::NotFound => return Err(problem),
            _ => {}
        }
        let (mut file, salt) = segment::create_file(&temporary)?;
        let mut bytes = SEGMENT_HEADER;
        let mut moved = self.waiting.clone();
        for (&id, entry) in &mut moved {
            let mut old = segment::read_record(&self.file, entry.position, self.salt)?;
            old.drain(..PREFIX);
            let mut buffer = Vec::new();
            // All of it is synced before the file is used, so every record says so.
            let payload = payload(PUT, id, entry.attempts, entry.due, &old);
            frame(&payload, true, salt, &mut buffer);
            file.write_all(&buffer)?;
            entry.position = bytes;
            bytes += buffer.len() as u64;
        }
        file.sync_all()?;
        fs::rename(&temporary, &self.path)?;
        sync_dir(self.path.parent().expect("the journal is in a directory"))?;
        self.file = open_for_appending(&self.path)?;
        (self.salt, self.bytes, self.waiting) = (salt, bytes, moved);
        Ok(())
    }
}

fn open_for_appending(path: &Path) -> io::Result<File> {
    OpenOptions::new().read(true).append(true).open(path)
}
