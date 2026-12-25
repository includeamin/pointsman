//! Events that will not be tried again, one JSON object to a line.
//!
//! With a size limit they are kept in two files of up to half of it each. When the current one is
//! full it replaces the older one, and the letters that one held are discarded.

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::SystemTime;

use base64::prelude::{Engine, BASE64_STANDARD};
use serde::Serialize;

use crate::binding::Mode;
use crate::log::sync_dir;
use crate::record::Record;

pub(super) struct DeadLetters {
    path: PathBuf,
    staged: Vec<u8>,
}

#[derive(Serialize)]
struct Letter<'a> {
    time: String,
    reason: &'a str,
    attempts: u32,
    mode: &'static str,
    attributes: &'a BTreeMap<String, String>,
    body_base64: String,
}

impl DeadLetters {
    /// Removes a line that a crash left unfinished, so that the next one starts cleanly.
    pub(super) fn open(path: PathBuf) -> io::Result<Self> {
        match OpenOptions::new().read(true).write(true).open(&path) {
            Ok(mut file) => cut_unfinished_line(&mut file)?,
            Err(problem) if problem.kind() == io::ErrorKind::NotFound => {}
            Err(problem) => return Err(problem),
        }
        Ok(Self {
            path,
            staged: Vec::new(),
        })
    }

    pub(super) fn add(&mut self, record: &Record, attempts: u32, reason: &str) {
        let letter = Letter {
            time: httpdate::fmt_http_date(SystemTime::now()),
            reason,
            attempts,
            mode: match record.mode {
                Mode::Binary => "binary",
                Mode::Structured => "structured",
            },
            attributes: &record.attributes,
            body_base64: BASE64_STANDARD.encode(&record.body),
        };
        serde_json::to_writer(&mut self.staged, &letter).expect("strings always serialize");
        self.staged.push(b'\n');
    }

    /// Writes the staged letters, keeping the files within `limit` bytes. Returns how many
    /// of the oldest letters that discarded.
    pub(super) fn commit(&mut self, limit: Option<u64>) -> io::Result<u64> {
        let half = limit.map_or(u64::MAX, |limit| limit / 2);
        let mut size = size(&self.path);
        let mut discarded = 0;
        let mut written = 0;
        while written < self.staged.len() {
            // As many whole lines as still fit. One too big for any file gets one to itself.
            let mut end = written;
            for line in self.staged[written..].split_inclusive(|&byte| byte == b'\n') {
                let fits = size + (end - written + line.len()) as u64 <= half;
                if !fits && (size > 0 || end > written) {
                    break;
                }
                end += line.len();
            }
            if end == written {
                discarded += self.rotate()?;
                size = 0;
                continue;
            }
            self.append(&self.staged[written..end])?;
            size += (end - written) as u64;
            written = end;
        }
        self.staged.clear();
        Ok(discarded)
    }

    fn append(&self, lines: &[u8]) -> io::Result<()> {
        // Opened each time, so that an operator may move the file away.
        let new = !self.path.exists();
        let mut file = OpenOptions::new()
            .append(true)
            .create(true)
            .open(&self.path)?;
        file.write_all(lines)?;
        file.sync_data()?;
        if new {
            sync_dir(self.directory())?;
        }
        Ok(())
    }

    /// Makes the current file the older one, returning how many letters the old one held.
    fn rotate(&self) -> io::Result<u64> {
        let older = older(&self.path);
        let discarded = match File::open(&older) {
            Ok(file) => count_lines(file)?,
            Err(problem) if problem.kind() == io::ErrorKind::NotFound => 0,
            Err(problem) => return Err(problem),
        };
        fs::rename(&self.path, older)?;
        sync_dir(self.directory())?;
        Ok(discarded)
    }

    fn directory(&self) -> &Path {
        self.path.parent().expect("the file is in a directory")
    }

    pub(super) fn bytes(&self) -> u64 {
        size(&self.path) + size(&older(&self.path))
    }
}

/// Where the letters of `path` go when it is full.
fn older(path: &Path) -> PathBuf {
    path.with_extension("old.jsonl")
}

fn size(path: &Path) -> u64 {
    fs::metadata(path).map_or(0, |file| file.len())
}

fn count_lines(mut file: File) -> io::Result<u64> {
    let mut chunk = [0; 4096];
    let mut lines = 0;
    loop {
        let read = file.read(&mut chunk)?;
        if read == 0 {
            return Ok(lines);
        }
        lines += chunk[..read].iter().filter(|&&byte| byte == b'\n').count() as u64;
    }
}

fn cut_unfinished_line(file: &mut File) -> io::Result<()> {
    let mut end = file.seek(SeekFrom::End(0))?;
    let mut chunk = [0; 4096];
    while end > 0 {
        let start = end.saturating_sub(chunk.len() as u64);
        let read = &mut chunk[..(end - start) as usize];
        file.seek(SeekFrom::Start(start))?;
        file.read_exact(read)?;
        if let Some(at) = read.iter().rposition(|&byte| byte == b'\n') {
            end = start + at as u64 + 1;
            break;
        }
        end = start;
    }
    file.set_len(end)
}
