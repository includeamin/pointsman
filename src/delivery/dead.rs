//! Events that will not be tried again, one JSON object to a line.

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::PathBuf;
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

    pub(super) fn commit(&mut self) -> io::Result<()> {
        if self.staged.is_empty() {
            return Ok(());
        }
        // Opened each time, so that an operator may move the file away.
        let new = !self.path.exists();
        let mut file = OpenOptions::new()
            .append(true)
            .create(true)
            .open(&self.path)?;
        file.write_all(&self.staged)?;
        file.sync_data()?;
        if new {
            sync_dir(self.path.parent().expect("the file is in a directory"))?;
        }
        self.staged.clear();
        Ok(())
    }

    pub(super) fn bytes(&self) -> u64 {
        fs::metadata(&self.path).map_or(0, |file| file.len())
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
