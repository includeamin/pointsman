//! Segment files: the record format, recovery and reading.
//!
//! A segment is named after the offset of its first record. Each record is a 12-byte header and
//! a payload. The header is the payload length, a CRC32C of that length and a CRC32C of the
//! payload, all little-endian. The length has its own checksum so that a damaged one is not
//! mistaken for a record torn by a crash, which would discard everything after it.

use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::Arc;

use super::{sync_dir, Shared, SyncFn};

pub(super) const HEADER: u64 = 12;

#[derive(Debug, Clone, Copy)]
pub(super) struct Segment {
    pub base: u64,
    pub bytes: u64,
}

pub(super) fn path(dir: &Path, base: u64) -> PathBuf {
    dir.join(format!("{base:020}.log"))
}

pub(super) fn encode(record: &[u8], length: u32, into: &mut Vec<u8>) {
    let length = length.to_le_bytes();
    into.extend_from_slice(&length);
    into.extend_from_slice(&crc32c::crc32c(&length).to_le_bytes());
    into.extend_from_slice(&crc32c::crc32c(record).to_le_bytes());
    into.extend_from_slice(record);
}

/// Creates an empty segment and makes its existence durable.
pub(super) fn create(dir: &Path, base: u64) -> io::Result<File> {
    let file = OpenOptions::new()
        .append(true)
        .create_new(true)
        .open(path(dir, base))?;
    sync_dir(dir)?;
    Ok(file)
}

/// Checks every segment and returns them, the file to append to and the next offset.
pub(super) fn recover(dir: &Path, sync: &SyncFn) -> io::Result<(Vec<Segment>, File, u64)> {
    let mut bases = Vec::new();
    for entry in fs::read_dir(dir)? {
        let name = entry?.file_name();
        let base = name.to_str().and_then(|name| name.strip_suffix(".log"));
        if let Some(base) = base.and_then(|base| base.parse::<u64>().ok()) {
            bases.push(base);
        }
    }
    bases.sort_unstable();
    if bases.is_empty() {
        create(dir, 0)?;
        bases.push(0);
    }

    let mut segments = Vec::with_capacity(bases.len());
    let mut next = bases[0];
    for (index, &base) in bases.iter().enumerate() {
        if base != next {
            return Err(damaged(format!(
                "a segment is missing before offset {base}"
            )));
        }
        let path = path(dir, base);
        let scan = scan(&path)?;
        let last = index + 1 == bases.len();
        match scan.end {
            End::Clean => {}
            End::Torn if last => {
                let file = OpenOptions::new().write(true).open(&path)?;
                file.set_len(scan.bytes)?;
                file.sync_all()?;
            }
            End::Torn | End::Corrupt => {
                return Err(damaged(format!(
                    "{} is corrupt at byte {}",
                    path.display(),
                    scan.bytes
                )));
            }
        }
        next = base + scan.records;
        segments.push(Segment {
            base,
            bytes: scan.bytes,
        });
    }

    let active = OpenOptions::new()
        .append(true)
        .open(path(dir, bases[bases.len() - 1]))?;
    // A process that crashed may have left records that were written but never synced.
    sync(&active)?;
    Ok((segments, active, next))
}

fn damaged(problem: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, problem)
}

struct Scan {
    records: u64,
    /// Length of the intact records.
    bytes: u64,
    end: End,
}

enum End {
    Clean,
    /// What an interrupted write leaves behind: it can only be at the very end.
    Torn,
    Corrupt,
}

fn scan(path: &Path) -> io::Result<Scan> {
    let file = File::open(path)?;
    let size = file.metadata()?.len();
    let mut file = BufReader::new(file);
    let (mut records, mut bytes) = (0, 0);
    let mut payload = Vec::new();
    let end = loop {
        let left = size - bytes;
        if left == 0 {
            break End::Clean;
        }
        if left < HEADER {
            break End::Torn;
        }
        let header = Header::read(&mut file)?;
        if !header.length_is_intact() {
            // A file can grow before its contents arrive, leaving zeros.
            file.seek(SeekFrom::Start(bytes))?;
            break if only_zeros(&mut file)? {
                End::Torn
            } else {
                End::Corrupt
            };
        }
        let length = u64::from(header.length);
        if length > left - HEADER {
            break End::Torn;
        }
        payload.resize(header.length as usize, 0);
        file.read_exact(&mut payload)?;
        if crc32c::crc32c(&payload) != header.payload_crc {
            break if only_zeros(&mut file)? {
                End::Torn
            } else {
                End::Corrupt
            };
        }
        records += 1;
        bytes += HEADER + length;
    };
    Ok(Scan {
        records,
        bytes,
        end,
    })
}

/// Whether nothing but zeros is left to read, including when nothing is left at all.
fn only_zeros(reader: &mut impl Read) -> io::Result<bool> {
    let mut chunk = [0; 4096];
    loop {
        match reader.read(&mut chunk)? {
            0 => return Ok(true),
            read if chunk[..read].iter().any(|&byte| byte != 0) => return Ok(false),
            _ => {}
        }
    }
}

struct Header {
    length: u32,
    length_crc: u32,
    payload_crc: u32,
}

impl Header {
    fn read(from: &mut impl Read) -> io::Result<Self> {
        let mut word = || -> io::Result<u32> {
            let mut bytes = [0; 4];
            from.read_exact(&mut bytes)?;
            Ok(u32::from_le_bytes(bytes))
        };
        Ok(Self {
            length: word()?,
            length_crc: word()?,
            payload_crc: word()?,
        })
    }

    fn length_is_intact(&self) -> bool {
        crc32c::crc32c(&self.length.to_le_bytes()) == self.length_crc
    }
}

/// Reads stored records in order.
pub struct Reader {
    shared: Arc<Shared>,
    next: u64,
    open: Option<Open>,
}

struct Open {
    base: u64,
    /// The offset of the record at the file's position.
    at: u64,
    file: BufReader<File>,
}

impl Reader {
    pub(super) fn new(shared: Arc<Shared>, from: u64) -> Self {
        Self {
            shared,
            next: from,
            open: None,
        }
    }

    /// The next record and its offset, or `None` if there is nothing more yet. Records before
    /// the oldest one still kept are skipped.
    pub fn next_record(&mut self) -> io::Result<Option<(u64, Vec<u8>)>> {
        if self.next >= self.shared.next.load(Ordering::Acquire) {
            return Ok(None);
        }
        let base = {
            let segments = self.shared.segments();
            self.next = self.next.max(segments[0].base);
            let after = segments.partition_point(|segment| segment.base <= self.next);
            segments[after - 1].base
        };
        if self
            .open
            .as_ref()
            .is_none_or(|open| open.base != base || open.at > self.next)
        {
            self.open = Some(Open {
                base,
                at: base,
                file: BufReader::new(File::open(path(&self.shared.log_dir, base))?),
            });
        }
        let open = self.open.as_mut().expect("opened above");
        loop {
            let header = Header::read(&mut open.file)?;
            if !header.length_is_intact() {
                return Err(damaged(format!("offset {} is corrupt", open.at)));
            }
            let mut payload = vec![0; header.length as usize];
            open.file.read_exact(&mut payload)?;
            open.at += 1;
            if open.at <= self.next {
                continue;
            }
            if crc32c::crc32c(&payload) != header.payload_crc {
                return Err(damaged(format!("offset {} is corrupt", self.next)));
            }
            let offset = self.next;
            self.next += 1;
            return Ok(Some((offset, payload)));
        }
    }
}
