//! Segment files: the record format, recovery and reading.
//!
//! A segment is named after the offset of its first record. It starts with a 16-byte header: a
//! magic number that includes the format version, a random salt and a CRC32C of both.
//!
//! Each record is a 12-byte header and a payload. The header is a word holding the payload
//! length and a flag, a salted CRC32C of that word and a CRC32C of the payload, all
//! little-endian.
//!
//! The flag marks the first record written after a sync, so it shows that everything before it
//! reached the disk. Damage with no such mark after it is in writes that were never confirmed,
//! and is cut off. The salt stops a payload, which comes from outside, from posing as one.

use std::collections::hash_map::RandomState;
use std::fs::{self, File, OpenOptions};
use std::hash::BuildHasher;
use std::io::{self, BufReader, Read, Seek, SeekFrom, Write};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::Arc;

use super::{sync_dir, Shared, SyncFn};

pub(crate) const HEADER: u64 = 12;
pub(crate) const SEGMENT_HEADER: u64 = 16;
/// The longest payload; the top bit of the length word is the flag.
pub(super) const MAX_RECORD: u32 = AFTER_SYNC - 1;

const AFTER_SYNC: u32 = 1 << 31;
const MAGIC: [u8; 8] = *b"PMLOG\0\0\x01";

#[derive(Debug, Clone, Copy)]
pub(super) struct Segment {
    pub base: u64,
    /// The length of the file.
    pub bytes: u64,
    pub salt: u32,
}

pub(super) fn path(dir: &Path, base: u64) -> PathBuf {
    dir.join(format!("{base:020}.log"))
}

pub(crate) fn encode(record: &[u8], length: u32, after_sync: bool, salt: u32, into: &mut Vec<u8>) {
    let word = length | if after_sync { AFTER_SYNC } else { 0 };
    let word = word.to_le_bytes();
    into.extend_from_slice(&word);
    into.extend_from_slice(&crc32c::crc32c_append(salt, &word).to_le_bytes());
    into.extend_from_slice(&crc32c::crc32c(record).to_le_bytes());
    into.extend_from_slice(record);
}

/// Creates an empty segment and makes it durable.
pub(super) fn create(dir: &Path, base: u64) -> io::Result<(File, Segment)> {
    let (file, salt) = create_file(&path(dir, base))?;
    let segment = Segment {
        base,
        bytes: SEGMENT_HEADER,
        salt,
    };
    Ok((file, segment))
}

/// Creates a file that holds no records yet, and returns it with its salt.
pub(crate) fn create_file(path: &Path) -> io::Result<(File, u32)> {
    let mut file = OpenOptions::new()
        .append(true)
        .create_new(true)
        .open(path)?;
    // The standard library seeds this from the operating system's randomness.
    let salt = RandomState::new().hash_one(path) as u32;
    let mut header = MAGIC.to_vec();
    header.extend_from_slice(&salt.to_le_bytes());
    header.extend_from_slice(&crc32c::crc32c(&header).to_le_bytes());
    file.write_all(&header)?;
    file.sync_all()?;
    sync_dir(path.parent().expect("the file is in a directory"))?;
    Ok((file, salt))
}

pub(crate) struct Recovered {
    pub salt: u32,
    /// Length of the file.
    pub bytes: u64,
    pub records: u64,
}

/// Checks a file of records, handing each one's position and payload to `visit`. If the file may
/// have been in the middle of a write, an unfinished one is cut off; other damage is an error.
pub(crate) fn recover_file(
    path: &Path,
    may_be_unfinished: bool,
    visit: &mut dyn FnMut(u64, &[u8]),
) -> io::Result<Recovered> {
    let size = fs::metadata(path)?.len();
    let mut file = BufReader::new(File::open(path)?);
    let Some(salt) = read_salt(&mut file)? else {
        // Records are only written once the header is durable.
        if may_be_unfinished && size <= SEGMENT_HEADER {
            fs::remove_file(path)?;
            let (_, salt) = create_file(path)?;
            return Ok(Recovered {
                salt,
                bytes: SEGMENT_HEADER,
                records: 0,
            });
        }
        return Err(corrupt(path, 0));
    };
    let scan = scan(&mut file, size, salt, visit)?;
    if scan.bytes < size {
        if !may_be_unfinished || written_after(path, scan.bytes, salt)? {
            return Err(corrupt(path, scan.bytes));
        }
        eprintln!(
            "warning: cutting {} bytes of an unfinished write from {}",
            size - scan.bytes,
            path.display()
        );
        let file = OpenOptions::new().write(true).open(path)?;
        file.set_len(scan.bytes)?;
        file.sync_all()?;
    }
    Ok(Recovered {
        salt,
        bytes: scan.bytes,
        records: scan.records,
    })
}

/// The payload of the record at `position`.
pub(crate) fn read_record(file: &File, position: u64, salt: u32) -> io::Result<Vec<u8>> {
    let mut header = [0; HEADER as usize];
    file.read_exact_at(&mut header, position)?;
    let header = Header::read(&mut &header[..])?;
    if header.is_intact(salt) {
        let mut payload = vec![0; header.length() as usize];
        file.read_exact_at(&mut payload, position + HEADER)?;
        if crc32c::crc32c(&payload) == header.payload_crc {
            return Ok(payload);
        }
    }
    Err(damaged(format!("the record at byte {position} is corrupt")))
}

/// The salt, if the file starts with an intact segment header.
fn read_salt(from: &mut impl Read) -> io::Result<Option<u32>> {
    let mut header = [0; SEGMENT_HEADER as usize];
    match from.read_exact(&mut header) {
        Err(problem) if problem.kind() == io::ErrorKind::UnexpectedEof => return Ok(None),
        other => other?,
    }
    let word = |at: usize| u32::from_le_bytes(header[at..at + 4].try_into().expect("four bytes"));
    let intact = header[..8] == MAGIC && crc32c::crc32c(&header[..12]) == word(12);
    Ok(intact.then(|| word(8)))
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
        let last = index + 1 == bases.len();
        let found = recover_file(&path(dir, base), last, &mut |_, _| {})?;
        next = base + found.records;
        segments.push(Segment {
            base,
            bytes: found.bytes,
            salt: found.salt,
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

fn corrupt(path: &Path, at: u64) -> io::Error {
    damaged(format!("{} is corrupt at byte {at}", path.display()))
}

struct Scan {
    records: u64,
    /// Length of the segment up to the first record that is not intact.
    bytes: u64,
}

fn scan(
    file: &mut impl Read,
    size: u64,
    salt: u32,
    visit: &mut dyn FnMut(u64, &[u8]),
) -> io::Result<Scan> {
    let (mut records, mut bytes) = (0, SEGMENT_HEADER);
    let mut payload = Vec::new();
    while size - bytes >= HEADER {
        let header = Header::read(file)?;
        let length = u64::from(header.length());
        if !header.is_intact(salt) || length > size - bytes - HEADER {
            break;
        }
        payload.resize(header.length() as usize, 0);
        file.read_exact(&mut payload)?;
        if crc32c::crc32c(&payload) != header.payload_crc {
            break;
        }
        visit(bytes, &payload);
        records += 1;
        bytes += HEADER + length;
    }
    Ok(Scan { records, bytes })
}

/// Whether an intact record marked as written after a sync starts anywhere from `from` on. The
/// damage there may hide where records begin, so every position is tried.
fn written_after(path: &Path, from: u64, salt: u32) -> io::Result<bool> {
    let mut file = File::open(path)?;
    file.seek(SeekFrom::Start(from))?;
    let mut rest = Vec::new();
    file.read_to_end(&mut rest)?;
    Ok((0..rest.len()).any(|at| {
        let mut from = &rest[at..];
        Header::read(&mut from).is_ok_and(|header| {
            header.after_sync()
                && header.is_intact(salt)
                && from
                    .get(..header.length() as usize)
                    .is_some_and(|payload| crc32c::crc32c(payload) == header.payload_crc)
        })
    }))
}

struct Header {
    /// The length and the flag.
    word: u32,
    word_crc: u32,
    payload_crc: u32,
}

impl Header {
    fn read(from: &mut impl Read) -> io::Result<Self> {
        let mut next = || -> io::Result<u32> {
            let mut bytes = [0; 4];
            from.read_exact(&mut bytes)?;
            Ok(u32::from_le_bytes(bytes))
        };
        Ok(Self {
            word: next()?,
            word_crc: next()?,
            payload_crc: next()?,
        })
    }

    fn length(&self) -> u32 {
        self.word & MAX_RECORD
    }

    fn after_sync(&self) -> bool {
        self.word & AFTER_SYNC != 0
    }

    fn is_intact(&self, salt: u32) -> bool {
        crc32c::crc32c_append(salt, &self.word.to_le_bytes()) == self.word_crc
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
    salt: u32,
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
        let segment = {
            let segments = self.shared.segments();
            self.next = self.next.max(segments[0].base);
            let after = segments.partition_point(|segment| segment.base <= self.next);
            segments[after - 1]
        };
        if self
            .open
            .as_ref()
            .is_none_or(|open| open.base != segment.base || open.at > self.next)
        {
            let file = File::open(path(&self.shared.log_dir, segment.base))?;
            let mut file = BufReader::new(file);
            file.seek(SeekFrom::Start(SEGMENT_HEADER))?;
            self.open = Some(Open {
                base: segment.base,
                salt: segment.salt,
                at: segment.base,
                file,
            });
        }
        let open = self.open.as_mut().expect("opened above");
        loop {
            let header = Header::read(&mut open.file)?;
            if !header.is_intact(open.salt) {
                return Err(damaged(format!("offset {} is corrupt", open.at)));
            }
            let mut payload = vec![0; header.length() as usize];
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
