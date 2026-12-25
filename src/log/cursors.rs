//! One small file per destination, replaced atomically.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::{self, Write};
use std::path::Path;

use super::sync_dir;

/// Reads every cursor. One beyond `end` is pulled back to it: with `durability: interval` a
/// power failure can lose records a destination had already finished, and new records will
/// reuse their offsets.
pub(super) fn load(dir: &Path, end: u64) -> io::Result<BTreeMap<String, u64>> {
    let mut cursors = BTreeMap::new();
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().into_owned();
        // Destination names have no dots, so this is a save that never finished.
        if name.contains('.') {
            continue;
        }
        let text = fs::read_to_string(entry.path())?;
        let mut offset = parse(&text).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidData,
                format!("the cursor of `{name}` is corrupt"),
            )
        })?;
        if offset > end {
            offset = end;
            save(dir, &name, offset)?;
        }
        cursors.insert(name, offset);
    }
    Ok(cursors)
}

pub(super) fn save(dir: &Path, name: &str, offset: u64) -> io::Result<()> {
    let temporary = dir.join(format!("{name}.tmp"));
    let mut file = File::create(&temporary)?;
    let number = offset.to_string();
    writeln!(file, "{number} {:08x}", crc32c::crc32c(number.as_bytes()))?;
    file.sync_all()?;
    fs::rename(&temporary, dir.join(name))?;
    sync_dir(dir)
}

fn parse(text: &str) -> Option<u64> {
    let (number, crc) = text.strip_suffix('\n')?.split_once(' ')?;
    let intact = u32::from_str_radix(crc, 16).ok()? == crc32c::crc32c(number.as_bytes());
    number.parse().ok().filter(|_| intact)
}
