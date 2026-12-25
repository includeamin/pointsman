use std::fs;

use pointsman::delivery::journal::{Due, Journal};
use tempfile::TempDir;

fn due(id: u64, attempts: u32, record: &[u8]) -> Option<Due> {
    Some(Due {
        id,
        attempts,
        record: record.to_vec(),
    })
}

#[test]
fn hands_out_events_when_their_time_comes_earliest_first() {
    let dir = TempDir::new().unwrap();
    let mut journal = Journal::open(&dir.path().join("j")).unwrap();
    journal.put(b"later", 1, 200);
    journal.put(b"sooner", 2, 100);
    journal.commit().unwrap();
    assert_eq!(journal.len(), 2);
    assert_eq!(journal.next_due(), Some(100));
    assert_eq!(journal.take_due(99).unwrap(), None);
    let first = journal.take_due(500).unwrap().unwrap();
    assert_eq!((first.attempts, &first.record[..]), (2, &b"sooner"[..]));
    let second = journal.take_due(500).unwrap().unwrap();
    assert_eq!(second.record, b"later");
    assert_ne!(first.id, second.id);
    assert_eq!(journal.take_due(500).unwrap(), None);
    assert_eq!(journal.next_due(), None);
}

#[test]
fn updates_and_removals_survive_reopening() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("j");
    let mut journal = Journal::open(&path).unwrap();
    journal.put(b"a", 1, 100);
    journal.put(b"b", 1, 100);
    journal.commit().unwrap();
    let a = journal.take_due(100).unwrap().unwrap();
    let b = journal.take_due(100).unwrap().unwrap();
    journal.update(a.id, 2, 300);
    journal.done(b.id);
    journal.commit().unwrap();
    drop(journal);
    let mut journal = Journal::open(&path).unwrap();
    assert_eq!(journal.len(), 1);
    assert_eq!(journal.take_due(299).unwrap(), None);
    assert_eq!(journal.take_due(300).unwrap(), due(a.id, 2, b"a"));
    // New events never reuse the id of one that is still waiting.
    journal.put(b"c", 1, 0);
    journal.commit().unwrap();
    assert_ne!(journal.take_due(0).unwrap().unwrap().id, a.id);
}

#[test]
fn an_event_taken_but_not_settled_is_handed_out_again_after_reopening() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("j");
    let mut journal = Journal::open(&path).unwrap();
    journal.put(b"a", 1, 0);
    journal.commit().unwrap();
    assert!(journal.take_due(0).unwrap().is_some());
    drop(journal);
    assert!(Journal::open(&path).unwrap().take_due(0).unwrap().is_some());
}

#[test]
fn a_torn_write_is_cut_off_and_other_damage_is_refused() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("j");
    let mut journal = Journal::open(&path).unwrap();
    journal.put(b"first", 1, 0);
    journal.commit().unwrap();
    let one = journal.bytes() as usize;
    journal.put(b"second", 1, 0);
    journal.commit().unwrap();
    drop(journal);
    let bytes = fs::read(&path).unwrap();

    fs::write(&path, &bytes[..bytes.len() - 1]).unwrap();
    assert_eq!(Journal::open(&path).unwrap().len(), 1);

    let mut damaged = bytes.clone();
    damaged[one - 1] ^= 0xff;
    fs::write(&path, damaged).unwrap();
    let problem = Journal::open(&path).err().expect("refused").to_string();
    assert!(problem.contains("corrupt"), "{problem}");
}

#[test]
fn space_used_by_finished_events_is_reclaimed() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("j");
    let mut journal = Journal::open(&path).unwrap();
    journal.put(b"stays", 3, 900);
    journal.commit().unwrap();
    for _ in 0..100 {
        journal.put(&[7; 64 * 1024], 1, 0);
        journal.commit().unwrap();
        let done = journal.take_due(0).unwrap().unwrap();
        journal.done(done.id);
        journal.commit().unwrap();
    }
    assert!(journal.bytes() < 2 << 20, "{} bytes", journal.bytes());
    assert_eq!(journal.bytes(), fs::metadata(&path).unwrap().len());
    drop(journal);
    let mut journal = Journal::open(&path).unwrap();
    assert_eq!(journal.len(), 1);
    let stays = journal.take_due(900).unwrap().unwrap();
    assert_eq!((stays.attempts, &stays.record[..]), (3, &b"stays"[..]));
}
