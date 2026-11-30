use super::*;
use crate::logstore::{MemLogStore, WriteBatch};

fn ent(index: u64, term: u64, len: usize) -> Entry {
    Entry {
        index,
        term,
        data: vec![u8::try_from(index % 251).unwrap_or(0); len].into(),
        ..Entry::default()
    }
}

/// A log of entries 1..=n (1 KiB each, terms changing every 10), written
/// to a log store as group 7.
fn written(n: u64) -> (Arc<MemLogStore>, Vec<Entry>) {
    let log = MemLogStore::new();
    let ents: Vec<Entry> = (1..=n).map(|i| ent(i, 1 + i / 10, 1024)).collect();
    let mut b = WriteBatch::default();
    b.group(7).entries = ents.clone();
    log.write(&b, true).unwrap();
    (log, ents)
}

fn read(s: &GroupStorage, lo: u64, hi: u64) -> Vec<u64> {
    s.entries(lo, hi, None, GetEntriesContext::empty(false))
        .unwrap()
        .iter()
        .map(|e| e.index)
        .collect()
}

#[test]
fn written_entries_past_the_tail_leave_memory_and_read_back() {
    let (log, ents) = written(100);
    let mut s = GroupStorage::default();
    s.append(&ents);
    let all = s.mem_bytes();
    s.read_from(log, 7, 10 * 1024);
    assert!(s.mem_bytes() < all / 5, "{} of {all}", s.mem_bytes());
    assert_eq!(s.entries.len(), 10, "the 10 newest stay");
    // Across the boundary, in order, with the data the log holds.
    let got = s
        .entries(40, 101, None, GetEntriesContext::empty(false))
        .unwrap();
    assert_eq!(got.len(), 61);
    assert_eq!(got[0], ents[39]);
    assert_eq!(got[60], ents[99]);
    // Terms and sizes without reading.
    assert_eq!(s.term_at(55), Some(6));
    assert_eq!(s.term_at(9), Some(1));
    assert_eq!(s.term_at(101), None);
    assert_eq!(s.bytes_between(0, 100), 100 * 1024);
    assert_eq!(s.bytes_between(50, 60), 10 * 1024);
}

#[test]
fn a_size_limit_reads_only_what_it_needs() {
    let (log, ents) = written(100);
    let mut s = GroupStorage::default();
    s.append(&ents);
    s.read_from(log, 7, 0);
    // raft-rs counts each entry's encoded size (data plus a few bytes).
    let got = s
        .entries(1, 101, Some(5 * 1100), GetEntriesContext::empty(false))
        .unwrap();
    assert_eq!(got.len(), 5);
    assert_eq!(got[4].index, 5);
}

#[test]
fn unwritten_entries_stay_until_written() {
    let (log, ents) = written(50);
    let mut s = GroupStorage::default();
    s.append(&ents);
    s.read_from(log, 7, 0);
    assert!(s.entries.is_empty());
    // 51..=60 are appended but not written yet.
    let more: Vec<Entry> = (51..=60).map(|i| ent(i, 6, 1024)).collect();
    s.append(&more);
    s.set_written(50);
    assert_eq!(s.entries.len(), 10, "not written: kept");
    assert_eq!(read(&s, 45, 61), (45..=60).collect::<Vec<_>>());
    let mut b = WriteBatch::default();
    b.group(7).entries = more;
    let log2 = s.reader.as_ref().unwrap().log.clone();
    log2.write(&b, true).unwrap();
    s.set_written(60);
    assert!(s.entries.is_empty());
    assert_eq!(read(&s, 58, 61), vec![58, 59, 60]);
}

#[test]
fn an_append_that_replaces_read_back_entries_starts_over_there() {
    let (log, ents) = written(30);
    let mut s = GroupStorage::default();
    s.append(&ents);
    s.read_from(log, 7, 0);
    // A new leader replaces 21.. with term 9 entries.
    let new: Vec<Entry> = (21..=25).map(|i| ent(i, 9, 100)).collect();
    s.append(&new);
    assert_eq!(s.last(), 25);
    assert_eq!(s.term_at(21), Some(9));
    assert_eq!(s.term_at(20), Some(3));
    assert_eq!(s.entries.len(), 5, "the new ones aren't written");
    assert_eq!(s.reader.as_ref().unwrap().written, 20);
    assert_eq!(s.bytes_between(20, 25), 500);
    let got = s
        .entries(19, 26, None, GetEntriesContext::empty(false))
        .unwrap();
    assert_eq!(
        got.iter().map(|e| e.term).collect::<Vec<_>>(),
        vec![2, 3, 9, 9, 9, 9, 9]
    );
}

#[test]
fn trims_keep_terms_and_sizes_in_step() {
    let (log, ents) = written(100);
    let mut s = GroupStorage::default();
    s.append(&ents);
    s.read_from(log, 7, 20 * 1024);
    let mut snap = Snapshot::default();
    snap.mut_metadata().index = 45;
    snap.mut_metadata().term = 5;
    s.trim(&snap);
    assert_eq!(s.snapshot_index(), 45);
    assert_eq!(s.term_at(45), Some(5));
    assert_eq!(
        s.term_at(46),
        Some(5),
        "the run that held 46 starts there now"
    );
    assert_eq!(s.term_at(50), Some(6));
    assert_eq!(s.term_at(44), None);
    assert_eq!(s.bytes_between(0, 100), 55 * 1024);
    assert_eq!(read(&s, 46, 50), vec![46, 47, 48, 49]);
    assert!(
        s.entries(45, 50, None, GetEntriesContext::empty(false))
            .is_err()
    );
    // A trim past everything held.
    snap.mut_metadata().index = 100;
    snap.mut_metadata().term = 11;
    s.trim(&snap);
    assert_eq!(s.last(), 100);
    assert!(s.terms.is_empty() && s.sizes.is_empty() && s.entries.is_empty());
}

#[test]
fn without_a_log_store_everything_stays() {
    let (_, ents) = written(100);
    let mut s = GroupStorage::default();
    s.append(&ents);
    s.set_written(100);
    assert_eq!(s.entries.len(), 100);
    assert_eq!(read(&s, 1, 101).len(), 100);
}

#[test]
fn a_shorter_tail_drops_more() {
    let (log, ents) = written(100);
    let mut s = GroupStorage::default();
    s.append(&ents);
    s.read_from(log, 7, 50 * 1024);
    assert_eq!(s.entries.len(), 50);
    s.set_tail_bytes(5 * 1024);
    assert_eq!(s.entries.len(), 5);
}
