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

/// A written entry raft-rs hasn't handed to apply yet stays in memory past
/// the tail (its apply reads no log back: SE1752), until it is handed.
#[test]
fn written_entries_stay_until_handed_to_apply() {
    let (log, ents) = written(50);
    let mut s = GroupStorage::default();
    s.append(&ents);
    s.read_from(Arc::clone(&log) as Arc<dyn LogStore>, 7, 0);
    s.set_handed(50);
    assert!(s.entries.is_empty(), "handed and written: gone");
    // A large entry, written and committed but not handed yet.
    let big = ent(51, 6, 8 << 20);
    s.append(std::slice::from_ref(&big));
    let mut b = WriteBatch::default();
    b.group(7).entries = vec![big.clone()];
    log.write(&b, true).unwrap();
    s.set_written(51);
    assert_eq!(s.entries.len(), 1, "written, not handed: kept");
    assert_eq!(
        s.entries[0].data.as_ptr(),
        big.data.as_ptr(),
        "the same bytes"
    );
    s.set_handed(51);
    assert!(s.entries.is_empty(), "handed: gone");
    assert_eq!(read(&s, 51, 52), vec![51]);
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

/// Every index in `[lo, hi)` reads back as the entry with that index and
/// the term the log records for it.
fn assert_in_step(s: &GroupStorage, lo: u64, hi: u64) {
    let got = s
        .entries(lo, hi, None, GetEntriesContext::empty(false))
        .unwrap();
    assert_eq!(got.len() as u64, hi - lo);
    for (e, i) in got.iter().zip(lo..hi) {
        assert_eq!(e.index, i, "index {i} read back as entry {}", e.index);
        assert_eq!(Some(e.term), s.term_at(i), "index {i}'s term");
    }
}

/// SE1100: a new leader replaces the tail of a follower's log that memory
/// still holds (the simulator's log, or the newest entries under a tail):
/// the replaced entries leave memory, and every older index still reads its
/// own entry. Before, the replaced tail stayed in memory ahead of the new
/// entries, and each older index read the entry after it: a follower applied
/// an uncommitted entry of the old leader's in place of a committed one
/// (seeds `raft_idle` 460480716, `raft_gates` 710768527, `repl_gates` 893736347,
/// `shards` 237719439).
#[test]
fn an_append_that_replaces_held_entries_keeps_every_index_in_step() {
    // Everything held (no log store).
    let mut s = GroupStorage::default();
    s.append(&(1..=15).map(|i| ent(i, 7, 17)).collect::<Vec<_>>());
    s.append(&[ent(15, 8, 0)]);
    assert_eq!(s.last(), 15);
    assert_eq!(s.entries.len(), 15);
    assert_eq!(s.term_at(14), Some(7));
    assert_eq!(s.term_at(15), Some(8));
    assert_in_step(&s, 1, 16);
    // More entries after the replacement, and a replacement of several.
    s.append(&(16..=20).map(|i| ent(i, 8, 17)).collect::<Vec<_>>());
    s.append(&(12..=13).map(|i| ent(i, 9, 17)).collect::<Vec<_>>());
    assert_eq!(s.last(), 13);
    assert_eq!(s.entries.len(), 13);
    assert_in_step(&s, 1, 14);
    assert_eq!(s.term_at(11), Some(7));
    assert_eq!(s.term_at(12), Some(9));

    // With a log store: the tail holds part of what is replaced.
    let (log, ents) = written(30);
    let mut s = GroupStorage::default();
    s.append(&ents);
    s.read_from(log, 7, 10 * 1024);
    assert_eq!(s.entries.len(), 10, "21..=30 held");
    s.append(&(25..=26).map(|i| ent(i, 9, 100)).collect::<Vec<_>>());
    assert_eq!(s.last(), 26);
    assert_eq!(s.entries.len(), 6, "21..=24 kept, 25..=26 new");
    assert_eq!(s.reader.as_ref().unwrap().written, 24);
    assert_in_step(&s, 1, 27);
    assert_eq!(
        s.entries(19, 27, None, GetEntriesContext::empty(false))
            .unwrap()
            .iter()
            .map(|e| e.term)
            .collect::<Vec<_>>(),
        vec![2, 3, 3, 3, 3, 3, 9, 9]
    );
}

/// SE1103: a cached snapshot taken before the last membership change applied
/// here is not offered (its configuration is an older one), and a new one is
/// asked for.
#[test]
fn a_snapshot_older_than_the_applied_membership_is_not_offered() {
    let mut s = GroupStorage::default();
    s.append(&(1..=40).map(|i| ent(i, 2, 17)).collect::<Vec<_>>());
    let mut snap = Snapshot::default();
    snap.mut_metadata().index = 30;
    snap.mut_metadata().term = 2;
    snap.mut_metadata().mut_conf_state().voters = vec![1, 2, 3];
    snap.mut_metadata().mut_conf_state().learners = vec![4];
    s.checkpoint(snap);
    assert_eq!(s.snapshot(0, 1).unwrap().get_metadata().index, 30);
    assert!(!s.take_wanted());
    // 1 was removed at 35 (and may be added back as a learner after it).
    s.set_conf_floor(35);
    assert!(s.snapshot(0, 1).is_err());
    assert!(s.take_wanted(), "a new snapshot is asked for");
    // One taken at or after the change is offered.
    let mut newer = Snapshot::default();
    newer.mut_metadata().index = 38;
    newer.mut_metadata().term = 2;
    newer.mut_metadata().mut_conf_state().voters = vec![2, 3, 4];
    newer.mut_metadata().mut_conf_state().learners = vec![1];
    s.set_cached(newer);
    assert_eq!(s.snapshot(0, 1).unwrap().get_metadata().index, 38);
}

/// SE1113: a log store that reads ranges recovers a long log holding only
/// its newest entries (the rest as terms and sizes), and the group's log
/// built from that reads every entry back as it was written.
#[test]
fn a_lean_recovery_holds_only_the_tail_and_reads_the_rest_back() {
    use crate::logstore::{EngineLogStore, GroupWrite, RecoveredGroup};
    use sprig_engine::log::SyncMode;
    let dir = std::env::temp_dir().join(format!("sprig-raft-lean-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    // 300 entries of 64 KiB (terms change every 10): about 19 MiB.
    let ents: Vec<Entry> = (1..=300).map(|i| ent(i, 1 + i / 10, 64 << 10)).collect();
    {
        let s = EngineLogStore::open(&dir, SyncMode::Full, None).unwrap();
        for chunk in ents.chunks(50) {
            let mut b = WriteBatch::default();
            b.groups.push(GroupWrite {
                group: 7,
                entries: chunk.to_vec(),
                ..GroupWrite::default()
            });
            s.write(&b, true).unwrap();
        }
    }
    let s: Arc<dyn LogStore> = EngineLogStore::open(&dir, SyncMode::Full, None).unwrap();
    // The usual recovery holds every entry.
    let full = s.recover_from(&mut |_: &RecoveredGroup| Ok(0)).unwrap();
    assert_eq!(full[0].entries.len(), 300);
    assert!(full[0].skipped.sizes.is_empty());
    drop(full);
    // A lean one with a 1 MiB tail: the 16 newest are held, 284 skipped.
    let lean = s
        .recover_lean(&mut |_: &RecoveredGroup| Ok(0), 1 << 20)
        .unwrap();
    let rg = lean.into_iter().next().unwrap();
    assert_eq!(rg.entries.len(), 16);
    assert_eq!(rg.entries[0].index, 285);
    assert_eq!(rg.skipped.first, 1);
    assert_eq!(rg.skipped.sizes.len(), 284);
    assert_eq!(rg.skipped.terms[0], (1, 1));
    let mut g =
        GroupStorage::recovered_from(rg.hard_state.clone(), &rg.snapshot, &rg.skipped, rg.entries)
            .unwrap();
    g.read_from(Arc::clone(&s), 7, 1 << 20);
    assert!(g.mem_bytes() < 2 << 20, "{}", g.mem_bytes());
    assert_eq!(g.last(), 300);
    for i in [1, 9, 10, 11, 150, 284, 285, 300] {
        assert_eq!(g.term_at(i), Some(1 + i / 10), "term of {i}");
    }
    assert_eq!(g.bytes_between(0, 300), 300 * (64 << 10));
    // Every entry reads back as written, across the boundary.
    let got = g
        .entries(1, 301, None, GetEntriesContext::empty(false))
        .unwrap();
    assert_eq!(got.len(), 300);
    assert!(got.iter().zip(&ents).all(|(a, b)| a == b));
    // And a recovered log appends after its last entry as usual.
    g.append(&[ent(301, 31, 10)]);
    assert_eq!(g.last(), 301);
    assert_eq!(read(&g, 299, 302), vec![299, 300, 301]);
    drop(g);
    drop(s);
    let _ = std::fs::remove_dir_all(&dir);
}
