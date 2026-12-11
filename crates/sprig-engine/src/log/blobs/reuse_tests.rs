//! Files written again from the pool (SE1450): in place, and never read
//! back with an earlier life's records as new, whatever a crash cut.

use super::*;
use crate::log::Payload;

fn dir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("sprig-blobreuse-{name}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&d);
    d
}

fn pick(n: &[u8]) -> bool {
    n.first() == Some(&b'K')
}

/// A note of `len` bytes that differs by `i`.
fn note(i: u64, len: usize) -> Vec<u8> {
    let mut v = vec![b'K'];
    let mut x = i.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    while v.len() < len {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        v.extend_from_slice(&x.to_le_bytes());
    }
    v.truncate(len);
    v
}

fn entry(n: &[u8]) -> Vec<u8> {
    let mut p = Payload::new();
    p.put(crate::store::Cf::Data, b"k", b"v");
    p.note(n);
    p.into_bytes()
}

/// Blobs whose files roll past `roll` bytes, freed at once.
fn open_small(d: &Path, roll: u64) -> Arc<NoteBlobs> {
    let mut b = NoteBlobs::open(d, SyncMode::Off, pick, true).unwrap();
    let m = Arc::get_mut(&mut b).unwrap();
    m.roll_bytes = roll;
    m.idle_after = Duration::from_millis(20);
    *lock(&b.grace) = Duration::ZERO;
    b
}

fn collect_now(b: &NoteBlobs, first: u64) -> usize {
    *lock(&b.next_collect) = None;
    b.collect(&|_| Some(first))
}

/// A note of 4,000 bytes makes a record of 4,032: 16 to a 64 KiB file.
const NOTE: usize = 4000;
const REC: u64 = (HEAD + NOTE) as u64;
const ROLL: u64 = 64 << 10;

/// Writes entries `from..=to` of `unit`, each synced; returns what the log
/// would keep for each.
fn write(b: &NoteBlobs, unit: u64, from: u64, to: u64) -> BTreeMap<u64, (Vec<u8>, Vec<u8>)> {
    let mut out = BTreeMap::new();
    for i in from..=to {
        let data = entry(&note(i, NOTE));
        let stored = b.take_out(unit, i, 1, &data).unwrap().unwrap();
        b.persist(true).unwrap();
        out.insert(i, (data, stored));
    }
    out
}

fn ino(p: &Path) -> u64 {
    use std::os::unix::fs::MetadataExt;
    fs::metadata(p).unwrap().ino()
}

/// A freed file goes to the pool under its id, and the next file is that
/// file renamed and written from the start: the same blocks, the same
/// size, no new ones. A reopened store reads every note back.
#[test]
fn a_freed_file_is_written_again_in_place() {
    let d = dir("inplace");
    let b = open_small(&d, ROLL);
    let mut kept = write(&b, 7, 1, 40);
    assert_eq!(b.file_ids(), vec![1, 2, 3]);
    let inode2 = ino(&d.join(blob_name(2)));
    assert_eq!(
        collect_now(&b, 33),
        2,
        "files 1 and 2 hold only entries before 33"
    );
    assert_eq!(b.pool_files(), (2, 2 * 16 * REC));
    assert!(d.join(pool_name(2)).exists() && !d.join(blob_name(2)).exists());
    assert!(!d.join(sum_name(2)).exists());
    kept.extend(write(&b, 7, 41, 56));
    // File 3 rolled at entry 49: file 4 is pool file 2, written again.
    assert_eq!(b.file_ids(), vec![3, 4]);
    assert_eq!(b.reused_files(), 1);
    assert_eq!(ino(&d.join(blob_name(4))), inode2, "the same file");
    assert_eq!(
        fs::metadata(d.join(blob_name(4))).unwrap().len(),
        16 * REC,
        "written in place: no larger"
    );
    assert_eq!(b.pool_files().0, 1);
    drop(b);
    let b = open_small(&d, ROLL);
    assert_eq!(
        b.tail,
        Some((4, 8 * REC)),
        "the scan stops at the earlier life"
    );
    assert_eq!(
        lock(&b.sums).get(&4).unwrap().units,
        BTreeMap::from([(7, 56)])
    );
    for (i, (data, stored)) in kept.range(33..) {
        assert_eq!(
            &b.put_back(7, *i, 1, stored).unwrap().unwrap(),
            data,
            "entry {i}"
        );
    }
    assert_eq!(b.pool_files().0, 1, "the pool file is found again");
    // Ids go on past the pool file's name.
    kept.extend(write(&b, 7, 57, 70));
    assert!(b.file_ids().iter().all(|id| *id != 1), "{:?}", b.file_ids());
    assert_eq!(b.reused_files(), 1);
    assert_eq!(*b.file_ids().last().unwrap(), 5);
    let _ = fs::remove_dir_all(&d);
}

/// Sealed (SE2070): a file written again from the pool gets a new header,
/// so a new key. Its earlier life reads as noise, the scan stops there,
/// the file stays its size, and every note reads back after a reopen.
#[test]
fn a_sealed_file_is_written_again_in_place() {
    let d = dir("sealed");
    let kek =
        crate::crypt::LocalKek::from_secret(&crate::crypt::Secret::new([5; 32]), "t").unwrap();
    let ring = Keyring::in_memory(Arc::new(kek)).unwrap();
    let open = || {
        let mut b =
            NoteBlobs::open_sealed(&d, SyncMode::Off, pick, true, Some(ring.clone())).unwrap();
        let m = Arc::get_mut(&mut b).unwrap();
        m.roll_bytes = ROLL;
        m.idle_after = Duration::from_millis(20);
        *lock(&b.grace) = Duration::ZERO;
        b
    };
    let b = open();
    let mut kept = write(&b, 7, 1, 40);
    assert_eq!(b.file_ids(), vec![1, 2, 3]);
    let inode2 = ino(&d.join(blob_name(2)));
    assert_eq!(collect_now(&b, 33), 2);
    kept.extend(write(&b, 7, 41, 56));
    assert_eq!(b.file_ids(), vec![3, 4]);
    assert_eq!(b.reused_files(), 1);
    assert_eq!(ino(&d.join(blob_name(4))), inode2, "the same file");
    assert_eq!(
        fs::metadata(d.join(blob_name(4))).unwrap().len(),
        PAGE_LEN + 16 * REC,
        "written in place: no larger"
    );
    drop(b);
    let b = open();
    assert_eq!(
        b.tail,
        Some((4, 8 * REC)),
        "the scan stops at the earlier life"
    );
    for (i, (data, stored)) in kept.range(33..) {
        assert_eq!(
            &b.put_back(7, *i, 1, stored).unwrap().unwrap(),
            data,
            "entry {i}"
        );
    }
    let _ = fs::remove_dir_all(&d);
}

/// A crash cuts the new life of a file written again anywhere: in a
/// record's head, in its note, or exactly at a record's end, where the
/// earlier life's record that follows is whole and matches its checksum
/// (the records of both lives have the same size, so their ends line up).
/// The scan at open stops at the cut every time; notes before it read
/// back, notes after it are reported torn (`UnexpectedEof`, which the log
/// cuts), never corrupt and never an earlier life's bytes.
#[test]
#[allow(clippy::many_single_char_names)]
fn torn_writes_across_a_file_written_again() {
    let d = dir("torn");
    let b = open_small(&d, ROLL);
    // The earlier life: unit 9's entries.
    write(&b, 9, 1, 32);
    write(&b, 7, 100, 115);
    assert_eq!(collect_now(&b, 1_000), 2);
    let old: BTreeMap<u64, Vec<u8>> = [1u64, 2]
        .iter()
        .map(|id| (*id, fs::read(d.join(pool_name(*id))).unwrap()))
        .collect();
    // The new life: unit 7's entries 116..=123 into file 4, the pool's
    // file 2.
    let mut kept = write(&b, 7, 116, 123);
    assert_eq!(b.file_ids(), vec![3, 4]);
    assert_eq!(b.reused_files(), 1);
    let path = d.join(blob_name(4));
    let new = fs::read(&path).unwrap();
    let was = &old[&2];
    assert_eq!(new.len(), was.len());
    assert_eq!(new.len() % 512, 0);
    // The earlier life's records past the new ones are whole: only their
    // tags tell them apart.
    let h = &was[usize::try_from(8 * REC).unwrap()..];
    assert_eq!(&h[..4], MAGIC);
    assert_eq!(u32_at(h, 12), tag_of(2));
    assert_eq!(crc32(&h[HEAD..HEAD + NOTE]), u32_at(h, 4));
    drop(b);
    kept.retain(|i, _| *i >= 116);
    let rec = usize::try_from(REC).unwrap();
    // Checks a torn file 4: the scan ends after the leading records that
    // are wholly the new life's; those read back, the rest are torn.
    let check = |torn: &[u8], what: &str| {
        fs::write(&path, torn).unwrap();
        let whole_new = (0..8)
            .take_while(|k| torn[k * rec..(k + 1) * rec] == new[k * rec..(k + 1) * rec])
            .count();
        let end = REC * whole_new as u64;
        let b = open_small(&d, ROLL);
        assert_eq!(b.tail, Some((4, end)), "{what}");
        let units = lock(&b.sums).get(&4).unwrap().units.clone();
        assert!(
            !units.contains_key(&9),
            "{what}: an earlier life's unit: {units:?}"
        );
        for (i, (data, stored)) in &kept {
            let whole = (i - 116 + 1) * REC <= end;
            match b.put_back(7, *i, 1, stored) {
                Ok(Some(got)) => {
                    assert!(whole, "{what}: entry {i} past the cut read back");
                    assert_eq!(&got, data, "{what}: entry {i}");
                }
                Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
                    assert!(!whole, "{what}: entry {i} before the cut reported torn");
                }
                other => panic!("{what}: entry {i}: {other:?}"),
            }
        }
    };
    // The new life cut at one place: its start written, the rest not.
    let mut cuts = vec![0u64, 1, 4, 12, 16, 31, 32, 33, 500];
    for k in 1..=8 {
        cuts.extend([
            k * REC - 1,
            k * REC,
            k * REC + 4,
            k * REC + 13,
            k * REC + 16,
        ]);
    }
    for c in cuts {
        let c = usize::try_from(c.min(8 * REC)).unwrap();
        let mut torn = new[..c].to_vec();
        torn.extend_from_slice(&was[c..]);
        check(&torn, &format!("cut at {c}"));
    }
    // Power cuts keep some sectors (512 bytes) of the unsynced writes and
    // lose others, in any order: a record's head may be part old, part new.
    let mut x = 0x2545_F491_4F6C_DD1Du64;
    for seed in 0..200 {
        let mut torn = new.clone();
        let mut s = 0;
        while s < 8 * rec + 512 {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            // Mostly kept early, mostly lost late, as a write reaches the
            // disk.
            let lose_pct = u64::try_from(s * 100 / (8 * rec + 512)).unwrap();
            if x % 100 < lose_pct.max(3) {
                torn[s..s + 512].copy_from_slice(&was[s..s + 512]);
            }
            s += 512;
        }
        check(&torn, &format!("sectors, seed {seed}"));
    }
    // The node stopped right after the rename, before the first record:
    // the whole file is the earlier life's.
    fs::write(&path, was).unwrap();
    let b = open_small(&d, ROLL);
    assert_eq!(b.tail, Some((4, 0)));
    assert!(lock(&b.sums).get(&4).unwrap().units.is_empty());
    let _ = fs::remove_dir_all(&d);
}

/// A file written again that rolled and lost its summary is scanned at
/// open (heads only): the scan stops at its earlier life's records too.
#[test]
fn a_rolled_file_without_its_summary_stops_at_the_earlier_life() {
    let d = dir("nosum");
    let b = open_small(&d, ROLL);
    write(&b, 9, 1, 40);
    assert_eq!(collect_now(&b, 1_000), 2);
    // File 3 takes 41..=48; file 4 (pool file 2) 49..=56, then a note too
    // large for its room rolls it at an earlier life's record's start.
    let mut kept = write(&b, 7, 41, 56);
    let big = entry(&note(57, 40_000));
    let stored = b.take_out(7, 57, 1, &big).unwrap().unwrap();
    b.persist(true).unwrap();
    kept.insert(57, (big, stored));
    assert_eq!(b.file_ids(), vec![3, 4, 5]);
    assert_eq!(b.reused_files(), 2);
    drop(b);
    fs::remove_file(d.join(sum_name(4))).unwrap();
    let b = open_small(&d, ROLL);
    assert_eq!(
        lock(&b.sums).get(&4).unwrap().units,
        BTreeMap::from([(7, 56)])
    );
    for (i, (data, stored)) in &kept {
        assert_eq!(&b.put_back(7, *i, 1, stored).unwrap().unwrap(), data);
    }
    let _ = fs::remove_dir_all(&d);
}

/// Rewrites every record head of a file with tag 0, as files were written
/// before tags.
fn untag(path: &Path) {
    let mut b = fs::read(path).unwrap();
    let mut pos = 0;
    while pos + HEAD <= b.len() && &b[pos..pos + 4] == MAGIC {
        b[pos + 12..pos + 16].copy_from_slice(&0u32.to_le_bytes());
        pos += HEAD + usize::try_from(u32_at(&b, pos + 8)).unwrap();
    }
    fs::write(path, b).unwrap();
}

struct NoHolds;

impl BlobHolder for NoHolds {
    fn in_use(&self) -> BTreeSet<u64> {
        BTreeSet::new()
    }
}

/// Files written before tags (tag 0) are read as they were, the newest and
/// the rest; when freed they are deleted, never pooled.
#[test]
fn files_written_before_tags_are_read_and_never_pooled() {
    let d = dir("legacy");
    let b = open_small(&d, ROLL);
    let kept = write(&b, 7, 1, 40);
    drop(b);
    for id in 1..=3 {
        untag(&d.join(blob_name(id)));
    }
    fs::remove_file(d.join(sum_name(1))).unwrap();
    let b = open_small(&d, ROLL);
    let h: Arc<dyn BlobHolder> = Arc::new(NoHolds);
    b.set_holder(Arc::downgrade(&h));
    assert_eq!(b.tail, Some((3, 8 * REC)));
    for (i, (data, stored)) in &kept {
        assert_eq!(
            &b.put_back(7, *i, 1, stored).unwrap().unwrap(),
            data,
            "entry {i}"
        );
    }
    assert!(lock(&b.sums).values().all(|s| !s.tagged));
    assert_eq!(collect_now(&b, 1_000), 3);
    assert_eq!(b.pool_files().0, 0, "deleted, not pooled");
    assert!(b.file_ids().is_empty());
    assert!(fs::read_dir(&d).unwrap().next().is_none(), "nothing left");
    let _ = fs::remove_dir_all(&d);
}

/// A freed file a reader still holds keeps its bytes until the reader lets
/// go; then it goes to the pool.
#[test]
fn a_freed_file_a_reader_holds_waits() {
    let d = dir("drain");
    let b = open_small(&d, ROLL);
    write(&b, 7, 1, 20);
    let held = b.file(1).unwrap();
    assert_eq!(collect_now(&b, 1_000), 1);
    assert_eq!(b.pool_files().0, 0, "not pooled while read");
    assert!(b.file(1).is_none(), "no new reader finds it");
    assert!(d.join(blob_name(1)).exists());
    write(&b, 7, 21, 40);
    assert_eq!(b.reused_files(), 0, "not written again under its reader");
    let mut buf = vec![0u8; NOTE];
    held.read_exact_at(&mut buf, HEAD as u64).unwrap();
    assert_eq!(buf, note(1, NOTE));
    drop(held);
    collect_now(&b, 1_000);
    assert!(b.pool_files().0 >= 1, "{:?}", b.pool_files());
    assert!(d.join(pool_name(1)).exists());
    let _ = fs::remove_dir_all(&d);
}

/// The pool writer fills the pool with zeros while idle, up to its files to
/// write ahead, and the next file comes from it; a part-written pool file
/// left by a stop is removed at open, and the next id is past every pool
/// file's name.
#[test]
fn the_pool_is_written_ahead_while_idle() {
    let d = dir("ahead");
    let mut b = open_small(&d, ROLL);
    Arc::get_mut(&mut b).unwrap().idle_after = Duration::from_secs(2);
    b.set_pool(PoolConfig {
        ahead_files: 3,
        max_files: 4,
        mb_per_sec: 64,
    });
    let until = Instant::now() + Duration::from_secs(20);
    while b.pool_files().0 < 3 && Instant::now() < until {
        std::thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(b.pool_files(), (3, 3 * ROLL));
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(b.pool_files().0, 3, "no more than asked");
    for id in 1..=3 {
        let z = fs::read(d.join(pool_name(id))).unwrap();
        assert!(z.len() as u64 == ROLL && z.iter().all(|x| *x == 0));
    }
    let kept = write(&b, 7, 1, 4);
    assert!(!b.idle(), "busy right after a note");
    assert_eq!(b.reused_files(), 1);
    assert_eq!(b.file_ids(), vec![4], "the first file has the next id");
    drop(b);
    fs::write(d.join(pool_tmp_name(9)), [0u8; 10]).unwrap();
    let b = open_small(&d, ROLL);
    assert!(!d.join(pool_tmp_name(9)).exists());
    assert_eq!(b.tail, Some((4, 4 * REC)), "zeros end the scan");
    for (i, (data, stored)) in &kept {
        assert_eq!(&b.put_back(7, *i, 1, stored).unwrap().unwrap(), data);
    }
    assert_eq!(*lock(&b.next_id), 5);
    let _ = fs::remove_dir_all(&d);
}

/// A full pool deletes what it can't keep, and a file too small to be
/// worth writing again is deleted.
#[test]
fn the_pool_keeps_at_most_its_ceiling() {
    let d = dir("ceiling");
    let b = open_small(&d, ROLL);
    b.set_pool(PoolConfig {
        ahead_files: 0,
        max_files: 2,
        mb_per_sec: 1,
    });
    write(&b, 7, 1, 80);
    assert_eq!(b.file_ids().len(), 5);
    assert_eq!(collect_now(&b, 1_000), 4);
    assert_eq!(b.pool_files().0, 2);
    let names = fs::read_dir(&d).unwrap().count();
    assert_eq!(names, 3, "two pool files and the active one");
    let _ = fs::remove_dir_all(&d);
}
