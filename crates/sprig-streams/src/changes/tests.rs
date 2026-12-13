use std::path::Path;
use std::time::Duration;

use sprig_engine::keys::{self, kind};
use sprig_engine::log::SyncMode;
use sprig_engine::txn::TxnOptions;
use sprig_engine::{Engine, EngineConfig, StoreKind};

use super::*;
use crate::seg::testing::TempDir;

pub(crate) fn engine(dir: &Path) -> Engine {
    let mut c = EngineConfig::new(dir.join("engine"));
    c.store = StoreKind::Rocks;
    c.checkpoint_interval = Duration::ZERO;
    c.log.sync = SyncMode::Off;
    c.budget.engine_mb = 64;
    let until = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        match Engine::open(c.clone()) {
            Ok(e) => return e,
            Err(e)
                if e.message.contains("lock hold by current process")
                    && std::time::Instant::now() < until =>
            {
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(e) => panic!("{e}"),
        }
    }
}

fn cfg() -> ChangeConfig {
    ChangeConfig {
        segment_bytes: 2048,
        index_interval: 256,
        ..ChangeConfig::default()
    }
}

const T: u64 = 7;

fn row(id: u32) -> Vec<u8> {
    keys::encode(T, 0, 5, kind::PRIMARY, 0, &id.to_be_bytes(), None)
}

/// Commits puts (`Some`) and deletes (`None`) of rows, with a hint on
/// the first; returns the commit timestamp.
fn commit(e: &Engine, ops: &[(u32, Option<&[u8]>)]) -> u64 {
    let mut t = e.begin(TxnOptions::default()).unwrap();
    for (i, (id, v)) in ops.iter().enumerate() {
        match v {
            Some(v) => t.put(row(*id), v.to_vec()).unwrap(),
            None => t.delete(row(*id)).unwrap(),
        }
        if i == 0 {
            t.add_note_for_tenant(T, encode_hint(&row(*id), HintOp::Replace, b"why"))
                .unwrap();
        }
    }
    // An index entry and a key of another kind are not changes.
    t.put(
        keys::encode(T, 0, 5, kind::SECONDARY, 1, b"ix", None),
        b"x".to_vec(),
    )
    .unwrap();
    let c = t.commit().unwrap();
    c.wait().unwrap();
    settle(e);
    c.cts().0
}

/// Waits until the unit's durable entries are applied (the change log
/// writes on the apply step).
fn settle(e: &Engine) {
    let u = UnitId(unit());
    let want = e.consensus().durable_index(u);
    let until = std::time::Instant::now() + Duration::from_secs(10);
    while e.last_applied_of(u) < want && std::time::Instant::now() < until {
        std::thread::sleep(Duration::from_millis(1));
    }
}

fn unit() -> u64 {
    Engine::unit_of_tenant(T).0
}

fn read_all(log: &ChangeLog, after: Pos, max: usize) -> (Vec<Change>, Pos) {
    let mut r = log.reader(unit(), after, None).unwrap();
    let mut out = Vec::new();
    loop {
        let p = r.read(max).unwrap();
        out.extend(p.changes);
        if p.at_end {
            return (out, p.pos);
        }
    }
}

#[test]
fn records_hints_images_and_pages() {
    let d = TempDir::new("chg-basic");
    let e = engine(d.path());
    let log = ChangeLog::open(&e, d.path().join("changes"), cfg()).unwrap();
    let start = log.head(unit()).0;
    let c1 = commit(&e, &[(1, Some(b"a")), (2, Some(b"b"))]);
    let c2 = commit(&e, &[(1, Some(b"a2"))]);
    let c3 = commit(&e, &[(2, None)]);
    let (all, end) = read_all(&log, start, 1 << 20);
    assert_eq!(all.len(), 4, "{all:?}");
    assert_eq!(
        all.iter()
            .map(|c| (c.cts, c.value.clone(), c.last))
            .collect::<Vec<_>>(),
        vec![
            (c1, Some(b"a".to_vec()), false),
            (c1, Some(b"b".to_vec()), true),
            (c2, Some(b"a2".to_vec()), true),
            (c3, None, true),
        ]
    );
    assert_eq!(all[0].hint, Some((HintOp::Replace, b"why".to_vec())));
    assert_eq!(all[1].hint, None);
    assert_eq!(all[0].key, row(1));
    // Before-images from MVCC.
    assert_eq!(log.before_image(&all[0]).unwrap(), None);
    assert_eq!(log.before_image(&all[2]).unwrap(), Some(b"a".to_vec()));
    assert_eq!(log.before_image(&all[3]).unwrap(), Some(b"b".to_vec()));
    assert_eq!(log.resolved(unit()), c3);
    assert_eq!(end, log.head(unit()).0);
    // One change per page, resumed from each place.
    let mut at = start;
    let mut got = Vec::new();
    loop {
        let mut r = log.reader(unit(), at, None).unwrap();
        let p = r.read(1).unwrap();
        got.extend(p.changes);
        at = p.pos;
        if p.at_end {
            break;
        }
    }
    assert_eq!(got, all);
    // After the last: nothing.
    assert!(read_all(&log, end, 1 << 20).0.is_empty());
    // After the first record of a transaction: its rest.
    let (rest, _) = read_all(&log, all[0].pos(), 1 << 20);
    assert_eq!(rest, all[1..].to_vec());
}

#[test]
fn survives_restarts_without_gaps_or_repeats() {
    let d = TempDir::new("chg-restart");
    let mut want = Vec::new();
    let start;
    {
        let e = engine(d.path());
        let log = ChangeLog::open(&e, d.path().join("changes"), cfg()).unwrap();
        start = log.head(unit()).0;
        for i in 0..40u32 {
            want.push(commit(&e, &[(i, Some(&[7u8; 100][..]))]));
        }
        log.flush().unwrap();
        // Not flushed: replayed from the floor on the next open.
        for i in 40..60u32 {
            want.push(commit(&e, &[(i, Some(&[8u8; 100][..]))]));
        }
    }
    for round in 0..3 {
        let e = engine(d.path());
        let log = ChangeLog::open(&e, d.path().join("changes"), cfg()).unwrap();
        let (all, _) = read_all(&log, start, 700);
        assert_eq!(
            all.iter().map(|c| c.cts).collect::<Vec<_>>(),
            want,
            "round {round}"
        );
        for w in all.windows(2) {
            assert!(w[0].pos() < w[1].pos());
        }
        want.push(commit(&e, &[(1000 + round, Some(b"z"))]));
        if round == 1 {
            log.flush().unwrap();
        }
    }
}

#[test]
fn retention_drops_segments_and_reports_lost_history() {
    let d = TempDir::new("chg-retain");
    let e = engine(d.path());
    let log = ChangeLog::open(
        &e,
        d.path().join("changes"),
        ChangeConfig {
            retention_ms: 0,
            ..cfg()
        },
    )
    .unwrap();
    let start = log.head(unit()).0;
    for i in 0..60u32 {
        commit(&e, &[(i, Some(&[1u8; 200][..]))]);
    }
    std::thread::sleep(Duration::from_millis(5));
    log.maintain().unwrap();
    let e1 = log.reader(unit(), start, None).unwrap_err();
    assert!(is_history_lost(&e1), "{e1}");
    let head = log.head(unit()).0;
    let mut r = log.reader(unit(), head, None).unwrap();
    commit(&e, &[(99, Some(b"new"))]);
    let p = r.read(1 << 20).unwrap();
    assert_eq!(p.changes.len(), 1);
    assert_eq!(p.changes[0].value.as_deref(), Some(&b"new"[..]));
}

#[test]
fn snapshot_part_round_trip() {
    use sprig_engine::snapshot::UnitSnapshotPart;
    let d = TempDir::new("chg-snap");
    let e = engine(d.path());
    let log = ChangeLog::open(&e, d.path().join("changes"), cfg()).unwrap();
    let start = log.head(unit()).0;
    for i in 0..30u32 {
        commit(&e, &[(i, Some(&[2u8; 150][..]))]);
    }
    let (all, end) = read_all(&log, start, 1 << 20);
    let part = SnapshotPart(Arc::downgrade(&log.inner));
    let mut bytes = Vec::new();
    part.export(UnitId(unit()), end.index, &mut bytes).unwrap();
    let d2 = TempDir::new("chg-snap2");
    let e2 = engine(d2.path());
    let log2 = ChangeLog::open(&e2, d2.path().join("changes"), cfg()).unwrap();
    let part2 = SnapshotPart(Arc::downgrade(&log2.inner));
    part2
        .ingest(UnitId(unit()), end.index, &mut bytes.as_slice())
        .unwrap();
    let (all2, _) = read_all(&log2, start, 1 << 20);
    assert_eq!(all2, all);
    assert_eq!(log2.resolved(unit()), log.resolved(unit()));
}

#[test]
fn waiting_readers_are_woken() {
    let d = TempDir::new("chg-watch");
    let e = engine(d.path());
    let log = ChangeLog::open(&e, d.path().join("changes"), cfg()).unwrap();
    let mut w = log.watch(unit());
    let before = *w.borrow_and_update();
    commit(&e, &[(1, Some(b"x"))]);
    let until = std::time::Instant::now() + Duration::from_secs(10);
    while !w.has_changed().unwrap() && std::time::Instant::now() < until {
        std::thread::sleep(Duration::from_millis(1));
    }
    assert!(w.has_changed().unwrap());
    assert!(*w.borrow() > before);
}

#[test]
fn places_by_time_skip_older_segments() {
    let d = TempDir::new("chg-time");
    let e = engine(d.path());
    let log = ChangeLog::open(&e, d.path().join("changes"), cfg()).unwrap();
    let mut stamps = Vec::new();
    for i in 0..60u32 {
        stamps.push(commit(&e, &[(i, Some(&[3u8; 200][..]))]));
    }
    let t = stamps[45];
    let p = log.place_at(unit(), t);
    assert!(p > log.oldest(unit()), "the place skips old segments");
    // Every change at or after `t` is after the place.
    let (all, _) = read_all(&log, p, 1 << 20);
    let got: Vec<u64> = all.iter().map(|c| c.cts).filter(|c| *c >= t).collect();
    assert_eq!(got, stamps[45..].to_vec());
    assert_eq!(log.place_at(unit(), 0), log.oldest(unit()));
}

#[test]
fn consumer_holds_outlive_a_restart() {
    let d = TempDir::new("chg-holds");
    let at;
    {
        let e = engine(d.path());
        let log = ChangeLog::open(&e, d.path().join("changes"), cfg()).unwrap();
        at = commit(&e, &[(1, Some(b"a"))]);
        let later = (at >> 16) + 120_000;
        log.hold_for("trigger/1/2", Some(at));
        // Forward only.
        log.hold_for("trigger/1/2", Some(at - 5));
        let wm = e.txn_shared().gc_watermark(later);
        assert!(wm.0 < at, "held below {at}: {wm:?}");
    }
    {
        let e = engine(d.path());
        let log = ChangeLog::open(&e, d.path().join("changes"), cfg()).unwrap();
        let later = (at >> 16) + 120_000;
        // Held again at open, before anything collects.
        assert!(e.txn_shared().gc_watermark(later).0 < at);
        log.hold_for("trigger/1/2", None);
    }
    let e = engine(d.path());
    let _log = ChangeLog::open(&e, d.path().join("changes"), cfg()).unwrap();
    let later = (at >> 16) + 120_000;
    assert!(e.txn_shared().gc_watermark(later).0 >= at);
}

#[test]
fn event_notes_are_records_and_redis_entries_are_not() {
    let d = TempDir::new("chg-events");
    let e = engine(d.path());
    let log = ChangeLog::open(&e, d.path().join("changes"), cfg()).unwrap();
    let start = log.head(unit()).0;
    let redis = |k: &[u8]| keys::encode(T, 0, 0x5244_0003, kind::META, 0, k, None);
    let ev_key = keys::encode(T, 0, 0x5244_0000, b'N', 0, b"", None);
    // A Redis write with two event notes: the notes are the records.
    let mut t = e.begin(TxnOptions::default()).unwrap();
    t.add_note_for_tenant(T, sprig_engine::observe::event::encode(&ev_key, b"one"))
        .unwrap();
    t.put(redis(b"k"), b"meta".to_vec()).unwrap();
    t.put(row(9), b"r".to_vec()).unwrap();
    t.add_note_for_tenant(T, sprig_engine::observe::event::encode(&ev_key, b"two"))
        .unwrap();
    let c = t.commit().unwrap();
    c.wait().unwrap();
    settle(&e);
    let cts = c.cts().0;
    // A Redis write without notes leaves nothing.
    let mut t = e.begin(TxnOptions::default()).unwrap();
    t.put(redis(b"k2"), b"meta".to_vec()).unwrap();
    t.commit().unwrap().wait().unwrap();
    settle(&e);
    let (all, _) = read_all(&log, start, 1 << 20);
    assert_eq!(
        all.iter()
            .map(|c| (c.key.clone(), c.value.clone(), c.cts, c.seq, c.last))
            .collect::<Vec<_>>(),
        vec![
            (row(9), Some(b"r".to_vec()), cts, 0, false),
            (ev_key.clone(), Some(b"one".to_vec()), cts, 1, false),
            (ev_key, Some(b"two".to_vec()), cts, 2, true),
        ]
    );
}

#[test]
fn an_entry_of_event_notes_alone_is_recorded_at_the_units_last_timestamp() {
    let d = TempDir::new("chg-events-only");
    let e = engine(d.path());
    let log = ChangeLog::open(&e, d.path().join("changes"), cfg()).unwrap();
    let start = log.head(unit()).0;
    let c1 = commit(&e, &[(1, Some(b"a"))]);
    let ev_key = keys::encode(T, 0, 0x5244_0000, b'N', 0, b"", None);
    let mut t = e.begin(TxnOptions::default()).unwrap();
    t.add_note_for_tenant(T, sprig_engine::observe::event::encode(&ev_key, b"ltrim"))
        .unwrap();
    t.commit().unwrap().wait().unwrap();
    settle(&e);
    let (all, _) = read_all(&log, start, 1 << 20);
    assert_eq!(all.len(), 2, "{all:?}");
    assert_eq!(all[1].key, ev_key);
    assert_eq!(all[1].value.as_deref(), Some(&b"ltrim"[..]));
    assert_eq!(all[1].cts, c1);
    assert!(all[1].last);
}

/// SE623: a unit's files are kept under `retention_bytes`, oldest
/// segments first, whatever their age. On OCI a 12 GB bulk load left a
/// 24 GB change log per node (168 hours of retention, no size limit), and
/// every unit snapshot carried it.
#[test]
fn byte_retention_bounds_a_units_files() {
    let d = TempDir::new("chg-retain-bytes");
    let e = engine(d.path());
    let log = ChangeLog::open(
        &e,
        d.path().join("changes"),
        ChangeConfig {
            retention_bytes: 6 * 1024,
            ..cfg()
        },
    )
    .unwrap();
    let start = log.head(unit()).0;
    for i in 0..60u32 {
        commit(&e, &[(i, Some(&[1u8; 200][..]))]);
    }
    let held = |log: &ChangeLog| -> u64 {
        let st = log.inner.existing(unit()).unwrap();
        let s = lock(&st);
        s.segs.iter().map(|g| g.len).sum()
    };
    assert!(held(&log) > 12 * 1024, "the test needs more than the limit");
    log.maintain().unwrap();
    // The limit, plus at most the newest segment's roll-over overshoot.
    assert!(held(&log) <= 6 * 1024 + 2048 + 1024, "held {}", held(&log));
    let refused = log.reader(unit(), start, None).unwrap_err();
    assert!(is_history_lost(&refused), "{refused}");
    let newest = log.head(unit()).0;
    let mut r = log.reader(unit(), newest, None).unwrap();
    commit(&e, &[(99, Some(b"new"))]);
    let p = r.read(1 << 20).unwrap();
    assert_eq!(p.changes.len(), 1);
}

/// A writer that blocks on its first write until released.
struct Gate {
    entered: Option<std::sync::mpsc::Sender<()>>,
    release: std::sync::mpsc::Receiver<()>,
}

impl io::Write for Gate {
    fn write(&mut self, b: &[u8]) -> io::Result<usize> {
        if let Some(tx) = self.entered.take() {
            let _ = tx.send(());
            let _ = self.release.recv();
        }
        Ok(b.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// SE624: exporting a unit's change log for a snapshot doesn't hold the
/// unit's apply step while it copies. Before, the export held the unit's
/// lock for the whole copy, so the apply observer (on the Raft driver)
/// waited: on OCI a 24 GB copy stalled the leader for 12.9 minutes and
/// cost it the leadership.
#[test]
fn a_snapshot_export_does_not_hold_the_units_apply() {
    use sprig_engine::snapshot::UnitSnapshotPart;
    let d = TempDir::new("chg-snap-lock");
    let e = engine(d.path());
    let log = ChangeLog::open(&e, d.path().join("changes"), cfg()).unwrap();
    for i in 0..10u32 {
        commit(&e, &[(i, Some(&[3u8; 150][..]))]);
    }
    let part = SnapshotPart(Arc::downgrade(&log.inner));
    let (tx_in, rx_in) = std::sync::mpsc::channel();
    let (tx_go, rx_go) = std::sync::mpsc::channel();
    let at = e.last_applied_of(UnitId(unit()));
    let exporter = std::thread::spawn(move || {
        let mut g = Gate {
            entered: Some(tx_in),
            release: rx_go,
        };
        part.export(UnitId(unit()), at, &mut g)
    });
    rx_in.recv().unwrap();
    // The export is stuck in its writer: a commit's apply still goes on.
    let (tx_done, rx_done) = std::sync::mpsc::channel();
    let e2 = e.clone();
    let writer = std::thread::spawn(move || {
        commit(&e2, &[(77, Some(b"during"))]);
        let _ = tx_done.send(());
    });
    let committed = rx_done.recv_timeout(Duration::from_secs(5)).is_ok();
    // The change log's own view, read on a thread of its own: before the
    // fix, reading it waited for the export's lock too.
    let (tx_head, rx_head) = std::sync::mpsc::channel();
    let log2 = log.clone();
    std::thread::spawn(move || {
        let _ = tx_head.send(log2.head(unit()).0.index);
    });
    let head = rx_head.recv_timeout(Duration::from_secs(2)).ok();
    tx_go.send(()).unwrap();
    exporter.join().unwrap().unwrap();
    writer.join().unwrap();
    assert!(
        committed && head.is_some_and(|h| h > at),
        "the unit's apply waited for the snapshot export (commit done: {committed}, head: {head:?})"
    );
}

/// An engine sealing with `ring` (the same keyring across reopens, as a
/// node's keyring file would be).
fn sealed_engine(dir: &Path, ring: &Arc<sprig_engine::crypt::Keyring>) -> Engine {
    let mut c = EngineConfig::new(dir.join("engine"));
    c.store = StoreKind::Rocks;
    c.checkpoint_interval = Duration::ZERO;
    c.log.sync = SyncMode::Off;
    c.budget.engine_mb = 64;
    c.encryption = sprig_engine::crypt::Choice::With(Arc::clone(ring));
    let until = std::time::Instant::now() + Duration::from_secs(10);
    loop {
        match Engine::open(c.clone()) {
            Ok(e) => return e,
            Err(e)
                if e.message.contains("lock hold by current process")
                    && std::time::Instant::now() < until =>
            {
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(e) => panic!("{e}"),
        }
    }
}

fn ring() -> Arc<sprig_engine::crypt::Keyring> {
    use sprig_engine::crypt::{Keyring, LocalKek, Secret};
    let kek = LocalKek::from_secret(&Secret::new([9; 32]), "test").unwrap();
    Keyring::in_memory(Arc::new(kek)).unwrap()
}

const OTHER: u64 = 8;

fn put_to(e: &Engine, tenant: u64, id: u32, v: &[u8]) {
    let mut t = e.begin(TxnOptions::default()).unwrap();
    t.put(
        keys::encode(tenant, 0, 5, kind::PRIMARY, 0, &id.to_be_bytes(), None),
        v.to_vec(),
    )
    .unwrap();
    t.commit().unwrap().wait().unwrap();
}

fn settle_unit(e: &Engine, u: u64) {
    let u = UnitId(u);
    let want = e.consensus().durable_index(u);
    let until = std::time::Instant::now() + Duration::from_secs(10);
    while e.last_applied_of(u) < want && std::time::Instant::now() < until {
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// Rows of `T` and of `OTHER`, every record flushed into sealed segments.
fn two_tenants(e: &Engine, log: &ChangeLog) {
    for i in 0..30u32 {
        put_to(e, T, i, &[5u8; 120]);
        put_to(e, OTHER, i, &[6u8; 120]);
    }
    settle_unit(e, Engine::unit_of_tenant(T).0);
    settle_unit(e, Engine::unit_of_tenant(OTHER).0);
    log.flush().unwrap();
}

fn other_records(log: &ChangeLog) -> usize {
    let u = Engine::unit_of_tenant(OTHER).0;
    let mut r = log.reader(u, Pos::default(), None).unwrap();
    let mut n = 0;
    loop {
        let p = r.read(1 << 20).unwrap();
        n += p.changes.len();
        if p.at_end {
            return n;
        }
    }
}

/// SE2227: a dropped tenant's units leave the change log (manifest first,
/// then the folder), so the log opens again once the tenant's key is
/// destroyed. Before `forget_tenant` the next open read the unit's sealed
/// segments and failed for want of the key.
#[test]
fn a_forgotten_tenant_reopens_without_its_key() {
    let d = TempDir::new("chg-forget");
    let k = ring();
    let dir = d.path().join("changes");
    let mine = Engine::unit_of_tenant(T).0;
    let udir = unit_dir(&dir, mine);
    {
        let e = sealed_engine(d.path(), &k);
        let log = ChangeLog::open(&e, &dir, cfg()).unwrap();
        two_tenants(&e, &log);
        assert!(
            fs::read_dir(&udir).unwrap().count() > 0,
            "the unit has segments"
        );
        assert_eq!(log.forget_tenant(T).unwrap(), 1);
        assert!(!udir.exists(), "the unit's folder is still there");
        let m = read_manifest(&dir).unwrap().unwrap();
        assert!(!m.units.contains_key(&mine), "the manifest still lists it");
        assert!(log.units().iter().all(|u| *u != mine));
        assert_eq!(other_records(&log), 30);
    }
    k.forget_tenant(T).unwrap();
    for round in 0..2 {
        let e = sealed_engine(d.path(), &k);
        let log = ChangeLog::open(&e, &dir, cfg())
            .unwrap_or_else(|e| panic!("round {round}: the change log didn't open: {e}"));
        // Each round wrote one more record of the other tenant.
        assert_eq!(
            other_records(&log),
            30 + usize::try_from(round).unwrap(),
            "round {round}"
        );
        assert!(!udir.exists() || fs::read_dir(&udir).unwrap().count() == 0);
        put_to(&e, OTHER, 100 + round, b"after");
        settle_unit(&e, Engine::unit_of_tenant(OTHER).0);
        log.flush().unwrap();
    }
    assert!(
        k.keys()
            .iter()
            .all(|(_, p)| *p != sprig_engine::crypt::Purpose::Tenant(T)),
        "a key of the forgotten tenant came back"
    );
}

/// SE2227, a kill between the two steps: the manifest no longer lists the
/// unit but its folder is still there (the removal never ran). The next
/// open removes the folder without reading it, so the key may be gone.
#[test]
fn a_kill_between_the_manifest_and_the_folder_leaves_a_clean_open() {
    let d = TempDir::new("chg-forget-kill");
    let k = ring();
    let dir = d.path().join("changes");
    let mine = Engine::unit_of_tenant(T).0;
    let udir = unit_dir(&dir, mine);
    let aside = d.path().join("aside");
    {
        let e = sealed_engine(d.path(), &k);
        let log = ChangeLog::open(&e, &dir, cfg()).unwrap();
        two_tenants(&e, &log);
        fs::create_dir_all(&aside).unwrap();
        for f in fs::read_dir(&udir).unwrap() {
            let f = f.unwrap();
            fs::copy(f.path(), aside.join(f.file_name())).unwrap();
        }
        log.forget_unit(mine).unwrap();
    }
    // As if the process died after the manifest write.
    fs::rename(&aside, &udir).unwrap();
    k.forget_tenant(T).unwrap();
    let e = sealed_engine(d.path(), &k);
    let log = ChangeLog::open(&e, &dir, cfg()).unwrap();
    assert_eq!(other_records(&log), 30);
    assert!(
        !udir.exists() || fs::read_dir(&udir).unwrap().count() == 0,
        "the unlisted folder was kept"
    );
}
