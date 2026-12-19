//! A restore without `replace` never replaces data its target took
//! (SE2712, SE2713): a first commit still in flight when the restore checks
//! the target (proposed, in the overlay and the log but not yet in the
//! store), and one that reaches an empty target between the restore's check
//! and its first write, are refused and kept. A target with a log over no
//! keys (SE1941's recovered-empty case) is still restored without
//! `replace`.

#![allow(clippy::unwrap_used)]

mod common;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::Duration;

use common::{Dir, TestKeys, backup_cfg, commit, get, key, open_engine, settle};
use sprig_backup::restore;
use sprig_backup::service::BackupService;
use sprig_engine::log::{LogEntry, Payload};
use sprig_engine::store::Cf;
use sprig_engine::txn::TxnOptions;
use sprig_engine::{ApplyObserver, Durability, Engine, StoreKind, UnitId};

/// The source tenant and the target.
const SRC: u64 = 7;
const INTO: u64 = 11;
/// A tenant whose entry holds the log writer (see [`Hold`]).
const BLOCKER: u64 = 50;

/// Holds the live engine's log writer: once armed, the apply step of the
/// next entry of [`BLOCKER`] waits (on the writer's thread) until released,
/// so commits proposed meanwhile stay in the overlay, out of the log and
/// the store.
#[derive(Default)]
struct Hold {
    armed: AtomicBool,
    released: Mutex<bool>,
    cv: Condvar,
}

impl Hold {
    fn install(e: &Engine) -> Arc<Self> {
        let h = Arc::new(Self::default());
        e.observe(Arc::clone(&h) as Arc<dyn ApplyObserver>, e.last_applied())
            .unwrap();
        h
    }

    fn release(&self) {
        *self.released.lock().unwrap() = true;
        self.cv.notify_all();
    }
}

impl ApplyObserver for Hold {
    fn applied(&self, unit: UnitId, _entries: &[LogEntry]) {
        if unit != UnitId(BLOCKER) || !self.armed.swap(false, Ordering::SeqCst) {
            return;
        }
        let g = self.released.lock().unwrap();
        // Never longer than this, so a wrong outcome fails rather than hangs.
        let _ = self
            .cv
            .wait_timeout_while(g, Duration::from_secs(20), |r| !*r)
            .unwrap();
    }
}

/// Gives `INTO` a log over no keys: one bookkeeping key of its unit through
/// its log (as a cancelled restore, or SE1941's recovery, leaves it).
fn log_over_no_keys(e: &Engine) {
    let mut p = Payload::new();
    p.put(
        Cf::Data,
        &sprig_engine::keys::unit_meta_key(INTO, b"restguard-test"),
        b"1",
    );
    e.consensus()
        .propose(UnitId(INTO), p.into_bytes(), Durability::Strict)
        .unwrap()
        .wait_applied()
        .unwrap();
    assert!(e.log_first_index_of(UnitId(INTO)).is_some());
    assert_eq!(e.unit_checksum(UnitId(INTO)).unwrap().entries, 0);
}

/// Tenant `SRC` with rows, backed up and archived; returns the service and
/// a moment the backup and archive cover.
fn source(d: &Dir, e: &Engine) -> (BackupService, u64) {
    for i in 0..200u32 {
        commit(e, &[(key(SRC, i), Some(format!("v{i}")))]);
    }
    settle(e, SRC);
    let svc = BackupService::open(e.clone(), backup_cfg(d), Arc::new(TestKeys)).unwrap();
    svc.backup_now(SRC).unwrap();
    let moment = sprig_backup::now_ms();
    std::thread::sleep(Duration::from_millis(5));
    svc.archive_pass(true).unwrap();
    (svc, moment)
}

fn restore_into(
    d: &Dir,
    e: &Engine,
    svc: &BackupService,
    moment: u64,
    replace: bool,
) -> sprig_common::Result<restore::RestoreReport> {
    let target = svc.target(SRC).unwrap();
    restore::restore_into(
        e,
        target.as_ref(),
        &TestKeys.key(SRC),
        SRC,
        INTO,
        Some(moment),
        replace,
        &d.0.join("work"),
    )
}

/// SE2712: the target's first commit is proposed (in the overlay) but not
/// in the store when the restore checks it. Before, the check read only
/// the store, the restore went ahead through the target's log, and its
/// first entry removed the commit's row.
#[test]
fn a_first_commit_in_flight_is_refused_without_replace_and_kept() {
    let d = Dir::new("guard-inflight");
    let e = open_engine(&d.0.join("engine"), StoreKind::Rocks);
    let (svc, moment) = source(&d, &e);
    log_over_no_keys(&e);
    let hold = Hold::install(&e);
    hold.armed.store(true, Ordering::SeqCst);
    // Durable, then its apply holds the writer.
    commit(&e, &[(key(BLOCKER, 1), Some("hold".into()))]);
    let mut t = e.begin(TxnOptions::default()).unwrap();
    t.put(key(INTO, 5), bytes::Bytes::from_static(b"first"))
        .unwrap();
    let first = t.commit().unwrap();
    assert_eq!(
        e.unit_checksum(UnitId(INTO)).unwrap().entries,
        0,
        "the first commit must not be in the store yet"
    );
    let h2 = Arc::clone(&hold);
    let releaser = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(1_000));
        h2.release();
    });
    let r = restore_into(&d, &e, &svc, moment, false);
    releaser.join().unwrap();
    first.wait().unwrap();
    settle(&e, INTO);
    assert!(
        r.is_err(),
        "a restore without replace went ahead over the target's first commit: {r:?}"
    );
    assert_eq!(
        get(&e, &key(INTO, 5)).as_deref(),
        Some(&b"first"[..]),
        "the target's first commit was lost"
    );
    assert!(svc.unfinished(INTO).unwrap().is_none());
    svc.stop();
}

/// SE1941's case, the control: a log over no keys, with nothing in flight,
/// is restored without `replace` (through the log).
#[test]
fn a_log_over_no_keys_is_restored_without_replace() {
    let d = Dir::new("guard-nokeys");
    let e = open_engine(&d.0.join("engine"), StoreKind::Rocks);
    let (svc, moment) = source(&d, &e);
    log_over_no_keys(&e);
    let r = restore_into(&d, &e, &svc, moment, false).unwrap();
    assert_eq!(r.mode, "log");
    for i in (0..200u32).step_by(17) {
        assert_eq!(get(&e, &key(INTO, i)), get(&e, &key(SRC, i)), "key {i}");
    }
    assert!(svc.unfinished(INTO).unwrap().is_none());
    svc.stop();
}

/// A test's action at the restore's before-write hook.
type Action = Box<dyn FnMut() + Send>;

/// What the before-write hook does in this process (it is set once).
static BEFORE: OnceLock<Mutex<Option<Action>>> = OnceLock::new();

fn before_write(f: Option<Action>) {
    let m = BEFORE.get_or_init(|| {
        restore::set_before_write(Box::new(|| {
            if let Some(f) = BEFORE.get().unwrap().lock().unwrap().as_mut() {
                f();
            }
        }));
        Mutex::new(None)
    });
    *m.lock().unwrap() = f;
}

/// SE2713: a first write reaches a target that held nothing after the
/// restore checked it and before its first write. Before, the one-step
/// ingest refused the unit and the restore's undo emptied it: the write was
/// lost. Now the restore checks again once the target is marked and its
/// sessions drained, refuses, and leaves the write (and no mark).
#[test]
fn a_write_after_the_check_is_refused_without_replace_and_kept() {
    let d = Dir::new("guard-race");
    let e = open_engine(&d.0.join("engine"), StoreKind::Rocks);
    let (svc, moment) = source(&d, &e);
    assert!(e.log_first_index_of(UnitId(INTO)).is_none());
    let e2 = e.clone();
    before_write(Some(Box::new(move || {
        commit(&e2, &[(key(INTO, 5), Some("racing".into()))]);
    })));
    let r = restore_into(&d, &e, &svc, moment, false);
    before_write(None);
    settle(&e, INTO);
    assert!(
        r.is_err(),
        "a restore without replace went ahead over a write it didn't check: {r:?}"
    );
    assert_eq!(
        get(&e, &key(INTO, 5)).as_deref(),
        Some(&b"racing"[..]),
        "the write was lost"
    );
    assert!(
        svc.unfinished(INTO).unwrap().is_none(),
        "the refused restore left its mark"
    );
    svc.stop();
}

/// The tenant [`a_retry_refused_before_it_writes_keeps_the_unfinished_mark`]
/// restores into (its own, so the drain hook refuses no other test's).
const RETRIED: u64 = 12;
/// Whether the drain hook refuses restores into [`RETRIED`].
static REFUSE: AtomicBool = AtomicBool::new(false);

/// SE2713: a retry of an unfinished restore refused after its mark and
/// before its first write (here the drain refuses, as it does when the
/// target's statements outlast it) must keep the mark of the restore it
/// retried: the target still holds neither its old data nor the restored
/// data. Removing it would serve the emptied tenant as a valid one.
#[test]
fn a_retry_refused_before_it_writes_keeps_the_unfinished_mark() {
    restore::set_quiesce(Arc::new(|into| {
        if into == RETRIED && REFUSE.load(Ordering::SeqCst) {
            return Err(sprig_common::SprigError::new(
                sprig_common::SprigCode::ShardMoved,
                "the test's drain refuses",
            ));
        }
        Ok(())
    }));
    let d = Dir::new("guard-retry");
    let e = open_engine(&d.0.join("engine"), StoreKind::Rocks);
    let (svc, moment) = source(&d, &e);
    // A restore into RETRIED stopped half-way: the recovery at the next
    // start empties it and leaves its mark (SE1960).
    let work = d.0.join("work");
    std::fs::create_dir_all(&work).unwrap();
    std::fs::write(
        work.join(format!("restoring-t{RETRIED}.json")),
        format!(
            r#"{{"tenant":{SRC},"into":{RETRIED},"to_ms":{moment},"started_ms":1,"mode":"ingest","units":[{RETRIED}]}}"#
        ),
    )
    .unwrap();
    assert_eq!(restore::recover(&e, &work).unwrap(), vec![RETRIED]);
    assert!(svc.unfinished(RETRIED).unwrap().is_some());
    let target = svc.target(SRC).unwrap();
    let retry = || {
        restore::restore_into(
            &e,
            target.as_ref(),
            &TestKeys.key(SRC),
            SRC,
            RETRIED,
            Some(moment),
            true,
            &work,
        )
    };
    REFUSE.store(true, Ordering::SeqCst);
    let r = retry();
    REFUSE.store(false, Ordering::SeqCst);
    assert!(r.is_err(), "the drain refused, yet: {r:?}");
    assert!(
        svc.unfinished(RETRIED).unwrap().is_some(),
        "a retry refused before it wrote removed the mark of the restore it retried"
    );
    retry().unwrap();
    assert!(svc.unfinished(RETRIED).unwrap().is_none());
    assert_eq!(get(&e, &key(RETRIED, 17)), get(&e, &key(SRC, 17)));
    svc.stop();
}
