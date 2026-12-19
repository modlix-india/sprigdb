//! SE2550's gap check, review20's findings (bkfix2): on the node leading a
//! tenant's own unit, the check reads the archives of the tenant's other
//! units it holds and asks for the tenant's rebase when one has a hole
//! after the newest backup that a backup here would cover.
//!
//! - M2: a unit born after the newest backup is walked from its first
//!   archived segment, as restore reads it.
//! - L5: a unit led here is checked too: a hole made while another node led
//!   it stays after this node's take-over, which continues after the head.
//! - L6: no rebase while this node's copy hasn't applied past the hole (the
//!   backup wouldn't cover it); one once it has.
//! - M4: a check lists only the segments after the last one it read, and at
//!   most `gap_units_per_tick` units are read per tick.
//!
//! As in `handover.rs`, one engine stands for several nodes (`leads` says
//! which role each service plays), except L6, which needs two copies of a
//! unit at different indexes: two engines share one backup location.

#![allow(clippy::unwrap_used, clippy::many_single_char_names)]

mod common;

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::{Dir, backup_cfg, commit, get, key, open_engine, settle};
use sprig_backup::BackupTarget;
use sprig_backup::archive::{ArchiveConfig, segments};
use sprig_backup::service::{BackupService, ServiceConfig};
use sprig_backup::target::LocalDir;
use sprig_engine::shards::shard_unit;
use sprig_engine::{Engine, StoreKind, UnitId};

const T: u64 = 7;

/// How often the tenant leader reads its units' archives in these tests.
const CHECK: Duration = Duration::from_millis(300);

/// How long a rebase may take to be asked for once a hole is there: the
/// check's interval plus a margin (done-when D1).
fn rebase_bound() -> Duration {
    CHECK + Duration::from_secs(3)
}

/// A primary key of `tenant` under shard `shard` (2 and up: a shard unit
/// of its own).
fn shard_key(tenant: u64, shard: u32, id: u32) -> Vec<u8> {
    let mut k = sprig_engine::keys::KeyPrefix {
        tenant,
        shard,
        object: 3,
        kind: sprig_engine::keys::kind::PRIMARY,
        index: 0,
    }
    .to_vec();
    k.extend_from_slice(&id.to_be_bytes());
    k
}

fn cfg_for(d: &Dir) -> ServiceConfig {
    let mut cfg = backup_cfg(d);
    cfg.archive = ArchiveConfig {
        close_after: Duration::ZERO,
        follow_every: Duration::ZERO,
        gap_check_every: CHECK,
        ..ArchiveConfig::default()
    };
    cfg
}

fn service(
    e: &Engine,
    cfg: &ServiceConfig,
    leads: impl Fn(UnitId) -> bool + Send + Sync + 'static,
) -> BackupService {
    let mut c = cfg.clone();
    c.leads = Some(Arc::new(leads));
    BackupService::open(e.clone(), c, Arc::new(common::TestKeys)).unwrap()
}

fn shard_rows(e: &Engine, shard: u32, from: u32, to: u32, tag: &str) {
    for i in from..to {
        commit(e, &[(shard_key(T, shard, i), Some(format!("{tag}{i}")))]);
    }
    settle(e, shard_unit(T, shard).unwrap().0);
}

fn tenant_rows(e: &Engine, from: u32, to: u32, tag: &str) {
    for i in from..to {
        commit(e, &[(key(T, i), Some(format!("{tag}{i}")))]);
    }
    settle(e, T);
}

fn moment() -> u64 {
    std::thread::sleep(Duration::from_millis(5));
    let m = sprig_backup::now_ms();
    std::thread::sleep(Duration::from_millis(5));
    m
}

/// Runs `a`'s daily step until it takes tenant `T`'s backup, for at most
/// [`rebase_bound`]; whether it did.
fn rebased_within_bound(a: &BackupService) -> bool {
    let t0 = Instant::now();
    while t0.elapsed() < rebase_bound() {
        if a.daily(sprig_backup::now_ms()).contains(&T) {
            return true;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    false
}

/// Runs `a`'s daily step for `span`; how many backups of `T` it took.
fn rebases_during(a: &BackupService, span: Duration) -> usize {
    let t0 = Instant::now();
    let mut n = 0;
    while t0.elapsed() < span {
        n += a
            .daily(sprig_backup::now_ms())
            .iter()
            .filter(|t| **t == T)
            .count();
        std::thread::sleep(Duration::from_millis(50));
    }
    n
}

/// Makes a hole in `unit`'s archive the way SE1150 does: more entries, then
/// this node's floor let go past the archive's head, and a node that takes
/// the unit over (a fresh service leading it, returned) continues after its
/// floor.
fn hole_by_take_over(
    e: &Engine,
    cfg: &ServiceConfig,
    unit: UnitId,
    rows: impl FnOnce(),
) -> BackupService {
    rows();
    let applied = e.last_applied_of(unit);
    e.set_log_floors("backup", &[(unit, applied - 5)]).unwrap();
    let c = service(e, cfg, move |u| u == unit);
    let p = c.archive_pass(true).unwrap();
    assert_eq!(p.gaps, vec![unit.0], "the take-over notes the hole: {p:?}");
    c
}

/// The first hole in `unit`'s archive from its first segment on: (first
/// missing, first index after it).
fn hole_of(target: &dyn BackupTarget, unit: UnitId) -> Option<(u64, u64)> {
    let mut need = None;
    for (first, last, _) in segments(target, T, unit.0).unwrap() {
        let n = *need.get_or_insert(first);
        if first > n {
            return Some((n, first));
        }
        need = Some(n.max(last + 1));
    }
    None
}

/// M2: a shard unit born after the newest backup (not in it), led on
/// another node, gets a hole after its first archived segment. Restore
/// reads such a unit from its first segment and refuses the hole (39999),
/// so the tenant's leader must ask for a rebase. Before, the check skipped
/// every unit the backup doesn't hold.
#[test]
fn a_unit_born_after_the_backup_is_checked_from_its_first_segment() {
    let d = Dir::new("gap-born");
    let e = open_engine(&d.0.join("engine"), StoreKind::Rocks);
    let shard = shard_unit(T, 3).unwrap();
    let cfg = cfg_for(&d);
    let a = service(&e, &cfg, move |u| u != shard);
    let b = service(&e, &cfg, move |u| u == shard);
    tenant_rows(&e, 0, 50, "a");
    let m = a.backup_now(T).unwrap().manifest;
    assert!(
        !m.units.iter().any(|u| u.unit == shard.0 && u.index > 0),
        "the shard is born after the backup: {m:?}"
    );
    a.archive_pass(true).unwrap();
    assert!(a.daily(sprig_backup::now_ms()).is_empty());

    // Born now, led by b, which archives its first segment.
    shard_rows(&e, 3, 0, 50, "a");
    let p = b.archive_pass(true).unwrap();
    assert!(p.gaps.is_empty() && p.segments >= 1, "{p:?}");
    std::thread::sleep(CHECK);
    assert!(a.daily(sprig_backup::now_ms()).is_empty(), "no hole yet");

    // A hole after the first segment, then a moment after it.
    // The moment before the take-over's pass, so the shard's archive is
    // complete through it.
    let mut at = 0;
    let c = hole_by_take_over(&e, &cfg, shard, || {
        shard_rows(&e, 3, 50, 100, "b");
        at = moment();
    });
    let target = a.target(T).unwrap();
    let hole = hole_of(target.as_ref(), shard);
    assert!(hole.is_some(), "the archive has a hole");
    let err = a.restore(T, Some(at), 9, false).unwrap_err();
    assert!(
        err.to_string().contains("has a gap at log entry"),
        "a restore past the hole fails: {err}"
    );

    assert!(
        rebased_within_bound(&a),
        "M2: no rebase on the tenant's leader within {:?} of a hole {hole:?} in a unit born after the backup",
        rebase_bound()
    );
    let backups = a.list(T).unwrap();
    assert_eq!(backups.len(), 2, "{backups:?}");
    assert!(
        backups[1]
            .units
            .iter()
            .any(|u| u.unit == shard.0 && u.index > 0),
        "the new backup holds the shard: {:?}",
        backups[1]
    );
    // Later moments restore, and the next checks find nothing.
    shard_rows(&e, 3, 100, 110, "c");
    let later = moment();
    c.archive_pass(true).unwrap();
    a.archive_pass(true).unwrap();
    let r = a.restore(T, Some(later), 10, false).unwrap();
    assert!(r.units.contains(&shard_unit(10, 3).unwrap().0), "{r:?}");
    for i in 0..110u32 {
        assert_eq!(
            get(&e, &shard_key(10, 3, i)),
            get(&e, &shard_key(T, 3, i)),
            "shard row {i}"
        );
    }
    assert_eq!(rebases_during(&a, CHECK * 3), 0);
}

/// L5: shard unit U is led on node b when its archive gets a hole (b's
/// take-over: nothing archived since the backup); b doesn't lead the
/// tenant and drops the rebase. Then U's leadership comes to a, the
/// tenant's leader, before its next check. a's take-over continues after
/// the head with no gap noted. Before, a's check skipped every unit it led,
/// so nothing asked for the rebase until the next daily backup.
#[test]
fn a_hole_made_elsewhere_is_flagged_after_the_tenant_leader_takes_the_unit_over() {
    let d = Dir::new("gap-led-here");
    let e = open_engine(&d.0.join("engine"), StoreKind::Rocks);
    let shard = shard_unit(T, 3).unwrap();
    let cfg = cfg_for(&d);
    let on_b = Arc::new(AtomicBool::new(true));
    let (x, y) = (Arc::clone(&on_b), Arc::clone(&on_b));
    let a = service(&e, &cfg, move |u| u != shard || !x.load(Ordering::SeqCst));
    let b = service(&e, &cfg, move |u| u == shard && y.load(Ordering::SeqCst));
    tenant_rows(&e, 0, 50, "a");
    shard_rows(&e, 3, 0, 50, "a");
    let m = a.backup_now(T).unwrap().manifest;
    assert!(
        m.units.iter().any(|u| u.unit == shard.0 && u.index > 0),
        "{m:?}"
    );
    a.archive_pass(true).unwrap();
    assert!(a.daily(sprig_backup::now_ms()).is_empty());

    // b takes the shard over with its log past the backup: a gap, noted
    // there, and its rebase dropped (b doesn't lead the tenant).
    tenant_rows(&e, 50, 100, "b");
    shard_rows(&e, 3, 50, 100, "b");
    let at = moment();
    let applied = e.last_applied_of(shard);
    e.set_log_floors("backup", &[(shard, applied - 5)]).unwrap();
    let p = b.archive_pass(true).unwrap();
    assert_eq!(p.gaps, vec![shard.0], "{p:?}");
    assert!(b.daily(sprig_backup::now_ms()).is_empty());

    // The shard's leadership comes to a: its take-over continues after
    // b's head and notes nothing.
    on_b.store(false, Ordering::SeqCst);
    let p = a.archive_pass(true).unwrap();
    assert!(
        p.gaps.is_empty(),
        "the take-over continues after the head: {p:?}"
    );
    let err = a.restore(T, Some(at), 9, false).unwrap_err();
    assert!(err.to_string().contains("has a gap at log entry"), "{err}");

    assert!(
        rebased_within_bound(&a),
        "L5: no rebase within {:?} for a hole made while another node led the unit, now led here",
        rebase_bound()
    );
    assert_eq!(a.list(T).unwrap().len(), 2);
    shard_rows(&e, 3, 100, 110, "c");
    let later = moment();
    a.archive_pass(true).unwrap();
    a.restore(T, Some(later), 10, false).unwrap();
    for i in 0..110u32 {
        assert_eq!(
            get(&e, &shard_key(10, 3, i)),
            get(&e, &shard_key(T, 3, i)),
            "shard row {i}"
        );
    }
    assert_eq!(rebases_during(&a, CHECK * 3), 0);
}

/// L6: the tenant leader's copy of the shard is behind the hole in the
/// shard's archive (two engines, one backup location: engine A leads the
/// tenant and holds an old copy of the shard; engine B leads the shard and
/// makes the hole). A backup on A holds the shard at A's index, which
/// doesn't cover the hole. Before, A rebased at every check while behind;
/// now it asks once its copy has applied past the hole.
#[test]
fn no_rebase_while_this_copy_is_behind_the_hole_then_one() {
    let da = Dir::new("gap-behind-a");
    let db = Dir::new("gap-behind-b");
    let ea = open_engine(&da.0.join("engine"), StoreKind::Rocks);
    let eb = open_engine(&db.0.join("engine"), StoreKind::Rocks);
    let shard = shard_unit(T, 3).unwrap();
    let cfg_a = cfg_for(&da);
    let mut cfg_b = cfg_for(&db);
    cfg_b.default_location.clone_from(&cfg_a.default_location);
    let a = service(&ea, &cfg_a, move |u| u != shard);
    tenant_rows(&ea, 0, 20, "a");
    shard_rows(&ea, 3, 0, 10, "a");
    let m = a.backup_now(T).unwrap().manifest;
    let index_a = m
        .units
        .iter()
        .find(|u| u.unit == shard.0)
        .map(|u| u.index)
        .unwrap();
    assert!(index_a > 0, "{m:?}");
    assert!(a.daily(sprig_backup::now_ms()).is_empty());

    // B leads the shard: its archive from index 1, then a hole.
    let b = service(&eb, &cfg_b, move |u| u == shard);
    shard_rows(&eb, 3, 0, 60, "b");
    let p = b.archive_pass(true).unwrap();
    assert!(p.gaps.is_empty() && p.segments >= 1, "{p:?}");
    let _c = hole_by_take_over(&eb, &cfg_b, shard, || shard_rows(&eb, 3, 60, 120, "c"));
    let target = a.target(T).unwrap();
    let (hole_at, next) = hole_of(target.as_ref(), shard).unwrap();
    let applied_a = ea.last_applied_of(shard);
    assert!(
        hole_at > index_a && applied_a + 1 < next,
        "A's copy (applied {applied_a}, backed up at {index_a}) is behind the hole {hole_at}..{next}"
    );

    let n = rebases_during(&a, CHECK * 3);
    assert_eq!(
        n,
        0,
        "L6: {n} rebases in {:?} while this node's copy (applied {applied_a}) is behind the hole {hole_at}..{}",
        CHECK * 3,
        next - 1
    );

    // A's copy catches up past the hole: one rebase, then none.
    let mut i = 10u32;
    while ea.last_applied_of(shard) + 1 < next {
        shard_rows(&ea, 3, i, i + 10, "d");
        i += 10;
    }
    assert!(
        rebased_within_bound(&a),
        "no rebase within {:?} once this copy applied past the hole",
        rebase_bound()
    );
    let backups = a.list(T).unwrap();
    let at = backups
        .last()
        .and_then(|m| m.units.iter().find(|u| u.unit == shard.0))
        .map(|u| u.index)
        .unwrap();
    assert!(
        at + 1 >= next,
        "the new backup ({at}) covers the hole {hole_at}..{next}"
    );
    assert_eq!(rebases_during(&a, CHECK * 3), 0);
}

/// A target that counts what the gap check reads of tenant `T`'s unit
/// archives: the names listed under `t<T>/log/`, and the units whose head
/// was read.
struct Counting {
    inner: LocalDir,
    listed: AtomicU64,
    heads: Mutex<Vec<String>>,
}

impl Counting {
    fn new(loc: &str) -> Counting {
        Counting {
            inner: LocalDir::new(loc),
            listed: AtomicU64::new(0),
            heads: Mutex::new(Vec::new()),
        }
    }

    fn count(&self, prefix: &str, l: &[String]) {
        if prefix.starts_with(&format!("t{T}/log/")) {
            self.listed.fetch_add(l.len() as u64, Ordering::SeqCst);
        }
    }

    /// (names listed, heads read) since the last call.
    fn take(&self) -> (u64, Vec<String>) {
        (
            self.listed.swap(0, Ordering::SeqCst),
            std::mem::take(&mut *self.heads.lock().unwrap()),
        )
    }
}

impl BackupTarget for Counting {
    fn put(&self, name: &str, bytes: &[u8]) -> sprig_common::Result<()> {
        self.inner.put(name, bytes)
    }

    fn get(&self, name: &str) -> sprig_common::Result<Option<Vec<u8>>> {
        if name.starts_with(&format!("t{T}/log/")) && name.ends_with("/head") {
            self.heads.lock().unwrap().push(name.to_owned());
        }
        self.inner.get(name)
    }

    fn list(&self, prefix: &str) -> sprig_common::Result<Vec<String>> {
        let l = self.inner.list(prefix)?;
        self.count(prefix, &l);
        Ok(l)
    }

    fn list_after(&self, prefix: &str, after: &str) -> sprig_common::Result<Vec<String>> {
        let l = self.inner.list_after(prefix, after)?;
        self.count(prefix, &l);
        Ok(l)
    }

    fn delete(&self, name: &str) -> sprig_common::Result<()> {
        self.inner.delete(name)
    }

    fn describe(&self) -> String {
        format!("counting {}", self.inner.describe())
    }
}

/// M4: a written unit closes a segment about every 30 s, so its head moves
/// between any two checks. Before, each check listed the unit's whole
/// retained archive (about 20k names at 7 days); now it lists the names
/// after the last segment it read. 2,000 segments, 10 checks with 3 new
/// rows (and so a few new segments) each.
#[test]
fn a_gap_check_lists_only_the_segments_after_the_last_one_read() {
    let d = Dir::new("gap-cost");
    let e = open_engine(&d.0.join("engine"), StoreKind::Rocks);
    let shard = shard_unit(T, 3).unwrap();
    let mut cfg = cfg_for(&d);
    // One entry per segment: 2,000 segments from 2,000 commits.
    cfg.archive.segment_entries = 1;
    let a = service(&e, &cfg, move |u| u != shard);
    let b = service(&e, &cfg, move |u| u == shard);
    let count = Arc::new(Counting::new(&cfg.default_location));
    a.use_target(
        &cfg.default_location,
        Arc::clone(&count) as Arc<dyn BackupTarget>,
    );
    let plain = LocalDir::new(&cfg.default_location);
    let segs = || segments(&plain, T, shard.0).unwrap().len() as u64;

    tenant_rows(&e, 0, 20, "a");
    shard_rows(&e, 3, 0, 20, "a");
    assert!(
        a.backup_now(T)
            .unwrap()
            .manifest
            .units
            .iter()
            .any(|u| u.unit == shard.0)
    );
    shard_rows(&e, 3, 20, 2_020, "b");
    b.archive_pass(true).unwrap();
    let total = segs();
    assert!(total >= 2_000, "{total} segments");

    // The first check after a backup walks from its index: the whole list.
    count.take();
    assert!(a.daily(sprig_backup::now_ms()).is_empty());
    let (first, heads) = count.take();
    assert!(!heads.is_empty(), "the first check read the shard's head");
    eprintln!("M4 first check: {first} names listed ({total} segments)");

    let mut per_check = Vec::new();
    for n in 1..=10u32 {
        let before = segs();
        shard_rows(&e, 3, 2_020 + n * 3, 2_023 + n * 3, "c");
        b.archive_pass(true).unwrap();
        let new = segs() - before;
        assert!(new >= 1, "check {n}: the head moved");
        std::thread::sleep(CHECK + Duration::from_millis(20));
        count.take();
        assert!(
            a.daily(sprig_backup::now_ms()).is_empty(),
            "check {n}: no gap"
        );
        let (listed, heads) = count.take();
        assert!(!heads.is_empty(), "check {n} ran (it read the head)");
        per_check.push((listed, new));
        eprintln!(
            "M4 check {n}: {listed} names listed, {new} new segments, {} in all",
            segs()
        );
        assert!(
            listed <= 2 + new,
            "M4: check {n} listed {listed} names for {new} new segments (the archive holds {})",
            segs()
        );
    }
    eprintln!("M4 per check (listed, new): {per_check:?}");
}

/// M4: at most `gap_units_per_tick` units' archives are read per tick, the
/// longest unchecked first, so every unit is read in turn. Before, every
/// due tenant's every unit was read in one tick.
#[test]
fn a_gap_check_reads_at_most_its_budget_of_units_per_tick() {
    let d = Dir::new("gap-budget");
    let e = open_engine(&d.0.join("engine"), StoreKind::Rocks);
    let mut cfg = cfg_for(&d);
    cfg.archive.gap_check_every = Duration::from_secs(600);
    cfg.archive.gap_units_per_tick = 2;
    let a = service(&e, &cfg, |u| u == UnitId(T));
    let count = Arc::new(Counting::new(&cfg.default_location));
    a.use_target(
        &cfg.default_location,
        Arc::clone(&count) as Arc<dyn BackupTarget>,
    );
    tenant_rows(&e, 0, 10, "a");
    for s in 2..=6u32 {
        shard_rows(&e, s, 0, 10, "a");
    }
    let m = a.backup_now(T).unwrap().manifest;
    assert_eq!(m.units.len(), 6, "{m:?}");
    count.take();
    let mut seen: Vec<String> = Vec::new();
    for tick in 1..=3 {
        assert!(a.daily(sprig_backup::now_ms()).is_empty());
        let (_, heads) = count.take();
        assert!(
            heads.len() <= 2,
            "M4: tick {tick} read {} units' archives, budget 2: {heads:?}",
            heads.len()
        );
        seen.extend(heads);
    }
    let distinct: HashSet<&String> = seen.iter().collect();
    assert_eq!(
        distinct.len(),
        5,
        "each unit read once in 3 ticks: {seen:?}"
    );
    assert_eq!(seen.len(), 5, "{seen:?}");
    // Every unit read within its interval: nothing more until then.
    assert!(a.daily(sprig_backup::now_ms()).is_empty());
    assert!(count.take().1.is_empty());
}

/// L5's cost guard: a unit led here that a check found whole isn't read
/// again while this node keeps leading it (its own archiver notes any later
/// gap), so a one-node engine, which leads every unit, reads each unit's
/// archive once. A unit whose leadership leaves and comes back is read
/// again. (Old code read no unit led here, so this guards the new reads'
/// cost; it isn't a fail-first.)
#[test]
fn a_unit_led_here_and_found_whole_isnt_read_again_while_led_here() {
    let d = Dir::new("gap-led-once");
    let e = open_engine(&d.0.join("engine"), StoreKind::Rocks);
    let away = Arc::new(AtomicBool::new(false));
    let x = Arc::clone(&away);
    let s3 = shard_unit(T, 3).unwrap();
    let a = service(&e, &cfg_for(&d), move |u| {
        u != s3 || !x.load(Ordering::SeqCst)
    });
    let count = Arc::new(Counting::new(&cfg_for(&d).default_location));
    a.use_target(
        &cfg_for(&d).default_location,
        Arc::clone(&count) as Arc<dyn BackupTarget>,
    );
    tenant_rows(&e, 0, 10, "a");
    for s in 2..=4u32 {
        shard_rows(&e, s, 0, 10, "a");
    }
    a.backup_now(T).unwrap();
    for s in 2..=4u32 {
        shard_rows(&e, s, 10, 20, "b");
    }
    a.archive_pass(true).unwrap();
    count.take();
    assert!(a.daily(sprig_backup::now_ms()).is_empty());
    let (_, heads) = count.take();
    assert_eq!(heads.len(), 3, "each unit read once: {heads:?}");
    for _ in 0..3 {
        std::thread::sleep(CHECK + Duration::from_millis(20));
        assert!(a.daily(sprig_backup::now_ms()).is_empty());
        let (listed, heads) = count.take();
        assert!(heads.is_empty() && listed == 0, "{listed} {heads:?}");
    }
    // Shard 3 led elsewhere for a check, then here again: read again.
    away.store(true, Ordering::SeqCst);
    std::thread::sleep(CHECK + Duration::from_millis(20));
    assert!(a.daily(sprig_backup::now_ms()).is_empty());
    away.store(false, Ordering::SeqCst);
    std::thread::sleep(CHECK + Duration::from_millis(20));
    count.take();
    assert!(a.daily(sprig_backup::now_ms()).is_empty());
    let (_, heads) = count.take();
    assert_eq!(heads.len(), 1, "{heads:?}");
}

/// `list_after` over S3 (`start-after`), live: ignored unless `NBACKUP_S3`
/// names a bucket, as in `s3_live.rs`.
#[test]
#[ignore = "needs S3-compatible storage (NBACKUP_S3)"]
fn s3_lists_only_the_names_after_one() {
    let loc = std::env::var("NBACKUP_S3").expect("NBACKUP_S3=s3://bucket/prefix?endpoint=...");
    let t = sprig_backup::s3::S3Target::from_url(loc.strip_prefix("s3://").unwrap()).unwrap();
    t.create_bucket().unwrap();
    for i in 0..1_100u32 {
        t.put(&format!("after/{i:05}"), b"p").unwrap();
    }
    let l = t.list_after("after/", "after/00099").unwrap();
    assert_eq!(l.len(), 1_000);
    assert_eq!(l.first().map(String::as_str), Some("after/00100"));
    assert!(t.list_after("after/", "after/01099").unwrap().is_empty());
    for n in t.list("after/").unwrap() {
        t.delete(&n).unwrap();
    }
}
