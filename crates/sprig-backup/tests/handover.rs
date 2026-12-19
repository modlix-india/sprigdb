//! SE762: the archive on replicated units is the leader's. A follower
//! uploads nothing and keeps its log from the archive's head on; a new
//! leader continues right after the head, so the archive has no gap and
//! no range twice, and a restore across the handover is whole. (One
//! engine stands for both nodes: `leads` says which role the service
//! plays, and the floor is set back to what a follower's last head read
//! would have left.) A follower that can't read the head holds no floor
//! (SE1536).

#![allow(clippy::unwrap_used, clippy::many_single_char_names)]

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use common::{Dir, backup_cfg, commit, get, key, open_engine, settle};
use sprig_backup::archive::{ArchiveConfig, read_head, segments};
use sprig_backup::service::{BackupService, LeaveArchive, Policy};
use sprig_engine::{StoreKind, UnitId};

const T: u64 = 7;

#[test]
fn a_new_leader_continues_after_the_head_with_no_gap_and_no_overlap() {
    let d = Dir::new("handover");
    let e = open_engine(&d.0.join("engine"), StoreKind::Rocks);
    let leading = Arc::new(AtomicBool::new(true));
    let mut cfg = backup_cfg(&d);
    cfg.archive = ArchiveConfig {
        close_after: std::time::Duration::ZERO,
        follow_every: std::time::Duration::ZERO,
        ..ArchiveConfig::default()
    };
    let l = Arc::clone(&leading);
    cfg.leads = Some(Arc::new(move |_| l.load(Ordering::SeqCst)));
    let a = BackupService::open(e.clone(), cfg.clone(), Arc::new(common::TestKeys)).unwrap();
    for i in 0..100u32 {
        commit(&e, &[(key(T, i), Some(format!("a{i}")))]);
    }
    settle(&e, T);
    a.backup_now(T).unwrap();
    for i in 100..200u32 {
        commit(&e, &[(key(T, i), Some(format!("a{i}")))]);
    }
    settle(&e, T);
    // The leader archives and writes the head.
    let p = a.archive_pass(true).unwrap();
    assert!(p.segments >= 1 && p.led == 1, "{p:?}");
    let target = a.target(T).unwrap();
    let head1 = read_head(target.as_ref(), &common::TestKeys, UnitId(T))
        .unwrap()
        .unwrap();
    assert_eq!(e.log_floor_of(UnitId(T), "backup"), Some(head1));

    // It loses the lead: as a follower it uploads nothing more.
    leading.store(false, Ordering::SeqCst);
    for i in 200..300u32 {
        commit(&e, &[(key(T, i), Some(format!("b{i}")))]);
    }
    settle(&e, T);
    let p = a.archive_pass(true).unwrap();
    assert_eq!((p.segments, p.led, p.followed), (0, 0, 1), "{p:?}");

    // The other node led meanwhile and archived up to head2; this node's
    // floor stands where its last head read left it (head1).
    let b_cfg = cfg.clone();
    let b = BackupService::open(e.clone(), b_cfg, Arc::new(common::TestKeys)).unwrap();
    leading.store(true, Ordering::SeqCst);
    b.archive_pass(true).unwrap();
    let head2 = read_head(target.as_ref(), &common::TestKeys, UnitId(T))
        .unwrap()
        .unwrap();
    assert!(head2 > head1);
    e.set_log_floors("backup", &[(UnitId(T), head1)]).unwrap();
    // A follower's head read (due once its log grew) raises its floor to the
    // head.
    commit(&e, &[(key(T, 1000), Some("x".into()))]);
    settle(&e, T);
    leading.store(false, Ordering::SeqCst);
    a.archive_pass(false).unwrap();
    assert_eq!(e.log_floor_of(UnitId(T), "backup"), Some(head2));
    e.set_log_floors("backup", &[(UnitId(T), head1)]).unwrap();

    // This node takes the lead back: it reads the head and continues after
    // it, uploading nothing twice.
    for i in 300..400u32 {
        commit(&e, &[(key(T, i), Some(format!("c{i}")))]);
    }
    settle(&e, T);
    leading.store(true, Ordering::SeqCst);
    let p = a.archive_pass(true).unwrap();
    assert!(p.segments >= 1, "{p:?}");
    let segs = segments(target.as_ref(), T, T).unwrap();
    for w in segs.windows(2) {
        assert_eq!(w[1].0, w[0].1 + 1, "segments abut: {segs:?}");
    }
    // A restore of everything sees every write, across both handovers.
    let r = a.restore(T, None, 9, false).unwrap();
    assert!(r.replayed >= 300, "{r:?}");
    for i in 0..400u32 {
        assert_eq!(get(&e, &key(9, i)), get(&e, &key(T, i)), "key {i}");
    }
}

/// SE1536: when the default location is this node's own directory (no
/// shared location), a follower can never read the leader's head there, so
/// it holds no archive floor for a tenant archiving to it (its log isn't
/// kept for 1 GiB or an hour, SE1150); a tenant with its own location keeps
/// the follower floor, and with a shared default every tenant does.
#[test]
fn a_follower_holds_no_floor_for_a_tenant_on_its_own_directory() {
    const U: u64 = 8;
    let d = Dir::new("follower-local");
    let e = open_engine(&d.0.join("engine"), StoreKind::Rocks);
    let mut cfg = backup_cfg(&d);
    cfg.archive = ArchiveConfig {
        follow_every: std::time::Duration::ZERO,
        ..ArchiveConfig::default()
    };
    cfg.leads = Some(Arc::new(|_| false));
    let own = d.0.join("own").display().to_string();
    cfg.policy = Arc::new(move |t| {
        Ok(Policy {
            location: if t == U { own.clone() } else { String::new() },
            ..Policy::default()
        })
    });
    let mut local = cfg.clone();
    local.default_is_local = true;
    let svc = BackupService::open(e.clone(), local, Arc::new(common::TestKeys)).unwrap();
    for round in 0..3u32 {
        for i in 0..20u32 {
            commit(&e, &[(key(T, round * 100 + i), Some("t".into()))]);
            commit(&e, &[(key(U, round * 100 + i), Some("u".into()))]);
        }
        settle(&e, T);
        settle(&e, U);
        let p = svc.archive_pass(false).unwrap();
        assert_eq!(
            (p.segments, p.followed, p.floors_let_go),
            (0, 2, 0),
            "{p:?}"
        );
        assert_eq!(e.log_floor_of(UnitId(T), "backup"), None, "round {round}");
        assert!(
            e.log_floor_of(UnitId(U), "backup").is_some(),
            "round {round}"
        );
    }

    // The same node with a shared default location holds T's log too.
    drop(svc);
    let svc = BackupService::open(e.clone(), cfg, Arc::new(common::TestKeys)).unwrap();
    commit(&e, &[(key(T, 1000), Some("t".into()))]);
    settle(&e, T);
    svc.archive_pass(false).unwrap();
    assert!(e.log_floor_of(UnitId(T), "backup").is_some());
}

#[test]
fn a_follower_takes_no_daily_backup() {
    let d = Dir::new("follower-daily");
    let e = open_engine(&d.0.join("engine"), StoreKind::Rocks);
    let mut cfg = backup_cfg(&d);
    cfg.leads = Some(Arc::new(|_| false));
    let svc = BackupService::open(e.clone(), cfg, Arc::new(common::TestKeys)).unwrap();
    commit(&e, &[(key(T, 1), Some("x".into()))]);
    settle(&e, T);
    assert!(svc.daily(sprig_backup::now_ms()).is_empty());
    assert!(svc.list(T).unwrap().is_empty());
    assert_eq!(svc.oldest_backup_ms(), None);
}

/// SE1150: a follower's floor that no head read moves (here: past
/// `follower_hold_age`, zero) is let go to the applied index, so the log
/// isn't kept forever; a later takeover reports the gap after the head and
/// continues after its floor.
#[test]
fn a_followers_floor_is_let_go_past_its_bound_and_a_takeover_reports_the_gap() {
    let d = Dir::new("follower-bound");
    let e = open_engine(&d.0.join("engine"), StoreKind::Rocks);
    let leading = Arc::new(AtomicBool::new(true));
    let mut cfg = backup_cfg(&d);
    cfg.archive = ArchiveConfig {
        close_after: std::time::Duration::ZERO,
        follow_every: std::time::Duration::ZERO,
        follower_hold_age: std::time::Duration::ZERO,
        ..ArchiveConfig::default()
    };
    let l = Arc::clone(&leading);
    cfg.leads = Some(Arc::new(move |_| l.load(Ordering::SeqCst)));
    let a = BackupService::open(e.clone(), cfg, Arc::new(common::TestKeys)).unwrap();
    for i in 0..50u32 {
        commit(&e, &[(key(T, i), Some(format!("a{i}")))]);
    }
    settle(&e, T);
    a.backup_now(T).unwrap();
    let p = a.archive_pass(true).unwrap();
    assert!(p.segments >= 1 && p.led == 1, "{p:?}");
    let target = a.target(T).unwrap();
    let head1 = read_head(target.as_ref(), &common::TestKeys, UnitId(T))
        .unwrap()
        .unwrap();

    // A follower now; no leader archives (no head moves).
    leading.store(false, Ordering::SeqCst);
    for i in 50..100u32 {
        commit(&e, &[(key(T, i), Some(format!("b{i}")))]);
    }
    settle(&e, T);
    let p = a.archive_pass(false).unwrap();
    assert_eq!(
        p.floors_let_go, 0,
        "the first pass only notes the floor: {p:?}"
    );
    assert_eq!(e.log_floor_of(UnitId(T), "backup"), Some(head1));
    std::thread::sleep(std::time::Duration::from_millis(5));
    let p = a.archive_pass(false).unwrap();
    assert_eq!(p.floors_let_go, 1, "{p:?}");
    let applied = e.last_applied_of(UnitId(T));
    let floor = e.log_floor_of(UnitId(T), "backup").unwrap();
    assert!(
        floor > head1 && floor <= applied,
        "floor {floor}, head {head1}, applied {applied}"
    );

    // Leading again: the head is behind the floor, so the archive has a gap.
    for i in 100..120u32 {
        commit(&e, &[(key(T, i), Some(format!("c{i}")))]);
    }
    settle(&e, T);
    leading.store(true, Ordering::SeqCst);
    let p = a.archive_pass(true).unwrap();
    assert_eq!(p.gaps, vec![T], "{p:?}");
    assert!(p.segments >= 1, "{p:?}");
    let segs = segments(target.as_ref(), T, T).unwrap();
    assert_eq!(
        segs.last().map(|s| s.0),
        Some(floor + 1),
        "continues after its floor: {segs:?}"
    );
}

/// SE1150's bound: bytes past `follower_hold_bytes`, or a floor that stayed
/// put past `follower_hold_age`.
/// SE1875: a led unit's segment is due at 32 MiB above its floor (never
/// past a quarter of the leader's bound), and its upload goes unpaced from
/// 64 MiB held (raft-engine's purge threshold); an unknown size is neither.
#[test]
fn a_leaders_archive_keeps_up_by_bytes() {
    use sprig_backup::archive::{archive_behind, due_by_bytes};
    let cfg = ArchiveConfig::default();
    assert!(!due_by_bytes(&cfg, None));
    assert!(!due_by_bytes(&cfg, Some((32 << 20) - 1)));
    assert!(due_by_bytes(&cfg, Some(32 << 20)));
    let small = ArchiveConfig {
        leader_hold_bytes: 64 << 20,
        ..ArchiveConfig::default()
    };
    assert!(
        due_by_bytes(&small, Some(16 << 20)),
        "a quarter of the bound"
    );
    assert!(!archive_behind(&cfg, None));
    assert!(!archive_behind(&cfg, Some((64 << 20) - 1)));
    assert!(archive_behind(&cfg, Some(64 << 20)));
}

#[test]
fn the_follower_bound_is_bytes_or_age() {
    let cfg = ArchiveConfig::default();
    let expired = sprig_backup::archive::follower_floor_expired;
    let min = std::time::Duration::from_secs(60);
    assert!(!expired(&cfg, Some(1 << 20), min));
    assert!(!expired(&cfg, None, min));
    assert!(expired(&cfg, Some((1 << 30) + 1), min));
    assert!(expired(&cfg, None, std::time::Duration::from_secs(3601)));
    assert!(!expired(
        &cfg,
        Some(1 << 30),
        std::time::Duration::from_secs(3600)
    ));
}

/// SE1161: a leader whose backup location is unreachable holds its log
/// only up to its bound (here `leader_hold_age`, 300 ms: a one-node
/// engine's log can't tell its bytes; the bytes rule is
/// `the_leader_bound_is_bytes_or_age`'s and the live run's); past it the
/// floor moves to the applied index, the archive reports a gap and the
/// stall, and once the location answers the archive continues after the
/// floor and a new backup is taken, which covers the gap.
#[test]
fn a_leaders_stalled_archive_holds_its_log_only_to_its_bound() {
    let d = Dir::new("leader-bound");
    let e = open_engine(&d.0.join("engine"), StoreKind::Rocks);
    let mut cfg = backup_cfg(&d);
    cfg.archive = ArchiveConfig {
        close_after: std::time::Duration::ZERO,
        leader_hold_age: std::time::Duration::from_millis(300),
        rebase_retry: std::time::Duration::ZERO,
        ..ArchiveConfig::default()
    };
    cfg.leads = Some(Arc::new(|_| true));
    let loc = std::path::PathBuf::from(&cfg.default_location);
    let away = d.0.join("backups-away");
    let svc = BackupService::open(e.clone(), cfg, Arc::new(common::TestKeys)).unwrap();
    for i in 0..50u32 {
        commit(&e, &[(key(T, i), Some(format!("a{i}")))]);
    }
    settle(&e, T);
    svc.backup_now(T).unwrap();
    let p = svc.archive_pass(true).unwrap();
    assert!(p.segments >= 1 && p.failed.is_empty(), "{p:?}");
    let floor0 = e.log_floor_of(UnitId(T), "backup").unwrap();

    // The location goes away: a file stands where its directory was.
    std::fs::rename(&loc, &away).unwrap();
    std::fs::write(&loc, b"not a directory").unwrap();
    for i in 50..60u32 {
        commit(&e, &[(key(T, i), Some("x".repeat(200)))]);
    }
    settle(&e, T);
    let p = svc.archive_pass(false).unwrap();
    assert_eq!(p.failed.len(), 1, "{p:?}");
    assert_eq!(p.leader_floors_let_go, 0, "under the bound: held: {p:?}");
    assert_eq!(e.log_floor_of(UnitId(T), "backup"), Some(floor0));
    let s = svc.archive_stalls();
    assert_eq!(s.len(), 1, "{s:?}");
    assert!(
        s[0].unit == T && s[0].passes == 1 && s[0].gap.is_none(),
        "{s:?}"
    );

    // Past the bound (failing for longer than 300 ms): the floor moves to
    // the applied index, with a gap and an alert.
    std::thread::sleep(std::time::Duration::from_millis(350));
    for i in 60..200u32 {
        commit(&e, &[(key(T, i), Some("y".repeat(200)))]);
    }
    settle(&e, T);
    let p = svc.archive_pass(false).unwrap();
    assert_eq!(p.leader_floors_let_go, 1, "{p:?}");
    assert_eq!(p.gaps, vec![T], "{p:?}");
    let applied = e.last_applied_of(UnitId(T));
    let floor1 = e.log_floor_of(UnitId(T), "backup").unwrap();
    assert!(
        floor1 > floor0 && floor1 <= applied,
        "floor {floor1}, applied {applied}"
    );
    assert_eq!(svc.archive_floors_let_go(), (1, 0));
    let s = svc.archive_stalls();
    assert_eq!(s[0].gap, Some((floor0 + 1, floor1)), "{s:?}");
    assert!(s[0].passes >= 2, "{s:?}");
    // The backup after the gap can't be taken yet; it stays due.
    assert!(svc.daily(sprig_backup::now_ms()).is_empty());

    // Held again only to the bound: more writes, still unreachable.
    for i in 200..210u32 {
        commit(&e, &[(key(T, i), Some("z".into()))]);
    }
    settle(&e, T);
    svc.archive_pass(false).unwrap();
    assert_eq!(e.log_floor_of(UnitId(T), "backup"), Some(floor1));

    // The location answers again: the archive continues after the floor,
    // the stall ends, and the backup after the gap is taken.
    std::fs::remove_file(&loc).unwrap();
    std::fs::rename(&away, &loc).unwrap();
    let p = svc.archive_pass(false).unwrap();
    assert!(p.failed.is_empty() && p.segments >= 1, "{p:?}");
    let target = svc.target(T).unwrap();
    let segs = segments(target.as_ref(), T, T).unwrap();
    assert_eq!(
        segs.last().map(|s| s.0),
        Some(floor1 + 1),
        "continues after its floor: {segs:?}"
    );
    let s = svc.archive_stalls();
    assert!(
        s.len() == 1 && s[0].passes == 0 && s[0].gap.is_some(),
        "{s:?}"
    );
    assert_eq!(svc.daily(sprig_backup::now_ms()), vec![T]);
    assert!(svc.archive_stalls().is_empty());
    assert_eq!(svc.list(T).unwrap().len(), 2);
}

/// SE1161's bound: bytes past `leader_hold_bytes`, or a floor held past
/// `leader_hold_age`.
#[test]
fn the_leader_bound_is_bytes_or_age() {
    let cfg = ArchiveConfig::default();
    let expired = sprig_backup::archive::leader_floor_expired;
    let min = std::time::Duration::from_secs(60);
    assert!(!expired(&cfg, Some(1 << 20), min));
    assert!(!expired(&cfg, None, min));
    assert!(expired(&cfg, Some((1 << 30) + 1), min));
    assert!(expired(&cfg, None, std::time::Duration::from_secs(3601)));
    assert!(!expired(
        &cfg,
        Some(1 << 30),
        std::time::Duration::from_secs(3600)
    ));
}

/// SE2426 (a): a unit nothing of which was ever archived (no head, no
/// segment), backed up at some index, whose new leader's log starts past
/// that index (it joined by a snapshot after its voters were all replaced)
/// flags a gap when it takes the lead, so a new backup is asked for.
/// Before, its archive just went on from its floor: the entries between
/// the backup and the floor were in no archive, and a restore to a moment
/// after the backup failed (39999 "a gap at log entry ...").
#[test]
fn a_new_leader_past_the_backup_with_nothing_archived_flags_the_gap() {
    let d = Dir::new("snapshot-gap");
    let e = open_engine(&d.0.join("engine"), StoreKind::Rocks);
    let leading = Arc::new(AtomicBool::new(false));
    let mut cfg = backup_cfg(&d);
    cfg.archive = ArchiveConfig {
        close_after: std::time::Duration::ZERO,
        follow_every: std::time::Duration::ZERO,
        ..ArchiveConfig::default()
    };
    let l = Arc::clone(&leading);
    cfg.leads = Some(Arc::new(move |_| l.load(Ordering::SeqCst)));
    let a = BackupService::open(e.clone(), cfg, Arc::new(common::TestKeys)).unwrap();
    for i in 0..50u32 {
        commit(&e, &[(key(T, i), Some(format!("a{i}")))]);
    }
    settle(&e, T);
    a.backup_now(T).unwrap();
    let target = a.target(T).unwrap();
    assert!(
        read_head(target.as_ref(), &common::TestKeys, UnitId(T))
            .unwrap()
            .is_none()
    );
    for i in 50..100u32 {
        commit(&e, &[(key(T, i), Some(format!("b{i}")))]);
    }
    settle(&e, T);
    // As a replica given a snapshot: its log (and floor) start past the
    // backup's index.
    let applied = e.last_applied_of(UnitId(T));
    e.set_log_floors("backup", &[(UnitId(T), applied - 5)])
        .unwrap();
    leading.store(true, Ordering::SeqCst);
    let p = a.archive_pass(true).unwrap();
    assert_eq!(p.gaps, vec![T], "{p:?}");

    // A unit whose floor is at the backup's index: no gap.
    let d2 = Dir::new("snapshot-nogap");
    let e2 = open_engine(&d2.0.join("engine"), StoreKind::Rocks);
    let mut cfg2 = backup_cfg(&d2);
    cfg2.leads = Some(Arc::new(|_| true));
    let b = BackupService::open(e2.clone(), cfg2, Arc::new(common::TestKeys)).unwrap();
    for i in 0..50u32 {
        commit(&e2, &[(key(T, i), Some(format!("a{i}")))]);
    }
    settle(&e2, T);
    b.backup_now(T).unwrap();
    for i in 50..100u32 {
        commit(&e2, &[(key(T, i), Some(format!("b{i}")))]);
    }
    settle(&e2, T);
    let p = b.archive_pass(true).unwrap();
    assert!(p.gaps.is_empty(), "{p:?}");
    assert!(p.segments >= 1, "{p:?}");
}

/// A primary key of `tenant` under shard `shard` (shard 2 and up: a shard
/// unit of its own).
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

/// How often the tenant leader reads its units' archives in these tests.
const CHECK: std::time::Duration = std::time::Duration::from_millis(300);

/// SE2426 (b)'s setting: one engine stands for two nodes. Service `a` leads
/// tenant `T`'s own unit, `b` its shard unit (shard 3). After a backup on
/// `a`, `b` takes the shard over with its log past the backup (a replica
/// given a snapshot, nothing archived since the backup): `b` notes the gap,
/// and drops the rebase, as it doesn't lead the tenant. Returns the
/// services, the shard unit and a moment after the gap.
fn gap_away(
    d: &Dir,
    local: bool,
) -> (
    sprig_engine::Engine,
    BackupService,
    BackupService,
    UnitId,
    u64,
) {
    let e = open_engine(&d.0.join("engine"), StoreKind::Rocks);
    let shard = sprig_engine::shards::shard_unit(T, 3).unwrap();
    let mut cfg = backup_cfg(d);
    cfg.default_is_local = local;
    cfg.archive = ArchiveConfig {
        close_after: std::time::Duration::ZERO,
        follow_every: std::time::Duration::ZERO,
        gap_check_every: CHECK,
        ..ArchiveConfig::default()
    };
    let mut a_cfg = cfg.clone();
    a_cfg.leads = Some(Arc::new(move |u| u != shard));
    let mut b_cfg = cfg;
    b_cfg.leads = Some(Arc::new(move |u| u == shard));
    let a = BackupService::open(e.clone(), a_cfg, Arc::new(common::TestKeys)).unwrap();
    let b = BackupService::open(e.clone(), b_cfg, Arc::new(common::TestKeys)).unwrap();
    let rows = |from: u32, to: u32, tag: &str| {
        for i in from..to {
            commit(&e, &[(key(T, i), Some(format!("{tag}{i}")))]);
            commit(&e, &[(shard_key(T, 3, i), Some(format!("s{tag}{i}")))]);
        }
        settle(&e, T);
        settle(&e, shard.0);
    };
    rows(0, 50, "a");
    let m = a.backup_now(T).unwrap().manifest;
    assert!(m.units.iter().any(|u| u.unit == shard.0), "{m:?}");
    // The tenant leader's archive and first check: nothing to see yet.
    a.archive_pass(true).unwrap();
    assert!(a.daily(sprig_backup::now_ms()).is_empty());
    rows(50, 100, "b");
    std::thread::sleep(std::time::Duration::from_millis(5));
    let moment = sprig_backup::now_ms();
    std::thread::sleep(std::time::Duration::from_millis(5));
    let applied = e.last_applied_of(shard);
    e.set_log_floors("backup", &[(shard, applied - 5)]).unwrap();
    let p = b.archive_pass(true).unwrap();
    assert_eq!(p.gaps, vec![shard.0], "{p:?}");
    assert!(p.segments >= 1, "{p:?}");
    // The shard's leader doesn't lead the tenant: no backup there.
    assert!(b.daily(sprig_backup::now_ms()).is_empty());
    a.archive_pass(true).unwrap();
    (e, a, b, shard, moment)
}

/// SE2426 (b): a gap in a shard unit's archive noted on the node leading
/// the shard, which doesn't lead the tenant's own unit, gets its new backup
/// on the tenant unit's leader: its daily run reads the archives of the
/// tenant's units led elsewhere (the newest backup's index for each, then
/// its head and segments) at most every `gap_check_every`, finds the hole
/// after the backup and takes the backup itself. Moments after it restore.
/// Before, nothing told the tenant's leader, and every later moment failed
/// with 39999 "a gap at log entry N" until the next daily backup.
#[test]
fn a_gap_noted_away_from_the_tenant_leader_is_rebased_there() {
    let d = Dir::new("gap-away");
    let (e, a, b, shard, moment) = gap_away(&d, false);
    let err = a.restore(T, Some(moment), 9, false).unwrap_err();
    assert!(err.to_string().contains("has a gap at log entry"), "{err}");

    // Within the check's interval (plus a margin), the tenant's leader
    // takes the backup.
    let t0 = std::time::Instant::now();
    loop {
        if a.daily(sprig_backup::now_ms()).contains(&T) {
            break;
        }
        assert!(
            t0.elapsed() < CHECK + std::time::Duration::from_secs(3),
            "no rebase on the tenant's leader within {:?} of the gap",
            CHECK + std::time::Duration::from_secs(3)
        );
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    let backups = a.list(T).unwrap();
    assert_eq!(backups.len(), 2, "{backups:?}");
    let floor = e.log_floor_of(shard, "backup").unwrap();
    let at = backups[1]
        .units
        .iter()
        .find(|u| u.unit == shard.0)
        .map(|u| u.index);
    assert!(at.is_some_and(|i| i >= floor), "{at:?} {floor}");

    // Rows after it on both units: a moment after them restores whole.
    for i in 100..120u32 {
        commit(&e, &[(key(T, i), Some(format!("c{i}")))]);
        commit(&e, &[(shard_key(T, 3, i), Some(format!("sc{i}")))]);
    }
    settle(&e, T);
    settle(&e, shard.0);
    std::thread::sleep(std::time::Duration::from_millis(5));
    let later = sprig_backup::now_ms();
    std::thread::sleep(std::time::Duration::from_millis(5));
    b.archive_pass(true).unwrap();
    a.archive_pass(true).unwrap();
    let r = a.restore(T, Some(later), 10, false).unwrap();
    assert_eq!(
        r.units,
        vec![10, sprig_engine::shards::shard_unit(10, 3).unwrap().0],
        "{r:?}"
    );
    for i in 0..120u32 {
        assert_eq!(get(&e, &key(10, i)), get(&e, &key(T, i)), "row {i}");
        assert_eq!(
            get(&e, &shard_key(10, 3, i)),
            get(&e, &shard_key(T, 3, i)),
            "shard row {i}"
        );
        assert!(get(&e, &shard_key(10, 3, i)).is_some(), "shard row {i}");
    }
    // The next checks find no gap: no backup more.
    std::thread::sleep(CHECK);
    assert!(a.daily(sprig_backup::now_ms()).is_empty());
}

/// SE2426 (b), SE1536: a tenant archiving to the default location while that
/// is each node's own directory gets no check on its leader: the shard's
/// archive is in its own leader's directory, which no other node reads, so
/// the leader would see holes that aren't there. Its gaps show only to a
/// restore, as before.
#[test]
fn a_tenant_on_its_leaders_own_directory_isnt_checked_for_gaps() {
    let d = Dir::new("gap-away-local");
    let (_e, a, _b, _shard, _moment) = gap_away(&d, true);
    let t0 = std::time::Instant::now();
    while t0.elapsed() < CHECK * 3 {
        assert!(a.daily(sprig_backup::now_ms()).is_empty());
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
    assert_eq!(a.list(T).unwrap().len(), 1);
}

/// SE2426 (c): a leader about to hand a unit's leadership to a voter that
/// may have joined by a snapshot uploads its archive up to the index it
/// applied first, whether or not a segment is due (here it isn't: 30 s
/// `close_after`). A unit not led here: nothing, at once. A location that
/// doesn't answer: `false` after the bound, and the caller goes on.
#[test]
fn a_leader_handing_off_archives_up_to_its_applied_index() {
    let d = Dir::new("leaving");
    let e = open_engine(&d.0.join("engine"), StoreKind::Rocks);
    let leading = Arc::new(AtomicBool::new(true));
    let mut cfg = backup_cfg(&d);
    let l = Arc::clone(&leading);
    cfg.leads = Some(Arc::new(move |_| l.load(Ordering::SeqCst)));
    let loc = std::path::PathBuf::from(&cfg.default_location);
    let svc = BackupService::open(e.clone(), cfg, Arc::new(common::TestKeys)).unwrap();
    for i in 0..50u32 {
        commit(&e, &[(key(T, i), Some(format!("a{i}")))]);
    }
    settle(&e, T);
    svc.backup_now(T).unwrap();
    for i in 50..80u32 {
        commit(&e, &[(key(T, i), Some(format!("b{i}")))]);
    }
    settle(&e, T);
    let p = svc.archive_pass(false).unwrap();
    assert_eq!(p.segments, 0, "not due yet: {p:?}");
    let applied = e.last_applied_of(UnitId(T));
    assert!(
        svc.archive_before_leaving(UnitId(T), std::time::Duration::from_secs(10))
            .complete()
    );
    let target = svc.target(T).unwrap();
    let head = read_head(target.as_ref(), &common::TestKeys, UnitId(T))
        .unwrap()
        .unwrap();
    assert!(head >= applied, "head {head}, applied {applied}");

    // Not led here: nothing uploaded.
    leading.store(false, Ordering::SeqCst);
    for i in 80..90u32 {
        commit(&e, &[(key(T, i), Some(format!("c{i}")))]);
    }
    settle(&e, T);
    let segs = segments(target.as_ref(), T, T).unwrap().len();
    assert!(
        svc.archive_before_leaving(UnitId(T), std::time::Duration::from_secs(10))
            .complete()
    );
    assert_eq!(segments(target.as_ref(), T, T).unwrap().len(), segs);

    // The location doesn't answer: false after the bound.
    leading.store(true, Ordering::SeqCst);
    svc.archive_pass(false).unwrap();
    std::fs::rename(&loc, d.0.join("away")).unwrap();
    std::fs::write(&loc, b"not a directory").unwrap();
    for i in 90..100u32 {
        commit(&e, &[(key(T, i), Some(format!("d{i}")))]);
    }
    settle(&e, T);
    let t0 = std::time::Instant::now();
    assert_eq!(
        svc.archive_before_leaving(UnitId(T), std::time::Duration::from_millis(300)),
        LeaveArchive::TimedOut
    );
    let took = t0.elapsed();
    assert!(
        took >= std::time::Duration::from_millis(300) && took < std::time::Duration::from_secs(5),
        "{took:?}"
    );
}

/// SE2426 (c), the cost with backups off: a tenant whose backups are off
/// reads its policy and nothing else before a hand-off or a voter change:
/// no close, no pass, nothing in the location.
#[test]
fn a_tenant_with_backups_off_does_nothing_before_a_hand_off() {
    let d = Dir::new("leaving-off");
    let e = open_engine(&d.0.join("engine"), StoreKind::Rocks);
    let mut cfg = backup_cfg(&d);
    cfg.leads = Some(Arc::new(|_| true));
    cfg.policy = Arc::new(|_| {
        Ok(Policy {
            enabled: false,
            ..Policy::default()
        })
    });
    let svc = BackupService::open(e.clone(), cfg, Arc::new(common::TestKeys)).unwrap();
    for i in 0..20u32 {
        commit(&e, &[(key(T, i), Some(format!("a{i}")))]);
    }
    settle(&e, T);
    let t0 = std::time::Instant::now();
    assert!(
        svc.archive_before_leaving(UnitId(T), std::time::Duration::from_secs(10))
            .complete()
    );
    assert!(
        t0.elapsed() < std::time::Duration::from_millis(50),
        "{:?}",
        t0.elapsed()
    );
    // Nothing of the tenant in its location.
    assert!(!d.0.join("backups").join(format!("t{T}")).exists());
    assert_eq!(e.log_floor_of(UnitId(T), "backup"), None);
}

/// A second tenant led on the same engine (review20 L1's tests).
const T2: u64 = 9;

/// A policy that blocks while `slow` is set for tenant [`T2`], counting
/// that tenant's reads, and backs every tenant up to the default location.
fn slow_policy(
    slow: &Arc<AtomicBool>,
    reads: &Arc<std::sync::atomic::AtomicU64>,
) -> sprig_backup::service::PolicyFn {
    let (slow, reads) = (Arc::clone(slow), Arc::clone(reads));
    Arc::new(move |t| {
        if t == T2 {
            reads.fetch_add(1, Ordering::SeqCst);
            while slow.load(Ordering::SeqCst) {
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
        }
        Ok(Policy::default())
    })
}

/// review20 L1: the bound is a cap on the caller's wait. While another
/// pass holds the archive (here blocked 2 s reading a second tenant's
/// settings, as a slow location would hold it), a move's pass of one unit
/// answers within its bound, and it reads nothing of any other unit.
#[test]
fn the_pass_before_a_voter_leaves_answers_within_its_bound() {
    let d = Dir::new("leaving-cap");
    let e = open_engine(&d.0.join("engine"), StoreKind::Rocks);
    let slow = Arc::new(AtomicBool::new(false));
    let reads = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let mut cfg = backup_cfg(&d);
    cfg.leads = Some(Arc::new(|_| true));
    cfg.policy = slow_policy(&slow, &reads);
    let svc = BackupService::open(e.clone(), cfg, Arc::new(common::TestKeys)).unwrap();
    for i in 0..20u32 {
        commit(&e, &[(key(T, i), Some(format!("a{i}")))]);
        commit(&e, &[(key(T2, i), Some(format!("b{i}")))]);
    }
    settle(&e, T);
    settle(&e, T2);
    svc.archive_pass(true).unwrap();
    for i in 20..30u32 {
        commit(&e, &[(key(T, i), Some(format!("a{i}")))]);
    }
    settle(&e, T);
    // One unit alone: no other tenant's settings read.
    let before = reads.load(Ordering::SeqCst);
    assert_eq!(
        svc.archive_before_leaving(UnitId(T), std::time::Duration::from_secs(5)),
        LeaveArchive::Done
    );
    assert_eq!(
        reads.load(Ordering::SeqCst),
        before,
        "the pass before a voter leaves read another tenant's settings"
    );
    // Another pass holds the archive for 2 s.
    slow.store(true, Ordering::SeqCst);
    let busy = {
        let svc = svc.clone();
        std::thread::spawn(move || {
            let _ = svc.archive_pass(false);
        })
    };
    while reads.load(Ordering::SeqCst) == before {
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    let release = {
        let slow = Arc::clone(&slow);
        std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_secs(2));
            slow.store(false, Ordering::SeqCst);
        })
    };
    for i in 30..40u32 {
        commit(&e, &[(key(T, i), Some(format!("a{i}")))]);
    }
    settle(&e, T);
    let t0 = std::time::Instant::now();
    let found = svc.archive_before_leaving(UnitId(T), std::time::Duration::from_millis(300));
    let took = t0.elapsed();
    assert!(
        took < std::time::Duration::from_millis(450),
        "the caller waited {took:?} for a 300 ms bound behind another pass ({found:?})"
    );
    assert_eq!(found, LeaveArchive::TimedOut);
    release.join().unwrap();
    busy.join().unwrap();
}

/// review20 L2: a tenant whose settings can't be read isn't taken for one
/// with backups on. They are read again within the bound, with no pass
/// meanwhile (no stall noted), and the answer is `Unknown` at the bound, or
/// what they say once they can be read.
#[test]
fn unreadable_settings_before_a_voter_leaves_run_no_pass() {
    let d = Dir::new("leaving-unknown");
    let e = open_engine(&d.0.join("engine"), StoreKind::Rocks);
    let readable_at = Arc::new(std::sync::Mutex::new(None::<std::time::Instant>));
    let mut cfg = backup_cfg(&d);
    cfg.leads = Some(Arc::new(|_| true));
    let r = Arc::clone(&readable_at);
    cfg.policy = Arc::new(move |_| match *r.lock().unwrap() {
        Some(at) if std::time::Instant::now() >= at => Ok(Policy {
            enabled: false,
            ..Policy::default()
        }),
        _ => Err(sprig_common::SprigError::internal(
            "the gateway is starting",
        )),
    });
    let svc = BackupService::open(e.clone(), cfg, Arc::new(common::TestKeys)).unwrap();
    for i in 0..20u32 {
        commit(&e, &[(key(T, i), Some(format!("a{i}")))]);
    }
    settle(&e, T);
    let t0 = std::time::Instant::now();
    let found = svc.archive_before_leaving(UnitId(T), std::time::Duration::from_millis(600));
    let took = t0.elapsed();
    assert!(
        svc.archive_stalls().is_empty(),
        "a pass ran while the settings couldn't be read: {:?}",
        svc.archive_stalls()
    );
    assert_eq!(found, LeaveArchive::Unknown);
    assert!(
        took >= std::time::Duration::from_millis(600)
            && took < std::time::Duration::from_millis(900),
        "{took:?}"
    );
    // Readable (backups off) 200 ms in: the answer comes then.
    *readable_at.lock().unwrap() =
        Some(std::time::Instant::now() + std::time::Duration::from_millis(200));
    let t0 = std::time::Instant::now();
    let found = svc.archive_before_leaving(UnitId(T), std::time::Duration::from_secs(2));
    let took = t0.elapsed();
    assert_eq!(found, LeaveArchive::NothingToDo);
    assert!(took < std::time::Duration::from_millis(500), "{took:?}");
}

/// review20 L3: leadership lost while the pass waits on a location that
/// doesn't answer ends the wait at once: the next leader archives from the
/// head on, so there is nothing to wait for and no gap to warn of.
#[test]
fn leadership_lost_during_the_pass_before_a_voter_leaves_ends_it() {
    let d = Dir::new("leaving-lost");
    let e = open_engine(&d.0.join("engine"), StoreKind::Rocks);
    let leading = Arc::new(AtomicBool::new(true));
    let mut cfg = backup_cfg(&d);
    let l = Arc::clone(&leading);
    cfg.leads = Some(Arc::new(move |_| l.load(Ordering::SeqCst)));
    let loc = std::path::PathBuf::from(&cfg.default_location);
    let svc = BackupService::open(e.clone(), cfg, Arc::new(common::TestKeys)).unwrap();
    for i in 0..20u32 {
        commit(&e, &[(key(T, i), Some(format!("a{i}")))]);
    }
    settle(&e, T);
    svc.archive_pass(true).unwrap();
    std::fs::rename(&loc, d.0.join("away")).unwrap();
    std::fs::write(&loc, b"not a directory").unwrap();
    for i in 20..30u32 {
        commit(&e, &[(key(T, i), Some(format!("b{i}")))]);
    }
    settle(&e, T);
    let flip = {
        let leading = Arc::clone(&leading);
        std::thread::spawn(move || {
            std::thread::sleep(std::time::Duration::from_millis(150));
            leading.store(false, Ordering::SeqCst);
        })
    };
    let t0 = std::time::Instant::now();
    let found = svc.archive_before_leaving(UnitId(T), std::time::Duration::from_secs(3));
    let took = t0.elapsed();
    flip.join().unwrap();
    assert!(
        took < std::time::Duration::from_millis(600),
        "leadership lost at 150 ms; the pass waited {took:?} ({found:?})"
    );
    assert_eq!(found, LeaveArchive::NotLeader);
}

/// review20 M3: a led unit's stall noted while its tenant's settings
/// couldn't be read (a gateway starting, SE2490) goes once they say its
/// backups are off: the stalled-units gauge comes back to 0.
#[test]
fn a_stall_noted_before_the_settings_goes_when_backups_are_off() {
    let d = Dir::new("stall-off");
    let e = open_engine(&d.0.join("engine"), StoreKind::Rocks);
    let known = Arc::new(AtomicBool::new(false));
    let mut cfg = backup_cfg(&d);
    cfg.leads = Some(Arc::new(|_| true));
    let k = Arc::clone(&known);
    cfg.policy = Arc::new(move |_| {
        if k.load(Ordering::SeqCst) {
            Ok(Policy {
                enabled: false,
                ..Policy::default()
            })
        } else {
            Err(sprig_common::SprigError::internal(
                "the gateway is starting",
            ))
        }
    });
    let svc = BackupService::open(e.clone(), cfg, Arc::new(common::TestKeys)).unwrap();
    for i in 0..20u32 {
        commit(&e, &[(key(T, i), Some(format!("a{i}")))]);
    }
    settle(&e, T);
    let _ = svc.archive_pass(false);
    assert!(
        svc.archive_stalls().iter().any(|s| s.unit == T),
        "the first pass, settings unreadable, notes a stall: {:?}",
        svc.archive_stalls()
    );
    known.store(true, Ordering::SeqCst);
    let _ = svc.archive_pass(false);
    assert!(
        svc.archive_stalls().is_empty(),
        "backups off, yet still stalled: {:?}",
        svc.archive_stalls()
    );
}
