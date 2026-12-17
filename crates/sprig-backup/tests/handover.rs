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
use sprig_backup::service::{BackupService, Policy};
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
