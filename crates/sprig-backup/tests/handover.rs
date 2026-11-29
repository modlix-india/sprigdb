//! SE762: the archive on replicated units is the leader's. A follower
//! uploads nothing and keeps its log from the archive's head on; a new
//! leader continues right after the head, so the archive has no gap and
//! no range twice, and a restore across the handover is whole. (One
//! engine stands for both nodes: `leads` says which role the service
//! plays, and the floor is set back to what a follower's last head read
//! would have left.)

#![allow(clippy::unwrap_used, clippy::many_single_char_names)]

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use common::{Dir, backup_cfg, commit, get, key, open_engine, settle};
use sprig_backup::archive::{ArchiveConfig, read_head, segments};
use sprig_backup::service::BackupService;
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
