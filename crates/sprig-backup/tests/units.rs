//! A tenant with units beyond its own (SE1690, N2P-13, SE1676): every unit
//! is backed up, archived under its tenant and restored renumbered; a
//! restore whose backup lacks a unit the tenant had is refused with 39560.

#![allow(clippy::unwrap_used)]

mod common;

use std::sync::Arc;

use common::{Dir, TestKeys, backup_cfg, commit, key, open_engine, settle};
use sprig_backup::service::BackupService;
use sprig_backup::target::BackupTarget;
use sprig_backup::{LocalDir, units};
use sprig_common::SprigCode;
use sprig_engine::keys::{KeyPrefix, kind};
use sprig_engine::{StoreKind, UnitId};

const T: u64 = 7;

/// A primary key of `tenant` under shard `shard` (shard 2 and up: a shard
/// unit of its own).
fn shard_key(tenant: u64, shard: u32, id: u32) -> Vec<u8> {
    let mut k = KeyPrefix {
        tenant,
        shard,
        object: 3,
        kind: kind::PRIMARY,
        index: 0,
    }
    .to_vec();
    k.extend_from_slice(&id.to_be_bytes());
    k
}

#[test]
fn a_tenant_with_a_shard_unit_is_backed_up_and_restored_whole() {
    let d = Dir::new("units-take");
    let e = open_engine(&d.0.join("engine"), StoreKind::Rocks);
    for i in 0..50u32 {
        commit(&e, &[(key(T, i), Some(format!("v{i}")))]);
        commit(&e, &[(key(T + 1, i), Some(format!("w{i}")))]);
    }
    // Rows under shard 3: a unit of its own.
    for i in 0..20u32 {
        commit(&e, &[(shard_key(T, 3, i), Some(format!("s{i}")))]);
    }
    settle(&e, T);
    let shard = sprig_engine::shards::shard_unit(T, 3).unwrap();
    assert!(
        e.units().iter().any(|(u, _)| *u == shard),
        "{:?}",
        e.units()
    );
    let svc = BackupService::open(e.clone(), backup_cfg(&d), Arc::new(TestKeys)).unwrap();
    // Every unit is in the backup (SE1676).
    let b = svc.backup_now(T).unwrap();
    let units: Vec<u64> = b.manifest.units.iter().map(|u| u.unit).collect();
    assert_eq!(units, vec![T, shard.0], "{:?}", b.manifest);
    assert_eq!(svc.units_not_covered(), 0);
    // Later rows of the shard unit reach a restore through its archive,
    // kept under the tenant (SE1677).
    for i in 20..30u32 {
        commit(&e, &[(shard_key(T, 3, i), Some(format!("s{i}")))]);
    }
    svc.archive_pass(true).unwrap();
    let target = LocalDir::new(d.0.join("backups"));
    assert!(
        target.list(&format!("t{}/", shard.0)).unwrap().is_empty(),
        "the shard unit was archived as a tenant of its own"
    );
    assert!(
        !target
            .list(&format!("t{T}/log/u{:020}/", shard.0))
            .unwrap()
            .is_empty(),
        "the shard unit's log isn't archived under its tenant"
    );
    // Restored into tenant 9: its own unit and shard 3, renumbered.
    let r = svc.restore(T, None, 9, false).unwrap();
    let to = sprig_engine::shards::shard_unit(9, 3).unwrap();
    assert_eq!(r.units, vec![9, to.0], "{r:?}");
    for i in 0..30u32 {
        assert_eq!(
            common::get(&e, &shard_key(9, 3, i)).as_deref(),
            Some(format!("s{i}").as_bytes()),
            "row {i}"
        );
    }
    for i in 0..50u32 {
        assert_eq!(
            common::get(&e, &key(9, i)).as_deref(),
            Some(format!("v{i}").as_bytes())
        );
    }
    // The source is as it was.
    assert_eq!(
        common::get(&e, &shard_key(T, 3, 29)).as_deref(),
        Some(&b"s29"[..])
    );
    // The daily run takes it, as any tenant.
    let done = svc.daily(sprig_backup::now_ms() + 86_400_000);
    assert!(done.contains(&T), "{done:?}");
}

/// A split's target that a backup finds on its node before the node's own
/// cutover gave birth to it (a Raft group can start on a replica ahead of
/// its source's cutover there: the store holds no applied index for it
/// yet) is exported at index 0, while its log starts after the cutover's
/// index. The old restore took its export as its base (here: refused,
/// its source's export already carries its span while the split builds;
/// live, an export without keys: 39999 "... has a gap at log entry 1") and
/// replayed from entry 1. It is restored as born after the backup now,
/// from where the replay of its source's cutover puts it (SE2078).
#[test]
#[allow(clippy::too_many_lines, clippy::many_single_char_names)]
fn a_split_target_backed_up_before_its_birth_restores_from_its_birth() {
    use sprig_engine::Durability;
    use sprig_engine::shards::{SplitCmd, SplitSpec, Target, shard_unit};
    let d = Dir::new("units-unborn");
    let dir = d.0.join("engine");
    let e = open_engine(&dir, StoreKind::Rocks);
    for i in 0..200u32 {
        commit(&e, &[(key(T, i), Some(format!("v{i}")))]);
    }
    settle(&e, T);
    let svc = BackupService::open(e.clone(), backup_cfg(&d), Arc::new(TestKeys)).unwrap();
    svc.archive_pass(true).unwrap();
    let tu = UnitId(T);
    let (t2, t3) = (shard_unit(T, 2).unwrap(), shard_unit(T, 3).unwrap());
    let wait = |t: &sprig_engine::log::Ticket| {
        t.wait().unwrap();
        while e.consensus().applied_index(t.unit()) < t.index() {
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    };
    let spec = SplitSpec {
        job: 1,
        tenant: T,
        sources: vec![0],
        objects: vec![3],
        targets: vec![
            Target { lo: 0, shard: 2 },
            Target {
                lo: 1 << 63,
                shard: 3,
            },
        ],
        dist: Vec::new(),
    };
    wait(
        &e.propose_split(tu, &SplitCmd::Build(spec), Durability::Local)
            .unwrap(),
    );
    let mut after = Vec::new();
    while let Some((from, to)) = e.next_split_chunk(tu, &after, 2_000).unwrap() {
        let cmd = SplitCmd::Chunk {
            job: 1,
            from,
            to: to.clone(),
        };
        wait(&e.propose_split(tu, &cmd, Durability::Local).unwrap());
        after = to;
    }
    // The targets are known on this node before its cutover: the backup
    // exports them at index 0.
    for t in [t2, t3] {
        assert_eq!(e.consensus().applied_index(t), 0);
    }
    let b = svc.backup_now(T).unwrap();
    let listed: Vec<(u64, u64)> = b.manifest.units.iter().map(|u| (u.unit, u.index)).collect();
    assert_eq!(listed[1..], [(t2.0, 0), (t3.0, 0)], "{listed:?}");
    // The cutover: the targets' logs start after the source's index.
    let init = e.consensus().applied_index(tu);
    assert!(init > 1, "{init}");
    wait(
        &e.propose_cutover(tu, 1, vec![1], init, Durability::Local)
            .unwrap(),
    );
    // A restart (the targets' logs then continue after `init`), then rows
    // written into the targets, archived.
    drop(svc);
    drop(e);
    let e = open_engine(&dir, StoreKind::Rocks);
    let svc = BackupService::open(e.clone(), backup_cfg(&d), Arc::new(TestKeys)).unwrap();
    for i in 0..20u32 {
        commit(&e, &[(shard_key(T, 2, 1000 + i), Some(format!("n{i}")))]);
        commit(&e, &[(shard_key(T, 3, 2000 + i), Some(format!("m{i}")))]);
    }
    assert!(e.consensus().applied_index(t2) > init);
    svc.archive_pass(true).unwrap();
    let first = sprig_backup::archive::segments(&LocalDir::new(d.0.join("backups")), T, t2.0)
        .unwrap()
        .first()
        .map(|(f, _, _)| *f);
    assert_eq!(
        first,
        Some(init + 1),
        "the target's archive starts after its birth"
    );
    // The newest state restores: every row the split moved, and the rows
    // written into the targets after it.
    let r = svc.restore(T, None, 9, false);
    assert!(r.is_ok(), "restore of the newest state: {r:?}");
    for i in 0..200u32 {
        let v = format!("v{i}");
        let held = [2, 3]
            .iter()
            .any(|s| common::get(&e, &shard_key(9, *s, i)).as_deref() == Some(v.as_bytes()));
        assert!(held, "row {i} isn't in either restored shard");
    }
    for i in 0..20u32 {
        assert_eq!(
            common::get(&e, &shard_key(9, 2, 1000 + i)).as_deref(),
            Some(format!("n{i}").as_bytes())
        );
        assert_eq!(
            common::get(&e, &shard_key(9, 3, 2000 + i)).as_deref(),
            Some(format!("m{i}").as_bytes())
        );
    }
}

/// A shard unit the archive hasn't held yet when a backup is taken (a
/// split's target, born just before it, as the live bank test does): the
/// backup holds the unit's log from its index on, so a checkpoint before
/// the next archive pass trims nothing the archive needs and a moment
/// after the backup restores (tornfix, SE2042: 39999 "the archive ... has
/// a gap at log entry 6").
#[test]
fn a_shard_unit_born_before_a_backup_is_archived_from_the_backup_on() {
    let d = Dir::new("units-born");
    let e = open_engine(&d.0.join("engine"), StoreKind::Rocks);
    for i in 0..20u32 {
        commit(&e, &[(key(T, i), Some(format!("v{i}")))]);
    }
    settle(&e, T);
    let svc = BackupService::open(e.clone(), backup_cfg(&d), Arc::new(TestKeys)).unwrap();
    svc.archive_pass(true).unwrap();
    // The shard unit appears after the archive's last pass, then the backup.
    for i in 0..5u32 {
        commit(&e, &[(shard_key(T, 3, i), Some(format!("s{i}")))]);
    }
    settle(&e, T);
    let shard = sprig_engine::shards::shard_unit(T, 3).unwrap();
    svc.backup_now(T).unwrap();
    // Later rows, a checkpoint (it trims each log up to its floors) and only
    // then the archive's next pass.
    for i in 5..30u32 {
        commit(&e, &[(shard_key(T, 3, i), Some(format!("s{i}")))]);
    }
    settle(&e, T);
    e.checkpoint().unwrap();
    let report = svc.archive_pass(true).unwrap();
    assert!(
        report.gaps.is_empty(),
        "the archive found a gap: {report:?}"
    );
    let r = svc.restore(T, None, 9, false);
    assert!(r.is_ok(), "restore after the backup: {r:?}");
    let to = sprig_engine::shards::shard_unit(9, 3).unwrap();
    assert!(r.unwrap().units.contains(&to.0));
    for i in 0..30u32 {
        assert_eq!(
            common::get(&e, &shard_key(9, 3, i)).as_deref(),
            Some(format!("s{i}").as_bytes()),
            "row {i}"
        );
    }
    let _ = shard;
}

#[test]
fn a_partition_groups_marker_refuses_later_moments() {
    let d = Dir::new("units-marker");
    let e = open_engine(&d.0.join("engine"), StoreKind::Rocks);
    for i in 0..50u32 {
        commit(&e, &[(key(T, i), Some(format!("v{i}")))]);
    }
    settle(&e, T);
    let svc = BackupService::open(e.clone(), backup_cfg(&d), Arc::new(TestKeys)).unwrap();
    svc.backup_now(T).unwrap();
    let target = LocalDir::new(d.0.join("backups"));
    let k = TestKeys.key(T);
    let now = sprig_backup::now_ms();
    // A group first seen three hours from now: moments up to two hours
    // from now restore; the newest state doesn't.
    let group = (1u64 << 62) | (T << 8) | 1;
    let later = now + 3 * 3_600_000;
    let name = units::marker_name(T, group);
    let body = serde_json::to_vec(&units::Marker {
        unit: group,
        first_seen_ms: later,
    })
    .unwrap();
    target.put(&name, &k.seal(&name, &body).unwrap()).unwrap();
    // `mark` keeps a marker that is there.
    units::mark(&target, &k, T, group, now).unwrap();
    assert_eq!(
        units::markers(&target, &k, T).unwrap()[0].first_seen_ms,
        later
    );
    // A moment every unit's archive holds (SE2080: one in the future isn't
    // held yet, and is refused).
    std::thread::sleep(std::time::Duration::from_millis(2));
    svc.restore(T, Some(now), 9, false).unwrap();
    let err = svc.restore(T, None, 10, false).unwrap_err();
    assert_eq!(err.code(), Some(SprigCode::BackupUnitsNotCovered), "{err}");
    assert!(err.to_string().contains("partition group"), "{err}");
    let err = svc.verify(T, None).unwrap_err();
    assert_eq!(err.code(), Some(SprigCode::BackupUnitsNotCovered), "{err}");
    // Another tenant's marker doesn't count.
    units::refuse_uncovered(&target, &TestKeys.key(T + 1), T + 1, None, &[], &[]).unwrap();
    // A fresh engine's unit holds no split.
    assert!(!units::holds_split(&e, UnitId(T)).unwrap());
}

/// A commit across the tenant's unit and its shard unit, its participant's
/// resolution lost (as a coordinator that died after the commit point), is
/// restored whole at a moment after it, though the participant's log holds
/// later entries but not its finishing one (SE1940); restored into another
/// tenant, the prepare record's anchor and keys move with it.
#[test]
fn a_commit_across_units_comes_back_whole_at_a_moment() {
    use sprig_engine::txn::{CrossFault, CrossStage, TxnOptions};
    let d = Dir::new("units-cross");
    let e = open_engine(&d.0.join("engine"), StoreKind::Rocks);
    for i in 0..20u32 {
        commit(&e, &[(key(T, i), Some(format!("v{i}")))]);
        commit(&e, &[(shard_key(T, 3, i), Some(format!("s{i}")))]);
    }
    settle(&e, T);
    let svc = BackupService::open(e.clone(), backup_cfg(&d), Arc::new(TestKeys)).unwrap();
    svc.backup_now(T).unwrap();
    // The participant's resolution is lost while the fault stays set: its
    // prepare record stays, and the commit point says committed.
    e.txn_shared()
        .set_cross_unit_faults(Some(Arc::new(|s| match s {
            CrossStage::Resolve(_) => CrossFault::Drop,
            _ => CrossFault::Go,
        })));
    let mut t = e.begin(TxnOptions::default()).unwrap();
    t.put(key(T, 100), b"across".to_vec()).unwrap();
    t.put(key(T, 101), b"across".to_vec()).unwrap();
    t.put(shard_key(T, 3, 100), b"across".to_vec()).unwrap();
    let c = t.commit().unwrap();
    let _ = c.wait();
    std::thread::sleep(std::time::Duration::from_millis(5));
    let moment = sprig_backup::now_ms();
    std::thread::sleep(std::time::Duration::from_millis(5));
    // Later entries in the shard unit's log, after its prepare record.
    for i in 200..210u32 {
        commit(&e, &[(shard_key(T, 3, i), Some(format!("late{i}")))]);
    }
    settle(&e, T);
    svc.archive_pass(true).unwrap();
    // Restored into tenant 9 at the moment: the commit is whole there.
    svc.restore(T, Some(moment), 9, false).unwrap();
    e.txn_shared().set_cross_unit_faults(None);
    assert_eq!(
        common::get(&e, &key(9, 100)).as_deref(),
        Some(&b"across"[..])
    );
    assert_eq!(
        common::get(&e, &shard_key(9, 3, 100)).as_deref(),
        Some(&b"across"[..]),
        "the participant's write of the commit across units is missing"
    );
    assert_eq!(
        common::get(&e, &shard_key(9, 3, 205)),
        None,
        "a write after the moment"
    );
    // No prepare record is left behind in the restored shard unit.
    let shard9 = sprig_engine::shards::shard_unit(9, 3).unwrap();
    assert!(
        !sprig_engine::txn::has_prepare_records(e.store().as_ref(), shard9.0).unwrap(),
        "a prepare record was restored"
    );
    // The newest state stops at one cut every unit's archive holds.
    svc.restore(T, None, 10, false).unwrap();
    assert_eq!(
        common::get(&e, &shard_key(10, 3, 209)).as_deref(),
        Some(&b"late209"[..])
    );
    assert_eq!(
        common::get(&e, &shard_key(10, 3, 100)).as_deref(),
        Some(&b"across"[..])
    );
}

/// One cut for every unit (SE2080): a restore of the newest state replays
/// the tenant's unit and its shard unit to the lowest timestamp their
/// archives are complete through, so a unit whose leader archived less
/// (here: the shard unit, led "elsewhere") holds the newer rows of every
/// unit back, not only its own. A moment past that is refused as retryable
/// (39470, SE2081); once the shard unit's leader archives again, the
/// newest state and that moment come back whole. A restore check without
/// the live engine (a tenant not on it) refuses the moment as invalid.
#[test]
#[allow(clippy::too_many_lines)] // one story: the cut, the refusal, the catch-up
fn the_newest_state_is_one_cut_over_every_unit_and_a_moment_not_archived_yet_is_refused() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let dir = Dir::new("units-cut");
    let e = open_engine(&dir.0.join("engine"), StoreKind::Rocks);
    let shard = sprig_engine::shards::shard_unit(T, 3).unwrap();
    let shard_led = Arc::new(AtomicBool::new(true));
    let mut cfg = backup_cfg(&dir);
    let led = Arc::clone(&shard_led);
    cfg.leads = Some(Arc::new(move |u| u != shard || led.load(Ordering::SeqCst)));
    let svc = BackupService::open(e.clone(), cfg, Arc::new(TestKeys)).unwrap();
    let rows = |from: u32, to: u32| {
        for i in from..to {
            commit(&e, &[(key(T, i), Some(format!("v{i}")))]);
            commit(&e, &[(shard_key(T, 3, i), Some(format!("s{i}")))]);
        }
        settle(&e, T);
        settle(&e, shard.0);
    };
    rows(0, 10);
    svc.backup_now(T).unwrap();
    rows(10, 20);
    svc.archive_pass(true).unwrap();
    let target = LocalDir::new(dir.0.join("backups"));
    let complete = |u: UnitId| {
        sprig_backup::archive::read_head_full(&target, &TestKeys, u)
            .unwrap()
            .and_then(|(_, c)| c)
    };
    let state = |u: UnitId| {
        let c = e.consensus();
        format!(
            "unit {}: head {:?}, applied {}, durable {}, proposed {}",
            u.0,
            sprig_backup::archive::read_head_full(&target, &TestKeys, u).unwrap(),
            e.last_applied_of(u),
            c.durable_index(u),
            c.proposed_index(u)
        )
    };
    let c1 = complete(shard).unwrap_or_else(|| {
        panic!(
            "the shard unit's archive doesn't say how far it is complete: {}; {}",
            state(shard),
            state(UnitId(T))
        )
    });
    assert!(complete(UnitId(T)).is_some_and(|c| c >= c1));
    // The shard unit's leader moves away: this node archives only the
    // tenant's own unit from here on.
    shard_led.store(false, Ordering::SeqCst);
    std::thread::sleep(std::time::Duration::from_millis(2));
    rows(20, 30);
    let moment = sprig_backup::now_ms();
    std::thread::sleep(std::time::Duration::from_millis(2));
    let rep = svc.restore(T, None, 9, false).unwrap();
    assert_eq!(rep.cut, Some(c1), "{rep:?}");
    assert!(complete(UnitId(T)).is_some_and(|c| c > c1));
    assert_eq!(complete(shard), Some(c1));
    for i in 0..30u32 {
        let want = |p: &str| (i < 20).then(|| format!("{p}{i}"));
        assert_eq!(
            common::get(&e, &key(9, i)).map(|b| String::from_utf8_lossy(&b).into_owned()),
            want("v"),
            "the tenant's unit, row {i}: not at the cut"
        );
        assert_eq!(
            common::get(&e, &shard_key(9, 3, i)).map(|b| String::from_utf8_lossy(&b).into_owned()),
            want("s"),
            "the shard unit, row {i}: not at the cut"
        );
    }
    // A moment after the shard unit's archive: refused, retryable.
    let err = svc.restore(T, Some(moment), 10, false).unwrap_err();
    assert_eq!(err.code(), Some(SprigCode::ShardBusy), "{err}");
    assert!(err.code().is_some_and(SprigCode::retryable), "{err}");
    let msg = err.to_string();
    assert!(
        msg.contains(&format!("unit {}", shard.0)) && msg.contains("retry"),
        "{msg}"
    );
    assert!(
        common::get(&e, &key(10, 0)).is_none(),
        "a refused restore wrote"
    );
    let err = svc.verify(T, Some(moment)).unwrap_err();
    assert_eq!(err.code(), Some(SprigCode::ShardBusy), "{err}");
    // Without the live engine (a tenant not on it): its archive won't
    // grow, so the moment is refused for good.
    let err = sprig_backup::restore::verify(
        &target,
        &TestKeys.key(T),
        T,
        Some(moment),
        &dir.0.join("w2"),
    )
    .unwrap_err();
    assert_eq!(err.code(), Some(SprigCode::AdminRequestInvalid), "{err}");
    assert!(!err.code().is_some_and(SprigCode::retryable), "{err}");
    // The newest state there is the same cut.
    let v = sprig_backup::restore::verify(&target, &TestKeys.key(T), T, None, &dir.0.join("w3"))
        .unwrap();
    assert_eq!(v.cut, Some(c1), "{v:?}");
    // Its leader archives again: the moment and the newest state restore,
    // every row of both units there.
    shard_led.store(true, Ordering::SeqCst);
    let rep = svc.restore(T, Some(moment), 10, false).unwrap();
    assert_eq!(rep.cut, Some(restore_ts(moment)), "{rep:?}");
    let rep = svc.restore(T, None, 11, false).unwrap();
    assert!(rep.cut.is_some_and(|c| c > c1), "{rep:?}");
    for into in [10, 11] {
        for i in 0..30u32 {
            assert_eq!(
                common::get(&e, &shard_key(into, 3, i)).as_deref(),
                Some(format!("s{i}").as_bytes()),
                "tenant {into}, shard row {i}"
            );
            assert_eq!(
                common::get(&e, &key(into, i)).as_deref(),
                Some(format!("v{i}").as_bytes()),
                "tenant {into}, row {i}"
            );
        }
    }
}

/// The commit timestamp bound a moment restores to.
fn restore_ts(ms: u64) -> u64 {
    sprig_backup::restore::ts_of_ms(ms)
}

/// Builds and cuts over job 1 (object 3 of tenant `T` into shards 2 and 3)
/// on `e`'s tenant unit; returns the cutover's `init_index`.
fn split_and_cut(e: &sprig_engine::Engine) -> u64 {
    use sprig_engine::Durability;
    use sprig_engine::shards::{SplitCmd, SplitSpec, Target};
    let tu = UnitId(T);
    let wait = |t: &sprig_engine::log::Ticket| {
        t.wait().unwrap();
        while e.consensus().applied_index(t.unit()) < t.index() {
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    };
    let spec = SplitSpec {
        job: 1,
        tenant: T,
        sources: vec![0],
        objects: vec![3],
        targets: vec![
            Target { lo: 0, shard: 2 },
            Target {
                lo: 1 << 63,
                shard: 3,
            },
        ],
        dist: Vec::new(),
    };
    wait(
        &e.propose_split(tu, &SplitCmd::Build(spec), Durability::Local)
            .unwrap(),
    );
    let mut after = Vec::new();
    while let Some((from, to)) = e.next_split_chunk(tu, &after, 2_000).unwrap() {
        let cmd = SplitCmd::Chunk {
            job: 1,
            from,
            to: to.clone(),
        };
        wait(&e.propose_split(tu, &cmd, Durability::Local).unwrap());
        after = to;
    }
    let init = e.consensus().applied_index(tu);
    wait(
        &e.propose_cutover(tu, 1, vec![1], init, Durability::Local)
            .unwrap(),
    );
    init
}

/// Every row `split_and_cut` moved is in restored tenant 9's shard 2 or 3.
fn moved_rows_restored(e: &sprig_engine::Engine, n: u32) {
    for i in 0..n {
        let v = format!("v{i}");
        let held = [2, 3]
            .iter()
            .any(|s| common::get(e, &shard_key(9, *s, i)).as_deref() == Some(v.as_bytes()));
        assert!(held, "row {i} isn't in either restored shard");
    }
}

/// A split's targets born in a restart's replay (a crash after the
/// cutover's apply, before the backup service held the targets' logs: here
/// no service was open, and the store lost its memtables, so the reopen
/// applies the cutover again inside `Engine::open`). The service opens
/// after that replay, as on every node. It still holds the targets' logs
/// from their birth, so a checkpoint before the archive's next pass trims
/// nothing a restore needs (SE2221). The old `Shards::on_born` handed the
/// replay's births only to the first listener (the engine's transaction
/// observer): the checkpoint trimmed the targets' first entries and their
/// archive began after them.
#[test]
fn a_target_born_in_a_restarts_replay_is_archived_from_its_birth() {
    use sprig_engine::shards::{Phase, shard_unit};
    let d = Dir::new("units-replayed");
    let dir = d.0.join("engine");
    // A backup before the split.
    {
        let e = open_engine(&dir, StoreKind::Rocks);
        for i in 0..200u32 {
            commit(&e, &[(key(T, i), Some(format!("v{i}")))]);
        }
        settle(&e, T);
        let svc = BackupService::open(e.clone(), backup_cfg(&d), Arc::new(TestKeys)).unwrap();
        svc.archive_pass(true).unwrap();
        svc.backup_now(T).unwrap();
    }
    // The split with no service open, then a crash.
    let mut c = common::engine_cfg(&dir, StoreKind::Rocks);
    c.rocks.avoid_flush_on_close = true;
    let init = split_and_cut(&sprig_engine::Engine::open(c).unwrap());
    assert!(init > 1, "{init}");
    let e = open_engine(&dir, StoreKind::Rocks);
    assert_eq!(
        e.split_state(UnitId(T)).map(|s| s.phase),
        Some(Phase::Retired)
    );
    let t2 = shard_unit(T, 2).unwrap();
    let svc = BackupService::open(e.clone(), backup_cfg(&d), Arc::new(TestKeys)).unwrap();
    for i in 0..20u32 {
        commit(&e, &[(shard_key(T, 2, 1000 + i), Some(format!("n{i}")))]);
        commit(&e, &[(shard_key(T, 3, 2000 + i), Some(format!("m{i}")))]);
    }
    assert!(e.consensus().applied_index(t2) > init);
    // A checkpoint (it trims each log up to its floors), and only then the
    // archive's next pass.
    e.checkpoint().unwrap();
    let report = svc.archive_pass(true).unwrap();
    assert!(
        report.gaps.is_empty(),
        "the archive found a gap: {report:?}"
    );
    let first = sprig_backup::archive::segments(&LocalDir::new(d.0.join("backups")), T, t2.0)
        .unwrap()
        .first()
        .map(|(f, _, _)| *f);
    assert_eq!(
        first,
        Some(init + 1),
        "the target's archive starts after its birth"
    );
    let r = svc.restore(T, None, 9, false);
    assert!(r.is_ok(), "restore of the newest state: {r:?}");
    moved_rows_restored(&e, 200);
    for i in 0..20u32 {
        assert_eq!(
            common::get(&e, &shard_key(9, 2, 1000 + i)).as_deref(),
            Some(format!("n{i}").as_bytes())
        );
        assert_eq!(
            common::get(&e, &shard_key(9, 3, 2000 + i)).as_deref(),
            Some(format!("m{i}").as_bytes())
        );
    }
}

/// A split's target that holds no entry of its own yet (born at the
/// cutover, nothing written to it since) is in every backup taken after
/// its birth, before and after a restart that trimmed the logs: its keys
/// (the rows the split copied) are in no other unit's export, since its
/// source's export leaves out the retired span (encrest5's open question,
/// SE2222).
#[test]
fn a_born_target_with_no_entries_of_its_own_is_in_every_backup() {
    use sprig_engine::shards::shard_unit;
    let d = Dir::new("units-quiet");
    let dir = d.0.join("engine");
    let e = open_engine(&dir, StoreKind::Rocks);
    for i in 0..200u32 {
        commit(&e, &[(key(T, i), Some(format!("v{i}")))]);
    }
    settle(&e, T);
    let svc = BackupService::open(e.clone(), backup_cfg(&d), Arc::new(TestKeys)).unwrap();
    svc.archive_pass(true).unwrap();
    let init = split_and_cut(&e);
    let (t2, t3) = (shard_unit(T, 2).unwrap(), shard_unit(T, 3).unwrap());
    let b = svc.backup_now(T).unwrap();
    let units: Vec<(u64, u64)> = b.manifest.units.iter().map(|u| (u.unit, u.index)).collect();
    let born_in = |units: &[(u64, u64)]| {
        [t2, t3]
            .iter()
            .all(|t| units.iter().any(|(u, i)| *u == t.0 && *i >= init))
    };
    assert!(
        born_in(&units),
        "after the birth: {units:?}, engine units {:?}",
        e.units()
    );
    // A checkpoint, a restart, then another backup.
    svc.archive_pass(true).unwrap();
    e.checkpoint().unwrap();
    drop(svc);
    drop(e);
    let e = open_engine(&dir, StoreKind::Rocks);
    let svc = BackupService::open(e.clone(), backup_cfg(&d), Arc::new(TestKeys)).unwrap();
    let b = svc.backup_now(T).unwrap();
    let units: Vec<(u64, u64)> = b.manifest.units.iter().map(|u| (u.unit, u.index)).collect();
    assert!(
        born_in(&units),
        "after a restart: {units:?}, engine units {:?}",
        e.units()
    );
    let r = svc.restore(T, None, 9, false);
    assert!(r.is_ok(), "restore of the newest state: {r:?}");
    moved_rows_restored(&e, 200);
}

/// A checkpoint between a restart's replay (which told the targets'
/// births) and the backup service's open, with rows already written into
/// the targets, trims nothing the archive needs (SE2225): the cutover's
/// batch wrote the engine's own floor on each target, and the service takes
/// it over at its open. Before, nothing held a target's log in that window,
/// so the checkpoint trimmed every entry since its birth and its archive
/// began after them.
#[test]
fn a_checkpoint_before_the_service_opens_trims_nothing_a_born_target_needs() {
    use sprig_engine::shards::shard_unit;
    let d = Dir::new("units-window");
    let dir = d.0.join("engine");
    {
        let e = open_engine(&dir, StoreKind::Rocks);
        for i in 0..200u32 {
            commit(&e, &[(key(T, i), Some(format!("v{i}")))]);
        }
        settle(&e, T);
        let svc = BackupService::open(e.clone(), backup_cfg(&d), Arc::new(TestKeys)).unwrap();
        svc.archive_pass(true).unwrap();
        svc.backup_now(T).unwrap();
    }
    // The split with no service open, then a crash: the reopen applies the
    // cutover again.
    let mut c = common::engine_cfg(&dir, StoreKind::Rocks);
    c.rocks.avoid_flush_on_close = true;
    let init = split_and_cut(&sprig_engine::Engine::open(c).unwrap());
    let e = open_engine(&dir, StoreKind::Rocks);
    let (t2, t3) = (shard_unit(T, 2).unwrap(), shard_unit(T, 3).unwrap());
    // Writes into the targets and a checkpoint, all before the service
    // opens (a node's Raft start and change log open take this long).
    for i in 0..20u32 {
        commit(&e, &[(shard_key(T, 2, 1000 + i), Some(format!("n{i}")))]);
        commit(&e, &[(shard_key(T, 3, 2000 + i), Some(format!("m{i}")))]);
    }
    assert!(e.consensus().applied_index(t2) > init);
    e.checkpoint().unwrap();
    assert_eq!(
        e.log_first_index_of(t2),
        Some(init + 1),
        "a checkpoint before the service opened trimmed the target's log"
    );
    let svc = BackupService::open(e.clone(), backup_cfg(&d), Arc::new(TestKeys)).unwrap();
    // The service took the engine's holds over.
    assert!(e.born_holds().is_empty(), "{:?}", e.born_holds());
    for t in [t2, t3] {
        assert!(
            e.log_floor_of(t, sprig_backup::archive::FLOOR)
                .is_some_and(|f| f <= init),
            "unit {} floor {:?}",
            t.0,
            e.log_floor_of(t, sprig_backup::archive::FLOOR)
        );
    }
    e.checkpoint().unwrap();
    let report = svc.archive_pass(true).unwrap();
    assert!(
        report.gaps.is_empty(),
        "the archive found a gap: {report:?}"
    );
    for t in [t2, t3] {
        let first = sprig_backup::archive::segments(&LocalDir::new(d.0.join("backups")), T, t.0)
            .unwrap()
            .first()
            .map(|(f, _, _)| *f);
        assert_eq!(
            first,
            Some(init + 1),
            "unit {}'s archive starts after its birth",
            t.0
        );
    }
    let r = svc.restore(T, None, 9, false);
    assert!(r.is_ok(), "restore of the newest state: {r:?}");
    moved_rows_restored(&e, 200);
    for i in 0..20u32 {
        assert_eq!(
            common::get(&e, &shard_key(9, 2, 1000 + i)).as_deref(),
            Some(format!("n{i}").as_bytes())
        );
        assert_eq!(
            common::get(&e, &shard_key(9, 3, 2000 + i)).as_deref(),
            Some(format!("m{i}").as_bytes())
        );
    }
}
