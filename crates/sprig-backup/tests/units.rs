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

/// The daily run and its newest-backup listing ask for the policy of the
/// tenants whose own unit is led here, never of a shard unit led here as if
/// it were a tenant (SE2441: the gateway's settings have no tenant of that
/// id, 39072, so every node leading a shard unit failed that read every
/// pass). The tenant's own unit still gets its daily backup, which holds
/// the shard unit; the archive still keeps the shard unit's log under its
/// tenant; the `BackupMissed` gauge still covers the tenant.
#[test]
fn the_daily_run_asks_no_policy_for_a_led_shard_unit_and_still_backs_up_its_tenant() {
    use std::sync::Mutex;
    let d = Dir::new("units-daily-shard");
    let e = open_engine(&d.0.join("engine"), StoreKind::Rocks);
    for i in 0..20u32 {
        commit(&e, &[(key(T, i), Some(format!("v{i}")))]);
        commit(&e, &[(shard_key(T, 3, i), Some(format!("s{i}")))]);
    }
    settle(&e, T);
    let shard = sprig_engine::shards::shard_unit(T, 3).unwrap();
    assert!(
        e.units().iter().any(|(u, _)| *u == shard),
        "{:?}",
        e.units()
    );
    // As the gateway's: no tenant has a shard unit's id.
    let asked: Arc<Mutex<Vec<u64>>> = Arc::default();
    let mut cfg = backup_cfg(&d);
    let seen = Arc::clone(&asked);
    cfg.policy = Arc::new(move |t| {
        seen.lock().unwrap().push(t);
        if units::owner(UnitId(t)).is_some() {
            return Err(sprig_common::SprigError::internal(format!(
                "tenant {t} has no directory entry"
            )));
        }
        Ok(sprig_backup::service::Policy::default())
    });
    let svc = BackupService::open(e.clone(), cfg, Arc::new(TestKeys)).unwrap();
    svc.archive_pass(true).unwrap();
    // Now, not a day ahead: the gauge counts a tenant first seen without a
    // backup from that sight, and keeps the later of it and its backup.
    let done = svc.daily(sprig_backup::now_ms());
    let not_tenants: Vec<u64> = asked
        .lock()
        .unwrap()
        .iter()
        .copied()
        .filter(|&t| units::owner(UnitId(t)).is_some())
        .collect();
    assert!(
        not_tenants.is_empty(),
        "policy() asked for unit ids that are no tenant: {not_tenants:?}"
    );
    // The tenant's own unit: its daily backup, holding the shard unit.
    assert_eq!(done, vec![T], "{done:?}");
    let newest = svc.list(T).unwrap().last().cloned().unwrap();
    let held: Vec<u64> = newest.units.iter().map(|u| u.unit).collect();
    assert_eq!(held, vec![T, shard.0], "{newest:?}");
    // The `BackupMissed` gauge covers the tenant: its newest backup.
    assert_eq!(svc.oldest_backup_ms(), Some(newest.taken_ms));
    // The shard unit's later rows: archived under its tenant, as before.
    for i in 20..30u32 {
        commit(&e, &[(shard_key(T, 3, i), Some(format!("s{i}")))]);
    }
    svc.archive_pass(true).unwrap();
    let target = LocalDir::new(d.0.join("backups"));
    assert!(target.list(&format!("t{}/", shard.0)).unwrap().is_empty());
    assert!(
        !target
            .list(&format!("t{T}/log/u{:020}/", shard.0))
            .unwrap()
            .is_empty(),
        "the shard unit's log isn't archived under its tenant"
    );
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

/// The balances of tenant `t`'s bank: four accounts in its own unit
/// (`key`), four in shard unit 3 (`shard_key`).
fn bank(e: &sprig_engine::Engine, t: u64) -> Vec<i64> {
    let bal = |k: &[u8]| {
        common::get(e, k).map_or(i64::MIN, |b| {
            String::from_utf8_lossy(&b)
                .parse::<i64>()
                .unwrap_or(i64::MIN)
        })
    };
    (0..4u32)
        .map(|i| bal(&key(t, i)))
        .chain((0..4u32).map(|i| bal(&shard_key(t, 3, i))))
        .collect()
}

/// SE2199: a commit across units comes back on every unit or on none at a
/// moment its participant's archive holds only the prepare record of: the
/// participant's finishing entry came after that unit's last pass (its
/// leader moved away), and the prepare record, an entry without versioned
/// writes, is the last entry its archive holds before the moment
/// (`reached`: false) or comes just before an entry after it (`reached`:
/// true). The replay held it back for a timestamp and dropped it at the
/// archive's end or at the first entry after the moment, while the anchor's
/// commit point (in the shard unit) applied: the restored bank lost the
/// participant's half (10 of 800). Now a prepare record is always replayed
/// and the restore's finish decides it by the anchor's record.
#[allow(clippy::many_single_char_names, clippy::similar_names)]
fn a_commit_whose_participant_archived_only_its_prepare_restores_whole(reached: bool) {
    use sprig_engine::txn::{CrossFault, CrossStage, TxnOptions};
    use std::sync::atomic::{AtomicBool, Ordering};
    let d = Dir::new(if reached {
        "units-torn-r"
    } else {
        "units-torn-u"
    });
    let e = open_engine(&d.0.join("engine"), StoreKind::Rocks);
    let own = UnitId(T);
    let shard = sprig_engine::shards::shard_unit(T, 3).unwrap();
    let own_led = Arc::new(AtomicBool::new(true));
    let mut cfg = backup_cfg(&d);
    let led = Arc::clone(&own_led);
    cfg.leads = Some(Arc::new(move |u| u != own || led.load(Ordering::SeqCst)));
    for i in 0..4u32 {
        commit(&e, &[(key(T, i), Some("100".into()))]);
        commit(&e, &[(shard_key(T, 3, i), Some("100".into()))]);
    }
    settle(&e, T);
    settle(&e, shard.0);
    let svc = BackupService::open(e.clone(), cfg, Arc::new(TestKeys)).unwrap();
    svc.backup_now(T).unwrap();
    // The coordinator's resolution of the tenant's unit (its participant)
    // is lost: the commit is visible, its finishing entry comes only with
    // the next resolver pass.
    e.txn_shared()
        .set_cross_unit_faults(Some(Arc::new(move |s| match s {
            CrossStage::Resolve(u) if u == own.0 => CrossFault::Drop,
            _ => CrossFault::Go,
        })));
    // Account 0 of the tenant's unit pays 5 to each of shard accounts 0
    // and 1: two writes in the shard unit, so it anchors there.
    let mut t = e.begin(TxnOptions::default()).unwrap();
    t.put(key(T, 0), b"90".to_vec()).unwrap();
    t.put(shard_key(T, 3, 0), b"105".to_vec()).unwrap();
    t.put(shard_key(T, 3, 1), b"105".to_vec()).unwrap();
    let c = t.commit().unwrap();
    let _ = c.wait();
    e.txn_shared().set_cross_unit_faults(None);
    std::thread::sleep(std::time::Duration::from_millis(5));
    let moment = sprig_backup::now_ms();
    std::thread::sleep(std::time::Duration::from_millis(5));
    if reached {
        // An entry after the moment in the tenant's unit, after the prepare
        // record, written below the transaction layer (a commit would run
        // the resolver first, and its finishing entry would come before).
        let shared = e.txn_shared();
        shared.observe(shared.now());
        let at = shared.now();
        let mut v = Vec::new();
        sprig_engine::txn::mvcc::encode_value_into(&mut v, Some(b"later"));
        let mut p = sprig_engine::log::Payload::new();
        p.put(
            sprig_engine::Cf::Data,
            &sprig_engine::keys::versioned(&key(T, 50), at),
            &v,
        );
        e.consensus()
            .propose(own, p.into_bytes(), sprig_engine::Durability::Local)
            .unwrap()
            .wait()
            .unwrap();
    }
    settle(&e, T);
    settle(&e, shard.0);
    assert!(
        sprig_engine::txn::has_prepare_records(e.store().as_ref(), own.0).unwrap(),
        "the participant was finished before the pass"
    );
    svc.archive_pass(true).unwrap();
    // The tenant's unit's leader moves away: its finishing entry isn't
    // archived here.
    own_led.store(false, Ordering::SeqCst);
    e.resolve_cross_unit();
    assert_eq!(bank(&e, T), [90, 100, 100, 100, 105, 105, 100, 100]);
    commit(&e, &[(shard_key(T, 3, 60), Some("later".into()))]);
    settle(&e, shard.0);
    svc.archive_pass(true).unwrap();
    for (into, at) in [(9, Some(moment)), (10, None)] {
        let rep = svc.restore(T, at, into, false).unwrap();
        if at.is_some() {
            assert_eq!(rep.reached, reached, "{rep:?}");
        }
        let b = bank(&e, into);
        assert_eq!(
            b.iter().sum::<i64>(),
            800,
            "tenant {into}: a commit across units came back half: {b:?}; {rep:?}"
        );
        // The commit on every unit (it is before the moment and the cut).
        assert_eq!(
            b,
            [90, 100, 100, 100, 105, 105, 100, 100],
            "tenant {into}: {rep:?}"
        );
        assert!(
            !sprig_engine::txn::has_prepare_records(e.store().as_ref(), into).unwrap(),
            "tenant {into}: a prepare record was restored"
        );
    }
}

#[test]
fn a_commit_whose_participant_archived_only_its_prepare_restores_whole_unreached() {
    a_commit_whose_participant_archived_only_its_prepare_restores_whole(false);
}

#[test]
fn a_commit_whose_participant_archived_only_its_prepare_restores_whole_reached() {
    a_commit_whose_participant_archived_only_its_prepare_restores_whole(true);
}

/// Whether unit `u` of `e` holds a transaction record (`tr:`) of a commit
/// across units.
fn holds_records(e: &sprig_engine::Engine, u: u64) -> bool {
    use sprig_engine::store::IterOpts;
    let r = sprig_engine::keys::KeyRange::prefix(&sprig_engine::keys::unit_meta_key(u, b"tr:"));
    let mut it = e.store().iter(sprig_engine::Cf::Data, IterOpts::range(&r));
    it.seek(&r.start);
    it.valid()
}

/// A key of object `UNVERSIONED_OBJECT_MIN` (plain, unversioned writes) of
/// `tenant` under shard `shard`.
fn plain_key(tenant: u64, shard: u32) -> Vec<u8> {
    let mut k = KeyPrefix {
        tenant,
        shard,
        object: sprig_engine::keys::UNVERSIONED_OBJECT_MIN,
        kind: kind::PRIMARY,
        index: 0,
    }
    .to_vec();
    k.extend_from_slice(&1u32.to_be_bytes());
    k
}

/// SE2295: a commit point whose anchor share wrote no versioned key (under
/// S2 with spread shard leaders the tenant's unit anchors with an empty
/// share when every written unit is led elsewhere; here a commit of plain
/// writes alone) is placed at its record's commit timestamp. It commits
/// after the moment. Each unit's log then holds an entry with an older
/// timestamp, at or before the moment (its timestamp was taken before the
/// commit, its entry proposed after). The old replay gave the commit point
/// and the participant's prepare record timestamp 0 and applied both with
/// that later entry, and the finish refused the restore with 39999 ("unit
/// …'s commit across units at … is past the moment …", spreadfix1's
/// failure under spread). Now the commit is absent from both units, and no
/// prepare record or transaction record is restored.
#[test]
#[allow(clippy::many_single_char_names)]
fn a_commit_point_without_versioned_writes_after_the_moment_is_left_out_on_every_unit() {
    use sprig_engine::txn::{CrossFault, CrossStage, TxnOptions};
    use std::sync::atomic::{AtomicBool, Ordering};
    let d = Dir::new("units-zero-anchor");
    let e = open_engine(&d.0.join("engine"), StoreKind::Rocks);
    let own = UnitId(T);
    let shard = sprig_engine::shards::shard_unit(T, 3).unwrap();
    let shard_led = Arc::new(AtomicBool::new(true));
    let mut cfg = backup_cfg(&d);
    let led = Arc::clone(&shard_led);
    cfg.leads = Some(Arc::new(move |u| u != shard || led.load(Ordering::SeqCst)));
    for i in 0..4u32 {
        commit(&e, &[(key(T, i), Some("100".into()))]);
        commit(&e, &[(shard_key(T, 3, i), Some("100".into()))]);
    }
    settle(&e, T);
    settle(&e, shard.0);
    let svc = BackupService::open(e.clone(), cfg, Arc::new(TestKeys)).unwrap();
    svc.backup_now(T).unwrap();
    std::thread::sleep(std::time::Duration::from_millis(5));
    let moment = sprig_backup::now_ms();
    std::thread::sleep(std::time::Duration::from_millis(5));
    // The participant's (the shard unit's) resolution is lost, so its
    // prepare record stays in its log's archived part.
    e.txn_shared()
        .set_cross_unit_faults(Some(Arc::new(move |s| match s {
            CrossStage::Resolve(u) if u == shard.0 => CrossFault::Drop,
            _ => CrossFault::Go,
        })));
    let mut t = e.begin(TxnOptions::default()).unwrap();
    t.add_plain_put(sprig_engine::Cf::Data, plain_key(T, 0), b"own".to_vec())
        .unwrap();
    t.add_plain_put(sprig_engine::Cf::Data, plain_key(T, 3), b"shard".to_vec())
        .unwrap();
    let c = t.commit().unwrap();
    let _ = c.wait();
    e.txn_shared().set_cross_unit_faults(None);
    settle(&e, T);
    settle(&e, shard.0);
    assert!(
        sprig_engine::txn::has_prepare_records(e.store().as_ref(), shard.0).unwrap(),
        "the shard unit is the participant, its prepare record left"
    );
    // An entry at the moment in each unit, after the commit's entries.
    for (u, k) in [(own, key(T, 40)), (shard, shard_key(T, 3, 40))] {
        let mut v = Vec::new();
        sprig_engine::txn::mvcc::encode_value_into(&mut v, Some(b"older"));
        let mut p = sprig_engine::log::Payload::new();
        let at = sprig_engine::Ts(restore_ts(moment));
        p.put(
            sprig_engine::Cf::Data,
            &sprig_engine::keys::versioned(&k, at),
            &v,
        );
        e.consensus()
            .propose(u, p.into_bytes(), sprig_engine::Durability::Local)
            .unwrap()
            .wait()
            .unwrap();
    }
    settle(&e, T);
    settle(&e, shard.0);
    svc.archive_pass(true).unwrap();
    // The shard's finishing entry comes after its last pass here.
    shard_led.store(false, Ordering::SeqCst);
    e.resolve_cross_unit();
    let rep = svc.restore(T, Some(moment), 9, false).unwrap();
    let plain = |t: u64, s: u32| {
        e.store()
            .get(
                sprig_engine::Cf::Data,
                &plain_key(t, s),
                sprig_engine::store::ReadTier::All,
            )
            .unwrap()
            .expect_ready()
            .unwrap()
    };
    assert_eq!(
        (plain(9, 0), plain(9, 3)),
        (None, None),
        "the commit after the moment came back on some unit: {rep:?}"
    );
    assert_eq!(bank(&e, 9), [100; 8], "{rep:?}");
    let restored = [9, sprig_engine::shards::shard_unit(9, 3).unwrap().0];
    for u in restored {
        assert!(
            !sprig_engine::txn::has_prepare_records(e.store().as_ref(), u).unwrap(),
            "unit {u}: a prepare record was restored: {rep:?}"
        );
        assert!(
            !holds_records(&e, u),
            "unit {u}: a transaction record was restored: {rep:?}"
        );
    }
}

/// A moment after a split's cutover, with rows changed through the split's
/// map since (in its targets), restores the split and those rows
/// (SE2296). The cutover is its source's last entry and writes no versioned
/// key: the old replay held it for a later versioned entry of the tenant's
/// unit, found none (the span is retired: its writes go to the targets) and
/// dropped it, so the restored table read its source's span as of the
/// cutover while the targets replayed to the moment (whole only while
/// nothing else of the table moved; under spread leaders a merge of two
/// targets cut over too, and the bank came back torn). `abort_first`: a
/// commit across units with the tenant's unit as a participant is aborted
/// before the split (SE2297); its finishing entry only deletes the prepare
/// record, and a replay that skipped it left the record in the restored
/// source, where the cutover then waited and did nothing.
fn a_moment_after_a_split_restores_it(abort_first: bool) {
    use sprig_engine::shards::{Phase, shard_unit};
    use sprig_engine::txn::{CrossFault, CrossStage, TxnOptions};
    let d = Dir::new(if abort_first {
        "units-cut-abort"
    } else {
        "units-cut-moment"
    });
    let e = open_engine(&d.0.join("engine"), StoreKind::Rocks);
    for i in 0..50u32 {
        commit(&e, &[(key(T, i), Some(format!("v{i}")))]);
    }
    settle(&e, T);
    let svc = BackupService::open(e.clone(), backup_cfg(&d), Arc::new(TestKeys)).unwrap();
    svc.backup_now(T).unwrap();
    if abort_first {
        // Two writes in shard unit 5 (it anchors), one in the tenant's unit
        // (a participant); the coordinator is lost once both prepared, and
        // a resolver aborts it.
        let shared = e.txn_shared();
        shared.set_cross_unit_wait(true);
        shared.set_cross_unit_faults(Some(Arc::new(|s| match s {
            CrossStage::Prepared => CrossFault::CoordinatorLost,
            _ => CrossFault::Go,
        })));
        let mut t = e.begin(TxnOptions::default()).unwrap();
        t.put(key(T, 100), b"lost".to_vec()).unwrap();
        t.put(shard_key(T, 5, 0), b"lost".to_vec()).unwrap();
        t.put(shard_key(T, 5, 1), b"lost".to_vec()).unwrap();
        assert!(t.commit().is_err(), "the lost coordinator committed");
        shared.set_cross_unit_faults(None);
        settle(&e, T);
        assert!(
            sprig_engine::txn::has_prepare_records(e.store().as_ref(), T).unwrap(),
            "the tenant's unit isn't a participant"
        );
        shared.set_cross_unit_stale_ms(0);
        let until = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while sprig_engine::txn::has_prepare_records(e.store().as_ref(), T).unwrap() {
            assert!(std::time::Instant::now() < until, "never aborted");
            e.resolve_cross_unit();
            settle(&e, T);
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
        shared.set_cross_unit_wait(false);
        assert_eq!(common::get(&e, &key(T, 100)), None);
    }
    split_and_cut(&e);
    assert_eq!(
        e.split_state(UnitId(T)).map(|s| s.phase),
        Some(Phase::Retired)
    );
    let targets = [shard_unit(T, 2).unwrap(), shard_unit(T, 3).unwrap()];
    // Rows changed after the cutover (through the map: in the targets).
    for i in 0..10u32 {
        commit(&e, &[(key(T, i), Some(format!("w{i}")))]);
    }
    for t in targets {
        settle(&e, t.0);
    }
    std::thread::sleep(std::time::Duration::from_millis(5));
    let moment = sprig_backup::now_ms();
    std::thread::sleep(std::time::Duration::from_millis(5));
    for i in 10..20u32 {
        commit(&e, &[(key(T, i), Some(format!("x{i}")))]);
    }
    for t in targets {
        settle(&e, t.0);
    }
    svc.archive_pass(true).unwrap();
    let rep = svc.restore(T, Some(moment), 9, false).unwrap();
    assert_eq!(
        e.split_state(UnitId(9)).map(|s| s.phase),
        Some(Phase::Retired),
        "the split didn't come back: {rep:?}"
    );
    for i in 0..50u32 {
        let want = if i < 10 {
            format!("w{i}")
        } else {
            format!("v{i}")
        };
        assert_eq!(
            common::get(&e, &key(9, i)).as_deref(),
            Some(want.as_bytes()),
            "row {i}: {rep:?}"
        );
    }
    assert_eq!(common::get(&e, &key(9, 100)), None, "{rep:?}");
    assert!(
        !sprig_engine::txn::has_prepare_records(e.store().as_ref(), 9).unwrap(),
        "a prepare record was restored: {rep:?}"
    );
}

#[test]
fn a_moment_after_a_split_restores_the_split_and_the_rows_since() {
    a_moment_after_a_split_restores_it(false);
}

#[test]
fn a_moment_after_a_split_past_an_aborted_commit_across_units_restores_the_split() {
    a_moment_after_a_split_restores_it(true);
}

/// Merges shards 2 and 3 of tenant `T` (job 2) into shard 6: each source
/// builds, copies its entries and cuts over; the target is born when both
/// did.
fn merge_and_cut(e: &sprig_engine::Engine) {
    use sprig_engine::Durability;
    use sprig_engine::shards::{SplitCmd, SplitSpec, Target, shard_unit};
    let wait = |t: &sprig_engine::log::Ticket| {
        t.wait().unwrap();
        while e.consensus().applied_index(t.unit()) < t.index() {
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    };
    let spec = SplitSpec {
        job: 2,
        tenant: T,
        sources: vec![2, 3],
        objects: vec![],
        targets: vec![Target { lo: 0, shard: 6 }],
        dist: Vec::new(),
    };
    let sources = [shard_unit(T, 2).unwrap(), shard_unit(T, 3).unwrap()];
    for u in sources {
        wait(
            &e.propose_split(u, &SplitCmd::Build(spec.clone()), Durability::Local)
                .unwrap(),
        );
        let mut after = Vec::new();
        while let Some((from, to)) = e.next_split_chunk(u, &after, 2_000).unwrap() {
            let cmd = SplitCmd::Chunk {
                job: 2,
                from,
                to: to.clone(),
            };
            wait(&e.propose_split(u, &cmd, Durability::Local).unwrap());
            after = to;
        }
    }
    for u in sources {
        wait(
            &e.propose_cutover(u, 2, vec![1], 0, Durability::Local)
                .unwrap(),
        );
    }
}

/// Restores to a moment between a split and a merge of two of its targets,
/// and to a moment after the merge, with rows changed after each (SE2296):
/// each comes back at its moment, through the jobs cut over by then. A
/// merge's cutovers are its sources' last entries, as a split's is: the
/// old replay dropped them, and under spread leaders (where a commit point
/// without versioned writes in the tenant's unit brought the split's
/// cutover back) the merged range came back as of the merge while the
/// split's other target went on to the moment (the live bank's torn
/// restores, sums 63,366 to 64,628).
#[test]
fn moments_after_a_split_and_after_a_merge_of_its_targets_restore_each_job() {
    use sprig_engine::shards::{Phase, shard_unit};
    let d = Dir::new("units-merge-moment");
    let e = open_engine(&d.0.join("engine"), StoreKind::Rocks);
    for i in 0..50u32 {
        commit(&e, &[(key(T, i), Some(format!("v{i}")))]);
    }
    settle(&e, T);
    let svc = BackupService::open(e.clone(), backup_cfg(&d), Arc::new(TestKeys)).unwrap();
    svc.backup_now(T).unwrap();
    let settle_all = |e: &sprig_engine::Engine| {
        for s in [2, 3, 6] {
            if let Some(u) = shard_unit(T, s) {
                settle(e, u.0);
            }
        }
    };
    let tick = || {
        std::thread::sleep(std::time::Duration::from_millis(5));
        let m = sprig_backup::now_ms();
        std::thread::sleep(std::time::Duration::from_millis(5));
        m
    };
    split_and_cut(&e);
    for i in 0..10u32 {
        commit(&e, &[(key(T, i), Some(format!("u{i}")))]);
    }
    settle_all(&e);
    let between = tick();
    merge_and_cut(&e);
    for i in 0..5u32 {
        commit(&e, &[(key(T, i), Some(format!("w{i}")))]);
    }
    settle_all(&e);
    let after = tick();
    for i in 20..30u32 {
        commit(&e, &[(key(T, i), Some(format!("x{i}")))]);
    }
    settle_all(&e);
    let six = shard_unit(T, 6).unwrap();
    assert!(e.units().iter().any(|(u, _)| *u == six), "no merged unit");
    svc.archive_pass(true).unwrap();
    for (into, at, merged) in [(9, between, false), (10, after, true)] {
        let rep = svc.restore(T, Some(at), into, false).unwrap();
        let phase = |s: u32| {
            e.split_state(shard_unit(into, s).unwrap())
                .map(|st| st.phase)
        };
        assert_eq!(
            e.split_state(UnitId(into)).map(|s| s.phase),
            Some(Phase::Retired),
            "tenant {into}: the split didn't come back: {rep:?}"
        );
        // Before the merge the shards are no job's source.
        let want_merge = merged.then_some(Phase::Retired);
        for s in [2, 3] {
            assert_eq!(phase(s), want_merge, "tenant {into}, shard {s}: {rep:?}");
        }
        for i in 0..50u32 {
            let want = match i {
                0..5 if merged => format!("w{i}"),
                0..10 => format!("u{i}"),
                _ => format!("v{i}"),
            };
            assert_eq!(
                common::get(&e, &key(into, i)).as_deref(),
                Some(want.as_bytes()),
                "tenant {into}, row {i}: {rep:?}"
            );
        }
    }
}

/// Whether rebuilt or restored unit `u` holds a record under bookkeeping
/// field `field` (`tp:`, `tr:`, `xa:`, `xs:`).
fn holds_field(e: &sprig_engine::Engine, u: u64, field: &[u8]) -> bool {
    use sprig_engine::store::IterOpts;
    let r = sprig_engine::keys::KeyRange::prefix(&sprig_engine::keys::unit_meta_key(u, field));
    let mut it = e.store().iter(sprig_engine::Cf::Data, IterOpts::range(&r));
    it.seek(&r.start);
    it.valid()
}

/// Moments around a merge whose two sources an XA branch spanned (SE2430).
/// The branch's `XA PREPARE` writes its records through a commit across
/// units (SE2331): its share in the other source has no versioned write,
/// so its finishing entry (the share record's put and the prepare record's
/// delete) carries no timestamp, and the replay left it to the finish.
/// - A moment after the merge (the branch committed before the merge, as
///   a cutover waits for a prepared branch holding rows of its span,
///   SE2195): the prepare record was still in the replayed source when the
///   merge's cutover applied there, and the cutover waited, as live it
///   waits while a prepare record is there, for a re-proposal no replay
///   makes. The restored merge never cut over, its target was never born,
///   and the sources kept their rows as of the merge (the live XA bank's
///   wrong moments, about 28 of 64 accounts off). It must come back merged
///   with the branch committed.
/// - A moment while the branch is prepared (its `XA COMMIT` comes after):
///   the branch comes back rolled back (SE2354), and no XA record is left.
///   The finish applied the prepare's share (its anchor committed at or
///   below the moment) after it had listed the XA records to delete, so
///   the share record it put stayed in the restored tenant.
#[test]
fn moments_around_a_merge_past_an_xa_branch_across_its_sources_restore_the_branch_and_the_merge() {
    use sprig_engine::shards::shard_unit;
    use sprig_engine::txn::{CommitPath, Txn, TxnOptions};
    let d = Dir::new("units-merge-xa");
    let e = open_engine(&d.0.join("engine"), StoreKind::Rocks);
    for i in 0..50u32 {
        commit(&e, &[(key(T, i), Some(format!("v{i}")))]);
    }
    settle(&e, T);
    let svc = BackupService::open(e.clone(), backup_cfg(&d), Arc::new(TestKeys)).unwrap();
    svc.backup_now(T).unwrap();
    let settle_all = |e: &sprig_engine::Engine| {
        for u in merge_xa_units(T) {
            settle(e, u);
        }
    };
    split_and_cut(&e);
    settle_all(&e);
    let path: Arc<dyn CommitPath> = Arc::new(e.clone());
    // A row the split moved to shard `s` (its stored key names the shard).
    let in_shard = |s: u32| {
        (5..20u32)
            .find(|i| {
                common::get(&e, &shard_key(T, s, *i)).as_deref() == Some(format!("v{i}").as_bytes())
            })
            .unwrap()
    };
    let (row2, row3) = (in_shard(2), in_shard(3));
    // An XA branch across the merge's two sources.
    let mut branch = e.begin(TxnOptions::mariadb()).unwrap();
    branch
        .put(key(T, row2), bytes::Bytes::from_static(b"xa"))
        .unwrap();
    branch
        .put(key(T, row3), bytes::Bytes::from_static(b"xa"))
        .unwrap();
    branch.xa_prepare(b"m1").unwrap().wait().unwrap();
    drop(branch);
    settle_all(&e);
    let open = tick();
    Txn::xa_commit(&path, b"m1").unwrap().wait().unwrap();
    let until = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while [2, 3].into_iter().any(|s| {
        let u = shard_unit(T, s).unwrap().0;
        [&b"tp:"[..], b"xa:", b"xs:"]
            .into_iter()
            .any(|f| holds_field(&e, u, f))
    }) {
        assert!(
            std::time::Instant::now() < until,
            "the XA branch never finished"
        );
        settle_all(&e);
        std::thread::sleep(std::time::Duration::from_millis(2));
    }
    merge_and_cut(&e);
    for i in 0..5u32 {
        commit(&e, &[(key(T, i), Some(format!("w{i}")))]);
    }
    settle_all(&e);
    let after = tick();
    for i in 20..30u32 {
        commit(&e, &[(key(T, i), Some(format!("x{i}")))]);
    }
    settle_all(&e);
    svc.archive_pass(true).unwrap();
    for (into, at, merged) in [(10, after, true), (9, open, false)] {
        let rep = svc.restore(T, Some(at), into, false).unwrap();
        merge_xa_restored(&e, &rep, into, merged, [row2, row3]);
    }
}

/// Tenant `t`'s unit and its shard units 2, 3 and 6.
fn merge_xa_units(t: u64) -> Vec<u64> {
    std::iter::once(t)
        .chain(
            [2, 3, 6]
                .into_iter()
                .filter_map(|s| sprig_engine::shards::shard_unit(t, s))
                .map(|u| u.0),
        )
        .collect()
}

/// Checks restored tenant `into` of the merge-past-an-XA-branch test
/// (SE2430): the merge came back at its moment (`merged`), every row is
/// as at the moment (the branch's rows `xa_rows` committed once merged,
/// rolled back before), and no commit across units or XA branch is under
/// way.
fn merge_xa_restored(
    e: &sprig_engine::Engine,
    rep: &sprig_backup::RestoreReport,
    into: u64,
    merged: bool,
    xa_rows: [u32; 2],
) {
    use sprig_engine::shards::{Phase, shard_unit};
    let want_merge = merged.then_some(Phase::Retired);
    for s in [2, 3] {
        assert_eq!(
            e.split_state(shard_unit(into, s).unwrap())
                .map(|st| st.phase),
            want_merge,
            "tenant {into}, shard {s}: the merge came back wrong: {rep:?}"
        );
    }
    // (A unit archived after the backup is restored at a moment before
    // its birth too, empty: only its birth is checked.)
    let six = shard_unit(into, 6).unwrap();
    assert!(
        !merged || e.units().iter().any(|(u, _)| *u == six),
        "tenant {into}: the merge's target wasn't born: {rep:?}"
    );
    for i in 0..50u32 {
        let want = match i {
            0..5 if merged => format!("w{i}"),
            _ if merged && xa_rows.contains(&i) => "xa".to_string(),
            _ => format!("v{i}"),
        };
        assert_eq!(
            common::get(e, &key(into, i)).as_deref(),
            Some(want.as_bytes()),
            "tenant {into}, row {i}: {rep:?}"
        );
    }
    // The restored tenant starts with no commit across units or XA
    // branch under way.
    for u in merge_xa_units(into) {
        for field in [&b"tp:"[..], b"tr:", b"xa:", b"xs:"] {
            assert!(
                !holds_field(e, u, field),
                "tenant {into}, unit {u} holds a {} record: {rep:?}",
                String::from_utf8_lossy(field)
            );
        }
    }
}

/// An entry of object 3's secondary index 1 of `tenant` (a logical key: a
/// split's map places it on a shard).
fn index_key(tenant: u64, id: u32) -> Vec<u8> {
    let mut k = KeyPrefix {
        tenant,
        shard: 0,
        object: 3,
        kind: kind::SECONDARY,
        index: 1,
    }
    .to_vec();
    k.extend_from_slice(&id.to_be_bytes());
    k
}

/// A row of object 4 of `tenant`, which no split moves (it stays in the
/// tenant's unit, as the catalog's records do).
fn home_key(tenant: u64, id: u32) -> Vec<u8> {
    let mut k = KeyPrefix {
        tenant,
        shard: 0,
        object: 4,
        kind: kind::PRIMARY,
        index: 0,
    }
    .to_vec();
    k.extend_from_slice(&id.to_be_bytes());
    k
}

/// An online schema change's backfill of index entries `ids` at snapshot
/// `at` (job 7), each written as a version at `at` through an `Ingest` in
/// the unit it lands in, as `backfill_peer` writes an index build's
/// entries or a copying ALTER's next generation.
fn backfill(e: &sprig_engine::Engine, at: u64, ids: std::ops::Range<u32>) {
    let entries = ids
        .map(|i| (index_key(T, i), format!("i{i}").into_bytes()))
        .collect();
    e.ingest_logical(T, 7, at, entries).unwrap();
}

/// A short pause either side of the moment taken.
fn tick() -> u64 {
    std::thread::sleep(std::time::Duration::from_millis(5));
    let m = sprig_backup::now_ms();
    std::thread::sleep(std::time::Duration::from_millis(5));
    m
}

/// Waits for every unit of tenant `T` (its own, shards 2 and 3).
fn settle_split(e: &sprig_engine::Engine) {
    settle(e, T);
    for s in [2, 3] {
        settle(e, sprig_engine::shards::shard_unit(T, s).unwrap().0);
    }
}

/// A moment after an online index build on a split table published its
/// index (SE2350): the build's entries are `Ingest` split commands in the
/// shard units, versions at the backfill's snapshot, with no versioned
/// write of their own in the log. The old replay held them for a later
/// versioned entry at or below the moment and dropped them at the first
/// one above it or at the archive's end, so the restored index lacked
/// every entry of a shard that took no write between its backfill and the
/// moment (an index read then misses rows; a copying ALTER's next
/// generation, written the same way, lost the rows themselves).
#[test]
fn a_moment_after_an_online_backfill_of_a_split_table_restores_its_entries() {
    let d = Dir::new("units-ingest-after");
    let e = open_engine(&d.0.join("engine"), StoreKind::Rocks);
    for i in 0..50u32 {
        commit(&e, &[(key(T, i), Some(format!("v{i}")))]);
    }
    settle(&e, T);
    let svc = BackupService::open(e.clone(), backup_cfg(&d), Arc::new(TestKeys)).unwrap();
    svc.backup_now(T).unwrap();
    split_and_cut(&e);
    let at = e.txn_shared().visible_ts().0;
    backfill(&e, at, 0..20);
    // The index goes public: a versioned write in the tenant's unit.
    commit(&e, &[(home_key(T, 1), Some("public".into()))]);
    settle_split(&e);
    let moment = tick();
    // Rows changed after the moment, in the shard units.
    for i in 0..10u32 {
        commit(&e, &[(key(T, i), Some(format!("z{i}")))]);
    }
    settle_split(&e);
    svc.archive_pass(true).unwrap();
    let rep = svc.restore(T, Some(moment), 9, false).unwrap();
    assert_eq!(
        common::get(&e, &home_key(9, 1)).as_deref(),
        Some(&b"public"[..]),
        "{rep:?}"
    );
    let missing: Vec<u32> = (0..20u32)
        .filter(|i| {
            common::get(&e, &index_key(9, *i)).as_deref() != Some(format!("i{i}").as_bytes())
        })
        .collect();
    assert!(
        missing.is_empty(),
        "index entries missing: {missing:?}: {rep:?}"
    );
    for i in 0..50u32 {
        assert_eq!(
            common::get(&e, &key(9, i)).as_deref(),
            Some(format!("v{i}").as_bytes()),
            "row {i}: {rep:?}"
        );
    }
}

/// A moment during an online backfill of a split table (SE2350): a
/// shard's backfill reads at one pinned snapshot for its whole run, so its
/// `Ingest`s keep coming at that snapshot after the moment, behind the
/// clients' commits above it. Every `Ingest` at a snapshot at or below the
/// moment comes back (the entries are the index as of that snapshot, under
/// every newer version of their keys, and the job's record decides what a
/// resumed build does with them), wherever it sits in the log; one at a
/// snapshot above the moment doesn't. The old replay dropped all three.
#[test]
fn a_moment_during_an_online_backfill_of_a_split_table_restores_the_entries_at_or_below_it() {
    let d = Dir::new("units-ingest-during");
    let e = open_engine(&d.0.join("engine"), StoreKind::Rocks);
    for i in 0..50u32 {
        commit(&e, &[(key(T, i), Some(format!("v{i}")))]);
    }
    settle(&e, T);
    let svc = BackupService::open(e.clone(), backup_cfg(&d), Arc::new(TestKeys)).unwrap();
    svc.backup_now(T).unwrap();
    split_and_cut(&e);
    let at = e.txn_shared().visible_ts().0;
    backfill(&e, at, 0..10);
    settle_split(&e);
    let moment = tick();
    for i in 0..10u32 {
        commit(&e, &[(key(T, i), Some(format!("z{i}")))]);
    }
    // The same pinned snapshot, after the moment.
    backfill(&e, at, 10..20);
    // A snapshot after the moment.
    let later = e.txn_shared().visible_ts().0;
    assert!(later > sprig_backup::restore::ts_of_ms(moment));
    backfill(&e, later, 20..30);
    settle_split(&e);
    svc.archive_pass(true).unwrap();
    let rep = svc.restore(T, Some(moment), 9, false).unwrap();
    let held =
        |i: u32| common::get(&e, &index_key(9, i)).as_deref() == Some(format!("i{i}").as_bytes());
    let missing: Vec<u32> = (0..20u32).filter(|i| !held(*i)).collect();
    assert!(
        missing.is_empty(),
        "entries at the snapshot missing: {missing:?}: {rep:?}"
    );
    let extra: Vec<u32> = (20..30u32)
        .filter(|i| common::get(&e, &index_key(9, *i)).is_some())
        .collect();
    assert!(
        extra.is_empty(),
        "entries after the moment restored: {extra:?}: {rep:?}"
    );
    for i in 0..50u32 {
        assert_eq!(
            common::get(&e, &key(9, i)).as_deref(),
            Some(format!("v{i}").as_bytes()),
            "row {i}: {rep:?}"
        );
    }
}

/// Tests that read `unplaced_left_out`, a process-wide counter, run one at
/// a time.
static UNPLACED: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn unplaced_alone() -> std::sync::MutexGuard<'static, ()> {
    UNPLACED
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

/// Proposes `payload` to tenant `T`'s unit and waits until it applies.
fn propose_raw(e: &sprig_engine::Engine, payload: Vec<u8>) -> u64 {
    let t = e
        .consensus()
        .propose(UnitId(T), payload, sprig_engine::Durability::Local)
        .unwrap();
    t.wait().unwrap();
    while e.consensus().applied_index(t.unit()) < t.index() {
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
    t.index()
}

/// A note this test binary gives a time: `TN` and the time in ms.
fn timed_note(ms: u64) -> Vec<u8> {
    let mut p = sprig_engine::log::Payload::new();
    p.note(&[b"TN".as_slice(), &ms.to_be_bytes()].concat());
    p.into_bytes()
}

fn timed_note_ms(n: &[u8]) -> Option<u64> {
    n.strip_prefix(b"TN")
        .and_then(|r| <[u8; 8]>::try_from(r).ok())
        .map(u64::from_be_bytes)
}

/// Entries made only of notes whose owner gives them a time (the stream
/// log's appends: a partition group's log holds nothing else) are placed
/// at that time in a moment replay (SE2351). The old replay held them for
/// a later versioned entry at or below the moment, so a partition group,
/// which never has one, came back as of its backup at every moment, and a
/// tenant's own unit lost the appends after its last commit at or below
/// the moment.
#[test]
fn entries_of_notes_are_placed_at_their_time_in_a_moment_replay() {
    let _alone = unplaced_alone();
    sprig_engine::log::payload::set_note_time(timed_note_ms);
    let d = Dir::new("units-notes-moment");
    let e = open_engine(&d.0.join("engine"), StoreKind::Rocks);
    for i in 0..10u32 {
        commit(&e, &[(key(T, i), Some(format!("v{i}")))]);
    }
    settle(&e, T);
    let svc = BackupService::open(e.clone(), backup_cfg(&d), Arc::new(TestKeys)).unwrap();
    svc.backup_now(T).unwrap();
    commit(&e, &[(key(T, 0), Some("w0".into()))]);
    let mut last = 0;
    for _ in 0..3 {
        last = propose_raw(&e, timed_note(sprig_backup::now_ms()));
    }
    let moment = tick();
    let after = propose_raw(&e, timed_note(sprig_backup::now_ms()));
    commit(&e, &[(key(T, 1), Some("w1".into()))]);
    settle(&e, T);
    svc.archive_pass(true).unwrap();
    let before = sprig_backup::restore::unplaced_left_out();
    let rep = svc.restore(T, Some(moment), 9, false).unwrap();
    assert_eq!(
        rep.index, last,
        "the notes at or before the moment: {rep:?} (next {after})"
    );
    assert!(rep.reached, "{rep:?}");
    assert_eq!(common::get(&e, &key(9, 0)).as_deref(), Some(&b"w0"[..]));
    assert_eq!(common::get(&e, &key(9, 1)).as_deref(), Some(&b"v1"[..]));
    assert_eq!(sprig_backup::restore::unplaced_left_out(), before);
}

/// A split's start, copy steps and abort have no timestamp: held, and
/// applied in log order with the next entry placed at or below the moment
/// (SE2350). Here that is a backfill after the abort: the job's steps come
/// back before it, so the restored source isn't building when it applies
/// (a backfill meeting a building split is skipped). The old replay
/// dropped the backfill and the steps.
#[test]
fn a_backfill_after_an_aborted_split_restores_at_a_moment_after_it() {
    use sprig_engine::Durability;
    use sprig_engine::shards::{SplitCmd, SplitSpec, Target};
    let d = Dir::new("units-abort-ingest");
    let e = open_engine(&d.0.join("engine"), StoreKind::Rocks);
    for i in 0..50u32 {
        commit(&e, &[(key(T, i), Some(format!("v{i}")))]);
    }
    settle(&e, T);
    let svc = BackupService::open(e.clone(), backup_cfg(&d), Arc::new(TestKeys)).unwrap();
    svc.backup_now(T).unwrap();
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
    if let Some((from, to)) = e.next_split_chunk(tu, &[], 2_000).unwrap() {
        wait(
            &e.propose_split(tu, &SplitCmd::Chunk { job: 1, from, to }, Durability::Local)
                .unwrap(),
        );
    }
    wait(
        &e.propose_split(tu, &SplitCmd::Abort { job: 1 }, Durability::Local)
            .unwrap(),
    );
    assert!(
        e.split_state(tu)
            .is_none_or(|s| s.phase != sprig_engine::shards::Phase::Building)
    );
    let at = e.txn_shared().visible_ts().0;
    backfill(&e, at, 0..20);
    settle(&e, T);
    let moment = tick();
    commit(&e, &[(key(T, 0), Some("z0".into()))]);
    settle(&e, T);
    svc.archive_pass(true).unwrap();
    let rep = svc.restore(T, Some(moment), 9, false).unwrap();
    assert!(
        e.split_state(UnitId(9))
            .is_none_or(|s| s.phase != sprig_engine::shards::Phase::Building),
        "the restored source is still building: {rep:?}"
    );
    let missing: Vec<u32> = (0..20u32)
        .filter(|i| {
            common::get(&e, &index_key(9, *i)).as_deref() != Some(format!("i{i}").as_bytes())
        })
        .collect();
    assert!(
        missing.is_empty(),
        "index entries missing: {missing:?}: {rep:?}"
    );
    assert_eq!(common::get(&e, &key(9, 0)).as_deref(), Some(&b"v0"[..]));
}

/// The audit of a moment replay (SE2352): entries without a timestamp it
/// leaves out are counted by kind; entries of notes without a time, and
/// one of no kind it knows (here a bookkeeping field no replay rule names),
/// are counted in `unplaced_left_out`, and the unknown one, in a debug
/// build, stops the restore, so a new kind of log entry can't be dropped
/// unseen.
#[test]
fn a_moment_replay_audits_the_entries_it_leaves_out() {
    use sprig_engine::store::Cf;
    let _alone = unplaced_alone();
    let d = Dir::new("units-left-out");
    let e = open_engine(&d.0.join("engine"), StoreKind::Rocks);
    for i in 0..10u32 {
        commit(&e, &[(key(T, i), Some(format!("v{i}")))]);
    }
    settle(&e, T);
    let svc = BackupService::open(e.clone(), backup_cfg(&d), Arc::new(TestKeys)).unwrap();
    svc.backup_now(T).unwrap();
    // Kinds the replay knows, left out at the moment after them (nothing
    // timed follows): a closed timestamp, a queue message and an
    // observation note, none counted as unplaced.
    let meta = |f: &[u8]| sprig_engine::keys::unit_meta_key(T, f);
    let mut p = sprig_engine::log::Payload::new();
    p.put(Cf::Data, &meta(b"closed_ts"), &1u64.to_be_bytes());
    propose_raw(&e, p.into_bytes());
    let mut p = sprig_engine::log::Payload::new();
    p.put(Cf::Data, &plain_key(T, 0), b"message");
    propose_raw(&e, p.into_bytes());
    // An event note alone (a Redis keyspace event): left out by design.
    let mut p = sprig_engine::log::Payload::new();
    p.note(&sprig_engine::observe::event::encode(b"k", b"expired"));
    propose_raw(&e, p.into_bytes());
    let moment = tick();
    svc.archive_pass(true).unwrap();
    let before = sprig_backup::restore::unplaced_left_out();
    svc.restore(T, Some(moment), 9, false).unwrap();
    assert_eq!(sprig_backup::restore::unplaced_left_out(), before);
    // Notes whose owner gives them no time: counted, not a stop.
    let mut p = sprig_engine::log::Payload::new();
    p.note(b"not a timed note");
    propose_raw(&e, p.into_bytes());
    let moment = tick();
    svc.archive_pass(true).unwrap();
    svc.restore(T, Some(moment), 11, false).unwrap();
    assert_eq!(sprig_backup::restore::unplaced_left_out(), before + 1);
    let before = before + 1;
    // A kind it doesn't know.
    let mut p = sprig_engine::log::Payload::new();
    p.put(Cf::Data, &meta(b"no-such-field"), b"x");
    propose_raw(&e, p.into_bytes());
    let moment = tick();
    svc.archive_pass(true).unwrap();
    let got = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        svc.restore(T, Some(moment), 10, false)
    }));
    if cfg!(debug_assertions) {
        assert!(got.is_err(), "a debug build didn't stop: {got:?}");
    } else {
        assert!(got.unwrap().is_ok());
    }
    // Each restore replays the archive from the backup: the timeless note
    // is left out again, with the unknown entry.
    assert_eq!(sprig_backup::restore::unplaced_left_out(), before + 2);
}

/// Whether rebuilt or restored unit `u` holds an XA prepare record.
fn holds_xa(e: &sprig_engine::Engine, u: u64) -> bool {
    use sprig_engine::store::{Cf, IterOpts};
    let r = sprig_engine::keys::KeyRange::prefix(&sprig_engine::keys::unit_meta_key(u, b"xa:"));
    let store = e.store();
    let mut it = store.iter(Cf::Data, IterOpts::range(&r));
    it.seek(&r.start);
    it.valid()
}

/// An XA branch prepared before the moment and still open at it (its XA
/// COMMIT comes after) is restored as rolled back, whatever follows its
/// prepare record in the log (SE2354): no prepare record, none of its
/// writes. The old replay brought the branch back prepared when a
/// versioned entry at or below the moment followed it (here a commit),
/// and left it out when none did.
#[test]
fn an_xa_branch_open_at_the_moment_is_restored_as_rolled_back() {
    use sprig_engine::txn::{CommitPath, Txn, TxnOptions};
    let d = Dir::new("units-xa-open");
    let e = open_engine(&d.0.join("engine"), StoreKind::Rocks);
    for i in 0..10u32 {
        commit(&e, &[(key(T, i), Some(format!("v{i}")))]);
    }
    settle(&e, T);
    let svc = BackupService::open(e.clone(), backup_cfg(&d), Arc::new(TestKeys)).unwrap();
    svc.backup_now(T).unwrap();
    let mut t = e.begin(TxnOptions::default()).unwrap();
    t.put(key(T, 100), bytes::Bytes::from_static(b"prepared"))
        .unwrap();
    t.xa_prepare(b"x1").unwrap().wait().unwrap();
    // A commit at or below the moment after the prepare record.
    commit(&e, &[(key(T, 1), Some("w1".into()))]);
    settle(&e, T);
    assert!(holds_xa(&e, T));
    let moment = tick();
    let path: Arc<dyn CommitPath> = Arc::new(e.clone());
    Txn::xa_commit(&path, b"x1").unwrap().wait().unwrap();
    settle(&e, T);
    svc.archive_pass(true).unwrap();
    let rep = svc.restore(T, Some(moment), 9, false).unwrap();
    assert!(
        !holds_xa(&e, 9),
        "the open branch came back prepared: {rep:?}"
    );
    assert_eq!(common::get(&e, &key(9, 100)), None, "{rep:?}");
    assert_eq!(common::get(&e, &key(9, 1)).as_deref(), Some(&b"w1"[..]));
    // At a moment after its commit, the branch's write is there.
    let later = tick();
    let rep = svc.restore(T, Some(later), 10, false).unwrap();
    assert_eq!(
        common::get(&e, &key(10, 100)).as_deref(),
        Some(&b"prepared"[..]),
        "{rep:?}"
    );
    assert!(!holds_xa(&e, 10));
}

/// A queue-only tenant (SE2353): a queue owner's batches are unversioned
/// writes (messages published, acknowledged as one range delete), one log
/// entry each, with no versioned entry after them. Each batch carries a
/// time note now, and a moment restore brings the queue back as of the
/// moment. The old replay held every batch since the backup for a
/// versioned entry that never came, and the queue came back as of the
/// backup. (Batches as `sprig_queues::enginestore` writes them, through
/// `stamp`.)
#[test]
fn a_queue_only_tenant_restores_its_messages_and_acks_at_the_moment() {
    use sprig_engine::store::Cf;
    let _alone = unplaced_alone();
    let d = Dir::new("units-queue-moment");
    let e = open_engine(&d.0.join("engine"), StoreKind::Rocks);
    commit(&e, &[(key(T, 0), Some("v0".into()))]);
    settle(&e, T);
    let svc = BackupService::open(e.clone(), backup_cfg(&d), Arc::new(TestKeys)).unwrap();
    svc.backup_now(T).unwrap();
    let msg = |i: u32| {
        let mut k = plain_key(T, 0);
        k.extend_from_slice(&i.to_be_bytes());
        k
    };
    let batch = |f: &dyn Fn(&mut sprig_engine::log::Payload)| {
        let mut p = sprig_engine::log::Payload::new();
        f(&mut p);
        sprig_engine::log::payload::stamp(&mut p);
        propose_raw(&e, p.into_bytes());
    };
    // Ten messages published, the first four acknowledged, before the
    // moment; five more and two acks after it.
    for i in 0..10u32 {
        batch(&|p| p.put(Cf::Data, &msg(i), b"m"));
    }
    batch(&|p| p.delete_range(Cf::Data, &msg(0), &msg(4)));
    let moment = tick();
    for i in 10..15u32 {
        batch(&|p| p.put(Cf::Data, &msg(i), b"m"));
    }
    batch(&|p| p.delete_range(Cf::Data, &msg(4), &msg(6)));
    svc.archive_pass(true).unwrap();
    let before = sprig_backup::restore::unplaced_left_out();
    let rep = svc.restore(T, Some(moment), 9, false).unwrap();
    let held = |i: u32| {
        let mut k = plain_key(9, 0);
        k.extend_from_slice(&i.to_be_bytes());
        let s = e.store();
        s.get(Cf::Data, &k, sprig_engine::store::ReadTier::All)
            .unwrap()
            .expect_ready()
            .unwrap()
            .is_some()
    };
    let got: Vec<u32> = (0..15u32).filter(|i| held(*i)).collect();
    assert_eq!(got, (4..10).collect::<Vec<_>>(), "{rep:?}");
    assert!(rep.reached, "{rep:?}");
    assert_eq!(sprig_backup::restore::unplaced_left_out(), before);
}
