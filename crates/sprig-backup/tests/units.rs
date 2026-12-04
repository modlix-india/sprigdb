//! A tenant with units beyond its own (SE1690, N2P-13): its backups and
//! restores are refused with 39560 until N2 M17 backs up every unit, and
//! the archive leaves those units alone.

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
fn a_tenant_with_a_shard_unit_is_refused_a_backup() {
    let d = Dir::new("units-take");
    let e = open_engine(&d.0.join("engine"), StoreKind::Rocks);
    for i in 0..50u32 {
        commit(&e, &[(key(T, i), Some(format!("v{i}")))]);
        commit(&e, &[(key(T + 1, i), Some(format!("w{i}")))]);
    }
    settle(&e, T);
    let svc = BackupService::open(e.clone(), backup_cfg(&d), Arc::new(TestKeys)).unwrap();
    // Before its shard unit exists, the tenant backs up as before.
    svc.backup_now(T).unwrap();
    assert_eq!(svc.units_not_covered(), 0);
    // Rows under shard 3: a unit of its own, not in the tenant's export.
    for i in 0..20u32 {
        commit(&e, &[(shard_key(T, 3, i), Some(format!("s{i}")))]);
    }
    let shard = sprig_engine::shards::shard_unit(T, 3).unwrap();
    assert!(
        e.units().iter().any(|(u, _)| *u == shard),
        "{:?}",
        e.units()
    );
    let err = svc.backup_now(T).unwrap_err();
    assert_eq!(err.code(), Some(SprigCode::BackupUnitsNotCovered), "{err}");
    assert!(err.to_string().contains("shard 3"), "{err}");
    assert_eq!(svc.units_not_covered(), 1);
    // No manifest was written for it.
    assert_eq!(svc.list(T).unwrap().len(), 1);
    // Another tenant is unaffected.
    svc.backup_now(T + 1).unwrap();
    // The daily run doesn't take it either, and keeps its older backup.
    let done = svc.daily(sprig_backup::now_ms() + 86_400_000);
    assert!(!done.contains(&T), "{done:?}");
    assert_eq!(svc.list(T).unwrap().len(), 1);
    assert_eq!(svc.units_not_covered(), 1);
    // The archive doesn't take the shard unit for a tenant of its own.
    svc.archive_pass(true).unwrap();
    let target = LocalDir::new(d.0.join("backups"));
    assert!(
        target.list(&format!("t{}/", shard.0)).unwrap().is_empty(),
        "the shard unit was archived as a tenant"
    );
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
    svc.restore(T, Some(now + 1000), 9, false).unwrap();
    let err = svc.restore(T, None, 10, false).unwrap_err();
    assert_eq!(err.code(), Some(SprigCode::BackupUnitsNotCovered), "{err}");
    assert!(err.to_string().contains("partition group"), "{err}");
    let err = svc.verify(T, None).unwrap_err();
    assert_eq!(err.code(), Some(SprigCode::BackupUnitsNotCovered), "{err}");
    // Another tenant's marker doesn't count.
    units::refuse_restore(None, &target, &TestKeys.key(T + 1), T + 1, None, false).unwrap();
    // A fresh engine's unit holds no split.
    assert!(!units::holds_split(&e, UnitId(T)).unwrap());
}
