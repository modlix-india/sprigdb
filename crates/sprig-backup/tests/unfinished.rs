//! A restore that started writing its target and didn't finish leaves a
//! mark that refuses clients (39561) across restarts, until a restore
//! finishes or an operator cancels it (SE1960–SE1969).

#![allow(clippy::unwrap_used)]

mod common;

use std::sync::Arc;

use common::{Dir, TestKeys, backup_cfg_at, commit, get, key, open_engine, settle};
use sprig_backup::service::BackupService;
use sprig_backup::unfinished;
use sprig_common::SprigCode;
use sprig_engine::keys::{KeyPrefix, kind};
use sprig_engine::{StoreKind, UnitId};

/// A catalog record of `tenant` (`tenant | 0 | 0 | 'M' | 0 | rel`).
fn catalog_key(tenant: u64, rel: &str) -> Vec<u8> {
    let mut k = KeyPrefix {
        tenant,
        shard: 0,
        object: 0,
        kind: kind::META,
        index: 0,
    }
    .to_vec();
    k.extend_from_slice(rel.as_bytes());
    k
}

/// Tenant 7 with rows and a backup; tenant `t` with catalog records and
/// rows of its own. (Each test has its own target: the running set is per
/// process, and the tests run at once.)
fn setup(d: &Dir, t: u64) {
    let e = open_engine(&d.0.join("engine"), StoreKind::Rocks);
    let rows: Vec<_> = (0..500u32)
        .map(|i| (key(7, i), Some(format!("v{i}"))))
        .collect();
    commit(&e, &rows);
    commit(
        &e,
        &[
            (catalog_key(t, "format"), Some("f1".into())),
            (catalog_key(t, "users/admin"), Some("u1".into())),
            (key(t, 1), Some("own".into())),
        ],
    );
    settle(&e, 7);
    settle(&e, t);
    let svc = BackupService::open(e.clone(), backup_cfg_at(&d.0), Arc::new(TestKeys)).unwrap();
    svc.backup_now(7).unwrap();
    svc.stop();
}

fn refused(e: &sprig_engine::Engine, into: u64) -> bool {
    match unfinished::check(e, into) {
        Ok(()) => false,
        Err(err) => {
            assert_eq!(err.code(), Some(SprigCode::RestoreUnfinished), "{err}");
            assert!(err.to_string().contains("retry the restore or cancel it"));
            true
        }
    }
}

/// A restore that stops after it marked its target (here its marker file
/// can't be written) leaves the tenant refused, across a restart; a cancel
/// empties it, puts its own catalog records back and lets clients in.
#[test]
fn a_stopped_restore_refuses_until_cancelled_and_cancel_leaves_it_usable() {
    let d = Dir::new("unf-cancel");
    setup(&d, 11);
    {
        let e = open_engine(&d.0.join("engine"), StoreKind::Rocks);
        let svc = BackupService::open(e.clone(), backup_cfg_at(&d.0), Arc::new(TestKeys)).unwrap();
        assert!(!refused(&e, 11));
        // The marker file's path is taken: the restore fails right after
        // it marked the target.
        let marker = d.0.join("work").join("restoring-t11.json");
        std::fs::create_dir_all(&marker).unwrap();
        assert!(svc.restore(7, None, 11, true).is_err());
        std::fs::remove_dir_all(&marker).unwrap();
        assert!(refused(&e, 11));
        let m = svc.unfinished(11).unwrap().unwrap();
        assert_eq!((m.tenant, m.into, m.mode.as_str()), (7, 11, "log"));
        assert_eq!(m.prior_records, 2, "{m:?}");
        assert_eq!(svc.unfinished_all().unwrap(), vec![m]);
        svc.stop();
    }
    // A restart keeps it.
    let e = open_engine(&d.0.join("engine"), StoreKind::Rocks);
    let svc = BackupService::open(e.clone(), backup_cfg_at(&d.0), Arc::new(TestKeys)).unwrap();
    assert!(refused(&e, 11));
    // What a stopped restore had written (some rows) goes with the cancel.
    commit(&e, &[(key(11, 77), Some("half".into()))]);
    let c = svc.cancel_restore(11).unwrap();
    assert_eq!((c.into, c.tenant, c.prior_records), (11, 7, 2));
    assert!(!refused(&e, 11));
    assert!(svc.unfinished(11).unwrap().is_none());
    assert!(svc.unfinished_all().unwrap().is_empty());
    // Empty of data, its own catalog records back: usable.
    assert_eq!(get(&e, &key(11, 77)), None);
    assert_eq!(get(&e, &key(11, 1)), None);
    assert_eq!(
        get(&e, &catalog_key(11, "format")).as_deref(),
        Some(&b"f1"[..])
    );
    assert_eq!(
        get(&e, &catalog_key(11, "users/admin")).as_deref(),
        Some(&b"u1"[..])
    );
    commit(&e, &[(key(11, 5), Some("new".into()))]);
    assert_eq!(get(&e, &key(11, 5)).as_deref(), Some(&b"new"[..]));
    // A second cancel has nothing to cancel.
    let err = svc.cancel_restore(11).unwrap_err();
    assert_eq!(err.code(), Some(SprigCode::AdminRequestInvalid), "{err}");
    svc.stop();
}

/// A stopped restore's retry finishes and takes the mark away; a restore
/// that finishes leaves no mark at all.
#[test]
fn a_retry_finishes_and_takes_the_mark_away() {
    let d = Dir::new("unf-retry");
    setup(&d, 21);
    let e = open_engine(&d.0.join("engine"), StoreKind::Rocks);
    let svc = BackupService::open(e.clone(), backup_cfg_at(&d.0), Arc::new(TestKeys)).unwrap();
    let marker = d.0.join("work").join("restoring-t21.json");
    std::fs::create_dir_all(&marker).unwrap();
    assert!(svc.restore(7, None, 21, true).is_err());
    std::fs::remove_dir_all(&marker).unwrap();
    assert!(refused(&e, 21));
    svc.restore(7, None, 21, true).unwrap();
    assert!(!refused(&e, 21));
    for i in [0u32, 250, 499] {
        assert_eq!(get(&e, &key(21, i)), get(&e, &key(7, i)));
    }
    // Into a tenant that held nothing (one step): no mark afterwards.
    svc.restore(7, None, 22, false).unwrap();
    assert!(!refused(&e, 22));
    assert_eq!(get(&e, &key(22, 3)), get(&e, &key(7, 3)));
    assert!(svc.unfinished_all().unwrap().is_empty());
    svc.stop();
}

/// A marker file from before marks (a node upgraded with a restore
/// stopped half-way): the recovery empties the target and marks it.
#[test]
fn a_recovery_marks_what_it_empties() {
    let d = Dir::new("unf-recover");
    setup(&d, 31);
    let work = d.0.join("work");
    std::fs::create_dir_all(&work).unwrap();
    std::fs::write(
        work.join("restoring-t31.json"),
        br#"{"tenant": 7, "into": 31, "to_ms": null, "started_ms": 5, "mode": "log", "units": [31]}"#,
    )
    .unwrap();
    let e = open_engine(&d.0.join("engine"), StoreKind::Rocks);
    let svc = BackupService::open(e.clone(), backup_cfg_at(&d.0), Arc::new(TestKeys)).unwrap();
    assert!(refused(&e, 31));
    let m = svc.unfinished(31).unwrap().unwrap();
    assert!(m.stopped_ms.is_some(), "{m:?}");
    assert_eq!(e.unit_checksum(UnitId(31)).unwrap().entries, 0);
    // A one-step ingest's marker: the node unit holds the mark.
    std::fs::write(
        work.join("restoring-t33.json"),
        br#"{"tenant": 7, "into": 33, "started_ms": 6, "mode": "ingest", "units": [33]}"#,
    )
    .unwrap();
    svc.stop();
    drop(svc);
    drop(e);
    let e = open_engine(&d.0.join("engine"), StoreKind::Rocks);
    let svc = BackupService::open(e.clone(), backup_cfg_at(&d.0), Arc::new(TestKeys)).unwrap();
    assert!(refused(&e, 31) && refused(&e, 33));
    assert_eq!(svc.unfinished_all().unwrap().len(), 2);
    svc.restore(7, None, 33, false).unwrap();
    assert!(!refused(&e, 33));
    svc.restore(7, None, 31, true).unwrap();
    assert!(!refused(&e, 31));
    svc.stop();
}
