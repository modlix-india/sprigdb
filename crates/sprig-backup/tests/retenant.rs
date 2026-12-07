//! A restore into another tenant moves the state kept beside the store
//! (SE1675): a snapshot part that names its tenant (as the stream log's
//! partitions do) is moved to the target and never written back under the
//! source; a restore through the target's log, which can't carry such
//! records, is refused before it writes anything; a split command's tenant
//! in the unit's bookkeeping names the target.

#![allow(clippy::unwrap_used, clippy::many_single_char_names)]

mod common;

use std::collections::HashMap;
use std::io::{Read, Write};
use std::sync::{Arc, Mutex};

use common::{Dir, backup_cfg, commit, get, key, open_engine, settle};
use sprig_backup::service::BackupService;
use sprig_common::{Result, SprigError};
use sprig_engine::shards::{SplitCmd, SplitSpec, Target};
use sprig_engine::snapshot::UnitSnapshotPart;
use sprig_engine::store::{ReadTier, StoreBatch, WalMode};
use sprig_engine::{Cf, StoreKind, UnitId, keys};

/// A part whose state of a unit is its tenant's id then records, like the
/// stream log's partitions (each names its tenant). Its ingest refuses a
/// state naming another unit's tenant, as the stream log's does.
#[derive(Default)]
struct Tagged(Mutex<HashMap<u64, Vec<u8>>>);

fn tenant_of(b: &[u8]) -> Option<u64> {
    b.get(..8)
        .and_then(|x| x.try_into().ok())
        .map(u64::from_be_bytes)
}

impl UnitSnapshotPart for Tagged {
    fn name(&self) -> &'static str {
        "tagged"
    }

    fn export(&self, unit: UnitId, _index: u64, out: &mut dyn Write) -> Result<()> {
        let st = self
            .0
            .lock()
            .unwrap()
            .get(&unit.0)
            .cloned()
            .unwrap_or_default();
        out.write_all(&st)
            .map_err(|e| SprigError::internal(e.to_string()))
    }

    fn ingest(&self, unit: UnitId, _index: u64, input: &mut dyn Read) -> Result<()> {
        let mut b = Vec::new();
        input
            .read_to_end(&mut b)
            .map_err(|e| SprigError::internal(e.to_string()))?;
        if tenant_of(&b).is_some_and(|t| t != unit.0) {
            return Err(SprigError::internal("tagged: another tenant's state"));
        }
        self.0.lock().unwrap().insert(unit.0, b);
        Ok(())
    }

    fn retenant(&self, bytes: &[u8], from: u64, to: u64) -> Result<Option<Vec<u8>>> {
        if bytes.is_empty() {
            return Ok(Some(Vec::new()));
        }
        if tenant_of(bytes) != Some(from) {
            return Err(SprigError::internal("tagged: not the source's state"));
        }
        let mut b = to.to_be_bytes().to_vec();
        b.extend_from_slice(&bytes[8..]);
        Ok(Some(b))
    }

    fn holds_records(&self, bytes: &[u8]) -> bool {
        bytes.len() > 8
    }
}

fn state(t: u64) -> Vec<u8> {
    let mut b = t.to_be_bytes().to_vec();
    b.extend_from_slice(b"records-of-7");
    b
}

#[test]
fn parts_and_split_values_move_to_the_target_and_the_source_is_untouched() {
    let d = Dir::new("retenant");
    let e = open_engine(&d.0.join("engine"), StoreKind::Rocks);
    let tagged = Arc::new(Tagged::default());
    e.add_snapshot_part(tagged.clone());
    tagged.0.lock().unwrap().insert(7, state(7));
    for i in 0..200u32 {
        commit(&e, &[(key(7, i), Some(format!("v{i}")))]);
    }
    // A split command in the unit's bookkeeping names its tenant.
    let spec = SplitSpec {
        job: 4,
        tenant: 7,
        sources: vec![0],
        objects: vec![3],
        targets: vec![Target { lo: 0, shard: 2 }],
        dist: Vec::new(),
    };
    let mut b = StoreBatch::new();
    b.put(
        Cf::Data,
        keys::unit_meta_key(7, b"split-cmd"),
        SplitCmd::Build(spec).encode(),
    );
    e.store().write(&b, WalMode::Sync).unwrap();
    // Tenant 11 exists already (what a catalog bootstrap writes).
    for i in 1_000..1_010u32 {
        commit(&e, &[(key(11, i), Some("bootstrap".into()))]);
    }
    settle(&e, 7);
    settle(&e, 11);
    let svc = BackupService::open(e.clone(), backup_cfg(&d), Arc::new(common::TestKeys)).unwrap();
    svc.backup_now(7).unwrap();

    // Into an empty tenant: the part is moved, the source keeps its own.
    let r = svc.restore(7, None, 9, false).unwrap();
    assert_eq!(r.mode, "ingest");
    let st = tagged.0.lock().unwrap().clone();
    assert_eq!(st.get(&9), Some(&state(9)), "the target's part");
    assert_eq!(
        st.get(&7),
        Some(&state(7)),
        "the source's part is untouched"
    );
    for i in 0..200u32 {
        assert_eq!(get(&e, &key(9, i)), get(&e, &key(7, i)), "key {i}");
    }
    let moved = e
        .store()
        .get(
            Cf::Data,
            &keys::unit_meta_key(9, b"split-cmd"),
            ReadTier::All,
        )
        .unwrap()
        .expect_ready()
        .unwrap()
        .unwrap();
    let SplitCmd::Build(s) = SplitCmd::decode(&moved).unwrap() else {
        panic!("not a build");
    };
    assert_eq!(s.tenant, 9);

    // Through the target's log: the part's records can't be carried, so the
    // restore is refused and the target keeps what it held.
    let err = svc.restore(7, None, 11, true).unwrap_err();
    assert!(err.message.contains("tagged"), "{err}");
    assert!(
        get(&e, &key(11, 1_005)).is_some(),
        "the target is untouched"
    );
    assert!(get(&e, &key(11, 3)).is_none());
    assert_eq!(tagged.0.lock().unwrap().get(&7), Some(&state(7)));
}
