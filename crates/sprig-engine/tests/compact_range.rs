//! `SortedStore::compact_range` (SE2226): after a tenant's rows are deleted
//! through the log, compacting the tenant's key range leaves no file under
//! the engine's `rocksdb/` that holds them. A plaintext engine shows it on
//! the files' bytes; an encrypted one by every file that held them being
//! rewritten.

#![allow(clippy::unwrap_used)]

mod txn_common;

use std::collections::BTreeSet;
use std::path::Path;

use bytes::Bytes;
use sprig_engine::crypt::{Choice, Keyring, LocalKek, Secret};
use sprig_engine::keys::{self, KeyPrefix, kind};
use sprig_engine::log::{Payload, SyncMode};
use sprig_engine::store::Cf;
use sprig_engine::txn::{ReadMode, TxnOptions};
use sprig_engine::{Durability, Engine, StoreKind, UnitId};
use txn_common::{Dir, engine_cfg};

const T: u64 = 44;
const OTHER: u64 = 45;
const MARKER: &[u8; 16] = b"shred-me-7f3a9c1";

fn key(tenant: u64, id: u32) -> Vec<u8> {
    let mut k = KeyPrefix {
        tenant,
        shard: 0,
        object: 3,
        kind: kind::PRIMARY,
        index: 0,
    }
    .to_vec();
    k.extend_from_slice(&id.to_be_bytes());
    k
}

fn put(e: &Engine, k: Vec<u8>, v: &[u8]) {
    let mut t = e.begin(TxnOptions::default()).unwrap();
    t.put(k, Bytes::copy_from_slice(v)).unwrap();
    t.commit().unwrap().wait().unwrap();
}

/// Rows of `T` with the marker in each value, rows of another tenant, all
/// flushed to files.
fn written(e: &Engine) {
    for i in 0..200u32 {
        let mut v = MARKER.to_vec();
        v.extend_from_slice(&i.to_be_bytes());
        put(e, key(T, i), &v);
        put(e, key(OTHER, i), format!("keep{i}").as_bytes());
    }
    e.store().flush_all().unwrap();
}

/// `T`'s keys deleted through its unit's log, flushed.
fn dropped(e: &Engine) {
    let r = keys::tenant_range(T);
    let mut p = Payload::new();
    p.delete_range(Cf::Data, &r.start, r.end.as_deref().unwrap_or_default());
    e.consensus()
        .propose(UnitId(T), p.into_bytes(), Durability::Local)
        .and_then(|t| t.wait_applied())
        .unwrap();
    e.store().flush_all().unwrap();
}

fn files(dir: &Path) -> BTreeSet<String> {
    std::fs::read_dir(dir.join("rocksdb"))
        .unwrap()
        .filter_map(|f| {
            let n = f.ok()?.file_name().to_string_lossy().into_owned();
            Path::new(&n)
                .extension()
                .is_some_and(|x| x == "sst")
                .then_some(n)
        })
        .collect()
}

fn holding_marker(dir: &Path) -> Vec<String> {
    let mut out = Vec::new();
    for f in std::fs::read_dir(dir.join("rocksdb")).unwrap() {
        let f = f.unwrap();
        let Ok(b) = std::fs::read(f.path()) else {
            continue;
        };
        if b.windows(MARKER.len()).any(|w| w == MARKER) {
            out.push(f.file_name().to_string_lossy().into_owned());
        }
    }
    out
}

fn others_kept(e: &Engine) {
    let mut t = e.begin(TxnOptions::default()).unwrap();
    let r = t
        .get(&key(OTHER, 7), ReadMode::Snapshot)
        .unwrap()
        .expect_ready()
        .unwrap();
    assert_eq!(r.as_deref(), Some(&b"keep7"[..]));
}

#[test]
fn a_compacted_tenant_range_leaves_no_file_with_its_rows() {
    let d = Dir::new("compact-range-plain");
    let mut c = engine_cfg(&d, StoreKind::Rocks, SyncMode::Off);
    c.encryption = Choice::Off;
    let e = Engine::open(c).unwrap();
    written(&e);
    assert!(
        !holding_marker(&d.0).is_empty(),
        "the marker isn't in any file to start with"
    );
    dropped(&e);
    // The deletion alone leaves the rows in the files.
    assert!(
        !holding_marker(&d.0).is_empty(),
        "the deletion alone cleared the files"
    );
    e.store()
        .compact_range(Cf::Data, &keys::tenant_range(T))
        .unwrap();
    assert_eq!(
        holding_marker(&d.0),
        Vec::<String>::new(),
        "files still hold the rows"
    );
    others_kept(&e);
}

#[test]
fn on_an_encrypted_engine_every_file_that_held_the_rows_is_rewritten() {
    let d = Dir::new("compact-range-sealed");
    let kek = d.0.join("test.kek");
    std::fs::create_dir_all(&d.0).unwrap();
    sprig_engine::crypt::provider::write_new_key(&kek, &Secret::new([7; 32])).unwrap();
    let ring = Keyring::open(
        &d.0,
        std::sync::Arc::new(LocalKek::from_file(&kek).unwrap()),
    )
    .unwrap();
    let mut c = engine_cfg(&d, StoreKind::Rocks, SyncMode::Off);
    c.encryption = Choice::With(ring);
    let e = Engine::open(c).unwrap();
    assert!(e.keyring().is_some());
    written(&e);
    assert!(
        holding_marker(&d.0).is_empty(),
        "a sealed file shows the marker"
    );
    let before = files(&d.0);
    assert!(!before.is_empty());
    dropped(&e);
    e.store()
        .compact_range(Cf::Data, &keys::tenant_range(T))
        .unwrap();
    let after = files(&d.0);
    let kept: Vec<&String> = before.intersection(&after).collect();
    assert!(kept.is_empty(), "files not rewritten: {kept:?}");
    others_kept(&e);
}
