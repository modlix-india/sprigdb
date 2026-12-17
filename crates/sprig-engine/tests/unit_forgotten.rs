//! SE2420: an apply observer hears once that this node's replica of a unit
//! left (`Engine::forget_unit_parts`, what a departed replica's drop calls),
//! and never from an apply or a snapshot ingest.

#![allow(clippy::unwrap_used)]

mod txn_common;

use std::sync::{Arc, Mutex};

use bytes::Bytes;
use sprig_engine::keys::{KeyPrefix, kind};
use sprig_engine::log::{LogEntry, SyncMode};
use sprig_engine::observe::ApplyObserver;
use sprig_engine::txn::TxnOptions;
use sprig_engine::{Engine, StoreKind, UnitId};
use txn_common::{Dir, engine_cfg};

#[derive(Default)]
struct Heard {
    applied: Mutex<Vec<u64>>,
    ingested: Mutex<Vec<(u64, u64)>>,
    forgotten: Mutex<Vec<u64>>,
}

impl ApplyObserver for Heard {
    fn applied(&self, unit: UnitId, _entries: &[LogEntry]) {
        self.applied.lock().unwrap().push(unit.0);
    }

    fn ingested(&self, unit: UnitId, index: u64) {
        self.ingested.lock().unwrap().push((unit.0, index));
    }

    fn forgotten(&self, unit: UnitId) {
        self.forgotten.lock().unwrap().push(unit.0);
    }
}

fn put(e: &Engine, tenant: u64, id: u32) {
    let mut k = KeyPrefix {
        tenant,
        shard: 0,
        object: 3,
        kind: kind::PRIMARY,
        index: 0,
    }
    .to_vec();
    k.extend_from_slice(&id.to_be_bytes());
    let mut t = e.begin(TxnOptions::default()).unwrap();
    t.put(k, Bytes::from_static(b"v")).unwrap();
    t.commit().unwrap().wait().unwrap();
}

#[test]
fn an_observer_hears_once_that_a_replica_left_and_only_then() {
    let d = Dir::new("forgotten");
    let e = Engine::open(engine_cfg(&d, StoreKind::Mem, SyncMode::Off)).unwrap();
    let heard = Arc::new(Heard::default());
    let (u7, u8) = (Engine::unit_of_tenant(7), Engine::unit_of_tenant(8));
    e.observe_units(
        Arc::clone(&heard) as Arc<dyn ApplyObserver>,
        &[(u7, 0), (u8, 0)],
    )
    .unwrap();
    for i in 0..20 {
        put(&e, 7, i);
        put(&e, 8, i);
    }
    let mut snap = Vec::new();
    e.export_unit_to(u7, &mut snap).unwrap();
    let at = e.replace_unit_from(u7, &mut snap.as_slice()).unwrap();
    assert!(
        !heard.applied.lock().unwrap().is_empty(),
        "applies were heard"
    );
    assert_eq!(*heard.ingested.lock().unwrap(), vec![(u7.0, at)]);
    assert!(
        heard.forgotten.lock().unwrap().is_empty(),
        "neither an apply nor an ingest is a departure"
    );
    e.forget_unit_parts(u7);
    assert_eq!(*heard.forgotten.lock().unwrap(), vec![u7.0]);
    put(&e, 8, 99);
    assert_eq!(
        *heard.forgotten.lock().unwrap(),
        vec![u7.0],
        "unit 8's apply is no departure"
    );
}
