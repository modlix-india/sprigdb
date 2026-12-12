//! A listener of born units that registers after a birth still hears it
//! (SE2221): the births told since the engine opened are kept, and each new
//! listener hears them first. The backup service registers after the
//! engine's open (and after a replicated node's Raft start), so births of a
//! restart's replay used to reach only the engine's own transaction
//! observer, the first listener, and the archive never held their logs
//! from their birth.

#![allow(clippy::unwrap_used)]

mod txn_common;

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use sprig_engine::keys::{KeyPrefix, kind};
use sprig_engine::log::{SyncMode, Ticket};
use sprig_engine::shards::{Born, BornListener, SplitCmd, SplitSpec, Target, shard_unit};
use sprig_engine::txn::TxnOptions;
use sprig_engine::{Durability, Engine, StoreKind, UnitId};
use txn_common::{Dir, engine_cfg};

const T: u64 = 42;

fn key(id: u32) -> Vec<u8> {
    let mut k = KeyPrefix {
        tenant: T,
        shard: 0,
        object: 3,
        kind: kind::PRIMARY,
        index: 0,
    }
    .to_vec();
    k.extend_from_slice(&id.to_be_bytes());
    k
}

fn put(e: &Engine, k: Vec<u8>, v: &str) {
    let mut t = e.begin(TxnOptions::default()).unwrap();
    t.put(k, Bytes::copy_from_slice(v.as_bytes())).unwrap();
    t.commit().unwrap().wait().unwrap();
}

fn settle(e: &Engine, t: &Ticket) {
    t.wait().unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    while e.consensus().applied_index(t.unit()) < t.index() {
        assert!(Instant::now() < deadline, "apply didn't catch up");
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// A listener and what it heard.
fn listener() -> (BornListener, Arc<Mutex<Vec<UnitId>>>) {
    let heard: Arc<Mutex<Vec<UnitId>>> = Arc::default();
    let h = Arc::clone(&heard);
    let l: BornListener = Arc::new(move |b: &Born| h.lock().unwrap().push(b.unit));
    (l, heard)
}

fn sorted(v: &Arc<Mutex<Vec<UnitId>>>) -> Vec<UnitId> {
    let mut v = v.lock().unwrap().clone();
    v.sort_unstable();
    v
}

#[test]
fn a_listener_that_registers_after_a_restarts_replay_hears_its_births() {
    let d = Dir::new("born-late");
    let mut c = engine_cfg(&d, StoreKind::Rocks, SyncMode::Off);
    // A crash: the store's memtables are lost, the log is kept, so the
    // reopen replays the cutover (and tells its births again).
    c.rocks.avoid_flush_on_close = true;
    let tu = UnitId(T);
    let (t2, t3) = (shard_unit(T, 2).unwrap(), shard_unit(T, 3).unwrap());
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
    {
        let e = Engine::open(c.clone()).unwrap();
        // Registered before the birth: hears it once.
        let (early, heard_early) = listener();
        e.on_unit_born(&early);
        for i in 0..100 {
            put(&e, key(i), &format!("v{i}"));
        }
        let t = e
            .propose_split(tu, &SplitCmd::Build(spec), Durability::Local)
            .unwrap();
        settle(&e, &t);
        let mut after = Vec::new();
        while let Some((from, to)) = e.next_split_chunk(tu, &after, 2_000).unwrap() {
            let cmd = SplitCmd::Chunk {
                job: 1,
                from,
                to: to.clone(),
            };
            let t = e.propose_split(tu, &cmd, Durability::Local).unwrap();
            settle(&e, &t);
            after = to;
        }
        let init = e.consensus().applied_index(tu);
        let t = e
            .propose_cutover(tu, 1, vec![1], init, Durability::Local)
            .unwrap();
        settle(&e, &t);
        assert_eq!(sorted(&heard_early), vec![t2, t3], "the early listener");
        // Registered after the birth, in the same run: hears it too.
        let (late, heard_late) = listener();
        e.on_unit_born(&late);
        assert_eq!(sorted(&heard_late), vec![t2, t3], "a late listener");
        assert_eq!(sorted(&heard_early), vec![t2, t3], "told twice");
    }
    // The reopen replays the cutover inside `Engine::open`, before anyone
    // outside the engine can register.
    let e = Engine::open(c).unwrap();
    let (late, heard) = listener();
    e.on_unit_born(&late);
    assert_eq!(
        sorted(&heard),
        vec![t2, t3],
        "a listener registered after the restart's replay"
    );
    let (second, heard2) = listener();
    e.on_unit_born(&second);
    assert_eq!(sorted(&heard2), vec![t2, t3], "a second late listener");
    assert_eq!(sorted(&heard), vec![t2, t3], "told twice");
}
