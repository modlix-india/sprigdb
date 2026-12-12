//! A unit born at a split's cutover has its log held from its birth by a
//! floor of the engine's own, written in the cutover's batch (SE2225), when
//! `EngineConfig::hold_born_logs` is on: no checkpoint trims its entries
//! before an archiver takes the hold over and releases it, even one that
//! runs between a restart's replay (which told the birth) and the backup
//! service's open. With the setting off, nothing is held and an open
//! forgets the holds an earlier run kept.

#![allow(clippy::unwrap_used)]

mod txn_common;

use std::time::{Duration, Instant};

use bytes::Bytes;
use sprig_engine::keys::{KeyPrefix, kind};
use sprig_engine::log::{SyncMode, Ticket};
use sprig_engine::shards::{SplitCmd, SplitSpec, Target, shard_unit};
use sprig_engine::txn::TxnOptions;
use sprig_engine::{Durability, Engine, EngineConfig, StoreKind, UnitId};
use txn_common::{Dir, engine_cfg};

const T: u64 = 43;

fn key(shard: u32, id: u32) -> Vec<u8> {
    let mut k = KeyPrefix {
        tenant: T,
        shard,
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

/// 100 rows in object 3, then job 1 splits it into shards 2 and 3 and cuts
/// over; returns the cutover's `init_index`.
fn split_and_cut(e: &Engine) -> u64 {
    let tu = UnitId(T);
    for i in 0..100 {
        put(e, key(0, i), &format!("v{i}"));
    }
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
    let t = e
        .propose_split(tu, &SplitCmd::Build(spec), Durability::Local)
        .unwrap();
    settle(e, &t);
    let mut after = Vec::new();
    while let Some((from, to)) = e.next_split_chunk(tu, &after, 2_000).unwrap() {
        let cmd = SplitCmd::Chunk {
            job: 1,
            from,
            to: to.clone(),
        };
        let t = e.propose_split(tu, &cmd, Durability::Local).unwrap();
        settle(e, &t);
        after = to;
    }
    let init = e.consensus().applied_index(tu);
    let t = e
        .propose_cutover(tu, 1, vec![1], init, Durability::Local)
        .unwrap();
    settle(e, &t);
    init
}

fn holds(e: &Engine) -> Vec<(UnitId, u64)> {
    let mut h = e.born_holds();
    h.sort_unstable();
    h
}

fn cfg(d: &Dir, hold: bool) -> EngineConfig {
    let mut c = engine_cfg(d, StoreKind::Rocks, SyncMode::Off);
    c.hold_born_logs = hold;
    c
}

#[test]
fn a_born_units_log_is_held_from_its_birth_until_released() {
    let d = Dir::new("born-hold");
    let (t2, t3) = (shard_unit(T, 2).unwrap(), shard_unit(T, 3).unwrap());
    let init;
    {
        let e = Engine::open(cfg(&d, true)).unwrap();
        init = split_and_cut(&e);
        assert_eq!(holds(&e), vec![(t2, init), (t3, init)]);
        for i in 0..20 {
            put(&e, key(2, 1000 + i), "n");
        }
        assert!(e.consensus().applied_index(t2) > init);
        e.checkpoint().unwrap();
        assert_eq!(
            e.log_first_index_of(t2),
            Some(init + 1),
            "trimmed while held"
        );
    }
    // The hold is durable.
    let e = Engine::open(cfg(&d, true)).unwrap();
    assert_eq!(holds(&e), vec![(t2, init), (t3, init)], "after a restart");
    e.checkpoint().unwrap();
    assert_eq!(
        e.log_first_index_of(t2),
        Some(init + 1),
        "trimmed after a restart"
    );
    // Released: the next checkpoint may trim it.
    e.release_born_hold(t2).unwrap();
    e.release_born_hold(t2).unwrap();
    assert_eq!(holds(&e), vec![(t3, init)]);
    put(&e, key(2, 5000), "x");
    e.checkpoint().unwrap();
    assert_ne!(
        e.log_first_index_of(t2),
        Some(init + 1),
        "kept after the release"
    );
    drop(e);
    let e = Engine::open(cfg(&d, true)).unwrap();
    assert_eq!(holds(&e), vec![(t3, init)], "a release is durable");
}

#[test]
fn a_birth_told_in_a_restarts_replay_is_held_and_an_open_with_holds_off_forgets_them() {
    let d = Dir::new("born-hold-replay");
    let (t2, t3) = (shard_unit(T, 2).unwrap(), shard_unit(T, 3).unwrap());
    // A crash after the cutover: the store's memtables are lost, so the
    // reopen applies the cutover again inside `Engine::open`.
    let mut c = cfg(&d, true);
    c.rocks.avoid_flush_on_close = true;
    let init = split_and_cut(&Engine::open(c).unwrap());
    let e = Engine::open(cfg(&d, true)).unwrap();
    assert_eq!(holds(&e), vec![(t2, init), (t3, init)], "after the replay");
    for i in 0..20 {
        put(&e, key(2, 1000 + i), "n");
    }
    // The window SE2225 closes: a checkpoint before any archiver opened.
    e.checkpoint().unwrap();
    assert_eq!(
        e.log_first_index_of(t2),
        Some(init + 1),
        "trimmed before an archiver held it"
    );
    drop(e);
    // Off: nothing holds the logs, and the stored holds go.
    let e = Engine::open(cfg(&d, false)).unwrap();
    assert!(holds(&e).is_empty(), "{:?}", holds(&e));
    drop(e);
    let e = Engine::open(cfg(&d, true)).unwrap();
    assert!(
        holds(&e).is_empty(),
        "forgotten in the store too: {:?}",
        holds(&e)
    );
}

#[test]
fn with_holds_off_a_birth_holds_nothing() {
    let d = Dir::new("born-hold-off");
    let e = Engine::open(cfg(&d, false)).unwrap();
    let init = split_and_cut(&e);
    assert!(init > 0);
    assert!(holds(&e).is_empty(), "{:?}", holds(&e));
}
