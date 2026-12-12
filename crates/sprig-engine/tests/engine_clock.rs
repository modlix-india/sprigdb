//! The engine's public transaction calls run on the request's engine clock
//! (SE2132): inside a scope a read, a write and a commit with its wait add
//! their time; the code between them adds nothing.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::missing_panics_doc)]

mod txn_common;

use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use sprig_common::telemetry::engine::{self, EngineClock};
use sprig_engine::txn::TxnOptions;
use txn_common::bed;

fn key(n: u8) -> Vec<u8> {
    let mut v = Vec::new();
    sprig_engine::keys::KeyPrefix {
        tenant: 7,
        shard: 0,
        object: 2,
        kind: sprig_engine::keys::kind::PRIMARY,
        index: 0,
    }
    .encode_into(&mut v);
    v.push(n);
    v
}

#[test]
fn reads_writes_and_commits_run_on_the_engine_clock() {
    let b = bed();
    let clock = EngineClock::new();
    engine::sync_scope(Arc::clone(&clock), || {
        let mut t = b.begin(TxnOptions::mariadb());
        t.put(key(1), Bytes::from_static(b"one")).unwrap();
        t.commit().unwrap().wait().unwrap();
        let mut t = b.begin(TxnOptions::mariadb());
        let got = t.get_snapshot(&key(1)).unwrap();
        assert!(got.is_some());
        t.rollback();
    });
    assert!(clock.elapsed() > Duration::ZERO, "{:?}", clock.elapsed());
}

#[test]
fn time_between_engine_calls_is_not_the_engines() {
    let b = bed();
    let clock = EngineClock::new();
    let started = Instant::now();
    engine::sync_scope(Arc::clone(&clock), || {
        let mut t = b.begin(TxnOptions::mariadb());
        t.put(key(2), Bytes::from_static(b"two")).unwrap();
        // The gateway's own work between calls: not the engine's.
        std::thread::sleep(Duration::from_millis(30));
        t.commit().unwrap().wait().unwrap();
    });
    let total = started.elapsed();
    assert!(
        clock.elapsed() + Duration::from_millis(30) <= total,
        "engine {:?} of {total:?}",
        clock.elapsed()
    );
}
