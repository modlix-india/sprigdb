//! Commands run inside a caller's engine transaction (`EngineDb::run_in`
//! through a `SessionBatch`, what SQL's `CALL sprig.kv_*` uses) against the
//! same commands run as ordinary batches (`run_batch`, the Redis
//! listener's path): replies, stored values, encodings, element counts,
//! expiry and namespace versions must be the same. Also: nothing is seen
//! before the transaction commits, a rollback leaves nothing, a `WATCH`
//! during the transaction fails its `EXEC`, and a Redis write of a key the
//! transaction holds waits for it.

#![allow(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::many_single_char_names
)]

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use sprig_engine::txn::{LockRequest, TxnOptions};
use sprig_engine::{Engine, EngineConfig, StoreKind};
use sprig_proto_redis::Frame;
use sprig_redis::engine::EngineDatabase;
use sprig_redis_engine::{Backend, EngineDb, EngineUnit, SessionBatch, Tenants, Walled};

const T: u64 = 77;
/// A fixed clock, so expiries and TTLs compare exactly.
const NOW: i64 = 1_800_000_000_000;

type Db = Arc<EngineDb<Walled<EngineUnit>>>;

fn dir(tag: &str) -> PathBuf {
    let d = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("redis-session-txn-{tag}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    d
}

fn open(tag: &str) -> (Engine, Arc<EngineUnit>, Backend<EngineUnit>) {
    let mut c = EngineConfig::new(dir(tag));
    c.store = StoreKind::Rocks;
    c.budget.engine_mb = 64;
    let engine = Engine::open(c).unwrap();
    let unit = Arc::new(EngineUnit::on_engine(engine.clone()));
    unit.set_clock(Some(NOW));
    let backend = Backend::new(Arc::clone(&unit), Tenants::All, 16);
    (engine, unit, backend)
}

fn cmd(s: &str) -> Vec<Bytes> {
    s.split(' ')
        .map(|p| Bytes::copy_from_slice(p.as_bytes()))
        .collect()
}

async fn resp(d: &Db, s: &str) -> Frame {
    let c = cmd(s);
    d.run_batch(&[&c[..]]).await.remove(0)
}

/// The writes both paths run, in order: every type, inline and split
/// encodings, expiry set, changed and removed, counters, pops, deletes,
/// and errors (a wrong type, a bad number).
const WRITES: &[&str] = &[
    "SET s1 hello",
    "SET s2 v PX 60000",
    "SET s2 w XX KEEPTTL",
    "SET s3 x NX",
    "SET s3 y NX",
    "APPEND s1 _world",
    "INCRBY n1 5",
    "INCRBY n1 -2",
    "INCRBYFLOAT f1 1.5",
    "PEXPIRE s1 120000",
    "PEXPIREAT s3 1800000500000",
    "PERSIST s1",
    "HSET h1 a 1 b 2 c 3",
    "HSET h1 a 9",
    "HDEL h1 b zz",
    "HINCRBY h1 c 10",
    "LPUSH l1 a b c",
    "RPUSH l1 d e",
    "LPOP l1",
    "RPOP l1 2",
    "SADD z9 1 2 3",
    "SADD st a b c d",
    "SREM st b",
    "ZADD zs 1 a 2 b 3 c",
    "ZADD zs 5 a",
    "ZINCRBY zs 2.5 b",
    "ZREM zs c",
    "DEL s3 nosuch",
    "INCRBY h1 1",
    "INCRBY s1 x",
    "HSET big f0 v0",
];

/// The reads that compare the two databases afterwards, per key.
fn reads(key: &str) -> Vec<String> {
    vec![
        format!("TYPE {key}"),
        format!("OBJECT ENCODING {key}"),
        format!("PTTL {key}"),
    ]
}

fn value_read(key: &str, kind: &Frame) -> Option<String> {
    let k = match kind {
        Frame::Simple(b) => String::from_utf8_lossy(b).into_owned(),
        _ => return None,
    };
    Some(match k.as_str() {
        "string" => format!("GET {key}"),
        "hash" => format!("HGETALL {key}"),
        "list" => format!("LRANGE {key} 0 -1"),
        "set" => format!("SMEMBERS {key}"),
        "zset" => format!("ZRANGE {key} 0 -1 WITHSCORES"),
        _ => return None,
    })
}

const KEYS: &[&str] = &[
    "s1", "s2", "s3", "n1", "f1", "h1", "l1", "z9", "st", "zs", "big", "nosuch",
];

/// Every observable of `key` in `d`.
async fn state(d: &Db, key: &str) -> Vec<Frame> {
    let mut out = Vec::new();
    for r in reads(key) {
        out.push(resp(d, &r).await);
    }
    if let Some(v) = value_read(key, &out[0]) {
        let mut f = resp(d, &v).await;
        // Sets come back in no fixed order.
        if let Frame::Array(xs) = &mut f
            && v.starts_with("SMEMBERS")
        {
            xs.sort_by_key(|x| format!("{x:?}"));
        }
        out.push(f);
    }
    out
}

/// A batch of `T`'s keys in `txn`, waiting as the Redis path waits.
fn batch(txn: &mut sprig_engine::txn::Txn) -> SessionBatch<'_> {
    SessionBatch::new(txn, T, LockRequest::write())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn commands_in_a_transaction_leave_what_batches_leave() {
    let (engine, _unit, backend) = open("same");
    let plain = backend.placed_db(T, 0, true).unwrap();
    let txd = backend.placed_db(T, 1, true).unwrap();
    // Many fields: the hash goes past the inline encoding.
    let mut grow = vec!["HSET".to_owned(), "big".to_owned()];
    for i in 0..200 {
        grow.push(format!("f{i}"));
        grow.push(format!("value-{i}"));
    }
    let grow = grow.join(" ");
    let mut all: Vec<String> = WRITES.iter().map(|s| (*s).to_owned()).collect();
    all.push(grow);

    let mut want = Vec::new();
    for w in &all {
        want.push(resp(&plain, w).await);
    }
    let mut txn = engine.begin(TxnOptions::mysql()).unwrap();
    let mut got = Vec::new();
    let mut held = Vec::new();
    for w in &all {
        let c = cmd(w);
        let mut b = batch(&mut txn);
        let (f, h) = txd.run_in(&mut b, &c, false).await.unwrap();
        got.push(f);
        held.push(h);
    }
    assert_eq!(got, want, "replies differ");
    // Not visible to the Redis path before the commit.
    let mut other = engine.begin(TxnOptions::mysql()).unwrap();
    assert_eq!(other.read_current(&txd.space().meta(b"s1")).unwrap(), None);
    drop(other);
    txn.commit().unwrap().wait_async().await.unwrap();
    drop(held);
    for k in KEYS {
        assert_eq!(
            state(&txd, k).await,
            state(&plain, k).await,
            "key {k} differs after the commit"
        );
    }
    // Counts the SQL tables read: one per key, elements per key.
    assert_eq!(resp(&txd, "DBSIZE").await, resp(&plain, "DBSIZE").await);
    // f0 came first in WRITES, then f0..f199.
    assert_eq!(resp(&txd, "HLEN big").await, Frame::Integer(200));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rollback_leaves_nothing() {
    let (engine, _unit, backend) = open("rollback");
    let d = backend.placed_db(T, 0, true).unwrap();
    assert_eq!(resp(&d, "SET keep 1").await, Frame::ok());
    let mut txn = engine.begin(TxnOptions::mysql()).unwrap();
    for w in ["SET a 1", "HSET h f v", "INCRBY keep 10", "DEL keep"] {
        let c = cmd(w);
        let mut b = batch(&mut txn);
        let (f, h) = d.run_in(&mut b, &c, false).await.unwrap();
        assert!(!f.is_error(), "{w}: {f:?}");
        drop(h);
    }
    drop(txn);
    assert_eq!(resp(&d, "EXISTS a h").await, Frame::Integer(0));
    assert_eq!(resp(&d, "GET keep").await, Frame::Bulk(Bytes::from("1")));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_watch_during_the_transaction_fails_its_exec_and_writers_wait() {
    let (engine, _unit, backend) = open("watch");
    let d = backend.placed_db(T, 0, true).unwrap();
    assert_eq!(resp(&d, "SET w 1").await, Frame::ok());
    let mut txn = engine.begin(TxnOptions::mysql()).unwrap();
    let c = cmd("SET w 2");
    let mut b = batch(&mut txn);
    let (f, held) = d.run_in(&mut b, &c, false).await.unwrap();
    assert_eq!(f, Frame::ok());
    // WATCH while the write is in flight: its EXEC fails.
    let watched = d.watch(&[Bytes::from("w")]).await;
    // A Redis write of the held key waits for the transaction.
    let d2 = Arc::clone(&d);
    let writer = tokio::spawn(async move { resp(&d2, "SET w 3").await });
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!writer.is_finished(), "a write didn't wait for the key");
    txn.commit().unwrap().wait_async().await.unwrap();
    drop(held);
    assert_eq!(writer.await.unwrap(), Frame::ok());
    let set = cmd("SET w 4");
    assert_eq!(d.exec(&[&set[..]], &watched, false).await, None);
    assert_eq!(resp(&d, "GET w").await, Frame::Bulk(Bytes::from("3")));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn namespace_writes_carry_versions_and_refused_commands_change_nothing() {
    let (engine, _unit, backend) = open("ns");
    let object = sprig_redis_engine::kvdir::NAMESPACE_BASE;
    let ns = backend.namespace_db(T, object).unwrap();
    let mut txn = engine.begin(TxnOptions::mysql()).unwrap();
    for w in ["SET k v", "FLUSHDB", "BLPOP k 1", "SELECT 2"] {
        let c = cmd(w);
        let mut b = batch(&mut txn);
        let (f, h) = ns.run_in(&mut b, &c, false).await.unwrap();
        assert_eq!(f.is_error(), w != "SET k v", "{w}: {f:?}");
        drop(h);
    }
    txn.commit().unwrap().wait_async().await.unwrap();
    let e = ns.kv_get(b"k").await.unwrap().unwrap();
    assert_eq!(&e.value[..], b"v");
    assert!(e.version > 0, "no version stamped");
    let v1 = e.version;
    let mut txn = engine.begin(TxnOptions::mysql()).unwrap();
    let c = cmd("SET k w");
    let mut b = batch(&mut txn);
    drop(ns.run_in(&mut b, &c, false).await.unwrap());
    txn.commit().unwrap().wait_async().await.unwrap();
    // Versions are opaque (random): a new write renews it.
    assert_ne!(ns.kv_get(b"k").await.unwrap().unwrap().version, v1);
}
