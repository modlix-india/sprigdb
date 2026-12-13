//! A/B (SE2226): another tenant's reads and writes while a dropped
//! tenant's range is compacted (`SortedStore::compact_range`, the shred's
//! step 2), against the same window with no compaction. Ten interleaved
//! pairs (the order alternates) and a base-vs-base control (idle vs idle)
//! on the same engine; ratios are shred / idle ops per second.
//!
//! ```sh
//! cargo test --release -p sprig-engine --test compact_range_ab -- --ignored --nocapture
//! ```
//! `SPRIG_AB_PAIRS` (10), `SPRIG_AB_DROP_ROWS` (300000 rows of 400 bytes),
//! `SPRIG_AB_SECS` (6), `SPRIG_AB_THREADS` (8).

#![allow(
    clippy::unwrap_used,
    clippy::print_stdout,
    clippy::cast_precision_loss,
    clippy::many_single_char_names
)]

mod txn_common;

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use sprig_engine::keys::{self, KeyPrefix, kind};
use sprig_engine::log::{Payload, SyncMode};
use sprig_engine::store::Cf;
use sprig_engine::txn::{ReadMode, TxnOptions};
use sprig_engine::{Durability, Engine, StoreKind, UnitId};
use txn_common::{Dir, engine_cfg};

const DROPPED: u64 = 61;
const KEPT: u64 = 62;
const KEPT_ROWS: u32 = 100_000;

fn env(k: &str, d: u64) -> u64 {
    std::env::var(k)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(d)
}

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

fn propose(e: &Engine, unit: u64, p: Payload) {
    e.consensus()
        .propose(UnitId(unit), p.into_bytes(), Durability::Local)
        .and_then(|t| t.wait_applied())
        .unwrap();
}

fn clear(e: &Engine, tenant: u64) {
    let r = keys::tenant_range(tenant);
    let mut p = Payload::new();
    p.delete_range(Cf::Data, &r.start, r.end.as_deref().unwrap_or_default());
    propose(e, tenant, p);
}

/// The dropped tenant's rows, written and flushed to files (outside the
/// measured window).
fn load(e: &Engine, rows: u64) {
    clear(e, DROPPED);
    e.store()
        .compact_range(Cf::Data, &keys::tenant_range(DROPPED))
        .unwrap();
    let v = vec![0x5Au8; 400];
    let mut p = Payload::new();
    for i in 0..u32::try_from(rows).unwrap() {
        p.put(Cf::Data, &key(DROPPED, i), &v);
        if i % 8192 == 8191 {
            propose(e, DROPPED, std::mem::replace(&mut p, Payload::new()));
        }
    }
    propose(e, DROPPED, p);
    e.store().flush_all().unwrap();
}

/// Ops per second of the kept tenant (a read and a write per op) over
/// `secs`, with the dropped tenant's range deleted and compacted meanwhile
/// when `shred`. Returns (ops/s, compaction ms).
fn window(e: &Engine, shred: bool, secs: u64, threads: u64) -> (f64, u128) {
    let stop = Arc::new(AtomicBool::new(false));
    let ops = Arc::new(AtomicU64::new(0));
    let mut hs = Vec::new();
    for t in 0..threads {
        let (e, stop, ops) = (e.clone(), Arc::clone(&stop), Arc::clone(&ops));
        hs.push(std::thread::spawn(move || {
            let mut x = t.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
            while !stop.load(Ordering::Relaxed) {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                let id = u32::try_from(x % u64::from(KEPT_ROWS)).unwrap();
                let mut txn = e.begin(TxnOptions::default()).unwrap();
                let _ = txn
                    .get(&key(KEPT, id), ReadMode::Snapshot)
                    .unwrap()
                    .expect_ready()
                    .unwrap();
                txn.put(key(KEPT, id), Bytes::from_static(b"kept-value-0123456789"))
                    .unwrap();
                if txn.commit().and_then(|c| c.wait()).is_ok() {
                    ops.fetch_add(1, Ordering::Relaxed);
                }
            }
        }));
    }
    let start = Instant::now();
    let mut compact_ms = 0;
    if shred {
        clear(e, DROPPED);
        let c = Instant::now();
        e.store()
            .compact_range(Cf::Data, &keys::tenant_range(DROPPED))
            .unwrap();
        compact_ms = c.elapsed().as_millis();
    }
    let left = Duration::from_secs(secs).saturating_sub(start.elapsed());
    std::thread::sleep(left);
    stop.store(true, Ordering::Relaxed);
    let el = start.elapsed().as_secs_f64();
    for h in hs {
        h.join().unwrap();
    }
    (ops.load(Ordering::Relaxed) as f64 / el, compact_ms)
}

fn stats(r: &mut [f64]) -> (f64, f64) {
    r.sort_by(f64::total_cmp);
    let med = r[r.len() / 2];
    let mean = r.iter().sum::<f64>() / r.len() as f64;
    let var = r.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / r.len() as f64;
    (med, var.sqrt())
}

#[test]
#[ignore = "A/B: run on a build VM, --release; see the header"]
fn another_tenant_while_a_dropped_tenant_is_compacted() {
    let pairs = env("SPRIG_AB_PAIRS", 10);
    let rows = env("SPRIG_AB_DROP_ROWS", 300_000);
    let secs = env("SPRIG_AB_SECS", 6);
    let threads = env("SPRIG_AB_THREADS", 8);
    let d = Dir::new("compact-ab");
    let mut c = engine_cfg(&d, StoreKind::Rocks, SyncMode::Off);
    c.budget.engine_mb = 512;
    let e = Engine::open(c).unwrap();
    for chunk in 0..(KEPT_ROWS / 1000) {
        let mut t = e.begin(TxnOptions::default()).unwrap();
        for i in 0..1000 {
            t.put(
                key(KEPT, chunk * 1000 + i),
                Bytes::from_static(b"kept-value-start"),
            )
            .unwrap();
        }
        t.commit().unwrap().wait().unwrap();
    }
    e.store().flush_all().unwrap();
    // A warm-up window.
    load(&e, rows);
    let _ = window(&e, false, secs, threads);
    let mut ratio = Vec::new();
    let mut control = Vec::new();
    let mut compact = Vec::new();
    for i in 0..pairs {
        let arm = |shred: bool| {
            load(&e, rows);
            window(&e, shred, secs, threads)
        };
        let (s, i_) = if i % 2 == 0 {
            let s = arm(true);
            (s, arm(false))
        } else {
            let i_ = arm(false);
            (arm(true), i_)
        };
        ratio.push(s.0 / i_.0);
        compact.push(s.1 as f64);
        let a = arm(false);
        let b = arm(false);
        control.push(if i % 2 == 0 { a.0 / b.0 } else { b.0 / a.0 });
        println!(
            "pair {i}: shred {:.0} ops/s (compaction {} ms), idle {:.0} ops/s, ratio {:.3}; control {:.0}/{:.0} = {:.3}",
            s.0,
            s.1,
            i_.0,
            s.0 / i_.0,
            a.0,
            b.0,
            control[control.len() - 1]
        );
    }
    let (rm, rs) = stats(&mut ratio);
    let (cm, cs) = stats(&mut control);
    let (km, _) = stats(&mut compact);
    println!(
        "RESULT shred/idle median {rm:.3} stdev {rs:.3}; control idle/idle median {cm:.3} stdev {cs:.3}; compaction median {km:.0} ms of {rows} rows x 400 B; {pairs} pairs, {threads} threads, {secs} s windows"
    );
}
