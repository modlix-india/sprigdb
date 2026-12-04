//! One-node lock-heavy throughput, for A/B runs of changes to the lock
//! table (N2 M14's gate: within 1% on one node).
//!
//! - `table`: threads take and release record locks straight on a lock
//!   table: each "transaction" takes `locks` exclusive locks on keys of its
//!   own and one shared lock on a key every thread shares, then releases
//!   everything.
//! - `txn`: the same shape through engine transactions on the in-memory
//!   store (`SELECT ... FOR UPDATE` of `locks` rows, one write, commit).
//!
//! `cargo run --release -p sprig-engine --example lock_bench -- <table|txn> [threads] [seconds] [locks]`
//!
//! Prints one line: `mode threads secs locks txns_per_sec`.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::print_stdout,
    clippy::cast_precision_loss,
    missing_docs
)]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use sprig_engine::locks::{Acquire, LockMode, LockTable};
use sprig_engine::txn::{LockRequest, TxnOptions};
use sprig_engine::{Engine, EngineConfig, StoreKind};

fn key(thread: usize, i: usize) -> Bytes {
    Bytes::from(format!("t{thread:03}/k{i:05}"))
}

fn table_mode(threads: usize, secs: u64, locks: usize) -> f64 {
    let t = Arc::new(LockTable::default());
    let stop = Arc::new(AtomicBool::new(false));
    let done = Arc::new(AtomicU64::new(0));
    let next = Arc::new(AtomicU64::new(1));
    let shared = Bytes::from_static(b"shared");
    let hs: Vec<_> = (0..threads)
        .map(|th| {
            let (t, stop, done, next, shared) = (
                t.clone(),
                stop.clone(),
                done.clone(),
                next.clone(),
                shared.clone(),
            );
            let keys: Vec<Bytes> = (0..locks).map(|i| key(th, i)).collect();
            std::thread::spawn(move || {
                let w = Arc::new(AtomicUsize::new(0));
                while !stop.load(Ordering::Relaxed) {
                    let id = next.fetch_add(1, Ordering::Relaxed);
                    for k in &keys {
                        let got = t.acquire(id, &w, k, LockMode::Exclusive, true, true);
                        assert!(matches!(got, Acquire::Granted { .. }));
                    }
                    let got = t.acquire(id, &w, &shared, LockMode::Shared, true, true);
                    assert!(matches!(got, Acquire::Granted { .. }));
                    t.release_all(id);
                    done.fetch_add(1, Ordering::Relaxed);
                }
            })
        })
        .collect();
    let start = Instant::now();
    std::thread::sleep(Duration::from_secs(secs));
    stop.store(true, Ordering::Relaxed);
    for h in hs {
        h.join().unwrap();
    }
    done.load(Ordering::Relaxed) as f64 / start.elapsed().as_secs_f64()
}

fn txn_mode(threads: usize, secs: u64, locks: usize) -> f64 {
    let dir = std::env::temp_dir().join(format!("sprig-lock-bench-{}", std::process::id()));
    let mut c = EngineConfig::new(&dir);
    c.store = StoreKind::Mem;
    c.checkpoint_interval = Duration::ZERO;
    let e = Engine::open(c).unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let done = Arc::new(AtomicU64::new(0));
    let hs: Vec<_> = (0..threads)
        .map(|th| {
            let (e, stop, done) = (e.clone(), stop.clone(), done.clone());
            let keys: Vec<Bytes> = (0..locks).map(|i| key(th, i)).collect();
            std::thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    let mut t = e.begin(TxnOptions::mariadb()).unwrap();
                    for k in &keys {
                        t.lock_blocking(k, LockRequest::for_update()).unwrap();
                    }
                    t.put(keys[0].to_vec(), Bytes::from_static(b"v")).unwrap();
                    t.commit().unwrap().wait().unwrap();
                    done.fetch_add(1, Ordering::Relaxed);
                }
            })
        })
        .collect();
    let start = Instant::now();
    std::thread::sleep(Duration::from_secs(secs));
    stop.store(true, Ordering::Relaxed);
    for h in hs {
        h.join().unwrap();
    }
    let rate = done.load(Ordering::Relaxed) as f64 / start.elapsed().as_secs_f64();
    drop(e);
    let _ = std::fs::remove_dir_all(&dir);
    rate
}

fn main() {
    let mut args = std::env::args().skip(1);
    let mode = args.next().unwrap_or_else(|| "table".into());
    let threads: usize = args.next().and_then(|a| a.parse().ok()).unwrap_or(8);
    let secs: u64 = args.next().and_then(|a| a.parse().ok()).unwrap_or(10);
    let locks: usize = args.next().and_then(|a| a.parse().ok()).unwrap_or(20);
    let rate = match mode.as_str() {
        "txn" => txn_mode(threads, secs, locks),
        _ => table_mode(threads, secs, locks),
    };
    println!("{mode} {threads} {secs} {locks} {rate:.0}");
}
