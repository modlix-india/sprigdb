//! etcd's own `benchmark put` load, for comparing a replicated commit with
//! etcd's (M4's line, SE931): `clients` tasks share `conns` gRPC
//! connections to one endpoint (the leader), and each puts one key at a
//! time (sequential 8-byte keys, `val_size`-byte values) for `seconds`, as
//! `benchmark --conns=<conns> --clients=<clients> put --key-size=8
//! --sequential-keys --val-size=<val_size>` does.
//!
//! ```text
//! etcd_put_bench <endpoint> <clients> <conns> <seconds> [val_size]
//! ```
//!
//! Prints one JSON line like `repl_bench`'s: puts per second and put
//! latency p50/p99 (ms).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::print_stdout,
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    missing_docs
)]

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    assert!(
        args.len() >= 5,
        "usage: etcd_put_bench <endpoint> <clients> <conns> <seconds> [val_size]"
    );
    let endpoint = args[1].clone();
    let clients: u64 = args[2].parse().unwrap();
    let conns: u64 = args[3].parse::<u64>().unwrap().clamp(1, clients.max(1));
    let secs: f64 = args[4].parse().unwrap();
    let val_size: usize = args.get(5).map_or(128, |v| v.parse().unwrap());
    let mut kvs = Vec::new();
    for _ in 0..conns {
        let c = etcd_client::Client::connect([endpoint.as_str()], None)
            .await
            .expect("connect");
        kvs.push(c.kv_client());
    }
    let value = vec![b'x'; val_size];
    let next = Arc::new(AtomicU64::new(0));
    let errors = Arc::new(AtomicU64::new(0));
    let end = Instant::now() + Duration::from_secs_f64(secs);
    let mut tasks = Vec::new();
    for c in 0..clients {
        let mut kv = kvs[(c % conns) as usize].clone();
        let (value, next, errors) = (value.clone(), Arc::clone(&next), Arc::clone(&errors));
        tasks.push(tokio::spawn(async move {
            let mut mine = Vec::new();
            while Instant::now() < end {
                let k = next.fetch_add(1, Ordering::Relaxed);
                let key = format!("{k:08}");
                let t0 = Instant::now();
                match kv.put(key.into_bytes(), value.clone(), None).await {
                    Ok(_) => mine.push(t0.elapsed().as_secs_f64() * 1000.0),
                    Err(_) => {
                        errors.fetch_add(1, Ordering::Relaxed);
                    }
                }
            }
            mine
        }));
    }
    let mut l = Vec::new();
    for t in tasks {
        l.extend(t.await.unwrap());
    }
    l.sort_by(f64::total_cmp);
    let p = |q: f64| {
        l.get(((l.len() as f64 * q) as usize).min(l.len().saturating_sub(1)))
            .copied()
            .unwrap_or(0.0)
    };
    println!(
        "{{\"clients\": {clients}, \"conns\": {conns}, \"ops\": {}, \"ops_per_s\": {:.1}, \"p50_ms\": {:.3}, \"p99_ms\": {:.3}, \"errors\": {}}}",
        l.len(),
        l.len() as f64 / secs,
        p(0.5),
        p(0.99),
        errors.load(Ordering::Relaxed)
    );
}
