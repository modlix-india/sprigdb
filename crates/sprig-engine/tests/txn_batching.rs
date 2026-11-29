//! Commit batching at a unit's latch (SE980): many committers on one
//! unit, each woken with its own outcome; timestamps follow log order;
//! failures reach exactly the commits they belong to, with the same codes
//! as without batching.

#![allow(clippy::unwrap_used, missing_docs)]

mod txn_common;

use std::sync::{Arc, Barrier};
use std::time::Duration;

use sprig_engine::txn::{TxnOptions, UnitConfig};
use txn_common::{bed, errno, k, mem_bed_with, v};

/// Commits `per` rows from each of `threads` threads (each to keys of its
/// own), and returns every commit's (log index, commit timestamp, key,
/// value).
fn commit_many(b: &txn_common::Bed, threads: usize, per: usize) -> Vec<(u64, u64, String, String)> {
    let b = Arc::new(b.path.clone());
    let start = Arc::new(Barrier::new(threads));
    let hs: Vec<_> = (0..threads)
        .map(|t| {
            let (path, start) = (Arc::clone(&b), Arc::clone(&start));
            std::thread::spawn(move || {
                start.wait();
                let mut out = Vec::with_capacity(per);
                for i in 0..per {
                    let key = format!("t{t:03}-{i:05}");
                    let val = format!("v{t}-{i}");
                    let mut x =
                        sprig_engine::txn::Txn::begin_on((*path).clone(), TxnOptions::default());
                    x.put(k(&key), v(&val)).unwrap();
                    let c = x.commit().unwrap();
                    c.wait().unwrap();
                    out.push((c.durable_ticket().index(), c.cts().0, key, val));
                }
                out
            })
        })
        .collect();
    hs.into_iter().flat_map(|h| h.join().unwrap()).collect()
}

fn check_order_and_reads(b: &txn_common::Bed, mut got: Vec<(u64, u64, String, String)>) {
    got.sort_by_key(|g| g.0);
    // One log entry per commit, and timestamps in the log's order.
    for w in got.windows(2) {
        assert!(w[0].0 < w[1].0, "two commits share log index {}", w[0].0);
        assert!(
            w[0].1 < w[1].1,
            "timestamp order differs from log order: index {} ts {} before index {} ts {}",
            w[0].0,
            w[0].1,
            w[1].0,
            w[1].1
        );
    }
    // Every acknowledged commit reads back with its own value.
    let mut r = b.begin(TxnOptions::default());
    for (_, _, key, val) in &got {
        assert_eq!(
            r.get_snapshot(&k(key)).unwrap().as_deref(),
            Some(val.as_bytes()),
            "{key}"
        );
    }
}

#[test]
fn batched_commits_keep_timestamps_in_log_order_and_each_reads_back() {
    let b = mem_bed_with(UnitConfig::default(), Duration::from_micros(300));
    b.shared().set_commit_batching(true);
    let got = commit_many(&b, 32, 150);
    assert_eq!(got.len(), 32 * 150);
    check_order_and_reads(&b, got);
}

#[test]
fn the_same_load_without_batching_keeps_the_same_order() {
    let b = mem_bed_with(UnitConfig::default(), Duration::from_micros(300));
    b.shared().set_commit_batching(false);
    let got = commit_many(&b, 32, 150);
    assert_eq!(got.len(), 32 * 150);
    check_order_and_reads(&b, got);
}

#[test]
fn a_lone_committer_commits_at_once() {
    let b = bed();
    b.shared().set_commit_batching(true);
    for i in 0..50 {
        let mut x = b.begin(TxnOptions::default());
        x.put(k(&format!("solo{i}")), v("x")).unwrap();
        x.commit().unwrap().wait().unwrap();
    }
    let mut r = b.begin(TxnOptions::default());
    assert_eq!(
        r.get_snapshot(&k("solo49")).unwrap().as_deref(),
        Some(&b"x"[..])
    );
}

/// Commits from `threads` threads after `crash` (a closed log refuses every
/// proposal), and the error number each got.
fn codes_after_crash(batching: bool, threads: usize) -> Vec<u16> {
    let b = mem_bed_with(UnitConfig::default(), Duration::ZERO);
    b.shared().set_commit_batching(batching);
    b.mem.as_ref().unwrap().crash();
    let path = Arc::new(b.path.clone());
    let start = Arc::new(Barrier::new(threads));
    let hs: Vec<_> = (0..threads)
        .map(|t| {
            let (path, start) = (Arc::clone(&path), Arc::clone(&start));
            std::thread::spawn(move || {
                start.wait();
                let mut x =
                    sprig_engine::txn::Txn::begin_on((*path).clone(), TxnOptions::default());
                x.put(k(&format!("c{t}")), v("x")).unwrap();
                match x.commit() {
                    Ok(c) => c.wait().map_or_else(|e| errno(&e), |()| 0),
                    Err(e) => errno(&e).max(1),
                }
            })
        })
        .collect();
    hs.into_iter().map(|h| h.join().unwrap()).collect()
}

#[test]
fn a_refused_proposal_fails_each_commit_with_the_code_it_had_without_batching() {
    let with = codes_after_crash(true, 24);
    let without = codes_after_crash(false, 24);
    assert!(
        with.iter().all(|c| *c != 0),
        "a commit succeeded on a closed log: {with:?}"
    );
    assert_eq!(with, without, "batching changed the errors");
}

/// Commits pending on a paused log, then a crash: every waiter fails, each
/// with the code it had without batching (the log's "lost" tickets and its
/// unknown outcomes stay apart, SE562).
fn codes_of_pending_at_crash(batching: bool, threads: usize) -> Vec<u16> {
    let b = mem_bed_with(UnitConfig::default(), Duration::ZERO);
    b.shared().set_commit_batching(batching);
    let mem = Arc::clone(b.mem.as_ref().unwrap());
    mem.pause();
    let path = Arc::new(b.path.clone());
    let hs: Vec<_> = (0..threads)
        .map(|t| {
            let path = Arc::clone(&path);
            std::thread::spawn(move || {
                let mut x =
                    sprig_engine::txn::Txn::begin_on((*path).clone(), TxnOptions::default());
                x.put(k(&format!("p{t}")), v("x")).unwrap();
                let c = x.commit().unwrap();
                c.wait().map_or_else(|e| errno(&e).max(1), |()| 0)
            })
        })
        .collect();
    // Every commit proposed (the paused log holds them), then the crash.
    std::thread::sleep(Duration::from_millis(300));
    mem.crash();
    let mut codes: Vec<u16> = hs.into_iter().map(|h| h.join().unwrap()).collect();
    codes.sort_unstable();
    codes
}

#[test]
fn commits_pending_at_a_crash_fail_with_the_codes_they_had_without_batching() {
    let with = codes_of_pending_at_crash(true, 24);
    let without = codes_of_pending_at_crash(false, 24);
    assert!(
        with.iter().all(|c| *c != 0),
        "a pending commit succeeded: {with:?}"
    );
    assert_eq!(with, without, "batching changed the errors");
}
