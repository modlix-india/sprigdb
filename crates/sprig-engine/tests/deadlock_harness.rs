//! Deadlocks across nodes, through an in-process harness (N2 M14 step 5,
//! SE43): two or three engines' transaction states in one process stand for
//! nodes, and a transaction's lock on another node is a proxy in that
//! node's lock table carrying its [`GlobalTxn`], as the remote participant
//! (S2) will place it. A detector loop does what the gateway's
//! `DeadlockPeer` does: every period each node reports its full set of
//! edges, the detector confirms each cycle's edges with their nodes, and
//! sends the abort to the victim's coordinator and to where it waits. Any
//! message may be dropped.
//!
//! Checked: a cycle across two or three nodes answers 1213 within 200 ms
//! and the youngest transaction loses; with messages lost, a real cycle
//! still breaks and a transaction outside a cycle is never chosen.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::too_many_lines,
    clippy::missing_panics_doc,
    clippy::cast_possible_truncation,
    clippy::cast_precision_loss,
    clippy::cast_sign_loss,
    clippy::too_many_arguments,
    clippy::many_single_char_names
)]

mod txn_common;

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use bytes::Bytes;
use sprig_engine::locks::detector::{Detector, DetectorConfig};
use sprig_engine::locks::{Acquire, GlobalTxn, LockMode, TxnId, WaitOutcome};
use sprig_engine::txn::{LockRequest, TxnOptions};
use txn_common::{Bed, bed, errno, k};

/// Proxy ids live far above any transaction id a bed hands out.
const PROXY_BASE: TxnId = 1 << 48;

/// A proxy: (coordinator node, transaction) -> (node, proxy id).
type Proxy = ((usize, TxnId), (usize, TxnId));

struct Cluster {
    nodes: Vec<Bed>,
    /// Chance in 1,000 that any harness message (report, confirm, abort)
    /// is lost.
    loss_permille: AtomicU64,
    rng: AtomicU64,
    next_proxy: AtomicU64,
    /// Proxies each coordinator transaction holds: (coordinator node, txn)
    /// → [(node, proxy)].
    proxies: Mutex<Vec<Proxy>>,
    /// Victims the detector chose, with the cycle members at that moment.
    victims: Mutex<Vec<GlobalTxn>>,
    stop: AtomicBool,
}

impl Cluster {
    fn new(n: usize) -> Arc<Self> {
        let nodes: Vec<Bed> = (0..n).map(|_| bed()).collect();
        for (i, b) in nodes.iter().enumerate() {
            b.locks().set_node(i as u64 + 1);
        }
        Arc::new(Self {
            nodes,
            loss_permille: AtomicU64::new(0),
            rng: AtomicU64::new(0x9e37_79b9_7f4a_7c15),
            next_proxy: AtomicU64::new(PROXY_BASE),
            proxies: Mutex::new(Vec::new()),
            victims: Mutex::new(Vec::new()),
            stop: AtomicBool::new(false),
        })
    }

    /// Whether this message is lost.
    fn lost(&self) -> bool {
        let p = self.loss_permille.load(Ordering::Relaxed);
        if p == 0 {
            return false;
        }
        // xorshift64*
        let mut x = self.rng.load(Ordering::Relaxed);
        loop {
            let mut y = x;
            y ^= y >> 12;
            y ^= y << 25;
            y ^= y >> 27;
            match self
                .rng
                .compare_exchange(x, y, Ordering::Relaxed, Ordering::Relaxed)
            {
                Ok(_) => return (y.wrapping_mul(0x2545_f491_4f6c_dd1d) >> 32) % 1_000 < p,
                Err(cur) => x = cur,
            }
        }
    }

    /// Takes an exclusive lock on `key` on node `target` for the
    /// transaction `txn` coordinated on node `home`, through a proxy (S2's
    /// remote lock). Ok when granted; Err(1213) when the wait ended in a
    /// deadlock, Err(1205) when it timed out.
    fn remote_lock(&self, home: usize, txn: TxnId, target: usize, key: &Bytes) -> Result<(), u16> {
        let coord = self.nodes[home].locks();
        coord.mark_distributed(txn, None);
        let g = coord.global(txn);
        let proxy = self.next_proxy.fetch_add(1, Ordering::Relaxed);
        let locks = self.nodes[target].locks().clone();
        locks.mark_distributed(proxy, Some(g));
        self.proxies
            .lock()
            .unwrap()
            .push(((home, txn), (target, proxy)));
        let writes = Arc::new(AtomicUsize::new(0));
        match locks.acquire(proxy, &writes, key, LockMode::Exclusive, true, true) {
            Acquire::Granted { .. } => Ok(()),
            Acquire::Wait(w) => match w.wait_blocking(Some(Duration::from_secs(10))) {
                WaitOutcome::Granted => Ok(()),
                WaitOutcome::Deadlock => Err(1213),
                WaitOutcome::TimedOut => Err(1205),
                WaitOutcome::Interrupted(_) => Err(1317),
            },
            Acquire::Deadlock => Err(1213),
            other => panic!("unexpected {other:?}"),
        }
    }

    /// Releases every proxy of `txn` (S2's resolve, at commit or abort).
    fn release_proxies(&self, home: usize, txn: TxnId) {
        let mut ps = self.proxies.lock().unwrap();
        ps.retain(|((h, t), (node, proxy))| {
            if *h == home && *t == txn {
                self.nodes[*node].locks().release_all(*proxy);
                false
            } else {
                true
            }
        });
    }

    fn now_ms() -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64
    }

    /// The detector loop (the gateway's `DeadlockPeer` in one thread).
    fn run_detector(self: &Arc<Self>) -> thread::JoinHandle<()> {
        let c = self.clone();
        thread::spawn(move || {
            let cfg = DetectorConfig::default();
            let mut det = Detector::new(cfg);
            let mut epoch = 0u64;
            let age = Duration::from_millis(cfg.period_ms);
            while !c.stop.load(Ordering::Relaxed) {
                epoch += 1;
                for (i, b) in c.nodes.iter().enumerate() {
                    let edges = b.locks().remote_edges(age);
                    if !c.lost() {
                        det.report(i as u64 + 1, epoch, edges, Self::now_ms());
                    }
                }
                let aborts = det.resolve(Self::now_ms(), |e| {
                    !c.lost()
                        && c.nodes[node_index(e.node)]
                            .locks()
                            .confirm_wait(&e.waiter, &e.holder)
                });
                for a in aborts {
                    c.victims.lock().unwrap().push(a.victim);
                    for n in a.abort_nodes() {
                        if !c.lost() {
                            c.nodes[node_index(n)].locks().abort_cross_node(&a.victim);
                        }
                    }
                }
                thread::sleep(Duration::from_millis(cfg.period_ms));
            }
        })
    }
}

/// A node's index in [`Cluster::nodes`] from its id.
fn node_index(node: u64) -> usize {
    usize::try_from(node - 1).unwrap()
}

/// What one scripted transaction saw.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Outcome {
    Committed,
    /// 1213, and how long its last wait had lasted when it ended.
    Deadlock(Duration),
    Other(u16),
}

/// One transaction coordinated on `home`: locks `first` (on `home`), waits
/// at the barrier, then locks `second` on node `target` (through a proxy
/// when `target != home`), then holds for `hold` and commits. A 1213 rolls
/// it back and releases its proxies.
fn script(
    c: &Arc<Cluster>,
    home: usize,
    first: &'static str,
    target: usize,
    second: &'static str,
    gate: &Arc<Barrier>,
    hold: Duration,
    stagger: Duration,
) -> thread::JoinHandle<(GlobalTxn, Outcome)> {
    let c = c.clone();
    let gate = gate.clone();
    thread::spawn(move || {
        thread::sleep(stagger);
        let mut t = c.nodes[home].begin(TxnOptions::mariadb());
        t.lock_blocking(&k(first), LockRequest::for_update())
            .unwrap();
        let me = c.nodes[home].locks().global(t.id());
        gate.wait();
        let started = Instant::now();
        let got = if target == home {
            t.lock_blocking(&k(second), LockRequest::for_update())
                .map(|_| ())
                .map_err(|e| errno(&e))
        } else {
            c.remote_lock(home, t.id(), target, &k(second))
        };
        let waited = started.elapsed();
        let out = match got {
            Ok(()) => {
                // A doomed coordinator learns it here.
                match t.lock_blocking(&k(first), LockRequest::for_update()) {
                    Err(e) if errno(&e) == 1213 => {
                        c.release_proxies(home, t.id());
                        return (me, Outcome::Deadlock(waited));
                    }
                    Err(e) => panic!("{e}"),
                    Ok(_) => {}
                }
                thread::sleep(hold);
                let id = t.id();
                t.commit().unwrap().wait().unwrap();
                c.release_proxies(home, id);
                Outcome::Committed
            }
            Err(1213) => {
                let id = t.id();
                t.rollback();
                c.release_proxies(home, id);
                Outcome::Deadlock(waited)
            }
            Err(e) => {
                let id = t.id();
                t.rollback();
                c.release_proxies(home, id);
                Outcome::Other(e)
            }
        };
        (me, out)
    })
}

fn finish(c: &Arc<Cluster>, det: thread::JoinHandle<()>) {
    c.stop.store(true, Ordering::Relaxed);
    det.join().unwrap();
    for (i, b) in c.nodes.iter().enumerate() {
        assert_eq!(b.locks().key_count(), 0, "node {} leaked locks", i + 1);
    }
}

/// AB/BA across nodes 1 and 2: returns (older, younger) outcomes.
fn two_node_cycle(c: &Arc<Cluster>, n: usize) -> ((GlobalTxn, Outcome), (GlobalTxn, Outcome)) {
    let a: &'static str = Box::leak(format!("a{n}").into_boxed_str());
    let b: &'static str = Box::leak(format!("b{n}").into_boxed_str());
    let gate = Arc::new(Barrier::new(2));
    let older = script(c, 0, a, 1, b, &gate, Duration::ZERO, Duration::ZERO);
    // Start a few milliseconds later: the younger, by start time.
    let younger = script(
        c,
        1,
        b,
        0,
        a,
        &gate,
        Duration::ZERO,
        Duration::from_millis(3),
    );
    (older.join().unwrap(), younger.join().unwrap())
}

#[test]
fn a_two_node_cycle_answers_1213_within_200_ms_and_the_youngest_loses() {
    let c = Cluster::new(2);
    let det = c.run_detector();
    let ((og, o), (yg, y)) = two_node_cycle(&c, 0);
    assert!(yg.younger_than(&og));
    assert_eq!(o, Outcome::Committed, "the older one goes on");
    let Outcome::Deadlock(waited) = y else {
        panic!("the younger should lose: {y:?}");
    };
    assert!(waited < Duration::from_millis(200), "1213 after {waited:?}");
    assert_eq!(*c.victims.lock().unwrap(), vec![yg]);
    finish(&c, det);
}

#[test]
fn a_three_node_cycle_is_broken_once() {
    let c = Cluster::new(3);
    let det = c.run_detector();
    let gate = Arc::new(Barrier::new(3));
    // T1 (node 1) holds a, waits for b on node 2; T2 (node 2) holds b,
    // waits for c on node 3; T3 (node 3) holds c, waits for a on node 1.
    let t1 = script(&c, 0, "a", 1, "b", &gate, Duration::ZERO, Duration::ZERO);
    let t2 = script(
        &c,
        1,
        "b",
        2,
        "c",
        &gate,
        Duration::ZERO,
        Duration::from_millis(3),
    );
    let t3 = script(
        &c,
        2,
        "c",
        0,
        "a",
        &gate,
        Duration::ZERO,
        Duration::from_millis(6),
    );
    let outs = [t1.join().unwrap(), t2.join().unwrap(), t3.join().unwrap()];
    let losers: Vec<_> = outs
        .iter()
        .filter(|(_, o)| matches!(o, Outcome::Deadlock(_)))
        .collect();
    assert_eq!(losers.len(), 1, "{outs:?}");
    assert_eq!(losers[0].0, outs[2].0, "the youngest loses");
    if let Outcome::Deadlock(w) = losers[0].1 {
        assert!(w < Duration::from_millis(200), "1213 after {w:?}");
    }
    assert_eq!(c.victims.lock().unwrap().len(), 1);
    finish(&c, det);
}

#[test]
fn with_messages_lost_a_real_cycle_still_breaks() {
    let c = Cluster::new(2);
    c.loss_permille.store(300, Ordering::Relaxed);
    let det = c.run_detector();
    let ((_, o), (_, y)) = two_node_cycle(&c, 1);
    assert_eq!(o, Outcome::Committed);
    let Outcome::Deadlock(waited) = y else {
        panic!("{y:?}");
    };
    // Each lost report, confirm or abort costs a period; it still ends long
    // before the 10 s backstop.
    assert!(waited < Duration::from_secs(2), "1213 after {waited:?}");
    finish(&c, det);
}

#[test]
fn with_messages_lost_a_chain_never_loses_a_transaction() {
    let c = Cluster::new(3);
    c.loss_permille.store(300, Ordering::Relaxed);
    let det = c.run_detector();
    for n in 0..5 {
        let x: &'static str = Box::leak(format!("x{n}").into_boxed_str());
        let y: &'static str = Box::leak(format!("y{n}").into_boxed_str());
        let z: &'static str = Box::leak(format!("z{n}").into_boxed_str());
        let gate = Arc::new(Barrier::new(2));
        // T1 (node 1) holds x, waits for y on node 2, held by T2, which
        // holds y and z (both on node 2) for 400 ms and commits. A chain,
        // with waits across nodes, but no cycle.
        let t2 = script(
            &c,
            1,
            y,
            1,
            z,
            &gate,
            Duration::from_millis(400),
            Duration::ZERO,
        );
        let t1 = script(
            &c,
            0,
            x,
            1,
            y,
            &gate,
            Duration::ZERO,
            Duration::from_millis(3),
        );
        assert_eq!(t1.join().unwrap().1, Outcome::Committed);
        assert_eq!(t2.join().unwrap().1, Outcome::Committed);
    }
    assert!(c.victims.lock().unwrap().is_empty());
    finish(&c, det);
}

#[test]
fn many_cycles_answer_within_200_ms_at_the_99th_percentile() {
    let c = Cluster::new(2);
    let det = c.run_detector();
    let n = std::env::var("SPRIG_DEADLOCK_CYCLES")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(200usize);
    let mut lat = Vec::with_capacity(n);
    for i in 0..n {
        let ((_, o), (_, y)) = two_node_cycle(&c, 1_000 + i);
        assert_eq!(o, Outcome::Committed, "cycle {i}");
        let Outcome::Deadlock(w) = y else {
            panic!("cycle {i}: {y:?}");
        };
        lat.push(w);
    }
    lat.sort();
    let p50 = lat[lat.len() / 2];
    let p99 = lat[(lat.len() * 99) / 100 - 1];
    println!("cross-node 1213 over {n} cycles: p50 {p50:?}, p99 {p99:?}");
    assert!(p99 <= Duration::from_millis(200), "p99 {p99:?}");
    assert_eq!(c.victims.lock().unwrap().len(), n);
    finish(&c, det);
}

#[test]
fn a_wait_across_units_is_capped_at_10_s() {
    // The backstop: a transaction with a part on another node waits at
    // most 10 s under innodb_lock_wait_timeout (here 3,600 s).
    let c = Cluster::new(2);
    let holder_gate = Arc::new(Barrier::new(2));
    let c2 = c.clone();
    let hg = holder_gate.clone();
    let holder = thread::spawn(move || {
        let mut t = c2.nodes[0].begin(TxnOptions::mariadb());
        t.lock_blocking(&k("cap"), LockRequest::for_update())
            .unwrap();
        hg.wait();
        thread::sleep(Duration::from_secs(12));
        t.rollback();
    });
    holder_gate.wait();
    let mut opts = TxnOptions::mariadb();
    opts.lock_wait_timeout = Some(Duration::from_secs(3_600));
    let mut t = c.nodes[0].begin(opts);
    // It holds a lock on node 2 through a proxy.
    c.remote_lock(0, t.id(), 1, &k("far")).unwrap();
    let started = Instant::now();
    let e = t
        .lock_blocking(&k("cap"), LockRequest::for_update())
        .unwrap_err();
    let waited = started.elapsed();
    assert_eq!(errno(&e), 1205);
    assert!(
        waited >= Duration::from_secs(10) && waited < Duration::from_secs(11),
        "{waited:?}"
    );
    // Counted as a cycle no detector broke (the backstop's metric).
    assert_eq!(
        c.nodes[0]
            .locks()
            .stats
            .capped_timeouts
            .load(Ordering::Relaxed),
        1
    );
    let id = t.id();
    t.rollback();
    c.release_proxies(0, id);
    holder.join().unwrap();
}
