//! A read view on a replica that loses a unit's leadership (SE1611): three
//! engines over an in-process network, one tenant unit, transactions on the
//! unit's leader that read it, then read it again after the leader stepped
//! down. A step-down drops the unit's pending versions (proposed, not yet
//! applied here); a view that read the unit while it was led here must
//! never read it another way afterwards (the store's older copy, then the
//! newer one once the entry is applied): it ends with 1213 at its next
//! read, as a SERIALIZABLE transaction's locks do.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::missing_panics_doc,
    clippy::many_single_char_names,
    clippy::too_many_lines,
    clippy::cast_possible_truncation
)]

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use sprig_common::time::SystemClock;
use sprig_engine::keys::{KeyPrefix, kind};
use sprig_engine::log::SyncMode;
use sprig_engine::txn::{LockRequest, TxnOptions};
use sprig_engine::{Engine, EngineConfig, StoreKind, UnitId};
use sprig_raft::{EngineLogStore, EngineNode, EngineNodeOptions, MemNetwork, RaftConfig};

const TENANT: u64 = 6161;
const VOTERS: [u64; 3] = [1, 2, 3];
const WAIT: Duration = Duration::from_secs(20);

fn fast() -> RaftConfig {
    RaftConfig {
        tick: Duration::from_millis(10),
        lease: Duration::from_millis(90),
        lease_margin: Duration::from_millis(10),
        liveness_interval: Duration::from_millis(30),
        liveness_timeout: Duration::from_millis(150),
        static_voters: VOTERS.to_vec(),
        ..RaftConfig::default()
    }
}

fn key(tenant: u64, i: u64) -> Vec<u8> {
    let mut k = KeyPrefix {
        tenant,
        shard: 0,
        object: 1,
        kind: kind::PRIMARY,
        index: 0,
    }
    .to_vec();
    k.extend_from_slice(&i.to_be_bytes());
    k
}

struct Replica {
    engine: Engine,
    node: EngineNode,
    thread: Option<std::thread::JoinHandle<()>>,
}

struct Cluster {
    dir: PathBuf,
    net: Arc<MemNetwork>,
    replicas: BTreeMap<u64, Replica>,
}

fn until<T>(what: &str, mut f: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + WAIT;
    loop {
        if let Some(v) = f() {
            return v;
        }
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

impl Cluster {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("sprig-sd-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut c = Cluster {
            dir,
            net: MemNetwork::new(),
            replicas: BTreeMap::new(),
        };
        for id in VOTERS {
            c.start(id);
        }
        c
    }

    fn start(&mut self, id: u64) {
        let d = self.dir.join(format!("n{id}"));
        let mut cfg = EngineConfig::new(d.join("engine"));
        cfg.store = StoreKind::Rocks;
        cfg.checkpoint_interval = Duration::ZERO;
        cfg.log.sync = SyncMode::Off;
        cfg.replicated = true;
        let engine = Engine::open(cfg).unwrap();
        let store = EngineLogStore::open(d.join("raft"), SyncMode::Off, None).unwrap();
        let node = EngineNode::open(
            &engine,
            EngineNodeOptions {
                id,
                config: fast(),
                store,
                transport: self.net.transport(id),
                clock: Arc::new(SystemClock),
                seed: id,
                observer: None,
                inline_roles: false,
            },
        )
        .unwrap();
        self.net.register(node.node());
        let thread = Some(node.spawn().unwrap());
        self.replicas.insert(
            id,
            Replica {
                engine,
                node,
                thread,
            },
        );
    }

    fn kill(&mut self, id: u64) {
        let mut r = self.replicas.remove(&id).unwrap();
        self.net.unregister(id);
        r.node.close();
        if let Some(t) = r.thread.take() {
            t.join().unwrap();
        }
        drop(r);
    }

    fn engine(&self, id: u64) -> Engine {
        self.replicas[&id].engine.clone()
    }

    /// The replica leading `unit` for the engine (its leader epoch set).
    fn leader(&self, unit: UnitId) -> u64 {
        until("a leader", || {
            self.replicas
                .iter()
                .find(|(_, r)| r.engine.leader_epoch(unit) > 0)
                .map(|(id, _)| *id)
        })
    }

    /// Commits `k -> v` on the unit's leader, retrying across leader
    /// changes.
    fn put(&self, unit: UnitId, k: &[u8], v: &[u8]) {
        until("an acknowledged commit", || {
            let l = self.leader(unit);
            let e = &self.replicas[&l].engine;
            let mut t = e.begin(TxnOptions::default()).ok()?;
            t.put(k.to_vec(), Bytes::copy_from_slice(v)).ok()?;
            t.commit().ok()?.wait().ok()?;
            Some(())
        });
    }

    /// Waits until every replica has applied everything committed.
    fn converged(&self, unit: UnitId) {
        until("replicas to converge", || {
            let sums: Vec<_> = self
                .replicas
                .values()
                .map(|r| r.engine.unit_checksum(unit).unwrap())
                .collect();
            sums.windows(2).all(|w| w[0] == w[1]).then_some(())
        });
    }
}

impl Drop for Cluster {
    fn drop(&mut self) {
        let ids: Vec<u64> = self.replicas.keys().copied().collect();
        for id in ids {
            self.kill(id);
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn is_deadlock(e: &sprig_common::SprigError) -> bool {
    matches!(
        e.kind,
        sprig_common::ErrorKind::Standard { errno: 1213, .. }
    )
}

fn s(v: Option<&Bytes>) -> String {
    v.map_or_else(
        || "NULL".to_owned(),
        |b| String::from_utf8_lossy(b).into_owned(),
    )
}

/// Deterministic: the leader proposes a write its followers append but
/// whose acknowledgements never reach it (their links to it are cut one
/// way), so the write is pending on the leader. Views opened after it read
/// the unit, the leader is cut off and steps down, the others elect a
/// leader that commits the write, and the deposed leader learns of it only
/// once the cut heals. At REPEATABLE READ each view (v1 read the pending
/// write from the overlay; v2 read another row of the unit) ends with 1213
/// at its first read after the step-down, so it never reads the row two
/// ways; at SERIALIZABLE (locking reads) the view's locks are dropped with
/// the leadership, so it fails with 1213 too. Before SE1611, v1 read
/// 98, 100, 98 and v2 100, 98.
#[test]
fn a_view_reads_the_same_rows_across_a_step_down() {
    let c = Cluster::new("cut");
    let unit = Engine::unit_of_tenant(TENANT);
    c.replicas[&1].node.start_unit(unit, &VOTERS).unwrap();
    let ka = key(TENANT, 1);
    let kb = key(TENANT, 2);
    c.put(unit, &ka, b"100");
    c.put(unit, &kb, b"100");
    c.converged(unit);

    let mut attempt = 0;
    let (l, mut v1, mut v2, mut v3, a1_before, tw) = loop {
        attempt += 1;
        assert!(
            attempt <= 10,
            "never got the views open on the leader in time"
        );
        let l = c.leader(unit);
        let others: Vec<u64> = VOTERS.into_iter().filter(|id| *id != l).collect();
        let e = c.engine(l);
        for f in &others {
            c.net.set_cut(*f, l, true);
        }
        // The write: proposed, its locks released early, pending here.
        let mut w = e.begin(TxnOptions::default()).unwrap();
        w.put(ka.clone(), Bytes::from_static(b"98")).unwrap();
        let Ok(tw) = w.commit() else {
            for f in &others {
                c.net.set_cut(*f, l, false);
            }
            std::thread::sleep(Duration::from_millis(300));
            continue;
        };
        // Views opened after it (their read timestamps are above its), each
        // reading the unit while it is led here (the leader's lease holds).
        let mut v1 = e.begin(TxnOptions::mariadb()).unwrap();
        let mut v2 = e.begin(TxnOptions::mariadb()).unwrap();
        let mut ser = TxnOptions::mariadb();
        ser.isolation = sprig_engine::txn::Isolation::Serializable;
        let mut v3 = e.begin(ser).unwrap();
        let r1 = v1.get_snapshot(&ka);
        let r2 = v2.get_snapshot(&kb);
        let r3 = v3.lock_get_blocking(&Bytes::from(kb.clone()), LockRequest::for_share());
        match (r1, r2, r3) {
            (Ok(a1), Ok(b2), Ok(_)) => {
                assert_eq!(s(b2.as_ref()), "100");
                break (l, v1, v2, v3, a1, tw);
            }
            (r1, r2, r3) => {
                eprintln!(
                    "attempt {attempt}: a read on the leader failed (its lease ran out): \
                     {:?} {:?} {:?}",
                    r1.err(),
                    r2.err(),
                    r3.err().map(|e| e.to_string())
                );
                drop((v1, v2, v3));
                for f in &others {
                    c.net.set_cut(*f, l, false);
                }
                let _ = tw.wait();
                c.converged(unit);
                c.put(unit, &ka, b"100");
                c.converged(unit);
            }
        }
    };
    eprintln!(
        "leader n{l}: v1 read a = {} before the step-down (pending write)",
        s(a1_before.as_ref())
    );
    let others: Vec<u64> = VOTERS.into_iter().filter(|id| *id != l).collect();
    // The followers append the write, then the leader is cut off both ways.
    until("the followers to hold the write", || {
        let last = c.replicas[&l].node.node().status(unit.0)?.last_index;
        others
            .iter()
            .all(|f| {
                c.replicas[f]
                    .node
                    .node()
                    .status(unit.0)
                    .is_some_and(|st| st.last_index >= last)
            })
            .then_some(())
    });
    c.net.isolate(l, true);
    until("the leader to step down", || {
        (c.engine(l).leader_epoch(unit) == 0).then_some(())
    });
    // The others elect a leader, which commits the write in its term.
    let nl = until("a new leader holding the write", || {
        others.iter().copied().find(|f| {
            let e = c.engine(*f);
            e.leader_epoch(unit) > 0
                && e.begin(TxnOptions::default())
                    .and_then(|mut t| t.get_snapshot(&ka))
                    .ok()
                    .flatten()
                    .as_deref()
                    == Some(&b"98"[..])
        })
    });
    eprintln!("n{nl} leads now and holds a = 98; n{l} doesn't know yet");

    // Reads on the deposed leader while it can't hear the others.
    let mut seen1 = vec![("before", Ok(a1_before.clone()))];
    let mut seen2 = Vec::new();
    seen1.push(("cut off", v1.get_snapshot(&ka)));
    seen2.push(("cut off", v2.get_snapshot(&ka)));
    let r3 = v3.lock_get_blocking(&Bytes::from(ka.clone()), LockRequest::for_share());
    // The writer's outcome, and the reply gate of v1 (it read the pending
    // write): what a client would be told.
    // Heal; the deposed leader applies the write.
    c.net.isolate(l, false);
    for f in &others {
        c.net.set_cut(*f, l, false);
    }
    until("the deposed leader to apply the write", || {
        c.engine(l)
            .begin(TxnOptions::default())
            .and_then(|mut t| t.get_snapshot(&ka))
            .ok()
            .flatten()
            .filter(|v| v.as_ref() == b"98")
    });
    seen1.push(("healed", v1.get_snapshot(&ka)));
    seen2.push(("healed", v2.get_snapshot(&ka)));
    let tw_out = tw.wait();
    let gate1 = v1.reply_gate().wait();
    let fmt = |seen: &[(&str, sprig_common::Result<Option<Bytes>>)]| {
        seen.iter()
            .map(|(w, r)| match r {
                Ok(v) => format!("{w}: {}", s(v.as_ref())),
                Err(e) => format!("{w}: error {e}"),
            })
            .collect::<Vec<_>>()
            .join(", ")
    };
    eprintln!(
        "REPEATABLE READ v1 (read a first while led): {}\n\
         REPEATABLE READ v2 (read b first while led): {}\n\
         SERIALIZABLE v3 (share-locked b while led), then locking read of a: {:?}\n\
         writer: {:?}; v1's reply gate: {:?}",
        fmt(&seen1),
        fmt(&seen2),
        r3.as_ref().map(|_| ()).map_err(ToString::to_string),
        tw_out.as_ref().map_err(ToString::to_string),
        gate1.as_ref().map_err(ToString::to_string),
    );
    if let Err(e) = &r3 {
        assert!(is_deadlock(e), "SERIALIZABLE: {e}");
    }
    let values = |seen: &[(&str, sprig_common::Result<Option<Bytes>>)]| -> Vec<String> {
        let mut v: Vec<String> = seen
            .iter()
            .filter_map(|(_, r)| r.as_ref().ok().map(|v| s(v.as_ref())))
            .collect();
        v.dedup();
        v
    };
    // The step-down ends both views at their next read (SE1611): v1 read
    // the pending write from the overlay, v2 read the unit while it was led
    // here; a read the old leader could still serve may miss versions it
    // dropped.
    for (name, seen) in [("v1", &seen1), ("v2", &seen2)] {
        let after = seen.iter().find(|(w, _)| *w == "cut off").unwrap();
        match &after.1 {
            Err(e) => assert!(is_deadlock(e), "{name}: {e}"),
            Ok(v) => panic!("{name} read a as {} after the step-down", s(v.as_ref())),
        }
    }
    let v2s = values(&seen2);
    assert!(
        v2s.len() <= 1,
        "REPEATABLE READ: one view read row a as {v2s:?} ({})",
        fmt(&seen2)
    );
    let v1s = values(&seen1);
    assert!(
        v1s.len() <= 1,
        "REPEATABLE READ: one view read row a as {v1s:?} ({})",
        fmt(&seen1)
    );
}

/// Not deterministic (evidence of the window without any network fault):
/// transfers between two rows of the unit on its leader, readers on every
/// replica that read both rows twice in one view, a little apart, and
/// undrained leadership transfers between the replicas. Counts views whose
/// second read differs from their first. `SPRIG_SD_SECONDS` (default 20).
#[test]
#[ignore = "stress: cargo test -p sprig-raft --test stepdown_reads -- --ignored"]
fn views_on_a_leader_under_leadership_transfers() {
    let secs: u64 = std::env::var("SPRIG_SD_SECONDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(20);
    let c = Arc::new(Cluster::new("stress"));
    let unit = Engine::unit_of_tenant(TENANT + 1);
    c.replicas[&1].node.start_unit(unit, &VOTERS).unwrap();
    let keys: Vec<Vec<u8>> = (0..8).map(|i| key(TENANT + 1, i)).collect();
    for k in &keys {
        c.put(unit, k, b"1000");
    }
    c.converged(unit);
    let stop = Arc::new(AtomicBool::new(false));
    let views = Arc::new(AtomicU64::new(0));
    let bad = Arc::new(AtomicU64::new(0));
    let transfers = Arc::new(AtomicU64::new(0));
    let commits = Arc::new(AtomicU64::new(0));
    let mut threads = Vec::new();
    // Writers.
    for wi in 0..4u64 {
        let (c, stop, keys, commits) = (
            Arc::clone(&c),
            Arc::clone(&stop),
            keys.clone(),
            Arc::clone(&commits),
        );
        threads.push(std::thread::spawn(move || {
            let mut x = 0x9e37_79b9_7f4a_7c15u64 ^ wi;
            while !stop.load(Ordering::Relaxed) {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                let a = (x % 8) as usize;
                let b = ((x >> 8) % 8) as usize;
                if a == b {
                    continue;
                }
                let Some(l) = c
                    .replicas
                    .iter()
                    .find(|(_, r)| r.engine.leader_epoch(unit) > 0)
                    .map(|(id, _)| *id)
                else {
                    std::thread::sleep(Duration::from_millis(2));
                    continue;
                };
                let e = c.engine(l);
                let r: sprig_common::Result<()> = (|| {
                    let mut t = e.begin(TxnOptions::default())?;
                    let (lo, hi) = if keys[a] < keys[b] { (a, b) } else { (b, a) };
                    let mut vals = [0i64; 2];
                    for (j, i) in [lo, hi].into_iter().enumerate() {
                        let kb = Bytes::from(keys[i].clone());
                        let v = match t.lock_get_blocking(&kb, LockRequest::for_update())? {
                            sprig_engine::txn::Locked::Row(Some(v)) => v,
                            _ => Bytes::from_static(b"0"),
                        };
                        vals[j] = std::str::from_utf8(&v).unwrap().parse().unwrap();
                    }
                    vals[0] -= 1;
                    vals[1] += 1;
                    t.put(keys[lo].clone(), Bytes::from(vals[0].to_string()))?;
                    t.put(keys[hi].clone(), Bytes::from(vals[1].to_string()))?;
                    t.commit()?.wait()?;
                    Ok(())
                })();
                if r.is_ok() {
                    commits.fetch_add(1, Ordering::Relaxed);
                }
            }
        }));
    }
    // Readers: two reads of every row in one view, a little apart.
    for id in VOTERS {
        for _ in 0..2 {
            let (c, stop, keys, views, bad) = (
                Arc::clone(&c),
                Arc::clone(&stop),
                keys.clone(),
                Arc::clone(&views),
                Arc::clone(&bad),
            );
            threads.push(std::thread::spawn(move || {
                let e = c.engine(id);
                while !stop.load(Ordering::Relaxed) {
                    let Ok(mut t) = e.begin(TxnOptions::mariadb()) else {
                        continue;
                    };
                    let refs: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();
                    let Ok(first) = t.get_snapshot_many(&refs) else {
                        continue;
                    };
                    std::thread::sleep(Duration::from_millis(3));
                    let mut second = Vec::new();
                    let mut failed = false;
                    for k in &keys {
                        if let Ok(v) = t.get_snapshot(k) {
                            second.push(v);
                        } else {
                            failed = true;
                            break;
                        }
                    }
                    if failed {
                        continue;
                    }
                    views.fetch_add(1, Ordering::Relaxed);
                    if first != second {
                        let n = bad.fetch_add(1, Ordering::Relaxed);
                        if n < 5 {
                            let f: Vec<String> = first.iter().map(|v| s(v.as_ref())).collect();
                            let g: Vec<String> = second.iter().map(|v| s(v.as_ref())).collect();
                            eprintln!("n{id}: one view read {f:?} then {g:?}");
                        }
                    }
                }
            }));
        }
    }
    // Undrained leadership transfers.
    {
        let (c, stop, transfers) = (Arc::clone(&c), Arc::clone(&stop), Arc::clone(&transfers));
        threads.push(std::thread::spawn(move || {
            let mut to = 1u64;
            while !stop.load(Ordering::Relaxed) {
                std::thread::sleep(Duration::from_millis(40));
                let Some(l) = c
                    .replicas
                    .iter()
                    .find(|(_, r)| r.engine.leader_epoch(unit) > 0)
                    .map(|(id, _)| *id)
                else {
                    continue;
                };
                to = to % 3 + 1;
                if to == l {
                    to = to % 3 + 1;
                }
                if c.replicas[&l]
                    .node
                    .node()
                    .transfer_leader(unit.0, to)
                    .is_ok()
                {
                    transfers.fetch_add(1, Ordering::Relaxed);
                }
            }
        }));
    }
    std::thread::sleep(Duration::from_secs(secs));
    stop.store(true, Ordering::Relaxed);
    for t in threads {
        t.join().unwrap();
    }
    let (v, b) = (views.load(Ordering::Relaxed), bad.load(Ordering::Relaxed));
    eprintln!(
        "stress: {} commits, {} leadership transfers asked, {v} views checked, {b} read a row two ways",
        commits.load(Ordering::Relaxed),
        transfers.load(Ordering::Relaxed)
    );
    assert!(v > 0);
    assert_eq!(b, 0, "{b} of {v} views read a row two ways");
}
