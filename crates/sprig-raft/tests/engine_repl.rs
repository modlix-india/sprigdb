//! The engine committing through Raft: three engines (RocksDB stores on
//! disk), each with its Raft node, over an in-process network. A tenant
//! unit has three voters; commits on its leader reach every replica's
//! store; a killed leader is replaced and, restarted, catches up.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::missing_panics_doc,
    clippy::many_single_char_names
)]

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use sprig_common::time::SystemClock;
use sprig_engine::keys::{KeyPrefix, kind};
use sprig_engine::log::SyncMode;
use sprig_engine::txn::{CrossFault, CrossStage, TxnOptions};
use sprig_engine::{Engine, EngineConfig, StoreKind, UnitId};
use sprig_raft::{
    EngineLogStore, EngineNode, EngineNodeOptions, MemNetwork, RaftConfig, UnitBytes,
};

const TENANT: u64 = 4242;
const VOTERS: [u64; 3] = [1, 2, 3];
const WAIT: Duration = Duration::from_secs(15);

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

/// [`fast`] with a leader that stays put under load: 1 s elections and
/// liveness. The snapshot-path tests count what one leader built and sent;
/// on a loaded host `fast`'s 100 ms elections moved the leader mid-copy and
/// a second leader built or sent the snapshot again (SE2346).
fn steady() -> RaftConfig {
    RaftConfig {
        election_ticks: 100,
        liveness_timeout: Duration::from_secs(1),
        ..fast()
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
    /// Each node's Raft settings.
    config: fn(u64) -> RaftConfig,
}

/// How long one XA test may run (the bank: its own length on top), so a
/// deadlock fails fast with a message instead of hanging the run (SE2355:
/// one hung for over 25 minutes).
const XA_TEST_LIMIT: Duration = Duration::from_secs(120);

/// Runs `body` on its own thread and fails if it hasn't finished within
/// `limit` (a deadlock or a hung wait); its panic is the test's.
fn within(limit: Duration, what: &str, body: impl FnOnce() + Send + 'static) {
    let (tx, rx) = std::sync::mpsc::channel();
    let h = std::thread::Builder::new()
        .name(what.to_owned())
        .spawn(move || {
            body();
            let _ = tx.send(());
        })
        .unwrap();
    match rx.recv_timeout(limit) {
        Ok(()) => h.join().unwrap(),
        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => {
            if let Err(p) = h.join() {
                std::panic::resume_unwind(p);
            }
        }
        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
            panic!("{what} did not finish within {limit:?}: a deadlock or a hung wait");
        }
    }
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
        Self::with_config(name, |_| fast())
    }

    /// [`Cluster::new`] with Raft settings chosen per node.
    fn with_config(name: &str, config: fn(u64) -> RaftConfig) -> Self {
        let dir = std::env::temp_dir().join(format!("sprig-repl-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut c = Cluster {
            dir,
            net: MemNetwork::new(),
            replicas: BTreeMap::new(),
            config,
        };
        for id in VOTERS {
            c.start(id);
        }
        c
    }

    fn start(&mut self, id: u64) {
        let (engine, node) = self.open_replica(id);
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

    /// Replica `id`'s engine and Raft node, opened, its driver not
    /// started.
    fn open_replica(&self, id: u64) -> (Engine, EngineNode) {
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
                config: (self.config)(id),
                store,
                transport: self.net.transport(id),
                clock: Arc::new(SystemClock),
                seed: id,
                observer: None,
                inline_roles: false,
            },
        )
        .unwrap();
        (engine, node)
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
    /// changes; returns the replica that acknowledged it.
    fn put(&self, unit: UnitId, k: &[u8], v: &[u8]) -> u64 {
        until("an acknowledged commit", || {
            let l = self.leader(unit);
            let e = &self.replicas[&l].engine;
            let mut t = e.begin(TxnOptions::default()).ok()?;
            t.put(k.to_vec(), Bytes::copy_from_slice(v)).ok()?;
            let c = t.commit().ok()?;
            c.wait().ok()?;
            Some(l)
        })
    }

    fn get(&self, id: u64, k: &[u8]) -> Option<Bytes> {
        let e = &self.replicas[&id].engine;
        let mut t = e.begin(TxnOptions::default()).unwrap();
        t.get_snapshot(k).unwrap()
    }

    /// [`Cluster::get`] that returns a failed read (retryable while a
    /// unit's leadership is moving) instead of panicking: for reads inside
    /// [`until`].
    fn try_get(&self, id: u64, k: &[u8]) -> sprig_common::Result<Option<Bytes>> {
        let e = &self.replicas[&id].engine;
        e.begin(TxnOptions::default())?.get_snapshot(k)
    }

    /// Waits until every replica's store holds the same unit.
    fn converged(&self, unit: UnitId) -> sprig_engine::snapshot::SpanChecksum {
        until("replicas to converge", || {
            let sums: Vec<_> = self
                .replicas
                .values()
                .map(|r| r.engine.unit_checksum(unit).unwrap())
                .collect();
            sums.windows(2).all(|w| w[0] == w[1]).then(|| sums[0])
        })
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

#[test]
fn three_replicas_commit_fail_over_and_catch_up() {
    let mut c = Cluster::new("failover");
    let unit = Engine::unit_of_tenant(TENANT);
    c.replicas[&1].node.start_unit(unit, &VOTERS).unwrap();
    let first = c.leader(unit);
    // Only the leader leads the unit for its engine.
    for (id, r) in &c.replicas {
        assert_eq!(r.engine.leader_epoch(unit) > 0, *id == first);
        assert!(r.engine.is_replicated_unit(unit));
    }
    for i in 0..50u64 {
        c.put(unit, &key(TENANT, i), format!("a{i}").as_bytes());
    }
    let sum = c.converged(unit);
    assert_eq!(sum.entries, 50);
    for id in VOTERS {
        assert_eq!(c.get(id, &key(TENANT, 7)).as_deref(), Some(&b"a7"[..]));
    }
    // The leader dies; another takes the unit and commits go on.
    let old_epoch = c.replicas[&first].engine.leader_epoch(unit);
    c.kill(first);
    let second = c.leader(unit);
    assert_ne!(second, first);
    assert!(c.replicas[&second].engine.leader_epoch(unit) > old_epoch);
    for i in 50..100u64 {
        c.put(unit, &key(TENANT, i), format!("b{i}").as_bytes());
    }
    // Restarted, the old leader catches up from the log.
    c.start(first);
    let sum = c.converged(unit);
    assert_eq!(sum.entries, 100);
    assert_eq!(c.get(first, &key(TENANT, 99)).as_deref(), Some(&b"b99"[..]));
    // The node unit stays local: it commits on every node by itself.
    for r in c.replicas.values() {
        assert!(!r.engine.is_replicated_unit(sprig_engine::NODE_UNIT));
    }
}

#[test]
fn a_follower_refuses_writes_as_retryable() {
    let c = Cluster::new("follower");
    let unit = Engine::unit_of_tenant(TENANT + 1);
    c.replicas[&2].node.start_unit(unit, &VOTERS).unwrap();
    let l = c.leader(unit);
    c.put(unit, &key(TENANT + 1, 1), b"x");
    let f = VOTERS.into_iter().find(|id| *id != l).unwrap();
    let e = &c.replicas[&f].engine;
    let mut t = e.begin(TxnOptions::default()).unwrap();
    t.put(key(TENANT + 1, 2), Bytes::from_static(b"y")).unwrap();
    let Err(err) = t.commit() else {
        panic!("a follower's commit fails");
    };
    assert_eq!(
        err.code(),
        Some(sprig_common::SprigCode::ShardMoved),
        "{err}"
    );
}

fn is_deadlock(e: &sprig_common::SprigError) -> bool {
    matches!(
        e.kind,
        sprig_common::ErrorKind::Standard { errno: 1213, .. }
    )
}

/// A lock holder on a replica that loses the unit's leadership is rolled
/// back with 1213 at its next step; the new leader's transactions don't
/// wait for its locks.
#[test]
fn losing_leadership_rolls_back_lock_holders_with_1213() {
    let c = Cluster::new("locks");
    let unit = Engine::unit_of_tenant(TENANT + 2);
    c.replicas[&1].node.start_unit(unit, &VOTERS).unwrap();
    let k = key(TENANT + 2, 1);
    c.put(unit, &k, b"v0");
    let l = c.leader(unit);
    let e = c.replicas[&l].engine.clone();
    let mut held = e.begin(TxnOptions::default()).unwrap();
    let kb = Bytes::from(k.clone());
    held.lock_get_blocking(&kb, sprig_engine::txn::LockRequest::for_update())
        .unwrap();
    // A second transaction on the same replica waits for that lock.
    let waiter = {
        let e = e.clone();
        let kb = kb.clone();
        std::thread::spawn(move || {
            let mut t = e.begin(TxnOptions::default()).unwrap();
            t.lock_get_blocking(&kb, sprig_engine::txn::LockRequest::for_update())
                .err()
        })
    };
    std::thread::sleep(Duration::from_millis(50));
    let to = VOTERS.into_iter().find(|id| *id != l).unwrap();
    until("the leader transfer", || {
        let _ = c.replicas[&l].node.node().transfer_leader(unit.0, to);
        std::thread::sleep(Duration::from_millis(20));
        (c.replicas[&l].engine.leader_epoch(unit) == 0).then_some(())
    });
    let werr = waiter.join().unwrap().expect("the waiter is rolled back");
    assert!(is_deadlock(&werr), "{werr}");
    held.put(k.clone(), Bytes::from_static(b"lost")).unwrap();
    let Err(err) = held.commit() else {
        panic!("the holder is rolled back");
    };
    assert!(is_deadlock(&err), "{err}");
    // The new leader writes the key at once.
    let got = c.put(unit, &k, b"v1");
    assert_ne!(got, l);
    c.converged(unit);
    for id in VOTERS {
        assert_eq!(c.get(id, &k).as_deref(), Some(&b"v1"[..]));
    }
}

/// A commit a deposed leader proposed but never got committed fails as
/// retryable, and so does a reply that read its early-released write.
#[test]
fn a_deposed_leaders_pending_commit_fails_retryable() {
    let c = Cluster::new("pending");
    let unit = Engine::unit_of_tenant(TENANT + 3);
    c.replicas[&1].node.start_unit(unit, &VOTERS).unwrap();
    let k = key(TENANT + 3, 1);
    c.put(unit, &k, b"v0");
    let l = c.leader(unit);
    let e = c.replicas[&l].engine.clone();
    c.net.isolate(l, true);
    let mut a = e.begin(TxnOptions::default()).unwrap();
    a.put(k.clone(), Bytes::from_static(b"lost")).unwrap();
    let ta = a
        .commit()
        .expect("the isolated leader still takes the proposal");
    // Locks were released early: a reader sees the pending write, and its
    // reply waits on that commit.
    let mut b = e.begin(TxnOptions::default()).unwrap();
    assert_eq!(b.read_current(&k).unwrap().as_deref(), Some(&b"lost"[..]));
    let gate = b.reply_gate();
    // The others elect a leader and write.
    until("a new leader", || {
        c.replicas
            .iter()
            .find(|(id, r)| **id != l && r.engine.leader_epoch(unit) > 0)
            .map(|_| ())
    });
    let mut w = None;
    for (id, r) in &c.replicas {
        if *id != l && r.engine.leader_epoch(unit) > 0 {
            let mut t = r.engine.begin(TxnOptions::default()).unwrap();
            t.put(k.clone(), Bytes::from_static(b"v1")).unwrap();
            t.commit().unwrap().wait().unwrap();
            w = Some(*id);
        }
    }
    assert!(w.is_some());
    c.net.isolate(l, false);
    // The cut-off leader stepped down without a successor it knew of, so
    // its commit failed with an unknown outcome (it can't tell whether a
    // majority holds the entry); had it heard of the new leader first, the
    // commit would have failed as retryable (1213): the new leader's entry
    // replaced it.
    let Err(err) = ta.wait() else {
        panic!("the lost commit fails");
    };
    assert!(
        is_deadlock(&err)
            || err.code() == Some(sprig_common::SprigCode::ShardMoved)
            || err.code() == Some(sprig_common::SprigCode::CommitOutcomeUnknown),
        "{err}"
    );
    assert!(gate.wait().is_err(), "the reply that read it fails too");
    c.converged(unit);
    for id in VOTERS {
        assert_eq!(c.get(id, &k).as_deref(), Some(&b"v1"[..]));
    }
}

/// A commit waiting on a leader that is cut off from the other replicas
/// fails once the leader steps down (it no longer hears from a majority),
/// with an unknown outcome, instead of waiting until the cut heals: a
/// client on a long-lived connection gets an answer in about an election
/// timeout and reconnects to the new leader. A write proposed after the
/// step-down is refused at once (retryable).
#[test]
fn a_cut_off_leaders_pending_commit_fails_before_the_heal() {
    let c = Cluster::new("cutoff");
    let unit = Engine::unit_of_tenant(TENANT + 9);
    c.replicas[&1].node.start_unit(unit, &VOTERS).unwrap();
    let k = key(TENANT + 9, 1);
    c.put(unit, &k, b"v0");
    let l = c.leader(unit);
    let e = c.replicas[&l].engine.clone();
    c.net.isolate(l, true);
    let mut a = e.begin(TxnOptions::default()).unwrap();
    a.put(k.clone(), Bytes::from_static(b"cut")).unwrap();
    let ta = a
        .commit()
        .expect("the isolated leader still takes the proposal");
    let cut = Instant::now();
    let (tx, rx) = std::sync::mpsc::channel();
    let waiter = std::thread::spawn(move || {
        let r = ta.wait();
        let _ = tx.send(r);
    });
    let got = rx.recv_timeout(Duration::from_secs(5));
    let took = cut.elapsed();
    // The client's next statement there (a read) fails at once too: the
    // node can't hear a majority, so no leader can confirm what it holds.
    let read_took = got.is_ok().then(|| {
        let t0 = Instant::now();
        let r = e
            .begin(TxnOptions::default())
            .and_then(|mut t| t.get_snapshot(&k));
        assert!(r.is_err(), "a read on the cut-off node succeeded: {r:?}");
        t0.elapsed()
    });
    c.net.isolate(l, false);
    waiter.join().unwrap();
    let r = got.expect("the cut-off leader's commit was still waiting after 5 s");
    let Err(err) = r else {
        panic!("a commit no majority acknowledged succeeded");
    };
    assert_eq!(
        err.code(),
        Some(sprig_common::SprigCode::CommitOutcomeUnknown),
        "{err}"
    );
    assert!(took < Duration::from_secs(3), "answered after {took:?}");
    assert!(
        read_took.is_some_and(|t| t < Duration::from_secs(1)),
        "the next read waited {read_took:?}"
    );
    // Once healed, the replicas agree, whatever became of the write.
    c.put(unit, &key(TENANT + 9, 2), b"after");
    c.converged(unit);
}

/// A lost replica is replaced by a new node: it gets the unit from a
/// snapshot of the leader's store, becomes a voter, and the unit then
/// survives losing another of the original replicas.
#[test]
fn a_lost_replica_is_replaced_from_a_snapshot() {
    let mut c = Cluster::new("replace");
    let unit = Engine::unit_of_tenant(TENANT + 4);
    c.replicas[&1].node.start_unit(unit, &VOTERS).unwrap();
    for i in 0..30u64 {
        c.put(unit, &key(TENANT + 4, i), b"a");
    }
    c.converged(unit);
    // A leader change last: the newest entry is the new leader's empty
    // one, so the snapshot's index is above the store's applied index.
    let first = c.leader(unit);
    let next = VOTERS.into_iter().find(|id| *id != first).unwrap();
    until("the leader transfer", || {
        let _ = c.replicas[&first].node.node().transfer_leader(unit.0, next);
        std::thread::sleep(Duration::from_millis(20));
        (c.replicas[&next].engine.leader_epoch(unit) > 0).then_some(())
    });
    // Every log is trimmed: the new replica can only start from a snapshot.
    for r in c.replicas.values() {
        r.engine.checkpoint().unwrap();
        until("the log trimmed", || {
            r.node
                .node()
                .log_first_index(unit.0)
                .is_none_or(|f| f > 6)
                .then_some(())
        });
    }
    let dead = 3;
    c.kill(dead);
    c.start(4);
    let l = c.leader(unit);
    c.replicas[&l]
        .node
        .replace_replica(unit, dead, 4, WAIT)
        .unwrap();
    for i in 30..60u64 {
        c.put(unit, &key(TENANT + 4, i), b"b");
    }
    let sum = c.converged(unit);
    assert_eq!(sum.entries, 60);
    let st = c.replicas[&4].node.node().status(unit.0).unwrap();
    assert!(st.voters.contains(&4) && !st.voters.contains(&dead));
    // Two of three voters are left after losing one more original: the
    // unit still commits.
    let other = [1, 2].into_iter().find(|id| *id != c.leader(unit)).unwrap();
    c.kill(other);
    c.put(unit, &key(TENANT + 4, 60), b"c");
    // Committed means both remaining voters hold it; the new one applies
    // it once it hears the commit index.
    until("the new replica to apply", || {
        (c.get(4, &key(TENANT + 4, 60)).as_deref() == Some(&b"c"[..])).then_some(())
    });
}

/// A transaction prepared (XA) on a leader that then dies is listed by the
/// new leader, from the store, and commits there.
#[test]
fn a_prepared_xa_transaction_survives_a_failover() {
    use sprig_engine::txn::{CommitPath, Txn};
    let mut c = Cluster::new("xa");
    let unit = Engine::unit_of_tenant(TENANT + 5);
    c.replicas[&1].node.start_unit(unit, &VOTERS).unwrap();
    let k = key(TENANT + 5, 1);
    c.put(unit, &k, b"v0");
    let l = c.leader(unit);
    {
        let e = &c.replicas[&l].engine;
        let mut t = e.begin(TxnOptions::default()).unwrap();
        t.put(k.clone(), Bytes::from_static(b"xa")).unwrap();
        t.xa_prepare(b"x1").unwrap().wait().unwrap();
    }
    c.converged(unit);
    // A follower restarted now doesn't list it either (it isn't the
    // unit's leader).
    let f = VOTERS.into_iter().find(|id| *id != l).unwrap();
    c.kill(f);
    c.start(f);
    c.kill(l);
    let n = c.leader(unit);
    let path: Arc<dyn CommitPath> = Arc::new(c.replicas[&n].engine.clone());
    assert_eq!(Txn::xa_recover(&path), vec![b"x1".to_vec()]);
    // Followers don't list it: only the unit's leader holds its locks.
    for (id, r) in &c.replicas {
        if *id != n {
            let p: Arc<dyn CommitPath> = Arc::new(r.engine.clone());
            assert!(Txn::xa_recover(&p).is_empty(), "n{id}");
        }
    }
    Txn::xa_commit(&path, b"x1").unwrap().wait().unwrap();
    c.converged(unit);
    for id in c.replicas.keys() {
        assert_eq!(c.get(*id, &k).as_deref(), Some(&b"xa"[..]));
    }
}

/// Moves `unit`'s leadership to replica `to`.
fn move_lead(c: &Cluster, unit: UnitId, to: u64) {
    until("the unit's leadership to move", || {
        if c.replicas[&to].engine.leader_epoch(unit) > 0 {
            return Some(());
        }
        let from = c.leader(unit);
        let _ = c.replicas[&from].node.node().transfer_leader(unit.0, to);
        std::thread::sleep(Duration::from_millis(20));
        None
    });
}

/// Puts `k -> v` once on replica `id`, with a short lock wait.
fn try_put(c: &Cluster, id: u64, k: &[u8], v: &[u8]) -> sprig_common::Result<()> {
    let opts = TxnOptions {
        lock_wait_timeout: Some(Duration::from_millis(300)),
        ..TxnOptions::default()
    };
    let mut t = c.replicas[&id].engine.begin(opts)?;
    t.put(k.to_vec(), Bytes::copy_from_slice(v))?;
    t.commit()?.wait()
}

/// The value of `k`, once every replica reads the same one.
fn agreed(c: &Cluster, k: &[u8]) -> Option<Bytes> {
    until("every replica to read the same value", || {
        for r in c.replicas.values() {
            r.engine.resolve_cross_unit();
        }
        let vs: Vec<Option<Bytes>> = c
            .replicas
            .keys()
            .map(|id| c.try_get(*id, k).ok())
            .collect::<Option<_>>()?;
        vs.windows(2).all(|w| w[0] == w[1]).then(|| vs[0].clone())
    })
}

/// Prepares a transfer of 10 from `ka` to `kb` (both at 100) on replica
/// `l` as XA branch `xid`; its record is in `ka`'s unit (its first write).
fn prepare_transfer(c: &Cluster, l: u64, (ka, kb): (&[u8], &[u8]), xid: &[u8]) {
    let e = &c.replicas[&l].engine;
    let mut t = e.begin(TxnOptions::default()).unwrap();
    t.put(ka.to_vec(), Bytes::from_static(b"90")).unwrap();
    t.put(kb.to_vec(), Bytes::from_static(b"110")).unwrap();
    t.xa_prepare(xid).unwrap().wait().unwrap();
}

/// `XA COMMIT` of `xid` on replica `id`, retried while it is refused as
/// retryable; panics on any other refusal.
fn xa_commit_on(c: &Cluster, id: u64, xid: &[u8]) {
    use sprig_engine::txn::{CommitPath, Txn};
    let path: Arc<dyn CommitPath> = Arc::new(c.replicas[&id].engine.clone());
    until("XA COMMIT", || {
        match Txn::xa_commit(&path, xid).and_then(|t| t.wait()) {
            Ok(()) => Some(()),
            Err(e) => {
                assert!(e.retryable, "XA COMMIT refused: {e}");
                std::thread::sleep(Duration::from_millis(20));
                None
            }
        }
    });
}

/// SE2290: a prepared XA branch that wrote rows of two units keeps its
/// exclusive locks on both, also on the unit that doesn't hold its record
/// once that unit's leadership moves to another node. Before, only the
/// record's unit's leader knew the branch: on the other unit's new leader
/// a writer changed the branch's row, and the branch's `XA COMMIT` later
/// put back the value it had computed before (money created in the M17
/// bank under spread: 64,002).
#[test]
fn a_prepared_xa_branch_keeps_its_locks_on_every_unit_after_a_leader_move() {
    within(
        XA_TEST_LIMIT,
        "a_prepared_xa_branch_keeps_its_locks_on_every_unit_after_a_leader_move",
        || {
            use sprig_engine::txn::{CommitPath, Txn};
            let c = Cluster::new("xa-locks-move");
            let (ua, ub) = (
                Engine::unit_of_tenant(TENANT + 40),
                Engine::unit_of_tenant(TENANT + 41),
            );
            let (ka, kb) = (key(TENANT + 40, 1), key(TENANT + 41, 1));
            let l = lead_both(&c, ua, ub);
            c.put(ua, &ka, b"100");
            c.put(ub, &kb, b"100");
            prepare_transfer(&c, l, (&ka, &kb), b"xm1");
            let to = VOTERS.into_iter().find(|id| *id != l).unwrap();
            move_lead(&c, ub, to);
            // A writer of b on its new leader waits for the branch and is refused.
            let w = try_put(&c, to, &kb, b"77");
            assert!(
                w.is_err(),
                "a row a prepared XA branch wrote was changed on its unit's new leader"
            );
            // The record's unit's leader still lists it, and commits it.
            let path: Arc<dyn CommitPath> = Arc::new(c.replicas[&l].engine.clone());
            assert_eq!(Txn::xa_recover(&path), vec![b"xm1".to_vec()]);
            xa_commit_on(&c, l, b"xm1");
            assert_eq!(agreed(&c, &ka).as_deref(), Some(&b"90"[..]));
            assert_eq!(agreed(&c, &kb).as_deref(), Some(&b"110"[..]));
            // Then b is free on whichever node leads it.
            until("a write of b after the commit", || {
                try_put(&c, c.leader(ub), &kb, b"111").ok()
            });
            assert_eq!(agreed(&c, &kb).as_deref(), Some(&b"111"[..]));
        },
    );
}

/// SE2290: the same across a kill of the node that prepared the branch,
/// with the two units then led by the two other nodes: each unit's next
/// leader holds the branch's rows of its unit, from that unit's own log.
#[test]
fn a_prepared_xa_branch_keeps_its_locks_on_every_unit_across_a_kill() {
    within(
        XA_TEST_LIMIT,
        "a_prepared_xa_branch_keeps_its_locks_on_every_unit_across_a_kill",
        || {
            let mut c = Cluster::new("xa-locks-kill");
            let (ua, ub) = (
                Engine::unit_of_tenant(TENANT + 42),
                Engine::unit_of_tenant(TENANT + 43),
            );
            let (ka, kb) = (key(TENANT + 42, 1), key(TENANT + 43, 1));
            let l = lead_both(&c, ua, ub);
            c.put(ua, &ka, b"100");
            c.put(ub, &kb, b"100");
            prepare_transfer(&c, l, (&ka, &kb), b"xk1");
            c.converged(ua);
            c.converged(ub);
            c.kill(l);
            // The two units on two different nodes now.
            let na = c.leader(ua);
            let nb = *c.replicas.keys().find(|id| **id != na).unwrap();
            move_lead(&c, ub, nb);
            for (n, k) in [(na, &ka), (nb, &kb)] {
                let w = try_put(&c, n, k, b"77");
                assert!(
                    w.is_err(),
                    "a row a prepared XA branch wrote was changed on n{n} after the kill"
                );
            }
            xa_commit_on(&c, na, b"xk1");
            assert_eq!(agreed(&c, &ka).as_deref(), Some(&b"90"[..]));
            assert_eq!(agreed(&c, &kb).as_deref(), Some(&b"110"[..]));
        },
    );
}

/// SE2291: with sessions on any node (spread leaders), `XA COMMIT` of a
/// branch whose units are now led by different nodes commits. Before, it
/// was refused with 39110 ("units led by different nodes; leadership
/// moving") on every try, as nothing moved a leadership (305 tries in the
/// M17 bank under spread), and the branch stayed prepared.
#[test]
fn an_xa_commit_across_units_led_by_different_nodes_commits_with_sessions_anywhere() {
    within(
        XA_TEST_LIMIT,
        "an_xa_commit_across_units_led_by_different_nodes_commits_with_sessions_anywhere",
        || {
            let c = Cluster::new("xa-anywhere");
            for r in c.replicas.values() {
                r.engine.set_remote_participant(true);
                r.engine.set_sessions_anywhere(true);
            }
            let (ua, ub) = (
                Engine::unit_of_tenant(TENANT + 44),
                Engine::unit_of_tenant(TENANT + 45),
            );
            let (ka, kb) = (key(TENANT + 44, 1), key(TENANT + 45, 1));
            let l = lead_both(&c, ua, ub);
            c.put(ua, &ka, b"100");
            c.put(ub, &kb, b"100");
            prepare_transfer(&c, l, (&ka, &kb), b"xs1");
            let to = VOTERS.into_iter().find(|id| *id != l).unwrap();
            move_lead(&c, ub, to);
            xa_commit_on(&c, l, b"xs1");
            assert_eq!(agreed(&c, &ka).as_deref(), Some(&b"90"[..]));
            assert_eq!(agreed(&c, &kb).as_deref(), Some(&b"110"[..]));
        },
    );
}

/// SE2290: a branch's share is applied once per unit. `XA COMMIT` is
/// acknowledged at its commit point while the other unit's resolution is
/// lost, that unit's leadership moves, and its new leader finishes it.
/// A retried `XA COMMIT` on any node then applies nothing (1397), an
/// `XA ROLLBACK` is refused (1397), and a later write of the row stays.
#[test]
fn a_retried_xa_commit_applies_no_share_twice() {
    within(
        XA_TEST_LIMIT,
        "a_retried_xa_commit_applies_no_share_twice",
        || {
            use sprig_engine::txn::{CommitPath, Txn};
            let c = Cluster::new("xa-once");
            let (ua, ub) = (
                Engine::unit_of_tenant(TENANT + 46),
                Engine::unit_of_tenant(TENANT + 47),
            );
            let (ka, kb) = (key(TENANT + 46, 1), key(TENANT + 47, 1));
            let l = lead_both(&c, ua, ub);
            c.put(ua, &ka, b"100");
            c.put(ub, &kb, b"100");
            prepare_transfer(&c, l, (&ka, &kb), b"xo1");
            drop_resolutions(&c.replicas[&l].engine);
            xa_commit_on(&c, l, b"xo1");
            let to = VOTERS.into_iter().find(|id| *id != l).unwrap();
            move_lead(&c, ub, to);
            assert_eq!(agreed(&c, &kb).as_deref(), Some(&b"110"[..]));
            until("a write of b on its new leader", || {
                try_put(&c, c.leader(ub), &kb, b"111").ok()
            });
            c.replicas[&l]
                .engine
                .txn_shared()
                .set_cross_unit_faults(None);
            for id in VOTERS {
                let path: Arc<dyn CommitPath> = Arc::new(c.replicas[&id].engine.clone());
                for commit in [true, false] {
                    let r = until("a final answer", || {
                        let r = if commit {
                            Txn::xa_commit(&path, b"xo1").map(|_| ())
                        } else {
                            Txn::xa_rollback(&path, b"xo1").map(|_| ())
                        };
                        match r {
                            Err(e) if e.retryable => {
                                std::thread::sleep(Duration::from_millis(20));
                                None
                            }
                            r => Some(r),
                        }
                    });
                    let e = r.expect_err("a finished branch was finished again");
                    assert!(e.to_string().contains("1397"), "n{id}: {e}");
                }
            }
            std::thread::sleep(Duration::from_millis(300));
            assert_eq!(agreed(&c, &ka).as_deref(), Some(&b"90"[..]));
            assert_eq!(agreed(&c, &kb).as_deref(), Some(&b"111"[..]));
        },
    );
}

/// Records, each time `unit` becomes led here, whether `xid` is already
/// listed as prepared (its rows locked) at that moment.
struct ListedAtLead {
    engine: sprig_engine::WeakEngine,
    unit: UnitId,
    xid: &'static [u8],
    seen: std::sync::Mutex<Vec<bool>>,
}

impl sprig_engine::leader::LeaderListener for ListedAtLead {
    fn leader_changed(&self, unit: UnitId, epoch: u64) {
        use sprig_engine::txn::{CommitPath, Txn};
        if unit != self.unit || epoch == 0 {
            return;
        }
        if let Some(e) = self.engine.upgrade() {
            let path: Arc<dyn CommitPath> = Arc::new(e);
            let listed = Txn::xa_recover(&path).iter().any(|x| x == self.xid);
            self.seen.lock().unwrap().push(listed);
        }
    }
}

/// SE2290: a prepared XA branch is listed (and its rows locked) by a
/// node taking its record's unit before the unit counts as led there.
/// Before, the node set the unit's leader epoch first and read the
/// branches back after, so a writer could take a branch's row in between
/// (spread run s6/9: the total read 64,022 after a kill).
#[test]
fn a_prepared_xa_branch_is_held_before_its_unit_counts_as_led() {
    within(
        XA_TEST_LIMIT,
        "a_prepared_xa_branch_is_held_before_its_unit_counts_as_led",
        || {
            let mut c = Cluster::new("xa-held-at-lead");
            let ua = Engine::unit_of_tenant(TENANT + 48);
            c.replicas[&1].node.start_unit(ua, &VOTERS).unwrap();
            let ka = key(TENANT + 48, 1);
            c.put(ua, &ka, b"100");
            let l = c.leader(ua);
            {
                let e = &c.replicas[&l].engine;
                let mut t = e.begin(TxnOptions::default()).unwrap();
                t.put(ka.clone(), Bytes::from_static(b"90")).unwrap();
                t.xa_prepare(b"xh1").unwrap().wait().unwrap();
            }
            c.converged(ua);
            let mut probes = Vec::new();
            for (id, r) in &c.replicas {
                if *id != l {
                    let p = Arc::new(ListedAtLead {
                        engine: r.engine.downgrade(),
                        unit: ua,
                        xid: b"xh1",
                        seen: std::sync::Mutex::new(Vec::new()),
                    });
                    r.engine.on_leader_change(p.clone());
                    probes.push(p);
                }
            }
            c.kill(l);
            let n = c.leader(ua);
            assert_ne!(n, l);
            let seen: Vec<bool> = until("the new leader seen taking the unit", || {
                let seen: Vec<bool> = probes
                    .iter()
                    .flat_map(|p| p.seen.lock().unwrap().clone())
                    .collect();
                (!seen.is_empty()).then_some(seen)
            });
            assert!(
                seen.iter().all(|listed| *listed),
                "the unit counted as led before the prepared branch was listed: {seen:?}"
            );
        },
    );
}

/// A transaction across two tenants' units commits through the protocol
/// across units when one node leads both, and every replica of each unit
/// ends with its half.
#[test]
fn a_commit_across_two_replicated_units() {
    let c = Cluster::new("cross");
    let (ua, ub) = (
        Engine::unit_of_tenant(TENANT + 6),
        Engine::unit_of_tenant(TENANT + 7),
    );
    for u in [ua, ub] {
        c.replicas[&1].node.start_unit(u, &VOTERS).unwrap();
    }
    // Both units led by one node.
    let l = c.leader(ua);
    until("one node leading both units", || {
        if c.replicas[&l].engine.leader_epoch(ub) > 0 {
            return Some(());
        }
        let other = c.leader(ub);
        let _ = c.replicas[&other].node.node().transfer_leader(ub.0, l);
        std::thread::sleep(Duration::from_millis(20));
        None
    });
    let (ka, kb) = (key(TENANT + 6, 1), key(TENANT + 7, 1));
    let e = &c.replicas[&l].engine;
    let mut t = e.begin(TxnOptions::default()).unwrap();
    t.put(ka.clone(), Bytes::from_static(b"a")).unwrap();
    t.put(kb.clone(), Bytes::from_static(b"b")).unwrap();
    t.commit().unwrap().wait().unwrap();
    e.resolve_cross_unit();
    c.converged(ua);
    c.converged(ub);
    for id in VOTERS {
        assert_eq!(c.get(id, &ka).as_deref(), Some(&b"a"[..]), "n{id}");
        until("the participant resolved", || {
            (c.get(id, &kb).as_deref() == Some(&b"b"[..])).then_some(())
        });
    }
}

#[test]
fn a_follower_read_sees_every_acknowledged_commit() {
    let c = Cluster::new("follower-read");
    let unit = Engine::unit_of_tenant(TENANT + 7);
    c.replicas[&1].node.start_unit(unit, &VOTERS).unwrap();
    let l = c.leader(unit);
    let followers: Vec<u64> = VOTERS.into_iter().filter(|id| *id != l).collect();
    for i in 0..40u64 {
        let k = key(TENANT + 7, i);
        let v = format!("v{i}");
        c.put(unit, &k, v.as_bytes());
        // Right after the acknowledgement, on every follower: a point read,
        // a range read and a current read all see it.
        for f in &followers {
            let e = &c.replicas[f].engine;
            let mut t = e.begin(TxnOptions::default()).unwrap();
            assert_eq!(
                t.get_snapshot(&k).unwrap().as_deref(),
                Some(v.as_bytes()),
                "follower {f} misses commit {i}"
            );
            let mut t = e.begin(TxnOptions::default()).unwrap();
            let range = sprig_engine::keys::KeyRange {
                start: key(TENANT + 7, 0),
                end: Some(key(TENANT + 7, 1000)),
            };
            let rows = t
                .scan(
                    &range,
                    sprig_engine::txn::Dir::Forward,
                    1000,
                    sprig_engine::txn::ReadMode::Snapshot,
                )
                .unwrap();
            assert_eq!(
                rows.len() as u64,
                i + 1,
                "follower {f} scan after commit {i}"
            );
            let mut t = e.begin(TxnOptions::default()).unwrap();
            assert_eq!(t.read_current(&k).unwrap().as_deref(), Some(v.as_bytes()));
        }
    }
    // A follower's read view is a snapshot: a transaction keeps reading
    // what it first saw while the leader commits on; the next one sees it.
    let f = followers[0];
    let k = key(TENANT + 7, 0);
    let mut t = c.replicas[&f].engine.begin(TxnOptions::default()).unwrap();
    assert_eq!(t.get_snapshot(&k).unwrap().as_deref(), Some(&b"v0"[..]));
    c.put(unit, &k, b"changed");
    assert_eq!(t.get_snapshot(&k).unwrap().as_deref(), Some(&b"v0"[..]));
    drop(t);
    assert_eq!(c.get(f, &k).as_deref(), Some(&b"changed"[..]));
}

#[test]
fn a_commit_across_units_led_by_different_nodes() {
    let c = Cluster::new("cross-nodes");
    let (ua, ub) = (
        Engine::unit_of_tenant(TENANT + 8),
        Engine::unit_of_tenant(TENANT + 9),
    );
    c.replicas[&1].node.start_unit(ua, &VOTERS).unwrap();
    c.replicas[&2].node.start_unit(ub, &VOTERS).unwrap();
    // The two units led by two different nodes.
    let la = c.leader(ua);
    until("the units led by different nodes", || {
        let lb = c.leader(ub);
        if lb != la {
            return Some(());
        }
        let to = VOTERS.into_iter().find(|id| *id != la).unwrap();
        let _ = c.replicas[&lb].node.node().transfer_leader(ub.0, to);
        std::thread::sleep(Duration::from_millis(20));
        None
    });
    let (ka, kb) = (key(TENANT + 8, 1), key(TENANT + 9, 1));
    let e = &c.replicas[&la].engine;
    // The first try is refused (retryable) while the other unit's
    // leadership moves here; a retry commits on both.
    let mut tries = 0;
    until("the commit across nodes", || {
        tries += 1;
        let mut t = e.begin(TxnOptions::default()).unwrap();
        t.put(ka.clone(), Bytes::from_static(b"a")).unwrap();
        t.put(kb.clone(), Bytes::from_static(b"b")).unwrap();
        match t.commit() {
            Ok(c) => c.wait().ok(),
            Err(err) => {
                assert_eq!(
                    err.code(),
                    Some(sprig_common::SprigCode::ShardMoved),
                    "{err}"
                );
                std::thread::sleep(Duration::from_millis(20));
                None
            }
        }
    });
    assert!(tries > 1, "the first try is refused");
    assert!(e.leader_epoch(ua) > 0 && e.leader_epoch(ub) > 0);
    e.resolve_cross_unit();
    for id in VOTERS {
        until("both writes on every replica", || {
            (c.try_get(id, &ka).ok()?.as_deref() == Some(&b"a"[..])
                && c.try_get(id, &kb).ok()?.as_deref() == Some(&b"b"[..]))
            .then_some(())
        });
    }
    // A node that leads neither unit only refuses: no leadership moves.
    let other = VOTERS.into_iter().find(|id| *id != la).unwrap();
    let mut t = c.replicas[&other]
        .engine
        .begin(TxnOptions::default())
        .unwrap();
    t.put(ka.clone(), Bytes::from_static(b"x")).unwrap();
    t.put(kb.clone(), Bytes::from_static(b"y")).unwrap();
    assert!(t.commit().is_err());
    std::thread::sleep(Duration::from_millis(300));
    assert!(e.leader_epoch(ua) > 0 && e.leader_epoch(ub) > 0);
}

/// SE1600: shard leaders spread. A shard led by another node than its
/// tenant's unit: the tenant's leader (where its sessions run) reads it as
/// a follower, exactly; a one-shard write there asks for the shard's
/// leadership and is refused once, then commits; a node leading neither
/// only refuses.
#[test]
fn a_one_shard_write_moves_the_shards_leadership_to_its_tenants_leader() {
    let c = Cluster::new("shard-pull");
    let tenant = TENANT + 20;
    let ut = Engine::unit_of_tenant(tenant);
    let us = sprig_engine::shards::shard_unit(tenant, 2).unwrap();
    c.replicas[&1].node.start_unit(ut, &VOTERS).unwrap();
    c.replicas[&2].node.start_unit(us, &VOTERS).unwrap();
    let lt = c.leader(ut);
    until("the shard led by another node", || {
        let ls = c.leader(us);
        if ls != lt {
            return Some(());
        }
        let to = VOTERS.into_iter().find(|id| *id != lt).unwrap();
        let _ = c.replicas[&ls].node.node().transfer_leader(us.0, to);
        std::thread::sleep(Duration::from_millis(20));
        None
    });
    let ls = c.leader(us);
    let mut ks = KeyPrefix {
        tenant,
        shard: 2,
        object: 1,
        kind: kind::PRIMARY,
        index: 0,
    }
    .to_vec();
    ks.extend_from_slice(&1u64.to_be_bytes());
    assert_eq!(sprig_engine::unit_of_key(&ks), us);
    // Written on the shard's leader, read on the tenant's: a follower read
    // that sees it.
    c.put(us, &ks, b"v1");
    until("the tenant's leader reads the shard", || {
        (c.try_get(lt, &ks).ok()?.as_deref() == Some(&b"v1"[..])).then_some(())
    });
    // One transaction there reading the shard first, then the tenant's own
    // unit: it sees the newest commit to the tenant's unit (its view isn't
    // the shard's older applied timestamp).
    let kt = key(tenant, 1);
    c.put(ut, &kt, b"t1");
    let mut t = c.replicas[&lt].engine.begin(TxnOptions::default()).unwrap();
    assert_eq!(t.get_snapshot(&ks).unwrap().as_deref(), Some(&b"v1"[..]));
    assert_eq!(
        t.get_snapshot(&kt).unwrap().as_deref(),
        Some(&b"t1"[..]),
        "a read of the tenant's unit after a followed shard missed this node's own commit"
    );
    drop(t);
    // A node that leads neither unit only refuses: nothing moves.
    let other = VOTERS
        .into_iter()
        .find(|id| *id != lt && *id != ls)
        .unwrap();
    let mut t = c.replicas[&other]
        .engine
        .begin(TxnOptions::default())
        .unwrap();
    t.put(ks.clone(), Bytes::from_static(b"x")).unwrap();
    assert!(t.commit().is_err());
    std::thread::sleep(Duration::from_millis(300));
    assert_eq!(c.leader(us), ls, "a node leading neither pulls nothing");
    // On the tenant's leader: refused (retryable) while the shard's
    // leadership moves here, then committed.
    let e = &c.replicas[&lt].engine;
    let mut tries = 0;
    until("the one-shard commit on the tenant's leader", || {
        tries += 1;
        let mut t = e.begin(TxnOptions::default()).unwrap();
        t.put(ks.clone(), Bytes::from_static(b"v2")).unwrap();
        match t.commit() {
            Ok(c) => c.wait().ok(),
            Err(err) => {
                assert_eq!(
                    err.code(),
                    Some(sprig_common::SprigCode::ShardMoved),
                    "{err}"
                );
                std::thread::sleep(Duration::from_millis(20));
                None
            }
        }
    });
    assert!(tries > 1, "the first try is refused");
    assert!(e.leader_epoch(us) > 0, "the shard is led here now");
    for id in VOTERS {
        until("the write on every replica", || {
            (c.try_get(id, &ks).ok()?.as_deref() == Some(&b"v2"[..])).then_some(())
        });
    }
}

#[test]
fn a_follower_current_read_under_a_write_lock_sees_the_latest_commit() {
    // The pattern of a Redis command: READ COMMITTED, the key locked, then
    // a current read.
    let c = Cluster::new("follower-current");
    let unit = Engine::unit_of_tenant(TENANT + 10);
    c.replicas[&1].node.start_unit(unit, &VOTERS).unwrap();
    let l = c.leader(unit);
    let f = VOTERS.into_iter().find(|id| *id != l).unwrap();
    // A key of a Redis database's object: versioned like a table's.
    let mut k = KeyPrefix {
        tenant: TENANT + 10,
        shard: 0,
        object: 0x5244_0000,
        kind: kind::PRIMARY,
        index: 0,
    }
    .to_vec();
    k.extend_from_slice(b"frk");
    for i in 0..20u64 {
        let v = format!("r{i}");
        c.put(unit, &k, v.as_bytes());
        let e = &c.replicas[&f].engine;
        let opts = TxnOptions::mysql().with_isolation(sprig_engine::txn::Isolation::ReadCommitted);
        let mut t = e.begin(opts).unwrap();
        let kb = Bytes::from(k.clone());
        t.lock_blocking(&kb, sprig_engine::txn::LockRequest::write())
            .unwrap();
        assert_eq!(
            t.read_current(&k).unwrap().as_deref(),
            Some(v.as_bytes()),
            "round {i}"
        );
        t.rollback();
    }
}

#[test]
fn a_commit_across_a_led_unit_and_a_new_one() {
    let c = Cluster::new("cross-new");
    let (ua, ub) = (
        Engine::unit_of_tenant(TENANT + 11),
        Engine::unit_of_tenant(TENANT + 12),
    );
    c.replicas[&1].node.start_unit(ua, &VOTERS).unwrap();
    let la = c.leader(ua);
    // `ub` was never written: no replica holds it yet. The first try
    // starts it here; a retry commits on both.
    let (ka, kb) = (key(TENANT + 11, 1), key(TENANT + 12, 1));
    let e = &c.replicas[&la].engine;
    until("the commit across a led unit and a new one", || {
        let mut t = e.begin(TxnOptions::default()).unwrap();
        t.put(ka.clone(), Bytes::from_static(b"a")).unwrap();
        t.put(kb.clone(), Bytes::from_static(b"b")).unwrap();
        if let Ok(c) = t.commit() {
            c.wait().ok()
        } else {
            std::thread::sleep(Duration::from_millis(20));
            None
        }
    });
    assert!(e.leader_epoch(ub) > 0);
}

#[test]
fn an_isolated_followers_reads_fail_fast_and_leave_the_runtime_free() {
    let c = Cluster::new("isolated-reads");
    let unit = Engine::unit_of_tenant(TENANT + 9);
    c.replicas[&1].node.start_unit(unit, &VOTERS).unwrap();
    let l = c.leader(unit);
    let f = VOTERS.into_iter().find(|id| *id != l).unwrap();
    let k = key(TENANT + 9, 1);
    c.put(unit, &k, b"v");
    assert_eq!(c.get(f, &k).as_deref(), Some(&b"v"[..]));
    c.net.isolate(f, true);
    let e = c.replicas[&f].engine.clone();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let ticks = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let t2 = Arc::clone(&ticks);
    rt.spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_millis(10)).await;
            t2.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    });
    // A read on the runtime's only worker waits for a leader it can't
    // reach; the runtime's other tasks keep running meanwhile.
    let read = {
        let (e, k) = (e.clone(), k.clone());
        move || {
            e.begin(TxnOptions::default())
                .and_then(|mut t| t.get_snapshot(&k))
        }
    };
    let started = Instant::now();
    let r = rt.block_on(rt.spawn({
        let read = read.clone();
        async move { read() }
    }));
    let waited = started.elapsed();
    let err = r.unwrap().expect_err("no leader is reachable");
    assert_eq!(
        err.code(),
        Some(sprig_common::SprigCode::ShardMoved),
        "{err}"
    );
    let n = ticks.load(std::sync::atomic::Ordering::Relaxed);
    assert!(
        n * 10 * 2 >= u64::try_from(waited.as_millis()).unwrap(),
        "the runtime stalled: {n} ticks in {waited:?}"
    );
    // The next read fails at once instead of waiting again.
    let started = Instant::now();
    let r = rt.block_on(rt.spawn({
        let read = read.clone();
        async move { read() }
    }));
    assert!(r.unwrap().is_err());
    assert!(
        started.elapsed() < Duration::from_millis(500),
        "{:?}",
        started.elapsed()
    );
    // Back in touch, reads work again.
    c.net.isolate(f, false);
    until("reads on the follower again", || {
        rt.block_on(rt.spawn({
            let read = read.clone();
            async move { read() }
        }))
        .unwrap()
        .ok()
        .flatten()
    });
    rt.shutdown_background();
}

/// A leader cut off from the other replicas must not answer reads from its
/// own state once its lease has run out. The others elect a leader and
/// commit a new value; the old leader, which hasn't noticed anything yet
/// (it checks for a lost quorum on its own, long, election timeout), still
/// leads the unit for its engine. Its read fails as retryable; it never
/// returns the value the new leader replaced.
#[test]
fn an_isolated_leader_does_not_serve_stale_reads() {
    let c = Cluster::with_config("stale-leader", |id| RaftConfig {
        election_ticks: if id == 1 { 300 } else { 10 },
        ..fast()
    });
    let unit = Engine::unit_of_tenant(TENANT + 9);
    c.replicas[&1].node.start_unit(unit, &VOTERS).unwrap();
    let k = key(TENANT + 9, 1);
    c.put(unit, &k, b"v0");
    until("node 1 to lead", || {
        let l = c.leader(unit);
        if l != 1 {
            let _ = c.replicas[&l].node.node().transfer_leader(unit.0, 1);
            std::thread::sleep(Duration::from_millis(20));
        }
        (c.replicas[&1].engine.leader_epoch(unit) > 0).then_some(())
    });
    c.put(unit, &k, b"v0");
    // In touch with a majority, the leader reads from its own state.
    assert_eq!(c.get(1, &k).as_deref(), Some(&b"v0"[..]));

    c.net.isolate(1, true);
    let new = until("a new leader", || {
        c.replicas
            .iter()
            .find(|(id, r)| **id != 1 && r.engine.leader_epoch(unit) > 0)
            .map(|(id, _)| *id)
    });
    let mut t = c.replicas[&new]
        .engine
        .begin(TxnOptions::default())
        .unwrap();
    t.put(k.clone(), Bytes::from_static(b"v1")).unwrap();
    t.commit().unwrap().wait().unwrap();

    // The write is acknowledged; the old leader still believes it leads.
    let old = &c.replicas[&1].engine;
    assert!(
        old.leader_epoch(unit) > 0,
        "the test needs an old leader that hasn't noticed yet"
    );
    let mut r = old.begin(TxnOptions::default()).unwrap();
    match r.get_snapshot(&k) {
        Ok(v) => panic!(
            "the isolated leader answered a read with {v:?} after the new leader acknowledged v1"
        ),
        Err(e) => assert_eq!(
            e.code(),
            Some(sprig_common::SprigCode::ShardMoved),
            "retryable: {e}"
        ),
    }
    drop(r);
    // Nor a locking read (`FOR UPDATE`, an `UPDATE`'s read phase): its
    // current read takes the same leader barrier (SE1156).
    let mut r = old.begin(TxnOptions::default()).unwrap();
    match r.lock_get_blocking(
        &Bytes::from(k.clone()),
        sprig_engine::txn::LockRequest::for_update(),
    ) {
        Ok(v) => panic!(
            "the isolated leader answered a locking read with {v:?} after the new leader acknowledged v1"
        ),
        Err(e) => assert_eq!(
            e.code(),
            Some(sprig_common::SprigCode::ShardMoved),
            "retryable: {e}"
        ),
    }
    r.rollback();

    // Back in touch, it follows the new leader and reads the new value.
    c.net.isolate(1, false);
    until("the old leader to follow", || {
        (old.leader_epoch(unit) == 0).then_some(())
    });
    until("the new value on the old leader", || {
        let mut t = old.begin(TxnOptions::default()).ok()?;
        (t.get_snapshot(&k).ok()?.as_deref() == Some(&b"v1"[..])).then_some(())
    });
}

/// Starts `ua` and `ub` and brings both under one node's leadership;
/// returns that node.
fn lead_both(c: &Cluster, ua: UnitId, ub: UnitId) -> u64 {
    for u in [ua, ub] {
        c.replicas
            .values()
            .next()
            .unwrap()
            .node
            .start_unit(u, &VOTERS)
            .unwrap();
    }
    let l = c.leader(ua);
    until("one node leading both units", || {
        if c.replicas[&l].engine.leader_epoch(ua) > 0 && c.replicas[&l].engine.leader_epoch(ub) > 0
        {
            return Some(());
        }
        for u in [ua, ub] {
            let other = c.leader(u);
            if other != l {
                let _ = c.replicas[&other].node.node().transfer_leader(u.0, l);
            }
        }
        std::thread::sleep(Duration::from_millis(20));
        None
    });
    l
}

/// Drops every participant's resolution on its way out of the coordinator,
/// as if the node had stopped right after the commit was acknowledged.
fn drop_resolutions(e: &Engine) {
    e.txn_shared()
        .set_cross_unit_faults(Some(Arc::new(|s| match s {
            CrossStage::Resolve(_) => CrossFault::Drop,
            _ => CrossFault::Go,
        })));
}

/// An acknowledged commit across two units stays whole when the node that
/// ran it dies before the participant's resolution reached that unit's
/// log: the commit point is in the anchor's log, the participant holds
/// only its prepare record, and whichever replicas lead the units next
/// must finish it. Both halves are then readable on the new leaders.
#[test]
fn an_acknowledged_commit_across_units_survives_its_coordinators_death() {
    let mut c = Cluster::new("cross-death");
    let (ua, ub) = (
        Engine::unit_of_tenant(TENANT + 20),
        Engine::unit_of_tenant(TENANT + 21),
    );
    let (ka, kb) = (key(TENANT + 20, 1), key(TENANT + 21, 1));
    let l = lead_both(&c, ua, ub);
    let e = c.replicas[&l].engine.clone();
    drop_resolutions(&e);
    let mut t = e.begin(TxnOptions::default()).unwrap();
    t.put(ka.clone(), Bytes::from_static(b"a")).unwrap();
    t.put(kb.clone(), Bytes::from_static(b"b")).unwrap();
    // Acknowledged: the reply waits for the commit point only.
    t.commit().unwrap().wait().unwrap();
    drop(e);
    c.kill(l);
    for (u, k, v) in [(ua, &ka, &b"a"[..]), (ub, &kb, &b"b"[..])] {
        until("both halves on the new leaders", || {
            let n = c
                .replicas
                .iter()
                .find(|(_, r)| r.engine.leader_epoch(u) > 0)
                .map(|(id, _)| *id)?;
            for r in c.replicas.values() {
                r.engine.resolve_cross_unit();
            }
            let e = &c.replicas[&n].engine;
            let mut t = e.begin(TxnOptions::default()).ok()?;
            (t.get_snapshot(k).ok()?.as_deref() == Some(v)).then_some(())
        });
    }
    // And the replicas agree.
    c.converged(ua);
    c.converged(ub);
}

/// The same with no crash: the participant's leadership is handed to
/// another node (a graceful transfer) while its resolution is still
/// missing. The new leader finishes the commit from the anchor's record.
#[test]
fn a_commit_across_units_is_finished_after_the_participants_leader_moves() {
    let c = Cluster::new("cross-move");
    let (ua, ub) = (
        Engine::unit_of_tenant(TENANT + 22),
        Engine::unit_of_tenant(TENANT + 23),
    );
    let (ka, kb) = (key(TENANT + 22, 1), key(TENANT + 23, 1));
    let l = lead_both(&c, ua, ub);
    let e = c.replicas[&l].engine.clone();
    drop_resolutions(&e);
    let mut t = e.begin(TxnOptions::default()).unwrap();
    t.put(ka.clone(), Bytes::from_static(b"a")).unwrap();
    t.put(kb.clone(), Bytes::from_static(b"b")).unwrap();
    t.commit().unwrap().wait().unwrap();
    // The participant (the higher unit: the anchor is the lower on a tie)
    // moves to another node; the coordinator never resolves it.
    let to = VOTERS.into_iter().find(|id| *id != l).unwrap();
    until("the participant's leader to move", || {
        let _ = c.replicas[&l].node.node().transfer_leader(ub.0, to);
        std::thread::sleep(Duration::from_millis(20));
        (c.replicas[&to].engine.leader_epoch(ub) > 0).then_some(())
    });
    until("the participant's half on its new leader", || {
        for r in c.replicas.values() {
            r.engine.resolve_cross_unit();
        }
        let mut t = c.replicas[&to].engine.begin(TxnOptions::default()).ok()?;
        (t.get_snapshot(&kb).ok()?.as_deref() == Some(&b"b"[..])).then_some(())
    });
    assert_eq!(c.get(l, &ka).as_deref(), Some(&b"a"[..]));
    c.converged(ub);
}

/// A replica that doesn't lead a unit doesn't answer a read of it while a
/// commit across units is prepared there and not finished. The commit is
/// acknowledged once its commit point is durable in the anchor, so a read
/// that starts afterwards must see it; and when the participant is
/// finished, its versions carry a timestamp below versions the replica may
/// already hold. The read waits (here: fails as retryable, the resolution
/// being held back), and reads the new value once the participant is
/// finished.
#[test]
fn a_follower_read_waits_for_a_commit_across_units_prepared_on_its_unit() {
    let c = Cluster::new("cross-follow");
    let (ua, ub) = (
        Engine::unit_of_tenant(TENANT + 24),
        Engine::unit_of_tenant(TENANT + 25),
    );
    let (ka, kb) = (key(TENANT + 24, 1), key(TENANT + 25, 1));
    let l = lead_both(&c, ua, ub);
    let e = c.replicas[&l].engine.clone();
    let mut t = e.begin(TxnOptions::default()).unwrap();
    t.put(kb.clone(), Bytes::from_static(b"old")).unwrap();
    t.commit().unwrap().wait().unwrap();
    drop_resolutions(&e);
    let mut t = e.begin(TxnOptions::default()).unwrap();
    t.put(ka.clone(), Bytes::from_static(b"a")).unwrap();
    t.put(kb.clone(), Bytes::from_static(b"b")).unwrap();
    t.commit().unwrap().wait().unwrap();
    // The leader shows the acknowledged commit at once.
    assert_eq!(c.get(l, &kb).as_deref(), Some(&b"b"[..]));
    // A follower holds the prepare record and not yet the resolution.
    let f = VOTERS.into_iter().find(|id| *id != l).unwrap();
    let fe = &c.replicas[&f].engine;
    let mut r = fe.begin(TxnOptions::default()).unwrap();
    match r.get_snapshot(&kb) {
        Ok(v) => assert_eq!(
            v.as_deref(),
            Some(&b"b"[..]),
            "a follower read missed an acknowledged commit across units"
        ),
        Err(err) => assert_eq!(
            err.code(),
            Some(sprig_common::SprigCode::ShardMoved),
            "retryable: {err}"
        ),
    }
    drop(r);
    // The coordinator's node finishes the participant; the follower reads it.
    e.txn_shared().set_cross_unit_faults(None);
    until("the follower to read the commit", || {
        let mut t = fe.begin(TxnOptions::default()).ok()?;
        (t.get_snapshot(&kb).ok()?.as_deref() == Some(&b"b"[..])).then_some(())
    });
}

/// A commit across units whose coordinator dies between the prepare
/// records and the commit point is aborted by the anchor's next leader
/// (through the anchor's log), the participant's next leader then drops
/// its prepare record, and the rows it had locked take new writes.
#[test]
fn a_commit_across_units_without_a_commit_point_is_aborted_by_the_next_leaders() {
    let mut c = Cluster::new("cross-abort");
    let (ua, ub) = (
        Engine::unit_of_tenant(TENANT + 26),
        Engine::unit_of_tenant(TENANT + 27),
    );
    let (ka, kb) = (key(TENANT + 26, 1), key(TENANT + 27, 1));
    let l = lead_both(&c, ua, ub);
    let e = c.replicas[&l].engine.clone();
    for k in [&ka, &kb] {
        let mut t = e.begin(TxnOptions::default()).unwrap();
        t.put(k.clone(), Bytes::from_static(b"old")).unwrap();
        t.commit().unwrap().wait().unwrap();
    }
    e.txn_shared()
        .set_cross_unit_faults(Some(Arc::new(|s| match s {
            CrossStage::Prepared => CrossFault::CoordinatorLost,
            _ => CrossFault::Go,
        })));
    let mut t = e.begin(TxnOptions::default()).unwrap();
    t.put(ka.clone(), Bytes::from_static(b"a")).unwrap();
    t.put(kb.clone(), Bytes::from_static(b"b")).unwrap();
    assert!(
        t.commit().is_err(),
        "the coordinator stops before its commit point"
    );
    drop(e);
    c.kill(l);
    // Neither half ever shows, and both rows take new writes on the new
    // leaders once the transaction is aborted there.
    for (u, k) in [(ua, &ka), (ub, &kb)] {
        until("a new write past the aborted transaction", || {
            let n = c
                .replicas
                .iter()
                .find(|(_, r)| r.engine.leader_epoch(u) > 0)
                .map(|(id, _)| *id)?;
            let e = &c.replicas[&n].engine;
            let mut r = e.begin(TxnOptions::default()).ok()?;
            let seen = r.get_snapshot(k).ok()?;
            assert_eq!(seen.as_deref(), Some(&b"old"[..]), "an aborted half showed");
            drop(r);
            let mut t = e
                .begin(TxnOptions {
                    lock_wait_timeout: Some(Duration::from_millis(200)),
                    ..TxnOptions::default()
                })
                .ok()?;
            let row = Bytes::from(k.clone());
            t.lock_get_blocking(&row, sprig_engine::txn::LockRequest::for_update())
                .ok()?;
            t.put(k.clone(), Bytes::from_static(b"new")).ok()?;
            t.commit().ok()?.wait().ok()
        });
    }
    c.converged(ua);
    c.converged(ub);
}

/// A resolution the coordinator proposes while it is cut off (it still
/// believes it leads the participant) is lost to the next leader's log.
/// The next leader finishes the participant from the anchor's record; the
/// coordinator, back in touch, finds its own entry lost and the prepare
/// record gone, and applies nothing a second time.
#[test]
fn a_resolution_lost_to_a_leader_change_is_applied_once() {
    let c = Cluster::new("cross-lost");
    let (ua, ub) = (
        Engine::unit_of_tenant(TENANT + 28),
        Engine::unit_of_tenant(TENANT + 29),
    );
    let (ka, kb) = (key(TENANT + 28, 1), key(TENANT + 29, 1));
    let l = lead_both(&c, ua, ub);
    let e = c.replicas[&l].engine.clone();
    drop_resolutions(&e);
    let mut t = e.begin(TxnOptions::default()).unwrap();
    t.put(ka.clone(), Bytes::from_static(b"a")).unwrap();
    t.put(kb.clone(), Bytes::from_static(b"b")).unwrap();
    t.commit().unwrap().wait().unwrap();
    // Cut off, the coordinator's resolver proposes the resolution.
    c.net.isolate(l, true);
    e.txn_shared().set_cross_unit_faults(None);
    e.resolve_cross_unit();
    let new = until("a new leader of the participant", || {
        c.replicas
            .iter()
            .find(|(id, r)| **id != l && r.engine.leader_epoch(ub) > 0)
            .map(|(id, _)| *id)
    });
    until("the participant's half on its new leader", || {
        let mut t = c.replicas[&new].engine.begin(TxnOptions::default()).ok()?;
        (t.get_snapshot(&kb).ok()?.as_deref() == Some(&b"b"[..])).then_some(())
    });
    c.net.isolate(l, false);
    until("the old coordinator to follow", || {
        (e.leader_epoch(ub) == 0).then_some(())
    });
    c.converged(ub);
    c.converged(ua);
    for id in VOTERS {
        until("both halves on every replica", || {
            (c.try_get(id, &ka).ok()?.as_deref() == Some(&b"a"[..])
                && c.try_get(id, &kb).ok()?.as_deref() == Some(&b"b"[..]))
            .then_some(())
        });
    }
    // The old coordinator keeps nothing of it: the units are led elsewhere.
    until("the old coordinator to drop its entry", || {
        e.resolve_cross_unit();
        (e.txn_shared().cross_unit_open() == 0 || e.leader_epoch(ua) > 0 || e.leader_epoch(ub) > 0)
            .then_some(())
    });
}

/// Fills `unit` (of `tenant`) with about `mb` MB through its leader, in
/// commits of 1 MB.
fn fill(c: &Cluster, unit: UnitId, tenant: u64, mb: u64) {
    let value = vec![7u8; 4096];
    for batch in 0..mb {
        until("a filling commit", || {
            let l = c.leader(unit);
            let e = &c.replicas[&l].engine;
            let mut t = e.begin(TxnOptions::default()).ok()?;
            for i in 0..256 {
                t.put(key(tenant, batch * 256 + i), Bytes::copy_from_slice(&value))
                    .ok()?;
            }
            t.commit().ok()?.wait().ok()
        });
    }
}

/// Adds node `id` as a learner of `unit` through its leader.
fn add_learner(c: &Cluster, unit: UnitId, id: u64) {
    use sprig_raft::{ConfChangeSingle, ConfChangeType, ConfChangeV2};
    until("the learner added", || {
        let l = c.leader(unit);
        let mut s = ConfChangeSingle::default();
        s.set_change_type(ConfChangeType::AddLearnerNode);
        s.node_id = id;
        let mut cc = ConfChangeV2::default();
        cc.mut_changes().push(s);
        let slot = c.replicas[&l]
            .node
            .node()
            .change_membership(unit.0, cc)
            .ok()?;
        slot.wait_timeout(WAIT)?.ok()
    });
}

/// The voters' snapshot counters together (sums; the peak on the way: the
/// largest). A test that sends a snapshot reads them from every voter, not
/// from the leader it started with: on a loaded host the unit's leadership
/// can move meanwhile, and the new leader builds and sends the snapshot
/// (the first one then showed "sent in chunks: 0 bytes", SE2345).
fn voters_stats(c: &Cluster) -> sprig_raft::NodeStats {
    let mut s = sprig_raft::NodeStats::default();
    for id in VOTERS {
        let Some(r) = c.replicas.get(&id) else {
            continue;
        };
        let n = r.node.node().stats();
        s.snapshots_built += n.snapshots_built;
        s.snapshot_bytes_sent += n.snapshot_bytes_sent;
        s.snapshot_window_waits += n.snapshot_window_waits;
        s.snapshot_transfers_resumed += n.snapshot_transfers_resumed;
        s.snapshot_bytes_resumed += n.snapshot_bytes_resumed;
        s.snapshot_on_the_way_peak = s.snapshot_on_the_way_peak.max(n.snapshot_on_the_way_peak);
    }
    s
}

/// Copies `unit` (about `mb` MB, its log trimmed) to a new node 4 as a
/// learner, its leader sending at most `rate` bytes a second; checks that
/// the snapshot went as a file in chunks, at the pace, while the leader's
/// driver kept committing another unit's writes promptly, and that the
/// copy equals the leader's. Returns how long the copy took.
fn copy_to_a_new_replica(name: &str, mb: u64, rate: u64) -> Duration {
    let mut c = Cluster::with_config(name, |_| steady());
    let (ua, ub) = (
        Engine::unit_of_tenant(TENANT + 20),
        Engine::unit_of_tenant(TENANT + 21),
    );
    let l = lead_both(&c, ua, ub);
    fill(&c, ua, TENANT + 20, mb);
    // The voters trim their logs: a new replica needs a snapshot.
    let last = c.replicas[&l].node.node().committed(ua.0);
    for id in VOTERS {
        until("the log trimmed", || {
            let r = &c.replicas[&id];
            let _ = r.engine.checkpoint();
            r.node
                .node()
                .log_first_index(ua.0)
                .is_none_or(|f| f > last.saturating_sub(2))
                .then_some(())
        });
    }
    c.start(4);
    for id in VOTERS {
        c.replicas[&id].node.node().set_snapshot_rate(rate);
    }
    let before = voters_stats(&c);
    let started = Instant::now();
    add_learner(&c, ua, 4);
    // Meanwhile the leader's other unit commits as usual: the snapshot is
    // built and sent off its driver thread.
    let mut worst = Duration::ZERO;
    let mut i = 0u64;
    let want = c.replicas[&l].engine.unit_checksum(ua).unwrap();
    loop {
        if c.replicas[&4].engine.unit_checksum(ua).unwrap() == want {
            break;
        }
        assert!(
            started.elapsed() < Duration::from_secs(600),
            "the new replica never caught up"
        );
        let t0 = Instant::now();
        c.put(ub, &key(TENANT + 21, i), b"w");
        worst = worst.max(t0.elapsed());
        i += 1;
        std::thread::sleep(Duration::from_millis(20));
    }
    let took = started.elapsed();
    let after = voters_stats(&c);
    let sent = after.snapshot_bytes_sent - before.snapshot_bytes_sent;
    let got = c.replicas[&4].node.node().stats().snapshot_bytes_received;
    eprintln!(
        "{name}: {mb} MB unit copied in {took:?} ({sent} bytes sent, {got} received; {i} writes to the other unit meanwhile, slowest {worst:?})"
    );
    assert!(
        after.snapshots_built > before.snapshots_built,
        "built off the driver"
    );
    assert!(sent >= mb << 20, "sent in chunks: {sent} bytes");
    assert_eq!(got, sent, "every chunk arrived once");
    assert!(
        worst < Duration::from_secs(2),
        "the leader's other unit waited {worst:?} for a commit"
    );
    if rate > 0 {
        #[allow(clippy::cast_precision_loss)]
        let floor = Duration::from_secs_f64(sent as f64 / rate as f64 * 0.8);
        assert!(
            took >= floor,
            "paced: {took:?} for {sent} bytes at {rate} B/s"
        );
    }
    // The copy follows later writes.
    c.put(ua, &key(TENANT + 20, u64::MAX - 1), b"after");
    until("the copy follows the log", || {
        (c.try_get(4, &key(TENANT + 20, u64::MAX - 1))
            .ok()?
            .as_deref()
            == Some(&b"after"[..]))
        .then_some(())
    });
    took
}

/// A unit of 48 MB reaches a new replica as a snapshot built off the
/// leader's driver thread and sent in 1 MiB chunks at 16 MB/s.
#[test]
fn a_large_snapshot_goes_in_paced_chunks_off_the_driver() {
    copy_to_a_new_replica("chunks", 48, 16 << 20);
}

/// The same with a unit of several GB (`SPRIG_SNAPSHOT_TEST_MB`, default
/// 3072) and no pace (`SPRIG_SNAPSHOT_TEST_RATE`, bytes a second).
#[test]
#[ignore = "heavy: a unit of several GB on disk; run with --ignored"]
fn a_unit_of_several_gb_goes_in_chunks() {
    let mb = std::env::var("SPRIG_SNAPSHOT_TEST_MB")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(3072);
    let rate = std::env::var("SPRIG_SNAPSHOT_TEST_RATE")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    copy_to_a_new_replica("gb", mb, rate);
}

/// SE1528: a new replica whose disk writes snapshot chunks slower than its
/// leader sends them (20 MB/s against an unpaced sender) holds the sender
/// back: at most the window (8 MiB) is ever on its way or waiting for the
/// replica's receive thread, the sender waits for the replica's
/// confirmations, the copy is whole, and the leader's other unit commits
/// as usual meanwhile. Before, the chunks piled up in the leader (in the
/// TCP transport's queue, up to 4 GiB a peer) and here in the replica's
/// receive queue until its driver itself stalled at 64 MiB.
#[test]
fn a_slow_follower_holds_its_snapshot_sender_back() {
    let mut c = Cluster::with_config("slow-follower", |_| steady());
    let (ua, ub) = (
        Engine::unit_of_tenant(TENANT + 60),
        Engine::unit_of_tenant(TENANT + 61),
    );
    let l = lead_both(&c, ua, ub);
    fill(&c, ua, TENANT + 60, 32);
    let last = c.replicas[&l].node.node().committed(ua.0);
    for id in VOTERS {
        until("the log trimmed", || {
            let r = &c.replicas[&id];
            let _ = r.engine.checkpoint();
            r.node
                .node()
                .log_first_index(ua.0)
                .is_none_or(|f| f > last.saturating_sub(2))
                .then_some(())
        });
    }
    c.start(4);
    // 1 MiB chunks at about 20 MB/s.
    c.replicas[&4]
        .node
        .node()
        .set_snapshot_write_delay(Duration::from_millis(50));
    let before = voters_stats(&c);
    let started = Instant::now();
    add_learner(&c, ua, 4);
    let want = c.replicas[&l].engine.unit_checksum(ua).unwrap();
    let mut worst = Duration::ZERO;
    let mut i = 0u64;
    while c.replicas[&4].engine.unit_checksum(ua).unwrap() != want {
        assert!(
            started.elapsed() < Duration::from_secs(300),
            "the slow replica never caught up"
        );
        let t0 = Instant::now();
        c.put(ub, &key(TENANT + 61, i), b"w");
        worst = worst.max(t0.elapsed());
        i += 1;
        std::thread::sleep(Duration::from_millis(20));
    }
    let after = voters_stats(&c);
    let got = c.replicas[&4].node.node().stats();
    let window = RaftConfig::default().snapshot_window_bytes as u64;
    let chunk = RaftConfig::default().snapshot_chunk_bytes as u64;
    eprintln!(
        "slow follower: copied in {:?}; leader waited {} times, at most {} bytes on the way; the replica queued at most {} bytes; other unit's slowest commit {worst:?}",
        started.elapsed(),
        after.snapshot_window_waits - before.snapshot_window_waits,
        after.snapshot_on_the_way_peak,
        got.snapshot_chunks_queued_peak,
    );
    assert!(
        after.snapshot_window_waits > before.snapshot_window_waits,
        "the sender waited for its follower"
    );
    assert!(
        after.snapshot_on_the_way_peak <= window,
        "on the way at once: {} > {window}",
        after.snapshot_on_the_way_peak
    );
    assert!(
        got.snapshot_chunks_queued_peak <= window + chunk,
        "queued at the replica: {}",
        got.snapshot_chunks_queued_peak
    );
    assert_eq!(
        got.snapshot_bytes_received,
        after.snapshot_bytes_sent - before.snapshot_bytes_sent,
        "every chunk arrived once"
    );
    assert!(
        worst < Duration::from_secs(2),
        "the leader's other unit waited {worst:?} for a commit"
    );
}

/// Snapshot transfers that start over after a break (SE997's behaviour).
fn no_resume(_id: u64) -> RaftConfig {
    RaftConfig {
        snapshot_resume: false,
        ..steady()
    }
}

/// What [`cut_during_a_copy`] saw: how long the copy took, the snapshot
/// bytes the leader sent, how many times it went on from what node 4 held
/// and the bytes it didn't send again.
#[derive(Debug)]
struct CutCopy {
    took: Duration,
    sent: u64,
    resumed: u64,
    saved: u64,
}

/// Copies a unit of `mb` MB to a new node 4 at 16 MB/s, cutting the link
/// from the leader to node 4 for a second once node 4 holds a quarter of
/// the file, as a broken connection would (the chunks sent meanwhile are
/// lost); checks the copy ends equal to the leader's.
fn cut_during_a_copy(name: &str, config: fn(u64) -> RaftConfig, mb: u64) -> CutCopy {
    let mut c = Cluster::with_config(name, config);
    let (ua, ub) = (
        Engine::unit_of_tenant(TENANT + 40),
        Engine::unit_of_tenant(TENANT + 41),
    );
    let l = lead_both(&c, ua, ub);
    fill(&c, ua, TENANT + 40, mb);
    let last = c.replicas[&l].node.node().committed(ua.0);
    for id in VOTERS {
        until("the log trimmed", || {
            let r = &c.replicas[&id];
            let _ = r.engine.checkpoint();
            r.node
                .node()
                .log_first_index(ua.0)
                .is_none_or(|f| f > last.saturating_sub(2))
                .then_some(())
        });
    }
    c.start(4);
    for id in VOTERS {
        c.replicas[&id].node.node().set_snapshot_rate(16 << 20);
    }
    let before = voters_stats(&c);
    let sent_by = |c: &Cluster| -> Vec<u64> {
        VOTERS
            .iter()
            .map(|id| c.replicas[id].node.node().stats().snapshot_bytes_sent)
            .collect()
    };
    let sent0 = sent_by(&c);
    let started = Instant::now();
    add_learner(&c, ua, 4);
    // A quarter of the file at node 4. The snapshot is built first, paced
    // against the log's sync delay (SE1522): on a loaded host that took
    // longer than `WAIT` (SE2346).
    let quarter = (mb << 20) / 4;
    while c.replicas[&4].node.node().stats().snapshot_bytes_received < quarter {
        assert!(
            started.elapsed() < Duration::from_secs(120),
            "a quarter of the snapshot never reached node 4: {} bytes",
            c.replicas[&4].node.node().stats().snapshot_bytes_received
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    // The link cut is the sender's: on a loaded host the unit's leadership
    // can move after `lead_both`, and its new leader sends the snapshot.
    let sent = sent_by(&c);
    let sender = VOTERS
        .into_iter()
        .zip(sent.iter().zip(&sent0))
        .max_by_key(|(_, (now, was))| **now - **was)
        .map(|(id, _)| id)
        .unwrap();
    c.net.set_cut(sender, 4, true);
    std::thread::sleep(Duration::from_secs(1));
    c.net.set_cut(sender, 4, false);
    let want = c.replicas[&l].engine.unit_checksum(ua).unwrap();
    loop {
        if c.replicas[&4].engine.unit_checksum(ua).unwrap() == want {
            break;
        }
        assert!(
            started.elapsed() < Duration::from_secs(300),
            "the new replica never caught up"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    let took = started.elapsed();
    let after = voters_stats(&c);
    let r = CutCopy {
        took,
        sent: after.snapshot_bytes_sent - before.snapshot_bytes_sent,
        resumed: after.snapshot_transfers_resumed - before.snapshot_transfers_resumed,
        saved: after.snapshot_bytes_resumed - before.snapshot_bytes_resumed,
    };
    eprintln!("{name}: {mb} MB unit, link cut for 1 s at a quarter: {r:?}");
    assert_eq!(
        c.replicas[&4].node.node().stats().snapshot_files_damaged,
        0,
        "the file put together hashed to the leader's"
    );
    r
}

/// A snapshot transfer whose connection breaks midway goes on from the
/// bytes the follower holds (SE1308), where before it started over: fewer
/// bytes sent, and sooner done.
#[test]
fn a_snapshot_transfer_cut_midway_resumes() {
    let over = cut_during_a_copy("cut-restart", no_resume, 48);
    let resumed = cut_during_a_copy("cut-resume", |_| steady(), 48);
    assert_eq!(over.resumed, 0, "{over:?}");
    assert!(resumed.resumed >= 1, "{resumed:?}");
    assert!(resumed.saved >= 12 << 20, "{resumed:?}");
    assert!(
        resumed.sent < over.sent && resumed.took < over.took,
        "resumed {resumed:?} vs started over {over:?}"
    );
    // The whole file once, plus at most what went during the cut and a
    // little more.
    assert!(resumed.sent < (48 << 20) + (40 << 20), "{resumed:?}");
}

/// Node 4's settings with snapshots restored on its driver thread.
fn restore_on_driver(_id: u64) -> RaftConfig {
    RaftConfig {
        restore_off_driver: false,
        ..steady()
    }
}

/// Snapshots restored off the driver thread.
fn restore_off_driver(_id: u64) -> RaftConfig {
    RaftConfig {
        restore_off_driver: true,
        ..steady()
    }
}

/// While node 4 restores a large unit's snapshot (a 2 s restore), how long
/// it takes, at worst, to apply each of its leader's commits to another
/// unit it holds; the same over 2 s with no restore (the host's own lag);
/// and how long the restore took. Checks that the large unit's copy ended
/// equal to the leader's.
fn other_unit_lag_during_a_restore(
    name: &str,
    config: fn(u64) -> RaftConfig,
) -> (Duration, Duration, Duration) {
    let mut c = Cluster::with_config(name, config);
    let (ua, ub) = (
        Engine::unit_of_tenant(TENANT + 30),
        Engine::unit_of_tenant(TENANT + 31),
    );
    let l = lead_both(&c, ua, ub);
    fill(&c, ua, TENANT + 30, 8);
    let last = c.replicas[&l].node.node().committed(ua.0);
    for id in VOTERS {
        until("the log trimmed", || {
            let r = &c.replicas[&id];
            let _ = r.engine.checkpoint();
            r.node
                .node()
                .log_first_index(ua.0)
                .is_none_or(|f| f > last.saturating_sub(2))
                .then_some(())
        });
    }
    c.start(4);
    // Node 4 first holds the small unit and follows it.
    add_learner(&c, ub, 4);
    c.put(ub, &key(TENANT + 31, 0), b"w");
    let caught_up = |c: &Cluster| {
        c.replicas[&4].engine.last_applied_of(ub) >= c.replicas[&l].engine.last_applied_of(ub)
    };
    until("node 4 following the small unit", || {
        caught_up(&c).then_some(())
    });
    // The lag with no restore, over 2 s of the same commits.
    let mut base = Duration::ZERO;
    let mut i = 1u64;
    let quiet = Instant::now();
    while quiet.elapsed() < Duration::from_secs(2) {
        c.put(ub, &key(TENANT + 31, i), b"w");
        let t0 = Instant::now();
        until("node 4 applying the small unit's commit", || {
            caught_up(&c).then_some(())
        });
        base = base.max(t0.elapsed());
        i += 1;
        std::thread::sleep(Duration::from_millis(10));
    }
    // Now its copy of the large unit comes as a snapshot, slow to restore.
    c.replicas[&4]
        .node
        .node()
        .set_restore_delay(Duration::from_secs(2));
    let want = c.replicas[&l].engine.unit_checksum(ua).unwrap();
    add_learner(&c, ua, 4);
    let started = Instant::now();
    let mut worst = Duration::ZERO;
    let first = i;
    while c.replicas[&4].engine.unit_checksum(ua).unwrap() != want {
        assert!(
            started.elapsed() < Duration::from_secs(60),
            "node 4 never restored the large unit"
        );
        c.put(ub, &key(TENANT + 31, i), b"w");
        let t0 = Instant::now();
        until("node 4 applying the small unit's commit", || {
            caught_up(&c).then_some(())
        });
        worst = worst.max(t0.elapsed());
        i += 1;
        std::thread::sleep(Duration::from_millis(10));
    }
    let took = started.elapsed();
    eprintln!(
        "{name}: large unit restored on node 4 after {took:?}; {} commits to the other unit meanwhile, slowest applied there after {worst:?} ({base:?} with no restore)",
        i - first
    );
    // The copy follows later writes.
    c.put(ua, &key(TENANT + 30, u64::MAX - 1), b"after");
    until("the copy follows the log", || {
        (c.try_get(4, &key(TENANT + 30, u64::MAX - 1))
            .ok()?
            .as_deref()
            == Some(&b"after"[..]))
        .then_some(())
    });
    (worst, base, took)
}

/// A follower restores a snapshot that came as a file on a thread of its
/// own: while a slow restore of one unit runs, the node goes on applying
/// another unit's commits. Restored on the driver (as before), the other
/// unit waits for the whole restore.
#[test]
fn a_follower_restores_a_snapshot_off_its_driver() {
    let (before, _, _) = other_unit_lag_during_a_restore("restore-on-driver", restore_on_driver);
    assert!(
        before >= Duration::from_millis(1500),
        "on the driver the other unit waits for the restore ({before:?})"
    );
    // Off the driver the other unit never waits for the restore: its
    // slowest commit stays under half the restore's own time (on the driver
    // it waits for nearly all of it). A loaded host stalls one commit now
    // and then (1 s of a 13.6 s restore, the base 20 ms, SE2345), so the
    // bound is the restore's length, not the idle host's lag.
    let (after, base, took) =
        other_unit_lag_during_a_restore("restore-off-driver", restore_off_driver);
    assert!(
        after < took / 2,
        "off the driver the other unit doesn't wait ({after:?} of a {took:?} restore; {base:?} with no restore)"
    );
}

/// Node 4's peers send it snapshots whole, as to a node of an older build.
fn whole_to_4(_id: u64) -> RaftConfig {
    RaftConfig {
        whole_snapshot_peers: vec![4],
        ..steady()
    }
}

/// A leader sends a node of an older build (one that can't take chunks) a
/// snapshot whole, inside its message: the copy arrives with no chunk.
#[test]
fn a_node_of_an_older_build_gets_snapshots_whole() {
    let mut c = Cluster::with_config("whole", whole_to_4);
    let unit = Engine::unit_of_tenant(TENANT + 32);
    c.replicas[&1].node.start_unit(unit, &VOTERS).unwrap();
    let l = c.leader(unit);
    fill(&c, unit, TENANT + 32, 4);
    let last = c.replicas[&l].node.node().committed(unit.0);
    for id in VOTERS {
        until("the log trimmed", || {
            let r = &c.replicas[&id];
            let _ = r.engine.checkpoint();
            r.node
                .node()
                .log_first_index(unit.0)
                .is_none_or(|f| f > last.saturating_sub(2))
                .then_some(())
        });
    }
    c.start(4);
    let before = voters_stats(&c);
    add_learner(&c, unit, 4);
    let want = c.replicas[&l].engine.unit_checksum(unit).unwrap();
    until("node 4's copy", || {
        (c.replicas[&4].engine.unit_checksum(unit).unwrap() == want).then_some(())
    });
    let after = voters_stats(&c);
    assert!(
        after.snapshot_bytes_sent - before.snapshot_bytes_sent >= 4 << 20,
        "the snapshot went"
    );
    assert_eq!(
        c.replicas[&4].node.node().stats().snapshot_bytes_received,
        0,
        "no chunk reached node 4"
    );
    // Once it can take chunks, the leader sends them.
    c.replicas[&l].node.node().set_whole_snapshot_peers([]);
    c.put(unit, &key(TENANT + 32, u64::MAX - 1), b"after");
    until("the copy follows the log", || {
        (c.try_get(4, &key(TENANT + 32, u64::MAX - 1))
            .ok()?
            .as_deref()
            == Some(&b"after"[..]))
        .then_some(())
    });
}

/// SE621: a durable unit's log is trimmed below its applied index, so a
/// checkpoint that flushed while entries went on applying still trims. On
/// OCI's bulk load (M5 SQL, 28 Nov) every checkpoint found the applied
/// index moved during the store's flush and trimmed nothing: 20 GB of
/// log, all held in memory.
#[test]
fn a_durable_units_log_is_trimmed_below_its_applied_index() {
    let c = Cluster::new("trim-below");
    let unit = Engine::unit_of_tenant(TENANT + 30);
    c.replicas[&1].node.start_unit(unit, &VOTERS).unwrap();
    for i in 0..20u64 {
        c.put(unit, &key(TENANT + 30, i), b"v");
    }
    c.converged(unit);
    for r in c.replicas.values() {
        let n = r.node.node();
        let applied = n.applied(unit.0);
        assert!(applied > 10, "applied {applied}");
        // The store flushed up to here; entries applied since.
        let up_to = applied - 3;
        assert!(
            n.compact_durable(unit.0, up_to),
            "not trimmed at {up_to} (applied {applied})"
        );
        until("the log trimmed on disk", || {
            (n.log_first_index(unit.0) == Some(up_to + 1)).then_some(())
        });
    }
    // The trimmed logs go on committing and stay equal.
    c.put(unit, &key(TENANT + 30, 99), b"after");
    c.converged(unit);
}

/// SE621: under a steady stream of commits, checkpoints keep the log
/// short: each one trims to what was applied before its flush, or to an
/// observer's floor trailing it. Before, a unit whose floor was below its
/// applied index was skipped, and the change log's floor always trails
/// under load (OCI's first rerun: 2.3 GB of log, 3.3 GB RSS, 5 minutes in).
#[test]
fn checkpoints_trim_the_log_while_writes_go_on() {
    let c = Cluster::new("trim-busy");
    let unit = Engine::unit_of_tenant(TENANT + 31);
    c.replicas[&1].node.start_unit(unit, &VOTERS).unwrap();
    c.put(unit, &key(TENANT + 31, 0), b"v");
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let trimmed = std::thread::scope(|s| {
        for w in 0..4u64 {
            let (c, stop) = (&c, Arc::clone(&stop));
            s.spawn(move || {
                let mut i = 0u64;
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    c.put(unit, &key(TENANT + 31, 1 + w * 1_000_000 + i), &[5u8; 512]);
                    i += 1;
                }
            });
        }
        let mut trimmed = 0;
        let until = Instant::now() + Duration::from_secs(3);
        while Instant::now() < until {
            for r in c.replicas.values() {
                // An observer's floor a little behind the applied index,
                // as the change log's always is under load.
                let behind = r.node.node().applied(unit.0).saturating_sub(2);
                r.engine.set_log_floors("test", &[(unit, behind)]).unwrap();
                trimmed += r.engine.checkpoint().unwrap();
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        trimmed
    });
    assert!(trimmed > 0, "no checkpoint trimmed while writes went on");
    for r in c.replicas.values() {
        let n = r.node.node();
        let first = n.log_first_index(unit.0).unwrap_or(0);
        let applied = n.applied(unit.0);
        assert!(
            first > 1,
            "log never trimmed (first {first}, applied {applied})"
        );
    }
}

/// SE621: a node restarted with a long untrimmed log (an older build's,
/// after a bulk load) holds in memory only what its store lacks: the log
/// is trimmed at open to the store's applied index. Before, recovery read
/// every entry into memory (OCI: 32 GB of RSS for a 19 GB log, and an OOM
/// kill under a 4 GiB cap).
#[test]
fn a_restart_holds_only_what_the_store_lacks() {
    // A 1 MiB tail kept at open (64 MiB by default), so a 24 MB log shows
    // the trim.
    let mut c = Cluster::with_config("restart-trim", |_| RaftConfig {
        retain_log_bytes: 1 << 20,
        ..fast()
    });
    let tenant = TENANT + 32;
    let unit = Engine::unit_of_tenant(tenant);
    c.replicas[&1].node.start_unit(unit, &VOTERS).unwrap();
    // An observer's floor keeps every entry while the stores flush, as
    // the old build's racing checkpoints did.
    for r in c.replicas.values() {
        r.engine.set_log_floors("test", &[(unit, 1)]).unwrap();
    }
    fill(&c, unit, tenant, 24);
    c.converged(unit);
    let victim = VOTERS.into_iter().find(|id| *id != c.leader(unit)).unwrap();
    {
        let r = &c.replicas[&victim];
        r.engine.checkpoint().unwrap();
        // SE895: the floor keeps the whole log on disk, not in memory: a
        // group holds only its 4 MiB tail of written entries.
        let held = r.node.node().log_mem_bytes();
        assert!(
            held < 6 << 20,
            "a lagging floor held {held} bytes of log in memory"
        );
        let first = r.node.node().log_first_index(unit.0);
        assert!(
            first.is_some_and(|f| f <= 10),
            "the log was trimmed: first {first:?}"
        );
        // The floor goes; no checkpoint runs before the stop.
        r.engine
            .set_log_floors("test", &[(unit, u64::MAX)])
            .unwrap();
    }
    c.kill(victim);
    c.start(victim);
    let n = c.replicas[&victim].node.node().clone();
    let mem = n.log_mem_bytes();
    assert!(mem < 6 << 20, "recovery held {mem} bytes of log in memory");
    // (None: every entry it held was trimmed.)
    until("the log trimmed on disk at open", || {
        n.log_first_index(unit.0)
            .is_none_or(|f| f > 20)
            .then_some(())
    });
    // The replica still takes part: new writes reach it.
    c.put(unit, &key(tenant, 1 << 40), b"after");
    c.converged(unit);
}

/// SE935: the trim at open is on disk before the node is handed out, not
/// written in the driver's first turn. An apply observer that registers
/// after open (the change log, apply-time indexes) checks the log's first
/// index and then reads from it; a trim landing in between left the
/// change log unstarted after a `kill -9` ("the log of unit ... no longer
/// holds entry 1, which an observer needs"). Before: the first index of a
/// reopened replica whose driver hadn't run was still 1.
#[test]
fn the_trim_at_open_is_written_before_the_node_is_handed_out() {
    // No tail kept below the store's applied index, so a few writes show
    // the trim.
    let mut c = Cluster::with_config("open-trim", |_| RaftConfig {
        retain_log_bytes: 0,
        ..fast()
    });
    let tenant = TENANT + 34;
    let unit = Engine::unit_of_tenant(tenant);
    c.replicas[&1].node.start_unit(unit, &VOTERS).unwrap();
    for r in c.replicas.values() {
        r.engine.set_log_floors("test", &[(unit, 1)]).unwrap();
    }
    for i in 0..40u64 {
        c.put(unit, &key(tenant, i), b"v");
    }
    c.converged(unit);
    let victim = VOTERS.into_iter().find(|id| *id != c.leader(unit)).unwrap();
    {
        let r = &c.replicas[&victim];
        r.engine.checkpoint().unwrap();
        // The floor goes; no checkpoint runs before the stop, so only the
        // open trims.
        r.engine
            .set_log_floors("test", &[(unit, u64::MAX)])
            .unwrap();
        assert!(
            r.node
                .node()
                .log_first_index(unit.0)
                .is_some_and(|f| f <= 10),
            "the log was trimmed before the stop"
        );
    }
    c.kill(victim);
    let (engine, node) = c.open_replica(victim);
    let applied = engine.last_applied_of(unit);
    let first = node.node().log_first_index(unit.0);
    println!("reopened, driver not started: applied {applied}, log first index {first:?}");
    assert!(
        applied >= 40,
        "the store holds the writes: applied {applied}"
    );
    assert!(
        first.is_none_or(|f| f > 20),
        "the open trim isn't on disk yet: first index {first:?} (applied {applied})"
    );
    // An observer registering now reads what the first index promises.
    assert!(engine.log_first_index_of(unit) == first);
    node.close();
    drop(node);
    drop(engine);
    c.start(victim);
    c.put(unit, &key(tenant, 1 << 40), b"after");
    c.converged(unit);
}

/// SE621: a leader keeps the entries a replica stopped for a moment still
/// lacks, so the replica catches up from the log, not from a snapshot of
/// the whole unit. With trims that ignored the replicas, a replica that
/// missed a few entries while it restarted made the leader export the
/// whole unit (OCI's rerun: 28.9 GB, 7 minutes, during the measured runs).
#[test]
fn a_replica_back_from_a_short_stop_catches_up_from_the_log() {
    let mut c = Cluster::new("short-stop");
    let tenant = TENANT + 33;
    let unit = Engine::unit_of_tenant(tenant);
    c.replicas[&1].node.start_unit(unit, &VOTERS).unwrap();
    for i in 0..10u64 {
        c.put(unit, &key(tenant, i), b"v");
    }
    c.converged(unit);
    let leader = c.leader(unit);
    let away = VOTERS.into_iter().find(|id| *id != leader).unwrap();
    for r in c.replicas.values() {
        r.engine.checkpoint().unwrap();
    }
    c.kill(away);
    for i in 10..20u64 {
        c.put(unit, &key(tenant, i), b"w");
    }
    // Every replica left trims as far as it may.
    for r in c.replicas.values() {
        r.engine.checkpoint().unwrap();
    }
    let built = |c: &Cluster| {
        c.replicas[&c.leader(unit)]
            .node
            .node()
            .stats()
            .snapshots_built
    };
    let before = built(&c);
    c.start(away);
    c.put(unit, &key(tenant, 99), b"after");
    c.converged(unit);
    assert_eq!(
        built(&c),
        before,
        "the replica got a snapshot instead of the log"
    );
}

/// SE2171: a replica that falls further behind than `retain_log_bytes`
/// but by less than its unit holds (a follower on a slow disk during a
/// bulk load) catches up from the log, not from a snapshot of the whole
/// unit: a snapshot would weigh more than the log it replaces. Before, the
/// leader trimmed at `retain_log_bytes` and sent the unit (OCI 11 Dec: a
/// follower 320 MB behind 80 s into a prepare got snapshots of 2.6, 10.7
/// and 23.4 GB while the load went on, and never caught up).
#[test]
fn a_replica_behind_by_less_than_its_unit_catches_up_from_the_log() {
    let mut c = Cluster::with_config("behind-unit", |_| RaftConfig {
        retain_log_bytes: 64 << 10,
        ..fast()
    });
    let tenant = TENANT + 36;
    let unit = Engine::unit_of_tenant(tenant);
    c.replicas[&1].node.start_unit(unit, &VOTERS).unwrap();
    // A 4 MB unit of values that don't compress (the estimate is the
    // store's size on disk, compressed).
    let mut x = 0x9E37_79B9_7F4A_7C15u64;
    for batch in 0..4u64 {
        until("a filling commit", || {
            let l = c.leader(unit);
            let e = &c.replicas[&l].engine;
            let mut t = e.begin(TxnOptions::default()).ok()?;
            for i in 0..256 {
                let v: Vec<u8> = (0..4096)
                    .map(|_| {
                        x ^= x << 13;
                        x ^= x >> 7;
                        x ^= x << 17;
                        x.to_le_bytes()[0]
                    })
                    .collect();
                t.put(key(tenant, batch * 256 + i), Bytes::from(v)).ok()?;
            }
            t.commit().ok()?.wait().ok()
        });
    }
    c.converged(unit);
    let leader = c.leader(unit);
    let away = VOTERS.into_iter().find(|id| *id != leader).unwrap();
    for r in c.replicas.values() {
        r.engine.checkpoint().unwrap();
    }
    let size = c.replicas[&leader].engine.unit_bytes(unit);
    assert!(size > 1 << 20, "the unit's estimate: {size} bytes");
    c.kill(away);
    // 400 KiB missed: past what the leader keeps by `retain_log_bytes`
    // (64 KiB), far below the unit's 4 MB.
    for i in 0..400u64 {
        c.put(unit, &key(tenant, 1 << 30 | i), &[3u8; 1024]);
    }
    for r in c.replicas.values() {
        r.engine.checkpoint().unwrap();
    }
    let built = |c: &Cluster| -> u64 {
        c.replicas
            .values()
            .map(|r| r.node.node().stats().snapshots_built)
            .sum()
    };
    let before = built(&c);
    c.start(away);
    c.put(unit, &key(tenant, 1 << 31), b"after");
    c.converged(unit);
    assert_eq!(
        built(&c),
        before,
        "the replica got a snapshot of the whole unit instead of the log"
    );
}

/// SE682: a snapshot a leader builds for a lagging replica keeps the log
/// above its index until the replica has it, so the replica installs it
/// and catches up from the log while writes and checkpoints go on. Before,
/// a checkpoint's trim past the snapshot's index (during its build or its
/// transfer) made it useless: the leader dropped it and built another, and
/// under steady writes the replica never caught up (n-bulk's OCI rerun:
/// 28.9 GB snapshots built for 6-10 minutes each, one after another).
#[test]
fn a_snapshot_for_a_lagging_replica_is_sent_and_used_while_writes_and_trims_go_on() {
    // Little log kept for replicas, so a stopped replica needs a snapshot.
    let mut c = Cluster::with_config("snap-pin", |_| RaftConfig {
        retain_log_bytes: 64 << 10,
        // These test the snapshot path: no unit-size estimate (SE2171).
        unit_bytes: Some(UnitBytes::new(|_| 0)),
        ..steady()
    });
    let tenant = TENANT + 34;
    let unit = Engine::unit_of_tenant(tenant);
    c.replicas[&1].node.start_unit(unit, &VOTERS).unwrap();
    fill(&c, unit, tenant, 8);
    c.converged(unit);
    let leader = c.leader(unit);
    let away = VOTERS.into_iter().find(|id| *id != leader).unwrap();
    c.kill(away);
    // It misses more than the leader keeps for it.
    for i in 0..400u64 {
        c.put(unit, &key(tenant, 1 << 30 | i), &[3u8; 1024]);
    }
    for r in c.replicas.values() {
        r.engine.checkpoint().unwrap();
    }
    // The transfer takes a few seconds: writes and trims go on meanwhile.
    for r in c.replicas.values() {
        r.node.node().set_snapshot_rate(2 << 20);
    }
    // Snapshots built on every node (a leader change meanwhile counts too).
    let built = |c: &Cluster| -> u64 {
        c.replicas
            .values()
            .map(|r| r.node.node().stats().snapshots_built)
            .sum()
    };
    let before = built(&c);
    c.start(away);
    c.replicas[&away].node.node().set_snapshot_rate(2 << 20);
    let started = Instant::now();
    let mut i = 0u64;
    let caught_up = loop {
        let k = key(tenant, 1 << 31 | i);
        // 4 KiB a write: more than the leader keeps for a lagging replica
        // (64 KiB here) is written while the snapshot is built and sent.
        c.put(unit, &k, &[4u8; 4096]);
        for r in c.replicas.values() {
            r.engine.checkpoint().unwrap();
        }
        // A write from after it came back has reached it.
        // (Writes go on for a while after the transfer: a replica given a
        // snapshot it can't catch up from needs another.)
        if i > 60
            && c.try_get(away, &key(tenant, 1 << 31 | (i - 10)))
                .ok()
                .flatten()
                .is_some()
        {
            break true;
        }
        if started.elapsed() > Duration::from_secs(60) {
            break false;
        }
        i += 1;
        std::thread::sleep(Duration::from_millis(10));
    };
    let n = built(&c) - before;
    eprintln!(
        "snap-pin: caught up {caught_up} after {:?}, {i} writes, {n} snapshots built",
        started.elapsed()
    );
    for (id, r) in &c.replicas {
        eprintln!("snap-pin: node {id} {:?}", r.node.node().stats());
    }
    assert!(
        caught_up,
        "the replica never caught up while writes went on ({n} snapshots built)"
    );
    assert_eq!(n, 1, "the leader built {n} snapshots for one replica");
    c.converged(unit);
}

/// SE1140: a snapshot that takes a while to be offered once its file is
/// written (a large unit's export on a busy host) is still the only one
/// built for the replica. The group was marked as no longer building
/// before the snapshot was offered: a driver turn in between found
/// raft-rs's asks from during the build and started a second build of the
/// whole unit at once (the build VM's 3 GB moves: a second 3.2 GB snapshot
/// built while the first was being sent, which then trimmed the log past
/// the first while the target restored it, and was sent too).
#[test]
fn a_snapshot_slow_to_be_offered_is_the_only_one_built_for_its_replica() {
    let mut c = Cluster::with_config("snap-offer", |_| RaftConfig {
        retain_log_bytes: 64 << 10,
        // These test the snapshot path: no unit-size estimate (SE2171).
        unit_bytes: Some(UnitBytes::new(|_| 0)),
        ..fast()
    });
    let tenant = TENANT + 35;
    let unit = Engine::unit_of_tenant(tenant);
    c.replicas[&1].node.start_unit(unit, &VOTERS).unwrap();
    fill(&c, unit, tenant, 8);
    c.converged(unit);
    let leader = c.leader(unit);
    let away = VOTERS.into_iter().find(|id| *id != leader).unwrap();
    c.kill(away);
    for i in 0..400u64 {
        c.put(unit, &key(tenant, 1 << 30 | i), &[3u8; 1024]);
    }
    for r in c.replicas.values() {
        r.engine.checkpoint().unwrap();
        r.node
            .node()
            .set_snapshot_offer_delay(Duration::from_millis(1500));
    }
    let built = |c: &Cluster| -> u64 {
        c.replicas
            .values()
            .map(|r| r.node.node().stats().snapshots_built)
            .sum()
    };
    let before = built(&c);
    c.start(away);
    let started = Instant::now();
    let mut i = 0u64;
    let caught_up = loop {
        c.put(unit, &key(tenant, 1 << 31 | i), b"w");
        if i > 20
            && c.try_get(away, &key(tenant, 1 << 31 | (i - 5)))
                .ok()
                .flatten()
                .is_some()
        {
            break true;
        }
        if started.elapsed() > Duration::from_secs(60) {
            break false;
        }
        i += 1;
        std::thread::sleep(Duration::from_millis(10));
    };
    // Builds still running finish (and are counted) before the count.
    std::thread::sleep(Duration::from_millis(2500));
    let n = built(&c) - before;
    eprintln!(
        "snap-offer: caught up {caught_up} after {:?}, {i} writes, {n} snapshots built",
        started.elapsed()
    );
    assert!(
        caught_up,
        "the replica never caught up ({n} snapshots built)"
    );
    assert_eq!(n, 1, "the leader built {n} snapshots for one replica");
    c.converged(unit);
}

/// A replica restores the leader's snapshot slowly (3 s) while 1 KiB writes
/// go on: returns whether it caught up, and the
/// snapshots built, snapshot bytes sent and pins let go meanwhile.
fn slow_restore(name: &str, tenant: u64) -> (bool, u64, u64, u64) {
    let mut c = Cluster::with_config(name, |_| RaftConfig {
        retain_log_bytes: 64 << 10,
        // These test the snapshot path: no unit-size estimate (SE2171).
        unit_bytes: Some(UnitBytes::new(|_| 0)),
        snapshot_pin_bytes: 64 << 10,
        ..steady()
    });
    let unit = Engine::unit_of_tenant(tenant);
    c.replicas[&1].node.start_unit(unit, &VOTERS).unwrap();
    fill(&c, unit, tenant, 8);
    c.converged(unit);
    let leader = c.leader(unit);
    let away = VOTERS.into_iter().find(|id| *id != leader).unwrap();
    c.kill(away);
    for i in 0..400u64 {
        c.put(unit, &key(tenant, 1 << 30 | i), &[3u8; 1024]);
    }
    for r in c.replicas.values() {
        r.engine.checkpoint().unwrap();
        // The restarted replica's restore starts after its delay is set.
        r.node
            .node()
            .set_snapshot_offer_delay(Duration::from_millis(500));
    }
    let stat = |c: &Cluster, f: fn(&sprig_raft::NodeStats) -> u64| -> u64 {
        c.replicas.values().map(|r| f(&r.node.node().stats())).sum()
    };
    let (built0, sent0, gone0) = (
        stat(&c, |s| s.snapshots_built),
        stat(&c, |s| s.snapshot_bytes_sent),
        stat(&c, |s| s.snapshots_abandoned),
    );
    c.start(away);
    c.replicas[&away]
        .node
        .node()
        .set_restore_delay(Duration::from_secs(3));
    let started = Instant::now();
    // A fixed amount of log while the replica receives and restores (600
    // KiB: past the 64 KiB pin, far below the ~8 MB snapshot), not "until it
    // caught up": on a loaded host a slow catch-up made the writes go on
    // until the log above the snapshot passed the snapshot's own size, and
    // the leader rightly built a second one (m10follow, SE1535).
    let writes: u64 = 600;
    for i in 0..writes {
        c.put(unit, &key(tenant, 1 << 31 | i), &[5u8; 1024]);
        if i.is_multiple_of(50) {
            let l = c.leader(unit);
            let _ = c.replicas[&l].engine.checkpoint();
        }
        std::thread::sleep(Duration::from_millis(5));
    }
    let i = writes;
    let last = key(tenant, 1 << 31 | (writes - 1));
    let caught_up = loop {
        if c.try_get(away, &last).ok().flatten().is_some() {
            break true;
        }
        if started.elapsed() > Duration::from_secs(180) {
            break false;
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    std::thread::sleep(Duration::from_millis(1500));
    let built = stat(&c, |s| s.snapshots_built) - built0;
    let sent = stat(&c, |s| s.snapshot_bytes_sent) - sent0;
    let gone = stat(&c, |s| s.snapshots_abandoned) - gone0;
    eprintln!(
        "{name}: caught up {caught_up} after {:?}, {i} writes, {built} built, {sent} bytes sent, {gone} let go",
        started.elapsed()
    );
    if caught_up {
        c.converged(unit);
    }
    (caught_up, built, sent, gone)
}

/// SE1520: one snapshot per move, whatever the restore costs. Writes during
/// the slow restore pass `snapshot_pin_bytes` (64 KiB here) but stay far
/// below the snapshot's own size, so the leader keeps the log above the
/// snapshot and the replica catches up from it. Before: the pin went at
/// 64 KiB and the leader built more whole snapshots (the OCI 50 GB move's
/// second snapshot, 271 MB written during its 837 s restore).
#[test]
fn a_long_restore_keeps_the_log_its_snapshot_needs() {
    let (caught_up, built, sent, gone) = slow_restore("slow-restore-pin", TENANT + 36);
    assert!(
        caught_up,
        "the replica never caught up ({built} snapshots built)"
    );
    assert_eq!(gone, 0, "the leader let its snapshot go during the restore");
    assert_eq!(
        built, 1,
        "the leader built {built} snapshots for one replica"
    );
    assert!(
        sent < 12 << 20,
        "{sent} snapshot bytes sent: more than one file"
    );
}

/// SE1520, after the install: a replica that restored the leader's
/// snapshot and then fell behind again (here: it stops right after the
/// restore while 400 KiB more are written, past `retain_log_bytes`) catches
/// up from the log when it comes back, because the leader keeps up to the
/// snapshot's size of log for it. Before: the leader trimmed at
/// `retain_log_bytes` and built a second whole snapshot (m10stall's 10 GB
/// move, whose slow target replayed the log for minutes after its restore).
#[test]
fn a_replica_behind_after_its_restore_catches_up_from_the_log() {
    let mut c = Cluster::with_config("after-restore", |_| RaftConfig {
        retain_log_bytes: 64 << 10,
        // These test the snapshot path: no unit-size estimate (SE2171).
        unit_bytes: Some(UnitBytes::new(|_| 0)),
        snapshot_pin_bytes: 64 << 10,
        ..steady()
    });
    let tenant = TENANT + 37;
    let unit = Engine::unit_of_tenant(tenant);
    c.replicas[&1].node.start_unit(unit, &VOTERS).unwrap();
    fill(&c, unit, tenant, 8);
    c.converged(unit);
    let leader = c.leader(unit);
    let away = VOTERS.into_iter().find(|id| *id != leader).unwrap();
    c.kill(away);
    for i in 0..400u64 {
        c.put(unit, &key(tenant, 1 << 30 | i), &[3u8; 1024]);
    }
    for r in c.replicas.values() {
        r.engine.checkpoint().unwrap();
    }
    let built = |c: &Cluster| -> u64 {
        c.replicas
            .values()
            .map(|r| r.node.node().stats().snapshots_built)
            .sum()
    };
    let before = built(&c);
    // Back, it gets the snapshot (its log was trimmed past it) and restores.
    c.start(away);
    let last_down = key(tenant, (1 << 30) + 399);
    until("the replica restored the snapshot", || {
        c.try_get(away, &last_down).ok().flatten()
    });
    let after_install = built(&c) - before;
    // It stops again; 400 KiB more are written and the leader checkpoints.
    c.kill(away);
    for i in 0..400u64 {
        c.put(unit, &key(tenant, 1 << 31 | i), &[4u8; 1024]);
        if i.is_multiple_of(50) {
            let l = c.leader(unit);
            c.replicas[&l].engine.checkpoint().unwrap();
        }
    }
    let l = c.leader(unit);
    c.replicas[&l].engine.checkpoint().unwrap();
    c.start(away);
    let last = key(tenant, (1 << 31) + 399);
    until("the replica caught up", || {
        c.try_get(away, &last).ok().flatten()
    });
    std::thread::sleep(Duration::from_millis(1500));
    let total = built(&c) - before;
    eprintln!("after-restore: {after_install} built for the install, {total} in all");
    assert_eq!(
        total, after_install,
        "the leader built another snapshot for a replica it had just sent one"
    );
    c.converged(unit);
}

/// SE1151: a replica reports what its unit's log holds (trim point, last
/// index, bytes) and the floors on it; a floor below the applied index
/// keeps the log above it through checkpoints, and once it moves the next
/// checkpoint trims (SE1150: what a follower's archive floor now does).
#[test]
fn a_replica_reports_its_log_and_the_floor_holding_it() {
    let c = Cluster::with_config("log-held", |_| fast());
    let tenant = TENANT + 41;
    let unit = Engine::unit_of_tenant(tenant);
    c.replicas[&1].node.start_unit(unit, &VOTERS).unwrap();
    for r in c.replicas.values() {
        r.engine.set_log_floors("test", &[(unit, 1)]).unwrap();
    }
    fill(&c, unit, tenant, 4);
    c.converged(unit);
    let f = VOTERS.into_iter().find(|id| *id != c.leader(unit)).unwrap();
    let r = &c.replicas[&f];
    let node = r.node.node();
    r.engine.checkpoint().unwrap();
    let applied = node.applied(unit.0);
    let held = node.log_held(unit.0).unwrap();
    // The group starts after its first few entries (its creation); the
    // floor at 1 keeps everything after that through the checkpoint.
    assert!(held.trimmed_to < 8, "{held:?}");
    assert!(held.last >= applied, "{held:?} applied {applied}");
    assert!(held.bytes >= 4 << 20, "{held:?}");
    assert_eq!(
        r.engine.log_bytes_above(unit, 1),
        Some(held.bytes),
        "all of it is above the floor"
    );
    assert_eq!(node.log_bytes_above(unit.0, held.last), Some(0));
    assert_eq!(r.engine.log_floors_on(unit), vec![("test".to_owned(), 1)]);
    // The floor moves to the applied index: the next checkpoint trims.
    r.engine.set_log_floors("test", &[(unit, applied)]).unwrap();
    r.engine.checkpoint().unwrap();
    let after = node.log_held(unit.0).unwrap();
    assert!(after.trimmed_to >= applied, "{after:?} applied {applied}");
    assert!(after.bytes < 1 << 20, "{after:?}");
}

/// Trims `unit`'s log on every voter, so a new replica needs a snapshot.
fn trim_voters(c: &Cluster, unit: UnitId, leader: u64) {
    let last = c.replicas[&leader].node.node().committed(unit.0);
    for id in VOTERS {
        until("the log trimmed", || {
            let r = &c.replicas[&id];
            let _ = r.engine.checkpoint();
            r.node
                .node()
                .log_first_index(unit.0)
                .is_none_or(|f| f > last.saturating_sub(2))
                .then_some(())
        });
    }
}

/// Waits until node `id`'s copy of `unit` equals the leader's.
fn caught_up(c: &Cluster, unit: UnitId, leader: u64, id: u64, limit: Duration) -> Duration {
    let started = Instant::now();
    let want = c.replicas[&leader].engine.unit_checksum(unit).unwrap();
    loop {
        if c.replicas[&id].engine.unit_checksum(unit).unwrap() == want {
            return started.elapsed();
        }
        assert!(started.elapsed() < limit, "n{id} never caught up");
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// What one copy run measured.
struct FarRun {
    /// The local copy (node 5): from asking until caught up.
    local: Duration,
    /// The far copy (node 4), when there was one: its time and bytes.
    far: Option<(Duration, u64)>,
    /// The slowest commit of the leader's other unit meanwhile.
    worst_append: Duration,
}

/// The far peer's own pace in [`a_far_peers_seed_is_paced_and_never_holds_up_a_local_copy`].
const FAR_RATE: u64 = 8 << 20;

/// Fills a unit with `mb` MB and trims its log; then copies it to node 5 of
/// this DC (no pace of its own), and, with `far`, first starts copying it
/// to node 4 of another DC at [`FAR_RATE`]. Commits to the leader's other
/// unit go on meanwhile.
fn copy_far_and_local(name: &str, mb: u64, far: bool) -> FarRun {
    let mut c = Cluster::new(name);
    let (ua, ub) = (
        Engine::unit_of_tenant(TENANT + 30),
        Engine::unit_of_tenant(TENANT + 31),
    );
    let l = lead_both(&c, ua, ub);
    fill(&c, ua, TENANT + 30, mb);
    trim_voters(&c, ua, l);
    c.start(4);
    c.start(5);
    if far {
        for id in VOTERS {
            let f: sprig_raft::node::PeerRate = Arc::new(|p| (p == 4).then_some(FAR_RATE));
            c.replicas[&id].node.node().set_snapshot_peer_rate(Some(f));
        }
    }
    let far_started = Instant::now();
    if far {
        add_learner(&c, ua, 4);
        // The far transfer is under way before the local one is asked.
        std::thread::sleep(Duration::from_millis(300));
    }
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let worst = std::thread::scope(|s| {
        let writer = s.spawn(|| {
            let mut worst = Duration::ZERO;
            let mut i = 0u64;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                let t0 = Instant::now();
                c.put(ub, &key(TENANT + 31, i), b"w");
                worst = worst.max(t0.elapsed());
                i += 1;
                std::thread::sleep(Duration::from_millis(20));
            }
            worst
        });
        let t0 = Instant::now();
        add_learner(&c, ua, 5);
        let added = t0.elapsed();
        until("the local copy's first snapshot bytes", || {
            (c.replicas[&5].node.node().stats().snapshot_bytes_received > 0).then_some(())
        });
        let first_byte = t0.elapsed();
        caught_up(&c, ua, l, 5, Duration::from_secs(120));
        let local = t0.elapsed();
        eprintln!(
            "{name}: local copy: learner added {added:?}, first snapshot byte {first_byte:?}, caught up {local:?}"
        );
        let far = far.then(|| {
            caught_up(&c, ua, l, 4, Duration::from_secs(600));
            let took = far_started.elapsed();
            let got = c.replicas[&4].node.node().stats().snapshot_bytes_received;
            (took, got)
        });
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        let worst_append = writer.join().unwrap();
        FarRun {
            local,
            far,
            worst_append,
        }
    });
    eprintln!(
        "{name}: {mb} MB: local copy {:?}, far copy {:?}, slowest other-unit commit {:?}",
        worst.local, worst.far, worst.worst_append
    );
    worst
}

/// SE2102: a copy to another DC's node goes at that peer's own pace
/// (within 10%) on a sender thread of its own: a copy to a node of this
/// DC asked meanwhile is done within 1 s of the same copy with no far copy
/// running, and the leader's commits never wait on either.
#[test]
#[ignore = "timing: run alone (`cargo test -p sprig-raft --test engine_repl -- --ignored a_far_peers_seed`), as the step-3 gate does"]
fn a_far_peers_seed_is_paced_and_never_holds_up_a_local_copy() {
    let mb = 40;
    let alone = copy_far_and_local("far-pace-alone", mb, false);
    let with = copy_far_and_local("far-pace-with", mb, true);
    // The control: the same copy alone once more, so the gap above can be
    // read against how much one alone run differs from the next.
    let again = copy_far_and_local("far-pace-alone-again", mb, false);
    eprintln!(
        "far-pace control: local copy alone {:?}, alone again {:?} (spread {:?}); with the far seed {:?} (gap {:?})",
        alone.local,
        again.local,
        alone.local.abs_diff(again.local),
        with.local,
        with.local.saturating_sub(alone.local.min(again.local))
    );
    let (took, bytes) = with.far.unwrap();
    #[allow(clippy::cast_precision_loss)]
    let rate = bytes as f64 / took.as_secs_f64();
    #[allow(clippy::cast_precision_loss)]
    let cap = FAR_RATE as f64 * 1.1;
    eprintln!(
        "far seed: {bytes} bytes in {took:?} = {:.2} MB/s (cap {:.2}); local copy alone {:?}, with the far seed {:?}",
        rate / f64::from(1 << 20),
        cap / f64::from(1 << 20),
        alone.local,
        with.local
    );
    assert!(
        bytes >= mb << 20,
        "the far copy came as a snapshot: {bytes}"
    );
    assert!(rate <= cap, "far seed at {rate} B/s over {cap}");
    assert!(
        with.local <= alone.local + Duration::from_secs(1),
        "the local copy waited behind the far one: {:?} vs {:?} alone",
        with.local,
        alone.local
    );
    assert!(
        with.worst_append < Duration::from_secs(1),
        "a commit waited {:?}",
        with.worst_append
    );
}

/// SE2102: closing a node whose far sender is mid-transfer (at 1 MB/s, a
/// 20 MB unit: 20 s) returns at once; the far sender thread ends with it.
#[test]
fn closing_a_node_stops_its_far_sender_mid_transfer() {
    let mut c = Cluster::new("far-close");
    let (ua, ub) = (
        Engine::unit_of_tenant(TENANT + 32),
        Engine::unit_of_tenant(TENANT + 33),
    );
    let l = lead_both(&c, ua, ub);
    fill(&c, ua, TENANT + 32, 20);
    trim_voters(&c, ua, l);
    c.start(4);
    for id in VOTERS {
        let f: sprig_raft::node::PeerRate = Arc::new(|p| (p == 4).then_some(1 << 20));
        c.replicas[&id].node.node().set_snapshot_peer_rate(Some(f));
    }
    add_learner(&c, ua, 4);
    until("the far transfer under way", || {
        (c.replicas[&4].node.node().stats().snapshot_bytes_received > 0).then_some(())
    });
    let t0 = Instant::now();
    c.kill(l);
    let took = t0.elapsed();
    eprintln!("closed the leader mid far transfer in {took:?}");
    assert!(took < Duration::from_secs(5), "closing took {took:?}");
}

/// A small LCG for the XA bank below (no randomness crate here).
struct Lcg(u64);

impl Lcg {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        self.0 >> 33
    }
}

/// The XA bank's accounts: four in each of two units, 100 each.
fn bank_keys(t: u64) -> Vec<Vec<u8>> {
    (0..8).map(|i| key(t + i / 4, i % 4)).collect()
}

/// An account's balance: the number before an optional `:tag` (the
/// transfer that wrote it, for the bank's log).
fn val(v: Option<&Bytes>) -> i64 {
    v.map_or(0, |b| {
        let s = std::str::from_utf8(b).unwrap();
        s.split(':').next().unwrap().parse().unwrap()
    })
}

/// The tag of the transfer that wrote an account (`init` for the first
/// value).
fn val_tag(v: Option<&Bytes>) -> String {
    v.map_or_else(
        || "none".to_owned(),
        |b| {
            let s = std::str::from_utf8(b).unwrap();
            s.split_once(':').map_or("init", |(_, t)| t).to_owned()
        },
    )
}

/// Whether the XA bank logs each transfer (`SPRIG_XA_BANK_LOG=1`): its
/// tag, the tags it read, and the answer its client got. Values carry
/// their writer's tag, so each account's chain of writes can be walked
/// back from its final value and checked against the answers.
fn bank_log() -> bool {
    std::env::var("SPRIG_XA_BANK_LOG").is_ok_and(|v| v == "1")
}

/// One transfer of `amt` from `ka` to `kb` on replica `n`: locked reads
/// (FOR UPDATE), the new values written (tagged `tag`); XA-prepared as
/// `xid` when given, else committed. `read` gets the tags of the values
/// read.
fn bank_transfer(
    c: &Cluster,
    n: u64,
    (ka, kb): (&[u8], &[u8]),
    amt: i64,
    xid: Option<&[u8]>,
    (tag, read): (&str, &mut Vec<String>),
) -> sprig_common::Result<()> {
    let opts = TxnOptions {
        lock_wait_timeout: Some(Duration::from_millis(200)),
        ..TxnOptions::default()
    };
    let mut t = c.replicas[&n].engine.begin(opts)?;
    let mut vals = Vec::new();
    for k in [ka, kb] {
        match t.lock_get_blocking(
            &Bytes::copy_from_slice(k),
            sprig_engine::txn::LockRequest::for_update(),
        )? {
            sprig_engine::txn::Locked::Row(v) => {
                vals.push(val(v.as_ref()));
                read.push(val_tag(v.as_ref()));
            }
            sprig_engine::txn::Locked::Skipped => unreachable!(),
        }
    }
    t.put(ka.to_vec(), Bytes::from(format!("{}:{tag}", vals[0] - amt)))?;
    t.put(kb.to_vec(), Bytes::from(format!("{}:{tag}", vals[1] + amt)))?;
    match xid {
        Some(x) => t.xa_prepare(x)?.wait(),
        None => t.commit()?.wait(),
    }
}

/// `XA COMMIT` of `xid` on any replica, for up to `limit`; true once one
/// answered (or every replica says 1397 after a try whose answer was lost).
fn bank_xa_commit(c: &Cluster, xid: &[u8], limit: Duration) -> bool {
    use sprig_engine::txn::{CommitPath, Txn};
    let t0 = Instant::now();
    let mut lost = false;
    let mut refusals = Vec::new();
    while t0.elapsed() < limit {
        let mut unknown = 0;
        refusals.clear();
        for (id, r) in &c.replicas {
            let path: Arc<dyn CommitPath> = Arc::new(r.engine.clone());
            match Txn::xa_commit(&path, xid).and_then(|t| t.wait()) {
                Ok(()) => return true,
                Err(e) if e.to_string().contains("1397") => unknown += 1,
                Err(e) => {
                    lost |= !e.retryable || e.to_string().contains("outcome");
                    refusals.push(format!("n{id}: {e}"));
                }
            }
        }
        if unknown == c.replicas.len() && lost {
            return true;
        }
        std::thread::sleep(Duration::from_millis(10));
    }
    if bank_log() {
        println!("BANKXAERR {} {refusals:?}", String::from_utf8_lossy(xid));
    }
    false
}

/// One writer of the XA bank below.
struct Bank {
    c: Arc<Cluster>,
    ks: Vec<Vec<u8>>,
    units: (UnitId, UnitId),
    stop: Arc<std::sync::atomic::AtomicBool>,
    stuck: Arc<std::sync::Mutex<Vec<String>>>,
    done: Arc<std::sync::atomic::AtomicU64>,
}

impl Bank {
    /// Transfers until stopped: as XA branches (`xa`; prepared, held a
    /// moment, committed on any node), or plain commits.
    fn write(&self, w: u64, seed: u64, xa: bool) {
        use sprig_engine::txn::{CommitPath, Txn};
        use std::sync::atomic::Ordering;
        let (c, ks) = (&*self.c, &self.ks);
        let mut r = Lcg(seed * 1000 + w);
        let mut seq = 0;
        while !self.stop.load(Ordering::Relaxed) {
            let a = usize::try_from(r.next() % 8).unwrap();
            let b = (a + 1 + usize::try_from(r.next() % 7).unwrap()) % 8;
            let amt = i64::try_from(1 + r.next() % 9).unwrap();
            let n = c.leader(if a < 4 { self.units.0 } else { self.units.1 });
            seq += 1;
            let tag = format!("w{w}s{seq}");
            let mut read = Vec::new();
            let log = |what: &str, read: &[String]| {
                if bank_log() {
                    println!(
                        "BANKLOG {tag} a={a} b={b} amt={amt} read={} {what}",
                        read.join(",")
                    );
                }
            };
            if !xa {
                let got = bank_transfer(c, n, (&ks[a], &ks[b]), amt, None, (&tag, &mut read));
                log(
                    &format!(
                        "plain {}",
                        got.as_ref()
                            .map_or_else(|e| format!("err {e}"), |()| "ok".to_owned())
                    ),
                    &read,
                );
                if got.is_ok() {
                    self.done.fetch_add(1, Ordering::Relaxed);
                }
                continue;
            }
            let xid = format!("xb{w}n{seq}").into_bytes();
            let got = bank_transfer(c, n, (&ks[a], &ks[b]), amt, Some(&xid), (&tag, &mut read));
            log(
                &format!(
                    "xa-prepare {}",
                    got.as_ref()
                        .map_or_else(|e| format!("err {e}"), |()| "ok".to_owned())
                ),
                &read,
            );
            if got.is_err() {
                // Maybe prepared with its answer lost: roll it back
                // wherever it is listed.
                for r in c.replicas.values() {
                    let path: Arc<dyn CommitPath> = Arc::new(r.engine.clone());
                    let _ = Txn::xa_rollback(&path, &xid);
                }
                continue;
            }
            std::thread::sleep(Duration::from_millis(r.next() % 40));
            let ok = bank_xa_commit(c, &xid, Duration::from_secs(10));
            log(&format!("xa-commit {ok}"), &read);
            if ok {
                self.done.fetch_add(1, Ordering::Relaxed);
            } else {
                self.stuck
                    .lock()
                    .unwrap()
                    .push(String::from_utf8_lossy(&xid).into_owned());
            }
        }
    }
}

/// The XA bank's length in seconds: `SPRIG_XA_BANK_SECS`, default 8.
fn bank_secs() -> u64 {
    std::env::var("SPRIG_XA_BANK_SECS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(8)
}

/// How many of the XA bank's 4 writers write XA branches:
/// `SPRIG_XA_BANK_XA`, default 2 (the rest commit plain transfers).
fn bank_xa_writers() -> u64 {
    std::env::var("SPRIG_XA_BANK_XA")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(2)
}

/// SE2331: the M17 bank's XA shape on three Raft engines: transfers as XA
/// branches across two units (prepared on the node leading both, held a
/// moment, committed on any node), plain transfers beside them, and the
/// two units' leaderships moving all along. Money is neither made nor
/// lost, and no branch is left prepared. `SPRIG_XA_BANK_SECS` (default
/// 8) and `SPRIG_XA_BANK_SEED` set the run.
#[test]
fn an_xa_bank_across_two_units_stays_whole_while_leaderships_move() {
    within(
        XA_TEST_LIMIT + Duration::from_secs(bank_secs()),
        "an_xa_bank_across_two_units_stays_whole_while_leaderships_move",
        || {
            use sprig_engine::txn::{CommitPath, Txn};
            use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
            let secs = bank_secs();
            let seed: u64 = std::env::var("SPRIG_XA_BANK_SEED")
                .ok()
                .and_then(|s| s.parse().ok())
                .unwrap_or(7);
            let c = Arc::new(Cluster::new("xa-bank"));
            // As in a gateway: each node's resolver finishes commits across units.
            for r in c.replicas.values() {
                r.engine.start_cross_resolver().unwrap();
            }
            let t = TENANT + 60;
            let (ua, ub) = (Engine::unit_of_tenant(t), Engine::unit_of_tenant(t + 1));
            lead_both(&c, ua, ub);
            let ks = bank_keys(t);
            for (i, k) in ks.iter().enumerate() {
                c.put(if i < 4 { ua } else { ub }, k, b"100");
            }
            let stop = Arc::new(AtomicBool::new(false));
            let nxa = bank_xa_writers();
            let stuck = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
            let (xa_done, plain_done) = (Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)));
            let mut hs = Vec::new();
            for w in 0..4u64 {
                let b = Bank {
                    c: c.clone(),
                    ks: ks.clone(),
                    units: (ua, ub),
                    stop: stop.clone(),
                    stuck: stuck.clone(),
                    done: if w < nxa {
                        xa_done.clone()
                    } else {
                        plain_done.clone()
                    },
                };
                hs.push(std::thread::spawn(move || b.write(w, seed, w < nxa)));
            }
            {
                let (c, stop) = (c.clone(), stop.clone());
                hs.push(std::thread::spawn(move || {
                    let mut r = Lcg(seed * 1000 + 99);
                    while !stop.load(Ordering::Relaxed) {
                        std::thread::sleep(Duration::from_millis(20 + r.next() % 80));
                        let u = if r.next().is_multiple_of(2) { ua } else { ub };
                        let to = VOTERS[usize::try_from(r.next() % 3).unwrap()];
                        let from = c.leader(u);
                        if from != to {
                            let _ = c.replicas[&from].node.node().transfer_leader(u.0, to);
                        }
                    }
                }));
            }
            std::thread::sleep(Duration::from_secs(secs));
            stop.store(true, Ordering::Relaxed);
            for h in hs {
                h.join().unwrap();
            }
            // Every branch still listed anywhere is committed now.
            let left: Vec<Vec<u8>> = until("XA RECOVER answers", || {
                let mut all = Vec::new();
                for r in c.replicas.values() {
                    let path: Arc<dyn CommitPath> = Arc::new(r.engine.clone());
                    all.extend(Txn::xa_recover(&path));
                }
                Some(all)
            });
            for x in &left {
                bank_xa_commit(&c, x, Duration::from_secs(10));
            }
            let finals: Vec<Option<Bytes>> = ks.iter().map(|k| agreed(&c, k)).collect();
            if bank_log() {
                for (i, v) in finals.iter().enumerate() {
                    println!("BANKFINAL {i} {} {}", val(v.as_ref()), val_tag(v.as_ref()));
                }
                for x in &left {
                    println!("BANKLEFT {}", String::from_utf8_lossy(x));
                }
            }
            let vals: Vec<i64> = finals.iter().map(|v| val(v.as_ref())).collect();
            let total: i64 = vals.iter().sum();
            println!(
                "xa bank: {} XA, {} plain transfers; left prepared {left:?}; stuck {:?}; accounts {vals:?}",
                xa_done.load(Ordering::Relaxed),
                plain_done.load(Ordering::Relaxed),
                stuck.lock().unwrap()
            );
            assert!(
                nxa == 0 || xa_done.load(Ordering::Relaxed) > 10,
                "too few XA transfers"
            );
            assert_eq!(total, 800, "money made or lost: {vals:?}");
            assert!(stuck.lock().unwrap().is_empty(), "branches never committed");
        },
    );
}

/// SE2331: an XA branch across two units is prepared by one commit across
/// units whose second unit's part (the branch's `xs:` share record there)
/// is finished after the prepare was acknowledged. Here that resolution is
/// lost and the unit's leadership moves: its next leader finishes it from
/// the prepare record. The branch's row of that unit must stay held there
/// from the moment the unit is led there. Before, the new leader held only
/// the prepare commit's own keys (none), so a writer changed the branch's
/// row, and the branch's `XA COMMIT` then put back the value it had
/// computed before (a lost update). (When the record's unit isn't the
/// lowest, as with shard units, its `xa:` record is that late part: the
/// same holds for its listing.)
#[test]
fn a_prepared_xa_branch_whose_share_is_finished_by_the_next_leader_keeps_its_rows() {
    within(
        XA_TEST_LIMIT,
        "a_prepared_xa_branch_whose_share_is_finished_by_the_next_leader_keeps_its_rows",
        || {
            use sprig_engine::txn::{CommitPath, Txn};
            let c = Cluster::new("xa-late-share");
            let t = TENANT + 62;
            let (ua, ub) = (Engine::unit_of_tenant(t), Engine::unit_of_tenant(t + 1));
            let (ka, kb) = (key(t, 1), key(t + 1, 1));
            let l = lead_both(&c, ua, ub);
            c.put(ua, &ka, b"100");
            c.put(ub, &kb, b"100");
            drop_resolutions(&c.replicas[&l].engine);
            prepare_transfer(&c, l, (&ka, &kb), b"xl1");
            c.replicas[&l]
                .engine
                .txn_shared()
                .set_cross_unit_faults(None);
            let to = VOTERS.into_iter().find(|id| *id != l).unwrap();
            move_lead(&c, ub, to);
            for _ in 0..30 {
                c.replicas[&to].engine.resolve_cross_unit();
                std::thread::sleep(Duration::from_millis(10));
            }
            assert!(
                try_put(&c, to, &kb, b"77").is_err(),
                "a row the prepared branch wrote was changed on its unit's new leader"
            );
            move_lead(&c, ua, to);
            let path: Arc<dyn CommitPath> = Arc::new(c.replicas[&to].engine.clone());
            assert_eq!(Txn::xa_recover(&path), vec![b"xl1".to_vec()]);
            xa_commit_on(&c, to, b"xl1");
            assert_eq!(agreed(&c, &ka).as_deref(), Some(&b"90"[..]));
            assert_eq!(agreed(&c, &kb).as_deref(), Some(&b"110"[..]));
        },
    );
}

/// SE2331: a node that leads both units of a prepared XA branch loses the
/// branch's record unit while a writer waits for the branch's row in the
/// other unit, which it still leads. The branch's locks there pass to the
/// share's own lock owner without a gap: the writer keeps waiting. Before,
/// the node released every lock of the branch first and held the share
/// again after: the waiting writer was granted the row in between, wrote
/// it and committed, and the branch's `XA COMMIT` then put back the value
/// it had computed before (the M17 bank's lost updates: 63,998 under 3 gw
/// auto, 63,952 under spread, each right after such a commit).
#[test]
fn a_writer_waiting_for_a_prepared_branchs_row_keeps_waiting_when_its_record_unit_moves() {
    within(
        XA_TEST_LIMIT,
        "a_writer_waiting_for_a_prepared_branchs_row_keeps_waiting_when_its_record_unit_moves",
        || {
            let c = Cluster::new("xa-handover");
            let t = TENANT + 66;
            let (ua, ub) = (Engine::unit_of_tenant(t), Engine::unit_of_tenant(t + 1));
            let (ka, kb) = (key(t, 1), key(t + 1, 1));
            let l = lead_both(&c, ua, ub);
            c.put(ua, &ka, b"100");
            c.put(ub, &kb, b"100");
            prepare_transfer(&c, l, (&ka, &kb), b"xw1");
            let w = {
                let e = c.replicas[&l].engine.clone();
                let kb = Bytes::from(kb.clone());
                std::thread::spawn(move || -> sprig_common::Result<()> {
                    let opts = TxnOptions {
                        lock_wait_timeout: Some(Duration::from_secs(3)),
                        ..TxnOptions::default()
                    };
                    let mut t = e.begin(opts)?;
                    t.lock_get_blocking(&kb, sprig_engine::txn::LockRequest::for_update())?;
                    t.put(kb.to_vec(), Bytes::from_static(b"77"))?;
                    t.commit()?.wait()
                })
            };
            std::thread::sleep(Duration::from_millis(300));
            let to = VOTERS.into_iter().find(|id| *id != l).unwrap();
            move_lead(&c, ua, to);
            assert!(
                c.replicas[&l].engine.leader_epoch(ub) > 0,
                "the branch's other unit must still be led where the writer waits"
            );
            let r = w.join().unwrap();
            assert!(
                r.is_err(),
                "a writer took a prepared branch's row when its record unit moved"
            );
            xa_commit_on(&c, to, b"xw1");
            assert_eq!(agreed(&c, &ka).as_deref(), Some(&b"90"[..]));
            assert_eq!(agreed(&c, &kb).as_deref(), Some(&b"110"[..]));
        },
    );
}

/// `XA RECOVER` of the tenant on replica `id` (SE2332).
fn recover_on(c: &Cluster, id: u64, tenant: u64) -> sprig_common::Result<Vec<Vec<u8>>> {
    use sprig_engine::txn::{CommitPath, Txn};
    let path: Arc<dyn CommitPath> = Arc::new(c.replicas[&id].engine.clone());
    Txn::xa_recover_of(&path, tenant)
}

/// SE2332: `XA RECOVER` lists every prepared branch of the tenant on every
/// node, also where the branch's record unit is led by another node, and
/// while that unit's leadership moves it either lists the branch or fails
/// as retryable: never an answer without it. Before, a node listed only
/// the branches whose record unit it led, so while the leadership moved no
/// node listed the branch, and a transaction manager (or the M17 bank's
/// writer) took it for finished.
#[test]
fn xa_recover_lists_a_prepared_branch_on_every_node_and_never_omits_it_during_a_move() {
    within(
        XA_TEST_LIMIT,
        "xa_recover_lists_a_prepared_branch_on_every_node_and_never_omits_it_during_a_move",
        || {
            let mut c = Cluster::new("xa-recover-all");
            let t = TENANT + 68;
            let ua = Engine::unit_of_tenant(t);
            c.replicas[&1].node.start_unit(ua, &VOTERS).unwrap();
            let ka = key(t, 1);
            c.put(ua, &ka, b"100");
            let l = c.leader(ua);
            {
                let e = &c.replicas[&l].engine;
                let mut tx = e.begin(TxnOptions::default()).unwrap();
                tx.put(ka.clone(), Bytes::from_static(b"90")).unwrap();
                tx.xa_prepare(b"xr1").unwrap().wait().unwrap();
            }
            for id in VOTERS {
                let got = until("an XA RECOVER answer", || recover_on(&c, id, t).ok());
                assert_eq!(got, vec![b"xr1".to_vec()], "n{id}");
            }
            // Another tenant's XA RECOVER doesn't list it.
            assert!(recover_on(&c, l, t + 1).unwrap().is_empty());
            c.kill(l);
            let (mut answers, mut refused) = (0, 0);
            let t0 = Instant::now();
            while t0.elapsed() < Duration::from_secs(3) {
                for id in c.replicas.keys().copied().collect::<Vec<_>>() {
                    match recover_on(&c, id, t) {
                        Ok(got) => {
                            answers += 1;
                            assert_eq!(got, vec![b"xr1".to_vec()], "n{id} during the move");
                        }
                        Err(e) => {
                            refused += 1;
                            assert!(e.retryable, "n{id}: {e}");
                        }
                    }
                }
                std::thread::sleep(Duration::from_millis(5));
            }
            println!("XA RECOVER during the move: {answers} answers, {refused} retryable refusals");
            assert!(answers > 0);
            let n = c.leader(ua);
            xa_commit_on(&c, n, b"xr1");
            assert_eq!(agreed(&c, &ka).as_deref(), Some(&b"90"[..]));
            for id in c.replicas.keys().copied().collect::<Vec<_>>() {
                let got = until("an XA RECOVER answer", || recover_on(&c, id, t).ok());
                assert!(got.is_empty(), "n{id}: {got:?}");
            }
        },
    );
}

/// Moves `unit`'s leadership to replica `to`, asking again until it leads.
fn lead_on(c: &Cluster, unit: UnitId, to: u64) {
    until("the unit led on the chosen replica", || {
        if c.replicas[&to].engine.leader_epoch(unit) > 0 {
            return Some(());
        }
        let from = c.leader(unit);
        if from != to {
            let _ = c.replicas[&from].node.node().transfer_leader(unit.0, to);
        }
        std::thread::sleep(Duration::from_millis(20));
        None
    });
}

/// What the SE2356 probe saw: the lock's answer (debug text), whether it
/// was granted, its errno, whether it is retryable, and whether it says
/// the leader changed.
type TakeSeen = (String, bool, u16, bool, bool);

/// A step of a take and when it happened.
type TakeMark = (UnitId, sprig_engine::leader::TakePhase, Instant);

/// SE2356: a writer that asks for a row while a node takes the row's unit,
/// after the old lock holders were doomed and before the unit's prepared
/// XA branch holds its rows again, is refused with 1213 carrying the
/// leader-changed message (retried as a moved leader is, and not counted
/// as a deadlock). Before, row locks never checked leadership: the writer
/// got the row the prepared branch had written, committed once the unit
/// counted as led, and the branch's XA COMMIT then wrote its older value
/// over it (the XA bank above lost and made money, atomfix9's dbg3-4).
/// After the take, a writer waits behind the branch.
#[test]
#[allow(clippy::too_many_lines)]
fn a_row_lock_asked_while_a_unit_is_taken_waits_for_its_prepared_branchs_rows() {
    within(
        XA_TEST_LIMIT,
        "a_row_lock_asked_while_a_unit_is_taken_waits_for_its_prepared_branchs_rows",
        || {
            use sprig_engine::leader::TakePhase;
            use sprig_engine::locks::Wait;
            use sprig_engine::txn::LockRequest;
            use std::sync::atomic::{AtomicBool, Ordering};
            let c = Cluster::new("xa-take-window");
            let t = TENANT + 70;
            let u = Engine::unit_of_tenant(t);
            c.replicas[&1].node.start_unit(u, &VOTERS).unwrap();
            let k = Bytes::from(key(t, 1));
            c.put(u, &k, b"100");
            let l = c.leader(u);
            {
                let e = &c.replicas[&l].engine;
                let mut b = e.begin(TxnOptions::default()).unwrap();
                assert!(b.lock_blocking(&k, LockRequest::for_update()).unwrap());
                b.put(k.to_vec(), Bytes::from_static(b"90")).unwrap();
                b.xa_prepare(b"xw1").unwrap().wait().unwrap();
            }
            c.converged(u);
            let to = VOTERS.into_iter().find(|id| *id != l).unwrap();
            let seen: Arc<std::sync::Mutex<Vec<TakeSeen>>> = Arc::default();
            let fired = Arc::new(AtomicBool::new(false));
            let r = &c.replicas[&to];
            let deadlocks = r
                .engine
                .txn_shared()
                .locks()
                .stats
                .deadlocks
                .load(Ordering::Relaxed);
            {
                let (weak, k, seen, fired) =
                    (r.engine.downgrade(), k.clone(), seen.clone(), fired.clone());
                r.engine.set_take_probe(Some(Arc::new(move |unit, phase| {
                    if unit != u || phase != TakePhase::Closed || fired.swap(true, Ordering::AcqRel)
                    {
                        return;
                    }
                    let Some(e) = weak.upgrade() else { return };
                    let mut w = e.begin(TxnOptions::default()).unwrap();
                    let got =
                        w.lock_blocking(&k, LockRequest::for_update().with_wait(Wait::NoWait));
                    let (errno, retryable, moved) = match &got {
                        Ok(_) => (0, false, false),
                        Err(e) => (
                            e.protocol().mysql_errno,
                            e.retryable,
                            e.message.contains("leader changed"),
                        ),
                    };
                    seen.lock().unwrap().push((
                        format!("{got:?}"),
                        matches!(got, Ok(true)),
                        errno,
                        retryable,
                        moved,
                    ));
                    // A granted writer gives the row back at once (the old code:
                    // no restore conflict then, so the assertion below names it).
                    w.rollback();
                })));
            }
            lead_on(&c, u, to);
            r.engine.set_take_probe(None);
            let seen = seen.lock().unwrap().clone();
            assert_eq!(seen.len(), 1, "the probe ran once: {seen:?}");
            let (text, granted, errno, retryable, moved) = &seen[0];
            assert!(
                !granted,
                "a row lock inside the take must be refused, it was granted: {text}"
            );
            assert_eq!(*errno, 1213, "{text}");
            assert!(*retryable && *moved, "retried as a moved leader: {text}");
            assert_eq!(
                r.engine
                    .txn_shared()
                    .locks()
                    .stats
                    .deadlocks
                    .load(Ordering::Relaxed),
                deadlocks,
                "not counted as a deadlock"
            );
            assert_eq!(
                r.engine
                    .txn_shared()
                    .stats
                    .restore_conflicts
                    .load(Ordering::Relaxed),
                0,
                "the restore met no writer"
            );
            assert!(
                !r.engine.txn_shared().locks().is_closed(&k),
                "open again after the take"
            );
            // After the take: a writer waits behind the prepared branch.
            let mut w = r.engine.begin(TxnOptions::default()).unwrap();
            let got = w.lock_blocking(&k, LockRequest::for_update().with_wait(Wait::NoWait));
            assert!(
                got.as_ref()
                    .is_err_and(|e| e.protocol().mysql_errno != 1213),
                "the prepared branch holds the row: {got:?}"
            );
            drop(w);
            assert!(
                bank_xa_commit(&c, b"xw1", Duration::from_secs(10)),
                "XA COMMIT"
            );
            until("the branch's value on every replica", || {
                VOTERS
                    .iter()
                    .all(|id| c.try_get(*id, &k).ok().flatten().as_deref() == Some(&b"90"[..]))
                    .then_some(())
            });
        },
    );
}

/// The cost of SE2356's closed window in a mass take-over (the lead's
/// ask, 13 Dec): one replica takes `SPRIG_TAKE_UNITS` units (default
/// 100) at once while writers lock rows of units it already leads. Prints
/// the whole-table latch hold of each doom-and-close (Closing to Closed),
/// each closed window (Closed to Reopened), and the writers' lock times
/// before and during the take-over. A measurement, not a check: run with
/// `--ignored --nocapture`.
#[test]
#[ignore = "a measurement: run with --ignored --nocapture"]
#[allow(clippy::too_many_lines)]
fn a_mass_take_over_measures_the_closed_window() {
    use sprig_engine::leader::TakePhase;
    use sprig_engine::txn::LockRequest;
    use std::sync::atomic::{AtomicBool, Ordering};
    let n: u64 = std::env::var("SPRIG_TAKE_UNITS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(100);
    let c = Arc::new(Cluster::new("take-many"));
    let (taker, giver) = (2, 3);
    let units: Vec<UnitId> = (0..n)
        .map(|i| Engine::unit_of_tenant(TENANT + 200 + i))
        .collect();
    let wunits: Vec<UnitId> = (0..4)
        .map(|i| Engine::unit_of_tenant(TENANT + 190 + i))
        .collect();
    for u in units.iter().chain(&wunits) {
        c.replicas[&1].node.start_unit(*u, &VOTERS).unwrap();
    }
    for (i, u) in units.iter().enumerate() {
        c.put(*u, &key(TENANT + 200 + u64::try_from(i).unwrap(), 1), b"1");
        lead_on(&c, *u, giver);
    }
    for u in &wunits {
        lead_on(&c, *u, taker);
    }
    let marks: Arc<std::sync::Mutex<Vec<TakeMark>>> = Arc::default();
    {
        let marks = marks.clone();
        c.replicas[&taker]
            .engine
            .set_take_probe(Some(Arc::new(move |u, p| {
                marks.lock().unwrap().push((u, p, Instant::now()));
            })));
    }
    // Writers: each locks and writes a row of its own unit on the taker.
    let stop = Arc::new(AtomicBool::new(false));
    let mut hs = Vec::new();
    for (i, _) in wunits.iter().enumerate() {
        let (c, stop) = (c.clone(), stop.clone());
        hs.push(std::thread::spawn(move || {
            let k = Bytes::from(key(TENANT + 190 + u64::try_from(i).unwrap(), 1));
            let mut out: Vec<(Instant, Duration)> = Vec::new();
            while !stop.load(Ordering::Relaxed) {
                let e = &c.replicas[&taker].engine;
                let Ok(mut t) = e.begin(TxnOptions::default()) else {
                    continue;
                };
                let t0 = Instant::now();
                if t.lock_blocking(&k, LockRequest::for_update()).is_ok() {
                    out.push((t0, t0.elapsed()));
                    let _ = t.put(k.to_vec(), Bytes::from_static(b"w"));
                    let _ = t.commit().map(|c| c.wait());
                }
            }
            out
        }));
    }
    std::thread::sleep(Duration::from_secs(2));
    let started = Instant::now();
    for u in &units {
        let _ = c.replicas[&giver].node.node().transfer_leader(u.0, taker);
    }
    until("every unit taken", || {
        units
            .iter()
            .all(|u| c.replicas[&taker].engine.leader_epoch(*u) > 0)
            .then_some(())
    });
    let took = started.elapsed();
    std::thread::sleep(Duration::from_secs(1));
    stop.store(true, Ordering::Relaxed);
    let samples: Vec<(Instant, Duration)> =
        hs.into_iter().flat_map(|h| h.join().unwrap()).collect();
    c.replicas[&taker].engine.set_take_probe(None);
    let marks = marks.lock().unwrap().clone();
    let at = |u: UnitId, p: TakePhase| {
        marks
            .iter()
            .find(|(x, q, _)| *x == u && *q == p)
            .map(|m| m.2)
    };
    let (mut hold, mut window) = (Vec::new(), Vec::new());
    for u in &units {
        if let (Some(a), Some(b), Some(r)) = (
            at(*u, TakePhase::Closing),
            at(*u, TakePhase::Closed),
            at(*u, TakePhase::Reopened),
        ) {
            hold.push(b - a);
            window.push(r - b);
        }
    }
    let (first, last) = (
        marks.iter().map(|m| m.2).min().unwrap_or(started),
        marks.iter().map(|m| m.2).max().unwrap_or(started),
    );
    let pick = |during: bool| {
        let mut v: Vec<Duration> = samples
            .iter()
            .filter(|(t0, _)| (*t0 >= first && *t0 <= last) == during && (during || *t0 < first))
            .map(|(_, d)| *d)
            .collect();
        v.sort();
        v
    };
    let q = |v: &[Duration], pct: usize| {
        v.get(v.len().saturating_sub(1) * pct / 100)
            .copied()
            .unwrap_or_default()
    };
    hold.sort();
    window.sort();
    let (before, during) = (pick(false), pick(true));
    println!(
        "take-many: {} units taken in {took:?} (probe span {:?}); doom+close latch hold p50 {:?} p99 {:?} max {:?}; closed window p50 {:?} p99 {:?} max {:?}",
        hold.len(),
        last - first,
        q(&hold, 50),
        q(&hold, 99),
        hold.last().copied().unwrap_or_default(),
        q(&window, 50),
        q(&window, 99),
        window.last().copied().unwrap_or_default(),
    );
    println!(
        "take-many: other units' lock times: before n={} p50 {:?} p99 {:?} max {:?}; during n={} p50 {:?} p99 {:?} max {:?}",
        before.len(),
        q(&before, 50),
        q(&before, 99),
        before.last().copied().unwrap_or_default(),
        during.len(),
        q(&during, 50),
        q(&during, 99),
        during.last().copied().unwrap_or_default(),
    );
    assert_eq!(hold.len(), units.len(), "every take was probed");
}

/// SE2357: an `XA COMMIT` of a branch across two units whose commit
/// across units is refused part way (here the share's unit moves to
/// another node between the prepares and the commit point, as in the XA
/// bank) leaves the branch prepared, and the branch keeps its rows. Before,
/// the aborted commit released the branch's own lock owner: a writer took
/// the branch's row in the record's unit, still led here, and the branch's
/// next `XA COMMIT` wrote its older value over that writer's (the bank's
/// lost and made money: 778-817 of 800, with no guard trip).
#[test]
#[allow(clippy::too_many_lines)]
fn an_xa_commit_refused_part_way_keeps_the_branchs_rows() {
    within(
        XA_TEST_LIMIT,
        "an_xa_commit_refused_part_way_keeps_the_branchs_rows",
        || {
            use sprig_engine::locks::Wait;
            use sprig_engine::txn::{CommitPath, LockRequest, Txn};
            use std::sync::atomic::{AtomicBool, Ordering};
            let c = Arc::new(Cluster::new("xa-commit-refused"));
            let t = TENANT + 72;
            let (ua, ub) = (Engine::unit_of_tenant(t), Engine::unit_of_tenant(t + 1));
            let (ka, kb) = (key(t, 1), key(t + 1, 1));
            let l = lead_both(&c, ua, ub);
            c.put(ua, &ka, b"100");
            c.put(ub, &kb, b"100");
            prepare_transfer(&c, l, (&ka, &kb), b"xr1");
            let e = c.replicas[&l].engine.clone();
            // The XA COMMIT's coordinator, after its prepares: the share's unit
            // moves away, so the commit point is refused and the commit across
            // units aborts.
            let fired = Arc::new(AtomicBool::new(false));
            {
                let (c2, fired) = (c.clone(), fired.clone());
                e.txn_shared()
                    .set_cross_unit_faults(Some(Arc::new(move |s| {
                        if s == CrossStage::Prepared && !fired.swap(true, Ordering::AcqRel) {
                            let to = VOTERS.into_iter().find(|id| *id != l).unwrap();
                            let _ = c2.replicas[&l].node.node().transfer_leader(ub.0, to);
                            let t0 = Instant::now();
                            while c2.replicas[&l].engine.leader_epoch(ub) > 0
                                && t0.elapsed() < Duration::from_secs(10)
                            {
                                std::thread::sleep(Duration::from_millis(5));
                            }
                        }
                        CrossFault::Go
                    })));
            }
            let path: Arc<dyn CommitPath> = Arc::new(e.clone());
            let got = Txn::xa_commit(&path, b"xr1").and_then(|t| t.wait());
            e.txn_shared().set_cross_unit_faults(None);
            assert!(fired.load(Ordering::Acquire), "the fault ran");
            assert!(got.is_err(), "the commit point is refused: {got:?}");
            assert_eq!(e.leader_epoch(ub), 0, "the share's unit moved");
            assert!(
                e.leader_epoch(ua) > 0,
                "the record's unit is still led here"
            );
            assert!(
                Txn::xa_recover(&path).contains(&b"xr1".to_vec()),
                "still prepared"
            );
            // Its row in the record's unit stays held: a writer can't take it,
            // also after this node's resolver finished the aborted commit.
            for _ in 0..50 {
                e.resolve_cross_unit();
                let mut w = e.begin(TxnOptions::default()).unwrap();
                let r = w.lock_blocking(
                    &Bytes::from(ka.clone()),
                    LockRequest::for_update().with_wait(Wait::NoWait),
                );
                assert!(r.is_err(), "the prepared branch's row was released: {r:?}");
                drop(w);
                std::thread::sleep(Duration::from_millis(20));
            }
            // The branch then commits whole.
            lead_on(&c, ub, l);
            assert!(
                bank_xa_commit(&c, b"xr1", Duration::from_secs(30)),
                "XA COMMIT"
            );
            assert_eq!(agreed(&c, &ka).as_deref(), Some(&b"90"[..]));
            assert_eq!(agreed(&c, &kb).as_deref(), Some(&b"110"[..]));
        },
    );
}

/// SE2359: a transaction that locked and wrote a row on a node that didn't
/// lead the row's unit, and whose locks were doomed when that node took
/// the unit, is refused at `XA PREPARE` with 1213 (retryable, the leader
/// changed), as its COMMIT is. Before, `XA PREPARE` checked no doom and no
/// leadership: the branch was prepared from a read taken on the follower,
/// beside a branch the old leader had prepared over the same row, and both
/// committed (the XA bank's last lost updates, atomfix10 dbg2 seed 1).
#[test]
fn an_xa_prepare_whose_locks_a_leader_change_doomed_is_refused() {
    within(
        XA_TEST_LIMIT,
        "an_xa_prepare_whose_locks_a_leader_change_doomed_is_refused",
        || {
            use sprig_engine::txn::LockRequest;
            let c = Cluster::new("xa-prepare-doomed");
            let t = TENANT + 74;
            let u = Engine::unit_of_tenant(t);
            c.replicas[&1].node.start_unit(u, &VOTERS).unwrap();
            let (k, k2) = (key(t, 1), key(t, 2));
            c.put(u, &k, b"100");
            c.put(u, &k2, b"100");
            let l = c.leader(u);
            let f = VOTERS.into_iter().find(|id| *id != l).unwrap();
            let e = c.replicas[&f].engine.clone();
            // On the follower: rows locked and written there (its locks mean
            // nothing while another node leads the unit).
            let begin = |k: &Vec<u8>| {
                let mut x = e.begin(TxnOptions::default()).unwrap();
                assert!(
                    x.lock_blocking(&Bytes::from(k.clone()), LockRequest::for_update())
                        .unwrap()
                );
                x.put(k.clone(), Bytes::from_static(b"1")).unwrap();
                x
            };
            let (mut xa, plain) = (begin(&k), begin(&k2));
            // The follower takes the unit: its old lock holders are doomed.
            lead_on(&c, u, f);
            let got = xa.xa_prepare(b"xd1").and_then(|t| t.wait());
            let err = got
                .as_ref()
                .expect_err("a doomed XA PREPARE must be refused");
            assert_eq!(err.protocol().mysql_errno, 1213, "{err}");
            assert!(
                err.retryable && err.message.contains("leader changed"),
                "{err}"
            );
            let got = plain.commit().and_then(|t| t.wait());
            assert!(got.is_err(), "a doomed COMMIT is refused too: {got:?}");
            for k in [&k, &k2] {
                assert_eq!(
                    agreed(&c, k).as_deref(),
                    Some(&b"100"[..]),
                    "nothing was written"
                );
            }
            let path: Arc<dyn sprig_engine::txn::CommitPath> = Arc::new(e.clone());
            assert!(
                sprig_engine::txn::Txn::xa_recover(&path).is_empty(),
                "nothing is prepared"
            );
        },
    );
}

/// SE2371: a prepared XA branch across two units, both led by the node
/// that prepared it, keeps its rows in the share's unit when its record's
/// unit moves to another node before the share record reached the store
/// (here the share's resolution is dropped, as when the step-down comes
/// right after the prepare). Before, the share's rows were held under the
/// branch's own owner on that node; the step-down released that owner,
/// and the share record, not applied yet, couldn't be read back: a writer
/// took the row and the branch then committed over it (atomfix10 dbg4
/// seed 12, w3s135 and w1s127).
#[test]
fn a_share_keeps_its_rows_when_the_branchs_record_unit_moves_before_the_share_is_stored() {
    within(
        XA_TEST_LIMIT,
        "a_share_keeps_its_rows_when_the_branchs_record_unit_moves_before_the_share_is_stored",
        || {
            use sprig_engine::locks::Wait;
            use sprig_engine::txn::{CommitPath, LockRequest, Txn};
            let c = Cluster::new("xa-share-unstored");
            let t = TENANT + 76;
            let (ua, ub) = (Engine::unit_of_tenant(t), Engine::unit_of_tenant(t + 1));
            let (ka, kb) = (key(t, 1), key(t + 1, 1));
            let l = lead_both(&c, ua, ub);
            c.put(ua, &ka, b"100");
            c.put(ub, &kb, b"100");
            let e = c.replicas[&l].engine.clone();
            // The share's unit doesn't get its resolution: the share record
            // stays out of its store.
            e.txn_shared()
                .set_cross_unit_faults(Some(Arc::new(move |s| match s {
                    CrossStage::Resolve(u) if u == ub.0 => CrossFault::Drop,
                    _ => CrossFault::Go,
                })));
            prepare_transfer(&c, l, (&ka, &kb), b"xu1");
            let m = VOTERS.into_iter().find(|id| *id != l).unwrap();
            lead_on(&c, ua, m);
            assert_eq!(e.leader_epoch(ua), 0, "the record's unit moved");
            assert!(e.leader_epoch(ub) > 0, "the share's unit is still led here");
            for _ in 0..20 {
                let mut w = e.begin(TxnOptions::default()).unwrap();
                let r = w.lock_blocking(
                    &Bytes::from(kb.clone()),
                    LockRequest::for_update().with_wait(Wait::NoWait),
                );
                assert!(
                    r.is_err(),
                    "the prepared branch's share row was released: {r:?}"
                );
                drop(w);
                std::thread::sleep(Duration::from_millis(20));
            }
            e.txn_shared().set_cross_unit_faults(None);
            let path: Arc<dyn CommitPath> = Arc::new(e.clone());
            e.resolve_cross_unit();
            let _ = Txn::xa_recover(&path);
            assert!(
                bank_xa_commit(&c, b"xu1", Duration::from_secs(30)),
                "XA COMMIT"
            );
            assert_eq!(agreed(&c, &ka).as_deref(), Some(&b"90"[..]));
            assert_eq!(agreed(&c, &kb).as_deref(), Some(&b"110"[..]));
        },
    );
}

/// SE2370: a plain `COMMIT` whose unit's leadership left this node and came
/// back between the commit's doom check and its proposal is refused
/// (retryable): it locked under the old leadership, and another write was
/// committed while the unit was led elsewhere. Before, the proposal read
/// the unit's epoch late and went in under the new one, so the commit
/// wrote over that write (a lost update).
#[test]
fn a_commit_whose_unit_was_taken_again_after_its_doom_check_is_refused() {
    within(
        XA_TEST_LIMIT,
        "a_commit_whose_unit_was_taken_again_after_its_doom_check_is_refused",
        || {
            use sprig_engine::txn::LockRequest;
            use std::sync::Mutex;
            use std::sync::atomic::{AtomicBool, Ordering};
            use std::sync::mpsc;
            let c = Cluster::new("commit-pinned-epoch");
            let t = TENANT + 75;
            let u = Engine::unit_of_tenant(t);
            c.replicas[&1].node.start_unit(u, &VOTERS).unwrap();
            let k = Bytes::from(key(t, 1));
            c.put(u, &k, b"100");
            let l = c.leader(u);
            let other = VOTERS.into_iter().find(|id| *id != l).unwrap();
            let (at_probe_tx, at_probe) = mpsc::channel::<()>();
            let (go_on, go_on_rx) = mpsc::channel::<()>();
            let go_on_rx = Arc::new(Mutex::new(go_on_rx));
            let fired = Arc::new(AtomicBool::new(false));
            c.replicas[&l]
                .engine
                .txn_shared()
                .set_commit_probe(Some(Arc::new(move |_| {
                    if fired.swap(true, Ordering::AcqRel) {
                        return;
                    }
                    let _ = at_probe_tx.send(());
                    let _ = go_on_rx.lock().unwrap().recv();
                })));
            let outcome = std::thread::scope(|s| {
                let h = s.spawn(|| {
                    let e = &c.replicas[&l].engine;
                    let mut w = e.begin(TxnOptions::default()).unwrap();
                    assert!(w.lock_blocking(&k, LockRequest::for_update()).unwrap());
                    w.put(k.to_vec(), Bytes::from_static(b"stale")).unwrap();
                    w.commit().and_then(|c| c.wait())
                });
                at_probe.recv().unwrap();
                // Between the check and the proposal: the leadership leaves,
                // another write commits there, and the leadership comes back.
                lead_on(&c, u, other);
                c.put(u, &k, b"moved");
                lead_on(&c, u, l);
                go_on.send(()).unwrap();
                h.join().unwrap()
            });
            c.replicas[&l].engine.txn_shared().set_commit_probe(None);
            let err = outcome
                .expect_err("a commit decided under the old leadership went in under the new one");
            assert!(err.retryable, "{err:?}");
            c.converged(u);
            for id in VOTERS {
                assert_eq!(
                    c.get(id, &k).as_deref(),
                    Some(&b"moved"[..]),
                    "the write made while the unit was led elsewhere was lost on {id}"
                );
            }
        },
    );
}

/// SE2370's A/B: plain single-row commits on one unit's leader from
/// `SPRIG_COMMIT_RATE_THREADS` threads (16) for `SPRIG_COMMIT_RATE_SECS`
/// (10); prints the rate. Ignored: a measurement, not a check.
#[test]
#[ignore = "a measurement: SE2370's A/B"]
fn plain_commits_measure_their_rate() {
    use std::sync::atomic::{AtomicU64, Ordering};
    let env = |n: &str, d: u64| {
        std::env::var(n)
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(d)
    };
    let (threads, secs) = (
        env("SPRIG_COMMIT_RATE_THREADS", 16),
        env("SPRIG_COMMIT_RATE_SECS", 10),
    );
    let c = Cluster::new("commit-rate");
    let t = TENANT + 76;
    let u = Engine::unit_of_tenant(t);
    c.replicas[&1].node.start_unit(u, &VOTERS).unwrap();
    c.put(u, &key(t, 0), b"0");
    let l = c.leader(u);
    let done = AtomicU64::new(0);
    let failed = AtomicU64::new(0);
    let until = Instant::now() + Duration::from_secs(secs);
    std::thread::scope(|s| {
        for w in 0..threads {
            let (c, done, failed) = (&c, &done, &failed);
            s.spawn(move || {
                let e = &c.replicas[&l].engine;
                let mut i = 0u64;
                while Instant::now() < until {
                    i += 1;
                    let k = key(t, 1 + w * 1_000_000 + i % 1_000);
                    let mut tx = e.begin(TxnOptions::default()).unwrap();
                    tx.put(k, Bytes::from(i.to_be_bytes().to_vec())).unwrap();
                    match tx.commit().and_then(|c| c.wait()) {
                        Ok(()) => done.fetch_add(1, Ordering::Relaxed),
                        Err(_) => failed.fetch_add(1, Ordering::Relaxed),
                    };
                }
            });
        }
    });
    let n = done.load(Ordering::Relaxed);
    #[allow(clippy::cast_precision_loss)]
    let rate = n as f64 / secs as f64;
    println!(
        "commit rate: {rate:.0}/s ({n} commits, {} failed, {threads} threads, {secs} s)",
        failed.load(Ordering::Relaxed)
    );
}
