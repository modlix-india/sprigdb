//! The change log on a replicated unit: three engines in one process,
//! replicated through Raft over an in-memory network, each with its own
//! change log. Every replica writes the same change log (same entries,
//! records, commit timestamps, keys and values), across a leader change
//! and a lost replica replaced from a unit snapshot (which carries the
//! unit's change-log files).

#![allow(
    clippy::unwrap_used,
    clippy::too_many_lines,
    clippy::many_single_char_names,
    missing_docs
)]

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use sprig_common::time::SystemClock;
use sprig_engine::keys::{KeyPrefix, kind};
use sprig_engine::log::SyncMode;
use sprig_engine::txn::TxnOptions;
use sprig_engine::{Engine, EngineConfig, StoreKind, UnitId};
use sprig_raft::{EngineLogStore, EngineNode, EngineNodeOptions, MemNetwork, RaftConfig};
use sprig_streams::changes::{ChangeConfig, ChangeLog, Pos};

const TENANT: u64 = 5151;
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

fn key(i: u64) -> Vec<u8> {
    let mut k = KeyPrefix {
        tenant: TENANT,
        shard: 0,
        object: 1,
        kind: kind::PRIMARY,
        index: 0,
    }
    .to_vec();
    k.extend_from_slice(&i.to_be_bytes());
    k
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

struct Replica {
    engine: Engine,
    node: EngineNode,
    changes: ChangeLog,
    thread: Option<std::thread::JoinHandle<()>>,
}

struct Cluster {
    dir: PathBuf,
    net: Arc<MemNetwork>,
    replicas: BTreeMap<u64, Replica>,
    /// A stopped replica loses what its store held only in memory (the
    /// store isn't flushed at close), as after `kill -9`: the engine
    /// applies with the store's write-ahead log off, so the store comes
    /// back behind the Raft log.
    crash: bool,
}

type Record = (u64, u32, u64, Vec<u8>, Option<Vec<u8>>);

impl Cluster {
    fn new() -> Self {
        Self::with("sprig-chg-repl", false)
    }

    fn with(name: &str, crash: bool) -> Self {
        let dir = std::env::temp_dir().join(format!("{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let mut c = Cluster {
            dir,
            net: MemNetwork::new(),
            replicas: BTreeMap::new(),
            crash,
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
        cfg.rocks.avoid_flush_on_close = self.crash;
        // A restarted replica's previous engine may still be closing (its
        // change log's flusher held it): its store's lock goes with it.
        let deadline = Instant::now() + Duration::from_secs(10);
        let engine = loop {
            match Engine::open(cfg.clone()) {
                Ok(e) => break e,
                Err(e) if Instant::now() < deadline => {
                    let _ = e;
                    std::thread::sleep(Duration::from_millis(50));
                }
                Err(e) => panic!("engine of replica {id}: {e}"),
            }
        };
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
        let changes = ChangeLog::open(&engine, d.join("changes"), ChangeConfig::default()).unwrap();
        self.net.register(node.node());
        let thread = Some(node.spawn().unwrap());
        self.replicas.insert(
            id,
            Replica {
                engine,
                node,
                changes,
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

    fn leader(&self, unit: UnitId) -> u64 {
        until("a leader", || {
            self.replicas
                .iter()
                .find(|(_, r)| r.engine.leader_epoch(unit) > 0)
                .map(|(id, _)| *id)
        })
    }

    fn put(&self, unit: UnitId, i: u64, v: &[u8]) {
        until("an acknowledged commit", || {
            let l = self.leader(unit);
            let e = &self.replicas[&l].engine;
            let mut t = e.begin(TxnOptions::default()).ok()?;
            t.put(key(i), v.to_vec()).ok()?;
            t.put(key(10_000 + i), v.to_vec()).ok()?;
            let c = t.commit().ok()?;
            c.wait().ok()?;
            Some(())
        });
    }

    fn records(r: &Replica, unit: UnitId) -> Vec<Record> {
        let mut rd = r.changes.reader(unit.0, Pos::default(), None).unwrap();
        let mut out = Vec::new();
        loop {
            let p = rd.read(1 << 20).unwrap();
            out.extend(
                p.changes
                    .into_iter()
                    .map(|c| (c.index, c.seq, c.cts, c.key, c.value)),
            );
            if p.at_end {
                return out;
            }
        }
    }

    /// Waits until every replica's change log holds `n` records, then
    /// checks they are the same.
    fn same_logs(&self, unit: UnitId, n: usize) -> Vec<Record> {
        until("every replica's change log", || {
            let all: Vec<Vec<Record>> = self
                .replicas
                .values()
                .map(|r| Self::records(r, unit))
                .collect();
            (all.iter().all(|l| l.len() == n) && all.windows(2).all(|w| w[0] == w[1]))
                .then(|| all[0].clone())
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
fn every_replica_writes_the_same_change_log() {
    let mut c = Cluster::new();
    let unit = Engine::unit_of_tenant(TENANT);
    c.replicas[&1].node.start_unit(unit, &VOTERS).unwrap();
    for i in 0..20u64 {
        c.put(unit, i, b"a");
    }
    let first = c.same_logs(unit, 40);
    // A leader change in the middle.
    let l = c.leader(unit);
    let next = VOTERS.into_iter().find(|id| *id != l).unwrap();
    until("the leader transfer", || {
        let _ = c.replicas[&l].node.node().transfer_leader(unit.0, next);
        std::thread::sleep(Duration::from_millis(20));
        (c.replicas[&next].engine.leader_epoch(unit) > 0).then_some(())
    });
    for i in 20..40u64 {
        c.put(unit, i, b"b");
    }
    let log = c.same_logs(unit, 80);
    assert_eq!(&log[..40], &first[..]);
    for w in log.windows(2) {
        assert!((w[0].0, w[0].1) < (w[1].0, w[1].1));
    }
    // A lost replica, replaced from a snapshot after every log is trimmed:
    // the new replica gets the change log with the unit's keys.
    for r in c.replicas.values() {
        r.changes.flush().unwrap();
        r.engine.checkpoint().unwrap();
    }
    let dead = VOTERS.into_iter().find(|id| *id != c.leader(unit)).unwrap();
    c.kill(dead);
    c.start(4);
    let l = c.leader(unit);
    c.replicas[&l]
        .node
        .replace_replica(unit, dead, 4, WAIT)
        .unwrap();
    for i in 40..50u64 {
        c.put(unit, i, b"c");
    }
    let log2 = c.same_logs(unit, 100);
    assert_eq!(&log2[..80], &log[..]);
}

/// The records `n` puts write (each puts two keys).
fn records_of(n: u64) -> usize {
    usize::try_from(2 * n).unwrap()
}

/// Every committed change stays in every replica's change log across a
/// crash of a replica (follower, then leader) under load. The engine applies
/// with the store's write-ahead log off, so a replica comes back with its
/// store behind its Raft log, and its change log's files ahead of the
/// store: the records the change log cuts back at open must come again
/// from the Raft log, and a reader that had read past them goes on from
/// its place.
#[test]
fn a_replicas_crash_keeps_every_change() {
    let mut c = Cluster::with("sprig-chg-crash", true);
    let unit = Engine::unit_of_tenant(TENANT);
    c.replicas[&1].node.start_unit(unit, &VOTERS).unwrap();
    let mut n = 0u64;
    for _ in 0..30 {
        c.put(unit, n, b"a");
        n += 1;
    }
    c.same_logs(unit, records_of(n));
    for round in 0..2 {
        let l = c.leader(unit);
        let victim = if round == 0 {
            VOTERS.into_iter().find(|id| *id != l).unwrap()
        } else {
            l
        };
        // The victim's change log has made its records durable (its
        // manifest is ahead of the store, which holds nothing durable of
        // the unit's applies since its last checkpoint); a consumer has
        // read up to there.
        c.replicas[&victim].changes.flush().unwrap();
        let read = Cluster::records(&c.replicas[&victim], unit);
        assert_eq!(read.len(), records_of(n), "round {round}");
        let last = read.last().map(|r| Pos::after_entry(r.0)).unwrap();
        let top = c.replicas[&victim].engine.last_applied_of(unit);
        c.kill(victim);
        for _ in 0..10 {
            c.put(unit, n, b"b");
            n += 1;
        }
        c.start(victim);
        for _ in 0..10 {
            c.put(unit, n, b"c");
            n += 1;
        }
        let all = c.same_logs(unit, records_of(n));
        // The store came back behind: the change log had to cut and
        // replay (otherwise this round tested nothing).
        let r = &c.replicas[&victim];
        assert!(
            r.engine.last_applied_of(unit) > top,
            "round {round}: the victim applied the later entries"
        );
        // The consumer's place still holds: everything after it, once.
        let mut rd = r.changes.reader(unit.0, last, None).unwrap();
        let mut after = Vec::new();
        loop {
            let p = rd.read(1 << 20).unwrap();
            after.extend(
                p.changes
                    .into_iter()
                    .map(|c| (c.index, c.seq, c.cts, c.key, c.value)),
            );
            if p.at_end {
                break;
            }
        }
        let want: Vec<Record> = all
            .iter()
            .filter(|x| Pos::after_entry(x.0) > last)
            .cloned()
            .collect();
        assert_eq!(
            after, want,
            "round {round}: a consumer's place after the crash"
        );
    }
}

/// A replica that gets the unit from a snapshot keeps the unit's change
/// history through a crash right after the restore. The restore counts as
/// done once the engine's store is flushed; the change log's part of the
/// snapshot must be durable by then too, or a crash before its next flush
/// leaves the replica without the history before the snapshot (readers
/// there get "history lost"), records its leader still serves.
#[test]
fn a_restored_replica_keeps_the_change_history_through_a_crash() {
    let mut c = Cluster::with("sprig-chg-snapcrash", true);
    let unit = Engine::unit_of_tenant(TENANT);
    c.replicas[&1].node.start_unit(unit, &VOTERS).unwrap();
    for i in 0..20u64 {
        c.put(unit, i, b"a");
    }
    c.same_logs(unit, 40);
    // Every log is trimmed: a new replica needs the snapshot.
    for r in c.replicas.values() {
        r.changes.flush().unwrap();
        r.engine.checkpoint().unwrap();
    }
    let dead = VOTERS.into_iter().find(|id| *id != c.leader(unit)).unwrap();
    c.kill(dead);
    c.start(4);
    let l = c.leader(unit);
    c.replicas[&l]
        .node
        .replace_replica(unit, dead, 4, WAIT)
        .unwrap();
    for i in 20..25u64 {
        c.put(unit, i, b"b");
    }
    let before = c.same_logs(unit, 50);
    // Node 4 crashes before its change log's next flush.
    c.kill(4);
    c.start(4);
    for i in 25..30u64 {
        c.put(unit, i, b"c");
    }
    let after = c.same_logs(unit, 60);
    assert_eq!(&after[..50], &before[..]);
}

/// One voter, crashed (its store loses what it held only in memory) and
/// opened again: its change log cuts its records back to the store and
/// the Raft log gives them again. A reader at the end of the unit's log
/// before that replay must not be told a resolved timestamp the replayed
/// records come below: a merged feed takes it as "nothing at or below
/// it will still come" and leaves the replayed changes out (tornfix,
/// SE2041: a transfer came half in a stream right after a `kill -9`).
#[test]
fn a_restarted_voters_resolved_timestamp_waits_for_its_replay() {
    let dir = std::env::temp_dir().join(format!("sprig-chg-resolved-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let unit = Engine::unit_of_tenant(TENANT);
    let open = |crash: bool| {
        let mut cfg = EngineConfig::new(dir.join("engine"));
        cfg.store = StoreKind::Rocks;
        cfg.checkpoint_interval = Duration::ZERO;
        cfg.log.sync = SyncMode::Off;
        cfg.replicated = true;
        cfg.rocks.avoid_flush_on_close = crash;
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            match Engine::open(cfg.clone()) {
                Ok(e) => break e,
                Err(_) if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(50));
                }
                Err(e) => panic!("engine: {e}"),
            }
        }
    };
    let node_of = |engine: &Engine, net: &Arc<MemNetwork>| {
        let store = EngineLogStore::open(dir.join("raft"), SyncMode::Off, None).unwrap();
        EngineNode::open(
            engine,
            EngineNodeOptions {
                id: 1,
                config: RaftConfig {
                    static_voters: vec![1],
                    ..fast()
                },
                store,
                transport: net.transport(1),
                clock: Arc::new(SystemClock),
                seed: 1,
                observer: None,
                inline_roles: false,
            },
        )
        .unwrap()
    };
    let net = MemNetwork::new();
    let engine = open(true);
    let node = node_of(&engine, &net);
    let changes = ChangeLog::open(&engine, dir.join("changes"), ChangeConfig::default()).unwrap();
    net.register(node.node());
    let thread = node.spawn().unwrap();
    node.start_unit(unit, &[1]).unwrap();
    let put = |e: &Engine, i: u64| {
        until("an acknowledged commit", || {
            if e.leader_epoch(unit) == 0 {
                return None;
            }
            let mut t = e.begin(TxnOptions::default()).ok()?;
            t.put(key(i), b"v".to_vec()).ok()?;
            let c = t.commit().ok()?;
            c.wait().ok()?;
            Some(())
        });
    };
    for i in 0..40 {
        put(&engine, i);
    }
    until("every record", || {
        (Cluster::records_in(&changes, unit).len() == 40).then_some(())
    });
    // The change log's manifest is ahead of the store, which holds nothing
    // durable of the applies since it opened.
    changes.flush().unwrap();
    let before = Cluster::records_in(&changes, unit);
    let top = engine.last_applied_of(unit);
    net.unregister(1);
    node.close();
    thread.join().unwrap();
    drop(changes);
    drop(node);
    drop(engine);
    // Opened again as a gateway does: the change log before the Raft node
    // runs. Its files are cut back to the store's applied index.
    let engine = open(true);
    let node = node_of(&engine, &net);
    let changes = ChangeLog::open(&engine, dir.join("changes"), ChangeConfig::default()).unwrap();
    assert!(
        engine.last_applied_of(unit) < top,
        "the store came back behind its log (else this tests nothing)"
    );
    let mut rd = changes.reader(unit.0, Pos::default(), None).unwrap();
    let mut first = Vec::new();
    let resolved = loop {
        let p = rd.read(1 << 20).unwrap();
        first.extend(p.changes.iter().map(|c| c.cts));
        if p.at_end {
            break p.cts;
        }
    };
    net.register(node.node());
    let thread = node.spawn().unwrap();
    let after = until("the replay", || {
        let all = Cluster::records_in(&changes, unit);
        (all.len() == before.len()).then_some(all)
    });
    assert_eq!(after, before, "the same records after the replay");
    let late: Vec<u64> = after
        .iter()
        .skip(first.len())
        .map(|r| r.2)
        .filter(|c| *c <= resolved)
        .collect();
    assert!(
        late.is_empty(),
        "a reader at the end before the replay was told {resolved} was resolved; {} replayed records came at or below it",
        late.len()
    );
    net.unregister(1);
    node.close();
    thread.join().unwrap();
    drop(changes);
    drop(node);
    drop(engine);
    let _ = std::fs::remove_dir_all(&dir);
}

/// One voter, crashed and opened again, whose change log's first open
/// fails after it cut a unit's records back to the store (here a later
/// unit's segment can't be opened). A gateway tries the open again 200 ms
/// later, by when the store has replayed past the cut. That try must still
/// give every record: before, the failed open had cut the files but left
/// the manifest naming the records it cut, so the retry took the
/// manifest's place and the cut records never came again (feedfix2,
/// SE2161: a transfer came half in a stream after a restart whose first
/// open failed).
#[test]
fn an_open_that_failed_after_its_cut_loses_no_record_on_the_next_try() {
    let dir = std::env::temp_dir().join(format!("sprig-chg-reopen-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let a = Engine::unit_of_tenant(TENANT);
    let b = Engine::unit_of_tenant(TENANT + 1);
    assert!(a.0 < b.0, "the open reads unit {} first", a.0);
    let open = |crash: bool| {
        let mut cfg = EngineConfig::new(dir.join("engine"));
        cfg.store = StoreKind::Rocks;
        cfg.checkpoint_interval = Duration::ZERO;
        cfg.log.sync = SyncMode::Off;
        cfg.replicated = true;
        cfg.rocks.avoid_flush_on_close = crash;
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            match Engine::open(cfg.clone()) {
                Ok(e) => break e,
                Err(_) if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(50));
                }
                Err(e) => panic!("engine: {e}"),
            }
        }
    };
    let node_of = |engine: &Engine, net: &Arc<MemNetwork>| {
        let store = EngineLogStore::open(dir.join("raft"), SyncMode::Off, None).unwrap();
        EngineNode::open(
            engine,
            EngineNodeOptions {
                id: 1,
                config: RaftConfig {
                    static_voters: vec![1],
                    ..fast()
                },
                store,
                transport: net.transport(1),
                clock: Arc::new(SystemClock),
                seed: 1,
                observer: None,
                inline_roles: false,
            },
        )
        .unwrap()
    };
    let key_of = |unit: UnitId, i: u64| {
        let mut k = key(i);
        if unit == b {
            k = KeyPrefix {
                tenant: TENANT + 1,
                shard: 0,
                object: 1,
                kind: kind::PRIMARY,
                index: 0,
            }
            .to_vec();
            k.extend_from_slice(&i.to_be_bytes());
        }
        k
    };
    let put = |e: &Engine, unit: UnitId, i: u64| {
        until("an acknowledged commit", || {
            if e.leader_epoch(unit) == 0 {
                return None;
            }
            let mut t = e.begin(TxnOptions::default()).ok()?;
            t.put(key_of(unit, i), b"v".to_vec()).ok()?;
            let c = t.commit().ok()?;
            c.wait().ok()?;
            Some(())
        });
    };
    let net = MemNetwork::new();
    let engine = open(true);
    let node = node_of(&engine, &net);
    let changes = ChangeLog::open(&engine, dir.join("changes"), ChangeConfig::default()).unwrap();
    net.register(node.node());
    let thread = node.spawn().unwrap();
    node.start_unit(a, &[1]).unwrap();
    node.start_unit(b, &[1]).unwrap();
    for i in 0..40 {
        put(&engine, a, i);
        put(&engine, b, i);
    }
    until("every record", || {
        (Cluster::records_in(&changes, a).len() == 40
            && Cluster::records_in(&changes, b).len() == 40)
            .then_some(())
    });
    // The manifest names every record; the store holds nothing durable of
    // the applies since it opened.
    changes.flush().unwrap();
    let before = [
        Cluster::records_in(&changes, a),
        Cluster::records_in(&changes, b),
    ];
    let tops = [engine.last_applied_of(a), engine.last_applied_of(b)];
    net.unregister(1);
    node.close();
    thread.join().unwrap();
    drop(changes);
    drop(node);
    drop(engine);
    let engine = open(true);
    let node = node_of(&engine, &net);
    assert!(
        engine.last_applied_of(a) < tops[0],
        "the store came back behind its log (else this tests nothing)"
    );
    // The first open cuts unit a's records back to the store, then fails
    // on unit b: its first segment file is a directory.
    let b_dir = dir.join("changes").join(format!("u{:020}", b.0));
    let seg = std::fs::read_dir(&b_dir)
        .unwrap()
        .flatten()
        .map(|d| d.path())
        .filter(|p| p.extension().is_some_and(|x| x == "chg"))
        .min()
        .expect("unit b has a segment");
    // Kept outside the change log's directory: its open removes files it
    // doesn't list.
    let away = dir.join("away.chg");
    std::fs::rename(&seg, &away).unwrap();
    std::fs::create_dir(&seg).unwrap();
    let failed = ChangeLog::open(&engine, dir.join("changes"), ChangeConfig::default());
    assert!(failed.is_err(), "the first open didn't fail");
    drop(failed);
    std::fs::remove_dir(&seg).unwrap();
    std::fs::rename(&away, &seg).unwrap();
    // The node runs and the store replays past what the change log held
    // before the next try.
    net.register(node.node());
    let thread = node.spawn().unwrap();
    until("the replay", || {
        (engine.last_applied_of(a) >= tops[0] && engine.last_applied_of(b) >= tops[1]).then_some(())
    });
    let changes = ChangeLog::open(&engine, dir.join("changes"), ChangeConfig::default()).unwrap();
    for (i, unit) in [a, b].into_iter().enumerate() {
        // Every record comes back (the replay may still be handing them).
        let deadline = Instant::now() + Duration::from_secs(5);
        let after = loop {
            let r = Cluster::records_in(&changes, unit);
            if r.len() >= before[i].len() || Instant::now() >= deadline {
                break r;
            }
            std::thread::sleep(Duration::from_millis(5));
        };
        assert_eq!(
            after.len(),
            before[i].len(),
            "unit {}: {} of {} records after the retried open",
            unit.0,
            after.len(),
            before[i].len()
        );
        assert_eq!(after, before[i], "unit {}: the same records", unit.0);
    }
    net.unregister(1);
    node.close();
    thread.join().unwrap();
    drop(changes);
    drop(node);
    drop(engine);
    let _ = std::fs::remove_dir_all(&dir);
}

/// A replicated unit that took writes before this node's change log first
/// saw it (it was born while the log wasn't open: a failed open tried
/// again later, a log that wasn't kept) is read from the commit log's
/// first entry when the log opens, not from the unit's applied index: the
/// records of its first entries were lost so before (feedfix2, SE2162;
/// found by `sim_feed`'s `feed-reopen` suite, seed 2786800007: a merge's
/// target born while a node's change log was closed).
#[test]
fn a_unit_written_before_the_change_log_opened_is_read_from_its_commit_log() {
    let dir = std::env::temp_dir().join(format!("sprig-chg-late-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let unit = Engine::unit_of_tenant(TENANT);
    let mut cfg = EngineConfig::new(dir.join("engine"));
    cfg.store = StoreKind::Rocks;
    cfg.checkpoint_interval = Duration::ZERO;
    cfg.log.sync = SyncMode::Off;
    cfg.replicated = true;
    let engine = Engine::open(cfg).unwrap();
    let net = MemNetwork::new();
    let store = EngineLogStore::open(dir.join("raft"), SyncMode::Off, None).unwrap();
    let node = EngineNode::open(
        &engine,
        EngineNodeOptions {
            id: 1,
            config: RaftConfig {
                static_voters: vec![1],
                ..fast()
            },
            store,
            transport: net.transport(1),
            clock: Arc::new(SystemClock),
            seed: 1,
            observer: None,
            inline_roles: false,
        },
    )
    .unwrap();
    net.register(node.node());
    let thread = node.spawn().unwrap();
    node.start_unit(unit, &[1]).unwrap();
    for i in 0..20u64 {
        until("an acknowledged commit", || {
            if engine.leader_epoch(unit) == 0 {
                return None;
            }
            let mut t = engine.begin(TxnOptions::default()).ok()?;
            t.put(key(i), b"v".to_vec()).ok()?;
            let c = t.commit().ok()?;
            c.wait().ok()?;
            Some(())
        });
    }
    // The change log opens only now. A place before the commit log's first
    // entry is still "history lost" (the log can't tell its unit's creation
    // from a trim): read from the oldest place it holds.
    let changes = ChangeLog::open(&engine, dir.join("changes"), ChangeConfig::default()).unwrap();
    let got = until("the unit's records", || {
        let mut rd = changes.reader(unit.0, changes.oldest(unit.0), None).ok()?;
        let mut r: Vec<Record> = Vec::new();
        loop {
            let p = rd.read(1 << 20).ok()?;
            r.extend(
                p.changes
                    .into_iter()
                    .map(|c| (c.index, c.seq, c.cts, c.key, c.value)),
            );
            if p.at_end {
                break;
            }
        }
        (r.len() >= 20).then_some(r)
    });
    assert_eq!(got.len(), 20, "{got:?}");
    let mut keys: Vec<Vec<u8>> = got.iter().map(|r| r.3.clone()).collect();
    keys.sort();
    let want: Vec<Vec<u8>> = (0..20u64).map(key).collect();
    assert_eq!(keys, want);
    net.unregister(1);
    node.close();
    thread.join().unwrap();
    drop(changes);
    drop(node);
    drop(engine);
    let _ = std::fs::remove_dir_all(&dir);
}

impl Cluster {
    /// Every record of `unit` in a change log.
    fn records_in(changes: &ChangeLog, unit: UnitId) -> Vec<Record> {
        let mut rd = changes.reader(unit.0, Pos::default(), None).unwrap();
        let mut out = Vec::new();
        loop {
            let p = rd.read(1 << 20).unwrap();
            out.extend(
                p.changes
                    .into_iter()
                    .map(|c| (c.index, c.seq, c.cts, c.key, c.value)),
            );
            if p.at_end {
                return out;
            }
        }
    }
}
