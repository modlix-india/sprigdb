//! A node stopped anyhow (kill -9) opens again: the log it reopens follows
//! its snapshot point with no hole (SE2200–SE2203). feedfix2's live loop
//! (12 Dec 2026) found gateways that couldn't restart after a kill: a unit
//! born at a split's cutover had been started twice at once, and its log
//! reopened with entries 7.. after its snapshot point 5.

use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Barrier, Mutex, mpsc};
use std::time::{Duration, Instant};

use sprig_common::time::SystemClock;
use sprig_engine::log::{Durability, SyncMode};

use super::*;
use crate::logstore::{EngineLogStore, MemLogStore};
use crate::toy::{self, KvMachine};
use crate::transport::MemNetwork;

const G: GroupId = 9;

fn fast() -> RaftConfig {
    super::tests::fast()
}

fn starting_record() -> Snapshot {
    let mut snap = Snapshot::default();
    let mut meta = SnapshotMetadata::default();
    meta.index = INIT_INDEX;
    meta.term = INIT_TERM;
    let mut cs = ConfState::default();
    cs.voters = vec![1];
    meta.set_conf_state(cs);
    snap.set_metadata(meta);
    snap
}

fn hard(term: u64, commit: u64) -> HardState {
    let mut hs = HardState::default();
    hs.term = term;
    hs.vote = 1;
    hs.commit = commit;
    hs
}

fn ent(index: u64, term: u64) -> Entry {
    Entry {
        index,
        term,
        // The leader's first entry of its term is empty; the rest are
        // toy writes.
        data: if index == INIT_INDEX + 1 {
            Vec::new().into()
        } else {
            toy::put(index, index).into()
        },
        ..Entry::default()
    }
}

fn fresh_dir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("sprig-raft-restart-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn open_node(store: Arc<dyn LogStore>) -> Result<Node, RaftError> {
    open_node_with(store, Arc::new(KvMachine::factory()), fast())
}

fn open_node_with(
    store: Arc<dyn LogStore>,
    machines: Arc<dyn StateMachineFactory>,
    config: RaftConfig,
) -> Result<Node, RaftError> {
    Node::open(NodeOptions {
        id: 1,
        config,
        store,
        transport: MemNetwork::new().transport(1),
        clock: Arc::new(SystemClock),
        machines,
        observer: None,
        seed: 1,
    })
}

/// The raft-engine file of a one-file log.
fn log_file(dir: &Path) -> PathBuf {
    let mut files: Vec<PathBuf> = std::fs::read_dir(dir)
        .unwrap()
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().is_some_and(|x| x == "raftlog"))
        .collect();
    files.sort();
    assert_eq!(files.len(), 1, "one log file: {files:?}");
    files.remove(0)
}

fn copy_dir(from: &Path, to: &Path) {
    let _ = std::fs::remove_dir_all(to);
    std::fs::create_dir_all(to).unwrap();
    for e in std::fs::read_dir(from).unwrap() {
        let e = e.unwrap();
        std::fs::copy(e.path(), to.join(e.file_name())).unwrap();
    }
}

/// Cuts the log file at `at` and adds the zero room a real disk's log file
/// has past its last write ([`sprig_engine::log::LogFs`]'s `allocate`):
/// what a kill -9 in the middle of a write leaves.
fn tear(file: &Path, at: u64) {
    let f = std::fs::OpenOptions::new().write(true).open(file).unwrap();
    f.set_len(at).unwrap();
    f.set_len(at + (64 << 10)).unwrap();
    f.sync_all().unwrap();
}

/// SE2201: the driver queued two starting records of a group in one batch
/// (two callers started the same new unit at once, SE2200), then the
/// group's first ready. Its entry went into the batch's first record, the
/// second record's clean start wiped it on disk, and the group's later
/// entries (7..) followed its snapshot point (5) with a hole: the node
/// couldn't open ("the entries held in memory are out of step"). Torn at
/// any point of its last writes, the log reopens from entry 6 on, with
/// nothing missing before its end.
#[test]
fn entries_after_two_starting_records_in_one_batch_survive_a_torn_restart() {
    let dir = fresh_dir("two-starts");
    let term = INIT_TERM + 1;
    let last = 40;
    {
        let s = EngineLogStore::open(dir.join("log"), SyncMode::Off, None).unwrap();
        let mut b = WriteBatch::default();
        for _ in 0..2 {
            b.groups.push(GroupWrite {
                group: G,
                snapshot: Some(SnapshotWrite::Install(starting_record())),
                hard_state: Some(hard(INIT_TERM, INIT_INDEX)),
                ..GroupWrite::default()
            });
        }
        // As `collect` adds a ready to the batch.
        b.group(G).entries.push(ent(INIT_INDEX + 1, term));
        b.group(G).hard_state = Some(hard(term, INIT_INDEX + 1));
        s.write(&b, true).unwrap();
        for i in INIT_INDEX + 2..=last {
            let mut b = WriteBatch::default();
            b.group(G).entries.push(ent(i, term));
            b.group(G).hard_state = Some(hard(term, i));
            s.write(&b, true).unwrap();
        }
    }
    let file = log_file(&dir.join("log"));
    let len = std::fs::metadata(&file).unwrap().len();
    // Untorn, then cut at chosen points all through the file, the last
    // write's bytes included.
    let step = (len / 60).max(1);
    let mut cuts = vec![len, len - 1, len - 13];
    cuts.extend((1..60).map(|k| len.saturating_sub(k * step)));
    let mut lasts = Vec::new();
    for (n, at) in cuts.into_iter().enumerate() {
        let copy = dir.join(format!("cut-{n}"));
        copy_dir(&dir.join("log"), &copy);
        if at < len {
            tear(&log_file(&copy), at);
        }
        let store = EngineLogStore::open(&copy, SyncMode::Off, None).unwrap();
        let node = match open_node(Arc::clone(&store) as Arc<dyn LogStore>) {
            Ok(n) => n,
            Err(e) => panic!("cut at {at} of {len}: the node didn't open: {e}"),
        };
        // Cut before the group's first write: nothing of it is left.
        let Some(st) = node.status(G) else {
            lasts.push(0);
            node.close();
            continue;
        };
        let first = store.first_index(G);
        let got: Vec<u64> = store
            .entries(G, INIT_INDEX + 1, st.last_index + 1)
            .unwrap()
            .iter()
            .map(|e| e.index)
            .collect();
        let want: Vec<u64> = (INIT_INDEX + 1..=st.last_index).collect();
        assert_eq!(got, want, "cut at {at} of {len}: log from entry 6 on");
        assert!(
            st.last_index == INIT_INDEX || first == Some(INIT_INDEX + 1),
            "cut at {at} of {len}: the log starts at {first:?}"
        );
        lasts.push(st.last_index);
        node.close();
    }
    // The cuts did cut: some reopened short of the end with entries kept,
    // none past it, and an earlier cut never kept more.
    assert_eq!(lasts[0], last);
    assert!(
        lasts.iter().any(|l| *l > INIT_INDEX && *l < last),
        "{lasts:?}"
    );
    assert!(lasts.windows(2).all(|w| w[1] <= w[0]), "{lasts:?}");
    let _ = std::fs::remove_dir_all(&dir);
}

/// SE2201: a replica removed and started again within one batch (a
/// removal queued, then a new replica of the group installing a snapshot
/// from its leader). The new replica's record follows the removal's, and
/// the log reopens holding it: before, it went into the removal's record,
/// which writes nothing else, and the group reopened as removed.
#[test]
fn a_new_replica_written_after_a_removal_in_one_batch_is_kept() {
    let dir = fresh_dir("remove-then-start");
    let term = INIT_TERM + 1;
    {
        let s = EngineLogStore::open(&dir, SyncMode::Off, None).unwrap();
        let mut b = WriteBatch::default();
        b.group(G).snapshot = Some(SnapshotWrite::Install(starting_record()));
        b.group(G).entries.push(ent(INIT_INDEX + 1, term));
        s.write(&b, true).unwrap();
        let mut b = WriteBatch::default();
        b.groups.push(GroupWrite {
            group: G,
            remove: Some(INIT_INDEX + 1),
            ..GroupWrite::default()
        });
        // As `collect` adds a snapshot the new replica installs.
        let mut snap = starting_record();
        snap.mut_metadata().index = 20;
        snap.mut_metadata().term = term;
        b.group(G).snapshot = Some(SnapshotWrite::Install(snap));
        b.group(G).entries.extend((21..=25).map(|i| ent(i, term)));
        b.group(G).hard_state = Some(hard(term, 25));
        s.write(&b, true).unwrap();
    }
    let s = EngineLogStore::open(&dir, SyncMode::Off, None).unwrap();
    let rg = s
        .recover()
        .unwrap()
        .into_iter()
        .find(|g| g.group == G)
        .expect("the group");
    assert_eq!(rg.tombstone, None, "the new replica was written");
    assert_eq!(rg.snapshot.get_metadata().index, 20);
    let got: Vec<u64> = rg.entries.iter().map(|e| e.index).collect();
    assert_eq!(got, (21..=25).collect::<Vec<u64>>());
    drop(s);
    let _ = std::fs::remove_dir_all(&dir);
}

type Hook = Arc<dyn Fn(GroupId) + Send + Sync>;

/// Runs inside a new group's creation, after its replica is in the node's
/// map and before its starting record is queued (tests only).
static BETWEEN_INSERT_AND_QUEUE: Mutex<Option<Hook>> = Mutex::new(None);

pub(super) fn between_insert_and_queue(group: GroupId) {
    let hook = BETWEEN_INSERT_AND_QUEUE
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone();
    if let Some(h) = hook {
        h(group);
    }
}

/// SE2200: a caller that finds a new group's replica before its starting
/// record is queued (the engine asking for the unit's leadership) makes it
/// campaign. Before, the driver then wrote the replica's first entry, the
/// starting record written after it wiped that entry on disk, and the node
/// reopened with a hole after the snapshot point. Now the replica carries
/// its starting record, and the driver writes it ahead of the replica's
/// first entry, whichever turn reaches the replica first.
#[test]
fn a_new_group_reached_before_its_start_is_queued_reopens_whole() {
    const G2: GroupId = 7_000_001;
    let store = MemLogStore::new();
    let node = open_node(Arc::clone(&store) as Arc<dyn LogStore>).unwrap();
    let thread = node.spawn().unwrap();
    let (at_tx, at_rx) = mpsc::channel::<()>();
    let (go_tx, go_rx) = mpsc::channel::<()>();
    let go_rx = Mutex::new(go_rx);
    let at_tx = Mutex::new(at_tx);
    *BETWEEN_INSERT_AND_QUEUE
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some(Arc::new(move |g| {
        if g == G2 {
            let _ = at_tx.lock().unwrap().send(());
            let _ = go_rx.lock().unwrap().recv_timeout(Duration::from_secs(5));
        }
    }));
    let creator = {
        let n = node.clone();
        std::thread::spawn(move || n.create_group(G2, &[1]).unwrap())
    };
    at_rx
        .recv_timeout(Duration::from_secs(5))
        .expect("the creation reached its insert");
    let asker = {
        let n = node.clone();
        std::thread::spawn(move || {
            let _ = n.campaign(G2);
        })
    };
    // Time for the driver to write what the campaign appended, if it can.
    std::thread::sleep(Duration::from_millis(300));
    go_tx.send(()).unwrap();
    let slot = creator.join().unwrap();
    slot.wait_timeout(Duration::from_secs(10))
        .expect("created")
        .unwrap();
    asker.join().unwrap();
    *BETWEEN_INSERT_AND_QUEUE
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = None;
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut written = 0;
    while written < 5 {
        assert!(Instant::now() < deadline, "no writes");
        if let Ok(s) = node.propose(G2, toy::put(written, 1), Durability::Strict)
            && matches!(s.wait_timeout(Duration::from_secs(5)), Some(Ok(_)))
        {
            written += 1;
        } else {
            let _ = node.campaign(G2);
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    let st = node.status(G2).unwrap();
    node.close();
    thread.join().unwrap();
    let node = open_node(Arc::clone(&store) as Arc<dyn LogStore>).expect("the node reopens");
    assert_eq!(
        node.status(G2).expect("the group is back").last_index,
        st.last_index
    );
    node.close();
}

/// A state machine whose restore takes a while (a store write, as the
/// engine's is), counting its restores.
struct SlowRestore {
    inner: KvMachine,
    restores: Arc<AtomicUsize>,
}

impl StateMachine for SlowRestore {
    fn apply(&mut self, entries: &[Entry]) -> Result<(), RaftError> {
        self.inner.apply(entries)
    }
    fn query(&self, q: &[u8]) -> Vec<u8> {
        self.inner.query(q)
    }
    fn snapshot(&self) -> Result<Vec<u8>, RaftError> {
        self.inner.snapshot()
    }
    fn restore(&mut self, index: u64, data: &[u8]) -> Result<(), RaftError> {
        self.restores.fetch_add(1, Ordering::SeqCst);
        std::thread::sleep(Duration::from_millis(2));
        self.inner.restore(index, data)
    }
}

/// SE2200: several callers start the same new group at once (a split's
/// birth listener, the first sessions' proposals and read barriers routed
/// to the new unit). Only one of them starts it: one empty-state restore,
/// one starting record; the others find it started. Before, each caller
/// that passed the check restored the empty state (over a unit a replica
/// had already written to) and queued a starting record of its own. The
/// node then reopens with every group's log whole.
#[test]
fn a_group_started_by_several_callers_at_once_is_started_once() {
    let store = MemLogStore::new();
    let restores = Arc::new(AtomicUsize::new(0));
    let machines: Arc<dyn StateMachineFactory> = {
        let r = Arc::clone(&restores);
        Arc::new(move |_| {
            Box::new(SlowRestore {
                inner: KvMachine::new(),
                restores: Arc::clone(&r),
            }) as Box<dyn StateMachine>
        })
    };
    let node = open_node_with(
        Arc::clone(&store) as Arc<dyn LogStore>,
        Arc::clone(&machines),
        fast(),
    )
    .unwrap();
    let thread = node.spawn().unwrap();
    let callers = 4;
    let groups: Vec<GroupId> = (100..132).collect();
    for &g in &groups {
        let barrier = Arc::new(Barrier::new(callers));
        let hs: Vec<_> = (0..callers)
            .map(|_| {
                let (node, barrier) = (node.clone(), Arc::clone(&barrier));
                std::thread::spawn(move || {
                    barrier.wait();
                    let slot = node.create_group(g, &[1]).expect("create");
                    let _ = node.campaign(g);
                    slot
                })
            })
            .collect();
        for h in hs {
            let slot = h.join().unwrap();
            assert!(
                slot.wait_timeout(Duration::from_secs(10)).is_some(),
                "group {g}: a start never finished"
            );
        }
    }
    assert_eq!(
        restores.load(Ordering::SeqCst),
        groups.len(),
        "one empty-state restore per group"
    );
    // Each group leads and writes a little, then the node stops.
    let deadline = Instant::now() + Duration::from_secs(10);
    for &g in &groups {
        loop {
            match node.propose(g, toy::put(g, 1), Durability::Strict) {
                Ok(s) if matches!(s.wait_timeout(Duration::from_secs(5)), Some(Ok(_))) => break,
                _ => {
                    assert!(Instant::now() < deadline, "group {g}: no write");
                    let _ = node.campaign(g);
                    std::thread::sleep(Duration::from_millis(10));
                }
            }
        }
    }
    node.close();
    thread.join().unwrap();
    let node = open_node_with(Arc::clone(&store) as Arc<dyn LogStore>, machines, fast())
        .expect("the node reopens");
    for &g in &groups {
        let st = node.status(g).expect("the group is back");
        assert!(
            st.last_index > INIT_INDEX + 1,
            "group {g}: {}",
            st.last_index
        );
    }
    node.close();
}

/// SE2202 (a follower's snapshot installed while its store's checkpoint
/// trims the log): a trim decided before the group's snapshot point moved
/// past it, and queued after the driver took its inbox, reached the log
/// after the newer point's record. Its record moved the log's snapshot
/// point back below the entries left, and the node reopened with a hole.
/// The driver now drops such a record. Here the newer point is a volatile
/// machine's own checkpoint, and the stale trim is queued by hand: the
/// race in `compact_durable` can't be timed from a test.
#[test]
fn a_trim_queued_behind_a_newer_snapshot_point_is_not_written() {
    let store = MemLogStore::new();
    let mut cfg = fast();
    cfg.compact_after = 20;
    let node = open_node_with(
        Arc::clone(&store) as Arc<dyn LogStore>,
        Arc::new(KvMachine::factory()),
        cfg.clone(),
    )
    .unwrap();
    let thread = node.spawn().unwrap();
    node.create_group(G, &[1])
        .unwrap()
        .wait_timeout(Duration::from_secs(10))
        .expect("created")
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut i = 0u64;
    // Writes until the group's checkpoint moved its snapshot point well
    // past the start.
    let point = loop {
        let at = node
            .cell(G)
            .map_or(0, |c| lock(&c.g).raw.store().snapshot_index());
        if at > INIT_INDEX + 10 {
            break at;
        }
        assert!(Instant::now() < deadline, "no checkpoint");
        i += 1;
        if let Ok(s) = node.propose(G, toy::put(i, i), Durability::Strict) {
            let _ = s.wait_timeout(Duration::from_secs(5));
        } else {
            let _ = node.campaign(G);
            std::thread::sleep(Duration::from_millis(10));
        }
    };
    // A trim below that point, queued late, then more writes.
    let mut stale = Snapshot::default();
    let mut meta = SnapshotMetadata::default();
    meta.index = point - 5;
    meta.term = node.status(G).unwrap().term;
    let mut cs = ConfState::default();
    cs.voters = vec![1];
    meta.set_conf_state(cs);
    stale.set_metadata(meta);
    lock(&node.inner.inbox).writes.push(GroupWrite {
        group: G,
        snapshot: Some(SnapshotWrite::Checkpoint(stale)),
        ..GroupWrite::default()
    });
    node.inner.wake.notify_one();
    for _ in 0..5 {
        i += 1;
        let s = node.propose(G, toy::put(i, i), Durability::Strict).unwrap();
        s.wait_timeout(Duration::from_secs(5))
            .expect("written")
            .unwrap();
    }
    let st = node.status(G).unwrap();
    node.close();
    thread.join().unwrap();
    let node = open_node_with(
        Arc::clone(&store) as Arc<dyn LogStore>,
        Arc::new(KvMachine::factory()),
        cfg,
    )
    .expect("the node reopens");
    let back = node.status(G).expect("the group is back");
    assert_eq!(back.last_index, st.last_index);
    node.close();
}

/// SE2203: a hole in a log longer than the node holds in memory (the older
/// entries stay on disk and are read back when needed, SE1113) is refused at
/// open, as one in a short log is. Before, the open dropped the group's whole
/// log after its snapshot point with a warning and went on without it: a lone
/// replica lost committed entries. The log is the live loop's: a group
/// started (snapshot point 5), its entry 6 wiped by a second starting record,
/// entries 7.. written after it.
#[test]
fn a_hole_in_a_log_left_on_disk_is_refused_at_open() {
    let dir = fresh_dir("lean-hole");
    let term = INIT_TERM + 1;
    let last = 40;
    {
        let s = EngineLogStore::open(&dir, SyncMode::Off, None).unwrap();
        for with_entry in [true, false] {
            let mut b = WriteBatch::default();
            b.groups.push(GroupWrite {
                group: G,
                snapshot: Some(SnapshotWrite::Install(starting_record())),
                hard_state: Some(hard(INIT_TERM, INIT_INDEX)),
                ..GroupWrite::default()
            });
            if with_entry {
                b.groups[0].entries.push(ent(INIT_INDEX + 1, term));
            }
            s.write(&b, true).unwrap();
        }
        for i in INIT_INDEX + 2..=last {
            let mut b = WriteBatch::default();
            b.group(G).entries.push(ent(i, term));
            b.group(G).hard_state = Some(hard(term, i));
            s.write(&b, true).unwrap();
        }
    }
    let store = EngineLogStore::open(&dir, SyncMode::Off, None).unwrap();
    // A tail this short leaves most of the log on disk, the hole with it.
    let tail = 64;
    let rg = store
        .recover_lean(&mut |_: &RecoveredGroup| Ok(0), tail)
        .unwrap()
        .into_iter()
        .find(|g| g.group == G)
        .expect("the group");
    assert_eq!(rg.snapshot.get_metadata().index, INIT_INDEX);
    assert_eq!(rg.skipped.first, INIT_INDEX + 2, "the hole is on disk");
    assert!(!rg.skipped.sizes.is_empty());
    drop(rg);
    let cfg = RaftConfig {
        memory_tail_bytes: tail as u64,
        ..fast()
    };
    match open_node_with(
        Arc::clone(&store) as Arc<dyn LogStore>,
        Arc::new(KvMachine::factory()),
        cfg,
    ) {
        Ok(node) => {
            let back = node.status(G).map(|s| s.last_index);
            node.close();
            panic!(
                "the node opened over the hole: the group's last entry {back:?} (written to {last})"
            );
        }
        Err(e) => assert!(e.to_string().contains("has a hole"), "{e}"),
    }
    drop(store);
    let _ = std::fs::remove_dir_all(&dir);
}
