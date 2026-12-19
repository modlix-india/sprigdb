//! Clusters of real driver threads in one process, over `MemNetwork` and
//! simulated disks, with fast timings.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use raft::prelude::{ConfChangeSingle, ConfChangeType, ConfChangeV2};
use sprig_common::time::SystemClock;
use sprig_engine::log::Durability;

use super::*;
use crate::logstore::MemLogStore;
use crate::toy::{self, KvMachine};
use crate::transport::MemNetwork;

pub(crate) fn fast() -> RaftConfig {
    RaftConfig {
        tick: Duration::from_millis(10),
        election_ticks: 10,
        heartbeat_ticks: 2,
        lease: Duration::from_millis(90),
        lease_margin: Duration::from_millis(10),
        quiesce_ticks: 20,
        liveness_interval: Duration::from_millis(30),
        liveness_timeout: Duration::from_millis(150),
        snapshot_retry_ticks: 30,
        ..RaftConfig::default()
    }
}

struct Member {
    node: Node,
    thread: Option<std::thread::JoinHandle<()>>,
    store: Arc<MemLogStore>,
}

struct Cluster {
    net: Arc<MemNetwork>,
    cfg: RaftConfig,
    members: BTreeMap<NodeId, Member>,
    /// Each group's state machine (the toy one unless a test sets it).
    machines: Arc<dyn StateMachineFactory>,
    /// Members' clocks other than the system's.
    clocks: BTreeMap<NodeId, Arc<dyn Clock>>,
}

const WAIT: Duration = Duration::from_secs(10);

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
    fn new(ids: &[NodeId], cfg: RaftConfig) -> Self {
        Self::with_stores(ids, cfg, |_| {})
    }

    /// [`Cluster::new`] with each member's store set up by `setup`.
    fn with_stores(ids: &[NodeId], cfg: RaftConfig, setup: impl Fn(&MemLogStore)) -> Self {
        let mut c = Cluster {
            net: MemNetwork::new(),
            cfg,
            members: BTreeMap::new(),
            machines: Arc::new(KvMachine::factory()),
            clocks: BTreeMap::new(),
        };
        for id in ids {
            let store = MemLogStore::new();
            setup(&store);
            c.start(*id, store);
        }
        c
    }

    fn start(&mut self, id: NodeId, store: Arc<MemLogStore>) {
        let log = Arc::clone(&store) as Arc<dyn LogStore>;
        self.start_on(id, store, log);
    }

    /// [`Cluster::start`] with the node reading and writing its log through
    /// `log` (a wrapper of `store`).
    fn start_on(&mut self, id: NodeId, store: Arc<MemLogStore>, log: Arc<dyn LogStore>) {
        let node = Node::open(NodeOptions {
            id,
            config: self.cfg.clone(),
            store: log,
            transport: self.net.transport(id),
            clock: self
                .clocks
                .get(&id)
                .cloned()
                .unwrap_or_else(|| Arc::new(SystemClock)),
            machines: Arc::clone(&self.machines),
            observer: None,
            seed: id * 7919,
        })
        .expect("open");
        self.net.register(&node);
        let thread = Some(node.spawn().expect("spawn"));
        self.members.insert(
            id,
            Member {
                node,
                thread,
                store,
            },
        );
    }

    fn stop(&mut self, id: NodeId) -> Arc<MemLogStore> {
        let mut m = self.members.remove(&id).expect("member");
        self.net.unregister(id);
        m.node.close();
        if let Some(t) = m.thread.take() {
            t.join().expect("driver thread");
        }
        m.store
    }

    fn crash_restart(&mut self, id: NodeId, seed: u64) {
        let store = self.stop(id);
        store.crash(seed);
        self.start(id, store);
    }

    fn node(&self, id: NodeId) -> &Node {
        &self.members[&id].node
    }

    fn create(&self, group: GroupId, voters: &[NodeId]) {
        for v in voters {
            let s = self.node(*v).create_group(group, voters).expect("create");
            assert_eq!(s.wait_timeout(WAIT), Some(Ok(())));
        }
    }

    fn leader(&self, group: GroupId) -> NodeId {
        until("a leader", || {
            self.members.iter().find_map(|(id, m)| {
                m.node
                    .status(group)
                    .filter(|s| s.is_leader && s.committed >= s.last_index)
                    .map(|_| *id)
            })
        })
    }

    fn put(&self, group: GroupId, key: u64, value: u64) -> u64 {
        until("a committed write", || {
            let l = self.leader(group);
            let slot = self
                .node(l)
                .propose(group, toy::put(key, value), Durability::Strict)
                .ok()?;
            slot.wait_timeout(WAIT).and_then(Result::ok)
        })
    }

    fn get(&self, group: GroupId, key: u64) -> Option<u64> {
        until("a read", || {
            let l = self.leader(group);
            let slot = self.node(l).read(group, toy::get(key)).ok()?;
            slot.wait_timeout(WAIT).and_then(Result::ok)
        })
        .as_slice()
        .try_into()
        .ok()
        .map(u64::from_le_bytes)
    }

    /// Every member holding `group` reaches the same state.
    fn converged(&self, group: GroupId) -> KvMachine {
        until("replicas to converge", || {
            let states: Vec<(u64, Vec<u8>)> = self
                .members
                .values()
                .filter_map(|m| m.node.query_local(group, &toy::dump()))
                .collect();
            let first = states.first()?.clone();
            let same = states
                .iter()
                .all(|(a, d)| *a == first.0 && toy_data(d) == toy_data(&first.1));
            same.then(|| KvMachine::decode(&first.1).expect("dump"))
        })
    }
}

fn toy_data(d: &[u8]) -> BTreeMap<u64, Vec<u64>> {
    KvMachine::decode(d).expect("dump").data().clone()
}

impl Drop for Cluster {
    fn drop(&mut self) {
        let ids: Vec<NodeId> = self.members.keys().copied().collect();
        for id in ids {
            self.stop(id);
        }
    }
}

#[test]
fn elect_replicate_and_read() {
    let c = Cluster::new(&[1, 2, 3], fast());
    for g in 10..14 {
        c.create(g, &[1, 2, 3]);
    }
    for g in 10..14 {
        for i in 0..20 {
            c.put(g, i % 3, g * 1000 + i);
        }
        assert_eq!(c.get(g, 0), Some(g * 1000 + 18));
        assert_eq!(c.get(g, 2), Some(g * 1000 + 17));
        assert_eq!(c.get(g, 9), None);
        let s = c.converged(g);
        assert_eq!(s.data()[&1].len(), 7);
    }
    // A busy leader answers reads under its lease.
    let l = c.leader(10);
    for _ in 0..20 {
        let _ = c.get(10, 1);
    }
    let st = c.node(l).stats();
    assert!(st.lease_reads > 0, "{st:?}");
}

/// [`fast`] with the log written on its own thread.
fn threaded() -> RaftConfig {
    RaftConfig {
        log_writer_thread: true,
        ..fast()
    }
}

#[test]
fn a_log_writer_thread_replicates_and_keeps_writes_through_crashes() {
    let mut c = Cluster::new(&[1, 2, 3], threaded());
    for g in 10..14 {
        c.create(g, &[1, 2, 3]);
    }
    for g in 10..14 {
        for i in 0..20 {
            c.put(g, i % 3, g * 1000 + i);
        }
        assert_eq!(c.get(g, 0), Some(g * 1000 + 18));
    }
    let syncs: u64 = c.members.values().map(|m| m.node.stats().syncs).sum();
    assert!(syncs > 0);
    for (n, id) in [1, 2, 3].into_iter().enumerate() {
        c.crash_restart(id, 2000 + n as u64);
    }
    for g in 10..14 {
        assert_eq!(c.get(g, 0), Some(g * 1000 + 18));
        assert_eq!(c.get(g, 2), Some(g * 1000 + 17));
        let s = c.converged(g);
        assert_eq!(s.data()[&1].len(), 7);
    }
}

/// The log writer thread with its syncs overlapped (each takes 2 ms, up to
/// four at once): writes from several clients replicate, syncs run side by
/// side, and every acknowledged write survives crashes that lose whatever
/// wasn't synced.
#[test]
fn a_pipelined_log_writer_overlaps_syncs_and_keeps_acknowledged_writes() {
    let mut c = Cluster::with_stores(&[1, 2, 3], threaded(), |s| {
        s.set_sync_pipeline(4);
        s.set_sync_delay(|| Duration::from_millis(2));
    });
    for g in 20..24 {
        c.create(g, &[1, 2, 3]);
    }
    std::thread::scope(|s| {
        for t in 0..8u64 {
            let c = &c;
            s.spawn(move || {
                for i in 0..25 {
                    c.put(20 + t % 4, t, t * 1000 + i);
                }
            });
        }
    });
    let most = c
        .members
        .values()
        .map(|m| m.store.most_syncs_at_once())
        .max()
        .unwrap_or(0);
    assert!(most > 1, "syncs never overlapped (most at once: {most})");
    for (n, id) in [1, 2, 3].into_iter().enumerate() {
        c.crash_restart(id, 3000 + n as u64);
    }
    for t in 0..8u64 {
        assert_eq!(c.get(20 + t % 4, t), Some(t * 1000 + 24), "client {t}");
    }
    for g in 20..24 {
        c.converged(g);
    }
}

/// SE1160: followers whose log syncs take longer than an election timeout
/// (a busy disk they share, under a bulk load) answer their leader's
/// heartbeats without waiting for them, so its quorum check holds and the
/// leader keeps the group while writes go on. Before, every message of a
/// follower's ready waited for its sync, and the leader stepped down.
#[test]
fn slow_follower_syncs_do_not_cost_the_leader_its_leadership() {
    // Syncs on their own workers (the gateway's default), each taking the
    // store's sync delay.
    let c = Cluster::with_stores(&[1, 2, 3], threaded(), |s| s.set_sync_pipeline(1));
    c.create(30, &[1, 2, 3]);
    c.put(30, 0, 1);
    let l = c.leader(30);
    // Four election timeouts of the fast timings (10 ms ticks, 10 ticks).
    for (id, m) in &c.members {
        if *id != l {
            m.store.set_sync_delay(|| Duration::from_millis(400));
        }
    }
    let term = c.node(l).status(30).expect("status").term;
    let began = Instant::now();
    let mut i = 0;
    while began.elapsed() < Duration::from_millis(2000) {
        i += 1;
        c.put(30, i % 3, i);
        let st = c.node(l).status(30).expect("status");
        assert!(
            st.is_leader && st.term == term,
            "the leader lost the group after {} ms ({i} writes): {st:?}",
            began.elapsed().as_millis()
        );
    }
    assert!(i >= 2, "{i} writes");
    // The followers still sent nothing that needs a sync before it.
    for (id, m) in &c.members {
        m.store.set_sync_delay(|| Duration::ZERO);
        assert!(m.node.stats().syncs > 0, "node {id}");
    }
    assert_eq!(c.converged(30).data()[&(i % 3)].last(), Some(&i));
}

/// SE2321: when every member's log syncs take longer than an election
/// timeout (three nodes on one busy disk), the leader keeps the group while
/// writes go on: its heartbeats and appends don't wait for its own sync,
/// so its followers keep hearing from it and none stands for election.
#[test]
fn slow_syncs_on_every_member_do_not_start_elections() {
    let c = Cluster::with_stores(&[1, 2, 3], threaded(), |s| s.set_sync_pipeline(1));
    c.create(31, &[1, 2, 3]);
    c.put(31, 0, 1);
    let l = c.leader(31);
    // Four election timeouts of the fast timings (10 ms ticks, 10 ticks),
    // on the leader too.
    for m in c.members.values() {
        m.store.set_sync_delay(|| Duration::from_millis(400));
    }
    let term = c.node(l).status(31).expect("status").term;
    let began = Instant::now();
    let mut i = 0;
    while began.elapsed() < Duration::from_millis(3000) {
        i += 1;
        c.put(31, i % 3, i);
        let st = c.node(l).status(31).expect("status");
        assert!(
            st.is_leader && st.term == term,
            "the leader lost the group after {} ms ({i} writes): {st:?}",
            began.elapsed().as_millis()
        );
    }
    for (id, m) in &c.members {
        m.store.set_sync_delay(|| Duration::ZERO);
        let st = m.node.status(31).expect("status");
        assert_eq!(st.term, term, "node {id} moved to a new term: {st:?}");
    }
    assert!(i >= 2, "{i} writes");
    assert_eq!(c.converged(31).data()[&(i % 3)].last(), Some(&i));
}

/// SE2321: as above with the gateway's shape: many groups, leaders spread
/// over the members, the default sync pipeline, writers on every group at
/// once, every member's syncs 2-4 election timeouts long. No group may
/// change its term.
#[test]
fn slow_syncs_on_every_member_keep_spread_leaders_under_load() {
    let c = Cluster::with_stores(&[1, 2, 3], threaded(), |s| {
        s.set_sync_pipeline(crate::logstore::SYNC_PIPELINE);
    });
    let groups: Vec<GroupId> = (40..52).collect();
    for (i, g) in groups.iter().enumerate() {
        c.create(*g, &[1, 2, 3]);
        c.put(*g, 0, 1);
        let want = 1 + (i as u64 % 3);
        let l = c.leader(*g);
        if l != want {
            c.node(l).transfer_leader(*g, want).expect("transfer");
            until("the spread leader", || (c.leader(*g) == want).then_some(()));
        }
    }
    let terms: Vec<u64> = groups
        .iter()
        .map(|g| c.node(c.leader(*g)).status(*g).expect("status").term)
        .collect();
    let writes = Arc::new(std::sync::atomic::AtomicU64::new(0));
    for m in c.members.values() {
        let syncs = Arc::new(std::sync::atomic::AtomicU64::new(0));
        m.store.set_sync_delay(move || {
            Duration::from_millis(200 + 200 * (syncs.fetch_add(1, Ordering::Relaxed) % 2))
        });
    }
    let began = Instant::now();
    std::thread::scope(|scope| {
        for group in &groups {
            for writer in 0..2u64 {
                let (cluster, writes, group) = (&c, writes.clone(), *group);
                scope.spawn(move || {
                    let mut value = 0;
                    while began.elapsed() < Duration::from_millis(4000) {
                        value += 1;
                        let leader = cluster.members.iter().find_map(|(id, m)| {
                            m.node.status(group).filter(|st| st.is_leader).map(|_| *id)
                        });
                        let Some(leader) = leader else { continue };
                        if let Ok(slot) = cluster.node(leader).propose(
                            group,
                            toy::put(writer, value),
                            Durability::Strict,
                        ) && matches!(slot.wait_timeout(WAIT), Some(Ok(_)))
                        {
                            writes.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                });
            }
        }
    });
    for m in c.members.values() {
        m.store.set_sync_delay(|| Duration::ZERO);
    }
    let mut moved = Vec::new();
    for (g, t) in groups.iter().zip(&terms) {
        for (id, m) in &c.members {
            let st = m.node.status(*g).expect("status");
            if st.term != *t {
                moved.push(format!("group {g} node {id}: term {t} -> {}", st.term));
            }
        }
    }
    let writes = writes.load(Ordering::Relaxed);
    assert!(
        moved.is_empty(),
        "{} replicas moved to a new term ({writes} writes): {moved:?}",
        moved.len()
    );
    assert!(writes >= 12, "{writes} writes");
}

/// SE2321: a leader transfer while every member's syncs are slow (two to
/// four election timeouts) elects its target once. The target's vote
/// requests wait for its own term and vote to be durable, and each vote
/// for its voter's; before, the third replica's election timer ran out
/// meanwhile (it had heard of the new term, not of a leader in it), its
/// pre-vote passed (no one knew a leader) and it stood too, and the
/// elections went on: terms climbed by dozens and no write committed for
/// seconds at a time (three gateways on one busy disk, spread shard
/// leaders moved back and forth).
#[test]
fn transfers_under_slow_syncs_elect_their_target_once() {
    let c = Cluster::with_stores(&[1, 2, 3], threaded(), |s| {
        s.set_sync_pipeline(crate::logstore::SYNC_PIPELINE);
    });
    c.create(53, &[1, 2, 3]);
    c.put(53, 0, 1);
    let first = c.node(c.leader(53)).status(53).expect("status").term;
    for m in c.members.values() {
        let k = Arc::new(std::sync::atomic::AtomicU64::new(0));
        m.store.set_sync_delay(move || {
            Duration::from_millis(200 + 200 * (k.fetch_add(1, Ordering::Relaxed) % 2))
        });
    }
    // The disk stays slow: a few writes first (the stretch counts
    // several slow syncs, never one).
    for i in 0..4 {
        c.put(53, 0, i);
    }
    let transfers = 6u64;
    let mut took = Vec::new();
    for i in 0..transfers {
        let l = c.leader(53);
        let to = 1 + (l % 3);
        let began = Instant::now();
        c.node(l).transfer_leader(53, to).expect("transfer");
        let mut seen: Vec<(u128, u64, u64, Option<u64>, bool)> = Vec::new();
        while !c.node(to).status(53).is_some_and(|s| s.is_leader) {
            for (id, m) in &c.members {
                let s = m.node.status(53).expect("status");
                let row = (
                    began.elapsed().as_millis(),
                    *id,
                    s.term,
                    s.leader,
                    s.is_leader,
                );
                let last = seen
                    .iter()
                    .rev()
                    .find(|r| r.1 == *id)
                    .map(|r| (r.2, r.3, r.4));
                if last != Some((row.2, row.3, row.4)) {
                    seen.push(row);
                }
            }
            let st: Vec<String> = c
                .members
                .iter()
                .map(|(id, m)| {
                    let s = m.node.status(53).expect("status");
                    format!(
                        "n{id} term {} leader {:?} is_leader {}",
                        s.term, s.leader, s.is_leader
                    )
                })
                .collect();
            assert!(
                began.elapsed() < Duration::from_secs(5),
                "transfer {i} from {l} to {to} not done in 5 s (term was {first} before the first; done ones took {took:?} ms): {st:?}; seen (ms, node, term, leader, leads) {seen:?}; stretch {:?}",
                c.members
                    .values()
                    .map(|m| m.node.stats().election_stretch_per_mille)
                    .collect::<Vec<_>>()
            );
            std::thread::sleep(Duration::from_millis(5));
        }
        took.push(began.elapsed().as_millis());
        c.put(53, 1, i);
    }
    for (id, m) in &c.members {
        let pm = m.node.stats().election_stretch_per_mille;
        assert!(pm > 1000, "node {id}: no stretch while its syncs were slow");
        m.store.set_sync_delay(|| Duration::ZERO);
    }
    let term = c.node(c.leader(53)).status(53).expect("status").term;
    // The stretch ends once the slow syncs are older than its window.
    let fast = Instant::now();
    c.put(53, 2, 0);
    for (id, m) in &c.members {
        while m.node.stats().election_stretch_per_mille != 1000 {
            assert!(
                fast.elapsed() < super::stretch::WINDOW + Duration::from_secs(2),
                "node {id}: still stretched {} ms after its syncs were fast again",
                fast.elapsed().as_millis()
            );
            std::thread::sleep(Duration::from_millis(10));
        }
    }
    assert_eq!(
        term - first,
        transfers,
        "{transfers} transfers moved the term from {first} to {term} (each took {took:?} ms)"
    );
}

/// Time to a new leader after the leader of a 3-node group stops, `kills`
/// times, alternating the election stretch off and on (SE2321). Per mode,
/// sorted, in ms.
fn failovers(c: &mut Cluster, group: GroupId, kills: usize, both: bool) -> (Vec<u128>, Vec<u128>) {
    let (mut off, mut on) = (Vec::new(), Vec::new());
    for k in 0..kills * if both { 2 } else { 1 } {
        let stretch_off = both && k % 2 == 0;
        for m in c.members.values() {
            m.node.set_stretch_off(stretch_off);
        }
        let l = c.leader(group);
        let store = c.stop(l);
        let began = Instant::now();
        let new = until("a new leader", || {
            c.members
                .iter()
                .find_map(|(id, m)| m.node.status(group).filter(|s| s.is_leader).map(|_| *id))
        });
        let took = began.elapsed().as_millis();
        assert_ne!(new, l);
        if stretch_off {
            off.push(took);
        } else {
            on.push(took);
        }
        c.start(l, store);
        c.node(l).set_stretch_off(stretch_off);
        c.put(group, 0, k as u64);
        let _ = c.converged(group);
    }
    off.sort_unstable();
    on.sort_unstable();
    (off, on)
}

/// SE2321: on healthy syncs the stretch is off (exactly 1.0) and a leader
/// failover takes no longer with it than without it: 10 stops each,
/// interleaved.
#[test]
fn failover_on_healthy_syncs_is_no_slower_with_the_stretch() {
    let mut c = Cluster::new(&[1, 2, 3], threaded());
    c.create(54, &[1, 2, 3]);
    c.put(54, 0, 1);
    let (off, on) = failovers(&mut c, 54, 10, true);
    for (id, m) in &c.members {
        assert_eq!(m.node.stats().election_stretch_per_mille, 1000, "node {id}");
        assert_eq!(m.node.stats().stretched_ticks, 0, "node {id}");
    }
    println!("failover ms, healthy syncs: stretch off {off:?}, on {on:?}");
    // Same code path when the stretch is 1.0: the medians differ by
    // election-timeout randomness only.
    let t = threaded().tick.as_millis() * threaded().election_ticks as u128;
    assert!(
        on[on.len() / 2] <= off[off.len() / 2] + t,
        "off {off:?} on {on:?}"
    );
}

/// SE2321: with every member's syncs slow (2-4 election timeouts), a
/// leader failover still ends, within the stretch's cap: 10 stops.
#[test]
fn failover_on_slow_syncs_ends_within_the_stretch_cap() {
    let mut c = Cluster::with_stores(&[1, 2, 3], threaded(), |s| {
        s.set_sync_pipeline(crate::logstore::SYNC_PIPELINE);
    });
    c.create(55, &[1, 2, 3]);
    c.put(55, 0, 1);
    for m in c.members.values() {
        let k = Arc::new(std::sync::atomic::AtomicU64::new(0));
        m.store.set_sync_delay(move || {
            Duration::from_millis(200 + 200 * (k.fetch_add(1, Ordering::Relaxed) % 2))
        });
    }
    c.put(55, 0, 2);
    c.put(55, 0, 3);
    let (_, on) = failovers(&mut c, 55, 10, false);
    for m in c.members.values() {
        m.store.set_sync_delay(|| Duration::ZERO);
    }
    println!("failover ms, syncs 200-400 ms: {on:?}");
    // At most twice the capped timeout (raft-rs randomizes it up to 2x),
    // and the election's syncs (a few).
    let t = threaded().tick.as_millis() * threaded().election_ticks as u128;
    let cap = 2 * u128::from(super::stretch::MAX_STRETCH) * t + 4 * 400;
    assert!(on.iter().all(|ms| *ms <= cap), "{on:?} past {cap} ms");
}

#[test]
fn a_log_writer_thread_installs_snapshots_on_a_lagging_follower() {
    let cfg = RaftConfig {
        compact_after: 10,
        ..threaded()
    };
    let c = Cluster::new(&[1, 2, 3], cfg);
    c.create(3, &[1, 2, 3]);
    c.put(3, 0, 0);
    let l = c.leader(3);
    let lagging = c.members.keys().copied().find(|id| *id != l).expect("f");
    c.net.isolate(lagging, true);
    for i in 1..60 {
        c.put(3, i % 5, i);
    }
    c.net.isolate(lagging, false);
    let s = c.converged(3);
    assert_eq!(s.data()[&4].last(), Some(&59));
}

#[test]
fn an_isolated_leaders_proposal_is_dropped_definitely() {
    let c = Cluster::new(&[1, 2, 3], fast());
    c.create(1, &[1, 2, 3]);
    c.put(1, 1, 1);
    let old = c.leader(1);
    c.net.isolate(old, true);
    let slot = c
        .node(old)
        .propose(1, toy::put(1, 99), Durability::Strict)
        .expect("still leads for now");
    // The others elect a new leader and commit their own entries.
    let new = until("a new leader", || {
        c.members
            .keys()
            .copied()
            .find(|id| *id != old && c.node(*id).status(1).is_some_and(|s| s.is_leader))
    });
    let s = c
        .node(new)
        .propose(1, toy::put(1, 2), Durability::Strict)
        .expect("propose");
    assert!(matches!(s.wait_timeout(WAIT), Some(Ok(_))));
    c.net.isolate(old, false);
    // Dropped when the old leader heard of the new one first; unknown when
    // it stepped down on its own (it lost its majority) before that.
    let got = slot.wait_timeout(WAIT);
    assert!(
        matches!(got, Some(Err(RaftError::Dropped | RaftError::Unknown))),
        "{got:?}"
    );
    assert_eq!(c.get(1, 1), Some(2));
    let st = c.converged(1);
    assert_eq!(st.data()[&1], vec![1, 2]);
    // A replica that doesn't lead refuses at once.
    let follower = c
        .members
        .keys()
        .copied()
        .find(|id| *id != c.leader(1))
        .expect("f");
    assert!(matches!(
        c.node(follower)
            .propose(1, toy::put(1, 3), Durability::Strict),
        Err(RaftError::NotLeader { .. })
    ));
}

#[test]
fn crashes_keep_every_acknowledged_write() {
    let mut c = Cluster::new(&[1, 2, 3], fast());
    c.create(1, &[1, 2, 3]);
    c.create(2, &[1, 2, 3]);
    for i in 0..30 {
        c.put(1 + i % 2, i, i);
    }
    for (n, id) in [1, 2, 3].into_iter().enumerate() {
        c.crash_restart(id, 1000 + n as u64);
    }
    for i in 0..30 {
        assert_eq!(c.get(1 + i % 2, i), Some(i));
    }
    c.converged(1);
    c.converged(2);
}

#[test]
fn membership_changes_through_learners_and_joint_consensus() {
    let c = Cluster::new(&[1, 2, 3, 4], fast());
    c.create(7, &[1, 2, 3]);
    for i in 0..10 {
        c.put(7, i, i);
    }
    let change = |changes: &[(ConfChangeType, NodeId)]| {
        until("a membership change", || {
            let l = c.leader(7);
            let mut cc = ConfChangeV2::default();
            for (t, id) in changes {
                let mut s = ConfChangeSingle::default();
                s.set_change_type(*t);
                s.node_id = *id;
                cc.mut_changes().push(s);
            }
            let slot = c.node(l).change_membership(7, cc).ok()?;
            slot.wait_timeout(WAIT).and_then(Result::ok)
        })
    };
    change(&[(ConfChangeType::AddLearnerNode, 4)]);
    until("the learner to catch up", || {
        c.node(4)
            .query_local(7, &toy::history(9))
            .filter(|(_, v)| toy::values(v) == vec![9])
    });
    // Promote 4 and remove 1 at once: a joint configuration, left
    // automatically.
    change(&[
        (ConfChangeType::AddNode, 4),
        (ConfChangeType::RemoveNode, 1),
    ]);
    until("the joint configuration to be left", || {
        let l = c.leader(7);
        c.node(l)
            .status(7)
            .filter(|s| s.voters_outgoing.is_empty() && !s.voters.contains(&1))
    });
    c.put(7, 100, 100);
    until("node 1 to drop the group", || {
        c.node(1).status(7).is_none().then_some(())
    });
    let l = c.leader(7);
    let mut v = c.node(l).status(7).expect("status").voters;
    v.sort_unstable();
    assert_eq!(v, vec![2, 3, 4]);
    assert_eq!(c.get(7, 100), Some(100));
}

#[test]
fn a_lagging_follower_catches_up_from_a_snapshot() {
    let cfg = RaftConfig {
        compact_after: 10,
        ..fast()
    };
    let c = Cluster::new(&[1, 2, 3], cfg);
    c.create(3, &[1, 2, 3]);
    c.put(3, 0, 0);
    let l = c.leader(3);
    let lagging = c.members.keys().copied().find(|id| *id != l).expect("f");
    c.net.isolate(lagging, true);
    for i in 1..60 {
        c.put(3, i % 5, i);
    }
    c.net.isolate(lagging, false);
    let s = c.converged(3);
    assert_eq!(s.data()[&4].last(), Some(&59));
}

#[test]
fn a_replica_added_back_refuses_a_snapshot_from_before_its_removal() {
    stale_snapshot_after_a_re_add(false);
}

#[test]
fn a_replica_added_back_refuses_a_stale_snapshot_after_a_restart() {
    stale_snapshot_after_a_re_add(true);
}

/// SE1104. Node 1 leaves group 7 (its tombstone marks the removal) and is
/// added back as a learner. A snapshot taken while it was a voter and
/// still on its way (a slow link, a deposed leader's) reaches the new
/// replica. Installed, it would make node 1 a voter of the old membership
/// with an old state: refused. The leader's own snapshot then brings it up
/// as a learner. With `restart`, node 1 restarts after the new replica
/// wrote its term and before the old snapshot: the removal still holds.
fn stale_snapshot_after_a_re_add(restart: bool) {
    let mut c = Cluster::new(&[1, 2, 3], fast());
    c.create(7, &[1, 2, 3]);
    for i in 0..10 {
        c.put(7, i, i);
    }
    let change = |changes: &[(ConfChangeType, NodeId)]| {
        until("a membership change", || {
            let l = c.leader(7);
            let mut cc = ConfChangeV2::default();
            for (t, id) in changes {
                let mut s = ConfChangeSingle::default();
                s.set_change_type(*t);
                s.node_id = *id;
                cc.mut_changes().push(s);
            }
            let slot = c.node(l).change_membership(7, cc).ok()?;
            slot.wait_timeout(WAIT).and_then(Result::ok)
        })
    };
    // The old snapshot: node 2's state while node 1 still votes.
    c.converged(7);
    let (old_index, old_state) = c.node(2).query_local(7, &toy::dump()).expect("state");
    let old_term = c.node(2).status(7).expect("status").term;

    change(&[(ConfChangeType::RemoveNode, 1)]);
    until("node 1 to drop the group", || {
        c.node(1).status(7).is_none().then_some(())
    });
    c.net.isolate(1, true);
    change(&[(ConfChangeType::AddLearnerNode, 1)]);
    let leader = c.leader(7);
    let st = c.node(leader).status(7).expect("status");
    assert!(st.learners.contains(&1));

    // The leader's heartbeat creates the new replica; the old snapshot
    // follows, in the leader's term.
    let send = |c: &Cluster, seq: u64, msg: Message| {
        let frame = Frame {
            from: leader,
            to: 1,
            seq,
            items: vec![Item::Raft(7, st.applied, msg)],
            ..Frame::default()
        };
        c.node(1).deliver(frame.encode());
    };
    send(
        &c,
        1,
        raft_msg(MessageType::MsgHeartbeat, leader, 1, st.term),
    );
    until("the new replica", || c.node(1).status(7));
    if restart {
        c.crash_restart(1, 5);
        c.net.isolate(1, true);
        assert!(c.node(1).status(7).is_none());
        send(
            &c,
            1,
            raft_msg(MessageType::MsgHeartbeat, leader, 1, st.term),
        );
        until("the new replica again", || c.node(1).status(7));
    }
    let mut cs = ConfState::default();
    cs.voters = vec![1, 2, 3];
    let mut meta = SnapshotMetadata::default();
    meta.index = old_index;
    meta.term = old_term;
    meta.set_conf_state(cs);
    let mut snap = Snapshot::default();
    snap.set_metadata(meta);
    snap.data = old_state.into();
    let mut old = raft_msg(MessageType::MsgSnapshot, leader, 1, st.term);
    old.set_snapshot(snap);
    send(&c, 2, old);
    until("the old snapshot to be handled", || {
        let now = c.node(1).status(7)?;
        (c.node(1).stats().stale_snapshots_refused > 0 || now.applied >= old_index).then_some(())
    });
    let now = c.node(1).status(7).expect("replica");
    assert!(
        !now.voters.contains(&1) && now.applied < old_index,
        "node 1 installed a snapshot from before its removal: {now:?}"
    );
    assert_eq!(c.node(1).stats().stale_snapshots_refused, 1);

    // Back in touch: the leader's snapshot, newer than the re-add.
    c.net.isolate(1, false);
    c.put(7, 100, 100);
    until("node 1 to catch up as a learner", || {
        let now = c.node(1).status(7)?;
        let (_, values) = c.node(1).query_local(7, &toy::history(100))?;
        (now.learners == vec![1] && !now.voters.contains(&1) && toy::values(&values) == vec![100])
            .then_some(())
    });
    assert_eq!(c.node(1).stats().stale_snapshots_refused, 1);
}

#[test]
fn idle_groups_quiesce_wake_and_fail_over() {
    let mut c = Cluster::new(&[1, 2, 3], fast());
    for g in 1..=20 {
        c.create(g, &[1, 2, 3]);
        c.put(g, 1, g);
    }
    until("every group to quiesce", || {
        c.members
            .values()
            .all(|m| m.node.stats().active == 0)
            .then_some(())
    });
    // A read of a quiesced group goes through `ReadIndex` (no lease
    // without heartbeats); a write wakes the group.
    let before: u64 = c.members.values().map(|m| m.node.stats().index_reads).sum();
    assert_eq!(c.get(5, 1), Some(5));
    let after: u64 = c.members.values().map(|m| m.node.stats().index_reads).sum();
    assert!(after > before);
    c.put(5, 1, 500);
    assert_eq!(c.get(5, 1), Some(500));
    until("quiescing again", || {
        c.members
            .values()
            .all(|m| m.node.stats().active == 0)
            .then_some(())
    });
    // Stop the node leading group 1: store liveness wakes its groups on
    // the others, which elect new leaders.
    let dead = c.leader(1);
    let led: Vec<GroupId> = (1..=20)
        .filter(|g| c.node(dead).status(*g).is_some_and(|s| s.is_leader))
        .collect();
    let _ = c.stop(dead);
    let t = Instant::now();
    for g in &led {
        let l = c.leader(*g);
        assert_ne!(l, dead);
        assert_eq!(c.get(*g, 1), Some(if *g == 5 { 500 } else { *g }));
    }
    assert!(t.elapsed() < WAIT);
}

/// The lease a leader publishes for its own reads ([`Node::leader_barrier`])
/// holds only while a quorum keeps accepting its frames: cut off, it runs
/// out (the leader hasn't even noticed it lost anything yet), and from then
/// on a read gets no answer until the replica stops leading. A transfer
/// gives the lease up at once.
#[test]
fn a_leader_cut_off_from_its_followers_loses_its_lease() {
    // The leader notices a lost quorum late (its own election timeout is
    // long); the lease is as short as everyone's.
    let late = RaftConfig {
        election_ticks: 200,
        ..fast()
    };
    let mut c = Cluster::new(&[2, 3], fast());
    c.cfg = late;
    c.start(1, MemLogStore::new());
    c.cfg = fast();
    c.create(1, &[1, 2, 3]);
    c.put(1, 1, 1);
    until("node 1 to lead", || {
        let l = c.leader(1);
        if l != 1 {
            let _ = c.node(l).transfer_leader(1, 1);
            std::thread::sleep(Duration::from_millis(20));
        }
        c.node(1).status(1).filter(|s| s.is_leader).map(|_| ())
    });
    c.put(1, 1, 1);
    // The lease holds and is published: reads check it without the lock.
    until("the lease", || {
        matches!(c.node(1).leader_barrier(1), Ok(None)).then_some(())
    });
    assert!(c.node(1).lease_holds(1));
    // A follower holds no lease, and its barrier is refused.
    assert!(!c.node(2).lease_holds(1));
    assert!(matches!(
        c.node(2).leader_barrier(1),
        Err(RaftError::NotLeader { .. })
    ));
    c.net.isolate(1, true);
    until("the lease to run out", || {
        (!c.node(1).lease_holds(1)).then_some(())
    });
    assert!(
        c.node(1).status(1).is_some_and(|s| s.is_leader),
        "the cut-off leader hasn't noticed yet"
    );
    // The others elect a leader and commit.
    let new = until("a new leader", || {
        [2, 3]
            .into_iter()
            .find(|id| c.node(*id).status(1).is_some_and(|s| s.is_leader))
    });
    let s = c
        .node(new)
        .propose(1, toy::put(1, 2), Durability::Strict)
        .expect("propose");
    assert!(matches!(s.wait_timeout(WAIT), Some(Ok(_))));
    // The old leader still believes it leads, but its read gets no answer:
    // no lease, and no quorum confirms it.
    assert!(c.node(1).status(1).is_some_and(|s| s.is_leader));
    let slot = c
        .node(1)
        .leader_barrier(1)
        .expect("still a leader")
        .expect("no lease: it must ask a quorum");
    assert_eq!(slot.wait_timeout(Duration::from_millis(300)), None);
    assert!(!c.node(1).lease_holds(1));
    // Back in touch it follows the new leader, and the read fails.
    c.net.isolate(1, false);
    assert!(matches!(
        slot.wait_timeout(WAIT),
        Some(Err(RaftError::NotLeader { .. }))
    ));
    assert!(matches!(
        c.node(1).leader_barrier(1),
        Err(RaftError::NotLeader { .. })
    ));
    // The new leader's lease is given up the moment a transfer starts.
    until("the new leader's lease", || {
        matches!(c.node(new).leader_barrier(1), Ok(None)).then_some(())
    });
    assert!(c.node(new).lease_holds(1));
    let to = if new == 2 { 3 } else { 2 };
    c.node(new).transfer_leader(1, to).expect("transfer");
    assert!(!c.node(new).lease_holds(1));
}

/// A clock that can stand still, as a VM's guest clock does while its
/// host has the VM stopped (QEMU puts kvmclock back at the resume): after
/// [`StopClock::resume`] it reads behind true time by the stop. With
/// `counter`, its cycle counter kept counting (an x86 TSC on a plain
/// stop and resume). While stopped the counter reads as at the stop: in a
/// real freeze nothing reads it (the guest doesn't run), but here the
/// driver keeps turning, and a counter that ran on would show the stop in
/// turn-sized pieces, each under the stop bound, and wash it out (SE2416).
/// At the resume it jumps by the whole stop.
struct StopClock {
    origin: Instant,
    /// The time not counted so far, and when the clock stood still.
    state: std::sync::Mutex<(Duration, Option<Instant>)>,
    counter: bool,
}

impl StopClock {
    fn new(counter: bool) -> Arc<Self> {
        Arc::new(Self {
            origin: Instant::now(),
            state: std::sync::Mutex::new((Duration::ZERO, None)),
            counter,
        })
    }

    fn stop(&self) {
        let mut s = lock(&self.state);
        if s.1.is_none() {
            s.1 = Some(Instant::now());
        }
    }

    fn resume(&self) {
        let mut s = lock(&self.state);
        if let Some(at) = s.1.take() {
            s.0 += at.elapsed();
        }
    }
}

impl Clock for StopClock {
    fn now(&self) -> Instant {
        let s = lock(&self.state);
        let at = s.1.unwrap_or_else(Instant::now);
        at.checked_sub(s.0).unwrap_or(at)
    }
    fn wall(&self) -> std::time::SystemTime {
        let s = lock(&self.state);
        let behind = s.0 + s.1.map_or(Duration::ZERO, |at| at.elapsed());
        std::time::SystemTime::now() - behind
    }
    fn stop_sources(&self) -> sprig_common::time::StopSources {
        sprig_common::time::StopSources {
            boot: None,
            counter: self.counter.then(|| {
                let at = lock(&self.state).1.unwrap_or_else(Instant::now);
                u64::try_from(at.duration_since(self.origin).as_nanos()).unwrap_or(u64::MAX)
            }),
        }
    }
}

/// Node 1 leads group 1 with its lease published, its clock a [`StopClock`]
/// (`counter`: one that kept counting). Its peers are 2 and 3.
fn leader_with_stop_clock(counter: bool) -> (Cluster, Arc<StopClock>) {
    let clock = StopClock::new(counter);
    let mut c = Cluster::new(&[2, 3], fast());
    c.clocks.insert(1, Arc::clone(&clock) as Arc<dyn Clock>);
    c.start(1, MemLogStore::new());
    c.create(1, &[1, 2, 3]);
    c.put(1, 1, 1);
    until("node 1 to lead", || {
        let l = c.leader(1);
        if l != 1 {
            let _ = c.node(l).transfer_leader(1, 1);
            std::thread::sleep(Duration::from_millis(20));
        }
        c.node(1).status(1).filter(|s| s.is_leader).map(|_| ())
    });
    c.put(1, 1, 1);
    until("the lease", || {
        matches!(c.node(1).leader_barrier(1), Ok(None)).then_some(())
    });
    assert!(c.node(1).lease_holds(1));
    (c, clock)
}

/// Freezes node 1 as a stopped VM (its clock stands still, nobody reaches
/// it), lets 2 and 3 elect a leader and commit, then resumes its clock with
/// the network still cut. Returns the new leader.
fn freeze_leader(c: &Cluster, clock: &StopClock) -> NodeId {
    clock.stop();
    c.net.isolate(1, true);
    let new = until("a new leader", || {
        [2, 3]
            .into_iter()
            .find(|id| c.node(*id).status(1).is_some_and(|s| s.is_leader))
    });
    let s = c
        .node(new)
        .propose(1, toy::put(1, 2), Durability::Strict)
        .expect("propose");
    assert!(matches!(s.wait_timeout(WAIT), Some(Ok(_))));
    clock.resume();
    new
}

/// A leader whose clock stood still (a frozen VM: SE1843) believes a lease
/// that ran out in true time. With no second clock and nobody reaching it,
/// nothing can tell it (the window SE1821 leaves open); the first frame
/// that reaches it after the thaw drops every lease at once (SE1822), and
/// the node counts the stop.
#[test]
fn a_thawed_leader_drops_its_lease_on_the_first_frame() {
    let (c, clock) = leader_with_stop_clock(false);
    // A peer's frames show a stop once it was heard for a second.
    std::thread::sleep(Duration::from_millis(1200));
    until("the lease again", || {
        matches!(c.node(1).leader_barrier(1), Ok(None)).then_some(())
    });
    let _new = freeze_leader(&c, &clock);
    // The open window: cut off, no counter, its clock behind.
    assert!(c.node(1).lease_holds(1), "nothing can show the stop yet");
    c.net.isolate(1, false);
    until("the lease to go", || {
        (!c.node(1).lease_holds(1)).then_some(())
    });
    let st = c.node(1).stats();
    assert!(st.lease_drops[0] >= 1, "a peer's frame showed it: {st:?}");
    assert!(!c.node(1).lease_holds(1));
}

/// With a cycle counter that kept counting (x86 TSC on a plain KVM stop
/// and resume), the thawed leader drops its lease before any frame
/// reaches it: the lock-free check compares the counter (SE1821).
#[test]
fn a_counter_that_kept_counting_drops_the_lease_while_cut_off() {
    let (c, clock) = leader_with_stop_clock(true);
    // The counter is calibrated over a quarter second of driver turns.
    until("a calibrated counter", || {
        c.node(1).counting_clock().then_some(())
    });
    until("the lease again", || {
        matches!(c.node(1).leader_barrier(1), Ok(None)).then_some(())
    });
    let _new = freeze_leader(&c, &clock);
    assert!(!c.node(1).lease_holds(1), "the counter shows the stop");
    let st = c.node(1).stats();
    assert!(st.lease_drops[2] >= 1, "{st:?}");
    // Still cut off, no new lease: a read must ask a quorum.
    assert!(matches!(c.node(1).leader_barrier(1), Ok(Some(_)) | Err(_)));
    c.net.isolate(1, false);
}

/// A message of a newer term for a group this node leads drops the
/// group's published lease on delivery, before the driver steps it
/// (SE1823).
#[test]
fn a_newer_term_drops_the_published_lease_on_delivery() {
    let (c, _clock) = leader_with_stop_clock(false);
    let term = c.node(1).status(1).expect("status").term;
    let mut m = Message::default();
    m.set_msg_type(MessageType::MsgRequestPreVote);
    m.from = 2;
    m.to = 1;
    m.term = term + 1;
    let frame = Frame {
        from: 2,
        to: 1,
        epoch: 77,
        seq: 1,
        items: vec![Item::Raft(1, 0, m)],
        ..Frame::default()
    };
    c.node(1).deliver(frame.encode_parts().into_vec());
    assert!(!c.node(1).lease_holds(1));
    assert!(c.node(1).stats().lease_drops[1] >= 1);
    // The leader, still in its followers' leases, ignores the pre-vote:
    // the lease comes back once the driver stepped it.
    until("the lease again", || {
        matches!(c.node(1).leader_barrier(1), Ok(None)).then_some(())
    });
}

/// `lease_reads` off: no lease answers a read, the lock-free check
/// included; every read asks a quorum (SE1821).
#[test]
fn lease_reads_off_sends_every_read_through_a_quorum() {
    let (c, _clock) = leader_with_stop_clock(false);
    c.node(1).set_lease_reads(false);
    assert!(!c.node(1).lease_reads());
    assert!(!c.node(1).lease_holds(1));
    let before = c.node(1).stats();
    for _ in 0..5 {
        let slot = c
            .node(1)
            .leader_barrier(1)
            .expect("leads")
            .expect("no lease: asks a quorum");
        assert!(matches!(slot.wait_timeout(WAIT), Some(Ok(_))));
        assert_eq!(c.get(1, 1), Some(1));
    }
    let after = c.node(1).stats();
    assert_eq!(after.lease_reads, before.lease_reads);
    assert!(after.index_reads >= before.index_reads + 5);
    c.node(1).set_lease_reads(true);
    until("the lease again", || {
        matches!(c.node(1).leader_barrier(1), Ok(None)).then_some(())
    });
}

#[test]
fn leadership_moves_by_transfer() {
    let c = Cluster::new(&[1, 2, 3], fast());
    c.create(1, &[1, 2, 3]);
    c.put(1, 1, 1);
    let l = c.leader(1);
    let to = c.members.keys().copied().find(|id| *id != l).expect("f");
    c.node(l).transfer_leader(1, to).expect("transfer");
    until("the transfer", || {
        c.node(to).status(1).filter(|s| s.is_leader).map(|_| ())
    });
    c.put(1, 1, 2);
    assert_eq!(c.get(1, 1), Some(2));
}

/// A leader transfer whose target the leader can't reach runs out after an
/// election timeout, and the leader goes on leading. Its lease stayed off
/// for the rest of the term: every read confirmed leadership with a quorum,
/// and the simulator's leaders refused reads for good (`sim_ddl` seed
/// 47,994,375: a one-way cut [n1, n3] -> [n2] while n1 handed a unit to
/// n2). Now it comes back once the target accepted an entry appended after
/// the transfer, and not before (SE1990).
#[test]
fn a_transfer_that_ran_out_gives_the_lease_back_once_its_target_catches_up() {
    let c = Cluster::new(&[1, 2, 3], fast());
    c.create(1, &[1, 2, 3]);
    c.put(1, 1, 1);
    let l = c.leader(1);
    let to = c.members.keys().copied().find(|id| *id != l).expect("to");
    let other = 6 - l - to;
    until("the lease", || {
        matches!(c.node(l).leader_barrier(1), Ok(None)).then_some(())
    });
    let term = c.node(l).status(1).expect("status").term;
    // The leader's frames and the third replica's don't reach `to`; its
    // own reach both.
    c.net.set_cut(l, to, true);
    c.net.set_cut(other, to, true);
    c.node(l).transfer_leader(1, to).expect("transfer");
    assert!(!c.node(l).lease_holds(1));
    let transferring = || {
        lock(&c.node(l).cell(1).expect("cell").g)
            .raw
            .raft
            .lead_transferee
            .is_some()
    };
    until("the transfer to run out", || {
        (!transferring()).then_some(())
    });
    // Still cut off: `to` can't have accepted anything newer, so no lease.
    std::thread::sleep(Duration::from_millis(200));
    let st = c.node(l).status(1).expect("status");
    assert!(st.is_leader && st.term == term, "{st:?}");
    assert!(matches!(c.node(l).leader_barrier(1), Ok(Some(_))));
    assert!(!c.node(l).lease_holds(1));
    // Healed: the leader's empty entry reaches `to`, and the lease is back
    // in the same term.
    c.net.set_cut(l, to, false);
    c.net.set_cut(other, to, false);
    until("the lease after the transfer", || {
        matches!(c.node(l).leader_barrier(1), Ok(None)).then_some(())
    });
    assert!(c.node(l).lease_holds(1));
    let st = c.node(l).status(1).expect("status");
    assert!(st.is_leader && st.term == term, "{st:?}");
    c.put(1, 1, 2);
    assert_eq!(c.get(1, 1), Some(2));
}

/// A leader transfer's `MsgTimeoutNow` that arrives after a later frame of
/// its leader is dropped (SE1991): the transfer may have run out since,
/// and the leader's lease come back on this replica's acceptance of a
/// later entry (SE1990). In order, it starts the election.
#[test]
fn a_timeout_now_overtaken_by_a_later_frame_of_its_leader_is_dropped() {
    let c = Cluster::new(&[1, 2, 3], fast());
    c.create(1, &[1, 2, 3]);
    c.put(1, 1, 1);
    let l = c.leader(1);
    let f = c.members.keys().copied().find(|id| *id != l).expect("f");
    let term = c.node(l).status(1).expect("status").term;
    let frame = |seq: u64, items: Vec<Item>| {
        Frame {
            from: l,
            to: f,
            epoch: c.node(l).inner.epoch,
            seq,
            items,
            ..Frame::default()
        }
        .encode_parts()
        .into_vec()
    };
    let timeout_now = || {
        vec![Item::Raft(
            1,
            0,
            raft_msg(MessageType::MsgTimeoutNow, l, f, term),
        )]
    };
    let late = 1 << 40;
    c.node(f).deliver(frame(late, Vec::new()));
    c.node(f).deliver(frame(late - 1, timeout_now()));
    std::thread::sleep(Duration::from_millis(300));
    let st = c.node(f).status(1).expect("status");
    assert_eq!((st.term, st.leader), (term, Some(l)), "{st:?}");
    c.node(f).deliver(frame(late + 1, timeout_now()));
    until("the election it starts", || {
        c.node(f).status(1).filter(|s| s.is_leader).map(|_| ())
    });
}

#[test]
fn newest_seqs_are_kept_per_epoch_of_the_sender() {
    let mut n = Vec::new();
    assert!(!note_seq(&mut n, 7, 1));
    assert!(!note_seq(&mut n, 7, 3));
    assert!(note_seq(&mut n, 7, 2));
    // The newest again (an echo) came after nothing later.
    assert!(!note_seq(&mut n, 7, 3));
    // A restart's frames start over; a late frame of the old epoch is
    // still judged against that epoch.
    assert!(!note_seq(&mut n, 9, 1));
    assert!(note_seq(&mut n, 7, 2));
    assert!(!note_seq(&mut n, 7, 4));
    assert!(!note_seq(&mut n, 9, 2));
    for e in 10..14 {
        assert!(!note_seq(&mut n, e, 1));
    }
    assert_eq!(n.len(), 4);
    assert!(!note_seq(&mut n, 7, 1), "a fifth epoch back is forgotten");
}

/// A drained transfer answers the write in flight on the old leader first
/// and refuses new writes while it waits; then the leadership moves.
#[test]
fn a_drained_transfer_answers_the_writes_in_flight_before_the_leadership_moves() {
    let c = Cluster::new(&[1, 2, 3], fast());
    c.create(1, &[1, 2, 3]);
    c.put(1, 1, 1);
    let l = c.leader(1);
    let to = c.members.keys().copied().find(|id| *id != l).expect("f");
    // Cut off briefly, so the next write stays in flight.
    c.net.isolate(l, true);
    let slot = c
        .node(l)
        .propose(1, toy::put(1, 2), Durability::Strict)
        .expect("propose");
    std::thread::scope(|s| {
        let h = s.spawn(|| {
            c.node(l)
                .transfer_leader_drained(1, to, Duration::from_secs(2))
        });
        until("new writes refused while draining", || {
            matches!(
                c.node(l).propose(1, toy::put(9, 9), Durability::Strict),
                Err(RaftError::Busy(_))
            )
            .then_some(())
        });
        // The leadership hasn't moved while the write is in flight.
        std::thread::sleep(Duration::from_millis(20));
        assert!(c.node(l).status(1).is_some_and(|st| st.is_leader));
        c.net.isolate(l, false);
        let drained = h.join().expect("thread").expect("transfer");
        assert!(drained >= Duration::from_millis(20), "{drained:?}");
    });
    // Answered by the old leader: applied there, not left to the new one.
    assert!(matches!(slot.wait_timeout(WAIT), Some(Ok(_))));
    until("the transfer", || {
        c.node(to).status(1).filter(|s| s.is_leader).map(|_| ())
    });
    assert_eq!(c.get(1, 1), Some(2));
    // A transfer from a replica that doesn't lead is refused.
    assert!(matches!(
        c.node(l)
            .transfer_leader_drained(1, to, Duration::from_millis(10)),
        Err(RaftError::NotLeader { .. })
    ));
}

/// SE826: a replica that lags more than `TRANSFER_MAX_LAG` entries asks
/// for the leadership. The leader declines instead of starting a transfer
/// that couldn't finish, so its proposals aren't refused meanwhile; once the
/// replica caught up, the same request moves the leadership. Deterministic:
/// only the leader's frames to the replica are cut (it still reaches the
/// leader), and the election timeout is long enough that it keeps knowing
/// the leader while cut off.
#[test]
fn a_lagging_replicas_leadership_request_is_declined() {
    let cfg = RaftConfig {
        election_ticks: 300,
        ..fast()
    };
    let c = Cluster::new(&[1, 2, 3], cfg);
    c.create(1, &[1, 2, 3]);
    c.node(1).campaign(1).expect("campaign");
    c.put(1, 0, 0);
    let l = c.leader(1);
    let lagging = c.members.keys().copied().find(|id| *id != l).expect("f");
    until("the replica knows the leader", || {
        c.node(lagging)
            .status(1)
            .and_then(|s| (s.leader == Some(l)).then_some(()))
    });
    c.net.set_cut(l, lagging, true);
    let n = TRANSFER_MAX_LAG + 100;
    let slots: Vec<_> = (0..n)
        .map(|i| {
            c.node(l)
                .propose(1, toy::put(i % 5, i), Durability::Strict)
                .expect("propose")
        })
        .collect();
    for s in slots {
        assert!(matches!(s.wait_timeout(WAIT), Some(Ok(_))));
    }
    let declined = c.node(l).stats().leadership_requests_declined;
    c.node(lagging).request_leadership(1).expect("asked");
    until("the leader declined", || {
        (c.node(l).stats().leadership_requests_declined > declined).then_some(())
    });
    // Not refused as during a transfer: written and applied.
    let slot = c
        .node(l)
        .propose(1, toy::put(7, 7), Durability::Strict)
        .expect("no transfer runs, so the proposal is taken");
    assert!(matches!(slot.wait_timeout(WAIT), Some(Ok(_))));
    assert!(c.node(l).status(1).is_some_and(|s| s.is_leader));
    // Caught up: the request moves the leadership.
    c.net.set_cut(l, lagging, false);
    until("the replica caught up and leads", || {
        let _ = c.node(lagging).request_leadership(1);
        std::thread::sleep(Duration::from_millis(50));
        c.node(lagging)
            .status(1)
            .filter(|s| s.is_leader)
            .map(|_| ())
    });
}

/// SE1130: in an idle group, a follower the leader once took for
/// unreachable stays `Probe` in the leader's progress however long it has
/// held every entry (nothing is appended to move it to `Replicate`). Its
/// requests for the leadership were declined as a lagging replica's,
/// forever: a replacement waited 300 s for unit 0's leadership. Caught up,
/// it gets the leadership.
#[test]
fn a_caught_up_probing_replica_gets_the_leadership() {
    let c = Cluster::new(&[1, 2, 3], fast());
    c.create(1, &[1, 2, 3]);
    c.put(1, 1, 1);
    let l = c.leader(1);
    let f = c.members.keys().copied().find(|id| *id != l).expect("f");
    until("the follower knows the leader", || {
        c.node(f).status(1).and_then(|s| {
            (s.leader == Some(l) && s.applied >= c.node(l).committed(1)).then_some(())
        })
    });
    // Unreachable past the liveness timeout: the leader reports it so, and
    // its progress goes to `Probe`. Nothing is written afterwards.
    c.net.isolate(f, true);
    std::thread::sleep(Duration::from_millis(500));
    c.net.isolate(f, false);
    std::thread::sleep(Duration::from_millis(500));
    until("the caught-up follower leads", || {
        let _ = c.node(f).request_leadership(1);
        std::thread::sleep(Duration::from_millis(50));
        c.node(f).status(1).filter(|s| s.is_leader).map(|_| ())
    });
    assert_eq!(c.get(1, 1), Some(1));
}

#[test]
fn proposals_on_a_closed_node_fail_and_waiters_learn() {
    let mut c = Cluster::new(&[1, 2, 3], fast());
    c.create(1, &[1, 2, 3]);
    c.put(1, 1, 1);
    let l = c.leader(1);
    let n = c.node(l).clone();
    let _ = c.stop(l);
    assert_eq!(
        n.propose(1, toy::put(1, 2), Durability::Strict).err(),
        Some(RaftError::Closed)
    );
}

/// The toy machine, whose snapshot restores fail while `fail` counts down.
struct Flaky {
    inner: KvMachine,
    fail: Arc<std::sync::atomic::AtomicU32>,
}

impl StateMachine for Flaky {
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
        let left = self.fail.load(Ordering::Acquire);
        if left > 0 && index > INIT_INDEX {
            self.fail.store(left - 1, Ordering::Release);
            // As a store that fails halfway: some state already replaced.
            self.inner = KvMachine::new();
            return Err(RaftError::Storage("restore failed (injected)".into()));
        }
        self.inner.restore(index, data)
    }
}

/// A follower whose snapshot restore fails doesn't install the snapshot:
/// it keeps needing one, the leader sends it again, and once a restore
/// succeeds the follower holds what the others hold. The failures are
/// counted. Before the fix the follower installed the snapshot anyway
/// (its log said it held everything up to the snapshot's index while its
/// state didn't) and never converged.
#[test]
fn a_snapshot_that_fails_to_restore_is_refused_and_sent_again() {
    for threaded_writer in [false, true] {
        let fail = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let cfg = RaftConfig {
            compact_after: 10,
            log_writer_thread: threaded_writer,
            ..fast()
        };
        let f = Arc::clone(&fail);
        let mut c = Cluster {
            net: MemNetwork::new(),
            cfg,
            members: BTreeMap::new(),
            machines: Arc::new(move |_| {
                Box::new(Flaky {
                    inner: KvMachine::new(),
                    fail: Arc::clone(&f),
                }) as Box<dyn StateMachine>
            }),
            clocks: BTreeMap::new(),
        };
        for id in [1, 2, 3] {
            c.start(id, MemLogStore::new());
        }
        c.create(3, &[1, 2, 3]);
        c.put(3, 0, 0);
        let l = c.leader(3);
        let lagging = c.members.keys().copied().find(|id| *id != l).expect("f");
        c.net.isolate(lagging, true);
        for i in 1..60 {
            c.put(3, i % 5, i);
        }
        fail.store(2, Ordering::Release);
        c.net.isolate(lagging, false);
        let s = c.converged(3);
        assert_eq!(s.data()[&4].last(), Some(&59));
        assert_eq!(fail.load(Ordering::Acquire), 0, "both failures were hit");
        assert_eq!(
            c.node(lagging).stats().snapshot_restore_failures,
            2,
            "writer thread {threaded_writer}"
        );
        // The group goes on replicating on the follower.
        c.put(3, 9, 99);
        let s = c.converged(3);
        assert_eq!(s.data()[&9], vec![99]);
        assert!(!c.node(lagging).is_closed());
    }
}

/// The toy machine whose `removed` calls back into its node while another
/// thread waits to write the node's groups map: as the engine's does (its
/// stream log's flush reads `Node::committed`) while `drop_group` runs.
struct CallsBack {
    inner: KvMachine,
    group: GroupId,
    node: Arc<std::sync::OnceLock<Node>>,
    done: std::sync::mpsc::Sender<&'static str>,
}

impl StateMachine for CallsBack {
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
        self.inner.restore(index, data)
    }
    fn removed(&mut self) {
        let Some(node) = self.node.get().cloned() else {
            return;
        };
        if self.group != 7 {
            return;
        }
        // A writer queues for the groups map (another group dropped)...
        let writer = {
            let (node, done) = (node.clone(), self.done.clone());
            std::thread::spawn(move || {
                let _ = node.drop_group(8);
                let _ = done.send("writer");
            })
        };
        std::thread::sleep(Duration::from_millis(200));
        // ...and this replica's clean-up reads the node again.
        let _ = node.committed(self.group);
        let _ = self.done.send("removed");
        let _ = writer;
    }
}

/// Dropping a departed replica's state never holds the node's groups lock
/// while the state machine runs: the engine's clean-up reads the node
/// again (`Node::committed`), and with a writer queued in between (another
/// group dropped, a new one created) a second read on the same thread
/// waits for the writer, which waits for the first read. A node hit this
/// 10 s after a restart in the OCI kill loop (its stale replicas dropped
/// while `drop_group` ran): every thread reading the map stopped.
#[test]
fn dropping_a_replicas_state_holds_no_node_lock() {
    let node_cell: Arc<std::sync::OnceLock<Node>> = Arc::new(std::sync::OnceLock::new());
    let (tx, rx) = std::sync::mpsc::channel();
    let (nc, tx2) = (Arc::clone(&node_cell), std::sync::Mutex::new(tx));
    let mut c = Cluster {
        net: MemNetwork::new(),
        cfg: fast(),
        members: BTreeMap::new(),
        machines: Arc::new(move |g| {
            Box::new(CallsBack {
                inner: KvMachine::new(),
                group: g,
                node: Arc::clone(&nc),
                done: lock(&tx2).clone(),
            }) as Box<dyn StateMachine>
        }),
        clocks: BTreeMap::new(),
    };
    c.start(1, MemLogStore::new());
    let _ = node_cell.set(c.node(1).clone());
    c.create(7, &[1]);
    c.create(8, &[1]);
    c.put(7, 1, 1);
    assert_eq!(c.node(1).drop_group(7), Ok(true));
    let mut got = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(10);
    while got.len() < 2 {
        let Ok(w) = rx.recv_timeout(deadline.saturating_duration_since(Instant::now())) else {
            // Deadlocked: its threads can't be stopped; leave them.
            std::mem::forget(c);
            panic!("the replica drop deadlocked on the node's lock (finished: {got:?})");
        };
        got.push(w);
    }
    got.sort_unstable();
    assert_eq!(got, vec!["removed", "writer"]);
    // A new replica of the dropped group may start once the drop is done.
    until("group 7 created again", || {
        c.node(1).create_group(7, &[1]).ok().map(|_| ())
    });
    assert!(!c.node(1).is_closed());
}

/// A follower far behind catches up when a turn's appends to it come to
/// more than one frame may carry (after a large snapshot, up to
/// `max_inflight_msgs` appends of up to 16 MiB each): they go in several
/// frames, none over the transport's limit. Before, they went in one
/// frame, which the receiver refused (1.3-1.5 GB after a 3 GB move).
#[test]
fn a_far_behind_follower_catches_up_in_bounded_frames() {
    let cfg = RaftConfig {
        max_size_per_msg: 16 << 10,
        max_frame_bytes: 256 << 10,
        compact_after: 1_000_000,
        ..fast()
    };
    let c = Cluster::new(&[1, 2, 3], cfg);
    // As the TCP transport refuses frames over its limit.
    c.net.set_max_frame(1 << 20);
    c.create(1, &[1, 2, 3]);
    c.put(1, 0, 0);
    let l = c.leader(1);
    let lagging = c.members.keys().copied().find(|id| *id != l).expect("f");
    c.net.isolate(lagging, true);
    // 20 MiB of entries the follower misses.
    let slots: Vec<_> = (0..2560)
        .map(|_| {
            c.node(l)
                .propose(1, vec![0u8; 8 << 10], Durability::Strict)
                .expect("propose")
        })
        .collect();
    for s in slots {
        assert!(matches!(s.wait_timeout(WAIT), Some(Ok(_))));
    }
    c.put(1, 1, 1);
    c.net.isolate(lagging, false);
    until("the follower caught up", || {
        let a = c.node(lagging).status(1)?.applied;
        (a >= c.node(l).status(1)?.applied).then_some(())
    });
    assert_eq!(c.net.oversized(), 0, "a frame over the transport's limit");
    assert_eq!(c.get(1, 1), Some(1));
}

/// Writes to `group` every few ms until `stop`, so it stays awake (an idle
/// group quiesces and its followers stop ticking).
fn keep_awake<'a>(
    s: &'a std::thread::Scope<'a, '_>,
    c: &'a Cluster,
    group: GroupId,
    stop: &'a std::sync::atomic::AtomicBool,
) {
    s.spawn(move || {
        let mut i = 0u64;
        while !stop.load(Ordering::Relaxed) {
            let l = c.leader(group);
            if let Ok(slot) = c.node(l).propose(group, toy::put(7, i), Durability::Strict) {
                let _ = slot.wait_timeout(Duration::from_millis(200));
            }
            i += 1;
            std::thread::sleep(Duration::from_millis(5));
        }
    });
}

/// SE681: a follower whose driver is held up for three times the longest
/// election timeout (a long turn, a CPU-starved host) does not campaign
/// when it resumes. The frames that waited meanwhile (its leader's
/// heartbeats) are stepped first; it counts at most half an election
/// timeout of the wait, and none of it once its leader's heartbeat was
/// among them (SE1580). Before, it counted up to twice the
/// election timeout at once, campaigned right after hearing from its
/// leader, and its group lost its leader on that replica (its reads
/// failed, as the AI session's loaded VM showed).
#[test]
fn a_follower_held_up_past_its_election_timeout_does_not_campaign_when_it_resumes() {
    let c = Cluster::new(&[1, 2, 3], fast());
    c.create(1, &[1, 2, 3]);
    c.put(1, 1, 1);
    let l = c.leader(1);
    let f = c.members.keys().copied().find(|id| *id != l).expect("f");
    let stop = std::sync::atomic::AtomicBool::new(false);
    std::thread::scope(|s| {
        keep_awake(s, &c, 1, &stop);
        std::thread::sleep(Duration::from_millis(100));
        let term = c.node(l).status(1).expect("status").term;
        let before = c.node(f).stats();
        // 600 ms: three times the longest election timeout (200 ms).
        c.node(f).stall_next_turn(Duration::from_millis(600));
        until("the stall to end", || {
            (c.node(f).stats().late_ticks > before.late_ticks).then_some(())
        });
        // Time to campaign, had it counted the wait.
        std::thread::sleep(Duration::from_millis(300));
        let after = c.node(f).stats();
        stop.store(true, Ordering::Relaxed);
        assert_eq!(
            after.role_changes, before.role_changes,
            "the held-up follower changed role when it resumed"
        );
        let st = c.node(f).status(1).expect("status");
        assert_eq!(st.term, term, "a new term: an election ran");
        assert_eq!(st.leader, Some(l));
        assert!(
            c.node(l)
                .status(1)
                .is_some_and(|s| s.is_leader && s.term == term)
        );
        assert!(after.late_ticks >= before.late_ticks + 40, "{after:?}");
    });
}

/// SE681: a node whose driver was held up (and heard nothing meanwhile)
/// doesn't take its peers for dead the moment it resumes: a peer is down
/// only once the node's own driver has also counted the timeout's ticks
/// since the peer's last frame. Before, it resumed, found every peer
/// silent past the 150 ms timeout and reported that it heard no majority,
/// so its reads failed at once with 39110 until the next frames came.
#[test]
fn a_held_up_driver_does_not_take_its_peers_for_dead_when_it_resumes() {
    let c = Cluster::new(&[1, 2, 3], fast());
    c.create(1, &[1, 2, 3]);
    c.put(1, 1, 1);
    let l = c.leader(1);
    let f = c.members.keys().copied().find(|id| *id != l).expect("f");
    assert!(c.node(f).hears_majority(1));
    let before = c.node(f).stats().late_ticks;
    // Held up 600 ms, and nothing reaches it until 50 ms after it resumes.
    c.net.isolate(f, true);
    c.node(f).stall_next_turn(Duration::from_millis(600));
    let t = Instant::now();
    let mut unheard = 0u32;
    let mut lifted = false;
    while t.elapsed() < Duration::from_millis(1000) {
        if !lifted && c.node(f).stats().late_ticks > before {
            std::thread::sleep(Duration::from_millis(50));
            c.net.isolate(f, false);
            lifted = true;
        }
        if !c.node(f).hears_majority(1) {
            unheard += 1;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    assert!(lifted, "the stall never ended");
    assert_eq!(unheard, 0, "the resumed node took its peers for dead");
}

/// The toy machine whose every apply spawns a task that holds its thread
/// (`tokio::spawn`, as the gateway's catalog cache does when replication
/// applies a catalog write: its reload blocked on a read barrier).
struct Spawns {
    inner: KvMachine,
}

impl StateMachine for Spawns {
    fn apply(&mut self, entries: &[Entry]) -> Result<(), RaftError> {
        if let Ok(h) = tokio::runtime::Handle::try_current() {
            h.spawn(async { std::thread::sleep(Duration::from_millis(300)) });
        }
        self.inner.apply(entries)
    }
    fn query(&self, q: &[u8]) -> Vec<u8> {
        self.inner.query(q)
    }
    fn snapshot(&self) -> Result<Vec<u8>, RaftError> {
        self.inner.snapshot()
    }
    fn restore(&mut self, index: u64, data: &[u8]) -> Result<(), RaftError> {
        self.inner.restore(index, data)
    }
}

/// SE681: a task a state machine spawns while the driver applies runs on
/// the runtime the node was started from, not on the driver's thread.
/// Before, it ran on the driver's own current-thread runtime after the
/// turn and held the driver for as long as it blocked (the gateway: 5 s
/// stalls, missed heartbeats, lost leaderships).
#[test]
fn a_task_spawned_from_an_apply_does_not_hold_the_driver() {
    let host = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("runtime");
    let entered = host.enter();
    let mut c = Cluster {
        net: MemNetwork::new(),
        cfg: threaded(),
        members: BTreeMap::new(),
        machines: Arc::new(|_| {
            Box::new(Spawns {
                inner: KvMachine::new(),
            }) as Box<dyn StateMachine>
        }),
        clocks: BTreeMap::new(),
    };
    for id in [1, 2, 3] {
        c.start(id, MemLogStore::new());
    }
    drop(entered);
    c.create(1, &[1, 2, 3]);
    c.put(1, 0, 0);
    let late = |c: &Cluster| -> u64 { c.members.values().map(|m| m.node.stats().late_ticks).sum() };
    let before = late(&c);
    for i in 0..30 {
        c.put(1, i % 3, i);
    }
    let after = late(&c);
    assert!(
        after - before < 20,
        "the drivers lost {} ticks to tasks spawned from applies",
        after - before
    );
}

/// A node restarted while its groups are quiesced learns each group's
/// leader at once, not at the group's next write (SE932). Before, a restart
/// shorter than the peer timeout left the leaders quiesced (they never saw
/// the node go), and the restarted replica reported no leader until the
/// group's next append. Both a node that leads none of the groups and one
/// that leads the most (its groups need a new election, or its old
/// followers to take it back), after a quick restart and after one longer
/// than the peer timeout.
#[test]
fn a_restarted_node_learns_quiesced_leaders_at_once() {
    for (most, pause) in [
        (false, Duration::ZERO),
        (false, Duration::from_millis(400)),
        (true, Duration::ZERO),
        (true, Duration::from_millis(400)),
    ] {
        let mut c = Cluster::new(&[1, 2, 3], fast());
        let groups: Vec<GroupId> = (1..=12).collect();
        for g in &groups {
            c.create(*g, &[1, 2, 3]);
            c.put(*g, 1, *g);
        }
        until("every group to quiesce", || {
            c.members
                .values()
                .all(|m| m.node.stats().active == 0)
                .then_some(())
        });
        let leaders: Vec<NodeId> = groups.iter().map(|g| c.leader(*g)).collect();
        let led = |id: &NodeId| leaders.iter().filter(|l| *l == id).count();
        let restarted = if most {
            [1u64, 2, 3].into_iter().max_by_key(led)
        } else {
            [1u64, 2, 3].into_iter().min_by_key(led)
        }
        .expect("a node");
        let store = c.stop(restarted);
        std::thread::sleep(pause);
        c.start(restarted, store);
        let t = Instant::now();
        let known = |c: &Cluster| {
            groups
                .iter()
                .filter(|g| {
                    c.node(restarted)
                        .status(**g)
                        .is_some_and(|s| s.leader.is_some())
                })
                .count()
        };
        // A follower within two election timeouts (20 ticks of 10 ms) and
        // slack; a former leader's groups may first need an election.
        let limit = Duration::from_millis(if most { 1500 } else { 600 });
        while known(&c) < groups.len() && t.elapsed() < limit {
            std::thread::sleep(Duration::from_millis(5));
        }
        let took = t.elapsed();
        eprintln!(
            "restarted node {restarted} (leads {} of {}), pause {pause:?}: {} of {} leaders known after {took:?}",
            led(&restarted),
            groups.len(),
            known(&c),
            groups.len()
        );
        assert_eq!(
            known(&c),
            groups.len(),
            "node {restarted}, pause {pause:?}: after {took:?}"
        );
        if !most {
            // No write was needed, and no group the restarted node didn't
            // lead changed its leader.
            for (g, l) in groups.iter().zip(&leaders) {
                if *l != restarted {
                    assert_eq!(c.leader(*g), *l, "group {g}");
                }
            }
        }
    }
}

fn raft_msg(t: MessageType, from: u64, to: u64, term: u64) -> Message {
    let mut m = Message::default();
    m.set_msg_type(t);
    m.from = from;
    m.to = to;
    m.term = term;
    m
}

#[test]
fn a_held_up_replicas_waiting_heartbeats_count_once() {
    // A replica held up for a while finds a heartbeat per interval: only
    // the newest per (sender, group, kind, term) is stepped; appends,
    // other groups and other terms stay.
    let mut frames: Vec<Frame> = (0..5u64)
        .map(|i| {
            let mut hb = raft_msg(MessageType::MsgHeartbeat, 2, 1, 7);
            hb.commit = 10 + i;
            Frame {
                from: 2,
                to: 1,
                seq: i + 1,
                items: vec![
                    Item::Raft(9, 0, hb),
                    Item::Raft(8, 0, raft_msg(MessageType::MsgHeartbeat, 2, 1, 7)),
                ],
                ..Frame::default()
            }
        })
        .collect();
    frames[1]
        .items
        .push(Item::Raft(9, 0, raft_msg(MessageType::MsgAppend, 2, 1, 7)));
    frames[2].items.push(Item::Raft(
        9,
        0,
        raft_msg(MessageType::MsgHeartbeat, 2, 1, 6),
    ));
    let dropped = coalesce_heartbeats(&mut frames);
    // Groups 9 and 8: 4 superseded heartbeats each at term 7.
    assert_eq!(dropped, 8);
    let left: Vec<(u64, u64, MessageType, u64, u64)> = frames
        .iter()
        .flat_map(|f| {
            f.items.iter().filter_map(move |it| match it {
                Item::Raft(g, _, m) => Some((f.seq, *g, m.get_msg_type(), m.term, m.commit)),
                _ => None,
            })
        })
        .collect();
    assert_eq!(
        left,
        vec![
            (2, 9, MessageType::MsgAppend, 7, 0),
            (3, 9, MessageType::MsgHeartbeat, 6, 0),
            (5, 9, MessageType::MsgHeartbeat, 7, 14),
            (5, 8, MessageType::MsgHeartbeat, 7, 0),
        ]
    );
    // Every frame is still there (its sequence number is acknowledged).
    assert_eq!(frames.len(), 5);
}

#[test]
fn a_probing_leaders_repeated_appends_go_once() {
    let append = |index: u64, last: u64, commit: u64| {
        let mut m = raft_msg(MessageType::MsgAppend, 1, 2, 3);
        m.index = index;
        m.log_term = 3;
        m.commit = commit;
        let mut e = Entry::default();
        e.index = last;
        e.term = 3;
        m.entries = vec![e].into();
        Item::Raft(5, 0, m)
    };
    let items = vec![
        append(10, 11, 20),
        Item::Raft(5, 0, raft_msg(MessageType::MsgHeartbeat, 1, 2, 3)),
        append(10, 11, 21),
        append(11, 12, 21),
        append(10, 11, 22),
    ];
    let (left, dropped) = drop_repeated_appends(items);
    assert_eq!(dropped, 2);
    let kinds: Vec<(MessageType, u64, u64)> = left
        .iter()
        .filter_map(|it| match it {
            Item::Raft(_, _, m) => Some((m.get_msg_type(), m.index, m.commit)),
            _ => None,
        })
        .collect();
    assert_eq!(
        kinds,
        vec![
            (MessageType::MsgAppend, 10, 22),
            (MessageType::MsgHeartbeat, 0, 0),
            (MessageType::MsgAppend, 11, 21),
        ]
    );
}

/// A machine whose every apply call takes 40 ms (a store that is slow to
/// write under a bulk load).
struct SlowApply {
    inner: KvMachine,
}

impl StateMachine for SlowApply {
    fn apply(&mut self, _entries: &[Entry]) -> Result<(), RaftError> {
        std::thread::sleep(Duration::from_millis(40));
        Ok(())
    }
    fn query(&self, q: &[u8]) -> Vec<u8> {
        self.inner.query(q)
    }
    fn snapshot(&self) -> Result<Vec<u8>, RaftError> {
        self.inner.snapshot()
    }
    fn restore(&mut self, index: u64, data: &[u8]) -> Result<(), RaftError> {
        self.inner.restore(index, data)
    }
}

/// A turn applies for at most `APPLY_BUDGET`, in calls of at most
/// `APPLY_CHUNK` bytes: a burst of large commits on slow stores is applied
/// over several turns, the driver answering its peers in between, and
/// leadership stays where it was.
#[test]
fn a_slow_apply_is_spread_over_turns() {
    let mut c = Cluster {
        net: MemNetwork::new(),
        // Elections and heartbeats at production speed; the driver applies
        // (SE1090's apply threads off).
        cfg: RaftConfig {
            apply_off_driver: false,
            ..RaftConfig::default()
        },
        members: BTreeMap::new(),
        machines: Arc::new(|_| {
            Box::new(SlowApply {
                inner: KvMachine::new(),
            }) as Box<dyn StateMachine>
        }),
        clocks: BTreeMap::new(),
    };
    for id in [1, 2, 3] {
        c.start(id, MemLogStore::new());
    }
    c.create(4, &[1, 2, 3]);
    let l = c.leader(4);
    let n = c.node(l).clone();
    // 40 entries of 1 MiB: 40 apply calls (1.6 s) per node, far more than a
    // turn's budget.
    let slots: Vec<_> = (0..40u8)
        .map(|i| n.propose(4, vec![i; 1 << 20], Durability::Strict).unwrap())
        .collect();
    for s in slots {
        assert!(
            s.wait_timeout(Duration::from_secs(30))
                .is_some_and(|r| r.is_ok())
        );
    }
    let deferred: u64 = [1, 2, 3]
        .iter()
        .map(|id| c.node(*id).stats().applies_deferred)
        .sum();
    assert!(deferred > 0, "some turn ran out of apply time");
    assert_eq!(c.leader(4), l, "leadership stayed put");
}

/// A machine that stalls for 3 s on an entry starting with [`STALL`] (one
/// store write held up by the disk), and is the toy machine otherwise.
struct Stalls {
    inner: KvMachine,
    slow: Duration,
}

const STALL: u8 = 0xEE;

impl StateMachine for Stalls {
    fn apply(&mut self, entries: &[Entry]) -> Result<(), RaftError> {
        if entries.iter().any(|e| e.data.first() == Some(&STALL)) {
            std::thread::sleep(Duration::from_secs(3));
        }
        if !self.slow.is_zero() {
            std::thread::sleep(self.slow);
        }
        self.inner.apply(entries)
    }
    fn query(&self, q: &[u8]) -> Vec<u8> {
        self.inner.query(q)
    }
    fn snapshot(&self) -> Result<Vec<u8>, RaftError> {
        self.inner.snapshot()
    }
    fn restore(&mut self, index: u64, data: &[u8]) -> Result<(), RaftError> {
        self.inner.restore(index, data)
    }
}

fn stalling(cfg: RaftConfig, ids: &[NodeId], slow: Duration) -> Cluster {
    let mut c = Cluster {
        net: MemNetwork::new(),
        cfg,
        members: BTreeMap::new(),
        machines: Arc::new(move |_| {
            Box::new(Stalls {
                inner: KvMachine::new(),
                slow,
            }) as Box<dyn StateMachine>
        }),
        clocks: BTreeMap::new(),
    };
    for id in ids {
        c.start(*id, MemLogStore::new());
    }
    c
}

/// SE1090: one apply that takes 3 s (longer than an election timeout) runs
/// on the group's apply thread. The driver's turns stay short, the leader
/// keeps its group, another group's writes go on, and a proposal to the
/// stalled group is taken at once (answered once the stall is applied).
/// Before, the driver applied it: every group of the node waited 3 s and
/// the leadership was lost.
#[test]
fn a_slow_apply_holds_up_neither_the_driver_nor_proposals() {
    let c = stalling(RaftConfig::default(), &[1, 2, 3], Duration::ZERO);
    // A group on another apply thread (a group's thread is fixed by its id:
    // groups that share one wait for each other's applies).
    let threads = RaftConfig::default().apply_threads as u64;
    let other = (5u64..1000)
        .find(|g| splitmix(*g) % threads != splitmix(4) % threads)
        .unwrap();
    c.create(4, &[1, 2, 3]);
    c.create(other, &[1, 2, 3]);
    c.put(4, 1, 1);
    c.put(other, 1, 1);
    let l4 = c.leader(4);
    let l5 = c.leader(other);
    let n = c.node(l4).clone();
    let roles: u64 = [1, 2, 3]
        .iter()
        .map(|id| c.node(*id).stats().role_changes)
        .sum();
    let stall = n.propose(4, vec![STALL], Durability::Strict).unwrap();
    // The stall is being applied on every replica now.
    std::thread::sleep(Duration::from_millis(300));
    let began = Instant::now();
    let after = n.propose(4, toy::put(2, 2), Durability::Strict).unwrap();
    assert!(
        began.elapsed() < Duration::from_millis(200),
        "a proposal waited {:?} for the group",
        began.elapsed()
    );
    // The other group's writes go on meanwhile.
    let began = Instant::now();
    for i in 0..10 {
        let s = c
            .node(l5)
            .propose(other, toy::put(i, i), Durability::Strict)
            .unwrap();
        assert!(matches!(s.wait_timeout(WAIT), Some(Ok(_))));
    }
    assert!(
        began.elapsed() < Duration::from_secs(2),
        "the other group's writes took {:?}",
        began.elapsed()
    );
    assert!(matches!(stall.wait_timeout(WAIT), Some(Ok(_))));
    assert!(matches!(after.wait_timeout(WAIT), Some(Ok(_))));
    assert_eq!(c.leader(4), l4, "the stalled group's leader stayed");
    let roles_after: u64 = [1, 2, 3]
        .iter()
        .map(|id| c.node(*id).stats().role_changes)
        .sum();
    assert_eq!(roles, roles_after, "no replica changed its role");
    for id in [1, 2, 3] {
        let turn = c.node(id).stats().max_turn_micros;
        assert!(turn < 1_000_000, "node {id}: a driver turn took {turn} us");
    }
    assert_eq!(c.get(4, 2), Some(2));
    c.converged(4);
}

/// SE2569 (the live test's hook for a stale copy): a replica whose apply is
/// held goes on storing and acknowledging the group's entries, so writes
/// commit, while its applied index stands still; let go, it applies them
/// all and converges. A release with no hold left does nothing.
#[test]
fn a_held_apply_stands_still_while_the_group_commits() {
    let c = stalling(RaftConfig::default(), &[1, 2, 3], Duration::ZERO);
    c.create(4, &[1, 2, 3]);
    c.put(4, 1, 1);
    let leader = c.leader(4);
    let held = [1, 2, 3].into_iter().find(|id| *id != leader).unwrap();
    let n = c.node(held).clone();
    until("the replica applied the first write", || {
        n.status(4)
            .filter(|s| s.applied >= s.committed && s.committed > 0)
            .map(|_| ())
    });
    assert!(!n.hold_apply(99, true), "no such group here");
    assert!(n.hold_apply(4, true));
    let before = n.status(4).unwrap().applied;
    for i in 2..12 {
        c.put(4, i, i);
    }
    std::thread::sleep(Duration::from_millis(300));
    let st = n.status(4).unwrap();
    assert_eq!(st.applied, before, "a held replica applied: {st:?}");
    assert!(
        st.committed > before,
        "its group went on committing: {st:?}"
    );
    assert!(n.hold_apply(4, false));
    assert!(!n.hold_apply(4, false), "no hold left to let go of");
    until("the replica applied what was held", || {
        n.status(4)
            .filter(|s| s.applied >= st.committed)
            .map(|_| ())
    });
    assert_eq!(c.converged(4).data()[&11].last(), Some(&11));
}

/// SE1092: an apply thread far behind (more than `apply_queue_bytes` handed
/// to it) holds back its group's persisted mark: raft-rs hands out no newer
/// committed entries until it catches up, and every write still commits and
/// applies, with the leadership where it was.
#[test]
fn a_far_behind_apply_thread_holds_back_new_commits() {
    let cfg = RaftConfig {
        apply_queue_bytes: 2 << 20,
        ..RaftConfig::default()
    };
    let c = stalling(cfg, &[1, 2, 3], Duration::from_millis(40));
    c.create(4, &[1, 2, 3]);
    let l = c.leader(4);
    let n = c.node(l).clone();
    let slots: Vec<_> = (0..30u8)
        .map(|i| n.propose(4, vec![i; 1 << 20], Durability::Strict).unwrap())
        .collect();
    for s in slots {
        assert!(matches!(
            s.wait_timeout(Duration::from_secs(30)),
            Some(Ok(_))
        ));
    }
    let holds: u64 = [1, 2, 3]
        .iter()
        .map(|id| c.node(*id).stats().persist_holds)
        .sum();
    assert!(holds > 0, "some replica held back its persisted mark");
    assert_eq!(c.leader(4), l, "leadership stayed put");
    c.put(4, 7, 7);
    assert_eq!(c.get(4, 7), Some(7));
    c.converged(4);
}

/// SE1091: a membership change committed while the apply threads are behind
/// applies only after every entry before it (raft-rs's `apply_conf_change`
/// sees the group applied up to it); the learner it adds catches up, and
/// every replica ends with the same state.
#[test]
fn a_membership_change_waits_for_the_apply_thread() {
    let c = stalling(fast(), &[1, 2, 3, 4], Duration::from_millis(100));
    c.create(7, &[1, 2, 3]);
    c.put(7, 0, 0);
    let l = c.leader(7);
    let n = c.node(l).clone();
    let slots: Vec<_> = (1..=20u64)
        .map(|i| n.propose(7, toy::put(i, i), Durability::Strict).unwrap())
        .collect();
    let mut cc = ConfChangeV2::default();
    let mut s = ConfChangeSingle::default();
    s.set_change_type(ConfChangeType::AddLearnerNode);
    s.node_id = 4;
    cc.mut_changes().push(s);
    let change = until("a membership change accepted", || {
        n.change_membership(7, cc.clone()).ok()
    });
    assert!(matches!(change.wait_timeout(WAIT), Some(Ok(_))));
    for s in slots {
        assert!(matches!(s.wait_timeout(WAIT), Some(Ok(_))));
    }
    let waits: u64 = [1, 2, 3]
        .iter()
        .map(|id| c.node(*id).stats().apply_barrier_waits)
        .sum();
    assert!(waits > 0, "the change waited for an apply thread");
    until("the learner to catch up", || {
        c.node(4)
            .query_local(7, &toy::history(20))
            .filter(|(_, v)| toy::values(v) == vec![20])
    });
    c.put(7, 100, 100);
    c.converged(7);
}

/// SE1155. Node 1 leaves group 7 and is added back as a learner; the
/// leader's heartbeat creates the new, empty replica. A candidate that
/// lacks the removal (a replica cut off before it, still listing node 1 as
/// a voter) asks for its vote: the new replica must not grant it, as its
/// earlier incarnation, whose acknowledgements counted toward the removal's
/// commit, wouldn't have. Before, it granted any vote (the simulator's
/// split brains, `raft_gates` seeds 7,304,905 and 7,309,864). Once caught up
/// past the removal it takes vote requests again.
#[test]
fn a_replica_added_back_gives_no_vote_until_its_log_is_past_its_removal() {
    let c = Cluster::new(&[1, 2, 3], fast());
    c.create(7, &[1, 2, 3]);
    for i in 0..10 {
        c.put(7, i, i);
    }
    let change = |changes: &[(ConfChangeType, NodeId)]| {
        until("a membership change", || {
            let l = c.leader(7);
            let mut cc = ConfChangeV2::default();
            for (t, id) in changes {
                let mut s = ConfChangeSingle::default();
                s.set_change_type(*t);
                s.node_id = *id;
                cc.mut_changes().push(s);
            }
            let slot = c.node(l).change_membership(7, cc).ok()?;
            slot.wait_timeout(WAIT).and_then(Result::ok)
        })
    };
    change(&[(ConfChangeType::RemoveNode, 1)]);
    until("node 1 to drop the group", || {
        c.node(1).status(7).is_none().then_some(())
    });
    c.net.isolate(1, true);
    change(&[(ConfChangeType::AddLearnerNode, 1)]);
    let leader = c.leader(7);
    let st = c.node(leader).status(7).expect("status");
    let send = |c: &Cluster, from: NodeId, seq: u64, applied: u64, msg: Message| {
        let frame = Frame {
            from,
            to: 1,
            seq,
            items: vec![Item::Raft(7, applied, msg)],
            ..Frame::default()
        };
        c.node(1).deliver(frame.encode());
    };
    send(
        &c,
        leader,
        1,
        st.applied,
        raft_msg(MessageType::MsgHeartbeat, leader, 1, st.term),
    );
    until("the new replica", || c.node(1).status(7));
    let candidate = if leader == 2 { 3 } else { 2 };
    let vote = |term: u64| {
        let mut m = raft_msg(MessageType::MsgRequestVote, candidate, 1, term);
        m.index = 3;
        m.log_term = 1;
        m
    };
    // Past an election timeout since the leader's heartbeat (raft-rs takes
    // no vote request before that), asked again and again.
    std::thread::sleep(Duration::from_millis(400));
    for seq in 1..=15 {
        let mut m = vote(st.term + 5);
        if seq % 2 == 1 {
            m.set_msg_type(MessageType::MsgRequestPreVote);
        }
        send(&c, candidate, seq, 0, m);
        std::thread::sleep(Duration::from_millis(20));
    }
    let now = c.node(1).status(7).expect("replica");
    assert_eq!(
        now.term, st.term,
        "the new replica took a vote request from a candidate without its removal: {now:?}"
    );

    // Caught up past the removal (the leader's snapshot), it hears votes
    // again: raft-rs moves to a higher term it is asked in.
    c.net.isolate(1, false);
    c.put(7, 100, 100);
    until("node 1 to catch up as a learner", || {
        let now = c.node(1).status(7)?;
        let (_, values) = c.node(1).query_local(7, &toy::history(100))?;
        (now.learners == vec![1] && toy::values(&values) == vec![100]).then_some(())
    });
    c.net.isolate(1, true);
    // (raft-rs ignores votes for an election timeout after its leader's
    // last message: asked again until then.)
    let term = c.node(1).status(7).expect("replica").term;
    until("node 1 to hear the vote request", || {
        let mut m = vote(term + 5);
        m.index = u64::MAX / 2;
        m.log_term = term + 5;
        send(&c, candidate, 3, 0, m);
        (c.node(1).status(7)?.term == term + 5).then_some(())
    });
}

/// A toy machine whose apply calls each take `slow` milliseconds, as set
/// now (0: at once).
struct Throttled {
    inner: KvMachine,
    slow: Arc<std::sync::atomic::AtomicU64>,
}

impl StateMachine for Throttled {
    fn apply(&mut self, entries: &[Entry]) -> Result<(), RaftError> {
        let ms = self.slow.load(std::sync::atomic::Ordering::Relaxed);
        if ms > 0 {
            std::thread::sleep(Duration::from_millis(ms));
        }
        self.inner.apply(entries)
    }
    fn query(&self, q: &[u8]) -> Vec<u8> {
        self.inner.query(q)
    }
    fn snapshot(&self) -> Result<Vec<u8>, RaftError> {
        self.inner.snapshot()
    }
    fn restore(&mut self, index: u64, data: &[u8]) -> Result<(), RaftError> {
        self.inner.restore(index, data)
    }
}

/// A [`MemLogStore`] that reads entries back by range (as raft-engine
/// does), each read taking `delay` (raft-engine reads on a thread of its
/// own and decompresses the blocks it touches), and records how many
/// entries each read of a group's log returned.
struct ReadBack {
    inner: Arc<MemLogStore>,
    delay: Duration,
    reads: std::sync::Mutex<Vec<usize>>,
}

impl LogStore for ReadBack {
    fn write(&self, batch: &crate::logstore::WriteBatch, sync: bool) -> Result<(), RaftError> {
        self.inner.write(batch, sync)
    }
    fn sync_pipeline(&self) -> usize {
        self.inner.sync_pipeline()
    }
    fn write_unsynced(
        &self,
        batches: &[&crate::logstore::WriteBatch],
        sync: bool,
    ) -> Result<(), (usize, RaftError)> {
        self.inner.write_unsynced(batches, sync)
    }
    fn sync_written(&self) -> Result<(), RaftError> {
        self.inner.sync_written()
    }
    fn recover(&self) -> Result<Vec<crate::logstore::RecoveredGroup>, RaftError> {
        self.inner.recover()
    }
    fn sync_delay(&self) -> Duration {
        self.inner.sync_delay()
    }
    fn reads_ranges(&self) -> bool {
        true
    }
    fn entries(&self, group: GroupId, from: u64, to: u64) -> Result<Vec<Entry>, RaftError> {
        std::thread::sleep(self.delay);
        let got = self.inner.entries(group, from, to)?;
        self.reads
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(got.len());
        Ok(got)
    }
}

/// What [`replay_a_restarted_replica`] saw: the apply queue's peak, how many
/// entries each read of the log returned, and whether the replica held back.
struct Replay {
    peak: u64,
    reads: Vec<usize>,
    holds: u64,
}

/// SE1114, SE1238: a replica restarted with its whole log persisted and
/// committed but not applied (its machine starts empty) replays it on a
/// slow apply thread (15 ms an entry), reading the log back from its store
/// (`read` a read). Holding back the persisted mark (SE1092) stops nothing
/// here: nothing is left to persist. Once the apply thread has more than
/// `apply_queue_bytes` queued, each ready carries one committed entry
/// (SE1114), and the driver takes such a ready only for a frame, a tick or
/// the apply thread getting back under the bound (SE2505). Every entry
/// still applies, in order, and the replica ends as the others.
fn replay_a_restarted_replica(read: Duration) -> Replay {
    const ENTRIES: u8 = 40;
    let slow = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let cfg = RaftConfig {
        apply_queue_bytes: 2 << 20,
        max_apply_bytes: 4 << 20,
        memory_tail_bytes: 1 << 20,
        ..RaftConfig::default()
    };
    let machines = Arc::clone(&slow);
    let mut c = Cluster {
        net: MemNetwork::new(),
        cfg: cfg.clone(),
        members: BTreeMap::new(),
        machines: Arc::new(move |_| {
            Box::new(Throttled {
                inner: KvMachine::new(),
                slow: Arc::clone(&machines),
            }) as Box<dyn StateMachine>
        }),
        clocks: BTreeMap::new(),
    };
    for id in [1, 2, 3] {
        c.start(id, MemLogStore::new());
    }
    c.create(4, &[1, 2, 3]);
    let lead = c.leader(4);
    let leader = c.node(lead).clone();
    // 40 entries of 1 MiB, applied at once everywhere.
    let slots: Vec<_> = (0..ENTRIES)
        .map(|i| {
            leader
                .propose(4, vec![i; 1 << 20], Durability::Strict)
                .unwrap()
        })
        .collect();
    for slot in slots {
        assert!(matches!(
            slot.wait_timeout(Duration::from_secs(30)),
            Some(Ok(_))
        ));
    }
    c.put(4, 1, 1);
    c.converged(4);
    let committed = c.node(lead).status(4).expect("leader").committed;
    let follower = [1, 2, 3].into_iter().find(|id| *id != lead).unwrap();
    until("the follower to hold the whole commit", || {
        let st = c.node(follower).status(4)?;
        (st.committed >= committed && st.applied >= committed).then_some(())
    });
    // Restarted, the follower's log is persisted to its end and every entry
    // in it is committed: it applies them again, 15 ms a call (one 1 MiB
    // entry a call), reading all but its last 1 MiB back from its store.
    let store = c.stop(follower);
    slow.store(15, std::sync::atomic::Ordering::Relaxed);
    let log = Arc::new(ReadBack {
        inner: Arc::clone(&store),
        delay: read,
        reads: std::sync::Mutex::new(Vec::new()),
    });
    c.start_on(follower, store, Arc::clone(&log) as Arc<dyn LogStore>);
    let replica = c.node(follower).clone();
    let mut peak = 0u64;
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        peak = peak.max(
            replica
                .inner
                .queued
                .load(std::sync::atomic::Ordering::Acquire),
        );
        if replica.status(4).is_some_and(|st| st.applied >= committed) {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the restarted replica didn't apply its log: {:?}",
            replica.status(4)
        );
        std::thread::sleep(Duration::from_millis(2));
    }
    let reads = log
        .reads
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone();
    let ones = reads.iter().filter(|n| **n == 1).count();
    println!(
        "restarted replica ({read:?} reads): apply queue peak {peak} bytes; {} reads of the log, {ones} of one entry: {reads:?}",
        reads.len()
    );
    let holds = replica.stats().persist_holds;
    slow.store(0, std::sync::atomic::Ordering::Relaxed);
    c.put(4, 2, 2);
    assert_eq!(c.get(4, 2), Some(2));
    c.converged(4);
    Replay { peak, reads, holds }
}

/// SE1114 with reads that cost more than an apply (20 ms a read, as
/// raft-engine reads on a thread of its own and decompresses the blocks it
/// touches): most reads return one entry instead of a 4 MiB ready's
/// (`max_apply_bytes`), and the apply queue holds far less of the log.
/// Without SE1114 every read but the last takes 4 entries. Before SE2505
/// the driver took a held group's one-entry readies back to back, so the
/// apply thread, which publishes under the group's lock, waited out each
/// read: the queue never fell back under the bound, and on a loaded
/// machine every apply that lost the lock to the next read added 1 MiB to
/// it (SE2417: 24-31 MiB in 1 run of 150 to 12 of 50).
#[test]
fn a_restarted_replica_hands_its_apply_threads_a_bounded_stretch() {
    let r = replay_a_restarted_replica(Duration::from_millis(20));
    let ones = r.reads.iter().filter(|n| **n == 1).count();
    assert!(r.peak > 0, "the replica applied its log again");
    assert!(
        r.reads.iter().sum::<usize>() >= 30,
        "the replica read most of its log back: {:?}",
        r.reads
    );
    assert!(
        ones * 2 > r.reads.len(),
        "most readies carried one entry: {:?}",
        r.reads
    );
    // The bound (2 MiB), a first 4 MiB ready, and an entry for each frame
    // or tick while the apply thread runs.
    assert!(
        r.peak <= 10 << 20,
        "the apply queue held {} bytes: most of the log",
        r.peak
    );
    assert!(r.holds > 0, "the replica held back");
}

/// SE2505 (SE1238): with reads that cost nothing, a held group's readies
/// still carry one entry each and come only with a frame, a tick or the
/// apply thread getting back under the bound, so the apply queue stays
/// near its bound. Before, the driver took them back to back and the whole
/// log (40 MiB) reached the queue (SE1236).
#[test]
fn a_restarted_replica_with_free_reads_keeps_its_apply_queue_near_the_bound() {
    let r = replay_a_restarted_replica(Duration::ZERO);
    assert!(r.peak > 0, "the replica applied its log again");
    assert!(
        r.peak <= 10 << 20,
        "the apply queue held {} bytes: most of the log",
        r.peak
    );
    assert!(r.holds > 0, "the replica held back");
}

/// A transport that keeps the frames it is given, for tests that drive a
/// node's turns by hand.
#[derive(Default)]
struct Capture(std::sync::Mutex<Vec<(NodeId, Vec<u8>)>>);

impl Transport for Capture {
    fn send(&self, to: NodeId, frame: Vec<u8>) {
        lock(&self.0).push((to, frame));
    }
}

impl Capture {
    /// The acknowledgements of the frames sent to `to` since the last call.
    fn acks_to(&self, to: NodeId) -> Vec<u64> {
        std::mem::take(&mut *lock(&self.0))
            .into_iter()
            .filter(|(t, _)| *t == to)
            .filter_map(|(_, b)| Frame::decode(&b))
            .flat_map(|f| f.acks)
            .collect()
    }
}

/// Node 3, not running: a follower of `groups` (voters 1, 2, 3) whose
/// turns the test runs itself, with the ticks it chooses.
fn hand_driven_follower(groups: &[GroupId]) -> (Node, Arc<Capture>, tokio::runtime::Runtime) {
    let cap = Arc::new(Capture::default());
    let n = Node::open(NodeOptions {
        id: 3,
        config: fast(),
        store: MemLogStore::new() as Arc<dyn LogStore>,
        transport: Arc::clone(&cap) as Arc<dyn Transport>,
        clock: Arc::new(SystemClock),
        machines: Arc::new(KvMachine::factory()),
        observer: None,
        seed: 3,
    })
    .expect("open");
    for g in groups {
        n.create_group(*g, &[1, 2, 3]).expect("create");
    }
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("runtime");
    rt.block_on(n.turn(Instant::now(), 0, false)).expect("turn");
    (n, cap, rt)
}

/// Frame `seq` from node 1 (leader of the term after the first) to node 3: a heartbeat for
/// each of `groups`.
fn heartbeats(seq: u64, groups: &[GroupId]) -> Vec<u8> {
    Frame {
        from: 1,
        to: 3,
        seq,
        items: groups
            .iter()
            .map(|g| {
                Item::Raft(
                    *g,
                    0,
                    raft_msg(MessageType::MsgHeartbeat, 1, 3, INIT_TERM + 1),
                )
            })
            .collect(),
        ..Frame::default()
    }
    .encode()
}

/// SE1580 (sim seed `raft_gates` 8,450,005,919): a follower whose driver was
/// held up steps the frames that waited first, then counts the turn's
/// ticks. Those ticks passed before it heard from its leader, so none of
/// them count once a frame restarted its election timer. Before, a
/// follower held up 3 ticks by a slow disk heard its leader's heartbeat,
/// acknowledged it (the leader's lease started at that heartbeat's send)
/// and counted the 3 ticks at once: it campaigned 7 ticks later and won
/// while the old leader's lease still held for 113 ms, and the old leader
/// answered a read without a write the new one had committed.
#[test]
fn a_held_up_follower_counts_none_of_the_wait_after_hearing_from_its_leader() {
    let (n, _cap, rt) = hand_driven_follower(&[1]);
    let timer = |n: &Node| {
        let c = n.cell(1).expect("group");
        let g = lock(&c.g);
        (
            g.raw.raft.leader_id,
            g.raw.raft.term,
            g.raw.raft.election_elapsed,
        )
    };
    n.deliver(heartbeats(1, &[1]));
    // Held up 3 ticks: the heartbeat that waited is stepped, then the ticks.
    rt.block_on(n.turn(Instant::now(), 3, false)).expect("turn");
    assert_eq!(
        timer(&n),
        (1, INIT_TERM + 1, 0),
        "the wait counted after the heartbeat"
    );
    // Ticks after it count as before.
    rt.block_on(n.turn(Instant::now(), 2, false)).expect("turn");
    assert_eq!(timer(&n), (1, INIT_TERM + 1, 2));
    // A turn with ticks and no frame for the group counts them all.
    n.deliver(heartbeats(2, &[]));
    rt.block_on(n.turn(Instant::now(), 3, false)).expect("turn");
    assert_eq!(timer(&n), (1, INIT_TERM + 1, 5));
}

/// SE1581: a frame is acknowledged only when this replica stepped every
/// leader message it carried. A message dropped (here: its group restores
/// a snapshot) restarted no election timer, so the leader must not start a
/// lease at that frame's send time from this replica's support.
#[test]
fn a_frame_with_a_leader_message_not_stepped_is_not_acknowledged() {
    let (n, cap, rt) = hand_driven_follower(&[1, 2]);
    n.deliver(heartbeats(1, &[1, 2]));
    rt.block_on(n.turn(Instant::now(), 0, true)).expect("turn");
    assert_eq!(cap.acks_to(1), vec![1], "stepped frames are acknowledged");
    // Group 1 restores a snapshot: its heartbeat is dropped; group 2's
    // response goes out, without the frame's acknowledgement.
    lock(&n.cell(1).expect("group").g).restoring = Some((7, 7));
    n.deliver(heartbeats(2, &[1, 2]));
    rt.block_on(n.turn(Instant::now(), 0, true)).expect("turn");
    let acks = cap.acks_to(1);
    assert!(
        !acks.contains(&2),
        "a frame with a dropped heartbeat acknowledged: {acks:?}"
    );
    // Restored: acknowledged again.
    lock(&n.cell(1).expect("group").g).restoring = None;
    n.deliver(heartbeats(3, &[1, 2]));
    rt.block_on(n.turn(Instant::now(), 0, true)).expect("turn");
    assert_eq!(cap.acks_to(1), vec![3]);
}

/// A write fence on `SystemClock` time, enforced, with a permit of `valid`.
fn dc_fence(valid: Duration) -> Arc<sprig_common::dcfence::WriteFence> {
    let f = Arc::new(sprig_common::dcfence::WriteFence::new(
        "dc-a",
        Arc::new(SystemClock) as Arc<dyn Clock>,
    ));
    f.set_enforcing(true);
    let (now, wall) = (SystemClock.now(), SystemClock.wall());
    f.publish(Some((now, now + valid, wall + valid)));
    f
}

/// SE2104: while the DC's write permit lapsed, the unit's leader proposes
/// nothing (39501, nothing written) and answers no read under its lease;
/// reads go on through a quorum. Renewed, both come back.
#[test]
fn a_lapsed_dc_permit_stops_proposals_and_lease_reads() {
    let (c, _clock) = leader_with_stop_clock(false);
    let fence = dc_fence(Duration::from_secs(60));
    c.node(1).set_write_fence(Arc::clone(&fence));
    let s = c
        .node(1)
        .propose(1, toy::put(1, 5), Durability::Strict)
        .expect("a permit: proposes");
    assert!(matches!(s.wait_timeout(WAIT), Some(Ok(_))));
    until("the lease", || {
        matches!(c.node(1).leader_barrier(1), Ok(None)).then_some(())
    });
    let last = c.node(1).status(1).expect("status").last_index;
    fence.publish(None);
    let Err(e) = c.node(1).propose(1, toy::put(1, 6), Durability::Strict) else {
        panic!("lapsed: refused");
    };
    assert_eq!(e, RaftError::DcFenced("dc-a".into()));
    assert_eq!(
        sprig_common::SprigError::from(e).code(),
        Some(sprig_common::SprigCode::DcFenced)
    );
    assert_eq!(
        c.node(1).status(1).expect("status").last_index,
        last,
        "nothing written"
    );
    assert!(!c.node(1).lease_holds(1), "no lease read");
    let slot = c
        .node(1)
        .leader_barrier(1)
        .expect("still leads")
        .expect("asks a quorum");
    assert!(matches!(slot.wait_timeout(WAIT), Some(Ok(_))));
    assert_eq!(c.get(1, 1), Some(5), "reads go on");
    let counts = fence.counts();
    assert!(counts.proposals_refused >= 1 && counts.lease_reads_refused >= 1);
    // Renewed.
    let (now, wall) = (SystemClock.now(), SystemClock.wall());
    let d = Duration::from_secs(60);
    fence.publish(Some((now, now + d, wall + d)));
    c.put(1, 1, 7);
    until("the lease again", || {
        matches!(c.node(1).leader_barrier(1), Ok(None)).then_some(())
    });
}

/// SE2104 with SE1821's rule: a clock the node finds to have stood still
/// (here a cycle counter that kept counting) ends the DC permit at once,
/// though the permit's own clock says it has a minute left.
#[test]
fn a_stopped_clock_ends_the_dc_permit_at_once() {
    let (c, clock) = leader_with_stop_clock(true);
    until("a calibrated counter", || {
        c.node(1).counting_clock().then_some(())
    });
    let fence = dc_fence(Duration::from_secs(60));
    c.node(1).set_write_fence(Arc::clone(&fence));
    assert!(fence.allows(1));
    until("the lease again", || {
        matches!(c.node(1).leader_barrier(1), Ok(None)).then_some(())
    });
    let _new = freeze_leader(&c, &clock);
    assert!(!c.node(1).lease_holds(1), "the counter shows the stop");
    assert!(!fence.allows(1), "the permit went with the leases");
    assert!(fence.counts().stops >= 1);
    c.net.isolate(1, false);
}

/// SE2705: a leader that removes itself while later writes are still being
/// synced (its own syncs held 300 ms, one at a time): the writes it
/// finishes after the removal touch nothing of the group. raft-rs would
/// look up the leader's own progress on them, gone with the change, and
/// panic the driver (found by `sim_raft` with m10f's apply-ahead limit on,
/// seed 182 of `raft_gates_refuse_snapshots_from_before_a_removal`; fails
/// the same way here without it). The old leader's driver must go on
/// running, and the group on its other members.
fn leader_removes_itself_with_writes_in_flight(cfg: RaftConfig) {
    let c = Cluster::with_stores(&[1, 2, 3], cfg, |s| s.set_sync_pipeline(1));
    c.create(46, &[1, 2, 3]);
    c.put(46, 0, 1);
    let l = c.leader(46);
    until("the leader to apply its term's entries", || {
        let st = c.node(l).status(46)?;
        (st.applied >= st.last_index).then_some(())
    });
    c.members[&l]
        .store
        .set_sync_delay(|| Duration::from_millis(300));
    let mut cc = ConfChangeV2::default();
    let mut s = ConfChangeSingle::default();
    s.set_change_type(ConfChangeType::RemoveNode);
    s.node_id = l;
    cc.mut_changes().push(s);
    let change = c.node(l).change_membership(46, cc).expect("change");
    // Writes behind the change, each in a write of its own on the leader.
    let later: Vec<_> = (1..=4)
        .filter_map(|i| {
            std::thread::sleep(Duration::from_millis(20));
            c.node(l)
                .propose(46, toy::put(i, i), Durability::Strict)
                .ok()
        })
        .collect();
    assert!(matches!(change.wait_timeout(WAIT), Some(Ok(_))));
    for p in later {
        let _ = p.wait_timeout(WAIT);
    }
    c.members[&l].store.set_sync_delay(|| Duration::ZERO);
    std::thread::sleep(Duration::from_millis(700));
    let before = c.node(l).stats().turns;
    std::thread::sleep(Duration::from_millis(300));
    assert!(
        c.node(l).stats().turns > before,
        "the old leader's driver stopped after it removed itself"
    );
    assert!(c.node(l).status(46).is_none(), "the group left node {l}");
    c.put(46, 9, 9);
    assert_eq!(c.get(46, 9), Some(9));
}

#[test]
fn a_leader_that_removes_itself_with_writes_in_flight_leaves_cleanly() {
    leader_removes_itself_with_writes_in_flight(threaded());
}
