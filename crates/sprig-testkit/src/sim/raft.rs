//! The many-node Raft simulator: N nodes in one process, each running the
//! real `sprig-raft` driver on the simulation's paused-time runtime, with
//! its own simulated disk ([`MemLogStore`]: a crash loses unsynced writes
//! and tears the tail), its own clock (rate skew) and its own endpoint on
//! the simulated network (partitions, one-way cuts, delays, drops).
//!
//! [`RaftCluster::start`] supervises the nodes (a killed node restarts from
//! its disk after a crash); [`RaftCluster::run_workload`] runs clients that
//! write unique values to registers and read them back, while membership
//! changes, leader transfers and slow disks happen in the background;
//! [`RaftCluster::check`] heals, lets the cluster settle and checks the
//! invariants:
//!
//! - at most one leader per group and term (checked as roles change);
//! - no two leases of different terms overlap, in true time;
//! - every register's history (reads under leases and through `ReadIndex`,
//!   writes) is linearizable;
//! - every acknowledged write is in the final state, every replica of a
//!   group reaches the same state, and no write applies twice.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use sprig_common::time::Clock;
use sprig_engine::log::Durability;
use sprig_raft::toy::{self, FileKvMachine, KvMachine};
use sprig_raft::{
    ConfChangeSingle, ConfChangeType, ConfChangeV2, GroupId, MemLogStore, Node as RaftNode, NodeId,
    NodeOptions, Observer, RaftConfig, RaftError, Transport,
};

use super::linearize::{self, Op, RegOp};
use super::{
    FaultKind, FaultPlan, PlannedFault, SimClock, SimError, SimNet, SimResult, SimRng, World,
};
use crate::faults::Node;

/// The simulated cluster's shape and workload.
#[derive(Debug, Clone)]
#[allow(clippy::struct_excessive_bools)] // independent switches
pub struct RaftSimConfig {
    /// Nodes, named `n1`..`nN` with Raft ids 1..N.
    pub nodes: u64,
    /// Each group starts with voters 1..=`voters`.
    pub voters: u64,
    /// Groups.
    pub groups: u64,
    /// Registers per group.
    pub keys: u64,
    /// Client tasks.
    pub clients: usize,
    /// How long clients run.
    pub workload: Duration,
    /// Faults in the plan.
    pub faults: usize,
    /// Membership changes in the background.
    pub membership: bool,
    /// Leader transfers in the background.
    pub transfers: bool,
    /// With `transfers`: most are asked while their target can't hear the
    /// others (a one-way cut of every other node to it, so the transfer
    /// runs out, as in `sim_ddl` seed 47,994,375), or over a jittery or
    /// echoing link to it (its `MsgTimeoutNow` overtaken or repeated
    /// late; SE1990, SE1991).
    pub cut_transfers: bool,
    /// Now and then, cut a group's current leader off from every other
    /// node for a while.
    pub isolate_leaders: bool,
    /// Disks that are slow at times.
    pub slow_disks: bool,
    /// The largest clock rate error injected, in parts per million.
    pub max_rate_ppm: i64,
    /// The durability class of writes.
    pub durability: Durability,
    /// Snapshots travel as files in small chunks (64 bytes, a few per
    /// driver turn), as the engine's do in chunks of 1 MiB: the plan's
    /// faults break transfers midway, and they resume from what the
    /// follower holds (SE1308). The driver builds, sends and receives the
    /// files itself, so runs stay deterministic.
    pub file_snapshots: bool,
    /// The plan's pauses freeze the node's clock too, as a frozen VM's
    /// guest (SE1843): it thaws reading behind true time.
    pub freezes: bool,
    /// With `freezes`: the frozen node is also cut off from every other
    /// node from the freeze until 0.8 to 2 s after the thaw, so no peer's
    /// message can show it the stop (SE1821's open window).
    pub freeze_cuts: bool,
    /// The nodes' clocks have a cycle counter that keeps counting while
    /// the node is frozen (an x86 TSC on a plain KVM stop and resume;
    /// SE1821).
    pub counting_clock: bool,
    /// Driver settings.
    pub raft: RaftConfig,
}

impl Default for RaftSimConfig {
    fn default() -> Self {
        Self {
            nodes: 5,
            voters: 3,
            groups: 3,
            keys: 3,
            clients: 4,
            workload: Duration::from_secs(30),
            faults: 10,
            membership: true,
            transfers: true,
            cut_transfers: false,
            isolate_leaders: true,
            slow_disks: true,
            max_rate_ppm: 20_000,
            durability: Durability::Strict,
            file_snapshots: false,
            freezes: false,
            freeze_cuts: false,
            counting_clock: false,
            raft: RaftConfig {
                // Small, so snapshots to lagging replicas happen often.
                compact_after: 40,
                ..RaftConfig::default()
            },
        }
    }
}

/// A node clock that remembers the true time of every reading it gave, so
/// lease times the driver took on it can be checked in true time.
pub struct TrueClock {
    clock: Arc<SimClock>,
    origin: tokio::time::Instant,
    readings: Mutex<Vec<(Instant, Duration)>>,
    /// Its cycle counter counts true time (frozen or not).
    counting: bool,
}

impl std::fmt::Debug for TrueClock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TrueClock").finish_non_exhaustive()
    }
}

impl TrueClock {
    pub(crate) fn new(clock: Arc<SimClock>, origin: tokio::time::Instant) -> Self {
        Self {
            clock,
            origin,
            readings: Mutex::new(Vec::new()),
            counting: false,
        }
    }

    /// The clock with a cycle counter that keeps counting while its node is
    /// frozen (SE1821).
    #[must_use]
    pub(crate) fn counting(mut self, on: bool) -> Self {
        self.counting = on;
        self
    }

    /// True time now, since the run's origin.
    #[must_use]
    pub fn true_now(&self) -> Duration {
        tokio::time::Instant::now() - self.origin
    }

    /// The true time (since the run's origin) at which this clock first
    /// read `at`, for a reading it gave out.
    #[must_use]
    pub fn true_time(&self, at: Instant) -> Option<Duration> {
        let r = self.readings.lock().unwrap_or_else(PoisonError::into_inner);
        let i = r.partition_point(|(n, _)| *n < at);
        r.get(i).filter(|(n, _)| *n == at).map(|(_, t)| *t)
    }
}

impl Clock for TrueClock {
    fn now(&self) -> Instant {
        let n = self.clock.now();
        let t = tokio::time::Instant::now() - self.origin;
        let mut r = self.readings.lock().unwrap_or_else(PoisonError::into_inner);
        if r.last().is_none_or(|(last, _)| *last < n) {
            r.push((n, t));
        }
        n
    }

    fn wall(&self) -> std::time::SystemTime {
        self.clock.wall()
    }

    fn stop_sources(&self) -> sprig_common::time::StopSources {
        sprig_common::time::StopSources {
            boot: None,
            counter: self
                .counting
                .then(|| u64::try_from(self.true_now().as_nanos()).unwrap_or(u64::MAX)),
        }
    }
}

/// A lease that answered a read.
#[derive(Debug, Clone, Copy)]
struct LeaseUse {
    term: u64,
    node: NodeId,
    start: Duration,
    at: Duration,
}

#[derive(Default)]
struct Records {
    /// (group, term) -> the node that led it.
    leaders: BTreeMap<(GroupId, u64), NodeId>,
    leases: BTreeMap<GroupId, Vec<LeaseUse>>,
    /// (group, term) -> when its leader stopped using the lease (true
    /// time): it may start again after a transfer that didn't move the
    /// leadership (SE1990).
    lease_ends: BTreeMap<(GroupId, u64), Vec<Duration>>,
    unmapped_leases: u64,
    /// With freezes: each node's (freeze, thaw) true times, and the true
    /// times frames were delivered to it (SE1821's open window).
    thaws: BTreeMap<NodeId, Vec<(Duration, Duration)>>,
    /// Per receiver: each frame delivered (true time, sender).
    deliveries: BTreeMap<NodeId, Vec<(Duration, NodeId)>>,
    /// Leases dropped before their end: (node, cause, true time).
    drops: Vec<(NodeId, &'static str, Duration)>,
    /// When each node (re)started (true time): a counting clock calibrates
    /// over its first 250 ms of driver turns.
    starts: BTreeMap<NodeId, Vec<Duration>>,
    /// Snapshots refused by replicas created again after their removal
    /// (SE1104).
    stale_snapshots_refused: u64,
    /// Snapshot transfers that went on from what their follower held, and
    /// the bytes not sent again (SE1308).
    snapshots_resumed: u64,
    snapshot_bytes_resumed: u64,
}

struct Checker {
    world: World,
    records: Mutex<Records>,
}

struct NodeObserver {
    id: NodeId,
    checker: Arc<Checker>,
    clock: Arc<TrueClock>,
}

impl Observer for NodeObserver {
    fn on_role(&self, group: GroupId, term: u64, leader: bool) {
        self.checker.world.record(format!(
            "raft g{group} n{} term {term} leader {leader}",
            self.id
        ));
        if !leader {
            return;
        }
        let mut r = self
            .checker
            .records
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let prev = *r.leaders.entry((group, term)).or_insert(self.id);
        if prev != self.id {
            self.checker.world.fail(format!(
                "two leaders in group {group} term {term}: n{prev} and n{}",
                self.id
            ));
        }
    }

    fn on_apply(&self, group: GroupId, index: u64, term: u64) {
        if std::env::var_os("SPRIG_SIM_APPLY_TRACE").is_some() {
            self.checker
                .world
                .record(format!("raft g{group} n{} apply {index} t{term}", self.id));
        }
    }

    fn on_stale_snapshot_refused(&self, group: GroupId, index: u64, removed_at: u64) {
        self.checker.world.record(format!(
            "raft g{group} n{} refused a snapshot at {index} (removed at {removed_at})",
            self.id
        ));
        self.checker
            .records
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .stale_snapshots_refused += 1;
    }

    fn on_snapshot_resumed(&self, group: GroupId, to: NodeId, offset: u64, total: u64) {
        self.checker.world.record(format!(
            "raft g{group} n{} resumed a snapshot transfer to n{to} at {offset} of {total} bytes",
            self.id
        ));
        let mut r = self
            .checker
            .records
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        r.snapshots_resumed += 1;
        r.snapshot_bytes_resumed += offset;
    }

    fn on_lease_drop(&self, group: GroupId, cause: &'static str) {
        self.checker
            .world
            .record(format!("raft g{group} n{} lease drop: {cause}", self.id));
        let t = self.clock.true_now();
        self.checker
            .records
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .drops
            .push((self.id, cause, t));
    }

    fn on_lease_end(&self, group: GroupId, term: u64, at: Instant) {
        let mut r = self
            .checker
            .records
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        // When it ended in true time: now (the driver tells at once). The
        // clock's reading `at` maps to when the clock first read it, which
        // lies before a freeze for a clock that stopped (SE1843).
        let _ = at;
        let t = self.clock.true_now();
        r.lease_ends.entry((group, term)).or_default().push(t);
    }

    fn on_lease_read(&self, group: GroupId, term: u64, start: Instant, now: Instant) {
        let mut r = self
            .checker
            .records
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        // The read happens now in true time; `now` is the clock's reading,
        // which a stopped clock gave out before its freeze too (SE1843).
        let _ = now;
        let at = self.clock.true_now();
        match self.clock.true_time(start) {
            Some(start) => r.leases.entry(group).or_default().push(LeaseUse {
                term,
                node: self.id,
                start,
                at,
            }),
            None => r.unmapped_leases += 1,
        }
    }
}

struct SimTransport {
    net: SimNet,
    from: Node,
}

impl Transport for SimTransport {
    fn send(&self, to: NodeId, frame: Vec<u8>) {
        self.net.send(&self.from, &name(to), frame);
    }
}

/// The simulation's name of Raft node `id`.
#[must_use]
pub fn name(id: NodeId) -> Node {
    Node::new(format!("n{id}"))
}

/// Closes the node when its process stops (a crash drops the future).
struct CloseOnDrop(RaftNode);

impl Drop for CloseOnDrop {
    fn drop(&mut self) {
        self.0.close();
    }
}

struct Member {
    id: NodeId,
    disk: Arc<MemLogStore>,
    clock: Arc<TrueClock>,
    current: Mutex<Option<RaftNode>>,
    slow_until: Mutex<Duration>,
}

/// One register operation as the clients saw it.
#[derive(Default)]
struct History {
    ops: BTreeMap<(GroupId, u64), Vec<Op>>,
    acked: Vec<(GroupId, u64, u64)>,
    unknown: u64,
    failed: u64,
    /// With freezes: which node answered each read ((group, key), call).
    read_nodes: Vec<((GroupId, u64), u64, NodeId)>,
}

/// What a run did, for reports.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RunStats {
    /// Writes acknowledged.
    pub acked_writes: u64,
    /// Writes whose outcome stayed unknown.
    pub unknown_writes: u64,
    /// Writes refused or lost (never committed).
    pub failed_writes: u64,
    /// Reads answered.
    pub reads: u64,
    /// Reads answered under a lease.
    pub lease_reads: u64,
    /// Elections won (distinct group terms with a leader).
    pub leaders: u64,
    /// Membership changes applied.
    pub membership_changes: u64,
    /// Snapshots refused because they predate the receiving replica's
    /// removal (SE1104).
    pub stale_snapshots_refused: u64,
    /// Snapshot transfers that went on from what their follower held
    /// instead of starting over (SE1308).
    pub snapshots_resumed: u64,
    /// The bytes those transfers didn't send again.
    pub snapshot_bytes_resumed: u64,
    /// Snapshot bytes sent in chunks by the nodes running at the end.
    pub snapshot_bytes_sent: u64,
    /// Lease reads past their lease's end that SE1821 leaves open: by a
    /// node that thawed from a freeze within a lease, before it found the
    /// stop (lease reads on, no counting clock). Any other is a failure.
    pub open_window_lease_reads: u64,
    /// Client reads left out of the linearizability check because they
    /// were asked of a node inside such a window.
    pub open_window_reads_skipped: u64,
    /// Freezes (thaws) in the run.
    pub thaws: u64,
    /// Leases dropped before their end, by cause: `[peer_offset,
    /// higher_term, tsc, boottime, realtime]` (SE1821–SE1823).
    pub lease_drops: [u64; 5],
    /// Of the stopped-clock drops (all but `higher_term`), those on a node
    /// that hadn't thawed from a freeze in the 2 s before: false alarms.
    pub false_clock_drops: u64,
    /// The longest a thawed node took to find its stop (ms).
    pub thaw_fence_ms_max: u64,
    /// Thaws whose node found no stop within 5 s (no peer's frame could show
    /// it: cut off, or every peer restarted or itself frozen meanwhile).
    pub thaws_unfenced: u64,
    /// Group terms whose leader used a lease again after it gave one up
    /// for a transfer that didn't move the leadership (SE1990).
    pub leases_after_transfers: u64,
}

/// A simulated cluster.
pub struct RaftCluster {
    world: World,
    cfg: RaftSimConfig,
    origin: tokio::time::Instant,
    members: Vec<Arc<Member>>,
    checker: Arc<Checker>,
    history: Mutex<History>,
    changes: Mutex<u64>,
}

impl std::fmt::Debug for RaftCluster {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RaftCluster")
            .field("nodes", &self.cfg.nodes)
            .finish_non_exhaustive()
    }
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

impl RaftCluster {
    /// Starts every node under the world's supervisor; the first
    /// `cfg.voters` nodes create every group.
    #[must_use]
    pub fn start(world: &World, cfg: RaftSimConfig) -> Arc<Self> {
        let origin = tokio::time::Instant::now();
        let checker = Arc::new(Checker {
            world: world.clone(),
            records: Mutex::new(Records::default()),
        });
        let members: Vec<Arc<Member>> = (1..=cfg.nodes)
            .map(|id| {
                Arc::new(Member {
                    id,
                    disk: MemLogStore::new(),
                    clock: Arc::new(
                        TrueClock::new(world.clock(&name(id)), origin).counting(cfg.counting_clock),
                    ),
                    current: Mutex::new(None),
                    slow_until: Mutex::new(Duration::ZERO),
                })
            })
            .collect();
        let cluster = Arc::new(Self {
            world: world.clone(),
            cfg,
            origin,
            members,
            checker,
            history: Mutex::new(History::default()),
            changes: Mutex::new(0),
        });
        for m in &cluster.members {
            cluster.spawn_member(m);
        }
        if cluster.cfg.freezes {
            cluster.watch_freezes();
        }
        cluster
    }

    /// Records each node's freezes and thaws in true time (SE1821).
    fn watch_freezes(&self) {
        let net = self.world.net().clone();
        let checker = Arc::clone(&self.checker);
        let origin = self.origin;
        let ids: Vec<NodeId> = (1..=self.cfg.nodes).collect();
        tokio::spawn(async move {
            let mut ch = net.changes();
            let mut frozen: BTreeMap<NodeId, Duration> = BTreeMap::new();
            loop {
                let now = tokio::time::Instant::now() - origin;
                for id in &ids {
                    let paused = net.state(&name(*id)) == super::NodeState::Paused;
                    match (paused, frozen.get(id).copied()) {
                        (true, None) => {
                            frozen.insert(*id, now);
                        }
                        (false, Some(at)) => {
                            frozen.remove(id);
                            lock(&checker.records)
                                .thaws
                                .entry(*id)
                                .or_default()
                                .push((at, now));
                        }
                        _ => {}
                    }
                }
                ch.changed().await;
            }
        });
    }

    #[allow(clippy::too_many_lines)] // the node's process, in order
    fn spawn_member(&self, m: &Arc<Member>) {
        let m = Arc::clone(m);
        let cfg = self.cfg.clone();
        let checker = Arc::clone(&self.checker);
        let groups: Vec<GroupId> = (1..=self.cfg.groups).collect();
        let voters: Vec<NodeId> = (1..=self.cfg.voters).collect();
        let origin = self.origin;
        if self.cfg.slow_disks {
            let rng = self.world.rng().fork();
            let mm = Arc::clone(&m);
            m.disk.set_sync_delay(move || {
                let now = tokio::time::Instant::now() - origin;
                if now < *lock(&mm.slow_until) {
                    rng.duration(Duration::from_millis(20), Duration::from_millis(300))
                } else {
                    rng.duration(Duration::ZERO, Duration::from_millis(2))
                }
            });
        }
        self.world.spawn_node(&name(m.id), move |ctx| {
            let m = Arc::clone(&m);
            let cfg = cfg.clone();
            let checker = Arc::clone(&checker);
            let groups = groups.clone();
            let voters = voters.clone();
            async move {
                if ctx.incarnation > 0 {
                    let loss = m
                        .disk
                        .crash(ctx.world.seed() ^ (m.id << 32) ^ ctx.incarnation);
                    ctx.world.record(format!(
                        "raft n{} disk crash: {} unsynced batches, {} kept",
                        m.id, loss.unsynced, loss.kept
                    ));
                }
                let checker2 = Arc::clone(&checker);
                let observer: Arc<dyn Observer> = Arc::new(NodeObserver {
                    id: m.id,
                    checker,
                    clock: Arc::clone(&m.clock),
                });
                let mut config = cfg.raft.clone();
                // Peers' stamps are compared allowing for the skews the plan
                // injects (two clocks at most `max_rate_ppm` off each).
                config.max_clock_drift_ppm = config
                    .max_clock_drift_ppm
                    .max(u32::try_from(cfg.max_rate_ppm.saturating_mul(2)).unwrap_or(u32::MAX));
                let machines: Arc<dyn sprig_raft::StateMachineFactory> = if cfg.file_snapshots {
                    config.snapshot_off_driver = true;
                    config.snapshot_files_on_driver = true;
                    config.restore_off_driver = false;
                    config.snapshot_chunk_bytes = 64;
                    Arc::new(FileKvMachine::factory())
                } else {
                    Arc::new(KvMachine::factory())
                };
                let node = match RaftNode::open(NodeOptions {
                    id: m.id,
                    config,
                    store: Arc::clone(&m.disk) as Arc<dyn sprig_raft::LogStore>,
                    transport: Arc::new(SimTransport {
                        net: ctx.world.net().clone(),
                        from: ctx.node.clone(),
                    }),
                    clock: Arc::clone(&m.clock) as Arc<dyn Clock>,
                    machines,
                    observer: Some(observer),
                    seed: ctx.world.seed() ^ ctx.incarnation.wrapping_mul(0x9e37),
                }) {
                    Ok(n) => n,
                    Err(e) => {
                        ctx.world.fail(format!("n{} failed to open: {e}", m.id));
                        return;
                    }
                };
                if ctx.incarnation == 0 && voters.contains(&m.id) {
                    for g in &groups {
                        if let Err(e) = node.create_group(*g, &voters) {
                            ctx.world.fail(format!("n{} create group {g}: {e}", m.id));
                        }
                    }
                }
                lock(&checker2.records)
                    .starts
                    .entry(m.id)
                    .or_default()
                    .push(m.clock.true_now());
                *lock(&m.current) = Some(node.clone());
                let _close = CloseOnDrop(node.clone());
                let mut ep = ctx.world.net().endpoint(&ctx.node);
                let rx = node.clone();
                let seen = cfg
                    .freezes
                    .then(|| (Arc::clone(&checker2), Arc::clone(&m.clock)));
                let id = m.id;
                let recv = async move {
                    while let Some(env) = ep.recv().await {
                        if let Some((c, clock)) = &seen {
                            let from = env.from.as_str()[1..].parse().unwrap_or(0);
                            lock(&c.records)
                                .deliveries
                                .entry(id)
                                .or_default()
                                .push((clock.true_now(), from));
                        }
                        rx.deliver(env.payload);
                    }
                };
                tokio::select! {
                    biased;
                    () = node.run() => {}
                    () = recv => {}
                }
            }
        });
    }

    /// Node `id`'s current incarnation, unless it is down.
    #[must_use]
    pub fn node(&self, id: NodeId) -> Option<RaftNode> {
        let m = self
            .members
            .get(usize::try_from(id).ok()?.checked_sub(1)?)?;
        let n = lock(&m.current).clone()?;
        (!n.is_closed()).then_some(n)
    }

    fn now(&self) -> u64 {
        u64::try_from((tokio::time::Instant::now() - self.origin).as_nanos()).unwrap_or(u64::MAX)
    }

    /// The node that leads `group` with the highest term, if any.
    fn leader_of(&self, group: GroupId) -> Option<(NodeId, RaftNode)> {
        let mut best: Option<(u64, NodeId, RaftNode)> = None;
        for id in 1..=self.cfg.nodes {
            let Some(n) = self.node(id) else { continue };
            if self.world.net().state(&name(id)) != super::NodeState::Running {
                continue;
            }
            if let Some(s) = n.status(group)
                && s.is_leader
                && best.as_ref().is_none_or(|(t, _, _)| s.term > *t)
            {
                best = Some((s.term, id, n));
            }
        }
        best.map(|(_, id, n)| (id, n))
    }

    /// A fault plan for this cluster: partitions isolating one node or
    /// splitting the nodes, one-way cuts, slow lossy links, kills (each
    /// restarts after 0.1 to 2 s), pauses and clock rate skew.
    #[must_use]
    pub fn plan(rng: &SimRng, cfg: &RaftSimConfig) -> FaultPlan {
        let nodes: Vec<Node> = (1..=cfg.nodes).map(name).collect();
        let horizon = u64::try_from(cfg.workload.as_millis())
            .unwrap_or(u64::MAX)
            .saturating_sub(1000)
            .max(1);
        let mut faults = Vec::with_capacity(cfg.faults);
        for _ in 0..cfg.faults {
            let at_ms = rng.below(horizon);
            let for_ms = rng.range(300..6000);
            let node = rng.pick(&nodes).clone();
            let others: Vec<Node> = nodes.iter().filter(|n| **n != node).cloned().collect();
            let fault = match rng.below(9) {
                0 => FaultKind::Partition {
                    a: vec![node],
                    b: others,
                    for_ms,
                },
                1 => {
                    let mut all = nodes.clone();
                    rng.shuffle(&mut all);
                    let b = all.split_off(1 + rng.index(all.len() - 1));
                    FaultKind::Partition { a: all, b, for_ms }
                }
                2 => FaultKind::OneWay {
                    from: vec![node],
                    to: others,
                    for_ms,
                },
                3 => FaultKind::OneWay {
                    from: others,
                    to: vec![node],
                    for_ms,
                },
                4 => FaultKind::Link {
                    a: node,
                    b: rng.pick(&others).clone(),
                    latency_ms: rng.range(5..300),
                    jitter_ms: rng.range(0..100),
                    loss: if rng.chance(0.5) { 0.3 } else { 0.0 },
                    for_ms,
                },
                5 | 6 => FaultKind::Kill { node },
                7 => {
                    let for_ms = rng.range(200..4000);
                    if cfg.freezes {
                        if cfg.freeze_cuts {
                            // Cut off from the freeze until well after the
                            // thaw: no peer's frame can show it the stop.
                            let cut = for_ms + rng.range(800..2000);
                            faults.push(PlannedFault {
                                at_ms,
                                fault: FaultKind::Partition {
                                    a: vec![node.clone()],
                                    b: others,
                                    for_ms: cut,
                                },
                            });
                        }
                        FaultKind::Freeze { node, for_ms }
                    } else {
                        FaultKind::Pause { node, for_ms }
                    }
                }
                _ => {
                    let span = u64::try_from(cfg.max_rate_ppm.max(1)).unwrap_or(1) * 2;
                    FaultKind::Skew {
                        node,
                        offset_ms: 0,
                        rate_ppm: i64::try_from(rng.below(span + 1)).unwrap_or(0)
                            - cfg.max_rate_ppm,
                        for_ms,
                    }
                }
            };
            faults.push(PlannedFault { at_ms, fault });
        }
        faults.sort_by_key(|f| f.at_ms);
        FaultPlan { faults }
    }

    /// Runs the clients and the background changes for `cfg.workload`.
    pub async fn run_workload(self: &Arc<Self>) {
        let deadline = tokio::time::Instant::now() + self.cfg.workload;
        let mut tasks = Vec::new();
        for c in 0..self.cfg.clients {
            let me = Arc::clone(self);
            tasks.push(self.world.spawn(&format!("client {c}"), async move {
                me.client(c as u64, deadline).await;
            }));
        }
        if self.cfg.membership {
            let me = Arc::clone(self);
            tasks.push(self.world.spawn("membership", async move {
                me.membership(deadline).await;
            }));
        }
        if self.cfg.transfers {
            let me = Arc::clone(self);
            tasks.push(self.world.spawn("transfers", async move {
                me.transfers(deadline).await;
            }));
        }
        if self.cfg.isolate_leaders {
            let me = Arc::clone(self);
            tasks.push(self.world.spawn("leader isolation", async move {
                me.isolate_leaders(deadline).await;
            }));
        }
        if self.cfg.slow_disks {
            let me = Arc::clone(self);
            tasks.push(self.world.spawn("slow disks", async move {
                me.slow_disks(deadline).await;
            }));
        }
        for t in tasks {
            let _ = t.await;
        }
    }

    #[allow(clippy::many_single_char_names)]
    async fn client(&self, cid: u64, deadline: tokio::time::Instant) {
        let rng = self.world.rng().fork();
        let mut guess: BTreeMap<GroupId, NodeId> = BTreeMap::new();
        let mut next_value = (cid + 1) << 40;
        let timeout = Duration::from_secs(3);
        while tokio::time::Instant::now() < deadline {
            let g = 1 + rng.below(self.cfg.groups);
            let key = rng.below(self.cfg.keys);
            let target = guess
                .get(&g)
                .copied()
                .unwrap_or_else(|| 1 + rng.below(self.cfg.nodes));
            let Some(node) = self.node(target) else {
                guess.remove(&g);
                tokio::time::sleep(Duration::from_millis(20)).await;
                continue;
            };
            // A frozen server doesn't answer until it thaws.
            self.world.net().wait_running(&name(target)).await;
            let call = self.now();
            if rng.chance(0.5) {
                next_value += 1;
                let v = next_value;
                match node.propose(g, toy::put(key, v), self.cfg.durability) {
                    Err(RaftError::NotLeader { leader }) => {
                        match leader {
                            Some(l) => guess.insert(g, l),
                            None => guess.remove(&g),
                        };
                        lock(&self.history).failed += 1;
                    }
                    Err(_) => {
                        guess.remove(&g);
                        lock(&self.history).failed += 1;
                    }
                    Ok(slot) => {
                        let r = tokio::time::timeout(timeout, slot.wait_async()).await;
                        let mut h = lock(&self.history);
                        match r {
                            Ok(Ok(_)) => {
                                let ret = self.now();
                                h.ops.entry((g, key)).or_default().push(Op {
                                    call,
                                    ret: Some(ret),
                                    op: RegOp::Write(v),
                                });
                                h.acked.push((g, key, v));
                            }
                            // Refused or replaced: never committed.
                            Ok(Err(e)) if e.is_retryable() => {
                                h.failed += 1;
                                drop(h);
                                guess.remove(&g);
                            }
                            _ => {
                                h.ops.entry((g, key)).or_default().push(Op {
                                    call,
                                    ret: None,
                                    op: RegOp::Write(v),
                                });
                                h.unknown += 1;
                                drop(h);
                                guess.remove(&g);
                            }
                        }
                    }
                }
            } else {
                match node.read(g, toy::get(key)) {
                    Ok(slot) => {
                        if let Ok(Ok(answer)) =
                            tokio::time::timeout(timeout, slot.wait_async()).await
                        {
                            let ret = self.now();
                            let mut h = lock(&self.history);
                            h.ops.entry((g, key)).or_default().push(Op {
                                call,
                                ret: Some(ret),
                                op: RegOp::Read(toy::value(&answer)),
                            });
                            if self.cfg.freezes {
                                h.read_nodes.push(((g, key), call, target));
                            }
                        } else {
                            guess.remove(&g);
                        }
                    }
                    Err(RaftError::NotLeader { leader: Some(l) }) => {
                        guess.insert(g, l);
                    }
                    Err(_) => {
                        guess.remove(&g);
                    }
                }
            }
            tokio::time::sleep(rng.duration(Duration::ZERO, Duration::from_millis(40))).await;
        }
    }

    async fn membership(&self, deadline: tokio::time::Instant) {
        let rng = self.world.rng().fork();
        while tokio::time::Instant::now() < deadline {
            tokio::time::sleep(rng.duration(Duration::from_secs(2), Duration::from_secs(5))).await;
            let g = 1 + rng.below(self.cfg.groups);
            let Some((lid, leader)) = self.leader_of(g) else {
                continue;
            };
            let Some(st) = leader.status(g) else { continue };
            if !st.voters_outgoing.is_empty() {
                continue;
            }
            let mut cc = ConfChangeV2::default();
            let single = |t: ConfChangeType, id: NodeId| {
                let mut s = ConfChangeSingle::default();
                s.set_change_type(t);
                s.node_id = id;
                s
            };
            if let Some(l) = st.learners.first().copied() {
                // Promote the learner and retire a voter (perhaps the
                // leader itself): a joint configuration.
                let out = *rng.pick(&st.voters);
                cc.mut_changes().push(single(ConfChangeType::AddNode, l));
                cc.mut_changes()
                    .push(single(ConfChangeType::RemoveNode, out));
                self.world.record(format!(
                    "raft g{g} change: promote n{l}, remove n{out} (leader n{lid})"
                ));
            } else {
                let free: Vec<NodeId> = (1..=self.cfg.nodes)
                    .filter(|n| !st.voters.contains(n))
                    .collect();
                if free.is_empty() {
                    continue;
                }
                let add = *rng.pick(&free);
                cc.mut_changes()
                    .push(single(ConfChangeType::AddLearnerNode, add));
                self.world.record(format!(
                    "raft g{g} change: add learner n{add} (leader n{lid})"
                ));
            }
            if let Ok(slot) = leader.change_membership(g, cc)
                && let Ok(Ok(_)) =
                    tokio::time::timeout(Duration::from_secs(3), slot.wait_async()).await
            {
                *lock(&self.changes) += 1;
            }
        }
    }

    async fn transfers(&self, deadline: tokio::time::Instant) {
        let rng = self.world.rng().fork();
        while tokio::time::Instant::now() < deadline {
            tokio::time::sleep(rng.duration(Duration::from_secs(2), Duration::from_secs(6))).await;
            let g = 1 + rng.below(self.cfg.groups);
            let Some((lid, leader)) = self.leader_of(g) else {
                continue;
            };
            let Some(st) = leader.status(g) else { continue };
            let others: Vec<NodeId> = st.voters.iter().copied().filter(|v| *v != lid).collect();
            if others.is_empty() {
                continue;
            }
            let to = *rng.pick(&others);
            self.world
                .record(format!("raft g{g} transfer n{lid} -> n{to}"));
            if !self.cfg.cut_transfers {
                let _ = leader.transfer_leader(g, to);
                continue;
            }
            // The target cut off from the others' frames, or a jittery or
            // echoing link from the leader to it, for a while around the
            // transfer (SE1990, SE1991).
            let net = self.world.net();
            let rest: Vec<Node> = (1..=self.cfg.nodes)
                .filter(|n| *n != to)
                .map(name)
                .collect();
            let fault = match rng.below(4) {
                0 | 1 => {
                    self.world
                        .record(format!("raft g{g} n{to} hears no one (transfer)"));
                    Some(net.cut_one_way(&rest, &[name(to)]))
                }
                2 => {
                    self.world
                        .record(format!("raft g{g} jittery link n{lid}-n{to} (transfer)"));
                    Some(net.degrade(
                        &name(lid),
                        &name(to),
                        crate::faults::LinkFault {
                            latency: Duration::from_millis(rng.range(1..30)),
                            jitter: Duration::from_millis(rng.range(50..400)),
                            loss: 0.0,
                        },
                    ))
                }
                _ => {
                    self.world
                        .record(format!("raft g{g} echoing link n{lid}->n{to} (transfer)"));
                    Some(net.echo(
                        &[name(lid)],
                        &[name(to)],
                        rng.duration(Duration::from_millis(50), Duration::from_millis(800)),
                        0,
                    ))
                }
            };
            let _ = leader.transfer_leader(g, to);
            tokio::time::sleep(rng.duration(Duration::from_millis(200), Duration::from_secs(3)))
                .await;
            if let Some(id) = fault {
                net.heal(id);
            }
        }
    }

    async fn isolate_leaders(&self, deadline: tokio::time::Instant) {
        let rng = self.world.rng().fork();
        while tokio::time::Instant::now() < deadline {
            tokio::time::sleep(rng.duration(Duration::from_secs(3), Duration::from_secs(8))).await;
            let g = 1 + rng.below(self.cfg.groups);
            let Some((lid, _)) = self.leader_of(g) else {
                continue;
            };
            let others: Vec<Node> = (1..=self.cfg.nodes)
                .filter(|n| *n != lid)
                .map(name)
                .collect();
            let net = self.world.net();
            let id = net.partition(&[name(lid)], &others);
            self.world
                .record(format!("raft g{g} leader n{lid} isolated"));
            tokio::time::sleep(rng.duration(Duration::from_millis(500), Duration::from_secs(4)))
                .await;
            net.heal(id);
        }
    }

    async fn slow_disks(&self, deadline: tokio::time::Instant) {
        let rng = self.world.rng().fork();
        while tokio::time::Instant::now() < deadline {
            tokio::time::sleep(rng.duration(Duration::from_secs(1), Duration::from_secs(3))).await;
            let m = rng.pick(&self.members);
            let until = (tokio::time::Instant::now() - self.origin)
                + rng.duration(Duration::from_millis(500), Duration::from_secs(4));
            *lock(&m.slow_until) = until;
            self.world.record(format!("raft n{} slow disk", m.id));
        }
    }

    /// Heals every fault, lets the cluster settle, reads every register
    /// once more, and checks the invariants.
    ///
    /// # Errors
    /// An invariant failed.
    pub async fn check(self: &Arc<Self>) -> Result<RunStats, SimError> {
        self.world.heal_all().await;
        for m in &self.members {
            *lock(&m.slow_until) = Duration::ZERO;
        }
        for id in 1..=self.cfg.nodes {
            self.world.clock(&name(id)).reset_skew();
        }
        tokio::time::sleep(Duration::from_secs(5)).await;
        // Final reads through each group's leader, in the history too.
        for g in 1..=self.cfg.groups {
            for key in 0..self.cfg.keys {
                self.final_read(g, key).await?;
            }
        }
        for g in 1..=self.cfg.groups {
            self.converge(g).await?;
        }
        if self.cfg.raft.lease_reads {
            for g in 1..=self.cfg.groups {
                self.lease_returns(g).await?;
            }
        }
        self.check_state()?;
        let windows = self.open_windows();
        let skipped = self.check_linearizable(&windows)?;
        let excused = self.check_leases(&windows)?;
        // A snapshot file put together from several connections hashed to
        // what its sender offered (SE1308).
        let mut sent = 0;
        for id in 1..=self.cfg.nodes {
            if let Some(n) = self.node(id) {
                let st = n.stats();
                sent += st.snapshot_bytes_sent;
                if st.snapshot_files_damaged > 0 {
                    return Err(SimError::from(format!(
                        "n{id}: {} snapshot files didn't hash to their sender's",
                        st.snapshot_files_damaged
                    )));
                }
            }
        }
        let h = lock(&self.history);
        let r = lock(&self.checker.records);
        let reads = h
            .ops
            .values()
            .flatten()
            .filter(|o| matches!(o.op, RegOp::Read(_)))
            .count() as u64;
        Ok(RunStats {
            acked_writes: h.acked.len() as u64,
            unknown_writes: h.unknown,
            failed_writes: h.failed,
            reads,
            lease_reads: r.leases.values().map(|v| v.len() as u64).sum(),
            leaders: r.leaders.len() as u64,
            membership_changes: *lock(&self.changes),
            stale_snapshots_refused: r.stale_snapshots_refused,
            snapshots_resumed: r.snapshots_resumed,
            snapshot_bytes_resumed: r.snapshot_bytes_resumed,
            snapshot_bytes_sent: sent,
            open_window_lease_reads: excused,
            open_window_reads_skipped: skipped,
            thaws: r.thaws.values().map(|v| v.len() as u64).sum(),
            lease_drops: drop_counts(&r.drops),
            false_clock_drops: false_clock_drops(&r),
            thaw_fence_ms_max: thaw_fences(&r).0,
            thaws_unfenced: thaw_fences(&r).1,
            leases_after_transfers: leases_after_transfers(&r),
        })
    }

    /// SE1821's open windows, per node: (freeze, thaw, end). After a thaw a
    /// node with no counting clock may answer under a lease that ran out
    /// while it was frozen until it finds the stop (its first stopped-clock
    /// lease drop: a peer's frame that shows it, or a second clock), at most
    /// a believed lease. How soon it finds it depends on its peers' traffic
    /// (a peer it heard for a second, whose own clock didn't stop since);
    /// [`RunStats::thaw_fence_ms_max`] reports it. With a counting clock only
    /// a freeze in the node's first second (before the counter is
    /// calibrated) is open; with lease reads off, none.
    fn open_windows(&self) -> BTreeMap<NodeId, Vec<(Duration, Duration, Duration)>> {
        let mut out = BTreeMap::new();
        if !self.cfg.freezes || !self.cfg.raft.lease_reads {
            return out;
        }
        let believed = self.believed_lease();
        let r = lock(&self.checker.records);
        for (id, thaws) in &r.thaws {
            let starts = r.starts.get(id).map_or(&[][..], Vec::as_slice);
            for (freeze, thaw) in thaws {
                let started = starts.iter().rev().find(|s| *s <= freeze).copied();
                let since_start = freeze.saturating_sub(started.unwrap_or(Duration::ZERO));
                if self.cfg.counting_clock && since_start >= Duration::from_secs(1) {
                    continue;
                }
                let fenced = first_clock_drop(&r, *id, *thaw).unwrap_or(Duration::MAX);
                let end = fenced.min(*thaw + believed);
                out.entry(*id)
                    .or_insert_with(Vec::new)
                    .push((*freeze, *thaw, end));
            }
        }
        out
    }

    /// How long a lease is believed after its start, in true time: the
    /// usable lease (capped by `lease_uncounted` with no counting clock) on
    /// a clock running up to `max_rate_ppm` slow.
    fn believed_lease(&self) -> Duration {
        let mut usable = self.cfg.raft.usable_lease();
        if let Some(cap) = self.cfg.raft.lease_uncounted
            && !self.cfg.counting_clock
        {
            usable = usable.min(cap);
        }
        let ppm = u32::try_from(self.cfg.max_rate_ppm.clamp(0, 500_000)).unwrap_or(0);
        let slow = 1.0 - f64::from(ppm) / 1e6;
        Duration::from_secs_f64(usable.as_secs_f64() / slow)
    }

    /// After healing, each group's leader holds its lease again within a few
    /// heartbeats. A leader transfer that didn't move the leadership kept it
    /// off for the rest of the term before SE1990 (`sim_ddl` seed 47,994,375:
    /// every read confirmed leadership with a quorum, and the simulator's
    /// engine refused them).
    async fn lease_returns(&self, g: GroupId) -> SimResult {
        let mut last = String::new();
        for _ in 0..100 {
            if let Some((lid, leader)) = self.leader_of(g) {
                match leader.leader_barrier(g) {
                    Ok(None) => return Ok(()),
                    other => {
                        last = format!(
                            "n{lid} in term {:?}: {:?}",
                            leader.status(g).map(|s| s.term),
                            other.map(|slot| slot.map(|_| "asks a quorum"))
                        );
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        Err(format!("group {g}: no leader holds its lease 10 s after healing ({last})").into())
    }

    async fn final_read(&self, g: GroupId, key: u64) -> SimResult {
        for _ in 0..200 {
            if let Some((_, leader)) = self.leader_of(g) {
                let call = self.now();
                if let Ok(slot) = leader.read(g, toy::get(key))
                    && let Ok(Ok(a)) =
                        tokio::time::timeout(Duration::from_secs(3), slot.wait_async()).await
                {
                    let ret = self.now();
                    lock(&self.history)
                        .ops
                        .entry((g, key))
                        .or_default()
                        .push(Op {
                            call,
                            ret: Some(ret),
                            op: RegOp::Read(toy::value(&a)),
                        });
                    return Ok(());
                }
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        Err(format!("group {g} has no leader that answers reads after healing").into())
    }

    /// Waits until every replica in the leader's configuration holds the
    /// leader's state at its commit index.
    async fn converge(&self, g: GroupId) -> SimResult {
        let mut last = String::new();
        for _ in 0..300 {
            if let Some((lid, leader)) = self.leader_of(g)
                && let Some(st) = leader.status(g)
            {
                let members: BTreeSet<NodeId> =
                    st.voters.iter().chain(&st.learners).copied().collect();
                // (applied index, registers): the dump's own header counts
                // data entries only and differs after a snapshot.
                let state = |n: &RaftNode| {
                    n.query_local(g, &toy::dump())
                        .and_then(|(a, d)| KvMachine::decode(&d).map(|m| (a, m.data().clone())))
                };
                let want = state(&leader);
                let mut ok = want.as_ref().is_some_and(|(a, _)| *a == st.committed);
                for id in &members {
                    let got = self.node(*id).and_then(|n| state(&n));
                    if got != want {
                        ok = false;
                        last = format!(
                            "n{id} at {:?}, leader n{lid} at {:?}",
                            got.as_ref().map(|g| g.0),
                            want.as_ref().map(|w| w.0)
                        );
                    }
                }
                if ok {
                    return Ok(());
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let detail = self.divergence(g);
        self.world.record(format!("raft g{g} divergence: {detail}"));
        Err(format!("group {g}'s replicas did not converge: {last}; {detail}").into())
    }

    /// For a failed [`RaftCluster::converge`]: each node's registers that
    /// differ from the leader's, and where each differing value sits in
    /// that node's log (index, term), when the log still holds it.
    #[allow(clippy::too_many_lines, clippy::many_single_char_names)] // a report, part by part
    fn divergence(&self, g: GroupId) -> String {
        use std::fmt::Write as _;
        let Some((lid, leader)) = self.leader_of(g) else {
            return "no leader".into();
        };
        let state = |n: &RaftNode| {
            n.query_local(g, &toy::dump())
                .and_then(|(a, d)| KvMachine::decode(&d).map(|m| (a, m.data().clone())))
        };
        let where_in = |n: &RaftNode, v: u64| -> String {
            let first = n.log_first_index(g).unwrap_or(0);
            let last = n.status(g).map_or(0, |s| s.last_index);
            let es = n.log_entries(g, first.max(1), last + 1).unwrap_or_default();
            es.iter()
                .filter(|e| {
                    e.data.len() == 17 && e.data[0] == b'P' && e.data[9..17] == v.to_le_bytes()
                })
                .map(|e| format!("{}@t{}", e.index, e.term))
                .collect::<Vec<_>>()
                .join(",")
        };
        let Some((la, ld)) = state(&leader) else {
            return format!("leader n{lid} has no state");
        };
        let mut out = format!("leader n{lid} applied {la}");
        for id in 1..=self.cfg.nodes {
            let Some(n) = self.node(id) else { continue };
            let st = n.status(g);
            let Some((a, d)) = state(&n) else { continue };
            let _ = write!(
                out,
                " | n{id} applied {a} first {:?} status {:?}",
                n.log_first_index(g),
                st.map(|s| (
                    s.term,
                    s.committed,
                    s.applied,
                    s.last_index,
                    s.voters,
                    s.learners
                ))
            );
            if d == ld {
                continue;
            }
            let keys: BTreeSet<&u64> = d.keys().chain(ld.keys()).collect();
            for k in keys {
                let mine = d.get(k).cloned().unwrap_or_default();
                let theirs = ld.get(k).cloned().unwrap_or_default();
                if mine == theirs {
                    continue;
                }
                let only_mine: Vec<u64> = mine
                    .iter()
                    .filter(|v| !theirs.contains(v))
                    .copied()
                    .collect();
                let only_leader: Vec<u64> = theirs
                    .iter()
                    .filter(|v| !mine.contains(v))
                    .copied()
                    .collect();
                let _ = write!(
                    out,
                    " key {k}: len {} vs leader {}; only here {:?} (here {}, leader {}); only on leader {:?} (here {}, leader {})",
                    mine.len(),
                    theirs.len(),
                    only_mine,
                    only_mine
                        .iter()
                        .map(|v| where_in(&n, *v))
                        .collect::<Vec<_>>()
                        .join(";"),
                    only_mine
                        .iter()
                        .map(|v| where_in(&leader, *v))
                        .collect::<Vec<_>>()
                        .join(";"),
                    only_leader,
                    only_leader
                        .iter()
                        .map(|v| where_in(&n, *v))
                        .collect::<Vec<_>>()
                        .join(";"),
                    only_leader
                        .iter()
                        .map(|v| where_in(&leader, *v))
                        .collect::<Vec<_>>()
                        .join(";"),
                );
                if only_mine.is_empty() && only_leader.is_empty() {
                    let _ = write!(out, " (order differs: here {mine:?}, leader {theirs:?})");
                }
                if std::env::var_os("SPRIG_SIM_APPLY_TRACE").is_some() {
                    let short = |v: &u64| format!("c{}:{}", v >> 40, v & ((1 << 40) - 1));
                    let log_of = |n: &RaftNode| -> String {
                        let first = n.log_first_index(g).unwrap_or(0);
                        let last = n.status(g).map_or(0, |s| s.last_index);
                        n.log_entries(g, first.max(1), last + 1)
                            .unwrap_or_default()
                            .iter()
                            .map(|e| {
                                let v = (e.data.len() == 17 && e.data[0] == b'P').then(|| {
                                    let key = u64::from_le_bytes(
                                        e.data[1..9].try_into().unwrap_or([0; 8]),
                                    );
                                    let val = u64::from_le_bytes(
                                        e.data[9..17].try_into().unwrap_or([0; 8]),
                                    );
                                    format!("k{key}={}", short(&val))
                                });
                                format!(
                                    "{}@t{}:{}",
                                    e.index,
                                    e.term,
                                    v.unwrap_or_else(|| "-".into())
                                )
                            })
                            .collect::<Vec<_>>()
                            .join(" ")
                    };
                    let _ = write!(
                        out,
                        "\n   here history {:?}\n   leader history {:?}\n   here log {}\n   leader log {}",
                        mine.iter().map(short).collect::<Vec<_>>(),
                        theirs.iter().map(short).collect::<Vec<_>>(),
                        log_of(&n),
                        log_of(&leader)
                    );
                }
            }
        }
        out
    }

    fn final_state(&self, g: GroupId) -> Option<KvMachine> {
        let (_, leader) = self.leader_of(g)?;
        let (_, d) = leader.query_local(g, &toy::dump())?;
        KvMachine::decode(&d)
    }

    fn check_state(&self) -> SimResult {
        let h = lock(&self.history);
        let mut states = BTreeMap::new();
        for g in 1..=self.cfg.groups {
            let s = self
                .final_state(g)
                .ok_or_else(|| format!("group {g} has no state to check"))?;
            for (k, vs) in s.data() {
                let distinct: BTreeSet<&u64> = vs.iter().collect();
                if distinct.len() != vs.len() {
                    return Err(format!("group {g} key {k}: a write applied twice: {vs:?}").into());
                }
            }
            states.insert(g, s);
        }
        for (g, k, v) in &h.acked {
            let present = states[g].data().get(k).is_some_and(|vs| vs.contains(v));
            if !present {
                return Err(format!("acknowledged write {v} to group {g} key {k} was lost").into());
            }
        }
        Ok(())
    }

    /// Every register's history is linearizable, leaving out the reads
    /// asked of a node inside one of SE1821's open windows (their lease
    /// reads are checked by [`RaftCluster::check_leases`]). Returns how many
    /// were left out.
    fn check_linearizable(
        &self,
        windows: &BTreeMap<NodeId, Vec<(Duration, Duration, Duration)>>,
    ) -> Result<u64, SimError> {
        let h = lock(&self.history);
        let open: BTreeSet<((GroupId, u64), u64)> = h
            .read_nodes
            .iter()
            .filter(|(_, call, n)| {
                let at = Duration::from_nanos(*call);
                windows
                    .get(n)
                    .is_some_and(|w| w.iter().any(|(_, thaw, end)| *thaw <= at && at <= *end))
            })
            .map(|(gk, call, _)| (*gk, *call))
            .collect();
        for ((g, k), ops) in &h.ops {
            let kept: Vec<Op> = ops
                .iter()
                .filter(|o| !(matches!(o.op, RegOp::Read(_)) && open.contains(&((*g, *k), o.call))))
                .copied()
                .collect();
            linearize::check_register(&kept, linearize::MAX_STEPS)
                .map_err(|e| format!("group {g} key {k}: {e}"))?;
        }
        Ok(open.len() as u64)
    }

    /// No lease is used past its end or after it ended, and no two leases
    /// of different terms overlap, in true time. A use past its end inside
    /// one of SE1821's open windows on its node, of a lease started before
    /// that node's freeze, is what SE1821 leaves open: counted, not failed.
    /// Returns that count.
    fn check_leases(
        &self,
        windows: &BTreeMap<NodeId, Vec<(Duration, Duration, Duration)>>,
    ) -> Result<u64, SimError> {
        let r = lock(&self.checker.records);
        if r.unmapped_leases > 0 {
            return Err(format!("{} lease reads had no true time", r.unmapped_leases).into());
        }
        let believed = self.believed_lease();
        let open = |u: &LeaseUse| {
            windows.get(&u.node).is_some_and(|w| {
                w.iter()
                    .any(|(freeze, thaw, end)| u.start < *freeze && *thaw <= u.at && u.at <= *end)
            })
        };
        let mut excused = 0u64;
        for (g, uses) in &r.leases {
            // Per term: the earliest start and the latest believed end. A
            // lease ends early when its leader starts a transfer or steps
            // down; no read may use it after that. One started after such
            // an end (a transfer that didn't move the leadership, SE1990)
            // runs until the next.
            let mut terms: BTreeMap<u64, (Duration, Duration, NodeId)> = BTreeMap::new();
            for u in uses {
                let end = r
                    .lease_ends
                    .get(&(*g, u.term))
                    .and_then(|ends| ends.iter().filter(|e| **e >= u.start).min().copied());
                if let Some(end) = end
                    && u.at > end
                {
                    return Err(format!(
                        "group {g}: n{} used its term {} lease at {:?}, after it ended at {end:?}",
                        u.node, u.term, u.at
                    )
                    .into());
                }
                let until = end.map_or(u.start + believed, |e| e.min(u.start + believed));
                let e = terms.entry(u.term).or_insert((u.start, until, u.node));
                e.0 = e.0.min(u.start);
                e.1 = e.1.max(until);
                if u.at > u.start + believed && open(u) {
                    excused += 1;
                    self.world.record(format!(
                        "raft g{g} n{} open-window lease read: term {} at {:?}, past its end {:?}",
                        u.node,
                        u.term,
                        u.at,
                        u.start + believed
                    ));
                } else if u.at > u.start + believed {
                    self.world.record(explain_window(&r, u.node, u.at));
                    return Err(format!(
                        "group {g}: n{} used a lease of term {} at {:?}, past its end {:?}",
                        u.node,
                        u.term,
                        u.at,
                        u.start + believed
                    )
                    .into());
                }
                if e.2 != u.node {
                    return Err(
                        format!("group {g}: two nodes held leases in term {}", u.term).into(),
                    );
                }
            }
            let terms: Vec<(u64, (Duration, Duration, NodeId))> = terms.into_iter().collect();
            for w in terms.windows(2) {
                let (t1, (_, end1, n1)) = w[0];
                let (t2, (start2, _, n2)) = w[1];
                if end1 > start2 {
                    return Err(format!(
                        "group {g}: leases overlap: n{n1} term {t1} believed until {end1:?}, \
                         n{n2} term {t2} from {start2:?}"
                    )
                    .into());
                }
            }
        }
        Ok(excused)
    }
}

/// Group terms with a lease use that started after the term's lease was
/// given up once (a transfer that didn't move the leadership, SE1990).
fn leases_after_transfers(r: &Records) -> u64 {
    let mut terms = BTreeSet::new();
    for (g, uses) in &r.leases {
        for u in uses {
            if r.lease_ends
                .get(&(*g, u.term))
                .is_some_and(|ends| ends.iter().any(|e| *e < u.start))
            {
                terms.insert((*g, u.term));
            }
        }
    }
    terms.len() as u64
}

/// Lease drops by cause, in `RunStats::lease_drops` order.
fn drop_counts(drops: &[(NodeId, &'static str, Duration)]) -> [u64; 5] {
    let mut out = [0u64; 5];
    for (_, cause, _) in drops {
        let i = match *cause {
            "peer_offset" => 0,
            "higher_term" => 1,
            "tsc" => 2,
            "boottime" => 3,
            _ => 4,
        };
        out[i] += 1;
    }
    out
}

/// Stopped-clock drops on a node that hadn't thawed in the 2 s before.
fn false_clock_drops(r: &Records) -> u64 {
    let recent = Duration::from_secs(2);
    r.drops
        .iter()
        .filter(|(n, cause, t)| {
            *cause != "higher_term"
                && !r.thaws.get(n).is_some_and(|v| {
                    v.iter()
                        .any(|(freeze, thaw)| *freeze <= *t && *t <= *thaw + recent)
                })
        })
        .count() as u64
}

/// For a failed lease check: `n`'s freezes, and the frames delivered to it
/// in the second before `at` (true time, sender) (SE1821).
fn explain_window(r: &Records, n: NodeId, at: Duration) -> String {
    let thaws = r.thaws.get(&n).cloned().unwrap_or_default();
    let starts = r.starts.get(&n).cloned().unwrap_or_default();
    let recent: Vec<String> = r
        .deliveries
        .get(&n)
        .map(|v| {
            v.iter()
                .filter(|(t, _)| *t <= at && at.saturating_sub(*t) <= Duration::from_secs(1))
                .map(|(t, f)| format!("{t:?}<-n{f}"))
                .collect()
        })
        .unwrap_or_default();
    format!(
        "lease window n{n}: freezes {thaws:?} starts {starts:?}; delivered before {at:?}: {recent:?}"
    )
}

/// `n`'s first stopped-clock lease drop at or after `t` (true time).
fn first_clock_drop(r: &Records, n: NodeId, t: Duration) -> Option<Duration> {
    r.drops
        .iter()
        .filter(|(m, cause, at)| *m == n && *cause != "higher_term" && *at >= t)
        .map(|(_, _, at)| *at)
        .min()
}

/// Per thaw, how long the node took to find its stop (its first
/// stopped-clock drop after the thaw, within 5 s): the largest, in ms, and
/// how many thaws had none within 5 s.
fn thaw_fences(r: &Records) -> (u64, u64) {
    let (mut max, mut none) = (0u64, 0u64);
    for (n, thaws) in &r.thaws {
        for (_, thaw) in thaws {
            match first_clock_drop(r, *n, *thaw)
                .filter(|t| t.saturating_sub(*thaw) <= Duration::from_secs(5))
            {
                Some(t) => {
                    max = max.max(u64::try_from(t.saturating_sub(*thaw).as_millis()).unwrap_or(0));
                }
                None => none += 1,
            }
        }
    }
    (max, none)
}
