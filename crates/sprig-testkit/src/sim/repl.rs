//! Replicated units in the simulator: three engine nodes, each running the
//! real engine (in-memory store, a fresh one per incarnation) committing
//! its tenant units through the real `sprig-raft` driver, with the node's
//! own simulated Raft disk ([`MemLogStore`]: a crash loses unsynced writes),
//! clock and network endpoint. Each tenant unit has the three nodes as
//! voters.
//!
//! Clients run bank transfers between accounts of each tenant (each
//! transfer one transaction on the unit's leader) and insert rows with
//! unique keys, while the fault plan kills nodes (they restart and rebuild
//! their store from the Raft log), partitions them, cuts links one way,
//! slows and drops messages, pauses nodes and skews clocks. Checked:
//!
//! - **consistent cuts within a unit:** at random moments a reader takes
//!   one read view on a replica (the leader, or a follower) and sums the
//!   tenant's accounts: the sum never changes;
//! - **every acknowledged commit survives** the faults (at most a minority
//!   is down at a time): after healing, every acknowledged row is on every
//!   replica;
//! - **replicas converge:** each unit's replicas end with equal checksums,
//!   and the account totals hold on every one.
//!
//! Learners ([`ReplSimConfig::learners`], none by default): nodes that hold
//! every unit without voting, added by the unit's leader as read copies and
//! standbys are. Every check above covers them too: cuts read on them, every
//! acknowledged row present on them, their checksums equal to the voters'.
//! `sim::dc` places voters and learners in simulated data centres.
//!
//! DC permits ([`ReplSimConfig::permits`], none by default; SE2104): each
//! node holds a `PermitHolder` renewing from the sources the hook names,
//! linked to a [`WriteFence`] set on its Raft node, as a gateway across
//! data centres does; every acknowledged commit is then reported to the
//! hook's [`PermitHook::on_ack`] with the node that committed it.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use sprig_common::dcfence::WriteFence;
use sprig_common::time::Clock;
use sprig_engine::keys::{KeyPrefix, kind};
use sprig_engine::log::{SimDisk, SyncMode};
use sprig_engine::txn::hlc::CommonClock;
use sprig_engine::txn::{LockRequest, Locked, TxnOptions};
use sprig_engine::{Engine, EngineClock, EngineConfig, StoreKind, UnitId};
use sprig_raft::{
    ConfChangeSingle, ConfChangeType, ConfChangeV2, EngineNode, EngineNodeOptions, MemLogStore,
    NodeId, RaftConfig, Transport,
};

use sprig_meta::permit::{PermitHolder, PermitSource};

use super::raft::{RaftCluster, RaftSimConfig, TrueClock, name};
use super::{FaultPlan, SimNet, SimResult, SimRng, World};
use crate::faults::Node;

/// The simulated cluster's shape and workload.
#[derive(Debug, Clone)]
pub struct ReplSimConfig {
    /// Nodes, ids 1..N: every unit's voters (`raft.static_voters`) and
    /// its learners ([`ReplSimConfig::learners`]).
    pub nodes: u64,
    /// Tenants, each its own unit.
    pub tenants: u64,
    /// Accounts per tenant.
    pub accounts: u64,
    /// Client tasks.
    pub clients: u64,
    /// How long clients run.
    pub workload: Duration,
    /// Faults in the plan.
    pub faults: usize,
    /// Raft timings.
    pub raft: RaftConfig,
    /// Nodes that hold every unit as learners, never voting: the unit's
    /// leader adds them (as it adds read copies and standbys). Empty: every
    /// node is a voter.
    pub learners: Vec<NodeId>,
    /// DC permits at every node (see the module docs); `None`: no fence.
    pub permits: Option<PermitHook>,
    /// Each node's clock has a cycle counter that keeps counting while the
    /// node is frozen (an x86 TSC on a plain KVM stop: SE1821).
    pub counting_clock: bool,
    /// Per unit, the learners its leader adds (a standby planner's choice,
    /// SE2102), asked again as the run goes; `None`: [`Self::learners`] for
    /// every unit.
    pub unit_learners: Option<UnitLearners>,
}

/// [`ReplSimConfig::unit_learners`]: the learners a unit should have now.
#[derive(Clone)]
pub struct UnitLearners(pub Arc<dyn Fn(UnitId) -> Vec<NodeId> + Send + Sync>);

impl std::fmt::Debug for UnitLearners {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("UnitLearners")
    }
}

/// A node's DC and the permit sources its holder renews from.
pub type PermitSources = Arc<dyn Fn(NodeId) -> (String, Vec<Arc<dyn PermitSource>>) + Send + Sync>;

/// Hears of each acknowledged commit, with the node that committed it.
pub type AckHook = Arc<dyn Fn(NodeId) -> futures::future::BoxFuture<'static, ()> + Send + Sync>;

/// What the nodes' permit holders renew from, and who hears of each
/// acknowledged commit (SE2104).
#[derive(Clone)]
pub struct PermitHook {
    /// A node's DC and the sources its holder renews from.
    pub sources: PermitSources,
    /// Called as a commit on node `id` is acknowledged, before the client
    /// counts it.
    pub on_ack: AckHook,
}

impl std::fmt::Debug for PermitHook {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PermitHook").finish_non_exhaustive()
    }
}

impl Default for ReplSimConfig {
    fn default() -> Self {
        Self {
            nodes: 3,
            tenants: 2,
            accounts: 6,
            clients: 4,
            workload: Duration::from_secs(20),
            faults: 6,
            raft: RaftConfig {
                static_voters: vec![1, 2, 3],
                ..RaftConfig::default()
            },
            learners: Vec::new(),
            permits: None,
            counting_clock: false,
            unit_learners: None,
        }
    }
}

/// What a run did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ReplRunStats {
    /// Transfers acknowledged.
    pub transfers: u64,
    /// Rows acknowledged (each checked on every replica at the end).
    pub rows: u64,
    /// Commits refused or with an unknown outcome.
    pub failed: u64,
    /// Read views summed during the run (each a consistent cut).
    pub cuts: u64,
    /// Of those, on a replica that wasn't leading the unit.
    pub follower_cuts: u64,
    /// Of those, on a learner.
    pub learner_cuts: u64,
    /// Learners added to units by their leaders.
    pub learners_added: u64,
}

const START: i64 = 1000;

fn key(tenant: u64, object: u32, id: u64) -> Vec<u8> {
    let mut k = KeyPrefix {
        tenant,
        shard: 0,
        object,
        kind: kind::PRIMARY,
        index: 0,
    }
    .to_vec();
    k.extend_from_slice(&id.to_be_bytes());
    k
}

fn account(tenant: u64, i: u64) -> Vec<u8> {
    key(tenant, 1, i)
}

fn row(tenant: u64, id: u64) -> Vec<u8> {
    key(tenant, 2, id)
}

fn tenant_of(i: u64) -> u64 {
    // Away from tenant ids other suites use in one process.
    7_000 + i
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

struct Member {
    id: NodeId,
    disk: Arc<MemLogStore>,
    clock: Arc<TrueClock>,
    dir: PathBuf,
    current: Mutex<Option<(Engine, Arc<EngineNode>)>>,
    /// The current incarnation's DC write fence, with permits on.
    fence: Mutex<Option<Arc<WriteFence>>>,
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Closes the node when its process stops (a crash drops the future).
struct CloseOnDrop(Arc<EngineNode>, Arc<Member>);

impl Drop for CloseOnDrop {
    fn drop(&mut self) {
        self.0.close();
        *lock(&self.1.current) = None;
    }
}

/// A simulated cluster of replicated engine nodes.
pub struct ReplCluster {
    world: World,
    cfg: ReplSimConfig,
    members: Vec<Arc<Member>>,
    stats: Mutex<ReplRunStats>,
    /// Acknowledged rows: (tenant, id).
    acked: Mutex<Vec<(u64, u64)>>,
}

impl std::fmt::Debug for ReplCluster {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReplCluster").finish_non_exhaustive()
    }
}

impl ReplCluster {
    /// A fault plan for this cluster (the Raft simulator's: kills with
    /// restarts, partitions, one-way cuts, slow lossy links, pauses, clock
    /// skew).
    #[must_use]
    pub fn plan(rng: &SimRng, cfg: &ReplSimConfig) -> FaultPlan {
        RaftCluster::plan(
            rng,
            &RaftSimConfig {
                nodes: cfg.nodes,
                voters: cfg.nodes,
                workload: cfg.workload,
                faults: cfg.faults,
                ..RaftSimConfig::default()
            },
        )
    }

    /// Starts every node under the world's supervisor.
    #[must_use]
    pub fn start(world: &World, cfg: ReplSimConfig) -> Arc<Self> {
        // Runs started in this process: suites running at once in one
        // process may run the same seed (dc_fence and dc_fence_counting
        // store the same regression seed), and each run needs a directory
        // of its own (as SE2142 did for the engine simulation).
        static RUNS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let origin = tokio::time::Instant::now();
        let base = std::env::temp_dir().join(format!(
            "sprig-sim-repl-{}-{}-{}",
            std::process::id(),
            world.seed(),
            RUNS.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&base);
        let members = (1..=cfg.nodes)
            .map(|id| {
                Arc::new(Member {
                    id,
                    disk: MemLogStore::new(),
                    clock: Arc::new(
                        TrueClock::new(world.clock(&name(id)), origin).counting(cfg.counting_clock),
                    ),
                    dir: base.join(format!("n{id}")),
                    current: Mutex::new(None),
                    fence: Mutex::new(None),
                })
            })
            .collect();
        let c = Arc::new(Self {
            world: world.clone(),
            cfg,
            members,
            stats: Mutex::new(ReplRunStats::default()),
            acked: Mutex::new(Vec::new()),
        });
        for m in &c.members {
            c.spawn_member(m);
        }
        c
    }

    fn spawn_member(&self, m: &Arc<Member>) {
        let m = Arc::clone(m);
        let raft = self.cfg.raft.clone();
        let permits = self.cfg.permits.clone();
        self.world.spawn_node(&name(m.id), move |ctx| {
            let m = Arc::clone(&m);
            let raft = raft.clone();
            let permits = permits.clone();
            async move {
                if ctx.incarnation > 0 {
                    let loss = m
                        .disk
                        .crash(ctx.world.seed() ^ (m.id << 32) ^ ctx.incarnation);
                    ctx.world.record(format!(
                        "repl n{} disk crash: {} unsynced batches lost, {} kept",
                        m.id, loss.unsynced, loss.kept
                    ));
                }
                // The store is in memory: each incarnation starts empty and
                // rebuilds from the Raft log (never trimmed here).
                let mut c = EngineConfig::new(m.dir.join(format!("i{}", ctx.incarnation)));
                c.store = StoreKind::Mem;
                c.checkpoint_interval = Duration::ZERO;
                c.log.sync = SyncMode::Off;
                c.log.manual = true;
                c.log.sim = Some(SimDisk::new());
                c.budget.engine_mb = 32;
                c.replicated = true;
                c.clock = Some(EngineClock(Arc::new(CommonClock(
                    ctx.world.clock(&name(m.id)),
                ))));
                let engine = match Engine::open(c) {
                    Ok(e) => e,
                    Err(e) => {
                        ctx.world
                            .fail(format!("n{} engine failed to open: {e}", m.id));
                        return;
                    }
                };
                let en = match EngineNode::open(
                    &engine,
                    EngineNodeOptions {
                        id: m.id,
                        config: raft,
                        store: Arc::clone(&m.disk) as Arc<dyn sprig_raft::LogStore>,
                        transport: Arc::new(SimTransport {
                            net: ctx.world.net().clone(),
                            from: ctx.node.clone(),
                        }),
                        clock: Arc::clone(&m.clock) as Arc<dyn Clock>,
                        seed: ctx.world.seed() ^ ctx.incarnation.wrapping_mul(0x9e37),
                        observer: None,
                        inline_roles: true,
                    },
                ) {
                    Ok(n) => Arc::new(n),
                    Err(e) => {
                        ctx.world
                            .fail(format!("n{} raft failed to open: {e}", m.id));
                        return;
                    }
                };
                // A new process: a new holder with no permit until it renews.
                let holder = permits.as_ref().map(|p| {
                    let (dc, sources) = (p.sources)(m.id);
                    let clock = Arc::clone(&m.clock) as Arc<dyn Clock>;
                    let fence = Arc::new(WriteFence::new(dc, Arc::clone(&clock)));
                    fence.set_enforcing(true);
                    let h = Arc::new(PermitHolder::new(format!("n{}", m.id), "gateway", clock));
                    h.link_fence(Arc::clone(&fence));
                    en.node().set_write_fence(Arc::clone(&fence));
                    *lock(&m.fence) = Some(fence);
                    (h, sources)
                });
                *lock(&m.current) = Some((engine, Arc::clone(&en)));
                let node = en.node().clone();
                let _close = CloseOnDrop(en, Arc::clone(&m));
                let renew = async move {
                    match holder {
                        Some((h, sources)) => h.run(sources, Duration::from_secs(1)).await,
                        None => std::future::pending().await,
                    }
                };
                let mut ep = ctx.world.net().endpoint(&ctx.node);
                let rx = node.clone();
                let recv = async move {
                    while let Some(env) = ep.recv().await {
                        rx.deliver(env.payload);
                    }
                };
                tokio::select! {
                    biased;
                    () = node.run() => {}
                    () = recv => {}
                    () = renew => {}
                }
            }
        });
    }

    /// Node `id`'s engine while the node runs.
    #[must_use]
    pub fn engine(&self, id: NodeId) -> Option<Engine> {
        let m = self
            .members
            .get(usize::try_from(id).ok()?.checked_sub(1)?)?;
        if self.world.net().state(&name(id)) != super::NodeState::Running {
            return None;
        }
        lock(&m.current).as_ref().map(|(e, _)| e.clone())
    }

    /// Node `id`'s Raft node while its current incarnation is open, in
    /// whatever network state (read-only probes: learner lag, SE2103).
    #[must_use]
    pub fn raft_node(&self, id: NodeId) -> Option<sprig_raft::Node> {
        let m = self
            .members
            .get(usize::try_from(id).ok()?.checked_sub(1)?)?;
        lock(&m.current).as_ref().map(|(_, n)| n.node().clone())
    }

    /// Node `id`'s clock, which maps each of its readings to true time.
    #[must_use]
    pub fn true_clock(&self, id: NodeId) -> Option<Arc<TrueClock>> {
        let m = self
            .members
            .get(usize::try_from(id).ok()?.checked_sub(1)?)?;
        Some(Arc::clone(&m.clock))
    }

    /// A running node that leads `unit` for its engine, highest epoch
    /// (term) first.
    fn leader(&self, unit: UnitId) -> Option<Engine> {
        self.leader_id(unit).map(|(_, e)| e)
    }

    /// [`Self::leader`] with its node id.
    fn leader_id(&self, unit: UnitId) -> Option<(NodeId, Engine)> {
        (1..=self.cfg.nodes)
            .filter_map(|id| self.engine(id).map(|e| (id, e)))
            .filter(|(_, e)| e.leader_epoch(unit) > 0)
            .max_by_key(|(_, e)| e.leader_epoch(unit))
    }

    /// Node `id`'s current DC write fence, with permits on.
    #[must_use]
    pub fn fence(&self, id: NodeId) -> Option<Arc<WriteFence>> {
        let m = self
            .members
            .get(usize::try_from(id).ok()?.checked_sub(1)?)?;
        lock(&m.fence).clone()
    }

    /// The Raft node of a running member that leads `unit`, highest epoch
    /// first.
    fn leader_node(&self, unit: UnitId) -> Option<sprig_raft::Node> {
        self.members
            .iter()
            .filter(|m| self.world.net().state(&name(m.id)) == super::NodeState::Running)
            .filter_map(|m| {
                lock(&m.current)
                    .as_ref()
                    .map(|(e, n)| (e.leader_epoch(unit), n.node().clone()))
            })
            .filter(|(epoch, _)| *epoch > 0)
            .max_by_key(|(epoch, _)| *epoch)
            .map(|(_, n)| n)
    }

    /// `unit`'s voters, learners and committed index, as its leader (the
    /// running member with the highest epoch) has them; `None` with no
    /// leader now.
    #[must_use]
    pub fn unit_members(&self, unit: UnitId) -> Option<(Vec<NodeId>, Vec<NodeId>, u64)> {
        let node = self.leader_node(unit)?;
        let st = node.status(unit.0)?;
        Some((st.voters, st.learners, node.committed(unit.0)))
    }

    /// The index `unit`'s replica on node `id` applied, if it runs and
    /// holds one.
    #[must_use]
    pub fn applied_on(&self, id: NodeId, unit: UnitId) -> Option<u64> {
        if self.world.net().state(&name(id)) != super::NodeState::Running {
            return None;
        }
        let m = self.members.iter().find(|m| m.id == id)?;
        lock(&m.current)
            .as_ref()
            .and_then(|(_, n)| n.node().status(unit.0).map(|st| st.applied))
    }

    /// Asks `unit`'s leader to add the first configured learner it lacks
    /// (one change at a time, as the gateway's read-copy loop does).
    fn add_learners(&self, unit: UnitId) {
        let wanted = match &self.cfg.unit_learners {
            Some(f) => (f.0)(unit),
            None => self.cfg.learners.clone(),
        };
        if wanted.is_empty() {
            return;
        }
        let Some(node) = self.leader_node(unit) else {
            return;
        };
        let Some(st) = node.status(unit.0) else {
            return;
        };
        if !st.voters_outgoing.is_empty() {
            return;
        }
        let Some(add) = wanted
            .iter()
            .copied()
            .find(|l| !st.learners.contains(l) && !st.voters.contains(l))
        else {
            return;
        };
        let mut one = ConfChangeSingle::default();
        one.set_change_type(ConfChangeType::AddLearnerNode);
        one.node_id = add;
        let mut cc = ConfChangeV2::default();
        cc.mut_changes().push(one);
        if node.change_membership(unit.0, cc).is_ok() {
            lock(&self.stats).learners_added += 1;
            self.world
                .record(format!("repl unit {} add learner n{add}", unit.0));
        }
    }

    /// Keeps every unit's learners in place until `deadline`.
    async fn keep_learners(&self, deadline: tokio::time::Instant) {
        while tokio::time::Instant::now() < deadline {
            for i in 0..self.cfg.tenants {
                self.add_learners(Engine::unit_of_tenant(tenant_of(i)));
            }
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
    }

    /// Writes the starting balances once (retrying across leaders).
    async fn init(&self, tenant: u64) {
        let unit = Engine::unit_of_tenant(tenant);
        loop {
            if let Some(e) = self.leader(unit) {
                let done = async {
                    let mut t = e.begin(TxnOptions::default()).ok()?;
                    if let Ok(Locked::Row(Some(_))) = t
                        .lock_get(&key(tenant, 3, 0).into(), LockRequest::for_update())
                        .await
                    {
                        t.rollback();
                        return Some(());
                    }
                    for i in 0..self.cfg.accounts {
                        t.put(account(tenant, i), START.to_be_bytes().to_vec())
                            .ok()?;
                    }
                    t.put(key(tenant, 3, 0), b"1".to_vec()).ok()?;
                    t.commit().ok()?.wait_async().await.ok()
                };
                if done.await.is_some() {
                    self.world
                        .record(format!("repl tenant {tenant} initialised"));
                    return;
                }
            } else {
                // A unit nobody wrote yet starts on first use, on a voter: a
                // learner isn't one of the unit's static voters, and one that
                // started the group itself would campaign in it (seeds
                // 7000269, 14000059 and 21000118 of dc_learners, with DC a
                // frozen while the units started).
                for id in (1..=self.cfg.nodes).filter(|id| !self.cfg.learners.contains(id)) {
                    if let Some(e) = self.engine(id) {
                        let Ok(mut t) = e.begin(TxnOptions::default()) else {
                            continue;
                        };
                        let _ = t.put(key(tenant, 3, 1), b"x".to_vec());
                        let _ = t.commit();
                        break;
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Runs the clients and the readers for `cfg.workload`.
    pub async fn run_workload(self: &Arc<Self>) {
        for i in 0..self.cfg.tenants {
            self.init(tenant_of(i)).await;
        }
        let deadline = tokio::time::Instant::now() + self.cfg.workload;
        let mut tasks = Vec::new();
        for cid in 0..self.cfg.clients {
            let me = Arc::clone(self);
            tasks.push(self.world.spawn(&format!("repl client {cid}"), async move {
                me.client(cid, deadline).await;
            }));
        }
        let me = Arc::clone(self);
        tasks.push(
            self.world
                .spawn("repl reader", async move { me.reader(deadline).await }),
        );
        if !self.cfg.learners.is_empty() || self.cfg.unit_learners.is_some() {
            let me = Arc::clone(self);
            tasks.push(self.world.spawn("repl learners", async move {
                me.keep_learners(deadline).await;
            }));
        }
        for t in tasks {
            let _ = t.await;
        }
    }

    async fn client(&self, cid: u64, deadline: tokio::time::Instant) {
        let rng = self.world.rng().fork();
        let mut n = 0u64;
        while tokio::time::Instant::now() < deadline {
            tokio::time::sleep(rng.duration(Duration::from_millis(5), Duration::from_millis(60)))
                .await;
            let tenant = tenant_of(rng.below(self.cfg.tenants));
            let unit = Engine::unit_of_tenant(tenant);
            let Some((leader, e)) = self.leader_id(unit) else {
                continue;
            };
            let from = rng.below(self.cfg.accounts);
            let to = (from + 1 + rng.below(self.cfg.accounts - 1)) % self.cfg.accounts;
            let amount = 1 + i64::try_from(rng.below(9)).unwrap_or(0);
            n += 1;
            let id = cid * 1_000_000 + n;
            let res = async {
                let mut t = e.begin(TxnOptions::default())?;
                let mut bal = [0i64; 2];
                for (j, a) in [from, to].into_iter().enumerate() {
                    bal[j] = match t
                        .lock_get(&account(tenant, a).into(), LockRequest::for_update())
                        .await?
                    {
                        Locked::Row(Some(v)) => {
                            i64::from_be_bytes(v.as_ref().try_into().map_err(|_| {
                                sprig_common::SprigError::internal("a corrupt balance")
                            })?)
                        }
                        _ => {
                            return Err(sprig_common::SprigError::internal("a missing account"));
                        }
                    };
                }
                t.put(
                    account(tenant, from),
                    (bal[0] - amount).to_be_bytes().to_vec(),
                )?;
                t.put(
                    account(tenant, to),
                    (bal[1] + amount).to_be_bytes().to_vec(),
                )?;
                t.put(row(tenant, id), id.to_be_bytes().to_vec())?;
                t.commit()?.wait_async().await
            }
            .await;
            match res {
                Ok(()) => {
                    if let Some(p) = &self.cfg.permits {
                        (p.on_ack)(leader).await;
                    }
                    lock(&self.stats).transfers += 1;
                    lock(&self.stats).rows += 1;
                    lock(&self.acked).push((tenant, id));
                }
                Err(e) => {
                    if e.message.contains("a missing account") || e.message.contains("corrupt") {
                        self.world.fail(format!("repl client {cid}: {e}"));
                    }
                    lock(&self.stats).failed += 1;
                }
            }
        }
    }

    /// Sums a tenant's accounts in one read view on replica `e`.
    fn sum(&self, e: &Engine, tenant: u64) -> Option<i64> {
        // On a follower the view takes the unit's applied timestamp.
        let mut t = e.begin(TxnOptions::default()).ok()?;
        let mut s = 0i64;
        for i in 0..self.cfg.accounts {
            let v = t.get_snapshot(&account(tenant, i)).ok()??;
            s += i64::from_be_bytes(v.as_ref().try_into().ok()?);
        }
        t.rollback();
        Some(s)
    }

    async fn reader(&self, deadline: tokio::time::Instant) {
        let rng = self.world.rng().fork();
        let want = START * i64::try_from(self.cfg.accounts).unwrap_or(0);
        while tokio::time::Instant::now() < deadline {
            tokio::time::sleep(rng.duration(Duration::from_millis(20), Duration::from_millis(200)))
                .await;
            let tenant = tenant_of(rng.below(self.cfg.tenants));
            let id = 1 + rng.below(self.cfg.nodes);
            let Some(e) = self.engine(id) else { continue };
            // A replica that hasn't applied the starting balances yet has
            // no accounts: nothing to sum.
            if let Some(s) = self.sum(&e, tenant) {
                let mut st = lock(&self.stats);
                st.cuts += 1;
                if e.leader_epoch(Engine::unit_of_tenant(tenant)) == 0 {
                    st.follower_cuts += 1;
                }
                if self.cfg.learners.contains(&id) {
                    st.learner_cuts += 1;
                }
                if s != want {
                    self.world.fail(format!(
                        "repl: a read view on n{id} sums tenant {tenant}'s accounts to {s}, not {want}"
                    ));
                }
            }
        }
    }

    /// Removes the run's files under the temporary directory. Called once
    /// a run's checks pass; a failed run keeps them for debugging.
    pub fn cleanup(&self) {
        if let Some(m) = self.members.first()
            && let Some(base) = m.dir.parent()
        {
            let _ = std::fs::remove_dir_all(base);
        }
    }

    /// Heals everything, lets the replicas converge, and checks the end
    /// state.
    ///
    /// # Errors
    /// An invariant broke.
    pub async fn check(self: &Arc<Self>) -> Result<ReplRunStats, super::SimError> {
        self.world.heal_all().await;
        let want = START * i64::try_from(self.cfg.accounts).unwrap_or(0);
        for i in 0..self.cfg.tenants {
            let tenant = tenant_of(i);
            let unit = Engine::unit_of_tenant(tenant);
            // A commit on the current leader brings every replica to the
            // same applied index.
            self.init(tenant).await;
            // The nodes that hold the unit: every node, or with per-unit
            // learners its voters and those learners.
            let holders: Vec<NodeId> = match &self.cfg.unit_learners {
                None => (1..=self.cfg.nodes).collect(),
                Some(f) => {
                    let mut h: Vec<NodeId> = (1..=self.cfg.nodes)
                        .filter(|id| !self.cfg.learners.contains(id))
                        .collect();
                    h.extend((f.0)(unit));
                    h.sort_unstable();
                    h.dedup();
                    h
                }
            };
            let mut sums = BTreeMap::new();
            let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
            loop {
                // Learners a fault kept the leader from adding.
                self.add_learners(unit);
                sums.clear();
                for id in holders.iter().copied() {
                    if let Some(e) = self.engine(id)
                        && let Ok(c) = e.unit_checksum(unit)
                    {
                        sums.insert(id, c);
                    }
                }
                let first = sums.values().next().copied();
                if sums.len() == holders.len() && sums.values().all(|c| Some(c) == first.as_ref()) {
                    break;
                }
                if tokio::time::Instant::now() > deadline {
                    let detail = self.divergence(unit);
                    return Err(format!(
                        "repl: tenant {tenant}'s replicas didn't converge: {sums:?}{detail}"
                    )
                    .into());
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            for id in holders.iter().copied() {
                let Some(e) = self.engine(id) else { continue };
                // A replica that led before the heal may still believe it
                // leads: its reads fail retryably (39110) until it hears of
                // the new term. `sum` blocks the simulation while it waits,
                // so wait here, in simulated time, for it to step down; a
                // wrong sum fails at once.
                let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
                let s = loop {
                    let s = self.sum(&e, tenant);
                    if s.is_some() || tokio::time::Instant::now() > deadline {
                        break s;
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                };
                if s != Some(want) {
                    return Err(format!(
                        "repl: n{id} ends with tenant {tenant}'s accounts summing to {s:?}, not {want}"
                    )
                    .into());
                }
                let mut t = e
                    .begin(TxnOptions::default())
                    .map_err(|x| format!("repl: begin on n{id}: {x}"))?;
                for (tn, rid) in lock(&self.acked).iter().filter(|(tn, _)| *tn == tenant) {
                    match t.get_snapshot(&row(*tn, *rid)) {
                        Ok(Some(_)) => {}
                        other => {
                            return Err(format!(
                                "repl: acknowledged row {rid} of tenant {tn} is missing on n{id}: {other:?}"
                            )
                            .into());
                        }
                    }
                }
                t.rollback();
            }
        }
        let fails = self.world.failures();
        if let Some(f) = fails.first() {
            return Err(f.clone().into());
        }
        Ok(*lock(&self.stats))
    }
}

impl ReplCluster {
    /// For a failed convergence: the stored data entries (key, value) of
    /// `unit` that differ between each node and node 1 (first few), with
    /// each node's applied index.
    fn divergence(&self, unit: UnitId) -> String {
        use sprig_engine::store::{Cf, IterOpts};
        use std::fmt::Write as _;
        let entries = |e: &Engine| -> BTreeMap<Vec<u8>, Vec<u8>> {
            let mut out = BTreeMap::new();
            if let Ok((rs, _)) = e.unit_ranges(unit) {
                for r in rs {
                    let mut it = e.store().iter(Cf::Data, IterOpts::range(&r));
                    it.seek(&r.start);
                    while it.valid() {
                        out.insert(it.key().to_vec(), it.value().to_vec());
                        it.next();
                    }
                }
            }
            out
        };
        let hex = |k: &[u8]| -> String {
            k.iter().fold(String::new(), |mut s, b| {
                let _ = write!(s, "{b:02x}");
                s
            })
        };
        let mut out = String::new();
        let Some(base) = self.engine(1) else {
            return " (n1 down)".into();
        };
        let a = entries(&base);
        let _ = write!(
            out,
            "\n n1 applied {}",
            base.consensus().applied_index(unit)
        );
        for id in 2..=self.cfg.nodes {
            let Some(e) = self.engine(id) else { continue };
            let b = entries(&e);
            let _ = write!(
                out,
                "\n n{id} applied {}",
                e.consensus().applied_index(unit)
            );
            let mut shown = 0;
            for (k, va) in &a {
                if shown >= 8 {
                    break;
                }
                match b.get(k) {
                    Some(vb) if vb == va => {}
                    other => {
                        shown += 1;
                        let _ = write!(
                            out,
                            "\n  key {}: n1 {} n{id} {}",
                            hex(k),
                            hex(va),
                            other.map_or("-".into(), |v| hex(v))
                        );
                    }
                }
            }
            for (k, vb) in &b {
                if shown >= 8 {
                    break;
                }
                if !a.contains_key(k) {
                    shown += 1;
                    let _ = write!(out, "\n  key {}: n1 - n{id} {}", hex(k), hex(vb));
                }
            }
        }
        out
    }
}

/// One run: the workload under the plan, then the checks.
///
/// # Errors
/// An invariant broke.
pub async fn body(world: World, plan: FaultPlan, cfg: ReplSimConfig) -> SimResult {
    let c = ReplCluster::start(&world, cfg);
    let w = Arc::clone(&c);
    tokio::join!(world.run_plan(&plan), w.run_workload());
    let s = c.check().await?;
    c.cleanup();
    world.record(format!("stats {s:?}"));
    Ok(())
}
