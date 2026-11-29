//! Shards as units under deterministic simulation: a table's rows leave
//! their tenant's unit by a split, one of the new shards splits again, and
//! the two halves merge back, all while clients write and the fault plan
//! kills, partitions, slows and pauses the three nodes.
//!
//! Each node runs the real engine (in-memory store, a fresh one per
//! incarnation, rebuilt from its Raft log) over the real `sprig-raft`
//! driver, as in [`super::repl`]. The split driver plays the job runner on
//! whichever node leads each source: `Build`, the copy in slices, then the
//! fenced `Cutover`, resuming from the source's replicated state after any
//! leadership change or a crash of its own (it forgets its place at
//! random). Clients route each write by their own copy of the shard map,
//! learn a split only from the refusal a retired span gives, and retry
//! there.
//!
//! Invariants, checked once everything is healed and every replica of
//! every unit has the same checksum:
//!
//! 1. Every row's final value is its last acknowledged one (or a later
//!    write whose outcome was unknown), it is in the shard the final map
//!    routes its hash to, and in no other serving shard.
//! 2. No write reached a retired span after its cutover: every version in
//!    it is at or below the cutover's timestamp.
//! 3. At its cutover, each target held exactly the source's rows of its
//!    hash range: read at the cutover's timestamp, target and source agree
//!    row by row.
//! 4. Every unit's replicas converge (equal checksums), and every serving
//!    shard's unit is whole on every replica.
//! 5. Jobs end retired on every source, or never started; a target holds
//!    nothing unless its job cut over.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use sprig_common::SprigCode;
use sprig_common::time::Clock;
use sprig_engine::keys::{self, KeyPrefix, KeyRange, kind};
use sprig_engine::log::{Durability, SimDisk, SyncMode};
use sprig_engine::shards::{self, Phase, SplitCmd, SplitSpec, Target};
use sprig_engine::store::{Cf, IterOpts};
use sprig_engine::txn::TxnOptions;
use sprig_engine::txn::hlc::CommonClock;
use sprig_engine::{Engine, EngineClock, EngineConfig, StoreKind, UnitId};
use sprig_raft::{EngineNode, EngineNodeOptions, MemLogStore, NodeId, RaftConfig, Transport};

use super::raft::{RaftCluster, RaftSimConfig, TrueClock, name};
use super::{FaultPlan, SimNet, SimResult, SimRng, World};
use crate::faults::Node;

/// The tenant whose table is split (away from the other suites' ids).
const TENANT: u64 = 9_100;
/// The table's object.
const OBJECT: u32 = 1;
/// Another object of the tenant that never moves.
const STAY: u32 = 2;

/// The simulated cluster's shape and workload.
#[derive(Debug, Clone)]
pub struct ShardSimConfig {
    /// Nodes (all voters of every unit), ids 1..N.
    pub nodes: u64,
    /// Rows of the table.
    pub rows: u64,
    /// Client tasks.
    pub clients: u64,
    /// How long clients run.
    pub workload: Duration,
    /// Faults in the plan.
    pub faults: usize,
    /// Bytes per copied slice.
    pub chunk_bytes: usize,
    /// Share of client transactions that write a second row in another
    /// shard (a commit across units). 0 by default: a commit across
    /// replicated units waits on the calling thread, which the simulator's
    /// single thread can't afford (its waits run on real time).
    pub two_rows: f64,
    /// Raft timings.
    pub raft: RaftConfig,
}

impl Default for ShardSimConfig {
    fn default() -> Self {
        Self {
            nodes: 3,
            rows: 48,
            clients: 4,
            workload: Duration::from_secs(30),
            faults: 6,
            chunk_bytes: 700,
            two_rows: 0.0,
            raft: RaftConfig {
                static_voters: vec![1, 2, 3],
                ..RaftConfig::default()
            },
        }
    }
}

/// What a run did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ShardRunStats {
    /// Writes acknowledged.
    pub acked: u64,
    /// Writes refused or with an unknown outcome.
    pub failed: u64,
    /// Refusals that named a split (a client learned a new map).
    pub rerouted: u64,
    /// Jobs whose every source cut over.
    pub jobs_done: u64,
    /// Slices copied (proposals, retries included).
    pub chunks: u64,
    /// Times the driver forgot its place.
    pub driver_crashes: u64,
}

fn row_key(shard: u32, object: u32, id: u64) -> Vec<u8> {
    let mut k = KeyPrefix {
        tenant: TENANT,
        shard,
        object,
        kind: kind::PRIMARY,
        index: 0,
    }
    .to_vec();
    k.extend_from_slice(&id.to_be_bytes());
    k
}

fn unit_of(shard: u32) -> UnitId {
    shards::shard_unit(TENANT, shard).unwrap_or(UnitId(TENANT))
}

/// The jobs a run tries, in order: the table out of the tenant's unit
/// into shards 2 and 3; shard 2 into 4 and 5; 4 and 5 back into 6.
fn jobs() -> Vec<SplitSpec> {
    vec![
        SplitSpec {
            job: 1,
            tenant: TENANT,
            sources: vec![0],
            objects: vec![OBJECT],
            targets: vec![
                Target { lo: 0, shard: 2 },
                Target {
                    lo: 1 << 63,
                    shard: 3,
                },
            ],
        },
        SplitSpec {
            job: 2,
            tenant: TENANT,
            sources: vec![2],
            objects: vec![],
            targets: vec![
                Target { lo: 0, shard: 4 },
                Target {
                    lo: 1 << 62,
                    shard: 5,
                },
            ],
        },
        SplitSpec {
            job: 3,
            tenant: TENANT,
            sources: vec![4, 5],
            objects: vec![],
            targets: vec![Target { lo: 0, shard: 6 }],
        },
    ]
}

/// A shard map: `(lo, shard)` by `lo`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Map(Vec<(u64, u32)>);

impl Map {
    fn start() -> Map {
        Map(vec![(0, 0)])
    }

    fn route(&self, id: u64) -> u32 {
        let h = shards::route_hash(&id.to_be_bytes());
        let i = self.0.partition_point(|(lo, _)| *lo <= h).saturating_sub(1);
        self.0[i].1
    }

    /// The map after `spec` (its sources' ranges become its targets').
    fn apply(&self, spec: &SplitSpec) -> Map {
        let mut v: Vec<(u64, u32)> = self
            .0
            .iter()
            .copied()
            .filter(|(_, s)| !spec.sources.contains(s))
            .collect();
        if v.len() == self.0.len() {
            return self.clone();
        }
        v.extend(spec.targets.iter().map(|t| (t.lo, t.shard)));
        v.sort_unstable();
        Map(v)
    }

    fn shards(&self) -> BTreeSet<u32> {
        self.0.iter().map(|(_, s)| *s).collect()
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

struct Member {
    id: NodeId,
    disk: Arc<MemLogStore>,
    clock: Arc<TrueClock>,
    dir: PathBuf,
    current: Mutex<Option<(Engine, Arc<EngineNode>)>>,
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

struct CloseOnDrop(Arc<EngineNode>, Arc<Member>);

impl Drop for CloseOnDrop {
    fn drop(&mut self) {
        self.0.close();
        *lock(&self.1.current) = None;
    }
}

/// One row's history as clients saw it.
#[derive(Debug, Default, Clone)]
struct RowLog {
    /// The last acknowledged value.
    acked: Option<String>,
    /// Values written after it whose outcome is unknown.
    maybe: Vec<String>,
    /// What happened to it (for a failure's report).
    hist: Vec<String>,
    /// Every write that may have taken effect: value, start and end (sim
    /// seconds), and whether it was acknowledged (else its outcome is
    /// unknown).
    writes: Vec<(String, f64, f64, bool)>,
}

impl RowLog {
    /// Whether `v` may be the row's final value: some write of it may have
    /// taken effect, and no acknowledged write started after it ended
    /// (that one would have to come later in commit order).
    fn may_end_as(&self, v: &str) -> bool {
        let last_start = self
            .writes
            .iter()
            .filter(|w| w.3)
            .map(|w| w.1)
            .fold(f64::MIN, f64::max);
        self.writes
            .iter()
            .any(|w| w.0 == v && (!w.3 || w.2 >= last_start))
    }
}

/// A simulated cluster splitting one tenant's table.
pub struct ShardCluster {
    world: World,
    cfg: ShardSimConfig,
    members: Vec<Arc<Member>>,
    stats: Mutex<ShardRunStats>,
    rows: Mutex<BTreeMap<u64, RowLog>>,
}

impl std::fmt::Debug for ShardCluster {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ShardCluster").finish_non_exhaustive()
    }
}

/// The value a stored version holds: `None` for a delete marker.
fn visible(raw: &[u8]) -> Option<Vec<u8>> {
    (raw.first() == Some(&keys::value::PUT)).then(|| raw[1..].to_vec())
}

/// Every key of `range` as of `at` (newest version at or below it), by the
/// key's bytes after its prefix; deleted keys left out.
fn values_at(e: &Engine, range: &KeyRange, at: u64) -> BTreeMap<Vec<u8>, Vec<u8>> {
    let mut out = BTreeMap::new();
    let mut it = e.store().iter(Cf::Data, IterOpts::range(range));
    it.seek(&range.start);
    // Versions of one key come newest first: the first at or below `at`
    // decides.
    let mut decided: Option<Vec<u8>> = None;
    while it.valid() {
        if let Some((logical, ts)) = keys::split_version(it.key())
            && decided.as_deref() != Some(logical)
            && ts.0 <= at
        {
            decided = Some(logical.to_vec());
            if let Some(v) = visible(it.value()) {
                out.insert(logical[keys::PREFIX_LEN..].to_vec(), v);
            }
        }
        it.next();
    }
    out
}

fn hex(k: &[u8]) -> String {
    use std::fmt::Write as _;
    k.iter().fold(String::new(), |mut s, b| {
        let _ = write!(s, "{b:02x}");
        s
    })
}

/// The highest version timestamp in `range`.
fn max_version(e: &Engine, range: &KeyRange) -> u64 {
    let mut top = 0;
    let mut it = e.store().iter(Cf::Data, IterOpts::range(range));
    it.seek(&range.start);
    while it.valid() {
        if let Some((_, ts)) = keys::split_version(it.key()) {
            top = top.max(ts.0);
        }
        it.next();
    }
    top
}

impl ShardCluster {
    /// A fault plan for this cluster (the Raft simulator's).
    #[must_use]
    pub fn plan(rng: &SimRng, cfg: &ShardSimConfig) -> FaultPlan {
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
    pub fn start(world: &World, cfg: ShardSimConfig) -> Arc<Self> {
        let origin = tokio::time::Instant::now();
        let base = std::env::temp_dir().join(format!(
            "sprig-sim-shards-{}-{}",
            std::process::id(),
            world.seed()
        ));
        let _ = std::fs::remove_dir_all(&base);
        let members = (1..=cfg.nodes)
            .map(|id| {
                Arc::new(Member {
                    id,
                    disk: MemLogStore::new(),
                    clock: Arc::new(TrueClock::new(world.clock(&name(id)), origin)),
                    dir: base.join(format!("n{id}")),
                    current: Mutex::new(None),
                })
            })
            .collect();
        let c = Arc::new(Self {
            world: world.clone(),
            cfg,
            members,
            stats: Mutex::new(ShardRunStats::default()),
            rows: Mutex::new(BTreeMap::new()),
        });
        for m in &c.members {
            c.spawn_member(m);
        }
        c
    }

    fn spawn_member(&self, m: &Arc<Member>) {
        let m = Arc::clone(m);
        let raft = self.cfg.raft.clone();
        self.world.spawn_node(&name(m.id), move |ctx| {
            let m = Arc::clone(&m);
            let raft = raft.clone();
            async move {
                if ctx.incarnation > 0 {
                    let loss = m
                        .disk
                        .crash(ctx.world.seed() ^ (m.id << 32) ^ ctx.incarnation);
                    ctx.world.record(format!(
                        "shards n{} disk crash: {} unsynced batches lost, {} kept",
                        m.id, loss.unsynced, loss.kept
                    ));
                }
                let mut c = EngineConfig::new(m.dir.join(format!("i{}", ctx.incarnation)));
                c.store = StoreKind::Mem;
                c.checkpoint_interval = Duration::ZERO;
                c.log.sync = SyncMode::Off;
                c.log.manual = true;
                c.log.sim = Some(SimDisk::new());
                c.budget.engine_mb = 32;
                // No version is collected during a run: the checks compare
                // every replica's stored versions, and read the shards as
                // of each cutover.
                c.txn.min_retention_ms = 24 * 3_600_000;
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
                *lock(&m.current) = Some((engine, Arc::clone(&en)));
                let node = en.node().clone();
                let _close = CloseOnDrop(en, Arc::clone(&m));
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
                }
            }
        });
    }

    fn member(&self, id: NodeId) -> Option<(Engine, Arc<EngineNode>)> {
        let m = self
            .members
            .get(usize::try_from(id).ok()?.checked_sub(1)?)?;
        if self.world.net().state(&name(id)) != super::NodeState::Running {
            return None;
        }
        lock(&m.current).clone()
    }

    fn engine(&self, id: NodeId) -> Option<Engine> {
        self.member(id).map(|(e, _)| e)
    }

    /// A running node that leads `unit` for its engine, highest epoch first.
    fn leader(&self, unit: UnitId) -> Option<(NodeId, Engine)> {
        (1..=self.cfg.nodes)
            .filter_map(|id| self.engine(id).map(|e| (id, e)))
            .filter(|(_, e)| e.leader_epoch(unit) > 0)
            .max_by_key(|(_, e)| e.leader_epoch(unit))
    }

    /// Starts `unit`'s group on a running node and campaigns (a unit nobody
    /// wrote yet, or a target just born).
    fn kick(&self, unit: UnitId) {
        for id in 1..=self.cfg.nodes {
            if let Some((_, en)) = self.member(id) {
                let _ = en.start_unit(unit, &self.cfg.raft.static_voters);
                return;
            }
        }
    }

    /// Writes every row once, and the row that never moves.
    async fn init(&self) {
        let unit = UnitId(TENANT);
        loop {
            if let Some((_, e)) = self.leader(unit) {
                let done = async {
                    let mut t = e.begin(TxnOptions::default()).ok()?;
                    for id in 0..self.cfg.rows {
                        t.put(row_key(0, OBJECT, id), b"init".to_vec()).ok()?;
                    }
                    t.put(row_key(0, STAY, 1), b"stays".to_vec()).ok()?;
                    t.commit().ok()?.wait_async().await.ok()
                };
                if done.await.is_some() {
                    let mut rows = lock(&self.rows);
                    for id in 0..self.cfg.rows {
                        rows.insert(
                            id,
                            RowLog {
                                acked: Some("init".into()),
                                maybe: Vec::new(),
                                hist: Vec::new(),
                                writes: vec![("init".into(), 0.0, 0.0, true)],
                            },
                        );
                    }
                    self.world.record("shards: rows written");
                    return;
                }
            } else {
                self.kick(unit);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Runs the clients and the split driver for `cfg.workload`.
    pub async fn run_workload(self: &Arc<Self>) {
        self.init().await;
        let deadline = tokio::time::Instant::now() + self.cfg.workload;
        let mut tasks = Vec::new();
        for cid in 0..self.cfg.clients {
            let me = Arc::clone(self);
            tasks.push(
                self.world
                    .spawn(&format!("shards client {cid}"), async move {
                        me.client(cid, deadline).await;
                    }),
            );
        }
        let me = Arc::clone(self);
        tasks.push(
            self.world
                .spawn("shards driver", async move { me.driver(deadline).await }),
        );
        for t in tasks {
            let _ = t.await;
        }
    }

    async fn client(&self, cid: u64, deadline: tokio::time::Instant) {
        let rng = self.world.rng().fork();
        let mut map = Map::start();
        let mut n = 0u64;
        while tokio::time::Instant::now() < deadline {
            tokio::time::sleep(rng.duration(Duration::from_millis(5), Duration::from_millis(40)))
                .await;
            let id = rng.below(self.cfg.rows);
            let shard = map.route(id);
            let unit = unit_of(shard);
            let Some((_, e)) = self.leader(unit) else {
                if shard != 0 {
                    self.kick(unit);
                }
                continue;
            };
            n += 1;
            let value = format!("c{cid}n{n}");
            // Sometimes a second row in the same transaction, in a shard this
            // node also leads: a commit across units once the table is split
            // (prepare records on the sources while they cut over).
            let mut second: Option<(u64, u32)> = None;
            if self.cfg.two_rows > 0.0 && rng.chance(self.cfg.two_rows) {
                for _ in 0..8 {
                    let id2 = rng.below(self.cfg.rows);
                    let s2 = map.route(id2);
                    if id2 != id && e.leader_epoch(unit_of(s2)) > 0 {
                        second = Some((id2, s2));
                        break;
                    }
                }
            }
            let started = self.world.elapsed();
            let mut cts = 0u64;
            let res = async {
                let mut t = e.begin(TxnOptions::default())?;
                t.put(row_key(shard, OBJECT, id), value.as_bytes().to_vec())?;
                if let Some((id2, s2)) = second {
                    t.put(row_key(s2, OBJECT, id2), value.as_bytes().to_vec())?;
                }
                let c = t.commit()?;
                cts = c.cts().0;
                c.wait_async().await
            }
            .await;
            let ids: Vec<u64> = std::iter::once(id).chain(second.map(|x| x.0)).collect();
            for id in &ids {
                let id = *id;
                lock(&self.rows).entry(id).or_default().hist.push(format!(
                    "{:.3}-{:.3} {value} shard {shard} cts {cts} {}",
                    started.as_secs_f64(),
                    self.world.elapsed().as_secs_f64(),
                    match &res {
                        Ok(()) => "ok".to_owned(),
                        Err(e) => format!("{:?} {}", e.code(), e.message),
                    }
                ));
                match &res {
                    Ok(()) => {
                        lock(&self.stats).acked += 1;
                        let mut rows = lock(&self.rows);
                        let r = rows.entry(id).or_default();
                        r.writes.push((
                            value.clone(),
                            started.as_secs_f64(),
                            self.world.elapsed().as_secs_f64(),
                            true,
                        ));
                        r.acked = Some(value.clone());
                        r.maybe.clear();
                    }
                    Err(err) => {
                        lock(&self.stats).failed += 1;
                        // A commit that got its timestamp and then failed may
                        // still be applied: an unknown outcome (39441, which
                        // the transaction layer can report as 1213 after a
                        // leadership change).
                        if err.code() == Some(SprigCode::CommitOutcomeUnknown)
                            || (cts != 0 && err.code() != Some(SprigCode::ShardMoved))
                        {
                            let mut rows = lock(&self.rows);
                            let r = rows.entry(id).or_default();
                            r.writes
                                .push((value.clone(), started.as_secs_f64(), f64::MAX, false));
                            r.maybe.push(value.clone());
                        } else if err.code() == Some(SprigCode::ShardMoved)
                            && err.message.contains("was split")
                            && let Some(st) = e.split_state(unit)
                        {
                            let next = map.apply(&st.spec);
                            if next != map {
                                lock(&self.stats).rerouted += 1;
                                map = next;
                            }
                        }
                    }
                }
            }
        }
    }

    /// Carries out the jobs in order on the sources' leaders.
    async fn driver(&self, deadline: tokio::time::Instant) {
        let rng = self.world.rng().fork();
        tokio::time::sleep(rng.duration(Duration::from_millis(200), Duration::from_secs(2))).await;
        for spec in jobs() {
            if !self.run_job(&spec, &rng, deadline).await {
                return;
            }
            lock(&self.stats).jobs_done += 1;
            self.world
                .record(format!("shards: job {} cut over", spec.job));
            for t in spec.target_units() {
                self.kick(t);
            }
            tokio::time::sleep(rng.duration(Duration::from_millis(100), Duration::from_secs(1)))
                .await;
        }
    }

    /// One job: true once every source cut over.
    #[allow(clippy::too_many_lines)]
    async fn run_job(
        &self,
        spec: &SplitSpec,
        rng: &SimRng,
        deadline: tokio::time::Instant,
    ) -> bool {
        // Per source: the next key to copy from, once built.
        let mut cursor: BTreeMap<u32, Option<Vec<u8>>> = spec
            .sources
            .iter()
            .map(|s| (*s, Some(Vec::new())))
            .collect();
        let limit = deadline + Duration::from_secs(30);
        loop {
            if tokio::time::Instant::now() > limit {
                self.world
                    .record(format!("shards: job {} didn't finish in time", spec.job));
                return false;
            }
            tokio::time::sleep(rng.duration(Duration::from_millis(5), Duration::from_millis(30)))
                .await;
            if rng.chance(0.01) {
                // The driver crashes: it forgets where the copies were.
                lock(&self.stats).driver_crashes += 1;
                for c in cursor.values_mut() {
                    if c.is_some() {
                        *c = Some(Vec::new());
                    }
                }
                continue;
            }
            let mut all_retired = true;
            let mut all_copied = true;
            for &src in &spec.sources {
                let unit = unit_of(src);
                let Some((_, e)) = self.leader(unit) else {
                    self.kick(unit);
                    all_retired = false;
                    all_copied = false;
                    continue;
                };
                match e.split_state(unit) {
                    Some(st) if st.spec.job == spec.job && st.phase == Phase::Retired => {}
                    Some(st) if st.spec.job == spec.job => {
                        all_retired = false;
                        if let Some(Some(after)) = cursor.get(&src).cloned() {
                            all_copied = false;
                            match e.next_split_chunk(unit, &after, self.cfg.chunk_bytes) {
                                Ok(Some((from, to))) => {
                                    let cmd = SplitCmd::Chunk {
                                        job: spec.job,
                                        from,
                                        to: to.clone(),
                                    };
                                    lock(&self.stats).chunks += 1;
                                    if let Ok(t) = e.propose_split(unit, &cmd, Durability::Strict)
                                        && t.wait_applied_async().await.is_ok()
                                    {
                                        cursor.insert(src, Some(to));
                                    }
                                }
                                Ok(None) => {
                                    cursor.insert(src, None);
                                }
                                Err(_) => {}
                            }
                        }
                    }
                    Some(_) => {
                        // An earlier job's state: this one can't start here.
                        all_retired = false;
                        all_copied = false;
                    }
                    None => {
                        all_retired = false;
                        all_copied = false;
                        if let Ok(t) = e.propose_split(
                            unit,
                            &SplitCmd::Build(spec.clone()),
                            Durability::Strict,
                        ) {
                            let _ = t.wait_applied_async().await;
                        }
                        cursor.insert(src, Some(Vec::new()));
                    }
                }
            }
            if all_retired {
                return true;
            }
            if !all_copied {
                continue;
            }
            for &src in &spec.sources {
                let unit = unit_of(src);
                let Some((_, e)) = self.leader(unit) else {
                    continue;
                };
                if e.split_state(unit)
                    .is_some_and(|s| s.phase == Phase::Retired)
                {
                    continue;
                }
                match e.propose_cutover(
                    unit,
                    spec.job,
                    self.cfg.raft.static_voters.clone(),
                    sprig_raft::INIT_INDEX,
                    Durability::Strict,
                ) {
                    Ok(t) => {
                        if t.wait_applied_async().await.is_err() {
                            // Lost to a leadership change: let writes in
                            // again; the next pass tries anew.
                            e.lift_cutover_fence(unit);
                        }
                    }
                    Err(err) => {
                        self.world.record(format!(
                            "shards: cutover of job {} refused: {err}",
                            spec.job
                        ));
                    }
                }
            }
        }
    }

    /// Heals everything, lets the replicas converge, and checks the
    /// invariants.
    ///
    /// # Errors
    /// An invariant broke.
    #[allow(clippy::too_many_lines)]
    pub async fn check(self: &Arc<Self>) -> Result<ShardRunStats, super::SimError> {
        self.world.heal_all().await;
        let all_units: Vec<UnitId> = std::iter::once(UnitId(TENANT))
            .chain([2u32, 3, 4, 5, 6].into_iter().map(unit_of))
            .collect();
        // A write on each unit's leader brings every replica to the same
        // applied index; then checksums must agree.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(90);
        let ids: Vec<NodeId> = (1..=self.cfg.nodes).collect();
        loop {
            let mut ok = true;
            for u in &all_units {
                let mut sums = BTreeMap::new();
                for &id in &ids {
                    if let Some(e) = self.engine(id)
                        && let Ok(c) = e.unit_checksum(*u)
                    {
                        sums.insert(id, (c, e.consensus().applied_index(*u)));
                    }
                }
                let first = sums.values().next().copied();
                if sums.len() != ids.len() || !sums.values().all(|c| Some(c) == first.as_ref()) {
                    ok = false;
                    if *u == UnitId(TENANT) || self.leader(*u).is_some() {
                        self.nudge(*u).await;
                    }
                }
            }
            if ok {
                break;
            }
            if tokio::time::Instant::now() > deadline {
                let mut detail = String::new();
                for u in &all_units {
                    for &id in &ids {
                        if let Some(e) = self.engine(id) {
                            let _ = write!(
                                detail,
                                " [u{:#x} n{id} {:?} applied {}]",
                                u.0,
                                e.unit_checksum(*u).ok(),
                                e.consensus().applied_index(*u)
                            );
                        }
                    }
                }
                // Which stored keys differ (first few), between n1 and n2.
                if let (Some(a), Some(b)) = (self.engine(1), self.engine(2)) {
                    for u in &all_units {
                        let keys_of = |e: &Engine| -> BTreeSet<Vec<u8>> {
                            let mut out = BTreeSet::new();
                            if let Ok((rs, _)) = e.unit_ranges(*u) {
                                for r in rs {
                                    let mut it = e.store().iter(Cf::Data, IterOpts::range(&r));
                                    it.seek(&r.start);
                                    while it.valid() {
                                        out.insert(it.key().to_vec());
                                        it.next();
                                    }
                                }
                            }
                            out
                        };
                        let (ka, kb) = (keys_of(&a), keys_of(&b));
                        let only_b: Vec<String> =
                            kb.difference(&ka).take(6).map(|k| hex(k)).collect();
                        let only_a: Vec<String> =
                            ka.difference(&kb).take(6).map(|k| hex(k)).collect();
                        if !only_a.is_empty() || !only_b.is_empty() {
                            let _ = write!(
                                detail,
                                "\n unit {:#x}: only on n1 {only_a:?}; only on n2 {only_b:?}",
                                u.0
                            );
                        }
                    }
                }
                return Err(format!("shards: replicas didn't converge:{detail}").into());
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let e = self
            .engine(1)
            .ok_or_else(|| "shards: n1 isn't running at the end".to_owned())?;
        // The final map, from the sources' replicated states (5).
        let mut map = Map::start();
        let mut cut: Vec<(SplitSpec, u32, u64)> = Vec::new();
        for spec in jobs() {
            let states: Vec<Option<shards::SourceState>> = spec
                .sources
                .iter()
                .map(|s| {
                    e.split_state(unit_of(*s))
                        .filter(|st| st.spec.job == spec.job)
                })
                .collect();
            let retired = states
                .iter()
                .filter(|s| s.as_ref().is_some_and(|st| st.phase == Phase::Retired))
                .count();
            if retired == spec.sources.len() {
                map = map.apply(&spec);
                for st in states.into_iter().flatten() {
                    cut.push((spec.clone(), st.shard, st.cut_ts));
                }
            } else if retired > 0 {
                return Err(format!(
                    "shards: job {} cut over on only {retired} of its sources",
                    spec.job
                )
                .into());
            } else if states.iter().any(Option::is_some) {
                // Built but never cut over: its targets hold no unit.
                for t in spec.target_units() {
                    if e.consensus().applied_index(t) > 0 {
                        return Err(format!(
                            "shards: job {} never cut over, yet its target {t:?} runs",
                            spec.job
                        )
                        .into());
                    }
                }
            }
        }
        self.world.record(format!("shards: final map {:?}", map.0));
        for &id in &ids {
            let Some(e) = self.engine(id) else { continue };
            // (4) every serving shard's unit is whole here.
            for s in map.shards() {
                if s != 0 && !e.unit_whole(unit_of(s)) {
                    return Err(format!("shards: shard {s}'s unit isn't whole on n{id}").into());
                }
            }
            // (1) each row once, in its routed shard, with an acceptable value.
            let serving = map.shards();
            let mut held: BTreeMap<u32, BTreeMap<Vec<u8>, Vec<u8>>> = BTreeMap::new();
            for s in &serving {
                let r = if *s == 0 {
                    keys::object_range(TENANT, 0, OBJECT)
                } else {
                    keys::shard_range(TENANT, *s)
                };
                held.insert(*s, values_at(&e, &r, u64::MAX));
            }
            let rows = lock(&self.rows).clone();
            for (rid, log) in &rows {
                let suffix = rid.to_be_bytes().to_vec();
                let want = map.route(*rid);
                for (s, vals) in &held {
                    let got = vals
                        .get(&suffix)
                        .map(|v| String::from_utf8_lossy(v).into_owned());
                    if *s == want {
                        let ok = got.as_deref().is_some_and(|v| log.may_end_as(v));
                        if !ok {
                            let mut tail: Vec<&String> = log
                                .hist
                                .iter()
                                .rev()
                                .filter(|h| h.ends_with(" ok") || h.contains("Unknown"))
                                .take(4)
                                .collect();
                            if let Some(g) = &got {
                                tail.extend(
                                    log.hist.iter().filter(|h| h.contains(&format!(" {g} "))),
                                );
                            }
                            let mut versions = Vec::new();
                            for sh in [0u32, 2, 3, 4, 5, 6] {
                                let k = row_key(sh, OBJECT, *rid);
                                let mut it = e
                                    .store()
                                    .iter(Cf::Data, IterOpts::range(&KeyRange::prefix(&k)));
                                it.seek(&k);
                                while it.valid() {
                                    if let Some((_, ts)) = keys::split_version(it.key())
                                        && versions.len() < 10
                                    {
                                        versions.push(format!(
                                            "s{sh}@{}={}",
                                            ts.0,
                                            String::from_utf8_lossy(&it.value()[1..])
                                        ));
                                    }
                                    it.next();
                                }
                            }
                            return Err(format!(
                                "shards: row {rid} on n{id} in shard {s} is {got:?}; last acknowledged {:?}, unknown after it {:?}; latest writes {tail:?}; versions {versions:?}; jobs {:?}",
                                log.acked, log.maybe, cut.iter().map(|(sp, s, t)| (sp.job, *s, *t)).collect::<Vec<_>>()
                            )
                            .into());
                        }
                    } else if got.is_some() {
                        return Err(format!(
                            "shards: row {rid} on n{id} is in shard {s} too (routes to {want})"
                        )
                        .into());
                    }
                }
            }
            // The object that never moved is still in shard 0, and only there.
            let stay = values_at(&e, &keys::object_range(TENANT, 0, STAY), u64::MAX);
            if stay.get(1u64.to_be_bytes().as_slice()).map(Vec::as_slice)
                != Some(b"stays".as_slice())
            {
                return Err(format!("shards: the unmoved object on n{id} holds {stay:?}").into());
            }
            // Each node's own cutover timestamps: a node's clock bound
            // covers what it applied, not what other nodes did.
            let cut_here: Vec<(SplitSpec, u32, u64)> = cut
                .iter()
                .map(|(spec, src, _)| {
                    let ts = e
                        .split_states(unit_of(*src))
                        .into_iter()
                        .find(|st| st.spec.job == spec.job)
                        .map_or(0, |st| st.cut_ts);
                    (spec.clone(), *src, ts)
                })
                .collect();
            for (spec, src, cut_ts) in &cut_here {
                let span = if *src == 0 {
                    keys::object_range(TENANT, 0, OBJECT)
                } else {
                    keys::shard_range(TENANT, *src)
                };
                // (2) nothing written to the span after its cutover.
                let top = max_version(&e, &span);
                if top > *cut_ts {
                    return Err(format!(
                        "shards: job {}'s retired shard {src} on n{id} took a write at {top} after its cutover at {cut_ts}",
                        spec.job
                    )
                    .into());
                }
                // (3) at the cutover, the targets held the source's rows:
                // read both as of the source's last write (the target's
                // own writes come after its birth, above it).
                let last = top;
                let before = values_at(&e, &span, last);
                for t in &spec.targets {
                    let after = values_at(&e, &keys::shard_range(TENANT, t.shard), last);
                    for (k, v) in &before {
                        let h = shards::route_hash(k);
                        if spec.route(h) != t.shard {
                            continue;
                        }
                        if after.get(k) != Some(v) {
                            return Err(format!(
                                "shards: job {} on n{id}: target {} at the cutover has {:?} for a row the source had as {:?}",
                                spec.job, t.shard, after.get(k), v
                            )
                            .into());
                        }
                    }
                    if spec.sources.len() == 1 {
                        for k in after.keys() {
                            if spec.route(shards::route_hash(k)) == t.shard
                                && !before.contains_key(k)
                            {
                                return Err(format!(
                                    "shards: job {} on n{id}: target {} at the cutover holds a row the source didn't",
                                    spec.job, t.shard
                                )
                                .into());
                            }
                        }
                    }
                }
            }
        }
        let fails = self.world.failures();
        if let Some(f) = fails.first() {
            return Err(f.clone().into());
        }
        Ok(*lock(&self.stats))
    }

    /// A no-op write on `unit`'s leader (brings replicas to its index).
    async fn nudge(&self, unit: UnitId) {
        let Some((_, e)) = self.leader(unit) else {
            self.kick(unit);
            return;
        };
        if unit == UnitId(TENANT)
            && let Ok(mut t) = e.begin(TxnOptions::default())
        {
            let _ = t.put(row_key(0, STAY, 2), b"nudge".to_vec());
            if let Ok(c) = t.commit() {
                let _ = c.wait_async().await;
            }
        }
    }
}

/// One run: the workload under the plan, then the checks.
///
/// # Errors
/// An invariant broke.
pub async fn body(world: World, plan: FaultPlan, cfg: ShardSimConfig) -> SimResult {
    let c = ShardCluster::start(&world, cfg);
    let w = Arc::clone(&c);
    tokio::join!(world.run_plan(&plan), w.run_workload());
    let s = c.check().await?;
    world.record(format!("stats {s:?}"));
    Ok(())
}
