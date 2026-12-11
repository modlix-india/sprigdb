//! Online schema changes of a split table under deterministic simulation
//! (N2 M16 step 7): F1's states behind a two-version barrier, the per-shard
//! snapshot backfill on each shard's leader, and its entries written as
//! versions at the snapshot through the entries' units' logs
//! (`SplitCmd::Ingest`), while clients write through two coordinators and
//! the fault plan kills, partitions, slows and pauses the three nodes.
//!
//! Each node runs the real engine over the real `sprig-raft` driver, as in
//! [`super::shards`]. The table is split four ways out of its tenant's unit
//! first (the split driver of `sim::shards`, without its crashes), and a
//! background task moves the shards' leaderships around, so the shards are
//! led on different nodes.
//!
//! The catalog is modelled: a version number and each index's state
//! (`absent`, `delete_only`, `write_only`, `public`). Two coordinators
//! (gateways on nodes 1 and 2) cache a version, refreshed every few tens of
//! milliseconds, and fenced (no new statements) while their node is down.
//! A client statement runs at its coordinator's version from start to end.
//! The job driver moves an index one state per version, and only once
//! every coordinator holds the current version with no statement of an
//! older one in flight (the barrier, SE294 and SE1661).
//!
//! Clients own their rows (id modulo the client count), so a statement's
//! row write and its index entries can be single-unit transactions, done in
//! that order and retried to the end; a statement maintains each index as
//! its version's state says: `delete_only` deletes the old entry and adds
//! none, `write_only` and `public` delete the old and add the new.
//!
//! Per seed the driver adds a plain index `k (a)`, adds a unique index
//! `u (b)`, then drops `k`. An add publishes `delete_only`, then
//! `write_only`; takes the floor timestamp; backfills each source shard on
//! its leader at a snapshot no older than the floor, writing the entries
//! with `Ingest` at that snapshot through the entries' units' leaders; and
//! for `u` checks every row finds its own entry from a newer snapshot,
//! rolling back (through `delete_only` to `absent`, then deleting the
//! index's entries) when one doesn't. The driver crashes at random: it
//! resumes a shard from its recorded snapshot and resume key, or starts the
//! shard again at a newer snapshot. A split attempted while a job runs is
//! refused by the job record (the model of SE1660's exclusion). Some seeds
//! give two initial rows the same `b`, so the unique build must roll back.
//!
//! A fourth job rewrites the rows into the table's next generation (N2 M16
//! step 5b, SE1665): its state goes `delete_only` (a write deletes the
//! row's copy there), `write_only` (a write also writes the row, converted:
//! `b` one up), a per-shard backfill writes each row's copy with `Ingest` at
//! the shard's snapshot, and the switch publishes the generation (writes
//! then go there only) and deletes the old one. On some seeds an `a` of 15
//! doesn't convert: the backfill, or a writer's mark on the job (taken
//! under the job record's lock, as the switch takes it), rolls the rewrite
//! back through `delete_only` to absent, and its copies go. Before the
//! switch the generation goes `backfilled` (SE2002), every coordinator
//! holding it: a statement at it once the switch is in is refused (1412),
//! as the product's statement sees the switch at its read view. Clients
//! send some statements through the other coordinator, which may still
//! hold the version before the switch.
//!
//! Invariants:
//!
//! 1. Statements in flight never span more than two adjacent versions
//!    (checked as each statement starts).
//! 2. Every index that ends `public` equals a fresh build of the final
//!    rows, entry for entry: no entry without its row, no row without its
//!    entry, each unique entry naming its row.
//! 3. Every index that ends `absent` (dropped, or rolled back) leaves no
//!    entry behind.
//! 4. A unique build that went public held no duplicate at its check.
//! 5. A switched rewrite's generation holds exactly a fresh conversion of
//!    the final rows, and the old generation nothing; a rolled back one
//!    leaves nothing in the next generation.
//! 6. A statement reads its row, from the generation its version reads, as
//!    its owner last committed it, or is refused (SE2002: a coordinator a
//!    version behind the switch must not read the old generation).
//! 7. The table's META key (its layout record, which each published
//!    version writes through the tenant's unit, as a schema change does)
//!    stays in the tenant's unit across the split and holds the last
//!    version written; no shard holds it (SE1672 (a)).

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use sprig_common::SprigCode;
use sprig_common::time::Clock;
use sprig_engine::keys::{self, KeyPrefix, KeyRange, Ts, kind};
use sprig_engine::log::{Durability, SimDisk, SyncMode};
use sprig_engine::shards::{self, Phase, SplitCmd, SplitSpec, Target};
use sprig_engine::store::{Cf, IterOpts};
use sprig_engine::txn::hlc::CommonClock;
use sprig_engine::txn::{Dir, ReadMode, TxnOptions};
use sprig_engine::{Engine, EngineClock, EngineConfig, StoreKind, UnitId};
use sprig_raft::{EngineNode, EngineNodeOptions, MemLogStore, NodeId, RaftConfig, Transport};

use super::raft::{RaftCluster, RaftSimConfig, TrueClock, name};
use super::{FaultPlan, NodeState, SimNet, SimResult, SimRng, World};
use crate::faults::Node;

/// The tenant (away from the other suites' ids).
const TENANT: u64 = 9_300;
/// The table.
const OBJECT: u32 = 1;
/// Another object of the tenant, never split (the nudges write it).
const STAY: u32 = 2;
/// The plain index `k (a)`.
const IX_K: u16 = 1;
/// The unique index `u (b)`.
const IX_U: u16 = 2;
/// The table's next row generation, which the rewrite builds (SE1665).
const GEN: u16 = 1;
/// The shards the table is split into.
const SHARDS: [u32; 4] = [2, 3, 4, 5];
/// The job id of the split.
const SPLIT_JOB: u64 = 1;

/// The simulated cluster's shape and workload.
#[derive(Debug, Clone)]
pub struct DdlSimConfig {
    /// Nodes (all voters of every unit), ids 1..N.
    pub nodes: u64,
    /// Rows of the table.
    pub rows: u64,
    /// Client tasks (each owns the rows whose id it is modulo the count).
    pub clients: u64,
    /// Coordinator nodes (gateways); clients use them in turn.
    pub coordinators: Vec<NodeId>,
    /// How long clients run.
    pub workload: Duration,
    /// Faults in the plan.
    pub faults: usize,
    /// Rows per backfill batch.
    pub batch: usize,
    /// Share of seeds whose initial rows hold a duplicate `b`.
    pub duplicates: f64,
    /// Raft timings.
    pub raft: RaftConfig,
}

impl Default for DdlSimConfig {
    fn default() -> Self {
        Self {
            nodes: 3,
            rows: 160,
            clients: 4,
            coordinators: vec![1, 2],
            workload: Duration::from_secs(25),
            faults: 6,
            batch: 4,
            duplicates: 0.3,
            raft: RaftConfig {
                static_voters: vec![1, 2, 3],
                ..RaftConfig::default()
            },
        }
    }
}

/// What one run did (summed over runs by the test).
#[derive(Debug, Clone, Default)]
pub struct DdlRunStats {
    /// Client statements done.
    pub statements: u64,
    /// Client statements that changed nothing (refused or failed before
    /// their row's commit).
    pub refused: u64,
    /// Index builds that went public.
    pub public: u64,
    /// Unique builds rolled back for a duplicate.
    pub rolled_back: u64,
    /// Drops finished.
    pub dropped: u64,
    /// Jobs not finished by the end of the run.
    pub unfinished: u64,
    /// Backfill batches written.
    pub batches: u64,
    /// Shards started again at a newer snapshot.
    pub restarts: u64,
    /// Driver crashes.
    pub crashes: u64,
    /// Splits refused while a job ran.
    pub splits_refused: u64,
    /// Leadership transfers.
    pub transfers: u64,
    /// Versions published.
    pub versions: u64,
    /// Rewrites switched to the next generation.
    pub rewritten: u64,
    /// Rewrites rolled back (a value didn't convert).
    pub rewrites_rolled_back: u64,
    /// Statements at `backfilled` refused once the switch was in (SE2002).
    pub fenced: u64,
    /// Statements whose row was read back (invariant 6).
    pub reads_checked: u64,
}

impl DdlRunStats {
    /// Adds `s` to these.
    pub fn add(&mut self, s: &DdlRunStats) {
        self.statements += s.statements;
        self.refused += s.refused;
        self.public += s.public;
        self.rolled_back += s.rolled_back;
        self.dropped += s.dropped;
        self.unfinished += s.unfinished;
        self.batches += s.batches;
        self.restarts += s.restarts;
        self.crashes += s.crashes;
        self.splits_refused += s.splits_refused;
        self.transfers += s.transfers;
        self.versions += s.versions;
        self.rewritten += s.rewritten;
        self.rewrites_rolled_back += s.rewrites_rolled_back;
        self.fenced += s.fenced;
        self.reads_checked += s.reads_checked;
    }
}

// ----- keys --------------------------------------------------------------------

fn prefix(shard: u32, object: u32, kind: u8, index: u16) -> Vec<u8> {
    KeyPrefix {
        tenant: TENANT,
        shard,
        object,
        kind,
        index,
    }
    .to_vec()
}

/// A row's logical key (shard 0: the engine places it).
fn row_key(id: u64) -> Vec<u8> {
    let mut k = prefix(0, OBJECT, kind::PRIMARY, 0);
    k.extend_from_slice(&id.to_be_bytes());
    k
}

/// Row `id`'s key in the next generation.
fn g_key(id: u64) -> Vec<u8> {
    let mut k = prefix(0, OBJECT, kind::PRIMARY, GEN);
    k.extend_from_slice(&id.to_be_bytes());
    k
}

/// The table's layout record, a META key (SE1672 (a): it stays in the
/// tenant's unit when the table splits).
fn meta_key() -> Vec<u8> {
    let mut k = prefix(0, OBJECT, kind::META, 0);
    k.extend_from_slice(b"layout");
    k
}

/// What a value fails when the rewrite can't convert it.
const CONVERT: &str = "doesn't convert";

/// A row `(a, b)` as the rewrite's new definition holds it: `b` one up;
/// `None` when it doesn't convert (`fails` seeds: an `a` of 15).
fn convert(fails: bool, a: u64, b: u64) -> Option<Vec<u8>> {
    (!(fails && a == 15)).then(|| row_value(a, b + 1))
}

/// `k`'s entry of row `id` with `a`.
fn k_key(a: u64, id: u64) -> Vec<u8> {
    let mut k = prefix(0, OBJECT, kind::SECONDARY, IX_K);
    k.extend_from_slice(&a.to_be_bytes());
    k.extend_from_slice(&id.to_be_bytes());
    k
}

/// `u`'s entry of value `b` (its value: the row's id).
fn u_key(b: u64) -> Vec<u8> {
    let mut k = prefix(0, OBJECT, kind::UNIQUE, IX_U);
    k.extend_from_slice(&b.to_be_bytes());
    k
}

fn row_value(a: u64, b: u64) -> Vec<u8> {
    let mut v = a.to_be_bytes().to_vec();
    v.extend_from_slice(&b.to_be_bytes());
    v
}

fn decode_row(v: &[u8]) -> Option<(u64, u64)> {
    let a = u64::from_be_bytes(v.get(..8)?.try_into().ok()?);
    let b = u64::from_be_bytes(v.get(8..16)?.try_into().ok()?);
    Some((a, b))
}

fn id_of(row_tail: &[u8]) -> Option<u64> {
    Some(u64::from_be_bytes(
        row_tail.get(keys::PREFIX_LEN..)?.try_into().ok()?,
    ))
}

/// The routing hash of a logical key: of its bytes after the prefix.
fn hash_of(key: &[u8]) -> u64 {
    shards::route_hash(key.get(keys::PREFIX_LEN..).unwrap_or_default())
}

fn unit_of(shard: u32) -> UnitId {
    shards::shard_unit(TENANT, shard).unwrap_or(UnitId(TENANT))
}

fn all_units() -> Vec<UnitId> {
    std::iter::once(UnitId(TENANT))
        .chain(SHARDS.iter().map(|s| unit_of(*s)))
        .collect()
}

/// The table out of the tenant's unit, four ways.
fn split_spec() -> SplitSpec {
    SplitSpec {
        job: SPLIT_JOB,
        tenant: TENANT,
        sources: vec![0],
        objects: vec![OBJECT],
        dist: Vec::new(),
        targets: SHARDS
            .iter()
            .enumerate()
            .map(|(i, s)| Target {
                lo: (i as u64) << 62,
                shard: *s,
            })
            .collect(),
    }
}

/// The value a stored version holds: `None` for a delete marker.
fn visible(raw: &[u8]) -> Option<Vec<u8>> {
    (raw.first() == Some(&keys::value::PUT)).then(|| raw[1..].to_vec())
}

/// Every live key of `range` in `e`'s store (newest version), by the key
/// after `tenant | shard`.
fn live(e: &Engine, range: &KeyRange) -> BTreeMap<Vec<u8>, Vec<u8>> {
    let mut out = BTreeMap::new();
    let mut it = e.store().iter(Cf::Data, IterOpts::range(range));
    it.seek(&range.start);
    let mut decided: Option<Vec<u8>> = None;
    while it.valid() {
        if let Some((logical, _)) = keys::split_version(it.key())
            && decided.as_deref() != Some(logical)
        {
            decided = Some(logical.to_vec());
            if let Some(v) = visible(it.value()) {
                out.insert(logical[12..].to_vec(), v);
            }
        }
        it.next();
    }
    out
}

/// The key after `tenant | shard` of a logical key.
fn tail(k: &[u8]) -> Vec<u8> {
    k[12..].to_vec()
}

// ----- the cluster ---------------------------------------------------------------

/// One entry write of a statement: the key, its value (`None`: a delete),
/// and the row the entry must name for a delete to apply.
type EntryOp = (Vec<u8>, Option<Vec<u8>>, Option<u64>);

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

/// A row's `(a, b)` as a client wrote it (`None`: deleted).
type Row = Option<(u64, u64)>;

/// An index's state in the modelled catalog.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum IxState {
    /// Not in the definition.
    Absent,
    /// Writes delete its entries and add none.
    DeleteOnly,
    /// Writes keep its entries; no read uses it.
    WriteOnly,
    /// The rewrite's generation only: as `WriteOnly`, backfilled, the
    /// switch next; a statement at it checks the job's record (SE2002).
    Backfilled,
    /// Reads may use it.
    Public,
}

/// The modelled catalog: a version and the two indexes' states.
#[derive(Debug, Clone)]
struct Catalog {
    version: u64,
    /// Per version, `[k, u]`.
    states: BTreeMap<u64, [IxState; 3]>,
}

impl Catalog {
    fn now(&self) -> [IxState; 3] {
        self.states
            .get(&self.version)
            .copied()
            .unwrap_or([IxState::Absent; 3])
    }
}

/// A coordinator: the version it holds (0: fenced), and its statements in
/// flight by version.
#[derive(Debug, Default)]
struct Coord {
    held: u64,
    inflight: BTreeMap<u64, u32>,
}

/// One shard's backfill progress, as the job's record holds it.
#[derive(Debug, Clone, Default)]
struct Progress {
    at: u64,
    resume: Option<Vec<u8>>,
    done: bool,
}

/// A simulated cluster changing a split table's indexes online.
pub struct DdlCluster {
    world: World,
    cfg: DdlSimConfig,
    members: Vec<Arc<Member>>,
    stats: Mutex<DdlRunStats>,
    catalog: Mutex<Catalog>,
    coords: Vec<Mutex<Coord>>,
    /// The rows as their owners last committed them (`None`: deleted).
    rows: Mutex<BTreeMap<u64, Option<(u64, u64)>>>,
    /// Every value each row held before its last (invariant 6 tells a read
    /// of an older generation from a version still pending).
    before: Mutex<BTreeMap<u64, BTreeSet<Row>>>,
    /// Whether a job is running (a split then answers busy).
    job_running: Mutex<bool>,
    /// The unique build's verdict: `Some(true)` when it went public.
    unique_public: Mutex<Option<bool>>,
    split_done: Mutex<bool>,
    driver_done: Mutex<bool>,
    /// The seed's rewrite can't convert an `a` of 15.
    conv_fails: bool,
    /// The last layout record version written (invariant 7).
    meta_last: Mutex<u64>,
    /// The rewrite's job record: (a writer's value failed it, switched).
    /// Its lock is the record's, which a writer's transaction and the
    /// switch's both take (SE1665).
    rewrite: Mutex<(bool, bool)>,
}

impl std::fmt::Debug for DdlCluster {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DdlCluster").finish_non_exhaustive()
    }
}

impl DdlCluster {
    /// A fault plan for this cluster (the Raft simulator's).
    #[must_use]
    pub fn plan(rng: &SimRng, cfg: &DdlSimConfig) -> FaultPlan {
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
    pub fn start(world: &World, cfg: DdlSimConfig) -> Arc<Self> {
        let origin = tokio::time::Instant::now();
        let base = std::env::temp_dir().join(format!(
            "sprig-sim-ddl-{}-{}",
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
        let mut states = BTreeMap::new();
        states.insert(1, [IxState::Absent; 3]);
        let coords = cfg.coordinators.iter().map(|_| Mutex::default()).collect();
        let c = Arc::new(Self {
            world: world.clone(),
            cfg,
            members,
            stats: Mutex::new(DdlRunStats::default()),
            catalog: Mutex::new(Catalog { version: 1, states }),
            coords,
            rows: Mutex::new(BTreeMap::new()),
            before: Mutex::new(BTreeMap::new()),
            job_running: Mutex::new(false),
            unique_public: Mutex::new(None),
            split_done: Mutex::new(false),
            driver_done: Mutex::new(false),
            conv_fails: world.rng().fork().chance(0.3),
            rewrite: Mutex::new((false, false)),
            meta_last: Mutex::new(0),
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
                        "ddl n{} disk crash: {} unsynced batches lost, {} kept",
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

    fn running(&self, id: NodeId) -> bool {
        self.world.net().state(&name(id)) == NodeState::Running
    }

    fn member(&self, id: NodeId) -> Option<(Engine, Arc<EngineNode>)> {
        let m = self
            .members
            .get(usize::try_from(id).ok()?.checked_sub(1)?)?;
        if !self.running(id) {
            return None;
        }
        lock(&m.current).clone()
    }

    fn engine(&self, id: NodeId) -> Option<Engine> {
        self.member(id).map(|(e, _)| e)
    }

    /// A running node that leads `unit`, highest epoch first.
    fn leader(&self, unit: UnitId) -> Option<(NodeId, Engine)> {
        (1..=self.cfg.nodes)
            .filter_map(|id| self.engine(id).map(|e| (id, e)))
            .filter(|(_, e)| e.leader_epoch(unit) > 0)
            .max_by_key(|(_, e)| e.leader_epoch(unit))
    }

    /// Starts `unit`'s group on every running node (a unit nobody wrote
    /// yet, a target just born, or a replica a restart left without it).
    fn kick(&self, unit: UnitId) {
        for id in 1..=self.cfg.nodes {
            if let Some((_, en)) = self.member(id) {
                let _ = en.start_unit(unit, &self.cfg.raft.static_voters);
            }
        }
    }

    /// Each running node's view of `unit`'s group (diagnostics).
    fn unit_state(&self, unit: UnitId) -> String {
        (1..=self.cfg.nodes)
            .map(|id| match self.member(id) {
                Some((e, en)) => match en.node().status(unit.0) {
                    Some(st) => format!(
                        "n{id}: term {} leader {:?} committed {} applied {} last {} voters {:?} epoch {}",
                        st.term,
                        st.leader,
                        st.committed,
                        st.applied,
                        st.last_index,
                        st.voters,
                        e.leader_epoch(unit)
                    ),
                    None => format!("n{id}: no group"),
                },
                None => format!("n{id}: down"),
            })
            .collect::<Vec<_>>()
            .join("; ")
    }

    /// The leader of the unit a logical key of the table is placed in, by
    /// the tenant leader's map (before the split: the tenant's unit).
    fn placed_leader(&self, key: &[u8]) -> Option<Engine> {
        let (_, home) = self.leader(UnitId(TENANT))?;
        let shard = home
            .object_map(TENANT, OBJECT)
            .map_or(0, |m| m.route(hash_of(key)));
        let unit = unit_of(shard);
        if let Some((_, e)) = self.leader(unit) {
            Some(e)
        } else {
            self.kick(unit);
            None
        }
    }

    // ----- setup -----------------------------------------------------------------

    /// Writes the rows (some seeds give rows 0 and 1 the same `b`).
    async fn init(&self) {
        let dup = self.world.rng().fork().chance(self.cfg.duplicates);
        let unit = UnitId(TENANT);
        loop {
            if let Some((_, e)) = self.leader(unit) {
                let mut want = BTreeMap::new();
                let done = async {
                    let mut t = e.begin(TxnOptions::default()).ok()?;
                    for id in 0..self.cfg.rows {
                        let b = if dup && id == 1 { 0 } else { id * 10 };
                        let v = (id % 16, b);
                        want.insert(id, Some(v));
                        t.put(row_key(id), row_value(v.0, v.1)).ok()?;
                    }
                    let mut stay = prefix(0, STAY, kind::PRIMARY, 0);
                    stay.extend_from_slice(&1u64.to_be_bytes());
                    t.put(stay, b"stays".to_vec()).ok()?;
                    t.commit().ok()?.wait_async().await.ok()
                };
                if done.await.is_some() {
                    *lock(&self.rows) = want;
                    self.world
                        .record(format!("ddl: rows written (duplicate b: {dup})"));
                    return;
                }
            } else {
                self.kick(unit);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Splits the table four ways (Build, the copy in slices, Cutover).
    async fn split(&self, rng: &SimRng) {
        let spec = split_spec();
        let unit = UnitId(TENANT);
        let mut cursor: Option<Vec<u8>> = Some(Vec::new());
        loop {
            tokio::time::sleep(rng.duration(Duration::from_millis(5), Duration::from_millis(30)))
                .await;
            let Some((_, e)) = self.leader(unit) else {
                self.kick(unit);
                continue;
            };
            match e.split_state(unit) {
                Some(st) if st.spec.job == SPLIT_JOB && st.phase == Phase::Retired => break,
                Some(st) if st.spec.job == SPLIT_JOB => {
                    if let Some(after) = cursor.clone() {
                        match e.next_split_chunk(unit, &after, 700) {
                            Ok(Some((from, to))) => {
                                let cmd = SplitCmd::Chunk {
                                    job: SPLIT_JOB,
                                    from,
                                    to: to.clone(),
                                };
                                if let Ok(t) = e.propose_split(unit, &cmd, Durability::Strict)
                                    && t.wait_applied_async().await.is_ok()
                                {
                                    cursor = Some(to);
                                }
                            }
                            Ok(None) => cursor = None,
                            Err(_) => {}
                        }
                        continue;
                    }
                    match e.propose_cutover(
                        unit,
                        SPLIT_JOB,
                        self.cfg.raft.static_voters.clone(),
                        sprig_raft::INIT_INDEX,
                        Durability::Strict,
                    ) {
                        Ok(t) => {
                            if t.wait_applied_async().await.is_err() {
                                e.lift_cutover_fence(unit);
                            }
                        }
                        Err(err) => self.world.record(format!("ddl: cutover refused: {err}")),
                    }
                }
                Some(_) => {}
                None => {
                    if let Ok(t) =
                        e.propose_split(unit, &SplitCmd::Build(spec.clone()), Durability::Strict)
                    {
                        let _ = t.wait_applied_async().await;
                    }
                    cursor = Some(Vec::new());
                }
            }
        }
        for s in SHARDS {
            self.kick(unit_of(s));
        }
        *lock(&self.split_done) = true;
        self.world.record("ddl: the table is split four ways");
    }

    // ----- the catalog and its barrier ---------------------------------------------

    /// Each coordinator's cache of the catalog: refreshed every few tens of
    /// milliseconds while its node runs; fenced while it is down.
    async fn refresher(&self, ci: usize, until: &Mutex<bool>) {
        let rng = self.world.rng().fork();
        let node = self.cfg.coordinators[ci];
        while !*lock(until) {
            tokio::time::sleep(rng.duration(Duration::from_millis(5), Duration::from_millis(40)))
                .await;
            let v = lock(&self.catalog).version;
            let mut c = lock(&self.coords[ci]);
            c.held = if self.running(node) { v } else { 0 };
        }
    }

    /// Whether every coordinator holds version `v` with no statement of an
    /// older version in flight (a fenced one with none in flight counts).
    fn all_hold(&self, v: u64) -> bool {
        self.coords.iter().all(|c| {
            let c = lock(c);
            let oldest = c.inflight.keys().next().copied();
            match oldest {
                Some(o) => o >= v && c.held >= v,
                None => c.held == 0 || c.held >= v,
            }
        })
    }

    /// Publishes the next version with `f` applied to the states, once the
    /// current one is held everywhere; then waits until the new one is.
    async fn publish(&self, what: &str, f: impl Fn(&mut [IxState; 3])) {
        let mut waits = 0u64;
        loop {
            let v = lock(&self.catalog).version;
            if self.all_hold(v) {
                break;
            }
            waits += 1;
            if waits.is_multiple_of(500) {
                let held: Vec<String> = self
                    .coords
                    .iter()
                    .map(|c| {
                        let c = lock(c);
                        format!("held {} inflight {:?}", c.held, c.inflight)
                    })
                    .collect();
                self.world
                    .record(format!("ddl: {what} waits for version {v}: {held:?}"));
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let v = {
            let mut cat = lock(&self.catalog);
            let mut s = cat.now();
            f(&mut s);
            cat.version += 1;
            let v = cat.version;
            cat.states.insert(v, s);
            v
        };
        lock(&self.stats).versions += 1;
        self.world.record(format!("ddl: version {v}: {what}"));
        self.write_meta(v).await;
        while !self.all_hold(v) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    // ----- clients ----------------------------------------------------------------

    /// One client's statements until `deadline`.
    async fn client(&self, cid: u64, deadline: tokio::time::Instant) {
        let rng = self.world.rng().fork();
        let home = usize::try_from(cid).unwrap_or(0) % self.coords.len();
        // Which coordinator each statement goes through: its own mostly,
        // the other one at times (SE2002: it may hold an older version).
        // Its own generator, from the seed, so the main sequence stays.
        let route = SimRng::new(self.world.seed() ^ 0x5E20_0200 ^ cid);
        let mine: Vec<u64> = (0..self.cfg.rows)
            .filter(|id| id % self.cfg.clients == cid)
            .collect();
        if mine.is_empty() {
            return;
        }
        while tokio::time::Instant::now() < deadline {
            tokio::time::sleep(rng.duration(Duration::from_millis(2), Duration::from_millis(25)))
                .await;
            let ci = if route.chance(0.3) {
                (home + 1) % self.coords.len()
            } else {
                home
            };
            let v = {
                let mut c = lock(&self.coords[ci]);
                if c.held == 0 {
                    continue;
                }
                let v = c.held;
                *c.inflight.entry(v).or_default() += 1;
                v
            };
            self.check_versions(v);
            let id = *rng.pick(&mine);
            self.statement(id, v, &rng).await;
            let mut c = lock(&self.coords[ci]);
            if let Some(n) = c.inflight.get_mut(&v) {
                *n -= 1;
                if *n == 0 {
                    c.inflight.remove(&v);
                }
            }
        }
    }

    /// Invariant 1: statements in flight span at most two adjacent versions.
    fn check_versions(&self, v: u64) {
        let now = lock(&self.catalog).version;
        let mut used: BTreeSet<u64> = BTreeSet::new();
        used.insert(v);
        for c in &self.coords {
            used.extend(lock(c).inflight.keys().copied());
        }
        let lo = used.iter().next().copied().unwrap_or(now);
        if now.saturating_sub(lo) > 1 || used.len() > 2 {
            self.world.fail(format!(
                "more than two adjacent versions in use: {used:?} with version {now} current"
            ));
        }
    }

    /// One statement on row `id` at version `v`: its row, then its entries.
    #[allow(clippy::too_many_lines)] // the row, then each index and the generation as its state says
    async fn statement(&self, id: u64, v: u64, rng: &SimRng) {
        let states = lock(&self.catalog)
            .states
            .get(&v)
            .copied()
            .unwrap_or([IxState::Absent; 3]);
        let old = lock(&self.rows).get(&id).copied().flatten();
        // A statement at `backfilled` sees the switch at its view (SE2002).
        let sg = states[2];
        if sg == IxState::Backfilled && lock(&self.rewrite).1 {
            lock(&self.stats).fenced += 1;
            lock(&self.stats).refused += 1;
            return;
        }
        // Invariant 6: what the version's generation holds is the row as
        // its owner last committed it, from the rewrite's first state on
        // (the table is split by then, its shards settled).
        if sg != IxState::Absent && *lock(&self.split_done) {
            self.check_read(id, v, sg, old).await;
        }
        let new = match (old, rng.below(4)) {
            (Some((_, b)), 0) => Some((rng.below(16), b)),
            (Some((a, _)), 1) => Some((a, id * 10 + 1 + rng.below(9))),
            (Some(_), 2) => None,
            (Some(o), _) => Some((rng.below(16), o.1)),
            (None, _) => Some((rng.below(16), id * 10)),
        };
        // The rewrite (SE1665): the row as the new definition holds it.
        let conv = new.map(|(a, b)| convert(self.conv_fails, a, b));
        if matches!(conv, Some(None)) {
            match sg {
                // Under the new definition such a value is the client's error.
                IxState::Public => {
                    lock(&self.stats).refused += 1;
                    return;
                }
                // It fails the rewrite, in the write's own transaction; one
                // a version behind a switch is refused (1412).
                IxState::WriteOnly | IxState::Backfilled => {
                    let mut j = lock(&self.rewrite);
                    if j.1 {
                        lock(&self.stats).refused += 1;
                        return;
                    }
                    if !j.0 {
                        self.world
                            .record(format!("ddl: row {id}'s new value fails the rewrite"));
                    }
                    j.0 = true;
                }
                _ => {}
            }
        }
        let (key, val) = if sg == IxState::Public {
            (g_key(id), conv.clone().flatten())
        } else {
            (row_key(id), new.map(|(a, b)| row_value(a, b)))
        };
        let Some(cts) = self.write_row(id, key, val).await else {
            lock(&self.stats).refused += 1;
            return;
        };
        if let Some(was) = lock(&self.rows).insert(id, new)
            && was != new
        {
            lock(&self.before).entry(id).or_default().insert(was);
        }
        if old.map(|o| o.1) != new.map(|n| n.1) {
            self.world.record(format!(
                "ddl: row {id} b {:?} -> {:?} at v{v}",
                old.map(|o| o.1),
                new.map(|n| n.1)
            ));
        }
        // The entries, as the version's states say.
        let [sk, su, _] = states;
        let mut ops: Vec<EntryOp> = Vec::new();
        // The next generation, as the version's state says: `delete_only`
        // deletes the row's copy, `write_only` writes it (or deletes it when
        // the value doesn't convert).
        match (sg, &conv) {
            (IxState::WriteOnly | IxState::Backfilled, Some(Some(v))) => {
                ops.push((g_key(id), Some(v.clone()), None));
            }
            (IxState::DeleteOnly | IxState::WriteOnly | IxState::Backfilled, _)
                if old.is_some() =>
            {
                ops.push((g_key(id), None, None));
            }
            _ => {}
        }
        let a_changed = old.map(|o| o.0) != new.map(|n| n.0);
        let b_changed = old.map(|o| o.1) != new.map(|n| n.1);
        if a_changed {
            if sk >= IxState::DeleteOnly
                && let Some((a, _)) = old
            {
                ops.push((k_key(a, id), None, None));
            }
            if sk >= IxState::WriteOnly
                && let Some((a, _)) = new
            {
                ops.push((k_key(a, id), Some(Vec::new()), None));
            }
        }
        if b_changed {
            if su >= IxState::DeleteOnly
                && let Some((_, b)) = old
            {
                // The row's own entry (a write refuses a duplicate, and a
                // backfill over one rolls back).
                ops.push((u_key(b), None, None));
            }
            if su >= IxState::WriteOnly
                && let Some((_, b)) = new
            {
                ops.push((u_key(b), Some(id.to_be_bytes().to_vec()), None));
            }
        }
        for (k, val, only_if) in ops {
            self.write_entry(&k, val, only_if, cts).await;
        }
        lock(&self.stats).statements += 1;
    }

    /// Invariant 6 (SE2002): row `id` as the generation of a statement at
    /// version `v` (the rewrite's state there: `sg`) holds it equals `want`,
    /// the row as its owner last committed it. A read that can't be made
    /// (no leader) is skipped; one that differs is read again for a while
    /// (a leader still applying, a deposed one's version still pending)
    /// and fails the run when it still gives a value the row held before:
    /// an older generation's.
    async fn check_read(&self, id: u64, v: u64, sg: IxState, want: Option<(u64, u64)>) {
        let held = |r: Option<(u64, u64)>| {
            if sg == IxState::Public {
                r.and_then(|(a, b)| convert(self.conv_fails, a, b))
            } else {
                r.map(|(a, b)| row_value(a, b))
            }
        };
        let key = if sg == IxState::Public {
            g_key(id)
        } else {
            row_key(id)
        };
        let want = held(want);
        let mut seen = None;
        for _ in 0..100 {
            if let Some(e) = self.placed_leader(&key)
                && let Ok(mut t) = e.begin(TxnOptions::default())
            {
                let got = t.read_current(&key);
                t.rollback();
                if let Ok(got) = got {
                    let got = got.map(|b| b.to_vec());
                    if got == want {
                        lock(&self.stats).reads_checked += 1;
                        return;
                    }
                    seen = Some(got);
                }
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
        let Some(got) = seen else {
            return;
        };
        let older = lock(&self.before)
            .get(&id)
            .is_some_and(|b| b.iter().any(|r| held(*r) == got));
        if older {
            self.world.fail(format!(
                "row {id} read at v{v} ({sg:?}) holds {got:?}, an older value; its owner last committed {want:?}"
            ));
        } else {
            self.world.record(format!(
                "ddl: row {id} read at v{v} ({sg:?}) holds {got:?}, not {want:?} (a version still pending)"
            ));
        }
    }

    /// Writes row `id` (`None`: deletes it). Its commit timestamp once it
    /// is known committed; `None` when it changed nothing.
    async fn write_row(&self, id: u64, key: Vec<u8>, new: Option<Vec<u8>>) -> Option<u64> {
        let e = self.placed_leader(&key)?;
        let attempted = async {
            let mut t = e.begin(TxnOptions::default()).ok()?;
            match &new {
                Some(v) => t.put(key.clone(), v.clone()).ok()?,
                None => t.delete(key.clone()).ok()?,
            }
            Some(t.commit())
        }
        .await;
        let ticket = match attempted {
            None | Some(Err(_)) => return None,
            Some(Ok(t)) => t,
        };
        let cts = ticket.cts().0;
        if ticket.wait_async().await.is_ok() {
            return Some(cts);
        }
        // The outcome is unknown: read the row until a leader answers.
        let want = new;
        let mut tries = 0u64;
        loop {
            tokio::time::sleep(Duration::from_millis(20)).await;
            tries += 1;
            self.retrying("a row's unknown outcome", id, tries);
            let Some(e) = self.placed_leader(&key) else {
                continue;
            };
            let Ok(mut t) = e.begin(TxnOptions::default()) else {
                continue;
            };
            match t.read_current(&key) {
                Ok(v) => {
                    t.rollback();
                    return (v.map(|b| b.to_vec()) == want).then_some(cts);
                }
                Err(err) => {
                    if tries.is_multiple_of(200) {
                        self.world.record(format!("ddl: row {id} read: {err}"));
                    }
                    t.rollback();
                }
            }
        }
    }

    /// Writes one entry (`None`: deletes it; `only_if`: only while it names
    /// that row), retried until it is known done.
    async fn write_entry(
        &self,
        key: &[u8],
        val: Option<Vec<u8>>,
        only_if: Option<u64>,
        after: u64,
    ) {
        let mut tries = 0u64;
        loop {
            tries += 1;
            self.retrying("an entry", hash_of(key), tries);
            if let Some(e) = self.placed_leader(key) {
                // The statement's writes are one transaction in the
                // product (one commit timestamp across units); here they
                // are two, so the entry's commit is ordered after the
                // row's as that one would be.
                e.txn_shared().observe(Ts(after));
                let r: Result<bool, String> = async {
                    let mut t = e.begin(TxnOptions::default()).map_err(|e| e.to_string())?;
                    if let Some(id) = only_if {
                        let now = t.read_current(key).map_err(|e| e.to_string())?;
                        if now.as_deref() != Some(&id.to_be_bytes()[..]) {
                            t.rollback();
                            return Ok(true);
                        }
                    }
                    match &val {
                        Some(v) => t.put(key.to_vec(), v.clone()),
                        None => t.delete(key.to_vec()),
                    }
                    .map_err(|e| e.to_string())?;
                    let ticket = t.commit().map_err(|e| e.to_string())?;
                    // An unknown outcome is written again (the same value).
                    ticket.wait_async().await.map_err(|e| e.to_string())?;
                    Ok(true)
                }
                .await;
                match r {
                    Ok(_) => return,
                    Err(err) if tries.is_multiple_of(200) => {
                        self.world.record(format!("ddl: an entry write: {err}"));
                    }
                    Err(_) => {}
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Writes the table's layout record (version `v`) through the tenant
    /// unit's leader, as a schema change does, retried until it is known
    /// done; then it is the record's last value (invariant 7).
    async fn write_meta(&self, v: u64) {
        let key = meta_key();
        let mut tries = 0u64;
        loop {
            tries += 1;
            self.retrying("the layout record", v, tries);
            if let Some((_, e)) = self.leader(UnitId(TENANT)) {
                let done: Result<(), String> = async {
                    let mut t = e.begin(TxnOptions::default()).map_err(|e| e.to_string())?;
                    t.put(key.clone(), v.to_be_bytes().to_vec())
                        .map_err(|e| e.to_string())?;
                    t.commit()
                        .map_err(|e| e.to_string())?
                        .wait_async()
                        .await
                        .map_err(|e| e.to_string())
                }
                .await;
                match done {
                    Ok(()) => {
                        *lock(&self.meta_last) = v;
                        return;
                    }
                    Err(err) if tries.is_multiple_of(200) => {
                        self.world
                            .record(format!("ddl: a layout record write: {err}"));
                    }
                    Err(_) => {}
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Records a write retried many times (every 200th try).
    fn retrying(&self, what: &str, which: u64, tries: u64) {
        if tries.is_multiple_of(50) {
            for u in all_units() {
                self.kick(u);
            }
        }
        if tries.is_multiple_of(200) {
            self.world
                .record(format!("ddl: {what} ({which}) retried {tries} times"));
        }
    }

    // ----- leaderships --------------------------------------------------------------

    /// Moves the shards' leaderships around until `deadline`.
    async fn transfers(&self, deadline: tokio::time::Instant) {
        let rng = self.world.rng().fork();
        while tokio::time::Instant::now() < deadline {
            tokio::time::sleep(rng.duration(Duration::from_millis(300), Duration::from_secs(3)))
                .await;
            let units = all_units();
            let unit = *rng.pick(&units);
            let Some((from, _)) = self.leader(unit) else {
                continue;
            };
            let to: Vec<NodeId> = (1..=self.cfg.nodes)
                .filter(|id| *id != from && self.engine(*id).is_some())
                .collect();
            if to.is_empty() {
                continue;
            }
            let to = *rng.pick(&to);
            if let Some((_, en)) = self.member(from)
                && en.node().transfer_leader(unit.0, to).is_ok()
            {
                lock(&self.stats).transfers += 1;
            }
        }
    }

    // ----- the job driver ------------------------------------------------------------

    /// A split asked for while a job runs: refused (SE1660's exclusion).
    fn try_split(&self) {
        if *lock(&self.job_running) {
            lock(&self.stats).splits_refused += 1;
            self.world.record("ddl: a split was refused (a job runs)");
        } else {
            self.world.fail("a split was let in while a job ran");
        }
    }

    /// The four jobs, in order.
    async fn driver(&self, limit: tokio::time::Instant) {
        let rng = self.world.rng().fork();
        tokio::time::sleep(rng.duration(Duration::from_millis(500), Duration::from_secs(6))).await;
        let jobs: [(&str, usize, bool); 4] = [
            ("add k", 0, true),
            ("add u", 1, true),
            ("drop k", 0, false),
            ("rewrite", 2, true),
        ];
        let mut all = true;
        for (n, (what, ix, add)) in jobs.into_iter().enumerate() {
            *lock(&self.job_running) = true;
            let done = if ix == 2 {
                self.rewrite_rows(n as u64 + 10, &rng, limit).await
            } else if add {
                self.add_index(ix, n as u64 + 10, &rng, limit).await
            } else {
                self.drop_index(ix, &rng).await;
                lock(&self.stats).dropped += 1;
                true
            };
            *lock(&self.job_running) = false;
            if !done {
                lock(&self.stats).unfinished += 1;
                self.world
                    .record(format!("ddl: {what} didn't finish in time"));
                all = false;
                break;
            }
            self.world.record(format!("ddl: {what} done"));
            tokio::time::sleep(rng.duration(Duration::from_millis(500), Duration::from_secs(4)))
                .await;
        }
        *lock(&self.driver_done) = all;
    }

    /// Adds index `ix`: states, backfill, (unique) check, public or rolled
    /// back. False when it ran out of time.
    async fn add_index(
        &self,
        ix: usize,
        job: u64,
        rng: &SimRng,
        limit: tokio::time::Instant,
    ) -> bool {
        self.publish("delete_only", |s| s[ix] = IxState::DeleteOnly)
            .await;
        self.publish("write_only", |s| s[ix] = IxState::WriteOnly)
            .await;
        // The floor: every write committed from here on keeps the index.
        let floor = loop {
            if let Some((_, e)) = self.leader(UnitId(TENANT)) {
                break e.txn_shared().visible_ts().0;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        if rng.chance(0.5) {
            self.try_split();
        }
        let mut record: BTreeMap<u32, Progress> =
            SHARDS.iter().map(|s| (*s, Progress::default())).collect();
        let mut views: BTreeMap<u32, (NodeId, sprig_engine::txn::Txn)> = BTreeMap::new();
        while record.values().any(|p| !p.done) {
            if tokio::time::Instant::now() > limit {
                return false;
            }
            if rng.chance(0.02) {
                // The driver crashes: its views go; each shard resumes from
                // the record, or (half the time) starts again.
                lock(&self.stats).crashes += 1;
                views.clear();
                for p in record.values_mut() {
                    if !p.done && rng.chance(0.5) {
                        *p = Progress::default();
                        lock(&self.stats).restarts += 1;
                    }
                }
            }
            let shard = *rng.pick(&SHARDS);
            if record[&shard].done {
                continue;
            }
            match self
                .backfill_batch(ix, job, shard, floor, &mut record, &mut views)
                .await
            {
                Ok(()) => {
                    // Paced, so faults land mid-backfill.
                    tokio::time::sleep(
                        rng.duration(Duration::from_millis(10), Duration::from_millis(150)),
                    )
                    .await;
                }
                Err(why) => {
                    self.world
                        .record(format!("ddl: backfill of shard {shard}: {why}"));
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
        }
        drop(views);
        if ix == 1 {
            // Every row must find its own entry from a newer snapshot.
            let ok = loop {
                if tokio::time::Instant::now() > limit {
                    return false;
                }
                if let Some(ok) = self.verify_unique() {
                    break ok;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            };
            *lock(&self.unique_public) = Some(ok);
            if !ok {
                self.world
                    .record("ddl: a duplicate: the unique build rolls back");
                self.publish("delete_only (roll back)", |s| s[ix] = IxState::DeleteOnly)
                    .await;
                self.publish("absent (roll back)", |s| s[ix] = IxState::Absent)
                    .await;
                self.delete_entries(ix).await;
                lock(&self.stats).rolled_back += 1;
                return true;
            }
        }
        self.publish("public", |s| s[ix] = IxState::Public).await;
        lock(&self.stats).public += 1;
        true
    }

    /// The rewrite (N2 M16 step 5b, SE1665): the next generation's states,
    /// its backfill (each row converted), then the switch, or a roll back
    /// when a value didn't convert (the backfill's, or a writer's mark).
    /// False when it ran out of time.
    async fn rewrite_rows(&self, job: u64, rng: &SimRng, limit: tokio::time::Instant) -> bool {
        self.publish("delete_only (rewrite)", |s| s[2] = IxState::DeleteOnly)
            .await;
        self.publish("write_only (rewrite)", |s| s[2] = IxState::WriteOnly)
            .await;
        let floor = loop {
            if let Some((_, e)) = self.leader(UnitId(TENANT)) {
                break e.txn_shared().visible_ts().0;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        };
        if rng.chance(0.5) {
            self.try_split();
        }
        let mut record: BTreeMap<u32, Progress> =
            SHARDS.iter().map(|s| (*s, Progress::default())).collect();
        let mut views: BTreeMap<u32, (NodeId, sprig_engine::txn::Txn)> = BTreeMap::new();
        let mut failed = false;
        while !failed && record.values().any(|p| !p.done) {
            if tokio::time::Instant::now() > limit {
                return false;
            }
            if rng.chance(0.02) {
                lock(&self.stats).crashes += 1;
                views.clear();
                for p in record.values_mut() {
                    if !p.done && rng.chance(0.5) {
                        *p = Progress::default();
                        lock(&self.stats).restarts += 1;
                    }
                }
            }
            let shard = *rng.pick(&SHARDS);
            if record[&shard].done {
                continue;
            }
            match self
                .backfill_batch(2, job, shard, floor, &mut record, &mut views)
                .await
            {
                Ok(()) => {
                    tokio::time::sleep(
                        rng.duration(Duration::from_millis(10), Duration::from_millis(150)),
                    )
                    .await;
                }
                Err(why) if why.contains(CONVERT) => {
                    self.world
                        .record(format!("ddl: the rewrite's backfill: {why}"));
                    failed = true;
                }
                Err(why) => {
                    self.world
                        .record(format!("ddl: rewrite backfill of shard {shard}: {why}"));
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
        }
        drop(views);
        // Backfilled, held everywhere, before the switch (SE2002).
        if !failed && !lock(&self.rewrite).0 {
            self.publish("backfilled (rewrite)", |s| s[2] = IxState::Backfilled)
                .await;
        }
        // The switch reads the record's mark under its lock and marks it
        // switched in the same step.
        let switch = {
            let mut j = lock(&self.rewrite);
            if !failed && !j.0 {
                j.1 = true;
            }
            j.1
        };
        if !switch {
            self.world.record("ddl: the rewrite rolls back");
            self.publish("delete_only (rewrite roll back)", |s| {
                s[2] = IxState::DeleteOnly;
            })
            .await;
            self.publish("absent (rewrite roll back)", |s| s[2] = IxState::Absent)
                .await;
            self.delete_entries(2).await;
            lock(&self.stats).rewrites_rolled_back += 1;
            return true;
        }
        self.publish("switched (rewrite)", |s| s[2] = IxState::Public)
            .await;
        // Every statement holds the switch: the old generation goes.
        self.delete_entries(3).await;
        lock(&self.stats).rewritten += 1;
        true
    }

    /// One batch of shard `shard`'s backfill on its leader: its rows at its
    /// snapshot after the resume key, their entries written by `Ingest` at
    /// the snapshot through the entries' units' leaders.
    #[allow(clippy::too_many_lines)] // the snapshot, the read, its gate, the entries
    async fn backfill_batch(
        &self,
        ix: usize,
        job: u64,
        shard: u32,
        floor: u64,
        record: &mut BTreeMap<u32, Progress>,
        views: &mut BTreeMap<u32, (NodeId, sprig_engine::txn::Txn)>,
    ) -> Result<(), String> {
        let unit = unit_of(shard);
        let Some((node, e)) = self.leader(unit) else {
            self.kick(unit);
            return Err("no leader".into());
        };
        let p = record.get(&shard).cloned().unwrap_or_default();
        // The shard's snapshot: the one it read at, if its leader holds it,
        // else a new one no older than the floor (the shard starts again).
        let at = if p.at != 0 && views.get(&shard).is_some_and(|(n, _)| *n == node) {
            p.at
        } else {
            let at = if p.at != 0 {
                p.at
            } else {
                floor.max(e.txn_shared().visible_ts().0)
            };
            match e.begin_at(TxnOptions::default(), Ts(at)) {
                Ok(v) => {
                    views.insert(shard, (node, v));
                    at
                }
                Err(err) if err.code() == Some(SprigCode::ShardMoved) => {
                    record.insert(shard, Progress::default());
                    lock(&self.stats).restarts += 1;
                    return Err(format!("snapshot {at} gone: {err}"));
                }
                Err(err) => return Err(err.to_string()),
            }
        };
        // The leader confirms it leads with its commits applied (the
        // gateway's `backfill_peer::confirm_leading`); then the snapshot
        // (maybe the floor, ahead of this node's views) is caught up to: the
        // clock goes to it, and the read waits for commits at or below it
        // (`backfill_peer::catch_up`).
        match e.follower_read(unit) {
            Ok(None) => {}
            Ok(Some(_)) => return Err("not the leader any more".into()),
            Err(err) => return Err(format!("leadership not confirmed: {err}")),
        }
        e.txn_shared().observe(Ts(at));
        if e.txn_shared().visible_ts().0 < at {
            return Err(format!("commits at or below {at} are in flight here"));
        }
        let Some((_, view)) = views.get_mut(&shard) else {
            return Err("no view".into());
        };
        let rows_prefix = prefix(shard, OBJECT, kind::PRIMARY, 0);
        let start = match &p.resume {
            Some(k) => keys::prefix_end(k).unwrap_or_default(),
            None => rows_prefix.clone(),
        };
        let end = keys::prefix_end(&rows_prefix).unwrap_or_default();
        let got = view
            .scan(
                &KeyRange::new(start, end),
                Dir::Forward,
                self.cfg.batch,
                ReadMode::Snapshot,
            )
            .map_err(|e| e.to_string())?;
        // As the gateway does: nothing is written from a version read while
        // it is still pending (a deposed leader's in-flight commit); the
        // view goes, and the next batch reads at the snapshot again.
        let gate = view.reply_gate();
        if !gate.is_durable() {
            let ok = matches!(
                tokio::time::timeout(Duration::from_secs(5), gate.wait_async()).await,
                Ok(Ok(()))
            );
            if !ok {
                views.remove(&shard);
                return Err("a version read at the snapshot isn't durable".into());
            }
        }
        let mut entries = Vec::with_capacity(got.len());
        for (k, v) in &got {
            let (Some(id), Some((a, b))) = (id_of(&k[..]), decode_row(v)) else {
                return Err("a row that doesn't decode".into());
            };
            entries.push(match ix {
                0 => (k_key(a, id), Vec::new()),
                1 => (u_key(b), id.to_be_bytes().to_vec()),
                // The rewrite: the row, converted, in the next generation.
                _ => match convert(self.conv_fails, a, b) {
                    Some(copy) => (g_key(id), copy),
                    None => return Err(format!("row {id} {CONVERT}")),
                },
            });
        }
        if !entries.is_empty() {
            self.ingest(&e, job, at, entries).await?;
        }
        lock(&self.stats).batches += 1;
        self.world.record(format!(
            "ddl: index {ix} shard {shard} batch at {at} on n{node}: rows {:?}",
            got.iter().filter_map(|(k, _)| id_of(k)).collect::<Vec<_>>()
        ));
        let last = got.last().map(|(k, _)| k.clone());
        let done = got.len() < self.cfg.batch;
        record.insert(
            shard,
            Progress {
                at,
                resume: last.or(p.resume),
                done,
            },
        );
        if done {
            views.remove(&shard);
        }
        Ok(())
    }

    /// Writes `entries` (logical keys) as versions at `at` through their
    /// units' leaders, grouped where `e` places them.
    async fn ingest(
        &self,
        e: &Engine,
        job: u64,
        at: u64,
        entries: Vec<(Vec<u8>, Vec<u8>)>,
    ) -> Result<(), String> {
        for g in e.ingest_groups(TENANT, entries) {
            let mut tries = 0;
            loop {
                tries += 1;
                if tries > 50 {
                    return Err(format!(
                        "unit {:#x}'s leader never took the entries",
                        g.unit.0
                    ));
                }
                let Some((_, le)) = self.leader(g.unit) else {
                    self.kick(g.unit);
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    continue;
                };
                let r = match le.propose_ingest(
                    g.unit,
                    job,
                    at,
                    g.split_epoch,
                    g.entries.clone(),
                    Durability::Strict,
                ) {
                    Ok(t) => t.wait_applied_async().await,
                    Err(err) => Err(err),
                };
                match r {
                    Ok(()) => {
                        // As the gateway does (`backfill_peer::catch_up`):
                        // the leader's views see the entries before the
                        // batch counts as written.
                        let sh = le.txn_shared();
                        sh.observe(Ts(at));
                        let until = tokio::time::Instant::now() + Duration::from_secs(5);
                        while sh.visible_ts().0 < at {
                            if tokio::time::Instant::now() >= until {
                                return Err("the entries' leader didn't catch up".into());
                            }
                            tokio::time::sleep(Duration::from_millis(1)).await;
                        }
                        break;
                    }
                    Err(err) if err.code() == Some(SprigCode::ShardBusy) => {
                        return Err(format!("unit {:#x}'s shards changed: {err}", g.unit.0));
                    }
                    Err(_) => tokio::time::sleep(Duration::from_millis(20)).await,
                }
            }
        }
        Ok(())
    }

    /// The unique check, as the gateway makes it (SE1662) with
    /// `replication.global_snapshot` on: one snapshot (the tenant leader's
    /// visible timestamp), each shard's rows read on its leader and each
    /// row's entry on its unit's leader, every leader first catching up to
    /// the snapshot (the engine's reads at a timestamp). Every row with its
    /// `b` must find its own entry. `None` when a leader can't be read now.
    fn verify_unique(&self) -> Option<bool> {
        let (_, home) = self.leader(UnitId(TENANT))?;
        let at = home.txn_shared().visible_ts().0;
        let view_on = |e: &Engine, unit: UnitId| -> Option<sprig_engine::txn::Txn> {
            // A read at a timestamp on a leader (S3's read_at): leadership
            // confirmed with its commits applied, then caught up.
            if e.follower_read(unit).ok()?.is_some() {
                return None;
            }
            e.txn_shared().observe(Ts(at));
            (e.txn_shared().visible_ts().0 >= at).then_some(())?;
            e.begin_at(TxnOptions::default(), Ts(at)).ok()
        };
        let mut seen = 0usize;
        for shard in SHARDS {
            let (_, eng) = self.leader(unit_of(shard))?;
            let mut view = view_on(&eng, unit_of(shard))?;
            let rows_of = prefix(shard, OBJECT, kind::PRIMARY, 0);
            let rows = view
                .scan(
                    &KeyRange::prefix(&rows_of),
                    Dir::Forward,
                    1 << 20,
                    ReadMode::Snapshot,
                )
                .ok()?;
            view.rollback();
            for (k, v) in rows {
                let (id, (_, b)) = (id_of(&k)?, decode_row(&v)?);
                seen += 1;
                let groups = eng.ingest_groups(TENANT, vec![(u_key(b), Vec::new())]);
                let group = groups.first()?;
                let (_, le) = self.leader(group.unit)?;
                let phys = group.entries.first()?.0.clone();
                let mut entry_view = view_on(&le, group.unit)?;
                let end = keys::prefix_end(&phys).unwrap_or_default();
                let got = entry_view
                    .scan(
                        &KeyRange::new(phys.clone(), end),
                        Dir::Forward,
                        1,
                        ReadMode::Snapshot,
                    )
                    .ok()?;
                entry_view.rollback();
                let got = got.into_iter().find(|(k, _)| *k == phys).map(|(_, v)| v);
                if got.as_deref() != Some(&id.to_be_bytes()[..]) {
                    self.world.record(format!(
                        "ddl: row {id} (b {b}) doesn't find its unique entry at {at} (found {got:?}; the clients' copy {:?})",
                        lock(&self.rows).get(&id)
                    ));
                    return Some(false);
                }
            }
        }
        self.world
            .record(format!("ddl: the unique check read {seen} rows at {at}"));
        Some(true)
    }

    /// Drops index `ix`: `write_only`, `delete_only`, `absent`, then its
    /// entries go.
    async fn drop_index(&self, ix: usize, rng: &SimRng) {
        self.publish("write_only (drop)", |s| s[ix] = IxState::WriteOnly)
            .await;
        if rng.chance(0.5) {
            self.try_split();
        }
        self.publish("delete_only (drop)", |s| s[ix] = IxState::DeleteOnly)
            .await;
        self.publish("absent (drop)", |s| s[ix] = IxState::Absent)
            .await;
        self.delete_entries(ix).await;
    }

    /// Deletes every entry of index `ix` in every shard unit, on its leader.
    async fn delete_entries(&self, ix: usize) {
        // 2: the next generation's rows; 3: the old generation's.
        let (k, i) = match ix {
            0 => (kind::SECONDARY, IX_K),
            1 => (kind::UNIQUE, IX_U),
            2 => (kind::PRIMARY, GEN),
            _ => (kind::PRIMARY, 0),
        };
        for shard in SHARDS {
            let unit = unit_of(shard);
            let mut tries = 0u64;
            loop {
                tries += 1;
                self.retrying("an index's entries' delete", u64::from(shard), tries);
                let Some((_, e)) = self.leader(unit) else {
                    self.kick(unit);
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    continue;
                };
                let r: Result<(), String> = async {
                    let mut t = e.begin(TxnOptions::default()).map_err(|e| e.to_string())?;
                    let got = t
                        .scan(
                            &KeyRange::prefix(&prefix(shard, OBJECT, k, i)),
                            Dir::Forward,
                            1 << 20,
                            ReadMode::Snapshot,
                        )
                        .map_err(|e| e.to_string())?;
                    for (key, _) in got {
                        t.delete(key).map_err(|e| e.to_string())?;
                    }
                    let ticket = t.commit().map_err(|e| e.to_string())?;
                    ticket.wait_async().await.map_err(|e| e.to_string())
                }
                .await;
                match r {
                    Ok(()) => break,
                    Err(err) if tries.is_multiple_of(200) => {
                        self.world.record(format!(
                            "ddl: shard {shard}'s entries' delete: {err} [{}]",
                            self.unit_state(unit)
                        ));
                    }
                    Err(_) => {}
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    }

    // ----- the run ----------------------------------------------------------------

    /// The rows, the split, then the clients, the transfers and the jobs.
    pub async fn run_workload(self: &Arc<Self>) {
        self.init().await;
        let rng = self.world.rng().fork();
        self.split(&rng).await;
        let deadline = tokio::time::Instant::now() + self.cfg.workload;
        let stop = Arc::new(Mutex::new(false));
        let mut tasks = Vec::new();
        for ci in 0..self.coords.len() {
            let (me, stop) = (Arc::clone(self), Arc::clone(&stop));
            tasks.push(
                self.world
                    .spawn(&format!("ddl coordinator {ci}"), async move {
                        me.refresher(ci, &stop).await;
                    }),
            );
        }
        let mut work = Vec::new();
        for cid in 0..self.cfg.clients {
            let me = Arc::clone(self);
            work.push(self.world.spawn(&format!("ddl client {cid}"), async move {
                me.client(cid, deadline).await;
            }));
        }
        let me = Arc::clone(self);
        work.push(self.world.spawn("ddl transfers", async move {
            me.transfers(deadline).await;
        }));
        let me = Arc::clone(self);
        let limit = deadline + Duration::from_secs(90);
        work.push(self.world.spawn("ddl driver", async move {
            me.driver(limit).await;
        }));
        for (i, t) in work.into_iter().enumerate() {
            let _ = t.await;
            self.world.record(format!("ddl: task {i} ended"));
        }
        *lock(&stop) = true;
        for t in tasks {
            let _ = t.await;
        }
    }

    async fn nudge(&self, unit: UnitId) {
        let Some((_, e)) = self.leader(unit) else {
            self.kick(unit);
            return;
        };
        if unit == UnitId(TENANT)
            && let Ok(mut t) = e.begin(TxnOptions::default())
        {
            let mut k = prefix(0, STAY, kind::PRIMARY, 0);
            k.extend_from_slice(&2u64.to_be_bytes());
            let _ = t.put(k, b"nudge".to_vec());
            if let Ok(c) = t.commit() {
                let _ = c.wait_async().await;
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

    /// Heals everything, lets the replicas converge, and checks the
    /// invariants.
    ///
    /// # Errors
    /// An invariant broke.
    #[allow(clippy::too_many_lines)] // convergence, then each invariant in turn
    pub async fn check(self: &Arc<Self>) -> Result<DdlRunStats, super::SimError> {
        self.world.heal_all().await;
        let failures = self.world.failures();
        if !failures.is_empty() {
            return Err(failures.join("; ").into());
        }
        if !*lock(&self.split_done) {
            return Err("the split never finished".into());
        }
        let units = all_units();
        let ids: Vec<NodeId> = (1..=self.cfg.nodes).collect();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(90);
        loop {
            let mut ok = true;
            for u in &units {
                let sums: Vec<_> = ids
                    .iter()
                    .filter_map(|id| self.engine(*id))
                    .filter_map(|e| {
                        e.unit_checksum(*u)
                            .ok()
                            .map(|c| (c, e.consensus().applied_index(*u)))
                    })
                    .collect();
                let same = sums.windows(2).all(|w| w[0] == w[1]);
                if !same || sums.len() != ids.len() || self.leader(*u).is_none() {
                    ok = false;
                    self.nudge(*u).await;
                }
            }
            if ok {
                break;
            }
            if tokio::time::Instant::now() > deadline {
                return Err("the replicas didn't converge".into());
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        // Invariant 7 (SE1672 (a)): the layout record is in the tenant's
        // unit, at its last version, and in no shard.
        let want_meta = *lock(&self.meta_last);
        if want_meta > 0 {
            let (_, home) = self
                .leader(UnitId(TENANT))
                .ok_or("no leader of the tenant's unit")?;
            let mk = meta_key();
            let at_home = live(&home, &KeyRange::prefix(&mk));
            let got = at_home.get(&tail(&mk)).cloned();
            if got.as_deref() != Some(&want_meta.to_be_bytes()[..]) {
                return Err(format!(
                    "the layout record in the tenant's unit is {got:?}, not version {want_meta}"
                )
                .into());
            }
            for s in SHARDS {
                let Some((_, e)) = self.leader(unit_of(s)) else {
                    continue;
                };
                let mut sk = prefix(s, OBJECT, kind::META, 0);
                sk.truncate(17);
                if !live(&e, &KeyRange::prefix(&sk)).is_empty() {
                    return Err(format!("shard {s} holds the table's META keys").into());
                }
            }
        }
        // The final rows, from each shard's leader.
        let mut rows: BTreeMap<u64, (u64, u64)> = BTreeMap::new();
        let mut entries: [BTreeMap<Vec<u8>, Vec<u8>>; 2] = [BTreeMap::new(), BTreeMap::new()];
        // The rewrite (SE1665): once switched the rows are the next
        // generation's (each `b` one up), and the old generation is empty;
        // rolled back (absent), the next generation is empty.
        let sg = lock(&self.catalog).now()[2];
        let (gen_now, gen_other) = if sg == IxState::Public {
            (GEN, Some(0))
        } else if sg == IxState::Absent {
            (0, Some(GEN))
        } else {
            (0, None)
        };
        if matches!(sg, IxState::DeleteOnly | IxState::WriteOnly) && *lock(&self.driver_done) {
            return Err(format!("the rewrite ended {sg:?} with its job done").into());
        }
        let mut converted: BTreeMap<u64, Vec<u8>> = BTreeMap::new();
        for shard in SHARDS {
            let (_, e) = self
                .leader(unit_of(shard))
                .ok_or_else(|| format!("shard {shard} has no leader"))?;
            if let Some(g) = gen_other {
                let left = live(
                    &e,
                    &KeyRange::prefix(&prefix(shard, OBJECT, kind::PRIMARY, g)),
                );
                if !left.is_empty() {
                    return Err(format!(
                        "generation {g} kept {} rows with the rewrite {sg:?}",
                        left.len()
                    )
                    .into());
                }
            }
            for (t, v) in live(
                &e,
                &KeyRange::prefix(&prefix(shard, OBJECT, kind::PRIMARY, gen_now)),
            ) {
                let mut k = prefix(0, OBJECT, kind::PRIMARY, 0);
                k.truncate(12);
                k.extend_from_slice(&t);
                let id = id_of(&k).ok_or("a row key that doesn't decode")?;
                let mut r = decode_row(&v).ok_or("a row that doesn't decode")?;
                if gen_now == GEN {
                    converted.insert(id, v.clone());
                    r.1 = r.1.wrapping_sub(1);
                }
                if rows.insert(id, r).is_some() {
                    return Err(format!("row {id} is in two shards").into());
                }
            }
            for (j, (k, i)) in [(kind::SECONDARY, IX_K), (kind::UNIQUE, IX_U)]
                .into_iter()
                .enumerate()
            {
                for (t, v) in live(&e, &KeyRange::prefix(&prefix(shard, OBJECT, k, i))) {
                    if entries[j].insert(t.clone(), v).is_some() {
                        return Err("an index entry is in two shards".into());
                    }
                }
            }
        }
        // The clients' last commits are the rows.
        let want_rows: BTreeMap<u64, (u64, u64)> = lock(&self.rows)
            .iter()
            .filter_map(|(id, r)| r.map(|r| (*id, r)))
            .collect();
        if rows != want_rows {
            return Err(format!(
                "rows differ from the clients' last commits: {rows:?} vs {want_rows:?}"
            )
            .into());
        }
        // A switched generation is a fresh conversion of the final rows.
        if gen_now == GEN {
            for (id, (a, b)) in &want_rows {
                if converted.get(id) != convert(self.conv_fails, *a, *b).as_ref() {
                    return Err(format!(
                        "row {id}'s copy in the next generation isn't its conversion"
                    )
                    .into());
                }
            }
        }
        let states = lock(&self.catalog).now();
        let fresh_k: BTreeMap<Vec<u8>, Vec<u8>> = rows
            .iter()
            .map(|(id, (a, _))| (tail(&k_key(*a, *id)), Vec::new()))
            .collect();
        let mut fresh_u: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
        let mut dup = false;
        for (id, (_, b)) in &rows {
            dup |= fresh_u
                .insert(tail(&u_key(*b)), id.to_be_bytes().to_vec())
                .is_some();
        }
        for (j, fresh) in [(0usize, &fresh_k), (1, &fresh_u)] {
            match states[j] {
                IxState::Public => {
                    if j == 1 && dup {
                        return Err("a public unique index over duplicate values".into());
                    }
                    if &entries[j] != fresh {
                        let extra: Vec<_> = entries[j]
                            .keys()
                            .filter(|k| !fresh.contains_key(*k))
                            .take(3)
                            .collect();
                        let missing: Vec<_> = fresh
                            .keys()
                            .filter(|k| !entries[j].contains_key(*k))
                            .take(3)
                            .collect();
                        return Err(format!(
                            "index {j} isn't a fresh build of the rows: {} entries vs {}; extra {extra:?}, missing {missing:?}",
                            entries[j].len(),
                            fresh.len()
                        )
                        .into());
                    }
                }
                IxState::Absent => {
                    if !entries[j].is_empty() {
                        return Err(format!(
                            "index {j} ended absent with {} entries left",
                            entries[j].len()
                        )
                        .into());
                    }
                }
                s => {
                    // A job the run ended in the middle of.
                    if *lock(&self.driver_done) {
                        return Err(format!("index {j} ended {s:?} with its job done").into());
                    }
                }
            }
        }
        if *lock(&self.unique_public) == Some(true) && states[1] != IxState::Public {
            return Err("the unique build went public but isn't".into());
        }
        Ok(lock(&self.stats).clone())
    }
}

/// One run: the workload under the plan, then the checks.
///
/// # Errors
/// An invariant broke.
pub async fn body(world: World, plan: FaultPlan, cfg: DdlSimConfig) -> SimResult {
    let c = DdlCluster::start(&world, cfg);
    let w = Arc::clone(&c);
    tokio::join!(world.run_plan(&plan), w.run_workload());
    let s = c.check().await?;
    c.cleanup();
    world.record(format!("stats {s:?}"));
    Ok(())
}
