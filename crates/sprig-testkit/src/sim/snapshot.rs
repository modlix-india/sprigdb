//! Reads at one timestamp across shards under deterministic simulation
//! (N2 M12): a bank over a table split into four shard units, on three nodes
//! whose clocks are skewed and drift, while the fault plan kills, pauses and
//! partitions them and steps their clocks.
//!
//! **The model.** Each node runs the real engine (transactions, the hybrid
//! clock, read views, the commit protocol across units, the in-memory store
//! rebuilt from its log), its log stepped by a task of the node and written
//! through `SimDisk`, so a kill keeps every synced write and a seed-chosen
//! part of the rest. Every node's clock is the world's clock for it: an
//! offset from true time drawn per run (and again at each restart), a rate
//! error (drift), and the plan's clock steps.
//!
//! At setup every node writes the same accounts into the tenant's table and
//! splits it into four shards (one split job: build, copy, cutover), so every
//! node holds the table already split, with rows placed by the engine
//! (SE586). Each shard is then served by one node, its *owner*; the other
//! copies are never read or written again.
//!
//! Units here are not Raft-replicated: a commit across replicated units
//! waits for its prepare records on the calling thread
//! (`CommitPath::settle`), which the simulator's one thread can't do (its
//! Raft tasks would never run), which is also why `sim::shards` keeps
//! `two_rows` at 0. Without cross-shard transfers the bank's total would say
//! nothing about cuts across units, so this simulation keeps the commit
//! protocol and leaves replication to `sim::repl`, `sim::raft` and
//! `sim::shards`. A killed owner's shards are unavailable until it restarts.
//!
//! **Paths.** Today's paths (`spread` and `global_snapshot` off, the
//! defaults): every shard is owned by the tenant's home node (shard leaders
//! follow the home, SE584), so every transaction runs there; clients on the
//! other nodes forward to it over the simulated network (M7). With `spread`
//! (seam S1a) the shards are owned round-robin by the three nodes, and with
//! `global_snapshot` (seam S3, M12 steps 3–5, SE1612, SE1613) a reader's
//! transaction runs on the home and reads shards owned elsewhere at its read
//! timestamp on their owners (`Engine::read_at_keys` / `read_at_scan`, the
//! engine side of `UnitPeer`), with the view's uncertainty window, restarting
//! on an uncertainty conflict. Until S2 a transfer commits where both its
//! shards are owned, so with `spread` transfers pick accounts on shards one
//! node owns (shards 2 and 5 on the home make the commits across units).
//! `spread` needs `global_snapshot` (reads of shards owned elsewhere).
//!
//! **The workload.** Writers transfer amounts between two accounts, on
//! different shards most of the time (a commit across units), locking both
//! rows in key order and waiting for durability before the client is
//! answered. Readers sum every account in one transaction, by point reads
//! (one at a time, with pauses between them, so transfers commit during the
//! read), by one multi-key read, or by a scan of the table's logical range
//! (the engine merges the shards back).
//!
//! **Invariants**, checked on every read and once more after the run heals:
//!
//! 1. Every snapshot read returns every account and sums to the bank's total.
//! 2. No read sees part of a commit: when a read sees a transfer's write to
//!    one account, it sees its write to the other (or a later one).
//! 3. A read that started after a transfer was acknowledged (in simulated
//!    true time) sees it.
//! 4. Uncertainty restarts and 1213s are counted and reported (none can
//!    happen on today's paths but deadlocks; transfers lock in key order).
//! 5. Acknowledged transfers' commit timestamps rise with each account's
//!    write order, across restarts and clock steps (the clock starts above
//!    every stored version), and once healed nothing is left prepared.
//!
//! **S2 (`remote_participant`, N2 M13 step 3).** With spread owners and the
//! global snapshot, transfers between shards owned by different nodes run
//! on the home as coordinator: rows of shards owned elsewhere are locked
//! through a proxy on their owner (`Engine::part_lock`), each owner prepares
//! its share in its own log (`Engine::part_prepare`), the commit point is
//! the home's (the tenant's unit anchors), and the owners are resolved by
//! pushes or ask the home for the outcome (`Engine::part_resolve`,
//! `Engine::anchor_outcome`), through an in-process participant that
//! refuses across partitions and to stopped nodes. Kills hit coordinators
//! and participants alike; the invariants don't change.
//!
//! **Resharding (`reshard`, SE2140).** With every shard on the home, a
//! driver on the home merges shards 2 and 3 into shard 6 and then splits
//! shard 5 into shards 7 and 8 while the transfers run, step by step from
//! each source's state in the home's store (a kill of the home only delays
//! it). Transfers lock their rows, pause, then write them, and many of them
//! cross the merging shards (commits across units with prepare records on
//! a source as it cuts over): a transfer whose read and write straddle a
//! cutover must not commit its old read over a newer one in the rows' new
//! shard. An auditor on the home share-locks an account, pauses, and then
//! reads it at a read view opened after the lock: nobody can have
//! committed that row in between, so the view must show the row it locked,
//! cutover or not (SE2190). The invariants don't change.
//!
//! **Copy reads (`copy_reads`, SE2230).** With spread owners and the
//! global snapshot, readers run their reads under a read policy (a reader
//! session's statement: exact or bounded, drawn per read), and the home's
//! copies of the shards owned elsewhere are offered as ready copies
//! (`UnitReader::copy_ready`), so the engine's copy path
//! (`Engine::with_copy_reads`, the copies' waits run side by side for a
//! scan) decides every such read. Those copies are the setup's and never
//! written again, and units here aren't Raft-replicated, so a copy read
//! that answered from them would be stale: every read must still go to the
//! owner, and the invariants don't change.
//!
//! **A reference table (`reference`, SE2466, SE2569).** The bank has
//! [`REF_ACCOUNTS`] more accounts in a table of their own, which setup
//! moves out of the tenant's unit by an ordinary single-target split of
//! shard 0 into the tenant's reference unit (`shards::REFERENCE_SHARD`).
//! Transfers between those accounts and the split table's commit across
//! units; the reference unit has an owner like a shard (spread: `n2`),
//! and every node's statements (not only reader sessions) read it through
//! the engine's copy path for reference units, the copy here offered as
//! ready. Units here aren't Raft-replicated, so every copy but the owner's
//! is the setup's, never written again: every such read must still be
//! answered by the owner (the copy path falls back, and says so), and the
//! invariants don't change.
//!
//! (When the clock stop exists, M12 step 8: a node beyond the clock bound
//! stops serving and none of its reads are counted. `SnapshotRunStats`
//! already counts reads served by a node a clock probe would find beyond
//! 80% of `max_offset_ms` against a majority.)

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use sprig_common::time::Clock as _;
use sprig_common::{ErrorKind, SprigError};
use sprig_engine::keys::{KeyPrefix, KeyRange, kind};
use sprig_engine::log::{Durability, SimDisk, SyncMode};
use sprig_engine::shards::{self, SplitCmd, SplitSpec, Target};
use sprig_engine::txn::hlc::CommonClock;
use sprig_engine::txn::participant::{Done, OtherShare, PartFuture};
use sprig_engine::txn::remote::uncertain_of;
use sprig_engine::txn::{
    CommitPath, Dir, DurableTicket, LockOp, LockReply, LockRequest, Locked, OutcomeReq, PartRef,
    PartResult, PrepareReq, ReadAt, ReadMode, RemoteOutcome, RemoteRead, ResolveReq, ScanPage,
    ScanReq, Txn, TxnOptions, UnitParticipant, UnitReader,
};
use sprig_engine::{Engine, EngineClock, EngineConfig, StoreKind, UnitId, WeakEngine};

use super::clock::SIM_EPOCH_SECS;
use super::{FaultKind, FaultPlan, PlannedFault, SimResult, SimRng, World};
use crate::faults::Node;

/// Runs started in this process: each gets its own directory, since tests
/// running at once may run the same seed.
static RUNS: AtomicU64 = AtomicU64::new(0);

/// The bank's tenant (away from the other suites' ids).
const TENANT: u64 = 9_300;
/// The accounts table.
const OBJECT: u32 = 1;
/// The four shards the table is split into.
const SHARDS: [u32; 4] = [2, 3, 4, 5];
/// The split job that makes them.
const JOB: u64 = 1;
/// `reference`: the reference table.
const REF_OBJECT: u32 = 2;
/// `reference`: its accounts, ids from [`REF_BASE`].
pub const REF_ACCOUNTS: u64 = 4;
/// `reference`: the first reference account's id (the table's accounts
/// are `0..accounts`).
const REF_BASE: u64 = 1 << 32;
/// `reference`: the split that moves the reference table into the
/// tenant's reference unit.
const REF_JOB: u64 = 9;

/// The simulated cluster's shape, clocks and workload.
#[derive(Debug, Clone)]
#[allow(clippy::struct_excessive_bools)]
pub struct SnapshotSimConfig {
    /// Nodes, `n1`..`nN`; `n1` is the tenant's home.
    pub nodes: u64,
    /// Accounts in the bank.
    pub accounts: u64,
    /// Each account's opening balance.
    pub opening: i64,
    /// Writer tasks (transfers), spread over the nodes.
    pub writers: u64,
    /// Reader tasks (sums), spread over the nodes.
    pub readers: u64,
    /// How long the workload runs.
    pub workload: Duration,
    /// Faults in the plan (kills, pauses, partitions, slow links, clock
    /// steps).
    pub faults: usize,
    /// `replication.max_offset_ms`: the bound on any two nodes' clocks.
    pub max_offset_ms: i64,
    /// Each node's clock is off true time by up to this much either way
    /// (drawn per run and at each restart): half the bound keeps any two
    /// within it.
    pub skew_ms: i64,
    /// Each node's clock runs fast or slow by up to this many parts per
    /// million.
    pub drift_ppm: i64,
    /// Share of the plan's clock steps that go beyond the bound (up to
    /// twice it).
    pub beyond_bound: f64,
    /// Share of transfers between accounts on different shards (commits
    /// across units).
    pub cross_shard: f64,
    /// Shard owners spread over the nodes (seam S1a); needs
    /// `global_snapshot`.
    pub spread: bool,
    /// Reads of shards owned elsewhere at one timestamp, with uncertainty
    /// restarts (seam S3, M12 steps 3–5).
    pub global_snapshot: bool,
    /// Transfers across shards owned by different nodes through the remote
    /// participant (seam S2); needs `spread` and `global_snapshot`.
    pub remote_participant: bool,
    /// Sessions on any node (N2P-10, SE1628): a transfer and a read run on
    /// the client's own node as coordinator, which may own none of the
    /// shards (the owner of the busiest one then coordinates the commit);
    /// needs `remote_participant`.
    pub sessions_anywhere: bool,
    /// With `spread`: node 2 owns two shards (owners n1, n2, n2, n3), so a
    /// commit coordinated on the home prepares two units on one remote
    /// node (one participant entry for both there).
    pub two_on_one: bool,
    /// For the checker's own test: point reads each in a transaction of
    /// their own (no common view), which the invariants must catch.
    pub torn_reads: bool,
    /// A merge of two of the four shards and a split of another, on the
    /// home, while the transfers run (SE2140); needs every shard on the
    /// home (not `spread`).
    pub reshard: bool,
    /// A transfer pauses up to this long between locking its rows and
    /// writing them (0: none), so cutovers land inside the window.
    pub write_pause_ms: u64,
    /// A transfer also share-locks a third account it doesn't write, as an
    /// insert of a child locks its parent row for a foreign key (SE2035):
    /// with S2 the coordinator may hold that lock in its own table while
    /// every unit it writes is led elsewhere.
    pub parent_locks: bool,
    /// Reads under a read policy, the home's stale copies of shards owned
    /// elsewhere offered as ready copies (SE2230); needs `spread`.
    pub copy_reads: bool,
    /// A reference table beside the split one (SE2466, SE2569): its
    /// accounts in the tenant's reference unit, read through the engine's
    /// copy path for reference units; needs `global_snapshot`.
    pub reference: bool,
}

impl Default for SnapshotSimConfig {
    fn default() -> Self {
        Self {
            nodes: 3,
            accounts: 16,
            opening: 1_000,
            writers: 3,
            readers: 2,
            workload: Duration::from_secs(10),
            faults: 6,
            max_offset_ms: 250,
            skew_ms: 125,
            drift_ppm: 2_000,
            beyond_bound: 0.2,
            cross_shard: 0.75,
            spread: false,
            global_snapshot: false,
            remote_participant: false,
            sessions_anywhere: false,
            two_on_one: false,
            torn_reads: false,
            reshard: false,
            write_pause_ms: 0,
            parent_locks: false,
            copy_reads: false,
            reference: false,
        }
    }
}

/// What a run did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SnapshotRunStats {
    /// Transfers started.
    pub transfers: u64,
    /// Transfers acknowledged to their client.
    pub acked: u64,
    /// Acknowledged transfers across two shards (commits across units).
    pub acked_cross: u64,
    /// Transfers whose outcome the client never learned.
    pub unknown: u64,
    /// Transfers refused (rolled back) with an answer.
    pub refused: u64,
    /// Reads checked (every invariant held).
    pub reads: u64,
    /// Reads checked that ran while a transfer committed in the middle of
    /// them (their view mattered).
    pub reads_overlapped: u64,
    /// Reads that failed (node down, unreachable, an error).
    pub reads_failed: u64,
    /// Requests a client forwarded to another node.
    pub forwarded: u64,
    /// Requests lost to a partition or a down node on the way.
    pub unreachable: u64,
    /// Statements restarted after an uncertainty conflict (M12 step 5).
    pub uncertainty_restarts: u64,
    /// 1213 (deadlock; with the global snapshot also an uncertainty
    /// conflict after rows were returned).
    pub err_1213: u64,
    /// 1205 (lock wait timeout).
    pub err_1205: u64,
    /// 1020 (the row changed since the snapshot).
    pub err_1020: u64,
    /// Any other error.
    pub err_other: u64,
    /// Node restarts after a kill.
    pub restarts: u64,
    /// The largest offset between two nodes' clocks seen at a read, in ms.
    pub max_pair_offset_ms: u64,
    /// Reads served by a node a clock probe would find beyond 80% of the
    /// bound against a majority (to be refused once the clock stop exists).
    pub reads_beyond_bound: u64,
    /// Acknowledged transfers between shards owned by different nodes
    /// (seam S2: a participant on another node).
    pub acked_remote: u64,
    /// `reshard`: jobs (the merge, the split) that cut over.
    pub reshards: u64,
    /// `reshard`: cutovers held back by a commit across units prepared on
    /// their source (refused at the fence, or applied without retiring).
    pub cutover_waits: u64,
    /// `reshard`: transactions ended with 39424 (a cutover moved rows they
    /// had locked or written, SE2140).
    pub err_map_changed: u64,
    /// `reshard`: lock audits checked (the view opened after a share lock
    /// showed the row locked, SE2190).
    pub lock_audits: u64,
    /// `parent_locks`: third accounts share-locked by transfers.
    pub parent_locks: u64,
    /// `copy_reads`: shard copies offered to reads as ready.
    pub copy_offers: u64,
    /// `reference`: acknowledged transfers between a reference account and
    /// one of the split table's (commits across the reference unit and a
    /// shard's).
    pub acked_reference: u64,
    /// `reference`: copies of the reference unit offered to reads as ready
    /// (every statement's, not only reader sessions').
    pub reference_offers: u64,
    /// `reference`: reads of the reference unit its copy path sent to the
    /// owner (the primary) after the copy couldn't serve.
    pub reference_fallbacks: u64,
    /// `reference`: reads of the reference unit served on a copy here (the
    /// setup's stale copies: must stay 0).
    pub reference_copy_served: u64,
}

impl SnapshotRunStats {
    /// Adds `o`'s counts to these (the largest offset is kept).
    pub fn add(&mut self, o: &SnapshotRunStats) {
        self.transfers += o.transfers;
        self.acked += o.acked;
        self.acked_cross += o.acked_cross;
        self.unknown += o.unknown;
        self.refused += o.refused;
        self.reads += o.reads;
        self.reads_overlapped += o.reads_overlapped;
        self.reads_failed += o.reads_failed;
        self.forwarded += o.forwarded;
        self.unreachable += o.unreachable;
        self.uncertainty_restarts += o.uncertainty_restarts;
        self.err_1213 += o.err_1213;
        self.err_1205 += o.err_1205;
        self.err_1020 += o.err_1020;
        self.err_other += o.err_other;
        self.restarts += o.restarts;
        self.max_pair_offset_ms = self.max_pair_offset_ms.max(o.max_pair_offset_ms);
        self.reads_beyond_bound += o.reads_beyond_bound;
        self.acked_remote += o.acked_remote;
        self.reshards += o.reshards;
        self.cutover_waits += o.cutover_waits;
        self.err_map_changed += o.err_map_changed;
        self.lock_audits += o.lock_audits;
        self.parent_locks += o.parent_locks;
        self.copy_offers += o.copy_offers;
        self.acked_reference += o.acked_reference;
        self.reference_offers += o.reference_offers;
        self.reference_fallbacks += o.reference_fallbacks;
        self.reference_copy_served += o.reference_copy_served;
    }
}

/// A node's name.
fn node_name(i: usize) -> Node {
    Node::new(format!("n{}", i + 1))
}

/// An account's logical key: the table's key under shard 0, which the
/// engine places in the shard its hash routes to (a reference account's,
/// id [`REF_BASE`] and up: the reference table's, placed in the reference
/// unit).
fn account_key(id: u64) -> Vec<u8> {
    let mut k = KeyPrefix {
        tenant: TENANT,
        shard: 0,
        object: if id >= REF_BASE { REF_OBJECT } else { OBJECT },
        kind: kind::PRIMARY,
        index: 0,
    }
    .to_vec();
    k.extend_from_slice(&id.to_be_bytes());
    k
}

/// The table's logical range.
fn table_range() -> KeyRange {
    KeyRange::prefix(
        &KeyPrefix {
            tenant: TENANT,
            shard: 0,
            object: OBJECT,
            kind: kind::PRIMARY,
            index: 0,
        }
        .to_vec(),
    )
}

/// `reference`: the reference table's logical range.
fn ref_range() -> KeyRange {
    KeyRange::prefix(
        &KeyPrefix {
            tenant: TENANT,
            shard: 0,
            object: REF_OBJECT,
            kind: kind::PRIMARY,
            index: 0,
        }
        .to_vec(),
    )
}

/// `reference`: the reference table out of the tenant's unit into its
/// reference unit, an ordinary split with one target (SE2466).
fn ref_spec() -> SplitSpec {
    SplitSpec {
        job: REF_JOB,
        tenant: TENANT,
        sources: vec![0],
        objects: vec![REF_OBJECT],
        targets: vec![Target {
            lo: 0,
            shard: shards::REFERENCE_SHARD,
        }],
        dist: Vec::new(),
    }
}

/// Where a shard's owner is in the cluster's owners: `SHARDS` order, then
/// the reference unit's (with `reference`).
fn owner_slot(shard: u32) -> Option<usize> {
    if shard == shards::REFERENCE_SHARD {
        return Some(SHARDS.len());
    }
    SHARDS.iter().position(|s| *s == shard)
}

/// The split: the table out of the tenant's unit into four shards, each a
/// quarter of the routing hash.
fn split_spec() -> SplitSpec {
    SplitSpec {
        job: JOB,
        tenant: TENANT,
        sources: vec![0],
        objects: vec![OBJECT],
        targets: SHARDS
            .iter()
            .enumerate()
            .map(|(i, s)| Target {
                lo: (i as u64) << 62,
                shard: *s,
            })
            .collect(),
        dist: Vec::new(),
    }
}

/// `reshard`'s jobs, in order: shards 2 and 3 merged into shard 6, then
/// shard 5 split into shards 7 and 8. Accounts keep their first shard in
/// `shard_of` (who coordinates; every shard is on the home anyway).
fn reshard_specs() -> [SplitSpec; 2] {
    [
        SplitSpec {
            job: JOB + 1,
            tenant: TENANT,
            sources: vec![2, 3],
            objects: Vec::new(),
            targets: vec![Target { lo: 0, shard: 6 }],
            dist: Vec::new(),
        },
        SplitSpec {
            job: JOB + 2,
            tenant: TENANT,
            sources: vec![5],
            objects: Vec::new(),
            // In the routing hash's own terms: shard 5 holds its top
            // quarter.
            targets: vec![
                Target {
                    lo: 3 << 62,
                    shard: 7,
                },
                Target {
                    lo: 7 << 61,
                    shard: 8,
                },
            ],
            dist: Vec::new(),
        },
    ]
}

/// An account's row: balance, how many writes it has had (its sequence),
/// and the transfer that wrote it last (0: the opening balance).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Row {
    balance: i64,
    seq: u64,
    writer: u64,
}

impl Row {
    fn encode(self) -> Vec<u8> {
        let mut v = Vec::with_capacity(24);
        v.extend_from_slice(&self.balance.to_be_bytes());
        v.extend_from_slice(&self.seq.to_be_bytes());
        v.extend_from_slice(&self.writer.to_be_bytes());
        v
    }

    fn decode(b: &[u8]) -> Option<Row> {
        if b.len() != 24 {
            return None;
        }
        let n = |i: usize| -> Option<[u8; 8]> { b.get(i..i + 8)?.try_into().ok() };
        Some(Row {
            balance: i64::from_be_bytes(n(0)?),
            seq: u64::from_be_bytes(n(8)?),
            writer: u64::from_be_bytes(n(16)?),
        })
    }
}

/// One transfer as its client saw it.
#[derive(Debug, Clone)]
struct TransferRec {
    /// Accounts and the sequence each got.
    a: u64,
    sa: u64,
    b: u64,
    sb: u64,
    /// Across two shards.
    cross: bool,
    /// Commit timestamp (0 until the commit was queued).
    cts: u64,
    /// True time (s) the client was answered, when it was acknowledged.
    acked_at: Option<f64>,
}

/// Every transfer that may have taken effect, by its writer id.
#[derive(Debug, Default)]
struct History {
    transfers: BTreeMap<u64, TransferRec>,
    /// Per account: (ack time, sequence) of each acknowledged write, in
    /// ack order.
    acked: BTreeMap<u64, Vec<(f64, u64)>>,
}

struct Member {
    idx: usize,
    node: Node,
    disk: Arc<SimDisk>,
    dir: PathBuf,
    current: Mutex<Option<Engine>>,
    /// The last incarnation's engine, which must be gone before the node
    /// reopens its files.
    last: Mutex<Option<WeakEngine>>,
}

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Opens `m`'s engine on its files, with its node's clock.
fn open_engine(world: &World, m: &Member) -> Result<Engine, String> {
    let mut c = EngineConfig::new(&m.dir);
    c.store = StoreKind::Mem;
    c.checkpoint_interval = Duration::ZERO;
    c.log.sync = SyncMode::Off;
    c.log.manual = true;
    c.log.sim = Some(Arc::clone(&m.disk));
    c.budget.engine_mb = 32;
    c.clock = Some(EngineClock(Arc::new(CommonClock(world.clock(&m.node)))));
    Engine::open(c).map_err(|e| format!("{} engine failed to open: {e}", m.node))
}

/// Halts the engine (a kill keeps only what reached the disk) and takes it
/// off its node when the node's process is dropped.
struct HaltOnDrop(Engine, Arc<Member>);

impl Drop for HaltOnDrop {
    fn drop(&mut self) {
        // S2: proxies here for other nodes' transactions hold the engine
        // (their transactions' commit path); a killed process has none.
        self.0.drop_proxies();
        self.0.log().halt();
        *lock(&self.1.current) = None;
    }
}

/// A simulated bank across shards.
pub struct SnapshotCluster {
    world: World,
    cfg: SnapshotSimConfig,
    members: Vec<Arc<Member>>,
    /// Each shard's owner (index into `members`), in `SHARDS` order, then
    /// the reference unit's with `reference` ([`owner_slot`]).
    owners: Vec<usize>,
    /// Each account's shard.
    shard_of: Vec<u32>,
    hist: Mutex<History>,
    stats: Arc<Mutex<SnapshotRunStats>>,
    next_writer: AtomicU64,
}

impl std::fmt::Debug for SnapshotCluster {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SnapshotCluster").finish_non_exhaustive()
    }
}

/// An error's MySQL number, or its SprigDB code.
fn code_of(e: &SprigError) -> u32 {
    match e.kind {
        ErrorKind::Backend { errno, .. } | ErrorKind::Standard { errno, .. } => u32::from(errno),
        ErrorKind::Sprig(c) => u32::from(c.number()),
    }
}

/// A transaction step's failure: the error, or the node going away.
#[derive(Debug)]
enum StepError {
    Engine(SprigError),
    Gone(&'static str),
}

impl std::fmt::Display for StepError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            StepError::Engine(e) => write!(f, "{} {}", code_of(e), e.message),
            StepError::Gone(why) => f.write_str(why),
        }
    }
}

impl From<SprigError> for StepError {
    fn from(e: SprigError) -> Self {
        StepError::Engine(e)
    }
}

impl SnapshotCluster {
    /// A fault plan for this cluster: kills, pauses, partitions that
    /// isolate one node or split them, slow links, and clock steps (within
    /// half the bound, or a share beyond it).
    #[must_use]
    pub fn plan(rng: &SimRng, cfg: &SnapshotSimConfig) -> FaultPlan {
        let nodes: Vec<Node> = (0..usize::try_from(cfg.nodes).unwrap_or(3))
            .map(node_name)
            .collect();
        let h = u64::try_from(cfg.workload.as_millis()).unwrap_or(1).max(1);
        let half = cfg.max_offset_ms.unsigned_abs() / 2;
        let mut faults = Vec::with_capacity(cfg.faults);
        for _ in 0..cfg.faults {
            let at_ms = rng.below(h);
            let for_ms = rng.range(100..(h / 4).max(101));
            let node = rng.pick(&nodes).clone();
            let fault = match rng.below(6) {
                0 => FaultKind::Kill { node },
                1 => FaultKind::Pause {
                    node,
                    for_ms: for_ms.min(2_000),
                },
                2 => {
                    let mut all = nodes.clone();
                    rng.shuffle(&mut all);
                    let b = all.split_off(1 + rng.index(all.len().saturating_sub(1).max(1)));
                    FaultKind::Partition { a: all, b, for_ms }
                }
                3 => {
                    let mut other = rng.pick(&nodes).clone();
                    if other == node {
                        other = nodes[(nodes.iter().position(|x| *x == node).unwrap_or(0) + 1)
                            % nodes.len()]
                        .clone();
                    }
                    FaultKind::Link {
                        a: node,
                        b: other,
                        latency_ms: rng.range(5..300),
                        jitter_ms: rng.range(0..50),
                        loss: if rng.chance(0.3) { 0.2 } else { 0.0 },
                        for_ms,
                    }
                }
                _ => {
                    let span = if rng.chance(cfg.beyond_bound) {
                        2 * cfg.max_offset_ms.unsigned_abs()
                    } else {
                        half
                    };
                    let off = i64::try_from(rng.range(0..2 * span + 1)).unwrap_or(0)
                        - i64::try_from(span).unwrap_or(0);
                    let d = cfg.drift_ppm.unsigned_abs();
                    let ppm = i64::try_from(rng.range(0..2 * d + 1)).unwrap_or(0)
                        - i64::try_from(d).unwrap_or(0);
                    FaultKind::Skew {
                        node,
                        offset_ms: off,
                        rate_ppm: ppm,
                        for_ms,
                    }
                }
            };
            faults.push(PlannedFault { at_ms, fault });
        }
        faults.sort_by_key(|f| f.at_ms);
        FaultPlan { faults }
    }

    /// Builds the cluster: skews the clocks, sets every node's engine up
    /// with the split table, and starts the nodes under the world's
    /// supervisor.
    ///
    /// # Errors
    /// A mode that isn't available yet, or an engine failed at setup.
    pub fn start(world: &World, cfg: SnapshotSimConfig) -> Result<Arc<Self>, String> {
        if cfg.reshard && cfg.spread {
            return Err("sim::snapshot: resharding needs every shard on the home".into());
        }
        if cfg.sessions_anywhere && !cfg.remote_participant {
            return Err("sim::snapshot: sessions on any node need the remote participant".into());
        }
        if cfg.remote_participant && !cfg.spread {
            return Err("sim::snapshot: the remote participant needs spread shard owners".into());
        }
        if cfg.reference && !cfg.global_snapshot {
            return Err(
                "sim::snapshot: a reference table is read through copies at one timestamp \
                 (global_snapshot)"
                    .into(),
            );
        }
        if cfg.copy_reads && !cfg.spread {
            return Err("sim::snapshot: copy reads need shards owned elsewhere (spread)".into());
        }
        if cfg.spread && !cfg.global_snapshot {
            return Err(
                "sim::snapshot: spread shard owners need reads at one timestamp across nodes \
                 (global_snapshot)"
                    .into(),
            );
        }
        let n = usize::try_from(cfg.nodes).unwrap_or(3).max(1);
        let base = std::env::temp_dir().join(format!(
            "sprig-sim-snapshot-{}-{}-{}",
            std::process::id(),
            world.seed(),
            RUNS.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&base);
        let rng = world.rng();
        for i in 0..n {
            let c = world.clock(&node_name(i));
            let off = Self::draw_offset(rng, cfg.skew_ms);
            let d = cfg.drift_ppm.unsigned_abs();
            let ppm =
                i64::try_from(rng.range(0..2 * d + 1)).unwrap_or(0) - i64::try_from(d).unwrap_or(0);
            c.set_wall_offset_ms(off);
            c.set_rate_ppm(ppm);
            world.record(format!(
                "snapshot n{} clock offset {off} ms rate {ppm} ppm",
                i + 1
            ));
        }
        let members: Vec<Arc<Member>> = (0..n)
            .map(|i| {
                Arc::new(Member {
                    idx: i,
                    node: node_name(i),
                    disk: SimDisk::new(),
                    dir: base.join(format!("n{}", i + 1)),
                    current: Mutex::new(None),
                    last: Mutex::new(None),
                })
            })
            .collect();
        let spec = split_spec();
        let shard_of: Vec<u32> = (0..cfg.accounts)
            .map(|id| spec.route(shards::route_hash(&id.to_be_bytes())))
            .collect();
        // Every shard on the home node: today's rule (SE584); spread: round
        // robin (S1a).
        let mut owners: Vec<usize> = (0..SHARDS.len())
            .map(|i| match (cfg.spread, cfg.two_on_one && n >= 3) {
                (false, _) => 0,
                (true, true) => [0, 1, 1, 2][i],
                (true, false) => i % n,
            })
            .collect();
        // The reference unit: the home's on today's paths, else n2's.
        if cfg.reference {
            owners.push(if cfg.spread { 1 % n } else { 0 });
        }
        let c = Arc::new(Self {
            world: world.clone(),
            cfg,
            members,
            owners,
            shard_of,
            hist: Mutex::new(History::default()),
            stats: Arc::new(Mutex::new(SnapshotRunStats::default())),
            next_writer: AtomicU64::new(1),
        });
        for m in &c.members {
            c.setup(m)?;
        }
        for m in &c.members {
            c.spawn_member(m);
        }
        world.record(format!(
            "snapshot setup done: shards of accounts {:?}",
            c.shard_of
        ));
        Ok(c)
    }

    fn draw_offset(rng: &SimRng, skew_ms: i64) -> i64 {
        let s = skew_ms.unsigned_abs();
        i64::try_from(rng.range(0..2 * s + 1)).unwrap_or(0) - i64::try_from(s).unwrap_or(0)
    }

    /// Writes and applies everything queued on a stepped log.
    fn drain(e: &Engine) {
        while e.log().step() {}
        e.log().sync_now();
    }

    /// The opening balances and the split, on `m`'s own engine, synced.
    fn setup(&self, m: &Member) -> Result<(), String> {
        let e = open_engine(&self.world, m)?;
        let err = |x: SprigError| format!("{} setup: {x}", m.node);
        let mut t = e
            .begin(TxnOptions {
                durability: Some(Durability::Local),
                ..TxnOptions::default()
            })
            .map_err(err)?;
        for id in self.ids() {
            t.put(
                account_key(id),
                Row {
                    balance: self.cfg.opening,
                    seq: 0,
                    writer: 0,
                }
                .encode(),
            )
            .map_err(err)?;
        }
        let tk = t.commit().map_err(err)?;
        Self::drain(&e);
        if !tk.is_durable() {
            return Err(format!(
                "{} setup: the opening balances were not durable",
                m.node
            ));
        }
        let tu = UnitId(TENANT);
        let settle = |t: sprig_engine::log::Ticket| -> Result<(), String> {
            Self::drain(&e);
            if t.is_durable() {
                Ok(())
            } else {
                Err(format!("{} setup: a split step was not durable", m.node))
            }
        };
        settle(
            e.propose_split(tu, &SplitCmd::Build(split_spec()), Durability::Local)
                .map_err(err)?,
        )?;
        let mut after = Vec::new();
        while let Some((from, to)) = e.next_split_chunk(tu, &after, 4_096).map_err(err)? {
            settle(
                e.propose_split(
                    tu,
                    &SplitCmd::Chunk {
                        job: JOB,
                        from,
                        to: to.clone(),
                    },
                    Durability::Local,
                )
                .map_err(err)?,
            )?;
            after = to;
        }
        settle(
            e.propose_cutover(tu, JOB, vec![1], 0, Durability::Local)
                .map_err(err)?,
        )?;
        if self.cfg.reference {
            Self::setup_reference(&e, &err, &settle)?;
        }
        // Every account reads back from its shard.
        let mut t = e.begin(TxnOptions::default()).map_err(err)?;
        for id in self.ids() {
            let got = t
                .get_snapshot(&account_key(id))
                .map_err(err)?
                .and_then(|b| Row::decode(&b));
            if got.map(|r| r.balance) != Some(self.cfg.opening) {
                return Err(format!("{} setup: account {id} reads {got:?}", m.node));
            }
        }
        t.rollback();
        e.log().close();
        drop(e);
        Ok(())
    }

    /// `reference`: the reference table into the tenant's reference unit,
    /// one split job with one target (build, copy, cutover) after the
    /// table's own.
    fn setup_reference(
        e: &Engine,
        err: &dyn Fn(SprigError) -> String,
        settle: &dyn Fn(sprig_engine::log::Ticket) -> Result<(), String>,
    ) -> Result<(), String> {
        let spec = ref_spec();
        spec.validate()
            .map_err(|x| format!("the reference split doesn't validate: {x}"))?;
        let tu = UnitId(TENANT);
        settle(
            e.propose_split(tu, &SplitCmd::Build(spec), Durability::Local)
                .map_err(err)?,
        )?;
        let mut after = Vec::new();
        while let Some((from, to)) = e.next_split_chunk(tu, &after, 4_096).map_err(err)? {
            settle(
                e.propose_split(
                    tu,
                    &SplitCmd::Chunk {
                        job: REF_JOB,
                        from,
                        to: to.clone(),
                    },
                    Durability::Local,
                )
                .map_err(err)?,
            )?;
            after = to;
        }
        settle(
            e.propose_cutover(tu, REF_JOB, vec![1], 0, Durability::Local)
                .map_err(err)?,
        )?;
        let placed = e.placed_unit(&account_key(REF_BASE));
        if !shards::is_reference_unit(placed) {
            return Err(format!(
                "a reference account is placed in unit {}, not the reference unit",
                placed.0
            ));
        }
        Ok(())
    }

    /// Every account's id: the split table's, then the reference table's.
    fn ids(&self) -> Vec<u64> {
        let refs = if self.cfg.reference { REF_ACCOUNTS } else { 0 };
        (0..self.cfg.accounts)
            .chain(REF_BASE..REF_BASE + refs)
            .collect()
    }

    fn spawn_member(&self, m: &Arc<Member>) {
        let m = Arc::clone(m);
        let skew = self.cfg.skew_ms;
        let stats = Arc::clone(&self.stats);
        let anywhere = self.cfg.sessions_anywhere;
        let s2 = self
            .cfg
            .remote_participant
            .then(|| (self.members.clone(), self.owners.clone()));
        self.world.spawn_node(&m.node.clone(), move |ctx| {
            let m = Arc::clone(&m);
            let stats = Arc::clone(&stats);
            let s2 = s2.clone();
            async move {
                // The last incarnation's engine must be gone before its
                // files are crashed and reopened: its clients fail at their
                // next step and let go of it. Kept (not taken) until an
                // engine opens: a start killed while it waits leaves the wait
                // to the next start, which would otherwise open the files
                // under the old engine's directory lock.
                let prev = lock(&m.last).clone();
                if let Some(w) = prev {
                    let mut waited = 0u32;
                    while w.upgrade().is_some() {
                        if waited > 30_000 {
                            ctx.world.fail(format!(
                                "{}: the engine of the last incarnation outlived its kill by 30 s",
                                m.node
                            ));
                            return;
                        }
                        waited += 1;
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                }
                if ctx.incarnation > 0 {
                    let lost = m
                        .disk
                        .crash(
                            &m.dir.join("raft"),
                            ctx.world.seed() ^ ((m.idx as u64) << 40) ^ ctx.incarnation,
                        )
                        .unwrap_or(0);
                    // The host comes back with its clock off by another
                    // amount, possibly behind where it was.
                    let off = Self::draw_offset(ctx.world.rng(), skew);
                    ctx.world.clock(&m.node).set_wall_offset_ms(off);
                    ctx.world.record(format!(
                        "snapshot {} restart #{}: {lost} unsynced bytes lost, clock offset {off} ms",
                        m.node, ctx.incarnation
                    ));
                    lock(&stats).restarts += 1;
                }
                let e = match open_engine(&ctx.world, &m) {
                    Ok(e) => e,
                    Err(x) => {
                        ctx.world.fail(x);
                        return;
                    }
                };
                // S2: before any transaction (recovery included) runs.
                if let Some((members, owners)) = s2 {
                    e.set_unit_participant(Some(Arc::new(SimParticipant {
                        world: ctx.world.clone(),
                        from: m.idx,
                        members,
                        owners,
                    })));
                    e.set_remote_participant(true);
                    e.set_sessions_anywhere(anywhere);
                }
                *lock(&m.current) = Some(e.clone());
                *lock(&m.last) = Some(e.downgrade());
                let _halt = HaltOnDrop(e.clone(), Arc::clone(&m));
                // The node's log writer and resolver.
                let rng = ctx.world.rng().fork();
                let mut i = 0u64;
                loop {
                    tokio::time::sleep(
                        rng.duration(Duration::from_micros(500), Duration::from_millis(3)),
                    )
                    .await;
                    while e.log().step() {}
                    i += 1;
                    if i.is_multiple_of(8) {
                        e.log().sync_now();
                    }
                    if i.is_multiple_of(16)
                        && (e.txn_shared().cross_unit_open() > 0 || e.proxies_open() > 0)
                    {
                        e.resolve_cross_unit();
                    }
                }
            }
        });
    }

    /// `idx`'s engine while the node runs, with the node's incarnation.
    fn engine(&self, idx: usize) -> Option<(Engine, u64)> {
        let m = self.members.get(idx)?;
        let net = self.world.net();
        if net.state(&m.node) != super::NodeState::Running {
            return None;
        }
        let inc = net.incarnation(&m.node);
        lock(&m.current).clone().map(|e| (e, inc))
    }

    /// The node that serves a transaction over `shards`: their owner when
    /// one node owns them all (always, on today's paths), else, for a read
    /// with the global snapshot, the home (the tenant's sessions run there,
    /// M7).
    fn read_coordinator(&self, shards: &[u32]) -> Option<usize> {
        self.coordinator(shards)
            .or_else(|| self.cfg.global_snapshot.then_some(0))
    }

    /// The node that serves a transaction over `shards`: their owner when
    /// one node owns them all (always, on today's paths).
    fn coordinator(&self, shards: &[u32]) -> Option<usize> {
        let owner = |s: u32| owner_slot(s).and_then(|i| self.owners.get(i).copied());
        let first = owner(*shards.first()?)?;
        shards
            .iter()
            .all(|s| owner(*s) == Some(first))
            .then_some(first)
    }

    fn now(&self) -> f64 {
        self.world.elapsed().as_secs_f64()
    }

    /// A request from a client on `from` to `to`: one network leg.
    async fn leg(&self, from: usize, to: usize) -> bool {
        if from == to {
            return true;
        }
        let ok = self
            .world
            .net()
            .transit(&self.members[from].node, &self.members[to].node)
            .await
            .is_ok();
        if !ok {
            lock(&self.stats).unreachable += 1;
        }
        ok
    }

    /// Before each step of a transaction on node `idx`: waits while the node
    /// is paused, and fails when it was killed since `engine` was taken.
    async fn step_on(&self, idx: usize, inc: u64) -> Result<(), StepError> {
        let node = &self.members[idx].node;
        let net = self.world.net();
        net.wait_running(node).await;
        if net.incarnation(node) == inc && lock(&self.members[idx].current).is_some() {
            Ok(())
        } else {
            Err(StepError::Gone("the node was killed"))
        }
    }

    fn count_error(&self, e: &StepError) {
        let mut s = lock(&self.stats);
        match e {
            StepError::Engine(x) => match code_of(x) {
                1213 => s.err_1213 += 1,
                1205 => s.err_1205 += 1,
                1020 => s.err_1020 += 1,
                39424 => s.err_map_changed += 1,
                _ => s.err_other += 1,
            },
            StepError::Gone(_) => {}
        }
    }

    /// Runs the writers and readers for the workload's length.
    pub async fn run_workload(self: &Arc<Self>) {
        let deadline = tokio::time::Instant::now() + self.cfg.workload;
        let mut tasks = Vec::new();
        for w in 0..self.cfg.writers {
            let me = Arc::clone(self);
            let rng = self.world.rng().fork();
            tasks.push(
                self.world
                    .spawn(&format!("snapshot writer {w}"), async move {
                        while tokio::time::Instant::now() < deadline {
                            tokio::time::sleep(
                                rng.duration(Duration::from_millis(5), Duration::from_millis(40)),
                            )
                            .await;
                            me.transfer(w, &rng).await;
                        }
                    }),
            );
        }
        if self.cfg.reshard {
            let me = Arc::clone(self);
            let rng = self.world.rng().fork();
            tasks.push(self.world.spawn("snapshot reshard", async move {
                me.reshard(deadline, &rng).await;
            }));
            let me = Arc::clone(self);
            let rng = self.world.rng().fork();
            tasks.push(self.world.spawn("snapshot lock auditor", async move {
                while tokio::time::Instant::now() < deadline {
                    tokio::time::sleep(
                        rng.duration(Duration::from_millis(5), Duration::from_millis(40)),
                    )
                    .await;
                    me.lock_audit(&rng).await;
                }
            }));
        }
        for r in 0..self.cfg.readers {
            let me = Arc::clone(self);
            let rng = self.world.rng().fork();
            tasks.push(
                self.world
                    .spawn(&format!("snapshot reader {r}"), async move {
                        while tokio::time::Instant::now() < deadline {
                            tokio::time::sleep(
                                rng.duration(Duration::from_millis(10), Duration::from_millis(80)),
                            )
                            .await;
                            me.read(r, &rng).await;
                        }
                    }),
            );
        }
        for t in tasks {
            let _ = t.await;
        }
    }

    /// `reshard`'s lock auditor, on the home: share-locks an account,
    /// pauses up to three times `write_pause_ms`, then reads it at a read
    /// view opened after the lock. Nothing can commit a share-locked row, so the view
    /// shows the row as locked; a lock taken in the row's old shard before
    /// a cutover keeps no writer in its new shard out, so there the
    /// transaction must end with 39424 instead (SE2190).
    async fn lock_audit(&self, rng: &SimRng) {
        let Some((e, inc)) = self.engine(0) else {
            return;
        };
        let acct = rng.below(self.cfg.accounts);
        match self.lock_audit_on(&e, inc, acct, rng).await {
            Ok(None) => {}
            Ok(Some((locked, seen))) if locked == seen => lock(&self.stats).lock_audits += 1,
            Ok(Some((locked, seen))) => self.world.fail(format!(
                "account {acct} was share-locked at {locked:?}, yet a read view opened after the lock shows {seen:?}: a commit got past the lock"
            )),
            Err(x) => self.count_error(&x),
        }
    }

    /// The lock audit's transaction: the row as locked and as the later
    /// view shows it (`None`: the row is missing, or a node went away).
    async fn lock_audit_on(
        &self,
        e: &Engine,
        inc: u64,
        acct: u64,
        rng: &SimRng,
    ) -> Result<Option<(Row, Row)>, StepError> {
        let mut t = e.begin(TxnOptions {
            lock_wait_timeout: Some(Duration::from_secs(2)),
            ..TxnOptions::default()
        })?;
        self.step_on(0, inc).await?;
        let key = account_key(acct);
        let locked = match t
            .lock_get(&key.clone().into(), LockRequest::for_share())
            .await?
        {
            Locked::Row(Some(v)) => Row::decode(&v),
            _ => None,
        };
        // Up to three transfer pauses: a transfer that locks the row in its
        // new shard after a cutover pauses once before it writes, and must
        // commit inside this pause for the old code's anomaly to show.
        tokio::time::sleep(Duration::from_millis(
            rng.below(3 * self.cfg.write_pause_ms + 1),
        ))
        .await;
        self.step_on(0, inc).await?;
        let seen = t.get_snapshot(&key)?.as_deref().and_then(Row::decode);
        t.rollback();
        Ok(locked.zip(seen))
    }

    /// `reshard`: the merge, then the split, on the home, each carried
    /// through from the sources' states there.
    async fn reshard(&self, deadline: tokio::time::Instant, rng: &SimRng) {
        tokio::time::sleep(rng.duration(Duration::from_millis(300), Duration::from_secs(3))).await;
        for spec in reshard_specs() {
            loop {
                if tokio::time::Instant::now() >= deadline {
                    return;
                }
                match self.reshard_pass(&spec).await {
                    Ok(true) => break,
                    Ok(false) => {}
                    Err(x) => self
                        .world
                        .record(format!("snapshot reshard job {}: {x}", spec.job)),
                }
                tokio::time::sleep(
                    rng.duration(Duration::from_millis(2), Duration::from_millis(40)),
                )
                .await;
            }
            lock(&self.stats).reshards += 1;
            self.world
                .record(format!("snapshot reshard job {} cut over", spec.job));
            tokio::time::sleep(rng.duration(Duration::from_millis(200), Duration::from_secs(2)))
                .await;
        }
    }

    /// One pass of job `spec` on the home: each source built, copied (again:
    /// copies are idempotent) and cut over. True once every source retired.
    async fn reshard_pass(&self, spec: &SplitSpec) -> Result<bool, String> {
        let Some((e, inc)) = self.engine(0) else {
            return Ok(false);
        };
        let phase = |u: UnitId| {
            e.split_states(u)
                .iter()
                .find(|x| x.spec.job == spec.job)
                .map(|x| x.phase)
        };
        let units: Vec<UnitId> = spec.source_units();
        if units
            .iter()
            .all(|u| phase(*u) == Some(shards::Phase::Retired))
        {
            return Ok(true);
        }
        let err = |x: SprigError| x.to_string();
        for u in &units {
            if phase(*u).is_none() {
                let t = e
                    .propose_split(*u, &SplitCmd::Build(spec.clone()), Durability::Local)
                    .map_err(err)?;
                self.reshard_applied(&e, inc, &t).await?;
            }
        }
        for u in &units {
            if phase(*u) != Some(shards::Phase::Building) {
                continue;
            }
            let mut after = Vec::new();
            while let Some((from, to)) = e.next_split_chunk(*u, &after, 1_024).map_err(err)? {
                let cmd = SplitCmd::Chunk {
                    job: spec.job,
                    from,
                    to: to.clone(),
                };
                let t = e.propose_split(*u, &cmd, Durability::Local).map_err(err)?;
                self.reshard_applied(&e, inc, &t).await?;
                after = to;
            }
        }
        for u in &units {
            if phase(*u) != Some(shards::Phase::Building) {
                continue;
            }
            // Held back while a commit across units is prepared on the
            // source (refused at the fence, or applied without retiring):
            // the next pass tries again.
            let t = match e.propose_cutover(*u, spec.job, vec![1], 0, Durability::Local) {
                Ok(t) => t,
                Err(x) => {
                    if x.code() == Some(sprig_common::SprigCode::ShardBusy) {
                        lock(&self.stats).cutover_waits += 1;
                    }
                    return Err(err(x));
                }
            };
            self.reshard_applied(&e, inc, &t).await?;
            if phase(*u) == Some(shards::Phase::Building) {
                lock(&self.stats).cutover_waits += 1;
            }
        }
        Ok(false)
    }

    /// Waits until the home applied `t` (its log is stepped by the node's
    /// own task); fails when the home went away.
    async fn reshard_applied(
        &self,
        e: &Engine,
        inc: u64,
        t: &sprig_engine::log::Ticket,
    ) -> Result<(), String> {
        for _ in 0..5_000 {
            if e.consensus().applied_index(t.unit()) >= t.index() {
                return Ok(());
            }
            self.step_on(0, inc).await.map_err(|x| x.to_string())?;
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        Err("a step never applied".into())
    }

    /// Account `id`'s shard.
    fn shard(&self, id: u64) -> u32 {
        if id >= REF_BASE {
            return shards::REFERENCE_SHARD;
        }
        usize::try_from(id)
            .ok()
            .and_then(|i| self.shard_of.get(i))
            .copied()
            .unwrap_or(0)
    }

    /// The client's node of writer or reader `n`.
    fn client_node(&self, n: u64) -> usize {
        usize::try_from(n % self.cfg.nodes.max(1)).unwrap_or(0)
    }

    /// Two different accounts, on different shards with the configured
    /// chance (when the shards allow it). With spread owners, on shards one
    /// node owns (a commit stays on one node until S2).
    fn pick_pair(&self, rng: &SimRng) -> (u64, u64) {
        if self.cfg.reference {
            return self.pick_pair_in(rng, &self.ids());
        }
        let n = self.cfg.accounts.max(2);
        let a = rng.below(n);
        let want_cross = rng.chance(self.cfg.cross_shard);
        let one_owner = |a: u64, b: u64| {
            !self.cfg.spread
                || self.cfg.remote_participant
                || self.coordinator(&[self.shard(a), self.shard(b)]).is_some()
        };
        for _ in 0..32 {
            let b = rng.below(n);
            if b != a && (self.shard(a) != self.shard(b)) == want_cross && one_owner(a, b) {
                return (a, b);
            }
        }
        for _ in 0..64 {
            let b = rng.below(n);
            if b != a && one_owner(a, b) {
                return (a, b);
            }
        }
        (a, (a + 1) % n)
    }

    /// [`SnapshotCluster::pick_pair`] over `ids` (`reference`: the split
    /// table's accounts and the reference table's).
    fn pick_pair_in(&self, rng: &SimRng, ids: &[u64]) -> (u64, u64) {
        let pick = || ids[rng.index(ids.len())];
        let a = pick();
        let want_cross = rng.chance(self.cfg.cross_shard);
        let one_owner = |a: u64, b: u64| {
            !self.cfg.spread
                || self.cfg.remote_participant
                || self.coordinator(&[self.shard(a), self.shard(b)]).is_some()
        };
        for _ in 0..32 {
            let b = pick();
            if b != a && (self.shard(a) != self.shard(b)) == want_cross && one_owner(a, b) {
                return (a, b);
            }
        }
        for _ in 0..64 {
            let b = pick();
            if b != a && one_owner(a, b) {
                return (a, b);
            }
        }
        let i = ids.iter().position(|x| *x == a).unwrap_or(0);
        (a, ids[(i + 1) % ids.len()])
    }

    /// One transfer from a client on writer `w`'s node.
    #[allow(clippy::many_single_char_names)]
    async fn transfer(&self, w: u64, rng: &SimRng) {
        let client = self.client_node(w);
        let (a, b) = self.pick_pair(rng);
        let shards = [self.shard(a), self.shard(b)];
        // S2: shards owned by different nodes are coordinated on the home
        // (the tenant's sessions run there, M7), locked on their owners.
        // With sessions on any node, on the client's own node.
        let (remote, coord) = if self.cfg.sessions_anywhere {
            (self.coordinator(&shards) != Some(client), Some(client))
        } else {
            let remote = self.cfg.remote_participant && self.coordinator(&shards).is_none();
            (
                remote,
                self.coordinator(&shards).or_else(|| remote.then_some(0)),
            )
        };
        let Some(coord) = coord else {
            return;
        };
        let amount = i64::try_from(rng.range(1..200)).unwrap_or(1);
        let id = self.next_writer.fetch_add(1, Ordering::Relaxed);
        lock(&self.stats).transfers += 1;
        if coord != client {
            lock(&self.stats).forwarded += 1;
        }
        if !self.leg(client, coord).await {
            self.world.record(format!("transfer {id} unreachable"));
            return;
        }
        self.world
            .net()
            .wait_running(&self.members[coord].node)
            .await;
        let Some((e, inc)) = self.engine(coord) else {
            lock(&self.stats).unreachable += 1;
            return;
        };
        let res = self
            .transfer_on(coord, &e, inc, id, a, b, amount, rng)
            .await;
        drop(e);
        match res {
            Ok(Some(())) => {
                // The answer goes back to the client.
                if self.leg(coord, client).await {
                    let at = self.now();
                    let mut h = lock(&self.hist);
                    if let Some(t) = h.transfers.get_mut(&id) {
                        t.acked_at = Some(at);
                        let (a, sa, b, sb, cross) = (t.a, t.sa, t.b, t.sb, t.cross);
                        h.acked.entry(a).or_default().push((at, sa));
                        h.acked.entry(b).or_default().push((at, sb));
                        drop(h);
                        let mut s = lock(&self.stats);
                        s.acked += 1;
                        if cross {
                            s.acked_cross += 1;
                        }
                        if (a >= REF_BASE) != (b >= REF_BASE) {
                            s.acked_reference += 1;
                        }
                        if remote {
                            s.acked_remote += 1;
                        }
                    }
                    self.world.record(format!("transfer {id} acked at {at:.3}"));
                } else {
                    lock(&self.stats).unknown += 1;
                    self.world
                        .record(format!("transfer {id} committed, answer lost"));
                }
            }
            Ok(None) => {
                lock(&self.stats).unknown += 1;
                self.world.record(format!("transfer {id} outcome unknown"));
            }
            Err(x) => {
                self.count_error(&x);
                let committed_maybe = lock(&self.hist)
                    .transfers
                    .get(&id)
                    .is_some_and(|t| t.cts != 0);
                let mut s = lock(&self.stats);
                if committed_maybe {
                    s.unknown += 1;
                } else {
                    s.refused += 1;
                }
                drop(s);
                self.world.record(format!("transfer {id} failed: {x}"));
            }
        }
    }

    /// The transfer's transaction on its coordinator. `Ok(Some)`: durable;
    /// `Ok(None)`: committed but its durability never confirmed (the node
    /// went away); `Err`: refused, or failed before its commit.
    #[allow(
        clippy::too_many_arguments,
        clippy::many_single_char_names,
        clippy::too_many_lines
    )]
    async fn transfer_on(
        &self,
        coord: usize,
        e: &Engine,
        inc: u64,
        id: u64,
        a: u64,
        b: u64,
        amount: i64,
        rng: &SimRng,
    ) -> Result<Option<()>, StepError> {
        let mut t = e.begin(TxnOptions {
            durability: Some(Durability::Local),
            lock_wait_timeout: Some(Duration::from_secs(2)),
            ..TxnOptions::default()
        })?;
        // Lock both rows in key order (no deadlocks among transfers), and
        // with `parent_locks` a third account in share mode, in the same
        // order.
        let (first, second) = if a < b { (a, b) } else { (b, a) };
        let parent = if self.cfg.parent_locks {
            let c = rng.below(self.cfg.accounts.max(3));
            (c != a && c != b).then_some(c)
        } else {
            None
        };
        let mut order = vec![first, second];
        if let Some(c) = parent {
            order.push(c);
            order.sort_unstable();
        }
        let mut rows = BTreeMap::new();
        for acct in order {
            self.step_on(coord, inc).await?;
            let key = account_key(acct).into();
            if Some(acct) == parent {
                t.lock_get(&key, LockRequest::for_share()).await?;
                lock(&self.stats).parent_locks += 1;
                continue;
            }
            let got = t.lock_get(&key, LockRequest::for_update()).await?;
            let row = match got {
                Locked::Row(Some(v)) => Row::decode(&v),
                _ => None,
            };
            let Some(row) = row else {
                return Err(StepError::Gone("an account row is missing"));
            };
            rows.insert(acct, row);
            for _ in 0..rng.below(3) {
                tokio::time::sleep(Duration::from_millis(rng.below(3))).await;
            }
        }
        if self.cfg.write_pause_ms > 0 {
            tokio::time::sleep(Duration::from_millis(
                rng.below(self.cfg.write_pause_ms + 1),
            ))
            .await;
        }
        let (ra, rb) = (rows[&a], rows[&b]);
        let na = Row {
            balance: ra.balance - amount,
            seq: ra.seq + 1,
            writer: id,
        };
        let nb = Row {
            balance: rb.balance + amount,
            seq: rb.seq + 1,
            writer: id,
        };
        self.step_on(coord, inc).await?;
        t.put(account_key(a), na.encode())?;
        t.put(account_key(b), nb.encode())?;
        let cross = self.shard(a) != self.shard(b);
        // Known before the commit, so a reader never meets a writer it
        // can't place.
        lock(&self.hist).transfers.insert(
            id,
            TransferRec {
                a,
                sa: na.seq,
                b,
                sb: nb.seq,
                cross,
                cts: 0,
                acked_at: None,
            },
        );
        self.step_on(coord, inc).await?;
        let ticket = match t.commit() {
            Ok(tk) => tk,
            Err(x) => {
                lock(&self.hist).transfers.remove(&id);
                return Err(x.into());
            }
        };
        let cts = ticket.cts().0;
        if let Some(r) = lock(&self.hist).transfers.get_mut(&id) {
            r.cts = cts;
        }
        self.world
            .record(format!("transfer {id} {a}->{b} {amount} cts {cts}"));
        // Answered once durable; a node that dies first leaves it unknown.
        match tokio::time::timeout(Duration::from_secs(5), ticket.wait_async()).await {
            Ok(Ok(())) if self.step_on(coord, inc).await.is_ok() => Ok(Some(())),
            _ => Ok(None),
        }
    }

    /// One read of every account from a client on reader `r`'s node.
    async fn read(&self, r: u64, rng: &SimRng) {
        let client = self.client_node(r);
        let mut all: Vec<u32> = SHARDS.to_vec();
        if self.cfg.reference {
            all.push(shards::REFERENCE_SHARD);
        }
        let coord = if self.cfg.sessions_anywhere {
            Some(client)
        } else {
            self.read_coordinator(&all)
        };
        let Some(coord) = coord else {
            return;
        };
        // True time at which the client asked: every transfer acknowledged
        // before it must be in the answer.
        let started = self.now();
        if coord != client {
            lock(&self.stats).forwarded += 1;
        }
        if !self.leg(client, coord).await {
            lock(&self.stats).reads_failed += 1;
            return;
        }
        self.world
            .net()
            .wait_running(&self.members[coord].node)
            .await;
        let Some((e, inc)) = self.engine(coord) else {
            lock(&self.stats).reads_failed += 1;
            return;
        };
        let acked_before = lock(&self.stats).acked;
        let style = if self.cfg.torn_reads { 0 } else { rng.below(3) };
        let res = self.read_on(coord, &e, inc, style, rng).await;
        drop(e);
        let seen = match res {
            Ok(seen) => seen,
            Err(x) => {
                self.count_error(&x);
                lock(&self.stats).reads_failed += 1;
                return;
            }
        };
        let overlapped = lock(&self.stats).acked != acked_before;
        if !self.leg(coord, client).await {
            lock(&self.stats).reads_failed += 1;
            return;
        }
        let (pair, beyond) = self.clock_spread(coord);
        match self.check_read(&seen, started) {
            Ok(()) => {
                let mut s = lock(&self.stats);
                s.reads += 1;
                if overlapped {
                    s.reads_overlapped += 1;
                }
                s.max_pair_offset_ms = s.max_pair_offset_ms.max(pair);
                if beyond {
                    s.reads_beyond_bound += 1;
                }
            }
            Err(msg) => self.world.fail(format!(
                "read by reader {r} (style {style}, started {started:.3}) on n{}: {msg}",
                coord + 1
            )),
        }
    }

    /// The read's transaction: every account by point reads one at a time
    /// (style 0, with pauses), one multi-key read (1), or a scan of the
    /// table's logical range (2).
    async fn read_on(
        &self,
        coord: usize,
        e: &Engine,
        inc: u64,
        style: u64,
        rng: &SimRng,
    ) -> Result<BTreeMap<u64, Row>, StepError> {
        if !self.cfg.global_snapshot {
            let mut t = e.begin(TxnOptions::default())?;
            let seen = self.read_in(coord, e, inc, style, rng, &mut t).await?;
            t.rollback();
            return Ok(seen);
        }
        // With the global snapshot: shards owned elsewhere are read on
        // their owners at the view's timestamp; an uncertainty conflict
        // restarts the read (one statement, nothing returned yet).
        let sim = Arc::new(SimPath {
            local: e.clone(),
            coord,
            world: self.world.clone(),
            members: self.members.clone(),
            owners: self.owners.clone(),
            max_offset_ms: self.cfg.max_offset_ms.unsigned_abs(),
            copies: self.cfg.copy_reads.then(|| Arc::new(AtomicU64::new(0))),
            reference: self.cfg.reference.then(|| Arc::new(RefCounts::default())),
        });
        // `copy_reads`: the read runs as a reader session's statement.
        let policy = self.cfg.copy_reads.then(|| {
            let mode = if rng.chance(0.5) {
                sprig_engine::reads::ReadMode::Exact
            } else {
                sprig_engine::reads::ReadMode::Bounded {
                    max_lag: Duration::from_millis(250),
                }
            };
            sprig_engine::reads::ReadPolicy::new(mode, Duration::ZERO, 0)
        });
        let path: Arc<dyn CommitPath> = Arc::clone(&sim) as Arc<dyn CommitPath>;
        let mut t = Txn::begin_on(path, TxnOptions::default());
        // One statement the loop below restarts itself (its reads would
        // otherwise restart on their own, SE2260, waiting real time).
        t.begin_statement();
        let seen = loop {
            let got = match &policy {
                Some(p) => {
                    sprig_engine::reads::scope(
                        p.clone(),
                        self.read_in(coord, e, inc, style, rng, &mut t),
                    )
                    .await
                }
                None => self.read_in(coord, e, inc, style, rng, &mut t).await,
            };
            match got {
                Ok(seen) => {
                    t.rollback();
                    break Ok(seen);
                }
                Err(StepError::Engine(x)) if t.restart_pending() => {
                    // The restart waits (real time) for commits at or below
                    // the new view here; one held open across units would
                    // stall the simulator's thread: fail the read instead.
                    if let Some(u) = uncertain_of(&x) {
                        let sh = e.txn_shared();
                        sh.observe(u.ts);
                        if sh.visible_ts() < u.ts {
                            break Err(StepError::Gone(
                                "a commit at or below the restarted view is still open here",
                            ));
                        }
                    }
                    t.restart_statement()?;
                    lock(&self.stats).uncertainty_restarts += 1;
                }
                Err(x) => break Err(x),
            }
        };
        if let Some(n) = sim.copies.as_ref() {
            lock(&self.stats).copy_offers += n.load(Ordering::Relaxed);
        }
        if let Some(r) = sim.reference.as_ref() {
            let mut s = lock(&self.stats);
            s.reference_offers += r.offers.load(Ordering::Relaxed);
            s.reference_fallbacks += r.fallbacks.load(Ordering::Relaxed);
            s.reference_copy_served += r.served.load(Ordering::Relaxed);
        }
        seen
    }

    /// One attempt of [`SnapshotCluster::read_on`]'s reads in `t`.
    async fn read_in(
        &self,
        coord: usize,
        e: &Engine,
        inc: u64,
        style: u64,
        rng: &SimRng,
        t: &mut Txn,
    ) -> Result<BTreeMap<u64, Row>, StepError> {
        let mut seen = BTreeMap::new();
        let mut put = |key: &[u8], v: &[u8]| -> Result<(), StepError> {
            let id = key
                .get(key.len().saturating_sub(8)..)
                .and_then(|b| <[u8; 8]>::try_from(b).ok())
                .map(u64::from_be_bytes)
                .ok_or(StepError::Gone("a key without an account id"))?;
            let row = Row::decode(v).ok_or(StepError::Gone("a row that doesn't decode"))?;
            if seen.insert(id, row).is_some() {
                return Err(StepError::Gone("an account returned twice"));
            }
            Ok(())
        };
        self.step_on(coord, inc).await?;
        match style {
            0 => {
                let mut ids = self.ids();
                rng.shuffle(&mut ids);
                for id in ids {
                    self.step_on(coord, inc).await?;
                    let k = account_key(id);
                    if self.cfg.torn_reads {
                        std::mem::replace(t, e.begin(TxnOptions::default())?).rollback();
                    }
                    if let Some(v) = t.get(&k, ReadMode::Snapshot)?.expect_ready()? {
                        put(&k, &v)?;
                    }
                    if rng.chance(0.3) {
                        tokio::time::sleep(Duration::from_millis(rng.below(4))).await;
                    }
                }
            }
            1 => {
                let keys: Vec<Vec<u8>> = self.ids().into_iter().map(account_key).collect();
                let refs: Vec<&[u8]> = keys.iter().map(Vec::as_slice).collect();
                let got = t.get_snapshot_many(&refs)?;
                for (k, v) in keys.iter().zip(got) {
                    if let Some(v) = v {
                        put(k, &v)?;
                    }
                }
            }
            _ => {
                let limit = usize::try_from(self.cfg.accounts).unwrap_or(usize::MAX) + 8;
                for (k, v) in t.scan(&table_range(), Dir::Forward, limit, ReadMode::Snapshot)? {
                    put(&k, &v)?;
                }
                if self.cfg.reference {
                    self.step_on(coord, inc).await?;
                    for (k, v) in t.scan(&ref_range(), Dir::Forward, limit, ReadMode::Snapshot)? {
                        put(&k, &v)?;
                    }
                }
            }
        }
        self.step_on(coord, inc).await?;
        Ok(seen)
    }

    /// The largest offset between two nodes' clocks now (ms), and whether a
    /// probe on `idx` would find it beyond 80% of the bound against a
    /// majority of the others.
    fn clock_spread(&self, idx: usize) -> (u64, bool) {
        let epoch = std::time::UNIX_EPOCH + Duration::from_secs(SIM_EPOCH_SECS);
        let walls: Vec<i64> = self
            .members
            .iter()
            .map(|m| {
                let c = self.world.clock(&m.node);
                let skewed = c.wall().duration_since(epoch).unwrap_or_default();
                let skewed = i64::try_from(skewed.as_millis()).unwrap_or(0);
                skewed - i64::try_from(c.true_elapsed().as_millis()).unwrap_or(0)
            })
            .collect();
        let pair = walls
            .iter()
            .flat_map(|x| walls.iter().map(move |y| (x - y).unsigned_abs()))
            .max()
            .unwrap_or(0);
        let bad = self.cfg.max_offset_ms.unsigned_abs() * 8 / 10;
        let others = walls.len().saturating_sub(1);
        let beyond = walls
            .iter()
            .enumerate()
            .filter(|(j, w)| *j != idx && (**w - walls[idx]).unsigned_abs() > bad)
            .count();
        (pair, beyond * 2 > others)
    }

    /// Invariants 1–3 on one read that started at true time `started`.
    fn check_read(&self, seen: &BTreeMap<u64, Row>, started: f64) -> Result<(), String> {
        let ids = self.ids();
        let n = ids.len() as u64;
        if seen.len() as u64 != n {
            let missing: Vec<u64> = ids
                .into_iter()
                .filter(|id| !seen.contains_key(id))
                .collect();
            return Err(format!("accounts missing: {missing:?}"));
        }
        let total: i64 = seen.values().map(|r| r.balance).sum();
        let want = self.cfg.opening * i64::try_from(n).unwrap_or(0);
        let h = lock(&self.hist);
        if total != want {
            return Err(format!(
                "the accounts sum to {total}, not {want}: {}",
                describe(seen, &h)
            ));
        }
        for (id, row) in seen {
            if row.writer == 0 {
                if row.seq != 0 {
                    return Err(format!("account {id}: seq {} with no writer", row.seq));
                }
                continue;
            }
            let Some(t) = h.transfers.get(&row.writer) else {
                return Err(format!(
                    "account {id} holds a write of transfer {}, which nobody made",
                    row.writer
                ));
            };
            let (mine, other, other_seq) = if t.a == *id {
                (t.sa, t.b, t.sb)
            } else if t.b == *id {
                (t.sb, t.a, t.sa)
            } else {
                return Err(format!(
                    "account {id} holds a write of transfer {}, which didn't touch it",
                    row.writer
                ));
            };
            if row.seq != mine {
                return Err(format!(
                    "account {id}: transfer {} wrote seq {mine}, the read has {}",
                    row.writer, row.seq
                ));
            }
            let o = seen.get(&other).map_or(0, |r| r.seq);
            if o < other_seq {
                return Err(format!(
                    "part of transfer {} (cts {}): account {id} at seq {} but account {other} at \
                     seq {o}, below the {other_seq} it wrote; {}",
                    row.writer,
                    t.cts,
                    row.seq,
                    describe(seen, &h)
                ));
            }
        }
        for (id, acks) in &h.acked {
            let need = acks
                .iter()
                .filter(|(at, _)| *at < started)
                .map(|(_, s)| *s)
                .max()
                .unwrap_or(0);
            let got = seen.get(id).map_or(0, |r| r.seq);
            if got < need {
                return Err(format!(
                    "a stale read: account {id} at seq {got}, but seq {need} was acknowledged \
                     before the read started; {}",
                    describe(seen, &h)
                ));
            }
        }
        Ok(())
    }

    /// Heals everything, restarts killed nodes, and checks the end state:
    /// a last read on every coordinator (invariants 1–3), commit timestamps
    /// rising with each account's writes (5), nothing left prepared.
    ///
    /// # Errors
    /// A broken invariant.
    pub async fn check(&self) -> Result<SnapshotRunStats, String> {
        self.world.heal_all().await;
        for m in &self.members {
            self.world.net().wait_running(&m.node).await;
        }
        // Each node opens its engine again; then the resolver finishes
        // whatever a kill left open.
        let mut engines = Vec::new();
        for i in 0..self.members.len() {
            let mut tries = 0;
            let e = loop {
                if let Some((e, _)) = self.engine(i) {
                    break e;
                }
                tries += 1;
                if tries > 60_000 {
                    return Err(format!("n{} never came back", i + 1));
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            };
            engines.push(e);
        }
        for e in &engines {
            e.txn_shared().set_cross_unit_stale_ms(0);
        }
        // With S2 a participant may have to ask the anchor's leader (after
        // half a second of silence) and proxies go at the next sweep.
        let rounds = if self.cfg.remote_participant { 800 } else { 8 };
        for _ in 0..rounds {
            for e in &engines {
                Self::drain(e);
                e.resolve_cross_unit();
            }
            if self.cfg.remote_participant
                && engines
                    .iter()
                    .all(|e| e.txn_shared().cross_unit_open() == 0 && e.proxies_open() == 0)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        self.check_no_locks(&engines).await?;
        let mut coords: Vec<usize> = self.owners.clone();
        coords.sort_unstable();
        coords.dedup();
        for (i, e) in engines.iter().enumerate() {
            if e.txn_shared().cross_unit_open() != 0 {
                return Err(format!(
                    "{} commits across units still open after healing on node {i}: {} (units led per node: {:?})",
                    e.txn_shared().cross_unit_open(),
                    e.txn_shared().describe_cross_open(),
                    led_per_node(&engines)
                ));
            }
            if e.proxies_open() != 0 {
                return Err(format!(
                    "{} remote transactions' proxies still open after healing",
                    e.proxies_open()
                ));
            }
        }
        drop(engines);
        let started = self.now();
        for c in coords {
            let Some((e, inc)) = self.engine(c) else {
                return Err(format!("n{} is down after healing", c + 1));
            };
            let seen = self
                .read_on(c, &e, inc, 1, &self.world.rng().fork())
                .await
                .map_err(|x| format!("the last read on n{} failed: {x}", c + 1))?;
            self.check_read(&seen, started)
                .map_err(|x| format!("last read on n{}: {x}", c + 1))?;
        }
        // Acknowledged writes of an account commit in its write order.
        let h = lock(&self.hist);
        let mut per: BTreeMap<u64, Vec<(u64, u64, u64)>> = BTreeMap::new();
        for (id, t) in &h.transfers {
            if t.acked_at.is_some() {
                per.entry(t.a).or_default().push((t.sa, t.cts, *id));
                per.entry(t.b).or_default().push((t.sb, t.cts, *id));
            }
        }
        for (acct, mut v) in per {
            v.sort_unstable();
            for w in v.windows(2) {
                if w[0].0 == w[1].0 || w[0].1 >= w[1].1 {
                    return Err(format!(
                        "account {acct}: acknowledged transfers {} (seq {}, cts {}) and {} (seq {}, \
                         cts {}) are out of order",
                        w[0].2, w[0].0, w[0].1, w[1].2, w[1].0, w[1].1
                    ));
                }
            }
        }
        drop(h);
        let s = lock(&self.stats).clone();
        self.world.record(format!("snapshot stats {s:?}"));
        Ok(s)
    }

    /// After healing, every transaction has ended: no node's lock table
    /// holds anything (S2 runs; SE2035: a commit whose written units were
    /// all led elsewhere left the coordinator's own locks behind).
    async fn check_no_locks(&self, engines: &[Engine]) -> Result<(), String> {
        if !self.cfg.remote_participant {
            return Ok(());
        }
        let mut left = Vec::new();
        for _ in 0..400 {
            left = engines
                .iter()
                .enumerate()
                .filter_map(|(i, e)| {
                    let l = e.txn_shared().locks();
                    let n = (l.key_count(), l.gap_count());
                    (n != (0, 0)).then_some((i, n))
                })
                .collect();
            if left.is_empty() {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        Err(format!(
            "locks are still held after every transaction ended (node, keys, gaps): {left:?}"
        ))
    }

    /// Removes the run's files.
    pub fn cleanup(&self) {
        if let Some(m) = self.members.first()
            && let Some(base) = m.dir.parent()
        {
            let _ = std::fs::remove_dir_all(base);
        }
    }
}

/// The read's rows and the transfers that wrote them, for a failure report.
/// A reader's commit path on the home with the global snapshot: the home's
/// engine, except that shards owned elsewhere are read on their owners
/// ([`SimReader`]).
struct SimPath {
    local: Engine,
    coord: usize,
    world: World,
    members: Vec<Arc<Member>>,
    owners: Vec<usize>,
    max_offset_ms: u64,
    /// `copy_reads`: the home's copies of shards owned elsewhere are offered
    /// as ready (counted here).
    copies: Option<Arc<AtomicU64>>,
    /// `reference`: this node's copy of the reference unit is offered as
    /// ready to every statement, and how its reads were served counted.
    reference: Option<Arc<RefCounts>>,
}

/// `reference`: the reference unit's copy offers and how its reads were
/// served (`UnitReader::reference_read`), for one read.
#[derive(Default)]
struct RefCounts {
    offers: AtomicU64,
    fallbacks: AtomicU64,
    served: AtomicU64,
}

impl SimPath {
    fn owner_of(&self, unit: u64) -> Option<usize> {
        let (t, shard) = shards::shard_of_unit(UnitId(unit))?;
        if t != TENANT {
            return None;
        }
        owner_slot(shard).and_then(|i| self.owners.get(i).copied())
    }
}

impl CommitPath for SimPath {
    fn store(&self) -> &dyn sprig_engine::store::SortedStore {
        CommitPath::store(&self.local)
    }
    fn shared(&self) -> &sprig_engine::txn::TxnShared {
        self.local.txn_shared()
    }
    fn propose(
        &self,
        payload: Vec<u8>,
        durability: Option<Durability>,
    ) -> sprig_common::Result<DurableTicket> {
        CommitPath::propose(&self.local, payload, durability)
    }
    fn applied_index(&self) -> u64 {
        CommitPath::applied_index(&self.local)
    }
    fn unit_id(&self) -> u64 {
        CommitPath::unit_id(&self.local)
    }
    fn unit_of(&self, key: &[u8]) -> u64 {
        CommitPath::unit_of(&self.local, key)
    }
    fn notes_unit(&self) -> u64 {
        CommitPath::notes_unit(&self.local)
    }
    fn propose_many(
        &self,
        parts: Vec<(u64, Vec<u8>)>,
        durability: Option<Durability>,
    ) -> sprig_common::Result<Vec<DurableTicket>> {
        CommitPath::propose_many(&self.local, parts, durability)
    }
    fn propose_led(
        &self,
        unit: u64,
        epoch: u64,
        payload: Vec<u8>,
        durability: Option<Durability>,
    ) -> sprig_common::Result<DurableTicket> {
        CommitPath::propose_led(&self.local, unit, epoch, payload, durability)
    }
    fn applied_index_of(&self, unit: u64) -> u64 {
        CommitPath::applied_index_of(&self.local, unit)
    }
    fn durable_in_order(&self) -> bool {
        CommitPath::durable_in_order(&self.local)
    }
    fn settle(&self, ticket: &DurableTicket) -> sprig_common::Result<()> {
        CommitPath::settle(&self.local, ticket)
    }
    fn follows(&self) -> bool {
        true
    }
    fn follower_read(&self, unit: u64) -> sprig_common::Result<Option<sprig_engine::Ts>> {
        CommitPath::follower_read(&self.local, unit)
    }
    fn wait_split_fences(&self, keys: &mut dyn Iterator<Item = &[u8]>) {
        CommitPath::wait_split_fences(&self.local, keys);
    }
    fn place_key(&self, key: &[u8]) -> Option<Vec<u8>> {
        CommitPath::place_key(&self.local, key)
    }
    fn place_range(&self, range: &KeyRange) -> Option<Vec<KeyRange>> {
        CommitPath::place_range(&self.local, range)
    }
    fn map_epoch(&self, tenant: u64, object: u32) -> u64 {
        CommitPath::map_epoch(&self.local, tenant, object)
    }
    fn map_gen(&self) -> u64 {
        CommitPath::map_gen(&self.local)
    }
    fn hold_cutovers(
        &self,
        held: &[(u64, u32, u32)],
        writes: &mut dyn Iterator<Item = &[u8]>,
    ) -> Option<Box<dyn Send>> {
        CommitPath::hold_cutovers(&self.local, held, writes)
    }
    fn remote_reads(&self) -> bool {
        true
    }
    fn remote_reader(&self, unit: u64) -> Option<Arc<dyn UnitReader>> {
        let owner = self.owner_of(unit)?;
        (owner != self.coord).then(|| {
            let leader = Arc::new(SimReader {
                world: self.world.clone(),
                from: Arc::clone(&self.members[self.coord]),
                to: Arc::clone(&self.members[owner]),
                copies: self.copies.clone(),
                reference: self.reference.clone(),
            }) as Arc<dyn UnitReader>;
            // A reader session's statement, or any statement's read of the
            // reference unit: the engine's copy path decides.
            self.local.with_copy_reads(unit, leader)
        })
    }
    fn max_offset_ms(&self) -> u64 {
        self.max_offset_ms
    }
}

/// A shard's owner serving reads at a timestamp, as `UnitPeer` does: the
/// engine's `read_at_keys` / `read_at_scan` on the owner, when the owner runs
/// and the network lets the home reach it (else 39110, retryable). The call
/// takes no simulated time. Before it the owner's log is written and synced
/// (what the leader's wait for its pending versions to be durable would
/// do), and a read at a timestamp a commit held open across units on the
/// owner is below is refused rather than waited for (the wait is real time,
/// which would stall the simulator).
struct SimReader {
    world: World,
    from: Arc<Member>,
    to: Arc<Member>,
    /// `copy_reads`: the coordinator's own (stale) copy is offered as
    /// ready, and each offer counted.
    copies: Option<Arc<AtomicU64>>,
    /// `reference`: the coordinator's own (stale) copy of the reference
    /// unit is offered as ready, and its reads counted.
    reference: Option<Arc<RefCounts>>,
}

impl SimReader {
    fn owner(&self, at: &ReadAt) -> sprig_common::Result<Engine> {
        let refuse = |why: &str| {
            SprigError::new(
                sprig_common::SprigCode::ShardMoved,
                format!(
                    "ER_SPRIG_SHARD_MOVED: unit {}'s owner {}: {why}",
                    at.unit, self.to.node
                ),
            )
        };
        let net = self.world.net();
        if net.state(&self.to.node) != super::NodeState::Running
            || !net.reachable(&self.from.node, &self.to.node)
        {
            return Err(refuse("not reachable"));
        }
        let e = lock(&self.to.current)
            .clone()
            .ok_or_else(|| refuse("not running"))?;
        SnapshotCluster::drain(&e);
        let sh = e.txn_shared();
        sh.observe(at.rts);
        if sh.visible_ts() < at.rts {
            return Err(refuse("a commit at or below the read timestamp is open"));
        }
        // S2: a commit across nodes prepared here at or below the read has
        // no outcome here yet (the leader would wait, in real time).
        e.resolve_cross_unit();
        if sh.prepared_below(at.unit, at.read_ts()) {
            return Err(refuse(
                "a commit across nodes prepared below the read is open",
            ));
        }
        Ok(e)
    }
}

/// S2's participant between the simulated nodes, in process: the owner's
/// engine serves each call at once, when the owner runs and the network
/// lets `from` reach it (else 39110, and a request on a proxy there ends
/// the transaction). A lock wait polls (`NOWAIT`, then a short sleep in
/// simulated time) until the transaction's lock wait is over, so the
/// simulator's one thread never blocks.
struct SimParticipant {
    world: World,
    from: usize,
    members: Vec<Arc<Member>>,
    owners: Vec<usize>,
}

impl SimParticipant {
    /// The node owning `unit`: the tenant's unit is the home's.
    fn owner_of(&self, unit: u64) -> Option<usize> {
        if unit == Engine::unit_of_tenant(TENANT).0 {
            return Some(0);
        }
        let (t, shard) = shards::shard_of_unit(UnitId(unit))?;
        if t != TENANT {
            return None;
        }
        owner_slot(shard).and_then(|i| self.owners.get(i).copied())
    }

    fn target(&self, unit: u64) -> sprig_common::Result<Engine> {
        let refuse = |why: &str| {
            SprigError::new(
                sprig_common::SprigCode::ShardMoved,
                format!("ER_SPRIG_SHARD_MOVED: unit {unit}'s owner: {why}"),
            )
        };
        let to = self
            .owner_of(unit)
            .and_then(|o| self.members.get(o))
            .ok_or_else(|| refuse("no owner"))?;
        let net = self.world.net();
        if net.state(&to.node) != super::NodeState::Running
            || !net.reachable(&self.members[self.from].node, &to.node)
        {
            return Err(refuse("not reachable"));
        }
        lock(&to.current)
            .clone()
            .ok_or_else(|| refuse("not running"))
    }
}

/// The request with `NOWAIT` in place of a blocking wait, and whether it
/// had one.
fn no_wait(op: &LockOp) -> (LockOp, bool) {
    let nw = |r: &LockRequest| LockRequest {
        wait: sprig_engine::txn::Wait::NoWait,
        ..*r
    };
    let blocks = |r: &LockRequest| {
        matches!(
            r.wait,
            sprig_engine::txn::Wait::Block | sprig_engine::txn::Wait::Seconds(_)
        )
    };
    match op {
        LockOp::Lock { key, req } => (
            LockOp::Lock {
                key: key.clone(),
                req: nw(req),
            },
            blocks(req),
        ),
        LockOp::Get { key, req } => (
            LockOp::Get {
                key: key.clone(),
                req: nw(req),
            },
            blocks(req),
        ),
        other => (other.clone(), false),
    }
}

impl UnitParticipant for SimParticipant {
    fn lock(
        &self,
        at: &PartRef,
        op: LockOp,
        _interrupted: &(dyn Fn() -> bool + Sync),
    ) -> PartResult<LockReply> {
        let e = self
            .target(at.unit)
            .map_err(sprig_engine::txn::PartError::ends)?;
        e.part_lock(at, no_wait(&op).0)
    }

    fn lock_async<'a>(
        &'a self,
        at: &'a PartRef,
        op: LockOp,
        _interrupted: &'a (dyn Fn() -> bool + Sync),
    ) -> PartFuture<'a, LockReply> {
        Box::pin(async move {
            let (try_op, blocks) = no_wait(&op);
            let limit = at.opts.lock_wait_timeout.unwrap_or(Duration::from_secs(50));
            let deadline = tokio::time::Instant::now() + limit;
            loop {
                let e = self
                    .target(at.unit)
                    .map_err(sprig_engine::txn::PartError::ends)?;
                let r = e.part_lock(at, try_op.clone());
                drop(e);
                match r {
                    Err(x)
                        if blocks
                            && !x.ends_txn
                            && matches!(code_of(&x.error), 1205 | 3572)
                            && tokio::time::Instant::now() < deadline =>
                    {
                        tokio::time::sleep(Duration::from_millis(2)).await;
                    }
                    Err(x) if blocks && !x.ends_txn && matches!(code_of(&x.error), 1205 | 3572) => {
                        return Err(sprig_engine::txn::PartError::statement(
                            sprig_engine::txn::errors::lock_wait_timeout(),
                        ));
                    }
                    other => return other,
                }
            }
        })
    }

    fn prepare(&self, at: &PartRef, req: &PrepareReq) -> PartResult<sprig_engine::Ts> {
        let e = self
            .target(at.unit)
            .map_err(sprig_engine::txn::PartError::ends)?;
        e.part_prepare(at, req)
    }

    fn commit(
        &self,
        at: &PartRef,
        req: &PrepareReq,
        others: &[OtherShare],
    ) -> PartResult<sprig_engine::Ts> {
        let e = self
            .target(at.unit)
            .map_err(sprig_engine::txn::PartError::ends)?;
        e.part_commit(at, req, others)
    }

    fn release(&self, at: &PartRef, interrupt_only: bool) {
        if let Ok(e) = self.target(at.unit) {
            e.part_release(at, interrupt_only);
        }
    }

    fn resolve(&self, req: ResolveReq, done: Done<bool>) {
        if let Ok(e) = self.target(req.unit) {
            let finished = e.part_resolve(&req).unwrap_or(false);
            drop(e);
            done(finished);
        }
    }

    fn outcome(&self, req: OutcomeReq, done: Done<Option<RemoteOutcome>>) {
        if let Ok(e) = self.target(req.anchor) {
            let o = e.anchor_outcome(&req).ok();
            drop(e);
            done(o);
        }
    }

    fn serves(&self, unit: u64) -> Option<bool> {
        Some(self.owner_of(unit).is_some_and(|o| o != self.from))
    }
}

impl UnitReader for SimReader {
    fn get(
        &self,
        at: &ReadAt,
        keys: &[&[u8]],
    ) -> sprig_common::Result<RemoteRead<Vec<Option<sprig_engine::locks::Bytes>>>> {
        self.owner(at)?.read_at_keys(at, keys)
    }
    fn scan(&self, at: &ReadAt, req: &ScanReq<'_>) -> sprig_common::Result<RemoteRead<ScanPage>> {
        self.owner(at)?.read_at_scan(at, req)
    }
    fn copy_ready(&self, unit: u64) -> bool {
        if shards::is_reference_unit(UnitId(unit)) {
            return self.reference.as_ref().is_some_and(|r| {
                r.offers.fetch_add(1, Ordering::Relaxed);
                true
            });
        }
        self.copies.as_ref().is_some_and(|n| {
            n.fetch_add(1, Ordering::Relaxed);
            true
        })
    }
    fn reference_read(
        &self,
        _unit: u64,
        served: sprig_engine::txn::remote::ReferenceServed,
        _waited: Duration,
    ) {
        use sprig_engine::txn::remote::ReferenceServed as S;
        if let Some(r) = self.reference.as_ref() {
            match served {
                S::Copy => r.served.fetch_add(1, Ordering::Relaxed),
                S::Behind | S::Refused | S::NotReady | S::Stale => {
                    r.fallbacks.fetch_add(1, Ordering::Relaxed)
                }
                S::Primary => 0,
            };
        }
    }
}

fn describe(seen: &BTreeMap<u64, Row>, h: &History) -> String {
    seen.iter()
        .map(|(id, r)| {
            let t = h.transfers.get(&r.writer).map_or_else(String::new, |t| {
                format!(" by {}->{} cts {} acked {:?}", t.a, t.b, t.cts, t.acked_at)
            });
            format!("[{id}: {} seq {} w {}{t}]", r.balance, r.seq, r.writer)
        })
        .collect::<Vec<_>>()
        .join(" ")
}

/// One run as a simulation body: starts the cluster, runs the plan and the
/// workload together, checks, and adds the run's counts to `totals`.
///
/// # Errors
/// A broken invariant, or a setup failure.
pub async fn body(
    world: World,
    plan: FaultPlan,
    cfg: SnapshotSimConfig,
    totals: Option<Arc<Mutex<(u64, SnapshotRunStats)>>>,
) -> SimResult {
    let c = SnapshotCluster::start(&world, cfg)?;
    let w = Arc::clone(&c);
    tokio::join!(world.run_plan(&plan), w.run_workload());
    let s = c.check().await;
    c.cleanup();
    let s = s?;
    if let Some(t) = totals {
        let mut t = lock(&t);
        t.0 += 1;
        t.1.add(&s);
    }
    Ok(())
}

/// The units each engine leads, for a failing check's message.
fn led_per_node(engines: &[Engine]) -> Vec<Vec<u64>> {
    engines
        .iter()
        .map(|x| {
            x.units()
                .into_iter()
                .filter(|(u, _)| x.leader_epoch(*u) > 0)
                .map(|(u, _)| u.0)
                .collect()
        })
        .collect()
}
