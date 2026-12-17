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
//! random). A background task moves leaderships (often those of the
//! running job's sources, so some land between a cutover's proposal and
//! its apply).
//!
//! Clients write rows two ways: by their own copy of the shard map (a
//! router: it learns a split only from the refusal a retired span gives,
//! and retries there), or by the row's logical key under shard 0, which
//! the engine's transaction layer places (SE586, the SQL backend's path).
//! They also claim values of a unique index (logical keys, kind `UNIQUE`):
//! an entry placed by the hash of its own key (SE582), written only if a
//! current read finds the value free, and sometimes released (deleted). Readers take one read view on a node
//! (most often the tenant's leader) and scan the table's rows and the
//! unique index by their logical ranges (every shard of the node's map,
//! merged back), and read one row by its logical key, while splits, merges
//! and cutovers run; the driver reads so on every node with each cutover's
//! fence closed and again once its leader applied it.
//!
//! With `redis` set the moving object is a Redis database instead
//! (SE1646): it leaves shard 0 under the hash-slot rule, its rows are
//! Redis keys' metadata (a third of them sharing hash tags) and its unique
//! values elements of collections whose uids carry their slot, so every
//! "routing hash" below is the slot's; readers also read one collection's
//! own range, which the engine serves from the one shard of its slot.
//!
//! With `graph` set the moving object is a graph's data (SE1651): it
//! leaves shard 1 (graph data's logical shard, in the tenant's unit) under
//! the graph-slot rule; its rows are nodes (`P,0|node`, placed by the node
//! id's slot) and its unique values relationship records (`P,1|edge`)
//! whose ids carry a slot, so every "routing hash" below is a graph slot's
//! and every logical key is under shard 1; readers also read one node's
//! own range, which the engine serves from the one shard of its slot. A
//! key of the graph under shard 0 (its names) never moves.
//!
//! Invariants, checked while the run goes (6, 7) and once everything is
//! healed and every replica of every unit has the same checksum:
//!
//! 1. Every row's final value is its last acknowledged one (or a later
//!    write whose outcome was unknown), it is in the shard the final map
//!    routes its hash to, and in no other serving shard.
//! 2. No write reached a retired span after its cutover: every version in
//!    it is at or below the cutover's timestamp.
//! 3. At its cutover, each target held exactly the source's entries (rows
//!    and index entries) of its hash range: read at the cutover's
//!    timestamp, target and source agree entry by entry.
//! 4. Every unit's replicas converge (equal checksums), and every serving
//!    shard's unit is whole on every replica.
//! 5. Jobs end retired on every source, or never started; a target holds
//!    nothing unless its job cut over.
//! 6. Reads see one owner per entry: a scan never returns a row or a
//!    unique value twice, nor a value nobody tried to write there; on a
//!    node leading every unit of its map it returns every row; a point
//!    read there finds its row.
//! 7. A unique value is never acknowledged to two claims without a
//!    release between them (by commit timestamp), across splits and
//!    merges.
//! 8. Each unique value's entry ends in the shard its own key's hash
//!    routes to (not its row's), in no other, holding what its last
//!    acknowledged claim or release left (or a later unknown one's), so a
//!    release's delete marker crossed every split too.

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
use sprig_engine::txn::hlc::CommonClock;
use sprig_engine::txn::{Dir, ReadMode, TxnOptions};
use sprig_engine::{Engine, EngineClock, EngineConfig, StoreKind, UnitId};
use sprig_raft::{EngineNode, EngineNodeOptions, MemLogStore, NodeId, RaftConfig, Transport};

use super::raft::{RaftCluster, RaftSimConfig, TrueClock, name};
use super::{FaultPlan, SimNet, SimResult, SimRng, World};
use crate::faults::Node;

/// The tenant whose table is split (away from the other suites' ids).
pub const TENANT: u64 = 9_100;
/// The table's object.
const OBJECT: u32 = 1;
/// Another object of the tenant that never moves.
const STAY: u32 = 2;

/// The simulated cluster's shape and workload.
#[derive(Debug, Clone)]
#[allow(clippy::struct_excessive_bools)] // independent switches of a suite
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
    /// Share of row writes made by the row's logical key (placed by the
    /// engine) instead of the client's own map.
    pub logical: f64,
    /// Values of the unique index clients claim (0: no claims).
    pub uniques: u64,
    /// Share of client operations that claim a unique value.
    pub claims: f64,
    /// Reader tasks.
    pub readers: u64,
    /// Leadership transfers in the background.
    pub transfers: bool,
    /// Raft timings.
    pub raft: RaftConfig,
    /// Called with each node's engine as it opens (every incarnation),
    /// before its Raft node starts: what a suite attaches to every replica
    /// (`sim::feed`'s change logs).
    pub on_open: Option<OnOpen>,
    /// Called with each node's engine once its Raft node is open, before
    /// the node runs (every incarnation): where a gateway opens its change
    /// log (`sim::feed`'s reopened suite).
    pub after_open: Option<OnOpen>,
    /// Engines store plaintext (encryption off). Each incarnation's
    /// in-memory store starts with no keys, so files kept across
    /// incarnations (`sim::feed`'s reopened change logs) can't be read
    /// back sealed.
    pub plain: bool,
    /// The moving object is a Redis database split by hash slot (SE1646)
    /// rather than a SQL table: rows are Redis keys' metadata, unique
    /// values elements of collections whose uids carry their slot.
    pub redis: bool,
    /// The moving object is a graph's data split out of shard 1 by graph
    /// slot (SE1651): rows are nodes, unique values relationship records
    /// whose ids carry a slot.
    pub graph: bool,
    /// Share of row writes made as XA branches (SE2195): `XA PREPARE`, a
    /// pause, then `XA COMMIT` on whichever node leads the branch's unit
    /// by then (after kills and leadership moves too). Every prepared
    /// branch must commit: a cutover waits for a branch holding rows of its
    /// span. 0 by default (SQL tables only).
    pub xa: f64,
}

/// A hook on each opened engine: node id, incarnation, the engine, and the
/// incarnation's own directory.
#[derive(Clone)]
pub struct OnOpen(pub Arc<OnOpenFn>);

/// [`OnOpen`]'s function.
pub type OnOpenFn = dyn Fn(NodeId, u64, &Engine, &std::path::Path) + Send + Sync;

impl std::fmt::Debug for OnOpen {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("OnOpen")
    }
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
            logical: 0.5,
            uniques: 96,
            claims: 0.25,
            readers: 2,
            transfers: true,
            raft: RaftConfig {
                static_voters: vec![1, 2, 3],
                ..RaftConfig::default()
            },
            on_open: None,
            after_open: None,
            plain: false,
            redis: false,
            graph: false,
            xa: 0.0,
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
    /// Row writes made by logical key (acknowledged or not).
    pub logical_writes: u64,
    /// Unique claims acknowledged.
    pub claims: u64,
    /// Unique releases (deletes) acknowledged.
    pub releases: u64,
    /// Read views taken (scans and a point read each).
    pub reads: u64,
    /// Of them, on a node leading every unit of its map (every row
    /// checked present).
    pub full_reads: u64,
    /// Of them, taken while a cutover was on its way on that node.
    pub reads_at_cutover: u64,
    /// Leadership transfers asked for.
    pub transfers: u64,
    /// XA branches prepared (acknowledged).
    pub xa_prepared: u64,
    /// XA branches committed (acknowledged).
    pub xa_committed: u64,
    /// XA COMMITs that went to another node than the branch's prepare (a
    /// leadership move or a kill in between).
    pub xa_moved: u64,
    /// Cutovers refused because a prepared XA branch held rows of the span.
    pub xa_waits: u64,
}

impl ShardRunStats {
    /// Adds `s` to these totals.
    pub fn add(&mut self, s: &ShardRunStats) {
        self.acked += s.acked;
        self.failed += s.failed;
        self.rerouted += s.rerouted;
        self.jobs_done += s.jobs_done;
        self.chunks += s.chunks;
        self.driver_crashes += s.driver_crashes;
        self.logical_writes += s.logical_writes;
        self.claims += s.claims;
        self.releases += s.releases;
        self.reads += s.reads;
        self.full_reads += s.full_reads;
        self.reads_at_cutover += s.reads_at_cutover;
        self.transfers += s.transfers;
        self.xa_prepared += s.xa_prepared;
        self.xa_committed += s.xa_committed;
        self.xa_moved += s.xa_moved;
        self.xa_waits += s.xa_waits;
    }
}

/// How the moving object's entries look and where they go: a SQL table
/// (rows `P,0|id`, unique values `U,1|u..`, each placed by its whole key),
/// or a Redis database (SE1646): rows are keys' metadata `M,0|str(key)`,
/// some keys sharing a hash tag, and unique values are elements
/// `E,0|uid|f` of collections whose uids carry their key's slot, all
/// placed by hash slot.
#[derive(Debug, Clone, Copy)]
struct Layout {
    redis: bool,
    graph: bool,
}

impl Layout {
    /// The moving object.
    fn object(self) -> u32 {
        if self.redis {
            keys::REDIS_OBJECTS.start
        } else if self.graph {
            shards::rules::GRAPH_OBJECTS.start + 1
        } else {
            OBJECT
        }
    }

    /// The shard its logical keys are under: 1 for a graph's data.
    fn base(self) -> u32 {
        if self.graph {
            shards::rules::GRAPH_DATA_SHARD
        } else {
            0
        }
    }

    /// A key of the moving object's graph under shard 0 (a name in its
    /// dictionary), which never moves.
    fn graph_name_key(self) -> Vec<u8> {
        let mut k = KeyPrefix {
            tenant: TENANT,
            shard: 0,
            object: self.object(),
            kind: kind::META,
            index: 1,
        }
        .to_vec();
        k.extend_from_slice(b"lPerson");
        k
    }

    /// Unique value `u`'s relationship id (graph): slotted by a slot of its
    /// own.
    fn uniq_edge(u: u64) -> u64 {
        shards::rules::graph_slotted_id(
            u + 1,
            shards::rules::graph_slot(u.wrapping_mul(7919).wrapping_add(3)),
        )
    }

    /// The rows' kind and index.
    fn row_kind(self) -> (u8, u16) {
        if self.redis {
            (kind::META, 0)
        } else {
            (kind::PRIMARY, 0)
        }
    }

    /// The unique values' kind and index.
    fn uniq_kind(self) -> (u8, u16) {
        if self.redis {
            (kind::ELEMENTS, 0)
        } else if self.graph {
            (kind::PRIMARY, 1)
        } else {
            (kind::UNIQUE, 1)
        }
    }

    /// An entry key of the moving object: `kind`/`index` then `suffix`.
    fn entry_key(self, shard: u32, kind: u8, index: u16, suffix: &[u8]) -> Vec<u8> {
        let mut k = KeyPrefix {
            tenant: TENANT,
            shard,
            object: self.object(),
            kind,
            index,
        }
        .to_vec();
        k.extend_from_slice(suffix);
        k
    }

    /// Row `id`'s Redis key: a third of the keys share one of four hash
    /// tags (so they share a slot, and a shard).
    fn redis_key(id: u64) -> String {
        if id.is_multiple_of(3) {
            format!("{{t{}}}k{id}", id % 4)
        } else {
            format!("k{id}")
        }
    }

    /// Row `id`'s key bytes after the prefix.
    fn row_suffix(self, id: u64) -> Vec<u8> {
        if self.redis {
            let mut s = Vec::new();
            keys::memcmp::put_bytes(&mut s, Self::redis_key(id).as_bytes());
            s
        } else {
            id.to_be_bytes().to_vec()
        }
    }

    /// The row a key's bytes after the prefix name.
    fn row_of(self, suffix: &[u8]) -> Option<u64> {
        if self.redis {
            let (key, rest) = keys::memcmp::get_bytes(suffix).ok()?;
            if !rest.is_empty() {
                return None;
            }
            let key = String::from_utf8(key).ok()?;
            let (_, id) = key.rsplit_once('k')?;
            let id = id.parse().ok()?;
            (Self::redis_key(id) == key).then_some(id)
        } else {
            <[u8; 8]>::try_from(suffix).ok().map(u64::from_be_bytes)
        }
    }

    /// Row `id`'s key under `shard`.
    fn row_key(self, shard: u32, id: u64) -> Vec<u8> {
        let (k, i) = self.row_kind();
        self.entry_key(shard, k, i, &self.row_suffix(id))
    }

    /// Row `id`'s routing hash: of its whole key, or its key's slot.
    fn row_hash(self, id: u64) -> u64 {
        if self.redis {
            shards::rules::slot_hash(shards::redis_slot(Self::redis_key(id).as_bytes()))
        } else if self.graph {
            shards::rules::graph_slot_hash(shards::rules::graph_slot(id))
        } else {
            shards::route_hash(&id.to_be_bytes())
        }
    }

    /// Unique value `u`'s collection uid (Redis): slotted by the slot of a
    /// key of its own.
    fn uniq_uid(u: u64) -> u64 {
        shards::rules::slotted_uid(u, shards::redis_slot(format!("u{u}").as_bytes()))
    }

    /// The unique entry's key bytes for value `u` (after the prefix).
    fn uniq_suffix(self, u: u64) -> Vec<u8> {
        if self.graph {
            return Self::uniq_edge(u).to_be_bytes().to_vec();
        }
        if self.redis {
            let mut s = Self::uniq_uid(u).to_be_bytes().to_vec();
            s.push(b'f');
            s
        } else {
            let mut s = b"u".to_vec();
            s.extend_from_slice(&u.to_be_bytes());
            s
        }
    }

    /// The unique value a key's bytes after the prefix name.
    fn uniq_of(self, suffix: &[u8]) -> Option<u64> {
        if self.graph {
            let id = <[u8; 8]>::try_from(suffix).ok().map(u64::from_be_bytes)?;
            let u = (id >> shards::rules::GRAPH_SLOT_BITS).checked_sub(1)?;
            return (Self::uniq_edge(u) == id).then_some(u);
        }
        if self.redis {
            let uid = suffix
                .strip_suffix(b"f")
                .and_then(|s| <[u8; 8]>::try_from(s).ok())
                .map(u64::from_be_bytes)?;
            let u = (uid & !shards::rules::UID_SLOTTED) >> 14;
            (Self::uniq_uid(u) == uid).then_some(u)
        } else {
            suffix
                .strip_prefix(b"u")
                .and_then(|s| <[u8; 8]>::try_from(s).ok())
                .map(u64::from_be_bytes)
        }
    }

    /// The unique entry of `u` under `shard`.
    fn uniq_key(self, shard: u32, u: u64) -> Vec<u8> {
        let (k, i) = self.uniq_kind();
        self.entry_key(shard, k, i, &self.uniq_suffix(u))
    }

    /// Unique value `u`'s routing hash: of its own key, or its uid's slot.
    fn uniq_hash(self, u: u64) -> u64 {
        if self.graph {
            return shards::rules::graph_slot_hash(shards::rules::graph_slot(Self::uniq_edge(u)));
        }
        if self.redis {
            shards::rules::uid_hash(Self::uniq_uid(u))
        } else {
            shards::route_hash(&self.uniq_suffix(u))
        }
    }

    /// Every row under `shard`.
    fn row_range(self, shard: u32) -> KeyRange {
        let (k, i) = self.row_kind();
        KeyRange::prefix(&self.entry_key(shard, k, i, &[]))
    }

    /// Every unique entry under `shard`.
    fn uniq_range(self, shard: u32) -> KeyRange {
        let (k, i) = self.uniq_kind();
        KeyRange::prefix(&self.entry_key(shard, k, i, &[]))
    }

    /// One Redis collection's elements (value `u`'s), under shard 0: a
    /// range the engine places whole in one shard.
    fn collection_range(self, u: u64) -> KeyRange {
        let (k, i) = self.uniq_kind();
        KeyRange::prefix(&self.entry_key(0, k, i, &Self::uniq_uid(u).to_be_bytes()))
    }

    /// One node's own range (graph): a range the engine places whole in
    /// one shard.
    fn node_range(self, id: u64) -> KeyRange {
        KeyRange::prefix(&self.row_key(self.base(), id))
    }

    /// What [`values_at`] keys row `id` by (see [`tail`]).
    fn row_tail(self, id: u64) -> Vec<u8> {
        self.row_key(self.base(), id)[12..].to_vec()
    }

    /// The unique value a [`tail`] of the unique entries names.
    fn uniq_of_tail(self, t: &[u8]) -> Option<u64> {
        let head = self.uniq_range(self.base()).start[12..].to_vec();
        t.strip_prefix(head.as_slice())
            .and_then(|s| self.uniq_of(s))
    }

    /// The routing hash of a [`tail`]: of its bytes after the prefix, or by
    /// the Redis slot rule.
    fn tail_hash(self, t: &[u8]) -> u64 {
        if self.redis {
            let mut l = vec![0u8; 12];
            l.extend_from_slice(t);
            shards::Placement::RedisSlot.hash(&l).unwrap_or(0)
        } else if self.graph {
            let mut l = vec![0u8; 12];
            l.extend_from_slice(t);
            shards::Placement::GraphVertex.hash(&l).unwrap_or(0)
        } else {
            shards::route_hash(t.get(keys::PREFIX_LEN - 12..).unwrap_or_default())
        }
    }
}

/// A key of an object that never moves (`STAY`).
fn stay_key(id: u64) -> Vec<u8> {
    let mut k = KeyPrefix {
        tenant: TENANT,
        shard: 0,
        object: STAY,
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
/// into shards 2 and 3; shard 2 into 4 and 5; 4 and 5 back into 6. A Redis
/// database leaves shard 0 under its slot rule (the targets' bounds are
/// slot boundaries: slots 8192 and 4096); a graph's data leaves shard 1
/// under its graph-slot rule (bounds at graph slots 512 and 256).
fn jobs(lay: Layout) -> Vec<SplitSpec> {
    vec![
        SplitSpec {
            job: 1,
            tenant: TENANT,
            sources: vec![lay.base()],
            objects: vec![lay.object()],
            targets: vec![
                Target { lo: 0, shard: 2 },
                Target {
                    lo: 1 << 63,
                    shard: 3,
                },
            ],
            dist: if lay.redis {
                vec![(lay.object(), shards::Placement::RedisSlot)]
            } else if lay.graph {
                vec![(lay.object(), shards::Placement::GraphVertex)]
            } else {
                Vec::new()
            },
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
            dist: Vec::new(),
        },
        SplitSpec {
            job: 3,
            tenant: TENANT,
            sources: vec![4, 5],
            objects: vec![],
            targets: vec![Target { lo: 0, shard: 6 }],
            dist: Vec::new(),
        },
    ]
}

/// A shard map: `(lo, shard)` by `lo`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Map(Vec<(u64, u32)>);

impl Map {
    fn start(lay: Layout) -> Map {
        Map(vec![(0, lay.base())])
    }

    fn route_hash(&self, h: u64) -> u32 {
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

/// A claim (`owner` set) or a release (`None`) of a unique value that may
/// have taken effect.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ClaimOp {
    /// Its commit timestamp (0: unknown, it may sit anywhere).
    cts: u64,
    /// The owner it wrote, or `None` for a release (a delete).
    owner: Option<String>,
    /// Acknowledged, else its outcome is unknown.
    acked: bool,
}

/// The states a unique value may end in, given its operations: the last
/// acknowledged one's, or any later (or unplaced) unknown one's; with no
/// acknowledged one, absent or any unknown one's.
fn claim_ends(ops: &[ClaimOp]) -> Vec<Option<String>> {
    let last = ops.iter().filter(|o| o.acked).max_by_key(|o| o.cts);
    let floor = last.map_or(0, |o| o.cts);
    let mut out = vec![last.and_then(|o| o.owner.clone())];
    out.extend(
        ops.iter()
            .filter(|o| !o.acked && (o.cts == 0 || o.cts > floor))
            .map(|o| o.owner.clone()),
    );
    out
}

/// Two acknowledged claims of one value with no release that may sit
/// between them (invariant 7), if any.
fn double_claim(ops: &[ClaimOp]) -> Option<(ClaimOp, ClaimOp)> {
    let mut claims: Vec<&ClaimOp> = ops
        .iter()
        .filter(|o| o.acked && o.owner.is_some())
        .collect();
    claims.sort_by_key(|o| o.cts);
    claims.windows(2).find_map(|w| {
        let released = ops.iter().any(|r| {
            r.owner.is_none()
                && ((!r.acked && r.cts == 0) || (w[0].cts < r.cts && r.cts < w[1].cts))
        });
        (!released).then(|| (w[0].clone(), w[1].clone()))
    })
}

/// A simulated cluster splitting one tenant's table.
pub struct ShardCluster {
    world: World,
    cfg: ShardSimConfig,
    /// The moving object's layout (SQL table or Redis database).
    lay: Layout,
    members: Vec<Arc<Member>>,
    stats: Mutex<ShardRunStats>,
    rows: Mutex<BTreeMap<u64, RowLog>>,
    /// Every value any client tried to give a row, before its commit (a
    /// reader may see a commit before its client hears of it).
    tried: Mutex<BTreeMap<u64, BTreeSet<String>>>,
    /// Unique claims and releases by value.
    claims: Mutex<BTreeMap<u64, Vec<ClaimOp>>>,
    /// Every owner any client tried to claim a unique value for.
    tried_claims: Mutex<BTreeMap<u64, BTreeSet<String>>>,
    /// The units of the job the driver is running (the transfers' bias).
    driving: Mutex<Vec<UnitId>>,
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
/// key after `tenant | shard` (a row and its copy under another shard
/// agree); deleted keys left out.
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
                out.insert(logical[12..].to_vec(), v);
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

/// The stored versions of the key whose tail (after `tenant | shard`) is
/// `tail` in `range` at or below `at`, newest first (up to 6): `(ts,
/// value)`, `None` for a delete; and how many are above `at`.
fn versions_of(
    e: &Engine,
    range: &KeyRange,
    tail: &[u8],
    at: u64,
) -> (Vec<(u64, Option<String>)>, usize) {
    let mut out = Vec::new();
    let mut above = 0;
    let mut it = e.store().iter(Cf::Data, IterOpts::range(range));
    it.seek(&range.start);
    while it.valid() {
        if let Some((logical, ts)) = keys::split_version(it.key())
            && logical.len() >= 12
            && &logical[12..] == tail
        {
            if ts.0 > at {
                above += 1;
            } else if out.len() < 6 {
                let v = visible(it.value()).map(|v| String::from_utf8_lossy(&v).into_owned());
                out.push((ts.0, v));
            }
        }
        it.next();
    }
    (out, above)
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
        // Each mode its own directory: both suites run in one process, from
        // the same seeds.
        let base = std::env::temp_dir().join(format!(
            "sprig-sim-shards{}-{}-{}",
            if cfg.redis {
                "-redis"
            } else if cfg.graph {
                "-graph"
            } else {
                ""
            },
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
            lay: Layout {
                redis: cfg.redis,
                graph: cfg.graph,
            },
            cfg,
            members,
            stats: Mutex::new(ShardRunStats::default()),
            rows: Mutex::new(BTreeMap::new()),
            tried: Mutex::new(BTreeMap::new()),
            claims: Mutex::new(BTreeMap::new()),
            tried_claims: Mutex::new(BTreeMap::new()),
            driving: Mutex::new(Vec::new()),
        });
        for m in &c.members {
            c.spawn_member(m);
        }
        c
    }

    fn spawn_member(&self, m: &Arc<Member>) {
        let m = Arc::clone(m);
        let raft = self.cfg.raft.clone();
        let on_open = self.cfg.on_open.clone();
        let after_open = self.cfg.after_open.clone();
        let plain = self.cfg.plain;
        self.world.spawn_node(&name(m.id), move |ctx| {
            let m = Arc::clone(&m);
            let raft = raft.clone();
            let on_open = on_open.clone();
            let after_open = after_open.clone();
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
                let dir = m.dir.join(format!("i{}", ctx.incarnation));
                let mut c = EngineConfig::new(dir.clone());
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
                if plain {
                    c.encryption = sprig_engine::crypt::Choice::Off;
                }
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
                if let Some(h) = &on_open {
                    (h.0)(m.id, ctx.incarnation, &engine, &dir);
                }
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
                if let Some(h) = &after_open {
                    (h.0)(m.id, ctx.incarnation, &engine, &dir);
                }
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

    /// The world it runs in.
    #[must_use]
    pub fn world(&self) -> &World {
        &self.world
    }

    /// Node `id`'s engine, while the node runs.
    #[must_use]
    pub fn engine_of(&self, id: NodeId) -> Option<Engine> {
        self.engine(id)
    }

    /// A running node that leads `unit`, highest epoch first.
    #[must_use]
    pub fn leader_of(&self, unit: UnitId) -> Option<(NodeId, Engine)> {
        self.leader(unit)
    }

    /// Every unit a run may use: the tenant's, then the jobs' targets.
    #[must_use]
    pub fn units() -> Vec<UnitId> {
        Self::all_units()
    }

    /// A small write on `unit`'s leader (the tenant's unit only), or a
    /// start of its group when no node leads it: moves its log, and so its
    /// resolved timestamp, on.
    pub async fn nudge_unit(&self, unit: UnitId) {
        self.nudge(unit).await;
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
                        t.put(self.lay.row_key(self.lay.base(), id), b"init".to_vec())
                            .ok()?;
                    }
                    t.put(stay_key(1), b"stays".to_vec()).ok()?;
                    if self.lay.graph {
                        t.put(self.lay.graph_name_key(), b"stays".to_vec()).ok()?;
                    }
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
        for rid in 0..self.cfg.readers {
            let me = Arc::clone(self);
            tasks.push(
                self.world
                    .spawn(&format!("shards reader {rid}"), async move {
                        me.reader(deadline).await;
                    }),
            );
        }
        if self.cfg.transfers {
            let me = Arc::clone(self);
            tasks.push(self.world.spawn("shards transfers", async move {
                me.transfers(deadline).await;
            }));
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

    /// Every unit a run may use: the tenant's, then the jobs' targets.
    fn all_units() -> Vec<UnitId> {
        std::iter::once(UnitId(TENANT))
            .chain([2u32, 3, 4, 5, 6].into_iter().map(unit_of))
            .collect()
    }

    /// Where a logical key with routing hash `h` goes: the shard the
    /// tenant's leader's map routes it to (shard 0 before any split), and
    /// the leader of that shard's unit.
    fn logical_leader(&self, h: u64) -> Option<(u32, UnitId, Engine)> {
        let (_, home) = self.leader(UnitId(TENANT))?;
        let shard = home
            .object_map(TENANT, self.lay.object())
            .map_or(self.lay.base(), |m| m.route(h));
        let unit = unit_of(shard);
        if let Some((_, e)) = self.leader(unit) {
            Some((shard, unit, e))
        } else {
            self.kick(unit);
            None
        }
    }

    /// Claims unique value `u` for a new owner: a current read of its
    /// entry, then the entry if the value is free (logical keys, placed by
    /// the engine). A value held already is sometimes released instead (its
    /// entry deleted), so delete markers cross splits too.
    async fn claim(&self, cid: u64, seq: u64, rng: &SimRng) {
        let u = rng.below(self.cfg.uniques.max(1));
        let Some((shard, _, eng)) = self.logical_leader(self.lay.uniq_hash(u)) else {
            return;
        };
        let owner = format!("c{cid}u{seq}");
        lock(&self.tried_claims)
            .entry(u)
            .or_default()
            .insert(owner.clone());
        let release = rng.chance(0.4);
        let mut cts = 0u64;
        // What the transaction wrote: the owner, or `None` for a release.
        let mut wrote: Option<Option<String>> = None;
        let res = async {
            let mut txn = eng.begin(TxnOptions::default())?;
            let key = self.lay.uniq_key(self.lay.base(), u);
            if txn.read_current(&key)?.is_some() {
                if !release {
                    txn.rollback();
                    return Ok(());
                }
                txn.delete(key)?;
                wrote = Some(None);
            } else {
                txn.put(key, owner.as_bytes().to_vec())?;
                wrote = Some(Some(owner.clone()));
            }
            let ticket = txn.commit()?;
            cts = ticket.cts().0;
            ticket.wait_async().await
        }
        .await;
        let Some(wrote) = wrote else {
            if res.is_err() {
                lock(&self.stats).failed += 1;
            }
            return;
        };
        let acked = match &res {
            Ok(()) => {
                let mut st = lock(&self.stats);
                if wrote.is_some() {
                    st.claims += 1;
                } else {
                    st.releases += 1;
                }
                true
            }
            Err(err) => {
                lock(&self.stats).failed += 1;
                if !(err.code() == Some(SprigCode::CommitOutcomeUnknown)
                    || (cts != 0 && err.code() != Some(SprigCode::ShardMoved)))
                {
                    return;
                }
                false
            }
        };
        self.world.record(format!(
            "shards: unique {u} shard {shard} {} {} cts {cts}",
            wrote.as_deref().unwrap_or("released"),
            if acked { "ok" } else { "unknown" }
        ));
        lock(&self.claims).entry(u).or_default().push(ClaimOp {
            cts,
            owner: wrote,
            acked,
        });
    }

    /// Takes read views while the jobs run and checks what they see (6).
    async fn reader(&self, deadline: tokio::time::Instant) {
        let rng = self.world.rng().fork();
        while tokio::time::Instant::now() < deadline {
            // Read often while a cutover is on its way somewhere: its fence
            // lasts a few milliseconds.
            let driving = lock(&self.driving).clone();
            let fenced = (1..=self.cfg.nodes)
                .filter_map(|id| self.engine(id))
                .any(|e| driving.iter().any(|u| e.cutover_pending(*u)));
            let pause = if fenced {
                rng.duration(Duration::from_millis(1), Duration::from_millis(3))
            } else {
                rng.duration(Duration::from_millis(20), Duration::from_millis(120))
            };
            tokio::time::sleep(pause).await;
            let id = if rng.chance(0.7) {
                self.leader(UnitId(TENANT)).map(|(id, _)| id)
            } else {
                Some(1 + rng.below(self.cfg.nodes))
            };
            let Some(id) = id else { continue };
            let Some(e) = self.engine(id) else { continue };
            self.read_once(id, &e, &rng);
        }
    }

    /// One read view on node `id`: both scans and a point read. Nothing in
    /// here waits on the simulation, so no apply runs in between.
    #[allow(clippy::too_many_lines)]
    fn read_once(&self, id: NodeId, e: &Engine, rng: &SimRng) {
        let units: Vec<UnitId> = std::iter::once(UnitId(TENANT))
            .chain(
                e.object_map(TENANT, self.lay.object())
                    .map(|m| m.shards())
                    .unwrap_or_default()
                    .into_iter()
                    .filter(|s| *s != 0)
                    .map(unit_of),
            )
            .collect();
        let leads_all = || units.iter().all(|u| e.leader_epoch(*u) > 0);
        let full_before = leads_all();
        let at_cutover = units.iter().any(|u| e.cutover_pending(*u));
        let pid = rng.below(self.cfg.rows);
        // A Redis collection's own range (one value's elements), which the
        // engine reads from the one shard its uid's slot routes to.
        // A graph node's own range likewise (its slot's shard).
        let coll = if self.lay.redis {
            Some(
                self.lay
                    .collection_range(rng.below(self.cfg.uniques.max(1))),
            )
        } else if self.lay.graph {
            Some(self.lay.node_range(pid))
        } else {
            None
        };
        let res = (|| {
            let mut t = e.begin(TxnOptions::default())?;
            let rows = t.scan(
                &self.lay.row_range(self.lay.base()),
                Dir::Forward,
                usize::try_from(self.cfg.rows).unwrap_or(usize::MAX) * 2 + 8,
                ReadMode::Snapshot,
            )?;
            let uniq = t.scan(
                &self.lay.uniq_range(self.lay.base()),
                Dir::Forward,
                usize::try_from(self.cfg.uniques).unwrap_or(usize::MAX) * 2 + 8,
                ReadMode::Snapshot,
            )?;
            let point = t.get_snapshot(&self.lay.row_key(self.lay.base(), pid))?;
            let one = match &coll {
                Some(r) => Some(t.scan(r, Dir::Forward, 8, ReadMode::Snapshot)?),
                None => None,
            };
            t.rollback();
            Ok::<_, sprig_common::SprigError>((rows, uniq, point, one))
        })();
        let Ok((rows, uniq, point, one)) = res else {
            return;
        };
        // The collection's read agrees with the whole scan in the same view.
        if let (Some(r), Some(one)) = (&coll, &one) {
            let whole = if self.lay.graph { &rows } else { &uniq };
            let want: Vec<_> = whole
                .iter()
                .filter(|(k, _)| r.contains(k))
                .cloned()
                .collect();
            if *one != want {
                self.world.fail(format!(
                    "shards: n{id} read a collection's range {} as {} entries; the whole scan has {}",
                    hex(&r.start),
                    one.len(),
                    want.len()
                ));
                return;
            }
        }
        let full = full_before && leads_all();
        {
            let mut st = lock(&self.stats);
            st.reads += 1;
            st.full_reads += u64::from(full);
            st.reads_at_cutover += u64::from(at_cutover);
        }
        let row_prefix = self.lay.row_range(self.lay.base()).start;
        let uniq_prefix = self.lay.uniq_range(self.lay.base()).start;
        let tried = lock(&self.tried).clone();
        let ok_value = |rid: u64, v: &[u8]| {
            v == b"init"
                || tried
                    .get(&rid)
                    .is_some_and(|s| s.contains(String::from_utf8_lossy(v).as_ref()))
        };
        let mut seen = BTreeSet::new();
        for (k, v) in &rows {
            let rid = k
                .strip_prefix(row_prefix.as_slice())
                .and_then(|s| self.lay.row_of(s));
            let Some(rid) = rid.filter(|r| *r < self.cfg.rows) else {
                self.world.fail(format!(
                    "shards: a scan on n{id} returned a key outside the table: {}",
                    hex(k)
                ));
                return;
            };
            if !seen.insert(rid) {
                self.world.fail(format!(
                    "shards: a scan on n{id} returned row {rid} twice (map {:?})",
                    e.object_map(TENANT, self.lay.object()).map(|m| m.shards())
                ));
                return;
            }
            if !ok_value(rid, v) {
                self.world.fail(format!(
                    "shards: a scan on n{id} read row {rid} as {:?}, which no client wrote",
                    String::from_utf8_lossy(v)
                ));
                return;
            }
        }
        if full && seen.len() as u64 != self.cfg.rows {
            self.world.fail(format!(
                "shards: a scan on n{id}, leading every unit of its map {:?}, saw {} rows of {}{}",
                e.object_map(TENANT, self.lay.object()).map(|m| m.shards()),
                seen.len(),
                self.cfg.rows,
                if at_cutover {
                    " (a cutover on its way)"
                } else {
                    ""
                }
            ));
            return;
        }
        match &point {
            Some(v) if !ok_value(pid, v) => {
                self.world.fail(format!(
                    "shards: a point read on n{id} read row {pid} as {:?}, which no client wrote",
                    String::from_utf8_lossy(v)
                ));
                return;
            }
            None if full => {
                self.world.fail(format!(
                    "shards: a point read on n{id}, leading every unit of its map, found no row {pid}"
                ));
                return;
            }
            _ => {}
        }
        let tried_claims = lock(&self.tried_claims).clone();
        let mut seen = BTreeSet::new();
        for (k, v) in &uniq {
            let u = k
                .strip_prefix(uniq_prefix.as_slice())
                .and_then(|s| self.lay.uniq_of(s));
            let Some(u) = u else {
                self.world.fail(format!(
                    "shards: a scan of the unique index on n{id} returned {}",
                    hex(k)
                ));
                return;
            };
            if !seen.insert(u) {
                self.world.fail(format!(
                    "shards: a scan of the unique index on n{id} returned value {u} twice"
                ));
                return;
            }
            let owner = String::from_utf8_lossy(v);
            if !tried_claims
                .get(&u)
                .is_some_and(|s| s.contains(owner.as_ref()))
            {
                self.world.fail(format!(
                    "shards: a scan of the unique index on n{id} read value {u} as {owner:?}, which no claim wrote"
                ));
                return;
            }
        }
    }

    /// One read view on every running node (see [`Self::read_once`]).
    fn read_everywhere(&self, rng: &SimRng) {
        for id in 1..=self.cfg.nodes {
            if let Some(e) = self.engine(id) {
                self.read_once(id, &e, rng);
            }
        }
    }

    /// Moves leaderships around while the jobs run, half the time one of
    /// the running job's sources.
    async fn transfers(&self, deadline: tokio::time::Instant) {
        let rng = self.world.rng().fork();
        while tokio::time::Instant::now() < deadline {
            tokio::time::sleep(rng.duration(Duration::from_millis(300), Duration::from_secs(3)))
                .await;
            let mut units = lock(&self.driving).clone();
            if units.is_empty() || rng.chance(0.5) {
                units = Self::all_units();
            }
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
                self.world.record(format!(
                    "shards: leadership of u{:#x} n{from} -> n{to}",
                    unit.0
                ));
            }
        }
    }

    #[allow(clippy::too_many_lines)]
    async fn client(&self, cid: u64, deadline: tokio::time::Instant) {
        let rng = self.world.rng().fork();
        let mut map = Map::start(self.lay);
        let mut n = 0u64;
        while tokio::time::Instant::now() < deadline {
            tokio::time::sleep(rng.duration(Duration::from_millis(5), Duration::from_millis(40)))
                .await;
            if self.cfg.uniques > 0 && rng.chance(self.cfg.claims) {
                n += 1;
                self.claim(cid, n, &rng).await;
                continue;
            }
            let id = rng.below(self.cfg.rows);
            // By logical key (the engine places it), or by this client's map.
            let logical = rng.chance(self.cfg.logical);
            let (shard, unit, e) = if logical {
                match self.logical_leader(self.lay.row_hash(id)) {
                    Some(x) => x,
                    None => continue,
                }
            } else {
                let shard = map.route_hash(self.lay.row_hash(id));
                let unit = unit_of(shard);
                let Some((_, e)) = self.leader(unit) else {
                    if shard >= shards::FIRST_UNIT_SHARD {
                        self.kick(unit);
                    }
                    continue;
                };
                (shard, unit, e)
            };
            n += 1;
            let value = format!("c{cid}n{n}");
            if logical {
                lock(&self.stats).logical_writes += 1;
            }
            lock(&self.tried)
                .entry(id)
                .or_default()
                .insert(value.clone());
            let key_shard = if logical { self.lay.base() } else { shard };
            // Sometimes a second row in the same transaction, in a shard this
            // node also leads: a commit across units once the table is split
            // (prepare records on the sources while they cut over).
            let mut second: Option<(u64, u32)> = None;
            if !logical && self.cfg.two_rows > 0.0 && rng.chance(self.cfg.two_rows) {
                for _ in 0..8 {
                    let id2 = rng.below(self.cfg.rows);
                    let s2 = map.route_hash(self.lay.row_hash(id2));
                    if id2 != id && e.leader_epoch(unit_of(s2)) > 0 {
                        second = Some((id2, s2));
                        break;
                    }
                }
            }
            if second.is_none() && self.cfg.xa > 0.0 && rng.chance(self.cfg.xa) {
                let key = self.lay.row_key(key_shard, id);
                self.xa_write(cid, n, id, key, unit, &e, &value, &rng, deadline)
                    .await;
                continue;
            }
            let started = self.world.elapsed();
            let mut cts = 0u64;
            let res = async {
                let mut t = e.begin(self.row_opts())?;
                t.put(self.lay.row_key(key_shard, id), value.as_bytes().to_vec())?;
                if let Some((id2, s2)) = second {
                    t.put(self.lay.row_key(s2, id2), value.as_bytes().to_vec())?;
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
                    "{:.3}-{:.3} {value} shard {shard}{} cts {cts} {}",
                    started.as_secs_f64(),
                    self.world.elapsed().as_secs_f64(),
                    if logical { " (logical)" } else { "" },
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

    /// Options of a row write. With XA branches in the run, a row's lock
    /// is held across awaits (from `XA PREPARE` to `XA COMMIT`): a write
    /// that met it would block the world's only thread for the whole lock
    /// wait, so row writes don't wait for locks then (1205 at once).
    fn row_opts(&self) -> TxnOptions {
        let mut o = TxnOptions::default();
        if self.cfg.xa > 0.0 {
            o.lock_wait_timeout = Some(Duration::ZERO);
        }
        o
    }

    /// A row write as an XA branch (SE2195): prepared on `e` (the leader of
    /// the row's unit `unit` when the client looked), paused, then
    /// committed by its XID on whichever node leads `unit` then, retried
    /// until it commits. A branch prepared and never committed (up to 30 s
    /// past the workload) fails the run: before SE2195 a cutover moved the
    /// branch's row and its XA COMMIT was refused (39110) on every try.
    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    async fn xa_write(
        &self,
        cid: u64,
        n: u64,
        id: u64,
        key: Vec<u8>,
        unit: UnitId,
        e: &Engine,
        value: &str,
        rng: &SimRng,
        deadline: tokio::time::Instant,
    ) {
        let xid = format!("xa-c{cid}-n{n}").into_bytes();
        let started = self.world.elapsed();
        let prepared_on = self.leader(unit).map_or(0, |(id, _)| id);
        let note = |what: String| {
            lock(&self.rows).entry(id).or_default().hist.push(format!(
                "{:.3}-{:.3} {value} xa {what}",
                started.as_secs_f64(),
                self.world.elapsed().as_secs_f64(),
            ));
        };
        // The branch is listed where its record is: the unit of its first
        // write (the engine places a logical key), led anywhere.
        let home = UnitId(sprig_engine::txn::CommitPath::unit_of(e, &key));
        let prepared = async {
            let mut t = e.begin(self.row_opts())?;
            t.put(key, value.as_bytes().to_vec())?;
            t.xa_prepare(&xid)
        };
        let ticket = match prepared.await {
            Ok(t) => t,
            Err(err) => {
                // Refused before it was queued: nothing of it applies.
                lock(&self.stats).failed += 1;
                note(format!("prepare refused: {:?} {}", err.code(), err.message));
                return;
            }
        };
        // The prepare may be durable even when its wait fails: then XA
        // COMMIT decides (an unknown XID means it never prepared).
        let acked = ticket.wait_async().await.is_ok();
        self.world.record(format!(
            "shards: XA {} prepared on n{prepared_on} (row {id}, u{:#x}, record in u{:#x}, acked {acked})",
            String::from_utf8_lossy(&xid),
            unit.0,
            home.0
        ));
        if acked {
            lock(&self.stats).xa_prepared += 1;
        }
        tokio::time::sleep(rng.duration(Duration::from_millis(1), Duration::from_millis(250)))
            .await;
        let limit = deadline + Duration::from_secs(30);
        let mut last = String::new();
        let mut unknown_tries = 0u32;
        let mut target = home;
        loop {
            if tokio::time::Instant::now() > limit {
                if acked {
                    self.world.fail(format!(
                        "shards: XA branch {} (row {id}, {value}) prepared at {:.3} s was never committed: {last}",
                        String::from_utf8_lossy(&xid),
                        started.as_secs_f64()
                    ));
                }
                note(format!("not committed: {last}"));
                // Its outcome is open: it may still commit.
                let mut rows = lock(&self.rows);
                let r = rows.entry(id).or_default();
                r.writes
                    .push((value.to_owned(), started.as_secs_f64(), f64::MAX, false));
                r.maybe.push(value.to_owned());
                return;
            }
            let Some((at, leader)) = self.leader(target) else {
                self.kick(target);
                tokio::time::sleep(Duration::from_millis(20)).await;
                continue;
            };
            let path: Arc<dyn sprig_engine::txn::CommitPath> = Arc::new(leader);
            let done = match sprig_engine::txn::Txn::xa_commit(&path, &xid) {
                Ok(c) => c.wait_async().await,
                Err(err) => Err(err),
            };
            match done {
                Ok(()) => {
                    let mut st = lock(&self.stats);
                    st.xa_committed += 1;
                    st.acked += 1;
                    if at != prepared_on {
                        st.xa_moved += 1;
                    }
                    drop(st);
                    note(format!("committed on n{at}"));
                    let mut rows = lock(&self.rows);
                    let r = rows.entry(id).or_default();
                    r.writes.push((
                        value.to_owned(),
                        started.as_secs_f64(),
                        self.world.elapsed().as_secs_f64(),
                        true,
                    ));
                    r.acked = Some(value.to_owned());
                    r.maybe.clear();
                    return;
                }
                Err(err) => {
                    // A node that doesn't lead the record's unit names it
                    // (SE2198): go to that unit's leader, as a client
                    // follows the hint.
                    if let Some(rest) = err.message.split("is in unit ").nth(1)
                        && let Ok(u) = rest
                            .chars()
                            .take_while(char::is_ascii_digit)
                            .collect::<String>()
                            .parse::<u64>()
                    {
                        target = UnitId(u);
                    }
                    let now = format!("n{at}: {:?} {}", err.code(), err.message);
                    if now != last {
                        self.world.record(format!(
                            "shards: XA COMMIT of {} refused: {now}",
                            String::from_utf8_lossy(&xid)
                        ));
                    }
                    last = now;
                    // 1397: no such XID here (yet: a new leader lists the
                    // branch once it took the unit; or a commit whose
                    // answer was lost; or a prepare that never got in).
                    if sprig_engine::txn::errors::errno(&err)
                        == Some(sprig_engine::txn::xa::ER_XAER_NOTA)
                    {
                        unknown_tries += 1;
                        if unknown_tries > 200 {
                            note(format!("XID gone: {last}"));
                            let mut rows = lock(&self.rows);
                            let r = rows.entry(id).or_default();
                            r.writes.push((
                                value.to_owned(),
                                started.as_secs_f64(),
                                f64::MAX,
                                false,
                            ));
                            r.maybe.push(value.to_owned());
                            return;
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
        }
    }

    /// Carries out the jobs in order on the sources' leaders.
    async fn driver(&self, deadline: tokio::time::Instant) {
        let rng = self.world.rng().fork();
        tokio::time::sleep(rng.duration(Duration::from_millis(200), Duration::from_secs(2))).await;
        for spec in jobs(self.lay) {
            *lock(&self.driving) = spec.source_units();
            let done = self.run_job(&spec, &rng, deadline).await;
            lock(&self.driving).clear();
            if !done {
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
            // As the gateway's job runner (SE2195): a merge cuts no source
            // over while a prepared XA branch holds rows of any of them, so
            // it is never left half cut over while it waits.
            if spec.sources.len() > 1
                && spec.sources.iter().all(|s| {
                    let u = unit_of(*s);
                    self.leader(u).is_some_and(|(_, e)| {
                        !e.split_state(u)
                            .is_some_and(|st| st.phase == Phase::Retired)
                    })
                })
                && let Some(xid) = spec.sources.iter().find_map(|s| {
                    let u = unit_of(*s);
                    self.leader(u)
                        .and_then(|(_, e)| e.xa_holds_cutover(u, spec.job))
                })
            {
                lock(&self.stats).xa_waits += 1;
                self.world.record(format!(
                    "shards: merge {} waits for XA branch {}",
                    spec.job,
                    String::from_utf8_lossy(&xid)
                ));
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
                        // Read on every node with the fence closed, then
                        // again once the leader applied the cutover (the
                        // followers may not have yet).
                        self.read_everywhere(rng);
                        if t.wait_applied_async().await.is_err() {
                            // Lost to a leadership change: let writes in
                            // again; the next pass tries anew.
                            e.lift_cutover_fence(unit);
                        }
                        self.read_everywhere(rng);
                    }
                    Err(err) => {
                        if err.message.contains("prepared XA") {
                            lock(&self.stats).xa_waits += 1;
                        }
                        self.world.record(format!(
                            "shards: cutover of job {} refused: {err}",
                            spec.job
                        ));
                    }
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

    /// Heals everything, lets the replicas converge, and checks the
    /// invariants.
    ///
    /// # Errors
    /// An invariant broke.
    #[allow(clippy::too_many_lines)]
    pub async fn check(self: &Arc<Self>) -> Result<ShardRunStats, super::SimError> {
        self.world.heal_all().await;
        let all_units = Self::all_units();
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
        let mut map = Map::start(self.lay);
        let mut cut: Vec<(SplitSpec, u32, u64)> = Vec::new();
        for spec in jobs(self.lay) {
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
        // (7) no unique value acknowledged to two claims at once.
        for (u, ops) in lock(&self.claims).iter() {
            if let Some((a, b)) = double_claim(ops) {
                return Err(format!(
                    "shards: unique value {u} acknowledged to {:?} (cts {}) and then to {:?} (cts {}) with no release between",
                    a.owner, a.cts, b.owner, b.cts
                )
                .into());
            }
        }
        for &id in &ids {
            let Some(e) = self.engine(id) else { continue };
            // (4) every serving shard's unit is whole here.
            for s in map.shards() {
                if s >= shards::FIRST_UNIT_SHARD && !e.unit_whole(unit_of(s)) {
                    return Err(format!("shards: shard {s}'s unit isn't whole on n{id}").into());
                }
            }
            // (1) each row once, in its routed shard, with an acceptable value.
            let serving = map.shards();
            let mut held: BTreeMap<u32, BTreeMap<Vec<u8>, Vec<u8>>> = BTreeMap::new();
            for s in &serving {
                let r = if *s < shards::FIRST_UNIT_SHARD {
                    keys::object_range(TENANT, *s, self.lay.object())
                } else {
                    keys::shard_range(TENANT, *s)
                };
                held.insert(*s, values_at(&e, &r, u64::MAX));
            }
            let rows = lock(&self.rows).clone();
            for (rid, log) in &rows {
                let row_tail = self.lay.row_tail(*rid);
                let want = map.route_hash(self.lay.row_hash(*rid));
                for (s, vals) in &held {
                    let got = vals
                        .get(&row_tail)
                        .map(|v| String::from_utf8_lossy(v).into_owned());
                    if *s == want {
                        let ok = got.as_deref().is_some_and(|v| log.may_end_as(v));
                        if !ok {
                            let mut recent: Vec<&String> = log
                                .hist
                                .iter()
                                .rev()
                                .filter(|h| h.ends_with(" ok") || h.contains("Unknown"))
                                .take(4)
                                .collect();
                            if let Some(g) = &got {
                                recent.extend(
                                    log.hist.iter().filter(|h| h.contains(&format!(" {g} "))),
                                );
                            }
                            let mut versions = Vec::new();
                            for sh in [self.lay.base(), 2, 3, 4, 5, 6] {
                                let k = self.lay.row_key(sh, *rid);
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
                                "shards: row {rid} on n{id} in shard {s} is {got:?}; last acknowledged {:?}, unknown after it {:?}; latest writes {recent:?}; versions {versions:?}; jobs {:?}",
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
            // (8) each unique value's entry in the shard its own key's hash
            // routes to, and only there, holding its acknowledged claim.
            let claims = lock(&self.claims).clone();
            let mut found: BTreeMap<u64, (u32, String)> = BTreeMap::new();
            for s in &serving {
                for (k, v) in values_at(&e, &self.lay.uniq_range(*s), u64::MAX) {
                    let u = self.lay.uniq_of_tail(&k);
                    let Some(u) = u else {
                        return Err(format!(
                            "shards: n{id} holds a unique entry {} in shard {s}",
                            hex(&k)
                        )
                        .into());
                    };
                    let want = map.route_hash(self.lay.uniq_hash(u));
                    if *s != want {
                        return Err(format!(
                            "shards: unique value {u} on n{id} is in shard {s}; its key routes to {want}"
                        )
                        .into());
                    }
                    let owner = String::from_utf8_lossy(&v).into_owned();
                    if let Some((s0, _)) = found.insert(u, (*s, owner)) {
                        return Err(format!(
                            "shards: unique value {u} on n{id} is in shards {s0} and {s}"
                        )
                        .into());
                    }
                }
            }
            let values: BTreeSet<u64> = found.keys().chain(claims.keys()).copied().collect();
            for u in values {
                let ops = claims.get(&u).cloned().unwrap_or_default();
                let got = found.get(&u).map(|(_, o)| o.clone());
                if !claim_ends(&ops).contains(&got) {
                    return Err(format!(
                        "shards: unique value {u} on n{id} ends as {got:?}; its claims and releases {ops:?}"
                    )
                    .into());
                }
            }
            // A graph's names stay in shard 0 (the tenant's unit), in no
            // serving shard.
            if self.lay.graph {
                let name = self.lay.graph_name_key();
                let home = values_at(
                    &e,
                    &keys::object_range(TENANT, 0, self.lay.object()),
                    u64::MAX,
                );
                if home.get(&name[12..]).map(Vec::as_slice) != Some(b"stays".as_slice()) {
                    return Err(format!("shards: the graph's name on n{id} holds {home:?}").into());
                }
                for (s, vals) in &held {
                    if *s >= shards::FIRST_UNIT_SHARD && vals.contains_key(&name[12..]) {
                        return Err(
                            format!("shards: the graph's name on n{id} is in shard {s}").into()
                        );
                    }
                }
            }
            // The object that never moved is still in shard 0, and only there.
            let stay = values_at(&e, &keys::object_range(TENANT, 0, STAY), u64::MAX);
            let stay_tail = stay_key(1)[12..].to_vec();
            if stay.get(&stay_tail).map(Vec::as_slice) != Some(b"stays".as_slice()) {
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
                let span = if *src < shards::FIRST_UNIT_SHARD {
                    keys::object_range(TENANT, *src, self.lay.object())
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
                        let h = self.lay.tail_hash(k);
                        if spec.route(h) != t.shard {
                            continue;
                        }
                        if after.get(k) != Some(v) {
                            let tr = keys::shard_range(TENANT, t.shard);
                            let hist: Vec<String> = lock(&self.rows)
                                .iter()
                                .find(|(rid, _)| self.lay.row_tail(**rid) == *k)
                                .map(|(_, log)| log.hist.iter().rev().take(12).cloned().collect())
                                .unwrap_or_default();
                            return Err(format!(
                                "shards: job {} on n{id}: target {} at the cutover has {:?} for a row the source had as {:?} (read at {last}, cut at {cut_ts}; versions at or below it, and how many above: source {:?}, target {:?}; the row's latest writes {hist:?})",
                                spec.job,
                                t.shard,
                                after.get(k).map(|v| String::from_utf8_lossy(v).into_owned()),
                                String::from_utf8_lossy(v),
                                versions_of(&e, &span, k, last),
                                versions_of(&e, &tr, k, last)
                            )
                            .into());
                        }
                    }
                    if spec.sources.len() == 1 {
                        for k in after.keys() {
                            if spec.route(self.lay.tail_hash(k)) == t.shard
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
            let _ = t.put(stay_key(2), b"nudge".to_vec());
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
    c.cleanup();
    world.record(format!("stats {s:?}"));
    Ok(())
}

#[cfg(test)]
mod claim_tests {
    use super::{ClaimOp, claim_ends, double_claim};

    fn op(cts: u64, owner: Option<&str>, acked: bool) -> ClaimOp {
        ClaimOp {
            cts,
            owner: owner.map(str::to_owned),
            acked,
        }
    }

    #[test]
    fn a_value_ends_as_its_last_acknowledged_operation_or_a_later_unknown_one() {
        let a = Some("a".to_owned());
        assert_eq!(claim_ends(&[]), vec![None]);
        assert_eq!(claim_ends(&[op(5, Some("a"), true)]), vec![a.clone()]);
        let ends = claim_ends(&[
            op(5, Some("a"), true),
            op(7, None, true),
            op(6, Some("b"), false),
            op(9, Some("c"), false),
            op(0, Some("d"), false),
        ]);
        assert_eq!(ends, vec![None, Some("c".to_owned()), Some("d".to_owned())]);
    }

    #[test]
    fn two_claims_need_a_release_between_them() {
        let two = [op(5, Some("a"), true), op(8, Some("b"), true)];
        assert!(double_claim(&two).is_some());
        let mut released = two.to_vec();
        released.push(op(6, None, false));
        assert!(double_claim(&released).is_none());
        let mut late = two.to_vec();
        late.push(op(9, None, true));
        assert!(double_claim(&late).is_some());
        let mut unplaced = two.to_vec();
        unplaced.push(op(0, None, false));
        assert!(double_claim(&unplaced).is_none());
    }
}
