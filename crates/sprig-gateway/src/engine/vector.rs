//! Vector indexes of engine tables: an HNSW graph per (unit, table,
//! column) kept as an apply-time index ([`super::applyidx`]), and the
//! nearest-neighbour searches over it ([`Manager::nearest`], and
//! [`StmtVectors`] for the planner's `ORDER BY VEC_DISTANCE_*(c, q)
//! LIMIT k` path).
//!
//! ```text
//! <engine dir>/vidx/u<unit>/v<object>/c<column id>-<metric, hex>-g<generation>/
//!     def.json    what the index is of (so the node reopens it alone)
//!     graph.bin   sprig_vector::hnsw, its trailer the log index it covers
//! ```
//!
//! - **What is indexed.** A column holding little-endian `f32` values as a
//!   binary string of `4n` bytes (what `VECTOR(n)` stores, and what
//!   embedded columns and retrieval chunk tables hold today). A row whose
//!   value is `NULL`, of another length, not finite, or a zero vector
//!   under cosine stays out of the graph. The first vector fixes `n`.
//! - **Readable at once, saved now and then.** Changes reach the graph in
//!   the worker as they come (in batches); a commit makes them readable.
//!   The file is written at most every [`SAVE_EVERY`] (and after a build),
//!   so the index's log floor stays at the file's position
//!   ([`IndexStore::durable`]); a restart loads the file and replays the
//!   log from there.
//! - **Removals** mark the key's node dead in the graph (walks still pass
//!   through it). Past a fifth of the nodes dead, a thread builds the
//!   graph again from the live ones while the worker goes on; the changes
//!   made meanwhile are replayed onto it before it replaces the old one.
//! - **Large indexes live on disk** ([`ondisk`]): past a size, a graph
//!   moves to a file of node blocks read through a page cache, with only
//!   its compressed vectors in memory and an in-memory layer of the changes
//!   since, merged into a new generation in the background.
//! - **Memory** is charged to the engine's apply-time index budget
//!   (`Budgets::index`); an index that would pass it fails, and searches
//!   of its table are exact.
//! - **Searches** read the candidates' rows at the unit's latest commit
//!   and rank them by the exact distance of their stored vectors, so a
//!   stale graph can cost recall but never gives a wrong distance; the
//!   list grows ×4 while too few candidates pass the caller's filter.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, RwLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use sprig_common::{Result, SprigCode, SprigError};
use sprig_engine::UnitId;
use sprig_engine::txn::TxnOptions;
use sprig_vector::Metric;
use sprig_vector::hnsw::{Graph, Params};
use sprig_vector::store::Store;

#[cfg(test)]
use super::applyidx;
use super::applyidx::{Dispatcher, Handle, IndexStore, Phase};
use super::keys::{self, Space};
use super::layout::{Layout, LayoutRecord};
use super::row::{Datum, hidden_of};
use super::store::Tx;
use super::table::TableDef;

/// The directory of the node's vector indexes, in the engine's.
pub(crate) const ROOT: &str = "vidx";
/// How often a changed graph is written to its file.
pub(crate) const SAVE_EVERY: Duration = Duration::from_secs(60);
/// Changes held before they go into the graph.
const APPLY_PENDING: usize = 256;
/// Nodes before a graph with dead ones is worth building again.
const COMPACT_MIN: usize = 1_000;
/// The largest candidate list a search grows to (MongoDB's `limit` cap).
pub(crate) const MAX_CANDIDATES: usize = 10_000;
/// How long a reader waits for the index to cover the latest commit.
const FRESH_WAIT: Duration = Duration::from_secs(2);
/// A save or a compaction refused room for its copy waits this long
/// before it asks again.
const COPY_RETRY: Duration = Duration::from_secs(10);
/// One graph is shed for memory at a time on the node: the next waits this
/// long, so the first one's memory counts before more go.
const SHED_GAP: Duration = Duration::from_secs(5);
/// A failed generation write (a move to the disk form, a merge, a
/// rebuild) is tried again after this long, doubling with each failure in
/// a row ...
const MERGE_RETRY: Duration = Duration::from_secs(60);
/// ... up to this (ED-117).
const MERGE_RETRY_MAX: Duration = Duration::from_secs(3_600);
/// A disk form's changes since its file (layer vectors and dead marks)
/// may reach the file's nodes, and at least this many merge minimums,
/// while no merge can start; past that the index fails and is built again from
/// its rows, so the layer can't grow without bound while merges fail.
const DELTA_CAP_MERGES: usize = 4;
/// Plain read errors (not a checksum's) in a row before an index counts
/// as damaged; a damaged block counts at once (ED-118).
const READ_ERRORS_DAMAGED: u32 = 3;

/// How long a generation write waits after `failures` failures in a row.
fn merge_backoff(failures: u32) -> Duration {
    let (first, max) = if cfg!(test) {
        (Duration::from_millis(300), Duration::from_secs(3))
    } else {
        (MERGE_RETRY, MERGE_RETRY_MAX)
    };
    first
        .saturating_mul(1 << failures.saturating_sub(1).min(16))
        .min(max)
}
/// A replica keeps the node's own (undeclared) graph of a unit it stopped
/// leading this long before it drops it.
const UNLED_KEEP: Duration = Duration::from_secs(300);

/// A disk form's I/O error as SprigDB's (the index fails; searches go exact).
#[allow(clippy::needless_pass_by_value)] // a `map_err` callback
fn io_error(e: std::io::Error) -> SprigError {
    SprigError::internal(format!("vector index file: {e}"))
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

fn hex(s: &str) -> String {
    use std::fmt::Write as _;
    let mut o = String::with_capacity(s.len() * 2);
    for b in s.as_bytes() {
        let _ = write!(o, "{b:02x}");
    }
    o
}

fn hex_bytes(b: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut o = String::with_capacity(b.len() * 2);
    for x in b {
        let _ = write!(o, "{x:02x}");
    }
    o
}

fn unhex(s: &str) -> Option<Vec<u8>> {
    (0..s.len())
        .step_by(2)
        .map(|i| s.get(i..i + 2).and_then(|h| u8::from_str_radix(h, 16).ok()))
        .collect()
}

/// The distance an index ranks by, as its definition names it.
fn metric_of(name: &str) -> Metric {
    if name.eq_ignore_ascii_case("euclidean") {
        Metric::Euclidean
    } else {
        Metric::Cosine
    }
}

/// What one index is of: written beside its files.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct VecDef {
    pub tenant: u64,
    pub object: u32,
    /// The row generation the index follows.
    pub row_gen: u16,
    /// The column, by permanent column id.
    pub column: u32,
    /// The column's name when the index was made (for messages).
    pub column_name: String,
    /// The index's name (`VECTOR INDEX` name; the column's for an index
    /// the node made for its own searches).
    pub name: String,
    /// `cosine` or `euclidean`.
    pub metric: String,
    /// Links per node and level.
    pub m: usize,
    pub ef_construction: usize,
    /// Declared by the table's definition (`false`: made for the node's
    /// own searches, kept while its column exists).
    pub declared: bool,
    /// Raised at every rebuild.
    pub generation: u64,
    /// The table's layout record as a table whose columns never changed
    /// has it (hex): how rows are read when the table has no record.
    #[serde(default)]
    pub first: String,
    /// A MongoDB collection's index: the vector at a document path
    /// (`None`: a table column).
    #[serde(default)]
    pub doc: Option<docs::DocSource>,
}

impl VecDef {
    /// The same index (all but the generation).
    fn same(&self, o: &Self) -> bool {
        let strip = |d: &Self| Self {
            generation: 0,
            first: String::new(),
            column_name: String::new(),
            ..d.clone()
        };
        strip(self) == strip(o)
    }

    fn metric(&self) -> Metric {
        metric_of(&self.metric)
    }

    fn unit(&self) -> UnitId {
        sprig_engine::Engine::unit_of_tenant(self.tenant)
    }

    fn dir(&self, root: &Path) -> PathBuf {
        root.join(format!("u{}", self.unit().0))
            .join(format!("v{}", self.object))
            .join(format!(
                "c{}-{}-g{}",
                self.column,
                hex(&self.metric),
                self.generation
            ))
    }

    fn floor_name(&self) -> String {
        format!(
            "ai/vec/{}/{}/{}/{}/{}",
            self.tenant, self.object, self.column, self.metric, self.generation
        )
    }

    fn prefix(&self) -> Vec<u8> {
        keys::rows_prefix(self.tenant, self.object, self.row_gen)
    }
}

/// An index the definition (or the node) wants on a column.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Want {
    /// The column's position in the definition.
    pub col: usize,
    pub name: String,
    pub metric: Metric,
    pub m: Option<usize>,
    pub declared: bool,
}

/// The vector indexes `def` declares. Empty until the definition carries
/// `VECTOR INDEX` keys (the SQL surface adds them).
fn declared(def: &TableDef) -> Vec<Want> {
    def.vectors
        .iter()
        .map(|k| Want {
            col: k.col,
            name: k.name.clone(),
            metric: match k.distance {
                super::table::VecDistance::Euclidean => Metric::Euclidean,
                super::table::VecDistance::Cosine => Metric::Cosine,
            },
            m: Some(usize::from(k.m)),
            declared: true,
        })
        .collect()
}

/// Whether a declared key on column `col` under `metric` is `IGNORED`
/// (kept up to date, never read by a plan).
fn ignored(def: &TableDef, col: usize, metric: Metric) -> bool {
    declared(def)
        .iter()
        .zip(&def.vectors)
        .any(|(w, k)| w.col == col && w.metric == metric && k.ignored)
}

fn want_def(tenant: u64, object: u32, def: &TableDef, layout: &Layout, w: &Want) -> Option<VecDef> {
    let cols = layout.current.columns();
    let id = cols.get(w.col)?.id;
    Some(VecDef {
        tenant,
        object,
        row_gen: layout.row_gen,
        column: id,
        column_name: def.columns.get(w.col)?.name.clone(),
        name: w.name.clone(),
        metric: match w.metric {
            Metric::Cosine => "cosine".into(),
            Metric::Euclidean => "euclidean".into(),
        },
        // The declared M (MariaDB's default is 6, tuned for its own graph)
        // is a floor: this graph keeps at least 16 links a level.
        m: w.m.unwrap_or(0).max(sprig_vector::hnsw::DEFAULT_M),
        ef_construction: sprig_vector::hnsw::DEFAULT_EF_CONSTRUCTION,
        declared: w.declared,
        generation: 0,
        first: hex_bytes(&LayoutRecord::first(def).encode()),
        doc: None,
    })
}

/// How rows of one layout are read for an index.
struct Extract {
    layout: Layout,
    /// The column's position in the layout's current list (`None`: the
    /// column went; every row is left out).
    col: Option<usize>,
}

fn extract_of(def: &VecDef, layout: Layout) -> Extract {
    let col = layout
        .current
        .columns()
        .iter()
        .position(|c| c.id == def.column);
    Extract { layout, col }
}

fn kind_layout(eng: &sprig_engine::Engine, def: &VecDef) -> Result<Option<Layout>> {
    let mut tx = Tx::begin(eng, TxnOptions::default())?;
    let raw = tx.get(&keys::layout_key(def.tenant, def.object))?;
    drop(tx);
    match raw {
        None => Ok(None),
        Some(raw) => LayoutRecord::decode(&raw)
            .ok_or_else(|| SprigError::internal("engine: a table's layout record doesn't decode"))?
            .layout(0)
            .map(Some),
    }
}

/// The `f32` values of a stored vector (`None`: not one).
pub(crate) fn floats_of(d: &Datum) -> Option<Vec<f32>> {
    let (Datum::Bytes(b) | Datum::Str(b)) = d else {
        return None;
    };
    if b.is_empty() || b.len() % 4 != 0 {
        return None;
    }
    let v: Vec<f32> = b
        .chunks_exact(4)
        .map(|c| f32::from_le_bytes([c[0], c[1], c[2], c[3]]))
        .collect();
    v.iter().all(|x| x.is_finite()).then_some(v)
}

/// A change waiting to go into the graph.
type Change = (Vec<u8>, Option<Vec<f32>>);

/// The memory one kept change holds: its key, its vector and the
/// vectors' own headers.
fn change_bytes(c: &Change) -> u64 {
    (c.0.len() + c.1.as_ref().map_or(0, |v| v.len() * 4) + 56) as u64
}

/// A graph search's keys with the graph's distances, nearest first.
type Found = Vec<(Arc<[u8]>, f32)>;

/// A rebuild without the dead nodes, running beside the worker.
struct Compaction {
    job: std::thread::JoinHandle<std::io::Result<Store>>,
    /// The changes made since its copy was taken, in order.
    delta: Vec<Change>,
    /// The memory `delta` holds, charged with the graph (SE2377).
    bytes: u64,
    /// Set when the index is cleared, dropped or failed: the job's file is
    /// then never put in place.
    cancel: Arc<std::sync::atomic::AtomicBool>,
    /// The disk generation the job writes (0: an in-memory rebuild).
    seq: u64,
}

impl Compaction {
    fn cancel(&self) {
        self.cancel.store(true, std::sync::atomic::Ordering::SeqCst);
    }
}

#[derive(Default)]
struct KindState {
    /// The graph changed since the file was written.
    dirty: bool,
    /// The log index the file covers.
    saved: u64,
    saved_at: Option<Instant>,
    /// How long the last save took: a large graph is saved less often
    /// (at most a twentieth of the time goes to saving).
    save_took: Duration,
    compaction: Option<Compaction>,
    /// Bytes held from the index budget.
    permit: Option<sprig_engine::budget::Permit>,
    /// Bytes past the engine's index budget, taken from the node's free
    /// memory.
    unbudgeted: u64,
    /// A graph loaded from its file while its rows are read again: the
    /// keys the read found (every other key went meanwhile).
    reconcile: Option<std::collections::HashSet<Vec<u8>>>,
    /// A save under way on a thread of its own: it writes a copy of the
    /// graph as covering this log index.
    saving: Option<(std::thread::JoinHandle<std::io::Result<()>>, u64, Instant)>,
    /// When the node last refused room for a save's or rebuild's copy.
    copy_refused_at: Option<Instant>,
    /// Generation writes that failed in a row, the last one's error, and
    /// when the next may start ([`merge_backoff`]).
    merge_failures: u32,
    merge_error: Option<String>,
    merge_retry_at: Option<Instant>,
}

/// Tests: the node is short of memory.
#[cfg(test)]
pub(crate) static PRESSED: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);
/// Tests: the node has room, whatever the machine running the tests says.
#[cfg(test)]
pub(crate) static ROOMY: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// The error of a graph shed under memory pressure (paged out).
fn paged_out(what: &str) -> SprigError {
    let mut e = SprigError::new(
        SprigCode::MemoryLimit,
        format!(
            "paged out under memory pressure ({what}); searches are exact until memory frees up"
        ),
    );
    e.retryable = false;
    e
}

/// Whether a failed index was paged out (shed for memory), not broken.
pub(crate) fn is_paged_out(message: &str) -> bool {
    message.contains("paged out under memory pressure")
}

/// The kind of apply-time index of one vector index.
pub(crate) struct VecKind {
    eng: sprig_engine::Engine,
    def: VecDef,
    file: PathBuf,
    ex: Mutex<Extract>,
    /// `None` until the first vector (it fixes the dimensions).
    graph: RwLock<Option<Store>>,
    pending: Mutex<Vec<Change>>,
    state: Mutex<KindState>,
    threads: usize,
    /// Held while a generation's file is put in place or the disk form's
    /// files are cleared, so the two never interleave.
    files: Arc<Mutex<()>>,
    /// Searches in a row that couldn't read the file.
    read_errors: std::sync::atomic::AtomicU32,
    /// Why the file counts as damaged, once it does.
    damaged: Mutex<Option<String>>,
}

impl std::fmt::Debug for VecKind {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VecKind")
            .field("def", &self.def)
            .finish_non_exhaustive()
    }
}

/// Threads a graph's inserts use: up to 4 (`SPRIG_VECTOR_BUILD_THREADS`
/// sets it, for tests that need a build to take a while).
fn build_threads() -> usize {
    std::env::var("SPRIG_VECTOR_BUILD_THREADS")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or_else(|| std::thread::available_parallelism().map_or(2, |n| n.get().clamp(1, 4)))
        .clamp(1, 64)
}

impl VecKind {
    fn read_graph(&self) -> std::sync::RwLockReadGuard<'_, Option<Store>> {
        self.graph.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn write_graph(&self) -> std::sync::RwLockWriteGuard<'_, Option<Store>> {
        self.graph.write().unwrap_or_else(PoisonError::into_inner)
    }

    fn decode(&self, row: &Bytes) -> Result<Vec<Datum>> {
        let first = lock(&self.ex).layout.decode(row);
        match first {
            Ok(v) => Ok(v),
            Err(e) => {
                // A row of a column list this index hasn't seen.
                let Some(l) = kind_layout(&self.eng, &self.def)? else {
                    return Err(e);
                };
                let ex = extract_of(&self.def, l);
                let v = ex.layout.decode(row)?;
                *lock(&self.ex) = ex;
                Ok(v)
            }
        }
    }

    /// The vector of a stored row.
    fn vector_of(&self, row: &Bytes) -> Result<Option<Vec<f32>>> {
        if let Some(s) = &self.def.doc {
            return Ok(docs::vector_of(s, self.def.metric(), row));
        }
        let vals = self.decode(row)?;
        let col = lock(&self.ex).col;
        Ok(col.and_then(|c| vals.get(c)).and_then(floats_of))
    }

    fn queue(&self, c: Change) -> Result<()> {
        let full = {
            let mut p = lock(&self.pending);
            p.push(c);
            p.len() >= APPLY_PENDING
        };
        if full { self.apply_pending() } else { Ok(()) }
    }

    /// Puts the waiting changes into the graph (the last change of each
    /// key; removals first, then the new vectors in batches).
    fn apply_pending(&self) -> Result<()> {
        let changes = std::mem::take(&mut *lock(&self.pending));
        if changes.is_empty() {
            return Ok(());
        }
        let mut st = lock(&self.state);
        if let Some(c) = st.compaction.as_mut() {
            c.bytes += changes.iter().map(change_bytes).sum::<u64>();
            c.delta.extend(changes.iter().cloned());
        }
        let mut last: HashMap<&[u8], usize> = HashMap::with_capacity(changes.len());
        for (i, (k, _)) in changes.iter().enumerate() {
            last.insert(k.as_slice(), i);
        }
        let mut ins: Vec<(&[u8], &[f32])> = Vec::new();
        {
            let mut g = self.write_graph();
            for (i, (k, v)) in changes.iter().enumerate() {
                if last.get(k.as_slice()) != Some(&i) {
                    continue;
                }
                match v {
                    Some(v) => ins.push((k, v)),
                    None => {
                        if let Some(g) = g.as_mut() {
                            g.remove(k).map_err(io_error)?;
                        }
                    }
                }
            }
            if g.is_none()
                && let Some((_, v)) = ins.first()
            {
                *g = Some(Store::Mem(Box::new(Graph::new(Params {
                    m: self.def.m,
                    ef_construction: self.def.ef_construction,
                    ..Params::new(v.len(), self.def.metric())
                }))));
            }
        }
        // The new vectors' memory is charged before they go in, so a batch
        // the budget can't hold is never kept.
        let now = self.held_bytes(&st);
        let more: u64 = ins
            .iter()
            .map(|(k, v)| (v.len() * 4 + k.len() + 8 * self.def.m + 128) as u64)
            .sum();
        self.charge_to(&mut st, now + more)?;
        // One batch per hold of the lock, so searches wait at most for
        // one batch.
        for part in ins.chunks(256) {
            let mut g = self.write_graph();
            if let Some(g) = g.as_mut() {
                g.insert_batch(part, self.threads).map_err(io_error)?;
            }
        }
        st.dirty = true;
        self.charge(&mut st)
    }

    /// Charges the graph's size to the index budget.
    fn charge(&self, st: &mut KindState) -> Result<()> {
        let bytes = self.held_bytes(st);
        self.charge_to(st, bytes)
    }

    /// The memory the index holds: its graph, and a running build's copy of
    /// the changes made since it started (SE2377).
    fn held_bytes(&self, st: &KindState) -> u64 {
        let graph = self.read_graph().as_ref().map_or(0, Store::charged_bytes) as u64;
        graph + st.compaction.as_ref().map_or(0, |c| c.bytes)
    }

    /// Room for a transient copy of `bytes` (a save's, a rebuild's, a move
    /// to the disk form), asked of the node and held by the copy until it
    /// ends. Refused, the copy waits and is asked again after
    /// [`COPY_RETRY`].
    fn copy_room(&self, st: &mut KindState, bytes: u64, what: &str) -> Option<mem::Charge> {
        if st.copy_refused_at.is_some_and(|t| t.elapsed() < COPY_RETRY) {
            return None;
        }
        let Some(room) = mem::transient(bytes) else {
            tracing::info!(index = %self.def.name, mb = bytes >> 20, what, "vector index copy waits: no room for it");
            st.copy_refused_at = Some(Instant::now());
            return None;
        };
        st.copy_refused_at = None;
        tracing::debug!(index = %self.def.name, mb = room.bytes() >> 20, what, "vector index copy has room");
        Some(room)
    }

    /// Holds `bytes` for the graph: from the engine's index budget first,
    /// then from the node's free memory while it keeps its reserve; with
    /// neither the graph is shed (paged out: its file stays, searches go
    /// exact until memory frees up). Nothing changes when it can't.
    fn charge_to(&self, st: &mut KindState, bytes: u64) -> Result<()> {
        let pool = &self.eng.budgets().index;
        if st.permit.is_none() {
            st.permit = Some(
                pool.try_acquire(0)
                    .ok_or_else(|| SprigError::internal("vector index: no budget"))?,
            );
        }
        let Some(permit) = st.permit.as_mut() else {
            return Ok(());
        };
        let held = permit.bytes() + st.unbudgeted;
        if bytes > held {
            let more = bytes - held;
            if st.unbudgeted == 0 && permit.grow(more) {
                return Ok(());
            }
            // The disk form's memory is its least (compressed vectors and the
            // layer of changes): it is held while the node has room; its
            // cache shrinks. On a node short of memory it is shed too, as a
            // graph in memory is (below): its layer grows with every write
            // while a build runs, so writes faster than merges can't grow it
            // without bound (SE2377).
            let disk = self.read_graph().as_ref().is_some_and(Store::is_disk);
            // Under the node's memory governor the pool's grow already asked
            // for room and every cache before the index pool shrank: a graph
            // in memory is shed (SE897).
            if !disk && self.eng.budgets().governor().is_some() {
                return Err(paged_out(&format!(
                    "the graph on {} needs {} MB",
                    self.def.column_name,
                    bytes >> 20
                )));
            }
            // Past the budget: the node's load decides.
            let room = pool.limit().saturating_sub(pool.used());
            let from_pool = if st.unbudgeted == 0 {
                room.min(more)
            } else {
                0
            };
            if !disk && (!mem::node_known() || mem::node_pressed_by(more - from_pool)) {
                return Err(paged_out(&format!(
                    "the graph on {} needs {} MB",
                    self.def.column_name,
                    bytes >> 20
                )));
            }
            if disk && mem::node_known() && mem::node_pressed_by(more - from_pool) {
                return Err(paged_out(&format!(
                    "the disk form on {} and its changes need {} MB",
                    self.def.column_name,
                    bytes >> 20
                )));
            }
            if from_pool > 0 && permit.grow(from_pool) {
                st.unbudgeted += more - from_pool;
            } else {
                st.unbudgeted += more;
            }
        } else if held > bytes {
            let mut less = held - bytes;
            let off = less.min(st.unbudgeted);
            st.unbudgeted -= off;
            less -= off;
            permit.shrink(less.min(permit.bytes()));
        }
        Ok(())
    }

    /// Under pressure a graph past the engine's budget is shed at its next
    /// commit, before the node runs short.
    fn shed_if_pressed(st: &KindState) -> Result<()> {
        static LAST: Mutex<Option<Instant>> = Mutex::new(None);
        // Under the governor a graph holding index-pool memory goes too once
        // every cache is at its floor and the node is still short (the
        // governor's real state, never the tests' switch).
        let governed = st.permit.as_ref().is_some_and(|p| p.bytes() > 0)
            && super::memgov::caches_exhausted_and_pressed();
        if !governed && (st.unbudgeted == 0 || !mem::caches_exhausted_and_pressed()) {
            return Ok(());
        }
        // Only as many as it takes: one graph at a time, the pressure
        // looked at again before the next goes.
        let mut last = lock(&LAST);
        if last.is_some_and(|t| t.elapsed() < SHED_GAP) {
            return Ok(());
        }
        *last = Some(Instant::now());
        Err(paged_out(&format!(
            "{} MB past the engine's index budget",
            st.unbudgeted >> 20
        )))
    }

    /// Gives back the graph and everything it holds (the index failed).
    fn release_all(&self) {
        lock(&self.pending).clear();
        let mut st = lock(&self.state);
        if let Some(c) = st.compaction.take() {
            c.cancel();
        }
        *self.write_graph() = None;
        let _ = self.charge_to(&mut st, 0);
        st.permit = None;
        st.unbudgeted = 0;
        st.reconcile = None;
        st.dirty = false;
    }

    /// Starts a rebuild without the dead nodes when they pass a fifth, a
    /// move to the disk form past its size, or a disk form's merge into a
    /// new generation ([`ondisk`]); or puts a finished one in place.
    ///
    /// # Errors
    /// The index must be built again from its rows: its file is damaged,
    /// or its changes outgrew the file while no merge could run.
    #[allow(clippy::too_many_lines)] // the finished job, then the three kinds of start
    fn maybe_compact(&self) -> Result<()> {
        let mut st = lock(&self.state);
        if let Some(c) = st.compaction.as_ref()
            && c.job.is_finished()
        {
            let Some(c) = st.compaction.take() else {
                return Ok(());
            };
            let mut fresh = match c.job.join() {
                Ok(Ok(g)) => g,
                Ok(Err(e)) => return self.merge_failed(&mut st, &e),
                Err(_) => {
                    return self
                        .merge_failed(&mut st, &std::io::Error::other("its thread panicked"));
                }
            };
            let mut last: HashMap<&[u8], usize> = HashMap::new();
            for (i, (k, _)) in c.delta.iter().enumerate() {
                last.insert(k.as_slice(), i);
            }
            let mut ins: Vec<(&[u8], &[f32])> = Vec::new();
            let mut replay = || -> std::io::Result<()> {
                for (i, (k, v)) in c.delta.iter().enumerate() {
                    if last.get(k.as_slice()) != Some(&i) {
                        continue;
                    }
                    match v {
                        Some(v) => ins.push((k, v)),
                        None => {
                            fresh.remove(k)?;
                        }
                    }
                }
                fresh.insert_batch(&ins, self.threads).map(|_| ())
            };
            if let Err(e) = replay() {
                return self.merge_failed(&mut st, &e);
            }
            st.merge_failures = 0;
            st.merge_error = None;
            st.merge_retry_at = None;
            let disk = fresh.is_disk();
            *self.write_graph() = Some(fresh);
            st.dirty = true;
            if disk && let Some(dir) = self.file.parent() {
                // The new generation holds everything: older files go (a
                // search still reading one keeps it open until it ends).
                if let Some((seq, _)) = ondisk::latest_base(dir) {
                    ondisk::remove_old(dir, seq);
                }
                let _ = std::fs::remove_file(dir.join(ondisk::STATE));
                // Saved at the next floor check, so the log stays at the old state.
                st.saved_at = None;
            }
            if let Err(e) = self.charge(&mut st) {
                tracing::warn!(index = %self.def.name, error = %e, "vector index over budget after a rebuild");
            }
            tracing::info!(index = %self.def.name, disk, "vector index rebuilt");
            return Ok(());
        }
        if st.compaction.is_some() {
            return Ok(());
        }
        // The changes since the file are capped only while no merge can
        // start (backing off after failed ones, or no room for its copy):
        // the rows written while a generation was built are its changes
        // when it is put in place, past the cap at once under a fast load,
        // and a merge of them starts here instead (SE2348).
        if st.merge_retry_at.is_some_and(|t| Instant::now() < t) {
            return self.check_delta(&st);
        }
        let threads = self.threads;
        let cancel = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut job_seq = 0;
        let job = {
            let graph = self.read_graph();
            let Some(g) = graph.as_ref() else {
                return Ok(());
            };
            let dir = self
                .file
                .parent()
                .map(Path::to_path_buf)
                .unwrap_or_default();
            if ondisk::due(g, self.def.tenant) {
                // Past its size in memory, or a disk form whose changes
                // reached a share of its file: the next generation, written
                // on a thread of its own from a copy (its memory asked of
                // the node first).
                let Some(room) = self.copy_room(&mut st, g.charged_bytes() as u64, "disk form")
                else {
                    drop(graph);
                    return self.check_delta(&st);
                };
                let src = ondisk::source_of(g);
                let (seq, metric) = (ondisk::next_seq(&dir), self.def.metric());
                let (c, files) = (Arc::clone(&cancel), Arc::clone(&self.files));
                job_seq = seq;
                std::thread::Builder::new()
                    .name("sprig-vec-generation".into())
                    .spawn(move || {
                        let _room = room;
                        ondisk::build(&dir, seq, src, metric, threads, &c, &files)
                    })
            } else {
                let Store::Mem(m) = g else {
                    return Ok(());
                };
                if m.nodes() < COMPACT_MIN || m.dead() * 5 <= m.nodes() {
                    return Ok(());
                }
                // The live vectors' copy and the new graph: about twice the
                // graph, asked of the node first.
                let Some(room) = self.copy_room(&mut st, m.bytes() as u64 * 2, "rebuild") else {
                    return Ok(());
                };
                let items: Vec<(Arc<[u8]>, Vec<f32>)> =
                    m.live().map(|(k, v)| (Arc::clone(k), v.to_vec())).collect();
                let p = m.params();
                std::thread::Builder::new()
                    .name("sprig-vec-rebuild".into())
                    .spawn(move || {
                        let _room = room;
                        let mut g = Graph::new(p);
                        for part in items.chunks(65_536) {
                            let refs: Vec<(&[u8], &[f32])> = part
                                .iter()
                                .map(|(k, v)| (k.as_ref(), v.as_slice()))
                                .collect();
                            g.insert_batch(&refs, threads);
                        }
                        Ok(Store::Mem(Box::new(g)))
                    })
            }
        };
        match job {
            Ok(job) => {
                st.compaction = Some(Compaction {
                    job,
                    delta: Vec::new(),
                    bytes: 0,
                    cancel,
                    seq: job_seq,
                });
            }
            Err(e) => {
                tracing::warn!(index = %self.def.name, error = %e, "vector index rebuild not started");
            }
        }
        Ok(())
    }

    /// A generation write failed: the old graph stays, and the next is
    /// tried after a backoff (1 min, doubling, up to 1 h). A damaged file
    /// fails the index instead (it is built again from its rows).
    fn merge_failed(&self, st: &mut KindState, e: &std::io::Error) -> Result<()> {
        metrics::counter!("sprig_vector_merge_failures_total").increment(1);
        if e.kind() == std::io::ErrorKind::InvalidData {
            metrics::counter!("sprig_vector_disk_read_errors_total").increment(1);
            return Err(SprigError::internal(format!(
                "vector index file damaged ({e}); built again from its rows"
            )));
        }
        st.merge_failures = st.merge_failures.saturating_add(1);
        st.merge_error = Some(e.to_string());
        let wait = merge_backoff(st.merge_failures);
        st.merge_retry_at = Some(Instant::now() + wait);
        tracing::warn!(index = %self.def.name, error = %e, failures = st.merge_failures,
            retry_in_secs = wait.as_secs_f64(), "vector index generation not written; the old graph stays and it is tried again later");
        Ok(())
    }

    /// Fails the index when its disk form's changes since the file reach
    /// the cap ([`DELTA_CAP_MERGES`]) while no merge can start.
    fn check_delta(&self, st: &KindState) -> Result<()> {
        let g = self.read_graph();
        let Some(Store::Disk(d)) = g.as_ref() else {
            return Ok(());
        };
        let (_, min) = ondisk::limits(self.def.tenant);
        let changes = d.delta_len() + d.dead();
        let cap = d.base_len().max(min.saturating_mul(DELTA_CAP_MERGES));
        if changes < cap {
            return Ok(());
        }
        Err(SprigError::internal(format!(
            "vector index: {changes} changes since its file and no merge could run (last error: {}); built again from its rows",
            st.merge_error.as_deref().unwrap_or("none")
        )))
    }

    /// The `k` keys `search` finds nearest `q` in the graph (with the
    /// graph's distance), nearest first.
    ///
    /// # Errors
    /// The disk form couldn't be read (the search is exact); counted in
    /// `sprig_vector_disk_read_errors_total`. `Some(why)` the first time
    /// the file counts as damaged: the caller fails the index, which is
    /// then built again from its rows (ED-118).
    fn search(&self, q: &[f32], k: usize, ef: usize) -> std::result::Result<Found, Option<String>> {
        use std::sync::atomic::Ordering::Relaxed;
        match self.read_graph().as_ref().map(|g| g.search(q, k, ef, None)) {
            None => Ok(Vec::new()),
            Some(Ok(found)) => {
                if self.read_errors.load(Relaxed) > 0 {
                    self.read_errors.store(0, Relaxed);
                }
                Ok(found)
            }
            Some(Err(e)) => {
                metrics::counter!("sprig_vector_disk_read_errors_total").increment(1);
                let n = self.read_errors.fetch_add(1, Relaxed).saturating_add(1);
                let damaged =
                    e.kind() == std::io::ErrorKind::InvalidData || n >= READ_ERRORS_DAMAGED;
                let mut d = lock(&self.damaged);
                if damaged && d.is_none() {
                    let why = format!("vector index file damaged ({e}); built again from its rows");
                    tracing::error!(index = %self.def.name, error = %e, "vector index file damaged; searches are exact until it is built again from its rows");
                    *d = Some(why.clone());
                    return Err(Some(why));
                }
                drop(d);
                tracing::warn!(index = %self.def.name, error = %e, "vector index file unreadable; the search is exact");
                Err(None)
            }
        }
    }

    /// Vectors in the graph, and its bytes.
    pub(crate) fn sizes(&self) -> (usize, usize) {
        self.read_graph()
            .as_ref()
            .map_or((0, 0), |g| (g.len(), g.bytes()))
    }
}

/// What a save writes: a copy of an in-memory graph, or of a disk form's
/// changes since its file.
enum Copy {
    Mem(Option<Graph>),
    Disk(sprig_vector::disk::State),
}

impl IndexStore for VecKind {
    fn upsert(&self, key: &[u8], row: &Bytes, _seq: u64) -> Result<()> {
        let v = self.vector_of(row)?;
        if let Some(seen) = lock(&self.state).reconcile.as_mut() {
            seen.insert(key.to_vec());
        }
        self.queue((key.to_vec(), v))
    }

    fn delete(&self, key: &[u8]) -> Result<()> {
        self.queue((key.to_vec(), None))
    }

    fn clear(&self) -> Result<()> {
        lock(&self.pending).clear();
        let mut st = lock(&self.state);
        // A rebuild under way is of rows that went: it never lands.
        let building = st.compaction.take().map_or(0, |c| {
            c.cancel();
            c.seq
        });
        // A save under way is of the old graph: it ends first, so it can't
        // write the old state (or file) after the clear's removals. Its
        // index isn't taken (the floor stays lower, which is safe).
        if let Some((j, _, _)) = st.saving.take() {
            let _ = j.join();
        }
        // The disk form's files go before the clear returns, voided first
        // by a synced marker: a restart can't serve the old generation.
        if let Some(dir) = self.file.parent() {
            let _hold = lock(&self.files);
            ondisk::clear_files(dir, building).map_err(io_error)?;
        }
        if let Some(g) = self.write_graph().as_mut() {
            g.clear();
        }
        st.dirty = true;
        // Saved at the next floor check, not a minute later.
        st.saved_at = None;
        // A new graph: no backoff carried over from the old file.
        st.merge_failures = 0;
        st.merge_error = None;
        st.merge_retry_at = None;
        self.charge(&mut st)
    }

    fn commit(&self, _applied: u64) -> Result<()> {
        self.apply_pending()?;
        // A graph loaded from its file and checked against a fresh read of
        // the rows (the first commit ends that read): keys the read didn't
        // find went while the graph was away.
        let seen = lock(&self.state).reconcile.take();
        if let Some(seen) = seen {
            let mut g = self.write_graph();
            if let Some(g) = g.as_mut() {
                let gone: Vec<Arc<[u8]>> = g
                    .live_keys()
                    .map_err(io_error)?
                    .into_iter()
                    .filter(|k| !seen.contains(k.as_ref()))
                    .collect();
                for k in &gone {
                    g.remove(k).map_err(io_error)?;
                }
            }
            drop(g);
            lock(&self.state).dirty = true;
        }
        self.maybe_compact()?;
        if self.read_graph().as_ref().is_some_and(Store::is_disk) {
            return Ok(());
        }
        Self::shed_if_pressed(&lock(&self.state))
    }

    fn release(&self) {
        self.release_all();
    }

    fn durable(&self, applied: u64) -> u64 {
        let mut st = lock(&self.state);
        // A save that finished: the file covers its index now.
        if st.saving.as_ref().is_some_and(|(j, _, _)| j.is_finished())
            && let Some((j, at, t0)) = st.saving.take()
        {
            st.save_took = t0.elapsed();
            match j.join() {
                Ok(Ok(())) => {
                    if st.saved_at.is_none() {
                        let (n, bytes) = self.sizes();
                        tracing::info!(index = %self.def.name, tenant = self.def.tenant, vectors = n, bytes,
                            "vector index built and saved");
                    }
                    st.saved = st.saved.max(at);
                }
                Ok(Err(e)) => {
                    tracing::warn!(index = %self.def.name, error = %e, "vector index not saved; the log keeps what it needs");
                    st.dirty = true;
                }
                Err(_) => {
                    tracing::warn!(index = %self.def.name, "vector index save failed; the log keeps what it needs");
                    st.dirty = true;
                }
            }
            st.saved_at = Some(Instant::now());
        }
        if st.saving.is_some() {
            return st.saved;
        }
        // Nothing changed since the file was written: it covers `applied`
        // too (a restart replays from the higher of its trailer and the
        // floor).
        if !st.dirty && st.saved_at.is_some() {
            st.saved = st.saved.max(applied);
            return applied;
        }
        let every = SAVE_EVERY.max(st.save_took * 20);
        if st.saved_at.is_some_and(|t| t.elapsed() < every) {
            return st.saved;
        }
        // A copy of the graph is written on a thread of its own: neither
        // this worker nor the searches wait for the file. The copy asks the
        // node for its memory first; refused, the save waits (the log keeps
        // what a restart needs: the floor stays at the last file). The disk
        // form saves only its changes since its file.
        let bytes = self.read_graph().as_ref().map_or(0, Store::charged_bytes) as u64;
        let Some(room) = self.copy_room(&mut st, bytes, "save") else {
            return st.saved;
        };
        let copy = match self.read_graph().as_ref() {
            Some(Store::Disk(d)) => Copy::Disk(d.state()),
            Some(Store::Mem(g)) => Copy::Mem(Some(g.snapshot())),
            None => Copy::Mem(None),
        };
        let (file, metric) = (self.file.clone(), self.def.metric());
        let job = std::thread::Builder::new()
            .name("sprig-vec-save".into())
            .spawn(move || {
                // The copy's room is held until the file is written.
                let _room = room;
                let meta = applied.to_le_bytes();
                match copy {
                    Copy::Mem(Some(g)) => g.save(&file, &meta),
                    Copy::Mem(None) => Graph::new(Params::new(1, metric)).save(&file, &meta),
                    Copy::Disk(state) => {
                        let dir = file.parent().unwrap_or_else(|| Path::new("."));
                        state.save(&dir.join(ondisk::STATE), &meta)
                    }
                }
            });
        match job {
            Ok(j) => {
                st.dirty = false;
                st.saving = Some((j, applied, Instant::now()));
            }
            Err(e) => {
                tracing::warn!(index = %self.def.name, error = %e, "vector index save not started");
                st.saved_at = Some(Instant::now());
            }
        }
        st.saved
    }
}

/// One index: its definition, graph and handle.
pub(crate) struct VecIndex {
    def: VecDef,
    kind: Arc<VecKind>,
    handle: Arc<Handle>,
    dir: PathBuf,
}

impl std::fmt::Debug for VecIndex {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VecIndex")
            .field("def", &self.def)
            .finish_non_exhaustive()
    }
}

impl VecIndex {
    /// The index's name.
    pub(crate) fn name(&self) -> &str {
        &self.def.name
    }

    /// Where it is.
    #[cfg(test)]
    pub(crate) fn phase(&self) -> Phase {
        self.handle.phase()
    }

    /// Vectors in the graph, and the bytes it holds.
    #[cfg(test)]
    pub(crate) fn sizes(&self) -> (usize, usize) {
        self.kind.sizes()
    }
}

struct TableIdx {
    /// The catalog version of the definition last synced (0: recovered
    /// from disk, not checked yet).
    version: u64,
    indexes: Vec<Arc<VecIndex>>,
}

/// Parked graph files by (tenant, object): their definitions and
/// directories.
type Parked = HashMap<(u64, u32), Vec<(VecDef, PathBuf)>>;

/// The node's vector indexes.
pub(crate) struct Manager {
    d: Arc<Dispatcher>,
    root: PathBuf,
    tables: Mutex<HashMap<(u64, u32), TableIdx>>,
    /// Graph files kept while the node had no room to load them at start
    /// (shed graphs): they seed their index once it has.
    parked: Mutex<Parked>,
}

impl std::fmt::Debug for Manager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Manager")
            .field("root", &self.root)
            .finish_non_exhaustive()
    }
}

static MANAGER: OnceLock<Arc<Manager>> = OnceLock::new();

/// The node's manager, once the apply-time indexes started.
pub(crate) fn manager() -> Option<&'static Arc<Manager>> {
    MANAGER.get()
}

/// For the node's dispatcher, while it starts (before it replays the log):
/// reopens the vector indexes on disk and says, per unit, the lowest entry
/// they hold.
pub(crate) fn recover_node(d: &Arc<Dispatcher>) -> Vec<(UnitId, u64)> {
    if MANAGER.get().is_some() {
        return Vec::new();
    }
    let m = Manager::new(d);
    let lows = m.reopen_all();
    let _ = MANAGER.set(Arc::clone(&m));
    // The node's own graphs of units it no longer leads go after a while.
    let _ = std::thread::Builder::new()
        .name("sprig-vec-sweep".into())
        .spawn(move || {
            let mut since = HashMap::new();
            loop {
                std::thread::sleep(Duration::from_secs(60));
                m.sweep_unled(&mut since);
            }
        });
    lows
}

fn remove_dir(dir: &Path) {
    if let Err(e) = std::fs::remove_dir_all(dir)
        && e.kind() != std::io::ErrorKind::NotFound
    {
        tracing::warn!(dir = %dir.display(), error = %e, "vector index files not removed");
    }
}

/// A fresh directory for `def`'s files, with its definition.
fn write_def(dir: &Path, def: &VecDef) -> Result<()> {
    remove_dir(dir);
    std::fs::create_dir_all(dir)
        .map_err(|e| SprigError::internal(format!("vector index directory: {e}")))?;
    let json = serde_json::to_vec_pretty(def)
        .map_err(|e| SprigError::internal(format!("vector index definition: {e}")))?;
    std::fs::write(dir.join("def.json"), json)
        .map_err(|e| SprigError::internal(format!("vector index definition: {e}")))
}

/// Every vector index directory under `root` with its definition.
fn on_disk(root: &Path) -> Vec<(VecDef, PathBuf)> {
    let mut out = Vec::new();
    let Ok(units) = std::fs::read_dir(root) else {
        return out;
    };
    for u in units.flatten() {
        let Ok(objects) = std::fs::read_dir(u.path()) else {
            continue;
        };
        for o in objects.flatten() {
            if !o.file_name().to_string_lossy().starts_with('v') {
                continue;
            }
            let Ok(idx) = std::fs::read_dir(o.path()) else {
                continue;
            };
            for i in idx.flatten() {
                let dir = i.path();
                match std::fs::read(dir.join("def.json"))
                    .ok()
                    .and_then(|b| serde_json::from_slice::<VecDef>(&b).ok())
                {
                    Some(def) => out.push((def, dir)),
                    None => remove_dir(&dir),
                }
            }
        }
    }
    out
}

fn kind_of(
    eng: &sprig_engine::Engine,
    def: &VecDef,
    dir: &Path,
    layout: Option<Layout>,
    graph: Option<Store>,
    saved: u64,
) -> Result<Arc<VecKind>> {
    let layout = match layout {
        Some(l) => l,
        None if def.doc.is_some() => docs::empty_layout()?,
        None => match kind_layout(eng, def)? {
            Some(l) => l,
            None => unhex(&def.first)
                .and_then(|b| LayoutRecord::decode(&b))
                .map(|r| r.layout(0))
                .transpose()?
                .ok_or_else(|| SprigError::internal("vector index: no row layout"))?,
        },
    };
    let k = Arc::new(VecKind {
        eng: eng.clone(),
        def: def.clone(),
        file: dir.join("graph.bin"),
        ex: Mutex::new(extract_of(def, layout)),
        graph: RwLock::new(graph),
        pending: Mutex::new(Vec::new()),
        state: Mutex::new(KindState {
            saved,
            saved_at: (saved > 0).then(Instant::now),
            ..KindState::default()
        }),
        threads: build_threads(),
        files: Arc::new(Mutex::new(())),
        read_errors: std::sync::atomic::AtomicU32::new(0),
        damaged: Mutex::new(None),
    });
    {
        let mut st = lock(&k.state);
        k.charge(&mut st)?;
    }
    Ok(k)
}

impl Manager {
    fn new(d: &Arc<Dispatcher>) -> Arc<Self> {
        let m = Arc::new(Self {
            d: Arc::clone(d),
            // Not under `idx/`: full text reopens every directory there as
            // one of its own and removes what it can't read.
            root: d.engine().data_dir().join(ROOT),
            tables: Mutex::new(HashMap::new()),
            parked: Mutex::new(HashMap::new()),
        });
        // A replica that leaves this node takes its graphs (SE2420).
        let weak = Arc::downgrade(&m);
        d.on_unit_gone(Arc::new(move |unit| {
            if let Some(m) = weak.upgrade() {
                m.forget_unit(unit);
            }
        }));
        m
    }

    /// A manager of `eng`'s vector indexes on a dispatcher of its own
    /// (tests; the node's comes with the full-text one).
    ///
    /// # Errors
    /// The observer couldn't start.
    #[cfg(test)]
    pub(crate) fn open_alone(eng: &sprig_engine::Engine) -> Result<Arc<Self>> {
        let mut made = None;
        applyidx::attach(eng, |d| {
            let m = Self::new(d);
            let lows = m.reopen_all();
            made = Some(m);
            lows
        })?;
        made.ok_or_else(|| SprigError::internal("vector indexes: no manager"))
    }

    /// Registers the indexes on disk; returns per unit the entry they hold.
    #[allow(clippy::too_many_lines)] // each index: open, check the log reaches it, register, seed or park
    fn reopen_all(self: &Arc<Self>) -> Vec<(UnitId, u64)> {
        let eng = self.d.engine().clone();
        let mut lows = Vec::new();
        let mut t = lock(&self.tables);
        let mut seeds: Vec<(VecDef, PathBuf, Store)> = Vec::new();
        let mut parked: Vec<(VecDef, PathBuf)> = Vec::new();
        for (def, dir) in on_disk(&self.root) {
            let mut seed = None;
            let opened = (|| -> Result<Option<(Arc<VecKind>, u64)>> {
                // The disk form (its newest generation no clear voided, with
                // the state beside it) and the in-memory graph's file: the
                // one that covers the later log index wins; a disk form that
                // loses is voided, so it never comes back (ED-116).
                let graph_file = dir.join("graph.bin");
                let mem_form = || -> Result<Option<(Store, u64)>> {
                    // The whole graph comes into memory: only with room for it.
                    let len = std::fs::metadata(&graph_file).map_or(0, |m| m.len());
                    if mem::node_known() && mem::node_pressed_by(len) {
                        return Err(paged_out(&format!("its file holds {} MB", len >> 20)));
                    }
                    let Ok((g, meta)) = Graph::load(&graph_file) else {
                        return Ok(None);
                    };
                    let saved = <[u8; 8]>::try_from(meta.as_slice()).map_or(0, u64::from_le_bytes);
                    Ok(Some((Store::Mem(Box::new(g)), saved)))
                };
                let (g, saved) = match ondisk::open(&dir).map_err(io_error)? {
                    Some(d) if graph_file.exists() => match mem_form()? {
                        Some(m) if m.1 > d.1 => {
                            tracing::info!(dir = %dir.display(), "vector index: its graph file is newer than its disk form; the disk form is voided");
                            ondisk::clear_files(&dir, 0).map_err(io_error)?;
                            m
                        }
                        _ => d,
                    },
                    Some(d) => d,
                    None => match mem_form()? {
                        Some(m) => m,
                        None => return Ok(None),
                    },
                };
                if saved == 0 && g.is_disk() {
                    // A file without the state of its changes: the rows are
                    // read again over it.
                    let _ = eng.clear_log_floor(&def.floor_name());
                    seed = Some(g);
                    return Ok(None);
                }
                let floor = eng.log_floor_of(def.unit(), &def.floor_name()).unwrap_or(0);
                let from = saved.max(floor);
                if from < eng.last_applied_of(def.unit())
                    && eng
                        .log_first_index_of(def.unit())
                        .is_none_or(|f| f > from + 1)
                {
                    // The log no longer reaches the file (an index paged out,
                    // or down long): the file seeds a build that reads the
                    // rows again, cheaper than inserting every vector anew.
                    let _ = eng.clear_log_floor(&def.floor_name());
                    seed = Some(g);
                    return Ok(None);
                }
                let graph = (!g.is_empty() || g.nodes() > 0).then_some(g);
                Ok(Some((kind_of(&eng, &def, &dir, None, graph, from)?, from)))
            })();
            match opened {
                Ok(Some((kind, from))) => {
                    tracing::info!(index = %def.name, tenant = def.tenant, vectors = kind.sizes().0, from,
                        "vector index reopened from its file");
                    lows.push((def.unit(), from));
                    let handle = self.d.register(
                        def.floor_name(),
                        def.unit(),
                        def.prefix(),
                        Arc::clone(&kind) as Arc<dyn IndexStore>,
                        Some(from),
                    );
                    t.entry((def.tenant, def.object))
                        .or_insert_with(|| TableIdx {
                            version: 0,
                            indexes: Vec::new(),
                        })
                        .indexes
                        .push(Arc::new(VecIndex {
                            def,
                            kind,
                            handle,
                            dir,
                        }));
                }
                Ok(None) => {
                    if let Some(g) = seed {
                        seeds.push((def, dir, g));
                    } else {
                        // Built again when next wanted.
                        tracing::info!(dir = %dir.display(), "vector index file missing or damaged; it is built again");
                        let _ = eng.clear_log_floor(&def.floor_name());
                        remove_dir(&dir);
                    }
                }
                Err(e) if is_paged_out(&e.message) => {
                    // No room for it now: the file stays and seeds the index
                    // once the node has room (a shed graph isn't lost by a
                    // restart).
                    tracing::info!(dir = %dir.display(), "vector index file kept: no room to load it now");
                    let _ = eng.clear_log_floor(&def.floor_name());
                    parked.push((def, dir));
                }
                Err(e) => {
                    tracing::warn!(dir = %dir.display(), error = %e, "vector index not reopened; it is built again when used");
                    let _ = eng.clear_log_floor(&def.floor_name());
                    remove_dir(&dir);
                }
            }
        }
        for (def, dir, g) in seeds {
            match self.seeded(def.clone(), dir.clone(), None, g) {
                Ok(ix) => {
                    tracing::info!(index = %def.name, tenant = def.tenant, "vector index reopened from its file; its rows are read again");
                    t.entry((def.tenant, def.object))
                        .or_insert_with(|| TableIdx {
                            version: 0,
                            indexes: Vec::new(),
                        })
                        .indexes
                        .push(ix);
                }
                Err(e) if is_paged_out(&e.message) => {
                    tracing::info!(dir = %dir.display(), "vector index file kept: no room to load it now");
                    parked.push((def, dir));
                }
                Err(e) => {
                    tracing::info!(dir = %dir.display(), error = %e, "vector index file not reused; it is built again when used");
                    remove_dir(&dir);
                }
            }
        }
        for (def, dir) in parked {
            self.park(def.tenant, def.object, (def, dir));
        }
        // Floors no reopened index names (a directory that went, a
        // definition that didn't parse) would keep their units' logs.
        let named: std::collections::HashSet<String> = t
            .values()
            .flat_map(|x| x.indexes.iter().map(|i| i.def.floor_name()))
            .collect();
        for name in eng.log_floor_names("ai/vec/") {
            if !named.contains(&name) {
                tracing::info!(floor = %name, "vector index: a floor no index names any more is cleared");
                let _ = eng.clear_log_floor(&name);
            }
        }
        lows
    }

    fn drop_index(&self, ix: &VecIndex) {
        self.d.drop_index(&ix.handle);
        remove_dir(&ix.dir);
    }

    /// An index started from a graph its file held, while a fresh read of
    /// the rows brings it up to date (vectors already in it cost nothing;
    /// keys the read doesn't find are removed at its end).
    fn seeded(
        &self,
        def: VecDef,
        dir: PathBuf,
        layout: Option<Layout>,
        g: Store,
    ) -> Result<Arc<VecIndex>> {
        let kind = kind_of(self.d.engine(), &def, &dir, layout, Some(g), 0)?;
        {
            let mut st = lock(&kind.state);
            st.reconcile = Some(std::collections::HashSet::new());
            st.dirty = true;
        }
        let handle = self.d.register(
            def.floor_name(),
            def.unit(),
            def.prefix(),
            Arc::clone(&kind) as Arc<dyn IndexStore>,
            None,
        );
        Ok(Arc::new(VecIndex {
            def,
            kind,
            handle,
            dir,
        }))
    }

    fn create(&self, def: VecDef, layout: Layout) -> Result<Arc<VecIndex>> {
        let dir = def.dir(&self.root);
        write_def(&dir, &def)?;
        let kind = kind_of(self.d.engine(), &def, &dir, Some(layout), None, 0)?;
        tracing::info!(index = %def.name, tenant = def.tenant, object = def.object,
            generation = def.generation, "vector index build started");
        let handle = self.d.register(
            def.floor_name(),
            def.unit(),
            def.prefix(),
            Arc::clone(&kind) as Arc<dyn IndexStore>,
            None,
        );
        Ok(Arc::new(VecIndex {
            def,
            kind,
            handle,
            dir,
        }))
    }

    /// Brings `def`'s vector indexes in line with what it declares, plus
    /// `extra` and the node's own indexes on columns that still exist:
    /// builds the missing ones (started, not waited for) and drops the
    /// ones that went. Returns them.
    ///
    /// # Errors
    /// An index couldn't be created.
    #[allow(clippy::too_many_lines)] // the wanted list, then keep, re-page or build each
    pub(crate) fn sync_table(
        &self,
        tenant: u64,
        def: &TableDef,
        sp: &Space,
        extra: Option<&Want>,
    ) -> Result<Vec<Arc<VecIndex>>> {
        let object = sp.object;
        let mut tables = lock(&self.tables);
        let mut wants = declared(def);
        if let Some(w) = extra
            && !wants.iter().any(|x| x.col == w.col && x.metric == w.metric)
        {
            wants.push(w.clone());
        }
        // A table whose rows moved to a new generation (`TRUNCATE TABLE`, a
        // copying `ALTER TABLE`) keeps its definition's version: its
        // indexes still follow the old, emptied rows (SE1020).
        if let Some(t) = tables.get(&(tenant, object))
            && t.version == def.version
            && t.indexes.iter().all(|x| x.def.row_gen == sp.layout.row_gen)
            && !t.indexes.iter().any(|x| x.handle.retry_due())
            && wants.iter().all(|w| {
                t.indexes.iter().any(|x| {
                    Some(x.def.column) == sp.layout.current.columns().get(w.col).map(|c| c.id)
                        && x.def.metric() == w.metric
                })
            })
        {
            return Ok(t.indexes.clone());
        }
        let had = tables
            .remove(&(tenant, object))
            .map(|t| t.indexes)
            .unwrap_or_default();
        // The node's own indexes stay while their column is there.
        for x in &had {
            if !x.def.declared
                && let Some(col) = sp
                    .layout
                    .current
                    .columns()
                    .iter()
                    .position(|c| c.id == x.def.column)
                && !wants
                    .iter()
                    .any(|w| w.col == col && w.metric == x.def.metric())
            {
                wants.push(Want {
                    col,
                    name: x.def.name.clone(),
                    metric: x.def.metric(),
                    m: Some(x.def.m),
                    declared: false,
                });
            }
        }
        let mut used = vec![false; had.len()];
        let mut out = Vec::with_capacity(wants.len());
        let mut failed: Option<SprigError> = None;
        for w in &wants {
            let Some(mut want) = want_def(tenant, object, def, &sp.layout, w) else {
                continue;
            };
            if let Some(i) = had.iter().enumerate().position(|(i, x)| {
                !used[i]
                    && x.def.same(&want)
                    && match x.handle.phase() {
                        Phase::Ready | Phase::Building => true,
                        // A failed index is built again (a fresh read of
                        // its rows) at most once a minute; one paged out
                        // for memory once the node has room again.
                        Phase::Failed(m) => {
                            !x.handle.retry_due() || (is_paged_out(&m) && mem::node_pressed())
                        }
                        Phase::Stopped => false,
                    }
            }) {
                used[i] = true;
                *lock(&had[i].kind.ex) = extract_of(&had[i].def, (*sp.layout).clone());
                out.push(Arc::clone(&had[i]));
                continue;
            }
            want.generation = self.next_generation(&want, &had);
            // A graph shed for memory comes back from its file, if the node
            // has room for the file's whole graph.
            let old = had.iter().enumerate().position(|(i, x)| {
                !used[i]
                    && x.def.same(&want)
                    && matches!(x.handle.phase(), Phase::Failed(m) if is_paged_out(&m))
            });
            let parked = self.take_parked(tenant, object, &want);
            let from = old
                .map(|i| had[i].dir.clone())
                .or_else(|| parked.as_ref().map(|(_, d)| d.clone()))
                .filter(|d| d.join("graph.bin").exists() || ondisk::latest_base(d).is_some());
            if let Some(d) = &from {
                let len = std::fs::metadata(d.join("graph.bin")).map_or(0, |m| m.len());
                if mem::node_known() && mem::node_pressed_by(len) {
                    // Still no room: it stays shed (searches exact).
                    if let Some(i) = old {
                        used[i] = true;
                        out.push(Arc::clone(&had[i]));
                    }
                    if let Some(p) = parked {
                        self.park(tenant, object, p);
                    }
                    continue;
                }
            }
            let seed = from.and_then(|d| match ondisk::open(&d) {
                Ok(Some((g, _))) => Some(g),
                _ => Graph::load(&d.join("graph.bin"))
                    .ok()
                    .map(|(g, _)| Store::Mem(Box::new(g))),
            });
            let made = match seed {
                Some(g) => {
                    let dir = want.dir(&self.root);
                    write_def(&dir, &want).and_then(|()| {
                        self.seeded(want.clone(), dir, Some((*sp.layout).clone()), g)
                    })
                }
                None => self.create(want.clone(), (*sp.layout).clone()),
            };
            match made {
                Ok(ix) => {
                    if let Some((_, d)) = parked {
                        remove_dir(&d);
                    }
                    out.push(ix);
                }
                Err(e) => {
                    // Nothing taken is lost: the old index (if any) stays
                    // listed, a parked file stays parked, and the error
                    // goes to the caller after the list is complete.
                    if let Some(i) = old.or_else(|| {
                        had.iter()
                            .enumerate()
                            .position(|(i, x)| !used[i] && x.def.same(&want))
                    }) {
                        used[i] = true;
                        out.push(Arc::clone(&had[i]));
                    }
                    if let Some(p) = parked {
                        self.park(tenant, object, p);
                    }
                    failed.get_or_insert(e);
                }
            }
        }
        for (i, x) in had.iter().enumerate() {
            if !used[i] {
                self.drop_index(x);
            }
        }
        if !out.is_empty() {
            tables.insert(
                (tenant, object),
                TableIdx {
                    // A list still short of what the definition wants is
                    // looked at again next time.
                    version: if failed.is_some() { 0 } else { def.version },
                    indexes: out.clone(),
                },
            );
        }
        match failed {
            Some(e) => Err(e),
            None => Ok(out),
        }
    }

    /// The next generation of `want`'s index: past every one this process
    /// made, every one listed, and every directory on disk, so a number is
    /// never used twice (a directory and floor name stay one index's).
    fn next_generation(&self, want: &VecDef, had: &[Arc<VecIndex>]) -> u64 {
        static MADE: OnceLock<Mutex<HashMap<String, u64>>> = OnceLock::new();
        let lineage = {
            let n = want.floor_name();
            n.rsplit_once('/').map_or(n.clone(), |(h, _)| h.to_owned())
        };
        let mut next = had
            .iter()
            .filter(|x| x.def.column == want.column && x.def.metric == want.metric)
            .map(|x| x.def.generation + 1)
            .max()
            .unwrap_or(0);
        let prefix = format!("c{}-{}-g", want.column, hex(&want.metric));
        if let Ok(dirs) = std::fs::read_dir(
            self.root
                .join(format!("u{}", want.unit().0))
                .join(format!("v{}", want.object)),
        ) {
            for d in dirs.flatten() {
                if let Some(g) = d
                    .file_name()
                    .to_str()
                    .and_then(|n| n.strip_prefix(&prefix))
                    .and_then(|g| g.parse::<u64>().ok())
                {
                    next = next.max(g + 1);
                }
            }
        }
        let mut made = lock(MADE.get_or_init(|| Mutex::new(HashMap::new())));
        let m = made.entry(lineage).or_insert(0);
        next = next.max(*m);
        *m = next + 1;
        next
    }

    /// A parked graph file of `want`'s index, taken off the list.
    fn take_parked(&self, tenant: u64, object: u32, want: &VecDef) -> Option<(VecDef, PathBuf)> {
        let mut p = lock(&self.parked);
        let list = p.get_mut(&(tenant, object))?;
        let at = list.iter().position(|(d, _)| d.same(want))?;
        Some(list.remove(at))
    }

    /// Keeps a graph file for later (the node had no room for it).
    fn park(&self, tenant: u64, object: u32, it: (VecDef, PathBuf)) {
        lock(&self.parked)
            .entry((tenant, object))
            .or_default()
            .push(it);
    }

    /// The node's own index on column `col` of `def` under `metric` (made
    /// and built if missing), for its own searches.
    ///
    /// # Errors
    /// It couldn't be created.
    pub(crate) fn ensure_column(
        &self,
        tenant: u64,
        def: &TableDef,
        sp: &Space,
        col: usize,
        metric: Metric,
    ) -> Result<Option<Arc<VecIndex>>> {
        let name = def
            .columns
            .get(col)
            .map(|c| c.name.clone())
            .ok_or_else(|| SprigError::internal("vector index: no such column"))?;
        let w = Want {
            col,
            name,
            metric,
            m: None,
            declared: false,
        };
        let id = sp.layout.current.columns().get(col).map(|c| c.id);
        Ok(self
            .sync_table(tenant, def, sp, Some(&w))?
            .into_iter()
            .find(|x| Some(x.def.column) == id && x.def.metric() == metric))
    }

    /// The index on column `col` of `def` under `metric`, if there is one
    /// (declared or the node's own).
    ///
    /// # Errors
    /// The definitions couldn't be synced.
    pub(crate) fn index_of(
        &self,
        tenant: u64,
        def: &TableDef,
        sp: &Space,
        col: usize,
        metric: Metric,
    ) -> Result<Option<Arc<VecIndex>>> {
        let id = sp.layout.current.columns().get(col).map(|c| c.id);
        let has = lock(&self.tables)
            .get(&(tenant, sp.object))
            .is_some_and(|t| !t.indexes.is_empty());
        if !has && declared(def).is_empty() {
            return Ok(None);
        }
        Ok(self
            .sync_table(tenant, def, sp, None)?
            .into_iter()
            .find(|x| Some(x.def.column) == id && x.def.metric() == metric))
    }

    /// Each vector index of `tenant`'s table `object` on this node: its
    /// name and state (`building`, `ready`, `failed: <why>`), for `SHOW
    /// INDEX` and `information_schema`.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn states(&self, tenant: u64, object: u32) -> Vec<(String, String)> {
        lock(&self.tables)
            .get(&(tenant, object))
            .map(|t| {
                t.indexes
                    .iter()
                    .map(|x| {
                        let st = match x.handle.phase() {
                            Phase::Building => "building".to_owned(),
                            Phase::Ready => "ready".to_owned(),
                            Phase::Failed(m) => format!("failed: {m}"),
                            Phase::Stopped => "dropped".to_owned(),
                        };
                        (x.def.name.clone(), st)
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Stops every index's worker, keeping files and floors.
    #[cfg(test)]
    pub(crate) fn shutdown(&self) {
        let tables = std::mem::take(&mut *lock(&self.tables));
        for t in tables.into_values() {
            for ix in t.indexes {
                self.d.stop(&ix.handle);
            }
        }
    }

    /// Drops the node's own (undeclared) indexes of units this replica
    /// hasn't led for [`UNLED_KEEP`]: only a leader searches them, and a
    /// follower would keep paying for them (memory, applies).
    fn sweep_unled(&self, since: &mut HashMap<String, Instant>) {
        if crate::node_engine::engine_raft().is_none() {
            return;
        }
        let eng = self.d.engine().clone();
        let mut tables = lock(&self.tables);
        let mut gone = Vec::new();
        for t in tables.values_mut() {
            t.indexes.retain(|ix| {
                if ix.def.declared {
                    return true;
                }
                let name = ix.def.floor_name();
                if eng.leader_epoch(ix.def.unit()) > 0 {
                    since.remove(&name);
                    return true;
                }
                let t0 = *since.entry(name).or_insert_with(Instant::now);
                if t0.elapsed() < UNLED_KEEP {
                    return true;
                }
                gone.push(Arc::clone(ix));
                false
            });
        }
        tables.retain(|_, t| !t.indexes.is_empty());
        // Dropped while the list is still held: a table synced meanwhile
        // can't make an index the drop would then take (directory, floor).
        for ix in gone {
            tracing::info!(index = %ix.def.name, tenant = ix.def.tenant, "vector index dropped: this replica no longer leads its unit");
            since.remove(&ix.def.floor_name());
            self.drop_index(&ix);
        }
        drop(tables);
    }

    /// Drops every index of `tenant`'s tables, with files and floors: the
    /// tenant was deleted and its unit left this node.
    pub(crate) fn forget_tenant(&self, tenant: u64) {
        self.retain_tables(tenant, &|_| false);
        remove_dir(&self.root.join(format!("u{tenant}")));
    }

    /// Drops every graph of `unit` (and its parked files) with files and
    /// floors, then whatever else is left under the unit's directory: this
    /// node's replica of the unit left it (SE2420). The workers are waited
    /// for, so nothing writes there afterwards. Returns how many indexes it
    /// dropped.
    pub(crate) fn forget_unit(&self, unit: UnitId) -> usize {
        {
            let mut parked = lock(&self.parked);
            parked.retain(|_, files| {
                files.retain(|(def, d)| {
                    let gone = def.unit() == unit;
                    if gone {
                        remove_dir(d);
                    }
                    !gone
                });
                !files.is_empty()
            });
        }
        let mut gone: Vec<Arc<VecIndex>> = Vec::new();
        {
            let mut tables = lock(&self.tables);
            for t in tables.values_mut() {
                let (out, keep): (Vec<_>, Vec<_>) = std::mem::take(&mut t.indexes)
                    .into_iter()
                    .partition(|x| x.def.unit() == unit);
                t.indexes = keep;
                gone.extend(out);
            }
            tables.retain(|_, t| !t.indexes.is_empty());
        }
        for x in &gone {
            self.d
                .drop_index_and_wait(&x.handle, super::applyidx::GONE_WAIT);
            remove_dir(&x.dir);
        }
        let tables = lock(&self.tables);
        let made = tables
            .values()
            .any(|t| t.indexes.iter().any(|x| x.def.unit() == unit));
        let dir = self.root.join(format!("u{}", unit.0));
        let left = dir.exists();
        if !made {
            remove_dir(&dir);
        }
        drop(tables);
        if !gone.is_empty() || left {
            tracing::info!(
                unit = unit.0,
                indexes = gone.len(),
                "vector: this node's replica of the unit left; its index files were dropped"
            );
        }
        gone.len()
    }

    /// Drops every index of tables of `tenant` that `keep` doesn't name.
    pub(crate) fn retain_tables(&self, tenant: u64, keep: &dyn Fn(u32) -> bool) {
        {
            let mut parked = lock(&self.parked);
            parked.retain(|(t, o), files| {
                let gone = *t == tenant && !keep(*o);
                if gone {
                    for (_, d) in files.iter() {
                        remove_dir(d);
                    }
                }
                !gone
            });
        }
        let mut tables = lock(&self.tables);
        let gone: Vec<(u64, u32)> = tables
            .keys()
            .filter(|(t, o)| *t == tenant && !keep(*o))
            .copied()
            .collect();
        for k in gone {
            if let Some(t) = tables.remove(&k) {
                for ix in &t.indexes {
                    self.drop_index(ix);
                }
            }
        }
    }

    /// The `k` rows of `def` nearest `q` by column `col` under `metric`,
    /// nearest first, at the unit's latest commit, that `keep` takes (it
    /// sees the row key after its prefix and the row): exact distances of
    /// the stored vectors; ties by row key. `None` when no index is ready
    /// (none, building, failed, or not caught up with the latest commit
    /// within 2 s): the caller searches exactly.
    ///
    /// # Errors
    /// A read failed.
    #[cfg(test)]
    #[allow(clippy::too_many_arguments)] // the table, the column, the query and its bounds
    pub(crate) fn nearest(
        &self,
        tenant: u64,
        def: &TableDef,
        sp: &Space,
        col: usize,
        metric: Metric,
        q: &[f32],
        k: usize,
        ef: usize,
        keep: Option<RowKeep<'_>>,
    ) -> Result<Option<Nearest>> {
        let Some(ix) = self.index_of(tenant, def, sp, col, metric)? else {
            return Ok(None);
        };
        ix.nearest(&self.d, q, k, ef, keep)
            .map(Some)
            .or_else(|e| {
                if e.code() == Some(SprigCode::SearchUnavailable) {
                    Ok(None)
                } else {
                    Err(e)
                }
            })
            .map(Option::flatten)
    }
}

/// A search's filter: the candidate's row key (after its prefix) and row.
pub(crate) type RowKeep<'a> = &'a dyn Fn(&[u8], &[Datum]) -> bool;

/// One row a search found.
#[derive(Debug, Clone)]
pub(crate) struct Hit {
    /// The row key after its prefix.
    pub key: Vec<u8>,
    /// The exact distance of its stored vector.
    pub distance: f64,
    /// The row.
    pub row: Vec<Datum>,
}

/// A search's rows.
#[derive(Debug, Clone)]
pub(crate) struct Nearest {
    /// Nearest first.
    pub hits: Vec<Hit>,
}

impl VecIndex {
    /// The graph's `k` nearest keys to `q`; `None` when its file couldn't
    /// be read (the search is exact). A damaged file fails the index, so
    /// it is built again from its rows when next used.
    pub(crate) fn graph_search(&self, q: &[f32], k: usize, ef: usize) -> Option<Found> {
        match self.kind.search(q, k, ef) {
            Ok(found) => Some(found),
            Err(damaged) => {
                if let Some(why) = damaged {
                    self.handle.fail_soon(why);
                }
                None
            }
        }
    }

    /// See [`Manager::nearest`]. `None` when it isn't ready.
    fn nearest(
        &self,
        d: &Dispatcher,
        q: &[f32],
        k: usize,
        ef: usize,
        keep: Option<RowKeep<'_>>,
    ) -> Result<Option<Nearest>> {
        // The catch-up wait and the candidates' reads block: off the
        // runtime's worker.
        let on_runtime = tokio::runtime::Handle::try_current()
            .is_ok_and(|h| h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread);
        if on_runtime {
            tokio::task::block_in_place(|| self.nearest_now(d, q, k, ef, keep))
        } else {
            self.nearest_now(d, q, k, ef, keep)
        }
    }

    fn nearest_now(
        &self,
        d: &Dispatcher,
        q: &[f32],
        k: usize,
        ef: usize,
        keep: Option<RowKeep<'_>>,
    ) -> Result<Option<Nearest>> {
        // A query the graph can't place (another length, a zero vector
        // under cosine) is the exact plan's to answer.
        let dims = self.kind.read_graph().as_ref().map(Store::dims);
        if dims.is_some_and(|n| n != q.len())
            || (self.def.metric() == Metric::Cosine && q.iter().all(|x| *x == 0.0))
        {
            return Ok(None);
        }
        match self.handle.phase() {
            Phase::Ready => {}
            Phase::Building | Phase::Failed(_) | Phase::Stopped => return Ok(None),
        }
        // A table split into shard units keeps rows the graph (which follows
        // the tenant's own unit) never sees: exact.
        if self
            .kind
            .eng
            .object_map(self.def.tenant, self.def.object)
            .is_some()
        {
            return Ok(None);
        }
        // One search in `vector.recall_sample_rate` is re-run exactly later.
        crate::autovector::recall::offer(
            self.def.tenant,
            self.def.object,
            &self.def.name,
            q,
            k,
            ef,
        );
        match self.handle.sync(d, d.target(self.def.unit()), FRESH_WAIT) {
            Ok(()) => {}
            // Still behind the latest commit (a burst of writes): this
            // search is exact; the graph is an optimisation, never a
            // reason for a statement to fail.
            Err(e) if e.code() == Some(SprigCode::SearchWaitTimeout) => return Ok(None),
            Err(e) => return Err(e),
        }
        let metric = self.def.metric();
        let prefix = self.def.prefix();
        let mut want = k.clamp(1, MAX_CANDIDATES);
        let mut read: HashMap<Arc<[u8]>, Option<Hit>> = HashMap::new();
        let mut tx = Tx::begin(self.kind.eng_ref(), TxnOptions::default())?;
        loop {
            let Some(found) = self.graph_search(q, want, ef.max(want)) else {
                return Ok(None);
            };
            // Shed or failed while it searched: its answer may be empty.
            if self.handle.phase() != Phase::Ready {
                return Ok(None);
            }
            let full = found.len() >= want;
            let mut full_key = prefix.clone();
            for (key, _) in &found {
                if read.contains_key(key) {
                    continue;
                }
                full_key.truncate(prefix.len());
                full_key.extend_from_slice(key);
                let hit = match tx.get(&full_key)? {
                    None => None,
                    Some(raw) => {
                        let row = self.kind.decode(&raw)?;
                        let col = lock(&self.kind.ex).col;
                        col.and_then(|c| row.get(c))
                            .and_then(floats_of)
                            .filter(|v| v.len() == q.len())
                            .map(|v| sprig_vector::brute::distance(metric, q, &v))
                            .filter(|d| d.is_finite())
                            .and_then(|distance| {
                                keep.is_none_or(|f| f(key, &row)).then(|| Hit {
                                    key: key.to_vec(),
                                    distance,
                                    row,
                                })
                            })
                    }
                };
                read.insert(Arc::clone(key), hit);
            }
            let passing = read.values().filter(|h| h.is_some()).count();
            if passing >= k || !full || want >= MAX_CANDIDATES {
                let mut hits: Vec<Hit> = read.into_values().flatten().collect();
                hits.sort_by(|a, b| {
                    a.distance
                        .total_cmp(&b.distance)
                        .then_with(|| a.key.cmp(&b.key))
                });
                hits.truncate(k);
                return Ok(Some(Nearest { hits }));
            }
            want = (want * 4).min(MAX_CANDIDATES);
        }
    }

    /// The primary key values of a row this index found.
    pub(crate) fn pk_of(&self, def: &TableDef, hit: &Hit) -> Result<Vec<Datum>> {
        if def.hidden {
            let mut full = self.def.prefix();
            full.extend_from_slice(&hit.key);
            return Ok(vec![hidden_of(&full)?]);
        }
        Ok(def
            .pk
            .iter()
            .map(|&p| hit.row.get(p).cloned().unwrap_or(Datum::Null))
            .collect())
    }
}

impl VecKind {
    fn eng_ref(&self) -> &sprig_engine::Engine {
        &self.eng
    }
}

/// Brings the vector indexes of `tenant`'s engine tables in line with the
/// catalog `cat` after a DDL statement (drops those of tables that went),
/// and waits for the builds it started, as the servers build a key before
/// they answer.
pub(crate) async fn after_ddl(tenant: u64, cat: &super::catalog::EngineCatalog) {
    let Some(m) = manager() else {
        return;
    };
    let Ok(eng) = super::engine() else {
        return;
    };
    let mut with: Vec<u32> = Vec::new();
    let mut builds = Vec::new();
    for (obj, parsed) in &cat.tables {
        let Ok(def) = parsed.as_ref().as_ref() else {
            continue;
        };
        let Ok(object) = u32::try_from(obj.0) else {
            continue;
        };
        with.push(object);
        let has = lock(&m.tables).contains_key(&(tenant, object));
        if declared(def).is_empty() && !has {
            continue;
        }
        let sp = match eng.space(tenant, def).await {
            Ok(sp) => sp,
            Err(e) => {
                tracing::warn!(tenant, object, error = %e, "vector indexes not checked after a DDL statement");
                continue;
            }
        };
        match m.sync_table(tenant, def, &sp, None) {
            Ok(ixs) => builds.extend(ixs),
            Err(e) => tracing::warn!(tenant, object, error = %e, "vector index not built"),
        }
    }
    m.retain_tables(tenant, &|o| with.contains(&o) || docs::is_collection(o));
    for ix in builds {
        if ix.handle.phase() == Phase::Building {
            let h = Arc::clone(&ix.handle);
            let _ =
                tokio::task::spawn_blocking(move || h.wait_built(Duration::from_secs(3600))).await;
        }
    }
}

/// After `TRUNCATE TABLE` of `def` (its rows under a new generation, the
/// definition unchanged): its vector indexes are moved to the new rows,
/// the old ones dropped with their files, and the builds waited for, as
/// after a DDL statement (SE1020).
pub(crate) async fn after_truncate(tenant: u64, def: &TableDef) {
    let Some(m) = manager() else {
        return;
    };
    let Ok(eng) = super::engine() else {
        return;
    };
    let Ok(object) = u32::try_from(def.object.0) else {
        return;
    };
    let has = lock(&m.tables).contains_key(&(tenant, object));
    if declared(def).is_empty() && !has {
        return;
    }
    let sp = match eng.space(tenant, def).await {
        Ok(sp) => sp,
        Err(e) => {
            tracing::warn!(tenant, object, error = %e, "vector indexes not moved after TRUNCATE; their next use moves them");
            return;
        }
    };
    let builds = match m.sync_table(tenant, def, &sp, None) {
        Ok(ixs) => ixs,
        Err(e) => {
            tracing::warn!(tenant, object, error = %e, "vector index not built after TRUNCATE");
            return;
        }
    };
    for ix in builds {
        if ix.handle.phase() == Phase::Building {
            let h = Arc::clone(&ix.handle);
            let _ =
                tokio::task::spawn_blocking(move || h.wait_built(Duration::from_secs(3600))).await;
        }
    }
}

/// The node's own searches of a table it keeps (retrieval's chunk
/// tables): the `k` rows of `db.table` nearest `q` by the vector column
/// `column` under `metric`, at the unit's latest commit, with exact
/// distances, and the table's column names (the rows' order). The index is
/// made the first time (built from the rows while the caller goes on):
/// `None` until it is ready, on a replica that doesn't lead the table's
/// unit, and for a table or column the engine catalog doesn't have, so the
/// caller scans exactly.
///
/// # Errors
/// The index didn't catch up in time (39826, retryable), or a read failed.
#[allow(clippy::too_many_arguments)] // the table, the column, the query and its bounds
pub(crate) async fn nearest_in(
    tenant: u64,
    cat: &sprig_catalog::TenantCatalog,
    db: sprig_common::ids::DbId,
    table: &str,
    column: &str,
    metric: Metric,
    q: &[f32],
    k: usize,
    ef: usize,
) -> Result<Option<(Nearest, Vec<String>)>> {
    let Some(m) = manager() else {
        return Ok(None);
    };
    let Some(ec) = super::catalog::of(cat) else {
        return Ok(None);
    };
    let Some(parsed) = ec.table(db, table, false) else {
        return Ok(None);
    };
    let Ok(def) = parsed.as_ref().as_ref() else {
        return Ok(None);
    };
    let Some(col) = def.column(column) else {
        return Ok(None);
    };
    // A replica that doesn't lead the unit may be behind it.
    if crate::node_engine::engine_raft().is_some()
        && m.d
            .engine()
            .leader_epoch(sprig_engine::Engine::unit_of_tenant(tenant))
            == 0
    {
        return Ok(None);
    }
    let sp = super::engine()?.space(tenant, def).await?;
    let Some(ix) = m.ensure_column(tenant, def, &sp, col, metric)? else {
        return Ok(None);
    };
    let names = def.columns.iter().map(|c| c.name.clone()).collect();
    match ix.nearest(&m.d, q, k, ef, None) {
        Err(e) if e.code() == Some(SprigCode::SearchUnavailable) => Ok(None),
        Err(e) => Err(e),
        Ok(r) => Ok(r.map(|n| (n, names))),
    }
}

// ---------------------------------------------------------------------------
// The planner's searches.

/// A table a statement reads that has vector indexes.
#[derive(Debug, Clone)]
pub(crate) struct StmtTable {
    /// The planner's database and table names.
    pub schema: String,
    pub name: String,
    /// The tenant whose keyspace holds it.
    pub tenant: u64,
    pub def: Arc<TableDef>,
    pub sp: Space,
}

/// The vector searches of one statement ([`sprig_exec::VectorIndexes`]).
#[derive(Debug)]
pub(crate) struct StmtVectors {
    m: Arc<Manager>,
    tables: Vec<StmtTable>,
}

impl StmtVectors {
    /// The searches of a statement reading `tables`; `None` when none of
    /// them has a vector index.
    pub(crate) fn new(m: &Arc<Manager>, tables: Vec<StmtTable>) -> Option<Arc<Self>> {
        let idx = lock(&m.tables);
        let tables: Vec<StmtTable> = tables
            .into_iter()
            .filter(|t| !declared(&t.def).is_empty() || idx.contains_key(&(t.tenant, t.sp.object)))
            .collect();
        drop(idx);
        (!tables.is_empty()).then(|| {
            Arc::new(Self {
                m: Arc::clone(m),
                tables,
            })
        })
    }
}

impl sprig_exec::VectorIndexes for StmtVectors {
    fn nearest(
        &self,
        spec: &sprig_exec::VecSpec,
        q: &[f32],
        want: usize,
        ef: usize,
    ) -> std::result::Result<Option<sprig_exec::VecHits>, sprig_exec::SqlError> {
        let Some(t) = self
            .tables
            .iter()
            .find(|t| t.schema == spec.schema && t.name == spec.table)
        else {
            return Ok(None);
        };
        let Some(col) = t.def.column(&spec.column) else {
            return Ok(None);
        };
        if ignored(
            &t.def,
            col,
            match spec.metric {
                sprig_exec::VecMetric::Cosine => Metric::Cosine,
                sprig_exec::VecMetric::Euclidean => Metric::Euclidean,
            },
        ) {
            return Ok(None);
        }
        let metric = match spec.metric {
            sprig_exec::VecMetric::Cosine => Metric::Cosine,
            sprig_exec::VecMetric::Euclidean => Metric::Euclidean,
        };
        // Any trouble with the index makes this statement read every row:
        // the graph is an optimisation, never a reason for it to fail.
        let exact = |e: SprigError| {
            tracing::warn!(table = %spec.table, error = %e, "vector index not used; the statement reads every row");
        };
        let ix = match self.m.index_of(t.tenant, &t.def, &t.sp, col, metric) {
            Ok(Some(ix)) => ix,
            Ok(None) => return Ok(None),
            Err(e) => {
                exact(e);
                return Ok(None);
            }
        };
        // An automatic graph is read only once accepted, walking as wide
        // as its record says.
        let Some(ef) =
            crate::autovector::gate::admit(t.tenant, t.sp.object, ix.name(), ef, q, want)
        else {
            return Ok(None);
        };
        let found = match ix.nearest(&self.m.d, q, want, ef, None) {
            Ok(Some(f)) => f,
            Ok(None) => return Ok(None),
            Err(e) => {
                exact(e);
                return Ok(None);
            }
        };
        let mut keys = Vec::with_capacity(found.hits.len());
        for h in &found.hits {
            match ix.pk_of(&t.def, h) {
                Ok(k) => keys.push(k),
                Err(e) => {
                    exact(e);
                    return Ok(None);
                }
            }
        }
        Ok(Some(sprig_exec::VecHits {
            index: ix.name().to_owned(),
            more: found.hits.len() >= want,
            keys,
        }))
    }
}

pub(crate) mod docs;
pub(crate) mod mem;
mod ondisk;

pub(crate) mod auto;
#[cfg(test)]
mod tests;
