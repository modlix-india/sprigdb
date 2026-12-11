//! Vector graphs over MongoDB collections: the same graph per (unit,
//! index) as for table columns, fed from the apply stream by the same
//! dispatcher, but reading each document's vector at a path
//! (`sprig_doc::docstore::vector::stored_vector`) instead of a column. A
//! collection's documents are rows of the prefix the dispatcher follows
//! (`rows_prefix(tenant, object, 0)` is the store's document prefix), so
//! only the extraction differs.
//!
//! The document store asks through [`DocGraphs`] (its
//! [`VectorHost`]): candidate keys only. It reads the documents back in
//! its own snapshot, through its row guard and filter, and ranks them by
//! the exact distance of their stored vectors.
//!
//! - **Where graphs live.** On the replica leading the collection's unit
//!   (a follower may be behind it and answers exactly), built the first
//!   time a search or a listing needs one, or when an index is created.
//! - **Definitions** come from the collection's record (its search
//!   indexes); the graph's directory is named by the index's slot, which a
//!   new definition never reuses.
//! - **Every node follows the records** ([`spawn_sweep`]): once a minute
//!   it drops its graphs whose index a fresh read of the records no longer
//!   has, so a command run on another node (while that node led the unit)
//!   never leaves a graph behind here.
//! - **A paged-out graph** reloads from its file on a thread of its own,
//!   outside the node's index lock, and is installed under a short hold of
//!   it if its index is still wanted; searches are exact meanwhile.
//! - **Listings** carry fixed texts; the details go to the node's log.

use std::collections::{BTreeSet, HashSet};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use sprig_doc::docstore::DocStore;
use sprig_doc::docstore::layout::{CATALOG, MAX_COLLECTION};
use sprig_doc::docstore::vector::{GraphCatalog, GraphSpec, GraphState, VectorHost};

use sprig_vector::hnsw::Graph;
use sprig_vector::store::Store;

use super::{
    FRESH_WAIT, Layout, Manager, Metric, Phase, Result, TableIdx, VecDef, VecIndex, is_paged_out,
    lock, manager, mem, write_def,
};

/// What a collection index reads: the vector at `path` of `dims` values.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub(crate) struct DocSource {
    pub path: String,
    pub dims: u32,
}

/// Whether engine object `object` is a MongoDB collection (its graphs
/// follow the collection's record, never the SQL catalog).
pub(crate) fn is_collection(object: u32) -> bool {
    object > CATALOG && object <= CATALOG + MAX_COLLECTION
}

/// The rows of a collection have no column layout.
pub(super) fn empty_layout() -> Result<Layout> {
    Ok(Layout {
        current: sprig_engine::row::record::RowSchema::new(0, Vec::new())?,
        older: Vec::new(),
        row_gen: 0,
        restart_counter: false,
        next: None,
    })
}

/// The vector of a stored document (`header | BSON`).
pub(super) fn vector_of(s: &DocSource, metric: Metric, row: &[u8]) -> Option<Vec<f32>> {
    sprig_doc::docstore::vector::stored_vector(
        row,
        &s.path,
        s.dims as usize,
        metric == Metric::Cosine,
    )
}

fn def_of(tenant: u64, object: u32, g: &GraphSpec) -> VecDef {
    VecDef {
        tenant,
        object,
        row_gen: 0,
        column: g.slot,
        column_name: g.path.clone(),
        name: g.index.clone(),
        metric: if g.cosine { "cosine" } else { "euclidean" }.into(),
        m: usize::from(g.max_edges).max(sprig_vector::hnsw::DEFAULT_M),
        ef_construction: usize::from(g.edge_candidates)
            .max(sprig_vector::hnsw::DEFAULT_EF_CONSTRUCTION),
        // Not declared by a table: the sweeper drops a follower's copy
        // once it hasn't led the unit for a while.
        declared: false,
        generation: 0,
        first: String::new(),
        doc: Some(DocSource {
            path: g.path.clone(),
            dims: g.dims,
        }),
    }
}

/// How often each node checks its collection graphs against the records.
const SWEEP_EVERY: Duration = Duration::from_secs(60);

/// The graphs reloading from their files now (by floor name): one load
/// each at a time.
static RELOADING: Mutex<Option<HashSet<String>>> = Mutex::new(None);

/// A graph's file, read back (`None`: missing or unreadable, so the
/// graph is built again from the documents).
fn load_file(dir: &Path) -> Option<Graph> {
    Graph::load(&dir.join("graph.bin")).ok().map(|(g, _)| g)
}

/// The size of a graph's file (0: none): the memory reading it back takes.
fn graph_file_len(dir: &Path) -> u64 {
    std::fs::metadata(dir.join("graph.bin")).map_or(0, |m| m.len())
}

impl Manager {
    /// The graph of `g` on collection `object` (made and built if
    /// missing). Only quick work happens under the node's index lock: a
    /// graph paged out for memory reloads from its file on a thread of its
    /// own ([`Self::reload`]) and the one returned meanwhile is the paged-
    /// out one, so callers search exactly.
    fn doc_index(
        self: &Arc<Self>,
        tenant: u64,
        object: u32,
        g: &GraphSpec,
    ) -> Result<Arc<VecIndex>> {
        let mut want = def_of(tenant, object, g);
        let mut tables = lock(&self.tables);
        let t = tables.entry((tenant, object)).or_insert_with(|| TableIdx {
            version: 0,
            indexes: Vec::new(),
        });
        // As for table columns: a failed graph is built again when the
        // framework says its wait is over; one paged out for memory once
        // the node has room again (for the whole file, as it is read back).
        let keep = |x: &VecIndex| match x.handle.phase() {
            Phase::Ready | Phase::Building => true,
            Phase::Failed(m) => {
                !x.handle.retry_due()
                    || (is_paged_out(&m) && mem::node_pressed_by(graph_file_len(&x.dir)))
            }
            Phase::Stopped => false,
        };
        if let Some(x) = t.indexes.iter().find(|x| x.def.same(&want) && keep(x)) {
            return Ok(Arc::clone(x));
        }
        // A graph paged out for memory comes back from its file.
        if let Some(x) = t.indexes.iter().find(|x| {
            x.def.same(&want)
                && matches!(x.handle.phase(), Phase::Failed(m) if is_paged_out(&m))
                && x.dir.join("graph.bin").is_file()
        }) {
            let x = Arc::clone(x);
            drop(tables);
            self.reload(&x, want, load_file);
            return Ok(x);
        }
        let (old, rest): (Vec<_>, Vec<_>) = std::mem::take(&mut t.indexes)
            .into_iter()
            .partition(|x| x.def.same(&want));
        t.indexes = rest;
        want.generation = old.iter().map(|x| x.def.generation + 1).max().unwrap_or(0);
        let made = self.create(want, empty_layout()?);
        if let Ok(ix) = &made {
            t.indexes.push(Arc::clone(ix));
        }
        drop(tables);
        for x in &old {
            self.drop_index(x);
        }
        made
    }

    /// Reloads paged-out graph `x` (of definition `want`) with `load` on a
    /// thread of its own, unless a reload of it is under way. The file is
    /// read with no lock held; then, under the node's index lock, the
    /// reloaded graph replaces `x` only if `x` still stands for its index
    /// (not dropped, redefined or rebuilt meanwhile). A file that can't be
    /// read is built again from the documents.
    fn reload<F>(
        self: &Arc<Self>,
        x: &Arc<VecIndex>,
        want: VecDef,
        load: F,
    ) -> Option<std::thread::JoinHandle<()>>
    where
        F: FnOnce(&Path) -> Option<Graph> + Send + 'static,
    {
        let name = x.def.floor_name();
        if !lock(&RELOADING)
            .get_or_insert_with(HashSet::new)
            .insert(name.clone())
        {
            return None;
        }
        let (m, old, done) = (Arc::clone(self), Arc::clone(x), name.clone());
        let spawned = std::thread::Builder::new()
            .name("sprig-vec-reload".into())
            .spawn(move || {
                let seed = load(&old.dir);
                m.install(&old, want, seed);
                if let Some(s) = lock(&RELOADING).as_mut() {
                    s.remove(&done);
                }
            });
        match spawned {
            Ok(h) => Some(h),
            Err(e) => {
                tracing::warn!(error = %e, "vector graph reload not started; searches stay exact");
                if let Some(s) = lock(&RELOADING).as_mut() {
                    s.remove(&name);
                }
                None
            }
        }
    }

    /// [`Self::reload`]'s second half: under the node's index lock, `x`
    /// gives way to a graph started from `seed` (or a fresh build) if it
    /// still stands for its index.
    fn install(&self, x: &Arc<VecIndex>, mut want: VecDef, seed: Option<Graph>) {
        let key = (x.def.tenant, x.def.object);
        let mut tables = lock(&self.tables);
        let Some(t) = tables.get_mut(&key) else {
            return;
        };
        let Some(i) = t.indexes.iter().position(|y| Arc::ptr_eq(y, x)) else {
            return;
        };
        want.generation = x.def.generation + 1;
        let made = empty_layout().and_then(|layout| match seed {
            Some(g) => {
                let dir = want.dir(&self.root);
                write_def(&dir, &want)?;
                self.seeded(want, dir, Some(layout), Store::Mem(Box::new(g)))
            }
            None => self.create(want, layout),
        });
        match made {
            Ok(ix) => {
                t.indexes[i] = ix;
                drop(tables);
                self.drop_index(x);
            }
            Err(e) => {
                drop(tables);
                tracing::warn!(tenant = x.def.tenant, object = x.def.object, index = %x.def.name,
                    error = %e, "paged-out vector graph not reloaded; searches stay exact");
            }
        }
    }

    /// Drops this node's graphs of `tenant`'s collections that `cat` (a
    /// fresh read of the records) says no index names any more. Returns
    /// how many went.
    fn sweep_tenant(&self, tenant: u64, cat: &GraphCatalog) -> usize {
        let mut gone = Vec::new();
        let mut tables = lock(&self.tables);
        for ((t, object), ti) in tables.iter_mut() {
            if *t != tenant || !is_collection(*object) {
                continue;
            }
            let (stale, stay): (Vec<_>, Vec<_>) = std::mem::take(&mut ti.indexes)
                .into_iter()
                .partition(|x| x.def.doc.is_some() && cat.is_stale(*object, x.def.column));
            ti.indexes = stay;
            gone.extend(stale);
        }
        tables.retain(|_, t| !t.indexes.is_empty());
        drop(tables);
        for x in &gone {
            tracing::info!(tenant, object = x.def.object, index = %x.def.name, slot = x.def.column,
                "collection vector graph dropped: its index is no longer in the collection's record");
            self.drop_index(x);
        }
        gone.len()
    }

    /// One sweep of every tenant this node keeps collection graphs of.
    fn sweep_docs(&self, store: &DocStore) {
        let tenants: BTreeSet<u64> = lock(&self.tables)
            .keys()
            .filter(|(_, o)| is_collection(*o))
            .map(|(t, _)| *t)
            .collect();
        for tenant in tenants {
            match store.graph_catalog(tenant) {
                Ok(cat) => {
                    self.sweep_tenant(tenant, &cat);
                }
                Err(e) => {
                    tracing::debug!(tenant, error = %e, "collection vector graphs not checked this time");
                }
            }
        }
    }

    /// Drops the graphs of collection `object` that `keep` doesn't name.
    fn retain_doc(&self, tenant: u64, object: u32, keep: &[GraphSpec]) {
        let wants: Vec<VecDef> = keep.iter().map(|g| def_of(tenant, object, g)).collect();
        let mut tables = lock(&self.tables);
        let Some(t) = tables.get_mut(&(tenant, object)) else {
            return;
        };
        let (stay, go): (Vec<_>, Vec<_>) = std::mem::take(&mut t.indexes)
            .into_iter()
            .partition(|x| wants.iter().any(|w| x.def.same(w)));
        t.indexes = stay;
        if t.indexes.is_empty() {
            tables.remove(&(tenant, object));
        }
        drop(tables);
        for x in go {
            self.drop_index(&x);
        }
    }
}

/// Listing texts (`$listSearchIndexes` `message`): fixed, since any
/// reader of the collection sees them; the causes go to the node's log.
const NOTE_NO_GRAPHS: &str = "this node keeps no vector graphs; searches are exact";
const NOTE_NOT_LEADER: &str =
    "this replica doesn't lead the collection's unit; searches here are exact";
const NOTE_PAGED_OUT: &str = "graph paged out to save memory; searches are exact until it reloads";
const NOTE_FAILED: &str =
    "graph build failed; searches are exact until it is built again (the node's log has the cause)";
const NOTE_STOPPED: &str = "graph stopped; searches are exact";
const NOTE_NOT_MADE: &str =
    "graph couldn't be made on this node; searches are exact (the node's log has the cause)";

/// What a listing says of a graph in `phase` (`Err`: it couldn't be
/// made): never the failure's own text, which may name files or nodes.
fn listing_state(phase: std::result::Result<&Phase, ()>) -> GraphState {
    match phase {
        Ok(Phase::Building) => GraphState::Building,
        Ok(Phase::Ready) => GraphState::Ready,
        Ok(Phase::Failed(e)) if is_paged_out(e) => GraphState::Exact(NOTE_PAGED_OUT.into()),
        Ok(Phase::Failed(_)) => GraphState::Exact(NOTE_FAILED.into()),
        Ok(Phase::Stopped) => GraphState::Exact(NOTE_STOPPED.into()),
        Err(()) => GraphState::Exact(NOTE_NOT_MADE.into()),
    }
}

/// Starts the node's sweep of collection graphs against the records
/// (with the document store, once): every [`SWEEP_EVERY`] it drops the
/// graphs whose index the records no longer have, whichever node ran the
/// command that dropped or redefined it. A node whose framework hasn't
/// started keeps no graphs and skips the round.
pub(crate) fn spawn_sweep(store: &Arc<DocStore>) {
    let s = Arc::clone(store);
    drop(tokio::spawn(async move {
        let mut tick = tokio::time::interval(SWEEP_EVERY);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        tick.tick().await;
        loop {
            tick.tick().await;
            let Some(m) = manager() else {
                continue;
            };
            let (m, s) = (Arc::clone(m), Arc::clone(&s));
            let _ = tokio::task::spawn_blocking(move || m.sweep_docs(&s)).await;
        }
    }));
}

/// The node's vector graphs (the apply-time indexes start with the node's
/// engine, whichever protocol opens it first: SE937).
fn graphs() -> Option<&'static Arc<Manager>> {
    let _ = crate::node_engine::engine();
    manager()
}

/// Whether this replica keeps graphs of `tenant`'s unit: a single node, or
/// the unit's leader.
fn here(m: &Manager, tenant: u64) -> bool {
    crate::node_engine::engine_raft().is_none()
        || m.d
            .engine()
            .leader_epoch(sprig_engine::Engine::unit_of_tenant(tenant))
            != 0
}

/// The document store's [`VectorHost`]: the node's graphs over
/// collections.
#[derive(Debug, Default)]
pub(crate) struct DocGraphs;

impl VectorHost for DocGraphs {
    fn candidates(
        &self,
        tenant: u64,
        object: u32,
        g: &GraphSpec,
        q: &[f32],
        want: usize,
        ef: usize,
    ) -> Option<Vec<Vec<u8>>> {
        let m = graphs()?;
        if !here(m, tenant) {
            return None;
        }
        let ix = match m.doc_index(tenant, object, g) {
            Ok(ix) => ix,
            Err(e) => {
                tracing::warn!(tenant, object, index = %g.index, error = %e, "vector graph not made; the search is exact");
                return None;
            }
        };
        if ix.handle.phase() != Phase::Ready {
            return None;
        }
        let d = &m.d;
        let catch_up = || ix.handle.sync(d, d.target(ix.def.unit()), FRESH_WAIT);
        let on_runtime = tokio::runtime::Handle::try_current()
            .is_ok_and(|h| h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread);
        let synced = if on_runtime {
            tokio::task::block_in_place(catch_up)
        } else {
            catch_up()
        };
        if let Err(e) = synced {
            // Behind the latest commit: exact this time.
            tracing::debug!(tenant, object, error = %e, "vector graph behind; the search is exact");
            return None;
        }
        // `None`: the disk form couldn't be read; the search is exact.
        let found = ix.graph_search(q, want, ef.max(want))?;
        Some(found.into_iter().map(|(k, _)| k.to_vec()).collect())
    }

    fn state(&self, tenant: u64, object: u32, g: &GraphSpec) -> GraphState {
        let Some(m) = graphs() else {
            return GraphState::Exact(NOTE_NO_GRAPHS.into());
        };
        if !here(m, tenant) {
            return GraphState::Exact(NOTE_NOT_LEADER.into());
        }
        let got = m.doc_index(tenant, object, g).map(|ix| ix.handle.phase());
        if let Ok(Phase::Failed(e)) = &got
            && !is_paged_out(e)
        {
            tracing::debug!(tenant, object, index = %g.index, error = %e, "collection vector graph failed; listed as exact");
        }
        if let Err(e) = &got {
            tracing::warn!(tenant, object, index = %g.index, error = %e, "collection vector graph not made; listed as exact");
        }
        listing_state(got.as_ref().map_err(|_| ()))
    }

    fn retain(&self, tenant: u64, object: u32, keep: &[GraphSpec]) {
        let Some(m) = graphs() else {
            return;
        };
        m.retain_doc(tenant, object, keep);
        if here(m, tenant) {
            for g in keep {
                if let Err(e) = m.doc_index(tenant, object, g) {
                    tracing::warn!(tenant, object, index = %g.index, error = %e, "vector graph not made; searches are exact");
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::mpsc;
    use std::time::{Duration, Instant};

    use sprig_doc::docstore::vector::CollGraphs;
    use sprig_engine::{EngineConfig, StoreKind};
    use sprig_vector::hnsw::Params;

    use super::*;

    struct TempDir(PathBuf);

    impl TempDir {
        fn new() -> Self {
            static N: AtomicU64 = AtomicU64::new(0);
            let p = std::env::temp_dir().join(format!(
                "sprig-gw-vecdocs-{}-{}",
                std::process::id(),
                N.fetch_add(1, Ordering::Relaxed)
            ));
            let _ = std::fs::remove_dir_all(&p);
            std::fs::create_dir_all(&p).unwrap_or_else(|e| panic!("{e}"));
            Self(p)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn manager_on(dir: &Path) -> (sprig_engine::Engine, Arc<Manager>) {
        let mut cfg = EngineConfig::new(dir);
        cfg.store = StoreKind::Rocks;
        cfg.checkpoint_interval = Duration::ZERO;
        let eng = sprig_engine::Engine::open(cfg).unwrap_or_else(|e| panic!("{e}"));
        let m = Manager::open_alone(&eng).unwrap_or_else(|e| panic!("{e}"));
        (eng, m)
    }

    fn spec(slot: u32) -> GraphSpec {
        GraphSpec {
            slot,
            index: "vx".into(),
            path: "v".into(),
            dims: 4,
            cosine: false,
            max_edges: 16,
            edge_candidates: 100,
        }
    }

    fn built(m: &Arc<Manager>, tenant: u64, object: u32, slot: u32) -> Arc<VecIndex> {
        let ix = m
            .doc_index(tenant, object, &spec(slot))
            .unwrap_or_else(|e| panic!("{e}"));
        ix.handle
            .wait_built(Duration::from_secs(30))
            .unwrap_or_else(|e| panic!("{e}"));
        ix
    }

    fn held(m: &Manager, tenant: u64, object: u32) -> Vec<Arc<VecIndex>> {
        lock(&m.tables)
            .get(&(tenant, object))
            .map(|t| t.indexes.clone())
            .unwrap_or_default()
    }

    #[test]
    fn listings_never_show_a_failure_s_own_text() {
        let cause = "io error at /data/sprig/gw3/vidx/u77/v1291845633/c16-7665-g2/graph.bin on node 10.0.4.17";
        let GraphState::Exact(m) = listing_state(Ok(&Phase::Failed(cause.into()))) else {
            panic!("a failed graph lists as exact");
        };
        assert_eq!(m, NOTE_FAILED);
        let GraphState::Exact(m) = listing_state(Err(())) else {
            panic!("a graph not made lists as exact");
        };
        assert_eq!(m, NOTE_NOT_MADE);
        let shed = super::super::paged_out("vx").message;
        assert!(is_paged_out(&shed));
        assert!(
            matches!(listing_state(Ok(&Phase::Failed(shed))), GraphState::Exact(m) if m == NOTE_PAGED_OUT)
        );
        assert_eq!(listing_state(Ok(&Phase::Ready)), GraphState::Ready);
        assert_eq!(listing_state(Ok(&Phase::Building)), GraphState::Building);
        for note in [
            NOTE_NO_GRAPHS,
            NOTE_NOT_LEADER,
            NOTE_PAGED_OUT,
            NOTE_FAILED,
            NOTE_STOPPED,
            NOTE_NOT_MADE,
        ] {
            assert!(!note.contains('/') && !note.contains('{'), "{note}");
        }
    }

    #[test]
    fn a_paged_out_graph_reloads_outside_the_lock_and_only_while_wanted() {
        const T: u64 = 61_306_000_901;
        let dir = TempDir::new();
        let (_eng, m) = manager_on(&dir.0);
        let object = CATALOG + 1;
        let ix = built(&m, T, object, 16);
        let want = ix.def.clone();
        // A reload whose file read takes a while (here until the test lets
        // it finish): the node's index lock stays free meanwhile, other
        // collections' graphs are made, and a second reload of the same
        // graph doesn't start.
        let (go, gate) = mpsc::channel::<()>();
        let h = m
            .reload(&ix, want.clone(), move |_| {
                let _ = gate.recv();
                Some(Graph::new(Params::new(4, super::super::Metric::Euclidean)))
            })
            .unwrap_or_else(|| panic!("reload not started"));
        let t0 = Instant::now();
        drop(
            m.tables
                .try_lock()
                .unwrap_or_else(|_| panic!("lock held during the read")),
        );
        let other = built(&m, T, object + 1, 16);
        assert!(t0.elapsed() < Duration::from_secs(20));
        assert!(
            m.reload(&ix, want.clone(), |_| None).is_none(),
            "a second load started"
        );
        assert!(Arc::ptr_eq(&held(&m, T, object)[0], &ix));
        go.send(()).unwrap_or_else(|e| panic!("{e}"));
        h.join().unwrap_or_else(|_| panic!("reload panicked"));
        // Installed under the lock: the reloaded graph replaced the old.
        let now = held(&m, T, object);
        assert_eq!(now.len(), 1);
        assert!(!Arc::ptr_eq(&now[0], &ix));
        assert_eq!(now[0].def.generation, ix.def.generation + 1);
        assert!(now[0].def.same(&want));
        assert!(!ix.dir.exists(), "the old graph's directory stays");
        assert!(Arc::ptr_eq(&held(&m, T, object + 1)[0], &other));
        // The index goes while its graph reloads: the reloaded graph is not
        // installed (checked again under the lock).
        let cur = Arc::clone(&now[0]);
        let (go, gate) = mpsc::channel::<()>();
        let h = m
            .reload(&cur, cur.def.clone(), move |_| {
                let _ = gate.recv();
                Some(Graph::new(Params::new(4, super::super::Metric::Euclidean)))
            })
            .unwrap_or_else(|| panic!("reload not started"));
        m.retain_doc(T, object, &[]);
        go.send(()).unwrap_or_else(|e| panic!("{e}"));
        h.join().unwrap_or_else(|_| panic!("reload panicked"));
        assert!(
            held(&m, T, object).is_empty(),
            "a dropped index's graph came back"
        );
    }

    #[test]
    fn the_sweep_drops_graphs_the_records_no_longer_name() {
        const T: u64 = 61_306_000_902;
        let dir = TempDir::new();
        let (_eng, m) = manager_on(&dir.0);
        let object = CATALOG + 4;
        let old = built(&m, T, object, 16);
        let named = built(&m, T, object, 32);
        let newer = built(&m, T, object, 48);
        let gone_coll = built(&m, T, CATALOG + 2, 16);
        let new_coll = built(&m, T, CATALOG + 9, 16);
        let mut colls = std::collections::HashMap::new();
        colls.insert(
            object,
            CollGraphs {
                graphs: vec![spec(32)],
                next_slot: 48,
            },
        );
        let cat = GraphCatalog {
            next_object: CATALOG + 5,
            colls,
        };
        assert_eq!(m.sweep_tenant(T, &cat), 2);
        let left: Vec<u32> = held(&m, T, object).iter().map(|x| x.def.column).collect();
        assert_eq!(left, [32, 48]);
        assert!(!old.dir.exists() && !gone_coll.dir.exists());
        assert!(named.dir.exists() && newer.dir.exists() && new_coll.dir.exists());
        assert!(held(&m, T, CATALOG + 2).is_empty());
        assert_eq!(held(&m, T, CATALOG + 9).len(), 1);
        // Another tenant's graphs are not this sweep's.
        assert_eq!(m.sweep_tenant(T + 1, &GraphCatalog::default()), 0);
        assert_eq!(held(&m, T, object).len(), 2);
    }
}
