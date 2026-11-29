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

use std::sync::Arc;

use sprig_doc::docstore::layout::{CATALOG, MAX_COLLECTION};
use sprig_doc::docstore::vector::{GraphSpec, GraphState, VectorHost};

use sprig_vector::hnsw::Graph;

use super::{
    FRESH_WAIT, Layout, Manager, Metric, Phase, Result, TableIdx, VecDef, VecIndex, is_paged_out,
    lock, manager, node_has_room, node_memory, write_def,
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

impl Manager {
    /// The graph of `g` on collection `object` (made and built if
    /// missing).
    fn doc_index(&self, tenant: u64, object: u32, g: &GraphSpec) -> Result<Arc<VecIndex>> {
        let mut want = def_of(tenant, object, g);
        let mut tables = lock(&self.tables);
        let t = tables.entry((tenant, object)).or_insert_with(|| TableIdx {
            version: 0,
            indexes: Vec::new(),
        });
        // As for table columns: a failed graph is built again when the
        // framework says its wait is over; one paged out for memory once
        // the node has room again.
        let keep = |x: &VecIndex| match x.handle.phase() {
            Phase::Ready | Phase::Building => true,
            Phase::Failed(m) => {
                !x.handle.retry_due()
                    || (is_paged_out(&m) && node_memory().is_some() && !node_has_room(0))
            }
            Phase::Stopped => false,
        };
        if let Some(x) = t.indexes.iter().find(|x| x.def.same(&want) && keep(x)) {
            return Ok(Arc::clone(x));
        }
        let (old, rest): (Vec<_>, Vec<_>) = std::mem::take(&mut t.indexes)
            .into_iter()
            .partition(|x| x.def.same(&want));
        t.indexes = rest;
        want.generation = old.iter().map(|x| x.def.generation + 1).max().unwrap_or(0);
        // A graph paged out for memory comes back from its file.
        let seed = old
            .iter()
            .filter(|x| matches!(x.handle.phase(), Phase::Failed(m) if is_paged_out(&m)))
            .find_map(|x| Graph::load(&x.dir.join("graph.bin")).ok())
            .map(|(g, _)| g);
        let made = match seed {
            Some(g) => {
                let dir = want.dir(&self.root);
                write_def(&dir, &want)?;
                self.seeded(want, dir, Some(empty_layout()?), g)
            }
            None => self.create(want, empty_layout()?),
        };
        for x in &old {
            self.drop_index(x);
        }
        let ix = made?;
        t.indexes.push(Arc::clone(&ix));
        Ok(ix)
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

/// The node's vector graphs. The apply-time indexes start with the SQL
/// backend, which a node serving only MongoDB clients may not have opened
/// yet: open it first.
fn graphs() -> Option<&'static Arc<Manager>> {
    let _ = crate::engine::engine();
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
        Some(
            ix.kind
                .search(q, want, ef.max(want))
                .into_iter()
                .map(|(k, _)| k.to_vec())
                .collect(),
        )
    }

    fn state(&self, tenant: u64, object: u32, g: &GraphSpec) -> GraphState {
        let Some(m) = graphs() else {
            return GraphState::Exact(
                "this node keeps no vector graphs; searches are exact".into(),
            );
        };
        if !here(m, tenant) {
            return GraphState::Exact(
                "this replica doesn't lead the collection's unit; searches here are exact".into(),
            );
        }
        match m.doc_index(tenant, object, g).map(|ix| ix.handle.phase()) {
            Ok(Phase::Building) => GraphState::Building,
            Ok(Phase::Ready) => GraphState::Ready,
            Ok(Phase::Failed(e)) if is_paged_out(&e) => GraphState::Exact(
                "graph paged out to save memory; searches are exact until it reloads".into(),
            ),
            Ok(Phase::Failed(e)) => GraphState::Exact(format!("{e}; searches are exact")),
            Ok(Phase::Stopped) => GraphState::Exact("graph stopped; searches are exact".into()),
            Err(e) => GraphState::Exact(format!("{}; searches are exact", e.message)),
        }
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
