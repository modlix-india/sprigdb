//! What automatic graphs ([`crate::autovector`]) need of the node's
//! vector indexes: a named index of the node's own on a column (made and
//! dropped by the automatic-graph loop), the list of every index with its
//! sizes, and read access to a graph for recall measurements. Nothing here
//! changes how an index is built, saved or searched.

// A child of the vector module: its private types are this file's subject.
#![allow(clippy::wildcard_imports)]

use super::*;

/// One vector index as this node holds it.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct IndexInfo {
    pub tenant: u64,
    pub object: u32,
    /// The `VECTOR INDEX` name, an automatic graph's `sprig_auto_v...`, or
    /// the column's for the node's other indexes (retrieval).
    pub name: String,
    pub column: String,
    pub metric: Metric,
    /// Declared by the table's definition.
    pub declared: bool,
    /// `building`, `ready`, `failed` or `stopped`.
    pub phase: &'static str,
    /// Why it failed.
    pub failed: Option<String>,
    /// Live vectors, all nodes (dead included), bytes held.
    pub vectors: usize,
    pub nodes: usize,
    pub bytes: usize,
    /// Values per vector (0 until the first vector).
    pub dims: usize,
    /// Links per level.
    pub m: usize,
}

fn phase_name(p: &Phase) -> (&'static str, Option<String>) {
    match p {
        Phase::Building => ("building", None),
        Phase::Ready => ("ready", None),
        Phase::Failed(why) => ("failed", Some(why.clone())),
        Phase::Stopped => ("stopped", None),
    }
}

impl VecIndex {
    /// The index as [`Manager::list`] shows it.
    pub(crate) fn info(&self) -> IndexInfo {
        let (phase, failed) = phase_name(&self.handle.phase());
        let (vectors, nodes, bytes, dims) =
            self.kind.read_graph().as_ref().map_or((0, 0, 0, 0), |g| {
                (g.len(), g.nodes(), g.bytes(), g.params().dims)
            });
        IndexInfo {
            tenant: self.def.tenant,
            object: self.def.object,
            name: self.def.name.clone(),
            column: self.def.column_name.clone(),
            metric: self.def.metric(),
            declared: self.def.declared,
            phase,
            failed,
            vectors,
            nodes,
            bytes,
            dims,
            m: self.def.m,
        }
    }

    /// Whether searches may read it now.
    pub(crate) fn ready(&self) -> bool {
        self.handle.phase() == Phase::Ready
    }

    /// `f` over the graph while it is held for reading (`None` before the
    /// first vector). Writers wait for `f`: keep it short.
    pub(crate) fn with_graph<R>(&self, f: impl FnOnce(&Graph) -> R) -> Option<R> {
        // An index in the disk form has no graph in memory to sample.
        self.kind
            .read_graph()
            .as_ref()
            .and_then(Store::as_mem)
            .map(f)
    }
}

impl Manager {
    /// Every index of `tenant` (every tenant's with `None`) this node
    /// holds, by tenant, table and name.
    pub(crate) fn list(&self, tenant: Option<u64>) -> Vec<IndexInfo> {
        let ixs: Vec<Arc<VecIndex>> = lock(&self.tables)
            .iter()
            .filter(|((t, _), _)| tenant.is_none_or(|x| x == *t))
            .flat_map(|(_, t)| t.indexes.iter().cloned())
            .collect();
        let mut out: Vec<IndexInfo> = ixs.iter().map(|x| x.info()).collect();
        out.sort_by(|a, b| (a.tenant, a.object, &a.name).cmp(&(b.tenant, b.object, &b.name)));
        out
    }

    /// The index `name` of table `object` of `tenant`, as held now (no
    /// sync with the definition).
    pub(crate) fn find(&self, tenant: u64, object: u32, name: &str) -> Option<Arc<VecIndex>> {
        lock(&self.tables)
            .get(&(tenant, object))?
            .indexes
            .iter()
            .find(|x| x.def.name == name)
            .cloned()
    }

    /// The node's own index `name` on column `col` of `def` under
    /// `metric` with `m` links (at least 16), made and built if missing
    /// (the build runs in the background), as [`Manager::ensure_column`]
    /// makes one under the column's name. An own index of another name on
    /// the same column and metric is replaced.
    ///
    /// # Errors
    /// It couldn't be created.
    #[allow(clippy::too_many_arguments)] // the table, the column and the index
    pub(crate) fn ensure_named(
        &self,
        tenant: u64,
        def: &TableDef,
        sp: &Space,
        col: usize,
        metric: Metric,
        name: &str,
        m: Option<usize>,
    ) -> Result<Option<Arc<VecIndex>>> {
        if def.columns.get(col).is_none() {
            return Err(SprigError::internal("vector index: no such column"));
        }
        let w = Want {
            col,
            name: name.to_owned(),
            metric,
            m,
            declared: false,
        };
        // An own index of the column under another name or M: dropped
        // first, so the wanted one isn't merged into it.
        let id = sp.layout.current.columns().get(col).map(|c| c.id);
        let want_m = m.unwrap_or(0).max(sprig_vector::hnsw::DEFAULT_M);
        let stale: Vec<String> = lock(&self.tables)
            .get(&(tenant, sp.object))
            .map(|t| {
                t.indexes
                    .iter()
                    .filter(|x| {
                        !x.def.declared
                            && Some(x.def.column) == id
                            && x.def.metric() == metric
                            && (x.def.name != name || x.def.m != want_m)
                    })
                    .map(|x| x.def.name.clone())
                    .collect()
            })
            .unwrap_or_default();
        for n in stale {
            self.drop_own(tenant, sp.object, &n);
        }
        Ok(self
            .sync_table(tenant, def, sp, Some(&w))?
            .into_iter()
            .find(|x| x.def.name == name && Some(x.def.column) == id))
    }

    /// Drops the node's own index `name` of table `object` of `tenant`,
    /// with its files and floor. A declared index is never dropped here.
    /// Whether one went.
    pub(crate) fn drop_own(&self, tenant: u64, object: u32, name: &str) -> bool {
        let gone = {
            let mut tables = lock(&self.tables);
            let Some(t) = tables.get_mut(&(tenant, object)) else {
                return false;
            };
            let Some(i) = t
                .indexes
                .iter()
                .position(|x| !x.def.declared && x.def.name == name)
            else {
                return false;
            };
            let ix = t.indexes.remove(i);
            if t.indexes.is_empty() {
                tables.remove(&(tenant, object));
            }
            ix
        };
        tracing::info!(index = %gone.def.name, tenant, object, "vector index of the node's own dropped");
        self.drop_index(&gone);
        true
    }

    /// The node's apply-time index budget: (limit, used) bytes.
    pub(crate) fn budget(&self) -> (u64, u64) {
        let pool = &self.d.engine().budgets().index;
        (pool.limit(), pool.used())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use bytes::Bytes;
    use sprig_common::ids::{DbId, ObjectId};
    use sprig_engine::{EngineConfig, StoreKind};

    use super::*;
    use crate::engine::row::{self, Datum};
    use crate::engine::table;

    const TENANT: u64 = 61_306_000_779;

    struct Dir(PathBuf);

    impl Drop for Dir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn dir() -> Dir {
        static N: AtomicU64 = AtomicU64::new(0);
        let p = std::env::temp_dir().join(format!(
            "sprig-gw-vecauto-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap_or_else(|e| panic!("{e}"));
        Dir(p)
    }

    const T: &str = "CREATE TABLE `docs` (\n  `id` int(11) NOT NULL,\n  `emb` varbinary(32) DEFAULT NULL,\n  PRIMARY KEY (`id`)\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_uca1400_ai_ci";

    #[allow(clippy::cast_precision_loss)] // small integers
    fn v(id: i64) -> Vec<f32> {
        (0..8)
            .map(|j| ((id * 31 + j * 7) % 97) as f32 / 97.0 - 0.5)
            .collect()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_named_own_index_is_made_listed_found_and_dropped() {
        let d = dir();
        let mut cfg = EngineConfig::new(&d.0);
        cfg.store = StoreKind::Rocks;
        cfg.checkpoint_interval = Duration::ZERO;
        let eng = sprig_engine::Engine::open(cfg).unwrap_or_else(|e| panic!("{e}"));
        let def = table::parse(ObjectId(42), 3, DbId(1), T).unwrap_or_else(|e| panic!("{e}"));
        let m = Manager::open_alone(&eng).unwrap_or_else(|e| panic!("{e}"));
        let sp = Space::plain(TENANT, 42, Vec::new(), false, &def);
        let mut tx = Tx::begin(&eng, TxnOptions::default()).unwrap_or_else(|e| panic!("{e}"));
        for id in 0..300i64 {
            let vals: Vec<u8> = v(id).iter().flat_map(|x| x.to_le_bytes()).collect();
            let r = vec![Datum::Int(id), Datum::Bytes(Bytes::from(vals))];
            let k = keys::row_key(&sp, &def, &r[..1]).unwrap_or_else(|| panic!("key"));
            let val = row::encode(&def, &sp, &r).unwrap_or_else(|e| panic!("{e}"));
            tx.put(Bytes::from(k), val)
                .await
                .unwrap_or_else(|e| panic!("{e}"));
        }
        tx.finish().await.unwrap_or_else(|e| panic!("{e}"));
        let col = def.column("emb").unwrap_or_else(|| panic!("col"));
        let ix = m
            .ensure_named(
                TENANT,
                &def,
                &sp,
                col,
                Metric::Euclidean,
                "sprig_auto_v0000beef",
                Some(24),
            )
            .unwrap_or_else(|e| panic!("{e}"))
            .unwrap_or_else(|| panic!("made"));
        ix.handle
            .wait_built(Duration::from_secs(60))
            .unwrap_or_else(|e| panic!("{e}"));
        assert!(ix.ready());
        let list = m.list(Some(TENANT));
        assert_eq!(list.len(), 1, "{list:?}");
        let info = &list[0];
        assert_eq!(
            (info.name.as_str(), info.column.as_str()),
            ("sprig_auto_v0000beef", "emb")
        );
        assert!(!info.declared);
        assert_eq!(
            (info.phase, info.vectors, info.dims, info.m),
            ("ready", 300, 8, 24)
        );
        assert!(info.bytes > 300 * 32);
        assert!(m.list(Some(TENANT + 1)).is_empty());
        // The planner's lookup finds it (an own index serves searches).
        let found = m
            .index_of(TENANT, &def, &sp, col, Metric::Euclidean)
            .unwrap_or_else(|e| panic!("{e}"))
            .map(|x| x.name().to_owned());
        assert_eq!(found.as_deref(), Some("sprig_auto_v0000beef"));
        let n = ix.with_graph(Graph::len);
        assert_eq!(n, Some(300));
        // The same again: kept, not rebuilt.
        let again = m
            .ensure_named(
                TENANT,
                &def,
                &sp,
                col,
                Metric::Euclidean,
                "sprig_auto_v0000beef",
                Some(24),
            )
            .unwrap_or_else(|e| panic!("{e}"))
            .unwrap_or_else(|| panic!("kept"));
        assert!(Arc::ptr_eq(&again, &ix));
        assert!(m.find(TENANT, 42, "sprig_auto_v0000beef").is_some());
        assert!(m.drop_own(TENANT, 42, "sprig_auto_v0000beef"));
        assert!(!m.drop_own(TENANT, 42, "sprig_auto_v0000beef"));
        assert!(m.list(Some(TENANT)).is_empty());
        assert!(
            m.index_of(TENANT, &def, &sp, col, Metric::Euclidean)
                .unwrap_or_else(|e| panic!("{e}"))
                .is_none()
        );
        let (limit, used) = m.budget();
        assert!(limit >= used);
        m.shutdown();
    }
}
