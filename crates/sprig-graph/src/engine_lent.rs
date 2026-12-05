//! Graph statements inside another front end's engine transaction (an SQL
//! session's, SE1933): the statement's reads and writes run in the
//! caller's [`Txn`], so they commit, roll back and roll back to a
//! savepoint with it, and the caller's commit does what a graph
//! transaction's own commit does ([`GraphTxn::commit`]).
//!
//! ```text
//! let mut side = g.side();                 // per statement
//! t.begin_statement();
//! exec::run(&mut g.store_lent(&mut t, &mut side), ...)
//! let w = side.lent_done(&g, &mut t)?;     // on success; else roll the statement back
//! all.merge(w);                            // kept until the caller's transaction ends
//! all.before_commit(&g, &mut t)?;          // 39906; which counter deltas survived
//! t.commit() ... durable
//! all.after_commit(&g);                    // the counters in memory
//! ```
//!
//! - **The commit check** (39906): a node a plain `DELETE` removed must have
//!   no relationship left in the latest state with the transaction's own
//!   writes over it; a node whose record is back (its deletion went with a
//!   rollback to a savepoint) is skipped.
//! - **The statistics' counters**: each statement's delta is stored in the
//!   caller's transaction with the statement, so a rollback to a savepoint
//!   takes it too; before the commit only the deltas still written are
//!   kept for the in-memory counters, so they stay exact.
//! - **Batches** (`CALL { } IN TRANSACTIONS`) and index commands need a
//!   transaction of their own: a lent store refuses batches as an explicit
//!   Bolt transaction does; callers refuse index commands.

use std::collections::BTreeSet;
use std::sync::Arc;

use sprig_common::{Result, SprigCode, SprigError};
use sprig_engine::keys::KeyRange;
use sprig_engine::txn::{Dir as ScanDir, Txn};

use super::{EngineGraph, EngineStore, GraphTxn, TxSlot, stats};
use crate::engine_keys::{IN, OUT};
use crate::store::StoreStats;

/// What a lender's commit must do for the graph statements that ran in
/// its transaction ([`GraphTxn::lent_done`]): merged per graph across its
/// statements.
#[derive(Debug, Default)]
pub struct LentWrites {
    /// Nodes removed by a plain `DELETE`.
    deleted: BTreeSet<u64>,
    /// Each statement's stored counter delta: its key in the transaction
    /// and the delta.
    deltas: Vec<(Vec<u8>, stats::Delta)>,
}

impl EngineGraph {
    /// A graph transaction with no engine transaction of its own: the
    /// book-keeping of one statement run in a lent transaction
    /// ([`EngineGraph::store_lent`]).
    #[must_use]
    pub fn side(&self) -> GraphTxn {
        GraphTxn {
            txn: None,
            path: Arc::clone(&self.path),
            opts: self.opts,
            deleted: BTreeSet::new(),
            implicit: false,
            tickets: Vec::new(),
            schema_shared: false,
            delta: stats::Delta::default(),
        }
    }

    /// A statement's store over `t`, the caller's engine transaction: its
    /// reads see what `t` wrote, its writes join `t`, and `side` (from
    /// [`EngineGraph::side`]) keeps the statement's book-keeping. The caller
    /// starts the statement on `t` (`Txn::begin_statement`) and commits or
    /// rolls back `t` itself.
    #[must_use]
    pub fn store_lent<'t>(
        self: &Arc<Self>,
        t: &'t mut Txn,
        side: &'t mut GraphTxn,
    ) -> EngineStore<'t> {
        EngineStore {
            g: Arc::clone(self),
            tx: TxSlot::Lent(t, side),
            stats: StoreStats::default(),
        }
    }
}

impl GraphTxn {
    /// After a statement run in lent transaction `t` succeeded: stores its
    /// counters' delta in `t` (with the statement) and answers what the
    /// lender's commit must check.
    ///
    /// # Errors
    /// The engine's.
    pub fn lent_done(self, g: &EngineGraph, t: &mut Txn) -> Result<LentWrites> {
        let mut deltas = Vec::new();
        if let Some(key) = g.stage_delta_keyed(t, &self.delta)? {
            deltas.push((key, self.delta));
        }
        Ok(LentWrites {
            deleted: self.deleted,
            deltas,
        })
    }
}

impl LentWrites {
    /// Whether the commit has nothing to do.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.deleted.is_empty() && self.deltas.is_empty()
    }

    /// Adds a later statement's.
    pub fn merge(&mut self, o: LentWrites) {
        self.deleted.extend(o.deleted);
        self.deltas.extend(o.deltas);
    }

    /// Before the lender commits `t`: fails with 39906 when a node a plain
    /// `DELETE` removed, and still removed, has a relationship in the
    /// latest state with `t`'s writes over it; keeps only the counter
    /// deltas `t` still writes (a rollback to a savepoint took the others).
    ///
    /// # Errors
    /// 39906; the engine's.
    pub fn before_commit(&mut self, g: &EngineGraph, t: &mut Txn) -> Result<()> {
        for &n in &self.deleted {
            let (d, _) = g.home(n);
            if t.read_current(&g.space.node(d, n))?.is_some() {
                // Its deletion was undone.
                continue;
            }
            for dir in [OUT, IN] {
                let p = g.space.adj_prefix(d, dir, n, None);
                if !t
                    .scan_current(&KeyRange::prefix(&p), ScanDir::Forward, 1)?
                    .is_empty()
                {
                    return Err(SprigError::new(
                        SprigCode::GraphNodeHasRelationships,
                        format!(
                            "Cannot delete node<{n}>, because it still has relationships. To delete this node, you must first delete its relationships."
                        ),
                    ));
                }
            }
        }
        let mut kept = Vec::with_capacity(self.deltas.len());
        for (key, d) in std::mem::take(&mut self.deltas) {
            if t.read_current(&key)?.is_some() {
                kept.push((key, d));
            }
        }
        self.deltas = kept;
        Ok(())
    }

    /// After the lender's commit is durable: the kept deltas into the
    /// counters in memory.
    pub fn after_commit(self, g: &EngineGraph) {
        for (_, d) in &self.deltas {
            g.apply_delta(d);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use sprig_engine::txn::UnitConfig;
    use sprig_engine::txn::testing::MemPath;

    use super::*;
    use crate::eval::Params;
    use crate::exec::Budgets;

    fn path() -> Arc<MemPath> {
        MemPath::start(UnitConfig::default(), Duration::ZERO)
    }

    /// A lender: an engine transaction of its own over the graph's path.
    fn lender(g: &EngineGraph) -> Txn {
        Txn::begin_on(Arc::clone(&g.path), g.opts)
    }

    /// One statement in lent transaction `t`; its writes kept in `all`.
    async fn stmt(
        g: &Arc<EngineGraph>,
        t: &mut Txn,
        all: &mut LentWrites,
        text: &str,
    ) -> Result<crate::Output> {
        t.begin_statement();
        let mut side = g.side();
        let r = {
            let mut s = g.store_lent(t, &mut side);
            crate::execute(&mut s, text, &Params::new(), &Budgets::default()).await
        };
        match r {
            Ok(o) => {
                all.merge(side.lent_done(g, t)?);
                Ok(o)
            }
            Err(e) => {
                t.rollback_statement();
                Err(e)
            }
        }
    }

    async fn commit(g: &Arc<EngineGraph>, mut t: Txn, mut all: LentWrites) -> Result<()> {
        all.before_commit(g, &mut t)?;
        t.commit()?.wait_async().await?;
        all.after_commit(g);
        Ok(())
    }

    /// Nodes and relationships in the latest committed state.
    async fn counts(g: &Arc<EngineGraph>) -> (i64, i64) {
        let mut tx = g.begin(true);
        let o = {
            let mut s = g.store(&mut tx);
            crate::execute(
                &mut s,
                "OPTIONAL MATCH (n) WITH count(n) AS n OPTIONAL MATCH ()-[r]->() RETURN n, count(r)",
                &Params::new(),
                &Budgets::default(),
            )
            .await
            .unwrap()
        };
        tx.rollback();
        match o.rows[0].as_slice() {
            [crate::value::Value::Int(n), crate::value::Value::Int(r)] => (*n, *r),
            other => panic!("{other:?}"),
        }
    }

    fn counted_nodes(g: &EngineGraph) -> Option<f64> {
        g.stats().map(|s| s.sets.values().sum())
    }

    #[tokio::test]
    async fn lent_writes_commit_and_roll_back_with_the_lender() {
        let g = EngineGraph::open(path(), 7, 11, 1).unwrap();
        let mut t = lender(&g);
        let mut all = LentWrites::default();
        stmt(&g, &mut t, &mut all, "CREATE (:P {n: 1})-[:K]->(:P {n: 2})")
            .await
            .unwrap();
        // The lender's later statements see it; others don't yet.
        let o = stmt(&g, &mut t, &mut all, "MATCH (p:P) RETURN count(p)")
            .await
            .unwrap();
        assert_eq!(o.rows[0][0], crate::value::Value::Int(2));
        assert_eq!(counts(&g).await, (0, 0));
        commit(&g, t, all).await.unwrap();
        assert_eq!(counts(&g).await, (2, 1));
        if let Some(n) = counted_nodes(&g) {
            assert!((n - 2.0).abs() < 1e-9, "{n}");
        }
        // A rolled-back lender leaves nothing.
        let mut t = lender(&g);
        let mut all = LentWrites::default();
        stmt(&g, &mut t, &mut all, "CREATE (:P {n: 3})")
            .await
            .unwrap();
        t.rollback();
        drop(all);
        assert_eq!(counts(&g).await, (2, 1));
    }

    #[tokio::test]
    async fn the_commit_check_and_savepoints() {
        let g = EngineGraph::open(path(), 7, 12, 1).unwrap();
        let mut t = lender(&g);
        let mut all = LentWrites::default();
        stmt(&g, &mut t, &mut all, "CREATE (:P {n: 1})-[:K]->(:P {n: 2})")
            .await
            .unwrap();
        commit(&g, t, all).await.unwrap();
        // A plain DELETE of a node with a relationship fails at commit.
        let mut t = lender(&g);
        let mut all = LentWrites::default();
        stmt(&g, &mut t, &mut all, "MATCH (p:P {n: 1}) DELETE p")
            .await
            .unwrap();
        let e = commit(&g, t, all).await.unwrap_err();
        assert_eq!(e.code(), Some(SprigCode::GraphNodeHasRelationships));
        assert_eq!(counts(&g).await, (2, 1));
        // A later statement of the transaction that removes the
        // relationship (here with the other end) makes it pass.
        let mut t = lender(&g);
        let mut all = LentWrites::default();
        stmt(&g, &mut t, &mut all, "MATCH (p:P {n: 1}) DELETE p")
            .await
            .unwrap();
        stmt(&g, &mut t, &mut all, "MATCH (q:P {n: 2}) DETACH DELETE q")
            .await
            .unwrap();
        commit(&g, t, all).await.unwrap();
        assert_eq!(counts(&g).await, (0, 0));
        let mut t = lender(&g);
        let mut all = LentWrites::default();
        stmt(&g, &mut t, &mut all, "CREATE (:P {n: 2})-[:K]->(:P {n: 4})")
            .await
            .unwrap();
        commit(&g, t, all).await.unwrap();
        // A deletion undone by a rollback to a savepoint isn't checked, and
        // the undone statements' counters don't count.
        let mut t = lender(&g);
        let mut all = LentWrites::default();
        let sp = t.savepoint();
        stmt(&g, &mut t, &mut all, "MATCH (q:P {n: 2}) DELETE q")
            .await
            .unwrap();
        stmt(&g, &mut t, &mut all, "CREATE (:P {n: 5}), (:P {n: 6})")
            .await
            .unwrap();
        t.rollback_to(sp);
        commit(&g, t, all).await.unwrap();
        assert_eq!(counts(&g).await, (2, 1));
        if let Some(n) = counted_nodes(&g) {
            assert!((n - 2.0).abs() < 1e-9, "{n}");
        }
    }

    #[tokio::test]
    async fn a_lent_store_refuses_batches() {
        let g = EngineGraph::open(path(), 7, 13, 1).unwrap();
        let mut t = lender(&g);
        let mut all = LentWrites::default();
        let e = stmt(
            &g,
            &mut t,
            &mut all,
            "UNWIND [1, 2] AS x CALL { WITH x CREATE (:P {n: x}) } IN TRANSACTIONS OF 1 ROW",
        )
        .await
        .unwrap_err();
        assert!(e.code().is_some(), "{e}");
        t.rollback();
    }
}
