//! Writes to native graphs in SQL (SE1819, SE1930–SE1934): `INSERT INTO
//! GRAPH`, `MERGE INTO GRAPH`, `UPDATE GRAPH` and `[DETACH] DELETE ... FROM
//! GRAPH` ([`sprig_graph::sqldml`] has the forms), for SDSQL on port 54726
//! and every SQL port.
//!
//! - **One executor.** A statement becomes one Cypher statement and runs
//!   through the executor and storage a Bolt `RUN` uses, so nodes,
//!   relationships, properties, labels, ids, uniqueness constraints (1062),
//!   index entries, the 39906 commit check and the change records written
//!   are what the same write over Bolt leaves.
//! - **Rights** are Bolt's ([`GatewayGraphs::access`]): `INSERT`, `UPDATE`,
//!   `DELETE` (and `SELECT` to match) on the graph or its database, else
//!   grants on single labels and types, each write checked per element;
//!   1142 otherwise. A mapped graph answers 39904. An SQL source's query
//!   runs as the session's own statement, under its rights and its tables'
//!   row-level security.
//! - **Transactions.** Inside the session's transaction (or under
//!   `autocommit = 0`, which opens one) the statement runs in the session's
//!   engine transaction: later statements, `GRAPH_TABLE` included, see it;
//!   `ROLLBACK` and `ROLLBACK TO SAVEPOINT` undo it; `COMMIT` makes the
//!   graph's commit check (39906) and commits it with the rest. Outside,
//!   it commits at once, as a Bolt auto-commit `RUN` does. XA transactions
//!   refuse graph writes (39901).
//! - **Answer**: an OK packet whose affected count is the sum of Neo4j's
//!   update counters, which its info text lists (`Nodes created: 2,
//!   Properties set: 4`), or with `RETURNING` the rows, as `GRAPH_TABLE`
//!   types them.

// The executor's short names (`q`, `p`, `g`, `t`).
#![allow(clippy::many_single_char_names)]

use bytes::Bytes;
use sprig_catalog::Freshness;
use sprig_common::{Result, SprigCode, SprigError};
use sprig_graph::access::FilteredStore;
use sprig_graph::eval::Params;
use sprig_graph::sqldml::{GraphDml, sql_value};
use sprig_graph::store::GraphStore;
use sprig_graph::value::Value;
use sprig_proto_mysql::StatusFlags;
use sprig_proto_mysql::command::QueryAttrs;
use sprig_proto_mysql::packets::OkPacket;

use super::{PassSession, Start, session};
use crate::exec::tenant::Step;
use crate::graphs::{Access, GatewayGraphs};
use crate::pipeline::{ExecCtx, ResultSink, RowFormat};

/// Runs `q` on `store`, filtered by `access` when given (Bolt's
/// [`FilteredStore`]).
async fn run_on(
    store: &mut dyn GraphStore,
    access: Option<Access>,
    q: &sprig_graph::ast::Query,
    p: &Params,
    b: &sprig_graph::Budgets,
) -> Result<sprig_graph::Output> {
    match access {
        None => sprig_graph::exec::run(store, q, p, b).await,
        Some(a) => {
            let mut f = FilteredStore::guarded(store, a.vis, a.writes).await?;
            sprig_graph::exec::run(&mut f, q, p, b).await
        }
    }
}

/// An SQL source's rows as graph values: a list of maps, one per row, by
/// column name.
fn rows_value(c: &crate::exec::offsets::Collect) -> Value {
    let mut rows = Vec::with_capacity(c.rows.len());
    for r in &c.rows {
        let mut m = std::collections::BTreeMap::new();
        for (i, name) in c.columns.iter().enumerate() {
            let def = c.defs.get(i);
            let json = def
                .and_then(|d| d.ext_type.as_deref())
                .is_some_and(|e| e.eq_ignore_ascii_case(b"json"));
            let ty = if json {
                245
            } else {
                c.types.get(i).copied().unwrap_or(253)
            };
            let binary = def.is_some_and(|d| d.charset == crate::pipeline::BINARY_COLLATION);
            m.insert(
                name.clone(),
                sql_value(ty, binary, r.get(i).and_then(|v| v.as_deref())),
            );
        }
        rows.push(Value::Map(m));
    }
    Value::List(rows)
}

impl PassSession {
    /// The graph-write step of [`PassSession::tenant_text`]: `None` when the
    /// statement isn't one.
    pub(in crate::exec) async fn tenant_graph_dml(
        &mut self,
        cx: &mut ExecCtx<'_>,
        text: &Bytes,
        attrs: &QueryAttrs,
        more: bool,
        format: RowFormat,
        out: &mut dyn ResultSink,
    ) -> Result<Option<Step>> {
        let Some(ts) = self.tenant.as_deref() else {
            return Ok(None);
        };
        if ts.types.internal {
            return Ok(None);
        }
        let Ok(sql) = std::str::from_utf8(text) else {
            return Ok(None);
        };
        let dml = match sprig_graph::sqldml::parse(sql) {
            None => return Ok(None),
            Some(r) => {
                // The fast path's hint was this statement's, as a statement
                // on a table: no later statement may take it.
                let _ = self.fast_take();
                match r {
                    Ok(d) => d,
                    Err(e) => return Ok(Some(self.fail(out, &e).await?)),
                }
            }
        };
        let o = match Box::pin(self.graph_dml(cx, &dml)).await {
            Ok(o) => o,
            Err(e) => return Ok(Some(self.fail(out, &e).await?)),
        };
        if dml.returning {
            // The rows as a derived table, typed as `GRAPH_TABLE` types them.
            let rows: Vec<Vec<sprig_graph::graph_table::GraphLit>> = o
                .rows
                .iter()
                .map(|r| r.iter().map(crate::exec::graph_ddl::lit).collect())
                .collect();
            let body = sprig_graph::graph_table::rows_sql_in(
                &o.columns,
                &rows,
                self.persona == sprig_proto_mysql::Persona::MySql84,
            );
            if body.len() > sprig_graph::pgq::MAX_INLINE_BYTES {
                let e = sprig_graph::exec::budget_error(
                    "rows",
                    format!(
                        "a RETURNING result is larger than {} bytes",
                        sprig_graph::pgq::MAX_INLINE_BYTES
                    ),
                );
                return Ok(Some(self.fail(out, &e).await?));
            }
            let select = Bytes::from(format!("SELECT * FROM ({body}) AS `returning`"));
            return Box::pin(self.tenant_text(cx, &select, attrs, more, format, out))
                .await
                .map(Some);
        }
        let (affected, info) = sprig_graph::sqldml::summary(&o.stats);
        let mut status = self.status();
        if more {
            status |= StatusFlags::MORE_RESULTS_EXISTS;
        }
        let mut ok = OkPacket::new(status);
        ok.affected_rows = affected;
        ok.info = Bytes::from(info);
        out.ok(ok).await?;
        Ok(Some(Step {
            errored: false,
            status: Some(status),
        }))
    }

    /// Runs `dml`: its sources' rows, its checks, then the Cypher in the
    /// session's transaction or on its own.
    #[allow(clippy::too_many_lines)] // sources, checks, then one of two runs
    async fn graph_dml(
        &mut self,
        cx: &mut ExecCtx<'_>,
        dml: &GraphDml,
    ) -> Result<sprig_graph::Output> {
        // The SQL sources, run as the session's statements.
        let mut params = Params::new();
        for (query, param) in dml.sql_sources() {
            let c = self.run_checked(cx, query, false).await?;
            if c.columns.is_empty() {
                return Err(SprigError::new(
                    SprigCode::GraphSyntax,
                    "an SQL source must be a query that returns rows",
                ));
            }
            params.insert(param.to_owned(), rows_value(&c));
        }
        let current = self.current_logical();
        let ts = self
            .tenant
            .as_deref()
            .ok_or_else(|| SprigError::internal("no tenant"))?;
        let graphs = GatewayGraphs::shared(ts.services());
        let user = ts.principal.user.clone();
        let user_id = ts.principal.user_id;
        let cat = graphs.catalog(ts.tenant, Freshness::Latest).await?;
        let db = dml
            .db
            .clone()
            .or(current)
            .ok_or_else(|| SprigError::standard(1046, *b"3D000", "No database selected"))?;
        let g = graphs.resolve(&cat, &db, &dml.graph)?.ok_or_else(|| {
            SprigError::new(
                SprigCode::GraphNotFound,
                format!("Graph not found: {db}.{}", dml.graph),
            )
        })?;
        let q = sprig_graph::parser::parse_cached(&dml.cypher)?;
        dml.check(&q)?;
        let grants = graphs.grants(&cat, user_id);
        let access = graphs.access(grants.as_deref(), &cat, &g, &q, &user)?;
        if !crate::graphs::engine::on_engine(&g) {
            return Err(SprigError::new(
                SprigCode::GraphReadOnlySource,
                format!(
                    "graph '{}.{}' is mapped over tables: write them in SQL",
                    g.db, g.name
                ),
            ));
        }
        let budgets = graphs.budgets(&cat, &g);
        let eg = crate::graphs::engine::graph(&g)?;
        let sv = self.engine_vars(cx);
        if self.eng.txn.xa_phase().is_some() {
            return Err(SprigError::new(
                SprigCode::GraphUnsupported,
                "graph writes inside an XA transaction",
            ));
        }
        if !self.eng.txn.is_open() {
            if sv.read_only {
                return Err(session::read_only_transaction(sv.mysql));
            }
            if !sv.autocommit_off {
                // As a Bolt auto-commit `RUN`: a graph transaction of its
                // own, durable before the answer.
                let mut tx = eg.begin(true);
                let r = {
                    let mut store = eg.store(&mut tx);
                    run_on(&mut store, access, &q, &params, &budgets).await
                };
                return match r {
                    Ok(o) => {
                        tx.commit(&eg).await?;
                        Ok(o)
                    }
                    Err(e) => {
                        tx.rollback();
                        Err(e)
                    }
                };
            }
            // `autocommit = 0`: the statement opens the transaction.
            let e = crate::engine::engine()?;
            self.eng
                .txn
                .begin(e, sv.opts, sv.read_only, Start::default())?;
        }
        if self.eng.txn.read_only() {
            return Err(session::read_only_transaction(sv.mysql));
        }
        let Some(tx) = self.eng.txn.statement() else {
            return Err(SprigError::internal("engine: no open transaction"));
        };
        tx.set_env(sv.env);
        tx.begin_statement();
        let r = {
            let (t, ends) = tx.graph_parts();
            let mut side = eg.side();
            let r = {
                let mut store = eg.store_lent(t, &mut side);
                run_on(&mut store, access, &q, &params, &budgets).await
            };
            match r {
                Ok(o) => side.lent_done(&eg, t).map(|w| {
                    ends.add(&eg, w);
                    o
                }),
                Err(e) => Err(e),
            }
        };
        if r.is_err() {
            tx.rollback_statement();
        }
        let open = tx.is_open();
        self.eng.txn.statement_done();
        if !open {
            // A deadlock or a full lock table ended the transaction.
            let _ = self.eng.txn.rollback();
        }
        r
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use sprig_engine::keys::{KeyPrefix, kind};
    use sprig_engine::log::LogEntry;
    use sprig_engine::txn::testing::MemPath;
    use sprig_engine::txn::{Txn, UnitConfig};
    use sprig_graph::engine::EngineGraph;
    use sprig_graph::engine::lent::LentWrites;
    use sprig_graph::engine_keys::GRAPH_OBJECT_BASE;

    use super::*;

    const TENANT: u64 = 41;
    const GRAPH: u64 = 9;

    /// Writes as pairs: the SQL statement and the Cypher a Bolt client
    /// sends for it (`Ok`), or that both refuse (the error number).
    const SCRIPT: &[(&str, &str)] = &[
        (
            "INSERT INTO GRAPH g (:Person {name: 'Ann', age: 31, born: date('1994-05-01'), tags: ['a', 'b']}), (:Person:Admin {name: 'Bob', age: 40, score: 1.5})",
            "CREATE (:Person {name: 'Ann', age: 31, born: date('1994-05-01'), tags: ['a', 'b']}), (:Person:Admin {name: 'Bob', age: 40, score: 1.5})",
        ),
        (
            "INSERT INTO GRAPH g (a)-[:KNOWS {since: 2020, w: 0.5}]->(b) FROM MATCH (a:Person), (b:Person) WHERE a.name = 'Ann' AND b.name = 'Bob'",
            "MATCH (a:Person), (b:Person) WHERE a.name = 'Ann' AND b.name = 'Bob' CREATE (a)-[:KNOWS {since: 2020, w: 0.5}]->(b)",
        ),
        (
            "MERGE INTO GRAPH g (p:Person {name: 'Cat'}) ON CREATE SET p.age = 20 ON MATCH SET p.age = p.age + 1",
            "MERGE (p:Person {name: 'Cat'}) ON CREATE SET p.age = 20 ON MATCH SET p.age = p.age + 1",
        ),
        (
            "MERGE INTO GRAPH g (p:Person {name: 'Cat'}) ON CREATE SET p.age = 20 ON MATCH SET p.age = p.age + 1",
            "MERGE (p:Person {name: 'Cat'}) ON CREATE SET p.age = 20 ON MATCH SET p.age = p.age + 1",
        ),
        (
            "UPDATE GRAPH g SET p.age = p.age + 1, p:Senior REMOVE p.tags FROM MATCH (p:Person) WHERE p.age >= 31",
            "MATCH (p:Person) WHERE p.age >= 31 SET p.age = p.age + 1, p:Senior REMOVE p.tags",
        ),
        (
            "UPDATE GRAPH g REMOVE p:Admin FROM MATCH (p:Admin)",
            "MATCH (p:Admin) REMOVE p:Admin",
        ),
        (
            "INSERT INTO GRAPH g (:Customer {cid: c.id, name: c.name}) FROM (SELECT id, name FROM customers) AS c",
            "UNWIND [{id: 1, name: 'x'}, {id: 2, name: 'it\\'s'}] AS c CREATE (:Customer {cid: c.id, name: c.name})",
        ),
        (
            "DELETE r FROM GRAPH g MATCH ()-[r:KNOWS]->() WHERE r.since < 2021",
            "MATCH ()-[r:KNOWS]->() WHERE r.since < 2021 DELETE r",
        ),
        (
            "DETACH DELETE p FROM GRAPH g MATCH (p:Person {name: 'Cat'})",
            "MATCH (p:Person {name: 'Cat'}) DETACH DELETE p",
        ),
        (
            "DELETE p FROM GRAPH g MATCH (p:Person {name: 'Ann'})",
            "MATCH (p:Person {name: 'Ann'}) DELETE p",
        ),
    ];

    /// The rows the SQL source of the script reads.
    fn customers() -> Value {
        let row = |id: i64, name: &str| {
            Value::Map(
                [
                    ("id".to_owned(), Value::Int(id)),
                    ("name".to_owned(), Value::String(name.to_owned())),
                ]
                .into_iter()
                .collect(),
            )
        };
        Value::List(vec![row(1, "x"), row(2, "it's")])
    }

    fn open() -> (Arc<MemPath>, Arc<EngineGraph>) {
        let p = MemPath::start(UnitConfig::default(), Duration::ZERO);
        let g = EngineGraph::open(p.clone(), TENANT, GRAPH, 1).unwrap();
        (p, g)
    }

    /// The SQL statement's Cypher and parameters, checked.
    fn sql(text: &str) -> (sprig_graph::ast::Query, Params) {
        let d = sprig_graph::sqldml::parse(text).unwrap().unwrap();
        let q = sprig_graph::parser::parse_cached(&d.cypher).unwrap();
        d.check(&q).unwrap();
        let mut p = Params::new();
        for (_, param) in d.sql_sources() {
            p.insert(param.to_owned(), customers());
        }
        (q, p)
    }

    fn bolt(text: &str) -> (sprig_graph::ast::Query, Params) {
        (
            sprig_graph::parser::parse_cached(text).unwrap(),
            Params::new(),
        )
    }

    /// One commit's records of graph nodes and relationships.
    type Entry = Vec<(Vec<u8>, Option<Vec<u8>>)>;

    /// The graph's node and relationship records each commit wrote, in
    /// order: the changes a feed renders for a graph.
    fn records(p: &MemPath) -> Vec<Entry> {
        let object = GRAPH_OBJECT_BASE + u32::try_from(GRAPH).unwrap();
        let mut out = Vec::new();
        for (i, data) in p.durable_entries() {
            let mut e = Entry::new();
            for c in sprig_streams::changes::changes_of(&LogEntry::new(1, i, data)) {
                if let Some((k, _)) = KeyPrefix::decode(&c.key)
                    && k.object == object
                    && k.kind == kind::PRIMARY
                {
                    e.push((c.key.clone(), c.value.clone()));
                }
            }
            if !e.is_empty() {
                out.push(e);
            }
        }
        out
    }

    /// Each commit's records as a set, with label-set ids renamed in the
    /// order they first appear: a statement that makes several new label
    /// sets numbers them in no fixed order (two Bolt runs differ too), so
    /// the records are compared up to that renaming.
    fn sets(r: &[Entry]) -> Vec<Entry> {
        let mut names: std::collections::HashMap<[u8; 4], u32> = std::collections::HashMap::new();
        r.iter()
            .map(|e| {
                let mut e = e.clone();
                e.sort();
                for (k, v) in &mut e {
                    let node = KeyPrefix::decode(k).is_some_and(|(p, _)| p.index == 0);
                    if let Some(v) = v.as_mut().filter(|v| node && v.len() >= 4) {
                        let id: [u8; 4] = v[..4].try_into().unwrap();
                        let n = names.len();
                        let canon = *names.entry(id).or_insert(u32::try_from(n).unwrap());
                        v[..4].copy_from_slice(&canon.to_be_bytes());
                    }
                }
                e
            })
            .collect()
    }

    /// The first commit where `a` and `b` differ, shown.
    fn first_difference(a: &[Entry], b: &[Entry]) -> String {
        let show = |e: &Entry| {
            e.iter()
                .map(|(k, v)| {
                    format!(
                        "{:02x?} = {}",
                        k,
                        v.as_ref()
                            .map_or_else(|| "deleted".to_owned(), |v| format!("{v:02x?}"))
                    )
                })
                .collect::<Vec<_>>()
                .join("\n      ")
        };
        for (i, (x, y)) in a.iter().zip(b).enumerate() {
            if x != y {
                return format!(
                    "commit {i}:\n  one:\n      {}\n  other:\n      {}",
                    show(x),
                    show(y)
                );
            }
        }
        format!("commits: {} against {}", a.len(), b.len())
    }

    /// Each statement on its own (auto-commit): its stats or its error.
    async fn auto(
        g: &Arc<EngineGraph>,
        of: fn(&str) -> (sprig_graph::ast::Query, Params),
        which: usize,
    ) -> Vec<String> {
        let mut answers = Vec::new();
        for pair in SCRIPT {
            let text = if which == 0 { pair.0 } else { pair.1 };
            let (q, p) = of(text);
            let mut tx = g.begin(true);
            let r = {
                let mut s = g.store(&mut tx);
                sprig_graph::exec::run_lazy(&mut s, &q, &p, &sprig_graph::Budgets::default()).await
            };
            let r = match r {
                Ok(o) => tx.commit(g).await.map(|()| o),
                Err(e) => {
                    tx.rollback();
                    Err(e)
                }
            };
            answers.push(match r {
                Ok(o) => format!("{:?}", o.stats),
                Err(e) => format!("error {:?}", e.code()),
            });
        }
        answers
    }

    #[tokio::test]
    async fn sql_writes_leave_the_change_records_bolt_writes_leave() {
        // Auto-commit: each SQL statement against a Bolt auto-commit RUN.
        let (ps, gs) = open();
        let (pb, gb) = open();
        let (pc, gc) = open();
        let a_sql = auto(&gs, sql, 0).await;
        let a_bolt = auto(&gb, bolt, 1).await;
        let a_control = auto(&gc, bolt, 1).await;
        assert_eq!(a_sql, a_bolt);
        assert_eq!(a_bolt, a_control);
        let (rs, rb, rc) = (records(&ps), records(&pb), records(&pc));
        assert!(rs.len() >= 8, "{}", rs.len());
        // The same records in each commit.
        assert!(
            sets(&rb) == sets(&rc),
            "two Bolt runs: {}",
            first_difference(&sets(&rb), &sets(&rc))
        );
        assert!(
            sets(&rs) == sets(&rb),
            "{}",
            first_difference(&sets(&rs), &sets(&rb))
        );

        // In one transaction: the SQL session's (lent) against an explicit
        // Bolt transaction.
        let (ps, gs) = open();
        let (pb, gb) = open();
        let path: Arc<dyn sprig_engine::txn::CommitPath> = ps.clone();
        let mut t = Txn::begin_on(path, sprig_engine::txn::TxnOptions::default());
        let mut all = LentWrites::default();
        let mut bt = gb.begin(false);
        for (s_text, c_text) in SCRIPT.iter().take(9) {
            let (q, p) = sql(s_text);
            t.begin_statement();
            let mut side = gs.side();
            let r = {
                let mut s = gs.store_lent(&mut t, &mut side);
                sprig_graph::exec::run(&mut s, &q, &p, &sprig_graph::Budgets::default()).await
            };
            match r {
                Ok(_) => all.merge(side.lent_done(&gs, &mut t).unwrap()),
                Err(_) => t.rollback_statement(),
            }
            let (q, p) = bolt(c_text);
            let mut s = gb.store(&mut bt);
            let _ =
                sprig_graph::exec::run_lazy(&mut s, &q, &p, &sprig_graph::Budgets::default()).await;
        }
        all.before_commit(&gs, &mut t).unwrap();
        t.commit().unwrap().wait_async().await.unwrap();
        all.after_commit(&gs);
        bt.commit(&gb).await.unwrap();
        let (rs, rb) = (records(&ps), records(&pb));
        assert!(!rs.is_empty());
        assert!(
            sets(&rs) == sets(&rb),
            "{}",
            first_difference(&sets(&rs), &sets(&rb))
        );
    }
}
